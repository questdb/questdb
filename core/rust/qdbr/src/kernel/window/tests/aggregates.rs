/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

//! Every aggregate over every kind of frame, against a loop over the rows of the frame.

use super::*;
use crate::allocator::AcVec;
use crate::kernel::agg::count::{Count, CountRows};
use crate::kernel::agg::decimal::{Decimal, StoredTotal};
use crate::kernel::agg::extreme::{Max, Min};
use crate::kernel::agg::fold::Fold;
use crate::kernel::agg::statistics::{Bivariate, Covariance, Doubles, Statistic, Variance};
use crate::kernel::agg::sum::{Compensation, Kahan, SumCompensated, WindowKahan};
use crate::kernel::agg::types::{Decimal128, Decimal256, Nullable};
use crate::kernel::expr::errors::ErrorKind;
use crate::kernel::expr::ops::decimal::wide::{pow10, I256, U256};
use crate::kernel::expr::types::SqlType;
use crate::kernel::simd::Tier;
use crate::kernel::window::aggregate::{
    Aggregate, AggregateOfSums, Counted, Plain, Results, WindowFold,
};
use crate::kernel::window::arguments::Argument;
use crate::kernel::window::decimal::{DecimalSum, Finished, Mean, Sum};
use crate::kernel::window::folds::{
    Corr, CountLanes, CovarPop, CovarSamp, OfAll, OfPairs, OfSquares, Powers,
};
use crate::kernel::window::sums::FiniteSum;
use crate::kernel::window::tree::{BLOCK, FANOUT};
use crate::kernel::window::{Function, TASK};
use std::fmt::Debug;

/// A type of values with those a test needs.
pub trait Sample: Value + Debug {
    fn sample(rng: &mut StdRng) -> Self;

    /// Whether the value stands for NULL: the smallest of its type, or no finite number.
    fn is_none(&self) -> bool;
}

impl Sample for f64 {
    /// NULLs, zeros, and quarters whose sums and products are exact in any order.
    fn sample(rng: &mut StdRng) -> f64 {
        match rng.random_range(0..20) {
            0 | 1 => f64::NAN,
            2 => f64::INFINITY,
            3 => f64::NEG_INFINITY,
            4 => -0.0,
            5 => 0.0,
            _ => rng.random_range(-4000..4000) as f64 / 4.0,
        }
    }

    fn is_none(&self) -> bool {
        self.is_nan() || self.is_infinite()
    }
}

macro_rules! sample {
    ($($ty:ty: $most:expr),*) => {$(
        impl Sample for $ty {
            fn sample(rng: &mut StdRng) -> Self {
                match rng.random_range(0..12) {
                    0 | 1 => <$ty>::MIN,
                    2 => -$most,
                    3 => $most,
                    4 => 0,
                    _ => rng.random_range(-100..100),
                }
            }

            fn is_none(&self) -> bool {
                *self == <$ty>::MIN
            }
        }
    )*};
}

sample!(i8: 99, i16: 9999, i32: 999_999_999, i64: 999_999_999_999_999_999);

/// A value of as many digits, NULL, or one of the two largest.
fn wide(rng: &mut StdRng, digits: u32) -> I256 {
    let magnitude = match rng.random_range(0..12) {
        0 | 1 => return I256::NULL,
        2 | 3 => pow10(digits).wrapping_sub(U256::ONE),
        4 => U256::ZERO,
        _ => U256::of(rng.random_range(0..1 << 100)),
    };
    magnitude.signed(rng.random())
}

impl Sample for Decimal128 {
    fn sample(rng: &mut StdRng) -> Self {
        let value = wide(rng, 38);
        if value.is_null() {
            return Self::NULL;
        }
        Self([(value.lo >> 64) as u64, value.lo as u64])
    }

    fn is_none(&self) -> bool {
        self.0 == [1 << 63, 0]
    }
}

impl Sample for Decimal256 {
    fn sample(rng: &mut StdRng) -> Self {
        // the sum of a few of the largest values has too many digits or bits
        let digits = if rng.random_range(0..4) == 0 { 76 } else { 70 };
        Self(wide(rng, digits).words())
    }

    fn is_none(&self) -> bool {
        self.0 == [1 << 63, 0, 0, 0]
    }
}

/// Runs `fold` over many frames and layouts of values that `store` puts into columns 0 and
/// 1, with results in column 2 and timestamps in column 3, and passes each result and the
/// rows of its frame to `check`.
struct Case<'a> {
    rng: &'a mut StdRng,
    state: &'a TestAllocatorState,
    round: usize,
}

const ROUNDS: usize = 120;

fn cases(mut test: impl FnMut(&mut Case)) {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let state = TestAllocatorState::new();
    for round in 0..ROUNDS {
        test(&mut Case { rng: &mut rng, state: &state, round });
    }
    assert_eq!(state.tagged_used(), 0);
}

impl Case<'_> {
    /// The results of `fold` over a frame of rows with one value of type `A` and one of
    /// type `B`, with the rows of the frame, by position.
    fn check<F, A, B, R>(
        &mut self,
        fold: F,
        arguments: usize,
        results: impl FnOnce(&QdbAllocator) -> R,
        mut check: impl FnMut(F::Out, &[(A, B)], bool),
    ) where
        F: WindowFold<Out: Debug>,
        F::Out: Value,
        A: Sample,
        B: Sample,
        R: Results<F::Out> + 'static,
    {
        self.check_as::<F, F::Out, A, B, R>(fold, arguments, results, |out, rows, failed| {
            check(out, rows, failed)
        });
    }

    /// Checks a fold, and the same with its sums apart.
    fn check_counted<F, A, B>(
        &mut self,
        fold: F,
        arguments: usize,
        check: impl Fn(F::Out, &[(A, B)]),
    ) where
        F: Counted<Out: Debug + Value>,
        A: Sample,
        B: Sample,
    {
        self.check(fold, arguments, plain, |out, rows, _| check(out, rows));
        self.check_function(
            fold,
            arguments,
            plain,
            |out: F::Out, rows, _| check(out, rows),
            |aggregate| Box::new(AggregateOfSums(aggregate)),
        );
    }

    fn check_as<F, O, A, B, R>(
        &mut self,
        fold: F,
        arguments: usize,
        results: impl FnOnce(&QdbAllocator) -> R,
        check: impl FnMut(O, &[(A, B)], bool),
    ) where
        F: WindowFold,
        O: Value,
        A: Sample,
        B: Sample,
        R: Results<F::Out> + 'static,
    {
        self.check_function(fold, arguments, results, check, |aggregate| {
            Box::new(aggregate)
        });
    }

    fn check_function<F, O, A, B, R>(
        &mut self,
        fold: F,
        arguments: usize,
        results: impl FnOnce(&QdbAllocator) -> R,
        mut check: impl FnMut(O, &[(A, B)], bool),
        function: impl FnOnce(Aggregate<F, R>) -> Box<dyn Function>,
    ) where
        F: WindowFold,
        O: Value,
        A: Sample,
        B: Sample,
        R: Results<F::Out> + 'static,
    {
        let Self { rng, state, round } = self;
        let len = rng.random_range(1..4 * TASK);
        let lengths = lengths(rng, len);
        let allocator = state.allocator();
        let mut layout = Layout::new(KINDS[*round % 3], &lengths, rng, allocator.clone());
        let frame = match *round / 3 % 4 {
            0 => Frame::RUNNING,
            1 => Frame::from_legacy(
                false,
                UNBOUNDED_PRECEDING,
                UNBOUNDED_FOLLOWING,
                rng.random(),
            )
            .unwrap(),
            _ => frame(rng),
        };
        let times = times(&layout, rng);
        let (first, second) = (samples::<A>(rng, len), samples::<B>(rng, len));
        let columns = [
            Argument {
                cells: layout.store(0, &first),
                width: size_of::<A>(),
            },
            Argument {
                cells: layout.store(1, &second),
                width: size_of::<B>(),
            },
        ];
        let time_cells = layout.store(3, &times);
        let partitions = layout.marks(&layout.starts);
        let rows = Rows {
            order: layout.order(),
            partitions: &partitions,
            peers: None,
            times: Some(time_cells),
            is_time_descending: None,
            range: None,
            failed: None,
            is_output_staged: false,
        };
        let (cells, results) = (layout.cells::<O>(2), results(&allocator));
        let mut own_arguments = AcVec::new_in(allocator.clone());
        own_arguments
            .extend_from_slice(&columns[..arguments])
            .unwrap();
        // SAFETY: the columns hold a value of their type for each row.
        let aggregate = unsafe {
            Aggregate::new(
                fold,
                frame,
                own_arguments,
                cells,
                results,
                &rows,
                Tier::detect(),
            )
        };
        let mut function = function(aggregate.unwrap());
        run(&mut *function, &rows, rng);
        let out = layout.load::<O>(2);
        let failed: Vec<u64> = match function.failures() {
            None => vec![],
            Some(failures) => {
                let mut failed = FailedCells::new(&allocator);
                failures.move_to(0, &mut failed).unwrap();
                failed.sort();
                let row = |position| layout.order().row(position) as u64;
                (0..len)
                    .filter(|&position| failed.find(row(position), 0).is_some())
                    .inspect(|&position| {
                        let error = failed.find(row(position), 0).unwrap();
                        assert_eq!(error.kind, ErrorKind::Message as u16);
                        assert_eq!(error.position, 42);
                    })
                    .map(|position| position as u64)
                    .collect()
            }
        };
        for (position, out) in out.into_iter().enumerate() {
            let rows: Vec<(A, B)> = frame_rows(&layout, &times, frame, position)
                .into_iter()
                .map(|row| (first[row], second[row]))
                .collect();
            let is_failed = failed.binary_search(&(position as u64)).is_ok();
            check(out, &rows, is_failed);
        }
    }
}

/// `len` values, of which a stretch, some or all, has no NULL.
fn samples<T: Sample>(rng: &mut StdRng, len: usize) -> Vec<T> {
    let from = rng.random_range(0..len);
    let dense = [0..len, from..len, 0..from, 0..0][rng.random_range(0..4)].clone();
    let sample = |position| loop {
        let value = T::sample(rng);
        if !dense.contains(&position) || !value.is_none() {
            return value;
        }
    };
    (0..len).map(sample).collect()
}

fn plain(_allocator: &QdbAllocator) -> Plain {
    Plain
}

fn assert_same(actual: f64, expected: f64) {
    assert!(
        actual.to_bits() == expected.to_bits() || actual.is_nan() && expected.is_nan(),
        "{actual} is not {expected}"
    );
}

fn assert_close(actual: f64, expected: f64, rows: usize) {
    let is_close = (actual - expected).abs() <= 1e-9 * expected.abs().max(1.0);
    assert!(
        is_close || actual.is_nan() && expected.is_nan(),
        "{actual} is not {expected} of {rows} rows"
    );
}

/// The finite values of a frame.
fn finite(rows: &[(f64, f64)]) -> Vec<f64> {
    let values = rows.iter().map(|row| row.0);
    values.filter(|value| value.is_finite()).collect()
}

#[test]
fn counts() {
    cases(|case| {
        case.check(CountRows, 0, plain, |count, rows: &[(i8, i8)], _| {
            assert_eq!(count, rows.len() as i64)
        });
        fn check<T: Sample + Nullable + CountLanes + Send + Sync>(case: &mut Case) {
            case.check(
                Count::<T>::default(),
                1,
                plain,
                |count, rows: &[(T, i8)], _| {
                    assert_eq!(
                        count,
                        rows.iter().filter(|row| !row.0.is_none()).count() as i64
                    )
                },
            );
        }
        check::<f64>(case);
        check::<i32>(case);
        check::<i64>(case);
        check::<i8>(case);
        check::<Decimal256>(case);
    });
}

#[test]
fn sums_of_doubles() {
    cases(|case| {
        let sum = |rows: &[(f64, f64)]| match finite(rows) {
            values if values.is_empty() => f64::NAN,
            values => values.iter().fold(-0.0, |sum, value| sum + value),
        };
        case.check_counted(FiniteSum::<false>, 1, |out, rows| {
            assert_same(out, sum(rows));
        });
        case.check_counted(FiniteSum::<true>, 1, |out, rows| {
            assert_same(out, sum(rows) / finite(rows).len() as f64);
        });
        case.check(SumCompensated(Kahan), 1, plain, |out, rows, _| {
            // the compensation of a sum of zeros may take their sign
            assert_eq!(out == sum(rows), !sum(rows).is_nan());
        });
        case.check(SumCompensated(WindowKahan), 1, plain, |out, rows, _| {
            assert_eq!(out == sum(rows), !sum(rows).is_nan());
        });
    });
    // Classic Kahan yields 0.0 on [1e16, 1.0, -1e16] (unlike Neumaier's 1.0),
    // and lane merges preserve the incoming compensation term when |from.0| >> |from.1|.
    let seq = [1e16_f64, 1.0, -1e16]
        .into_iter()
        .fold((0.0_f64, 0.0_f64), WindowKahan::add);
    assert_eq!(WindowKahan::finish(seq), 0.0);
    let merged = WindowKahan::merge((-1e16_f64, 0.0), (1e16_f64, 0.25));
    assert_eq!(WindowKahan::finish(merged), 0.25);
}

#[test]
fn extremes() {
    cases(|case| {
        case.check(Max::<f64>::default(), 1, plain, |out, rows, _| {
            let most = finite(rows).into_iter().max_by(f64::total_cmp);
            assert_same(out, most.unwrap_or(f64::NAN));
        });
        macro_rules! check {
            ($($ty:ty),*) => {$({
                type Row = ($ty, i8);
                let values = |rows: &[Row]| -> Vec<$ty> {
                    rows.iter().map(|row| row.0).filter(|&value| value != <$ty>::MIN).collect()
                };
                case.check(Min::<$ty>::default(), 1, plain, |out, rows: &[Row], _| {
                    assert_eq!(out, values(rows).into_iter().min().unwrap_or(<$ty>::MIN));
                });
                case.check(Max::<$ty>::default(), 1, plain, |out, rows: &[Row], _| {
                    assert_eq!(out, values(rows).into_iter().max().unwrap_or(<$ty>::MIN));
                });
            })*};
        }
        check!(i8, i16, i32, i64);
        macro_rules! check_wide {
            ($($ty:ty),*) => {$({
                type Row = ($ty, i8);
                // the highest word is signed, the others follow it unsigned
                let order = |value: &$ty| {
                    let mut words = value.0;
                    words[0] ^= 1 << 63;
                    words
                };
                let values = |rows: &[Row]| -> Vec<$ty> {
                    rows.iter().map(|row| row.0).filter(|value| !value.is_null()).collect()
                };
                case.check_as(Min::<$ty>::default(), 1, plain, |out: $ty, rows: &[Row], _| {
                    let least = values(rows).into_iter().min_by_key(order);
                    assert_eq!(out, least.unwrap_or(<$ty>::NULL));
                });
                case.check_as(Max::<$ty>::default(), 1, plain, |out: $ty, rows: &[Row], _| {
                    let most = values(rows).into_iter().max_by_key(order);
                    assert_eq!(out, most.unwrap_or(<$ty>::NULL));
                });
            })*};
        }
        check_wide!(Decimal128, Decimal256);
    });
}

/// A multiple of 1 / [`Fine::UNITS`], of any magnitude up to a million: most sums of them round.
#[derive(Copy, Clone, Debug, Default)]
#[repr(transparent)]
struct Fine(f64);

// SAFETY: it is a double.
unsafe impl Value for Fine {}

impl Fine {
    const UNITS: f64 = (1u64 << 52) as f64;

    /// The exact number of units of `value`.
    fn units(value: f64) -> i128 {
        (value * Self::UNITS) as i128
    }
}

impl Sample for Fine {
    fn sample(rng: &mut StdRng) -> Self {
        let units = rng.random_range(-(1i64 << 52)..1 << 52) as f64;
        Self(units / Self::UNITS * f64::from(1 << rng.random_range(0..20)))
    }

    fn is_none(&self) -> bool {
        false
    }
}

/// A sum of `n` values rounds with each addition. In any order that leaves it off by at most
/// `k / (2^53 - k)` of the sum of the absolute values, where no value goes through more than `k`
/// additions: `n - 1` at most, and no more than those that [`tree`](crate::kernel::window::tree)
/// counts.
#[test]
fn sums_that_round_are_within_their_bound() {
    // 4 tasks have 64 blocks, and so 4 states above them
    const LEVELS: usize = 2;
    const MOST: usize = TASK + BLOCK + 3 * FANOUT * LEVELS;
    let rounded = std::cell::Cell::new(0);
    cases(|case| {
        case.check_counted(FiniteSum::<false>, 1, |sum, rows: &[(Fine, i8)]| {
            if rows.is_empty() {
                return assert!(sum.is_nan());
            }
            let units = || rows.iter().map(|(Fine(value), _)| Fine::units(*value));
            let (exact, absolute) = (units().sum::<i128>(), units().map(i128::abs).sum::<i128>());
            let (off, additions) = (
                (Fine::units(sum) - exact).abs(),
                (rows.len() - 1).min(MOST) as i128,
            );
            assert!(
                off * ((1 << 53) - additions) <= additions * absolute,
                "{sum} is {off} units off, of {} rows",
                rows.len()
            );
            rounded.set(rounded.get() + (off > 0) as usize);
        });
    });
    assert!(rounded.get() > 10_000, "{}", rounded.get());
}

/// The rows whose values are both finite, `[y, x]`.
fn pairs(rows: &[(f64, f64)]) -> Vec<(f64, f64)> {
    let is_pair = |row: &(f64, f64)| row.0.is_finite() && row.1.is_finite();
    rows.iter().copied().filter(is_pair).collect()
}

/// The sum of the products of the differences from the means.
fn products(rows: &[(f64, f64)], a: fn(&(f64, f64)) -> f64, b: fn(&(f64, f64)) -> f64) -> f64 {
    let count = rows.len() as f64;
    let mean = |of: fn(&(f64, f64)) -> f64| rows.iter().map(of).sum::<f64>() / count;
    let (mean_a, mean_b) = (mean(a), mean(b));
    rows.iter()
        .map(|row| (a(row) - mean_a) * (b(row) - mean_b))
        .sum()
}

#[test]
fn deviations() {
    type Result = fn([f64; 2], f64) -> f64;
    let results: [(Result, Result, f64, bool); 4] = [
        (Variance::population, OfSquares::var_pop, 0.0, false),
        (Variance::sample, OfSquares::var_samp, 1.0, false),
        (
            Variance::population_deviation,
            OfSquares::stddev_pop,
            0.0,
            true,
        ),
        (
            Variance::sample_deviation,
            OfSquares::stddev_samp,
            1.0,
            true,
        ),
    ];
    cases(|case| {
        let (of_moments, of_powers, less, is_root) = results[case.rng.random_range(0..4)];
        let expected = |rows: &[(f64, f64)]| {
            let rows: Vec<(f64, f64)> = finite(rows).into_iter().map(|x| (x, x)).collect();
            let divisor = rows.len() as f64 - less;
            if divisor <= 0.0 {
                return f64::NAN;
            }
            let variance = products(&rows, |row| row.0, |row| row.1) / divisor;
            if is_root {
                variance.sqrt()
            } else {
                variance
            }
        };
        case.check(
            Statistic::new(Variance, of_moments),
            1,
            plain,
            |out, rows, _| {
                assert_close(out, expected(rows), rows.len());
            },
        );
        case.check_counted(Powers::new(OfSquares, of_powers), 1, |out, rows| {
            assert_close(out, expected(rows), rows.len());
        });
    });
}

#[test]
fn squares_without_a_double_have_no_deviation() {
    let of = |rows: &[f64], result: fn([f64; 2], f64) -> f64| {
        let fold = Powers::new(OfSquares, result);
        let add = |state, &value: &f64| fold.add(state, Doubles([value]));
        fold.finish(rows.iter().fold(fold.empty(), add))
    };
    for result in [
        OfSquares::var_pop,
        OfSquares::var_samp,
        OfSquares::stddev_pop,
        OfSquares::stddev_samp,
    ] {
        assert!(of(&[f64::MAX, 0.0], result).is_nan());
        assert!(!of(&[1e200, -1e200, 7.0], result).is_finite());
        assert_eq!(of(&[3.0, 3.0], result), 0.0);
    }
    let fold = Powers::new(OfAll, Corr);
    let rows = [[f64::MAX, 1.0], [0.0, 2.0], [1.0, 3.0]];
    let state = rows
        .iter()
        .fold(fold.empty(), |state, &row| fold.add(state, Doubles(row)));
    assert!(fold.finish(state).is_nan());
}

#[test]
fn covariances_and_correlation() {
    cases(|case| {
        let covariance = |rows: &[(f64, f64)], less: f64| {
            let rows = pairs(rows);
            let divisor = rows.len() as f64 - less;
            if divisor <= 0.0 {
                return f64::NAN;
            }
            products(&rows, |row| row.0, |row| row.1) / divisor
        };
        case.check(
            Statistic::new(Covariance, Covariance::population),
            2,
            plain,
            |out, rows, _| assert_close(out, covariance(rows, 0.0), rows.len()),
        );
        case.check_counted(Powers::new(OfPairs, CovarPop), 2, |out, rows| {
            assert_close(out, covariance(rows, 0.0), rows.len())
        });
        case.check(
            Statistic::new(Covariance, Covariance::sample),
            2,
            plain,
            |out, rows, _| assert_close(out, covariance(rows, 1.0), rows.len()),
        );
        case.check_counted(Powers::new(OfPairs, CovarSamp), 2, |out, rows| {
            assert_close(out, covariance(rows, 1.0), rows.len())
        });
        let correlation = |rows: &[(f64, f64)]| {
            let rows = pairs(rows);
            let squares_y = products(&rows, |row| row.0, |row| row.0);
            let squares_x = products(&rows, |row| row.1, |row| row.1);
            if rows.len() < 2 || squares_x < 1e-9 || squares_y < 1e-9 {
                return f64::NAN;
            }
            products(&rows, |row| row.0, |row| row.1) / (squares_x * squares_y).sqrt()
        };
        case.check(
            Statistic::new(Bivariate, Bivariate::correlation),
            2,
            plain,
            |out, rows, _| assert_close(out, correlation(rows), rows.len()),
        );
        case.check_counted(Powers::new(OfAll, Corr), 2, |out, rows| {
            assert_close(out, correlation(rows), rows.len())
        });
    });
}

/// The sum of the values that are not NULL, and their number.
fn sum_of<T: Nullable>(rows: &[(T, i8)], wide: fn(T) -> I256) -> (I256, usize) {
    let values = rows
        .iter()
        .map(|row| row.0)
        .filter(|value| !value.is_null());
    values.fold((I256::of(0), 0), |(sum, count), value| {
        (sum.wrapping_add(wide(value)), count + 1)
    })
}

/// `sum / count` to the nearest integer, a half to the even one.
fn rounded(sum: I256, count: usize) -> I256 {
    let count = U256::of(count as u128);
    let (quotient, rest) = sum.magnitude().div_rem(count);
    let twice = rest.wrapping_add(rest);
    let is_up = twice > count || twice == count && quotient.is_odd();
    let magnitude = quotient.wrapping_add(U256::of(is_up as u128));
    magnitude.signed(sum.is_negative())
}

#[test]
fn sums_and_averages_of_decimals() {
    cases(|case| {
        macro_rules! check {
            ($($ty:ty, $precision:expr, $wide:expr;)*) => {$({
                type Row = ($ty, i8);
                let wide: fn($ty) -> I256 = $wide;
                let sum = DecimalSum::<$ty, Sum>::default();
                case.check_as(sum, 1, plain, |out: <<$ty as Decimal>::Total as StoredTotal>::Out, rows: &[Row], _| {
                    let (sum, count) = sum_of(rows, wide);
                    if count == 0 {
                        assert_eq!(out, <<$ty as Decimal>::Total as StoredTotal>::NULL.store());
                    } else {
                        assert_eq!(<_ as Stored>::wide(out), sum);
                    }
                });
                // to two digits more
                let ty = SqlType::decimal($precision, 1);
                let result = SqlType::decimal(38, 3);
                let mean = DecimalSum::<$ty, Mean>::default();
                let is_sliding = case.rng.random();
                let results = |allocator: &QdbAllocator| {
                    Finished::mean::<$ty>(ty, result, is_sliding, 42, allocator).unwrap()
                };
                case.check_as(mean, 1, results, |out: Decimal128, rows: &[Row], is_failed| {
                    let (sum, count) = sum_of(rows, wide);
                    assert!(!is_failed);
                    if count == 0 {
                        assert!(out.is_null());
                    } else {
                        let sum = sum.magnitude().wrapping_mul(U256::of(100)).signed(sum.is_negative());
                        assert_eq!(out.wide(), rounded(sum, count));
                    }
                });
            })*};
        }
        check! {
            i8, 2, |value| I256::of(value as i128);
            i16, 4, |value| I256::of(value as i128);
            i32, 9, |value| I256::of(value as i128);
            i64, 18, |value| I256::of(value as i128);
        }
        case.check_as(
            DecimalSum::<Decimal128, Sum>::default(),
            1,
            plain,
            |out: Decimal256, rows: &[(Decimal128, i8)], _| {
                let (sum, count) = sum_of(rows, Stored::wide);
                if count == 0 {
                    assert!(out.is_null());
                } else {
                    assert_eq!(out.wide(), sum);
                }
            },
        );
    });
}

#[test]
fn sums_of_wide_decimals_fail_alone() {
    let mut failures = 0;
    cases(|case| {
        let ty = SqlType::decimal(76, 0);
        let (is_mean, is_sliding): (bool, bool) = (case.rng.random(), case.rng.random());
        let results = |allocator: &QdbAllocator| {
            let results = if is_mean {
                Finished::mean::<Decimal256>(ty, ty, is_sliding, 42, allocator)
            } else {
                Finished::sum::<Decimal256>(ty, 42, allocator)
            };
            results.unwrap()
        };
        case.check_as(
            DecimalSum::<Decimal256, Mean>::default(),
            1,
            results,
            |out: Decimal256, rows: &[(Decimal256, i8)], is_failed| {
                let (sum, count) = sum_of(rows, Stored::wide);
                // the largest values are all alike, and as many never add up to so many bits
                let largest = pow10(76).wrapping_sub(U256::ONE);
                let large: i32 = rows
                    .iter()
                    .filter(|row| !row.0.is_null() && row.0.wide().magnitude() == largest)
                    .map(|row| if row.0.wide().is_negative() { -1 } else { 1 })
                    .sum();
                let is_large = if is_mean && is_sliding {
                    // 2^255 is 5.8 * 10^76
                    large.abs() > 5
                } else {
                    large.abs() > 1 || sum.magnitude() >= pow10(76)
                };
                assert_eq!(is_failed, is_large);
                failures += is_failed as usize;
                if count == 0 || is_failed {
                    assert!(out.is_null());
                } else if is_mean {
                    assert_eq!(out.wide(), rounded(sum, count));
                } else {
                    assert_eq!(out.wide(), sum);
                }
            },
        );
    });
    assert!(failures > 0);
}

/// The sum of a whole partition fails in each of its rows, for one reason, which takes no memory by
/// row.
#[test]
fn rows_that_fail_together_share_their_error() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let len = 3 * TASK;
    let mut layout = Layout::new(KINDS[1], &[len], &mut rng, allocator.clone());
    let largest = pow10(76).wrapping_sub(U256::ONE).signed(false);
    let column = Argument {
        cells: layout.store(0, &vec![Decimal256(largest.words()); len]),
        width: size_of::<Decimal256>(),
    };
    let partitions = layout.marks(&layout.starts);
    let rows = Rows {
        order: layout.order(),
        partitions: &partitions,
        peers: None,
        times: None,
        is_time_descending: None,
        range: None,
        failed: None,
        is_output_staged: false,
    };
    let mut arguments = AcVec::new_in(allocator.clone());
    arguments.push(column).unwrap();
    let ty = SqlType::decimal(76, 0);
    // SAFETY: the column holds a decimal for each row.
    let mut aggregate = unsafe {
        Aggregate::new(
            DecimalSum::<Decimal256, Mean>::default(),
            Frame::from_legacy(false, UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING, false).unwrap(),
            arguments,
            layout.cells::<Decimal256>(2),
            Finished::sum::<Decimal256>(ty, 42, &allocator).unwrap(),
            &rows,
            Tier::detect(),
        )
    }
    .unwrap();
    let before = state.rss_mem_used();
    run(&mut aggregate, &rows, &mut rng);
    let taken = state.rss_mem_used() - before;
    // 16 bytes in a list that doubles its room
    assert!(taken <= 32 * len + 8 * 1024, "{taken} bytes for {len} rows");
    let mut failed = FailedCells::new(&allocator);
    let failures = aggregate.failures().unwrap();
    assert!(failures.move_to(0, &mut failed).unwrap());
    failed.sort();
    let text = "sum aggregation failed: an overflow occurred".encode_utf16();
    let text: Vec<u8> = text.flat_map(u16::to_le_bytes).collect();
    for position in 0..len {
        let error = failed.find(layout.order().row(position) as u64, 0).unwrap();
        // SAFETY: the failures keep the data.
        assert_eq!(unsafe { error.data() }, text.as_slice());
    }
    assert!(layout.load::<Decimal256>(2).iter().all(|out| out.is_null()));
}

/// Sliding `DecimalSum` (`SLIDES_BY_PIECE = true`, `HAS_UNDO = true`) over a bounded ROWS frame
/// reports overflow only on frames whose sum exceeds Decimal256 range, and recovers with exact
/// results once overflowing rows leave the frame; multi-batch streaming `Single` for
/// `Decimal64 -> Decimal128` and `Decimal128 -> Decimal256` handles NULLs and `renew()`.
#[test]
fn decimal_sliding_undo_recovers_after_overflow_and_streams_across_batches() {
    use crate::kernel::expr::tests::layouts::Column;
    use crate::kernel::fixtures::{long, read};
    use crate::kernel::row_store::RowBatch;
    use crate::kernel::window::create::Family;
    use crate::kernel::window::operator::{
        CallOver, Kept, Order, WindowInput, WindowSpec, WindowStream,
    };

    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());

    // 1) Bounded sliding ROWS 2 PRECEDING on DECIMAL256 SUM and AVG:
    //    rows = [10, 20, MAX, 1, 0, 0, 30, 40, NULL, 50]
    //    Frame [-2..=0]:
    //      r0: [10]          -> 10
    //      r1: [10, 20]      -> 30
    //      r2: [10, 20, MAX] -> OVERFLOW (> 10^76 - 1)
    //      r3: [20, MAX, 1]  -> OVERFLOW
    //      r4: [MAX, 1, 0]   -> OVERFLOW
    //      r5: [1, 0, 0]     -> 1 (recovered after MAX slid out!)
    //      r6: [0, 0, 30]    -> 30
    //      r7: [0, 30, 40]   -> 70
    //      r8: [30, 40, NULL]-> 70
    //      r9: [40, NULL, 50]-> 90
    let max_d = Decimal256(pow10(76).wrapping_sub(U256::ONE).signed(false).words());
    let d_of = |v: i128| Decimal256(I256::of(v).words());
    let values = vec![
        d_of(10),
        d_of(20),
        max_d,
        d_of(1),
        d_of(0),
        d_of(0),
        d_of(30),
        d_of(40),
        Decimal256::NULL,
        d_of(50),
    ];
    let len = values.len();
    for is_mean in [false, true] {
        let mut layout = Layout::new(KINDS[0], &[len], &mut rng, allocator.clone());
        let column = Argument {
            cells: layout.store(0, &values),
            width: size_of::<Decimal256>(),
        };
        let partitions = layout.marks(&layout.starts);
        let rows = Rows {
            order: layout.order(),
            partitions: &partitions,
            peers: None,
            times: None,
            is_time_descending: None,
            range: None,
            failed: None,
            is_output_staged: false,
        };
        let mut arguments = AcVec::new_in(allocator.clone());
        arguments.push(column).unwrap();
        let ty = SqlType::decimal(76, 0);
        let results = if is_mean {
            Finished::mean::<Decimal256>(ty, ty, true, 7, &allocator).unwrap()
        } else {
            Finished::sum::<Decimal256>(ty, 7, &allocator).unwrap()
        };
        // SAFETY: `column` holds `len` Decimal256 values.
        let mut agg = unsafe {
            Aggregate::new(
                DecimalSum::<Decimal256, Mean>::default(),
                Frame::from_legacy(false, -2, 0, false).unwrap(),
                arguments,
                layout.cells::<Decimal256>(2),
                results,
                &rows,
                Tier::detect(),
            )
        }
        .unwrap();
        run(&mut agg, &rows, &mut rng);
        let mut failed = FailedCells::new(&allocator);
        if let Some(f) = agg.failures() {
            f.move_to(0, &mut failed).unwrap();
            failed.sort();
        }
        let out = layout.load::<Decimal256>(2);
        let expected_sum: &[Option<i128>] = &[
            Some(10),
            Some(30),
            None,
            None,
            None,
            Some(1),
            Some(30),
            Some(70),
            Some(70),
            Some(90),
        ];
        // For AVG (Mean), 2^255 is 5.8 * 10^76 so MAX + 30 fits in I256 and produces exact half-to-even means.
        // `max_d = 10^76 - 1` is divisible by 3: `third = (10^76 - 1) / 3 = 333...3` (76 threes).
        let (third_u, rem3) = pow10(76).wrapping_sub(U256::ONE).div_rem(U256::of(3));
        assert_eq!(rem3, U256::ZERO);
        let third = third_u.signed(false);
        let expected_avg: [I256; 10] = [
            I256::of(10),
            I256::of(15),
            third.wrapping_add(I256::of(10)),
            third.wrapping_add(I256::of(7)),
            third,
            I256::of(0),
            I256::of(10),
            I256::of(23),
            I256::of(35),
            I256::of(45),
        ];
        for r in 0..len {
            let is_err = failed.find(r as u64, 0).is_some();
            if !is_mean {
                match expected_sum[r] {
                    None => {
                        assert!(is_err, "row {r} must overflow");
                        assert!(out[r].is_null());
                    }
                    Some(v) => {
                        assert!(!is_err, "row {r} must recover without overflow");
                        assert_eq!(out[r].wide(), I256::of(v), "row {r}");
                    }
                }
            } else {
                assert!(!is_err, "AVG row {r} fits within I256 before dividing");
                assert!(!out[r].is_null());
                assert_eq!(out[r].wide(), expected_avg[r], "AVG row {r}");
            }
        }
    }

    // 1b) 6-row `max_d` sliding window (ROWS 5 PRECEDING) exercising `OfSliding`'s I256 overflow
    //     (6 * (10^76 - 1) > 2^255 - 1) at row 6 and exact recovery once `max_d` slides out.
    {
        let values6 = vec![
            d_of(6),
            max_d,
            max_d,
            max_d,
            max_d,
            max_d,
            max_d,
            d_of(1),
            d_of(2),
            d_of(3),
            d_of(4),
            d_of(5),
            d_of(6),
        ];
        let len6 = values6.len();
        let (third_u, _) = pow10(76).wrapping_sub(U256::ONE).div_rem(U256::of(3));
        let (q6_u, rem6) = pow10(76).wrapping_sub(U256::ONE).div_rem(U256::of(6));
        assert_eq!(rem6, U256::of(3));
        let third = third_u.signed(false);
        let half_p10 = pow10(75).wrapping_mul(U256::of(5)).signed(false);
        let three_qtr_p10 = pow10(74).wrapping_mul(U256::of(75)).signed(false);
        let four_fifth_p10 = pow10(75).wrapping_mul(U256::of(8)).signed(false);
        let mul_q6 = |k: u128, add: i128| {
            q6_u.wrapping_mul(U256::of(k))
                .signed(false)
                .wrapping_add(I256::of(add))
        };
        let expected_avg6: [Option<I256>; 13] = [
            Some(I256::of(6)),                                         // r0: [6] / 1
            Some(half_p10.wrapping_add(I256::of(2))), // r1: (10^76 + 5) / 2 = 5*10^75 + 2.5 -> +2
            Some(third.wrapping_add(third).wrapping_add(I256::of(2))), // r2: (2*max_d + 6) / 3
            Some(three_qtr_p10.wrapping_add(I256::of(1))), // r3: (3*10^76 + 3) / 4 = 75*10^74 + 0.75 -> +1
            Some(four_fifth_p10), // r4: (4*10^76 + 2) / 5 = 8*10^75 + 0.4 -> +0
            Some(mul_q6(5, 4)),   // r5: (5*max_d + 6) / 6 = 5*q6 + 3.5 -> +4
            None,                 // r6: 6*max_d overflows I256!
            Some(mul_q6(5, 3)),   // r7: (5*max_d + 1) / 6 = 5*q6 + 2.666 -> +3 (I256 recovers!)
            Some(mul_q6(4, 2)),   // r8: (4*max_d + 3) / 6 = 4*q6 + 2.5 -> +2
            Some(mul_q6(3, 2)),   // r9: (3*max_d + 6) / 6 = 3*q6 + 2.5 -> +2
            Some(mul_q6(2, 3)),   // r10: (2*max_d + 10) / 6 = 2*q6 + 2.666 -> +3
            Some(mul_q6(1, 3)),   // r11: (max_d + 15) / 6 = q6 + 3
            Some(I256::of(4)),    // r12: 21 / 6 = 3.5 -> 4
        ];
        for is_mean in [false, true] {
            let mut layout = Layout::new(KINDS[0], &[len6], &mut rng, allocator.clone());
            let column = Argument {
                cells: layout.store(0, &values6),
                width: size_of::<Decimal256>(),
            };
            let partitions = layout.marks(&layout.starts);
            let rows = Rows {
                order: layout.order(),
                partitions: &partitions,
                peers: None,
                times: None,
                is_time_descending: None,
                range: None,
                failed: None,
                is_output_staged: false,
            };
            let mut arguments = AcVec::new_in(allocator.clone());
            arguments.push(column).unwrap();
            let ty = SqlType::decimal(76, 0);
            let results = if is_mean {
                Finished::mean::<Decimal256>(ty, ty, true, 7, &allocator).unwrap()
            } else {
                Finished::sum::<Decimal256>(ty, 7, &allocator).unwrap()
            };
            let mut agg = unsafe {
                Aggregate::new(
                    DecimalSum::<Decimal256, Mean>::default(),
                    Frame::from_legacy(false, -5, 0, false).unwrap(),
                    arguments,
                    layout.cells::<Decimal256>(2),
                    results,
                    &rows,
                    Tier::detect(),
                )
            }
            .unwrap();
            run(&mut agg, &rows, &mut rng);
            let mut failed = FailedCells::new(&allocator);
            if let Some(f) = agg.failures() {
                f.move_to(0, &mut failed).unwrap();
                failed.sort();
            }
            let out = layout.load::<Decimal256>(2);
            for r in 0..len6 {
                let is_err = failed.find(r as u64, 0).is_some();
                if !is_mean {
                    match r {
                        0 => {
                            assert!(!is_err);
                            assert_eq!(out[r].wide(), I256::of(6));
                        }
                        12 => {
                            assert!(
                                !is_err,
                                "SUM must recover at row 12 after 6x max_d slides out"
                            );
                            assert_eq!(out[r].wide(), I256::of(21));
                        }
                        _ => {
                            assert!(is_err, "SUM row {r} must overflow");
                            assert!(out[r].is_null());
                        }
                    }
                } else {
                    match expected_avg6[r] {
                        None => {
                            assert!(is_err, "AVG row {r} must overflow I256 inside OfSliding");
                            assert!(out[r].is_null());
                        }
                        Some(exp) => {
                            assert!(!is_err, "AVG row {r} must succeed/recover");
                            assert_eq!(out[r].wide(), exp, "6-row AVG row {r}");
                        }
                    }
                }
            }
        }
    }

    // 2) Multi-batch streaming Single for Decimal64->128 and Decimal128->256 with NULLs + renew().
    let n_rows = 200usize;
    let d64_ty = SqlType::decimal(18, 2);
    let d128_ty = SqlType::decimal(38, 2);
    let d256_ty = SqlType::decimal(76, 2);
    let mut d64_cells = Vec::with_capacity(n_rows);
    let mut d128_cells = Vec::with_capacity(n_rows);
    let mut d64_vals = Vec::with_capacity(n_rows);
    let mut d128_vals = Vec::with_capacity(n_rows);
    for i in 0..n_rows {
        if i % 7 == 0 {
            d64_cells.push(long(i64::MIN));
            let mut null128 = Vec::with_capacity(16);
            null128.extend_from_slice(&(i64::MIN as u64).to_le_bytes());
            null128.extend_from_slice(&0u64.to_le_bytes());
            d128_cells.push(Some(null128));
            d64_vals.push(None);
            d128_vals.push(None);
        } else {
            let v = (i as i64) * 100 - 5_000;
            d64_cells.push(long(v));
            d64_vals.push(Some(v as i128));
            let w = (v as i128) * 1_000_000_000_000i128;
            let be = [(w >> 64) as u64, w as u64];
            let mut bytes = Vec::with_capacity(16);
            bytes.extend_from_slice(&be[0].to_le_bytes());
            bytes.extend_from_slice(&be[1].to_le_bytes());
            d128_cells.push(Some(bytes));
            d128_vals.push(Some(w));
        }
    }
    let col64 = Column::fixed(d64_ty, &d64_cells);
    let col128 = Column::fixed(d128_ty, &d128_cells);
    let kept = [
        Kept { column: 0, ty: d64_ty, is_output: false },
        Kept { column: 1, ty: d128_ty, is_output: false },
    ];
    let orders = [Order {
        keys: &[],
        delivered_keys: 0,
        has_exact_peers: false,
    }];
    let calls = [
        CallOver {
            family: Family::Sum,
            args: &[0],
            result: d128_ty,
            frame: Frame::from_legacy(false, -19, 0, false).unwrap(),
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Sum,
            args: &[1],
            result: d256_ty,
            frame: Frame::from_legacy(false, -19, 0, false).unwrap(),
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
    ];
    let spec = std::sync::Arc::new_in(
        WindowSpec::new(&[], &kept, &orders, &calls, None, &allocator).unwrap(),
        allocator.clone(),
    );
    let mut stream = WindowStream::new(std::sync::Arc::clone(&spec), 1, 0, &allocator).unwrap();
    let mut out_batch = RowBatch::new(&allocator);
    for execution in 0..2 {
        if execution > 0 {
            stream.renew();
        }
        // SAFETY: single driver `0`, morsel `0`.
        unsafe { stream.begin(0, 0) }.unwrap();
        let mut got = Vec::new();
        for start in (0..n_rows).step_by(23) {
            let chunk = 23.min(n_rows - start);
            let mut d0 = col64.desc();
            let mut d1 = col128.desc();
            d0.identity_start = start as i32;
            d1.identity_start = start as i32;
            let descs = [d0, d1];
            let input = WindowInput {
                columns: &descs,
                rows: chunk,
                first_token: start as u64,
                lasting: &[0, 0],
                owners: &[],
            };
            // SAFETY: descriptors live for the push.
            let mut p = unsafe { stream.push(0, &input, &mut out_batch) }.unwrap();
            got.extend(read(out_batch.columns(), out_batch.rows()));
            while p == crate::kernel::progress::Progress::HasOutput {
                p = unsafe { stream.next(0, &mut out_batch) }.unwrap();
                got.extend(read(out_batch.columns(), out_batch.rows()));
            }
        }
        assert_eq!(got.len(), n_rows);
        for i in 0..n_rows {
            let lo = i.saturating_sub(19);
            let exp64: Option<i128> = d64_vals[lo..=i]
                .iter()
                .flatten()
                .copied()
                .reduce(|a, b| a + b);
            let exp128: Option<i128> = d128_vals[lo..=i]
                .iter()
                .flatten()
                .copied()
                .reduce(|a, b| a + b);
            match exp64 {
                None => {
                    let bytes = got[i][2].as_deref().unwrap();
                    let hi = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
                    let lo_w = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
                    assert_eq!((hi, lo_w), (i64::MIN as u64, 0), "exec={execution} row={i}");
                }
                Some(v) => {
                    let bytes = got[i][2].as_deref().unwrap();
                    let hi = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
                    let lo_w = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
                    let got_v = ((hi as u128) << 64 | lo_w as u128) as i128;
                    assert_eq!(got_v, v, "exec={execution} row={i}");
                }
            }
            match exp128 {
                None => {
                    let bytes = got[i][3].as_deref().unwrap();
                    let mut w = [0u64; 4];
                    for k in 0..4 {
                        w[k] = u64::from_le_bytes(bytes[k * 8..(k + 1) * 8].try_into().unwrap());
                    }
                    assert!(Decimal256(w).is_null(), "exec={execution} row={i}");
                }
                Some(v) => {
                    let bytes = got[i][3].as_deref().unwrap();
                    let mut w = [0u64; 4];
                    for k in 0..4 {
                        w[k] = u64::from_le_bytes(bytes[k * 8..(k + 1) * 8].try_into().unwrap());
                    }
                    assert_eq!(
                        Decimal256(w).wide(),
                        I256::of(v),
                        "exec={execution} row={i}"
                    );
                }
            }
        }
    }
    drop(out_batch);
    drop(stream);
    drop(spec);
    assert_eq!(state.rss_mem_used(), 0);
}

/// A decimal in 256 bits.
trait Stored {
    fn wide(self) -> I256;
}

impl Stored for i64 {
    fn wide(self) -> I256 {
        I256::of(self as i128)
    }
}

impl Stored for Decimal128 {
    fn wide(self) -> I256 {
        I256::of(((self.0[0] as u128) << 64 | self.0[1] as u128) as i128)
    }
}

impl Stored for Decimal256 {
    fn wide(self) -> I256 {
        I256::of_words(self.0)
    }
}
