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

//! Counts, sums, averages, extremes, bits, places and statistics.

use super::{is_equal, mixed, tiers, Bench, Checks, Column, Outcome, ROWS};
use crate::allocator::TestAllocatorState;
use crate::kernel::agg::bits::{And, Bools, NullableBits, Or, PlainAnd, PlainBits, Xor};
use crate::kernel::agg::count::{ConstantGeomean, Count, CountRows};
use crate::kernel::agg::extreme::{Max, Min};
use crate::kernel::agg::fold::{Fold, FoldKernel};
use crate::kernel::agg::haversine::Haversine;
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::ordered::IsOrdered;
use crate::kernel::agg::place::{ByKey, ByToken, NotNull, Place};
use crate::kernel::agg::statistics::{
    Bivariate, Covariance, Kurtosis, Skewness, Statistic, Variance, Vwap, WeightedAverage,
    WeightedDeviation,
};
use crate::kernel::agg::sum::{
    AvgDouble, AvgNarrow, AvgWhole, Geomean, Kahan, Neumaier, SumCompensated, SumCounted, SumFloat,
    SumLong256, SumNarrow,
};
use crate::kernel::agg::types::*;
use crate::kernel::agg::{Aggregate, SharedStates, States};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::ops::fdlibm;
use crate::kernel::expr::tests::decimal::Paper;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, Sel, Value};
use crate::kernel::simd::Tier;
use rand::rngs::StdRng;
use rand::RngExt;

/// Checks a fold of one argument over all sizes and tiers.
fn check_fold<T: Value, F: Fold<Row = T>>(
    name: &str,
    fold: F,
    result: SqlType,
    specials: &[T],
    random: impl Fn(&mut StdRng) -> T,
    expected: impl Fn(&[T]) -> F::Out,
) {
    check_close(name, fold, result, specials, random, expected, |_| None);
}

/// As [`check_fold`], for a double that may miss by the error `tolerance` gives for
/// the values.
fn check_close<T: Value, F: Fold<Row = T>>(
    name: &str,
    fold: F,
    result: SqlType,
    specials: &[T],
    random: impl Fn(&mut StdRng) -> T,
    expected: impl Fn(&[T]) -> F::Out,
    tolerance: impl Fn(&[T]) -> Option<f64>,
) {
    let mut bench = Bench::new();
    for tier in tiers() {
        for rows in ROWS {
            // specials alone in short runs, and few of them in long ones
            for is_dense in [true, false] {
                let values = match is_dense {
                    true => mixed(&mut bench.rng, rows, specials, &random),
                    false => (0..rows)
                        .map(|_| random(&mut bench.rng))
                        .collect::<Vec<T>>(),
                };
                let aggregate = FoldKernel::new(fold, tier);
                let checks = Checks {
                    name: format!("{name} over {rows} rows on {:?}", tier.isa()),
                    aggregate: &aggregate,
                    columns: vec![Column::of(&values)],
                    result,
                    is_ordered: false,
                    merges: true,
                };
                let pick =
                    |rows: &[usize]| -> Vec<T> { rows.iter().map(|&row| values[row]).collect() };
                bench.check(
                    &checks,
                    &|rows| Outcome::of(expected(&pick(rows))),
                    &|a, b, rows| {
                        a == b
                            || tolerance(&pick(rows)).is_some_and(|tolerance| {
                                let [a, b] = [a, b].map(|outcome| match outcome {
                                    Outcome::Bytes(bytes) if bytes.len() == 8 => {
                                        f64::from_le_bytes(bytes.as_slice().try_into().unwrap())
                                    }
                                    _ => panic!("not a double"),
                                });
                                (a - b).abs() <= tolerance
                            })
                    },
                );
            }
        }
    }
}

const DOUBLES: [f64; 17] = [
    f64::NAN,
    f64::INFINITY,
    f64::NEG_INFINITY,
    0.0,
    -0.0,
    f64::MIN_POSITIVE,
    5e-324,
    -5e-324,
    f64::MAX,
    f64::MIN,
    1.0,
    -1.0,
    0.1,
    1e17,
    -2.5e-300,
    // a signaling NaN
    f64::from_bits(0x7ff0_0000_0000_0001),
    f64::from_bits(0xfff8_0000_0000_0001),
];
const INTS: [i32; 7] = [i32::MIN, i32::MIN + 1, -1, 0, 1, i32::MAX - 1, i32::MAX];
const LONGS: [i64; 7] = [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX];
const SHORTS: [Short; 5] = [
    Short(i16::MIN),
    Short(-1),
    Short(0),
    Short(1),
    Short(i16::MAX),
];
const BOOLS: [Bool; 2] = [Bool(0), Bool(1)];

/// Doubles whose sums are exact in any order.
fn exact(rng: &mut StdRng) -> f64 {
    rng.random_range(-1_000_000..1_000_000) as f64 * 0.25
}

#[test]
fn counts() {
    fn check<T: Nullable + Send + Sync>(
        name: &str,
        specials: &[T],
        random: impl Fn(&mut StdRng) -> T,
        nulls: impl Fn(T) -> bool,
    ) {
        check_fold(
            name,
            Count::<T>::default(),
            SqlType::LONG,
            specials,
            random,
            |values| values.iter().filter(|&&value| !nulls(value)).count() as i64,
        );
    }
    check(
        "count(double)",
        &DOUBLES,
        |rng| rng.random(),
        |v| v.is_nan() || v.is_infinite(),
    );
    check(
        "count(float)",
        &[f32::NAN, f32::INFINITY, f32::NEG_INFINITY, 0.0, f32::MAX],
        |rng| rng.random(),
        |v| v.is_nan() || v.is_infinite(),
    );
    check("count(int)", &INTS, |rng| rng.random(), |v| v == i32::MIN);
    check("count(long)", &LONGS, |rng| rng.random(), |v| v == i64::MIN);
    check(
        "count(decimal8)",
        &[i8::MIN, 0, i8::MAX],
        |rng| rng.random(),
        |v| v == i8::MIN,
    );
    check(
        "count(decimal16)",
        &[i16::MIN, 0, i16::MAX],
        |rng| rng.random(),
        |v| v == i16::MIN,
    );
    check(
        "count(ipv4)",
        &[Ipv4(0), Ipv4(1), Ipv4(u32::MAX)],
        |rng| Ipv4(rng.random()),
        |v| v.0 == 0,
    );
    check(
        "count(char)",
        &[Char(0), Char(1), Char(u16::MAX)],
        |rng| Char(rng.random()),
        |v| v.0 == 0,
    );
    check(
        "count(geobyte)",
        &[GeoByte(-1), GeoByte(0)],
        |rng| GeoByte(rng.random()),
        |v| v.0 == -1,
    );
    check(
        "count(geoshort)",
        &[GeoShort(-1), GeoShort(0)],
        |rng| GeoShort(rng.random()),
        |v| v.0 == -1,
    );
    check(
        "count(geoint)",
        &[GeoInt(-1), GeoInt(0)],
        |rng| GeoInt(rng.random()),
        |v| v.0 == -1,
    );
    check(
        "count(geolong)",
        &[GeoLong(-1), GeoLong(0)],
        |rng| GeoLong(rng.random()),
        |v| v.0 == -1,
    );
    let min = i64::MIN as u64;
    check(
        "count(uuid)",
        &[
            Uuid([min, min]),
            Uuid([min, 0]),
            Uuid([0, min]),
            Uuid([0, 0]),
        ],
        |rng| Uuid(rng.random()),
        |v| v.0 == [min, min],
    );
    check(
        "count(long256)",
        &[
            Long256([min; 4]),
            // three of the four words of NULL
            Long256([min, min, min, 0]),
            Long256([min, min, 0, min]),
            Long256([min, 0, min, min]),
            Long256([0, min, min, min]),
            Long256([0; 4]),
        ],
        |rng| Long256(rng.random()),
        |v| v.0 == [min; 4],
    );
    check(
        "count(decimal128)",
        &[
            Decimal128([min, 0]),
            Decimal128([min, 1]),
            Decimal128(smallest(38).words()),
            Decimal128([0, 0]),
            Decimal128([0, min]),
        ],
        |rng| Decimal128(rng.random()),
        |v| v.0 == [min, 0],
    );
    check(
        "count(decimal256)",
        &[
            Decimal256([min, 0, 0, 0]),
            // three of the four words of NULL
            Decimal256([min, 0, 0, 1]),
            Decimal256([min, 0, 1, 0]),
            Decimal256([min, 1, 0, 0]),
            Decimal256(smallest(76).words()),
            Decimal256([0; 4]),
            Decimal256([0, min, 0, 0]),
        ],
        |rng| Decimal256(rng.random()),
        |v| v.0 == [min, 0, 0, 0],
    );
}

/// The smallest decimal of `digits` digits.
fn smallest(digits: usize) -> Paper {
    Paper::of(1).minus(&Paper::power(digits))
}

#[test]
fn count_star_counts_every_row() {
    let mut bench = Bench::new();
    for tier in tiers() {
        for rows in ROWS {
            let aggregate = FoldKernel::new(CountRows, tier);
            let checks = Checks {
                name: "count(*)".to_string(),
                aggregate: &aggregate,
                // which the count does not read
                columns: vec![Column::of(&vec![0u8; rows])],
                result: SqlType::LONG,
                is_ordered: false,
                merges: true,
            };
            bench.check(&checks, &|rows| Outcome::of(rows.len() as i64), &is_equal);
        }
    }
}

/// An operator that knows the size of its input counts it in one call, which takes no time
/// per row: a cross join has more rows than anybody can wait for.
#[test]
fn count_star_takes_a_number_of_rows() {
    let tas = TestAllocatorState::new();
    let mut heap = Heap::new(tas.allocator());
    let rows = i64::MAX as usize;
    let count = FoldKernel::new(CountRows, Tier::detect());
    let geomean = FoldKernel::new(ConstantGeomean(2.5), Tier::detect());
    for aggregate in [&count as &dyn Aggregate, &geomean] {
        let mut word = 0u64;
        let bases = [&raw mut word as u64];
        // SAFETY: the state is one word.
        let states = unsafe { States::new(&bases, 0) };
        aggregate.init(states);
        for state in states.iter() {
            aggregate
                .update_all(&[], Sel::All(rows), state, &mut heap)
                .unwrap();
        }
        assert_eq!(word, rows as u64);
    }
}

#[test]
fn sums_of_integers() {
    fn sum(values: impl Iterator<Item = Option<i64>>) -> i64 {
        let values: Vec<i64> = values.flatten().collect();
        match values.is_empty() {
            true => i64::MIN,
            false => values.iter().map(|&value| value as i128).sum::<i128>() as i64,
        }
    }
    let int = |value: i32| (value != i32::MIN).then_some(value as i64);
    let long = |value: i64| (value != i64::MIN).then_some(value);
    check_fold(
        "sum(int)",
        SumNarrow::<i32>::default(),
        SqlType::LONG,
        &INTS,
        |rng| rng.random(),
        |v| sum(v.iter().map(|&v| int(v))),
    );
    check_fold(
        "sum(long)",
        SumCounted::<i64>::default(),
        SqlType::LONG,
        &LONGS,
        |rng| rng.random(),
        |v| sum(v.iter().map(|&v| long(v))),
    );
    // integers that add up as differences of running sums, and those just too large for that
    let limit = 1i64 << 51;
    for specials in [
        [limit - 1, -limit, 0, 1],
        [limit, -limit - 1, i64::MAX, 1 - i64::MAX],
    ] {
        check_fold(
            "sum(large long)",
            SumCounted::<i64>::default(),
            SqlType::LONG,
            &specials,
            |rng| rng.random_range(-limit..limit),
            |v| sum(v.iter().map(|&v| long(v))),
        );
    }
    check_fold(
        "sum(int), counted",
        SumCounted::<i32>::default(),
        SqlType::LONG,
        &INTS,
        |rng| rng.random(),
        |v| sum(v.iter().map(|&v| int(v))),
    );
    check_fold(
        "sum(null)",
        SumCounted::<i64>::default(),
        SqlType::LONG,
        &[i64::MIN],
        |_| i64::MIN,
        |_| i64::MIN,
    );
    check_fold(
        "sum(short)",
        SumNarrow::<Short>::default(),
        SqlType::LONG,
        &SHORTS,
        |rng| Short(rng.random()),
        |v| sum(v.iter().map(|v| Some(v.0 as i64))),
    );
}

/// The sum of the values that are not NaN, as `sum` defines it.
fn sum_of(values: &[f64]) -> f64 {
    let values: Vec<f64> = values.iter().copied().filter(|v| !v.is_nan()).collect();
    if values.is_empty() {
        return f64::NAN;
    }
    let sum = values.iter().fold(-0.0, |sum, v| sum + v);
    if sum.is_nan() {
        f64::NAN
    } else {
        sum
    }
}

#[test]
fn sums_of_doubles() {
    // infinities of both signs give NULL in any order, and one keeps its sign
    let specials = [f64::NAN, 0.0, -0.0, 0.25, -0.5, 1024.0];
    for specials in [
        specials.to_vec(),
        [&specials[..], &[f64::INFINITY]].concat(),
        [&specials[..], &[f64::NEG_INFINITY]].concat(),
        [&specials[..], &[f64::NEG_INFINITY, f64::INFINITY]].concat(),
        vec![f64::NAN],
    ] {
        let random = |rng: &mut StdRng| {
            if specials.len() == 1 {
                f64::NAN
            } else {
                exact(rng)
            }
        };
        let sum = SumFloat::<f64>::default();
        check_fold(
            "sum(double)",
            sum,
            SqlType::DOUBLE,
            &specials,
            random,
            sum_of,
        );
        check_fold(
            "avg(double)",
            AvgDouble,
            SqlType::DOUBLE,
            &specials,
            random,
            |v| {
                let count = v.iter().filter(|v| !v.is_nan()).count();
                sum_of(v) / count.max(1) as f64
            },
        );
        let floats: Vec<f32> = specials.iter().map(|&v| v as f32).collect();
        check_fold(
            "sum(float)",
            SumFloat::<f32>::default(),
            SqlType::FLOAT,
            &floats,
            |rng| {
                if floats.len() == 1 {
                    f32::NAN
                } else {
                    rng.random_range(-64..64) as f32
                }
            },
            |v| {
                let sum = sum_of(&v.iter().map(|&v| v as f64).collect::<Vec<_>>());
                if sum.is_nan() {
                    f32::NAN
                } else {
                    sum as f32
                }
            },
        );
    }
    check_fold(
        "sum(-0.0)",
        SumFloat::<f64>::default(),
        SqlType::DOUBLE,
        &[-0.0, f64::NAN],
        |_| -0.0,
        sum_of,
    );
}

#[test]
fn sums_round_as_their_additions() {
    let error = |values: &[f64]| {
        let total: f64 = values.iter().map(|v| v.abs()).sum();
        Some(total * values.len() as f64 * f64::EPSILON)
    };
    check_close(
        "sum(double)",
        SumFloat::<f64>::default(),
        SqlType::DOUBLE,
        &[0.1],
        |rng| rng.random(),
        sum_of,
        error,
    );
}

#[test]
fn averages_of_integers() {
    // the sums of these are exact in a double
    let mean = |values: Vec<i64>| match values.is_empty() {
        true => f64::NAN,
        false => values.iter().map(|&v| v as i128).sum::<i128>() as f64 / values.len() as f64,
    };
    check_fold(
        "avg(int)",
        AvgWhole::<i32>::default(),
        SqlType::DOUBLE,
        &INTS,
        |rng| rng.random(),
        |v| {
            mean(
                v.iter()
                    .filter(|&&v| v != i32::MIN)
                    .map(|&v| v as i64)
                    .collect(),
            )
        },
    );
    let longs = [
        i64::MIN,
        0,
        -1,
        1,
        1 << 40,
        -(1 << 40),
        0xFFFF_FFFF,
        -0x1_0000_0000,
    ];
    check_fold(
        "avg(long)",
        AvgWhole::<i64>::default(),
        SqlType::DOUBLE,
        &longs,
        |rng| rng.random_range(-(1 << 40)..1 << 40),
        |v| mean(v.iter().filter(|&&v| v != i64::MIN).copied().collect()),
    );
    check_close(
        "avg(large long)",
        AvgWhole::<i64>::default(),
        SqlType::DOUBLE,
        &LONGS,
        |rng| rng.random(),
        |v| mean(v.iter().filter(|&&v| v != i64::MIN).copied().collect()),
        |v| Some(v.len() as f64 * f64::EPSILON * i64::MAX as f64),
    );
    check_fold(
        "avg(short)",
        AvgNarrow::<Short>::default(),
        SqlType::DOUBLE,
        &SHORTS,
        |rng| Short(rng.random()),
        |v| mean(v.iter().map(|v| v.0 as i64).collect()),
    );
    check_fold(
        "avg(boolean)",
        AvgNarrow::<Bool>::default(),
        SqlType::DOUBLE,
        &BOOLS,
        |rng| Bool(rng.random_range(0..2)),
        |v| mean(v.iter().map(|v| v.0 as i64).collect()),
    );
}

/// The exact sum of finite doubles, by adding from the smallest exponent of any.
fn exact_sum(values: &[f64]) -> f64 {
    // Shewchuk's partials
    let mut partials: Vec<f64> = Vec::new();
    for &value in values {
        let mut x = value;
        let mut kept = Vec::new();
        for &y in &partials {
            let (large, small) = if x.abs() < y.abs() { (y, x) } else { (x, y) };
            let sum = large + small;
            let lost = small - (sum - large);
            if lost != 0.0 {
                kept.push(lost);
            }
            x = sum;
        }
        kept.push(x);
        partials = kept;
    }
    partials.iter().rev().sum()
}

#[test]
fn compensated_sums() {
    let expected = |values: &[f64]| {
        let values: Vec<f64> = values.iter().copied().filter(|v| v.is_finite()).collect();
        match values.is_empty() {
            true => f64::NAN,
            false => exact_sum(&values),
        }
    };
    let specials = [
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        0.1,
        -0.1,
        1e10,
        -1e10,
        1e-10,
    ];
    // the error of either is a few units in the last place of the sum of the
    // magnitudes, whatever the number of values
    let error = |values: &[f64]| {
        let total: f64 = values
            .iter()
            .filter(|v| v.is_finite())
            .map(|v| v.abs())
            .sum();
        Some(4.0 * total * f64::EPSILON)
    };
    let random = |rng: &mut StdRng| rng.random::<f64>() * 1e6 - 5e5;
    check_close(
        "ksum",
        SumCompensated(Kahan),
        SqlType::DOUBLE,
        &specials,
        random,
        expected,
        error,
    );
    check_close(
        "nsum",
        SumCompensated(Neumaier),
        SqlType::DOUBLE,
        &specials,
        random,
        expected,
        error,
    );
}

#[test]
fn a_compensated_sum_keeps_what_a_plain_one_loses() {
    let mut bench = Bench::new();
    let values: Vec<f64> = (0..4096)
        .map(|i| if i % 2 == 0 { 1.0 } else { 1e-17 })
        .collect();
    for tier in tiers() {
        let aggregate = FoldKernel::new(SumCompensated(Kahan), tier);
        let checks = Checks {
            name: "ksum".to_string(),
            aggregate: &aggregate,
            columns: vec![Column::of(&values)],
            result: SqlType::DOUBLE,
            is_ordered: false,
            merges: true,
        };
        let expected = |rows: &[usize]| {
            let ones = rows.iter().filter(|&&row| row % 2 == 0).count();
            Outcome::of(match rows {
                [] => f64::NAN,
                _ => ones as f64 + (rows.len() - ones) as f64 * 1e-17,
            })
        };
        bench.check(&checks, &expected, &is_equal);
    }

    // Opposite-sign large lanes merging with small residuals must not round compensation away.
    for &(big, delta, count) in &[
        (1e10_f64, 0.123_f64, 100_000usize),
        (1e16_f64, 2.0_f64, 100_000),
    ] {
        let alt: Vec<f64> = (0..count)
            .map(|i| if i % 2 == 0 { -big } else { big + delta })
            .collect();
        let exact = (count / 2) as f64 * ((big + delta) - big);
        let col = [Column::of(&alt)];
        let args = bench.vectors(&col);
        for tier in tiers() {
            let ksum = FoldKernel::new(SumCompensated(Kahan), tier);
            let nsum = FoldKernel::new(SumCompensated(Neumaier), tier);
            let mut heap = Heap::new(bench.tas.allocator());
            for (name, agg) in [
                ("ksum", &ksum as &dyn Aggregate),
                ("nsum", &nsum as &dyn Aggregate),
            ] {
                // Single run (merges 8 SIMD lanes)
                let mut g = super::Groups::new(agg, 1, 0);
                agg.update_all(&args, Sel::All(count), g.state(0), &mut heap)
                    .unwrap();
                let mut out = OwnedVector::new(8, bench.tas.allocator());
                let mut errs = CellErrors::new(bench.tas.allocator());
                let bases = g.bases(&[0]);
                agg.finish(g.states(&bases), &mut out, &mut heap, &mut errs)
                    .unwrap();
                let got = out.values::<f64>().unwrap()[0];
                assert!(
                    (got - exact).abs() <= 1e-6,
                    "{name} single-run big={big} tier={tier:?}: got={got} exact={exact}"
                );

                // Two morsels merged via `merge` (even indices in morsel 0, odd in morsel 1)
                let even_rows: Vec<u32> = (0..count as u32).step_by(2).collect();
                let odd_rows: Vec<u32> = (1..count as u32).step_by(2).collect();
                let mut g_split = super::Groups::new(agg, 2, 0);
                agg.update_all(&args, Sel::Rows(&even_rows), g_split.state(0), &mut heap)
                    .unwrap();
                agg.update_all(&args, Sel::Rows(&odd_rows), g_split.state(1), &mut heap)
                    .unwrap();
                let b0 = g_split.bases(&[0]);
                let b1 = g_split.bases(&[1]);
                agg.merge(
                    g_split.states(&b0),
                    SharedStates(g_split.states(&b1)),
                    &mut heap,
                )
                .unwrap();
                let mut out2 = OwnedVector::new(8, bench.tas.allocator());
                agg.finish(g_split.states(&b0), &mut out2, &mut heap, &mut errs)
                    .unwrap();
                let got2 = out2.values::<f64>().unwrap()[0];
                assert!(
                    (got2 - exact).abs() <= 1e-6,
                    "{name} merged-morsels big={big} tier={tier:?}: got={got2} exact={exact}"
                );
            }
        }
    }
}

#[test]
fn geomeans() {
    let mut bench = Bench::new();
    for tier in tiers() {
        for (rows, specials) in [
            (0, vec![1.0]),
            (1, vec![2.0]),
            (500, vec![f64::NAN, f64::INFINITY, 1.0, 5e-324, f64::MAX]),
            (500, vec![0.0, -1.0, -0.0]),
        ] {
            let values = mixed(&mut bench.rng, rows, &specials, |rng| {
                rng.random::<f64>() * 100.0 + 1e-9
            });
            let aggregate = Geomean::new(tier);
            let checks = Checks {
                name: format!("geomean of {specials:?}"),
                aggregate: &aggregate,
                columns: vec![Column::of(&values)],
                result: SqlType::DOUBLE,
                is_ordered: false,
                merges: true,
            };
            let expected = |rows: &[usize]| {
                let values: Vec<f64> = rows
                    .iter()
                    .map(|&row| values[row])
                    .filter(|v| v.is_finite())
                    .collect();
                if values.is_empty() || values.iter().any(|&v| v <= 0.0) {
                    return f64::NAN;
                }
                (values.iter().map(|v| v.ln()).sum::<f64>() / values.len() as f64).exp()
            };
            bench.check(&checks, &|rows| Outcome::of(expected(rows)), &|a, b, _| {
                let [a, b] = [a, b].map(double);
                a == b || a.is_nan() && b.is_nan() || ((a - b) / b).abs() < 1e-11
            });
        }
    }
}

#[test]
fn haversine_distances() {
    // the formula with the scalar functions of StrictMath, whose bits the kernel gives
    let point_of = |point: &(f64, f64, i64)| {
        let is_valid = point.0.is_finite() && point.1.is_finite() && point.2 != i64::MIN;
        is_valid.then_some([point.0, point.1])
    };
    let radians = |degrees: f64| degrees * std::f64::consts::PI / 180.0;
    let distance = |from: [f64; 2], to: [f64; 2]| -> f64 {
        let latitude = fdlibm::sin((radians(to[0]) - radians(from[0])) / 2.0);
        let longitude = fdlibm::sin((radians(to[1]) - radians(from[1])) / 2.0);
        let cosines = fdlibm::cos(radians(from[0])) * fdlibm::cos(radians(to[0]));
        let a: f64 = (latitude * latitude + cosines * longitude * longitude).clamp(0.0, 1.0);
        6371.088 * (2.0 * fdlibm::atan2(a.sqrt(), (1.0 - a).sqrt()))
    };
    let mut bench = Bench::new();
    let null = i64::MIN;
    let specials = [
        (f64::NAN, 1.0, 1),
        (1.0, f64::INFINITY, 1),
        (1.0, 2.0, null),
        // the poles, the ends of a diameter, and the same point again
        (90.0, 0.0, 1),
        (-90.0, 180.0, 1),
        (0.0, 0.0, 1),
        (0.0, 180.0, 1),
        (0.0, -180.0, 1),
        (-0.0, 0.0, null + 1),
    ];
    for tier in tiers() {
        for rows in ROWS {
            let points = mixed(&mut bench.rng, rows, &specials, |rng| {
                (
                    rng.random_range(-90.0..90.0),
                    rng.random_range(-180.0..180.0),
                    rng.random(),
                )
            });
            let aggregate = Haversine::new(tier);
            let checks = Checks {
                name: format!("haversine_dist_deg of {rows} points"),
                aggregate: &aggregate,
                columns: vec![
                    Column::of(&points.iter().map(|point| point.0).collect::<Vec<_>>()),
                    Column::of(&points.iter().map(|point| point.1).collect::<Vec<_>>()),
                    Column::of(&points.iter().map(|point| point.2).collect::<Vec<_>>()),
                ],
                result: SqlType::DOUBLE,
                is_ordered: true,
                merges: false,
            };
            let expected = |rows: &[usize]| {
                let way: Vec<[f64; 2]> = rows
                    .iter()
                    .filter_map(|&row| point_of(&points[row]))
                    .collect();
                let steps = way.windows(2).map(|step| distance(step[0], step[1]));
                Outcome::of(steps.fold(0.0, |length, step| length + step))
            };
            bench.check(&checks, &expected, &is_equal);

            // the state for a linear fill: the first point, the last one, the length and the
            // cosine of the last latitude
            let aggregate = Haversine::of_ways(tier);
            let checks = Checks {
                name: format!("the ways of {rows} points"),
                aggregate: &aggregate,
                result: SqlType::BINARY,
                merges: true,
                ..checks
            };
            let expected = |rows: &[usize]| {
                let none = (f64::NAN, f64::NAN, null);
                let (mut first, mut last, mut length) = (none, none, 0.0);
                for point in rows.iter().map(|&row| points[row]) {
                    match (point_of(&last), point_of(&point)) {
                        (Some(from), Some(to)) => length += distance(from, to),
                        (Some(_), None) => continue,
                        // a point that is not valid stays until the next one
                        (None, _) => first = point,
                    }
                    last = point;
                }
                let point =
                    |point: (f64, f64, i64)| [point.0.to_bits(), point.1.to_bits(), point.2 as u64];
                let cosine = fdlibm::cos(radians(last.0));
                let words = [
                    &point(first)[..],
                    &point(last),
                    &[length.to_bits(), cosine.to_bits()],
                ]
                .concat();
                Outcome::Bytes(words.iter().flat_map(|word| word.to_le_bytes()).collect())
            };
            // merged lengths round in another order, and the numbers of a point that is not
            // valid do not matter
            let is_same = |a: &Outcome, b: &Outcome, _: &[usize]| {
                let words = |outcome: &Outcome| -> [f64; 8] {
                    let Outcome::Bytes(bytes) = outcome else {
                        panic!("a way is never NULL");
                    };
                    let words = bytes
                        .as_chunks()
                        .0
                        .iter()
                        .map(|word| f64::from_le_bytes(*word));
                    words.collect::<Vec<_>>().try_into().unwrap()
                };
                let (mut a, mut b) = (words(a), words(b));
                let last = |way: &[f64; 8]| point_of(&(way[3], way[4], way[5].to_bits() as i64));
                if last(&a).is_none() {
                    return last(&b).is_none() && a[6].to_bits() == 0 && b[6].to_bits() == 0;
                }
                let error = (a[6] - b[6]).abs();
                let is_near = error <= 1e-12 * a[6];
                (a[6], b[6]) = (0.0, 0.0);
                is_near && a.map(f64::to_bits) == b.map(f64::to_bits)
            };
            bench.check(&checks, &expected, &is_same);
        }
    }
}

fn double(outcome: &Outcome) -> f64 {
    match outcome {
        Outcome::Bytes(bytes) => f64::from_le_bytes(bytes.as_slice().try_into().unwrap()),
        other => panic!("{other:?} is no double"),
    }
}

#[test]
fn sums_of_long256() {
    let min = i64::MIN as u64;
    let null = [min; 4];
    let specials = [
        Long256(null),
        Long256([u64::MAX; 4]),
        Long256([0; 4]),
        Long256([u64::MAX, u64::MAX, 0, 0]),
        // these two add up to the bits of NULL
        Long256([min, min, min, min - 1]),
        Long256([0, 0, 0, 1]),
        // three of the four words of NULL
        Long256([min, min, min, 0]),
        Long256([min, min, 0, min]),
        Long256([min, 0, min, min]),
        Long256([0, min, min, min]),
    ];
    let random = |rng: &mut StdRng| Long256(rng.random());
    check_fold(
        "sum(long256)",
        SumLong256,
        SqlType::LONG256,
        &specials,
        random,
        |values| {
            let mut sum: Option<Vec<u64>> = None;
            for Long256(value) in values.iter().filter(|value| value.0 != null) {
                let mut words = sum.unwrap_or(vec![0; 4]);
                let mut carry = 0u128;
                for (word, &added) in words.iter_mut().zip(value) {
                    let total = *word as u128 + added as u128 + carry;
                    *word = total as u64;
                    carry = total >> 64;
                }
                sum = Some(words);
            }
            Long256(sum.map_or(null, |sum| sum.try_into().unwrap()))
        },
    );
}

#[test]
fn extremes_of_integers() {
    macro_rules! check {
        ($name:expr, $ty:ty, $specials:expr, $random:expr, $result:expr, $out:expr) => {{
            let valid = |values: &[$ty]| {
                values
                    .iter()
                    .copied()
                    .filter(|v| !v.is_null())
                    .collect::<Vec<_>>()
            };
            check_fold(
                concat!("min ", $name),
                Min::<$ty>::default(),
                $result,
                $specials,
                $random,
                |v| $out(valid(v).into_iter().min()),
            );
            check_fold(
                concat!("max ", $name),
                Max::<$ty>::default(),
                $result,
                $specials,
                $random,
                |v| $out(valid(v).into_iter().max()),
            );
        }};
    }
    check!(
        "int",
        i32,
        &INTS,
        |rng| rng.random(),
        SqlType::INT,
        |v: Option<i32>| v.unwrap_or(i32::MIN)
    );
    check!(
        "long",
        i64,
        &LONGS,
        |rng| rng.random(),
        SqlType::LONG,
        |v: Option<i64>| v.unwrap_or(i64::MIN)
    );
    check!(
        "null",
        i64,
        &[i64::MIN],
        |_| i64::MIN,
        SqlType::LONG,
        |v: Option<i64>| v.unwrap_or(i64::MIN)
    );
    check!(
        "decimal8",
        i8,
        &[i8::MIN, i8::MIN + 1, i8::MAX],
        |rng| rng.random(),
        SqlType::decimal(2, 0),
        |v: Option<i8>| v.unwrap_or(i8::MIN)
    );
    check!(
        "decimal16",
        i16,
        &[i16::MIN, i16::MIN + 1, i16::MAX],
        |rng| rng.random(),
        SqlType::decimal(4, 0),
        |v: Option<i16>| v.unwrap_or(i16::MIN)
    );

    macro_rules! check_by {
        ($name:expr, $ty:ident, $specials:expr, $random:expr, $result:expr, $key:expr, $out:expr) => {{
            check_fold(
                concat!("min ", $name),
                Min::<$ty>::default(),
                $result,
                $specials,
                $random,
                |v| $out(v.iter().filter_map($key).min()),
            );
            check_fold(
                concat!("max ", $name),
                Max::<$ty>::default(),
                $result,
                $specials,
                $random,
                |v| $out(v.iter().filter_map($key).max()),
            );
        }};
    }
    check_by!(
        "short",
        Short,
        &SHORTS,
        |rng| Short(rng.random()),
        SqlType::INT,
        |v: &Short| Some(v.0 as i32),
        |v: Option<i32>| v.unwrap_or(i32::MIN)
    );
    check_by!(
        "boolean",
        Bool,
        &BOOLS,
        |rng| Bool(rng.random_range(0..2)),
        SqlType::DOUBLE,
        |v: &Bool| Some(v.0),
        |v: Option<u8>| v.map_or(f64::NAN, |v| v as f64)
    );
    check_by!(
        "false",
        Bool,
        &[Bool(0)],
        |_| Bool(0),
        SqlType::DOUBLE,
        |v: &Bool| Some(v.0),
        |v: Option<u8>| v.map_or(f64::NAN, |v| v as f64)
    );
    check_by!(
        "char",
        Char,
        &[Char(0), Char(1), Char(u16::MAX)],
        |rng| Char(rng.random()),
        SqlType::CHAR,
        |v: &Char| (v.0 != 0).then_some(v.0),
        |v: Option<u16>| v.unwrap_or(0)
    );
    check_by!(
        "ipv4",
        Ipv4,
        &[Ipv4(0), Ipv4(1), Ipv4(1 << 31), Ipv4(u32::MAX)],
        |rng| Ipv4(rng.random()),
        SqlType::IPV4,
        |v: &Ipv4| (v.0 != 0).then_some(v.0),
        |v: Option<u32>| v.unwrap_or(0)
    );
    let min = i64::MIN as u64;
    let narrow = |v: &Decimal128| (v.0 != [min, 0]).then_some((v.0[0] as i64, v.0[1]));
    check_by!(
        "decimal128",
        Decimal128,
        &[
            Decimal128([min, 0]),
            Decimal128([min, 1]),
            Decimal128([min, u64::MAX]),
            Decimal128([min + 1, 0]),
            Decimal128(smallest(38).words()),
            Decimal128([0, 0]),
            Decimal128([0, min]),
            Decimal128([u64::MAX, u64::MAX]),
            Decimal128([i64::MAX as u64, u64::MAX])
        ],
        |rng| Decimal128([rng.random_range(0..3u64).wrapping_sub(1), rng.random()]),
        SqlType::decimal(38, 0),
        narrow,
        |v: Option<(i64, u64)>| Decimal128(v.map_or([min, 0], |(hi, lo)| [hi as u64, lo]))
    );
    let wide =
        |v: &Decimal256| (v.0 != [min, 0, 0, 0]).then_some((v.0[0] as i64, v.0[1], v.0[2], v.0[3]));
    check_by!(
        "decimal256",
        Decimal256,
        &[
            Decimal256([min, 0, 0, 0]),
            Decimal256([min, 0, 0, 1]),
            Decimal256([min, 0, 1, 0]),
            Decimal256([min, 1, 0, 0]),
            Decimal256([min + 1, 0, 0, 0]),
            Decimal256(smallest(76).words()),
            Decimal256([0; 4]),
            Decimal256([u64::MAX; 4]),
            Decimal256([0, 0, min, 0])
        ],
        |rng| Decimal256([0, rng.random_range(0..3), rng.random(), rng.random()]),
        SqlType::decimal(76, 0),
        wide,
        |v: Option<(i64, u64, u64, u64)>| {
            Decimal256(v.map_or([min, 0, 0, 0], |(a, b, c, d)| [a as u64, b, c, d]))
        }
    );
}

#[test]
fn extremes_of_floats() {
    let valid = |values: &[f64]| {
        values
            .iter()
            .copied()
            .filter(|v| v.is_finite())
            .collect::<Vec<_>>()
    };
    let zeros = [f64::NAN, -0.0, 0.0];
    let sparse = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
    for (specials, is_random) in [
        (&DOUBLES[..], true),
        (&zeros[..], false),
        (&sparse[..], false),
        (&[-0.0][..], false),
        (&[0.0][..], false),
        (&[-1.0, 0.0, -0.0][..], false),
        (&[1.0, 0.0, -0.0, f64::INFINITY][..], false),
    ] {
        let random = |rng: &mut StdRng| match is_random {
            true => rng.random::<f64>() - 0.5,
            false => specials[rng.random_range(0..specials.len())],
        };
        let min = |v: &[f64]| {
            valid(v)
                .into_iter()
                .min_by(f64::total_cmp)
                .unwrap_or(f64::NAN)
        };
        let max = |v: &[f64]| {
            valid(v)
                .into_iter()
                .max_by(f64::total_cmp)
                .unwrap_or(f64::NAN)
        };
        check_fold(
            "min(double)",
            Min::<f64>::default(),
            SqlType::DOUBLE,
            specials,
            random,
            min,
        );
        check_fold(
            "max(double)",
            Max::<f64>::default(),
            SqlType::DOUBLE,
            specials,
            random,
            max,
        );
        let floats: Vec<f32> = specials.iter().map(|&v| v as f32).collect();
        let valid = |values: &[f32]| {
            values
                .iter()
                .copied()
                .filter(|v| v.is_finite())
                .collect::<Vec<_>>()
        };
        let random = |rng: &mut StdRng| match is_random {
            true => rng.random::<f32>() - 0.5,
            false => floats[rng.random_range(0..floats.len())],
        };
        let min = |v: &[f32]| {
            valid(v)
                .into_iter()
                .min_by(f32::total_cmp)
                .unwrap_or(f32::NAN)
        };
        let max = |v: &[f32]| {
            valid(v)
                .into_iter()
                .max_by(f32::total_cmp)
                .unwrap_or(f32::NAN)
        };
        check_fold(
            "min(float)",
            Min::<f32>::default(),
            SqlType::FLOAT,
            &floats,
            random,
            min,
        );
        check_fold(
            "max(float)",
            Max::<f32>::default(),
            SqlType::FLOAT,
            &floats,
            random,
            max,
        );
    }
}

#[test]
fn bits_of_integers() {
    // no partial result of these is the NULL of an INT
    let ints = [i32::MIN, i32::MIN + 1, -1, 0, 1, i32::MAX];
    let valid = |values: &[i32]| {
        values
            .iter()
            .copied()
            .filter(|&v| v != i32::MIN)
            .collect::<Vec<_>>()
    };
    let random = |rng: &mut StdRng| rng.random_range(0..1 << 20) | 1 << 19;
    check_fold(
        "bit_or(int)",
        NullableBits::<i32, Or>::default(),
        SqlType::INT,
        &ints,
        |rng| rng.random(),
        |v| {
            valid(v)
                .into_iter()
                .reduce(|a, b| a | b)
                .unwrap_or(i32::MIN)
        },
    );
    let positive = [i32::MIN, 0x7fff_ffff, 0x7fff_fff1, 1];
    check_fold(
        "bit_and(int)",
        NullableBits::<i32, And>::default(),
        SqlType::INT,
        &positive,
        random,
        |v| {
            valid(v)
                .into_iter()
                .reduce(|a, b| a & b)
                .unwrap_or(i32::MIN)
        },
    );
    check_fold(
        "bit_xor(int)",
        NullableBits::<i32, Xor>::default(),
        SqlType::INT,
        &positive,
        random,
        |v| {
            valid(v)
                .into_iter()
                .reduce(|a, b| a ^ b)
                .unwrap_or(i32::MIN)
        },
    );
    let valid = |values: &[i64]| {
        values
            .iter()
            .copied()
            .filter(|&v| v != i64::MIN)
            .collect::<Vec<_>>()
    };
    check_fold(
        "bit_or(long)",
        NullableBits::<i64, Or>::default(),
        SqlType::LONG,
        &LONGS,
        |rng| rng.random(),
        |v| {
            valid(v)
                .into_iter()
                .reduce(|a, b| a | b)
                .unwrap_or(i64::MIN)
        },
    );
    fn check_plain<T: crate::kernel::agg::bits::Plain>(
        specials: &[T],
        random: impl Fn(&mut StdRng) -> T + Copy,
        result: SqlType,
    ) where
        T::Number: std::ops::BitAnd + Default,
    {
        let numbers = |v: &[T]| v.iter().map(|v| v.number()).collect::<Vec<_>>();
        check_fold(
            "bit_and",
            PlainAnd::<T>::default(),
            result,
            specials,
            random,
            |v| {
                numbers(v)
                    .into_iter()
                    .reduce(|a, b| a & b)
                    .unwrap_or_default()
            },
        );
        check_fold(
            "bit_or",
            PlainBits::<T, Or>::default(),
            result,
            specials,
            random,
            |v| {
                numbers(v)
                    .into_iter()
                    .reduce(|a, b| a | b)
                    .unwrap_or_default()
            },
        );
        check_fold(
            "bit_xor",
            PlainBits::<T, Xor>::default(),
            result,
            specials,
            random,
            |v| {
                numbers(v)
                    .into_iter()
                    .reduce(|a, b| a ^ b)
                    .unwrap_or_default()
            },
        );
    }
    check_plain(&SHORTS, |rng| Short(rng.random()), SqlType::SHORT);
    check_plain(
        &[Byte(i8::MIN), Byte(-1), Byte(0), Byte(1)],
        |rng| Byte(rng.random()),
        SqlType::BYTE,
    );
}

/// AND and XOR of INT and LONG values whose intermediate running value equals `i32::MIN` /
/// `i64::MIN` (`T::NULL`): must NOT reset the accumulator and must stay associative across merges.
#[test]
fn bits_crossing_null_sentinel_never_reset() {
    let mut bench = Bench::new();
    let specials_i32 = [i32::MIN, i32::MIN + 1, i32::MIN + 2, -1, i32::MAX, 0, 5];
    let specials_i64 = [i64::MIN, i64::MIN + 1, i64::MIN + 2, -1, i64::MAX, 0, 5];
    for tier in tiers() {
        for rows in ROWS {
            let values = mixed(&mut bench.rng, rows, &specials_i32, |rng| {
                specials_i32[rng.random_range(0..5)]
            });
            let apply_i32 = |op: fn(i32, i32) -> i32, rows: &[usize]| {
                rows.iter()
                    .map(|&row| values[row])
                    .filter(|&v| v != i32::MIN)
                    .reduce(op)
                    .unwrap_or(i32::MIN)
            };
            let and = FoldKernel::new(NullableBits::<i32, And>::default(), tier);
            let xor = FoldKernel::new(NullableBits::<i32, Xor>::default(), tier);
            type Case<'a> = (&'a dyn Aggregate, fn(i32, i32) -> i32);
            let cases: [Case; 2] = [(&and, |a, b| a & b), (&xor, |a, b| a ^ b)];
            for (aggregate, op) in cases {
                let checks = Checks {
                    name: format!("bits i32 over {rows} rows"),
                    aggregate,
                    columns: vec![Column::of(&values)],
                    result: SqlType::INT,
                    is_ordered: false,
                    merges: true,
                };
                bench.check(&checks, &|rows| Outcome::of(apply_i32(op, rows)), &is_equal);
            }

            let values64 = mixed(&mut bench.rng, rows, &specials_i64, |rng| {
                specials_i64[rng.random_range(0..5)]
            });
            let apply_i64 = |op: fn(i64, i64) -> i64, rows: &[usize]| {
                rows.iter()
                    .map(|&row| values64[row])
                    .filter(|&v| v != i64::MIN)
                    .reduce(op)
                    .unwrap_or(i64::MIN)
            };
            let and64 = FoldKernel::new(NullableBits::<i64, And>::default(), tier);
            let xor64 = FoldKernel::new(NullableBits::<i64, Xor>::default(), tier);
            type Case64<'a> = (&'a dyn Aggregate, fn(i64, i64) -> i64);
            let cases64: [Case64; 2] = [(&and64, |a, b| a & b), (&xor64, |a, b| a ^ b)];
            for (aggregate, op) in cases64 {
                let checks = Checks {
                    name: format!("bits i64 over {rows} rows"),
                    aggregate,
                    columns: vec![Column::of(&values64)],
                    result: SqlType::LONG,
                    is_ordered: false,
                    merges: true,
                };
                bench.check(&checks, &|rows| Outcome::of(apply_i64(op, rows)), &is_equal);
            }
        }

        // Targeted deterministic crossing cases for both `i32::MIN` and `i64::MIN`:
        // - `bit_xor`: `i32::MAX ^ -1 == i32::MIN`, followed by `1` -> `i32::MIN ^ 1 == i32::MIN + 1`
        //   (old buggy code reset on `i32::MIN` and returned `1`).
        // - `bit_and`: `(i32::MIN | 1) & (i32::MIN | 2) == i32::MIN`, followed by `4` -> `0`
        //   (old buggy code reset on `i32::MIN` and returned `4`).
        let mut heap = Heap::new(bench.tas.allocator());
        let mut errs = CellErrors::new(bench.tas.allocator());
        {
            let xor_vals = [i32::MAX, -1, 1];
            let and_vals = [i32::MIN | 1, i32::MIN | 2, 4];
            let xor_agg = FoldKernel::new(NullableBits::<i32, Xor>::default(), tier);
            let and_agg = FoldKernel::new(NullableBits::<i32, And>::default(), tier);
            let xc = [Column::of(&xor_vals)];
            let ac = [Column::of(&and_vals)];
            let xa = bench.vectors(&xc);
            let aa = bench.vectors(&ac);
            // Single-run AND split-merge across morsels
            for (agg, args, exp, label) in [
                (
                    &xor_agg as &dyn Aggregate,
                    &xa,
                    i32::MIN ^ 1,
                    "bit_xor(i32)",
                ),
                (&and_agg as &dyn Aggregate, &aa, 0i32, "bit_and(i32)"),
            ] {
                let mut g = super::Groups::new(agg, 1, 0);
                agg.update_all(args, Sel::All(3), g.state(0), &mut heap)
                    .unwrap();
                let mut out = OwnedVector::new(4, bench.tas.allocator());
                let b0 = g.bases(&[0]);
                agg.finish(g.states(&b0), &mut out, &mut heap, &mut errs)
                    .unwrap();
                assert_eq!(out.values::<i32>().unwrap()[0], exp, "{label} {tier:?}");

                // Split: first 2 rows produce `i32::MIN`, 3rd row in another morsel, then merge
                let mut gs = super::Groups::new(agg, 2, 0);
                agg.update_all(args, Sel::Rows(&[0, 1]), gs.state(0), &mut heap)
                    .unwrap();
                agg.update_all(args, Sel::Rows(&[2]), gs.state(1), &mut heap)
                    .unwrap();
                let sb0 = gs.bases(&[0]);
                let sb1 = gs.bases(&[1]);
                agg.merge(gs.states(&sb0), SharedStates(gs.states(&sb1)), &mut heap)
                    .unwrap();
                let mut out2 = OwnedVector::new(4, bench.tas.allocator());
                agg.finish(gs.states(&sb0), &mut out2, &mut heap, &mut errs)
                    .unwrap();
                assert_eq!(
                    out2.values::<i32>().unwrap()[0],
                    exp,
                    "{label} merged {tier:?}"
                );
            }
        }
        {
            let xor_vals = [i64::MAX, -1, 1];
            let and_vals = [i64::MIN | 1, i64::MIN | 2, 4];
            let xor_agg = FoldKernel::new(NullableBits::<i64, Xor>::default(), tier);
            let and_agg = FoldKernel::new(NullableBits::<i64, And>::default(), tier);
            let xc = [Column::of(&xor_vals)];
            let ac = [Column::of(&and_vals)];
            let xa = bench.vectors(&xc);
            let aa = bench.vectors(&ac);
            for (agg, args, exp, label) in [
                (
                    &xor_agg as &dyn Aggregate,
                    &xa,
                    i64::MIN ^ 1,
                    "bit_xor(i64)",
                ),
                (&and_agg as &dyn Aggregate, &aa, 0i64, "bit_and(i64)"),
            ] {
                let mut g = super::Groups::new(agg, 1, 0);
                agg.update_all(args, Sel::All(3), g.state(0), &mut heap)
                    .unwrap();
                let mut out = OwnedVector::new(8, bench.tas.allocator());
                let b0 = g.bases(&[0]);
                agg.finish(g.states(&b0), &mut out, &mut heap, &mut errs)
                    .unwrap();
                assert_eq!(out.values::<i64>().unwrap()[0], exp, "{label} {tier:?}");

                let mut gs = super::Groups::new(agg, 2, 0);
                agg.update_all(args, Sel::Rows(&[0, 1]), gs.state(0), &mut heap)
                    .unwrap();
                agg.update_all(args, Sel::Rows(&[2]), gs.state(1), &mut heap)
                    .unwrap();
                let sb0 = gs.bases(&[0]);
                let sb1 = gs.bases(&[1]);
                agg.merge(gs.states(&sb0), SharedStates(gs.states(&sb1)), &mut heap)
                    .unwrap();
                let mut out2 = OwnedVector::new(8, bench.tas.allocator());
                agg.finish(gs.states(&sb0), &mut out2, &mut heap, &mut errs)
                    .unwrap();
                assert_eq!(
                    out2.values::<i64>().unwrap()[0],
                    exp,
                    "{label} merged {tier:?}"
                );
            }
        }
    }
}

#[test]
fn bits_of_booleans() {
    for specials in [&BOOLS[..], &BOOLS[..1], &BOOLS[1..]] {
        let random = |rng: &mut StdRng| specials[rng.random_range(0..specials.len())];
        check_fold(
            "bool_and",
            Bools::<false>,
            SqlType::BOOLEAN,
            specials,
            random,
            |v| (!v.is_empty() && v.iter().all(|v| v.0 == 1)) as u8,
        );
        check_fold(
            "bool_or",
            Bools::<true>,
            SqlType::BOOLEAN,
            specials,
            random,
            |v| v.iter().any(|v| v.0 == 1) as u8,
        );
    }
}

/// A random order of `rows` tokens.
fn tokens(rng: &mut StdRng, rows: usize) -> Vec<i64> {
    let mut tokens: Vec<i64> = (0..rows as i64).collect();
    for index in (1..rows).rev() {
        tokens.swap(index, rng.random_range(0..=index));
    }
    tokens
}

fn check_places<T: Nullable + Send + Sync + std::fmt::Debug>(
    name: &str,
    result: SqlType,
    specials: &[T],
    random: impl Fn(&mut StdRng) -> T,
) {
    let mut bench = Bench::new();
    for rows in [0, 1, 40, 900] {
        for is_ascending in [true, false] {
            let values = mixed(&mut bench.rng, rows, specials, &random);
            let tokens = match is_ascending {
                true => (0..rows as i64).collect(),
                false => tokens(&mut bench.rng, rows),
            };
            let tier = Tier::detect();
            let first = Place::<T, ByToken<false>>::new(tier);
            let last = Place::<T, ByToken<true>>::new(tier);
            let first_not_null = Place::<T, NotNull<false>>::new(tier);
            let last_not_null = Place::<T, NotNull<true>>::new(tier);
            let cases: [(&str, &dyn Aggregate); 4] = [
                ("first", &first),
                ("last", &last),
                ("first_not_null", &first_not_null),
                ("last_not_null", &last_not_null),
            ];
            for (function, aggregate) in cases {
                let checks = Checks {
                    name: format!("{function}({name}) over {rows} rows"),
                    aggregate,
                    columns: vec![Column::of(&values), Column::of(&tokens)],
                    result,
                    is_ordered: false,
                    merges: true,
                };
                let expected = |rows: &[usize]| {
                    let mut rows = rows.to_vec();
                    rows.sort_by_key(|&row| tokens[row]);
                    let first = rows.first().copied();
                    if function.ends_with("not_null") {
                        rows.retain(|&row| !values[row].is_null());
                    }
                    let row = if function.starts_with("first") {
                        rows.first()
                    } else {
                        rows.last()
                    };
                    // a group of NULLs has that of its first row
                    Outcome::of(row.copied().or(first).map_or(T::NULL, |row| values[row]))
                };
                // a shared token is not one: only the values may be shared
                bench.check(&checks, &expected, &is_equal);
            }
        }
    }
}

#[test]
fn first_and_last() {
    check_places("double", SqlType::DOUBLE, &DOUBLES, |rng| rng.random());
    check_places("int", SqlType::INT, &INTS, |rng| rng.random());
    check_places("long", SqlType::LONG, &LONGS, |rng| rng.random());
    check_places("char", SqlType::CHAR, &[Char(0), Char(1)], |rng| {
        Char(rng.random())
    });
    check_places("ipv4", SqlType::IPV4, &[Ipv4(0), Ipv4(1)], |rng| {
        Ipv4(rng.random())
    });
    check_places("geoint", SqlType::INT, &[GeoInt(-1), GeoInt(0)], |rng| {
        GeoInt(rng.random())
    });
    check_places("short", SqlType::SHORT, &SHORTS, |rng| Short(rng.random()));
    let min = i64::MIN as u64;
    check_places(
        "uuid",
        SqlType::UUID,
        &[Uuid([min; 2]), Uuid([min, 0])],
        |rng| Uuid(rng.random()),
    );
    check_places(
        "decimal128",
        SqlType::decimal(38, 0),
        &[Decimal128([min, 0])],
        |rng| Decimal128(rng.random()),
    );
    check_places("long256", SqlType::LONG256, &[Long256([min; 4])], |rng| {
        Long256(rng.random())
    });
}

#[test]
fn arg_min_and_max() {
    let mut bench = Bench::new();
    for rows in [0, 1, 40, 900] {
        // few keys, so that rows tie, and all NULL
        for keys in [
            &[f64::NAN, f64::INFINITY, -1.5, 0.0, -0.0, 3.0, 7.0][..],
            &[f64::NAN][..],
        ] {
            let values: Vec<i64> = (0..rows).map(|_| bench.rng.random_range(0..9)).collect();
            let keys: Vec<f64> = (0..rows)
                .map(|_| keys[bench.rng.random_range(0..keys.len())])
                .collect();
            let tokens = tokens(&mut bench.rng, rows);
            let min = Place::<i64, ByKey<f64, false>>::new(Tier::detect());
            let max = Place::<i64, ByKey<f64, true>>::new(Tier::detect());
            let cases: [(bool, &dyn Aggregate); 2] = [(false, &min), (true, &max)];
            for (is_max, aggregate) in cases {
                let checks = Checks {
                    name: format!("arg, is max {is_max}, over {rows} rows"),
                    aggregate,
                    columns: vec![Column::of(&values), Column::of(&keys), Column::of(&tokens)],
                    result: SqlType::LONG,
                    is_ordered: false,
                    merges: true,
                };
                let expected = |rows: &[usize]| {
                    let best = rows
                        .iter()
                        .copied()
                        .filter(|&row| keys[row].is_finite())
                        .min_by(|&a, &b| {
                            let by_key = keys[a].partial_cmp(&keys[b]).unwrap();
                            let by_key = if is_max { by_key.reverse() } else { by_key };
                            by_key.then(tokens[a].cmp(&tokens[b]))
                        });
                    Outcome::of(best.map_or(i64::MIN, |row| values[row]))
                };
                bench.check(&checks, &expected, &is_equal);
            }
        }
    }
}

/// The central moments of values, by their definition.
fn moments(values: &[f64], power: i32) -> f64 {
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    values.iter().map(|v| (v - mean).powi(power)).sum()
}

fn is_close(a: &Outcome, b: &Outcome, _rows: &[usize]) -> bool {
    let (a, b) = (double(a), double(b));
    a == b || a.is_nan() && b.is_nan() || ((a - b) / a.abs().max(b.abs())).abs() < 1e-9
}

#[test]
fn statistics_of_one_value() {
    type Reference = fn(&[f64]) -> f64;
    let mut bench = Bench::new();
    for tier in tiers() {
        let kernels: [(&str, Box<dyn Aggregate>, Reference); 8] = [
            (
                "var_pop",
                Box::new(FoldKernel::new(
                    Statistic::new(Variance, Variance::population),
                    tier,
                )),
                |v| moments(v, 2) / v.len() as f64,
            ),
            (
                "var_samp",
                Box::new(FoldKernel::new(
                    Statistic::new(Variance, Variance::sample),
                    tier,
                )),
                |v| match v.len() {
                    1 => f64::NAN,
                    n => moments(v, 2) / (n - 1) as f64,
                },
            ),
            (
                "stddev_pop",
                Box::new(FoldKernel::new(
                    Statistic::new(Variance, Variance::population_deviation),
                    tier,
                )),
                |v| (moments(v, 2) / v.len() as f64).sqrt(),
            ),
            (
                "stddev_samp",
                Box::new(FoldKernel::new(
                    Statistic::new(Variance, Variance::sample_deviation),
                    tier,
                )),
                |v| match v.len() {
                    1 => f64::NAN,
                    n => (moments(v, 2) / (n - 1) as f64).sqrt(),
                },
            ),
            (
                "skewness_pop",
                Box::new(FoldKernel::new(
                    Statistic::new(Skewness, Skewness::population),
                    tier,
                )),
                |v| (v.len() as f64).sqrt() * moments(v, 3) / moments(v, 2).powf(1.5),
            ),
            (
                "skewness_samp",
                Box::new(FoldKernel::new(
                    Statistic::new(Skewness, Skewness::sample),
                    tier,
                )),
                |v| {
                    let n = v.len() as f64;
                    match v.len() {
                        1 | 2 => f64::NAN,
                        _ => {
                            (n * (n - 1.0)).sqrt() / (n - 2.0) * n.sqrt() * moments(v, 3)
                                / moments(v, 2).powf(1.5)
                        }
                    }
                },
            ),
            (
                "kurtosis_pop",
                Box::new(FoldKernel::new(
                    Statistic::new(Kurtosis, Kurtosis::population),
                    tier,
                )),
                |v| v.len() as f64 * moments(v, 4) / moments(v, 2).powi(2) - 3.0,
            ),
            (
                "kurtosis_samp",
                Box::new(FoldKernel::new(
                    Statistic::new(Kurtosis, Kurtosis::sample),
                    tier,
                )),
                |v| {
                    let n = v.len() as f64;
                    match v.len() {
                        1..=3 => f64::NAN,
                        _ => {
                            let excess = n * moments(v, 4) / moments(v, 2).powi(2) - 3.0;
                            ((n - 1.0) / ((n - 2.0) * (n - 3.0))) * ((n + 1.0) * excess + 6.0)
                        }
                    }
                },
            ),
        ];
        for (name, aggregate, reference) in kernels {
            for rows in [0, 1, 2, 3, 40, 700, 2048] {
                let specials = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.0, 50.0];
                let values = mixed(&mut bench.rng, rows, &specials, |rng| {
                    rng.random::<f64>() * 100.0
                });
                let checks = Checks {
                    name: format!("{name} over {rows} rows"),
                    aggregate: &*aggregate,
                    columns: vec![Column::of(&values)],
                    result: SqlType::DOUBLE,
                    is_ordered: false,
                    merges: true,
                };
                let expected = |rows: &[usize]| {
                    let values: Vec<f64> = rows
                        .iter()
                        .map(|&row| values[row])
                        .filter(|v| v.is_finite())
                        .collect();
                    Outcome::of(if values.is_empty() {
                        f64::NAN
                    } else {
                        reference(&values)
                    })
                };
                bench.check(&checks, &expected, &|a, b, rows| {
                    // rounding of the reference's mean gives equal values a spread
                    is_close(a, b, rows)
                        || (double(a) - double(b)).abs() < 1e-9
                        || is_flat(&values, rows)
                });
            }
        }
    }
}

/// Whether the finite values of the rows are all the same or two.
fn is_flat(values: &[f64], rows: &[usize]) -> bool {
    let mut values: Vec<f64> = rows
        .iter()
        .map(|&row| values[row])
        .filter(|v| v.is_finite())
        .collect();
    values.sort_by(f64::total_cmp);
    values.dedup();
    values.len() < 3
}

#[test]
fn equal_values_have_no_spread() {
    let mut bench = Bench::new();
    let values = vec![0.1; 3000];
    for tier in tiers() {
        // each with the least values that have a result
        let kernels: [(Box<dyn Aggregate>, usize, f64); 4] = [
            (
                Box::new(FoldKernel::new(
                    Statistic::new(Variance, Variance::population),
                    tier,
                )),
                1,
                0.0,
            ),
            (
                Box::new(FoldKernel::new(
                    Statistic::new(Variance, Variance::sample_deviation),
                    tier,
                )),
                2,
                0.0,
            ),
            (
                Box::new(FoldKernel::new(
                    Statistic::new(Skewness, Skewness::population),
                    tier,
                )),
                2,
                f64::NAN,
            ),
            (
                Box::new(FoldKernel::new(
                    Statistic::new(Kurtosis, Kurtosis::sample),
                    tier,
                )),
                2,
                f64::NAN,
            ),
        ];
        for (index, (aggregate, least, expected)) in kernels.iter().enumerate() {
            let checks = Checks {
                name: format!("statistic {index} of equal values"),
                aggregate: &**aggregate,
                columns: vec![Column::of(&values)],
                result: SqlType::DOUBLE,
                is_ordered: false,
                merges: true,
            };
            bench.check(
                &checks,
                &|rows| {
                    Outcome::of(if rows.len() < *least {
                        f64::NAN
                    } else {
                        *expected
                    })
                },
                &is_equal,
            );
        }
    }
}

#[test]
fn statistics_of_two_values() {
    type Reference = fn(&[f64], &[f64]) -> f64;
    fn products(y: &[f64], x: &[f64]) -> f64 {
        let n = y.len() as f64;
        let (mean_y, mean_x) = (y.iter().sum::<f64>() / n, x.iter().sum::<f64>() / n);
        y.iter()
            .zip(x)
            .map(|(y, x)| (y - mean_y) * (x - mean_x))
            .sum()
    }
    let mut bench = Bench::new();
    for tier in tiers() {
        let kernels: [(&str, Box<dyn Aggregate>, Reference); 9] = [
            (
                "covar_pop",
                Box::new(FoldKernel::new(
                    Statistic::new(Covariance, Covariance::population),
                    tier,
                )),
                |y, x| products(y, x) / y.len() as f64,
            ),
            (
                "covar_samp",
                Box::new(FoldKernel::new(
                    Statistic::new(Covariance, Covariance::sample),
                    tier,
                )),
                |y, x| products(y, x) / (y.len() - 1) as f64,
            ),
            (
                "corr",
                Box::new(FoldKernel::new(
                    Statistic::new(Bivariate, Bivariate::correlation),
                    tier,
                )),
                |y, x| products(y, x) / (moments(y, 2) * moments(x, 2)).sqrt(),
            ),
            (
                "regr_slope",
                Box::new(FoldKernel::new(
                    Statistic::new(Bivariate, Bivariate::slope),
                    tier,
                )),
                |y, x| products(y, x) / moments(x, 2),
            ),
            (
                "regr_intercept",
                Box::new(FoldKernel::new(
                    Statistic::new(Bivariate, Bivariate::intercept),
                    tier,
                )),
                |y, x| {
                    let n = y.len() as f64;
                    y.iter().sum::<f64>() / n
                        - x.iter().sum::<f64>() / n * products(y, x) / moments(x, 2)
                },
            ),
            (
                "regr_r2",
                Box::new(FoldKernel::new(
                    Statistic::new(Bivariate, Bivariate::r2),
                    tier,
                )),
                |y, x| match moments(y, 2) {
                    // the SQL standard has 1 for a constant y over a varying x
                    0.0 if moments(x, 2) != 0.0 => 1.0,
                    moment => products(y, x).powi(2) / (moment * moments(x, 2)),
                },
            ),
            (
                "weighted_avg",
                Box::new(FoldKernel::new(WeightedAverage, tier)),
                |y, x| y.iter().zip(x).map(|(y, x)| y * x).sum::<f64>() / x.iter().sum::<f64>(),
            ),
            ("vwap", Box::new(FoldKernel::new(Vwap, tier)), |y, x| {
                let positive = || y.iter().zip(x).filter(|(_, x)| **x > 0.0);
                positive().map(|(y, x)| y * x).sum::<f64>()
                    / positive().map(|(_, x)| x).sum::<f64>()
            }),
            (
                "weighted_stddev_freq",
                Box::new(FoldKernel::new(WeightedDeviation::<false>, tier)),
                |y, x| {
                    let weights: f64 = x.iter().sum();
                    let mean = y.iter().zip(x).map(|(y, x)| y * x).sum::<f64>() / weights;
                    (y.iter()
                        .zip(x)
                        .map(|(y, x)| x * (y - mean).powi(2))
                        .sum::<f64>()
                        / (weights - 1.0))
                        .sqrt()
                },
            ),
        ];
        for (name, aggregate, reference) in kernels {
            for rows in [0, 40, 700, 2048] {
                let specials = [f64::NAN, f64::INFINITY, 0.0, 50.0];
                let y = mixed(&mut bench.rng, rows, &specials, |rng| {
                    rng.random::<f64>() * 100.0
                });
                let x = mixed(&mut bench.rng, rows, &specials, |rng| {
                    rng.random::<f64>() * 10.0 + 1.0
                });
                let checks = Checks {
                    name: format!("{name} over {rows} rows"),
                    aggregate: &*aggregate,
                    columns: vec![Column::of(&y), Column::of(&x)],
                    result: SqlType::DOUBLE,
                    is_ordered: false,
                    merges: true,
                };
                let rows_of = |rows: &[usize]| -> (Vec<f64>, Vec<f64>) {
                    rows.iter()
                        .map(|&row| (y[row], x[row]))
                        .filter(|(y, x)| y.is_finite() && x.is_finite())
                        .unzip()
                };
                let expected = |rows: &[usize]| {
                    let (y, x) = rows_of(rows);
                    Outcome::of(if y.is_empty() {
                        f64::NAN
                    } else {
                        reference(&y, &x)
                    })
                };
                bench.check(&checks, &expected, &|a, b, rows| {
                    is_close(a, b, rows)
                        || (double(a) - double(b)).abs() < 1e-9
                        || rows_of(rows).0.len() < 4
                });
            }
        }
    }
}

#[test]
fn weighted_deviations_of_special_rows() {
    let mut bench = Bench::new();
    let tier = Tier::detect();
    let values = [1.0, 2.0, 4.0, 5.0];
    for (y, x, expected) in [
        (values, [1.0, 1.0, -1.0, 1.0], f64::NAN),
        // the weights 1, 1 and 2 of 1, 2 and 5: mean 3.25, sum of squares 12.75
        (
            values,
            [1.0, 1.0, 0.0, 2.0],
            (12.75f64 / (4.0 - 6.0 / 4.0)).sqrt(),
        ),
        (values, [0.0; 4], f64::NAN),
        // equal values whose products with their weights are past the range of a DOUBLE
        ([1e200; 4], [1e110; 4], 0.0),
        // a sum of squares past the range of a DOUBLE, 2e400: NULL, though the mean of all rows
        // is the last value
        ([1.0, 1.0, 1e200, 1e200], [1.0, 1.0, 1e150, 1e150], f64::NAN),
    ] {
        let aggregate = FoldKernel::new(WeightedDeviation::<true>, tier);
        let checks = Checks {
            name: format!("weighted_stddev_rel of {y:?} with the weights {x:?}"),
            aggregate: &aggregate,
            columns: vec![Column::of(&y), Column::of(&x)],
            result: SqlType::DOUBLE,
            is_ordered: false,
            merges: true,
        };
        bench.check(&checks, &|_| Outcome::of(expected), &|a, b, rows| {
            // an infinity, which merged states can give, is a NULL as well
            let are_null = !double(a).is_finite() && !double(b).is_finite();
            rows.len() < 4 || are_null || is_close(a, b, rows)
        });
    }
}

#[test]
fn geomeans_of_a_constant() {
    let mut bench = Bench::new();
    for (constant, result) in [
        (2.5, 2.5),
        (f64::MIN_POSITIVE, f64::MIN_POSITIVE),
        (0.0, f64::NAN),
        (-1.0, f64::NAN),
        (f64::NAN, f64::NAN),
    ] {
        let aggregate = FoldKernel::new(ConstantGeomean(constant), Tier::detect());
        for rows in ROWS {
            let checks = Checks {
                name: format!("geomean({constant}) of {rows} rows"),
                aggregate: &aggregate,
                columns: vec![Column::of(&vec![0i64; rows])],
                result: SqlType::DOUBLE,
                is_ordered: false,
                merges: true,
            };
            let expected =
                |rows: &[usize]| Outcome::of(if rows.is_empty() { f64::NAN } else { result });
            bench.check(&checks, &expected, &is_equal);
        }
    }
}

#[test]
fn ordered_values() {
    let mut bench = Bench::new();
    let longs = FoldKernel::new(IsOrdered::<i64>::default(), Tier::detect());
    let addresses = FoldKernel::new(IsOrdered::<Ipv4>::default(), Tier::detect());
    for rows in ROWS {
        // in order but for a few rows, NULL before every number
        for faults in [0, 1, 5] {
            let mut values: Vec<i64> = (0..rows as i64).map(|row| (row / 3) << 20).collect();
            values
                .iter_mut()
                .take(2)
                .for_each(|value| *value = i64::MIN);
            for _ in 0..faults.min(rows) {
                let row = bench.rng.random_range(0..rows);
                values[row] = [i64::MIN, i64::MAX, 5][bench.rng.random_range(0..3)];
            }
            let expected =
                |rows: &[usize]| Outcome::of(Bool(rows.is_sorted_by_key(|&row| values[row]) as u8));
            let checks = Checks {
                name: format!("is_ordered of {rows} LONG values"),
                aggregate: &longs,
                columns: vec![Column::of(&values)],
                result: SqlType::BOOLEAN,
                is_ordered: true,
                merges: true,
            };
            bench.check(&checks, &expected, &is_equal);
            // addresses order as unsigned numbers
            let values: Vec<Ipv4> = values
                .iter()
                .map(|&value| Ipv4((value.max(0) << 1) as u32))
                .collect();
            let expected = |rows: &[usize]| {
                Outcome::of(Bool(rows.is_sorted_by_key(|&row| values[row].0) as u8))
            };
            let checks = Checks {
                aggregate: &addresses,
                columns: vec![Column::of(&values)],
                ..checks
            };
            bench.check(&checks, &expected, &is_equal);
        }
    }
}

/// Tests `count(DOUBLE)` and `count(FLOAT)` over long multi-chunk runs with float edge bit
/// patterns, and exercises `fold.rs` fast paths for constants, `FILTER` (`Sel::Rows`),
/// `ReduceRuns` (short and long runs), and `!HAS_RUNS` aggregates (`Covariance`, `Kahan`).
#[test]
fn counts_long_float_runs_and_fold_constants_and_filters() {
    let bench = Bench::new();
    let len = 10_013usize; // crosses chunk boundaries and leaves a non-multiple-of-32 tail
    let doubles: Vec<f64> = (0..len).map(|i| DOUBLES[i % DOUBLES.len()]).collect();
    let floats: Vec<f32> = (0..len)
        .map(|i| match i % 9 {
            0 => f32::NAN,
            1 => f32::INFINITY,
            2 => f32::NEG_INFINITY,
            3 => -0.0,
            4 => f32::from_bits(1),
            5 => f32::from_bits(0x7f80_0001),
            _ => i as f32 * 0.5,
        })
        .collect();
    let exp_d = doubles.iter().filter(|v| v.is_finite()).count() as i64;
    let exp_f = floats.iter().filter(|v| v.is_finite()).count() as i64;

    for tier in tiers() {
        for (agg, col, exp) in [
            (
                Box::new(FoldKernel::new(Count::<f64>::default(), tier)) as Box<dyn Aggregate>,
                Column::of(&doubles),
                exp_d,
            ),
            (
                Box::new(FoldKernel::new(Count::<f32>::default(), tier)) as Box<dyn Aggregate>,
                Column::of(&floats),
                exp_f,
            ),
        ] {
            let checks = Checks {
                name: String::new(),
                aggregate: &*agg,
                columns: vec![],
                result: SqlType::LONG,
                is_ordered: false,
                merges: false,
            };
            let cols = [col];
            let args = bench.vectors(&cols);
            let mut heap = Heap::new(bench.tas.allocator());
            let mut groups = super::Groups::new(&*agg, 1, 0);
            agg.update_all(&args, Sel::All(len), groups.state(0), &mut heap)
                .unwrap();
            let bases = groups.bases(&[0]);
            let res = bench.results(&checks, groups.states(&bases), &mut heap);
            assert_eq!(res[0], Outcome::of(exp));
        }

        // Constant arguments + `FILTER` (`Sel::Rows`) + `ReduceRuns` (runs of len 3 and 16)
        // for `HAS_RUNS = true` (`SumFloat`) and `HAS_RUNS = false` (`Covariance`, `Kahan`).
        let xs: Vec<f64> = (0..256).map(|i| (i % 17) as f64 * 0.5).collect();
        let ys: Vec<f64> = (0..256).map(|i| ((i * 3) % 19) as f64 * 0.25).collect();
        let filter: Vec<u32> = (0..256u32).filter(|r| r % 2 == 0).collect();
        let run_groups: Vec<usize> = (0..filter.len())
            .map(|i| if i < 12 { i / 3 } else { 4 + (i - 12) / 16 })
            .collect();
        let n_groups = *run_groups.iter().max().unwrap() + 1;

        // Sum of constant 1.5 with `Sel::Rows` across runs (`ReduceRuns`) and scattered (`each_value`).
        let sum_f64 = FoldKernel::new(SumFloat::<f64>::default(), tier);
        let const_15 = 1.5f64;
        let mut const_vec = crate::kernel::expr::vector::Vector::new(size_of::<f64>());
        // SAFETY: `const_15` outlives `const_vec`.
        unsafe { const_vec.borrow(&const_15 as *const f64 as *const u8, 256, true) };
        let const_args = [const_vec];
        let mut heap = Heap::new(bench.tas.allocator());
        let mut groups = super::Groups::new(&sum_f64, n_groups, 0);
        let bases = groups.bases(&run_groups);
        sum_f64
            .update(
                &const_args,
                Sel::Rows(&filter),
                groups.states(&bases),
                &mut heap,
            )
            .unwrap();
        let all_g: Vec<usize> = (0..n_groups).collect();
        let checks = Checks {
            name: String::new(),
            aggregate: &sum_f64,
            columns: vec![],
            result: SqlType::DOUBLE,
            is_ordered: false,
            merges: false,
        };
        let all_bases = groups.bases(&all_g);
        let res = bench.results(&checks, groups.states(&all_bases), &mut heap);
        for (g, actual) in res.iter().enumerate().take(n_groups) {
            let cnt = run_groups.iter().filter(|&&id| id == g).count();
            assert_eq!(*actual, Outcome::of(cnt as f64 * 1.5));
        }

        // `!HAS_RUNS` (`Covariance` and `Kahan`) with `Sel::Rows` and mixed dense+constant args.
        let cov = FoldKernel::new(Statistic::new(Covariance, Covariance::population), tier);
        let kahan = FoldKernel::new(SumCompensated(Kahan), tier);
        let pair_cols = [Column::of(&xs), Column::of(&ys)];
        let pair_args = bench.vectors(&pair_cols);
        let const_20 = 2.0f64;
        let mut const_20_vec = crate::kernel::expr::vector::Vector::new(size_of::<f64>());
        // SAFETY: `const_20` outlives `const_20_vec`.
        unsafe { const_20_vec.borrow(&const_20 as *const f64 as *const u8, 256, true) };
        let x_col = [Column::of(&xs)];
        let mixed_args = [bench.vectors(&x_col).pop().unwrap(), const_20_vec];
        let mut g_cov = super::Groups::new(&cov, 2, 0);
        cov.update_all(&pair_args, Sel::Rows(&filter), g_cov.state(0), &mut heap)
            .unwrap();
        cov.update_all(&mixed_args, Sel::Rows(&filter), g_cov.state(1), &mut heap)
            .unwrap();
        let cov_checks = Checks {
            name: String::new(),
            aggregate: &cov,
            columns: vec![],
            result: SqlType::DOUBLE,
            is_ordered: false,
            merges: false,
        };
        let cov_bases = g_cov.bases(&[0, 1]);
        let cov_res = bench.results(&cov_checks, g_cov.states(&cov_bases), &mut heap);
        // Covariance with a constant y is 0.0.
        assert_eq!(cov_res[1], Outcome::of(0.0f64));
        assert_ne!(cov_res[0], Outcome::of(f64::NAN));

        let mut g_k = super::Groups::new(&kahan, 1, 0);
        kahan
            .update_all(&const_args, Sel::Rows(&filter), g_k.state(0), &mut heap)
            .unwrap();
        let k_checks = Checks {
            name: String::new(),
            aggregate: &kahan,
            columns: vec![],
            result: SqlType::DOUBLE,
            is_ordered: false,
            merges: false,
        };
        let k_bases = g_k.bases(&[0]);
        let k_res = bench.results(&k_checks, g_k.states(&k_bases), &mut heap);
        assert_eq!(k_res[0], Outcome::of(filter.len() as f64 * 1.5));

        // Constant NULL arguments (`sum(NULL::DOUBLE)`, `count(NULL::DOUBLE)`,
        // `covar_pop(NULL::DOUBLE, 1.0)`), empty and all-true `FILTER`, and exact batch lengths.
        let null_d = f64::NAN;
        let mut null_vec = crate::kernel::expr::vector::Vector::new(size_of::<f64>());
        // SAFETY: `null_d` outlives `null_vec`.
        unsafe { null_vec.borrow(&null_d as *const f64 as *const u8, 65, true) };
        let one_d = 1.0f64;
        let mut one_vec = crate::kernel::expr::vector::Vector::new(size_of::<f64>());
        // SAFETY: `one_d` outlives `one_vec`.
        unsafe { one_vec.borrow(&one_d as *const f64 as *const u8, 65, true) };
        let null_args = [null_vec];
        let mut null_vec2 = crate::kernel::expr::vector::Vector::new(size_of::<f64>());
        // SAFETY: `null_d` outlives `null_vec2`.
        unsafe { null_vec2.borrow(&null_d as *const f64 as *const u8, 65, true) };
        let null_pair = [null_vec2, one_vec];

        let cnt_d = FoldKernel::new(Count::<f64>::default(), tier);
        let cnt_f = FoldKernel::new(Count::<f32>::default(), tier);
        for n in [0usize, 1, 3, 7, 8, 15, 16, 17, 63, 64, 65] {
            let all_rows: Vec<u32> = (0..n as u32).collect();
            let empty_rows: &[u32] = &[];
            let d_slice: Vec<f64> = (0..n)
                .map(|i| {
                    if i % 4 == 0 {
                        f64::NAN
                    } else {
                        (i + 1) as f64 * 0.5
                    }
                })
                .collect();
            let f_slice: Vec<f32> = (0..n)
                .map(|i| match i % 5 {
                    0 => f32::NAN,
                    1 => f32::INFINITY,
                    2 => f32::NEG_INFINITY,
                    _ => (i + 1) as f32,
                })
                .collect();
            let d_col = [Column::of(&d_slice)];
            let f_col = [Column::of(&f_slice)];
            let d_args = bench.vectors(&d_col);
            let f_args = bench.vectors(&f_col);
            let exp_cnt_d = d_slice.iter().filter(|v| v.is_finite()).count() as i64;
            let exp_cnt_f = f_slice.iter().filter(|v| v.is_finite()).count() as i64;

            for sel in [Sel::All(n), Sel::Rows(&all_rows), Sel::Rows(empty_rows)] {
                let is_empty_sel = sel.is_empty();
                // Count of dense DOUBLE and FLOAT.
                let mut gd = super::Groups::new(&cnt_d, 1, 0);
                cnt_d
                    .update_all(&d_args, sel, gd.state(0), &mut heap)
                    .unwrap();
                let bd = gd.bases(&[0]);
                let rd = bench.results(
                    &Checks {
                        name: String::new(),
                        aggregate: &cnt_d,
                        columns: vec![],
                        result: SqlType::LONG,
                        is_ordered: false,
                        merges: false,
                    },
                    gd.states(&bd),
                    &mut heap,
                );
                assert_eq!(rd[0], Outcome::of(if is_empty_sel { 0 } else { exp_cnt_d }));

                let mut gf = super::Groups::new(&cnt_f, 1, 0);
                cnt_f
                    .update_all(&f_args, sel, gf.state(0), &mut heap)
                    .unwrap();
                let bf = gf.bases(&[0]);
                let rf = bench.results(
                    &Checks {
                        name: String::new(),
                        aggregate: &cnt_f,
                        columns: vec![],
                        result: SqlType::LONG,
                        is_ordered: false,
                        merges: false,
                    },
                    gf.states(&bf),
                    &mut heap,
                );
                assert_eq!(rf[0], Outcome::of(if is_empty_sel { 0 } else { exp_cnt_f }));

                // Constant NULL: `sum(NULL::DOUBLE) -> NaN`, `count(NULL::DOUBLE) -> 0`,
                // `covar_pop(NULL::DOUBLE, 1.0) -> NaN`.
                let mut gs = super::Groups::new(&sum_f64, 1, 0);
                sum_f64
                    .update_all(&null_args, sel, gs.state(0), &mut heap)
                    .unwrap();
                let bs = gs.bases(&[0]);
                let rs = bench.results(&checks, gs.states(&bs), &mut heap);
                assert_eq!(rs[0], Outcome::of(f64::NAN));

                let mut gc = super::Groups::new(&cnt_d, 1, 0);
                cnt_d
                    .update_all(&null_args, sel, gc.state(0), &mut heap)
                    .unwrap();
                let bc = gc.bases(&[0]);
                let rc = bench.results(
                    &Checks {
                        name: String::new(),
                        aggregate: &cnt_d,
                        columns: vec![],
                        result: SqlType::LONG,
                        is_ordered: false,
                        merges: false,
                    },
                    gc.states(&bc),
                    &mut heap,
                );
                assert_eq!(rc[0], Outcome::of(0i64));

                let mut gcv = super::Groups::new(&cov, 1, 0);
                cov.update_all(&null_pair, sel, gcv.state(0), &mut heap)
                    .unwrap();
                let bcv = gcv.bases(&[0]);
                let rcv = bench.results(&cov_checks, gcv.states(&bcv), &mut heap);
                assert_eq!(rcv[0], Outcome::of(f64::NAN));

                // Multi-group `update` with constant NULL across `n` rows.
                let grp_ids: Vec<usize> = (0..sel.len()).map(|i| i % 2).collect();
                let mut g_multi = super::Groups::new(&sum_f64, 2, 0);
                let bm = g_multi.bases(&grp_ids);
                sum_f64
                    .update(&null_args, sel, g_multi.states(&bm), &mut heap)
                    .unwrap();
                let bm2 = g_multi.bases(&[0, 1]);
                let rm = bench.results(&checks, g_multi.states(&bm2), &mut heap);
                assert_eq!(rm[0], Outcome::of(f64::NAN));
                assert_eq!(rm[1], Outcome::of(f64::NAN));

                // `!HAS_RUNS` (`Kahan`) on exact batch lengths with `sel`.
                let mut gk = super::Groups::new(&kahan, 1, 0);
                kahan
                    .update_all(&d_args, sel, gk.state(0), &mut heap)
                    .unwrap();
                let bk = gk.bases(&[0]);
                let rk = bench.results(&k_checks, gk.states(&bk), &mut heap);
                if is_empty_sel || exp_cnt_d == 0 {
                    assert_eq!(rk[0], Outcome::of(f64::NAN));
                } else {
                    let expected_sum: f64 = d_slice.iter().copied().filter(|v| v.is_finite()).sum();
                    assert_eq!(rk[0], Outcome::of(expected_sum));
                }
            }
        }
    }
}

#[test]
fn constant_geomean_rejects_non_finite_constants() {
    let bench = Bench::new();
    let mut heap = Heap::new(bench.tas.allocator());
    for tier in tiers() {
        for (constant, expected) in [
            (f64::INFINITY, f64::NAN),
            (f64::NEG_INFINITY, f64::NAN),
            (f64::NAN, f64::NAN),
            (0.0, f64::NAN),
            (-0.0, f64::NAN),
            (-4.0, f64::NAN),
            (2.5, 2.5),
            (f64::MIN_POSITIVE, f64::MIN_POSITIVE),
        ] {
            let agg = FoldKernel::new(ConstantGeomean(constant), tier);
            let mut groups = super::Groups::new(&agg, 2, 0);
            agg.update_all(&[], Sel::All(5), groups.state(0), &mut heap)
                .unwrap();
            let bases = groups.bases(&[0, 1]);
            let checks = Checks {
                name: format!("geomean({constant})"),
                aggregate: &agg,
                columns: vec![],
                result: SqlType::DOUBLE,
                is_ordered: false,
                merges: false,
            };
            let results = bench.results(&checks, groups.states(&bases), &mut heap);
            assert_eq!(results[0], Outcome::of(expected), "constant={constant}");
            assert_eq!(results[1], Outcome::of(f64::NAN), "empty group");
        }
    }
}

#[test]
fn fold_neighbours_validates_strict_monotonic_contiguous_runs() {
    use crate::kernel::agg::fold::{neighbours, Column as FoldColumn};

    let bench = Bench::new();
    let data: Vec<i64> = (0..16).collect();
    let cols = [Column::of(&data)];
    let vectors = bench.vectors(&cols);
    let column = FoldColumn::<i64>::of(&vectors[0], Sel::All(data.len())).unwrap();

    // Valid strictly contiguous ascending slice collapses to Sel::All.
    let contiguous = [3u32, 4, 5, 6];
    let (sliced, sel) = neighbours::<i64>(&column, Sel::Rows(&contiguous));
    assert!(matches!(sel, Sel::All(4)));
    assert_eq!(sliced.at(0), 3);
    assert_eq!(sliced.at(3), 6);

    // Non-monotonic, duplicate, descending, gapped, and u32::MAX cases must stay Sel::Rows.
    for bad in [
        &[0u32, 5, 2][..],
        &[0u32, 0, 2][..],
        &[2u32, 1, 0][..],
        &[0u32, 1, 2, 4][..],
        &[3u32, 3][..],
        &[u32::MAX][..],
        &[u32::MAX, 0][..],
    ] {
        let (_, sel) = neighbours::<i64>(&column, Sel::Rows(bad));
        assert!(
            matches!(sel, Sel::Rows(rows) if rows == bad),
            "expected Sel::Rows preserved for {bad:?}"
        );
    }
}

#[test]
fn simd_bits_short_extreme_and_geomean_match_scalar_across_all_lengths() {
    use crate::kernel::agg::bits::{BitOp, Bits};
    use crate::kernel::agg::extreme::Extremal;

    fn scalar_nullable<T: Bits + Nullable, O: BitOp>(values: &[T]) -> T {
        let mut acc = O::identity();
        let mut has_value = false;
        for &value in values {
            if value == T::NULL {
                continue;
            }
            acc = O::apply(acc, value);
            has_value = true;
        }
        if has_value {
            acc
        } else {
            T::NULL
        }
    }

    let lengths = [
        0usize, 1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 255, 256, 257, 513,
        1025,
    ];
    let bench = Bench::new();
    let mut heap = Heap::new(bench.tas.allocator());

    for tier in tiers() {
        for &len in &lengths {
            // 1. PlainBits & PlainAnd for BYTE and SHORT
            let bytes: Vec<Byte> = (0..len)
                .map(|i| Byte(((i * 37 + 13) & 0xff) as i8))
                .collect();
            let shorts: Vec<Short> = (0..len)
                .map(|i| {
                    Short(if i == len / 2 {
                        i16::MIN
                    } else {
                        (i as i16).wrapping_mul(193).wrapping_sub(777)
                    })
                })
                .collect();
            let b_col = [Column::of(&bytes)];
            let b_args = bench.vectors(&b_col);
            let s_col = [Column::of(&shorts)];
            let s_args = bench.vectors(&s_col);

            let exp_b_or = bytes.iter().fold(0i8, |a, v| a | v.0);
            let exp_b_xor = bytes.iter().fold(0i8, |a, v| a ^ v.0);
            let exp_b_and = if bytes.is_empty() {
                0i8
            } else {
                bytes.iter().fold(-1i8, |a, v| a & v.0)
            };
            let exp_s_or = shorts.iter().fold(0i16, |a, v| a | v.0);
            let exp_s_xor = shorts.iter().fold(0i16, |a, v| a ^ v.0);
            let exp_s_and = if shorts.is_empty() {
                0i16
            } else {
                shorts.iter().fold(-1i16, |a, v| a & v.0)
            };
            let exp_s_min = shorts.iter().map(|v| v.0 as i32).min().unwrap_or(i32::MIN);
            let exp_s_max = shorts.iter().map(|v| v.0 as i32).max().unwrap_or(i32::MIN);

            macro_rules! run_one {
                ($agg:expr, $args:expr, $ty:expr) => {{
                    let agg = $agg;
                    let mut groups = super::Groups::new(&agg, 1, 0);
                    agg.update_all($args, Sel::All(len), groups.state(0), &mut heap)
                        .unwrap();
                    let bases = groups.bases(&[0]);
                    let checks = Checks {
                        name: String::new(),
                        aggregate: &agg,
                        columns: vec![],
                        result: $ty,
                        is_ordered: false,
                        merges: false,
                    };
                    bench.results(&checks, groups.states(&bases), &mut heap)[0].clone()
                }};
            }

            assert_eq!(
                run_one!(
                    FoldKernel::new(PlainBits::<Byte, Or>::default(), tier),
                    &b_args,
                    SqlType::BYTE
                ),
                Outcome::of(exp_b_or),
                "bit_or(byte) len={len}"
            );
            assert_eq!(
                run_one!(
                    FoldKernel::new(PlainBits::<Byte, Xor>::default(), tier),
                    &b_args,
                    SqlType::BYTE
                ),
                Outcome::of(exp_b_xor),
                "bit_xor(byte) len={len}"
            );
            assert_eq!(
                run_one!(
                    FoldKernel::new(PlainAnd::<Byte>::default(), tier),
                    &b_args,
                    SqlType::BYTE
                ),
                Outcome::of(exp_b_and),
                "bit_and(byte) len={len}"
            );
            assert_eq!(
                run_one!(
                    FoldKernel::new(PlainBits::<Short, Or>::default(), tier),
                    &s_args,
                    SqlType::SHORT
                ),
                Outcome::of(exp_s_or),
                "bit_or(short) len={len}"
            );
            assert_eq!(
                run_one!(
                    FoldKernel::new(PlainBits::<Short, Xor>::default(), tier),
                    &s_args,
                    SqlType::SHORT
                ),
                Outcome::of(exp_s_xor),
                "bit_xor(short) len={len}"
            );
            assert_eq!(
                run_one!(
                    FoldKernel::new(PlainAnd::<Short>::default(), tier),
                    &s_args,
                    SqlType::SHORT
                ),
                Outcome::of(exp_s_and),
                "bit_and(short) len={len}"
            );
            assert_eq!(
                run_one!(
                    FoldKernel::new(Min::<Short>::default(), tier),
                    &s_args,
                    SqlType::INT
                ),
                Outcome::of(exp_s_min),
                "min(short) len={len}"
            );
            assert_eq!(
                run_one!(
                    FoldKernel::new(Max::<Short>::default(), tier),
                    &s_args,
                    SqlType::INT
                ),
                Outcome::of(exp_s_max),
                "max(short) len={len}"
            );
            // Verify Short::best directly on all-i16::MAX / all-i16::MIN extremes too
            if len > 0 {
                let all_min = vec![Short(i16::MIN); len];
                let all_min_col = [Column::of(&all_min)];
                let all_min_args = bench.vectors(&all_min_col);
                assert_eq!(
                    run_one!(
                        FoldKernel::new(Max::<Short>::default(), tier),
                        &all_min_args,
                        SqlType::INT
                    ),
                    Outcome::of(i16::MIN as i32)
                );
                assert_eq!(
                    run_one!(
                        FoldKernel::new(Min::<Short>::default(), tier),
                        &all_min_args,
                        SqlType::INT
                    ),
                    Outcome::of(i16::MIN as i32)
                );
            }
            let _ = Short::none::<true>();

            // 2. NullableBits for INT and LONG including NULLs and intermediate-NULL cancellations
            let ints: Vec<i32> = (0..len)
                .map(|i| match i % 7 {
                    0 => i32::MIN,
                    1 => -1,
                    2 => i32::MIN + 1,
                    3 => 1,
                    _ => (i as i32).wrapping_mul(0x0123_4567) ^ i32::MIN,
                })
                .collect();
            let longs: Vec<i64> = (0..len)
                .map(|i| match i % 7 {
                    0 => i64::MIN,
                    1 => -1,
                    2 => i64::MIN + 1,
                    3 => 1,
                    _ => (i as i64).wrapping_mul(0x0123_4567_89ab) ^ i64::MIN,
                })
                .collect();
            let i_col = [Column::of(&ints)];
            let i_args = bench.vectors(&i_col);
            let l_col = [Column::of(&longs)];
            let l_args = bench.vectors(&l_col);

            assert_eq!(
                run_one!(
                    FoldKernel::new(NullableBits::<i32, And>::default(), tier),
                    &i_args,
                    SqlType::INT
                ),
                Outcome::of(scalar_nullable::<i32, And>(&ints)),
                "bit_and(int) len={len}"
            );
            assert_eq!(
                run_one!(
                    FoldKernel::new(NullableBits::<i32, Or>::default(), tier),
                    &i_args,
                    SqlType::INT
                ),
                Outcome::of(scalar_nullable::<i32, Or>(&ints)),
                "bit_or(int) len={len}"
            );
            assert_eq!(
                run_one!(
                    FoldKernel::new(NullableBits::<i32, Xor>::default(), tier),
                    &i_args,
                    SqlType::INT
                ),
                Outcome::of(scalar_nullable::<i32, Xor>(&ints)),
                "bit_xor(int) len={len}"
            );
            assert_eq!(
                run_one!(
                    FoldKernel::new(NullableBits::<i64, And>::default(), tier),
                    &l_args,
                    SqlType::LONG
                ),
                Outcome::of(scalar_nullable::<i64, And>(&longs)),
                "bit_and(long) len={len}"
            );
            assert_eq!(
                run_one!(
                    FoldKernel::new(NullableBits::<i64, Or>::default(), tier),
                    &l_args,
                    SqlType::LONG
                ),
                Outcome::of(scalar_nullable::<i64, Or>(&longs)),
                "bit_or(long) len={len}"
            );
            assert_eq!(
                run_one!(
                    FoldKernel::new(NullableBits::<i64, Xor>::default(), tier),
                    &l_args,
                    SqlType::LONG
                ),
                Outcome::of(scalar_nullable::<i64, Xor>(&longs)),
                "bit_xor(long) len={len}"
            );

            // 3. Geomean with sliced Logs across short & unaligned lengths
            let doubles: Vec<f64> = (0..len)
                .map(|i| match i % 11 {
                    0 => f64::NAN,
                    5 => f64::INFINITY,
                    _ => 1.0 + (i % 13) as f64 * 0.25,
                })
                .collect();
            let d_col = [Column::of(&doubles)];
            let d_args = bench.vectors(&d_col);
            let geomean_res = run_one!(Geomean::new(tier), &d_args, SqlType::DOUBLE);
            let finite: Vec<f64> = doubles.iter().copied().filter(|v| v.is_finite()).collect();
            let expected_gm = if finite.is_empty() {
                f64::NAN
            } else {
                let sum: f64 = finite.iter().map(|&v| fdlibm::log(v)).sum();
                fdlibm::exp(sum / finite.len() as f64)
            };
            match (geomean_res, Outcome::of(expected_gm)) {
                (Outcome::Bytes(a), Outcome::Bytes(b)) => {
                    let a = f64::from_le_bytes(a.as_slice().try_into().unwrap());
                    let b = f64::from_le_bytes(b.as_slice().try_into().unwrap());
                    if b.is_nan() {
                        assert!(a.is_nan(), "geomean len={len}: expected NaN, got {a}");
                    } else {
                        assert!(
                            (a - b).abs() <= 1e-11 * b.abs().max(1.0),
                            "geomean len={len}: got {a}, expected {b}"
                        );
                    }
                }
                (a, b) => panic!("geomean len={len}: got {a:?}, expected {b:?}"),
            }
        }
    }
}

#[test]
fn statistics_merges_of_equal_means_keep_no_spread() {
    let bench = Bench::new();
    let mut heap = Heap::new(bench.tas.allocator());
    let values = [0.1f64; 4];
    let weights = [1.0f64; 4];
    let one_col = [Column::of(&values)];
    let one_args = bench.vectors(&one_col);
    let pair_col = [Column::of(&values), Column::of(&values)];
    let pair_args = bench.vectors(&pair_col);
    let weight_col = [Column::of(&values), Column::of(&weights)];
    let weight_args = bench.vectors(&weight_col);

    type StatCase<'a> = (
        &'static str,
        Box<dyn Aggregate>,
        &'a [crate::kernel::expr::vector::Vector],
        f64,
    );

    for tier in tiers() {
        let cases: Vec<StatCase<'_>> = vec![
            (
                "stddev_samp",
                Box::new(FoldKernel::new(
                    Statistic::new(Variance, Variance::sample_deviation),
                    tier,
                )),
                &one_args,
                0.0,
            ),
            (
                "skewness_samp",
                Box::new(FoldKernel::new(
                    Statistic::new(Skewness, Skewness::sample),
                    tier,
                )),
                &one_args,
                f64::NAN,
            ),
            (
                "kurtosis_samp",
                Box::new(FoldKernel::new(
                    Statistic::new(Kurtosis, Kurtosis::sample),
                    tier,
                )),
                &one_args,
                f64::NAN,
            ),
            (
                "covar_samp",
                Box::new(FoldKernel::new(
                    Statistic::new(Covariance, Covariance::sample),
                    tier,
                )),
                &pair_args,
                0.0,
            ),
            (
                "corr",
                Box::new(FoldKernel::new(
                    Statistic::new(Bivariate, Bivariate::correlation),
                    tier,
                )),
                &pair_args,
                f64::NAN,
            ),
            (
                "weighted_stddev_rel",
                Box::new(FoldKernel::new(WeightedDeviation::<true>, tier)),
                &weight_args,
                0.0,
            ),
        ];
        for (name, agg, args, expected) in cases {
            let mut groups = super::Groups::new(&*agg, 3, 0);
            for (part, count) in [1usize, 2, 4].into_iter().enumerate() {
                agg.update_all(args, Sel::All(count), groups.state(part), &mut heap)
                    .unwrap();
            }
            for part in 1..3 {
                let into_bases = groups.bases(&[0]);
                let from_bases = groups.bases(&[part]);
                agg.merge(
                    groups.states(&into_bases),
                    groups.states(&from_bases).shared(),
                    &mut heap,
                )
                .unwrap();
            }
            let bases = groups.bases(&[0]);
            let checks = Checks {
                name: name.to_string(),
                aggregate: &*agg,
                columns: vec![],
                result: SqlType::DOUBLE,
                is_ordered: false,
                merges: false,
            };
            let result = bench.results(&checks, groups.states(&bases), &mut heap);
            assert_eq!(result[0], Outcome::of(expected), "{name}");
        }
    }
}

#[test]
fn statistics_merges_multiply_counts_as_doubles() {
    // Two partial states of 4e9 rows each merge via Chan's formula over f64 so counts^2 = 1.6e19
    // never overflows i64.
    let count: i64 = 4_000_000_000;
    let bench = Bench::new();
    let mut heap = Heap::new(bench.tas.allocator());
    let variance = FoldKernel::new(
        Statistic::new(Variance, Variance::population),
        Tier::detect(),
    );
    let correlation = FoldKernel::new(
        Statistic::new(Bivariate, Bivariate::correlation),
        Tier::detect(),
    );

    // Variance MomentState<2>: [mean, m2]: [f64; 2], count: i64 (24 bytes)
    let mut var_dst = [1.0f64.to_bits(), 4e9f64.to_bits(), count as u64];
    let var_src = [3.0f64.to_bits(), 4e9f64.to_bits(), count as u64];
    let dst_base = [var_dst.as_mut_ptr() as u64];
    let src_base = [var_src.as_ptr() as u64];
    // SAFETY: layouts match `MomentState<2>`.
    unsafe {
        variance
            .merge(
                States::new(&dst_base, 0),
                crate::kernel::agg::SharedStates::new(&src_base, 0),
                &mut heap,
            )
            .unwrap();
    }
    assert_eq!(f64::from_bits(var_dst[0]), 2.0);
    assert_eq!(f64::from_bits(var_dst[1]), 1.6e10);
    assert_eq!(var_dst[2] as i64, 2 * count);

    // Bivariate MomentState<5>: [mean_y, syy, mean_x, sxx, sxy]: [f64; 5], count: i64 (48 bytes)
    let mut corr_dst = [
        1.0f64.to_bits(),
        4e9f64.to_bits(),
        2.0f64.to_bits(),
        4e9f64.to_bits(),
        1e9f64.to_bits(),
        count as u64,
    ];
    let corr_src = [
        3.0f64.to_bits(),
        4e9f64.to_bits(),
        0.0f64.to_bits(),
        4e9f64.to_bits(),
        1e9f64.to_bits(),
        count as u64,
    ];
    let dst_base = [corr_dst.as_mut_ptr() as u64];
    let src_base = [corr_src.as_ptr() as u64];
    // SAFETY: layouts match `MomentState<5>`.
    unsafe {
        correlation
            .merge(
                States::new(&dst_base, 0),
                crate::kernel::agg::SharedStates::new(&src_base, 0),
                &mut heap,
            )
            .unwrap();
    }
    assert_eq!(f64::from_bits(corr_dst[0]), 2.0);
    assert_eq!(f64::from_bits(corr_dst[1]), 1.6e10);
    assert_eq!(f64::from_bits(corr_dst[2]), 1.0);
    assert_eq!(f64::from_bits(corr_dst[3]), 1.6e10);
    assert_eq!(f64::from_bits(corr_dst[4]), -6e9);
    assert_eq!(corr_dst[5] as i64, 2 * count);
}

/// F3 & F2: Tests dispatched `UpdateFold` no-NULL fast paths and `Tally::tally` across all SIMD
/// tiers with 0 NULLs, 1 NULL at start/middle/end, all NULLs, integer overflow boundaries,
/// `-0.0`/`+0.0`/`NaN`/`+/-Inf` floats, and empty/non-empty states.
#[test]
fn f2_tally_and_f3_no_null_fold_paths_all_tiers() {
    use super::Groups;

    let rows = 520usize;
    let groups = 16usize;
    let group_of: Vec<usize> = (0..rows).map(|i| (i * 7 + 3) % groups).collect();
    let group_bytes: Vec<u8> = group_of.iter().map(|&g| g as u8).collect();
    let mut counts = vec![0u32; groups];
    for &g in &group_of {
        counts[g] += 1;
    }
    let all_groups: Vec<usize> = (0..groups).collect();

    // 1. i64 batches: no-NULL, NULL at 0 / mid / end, all-NULL, huge values (wrapping vs exact).
    let base_i64: Vec<i64> = (0..rows).map(|i| (i as i64 * 13) - 2000).collect();
    let mut null0_i64 = base_i64.clone();
    null0_i64[0] = i64::MIN;
    let mut nullm_i64 = base_i64.clone();
    nullm_i64[rows / 2] = i64::MIN;
    let mut nulle_i64 = base_i64.clone();
    nulle_i64[rows - 1] = i64::MIN;
    let all_null_i64 = vec![i64::MIN; rows];
    let huge_i64: Vec<i64> = (0..rows)
        .map(|i| {
            if i % 2 == 0 {
                i64::MAX - 5
            } else {
                i64::MIN + 6
            }
        })
        .collect();

    for tier in tiers() {
        let bench = Bench::new();
        let mut heap = Heap::new(bench.tas.allocator());

        for (tag, data) in [
            ("dense", &base_i64),
            ("null0", &null0_i64),
            ("nullm", &nullm_i64),
            ("nulle", &nulle_i64),
            ("all_null", &all_null_i64),
            ("huge", &huge_i64),
        ] {
            let cols = [Column::of(data)];
            let args = bench.vectors(&cols);

            // Count<i64>, SumCounted<i64>, AvgWhole<i64>
            let cnt = FoldKernel::new(Count::<i64>::default(), tier);
            let sum = FoldKernel::new(SumCounted::<i64>::default(), tier);
            let avg = FoldKernel::new(AvgWhole::<i64>::default(), tier);

            for (name, agg, out_ty, is_exact_i64) in [
                ("count", &cnt as &dyn Aggregate, SqlType::LONG, false),
                ("sum", &sum as &dyn Aggregate, SqlType::LONG, false),
                ("avg", &avg as &dyn Aggregate, SqlType::DOUBLE, true),
            ] {
                let mut g_upd = Groups::new(agg, groups, 0);
                let bases = g_upd.bases(&group_of);
                agg.update(&args, Sel::All(rows), g_upd.states(&bases), &mut heap)
                    .unwrap();

                let mut g_ref = Groups::new(agg, groups, 0);
                for (r, &g) in group_of.iter().enumerate() {
                    agg.update_all(&args, Sel::Rows(&[r as u32]), g_ref.state(g), &mut heap)
                        .unwrap();
                }

                let checks = Checks {
                    name: format!("{name}-{tag}"),
                    aggregate: agg,
                    columns: vec![],
                    result: out_ty,
                    is_ordered: false,
                    merges: false,
                };
                let ub = g_upd.bases(&all_groups);
                let rb = g_ref.bases(&all_groups);
                let res_u = bench.results(&checks, g_upd.states(&ub), &mut heap);
                let res_r = bench.results(&checks, g_ref.states(&rb), &mut heap);
                assert_eq!(res_u, res_r, "F3 {name} {tag} tier={tier:?}");

                // Verify `Tally::tally` returns `true` iff eligible, and matches oracle!
                let tally = agg.tally().expect("should support tally");
                let mut g_tal = Groups::new(agg, groups, 0);
                let tb = g_tal.bases(&all_groups);
                let tallied = tally
                    .tally(&args, &group_bytes, &counts, g_tal.states(&tb))
                    .unwrap();
                let expect_tallied = match tag {
                    "dense" => true,
                    "huge" => !is_exact_i64,
                    _ => false,
                };
                assert_eq!(tallied, expect_tallied, "F2 {name} {tag} tier={tier:?}");
                if tallied {
                    let res_t = bench.results(&checks, g_tal.states(&tb), &mut heap);
                    assert_eq!(res_t, res_r, "F2 oracle {name} {tag} tier={tier:?}");
                }
            }
        }

        // 2. Float tally `-0.0` sign preservation & `NaN`/`Inf` fallback.
        let neg_zero_f64 = vec![-0.0f64; rows];
        let mut mixed_zero = neg_zero_f64.clone();
        // Put +0.0 into group 1 so group 1 becomes +0.0 while all other groups stay -0.0!
        if let Some(pos) = group_of.iter().position(|&g| g == 1) {
            mixed_zero[pos] = 0.0;
        }
        let mut with_inf = neg_zero_f64.clone();
        with_inf[17] = f64::INFINITY;
        let mut with_nan = neg_zero_f64.clone();
        with_nan[17] = f64::NAN;

        let sum_f = FoldKernel::new(SumFloat::<f64>::default(), tier);
        let avg_f = FoldKernel::new(AvgDouble, tier);
        for (agg, name) in [
            (&sum_f as &dyn Aggregate, "sum_f64"),
            (&avg_f as &dyn Aggregate, "avg_f64"),
        ] {
            let tally = agg.tally().unwrap();
            let cols = [Column::of(&mixed_zero)];
            let args = bench.vectors(&cols);
            let mut g_tal = Groups::new(agg, groups, 0);
            let tb = g_tal.bases(&all_groups);
            assert!(tally
                .tally(&args, &group_bytes, &counts, g_tal.states(&tb))
                .unwrap());
            let checks = Checks {
                name: name.to_string(),
                aggregate: agg,
                columns: vec![],
                result: SqlType::DOUBLE,
                is_ordered: false,
                merges: false,
            };
            let res = bench.results(&checks, g_tal.states(&tb), &mut heap);
            for (g, out) in res.iter().enumerate() {
                let Outcome::Bytes(v) = out else {
                    panic!("expected double for group {g}");
                };
                let got = f64::from_le_bytes(v.as_slice().try_into().unwrap());
                if g == 1 {
                    assert_eq!(got.to_bits(), 0.0f64.to_bits(), "{name} g=1 must be +0.0");
                } else {
                    assert_eq!(
                        got.to_bits(),
                        (-0.0f64).to_bits(),
                        "{name} g={g} must keep -0.0"
                    );
                }
            }
            // Inf and NaN must reject tally cleanly so caller falls back.
            for bad in [&with_inf, &with_nan] {
                let bcols = [Column::of(bad)];
                let bargs = bench.vectors(&bcols);
                let mut g_bad = Groups::new(agg, groups, 0);
                let bb = g_bad.bases(&all_groups);
                assert!(!tally
                    .tally(&bargs, &group_bytes, &counts, g_bad.states(&bb))
                    .unwrap());
            }
        }
    }
}

/// Time L3 (`avg(LONG)` above 2^53) + Group V2 / M4 (cancelling `+-1e308` / `+-3e38` float sums
/// across `sum`, `avg`, `ksum`, `nsum`, and keyed `Tally::tally` including prior extreme state).
#[test]
fn round2_avg_long_above_2_pow_53_and_cancelling_extreme_float_sums() {
    use super::Groups;
    let mut bench = Bench::new();

    // 1. Time L3: `avg(LONG)` with values around 2^54 + 1 and i64::MAX / 2 must be exact via i128.
    let base = (1i64 << 54) + 1;
    let longs: Vec<i64> = (0..128)
        .map(|i| if i % 2 == 0 { base } else { base + 2 })
        .collect();
    let expected_avg = (base + 1) as f64;
    for tier in tiers() {
        let agg = FoldKernel::new(AvgWhole::<i64>::default(), tier);
        let checks = Checks {
            name: "avg(LONG) > 2^53".to_string(),
            aggregate: &agg,
            columns: vec![Column::of(&longs)],
            result: SqlType::DOUBLE,
            is_ordered: false,
            merges: true,
        };
        bench.check(
            &checks,
            &|rows| {
                if rows.is_empty() {
                    return Outcome::of(f64::NAN);
                }
                let sum: i128 = rows.iter().map(|&r| longs[r] as i128).sum();
                Outcome::of(sum as f64 / rows.len() as f64)
            },
            &is_equal,
        );
        // Verify full-run result equals `(base + 1) as f64` exactly.
        let mut heap = Heap::new(bench.tas.allocator());
        let mut g = Groups::new(&agg, 1, 0);
        let b = g.bases(&[0]);
        let cols = [Column::of(&longs)];
        let args = bench.vectors(&cols);
        agg.update_all(&args, Sel::All(longs.len()), g.state(0), &mut heap)
            .unwrap();
        let out = bench.results(&checks, g.states(&b), &mut heap);
        assert_eq!(double(&out[0]), expected_avg);
    }

    // 2. Group V2: cancelling alternating `+-1e308` (`DOUBLE`) and `+-3e38` (`FLOAT`) must return
    //    finite `0.0` (not `Inf` or `NaN`) in `sum`, `avg`, `ksum`, `nsum`, and keyed `Tally`.
    let alt_f64: Vec<f64> = (0..128)
        .map(|i| if i % 2 == 0 { 1e308 } else { -1e308 })
        .collect();
    let alt_f32: Vec<f32> = (0..128)
        .map(|i| if i % 2 == 0 { 3e38f32 } else { -3e38f32 })
        .collect();

    for tier in tiers() {
        let mut heap = Heap::new(bench.tas.allocator());
        let sum_d = FoldKernel::new(SumFloat::<f64>::default(), tier);
        let avg_d = FoldKernel::new(AvgDouble, tier);
        let ksum_d = FoldKernel::new(SumCompensated(Kahan), tier);
        let nsum_d = FoldKernel::new(SumCompensated(Neumaier), tier);
        for (agg, name) in [
            (&sum_d as &dyn Aggregate, "sum(f64)"),
            (&avg_d as &dyn Aggregate, "avg(f64)"),
            (&ksum_d as &dyn Aggregate, "ksum(f64)"),
            (&nsum_d as &dyn Aggregate, "nsum(f64)"),
        ] {
            let mut g = Groups::new(agg, 1, 0);
            let b = g.bases(&[0]);
            let cols = [Column::of(&alt_f64)];
            let args = bench.vectors(&cols);
            agg.update_all(&args, Sel::All(alt_f64.len()), g.state(0), &mut heap)
                .unwrap();
            let checks = Checks {
                name: name.to_string(),
                aggregate: agg,
                columns: vec![],
                result: SqlType::DOUBLE,
                is_ordered: false,
                merges: false,
            };
            let out = bench.results(&checks, g.states(&b), &mut heap);
            let val = double(&out[0]);
            assert!(
                val.is_finite() && val == 0.0,
                "{name} tier={tier:?}: expected 0.0, got {val}"
            );
        }

        // FLOAT `+-3e38` cancelling sum.
        let sum_f = FoldKernel::new(SumFloat::<f32>::default(), tier);
        let mut g = Groups::new(&sum_f, 1, 0);
        let b = g.bases(&[0]);
        let cols_f = [Column::of(&alt_f32)];
        let args_f = bench.vectors(&cols_f);
        sum_f
            .update_all(&args_f, Sel::All(alt_f32.len()), g.state(0), &mut heap)
            .unwrap();
        let checks_f = Checks {
            name: "sum(f32)".to_string(),
            aggregate: &sum_f,
            columns: vec![],
            result: SqlType::FLOAT,
            is_ordered: false,
            merges: false,
        };
        let out_f = bench.results(&checks_f, g.states(&b), &mut heap);
        let Outcome::Bytes(bytes) = &out_f[0] else {
            panic!("expected f32 bytes");
        };
        let val_f = f32::from_le_bytes(bytes.as_slice().try_into().unwrap());
        assert!(
            val_f.is_finite() && val_f == 0.0,
            "sum(f32) expected 0.0, got {val_f}"
        );

        // Keyed `Tally::tally` (M4): group 1 receives interleaved `+-1e308` so lane 0 overflows
        // when summed in 8-way interleaved accumulators while row-order sum is finite `0.0`;
        // group 0 starts with `1.5e308` and overflows cleanly on `+0.5e308`.
        let tally = sum_d.tally().unwrap();
        let batch1 = [1.5e308f64];
        let g1 = [0u8];
        let c1 = [1u32, 0, 0, 0, 0, 0, 0, 0];
        let mut g_tal = Groups::new(&sum_d, 8, 0);
        let all_g: Vec<usize> = (0..8).collect();
        let tb = g_tal.bases(&all_g);
        let cols1 = [Column::of(&batch1)];
        let args1 = bench.vectors(&cols1);
        assert!(tally.tally(&args1, &g1, &c1, g_tal.states(&tb)).unwrap());

        let batch2_interleaved: Vec<f64> = (0..32)
            .map(|i| if i % 2 == 0 { 1e308 } else { -1e308 })
            .collect();
        let g2 = vec![1u8; 32];
        let c2 = [0u32, 32, 0, 0, 0, 0, 0, 0];
        let cols2 = [Column::of(&batch2_interleaved)];
        let args2 = bench.vectors(&cols2);
        assert!(tally.tally(&args2, &g2, &c2, g_tal.states(&tb)).unwrap());

        let batch3 = [0.5e308f64, 0.5e308f64];
        let g3 = [0u8, 0u8];
        let c3 = [2u32, 0, 0, 0, 0, 0, 0, 0];
        let cols3 = [Column::of(&batch3)];
        let args3 = bench.vectors(&cols3);
        assert!(tally.tally(&args3, &g3, &c3, g_tal.states(&tb)).unwrap());

        let checks_t = Checks {
            name: "tally sum(f64)".to_string(),
            aggregate: &sum_d,
            columns: vec![],
            result: SqlType::DOUBLE,
            is_ordered: false,
            merges: false,
        };
        let out_t = bench.results(&checks_t, g_tal.states(&tb), &mut heap);
        assert_eq!(double(&out_t[1]), 0.0);
        assert_eq!(double(&out_t[0]), f64::INFINITY);
    }
}

#[test]
fn numerical_overflow_stability_vwap_means_r2_skew_kurt_and_ksum() {
    use super::Groups;
    use crate::kernel::agg::statistics::Doubles;
    use crate::kernel::agg::sum::{Compensation, WindowKahan};

    let bench = Bench::new();

    // 1. `Vwap::merge` must be commutative/symmetric when one worker overflows.
    {
        let mut s_ov = Vwap.empty();
        s_ov = Vwap.add(s_ov, Doubles([1e300, 1e100])); // price * volume overflows to +Inf
        let mut s_ok = Vwap.empty();
        s_ok = Vwap.add(s_ok, Doubles([10.0, 2.0]));
        let ab = Vwap.finish(Vwap.merge(s_ov, s_ok));
        let ba = Vwap.finish(Vwap.merge(s_ok, s_ov));
        assert!(
            !ab.is_finite(),
            "merge(ov, ok) must stay non-finite, got {ab}"
        );
        assert!(
            !ba.is_finite(),
            "merge(ok, ov) must stay non-finite, got {ba}"
        );
        assert_eq!(
            ab.to_bits(),
            ba.to_bits(),
            "Vwap::merge must be order-independent"
        );
    }

    // 2. Overflow-free pooled/merged/weighted mean at `1e307` and cancelling `+-1e308`.
    {
        // Variance (uses `merged_mean`): at `1e307` and `1.5e307`, `(c1 * m1 + c2 * m2)` would
        // overflow `f64::MAX`, while Chan's shift formula keeps the merged mean finite (`1.25e307`).
        // Opposing extremes `-1e308` and `+1e308` also merge to exact `0.0` mean instead of `NaN`.
        let stat_var = Statistic::new(Variance, Variance::population);
        let mut a = stat_var.empty();
        let mut b = stat_var.empty();
        for _ in 0..1_000 {
            a = stat_var.add(a, Doubles([1e307]));
            b = stat_var.add(b, Doubles([1.5e307]));
        }
        let m = stat_var.merge(a, b);
        let merged_mean = m.moments_for_test()[0];
        assert!(
            merged_mean.is_finite() && (merged_mean - 1.25e307).abs() <= 1e295,
            "Variance merged_mean overflowed: {merged_mean}"
        );
        let mut va_neg = stat_var.empty();
        let mut va_pos = stat_var.empty();
        for _ in 0..1_000 {
            va_neg = stat_var.add(va_neg, Doubles([-1e308]));
            va_pos = stat_var.add(va_pos, Doubles([1e308]));
        }
        assert_eq!(stat_var.merge(va_neg, va_pos).moments_for_test()[0], 0.0);
        // At `1e150` and `1.5e150`, both merged mean and `delta^2` stay finite.
        let mut a_mid = stat_var.empty();
        let mut b_mid = stat_var.empty();
        for _ in 0..1_000 {
            a_mid = stat_var.add(a_mid, Doubles([1e150]));
            b_mid = stat_var.add(b_mid, Doubles([1.5e150]));
        }
        let var_mid = stat_var.finish(stat_var.merge(a_mid, b_mid));
        assert!(
            var_mid.is_finite(),
            "Variance at 1e150 overflowed: {var_mid}"
        );

        // Skewness (uses `pooled_mean`) and Kurtosis
        let stat_skew = Statistic::new(Skewness, Skewness::population);
        let mut sa = stat_skew.empty();
        let mut sb = stat_skew.empty();
        for i in 0..100 {
            sa = stat_skew.add(sa, Doubles([1e307 + (i as f64) * 1e295]));
            sb = stat_skew.add(sb, Doubles([1.2e307 + (i as f64) * 1e295]));
        }
        let sm = stat_skew.merge(sa, sb);
        let sm_mean = sm.moments_for_test()[0];
        let expected_skew_mean = 1.1e307 + 49.5 * 1e295;
        assert!(
            sm_mean.is_finite() && (sm_mean - expected_skew_mean).abs() <= 1e294,
            "Skewness pooled_mean overflowed: {sm_mean} (expected ~{expected_skew_mean})"
        );
        // Finite-range Skewness merge (`1e100`) keeps both mean and skewness finite.
        let mut sa_mid = stat_skew.empty();
        let mut sb_mid = stat_skew.empty();
        for i in 0..100 {
            sa_mid = stat_skew.add(sa_mid, Doubles([1e100 + (i as f64) * 1e97]));
            sb_mid = stat_skew.add(sb_mid, Doubles([1.2e100 + (i as f64) * 1e97]));
        }
        assert!(
            stat_skew
                .finish(stat_skew.merge(sa_mid, sb_mid))
                .is_finite(),
            "Skewness at 1e100 overflowed"
        );

        // Extreme scaling of `Skewness` and `Kurtosis` at `m2 = 1e220` and `m2 = 1e-220`.
        assert!(Skewness::population([0.0, 1e220, 1e300], 10.0).is_finite());
        assert!(Skewness::sample([0.0, 1e220, 1e300], 10.0).is_finite());
        assert!(Skewness::population([0.0, 1e-220, 1e-300], 10.0).is_finite());
        assert!(Kurtosis::population([0.0, 1e200, 0.0, 1e300], 10.0).is_finite());
        assert!(Kurtosis::sample([0.0, 1e200, 0.0, 1e300], 10.0).is_finite());
        assert!(Kurtosis::population([0.0, 1e-200, 0.0, 1e-300], 10.0).is_finite());

        // `WeightedDeviation::merge` on `1e307` keeps merged mean finite, on `1e150` keeps
        // deviation finite, and on opposing extremes `+-1e308` yields exact `0.0` mean.
        let mut wa = WeightedDeviation::<false>.empty();
        let mut wb = WeightedDeviation::<false>.empty();
        wa = WeightedDeviation::<false>.add(wa, Doubles([1e307, 1_000.0]));
        wb = WeightedDeviation::<false>.add(wb, Doubles([1.5e307, 1_000.0]));
        let wm = WeightedDeviation::<false>.merge(wa, wb);
        assert!(
            wm.mean_for_test().is_finite() && (wm.mean_for_test() - 1.25e307).abs() <= 1e295,
            "WeightedDeviation::merge mean overflowed at 1e307: {}",
            wm.mean_for_test()
        );
        let mut wa_mid = WeightedDeviation::<false>.empty();
        let mut wb_mid = WeightedDeviation::<false>.empty();
        wa_mid = WeightedDeviation::<false>.add(wa_mid, Doubles([1e150, 1_000.0]));
        wb_mid = WeightedDeviation::<false>.add(wb_mid, Doubles([1.5e150, 1_000.0]));
        assert!(
            WeightedDeviation::<false>
                .finish(WeightedDeviation::<false>.merge(wa_mid, wb_mid))
                .is_finite(),
            "WeightedDeviation::merge overflowed at 1e150"
        );
        // Opposing extremes `+-1e308` mean merges without NaN.
        let mut neg = WeightedDeviation::<false>.empty();
        let mut pos = WeightedDeviation::<false>.empty();
        neg = WeightedDeviation::<false>.add(neg, Doubles([-1e308, 1e308]));
        pos = WeightedDeviation::<false>.add(pos, Doubles([1e308, 1e308]));
        let merged_ext = WeightedDeviation::<false>.merge(neg, pos);
        assert_eq!(merged_ext.mean_for_test(), 0.0);
    }

    // 3. `Bivariate::r2` on `1e100` and `1e-100` yields `1.0`, not `NaN`.
    {
        let r2_big = Bivariate::r2([0.0, 5e199, 0.0, 5e199, 5e199], 2.0);
        assert!(
            (r2_big - 1.0).abs() <= 1e-12,
            "r2 big expected 1.0, got {r2_big}"
        );
        let r2_small = Bivariate::r2([0.0, 5e-201, 0.0, 5e-201, 5e-201], 2.0);
        assert!(
            (r2_small - 1.0).abs() <= 1e-12,
            "r2 small expected 1.0, got {r2_small}"
        );
    }

    // 4. `ksum` / `nsum` / `WindowKahan` preserve `+/-Inf` on overflow and `NaN` on `+Inf + -Inf`.
    {
        for tier in tiers() {
            let mut heap = Heap::new(bench.tas.allocator());
            let ksum = FoldKernel::new(SumCompensated(Kahan), tier);
            let nsum = FoldKernel::new(SumCompensated(Neumaier), tier);
            for (agg, name) in [
                (&ksum as &dyn Aggregate, "ksum"),
                (&nsum as &dyn Aggregate, "nsum"),
            ] {
                let pos_ov = vec![1e308f64; 64];
                let neg_ov = vec![-1e308f64; 64];
                let checks = Checks {
                    name: name.to_string(),
                    aggregate: agg,
                    columns: vec![],
                    result: SqlType::DOUBLE,
                    is_ordered: false,
                    merges: false,
                };
                // +Inf overflow stays +Inf (NOT NaN).
                let mut gp = Groups::new(agg, 1, 0);
                let bp = gp.bases(&[0]);
                let cp = [Column::of(&pos_ov)];
                let ap = bench.vectors(&cp);
                agg.update_all(&ap, Sel::All(pos_ov.len()), gp.state(0), &mut heap)
                    .unwrap();
                assert_eq!(
                    double(&bench.results(&checks, gp.states(&bp), &mut heap)[0]),
                    f64::INFINITY,
                    "{name} +Inf overflow tier={tier:?}"
                );
                // -Inf overflow stays -Inf (NOT NaN).
                let mut gn = Groups::new(agg, 1, 0);
                let bn = gn.bases(&[0]);
                let cn = [Column::of(&neg_ov)];
                let an = bench.vectors(&cn);
                agg.update_all(&an, Sel::All(neg_ov.len()), gn.state(0), &mut heap)
                    .unwrap();
                assert_eq!(
                    double(&bench.results(&checks, gn.states(&bn), &mut heap)[0]),
                    f64::NEG_INFINITY,
                    "{name} -Inf overflow tier={tier:?}"
                );
                // Merging +Inf with -Inf MUST yield NaN!
                agg.merge(gp.states(&bp), gn.states(&bn).shared(), &mut heap)
                    .unwrap();
                assert!(
                    double(&bench.results(&checks, gp.states(&bp), &mut heap)[0]).is_nan(),
                    "{name} +Inf + -Inf must yield NaN tier={tier:?}"
                );
            }
        }
        // `WindowKahan` scalar overflow & opposite infinity.
        let s = WindowKahan::add(WindowKahan::add((0.0, 0.0), 1e308), 1e308);
        assert_eq!(WindowKahan::finish(s), f64::INFINITY);
        assert_eq!(s.1, 0.0);
        let s_more = WindowKahan::add(s, 42.0);
        assert_eq!(WindowKahan::finish(s_more), f64::INFINITY);
        let s_neg = WindowKahan::add(WindowKahan::add((0.0, 0.0), -1e308), -1e308);
        assert_eq!(WindowKahan::finish(s_neg), f64::NEG_INFINITY);
        let s_cancel = WindowKahan::merge(s, s_neg);
        assert!(WindowKahan::finish(s_cancel).is_nan());
    }
}
