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

//! `sum` and `avg` of decimals against sums and divisions on paper.

use super::{is_equal, mixed, tiers, Bench, Checks, Column, Groups, Outcome, ROWS};
use crate::kernel::agg::create::{aggregate, Call, Function};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::types::{Decimal128, Decimal256, Views};
use crate::kernel::agg::Aggregate;
use crate::kernel::error::{KernelErrorKind, KernelResult};
use crate::kernel::expr::tests::decimal::Paper;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::Sel;
use crate::kernel::simd::Tier;
use std::cmp::Ordering;

const POSITION: i64 = 11;

/// The column of `values`, which are NULL or fit the decimal type `ty`.
fn column(ty: SqlType, values: &[Option<Paper>]) -> Column {
    let words: Vec<[u64; 4]> = values
        .iter()
        .map(|value| value.as_ref().map_or([1 << 63, 0, 0, 0], Paper::words))
        .collect();
    let narrow = |words: &[u64; 4], null: i64| match words[0] == 1 << 63 {
        true => null,
        false => words[3] as i64,
    };
    macro_rules! narrow {
        ($ty:ty) => {{
            let null = <$ty>::MIN as i64;
            let values: Vec<$ty> = words
                .iter()
                .map(|words| narrow(words, null) as $ty)
                .collect();
            Column::of(&values)
        }};
    }
    match ty.decimal_precision() {
        ..=2 => narrow!(i8),
        3..=4 => narrow!(i16),
        5..=9 => narrow!(i32),
        10..=18 => narrow!(i64),
        19..=38 => {
            let wide = |words: &[u64; 4]| match words[0] == 1 << 63 {
                true => Decimal128([1 << 63, 0]),
                false => Decimal128([words[2], words[3]]),
            };
            Column::of(&words.iter().map(wide).collect::<Vec<_>>())
        }
        _ => Column::of(
            &words
                .iter()
                .map(|&words| Decimal256(words))
                .collect::<Vec<_>>(),
        ),
    }
}

/// The result `value` of the type `ty`.
fn result(ty: SqlType, value: Option<Paper>) -> Outcome {
    let bytes = |column: Column| {
        let width = column.width;
        let words = column.words.iter().flat_map(|word| word.to_le_bytes());
        Outcome::Bytes(words.take(width).collect())
    };
    bytes(column(ty, &[value]))
}

fn create(tier: Tier, function: Function, ty: SqlType, result: SqlType) -> Box<dyn Aggregate> {
    try_create(tier, function, ty, result).unwrap()
}

fn try_create(
    tier: Tier,
    function: Function,
    ty: SqlType,
    result: SqlType,
) -> KernelResult<Box<dyn Aggregate>> {
    let tas = crate::allocator::TestAllocatorState::new();
    let call = Call {
        function,
        args: &[ty],
        result,
        params: &[POSITION],
        allocator: &tas.allocator(),
    };
    aggregate::<Views>(&call, tier)
}

/// Values of the type `ty` whose sums fit it: NULL, the limits and numbers of any length.
fn values(bench: &mut Bench, ty: SqlType, rows: usize) -> Vec<Option<Paper>> {
    // a sum of 3000 values takes 4 digits more
    let digits = (ty.decimal_precision() as usize).min(72);
    let largest = Paper::power(digits).minus(&Paper::of(1));
    let specials = [
        None,
        Some(largest.negated()),
        Some(largest),
        Some(Paper::of(0)),
        Some(Paper::of(-1)),
    ];
    let picks: Vec<usize> = mixed(&mut bench.rng, rows, &[0, 1, 2, 3, 4], |_| 5);
    picks
        .into_iter()
        .map(|pick| match specials.get(pick) {
            Some(special) => special.clone(),
            None => {
                let length = rand::RngExt::random_range(&mut bench.rng, 0..=digits);
                Some(Paper::random(&mut bench.rng, length))
            }
        })
        .collect()
}

/// A decimal type of every width, and the type of its sum.
pub fn types() -> [(SqlType, SqlType); 6] {
    [
        (2, 1, 18),
        (4, 2, 18),
        (9, 0, 38),
        (18, 5, 38),
        (38, 20, 76),
        (76, 30, 76),
    ]
    .map(|(precision, scale, sum)| {
        (
            SqlType::decimal(precision, scale),
            SqlType::decimal(sum, scale),
        )
    })
}

/// A decimal type of each width from that of `ty` on, with its scale.
fn wider(ty: SqlType) -> Vec<SqlType> {
    [2, 4, 9, 18, 38, 76]
        .into_iter()
        .filter(|&precision| precision >= ty.decimal_precision())
        .map(|precision| SqlType::decimal(precision, ty.decimal_scale()))
        .collect()
}

fn sum_of(values: &[Option<Paper>], rows: &[usize]) -> (Paper, usize) {
    let values = rows.iter().filter_map(|&row| values[row].as_ref());
    values.fold((Paper::of(0), 0), |(sum, count), value| {
        (sum.plus(value), count + 1)
    })
}

#[test]
fn sums() {
    let mut bench = Bench::new();
    for tier in tiers() {
        for (ty, sum) in types()
            .into_iter()
            .flat_map(|(ty, sum)| wider(sum).into_iter().map(move |sum| (ty, sum)))
        {
            let aggregate = create(tier, Function::Sum, ty, sum);
            for rows in ROWS {
                let values = values(&mut bench, ty, rows);
                let checks = Checks {
                    name: format!("sum of {rows} values of {ty} as {sum}"),
                    aggregate: &*aggregate,
                    columns: vec![column(ty, &values)],
                    result: sum,
                    is_ordered: false,
                    merges: true,
                };
                let expected = |rows: &[usize]| match sum_of(&values, rows) {
                    (_, 0) => result(sum, None),
                    (total, _) => result(sum, Some(total)),
                };
                bench.check(&checks, &expected, &is_equal);
            }
        }
    }
}

#[test]
fn extremes_of_any_wider_type() {
    let mut bench = Bench::new();
    for tier in tiers() {
        for (ty, out) in types()
            .into_iter()
            .flat_map(|(ty, _)| wider(ty).into_iter().map(move |out| (ty, out)))
        {
            for (function, better) in [
                (Function::Min, Ordering::Less),
                (Function::Max, Ordering::Greater),
            ] {
                let aggregate = create(tier, function, ty, out);
                for rows in ROWS {
                    let values = values(&mut bench, ty, rows);
                    let checks = Checks {
                        name: format!("{function:?} of {rows} values of {ty} as {out}"),
                        aggregate: &*aggregate,
                        columns: vec![column(ty, &values)],
                        result: out,
                        is_ordered: false,
                        merges: true,
                    };
                    let expected = |rows: &[usize]| {
                        let values = rows.iter().filter_map(|&row| values[row].as_ref());
                        let best = values.reduce(|best, value| match value.compare(best) {
                            order if order == better => value,
                            _ => best,
                        });
                        result(out, best.cloned())
                    };
                    bench.check(&checks, &expected, &is_equal);
                }
            }
        }
    }
}

#[test]
fn a_result_has_room_and_the_scale_of_its_values() {
    for (function, name) in [
        (Function::Sum, "Sum"),
        (Function::Min, "Min"),
        (Function::Max, "Max"),
    ] {
        let ty = SqlType::decimal(18, 5);
        for result in [
            SqlType::decimal(9, 5),
            SqlType::decimal(76, 4),
            SqlType::DOUBLE,
            SqlType::LONG256,
        ] {
            let Err(error) = try_create(Tier::detect(), function, ty, result) else {
                panic!("{name} of {ty} as {result}");
            };
            let expected = format!("no kernel of {name} takes ({ty}) for {result}");
            assert_eq!(error.message(), expected);
        }
    }
}

#[test]
fn averages() {
    let mut bench = Bench::new();
    for (ty, _) in types() {
        let scale = ty.decimal_scale();
        // the scale of the values, more digits, and fewer
        for to in [scale, scale + 3, 0] {
            let precision =
                (ty.decimal_precision() + to - scale.min(to)).clamp(ty.decimal_precision(), 76);
            let mean = SqlType::decimal(precision, to);
            let function = if to == scale {
                Function::Avg
            } else {
                Function::AvgRescale
            };
            let aggregate = create(Tier::detect(), function, ty, mean);
            for rows in ROWS {
                let mut values = values(&mut bench, ty, rows);
                if ty.decimal_precision() == 76 {
                    // leave the digits that the new scale adds
                    let room = Paper::power(68);
                    values
                        .iter_mut()
                        .flatten()
                        .for_each(|value| *value = value.divided(&room).1);
                }
                let checks = Checks {
                    name: format!("avg of {rows} values of {ty} as {mean}"),
                    aggregate: &*aggregate,
                    columns: vec![column(ty, &values)],
                    result: mean,
                    is_ordered: false,
                    merges: true,
                };
                let expected = |rows: &[usize]| {
                    let (sum, count) = sum_of(&values, rows);
                    if count == 0 {
                        return result(mean, None);
                    }
                    let up = to.saturating_sub(scale) as usize;
                    let down = scale.saturating_sub(to) as usize;
                    let count = Paper::of(count as i128).shifted(down);
                    result(mean, Some(sum.shifted(up).rounded(&count, "HALF_EVEN")))
                };
                bench.check(&checks, &expected, &is_equal);
            }
        }
    }
}

/// The results of a group per list of values, or the error that fails the query.
fn results(
    function: Function,
    ty: SqlType,
    of: SqlType,
    lists: &[&[Paper]],
) -> Result<Vec<Outcome>, String> {
    let bench = Bench::new();
    let aggregate = create(Tier::detect(), function, ty, of);
    let mut heap = Heap::new(bench.tas.allocator());
    let mut groups = Groups::new(&*aggregate, lists.len(), 0);
    // the rows one by one say the same as all at once
    let mut others = Groups::new(&*aggregate, lists.len(), 0);
    for (group, list) in lists.iter().enumerate() {
        let list: Vec<Option<Paper>> = list.iter().cloned().map(Some).collect();
        let columns = [column(ty, &list)];
        let args = bench.vectors(&columns);
        let sel = Sel::All(list.len());
        let bases = others.bases(&vec![group; list.len()]);
        aggregate
            .update(&args, sel, others.states(&bases), &mut heap)
            .unwrap();
        aggregate
            .update_all(&args, sel, groups.state(group), &mut heap)
            .unwrap();
    }
    let checks = Checks {
        name: String::new(),
        aggregate: &*aggregate,
        columns: vec![],
        result: of,
        is_ordered: false,
        merges: false,
    };
    let [all, grouped] = [&mut groups, &mut others].map(|groups| {
        let bases = groups.bases(&(0..lists.len()).collect::<Vec<_>>());
        bench
            .try_results(&checks, groups.states(&bases), &mut heap)
            .map_err(|error| {
                assert!(matches!(error.kind(), KernelErrorKind::Query));
                error.message().to_string()
            })
    });
    assert_eq!(all, grouped);
    all
}

#[test]
fn sums_of_the_widest_decimal_overflow() {
    let ty = SqlType::decimal(76, 0);
    let largest = Paper::power(76).minus(&Paper::of(1));
    let failed = |name: &str, reason: &str| {
        Outcome::Failed(format!("[{POSITION}] {name} aggregation failed: {reason}"))
    };
    let [one, two] = [1, 2].map(|count| vec![largest.clone(); count]);
    let less: Vec<Paper> = two.iter().map(Paper::negated).collect();
    let back = [largest.clone(), Paper::of(1), Paper::of(-1)];
    let reason = "an overflow occurred";
    assert_eq!(
        results(Function::Sum, ty, ty, &[&one, &two, &less, &back]).unwrap(),
        [
            result(ty, Some(largest.clone())),
            failed("sum", reason),
            failed("sum", reason),
            result(ty, Some(largest.clone())),
        ]
    );
    assert_eq!(
        results(Function::Avg, ty, ty, &[&one, &two, &less]).unwrap(),
        [
            result(ty, Some(largest.clone())),
            failed("avg", reason),
            failed("avg", reason)
        ]
    );
    // 2^255 lies between 5 and 6 times the largest value
    for (function, name) in [(Function::Sum, "sum"), (Function::Avg, "avg")] {
        for value in [largest.clone(), largest.negated()] {
            assert_eq!(
                results(function, ty, ty, &[&vec![value.clone(); 5]]).unwrap(),
                [failed(name, reason)]
            );
            let message = "Overflow in addition: result exceeds 256-bit capacity";
            let expected = format!("{name} aggregation failed: {message}");
            assert_eq!(
                results(function, ty, ty, &[&one, &vec![value.clone(); 6]]),
                Err(expected)
            );
            // the sum of all rows counts, not that of the first ones
            let mut list = vec![value.clone(); 6];
            list.extend(vec![value.negated(); 5]);
            let expected = [result(
                ty,
                Some(match name {
                    "sum" => value,
                    _ => value.rounded(&Paper::of(11), "HALF_EVEN"),
                }),
            )];
            assert_eq!(results(function, ty, ty, &[&list]).unwrap(), expected);
        }
    }
}

/// A column may hold numbers of more digits than its type has, down to the one next to NULL,
/// of which all words but one are those of NULL.
#[test]
fn numbers_next_to_null_are_no_null() {
    let min = 1 << 63;
    let of_38 = [&[min, 1][..], &[min, min]];
    let of_76 = [&[min, 0, 0, 1][..], &[min, 0, 1, 0], &[min, 1, 0, 0]];
    for (precision, numbers) in [(38, &of_38[..]), (76, &of_76[..])] {
        let ty = SqlType::decimal(precision, 0);
        let sum = SqlType::decimal(76, 0);
        for words in numbers {
            let number = Paper::of_words(words);
            let mut list = vec![number.clone(); 33];
            list.extend(vec![number.negated(); 33]);
            list.push(Paper::of(67 * 5));
            assert_eq!(
                results(Function::Sum, ty, sum, &[&list]).unwrap(),
                [result(sum, Some(Paper::of(67 * 5)))]
            );
            assert_eq!(
                results(Function::Avg, ty, ty, &[&list]).unwrap(),
                [result(ty, Some(Paper::of(5)))]
            );
        }
    }
}

#[test]
fn means_of_too_many_digits_fail() {
    let ty = SqlType::decimal(38, 0);
    let list = [Paper::power(37)];
    let failed =
        |reason: &str| Outcome::Failed(format!("[{POSITION}] avg aggregation failed: {reason}"));
    assert_eq!(
        results(Function::AvgRescale, ty, SqlType::decimal(76, 38), &[&list]).unwrap(),
        [result(SqlType::decimal(76, 38), Some(Paper::power(75)))]
    );
    assert_eq!(
        results(
            Function::AvgRescale,
            ty,
            SqlType::decimal(76, 39),
            &[&list, &[]]
        )
        .unwrap(),
        [
            failed("Overflow in scale adjustment: multiplying by 10^39 exceeds 256-bit capacity"),
            result(SqlType::decimal(76, 39), None),
        ]
    );
    assert_eq!(
        results(Function::AvgRescale, ty, SqlType::decimal(76, 76), &[&list]).unwrap(),
        [failed(
            "Overflow in division: resulting scale would exceed maximum (76)"
        )]
    );
}

#[test]
fn partial_sums_pass_the_null_of_their_values() {
    // the values add up to -2^63 and -2^127, the nulls of LONG and of 128 bits, on the way
    let ty = SqlType::decimal(18, 0);
    let step = Paper::of(-(1i128 << 59));
    let mut list = vec![step; 16];
    list.push(Paper::of(5));
    let sum = SqlType::decimal(38, 0);
    let expected = Some(Paper::of(-(1i128 << 63) + 5));
    assert_eq!(
        results(Function::Sum, ty, sum, &[&list]).unwrap(),
        [result(sum, expected)]
    );
    let ty = SqlType::decimal(38, 0);
    let mut list = vec![Paper::of(-(1i128 << 125)); 4];
    list.push(Paper::of(5));
    let sum = SqlType::decimal(76, 0);
    let expected = Paper::of(i128::MIN + 1).plus(&Paper::of(4));
    assert_eq!(
        results(Function::Sum, ty, sum, &[&list]).unwrap(),
        [result(sum, Some(expected))]
    );
    // -2^255, the null of 256 bits, in either direction and from a merged state
    let ty = SqlType::decimal(76, 0);
    let mut large = Paper::of(1);
    let mut small = Paper::of(-1);
    for _ in 0..252 {
        large = large.plus(&large);
        small = small.plus(&small);
    }
    let down = vec![small.clone(); 8];
    let mut up = vec![Paper::of(5)];
    up.extend(std::iter::repeat_n(large, 7));
    let expected = small.plus(&Paper::of(5));
    let whole: Vec<Paper> = down.iter().chain(&up).cloned().collect();
    assert_eq!(
        results(Function::Sum, ty, ty, &[&whole]).unwrap(),
        [result(ty, Some(expected.clone()))]
    );
    // a state that holds the null merges into another, and another into it
    let bench = Bench::new();
    let aggregate = create(Tier::detect(), Function::Sum, ty, ty);
    let mut heap = Heap::new(bench.tas.allocator());
    let mut groups = Groups::new(&*aggregate, 4, 0);
    for (group, list) in [&down, &up, &up, &down].into_iter().enumerate() {
        let list: Vec<Option<Paper>> = list.iter().cloned().map(Some).collect();
        let columns = [column(ty, &list)];
        let args = bench.vectors(&columns);
        aggregate
            .update_all(&args, Sel::All(list.len()), groups.state(group), &mut heap)
            .unwrap();
    }
    let (into, from) = (groups.bases(&[0, 2]), groups.bases(&[1, 3]));
    aggregate
        .merge(
            groups.states(&into),
            groups.states(&from).shared(),
            &mut heap,
        )
        .unwrap();
    let checks = Checks {
        name: String::new(),
        aggregate: &*aggregate,
        columns: vec![],
        result: ty,
        is_ordered: false,
        merges: false,
    };
    let merged = bench.results(&checks, groups.states(&into), &mut heap);
    assert_eq!(merged, vec![result(ty, Some(expected)); 2]);
}

#[test]
fn i256_and_long320_add_to_matches_plus_across_carry_boundaries() {
    use crate::kernel::agg::decimal::{Long320, Total};
    use crate::kernel::agg::State;
    use crate::kernel::expr::ops::decimal::wide::I256;

    // Test I256::add_to across positive/negative carries, borrows, and 128-bit wraps
    let i256_cases = [
        I256 { hi: 0, lo: 0 },
        I256 { hi: 0, lo: 1 },
        I256 { hi: 0, lo: u128::MAX },
        I256 { hi: 0, lo: u128::MAX - 10 },
        I256 { hi: -1, lo: u128::MAX },
        I256 { hi: -1, lo: u128::MAX - 5 },
        I256 { hi: -1, lo: 0 },
        I256 { hi: 1, lo: 0 },
        I256::of(-100),
        I256::of(100),
        I256::of(i64::MAX as i128),
        I256::of((i64::MIN + 1) as i128),
        I256::of(i128::MAX),
        I256::of(i128::MIN + 1),
    ];
    for &init in &i256_cases {
        for &delta in &i256_cases {
            let mut held = init;
            let state = unsafe { State::at(&raw mut held as *mut u8) };
            delta.add_to(state);
            assert_eq!(held, init.plus(delta), "I256 init={init:?} delta={delta:?}");
        }
    }

    // Test Long320::add_to across low/middle/high carry and borrow cancellation boundaries
    let l320_cases: Vec<Long320> = i256_cases
        .iter()
        .map(|&v| {
            let mut z = Long320::ZERO;
            let s = unsafe { State::at(&raw mut z as *mut u8) };
            // construct via Decimal256::total path or Total::of_i128 + plus
            let big = if v.hi == 0 && v.lo == 0 {
                Long320::ZERO
            } else {
                crate::kernel::agg::decimal::Decimal::total(crate::kernel::agg::types::Decimal256(
                    v.words(),
                ))
            };
            s.write(big);
            z
        })
        .collect();
    for &init in &l320_cases {
        for &delta in &l320_cases {
            let mut held = init;
            let state = unsafe { State::at(&raw mut held as *mut u8) };
            delta.add_to(state);
            let expected = init.plus(delta);
            // Compare raw bytes (Long320 is packed, no padding)
            let a = unsafe {
                std::slice::from_raw_parts(&raw const held as *const u8, size_of::<Long320>())
            };
            let b = unsafe {
                std::slice::from_raw_parts(&raw const expected as *const u8, size_of::<Long320>())
            };
            assert_eq!(a, b);
        }
    }
}

#[test]
fn compact_decimal_sums_and_averages_match_wide() {
    use crate::allocator::AcVec;
    use crate::kernel::expr::vector::Vector;

    let samples: Vec<i64> = vec![
        i64::MIN,
        0,
        1,
        -1,
        42,
        -42,
        1_000_000_000_000,
        -1_000_000_000_000,
        1i64 << 61,
        -(1i64 << 61),
        (1i64 << 62) - 1,
        -(1i64 << 62),
        i64::MIN,
        7,
        -13,
        999_999,
    ];
    let mut dense = Vec::with_capacity(samples.len() * 17);
    for _ in 0..17 {
        dense.extend_from_slice(&samples);
    }
    let rows = dense.len();
    let paper: Vec<Option<Paper>> = dense
        .iter()
        .map(|&v| (v != i64::MIN).then(|| Paper::of(v as i128)))
        .collect();

    for (input_ty, result_ty, function) in [
        (
            SqlType::decimal(31, 4),
            SqlType::decimal(76, 4),
            Function::Sum,
        ),
        (
            SqlType::decimal(31, 4),
            SqlType::decimal(31, 4),
            Function::Avg,
        ),
        (
            SqlType::decimal(47, 6),
            SqlType::decimal(76, 6),
            Function::Sum,
        ),
        (
            SqlType::decimal(47, 6),
            SqlType::decimal(47, 6),
            Function::Avg,
        ),
    ] {
        let width = input_ty.vector_width().unwrap();
        let wide_col = column(input_ty, &paper);
        for tier in tiers() {
            let bench = Bench::new();
            let agg = create(tier, function, input_ty, result_ty);
            assert!(agg.takes_compact());
            let mut heap = Heap::new(bench.tas.allocator());
            let wide_cols = [wide_col.clone()];
            let wide_args = bench.vectors(&wide_cols);
            let mut compact_vec = Vector::new(width).compactable();
            // SAFETY: `dense` outlives all aggregate calls.
            unsafe {
                compact_vec.borrow_compact(dense.as_ptr() as *const u8, rows, false);
            }
            let compact_args = [compact_vec];

            // 1. update_all (dense + sparse)
            let mut g_wide = Groups::new(&*agg, 4, 0);
            let mut g_compact = Groups::new(&*agg, 4, 0);
            let odd: Vec<u32> = (0..rows as u32).filter(|r| r % 2 == 1).collect();
            agg.update_all(&wide_args, Sel::All(rows), g_wide.state(0), &mut heap)
                .unwrap();
            agg.update_all(&compact_args, Sel::All(rows), g_compact.state(0), &mut heap)
                .unwrap();
            agg.update_all(&wide_args, Sel::Rows(&odd), g_wide.state(1), &mut heap)
                .unwrap();
            agg.update_all(
                &compact_args,
                Sel::Rows(&odd),
                g_compact.state(1),
                &mut heap,
            )
            .unwrap();

            // 2. grouped update (scattered + runs)
            let scattered: Vec<usize> = (0..rows).map(|r| r % 4).collect();
            let runs: Vec<usize> = (0..rows).map(|r| (r / 16) % 4).collect();
            for pattern in [&scattered, &runs] {
                let bases_w = g_wide.bases(pattern);
                let bases_c = g_compact.bases(pattern);
                agg.update(
                    &wide_args,
                    Sel::All(rows),
                    g_wide.states(&bases_w),
                    &mut heap,
                )
                .unwrap();
                agg.update(
                    &compact_args,
                    Sel::All(rows),
                    g_compact.states(&bases_c),
                    &mut heap,
                )
                .unwrap();
            }

            // 3. Mix compact and wide batches into the SAME group state
            agg.update_all(&wide_args, Sel::All(rows), g_compact.state(2), &mut heap)
                .unwrap();
            agg.update_all(&compact_args, Sel::All(rows), g_compact.state(2), &mut heap)
                .unwrap();
            agg.update_all(&wide_args, Sel::All(rows), g_wide.state(2), &mut heap)
                .unwrap();
            agg.update_all(&wide_args, Sel::All(rows), g_wide.state(2), &mut heap)
                .unwrap();

            // 4. Scalar compact vector
            let scalar_val: [i64; 1] = [-123_456_789];
            let mut scalar_c = Vector::new(width).compactable();
            // SAFETY: `scalar_val` outlives the call.
            unsafe {
                scalar_c.borrow_compact(scalar_val.as_ptr() as *const u8, 1, true);
            }
            let wide_scalar_cols = [column(input_ty, &vec![Some(Paper::of(-123_456_789)); rows])];
            let wide_scalar_args = bench.vectors(&wide_scalar_cols);
            agg.update_all(&[scalar_c], Sel::All(rows), g_compact.state(3), &mut heap)
                .unwrap();
            agg.update_all(
                &wide_scalar_args,
                Sel::All(rows),
                g_wide.state(3),
                &mut heap,
            )
            .unwrap();

            let checks = Checks {
                name: format!("compact {function:?} {input_ty}"),
                aggregate: &*agg,
                columns: vec![],
                result: result_ty,
                is_ordered: false,
                merges: false,
            };
            let all = [0, 1, 2, 3];
            let bw = g_wide.bases(&all);
            let bc = g_compact.bases(&all);
            let res_w = bench.results(&checks, g_wide.states(&bw), &mut heap);
            let res_c = bench.results(&checks, g_compact.states(&bc), &mut heap);
            assert_eq!(res_c, res_w, "tier={tier:?} fn={function:?} ty={input_ty}");

            // 5. OverRanges (add_each and add_rising)
            if let Some(over) = agg.over_ranges() {
                let ranges = [0..rows / 3, 5..rows / 2, rows / 4..rows];
                let mut r_w = Groups::new(&*agg, ranges.len(), 0);
                let mut r_c = Groups::new(&*agg, ranges.len(), 0);
                let idx = [0, 1, 2];
                let rw_bases = r_w.bases(&idx);
                let rc_bases = r_c.bases(&idx);
                over.add_each(&wide_args, rows, &ranges, r_w.states(&rw_bases))
                    .unwrap();
                over.add_each(&compact_args, rows, &ranges, r_c.states(&rc_bases))
                    .unwrap();
                let mut front_w = AcVec::new_in(bench.tas.allocator());
                let mut front_c = AcVec::new_in(bench.tas.allocator());
                over.add_rising(
                    &wide_args,
                    rows,
                    &ranges,
                    r_w.states(&rw_bases),
                    &mut front_w,
                )
                .unwrap();
                over.add_rising(
                    &compact_args,
                    rows,
                    &ranges,
                    r_c.states(&rc_bases),
                    &mut front_c,
                )
                .unwrap();
                let res_rw = bench.results(&checks, r_w.states(&rw_bases), &mut heap);
                let res_rc = bench.results(&checks, r_c.states(&rc_bases), &mut heap);
                assert_eq!(res_rc, res_rw, "over_ranges tier={tier:?} {function:?}");
            }
        }
    }
}

/// F3: `StoredTotal::is_null_in` compares the high 64-bit word first and only reads lower words
/// when `high == i64::MIN`, so non-NULL states whose high word equals `i64::MIN` (with non-zero
/// low bits) must NOT be mistaken for NULL; and dense no-NULL batches match NULL-containing ones
/// across every SIMD tier.
#[test]
fn stored_total_high_word_null_boundary_and_f3_no_null_paths() {
    use crate::kernel::agg::decimal::StoredTotal;
    use crate::kernel::agg::State;
    use crate::kernel::expr::ops::decimal::wide::I256;

    // 1. Direct `StoredTotal::is_null_in` boundary tests on i128 and I256.
    for &(val, expect_null) in &[
        (i128::MIN, true),
        (i128::MIN + 1, false),
        (i128::MIN + (1i128 << 63), false),
        (0i128, false),
        (-1i128, false),
        (i128::MAX, false),
    ] {
        let mut slot = val;
        // SAFETY: `slot` holds an initialized `i128`.
        let st = unsafe { State::at(&raw mut slot as *mut u8) };
        assert_eq!(i128::is_null_in(st), expect_null, "i128={val}");
    }
    for &(val, expect_null) in &[
        (I256::NULL, true),
        (I256 { hi: i128::MIN, lo: 1 }, false),
        (I256 { hi: i128::MIN + 1, lo: 0 }, false),
        (I256 { hi: i128::MIN + 1, lo: u128::MAX }, false),
        (I256::of(0), false),
        (I256::of(-1), false),
    ] {
        let mut slot = val;
        // SAFETY: `slot` holds an initialized `I256`.
        let st = unsafe { State::at(&raw mut slot as *mut u8) };
        assert_eq!(I256::is_null_in(st), expect_null, "I256={val:?}");
    }

    // 2. End-to-end F3 no-NULL vs 1-NULL-at-start/middle/end vs all-NULL across DECIMAL64/128/256
    //    (both Sum and Avg) and compact 64-bit vectors across all SIMD tiers.
    let rows = 530usize;
    let non_null_vals: Vec<Option<Paper>> = (0..rows)
        .map(|i| Some(Paper::of(((i as i128 % 97) - 48) * 100)))
        .collect();
    let mut null_start = non_null_vals.clone();
    null_start[0] = None;
    let mut null_mid = non_null_vals.clone();
    null_mid[rows / 2] = None;
    let mut null_end = non_null_vals.clone();
    null_end[rows - 1] = None;
    let all_null = vec![None; rows];

    for (in_ty, out_ty, func) in [
        (
            SqlType::decimal(18, 2),
            SqlType::decimal(38, 2),
            Function::Sum,
        ),
        (
            SqlType::decimal(18, 2),
            SqlType::decimal(18, 2),
            Function::Avg,
        ),
        (
            SqlType::decimal(38, 4),
            SqlType::decimal(76, 4),
            Function::Sum,
        ),
        (
            SqlType::decimal(38, 4),
            SqlType::decimal(38, 4),
            Function::Avg,
        ),
    ] {
        for batch in [&non_null_vals, &null_start, &null_mid, &null_end, &all_null] {
            let col = column(in_ty, batch);
            let group_of: Vec<usize> = (0..rows).map(|r| r % 19).collect();
            for tier in tiers() {
                let bench = Bench::new();
                let agg = create(tier, func, in_ty, out_ty);
                let mut heap = Heap::new(bench.tas.allocator());
                let cols = [col.clone()];
                let args = bench.vectors(&cols);
                let mut g_batch = Groups::new(&*agg, 19, 0);
                let bases = g_batch.bases(&group_of);
                agg.update(&args, Sel::All(rows), g_batch.states(&bases), &mut heap)
                    .unwrap();

                // Oracle: row-by-row `update_all` with 1-row selection.
                let mut g_ref = Groups::new(&*agg, 19, 0);
                for (r, &g) in group_of.iter().enumerate() {
                    agg.update_all(&args, Sel::Rows(&[r as u32]), g_ref.state(g), &mut heap)
                        .unwrap();
                }

                let checks = Checks {
                    name: format!("f3 {func:?} {in_ty}"),
                    aggregate: &*agg,
                    columns: vec![],
                    result: out_ty,
                    is_ordered: false,
                    merges: false,
                };
                let all_groups: Vec<usize> = (0..19).collect();
                let gb = g_batch.bases(&all_groups);
                let rb = g_ref.bases(&all_groups);
                assert_eq!(
                    bench.results(&checks, g_batch.states(&gb), &mut heap),
                    bench.results(&checks, g_ref.states(&rb), &mut heap),
                    "tier={tier:?} fn={func:?} ty={in_ty}"
                );
            }
        }
    }
}
