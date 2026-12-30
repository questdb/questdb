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

//! Every function of SQL over every type and every kind of frame that it takes, made by its
//! name: small values, which all types have, against the definition of the function.

use super::places::{windows, Window};
use super::*;
use crate::kernel::agg::{self, create::Function as GroupFunction, heap::Heap};
use crate::kernel::expr::array::Array;
use crate::kernel::expr::ops::decimal::wide::{pow10, U256};
use crate::kernel::expr::types::{null_bytes, tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::expr::view::{Utf8, View};
use crate::kernel::simd::Tier;
use crate::kernel::window::create::{create, create_step, create_total, Call, Family};
use crate::kernel::window::stream::{Batch, States};
use crate::kernel::window::totals::MergedStates;
use crate::kernel::BATCH_ROWS;

/// The bytes of a value of any type, and as a layout stores them.
type Raw = [u8; 32];
type Words = [u64; 4];

fn words(raw: Raw) -> Words {
    std::array::from_fn(|at| u64::from_ne_bytes(raw.as_chunks::<8>().0[at]))
}

fn raw(words: Words) -> Raw {
    let mut raw = [0; 32];
    for (bytes, word) in raw.as_chunks_mut::<8>().0.iter_mut().zip(words) {
        *bytes = word.to_ne_bytes();
    }
    raw
}

const TEXTS: [&str; 4] = ["0", "1", "2", "a text that no view has in itself"];

/// The types without NULL.
fn is_never_null(ty: SqlType) -> bool {
    matches!(ty.tag(), tag::BOOLEAN | tag::BYTE | tag::SHORT)
}

fn encode(ty: SqlType, value: Option<i64>) -> Raw {
    let Some(value) = value else {
        return null_bytes(ty).unwrap();
    };
    let mut raw = [0; 32];
    if ty.is_variable() {
        let text = TEXTS[value.unsigned_abs() as usize];
        return View::text::<Utf8>(text.as_bytes(), true)
            .unwrap()
            .to_value_bytes();
    }
    match ty.tag() {
        tag::DOUBLE => raw[..8].copy_from_slice(&(value as f64).to_le_bytes()),
        tag::FLOAT => raw[..4].copy_from_slice(&(value as f32).to_le_bytes()),
        // the highest word first
        tag::DECIMAL128 | tag::DECIMAL256 => {
            let width = ty.vector_width().unwrap();
            raw[..width].fill(if value < 0 { 0xFF } else { 0 });
            raw[width - 8..width].copy_from_slice(&value.to_le_bytes());
        }
        // no such value is NULL, which some of these types have as 0 or -1
        tag::CHAR | tag::IPV4 | tag::GEOBYTE | tag::GEOSHORT | tag::GEOINT | tag::GEOLONG => {
            raw[0] = value.unsigned_abs() as u8 + 1
        }
        _ => raw[..8].copy_from_slice(&value.to_le_bytes()),
    }
    raw
}

/// The number that a value of a result stands for.
fn decode(ty: SqlType, raw: &Raw) -> Option<f64> {
    let width = ty.vector_width().unwrap();
    if ty.tag() == tag::DOUBLE {
        let value = f64::from_le_bytes(raw[..8].try_into().unwrap());
        return (!value.is_nan()).then_some(value);
    }
    if raw[..width] == null_bytes(ty).unwrap()[..width] {
        return None;
    }
    let mut word = [if raw[width.min(8) - 1] >= 0x80 {
        0xFF
    } else {
        0
    }; 8];
    match ty.tag() {
        tag::DECIMAL128 | tag::DECIMAL256 => word.copy_from_slice(&raw[width - 8..width]),
        _ => word[..width].copy_from_slice(&raw[..width]),
    }
    let scale = if ty.is_decimal() {
        ty.decimal_scale()
    } else {
        0
    };
    Some(i64::from_le_bytes(word) as f64 / 10f64.powi(scale as i32))
}

/// The types that `family` takes, each with that of its result: none for the functions of
/// SUBSAMPLE, whose results are no values, for the functions of a GROUP BY, which
/// [`groups_have_the_results_of_a_group_by`] runs, and for the limit of texts, which no query names.
fn signatures(family: Family) -> Vec<(Vec<SqlType>, SqlType)> {
    const DECIMALS: [(u32, u32); 6] = [(2, 0), (4, 0), (9, 0), (18, 0), (38, 0), (76, 0)];
    let decimals = || DECIMALS.map(|(precision, scale)| SqlType::decimal(precision, scale));
    let double = SqlType::DOUBLE;
    let same = |types: Vec<SqlType>| types.into_iter().map(|ty| (vec![ty], ty)).collect();
    let mut types = vec![
        double,
        SqlType::LONG,
        SqlType::DATE,
        SqlType::TIMESTAMP_MICRO,
    ];
    types.extend(decimals());
    match family {
        Family::Max | Family::Min => same(types),
        Family::FirstValue | Family::LastValue | Family::NthValue => {
            types.extend([SqlType::INT, SqlType::SYMBOL]);
            same(types)
        }
        Family::Lag | Family::Lead => {
            types.extend([SqlType::INT, SqlType::SYMBOL]);
            let with_default = types.clone().into_iter().map(|ty| (vec![ty, ty], ty));
            let alone = types.into_iter().map(|ty| (vec![ty], ty));
            with_default.chain(alone).collect()
        }
        Family::Sum => {
            let precisions = [18, 18, 38, 38, 76, 76];
            let sums = decimals().into_iter().zip(precisions);
            let sums = sums.map(|(ty, precision)| (vec![ty], SqlType::decimal(precision, 0)));
            sums.chain([(vec![double], double)]).collect()
        }
        Family::Avg => {
            // of the type of the values, and rescaled
            let own = decimals().into_iter().map(|ty| (vec![ty], ty));
            let rescaled = decimals()
                .into_iter()
                .map(|ty| (vec![ty], SqlType::decimal(30, 5)));
            own.chain(rescaled)
                .chain([(vec![double], double)])
                .collect()
        }
        Family::Count => {
            types.extend([
                SqlType::BOOLEAN,
                SqlType::BYTE,
                SqlType::SHORT,
                SqlType::CHAR,
            ]);
            types.extend([SqlType::INT, SqlType::SYMBOL, SqlType::FLOAT, SqlType::IPV4]);
            types.extend([
                SqlType::UUID,
                SqlType::LONG256,
                SqlType::VARCHAR,
                SqlType::STRING,
            ]);
            types.extend([5, 10, 25, 50].map(SqlType::geohash));
            let of_values = types.into_iter().map(|ty| (vec![ty], SqlType::LONG));
            of_values.chain([(vec![], SqlType::LONG)]).collect()
        }
        Family::Corr | Family::CovarPop | Family::CovarSamp | Family::Vwema => {
            vec![(vec![double, double], double)]
        }
        Family::MultiPercentileCont | Family::MultiPercentileDisc => {
            vec![(vec![double], SqlType::double_array(1))]
        }
        Family::PercentileDisc => same(vec![double, SqlType::LONG]),
        Family::PercentileCont
        | Family::Ema
        | Family::Ksum
        | Family::StddevPop
        | Family::StddevSamp
        | Family::VarPop
        | Family::VarSamp => vec![(vec![double], double)],
        Family::PercentRank | Family::CumeDist => vec![(vec![], double)],
        Family::RowNumber | Family::Rank | Family::DenseRank | Family::Ntile => {
            vec![(vec![], SqlType::LONG)]
        }
        Family::Cadence | Family::Group | Family::TextLimit | Family::Uniform => vec![],
        Family::Lttb | Family::M4 | Family::MinMax | Family::Sdt => vec![],
    }
}

const HALF: i64 = 0.5f64.to_bits() as i64;

fn params(family: Family) -> &'static [i64] {
    match family {
        Family::Lag | Family::Lead | Family::NthValue => &[2],
        Family::Ntile => &[3],
        Family::Ema | Family::Vwema => &[HALF, 0],
        Family::PercentileCont | Family::PercentileDisc => &[0, 0, HALF],
        Family::MultiPercentileCont | Family::MultiPercentileDisc => &[0, 1, HALF, HALF],
        _ => &[],
    }
}

fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

/// The sum of the products of the differences from the means.
fn spread(a: &[f64], b: &[f64]) -> f64 {
    let (mean_a, mean_b) = (mean(a), mean(b));
    a.iter()
        .zip(b)
        .map(|(a, b)| (a - mean_a) * (b - mean_b))
        .sum()
}

struct Case<'a> {
    window: &'a Window,
    call: Call<'a>,
    /// The values of the arguments by position.
    first: &'a [Option<i64>],
    second: &'a [Option<i64>],
}

impl Case<'_> {
    /// What the function returns for the row at `position`.
    fn expected(&self, position: usize) -> Option<f64> {
        let Self { window, call, first, second } = self;
        let Window { layout, times, peer_starts, .. } = window;
        let (start, end) = layout.partition(position);
        let rows = frame_rows(layout, times, call.frame, position);
        let value = |&row: &usize| first[row].map(|value| value as f64);
        let mut picked = rows.clone();
        picked.retain(|&row| !call.is_ignoring_nulls || first[row].is_some());
        let values: Vec<f64> = rows.iter().filter_map(value).collect();
        let count = values.len() as f64;
        let any = |result: f64| (!values.is_empty()).then_some(result);
        let more = |result: f64| (values.len() > 1).then_some(result);
        let pairs = rows.iter().filter_map(|&row| first[row].zip(second[row]));
        let (ys, xs): (Vec<f64>, Vec<f64>) = pairs.map(|(y, x)| (y as f64, x as f64)).unzip();
        let has_pairs = |least: usize| (ys.len() >= least).then_some(());
        let mut peers = peer_starts
            .iter()
            .copied()
            .filter(|at| (start..end).contains(at));
        let of_partition = |fraction: &dyn Fn(&[f64]) -> f64| {
            let mut values: Vec<f64> = (start..end).filter_map(|row| value(&row)).collect();
            values.sort_by(f64::total_cmp);
            (!values.is_empty()).then(|| fraction(&values))
        };
        let offset = |row: Option<usize>| match row {
            Some(row) => value(&row),
            None if call.args.len() == 2 => second[position].map(|value| value as f64),
            None => None,
        };
        let is_there = |row: &usize| !call.is_ignoring_nulls || first[*row].is_some();
        let average = |is_weighted: bool| {
            let rows = start..position + 1;
            let rows = rows.filter_map(|row| match (first[row], second[row]) {
                (Some(price), Some(volume)) if is_weighted => {
                    (volume > 0).then_some((price * volume, volume))
                }
                (Some(price), _) if !is_weighted => Some((price, 1)),
                _ => None,
            });
            let rows = rows.map(|(price, volume)| (price as f64, volume as f64));
            let sums = rows.reduce(|a, b| ((a.0 + b.0) / 2.0, (a.1 + b.1) / 2.0));
            sums.map(|(prices, volumes)| prices / volumes)
        };
        match call.family {
            Family::Avg => any(mean(&values)),
            Family::Sum | Family::Ksum => any(values.iter().sum()),
            Family::Count if call.args.is_empty() || is_never_null(call.args[0]) => {
                Some(rows.len() as f64)
            }
            Family::Count => Some(count),
            Family::Max => values.iter().copied().reduce(f64::max),
            Family::Min => values.iter().copied().reduce(f64::min),
            Family::VarPop => any(spread(&values, &values) / count),
            Family::VarSamp => more(spread(&values, &values) / (count - 1.0)),
            Family::StddevPop => any((spread(&values, &values) / count).sqrt()),
            Family::StddevSamp => more((spread(&values, &values) / (count - 1.0)).sqrt()),
            Family::CovarPop => has_pairs(1).map(|()| spread(&ys, &xs) / ys.len() as f64),
            Family::CovarSamp => has_pairs(2).map(|()| spread(&ys, &xs) / (ys.len() - 1) as f64),
            Family::Corr => has_pairs(1)
                .map(|()| spread(&ys, &xs) / (spread(&ys, &ys) * spread(&xs, &xs)).sqrt())
                .filter(|result| result.is_finite()),
            Family::FirstValue => picked.first().and_then(value),
            Family::LastValue => picked.last().and_then(value),
            Family::NthValue => picked.get(1).and_then(value),
            Family::Lag => offset((start..position).rev().filter(is_there).nth(1)),
            Family::Lead => offset((position + 1..end).filter(is_there).nth(1)),
            Family::RowNumber => Some((position - start + 1) as f64),
            Family::Rank => peers
                .rfind(|&at| at <= position)
                .map(|at| (at - start + 1) as f64),
            Family::DenseRank => Some(peers.filter(|&at| at <= position).count() as f64),
            Family::PercentRank => {
                let first = peers.rfind(|&at| at <= position).unwrap();
                Some((first - start) as f64 / (end - start - 1).max(1) as f64)
            }
            Family::CumeDist => {
                let next = peers.filter(|&at| at > position).min().unwrap_or(end);
                Some((next - start) as f64 / (end - start) as f64)
            }
            Family::Ntile => {
                let (row, count) = (position - start, end - start);
                let buckets = (0..3).flat_map(|bucket| {
                    let size = count / 3 + (bucket < count % 3) as usize;
                    std::iter::repeat_n(bucket + 1, size)
                });
                buckets.into_iter().nth(row).map(|bucket| bucket as f64)
            }
            Family::Ema => average(false),
            Family::Vwema => average(true),
            _ if rows.is_empty() => None,
            Family::PercentileCont | Family::MultiPercentileCont => of_partition(&|values| {
                (values[(values.len() - 1) / 2] + values[values.len() / 2]) / 2.0
            }),
            Family::PercentileDisc | Family::MultiPercentileDisc => {
                of_partition(&|values| values[(values.len() - 1) / 2])
            }
            family => unreachable!("no values of {family:?}"),
        }
    }

    fn check(&self, position: usize, raw: &Raw) {
        let Self { call, .. } = self;
        let ty = call.result;
        let expected = self.expected(position);
        let actual = if ty.is_variable() {
            // SAFETY: the function keeps its arrays.
            let array = unsafe { Array::read(View::of_value_bytes(raw), ty) }.unwrap();
            array.map(|array| {
                let mut out = [0.0; 2];
                array.copy_to(&mut out).unwrap();
                assert_eq!(out[0], out[1]);
                out[0]
            })
        } else {
            decode(ty, raw)
        };
        let is_same = match (actual, expected) {
            (Some(actual), Some(expected)) => {
                // the average of decimals has the digits of its type
                let digits = if ty.is_decimal() {
                    ty.decimal_scale()
                } else {
                    9
                };
                (actual - expected).abs() <= 0.500_001 * 10f64.powi(-(digits as i32))
            }
            (actual, expected) => actual.is_none() && expected.is_none(),
        };
        assert!(
            is_same,
            "{:?} of {:?} to {ty} over {:?}, NULLs ignored {}: {actual:?} is not {expected:?} at {position}",
            call.family, call.args, call.frame, call.is_ignoring_nulls
        );
    }
}

/// The frames that SQL has for `family`.
fn frames(family: Family) -> Vec<Frame> {
    let frame = |is_range, lo, hi, is_excluding| {
        Frame::from_legacy(is_range, lo, hi, is_excluding).unwrap()
    };
    let whole = frame(false, UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING, false);
    match family {
        Family::Avg
        | Family::Corr
        | Family::Count
        | Family::CovarPop
        | Family::CovarSamp
        | Family::FirstValue
        | Family::Ksum
        | Family::LastValue
        | Family::Max
        | Family::Min
        | Family::NthValue
        | Family::StddevPop
        | Family::StddevSamp
        | Family::Sum
        | Family::VarPop
        | Family::VarSamp => vec![
            whole,
            Frame::RUNNING,
            frame(false, UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING, true),
            frame(false, UNBOUNDED_PRECEDING, -3, false),
            frame(false, UNBOUNDED_PRECEDING, 2, false),
            frame(false, 0, 0, false),
            frame(false, -4, 0, false),
            frame(false, -9, -2, false),
            // on both sides of the most rows that a stream has room for in a state
            frame(false, -7, -5, false),
            frame(false, -8, 0, false),
            frame(false, -15, 0, false),
            frame(false, -16, -1, false),
            frame(false, -31, -31, false),
            frame(false, -32, 0, false),
            frame(false, -40, -6, false),
            // more rows than two pieces have, and than are loaded at once
            frame(false, -200, 0, false),
            frame(false, -500, -3, false),
            frame(false, -2, 3, false),
            frame(false, 0, UNBOUNDED_FOLLOWING, false),
            frame(true, UNBOUNDED_PRECEDING, -5, false),
            frame(true, -20, 0, false),
            frame(true, -30, -5, false),
        ],
        _ => vec![whole],
    }
}

fn has_null_modes(family: Family) -> bool {
    use Family::*;
    matches!(family, FirstValue | LastValue | NthValue | Lag | Lead)
}

/// Runs `test` with a call of every family, whose types and frame are random: with the
/// cells of its arguments, and the case that knows its results.
fn for_each_call(test: impl FnMut(&mut StdRng, [Cells; 2], &Case)) {
    let any = |rng: &mut StdRng, window: &Window, family| {
        let frames = frames(family);
        let is_partitioned = window.layout.starts.len() > 1 || rng.random();
        vec![(frames[rng.random_range(0..frames.len())], is_partitioned)]
    };
    for_each_call_of(any, test);
}

/// The same with the frames that `choose` takes for a family, each with whether the window has a
/// PARTITION BY.
fn for_each_call_of(
    choose: impl Fn(&mut StdRng, &Window, Family) -> Vec<(Frame, bool)>,
    mut test: impl FnMut(&mut StdRng, [Cells; 2], &Case),
) {
    windows(|rng, window| {
        let len = window.layout.len;
        let mut values = || -> Vec<Option<i64>> {
            // sums that slide go another way over rows without a NULL, whose first may come late
            let share = [0.1, 0.8, 1.0][rng.random_range(0..3)];
            let dense = [0, rng.random_range(0..len)][rng.random_range(0..2)];
            let mut value = |position| {
                let has_value = position < dense || rng.random_bool(share);
                has_value.then(|| rng.random_range(-3..=3))
            };
            (0..len).map(&mut value).collect()
        };
        let (first, second) = (values(), values());
        for &(family, _) in Family::ALL {
            let signatures = signatures(family);
            if signatures.is_empty() {
                continue;
            }
            let (args, result) = &signatures[rng.random_range(0..signatures.len())];
            let store = |window: &mut Window, field, values: &[Option<i64>]| {
                let ty = args.get(field).copied().unwrap_or(SqlType::DOUBLE);
                let stored = values.iter().map(|&value| words(encode(ty, value)));
                window.layout.store(field, &stored.collect::<Vec<Words>>())
            };
            let cells = [store(window, 0, &first), store(window, 1, &second)];
            for (frame, is_partitioned) in choose(rng, window, family) {
                let call = Call {
                    family,
                    args,
                    result: *result,
                    frame,
                    is_partitioned,
                    is_ignoring_nulls: has_null_modes(family) && rng.random(),
                    params: params(family),
                    position: 0,
                };
                test(
                    rng,
                    cells,
                    &Case { window, call, first: &first, second: &second },
                );
            }
        }
    });
}

#[test]
fn families_have_names() {
    for &(family, name) in Family::ALL {
        assert_eq!(Family::of_name(name), Some(family));
        assert_eq!(Family::of_code(family as i32), Some(family));
    }
    assert_eq!(Family::of_name("NOTHING"), None);
    assert_eq!(Family::of_code(-1), None);
    assert_eq!(Family::of_code(Family::ALL.len() as i32), None);
}

#[test]
fn every_function_by_name() {
    let mut checks = 0;
    for_each_call(|rng, cells, case| {
        let window = case.window;
        let results = window.layout.cells::<Words>(2);
        let rows = window.rows(true);
        // SAFETY: each row has the values, a time and room for the result.
        let mut function = unsafe {
            create(
                case.call,
                &cells,
                results,
                &rows,
                Tier::detect(),
                &window.allocator,
            )
        }
        .unwrap();
        run(&mut *function, &rows, rng);
        if let Some(failures) = function.failures() {
            assert!(!failures
                .move_to(0, &mut FailedCells::new(&window.allocator))
                .unwrap());
        }
        // a scan per row is slow, so not each of them
        for (position, words) in window.layout.load::<Words>(2).into_iter().enumerate() {
            if rng.random_bool(0.1) {
                case.check(position, &raw(words));
                checks += 1;
            }
        }
    });
    assert!(checks > 10_000);
}

/// The rows of a stream, each its partition and its position there: those of a partition in
/// their order, in runs of up to `longest`.
fn arrivals(rng: &mut StdRng, layout: &Layout, longest: usize) -> Vec<(usize, usize)> {
    let ends = layout.starts.iter().map(|&start| layout.partition(start).1);
    let mut left: Vec<_> = layout
        .starts
        .iter()
        .copied()
        .zip(ends)
        .enumerate()
        .collect();
    let mut arrivals = vec![];
    while !left.is_empty() {
        let at = rng.random_range(0..left.len());
        let (partition, (next, end)) = &mut left[at];
        let run = *next..(*next + rng.random_range(1..=longest)).min(*end);
        *next = run.end;
        arrivals.extend(run.map(|position| (*partition, position)));
        if left[at].1 .0 == left[at].1 .1 {
            left.swap_remove(at);
        }
    }
    arrivals
}

/// The `width` bytes of each value, one after another.
fn dense(values: impl Iterator<Item = Words>, width: usize) -> Vec<Words> {
    let bytes: Vec<u8> = values
        .flat_map(|words| raw(words).into_iter().take(width))
        .collect();
    let word = |bytes: &[u8]| std::array::from_fn(|at| *bytes.get(at).unwrap_or(&0));
    bytes.chunks(32).map(|bytes| words(word(bytes))).collect()
}

/// Checks some results of a stream whose rows come in batches of any size, and tells how many.
fn check_stream(rng: &mut StdRng, case: &Case, is_ordered: bool) -> usize {
    let (window, call) = (case.window, case.call);
    let layout = &window.layout;
    let mut checks = 0;
    let mut step = create_step(call, is_ordered, Tier::detect(), &window.allocator).unwrap();
    // by partition: a word of another function, and the state
    let words_of_state = 1 + step.state_size() / 8;
    let mut states = vec![7u64; layout.starts.len() * words_of_state];
    let first_state = states.as_mut_ptr() as u64;
    for state in states.chunks_mut(words_of_state) {
        // SAFETY: the state has room.
        unsafe { step.begin(state[1..].as_mut_ptr().cast()) };
    }
    let arguments = [layout.load::<Words>(0), layout.load::<Words>(1)];
    let width = call.result.vector_width().unwrap();
    let longest = [1, 5, 300][rng.random_range(0..3)];
    let arrivals = arrivals(rng, layout, longest);
    let mut next = 0;
    while next < arrivals.len() {
        let longest = [1, 50, 300, BATCH_ROWS][rng.random_range(0..4)];
        let batch = &arrivals[next..arrivals.len().min(next + rng.random_range(1..=longest))];
        next += batch.len();
        let columns = call.args.iter().zip(&arguments).map(|(ty, values)| {
            let width = ty.vector_width().unwrap();
            (
                dense(batch.iter().map(|&(_, position)| values[position]), width),
                width,
            )
        });
        let columns: Vec<_> = columns.collect();
        let columns = columns
            .iter()
            .map(|(values, width)| Cells::column(values.as_ptr() as u64, *width));
        let columns: Vec<_> = columns.collect();
        let address = |partition: usize| first_state + 8 * (partition * words_of_state) as u64;
        let addresses: Vec<u64> = batch
            .iter()
            .map(|&(partition, _)| address(partition))
            .collect();
        let times: Vec<i64> = batch
            .iter()
            .map(|&(_, position)| window.times[position])
            .collect();
        let is_first = |position: usize| window.peer_starts.binary_search(&position).is_ok();
        let is_first = batch
            .chunks(64)
            .map(|rows| bits_of(rows.iter().map(|&(_, position)| is_first(position))));
        let is_first: Vec<u64> = is_first.collect();
        let mut results = vec![Words::default(); batch.len()];
        let is_one = layout.starts.len() == 1 && rng.random();
        let batch_of_stream = Batch {
            rows: batch.len(),
            states: if is_one {
                States::One(address(0) as usize).at(8)
            } else {
                States::Each(&addresses, 8)
            },
            is_first_peer: &is_first,
            times: Some(Cells::column(times.as_ptr() as u64, 8)),
            arguments: &columns,
            results: Cells::column(results.as_mut_ptr() as u64, width),
            failed: None,
        };
        // SAFETY: each row has a state, values, a time and room for the result.
        unsafe { step.run(&batch_of_stream) }.unwrap();
        assert!(step
            .failures()
            .and_then(|failures| failures.first(0..batch.len()))
            .is_none());
        for (row, &(_, position)) in batch.iter().enumerate() {
            if rng.random_bool(0.9) {
                continue;
            }
            let mut bytes = [0; 32];
            // SAFETY: the row has a result of the width.
            unsafe {
                let result = results.as_ptr().cast::<u8>().add(row * width);
                result.copy_to(bytes.as_mut_ptr(), width);
            }
            if is_ordered {
                case.check(position, &bytes);
            } else {
                // the only peers of the model are those of the peer groups
                let one = (call.family == Family::CumeDist) as usize as f64;
                assert_eq!(decode(call.result, &bytes), Some(one));
            }
            checks += 1;
        }
    }
    assert!(states.chunks(words_of_state).all(|state| state[0] == 7));
    checks
}

#[test]
fn streams_have_the_results_of_a_sort() {
    let mut streamed = vec![];
    let mut checks = 0;
    for_each_call(|rng, _, case| {
        let call = case.call;
        // without an ORDER BY all rows are peers
        let is_ordered = !matches!(call.family, Family::CumeDist | Family::PercentRank);
        if !call.is_stream(is_ordered) || rng.random() {
            return;
        }
        if !streamed.contains(&call.family) {
            streamed.push(call.family);
        }
        checks += check_stream(rng, case, is_ordered);
    });
    assert!(checks > 10_000, "{checks}");
    // these need the whole partition, whatever their frame, but for the limit of texts
    let others = [
        Family::Cadence,
        Family::Group,
        Family::Lead,
        Family::Lttb,
        Family::M4,
        Family::MinMax,
        Family::MultiPercentileCont,
        Family::MultiPercentileDisc,
        Family::Ntile,
        Family::PercentileCont,
        Family::PercentileDisc,
        Family::Sdt,
        Family::TextLimit,
        Family::Uniform,
    ];
    let missing = Family::ALL.iter().map(|&(family, _)| family);
    let missing: Vec<_> = missing
        .filter(|family| !streamed.contains(family))
        .collect();
    assert_eq!(missing, others);
}

/// The only partition of a stream lets the rows go that no later frame reads, and its frames go
/// another way over rows without a NULL.
#[test]
fn a_stream_of_one_partition_has_the_results_of_a_sort() {
    let mut checks = 0;
    let slides = |rng: &mut StdRng, window: &Window, family| {
        let mut frames = frames(family);
        let is_one = window.layout.starts.len() == 1;
        frames.retain(|frame| is_one && !frame.is_running() && rng.random_bool(0.3));
        frames.into_iter().map(|frame| (frame, false)).collect()
    };
    for_each_call_of(slides, |rng, _, case| {
        if case.call.is_stream(true) && frames(case.call.family).len() > 1 {
            checks += check_stream(rng, case, true);
        }
    });
    assert!(checks > 10_000, "{checks}");
}

/// Partitions of up to 9 states, each of which has some of their rows.
#[test]
fn totals_have_the_results_of_whole_partitions() {
    /// The state, and the result behind it.
    const STATE: usize = 128;
    let mut added = vec![];
    let mut checks = 0;
    for_each_call(|rng, _, case| {
        let (window, mut call) = (case.window, case.call);
        call.frame = Frame::WHOLE;
        call.is_partitioned = true;
        if !call.is_total(Tier::detect(), &window.allocator).unwrap() {
            let total = create_total(call, Tier::detect(), &window.allocator);
            assert!(total.is_err());
            return;
        }
        if !added.contains(&call.family) {
            added.push(call.family);
        }
        let layout = &window.layout;
        let total = create_total(call, Tier::detect(), &window.allocator).unwrap();
        assert!(total.aggregate().state_size() <= STATE);
        // the state that takes the row at each position, and the position its partition starts at
        let (mut entries, mut starts, mut entry_of) = (vec![], vec![], vec![]);
        for &start in &layout.starts {
            let end = layout.partition(start).1;
            let count = rng.random_range(1..10);
            let first = entries.len();
            starts.push(first);
            entries.extend(vec![start; count]);
            entry_of.extend((start..end).map(|_| first + rng.random_range(0..count)));
        }
        let mut memory = vec![[0u64; (STATE + 32) / 8]; entries.len()];
        let mut places: Vec<usize> = (0..entries.len()).collect();
        places.shuffle(rng);
        let base = memory.as_mut_ptr() as u64;
        let address = |place: &usize| base + (place * (STATE + 32)) as u64;
        let addresses: Vec<u64> = places.iter().map(address).collect();
        let mut heap = Heap::new(window.allocator.clone());
        // SAFETY: the memory has room for each state.
        total
            .aggregate()
            .init(unsafe { agg::States::new(&addresses, 0) });
        let arguments = [layout.load::<Words>(0), layout.load::<Words>(1)];
        for from in (0..layout.len).step_by(700) {
            let rows = from..layout.len.min(from + 700);
            let mut args = vec![];
            for (ty, values) in call.args.iter().zip(&arguments) {
                let width = ty.vector_width().unwrap();
                let values = dense(values[rows.clone()].iter().copied(), width);
                let mut arg = Vector::new(width);
                // SAFETY: the values outlive the vector.
                unsafe { arg.borrow(values.as_ptr().cast(), rows.len(), false) };
                args.push((arg, values));
            }
            let (args, _values): (Vec<_>, Vec<_>) = args.into_iter().unzip();
            let states = entry_of[rows.clone()].iter().map(|&entry| addresses[entry]);
            let states: Vec<u64> = states.collect();
            // SAFETY: as above.
            let states = unsafe { agg::States::new(&states, 0) };
            let aggregate = total.aggregate();
            aggregate
                .update(&args, Sel::All(rows.len()), states, &mut heap)
                .unwrap();
        }
        let partitions = marks(entries.len(), &starts, &window.allocator);
        let rows = Rows {
            order: Order::Wide(&addresses),
            partitions: &partitions,
            peers: None,
            times: None,
            is_time_descending: None,
            range: None,
            failed: None,
            is_output_staged: false,
        };
        let results = Cells::field(STATE);
        // SAFETY: each row has a state and room for the result.
        let mut function = unsafe { MergedStates::new(total, 0, results, &window.allocator) };
        run(&mut function, &rows, rng);
        let whole = Case { call, ..*case };
        for (entry, &start) in entries.iter().enumerate() {
            if rng.random_bool(0.1) {
                let words = memory[places[entry]][STATE / 8..].try_into().unwrap();
                whole.check(start, &raw(words));
                checks += 1;
            }
        }
    });
    assert!(checks > 10_000, "{checks}");
    assert_eq!(added.len(), 13, "{added:?}");
}

/// The results of a partition whose sum has too many digits fail, and no others.
#[test]
fn a_total_that_fails_does_so_in_each_row_of_its_partition() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let ty = SqlType::decimal(76, 0);
    let of_group = |function: GroupFunction| [function as i64, 42];
    let (sum, avg) = (of_group(GroupFunction::Sum), of_group(GroupFunction::Avg));
    let calls: [(Family, &[i64], u32); 4] = [
        (Family::Sum, &[], 0),
        // the average has no more digits than this at the scale of the values
        (Family::Avg, &[], 10),
        (Family::Group, &sum, 0),
        (Family::Group, &avg, 10),
    ];
    for (family, params, scale) in calls {
        let call = Call {
            family,
            args: &[ty],
            result: SqlType::decimal(76, scale),
            frame: Frame::WHOLE,
            is_partitioned: true,
            is_ignoring_nulls: false,
            params,
            position: 42,
        };
        let total = create_total(call, Tier::detect(), &allocator).unwrap();
        let mut memory = vec![[0u64; 16]; 6];
        let addresses: Vec<u64> = memory
            .iter_mut()
            .map(|row| row.as_mut_ptr() as u64)
            .collect();
        let most = pow10(76).wrapping_sub(U256::ONE).signed(false).words();
        let values = [[0, 0, 0, 1], most, most, most, [0, 0, 0, 2], [0, 0, 0, 3]];
        let mut arg = Vector::new(32);
        // SAFETY: the values outlive the vector.
        unsafe { arg.borrow(values.as_ptr().cast(), 6, false) };
        // SAFETY: a row has 128 bytes, and the state takes up to 80.
        let states = unsafe { agg::States::new(&addresses, 0) };
        let aggregate = total.aggregate();
        assert!(aggregate.state_size() <= 80);
        aggregate.init(states);
        aggregate
            .update(
                &[arg],
                Sel::All(6),
                states,
                &mut Heap::new(allocator.clone()),
            )
            .unwrap();
        let partitions = marks(6, &[0, 1, 4, 5], &allocator);
        let rows = Rows {
            order: Order::Wide(&addresses),
            partitions: &partitions,
            peers: None,
            times: None,
            is_time_descending: None,
            range: None,
            failed: None,
            is_output_staged: false,
        };
        // SAFETY: each row has a state and room for the result.
        let mut function = unsafe { MergedStates::new(total, 0, Cells::field(80), &allocator) };
        evaluate_task(&function, &rows, 0).unwrap();
        let mut failed = FailedCells::new(&allocator);
        function
            .failures()
            .unwrap()
            .move_to(7, &mut failed)
            .unwrap();
        failed.sort();
        for (at, &row) in addresses.iter().enumerate() {
            let error = failed.find(row, 7);
            assert_eq!(error.is_some(), (1..4).contains(&at), "{family:?} {at}");
            assert!(error.is_none_or(|error| error.position == 42));
        }
    }
}

/// The functions of a GROUP BY add infinities up and tell values apart that a window function
/// takes for the same. A state that grows with its group, or one without a PARTITION BY, has the
/// rows of its partition instead of those of a driver.
#[test]
fn groups_have_the_results_of_a_group_by() {
    const VALUES: [f64; 9] = [
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        5e-11,
        1e-11,
        -0.0,
        0.25,
        -1.5,
        3.0,
    ];
    let mut checks = 0;
    windows(|rng, window| {
        let len = window.layout.len;
        // the last ones add up without a loss
        let from = [0, 5][rng.random_range(0..2)];
        let doubles: Vec<f64> = (0..len)
            .map(|_| VALUES[rng.random_range(from..VALUES.len())])
            .collect();
        let texts: Vec<Option<&str>> = (0..len)
            .map(|_| rng.random_bool(0.8).then(|| TEXTS[rng.random_range(0..4)]))
            .collect();
        let views: Vec<View> = texts
            .iter()
            .map(|text| match text {
                Some(text) => View::text::<Utf8>(text.as_bytes(), true).unwrap(),
                None => View::NULL,
            })
            .collect();
        // an infinity is NULL here
        let ints: Vec<i32> = doubles
            .iter()
            .map(|v| {
                if v.is_finite() {
                    (v * 4.0) as i32
                } else {
                    i32::MIN
                }
            })
            .collect();
        let bools: Vec<u8> = doubles.iter().map(|&v| (v > 1.0) as u8).collect();
        let (double, long, text) = (SqlType::DOUBLE, SqlType::LONG, SqlType::VARCHAR);
        let (int, boolean) = (SqlType::INT, SqlType::BOOLEAN);
        let functions = [
            (GroupFunction::Sum, double, double, true),
            (GroupFunction::Avg, double, double, true),
            (GroupFunction::Min, double, double, true),
            (GroupFunction::Max, double, double, true),
            (GroupFunction::CountStar, double, long, true),
            (GroupFunction::CountDistinct, text, long, false),
            (GroupFunction::Max, text, text, false),
            (GroupFunction::Min, int, int, true),
            (GroupFunction::BoolOr, boolean, boolean, true),
        ];
        let (function, arg, result, is_fixed) = functions[rng.random_range(0..functions.len())];
        let is_partitioned = rng.random_bool(0.5);
        let arguments = match arg.tag() {
            tag::VARCHAR => window.layout.store(0, &views),
            tag::INT => window.layout.store(0, &ints),
            tag::BOOLEAN => window.layout.store(0, &bools),
            _ => window.layout.store(0, &doubles),
        };
        let results = window.layout.cells::<Words>(2);
        let args = [arg];
        let params = [function as i64];
        let call = Call {
            family: Family::Group,
            args: &args[..(function != GroupFunction::CountStar) as usize],
            result,
            frame: Frame::WHOLE,
            is_partitioned,
            is_ignoring_nulls: false,
            params: &params,
            position: 0,
        };
        let is_total = is_fixed && is_partitioned;
        assert_eq!(
            call.is_total(Tier::detect(), &window.allocator).unwrap(),
            is_total
        );
        assert!(!call.is_stream(false));
        let rows = window.rows(true);
        // SAFETY: each row has the values and room for the result.
        let mut function_over_rows = unsafe {
            create(
                call,
                &[arguments],
                results,
                &rows,
                Tier::detect(),
                &window.allocator,
            )
        }
        .unwrap();
        run(&mut *function_over_rows, &rows, rng);
        for (position, words) in window.layout.load::<Words>(2).into_iter().enumerate() {
            let (start, end) = window.layout.partition(position);
            if !rng.random_bool(0.1) || end - start > 500 {
                continue;
            }
            checks += 1;
            let bytes = raw(words);
            let texts = texts[start..end].iter().flatten().copied();
            if result.is_variable() {
                let view = View::of_value_bytes(&bytes);
                // SAFETY: the function keeps its texts.
                let actual = (!view.is_null()).then(|| unsafe { view.bytes(result) });
                assert_eq!(actual, texts.max().map(str::as_bytes));
                continue;
            }
            let values = doubles[start..end].iter().copied().filter(|v| !v.is_nan());
            let count = values.clone().count();
            let sum = values.clone().sum::<f64>();
            let or_null = |value: f64| if count > 0 { value } else { f64::NAN };
            // min and max of a GROUP BY take infinities for NULL
            let finite = values.clone().filter(|v| v.is_finite());
            let ints = ints[start..end].iter().filter(|&&v| v != i32::MIN);
            let expected = match function {
                GroupFunction::Min if arg.tag() == tag::INT => {
                    ints.min().map_or(f64::NAN, |&v| v.into())
                }
                GroupFunction::BoolOr => bools[start..end].contains(&1) as u8 as f64,
                GroupFunction::Sum => or_null(sum),
                GroupFunction::Avg => or_null(sum / count as f64),
                GroupFunction::Min => finite.fold(f64::NAN, f64::min),
                GroupFunction::Max => finite.fold(f64::NAN, f64::max),
                GroupFunction::CountStar => (end - start) as f64,
                _ => texts.collect::<std::collections::HashSet<_>>().len() as f64,
            };
            let actual = match result.tag() {
                tag::LONG => i64::from_ne_bytes(bytes[..8].try_into().unwrap()) as f64,
                tag::INT => match i32::from_ne_bytes(bytes[..4].try_into().unwrap()) {
                    i32::MIN => f64::NAN,
                    value => value.into(),
                },
                tag::BOOLEAN => bytes[0].into(),
                _ => f64::from_ne_bytes(bytes[..8].try_into().unwrap()),
            };
            let is_rounded = matches!(function, GroupFunction::Sum | GroupFunction::Avg);
            assert!(
                actual == expected
                    || actual.is_nan() && expected.is_nan()
                    || is_rounded && (actual - expected).abs() < 1e-9,
                "{function:?}: {actual} is not {expected} over {:?}",
                &doubles[start..end]
            );
        }
    });
    assert!(checks > 1_000, "{checks}");
}

#[test]
fn calls_that_no_function_takes() {
    windows(|rng, window| {
        let cells = window.layout.cells::<Words>(0);
        let rows = window.rows(true);
        let (double, long) = (SqlType::DOUBLE, SqlType::LONG);
        type Refused<'a> = (Family, &'a [SqlType], SqlType, &'a [i64], &'a str);
        let calls: [Refused; 11] = [
            (
                Family::Sum,
                &[SqlType::VARCHAR],
                double,
                &[],
                "no window kernel of Sum takes (VARCHAR)",
            ),
            (
                Family::Max,
                &[],
                double,
                &[],
                "no window kernel of Max takes ()",
            ),
            (
                Family::Corr,
                &[double],
                double,
                &[],
                "no window kernel of Corr takes (DOUBLE)",
            ),
            (
                Family::Count,
                &[double],
                SqlType::INT,
                &[],
                "Count does not return a INT",
            ),
            (
                Family::Lag,
                &[double],
                SqlType::INT,
                &[1],
                "no window kernel of Lag takes (DOUBLE)",
            ),
            (
                Family::Lag,
                &[double],
                double,
                &[],
                "no such parameter of Lag",
            ),
            (
                Family::Lead,
                &[double],
                double,
                &[-1],
                "no such parameter of Lead",
            ),
            (
                Family::NthValue,
                &[long],
                long,
                &[0],
                "nth_value() counts from 1",
            ),
            (
                Family::Ema,
                &[double],
                double,
                &[HALF],
                "no such parameter of Ema",
            ),
            (
                Family::Group,
                &[double],
                double,
                &[-1],
                "no function of a GROUP BY",
            ),
            (
                Family::Group,
                &[double],
                double,
                &[GroupFunction::Sum as i64],
                "a GROUP BY over a frame, or one that reads the order of the rows",
            ),
        ];
        let (family, args, result, params, message) = calls[rng.random_range(0..calls.len())];
        let call = Call {
            family,
            args,
            result,
            frame: Frame::RUNNING,
            is_partitioned: true,
            is_ignoring_nulls: false,
            params,
            position: 0,
        };
        // SAFETY: nothing runs.
        let created = unsafe {
            create(
                call,
                &[cells; 2],
                cells,
                &rows,
                Tier::detect(),
                &window.allocator,
            )
        };
        assert_eq!(created.err().unwrap().to_string(), message);
    });
}

#[test]
fn the_sign_of_a_zero_sum_depends_on_where_it_starts() {
    windows(|rng, window| {
        let (double, len) = (SqlType::DOUBLE, window.layout.len);
        let cells = window.layout.store(0, &vec![-0.0f64; len]);
        let results = window.layout.store(2, &vec![1.0f64; len]);
        let family = [Family::Avg, Family::Sum][rng.random_range(0..2)];
        let frames = frames(family);
        let call = Call {
            family,
            args: &[double],
            result: double,
            frame: frames[rng.random_range(0..frames.len())],
            is_partitioned: rng.random(),
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
        };
        let rows = window.rows(false);
        // SAFETY: each row has a value, a time and room for a result.
        let function = unsafe {
            create(
                call,
                &[cells],
                results,
                &rows,
                Tier::detect(),
                &window.allocator,
            )
        };
        run(&mut *function.unwrap(), &rows, rng);
        let Frame { lo, hi, .. } = call.frame;
        let is_sliding = !lo.is_unbounded_preceding() && hi.is_current_row();
        for (position, sum) in window.layout.load::<f64>(2).into_iter().enumerate() {
            let rows = frame_rows(&window.layout, &window.times, call.frame, position);
            assert_eq!(rows.is_empty(), sum.is_nan());
            let has_first = rows.first() == Some(&window.layout.partition(position).0);
            let is_first = call.frame.is_whole() || is_sliding && has_first;
            let is_copy = call.frame.is_current_row()
                && call.frame.mode == crate::kernel::window::frame::FrameMode::Rows;
            let is_negative = is_first && call.is_partitioned || is_copy;
            assert!(rows.is_empty() || sum == 0.0 && sum.is_sign_negative() == is_negative);
        }
    });
}

/// Infinities are NULL for every function, but show where a row gets its own value.
#[test]
fn an_infinity_shows_in_frames_that_give_a_row_its_own_value() {
    windows(|rng, window| {
        let (double, len) = (SqlType::DOUBLE, window.layout.len);
        let some = [f64::INFINITY, f64::NEG_INFINITY, f64::NAN, -0.0, 7.0];
        let values: Vec<f64> = (0..len).map(|_| some[rng.random_range(0..5)]).collect();
        let cells = window.layout.store(0, &values);
        let results = window.layout.store(2, &vec![1.0f64; len]);
        let families = [
            Family::Avg,
            Family::Sum,
            Family::Ksum,
            Family::FirstValue,
            Family::LastValue,
        ];
        let family = families[rng.random_range(0..5)];
        let lo = [0, -1, -3, UNBOUNDED_PRECEDING][rng.random_range(0..4)];
        let frame = Frame::from_legacy(rng.random(), lo, 0, false).unwrap();
        let is_first = family == Family::FirstValue;
        let call = Call {
            family,
            args: &[double],
            result: double,
            frame,
            is_partitioned: rng.random(),
            is_ignoring_nulls: is_first || family == Family::LastValue,
            params: &[],
            position: 0,
        };
        let rows = window.rows(false);
        // SAFETY: each row has a value, a time and room for a result.
        let function = unsafe {
            create(
                call,
                &[cells],
                results,
                &rows,
                Tier::detect(),
                &window.allocator,
            )
        };
        run(&mut *function.unwrap(), &rows, rng);
        let of_row = window.layout.load::<f64>(0);
        let is_copy = lo == 0 && frame.mode == crate::kernel::window::frame::FrameMode::Rows;
        for (position, result) in window.layout.load::<f64>(2).into_iter().enumerate() {
            let rows = frame_rows(&window.layout, &window.times, frame, position);
            let mut finite = rows
                .iter()
                .map(|&row| of_row[row])
                .filter(|value| value.is_finite());
            let is_new = frame.mode == crate::kernel::window::frame::FrameMode::LegacyTimeRange
                && call.is_partitioned
                && rows[0] == position;
            let is_new = is_new && position == window.layout.partition(position).0;
            let expected = match finite.next() {
                _ if is_copy => of_row[position],
                None if is_first && lo != UNBOUNDED_PRECEDING && !is_new => of_row[position],
                None => f64::NAN,
                Some(first) if is_first => first,
                Some(first) if family == Family::LastValue => finite.next_back().unwrap_or(first),
                Some(_) => {
                    assert!(result.is_finite());
                    continue;
                }
            };
            assert_eq!(
                result.to_bits(),
                expected.to_bits(),
                "{call:?} at {position}"
            );
        }

        // the rows of the first partition as a stream
        let (_, end) = window.layout.partition(0);
        let rows = end.min(BATCH_ROWS);
        let mut step = create_step(call, true, Tier::detect(), &window.allocator).unwrap();
        let mut state = vec![0u64; step.state_size() / 8];
        let mut streamed = vec![0.0f64; rows];
        let batch = Batch {
            rows,
            states: States::One(state.as_mut_ptr() as usize),
            is_first_peer: &[],
            times: Some(Cells::column(window.times.as_ptr() as u64, 8)),
            arguments: &[Cells::column(of_row.as_ptr() as u64, 8)],
            results: Cells::column(streamed.as_mut_ptr() as u64, 8),
            failed: None,
        };
        // SAFETY: the state has room, and each row a value, a time and room for the result.
        unsafe {
            step.begin(state.as_mut_ptr().cast());
            step.run(&batch).unwrap();
        }
        for (result, expected) in streamed.iter().zip(window.layout.load::<f64>(2)) {
            assert_eq!(result.to_bits(), expected.to_bits(), "{call:?}");
        }
    });
}

/// `WholePartition::write` takes the contiguous `Cells::run` fast path for every result width
/// (`1, 2, 4, 8, 16, 32` bytes) when output cells lie one after another (`Order::Same`).
#[test]
fn whole_partition_writes_contiguous_values_of_every_width() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let len = 9usize;
    let partitions = marks(len, &[0, 3, 7], &allocator);
    let rows = Rows {
        order: Order::Same(len),
        partitions: &partitions,
        peers: None,
        times: None,
        is_time_descending: None,
        range: None,
        failed: None,
        is_output_staged: false,
    };

    // 1 B: BOOL_OR (BOOLEAN)
    let bools: [u8; 9] = [0, 1, 0, 0, 0, 0, 0, 1, 1];
    let mut out_b = [0u8; 9];
    let call = Call {
        family: Family::Group,
        args: &[SqlType::BOOLEAN],
        result: SqlType::BOOLEAN,
        frame: Frame::WHOLE,
        is_partitioned: false,
        is_ignoring_nulls: false,
        params: &[GroupFunction::BoolOr as i64],
        position: 0,
    };
    let mut f = unsafe {
        create(
            call,
            &[Cells::column(bools.as_ptr() as u64, 1)],
            Cells::column(out_b.as_mut_ptr() as u64, 1),
            &rows,
            Tier::detect(),
            &allocator,
        )
    }
    .unwrap();
    run(&mut *f, &rows, &mut rng);
    assert_eq!(out_b, [1, 1, 1, 0, 0, 0, 0, 1, 1]);
    drop(f);

    // 2 B: BIT_OR (SHORT)
    let shorts: [i16; 9] = [1, 2, 4, 8, 16, 0, 32, 64, 128];
    let mut out_s = [0i16; 9];
    let call = Call {
        family: Family::Group,
        args: &[SqlType::SHORT],
        result: SqlType::SHORT,
        frame: Frame::WHOLE,
        is_partitioned: false,
        is_ignoring_nulls: false,
        params: &[GroupFunction::BitOr as i64],
        position: 0,
    };
    let mut f = unsafe {
        create(
            call,
            &[Cells::column(shorts.as_ptr() as u64, 2)],
            Cells::column(out_s.as_mut_ptr() as u64, 2),
            &rows,
            Tier::detect(),
            &allocator,
        )
    }
    .unwrap();
    run(&mut *f, &rows, &mut rng);
    assert_eq!(out_s, [7, 7, 7, 56, 56, 56, 56, 192, 192]);
    drop(f);

    // 4 B: MAX (INT)
    let ints: [i32; 9] = [1, 9, i32::MIN, i32::MIN, -3, -7, i32::MIN, 42, 0];
    let mut out_i = [0i32; 9];
    let call = Call {
        family: Family::Group,
        args: &[SqlType::INT],
        result: SqlType::INT,
        frame: Frame::WHOLE,
        is_partitioned: false,
        is_ignoring_nulls: false,
        params: &[GroupFunction::Max as i64],
        position: 0,
    };
    let mut f = unsafe {
        create(
            call,
            &[Cells::column(ints.as_ptr() as u64, 4)],
            Cells::column(out_i.as_mut_ptr() as u64, 4),
            &rows,
            Tier::detect(),
            &allocator,
        )
    }
    .unwrap();
    run(&mut *f, &rows, &mut rng);
    assert_eq!(out_i, [9, 9, 9, -3, -3, -3, -3, 42, 42]);
    drop(f);

    // 8 B: SUM (LONG)
    let longs: [i64; 9] = [1, 2, 3, 10, 20, i64::MIN, 30, 5, 6];
    let mut out_l = [0i64; 9];
    let call = Call {
        family: Family::Group,
        args: &[SqlType::LONG],
        result: SqlType::LONG,
        frame: Frame::WHOLE,
        is_partitioned: false,
        is_ignoring_nulls: false,
        params: &[GroupFunction::Sum as i64],
        position: 0,
    };
    let mut f = unsafe {
        create(
            call,
            &[Cells::column(longs.as_ptr() as u64, 8)],
            Cells::column(out_l.as_mut_ptr() as u64, 8),
            &rows,
            Tier::detect(),
            &allocator,
        )
    }
    .unwrap();
    run(&mut *f, &rows, &mut rng);
    assert_eq!(out_l, [6, 6, 6, 60, 60, 60, 60, 11, 11]);
    drop(f);

    // 16 B: MAX (VARCHAR -> View)
    let strs = ["b", "c", "a", "x", "y", "z", "w", "m", "n"];
    let views: Vec<View> = strs
        .iter()
        .map(|s| View::text::<Utf8>(s.as_bytes(), true).unwrap())
        .collect();
    let mut out_v = [View::NULL; 9];
    let call = Call {
        family: Family::Group,
        args: &[SqlType::VARCHAR],
        result: SqlType::VARCHAR,
        frame: Frame::WHOLE,
        is_partitioned: false,
        is_ignoring_nulls: false,
        params: &[GroupFunction::Max as i64],
        position: 0,
    };
    let mut f = unsafe {
        create(
            call,
            &[Cells::column(views.as_ptr() as u64, 16)],
            Cells::column(out_v.as_mut_ptr() as u64, 16),
            &rows,
            Tier::detect(),
            &allocator,
        )
    }
    .unwrap();
    run(&mut *f, &rows, &mut rng);
    let got: Vec<&[u8]> = out_v
        .iter()
        .map(|v| unsafe { v.bytes(SqlType::VARCHAR) })
        .collect();
    assert_eq!(
        got,
        vec![
            b"c".as_slice(),
            b"c",
            b"c",
            b"z",
            b"z",
            b"z",
            b"z",
            b"n",
            b"n"
        ]
    );
    drop(f);

    // 32 B: SUM (DECIMAL(76, 0))
    let dec = SqlType::decimal(76, 0);
    let dec_in: [[u8; 32]; 9] = std::array::from_fn(|i| encode(dec, Some((i + 1) as i64)));
    let mut dec_out = [[0u8; 32]; 9];
    let call = Call {
        family: Family::Group,
        args: &[dec],
        result: dec,
        frame: Frame::WHOLE,
        is_partitioned: false,
        is_ignoring_nulls: false,
        params: &[GroupFunction::Sum as i64],
        position: 0,
    };
    let mut f = unsafe {
        create(
            call,
            &[Cells::column(dec_in.as_ptr() as u64, 32)],
            Cells::column(dec_out.as_mut_ptr() as u64, 32),
            &rows,
            Tier::detect(),
            &allocator,
        )
    }
    .unwrap();
    run(&mut *f, &rows, &mut rng);
    let got_dec: Vec<Option<f64>> = dec_out.iter().map(|r| decode(dec, r)).collect();
    assert_eq!(
        got_dec,
        vec![
            Some(6.0),
            Some(6.0),
            Some(6.0),
            Some(22.0),
            Some(22.0),
            Some(22.0),
            Some(22.0),
            Some(17.0),
            Some(17.0),
        ]
    );
    drop((f, partitions, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}
