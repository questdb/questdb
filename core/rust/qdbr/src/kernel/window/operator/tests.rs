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

//! The operator with threads whose calls overlap, against a sort and a scan of the rows.

use super::*;
use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::agg::types::Decimal256;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::ops::decimal::wide::{pow10, U256};
use crate::kernel::expr::tests::layouts::{utf16, Column};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::fixtures::*;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{RowBatch, RowRun};
use crate::kernel::sort::keys::{flags, KeyDesc};
use crate::kernel::test_seed;
use crate::kernel::window::create::Family;
use crate::kernel::window::frame::{Bound, Exclusion, Frame};
use crate::kernel::window::operator::order::Sources;
use crate::kernel::window::TASK;
use crate::kernel::BATCH_ROWS;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

mod drivers;
mod subsample;
use drivers::{stream, stream_together, Streamed};

/// A window operator over a relation: the PARTITION BY, the time order of the input, other
/// orders, a value, and a column that only the output has.
struct Case {
    relation: Relation,
    /// The columns that the output lacks.
    hidden: Vec<u32>,
    /// Whether the window does not keep the keys among them.
    drops_keys: bool,
    keys: Vec<u32>,
    /// By ORDER BY: the columns, and whether each is descending.
    orders: Vec<Vec<(u32, bool)>>,
    /// The column of the values.
    value: u32,
    /// That of the defaults of `lag` and `lead`, if they have one.
    default: Option<u32>,
    /// Over each order: the functions, and their parameter.
    calls: Vec<(Family, i64)>,
    frame: Frame,
}

const CALLS: [(Family, i64); 4] = [
    (Family::RowNumber, 0),
    (Family::Rank, 0),
    (Family::Lag, 3),
    (Family::Count, 0),
];

impl Case {
    /// The columns that the window keeps.
    fn kept(&self) -> Vec<u32> {
        let is_dropped = |column: &u32| {
            self.drops_keys && self.keys.contains(column) && self.hidden.contains(column)
        };
        let columns = 0..self.relation.types.len() as u32;
        columns.filter(|column| !is_dropped(column)).collect()
    }

    fn spec(&self, time: u32, allocator: &QdbAllocator) -> Arc<WindowSpec, QdbAllocator> {
        let types = &self.relation.types;
        let keys: Vec<_> = self
            .keys
            .iter()
            .map(|&column| (column, types[column as usize]))
            .collect();
        let columns = self.kept();
        let place = |column: u32| columns.iter().position(|&own| own == column).unwrap() as u32;
        let kept: Vec<_> = columns
            .iter()
            .map(|&column| Kept {
                column,
                ty: types[column as usize],
                is_output: !self.hidden.contains(&column),
            })
            .collect();
        let descs: Vec<Vec<KeyDesc>> = self
            .orders
            .iter()
            .map(|order| {
                let desc = |&(column, is_desc): &(u32, bool)| {
                    let is_ranked = types[column as usize] == SqlType::SYMBOL;
                    KeyDesc {
                        column: place(column) as i32,
                        ty: types[column as usize].code(),
                        flags: is_desc as i32 * flags::DESC + is_ranked as i32 * flags::IS_RANKED,
                        symbol_count: 0,
                    }
                };
                order.iter().map(desc).collect()
            })
            .collect();
        let orders: Vec<_> = descs
            .iter()
            .map(|keys| Order {
                keys,
                delivered_keys: if keys.len() == 1 && keys[0].column as u32 == place(time) {
                    1
                } else {
                    0
                },
                has_exact_peers: false,
            })
            .collect();
        let mut calls = vec![];
        let args = [self.value, self.default.unwrap_or(self.value)].map(place);
        for order in 0..orders.len() as u32 {
            for (family, param) in &self.calls {
                calls.push(CallOver {
                    family: *family,
                    args: match family {
                        Family::RowNumber | Family::Rank => &[],
                        Family::Lag | Family::Lead if self.default.is_some() => &args,
                        _ => &args[..1],
                    },
                    result: SqlType::LONG,
                    frame: self.frame,
                    // a parameter that `first_value` does not have
                    is_ignoring_nulls: (*family, *param) == (Family::FirstValue, 1),
                    params: std::slice::from_ref(param),
                    position: 0,
                    order,
                });
            }
        }
        let spec = WindowSpec::new(&keys, &kept, &orders, &calls, None, allocator).unwrap();
        Arc::new_in(spec, allocator.clone())
    }

    /// What the operator writes after the kept columns, by row and call.
    fn expected(&self) -> Vec<Row> {
        let rows = &self.relation.rows;
        let mut results = vec![vec![]; rows.len()];
        let mut partitions: HashMap<Vec<&Cell>, Vec<usize>> = HashMap::new();
        for (at, row) in rows.iter().enumerate() {
            let key = self
                .keys
                .iter()
                .map(|&column| &row[column as usize])
                .collect();
            partitions.entry(key).or_default().push(at);
        }
        for order in &self.orders {
            let by_order = |&a: &usize, &b: &usize| {
                let by = |&(column, is_desc): &(u32, bool)| {
                    let ty = self.relation.types[column as usize];
                    let of = |row: usize| &rows[row][column as usize];
                    let order = compare(ty, of(a), of(b));
                    if is_desc {
                        order.reverse()
                    } else {
                        order
                    }
                };
                order
                    .iter()
                    .map(by)
                    .find(|order| order.is_ne())
                    .unwrap_or(Ordering::Equal)
            };
            for partition in partitions.values() {
                let mut partition = partition.clone();
                partition.sort_by(by_order);
                let value = |row: usize| rows[row][self.value as usize].clone();
                let all = partition.iter().map(|&row| value(row));
                // no call that asks for these reads a value that failed
                let all = all.filter(|cell| *cell != null_of(SqlType::LONG) && !is_failed(cell));
                let all: Vec<Cell> = all.collect();
                let by_value = |a: &Cell, b: &Cell| compare(SqlType::LONG, a, b);
                let or_null = |cell: Option<&Cell>| cell.cloned().unwrap_or(null_of(SqlType::LONG));
                let max = or_null(all.iter().max_by(|a, b| by_value(a, b)));
                let min = or_null(all.iter().min_by(|a, b| by_value(a, b)));
                let (mut rank, mut count) = (1, 0);
                for (at, &row) in partition.iter().enumerate() {
                    if at > 0 && by_order(&partition[at - 1], &row).is_ne() {
                        rank = at as i64 + 1;
                    }
                    count += (value(row) != null_of(SqlType::LONG)) as i64;
                    let other = |offset: i64| {
                        let at = at.checked_add_signed(offset as isize);
                        let default = |column: u32| rows[row][column as usize].clone();
                        match at.and_then(|at| partition.get(at)) {
                            Some(&row) => value(row),
                            None => self.default.map_or(null_of(SqlType::LONG), default),
                        }
                    };
                    let frame = match self.frame {
                        Frame::WHOLE => &partition[..],
                        _ => &partition[..=at],
                    };
                    let values = || frame.iter().map(|&row| value(row));
                    results[row].extend(self.calls.iter().map(|&(family, param)| match family {
                        Family::FirstValue if param == 1 => {
                            let is_there = |cell: &Cell| *cell != null_of(SqlType::LONG);
                            or_null(values().find(is_there).as_ref())
                        }
                        Family::FirstValue => or_null(values().next().as_ref()),
                        Family::LastValue => or_null(values().next_back().as_ref()),
                        Family::NthValue => or_null(values().nth(param as usize - 1).as_ref()),
                        Family::RowNumber => long(at as i64 + 1),
                        Family::Rank => long(rank),
                        Family::Lag => other(-param),
                        Family::Lead => other(param),
                        Family::Max => max.clone(),
                        Family::Min => min.clone(),
                        _ if self.frame == Frame::WHOLE => long(all.len() as i64),
                        _ => long(count),
                    }));
                }
            }
        }
        results
    }
}

fn compare(ty: SqlType, a: &Cell, b: &Cell) -> Ordering {
    let long = |cell: &Cell| i64::from_le_bytes(cell.as_ref().unwrap()[..].try_into().unwrap());
    let units = |cell: &Cell| -> Option<Vec<u16>> {
        let units = cell.as_ref()?.as_chunks::<2>().0.iter();
        Some(units.map(|unit| u16::from_le_bytes(*unit)).collect())
    };
    match ty.tag() {
        tag::LONG | tag::TIMESTAMP => long(a).cmp(&long(b)),
        tag::SYMBOL | tag::STRING => units(a).cmp(&units(b)),
        _ => a.cmp(b),
    }
}

/// Runs `calls` calls on `threads` threads.
fn overlap(threads: usize, calls: usize, call: impl Fn(usize, usize) + Sync) {
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for thread in 0..threads {
            let (next, call) = (&next, &call);
            scope.spawn(move || loop {
                let at = next.fetch_add(1, Relaxed);
                if at >= calls {
                    break;
                }
                call(thread, at);
            });
        }
    });
}

type Spec = Arc<WindowSpec, QdbAllocator>;

/// Runs all rounds of `execution`, each with the memory of `drivers`.
fn evaluate(
    execution: &WindowExecution,
    drivers: &mut [WindowDriver],
    symbols: &[u64],
    rng: &mut StdRng,
) -> KernelResult<Vec<usize>> {
    let has_threads = drivers.len() > 1;
    // SAFETY: the dictionaries live as long as the case.
    let next_round = || unsafe { execution.next_round(symbols) };
    // SAFETY: a thread has its driver, and a call its number.
    let run = |driver: &mut WindowDriver, at: usize| unsafe { execution.run(driver, at) };
    run_rounds(drivers, has_threads, rng, next_round, run)
}

/// The rows of `part`.
fn read_part(
    reader: &mut WindowReader,
    execution: &WindowExecution,
    part: usize,
    allocator: &QdbAllocator,
) -> KernelResult<Vec<Row>> {
    let mut rows = vec![];
    let mut outputs = Outputs::new(allocator);
    reader.begin(execution, part)?;
    loop {
        let progress = reader.next(execution, outputs.batch())?;
        rows.extend(outputs.take());
        if progress == Progress::NeedsInput {
            outputs.end();
            return Ok(rows);
        }
    }
}

/// Pushes the rows of `case` on `threads` threads, in `batches`, and returns the rows that they
/// read, in order.
fn run(
    case: &Case,
    spec: &Spec,
    expected_rows: u64,
    threads: usize,
    batches: &[Range<usize>],
    seed: u64,
    allocator: &QdbAllocator,
) -> Vec<Row> {
    let execution = WindowExecution::new(Arc::clone(spec), expected_rows, 0, allocator).unwrap();
    let drivers: Vec<_> = (0..threads)
        .map(|_| Mutex::new(WindowDriver::new(Arc::clone(spec), allocator).unwrap()))
        .collect();
    // the memory of batches whose columns last
    let lasting = Mutex::new(vec![]);
    overlap(threads, threads, |_, thread| {
        let mut driver = drivers[thread].lock().unwrap();
        let mut gaps = 0;
        for (at, own) in batches.iter().enumerate() {
            let mut rng = StdRng::seed_from_u64(seed ^ at as u64);
            // the rows of some batches do not follow those of the one before
            gaps += rng.random_range(0..4) / 3 * 5;
            if rng.random_range(0..threads) != thread {
                continue;
            }
            let rows = &case.relation.rows[own.clone()];
            let batch = case.relation.batch(rows, &mut rng);
            let is_lasting = rng.random();
            let input = WindowInput {
                columns: &batch.descs,
                rows: rows.len(),
                first_token: own.start as u64 + gaps,
                lasting: &vec![is_lasting as u8; batch.descs.len()],
                owners: &[],
            };
            // SAFETY: the batch describes its memory.
            let progress = unsafe { driver.push(&execution, &input) };
            assert_eq!(progress.unwrap(), Progress::NeedsInput);
            if is_lasting {
                lasting.lock().unwrap().push(Passed(batch));
            } else {
                batch.end();
            }
        }
        execution.finish(&mut driver).unwrap();
    });
    let mut drivers: Vec<_> = drivers
        .into_iter()
        .map(|driver| driver.into_inner().unwrap())
        .collect();
    let mut rng = StdRng::seed_from_u64(seed);
    let kept = case.kept();
    let symbols = case.relation.symbols();
    let symbols: Vec<u64> = kept
        .iter()
        .map(|&column| symbols[column as usize])
        .collect();
    evaluate(&execution, &mut drivers, &symbols, &mut rng).unwrap();
    drop(drivers);
    // the kept columns by their number, and after them the results
    let shown = (0..kept.len()).filter(|&at| !case.hidden.contains(&kept[at]));
    let results = kept.len()..kept.len() + spec.calls.len();
    let outputs: Vec<u32> = shown.chain(results).map(|output| output as u32).collect();
    let parts: Vec<_> = (0..execution.parts().unwrap())
        .map(|_| Mutex::new(vec![]))
        .collect();
    overlap(threads, parts.len(), |_, part| {
        let mut reader = WindowReader::new(Arc::clone(spec), &outputs, allocator).unwrap();
        *parts[part].lock().unwrap() = read_part(&mut reader, &execution, part, allocator).unwrap();
    });
    parts
        .into_iter()
        .flat_map(|part| part.into_inner().unwrap())
        .collect()
}

fn check(case: &Case, threads: usize, rows_hint: u64, rng: &mut StdRng) {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let spec = case.spec(case.keys.len() as u32, &allocator);
    let len = case.relation.rows.len();
    let batches = cut(len, BATCH_ROWS, rng);
    let rows = run(
        case,
        &spec,
        rows_hint,
        threads,
        &batches,
        rng.random(),
        &allocator,
    );
    assert_eq!(rows.len(), len);
    let expected = case.expected();
    let kept = case.relation.types.len() - case.hidden.len();
    for (at, row) in rows.iter().enumerate() {
        let own = case.relation.rows[at].iter().zip(0..);
        let shown = own.filter(|(_, column)| !case.hidden.contains(column));
        assert!(
            row[..kept].iter().eq(shown.map(|(cell, _)| cell)),
            "row {at}"
        );
        assert_eq!(
            row[kept..],
            expected[at],
            "row {at} of {len}: {:?}",
            case.relation.rows[at]
        );
    }
    drop((spec, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// A case of `len` rows with `distinct` keys, of which one has `skew` of 100 rows.
fn case(key_types: &[SqlType], len: usize, distinct: u64, skew: u32, rng: &mut StdRng) -> Case {
    let mut types = key_types.to_vec();
    types.extend([SqlType::TIMESTAMP_MICRO, SqlType::LONG]);
    let order_types = [
        SqlType::LONG,
        SqlType::VARCHAR,
        SqlType::STRING,
        SqlType::SYMBOL,
    ];
    types.push(order_types[rng.random_range(0..4)]);
    types.push(SqlType::LONG);
    let keys = key_types.len();
    let mut time = 0;
    let mut rows = vec![];
    for _ in 0..len {
        let n = if rng.random_range(0..100) < skew {
            1
        } else {
            rng.random_range(0..distinct)
        };
        let mut row: Row = key_types
            .iter()
            .enumerate()
            .map(|(at, &ty)| value(ty, if at == 0 { n } else { n % 3 + 5 }, true))
            .collect();
        time += rng.random_range(0..3) / 2;
        row.push(long(time));
        row.push(if rng.random_range(0..5) == 0 {
            null_of(SqlType::LONG)
        } else {
            long(rng.random_range(-50..50))
        });
        row.push(value(types[keys + 2], rng.random_range(0..40), false));
        row.push(match rng.random_range(0..200) {
            0 => failed(rng.random_range(1..100)),
            _ => long(rng.random()),
        });
        rows.push(row);
    }
    let relation = Relation::new(types, rows, 1, rng);
    let (time, value, other) = (keys as u32, keys as u32 + 1, keys as u32 + 2);
    let orders = vec![
        vec![(time, false)],
        vec![(value, true)],
        vec![(other, false), (value, true), (time, false)],
    ];
    // a key, or what only the calls read
    let hidden = (0..keys as u32 + 3).filter(|_| rng.random_range(0..4) == 0);
    let hidden = hidden.collect();
    Case {
        relation,
        hidden,
        drops_keys: false,
        keys: (0..keys as u32).collect(),
        orders,
        value,
        default: None,
        calls: CALLS.to_vec(),
        frame: Frame::RUNNING,
    }
}

/// The same relation with aggregates over whole partitions, of which drivers keep the states.
fn of_totals(mut case: Case) -> Case {
    case.orders.truncate(1);
    case.calls = vec![(Family::Max, 0), (Family::Count, 0), (Family::Min, 0)];
    case.frame = Frame::WHOLE;
    case
}

/// Checks some of the calls over each ORDER BY alone that the rows do not come in: the sort finds
/// the partitions too where its entries hold their keys.
fn check_each_sort(case: &mut Case, threads: usize, rng: &mut StdRng) {
    let (orders, calls) = (case.orders.clone(), case.calls.clone());
    for order in &orders[1..] {
        case.orders = vec![order.clone()];
        case.calls.rotate_left(rng.random_range(0..calls.len()));
        case.calls.truncate(rng.random_range(1..=calls.len()));
        case.drops_keys = rng.random();
        check(case, threads, case.relation.rows.len() as u64, rng);
        case.calls = calls.clone();
    }
    case.drops_keys = false;
    case.orders = orders;
}

#[test]
fn windows_are_those_of_a_sort_and_a_scan() {
    use SqlType as T;
    let mut rng = StdRng::seed_from_u64(test_seed());
    let keys: [&[SqlType]; 10] = [
        &[],
        &[T::INT],
        &[T::SYMBOL],
        &[T::LONG],
        &[T::VARCHAR],
        &[T::SYMBOL, T::INT],
        // two words, of which the values leave some bytes
        &[T::SYMBOL, T::LONG],
        &[T::INT, T::SYMBOL, T::INT],
        &[T::STRING, T::UUID],
        &[T::decimal(76, 5)],
    ];
    for (at, keys) in keys.iter().enumerate() {
        for (len, distinct, skew) in [
            (0, 1, 0),
            (1, 1, 0),
            (700, 20, 0),
            (3000, 5, 0),
            (9000, 3000, 30),
        ] {
            let threads = 1 + (at + len) % 4;
            let mut case = case(keys, len, distinct, skew, &mut rng);
            check(&case, threads, len as u64, &mut rng);
            check_each_sort(&mut case, threads, &mut rng);
            check(&of_totals(case), threads, len as u64, &mut rng);
        }
    }
}

#[test]
fn many_rows_spread_over_groups_of_all_sizes() {
    use SqlType as T;
    let mut rng = StdRng::seed_from_u64(test_seed());
    // a driver partitions many rows itself, and leaves few to the rounds
    for (threads, keys, distinct, skew) in [
        (4, &[T::LONG][..], 60_000, 0),
        (10, &[T::LONG], 60_000, 0),
        (2, &[T::VARCHAR], 5000, 60),
        (10, &[T::VARCHAR], 5000, 60),
        (4, &[T::SYMBOL], 3, 0),
        (4, &[], 1, 0),
    ] {
        let mut case = case(keys, 80_000, distinct, skew, &mut rng);
        check(&case, threads, 80_000, &mut rng);
        check_each_sort(&mut case, threads, &mut rng);
        check(&of_totals(case), threads, 80_000, &mut rng);
    }
}

/// Rows that threads took in turns of any length come into the order of their tokens.
#[test]
fn rows_of_several_buffers_merge_by_token() {
    const STRIDE: usize = 24;
    const TOKEN: usize = 16;
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    for round in 0..200 {
        let len = rng.random_range(0..600u64);
        let longest = [1, 2, 9, 200][round % 4];
        // by buffer, its parts, of which a row has three words
        let mut buffers = vec![vec![]; rng.random_range(1..7)];
        let mut token = 0;
        while token < len {
            let end = len.min(token + rng.random_range(1..=longest));
            let buffer = rng.random_range(0..buffers.len());
            for token in token..end {
                let parts: &mut Vec<Vec<[u64; 3]>> = &mut buffers[buffer];
                if parts.is_empty() || rng.random_range(0..50) == 0 {
                    parts.push(vec![]);
                }
                parts
                    .last_mut()
                    .unwrap()
                    .push([rng.random(), rng.random(), token]);
            }
            token = end;
        }
        let mut sources = Sources::new(STRIDE, &tas.allocator());
        for parts in &buffers {
            sources.begin_buffer().unwrap();
            for part in parts {
                let run = RowRun { start: part.as_ptr().cast(), rows: part.len() };
                sources.add_run(run).unwrap();
            }
        }
        // SAFETY: the parts have rows with a token.
        unsafe { sources.merge(TOKEN) }.unwrap();
        assert_eq!(sources.len() as u64, len);
        let mut rows = vec![0; len as usize];
        sources.read(0, &mut rows).unwrap();
        // SAFETY: as above.
        let token = |row: &u64| unsafe { ((row + TOKEN as u64) as *const u64).read() };
        assert!(rows.iter().map(token).eq(0..len), "round {round}");
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn keys_with_the_same_hash_stay_apart() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    // a group that one thread takes, and one that threads share
    for (len, distinct) in [(400, 12), (3000, 7)] {
        let mut case = case(&[SqlType::UUID], len, 1, 0, &mut rng);
        for row in case.relation.rows.iter_mut() {
            let first = rng.random_range(0..distinct);
            row[0] = Some(
                [first, colliding(1, 2, first)]
                    .map(u64::to_le_bytes)
                    .concat(),
            );
        }
        check(&case, 3, 0, &mut rng);
        check(&of_totals(case), 3, 0, &mut rng);
    }
}

#[test]
fn streams_are_those_of_a_sort_and_a_scan() {
    use SqlType as T;
    let mut rng = StdRng::seed_from_u64(test_seed());
    let keys: [&[SqlType]; 6] = [
        &[],
        &[T::INT],
        &[T::SYMBOL],
        &[T::VARCHAR],
        &[T::SYMBOL, T::LONG],
        &[T::UUID],
    ];
    for keys in keys {
        for (len, distinct, longest) in [
            (0, 1, 5),
            (1, 1, 5),
            (900, 40, 1),
            (3000, 5, 200),
            (9000, 3000, 700),
            (9000, 60, BATCH_ROWS),
        ] {
            for offset in [1, 3, 400] {
                let mut case = case(keys, len, distinct, 0, &mut rng);
                // by time, or in the order of the input without any peers but all rows
                case.orders.truncate(1);
                case.calls[2].1 = offset;
                let has_order = rng.random_bool(0.7);
                if !has_order {
                    case.orders[0].clear();
                }
                let tas = TestAllocatorState::new();
                let allocator = tas.allocator();
                let spec = case.spec(keys.len() as u32, &allocator);
                assert!(spec.is_stream());
                let (rows, failure) = stream(&case, &spec, longest, &mut rng, &allocator).unwrap();
                assert_eq!((rows.len(), failure), (len, None));
                let kept = case.relation.types.len();
                for (at, (row, expected)) in rows.iter().zip(case.expected()).enumerate() {
                    assert_eq!(row[..kept], case.relation.rows[at], "row {at}");
                    assert_eq!(row[kept..], expected, "row {at} of {len}, lag {offset}");
                }
                drop((spec, allocator));
                assert_eq!(tas.rss_mem_used(), 0);
            }
        }
    }
}

/// The values of a partition are added one after another, wherever a batch of up to a task
/// ends.
#[test]
fn a_stream_rounds_as_one_pass() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let double = |value: f64| Some(value.to_le_bytes().to_vec());
    for distinct in [1, 7] {
        let row = |_| {
            let value = rng.random::<f64>() * 10f64.powi(rng.random_range(-3..3));
            vec![long(rng.random_range(0..distinct)), double(value)]
        };
        let rows: Vec<Row> = (0..6000).map(row).collect();
        let types = vec![SqlType::LONG, SqlType::DOUBLE];
        let relation = Relation::new(types, rows, 1, &mut rng);
        let call = |family| CallOver {
            family,
            args: &[1],
            result: SqlType::DOUBLE,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        };
        let calls = [call(Family::Sum), call(Family::VarPop)];
        let kept = [(0, SqlType::LONG), (1, SqlType::DOUBLE)];
        let columns = kept.map(|(column, ty)| Kept { column, ty, is_output: true });
        let order = Order {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let spec = WindowSpec::new(&kept[..1], &columns, &[order], &calls, None, &allocator);
        let spec = Arc::new_in(spec.unwrap(), allocator.clone());
        let case = Case {
            relation,
            hidden: vec![],
            drops_keys: false,
            keys: vec![],
            orders: vec![],
            value: 1,
            default: None,
            calls: vec![],
            frame: Frame::RUNNING,
        };
        let (rows, _) = stream(&case, &spec, TASK, &mut rng, &allocator).unwrap();
        assert_eq!(rows.len(), 6000);
        let mut states = vec![(0.0f64, 0.0f64, 0.0f64, 0.0f64); distinct as usize];
        for (at, row) in rows.iter().enumerate() {
            let number = |cell: &Cell| <[u8; 8]>::try_from(&cell.as_ref().unwrap()[..]).unwrap();
            let state = &mut states[i64::from_le_bytes(number(&row[0])) as usize];
            let (sum, count, mean, squares) = *state;
            let value = f64::from_le_bytes(number(&row[1]));
            let count = count + 1.0;
            let next = mean + (value - mean) / count;
            *state = (
                sum + value,
                count,
                next,
                squares + (value - next) * (value - mean),
            );
            assert_eq!(
                row[2..],
                [double(state.0), double(state.3 / count)],
                "row {at}"
            );
        }
    }
}

/// The keys of the ORDER BY that make rows peers: near ones of a floating point type unless
/// peers are exact, or else equal bytes.
#[test]
fn a_stream_tells_the_peers_of_every_type() {
    use SqlType as T;
    let mut rng = StdRng::seed_from_u64(test_seed());
    let int = |value: i32| Some(value.to_le_bytes().to_vec());
    let double = |value: f64| Some(value.to_le_bytes().to_vec());
    let float = |value: f32| Some(value.to_le_bytes().to_vec());
    let (nan, infinity, near) = (f64::NAN, f64::INFINITY, 1.0 + 5e-11);
    let (nans, infinities) = (f32::NAN, f32::INFINITY);
    let keys: [(SqlType, Vec<Cell>); 5] = [
        (
            T::DOUBLE,
            [nan, infinity, -infinity, 0.0, -0.0, 1.0, near, near + 2e-10]
                .map(double)
                .to_vec(),
        ),
        (
            T::FLOAT,
            [nans, infinities, 0.0, -0.0, 1e-10, 3e-10, 2.0]
                .map(float)
                .to_vec(),
        ),
        (
            T::INT,
            [i32::MIN, i32::MIN + 1, 0, 1, i32::MAX].map(int).to_vec(),
        ),
        (T::LONG, [i64::MIN, -1, 0, 1 << 40].map(long).to_vec()),
        (
            T::UUID,
            (0..3)
                .map(|value| self::value(T::UUID, value, true))
                .collect(),
        ),
    ];
    let float_number = |ty: SqlType, cell: &Cell| {
        let bytes = &cell.as_ref().unwrap()[..];
        match ty.tag() {
            tag::DOUBLE => f64::from_le_bytes(bytes.try_into().unwrap()),
            _ => f32::from_le_bytes(bytes.try_into().unwrap()) as f64,
        }
    };
    let is_near = |ty: SqlType, a: &Cell, b: &Cell| {
        let (a, b) = (float_number(ty, a), float_number(ty, b));
        !a.is_finite() && !b.is_finite() || (a - b).abs() <= 1e-10
    };
    let is_exact_float = |ty: SqlType, a: &Cell, b: &Cell| {
        let (a, b) = (float_number(ty, a), float_number(ty, b));
        (!a.is_finite() && !b.is_finite()) || a == b
    };
    for (ty, values) in keys {
        for (distinct, has_exact_peers) in [(1, false), (1, true), (5, false), (5, true)] {
            let row = |_| {
                let key = values[rng.random_range(0..values.len())].clone();
                vec![long(rng.random_range(0..distinct)), key]
            };
            let rows: Vec<Row> = (0..2000).map(row).collect();
            let relation = Relation::new(vec![T::LONG, ty], rows, 1, &mut rng);
            let call = |family| CallOver {
                family,
                args: &[],
                result: T::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            };
            let calls = [call(Family::Rank), call(Family::DenseRank)];
            let kept = [(0, T::LONG), (1, ty)];
            let columns = kept.map(|(column, ty)| Kept { column, ty, is_output: true });
            let key = KeyDesc { column: 1, ty: ty.code(), ..KeyDesc::default() };
            let order = Order { keys: &[key], delivered_keys: 1, has_exact_peers };
            let tas = TestAllocatorState::new();
            let allocator = tas.allocator();
            let partition_by = &kept[..(distinct > 1) as usize];
            let spec = WindowSpec::new(partition_by, &columns, &[order], &calls, None, &allocator);
            let spec = Arc::new_in(spec.unwrap(), allocator.clone());
            let case = Case {
                relation,
                hidden: vec![],
                drops_keys: false,
                keys: vec![],
                orders: vec![],
                value: 1,
                default: None,
                calls: vec![],
                frame: Frame::RUNNING,
            };
            let (rows, _) = stream(&case, &spec, 300, &mut rng, &allocator).unwrap();
            // by partition: its last key, its rows and the ranks of the last one
            let mut last: HashMap<Cell, (Cell, i64, i64, i64)> = HashMap::new();
            for (at, row) in rows.iter().enumerate() {
                let key = &row[1];
                let first = || (key.clone(), 0, 1, 1);
                let (before, count, rank, dense) = last.entry(row[0].clone()).or_insert_with(first);
                *count += 1;
                let is_peer = match ty {
                    T::DOUBLE | T::FLOAT if !has_exact_peers => is_near(ty, before, key),
                    T::DOUBLE | T::FLOAT => is_exact_float(ty, before, key),
                    _ => before == key,
                };
                if !is_peer {
                    (*rank, *dense) = (*count, *dense + 1);
                }
                *before = key.clone();
                let expected = [long(*rank), long(*dense)];
                assert_eq!(
                    row[2..],
                    expected,
                    "{ty:?} {distinct} {has_exact_peers} {at}"
                );
            }
            assert_eq!(rows.len(), 2000);
        }
    }
}

/// A sum of -0.0 keeps its sign until the first row of its partition leaves the frame.
#[test]
fn a_stream_starts_a_frame_with_the_first_value() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let zero = |value: f64| Some(value.to_le_bytes().to_vec());
    for is_partitioned in [true, false] {
        let rows: Vec<Row> = (0..500)
            .map(|row| vec![long(row % 7), zero(-0.0)])
            .collect();
        let types = vec![SqlType::LONG, SqlType::DOUBLE];
        let relation = Relation::new(types, rows, 1, &mut rng);
        let call = CallOver {
            family: Family::Sum,
            args: &[1],
            result: SqlType::DOUBLE,
            frame: Frame::from_legacy(false, -2, 0, false).unwrap(),
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        };
        let kept = [(0, SqlType::LONG), (1, SqlType::DOUBLE)];
        let columns = kept.map(|(column, ty)| Kept { column, ty, is_output: true });
        let order = Order {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let keys = &kept[..is_partitioned as usize];
        let spec = WindowSpec::new(keys, &columns, &[order], &[call], None, &allocator);
        let spec = Arc::new_in(spec.unwrap(), allocator.clone());
        let case = Case {
            relation,
            hidden: vec![],
            drops_keys: false,
            keys: vec![],
            orders: vec![],
            value: 1,
            default: None,
            calls: vec![],
            frame: Frame::RUNNING,
        };
        let (rows, _) = stream(&case, &spec, 64, &mut rng, &allocator).unwrap();
        for (at, row) in rows.iter().enumerate() {
            let is_first = is_partitioned && at / 7 < 3;
            assert_eq!(row[2], zero(if is_first { -0.0 } else { 0.0 }), "row {at}");
        }
    }
}

/// The cell of row 170 in `column` fails first, at position 77. Another one does after it:
/// that of the key in a later row, or for the key that of the value in the same row.
fn fail_twice(case: &mut Case, column: usize) {
    case.relation.rows[170][column] = failed(77);
    let after = if column == 0 {
        (170, 2)
    } else {
        (170 + column, 0)
    };
    case.relation.rows[after.0][after.1] = failed(78);
}

#[test]
fn a_stream_ends_before_the_first_cell_that_failed() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    for column in [0, 1, 2] {
        for longest in [1, 300] {
            let mut case = case(&[SqlType::VARCHAR], 300, 10, 0, &mut rng);
            case.orders.truncate(1);
            case.calls[2].1 = 60;
            fail_twice(&mut case, column);
            case.relation.rows[290][2] = failed(79);
            let spec = case.spec(1, &allocator);
            let (rows, failure) = stream(&case, &spec, longest, &mut rng, &allocator).unwrap();
            assert_eq!((rows.len(), failure), (170, Some(77)));
        }
    }
}

/// The same relation with calls whose results each take one value of a partition, or a default. A
/// third of the values fails, or none, as in a batch whose columns stay where they are.
fn of_taken_values(mut case: Case, frame: Frame, fails: bool, rng: &mut StdRng) -> Case {
    let time = case.keys.len() as u32;
    case.orders = vec![vec![(time, false)], vec![(time + 2, true), (time, false)]];
    case.calls = vec![
        (Family::FirstValue, 0),
        (Family::FirstValue, 1),
        (Family::NthValue, 3),
        (Family::Lead, 2),
    ];
    if frame == Frame::WHOLE {
        case.calls.push((Family::LastValue, 0));
    }
    if !fails {
        // it reads each value, as it runs over a stream
        case.calls.push((Family::Lag, 3));
    }
    case.frame = frame;
    let default = time + 3;
    case.default = Some(default);
    for row in case.relation.rows.iter_mut() {
        if rng.random_range(0..10) == 0 {
            row[default as usize] = failed(rng.random_range(100..200));
        }
        if fails && rng.random_range(0..3) == 0 {
            row[case.value as usize] = failed(rng.random_range(1..100));
        }
    }
    case
}

/// A value or a default that failed only fails the results that take it.
#[test]
fn a_value_that_failed_fails_the_results_of_it() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for keys in [&[][..], &[SqlType::INT], &[SqlType::VARCHAR]] {
        for frame in [Frame::RUNNING, Frame::WHOLE] {
            for (len, distinct) in [(1, 1), (900, 40), (9000, 3000), (30_000, 3)] {
                for fails in [true, false] {
                    let case = case(keys, len, distinct, 0, &mut rng);
                    let case = of_taken_values(case, frame, fails, &mut rng);
                    for threads in [1, 3] {
                        check(&case, threads, 0, &mut rng);
                    }
                }
            }
        }
    }
}

#[test]
fn a_stream_ends_before_the_first_result_that_failed() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    for (keys, distinct) in [(&[][..], 1), (&[SqlType::INT], 30), (&[SqlType::INT], 600)] {
        for longest in [1, 300] {
            for call in [
                (Family::FirstValue, 0),
                (Family::FirstValue, 1),
                (Family::NthValue, 3),
                (Family::Lag, 1),
                (Family::Lag, 4),
                (Family::Lag, 40),
            ] {
                let case = case(keys, 1500, distinct, 0, &mut rng);
                let fails = call.0 != Family::Lag;
                let mut case = of_taken_values(case, Frame::RUNNING, fails, &mut rng);
                case.orders.truncate(1);
                case.calls = vec![call];
                let results = case.expected();
                let last = results.iter().position(|result| is_failed(&result[0]));
                let spec = case.spec(keys.len() as u32, &allocator);
                let (rows, failure) = stream(&case, &spec, longest, &mut rng, &allocator).unwrap();
                assert_eq!(rows.len(), last.unwrap_or(1500), "{call:?}");
                let position = |cell: &Cell| {
                    i32::from_le_bytes(cell.as_ref().unwrap()[3..7].try_into().unwrap())
                };
                assert_eq!(failure, last.map(|row| position(&results[row][0])));
                for (row, expected) in rows.iter().zip(&results) {
                    assert_eq!(row[case.relation.types.len()..], expected[..]);
                }
            }
        }
    }
}

/// The rows before the first one whose texts pass the limit together go out, whichever drivers read
/// the texts of later rows by then.
#[test]
fn a_stream_ends_before_the_first_text_beyond_the_limit() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    for ty in [SqlType::STRING, SqlType::VARCHAR] {
        let row = |at| vec![long(at), value(ty, rng.random_range(0..40), false)];
        let rows: Vec<Row> = (0..1_500).map(row).collect();
        let size = |row: &Row| row[1].as_ref().map_or(0, |text| text.len() as i64);
        let add = |sum: &mut i64, row| {
            *sum += size(row);
            Some(*sum)
        };
        let sums: Vec<i64> = rows.iter().scan(0, add).collect();
        let types = vec![SqlType::TIMESTAMP_MICRO, ty];
        let mut case = Case {
            relation: Relation::new(types, rows, 1, &mut rng),
            hidden: vec![],
            drops_keys: false,
            keys: vec![],
            orders: vec![vec![(0, false)]],
            value: 1,
            default: None,
            calls: vec![],
            frame: Frame::RUNNING,
        };
        for max in [0, sums[700], sums[1_499] - 1, sums[1_499]] {
            case.calls = vec![(Family::TextLimit, max)];
            let spec = case.spec(0, &allocator);
            assert!(spec.is_stream());
            let count = sums.partition_point(|&sum| sum <= max);
            for longest in [1, 300] {
                let (rows, failure) = stream(&case, &spec, longest, &mut rng, &allocator).unwrap();
                assert_eq!((rows.len(), failure), (count, (count < 1_500).then_some(0)));
                for (at, row) in rows.iter().enumerate() {
                    assert_eq!(row[..2], case.relation.rows[at]);
                    assert_eq!(row[2..], [long(sums[at])]);
                }
            }
        }
    }
}

/// Finding #9 and #17(7): multiple `TextLimit` calls in one stream report the leftmost failing
/// position when failing on the same row, the earlier row's call when failing on different rows,
/// and saturate rather than overflowing `i64`.
#[test]
fn text_limit_saturates_and_reports_leftmost_column() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let make_row = |at: i64, a: &str, b: &str| {
        vec![
            long(at),
            Some(a.as_bytes().to_vec()),
            Some(b.as_bytes().to_vec()),
        ]
    };
    let rows = vec![
        make_row(0, "aa", "bb"),
        make_row(1, "aa", "bbbbbb"),
        make_row(2, "aaaaaa", "bbbb"),
    ];
    let relation = Relation::new(
        vec![SqlType::TIMESTAMP_MICRO, SqlType::VARCHAR, SqlType::VARCHAR],
        rows,
        1,
        &mut rng,
    );
    let kept = [
        Kept {
            column: 0,
            ty: SqlType::TIMESTAMP_MICRO,
            is_output: true,
        },
        Kept { column: 1, ty: SqlType::VARCHAR, is_output: true },
        Kept { column: 2, ty: SqlType::VARCHAR, is_output: true },
    ];
    let order = [Order {
        keys: &[],
        delivered_keys: 0,
        has_exact_peers: false,
    }];
    let batch = relation.batch(&relation.rows, &mut rng);
    let input = WindowInput {
        columns: &batch.descs,
        rows: relation.rows.len(),
        first_token: 0,
        lasting: &[],
        owners: &[],
    };
    let mut out = RowBatch::new(&allocator);

    // Case 1: col 2 overflows at row 1 (2+6=8 > 5, pos=22) before col 1 overflows at row 2 (2+2+6=10 > 5, pos=11).
    let params_5 = [5i64];
    let spec_diff = WindowSpec::new(
        &[],
        &kept,
        &order,
        &[
            CallOver {
                family: Family::TextLimit,
                args: &[1],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &params_5,
                position: 11,
                order: 0,
            },
            CallOver {
                family: Family::TextLimit,
                args: &[2],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &params_5,
                position: 22,
                order: 0,
            },
        ],
        None,
        &allocator,
    )
    .unwrap();
    let spec_diff = Arc::try_new_in(spec_diff, allocator.clone()).unwrap();
    let ws = WindowStream::new(spec_diff, 1, 0, &allocator).unwrap();
    // SAFETY: single driver owns lane 0.
    unsafe { ws.begin(0, 0) }.unwrap();
    // SAFETY: `batch` lives for the calls.
    assert_eq!(
        unsafe { ws.push(0, &input, &mut out) }.unwrap(),
        Progress::HasOutput
    );
    assert_eq!(out.rows(), 1);
    assert_eq!(unsafe { ws.next(0, &mut out) }.unwrap(), Progress::Failed);
    assert_eq!(out.failure().expect("expected failure").position, 22);

    // Case 2: BOTH col 1 (pos=11, max=3) and col 2 (pos=22, max=7) overflow on row 1 -> leftmost (11) wins.
    let params_3 = [3i64];
    let params_7 = [7i64];
    let spec_same = WindowSpec::new(
        &[],
        &kept,
        &order,
        &[
            CallOver {
                family: Family::TextLimit,
                args: &[1],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &params_3,
                position: 11,
                order: 0,
            },
            CallOver {
                family: Family::TextLimit,
                args: &[2],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &params_7,
                position: 22,
                order: 0,
            },
        ],
        None,
        &allocator,
    )
    .unwrap();
    let spec_same = Arc::try_new_in(spec_same, allocator.clone()).unwrap();
    let ws = WindowStream::new(spec_same, 1, 0, &allocator).unwrap();
    // SAFETY: single driver owns lane 0.
    unsafe { ws.begin(0, 0) }.unwrap();
    // SAFETY: `batch` lives for the calls.
    assert_eq!(
        unsafe { ws.push(0, &input, &mut out) }.unwrap(),
        Progress::HasOutput
    );
    assert_eq!(out.rows(), 1);
    assert_eq!(unsafe { ws.next(0, &mut out) }.unwrap(), Progress::Failed);
    assert_eq!(out.failure().expect("expected failure").position, 11);

    // Case 3: `max_bytes = i64::MAX` saturates cleanly without wrapping negative.
    let params_max = [i64::MAX];
    let spec_max = WindowSpec::new(
        &[],
        &kept,
        &order,
        &[CallOver {
            family: Family::TextLimit,
            args: &[1],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &params_max,
            position: 11,
            order: 0,
        }],
        None,
        &allocator,
    )
    .unwrap();
    let spec_max = Arc::try_new_in(spec_max, allocator.clone()).unwrap();
    let ws = WindowStream::new(spec_max, 1, 0, &allocator).unwrap();
    // SAFETY: single driver owns lane 0.
    unsafe { ws.begin(0, 0) }.unwrap();
    // SAFETY: `batch` lives for the call.
    assert_eq!(
        unsafe { ws.push(0, &input, &mut out) }.unwrap(),
        Progress::NeedsInput
    );
    assert_eq!(out.rows(), 3);
}

#[test]
fn windows_that_are_no_stream() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut case = case(&[SqlType::LONG], 10, 3, 0, &mut rng);
    let is_stream = |case: &Case| {
        let spec = case.spec(1, &allocator);
        let stream = WindowStream::new(Arc::clone(&spec), 1, 0, &allocator);
        assert_eq!(stream.is_ok(), spec.is_stream());
        spec.is_stream()
    };
    // several orders, one that the input does not have, a function of all rows
    assert!(!is_stream(&case));
    case.orders = vec![vec![(2, true)]];
    assert!(!is_stream(&case));
    case.orders = vec![vec![(1, false)]];
    assert!(is_stream(&case));
    case.calls.push((Family::Ntile, 3));
    assert!(!is_stream(&case));
}

#[test]
fn a_stream_that_runs_out_of_memory_leaves_nothing() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let mut case = case(&[SqlType::VARCHAR], 1500, 30, 0, &mut rng);
    case.orders.truncate(1);
    case.calls[2].1 = 40;
    let run = |together, allocator: &QdbAllocator| {
        let plan = TestAllocatorState::new();
        let spec = case.spec(1, &plan.allocator());
        let mut rng = StdRng::seed_from_u64(1);
        stream_together(&case, &spec, 50, together, &mut rng, allocator)
    };
    // one lane alone, and one that others follow, with the drivers in turns and side by side
    for together in [
        (3, false, usize::MAX),
        (3, false, 0),
        (4, true, usize::MAX),
        (4, true, 0),
    ] {
        let all = run(together, &TestAllocatorState::new().allocator()).unwrap();
        assert!(!matches!(all.failure, Some(Err(_))) && all.rows.len() > 1000);
        breach_everywhere(|tas| {
            let Streamed { rows, failure } = run(together, &tas.allocator())?;
            assert!(rows[..] == all.rows[..rows.len()], "{together:?}");
            failure.transpose().map(|_| ())
        });
    }
}

#[test]
fn a_cell_that_a_call_reads_ends_the_input() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    for (column, is_total) in (0..5).flat_map(|column| [(column, false), (column, true)]) {
        let mut case = case(&[SqlType::LONG], 300, 10, 0, &mut rng);
        if is_total {
            case = of_totals(case);
        }
        // a total reads no ORDER BY
        let is_read = if is_total {
            column == 0 || column == 2
        } else {
            column < 4
        };
        case.relation.types[3] = SqlType::LONG;
        for row in case.relation.rows.iter_mut() {
            row[3] = long(1);
            row[4] = long(1);
        }
        if is_read {
            fail_twice(&mut case, column);
        } else {
            case.relation.rows[170][column] = failed(77);
        }
        let spec = case.spec(1, &allocator);
        let execution = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
        let mut driver = WindowDriver::new(spec, &allocator).unwrap();
        let batch = case.relation.batch(&case.relation.rows, &mut rng);
        let input = WindowInput {
            columns: &batch.descs,
            rows: 300,
            first_token: 0,
            lasting: &[],
            owners: &[],
        };
        // SAFETY: the batch describes its memory.
        let progress = unsafe { driver.push(&execution, &input) }.unwrap();
        if is_read {
            assert_eq!(progress, Progress::Failed, "{column}");
            assert_eq!(driver.failure().unwrap().position, 77);
            assert!(execution.finish(&mut driver).is_err());
        } else {
            assert_eq!(progress, Progress::NeedsInput);
        }
    }
}

#[test]
fn a_window_that_runs_out_of_memory_leaves_nothing() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let mut rows = case(&[SqlType::VARCHAR], 1500, 30, 0, &mut rng);
    rows.hidden.clear();
    let mut totals = of_totals(case(&[SqlType::VARCHAR], 1500, 800, 0, &mut rng));
    totals.hidden.clear();
    for case in [rows, totals] {
        breach_everywhere(|tas| {
            let allocator = tas.allocator();
            let plan = TestAllocatorState::new();
            let spec = case.spec(1, &plan.allocator());
            let execution = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator)?;
            let mut driver = WindowDriver::new(Arc::clone(&spec), &allocator)?;
            let batch = case
                .relation
                .batch(&case.relation.rows, &mut StdRng::seed_from_u64(1));
            let input = WindowInput {
                columns: &batch.descs,
                rows: 1500,
                first_token: 0,
                lasting: &[],
                owners: &[],
            };
            // SAFETY: the batch describes its memory.
            unsafe { driver.push(&execution, &input) }?;
            execution.finish(&mut driver)?;
            let rng = &mut StdRng::seed_from_u64(1);
            evaluate(&execution, &mut [driver], &case.relation.symbols(), rng)?;
            let mut reader = WindowReader::new(spec, &[2, 3, 4, 5, 6, 7], &allocator)?;
            let mut rows = 0;
            for part in 0..execution.parts()? {
                rows += read_part(&mut reader, &execution, part, &allocator)?.len();
            }
            assert_eq!(rows, 1500);
            Ok(())
        });
    }
}

#[test]
fn calls_out_of_turn_are_errors() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut case = case(&[SqlType::LONG], 10, 3, 0, &mut rng);
    case.hidden.clear();
    let spec = case.spec(1, &allocator);
    let execution = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
    let driver = || WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
    let mut drivers = [driver(), driver()];
    let mut reader = WindowReader::new(Arc::clone(&spec), &[0], &allocator).unwrap();
    let mut batch = RowBatch::new(&allocator);
    let symbols = case.relation.symbols();
    let input = WindowInput {
        columns: &[],
        rows: 0,
        first_token: 0,
        lasting: &[],
        owners: &[],
    };
    // SAFETY: the dictionaries live as long as the case, and no two calls overlap.
    unsafe {
        let out_of_turn = execution.run(&mut drivers[0], 0);
        assert!(out_of_turn.is_err(), "a call for a driver that did not end");
        execution.finish(&mut drivers[0]).unwrap();
        let out_of_turn = execution.run(&mut drivers[0], 0);
        assert!(out_of_turn.is_err(), "a call before the first round");
        let out_of_turn = execution.finish(&mut drivers[0]);
        assert!(out_of_turn.is_err(), "a driver that finishes twice");
        let out_of_turn = drivers[0].push(&execution, &input);
        assert!(out_of_turn.is_err(), "a batch after the end");
        assert!(reader.begin(&execution, 0).is_err() && execution.parts().is_err());
        let out_of_turn = reader.next(&execution, &mut batch);
        assert!(out_of_turn.is_err(), "rows before the last round");
        assert_eq!(execution.next_round(&symbols).unwrap(), 0);
        let out_of_turn = execution.finish(&mut drivers[1]);
        assert!(
            out_of_turn.is_err(),
            "a driver that ends after the first round"
        );
        let out_of_turn = execution.run(&mut drivers[0], 0);
        assert!(out_of_turn.is_err(), "a call after the last round");
        assert_eq!(execution.parts().unwrap(), 0);
        assert!(
            reader.begin(&execution, 0).is_err(),
            "a part that is not there"
        );
        let out_of_turn = reader.next(&execution, &mut batch);
        assert!(out_of_turn.is_err(), "rows of no part");
    }
    let execution = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
    let mut driver = driver();
    let batch = case.relation.batch(&case.relation.rows, &mut rng);
    let input = WindowInput {
        columns: &batch.descs,
        rows: BATCH_ROWS + 1,
        first_token: 0,
        lasting: &[],
        owners: &[],
    };
    // SAFETY: the batch describes its memory, here and below.
    assert!(unsafe { driver.push(&execution, &input) }.is_err());
    let input = WindowInput { rows: 10, ..input };
    assert_eq!(
        unsafe { driver.push(&execution, &input) }.unwrap(),
        Progress::NeedsInput
    );
    execution.finish(&mut driver).unwrap();
    assert!(unsafe { execution.next_round(&symbols) }.unwrap() > 0);
}

/// What the output has of a table is the table.
#[test]
fn columns_of_a_table_stay_where_they_are() {
    // the last batch has few rows
    const ROWS: usize = 9 * BATCH_ROWS / 4;
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let values: Vec<i64> = (0..ROWS as i64).collect();
    let keys: Vec<i32> = (0..ROWS as i32).map(|row| row % 7).collect();
    let mut rounds_of_columns = vec![];
    for (is_partitioned, is_lasting) in [(true, true), (false, true), (true, false), (false, false)]
    {
        let kept = [(0, SqlType::INT), (1, SqlType::LONG)];
        let call = CallOver {
            family: Family::Lag,
            args: &[1],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[1],
            position: 0,
            order: 0,
        };
        let order = Order {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let columns = kept.map(|(column, ty)| Kept { column, ty, is_output: true });
        let partition_by = &kept[..is_partitioned as usize];
        let spec = WindowSpec::new(partition_by, &columns, &[order], &[call], None, &allocator);
        let spec = Arc::new_in(spec.unwrap(), allocator.clone());
        let execution = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
        let mut driver = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let describe = |ty: SqlType, data: u64, width: usize| ColumnDesc {
            layout: layout::FIXED,
            ty: ty.code(),
            data,
            data_size: (ROWS * width) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let mut descs = [
            describe(SqlType::INT, keys.as_ptr() as u64, 4),
            describe(SqlType::LONG, values.as_ptr() as u64, 8),
        ];
        for first in (0..ROWS).step_by(BATCH_ROWS) {
            for desc in descs.iter_mut() {
                desc.identity_start = first as i32;
            }
            let input = WindowInput {
                columns: &descs,
                rows: BATCH_ROWS.min(ROWS - first),
                first_token: first as u64,
                lasting: &[is_lasting as u8; 2],
                owners: &[],
            };
            // SAFETY: the vectors have the rows.
            unsafe { driver.push(&execution, &input) }.unwrap();
        }
        execution.finish(&mut driver).unwrap();
        let rng = &mut StdRng::seed_from_u64(1);
        let rounds = evaluate(&execution, &mut [driver], &[0, 0], rng).unwrap();
        if !is_partitioned {
            rounds_of_columns.push(rounds.len());
        }
        let mut reader = WindowReader::new(spec, &[1, 0, 2], &allocator).unwrap();
        let mut batch = RowBatch::new(&allocator);
        let mut first = 0;
        for part in 0..execution.parts().unwrap() {
            reader.begin(&execution, part).unwrap();
            let mut progress = Progress::HasOutput;
            while progress == Progress::HasOutput {
                progress = reader.next(&execution, &mut batch).unwrap();
                for (column, source) in [(0, 1), (1, 0)] {
                    let desc = batch.columns()[column];
                    let is_in_place = desc.data == descs[source].data;
                    assert_eq!(is_in_place, is_lasting);
                }
                for (at, row) in read(batch.columns(), batch.rows()).iter().enumerate() {
                    let at = first + at;
                    let before = at.checked_sub(if is_partitioned { 7 } else { 1 });
                    let lag = before.map_or(null_of(SqlType::LONG), |at| long(values[at]));
                    let key = Some(keys[at].to_le_bytes().to_vec());
                    assert_eq!(row[..], [long(values[at]), key, lag], "row {at}");
                }
                first += batch.rows();
            }
        }
        assert_eq!(first, ROWS);
    }
    // the values of the table lie together, so no round copies them
    let [in_place, copied] = rounds_of_columns[..] else {
        panic!("{rounds_of_columns:?}");
    };
    assert_eq!(in_place + 1, copied);
}

/// Only the texts of batches that end are copied: those of a table stay where they are.
#[test]
fn texts_that_last_are_not_copied() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let types = vec![SqlType::VARCHAR, SqlType::STRING, SqlType::LONG];
    let row = |n: i64| {
        let text = match n % 3 {
            0 => None,
            1 => Some(b"short".to_vec()),
            _ => Some(format!("{n:>40}").into_bytes()),
        };
        vec![
            text.clone(),
            text.map(|text| utf16(str::from_utf8(&text).unwrap())),
            long(n),
        ]
    };
    let rows: Vec<Row> = (0..3000).map(row).collect();
    let relation = Relation::new(types.clone(), rows, 1, &mut rng);
    for is_lasting in [true, false] {
        let kept = [0, 1, 2].map(|column| Kept {
            column,
            ty: types[column as usize],
            is_output: true,
        });
        let call = CallOver {
            family: Family::RowNumber,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        };
        let order = Order {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let spec = WindowSpec::new(&[], &kept, &[order], &[call], None, &allocator);
        let spec = Arc::new_in(spec.unwrap(), allocator.clone());
        let execution = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
        let mut driver = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let batches = [0..2000, 2000..3000].map(|rows| {
            let batch = relation.batch(&relation.rows[rows.clone()], &mut rng);
            let input = WindowInput {
                columns: &batch.descs,
                rows: rows.len(),
                first_token: rows.start as u64,
                lasting: &[is_lasting as u8; 3],
                owners: &[],
            };
            // SAFETY: the batch describes its memory.
            unsafe { driver.push(&execution, &input) }.unwrap();
            batch
        });
        execution.finish(&mut driver).unwrap();
        evaluate(&execution, &mut [driver], &relation.symbols(), &mut rng).unwrap();
        // a view has the first bytes of a text only, so the short ones are copied, too
        let copied = if is_lasting {
            0
        } else {
            1000 * (5 + 10 + 40 + 80)
        };
        assert_eq!(execution.text_bytes().unwrap(), copied);
        batches.into_iter().for_each(|batch| batch.end());
    }
}

/// The total of a partition that fails does so in each of its rows, which takes a cell of 16 bytes
/// in one list.
#[test]
fn a_total_that_fails_takes_little_memory() {
    const ROWS: usize = 20_000;
    let decimal = SqlType::decimal(76, 0);
    let ones = vec![Decimal256(U256::ONE.signed(false).words()); ROWS];
    let largest = pow10(76).wrapping_sub(U256::ONE).signed(false);
    let large = vec![Decimal256(largest.words()); ROWS];
    let keys = vec![7; ROWS];
    for is_partitioned in [true, false] {
        let used = [&ones, &large].map(|values| {
            let tas = TestAllocatorState::new();
            let allocator = tas.allocator();
            let kept = [(0, SqlType::INT), (1, decimal)];
            let call = |family: Family, args: &'static [u32], result: SqlType| CallOver {
                family,
                args,
                result,
                frame: Frame::WHOLE,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            };
            // with the number of a row, the operator keeps the rows and not only their total
            let calls = [
                call(Family::Sum, &[1], decimal),
                call(Family::RowNumber, &[], SqlType::LONG),
            ];
            let order = Order {
                keys: &[],
                delivered_keys: 0,
                has_exact_peers: false,
            };
            let columns = kept.map(|(column, ty)| Kept { column, ty, is_output: false });
            let partition_by = &kept[..is_partitioned as usize];
            let spec = WindowSpec::new(partition_by, &columns, &[order], &calls, None, &allocator);
            let spec = Arc::new_in(spec.unwrap(), allocator.clone());
            let execution = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
            let mut driver = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
            for first in (0..ROWS).step_by(BATCH_ROWS) {
                let describe = |ty: SqlType, data: u64, width: usize| ColumnDesc {
                    layout: layout::FIXED,
                    ty: ty.code(),
                    data,
                    data_size: (ROWS * width) as u64,
                    identity_start: first as i32,
                    identity_step: 1,
                    ..ColumnDesc::default()
                };
                let input = WindowInput {
                    columns: &[
                        describe(SqlType::INT, keys.as_ptr() as u64, 4),
                        describe(decimal, values.as_ptr() as u64, 32),
                    ],
                    rows: BATCH_ROWS.min(ROWS - first),
                    first_token: first as u64,
                    lasting: &[],
                    owners: &[],
                };
                // SAFETY: the vectors have the rows.
                unsafe { driver.push(&execution, &input) }.unwrap();
            }
            execution.finish(&mut driver).unwrap();
            let rng = &mut StdRng::seed_from_u64(1);
            evaluate(&execution, &mut [driver], &[0, 0], rng).unwrap();
            let used = tas.rss_mem_used();
            let mut reader = WindowReader::new(spec, &[2, 3], &allocator).unwrap();
            let mut rows = vec![];
            for part in 0..execution.parts().unwrap() {
                rows.extend(read_part(&mut reader, &execution, part, &allocator).unwrap());
            }
            assert_eq!(rows.len(), ROWS);
            for (at, row) in rows.iter().enumerate() {
                assert_eq!(is_failed(&row[0]), std::ptr::eq(values, &large), "row {at}");
                assert_eq!(row[1], long(at as i64 + 1));
            }
            used
        });
        let [ones, large] = used;
        // the list doubles its room
        assert!(
            large <= ones + 32 * ROWS + 8 * 1024,
            "{large} bytes, not {ones}"
        );
    }
}

/// Batches of a few rows that follow each other leave as whole ones.
#[test]
fn small_batches_become_whole_ones() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    // with twice the room of the batches before, 20 rows at a time go to as many batches; a stretch
    // of rows apart from those before it gets the room of the last one
    let one_stretch: &[usize] = &[20, 20, 40, 80, 160, 320, 640, 1280, 2040, 400];
    let stretches: &[usize] = &[&[20, 20, 40, 80, 40][..], &[200; 24]].concat();
    for (keys, stretch, expected) in [
        (&[SqlType::VARCHAR][..], 5000, one_stretch),
        (&[SqlType::VARCHAR], 200, stretches),
        (&[], 5000, one_stretch),
        (&[], 200, stretches),
    ] {
        let mut case = case(keys, 5000, 10, 0, &mut rng);
        case.hidden.clear();
        let spec = case.spec(keys.len() as u32, &allocator);
        let execution = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
        let mut driver = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        for first in (0..5000).step_by(20) {
            let batch = case
                .relation
                .batch(&case.relation.rows[first..first + 20], &mut rng);
            let input = WindowInput {
                columns: &batch.descs,
                rows: 20,
                first_token: (first + first / stretch * 1000) as u64,
                lasting: &[],
                owners: &[],
            };
            // SAFETY: the batch describes its memory.
            unsafe { driver.push(&execution, &input) }.unwrap();
            batch.end();
        }
        execution.finish(&mut driver).unwrap();
        evaluate(
            &execution,
            &mut [driver],
            &case.relation.symbols(),
            &mut rng,
        )
        .unwrap();
        let mut reader = WindowReader::new(spec, &[0, 1, 2], &allocator).unwrap();
        let mut batch = RowBatch::new(&allocator);
        let mut sizes = vec![];
        for part in 0..execution.parts().unwrap() {
            reader.begin(&execution, part).unwrap();
            let mut progress = Progress::HasOutput;
            while progress == Progress::HasOutput {
                progress = reader.next(&execution, &mut batch).unwrap();
                sizes.push(batch.rows());
            }
        }
        assert_eq!(sizes, expected);
    }
}

#[test]
fn batches_that_overlap_are_an_error() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let case = case(&[SqlType::LONG], 10, 3, 0, &mut rng);
    let spec = case.spec(1, &allocator);
    let execution = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
    for first_token in [100, 109] {
        let mut driver = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let batch = case.relation.batch(&case.relation.rows, &mut rng);
        let input = WindowInput {
            columns: &batch.descs,
            rows: 10,
            first_token,
            lasting: &[],
            owners: &[],
        };
        // SAFETY: the batch describes its memory.
        unsafe { driver.push(&execution, &input) }.unwrap();
        execution.finish(&mut driver).unwrap();
        batch.end();
    }
    // SAFETY: the dictionaries live as long as the case.
    let error = unsafe { execution.next_round(&case.relation.symbols()) }.unwrap_err();
    assert_eq!(
        error.message(),
        "a batch with rows between those of another one"
    );
}

/// A window that reads from another one keeps pass-through texts, binaries and arrays in place
/// without reading overwritten output buffers, including filtered lasting columns (`index != 0`),
/// all-NULL array batches (`data_size == 0`), and columns that a call reads (whose output lives
/// in `RowBatch` and is marked not lasting).
#[test]
fn chained_windows_share_lasting_outputs_and_copy_batch_buffers() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let array_ty = SqlType::double_array(1);
    let types = [
        SqlType::LONG,    // 0: key / id
        SqlType::VARCHAR, // 1: pass-through VARCHAR
        SqlType::STRING,  // 2: pass-through STRING
        SqlType::BINARY,  // 3: pass-through BINARY
        array_ty,         // 4: pass-through ARRAY
        SqlType::STRING,  // 5: STRING read by first_value (kept.field.is_some())
    ];
    const ROWS: usize = 4_500;
    let mut col0 = Vec::with_capacity(ROWS);
    let mut col1 = Vec::with_capacity(ROWS);
    let mut col2 = Vec::with_capacity(ROWS);
    let mut col3 = Vec::with_capacity(ROWS);
    let mut col4_vals = Vec::with_capacity(ROWS);
    let mut col5 = Vec::with_capacity(ROWS);
    for n in 0..ROWS as i64 {
        let text = match n % 4 {
            0 => None,
            1 => Some(Vec::new()),
            2 => Some(format!("v{n}").into_bytes()),
            _ => Some(format!("{n:>48}").into_bytes()),
        };
        let s = text.as_ref().map(|t| utf16(str::from_utf8(t).unwrap()));
        let bin = text.as_ref().map(|t| t.iter().map(|b| b ^ 0x5A).collect());
        // make the middle third all-NULL arrays to exercise data_size == 0
        let arr_val = if (1_500..3_000).contains(&n) || n % 5 == 0 {
            None
        } else {
            Some(vec![n as f64, -(n as f64)])
        };
        col0.push(long(n));
        col1.push(text);
        col2.push(s);
        col3.push(bin);
        col4_vals.push(arr_val);
        col5.push(Some(utf16(&format!("k{:04}", n % 17))));
    }

    for (is_lasting, is_indexed) in [(false, false), (true, false), (true, true)] {
        let kept: Vec<Kept> = (0..types.len())
            .map(|c| Kept { column: c as u32, ty: types[c], is_output: true })
            .collect();
        let order1_keys = [KeyDesc {
            column: 5,
            ty: SqlType::STRING.code(),
            flags: 0,
            symbol_count: 0,
        }];
        let order1 = Order {
            keys: &order1_keys,
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let order2 = Order {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let calls1 = [
            CallOver {
                family: Family::RowNumber,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Count,
                args: &[5],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
        ];
        let spec1 = Arc::new_in(
            WindowSpec::new(&[], &kept, &[order1], &calls1, None, &allocator).unwrap(),
            allocator.clone(),
        );
        let exec1 = WindowExecution::new(Arc::clone(&spec1), 0, 0, &allocator).unwrap();
        let mut driver1 = WindowDriver::new(Arc::clone(&spec1), &allocator).unwrap();

        let mut held_columns: Vec<Vec<Column>> = Vec::new();
        let mut expected_rows: Vec<Row> = Vec::new();
        for start in (0..ROWS).step_by(1_500) {
            let end = start + 1_500;
            let cols = vec![
                Column::fixed(SqlType::LONG, &col0[start..end]),
                Column::varchar(&col1[start..end]),
                Column::strings(&col2[start..end]),
                Column::binary(&col3[start..end]),
                Column::arrays(&col4_vals[start..end], array_ty),
                Column::strings(&col5[start..end]),
            ];
            let mut descs: Vec<ColumnDesc> = cols.iter().map(Column::desc).collect();
            let arr_entries = read(&[descs[4]], 1_500);
            let mut index_buf = Vec::new();
            let first_token = expected_rows.len() as u64;
            let push_rows = if is_indexed {
                // simulate a filter keeping 2 of every 3 rows with a transient index buffer
                index_buf = (0..1_500u32).filter(|i| i % 3 != 0).collect();
                for desc in &mut descs {
                    desc.index = index_buf.as_ptr() as u64;
                }
                for &i in &index_buf {
                    let at = start + i as usize;
                    expected_rows.push(vec![
                        col0[at].clone(),
                        col1[at].clone(),
                        col2[at].clone(),
                        col3[at].clone(),
                        arr_entries[i as usize][0].clone(),
                        col5[at].clone(),
                    ]);
                }
                index_buf.len()
            } else {
                for (i, at) in (start..end).enumerate() {
                    expected_rows.push(vec![
                        col0[at].clone(),
                        col1[at].clone(),
                        col2[at].clone(),
                        col3[at].clone(),
                        arr_entries[i][0].clone(),
                        col5[at].clone(),
                    ]);
                }
                1_500
            };
            let lasting = [is_lasting as u8; 6];
            let input = WindowInput {
                columns: &descs,
                rows: push_rows,
                first_token,
                lasting: &lasting,
                owners: &[],
            };
            // SAFETY: descriptors and `index_buf` are live for this call.
            unsafe { driver1.push(&exec1, &input) }.unwrap();
            // drop `index_buf` immediately after push to catch any uncopied index pointer
            drop(index_buf);
            if is_lasting {
                held_columns.push(cols);
            } else {
                drop(cols);
            }
        }
        exec1.finish(&mut driver1).unwrap();
        evaluate(&exec1, &mut [driver1], &[0; 6], &mut rng).unwrap();
        let expected_step1_bytes: usize = if is_lasting {
            0
        } else {
            expected_rows
                .iter()
                .map(|r| {
                    r[1..=5]
                        .iter()
                        .map(|c| c.as_ref().map_or(0, Vec::len))
                        .sum::<usize>()
                })
                .sum()
        };
        assert_eq!(exec1.text_bytes().unwrap(), expected_step1_bytes);

        // Feed Window 1's output into Window 2 reusing a SINGLE RowBatch across all batches
        // (if Window 1 marked a RowBatch-owned column as lasting, Window 2 would read freed or
        // overwritten memory from the reused RowBatch).
        let kept2 = [
            Kept { column: 0, ty: SqlType::LONG, is_output: true },
            Kept { column: 1, ty: SqlType::VARCHAR, is_output: true },
            Kept { column: 2, ty: SqlType::STRING, is_output: true },
            Kept { column: 3, ty: SqlType::BINARY, is_output: true },
            Kept { column: 4, ty: array_ty, is_output: true },
            Kept { column: 5, ty: SqlType::STRING, is_output: true },
            Kept { column: 6, ty: SqlType::LONG, is_output: true },
            Kept { column: 7, ty: SqlType::LONG, is_output: true },
        ];
        let calls2 = [CallOver {
            family: Family::RowNumber,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        }];
        let spec2 = Arc::new_in(
            WindowSpec::new(&[], &kept2, &[order2], &calls2, None, &allocator).unwrap(),
            allocator.clone(),
        );
        let exec2 = WindowExecution::new(Arc::clone(&spec2), 0, 0, &allocator).unwrap();
        let mut driver2 = WindowDriver::new(Arc::clone(&spec2), &allocator).unwrap();
        let mut reader1 =
            WindowReader::new(Arc::clone(&spec1), &[0, 1, 2, 3, 4, 5, 6, 7], &allocator).unwrap();
        let mut shared_batch = RowBatch::new(&allocator);
        let mut token = 0u64;
        let mut window2_lasting = [0u8; 8];
        for part in 0..exec1.parts().unwrap() {
            reader1.begin(&exec1, part).unwrap();
            loop {
                let progress = reader1.next(&exec1, &mut shared_batch).unwrap();
                // Columns 0..=4 are pure pass-through (lasting = 1);
                // Column 5 was read by ORDER BY + count (field.is_some(), STRING -> Values::Copied -> lasting = 0);
                // Columns 6..=7 are window results (lasting = 0).
                assert_eq!(reader1.lasting(), &[1, 1, 1, 1, 1, 0, 0, 0]);
                // Window 1 owns both data and copied row-index mapping for lasting columns, so
                // Window 2 receives bit 0 | bit 1 (= 3) and skips re-copying `desc.index`.
                for (dst, &flag) in window2_lasting.iter_mut().zip(reader1.lasting()) {
                    *dst = if flag != 0 { 3 } else { 0 };
                }
                let input2 = WindowInput {
                    columns: shared_batch.columns(),
                    rows: shared_batch.rows(),
                    first_token: token,
                    lasting: &window2_lasting,
                    owners: &[],
                };
                token += shared_batch.rows() as u64;
                // SAFETY: `shared_batch` is live for this push; lasting columns live in `exec1`.
                unsafe { driver2.push(&exec2, &input2) }.unwrap();
                if progress == Progress::NeedsInput {
                    break;
                }
            }
        }
        // Clear `shared_batch` before evaluating Window 2 to prove Window 2 holds no pointer to it.
        shared_batch.clear();
        drop(shared_batch);
        exec2.finish(&mut driver2).unwrap();
        evaluate(&exec2, &mut [driver2], &[0; 8], &mut rng).unwrap();

        // Window 2 copied ONLY column 5 (non-lasting STRING), and copied 0 bytes for pass-through
        // columns 1..=4 (VARCHAR, STRING, BINARY, ARRAY).
        let col5_bytes: usize = expected_rows
            .iter()
            .map(|r| r[5].as_ref().unwrap().len())
            .sum();
        assert_eq!(exec2.text_bytes().unwrap(), col5_bytes);

        let mut reader2 =
            WindowReader::new(Arc::clone(&spec2), &[0, 1, 2, 3, 4, 5, 6, 7, 8], &allocator)
                .unwrap();
        let mut actual = Vec::new();
        for part in 0..exec2.parts().unwrap() {
            actual.extend(read_part(&mut reader2, &exec2, part, &allocator).unwrap());
        }
        assert_eq!(actual.len(), expected_rows.len());
        for (i, (got, want)) in actual.iter().zip(expected_rows.iter()).enumerate() {
            assert_eq!(
                &got[..6],
                &want[..],
                "row {i} (lasting={is_lasting}, indexed={is_indexed})"
            );
            assert_eq!(got[8], long(i as i64 + 1));
        }
        drop((reader2, exec2, reader1, exec1));
        drop(held_columns);
    }
}

/// Interleaved columns with distinct transient index buffers deduplicate through the 4-entry cache,
/// and columns whose mapping is already lasting (bit 1) keep their index pointer unchanged.
#[test]
fn indexed_pass_through_deduplicates_interleaved_indexes_and_reuses_lasting_mappings() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = 12usize;
    let data: Vec<i64> = (0..24).collect();
    let idx_a: Vec<u32> = (0..rows as u32).map(|i| i * 2).collect();
    let idx_b: Vec<u32> = (0..rows as u32).map(|i| i * 2 + 1).collect();
    let base = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::LONG.code(),
        data: data.as_ptr() as u64,
        data_size: (data.len() * size_of::<i64>()) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let descs = [
        ColumnDesc { index: idx_a.as_ptr() as u64, ..base },
        ColumnDesc { index: idx_b.as_ptr() as u64, ..base },
        ColumnDesc { index: idx_a.as_ptr() as u64, ..base },
        ColumnDesc { index: idx_b.as_ptr() as u64, ..base },
        ColumnDesc { index: idx_a.as_ptr() as u64, ..base },
    ];
    let kept: Vec<Kept> = (0..5)
        .map(|column| Kept { column, ty: SqlType::LONG, is_output: true })
        .collect();
    let calls = [CallOver {
        family: Family::RowNumber,
        args: &[],
        result: SqlType::LONG,
        frame: Frame::RUNNING,
        is_ignoring_nulls: false,
        params: &[],
        position: 0,
        order: 0,
    }];
    let order = Order {
        keys: &[],
        delivered_keys: 0,
        has_exact_peers: false,
    };
    let spec = Arc::new_in(
        WindowSpec::new(&[], &kept, &[order], &calls, None, &allocator).unwrap(),
        allocator.clone(),
    );
    let exec = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
    let mut driver = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
    // Columns 0..4 have transient mappings (1), column 4 has lasting mapping (3).
    let input = WindowInput {
        columns: &descs,
        rows,
        first_token: 0,
        lasting: &[1, 1, 1, 1, 3],
        owners: &[],
    };
    // SAFETY: `data`, `idx_a`, `idx_b` outlive the execution.
    unsafe { driver.push(&exec, &input) }.unwrap();
    exec.finish(&mut driver).unwrap();
    evaluate(&exec, &mut [driver], &[0; 5], &mut rng).unwrap();
    let mut reader = WindowReader::new(Arc::clone(&spec), &[0, 1, 2, 3, 4], &allocator).unwrap();
    let mut batch = RowBatch::new(&allocator);
    reader.begin(&exec, 0).unwrap();
    reader.next(&exec, &mut batch).unwrap();
    let out = batch.columns();
    // Columns 0 and 2 share one arena copy of idx_a; columns 1 and 3 share one copy of idx_b;
    // column 4 kept `idx_a.as_ptr()` in place without copying.
    assert_ne!(out[0].index, idx_a.as_ptr() as u64);
    assert_eq!(out[0].index, out[2].index);
    assert_ne!(out[1].index, idx_b.as_ptr() as u64);
    assert_eq!(out[1].index, out[3].index);
    assert_ne!(out[0].index, out[1].index);
    assert_eq!(out[4].index, idx_a.as_ptr() as u64);
    drop((batch, reader, exec, spec, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Runs a window spec across `drivers_count` drivers on chunked `descs_in` and returns all output rows.
#[allow(clippy::too_many_arguments)]
fn run_window_descs(
    keys: &[(u32, SqlType)],
    kept: &[Kept],
    orders: &[Order],
    calls: &[CallOver],
    time: Option<u32>,
    descs_in: &[ColumnDesc],
    syms: &[u64],
    total_rows: usize,
    drivers_count: usize,
    rng: &mut StdRng,
    allocator: &QdbAllocator,
) -> Vec<Row> {
    let spec = Arc::new_in(
        WindowSpec::new(keys, kept, orders, calls, time, allocator).unwrap(),
        allocator.clone(),
    );
    let exec = WindowExecution::new(Arc::clone(&spec), 0, 0, allocator).unwrap();
    let mut drivers: Vec<WindowDriver> = (0..drivers_count)
        .map(|_| WindowDriver::new(Arc::clone(&spec), allocator).unwrap())
        .collect();
    let chunk = 512usize;
    let descs_full: Vec<ColumnDesc> = descs_in
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let mut d = *c;
            d.symbols = syms[i];
            d
        })
        .collect();
    let lasting = vec![0u8; descs_in.len()];
    let mut m_idx = 0usize;
    let mut start = 0usize;
    while start < total_rows {
        let len = chunk.min(total_rows - start);
        let mut descs = descs_full.clone();
        for d in &mut descs {
            d.identity_start = start as i32;
        }
        let input = WindowInput {
            columns: &descs,
            rows: len,
            first_token: start as u64,
            lasting: &lasting,
            owners: &[],
        };
        let drv = &mut drivers[m_idx % drivers_count];
        // SAFETY: `descs` and underlying columns live through the execution.
        unsafe { drv.push(&exec, &input) }.unwrap();
        start += len;
        m_idx += 1;
    }
    for drv in &mut drivers {
        exec.finish(drv).unwrap();
    }
    let kept_syms: Vec<u64> = kept.iter().map(|k| syms[k.column as usize]).collect();
    evaluate(&exec, &mut drivers, &kept_syms, rng).unwrap();
    let mut outputs = Vec::with_capacity(kept.len() + calls.len());
    for (i, k) in kept.iter().enumerate() {
        if k.is_output {
            outputs.push(i as u32);
        }
    }
    for i in 0..calls.len() {
        outputs.push((kept.len() + i) as u32);
    }
    let parts = exec.parts().unwrap();
    let mut result = Vec::with_capacity(total_rows);
    let mut reader = WindowReader::new(Arc::clone(&spec), &outputs, allocator).unwrap();
    let mut batch = RowBatch::new(allocator);
    for part in 0..parts {
        reader.begin(&exec, part).unwrap();
        loop {
            let p = reader.next(&exec, &mut batch).unwrap();
            result.extend(read(batch.columns(), batch.rows()));
            if p != Progress::HasOutput {
                break;
            }
        }
    }
    result
}

/// Runs a window spec across `drivers_count` drivers on chunked `cols` and returns all output rows.
#[allow(clippy::too_many_arguments)]
fn run_window_spec(
    keys: &[(u32, SqlType)],
    kept: &[Kept],
    orders: &[Order],
    calls: &[CallOver],
    time: Option<u32>,
    cols: &[Column],
    syms: &[u64],
    total_rows: usize,
    drivers_count: usize,
    rng: &mut StdRng,
    allocator: &QdbAllocator,
) -> Vec<Row> {
    let descs: Vec<ColumnDesc> = cols.iter().map(|c| c.desc()).collect();
    run_window_descs(
        keys,
        kept,
        orders,
        calls,
        time,
        &descs,
        syms,
        total_rows,
        drivers_count,
        rng,
        allocator,
    )
}

#[test]
fn t213a_reverse_delivered_matches_full_sort_with_ties_nulls_and_partitions() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let dict = Dictionary::new(
        ["alpha", "beta", "delta", "gamma"]
            .into_iter()
            .map(utf16)
            .collect(),
        1,
    );

    // 70,000 rows so ties cross `TASK` (65,536) boundaries and exercise parallel tasks.
    const N: usize = 70_000;
    let mut p_vals = Vec::with_capacity(N);
    let mut k1_vals = Vec::with_capacity(N);
    let mut k2_vals = Vec::with_capacity(N);
    let mut d_vals = Vec::with_capacity(N);
    let mut id_vals = Vec::with_capacity(N);
    let mut sym_vals = Vec::with_capacity(N);
    let mut vc_vals = Vec::with_capacity(N);

    // Build monotonically ascending `(k1, k2)` with NULLs first, unique runs, medium ties, and a
    // 10,000-row tie plateau crossing the 65,536 TASK boundary.
    for i in 0..N {
        p_vals.push(long((i % 5) as i64));
        id_vals.push(long(i as i64));
        let k1 = if i < 200 {
            i64::MIN
        } else if i < 20_000 {
            i as i64
        } else if i < 60_000 {
            20_000 + ((i - 20_000) / 7) as i64
        } else if i < 69_000 {
            500_000
        } else {
            500_001 + (i - 69_000) as i64
        };
        let k2 = if i < 100 { i64::MIN } else { (i / 3) as i64 };
        k1_vals.push(long(k1));
        k2_vals.push(long(k2));

        // Ascending DOUBLE with NaN/+Inf/-Inf first, then -0.0, then +0.0, then finite values
        let d = if i < 50 {
            f64::NAN
        } else if i < 100 {
            f64::NEG_INFINITY
        } else if i < 150 {
            f64::INFINITY
        } else if i < 250 {
            -0.0
        } else if i < 350 {
            0.0
        } else {
            ((i - 350) / 5) as f64 * 0.25
        };
        d_vals.push(Some(d.to_le_bytes().to_vec()));

        // Ascending ranked SYMBOL: NULL (-2147483648), then 0 ("alpha"), 1 ("beta"), 2, 3
        let s = if i < 1000 {
            i32::MIN
        } else {
            ((i - 1000) * 4 / (N - 1000)).min(3) as i32
        };
        sym_vals.push(Some(s.to_le_bytes().to_vec()));

        let v = if i < 500 {
            None
        } else {
            Some(format!("v{:06}", i / 11).into_bytes())
        };
        vc_vals.push(v);
    }

    let cols = vec![
        Column::fixed(SqlType::LONG, &p_vals),
        Column::fixed(SqlType::LONG, &k1_vals),
        Column::fixed(SqlType::LONG, &k2_vals),
        Column::fixed(SqlType::DOUBLE, &d_vals),
        Column::fixed(SqlType::LONG, &id_vals),
        Column::fixed(SqlType::SYMBOL, &sym_vals),
        Column::varchar(&vc_vals),
    ];
    let syms = [0, 0, 0, 0, 0, dict.address(), 0];
    let kept = [
        Kept { column: 0, ty: SqlType::LONG, is_output: true },
        Kept { column: 1, ty: SqlType::LONG, is_output: true },
        Kept { column: 2, ty: SqlType::LONG, is_output: true },
        Kept { column: 3, ty: SqlType::DOUBLE, is_output: true },
        Kept { column: 4, ty: SqlType::LONG, is_output: true },
        Kept { column: 5, ty: SqlType::SYMBOL, is_output: true },
        Kept { column: 6, ty: SqlType::VARCHAR, is_output: true },
    ];
    let lag_one = [1i64];
    let calls = [
        CallOver {
            family: Family::RowNumber,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Rank,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::DenseRank,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Lag,
            args: &[4],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &lag_one,
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::FirstValue,
            args: &[4],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
    ];

    let key_k1_desc = [KeyDesc {
        column: 1,
        ty: SqlType::LONG.code(),
        flags: flags::DESC,
        symbol_count: 0,
    }];
    let key_k1_k2_desc = [
        KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: flags::DESC,
            symbol_count: 0,
        },
        KeyDesc {
            column: 2,
            ty: SqlType::LONG.code(),
            flags: flags::DESC,
            symbol_count: 0,
        },
    ];
    let key_d_desc = [KeyDesc {
        column: 3,
        ty: SqlType::DOUBLE.code(),
        flags: flags::DESC,
        symbol_count: 0,
    }];
    let key_sym_desc = [KeyDesc {
        column: 5,
        ty: SqlType::SYMBOL.code(),
        flags: flags::DESC | flags::IS_RANKED,
        symbol_count: 0,
    }];
    let key_vc_desc = [KeyDesc {
        column: 6,
        ty: SqlType::VARCHAR.code(),
        flags: flags::DESC,
        symbol_count: 0,
    }];

    type ReverseCase<'a> = (&'a [(u32, SqlType)], &'a [KeyDesc], usize);
    let cases: &[ReverseCase<'_>] = &[
        (&[], &key_k1_desc, 1),
        (&[], &key_k1_desc, 4),
        (&[(0, SqlType::LONG)], &key_k1_desc, 4),
        (&[], &key_k1_k2_desc, 4),
        (&[(0, SqlType::LONG)], &key_k1_k2_desc, 4),
        (&[], &key_d_desc, 4),
        (&[], &key_sym_desc, 4),
        (&[], &key_vc_desc, 4),
    ];

    for &(part_keys, order_keys, drivers_count) in cases {
        let rev_order = Order {
            keys: order_keys,
            delivered_keys: -(order_keys.len() as i32),
            has_exact_peers: false,
        };
        let full_order = Order {
            keys: order_keys,
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let actual = run_window_spec(
            part_keys,
            &kept,
            &[rev_order],
            &calls,
            None,
            &cols,
            &syms,
            N,
            drivers_count,
            &mut rng,
            &allocator,
        );
        let expected = run_window_spec(
            part_keys,
            &kept,
            &[full_order],
            &calls,
            None,
            &cols,
            &syms,
            N,
            drivers_count,
            &mut rng,
            &allocator,
        );
        assert_eq!(actual.len(), expected.len());
        for row in 0..actual.len() {
            assert_eq!(actual[row], expected[row], "t213a mismatch at row {row}");
        }
    }

    drop((cols, dict, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t213b_prefix_delivered_matches_full_sort_across_run_sizes_and_types() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let dict = Dictionary::new(
        ["zebra", "alpha", "middle", "omega"]
            .into_iter()
            .map(utf16)
            .collect(),
        1,
    );

    // 25,000 rows containing: unique prefix runs, small runs (<=16), medium runs (200), and a
    // giant run of 12,000 equal-prefix rows (> LARGE_RUN = 8,192) to exercise `LargeRunSort`.
    const N: usize = 25_000;
    let mut p_vals = Vec::with_capacity(N);
    let mut k1_vals = Vec::with_capacity(N);
    let mut k2_vals = Vec::with_capacity(N);
    let mut s_long = Vec::with_capacity(N);
    let mut s_dbl = Vec::with_capacity(N);
    let mut s_vc = Vec::with_capacity(N);
    let mut s_sym = Vec::with_capacity(N);
    let mut id_vals = Vec::with_capacity(N);

    for i in 0..N {
        p_vals.push(long((i % 3) as i64));
        id_vals.push(long(i as i64));
        let (k1, k2) = if i < 200 {
            (i64::MIN, i64::MIN) // NULL prefix run
        } else if i < 2_000 {
            (i as i64, 0) // unique prefix
        } else if i < 6_000 {
            (
                ((i - 2_000) / 5) as i64 + 10_000,
                (((i - 2_000) % 5) >= 2) as i64,
            ) // small ties (<=16), lexicographically ascending (k1, k2)
        } else if i < 12_000 {
            (((i - 6_000) / 200) as i64 + 50_000, 7) // medium ties (200)
        } else if i < 24_000 {
            (99_999, 1) // giant 12,000-row tie run (> LARGE_RUN)
        } else {
            (100_000 + i as i64, 2)
        };
        k1_vals.push(long(k1));
        k2_vals.push(long(k2));

        // Scrambled suffix columns with NULLs and ties
        let sl = if i % 13 == 0 {
            i64::MIN
        } else {
            ((i * 7919 + 17) % 101) as i64 - 50
        };
        s_long.push(long(sl));
        let sd = match i % 11 {
            0 => f64::NAN,
            1 => f64::INFINITY,
            2 => f64::NEG_INFINITY,
            3 => -0.0,
            4 => 0.0,
            _ => (((i * 1009) % 37) as f64) - 18.0,
        };
        s_dbl.push(Some(sd.to_le_bytes().to_vec()));
        s_vc.push(if i % 9 == 0 {
            None
        } else {
            Some(format!("t{:03}", (i * 31) % 29).into_bytes())
        });
        s_sym.push(Some(
            (if i % 8 == 0 {
                i32::MIN
            } else {
                ((i * 7) % 4) as i32
            })
            .to_le_bytes()
            .to_vec(),
        ));
    }

    let cols = vec![
        Column::fixed(SqlType::LONG, &p_vals),
        Column::fixed(SqlType::LONG, &k1_vals),
        Column::fixed(SqlType::LONG, &k2_vals),
        Column::fixed(SqlType::LONG, &s_long),
        Column::fixed(SqlType::DOUBLE, &s_dbl),
        Column::varchar(&s_vc),
        Column::fixed(SqlType::SYMBOL, &s_sym),
        Column::fixed(SqlType::LONG, &id_vals),
    ];
    let syms = [0, 0, 0, 0, 0, 0, dict.address(), 0];
    let kept = [
        Kept { column: 0, ty: SqlType::LONG, is_output: true },
        Kept { column: 1, ty: SqlType::LONG, is_output: true },
        Kept { column: 2, ty: SqlType::LONG, is_output: true },
        Kept { column: 3, ty: SqlType::LONG, is_output: true },
        Kept { column: 4, ty: SqlType::DOUBLE, is_output: true },
        Kept { column: 5, ty: SqlType::VARCHAR, is_output: true },
        Kept { column: 6, ty: SqlType::SYMBOL, is_output: true },
        Kept { column: 7, ty: SqlType::LONG, is_output: true },
    ];
    let calls = [
        CallOver {
            family: Family::RowNumber,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Rank,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::FirstValue,
            args: &[7],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
    ];

    let k1_asc_sl_asc = [
        KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
        KeyDesc {
            column: 3,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
    ];
    let k1_desc_sl_desc = [
        KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: flags::DESC,
            symbol_count: 0,
        },
        KeyDesc {
            column: 3,
            ty: SqlType::LONG.code(),
            flags: flags::DESC,
            symbol_count: 0,
        },
    ];
    let k1_asc_sd_desc = [
        KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
        KeyDesc {
            column: 4,
            ty: SqlType::DOUBLE.code(),
            flags: flags::DESC,
            symbol_count: 0,
        },
    ];
    let k1_asc_vc_asc = [
        KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
        KeyDesc {
            column: 5,
            ty: SqlType::VARCHAR.code(),
            flags: 0,
            symbol_count: 0,
        },
    ];
    let k1_asc_sym_asc = [
        KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
        KeyDesc {
            column: 6,
            ty: SqlType::SYMBOL.code(),
            flags: flags::IS_RANKED,
            symbol_count: 0,
        },
    ];
    let k1_k2_asc_sl_sd = [
        KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
        KeyDesc {
            column: 2,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
        KeyDesc {
            column: 3,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
        KeyDesc {
            column: 4,
            ty: SqlType::DOUBLE.code(),
            flags: 0,
            symbol_count: 0,
        },
    ];
    let k1_k2_desc_sl_asc = [
        KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: flags::DESC,
            symbol_count: 0,
        },
        KeyDesc {
            column: 2,
            ty: SqlType::LONG.code(),
            flags: flags::DESC,
            symbol_count: 0,
        },
        KeyDesc {
            column: 3,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
    ];

    // Also test the unique-prefix fast path (`id` is strictly unique ascending!).
    let id_asc_sl_asc = [
        KeyDesc {
            column: 7,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
        KeyDesc {
            column: 3,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
    ];
    let id_desc_sl_asc = [
        KeyDesc {
            column: 7,
            ty: SqlType::LONG.code(),
            flags: flags::DESC,
            symbol_count: 0,
        },
        KeyDesc {
            column: 3,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
    ];

    type PrefixCase<'a> = (&'a [(u32, SqlType)], &'a [KeyDesc], i32, usize);
    let cases: &[PrefixCase<'_>] = &[
        (&[], &k1_asc_sl_asc, 1, 1),
        (&[], &k1_asc_sl_asc, 1, 4),
        (&[], &k1_desc_sl_desc, -1, 4),
        (&[(0, SqlType::LONG)], &k1_asc_sl_asc, 1, 4),
        (&[(0, SqlType::LONG)], &k1_desc_sl_desc, -1, 4),
        (&[], &k1_asc_sd_desc, 1, 4),
        (&[], &k1_asc_vc_asc, 1, 4),
        (&[], &k1_asc_sym_asc, 1, 4),
        (&[], &k1_k2_asc_sl_sd, 2, 4),
        (&[], &k1_k2_desc_sl_asc, -2, 4),
        (&[], &id_asc_sl_asc, 1, 4),
        (&[], &id_desc_sl_asc, -1, 4),
    ];

    for &(part_keys, order_keys, delivered, drivers_count) in cases {
        let prefix_order = Order {
            keys: order_keys,
            delivered_keys: delivered,
            has_exact_peers: false,
        };
        let full_order = Order {
            keys: order_keys,
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let actual = run_window_spec(
            part_keys,
            &kept,
            &[prefix_order],
            &calls,
            None,
            &cols,
            &syms,
            N,
            drivers_count,
            &mut rng,
            &allocator,
        );
        let expected = run_window_spec(
            part_keys,
            &kept,
            &[full_order],
            &calls,
            None,
            &cols,
            &syms,
            N,
            drivers_count,
            &mut rng,
            &allocator,
        );
        assert_eq!(actual.len(), expected.len());
        for row in 0..actual.len() {
            assert_eq!(actual[row], expected[row], "t213b mismatch at row {row}");
        }
    }

    drop((cols, dict, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t213c_shared_sort_guards_tie_sensitive_calls_and_matches_unshared() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());

    let kept = [
        Kept { column: 0, ty: SqlType::LONG, is_output: true }, // partition k
        Kept { column: 1, ty: SqlType::LONG, is_output: true }, // v
        Kept { column: 2, ty: SqlType::LONG, is_output: true }, // id (reverses tie order!)
        Kept { column: 3, ty: SqlType::DOUBLE, is_output: true }, // d (float)
        Kept {
            column: 4,
            ty: SqlType::decimal(18, 2),
            is_output: true,
        }, // dec
        Kept {
            column: 5,
            ty: SqlType::TIMESTAMP_MICRO,
            is_output: true,
        }, // ts
    ];
    let k_v = [KeyDesc {
        column: 1,
        ty: SqlType::LONG.code(),
        flags: 0,
        symbol_count: 0,
    }];
    let k_v_id = [
        KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
        KeyDesc {
            column: 2,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
    ];
    let k_v_id_d = [
        KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
        KeyDesc {
            column: 2,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
        KeyDesc {
            column: 3,
            ty: SqlType::DOUBLE.code(),
            flags: 0,
            symbol_count: 0,
        },
    ];
    let k_d = [KeyDesc {
        column: 3,
        ty: SqlType::DOUBLE.code(),
        flags: 0,
        symbol_count: 0,
    }];
    let k_d_id = [
        KeyDesc {
            column: 3,
            ty: SqlType::DOUBLE.code(),
            flags: 0,
            symbol_count: 0,
        },
        KeyDesc {
            column: 2,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
    ];
    let orders_2 = [
        Order {
            keys: &k_v,
            delivered_keys: 0,
            has_exact_peers: false,
        },
        Order {
            keys: &k_v_id,
            delivered_keys: 0,
            has_exact_peers: false,
        },
    ];
    let rn_host = CallOver {
        family: Family::RowNumber,
        args: &[],
        result: SqlType::LONG,
        frame: Frame::RUNNING,
        is_ignoring_nulls: false,
        params: &[],
        position: 0,
        order: 1,
    };

    // 1) Verify EVERY tie-order-insensitive call shares `order 1` (`(v, id)`).
    let pct_param = [0.5f64.to_bits() as i64];
    let sharable: &[CallOver] = &[
        CallOver {
            family: Family::Rank,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::DenseRank,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::PercentRank,
            args: &[],
            result: SqlType::DOUBLE,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::CumeDist,
            args: &[],
            result: SqlType::DOUBLE,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Count,
            args: &[2],
            result: SqlType::LONG,
            frame: Frame::WHOLE,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Max,
            args: &[3],
            result: SqlType::DOUBLE,
            frame: Frame::WHOLE,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Min,
            args: &[2],
            result: SqlType::LONG,
            frame: Frame::WHOLE,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Sum,
            args: &[4],
            result: SqlType::decimal(38, 2),
            frame: Frame::WHOLE,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::PercentileCont,
            args: &[3],
            result: SqlType::DOUBLE,
            frame: Frame::WHOLE,
            is_ignoring_nulls: false,
            params: &pct_param,
            position: 0,
            order: 0,
        },
    ];
    for &call in sharable {
        let spec =
            WindowSpec::new(&[], &kept, &orders_2, &[call, rn_host], None, &allocator).unwrap();
        assert_eq!(
            spec.orders[0].shared_with,
            Some(1),
            "expected share for {:?}",
            call.family
        );
        assert_eq!(spec.orders[1].shared_with, None);
        assert_eq!(&spec.order_runs[..], &[1, 0]);
    }

    // 2) Verify EVERY tie-order-sensitive call MUST NOT share `order 1`.
    let one = [1i64];
    let four = [4i64];
    let ema_p = [0.5f64.to_bits() as i64, 0];
    let sdt_p = [0.5f64.to_bits() as i64];
    let sub_p = [10i64, i64::MAX, 0];
    let rows_frame = Frame::from_legacy(false, -3, 0, false).unwrap();
    let range_frame = Frame::from_legacy(true, -10, 0, false).unwrap();
    let excl_frame = Frame::from_legacy(false, i64::MIN, i64::MAX, true).unwrap();
    let unsharable: &[CallOver] = &[
        CallOver {
            family: Family::RowNumber,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Ntile,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::WHOLE,
            is_ignoring_nulls: false,
            params: &four,
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::FirstValue,
            args: &[2],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::LastValue,
            args: &[2],
            result: SqlType::LONG,
            frame: Frame::WHOLE,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::NthValue,
            args: &[2],
            result: SqlType::LONG,
            frame: Frame::WHOLE,
            is_ignoring_nulls: false,
            params: &one,
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Lag,
            args: &[2],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &one,
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Lead,
            args: &[2],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &one,
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Ema,
            args: &[3],
            result: SqlType::DOUBLE,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &ema_p,
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Vwema,
            args: &[3, 3],
            result: SqlType::DOUBLE,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &ema_p,
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Count,
            args: &[2],
            result: SqlType::LONG,
            frame: rows_frame,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Count,
            args: &[2],
            result: SqlType::LONG,
            frame: range_frame,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Count,
            args: &[2],
            result: SqlType::LONG,
            frame: excl_frame,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Sum,
            args: &[3],
            result: SqlType::DOUBLE,
            frame: Frame::WHOLE,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Min,
            args: &[3],
            result: SqlType::DOUBLE,
            frame: Frame::WHOLE,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Uniform,
            args: &[],
            result: SqlType::BOOLEAN,
            frame: Frame::WHOLE,
            is_ignoring_nulls: false,
            params: &sub_p,
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Sdt,
            args: &[5, 3],
            result: SqlType::BOOLEAN,
            frame: Frame::WHOLE,
            is_ignoring_nulls: false,
            params: &sdt_p,
            position: 0,
            order: 0,
        },
    ];
    for &call in unsharable {
        let spec =
            WindowSpec::new(&[], &kept, &orders_2, &[call, rn_host], Some(5), &allocator).unwrap();
        assert_eq!(
            spec.orders[0].shared_with, None,
            "must NOT share for {:?}",
            call.family
        );
    }
    // 3) 3-level chain `(v)` + `(v, id)` + `(v, id, d)` -> both shorter orders share the longest!
    let orders_3 = [
        Order {
            keys: &k_v,
            delivered_keys: 0,
            has_exact_peers: false,
        },
        Order {
            keys: &k_v_id,
            delivered_keys: 0,
            has_exact_peers: false,
        },
        Order {
            keys: &k_v_id_d,
            delivered_keys: 0,
            has_exact_peers: false,
        },
    ];
    let calls_3 = [
        sharable[0],                          // Rank on order 0
        CallOver { order: 1, ..sharable[1] }, // DenseRank on order 1
        CallOver { order: 2, ..rn_host },     // RowNumber on order 2
    ];
    let spec_3 = WindowSpec::new(&[], &kept, &orders_3, &calls_3, None, &allocator).unwrap();
    assert_eq!(spec_3.orders[0].shared_with, Some(2));
    assert_eq!(spec_3.orders[1].shared_with, Some(2));
    assert_eq!(spec_3.orders[2].shared_with, None);
    assert_eq!(&spec_3.order_runs[..], &[2, 0, 1]);

    // 4) Execution accuracy check: heavy ties in `v` and `d` (with 1e-12 near-peers for DOUBLE!),
    //    `id` descending so host order reverses input tie order. Compare shared execution against
    //    separate unshared executions for both unpartitioned and partitioned (`finds_partitions` +
    //    `Numbering`).
    const N: usize = 4_000;
    let mut k_col = Vec::with_capacity(N);
    let mut v_col = Vec::with_capacity(N);
    let mut id_col = Vec::with_capacity(N);
    let mut d_col = Vec::with_capacity(N);
    let mut dec_col = Vec::with_capacity(N);
    let mut ts_col = Vec::with_capacity(N);
    for i in 0..N {
        k_col.push(long((i % 7) as i64));
        v_col.push(long(if i % 19 == 0 {
            i64::MIN
        } else {
            (i % 13) as i64
        }));
        id_col.push(long((N - i) as i64)); // strictly reversed tie order!
        let d = if i % 17 == 0 {
            f64::NAN
        } else {
            ((i % 9) as f64) + ((i % 3) as f64) * 1e-12 // near-peers within 1e-10!
        };
        d_col.push(Some(d.to_le_bytes().to_vec()));
        dec_col.push(long((i as i64 % 50) - 25));
        ts_col.push(long(i as i64 * 1_000));
    }
    let cols = vec![
        Column::fixed(SqlType::LONG, &k_col),
        Column::fixed(SqlType::LONG, &v_col),
        Column::fixed(SqlType::LONG, &id_col),
        Column::fixed(SqlType::DOUBLE, &d_col),
        Column::fixed(SqlType::decimal(18, 2), &dec_col),
        Column::fixed(SqlType::TIMESTAMP_MICRO, &ts_col),
    ];
    let syms = [0; 6];

    // Exact non-float host `(v, id)` with guests `(v)`:
    let shared_calls = [
        sharable[0],
        sharable[1],
        sharable[2],
        sharable[3],
        sharable[7],
        rn_host,
    ];
    for part_keys in [&[][..], &[(0u32, SqlType::LONG)][..]] {
        let combined = run_window_spec(
            part_keys,
            &kept,
            &orders_2,
            &shared_calls,
            None,
            &cols,
            &syms,
            N,
            4,
            &mut rng,
            &allocator,
        );
        let guest_only_calls = [
            sharable[0],
            sharable[1],
            sharable[2],
            sharable[3],
            sharable[7],
        ];
        let guest_oracle = run_window_spec(
            part_keys,
            &kept,
            &[orders_2[0]],
            &guest_only_calls,
            None,
            &cols,
            &syms,
            N,
            4,
            &mut rng,
            &allocator,
        );
        let host_oracle = run_window_spec(
            part_keys,
            &kept,
            &[orders_2[1]],
            &[CallOver { order: 0, ..rn_host }],
            None,
            &cols,
            &syms,
            N,
            4,
            &mut rng,
            &allocator,
        );
        for row in 0..N {
            assert_eq!(&combined[row][..11], &guest_oracle[row][..11]);
            assert_eq!(combined[row][11], host_oracle[row][6]);
        }
    }

    // Float host `(d, id)` with guest `(d)` (1e-10 tolerance peers!):
    let orders_float = [
        Order {
            keys: &k_d,
            delivered_keys: 0,
            has_exact_peers: false,
        },
        Order {
            keys: &k_d_id,
            delivered_keys: 0,
            has_exact_peers: false,
        },
    ];
    let float_calls = [sharable[0], sharable[1], rn_host];
    let combined_f = run_window_spec(
        &[],
        &kept,
        &orders_float,
        &float_calls,
        None,
        &cols,
        &syms,
        N,
        4,
        &mut rng,
        &allocator,
    );
    let oracle_f = run_window_spec(
        &[],
        &kept,
        &[orders_float[0]],
        &[sharable[0], sharable[1]],
        None,
        &cols,
        &syms,
        N,
        4,
        &mut rng,
        &allocator,
    );
    for row in 0..N {
        assert_eq!(&combined_f[row][..8], &oracle_f[row][..8]);
    }

    drop((spec_3, cols, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t213_validation_and_oom_zero_leaks() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let kept = [
        Kept { column: 0, ty: SqlType::LONG, is_output: true },
        Kept { column: 1, ty: SqlType::LONG, is_output: true },
    ];
    let k0 = [KeyDesc {
        column: 0,
        ty: SqlType::LONG.code(),
        flags: 0,
        symbol_count: 0,
    }];
    let k0_k1 = [
        KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
        KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        },
    ];
    let call0 = CallOver {
        family: Family::Rank,
        args: &[],
        result: SqlType::LONG,
        frame: Frame::RUNNING,
        is_ignoring_nulls: false,
        params: &[],
        position: 0,
        order: 0,
    };
    assert!(WindowSpec::new(
        &[],
        &kept,
        &[Order {
            keys: &k0,
            delivered_keys: 2,
            has_exact_peers: false
        }],
        &[call0],
        None,
        &allocator,
    )
    .is_err());
    assert!(WindowSpec::new(
        &[],
        &kept,
        &[Order {
            keys: &k0,
            delivered_keys: -2,
            has_exact_peers: false
        }],
        &[call0],
        None,
        &allocator,
    )
    .is_err());
    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);

    // OOM fault injection across T213(a), T213(b), and T213(c)
    let rows = 400usize;
    let c0_vals: Vec<Option<Vec<u8>>> = (0..rows).map(|i| long((i / 7) as i64)).collect();
    let c1_vals: Vec<Option<Vec<u8>>> = (0..rows).map(|i| long(((i * 19) % 23) as i64)).collect();
    let c0 = Column::fixed(SqlType::LONG, &c0_vals);
    let c1 = Column::fixed(SqlType::LONG, &c1_vals);
    let descs = [c0.desc(), c1.desc()];
    let k0_desc = [KeyDesc {
        column: 0,
        ty: SqlType::LONG.code(),
        flags: flags::DESC,
        symbol_count: 0,
    }];
    let call_rn_1 = CallOver {
        family: Family::RowNumber,
        args: &[],
        result: SqlType::LONG,
        frame: Frame::RUNNING,
        is_ignoring_nulls: false,
        params: &[],
        position: 0,
        order: 1,
    };
    let orders_mix = [
        Order {
            keys: &k0_desc,
            delivered_keys: -1,
            has_exact_peers: false,
        }, // T213(a)
        Order {
            keys: &k0_k1,
            delivered_keys: 1,
            has_exact_peers: false,
        }, // T213(b)
        Order {
            keys: &k0,
            delivered_keys: 0,
            has_exact_peers: false,
        }, // T213(c) shares order 1
    ];
    let calls_mix = [call0, call_rn_1, CallOver { order: 2, ..call0 }];
    breach_everywhere(|tas| {
        let allocator = tas.allocator();
        let spec = WindowSpec::new(&[], &kept, &orders_mix, &calls_mix, None, &allocator)?;
        let spec = Arc::try_new_in(spec, allocator.clone())?;
        let exec = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator)?;
        let mut driver = WindowDriver::new(Arc::clone(&spec), &allocator)?;
        let input = WindowInput {
            columns: &descs,
            rows,
            first_token: 0,
            lasting: &[0, 0],
            owners: &[],
        };
        // SAFETY: descriptors live through the call.
        unsafe { driver.push(&exec, &input) }?;
        exec.finish(&mut driver)?;
        evaluate(&exec, &mut [driver], &[0; 2], &mut rng)?;
        let mut reader = WindowReader::new(Arc::clone(&spec), &[0, 1, 2, 3, 4], &allocator)?;
        let mut batch = RowBatch::new(&allocator);
        reader.begin(&exec, 0)?;
        loop {
            let p = reader.next(&exec, &mut batch)?;
            if p != Progress::HasOutput {
                break;
            }
        }
        Ok(())
    });
}

#[test]
fn shared_row_batch_zero_copy_when_dense_and_copies_when_sparse() {
    use crate::kernel::boundary::free_handle;
    use crate::kernel::expr::input;
    use crate::kernel::expr::registry::Cx;
    use crate::kernel::expr::services::Services;
    use crate::kernel::expr::vector::Sel;
    use crate::kernel::held::{make, Held};
    use crate::kernel::simd::Tier;

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let total = 200usize;
    let payload_len = 600usize;
    let payloads: Vec<String> = (0..total)
        .map(|i| format!("{i:04}{}", "p".repeat(payload_len - 4)))
        .collect();
    let id_cells: Vec<Cell> = (0..total).map(|i| long(i as i64)).collect();
    let str_cells: Vec<Cell> = payloads.iter().map(|s| Some(utf16(s))).collect();
    let arr_vals: Vec<Option<Vec<f64>>> = (0..total)
        .map(|i| Some(vec![i as f64, -(i as f64)]))
        .collect();
    let arr_ty = SqlType::double_array(1);
    let col_id = Column::fixed(SqlType::LONG, &id_cells);
    let col_str = Column::strings(&str_cells);
    let col_arr = Column::arrays(&arr_vals, arr_ty);
    let expected_arrs: Vec<Cell> = read(&[col_arr.desc()], total)
        .into_iter()
        .map(|mut r| r.pop().unwrap())
        .collect();

    // Build a RowBatch (via Held<RowBatch>, exactly as Java NativeOutputs passes it) with
    // LONG id (0), STRING payload (1), and DOUBLE[] array (2).
    let make_source = |alloc: &QdbAllocator| -> *mut Held<RowBatch> {
        let ptr = unsafe { make(&(), alloc, |_, a| Ok(RowBatch::new(a))) }.unwrap();
        let src = unsafe { &mut (*ptr).value };
        let tier = Tier::detect();
        for (idx, (ty, desc)) in [
            (SqlType::LONG, col_id.desc()),
            (SqlType::STRING, col_str.desc()),
            (arr_ty, col_arr.desc()),
        ]
        .into_iter()
        .enumerate()
        {
            src.compute(ty, 0, |v, _| {
                let mut failures = crate::kernel::expr::errors::Failures::new(alloc.clone());
                failures.begin_root(0)?;
                let mut cx = Cx {
                    tier,
                    rows: total,
                    sel: Sel::All(total),
                    failures: &mut failures,
                    ty,
                    imms: &[],
                    services: Services::NONE,
                    texts: None,
                };
                unsafe { input::load(&desc, idx as u32, &mut cx, v) }
            })
            .unwrap();
        }
        src.end(total, None).unwrap();
        ptr
    };

    let kept = [
        Kept { column: 0, ty: SqlType::LONG, is_output: true },
        Kept { column: 1, ty: SqlType::STRING, is_output: true },
        Kept { column: 2, ty: arr_ty, is_output: true },
    ];
    let ok = [KeyDesc {
        column: 0,
        ty: SqlType::LONG.code(),
        flags: flags::DESC,
        symbol_count: 0,
    }];
    let orders = [Order {
        keys: &ok,
        delivered_keys: 0,
        has_exact_peers: false,
    }];
    let calls = [CallOver {
        family: Family::RowNumber,
        args: &[],
        result: SqlType::LONG,
        frame: Frame::from_legacy(false, i64::MIN, 0, false).unwrap(),
        is_ignoring_nulls: false,
        params: &[],
        position: 0,
        order: 0,
    }];
    let spec = Arc::try_new_in(
        WindowSpec::new(&[], &kept, &orders, &calls, None, &allocator).unwrap(),
        allocator.clone(),
    )
    .unwrap();

    // 1) Dense batch (100% of rows): zero bytes copied, outputs stay readable after source RowBatch clears!
    {
        let src = make_source(&allocator);
        let ptr = src as u64;
        let descs: Vec<ColumnDesc> = unsafe { (*src).value.columns().to_vec() };
        let exec = WindowExecution::new(Arc::clone(&spec), total as u64, 0, &allocator).unwrap();
        let mut drv = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let input = WindowInput {
            columns: &descs,
            rows: total,
            first_token: 0,
            lasting: &[0, 8, 8],
            owners: &[0, ptr, ptr],
        };
        unsafe { drv.push(&exec, &input) }.unwrap();
        // Simulate BufferPool recycling and freeing the upstream RowBatch immediately after push.
        unsafe {
            (*src).value.clear();
            free_handle(src);
        }

        exec.finish(&mut drv).unwrap();
        let mut rng = StdRng::seed_from_u64(1);
        evaluate(&exec, &mut [drv], &[0; 3], &mut rng).unwrap();
        assert_eq!(
            exec.text_bytes().unwrap(),
            0,
            "dense RowBatch must copy 0 bytes"
        );

        let mut reader = WindowReader::new(Arc::clone(&spec), &[0, 1, 2, 3], &allocator).unwrap();
        let mut out = RowBatch::new(&allocator);
        reader.begin(&exec, 0).unwrap();
        let mut got = Vec::new();
        loop {
            let p = reader.next(&exec, &mut out).unwrap();
            // Kept columns (0: LONG, 1: detached STRING, 2: detached DOUBLE[]) are lasting; result col 3 is written into `out`.
            assert_eq!(reader.lasting(), &[1, 1, 1, 0]);
            got.extend(read(out.columns(), out.rows()));
            if p != Progress::HasOutput {
                break;
            }
        }
        assert_eq!(got.len(), total);
        for (i, row) in got.iter().enumerate() {
            assert_eq!(row[0], long(i as i64));
            assert_eq!(row[1], Some(utf16(&payloads[i])));
            assert_eq!(row[2], expected_arrs[i]);
            assert_eq!(row[3], long((total - i) as i64));
        }
    }

    // 2) Sparse filtered batch (10% of rows via index): < 50% full, so StoredWindow copies ONLY surviving rows!
    {
        let src = make_source(&allocator);
        let ptr = src as u64;
        let idx: Vec<u32> = (0..total as u32).step_by(10).collect(); // 20 rows = 10%
        let mut descs: Vec<ColumnDesc> = unsafe { (*src).value.columns().to_vec() };
        for d in &mut descs {
            d.index = idx.as_ptr() as u64;
            d.identity_step = 0;
        }
        let exec =
            WindowExecution::new(Arc::clone(&spec), idx.len() as u64, 0, &allocator).unwrap();
        let mut drv = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let input = WindowInput {
            columns: &descs,
            rows: idx.len(),
            first_token: 0,
            lasting: &[0, 8, 8],
            owners: &[0, ptr, ptr],
        };
        unsafe { drv.push(&exec, &input) }.unwrap();
        unsafe {
            (*src).value.clear();
            free_handle(src);
        }

        exec.finish(&mut drv).unwrap();
        let mut rng = StdRng::seed_from_u64(2);
        evaluate(&exec, &mut [drv], &[0; 3], &mut rng).unwrap();
        assert_eq!(
            exec.text_bytes().unwrap(),
            idx.len() * (payload_len * 2 + 24),
            "sparse (<50%) batch must copy only surviving rows instead of pinning whole buffer"
        );

        let mut reader = WindowReader::new(Arc::clone(&spec), &[0, 1, 2, 3], &allocator).unwrap();
        let mut out = RowBatch::new(&allocator);
        reader.begin(&exec, 0).unwrap();
        let mut got = Vec::new();
        loop {
            let p = reader.next(&exec, &mut out).unwrap();
            got.extend(read(out.columns(), out.rows()));
            if p != Progress::HasOutput {
                break;
            }
        }
        assert_eq!(got.len(), idx.len());
        for (pos, &orig) in idx.iter().enumerate() {
            let orig = orig as usize;
            assert_eq!(got[pos][0], long(orig as i64));
            assert_eq!(got[pos][1], Some(utf16(&payloads[orig])));
            assert_eq!(got[pos][2], expected_arrs[orig]);
        }
    }

    drop(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn shared_output_varchar_binary_values_dedup_oom_and_clear() {
    use crate::kernel::boundary::free_handle;
    use crate::kernel::expr::input;
    use crate::kernel::expr::output::Values;
    use crate::kernel::expr::program::Program;
    use crate::kernel::expr::registry::Cx;
    use crate::kernel::expr::services::Services;
    use crate::kernel::expr::state::{Options, State};
    use crate::kernel::expr::tests::Writer;
    use crate::kernel::expr::vector::Sel;
    use crate::kernel::held::make;
    use crate::kernel::simd::Tier;

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let total = 200usize;
    let payload_len = 300usize;
    let vc_strings: Vec<String> = (0..total)
        .map(|i| format!("vc{i:04}{}", "x".repeat(payload_len - 6)))
        .collect();
    let bin_vals: Vec<Vec<u8>> = (0..total)
        .map(|i| {
            let mut b = vec![(i % 251) as u8; payload_len];
            b[0] = (i & 0xFF) as u8;
            b[1] = ((i >> 8) & 0xFF) as u8;
            b
        })
        .collect();
    let id_cells: Vec<Cell> = (0..total).map(|i| long(i as i64)).collect();
    let bin_cells: Vec<Cell> = bin_vals.iter().map(|b| Some(b.clone())).collect();
    let null_cells: Vec<Cell> = vec![None; total];
    let empty_cells: Vec<Cell> = vec![Some(Vec::new()); total];

    let col_id = Column::fixed(SqlType::LONG, &id_cells);
    let col_bin = Column::binary(&bin_cells);
    let col_null = Column::varchar(&null_cells);
    let col_empty = Column::strings(&empty_cells);

    // 1) Dense VARCHAR_SLICE (owned by RowBatch's arena via `v.views()`), BINARY, all-NULL,
    //    empty STRING via RowBatch + capacity reduction check.
    {
        let kept = [
            Kept { column: 0, ty: SqlType::LONG, is_output: true },
            Kept { column: 1, ty: SqlType::VARCHAR, is_output: true },
            Kept { column: 2, ty: SqlType::BINARY, is_output: true },
            Kept { column: 3, ty: SqlType::VARCHAR, is_output: true },
            Kept { column: 4, ty: SqlType::STRING, is_output: true },
        ];
        let ok = [KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            flags: flags::DESC,
            symbol_count: 0,
        }];
        let orders = [Order {
            keys: &ok,
            delivered_keys: 0,
            has_exact_peers: false,
        }];
        let calls = [CallOver {
            family: Family::RowNumber,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        }];
        let spec = Arc::new_in(
            WindowSpec::new(&[], &kept, &orders, &calls, None, &allocator).unwrap(),
            allocator.clone(),
        );
        let src = unsafe { make(&(), &allocator, |_, a| Ok(RowBatch::new(a))) }.unwrap();
        let tier = Tier::detect();
        {
            let rb = unsafe { &mut (*src).value };
            for (idx, &(ty, desc)) in [
                (SqlType::LONG, col_id.desc()),
                (SqlType::VARCHAR, col_null.desc()),
                (SqlType::BINARY, col_bin.desc()),
                (SqlType::VARCHAR, col_null.desc()),
                (SqlType::STRING, col_empty.desc()),
            ]
            .iter()
            .enumerate()
            {
                if idx == 1 {
                    rb.compute(SqlType::VARCHAR, 0, |v, _| {
                        let (out, arena) = v.views(total)?;
                        for (dst, text) in out.iter_mut().zip(vc_strings.iter()) {
                            let stored = arena.store(text.as_bytes(), 1)?;
                            *dst = crate::kernel::expr::view::View::text::<
                                crate::kernel::expr::view::Utf8,
                            >(stored, true)?;
                        }
                        Ok(())
                    })
                    .unwrap();
                } else {
                    rb.compute(ty, 0, |v, _| {
                        let mut failures =
                            crate::kernel::expr::errors::Failures::new(allocator.clone());
                        failures.begin_root(0)?;
                        let mut cx = Cx {
                            tier,
                            rows: total,
                            sel: Sel::All(total),
                            failures: &mut failures,
                            ty,
                            imms: &[],
                            services: Services::NONE,
                            texts: None,
                        };
                        unsafe { input::load(&desc, idx as u32, &mut cx, v) }
                    })
                    .unwrap();
                }
            }
            rb.end(total, None).unwrap();
        }
        let ptr = src as u64;
        let alloc_before = unsafe { (*(*src).value.desc()).allocated };
        let descs: Vec<ColumnDesc> = unsafe { (*src).value.columns().to_vec() };
        assert_eq!(descs[1].layout, layout::VARCHAR_SLICE);
        let exec = WindowExecution::new(Arc::clone(&spec), total as u64, 0, &allocator).unwrap();
        let mut drv = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let input = WindowInput {
            columns: &descs,
            rows: total,
            first_token: 0,
            lasting: &[0, 8, 8, 8, 8],
            owners: &[0, ptr, ptr, ptr, ptr],
        };
        unsafe { drv.push(&exec, &input) }.unwrap();
        let alloc_after = unsafe { (*(*src).value.desc()).allocated };
        assert!(
            alloc_after < alloc_before,
            "RowBatch allocated must shrink after detaching shared buffers: {alloc_before} -> {alloc_after}"
        );
        unsafe {
            (*src).value.clear();
            free_handle(src);
        }
        exec.finish(&mut drv).unwrap();
        let mut rng = StdRng::seed_from_u64(10);
        evaluate(&exec, &mut [drv], &[0; 5], &mut rng).unwrap();
        assert_eq!(
            exec.text_bytes().unwrap(),
            0,
            "dense VARCHAR_SLICE + BINARY must copy 0 bytes"
        );
        let mut reader =
            WindowReader::new(Arc::clone(&spec), &[0, 1, 2, 3, 4, 5], &allocator).unwrap();
        let mut out = RowBatch::new(&allocator);
        reader.begin(&exec, 0).unwrap();
        let mut got = Vec::new();
        loop {
            let p = reader.next(&exec, &mut out).unwrap();
            got.extend(read(out.columns(), out.rows()));
            if p != Progress::HasOutput {
                break;
            }
        }
        assert_eq!(got.len(), total);
        for (i, row) in got.iter().enumerate() {
            assert_eq!(row[0], long(i as i64));
            assert_eq!(row[1], Some(vc_strings[i].as_bytes().to_vec()));
            assert_eq!(row[2], Some(bin_vals[i].clone()));
            assert_eq!(row[3], None);
            assert_eq!(row[4], Some(Vec::new()));
        }
    }

    // 2) Mixed-arena long-batch VARCHAR_SLICE across slices > 1024 rows (Finding #2):
    //    Slice 0 [0..1024) has all texts in `RowBatch`'s arena (shares into `self.shared`);
    //    Slice 1 [1024..2048) has rows pointing to a transient external buffer outside `arena`.
    //    `self.shared` hit MUST re-validate slice 1 and copy it instead of UAF!
    {
        let big = 2048usize;
        let big_ids: Vec<Cell> = (0..big).map(|i| long(i as i64)).collect();
        // Make slice 0 [0..1024) carry the bulk of the arena (>95% of bytes) so slice 0 genuinely
        // shares into `self.shared` on its first push, while slice 1 [1024..2048) starts with tiny
        // placeholders that are overwritten to point into external transient memory!
        let big_vc: Vec<String> = (0..big)
            .map(|i| {
                if i < 1024 {
                    format!("slice0_{i:04}_{}", "a".repeat(120))
                } else {
                    "p".to_string()
                }
            })
            .collect();
        let c_id = Column::fixed(SqlType::LONG, &big_ids);
        let ptr = unsafe { make(&(), &allocator, |_, a| Ok(RowBatch::new(a))) }.unwrap();
        let src = unsafe { &mut (*ptr).value };
        let tier = Tier::detect();
        src.compute(SqlType::LONG, 0, |v, _| {
            let mut failures = crate::kernel::expr::errors::Failures::new(allocator.clone());
            failures.begin_root(0)?;
            let mut cx = Cx {
                tier,
                rows: big,
                sel: Sel::All(big),
                failures: &mut failures,
                ty: SqlType::LONG,
                imms: &[],
                services: Services::NONE,
                texts: None,
            };
            unsafe { input::load(&c_id.desc(), 0, &mut cx, v) }
        })
        .unwrap();
        // Store texts directly in RowBatch's arena so slice 0 [0..1024) shares into `self.shared`!
        src.compute(SqlType::VARCHAR, 0, |v, _| {
            let (out, arena) = v.views(big)?;
            for (dst, text) in out.iter_mut().zip(big_vc.iter()) {
                let stored = arena.store(text.as_bytes(), 1)?;
                *dst = crate::kernel::expr::view::View::text::<crate::kernel::expr::view::Utf8>(
                    stored, true,
                )?;
            }
            Ok(())
        })
        .unwrap();
        src.end(big, None).unwrap();
        // Overwrite slice 1's VARCHAR_SLICE entries to point into an external transient Vec!
        let mut transient_texts: Vec<Vec<u8>> = (0..1024)
            .map(|i| format!("external_transient_{i:04}_{}", "z".repeat(40)).into_bytes())
            .collect();
        let mut descs: Vec<ColumnDesc> = src.columns().to_vec();
        let aux_ptr = descs[1].aux as *mut u64;
        for (k, text) in transient_texts.iter().enumerate() {
            let phys = 1024 + k;
            let low = ((text.len() as u64) << 4) | 1u64; // ASCII flag
            let addr = text.as_ptr() as u64;
            unsafe {
                *aux_ptr.add(phys * 2) = low.to_le();
                *aux_ptr.add(phys * 2 + 1) = addr.to_le();
            }
        }
        let kept = [
            Kept { column: 0, ty: SqlType::LONG, is_output: true },
            Kept { column: 1, ty: SqlType::VARCHAR, is_output: true },
        ];
        let ok = [KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        }];
        let orders = [Order {
            keys: &ok,
            delivered_keys: 0,
            has_exact_peers: false,
        }];
        let calls = [CallOver {
            family: Family::RowNumber,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        }];
        let spec = Arc::new_in(
            WindowSpec::new(&[], &kept, &orders, &calls, None, &allocator).unwrap(),
            allocator.clone(),
        );
        let exec = WindowExecution::new(Arc::clone(&spec), big as u64, 0, &allocator).unwrap();
        let mut drv = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        // Push slice 0 [0..1024): shares into `src.shared`!
        let input0 = WindowInput {
            columns: &descs,
            rows: 1024,
            first_token: 0,
            lasting: &[0, 8],
            owners: &[0, ptr as u64],
        };
        unsafe { drv.push(&exec, &input0) }.unwrap();
        // Push slice 1 [1024..2048): hits `src.shared`, MUST fail re-validation and copy slice 1!
        for d in &mut descs {
            d.identity_start = 1024;
        }
        let input1 = WindowInput {
            columns: &descs,
            rows: 1024,
            first_token: 1024,
            lasting: &[0, 8],
            owners: &[0, ptr as u64],
        };
        unsafe { drv.push(&exec, &input1) }.unwrap();
        // Poison and drop transient_texts AND clear/free RowBatch!
        for text in &mut transient_texts {
            text.fill(b'!');
        }
        drop(transient_texts);
        unsafe {
            (*ptr).value.clear();
            free_handle(ptr);
        }
        exec.finish(&mut drv).unwrap();
        let mut rng = StdRng::seed_from_u64(11);
        evaluate(&exec, &mut [drv], &[0, 0], &mut rng).unwrap();
        // Slice 0 copied 0 bytes, slice 1 copied all 1024 transient texts.
        let expected_copied: usize = (0..1024)
            .map(|i| format!("external_transient_{i:04}_{}", "z".repeat(40)).len())
            .sum();
        assert_eq!(exec.text_bytes().unwrap(), expected_copied);
        let mut reader = WindowReader::new(Arc::clone(&spec), &[0, 1, 2], &allocator).unwrap();
        let mut out = RowBatch::new(&allocator);
        let mut got = Vec::new();
        for part in 0..exec.parts().unwrap() {
            reader.begin(&exec, part).unwrap();
            loop {
                let p = reader.next(&exec, &mut out).unwrap();
                got.extend(read(out.columns(), out.rows()));
                if p != Progress::HasOutput {
                    break;
                }
            }
        }
        assert_eq!(got.len(), big);
        for (i, row) in got.iter().enumerate() {
            if i < 1024 {
                assert_eq!(row[1], Some(big_vc[i].as_bytes().to_vec()));
            } else {
                let k = i - 1024;
                assert_eq!(
                    row[1],
                    Some(format!("external_transient_{k:04}_{}", "z".repeat(40)).into_bytes())
                );
            }
        }
    }

    // 3) Values handle (`lasting = 4`), `identity_step == 0` constant broadcast, and duplicated
    //    `desc.index` deduplication (Finding #9), plus `RowBatch::clear()` releasing `values.shared` (Finding #7).
    {
        let mut w = Writer::default();
        let a = w.column(0, SqlType::STRING);
        let b = w.column(1, SqlType::STRING);
        let cat = w.call("CONCAT", SqlType::STRING, &[a, b]);
        w.root(cat);
        let prog_bytes = w.bytes();
        let prog = Arc::new_in(
            Program::parse(&prog_bytes, allocator.clone()).unwrap(),
            allocator.clone(),
        );
        let mut state = State::new(Arc::clone(&prog), Tier::detect(), allocator.clone()).unwrap();
        let v_ptr = unsafe { make(&(), &allocator, |_, a| Ok(Values::new(a))) }.unwrap();
        let vals = unsafe { &mut (*v_ptr).value };
        let col_str = Column::strings(
            &vc_strings
                .iter()
                .map(|s| Some(utf16(s)))
                .collect::<Vec<_>>(),
        );
        let in_descs = [col_str.desc(), col_str.desc()];
        unsafe {
            state
                .evaluate_into(vals, &in_descs, total, Options::default())
                .unwrap();
        }
        let out_desc = vals.outputs()[0].column(SqlType::STRING);
        let cap_before = vals.desc().capacity;

        // 3a) Constant broadcast (`identity_step == 0`) repeating row 0 200 times MUST NOT pin the
        //     whole 200-row buffer (1 unique row / 200 < 50%)!
        let mut const_desc = out_desc;
        const_desc.identity_start = 0;
        const_desc.identity_step = 0;
        assert!(
            unsafe { vals.share_column(&const_desc, total, SqlType::STRING) }
                .unwrap()
                .is_none()
        );

        // 3b) Duplicated index `[0, 0, ..., 0]` (1-to-N join/unnest) MUST NOT pin the whole buffer!
        let dup_idx = vec![0u32; total];
        let mut dup_desc = out_desc;
        dup_desc.index = dup_idx.as_ptr() as u64;
        dup_desc.identity_step = 0;
        assert!(
            unsafe { vals.share_column(&dup_desc, total, SqlType::STRING) }
                .unwrap()
                .is_none()
        );

        // 3c) Full dense `Values` sharing via `lasting = 4` succeeds, reduces `desc.capacity`, and
        //     produces 0 copied bytes even after `Values` is freed!
        let kept = [
            Kept { column: 0, ty: SqlType::LONG, is_output: true },
            Kept { column: 1, ty: SqlType::STRING, is_output: true },
        ];
        let ok = [KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        }];
        let orders = [Order {
            keys: &ok,
            delivered_keys: 0,
            has_exact_peers: false,
        }];
        let calls = [CallOver {
            family: Family::RowNumber,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        }];
        let spec = Arc::new_in(
            WindowSpec::new(&[], &kept, &orders, &calls, None, &allocator).unwrap(),
            allocator.clone(),
        );
        let exec = WindowExecution::new(Arc::clone(&spec), total as u64, 0, &allocator).unwrap();
        let mut drv = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let descs = [col_id.desc(), out_desc];
        let input = WindowInput {
            columns: &descs,
            rows: total,
            first_token: 0,
            lasting: &[0, 4],
            owners: &[0, v_ptr as u64],
        };
        unsafe { drv.push(&exec, &input) }.unwrap();
        assert!(vals.desc().capacity < cap_before);
        unsafe { free_handle(v_ptr) };
        exec.finish(&mut drv).unwrap();
        let mut rng = StdRng::seed_from_u64(12);
        evaluate(&exec, &mut [drv], &[0, 0], &mut rng).unwrap();
        assert_eq!(
            exec.text_bytes().unwrap(),
            0,
            "dense Values must copy 0 bytes"
        );

        // 3d) `RowBatch::clear()` must release `values.shared` (Finding #7).
        let tas_rb = TestAllocatorState::new();
        let rb_alloc = tas_rb.allocator();
        let mut rb = RowBatch::new(&rb_alloc);
        let prog2 = Arc::new_in(
            Program::parse(&prog_bytes, rb_alloc.clone()).unwrap(),
            rb_alloc.clone(),
        );
        let mut state2 = State::new(Arc::clone(&prog2), Tier::detect(), rb_alloc.clone()).unwrap();
        unsafe {
            rb.evaluate(&mut state2, &in_descs, total, Options::default(), &[!0i32])
                .unwrap();
        }
        rb.end(total, None).unwrap();
        let rb_desc = rb.columns()[0];
        let held = unsafe { rb.share_column(&rb_desc, total, SqlType::STRING) }
            .unwrap()
            .expect("RowBatch.values should share dense STRING");
        // Caller `held`, `rb.values.shared`, and `rb.shared` (for uniform `desc.held` tracking).
        assert_eq!(Arc::strong_count(&held), 3);
        rb.clear();
        assert_eq!(
            Arc::strong_count(&held),
            1,
            "RowBatch::clear() must release both rb.shared and values.shared"
        );
        drop(held);
        drop(rb);
        drop(state2);
        drop(prog2);
        assert_eq!(tas_rb.rss_mem_used(), 0);
        drop(state);
        drop(prog);
    }

    // 4) `breach_everywhere` OOM during `try_share` on RowBatch (Finding #6): zero leaks and
    //    `desc` remains readable after an OOM failure across STRING, BINARY, and VARCHAR_SLICE.
    {
        let col_s = Column::strings(
            &vc_strings
                .iter()
                .map(|s| Some(utf16(s)))
                .collect::<Vec<_>>(),
        );
        let col_b = Column::binary(
            &vc_strings
                .iter()
                .map(|s| Some(s.as_bytes().to_vec()))
                .collect::<Vec<_>>(),
        );
        breach_everywhere(|t| {
            let a = t.allocator();
            let mut rb = RowBatch::new(&a);
            let tier = Tier::detect();
            for &(ty, desc) in &[
                (SqlType::STRING, col_s.desc()),
                (SqlType::BINARY, col_b.desc()),
            ] {
                rb.compute(ty, 0, |v, _| {
                    let mut failures = crate::kernel::expr::errors::Failures::new(a.clone());
                    failures.begin_root(0)?;
                    let mut cx = Cx {
                        tier,
                        rows: total,
                        sel: Sel::All(total),
                        failures: &mut failures,
                        ty,
                        imms: &[],
                        services: Services::NONE,
                        texts: None,
                    };
                    unsafe { input::load(&desc, 0, &mut cx, v) }
                })?;
            }
            rb.compute(SqlType::VARCHAR, 0, |v, _| {
                let (views, arena) = v.views(total)?;
                for (dst, s) in views.iter_mut().zip(vc_strings.iter()) {
                    let stored = arena.store(s.as_bytes(), 1)?;
                    *dst = crate::kernel::expr::view::View::text::<crate::kernel::expr::view::Utf8>(
                        stored, true,
                    )?;
                }
                Ok(())
            })?;
            rb.end(total, None)?;
            let cols = [
                (rb.columns()[0], SqlType::STRING),
                (rb.columns()[1], SqlType::BINARY),
                (rb.columns()[2], SqlType::VARCHAR),
            ];
            let mut held_all = Vec::new();
            for (d, ty) in cols {
                match unsafe { rb.share_column(&d, total, ty) } {
                    Ok(Some(held)) => {
                        assert_eq!(read(&[d], total).len(), total);
                        held_all.push(held);
                    }
                    Ok(None) => {}
                    Err(e) => {
                        // On OOM, `rb` must NOT have detached and dropped the buffer backing `d`!
                        assert_eq!(read(&[d], total).len(), total);
                        return Err(e);
                    }
                }
            }
            drop(held_all);
            Ok(())
        });
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t213a_reverse_null_order_boundaries_all_types_and_ooo_fallback() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());

    // 1) N = 0 and N = 1, plus partition boundary sizes 1, 63, 64, 65, 128, 129.
    for &n in &[0usize, 1, 63, 64, 65, 128, 129] {
        let k_vals: Vec<Cell> = (0..n).map(|i| long((i / 3) as i64)).collect();
        let id_vals: Vec<Cell> = (0..n).map(|i| long(i as i64)).collect();
        let cols = vec![
            Column::fixed(SqlType::LONG, &k_vals),
            Column::fixed(SqlType::LONG, &id_vals),
        ];
        let kept = [
            Kept { column: 0, ty: SqlType::LONG, is_output: true },
            Kept { column: 1, ty: SqlType::LONG, is_output: true },
        ];
        let ok = [KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            flags: flags::DESC,
            symbol_count: 0,
        }];
        let calls = [
            CallOver {
                family: Family::RowNumber,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Rank,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
        ];
        let o_rev = [Order {
            keys: &ok,
            delivered_keys: -1,
            has_exact_peers: false,
        }];
        let o_ref = [Order {
            keys: &ok,
            delivered_keys: 0,
            has_exact_peers: false,
        }];
        let got = run_window_spec(
            &[],
            &kept,
            &o_rev,
            &calls,
            None,
            &cols,
            &[0, 0],
            n,
            4,
            &mut rng,
            &allocator,
        );
        let exp = run_window_spec(
            &[],
            &kept,
            &o_ref,
            &calls,
            None,
            &cols,
            &[0, 0],
            n,
            4,
            &mut rng,
            &allocator,
        );
        assert_eq!(got, exp, "reverse boundary n={n}");
    }

    // 2) Explicit NULLS FIRST / NULLS LAST (`HAS_NULL_ORDER`) on LONG and LONG128 (Finding #19).
    {
        let n = 150usize;
        let k_long: Vec<Cell> = (0..n)
            .map(|i| long(if i < 20 { i64::MIN } else { (i / 4) as i64 }))
            .collect();
        let k_l128: Vec<Cell> = (0..n)
            .map(|i| {
                if i < 20 {
                    let mut b = Vec::with_capacity(16);
                    b.extend_from_slice(&i64::MIN.to_le_bytes());
                    b.extend_from_slice(&i64::MIN.to_le_bytes());
                    Some(b)
                } else {
                    let mut b = Vec::with_capacity(16);
                    b.extend_from_slice(&((i / 4) as i64).to_le_bytes());
                    b.extend_from_slice(&0i64.to_le_bytes());
                    Some(b)
                }
            })
            .collect();
        let id_vals: Vec<Cell> = (0..n).map(|i| long(i as i64)).collect();
        let cols = vec![
            Column::fixed(SqlType::LONG, &k_long),
            Column::fixed(SqlType::LONG128, &k_l128),
            Column::fixed(SqlType::LONG, &id_vals),
        ];
        let kept = [
            Kept { column: 0, ty: SqlType::LONG, is_output: true },
            Kept { column: 1, ty: SqlType::LONG128, is_output: true },
            Kept { column: 2, ty: SqlType::LONG, is_output: true },
        ];
        let calls = [CallOver {
            family: Family::RowNumber,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        }];
        for (col_idx, ty) in [(0u32, SqlType::LONG), (1u32, SqlType::LONG128)] {
            for extra_flags in [
                flags::DESC | flags::HAS_NULL_ORDER | flags::NULLS_FIRST,
                flags::DESC | flags::HAS_NULL_ORDER,
            ] {
                let ok = [KeyDesc {
                    column: col_idx as i32,
                    ty: ty.code(),
                    flags: extra_flags,
                    symbol_count: 0,
                }];
                let o_rev = [Order {
                    keys: &ok,
                    delivered_keys: -1,
                    has_exact_peers: false,
                }];
                let o_ref = [Order {
                    keys: &ok,
                    delivered_keys: 0,
                    has_exact_peers: false,
                }];
                let got = run_window_spec(
                    &[],
                    &kept,
                    &o_rev,
                    &calls,
                    None,
                    &cols,
                    &[0, 0, 0],
                    n,
                    4,
                    &mut rng,
                    &allocator,
                );
                let exp = run_window_spec(
                    &[],
                    &kept,
                    &o_ref,
                    &calls,
                    None,
                    &cols,
                    &[0, 0, 0],
                    n,
                    4,
                    &mut rng,
                    &allocator,
                );
                assert_eq!(got, exp, "null order col={col_idx} flags={extra_flags}");
            }
        }
    }

    // 3) Full `SortKey::borders` type coverage including non-unique SYMBOL with NULL-text entry
    //    and absent-dictionary SYMBOL (Finding #15).
    {
        let n = 140usize;
        let id_vals: Vec<Cell> = (0..n).map(|i| long(i as i64)).collect();
        let types_and_cols: Vec<(SqlType, Column, u64)> = vec![
            (
                SqlType::BOOLEAN,
                Column::fixed(
                    SqlType::BOOLEAN,
                    &(0..n)
                        .map(|i| Some(vec![(i >= 70) as u8]))
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::BYTE,
                Column::fixed(
                    SqlType::BYTE,
                    &(0..n)
                        .map(|i| Some(vec![((i / 5) as i8 - 10) as u8]))
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::SHORT,
                Column::fixed(
                    SqlType::SHORT,
                    &(0..n)
                        .map(|i| Some(((i / 4) as i16 - 20).to_le_bytes().to_vec()))
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::CHAR,
                Column::fixed(
                    SqlType::CHAR,
                    &(0..n)
                        .map(|i| Some(((b'a' as u16) + (i / 10) as u16).to_le_bytes().to_vec()))
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::INT,
                Column::fixed(
                    SqlType::INT,
                    &(0..n)
                        .map(|i| {
                            let v = if i < 15 { i32::MIN } else { (i / 5) as i32 };
                            Some(v.to_le_bytes().to_vec())
                        })
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::FLOAT,
                Column::fixed(
                    SqlType::FLOAT,
                    &(0..n)
                        .map(|i| {
                            let v: f32 = if i < 10 {
                                f32::NAN
                            } else if i < 20 {
                                -0.0
                            } else if i < 30 {
                                0.0
                            } else {
                                (i / 4) as f32
                            };
                            Some(v.to_le_bytes().to_vec())
                        })
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::IPV4,
                Column::fixed(
                    SqlType::IPV4,
                    &(0..n)
                        .map(|i| Some(((i / 5) as u32).to_le_bytes().to_vec()))
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::UUID,
                Column::fixed(
                    SqlType::UUID,
                    &(0..n)
                        .map(|i| {
                            let mut b = Vec::with_capacity(16);
                            b.extend_from_slice(&0u64.to_le_bytes());
                            b.extend_from_slice(&((i / 5) as u64).to_le_bytes());
                            Some(b)
                        })
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::LONG256,
                Column::fixed(
                    SqlType::LONG256,
                    &(0..n)
                        .map(|i| {
                            let mut b = vec![0u8; 32];
                            b[0..8].copy_from_slice(&((i / 5) as u64).to_le_bytes());
                            Some(b)
                        })
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::decimal(2, 0),
                Column::fixed(
                    SqlType::decimal(2, 0),
                    &(0..n)
                        .map(|i| Some(vec![((i / 5) as i8) as u8]))
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::decimal(4, 0),
                Column::fixed(
                    SqlType::decimal(4, 0),
                    &(0..n)
                        .map(|i| Some(((i / 5) as i16).to_le_bytes().to_vec()))
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::decimal(9, 0),
                Column::fixed(
                    SqlType::decimal(9, 0),
                    &(0..n)
                        .map(|i| Some(((i / 5) as i32).to_le_bytes().to_vec()))
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::decimal(18, 0),
                Column::fixed(
                    SqlType::decimal(18, 0),
                    &(0..n).map(|i| long((i / 5) as i64)).collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::decimal(38, 0),
                Column::fixed(
                    SqlType::decimal(38, 0),
                    &(0..n)
                        .map(|i| {
                            let mut b = Vec::with_capacity(16);
                            b.extend_from_slice(&0i64.to_le_bytes());
                            b.extend_from_slice(&((i / 5) as i64).to_le_bytes());
                            Some(b)
                        })
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::decimal(76, 0),
                Column::fixed(
                    SqlType::decimal(76, 0),
                    &(0..n)
                        .map(|i| {
                            let mut b = vec![0u8; 32];
                            b[24..32].copy_from_slice(&((i / 5) as i64).to_le_bytes());
                            Some(b)
                        })
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::STRING,
                Column::strings(
                    &(0..n)
                        .map(|i| {
                            if i < 10 {
                                None
                            } else {
                                Some(utf16(&format!("s{:03}", i / 5)))
                            }
                        })
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
        ];
        let id_col = Column::fixed(SqlType::LONG, &id_vals);
        for (ty, col, sym) in types_and_cols {
            let kept = [
                Kept { column: 0, ty, is_output: true },
                Kept { column: 1, ty: SqlType::LONG, is_output: true },
            ];
            let ok = [KeyDesc {
                column: 0,
                ty: ty.code(),
                flags: flags::DESC,
                symbol_count: 0,
            }];
            let calls = [
                CallOver {
                    family: Family::RowNumber,
                    args: &[],
                    result: SqlType::LONG,
                    frame: Frame::RUNNING,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                    order: 0,
                },
                CallOver {
                    family: Family::Rank,
                    args: &[],
                    result: SqlType::LONG,
                    frame: Frame::RUNNING,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                    order: 0,
                },
            ];
            let o_rev = [Order {
                keys: &ok,
                delivered_keys: -1,
                has_exact_peers: false,
            }];
            let o_ref = [Order {
                keys: &ok,
                delivered_keys: 0,
                has_exact_peers: false,
            }];
            let descs_pair = [col.desc(), id_col.desc()];
            let got = run_window_descs(
                &[],
                &kept,
                &o_rev,
                &calls,
                None,
                &descs_pair,
                &[sym, 0],
                n,
                2,
                &mut rng,
                &allocator,
            );
            let exp = run_window_descs(
                &[],
                &kept,
                &o_ref,
                &calls,
                None,
                &descs_pair,
                &[sym, 0],
                n,
                2,
                &mut rng,
                &allocator,
            );
            assert_eq!(got, exp, "reverse borders type {ty:?}");
        }

        // Non-unique SYMBOL (duplicate text "aa" at keys 0 and 1, FLAG_UNIQUE cleared) and absent-dictionary SYMBOL (`sym = 0`).
        let mut non_unique =
            Dictionary::new(["aa", "aa", "bb"].into_iter().map(utf16).collect(), 1);
        non_unique.desc.flags = 0;
        let sym_cells: Vec<Cell> = (0..n)
            .map(|i| {
                let k: i32 = if i < 20 {
                    i32::MIN
                } else if i < 60 {
                    0
                } else if i < 100 {
                    1
                } else {
                    2
                };
                Some(k.to_le_bytes().to_vec())
            })
            .collect();
        let sym_col = Column::fixed(SqlType::SYMBOL, &sym_cells);
        for sym_addr in [non_unique.address(), 0u64] {
            let kept = [
                Kept {
                    column: 0,
                    ty: SqlType::SYMBOL,
                    is_output: sym_addr != 0,
                },
                Kept { column: 1, ty: SqlType::LONG, is_output: true },
            ];
            let ok = [KeyDesc {
                column: 0,
                ty: SqlType::SYMBOL.code(),
                flags: flags::DESC | if sym_addr != 0 { flags::IS_RANKED } else { 0 },
                symbol_count: 0,
            }];
            let calls = [
                CallOver {
                    family: Family::RowNumber,
                    args: &[],
                    result: SqlType::LONG,
                    frame: Frame::RUNNING,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                    order: 0,
                },
                CallOver {
                    family: Family::Rank,
                    args: &[],
                    result: SqlType::LONG,
                    frame: Frame::RUNNING,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                    order: 0,
                },
            ];
            let o_rev = [Order {
                keys: &ok,
                delivered_keys: -1,
                has_exact_peers: false,
            }];
            let o_ref = [Order {
                keys: &ok,
                delivered_keys: 0,
                has_exact_peers: false,
            }];
            let descs_pair = [sym_col.desc(), id_col.desc()];
            let got = run_window_descs(
                &[],
                &kept,
                &o_rev,
                &calls,
                None,
                &descs_pair,
                &[sym_addr, 0],
                n,
                2,
                &mut rng,
                &allocator,
            );
            let exp = run_window_descs(
                &[],
                &kept,
                &o_ref,
                &calls,
                None,
                &descs_pair,
                &[sym_addr, 0],
                n,
                2,
                &mut rng,
                &allocator,
            );
            assert_eq!(got, exp, "reverse symbol sym_addr={sym_addr}");
        }
    }

    // 4) Out-of-order token fallback (`first_token` decreases in partitioned `Storage::Rows` ->
    //    `is_rising == false` -> order 1 with `delivered_keys = -1` and `!finds_partitions` MUST
    //    fall back to full `OrderPlan::Sort` instead of reversing physical `RowBuffer` order!).
    {
        let n = 100usize;
        // Ascending `k = 1..=100` in logical `first_token` order: batch [50..100) has `k = 51..=100`
        // at `first_token = 100`, pushed BEFORE batch [0..50) with `k = 1..=50` at `first_token = 0`.
        let p_vals: Vec<Cell> = (0..n).map(|_| long(0)).collect();
        let k_vals: Vec<Cell> = (0..n).map(|i| long((i + 1) as i64)).collect();
        let col_p = Column::fixed(SqlType::LONG, &p_vals);
        let col_k = Column::fixed(SqlType::LONG, &k_vals);
        let kept = [
            Kept { column: 0, ty: SqlType::LONG, is_output: false },
            Kept { column: 1, ty: SqlType::LONG, is_output: true },
        ];
        let ok0 = [KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        }];
        let ok1 = [KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: flags::DESC,
            symbol_count: 0,
        }];
        let orders = [
            Order {
                keys: &ok0,
                delivered_keys: 0,
                has_exact_peers: false,
            },
            Order {
                keys: &ok1,
                delivered_keys: -1,
                has_exact_peers: false,
            },
        ];
        let calls = [
            CallOver {
                family: Family::RowNumber,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::RowNumber,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 1,
            },
        ];
        let spec = Arc::new_in(
            WindowSpec::new(
                &[(0, SqlType::LONG)],
                &kept,
                &orders,
                &calls,
                None,
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        );
        let exec = WindowExecution::new(Arc::clone(&spec), n as u64, 0, &allocator).unwrap();
        let mut drv = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        // Push second half with higher token first, then first half with lower token -> non-rising!
        let mut p0 = col_p.desc();
        p0.identity_start = 50;
        let mut k0 = col_k.desc();
        k0.identity_start = 50;
        let in0 = WindowInput {
            columns: &[p0, k0],
            rows: 50,
            first_token: 100,
            lasting: &[0, 0],
            owners: &[],
        };
        unsafe { drv.push(&exec, &in0) }.unwrap();
        let mut p1 = col_p.desc();
        p1.identity_start = 0;
        let mut k1 = col_k.desc();
        k1.identity_start = 0;
        let in1 = WindowInput {
            columns: &[p1, k1],
            rows: 50,
            first_token: 0,
            lasting: &[0, 0],
            owners: &[],
        };
        unsafe { drv.push(&exec, &in1) }.unwrap();
        exec.finish(&mut drv).unwrap();
        evaluate(&exec, &mut [drv], &[0, 0], &mut rng).unwrap();
        let mut reader = WindowReader::new(Arc::clone(&spec), &[1, 2, 3], &allocator).unwrap();
        let mut out = RowBatch::new(&allocator);
        let mut rows_out = Vec::new();
        for p in 0..exec.parts().unwrap() {
            reader.begin(&exec, p).unwrap();
            loop {
                let pr = reader.next(&exec, &mut out).unwrap();
                rows_out.extend(read(out.columns(), out.rows()));
                if pr != Progress::HasOutput {
                    break;
                }
            }
        }
        assert_eq!(rows_out.len(), n);
        for row in &rows_out {
            let k = i64::from_le_bytes(row[0].as_deref().unwrap().try_into().unwrap());
            let rn_asc = i64::from_le_bytes(row[1].as_deref().unwrap().try_into().unwrap());
            let rn_desc = i64::from_le_bytes(row[2].as_deref().unwrap().try_into().unwrap());
            assert_eq!(rn_asc, k);
            // Keys are 1..=100; DESC rank of key `k` is `101 - k`.
            assert_eq!(rn_desc, (n as i64 + 1) - k);
        }
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t213b_prefix_large_run_partitioned_oom_and_all_fast_suffix_types() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());

    // 1) Partitioned LargeRunSort: 10,000 tied rows in a single partition (`Storage::Rows`, > 8,192).
    {
        let n = 10_000usize;
        let p_vals: Vec<Cell> = (0..n)
            .map(|i| long(if i < 9_500 { 1 } else { 2 }))
            .collect();
        let k1_vals: Vec<Cell> = (0..n).map(|_| long(42)).collect();
        let s_vals: Vec<Cell> = (0..n).map(|i| long(((i * 7919) % 1009) as i64)).collect();
        let id_vals: Vec<Cell> = (0..n).map(|i| long(i as i64)).collect();
        let cols = vec![
            Column::fixed(SqlType::LONG, &p_vals),
            Column::fixed(SqlType::LONG, &k1_vals),
            Column::fixed(SqlType::LONG, &s_vals),
            Column::fixed(SqlType::LONG, &id_vals),
        ];
        let kept = [
            Kept { column: 0, ty: SqlType::LONG, is_output: true },
            Kept { column: 1, ty: SqlType::LONG, is_output: true },
            Kept { column: 2, ty: SqlType::LONG, is_output: true },
            Kept { column: 3, ty: SqlType::LONG, is_output: true },
        ];
        let ok = [
            KeyDesc {
                column: 1,
                ty: SqlType::LONG.code(),
                flags: 0,
                symbol_count: 0,
            },
            KeyDesc {
                column: 2,
                ty: SqlType::LONG.code(),
                flags: flags::DESC,
                symbol_count: 0,
            },
        ];
        let calls = [
            CallOver {
                family: Family::RowNumber,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Rank,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
        ];
        let o_pfx = [Order {
            keys: &ok,
            delivered_keys: 1,
            has_exact_peers: false,
        }];
        let o_ref = [Order {
            keys: &ok,
            delivered_keys: 0,
            has_exact_peers: false,
        }];
        let got = run_window_spec(
            &[(0, SqlType::LONG)],
            &kept,
            &o_pfx,
            &calls,
            None,
            &cols,
            &[0; 4],
            n,
            4,
            &mut rng,
            &allocator,
        );
        let exp = run_window_spec(
            &[(0, SqlType::LONG)],
            &kept,
            &o_ref,
            &calls,
            None,
            &cols,
            &[0; 4],
            n,
            4,
            &mut rng,
            &allocator,
        );
        assert_eq!(
            got, exp,
            "partitioned LargeRunSort (>8,192 tied rows) mismatch"
        );

        // 2) LargeRunSort OOM under tight memory limits: push/finish succeed with no limit, then
        //    step round 0 (spread/number) before imposing tight headroom so OOM strikes inside
        //    LargeRunSort itself, verifying error propagation and zero leaks.
        let mut hit_large_sort_oom = false;
        for delta in [8 * 1024usize, 32 * 1024, 64 * 1024, 128 * 1024, 256 * 1024] {
            let tas_oom = TestAllocatorState::new();
            let a = tas_oom.allocator();
            let spec = Arc::new_in(
                WindowSpec::new(&[(0, SqlType::LONG)], &kept, &o_pfx, &calls, None, &a).unwrap(),
                a.clone(),
            );
            let exec = WindowExecution::new(Arc::clone(&spec), n as u64, 0, &a).unwrap();
            let mut drv = WindowDriver::new(Arc::clone(&spec), &a).unwrap();
            let descs: Vec<ColumnDesc> = cols.iter().map(|c| c.desc()).collect();
            for start in (0..n).step_by(1024) {
                let chunk = 1024.min(n - start);
                let mut d = descs.clone();
                for col in &mut d {
                    col.identity_start = start as i32;
                }
                let input = WindowInput {
                    columns: &d,
                    rows: chunk,
                    first_token: start as u64,
                    lasting: &[0; 4],
                    owners: &[],
                };
                unsafe { drv.push(&exec, &input) }.unwrap();
            }
            exec.finish(&mut drv).unwrap();
            // Run round 0 (Begin -> Number) with no limit so the limit strikes inside Reorder/LargeRunSort.
            let r0_parts = unsafe { exec.next_round(&[0; 4]) }.unwrap();
            assert!(r0_parts > 0, "expected round 0 parts before LargeRunSort");
            for part in 0..r0_parts {
                unsafe { exec.run(&mut drv, part) }.unwrap();
            }
            let baseline = tas_oom.rss_mem_used();
            tas_oom.set_mem_rss_limit(baseline + delta);
            let res: KernelResult<()> = (|| loop {
                let parts = unsafe { exec.next_round(&[0; 4]) }?;
                if parts == 0 {
                    return Ok(());
                }
                for part in 0..parts {
                    unsafe { exec.run(&mut drv, part) }?;
                }
            })();
            if res.is_err() {
                hit_large_sort_oom = true;
            }
            drop(drv);
            drop(exec);
            drop(spec);
            assert_eq!(
                tas_oom.rss_mem_used(),
                0,
                "leaked on LargeRunSort OOM delta={delta}"
            );
        }
        assert!(
            hit_large_sort_oom,
            "expected at least one headroom delta to trigger OOM inside LargeRunSort"
        );
    }

    // 3) FastSuffix across BOOLEAN, BYTE, DECIMAL8, SHORT, DECIMAL16, CHAR, INT, DECIMAL32, IPV4,
    //    FLOAT, PLUS unranked SYMBOL (`flags = 0`) sorting by TEXT rather than raw key ID (Finding #15).
    {
        let n = 200usize;
        let k1_vals: Vec<Cell> = (0..n).map(|i| long((i / 25) as i64)).collect();
        let k1_col = Column::fixed(SqlType::LONG, &k1_vals);
        // Out-of-alphabetical-order symbol dictionary: key 0 = "zebra", key 1 = "apple", key 2 = "mango".
        // Unranked SYMBOL (`flags = 0`) MUST sort by text ("apple" < "mango" < "zebra"), NOT by i32 key!
        let sym_dict = Dictionary::new(
            ["zebra", "apple", "mango"].into_iter().map(utf16).collect(),
            1,
        );
        let suffix_cases: Vec<(SqlType, Column, u64)> = vec![
            (
                SqlType::BOOLEAN,
                Column::fixed(
                    SqlType::BOOLEAN,
                    &(0..n)
                        .map(|i| Some(vec![((i * 7) % 2) as u8]))
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::BYTE,
                Column::fixed(
                    SqlType::BYTE,
                    &(0..n)
                        .map(|i| Some(vec![(((i * 37) % 256) as i8) as u8]))
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::decimal(2, 0),
                Column::fixed(
                    SqlType::decimal(2, 0),
                    &(0..n)
                        .map(|i| Some(vec![(((i * 29) % 199) as i32 - 99) as i8 as u8]))
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::SHORT,
                Column::fixed(
                    SqlType::SHORT,
                    &(0..n)
                        .map(|i| {
                            Some(
                                ((((i * 251) % 60_000) as i32 - 30_000) as i16)
                                    .to_le_bytes()
                                    .to_vec(),
                            )
                        })
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::decimal(4, 0),
                Column::fixed(
                    SqlType::decimal(4, 0),
                    &(0..n)
                        .map(|i| {
                            Some(
                                ((((i * 197) % 19_999) as i32 - 9_999) as i16)
                                    .to_le_bytes()
                                    .to_vec(),
                            )
                        })
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::CHAR,
                Column::fixed(
                    SqlType::CHAR,
                    &(0..n)
                        .map(|i| Some((((i * 53) % 500) as u16).to_le_bytes().to_vec()))
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::INT,
                Column::fixed(
                    SqlType::INT,
                    &(0..n)
                        .map(|i| {
                            let v = if i % 11 == 0 {
                                i32::MIN
                            } else {
                                ((i * 997) % 10_000) as i32 - 5_000
                            };
                            Some(v.to_le_bytes().to_vec())
                        })
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::decimal(9, 0),
                Column::fixed(
                    SqlType::decimal(9, 0),
                    &(0..n)
                        .map(|i| Some((((i * 997) % 10_000) as i32 - 5_000).to_le_bytes().to_vec()))
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::IPV4,
                Column::fixed(
                    SqlType::IPV4,
                    &(0..n)
                        .map(|i| {
                            Some(
                                (0x8000_0000u32.wrapping_add((i * 131) as u32))
                                    .to_le_bytes()
                                    .to_vec(),
                            )
                        })
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::FLOAT,
                Column::fixed(
                    SqlType::FLOAT,
                    &(0..n)
                        .map(|i| {
                            let v: f32 = match i % 13 {
                                0 => f32::NAN,
                                1 => f32::INFINITY,
                                2 => f32::NEG_INFINITY,
                                3 => -0.0,
                                4 => 0.0,
                                _ => ((i * 31) % 41) as f32 - 20.0,
                            };
                            Some(v.to_le_bytes().to_vec())
                        })
                        .collect::<Vec<_>>(),
                ),
                0,
            ),
            (
                SqlType::SYMBOL,
                Column::fixed(
                    SqlType::SYMBOL,
                    &(0..n)
                        .map(|i| {
                            let k = if i % 9 == 0 { i32::MIN } else { (i % 3) as i32 };
                            Some(k.to_le_bytes().to_vec())
                        })
                        .collect::<Vec<_>>(),
                ),
                sym_dict.address(),
            ),
        ];
        for (ty, col, sym) in suffix_cases {
            let kept = [
                Kept { column: 0, ty: SqlType::LONG, is_output: true },
                Kept { column: 1, ty, is_output: true },
            ];
            for s_flag in [0i32, flags::DESC] {
                let ok = [
                    KeyDesc {
                        column: 0,
                        ty: SqlType::LONG.code(),
                        flags: 0,
                        symbol_count: 0,
                    },
                    KeyDesc {
                        column: 1,
                        ty: ty.code(),
                        flags: s_flag,
                        symbol_count: 0,
                    },
                ];
                let calls = [
                    CallOver {
                        family: Family::RowNumber,
                        args: &[],
                        result: SqlType::LONG,
                        frame: Frame::RUNNING,
                        is_ignoring_nulls: false,
                        params: &[],
                        position: 0,
                        order: 0,
                    },
                    CallOver {
                        family: Family::Rank,
                        args: &[],
                        result: SqlType::LONG,
                        frame: Frame::RUNNING,
                        is_ignoring_nulls: false,
                        params: &[],
                        position: 0,
                        order: 0,
                    },
                ];
                let o_pfx = [Order {
                    keys: &ok,
                    delivered_keys: 1,
                    has_exact_peers: false,
                }];
                let o_ref = [Order {
                    keys: &ok,
                    delivered_keys: 0,
                    has_exact_peers: false,
                }];
                let descs_pair = [k1_col.desc(), col.desc()];
                let got = run_window_descs(
                    &[],
                    &kept,
                    &o_pfx,
                    &calls,
                    None,
                    &descs_pair,
                    &[0, sym],
                    n,
                    2,
                    &mut rng,
                    &allocator,
                );
                let exp = run_window_descs(
                    &[],
                    &kept,
                    &o_ref,
                    &calls,
                    None,
                    &descs_pair,
                    &[0, sym],
                    n,
                    2,
                    &mut rng,
                    &allocator,
                );
                assert_eq!(got, exp, "FastSuffix type={ty:?} desc={s_flag}");
                if ty == SqlType::SYMBOL {
                    // Independent text-order oracle: dictionary maps 0->"zebra", 1->"apple", 2->"mango".
                    // ASC: NULL < "apple" (key 1) < "mango" (key 2) < "zebra" (key 0); DESC reverses.
                    let text_ord = |i: usize| -> u8 {
                        let asc = if i.is_multiple_of(9) {
                            0u8
                        } else {
                            match i % 3 {
                                1 => 1, // "apple"
                                2 => 2, // "mango"
                                _ => 3, // "zebra"
                            }
                        };
                        if s_flag == flags::DESC {
                            3 - asc
                        } else {
                            asc
                        }
                    };
                    let mut perm: Vec<usize> = (0..n).collect();
                    perm.sort_by_key(|&i| (i / 25, text_ord(i), i));
                    let mut exp_rn = vec![0i64; n];
                    let mut exp_rk = vec![0i64; n];
                    let mut peer_start = 0usize;
                    for (pos, &row_idx) in perm.iter().enumerate() {
                        if pos > 0 {
                            let prev = perm[pos - 1];
                            if (row_idx / 25, text_ord(row_idx)) != (prev / 25, text_ord(prev)) {
                                peer_start = pos;
                            }
                        }
                        exp_rn[row_idx] = (pos + 1) as i64;
                        exp_rk[row_idx] = (peer_start + 1) as i64;
                    }
                    for i in 0..n {
                        let got_rn =
                            i64::from_le_bytes(got[i][2].as_deref().unwrap().try_into().unwrap());
                        let got_rk =
                            i64::from_le_bytes(got[i][3].as_deref().unwrap().try_into().unwrap());
                        assert_eq!(got_rn, exp_rn[i], "SYMBOL text rn row={i} desc={s_flag}");
                        assert_eq!(got_rk, exp_rk[i], "SYMBOL text rk row={i} desc={s_flag}");
                    }
                }
            }
        }
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t213c_shared_sort_exact_float_mismatch_unsharable_and_unused_orders() {
    use crate::kernel::window::create::Call;

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());

    // 1) `Call::is_tie_order_insensitive` guards every unsharable family.
    let unsharable_whole = [
        (Family::Group, SqlType::LONG),
        (Family::Ksum, SqlType::DOUBLE),
        (Family::Avg, SqlType::DOUBLE),
        (Family::Min, SqlType::DOUBLE),
        (Family::VarPop, SqlType::DOUBLE),
        (Family::VarSamp, SqlType::DOUBLE),
        (Family::StddevPop, SqlType::DOUBLE),
        (Family::StddevSamp, SqlType::DOUBLE),
        (Family::CovarPop, SqlType::DOUBLE),
        (Family::CovarSamp, SqlType::DOUBLE),
        (Family::Corr, SqlType::DOUBLE),
    ];
    for (family, arg_ty) in unsharable_whole {
        let args = [arg_ty, arg_ty];
        let c = Call {
            family,
            args: &args,
            result: SqlType::DOUBLE,
            frame: Frame::WHOLE,
            is_partitioned: false,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
        };
        assert!(
            !c.is_tie_order_insensitive(),
            "{family:?}({arg_ty:?}) must NOT share a finer sort"
        );
    }

    // 2) `has_exact_peers: true` on FLOAT and DOUBLE with NaN, +Inf, -Inf, -0.0, 0.0 (Finding #16):
    //    guest MUST NOT share host sort!
    {
        let n = 120usize;
        let f_vals: Vec<Cell> = (0..n)
            .map(|i| {
                let v: f64 = match i % 6 {
                    0 => f64::NAN,
                    1 => f64::INFINITY,
                    2 => f64::NEG_INFINITY,
                    3 => -0.0,
                    4 => 0.0,
                    _ => 1.5,
                };
                Some(v.to_le_bytes().to_vec())
            })
            .collect();
        let id_vals: Vec<Cell> = (0..n).map(|i| long((n - i) as i64)).collect();
        let cols = vec![
            Column::fixed(SqlType::DOUBLE, &f_vals),
            Column::fixed(SqlType::LONG, &id_vals),
        ];
        let kept = [
            Kept { column: 0, ty: SqlType::DOUBLE, is_output: true },
            Kept { column: 1, ty: SqlType::LONG, is_output: true },
        ];
        let k_guest = [KeyDesc {
            column: 0,
            ty: SqlType::DOUBLE.code(),
            flags: 0,
            symbol_count: 0,
        }];
        let k_host = [
            KeyDesc {
                column: 0,
                ty: SqlType::DOUBLE.code(),
                flags: 0,
                symbol_count: 0,
            },
            KeyDesc {
                column: 1,
                ty: SqlType::LONG.code(),
                flags: 0,
                symbol_count: 0,
            },
        ];
        let orders_exact = [
            Order {
                keys: &k_guest,
                delivered_keys: 0,
                has_exact_peers: true,
            },
            Order {
                keys: &k_host,
                delivered_keys: 0,
                has_exact_peers: false,
            },
        ];
        let calls = [
            CallOver {
                family: Family::Rank,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::DenseRank,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::RowNumber,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 1,
            },
        ];
        let spec = WindowSpec::new(&[], &kept, &orders_exact, &calls, None, &allocator).unwrap();
        assert!(
            spec.orders[0].shared_with.is_none(),
            "has_exact_peers FLOAT/DOUBLE guest must NOT share host sort"
        );
        let got = run_window_spec(
            &[],
            &kept,
            &orders_exact,
            &calls,
            None,
            &cols,
            &[0, 0],
            n,
            2,
            &mut rng,
            &allocator,
        );
        // Compare against running the guest call alone.
        let exp_guest = run_window_spec(
            &[],
            &kept,
            &[orders_exact[0]],
            &calls[..2],
            None,
            &cols,
            &[0, 0],
            n,
            2,
            &mut rng,
            &allocator,
        );
        for i in 0..n {
            assert_eq!(got[i][2], exp_guest[i][2], "RANK mismatch row {i}");
            assert_eq!(got[i][3], exp_guest[i][3], "DENSE_RANK mismatch row {i}");
        }
    }

    // 3) Direction mismatch & NULL-order mismatch non-sharing + guest sharing Reverse/Prefix host
    //    + unused order in `WindowSpec` (Finding #17).
    {
        let n = 180usize;
        let k0_vals: Vec<Cell> = (0..n).map(|i| long((i / 6) as i64)).collect();
        let k1_vals: Vec<Cell> = (0..n).map(|i| long(((i * 7) % 13) as i64)).collect();
        let cols = vec![
            Column::fixed(SqlType::LONG, &k0_vals),
            Column::fixed(SqlType::LONG, &k1_vals),
        ];
        let kept = [
            Kept { column: 0, ty: SqlType::LONG, is_output: true },
            Kept { column: 1, ty: SqlType::LONG, is_output: true },
        ];
        let k0_asc = [KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        }];
        let k0_desc = [KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            flags: flags::DESC,
            symbol_count: 0,
        }];
        let k0_nf = [KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            flags: flags::HAS_NULL_ORDER | flags::NULLS_FIRST,
            symbol_count: 0,
        }];
        let k0_k1_asc = [
            KeyDesc {
                column: 0,
                ty: SqlType::LONG.code(),
                flags: 0,
                symbol_count: 0,
            },
            KeyDesc {
                column: 1,
                ty: SqlType::LONG.code(),
                flags: 0,
                symbol_count: 0,
            },
        ];
        let k0_k1_desc = [
            KeyDesc {
                column: 0,
                ty: SqlType::LONG.code(),
                flags: flags::DESC,
                symbol_count: 0,
            },
            KeyDesc {
                column: 1,
                ty: SqlType::LONG.code(),
                flags: flags::DESC,
                symbol_count: 0,
            },
        ];
        // Direction mismatch & NULL-order mismatch must NOT share.
        let o_mismatch = [
            Order {
                keys: &k0_desc,
                delivered_keys: 0,
                has_exact_peers: false,
            },
            Order {
                keys: &k0_nf,
                delivered_keys: 0,
                has_exact_peers: false,
            },
            Order {
                keys: &k0_k1_asc,
                delivered_keys: 0,
                has_exact_peers: false,
            },
        ];
        let c_mismatch = [
            CallOver {
                family: Family::Rank,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Rank,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 1,
            },
            CallOver {
                family: Family::RowNumber,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 2,
            },
        ];
        let spec_mm =
            WindowSpec::new(&[], &kept, &o_mismatch, &c_mismatch, None, &allocator).unwrap();
        assert!(spec_mm.orders[0].shared_with.is_none());
        assert!(spec_mm.orders[1].shared_with.is_none());

        // Guest sharing Prefix host (order 1 has `delivered_keys: 1`, order 0 shares order 1) +
        // unused order 2 in `WindowSpec` (Finding #17).
        let o_pfx_share = [
            Order {
                keys: &k0_asc,
                delivered_keys: 0,
                has_exact_peers: false,
            },
            Order {
                keys: &k0_k1_asc,
                delivered_keys: 1,
                has_exact_peers: false,
            },
            Order {
                keys: &k0_desc,
                delivered_keys: 0,
                has_exact_peers: false,
            }, // UNUSED!
        ];
        let c_pfx_share = [
            CallOver {
                family: Family::Rank,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::RowNumber,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 1,
            },
        ];
        let spec_ps =
            WindowSpec::new(&[], &kept, &o_pfx_share, &c_pfx_share, None, &allocator).unwrap();
        assert_eq!(spec_ps.orders[0].shared_with, Some(1));
        assert!(
            !spec_ps.order_runs.contains(&2),
            "unused order 2 must not be in order_runs"
        );
        let got_ps = run_window_spec(
            &[],
            &kept,
            &o_pfx_share,
            &c_pfx_share,
            None,
            &cols,
            &[0, 0],
            n,
            2,
            &mut rng,
            &allocator,
        );
        let o_pfx_ref = [
            Order {
                keys: &k0_asc,
                delivered_keys: 0,
                has_exact_peers: false,
            },
            Order {
                keys: &k0_k1_asc,
                delivered_keys: 0,
                has_exact_peers: false,
            },
        ];
        let exp_ps = run_window_spec(
            &[],
            &kept,
            &o_pfx_ref,
            &c_pfx_share,
            None,
            &cols,
            &[0, 0],
            n,
            2,
            &mut rng,
            &allocator,
        );
        assert_eq!(got_ps, exp_ps);

        // Guest sharing Reverse host: order 1 is `(k0 DESC, k1 DESC)` with `delivered_keys: -2`
        // (build monotonic `(k0, k1)` so reverse is valid!).
        let k1_mono: Vec<Cell> = (0..n).map(|i| long((i / 2) as i64)).collect();
        let cols_mono = vec![
            Column::fixed(SqlType::LONG, &k0_vals),
            Column::fixed(SqlType::LONG, &k1_mono),
        ];
        let o_rev_share = [
            Order {
                keys: &k0_desc,
                delivered_keys: 0,
                has_exact_peers: false,
            },
            Order {
                keys: &k0_k1_desc,
                delivered_keys: -2,
                has_exact_peers: false,
            },
        ];
        let spec_rs =
            WindowSpec::new(&[], &kept, &o_rev_share, &c_pfx_share, None, &allocator).unwrap();
        assert_eq!(spec_rs.orders[0].shared_with, Some(1));
        let got_rs = run_window_spec(
            &[],
            &kept,
            &o_rev_share,
            &c_pfx_share,
            None,
            &cols_mono,
            &[0, 0],
            n,
            2,
            &mut rng,
            &allocator,
        );
        let o_rev_ref = [
            Order {
                keys: &k0_desc,
                delivered_keys: 0,
                has_exact_peers: false,
            },
            Order {
                keys: &k0_k1_desc,
                delivered_keys: 0,
                has_exact_peers: false,
            },
        ];
        let exp_rs = run_window_spec(
            &[],
            &kept,
            &o_rev_ref,
            &c_pfx_share,
            None,
            &cols_mono,
            &[0, 0],
            n,
            2,
            &mut rng,
            &allocator,
        );
        assert_eq!(got_rs, exp_rs);
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn f4_few_partitions_multi_task_translate_sweep() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());
    // 20,000 rows (> 2 * TASK = 16,384) across 4 drivers so multi-task `translate` runs on every count.
    let n = 20_000usize;
    let ts_vals: Vec<Cell> = (0..n).map(|i| long(i as i64)).collect();
    let v_vals: Vec<Cell> = (0..n)
        .map(|i| Some((((i * 31) % 97) as f64).to_le_bytes().to_vec()))
        .collect();
    let ts_col = Column::fixed(SqlType::LONG, &ts_vals);
    let v_col = Column::fixed(SqlType::DOUBLE, &v_vals);

    for &parts in &[1usize, 2, 3, 4, 15, 16, 17, 32] {
        let p_vals: Vec<Cell> = (0..n).map(|i| long(((i * 13) % parts) as i64)).collect();
        let p_col = Column::fixed(SqlType::LONG, &p_vals);
        let descs = [p_col.desc(), ts_col.desc(), v_col.desc()];
        let kept = [
            Kept { column: 0, ty: SqlType::LONG, is_output: true },
            Kept { column: 1, ty: SqlType::LONG, is_output: true },
            Kept { column: 2, ty: SqlType::DOUBLE, is_output: true },
        ];
        let ok = [KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        }];
        let orders = [Order {
            keys: &ok,
            delivered_keys: 1,
            has_exact_peers: false,
        }];
        let calls = [
            CallOver {
                family: Family::Sum,
                args: &[2],
                result: SqlType::DOUBLE,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::RowNumber,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
        ];
        let got = run_window_descs(
            &[(0, SqlType::LONG)],
            &kept,
            &orders,
            &calls,
            None,
            &descs,
            &[0, 0, 0],
            n,
            4,
            &mut rng,
            &allocator,
        );
        assert_eq!(got.len(), n);
        let mut running_sum = vec![0.0f64; parts];
        let mut running_rn = vec![0i64; parts];
        for (i, row) in got.iter().enumerate() {
            let p = (i * 13) % parts;
            let v = ((i * 31) % 97) as f64;
            running_sum[p] += v;
            running_rn[p] += 1;
            let got_sum = f64::from_le_bytes(row[3].as_deref().unwrap().try_into().unwrap());
            let got_rn = i64::from_le_bytes(row[4].as_deref().unwrap().try_into().unwrap());
            assert_eq!(got_sum, running_sum[p], "parts={parts} row={i} sum");
            assert_eq!(got_rn, running_rn[p], "parts={parts} row={i} rn");
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn dict_layout_passthrough_and_read_columns() {
    use crate::kernel::expr::input::VARCHAR_ASCII;
    use crate::kernel::row_store::ColumnReader;
    use crate::kernel::simd::Tier;

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());

    let rows = 8usize;
    let part_strings = ["p0", "p1"];
    let part_aux: Vec<[u64; 2]> = part_strings
        .iter()
        .map(|s| {
            [
                ((s.len() as u64) << 4) | VARCHAR_ASCII | 1,
                s.as_ptr() as u64,
            ]
        })
        .collect();
    let part_codes = [0i32, 0, 1, 1, 0, 1, 0, 1];

    let v_strings = ["alpha", "beta_long_payload", "gamma"];
    let v_aux: Vec<[u64; 2]> = v_strings
        .iter()
        .map(|s| {
            [
                ((s.len() as u64) << 4) | VARCHAR_ASCII | 1,
                s.as_ptr() as u64,
            ]
        })
        .collect();
    let v_codes = [0i32, -1, 1, 2, 1, 0, 2, -1];

    let l_aux = [10i64, 20, 30];
    let d_aux = [10.0f64, 20.0, 30.0];
    let l_codes = [0i32, 1, 2, -1, 2, 0, 1, 2];

    const PART_DICT_ID: u64 = 0xCAFE_0001;
    const PASS_V_DICT_ID: u64 = 0xCAFE_0002;
    const PASS_L_DICT_ID: u64 = 0xCAFE_0003;
    const READ_V_DICT_ID: u64 = 0xCAFE_0004;
    const READ_D_DICT_ID: u64 = 0xCAFE_0005;

    let part_desc = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::VARCHAR.code(),
        data: part_codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&part_codes) as u64,
        aux: part_aux.as_ptr() as u64,
        aux_size: std::mem::size_of_val(part_aux.as_slice()) as u64,
        identity_step: 1,
        symbols: PART_DICT_ID,
        ..ColumnDesc::default()
    };
    let pass_v_desc = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::VARCHAR.code(),
        data: v_codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&v_codes) as u64,
        aux: v_aux.as_ptr() as u64,
        aux_size: std::mem::size_of_val(v_aux.as_slice()) as u64,
        identity_step: 1,
        symbols: PASS_V_DICT_ID,
        ..ColumnDesc::default()
    };
    let pass_l_desc = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::LONG.code(),
        data: l_codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&l_codes) as u64,
        aux: l_aux.as_ptr() as u64,
        aux_size: std::mem::size_of_val(&l_aux) as u64,
        identity_step: 1,
        symbols: PASS_L_DICT_ID,
        ..ColumnDesc::default()
    };
    let read_v_desc = ColumnDesc { symbols: READ_V_DICT_ID, ..pass_v_desc };
    let read_d_desc = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::DOUBLE.code(),
        data: l_codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&l_codes) as u64,
        aux: d_aux.as_ptr() as u64,
        aux_size: std::mem::size_of_val(&d_aux) as u64,
        identity_step: 1,
        symbols: READ_D_DICT_ID,
        ..ColumnDesc::default()
    };

    // Test both lasting (`is_lasting = 1`) and non-lasting (`is_lasting = 0`) inputs.
    for is_lasting in [true, false] {
        // Col 0: partition key VARCHAR DICT
        // Col 1: pass-through VARCHAR DICT
        // Col 2: pass-through LONG DICT
        // Col 3: read VARCHAR DICT (COUNT + output)
        // Col 4: read DOUBLE DICT (SUM + output)
        let kept = [
            Kept { column: 1, ty: SqlType::VARCHAR, is_output: true },
            Kept { column: 2, ty: SqlType::LONG, is_output: true },
            Kept { column: 3, ty: SqlType::VARCHAR, is_output: true },
            Kept { column: 4, ty: SqlType::DOUBLE, is_output: true },
        ];
        let calls = [
            CallOver {
                family: Family::Count,
                args: &[2],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Sum,
                args: &[3],
                result: SqlType::DOUBLE,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 1,
                order: 0,
            },
        ];
        let order = Order {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let spec = Arc::new_in(
            WindowSpec::new(
                &[(0, SqlType::VARCHAR)],
                &kept,
                &[order],
                &calls,
                None,
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        );
        let exec = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
        let mut driver = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let descs = [
            part_desc,
            pass_v_desc,
            pass_l_desc,
            read_v_desc,
            read_d_desc,
        ];
        let lasting = [is_lasting as u8; 5];
        let input = WindowInput {
            columns: &descs,
            rows,
            first_token: 0,
            lasting: &lasting,
            owners: &[],
        };
        unsafe { driver.push(&exec, &input) }.unwrap();
        exec.finish(&mut driver).unwrap();
        evaluate(&exec, &mut [driver], &[0; 5], &mut rng).unwrap();

        let mut reader =
            WindowReader::new(Arc::clone(&spec), &[0, 1, 2, 3, 4, 5], &allocator).unwrap();
        let mut batch = RowBatch::new(&allocator);
        reader.begin(&exec, 0).unwrap();
        reader.next(&exec, &mut batch).unwrap();
        assert_eq!(batch.rows(), rows);

        let cols = batch.columns();
        if is_lasting {
            // Pass-through lasting DICT columns MUST preserve layout::DICT and their dict_id!
            assert_eq!(cols[0].layout, layout::DICT);
            assert_eq!(cols[0].symbols, PASS_V_DICT_ID);
            assert_eq!(cols[1].layout, layout::DICT);
            assert_eq!(cols[1].symbols, PASS_L_DICT_ID);
            // Read DICT columns must NOT be kept as `layout::DICT` in-place via `is_run`!
            assert_ne!(cols[2].layout, layout::DICT);
            assert_ne!(cols[3].layout, layout::DICT);
        }

        // Read every emitted column back via `ColumnReader` and assert exact values!
        let mut r_pv = ColumnReader::new(SqlType::VARCHAR, &allocator).unwrap();
        let mut r_pl = ColumnReader::new(SqlType::LONG, &allocator).unwrap();
        let mut r_rv = ColumnReader::new(SqlType::VARCHAR, &allocator).unwrap();
        let mut r_rd = ColumnReader::new(SqlType::DOUBLE, &allocator).unwrap();
        let mut r_cnt = ColumnReader::new(SqlType::LONG, &allocator).unwrap();
        let mut r_sum = ColumnReader::new(SqlType::DOUBLE, &allocator).unwrap();
        unsafe {
            r_pv.read(&cols[0], 0, rows, Tier::detect()).unwrap();
            r_pl.read(&cols[1], 1, rows, Tier::detect()).unwrap();
            r_rv.read(&cols[2], 2, rows, Tier::detect()).unwrap();
            r_rd.read(&cols[3], 3, rows, Tier::detect()).unwrap();
            r_cnt.read(&cols[4], 4, rows, Tier::detect()).unwrap();
            r_sum.read(&cols[5], 5, rows, Tier::detect()).unwrap();
        }
        let view_str = |v: &crate::kernel::expr::view::View| -> Option<String> {
            if v.is_null() {
                None
            } else {
                Some(
                    std::str::from_utf8(unsafe { v.bytes(SqlType::VARCHAR) })
                        .unwrap()
                        .to_string(),
                )
            }
        };
        let pv_views: &[crate::kernel::expr::view::View] = r_pv.vector().values().unwrap();
        let rv_views: &[crate::kernel::expr::view::View] = r_rv.vector().values().unwrap();
        let cnt_vals: &[i64] = r_cnt.vector().values().unwrap();
        let pl_vals: &[i64] = r_pl.vector().values().unwrap();
        let rd_vals: &[f64] = r_rd.vector().values().unwrap();
        let sum_vals: &[f64] = r_sum.vector().values().unwrap();

        let expected_v: Vec<Option<String>> = v_codes
            .iter()
            .map(|&c| (c >= 0).then(|| v_strings[c as usize].to_string()))
            .collect();
        let expected_l: Vec<i64> = l_codes
            .iter()
            .map(|&c| if c < 0 { i64::MIN } else { l_aux[c as usize] })
            .collect();
        let expected_d: Vec<f64> = l_codes
            .iter()
            .map(|&c| if c < 0 { f64::NAN } else { d_aux[c as usize] })
            .collect();
        // Partition "p0": rows [0(alpha,10), 1(NULL,20), 4(beta_long_payload,30), 6(gamma,20)]
        //   running count(v): [1, 1, 2, 3], running sum(d): [10, 30, 60, 80]
        // Partition "p1": rows [2(beta_long_payload,30), 3(gamma,NULL), 5(alpha,10), 7(NULL,30)]
        //   running count(v): [1, 2, 3, 3], running sum(d): [30, 30, 40, 70]
        let expected_cnt = [1i64, 1, 1, 2, 2, 3, 3, 3];
        let expected_sum = [10.0f64, 30.0, 30.0, 30.0, 60.0, 40.0, 80.0, 70.0];
        for i in 0..rows {
            assert_eq!(view_str(&pv_views[i]), expected_v[i], "pass_v row {i}");
            assert_eq!(view_str(&rv_views[i]), expected_v[i], "read_v row {i}");
            assert_eq!(cnt_vals[i], expected_cnt[i], "count_v row {i}");
            assert_eq!(pl_vals[i], expected_l[i], "pass_l row {i}");
            if expected_d[i].is_nan() {
                assert!(rd_vals[i].is_nan(), "read_d row {i}");
            } else {
                assert_eq!(rd_vals[i], expected_d[i], "read_d row {i}");
            }
            assert_eq!(sum_vals[i], expected_sum[i], "sum row {i}");
        }
        drop((
            r_pv, r_pl, r_rv, r_rd, r_cnt, r_sum, batch, reader, exec, spec,
        ));
    }

    // Hostile `(SYMBOL, DICT)` pass-through with `is_lasting = 1` must be rejected (not stored in place).
    {
        let sym_kept = [Kept { column: 0, ty: SqlType::SYMBOL, is_output: true }];
        let calls = [CallOver {
            family: Family::RowNumber,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        }];
        let order = Order {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let spec = Arc::new_in(
            WindowSpec::new(&[], &sym_kept, &[order], &calls, None, &allocator).unwrap(),
            allocator.clone(),
        );
        let exec = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
        let mut driver = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let sym_aux = [0i32];
        let sym_codes = [0i32; 2];
        let hostile = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::SYMBOL.code(),
            data: sym_codes.as_ptr() as u64,
            data_size: 8,
            aux: sym_aux.as_ptr() as u64,
            aux_size: 4,
            identity_step: 1,
            symbols: 0xDEAD_BEEF,
            ..ColumnDesc::default()
        };
        let input = WindowInput {
            columns: &[hostile],
            rows: 2,
            first_token: 0,
            lasting: &[1],
            owners: &[],
        };
        assert!(unsafe { driver.push(&exec, &input) }.is_err());
        drop((driver, exec, spec));
    }

    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn parallel_free_parts_releases_partitioned_and_unpartitioned_window_memory() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let total_rows = 70_000usize;
    let driver_count = 4usize;

    let keys_col: Vec<i64> = (0..total_rows as i64).map(|i| i % 2048).collect();
    let vals_col: Vec<i64> = (0..total_rows as i64).map(|i| i * 3).collect();

    for is_partitioned in [true, false] {
        let keys = if is_partitioned {
            vec![(0u32, SqlType::LONG)]
        } else {
            vec![]
        };
        let kept = [
            Kept { column: 0, ty: SqlType::LONG, is_output: true },
            Kept { column: 1, ty: SqlType::LONG, is_output: true },
        ];
        let order_keys = [KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        }];
        let orders = [Order {
            keys: &order_keys,
            delivered_keys: 0,
            has_exact_peers: false,
        }];
        let calls = [CallOver {
            family: Family::Count,
            args: &[1],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        }];
        let spec = Arc::new_in(
            WindowSpec::new(&keys, &kept, &orders, &calls, None, &allocator).unwrap(),
            allocator.clone(),
        );
        let exec =
            WindowExecution::new(Arc::clone(&spec), total_rows as u64, 0, &allocator).unwrap();

        // Before completion, free_parts and part_bytes report 0.
        assert_eq!(exec.free_parts(), 0);
        assert_eq!(exec.part_bytes(), 0);

        let mut drivers: Vec<_> = (0..driver_count)
            .map(|_| WindowDriver::new(Arc::clone(&spec), &allocator).unwrap())
            .collect();
        let per_driver = total_rows / driver_count;
        for (d, driver) in drivers.iter_mut().enumerate() {
            let start = d * per_driver;
            let end = if d + 1 == driver_count {
                total_rows
            } else {
                start + per_driver
            };
            let mut off = start;
            while off < end {
                let len = (end - off).min(BATCH_ROWS);
                let descs = [
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: keys_col[off..off + len].as_ptr() as u64,
                        data_size: (len * size_of::<i64>()) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: vals_col[off..off + len].as_ptr() as u64,
                        data_size: (len * size_of::<i64>()) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                ];
                let input = WindowInput {
                    columns: &descs,
                    rows: len,
                    first_token: off as u64,
                    lasting: &[0, 0],
                    owners: &[],
                };
                // SAFETY: `descs` point to live slices for the push.
                assert_eq!(
                    unsafe { driver.push(&exec, &input) }.unwrap(),
                    Progress::NeedsInput
                );
                off += len;
            }
            exec.finish(driver).unwrap();
        }
        loop {
            // SAFETY: no SYMBOL columns.
            let tasks = unsafe { exec.next_round(&[0, 0]) }.unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                // SAFETY: each task runs once on an exclusive driver.
                unsafe { exec.run(&mut drivers[task % driver_count], task) }.unwrap();
            }
        }
        drop(drivers);

        let parts = exec.free_parts();
        let bytes_before = exec.part_bytes();
        assert!(
            parts > driver_count,
            "is_partitioned={is_partitioned}: parts={parts}"
        );
        assert!(
            bytes_before > 0,
            "is_partitioned={is_partitioned}: bytes_before={bytes_before}"
        );
        // Out-of-range part must fail.
        // SAFETY: `parts` is out of range.
        assert!(unsafe { exec.free_part(parts) }.is_err());

        // Free all parts concurrently across 4 threads.
        let next = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..driver_count {
                let exec_ref = &exec;
                let next_ref = &next;
                scope.spawn(move || loop {
                    let part = next_ref.fetch_add(1, Relaxed);
                    if part >= parts {
                        break;
                    }
                    // SAFETY: no readers are active and each thread frees distinct parts.
                    unsafe { exec_ref.free_part(part) }.unwrap();
                });
            }
        });

        assert_eq!(
            exec.part_bytes(),
            0,
            "is_partitioned={is_partitioned}: bytes remaining after parallel free"
        );
        // Idempotent second call on part 0 must succeed.
        // SAFETY: no concurrent readers.
        unsafe { exec.free_part(0) }.unwrap();

        drop((exec, spec));
    }

    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn counted_mode_places_free_part_non_mult32_keys_and_exclude_steady_simd() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    // 37 keys: NOT a multiple of PREFIX_SLICE_ALIGN (32), exercising `hist_stride` alignment
    // across parallel slices in `counted.rs`, plus `eval.places` in `part_bytes`/`free_part`,
    // plus `EXCLUDE CURRENT ROW` steady SIMD via `SlideSink` (`StateSink`) on Sum/Count/Max!
    let total_rows = 4_000usize;
    let driver_count = 4usize;
    let keys_col: Vec<i64> = (0..total_rows as i64).map(|i| i % 37).collect();
    let vals_col: Vec<f64> = (0..total_rows as i64)
        .map(|i| ((i % 19) - 9) as f64 * 0.5)
        .collect();
    let ivals_col: Vec<i64> = (0..total_rows as i64).map(|i| (i % 23) - 11).collect();

    let keys = [(0u32, SqlType::LONG)];
    let kept = [
        Kept { column: 0, ty: SqlType::LONG, is_output: true },
        Kept { column: 1, ty: SqlType::DOUBLE, is_output: true },
        Kept { column: 2, ty: SqlType::LONG, is_output: true },
    ];
    let orders = [Order {
        keys: &[],
        delivered_keys: 0,
        has_exact_peers: false,
    }];
    let excl_frame = Frame::rows(
        Bound::preceding(6),
        Bound::following(4),
        Exclusion::CurrentRow,
    )
    .unwrap();
    let calls = [
        CallOver {
            family: Family::Sum,
            args: &[1],
            result: SqlType::DOUBLE,
            frame: excl_frame,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Count,
            args: &[2],
            result: SqlType::LONG,
            frame: excl_frame,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
        CallOver {
            family: Family::Max,
            args: &[2],
            result: SqlType::LONG,
            frame: excl_frame,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        },
    ];
    let spec = Arc::new_in(
        WindowSpec::new(&keys, &kept, &orders, &calls, None, &allocator).unwrap(),
        allocator.clone(),
    );
    let exec = WindowExecution::new(Arc::clone(&spec), total_rows as u64, 0, &allocator).unwrap();
    let mut drivers: Vec<_> = (0..driver_count)
        .map(|_| WindowDriver::new(Arc::clone(&spec), &allocator).unwrap())
        .collect();
    let per_driver = total_rows / driver_count;
    for (d, driver) in drivers.iter_mut().enumerate() {
        let start = d * per_driver;
        let end = if d + 1 == driver_count {
            total_rows
        } else {
            start + per_driver
        };
        let len = end - start;
        let descs = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: keys_col[start..end].as_ptr() as u64,
                data_size: (len * size_of::<i64>()) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::DOUBLE.code(),
                data: vals_col[start..end].as_ptr() as u64,
                data_size: (len * size_of::<f64>()) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: ivals_col[start..end].as_ptr() as u64,
                data_size: (len * size_of::<i64>()) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        let input = WindowInput {
            columns: &descs,
            rows: len,
            first_token: start as u64,
            lasting: &[0, 0, 0],
            owners: &[],
        };
        unsafe { driver.push(&exec, &input) }.unwrap();
        exec.finish(driver).unwrap();
    }
    let mut rng = StdRng::seed_from_u64(42);
    evaluate(&exec, &mut drivers, &[0; 3], &mut rng).unwrap();
    drop(drivers);

    // Read all rows and verify against scalar reference per partition.
    let mut reader = WindowReader::new(Arc::clone(&spec), &[0, 1, 2, 3, 4, 5], &allocator).unwrap();
    let mut batch = RowBatch::new(&allocator);
    let mut got = Vec::with_capacity(total_rows);
    for p in 0..exec.parts().unwrap() {
        reader.begin(&exec, p).unwrap();
        loop {
            let prog = reader.next(&exec, &mut batch).unwrap();
            got.extend(read(batch.columns(), batch.rows()));
            if prog != Progress::HasOutput {
                break;
            }
        }
    }
    assert_eq!(got.len(), total_rows);

    let mut per_key: Vec<Vec<usize>> = vec![Vec::new(); 37];
    for (i, &k) in keys_col.iter().enumerate() {
        per_key[k as usize].push(i);
    }
    for part in &per_key {
        for (pos, &row_idx) in part.iter().enumerate() {
            let lo = pos.saturating_sub(6);
            let hi = (pos + 5).min(part.len());
            let mut sum = 0.0f64;
            let mut cnt = 0i64;
            let mut max_v = i64::MIN;
            for j in lo..hi {
                if j == pos {
                    continue;
                }
                sum += vals_col[part[j]];
                cnt += 1;
                max_v = max_v.max(ivals_col[part[j]]);
            }
            assert_eq!(got[row_idx][3], Some(sum.to_le_bytes().to_vec()));
            assert_eq!(got[row_idx][4], long(cnt));
            assert_eq!(got[row_idx][5], long(max_v));
        }
    }

    // Verify `eval.places` is included in `part_bytes` and fully released by `free_part`.
    let parts = exec.free_parts();
    assert!(exec.part_bytes() >= total_rows * size_of::<u32>());
    for p in 0..parts {
        unsafe { exec.free_part(p) }.unwrap();
    }
    assert_eq!(exec.part_bytes(), 0);
    drop((reader, batch, exec, spec));
    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn is_total_floating_point_sum_is_deterministic_across_driver_finish_orders() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let driver_count = 4usize;
    // Non-associative IEEE-754 values per driver: merging drivers in different orders would
    // produce different rounding bits unless `Spreading::new` sorts `collected` deterministically.
    let driver_vals: [[f64; 4]; 4] = [
        [1e16, 0.3, 1.0, 0.7],
        [-1e16, 0.1, 0.2, 0.3],
        [0.125, 1.0 / 3.0, 1.0 / 7.0, 0.9],
        [1e15, -1e15, 0.1111111111111111, 0.2222222222222222],
    ];
    let run_order = |finish_order: [usize; 4]| -> Vec<u64> {
        let keys = [(0u32, SqlType::LONG)];
        let kept = [
            Kept { column: 0, ty: SqlType::LONG, is_output: false },
            Kept { column: 1, ty: SqlType::DOUBLE, is_output: false },
        ];
        let orders = [Order {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        }];
        let calls = [CallOver {
            family: Family::Sum,
            args: &[1],
            result: SqlType::DOUBLE,
            frame: Frame::WHOLE,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        }];
        let spec = Arc::new_in(
            WindowSpec::new(&keys, &kept, &orders, &calls, None, &allocator).unwrap(),
            allocator.clone(),
        );
        let exec = WindowExecution::new(Arc::clone(&spec), 16, 0, &allocator).unwrap();
        let mut drivers: Vec<_> = (0..driver_count)
            .map(|_| WindowDriver::new(Arc::clone(&spec), &allocator).unwrap())
            .collect();
        let ks = [7i64; 4];
        for (d, driver) in drivers.iter_mut().enumerate() {
            let descs = [
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: ks.as_ptr() as u64,
                    data_size: (4 * size_of::<i64>()) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::DOUBLE.code(),
                    data: driver_vals[d].as_ptr() as u64,
                    data_size: (4 * size_of::<f64>()) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
            ];
            let input = WindowInput {
                columns: &descs,
                rows: 4,
                first_token: (d * 4) as u64,
                lasting: &[0, 0],
                owners: &[],
            };
            unsafe { driver.push(&exec, &input) }.unwrap();
        }
        for d in finish_order {
            exec.finish(&mut drivers[d]).unwrap();
        }
        let mut rng = StdRng::seed_from_u64(7);
        evaluate(&exec, &mut drivers, &[0; 2], &mut rng).unwrap();
        let mut reader = WindowReader::new(Arc::clone(&spec), &[2], &allocator).unwrap();
        let mut batch = RowBatch::new(&allocator);
        let mut out_bits = Vec::new();
        for p in 0..exec.parts().unwrap() {
            reader.begin(&exec, p).unwrap();
            loop {
                let prog = reader.next(&exec, &mut batch).unwrap();
                for row in read(batch.columns(), batch.rows()) {
                    let bytes = row[0].as_ref().unwrap();
                    out_bits.push(u64::from_le_bytes(bytes.as_slice().try_into().unwrap()));
                }
                if prog != Progress::HasOutput {
                    break;
                }
            }
        }
        out_bits
    };

    let forward = run_order([0, 1, 2, 3]);
    let reverse = run_order([3, 2, 1, 0]);
    let mixed = run_order([2, 0, 3, 1]);
    assert_eq!(forward.len(), 16);
    assert_eq!(forward, reverse);
    assert_eq!(forward, mixed);
    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}
