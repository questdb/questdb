/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! The joins by time against nested loops over the same rows.

mod asof;
mod horizon;
mod markout;
mod search;
mod splice;
mod streamed;
mod table;
mod window;

use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::types::SqlType;
use crate::kernel::fixtures::*;
use crate::kernel::join::KeyColumn;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::time::right::{Right, RightDriver, RightParts, RightSpec};
use crate::kernel::tokens::Tokens;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};
use std::sync::{Arc, Mutex};

const MICRO: SqlType = SqlType::TIMESTAMP_MICRO;
const NANO: SqlType = SqlType::TIMESTAMP_NANO;
const SAME_UNIT: (SqlType, SqlType) = (MICRO, MICRO);

/// The LONG of a cell, or `None` for one that failed.
fn as_long(cell: &Cell) -> Option<i64> {
    let bytes = cell.as_ref().unwrap();
    (!is_failed(cell)).then(|| i64::from_le_bytes(bytes[..].try_into().unwrap()))
}

/// Ends the use of a left batch, which the last output still points at: now, or when `kept`
/// goes, so that the output has to stay as it is while the join goes on.
fn end_left(batch: Batch, outputs: &mut Outputs, kept: &mut Vec<Batch>, rng: &mut StdRng) {
    if rng.random() {
        outputs.end();
        batch.end();
    } else {
        kept.push(batch);
    }
}

/// Checks that a join takes no memory for its later batches: it has back what it and the output
/// of the earlier ones took. `join` joins as many batches as it is told.
fn check_later_batches(what: &str, mut join: impl FnMut(usize, &TestAllocatorState)) {
    const LATER: usize = 600;
    let [few, many] = [40, 40 + LATER].map(|batches| {
        let tas = TestAllocatorState::new();
        join(batches, &tas);
        tas.malloc_count()
    });
    println!("{what}: {few} mallocs for 40 batches, {many} for {LATER} more");
    // how many outputs their readers have at a time is random, and so is the size of the texts
    assert!(
        many < few + LATER / 4,
        "{what}: {few} and then {many} mallocs"
    );
}

fn rng() -> StdRng {
    StdRng::seed_from_u64(crate::kernel::test_seed())
}

/// Some of `count` columns in any order, among them `needed`.
fn some_columns(count: usize, needed: u32, rng: &mut StdRng) -> Vec<u32> {
    let mut columns: Vec<u32> = (0..count as u32)
        .filter(|&column| column == needed || rng.random_range(0..3) > 0)
        .collect();
    columns.shuffle(rng);
    columns
}

/// The columns of a relation with their types, as the kernels take them.
fn typed_columns(types: &[SqlType], columns: &[u32]) -> Vec<(u32, SqlType)> {
    let types = columns.iter().map(|&column| types[column as usize]);
    columns.iter().copied().zip(types).collect()
}

/// The types that a key may have.
const KEY_TYPES: [SqlType; 17] = [
    SqlType::SYMBOL,
    SqlType::INT,
    SqlType::LONG,
    SqlType::VARCHAR,
    SqlType::STRING,
    SqlType::BOOLEAN,
    SqlType::BYTE,
    SqlType::SHORT,
    SqlType::CHAR,
    SqlType::DATE,
    SqlType::TIMESTAMP_MICRO,
    SqlType::FLOAT,
    SqlType::DOUBLE,
    SqlType::UUID,
    SqlType::LONG256,
    SqlType::IPV4,
    SqlType::BINARY,
];

/// Keys of microseconds and others behind them, so that they lie in the table as words, pairs
/// and hashes.
const KEYS_OF_MICROS: [&[SqlType]; 3] = [
    &[MICRO],
    &[MICRO, SqlType::INT],
    &[MICRO, SqlType::LONG, SqlType::LONG],
];

/// How a test runs a join.
#[derive(Copy, Clone, Debug)]
struct Way {
    drivers: usize,
    has_threads: bool,
    expected_rows: u64,
}

impl Way {
    fn any(rng: &mut StdRng) -> Self {
        Self {
            drivers: rng.random_range(1..=4),
            has_threads: rng.random_range(0..4) == 0,
            expected_rows: [0, 10, 100_000][rng.random_range(0..3)],
        }
    }
}

/// Puts rows in the order of the time in their column `time`.
fn sort_by_time(rows: &mut [Row], time: usize) {
    rows.sort_by_key(|row| time_of(&row[time]));
}

/// How the times of a side follow each other.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Shape {
    Ascending,
    /// Ascending but for some rows.
    Late,
    Random,
}

/// `rows` times that differ by up to `gap`.
fn times(rows: usize, gap: i64, shape: Shape, rng: &mut StdRng) -> Vec<i64> {
    let mut times = vec![];
    let mut now = rng.random_range(-1_000..1_000);
    for _ in 0..rows {
        now += rng.random_range(0..=gap);
        times.push(match shape {
            Shape::Late if rng.random_range(0..16) == 0 => now - rng.random_range(0..=20 * gap),
            _ => now,
        });
    }
    if shape == Shape::Random {
        for i in (1..rows).rev() {
            times.swap(i, rng.random_range(0..=i));
        }
    }
    times
}

/// A side that is collected, and which of its columns the join uses.
struct RightCase {
    relation: Relation,
    keys: Vec<KeyColumn>,
    time: u32,
    output: Vec<u32>,
    /// The columns that lie in arrays, too.
    dense: Vec<u32>,
}

/// Makes a driver as it was when it was new, with all, some or none of its memory.
fn renew(driver: &mut impl Renew, rng: &mut StdRng) {
    let excess = [0, 10_000, usize::MAX][rng.random_range(0..3)];
    driver.renew(&mut Excess::new(excess));
}

impl RightCase {
    /// A side with some of the rows.
    fn part(&self, id: i64, rng: &mut StdRng) -> Self {
        Self {
            relation: self.relation.part(id, rng),
            keys: self.keys.clone(),
            time: self.time,
            output: self.output.clone(),
            dense: self.dense.clone(),
        }
    }

    fn spec(&self, allocator: &QdbAllocator) -> KernelResult<Arc<RightSpec, QdbAllocator>> {
        let types = &self.relation.types;
        let typed = |column: u32| (column, types[column as usize]);
        let listed = |own: &[u32]| own.iter().map(|&column| typed(column)).collect::<Vec<_>>();
        let (output, dense) = (listed(&self.output), listed(&self.dense));
        let parts = RightParts {
            keys: &self.keys,
            columns: types.len() as u32,
            time: typed(self.time),
            output: &output,
            dense: &dense,
        };
        let spec = RightSpec::new(parts, allocator)?;
        Ok(Arc::try_new_in(spec, allocator.clone())?)
    }

    /// Whether a row ends the collection.
    fn fails(&self) -> bool {
        let read: Vec<u32> = self.keys.iter().map(|key| key.build).collect();
        let read = || read.iter().copied().chain([self.time]);
        let mut rows = self.relation.rows.iter();
        rows.any(|row| is_failed_row(row, read()))
    }

    /// Collects the rows, or returns `None` when a row fails.
    fn collect(
        &self,
        spec: &Arc<RightSpec, QdbAllocator>,
        way: Way,
        rng: &mut StdRng,
        allocator: &QdbAllocator,
    ) -> KernelResult<Option<Right>> {
        let rows = &self.relation.rows;
        let mut drivers = vec![];
        for number in 0..way.drivers {
            drivers.push(RightDriver::new(Arc::clone(spec), number, allocator)?);
        }
        let right = Right::new(Arc::clone(spec), way.expected_rows, way.drivers, allocator)?;
        let mut batches: Vec<Vec<_>> = drivers.iter().map(|_| vec![]).collect();
        for range in cut(rows.len(), 5_000, rng) {
            let batch = self.relation.batch(&rows[range.clone()], rng);
            batches[rng.random_range(0..way.drivers)].push((batch, range, rng.random::<bool>()));
        }
        let is_failed = Mutex::new(false);
        let inputs = drivers.iter_mut().zip(batches).collect();
        for_each_driver(inputs, way.has_threads, |_, (driver, batches)| {
            for (batch, range, has_base) in batches {
                let each: Vec<u64> = range.clone().map(|row| 1_000 + row as u64).collect();
                let tokens = if has_base {
                    Tokens::From(each.first().copied().unwrap_or(0))
                } else {
                    Tokens::Each(&each)
                };
                let lasting = vec![0; batch.descs.len()];
                // SAFETY: the batch is there for the call.
                let is_kept =
                    unsafe { driver.push(&right, &batch.descs, range.len(), tokens, &lasting) }?;
                if !is_kept {
                    assert!(driver.failure().is_some());
                    *is_failed.lock().unwrap() = true;
                    return Ok(());
                }
                batch.end();
            }
            right.finish(driver)
        })?;
        if is_failed.into_inner().unwrap() {
            return Ok(None);
        }
        // SAFETY: the dictionaries of the relation last.
        let mut tasks = unsafe { right.next_round(&self.relation.symbols()) }?;
        while tasks > 0 {
            let mut queue: Vec<usize> = (0..tasks).collect();
            if rng.random() {
                queue.reverse();
            }
            let queue = Mutex::new(queue);
            let inputs = drivers.iter_mut().collect();
            for_each_driver(inputs, way.has_threads, |_, driver| loop {
                let Some(task) = queue.lock().unwrap().pop() else {
                    return Ok(());
                };
                right.merge(driver, task)?;
            })?;
            // SAFETY: as above.
            tasks = unsafe { right.next_round(&self.relation.symbols()) }?;
        }
        Ok(Some(right))
    }
}

/// A time in the finer unit of two sides, as `i128` without overflow, or `None` for NULL.
fn fine_exact(ty: SqlType, other: SqlType, time: i64) -> Option<i128> {
    if time == i64::MIN {
        return None;
    }
    let scale = if ty == MICRO && other == NANO {
        1_000i128
    } else {
        1i128
    };
    Some(time as i128 * scale)
}

/// A time in the finer unit of two sides, clamped to non-NULL `i64` as SPLICE sweeps them.
fn fine(ty: SqlType, other: SqlType, time: i64) -> i64 {
    match fine_exact(ty, other, time) {
        None => i64::MIN,
        Some(wide) => wide.clamp(i64::MIN as i128 + 1, i64::MAX as i128) as i64,
    }
}

fn time_of(cell: &Cell) -> i64 {
    i64::from_le_bytes(cell.as_ref().unwrap()[..].try_into().unwrap())
}

/// Whether a key column of the types of two sides has the same value in a row of each.
fn is_same_value(types: (SqlType, SqlType), left: &Cell, right: &Cell) -> bool {
    if types.0 == types.1 {
        match (types.0, left, right) {
            (SqlType::FLOAT, Some(l), Some(r)) => {
                let lf = f32::from_le_bytes(l[..].try_into().unwrap());
                let rf = f32::from_le_bytes(r[..].try_into().unwrap());
                (lf.is_nan() && rf.is_nan()) || lf == rf
            }
            (SqlType::DOUBLE, Some(l), Some(r)) => {
                let lf = f64::from_le_bytes(l[..].try_into().unwrap());
                let rf = f64::from_le_bytes(r[..].try_into().unwrap());
                (lf.is_nan() && rf.is_nan()) || lf == rf
            }
            _ => left == right,
        }
    } else {
        fine_exact(types.0, types.1, time_of(left)) == fine_exact(types.1, types.0, time_of(right))
    }
}

/// Whether the keys of a left and a right row match, each a row of the relation beside it.
fn has_same_key(
    keys: &[KeyColumn],
    (left, left_row): (&Relation, &Row),
    (right, right_row): (&Relation, &Row),
) -> bool {
    keys.iter().all(|key| {
        let (probe, build) = (key.probe as usize, key.build as usize);
        let types = (left.types[probe], right.types[build]);
        is_same_value(types, &left_row[probe], &right_row[build])
            && (key.is_null_equal || !is_null(key.ty, &left_row[probe]))
    })
}

/// Makes the first column of two sides, a key of microseconds, one of nanoseconds in the side
/// `nanos`: NULL and up to `values` times, some of which lie between two microseconds there.
fn mix_key_precisions(sides: [&mut Relation; 2], nanos: usize, values: i64, rng: &mut StdRng) {
    for (at, side) in sides.into_iter().enumerate() {
        let is_nanos = at == nanos;
        side.types[0] = if is_nanos { NANO } else { MICRO };
        for row in side.rows.iter_mut() {
            let between = [0, 0, 1, 999][rng.random_range(0..4)];
            row[0] = long(match rng.random_range(0..=values) {
                0 => i64::MIN,
                time if is_nanos => time * 1_000 + between,
                time => time,
            });
        }
    }
}
