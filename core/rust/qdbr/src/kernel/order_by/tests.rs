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

//! ORDER BY against a model: the rows as plain values, in the order of a comparison that
//! knows nothing of keys, drivers or rounds.

use super::{Batch, OrderBy, Spec, Step, ROW_BITS};
use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::fixtures::*;
use crate::kernel::held::TypedColumn;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::sort::driver::Limit;
use crate::kernel::sort::keys::{flags, KeyDesc};
use crate::kernel::sort::tests::{value_of, Order, Value};
use crate::kernel::{test_seed, BATCH_ROWS};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::cmp::Ordering;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

/// A query over the rows of `relation`, whose last column has their ids.
struct Query {
    relation: Relation,
    /// The column of each key, and its order.
    keys: Vec<(usize, Order)>,
    columns: Vec<usize>,
    locator: Option<u64>,
    has_ids: bool,
    tie_mask: u64,
    /// The rows come in the reverse of the order.
    is_reversed: bool,
    limit: Limit,
    skip_first: usize,
    skip_last: usize,
    expected_rows: u64,
    /// 0 for none.
    memory_limit: usize,
    /// Whether the dictionaries of the keys are known from the start.
    knows_symbols: bool,
}

/// The value `n` of a type as [`value`] has it, but for a geohash, which is only negative as
/// NULL.
fn cell(ty: SqlType, n: u64, is_sparse: bool) -> Cell {
    let mut cell = value(ty, n, is_sparse);
    if let (Some(bits), Some(bytes), true) = (ty.geohash_bits(), &mut cell, n > 0) {
        let (mut word, width) = ([0; 8], bytes.len());
        word[..width].copy_from_slice(bytes);
        let word = u64::from_le_bytes(word) & (u64::MAX >> (64 - bits));
        bytes.copy_from_slice(&word.to_le_bytes()[..width]);
    }
    cell
}

/// How the threads share the work.
#[derive(Copy, Clone)]
struct Shape {
    drivers: usize,
    /// The most rows of a morsel and of a batch.
    morsel_rows: usize,
    batch_rows: usize,
    has_threads: bool,
}

impl Query {
    fn new(relation: Relation, keys: Vec<(usize, Order)>, columns: Vec<usize>) -> Self {
        Self {
            relation,
            keys,
            columns,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit::NONE,
            skip_first: 0,
            skip_last: 0,
            expected_rows: 0,
            memory_limit: 0,
            knows_symbols: false,
        }
    }

    /// A query over `rows` rows, with everything that is not given at random. The values of
    /// some columns that are no key fail.
    fn random(rng: &mut StdRng, rows: usize) -> Self {
        let all = types();
        let count = rng.random_range(1..7);
        let mut kinds: Vec<_> = (0..count)
            .map(|_| all[rng.random_range(0..all.len())])
            .collect();
        kinds[0] = loop {
            let ty = all[rng.random_range(0..all.len())];
            if ty != SqlType::BINARY {
                break ty;
            }
        };
        let mut keys = vec![0];
        keys.extend((1..count).filter(|&at| kinds[at] != SqlType::BINARY && rng.random()));
        let has_failures = rng.random_bool(0.3);
        // few distinct values, so that later keys decide, or many
        let distinct = [2, 9, 1 << 20][rng.random_range(0..3)];
        let mut lines: Vec<Row> = vec![];
        for _ in 0..rows {
            let mut line: Row = kinds
                .iter()
                .map(|&ty| cell(ty, rng.random_range(0..distinct), distinct > 9))
                .collect();
            for at in (0..count).filter(|at| !keys.contains(at)) {
                if has_failures && kinds[at] != SqlType::SYMBOL && rng.random_bool(0.05) {
                    line[at] = failed(rng.random_range(0..100));
                }
            }
            lines.push(line);
        }
        let mut ids: Vec<i64> = (0..rows as i64).map(|id| id * 3 + 5).collect();
        for at in (1..rows).rev() {
            ids.swap(at, rng.random_range(0..=at));
        }
        for (line, id) in lines.iter_mut().zip(ids) {
            line.push(long(id));
        }
        kinds.push(SqlType::LONG);
        let keys = keys
            .into_iter()
            .map(|at| (at, Order::ALL[rng.random_range(0..Order::ALL.len())]))
            .collect();
        let mut query = Self::new(Relation::new(kinds, lines, 1, rng), keys, vec![]);
        query.vary_columns(rng);
        query.vary_limits(rng);
        query
    }

    /// Returns other columns of the rows.
    fn vary_columns(&mut self, rng: &mut StdRng) {
        let count = self.relation.types.len() - 1;
        self.columns = (0..count).filter(|_| rng.random()).collect();
        self.has_ids = rng.random_bool(0.3);
        self.locator = rng.random_bool(0.4).then(|| rng.random());
        let has_text_key = self
            .keys
            .iter()
            .any(|&(k, _)| matches!(self.relation.types[k].tag(), tag::VARCHAR | tag::STRING));
        let is_told_type = |ty: SqlType| {
            !matches!(
                ty.tag(),
                tag::FLOAT | tag::DOUBLE | tag::SYMBOL | tag::LONG128 | tag::VARCHAR | tag::STRING
            )
        };
        let is_told_key = |col: &usize| {
            self.keys.iter().any(|&(k, _)| k == *col) && is_told_type(self.relation.types[*col])
        };
        let is_locator_eligible =
            self.columns.is_empty() || (!has_text_key && self.columns.iter().all(is_told_key));
        if self.locator.is_some() && is_locator_eligible {
            // the order then is that of the locators when every column is told by the keys
            self.has_ids = true;
            self.locator = Some(1 << 40);
        }
        self.tie_mask = match rng.random_range(0..4) {
            0 => u64::MAX,
            1 if self.has_ids => 7,
            _ => 0,
        };
    }

    /// Returns other rows, and tells the operator other things about them.
    fn vary_limits(&mut self, rng: &mut StdRng) {
        let rows = self.rows();
        self.limit = Limit::NONE;
        if rng.random() {
            self.limit = Limit {
                rows: rng.random_range(1..rows as u64 + 5),
                is_first: rng.random(),
                is_presorted: false,
            };
        }
        (self.skip_first, self.skip_last) = (0, 0);
        if rng.random_bool(0.3) {
            self.skip_first = rng.random_range(0..rows + 3);
            self.skip_last = rng.random_range(0..rows / 2 + 3);
        }
        self.expected_rows = [0, rows as u64][rng.random_range(0..2)];
        self.memory_limit = [0, 1 << 25, 1 << 23][rng.random_range(0..3)];
        self.knows_symbols = rng.random();
    }

    fn rows(&self) -> usize {
        self.relation.rows.len()
    }

    fn id(&self, row: usize) -> u64 {
        let id = self.relation.rows[row].last().unwrap().as_ref().unwrap();
        u64::from_le_bytes(id[..].try_into().unwrap())
    }

    /// The rows of the relation in the order of the query, those it returns.
    fn model(&self) -> Vec<usize> {
        if self.is_reversed {
            return (0..self.rows()).rev().collect();
        }
        let value = |row: usize, column: usize| {
            let (ty, cell) = (
                self.relation.types[column],
                &self.relation.rows[row][column],
            );
            match (ty.tag(), cell) {
                (_, None) => Value::Null,
                (tag::VARCHAR, Some(text)) => {
                    Value::Text(text.iter().map(|&byte| byte as u16).collect())
                }
                (tag::STRING | tag::SYMBOL, Some(text)) => Value::Text(
                    text.chunks(2)
                        .map(|unit| u16::from_le_bytes([unit[0], unit[1]]))
                        .collect(),
                ),
                (_, Some(bytes)) => value_of(ty, bytes),
            }
        };
        let mut order: Vec<usize> = (0..self.rows()).collect();
        order.sort_by(|&a, &b| {
            let of_key = |&(column, order): &(usize, Order)| {
                order.compare(
                    self.relation.types[column],
                    &value(a, column),
                    &value(b, column),
                )
            };
            let differs = |order: &Ordering| *order != Ordering::Equal;
            let order = self.keys.iter().map(of_key).find(differs);
            order.unwrap_or_else(|| {
                let tie = |row| {
                    if self.has_ids {
                        self.id(row)
                    } else {
                        row as u64
                    }
                };
                (tie(a) ^ self.tie_mask).cmp(&(tie(b) ^ self.tie_mask))
            })
        });
        let kept = order.len().min(self.limit.rows as usize);
        let start = if self.limit.is_first {
            0
        } else {
            order.len() - kept
        };
        let rows = &order[start..start + kept];
        let rows = &rows[self.skip_first.min(kept)..];
        rows[..rows.len().saturating_sub(self.skip_last)].to_vec()
    }

    fn output(&self, rows: &[usize]) -> Vec<Row> {
        let output = |&row: &usize| {
            let line = &self.relation.rows[row];
            let cells = self.columns.iter().map(|&column| line[column].clone());
            let locator = self
                .locator
                .map(|offset| long(self.id(row).wrapping_add(offset) as i64));
            cells.chain(locator).collect()
        };
        rows.iter().map(output).collect()
    }

    fn operator(&self, drivers: usize, allocator: &QdbAllocator) -> KernelResult<OrderBy> {
        // SAFETY: the relation has the dictionaries.
        self.with_spec(drivers, |spec| unsafe { OrderBy::new(spec, allocator) })
    }

    fn with_spec<T>(&self, drivers: usize, use_spec: impl FnOnce(&Spec) -> T) -> T {
        let keys: Vec<KeyDesc> = self
            .keys
            .iter()
            .map(|&(column, order)| KeyDesc {
                column: column as i32,
                ty: self.relation.types[column].code(),
                flags: [
                    (order.is_desc, flags::DESC),
                    (order.nulls_first.is_some(), flags::HAS_NULL_ORDER),
                    (order.nulls_first == Some(true), flags::NULLS_FIRST),
                ]
                .iter()
                .filter_map(|&(is_set, flag)| is_set.then_some(flag))
                .sum(),
                symbol_count: 0,
            })
            .collect();
        let dictionaries = if self.knows_symbols {
            self.dictionaries()
        } else {
            vec![0; keys.len()]
        };
        let columns: Vec<_> = self
            .columns
            .iter()
            .map(|&column| TypedColumn {
                column: column as i32,
                ty: self.relation.types[column].code(),
            })
            .collect();
        use_spec(&Spec {
            keys: &keys,
            dictionaries: &dictionaries,
            columns: &columns,
            locator: self.locator,
            has_ids: self.has_ids,
            tie_mask: self.tie_mask,
            is_reversed: self.is_reversed,
            limit: self.limit,
            skip_first: self.skip_first,
            skip_last: self.skip_last,
            drivers,
            expected_rows: self.expected_rows,
        })
    }

    fn dictionaries(&self) -> Vec<u64> {
        let symbols = self.relation.symbols();
        self.keys
            .iter()
            .map(|&(column, _)| symbols[column])
            .collect()
    }

    /// Pushes the rows `rows` as one batch, whose memory another one then overwrites.
    fn push(
        &self,
        order_by: &OrderBy,
        driver: usize,
        morsel: u64,
        rows: Range<usize>,
        rng: &mut StdRng,
    ) -> KernelResult<Progress> {
        let batch = self.relation.batch(&self.relation.rows[rows.clone()], rng);
        let ids = batch.descs.last();
        let input = Batch {
            columns: &batch.descs,
            rows: rows.len(),
            ids: if rng.random() || self.has_ids || self.locator.is_some() {
                ids
            } else {
                None
            },
            id_base: 0,
        };
        // SAFETY: each driver runs in one thread, and the batch is there.
        let progress = unsafe { order_by.push(driver, morsel, &input) };
        batch.end();
        progress
    }

    /// Runs the operator on all rows, and leaves its order.
    fn run(
        &self,
        shape: Shape,
        allocator: &QdbAllocator,
        rng: &mut StdRng,
    ) -> KernelResult<OrderBy> {
        let mut order_by = self.push_all(shape, allocator, rng)?;
        self.complete(&mut order_by, shape)?;
        Ok(order_by)
    }

    fn push_all(
        &self,
        shape: Shape,
        allocator: &QdbAllocator,
        rng: &mut StdRng,
    ) -> KernelResult<OrderBy> {
        let order_by = self.operator(shape.drivers, allocator)?;
        self.push_to(&order_by, shape, rng)?;
        Ok(order_by)
    }

    fn push_to(&self, order_by: &OrderBy, shape: Shape, rng: &mut StdRng) -> KernelResult<()> {
        let mut morsels: Vec<Vec<(u64, Range<usize>)>> = vec![vec![]; shape.drivers];
        for (morsel, rows) in (0..).zip(cut(self.rows(), shape.morsel_rows, rng)) {
            morsels[rng.random_range(0..shape.drivers)].push((morsel, rows));
        }
        let seed: u64 = rng.random();
        let address = &raw const *order_by as usize;
        for_each_driver(morsels, shape.has_threads, |driver, morsels| {
            // SAFETY: the operator outlives the threads, whose calls may overlap.
            let order_by = unsafe { &*(address as *const OrderBy) };
            let mut rng = StdRng::seed_from_u64(seed ^ driver as u64);
            'input: for (morsel, rows) in morsels {
                for batch in cut(rows.len(), shape.batch_rows, &mut rng) {
                    let batch = rows.start + batch.start..rows.start + batch.end;
                    match self.push(order_by, driver, morsel, batch, &mut rng)? {
                        Progress::NeedsInput => {}
                        Progress::DoneEarly => break 'input,
                        other => panic!("{other:?}"),
                    }
                }
            }
            // SAFETY: as for the pushes.
            unsafe { order_by.finish(driver) }
        })
    }

    fn complete(&self, order_by: &mut OrderBy, shape: Shape) -> KernelResult<()> {
        loop {
            // SAFETY: the relation has the dictionaries.
            let parts = unsafe { order_by.next_round(&self.dictionaries()) }?;
            if parts == 0 {
                return Ok(());
            }
            let (next, address) = (AtomicUsize::new(0), &raw const *order_by as usize);
            let drivers = vec![(); shape.drivers];
            for_each_driver(drivers, shape.has_threads, |_, ()| loop {
                let part = next.fetch_add(1, Relaxed);
                if part >= parts {
                    return Ok(());
                }
                // SAFETY: the operator outlives the threads, of which no other has the part.
                unsafe { (*(address as *const OrderBy)).merge(part) }?;
            })?;
        }
    }

    /// The rows that the operator returns, read in batches of random sizes.
    fn read(
        &self,
        order_by: &OrderBy,
        allocator: &QdbAllocator,
        rng: &mut StdRng,
    ) -> KernelResult<Vec<Row>> {
        let mut batch = RowBatch::new(allocator);
        let mut rows = vec![];
        while rows.len() < order_by.rows() {
            let most = BATCH_ROWS.min(order_by.rows() - rows.len());
            let count = rng.random_range(1..=most);
            order_by.read(rows.len(), count, &mut batch)?;
            assert_eq!(batch.rows(), count);
            let symbols = self.relation.symbols();
            let descs: Vec<_> = batch
                .columns()
                .iter()
                .enumerate()
                .map(|(at, desc)| ColumnDesc {
                    symbols: self.columns.get(at).map_or(0, |&column| symbols[column]),
                    ..*desc
                })
                .collect();
            rows.extend(read(&descs, count));
        }
        Ok(rows)
    }

    fn memory(&self) -> TestAllocatorState {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(self.memory_limit);
        tas
    }

    fn check(&self, shape: Shape, rng: &mut StdRng) {
        let tas = self.memory();
        let order_by = self.run(shape, &tas.allocator(), rng).unwrap();
        self.check_order(&order_by, rng);
        drop(order_by);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    /// As [`Query::check`], under a limit little above the least one that is enough.
    fn check_with_little_memory(&mut self, shape: Shape, rng: &mut StdRng) {
        self.memory_limit = 8 << 10;
        loop {
            let tas = self.memory();
            let sorted = self.run(shape, &tas.allocator(), rng);
            match &sorted {
                Ok(order_by) => self.check_order(order_by, rng),
                Err(error) => assert!(error.is_out_of_memory(), "{}", error.message()),
            }
            let is_enough = sorted.is_ok();
            drop(sorted);
            assert_eq!(tas.rss_mem_used(), 0);
            if is_enough {
                break;
            }
            self.memory_limit += self.memory_limit / 4;
        }
    }

    fn check_order(&self, order_by: &OrderBy, rng: &mut StdRng) {
        let expected = self.model();
        assert_eq!(order_by.rows(), expected.len());
        let limit = self.rows().min(self.limit.rows as usize);
        assert!((limit..=self.rows()).contains(&order_by.held_rows()));
        let batches = TestAllocatorState::new();
        let rows = self.read(order_by, &batches.allocator(), rng).unwrap();
        for (at, (row, expected)) in rows.iter().zip(self.output(&expected)).enumerate() {
            assert!(*row == expected, "row {at} of {}", self.describe());
        }
        let mut locators = vec![0; rows.len()];
        let mut from = 0;
        while from < rows.len() {
            let count = rng.random_range(1..=rows.len() - from);
            let read = order_by.read_locators(from, &mut locators[from..from + count]);
            assert_eq!(read.is_ok(), self.locator.is_some());
            from += count;
        }
        if let Some(offset) = self.locator {
            let expected = expected
                .iter()
                .map(|&row| self.id(row).wrapping_add(offset));
            assert!(locators.into_iter().eq(expected), "{}", self.describe());
        }
    }

    fn describe(&self) -> String {
        format!(
            "{} rows of {:?} by {:?}, columns {:?}, locator {:?}, ids {} ^ {:#x}, {:?} without {} and {}",
            self.rows(),
            self.relation.types,
            self.keys,
            self.columns,
            self.locator,
            self.has_ids,
            self.tie_mask,
            self.limit,
            self.skip_first,
            self.skip_last
        )
    }
}

/// A relation of one LONG column, and the ids 0, 1, ...
fn longs(values: impl Iterator<Item = i64>, rng: &mut StdRng) -> Relation {
    let rows = (0..)
        .zip(values)
        .map(|(id, value)| vec![long(value), long(id)]);
    Relation::new(vec![SqlType::LONG; 2], rows.collect(), 1, rng)
}

const ASC: Order = Order { is_desc: false, nulls_first: None };

#[test]
fn the_rows_come_in_the_order_of_a_comparison() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for round in 0..400 {
        let rows = match round % 10 {
            0 => rng.random_range(0..3),
            1 => rng.random_range(3_000..9_000),
            _ => rng.random_range(3..700),
        };
        let mut query = Query::random(&mut rng, rows);
        let shape = Shape {
            drivers: rng.random_range(1..5),
            morsel_rows: [40, 5_000][rng.random_range(0..2)],
            batch_rows: [7, 300, 5_000][rng.random_range(0..3)],
            has_threads: rng.random_bool(0.3),
        };
        if rng.random_bool(0.25) {
            query.check_with_little_memory(shape, &mut rng);
        } else {
            query.check(shape, &mut rng);
        }
    }
}

#[test]
fn an_operator_goes_on_with_another_execution() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for _ in 0..60 {
        let rows = [1, 90, 5_000][rng.random_range(0..3)];
        let mut query = Query::random(&mut rng, rows);
        let tas = query.memory();
        let mut order_by = query.operator(1, &tas.allocator()).unwrap();
        for _ in 0..6 {
            let shape = Shape {
                drivers: rng.random_range(1..3),
                morsel_rows: 700,
                batch_rows: 300,
                has_threads: false,
            };
            // SAFETY: the relation has the dictionaries, and nobody uses the operator.
            query
                .with_spec(shape.drivers, |spec| unsafe { order_by.renew(spec) })
                .unwrap();
            // an execution may end anywhere, unless it fails
            if rng.random_bool(0.8) {
                query.push_to(&order_by, shape, &mut rng).unwrap();
                if rng.random_bool(0.8) {
                    query.complete(&mut order_by, shape).unwrap();
                    query.check_order(&order_by, &mut rng);
                }
            }
            if rng.random_bool(0.3) {
                query.vary_columns(&mut rng);
            }
            query.vary_limits(&mut rng);
        }
        drop(order_by);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn rows_in_reverse_are_read_from_the_last_one_on() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let shape = Shape {
        drivers: 1,
        morsel_rows: 700,
        batch_rows: 300,
        has_threads: false,
    };
    for _ in 0..60 {
        let rows = [0, 1, 90, 5_000][rng.random_range(0..4)];
        let mut query = Query::random(&mut rng, rows);
        (
            query.is_reversed,
            query.limit,
            query.skip_first,
            query.skip_last,
        ) = (true, Limit::NONE, 0, 0);
        let tas = query.memory();
        let mut order_by = query.run(shape, &tas.allocator(), &mut rng).unwrap();
        query.check_order(&order_by, &mut rng);
        // executions of a sort and of rows in reverse follow each other
        for is_reversed in [true, false, true] {
            query.is_reversed = is_reversed;
            // SAFETY: the relation has the dictionaries, and nobody uses the operator.
            let renewed = query.with_spec(1, |spec| unsafe { order_by.renew(spec) });
            renewed.unwrap();
            query.push_to(&order_by, shape, &mut rng).unwrap();
            query.complete(&mut order_by, shape).unwrap();
            query.check_order(&order_by, &mut rng);
        }
        drop(order_by);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn rows_in_reverse_take_no_memory_but_their_values() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = 50_000;
    let mut query = Query::new(longs(0..rows, &mut rng), vec![(0, ASC)], vec![0, 1]);
    query.is_reversed = true;
    let shape = Shape {
        drivers: 1,
        morsel_rows: 2_048,
        batch_rows: 2_048,
        has_threads: false,
    };
    let tas = TestAllocatorState::new();
    let order_by = query.run(shape, &tas.allocator(), &mut rng).unwrap();
    let used = tas.rss_mem_used();
    // two LONGs of each row in whole chunks of 1 MiB, with the room of a batch; the entries of a
    // sort would take 16 bytes of each row more
    assert!(used < (1 << 20) + (64 << 10), "{used} bytes");
    query.check_order(&order_by, &mut rng);
    for (drivers, limit) in [(2, Limit::NONE), (1, Limit { rows: 5, ..Limit::NONE })] {
        query.limit = limit;
        let failed = query.operator(drivers, &tas.allocator()).map(|_| ());
        let message = "reversed rows of drivers, or under a LIMIT";
        assert_eq!(failed.unwrap_err().message(), message);
    }
}

#[test]
fn few_rows_take_little_memory_which_the_next_execution_uses() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let shape = Shape {
        drivers: 4,
        morsel_rows: 5,
        batch_rows: 5,
        has_threads: false,
    };
    let types = vec![
        SqlType::VARCHAR,
        SqlType::STRING,
        SqlType::LONG,
        SqlType::LONG,
    ];
    let rows = (0..5).map(|id| {
        let text = |ty| value(ty, 1_000_000 + id as u64, false);
        vec![
            text(SqlType::VARCHAR),
            text(SqlType::STRING),
            long(id % 2),
            long(id),
        ]
    });
    let relation = Relation::new(types, rows.collect(), 1, &mut rng);
    let mut query = Query::new(relation, vec![], vec![0, 1, 2]);
    for keys in [vec![2], vec![0], vec![1, 2]] {
        query.keys = keys.into_iter().map(|key| (key, ASC)).collect();
        for limit in [
            Limit::NONE,
            Limit { rows: 3, is_first: true, is_presorted: false },
        ] {
            query.limit = limit;
            let tas = TestAllocatorState::new();
            let mut order_by = query.run(shape, &tas.allocator(), &mut rng).unwrap();
            let used = tas.rss_mem_used();
            assert!(used <= 20 << 10, "{used} of {:?} {limit:?}", query.keys);
            for _ in 0..3 {
                // SAFETY: nobody uses the operator.
                query
                    .with_spec(shape.drivers, |spec| unsafe { order_by.renew(spec) })
                    .unwrap();
                query.push_to(&order_by, shape, &mut rng).unwrap();
                query.complete(&mut order_by, shape).unwrap();
                query.check_order(&order_by, &mut rng);
            }
        }
    }
}

#[test]
fn many_rows_take_several_parts() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for limit in [
        Limit::NONE,
        Limit { rows: 70_000, is_first: false, is_presorted: false },
    ] {
        let values: Vec<i64> = (0..150_000).map(|_| rng.random_range(0..50_000)).collect();
        let mut query = Query::new(
            longs(values.into_iter(), &mut rng),
            vec![(0, ASC)],
            vec![0, 1],
        );
        (query.limit, query.skip_first) = (limit, 1_000);
        let shape = Shape {
            drivers: 4,
            morsel_rows: 60_000,
            batch_rows: 5_000,
            has_threads: true,
        };
        query.check(shape, &mut rng);
    }
}

#[test]
fn the_order_of_the_rows_needs_no_memory_for_each() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = 20_000;
    let shape = Shape {
        drivers: 4,
        morsel_rows: 900,
        batch_rows: 300,
        has_threads: false,
    };
    for (columns, locator) in [(vec![0, 1], None), (vec![], Some(5))] {
        for is_first in [true, false] {
            let values: Vec<i64> = (0..rows).map(|_| rng.random_range(0..5_000)).collect();
            let relation = longs(values.into_iter(), &mut rng);
            let mut query = Query::new(relation, vec![(0, ASC)], columns.clone());
            (query.locator, query.has_ids) = (locator, locator.is_some());
            query.limit = Limit { rows: rows - 77, is_first, is_presorted: false };
            (query.skip_first, query.skip_last) = (11, 5);
            // the entries of a driver double their room
            query.memory_limit = 1 << 21;
            let expected = query.output(&query.model());
            // four bytes for each row, half its reference
            for (free, is_enough) in [(4 * expected.len(), true), (0, false)] {
                let tas = query.memory();
                let mut order_by = query.push_all(shape, &tas.allocator(), &mut rng).unwrap();
                tas.set_mem_rss_limit(tas.rss_mem_used() + free);
                let sorted = query.complete(&mut order_by, shape);
                if !is_enough {
                    assert!(sorted.unwrap_err().is_out_of_memory());
                    continue;
                }
                sorted.unwrap();
                let batches = TestAllocatorState::new();
                let read = query.read(&order_by, &batches.allocator(), &mut rng);
                assert!(read.unwrap() == expected);
            }
        }
    }
}

#[test]
fn a_key_that_tells_its_value_is_there_once() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = 60_000;
    let shape = Shape {
        drivers: 1,
        morsel_rows: 10_000,
        batch_rows: 2_000,
        has_threads: false,
    };
    // the bytes of a row: its entry, and the stored columns
    for (ty, columns, bytes) in [
        (SqlType::LONG, vec![0], 16),
        (SqlType::LONG, vec![1, 0], 16 + 8),
        (SqlType::INT, vec![0, 1, 0], 16 + 8),
        (SqlType::UUID, vec![0, 1], 24 + 8),
        (SqlType::DOUBLE, vec![0, 1], 16 + 16),
    ] {
        let values = (0..rows).map(|id| vec![cell(ty, rng.random(), false), long(id)]);
        let values: Vec<_> = values.collect();
        let relation = Relation::new(vec![ty, SqlType::LONG], values, 1, &mut rng);
        let mut query = Query::new(relation, vec![(0, ASC)], columns);
        query.expected_rows = rows as u64;
        let tas = TestAllocatorState::new();
        let mut order_by = query.push_all(shape, &tas.allocator(), &mut rng).unwrap();
        let used = tas.rss_mem_used();
        // chunks may have room for more rows, and a driver takes some memory for a batch
        let most = bytes * rows as usize * 5 / 4 + (200 << 10);
        assert!(used <= most, "{used} for {bytes} of {ty}");
        query.complete(&mut order_by, shape).unwrap();
        query.check_order(&order_by, &mut rng);
    }
}

#[test]
fn a_presorted_input_ends_at_the_first_row_past_the_limit() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for _ in 0..40 {
        let rows = 4_000;
        let mut value = 0;
        let values = (0..rows).map(|_| {
            value += rng.random_range(0..3) / 2;
            value
        });
        let values: Vec<i64> = values.collect();
        let mut query = Query::new(longs(values.into_iter(), &mut rng), vec![(0, ASC)], vec![1]);
        let rows = rng.random_range(1..300);
        query.limit = Limit { rows, is_first: true, is_presorted: true };
        let drivers = rng.random_range(1..4);
        query.check(
            Shape {
                drivers,
                morsel_rows: 200,
                batch_rows: 100,
                has_threads: drivers > 1,
            },
            &mut rng,
        );
        let tas = TestAllocatorState::new();
        let order_by = query.operator(1, &tas.allocator()).unwrap();
        let last = &query.relation.rows[rows as usize - 1][0];
        let end = query.relation.rows.iter().position(|row| {
            row[0] > *last && {
                let of = |cell: &Cell| {
                    i64::from_le_bytes(cell.as_ref().unwrap()[..].try_into().unwrap())
                };
                of(&row[0]) > of(last)
            }
        });
        let mut from = 0;
        let ended = loop {
            let batch = from..from + 100;
            let progress = query.push(&order_by, 0, from as u64, batch.clone(), &mut rng);
            if progress.unwrap() == Progress::DoneEarly {
                break batch;
            }
            from += 100;
        };
        assert!(
            end.is_some_and(|end| ended.contains(&end)),
            "{end:?} {ended:?}"
        );
    }
}

#[test]
fn the_drivers_of_a_presorted_input_end_it_together() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    // no driver has as many rows as the LIMIT keeps
    let mut query = Query::new(longs(0..4_000, &mut rng), vec![(0, ASC)], vec![1]);
    query.limit = Limit { rows: 1_000, is_first: true, is_presorted: true };
    let tas = TestAllocatorState::new();
    let mut order_by = query.operator(4, &tas.allocator()).unwrap();
    let mut push = |driver: usize, from: usize| {
        let rows = from..from + 100;
        let progress = query.push(&order_by, driver, driver as u64, rows, &mut rng);
        progress.unwrap()
    };
    for from in (0..500).step_by(100) {
        assert_eq!(push(0, from), Progress::NeedsInput);
        assert_eq!(push(1, 500 + from), Progress::NeedsInput);
    }
    // each driver ends as it sees a row past the 1,000 that they read
    assert_eq!(push(2, 1_000), Progress::DoneEarly);
    assert_eq!(push(3, 3_000), Progress::DoneEarly);
    // SAFETY: one thread uses the operator.
    unsafe {
        for driver in 0..4 {
            order_by.finish(driver).unwrap();
        }
        assert!(order_by.needs(1).unwrap());
        assert!(!order_by.needs(2).unwrap());
    }
    let shape = Shape {
        drivers: 4,
        morsel_rows: 0,
        batch_rows: 0,
        has_threads: false,
    };
    query.complete(&mut order_by, shape).unwrap();
    assert_eq!((order_by.held_rows(), order_by.rows()), (1_000, 1_000));
}

#[test]
fn a_key_that_fails_past_the_limit_fails_nothing() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    const MORSEL: usize = 100;
    let rows = 600;
    let serial = Shape {
        drivers: 1,
        morsel_rows: rows,
        batch_rows: rows,
        has_threads: false,
    };
    for _ in 0..300 {
        // 10 rows of each value of the first key, and the second key of one row fails
        let failing = rng.random_range(0..rows);
        let lines = (0..rows as i64).map(|row| vec![long(row / 10), long(-row), long(row)]);
        let mut lines: Vec<Row> = lines.collect();
        lines[failing][1] = failed(7);
        let relation = Relation::new(vec![SqlType::LONG; 3], lines, 2, &mut rng);
        let mut query = Query::new(relation, vec![(0, ASC), (1, ASC)], vec![2]);
        let limit = rng.random_range(1..rows);
        query.limit = Limit {
            rows: limit as u64,
            is_first: true,
            is_presorted: true,
        };
        let tas = TestAllocatorState::new();
        let mut order_by = query.operator(3, &tas.allocator()).unwrap();
        // the drivers claim the morsels in turn and overtake each other as they read them
        let mut claimed = [0..0, 0..0, 0..0];
        let (mut next, mut end, mut failed_morsel) = (0, rows / MORSEL, None);
        let mut running = vec![0, 1, 2];
        while !running.is_empty() {
            let at = rng.random_range(0..running.len());
            let (driver, left) = (running[at], &mut claimed[running[at]]);
            if left.start == left.end || (left.start / MORSEL) >= end {
                if next >= end {
                    running.swap_remove(at);
                    continue;
                }
                *left = next * MORSEL..(next + 1) * MORSEL;
                next += 1;
            }
            let morsel = left.start / MORSEL;
            let batch = left.start..left.end.min(left.start + rng.random_range(1..90));
            left.start = batch.end;
            match query.push(&order_by, driver, morsel as u64, batch, &mut rng) {
                Ok(Progress::NeedsInput) => {}
                Ok(Progress::DoneEarly) => end = end.min(morsel),
                Ok(Progress::Failed) => {
                    (end, failed_morsel) = (morsel + 1, Some(morsel));
                    *left = 0..0;
                }
                other => panic!("{other:?}"),
            }
        }
        // SAFETY: one thread uses the operator.
        let is_needed = unsafe {
            for driver in 0..3 {
                order_by.finish(driver).unwrap();
            }
            failed_morsel.is_some_and(|morsel| order_by.needs(morsel as u64).unwrap())
        };
        // the row has to compare with those of its group when the last row of the LIMIT is one
        assert_eq!(is_needed, failing / 10 * 10 < limit, "{failing} {limit}");
        if !is_needed {
            query.complete(&mut order_by, serial).unwrap();
            let found = query.read(&order_by, &tas.allocator(), &mut rng).unwrap();
            let expected = (0..limit).map(|row| {
                // the rows of a group fall
                let group = row / 10 * 10;
                vec![long((group + 9 - (row - group)) as i64)]
            });
            assert_eq!(found, expected.collect::<Vec<_>>());
        }
    }
}

#[test]
fn a_driver_drops_rows_past_those_that_another_one_keeps() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for is_first in [true, false] {
        for is_desc in [true, false] {
            let values = (0..8_192).map(|value| if is_first == is_desc { -value } else { value });
            let order = Order { is_desc, nulls_first: None };
            let mut query = Query::new(longs(values, &mut rng), vec![(0, order)], vec![1]);
            query.limit = Limit { rows: 100, is_first, is_presorted: false };
            let tas = TestAllocatorState::new();
            let mut order_by = query.operator(2, &tas.allocator()).unwrap();
            let mut push = |driver: usize, rows: Range<usize>| {
                let progress = query.push(&order_by, driver, rows.start as u64, rows, &mut rng);
                assert_eq!(progress.unwrap(), Progress::NeedsInput);
            };
            push(0, 0..2_048);
            push(1, 2_048..4_096);
            push(1, 4_096..6_144);
            push(0, 6_144..8_192);
            let held: Vec<_> = order_by
                .drivers
                .iter_mut()
                .map(|(_, driver)| {
                    let copies = driver.copies.as_ref();
                    (driver.held, copies.map_or(0, |copies| copies.rows.len()))
                })
                .collect();
            assert_eq!(held, [(100, 100), (0, 0)]);
            let shape = Shape {
                drivers: 2,
                morsel_rows: 1,
                batch_rows: 1,
                has_threads: false,
            };
            query.complete(&mut order_by, shape).unwrap();
            let rows = query.read(&order_by, &tas.allocator(), &mut rng).unwrap();
            assert!(rows == query.output(&query.model()));
        }
    }
}

#[test]
fn a_key_that_fails_ends_its_batch_alone() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let mut query = Query::new(longs(0..900, &mut rng), vec![(0, ASC)], vec![0]);
    query.relation.rows[450][0] = failed(77);
    let tas = TestAllocatorState::new();
    let mut order_by = query.operator(1, &tas.allocator()).unwrap();
    let mut progress = vec![];
    for morsel in 0..3 {
        let rows = morsel * 300..(morsel + 1) * 300;
        progress.push(
            query
                .push(&order_by, 0, morsel as u64, rows, &mut rng)
                .unwrap(),
        );
    }
    let needs = Progress::NeedsInput;
    assert_eq!(progress, [needs, Progress::Failed, needs]);
    // SAFETY: no other call uses the driver.
    let failure = unsafe { order_by.failure(0) }.unwrap().unwrap();
    assert_eq!(failure.position, 77);
    let shape = Shape {
        drivers: 1,
        morsel_rows: 1,
        batch_rows: 1,
        has_threads: false,
    };
    query.complete(&mut order_by, shape).unwrap();
    let rows = query.read(&order_by, &tas.allocator(), &mut rng).unwrap();
    // the rows of the other batches, and of the failed one those that the sort took before
    let taken = rows.len() - 600;
    assert!(taken < 150);
    let expected: Vec<Row> = (0..300 + taken)
        .chain(600..900)
        .map(|value| vec![long(value as i64)])
        .collect();
    assert!(rows == expected);
}

#[test]
fn a_varchar_that_is_no_utf8_sorts_by_its_bytes() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let texts = [&b"\xffb"[..], b"\xff", b"b", b"\xfe", b"\xc3\xa9"];
    let rows = texts.map(|text| vec![Some(text.to_vec()), long(0)]);
    let types = vec![SqlType::VARCHAR, SqlType::LONG];
    let relation = Relation::new(types, rows.to_vec(), 1, &mut rng);
    let query = Query::new(relation, vec![(0, ASC)], vec![0]);
    let tas = TestAllocatorState::new();
    let shape = Shape {
        drivers: 1,
        morsel_rows: 5,
        batch_rows: 5,
        has_threads: false,
    };
    let order_by = query.run(shape, &tas.allocator(), &mut rng).unwrap();
    let sorted = [b"b", &b"\xc3\xa9"[..], b"\xfe", b"\xff", b"\xffb"];
    let read = query.read(&order_by, &tas.allocator(), &mut rng).unwrap();
    assert_eq!(read, sorted.map(|text| vec![Some(text.to_vec())]));
}

#[test]
fn calls_out_of_their_phase_fail() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let query = Query::new(longs(0..10, &mut rng), vec![(0, ASC)], vec![0]);
    let mut order_by = query.operator(1, &tas.allocator()).unwrap();
    let mut batch = RowBatch::new(&tas.allocator());
    let fails = |result: KernelResult<()>, message: &str| {
        assert_eq!(result.unwrap_err().message(), message);
    };
    // SAFETY: one thread makes all calls.
    unsafe {
        fails(order_by.merge(0), "a part of no round");
        fails(
            order_by.read(0, 1, &mut batch),
            "an order before its last round",
        );
        fails(
            query.push(&order_by, 1, 0, 0..1, &mut rng).map(|_| ()),
            "driver 1 of 1",
        );
        let morsel = 1 << (64 - ROW_BITS);
        fails(
            query.push(&order_by, 0, morsel, 0..1, &mut rng).map(|_| ()),
            "a sort refers to no row 0 of group 268435456",
        );
        let broken = "a sort goes on after a push that failed halfway";
        fails(
            query.push(&order_by, 0, 0, 0..1, &mut rng).map(|_| ()),
            broken,
        );
        fails(order_by.next_round(&[]).map(|_| ()), broken);
        assert_eq!(order_by.step, Step::Failed);
        fails(
            order_by.next_round(&[]).map(|_| ()),
            "a round after one that failed",
        );
    }
    let shape = Shape {
        drivers: 1,
        morsel_rows: 10,
        batch_rows: 10,
        has_threads: false,
    };
    let mut order_by = query.run(shape, &tas.allocator(), &mut rng).unwrap();
    fails(
        order_by.read(5, 6, &mut batch),
        "6 rows from 5 on of an order of 10",
    );
    // SAFETY: as above.
    assert_eq!(unsafe { order_by.next_round(&[]) }.unwrap(), 0);
}

#[test]
fn a_limit_frees_what_the_rows_it_drops_held() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    // each batch goes before all rows so far, and each row has a text and a value that failed
    let types = vec![
        SqlType::LONG,
        SqlType::VARCHAR,
        SqlType::LONG,
        SqlType::LONG,
    ];
    let line = |row: i64| {
        let text = format!("a text longer than a view holds, of row {row}");
        vec![long(-row), Some(text.into_bytes()), failed(9), long(row)]
    };
    let relation = Relation::new(types, (0..40_000).map(line).collect(), 1, &mut rng);
    let mut query = Query::new(relation, vec![(0, ASC)], vec![1, 2]);
    query.limit = Limit { rows: 100, is_first: true, is_presorted: false };
    let tas = TestAllocatorState::new();
    let mut order_by = query.operator(1, &tas.allocator()).unwrap();
    let mut first = 0;
    for from in (0..query.rows()).step_by(100) {
        query
            .push(&order_by, 0, 0, from..from + 100, &mut rng)
            .unwrap();
        if from == 2_000 {
            first = tas.rss_mem_used();
        }
    }
    let held = tas.rss_mem_used();
    assert!(held <= 2 * first, "{first} bytes, then {held}");
    let shape = Shape {
        drivers: 1,
        morsel_rows: 0,
        batch_rows: 0,
        has_threads: false,
    };
    query.complete(&mut order_by, shape).unwrap();
    let rows = query.read(&order_by, &tas.allocator(), &mut rng).unwrap();
    assert!(rows == query.output(&query.model()));
}

#[test]
fn symbols_that_are_all_null_need_no_dictionary() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = (0..10).map(|row| vec![value(SqlType::SYMBOL, 0, false), long(9 - row)]);
    let types = vec![SqlType::SYMBOL, SqlType::LONG];
    let relation = Relation::new(types, rows.collect(), 1, &mut rng);
    let query = Query::new(relation, vec![(0, ASC), (1, ASC)], vec![1]);
    let tas = TestAllocatorState::new();
    let mut order_by = query.operator(1, &tas.allocator()).unwrap();
    query.push(&order_by, 0, 0, 0..10, &mut rng).unwrap();
    // SAFETY: no address is that of a dictionary.
    while let parts @ 1.. = unsafe { order_by.next_round(&[0, 0]) }.unwrap() {
        for part in 0..parts {
            // SAFETY: the only thread completes one part after the other.
            unsafe { order_by.merge(part) }.unwrap();
        }
    }
    let expected: Vec<Row> = (0..10).map(|row| vec![long(row)]).collect();
    let rows = query.read(&order_by, &tas.allocator(), &mut rng).unwrap();
    assert_eq!(rows, expected);
}

#[test]
fn memory_runs_out_anywhere() {
    let seed = test_seed();
    for (at, limit) in [
        Limit::NONE,
        Limit { rows: 40, is_first: false, is_presorted: false },
    ]
    .into_iter()
    .enumerate()
    {
        let mut rng = StdRng::seed_from_u64(seed + at as u64);
        let types = vec![
            SqlType::SYMBOL,
            SqlType::VARCHAR,
            SqlType::STRING,
            SqlType::LONG,
            SqlType::LONG,
        ];
        let line = |rng: &mut StdRng, row: i64| {
            let mut line: Row = types[..4]
                .iter()
                .map(|&ty| value(ty, rng.random_range(0..200), false))
                .collect();
            if row % 50 == 0 {
                line[3] = failed(9);
            }
            line.push(long(row));
            line
        };
        let rows = (0..600).map(|row| line(&mut rng, row)).collect();
        let relation = Relation::new(types.clone(), rows, 1, &mut rng);
        for keys in [vec![(0, ASC)], vec![(1, ASC)]] {
            let columns = vec![0, 1, 2, 3];
            let relation = Relation::new(types.clone(), relation.rows.clone(), 1, &mut rng);
            let mut query = Query::new(relation, keys, columns);
            query.limit = limit;
            let expected = query.output(&query.model());
            breach_everywhere(|tas| {
                let mut rng = StdRng::seed_from_u64(seed);
                let shape = Shape {
                    drivers: 2,
                    morsel_rows: 200,
                    batch_rows: 90,
                    has_threads: false,
                };
                let order_by = query.run(shape, &tas.allocator(), &mut rng)?;
                let rows = query.read(&order_by, &tas.allocator(), &mut rng)?;
                assert!(rows == expected);
                Ok(())
            });
        }
    }
}

#[test]
fn trim_idle_drops_unused_drivers_while_keeping_active_ones() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = 40;
    let query = Query::new(longs(0..rows, &mut rng), vec![(0, ASC)], vec![0, 1]);
    let expected = query.output(&query.model());
    let tas = TestAllocatorState::new();
    let mut order_by = query.operator(4, &tas.allocator()).unwrap();
    // Push on drivers 0, 1, 2, 3 so all four driver slots allocate entry chunks.
    for driver in 0..4 {
        let slice = driver * 10..(driver + 1) * 10;
        assert_eq!(
            query
                .push(&order_by, driver, driver as u64, slice, &mut rng)
                .unwrap(),
            Progress::NeedsInput
        );
    }
    let shape = Shape {
        drivers: 4,
        morsel_rows: 10,
        batch_rows: 10,
        has_threads: false,
    };
    query.complete(&mut order_by, shape).unwrap();
    assert_eq!(
        query.read(&order_by, &tas.allocator(), &mut rng).unwrap(),
        expected
    );
    let multi_driver_bytes = tas.rss_mem_used();

    // All 4 drivers were active in this execution, so trim_idle keeps all 4 (accounting sees the true execution size).
    order_by.trim_idle().unwrap();
    assert_eq!(tas.rss_mem_used(), multi_driver_bytes);
    // Calling trim_idle twice is idempotent; reading after trim_idle fails cleanly.
    order_by.trim_idle().unwrap();
    let mut batch = RowBatch::new(&tas.allocator());
    assert!(order_by.read(0, 1, &mut batch).is_err());

    // Next execution uses only driver 2: trim_idle drops stale drivers 0, 1, 3.
    query
        .with_spec(shape.drivers, |spec| {
            // SAFETY: nobody else uses the operator.
            unsafe { order_by.renew(spec) }
        })
        .unwrap();
    assert_eq!(
        query
            .push(&order_by, 2, 0, 0..rows as usize, &mut rng)
            .unwrap(),
        Progress::NeedsInput
    );
    query.complete(&mut order_by, shape).unwrap();
    assert_eq!(
        query.read(&order_by, &tas.allocator(), &mut rng).unwrap(),
        expected
    );
    order_by.trim_idle().unwrap();
    let single_driver_bytes = tas.rss_mem_used();
    assert!(
        single_driver_bytes < multi_driver_bytes,
        "trim_idle did not drop unused drivers: after={single_driver_bytes}, before={multi_driver_bytes}"
    );

    // A zero-row execution drops driver 2 (retaining only driver 0 if present) and still runs a subsequent execution cleanly.
    query
        .with_spec(shape.drivers, |spec| {
            // SAFETY: nobody else uses the operator.
            unsafe { order_by.renew(spec) }
        })
        .unwrap();
    query.complete(&mut order_by, shape).unwrap();
    order_by.trim_idle().unwrap();
    assert_eq!(order_by.drivers.iter_mut().count(), 0);
    query
        .with_spec(shape.drivers, |spec| {
            // SAFETY: nobody else uses the operator.
            unsafe { order_by.renew(spec) }
        })
        .unwrap();
    assert_eq!(
        query
            .push(&order_by, 0, 0, 0..rows as usize, &mut rng)
            .unwrap(),
        Progress::NeedsInput
    );
    query.complete(&mut order_by, shape).unwrap();
    assert_eq!(
        query.read(&order_by, &tas.allocator(), &mut rng).unwrap(),
        expected
    );
    order_by.trim_idle().unwrap();
    // Another zero-row execution keeps driver 0 intact (drops zero bytes).
    query
        .with_spec(shape.drivers, |spec| {
            // SAFETY: nobody else uses the operator.
            unsafe { order_by.renew(spec) }
        })
        .unwrap();
    let driver0_bytes = tas.rss_mem_used();
    query.complete(&mut order_by, shape).unwrap();
    order_by.trim_idle().unwrap();
    let kept_drivers: Vec<usize> = order_by.drivers.iter_mut().map(|(d, _)| d).collect();
    assert_eq!(kept_drivers, vec![0]);
    assert_eq!(tas.rss_mem_used(), driver0_bytes);
}

#[test]
fn trim_idle_handles_driver_naming_reversed_zero_drivers_and_phase_checks() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    // Naming::Driver with copied VARCHAR payload columns (LIMIT forces Naming::Driver).
    let types = vec![SqlType::LONG, SqlType::VARCHAR];
    let rows: Vec<Row> = (0..60)
        .map(|i| {
            vec![
                long(60 - i),
                value(SqlType::VARCHAR, (i * 17) as u64, false),
            ]
        })
        .collect();
    let relation = Relation::new(types, rows, 1, &mut rng);
    let mut query = Query::new(relation, vec![(0, ASC)], vec![0, 1]);
    query.limit = Limit { rows: 20, is_first: true, is_presorted: false };
    let expected = query.output(&query.model());
    let tas = TestAllocatorState::new();
    let mut order_by = query.operator(4, &tas.allocator()).unwrap();
    let shape = Shape {
        drivers: 4,
        morsel_rows: 15,
        batch_rows: 15,
        has_threads: false,
    };

    // Out-of-phase trim_idle fails before completion.
    assert!(order_by.trim_idle().is_err());

    // Zero-row first execution with 0 drivers created succeeds cleanly.
    query.complete(&mut order_by, shape).unwrap();
    order_by.trim_idle().unwrap();
    assert_eq!(order_by.drivers.iter_mut().count(), 0);

    // Populate all 4 drivers with text payload rows.
    query
        .with_spec(shape.drivers, |spec| unsafe { order_by.renew(spec) })
        .unwrap();
    for driver in 0..4 {
        let slice = driver * 15..(driver + 1) * 15;
        query
            .push(&order_by, driver, driver as u64, slice, &mut rng)
            .unwrap();
    }
    // Still in Step::Push: trim_idle must fail.
    assert!(order_by.trim_idle().is_err());
    query.complete(&mut order_by, shape).unwrap();
    assert_eq!(
        query.read(&order_by, &tas.allocator(), &mut rng).unwrap(),
        expected
    );
    let all_drivers_bytes = tas.rss_mem_used();
    order_by.trim_idle().unwrap();

    // Next execution pushes only on driver 3: end_input skips idle drivers 0..3,
    // and trim_idle clears places and drops idle drivers 0, 1, 2 without dangling pointers.
    query
        .with_spec(shape.drivers, |spec| unsafe { order_by.renew(spec) })
        .unwrap();
    query.push(&order_by, 3, 0, 0..60, &mut rng).unwrap();
    query.complete(&mut order_by, shape).unwrap();
    assert_eq!(
        query.read(&order_by, &tas.allocator(), &mut rng).unwrap(),
        expected
    );
    order_by.trim_idle().unwrap();
    assert!(tas.rss_mem_used() < all_drivers_bytes);
    assert_eq!(order_by.text_bytes(), 0);

    // Subsequent execution after trim_idle still produces exact results.
    query
        .with_spec(shape.drivers, |spec| unsafe { order_by.renew(spec) })
        .unwrap();
    query.push(&order_by, 1, 0, 0..60, &mut rng).unwrap();
    query.complete(&mut order_by, shape).unwrap();
    assert_eq!(
        query.read(&order_by, &tas.allocator(), &mut rng).unwrap(),
        expected
    );
    order_by.trim_idle().unwrap();

    // Reversed single-driver execution with trim_idle and subsequent renew.
    let desc = Order { is_desc: true, nulls_first: None };
    let mut reversed = Query::new(longs(0..30, &mut rng), vec![(0, desc)], vec![0, 1]);
    reversed.is_reversed = true;
    let rev_expected = reversed.output(&reversed.model());
    let mut rev_op = reversed.operator(1, &tas.allocator()).unwrap();
    let rev_shape = Shape {
        drivers: 1,
        morsel_rows: 30,
        batch_rows: 30,
        has_threads: false,
    };
    assert!(rev_op.trim_idle().is_err());
    reversed.push(&rev_op, 0, 0, 0..30, &mut rng).unwrap();
    reversed.complete(&mut rev_op, rev_shape).unwrap();
    assert_eq!(
        reversed.read(&rev_op, &tas.allocator(), &mut rng).unwrap(),
        rev_expected
    );
    rev_op.trim_idle().unwrap();
    reversed
        .with_spec(1, |spec| unsafe { rev_op.renew(spec) })
        .unwrap();
    reversed.push(&rev_op, 0, 0, 0..30, &mut rng).unwrap();
    reversed.complete(&mut rev_op, rev_shape).unwrap();
    assert_eq!(
        reversed.read(&rev_op, &tas.allocator(), &mut rng).unwrap(),
        rev_expected
    );
}

#[test]
fn limit_zero_short_circuits_with_bounded_memory() {
    let mut rng = StdRng::seed_from_u64(31);
    let rows: Vec<Row> = (0..2_000i64)
        .map(|i| vec![long(i), Some(vec![b'x'; 256]), long(i)])
        .collect();
    for is_first in [true, false] {
        let relation = Relation::new(
            vec![SqlType::LONG, SqlType::VARCHAR, SqlType::LONG],
            rows.clone(),
            1,
            &mut rng,
        );
        let batch = relation.batch(&relation.rows[..500], &mut rng);
        let mut query = Query::new(relation, vec![(0, ASC), (1, ASC)], vec![0, 1]);
        query.limit = Limit { rows: 0, is_first, is_presorted: false };
        let tas = TestAllocatorState::new().with_memory_tracker();
        // Tight memory limit: unbounded retention of 200 morsels x 2,000 rows would exceed 100 MiB.
        tas.set_tracker_limit(1 << 20);
        let mut order_by = query.operator(2, &tas.allocator()).unwrap();
        // SAFETY: no driver is pushing concurrently.
        assert!(!unsafe { order_by.needs(0) }.unwrap());
        let input = Batch {
            columns: &batch.descs,
            rows: 500,
            ids: None,
            id_base: 0,
        };
        for morsel in 0..200u64 {
            // SAFETY: input columns stay alive for the call.
            let progress = unsafe { order_by.push(morsel as usize % 2, morsel, &input) }.unwrap();
            assert_eq!(progress, Progress::DoneEarly);
        }
        batch.end();
        let shape = Shape {
            drivers: 2,
            morsel_rows: 500,
            batch_rows: 500,
            has_threads: false,
        };
        query.complete(&mut order_by, shape).unwrap();
        assert!(query
            .read(&order_by, &tas.allocator(), &mut rng)
            .unwrap()
            .is_empty());
        drop(order_by);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn renew_oom_keeps_keys_and_sort_in_sync() {
    let mut rng = StdRng::seed_from_u64(37);
    let types = vec![SqlType::SYMBOL, SqlType::VARCHAR, SqlType::LONG];
    let rows_a: Vec<Row> = (0..120i64)
        .map(|i| {
            vec![
                value(SqlType::SYMBOL, (i % 5) as u64, false),
                value(SqlType::VARCHAR, (i * 7) as u64, false),
                long(i),
            ]
        })
        .collect();
    let rel_a = Relation::new(types.clone(), rows_a, 1, &mut rng);
    let mut q_a = Query::new(rel_a, vec![(0, ASC)], vec![0, 1]);
    q_a.knows_symbols = true;

    // A second query with an additional VARCHAR key so key layout / words differ, forcing sort rebuild.
    let rows_b: Vec<Row> = (0..120i64)
        .map(|i| {
            vec![
                value(SqlType::SYMBOL, (i % 10) as u64, false),
                value(SqlType::VARCHAR, (i * 13) as u64, false),
                long(i),
            ]
        })
        .collect();
    let rel_b = Relation::new(types, rows_b, 2, &mut rng);
    let mut q_b = Query::new(rel_b, vec![(0, ASC), (1, ASC)], vec![0, 1]);
    q_b.knows_symbols = true;

    let shape = Shape {
        drivers: 2,
        morsel_rows: 60,
        batch_rows: 60,
        has_threads: false,
    };
    let mut saw_oom = false;
    for headroom in (0..4_096).step_by(64) {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(1 << 24);
        let mut order_by = q_a.operator(2, &tas.allocator()).unwrap();
        q_a.push(&order_by, 0, 0, 0..120, &mut rng).unwrap();
        q_a.complete(&mut order_by, shape).unwrap();
        assert_eq!(
            q_a.read(&order_by, &tas.allocator(), &mut rng).unwrap(),
            q_a.output(&q_a.model())
        );

        // Constrain memory during renew to q_b; if OOM occurs, self.keys must stay consistent with self.sort.
        tas.set_tracker_limit(tas.rss_mem_used() + headroom);
        let res = q_b.with_spec(2, |spec| unsafe { order_by.renew(spec) });
        tas.set_tracker_limit(1 << 24);
        if let Err(err) = res {
            assert!(err.is_out_of_memory(), "unexpected: {}", err.message());
            saw_oom = true;
            // Retrying renew with q_b after freeing memory headroom must rebuild cleanly and sort accurately.
            q_b.with_spec(2, |spec| unsafe { order_by.renew(spec) })
                .unwrap();
        }
        q_b.push(&order_by, 0, 0, 0..120, &mut rng).unwrap();
        q_b.complete(&mut order_by, shape).unwrap();
        assert_eq!(
            q_b.read(&order_by, &tas.allocator(), &mut rng).unwrap(),
            q_b.output(&q_b.model())
        );
        drop(order_by);
        assert_eq!(tas.rss_mem_used(), 0);
    }
    assert!(saw_oom, "expected OOM during renew sweep");
}

/// Regression tests for C3 (key-only `Naming::Driver` monotonic numbering across batches &
/// compactions), C5 (duplicate morsel rejection & `Places::find` bounds checks), H7 (`is_reversed`
/// + `skip_first`/`skip_last` rejection and `renew` key equality), and M4 (`spare_texts` release).
#[test]
fn order_by_m12_hardening_regressions() {
    use crate::kernel::order_by::rows::Places;

    let tas = TestAllocatorState::new();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let shape = Shape {
        drivers: 2,
        morsel_rows: 100,
        batch_rows: 50,
        has_threads: false,
    };

    // 1) C3: Key-only `ORDER BY` (`copies == None`) under `Naming::Driver` across multiple
    //    batches, multiple drivers, and multiple Top-N compactions.
    let key_only_rows: Vec<Row> = (0..1_200i64)
        .map(|i| vec![long((i * 73) % 19), long(i)])
        .collect();
    for (limit, has_ids) in [
        (
            Limit { rows: 25, is_first: true, is_presorted: false },
            false,
        ),
        (
            Limit { rows: 25, is_first: false, is_presorted: false },
            false,
        ),
        (Limit::NONE, true),
    ] {
        let rel = Relation::new(
            vec![SqlType::LONG, SqlType::LONG],
            key_only_rows.clone(),
            1,
            &mut rng,
        );
        let mut query = Query::new(rel, vec![(0, ASC)], vec![0]);
        query.limit = limit;
        query.has_ids = has_ids;
        let op = query.run(shape, &tas.allocator(), &mut rng).unwrap();
        query.check_order(&op, &mut rng);
        drop(op);
    }

    // 2) C5: Duplicate morsel IDs on same driver and across two drivers are rejected cleanly.
    let dup_rows: Vec<Row> = (0..40i64)
        .map(|i| vec![long(40 - i), Some(format!("row-{i}").into_bytes()), long(i)])
        .collect();
    let dup_rel = Relation::new(
        vec![SqlType::LONG, SqlType::VARCHAR, SqlType::LONG],
        dup_rows,
        1,
        &mut rng,
    );
    let dup_query = Query::new(dup_rel, vec![(0, ASC)], vec![0, 1]);
    // 2a) Same driver repeats morsel 0 after morsel 1.
    let mut op_same = dup_query.operator(1, &tas.allocator()).unwrap();
    dup_query.push(&op_same, 0, 0, 0..10, &mut rng).unwrap();
    dup_query.push(&op_same, 0, 1, 10..20, &mut rng).unwrap();
    dup_query.push(&op_same, 0, 0, 20..30, &mut rng).unwrap();
    let err = unsafe { op_same.next_round(&[0]) }.unwrap_err();
    assert!(
        err.message().contains("duplicate morsel"),
        "{}",
        err.message()
    );
    drop(op_same);

    // 2b) Two drivers push the same morsel 0.
    let mut op_two = dup_query.operator(2, &tas.allocator()).unwrap();
    dup_query.push(&op_two, 0, 0, 0..15, &mut rng).unwrap();
    dup_query.push(&op_two, 1, 0, 15..30, &mut rng).unwrap();
    let err = unsafe { op_two.next_round(&[0]) }.unwrap_err();
    assert!(
        err.message().contains("duplicate morsel"),
        "{}",
        err.message()
    );
    drop(op_two);

    // 2c) `Places::find` rejects unknown/gap groups and out-of-bounds chunk references.
    let s_shape = crate::kernel::order_by::rows::Shape::new(
        &[TypedColumn { column: 0, ty: SqlType::LONG.code() }],
        None,
        None,
        &tas.allocator(),
    )
    .unwrap();
    let places = Places::new(&s_shape, &tas.allocator());
    let mut refs = [0u64];
    assert!(places.find(&mut refs).is_err());
    drop((places, s_shape));

    // 3) H7a: `is_reversed` rejects `skip_first > 0` and `skip_last > 0` in both `new` and `renew`.
    let rev_rel = Relation::new(
        vec![SqlType::LONG, SqlType::LONG],
        (0..20i64).map(|i| vec![long(i), long(i)]).collect(),
        1,
        &mut rng,
    );
    let mut rev_q = Query::new(rev_rel, vec![(0, ASC)], vec![0]);
    rev_q.is_reversed = true;
    for (sf, sl) in [(1, 0), (0, 1), (2, 3)] {
        rev_q.skip_first = sf;
        rev_q.skip_last = sl;
        let err = rev_q.operator(1, &tas.allocator()).map(|_| ()).unwrap_err();
        assert_eq!(err.message(), "reversed rows of drivers, or under a LIMIT");
    }
    rev_q.skip_first = 0;
    rev_q.skip_last = 0;
    // no column has a negative number
    let columns = [TypedColumn { column: -1, ty: SqlType::LONG.code() }];
    let err = rev_q
        .with_spec(1, |spec| {
            let spec = Spec { columns: &columns, ..*spec };
            unsafe { OrderBy::new(&spec, &tas.allocator()) }.map(|_| ())
        })
        .unwrap_err();
    assert_eq!(err.message(), "column must not be negative [value=-1]");
    let mut rev_op = rev_q.operator(1, &tas.allocator()).unwrap();
    rev_q.skip_first = 2;
    let err = rev_q
        .with_spec(1, |spec| unsafe { rev_op.renew(spec) })
        .unwrap_err();
    assert_eq!(err.message(), "reversed rows of drivers, or under a LIMIT");
    drop(rev_op);

    // 4) H7b: `OrderBy::renew` detects changed non-SYMBOL keys (direction, NULL order, column,
    //    type, count) and rebuilds accurately instead of silently reusing stale keys.
    let renew_rows: Vec<Row> = (0..60i64)
        .map(|i| {
            let a = if i % 7 == 0 {
                null_of(SqlType::LONG)
            } else {
                long((i * 13) % 11)
            };
            let b = Some(((60 - i) as i32).to_le_bytes().to_vec());
            vec![a, b, long(i)]
        })
        .collect();
    let renew_rel = Relation::new(
        vec![SqlType::LONG, SqlType::INT, SqlType::LONG],
        renew_rows,
        1,
        &mut rng,
    );
    let desc = Order { is_desc: true, nulls_first: None };
    let asc_nl = Order { is_desc: false, nulls_first: Some(false) };
    let mut q = Query::new(renew_rel, vec![(0, ASC)], vec![0, 1]);
    let mut op = q.operator(1, &tas.allocator()).unwrap();
    let one_shape = Shape {
        drivers: 1,
        morsel_rows: 60,
        batch_rows: 60,
        has_threads: false,
    };
    for new_keys in [
        vec![(0, ASC)],
        vec![(0, desc)],
        vec![(0, asc_nl)],
        vec![(1, ASC)],
        vec![(1, desc), (0, ASC)],
    ] {
        q.keys = new_keys;
        q.with_spec(1, |spec| unsafe { op.renew(spec) }).unwrap();
        q.push_to(&op, one_shape, &mut rng).unwrap();
        q.complete(&mut op, one_shape).unwrap();
        q.check_order(&op, &mut rng);
    }
    drop(op);

    // 5) M4: `OrderBy::end_input` releases `spare_texts` after Top-N compaction.
    let big_text_rows: Vec<Row> = (0..400i64)
        .map(|i| vec![long(400 - i), Some(vec![b'z'; 512]), long(i)])
        .collect();
    let big_rel = Relation::new(
        vec![SqlType::LONG, SqlType::VARCHAR, SqlType::LONG],
        big_text_rows,
        1,
        &mut rng,
    );
    let mut big_q = Query::new(big_rel, vec![(0, ASC)], vec![0, 1]);
    big_q.limit = Limit { rows: 4, is_first: true, is_presorted: false };
    let mut big_op = big_q.operator(1, &tas.allocator()).unwrap();
    let push_shape = Shape {
        drivers: 1,
        morsel_rows: 400,
        batch_rows: 50,
        has_threads: false,
    };
    big_q.push_to(&big_op, push_shape, &mut rng).unwrap();
    let before_end_rss = tas.rss_mem_used();
    big_q.complete(&mut big_op, push_shape).unwrap();
    let after_end_rss = tas.rss_mem_used();
    assert!(
        after_end_rss < before_end_rss,
        "expected spare_texts release in end_input: before={before_end_rss}, after={after_end_rss}"
    );
    big_q.check_order(&big_op, &mut rng);
    drop(big_op);

    // 6) M1-R2: All-text Variable Top-N (`ORDER BY varchar LIMIT K` with `Naming::Driver` and
    //    `keys.words().is_none() && keys.row_key() == Some(0)`) defers id reading/encoding until
    //    after `select()` and produces exact ordered results for both `is_first` directions.
    let text_rows: Vec<Row> = (0..500i64)
        .map(|i| {
            let text = match i % 23 {
                0 => None,
                1 => Some(vec![]),
                _ => Some(format!("k{:03}_shared_prefix_{:04}", (i * 19) % 31, i).into_bytes()),
            };
            vec![text, long(i * 10), long(500 - i)]
        })
        .collect();
    let text_rel = Relation::new(
        vec![SqlType::VARCHAR, SqlType::LONG, SqlType::LONG],
        text_rows,
        1,
        &mut rng,
    );
    let text_shape = Shape {
        drivers: 2,
        morsel_rows: 100,
        batch_rows: 32,
        has_threads: false,
    };
    let mut text_q = Query::new(text_rel, vec![(0, ASC)], vec![0, 1]);
    for is_first in [true, false] {
        for has_ids in [true, false] {
            text_q.has_ids = has_ids;
            text_q.limit = Limit { rows: 12, is_first, is_presorted: false };
            let text_op = text_q.run(text_shape, &tas.allocator(), &mut rng).unwrap();
            text_q.check_order(&text_op, &mut rng);
            drop(text_op);
        }
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

/// Every plan makes them, so they allocate the lists that they have and no other ones: the keys,
/// under a LIMIT too, and the columns, the numbers and the layout of the values.
#[test]
fn keys_and_shape_allocate_their_lists_alone() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let key = |column, ty: SqlType| KeyDesc { column, ty: ty.code(), ..KeyDesc::default() };
    let keys = [key(0, SqlType::LONG), key(1, SqlType::INT)];
    let typed = |column, ty: SqlType| TypedColumn { column, ty: ty.code() };
    // the keys tell the first two
    let columns = [
        typed(0, SqlType::LONG),
        typed(1, SqlType::INT),
        typed(2, SqlType::DOUBLE),
        typed(3, SqlType::VARCHAR),
    ];
    let spec = Spec {
        keys: &keys,
        columns: &columns,
        dictionaries: &[],
        locator: Some(7),
        has_ids: false,
        tie_mask: 0,
        is_reversed: false,
        limit: Limit { rows: 10, ..Limit::NONE },
        skip_first: 0,
        skip_last: 0,
        drivers: 1,
        expected_rows: 0,
    };
    // SAFETY: no key has a dictionary.
    let keys = unsafe { super::keys_of(&spec, &[], super::Naming::Driver, &allocator) }.unwrap();
    assert_eq!((tas.malloc_count(), tas.realloc_count()), (1, 0));
    let shape = super::rows::Shape::new(&columns, spec.locator, Some(&keys), &allocator).unwrap();
    assert_eq!((tas.malloc_count(), tas.realloc_count()), (4, 0));
    let types: Vec<_> = shape.layout.fields().iter().map(|field| field.ty).collect();
    assert_eq!(types, [SqlType::DOUBLE, SqlType::VARCHAR, SqlType::LONG]);
    assert_eq!(shape.fields[..], [0, 1, 2]);
}

#[test]
fn read_locators_handles_empty_reversed_and_error_paths() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let shape = Shape {
        drivers: 1,
        morsel_rows: 100,
        batch_rows: 32,
        has_threads: false,
    };

    // 1) Empty result (rows.len() == 0): succeeds with locator: Some(...), fails with None.
    for columns in [vec![], vec![0]] {
        let empty = Relation::new(vec![SqlType::LONG, SqlType::LONG], vec![], 1, &mut rng);
        let mut with_locator = Query::new(empty, vec![(0, ASC)], columns.clone());
        with_locator.locator = Some(17);
        with_locator.has_ids = true;
        let op = with_locator.run(shape, &allocator, &mut rng).unwrap();
        assert_eq!(op.rows(), 0);
        op.read_locators(0, &mut []).unwrap();
        assert!(op.read_locators(0, &mut [0]).is_err());
        assert!(op.read_locators(1, &mut []).is_err());
        drop(op);

        let empty = Relation::new(vec![SqlType::LONG, SqlType::LONG], vec![], 1, &mut rng);
        let without_locator = Query::new(empty, vec![(0, ASC)], columns);
        let op = without_locator.run(shape, &allocator, &mut rng).unwrap();
        assert_eq!(op.rows(), 0);
        assert!(op.read_locators(0, &mut []).is_err());
        drop(op);
    }

    // 2) Non-empty error paths: Step::Push, out-of-bounds, usize::MAX, Step::Trimmed.
    {
        let rows: Vec<Row> = (0..12i64)
            .map(|i| vec![long((i * 5) % 12), long(i * 100), long(1_000 + i)])
            .collect();
        let rel = Relation::new(
            vec![SqlType::LONG, SqlType::LONG, SqlType::LONG],
            rows,
            1,
            &mut rng,
        );
        let mut q = Query::new(rel, vec![(0, ASC)], vec![]);
        q.locator = Some(77);
        q.has_ids = true;
        let mut op = q.operator(1, &allocator).unwrap();
        q.push_to(&op, shape, &mut rng).unwrap();
        // Step::Push must fail.
        assert!(op.read_locators(0, &mut []).is_err());
        assert!(op.read_locators(0, &mut [0]).is_err());
        q.complete(&mut op, shape).unwrap();
        assert_eq!(op.rows(), 12);
        // Out-of-bounds & overflow checks.
        assert!(op.read_locators(12, &mut [0]).is_err());
        assert!(op.read_locators(11, &mut [0; 2]).is_err());
        assert!(op.read_locators(13, &mut []).is_err());
        assert!(op.read_locators(usize::MAX, &mut []).is_err());
        assert!(op.read_locators(usize::MAX, &mut [0]).is_err());
        // Step::Trimmed must fail.
        op.trim_idle().unwrap();
        assert!(op.read_locators(0, &mut []).is_err());
        assert!(op.read_locators(0, &mut [0]).is_err());
        drop(op);
    }

    // 3) Reversed input (`is_reversed == true`) with `locator: Some(...)`, both empty and
    //    non-empty, with and without payload columns.
    for columns in [vec![], vec![0, 1]] {
        let rows: Vec<Row> = (0..25i64)
            .map(|i| vec![long(100 - i), long(i * 3), long(5_000 + i * 7)])
            .collect();
        let rel = Relation::new(
            vec![SqlType::LONG, SqlType::LONG, SqlType::LONG],
            rows,
            1,
            &mut rng,
        );
        let offset = 123u64;
        let mut q = Query::new(rel, vec![(0, ASC)], columns.clone());
        q.is_reversed = true;
        q.locator = Some(offset);
        q.has_ids = true;
        let op = q.run(shape, &allocator, &mut rng).unwrap();
        q.check_order(&op, &mut rng);
        let expected: Vec<u64> = (0..25u64)
            .rev()
            .map(|i| (5_000 + i * 7).wrapping_add(offset))
            .collect();
        let mut actual = vec![0u64; 25];
        op.read_locators(0, &mut []).unwrap();
        op.read_locators(0, &mut actual[..10]).unwrap();
        op.read_locators(10, &mut actual[10..]).unwrap();
        assert_eq!(actual, expected);
        assert!(op.read_locators(25, &mut [0]).is_err());
        drop(op);

        // Empty reversed input with locator.
        let empty = Relation::new(
            vec![SqlType::LONG, SqlType::LONG, SqlType::LONG],
            vec![],
            1,
            &mut rng,
        );
        let mut q = Query::new(empty, vec![(0, ASC)], columns);
        q.is_reversed = true;
        q.locator = Some(offset);
        q.has_ids = true;
        let op = q.run(shape, &allocator, &mut rng).unwrap();
        assert_eq!(op.rows(), 0);
        op.read_locators(0, &mut []).unwrap();
        assert!(op.read_locators(0, &mut [0]).is_err());
        drop(op);
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn locator_coexists_with_told_keys_across_types_orders_and_limits() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let shape = Shape {
        drivers: 3,
        morsel_rows: 128,
        batch_rows: 64,
        has_threads: true,
    };

    // 1. 1 LONG, 2 LONG, INT + LONG, and composite (LONG told + DOUBLE/SYMBOL non-told) with locator.
    type ToldCase = (Vec<SqlType>, Vec<(usize, Order)>, Vec<usize>);
    let told_cases: &[ToldCase] = &[
        (vec![SqlType::LONG], vec![(0, ASC)], vec![0]),
        (
            vec![SqlType::LONG],
            vec![(0, Order { is_desc: true, nulls_first: Some(true) })],
            vec![0],
        ),
        (
            vec![SqlType::LONG],
            vec![(0, Order { is_desc: true, nulls_first: Some(false) })],
            vec![0],
        ),
        (
            vec![SqlType::LONG, SqlType::LONG],
            vec![
                (0, ASC),
                (1, Order { is_desc: true, nulls_first: Some(true) }),
            ],
            vec![0, 1],
        ),
        (
            vec![SqlType::INT, SqlType::LONG],
            vec![(0, ASC), (1, ASC)],
            vec![1, 0],
        ),
        // Duplicate told key column in output projection.
        (vec![SqlType::LONG], vec![(0, ASC)], vec![0, 0]),
        // Composite key: col 0 (LONG, told) + col 1 (DOUBLE, not told); only col 0 projected + locator.
        (
            vec![SqlType::LONG, SqlType::DOUBLE],
            vec![(0, ASC), (1, Order { is_desc: true, nulls_first: None })],
            vec![0],
        ),
        // All other told scalar/wide fixed types individually with locator.
        (vec![SqlType::BOOLEAN], vec![(0, ASC)], vec![0]),
        (vec![SqlType::BYTE], vec![(0, ASC)], vec![0]),
        (vec![SqlType::SHORT], vec![(0, ASC)], vec![0]),
        (vec![SqlType::CHAR], vec![(0, ASC)], vec![0]),
        (vec![SqlType::IPV4], vec![(0, ASC)], vec![0]),
        (vec![SqlType::DATE], vec![(0, ASC)], vec![0]),
        (vec![SqlType::TIMESTAMP_MICRO], vec![(0, ASC)], vec![0]),
        (vec![SqlType::TIMESTAMP_NANO], vec![(0, ASC)], vec![0]),
        (vec![SqlType::UUID], vec![(0, ASC)], vec![0]),
        (vec![SqlType::LONG256], vec![(0, ASC)], vec![0]),
        (vec![SqlType::decimal(2, 0)], vec![(0, ASC)], vec![0]),
        (vec![SqlType::decimal(18, 4)], vec![(0, ASC)], vec![0]),
        (vec![SqlType::decimal(38, 6)], vec![(0, ASC)], vec![0]),
        (vec![SqlType::decimal(76, 8)], vec![(0, ASC)], vec![0]),
    ];

    for (key_types, keys, columns) in told_cases {
        let mut types = key_types.clone();
        // Extra payload column not passed in `columns` (fetched via locator in SQL).
        types.push(SqlType::VARCHAR);
        // Row id column (last column in Query).
        types.push(SqlType::LONG);
        let rows_count = 600usize;
        let mut lines = Vec::with_capacity(rows_count);
        for id in 0..rows_count as i64 {
            let mut row: Row = key_types
                .iter()
                .map(|&ty| cell(ty, rng.random_range(0..15), false))
                .collect();
            row.push(cell(SqlType::VARCHAR, id as u64, true));
            row.push(long((id + 1) * 7));
            lines.push(row);
        }
        let relation = Relation::new(types, lines, 1, &mut rng);
        let mut query = Query::new(relation, keys.clone(), columns.clone());
        query.locator = Some(1 << 40);
        query.has_ids = true;

        for (limit, skip_first, skip_last, tie_mask) in [
            (Limit::NONE, 0, 0, 0u64),
            (Limit::NONE, 0, 0, u64::MAX),
            (
                Limit { rows: 25, is_first: true, is_presorted: false },
                3,
                2,
                0,
            ),
            (
                Limit { rows: 25, is_first: false, is_presorted: false },
                2,
                1,
                0,
            ),
        ] {
            // 32-byte key (LONG256/DECIMAL256) with tie_mask != 0 exceeds MAX_FIXED_BYTES (32 + 8 = 40),
            // so `Naming::Locator` applies when total key bytes + row_key fit in 32 bytes.
            let key_bytes: usize = key_types
                .iter()
                .map(|ty| ty.fixed_width().unwrap_or(0))
                .sum();
            let is_locator_expected = key_bytes + if tie_mask != 0 { 8 } else { 0 } <= 32;

            query.tie_mask = tie_mask;
            query.limit = limit;
            query.skip_first = skip_first;
            query.skip_last = skip_last;

            let tas = TestAllocatorState::new();
            let order_by = query.run(shape, &tas.allocator(), &mut rng).unwrap();
            assert_eq!(
                matches!(order_by.naming, super::Naming::Locator(offset) if offset == 1 << 40),
                is_locator_expected,
                "types={key_types:?} tie_mask={tie_mask:#x} limit={limit:?} naming={:?}",
                order_by.naming
            );
            // Read twice to verify cursor.toTop() idempotency on Naming::Locator + told keys.
            query.check_order(&order_by, &mut rng);
            query.check_order(&order_by, &mut rng);
            drop(order_by);
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }
}

#[test]
fn locator_falls_back_when_columns_contain_non_told_keys() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let shape = Shape {
        drivers: 2,
        morsel_rows: 100,
        batch_rows: 50,
        has_threads: false,
    };

    // Non-told key types projected in `columns` must NOT pick `Naming::Locator`.
    for ty in [
        SqlType::FLOAT,
        SqlType::DOUBLE,
        SqlType::SYMBOL,
        SqlType::VARCHAR,
        SqlType::STRING,
        SqlType::LONG128,
    ] {
        let mut lines = Vec::with_capacity(200);
        for id in 0..200i64 {
            let val = match ty {
                SqlType::FLOAT if id % 7 == 0 => Some((-0.0f32).to_le_bytes().to_vec()),
                SqlType::FLOAT if id % 7 == 1 => Some(0.0f32.to_le_bytes().to_vec()),
                SqlType::DOUBLE if id % 7 == 0 => Some((-0.0f64).to_le_bytes().to_vec()),
                SqlType::DOUBLE if id % 7 == 1 => Some(0.0f64.to_le_bytes().to_vec()),
                _ => cell(ty, rng.random_range(0..20), false),
            };
            lines.push(vec![val, long(id * 3 + 1)]);
        }
        let relation = Relation::new(vec![ty, SqlType::LONG], lines, 1, &mut rng);
        let mut query = Query::new(relation, vec![(0, ASC)], vec![0]);
        query.locator = Some(1 << 40);
        query.has_ids = true;
        let tas = TestAllocatorState::new();
        let order_by = query.run(shape, &tas.allocator(), &mut rng).unwrap();
        assert!(
            !matches!(order_by.naming, super::Naming::Locator(_)),
            "non-told type {ty:?} must not use Naming::Locator"
        );
        query.check_order(&order_by, &mut rng);
        drop(order_by);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // Composite key with a text key: even the LONG column is not told (variable-size entry).
    let lines: Vec<Row> = (0..120i64)
        .map(|id| {
            vec![
                long(id % 11),
                cell(SqlType::VARCHAR, (id % 17) as u64, false),
                long(id),
            ]
        })
        .collect();
    let relation = Relation::new(
        vec![SqlType::LONG, SqlType::VARCHAR, SqlType::LONG],
        lines,
        1,
        &mut rng,
    );
    let mut query = Query::new(relation, vec![(0, ASC), (1, ASC)], vec![0]);
    query.locator = Some(1 << 40);
    query.has_ids = true;
    let tas = TestAllocatorState::new();
    let order_by = query.run(shape, &tas.allocator(), &mut rng).unwrap();
    assert!(!matches!(order_by.naming, super::Naming::Locator(_)));
    query.check_order(&order_by, &mut rng);
    drop(order_by);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn renew_transitions_between_locator_and_stored_rows() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let shape = Shape {
        drivers: 2,
        morsel_rows: 128,
        batch_rows: 64,
        has_threads: false,
    };
    let lines: Vec<Row> = (0..250i64)
        .map(|id| {
            vec![
                long((id * 37) % 23),
                cell(SqlType::SYMBOL, (id % 7) as u64, false),
                long(id * 5 + 3),
                long(id + 1),
            ]
        })
        .collect();
    let relation = Relation::new(
        vec![SqlType::LONG, SqlType::SYMBOL, SqlType::LONG, SqlType::LONG],
        lines,
        1,
        &mut rng,
    );

    let mut query = Query::new(relation, vec![(0, ASC), (1, ASC)], vec![0]);
    query.locator = Some(1 << 40);
    query.has_ids = true;
    query.knows_symbols = false;

    let tas = TestAllocatorState::new();
    let mut order_by = query.operator(shape.drivers, &tas.allocator()).unwrap();

    // 1. No LIMIT + growing symbol dict -> ranked fixed entries -> col 0 told -> Naming::Locator.
    query.push_to(&order_by, shape, &mut rng).unwrap();
    query.complete(&mut order_by, shape).unwrap();
    assert!(matches!(order_by.naming, super::Naming::Locator(_)));
    query.check_order(&order_by, &mut rng);

    // 2. Renew with LIMIT + unknown symbol dict -> unranked variable entries -> Naming::Driver.
    query.limit = Limit { rows: 20, is_first: true, is_presorted: false };
    query
        .with_spec(shape.drivers, |spec| unsafe { order_by.renew(spec) })
        .unwrap();
    assert_eq!(order_by.naming, super::Naming::Driver);
    query.push_to(&order_by, shape, &mut rng).unwrap();
    query.complete(&mut order_by, shape).unwrap();
    query.check_order(&order_by, &mut rng);

    // 3. Renew with LIMIT + known small static symbol dict -> ranked fixed entries -> Naming::Locator.
    query.knows_symbols = true;
    query
        .with_spec(shape.drivers, |spec| unsafe { order_by.renew(spec) })
        .unwrap();
    assert!(matches!(order_by.naming, super::Naming::Locator(_)));
    query.push_to(&order_by, shape, &mut rng).unwrap();
    query.complete(&mut order_by, shape).unwrap();
    query.check_order(&order_by, &mut rng);

    // 4. Renew adding a non-key column (col 2) -> must switch away from Naming::Locator.
    query.columns = vec![0, 2];
    query.limit = Limit::NONE;
    query
        .with_spec(shape.drivers, |spec| unsafe { order_by.renew(spec) })
        .unwrap();
    assert_eq!(order_by.naming, super::Naming::Driver);
    query.push_to(&order_by, shape, &mut rng).unwrap();
    query.complete(&mut order_by, shape).unwrap();
    query.check_order(&order_by, &mut rng);

    // 5. Renew back to told-only col 0 + locator -> back to Naming::Locator.
    query.columns = vec![0];
    query
        .with_spec(shape.drivers, |spec| unsafe { order_by.renew(spec) })
        .unwrap();
    assert!(matches!(order_by.naming, super::Naming::Locator(_)));
    query.push_to(&order_by, shape, &mut rng).unwrap();
    query.complete(&mut order_by, shape).unwrap();
    query.check_order(&order_by, &mut rng);

    drop(order_by);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn renew_upgrades_driver_to_locator_with_symbol_key() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let shape = Shape {
        drivers: 2,
        morsel_rows: 128,
        batch_rows: 64,
        has_threads: false,
    };
    // 3 * LONG (24B) + SYMBOL (4B growing):
    // - Under Naming::Driver (has_ids=true -> +8B row key = 36B > 32B): variable entries.
    // - Under Naming::Locator (tie_mask=0 -> no row key = 28B <= 32B): fixed entries, cols 0..3 told.
    let lines: Vec<Row> = (0..200i64)
        .map(|id| {
            vec![
                long((id * 17) % 19),
                long((id * 29) % 13),
                long(id * 3),
                cell(SqlType::SYMBOL, (id % 5) as u64, false),
                long(id + 1),
            ]
        })
        .collect();
    let relation = Relation::new(
        vec![
            SqlType::LONG,
            SqlType::LONG,
            SqlType::LONG,
            SqlType::SYMBOL,
            SqlType::LONG,
        ],
        lines,
        1,
        &mut rng,
    );
    let mut query = Query::new(
        relation,
        vec![(0, ASC), (1, ASC), (2, ASC), (3, ASC)],
        vec![0, 1, 2],
    );
    query.locator = Some(1 << 40);
    query.has_ids = true;
    query.tie_mask = 0;
    query.knows_symbols = false;
    query.limit = Limit { rows: 20, is_first: true, is_presorted: false };

    let tas = TestAllocatorState::new();
    let mut order_by = query.operator(shape.drivers, &tas.allocator()).unwrap();

    // 1. LIMIT + unknown symbol dict -> unranked variable entries -> Naming::Driver.
    assert_eq!(order_by.naming, super::Naming::Driver);
    query.push_to(&order_by, shape, &mut rng).unwrap();
    query.complete(&mut order_by, shape).unwrap();
    query.check_order(&order_by, &mut rng);

    // 2. Renew to Limit::NONE (4B growing ranked symbol) -> must upgrade to Naming::Locator
    //    even though keys_of(spec, Naming::Driver) would still yield variable entries (36B > 32B).
    query.limit = Limit::NONE;
    query
        .with_spec(shape.drivers, |spec| unsafe { order_by.renew(spec) })
        .unwrap();
    assert!(matches!(order_by.naming, super::Naming::Locator(offset) if offset == 1 << 40));
    query.push_to(&order_by, shape, &mut rng).unwrap();
    query.complete(&mut order_by, shape).unwrap();
    query.check_order(&order_by, &mut rng);

    // 3. Renew to LIMIT + known small symbol dict (1B rank -> 25B <= 32B) -> stays Naming::Locator.
    query.limit = Limit { rows: 25, is_first: true, is_presorted: false };
    query.knows_symbols = true;
    query
        .with_spec(shape.drivers, |spec| unsafe { order_by.renew(spec) })
        .unwrap();
    assert!(matches!(order_by.naming, super::Naming::Locator(offset) if offset == 1 << 40));
    query.push_to(&order_by, shape, &mut rng).unwrap();
    query.complete(&mut order_by, shape).unwrap();
    query.check_order(&order_by, &mut rng);

    // 4. Renew back to LIMIT + unknown symbol dict -> downgrades cleanly to Naming::Driver.
    query.knows_symbols = false;
    query
        .with_spec(shape.drivers, |spec| unsafe { order_by.renew(spec) })
        .unwrap();
    assert_eq!(order_by.naming, super::Naming::Driver);
    query.push_to(&order_by, shape, &mut rng).unwrap();
    query.complete(&mut order_by, shape).unwrap();
    query.check_order(&order_by, &mut rng);

    drop(order_by);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn locator_with_told_keys_handles_empty_and_single_row() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let shape = Shape {
        drivers: 2,
        morsel_rows: 64,
        batch_rows: 32,
        has_threads: false,
    };

    for row_count in [0usize, 1usize] {
        let lines: Vec<Row> = (0..row_count as i64)
            .map(|id| {
                vec![
                    long(42 + id),
                    cell(SqlType::VARCHAR, 7, true),
                    long(100 + id),
                ]
            })
            .collect();
        let relation = Relation::new(
            vec![SqlType::LONG, SqlType::VARCHAR, SqlType::LONG],
            lines,
            1,
            &mut rng,
        );
        let mut query = Query::new(relation, vec![(0, ASC)], vec![0]);
        query.locator = Some(1 << 40);
        query.has_ids = true;

        let tas = TestAllocatorState::new();
        let order_by = query.run(shape, &tas.allocator(), &mut rng).unwrap();
        assert!(matches!(order_by.naming, super::Naming::Locator(offset) if offset == 1 << 40));
        assert_eq!(order_by.rows(), row_count);

        let mut batch = RowBatch::new(&tas.allocator());
        order_by.read(0, row_count, &mut batch).unwrap();
        assert_eq!(batch.rows(), row_count);
        if row_count == 1 {
            let got = read(batch.columns(), 1);
            assert_eq!(got, vec![vec![long(42), long((1i64 << 40) + 100)]]);
        }
        // Zero-row read at start must also succeed on both 0-row and 1-row results.
        order_by.read(0, 0, &mut batch).unwrap();
        assert_eq!(batch.rows(), 0);

        drop(batch);
        drop(order_by);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn trim_extra_drivers_drops_non_zero_drivers_and_allows_renew() {
    use crate::kernel::lists::Excess;

    let mut rng = StdRng::seed_from_u64(0x637_0005);
    let shape = Shape {
        drivers: 4,
        morsel_rows: 256,
        batch_rows: 128,
        has_threads: false,
    };
    let rows: Vec<Row> = (0..1_024i64)
        .map(|i| {
            vec![
                long((i * 37) % 1_000),
                Some(format!("payload_{i:04}_{}", "x".repeat(64)).into_bytes()),
            ]
        })
        .collect();
    let relation = Relation::new(vec![SqlType::LONG, SqlType::VARCHAR], rows, 1, &mut rng);
    let mut query = Query::new(relation, vec![(0, ASC)], vec![0, 1]);
    query.limit = Limit { rows: 10, is_first: true, is_presorted: false };

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let mut order_by = query.run(shape, &alloc, &mut rng).unwrap();
    let expected = query.output(&query.model());
    assert_eq!(query.read(&order_by, &alloc, &mut rng).unwrap(), expected);

    // Before trim_idle (Step::Done), trim_extra_drivers must be a no-op.
    let rss_done = tas.rss_mem_used();
    let mut probe = Excess::new(usize::MAX);
    order_by.trim_extra_drivers(&mut probe);
    assert_eq!(tas.rss_mem_used(), rss_done);

    // After trim_idle (Step::Trimmed), Excess(0) must keep all active drivers warm.
    order_by.trim_idle().unwrap();
    let rss_trimmed = tas.rss_mem_used();
    let mut zero = Excess::new(0);
    order_by.trim_extra_drivers(&mut zero);
    assert_eq!(tas.rss_mem_used(), rss_trimmed);

    // Excess > 0 drops drivers 1..N, reduces RSS, and charges excess.
    let mut trim_one = Excess::new(1);
    order_by.trim_extra_drivers(&mut trim_one);
    let rss_after = tas.rss_mem_used();
    assert!(
        rss_after < rss_trimmed,
        "expected trim_extra_drivers to free extra driver memory ({rss_after} < {rss_trimmed})"
    );
    assert!(
        !trim_one.has_more(),
        "expected trim_extra_drivers to charge excess for dropped drivers"
    );

    // Renewing and re-running with all 4 drivers produces exact results and frees cleanly.
    query
        .with_spec(shape.drivers, |spec| unsafe { order_by.renew(spec) })
        .unwrap();
    for (driver, start) in (0..shape.drivers).map(|d| (d, d * shape.morsel_rows)) {
        query
            .push(
                &order_by,
                driver,
                driver as u64,
                start..start + shape.morsel_rows,
                &mut rng,
            )
            .unwrap();
    }
    query.complete(&mut order_by, shape).unwrap();
    assert_eq!(query.read(&order_by, &alloc, &mut rng).unwrap(), expected);

    drop(order_by);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn bar_bound_covers_types_orders_nulls_limits_and_multi_key() {
    use crate::parquet_read::{
        FILTER_OP_GE, FILTER_OP_IS_NULL, FILTER_OP_LE, FILTER_OP_NULL_MATCHING_FLAG,
    };

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let mut rng = StdRng::seed_from_u64(0xB4B0_0D51);

    // 1. Unlimited sort never exposes a bar bound.
    {
        let rows: Vec<Row> = (0..100i64).map(|i| vec![long(i)]).collect();
        let rel = Relation::new(vec![SqlType::LONG], rows, 1, &mut rng);
        let q_unlim = Query::new(rel, vec![(0, Order::default())], vec![0]);
        let ob = q_unlim.operator(1, &alloc).unwrap();
        q_unlim.push(&ob, 0, 0, 0..100, &mut rng).unwrap();
        assert_eq!(ob.bar_bound(), None);
    }

    // 2. Before compaction (< 2 * limit rows), bar_bound is None; after compaction it activates.
    {
        let rows: Vec<Row> = (0..50i64).map(|i| vec![long(100 - i)]).collect();
        let rel = Relation::new(vec![SqlType::LONG], rows, 1, &mut rng);
        let mut q = Query::new(rel, vec![(0, Order::default())], vec![0]);
        q.limit = Limit { rows: 10, is_first: true, is_presorted: false };
        let ob = q.operator(1, &alloc).unwrap();
        q.push(&ob, 0, 0, 0..15, &mut rng).unwrap();
        assert_eq!(ob.bar_bound(), None);
        q.push(&ob, 0, 1, 15..50, &mut rng).unwrap();
        assert_eq!(
            ob.bar_bound(),
            Some((FILTER_OP_LE | FILTER_OP_NULL_MATCHING_FLAG, 60u64))
        );
    }

    // 3. All 4 (ASC/DESC) x (NULLS FIRST/LAST) x (is_first true/false) combinations on LONG with NULLs.
    let orders = [
        Order { is_desc: false, nulls_first: Some(true) },
        Order { is_desc: false, nulls_first: Some(false) },
        Order { is_desc: true, nulls_first: Some(true) },
        Order { is_desc: true, nulls_first: Some(false) },
    ];
    for &order in &orders {
        for is_first in [true, false] {
            let mut rows: Vec<Row> =
                vec![vec![null_of(SqlType::LONG)], vec![null_of(SqlType::LONG)]];
            for i in 1..=30i64 {
                rows.push(vec![long(i * 10)]);
            }
            let rel = Relation::new(vec![SqlType::LONG], rows, 1, &mut rng);
            let mut q = Query::new(rel, vec![(0, order)], vec![0]);
            q.limit = Limit { rows: 5, is_first, is_presorted: false };
            let ob = q.operator(1, &alloc).unwrap();
            q.push(&ob, 0, 0, 0..32, &mut rng).unwrap();

            let nulls_go_first = order.nulls_first.unwrap();
            let keep_le = order.is_desc != is_first;
            let nulls_survive = nulls_go_first == is_first;
            let expected_val: i64 = match (keep_le, nulls_survive) {
                (true, true) => 30,
                (true, false) => 50,
                (false, true) => 280,
                (false, false) => 260,
            };
            let expected_op = (if keep_le { FILTER_OP_LE } else { FILTER_OP_GE })
                | if nulls_survive {
                    FILTER_OP_NULL_MATCHING_FLAG
                } else {
                    0
                };
            assert_eq!(
                ob.bar_bound(),
                Some((expected_op, expected_val as u64)),
                "order={order:?}, is_first={is_first}"
            );

            // All-NULL winning bar: 20 NULLs + 10 non-NULLs -> limit 5 puts bar on NULL.
            let mut null_heavy: Vec<Row> = (0..20).map(|_| vec![null_of(SqlType::LONG)]).collect();
            for i in 1..=10i64 {
                null_heavy.push(vec![long(i * 10)]);
            }
            let rel_n = Relation::new(vec![SqlType::LONG], null_heavy, 1, &mut rng);
            let mut q_n = Query::new(rel_n, vec![(0, order)], vec![0]);
            q_n.limit = Limit { rows: 5, is_first, is_presorted: false };
            let ob_n = q_n.operator(1, &alloc).unwrap();
            q_n.push(&ob_n, 0, 0, 0..30, &mut rng).unwrap();
            if nulls_survive {
                assert_eq!(
                    ob_n.bar_bound(),
                    Some((FILTER_OP_IS_NULL, 0)),
                    "NULL bar at winning end: order={order:?}, is_first={is_first}"
                );
            } else {
                assert!(ob_n.bar_bound().is_some());
            }
        }
    }

    // 4. All supported scalar types: TIMESTAMP, DATE, INT, SHORT, BYTE, IPV4.
    {
        let cases: &[(SqlType, Vec<Row>, u8, u64)] = &[
            (
                SqlType::of(tag::TIMESTAMP as i32),
                (1..=30i64)
                    .map(|i| vec![Some((i * 100).to_le_bytes().to_vec())])
                    .collect(),
                FILTER_OP_LE | FILTER_OP_NULL_MATCHING_FLAG,
                500u64,
            ),
            (
                SqlType::TIMESTAMP_NANO,
                (1..=30i64)
                    .map(|i| vec![Some((i * 100).to_le_bytes().to_vec())])
                    .collect(),
                FILTER_OP_LE | FILTER_OP_NULL_MATCHING_FLAG,
                500u64,
            ),
            (
                SqlType::DATE,
                (1..=30i64)
                    .map(|i| vec![Some((i * 1000).to_le_bytes().to_vec())])
                    .collect(),
                FILTER_OP_LE | FILTER_OP_NULL_MATCHING_FLAG,
                5000u64,
            ),
            (
                SqlType::INT,
                (-15..15i32)
                    .map(|i| vec![Some(i.to_le_bytes().to_vec())])
                    .collect(),
                FILTER_OP_LE | FILTER_OP_NULL_MATCHING_FLAG,
                (-11i32) as u32 as u64,
            ),
            (
                SqlType::SHORT,
                (-15..15i16)
                    .map(|i| vec![Some(i.to_le_bytes().to_vec())])
                    .collect(),
                FILTER_OP_LE,
                (-11i32) as u32 as u64,
            ),
            (
                SqlType::BYTE,
                (-15..15i8)
                    .map(|i| vec![Some(i.to_le_bytes().to_vec())])
                    .collect(),
                FILTER_OP_LE,
                (-11i32) as u32 as u64,
            ),
            (
                SqlType::IPV4,
                (1..=30u32)
                    .map(|i| vec![Some((0x0A00_0000u32 + i).to_le_bytes().to_vec())])
                    .collect(),
                FILTER_OP_LE | FILTER_OP_NULL_MATCHING_FLAG,
                0x0A00_0005u64,
            ),
            (
                SqlType::FLOAT,
                (-15..15i32)
                    .map(|i| vec![Some(((i as f32) * 0.5).to_le_bytes().to_vec())])
                    .collect(),
                FILTER_OP_LE | FILTER_OP_NULL_MATCHING_FLAG,
                (-5.5f32).to_bits() as u64,
            ),
            (
                SqlType::DOUBLE,
                (-15..15i32)
                    .map(|i| vec![Some(((i as f64) * 0.25).to_le_bytes().to_vec())])
                    .collect(),
                FILTER_OP_LE | FILTER_OP_NULL_MATCHING_FLAG,
                (-2.75f64).to_bits(),
            ),
        ];
        for (ty, rows, expected_op, expected_bits) in cases {
            let rel = Relation::new(vec![*ty], rows.clone(), 1, &mut rng);
            let mut q = Query::new(rel, vec![(0, Order::default())], vec![0]);
            q.limit = Limit { rows: 5, is_first: true, is_presorted: false };
            let ob = q.operator(1, &alloc).unwrap();
            q.push(&ob, 0, 0, 0..rows.len(), &mut rng).unwrap();
            assert_eq!(
                ob.bar_bound(),
                Some((*expected_op, *expected_bits)),
                "type={ty}"
            );
        }

        // 4b. FLOAT and DOUBLE across all 4 (ASC/DESC) x (NULLS FIRST/LAST) x (is_first) with
        //     negative, -0.0, +0.0, positive, NaN, and +/-Infinity values.
        for &order in &orders {
            for is_first in [true, false] {
                let nulls_go_first = order.nulls_first.unwrap();
                let keep_le = order.is_desc != is_first;
                let nulls_survive = nulls_go_first == is_first;
                let expected_op = (if keep_le { FILTER_OP_LE } else { FILTER_OP_GE })
                    | if nulls_survive {
                        FILTER_OP_NULL_MATCHING_FLAG
                    } else {
                        0
                    };
                // 3 NULL-like values (NaN, +Inf, -Inf) + finite [-10.0, -9.0, ..., +19.0] (30 finite)
                let f32_vals: Vec<f32> = [f32::NAN, f32::INFINITY, f32::NEG_INFINITY]
                    .into_iter()
                    .chain((-10..20).map(|i| if i == 0 { -0.0f32 } else { i as f32 }))
                    .collect();
                let f32_rows: Vec<Row> = f32_vals
                    .iter()
                    .map(|v| vec![Some(v.to_le_bytes().to_vec())])
                    .collect();
                let rel_f = Relation::new(vec![SqlType::FLOAT], f32_rows, 1, &mut rng);
                let mut qf = Query::new(rel_f, vec![(0, order)], vec![0]);
                qf.limit = Limit { rows: 5, is_first, is_presorted: false };
                let ob_f = qf.operator(1, &alloc).unwrap();
                qf.push(&ob_f, 0, 0, 0..f32_vals.len(), &mut rng).unwrap();
                let expected_f32: f32 = match (keep_le, nulls_survive) {
                    (true, true) => -9.0,
                    (true, false) => -6.0,
                    (false, true) => 18.0,
                    (false, false) => 15.0,
                };
                assert_eq!(
                    ob_f.bar_bound(),
                    Some((expected_op, expected_f32.to_bits() as u64)),
                    "FLOAT order={order:?} is_first={is_first}"
                );

                let f64_rows: Vec<Row> = f32_vals
                    .iter()
                    .map(|&v| vec![Some((v as f64).to_le_bytes().to_vec())])
                    .collect();
                let rel_d = Relation::new(vec![SqlType::DOUBLE], f64_rows, 1, &mut rng);
                let mut qd = Query::new(rel_d, vec![(0, order)], vec![0]);
                qd.limit = Limit { rows: 5, is_first, is_presorted: false };
                let ob_d = qd.operator(1, &alloc).unwrap();
                qd.push(&ob_d, 0, 0, 0..f32_vals.len(), &mut rng).unwrap();
                assert_eq!(
                    ob_d.bar_bound(),
                    Some((expected_op, (expected_f32 as f64).to_bits())),
                    "DOUBLE order={order:?} is_first={is_first}"
                );

                // NULL/Inf-heavy DOUBLE: bar falls on NULL -> FILTER_OP_IS_NULL when nulls_survive.
                let mut null_heavy_d: Vec<Row> = (0..20usize)
                    .map(|i| {
                        let v = if i.is_multiple_of(2) {
                            f64::NAN
                        } else {
                            f64::INFINITY
                        };
                        vec![Some(v.to_le_bytes().to_vec())]
                    })
                    .collect();
                for i in 1..=10 {
                    null_heavy_d.push(vec![Some((i as f64).to_le_bytes().to_vec())]);
                }
                let rel_dn = Relation::new(vec![SqlType::DOUBLE], null_heavy_d, 1, &mut rng);
                let mut qdn = Query::new(rel_dn, vec![(0, order)], vec![0]);
                qdn.limit = Limit { rows: 5, is_first, is_presorted: false };
                let ob_dn = qdn.operator(1, &alloc).unwrap();
                qdn.push(&ob_dn, 0, 0, 0..30, &mut rng).unwrap();
                if nulls_survive {
                    assert_eq!(ob_dn.bar_bound(), Some((FILTER_OP_IS_NULL, 0)));
                } else {
                    assert!(ob_dn.bar_bound().is_some());
                }
            }
        }
    }

    // 5. Multi-key sorts: Fixed (INT + LONG packed into word 0) and Variable (LONG + VARCHAR, Q26 shape).
    {
        let rows: Vec<Row> = (0..40i32)
            .map(|i| vec![Some((i / 4).to_le_bytes().to_vec()), long((40 - i) as i64)])
            .collect();
        let rel = Relation::new(vec![SqlType::INT, SqlType::LONG], rows, 1, &mut rng);
        let mut q = Query::new(
            rel,
            vec![(0, Order::default()), (1, Order::default())],
            vec![0, 1],
        );
        q.limit = Limit { rows: 6, is_first: true, is_presorted: false };
        let ob = q.operator(1, &alloc).unwrap();
        q.push(&ob, 0, 0, 0..40, &mut rng).unwrap();
        assert_eq!(
            ob.bar_bound(),
            Some((FILTER_OP_LE | FILTER_OP_NULL_MATCHING_FLAG, 1u64))
        );

        let rows_q26: Vec<Row> = (0..50i64)
            .map(|i| {
                vec![
                    long(1000 + (i / 3)),
                    Some(format!("search_phrase_{:02}", 50 - i).into_bytes()),
                ]
            })
            .collect();
        let rel_q26 = Relation::new(vec![SqlType::LONG, SqlType::VARCHAR], rows_q26, 1, &mut rng);
        let mut q26 = Query::new(
            rel_q26,
            vec![(0, Order::default()), (1, Order::default())],
            vec![0, 1],
        );
        q26.limit = Limit { rows: 10, is_first: true, is_presorted: false };
        let ob26 = q26.operator(1, &alloc).unwrap();
        q26.push(&ob26, 0, 0, 0..50, &mut rng).unwrap();
        assert_eq!(
            ob26.bar_bound(),
            Some((FILTER_OP_LE | FILTER_OP_NULL_MATCHING_FLAG, 1003u64))
        );
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn p1_18_cached_symbol_order_avoids_text_sort_and_filter_limit_skip_full_prerank() {
    use crate::kernel::expr::symbols::{SymbolsDesc, FLAG_UNIQUE};
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Build a unique 2,000-symbol dictionary whose keys are in reverse text order (`k=0` -> `"s01999"`,
    // `k=1999` -> `"s00000"`).
    let sym_count = 2_000usize;
    let mut offsets = Vec::with_capacity(sym_count);
    let mut values = Vec::new();
    for k in 0..sym_count {
        offsets.push(values.len() as u64);
        let text = format!("s{:05}", sym_count - 1 - k);
        let units: Vec<u16> = text.encode_utf16().collect();
        values.extend_from_slice(&(units.len() as i32).to_le_bytes());
        for u in units {
            values.extend_from_slice(&u.to_le_bytes());
        }
    }
    let real_desc = SymbolsDesc {
        offsets: offsets.as_ptr() as u64,
        values: values.as_ptr() as u64,
        values_size: values.len() as u64,
        count: sym_count as i32,
        flags: FLAG_UNIQUE,
        ..SymbolsDesc::default()
    };
    let sorted_keys: Vec<i32> = (0..sym_count as i32).rev().collect();
    let key_desc = [KeyDesc {
        column: 0,
        ty: SqlType::SYMBOL.code(),
        flags: 0,
        symbol_count: 0,
    }];
    let dicts = [&raw const real_desc as u64];

    // 1) Filtered query (`expected_rows == 0`) without cached order defers ranking to `Step::Rank`
    //    so only occurring symbols get ranked (no single-threaded full-dictionary pre-sort).
    let filtered_spec = Spec {
        keys: &key_desc,
        dictionaries: &dicts,
        columns: &[],
        locator: None,
        has_ids: false,
        tie_mask: 0,
        is_reversed: false,
        limit: Limit::NONE,
        skip_first: 0,
        skip_last: 0,
        drivers: 4,
        expected_rows: 0,
    };
    let filtered_keys =
        unsafe { super::keys_of(&filtered_spec, &[], super::Naming::Morsel, &alloc) }.unwrap();
    assert!(
        filtered_keys.keys()[0].is_pending(),
        "filtered SYMBOL ORDER BY must defer ranking to occurring symbols"
    );

    // 2) Small LIMIT (`limit = 10`) on 100k rows without cached order must NOT pre-rank all 2,000
    //    symbols upfront (falls back to unranked parallel Top-K bar pruning).
    let limit_spec = Spec {
        limit: Limit { rows: 10, is_first: true, is_presorted: false },
        expected_rows: 100_000,
        ..filtered_spec
    };
    let limit_keys =
        unsafe { super::keys_of(&limit_spec, &[], super::Naming::Driver, &alloc) }.unwrap();
    assert!(
        limit_keys.keys()[0].ranks().is_empty(),
        "LIMIT 10 without cached reader order must not pre-rank the whole dictionary"
    );

    // 3) With cached `sorted_orders` (as from `SymbolMapReader.copySortedKeysTo`), even LIMIT 10
    //    builds exact ranks in O(N) WITHOUT reading dictionary text bytes at all (verified by
    //    passing out-of-range offsets in `unreadable_text_desc` that would fail any text read!).
    let bogus_offsets = vec![u64::MAX; sym_count];
    let dummy_value = [0u8; 4];
    let unreadable_text_desc = SymbolsDesc {
        offsets: bogus_offsets.as_ptr() as u64,
        values: dummy_value.as_ptr() as u64,
        values_size: dummy_value.len() as u64,
        count: sym_count as i32,
        flags: FLAG_UNIQUE,
        ..SymbolsDesc::default()
    };
    let no_text_dicts = [&raw const unreadable_text_desc as u64];
    let sorted_order = [super::SortedOrderDesc {
        keys: sorted_keys.as_ptr(),
        count: sorted_keys.len() as i64,
    }];
    let cached_spec = Spec {
        dictionaries: &no_text_dicts,
        limit: Limit { rows: 10, is_first: true, is_presorted: false },
        expected_rows: 100_000,
        ..filtered_spec
    };
    let cached_keys =
        unsafe { super::keys_of(&cached_spec, &sorted_order, super::Naming::Driver, &alloc) }
            .unwrap();
    let full_spec = Spec {
        limit: Limit::NONE,
        expected_rows: 100_000,
        ..filtered_spec
    };
    let full_keys =
        unsafe { super::keys_of(&full_spec, &[], super::Naming::Morsel, &alloc) }.unwrap();
    assert_eq!(cached_keys.keys()[0].ranks(), full_keys.keys()[0].ranks());
    assert_eq!(cached_keys.keys()[0].ranks().len(), sym_count);

    drop((filtered_keys, limit_keys, cached_keys, full_keys, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn bar_prefilter_scan_covers_all_types_orders_nulls_floats_ties_and_tiers() {
    use super::{BAR_PREFILTER_INACTIVE, BAR_PREFILTER_MATCH_ALL, BAR_PREFILTER_UNSUPPORTED};
    use crate::kernel::simd::{Isa, Tier, WORD};

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let mut rng = StdRng::seed_from_u64(0xB4F1_7E21);
    let tiers: Vec<Tier> = Isa::ALL
        .iter()
        .copied()
        .filter(|isa| isa.is_supported())
        .map(|isa| Tier::new(isa).unwrap())
        .collect();

    let orders = [
        Order { is_desc: false, nulls_first: Some(true) },
        Order { is_desc: false, nulls_first: Some(false) },
        Order { is_desc: true, nulls_first: Some(true) },
        Order { is_desc: true, nulls_first: Some(false) },
    ];

    // 1. LONG across all 4 (ASC/DESC x NULLS FIRST/LAST) x (LIMIT K / LIMIT -K), including
    //    i64::MIN (NULL), i64::MIN+1, negative, 0, positive, i64::MAX, ties, absent, and renew().
    for &order in &orders {
        for is_first in [true, false] {
            let mut train: Vec<Row> =
                vec![vec![null_of(SqlType::LONG)], vec![null_of(SqlType::LONG)]];
            for i in -15i64..=15 {
                train.push(vec![long(i * 10)]);
            }
            let rel = Relation::new(vec![SqlType::LONG], train, 1, &mut rng);
            let mut q = Query::new(rel, vec![(0, order)], vec![0]);
            q.limit = Limit { rows: 5, is_first, is_presorted: false };
            let mut ob = q.operator(1, &alloc).unwrap();

            // Before compaction, bar is inactive.
            let mut out = vec![0u32; 128 + WORD];
            assert_eq!(ob.active_bar_word(), None);
            assert_eq!(
                ob.bar_prefilter_scan(&[], SqlType::LONG.code(), 0, false, &mut out)
                    .unwrap(),
                BAR_PREFILTER_INACTIVE
            );

            q.push(&ob, 0, 0, 0..33, &mut rng).unwrap();
            assert!(ob.active_bar_word().is_some());

            let nulls_go_first = order.nulls_first.unwrap();
            let keep_le = order.is_desc != is_first;
            let nulls_survive = nulls_go_first == is_first;
            let bar_val: i64 = match (keep_le, nulls_survive) {
                (true, true) => -130,
                (true, false) => -110,
                (false, true) => 130,
                (false, false) => 110,
            };

            // Probe 77 rows (covers 2x32 SIMD + 13 tail lanes), including boundary ties & extremes.
            let mut probe_vals: Vec<i64> = vec![
                i64::MIN,
                i64::MIN + 1,
                bar_val - 1,
                bar_val,
                bar_val + 1,
                0,
                i64::MAX - 1,
                i64::MAX,
            ];
            for i in -35i64..34 {
                probe_vals.push(i * 5);
            }
            let expected: Vec<u32> = probe_vals
                .iter()
                .enumerate()
                .filter_map(|(idx, &v)| {
                    let hit = if v == i64::MIN {
                        nulls_survive
                    } else if keep_le {
                        v <= bar_val
                    } else {
                        v >= bar_val
                    };
                    hit.then_some(idx as u32)
                })
                .collect();
            let bytes: Vec<u8> = probe_vals.iter().flat_map(|v| v.to_le_bytes()).collect();

            for &tier in &tiers {
                out.fill(0xDEAD_BEEF);
                let n = ob
                    .bar_prefilter_scan_with_tier(
                        tier,
                        &bytes,
                        SqlType::LONG.code(),
                        probe_vals.len(),
                        false,
                        &mut out,
                    )
                    .unwrap();
                assert_eq!(
                    n as usize,
                    expected.len(),
                    "tier={tier:?}, order={order:?}, is_first={is_first}"
                );
                assert_eq!(&out[..n as usize], &expected[..]);
            }

            // Absent column behaves identically to canonical NULL.
            let absent_res = ob
                .bar_prefilter_scan(&[], SqlType::LONG.code(), 50, true, &mut [])
                .unwrap();
            assert_eq!(
                absent_res,
                if nulls_survive {
                    BAR_PREFILTER_MATCH_ALL
                } else {
                    0
                }
            );

            // Bit-preserving LONG <-> TIMESTAMP/DATE scan compatibility works; INT is rejected.
            let n_ts = ob
                .bar_prefilter_scan(
                    &bytes,
                    SqlType::TIMESTAMP_MICRO.code(),
                    probe_vals.len(),
                    false,
                    &mut out,
                )
                .unwrap();
            assert_eq!(n_ts as usize, expected.len());
            let n_date = ob
                .bar_prefilter_scan(
                    &bytes,
                    SqlType::DATE.code(),
                    probe_vals.len(),
                    false,
                    &mut out,
                )
                .unwrap();
            assert_eq!(n_date as usize, expected.len());
            assert_eq!(
                ob.bar_prefilter_scan(
                    &bytes,
                    SqlType::INT.code(),
                    probe_vals.len(),
                    false,
                    &mut out
                )
                .unwrap(),
                BAR_PREFILTER_UNSUPPORTED
            );

            // renew() resets the bar back to inactive.
            q.with_spec(1, |spec| unsafe { ob.renew(spec) }).unwrap();
            assert_eq!(ob.active_bar_word(), None);
        }
    }

    // 2. FLOAT and DOUBLE: -0.0 == +0.0, NaN and +/-Infinity treated as NULL, all 4 orders x is_first.
    for &order in &orders {
        for is_first in [true, false] {
            let mut train_f64: Vec<Row> = vec![
                vec![Some(f64::NAN.to_le_bytes().to_vec())],
                vec![Some(f64::INFINITY.to_le_bytes().to_vec())],
            ];
            for i in -10..=10 {
                train_f64.push(vec![Some((i as f64 * 2.5).to_le_bytes().to_vec())]);
            }
            let rel = Relation::new(vec![SqlType::DOUBLE], train_f64, 1, &mut rng);
            let mut q = Query::new(rel, vec![(0, order)], vec![0]);
            q.limit = Limit { rows: 5, is_first, is_presorted: false };
            let ob = q.operator(1, &alloc).unwrap();
            q.push(&ob, 0, 0, 0..23, &mut rng).unwrap();

            let nulls_go_first = order.nulls_first.unwrap();
            let keep_le = order.is_desc != is_first;
            let nulls_survive = nulls_go_first == is_first;
            let bar_val: f64 = match (keep_le, nulls_survive) {
                (true, true) => -20.0,
                (true, false) => -15.0,
                (false, true) => 20.0,
                (false, false) => 15.0,
            };
            let mut probe: Vec<f64> = vec![
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY,
                -0.0,
                0.0,
                f64::MIN,
                f64::MAX,
                bar_val - 0.5,
                bar_val,
                bar_val + 0.5,
            ];
            for i in -30..30 {
                probe.push(i as f64);
            }
            let expected: Vec<u32> = probe
                .iter()
                .enumerate()
                .filter_map(|(idx, &v)| {
                    let hit = if !v.is_finite() {
                        nulls_survive
                    } else if keep_le {
                        v <= bar_val
                    } else {
                        v >= bar_val
                    };
                    hit.then_some(idx as u32)
                })
                .collect();
            let bytes: Vec<u8> = probe.iter().flat_map(|v| v.to_le_bytes()).collect();
            let mut out = vec![0u32; probe.len() + WORD];
            for &tier in &tiers {
                let n = ob
                    .bar_prefilter_scan_with_tier(
                        tier,
                        &bytes,
                        SqlType::DOUBLE.code(),
                        probe.len(),
                        false,
                        &mut out,
                    )
                    .unwrap();
                assert_eq!(
                    n as usize,
                    expected.len(),
                    "DOUBLE tier={tier:?}, order={order:?}, is_first={is_first}"
                );
                assert_eq!(&out[..n as usize], &expected[..]);
            }
            assert_eq!(
                ob.bar_prefilter_scan(&[], SqlType::DOUBLE.code(), 10, true, &mut [])
                    .unwrap(),
                if nulls_survive {
                    BAR_PREFILTER_MATCH_ALL
                } else {
                    0
                }
            );
            // FLOAT mismatch on DOUBLE key returns UNSUPPORTED.
            assert_eq!(
                ob.bar_prefilter_scan(&bytes, SqlType::FLOAT.code(), probe.len(), false, &mut out)
                    .unwrap(),
                BAR_PREFILTER_UNSUPPORTED
            );
        }
    }

    // 3. FLOAT, INT, SHORT, BYTE, IPV4, TIMESTAMP_NANO (including TIMESTAMP_MICRO vs TIMESTAMP_NANO rejection).
    {
        // FLOAT with -0.0 == 0.0 and NaN / Inf.
        let train_f32: Vec<Row> = (-10..=20)
            .map(|i| vec![Some((i as f32).to_le_bytes().to_vec())])
            .collect();
        let rel = Relation::new(vec![SqlType::FLOAT], train_f32, 1, &mut rng);
        let mut q = Query::new(
            rel,
            vec![(0, Order { is_desc: false, nulls_first: Some(false) })],
            vec![0],
        );
        q.limit = Limit { rows: 11, is_first: true, is_presorted: false }; // bar == 0.0!
        let ob = q.operator(1, &alloc).unwrap();
        q.push(&ob, 0, 0, 0..31, &mut rng).unwrap();
        let probe_f32: Vec<f32> = vec![
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            -1.0,
            -0.0,
            0.0,
            f32::MIN_POSITIVE,
            1.0,
        ];
        let mut probe_padded = probe_f32.clone();
        probe_padded.extend((0..35).map(|i| (i as f32) - 5.0));
        let bytes: Vec<u8> = probe_padded.iter().flat_map(|v| v.to_le_bytes()).collect();
        let mut out = vec![0u32; probe_padded.len() + WORD];
        let expected: Vec<u32> = probe_padded
            .iter()
            .enumerate()
            .filter_map(|(idx, &v)| (v.is_finite() && v <= 0.0).then_some(idx as u32))
            .collect();
        for &tier in &tiers {
            let n = ob
                .bar_prefilter_scan_with_tier(
                    tier,
                    &bytes,
                    SqlType::FLOAT.code(),
                    probe_padded.len(),
                    false,
                    &mut out,
                )
                .unwrap();
            assert_eq!(&out[..n as usize], &expected[..]);
        }
    }
    {
        // INT, SHORT, BYTE, IPV4, TIMESTAMP_NANO.
        // INT ASC NULLS LAST, limit 5 -> bar = 5
        let train_i32: Vec<Row> = (1..=30i32)
            .map(|i| vec![Some(i.to_le_bytes().to_vec())])
            .collect();
        let rel = Relation::new(vec![SqlType::INT], train_i32, 1, &mut rng);
        let mut q = Query::new(
            rel,
            vec![(0, Order { is_desc: false, nulls_first: Some(false) })],
            vec![0],
        );
        q.limit = Limit { rows: 5, is_first: true, is_presorted: false };
        let ob = q.operator(1, &alloc).unwrap();
        q.push(&ob, 0, 0, 0..30, &mut rng).unwrap();
        let probe_i32: Vec<i32> = (0..45)
            .map(|i| if i == 0 { i32::MIN } else { i - 2 })
            .collect();
        let bytes: Vec<u8> = probe_i32.iter().flat_map(|v| v.to_le_bytes()).collect();
        let mut out = vec![0u32; probe_i32.len() + WORD];
        let expected: Vec<u32> = probe_i32
            .iter()
            .enumerate()
            .filter_map(|(idx, &v)| (v != i32::MIN && v <= 5).then_some(idx as u32))
            .collect();
        for &tier in &tiers {
            let n = ob
                .bar_prefilter_scan_with_tier(
                    tier,
                    &bytes,
                    SqlType::INT.code(),
                    probe_i32.len(),
                    false,
                    &mut out,
                )
                .unwrap();
            assert_eq!(&out[..n as usize], &expected[..]);
        }

        // SHORT DESC, limit 5 -> bar = 26
        let train_i16: Vec<Row> = (1..=30i16)
            .map(|i| vec![Some(i.to_le_bytes().to_vec())])
            .collect();
        let rel = Relation::new(vec![SqlType::SHORT], train_i16, 1, &mut rng);
        let mut q = Query::new(
            rel,
            vec![(0, Order { is_desc: true, nulls_first: None })],
            vec![0],
        );
        q.limit = Limit { rows: 5, is_first: true, is_presorted: false };
        let ob = q.operator(1, &alloc).unwrap();
        q.push(&ob, 0, 0, 0..30, &mut rng).unwrap();
        let probe_i16: Vec<i16> = (0..40).map(|i| i as i16).collect();
        let bytes: Vec<u8> = probe_i16.iter().flat_map(|v| v.to_le_bytes()).collect();
        let expected: Vec<u32> = probe_i16
            .iter()
            .enumerate()
            .filter_map(|(idx, &v)| (v >= 26).then_some(idx as u32))
            .collect();
        for &tier in &tiers {
            let n = ob
                .bar_prefilter_scan_with_tier(
                    tier,
                    &bytes,
                    SqlType::SHORT.code(),
                    probe_i16.len(),
                    false,
                    &mut out,
                )
                .unwrap();
            assert_eq!(&out[..n as usize], &expected[..]);
        }

        // BYTE ASC, limit 5 -> bar = 5
        let train_i8: Vec<Row> = (1..=30i8).map(|i| vec![Some(vec![i as u8])]).collect();
        let rel = Relation::new(vec![SqlType::BYTE], train_i8, 1, &mut rng);
        let mut q = Query::new(rel, vec![(0, Order::default())], vec![0]);
        q.limit = Limit { rows: 5, is_first: true, is_presorted: false };
        let ob = q.operator(1, &alloc).unwrap();
        q.push(&ob, 0, 0, 0..30, &mut rng).unwrap();
        let probe_i8: Vec<i8> = (-50..=50).collect();
        let bytes: Vec<u8> = probe_i8.iter().map(|&v| v as u8).collect();
        let mut out_i8 = vec![0u32; probe_i8.len() + WORD];
        let expected: Vec<u32> = probe_i8
            .iter()
            .enumerate()
            .filter_map(|(idx, &v)| (v <= 5).then_some(idx as u32))
            .collect();
        for &tier in &tiers {
            let n = ob
                .bar_prefilter_scan_with_tier(
                    tier,
                    &bytes,
                    SqlType::BYTE.code(),
                    probe_i8.len(),
                    false,
                    &mut out_i8,
                )
                .unwrap();
            assert_eq!(&out_i8[..n as usize], &expected[..]);
        }

        // IPV4 ASC NULLS LAST, limit 5 (unsigned 32-bit comparison above 0x8000_0000!)
        let train_ip: Vec<Row> = (1..=30u32)
            .map(|i| vec![Some((0x8000_0000u32 + i).to_le_bytes().to_vec())])
            .collect();
        let rel = Relation::new(vec![SqlType::IPV4], train_ip, 1, &mut rng);
        let mut q = Query::new(
            rel,
            vec![(0, Order { is_desc: false, nulls_first: Some(false) })],
            vec![0],
        );
        q.limit = Limit { rows: 5, is_first: true, is_presorted: false };
        let ob = q.operator(1, &alloc).unwrap();
        q.push(&ob, 0, 0, 0..30, &mut rng).unwrap();
        let probe_ip: Vec<u32> = (0..40)
            .map(|i| {
                if i == 0 {
                    0
                } else if i == 1 {
                    10
                } else {
                    0x8000_0000u32 + i
                }
            })
            .collect();
        let bytes: Vec<u8> = probe_ip.iter().flat_map(|v| v.to_le_bytes()).collect();
        let expected: Vec<u32> = probe_ip
            .iter()
            .enumerate()
            .filter_map(|(idx, &v)| (v != 0 && v <= 0x8000_0005u32).then_some(idx as u32))
            .collect();
        for &tier in &tiers {
            let n = ob
                .bar_prefilter_scan_with_tier(
                    tier,
                    &bytes,
                    SqlType::IPV4.code(),
                    probe_ip.len(),
                    false,
                    &mut out,
                )
                .unwrap();
            assert_eq!(&out[..n as usize], &expected[..]);
        }

        // TIMESTAMP_NANO rejects TIMESTAMP_MICRO scan column (scaling cast!), accepts TIMESTAMP_NANO & LONG.
        let train_ns: Vec<Row> = (-15..=15i64)
            .map(|i| vec![Some((i * 1_000_000).to_le_bytes().to_vec())])
            .collect();
        let rel = Relation::new(vec![SqlType::TIMESTAMP_NANO], train_ns, 1, &mut rng);
        let mut q = Query::new(rel, vec![(0, Order::default())], vec![0]);
        q.limit = Limit { rows: 5, is_first: true, is_presorted: false };
        let ob = q.operator(1, &alloc).unwrap();
        q.push(&ob, 0, 0, 0..31, &mut rng).unwrap();
        let probe_ns: Vec<i64> = vec![-20_000_000, -11_000_000, 0];
        let bytes: Vec<u8> = probe_ns.iter().flat_map(|v| v.to_le_bytes()).collect();
        assert_eq!(
            ob.bar_prefilter_scan(
                &bytes,
                SqlType::TIMESTAMP_MICRO.code(),
                probe_ns.len(),
                false,
                &mut out
            )
            .unwrap(),
            BAR_PREFILTER_UNSUPPORTED
        );
        assert_eq!(
            ob.bar_prefilter_scan(
                &bytes,
                SqlType::TIMESTAMP_NANO.code(),
                probe_ns.len(),
                false,
                &mut out
            )
            .unwrap(),
            2
        );
        assert_eq!(&out[..2], &[0u32, 1u32]);
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}
