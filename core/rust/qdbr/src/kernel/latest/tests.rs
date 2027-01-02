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

//! LATEST ON against a model that walks the rows in their order.

use super::order::{merged, OutputRow};
use super::*;
use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::bitmap_index::BitmapIndex;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::SqlType;
use crate::kernel::fixtures::*;
use crate::kernel::held::shared;
use crate::kernel::lists::{copied, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::{test_seed, BATCH_ROWS};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

#[cfg(feature = "jni-exports")]
mod calls;
mod index;

/// Canonicalizes `FLOAT` and `DOUBLE` key cells (`-0.0 -> +0.0`, all `NaN` bit patterns ->
/// canonical quiet `NaN`) to match `KeyReader` canonicalization.
fn canonical_float_cell(ty: SqlType, cell: &Cell) -> Cell {
    let Some(bytes) = cell else {
        return None;
    };
    match ty.tag() {
        crate::kernel::expr::types::tag::FLOAT => {
            let v = f32::from_le_bytes(bytes[..].try_into().unwrap());
            let c = if v.is_nan() {
                f32::NAN
            } else if v == 0.0 {
                0.0f32
            } else {
                v
            };
            Some(c.to_le_bytes().to_vec())
        }
        crate::kernel::expr::types::tag::DOUBLE => {
            let v = f64::from_le_bytes(bytes[..].try_into().unwrap());
            let c = if v.is_nan() {
                f64::NAN
            } else if v == 0.0 {
                0.0f64
            } else {
                v
            };
            Some(c.to_le_bytes().to_vec())
        }
        _ => cell.clone(),
    }
}

/// The most rows of a morsel.
const MORSEL: usize = 3 * BATCH_ROWS;

/// The columns of a relation are the time, the keys and the values.
struct Case {
    relation: Relation,
    keys: usize,
    /// Whether the rows come newest first, whatever their times are.
    is_reversed: bool,
    /// Whether they come oldest first, whatever their times are.
    is_ordered: bool,
    /// Whether the keys are symbols of a table.
    has_array: bool,
    /// The symbols of that table that no row has.
    others: u32,
    /// The only keys that count, or that do not when it says so.
    listed: Option<(Vec<Cell>, bool)>,
    /// The most keys that the output has.
    most: usize,
    order: Order,
    /// Whether the ids of the rows are their ranks, and whether the output has them.
    is_rank_id: bool,
    has_ids: bool,
    /// See [`Lockstep`].
    is_in_step: bool,
}

/// A batch, its rows in the relation, and the order token of the first.
type Piece = (Batch, Range<usize>, u64);

fn as_long(cell: &Cell) -> i64 {
    i64::from_le_bytes(cell.as_ref().unwrap()[..].try_into().unwrap())
}

fn push(latest: &Latest, driver: &mut LatestDriver, piece: Piece) -> KernelResult<Progress> {
    let (batch, range, first_token) = piece;
    let (ids, columns) = batch.descs.split_last().unwrap();
    let ids = ColumnDesc { layout: layout::ROW_ID, ..*ids };
    let input = Input {
        columns,
        rows: range.len(),
        first_token,
        ids: Some(&ids),
    };
    // SAFETY: the batch is there for the call.
    let progress = unsafe { driver.push(latest, &input) }?;
    batch.end();
    Ok(progress)
}

/// The key that a dictionary has for a text.
fn symbol_of(dictionary: &Dictionary, text: &Cell) -> i32 {
    let Some(text) = text else { return i32::MIN };
    let symbols = Symbols::new(*dictionary.desc).unwrap();
    // SAFETY: the dictionary holds the texts.
    let text_of = |key: i32| unsafe { symbols.text(key).unwrap().bytes(SqlType::STRING) };
    (0..dictionary.desc.count)
        .find(|&key| text_of(key) == &text[..])
        .unwrap()
}

impl Case {
    /// `groups` keys of the types `keys`, and values of the types `values`.
    fn new(
        keys: &[SqlType],
        values: &[SqlType],
        rows: usize,
        groups: u64,
        rng: &mut StdRng,
    ) -> Self {
        let mut types = vec![SqlType::TIMESTAMP_MICRO];
        types.extend(keys);
        types.extend(values);
        let times = rng.random_range(1..=2 * rows.max(1) as i64);
        let is_ascending = rng.random::<bool>();
        let row = |at: usize, rng: &mut StdRng| {
            let time = match is_ascending {
                true => at as i64 / 3,
                false => rng.random_range(-1..times),
            };
            // NULL is the smallest time
            let mut row = vec![long(if time < 0 { i64::MIN } else { time })];
            let key = rng.random_range(0..groups);
            row.extend(keys.iter().enumerate().map(|(at, &ty)| {
                // a key of several columns differs in any of them
                let part = if at == 0 { key / 3 } else { key % 3 };
                value(ty, if keys.len() == 1 { key } else { part }, true)
            }));
            row.extend(
                values
                    .iter()
                    .map(|&ty| value(ty, rng.random_range(0..500), true)),
            );
            row
        };
        let rows = (0..rows).map(|at| row(at, rng)).collect();
        Self {
            relation: Relation::new(types, rows, 1, rng),
            keys: keys.len(),
            is_reversed: false,
            is_ordered: false,
            has_array: false,
            others: 0,
            listed: None,
            most: usize::MAX,
            order: Order::Rows,
            is_rank_id: false,
            has_ids: false,
            is_in_step: false,
        }
    }

    fn typed(&self, columns: Range<usize>) -> Vec<(u32, SqlType)> {
        let types = self.relation.types.iter().copied();
        let columns = columns.start..columns.end;
        (0..)
            .zip(types)
            .skip(columns.start)
            .take(columns.len())
            .collect()
    }

    fn spec(&self, allocator: &QdbAllocator) -> KernelResult<Arc<LatestSpec, QdbAllocator>> {
        let (newness, rank) = (self.newness(), self.rank());
        let kept = copied(&self.typed(0..self.relation.types.len()), allocator)?;
        let keys = self.typed(1..1 + self.keys);
        let (has_ids, order) = (self.has_ids, self.order);
        let spec = LatestSpec::new(&keys, newness, rank, kept, has_ids, order, allocator)?;
        shared(spec, allocator)
    }

    fn newness(&self) -> Newness {
        match (self.is_reversed, self.is_ordered) {
            (true, _) => Newness::First,
            (_, true) => Newness::Last,
            _ => Newness::Time(0, SqlType::TIMESTAMP_MICRO),
        }
    }

    /// The ids of the rows count up in their order.
    fn rank(&self) -> Rank {
        match (self.is_rank_id || self.has_ids, self.is_reversed) {
            (false, _) => Rank::Token,
            (_, true) => Rank::Id { flip: !0 },
            (_, false) => Rank::Id { flip: 0 },
        }
    }

    /// Has the rows be found in another way.
    fn vary(&mut self, rng: &mut StdRng) {
        (self.is_rank_id, self.has_ids) = (rng.random(), rng.random());
        self.is_ordered = rng.random();
    }

    fn canonical_key(&self, row: &Row) -> Vec<Cell> {
        self.relation.types[1..1 + self.keys]
            .iter()
            .zip(&row[1..1 + self.keys])
            .map(|(&ty, cell)| canonical_float_cell(ty, cell))
            .collect()
    }

    /// The rows of the output, each with its place in the input.
    fn expected(&self) -> Vec<Row> {
        // the first row of each key, and its latest
        let mut latest: HashMap<Vec<Cell>, (usize, usize)> = HashMap::new();
        for (at, row) in self.relation.rows.iter().enumerate() {
            if self.listed.as_ref().is_some_and(|(keys, is_excluded)| {
                let k = canonical_float_cell(self.relation.types[1], &row[1]);
                keys.iter()
                    .any(|listed| canonical_float_cell(self.relation.types[1], listed) == k)
                    == *is_excluded
            }) {
                continue;
            }
            match latest.entry(self.canonical_key(row)) {
                Entry::Vacant(entry) => {
                    entry.insert((at, at));
                }
                Entry::Occupied(mut entry) => {
                    let time = |at: usize| as_long(&self.relation.rows[at][0]);
                    let last = &mut entry.get_mut().1;
                    if !self.is_reversed && (self.is_ordered || time(at) >= time(*last)) {
                        *last = at;
                    }
                }
            }
        }
        let mut latest: Vec<_> = latest.into_values().collect();
        latest.sort_by_key(|&(first, last)| match self.order {
            Order::Keys => first as u64,
            Order::Rows if self.is_reversed => !(last as u64),
            Order::Rows => last as u64,
            Order::Listed => {
                let (keys, _) = self.listed.as_ref().unwrap();
                let key =
                    canonical_float_cell(self.relation.types[1], &self.relation.rows[last][1]);
                keys.iter()
                    .position(|listed| canonical_float_cell(self.relation.types[1], listed) == key)
                    .unwrap() as u64
            }
        });
        // of too many, those with the newest rows, which come last
        latest.drain(..latest.len().saturating_sub(self.most));
        let output = |(_, last): (usize, usize)| {
            let mut row = self.relation.rows[last].clone();
            row.extend(self.has_ids.then(|| long(last as i64)));
            row
        };
        latest.into_iter().map(output).collect()
    }

    fn latest(&self, drivers: usize, allocator: &QdbAllocator) -> KernelResult<Latest> {
        self.latest_of(self.spec(allocator)?, drivers, allocator)
    }

    fn latest_of(
        &self,
        spec: Arc<LatestSpec, QdbAllocator>,
        drivers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Latest> {
        if !self.has_array {
            return Latest::new(spec, drivers, allocator);
        }
        let own = self.relation.dictionaries[1..1 + self.keys]
            .iter()
            .flatten();
        let symbols: Vec<_> = own
            .clone()
            .map(|own| own.desc.count as u32 + self.others)
            .collect();
        let count = self.expected().len() as u64;
        let listed = self.listed.as_ref().map(|(keys, is_excluded)| {
            let own = own.clone().next().unwrap();
            let listed: Vec<i32> = keys.iter().map(|key| symbol_of(own, key)).collect();
            (listed, *is_excluded)
        });
        let listed = listed
            .as_ref()
            .map(|(symbols, is_excluded)| Listed { symbols, is_excluded: *is_excluded });
        Latest::of_symbols(spec, &Keys { symbols: &symbols, count, listed }, allocator)
    }

    /// The morsels of the input.
    fn morsels(&self, rng: &mut StdRng) -> Vec<Vec<Piece>> {
        let rows = &self.relation.rows;
        let mut morsels = vec![];
        for morsel in cut(rows.len(), MORSEL, rng) {
            let mut batches = vec![];
            // a scan hands on many rows at once
            let most = if rng.random_range(0..4) == 0 {
                MORSEL
            } else {
                BATCH_ROWS
            };
            for range in cut(morsel.len(), most, rng) {
                let token = (morsels.len() as u64) << 32 | range.start as u64;
                let range = morsel.start + range.start..morsel.start + range.end;
                let mut batch = self.relation.batch(&rows[range.clone()], rng);
                batch.add_row_ids(range.clone(), rng);
                batches.push((batch, range, token));
            }
            morsels.push(batches);
        }
        morsels
    }

    /// Runs the query, or returns `None` after a key or a time failed.
    fn run(
        &self,
        drivers: usize,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<Option<Vec<Row>>> {
        let allocator = &tas.allocator();
        let has_threads = drivers > 1;
        let mut latest = self.latest(drivers, allocator)?;
        let lockstep = Arc::new(Lockstep::new(drivers));
        if self.is_in_step {
            let lockstep = Arc::clone(&lockstep);
            latest.before_write = Some(Box::new(move |latest| lockstep.meet(latest)));
        }
        let latest = latest;
        let morsels: Vec<_> = self.morsels(rng);
        let morsels: Vec<_> = morsels
            .into_iter()
            .map(|morsel| Passed(Mutex::new(Some(morsel))))
            .collect();
        let (next, end) = (AtomicUsize::new(0), AtomicU32::new(u32::MAX));
        let is_failed = Mutex::new(false);
        let idle = Mutex::new(vec![]);
        let own = (0..drivers).map(|_| LatestDriver::new(allocator)).collect();
        let shared = &Passed(&morsels);
        for_each_driver(own, has_threads, |_, mut driver| {
            let _member = Member(&lockstep);
            let morsels = shared.0;
            while let Some(morsel) = morsels.get(next.fetch_add(1, Ordering::Relaxed)) {
                for piece in morsel.0.lock().unwrap().take().unwrap() {
                    if (piece.2 >> 32) as u32 >= end.load(Ordering::Relaxed) {
                        piece.0.end();
                        continue;
                    }
                    match push(&latest, &mut driver, piece)? {
                        Progress::NeedsInput => {}
                        Progress::DoneEarly => {
                            end.fetch_min(driver.end(), Ordering::Relaxed);
                        }
                        Progress::Failed => {
                            assert!(driver.failure().is_some());
                            *is_failed.lock().unwrap() = true;
                            return Ok(());
                        }
                        other => panic!("{other:?}"),
                    }
                }
            }
            driver.finish();
            idle.lock().unwrap().push(Passed(driver));
            Ok(())
        })?;
        if is_failed.into_inner().unwrap() {
            return Ok(None);
        }
        let idle = idle.into_inner().unwrap().into_iter();
        let mut idle: Vec<_> = idle.map(|driver| driver.0).collect();
        self.output(&latest, &mut idle, rng, allocator).map(Some)
    }

    /// The rows that the drivers found, which read their input to its end.
    fn output(
        &self,
        latest: &Latest,
        idle: &mut [LatestDriver],
        rng: &mut StdRng,
        allocator: &QdbAllocator,
    ) -> KernelResult<Vec<Row>> {
        let drivers = idle.len();
        let has_threads = drivers > 1;
        run_rounds(
            idle,
            has_threads,
            rng,
            || latest.next_round(),
            |driver, task| latest.merge(driver, task),
        )?;
        let parts: Vec<usize> = (0..latest.parts()?).collect();
        let max_rows = *[1, 100, BATCH_ROWS].get(rng.random_range(0..3)).unwrap();
        let max_rows = if parts.len() > 1 {
            BATCH_ROWS
        } else {
            max_rows
        };
        let output = Mutex::new(vec![]);
        let mut readers = vec![];
        for reader in 0..drivers {
            let own: Vec<usize> = parts
                .iter()
                .copied()
                .skip(reader)
                .step_by(drivers)
                .collect();
            let symbols = self.relation.symbols();
            readers.push((LatestReader::new(&symbols, allocator)?, own));
        }
        for_each_driver(readers, has_threads, |_, (mut reader, parts)| {
            let mut outputs = Outputs::new(allocator);
            for part in parts {
                reader.begin(latest, part)?;
                let mut rows = vec![];
                loop {
                    let progress = reader.next(latest, max_rows, outputs.batch())?;
                    rows.extend(outputs.take());
                    match progress {
                        Progress::HasOutput => (),
                        Progress::NeedsInput => break,
                        other => panic!("{other:?}"),
                    }
                }
                output.lock().unwrap().push((part, rows));
            }
            outputs.end();
            Ok(())
        })?;
        let mut output = output.into_inner().unwrap();
        output.sort_by_key(|part| part.0);
        Ok(output.into_iter().flat_map(|part| part.1).collect())
    }

    fn check(&self, drivers: usize, rng: &mut StdRng) {
        let tas = TestAllocatorState::new();
        let actual = self.run(drivers, rng, &tas).unwrap().unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
        let expected = self.expected();
        for (actual, expected) in actual.iter().zip(&expected) {
            assert_eq!(actual, expected);
        }
        assert_eq!(actual.len(), expected.len());
    }
}

/// Has the drivers of a LATEST ON write to their tables at the same moments: each waits until
/// all of them that still read their input have the memory for that, or have to share one.
struct Lockstep {
    state: Mutex<Steps>,
}

struct Steps {
    members: usize,
    waiting: usize,
    /// The steps that the drivers took.
    steps: usize,
}

struct Member<'a>(&'a Lockstep);

impl Lockstep {
    fn new(members: usize) -> Self {
        Self {
            state: Mutex::new(Steps { members, waiting: 0, steps: 0 }),
        }
    }

    fn meet(&self, latest: &Latest) {
        let own = {
            let mut state = self.state.lock().unwrap();
            state.waiting += 1;
            state.steps
        };
        loop {
            {
                let mut state = self.state.lock().unwrap();
                if state.steps == own && (state.waiting >= state.members || latest.is_shared()) {
                    state.waiting = 0;
                    state.steps += 1;
                }
                if state.steps > own {
                    return;
                }
            }
            thread::yield_now();
        }
    }
}

impl Drop for Member<'_> {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().members -= 1;
    }
}

/// Some types of values.
fn values(rng: &mut StdRng) -> Vec<SqlType> {
    let types = types();
    let count = rng.random_range(0..5);
    (0..count)
        .map(|_| types[rng.random_range(0..types.len())])
        .collect()
}

#[test]
fn every_key_has_its_latest_row() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for ty in types() {
        for keys in [vec![ty], vec![ty, SqlType::INT]] {
            let (rows, groups) = (rng.random_range(0..9_000), rng.random_range(1..300));
            let mut case = Case::new(&keys, &values(rng), rows, groups, rng);
            for order in [Order::Rows, Order::Keys] {
                case.order = order;
                for (is_reversed, is_ordered) in [(false, false), (false, true), (true, false)] {
                    case.vary(rng);
                    (case.is_reversed, case.is_ordered) = (is_reversed, is_ordered);
                    case.check(rng.random_range(1..4), rng);
                }
            }
        }
    }
}

#[test]
fn symbols_find_their_rows_by_an_array() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for keys in [vec![SqlType::SYMBOL], vec![SqlType::SYMBOL; 3]] {
        for (rows, groups) in [
            (0, 1),
            (100, 1),
            (50_000, 2),
            (50_000, 700),
            (9_000, 100_000),
        ] {
            let mut case = Case::new(&keys, &values(rng), rows, groups, rng);
            (case.is_reversed, case.has_array) = (true, true);
            for (is_rank_id, has_ids) in [(false, false), (true, false), (true, true)] {
                (case.is_rank_id, case.has_ids) = (is_rank_id, has_ids);
                case.check(rng.random_range(1..5), rng);
            }
        }
    }
}

/// A driver behind another meets the first rows of its morsel when every key has a row, but an older
/// one than those that the morsel still has.
#[test]
fn a_long_batch_goes_on_when_later_morsels_have_every_key() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let types = [SqlType::LONG, SqlType::VARCHAR];
    let mut case = Case::new(&[SqlType::SYMBOL], &types, 5 * MORSEL, 700, rng);
    (case.is_reversed, case.has_array) = (true, true);
    let state = TestAllocatorState::new();
    let allocator = &state.allocator();
    let latest = case.latest(2, allocator).unwrap();
    let mut piece = |range: Range<usize>, token| {
        let mut batch = case.relation.batch(&case.relation.rows[range.clone()], rng);
        batch.add_row_ids(range.clone(), rng);
        (batch, range, token)
    };
    let pieces = [piece(MORSEL..5 * MORSEL, 1 << 32), piece(0..MORSEL, 0)];
    let mut drivers = vec![];
    for piece in pieces {
        let mut driver = LatestDriver::new(allocator);
        let progress = push(&latest, &mut driver, piece).unwrap();
        assert!(matches!(progress, Progress::DoneEarly), "{progress:?}");
        driver.finish();
        drivers.push(driver);
    }
    assert_eq!(drivers[0].end(), 1);
    let output = case.output(&latest, &mut drivers, rng, allocator).unwrap();
    assert!(output == case.expected());
}

/// Once every key has a row, the driver reads no more of the batch: not even a cell that failed.
#[test]
fn a_long_batch_ends_soon_after_the_last_key() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let mut case = Case::new(&[SqlType::SYMBOL], &[SqlType::LONG], BATCH_ROWS, 2, rng);
    (case.is_reversed, case.has_array) = (true, true);
    let state = TestAllocatorState::new();
    let allocator = &state.allocator();
    let expected = case.expected();
    let latest = case.latest(1, allocator).unwrap();
    // both keys are among the 64 rows before it
    case.relation.rows[64][1] = failed(5);
    let mut batch = case.relation.batch(&case.relation.rows, rng);
    batch.add_row_ids(0..BATCH_ROWS, rng);
    let mut driver = LatestDriver::new(allocator);
    let progress = push(&latest, &mut driver, (batch, 0..BATCH_ROWS, 0)).unwrap();
    assert!(matches!(progress, Progress::DoneEarly), "{progress:?}");
    driver.finish();
    let own = std::slice::from_mut(&mut driver);
    let output = case.output(&latest, own, rng, allocator).unwrap();
    assert!(output == expected);
}

#[test]
fn without_a_key_there_is_one_row() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for rows in [0, 1, 20_000] {
        let mut case = Case::new(&[], &[SqlType::INT, SqlType::VARCHAR], rows, 1, rng);
        for order in [Order::Rows, Order::Keys] {
            case.order = order;
            (case.is_reversed, case.has_array) = (false, false);
            case.check(3, rng);
            (case.is_reversed, case.has_array) = (true, order == Order::Rows);
            case.check(3, rng);
        }
    }
}

#[test]
fn listed_symbols_are_the_only_keys() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    // a table of many symbols has places for the listed ones alone
    for (groups, others) in [
        (1, 0),
        (5, 0),
        (3_000, 0),
        (5, 100_000),
        (3_000, 10_000),
        (3_000, 100_000),
    ] {
        let mut case = Case::new(&[SqlType::SYMBOL], &values(rng), 20_000, groups, rng);
        (case.is_reversed, case.has_array, case.others) = (true, true, others);
        for share in [0.0, 0.1, 1.0] {
            let rows = case.relation.rows.iter();
            let mut keys: Vec<Cell> = rows.map(|row| row[1].clone()).collect();
            keys.sort();
            keys.dedup();
            keys.retain(|_| rng.random_bool(share));
            for is_excluded in [false, true] {
                case.listed = Some((keys.clone(), is_excluded));
                case.check(rng.random_range(1..5), rng);
            }
            keys.shuffle(rng);
            (case.listed, case.order) = (Some((keys, false)), Order::Listed);
            case.check(rng.random_range(1..5), rng);
            case.order = Order::Rows;
        }
    }
}

/// No more than the array of a table with 4,096 places, however many symbols the table has.
#[test]
fn listed_symbols_take_memory_for_themselves_alone() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let mut case = Case::new(&[SqlType::SYMBOL], &[SqlType::LONG], 1, 1, rng);
    (case.is_reversed, case.has_array) = (true, true);
    let used = |symbols: u32, listed: &[i32]| {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let keys = Keys {
            symbols: &[symbols],
            count: listed.len() as u64,
            listed: Some(Listed { symbols: listed, is_excluded: false }),
        };
        let latest = Latest::of_symbols(case.spec(allocator).unwrap(), &keys, allocator);
        let used = tas.rss_mem_used();
        drop(latest.unwrap());
        used
    };
    let most = used(4_095, &[1]);
    let mut listed: Vec<i32> = (0..100).map(|_| rng.random_range(-1..10_000_000)).collect();
    listed[1] = listed[0];
    for count in [0, 1, 2, 9, 100] {
        let own = used(10_000_000, &listed[..count]);
        assert!(own <= most, "{count} keys take {own}, not {most}");
    }
}

/// Drivers that read a frame by the index of a column get its rows key by key.
#[test]
fn ids_tell_the_order_of_rows_that_come_in_another() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for keys in [vec![SqlType::LONG], vec![SqlType::SYMBOL]] {
        let mut case = Case::new(&keys, &[SqlType::VARCHAR], 9_000, 700, rng);
        (case.is_reversed, case.has_ids) = (true, true);
        case.has_array = keys[0] == SqlType::SYMBOL;
        let mut ids: Vec<u64> = (0..9_000).collect();
        ids.sort_by_key(|&id| &case.relation.rows[id as usize][1]);
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let latest = case.latest(2, allocator).unwrap();
        let mut drivers = vec![];
        for (morsel, ids) in (0..).zip(ids.chunks(4_000)) {
            let rows: Vec<Row> = ids
                .iter()
                .map(|&id| case.relation.rows[id as usize].clone())
                .collect();
            let mut batch = case.relation.batch(&rows, rng);
            batch.descs.push(ColumnDesc {
                ty: SqlType::LONG.code(),
                data: ids.as_ptr() as u64,
                data_size: size_of_val(ids) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            });
            let mut driver = LatestDriver::new(allocator);
            push(&latest, &mut driver, (batch, 0..rows.len(), morsel << 32)).unwrap();
            driver.finish();
            drivers.push(driver);
        }
        let output = case.output(&latest, &mut drivers, rng, allocator).unwrap();
        assert!(output == case.expected());
    }
}

#[test]
fn a_table_with_more_keys_than_it_knows_of_keeps_the_newest() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for keys in [vec![SqlType::SYMBOL], vec![SqlType::SYMBOL; 2]] {
        for groups in [10, 9_000] {
            let mut case = Case::new(&keys, &[], 20_000, groups, rng);
            (case.is_reversed, case.has_array) = (true, true);
            case.most = case.expected().len() - rng.random_range(1..5);
            case.check(1, rng);
            case.check(4, rng);
        }
    }
}

#[test]
fn many_keys_meet_in_partitions() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let values = [SqlType::VARCHAR, SqlType::DOUBLE];
    for (drivers, order) in [(1, Order::Rows), (4, Order::Rows), (3, Order::Keys)] {
        for key in [SqlType::LONG, SqlType::VARCHAR] {
            let mut case = Case::new(&[key], &values, 200_000, 150_000, rng);
            case.order = order;
            case.check(drivers, rng);
            case.is_reversed = true;
            case.check(drivers, rng);
        }
    }
}

#[test]
fn a_failed_cell_stays_with_its_row() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for is_reversed in [false, true] {
        let values = [SqlType::LONG, SqlType::VARCHAR];
        let mut case = Case::new(&[SqlType::INT], &values, 5_000, 40, rng);
        case.is_reversed = is_reversed;
        for (at, row) in case.relation.rows.iter_mut().enumerate() {
            // most of these rows are replaced
            if at % 2 == 0 {
                row[2 + at / 2 % 2] = failed(at as i32);
            }
        }
        let output = case.expected();
        assert!(output.iter().any(|row| is_failed_row(row, [2, 3])));
        case.check(1, rng);
        case.check(3, rng);
    }
}

#[test]
fn a_failed_key_or_time_ends_the_query() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for (column, has_array) in [(0, false), (1, false), (1, true)] {
        let mut case = Case::new(&[SqlType::SYMBOL], &[], 100, 10, rng);
        case.relation.rows[37][column] = failed(5);
        (case.is_reversed, case.has_array) = (has_array, has_array);
        let tas = TestAllocatorState::new();
        assert_eq!(case.run(1, rng, &tas).unwrap(), None);
    }
}

#[test]
fn texts_of_replaced_rows_go() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    // texts of one length take the room of those before, and longer ones their own
    for (groups, growth, limit) in [(4_000, 0, 4 << 20), (500, 1, 6 << 20)] {
        let mut case = Case::new(&[SqlType::INT], &[SqlType::VARCHAR], 40_000, groups, rng);
        for (at, row) in case.relation.rows.iter_mut().enumerate() {
            row[0] = long(at as i64);
            row[2] = Some(format!("{at:0len$}", len = 500 + growth * at / 20).into_bytes());
        }
        let tas = TestAllocatorState::new();
        tas.set_mem_rss_limit(limit);
        let output = case.run(1, rng, &tas).unwrap().unwrap();
        assert!(output == case.expected());
    }
}

/// Whatever the order of the input is: another driver may have met an older row of the key.
#[test]
fn texts_that_another_driver_replaced_go() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let (drivers, keys) = (40, 1_000);
    let types = [SqlType::VARCHAR];
    let mut case = Case::new(&[SqlType::LONG], &types, drivers * keys, 1, rng);
    case.is_reversed = true;
    for (at, row) in case.relation.rows.iter_mut().enumerate() {
        row[1] = long((at % keys) as i64);
        row[2] = Some(vec![b'a' + (at / keys % 26) as u8; 1_000]);
    }
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(16 << 20);
    let allocator = &tas.allocator();
    let latest = case.latest(drivers, allocator).unwrap();
    let mut idle = vec![];
    for driver in (0..drivers).rev() {
        let range = driver * keys..(driver + 1) * keys;
        let mut batch = case.relation.batch(&case.relation.rows[range.clone()], rng);
        batch.add_row_ids(range.clone(), rng);
        let token = range.start as u64;
        idle.push(LatestDriver::new(allocator));
        let driver = idle.last_mut().unwrap();
        push(&latest, driver, (batch, range, token)).unwrap();
    }
    assert!(latest.is_shared());
    idle.iter_mut().for_each(LatestDriver::finish);
    let output = case.output(&latest, &mut idle, rng, allocator).unwrap();
    assert!(output == case.expected());
}

#[test]
fn drivers_near_the_limit_share_a_table() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let values = [SqlType::VARCHAR, SqlType::LONG, SqlType::STRING];
    for key in [SqlType::LONG, SqlType::VARCHAR] {
        let mut case = Case::new(&[key], &values, 30_000, 5_000, rng);
        case.vary(rng);
        case.is_reversed = !case.is_ordered && rng.random();
        case.order = if rng.random() {
            Order::Keys
        } else {
            Order::Rows
        };
        for (at, row) in case.relation.rows.iter_mut().enumerate().step_by(100) {
            row[2 + at / 100 % 3] = failed(at as i32);
        }
        let expected = case.expected();
        let mut runs = |drivers: usize, limit: usize, is_in_step: bool| {
            case.is_in_step = is_in_step;
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(limit);
            let output = case.run(drivers, rng, &tas);
            assert_eq!(tas.rss_mem_used(), 0);
            match output {
                Ok(output) => assert!(output.unwrap() == expected),
                Err(error) => {
                    assert!(error.is_out_of_memory(), "{}", error.message());
                    return Err(error.message().to_string());
                }
            }
            Ok(())
        };
        let step = 1 << 18;
        let floor = (1..)
            .map(|at| at * step)
            .find(|&limit| runs(1, limit, false).is_ok())
            .unwrap();
        // each driver has up to 400 KB of its own to read batches with, and a table until they
        // share one; a table of all keys for each of them would take over 3 MB more
        let least = floor + (2 << 20);
        for limit in (least..=least + floor).step_by(step) {
            for is_in_step in [false, true] {
                let result = runs(4, limit, is_in_step);
                assert!(
                    result.is_ok(),
                    "{key} at {limit}, one driver at {floor}, in step {is_in_step}: {result:?}"
                );
            }
        }
    }
}

/// No partition of the table that all drivers share has ahead what another one needs, and the
/// merge gets all that they have ahead. So the table needs little more than one of a single driver.
#[test]
fn a_shared_table_needs_as_much_as_one_of_a_driver() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let mut values = vec![SqlType::LONG; 6];
    values.push(SqlType::VARCHAR);
    // tables double when they are full, so what they have ahead differs
    for keys in [40_000, 48_000, 57_000, 68_000] {
        let mut case = Case::new(&[SqlType::LONG], &values, keys, 1, rng);
        for (at, row) in case.relation.rows.iter_mut().enumerate() {
            row[1] = long(at as i64);
            row[8] = Some(vec![b'a' + (at % 26) as u8; 100]);
        }
        let expected = case.expected();
        let mut output = |drivers: usize, allocator: &QdbAllocator| {
            let latest = case.latest(drivers, allocator)?;
            let mut driver = LatestDriver::new(allocator);
            for first in (0..keys).step_by(BATCH_ROWS) {
                let range = first..keys.min(first + BATCH_ROWS);
                let mut batch = case.relation.batch(&case.relation.rows[range.clone()], rng);
                batch.add_row_ids(range.clone(), rng);
                push(&latest, &mut driver, (batch, range, first as u64))?;
            }
            assert_eq!(latest.is_shared(), drivers > 1);
            driver.finish();
            case.output(&latest, &mut [driver], rng, allocator)
        };
        let mut is_enough = |drivers: usize, limit: usize| {
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(limit);
            match output(drivers, &tas.allocator()) {
                Ok(output) => assert!(output == expected),
                Err(error) => {
                    assert!(error.is_out_of_memory(), "{}", error.message());
                    return false;
                }
            }
            true
        };
        let (mut least, mut most) = (0, 1 << 26);
        while most - least > most / 64 {
            let middle = (least + most) / 2;
            match is_enough(1, middle) {
                true => most = middle,
                false => least = middle,
            }
        }
        for more in [1, 2, 3, 4, 8, 16] {
            let limit = most + most * more / 16;
            assert!(
                is_enough(4, limit),
                "{keys} keys at {limit}, a driver at {most}"
            );
        }
    }
}

/// Otherwise the rows of the first driver would take their memory twice when the next one comes.
#[test]
fn drivers_share_a_table_long_before_the_limit() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let types = [SqlType::LONG];
    let mut case = Case::new(&types, &[SqlType::VARCHAR], 6_000, u64::MAX / 2, rng);
    for row in case.relation.rows.iter_mut() {
        row[2] = Some(vec![b'a'; 1_000]);
    }
    let expected = case.expected();
    for (drivers, limit) in [(2, 16 << 20), (16, 16 << 20), (2, 24 << 20), (16, 24 << 20)] {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let allocator = &tas.allocator();
        let latest = case.latest(drivers, allocator).unwrap();
        let mut idle = vec![LatestDriver::new(allocator)];
        for first in (0..expected.len()).step_by(100) {
            let range = first..expected.len().min(first + 100);
            let mut batch = case.relation.batch(&case.relation.rows[range.clone()], rng);
            batch.add_row_ids(range.clone(), rng);
            let was_shared = latest.is_shared();
            let driver = rng.random_range(0..idle.len());
            push(&latest, &mut idle[driver], (batch, range, first as u64)).unwrap();
            if latest.is_shared() && !was_shared {
                let used = tas.rss_mem_used();
                assert!(
                    used <= limit / 4,
                    "{drivers} drivers hold {used} of {limit}"
                );
                idle.extend((1..drivers).map(|_| LatestDriver::new(allocator)));
            }
        }
        assert_eq!(idle.len(), drivers);
        idle.iter_mut().for_each(LatestDriver::finish);
        assert!(case.output(&latest, &mut idle, rng, allocator).unwrap() == expected);
    }
}

/// The drivers that share a table leave each other the memory for their batches, whenever they
/// come.
#[test]
fn a_driver_that_comes_late_has_room() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let mut types = vec![SqlType::VARCHAR];
    types.extend(values(rng));
    let case = Case::new(&[SqlType::LONG], &types, 30_000, 20_000, rng);
    let expected = case.expected();
    let mut runs = |drivers: usize, limit: usize| -> KernelResult<usize> {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let allocator = &tas.allocator();
        let latest = case.latest(drivers, allocator)?;
        let mut idle = vec![LatestDriver::new(allocator)];
        let rows = case.relation.rows.len();
        for first in (0..rows).step_by(BATCH_ROWS) {
            let range = first..rows.min(first + BATCH_ROWS);
            // the others come when one driver has nearly all
            if rows - first <= (drivers - 1) * BATCH_ROWS {
                idle.push(LatestDriver::new(allocator));
            }
            let mut batch = case.relation.batch(&case.relation.rows[range.clone()], rng);
            batch.add_row_ids(range.clone(), rng);
            push(
                &latest,
                idle.last_mut().unwrap(),
                (batch, range, first as u64),
            )?;
        }
        assert_eq!(idle.len(), drivers);
        assert_eq!(latest.is_shared(), drivers > 1);
        idle.iter_mut().for_each(LatestDriver::finish);
        assert!(case.output(&latest, &mut idle, rng, allocator)? == expected);
        Ok(latest.spare())
    };
    let step = 1 << 17;
    let floor = (1..)
        .map(|at| at * step)
        .find(|&limit| runs(1, limit).is_ok())
        .unwrap();
    for drivers in [2, 4, 8] {
        let spare = {
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(floor);
            case.latest(drivers, &tas.allocator()).unwrap().spare()
        };
        let result = runs(drivers, floor + spare);
        assert!(
            result.is_ok(),
            "one driver at {floor}, {drivers} at {spare} more: {result:?}"
        );
    }
}

/// Otherwise drivers that share a table would leave each other too little.
#[test]
fn a_driver_takes_no_more_than_the_others_leave_it() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for limit in [2 << 20, 1 << 30] {
        for _ in 0..20 {
            let (keys, values) = (values(rng), values(rng));
            let mut case = Case::new(&keys, &values, BATCH_ROWS, 10, rng);
            case.is_reversed = rng.random();
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(limit);
            let allocator = &tas.allocator();
            let latest = case.latest(2, allocator).unwrap();
            let mut driver = LatestDriver::new(allocator);
            let mut batch = case.relation.batch(&case.relation.rows, rng);
            batch.add_row_ids(0..BATCH_ROWS, rng);
            push(&latest, &mut driver, (batch, 0..BATCH_ROWS, 0)).unwrap();
            let used = tas.rss_mem_used();
            driver.finish();
            let (own, spare) = (used - tas.rss_mem_used(), latest.spare() / 2);
            assert!(
                own <= spare,
                "{own} of {spare} bytes for {keys:?}, {values:?}"
            );
        }
    }
}

#[test]
fn the_failure_of_a_driver_is_that_of_the_query() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let case = Case::new(&[SqlType::LONG], &[SqlType::STRING], 40_000, 6_000, rng);
    let mut failures = 0;
    for limit in (4..64).map(|limit| limit << 16) {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let allocator = &tas.allocator();
        let mut run = || -> KernelResult<()> {
            let latest = case.latest(2, allocator)?;
            let mut drivers = [(); 2].map(|()| LatestDriver::new(allocator));
            let morsels = case.morsels(rng);
            let failure = morsels.into_iter().enumerate().find_map(|(at, morsel)| {
                let mut pieces = morsel.into_iter();
                pieces.find_map(|piece| push(&latest, &mut drivers[at % 2], piece).err())
            });
            if let Some(failure) = failure {
                failures += 1;
                assert!(failure.is_out_of_memory(), "{}", failure.message());
                // whichever driver goes on
                for driver in drivers.iter_mut() {
                    driver.finish();
                }
                let error = latest.next_round().unwrap_err();
                assert_eq!(error.message(), failure.message());
            }
            Ok(())
        };
        // the limit may be too low for the drivers alone
        let _ = run();
        assert_eq!(tas.rss_mem_used(), 0);
    }
    assert!(failures > 0);
}

#[test]
fn a_latest_on_keeps_to_its_memory_limit() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let values = [SqlType::STRING, SqlType::DOUBLE];
    let mut case = Case::new(&[SqlType::VARCHAR], &values, 6_000, 500, rng);
    breach_everywhere(|tas| case.run(2, rng, tas).map(|_| ()));
    case = Case::new(&[SqlType::SYMBOL], &values, 6_000, 500, rng);
    (case.is_reversed, case.has_array) = (true, true);
    breach_everywhere(|tas| case.run(2, rng, tas).map(|_| ()));
}

/// A driver and a reader that stay for the next execution leave nothing of the one before in it.
#[test]
fn a_driver_runs_many_executions() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let symbol = [SqlType::SYMBOL];
    for (keys, has_array) in [
        (&symbol[..], true),
        (&symbol[..], false),
        (&[SqlType::VARCHAR, SqlType::LONG][..], false),
        (&[], false),
    ] {
        let values = values(rng);
        let mut case = Case::new(keys, &values, 0, 1, rng);
        case.vary(rng);
        (case.is_reversed, case.has_array) = (has_array || rng.random(), has_array);
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let mut spec = case.spec(allocator).unwrap();
        let mut driver = LatestDriver::new(allocator);
        for _ in 0..12 {
            let (rows, groups) = (rng.random_range(0..6_000), rng.random_range(1..3_000));
            case.relation = Case::new(keys, &values, rows, groups, rng).relation;
            if rows > 0 && rng.random_ratio(1, 4) {
                case.relation.rows[rng.random_range(0..rows)][0] = failed(5);
            }
            let mut latest = case.latest_of(Arc::clone(&spec), 1, allocator).unwrap();
            let mut pieces = case.morsels(rng).into_iter().flatten();
            let last = pieces.find_map(|piece| {
                let progress = push(&latest, &mut driver, piece).unwrap();
                (progress != Progress::NeedsInput).then_some(progress)
            });
            pieces.for_each(|piece| piece.0.end());
            if last != Some(Progress::Failed) {
                driver.finish();
                let own = std::slice::from_mut(&mut driver);
                let output = case.output(&latest, own, rng, allocator).unwrap();
                assert!(
                    output == case.expected(),
                    "keys={keys:?} has_array={has_array} is_reversed={} is_ordered={} is_rank_id={} order={:?} rows={rows} groups={groups} last={last:?} out={} exp={}",
                    case.is_reversed,
                    case.is_ordered,
                    case.is_rank_id,
                    case.order,
                    output.len(),
                    case.expected().len()
                );
            }
            driver.recycle(&mut latest);
            drop(latest);
            driver.renew(&mut Excess::new(random_excess(rng)));
            if rng.random_ratio(1, 4) {
                // the next statement
                spec = case.spec(allocator).unwrap();
            }
        }
        drop((driver, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// A driver that keeps all it had makes the next execution with the memory of the last one.
#[test]
fn a_driver_that_stays_allocates_little() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let values = [SqlType::VARCHAR, SqlType::DOUBLE];
    for (key, has_array) in [
        (SqlType::SYMBOL, true),
        (SqlType::LONG, false),
        (SqlType::VARCHAR, false),
    ] {
        let mut case = Case::new(&[key], &values, 50, 10, rng);
        (case.is_reversed, case.has_array) = (has_array, has_array);
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let spec = case.spec(allocator).unwrap();
        let mut driver = LatestDriver::new(allocator);
        let mut reader = LatestReader::new(&case.relation.symbols(), allocator).unwrap();
        let mut outputs = Outputs::new(allocator);
        let mut counts = vec![];
        for _ in 0..4 {
            let batch_rng = &mut StdRng::seed_from_u64(1);
            let mut batch = case.relation.batch(&case.relation.rows, batch_rng);
            batch.add_row_ids(0..50, batch_rng);
            let before = tas.malloc_count() + tas.realloc_count();
            let mut latest = case.latest_of(Arc::clone(&spec), 1, allocator).unwrap();
            push(&latest, &mut driver, (batch, 0..50, 0)).unwrap();
            driver.finish();
            assert_eq!(latest.next_round().unwrap(), 0);
            reader.begin(&latest, 0).unwrap();
            reader.next(&latest, BATCH_ROWS, outputs.batch()).unwrap();
            assert!(outputs.take() == case.expected());
            // its texts go with the execution
            outputs.end();
            driver.recycle(&mut latest);
            drop(latest);
            counts.push(tas.malloc_count() + tas.realloc_count() - before);
            driver.renew(&mut Excess::new(0));
            reader.renew(&mut Excess::new(0));
        }
        // the execution, its layout, its places, and the lists that the merge makes
        assert!(
            counts[2] <= 16 && counts[2] == counts[3],
            "{key:?}: {counts:?}"
        );
        assert_frees_the_excess(&tas, |excess| {
            let excess = &mut Excess::new(excess);
            driver.renew(excess);
            reader.renew(excess);
        });
        drop((driver, reader, outputs, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// `Symbols::compete` stops scanning blocks in a batch once every requested key has a row at the
/// current morsel or newer, and skips batches of older morsels once all keys are resolved.
#[test]
fn symbols_compete_stops_early_within_batch() {
    use crate::allocator::AcVec;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::latest::symbols::{Keys, Listed, Symbols};
    use crate::kernel::row_store::ColumnReader;
    use crate::kernel::simd::Tier;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let listed = [0i32, 1];
    let keys = Keys {
        symbols: &[4],
        count: 2,
        listed: Some(Listed { symbols: &listed, is_excluded: false }),
    };
    let symbols = Symbols::new(&keys, Order::Rows, allocator).unwrap();
    // Both requested keys appear in block 0 (rows 0..64); row 128 carries an invalid symbol key
    // that would fail `find_places` if `compete` did not break after block 0.
    let mut col_data = vec![2i32; 200];
    col_data[0] = 0;
    col_data[1] = 1;
    col_data[128] = 999;
    let desc = ColumnDesc {
        data: col_data.as_ptr() as u64,
        data_size: size_of_val(col_data.as_slice()) as u64,
        layout: layout::FIXED,
        ty: SqlType::SYMBOL.code(),
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let mut reader = ColumnReader::new(SqlType::SYMBOL, allocator).unwrap();
    // SAFETY: `col_data` holds 200 i32 values for the call.
    unsafe { reader.read(&desc, 0, col_data.len(), Tier::detect()) }.unwrap();
    let mut winners = AcVec::new_in(allocator.clone());
    symbols
        .compete(
            std::slice::from_ref(&reader),
            col_data.len(),
            u32::MAX,
            &mut winners,
        )
        .unwrap();
    assert_eq!(winners.len(), 2);
    assert_eq!((winners[0].row, winners[1].row), (0, 1));
    // An older morsel skips immediately before inspecting row 0 (even when row 0 is invalid).
    let bad = [999i32; 8];
    let bad_desc = ColumnDesc {
        data: bad.as_ptr() as u64,
        data_size: size_of_val(&bad) as u64,
        ..desc
    };
    // SAFETY: `bad` holds 8 i32 values for the call.
    unsafe { reader.read(&bad_desc, 0, bad.len(), Tier::detect()) }.unwrap();
    winners.clear();
    symbols
        .compete(
            std::slice::from_ref(&reader),
            bad.len(),
            u32::MAX - 1,
            &mut winners,
        )
        .unwrap();
    assert!(winners.is_empty());
}

/// Fourteen drivers share the 1/64 array-index budget rather than each taking 1/64 (which would
/// reach 22% of the query limit).
#[test]
fn fourteen_drivers_share_array_index_budget() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let (drivers, limit) = (14, 1 << 24);
    let mut case = Case::new(&[SqlType::LONG], &[SqlType::LONG], 2, 2, rng);
    // Span that would fit a single driver's 1/64 array (64K entries = 256 KiB) but exceeds each
    // of 14 drivers' shared budget (1/64 / 14 = 4,096 entries = 16 KiB).
    case.relation.rows[0][1] = long(0);
    case.relation.rows[1][1] = long(40_000);
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(limit);
    let allocator = &tas.allocator();
    let latest = case.latest(drivers, allocator).unwrap();
    let mut own = vec![];
    for _ in 0..drivers {
        let mut driver = LatestDriver::new(allocator);
        let mut batch = case.relation.batch(&case.relation.rows, rng);
        batch.add_row_ids(0..2, rng);
        push(&latest, &mut driver, (batch, 0..2, 0)).unwrap();
        own.push(driver);
    }
    let used = tas.rss_mem_used();
    // 14 per-driver arrays of 256 KiB each would take 3.5 MiB (~21% of 16 MiB); with shared
    // budgeting they fall back to compact hash lines and stay well below 1/32 of the limit.
    assert!(
        used <= limit / 32,
        "{drivers} drivers hold {used} of {limit} bytes"
    );
    drop((own, latest));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn ordered_runs_merge() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    for count in 0..20 {
        // runs with their rows one by one, in pieces of any length, or one behind the other
        for most in [1, 40, 1_000] {
            let mut runs = vec![vec![]; count];
            let mut next = 0u64;
            for _ in 0..if count == 0 { 0 } else { 3_000 / most } {
                let run = rng.random_range(0..count);
                for _ in 0..rng.random_range(1..=most) {
                    next += rng.random_range(1..3);
                    runs[run].push(OutputRow { order: next, row: !next });
                }
            }
            runs.shuffle(rng);
            let mut slices: Vec<_> = runs.iter().map(|run| &run[..]).collect();
            slices.retain(|run| !run.is_empty());
            let mut expected = runs.concat();
            expected.sort_by_key(|row| row.order);
            assert!(merged(&mut slices, &allocator).unwrap()[..] == expected[..]);
        }
    }
}

/// Replacing empty `""` variable-width values with non-empty text under `Newness::Last` and
/// `Newness::Time` must never underflow in `View::garbage_over` or `Table::collect_garbage`.
#[test]
fn replacing_empty_text_with_non_empty_never_underflows() {
    let rng = &mut StdRng::seed_from_u64(71);
    for is_time in [false, true] {
        let mut case = Case::new(
            &[SqlType::LONG],
            &[SqlType::VARCHAR, SqlType::STRING, SqlType::BINARY],
            0,
            1,
            rng,
        );
        case.is_ordered = !is_time;
        let utf16 = |s: &str| {
            s.encode_utf16()
                .flat_map(u16::to_le_bytes)
                .collect::<Vec<_>>()
        };
        let mut rows = Vec::new();
        for round in 0..40i64 {
            let ts = long(round * 10);
            if round % 2 == 0 {
                rows.push(vec![
                    ts,
                    long(1),
                    Some(Vec::new()),
                    Some(Vec::new()),
                    Some(Vec::new()),
                ]);
            } else {
                let s = format!("hello_{round}_{}", "w".repeat(120));
                rows.push(vec![
                    ts,
                    long(1),
                    Some(s.as_bytes().to_vec()),
                    Some(utf16(&s)),
                    Some(s.as_bytes().to_vec()),
                ]);
            }
        }
        case.relation.rows = rows;
        let tas = TestAllocatorState::new();
        let out = case.run(1, rng, &tas).unwrap().unwrap();
        assert_eq!(out, case.expected());
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// Single-driver `Newness::Time` with equal timestamps and non-ascending ranks (both out-of-order
/// tokens and non-ascending `Rank::Id`) must keep the highest-rank row rather than overwriting it.
#[test]
fn single_driver_newness_time_non_ascending_ranks() {
    let rng = &mut StdRng::seed_from_u64(73);
    for use_ids in [false, true] {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let mut case = Case::new(&[SqlType::LONG], &[SqlType::LONG], 0, 1, rng);
        case.is_ordered = false;
        case.has_ids = use_ids;
        case.is_rank_id = use_ids;
        // Same key (7) and same timestamp (1000): higher rank row carries value 999, lower carries 111.
        case.relation.rows = vec![
            vec![long(1_000), long(7), long(999)],
            vec![long(1_000), long(7), long(111)],
        ];
        let latest = case.latest(1, alloc).unwrap();
        let mut driver = LatestDriver::new(alloc);
        // Push higher-rank batch FIRST, then lower-rank batch SECOND on the SAME single driver.
        let mut high = case.relation.batch(&case.relation.rows[0..1], rng);
        let mut low = case.relation.batch(&case.relation.rows[1..2], rng);
        high.add_row_ids(50..51, rng);
        low.add_row_ids(10..11, rng);
        push(&latest, &mut driver, (high, 0..1, 50)).unwrap();
        push(&latest, &mut driver, (low, 0..1, 10)).unwrap();
        driver.finish();
        assert_eq!(latest.next_round().unwrap(), 0);
        let mut reader = LatestReader::new(&[], alloc).unwrap();
        let mut outputs = Outputs::new(alloc);
        reader.begin(&latest, 0).unwrap();
        let _ = reader.next(&latest, 10, outputs.batch()).unwrap();
        let rows = outputs.take();
        outputs.end();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0][2],
            long(999),
            "use_ids={use_ids}: lower rank overwrote higher rank"
        );
        drop((reader, outputs, driver, latest));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// Under `Order::Listed`, when more keys win than `keys.count`, `Merged` must drop the oldest rows
/// by recency rather than dropping the first listed symbols.
#[test]
fn order_listed_truncates_oldest_rows_not_first_symbols() {
    let rng = &mut StdRng::seed_from_u64(79);
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    let texts: Vec<Vec<u8>> = (0..5)
        .map(|k| {
            format!("s{k}")
                .encode_utf16()
                .flat_map(u16::to_le_bytes)
                .collect()
        })
        .collect();
    let dict = Dictionary::new(texts.clone(), 500);
    let relation = Relation {
        types: vec![SqlType::SYMBOL, SqlType::LONG],
        rows: vec![],
        dictionaries: vec![Some(dict), None],
    };
    let dict = relation.dictionaries[0].as_ref().unwrap();
    let sym = |k: i32| Some(texts[k as usize].clone());
    // Listed order: [0, 1, 2, 3, 4], count = 2.
    // Input arrives newest-first: sym 3 (token 0, newest), sym 1 (token 1, 2nd newest),
    // sym 4 (token 2), sym 2 (token 3), sym 0 (token 4, oldest).
    // Expected output: the 2 newest rows (sym 3 and sym 1) in listed order -> [sym 1, sym 3].
    let rows = vec![
        vec![sym(3), long(300)],
        vec![sym(1), long(100)],
        vec![sym(4), long(400)],
        vec![sym(2), long(200)],
        vec![sym(0), long(0)],
    ];
    let spec = shared(
        LatestSpec::new(
            &[(0, SqlType::SYMBOL)],
            Newness::First,
            Rank::Token,
            copied(&[(0, SqlType::SYMBOL), (1, SqlType::LONG)], alloc).unwrap(),
            false,
            Order::Listed,
            alloc,
        )
        .unwrap(),
        alloc,
    )
    .unwrap();
    let listed = [0i32, 1, 2, 3, 4];
    let keys = Keys {
        symbols: &[5],
        count: 2,
        listed: Some(Listed { symbols: &listed, is_excluded: false }),
    };
    let latest = Latest::of_symbols(spec, &keys, alloc).unwrap();
    let mut driver = LatestDriver::new(alloc);
    let batch = relation.batch(&rows, rng);
    let inp = Input {
        columns: &batch.descs,
        rows: rows.len(),
        first_token: 0,
        ids: None,
    };
    // SAFETY: `batch` lives for the call.
    let _ = unsafe { driver.push(&latest, &inp) }.unwrap();
    batch.end();
    driver.finish();
    assert_eq!(latest.next_round().unwrap(), 0);
    let mut reader = LatestReader::new(&[dict.address()], alloc).unwrap();
    let mut outputs = Outputs::new(alloc);
    reader.begin(&latest, 0).unwrap();
    let _ = reader.next(&latest, 10, outputs.batch()).unwrap();
    let out = outputs.take();
    outputs.end();
    assert_eq!(out, vec![vec![sym(1), long(100)], vec![sym(3), long(300)]]);
    drop((reader, outputs, driver, latest));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Concurrent multi-threaded `Symbols::compete` resolves every listed key and stops early safely.
#[test]
fn concurrent_symbols_compete_early_stop() {
    use crate::allocator::AcVec;
    use crate::kernel::latest::symbols::{Keys, Listed, Symbols};
    use crate::kernel::row_store::ColumnReader;
    use crate::kernel::simd::Tier;
    use std::sync::Barrier;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let listed: Vec<i32> = (0..16).collect();
    let keys = Keys {
        symbols: &[32],
        count: 16,
        listed: Some(Listed { symbols: &listed, is_excluded: false }),
    };
    let symbols = Symbols::new(&keys, Order::Listed, allocator).unwrap();
    let barrier = Barrier::new(4);
    let total_winners = AtomicUsize::new(0);
    thread::scope(|scope| {
        for tid in 0..4u32 {
            let symbols = &symbols;
            let barrier = &barrier;
            let total_winners = &total_winners;
            scope.spawn(move || {
                let mut col = vec![20i32; 256];
                for k in 0..16i32 {
                    col[(k as usize) * 4 + (tid as usize)] = k;
                }
                let desc = ColumnDesc {
                    data: col.as_ptr() as u64,
                    data_size: size_of_val(col.as_slice()) as u64,
                    layout: layout::FIXED,
                    ty: SqlType::SYMBOL.code(),
                    identity_step: 1,
                    ..ColumnDesc::default()
                };
                let mut reader = ColumnReader::new(SqlType::SYMBOL, allocator).unwrap();
                // SAFETY: `col` lives for the read.
                unsafe { reader.read(&desc, 0, col.len(), Tier::detect()) }.unwrap();
                let mut winners = AcVec::new_in(allocator.clone());
                barrier.wait();
                // Run multiple morsels (newest first) so threads race on resolving keys and hit early stop.
                for round in 0..8u32 {
                    winners.clear();
                    let own = u32::MAX - (round * 4 + tid);
                    symbols
                        .compete(std::slice::from_ref(&reader), col.len(), own, &mut winners)
                        .unwrap();
                    total_winners.fetch_add(winners.len(), Ordering::Relaxed);
                }
            });
        }
    });
    // Every key 0..16 must have a winning morsel, and morsel 0 (`u32::MAX`) must beat all older ones.
    for k in 0..16i32 {
        assert!(symbols.is_newest((k + 1) as u32, u32::MAX));
    }
    assert!(total_winners.load(Ordering::Relaxed) >= 16);
    drop(symbols);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Every plan makes one, so it allocates the lists that it has and no other ones: the columns of
/// the key, their types, the layout of its rows and their numbers, and those of the kept values.
#[test]
fn a_specification_allocates_its_lists_alone() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let columns = [
        (0, SqlType::SYMBOL),
        (1, SqlType::LONG),
        (2, SqlType::VARCHAR),
    ];
    let kept = copied(&columns, &allocator).unwrap();
    let before = tas.malloc_count();
    let spec = LatestSpec::new(
        &columns[..2],
        Newness::Last,
        Rank::Token,
        kept,
        false,
        Order::Rows,
        &allocator,
    )
    .unwrap();
    assert_eq!((tas.malloc_count() - before, tas.realloc_count()), (5, 0));
    assert_eq!(spec.columns().collect::<Vec<_>>(), [0, 1, 2]);
    let layout = spec.layout(8, &allocator).unwrap();
    assert_eq!((tas.malloc_count() - before, tas.realloc_count()), (6, 0));
    let types: Vec<_> = layout.fields().iter().map(|field| field.ty).collect();
    assert_eq!(types, columns.map(|(_, ty)| ty));
}
