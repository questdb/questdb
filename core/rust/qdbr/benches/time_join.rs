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

//! The joins by time: ASOF JOIN with a collected right side and with a table, over many and
//! few keys, dense and sparse left sides, with a TOLERANCE and without; HORIZON, WINDOW,
//! SPLICE and MARKOUT JOIN.
//!
//! The keys and the values are LONGs, and both sides are in time order. Each number is the
//! median of [`RUNS`] in nanoseconds per row: the time that passed, which more threads
//! shorten. Arguments pick cases by a part of their name.

#![feature(allocator_api)]

use questdbr::allocator::{Accounts, MemTracking, QdbAllocator};
use questdbr::kernel::agg::create::Function;
use questdbr::kernel::expr::input::{layout, ColumnDesc};
use questdbr::kernel::expr::types::SqlType;
use questdbr::kernel::join::KeyColumn;
use questdbr::kernel::key_columns::KeyPart;
use questdbr::kernel::progress::Progress;
use questdbr::kernel::row_store::RowBatch;
use questdbr::kernel::symbol_map::SymbolMapDesc;
use questdbr::kernel::time::asof::{AsofDriver, AsofParts, Nearest};
use questdbr::kernel::time::horizon::{HorizonDriver, HorizonRight, HorizonSide, HorizonSpec};
use questdbr::kernel::time::markout::{Markout, MarkoutDriver, MarkoutParts};
use questdbr::kernel::time::reach::Reach;
use questdbr::kernel::time::right::{Right, RightDriver, RightParts, RightSpec};
use questdbr::kernel::time::side::{Side, SideDriver};
use questdbr::kernel::time::splice::ranges::{RangeDriver, Ranges, RangesParts, SideSource};
use questdbr::kernel::time::splice::SideParts;
use questdbr::kernel::time::streamed::{StreamParts, StreamedAsof};
use questdbr::kernel::time::table::frames::{FrameDesc, FrameRows, Table};
use questdbr::kernel::time::table::search::{TableParts, TableSpec};
use questdbr::kernel::time::table::TableAsofDriver;
use questdbr::kernel::time::window::driver::WindowDriver;
use questdbr::kernel::time::window::frames::{FrameParts, Prevailing};
use questdbr::kernel::time::window::slice_rows::{SliceParts, SliceSpec};
use questdbr::kernel::time::window::{Source, WindowCall, WindowSpec};
use questdbr::kernel::tokens::Tokens;
use questdbr::kernel::BATCH_ROWS;
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const RUNS: usize = 5;
const FRAME_ROWS: usize = 1 << 20;
/// The left batches that a driver takes at once where it reads on from one to the next.
const MORSEL: usize = 64;
const KEY: usize = 0;
const TIME: usize = 1;
const VALUE: usize = 2;
const TYPES: [SqlType; 3] = [SqlType::LONG, SqlType::TIMESTAMP_MICRO, SqlType::LONG];
const COLUMNS: [(u32, SqlType); 3] = [(0, TYPES[0]), (1, TYPES[1]), (2, TYPES[2])];

static MEM_TRACKING: MemTracking = MemTracking::new();
static TAGGED_USED: AtomicUsize = AtomicUsize::new(0);
static ACCOUNTS: Accounts = Accounts::new(&MEM_TRACKING, std::ptr::null(), &TAGGED_USED, 0);

fn allocator() -> QdbAllocator {
    ACCOUNTS.allocator()
}

/// A driver and the batch of its output.
fn with_batch<T>(driver: T) -> (T, RowBatch) {
    (driver, RowBatch::new(&allocator()))
}

/// SplitMix64 finalizer.
fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// One side: its columns are [`KEY`], [`TIME`] and [`VALUE`].
struct Rows([Vec<i64>; 3]);

impl Rows {
    /// `rows` rows of `keys` keys in no order, `step` apart in time.
    fn new(rows: usize, keys: u64, step: i64, seed: u64) -> Self {
        let numbers = 0..rows as u64;
        let key = |row| (mix(row ^ seed << 40) % keys) as i64 * 1_000_003;
        Self([
            numbers.clone().map(key).collect(),
            numbers.clone().map(|row| row as i64 * step).collect(),
            numbers.map(|row| row as i64 & 0xFFFF).collect(),
        ])
    }

    fn len(&self) -> usize {
        self.0[KEY].len()
    }

    fn columns(&self, first: usize, rows: usize) -> [ColumnDesc; 3] {
        std::array::from_fn(|at| ColumnDesc {
            layout: layout::FIXED,
            ty: TYPES[at].code(),
            data: self.0[at][first..].as_ptr() as u64,
            data_size: rows as u64 * 8,
            identity_step: 1,
            ..ColumnDesc::default()
        })
    }

    /// The columns of the batch `index`, its first row and its rows.
    fn batch(&self, index: usize) -> Option<([ColumnDesc; 3], usize, usize)> {
        let first = index * BATCH_ROWS;
        let rows = self.len().checked_sub(first).filter(|&rows| rows > 0)?;
        let rows = rows.min(BATCH_ROWS);
        Some((self.columns(first, rows), first, rows))
    }

    /// The batches from the number that `next` counts.
    fn take(&self, next: &AtomicUsize) -> Option<([ColumnDesc; 3], usize, usize)> {
        self.batch(next.fetch_add(1, Ordering::Relaxed))
    }
}

/// Lets a thread take a driver, whose raw pointers lead into its own memory.
struct Driver<T>(T);

// SAFETY: one thread at a time uses a driver.
unsafe impl<T> Send for Driver<T> {}

fn drivers<T>(count: usize, new: impl Fn(usize) -> T) -> Vec<Driver<T>> {
    (0..count).map(|at| Driver(new(at))).collect()
}

/// Rows of a frame whose memory lasts.
fn lasting(columns: &[ColumnDesc], rows: usize) -> FrameRows<'_> {
    FrameRows {
        columns,
        rows,
        lasting: &[1; 3],
        ..Default::default()
    }
}

fn in_threads<T>(drivers: &mut [Driver<T>], body: impl Fn(&mut T) + Sync) -> Duration {
    let start = Instant::now();
    if let [driver] = drivers {
        body(&mut driver.0);
    } else {
        std::thread::scope(|scope| {
            for driver in drivers {
                let body = &body;
                scope.spawn(move || {
                    let driver: &mut Driver<T> = driver;
                    body(&mut driver.0)
                });
            }
        });
    }
    start.elapsed()
}

/// Runs the tasks of each round that `plan` returns.
fn run_rounds<S: Sync, T>(
    shared: &S,
    drivers: &mut [Driver<T>],
    plan: impl Fn(&S) -> usize,
    run: impl Fn(&S, &mut T, usize) + Sync,
) -> Duration {
    let start = Instant::now();
    loop {
        let tasks = plan(shared);
        if tasks == 0 {
            return start.elapsed();
        }
        let next = AtomicUsize::new(0);
        in_threads(drivers, |driver| loop {
            let task = next.fetch_add(1, Ordering::Relaxed);
            if task >= tasks {
                break;
            }
            run(shared, driver, task);
        });
    }
}

struct Case {
    left: Rows,
    right: Rows,
    is_keyed: bool,
    tolerance: Option<i64>,
}

impl Case {
    fn asof(&self) -> AsofParts {
        AsofParts {
            nearest: Nearest::NotAfter,
            time: (TIME as u32, TYPES[TIME]),
            before: Reach::Constant(0),
            tolerance: self.tolerance,
            check: None,
        }
    }

    fn right_spec(&self) -> Arc<RightSpec, QdbAllocator> {
        let key = KeyColumn {
            ty: TYPES[KEY],
            build: 0,
            probe: 0,
            is_null_equal: true,
        };
        let value = [(VALUE as u32, TYPES[VALUE])];
        let parts = RightParts {
            keys: if self.is_keyed { &[key] } else { &[] },
            columns: 3,
            time: (TIME as u32, TYPES[TIME]),
            output: &value,
            dense: &value,
        };
        Arc::new_in(RightSpec::new(parts, &allocator()).unwrap(), allocator())
    }

    fn table_spec(&self) -> Arc<TableSpec, QdbAllocator> {
        let keys = [KeyPart {
            ty: TYPES[KEY],
            is_null_equal: true,
        }];
        let count = self.is_keyed as usize;
        let parts = TableParts {
            output: &[(0, TYPES[VALUE])],
            time: (2, TYPES[TIME]),
            keys: &keys[..count],
            left_keys: &[KEY as u32][..count],
            right_keys: &[1][..count],
            check: None,
            is_filtered: false,
        };
        Arc::new_in(TableSpec::new(parts, &allocator()).unwrap(), allocator())
    }

    fn collect(&self, spec: &Arc<RightSpec, QdbAllocator>, threads: usize) -> (Right, Duration) {
        let own = allocator();
        let right = Right::new(Arc::clone(spec), self.right.len() as u64, threads, &own).unwrap();
        let new = |at| RightDriver::new(Arc::clone(spec), at, &own).unwrap();
        let mut drivers = drivers(threads, new);
        let next = AtomicUsize::new(0);
        let time = in_threads(&mut drivers, |driver| {
            while let Some((columns, first, rows)) = self.right.take(&next) {
                let tokens = Tokens::From(first as u64);
                // SAFETY: the rows last, here and below.
                unsafe { driver.push(&right, &columns, rows, tokens, &[1; 3]) }.unwrap();
            }
            right.finish(driver).unwrap();
        });
        let plan = |right: &Right| unsafe { right.next_round(&[0; 3]) }.unwrap();
        let run =
            |right: &Right, driver: &mut RightDriver, task| right.merge(driver, task).unwrap();
        let ordered = run_rounds(&right, &mut drivers, plan, run);
        (right, time + ordered)
    }

    fn table(&self) -> Table {
        let firsts = (0..self.right.len()).step_by(FRAME_ROWS);
        let frame = |first: usize| {
            let rows = FRAME_ROWS.min(self.right.len() - first);
            FrameDesc {
                first_time: self.right.0[TIME][first],
                last_time: self.right.0[TIME][first + rows - 1],
                rows: rows as u64,
                is_exact: 1,
            }
        };
        let frames: Vec<_> = firsts.map(frame).collect();
        let symbols = [SymbolMapDesc::default(); 1];
        // SAFETY: the keys have no dictionary.
        unsafe { Table::new(&frames, &symbols[..self.is_keyed as usize], &allocator()) }.unwrap()
    }

    /// The columns of a frame: those that the join returns, and then the key and the time.
    fn frame(&self, number: usize) -> ([ColumnDesc; 3], usize) {
        let first = number * FRAME_ROWS;
        let rows = FRAME_ROWS.min(self.right.len() - first);
        let columns = self.right.columns(first, rows);
        ([VALUE, KEY, TIME].map(|at| columns[at]), rows)
    }

    /// ASOF JOIN with a collected right side.
    fn join(&self, spec: &Arc<RightSpec, QdbAllocator>, right: &Right, threads: usize) -> Duration {
        let new = |_| with_batch(AsofDriver::new(spec, &self.asof(), &allocator()).unwrap());
        let next = AtomicUsize::new(0);
        in_threads(&mut drivers(threads, new), |(driver, batch)| {
            while let Some((columns, _, rows)) = self.left.take(&next) {
                // SAFETY: the rows last.
                unsafe { driver.join(right, &columns, rows, batch) }.unwrap();
                black_box(batch.columns());
            }
        })
    }

    /// ASOF JOIN with a table.
    fn search(&self, threads: usize) -> Duration {
        let (spec, table) = (self.table_spec(), self.table());
        let new =
            |_| with_batch(TableAsofDriver::new(&spec, &self.asof(), None, &allocator()).unwrap());
        let next = AtomicUsize::new(0);
        in_threads(&mut drivers(threads, new), |(driver, batch)| {
            while let Some((columns, _, rows)) = self.left.take(&next) {
                // SAFETY: the rows last, here and below.
                unsafe { driver.begin(&table, &columns, rows) }.unwrap();
                while unsafe { driver.next(&table, batch) }.unwrap() == Progress::NeedsInput {
                    let (columns, rows) = self.frame(driver.search().wanted());
                    let frame = lasting(&columns, rows);
                    unsafe { driver.search().open_frame(&table, frame) }.unwrap();
                }
                black_box(batch.columns());
            }
        })
    }

    /// ASOF JOIN of two inputs in time order, on one thread.
    fn stream(&self) -> Duration {
        let keys = [KeyPart {
            ty: TYPES[KEY],
            is_null_equal: true,
        }];
        let count = self.is_keyed as usize;
        let parts = StreamParts {
            keys: &keys[..count],
            left_keys: &[KEY as u32][..count],
            right_keys: &[KEY as u32][..count],
            output: &COLUMNS,
            right_time: (TIME as u32, TYPES[TIME]),
        };
        let mut join = StreamedAsof::new(self.asof(), parts, &allocator()).unwrap();
        let mut batch = RowBatch::new(&allocator());
        let start = Instant::now();
        let mut right = (0..).map_while(|at| self.right.batch(at));
        for (columns, _, rows) in (0..).map_while(|at| self.left.batch(at)) {
            // SAFETY: the rows last, here and below.
            unsafe { join.begin(&columns, rows) }.unwrap();
            while unsafe { join.next(&mut batch) }.unwrap() == Progress::NeedsInput {
                match right.next() {
                    Some((columns, _, rows)) => {
                        unsafe { join.push(&columns, rows, &[1; 3]) }.unwrap()
                    }
                    None => join.finish(),
                }
            }
            black_box(batch.columns());
        }
        start.elapsed()
    }

    fn horizon(
        &self,
        offsets: &[i64],
        right: Option<(&Arc<RightSpec, QdbAllocator>, &Right)>,
        threads: usize,
    ) -> Duration {
        let table = self.table();
        let (side, right) = match right {
            Some((spec, right)) => (
                HorizonSide::Collected(Arc::clone(spec), None),
                HorizonRight::Collected(right),
            ),
            None => (
                HorizonSide::Table(self.table_spec()),
                HorizonRight::Table(&table),
            ),
        };
        let time = (TIME as u32, TYPES[TIME]);
        let spec = HorizonSpec::new(time, offsets, &[side], &allocator()).unwrap();
        let spec = Arc::new_in(spec, allocator());
        let new = |_| with_batch(HorizonDriver::new(Arc::clone(&spec), &allocator()).unwrap());
        let next = AtomicUsize::new(0);
        in_threads(&mut drivers(threads, new), |(driver, batch)| {
            while let Some((columns, _, rows)) = self.left.take(&next) {
                // SAFETY: the rows last, here and below.
                unsafe { driver.begin(&[right], &columns, rows) }.unwrap();
                loop {
                    match unsafe { driver.next(&[right], batch) }.unwrap() {
                        Progress::NeedsInput => {
                            let Some((_, search)) = driver.search() else {
                                break;
                            };
                            let (columns, rows) = self.frame(search.wanted());
                            let frame = lasting(&columns, rows);
                            unsafe { search.open_frame(&table, frame) }.unwrap();
                        }
                        _ => {
                            black_box(batch.columns());
                        }
                    }
                }
            }
        })
    }

    /// WINDOW JOIN over the rows up to `width` before a left row, which it reads in slices of
    /// a table, or collected.
    fn window_spec(
        &self,
        is_sliced: bool,
        function: Function,
        result: SqlType,
        width: i64,
    ) -> Arc<WindowSpec, QdbAllocator> {
        let own = allocator();
        let frames = FrameParts {
            time: (TIME as u32, TYPES[TIME]),
            before: Reach::Constant(width),
            after: Reach::Constant(0),
            prevailing: Prevailing::Nowhere,
        };
        let call = WindowCall {
            function,
            args: &[0],
            condition: None,
            result,
            params: &[],
            position: 0,
        };
        let source = if is_sliced {
            let key = KeyPart {
                ty: TYPES[KEY],
                is_null_equal: true,
            };
            let count = self.is_keyed as usize;
            let parts = SliceParts {
                keys: &[key][..count],
                left: &[KEY as u32][..count],
                right: &[KEY as u32][..count],
                columns: &[(VALUE as u32, TYPES[VALUE])],
                time: (TIME as u32, TYPES[TIME]),
                frame_time: TIME as u32,
            };
            Source::Table(SliceSpec::new(parts, &own).unwrap())
        } else {
            Source::Collected(self.right_spec())
        };
        let spec = WindowSpec::new(source, frames, None, None, &[call], &own).unwrap();
        Arc::new_in(spec, own)
    }

    /// Joins the windows of the rows of a table, of which each driver reads slices. The drivers
    /// take [`MORSEL`] left batches at a time.
    fn sliced(&self, spec: &Arc<WindowSpec, QdbAllocator>, threads: usize) -> Duration {
        let table = self.table();
        let read = |driver: &mut WindowDriver, rows: &mut RowBatch| loop {
            // SAFETY: the rows last, here and below.
            match unsafe { driver.slices().unwrap().next(&table, rows) }.unwrap() {
                Progress::NeedsInput => {
                    let slices = driver.slices().unwrap();
                    let first = slices.wanted() * FRAME_ROWS;
                    let count = FRAME_ROWS.min(self.right.len() - first);
                    let columns = self.right.columns(first, count);
                    unsafe { slices.open_frame(&table, lasting(&columns, count)) }.unwrap();
                }
                Progress::HasOutput => {
                    unsafe { driver.push_slice(rows.columns(), rows.rows(), &[1; 3]) }.unwrap();
                }
                _ => {
                    while unsafe { driver.finish_slice() }.unwrap() == Progress::NotDone {}
                    return driver.slices().unwrap().ready();
                }
            }
        };
        let new = |_| {
            let driver = WindowDriver::new(Arc::clone(spec), &allocator()).unwrap();
            (with_batch(driver), RowBatch::new(&allocator()))
        };
        let next = AtomicUsize::new(0);
        in_threads(&mut drivers(threads, new), |((driver, batch), rows)| loop {
            let first = next.fetch_add(MORSEL, Ordering::Relaxed);
            for index in first..first + MORSEL {
                let Some((_, first, count)) = self.left.batch(index) else {
                    return;
                };
                let mut done = 0;
                while done < count {
                    let columns = self.left.columns(first + done, count - done);
                    unsafe { driver.begin_slice(&table, &columns, count - done) }.unwrap();
                    done += read(driver, rows);
                    while unsafe { driver.next(None, batch) }.unwrap() != Progress::NeedsInput {
                        black_box(batch.columns());
                    }
                }
            }
        })
    }

    /// Joins the windows of a collected right side: the time to collect that, and the time to
    /// join.
    fn window(&self, spec: &Arc<WindowSpec, QdbAllocator>, threads: usize) -> [Duration; 2] {
        let (own, right) = (allocator(), spec.right().unwrap());
        let side = Side::new(right, Some(spec), self.right.len() as u64, threads, &own).unwrap();
        let mut side_drivers = drivers(threads, |at| {
            SideDriver::new(right, Some(spec), at, &own).unwrap()
        });
        let next = AtomicUsize::new(0);
        let collected = in_threads(&mut side_drivers, |driver| {
            while let Some((columns, first, rows)) = self.right.take(&next) {
                let tokens = Tokens::From(first as u64);
                // SAFETY: the rows last, here and below.
                unsafe {
                    driver
                        .right
                        .push(&side.right, &columns, rows, tokens, &[1; 3])
                }
                .unwrap();
            }
            side.right.finish(&mut driver.right).unwrap();
        });
        let plan = |side: &Side| unsafe { side.next_round(&[0; 3]) }.unwrap();
        let run = |side: &Side, driver: &mut SideDriver, task| side.merge(driver, task).unwrap();
        let ordered = run_rounds(&side, &mut side_drivers, plan, run);
        let new = |_| with_batch(WindowDriver::new(Arc::clone(spec), &allocator()).unwrap());
        let next = AtomicUsize::new(0);
        let joined = in_threads(&mut drivers(threads, new), |(driver, batch)| {
            while let Some((columns, _, rows)) = self.left.take(&next) {
                unsafe { driver.begin(&side, &columns, rows) }.unwrap();
                while unsafe { driver.next(Some(&side), batch) }.unwrap() != Progress::NeedsInput {
                    black_box(batch.columns());
                }
            }
        });
        [collected + ordered, joined]
    }

    /// SPLICE JOIN in ranges of `range_rows` rows of both sides, whose rows have the same times.
    fn splice(&self, threads: usize, range_rows: usize) -> Duration {
        let keys = [KeyPart {
            ty: TYPES[KEY],
            is_null_equal: true,
        }];
        let count = self.is_keyed as usize;
        let parts = || SideParts {
            output: &COLUMNS,
            time: (TIME as u32, TYPES[TIME]),
            keys: &[KEY as u32][..count],
        };
        let side_rows = range_rows / 2;
        let parts = RangesParts {
            keys: &keys[..count],
            left: parts(),
            right: parts(),
            count: self.left.len().div_ceil(side_rows),
            width: 2 * threads,
            is_ordered: false,
            sources: [
                SideSource::Table {
                    time: TIME as u32,
                    symbols: None,
                },
                SideSource::Table {
                    time: TIME as u32,
                    // the keys are no SYMBOLs
                    symbols: Some(std::ptr::NonNull::from(if self.is_keyed {
                        &[None][..]
                    } else {
                        &[][..]
                    })),
                },
            ],
        };
        let join = Ranges::new(parts, &allocator()).unwrap();
        let new = |_| with_batch(RangeDriver::new(&allocator()));
        let plan = |join: &Ranges| join.next_round().unwrap();
        run_rounds(
            &join,
            &mut drivers(threads, new),
            plan,
            |join, (driver, batch), task| {
                // SAFETY: a task runs once and in its round, and the rows last.
                let range = unsafe { driver.begin(join, task) }.unwrap().unwrap_or(0);
                let rows = range * side_rows..self.left.len().min((range + 1) * side_rows);
                let mut next = [rows.start; 2];
                loop {
                    let count = driver.begin_stage(join, BATCH_ROWS).unwrap();
                    for at in 0..count {
                        unsafe { driver.read(join, at, batch) }.unwrap();
                        black_box(batch.columns());
                    }
                    if count > 0 {
                        continue;
                    }
                    let Some(side) = driver.waits_for() else {
                        return;
                    };
                    let first = &mut next[side as usize];
                    let count = BATCH_ROWS.min(rows.end - *first);
                    if count == 0 {
                        driver.finish(join, side).unwrap();
                        continue;
                    }
                    let columns = [&self.left, &self.right][side as usize].columns(*first, count);
                    *first += count;
                    unsafe { driver.push(join, side, &columns, count, &[1; 3]) }.unwrap()
                }
            },
        )
    }
}

/// MARKOUT JOIN of `left` with `offsets` offsets, by stages that wait for `wanted` rows.
fn markout(left: &Rows, offsets: &[i64], threads: usize, wanted: usize) -> Duration {
    let own = allocator();
    let parts = MarkoutParts {
        left: &COLUMNS,
        right: &[(0, SqlType::LONG)],
        time: (TIME as u32, TYPES[TIME]),
        offset: (0, SqlType::LONG),
    };
    let mut join = Markout::new(parts, &own).unwrap();
    let column = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::LONG.code(),
        data: offsets.as_ptr() as u64,
        data_size: offsets.len() as u64 * 8,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    // SAFETY: the rows last, here and below.
    unsafe { join.push_offsets(&[column], offsets.len(), &[1]) }.unwrap();
    let mut drivers = drivers(threads, |_| with_batch(MarkoutDriver::new(&own)));
    let mut batches = (0..).map_while(|at| left.batch(at));
    let mut is_ended = false;
    let start = Instant::now();
    loop {
        let tasks = join.begin_stage(wanted).unwrap();
        if tasks > 0 {
            let (join, next) = (&join, AtomicUsize::new(0));
            in_threads(&mut drivers, |(driver, batch)| loop {
                let task = next.fetch_add(1, Ordering::Relaxed);
                if task >= tasks {
                    break;
                }
                driver.begin(join, task).unwrap();
                while unsafe { driver.next(join, batch) }.unwrap() == Progress::HasOutput {
                    black_box(batch.columns());
                }
            });
        } else if is_ended {
            return start.elapsed();
        } else if let Some((columns, _, rows)) = batches.next() {
            unsafe { join.push(&columns, rows, &[1; 3]) }.unwrap();
        } else {
            join.finish();
            is_ended = true;
        }
    }
}

fn median(mut run: impl FnMut() -> Duration) -> Duration {
    let mut times: Vec<_> = (0..RUNS).map(|_| run()).collect();
    times.sort();
    times[RUNS / 2]
}

fn nanos(time: Duration, rows: usize) -> f64 {
    time.as_nanos() as f64 / rows as f64
}

fn main() {
    let filter: Vec<_> = std::env::args()
        .skip(1)
        .filter(|arg| !arg.starts_with('-'))
        .collect();
    let is_wanted = |name: &str| filter.is_empty() || filter.iter().any(|part| name.contains(part));
    let (million, step) = (1_000_000, 1_000);

    println!("ASOF JOIN: ns per right row to collect, and ns per left row to join");
    println!(
        "{:<44} {:>7} {:>9} {:>9} {:>9} {:>9}",
        "case", "threads", "collect", "join", "table", "streamed"
    );
    for (name, left, right, keys, tolerance) in [
        ("asof, no key", 4 * million, 4 * million, 0, None),
        (
            "asof, no key, sparse left",
            million / 10,
            10 * million,
            0,
            None,
        ),
        (
            "asof, 3 keys, a left row in 5",
            2 * million,
            10 * million,
            3,
            None,
        ),
        ("asof, 10 keys", 4 * million, 4 * million, 10, None),
        (
            "asof, 10 keys, sparse left",
            million / 10,
            10 * million,
            10,
            None,
        ),
        ("asof, 1,000 keys", 4 * million, 4 * million, 1_000, None),
        (
            "asof, 1,000 keys, sparse left",
            million / 10,
            10 * million,
            1_000,
            None,
        ),
        (
            "asof, 1,000 keys, sparse, tolerance",
            million / 10,
            10 * million,
            1_000,
            Some(1_000 * step),
        ),
        (
            "asof, 100,000 keys",
            4 * million,
            4 * million,
            100_000,
            None,
        ),
        (
            "asof, 100,000 keys, tolerance",
            4 * million,
            4 * million,
            100_000,
            Some(1_000 * step),
        ),
        ("asof, 2m keys", 4 * million, 4 * million, 2_000_000, None),
    ] {
        if !is_wanted(name) {
            continue;
        }
        let case = Case {
            left: Rows::new(left, keys.max(1), step * right as i64 / left as i64, 1),
            right: Rows::new(right, keys.max(1), step, 2),
            is_keyed: keys > 0,
            tolerance,
        };
        let spec = case.right_spec();
        for threads in [1, 8] {
            let collected = median(|| case.collect(&spec, threads).1);
            let (side, _) = case.collect(&spec, threads);
            let joined = median(|| case.join(&spec, &side, threads));
            let searched = median(|| case.search(threads));
            let streamed = (threads == 1).then(|| nanos(median(|| case.stream()), left));
            println!(
                "{name:<44} {threads:>7} {:>9.2} {:>9.2} {:>9.2} {:>9.2}",
                nanos(collected, right),
                nanos(joined, left),
                nanos(searched, left),
                streamed.unwrap_or(f64::NAN),
            );
        }
    }

    println!("\nHORIZON JOIN: ns per output row");
    println!(
        "{:<44} {:>7} {:>9} {:>9}",
        "case", "threads", "collected", "table"
    );
    for (name, left, keys, offsets, gap) in [
        ("horizon, no key, 100 offsets", 100_000, 0, 100, 10_000),
        (
            "horizon, 1,000 keys, 100 offsets",
            100_000,
            1_000,
            100,
            10_000,
        ),
        (
            "horizon, 1,000 keys, 5 offsets",
            1_000_000,
            1_000,
            5,
            1_000_000,
        ),
        (
            "horizon, 1,000 keys, 600 offsets, wide",
            20_000,
            1_000,
            600,
            1_000_000,
        ),
    ] {
        if !is_wanted(name) {
            continue;
        }
        let right = 10 * million;
        let case = Case {
            left: Rows::new(left, keys.max(1), step * right as i64 / left as i64, 1),
            right: Rows::new(right, keys.max(1), step, 2),
            is_keyed: keys > 0,
            tolerance: None,
        };
        let offsets: Vec<i64> = (0..offsets).map(|at| at * gap).collect();
        let spec = case.right_spec();
        let (side, _) = case.collect(&spec, 8);
        for threads in [1, 8] {
            let rows = left * offsets.len();
            let collected = median(|| case.horizon(&offsets, Some((&spec, &side)), threads));
            let table = median(|| case.horizon(&offsets, None, threads));
            println!(
                "{name:<44} {threads:>7} {:>9.2} {:>9.2}",
                nanos(collected, rows),
                nanos(table, rows)
            );
        }
    }

    println!("\nWINDOW JOIN: ns per left row to collect the right side, to join, and for both with a table");
    println!(
        "{:<44} {:>7} {:>9} {:>9} {:>9}",
        "case", "threads", "collect", "join", "table"
    );
    let (sum, long) = (Function::Sum, SqlType::LONG);
    for (name, keys, width, function, result) in [
        ("window, no key, sum of 10 rows", 0, 10, sum, long),
        ("window, no key, sum of 1,000 rows", 0, 1_000, sum, long),
        ("window, no key, sum of 100,000 rows", 0, 100_000, sum, long),
        (
            "window, no key, max of 1,000 rows",
            0,
            1_000,
            Function::Max,
            long,
        ),
        (
            "window, 1,000 keys, sum of 10 rows",
            1_000,
            10_000,
            sum,
            long,
        ),
        (
            "window, 1,000 keys, sum of 1,000 rows",
            1_000,
            1_000_000,
            sum,
            long,
        ),
    ] {
        if !is_wanted(name) {
            continue;
        }
        let case = Case {
            left: Rows::new(million, keys.max(1), 4 * step, 1),
            right: Rows::new(4 * million, keys.max(1), step, 2),
            is_keyed: keys > 0,
            tolerance: None,
        };
        let [spec, table_spec] = [false, true]
            .map(|is_sliced| case.window_spec(is_sliced, function, result, width * step));
        for threads in [1, 8] {
            let mut runs: Vec<_> = (0..RUNS).map(|_| case.window(&spec, threads)).collect();
            let [collected, joined] = [0, 1].map(|at| {
                runs.sort_by_key(|run| run[at]);
                runs[RUNS / 2][at]
            });
            let sliced = median(|| case.sliced(&table_spec, threads));
            println!(
                "{name:<44} {threads:>7} {:>9.2} {:>9.2} {:>9.2}",
                nanos(collected, case.left.len()),
                nanos(joined, case.left.len()),
                nanos(sliced, case.left.len())
            );
        }
    }

    println!("\nSPLICE and MARKOUT JOIN: ns per row of the input and of the output");
    for (name, keys) in [
        ("splice, no key", 0),
        ("splice, 1,000 keys", 1_000),
        ("splice, 2,000,000 keys", 2_000_000),
    ] {
        if !is_wanted(name) {
            continue;
        }
        let rows = 4 * million;
        let case = Case {
            left: Rows::new(rows, keys.max(1), step, 1),
            right: Rows::new(rows, keys.max(1), step, 2),
            is_keyed: keys > 0,
            tolerance: None,
        };
        for (threads, range_rows) in [
            (1, 2 * rows),
            (4, 1 << 18),
            (8, 1 << 16),
            (8, 1 << 18),
            (8, 1 << 20),
        ] {
            let time = median(|| case.splice(threads, range_rows));
            let name = format!("{name}, ranges of {range_rows} rows");
            println!("{name:<44} {threads:>7} {:>9.2}", nanos(time, 2 * rows));
        }
    }
    for (name, rows, offsets) in [
        ("markout, 100 offsets", 200_000, 100),
        ("markout, 1,000 offsets", 20_000, 1_000),
    ] {
        if is_wanted(name) {
            let left = Rows::new(rows, 1_000, step, 1);
            let offsets: Vec<i64> = (0..offsets).map(|at| at * 100 * step).collect();
            for (threads, wanted) in [(1, 1), (8, 1 << 17)] {
                let time = median(|| markout(&left, &offsets, threads, wanted));
                println!(
                    "{name:<44} {threads:>7} {:>9.2}",
                    nanos(time, rows * offsets.len())
                );
            }
        }
    }
}
