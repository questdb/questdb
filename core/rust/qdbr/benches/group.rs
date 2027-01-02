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

//! GROUP BY, apart in what its drivers do with the rows, the merge of their groups and the
//! read of the result: over few and many groups, time buckets in order with a hash table and
//! as a stream, and rows of which each is a group; with one, four or eight threads.
//!
//! Each query is `SELECT key, sum(value), count(*)`. A number is the median of [`RUNS`] in
//! nanoseconds per input row: the time that passed, which more threads shorten. The cases of
//! few rows take the time of a whole execution, in which little but the fixed cost of the
//! operator is left. Arguments pick cases by a part of their name.

#![feature(allocator_api)]

use questdbr::allocator::{Accounts, MemTracking, QdbAllocator};
use questdbr::kernel::agg::create::Function;
use questdbr::kernel::expr::input::{layout, ColumnDesc};
use questdbr::kernel::expr::symbols::{SymbolsDesc, FLAG_UNIQUE};
use questdbr::kernel::expr::types::SqlType;
use questdbr::kernel::group::{
    AggregateCall, GroupDriver, GroupInput, GroupReader, GroupSpec, Grouping, StreamDriver,
    StreamGrouping, StreamSpec,
};
use questdbr::kernel::progress::Progress;
use questdbr::kernel::row_store::RowBatch;
use questdbr::kernel::tokens::Tokens;
use questdbr::kernel::BATCH_ROWS;
use std::hint::black_box;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const RUNS: usize = 5;
/// The rows that a driver takes at once.
const MORSEL_ROWS: usize = 1 << 16;

static MEM_TRACKING: MemTracking = MemTracking::new();
static TAGGED_USED: AtomicUsize = AtomicUsize::new(0);
static ACCOUNTS: Accounts = Accounts::new(&MEM_TRACKING, std::ptr::null(), &TAGGED_USED, 0);

fn allocator() -> QdbAllocator {
    ACCOUNTS.allocator()
}

/// SplitMix64 finalizer: a bijection, so distinct inputs give distinct keys.
fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// The key of a query.
#[derive(Copy, Clone, PartialEq)]
enum Kind {
    Symbol,
    Long,
    /// Hours, in order.
    Hours,
    /// Hours in order, which a stream groups.
    Stream,
    /// Two LONG columns.
    Pair,
    /// Texts of 16 bytes.
    Text,
    /// None: all rows are one group.
    All,
}

/// The rows of a query.
struct Table {
    keys: Vec<Vec<u64>>,
    ty: SqlType,
    values: Vec<u64>,
    symbols: Box<SymbolsDesc>,
    _texts: Vec<String>,
}

impl Table {
    fn new(kind: Kind, rows: usize, groups: usize) -> Self {
        let number = |row: usize| match kind {
            Kind::Hours | Kind::Stream => (row as u128 * groups as u128 / rows as u128) as u64,
            // each row of its own
            _ if groups == rows => row as u64,
            _ => mix(row as u64 + 77) % groups as u64,
        };
        let numbers = || (0..rows).map(number);
        let mut texts = vec![];
        let (ty, keys): (_, Vec<Vec<u64>>) = match kind {
            Kind::Symbol => {
                let keys: Vec<u64> = numbers().collect();
                let pairs = keys
                    .chunks(2)
                    .map(|pair| pair[0] | pair[pair.len() - 1] << 32);
                (SqlType::SYMBOL, vec![pairs.collect()])
            }
            Kind::Long => (SqlType::LONG, vec![numbers().map(mix).collect()]),
            Kind::All => (SqlType::LONG, vec![]),
            Kind::Hours | Kind::Stream => {
                let hours = numbers().map(|hour| 1_700_000_000_000_000 + hour * 3_600_000_000);
                (SqlType::LONG, vec![hours.collect()])
            }
            Kind::Pair => {
                let low = numbers().map(|number| mix(number % 1_000));
                (
                    SqlType::LONG,
                    vec![low.collect(), numbers().map(mix).collect()],
                )
            }
            Kind::Text => {
                texts = (0..groups)
                    .map(|n| format!("{:016x}", mix(n as u64)))
                    .collect();
                let entry = |number: u64| {
                    let text = &texts[number as usize];
                    [(text.len() as u64) << 4 | 2, text.as_ptr() as u64]
                };
                (SqlType::VARCHAR, vec![numbers().flat_map(entry).collect()])
            }
        };
        Self {
            keys,
            ty,
            values: (0..rows as u64).collect(),
            symbols: Box::new(SymbolsDesc {
                offsets: 8,
                values: 8,
                count: groups as i32,
                flags: FLAG_UNIQUE,
                ..SymbolsDesc::default()
            }),
            _texts: texts,
        }
    }

    /// The columns from the row `first` on: the keys, then the value.
    fn columns(&self, first: usize, descs: &mut Vec<ColumnDesc>) {
        descs.clear();
        let types = self.keys.iter().map(|keys| (self.ty, keys));
        for (ty, column) in types.chain([(SqlType::LONG, &self.values)]) {
            let is_text = ty == SqlType::VARCHAR;
            let start = column.as_ptr() as u64;
            let size = column.len() as u64 * 8;
            descs.push(ColumnDesc {
                layout: if is_text {
                    layout::VARCHAR_SLICE
                } else {
                    layout::FIXED
                },
                ty: ty.code(),
                data: if is_text { 0 } else { start },
                data_size: if is_text { 0 } else { size },
                aux: if is_text { start } else { 0 },
                aux_size: if is_text { size } else { 0 },
                identity_start: first as i32,
                identity_step: 1,
                symbols: if ty == SqlType::SYMBOL {
                    &raw const *self.symbols as u64
                } else {
                    0
                },
                ..ColumnDesc::default()
            });
        }
    }

    /// Runs `body` with each batch of the rows `range`.
    fn batches(
        &self,
        range: Range<usize>,
        descs: &mut Vec<ColumnDesc>,
        mut body: impl FnMut(&GroupInput),
    ) {
        for first in range.clone().step_by(BATCH_ROWS) {
            self.columns(first, descs);
            body(&GroupInput {
                columns: descs,
                rows: BATCH_ROWS.min(range.end - first),
                tokens: Tokens::From(first as u64),
                lasting: &[],
            });
        }
    }

    fn rows(&self) -> usize {
        self.values.len()
    }

    /// Runs `body` with the keys and the calls of the query.
    fn query<T>(&self, body: impl FnOnce(&[(u32, SqlType)], &[AggregateCall]) -> T) -> T {
        let keys: Vec<_> = (0..self.keys.len() as u32)
            .map(|at| (at, self.ty))
            .collect();
        let value = [(keys.len() as u32, SqlType::LONG)];
        let call = |function, args| AggregateCall {
            function,
            args,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        };
        body(
            &keys,
            &[
                call(Function::Sum, &value[..]),
                call(Function::CountStar, &[][..]),
            ],
        )
    }
}

fn in_threads<T: Send>(drivers: &mut [T], body: impl Fn(&mut T) + Sync) -> Duration {
    let start = Instant::now();
    if let [driver] = drivers {
        body(driver);
    } else {
        std::thread::scope(|scope| {
            for driver in drivers {
                scope.spawn(|| body(driver));
            }
        });
    }
    start.elapsed()
}

/// Runs `body` with 0, 1, 2 and so on below `count`, each once, whatever thread gets it.
fn each(next: &AtomicUsize, count: usize, mut body: impl FnMut(usize)) {
    loop {
        let index = next.fetch_add(1, Ordering::Relaxed);
        if index >= count {
            return;
        }
        body(index);
    }
}

struct Driver<T>(T, Vec<ColumnDesc>);

// SAFETY: a driver and the columns it reads go from thread to thread, one at a time.
unsafe impl<T> Send for Driver<T> {}

fn drivers<T>(threads: usize, new: impl Fn() -> T) -> Vec<Driver<T>> {
    (0..threads).map(|_| Driver(new(), vec![])).collect()
}

fn morsel(table: &Table, index: usize) -> Range<usize> {
    let first = index * MORSEL_ROWS;
    first..(first + MORSEL_ROWS).min(table.rows())
}

/// Runs a hash GROUP BY, and returns the time of each phase and the number of groups.
fn group(
    table: &Table,
    spec: &Arc<GroupSpec, QdbAllocator>,
    threads: usize,
) -> ([Duration; 3], usize) {
    let allocator = &allocator();
    let grouping = Grouping::new(Arc::clone(spec), threads, 0, 0, allocator).unwrap();
    let mut workers = drivers(threads, || {
        GroupDriver::new(Arc::clone(spec), allocator).unwrap()
    });
    let next = AtomicUsize::new(0);
    let push = in_threads(&mut workers, |Driver(driver, descs)| {
        each(&next, table.rows().div_ceil(MORSEL_ROWS), |index| {
            table.batches(morsel(table, index), descs, |input| {
                // SAFETY: the columns last.
                let progress = unsafe { driver.push(&grouping, input) }.unwrap();
                assert_eq!(progress, Progress::NeedsInput);
            });
        });
        grouping.finish(driver).unwrap();
    });
    let start = Instant::now();
    loop {
        let tasks = grouping.next_round().unwrap();
        if tasks == 0 {
            break;
        }
        let next = AtomicUsize::new(0);
        in_threads(&mut workers, |Driver(driver, _)| {
            each(&next, tasks, |task| {
                grouping.merge(driver, task).unwrap();
            });
        });
    }
    let merge = start.elapsed();
    let mut readers = drivers(threads, || {
        GroupReader::new(Arc::clone(spec), None, allocator).unwrap()
    });
    let (next, groups) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let parts = grouping.parts().unwrap();
    let read = in_threads(&mut readers, |Driver(reader, _)| {
        let mut batch = RowBatch::new(allocator);
        each(&next, parts, |part| {
            reader.begin(part);
            loop {
                // SAFETY: the dictionary lasts.
                let progress = unsafe { reader.next(&grouping, &mut batch) }.unwrap();
                groups.fetch_add(batch.rows(), Ordering::Relaxed);
                black_box(batch.columns());
                if progress == Progress::NeedsInput {
                    break;
                }
            }
        });
    });
    ([push, merge, read], groups.into_inner())
}

/// Runs a stream GROUP BY, which returns its groups as it reads the rows.
fn stream(
    table: &Table,
    spec: &Arc<StreamSpec, QdbAllocator>,
    threads: usize,
) -> ([Duration; 3], usize) {
    let allocator = &allocator();
    let grouping = StreamGrouping::new(Arc::clone(spec), allocator);
    let mut workers = drivers(threads, || {
        StreamDriver::new(Arc::clone(spec), allocator).unwrap()
    });
    let (morsel_at, groups) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let morsels = table.rows().div_ceil(MORSEL_ROWS);
    let take = |batch: &RowBatch, progress| {
        groups.fetch_add(batch.rows(), Ordering::Relaxed);
        black_box(batch.columns());
        progress == Progress::HasOutput
    };
    // SAFETY: there is no dictionary.
    let next = |driver: &mut StreamDriver, batch: &mut RowBatch| {
        unsafe { driver.next(&grouping, batch) }.unwrap()
    };
    let push = in_threads(&mut workers, |Driver(driver, descs)| {
        let mut batch = RowBatch::new(allocator);
        each(&morsel_at, morsels, |index| {
            driver.begin(index).unwrap();
            table.batches(morsel(table, index), descs, |input| {
                loop {
                    // SAFETY: the columns last.
                    let progress = unsafe { driver.push(&grouping, input, &mut batch) }.unwrap();
                    if !take(&batch, progress) {
                        break;
                    }
                }
            });
            driver.end(Some(index + 1)).unwrap();
            loop {
                let progress = next(driver, &mut batch);
                if !take(&batch, progress) {
                    break;
                }
            }
        });
    });
    let start = Instant::now();
    let Driver(driver, _) = &mut workers[0];
    driver.seal(&grouping, morsels).unwrap();
    let mut batch = RowBatch::new(allocator);
    loop {
        let progress = next(driver, &mut batch);
        if !take(&batch, progress) {
            break;
        }
    }
    ([push, start.elapsed(), Duration::ZERO], groups.into_inner())
}

/// A query with a plan, which runs any number of times.
enum Plan {
    Hash(Arc<GroupSpec, QdbAllocator>),
    Stream(Arc<StreamSpec, QdbAllocator>),
}

impl Plan {
    fn new(table: &Table, kind: Kind) -> Self {
        let allocator = &allocator();
        table.query(|keys, calls| match kind {
            Kind::Stream => {
                let spec = StreamSpec::new(keys, &[], calls, false, allocator).unwrap();
                Plan::Stream(Arc::try_new_in(spec, allocator.clone()).unwrap())
            }
            _ => {
                let spec = GroupSpec::new(keys, calls, allocator).unwrap();
                Plan::Hash(Arc::try_new_in(spec, allocator.clone()).unwrap())
            }
        })
    }

    fn run(&self, table: &Table, threads: usize) -> ([Duration; 3], usize) {
        match self {
            Plan::Hash(spec) => group(table, spec, threads),
            Plan::Stream(spec) => stream(table, spec, threads),
        }
    }
}

/// Prints the time of an execution over a few rows, by one thread: the least of many means.
fn time_few_rows(name: &str, kind: Kind, rows: usize, groups: usize) {
    const EXECUTIONS: u32 = 1_000;
    let table = Table::new(kind, rows, groups);
    let plan = Plan::new(&table, kind);
    let mean = |_| {
        let start = Instant::now();
        for _ in 0..EXECUTIONS {
            assert_eq!(plan.run(&table, 1).1, groups);
        }
        start.elapsed().as_nanos() as f64 / EXECUTIONS as f64
    };
    let least = (0..300).map(mean).fold(f64::INFINITY, f64::min);
    println!("{name:<24} {:>8} {:>44.0} ns", 1, least);
}

fn main() {
    let filter: Vec<_> = std::env::args()
        .skip(1)
        .filter(|arg| !arg.starts_with('-'))
        .collect();
    let is_picked = |name: &str| filter.is_empty() || filter.iter().any(|part| name.contains(part));
    for (name, kind, rows, groups) in [
        ("1 row, no key", Kind::All, 1, 1),
        ("1 row, LONG", Kind::Long, 1, 1),
        ("1 row, VARCHAR", Kind::Text, 1, 1),
        ("1 row, stream", Kind::Stream, 1, 1),
        ("1000 rows, no key", Kind::All, 1_000, 1),
        ("1000 rows, LONG", Kind::Long, 1_000, 10),
        ("1000 rows, VARCHAR", Kind::Text, 1_000, 10),
        ("1000 rows, stream", Kind::Stream, 1_000, 10),
    ] {
        if is_picked(name) {
            time_few_rows(name, kind, rows, groups);
        }
    }
    println!(
        "{:<24} {:>8} {:>8} {:>8} {:>8} {:>8}",
        "keys", "threads", "rows", "groups", "read", "all"
    );
    for (name, kind, rows, groups) in [
        ("few SYMBOL", Kind::Symbol, 1 << 24, 10),
        ("few LONG", Kind::Long, 1 << 24, 10),
        ("few (LONG, LONG)", Kind::Pair, 1 << 24, 10),
        ("few VARCHAR", Kind::Text, 1 << 24, 10),
        ("100k SYMBOL", Kind::Symbol, 1 << 24, 100_000),
        ("100k LONG", Kind::Long, 1 << 24, 100_000),
        ("100k VARCHAR", Kind::Text, 1 << 23, 100_000),
        ("300k LONG", Kind::Long, 1 << 24, 300_000),
        // with 1 << 24 rows, 4 threads would reach the limit at which a driver merges its rows
        // on their last ones, or not
        ("1m LONG", Kind::Long, 15 << 20, 1_000_000),
        ("5m LONG", Kind::Long, 1 << 24, 5_000_000),
        ("5m (LONG, LONG)", Kind::Pair, 1 << 24, 5_000_000),
        ("10k hours", Kind::Hours, 1 << 24, 10_000),
        ("10k hours, stream", Kind::Stream, 1 << 24, 10_000),
        ("1m hours", Kind::Hours, 1 << 24, 1_000_000),
        ("1m hours, stream", Kind::Stream, 1 << 24, 1_000_000),
        ("each row LONG", Kind::Long, 1 << 23, 1 << 23),
        ("each row hour, stream", Kind::Stream, 1 << 23, 1 << 23),
    ] {
        if !is_picked(name) {
            continue;
        }
        let table = Table::new(kind, rows, groups);
        let plan = Plan::new(&table, kind);
        for threads in [1, 4, 8] {
            let mut runs: Vec<_> = (0..RUNS)
                .map(|_| {
                    let (times, found) = plan.run(&table, threads);
                    assert!(found <= groups && found > groups / 2);
                    times
                })
                .collect();
            runs.sort_by_key(|times| times.iter().sum::<Duration>());
            let times = runs[RUNS / 2];
            let per_row = |time: Duration| time.as_nanos() as f64 / rows as f64;
            println!(
                "{name:<24} {threads:>8} {:>8.2} {:>8.2} {:>8.2} {:>8.2}",
                per_row(times[0]),
                per_row(times[1]),
                per_row(times[2]),
                per_row(times.iter().sum())
            );
        }
    }
}
