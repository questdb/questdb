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

//! LATEST ON, apart in what its drivers do with the rows, the merge of their keys and the
//! read of the result: over the symbols of a table that comes newest first, and over keys of
//! any type in rows of any order, against the GROUP BY that takes the last value of each
//! column; with one, four or eight threads.
//!
//! Each query is `SELECT ts, key, x, y FROM t LATEST ON ts PARTITION BY key`. A number is the
//! median of [`RUNS`] in milliseconds: the time that passed, which more threads shorten.
//! A case with few rows runs [`FEW_TIMES`] times for one number, which is that of a single run in
//! microseconds then. Arguments pick cases by a part of their name. A case with texts also runs with a memory
//! limit, a multiple of the least one that lets it run on one thread, and its ratio is the median
//! of the work, the time that the threads ran, against that of the run without a limit next to it.

#![feature(allocator_api)]

use qdb_core::memory_tracker::MemoryTracker;
use questdbr::allocator::{AcVec, Accounts, MemTracking};
use questdbr::kernel::agg::create::Function;
use questdbr::kernel::error::KernelResult;
use questdbr::kernel::expr::input::{layout, ColumnDesc};
use questdbr::kernel::expr::symbols::{SymbolsDesc, FLAG_UNIQUE};
use questdbr::kernel::expr::types::SqlType;
use questdbr::kernel::group::{
    AggregateCall, GroupDriver, GroupInput, GroupReader, GroupSpec, Grouping,
};
use questdbr::kernel::latest::{
    Input, Keys, Latest, LatestDriver, LatestReader, LatestSpec, Newness, Order, Rank,
};
use questdbr::kernel::progress::Progress;
use questdbr::kernel::row_store::RowBatch;
use questdbr::kernel::tokens::Tokens;
use questdbr::kernel::BATCH_ROWS;
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const RUNS: usize = 11;
/// How often a query over at most a batch of rows runs for a number.
const FEW_TIMES: usize = 1_000;
/// The rows that a driver takes at once.
const MORSEL_ROWS: usize = 1 << 16;
/// The bytes of a text.
const TEXT: usize = 20;
const TIME: SqlType = SqlType::TIMESTAMP_MICRO;

static MEM_TRACKING: MemTracking = MemTracking::new();
static TAGGED_USED: AtomicUsize = AtomicUsize::new(0);

/// SplitMix64 finalizer: a bijection, so distinct inputs give distinct keys.
fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// How a query finds the latest rows.
#[derive(Copy, Clone, PartialEq)]
enum Way {
    /// SYMBOL keys that come one after the other, newest first, until each has a row.
    Symbols,
    /// The same with one key that has no row, so that all rows are read.
    AllSymbols,
    /// LONG keys in random order.
    Longs,
    /// The same with a text for one of the values.
    Texts,
    /// The LONG keys with a GROUP BY and the last value of each column.
    Group,
}

/// The rows of a query, whose columns are the time, the key and two values.
struct Table {
    way: Way,
    key: SqlType,
    columns: [Vec<u64>; 4],
    /// The texts that the last column points at.
    texts: Vec<u8>,
    symbols: Box<SymbolsDesc>,
}

impl Table {
    fn new(way: Way, rows: usize, keys: usize) -> Self {
        let is_symbol = matches!(way, Way::Symbols | Way::AllSymbols);
        let numbers = 0..rows as u64;
        let key = match is_symbol {
            true => {
                let key = |row: usize| (row % keys) as u64;
                let pair = |row| key(row) | key(row + 1) << 32;
                (0..rows).step_by(2).map(pair).collect()
            }
            false => numbers
                .clone()
                .map(|row| mix(mix(row + 77) % keys as u64))
                .collect(),
        };
        let texts: Vec<u8> = match way {
            Way::Texts => (0..rows)
                .flat_map(|row| format!("the text{row:>12}").into_bytes())
                .collect(),
            _ => vec![],
        };
        let last = match way {
            Way::Texts => {
                let word = |bytes: &[u8]| bytes.iter().rfold(0, |word, &b| word << 8 | b as u64);
                let entry = |(row, text): (u64, &[u8])| {
                    let head = (TEXT as u64) << 4 | 2 | word(&text[..4]) << 32;
                    [head, word(&text[4..6]) | (row * TEXT as u64) << 16]
                };
                (0..).zip(texts.chunks(TEXT)).flat_map(entry).collect()
            }
            _ => numbers.clone().map(mix).collect(),
        };
        Self {
            way,
            texts,
            key: if is_symbol {
                SqlType::SYMBOL
            } else {
                SqlType::LONG
            },
            columns: [
                numbers.clone().collect(),
                key,
                numbers.map(|row| row * 3).collect(),
                last,
            ],
            symbols: Box::new(SymbolsDesc {
                offsets: 8,
                values: 8,
                count: keys as i32 + 1,
                flags: FLAG_UNIQUE,
                ..SymbolsDesc::default()
            }),
        }
    }

    fn types(&self) -> [SqlType; 4] {
        let last = match self.way {
            Way::Texts => SqlType::VARCHAR,
            _ => SqlType::LONG,
        };
        [TIME, self.key, SqlType::LONG, last]
    }

    fn rows(&self) -> usize {
        self.columns[0].len()
    }

    fn dictionaries(&self) -> [u64; 4] {
        match self.key {
            SqlType::SYMBOL => [0, &raw const *self.symbols as u64, 0, 0],
            _ => [0; 4],
        }
    }

    /// Runs `body` with the columns and the first token of each batch of the morsel `index`,
    /// newest first when the keys are symbols, until it returns false.
    fn batches(
        &self,
        index: usize,
        descs: &mut Vec<ColumnDesc>,
        mut body: impl FnMut(&[ColumnDesc], usize, u64) -> bool,
    ) {
        let first = index * MORSEL_ROWS;
        let range = first..(first + MORSEL_ROWS).min(self.rows());
        let dictionaries = self.dictionaries();
        for first in range.clone().step_by(BATCH_ROWS) {
            let (start, step) = match self.key {
                SqlType::SYMBOL => (self.rows() - 1 - first, -1),
                _ => (first, 1),
            };
            descs.clear();
            for ((ty, column), symbols) in self
                .types()
                .into_iter()
                .zip(&self.columns)
                .zip(dictionaries)
            {
                let own = (column.as_ptr() as u64, column.len() as u64 * 8);
                let ((data, data_size), (aux, aux_size)) = match ty {
                    SqlType::VARCHAR => {
                        ((self.texts.as_ptr() as u64, self.texts.len() as u64), own)
                    }
                    _ => (own, (0, 0)),
                };
                descs.push(ColumnDesc {
                    layout: layout::of(ty),
                    ty: ty.code(),
                    data,
                    data_size,
                    aux,
                    aux_size,
                    identity_start: start as i32,
                    identity_step: step,
                    symbols,
                    ..ColumnDesc::default()
                });
            }
            let token = (index as u64) << 32 | (first - range.start) as u64;
            if !body(descs, BATCH_ROWS.min(range.end - first), token) {
                return;
            }
        }
    }
}

fn in_threads<T: Send>(drivers: &mut [T], body: impl Fn(&mut T) + Sync) {
    if let [driver] = drivers {
        body(driver);
    } else {
        std::thread::scope(|scope| {
            for driver in drivers {
                scope.spawn(|| body(driver));
            }
        });
    }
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

/// Runs a LATEST ON, and returns the end of each phase and the number of rows, or `None` when
/// it needs more memory than `limit`, unless that is 0.
fn latest(
    table: &Table,
    keys: usize,
    threads: usize,
    limit: usize,
) -> Option<([Duration; 4], usize)> {
    let start = Instant::now();
    let tracker = MemoryTracker::new();
    tracker.set_limit(limit);
    let accounts = Accounts::new(&MEM_TRACKING, &tracker, &TAGGED_USED, 0);
    let allocator = &accounts.allocator();
    let failed = AtomicBool::new(false);
    let ended = |result: KernelResult<()>| match result {
        Ok(()) => {}
        Err(error) if error.is_out_of_memory() => failed.store(true, Ordering::Relaxed),
        Err(error) => panic!("{}", error.message()),
    };
    let types = table.types();
    let mut kept = AcVec::with_capacity_in(types.len(), allocator.clone()).unwrap();
    kept.extend((0u32..).zip(types)).unwrap();
    let newness = match table.way {
        Way::Longs | Way::Texts => Newness::Time(0, TIME),
        _ => Newness::First,
    };
    let spec = LatestSpec::new(
        &[(1, table.key)],
        newness,
        Rank::Token,
        kept,
        false,
        Order::Rows,
        allocator,
    );
    let spec = Arc::try_new_in(spec.unwrap(), allocator.clone()).unwrap();
    let latest = match table.way {
        Way::Longs | Way::Texts => Latest::new(spec, threads, allocator).unwrap(),
        way => {
            let symbols = [keys as u32 + 1];
            let count = keys as u64 + (way == Way::AllSymbols) as u64;
            let keys = Keys {
                symbols: &symbols,
                count,
                listed: None,
            };
            Latest::of_symbols(spec, &keys, allocator).unwrap()
        }
    };
    let mut workers = drivers(threads, || LatestDriver::new(allocator));
    let (next, end) = (AtomicUsize::new(0), AtomicUsize::new(usize::MAX));
    in_threads(&mut workers, |Driver(driver, descs)| {
        each(&next, table.rows().div_ceil(MORSEL_ROWS), |index| {
            table.batches(index, descs, |columns, rows, first_token| {
                if index >= end.load(Ordering::Relaxed) || failed.load(Ordering::Relaxed) {
                    return false;
                }
                let input = Input {
                    columns,
                    rows,
                    first_token,
                    ids: None,
                };
                // SAFETY: the columns last.
                let pushed = unsafe { driver.push(&latest, &input) };
                if let Ok(Progress::DoneEarly) = pushed {
                    end.fetch_min(driver.end() as usize, Ordering::Relaxed);
                }
                ended(pushed.map(|_| ()));
                true
            });
        });
        driver.finish();
    });
    let pushed = start.elapsed();
    while !failed.load(Ordering::Relaxed) {
        let tasks = latest.next_round().unwrap_or_else(|error| {
            ended(Err(error));
            0
        });
        if tasks == 0 {
            break;
        }
        let next = AtomicUsize::new(0);
        in_threads(&mut workers, |Driver(driver, _)| {
            each(&next, tasks, |task| ended(latest.merge(driver, task)));
        });
    }
    if failed.load(Ordering::Relaxed) {
        return None;
    }
    let merged = start.elapsed();
    let dictionaries = table.dictionaries();
    let mut readers = drivers(threads, || {
        LatestReader::new(&dictionaries, allocator).unwrap()
    });
    let (next, found) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let parts = latest.parts().unwrap();
    in_threads(&mut readers, |Driver(reader, _)| {
        let mut batch = RowBatch::new(allocator);
        each(&next, parts, |part| {
            reader.begin(&latest, part).unwrap();
            while reader.next(&latest, BATCH_ROWS, &mut batch).unwrap() != Progress::NeedsInput {
                found.fetch_add(black_box(&batch).rows(), Ordering::Relaxed);
            }
            found.fetch_add(black_box(&batch).rows(), Ordering::Relaxed);
        });
    });
    let read = start.elapsed();
    drop((readers, workers, latest));
    Some(([pushed, merged, read, start.elapsed()], found.into_inner()))
}

/// Runs the GROUP BY.
fn group(table: &Table, threads: usize) -> ([Duration; 4], usize) {
    let start = Instant::now();
    let accounts = Accounts::new(&MEM_TRACKING, std::ptr::null(), &TAGGED_USED, 0);
    let allocator = &accounts.allocator();
    let args = [[(0, TIME)], [(2, SqlType::LONG)], [(3, SqlType::LONG)]];
    let calls = args.each_ref().map(|args| AggregateCall {
        function: Function::Last,
        args,
        result: args[0].1,
        params: &[],
        condition: None,
        position: 0,
    });
    let spec = GroupSpec::new(&[(1, table.key)], &calls, allocator).unwrap();
    let spec = Arc::try_new_in(spec, allocator.clone()).unwrap();
    let grouping = Grouping::new(Arc::clone(&spec), threads, 0, 0, allocator).unwrap();
    let mut workers = drivers(threads, || {
        GroupDriver::new(Arc::clone(&spec), allocator).unwrap()
    });
    let next = AtomicUsize::new(0);
    in_threads(&mut workers, |Driver(driver, descs)| {
        each(&next, table.rows().div_ceil(MORSEL_ROWS), |index| {
            table.batches(index, descs, |columns, rows, token| {
                let input = GroupInput {
                    columns,
                    rows,
                    tokens: Tokens::From(token),
                    lasting: &[],
                };
                // SAFETY: the columns last.
                let progress = unsafe { driver.push(&grouping, &input) }.unwrap();
                progress == Progress::NeedsInput
            });
        });
        grouping.finish(driver).unwrap();
    });
    let pushed = start.elapsed();
    loop {
        let tasks = grouping.next_round().unwrap();
        if tasks == 0 {
            break;
        }
        let next = AtomicUsize::new(0);
        in_threads(&mut workers, |Driver(driver, _)| {
            each(&next, tasks, |task| grouping.merge(driver, task).unwrap());
        });
    }
    let merged = start.elapsed();
    let mut readers = drivers(threads, || {
        GroupReader::new(Arc::clone(&spec), None, allocator).unwrap()
    });
    let (next, found) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let parts = grouping.parts().unwrap();
    in_threads(&mut readers, |Driver(reader, _)| {
        let mut batch = RowBatch::new(allocator);
        each(&next, parts, |part| {
            reader.begin(part);
            // SAFETY: there is no dictionary.
            while unsafe { reader.next(&grouping, &mut batch) }.unwrap() != Progress::NeedsInput {
                found.fetch_add(black_box(&batch).rows(), Ordering::Relaxed);
            }
            found.fetch_add(black_box(&batch).rows(), Ordering::Relaxed);
        });
    });
    let read = start.elapsed();
    drop((readers, workers, grouping));
    ([pushed, merged, read, start.elapsed()], found.into_inner())
}

/// The time that all threads of this process have run.
fn cpu_time() -> Duration {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: the call writes to `usage`, for which zeros are fine as well.
    let usage = unsafe {
        libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr());
        usage.assume_init()
    };
    let time = |time: libc::timeval| {
        Duration::from_secs(time.tv_sec as u64) + Duration::from_micros(time.tv_usec as u64)
    };
    time(usage.ru_utime) + time(usage.ru_stime)
}

fn median<T: Copy>(mut values: Vec<T>, by: impl Fn(&T) -> f64) -> T {
    values.sort_by(|a, b| by(a).total_cmp(&by(b)));
    values[values.len() / 2]
}

fn main() {
    let filter: Vec<_> = std::env::args()
        .skip(1)
        .filter(|arg| !arg.starts_with('-'))
        .collect();
    println!(
        "{:<24} {:>8} {:>8} {:>8} {:>8} {:>8} {:>8} {:>8} {:>8}",
        "keys", "threads", "rows", "merge", "read", "free", "all", "cpu", "ratio"
    );
    for (name, way, rows, keys) in [
        ("7 SYMBOL, few rows", Way::AllSymbols, 1_000, 7),
        ("7 LONG, few rows", Way::Longs, 1_000, 7),
        ("7 LONG, few rows, group", Way::Group, 1_000, 7),
        ("1k SYMBOL, early end", Way::Symbols, 1 << 24, 1_000),
        ("100k SYMBOL, early end", Way::Symbols, 1 << 24, 100_000),
        ("1k SYMBOL", Way::AllSymbols, 1 << 24, 1_000),
        ("100k SYMBOL", Way::AllSymbols, 1 << 24, 100_000),
        ("1k LONG", Way::Longs, 1 << 24, 1_000),
        ("1k LONG, group", Way::Group, 1 << 24, 1_000),
        ("100k LONG", Way::Longs, 1 << 24, 100_000),
        ("100k LONG, group", Way::Group, 1 << 24, 100_000),
        ("1m LONG", Way::Longs, 1 << 24, 1_000_000),
        ("1m LONG, text", Way::Texts, 1 << 24, 1_000_000),
        ("1m LONG, group", Way::Group, 1 << 24, 1_000_000),
        ("5m LONG", Way::Longs, 1 << 24, 5_000_000),
        ("5m LONG, group", Way::Group, 1 << 24, 5_000_000),
    ] {
        if !filter.is_empty() && !filter.iter().any(|part| name.contains(part)) {
            continue;
        }
        let table = Table::new(way, rows, keys);
        let (times, threads) = match rows <= BATCH_ROWS {
            true => (FEW_TIMES, &[1][..]),
            false => (1, &[1, 4, 8][..]),
        };
        let mut cases: Vec<_> = threads
            .iter()
            .map(|&threads| (name.to_string(), threads, 0))
            .collect();
        if way == Way::Texts {
            let is_enough = |megabytes: usize| latest(&table, keys, 1, megabytes << 20).is_some();
            let mut need = 1;
            while !is_enough(need) {
                need += need.div_ceil(16);
            }
            for times in [1.1, 2.0, 4.0, 8.0] {
                let limit = ((need << 20) as f64 * times) as usize;
                let name = format!("  {times} x {need} MB");
                cases.extend([1, 4, 8].map(|threads| (name.clone(), threads, limit)));
            }
        }
        // each round runs all cases, so that what else the machine does slows all of them
        let mut runs = vec![vec![]; cases.len()];
        for _ in 0..RUNS {
            for ((_, threads, limit), runs) in cases.iter().zip(&mut runs) {
                let start = cpu_time();
                let all = (0..times).try_fold([0.0; 4], |all, _| {
                    let (ends, found) = match way {
                        Way::Group => group(&table, *threads),
                        _ => latest(&table, keys, *threads, *limit)?,
                    };
                    assert!(found <= keys && found > keys / 2);
                    Some([0, 1, 2, 3].map(|at| all[at] + ends[at].as_nanos() as f64 / 1e6))
                });
                runs.extend(all.map(|ends| (ends, (cpu_time() - start).as_nanos() as f64 / 1e6)));
            }
        }
        for (at, (name, threads, limit)) in cases.iter().enumerate() {
            if runs[at].len() < RUNS {
                println!("{name:<24} {threads:>8} too little memory");
                continue;
            }
            let unlimited = &runs[at % 3];
            let ratios = runs[at]
                .iter()
                .zip(unlimited)
                .map(|(own, other)| own.1 / other.1);
            let ratio = median(ratios.collect(), |ratio| *ratio);
            let cpu = median(runs[at].iter().map(|run| run.1).collect(), |cpu| *cpu);
            let [push, merge, read, all] = median(runs[at].clone(), |run| run.0[3]).0;
            print!(
                "{name:<24} {threads:>8} {push:>8.3} {:>8.3} {:>8.3} {:>8.3} {all:>8.3} {cpu:>8.3}",
                merge - push,
                read - merge,
                all - read,
            );
            match limit {
                0 => println!(),
                _ => println!(" {ratio:>8.2}"),
            }
        }
    }
}
