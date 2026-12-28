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

//! The hash join, apart in build and probe, over the sizes of a table that differ in the
//! cache that holds it, a few or all rows found, one or eight rows per key, keys far from
//! each other, one of four integers or all of a range, one, four or eight values of the build
//! side in the output or a SEMI join, and one, four or eight threads. Then the
//! SEMI join of TPC-H q21, whose residual asks for a row of the key with another value: four
//! rows per key, of which the table keeps those with the extremes, and 90% found. And at
//! last the build of a side where three keys have most of the rows.
//!
//! The keys and the values are LONGs. Each number is the median of [`RUNS`] in nanoseconds
//! per input row: the time that passed, which more threads shorten. Arguments pick cases by
//! a part of their name.

#![feature(allocator_api)]

use questdbr::allocator::{Accounts, MemTracking, QdbAllocator};
use questdbr::kernel::expr::input::{layout, ColumnDesc};
use questdbr::kernel::expr::types::SqlType;
use questdbr::kernel::join::{
    Build, BuildDriver, Extension, JoinKind, JoinSpec, KeyColumn, PairColumn, ProbeDriver,
    SpecParts,
};
use questdbr::kernel::progress::Progress;
use questdbr::kernel::row_store::RowBatch;
use questdbr::kernel::BATCH_ROWS;
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const RUNS: usize = 5;
const PROBE_ROWS: usize = 1 << 22;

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

/// The rows of one side: a key and a value.
struct Rows {
    keys: Vec<i64>,
    values: Vec<i64>,
}

impl Rows {
    fn new(rows: usize, key: impl Fn(u64) -> i64) -> Self {
        Self {
            keys: (0..rows as u64).map(key).collect(),
            values: (0..rows as i64).collect(),
        }
    }

    /// The columns of the batch `index`, and its rows.
    fn batch(&self, index: usize) -> Option<([ColumnDesc; 2], usize)> {
        let first = index * BATCH_ROWS;
        let rows = self
            .keys
            .len()
            .checked_sub(first)
            .filter(|&rows| rows > 0)?;
        let rows = rows.min(BATCH_ROWS);
        let columns = [&self.keys, &self.values].map(|values| ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: values[first..].as_ptr() as u64,
            data_size: rows as u64 * 8,
            identity_step: 1,
            ..ColumnDesc::default()
        });
        Some((columns, rows))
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

/// Lets a thread take a driver, whose raw pointers lead into its own memory.
struct Driver<T>(T);

// SAFETY: one thread at a time uses a driver.
unsafe impl<T> Send for Driver<T> {}

type Spec = Arc<JoinSpec, QdbAllocator>;

fn build(spec: &Spec, rows: &Rows, threads: usize) -> (Build, Duration) {
    let allocator = allocator();
    let build = Build::new(Arc::clone(spec), rows.keys.len() as u64, 0, &allocator).unwrap();
    let new_driver = |_| Driver(BuildDriver::new(Arc::clone(spec), &allocator).unwrap());
    let mut drivers: Vec<_> = (0..threads).map(new_driver).collect();
    let next = AtomicUsize::new(0);
    let collected = in_threads(&mut drivers, |driver| {
        while let Some((columns, rows)) = rows.batch(next.fetch_add(1, Ordering::Relaxed)) {
            // SAFETY: the rows last.
            unsafe { driver.0.push(build.partitioning(), &columns, rows, &[1, 1]) }.unwrap();
        }
        build.finish(&mut driver.0).unwrap();
    });
    let start = Instant::now();
    loop {
        // SAFETY: the columns have no dictionaries.
        let tasks = unsafe { build.next_round(&[0, 0], threads) }.unwrap();
        if tasks == 0 {
            break;
        }
        let next = AtomicUsize::new(0);
        in_threads(&mut drivers, |driver| loop {
            let task = next.fetch_add(1, Ordering::Relaxed);
            if task >= tasks {
                break;
            }
            build.merge(&mut driver.0, task).unwrap();
        });
    }
    (build, collected + start.elapsed())
}

fn probe(spec: &Spec, build: &Build, rows: &Rows, threads: usize) -> Duration {
    let allocator = allocator();
    let new_driver = |_| Driver(ProbeDriver::new(Arc::clone(spec), &allocator).unwrap());
    let mut drivers: Vec<_> = (0..threads).map(new_driver).collect();
    let next = AtomicUsize::new(0);
    in_threads(&mut drivers, |driver| {
        let driver = &mut driver.0;
        let mut batch = RowBatch::new(&allocator);
        let mut passing = vec![0; BATCH_ROWS];
        while let Some((columns, rows)) = rows.batch(next.fetch_add(1, Ordering::Relaxed)) {
            // SAFETY: the rows last, in all calls.
            unsafe { driver.begin(build, &columns, rows) }.unwrap();
            loop {
                match unsafe { driver.next(build, None, usize::MAX, &mut batch) }.unwrap() {
                    Progress::NeedsInput => break,
                    Progress::Evaluate => {
                        let count = differing(driver.pairs(), &mut passing);
                        unsafe { driver.resolve(build, &passing[..count], &[]) }.unwrap();
                    }
                    _ => {}
                }
            }
            black_box(batch.columns());
        }
    })
}

/// Writes the pairs whose two LONGs differ to `passing`, and returns their number: the
/// residual, as a kernel of the expression engine tests it.
fn differing(pairs: &RowBatch, passing: &mut [u32]) -> usize {
    let [probe, build] = pairs.columns() else {
        panic!("a pair has two values");
    };
    assert!(build.index == 0 && build.identity_step == 1);
    let mut count = 0;
    for pair in 0..pairs.rows() {
        // SAFETY: the columns have a value for each pair.
        let (probe, build) = unsafe {
            let row = match probe.index as *const u32 {
                index if index.is_null() => pair,
                index => *index.add(pair) as usize,
            };
            (
                *(probe.data as *const i64).add(row),
                *(build.data as *const i64).add(pair),
            )
        };
        passing[count] = pair as u32;
        count += (probe != build) as usize;
    }
    count
}

fn median(mut run: impl FnMut() -> Duration) -> Duration {
    let mut times: Vec<_> = (0..RUNS).map(|_| run()).collect();
    times.sort();
    times[RUNS / 2]
}

fn nanos(time: Duration, rows: usize) -> f64 {
    time.as_nanos() as f64 / rows as f64
}

/// The key of all joins.
fn key() -> KeyColumn {
    KeyColumn {
        ty: SqlType::LONG,
        build: 0,
        probe: 0,
        is_null_equal: true,
    }
}

/// The join that returns `values` values of the build side, or the SEMI join for none.
fn spec(values: u32) -> Spec {
    let allocator = allocator();
    let spec = SpecParts {
        kind: if values > 0 {
            JoinKind::INNER
        } else {
            JoinKind::Semi
        },
        keys: &[key()],
        stored: &vec![(1, SqlType::LONG); values as usize],
        output: &(0..values).collect::<Vec<_>>(),
        residual: None,
        extension: Extension::ByKeys,
        is_marked: false,
        is_counting: false,
        extremes: None,
        deferred: None,
    };
    let spec = JoinSpec::new(spec, &allocator).unwrap();
    Arc::new_in(spec, allocator)
}

/// The SEMI join that wants a row of the key with another value.
fn differing_spec(has_extremes: bool) -> Spec {
    let allocator = allocator();
    let spec = SpecParts {
        kind: JoinKind::Semi,
        keys: &[key()],
        stored: &[(1, SqlType::LONG)],
        output: &[],
        residual: Some(&[PairColumn::Probe(1), PairColumn::Build(0)]),
        extension: Extension::ByKeys,
        is_marked: false,
        is_counting: false,
        extremes: has_extremes.then_some(0),
        deferred: None,
    };
    let spec = JoinSpec::new(spec, &allocator).unwrap();
    Arc::new_in(spec, allocator)
}

/// Builds a table some times and returns the last one with the time per row.
fn build_time(spec: &Spec, rows: &Rows, threads: usize) -> (Build, f64) {
    let mut table = None;
    // a small table takes less than a clock can tell
    let repeats = (100_000 / rows.keys.len()).max(1);
    let time = median(|| {
        let mut time = Duration::ZERO;
        for _ in 0..repeats {
            table = None;
            let (build, own) = build(spec, rows, threads);
            table = Some(build);
            time += own;
        }
        time
    });
    (table.unwrap(), nanos(time, rows.keys.len() * repeats))
}

fn probe_time(spec: &Spec, table: &Build, rows: &Rows, threads: usize) -> f64 {
    nanos(
        median(|| probe(spec, table, rows, threads)),
        rows.keys.len(),
    )
}

fn main() {
    let filter: Vec<_> = std::env::args()
        .skip(1)
        .filter(|arg| !arg.starts_with('-'))
        .collect();
    println!(
        "{:<30} {:>7} {:>9} {:>9} {:>9}",
        "case", "threads", "build", "5% found", "all found"
    );
    // the keys lie `spread` integers apart, or anywhere for 0
    for (name, rows, per_key, values, spread) in [
        ("1,000 rows", 1_000, 1, 1, 0),
        ("100,000 rows", 100_000, 1, 1, 0),
        ("100,000 rows, 1 key of 4", 100_000, 1, 1, 4),
        ("100,000 rows, a range", 100_000, 1, 1, 1),
        ("100,000 rows, 8 per key", 100_000, 8, 1, 0),
        ("4m rows", 4_000_000, 1, 1, 0),
        ("4m rows, 1 key of 4", 4_000_000, 1, 1, 4),
        ("4m rows, a range", 4_000_000, 1, 1, 1),
        ("4m rows, 8 per key", 4_000_000, 8, 1, 0),
        ("4m rows, 8 per key of a range", 4_000_000, 8, 1, 1),
        ("4m rows, 4 values", 4_000_000, 1, 4, 0),
        ("4m rows, 4 values, a range", 4_000_000, 1, 4, 1),
        ("4m rows, 8 values", 4_000_000, 1, 8, 0),
        ("7m rows", 7_000_000, 1, 1, 0),
        ("SEMI, 100,000 rows", 100_000, 1, 0, 0),
        ("SEMI, 100,000 rows, a range", 100_000, 1, 0, 1),
        ("SEMI, 4m rows", 4_000_000, 1, 0, 0),
        ("SEMI, 4m rows, 1 key of 4", 4_000_000, 1, 0, 4),
        ("SEMI, 4m rows, a range", 4_000_000, 1, 0, 1),
    ] {
        if !filter.is_empty() && !filter.iter().any(|part| name.contains(part)) {
            continue;
        }
        let spec = spec(values);
        let keys = rows / per_key;
        let key = |n: u64| match spread {
            0 => mix(n) as i64,
            // a key that no row has lies between two others, or behind them
            _ if n >= keys && spread > 1 => ((n - keys) * spread + 1) as i64,
            _ => (n * spread) as i64,
        };
        // each key as often, in no order
        let step = (rows * 5 / 8..).find(|&step| gcd(step, rows) == 1).unwrap();
        let build_rows = Rows::new(rows as usize, |row| key(row * step % rows % keys));
        let probe_rows = |percent: u64| {
            // eight rows of output for each that is found
            let rows = PROBE_ROWS / per_key as usize;
            Rows::new(rows, |row| {
                let is_found = mix(row ^ 0x5555) % 100 < percent;
                key(mix(row + 77) % keys + if is_found { 0 } else { keys })
            })
        };
        let (few, all) = (probe_rows(5), probe_rows(100));
        for threads in [1, 4, 8] {
            if rows < 10_000 && threads > 1 {
                continue;
            }
            let (table, build) = build_time(&spec, &build_rows, threads);
            let few = probe_time(&spec, &table, &few, threads);
            let all = probe_time(&spec, &table, &all, threads);
            println!("{name:<30} {threads:>7} {build:>9.2} {few:>9.2} {all:>9.2}");
        }
    }
    semi_join(&filter);
    skewed(&filter);
}

/// The build where three keys have six rows of ten.
fn skewed(filter: &[String]) {
    let name = "4m rows, 3 heavy keys";
    if !filter.is_empty() && !filter.iter().any(|part| name.contains(part)) {
        return;
    }
    println!("\n{:<28} {:>7} {:>9}", "case", "threads", "build");
    let rows = Rows::new(4_000_000, |row| match mix(row) % 10 {
        0..6 => mix(row % 3) as i64,
        _ => mix(row) as i64,
    });
    for threads in [1, 4, 8] {
        let (_, build) = build_time(&spec(1), &rows, threads);
        println!("{name:<28} {threads:>7} {build:>9.2}");
    }
}

/// The SEMI join of q21.
fn semi_join(filter: &[String]) {
    println!();
    println!(
        "{:<28} {:>7} {:>9} {:>9}",
        "case", "threads", "build", "90% found"
    );
    for (name, rows, is_compact) in [
        ("<>, 4,000 rows", 4_000, false),
        ("<>, 4m rows", 4_000_000, false),
        ("<>, 4m rows, compact keys", 4_000_000, true),
    ] {
        if !filter.is_empty() && !filter.iter().any(|part| name.contains(part)) {
            continue;
        }
        let keys = rows as u64 / 4;
        let key = |n: u64| if is_compact { n as i64 } else { mix(n) as i64 };
        let value = |row: u64| (mix(row ^ 0xABCD) % 100_000) as i64;
        let step = (rows as u64 * 5 / 8..)
            .find(|&step| gcd(step, rows as u64) == 1)
            .unwrap();
        let mut build_rows = Rows::new(rows, |row| key(row * step % rows as u64 % keys));
        let mut probe_rows = Rows::new(PROBE_ROWS, |row| {
            let is_found = mix(row ^ 0x5555) % 100 < 90;
            key(mix(row + 77) % keys + if is_found { 0 } else { keys })
        });
        for row in 0..rows as u64 {
            build_rows.values[row as usize] = value(row * step % rows as u64);
        }
        for row in 0..PROBE_ROWS as u64 {
            // that of one of the rows of its key
            let of_key = mix(row + 77) % keys + keys * (mix(row + 5) % 4);
            probe_rows.values[row as usize] = value(of_key);
        }
        for threads in [1, 4, 8] {
            if rows < 10_000 && threads > 1 {
                continue;
            }
            for has_extremes in [true, false] {
                let spec = differing_spec(has_extremes);
                let (table, build) = build_time(&spec, &build_rows, threads);
                let probe = probe_time(&spec, &table, &probe_rows, threads);
                let kept = if has_extremes { "extremes" } else { "all" };
                println!("{name:<28} {threads:>7} {build:>9.2} {probe:>9.2}  {kept}");
            }
        }
    }
}

fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}
