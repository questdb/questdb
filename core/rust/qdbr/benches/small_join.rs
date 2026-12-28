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

//! What a join of few rows costs, by step: instructions, and calls of the allocator with their
//! bytes, with objects of its own and with those of the execution before. `sample <seconds>` runs
//! whole executions with kept objects, for a profiler.
#![feature(allocator_api)]

use questdbr::allocator::{Accounts, CountedCall, MemTracking, QdbAllocator};
use questdbr::kernel::expr::input::{layout, ColumnDesc};
use questdbr::kernel::expr::types::SqlType;
use questdbr::kernel::join::{
    Build, BuildDriver, Extension, JoinKind, JoinSpec, KeyColumn, ProbeDriver, SpecParts,
};
use questdbr::kernel::lists::{Excess, Renew};
use questdbr::kernel::progress::Progress;
use questdbr::kernel::row_store::RowBatch;
use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::mem::ManuallyDrop;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

struct Counting;
static CALLS: AtomicUsize = AtomicUsize::new(0);
static BYTES: AtomicUsize = AtomicUsize::new(0);
static SIZES: [AtomicUsize; 64] = [const { AtomicUsize::new(0) }; 64];
static IS_COUNTING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn count(bytes: usize) {
    if IS_COUNTING.load(Ordering::Relaxed) {
        let at = CALLS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(bytes, Ordering::Relaxed);
        SIZES[at % 64].store(bytes, Ordering::Relaxed);
    }
}

#[cfg(target_os = "macos")]
fn instructions() -> u64 {
    let mut usage = std::mem::MaybeUninit::<libc::rusage_info_v4>::zeroed();
    // SAFETY: the call fills a `rusage_info_v4`, of which zeros are a value too.
    unsafe {
        libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V4,
            usage.as_mut_ptr().cast(),
        );
        usage.assume_init().ri_instructions
    }
}

#[cfg(not(target_os = "macos"))]
fn instructions() -> u64 {
    0
}
// SAFETY: forwards to the allocator of the system.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}
#[global_allocator]
static GLOBAL: Counting = Counting;

static MEM_TRACKING: MemTracking = MemTracking::new();
static TAGGED_USED: AtomicUsize = AtomicUsize::new(0);
static ACCOUNTS: Accounts = Accounts::new(&MEM_TRACKING, std::ptr::null(), &TAGGED_USED, 0);

fn columns(keys: &[i64], values: &[i64]) -> [ColumnDesc; 2] {
    [keys, values].map(|values| ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::LONG.code(),
        data: values.as_ptr() as u64,
        data_size: values.len() as u64 * 8,
        identity_step: 1,
        ..ColumnDesc::default()
    })
}

const STEPS: [&str; 7] = [
    "objects", "push", "finish", "rounds", "begin", "next", "renew",
];

/// An object of a caller in another language, whose life begins and ends in calls of their own.
struct Object<T>(ManuallyDrop<Box<T, QdbAllocator>>);

fn call<T>(run: impl FnOnce() -> T) -> T {
    let _counted = CountedCall::begin();
    run()
}

impl<T> Object<T> {
    fn new(allocator: &QdbAllocator, make: impl FnOnce() -> T) -> Self {
        call(|| Self(ManuallyDrop::new(Box::new_in(make(), allocator.clone()))))
    }
}

impl<T> Drop for Object<T> {
    fn drop(&mut self) {
        // SAFETY: dropped once.
        call(|| unsafe { ManuallyDrop::drop(&mut self.0) })
    }
}

struct Join {
    build: Object<Build>,
    driver: Object<BuildDriver>,
    probe: Object<ProbeDriver>,
    batch: Object<RowBatch>,
}

impl Join {
    fn new(spec: &Arc<JoinSpec, QdbAllocator>, rows: usize, allocator: &QdbAllocator) -> Self {
        let spec = || Arc::clone(spec);
        Self {
            build: Object::new(allocator, || {
                Build::new(spec(), rows as u64, 0, allocator).unwrap()
            }),
            driver: Object::new(allocator, || BuildDriver::new(spec(), allocator).unwrap()),
            probe: Object::new(allocator, || ProbeDriver::new(spec(), allocator).unwrap()),
            batch: Object::new(allocator, || RowBatch::new(allocator)),
        }
    }

    fn renew(&mut self, rows: usize) {
        let excess = || Excess::new(0);
        call(|| self.build.0.renew(rows as u64, &mut excess())).unwrap();
        call(|| self.driver.0.renew(&mut self.build.0, &mut excess()));
        call(|| self.probe.0.renew(&mut excess()));
        call(|| self.batch.0.renew(&mut excess()));
    }

    /// Runs the steps before the one with the index `end`.
    fn run(&mut self, columns: &[ColumnDesc; 2], rows: usize, end: usize) -> usize {
        let Self {
            build,
            driver,
            probe,
            batch,
        } = self;
        let (build, driver, probe) = (&build.0, &mut driver.0, &mut probe.0);
        if end > 1 {
            let by = build.partitioning();
            call(|| unsafe { driver.push(by, columns, rows, &[1, 1]) }).unwrap();
        }
        if end > 2 {
            call(|| build.finish(driver)).unwrap();
        }
        if end > 3 {
            assert_eq!(call(|| unsafe { build.next_round(&[0, 0], 1) }).unwrap(), 0);
        }
        if end > 4 {
            call(|| unsafe { probe.begin(build, columns, rows) }).unwrap();
        }
        let mut found = 0;
        if end <= 5 {
            return found;
        }
        let batch = &mut batch.0;
        loop {
            let progress = call(|| unsafe { probe.next(build, None, usize::MAX, batch) }).unwrap();
            found += batch.rows();
            if progress == Progress::NeedsInput {
                break;
            }
        }
        found
    }
}

fn main() {
    println!(
        "bytes: build {} build driver {} probe {} batch {}",
        size_of::<Build>(),
        size_of::<BuildDriver>(),
        size_of::<ProbeDriver>(),
        size_of::<RowBatch>()
    );
    let kinds = [
        ("inner", JoinKind::INNER, 1usize, false),
        ("count", JoinKind::INNER, 0, true),
        ("semi", JoinKind::Semi, 0, false),
    ];
    let seconds = std::env::args().skip_while(|own| own != "sample").nth(1);
    println!("instructions up to each step (calls of the allocator, bytes)");
    print!("{:<17}", "");
    for step in STEPS {
        print!("{step:>18}");
    }
    println!();
    let allocator = ACCOUNTS.allocator();
    for rows in [1usize, 100, 1000] {
        let keys: Vec<i64> = (0..rows as i64).map(|n| n * 3 + 5).collect();
        let columns = columns(&keys, &keys);
        for (name, kind, values, is_counting) in kinds {
            let parts = SpecParts {
                kind,
                keys: &[KeyColumn {
                    ty: SqlType::LONG,
                    build: 0,
                    probe: 0,
                    is_null_equal: true,
                }],
                stored: &vec![(1, SqlType::LONG); values],
                output: &(0..values as u32).collect::<Vec<_>>(),
                deferred: None,
                residual: None,
                extension: Extension::ByKeys,
                is_marked: false,
                is_counting,
                extremes: None,
            };
            let spec = JoinSpec::new(parts, &allocator).unwrap();
            let spec = Arc::new_in(spec, allocator.clone());
            let new = || Join::new(&spec, rows, &allocator);
            let mut kept = new();
            for _ in 0..3 {
                kept.run(&columns, rows, STEPS.len());
                kept.renew(rows);
            }
            if let Some(seconds) = &seconds {
                let end = Instant::now() + std::time::Duration::from_secs(seconds.parse().unwrap());
                while Instant::now() < end {
                    for _ in 0..1000 {
                        black_box(kept.run(&columns, rows, STEPS.len()));
                        kept.renew(rows);
                    }
                }
                return;
            }
            measure(&format!("{name} {rows} new"), rows, 1..STEPS.len(), |end| {
                new().run(&columns, rows, end)
            });
            let steps = STEPS.len()..STEPS.len() + 1;
            measure(&format!("{name} {rows} kept"), rows, steps, |end| {
                let found = kept.run(&columns, rows, end);
                kept.renew(rows);
                found
            });
        }
    }
}

fn measure(name: &str, rows: usize, ends: Range<usize>, mut run: impl FnMut(usize) -> usize) {
    print!("{name:<17}{:>width$}", "", width = 18 * (ends.start - 1));
    for end in ends {
        let times = 20_000 / rows.min(100);
        let mut least = f64::MAX;
        for _ in 0..10 {
            let start = instructions();
            for _ in 0..times {
                black_box(run(end));
            }
            least = least.min((instructions() - start) as f64 / times as f64);
        }
        CALLS.store(0, Ordering::Relaxed);
        BYTES.store(0, Ordering::Relaxed);
        IS_COUNTING.store(true, Ordering::Relaxed);
        run(end);
        IS_COUNTING.store(false, Ordering::Relaxed);
        let (calls, bytes) = (CALLS.load(Ordering::Relaxed), BYTES.load(Ordering::Relaxed));
        print!("{:>18}", format!("{least:.0} ({calls} {bytes})"));
        if rows == 1 && end >= STEPS.len() - 1 {
            print!("  sizes");
            SIZES[..calls.min(64)]
                .iter()
                .for_each(|size| print!(" {}", size.load(Ordering::Relaxed)));
        }
    }
    println!();
}
