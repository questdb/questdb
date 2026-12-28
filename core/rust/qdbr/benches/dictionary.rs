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

//! The dictionary of a computed SYMBOL: threads that share one give 8M texts their
//! keys, in batches as the expression engine has them, for a growing number of
//! distinct texts. Prints the median time of each case.
//!
//! `cargo bench --bench dictionary [-- <rounds>]`

use questdbr::allocator::{Accounts, MemTracking, QdbAllocator};
use questdbr::kernel::dictionary::{Dictionary, Interner, GROUP};
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Barrier;
use std::time::{Duration, Instant};

const ROWS: usize = 8_000_000;
const BATCH: usize = 2_048;
/// The batches a thread takes at a time.
const MORSEL: usize = 32 * BATCH;

static MEM_TRACKING: MemTracking = MemTracking::new();
static TAGGED_USED: AtomicUsize = AtomicUsize::new(0);
static ACCOUNTS: Accounts = Accounts::new(&MEM_TRACKING, std::ptr::null(), &TAGGED_USED, 0);

fn allocator() -> QdbAllocator {
    ACCOUNTS.allocator()
}

/// A column of texts: the UTF-16 units of all rows, and where each starts.
struct Texts {
    units: Vec<[u8; 2]>,
    offsets: Vec<usize>,
}

impl Texts {
    /// `ROWS` texts, of which `distinct` differ, in an order that no cache likes.
    fn new(distinct: usize) -> Self {
        let mut texts = Self {
            units: Vec::new(),
            offsets: vec![0],
        };
        for row in 0..ROWS as u64 {
            // a bijection of the rows, so that 8M distinct texts come up once each
            let number = (row * 5_000_011 % ROWS as u64) % distinct as u64;
            texts
                .units
                .extend(format!("sym_{number}").encode_utf16().map(u16::to_le_bytes));
            texts.offsets.push(texts.units.len());
        }
        texts
    }

    #[inline(always)]
    fn at(&self, row: usize) -> &[[u8; 2]] {
        &self.units[self.offsets[row]..self.offsets[row + 1]]
    }
}

/// Runs `work` in `threads` threads over ranges of rows until all rows are done, and
/// returns the time from the common start to the end of the last thread.
fn run<S>(
    threads: usize,
    state: impl Fn() -> S + Sync,
    work: impl Fn(&mut S, usize, usize) + Sync,
) -> Duration {
    let next = AtomicUsize::new(0);
    let barrier = Barrier::new(threads + 1);
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                let mut state = state();
                barrier.wait();
                loop {
                    let from = next.fetch_add(MORSEL, Ordering::Relaxed);
                    if from >= ROWS {
                        break;
                    }
                    for lo in (from..(from + MORSEL).min(ROWS)).step_by(BATCH) {
                        work(&mut state, lo, (lo + BATCH).min(ROWS));
                    }
                }
                barrier.wait();
            });
        }
        barrier.wait();
        let start = Instant::now();
        barrier.wait();
        start.elapsed()
    })
}

fn shared(texts: &Texts, threads: usize) -> Duration {
    let dictionary = Dictionary::new(&allocator()).unwrap();
    run(
        threads,
        || Interner::new(dictionary.clone()),
        |interner, lo, hi| {
            let mut keys = [0; BATCH];
            for (at, keys) in keys[..hi - lo].chunks_mut(GROUP).enumerate() {
                let mut group = [None; GROUP];
                for (row, text) in group[..keys.len()].iter_mut().enumerate() {
                    *text = Some(texts.at(lo + at * GROUP + row).as_flattened());
                }
                interner.intern_all(&group[..keys.len()], keys).unwrap();
            }
            black_box(&keys);
        },
    )
}

fn median(rounds: usize, mut f: impl FnMut() -> Duration) -> f64 {
    let mut times: Vec<_> = (0..rounds).map(|_| f()).collect();
    times.sort();
    times[rounds / 2].as_secs_f64() * 1e3
}

fn main() {
    let rounds = std::env::args()
        .filter_map(|arg| arg.parse().ok())
        .next()
        .unwrap_or(5);
    println!("{:>10} {:>8} {:>12}", "distinct", "threads", "ms");
    for distinct in [100, 100_000, ROWS] {
        let texts = Texts::new(distinct);
        for threads in [1, 8] {
            let time = median(rounds, || shared(&texts, threads));
            println!("{distinct:>10} {threads:>8} {time:>12.1}");
        }
    }
}
