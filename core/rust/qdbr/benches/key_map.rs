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

//! The map that numbers keys, over the kinds of a key and the number of distinct keys: a
//! map that grows from nothing, one that knows all keys, and a search of which it knows
//! none. A row takes from reading its columns to the number.
//!
//! Each number is the median of [`RUNS`] in nanoseconds per row, with a map for each of
//! the threads. Arguments pick cases by a part of their name.

use questdbr::allocator::{Accounts, MemTracking, QdbAllocator};
use questdbr::kernel::expr::input::{layout, ColumnDesc};
use questdbr::kernel::expr::types::SqlType;
use questdbr::kernel::key_columns::{KeyPart, KeyReader, KeyShape, SymbolKeys};
use questdbr::kernel::key_map::KeyMap;
use questdbr::kernel::simd::Tier;
use questdbr::kernel::BATCH_ROWS;
use std::hint::black_box;
use std::sync::atomic::AtomicUsize;
use std::time::Instant;

const RUNS: usize = 5;
const ROWS: usize = 1 << 22;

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

/// How the keys look, which the number of each tells.
#[derive(Copy, Clone)]
enum Kind {
    /// Integers side by side.
    Compact,
    Int,
    Long,
    /// Timestamps an hour apart, each with the rows after the other.
    Hours,
    /// Two LONG columns.
    Pair,
    /// Texts of about this size.
    Text(usize),
}

/// The columns of a key, and the memory they point at.
struct Keys {
    columns: Vec<Vec<u64>>,
    _texts: Vec<String>,
    ty: SqlType,
}

impl Keys {
    /// `rows` rows with the keys that `number` picks.
    fn new(kind: Kind, rows: usize, number: impl Fn(u64) -> u64) -> Self {
        let numbers = || (0..rows as u64).map(&number);
        let (ty, columns) = match kind {
            Kind::Compact => (SqlType::LONG, vec![numbers().collect()]),
            Kind::Long => (SqlType::LONG, vec![numbers().map(mix).collect()]),
            Kind::Hours => {
                let hour = |number: u64| number * 3_600_000_000;
                (SqlType::LONG, vec![numbers().map(hour).collect()])
            }
            Kind::Int => {
                // a bijection on 32 bits
                let int = |number: u64| (number as u32).wrapping_mul(0x9E37_79B1) as u64;
                let numbers: Vec<u64> = numbers().map(int).collect();
                let pairs = numbers.chunks(2).map(|pair| pair[0] | pair[1] << 32);
                (SqlType::INT, vec![pairs.collect()])
            }
            Kind::Pair => {
                let low = numbers().map(|number| mix(number % 1_000)).collect();
                (SqlType::LONG, vec![low, numbers().map(mix).collect()])
            }
            Kind::Text(size) => {
                let count = numbers().max().map_or(0, |last| last as usize + 1);
                let text = |number: usize| format!("{:0>size$}", mix(number as u64) % 100_000_000);
                let texts: Vec<String> = (0..count).map(text).collect();
                let entry = |number: u64| {
                    let text = &texts[number as usize];
                    [(text.len() as u64) << 4 | 2, text.as_ptr() as u64]
                };
                let entries = numbers().flat_map(entry).collect();
                return Self {
                    columns: vec![entries],
                    _texts: texts,
                    ty: SqlType::VARCHAR,
                };
            }
        };
        Self {
            columns,
            _texts: vec![],
            ty,
        }
    }

    fn batch(&self, first: usize, descs: &mut Vec<ColumnDesc>) {
        descs.clear();
        for column in &self.columns {
            let is_text = self.ty == SqlType::VARCHAR;
            let start = column.as_ptr() as u64;
            let size = column.len() as u64 * 8;
            descs.push(ColumnDesc {
                layout: if is_text {
                    layout::VARCHAR_SLICE
                } else {
                    layout::FIXED
                },
                ty: self.ty.code(),
                data: if is_text { 0 } else { start },
                data_size: if is_text { 0 } else { size },
                aux: if is_text { start } else { 0 },
                aux_size: if is_text { size } else { 0 },
                identity_start: first as i32,
                identity_step: 1,
                ..ColumnDesc::default()
            });
        }
    }
}

struct Driver {
    shape: KeyShape,
    reader: KeyReader,
    map: KeyMap,
    descs: Vec<ColumnDesc>,
    numbers: Vec<u32>,
}

impl Driver {
    fn new(keys: &Keys) -> Self {
        let allocator = allocator();
        let part = KeyPart {
            ty: keys.ty,
            is_null_equal: true,
        };
        let shape = KeyShape::new(&vec![part; keys.columns.len()], &allocator).unwrap();
        Self {
            reader: KeyReader::new(&shape, &allocator).unwrap(),
            map: KeyMap::new(&shape, Tier::detect(), &allocator).unwrap(),
            shape,
            descs: vec![],
            numbers: vec![0; BATCH_ROWS],
        }
    }

    /// Numbers the keys of all rows, or finds them.
    fn run(&mut self, keys: &Keys, rows: usize, is_adding: bool) {
        let own: Vec<u32> = (0..keys.columns.len() as u32).collect();
        for first in (0..rows).step_by(BATCH_ROWS) {
            let rows = BATCH_ROWS.min(rows - first);
            keys.batch(first, &mut self.descs);
            let numbers = &mut self.numbers[..rows];
            // SAFETY: the columns last.
            unsafe {
                let symbols = SymbolKeys::Own;
                self.reader
                    .read(
                        &self.shape,
                        &self.descs,
                        &own,
                        rows,
                        symbols,
                        Tier::detect(),
                    )
                    .unwrap();
                if is_adding {
                    self.map.number(&mut self.reader, numbers).unwrap();
                } else {
                    self.map.find(&mut self.reader, numbers).unwrap();
                }
            }
            black_box(&self.numbers);
        }
    }
}

/// The median time per row of [`RUNS`] runs of `body` in each of `threads` threads, which
/// `prepare` a driver first.
fn measure(
    threads: usize,
    rows: usize,
    prepare: impl Fn() -> Driver + Sync,
    body: impl Fn(&mut Driver) + Sync,
) -> f64 {
    let run = || {
        let barrier = std::sync::Barrier::new(threads);
        let time = || {
            let mut driver = prepare();
            barrier.wait();
            let start = Instant::now();
            body(&mut driver);
            start.elapsed()
        };
        std::thread::scope(|scope| {
            let threads: Vec<_> = (0..threads).map(|_| scope.spawn(time)).collect();
            threads
                .into_iter()
                .map(|t| t.join().unwrap())
                .max()
                .unwrap()
        })
    };
    let mut times: Vec<_> = (0..RUNS).map(|_| run()).collect();
    times.sort();
    times[RUNS / 2].as_nanos() as f64 / rows as f64
}

fn main() {
    let filter: Vec<_> = std::env::args()
        .skip(1)
        .filter(|arg| !arg.starts_with('-'))
        .collect();
    println!(
        "{:<16} {:>9} {:>7} {:>9} {:>9} {:>9}",
        "keys", "distinct", "threads", "growing", "known", "missing"
    );
    for (name, kind) in [
        ("compact LONG", Kind::Compact),
        ("INT", Kind::Int),
        ("LONG", Kind::Long),
        ("hours", Kind::Hours),
        ("LONG, LONG", Kind::Pair),
        ("VARCHAR of 8", Kind::Text(8)),
        ("VARCHAR of 40", Kind::Text(40)),
    ] {
        if !filter.is_empty() && !filter.iter().any(|part| name.contains(part)) {
            continue;
        }
        for distinct in [10u64, 1_000, 10_000, 100_000, 1_000_000] {
            let rows = if distinct > 100_000 { ROWS } else { ROWS / 4 };
            // hours come in order, as they do from a table
            let number = |row: u64| match kind {
                Kind::Hours => row * distinct / rows as u64,
                _ => mix(row + 77) % distinct,
            };
            let keys = Keys::new(kind, rows, number);
            let others = Keys::new(kind, rows, |row| number(row) + distinct);
            for threads in [1, 8] {
                if threads > 1 && distinct < 100_000 {
                    continue;
                }
                let known = || {
                    let mut driver = Driver::new(&keys);
                    driver.run(&keys, rows, true);
                    driver
                };
                let growing = measure(
                    threads,
                    rows,
                    || Driver::new(&keys),
                    |driver| driver.run(&keys, rows, true),
                );
                let again = measure(threads, rows, known, |driver| driver.run(&keys, rows, true));
                let missing = measure(threads, rows, known, |driver| {
                    driver.run(&others, rows, false)
                });
                println!(
                    "{name:<16} {distinct:>9} {threads:>7} {growing:>9.2} {again:>9.2} {missing:>9.2}"
                );
            }
        }
    }
}
