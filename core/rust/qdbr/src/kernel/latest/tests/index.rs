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

//! Reads of a bitmap index against the lists of rows that it was made of.

use super::*;
use crate::kernel::bitmap_index::files::Files;
use std::sync::atomic::AtomicU64;

fn unfound(count: usize) -> Vec<AtomicU32> {
    (0..count)
        .map(|_| AtomicU32::new(i32::MAX as u32))
        .collect()
}

/// `count` lists of rows from `column_top` on.
fn lists(count: usize, rows: u64, column_top: u64, rng: &mut StdRng) -> Vec<Vec<u64>> {
    let mut lists = vec![vec![]; count];
    for row in column_top..rows {
        // some keys have most rows, and some none
        lists[rng.random_range(0..count) * rng.random_range(0..count) / count].push(row);
    }
    lists
}

#[test]
fn an_index_gives_the_newest_rows() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for _ in 0..200 {
        let count = rng.random_range(1..300);
        let rows = rng.random_range(1..3_000);
        let column_top = if rng.random() {
            0
        } else {
            rng.random_range(0..=rows)
        };
        let lists = lists(count, rows, column_top, rng);
        let files = Files::new(&lists, 1 << rng.random_range(0..6), rng);
        // also symbols that the partition does not know yet
        let mut keys: Vec<_> = (0..count as i32 + 5).collect();
        keys.retain(|_| rng.random_range(0..5) > 0);
        let found = unfound(keys.len());
        let mut newest = vec![None; keys.len()];
        // frames of the partition, newest first
        let mut end = rows;
        for frame in 0.. {
            let start = if rng.random_range(0..3) > 0 {
                rng.random_range(0..end)
            } else {
                0
            };
            let mut expected = vec![];
            let mut new_keys = 0;
            for (&key, newest) in keys.iter().zip(&mut newest) {
                if newest.is_some() {
                    continue;
                }
                let list = lists.get(key as usize).map_or(&[][..], |list| &list[..]);
                let top = 0..if key == 0 { column_top } else { 0 };
                let row = top
                    .chain(list.iter().copied())
                    .rfind(|row| (start..end).contains(row));
                if let Some(row) = row {
                    *newest = Some(row);
                    expected.push((row - start) as i32);
                    new_keys += 1;
                }
            }
            let index = files.index(column_top);
            let read = IndexRead {
                index,
                keys: &keys,
                found: &found,
                frame,
                rows: start..end,
            };
            let mut output = vec![-1; keys.len()];
            // SAFETY: the files are there.
            let done = unsafe { read.run(&mut output) }.unwrap();
            let expected_rows = expected.len();
            assert_eq!(
                done,
                IndexRows { keys: keys.len(), rows: expected_rows, new_keys }
            );
            assert_eq!(&output[..expected_rows], expected);
            end = start;
            if end == 0 {
                break;
            }
        }
    }
}

#[test]
fn a_newer_frame_wins_a_key() {
    let rng = &mut StdRng::seed_from_u64(3);
    let files = Files::new(&[vec![], vec![0, 5], vec![1, 6], vec![2]], 2, rng);
    let found = unfound(3);
    let read = |frame, rows| {
        let read = IndexRead {
            index: files.index(0),
            keys: &[1, 2, 3],
            found: &found,
            frame,
            rows,
        };
        let mut output = [-1; 3];
        // SAFETY: the files are there.
        let done = unsafe { read.run(&mut output) }.unwrap();
        (output[..done.rows].to_vec(), done.new_keys)
    };
    // the driver of the older frame is the first one
    assert_eq!(read(1, 0..3), (vec![0, 1, 2], 3));
    assert_eq!(read(0, 3..7), (vec![2, 3], 0));
    let frames: Vec<_> = found
        .iter()
        .map(|found| found.load(Ordering::Relaxed))
        .collect();
    assert_eq!(frames, [0, 0, 1]);
    assert_eq!(read(1, 0..3), (vec![2], 0));
}

#[test]
fn an_index_may_grow_during_a_read() {
    let rng = &mut StdRng::seed_from_u64(3);
    let mut files = Files::new(&[vec![], (0..9).collect(), vec![9]], 4, rng);
    let keys = vec![1; 65];
    let run = |files: &Files, blocks_size| {
        let index = BitmapIndex { blocks_size, ..files.index(0) };
        let found = unfound(65);
        let read = IndexRead {
            index,
            keys: &keys,
            found: &found,
            frame: 0,
            rows: 0..100,
        };
        let mut output = vec![-1; 65];
        // SAFETY: the files are there.
        let done = unsafe { read.run(&mut output) }.unwrap();
        (output[0], done.keys, done.rows)
    };
    let size = files.index(0).blocks_size;
    assert_eq!(run(&files, size), (8, 65, 65));
    // the last blocks are not mapped: what the reader sees ends before them
    let place = |row: u64| 8 * files.blocks.iter().position(|&at| at == row).unwrap() as u64;
    let (second, third) = (place(4), place(8));
    let expected = if second < third { 7 } else { 3 };
    assert_eq!(run(&files, second.max(third)).0, expected);
    assert_eq!(run(&files, 0), (-1, 65, 0));
    // a writer is about to add a row
    // SAFETY: the entry is a `u64` that no one else uses.
    let count = unsafe { AtomicU64::from_ptr(&mut files.entries[1][0]) };
    count.store(10, Ordering::Relaxed);
    assert_eq!(run(&files, size), (-1, 0, 0));
}

#[test]
fn index_read_rejects_short_rows_and_found_buffers() {
    use crate::kernel::latest::index::NOT_FOUND;

    let rng = &mut StdRng::seed_from_u64(7);
    let files = Files::new(&[vec![], vec![0, 5], vec![1, 6]], 2, rng);
    let found = unfound(2);
    let read = IndexRead {
        index: files.index(0),
        keys: &[1, 2],
        found: &found,
        frame: 0,
        rows: 0..10,
    };
    let mut short_rows = [-1; 1];
    // SAFETY: `files` outlives the call.
    assert!(unsafe { read.run(&mut short_rows) }.is_err());
    assert_eq!(found[0].load(Ordering::Relaxed), NOT_FOUND);
    assert_eq!(found[1].load(Ordering::Relaxed), NOT_FOUND);

    let short_found = unfound(1);
    let read_short_found = IndexRead {
        index: files.index(0),
        keys: &[1, 2],
        found: &short_found,
        frame: 0,
        rows: 0..10,
    };
    let mut rows = [-1; 2];
    // SAFETY: `files` outlives the call.
    assert!(unsafe { read_short_found.run(&mut rows) }.is_err());
    assert_eq!(short_found[0].load(Ordering::Relaxed), NOT_FOUND);
}
