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

//! Index reads against the lists of rows that the index was made of.

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::bitmap_index::files::Files;
use crate::kernel::simd::Isa;
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::sync::atomic::{AtomicU64, Ordering};

const DIRECTIONS: [Direction; 2] = [Direction::OldestFirst, Direction::NewestFirst];

/// The rows of some keys of a partition: in which the rows above the column are NULL.
struct Partition {
    /// The key of each row.
    keys: Vec<i32>,
    column_top: usize,
    files: Files,
}

impl Partition {
    fn new(rows: usize, keys: usize, rng: &mut StdRng) -> Self {
        let column_top = if rng.random() {
            0
        } else {
            rng.random_range(0..=rows)
        };
        let mut lists = vec![vec![]; keys];
        let mut own = vec![0; rows];
        // runs of a key make lists with dense parts and gaps
        let mut key = 0;
        for (row, own) in own.iter_mut().enumerate().skip(column_top) {
            if rng.random_range(0..4) > 0 {
                key = rng.random_range(0..keys) * rng.random_range(0..keys) / keys;
            }
            lists[key].push(row as u64);
            *own = key as i32;
        }
        let files = Files::new(&lists, 1 << rng.random_range(0..9), rng);
        Self { keys: own, column_top, files }
    }

    /// The rows of the span with one of the keys, as rows of the frame.
    fn rows_of(&self, span: &Span, keys: &[i32]) -> Vec<u32> {
        let own = |&row: &usize| keys.contains(&self.keys[span.first as usize + row]);
        let mut rows: Vec<_> = span
            .rows
            .clone()
            .filter(own)
            .map(|row| row as u32)
            .collect();
        if span.direction == Direction::NewestFirst {
            rows.reverse();
        }
        rows
    }

    fn symbols(&self) -> Vec<i32> {
        let symbol = |&key: &i32| if key == NULL_KEY { i32::MIN } else { key - 1 };
        self.keys.iter().map(symbol).collect()
    }
}

/// The rest of the rows, a batch of a random size at a time.
fn drain(rows: &mut KeyRows, rng: &mut StdRng) -> Vec<u32> {
    let mut all = vec![];
    loop {
        let mut output = vec![u32::MAX; rng.random_range(1..700)];
        // SAFETY: the partition is there.
        let count = unsafe { rows.next(&mut output) };
        all.extend(&output[..count]);
        if count < output.len() {
            // SAFETY: as above.
            assert_eq!(unsafe { rows.next(&mut output) }, 0);
            return all;
        }
    }
}

fn bits_of(keys: &[i32], count: usize) -> Vec<u64> {
    let mut bits = vec![0; count.div_ceil(64)];
    keys.iter()
        .for_each(|&key| bits[key as usize / 64] |= 1 << (key % 64));
    bits
}

/// Splits the rows of a partition into frames, and these into spans, in the order of a read.
fn spans(rows: usize, direction: Direction, rng: &mut StdRng) -> Vec<Span> {
    let mut spans = vec![];
    let mut first = 0;
    while first < rows {
        let frame = rng.random_range(1..=rows - first);
        let mut start = 0;
        while start < frame {
            let end = rng.random_range(start + 1..=frame);
            spans.push(Span { first: first as u64, rows: start..end, direction });
            start = end;
        }
        first += frame;
    }
    if direction == Direction::NewestFirst {
        spans.reverse();
    }
    spans
}

#[test]
fn every_source_lists_the_rows_of_the_keys() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let state = TestAllocatorState::new();
    for round in 0..300 {
        let count = [1, 3, 40, 300][round % 4];
        let rows = rng.random_range(1..6_000);
        let partition = Partition::new(rows, count, rng);
        let index = partition.files.index(partition.column_top as u64);
        // also symbols that the partition does not know yet
        let mut keys: Vec<_> = (0..count as i32 + 5).collect();
        let most = [1, 2, 3, MAX_COMPARED, MAX_COMPARED + 1, usize::MAX][rng.random_range(0..6)];
        while keys.len() > most.min(count + 4) {
            keys.remove(rng.random_range(0..keys.len()));
        }
        let bits = bits_of(&keys, count + 5);
        let symbols = partition.symbols();
        let isas: Vec<_> = Isa::ALL.iter().filter(|isa| isa.is_supported()).collect();
        for direction in DIRECTIONS {
            let mut read = KeyRows::new(&state.allocator());
            read.tier = Tier::new(*isas[rng.random_range(0..isas.len())]).unwrap();
            for span in spans(rows, direction, rng) {
                // a driver gets some of the spans
                if rng.random_range(0..4) == 0 {
                    continue;
                }
                let expected = partition.rows_of(&span, &keys);
                let source = rng.random_range(0..4);
                // SAFETY: the partition is there.
                unsafe {
                    match source {
                        0 => {
                            let values = symbols[span.first as usize..].as_ptr();
                            read.of_symbols(span.clone(), values, &keys, &bits).unwrap();
                        }
                        1 => {
                            read.of_marks(span.clone()).unwrap();
                            expected.chunks(100).rev().for_each(|rows| read.mark(rows));
                        }
                        _ => {
                            let found = read.of_index(span.clone(), &index, &keys).unwrap();
                            assert_eq!(found, keys.len());
                        }
                    }
                }
                if rng.random_range(0..5) == 0 {
                    // the consumer needs no more rows
                    let mut output = vec![u32::MAX; rng.random_range(1..50)];
                    // SAFETY: the partition is there.
                    let count = unsafe { read.next(&mut output) };
                    assert_eq!(count, output.len().min(expected.len()));
                    assert_eq!(output[..count], expected[..count]);
                    continue;
                }
                assert_eq!(
                    drain(&mut read, rng),
                    expected,
                    "{span:?} of source {source}"
                );
            }
        }
    }
    assert_eq!(state.rss_mem_used(), 0);
}

/// Long spans, whose rows come window by window: of keys with many rows, with few, and with none
/// in most windows.
#[test]
fn windows_list_the_rows_of_long_spans() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let state = TestAllocatorState::new();
    let rows = 6 * MIN_WINDOW + 1_234;
    for (step, column_top) in [
        (3, 0),
        (50, 100),
        (1_000, 0),
        (90_001, 0),
        (7, 2 * MIN_WINDOW),
    ] {
        let lists: Vec<Vec<u64>> = (0..4)
            .map(|key| {
                let of_key =
                    (column_top..rows).filter(|row| row % step == key && row / step % 5 < 4);
                of_key.map(|row| row as u64).collect()
            })
            .collect();
        let files = Files::new(&lists, 64, rng);
        let index = files.index(column_top as u64);
        for keys in [&[1, 2][..], &[0, 1, 3]] {
            for direction in DIRECTIONS {
                let from = rng.random_range(0..2 * MIN_WINDOW);
                let span = Span {
                    first: from as u64,
                    rows: 5..rows - from,
                    direction,
                };
                let mut expected: Vec<u32> = (0..column_top)
                    .filter(|_| keys.contains(&NULL_KEY))
                    .chain(
                        keys.iter()
                            .flat_map(|&key| lists[key as usize].iter().map(|&row| row as usize)),
                    )
                    .filter(|row| span.rows.contains(&row.wrapping_sub(from)))
                    .map(|row| (row - from) as u32)
                    .collect();
                expected.sort();
                if direction == Direction::NewestFirst {
                    expected.reverse();
                }
                let mut read = KeyRows::new(&state.allocator());
                // SAFETY: the files are there.
                unsafe { read.of_index(span.clone(), &index, keys) }.unwrap();
                assert!(drain(&mut read, rng) == expected, "{step} {direction:?}");

                read.of_windows(span.clone(), keys.len()).unwrap();
                let (mut listed, mut covered) = (vec![], 0);
                while let Some(window) = read.next_window() {
                    covered += window.len();
                    let of_window = expected.iter().copied();
                    let of_window: Vec<_> = of_window
                        .filter(|&row| window.contains(&(row as usize)))
                        .collect();
                    read.mark(&of_window);
                    listed.extend(drain(&mut read, rng));
                }
                assert!(listed == expected, "{step} {direction:?}");
                assert_eq!(covered, span.rows.len());
            }
        }
    }
    assert_eq!(state.rss_mem_used(), 0);
}

#[test]
fn windows_grow_where_they_have_few_rows_and_the_memory_for_it() {
    let count = |limit: Option<usize>, keys: usize, step: usize| {
        let state = TestAllocatorState::new();
        if let Some(limit) = limit {
            state.set_mem_rss_limit(limit);
        }
        let mut read = KeyRows::new(&state.allocator());
        let span = Span {
            first: 0,
            rows: 0..16 * MIN_WINDOW,
            direction: Direction::OldestFirst,
        };
        read.of_windows(span, keys).unwrap();
        let (mut count, mut output) = (0, vec![0; MIN_WINDOW]);
        while let Some(window) = read.next_window() {
            let rows: Vec<_> = window.step_by(step).map(|row| row as u32).collect();
            read.mark(&rows);
            // SAFETY: no index is read.
            unsafe { read.next(&mut output) };
            count += 1;
        }
        count
    };
    assert_eq!(count(None, 2, 10), 16);
    assert_eq!(count(None, 2, 1_000), 5);
    // more rows than keys, but a search for each few of them: also the first window grows
    assert_eq!(count(None, 2_000, 60), 4);
    assert_eq!(count(None, MIN_WINDOW, 1), 1);
    // a bit for each row, and one for each word of these
    assert_eq!(count(Some(MIN_WINDOW / 8 * 65 / 64 + 100), 2, 1_000), 16);
}

/// Whatever the limit allows of the memory for a larger window.
#[test]
fn windows_list_every_row_under_any_memory_limit() {
    let rows = 7 * MIN_WINDOW;
    let expected: Vec<_> = (0..rows as u32).step_by(1_000).collect();
    let mut sizes = vec![];
    // from what the first window takes to what one of all rows does
    for limit in (MIN_WINDOW / 8 * 65 / 64 + 100..2 * rows / 8).step_by(40) {
        let state = TestAllocatorState::new();
        state.set_mem_rss_limit(limit);
        let mut read = KeyRows::new(&state.allocator());
        let span = Span {
            first: 0,
            rows: 0..rows,
            direction: Direction::OldestFirst,
        };
        read.of_windows(span, 2).unwrap();
        let (mut listed, mut output) = (Vec::<u32>::new(), [0; 1_000]);
        while let Some(window) = read.next_window() {
            sizes.push(window.len());
            let of_window = |row: &u32| window.contains(&(*row as usize));
            let of_window: Vec<_> = expected.iter().copied().filter(of_window).collect();
            read.mark(&of_window);
            // SAFETY: no index is read.
            let count = unsafe { read.next(&mut output) };
            listed.extend(&output[..count]);
        }
        assert!(listed == expected, "limit {limit}");
    }
    sizes.sort();
    sizes.dedup();
    assert_eq!(sizes, [1, 2, 4].map(|size| size * MIN_WINDOW));
}

/// A window of a decoded frame has the symbols of its rows alone.
#[cfg(unix)]
#[test]
fn a_span_reads_the_symbols_of_its_rows_alone() {
    let state = TestAllocatorState::new();
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let memory = Guarded::new();
    for round in 0..400 {
        let start = rng.random_range(0..300);
        let count = rng.random_range(1..memory.room::<i32>().min(500));
        let symbols: Vec<i32> = (0..count).map(|_| rng.random_range(0..20)).collect();
        let keys: Vec<i32> = (1..[2, 4, 19][round % 3]).collect();
        let direction = DIRECTIONS[rng.random_range(0..2)];
        let rows = start..start + count;
        let is_kept = |&row: &usize| keys.contains(&(symbols[row - start] + 1));
        let mut expected: Vec<_> = rows.clone().filter(is_kept).map(|row| row as u32).collect();
        if direction == Direction::NewestFirst {
            expected.reverse();
        }
        let bits = bits_of(&keys, 20);
        // right behind memory that no one may read, and right before it
        for values in [memory.first(&symbols), memory.last(&symbols)] {
            let mut read = KeyRows::new(&state.allocator());
            let span = Span { first: 0, rows: rows.clone(), direction };
            let values = values.wrapping_sub(start);
            // SAFETY: the rows of the span have symbols.
            unsafe { read.of_symbols(span, values, &keys, &bits) }.unwrap();
            assert_eq!(drain(&mut read, rng), expected);
        }
    }
}

/// A symbol that the bits do not reach, as one of a damaged column, has none of the keys.
#[test]
fn symbols_behind_the_bits_have_no_key() {
    let state = TestAllocatorState::new();
    let keys: Vec<i32> = (0..64).filter(|key| key % 3 == 0).collect();
    assert!(keys.len() > MAX_COMPARED);
    let symbols = [i32::MIN, 62, 63, 64, 126, 1 << 20, i32::MAX, 2, 0, 5];
    for isa in Isa::ALL.iter().filter(|isa| isa.is_supported()) {
        let mut read = KeyRows::new(&state.allocator());
        read.tier = Tier::new(*isa).unwrap();
        for (bits, expected) in [(bits_of(&keys, 64), vec![0, 1, 7, 9]), (vec![], vec![])] {
            let rows = 0..symbols.len();
            let span = Span { first: 0, rows, direction: Direction::OldestFirst };
            // SAFETY: the rows of the span have symbols.
            unsafe { read.of_symbols(span, symbols.as_ptr(), &keys, &bits) }.unwrap();
            assert_eq!(drain(&mut read, &mut StdRng::seed_from_u64(1)), expected);
        }
    }
}

/// Memory for a few values between two pages that no one may read.
#[cfg(unix)]
pub(crate) struct Guarded {
    pages: *mut u8,
    page: usize,
}

#[cfg(unix)]
impl Guarded {
    pub(crate) fn new() -> Self {
        // SAFETY: new pages, of which the one in the middle may be read and written.
        unsafe {
            let page = libc::sysconf(libc::_SC_PAGESIZE) as usize;
            let flags = libc::MAP_PRIVATE | libc::MAP_ANON;
            let pages = libc::mmap(ptr::null_mut(), 3 * page, libc::PROT_NONE, flags, -1, 0);
            assert_ne!(pages, libc::MAP_FAILED);
            let access = libc::PROT_READ | libc::PROT_WRITE;
            assert_eq!(libc::mprotect(pages.add(page), page, access), 0);
            Self { pages: pages.cast(), page }
        }
    }

    fn room<T>(&self) -> usize {
        self.page / size_of::<T>()
    }

    fn first<T: std::marker::Copy>(&self, values: &[T]) -> *mut T {
        self.put(values, 0)
    }

    pub(crate) fn last<T: std::marker::Copy>(&self, values: &[T]) -> *mut T {
        self.put(values, self.room::<T>() - values.len())
    }

    fn put<T: std::marker::Copy>(&self, values: &[T], at: usize) -> *mut T {
        assert!(at + values.len() <= self.room::<T>());
        // SAFETY: there is room for the values in the page.
        unsafe {
            let to = self.pages.add(self.page).cast::<T>().add(at);
            ptr::copy_nonoverlapping(values.as_ptr(), to, values.len());
            to
        }
    }
}

#[cfg(unix)]
impl Drop for Guarded {
    fn drop(&mut self) {
        // SAFETY: the pages are its own.
        unsafe { libc::munmap(self.pages.cast(), 3 * self.page) };
    }
}

#[test]
fn a_sort_tells_where_the_rows_were() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let state = TestAllocatorState::new();
    let isas: Vec<_> = Isa::ALL.iter().filter(|isa| isa.is_supported()).collect();
    let mut read = KeyRows::new(&state.allocator());
    for _ in 0..300 {
        read.tier = Tier::new(*isas[rng.random_range(0..isas.len())]).unwrap();
        let start = rng.random_range(0..5_000);
        let rows = start..start + [1, 60, 5_000, 300_000][rng.random_range(0..4)];
        let share = [0.0001, 0.02, 0.6, 1.0][rng.random_range(0..4)];
        let direction = DIRECTIONS[rng.random_range(0..2)];
        let mut list: Vec<_> = rows.clone().filter(|_| rng.random_bool(share)).collect();
        // some keys, the rows of each of which are in order
        let keys = rng.random_range(1..5);
        list.sort_by_key(|row| row * 7 % keys);
        let list: Vec<_> = list.iter().map(|&row| row as u32).collect();
        let (mut sorted, mut places) = (vec![0; list.len()], vec![u32::MAX; list.len()]);
        let span = Span { first: 9, rows, direction };
        read.sort(span, &list, &mut sorted, &mut places).unwrap();
        let moved: Vec<_> = places.iter().map(|&at| list[at as usize]).collect();
        assert_eq!(moved, sorted);
        let mut expected = list;
        expected.sort();
        if direction == Direction::NewestFirst {
            expected.reverse();
        }
        assert_eq!(sorted, expected);
    }
    let span = Span {
        first: 0,
        rows: 0..10,
        direction: Direction::OldestFirst,
    };
    let sorted = read.sort(span, &[3, 5, 3], &mut [0; 3], &mut [0; 3]);
    assert!(sorted.is_err());
}

#[test]
fn a_column_without_values_has_nulls() {
    let state = TestAllocatorState::new();
    let mut read = KeyRows::new(&state.allocator());
    let rng = &mut StdRng::seed_from_u64(1);
    for (keys, expected) in [(vec![0, 3], vec![9, 8, 7]), (vec![3], vec![])] {
        let span = Span {
            first: 5,
            rows: 7..10,
            direction: Direction::NewestFirst,
        };
        // SAFETY: the column has no values.
        unsafe { read.of_symbols(span, ptr::null(), &keys, &bits_of(&keys, 5)) }.unwrap();
        assert_eq!(drain(&mut read, rng), expected);
    }
}

#[test]
fn a_read_waits_for_a_writer() {
    let rng = &mut StdRng::seed_from_u64(1);
    let state = TestAllocatorState::new();
    let mut files = Files::new(&[vec![], vec![0, 3, 5], vec![1, 4], vec![2]], 2, rng);
    let keys = [1, 2, 3];
    let span = Span {
        first: 0,
        rows: 0..6,
        direction: Direction::OldestFirst,
    };
    let index = files.index(0);
    let mut read = KeyRows::new(&state.allocator());
    // SAFETY: the entry is a `u64` that is read in no other way.
    let count = unsafe { AtomicU64::from_ptr(&mut files.entries[2][0]) };
    count.store(3, Ordering::Relaxed);
    // SAFETY: the files are there, here and below.
    let mut find = || unsafe { read.of_index(span.clone(), &index, &keys) }.unwrap();
    assert_eq!((find(), find()), (1, 1));
    count.store(2, Ordering::Relaxed);
    assert_eq!(find(), 3);
    assert_eq!(drain(&mut read, rng), [0, 1, 2, 3, 4, 5]);
}

#[test]
fn a_list_ends_at_what_is_mapped() {
    let rng = &mut StdRng::seed_from_u64(1);
    let state = TestAllocatorState::new();
    let files = Files::new(&[vec![], (0..9).collect()], 4, rng);
    // the last of three blocks is not there yet
    let index = BitmapIndex { blocks_size: 96, ..files.index(0) };
    for direction in DIRECTIONS {
        let mut read = KeyRows::new(&state.allocator());
        let span = Span { first: 0, rows: 0..9, direction };
        // SAFETY: the files are there.
        unsafe { read.of_index(span, &index, &[1]) }.unwrap();
        let mut rows = drain(&mut read, rng);
        rows.sort();
        assert_eq!(rows, (0..8).collect::<Vec<_>>());
    }
}

#[test]
fn a_read_reports_the_memory_limit() {
    let state = TestAllocatorState::new();
    state.set_mem_rss_limit(1_000);
    let mut read = KeyRows::new(&state.allocator());
    let span = Span {
        first: 0,
        rows: 0..1 << 20,
        direction: Direction::OldestFirst,
    };
    assert!(read.of_marks(span).is_err());
}

#[test]
fn the_symbols_of_keys_come_in_their_order_without_null() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for round in 0..400 {
        let count = [1, 63, 64, 65, 500, 5_000][round % 6];
        // the keys of a morsel start with NULL, or behind it
        let first = [0, 1, 256, 70_000][rng.random_range(0..4)];
        let share = [0.0, 0.01, 0.5, 1.0][rng.random_range(0..4)];
        let keys: Vec<_> = (0..count).filter(|_| rng.random_bool(share)).collect();
        let bits = bits_of(&keys, count as usize);
        let expected: Vec<_> = keys
            .iter()
            .filter(|&&key| first + key > 0)
            .map(|key| (first + key - 1) as u32)
            .collect();
        let isas: Vec<_> = Isa::ALL.iter().filter(|isa| isa.is_supported()).collect();
        let tier = Tier::new(*isas[rng.random_range(0..isas.len())]).unwrap();
        let mut output = vec![u32::MAX; rng.random_range(64..300)];
        let (mut all, mut from) = (vec![], 0);
        while from < bits.len() {
            let (next, listed) = list_symbols(tier, &bits, first as usize, from, &mut output);
            assert!(next > from);
            all.extend_from_slice(&output[..listed]);
            from = next;
        }
        assert_eq!(all, expected, "of {count} keys from {first} on");
    }
}

#[cfg(feature = "jni-exports")]
#[test]
fn the_entry_points_read_an_index() {
    use super::ffi::*;
    use crate::kernel::boundary::failure_message;
    use crate::kernel::fixtures::calls::{address, FAILED_CALL};
    use crate::kernel::held::Held;
    let rng = &mut StdRng::seed_from_u64(1);
    let state = TestAllocatorState::new();
    let files = Files::new(&[vec![], vec![0, 3, 5], vec![1, 4]], 2, rng);
    let read: *mut Held<DescribedRows> = address(qdb_key_rows_create(&state.allocator()));
    let (keys, bits, symbols) = ([1, 2], [0b110], [0, 1, 5, 0, 1, 0]);
    // the handle starts with the span
    let span = read.cast::<SpanDesc>();
    let desc = SpanDesc {
        index: files.index(0),
        first: 1,
        start: 0,
        end: 5,
        is_backward: 1,
        keys: keys.as_ptr(),
        key_count: 2,
        symbols: symbols[1..].as_ptr(),
        bits: bits.as_ptr(),
        bits_size: 1,
    };
    // SAFETY: the object is there, and no call runs.
    unsafe { span.write(desc) };
    let mut output = [u32::MAX; 8];
    let mut next = |count| {
        let count = qdb_key_rows_next(read, output.as_mut_ptr(), count);
        output[..count as usize].to_vec()
    };
    assert_eq!(qdb_key_rows_of_index(read), 2);
    assert_eq!((next(3), next(3)), (vec![4, 3, 2], vec![0]));
    assert_eq!(qdb_key_rows_of_symbols(read), 0);
    assert_eq!((next(3), next(3)), (vec![4, 3, 2], vec![0]));
    assert_eq!(qdb_key_rows_of_marks(read), 0);
    assert_eq!(qdb_key_rows_mark(read, [1, 4].as_ptr(), 2), 0);
    assert_eq!((next(8), next(8)), (vec![4, 1], vec![]));
    let (mut sorted, mut places) = ([0; 3], [0; 3]);
    let to = (sorted.as_mut_ptr(), places.as_mut_ptr());
    assert_eq!(
        qdb_key_rows_sort(read, [1, 3, 2].as_ptr(), 3, to.0, to.1),
        0
    );
    assert_eq!((sorted, places), ([3, 2, 1], [1, 2, 0]));
    // SAFETY: as above.
    unsafe { (*span).start = 6 };
    assert_eq!(qdb_key_rows_of_marks(read), FAILED_CALL);
    assert_eq!(
        failure_message(),
        "native index read: not a range of rows 6..5"
    );
    // Reject invalid BitmapIndex descriptors at the FFI boundary before reading.
    // SAFETY: `span` is live and unshared.
    unsafe {
        (*span).start = 0;
        (*span).index = BitmapIndex { entries: 0, key_count: 1, ..files.index(0) };
    }
    assert_eq!(qdb_key_rows_of_index(read), FAILED_CALL);
    assert_eq!(
        failure_message(),
        "native index read: a symbol map without index entries"
    );
    // SAFETY: `span` is live and unshared.
    unsafe {
        (*span).index = BitmapIndex { block_mask: 2, ..files.index(0) };
    }
    assert_eq!(qdb_key_rows_of_index(read), FAILED_CALL);
    assert_eq!(
        failure_message(),
        "native index read: a symbol map with an invalid block mask"
    );
    // SAFETY: `span` is live and unshared.
    unsafe {
        (*span).index = BitmapIndex {
            entries: files.index(0).entries + 1,
            ..files.index(0)
        };
    }
    assert_eq!(qdb_key_rows_of_index(read), FAILED_CALL);
    assert_eq!(
        failure_message(),
        "native index read: unaligned bitmap index entries"
    );
    qdb_key_rows_destroy(read);
    assert_eq!(state.rss_mem_used(), 0);
    // the bits of NULL and of the first two symbols, then one behind the last word that fits
    let found = [0b111u64, 1];
    let mut symbols = [u32::MAX; 64];
    let next = qdb_key_rows_list_symbols(found.as_ptr(), 2, 0, 0, symbols.as_mut_ptr(), 64);
    assert_eq!((next, &symbols[..2]), (1 << 32 | 2, &[0, 1][..]));
    let next = qdb_key_rows_list_symbols(found.as_ptr(), 2, 0, 1, symbols.as_mut_ptr(), 64);
    assert_eq!((next, symbols[0]), (2 << 32 | 1, 63));

    // Reject count < 64 (would cause 0-progress infinite loop), negative from, and first + words*64 overflow.
    assert_eq!(
        qdb_key_rows_list_symbols(found.as_ptr(), 2, 0, 0, symbols.as_mut_ptr(), 63),
        FAILED_CALL
    );
    assert_eq!(
        qdb_key_rows_list_symbols(found.as_ptr(), 2, 0, -1, symbols.as_mut_ptr(), 64),
        FAILED_CALL
    );
    assert_eq!(
        qdb_key_rows_list_symbols(found.as_ptr(), 2, i64::MAX, 0, symbols.as_mut_ptr(), 64),
        FAILED_CALL
    );
}

#[test]
fn of_symbols_rejects_misaligned_pointer_and_lists_find_survives_aba_reuse() {
    let rng = &mut StdRng::seed_from_u64(41);
    let state = TestAllocatorState::new();
    let mut read = KeyRows::new(&state.allocator());

    // 1) Misaligned symbols pointer (2-byte aligned, not 4-byte aligned) must be rejected.
    let buf = [0u16; 8];
    let misaligned = unsafe { buf.as_ptr().add(1) }.cast::<i32>();
    let span = Span {
        first: 0,
        rows: 0..2,
        direction: Direction::OldestFirst,
    };
    // SAFETY: rejected before reading symbols.
    let err = unsafe { read.of_symbols(span.clone(), misaligned, &[1], &[0b10]) }.unwrap_err();
    assert!(
        err.message().contains("aligned"),
        "unexpected error: {}",
        err.message()
    );

    // 2) ABA reuse: mutating the same keys slice in place between two of_index calls must not return stale lists.
    let files = Files::new(
        &[vec![], vec![0, 2], vec![1, 3], vec![4, 5], vec![6]],
        4,
        rng,
    );
    let index = files.index(0);
    let span = Span {
        first: 0,
        rows: 0..7,
        direction: Direction::OldestFirst,
    };
    let mut keys_buf = [1i32, 2];
    // SAFETY: index is live.
    unsafe { read.of_index(span.clone(), &index, &keys_buf) }.unwrap();
    assert_eq!(drain(&mut read, rng), vec![0, 1, 2, 3]);

    // Overwrite the exact same slice address & length with different keys.
    keys_buf = [3, 4];
    // SAFETY: index is live.
    unsafe { read.of_index(span, &index, &keys_buf) }.unwrap();
    assert_eq!(drain(&mut read, rng), vec![4, 5, 6]);

    drop(read);
    assert_eq!(state.rss_mem_used(), 0);
}
