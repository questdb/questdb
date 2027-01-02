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

//! The sort of a run and the merge of runs, against the sort of the standard
//! library.

use crate::allocator::{take_last_alloc_error, AcVec, TestAllocatorState};
use crate::kernel::simd::{Isa, Tier};
use crate::kernel::sort::entry::{Entry, Fixed, Variable, PAST_BYTES, PREFIX_BYTES};
use crate::kernel::sort::in_place::{pivot, sort_in_place, InPlace, Stretch, SORTED_ROWS};
use crate::kernel::sort::merge::{merge, split, Room};
use crate::kernel::sort::run::{sort_run, KeyOrder, Scratch};
use crate::kernel::sort::spread::Cut;
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};
use std::cmp::Ordering;
use std::thread;

/// Keys of 16 to 60 bytes, as numbers in the order of the shapes below: a big-endian
/// number after `prefix` bytes that are all the same.
pub(super) struct Texts(Vec<Vec<u8>>);

impl Texts {
    /// The texts, after which an entry may read [`PAST_BYTES`].
    pub(super) fn of(texts: impl Iterator<Item = Vec<u8>>) -> Self {
        let past = [0xEE; PAST_BYTES];
        Self(texts.map(|text| [&text[..], &past].concat()).collect())
    }

    pub fn new(keys: &[u64], prefix: usize) -> Self {
        let text = |&key: &u64| {
            // no key is the beginning of another one, as its size follows from it
            let mut text = vec![b'x'; prefix];
            text.extend(key.to_be_bytes());
            text.extend(vec![b'y'; (key % 40) as usize]);
            text
        };
        Self::of(keys.iter().map(text))
    }

    /// The keys as decimal numbers, whose bytes differ in some of their bits only.
    pub fn digits(keys: &[u64]) -> Self {
        Self::of(keys.iter().map(|key| format!("{key:020}-").into_bytes()))
    }

    pub fn entries(&self) -> Vec<Variable> {
        let entry = |(row, text): (usize, &Vec<u8>)| {
            let mut words = [0; PREFIX_BYTES];
            let size = text.len() - PAST_BYTES;
            let len = size.min(PREFIX_BYTES);
            words[..len].copy_from_slice(&text[..len]);
            let word = |at: usize| u64::from_be_bytes(words[at..at + 8].try_into().unwrap());
            // SAFETY: the texts outlive the entries.
            unsafe {
                let tail = text.as_ptr().wrapping_add(PREFIX_BYTES);
                Variable::new([word(0), word(8)], size, tail, row as u64)
            }
        };
        self.0.iter().enumerate().map(entry).collect()
    }
}

/// Keys in the shapes data comes in.
pub(super) fn shapes(rng: &mut StdRng, count: usize) -> Vec<(&'static str, Vec<u64>)> {
    let n = count as u64;
    let mut almost: Vec<u64> = (0..n).collect();
    for _ in 0..count / 100 {
        let at = rng.random_range(0..count);
        almost[at] = rng.random_range(0..n);
    }
    let stretches = |length: u64| {
        (0..n)
            .map(|row| (row % length) * 7 + row / length)
            .collect()
    };
    let mut below = |end: u64| (0..n).map(|_| rng.random_range(0..end)).collect();
    let (seventeen_bits, twenty_seven_bits) = (below(1 << 17), below(1 << 27));
    let third = n / 3 + 1;
    vec![
        ("random", (0..n).map(|_| rng.random()).collect()),
        (
            "narrow",
            (0..n)
                .map(|_| rng.random_range(0..n.max(1)) + (1 << 40))
                .collect(),
        ),
        (
            "few",
            (0..n).map(|_| rng.random_range(0..7) << 50).collect(),
        ),
        (
            "skewed",
            (0..n)
                .map(|_| {
                    if rng.random_bool(0.9) {
                        5
                    } else {
                        rng.random()
                    }
                })
                .collect(),
        ),
        ("equal", vec![9; count]),
        ("sorted", (0..n).collect()),
        ("reversed", (0..n).rev().collect()),
        ("sorted groups", (0..n).map(|row| row / 5).collect()),
        ("reversed groups", (0..n).rev().map(|row| row / 5).collect()),
        ("short stretches", stretches(10)),
        ("long stretches", stretches(1_000)),
        ("three stretches", stretches(third)),
        (
            "three stretches apart",
            (0..n).map(|row| (row + third) % n.max(1)).collect(),
        ),
        ("almost sorted", almost),
        ("17 bits", seventeen_bits),
        ("27 bits", twenty_seven_bits),
    ]
}

fn order<E: Entry>(a: &E, b: &E) -> Ordering {
    a.compare_from(b, 0).then(a.row().cmp(&b.row()))
}

fn rows<E: Entry>(entries: &[E]) -> Vec<u64> {
    entries.iter().map(E::row).collect()
}

/// Sorts and merges `entries`, whose references rise, on every tier.
fn check<E: Entry>(rng: &mut StdRng, name: &str, entries: &[E]) {
    for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
        check_tier(rng, name, entries, tier);
    }
}

fn check_tier<E: Entry>(rng: &mut StdRng, name: &str, entries: &[E], tier: Tier) {
    let tas = TestAllocatorState::new();
    let mut scratch = Scratch::new(tas.allocator(), tier);
    let count = entries.len();
    let mut expected = entries.to_vec();
    expected.sort_by(order);
    let expected = rows(&expected);

    let mut run = entries.to_vec();
    sort_run(&mut run, &mut scratch, true, KeyOrder::Unknown);
    assert_eq!(rows(&run), expected, "{name} {count}");

    // references that fall
    let mut fallen = entries.to_vec();
    let last = count as u64;
    fallen
        .iter_mut()
        .for_each(|entry| entry.set_row(last - entry.row()));
    let mut expected_fallen = fallen.clone();
    expected_fallen.sort_by(order);
    sort_run(&mut fallen, &mut scratch, false, KeyOrder::Unknown);
    assert_eq!(rows(&fallen), rows(&expected_fallen), "{name} {count}");

    // runs of any size, some of them empty
    let mut cuts: Vec<usize> = (0..rng.random_range(0..12))
        .map(|_| rng.random_range(0..=count))
        .collect();
    cuts.extend([0, count]);
    cuts.sort_unstable();
    let mut pieces: Vec<Vec<E>> = cuts
        .windows(2)
        .map(|cut| entries[cut[0]..cut[1]].to_vec())
        .collect();
    for piece in &mut pieces {
        sort_run(piece, &mut scratch, true, KeyOrder::Unknown);
    }
    let runs: Vec<&[E]> = pieces.iter().map(|piece| &piece[..]).collect();
    let k = runs.len();
    let parts = [1, 2, 5][rng.random_range(0..3)];
    let (mut from, mut ends, mut middles) = (vec![0; k], vec![0; k], vec![0; k]);
    let lo = rng.random_range(0..=count);
    let mut merged: Vec<u64> = vec![];
    split(&runs, lo, &mut from, &mut ends, &mut middles);
    for part in 0..parts {
        let rank = lo + (count - lo) * (part + 1) / parts;
        let mut to = from.clone();
        split(&runs, rank, &mut to, &mut ends, &mut middles);
        assert_eq!(to.iter().sum::<usize>(), rank);
        let mut slices: Vec<&[E]> = (0..k).map(|run| &runs[run][from[run]..to[run]]).collect();
        let mut out = vec![0u64; rank - lo - merged.len()];
        merge(&mut slices, &mut Room::new(tas.allocator()), &mut out).unwrap();
        merged.extend(out);
        from = to;
    }
    assert_eq!(
        merged,
        expected[lo..],
        "{name} {count} in {k} runs from {lo}"
    );
}

#[test]
fn runs_sort_and_merge_as_their_entries_compare() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for count in [
        0, 1, 2, 3, 4, 5, 6, 20, 47, 48, 49, 63, 64, 65, 66, 129, 255, 256, 257, 1_000, 4_095,
        4_096, 4_097, 20_000,
    ] {
        for (name, keys) in shapes(&mut rng, count) {
            let keyed = keys.iter().zip(0..);
            let one: Vec<_> = keyed
                .clone()
                .map(|(&key, row)| Fixed { words: [key], row })
                .collect();
            check(&mut rng, name, &one);
            let words = |key: u64, at: usize| if at.is_multiple_of(2) { key >> 33 } else { key };
            let two: Vec<_> = keyed
                .clone()
                .map(|(&key, row)| Fixed { words: [words(key, 0), key], row })
                .collect();
            check(&mut rng, name, &two);
            let four: Vec<_> = keyed
                .map(|(&key, row)| Fixed { words: [3, words(key, 0), 1, key], row })
                .collect();
            check(&mut rng, name, &four);
            for prefix in [0, 5, 13, 16, 40] {
                let texts = Texts::new(&keys, prefix);
                check(&mut rng, name, &texts.entries());
            }
            check(&mut rng, name, &Texts::digits(&keys).entries());
        }
    }
}

#[test]
fn long_runs_sort_and_merge_as_their_entries_compare() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for (name, keys) in shapes(&mut rng, 150_000) {
        let one = keys.iter().zip(0..);
        let one: Vec<_> = one.map(|(&key, row)| Fixed { words: [key], row }).collect();
        check_tier(&mut rng, name, &one, Tier::detect());
        let digits = Texts::digits(&keys);
        check_tier(&mut rng, name, &digits.entries(), Tier::detect());
    }
}

#[test]
fn keys_that_differ_late_sort_on_a_small_stack() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    // each key differs from the rest in another place, further on each time
    let steps = |at: usize| [vec![b'x'; at * PREFIX_BYTES], vec![b'y'; 1]].concat();
    let mut steps: Vec<_> = (0..1_500).map(steps).collect();
    steps.shuffle(&mut rng);
    let long = |at: usize| [vec![b'x'; 2_000_000], vec![b'y' + (at % 2) as u8; 1]].concat();
    let long: Vec<_> = (0..9).map(long).collect();
    let mut words = vec![[0; 4]; 300];
    (0..256).for_each(|bit| words[bit][bit / 64] = 1 << (bit % 64));
    words.shuffle(&mut rng);
    let sort = move || {
        check(&mut rng, "steps", &Texts::of(steps.into_iter()).entries());
        check(&mut rng, "long", &Texts::of(long.into_iter()).entries());
        let words = words.into_iter().zip(0..);
        let words: Vec<_> = words.map(|(words, row)| Fixed { words, row }).collect();
        check(&mut rng, "words", &words);
    };
    let thread = thread::Builder::new().stack_size(1 << 19);
    thread.spawn(sort).unwrap().join().unwrap();
}

#[test]
fn with_little_memory_left_a_run_sorts_in_place_and_a_merge_takes_shorter_blocks() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let entries = (0..10_000).map(|row| Fixed { words: [rng.random_range(0..5_000)], row });
    let mut entries: Vec<Fixed<1>> = entries.collect();
    let mut expected = entries.clone();
    expected.sort_by(order);
    let tas = TestAllocatorState::new();
    tas.set_mem_rss_limit(5_000);

    let mut run = entries.clone();
    let mut scratch = Scratch::new(tas.allocator(), Tier::detect());
    sort_run(&mut run, &mut scratch, true, KeyOrder::Unknown);
    assert_eq!(run, expected);
    assert!(take_last_alloc_error().is_none());

    entries.chunks_mut(2_500).for_each(|run| run.sort_by(order));
    let runs = || -> Vec<&[Fixed<1>]> { entries.chunks(2_500).collect() };
    let mut merged = vec![Fixed::default(); 10_000];
    merge(&mut runs(), &mut Room::new(tas.allocator()), &mut merged).unwrap();
    assert_eq!(merged, expected);
    assert!(take_last_alloc_error().is_none());

    tas.set_mem_rss_limit(200);
    let mut merged = vec![7u64; 10_000];
    assert!(merge(&mut runs(), &mut Room::new(tas.allocator()), &mut merged).is_err());
    assert!(merged.iter().all(|&row| row == 7));
}

#[test]
fn the_bits_of_a_key_start_anywhere() {
    let bytes: Vec<u8> = (1..=40).collect();
    let text = Texts::of([bytes.clone()].into_iter());
    let entry = text.entries()[0];
    let word = |at: usize| u64::from_be_bytes(bytes[at..at + 8].try_into().unwrap());
    let fixed = Fixed { words: [word(0), word(8)], row: 0 };
    for bit in 0..128 {
        let expected_fixed = (0..64).fold(0, |bits, at| {
            let at = bit + at;
            let is_set = at < 128 && bytes[at / 8] >> (7 - at % 8) & 1 == 1;
            bits << 1 | is_set as u64
        });
        assert_eq!(fixed.bits_from(bit), expected_fixed, "fixed bit {bit}");
    }
    // Variable pulls tail bits seamlessly across prefix (0..64), boundary (64..128), and tail (128..320)
    // including every bit alignment `offset % 8` in `0..8`.
    for bit in 0..=bytes.len() * 8 {
        let expected_var = (0..64).fold(0, |bits, at| {
            let at = bit + at;
            let is_set = at < bytes.len() * 8 && bytes[at / 8] >> (7 - at % 8) & 1 == 1;
            bits << 1 | is_set as u64
        });
        assert_eq!(entry.bits_from(bit), expected_var, "variable bit {bit}");
    }
    // Also verify short inline Variable (<= 16 bytes, no tail) zero-fills past its end.
    let short_bytes: Vec<u8> = (1..=12).collect();
    let short_text = Texts::of([short_bytes.clone()].into_iter());
    let short_entry = short_text.entries()[0];
    for bit in 0..=160 {
        let expected_short = (0..64).fold(0, |bits, at| {
            let at = bit + at;
            let is_set = at < short_bytes.len() * 8 && short_bytes[at / 8] >> (7 - at % 8) & 1 == 1;
            bits << 1 | is_set as u64
        });
        assert_eq!(
            short_entry.bits_from(bit),
            expected_short,
            "short variable bit {bit}"
        );
    }
    let mut other = bytes.clone();
    other[30] ^= 1;
    let other = Texts::of([other].into_iter());
    assert_eq!(entry.common_bits(&other.entries()[0]), 247);
    assert_eq!(entry.common_bits(&entry), 320);
}

/// Sorts the rows of `entries` in cuts of up to `most` rows, at once and in steps, and checks that
/// the cuts, one after the other, have them in order.
fn check_in_place<E: Entry>(name: &str, mut entries: Vec<E>, rng: &mut StdRng, most: usize) {
    entries.shuffle(rng);
    let row_and_key = |a: &E, b: &E| a.compare_from(b, 0).then(a.row().cmp(&b.row()));
    let mut expected = entries.clone();
    expected.sort_by(row_and_key);
    let mut cuts = vec![];
    let mut rest = &mut entries[..];
    while !rest.is_empty() {
        let len = rng.random_range(1..=most).min(rest.len());
        let (cut, others) = rest.split_at_mut(len);
        cuts.push(Cut {
            entries: cut.as_mut_ptr(),
            len,
            key_order: KeyOrder::Unknown,
        });
        rest = others;
    }
    // the cuts of a range lie anywhere
    cuts.shuffle(rng);
    let rows = || -> Vec<u64> {
        // SAFETY: the cuts have the entries, and nobody else uses these, here and below.
        let entries = cuts.iter().flat_map(|cut| unsafe { cut.entries() });
        entries.map(E::row).collect()
    };
    let expected: Vec<u64> = expected.iter().map(E::row).collect();
    let shuffled: Vec<E> = cuts
        .iter()
        .flat_map(|cut| unsafe { cut.entries() }.to_vec())
        .collect();
    unsafe { sort_in_place(&cuts) };
    assert!(rows() == expected, "{name}, {most}");

    let mut rest = &shuffled[..];
    for cut in &cuts {
        let (own, others) = rest.split_at(cut.len);
        // SAFETY: as above.
        unsafe { std::slice::from_raw_parts_mut(cut.entries, cut.len) }.copy_from_slice(own);
        rest = others;
    }
    let tas = TestAllocatorState::new();
    let mut list = AcVec::new_in(tas.allocator());
    list.extend(cuts.iter().copied()).unwrap();
    let mut sort = InPlace::new(list).unwrap();
    let mut steps = 0;
    while !sort.is_done() {
        unsafe { sort.go_on() }.unwrap();
        steps += 1;
        // a query that ends here still has all rows
        let mut rows = rows();
        rows.sort_unstable();
        assert!(
            rows.iter().copied().eq(0..expected.len() as u64),
            "{name}, {most}"
        );
    }
    assert!(rows() == expected, "{name}, {most}");
    assert!(
        steps >= expected.len().div_ceil(SORTED_ROWS),
        "{name}, {most}: {steps}"
    );
}

#[test]
fn no_keys_mislead_the_sample_of_a_sort_in_place() {
    const ROWS: usize = 31_000;
    // the lowest keys lie where a sample of rows at the same distance takes them, wherever it
    // starts in the first ten
    let key = |row: usize| (row % 1_000 >= 10) as u64 * 1_000_000 + row as u64;
    let mut entries: Vec<Fixed<1>> = (0..ROWS)
        .map(|row| Fixed { words: [key(row)], row: row as u64 })
        .collect();
    for len in [700, ROWS] {
        let cuts: Vec<Cut<Fixed<1>>> = entries
            .chunks_mut(len)
            .map(|cut| Cut {
                entries: cut.as_mut_ptr(),
                len: cut.len(),
                key_order: KeyOrder::Unknown,
            })
            .collect();
        let pivot = pivot(&cuts, &Stretch::of(&cuts));
        let below = entries.iter().filter(|entry| entry.words < pivot.words);
        let below = below.count();
        assert!((ROWS / 10..ROWS / 10 * 9).contains(&below), "{below}");
    }
}

#[test]
fn rows_of_many_cuts_sort_in_place() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for count in [1, 2, 3, 31, 32, 200, 9_000] {
        for (name, keys) in shapes(&mut rng, count) {
            let entry =
                |(row, &key): (usize, &u64)| Fixed { words: [key >> 40, key], row: row as u64 };
            let entries: Vec<Fixed<2>> = keys.iter().enumerate().map(entry).collect();
            for most in [1, 7, 300, 20_000] {
                check_in_place(name, entries.clone(), &mut rng, most);
            }
            check_in_place(name, Texts::new(&keys, 14).entries(), &mut rng, 50);
        }
    }
}

/// Regression test for C2: 3-way Dutch National Flag partitioning terminates on all-duplicate
/// `(key, row)` entries across multiple cuts for both `sort_in_place` and stepped `InPlace`.
#[test]
fn in_place_terminates_on_duplicate_entries() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    for total in [2usize, 17, 128, SORTED_ROWS + 500] {
        // 1) 100% identical `(key, row)` across multiple cuts (`Fixed<1>`).
        let mut entries = vec![Fixed { words: [42], row: 7 }; total];
        let cut_len = (total / 4).max(1);
        let mut cuts = AcVec::new_in(allocator.clone());
        for chunk in entries.chunks_mut(cut_len) {
            cuts.push(Cut {
                entries: chunk.as_mut_ptr(),
                len: chunk.len(),
                key_order: KeyOrder::Unknown,
            })
            .unwrap();
        }
        // SAFETY: `entries` is uniquely owned here.
        unsafe { sort_in_place(&cuts) };
        assert!(entries.iter().all(|e| e.words == [42] && e.row == 7));

        let mut in_place = InPlace::new(cuts).unwrap();
        let mut steps = 0;
        while !in_place.is_done() {
            // SAFETY: `entries` is uniquely owned here.
            unsafe { in_place.go_on() }.unwrap();
            steps += 1;
            assert!(steps < 10_000, "InPlace did not terminate on duplicates");
        }
        drop(in_place);
        assert!(entries.iter().all(|e| e.words == [42] && e.row == 7));
    }

    // 2) Mixed 90% identical `(key, row)` + 10% smaller and larger entries across cuts.
    let total = SORTED_ROWS + 300;
    let mut mixed: Vec<Fixed<2>> = (0..total)
        .map(|i| match i % 20 {
            0 => Fixed { words: [10, 1], row: 1 },
            1 => Fixed { words: [99, 9], row: 9 },
            _ => Fixed { words: [50, 5], row: 5 },
        })
        .collect();
    let mut expected = mixed.clone();
    expected.sort_by(crate::kernel::sort::run::order_of);
    let mut cuts = AcVec::new_in(allocator.clone());
    for chunk in mixed.chunks_mut(61) {
        cuts.push(Cut {
            entries: chunk.as_mut_ptr(),
            len: chunk.len(),
            key_order: KeyOrder::Unknown,
        })
        .unwrap();
    }
    let mut in_place = InPlace::new(cuts).unwrap();
    while !in_place.is_done() {
        // SAFETY: `mixed` is uniquely owned here.
        unsafe { in_place.go_on() }.unwrap();
    }
    drop(in_place);
    assert_eq!(mixed, expected);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Regression test for H4: merging and sorting `Variable` keys sharing 8-20 byte prefixes.
#[test]
fn variable_shared_prefix_merge_and_sort() {
    let tas = TestAllocatorState::new();
    let mut rng = StdRng::seed_from_u64(test_seed());
    for prefix_len in [8usize, 12, 16, 20] {
        let prefix = vec![b'A'; prefix_len];
        let mut strings: Vec<Vec<u8>> = (0..256u32)
            .map(|i| {
                let mut s = prefix.clone();
                // Differ right after the shared prefix at arbitrary bit offsets.
                s.push(b'a' + (i % 16) as u8);
                s.push(b'0' + ((i / 16) % 16) as u8);
                s.extend_from_slice(b"-tail-suffix");
                s
            })
            .collect();
        strings.shuffle(&mut rng);
        let texts = Texts::of(strings.into_iter());
        let entries = texts.entries();
        let mut expected = entries.clone();
        expected.sort_by(crate::kernel::sort::run::order_of);

        // Split into 4 sorted runs and merge (exercises `common_bits` + `Variable::bits_from`).
        let mut runs_owned: Vec<Vec<Variable>> = entries.chunks(64).map(|c| c.to_vec()).collect();
        for run in &mut runs_owned {
            run.sort_by(crate::kernel::sort::run::order_of);
        }
        let mut run_slices: Vec<&[Variable]> = runs_owned.iter().map(Vec::as_slice).collect();
        let mut merged = vec![Variable::default(); entries.len()];
        let mut room = Room::new(tas.allocator());
        merge(&mut run_slices, &mut room, &mut merged).unwrap();
        assert_eq!(merged, expected, "prefix_len {prefix_len}");

        // Also sort in one run (exercises `sort_run` + `sort_tails`).
        let mut run = entries;
        let mut scratch = Scratch::new(tas.allocator(), Tier::detect());
        sort_run(&mut run, &mut scratch, false, KeyOrder::Unknown);
        assert_eq!(run, expected, "sort_run prefix_len {prefix_len}");
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Regression test for C4: `merge` returns an error (no panic, no infinite loop) on unsorted runs.
#[test]
fn merge_unsorted_runs_does_not_panic_or_hang() {
    let tas = TestAllocatorState::new();
    // Run 0 has a large first entry and a small tail so `last` is below all heads -> `count == 0`.
    let r0 = [
        Fixed { words: [100], row: 0 },
        Fixed { words: [1], row: 1 },
        Fixed { words: [100], row: 2 },
        Fixed { words: [0], row: 3 },
    ];
    let r1 = [
        Fixed { words: [50], row: 4 },
        Fixed { words: [51], row: 5 },
        Fixed { words: [52], row: 6 },
        Fixed { words: [53], row: 7 },
    ];
    let mut runs: [&[Fixed<1>]; 2] = [&r0, &r1];
    let mut out = vec![Fixed::default(); r0.len() + r1.len()];
    let mut room = Room::new(tas.allocator());
    let res = merge(&mut runs, &mut room, &mut out);
    // Must either fail cleanly with InvalidArgument or finish without panicking or hanging.
    if let Err(err) = res {
        assert!(err.message().contains("unsorted"), "{}", err.message());
    }
    drop(room);
    assert_eq!(tas.rss_mem_used(), 0);
}
