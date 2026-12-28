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

//! The ranges of keys, which samples that tell little of the keys must not put out of order.

use crate::allocator::TestAllocatorState;
use crate::kernel::simd::{Isa, Tier};
use crate::kernel::sort::entry::{Entry, Fixed, Variable};
use crate::kernel::sort::ranges::Ranges;
use crate::kernel::sort::tests::kernels::{shapes, Texts};
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};
use std::cmp::Ordering;
use std::ops::Range;

/// Cuts keys into ranges by some of them, or by those of other data, and checks for all that the
/// numbers of the ranges rise with the keys, and that equal keys share a range.
fn check<E: Entry>(name: &str, sample: &[E], keys: &[E], rows: usize) {
    let tas = TestAllocatorState::new();
    let by_key = |a: &E, b: &E| a.compare_from(b, 0);
    let (mut sample, mut keys) = (sample.to_vec(), [sample, keys].concat());
    sample.sort_by(by_key);
    keys.sort_by(by_key);
    let ranges = Ranges::new(&sample, rows, &tas.allocator()).unwrap();
    let mut found = vec![];
    for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
        found = vec![u16::MAX; keys.len()];
        ranges.find(tier, &keys, &mut found);
        for (key, &range) in keys.iter().zip(&found) {
            assert_eq!(
                ranges.of(key),
                range as usize,
                "{name}, {}",
                tier.isa().name()
            );
        }
    }
    for (keys, found) in keys.windows(2).zip(found.windows(2)) {
        match by_key(&keys[0], &keys[1]) {
            Ordering::Equal => assert_eq!(found[0], found[1], "{name}, {rows}"),
            _ => {
                assert!(found[0] <= found[1], "{name}, {rows}, {found:?}");
                let is_one = found[0] == found[1] && ranges.has_one_key(found[0] as usize);
                assert!(!is_one, "{name}, {rows}");
            }
        }
    }
    let last = found.last().map_or(0, |&range| range as usize);
    assert!(last < ranges.count());
    // no range takes many more rows of the sample than it should, but for one key and for keys
    // that share the slots of all nodes
    let mut counts = vec![0; ranges.count()];
    sample.iter().for_each(|key| counts[ranges.of(key)] += 1);
    for (range, &count) in counts.iter().enumerate() {
        assert!(
            ranges.has_one_key(range) || 2 * count <= 3 * rows + 1,
            "{name}: {count} of {rows}"
        );
    }
}

/// `keys`, their neighbours, and the ends of all numbers.
fn with_neighbours(keys: &[u64]) -> Vec<u64> {
    let near = |&key: &u64| [key.wrapping_sub(1), key, key.wrapping_add(1), key ^ 1 << 63];
    let ends = [0, 1, 1 << 63, u64::MAX - 1, u64::MAX];
    keys.iter().flat_map(near).chain(ends).collect()
}

#[test]
fn any_sample_gives_ranges_in_order() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for count in [1, 2, 3, 10, 70, 300, 2_000] {
        let samples = shapes(&mut rng, count);
        for (name, sample) in &samples {
            let (other, others) = &samples[rng.random_range(0..samples.len())];
            let name = &format!("{name} for {other}");
            let keys = [with_neighbours(sample), with_neighbours(others)].concat();
            let one = |keys: &[u64]| -> Vec<Fixed<1>> {
                keys.iter()
                    .map(|&key| Fixed { words: [key], row: 0 })
                    .collect()
            };
            let three = |keys: &[u64]| -> Vec<Fixed<3>> {
                let words = |key: u64| [key >> 50, 7, key];
                keys.iter()
                    .map(|&key| Fixed { words: words(key), row: 0 })
                    .collect()
            };
            for rows in [1, 3, 32, 500, 5_000] {
                check(name, &one(sample), &one(&keys), rows);
                check(name, &three(sample), &three(&keys), rows);
            }
            for prefix in [0, 3, 16, 25] {
                let (sample, keys) = (Texts::new(sample, prefix), Texts::new(&keys, prefix));
                let others = Texts::digits(others);
                let (sample, mut keys) = (sample.entries(), keys.entries());
                keys.extend(others.entries());
                check::<Variable>(name, &sample, &keys, [1, 32][prefix % 2]);
            }
        }
    }
}

#[test]
fn the_keys_beside_a_heavy_one_are_ranges_too() {
    let check_counts = |name: &str, counts: &[(u64, usize)]| {
        let keys = counts.iter().flat_map(|&(key, count)| vec![key; count]);
        let keys: Vec<_> = keys.map(|key| Fixed { words: [key], row: 0 }).collect();
        check(name, &keys, &[], 32);
    };
    // the slot of the lowest keys has those of a heavy key and some after it, which go on in
    // the slots of the others
    let few = [16, 13, 5, 8, 9, 8, 11];
    check_counts(
        "after",
        &[0, 1, 2, 3, 4, 5, 6].map(|at| (at << 50, few[at as usize])),
    );
    // so many keys share the slot of a heavy one that they are many ranges
    let far = (0..100).map(|at| (1 << 40 | at, 1));
    let near = |keys: Range<u64>| keys.map(|key| (key, 1));
    let before: Vec<_> = near(0..250)
        .chain([(250, 400)])
        .chain(far.clone())
        .collect();
    check_counts("many before", &before);
    let after: Vec<_> = [(0, 400)]
        .into_iter()
        .chain(near(1..251))
        .chain(far)
        .collect();
    check_counts("many after", &after);
}

#[test]
fn a_heavy_key_is_a_range_of_its_own() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    // every other row has one of three keys, one of them the next number to another
    let heavy = [500, 1 << 40, (1 << 40) + 1];
    let key = |at: usize, rng: &mut StdRng| match at % 2 {
        0 => heavy[at / 2 % 3],
        _ => rng.random_range(0..1 << 41),
    };
    let mut keys: Vec<u64> = (0..3_200).map(|at| key(at, &mut rng)).collect();
    keys.sort_unstable();
    let entries: Vec<_> = keys
        .iter()
        .map(|&key| Fixed { words: [key], row: 0 })
        .collect();
    let ranges = Ranges::new(&entries, 32, &tas.allocator()).unwrap();
    for key in heavy {
        assert!(ranges.has_one_key(ranges.of(&Fixed { words: [key], row: 0 })));
    }
    // so are all of a few
    let few: Vec<_> = (0..320)
        .map(|at| Fixed { words: [at / 32 * 1_000], row: 0 })
        .collect();
    let ranges = Ranges::new(&few, 32, &tas.allocator()).unwrap();
    for at in 0..10 {
        assert!(ranges.has_one_key(ranges.of(&few[at * 32])));
    }
}

/// Regression test for M2: `Ranges::find` stays on SIMD `find_by_word` for `Variable` keys with
/// pivots (e.g. >25% NULLs / repeated long strings) and matches `Ranges::of` for every key.
#[test]
fn variable_ranges_find_matches_of_with_pivots() {
    let tas = TestAllocatorState::new();
    let mut rng = StdRng::seed_from_u64(test_seed());
    let mut strings: Vec<Vec<u8>> = Vec::with_capacity(1_024);
    for i in 0..1_024usize {
        if i % 4 == 0 {
            // Heavy short NULL-like sentinel prefix.
            strings.push(vec![0u8]);
        } else if i % 4 == 1 {
            // Heavy repeated long string (> 16 bytes with tail).
            strings.push(b"heavy-pivot-string-with-a-long-tail-value".to_vec());
        } else {
            let b0 = rng.random_range(b'a'..=b'z');
            let b1 = rng.random_range(b'a'..=b'z');
            let mut s =
                format!("{}{}-unique-{:06}-tail-payload", b0 as char, b1 as char, i).into_bytes();
            if i % 3 == 0 {
                s.truncate(10); // Mix inline <= 16B and tail > 16B entries.
            }
            strings.push(s);
        }
    }
    let texts = Texts::of(strings.into_iter());
    let mut sample = texts.entries();
    sample.sort_by(crate::kernel::sort::run::order_of);
    let ranges = Ranges::new(&sample, 32, &tas.allocator()).unwrap();
    // Test across lengths including non-multiples of STEP (8).
    let mut shuffled = sample.clone();
    shuffled.shuffle(&mut rng);
    for len in [0usize, 1, 7, 8, 9, 15, 16, 17, shuffled.len()] {
        let slice = &shuffled[..len];
        let mut found = vec![u16::MAX; len];
        ranges.find(Tier::detect(), slice, &mut found);
        for (at, (entry, &got)) in slice.iter().zip(&found).enumerate() {
            let expected = ranges.of(entry) as u16;
            assert_eq!(got, expected, "len {len} at {at}");
        }
    }
    drop((ranges, texts));
    assert_eq!(tas.rss_mem_used(), 0);
}
