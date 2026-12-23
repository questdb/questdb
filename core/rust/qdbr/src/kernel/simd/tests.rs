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

//! Every tier this CPU runs must match the scalar oracle bit for bit.

use super::*;
use crate::kernel::hash::hash_word;
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

/// The tiers under test: every supported tier but the oracle itself.
fn tiers() -> Vec<Tier> {
    let tiers: Vec<Tier> = Isa::ALL
        .iter()
        .filter(|&&isa| isa != Isa::Scalar && isa.is_supported())
        .map(|&isa| Tier::new(isa).unwrap())
        .collect();
    println!(
        "tiers: {:?}",
        tiers.iter().map(|t| t.isa().name()).collect::<Vec<_>>()
    );
    assert!(!tiers.is_empty());
    tiers
}

/// Declares a task that runs one primitive on a tier, through `dispatch` as
/// the kernels do.
macro_rules! simd_task {
    ($name:ident, $out:ty, |$simd:ident, $($arg:ident : $ty:ty),*| $body:expr) => {
        struct $name<'a> {
            $($arg: $ty,)*
            _life: std::marker::PhantomData<&'a ()>,
        }
        impl SimdTask for $name<'_> {
            type Output = $out;
            fn run<S: Simd>(self, $simd: S) -> $out {
                let Self { $($arg,)* .. } = self;
                $body
            }
        }
    };
}

simd_task!(
    HashTask,
    [u64; CHUNK],
    |simd, words: &'a Words, len: usize| {
        let mut hashes = [0u64; CHUNK];
        simd.hash_words(words, &mut hashes, len);
        hashes
    }
);

simd_task!(
    RangeTask,
    KeyRange,
    |simd, words: &'a Words, len: usize, sentinel: i64, start: KeyRange| {
        let mut range = start;
        simd.fold_range(words, len, sentinel, &mut range);
        range
    }
);

simd_task!(
    ContainsTask,
    (bool, bool),
    |simd, tuples64: &'a [u8], tuples32: &'a [u8], begin: usize, end: usize, key: u64| {
        (
            simd.contains_u64(tuples64, begin, end, key),
            simd.contains_u32(tuples32, begin, end, key as u32),
        )
    }
);

simd_task!(
    FindTask,
    (usize, usize),
    |simd, tuples64: &'a [u8], tuples32: &'a [u8], begin: usize, end: usize, key: u64| {
        (
            simd.find_u64(tuples64, begin, end, key),
            simd.find_u32(tuples32, begin, end, key as u32),
        )
    }
);

simd_task!(
    CompressTask,
    usize,
    |simd, mask: &'a RowMask, base: usize, out: &'a mut [i32], written: usize| {
        simd.compress(mask, base, out, written)
    }
);

simd_task!(ShuffleTask, u8x16, |simd, table: u8x16, indexes: u8x16| {
    simd.shuffle(table, indexes)
});

/// Random words with the structure real keys have: small, negative,
/// sentinel, extreme and sign-extended narrow values.
fn random_words(rng: &mut StdRng, sentinel: i64) -> Words {
    let mut words = Words::new();
    for word in words.0.iter_mut() {
        *word = match rng.random_range(0..8) {
            0 => sentinel as u64,
            1 => i64::MAX as u64,
            2 => (i64::MIN + 1) as u64,
            3 => rng.random_range(-1000i64..1000) as u64,
            4 => rng.random::<i32>() as i64 as u64,
            5 => rng.random::<i8>() as i64 as u64,
            _ => rng.random(),
        };
    }
    words
}

const LENGTHS: [usize; 11] = [0, 1, 2, 3, 7, 8, 9, 63, 64, 255, 256];

#[test]
fn hash_words_matches_the_word_hash() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for tier in tiers() {
        for len in LENGTHS {
            let mut words = random_words(&mut rng, i64::MIN);
            words.pad(len);
            let hashes = dispatch(
                tier,
                HashTask { words: &words, len, _life: Default::default() },
            );
            for i in 0..len {
                assert_eq!(
                    hashes[i],
                    hash_word(words.0[i]),
                    "{}: len {len}, row {i}, word {:#x}",
                    tier.isa().name(),
                    words.0[i]
                );
            }
        }
    }
}

#[test]
fn fold_range_matches_the_oracle() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let oracle = Tier::new(Isa::Scalar).unwrap();
    for tier in tiers() {
        for width in [1, 2, 4, 8] {
            let sentinel = i64::MIN >> (64 - 8 * width);
            for len in LENGTHS {
                for start in [
                    KeyRange::EMPTY,
                    KeyRange { min: -5, max: 5, has_sentinel: false },
                    KeyRange { min: 0, max: 0, has_sentinel: true },
                ] {
                    let mut words = random_words(&mut rng, sentinel);
                    words.pad(len);
                    let task = || RangeTask {
                        words: &words,
                        len,
                        sentinel,
                        start,
                        _life: Default::default(),
                    };
                    let expected = dispatch(oracle, task());
                    let actual = dispatch(tier, task());
                    assert_eq!(
                        actual,
                        expected,
                        "{}: len {len}, width {width}",
                        tier.isa().name()
                    );
                }
            }
        }
    }
}

#[test]
fn fold_range_ignores_sentinels() {
    let oracle = Tier::new(Isa::Scalar).unwrap();
    for tier in tiers().into_iter().chain([oracle]) {
        // Only sentinels: the range stays empty, the flag goes up.
        let mut words = Words::new();
        words.0.fill(i32::MIN as i64 as u64);
        let range = dispatch(
            tier,
            RangeTask {
                words: &words,
                len: 5,
                sentinel: i32::MIN as i64,
                start: KeyRange::EMPTY,
                _life: Default::default(),
            },
        );
        assert_eq!(
            range,
            KeyRange { min: i64::MAX, max: i64::MIN, has_sentinel: true }
        );
        assert!(range.is_empty());
        // The smallest and largest real values of LONG.
        words.0[0] = (i64::MIN + 1) as u64;
        words.0[1] = i64::MIN as u64;
        words.0[2] = i64::MAX as u64;
        words.pad(3);
        let range = dispatch(
            tier,
            RangeTask {
                words: &words,
                len: 3,
                sentinel: i64::MIN,
                start: KeyRange::EMPTY,
                _life: Default::default(),
            },
        );
        assert_eq!(
            range,
            KeyRange {
                min: i64::MIN + 1,
                max: i64::MAX,
                has_sentinel: true
            }
        );
    }
}

#[test]
fn contains_matches_the_oracle() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let oracle = Tier::new(Isa::Scalar).unwrap();
    for tier in tiers() {
        for count in [0usize, 1, 3, 4, 5, 8, 17, 40] {
            // Keys from a small domain, so ranges hold repeats and keys
            // outside a range often equal keys inside another. No key is
            // zero, like the padding.
            let keys: Vec<u64> = (0..count)
                .map(|_| rng.random_range(1..20u64) << 31 | 1)
                .collect();
            let mut tuples64: Vec<u8> = keys.iter().flat_map(|k| k.to_le_bytes()).collect();
            tuples64.resize(tuples64.len() + TUPLE_PADDING, 0);
            let mut tuples32: Vec<u8> = keys
                .iter()
                .flat_map(|&k| (k as u32 ^ (k >> 31) as u32).to_le_bytes())
                .collect();
            tuples32.resize(tuples32.len() + TUPLE_PADDING, 0);
            for begin in 0..=count {
                for end in begin..=count.min(begin + 20) {
                    let mut probes = vec![0u64, rng.random(), 1 << 31 | 1];
                    probes.extend(keys.iter().copied());
                    for key in probes {
                        let key32 = key as u32 ^ (key >> 31) as u32;
                        let task = |key| ContainsTask {
                            tuples64: &tuples64,
                            tuples32: &tuples32,
                            begin,
                            end,
                            key,
                            _life: Default::default(),
                        };
                        let expected = dispatch(oracle, task(key));
                        let expected32 = dispatch(oracle, task(key32 as u64)).1;
                        assert_eq!(
                            dispatch(tier, task(key)).0,
                            expected.0,
                            "{}: u64 key {key:#x} in {begin}..{end} of {count}",
                            tier.isa().name()
                        );
                        assert_eq!(
                            dispatch(tier, task(key32 as u64)).1,
                            expected32,
                            "{}: u32 key {key32:#x} in {begin}..{end} of {count}",
                            tier.isa().name()
                        );
                    }
                }
            }
        }
    }
}

/// Expected index from a plain scan: the first of tuples `begin..end` equal
/// to `key`, or `end`.
fn first_match<T: PartialEq>(tuples: &[T], begin: usize, end: usize, key: T) -> usize {
    (begin..end).find(|&i| tuples[i] == key).unwrap_or(end)
}

#[test]
fn find_matches_a_plain_scan() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let oracle = Tier::new(Isa::Scalar).unwrap();
    for tier in tiers().into_iter().chain([oracle]) {
        for count in [0usize, 1, 3, 4, 5, 8, 9, 17, 40] {
            // Keys from a small domain, so ranges hold repeats and keys
            // outside a range often equal keys inside another. No key is
            // zero, like the padding.
            let keys: Vec<u64> = (0..count)
                .map(|_| rng.random_range(1..20u64) << 31 | 1)
                .collect();
            let keys32: Vec<u32> = keys.iter().map(|&k| k as u32 ^ (k >> 31) as u32).collect();
            let mut tuples64: Vec<u8> = keys.iter().flat_map(|k| k.to_le_bytes()).collect();
            tuples64.resize(tuples64.len() + TUPLE_PADDING, 0);
            let mut tuples32: Vec<u8> = keys32.iter().flat_map(|k| k.to_le_bytes()).collect();
            tuples32.resize(tuples32.len() + TUPLE_PADDING, 0);
            for begin in 0..=count {
                for end in begin..=count.min(begin + 20) {
                    let mut probes = vec![0u64, rng.random(), 1 << 31 | 1];
                    probes.extend(keys.iter().copied());
                    for key in probes {
                        let key32 = key as u32 ^ (key >> 31) as u32;
                        let task = |key| FindTask {
                            tuples64: &tuples64,
                            tuples32: &tuples32,
                            begin,
                            end,
                            key,
                            _life: Default::default(),
                        };
                        assert_eq!(
                            dispatch(tier, task(key)).0,
                            first_match(&keys, begin, end, key),
                            "{}: u64 key {key:#x} in {begin}..{end} of {count}",
                            tier.isa().name()
                        );
                        assert_eq!(
                            dispatch(tier, task(key32 as u64)).1,
                            first_match(&keys32, begin, end, key32),
                            "{}: u32 key {key32:#x} in {begin}..{end} of {count}",
                            tier.isa().name()
                        );
                    }
                }
            }
        }
    }
}

struct WindowTask;

impl SimdTask for WindowTask {
    type Output = (usize, usize);

    fn run<S: Simd>(self, _simd: S) -> (usize, usize) {
        (S::U64_WINDOW, S::U32_WINDOW)
    }
}

/// A window never reads past the padding of the last tuple.
#[test]
fn windows_fit_the_padding() {
    for tier in tiers().into_iter().chain([Tier::new(Isa::Scalar).unwrap()]) {
        let (u64_window, u32_window) = dispatch(tier, WindowTask);
        assert!(
            (8..=TUPLE_PADDING + 8).contains(&u64_window),
            "{u64_window}"
        );
        assert!(
            (4..=TUPLE_PADDING + 4).contains(&u32_window),
            "{u32_window}"
        );
    }
}

#[test]
fn contains_never_matches_padding_or_neighbours() {
    // Tuples [5, 0, 7] and padding zeros: key 0 is only in slot 1..2.
    let mut tuples64: Vec<u8> = [5u64, 0, 7].iter().flat_map(|k| k.to_le_bytes()).collect();
    tuples64.resize(tuples64.len() + TUPLE_PADDING, 0);
    let mut tuples32: Vec<u8> = [5u32, 0, 7].iter().flat_map(|k| k.to_le_bytes()).collect();
    tuples32.resize(tuples32.len() + TUPLE_PADDING, 0);
    let oracle = Tier::new(Isa::Scalar).unwrap();
    for tier in tiers().into_iter().chain([oracle]) {
        let run = |begin, end, key| {
            dispatch(
                tier,
                ContainsTask {
                    tuples64: &tuples64,
                    tuples32: &tuples32,
                    begin,
                    end,
                    key,
                    _life: Default::default(),
                },
            )
        };
        assert_eq!(run(0, 1, 0), (false, false), "{}", tier.isa().name());
        assert_eq!(run(2, 3, 0), (false, false), "{}", tier.isa().name());
        assert_eq!(run(1, 2, 0), (true, true), "{}", tier.isa().name());
        assert_eq!(run(0, 3, 7), (true, true), "{}", tier.isa().name());
        assert_eq!(run(0, 2, 7), (false, false), "{}", tier.isa().name());
        assert_eq!(run(1, 3, 5), (false, false), "{}", tier.isa().name());
        assert_eq!(run(3, 3, 0), (false, false), "{}", tier.isa().name());
        // A range past the tuples' end finds nothing and reads nothing past
        // the slice.
        assert_eq!(run(100, 104, 0), (false, false), "{}", tier.isa().name());
    }
}

#[test]
fn find_never_matches_padding_or_neighbours() {
    // Tuples [5, 0, 7, 0, 0] and padding zeros: key 0 is in slots 1, 3, 4.
    let values = [5u64, 0, 7, 0, 0];
    let mut tuples64: Vec<u8> = values.iter().flat_map(|k| k.to_le_bytes()).collect();
    tuples64.resize(tuples64.len() + TUPLE_PADDING, 0);
    let mut tuples32: Vec<u8> = values
        .iter()
        .flat_map(|&k| (k as u32).to_le_bytes())
        .collect();
    tuples32.resize(tuples32.len() + TUPLE_PADDING, 0);
    let oracle = Tier::new(Isa::Scalar).unwrap();
    for tier in tiers().into_iter().chain([oracle]) {
        let run = |begin, end, key| {
            dispatch(
                tier,
                FindTask {
                    tuples64: &tuples64,
                    tuples32: &tuples32,
                    begin,
                    end,
                    key,
                    _life: Default::default(),
                },
            )
        };
        let name = tier.isa().name();
        assert_eq!(run(0, 1, 0), (1, 1), "{name}");
        assert_eq!(run(2, 3, 0), (3, 3), "{name}");
        assert_eq!(run(1, 2, 0), (1, 1), "{name}");
        assert_eq!(run(0, 3, 7), (2, 2), "{name}");
        assert_eq!(run(0, 2, 7), (2, 2), "{name}");
        assert_eq!(run(1, 3, 5), (3, 3), "{name}");
        assert_eq!(run(3, 3, 0), (3, 3), "{name}");
        // Repeated keys: each call finds the first match from `begin` on.
        assert_eq!(run(2, 5, 0), (3, 3), "{name}");
        assert_eq!(run(4, 5, 0), (4, 4), "{name}");
        // An empty or reversed range finds nothing.
        assert_eq!(run(4, 2, 0), (2, 2), "{name}");
        // A range past the tuples' end finds nothing and reads nothing past
        // the slice.
        assert_eq!(run(100, 104, 0), (104, 104), "{name}");
    }
}

/// Masks of every density, and the patterns at byte and word edges.
fn masks(rng: &mut StdRng) -> Vec<RowMask> {
    let mut masks = vec![
        [0; MASK_WORDS],
        [u64::MAX; MASK_WORDS],
        [1, 0, 0, 1 << 63],
        [0x8000_0000_0000_0001; MASK_WORDS],
        [0xFF00_FF00_FF00_FF00, 0, u64::MAX, 0x0101_0101_0101_0101],
        rows_below(1),
        rows_below(255),
    ];
    for density in [1, 8, 32, 56, 63] {
        let mut mask = [0u64; MASK_WORDS];
        for row in 0..CHUNK {
            if rng.random_range(0..64) < density {
                mask[row / 64] |= 1 << (row % 64);
            }
        }
        masks.push(mask);
    }
    masks
}

#[test]
fn compress_matches_the_oracle_at_buffer_edges() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for tier in tiers().into_iter().chain([Tier::new(Isa::Scalar).unwrap()]) {
        for mask in masks(&mut rng) {
            let expected_rows: Vec<usize> = (0..CHUNK)
                .filter(|&r| mask[r / 64] >> (r % 64) & 1 == 1)
                .collect();
            for base in [0usize, 256, 1 << 30] {
                for written in [0usize, 3, 250] {
                    // The exact room the contract promises, and some more.
                    for slack in [0usize, 1, 7, 8, 300] {
                        let size = written + expected_rows.len() + slack;
                        let mut out = vec![-7i32; size];
                        let end = dispatch(
                            tier,
                            CompressTask {
                                mask: &mask,
                                base,
                                out: &mut out,
                                written,
                                _life: Default::default(),
                            },
                        );
                        assert_eq!(end, written + expected_rows.len(), "{}", tier.isa().name());
                        assert!(
                            out[..written].iter().all(|&v| v == -7),
                            "{}",
                            tier.isa().name()
                        );
                        let rows: Vec<i32> =
                            expected_rows.iter().map(|&r| (base + r) as i32).collect();
                        assert_eq!(
                            &out[written..end],
                            rows.as_slice(),
                            "{}: base {base}, written {written}, slack {slack}",
                            tier.isa().name()
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn shuffle_takes_the_bytes_the_lanes_name() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for tier in tiers() {
        for _ in 0..1_000 {
            let table: [u8; 16] = rng.random();
            let indexes =
                rng.random::<[u8; 16]>()
                    .map(|index| if index < 128 { index % 16 } else { index });
            let shuffled = dispatch(
                tier,
                ShuffleTask {
                    table: table.into(),
                    indexes: indexes.into(),
                    _life: Default::default(),
                },
            );
            let expected = indexes.map(|index| *table.get(index as usize).unwrap_or(&0));
            assert_eq!(shuffled.to_array(), expected, "{}", tier.isa().name());
        }
    }
}

#[test]
fn unsupported_tier_is_an_error() {
    for &isa in Isa::ALL {
        match Tier::new(isa) {
            Ok(tier) => assert!(isa.is_supported() && tier.isa() == isa),
            Err(error) => {
                assert!(!isa.is_supported());
                assert_eq!(
                    error.message(),
                    format!(
                        "the CPU does not support the instruction set [isa={}]",
                        isa.name()
                    )
                );
            }
        }
        assert_eq!(Isa::from_name(isa.name()), Some(isa));
    }
    assert_eq!(Isa::from_name("mmx"), None);
    assert!(Isa::detect().is_supported());
    assert_ne!(Isa::detect(), Isa::Scalar);
    assert_eq!(Tier::detect().isa(), Isa::detect());
}

#[test]
fn compress_tables() {
    assert_eq!(COMPRESS8[0b1010_0100], [2, 5, 7, 0, 0, 0, 0, 0]);
    assert_eq!(COMPRESS8[0xFF], [0, 1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(COMPRESS8[0], [0; 8]);
    for (byte, &count) in COUNT8.iter().enumerate() {
        assert_eq!(count as u32, (byte as u32).count_ones());
    }
}

#[test]
fn set_bits_and_rows_below() {
    let mask = [1 | 1 << 63, 0, 0, 1 << 5];
    assert_eq!(SetBits::new(&mask).collect::<Vec<_>>(), vec![0, 63, 197]);
    assert_eq!(SetBits::new(&[0; MASK_WORDS]).count(), 0);
    assert_eq!(SetBits::new(&[u64::MAX; MASK_WORDS]).count(), CHUNK);
    assert_eq!(rows_below(0), [0; MASK_WORDS]);
    assert_eq!(rows_below(1), [1, 0, 0, 0]);
    assert_eq!(rows_below(64), [u64::MAX, 0, 0, 0]);
    assert_eq!(rows_below(65), [u64::MAX, 1, 0, 0]);
    assert_eq!(rows_below(CHUNK), [u64::MAX; MASK_WORDS]);
}

#[test]
fn pad_repeats_the_last_word() {
    let mut words = Words::new();
    for (i, word) in words.0.iter_mut().enumerate() {
        *word = i as u64 + 100;
    }
    words.pad(0);
    assert_eq!(words.0[0], 100);
    words.pad(3);
    assert_eq!(
        &words.0[..9],
        &[100, 101, 102, 102, 102, 102, 102, 102, 108]
    );
    words.pad(16);
    assert_eq!(words.0[16], 116);
    words.pad(CHUNK);
    assert_eq!(words.0[CHUNK - 1], CHUNK as u64 - 1 + 100);
    assert_eq!(&words.as_bytes()[..8], &100u64.to_le_bytes());
}
