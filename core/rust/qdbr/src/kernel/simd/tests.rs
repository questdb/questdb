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
use crate::allocator::{AcVec, TestAllocatorState};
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
            #[inline(always)]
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
    PutTask,
    usize,
    |simd, words: &'a [u64], first: usize, list: RowList<'a>| {
        let mut list = list;
        for (at, &word) in words.iter().enumerate() {
            list.put(simd, word, first + at * WORD);
        }
        list.count()
    }
);

simd_task!(
    PutKeptTask,
    usize,
    |simd, words: &'a [u64], rows: &'a [u32], list: RowList<'a>| {
        let mut list = list;
        for (&word, rows) in words.iter().zip(rows.chunks(WORD)) {
            list.put_kept(simd, word, rows);
        }
        list.count()
    }
);

simd_task!(ShuffleTask, u8x16, |simd, table: u8x16, indexes: u8x16| {
    simd.shuffle(table, indexes)
});

simd_task!(
    ShuffleLanesTask,
    u8x64,
    |simd, tables: u8x64, indexes: u8x64| simd.shuffle_lanes(tables, indexes)
);

simd_task!(PairsTask, i32x16, |simd, sums: i32x16, values: i16x32| {
    simd.add_pairs(sums, values)
});

simd_task!(
    NonfiniteTask,
    (mask32x16, mask64x8),
    |simd, floats: f32x16, doubles: f64x8| {
        (
            simd.is_nonfinite_f32(floats),
            simd.is_nonfinite_f64(doubles),
        )
    }
);

simd_task!(
    FiniteTask,
    (mask32x16, mask64x8),
    |simd, floats: f32x16, doubles: f64x8| {
        (simd.is_finite_f32(floats), simd.is_finite_f64(doubles))
    }
);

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

/// Words of rows: none, all, single ones and random ones of several densities.
fn words(rng: &mut StdRng) -> Vec<[u64; 4]> {
    let mut words = vec![
        [0; 4],
        [u64::MAX; 4],
        [0x8000_0000_0000_0001; 4],
        [0, u64::MAX, 0, 1],
        [1, 0, 0, 0],
        [0, 0, 0, 1 << 63],
    ];
    for density in [1, 8, 32, 56, 63] {
        words.push(std::array::from_fn(|_| {
            (0..64).fold(0, |word, row| {
                word | ((rng.random_range(0..64) < density) as u64) << row
            })
        }));
    }
    words
}

/// Every tier and the oracle.
fn all_tiers() -> impl Iterator<Item = Tier> {
    tiers().into_iter().chain([Tier::new(Isa::Scalar).unwrap()])
}

#[test]
fn row_lists_hold_the_rows_of_words() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for tier in all_tiers() {
        let name = tier.isa().name();
        for words in words(&mut rng) {
            let set: Vec<usize> = (0..256)
                .filter(|&row| words[row / 64] >> (row % 64) & 1 == 1)
                .collect();
            for first in [0usize, 256, 1 << 30] {
                let expected: Vec<u32> = set.iter().map(|&row| (first + row) as u32).collect();
                // the room the contract asks for, and some more
                for room in [0, 1, 7, 8, 63, 64, 300].map(|more| set.len() + more) {
                    let mut out = vec![u32::MAX; room + 1];
                    let len = dispatch(
                        tier,
                        PutTask {
                            words: &words,
                            first,
                            list: RowList::new(&mut out[..room]),
                            _life: Default::default(),
                        },
                    );
                    assert_eq!(out[..len], expected, "{name}: first {first}, room {room}");
                    // nothing writes past the room
                    assert_eq!(out[room], u32::MAX, "{name}");
                }
            }
        }
    }
}

#[test]
fn row_lists_hold_the_kept_rows_of_a_selection() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for tier in all_tiers() {
        let name = tier.isa().name();
        for words in words(&mut rng) {
            for count in [0, 1, 7, 8, 9, 63, 64, 65, 200, 256] {
                let mut row = 0;
                let rows: Vec<u32> = (0..count)
                    .map(|_| {
                        row += rng.random_range(1..1_000);
                        row
                    })
                    .collect();
                // the bits past the last row say nothing
                let expected: Vec<u32> = (0..count)
                    .filter(|&at| words[at / 64] >> (at % 64) & 1 == 1)
                    .map(|at| rows[at])
                    .collect();
                for room in [0, 1, 8, 64, 300].map(|more| expected.len() + more) {
                    let mut out = vec![u32::MAX; room + 1];
                    let len = dispatch(
                        tier,
                        PutKeptTask {
                            words: &words,
                            rows: &rows,
                            list: RowList::new(&mut out[..room]),
                            _life: Default::default(),
                        },
                    );
                    assert_eq!(out[..len], expected, "{name}: {count} rows, room {room}");
                    assert_eq!(out[room], u32::MAX, "{name}");
                }
            }
        }
    }
}

#[test]
fn a_row_list_goes_behind_the_rows_of_another() {
    let tas = TestAllocatorState::new();
    let mut rows = AcVec::new_in(tas.allocator());
    rows.extend_from_slice(&[7, 9]).unwrap();
    for (first, expected) in [(0, &[7, 9, 0, 63][..]), (100, &[7, 9, 0, 63, 100, 163])] {
        let list = RowList::behind(&mut rows, 2).unwrap();
        let count = dispatch(
            Tier::detect(),
            PutTask {
                words: &[1 | 1 << 63],
                first,
                list,
                _life: Default::default(),
            },
        );
        assert_eq!(count, 2);
        // SAFETY: the list wrote them.
        unsafe { rows.set_len(rows.len() + count) };
        assert_eq!(rows.as_slice(), expected);
    }
}

struct NumberTask {
    line: [u32; 16],
    word: u64,
}

impl SimdTask for NumberTask {
    type Output = (u32, u32);

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> (u32, u32) {
        let Self { line, word } = self;
        (
            simd.number_of_u64(&line, word),
            simd.number_of_u32(&line, word as u32),
        )
    }
}

#[test]
fn the_number_of_a_word_is_the_one_beside_it() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let oracle = Tier::new(Isa::Scalar).unwrap();
    for _ in 0..200 {
        for taken in 0..=7 {
            // lines of 5 words of 8 bytes and of 7 words of 4, filled from the front:
            // their words differ, and those of the free places are 0, as one word may be
            let mut words: Vec<u64> = (0..12u64)
                .map(|i| (i << 32 | i).wrapping_mul(0x8765_4321))
                .collect();
            words.sort_by_cached_key(|_| rng.random::<u64>());
            let mut wide = [0u32; 16];
            let mut narrow = [0u32; 16];
            for (at, &word) in words.iter().take(taken).enumerate() {
                if at < 5 {
                    wide[at * 2] = word as u32;
                    wide[at * 2 + 1] = (word >> 32) as u32;
                    wide[10 + at] = 1 + rng.random_range(0..u32::MAX);
                }
                narrow[at] = word as u32;
                narrow[8 + at] = 1 + rng.random_range(0..u32::MAX);
            }
            // a number is no word, though it looks like one
            let number = wide[12] as u64 | (wide[13] as u64) << 32;
            for word in words.iter().copied().chain([number]) {
                let at = words[..taken].iter().position(|&other| other == word);
                let expected = at.map_or(0, |at| if at < 5 { wide[10 + at] } else { 0 });
                let expected32 = at.map_or(0, |at| narrow[8 + at]);
                for tier in tiers().into_iter().chain([oracle]) {
                    let name = tier.isa().name();
                    let (found, _) = dispatch(tier, NumberTask { line: wide, word });
                    assert_eq!(found, expected, "{name} {word:#x} in {wide:x?}");
                    if word != number {
                        let (_, found) = dispatch(tier, NumberTask { line: narrow, word });
                        assert_eq!(found, expected32, "{name} {word:#x} in {narrow:x?}");
                    }
                }
            }
        }
    }
}

/// [`Simd::number_of_pair`] as a task.
struct PairTask {
    line: [u32; 16],
    pair: [u64; 2],
}

impl SimdTask for PairTask {
    type Output = u32;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> u32 {
        simd.number_of_pair(&self.line, self.pair)
    }
}

#[test]
fn the_number_of_a_pair_is_the_one_beside_it() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let oracle = Tier::new(Isa::Scalar).unwrap();
    for _ in 0..500 {
        for taken in 0..=3 {
            // words that differ in one half, in keys that share a word or have both swapped
            let words = [0, 1, 1 << 32, 1 << 32 | 1, rng.random()];
            let mut pairs = [[0; 2]; 6];
            for at in 0..pairs.len() {
                while pairs[..at].contains(&pairs[at]) || at == 0 && pairs[0] == [0; 2] {
                    pairs[at] = [0; 2].map(|_| words[rng.random_range(0..words.len())]);
                }
            }
            let mut line = [0u32; 16];
            for (at, pair) in pairs.iter().take(taken).enumerate() {
                for (half, word) in pair.iter().enumerate() {
                    line[at * 4 + half * 2] = *word as u32;
                    line[at * 4 + half * 2 + 1] = (word >> 32) as u32;
                }
                line[12 + at] = 1 + rng.random_range(0..u32::MAX);
            }
            // numbers are no pair, though they look like one
            let half = |at: usize| line[at] as u64 | (line[at + 1] as u64) << 32;
            let numbers = [half(12), half(14)];
            for pair in pairs.into_iter().chain([numbers]) {
                let at = pairs[..taken].iter().position(|&other| other == pair);
                let expected = at.map_or(0, |at| line[12 + at]);
                for tier in tiers().into_iter().chain([oracle]) {
                    let found = dispatch(tier, PairTask { line, pair });
                    let name = tier.isa().name();
                    assert_eq!(found, expected, "{name} {pair:x?} in {line:x?}");
                }
            }
        }
    }
}

#[test]
fn equal_words_have_the_number_of_one_of_them() {
    let word = 0x1234_5678_9ABC_DEF0u64;
    for tier in tiers() {
        for a in 0..5 {
            for b in 0..5 {
                let mut line = [0u32; 16];
                for (at, number) in [(a, 0x5555_5555), (b, 0xAAAA_AAAA)] {
                    line[at * 2] = word as u32;
                    line[at * 2 + 1] = (word >> 32) as u32;
                    line[10 + at] = number;
                }
                let (found, _) = dispatch(tier, NumberTask { line, word });
                let name = tier.isa().name();
                assert!(
                    found == line[10 + a] || found == line[10 + b],
                    "{name} {found:#x}"
                );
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
fn shuffle_lanes_shuffles_each_lane() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for tier in tiers() {
        for _ in 0..1_000 {
            let tables: [u8; 64] = std::array::from_fn(|_| rng.random());
            let indexes: [u8; 64] = std::array::from_fn(|_| match rng.random::<u8>() {
                index if index < 128 => index % 16,
                index => index,
            });
            let shuffled = dispatch(
                tier,
                ShuffleLanesTask {
                    tables: tables.into(),
                    indexes: indexes.into(),
                    _life: Default::default(),
                },
            );
            let expected: [u8; 64] = std::array::from_fn(|at| match indexes[at] {
                index if index < 16 => tables[at / 16 * 16 + index as usize],
                _ => 0,
            });
            assert_eq!(shuffled.to_array(), expected, "{}", tier.isa().name());
        }
    }
}

#[test]
fn add_pairs_adds_two_neighbours_to_a_lane() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for tier in tiers() {
        for round in 0..1_000 {
            let sums: [i32; 16] = std::array::from_fn(|_| rng.random_range(-1 << 30..1 << 30));
            let values: [i16; 32] = std::array::from_fn(|_| match round {
                0 => i16::MIN,
                1 => i16::MAX,
                _ => rng.random(),
            });
            let added = dispatch(
                tier,
                PairsTask {
                    sums: sums.into(),
                    values: values.into(),
                    _life: Default::default(),
                },
            );
            let expected: [i32; 16] = std::array::from_fn(|lane| {
                sums[lane] + values[2 * lane] as i32 + values[2 * lane + 1] as i32
            });
            assert_eq!(added.to_array(), expected, "{}", tier.isa().name());
        }
    }
}

#[test]
fn is_nonfinite_finds_infinities_and_every_nan() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for tier in tiers() {
        for _ in 0..1_000 {
            // all exponents: the greatest one, of infinities and NaNs, for half of the lanes
            let floats: [f32; 16] = std::array::from_fn(|_| {
                let bits: u32 = rng.random();
                let mantissa = [0, 1, 1 << 22, bits & 0x7f_ffff][rng.random_range(0..4)];
                let exponent = [0xff << 23, bits & (0xff << 23)][rng.random_range(0..2)];
                f32::from_bits(bits & 1 << 31 | exponent | mantissa)
            });
            let doubles: [f64; 8] = std::array::from_fn(|_| {
                let bits: u64 = rng.random();
                let mantissa = [0, 1, 1 << 51, bits & ((1 << 52) - 1)][rng.random_range(0..4)];
                let exponent = [0x7ff << 52, bits & (0x7ff << 52)][rng.random_range(0..2)];
                f64::from_bits(bits & 1 << 63 | exponent | mantissa)
            });
            let (is_float, is_double) = dispatch(
                tier,
                NonfiniteTask {
                    floats: floats.into(),
                    doubles: doubles.into(),
                    _life: Default::default(),
                },
            );
            let name = tier.isa().name();
            assert_eq!(
                is_float.to_array(),
                floats.map(|value| !value.is_finite()),
                "{name}"
            );
            assert_eq!(
                is_double.to_array(),
                doubles.map(|value| !value.is_finite()),
                "{name}"
            );
            let (fin_float, fin_double) = dispatch(
                tier,
                FiniteTask {
                    floats: floats.into(),
                    doubles: doubles.into(),
                    _life: Default::default(),
                },
            );
            assert_eq!(
                fin_float.to_array(),
                floats.map(f32::is_finite),
                "{name} finite f32"
            );
            assert_eq!(
                fin_double.to_array(),
                doubles.map(f64::is_finite),
                "{name} finite f64"
            );
        }
        // Exhaustive special float/double edge bit patterns (zeros, subnormals, extremes, infs, qNaN, sNaN).
        let f32_edges: [f32; 16] = [
            0.0,
            -0.0,
            f32::from_bits(1),
            f32::from_bits(0x8000_0001),
            f32::MIN_POSITIVE,
            -f32::MIN_POSITIVE,
            f32::MAX,
            f32::MIN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::NAN,
            -f32::NAN,
            f32::from_bits(0x7f80_0001),
            f32::from_bits(0xff80_0001),
            f32::from_bits(0x7fff_ffff),
            f32::from_bits(0xffff_ffff),
        ];
        let f64_edges_a: [f64; 8] = [
            0.0,
            -0.0,
            f64::from_bits(1),
            f64::from_bits(0x8000_0000_0000_0001),
            f64::MIN_POSITIVE,
            -f64::MIN_POSITIVE,
            f64::MAX,
            f64::MIN,
        ];
        let f64_edges_b: [f64; 8] = [
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            -f64::NAN,
            f64::from_bits(0x7ff0_0000_0000_0001),
            f64::from_bits(0xfff0_0000_0000_0001),
            f64::from_bits(0x7fff_ffff_ffff_ffff),
            f64::from_bits(0xffff_ffff_ffff_ffff),
        ];
        for doubles in [f64_edges_a, f64_edges_b] {
            let (fin_f, fin_d) = dispatch(
                tier,
                FiniteTask {
                    floats: f32_edges.into(),
                    doubles: doubles.into(),
                    _life: Default::default(),
                },
            );
            let (non_f, non_d) = dispatch(
                tier,
                NonfiniteTask {
                    floats: f32_edges.into(),
                    doubles: doubles.into(),
                    _life: Default::default(),
                },
            );
            assert_eq!(fin_f.to_array(), f32_edges.map(f32::is_finite));
            assert_eq!(fin_d.to_array(), doubles.map(f64::is_finite));
            assert_eq!(non_f.to_array(), f32_edges.map(|v| !v.is_finite()));
            assert_eq!(non_d.to_array(), doubles.map(|v| !v.is_finite()));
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
}

#[test]
fn first_rows_of_a_word() {
    assert_eq!(first_rows(0), 0);
    assert_eq!(first_rows(1), 1);
    assert_eq!(first_rows(63), u64::MAX >> 1);
    assert_eq!(first_rows(64), u64::MAX);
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

struct BooleansTask<M>([u8; 32], std::marker::PhantomData<M>);

impl<M: MaskElement> SimdTask for BooleansTask<M> {
    type Output = [u8; 32];

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> [u8; 32] {
        let mask = Mask::<M, 32>::from_array(self.0.map(|lane| lane == 1));
        simd.booleans(mask).to_array()
    }
}

#[test]
fn booleans_are_a_byte_per_lane_of_a_mask() {
    fn check<M: MaskElement>(tier: Tier, lanes: &[u8; 32]) {
        let task = BooleansTask(*lanes, std::marker::PhantomData::<M>);
        let name = tier.isa().name();
        assert_eq!(
            dispatch(tier, task),
            *lanes,
            "{name}: {} bytes",
            size_of::<M>()
        );
    }
    let mut rng = StdRng::seed_from_u64(test_seed());
    let single = |at: usize| std::array::from_fn(|lane| (lane == at) as u8);
    let mut masks: Vec<[u8; 32]> = (0..32).map(single).collect();
    masks.extend([[0; 32], [1; 32]]);
    masks.extend((0..100).map(|_| std::array::from_fn(|_| rng.random_range(0..2))));
    for tier in all_tiers() {
        for lanes in &masks {
            check::<i8>(tier, lanes);
            check::<i16>(tier, lanes);
            check::<i32>(tier, lanes);
            check::<i64>(tier, lanes);
        }
    }
}

struct NumberRefTask<'a> {
    line: &'a [u32; 16],
    word: u64,
}

impl SimdTask for NumberRefTask<'_> {
    type Output = u32;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> u32 {
        simd.number_of_u64(self.line, self.word)
    }
}

struct PairRefTask<'a> {
    line: &'a [u32; 16],
    pair: [u64; 2],
}

impl SimdTask for PairRefTask<'_> {
    type Output = u32;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> u32 {
        simd.number_of_pair(self.line, self.pair)
    }
}

#[test]
fn number_of_u64_and_pair_work_on_4_byte_aligned_lines() {
    let oracle = Tier::new(Isa::Scalar).unwrap();
    // Force an address congruent to 4 (mod 8) so 8-byte alignment is provably absent.
    let mut backing = [0u32; 18];
    let offset = usize::from((backing.as_ptr() as usize).is_multiple_of(8));
    let line: &mut [u32; 16] = (&mut backing[offset..offset + 16]).try_into().unwrap();
    assert_eq!((line.as_ptr() as usize) % 8, 4);

    // Test number_of_u64 for all 5 slots and misses.
    let words = [0u64, 1, i64::MIN as u64, u64::MAX, 0xDEAD_BEEF_CAFE_BABEu64];
    for (at, &word) in words.iter().enumerate() {
        line[at * 2] = word as u32;
        line[at * 2 + 1] = (word >> 32) as u32;
        line[10 + at] = (at as u32 + 1) * 11;
    }
    for &probe in words.iter().chain([&42u64, &0x1234_5678_9ABC_DEF0u64]) {
        let expected = dispatch(oracle, NumberRefTask { line, word: probe });
        for tier in all_tiers() {
            let actual = dispatch(tier, NumberRefTask { line, word: probe });
            assert_eq!(actual, expected, "{}: probe={probe:#x}", tier.isa().name());
        }
    }

    // Test number_of_pair for all 3 slots and misses on the same 4-byte-aligned address.
    line.fill(0);
    let pairs = [
        [0u64, 1],
        [i64::MIN as u64, u64::MAX],
        [0x1111_2222_3333_4444u64, 0x5555_6666_7777_8888u64],
    ];
    for (at, pair) in pairs.iter().enumerate() {
        line[at * 4] = pair[0] as u32;
        line[at * 4 + 1] = (pair[0] >> 32) as u32;
        line[at * 4 + 2] = pair[1] as u32;
        line[at * 4 + 3] = (pair[1] >> 32) as u32;
        line[12 + at] = (at as u32 + 1) * 23;
    }
    for &probe in pairs.iter().chain([&[1u64, 0], &[0, 0]]) {
        let expected = dispatch(oracle, PairRefTask { line, pair: probe });
        for tier in all_tiers() {
            let actual = dispatch(tier, PairRefTask { line, pair: probe });
            assert_eq!(actual, expected, "{}: probe={probe:x?}", tier.isa().name());
        }
    }
}

#[test]
fn row_list_truncates_when_count_exceeds_room() {
    let rows: Vec<u32> = (100..164).collect();
    for tier in all_tiers() {
        for room in [0usize, 1, 5, 16, 63] {
            let mut out = vec![u32::MAX; room + 2];
            let count = dispatch(
                tier,
                PutTask {
                    words: &[u64::MAX],
                    first: 10,
                    list: RowList::new(&mut out[..room]),
                    _life: Default::default(),
                },
            );
            assert_eq!(count, room, "{}: put room={room}", tier.isa().name());
            assert_eq!(
                &out[..room],
                &(10u32..10 + room as u32).collect::<Vec<_>>()[..]
            );
            assert_eq!(&out[room..], &[u32::MAX, u32::MAX]);

            let mut out = vec![u32::MAX; room + 2];
            let count = dispatch(
                tier,
                PutKeptTask {
                    words: &[u64::MAX],
                    rows: &rows,
                    list: RowList::new(&mut out[..room]),
                    _life: Default::default(),
                },
            );
            assert_eq!(count, room, "{}: put_kept room={room}", tier.isa().name());
            assert_eq!(&out[..room], &rows[..room]);
            assert_eq!(&out[room..], &[u32::MAX, u32::MAX]);
        }
    }
}

simd_task!(NonNullF64Task, u64, |simd, values: &'a [f64; 64]| simd
    .non_null_mask_f64_64(values));

simd_task!(NonNullI64Task, u64, |simd, values: &'a [i64; 64]| simd
    .non_null_mask_i64_64(values));

simd_task!(NonNullI32Task, u64, |simd, values: &'a [i32; 64]| simd
    .non_null_mask_i32_64(values));

#[test]
fn non_null_masks_match_scalar_oracle() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let scalar = Tier::new(Isa::Scalar).unwrap();
    let f64_pool = [
        f64::NAN,
        -f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        0.0,
        -0.0,
        f64::MIN,
        f64::MAX,
        f64::MIN_POSITIVE,
        f64::from_bits(1),
        42.5,
    ];
    let i64_pool = [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX];
    let i32_pool = [i32::MIN, i32::MIN + 1, -1, 0, 1, i32::MAX];

    for tier in tiers() {
        // Single-bit patterns at every bit position 0..64 + all-null + all-valid + random.
        for bit in 0..66 {
            let mut f64s = [f64::NAN; 64];
            let mut i64s = [i64::MIN; 64];
            let mut i32s = [i32::MIN; 64];
            if bit < 64 {
                f64s[bit] = -0.0;
                i64s[bit] = i64::MIN + 1;
                i32s[bit] = i32::MIN + 1;
            } else if bit == 64 {
                f64s.fill(1.0);
                i64s.fill(0);
                i32s.fill(0);
            }
            assert_eq!(
                dispatch(
                    tier,
                    NonNullF64Task { values: &f64s, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    NonNullF64Task { values: &f64s, _life: Default::default() }
                )
            );
            assert_eq!(
                dispatch(
                    tier,
                    NonNullI64Task { values: &i64s, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    NonNullI64Task { values: &i64s, _life: Default::default() }
                )
            );
            assert_eq!(
                dispatch(
                    tier,
                    NonNullI32Task { values: &i32s, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    NonNullI32Task { values: &i32s, _life: Default::default() }
                )
            );
        }
        for _ in 0..200 {
            let f64s: [f64; 64] =
                std::array::from_fn(|_| f64_pool[rng.random_range(0..f64_pool.len())]);
            let i64s: [i64; 64] =
                std::array::from_fn(|_| i64_pool[rng.random_range(0..i64_pool.len())]);
            let i32s: [i32; 64] =
                std::array::from_fn(|_| i32_pool[rng.random_range(0..i32_pool.len())]);
            assert_eq!(
                dispatch(
                    tier,
                    NonNullF64Task { values: &f64s, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    NonNullF64Task { values: &f64s, _life: Default::default() }
                )
            );
            assert_eq!(
                dispatch(
                    tier,
                    NonNullI64Task { values: &i64s, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    NonNullI64Task { values: &i64s, _life: Default::default() }
                )
            );
            assert_eq!(
                dispatch(
                    tier,
                    NonNullI32Task { values: &i32s, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    NonNullI32Task { values: &i32s, _life: Default::default() }
                )
            );
        }
    }
}

simd_task!(NonNullF32Task, u64, |simd, values: &'a [f32; 64]| simd
    .non_null_mask_f32_64(values));

simd_task!(NeU64Task, u64, |simd, values: &'a [u64; 64], null: u64| {
    simd.ne_mask_u64_64(values, null)
});

simd_task!(NeU32Task, u64, |simd, values: &'a [u32; 64], null: u32| {
    simd.ne_mask_u32_64(values, null)
});

simd_task!(NeU16Task, u64, |simd, values: &'a [u16; 64], null: u16| {
    simd.ne_mask_u16_64(values, null)
});

simd_task!(NeU8Task, u64, |simd, values: &'a [u8; 64], null: u8| {
    simd.ne_mask_u8_64(values, null)
});

simd_task!(I64ToF64Task, [u64; 8], |simd, values: i64x8| {
    simd.i64_to_f64(values).to_bits().to_array()
});

simd_task!(F64ToI64SatTask, [i64; 8], |simd, values: f64x8| {
    simd.f64_to_i64_sat(values).to_array()
});

simd_task!(
    AddMaskI64Task,
    [i64; 8],
    |simd, counts: i64x8, mask: mask64x8| simd.add_mask(counts, mask).to_array()
);

simd_task!(
    AddMaskI32Task,
    [i32; 16],
    |simd, counts: i32x16, mask: mask32x16| simd.add_mask(counts, mask).to_array()
);

simd_task!(
    MaskAddF64Task,
    [u64; 8],
    |simd, acc: f64x8, mask: mask64x8, values: f64x8| {
        simd.mask_add_f64(acc, mask, values).to_bits().to_array()
    }
);

simd_task!(
    MaskAddF32Task,
    [u32; 16],
    |simd, acc: f32x16, mask: mask32x16, values: f32x16| {
        simd.mask_add_f32(acc, mask, values).to_bits().to_array()
    }
);

simd_task!(IsFiniteF64Task, (u64, u64), |simd, values: f64x8| {
    (
        simd.is_finite_f64(values).to_bitmask(),
        simd.is_nonfinite_f64(values).to_bitmask(),
    )
});

simd_task!(IsFiniteF32Task, (u64, u64), |simd, values: f32x16| {
    (
        simd.is_finite_f32(values).to_bitmask(),
        simd.is_nonfinite_f32(values).to_bitmask(),
    )
});

#[test]
fn new_simd_primitives_match_scalar_oracle() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let scalar = Tier::new(Isa::Scalar).unwrap();
    let f32_pool = [
        f32::NAN,
        -f32::NAN,
        f32::from_bits(0x7F80_0001),
        f32::INFINITY,
        f32::NEG_INFINITY,
        0.0f32,
        -0.0f32,
        f32::MIN,
        f32::MAX,
        f32::MIN_POSITIVE,
        f32::from_bits(1),
        42.5f32,
    ];
    let f64_pool = [
        f64::NAN,
        -f64::NAN,
        f64::from_bits(0x7FF0_0000_0000_0001),
        f64::INFINITY,
        f64::NEG_INFINITY,
        0.0,
        -0.0,
        f64::MIN,
        f64::MAX,
        f64::MIN_POSITIVE,
        f64::from_bits(1),
        42.5,
    ];

    for tier in tiers() {
        // 1. non_null_mask_f32_64 and ne_mask_{u64,u32,u16,u8}_64
        for bit in 0..66 {
            let mut f32s = [f32::NAN; 64];
            if bit < 64 {
                f32s[bit] = -0.0;
            } else if bit == 64 {
                f32s.fill(1.0);
            }
            assert_eq!(
                dispatch(
                    tier,
                    NonNullF32Task { values: &f32s, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    NonNullF32Task { values: &f32s, _life: Default::default() }
                ),
                "{}: f32 bit={bit}",
                tier.isa().name()
            );

            for &(n64, n32, n16, n8) in &[
                (0u64, 0u32, 0u16, 0u8),
                (
                    i64::MIN as u64,
                    i32::MIN as u32,
                    i16::MIN as u16,
                    i8::MIN as u8,
                ),
                (u64::MAX, u32::MAX, u16::MAX, u8::MAX),
                (42, 42, 42, 42),
            ] {
                let mut u64s = [n64; 64];
                let mut u32s = [n32; 64];
                let mut u16s = [n16; 64];
                let mut u8s = [n8; 64];
                if bit < 64 {
                    u64s[bit] = n64.wrapping_add(1);
                    u32s[bit] = n32.wrapping_add(1);
                    u16s[bit] = n16.wrapping_add(1);
                    u8s[bit] = n8.wrapping_add(1);
                } else if bit == 64 {
                    u64s.fill(n64.wrapping_add(1));
                    u32s.fill(n32.wrapping_add(1));
                    u16s.fill(n16.wrapping_add(1));
                    u8s.fill(n8.wrapping_add(1));
                }
                assert_eq!(
                    dispatch(
                        tier,
                        NeU64Task {
                            values: &u64s,
                            null: n64,
                            _life: Default::default()
                        }
                    ),
                    dispatch(
                        scalar,
                        NeU64Task {
                            values: &u64s,
                            null: n64,
                            _life: Default::default()
                        }
                    ),
                );
                assert_eq!(
                    dispatch(
                        tier,
                        NeU32Task {
                            values: &u32s,
                            null: n32,
                            _life: Default::default()
                        }
                    ),
                    dispatch(
                        scalar,
                        NeU32Task {
                            values: &u32s,
                            null: n32,
                            _life: Default::default()
                        }
                    ),
                );
                assert_eq!(
                    dispatch(
                        tier,
                        NeU16Task {
                            values: &u16s,
                            null: n16,
                            _life: Default::default()
                        }
                    ),
                    dispatch(
                        scalar,
                        NeU16Task {
                            values: &u16s,
                            null: n16,
                            _life: Default::default()
                        }
                    ),
                );
                assert_eq!(
                    dispatch(
                        tier,
                        NeU8Task { values: &u8s, null: n8, _life: Default::default() }
                    ),
                    dispatch(
                        scalar,
                        NeU8Task { values: &u8s, null: n8, _life: Default::default() }
                    ),
                );
            }
        }
        for _ in 0..100 {
            let f32s: [f32; 64] =
                std::array::from_fn(|_| f32_pool[rng.random_range(0..f32_pool.len())]);
            let u64s: [u64; 64] =
                std::array::from_fn(|_| [0, i64::MIN as u64, u64::MAX, 7][rng.random_range(0..4)]);
            let u32s: [u32; 64] =
                std::array::from_fn(|_| [0, i32::MIN as u32, u32::MAX, 7][rng.random_range(0..4)]);
            let u16s: [u16; 64] =
                std::array::from_fn(|_| [0, i16::MIN as u16, u16::MAX, 7][rng.random_range(0..4)]);
            let u8s: [u8; 64] =
                std::array::from_fn(|_| [0, i8::MIN as u8, u8::MAX, 7][rng.random_range(0..4)]);
            assert_eq!(
                dispatch(
                    tier,
                    NonNullF32Task { values: &f32s, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    NonNullF32Task { values: &f32s, _life: Default::default() }
                ),
            );
            assert_eq!(
                dispatch(
                    tier,
                    NeU64Task {
                        values: &u64s,
                        null: u64::MAX,
                        _life: Default::default()
                    }
                ),
                dispatch(
                    scalar,
                    NeU64Task {
                        values: &u64s,
                        null: u64::MAX,
                        _life: Default::default()
                    }
                ),
            );
            assert_eq!(
                dispatch(
                    tier,
                    NeU32Task { values: &u32s, null: 0, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    NeU32Task { values: &u32s, null: 0, _life: Default::default() }
                ),
            );
            assert_eq!(
                dispatch(
                    tier,
                    NeU16Task {
                        values: &u16s,
                        null: i16::MIN as u16,
                        _life: Default::default()
                    }
                ),
                dispatch(
                    scalar,
                    NeU16Task {
                        values: &u16s,
                        null: i16::MIN as u16,
                        _life: Default::default()
                    }
                ),
            );
            assert_eq!(
                dispatch(
                    tier,
                    NeU8Task {
                        values: &u8s,
                        null: i8::MIN as u8,
                        _life: Default::default()
                    }
                ),
                dispatch(
                    scalar,
                    NeU8Task {
                        values: &u8s,
                        null: i8::MIN as u8,
                        _life: Default::default()
                    }
                ),
            );
        }

        // 2. i64_to_f64 exact bit parity
        let i64_edges = [
            i64::MIN,
            i64::MIN + 1,
            -(1i64 << 53) - 1,
            -(1i64 << 53),
            -(1i64 << 53) + 1,
            -1,
            0,
            1,
            (1i64 << 53) - 1,
            1i64 << 53,
            (1i64 << 53) + 1,
            i64::MAX - 1024,
            i64::MAX - 1,
            i64::MAX,
            42,
            -42,
        ];
        for chunk in i64_edges.as_chunks::<8>().0 {
            let v = i64x8::from_array(*chunk);
            assert_eq!(
                dispatch(tier, I64ToF64Task { values: v, _life: Default::default() }),
                dispatch(
                    scalar,
                    I64ToF64Task { values: v, _life: Default::default() }
                ),
                "{}: i64_to_f64 edges",
                tier.isa().name()
            );
        }
        for _ in 0..200 {
            let v = i64x8::from_array(std::array::from_fn(|_| rng.random::<i64>()));
            assert_eq!(
                dispatch(tier, I64ToF64Task { values: v, _life: Default::default() }),
                dispatch(
                    scalar,
                    I64ToF64Task { values: v, _life: Default::default() }
                ),
            );
        }

        // 3. f64_to_i64_sat on all non-NaN boundaries + arch-defined NaN output
        let f64_edges = [
            f64::NEG_INFINITY,
            -1e100,
            (i64::MIN as f64).next_down(),
            i64::MIN as f64,
            (i64::MIN as f64).next_up(),
            -1e18,
            -42.9,
            -1.0,
            -0.9,
            -0.0,
            0.0,
            0.9,
            1.0,
            42.9,
            (1u64 << 52) as f64,
            (1u64 << 53) as f64,
            (i64::MAX as f64).next_down(),
            i64::MAX as f64,
            (i64::MAX as f64).next_up(),
            1e100,
            f64::INFINITY,
            -1.5,
            1.5,
            (1u64 << 62) as f64,
            -((1u64 << 62) as f64),
            0.5,
            -0.5,
            2.0,
            -2.0,
            1e15,
            -1e15,
            std::f64::consts::PI,
        ];
        for chunk in f64_edges.as_chunks::<8>().0 {
            let v = f64x8::from_array(*chunk);
            assert_eq!(
                dispatch(
                    tier,
                    F64ToI64SatTask { values: v, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    F64ToI64SatTask { values: v, _life: Default::default() }
                ),
                "{}: f64_to_i64_sat edges {chunk:?}",
                tier.isa().name()
            );
        }
        let nans = f64x8::from_array([
            f64::NAN,
            -f64::NAN,
            f64::from_bits(0x7FF0_0000_0000_0001),
            f64::from_bits(0xFFF0_0000_0000_0001),
            f64::NAN,
            -f64::NAN,
            f64::from_bits(0x7FF8_0000_0000_0001),
            f64::from_bits(0xFFFF_FFFF_FFFF_FFFF),
        ]);
        let expected_nan = match tier.isa() {
            #[cfg(target_arch = "x86_64")]
            Isa::Avx512 => [i64::MIN; 8],
            #[cfg(target_arch = "x86_64")]
            Isa::Avx2 | Isa::Sse2 => crate::kernel::expr::ops::cast::d2l(nans).to_array(),
            #[cfg(target_arch = "aarch64")]
            Isa::Neon => [0i64; 8],
            Isa::Scalar => [0i64; 8],
        };
        assert_eq!(
            dispatch(
                tier,
                F64ToI64SatTask { values: nans, _life: Default::default() }
            ),
            expected_nan,
            "{}: f64_to_i64_sat NaN lanes",
            tier.isa().name()
        );
        assert_eq!(
            dispatch(
                scalar,
                F64ToI64SatTask { values: nans, _life: Default::default() }
            ),
            [0i64; 8],
            "scalar: f64_to_i64_sat NaN lanes"
        );
        // Mixed NaN + finite lanes in the same vector must never poison non-NaN lanes.
        let mixed = f64x8::from_array([
            f64::NAN,
            42.9,
            f64::from_bits(0x7FF0_0000_0000_0001),
            -100.5,
            -f64::NAN,
            i64::MAX as f64,
            f64::from_bits(0xFFF0_0000_0000_0001),
            i64::MIN as f64,
        ]);
        let got_mixed = dispatch(
            tier,
            F64ToI64SatTask { values: mixed, _life: Default::default() },
        );
        assert_eq!(got_mixed[1], 42, "{}: mixed lane 1", tier.isa().name());
        assert_eq!(got_mixed[3], -100, "{}: mixed lane 3", tier.isa().name());
        assert_eq!(
            got_mixed[5],
            i64::MAX,
            "{}: mixed lane 5",
            tier.isa().name()
        );
        assert_eq!(
            got_mixed[7],
            i64::MIN,
            "{}: mixed lane 7",
            tier.isa().name()
        );

        // 4. add_mask (i64x8 and i32x16, including MAX -> MIN wrap-around)
        for m in (0u8..=255).step_by(5).chain([0, 1, 0x80, 0x55, 0xAA, 0xFF]) {
            let mask = mask64x8::from_bitmask(m as u64);
            let counts = i64x8::from_array([0, -1, i64::MAX, i64::MAX - 1, -100, 42, 7, i64::MIN]);
            assert_eq!(
                dispatch(
                    tier,
                    AddMaskI64Task { counts, mask, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    AddMaskI64Task { counts, mask, _life: Default::default() }
                ),
            );
        }
        for m in [
            0u16, 1, 0x8000, 0x00FF, 0xFF00, 0x5555, 0xAAAA, 0xFFFF, 0x1357, 0x9BDF,
        ] {
            let mask = mask32x16::from_bitmask(m as u64);
            let counts = i32x16::from_array([
                i32::MIN,
                i32::MIN + 1,
                -1,
                0,
                1,
                i32::MAX - 1,
                i32::MAX,
                -42,
                i32::MAX,
                0,
                -1,
                i32::MIN,
                7,
                -7,
                100,
                i32::MAX,
            ]);
            assert_eq!(
                dispatch(
                    tier,
                    AddMaskI32Task { counts, mask, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    AddMaskI32Task { counts, mask, _life: Default::default() }
                ),
            );
        }

        // 5. mask_add_f64 & mask_add_f32 (preserving -0.0 and blocking NaN/Inf in unmasked lanes)
        for acc_init in [
            f64x8::splat(-0.0),
            f64x8::splat(0.0),
            f64x8::from_array([
                -0.0,
                0.0,
                1.5,
                -2.5,
                f64::INFINITY,
                -f64::INFINITY,
                1e100,
                -1e-100,
            ]),
        ] {
            let values = f64x8::from_array([
                f64::NAN,
                -0.0,
                3.25,
                f64::INFINITY,
                f64::NEG_INFINITY,
                0.0,
                -5.0,
                f64::NAN,
            ]);
            for m in [0u8, 0x02, 0x04, 0x24, 0x42, 0x66, 0x6E] {
                let mask = mask64x8::from_bitmask(m as u64);
                assert_eq!(
                    dispatch(
                        tier,
                        MaskAddF64Task {
                            acc: acc_init,
                            mask,
                            values,
                            _life: Default::default()
                        }
                    ),
                    dispatch(
                        scalar,
                        MaskAddF64Task {
                            acc: acc_init,
                            mask,
                            values,
                            _life: Default::default()
                        }
                    ),
                    "{}: mask_add_f64 mask={m:#x}",
                    tier.isa().name()
                );
            }
        }
        for acc_init in [f32x16::splat(-0.0), f32x16::splat(0.0)] {
            let values = f32x16::from_array(std::array::from_fn(|i| f32_pool[i % f32_pool.len()]));
            for m in [0u16, 0x03F0, 0x8010, 0x0FF0] {
                let mask = mask32x16::from_bitmask(m as u64);
                assert_eq!(
                    dispatch(
                        tier,
                        MaskAddF32Task {
                            acc: acc_init,
                            mask,
                            values,
                            _life: Default::default()
                        }
                    ),
                    dispatch(
                        scalar,
                        MaskAddF32Task {
                            acc: acc_init,
                            mask,
                            values,
                            _life: Default::default()
                        }
                    ),
                    "{}: mask_add_f32 mask={m:#x}",
                    tier.isa().name()
                );
            }
        }

        // 6. is_finite / is_nonfinite for f64 and f32
        for _ in 0..100 {
            let v64 = f64x8::from_array(std::array::from_fn(|_| {
                f64_pool[rng.random_range(0..f64_pool.len())]
            }));
            assert_eq!(
                dispatch(
                    tier,
                    IsFiniteF64Task { values: v64, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    IsFiniteF64Task { values: v64, _life: Default::default() }
                ),
            );
            let v32 = f32x16::from_array(std::array::from_fn(|_| {
                f32_pool[rng.random_range(0..f32_pool.len())]
            }));
            assert_eq!(
                dispatch(
                    tier,
                    IsFiniteF32Task { values: v32, _life: Default::default() }
                ),
                dispatch(
                    scalar,
                    IsFiniteF32Task { values: v32, _life: Default::default() }
                ),
            );
        }
    }
}

/// [`Simd::expand_u64`] or [`Simd::expand_u32`].
struct Expand<T> {
    values: *const T,
    mask: u8,
    null: [T; 2],
    out: *mut T,
}

impl SimdTask for Expand<u64> {
    type Output = *const u64;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> *const u64 {
        // SAFETY: the test gives 8 words of each.
        unsafe { simd.expand_u64(self.values, self.mask, self.null, self.out) }
    }
}

impl SimdTask for Expand<u32> {
    type Output = *const u32;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> *const u32 {
        // SAFETY: the test gives 8 words of each.
        unsafe { simd.expand_u32(self.values, self.mask, self.null[0], self.out) }
    }
}

#[test]
fn expand_puts_the_values_to_the_lanes_of_set_bits() {
    fn check<T: Copy + Default + PartialEq + std::fmt::Debug>(
        tier: Tier,
        words: [T; 8],
        null: [T; 2],
    ) where
        Expand<T>: SimdTask<Output = *const T>,
    {
        for mask in 0..=u8::MAX {
            let mut next = words.iter();
            let expected: [T; 8] = std::array::from_fn(|lane| match mask >> lane & 1 {
                1 => *next.next().unwrap(),
                _ => null[lane % 2],
            });
            let taken = mask.count_ones() as usize;
            let mut lanes = [T::default(); 8];
            let (values, out) = (words.as_ptr(), lanes.as_mut_ptr());
            let end = dispatch(tier, Expand { values, mask, null, out });
            assert_eq!(expected, lanes, "{tier:?}, mask {mask:#b}");
            assert_eq!(taken, unsafe { end.offset_from(values) } as usize);
            // the values are the last of the rows themselves
            let mut rows = [T::default(); 16];
            rows[8 - taken..8].copy_from_slice(&words[..taken]);
            let (values, out) = (unsafe { rows.as_ptr().add(8 - taken) }, rows.as_mut_ptr());
            dispatch(tier, Expand { values, mask, null, out });
            assert_eq!(expected, rows[..8], "{tier:?}, mask {mask:#b}, in place");
        }
    }
    for tier in all_tiers() {
        let words: [u64; 8] = std::array::from_fn(|i| 0x8182_8384_8586_8700 + i as u64);
        check(tier, words, [i64::MIN as u64; 2]);
        check(tier, words, [0x0102_0304_0506_0708, 0x1112_1314_1516_1718]);
        let words: [u32; 8] = std::array::from_fn(|i| 0x8182_8300 + i as u32);
        check(tier, words, [i32::MIN as u32; 2]);
        check(tier, words, [0x0102_0304; 2]);
    }
}

#[test]
fn simd_call_runs_out_of_line_task_on_same_tier() {
    type Caps = (usize, bool, bool, bool, bool, bool);

    fn caps<S: Simd>() -> Caps {
        (
            S::REGISTER_BYTES,
            S::HAS_FMA,
            S::COMPARES_WORDS,
            S::HAS_I64_ORDER,
            S::HAS_SHUFFLE,
            S::HAS_LONG_CONVERSIONS,
        )
    }

    struct Inner<'a> {
        words: &'a Words,
        len: usize,
    }

    impl SimdTask for Inner<'_> {
        type Output = (Caps, [u64; CHUNK]);

        #[inline(always)]
        fn run<S: Simd>(self, simd: S) -> Self::Output {
            let mut hashes = [0u64; CHUNK];
            simd.hash_words(self.words, &mut hashes, self.len);
            (caps::<S>(), hashes)
        }
    }

    struct Outer<'a> {
        words: &'a Words,
        len: usize,
    }

    impl SimdTask for Outer<'_> {
        type Output = (Caps, Caps, [u64; CHUNK]);

        #[inline(always)]
        fn run<S: Simd>(self, simd: S) -> Self::Output {
            let (inner_caps, hashes) = simd.call(Inner { words: self.words, len: self.len });
            (caps::<S>(), inner_caps, hashes)
        }
    }

    let mut rng = StdRng::seed_from_u64(test_seed());
    let mut words = Words::new();
    for slot in words.0.iter_mut() {
        *slot = rng.random();
    }
    let expected = dispatch(
        Tier::new(Isa::Scalar).unwrap(),
        HashTask {
            words: &words,
            len: CHUNK,
            _life: std::marker::PhantomData,
        },
    );

    let mut tested = 0usize;
    for &isa in Isa::ALL {
        if !isa.is_supported() {
            continue;
        }
        let tier = Tier::new(isa).unwrap();
        let (outer_caps, inner_caps, hashes) = dispatch(tier, Outer { words: &words, len: CHUNK });
        assert_eq!(
            outer_caps, inner_caps,
            "tier {isa:?} changed inside Simd::call"
        );
        assert_eq!(
            hashes, expected,
            "tier {isa:?} hashes diverged inside Simd::call"
        );
        tested += 1;
    }
    assert!(tested >= 1);
}

#[test]
fn wave4a_max_u32_compress_and_non_decreasing_across_all_tiers() {
    struct MaxTask<'a>(&'a [u32]);
    impl SimdTask for MaxTask<'_> {
        type Output = u32;
        #[inline(always)]
        fn run<S: Simd>(self, simd: S) -> u32 {
            simd.max_u32(self.0)
        }
    }

    struct NonDecTask<'a> {
        values: &'a [i64],
        sentinel: i64,
        prev: &'a mut Option<i64>,
        has_seen_sentinel: &'a mut bool,
    }
    impl SimdTask for NonDecTask<'_> {
        type Output = bool;
        #[inline(always)]
        fn run<S: Simd>(self, simd: S) -> bool {
            simd.is_non_decreasing_i64(
                self.values,
                self.sentinel,
                self.prev,
                self.has_seen_sentinel,
            )
        }
    }

    struct CompressTask<T> {
        src: *const T,
        mask: u64,
        dst: *mut T,
    }
    macro_rules! impl_compress {
        ($ty:ty, $method:ident) => {
            impl SimdTask for CompressTask<$ty> {
                type Output = usize;
                #[inline(always)]
                fn run<S: Simd>(self, simd: S) -> usize {
                    unsafe { simd.$method(self.src, self.mask, self.dst) }
                }
            }
        };
    }
    impl_compress!(u8, compress_u8_64);
    impl_compress!(u16, compress_u16_64);
    impl_compress!(u32, compress_u32_64);
    impl_compress!(u64, compress_u64_64);

    let mut rng = StdRng::seed_from_u64(test_seed());
    let test_masks: Vec<u64> = [
        0u64,
        u64::MAX,
        1,
        1u64 << 63,
        0x5555_5555_5555_5555,
        0xAAAA_AAAA_AAAA_AAAA,
        0x0000_0000_FFFF_FFFF,
        0xFFFF_FFFF_0000_0000,
        0x8000_0000_0000_0001,
        0x0102_0408_1020_4080,
    ]
    .into_iter()
    .chain((0..32).map(|_| rng.random::<u64>()))
    .collect();

    for tier in all_tiers() {
        let name = tier.isa().name();
        // 1. max_u32 across boundary lengths and extreme values
        for len in [
            0usize, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 130,
        ] {
            let mut data: Vec<u32> = (0..len)
                .map(|_| rng.random::<u32>() & 0x7FFF_FFFF)
                .collect();
            let expected = data.iter().copied().max().unwrap_or(0);
            assert_eq!(dispatch(tier, MaxTask(&data)), expected, "{name} len={len}");
            if len > 0 {
                // Verify u32::MAX (e.g. negative i32 sentinel) at every position
                for pos in [0, len / 2, len - 1] {
                    let prev = data[pos];
                    data[pos] = u32::MAX;
                    assert_eq!(
                        dispatch(tier, MaxTask(&data)),
                        u32::MAX,
                        "{name} max at {pos}/{len}"
                    );
                    data[pos] = prev;
                }
            }
        }

        // 2. compress_u{8,16,32,64}_64 both disjoint and in-place overlapping (dst <= src)
        let src_u8: [u8; 64] = std::array::from_fn(|i| (i * 3 + 7) as u8);
        let src_u16: [u16; 64] = std::array::from_fn(|i| (i as u16) * 257 + 13);
        let src_u32: [u32; 64] = std::array::from_fn(|i| (i as u32) * 0x0101_0101 + 17);
        let src_u64: [u64; 64] = std::array::from_fn(|i| (i as u64) * 0x0100_0001_0001_0001 + 29);

        macro_rules! verify_compress {
            ($ty:ty, $src:expr, $sentinel:expr) => {
                for &mask in &test_masks {
                    let expected: Vec<$ty> = (0..64)
                        .filter(|&b| (mask >> b) & 1 != 0)
                        .map(|b| $src[b])
                        .collect();
                    // Disjoint destination with non-zero guard sentinel in `dst[64..128]`
                    // proving zero OOB writes past element 63.
                    let mut dst = [$sentinel as $ty; 128];
                    let k = dispatch(
                        tier,
                        CompressTask {
                            src: $src.as_ptr(),
                            mask,
                            dst: dst.as_mut_ptr(),
                        },
                    );
                    assert_eq!(k, expected.len(), "{name} mask={mask:#x}");
                    assert_eq!(
                        &dst[..k],
                        expected.as_slice(),
                        "{name} disjoint mask={mask:#x}"
                    );
                    assert!(
                        dst[64..128].iter().all(|&v| v == $sentinel as $ty),
                        "{name} compress wrote past element 63 for mask={mask:#x}"
                    );

                    // In-place overlapping (`dst == src` and `dst < src`)
                    for offset in [0usize, 1, 7, 16, 33, 64] {
                        let mut buf = [$sentinel as $ty; 128];
                        buf[offset..offset + 64].copy_from_slice(&$src);
                        let src_ptr = buf.as_ptr().wrapping_add(offset);
                        let dst_ptr = buf.as_mut_ptr();
                        let k_in =
                            dispatch(tier, CompressTask { src: src_ptr, mask, dst: dst_ptr });
                        assert_eq!(k_in, expected.len(), "{name} inplace off={offset}");
                        assert_eq!(
                            &buf[..k_in],
                            expected.as_slice(),
                            "{name} inplace off={offset} mask={mask:#x}"
                        );
                        assert!(
                            buf[offset + 64..128].iter().all(|&v| v == $sentinel as $ty),
                            "{name} inplace compress wrote past src tail off={offset} mask={mask:#x}"
                        );
                    }
                }
            };
        }
        verify_compress!(u8, src_u8, 0xA5u8);
        verify_compress!(u16, src_u16, 0xA5A5u16);
        verify_compress!(u32, src_u32, 0xA5A5_A5A5u32);
        verify_compress!(u64, src_u64, 0xA5A5_A5A5_A5A5_A5A5u64);

        // 3. is_non_decreasing_i64 across lengths, extremes, equal runs, sentinels, and single drops
        for len in [0usize, 1, 2, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64, 65] {
            let mut sorted: Vec<i64> = (0..len)
                .map(|i| (i64::MIN + 1) + ((i / 2) as i64) * 1000)
                .collect();
            if len >= 2 {
                sorted[len - 1] = i64::MAX;
            }
            let (mut prev, mut seen_sent) = (None, false);
            assert!(
                dispatch(
                    tier,
                    NonDecTask {
                        values: &sorted,
                        sentinel: i64::MIN,
                        prev: &mut prev,
                        has_seen_sentinel: &mut seen_sent,
                    }
                ),
                "{name} sorted len={len}"
            );
            assert!(!seen_sent);
            if len >= 2 {
                // Trailing sentinels stay non-decreasing in Ordered place order; leading sentinels do not.
                let mut trailing_null = sorted.clone();
                trailing_null.push(i64::MIN);
                trailing_null.push(i64::MIN);
                let (mut p2, mut s2) = (None, false);
                assert!(
                    dispatch(
                        tier,
                        NonDecTask {
                            values: &trailing_null,
                            sentinel: i64::MIN,
                            prev: &mut p2,
                            has_seen_sentinel: &mut s2,
                        }
                    ),
                    "{name} trailing sentinel len={len}"
                );
                assert!(s2);
                let mut leading_null = vec![i64::MIN];
                leading_null.extend_from_slice(&sorted);
                let (mut p3, mut s3) = (None, false);
                assert!(
                    !dispatch(
                        tier,
                        NonDecTask {
                            values: &leading_null,
                            sentinel: i64::MIN,
                            prev: &mut p3,
                            has_seen_sentinel: &mut s3,
                        }
                    ),
                    "{name} leading sentinel must be rejected len={len}"
                );

                for drop_at in 1..len {
                    let mut broken = sorted.clone();
                    broken[drop_at] = broken[drop_at - 1].saturating_sub(1);
                    if broken[drop_at] < broken[drop_at - 1] && broken[drop_at] != i64::MIN {
                        let (mut pb, mut sb) = (None, false);
                        assert!(
                            !dispatch(
                                tier,
                                NonDecTask {
                                    values: &broken,
                                    sentinel: i64::MIN,
                                    prev: &mut pb,
                                    has_seen_sentinel: &mut sb,
                                }
                            ),
                            "{name} drop at {drop_at}/{len}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn stream_line_64_writes_exact_bytes_across_all_tiers() {
    #[repr(C, align(64))]
    struct AlignedLines([[u8; 64]; 4]);

    struct StreamTask<'a> {
        src: &'a [[u8; 64]; 4],
        dst: &'a mut AlignedLines,
    }

    impl SimdTask for StreamTask<'_> {
        type Output = ();

        #[inline(always)]
        fn run<S: Simd>(self, simd: S) {
            for i in 0..4 {
                // SAFETY: `dst.0[i]` is 64-byte aligned with 64 writable bytes; `src[i]` has 64
                // readable bytes disjoint from `dst`.
                unsafe {
                    simd.stream_line_64(self.dst.0[i].as_mut_ptr(), self.src[i].as_ptr());
                }
            }
            simd.stream_fence();
        }
    }

    let mut rng = StdRng::seed_from_u64(test_seed());
    let mut src = [[0u8; 64]; 4];
    for line in &mut src {
        for b in line.iter_mut() {
            *b = rng.random();
        }
    }

    let mut all_tiers = tiers();
    all_tiers.push(Tier::new(Isa::Scalar).unwrap());
    for tier in all_tiers {
        let mut dst = AlignedLines([[0xAA; 64]; 4]);
        dispatch(tier, StreamTask { src: &src, dst: &mut dst });
        assert_eq!(dst.0, src, "tier={}", tier.isa().name());
    }
}
