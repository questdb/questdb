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

//! Hashes and compares texts of up to 64 bytes without a branch that depends on the length
//! of the text.
//!
//! A loop reads a text as `COUNT` words of `SIZE` bytes, half of them from each end. They
//! overlap in a shorter text, so that they cover a text of `SIZE` to `SIZE * COUNT` bytes
//! and no byte outside of it is read:
//!
//! ```text
//! SIZE 4,  COUNT 2     4 to 8 bytes, with half of the reads
//! SIZE 4,  COUNT 4     4 to 16 bytes
//! SIZE 8,  COUNT 2     8 to 16 bytes, with half of the reads
//! SIZE 8,  COUNT 4     8 to 32 bytes
//! SIZE 16, COUNT 4    16 to 64 bytes
//! ```
//!
//! A text has one hash, whichever way reads it. A loop runs without mispredicted branches
//! when its way covers all its texts, and any other text costs a branch or two. That is
//! why the choice is the caller's, who makes it for many texts at once by their [`Lengths`].
//!
//! Slower ways to read the texts of a lookup in a dictionary, all of them known: a branch
//! per class of lengths, which is often wrong when texts have 4 to 16 characters (9.0
//! instead of 3.4 ns each); one way for 4 to 32 bytes (0.5 to 1 ns more); zeros behind a
//! text up to 32 bytes.

use crate::kernel::expr::equal_bytes;
use crate::kernel::hash::{fold_mul, hash_var};
use std::array::from_fn;
use std::hint::select_unpredictable;
use std::simd::num::SimdUint;
use std::simd::u64x2;

/// Salts of the words, the digits of pi after those [`crate::kernel::hash`] uses.
const SALTS: [u64; 5] = [
    0x082E_FA98_EC4E_6C89,
    0x4528_21E6_38D0_1377,
    0xBE54_66CF_34E9_0C6C,
    0xC0AC_29B7_C97C_50DD,
    0x3F84_D5B5_B547_0917,
];

/// The bytes of the shortest and of the longest text of a group.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Lengths {
    pub shortest: usize,
    pub longest: usize,
}

impl Lengths {
    /// Those of a group without a text.
    pub const NONE: Self = Self { shortest: usize::MAX, longest: 0 };

    #[inline(always)]
    pub fn add(&mut self, len: usize) {
        self.shortest = self.shortest.min(len);
        self.longest = self.longest.max(len);
    }
}

/// The hash of a text of UTF-16 units, the same for any `SIZE` and `COUNT`: the words by
/// which it reads most texts of the caller.
#[inline(always)]
pub fn hash_text<const SIZE: usize, const COUNT: usize>(text: &[u8]) -> u64 {
    debug_assert_eq!(text.len() % 2, 0);
    if text.len() < 4 {
        let mut padded = [0u8; 4];
        if let Some(&[a, b]) = text.first_chunk::<2>() {
            padded[0] = a;
            padded[1] = b;
        }
        return hash_padded::<4, 2>(&padded, text.len() as u64);
    }
    hash_padded::<SIZE, COUNT>(text, text.len() as u64)
}

/// The hash of a text, which `bytes` holds, with zeros behind one of less than 4 bytes.
/// `len` tells it from the others with these bytes. The hash is the same for any `SIZE` and
/// `COUNT`.
#[inline(always)]
pub fn hash_padded<const SIZE: usize, const COUNT: usize>(bytes: &[u8], len: u64) -> u64 {
    let hash = hash_by::<SIZE, COUNT>(bytes, len);
    hash.or_else(|| match bytes.len() {
        0..8 => hash_by::<4, 2>(bytes, len),
        _ => hash_by::<8, 4>(bytes, len),
    })
    .unwrap_or_else(|| {
        if SIZE == 16 && COUNT == 4 {
            hash_var(bytes)
        } else {
            hash_long(bytes, len)
        }
    })
}

/// Whether two texts are equal.
#[inline(always)]
pub fn equal_texts<const SIZE: usize, const COUNT: usize>(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let Some(places) = places::<SIZE, COUNT>(a.len()) else {
        return equal_bytes(a, b);
    };
    // SAFETY: `a.len() == b.len()` and `places` verified `a.len()` is in `SIZE..=SIZE * COUNT`.
    unsafe { equal_at::<SIZE, COUNT>(a, b, places) }
}

/// Compares `a` and `b` at the given `places`.
///
/// # Safety
/// Every offset in `places` plus `SIZE` must lie within both `a` and `b`.
#[inline(always)]
unsafe fn equal_at<const SIZE: usize, const COUNT: usize>(
    a: &[u8],
    b: &[u8],
    places: [usize; COUNT],
) -> bool {
    const {
        assert!(
            matches!((SIZE, COUNT), (4, 2) | (4, 4) | (8, 2) | (8, 4) | (16, 4)),
            "unsupported (SIZE, COUNT) for equal_at"
        );
    }
    // SAFETY: forwarded to the caller.
    let words = places.map(|at| unsafe { (word::<SIZE>(a, at), word::<SIZE>(b, at)) });
    if SIZE == 16 {
        let differences = words.iter().fold(u64x2::splat(0), |differences, (a, b)| {
            differences | u64x2::from_array(*a) ^ u64x2::from_array(*b)
        });
        differences.reduce_or() == 0
    } else {
        let differ = |differences, (a, b): &([u64; 2], [u64; 2])| differences | a[0] ^ b[0];
        words.iter().fold(0, differ) == 0
    }
}

/// The hash of a text that `COUNT` words of `SIZE` bytes cover.
///
/// Each round goes into the next one: the same texts through two rounds side by side leave
/// texts that differ in few characters up to 80 standard deviations from an even spread over
/// the slots, these at most 3.
#[inline(always)]
fn hash_by<const SIZE: usize, const COUNT: usize>(bytes: &[u8], len: u64) -> Option<u64> {
    let places = places::<SIZE, COUNT>(bytes.len())?;
    // SAFETY: `places` verified `bytes.len() in SIZE..=SIZE * COUNT`.
    Some(unsafe { hash_at::<SIZE, COUNT>(bytes, len, places) })
}

/// Computes the hash at pre-validated `places`.
///
/// # Safety
/// Every offset in `places` plus `SIZE` must lie within `bytes`, and `(SIZE, COUNT)` must be
/// one of `(4, 2)`, `(4, 4)`, `(8, 2)`, `(8, 4)`, or `(16, 4)`.
#[inline(always)]
unsafe fn hash_at<const SIZE: usize, const COUNT: usize>(
    bytes: &[u8],
    len: u64,
    places: [usize; COUNT],
) -> u64 {
    const {
        assert!(
            matches!((SIZE, COUNT), (4, 2) | (4, 4) | (8, 2) | (8, 4) | (16, 4)),
            "unsupported (SIZE, COUNT) for hash_at"
        );
    }
    // SAFETY: forwarded to the caller.
    let words = places.map(|at| unsafe { word::<SIZE>(bytes, at) });
    // the words of 8 bytes at both ends, and those next to them; in a text of up to 16 bytes
    // these are the ends again, whichever way reads it
    let (first, second, third, last) = match words[..] {
        [a, b] if SIZE == 4 => {
            let w = a[0] | b[0] << 32;
            (w, w, w, w)
        }
        [a, b, c, d] if SIZE == 4 => {
            let (first, last) = (a[0] | b[0] << 32, c[0] | d[0] << 32);
            (first, last, first, last)
        }
        [a, b, c, d] if SIZE == 8 => (a[0], b[0], c[0], d[0]),
        [first, .., last] if SIZE == 16 => (first[0], first[1], last[0], last[1]),
        [first, last] => (first[0], last[0], first[0], last[0]),
        _ => unreachable!(),
    };
    let ends = fold_mul(first ^ SALTS[0], last ^ SALTS[1] ^ len);
    let hash = fold_mul(ends ^ third, second ^ SALTS[2]);
    let [_, a, b, _] = words[..] else {
        return hash;
    };
    if SIZE < 16 {
        return hash;
    }
    let middle = fold_mul(hash ^ a[0], a[1] ^ SALTS[3]);
    let longer = fold_mul(middle ^ b[0], b[1] ^ SALTS[4]);
    select_unpredictable(bytes.len() > 32, longer, hash)
}

/// The hash of a text of more than 32 bytes: a call, so that the loops over many texts
/// keep their registers for the others.
#[inline(never)]
fn hash_long(bytes: &[u8], len: u64) -> u64 {
    hash_by::<16, 4>(bytes, len).unwrap_or_else(|| hash_var(bytes))
}

/// Where the words of a text start; none for a text they do not cover.
#[inline(always)]
fn places<const SIZE: usize, const COUNT: usize>(len: usize) -> Option<[usize; COUNT]> {
    const {
        assert!(
            matches!((SIZE, COUNT), (4, 2) | (4, 4) | (8, 2) | (8, 4) | (16, 4)),
            "unsupported (SIZE, COUNT) for places"
        );
    }
    if !(SIZE..=SIZE * COUNT).contains(&len) {
        return None;
    }
    Some(places_known::<SIZE, COUNT>(len))
}

/// Like [`places`], when `len` is already known to be in `SIZE..=SIZE * COUNT`.
#[inline(always)]
fn places_known<const SIZE: usize, const COUNT: usize>(len: usize) -> [usize; COUNT] {
    const {
        assert!(
            matches!((SIZE, COUNT), (4, 2) | (4, 4) | (8, 2) | (8, 4) | (16, 4)),
            "unsupported (SIZE, COUNT) for places_known"
        );
    }
    let last = len - SIZE;
    let second = last.min(SIZE);
    let places = [0, second, last - second, last];
    // all four, or the outer two
    from_fn(|i| places[i * 3 / (COUNT - 1)])
}

/// Reads the word of `SIZE` bytes, 4, 8 or 16, at `at`, with zeros behind it.
///
/// # Safety
/// `at` is one of the [`places`] of a text of this length.
#[inline(always)]
unsafe fn word<const SIZE: usize>(text: &[u8], at: usize) -> [u64; 2] {
    // SAFETY: the last of the places is a word of this size before the end.
    unsafe {
        let from = text.as_ptr().add(at);
        match SIZE {
            4 => [from.cast::<u32>().read_unaligned() as u64, 0],
            8 => [from.cast::<u64>().read_unaligned(), 0],
            16 => from.cast::<[u64; 2]>().read_unaligned(),
            _ => unreachable!(),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::kernel::hash::tests::chi_square_z;
    use std::collections::HashSet;

    /// The hash of a text, of any number of bytes, by each way to read it.
    fn hashes(text: &[u8]) -> [u64; 5] {
        let mut padded = text.to_vec();
        padded.resize(text.len().max(4), 0);
        let len = text.len() as u64;
        [
            hash_padded::<4, 2>(&padded, len),
            hash_padded::<4, 4>(&padded, len),
            hash_padded::<8, 2>(&padded, len),
            hash_padded::<8, 4>(&padded, len),
            hash_padded::<16, 4>(&padded, len),
        ]
    }

    fn are_equal(a: &[u8], b: &[u8]) -> [bool; 5] {
        [
            equal_texts::<4, 2>(a, b),
            equal_texts::<4, 4>(a, b),
            equal_texts::<8, 2>(a, b),
            equal_texts::<8, 4>(a, b),
            equal_texts::<16, 4>(a, b),
        ]
    }

    fn text(len: usize) -> Vec<u8> {
        (0..len as u8).map(|i| i.wrapping_mul(3) + 1).collect()
    }

    #[test]
    fn a_text_has_one_hash_whichever_words_it_is_read_by() {
        for len in 0..=80 {
            let text = text(len);
            let [hash, ..] = hashes(&text);
            assert_eq!(hashes(&text), [hash; 5], "{len}");
            if len % 2 == 0 {
                assert_eq!(hash_text::<4, 2>(&text), hash, "{len}");
                assert_eq!(hash_text::<4, 4>(&text), hash, "{len}");
                assert_eq!(hash_text::<8, 2>(&text), hash, "{len}");
                assert_eq!(hash_text::<8, 4>(&text), hash, "{len}");
                assert_eq!(hash_text::<16, 4>(&text), hash, "{len}");
            }
        }
    }

    #[test]
    fn every_byte_counts_for_the_hash_and_the_comparison() {
        for len in 0..=80 {
            let text = text(len);
            assert_eq!(are_equal(&text, &text.clone()), [true; 5]);
            let mut found = HashSet::from([hashes(&text)[0]]);
            for bit in 0..len * 8 {
                let mut other = text.clone();
                other[bit / 8] ^= 1 << (bit % 8);
                assert_eq!(are_equal(&text, &other), [false; 5], "{len}, {bit}");
                assert!(found.insert(hashes(&other)[0]), "{len}, {bit}");
            }
        }
    }

    #[test]
    fn zeros_of_another_number_have_another_hash() {
        let found: HashSet<u64> = (0..=80).map(|len| hashes(&vec![0; len])[0]).collect();
        assert_eq!(found.len(), 81);
    }

    #[test]
    fn lengths_of_a_group() {
        let of = |lens: &[usize]| {
            let mut lengths = Lengths::NONE;
            lens.iter().for_each(|&len| lengths.add(len));
            (lengths.shortest, lengths.longest)
        };
        assert_eq!(of(&[7, 3, 12, 5]), (3, 12));
        assert_eq!(of(&[0]), (0, 0));
        assert_eq!(of(&[]), (usize::MAX, 0));
    }

    /// Texts that differ in few characters spread over the slots and the tags of a table
    /// as a random function spreads them, see the tests of [`crate::kernel::hash`], and no two
    /// have one hash. `hash` takes the bytes of a text and those of a unit.
    pub(crate) fn assert_texts_spread(hash: impl Fn(&[u8], usize) -> u64) {
        type Pattern = fn(u32) -> String;
        const LETTER: fn(u32, u32) -> char = |i, at| (b'A' + (i >> (4 * at) & 15) as u8) as char;
        const PATTERNS: [(&str, Pattern); 22] = [
            ("numbers", |i| i.to_string()),
            ("numbers of 5 digits", |i| format!("{i:05}")),
            ("numbers of 16 digits", |i| format!("{i:016}")),
            ("round numbers", |i| (i * 1_000).to_string()),
            ("prices", |i| format!("{}.{:02}", i / 100, i % 100)),
            ("4 letters", |i| (0..4).map(|at| LETTER(i, at)).collect()),
            ("4 letters with 1 between", |i| {
                (0..4).map(|at| format!("{}.", LETTER(i, at))).collect()
            }),
            ("4 letters with 3 between", |i| {
                (0..4).map(|at| format!("{}...", LETTER(i, at))).collect()
            }),
            ("a suffix", |i| format!("sensor_{i}")),
            ("a prefix", |i| format!("{i}_sensor")),
            ("the middle", |i| format!("dev-{i:05}-eu")),
            ("one character", |i| {
                char::from_u32(0x1_0000 + i).unwrap().to_string()
            }),
            ("the end of an address", |i| {
                format!("https://www.example.com/items/{i:05}")
            }),
            ("the middle of an address", |i| {
                format!("https://www.example.com/{i:05}/index.html")
            }),
            ("numbers of 8 digits", |i| format!("{i:08}")),
            ("numbers of 20 digits", |i| format!("{i:020}")),
            ("the start of 100 characters", |i| {
                format!("{i:05}{:x<95}", "")
            }),
            ("the middle of 100 characters", |i| {
                format!("{:x<47}{i:05}{:x<48}", "", "")
            }),
            ("the end of 100 characters", |i| format!("{i:0100}")),
            ("twice in 24 characters", |i| format!("{i:08}{i:08}{i:08}")),
            ("twice in 64 characters", |i| format!("{i:032}{i:032}")),
            ("two numbers in 60 characters", |i| {
                format!("{:x<20}{:03}{:-<29}{:03}zzzzz", "", i & 255, "", i >> 8)
            }),
        ];
        let utf8 = |text: String| text.into_bytes();
        let utf16 = |text: String| text.encode_utf16().flat_map(u16::to_le_bytes).collect();
        type Encode = fn(String) -> Vec<u8>;
        let encodings: [(usize, Encode); 2] = [(1, utf8), (2, utf16)];
        for ((name, pattern), (unit, bytes)) in PATTERNS
            .into_iter()
            .flat_map(|pattern| encodings.map(|encoding| (pattern, encoding)))
        {
            let mut regions = vec![vec![0u32; 1 << 12]; 4];
            let mut hashes = HashSet::new();
            for i in 0..1 << 16 {
                let hash = hash(&bytes(pattern(i)), unit);
                hashes.insert(hash);
                // the slots of a small and of a large table, and the tag, alone and
                // with the slot
                regions[0][(hash >> 52) as usize] += 1;
                regions[1][(hash >> 40 & 0xFFF) as usize] += 1;
                regions[2][(hash & 0xFFF) as usize] += 1;
                regions[3][(hash >> 58 << 6 | hash >> 10 & 63) as usize] += 1;
            }
            assert_eq!(hashes.len(), 1 << 16, "{name}, {unit} bytes per unit");
            for (region, counts) in regions.iter().enumerate() {
                let z = chi_square_z(counts);
                assert!(
                    z.abs() < 6.0,
                    "{name}, {unit} bytes per unit, region {region}: z = {z:.2}"
                );
            }
        }
    }

    #[test]
    fn like_texts_spread() {
        assert_texts_spread(|text, _| hashes(text)[0]);
    }

    #[test]
    fn texts_of_other_lengths_differ() {
        for len in 0..=80 {
            let (a, longer) = (text(len), text(len + 1));
            assert_eq!(are_equal(&a, &longer), [false; 5], "{len}");
            assert_eq!(are_equal(&longer, &a), [false; 5], "{len}");
        }
    }
}
