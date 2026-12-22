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

//! 64-bit key hashing and the bit budget of a hash.
//!
//! Hash tables of the batch engine read a hash from both ends:
//!
//! ```text
//!  bit 63                                                  bit 0
//!  | partition (0..=10) | slot (next 0..=33) | ... | tag (21..=31) | ... |
//! ```
//!
//! - the top bits pick the partition (radix partitioning for parallel
//!   build), the next bits the directory slot within it;
//! - bits 21..=31 pick the 4-of-16 bloom tag of the slot ([`TAGS`]).
//!
//! The two regions stay disjoint while partition and slot bits number at
//! most 32, far past any memory budget. Both regions must look random for
//! any key pattern, so each hash ends with a full-width mixing step.
//!
//! # Word keys
//!
//! Keys of 1, 2, 4 and 8 bytes are "word keys": the kernels read them as
//! little-endian signed integers, sign-extend them to a 64-bit word `w` and
//! hash the word, many per instruction, on SIMD lanes. SIMD units multiply
//! at most 32x32->64 bits per lane (SSE2, AVX2 and AVX-512 `pmuludq`, NEON
//! `umull`), so the word hash uses only such multiplies:
//!
//! ```text
//! a = (lo32(w) ^ S0) * M0          b = (hi32(w) ^ S1) * M1
//! x = a ^ rotl(b, 32)
//! x = x ^ (x >> 32)                fold the high half into the low half
//! c = lo32(x) * M2                 d = hi32(x) * M3
//! y = c ^ rotl(d, 32)
//! hash = y ^ (y << 32)             fold the low half into the high half
//! ```
//!
//! Each half of a product depends on a different set of input bits; the two
//! folds make every output bit depend on both halves of the key. Without
//! them, strided and negative keys cluster in the slot bits (chi-square
//! 6 standard deviations above a random function for keys `4096 * i`); with
//! them, every key pattern of the distribution tests below spreads as a
//! random function does.
//! On an Apple M4 the NEON hash runs at the speed of a scalar two-round
//! 64x64->128 multiply hash; AVX2 and AVX-512 hash 4 and 8 words per
//! multiply instruction. Sign extension keeps the hash of a 4-byte key the
//! same whether a tier widens it to 64 bits or not; it is a bijection, so
//! distinct keys stay distinct words.
//!
//! The tiers compute the word hash in [`crate::kernel::simd`]; the
//! test-only `hash_word` is its scalar definition, which tests hold every tier to.
//!
//! # Other keys
//!
//! Fixed-width keys of other widths hash 8 bytes at a time with a folded
//! multiply (`m = a * b` as 128 bits, result `lo ^ hi`), the mixing step of
//! foldhash, wyhash and rapidhash. Variable-width keys use rapidhash v3.
//!
//! The hashes are deterministic and unseeded, as those of the engine's Java
//! maps are, so they never leave the process. Join keys chosen to collide
//! share a directory slot, whose tuples a probe scans: they slow a join down
//! and change no result.

/// Seeds and multipliers of the word hash. The seeds are hexadecimal digits
/// of pi (nothing-up-my-sleeve); the multipliers are the four 32-bit primes
/// of xxHash32, odd and with well-spread bits.
pub const WORD_S0: u32 = 0x243F_6A88;
pub const WORD_S1: u32 = 0x85A3_08D3;
pub const WORD_M0: u32 = 0x9E37_79B1;
pub const WORD_M1: u32 = 0x85EB_CA77;
pub const WORD_M2: u32 = 0xC2B2_AE3D;
pub const WORD_M3: u32 = 0x27D4_EB2F;

/// The word hash, written as plainly as possible: the definition every SIMD
/// tier must match bit for bit.
#[cfg(test)]
pub const fn hash_word(w: u64) -> u64 {
    const LOW: u64 = 0xFFFF_FFFF;
    // Each factor is below 2^32, so no product overflows.
    let a = ((w & LOW) ^ WORD_S0 as u64) * WORD_M0 as u64;
    let b = ((w >> 32) ^ WORD_S1 as u64) * WORD_M1 as u64;
    let x = a ^ b.rotate_left(32);
    let x = x ^ (x >> 32);
    let c = (x & LOW) * WORD_M2 as u64;
    let d = (x >> 32) * WORD_M3 as u64;
    let y = c ^ d.rotate_left(32);
    y ^ (y << 32)
}

/// Multiplier of the word-folding rounds of [`hash_fixed`]: 2^64 / phi,
/// odd. Fibonacci hashing spreads consecutive integers across the top bits.
const K0: u64 = 0x9E37_79B9_7F4A_7C15;
/// Multiplier of the finishing round, odd: hexadecimal digits of pi
/// (nothing-up-my-sleeve).
const K1: u64 = 0xA409_3822_299F_31D1;
/// Initial accumulator: the first hexadecimal digits of pi's fraction.
const SEED0: u64 = 0x243F_6A88_85A3_08D3;
/// Finishing-round salt: the next digits of pi. Keeps the finishing
/// multiply from mapping a zero accumulator to zero.
const SEED1: u64 = 0x1319_8A2E_0370_7344;

/// The 128-bit product of `a` and `b`, folded to 64 bits.
#[inline(always)]
pub const fn fold_mul(a: u64, b: u64) -> u64 {
    let m = (a as u128) * (b as u128);
    (m as u64) ^ ((m >> 64) as u64)
}

/// The finishing round. A single folded multiply leaves structured keys
/// (`i << 48`, multiples of 1000) visibly clustered in the top bits; a
/// second round over the accumulator makes every output bit depend on every
/// input bit for all key patterns the tests probe.
#[inline(always)]
const fn finish(acc: u64) -> u64 {
    fold_mul(acc ^ SEED1, K1)
}

/// Hash of a fixed-width key of any width: each 8-byte little-endian word
/// folds into the accumulator, then a zero-padded tail word when the width is
/// not a multiple of 8. Zero padding is unambiguous because every key of a
/// table has the same width. With a constant-length slice the loop unrolls
/// fully.
#[inline(always)]
pub fn hash_fixed(key: &[u8]) -> u64 {
    let (words, tail) = key.as_chunks::<8>();
    let mut acc = SEED0;
    for word in words {
        acc = fold_mul(acc ^ u64::from_le_bytes(*word), K0);
    }
    if !tail.is_empty() {
        let mut padded = [0u8; 8];
        for (dst, src) in padded.iter_mut().zip(tail) {
            *dst = *src;
        }
        acc = fold_mul(acc ^ u64::from_le_bytes(padded), K0);
    }
    finish(acc)
}

/// Hash of a fixed-width key whose width is a compile-time constant: the
/// constant length lets [`hash_fixed`] unroll.
#[inline(always)]
pub fn hash_array<const W: usize>(key: &[u8; W]) -> u64 {
    hash_fixed(key.as_slice())
}

/// Hash of a variable-width key. rapidhash mixes the length in, so the empty
/// key has a hash of its own.
#[inline(always)]
pub fn hash_var(key: &[u8]) -> u64 {
    rapidhash::v3::rapidhash_v3(key)
}

/// The partition of `hash` among `2^bits` partitions: its top `bits` bits.
/// Shifting by `63 - bits` after a 1-bit shift keeps `bits == 0` (one
/// partition) branch-free without an out-of-range shift.
#[inline(always)]
pub const fn partition_of(hash: u64, bits: u32) -> usize {
    ((hash >> 1) >> (63 - bits)) as usize
}

/// The directory slot of `hash`: the `63 - slot_shift` bits right below the
/// `partition_bits` partition bits. `slot_shift` is `63 - log2(slots)`.
#[inline(always)]
pub const fn slot_of(hash: u64, partition_bits: u32, slot_shift: u32) -> usize {
    (((hash << partition_bits) >> 1) >> slot_shift) as usize
}

/// The index of the bloom tag of `hash` in [`TAGS`]: bits 21..=31.
#[inline(always)]
pub const fn tag_index(hash: u64) -> usize {
    ((hash as u32) >> 21) as usize
}

/// The bloom tag of `hash`: a 16-bit pattern with exactly 4 bits set.
#[inline(always)]
pub fn tag_of(hash: u64) -> u16 {
    // `tag_index` is below 2^11 by construction, so the compiler drops the
    // bounds check.
    TAGS[tag_index(hash)]
}

/// Number of distinct 16-bit patterns with exactly 4 bits set: C(16, 4).
const TAG_PATTERNS: usize = 1820;

/// 4-of-16 bloom tags indexed by 11 hash bits, after Birler et al. Each key
/// sets 4 of the 16 bloom bits of its directory entry; a probe key whose 4
/// bits are not all set cannot be in the slot. One key per slot passes a
/// foreign tag with probability 1/1820. The table holds all 1820 patterns
/// once, in increasing order, then 228 more spread evenly across that list,
/// so no bit position gains weight in the fill.
pub static TAGS: [u16; 2048] = build_tags();

const fn build_tags() -> [u16; 2048] {
    let mut patterns = [0u16; TAG_PATTERNS];
    let mut found = 0;
    let mut value: u32 = 0;
    while value <= u16::MAX as u32 {
        if value.count_ones() == 4 {
            patterns[found] = value as u16;
            found += 1;
        }
        value += 1;
    }
    assert!(found == TAG_PATTERNS);

    let mut tags = [0u16; 2048];
    let mut i = 0;
    while i < TAG_PATTERNS {
        tags[i] = patterns[i];
        i += 1;
    }
    let fill = 2048 - TAG_PATTERNS;
    let mut j = 0;
    while j < fill {
        tags[TAG_PATTERNS + j] = patterns[j * TAG_PATTERNS / fill];
        j += 1;
    }
    tags
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn tags_have_four_bits_and_cover_all_patterns() {
        assert!(TAGS.iter().all(|tag| tag.count_ones() == 4));
        let distinct: HashSet<u16> = TAGS.iter().copied().collect();
        assert_eq!(distinct.len(), 1820);
        let first: HashSet<u16> = TAGS[..1820].iter().copied().collect();
        assert_eq!(first.len(), 1820);
        // Each bit position is set by roughly a quarter of all tags.
        for bit in 0..16 {
            let count = TAGS.iter().filter(|t| *t & (1 << bit) != 0).count();
            assert!(
                (470..=555).contains(&count),
                "bit {bit} set in {count} tags"
            );
        }
    }

    #[test]
    fn array_hash_matches_slice_hash() {
        for key in [0u64, 1, u64::MAX, 1 << 63, 0x1234_5678_9ABC_DEF0] {
            let wide = [key.to_le_bytes(), (!key).to_le_bytes()].concat();
            let wide: [u8; 16] = wide.try_into().unwrap();
            assert_eq!(hash_array(&wide), hash_fixed(&wide));
            let odd: [u8; 13] = wide[..13].try_into().unwrap();
            assert_eq!(hash_array(&odd), hash_fixed(&odd));
        }
    }

    #[test]
    fn word_hash_follows_its_definition() {
        // Values worked out by hand from the formula in the module
        // documentation, for the zero word: a = S0 * M0, b = S1 * M1.
        let a = WORD_S0 as u64 * WORD_M0 as u64;
        let b = WORD_S1 as u64 * WORD_M1 as u64;
        let x = a ^ b.rotate_left(32);
        let x = x ^ (x >> 32);
        let y = ((x & 0xFFFF_FFFF) * WORD_M2 as u64) ^ ((x >> 32) * WORD_M3 as u64).rotate_left(32);
        assert_eq!(hash_word(0), y ^ (y << 32));
        // Distinct words of one byte apart hash apart, in both halves.
        let mut seen = HashSet::new();
        for byte in 0..8 {
            for value in 1..=255u64 {
                assert!(seen.insert(hash_word(value << (8 * byte))));
            }
        }
    }

    #[test]
    fn widths_and_tails_hash_differently() {
        // Keys that differ only in the last byte, for every width.
        for width in 1..=64usize {
            let a = vec![7u8; width];
            let mut b = a.clone();
            b[width - 1] ^= 1;
            assert_ne!(hash_fixed(&a), hash_fixed(&b), "width {width}");
        }
        // Each byte position of a 13-byte key matters.
        let base = [0u8; 13];
        let mut seen = HashSet::new();
        seen.insert(hash_fixed(&base));
        for i in 0..13 {
            let mut k = base;
            k[i] = 1;
            assert!(seen.insert(hash_fixed(&k)), "byte {i}");
        }
    }

    #[test]
    fn var_hash_separates_empty_and_prefixes() {
        assert_ne!(hash_var(b""), hash_var(b"\0"));
        assert_ne!(hash_var(b"ab"), hash_var(b"abc"));
        assert_eq!(hash_var(b"questdb"), hash_var(b"questdb"));
    }

    #[test]
    fn bit_regions() {
        let hash = 0xF0F0_0000_0000_0000u64 | (0x5A5u64 << 21);
        assert_eq!(partition_of(hash, 0), 0);
        assert_eq!(partition_of(hash, 4), 0xF);
        assert_eq!(partition_of(hash, 8), 0xF0);
        assert_eq!(partition_of(u64::MAX, 10), 1023);
        // One slot: shift 63.
        assert_eq!(slot_of(u64::MAX, 0, 63), 0);
        assert_eq!(slot_of(u64::MAX, 10, 63), 0);
        // Slot bits come after the partition bits.
        assert_eq!(slot_of(hash, 4, 63 - 4), 0x0);
        assert_eq!(slot_of(hash, 4, 63 - 8), 0x0F);
        assert_eq!(slot_of(hash, 0, 63 - 8), 0xF0);
        assert_eq!(tag_index(hash), 0x5A5);
        assert_eq!(tag_index(u64::MAX), 2047);
    }

    /// How far `counts` departs from a uniform spread, in standard deviations
    /// of the chi-square statistic of a random function with as many
    /// buckets: positive when keys cluster, negative when they spread more
    /// evenly than chance.
    fn chi_square_z(counts: &[u32]) -> f64 {
        let n: u64 = counts.iter().map(|&c| c as u64).sum();
        let buckets = counts.len() as f64;
        let expected = n as f64 / buckets;
        let chi2: f64 = counts
            .iter()
            .map(|&c| (c as f64 - expected).powi(2) / expected)
            .sum();
        (chi2 - (buckets - 1.0)) / (2.0 * (buckets - 1.0)).sqrt()
    }

    type Pattern = fn(u64) -> u64;

    /// Key patterns of real tables: sequences, timestamps, strides, keys
    /// whose only varying bits are high, negative and sign-extended 4-byte
    /// keys. Each maps `0..2^16` to distinct keys.
    const PATTERNS: [(&str, Pattern); 22] = [
        ("sequential", |i| i),
        ("negative", |i| (i as i64).wrapping_neg() as u64),
        ("negative int", |i| (-(i as i64) as i32) as i64 as u64),
        ("times 3", |i| i * 3),
        ("times 1000", |i| i * 1000),
        ("negative times 1000", |i| (i as i64 * -1000) as u64),
        ("times 4096", |i| i * 4096),
        ("micros", |i| 1_700_000_000_000_000 + i * 1_000_000),
        ("days in micros", |i| i * 86_400_000_000),
        ("shl 8", |i| i << 8),
        ("shl 16", |i| i << 16),
        ("shl 24", |i| i << 24),
        ("shl 31", |i| i << 31),
        ("shl 32", |i| i << 32),
        ("shl 40", |i| i << 40),
        ("shl 48", |i| i << 48),
        ("high byte", |i| (i & 0xFF) << 56 | (i >> 8)),
        ("bit reversed", |i| i.reverse_bits()),
        ("byte swapped", |i| i.swap_bytes()),
        ("both halves", |i| i | (i << 32)),
        ("int shl 12", |i| ((i << 12) as i32) as i64 as u64),
        ("shl 56 or i", |i| (i << 56) | i),
    ];

    /// Bucket counts of 2^16 hashes over five bit regions: the top 12 bits
    /// (partitions and the first slot bits), bits 53..42 (slot bits under
    /// 10 partition bits), bits 43..32 (deep slot bits of one large
    /// partition), the tag index, and the top 6 bits jointly with the top 6
    /// tag-index bits, which shows a tag that follows the slot.
    fn region_counts(hash: impl Fn(u64) -> u64, pattern: Pattern) -> [Vec<u32>; 5] {
        let mut regions = [
            vec![0u32; 1 << 12],
            vec![0u32; 1 << 12],
            vec![0u32; 1 << 12],
            vec![0u32; 1 << 11],
            vec![0u32; 1 << 12],
        ];
        for i in 0..1u64 << 16 {
            let h = hash(pattern(i));
            regions[0][(h >> 52) as usize] += 1;
            regions[1][((h >> 42) & 0xFFF) as usize] += 1;
            regions[2][((h >> 32) & 0xFFF) as usize] += 1;
            regions[3][tag_index(h)] += 1;
            regions[4][((h >> 58) << 6 | (tag_index(h) >> 5) as u64) as usize] += 1;
        }
        regions
    }

    /// Structured keys must spread over partitions, slots and tags as a
    /// random function would. A random function keeps all 110 statistics
    /// per hash within 3 standard deviations with high probability, and
    /// within 6 practically always; the word hash without its two folds
    /// reaches +6.4 (clustering, keys `4096 * i`) and -19 (negative keys).
    #[test]
    fn word_hash_spreads_structured_keys() {
        for (name, pattern) in PATTERNS {
            for (region, counts) in region_counts(hash_word, pattern).iter().enumerate() {
                let z = chi_square_z(counts);
                assert!(z.abs() < 6.0, "{name}, region {region}: z = {z:.2}");
            }
        }
    }

    /// Fixed keys of other widths: two-word keys with structure in either
    /// word.
    #[test]
    fn fixed_hash_spreads_structured_keys() {
        let wide = |first: u64, second: u64| {
            let key = [first.to_le_bytes(), second.to_le_bytes()].concat();
            hash_fixed(&key)
        };
        for (name, pattern) in PATTERNS {
            for (half, hash) in [
                ("first", &(|k| wide(k, 0)) as &dyn Fn(u64) -> u64),
                ("second", &|k| wide(0, k)),
                ("both", &|k| wide(k, k)),
            ] {
                for (region, counts) in region_counts(hash, pattern).iter().enumerate() {
                    let z = chi_square_z(counts);
                    assert!(z.abs() < 6.0, "{name}, {half}, region {region}: z = {z:.2}");
                }
            }
        }
    }

    /// The statistic itself: a perfectly even spread is far below zero
    /// (`-(B - 1) / sqrt(2 (B - 1))`, -45 for 4096 buckets), a spread over
    /// half the buckets far above.
    #[test]
    fn chi_square_z_detects_clustering() {
        assert!((chi_square_z(&[16u32; 4096]) + 45.25).abs() < 0.01);
        let half: Vec<u32> = (0..4096).map(|b| if b % 2 == 0 { 32 } else { 0 }).collect();
        assert!(chi_square_z(&half) > 60.0);
    }
}
