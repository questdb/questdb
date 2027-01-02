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
//!  | partition (0..=10) | entry (the next bits) | ... | tag (21..=31) | ... |
//! ```
//!
//! - the top bits pick the [`partition`](crate::kernel::partition), so that
//!   threads merge partitions apart, and the next bits the entry of its join
//!   index;
//! - bits 21..=31 pick the 4-of-16 bloom tag of the entry ([`TAGS`]).
//!
//! The [`key_map`](crate::kernel::key_map) of a partition or of a driver takes the bits
//! from 6 on for a cache line, and none of the top ones.
//!
//! The two regions stay disjoint while partition and entry bits number at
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
//! them, strided and negative keys cluster in the entry bits (chi-square
//! 6 standard deviations above a random function for keys `4096 * i`); with
//! them, every key pattern of the distribution tests below spreads as a
//! random function does.
//! On an Apple M4 the NEON hash runs at the speed of a scalar two-round
//! 64x64->128 multiply hash; AVX2 and AVX-512 hash 4 and 8 words per
//! multiply instruction. Sign extension keeps the hash of a 4-byte key the
//! same whether a tier widens it to 64 bits or not; it is a bijection, so
//! distinct keys stay distinct words.
//!
//! The tiers compute the word hash in [`crate::kernel::simd`]; [`hash_word`]
//! is its scalar definition, which tests hold every tier to.
//!
//! # Keys of several words
//!
//! The key of several columns, or of one that a word cannot hold, takes the
//! first line of the word hash for each of its words, with the result of the
//! word before it in place of the seeds, and the other lines at the end. A
//! text counts as one word, which its bytes give. With AVX2 a word takes 2
//! instructions per row and with AVX-512 one; the folded multiply of foldhash
//! and wyhash (`m = a * b` as 128 bits, result `lo ^ hi`), which no vector
//! unit has, takes 8. On an Apple M4 both take the same time.
//!
//! The hashes are deterministic and unseeded, as those of the engine's Java
//! maps are, so they never leave the process. Join keys chosen to collide
//! share an entry of the index, whose rows a probe scans: they slow a join down
//! and change no result.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::simd::Simd;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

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
#[inline(always)]
pub const fn hash_word(w: u64) -> u64 {
    finish_columns(fold_word(COLUMNS_SEED, w))
}

/// Seeded variant of [`hash_word`] mixing a per-execution `seed` into the word before hashing.
#[inline(always)]
pub const fn hash_word_seeded(w: u64, seed: u64) -> u64 {
    hash_word(w ^ seed)
}

/// Returns a stable per-process random seed derived from the OS entropy source.
pub fn process_seed() -> u64 {
    static PROCESS_SEED: OnceLock<u64> = OnceLock::new();
    *PROCESS_SEED.get_or_init(|| {
        let s0 = RandomState::new().hash_one(SEED0);
        let s1 = RandomState::new().hash_one(SEED1);
        let mixed = fold_mul(s0 ^ SEED0, K0) ^ fold_mul(s1 ^ SEED1, K1);
        if mixed == 0 {
            SEED0
        } else {
            mixed
        }
    })
}

/// Generates a fresh 64-bit hash seed for a new execution.
pub fn next_execution_seed() -> u64 {
    static NEXT_SEQ: AtomicU64 = AtomicU64::new(1);
    let seq = NEXT_SEQ.fetch_add(1, Ordering::Relaxed);
    let mixed = fold_mul(process_seed() ^ seq.wrapping_mul(K0), K1);
    if mixed == 0 {
        SEED1
    } else {
        mixed
    }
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

/// The hash of a key of several words starts with this value,
pub const COLUMNS_SEED: u64 = (WORD_S1 as u64) << 32 | WORD_S0 as u64;

/// takes one word after another,
#[inline(always)]
pub const fn fold_word(hash: u64, word: u64) -> u64 {
    mix_halves(hash ^ word, WORD_M0, WORD_M1)
}

/// and ends with this round. That of a single word is the word hash.
#[inline(always)]
pub const fn finish_columns(hash: u64) -> u64 {
    let y = mix_halves(hash ^ (hash >> 32), WORD_M2, WORD_M3);
    y ^ (y << 32)
}

/// The products of the low and of the high half of `word`, whose halves meet.
#[inline(always)]
const fn mix_halves(word: u64, low: u32, high: u32) -> u64 {
    // each factor is below 2^32, so no product overflows
    let a = (word as u32 as u64) * low as u64;
    let b = (word >> 32) * high as u64;
    a ^ b.rotate_left(32)
}

/// [`fold_word`] for `N` hashes at once. Every tier turns these products into those of its
/// 32-bit lanes; of the plain loop LLVM makes scalar code on ARM.
#[inline(always)]
pub fn fold_words<const N: usize>(hashes: Simd<u64, N>, words: Simd<u64, N>) -> Simd<u64, N> {
    mix_halves_of(hashes ^ words, WORD_M0, WORD_M1)
}

/// [`finish_columns`] for `N` hashes at once.
#[inline(always)]
pub fn finish_hashes<const N: usize>(hashes: Simd<u64, N>) -> Simd<u64, N> {
    let half = Simd::splat(32);
    let y = mix_halves_of(hashes ^ (hashes >> half), WORD_M2, WORD_M3);
    y ^ (y << half)
}

#[inline(always)]
fn mix_halves_of<const N: usize>(words: Simd<u64, N>, low: u32, high: u32) -> Simd<u64, N> {
    #[cfg(target_arch = "aarch64")]
    {
        use std::arch::aarch64::*;

        let src = words.to_array();
        let mut dst = [0u64; N];
        let mut i = 0usize;
        // Process 4 lanes at a time with NEON 32x32->64 `vmull_n_u32`/`vmull_high_n_u32` and
        // `vrev64q_u32`, avoiding scalarized 64-bit multiplies on AArch64.
        while i + 4 <= N {
            // SAFETY: `i + 4 <= N` guarantees 4 readable `u64`s at `src[i..]` and 4 writable
            // `u64`s at `dst[i..]`; all NEON intrinsics are baseline on AArch64.
            unsafe {
                let k = vld2q_u32(src.as_ptr().add(i) as *const u32);
                let a01 = vmull_n_u32(vget_low_u32(k.0), low);
                let a23 = vmull_high_n_u32(k.0, low);
                let b01 = vmull_n_u32(vget_low_u32(k.1), high);
                let b23 = vmull_high_n_u32(k.1, high);
                let rb01 = vreinterpretq_u64_u32(vrev64q_u32(vreinterpretq_u32_u64(b01)));
                let rb23 = vreinterpretq_u64_u32(vrev64q_u32(vreinterpretq_u32_u64(b23)));
                vst1q_u64(dst.as_mut_ptr().add(i), veorq_u64(a01, rb01));
                vst1q_u64(dst.as_mut_ptr().add(i + 2), veorq_u64(a23, rb23));
            }
            i += 4;
        }
        while i + 2 <= N {
            // SAFETY: `i + 2 <= N` guarantees 2 readable/writable `u64`s.
            unsafe {
                let k = vld2_u32(src.as_ptr().add(i) as *const u32);
                let a = vmull_n_u32(k.0, low);
                let b = vmull_n_u32(k.1, high);
                let rb = vreinterpretq_u64_u32(vrev64q_u32(vreinterpretq_u32_u64(b)));
                vst1q_u64(dst.as_mut_ptr().add(i), veorq_u64(a, rb));
            }
            i += 2;
        }
        while i < N {
            dst[i] = mix_halves(src[i], low, high);
            i += 1;
        }
        Simd::from_array(dst)
    }
    #[cfg(not(target_arch = "aarch64"))]
    {
        let half = Simd::splat(32);
        let a = (words & Simd::splat(u32::MAX as u64)) * Simd::splat(low as u64);
        let b = (words >> half) * Simd::splat(high as u64);
        a ^ ((b << half) | (b >> half))
    }
}

/// [`hash_word`] of 8 words: with AVX2 33 instructions, 17 with AVX-512, 79 with SSE2 and 44
/// with NEON, where the plain vectors would take 77.
#[inline(always)]
pub fn hash_lanes(words: &[u64; 8]) -> [u64; 8] {
    #[cfg(target_arch = "aarch64")]
    return crate::kernel::simd::hash_lanes(words);
    #[cfg(not(target_arch = "aarch64"))]
    finish_hashes(fold_words(
        Simd::splat(COLUMNS_SEED),
        Simd::from_array(*words),
    ))
    .to_array()
}

/// Seeded variant of [`hash_lanes`] mixing a per-execution `seed` into all 8 words in one vector
/// XOR before hashing.
#[inline(always)]
pub fn hash_lanes_seeded(words: &[u64; 8], seed: u64) -> [u64; 8] {
    let seeded = (Simd::from_array(*words) ^ Simd::splat(seed)).to_array();
    hash_lanes(&seeded)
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
pub(crate) mod tests {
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
    fn lanes_hash_like_words() {
        let words = [
            0,
            1,
            u64::MAX,
            1 << 63,
            1 << 32,
            u32::MAX as u64,
            7_000,
            !7_000,
        ];
        for turn in 0..8 {
            let mut words = words;
            words.rotate_left(turn);
            assert_eq!(hash_lanes(&words), words.map(hash_word));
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
    fn a_tag_index_is_bits_21_to_31() {
        let hash = 0xF0F0_0000_0000_0000u64 | (0x5A5u64 << 21);
        assert_eq!(tag_index(hash), 0x5A5);
        assert_eq!(tag_index(u64::MAX), 2047);
    }

    /// How far `counts` departs from a uniform spread, in standard deviations
    /// of the chi-square statistic of a random function with as many
    /// buckets: positive when keys cluster, negative when they spread more
    /// evenly than chance.
    pub(crate) fn chi_square_z(counts: &[u32]) -> f64 {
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

    /// Bucket counts of 2^16 hashes over six bit regions: the top 12 bits
    /// (partitions and the first slot bits), bits 53..42 (slot bits under
    /// 10 partition bits), bits 43..32 (deep slot bits of one large
    /// partition), the tag index, the top 6 bits jointly with the top 6
    /// tag-index bits, which shows a tag that follows the slot, and bits 17..6
    /// (the lines of a key map).
    fn region_counts(hash: impl Fn(u64) -> u64, pattern: Pattern) -> [Vec<u32>; 6] {
        let mut regions = [
            vec![0u32; 1 << 12],
            vec![0u32; 1 << 12],
            vec![0u32; 1 << 12],
            vec![0u32; 1 << 11],
            vec![0u32; 1 << 12],
            vec![0u32; 1 << 12],
        ];
        for i in 0..1u64 << 16 {
            let h = hash(pattern(i));
            regions[0][(h >> 52) as usize] += 1;
            regions[1][((h >> 42) & 0xFFF) as usize] += 1;
            regions[2][((h >> 32) & 0xFFF) as usize] += 1;
            regions[3][tag_index(h)] += 1;
            regions[4][((h >> 58) << 6 | (tag_index(h) >> 5) as u64) as usize] += 1;
            regions[5][((h >> 6) & 0xFFF) as usize] += 1;
        }
        regions
    }

    /// Structured keys must spread over partitions, slots and tags as a
    /// random function would. A random function keeps all 132 statistics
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

    /// Keys of two words with structure in either word.
    #[test]
    fn hashes_of_two_words_spread_structured_keys() {
        fn fixed(first: u64, second: u64) -> u64 {
            hash_fixed(&[first.to_le_bytes(), second.to_le_bytes()].concat())
        }
        fn columns(first: u64, second: u64) -> u64 {
            finish_columns(fold_word(fold_word(COLUMNS_SEED, first), second))
        }
        type Wide = fn(u64, u64) -> u64;
        let hashes: [(&str, Wide); 2] = [("fixed", fixed), ("columns", columns)];
        for ((name, pattern), (kind, wide)) in PATTERNS
            .into_iter()
            .flat_map(|pattern| hashes.map(|hash| (pattern, hash)))
        {
            for (half, hash) in [
                ("first", &(|k| wide(k, 0)) as &dyn Fn(u64) -> u64),
                ("second", &|k| wide(0, k)),
                ("both", &|k| wide(k, k)),
                ("a grid", &|k| wide(k & 0xFF, k >> 8)),
            ] {
                for (region, counts) in region_counts(hash, pattern).iter().enumerate() {
                    let z = chi_square_z(counts);
                    assert!(
                        z.abs() < 6.0,
                        "{name}, {kind}, {half}, region {region}: z = {z:.2}"
                    );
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

    #[test]
    fn execution_seeds_vary_and_seeded_lanes_match_scalar() {
        let seeds: Vec<u64> = (0..32).map(|_| next_execution_seed()).collect();
        assert!(seeds.iter().all(|&s| s != 0));
        let unique: HashSet<u64> = seeds.iter().copied().collect();
        assert_eq!(
            unique.len(),
            seeds.len(),
            "execution seeds must be distinct"
        );

        let words = [
            0u64,
            1,
            u64::MAX,
            0x0123_4567_89AB_CDEF,
            0xFEDC_BA98_7654_3210,
            1 << 40,
            (-42i64) as u64,
            0x5555_AAAA_3333_CCCC,
        ];
        for &seed in &seeds[..4] {
            let lanes = hash_lanes_seeded(&words, seed);
            for (i, &w) in words.iter().enumerate() {
                assert_eq!(lanes[i], hash_word_seeded(w, seed));
            }
            // Different seeds produce different hashes for the same input.
            let other = hash_lanes_seeded(&words, seeds[5]);
            assert_ne!(lanes, other);
        }
    }

    #[test]
    fn fold_words_and_finish_hashes_match_scalar_across_widths() {
        let samples = [
            0u64,
            1,
            u64::MAX,
            0x0123_4567_89AB_CDEF,
            0xFEDC_BA98_7654_3210,
            0x8000_0000_0000_0000,
            0x0000_0000_FFFF_FFFF,
            0xFFFF_FFFF_0000_0000,
        ];
        let initial = [
            COLUMNS_SEED,
            0x1111_2222_3333_4444,
            0x5555_6666_7777_8888,
            0x9999_AAAA_BBBB_CCCC,
            0xDDDD_EEEE_FFFF_0000,
            1,
            u64::MAX,
            0,
        ];

        macro_rules! check_width {
            ($n:literal) => {{
                let h = Simd::<u64, $n>::from_slice(&initial[..$n]);
                let w = Simd::<u64, $n>::from_slice(&samples[..$n]);
                let folded = fold_words(h, w).to_array();
                let finished = finish_hashes(Simd::from_array(folded)).to_array();
                for i in 0..$n {
                    let exp_fold = fold_word(initial[i], samples[i]);
                    assert_eq!(folded[i], exp_fold, "fold width={} lane={i}", $n);
                    assert_eq!(
                        finished[i],
                        finish_columns(exp_fold),
                        "finish width={} lane={i}",
                        $n
                    );
                }
            }};
        }

        check_width!(1);
        check_width!(2);
        check_width!(4);
        check_width!(8);
    }
}
