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

//! The texts among the columns of a key: their part in its hash, and their comparison.
//!
//! # Hash
//!
//! A text becomes two words, and these one of the words of its key, see [`crate::kernel::hash`]:
//! `first ^ fold_word(0, second)`. A text of up to 4 bytes lies in its view, so that no loop
//! follows its address. The head of the view, its length and its first 4 bytes, tells it from
//! all others, NULL included:
//!
//! ```text
//! bytes    first                                       second
//! 0..=4    head                                        0
//! 5..=8    head ^ the last 4 bytes * M2                0
//! 9..=16   head ^ the bytes 4..8 * M2                  the last 8 bytes
//! 17..=32  head ^ word 0 ^ the folded product          the last 8 bytes
//!          of word 1 and of head ^ word n-2
//! 33..     head ^ one half of 4 lanes of 64 bits       the other half
//! ```
//!
//! Without `M2`, 1 in 25 of the round numbers up to 65,535,000 shares its hash with another one, as
//! their lengths and their last digits differ in the same bits. A lane of a longer text takes
//! every fourth word of it, from stripes of 32 bytes, of which the last one overlaps the one
//! before.
//!
//! The loops write the two words of all texts of a chunk, and vectors join them. The heads give
//! the shortest and the longest text of the chunk, and these the loop: up to 16 bytes without a
//! branch, and beyond that with one for each class of lengths that the chunk has. A text has one
//! hash, whichever loop takes it. Instructions for a text, listed for x86-64 and retired on an Apple
//! M4 with its cycles, after those of the loops with rapidhash that went before:
//!
//! | bytes | AVX2 | M4 | M4 before | cycles | before |
//! |---|---|---|---|---|---|
//! | up to 4 | 4.9 | 8.6 | 12.0 | 1.6 | 2.0 |
//! | 8 | 13.6 | 18.4 | 31.3 | 2.8 | 5.1 |
//! | 12 | 14.6 | 22.4 | 31.3 | 3.9 | 5.1 |
//! | 1 to 16 | 27.6 | 32.9 | 43.3 | 5.0 | 7.0 |
//! | 16 to 25 | 29 | 33.9 | 37.3 | 5.4 | 5.8 |
//! | 36 | 32.6 | 47.9 | 61.3 | 8.5 | 9.7 |
//! | 100 | 63 | 87.9 | 135 | 14.9 | 18.4 |
//! | URLs, 33 to 200 | | 60.8 | 94.0 | 10.6 | 15.4 |
//!
//! # Comparison
//!
//! Two keys with one hash nearly always are equal, so that the loop runs to the end of a text
//! without a wrong guess but for its length. With AVX2 a text of 33 to 64 bytes takes 27
//! instructions, 13 of them for the bytes.

use crate::kernel::expr::equal_bytes;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::view::{prefix_of, View, KEY_MASK, LEN_MASK, MAX_TEXT_LEN, NULL_HEAD};
use crate::kernel::hash::{
    finish_columns, finish_hashes, fold_mul, fold_word, fold_words, hash_lanes, COLUMNS_SEED,
    WORD_M0, WORD_M1, WORD_M2,
};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{read_inline_tail, MAX_INLINE_TEXT_BYTES};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier, CHUNK};
use std::hint::select_unpredictable;
use std::simd::cmp::{SimdOrd, SimdPartialEq};
use std::simd::num::SimdUint;
use std::simd::{simd_swizzle, u32x8, u64x2, u64x4, u64x8, u8x16, u8x32};
use std::slice;

/// The bytes that a view has of its text.
const PREFIX_BYTES: usize = 4;

/// What the lanes of a text start with, so that the same words in two of them differ: the digits
/// of pi after those [`crate::kernel::hash`] uses.
const LANES: u64x4 = u64x4::from_array([
    0x082E_FA98_EC4E_6C89,
    0x4528_21E6_38D0_1377,
    0xBE54_66CF_34E9_0C6C,
    0xC0AC_29B7_C97C_50DD,
]);

/// What a factor of the folded product starts with: `M2` with its sign, which an instruction of
/// x86-64 holds.
const FACTOR: u64 = WORD_M2 as i32 as u64;

/// What a loop reads in place of a word that a text is too short for.
static ZERO: u64 = 0;

/// Adds texts of type `ty` to the hashes of their rows.
///
/// # Safety
/// The views are readable.
#[inline(always)]
pub unsafe fn fold(ty: SqlType, words: &mut [u64], values: &[View]) {
    // SAFETY: forwarded to the caller, in both calls.
    unsafe {
        if ty == SqlType::STRING {
            fold_texts::<1>(words, values);
        } else {
            fold_texts::<0>(words, values);
        }
    }
}

/// The word that [`fold`] folds for a VARCHAR.
///
/// # Safety
/// The view is readable.
#[inline(always)]
pub unsafe fn word_of(value: &View) -> u64 {
    // SAFETY: forwarded to the caller.
    let [first, second] = unsafe { split::<0, 0, { usize::MAX }>(value, value.head() & KEY_MASK) };
    first ^ fold_word(0, second)
}

/// The word that [`fold`] folds for any canonical UTF-8 byte slice (identical to [`word_of`] on
/// a `VARCHAR` [`View`] of the same bytes).
#[inline(always)]
pub fn word_of_utf8(bytes: &[u8]) -> u64 {
    let len = bytes.len().min(MAX_TEXT_LEN);
    let bytes = &bytes[..len];
    let head = (len as u64 & LEN_MASK) | ((prefix_of(bytes) as u64) << 32);
    let view = View::of_head(head, bytes.as_ptr() as u64);
    // SAFETY: `view` points to `len <= bytes.len()` readable bytes; `len <= 4` never dereferences.
    let [first, second] = unsafe { split::<0, 0, { usize::MAX }>(&view, head) };
    first ^ fold_word(0, second)
}

/// Final 64-bit hash for a single canonical UTF-8 text key, bit-for-bit identical to
/// `KeyReader`'s hash of a single-column `VARCHAR` key.
#[inline(always)]
pub fn hash_utf8(bytes: &[u8]) -> u64 {
    finish_columns(fold_word(COLUMNS_SEED, word_of_utf8(bytes)))
}

/// Vectorized single-key hash of up to [`CHUNK`] (256) UTF-8 `VARCHAR` views into `hashes`,
/// returning a 64-bit `null_mask` per 64-row word (bits set where `view.is_null()`).
///
/// Matches [`hash_utf8`] and `KeyReader`'s `VARCHAR` hash bit-for-bit across all SIMD tiers.
///
/// # Safety
/// Every view in `views` is readable and `views.len() <= CHUNK`.
#[inline(always)]
pub unsafe fn hash_utf8_chunk(views: &[View], hashes: &mut [u64; CHUNK]) -> [u64; 4] {
    let len = views.len().min(CHUNK);
    let views = &views[..len];
    let (mut firsts, mut seconds) = ([0u64; CHUNK], [0u64; CHUNK]);
    let (shortest, longest, null_masks) = read_heads_and_nulls(views, &mut firsts);
    macro_rules! split_from {
        ($min:literal, $max:expr) => {
            // SAFETY: every non-null text has `$min`..=`$max` bytes (NULL has len 0); rest from caller.
            unsafe { split_all::<0, $min, { $max }>(views, &mut firsts, &mut seconds) }
        };
    }
    match (shortest, longest) {
        (_, ..=4) => (),
        (5.., ..=8) => split_from!(5, 8),
        (_, ..=8) => split_from!(0, 8),
        (9.., ..=16) => split_from!(9, 16),
        (5.., ..=16) => split_from!(5, 16),
        (_, ..=16) => split_from!(0, 16),
        (17.., ..=32) => split_from!(17, 32),
        (9.., ..=32) => split_from!(9, 32),
        (33.., ..=64) => split_from!(33, 64),
        _ => split_from!(0, usize::MAX),
    }
    let has_seconds = longest > 8;
    let seed = u64x8::splat(COLUMNS_SEED);
    let zero = u64x8::splat(0);
    let (lanes, rest) = hashes[..len].as_chunks_mut::<8>();
    let whole = 8 * lanes.len();
    let texts = lanes.iter_mut().zip(firsts.as_chunks::<8>().0);
    if has_seconds {
        for ((dst, first), second) in texts.zip(seconds.as_chunks::<8>().0) {
            let second = fold_words(zero, u64x8::from_array(*second));
            let text = u64x8::from_array(*first) ^ second;
            *dst = finish_hashes(fold_words(seed, text)).to_array();
        }
    } else {
        for (dst, first) in texts {
            *dst = hash_lanes(first);
        }
    }
    for (dst, (&first, &second)) in rest
        .iter_mut()
        .zip(firsts[whole..len].iter().zip(&seconds[whole..len]))
    {
        let second = if has_seconds { fold_word(0, second) } else { 0 };
        *dst = finish_columns(fold_word(COLUMNS_SEED, first ^ second));
    }
    null_masks
}

/// Like [`read_heads`], also extracting 64-bit NULL masks (4 words of 64 rows) in the same
/// 8-wide SIMD pass over `views`.
#[inline(always)]
fn read_heads_and_nulls(values: &[View], heads: &mut [u64; CHUNK]) -> (usize, usize, [u64; 4]) {
    const { assert!(CHUNK == 256) };
    let (mut shortest, mut longest) = (u32x8::splat(u32::MAX), u32x8::splat(0));
    let mut null_masks = [0u64; 4];
    let vkey = u64x8::splat(KEY_MASK);
    let vlen = u64x8::splat(LEN_MASK);
    let vnull_flag = u64x8::splat(NULL_HEAD);
    let vzero = u64x8::splat(0);
    let (whole, rest) = values.as_chunks::<8>();
    let (lanes, _) = heads.as_chunks_mut::<8>();
    for (w, (v_word, h_word)) in whole.chunks(8).zip(lanes.chunks_mut(8)).enumerate() {
        let mut word_nm = 0u64;
        for (sub, (v8, h8)) in v_word.iter().zip(h_word).enumerate() {
            const { assert!(size_of::<[View; 8]>() == size_of::<[u64x8; 2]>()) };
            // SAFETY: a view is a head and an address, two words.
            let [low, high] = unsafe { (&raw const *v8).cast::<[u64x8; 2]>().read_unaligned() };
            let (head, _) = low.deinterleave(high);
            *h8 = (head & vkey).to_array();
            let len = (head & vlen).cast();
            shortest = shortest.simd_min(len);
            longest = longest.simd_max(len);
            word_nm |= (head & vnull_flag).simd_ne(vzero).to_bitmask() << (sub * 8);
        }
        null_masks[w] = word_nm;
    }
    let (mut shortest, mut longest) = (shortest.reduce_min(), longest.reduce_max());
    let base = whole.len() * 8;
    for (j, value) in rest.iter().enumerate() {
        let row = base + j;
        heads[row] = value.head() & KEY_MASK;
        shortest = shortest.min(value.len() as u32);
        longest = longest.max(value.len() as u32);
        if value.is_null() {
            null_masks[row >> 6] |= 1u64 << (row & 63);
        }
    }
    (shortest as usize, longest as usize, null_masks)
}

/// [`fold`] for texts of `1 << UNIT` bytes per unit.
///
/// # Safety
/// As for [`fold`].
#[inline(always)]
unsafe fn fold_texts<const UNIT: u32>(words: &mut [u64], values: &[View]) {
    let (mut firsts, mut seconds) = ([0; CHUNK], [0; CHUNK]);
    for (words, values) in words.chunks_mut(CHUNK).zip(values.chunks(CHUNK)) {
        let (shortest, longest) = read_heads(values, &mut firsts);
        let (shortest, longest) = (shortest << UNIT, longest << UNIT);
        macro_rules! split_from {
            ($min:literal, $max:expr) => {
                // SAFETY: the texts have `$min` to `$max` bytes; the rest is forwarded to the
                // caller.
                unsafe { split_all::<UNIT, $min, { $max }>(values, &mut firsts, &mut seconds) }
            };
        }
        match (shortest, longest) {
            (_, ..=4) => (),
            (5.., ..=8) => split_from!(5, 8),
            (_, ..=8) => split_from!(0, 8),
            (9.., ..=16) => split_from!(9, 16),
            (5.., ..=16) => split_from!(5, 16),
            (_, ..=16) => split_from!(0, 16),
            (17.., ..=32) => split_from!(17, 32),
            (9.., ..=32) => split_from!(9, 32),
            (33.., ..=64) => split_from!(33, 64),
            _ => split_from!(0, usize::MAX),
        }
        let has_seconds = longest > 8;
        let (lanes, rest) = words.as_chunks_mut::<8>();
        let whole = 8 * lanes.len();
        let texts = lanes.iter_mut().zip(firsts.as_chunks::<8>().0);
        if has_seconds {
            for ((words, first), second) in texts.zip(seconds.as_chunks::<8>().0) {
                let second = fold_words(u64x8::splat(0), u64x8::from_array(*second));
                let text = u64x8::from_array(*first) ^ second;
                *words = fold_words(u64x8::from_array(*words), text).to_array();
            }
        } else {
            for (words, first) in texts {
                let text = u64x8::from_array(*first);
                *words = fold_words(u64x8::from_array(*words), text).to_array();
            }
        }
        let texts = firsts.iter().zip(&seconds).skip(whole);
        for (word, (first, &second)) in rest.iter_mut().zip(texts) {
            let second = if has_seconds { fold_word(0, second) } else { 0 };
            *word = fold_word(*word, first ^ second);
        }
    }
}

/// Writes what the head of each of at most [`CHUNK`] views says of its key to `heads`, and
/// returns the units of the shortest and of the longest text.
#[inline(always)]
fn read_heads(values: &[View], heads: &mut [u64; CHUNK]) -> (usize, usize) {
    let (mut shortest, mut longest) = (u32x8::splat(u32::MAX), u32x8::splat(0));
    let (whole, rest) = values.as_chunks::<8>();
    let (lanes, _) = heads.as_chunks_mut::<8>();
    for (values, heads) in whole.iter().zip(lanes) {
        const { assert!(size_of::<[View; 8]>() == size_of::<[u64x8; 2]>()) };
        // SAFETY: a view is a head and an address, two words.
        let [low, high] = unsafe { (&raw const *values).cast::<[u64x8; 2]>().read_unaligned() };
        let (head, _) = low.deinterleave(high);
        *heads = (head & u64x8::splat(KEY_MASK)).to_array();
        // SSE2 and AVX2 lack the smaller of two words of 64 bits
        let len = (head & u64x8::splat(LEN_MASK)).cast();
        shortest = shortest.simd_min(len);
        longest = longest.simd_max(len);
    }
    let (mut shortest, mut longest) = (shortest.reduce_min(), longest.reduce_max());
    let heads = heads.get_mut(whole.len() * 8..).unwrap_or_default();
    for (value, head) in rest.iter().zip(heads) {
        *head = value.head() & KEY_MASK;
        shortest = shortest.min(value.len() as u32);
        longest = longest.max(value.len() as u32);
    }
    (shortest as usize, longest as usize)
}

/// Writes the two words of texts of `MIN` to `MAX` bytes. `firsts` has their heads, and no one
/// reads `seconds` of texts of up to 8 bytes.
///
/// # Safety
/// As for [`split`].
#[inline(always)]
unsafe fn split_all<const UNIT: u32, const MIN: usize, const MAX: usize>(
    values: &[View],
    firsts: &mut [u64; CHUNK],
    seconds: &mut [u64; CHUNK],
) {
    const PREFETCH_DIST: usize = 8;
    let len = values.len().min(CHUNK);
    for i in 0..len {
        if MAX > PREFIX_BYTES && i + PREFETCH_DIST < len {
            let pf = &values[i + PREFETCH_DIST];
            let pf_len = pf.len() << UNIT;
            if pf_len > PREFIX_BYTES {
                let addr = pf.address() as *const u8;
                prefetch_read(addr);
                if MAX > 64 && pf_len > 64 {
                    prefetch_read(addr.wrapping_add(64));
                    if pf_len > 128 {
                        prefetch_read(addr.wrapping_add(pf_len - 32));
                    }
                }
            }
        }
        // SAFETY: `i < len <= CHUNK`; forwarded to the caller.
        let words = unsafe { split::<UNIT, MIN, MAX>(&values[i], firsts[i]) };
        firsts[i] = words[0];
        if MAX > 8 {
            seconds[i] = words[1];
        }
    }
}

/// The two words of a text of `1 << UNIT` bytes per unit whose view has `head`.
///
/// # Safety
/// The view is readable, and the text has `MIN` to `MAX` bytes.
#[inline(always)]
unsafe fn split<const UNIT: u32, const MIN: usize, const MAX: usize>(
    value: &View,
    head: u64,
) -> [u64; 2] {
    let len = ((head & LEN_MASK) as usize) << UNIT;
    let text = value.address() as *const u8;
    // SAFETY: each read is one of `size_of::<T>()` bytes inside of a text that has them.
    let word = |at: usize| unsafe { text.add(at).cast::<u64>().read_unaligned() };
    let stripe = |at: usize| unsafe { text.add(at).cast::<u64x4>().read_unaligned() };
    let spread = |half: *const u8| {
        // SAFETY: as above, or `half` is that of a zero.
        let half = unsafe { half.cast::<u32>().read_unaligned() };
        half.wrapping_mul(WORD_M2) as u64
    };
    if MAX <= 16 {
        // no branch: a shorter text reads zeros
        let zero = (&raw const ZERO).cast::<u8>();
        let at = if MIN > 8 {
            4
        } else {
            select_unpredictable(len > 8, 4, len.wrapping_sub(4))
        };
        let mut half = text.wrapping_add(at);
        if MIN <= PREFIX_BYTES {
            half = select_unpredictable(len > PREFIX_BYTES, half, zero);
        }
        let mut last = text.wrapping_add(len).wrapping_sub(8);
        if MIN <= 8 {
            last = select_unpredictable(len > 8, last, zero);
        }
        // SAFETY: the last 8 bytes of a text that has them, or the zero.
        let last = unsafe { last.cast::<u64>().read_unaligned() };
        return [head ^ spread(half), last];
    }
    if MIN <= 16 && len <= 16 {
        return if MIN <= PREFIX_BYTES && len <= PREFIX_BYTES {
            [head, 0]
        } else if MIN <= 8 && len <= 8 {
            [head ^ spread(text.wrapping_add(len - 4)), 0]
        } else {
            [head ^ spread(text.wrapping_add(4)), word(len - 8)]
        };
    }
    if MAX <= 32 || MIN <= 32 && len <= 32 {
        // a factor of 0 would hide the other one: no valid text has these words
        let middle = fold_mul(word(8) ^ FACTOR, word(len - 16) ^ head);
        return [head ^ word(0) ^ middle, word(len - 8)];
    }
    let mut lanes = mix(LANES ^ stripe(0));
    if MAX > 64 {
        let mut at = 32;
        while at < len - 32 {
            lanes = mix(lanes ^ stripe(at));
            at += 32;
        }
    }
    lanes = mix(lanes ^ stripe(len - 32));
    let low = simd_swizzle!(lanes, [0, 1]);
    // turned, as the lanes of a text that changes in two places could cancel each other out
    let high = simd_swizzle!(lanes, [2, 3]);
    let half = u64x2::splat(32);
    let [first, second] = (low ^ (high << half | high >> half)).to_array();
    [head ^ first, second]
}

/// A round of the hash of a long text. The product of the high half of a lane goes to another
/// one, which costs no more than to turn it, and an addition where the other needs two steps on
/// ARM.
#[inline(always)]
fn mix(lanes: u64x4) -> u64x4 {
    let low = (lanes & u64x4::splat(u32::MAX as u64)) * u64x4::splat(WORD_M0 as u64);
    let high = (lanes >> u64x4::splat(32)) * u64x4::splat(WORD_M1 as u64);
    low + simd_swizzle!(high, [2, 3, 0, 1])
}

/// Clears `is_equal` for each of `values`, views of type `ty`, whose text is not the one in the
/// view at `offset` of the row at the same place of `rows`; NULL equals NULL.
///
/// # Safety
/// The views and their texts are readable.
pub unsafe fn compare(
    tier: Tier,
    ty: SqlType,
    values: impl Iterator<Item = *const View>,
    rows: &[u64],
    offset: usize,
    is_equal: &mut [bool],
) {
    if ty == SqlType::STRING {
        dispatch(tier, Compare::<_, 1> { values, rows, offset, is_equal });
    } else {
        dispatch(tier, Compare::<_, 0> { values, rows, offset, is_equal });
    }
}

/// [`compare`] for texts of `1 << UNIT` bytes per unit.
struct Compare<'a, V, const UNIT: u32> {
    values: V,
    rows: &'a [u64],
    offset: usize,
    is_equal: &'a mut [bool],
}

impl<V: Iterator<Item = *const View>, const UNIT: u32> SimdTask for Compare<'_, V, UNIT> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { values, rows, offset, is_equal } = self;
        for ((value, &row), is_equal) in values.zip(rows).zip(is_equal) {
            let other = (row as usize + offset) as *const View;
            // SAFETY: the caller of `compare` vouches for the views,
            let (value, other) = unsafe { (value.read_unaligned(), other.read_unaligned()) };
            let has_same_head = (value.head() ^ other.head()) & KEY_MASK == 0;
            let len = value.len() << UNIT;
            let is_same = has_same_head && {
                len <= PREFIX_BYTES || {
                    let bytes = |view: View| {
                        // SAFETY: and for their texts, which have one length.
                        unsafe { slice::from_raw_parts(view.address() as *const u8, len) }
                    };
                    equal_bytes(bytes(value), bytes(other))
                }
            };
            if !is_same {
                *is_equal = false;
            }
        }
    }
}

/// Mask applied to a 16-byte inline key-row text slot when comparing two stored rows: ignores
/// only the ASCII hint bit in word 0 and compares all 64 bits of word 1 (inline tail or pointer).
const INLINE_KEY_MASK: u64x2 = u64x2::from_array([KEY_MASK, u64::MAX]);

/// Compares incoming input [`View`]s (`values`) against stored inline-text key-row slots at
/// `offset` of `rows`. Texts of `<= 12` bytes compare in registers against word 1 of the key row
/// without chasing any pointer on the table side.
///
/// # Safety
/// `values` point to readable input [`View`]s and `rows` hold inline-packed key-row text slots of
/// type `ty` at `offset`.
pub unsafe fn compare_inline(
    tier: Tier,
    ty: SqlType,
    values: impl Iterator<Item = *const View>,
    rows: &[u64],
    offset: usize,
    is_equal: &mut [bool],
) {
    if ty == SqlType::STRING {
        dispatch(
            tier,
            CompareInline::<_, 1> { values, rows, offset, is_equal },
        );
    } else {
        dispatch(
            tier,
            CompareInline::<_, 0> { values, rows, offset, is_equal },
        );
    }
}

struct CompareInline<'a, V, const UNIT: u32> {
    values: V,
    rows: &'a [u64],
    offset: usize,
    is_equal: &'a mut [bool],
}

impl<V: Iterator<Item = *const View>, const UNIT: u32> SimdTask for CompareInline<'_, V, UNIT> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        const PREFETCH_DIST: usize = 8;
        let Self { values, rows, offset, is_equal } = self;
        let prime = PREFETCH_DIST.min(rows.len());
        for &pf_row in &rows[..prime] {
            // SAFETY: caller vouches for every row's inline-packed text slot at `offset`.
            unsafe { prefetch_inline_slot::<UNIT>(pf_row, offset) };
        }
        for (i, ((value, &row), is_equal)) in values.zip(rows).zip(is_equal).enumerate() {
            if i + PREFETCH_DIST < rows.len() {
                // SAFETY: `i + PREFETCH_DIST < rows.len()`.
                unsafe { prefetch_inline_slot::<UNIT>(rows[i + PREFETCH_DIST], offset) };
            }
            let other = (row as usize + offset) as *const View;
            // SAFETY: caller vouches for both views and their payloads.
            let (value, other) = unsafe { (value.read_unaligned(), other.read_unaligned()) };
            let has_same_head = (value.head() ^ other.head()) & KEY_MASK == 0;
            let len = value.len() << UNIT;
            let is_same = has_same_head && {
                if len <= PREFIX_BYTES {
                    true
                } else if len <= MAX_INLINE_TEXT_BYTES {
                    // SAFETY: `value` is a live input view of `len` bytes; `other.address()` holds
                    // bytes `4..len` zero-padded in LE.
                    unsafe { read_inline_tail(value.address(), len) == other.address() }
                } else {
                    let bytes = |view: View| {
                        // SAFETY: `len > 12`, so both views point to `len` readable bytes.
                        unsafe { slice::from_raw_parts(view.address() as *const u8, len) }
                    };
                    equal_bytes(bytes(value), bytes(other))
                }
            };
            if !is_same {
                *is_equal = false;
            }
        }
    }
}

/// Prefetches the out-of-line text payload (and second cache line when `> 64` bytes) of a stored
/// inline-packed key-row slot at `row + offset`.
///
/// # Safety
/// `row + offset` holds a valid inline-packed `View` slot.
#[inline(always)]
unsafe fn prefetch_inline_slot<const UNIT: u32>(row: u64, offset: usize) {
    // SAFETY: forwarded to the caller.
    let view = unsafe { ((row as usize + offset) as *const View).read_unaligned() };
    let len = view.len() << UNIT;
    if len > MAX_INLINE_TEXT_BYTES {
        let addr = view.address() as *const u8;
        prefetch_read(addr);
        if len > 64 {
            prefetch_read(addr.wrapping_add(64));
        }
    }
}

/// Compares two slices of stored inline-text key rows (`own` and `rows` at `offset`) with
/// sliding-window prefetching on both sides to avoid overflowing CPU line-fill buffers during
/// hash-table merges.
///
/// # Safety
/// Both `own` and `rows` hold valid inline-packed key-row text slots of type `ty` at `offset`.
pub unsafe fn compare_stored_inline_rows(
    tier: Tier,
    ty: SqlType,
    own: &[u64],
    rows: &[u64],
    offset: usize,
    is_equal: &mut [bool],
) {
    if ty == SqlType::STRING {
        dispatch(
            tier,
            CompareStoredInlineRows::<1> { own, rows, offset, is_equal },
        );
    } else {
        dispatch(
            tier,
            CompareStoredInlineRows::<0> { own, rows, offset, is_equal },
        );
    }
}

struct CompareStoredInlineRows<'a, const UNIT: u32> {
    own: &'a [u64],
    rows: &'a [u64],
    offset: usize,
    is_equal: &'a mut [bool],
}

impl<const UNIT: u32> SimdTask for CompareStoredInlineRows<'_, UNIT> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        const PREFETCH_DIST: usize = 8;
        let Self { own, rows, offset, is_equal } = self;
        let len = own.len().min(rows.len()).min(is_equal.len());
        let prime = PREFETCH_DIST.min(len);
        for i in 0..prime {
            // SAFETY: `i < len`, caller vouches for both stored rows.
            unsafe {
                prefetch_inline_slot::<UNIT>(own[i], offset);
                prefetch_inline_slot::<UNIT>(rows[i], offset);
            }
        }
        for i in 0..len {
            if i + PREFETCH_DIST < len {
                // SAFETY: `i + PREFETCH_DIST < len`.
                unsafe {
                    prefetch_inline_slot::<UNIT>(own[i + PREFETCH_DIST], offset);
                    prefetch_inline_slot::<UNIT>(rows[i + PREFETCH_DIST], offset);
                }
            }
            // SAFETY: both slots hold 16-byte inline-packed text key entries (caller).
            let same = unsafe {
                is_same_stored_inline_unit::<UNIT>(
                    (own[i] as usize + offset) as *const [u64; 2],
                    (rows[i] as usize + offset) as *const [u64; 2],
                )
            };
            if !same {
                is_equal[i] = false;
            }
        }
    }
}

/// Compares two stored inline-text key-row slots (`values` against `rows` at `offset`).
///
/// For all `<= 12`-byte texts (and pointer-identical `> 12`-byte texts), equality resolves in a
/// single 16-byte SIMD vector comparison with zero pointer chases and zero loops.
///
/// # Safety
/// Both `values` and `rows` at `offset` hold valid inline-packed key-row text slots of type `ty`.
#[cfg(test)]
pub unsafe fn compare_stored_inline(
    tier: Tier,
    ty: SqlType,
    values: impl Iterator<Item = *const View>,
    rows: &[u64],
    offset: usize,
    is_equal: &mut [bool],
) {
    if ty == SqlType::STRING {
        dispatch(
            tier,
            CompareStoredInline::<_, 1> { values, rows, offset, is_equal },
        );
    } else {
        dispatch(
            tier,
            CompareStoredInline::<_, 0> { values, rows, offset, is_equal },
        );
    }
}

#[cfg(test)]
struct CompareStoredInline<'a, V, const UNIT: u32> {
    values: V,
    rows: &'a [u64],
    offset: usize,
    is_equal: &'a mut [bool],
}

#[cfg(test)]
impl<V: Iterator<Item = *const View>, const UNIT: u32> SimdTask
    for CompareStoredInline<'_, V, UNIT>
{
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { values, rows, offset, is_equal } = self;
        for ((value, &row), is_equal) in values.zip(rows).zip(is_equal) {
            // SAFETY: both slots hold 16-byte inline-packed text key entries (caller).
            let same = unsafe {
                is_same_stored_inline_unit::<UNIT>(
                    value as *const [u64; 2],
                    (row as usize + offset) as *const [u64; 2],
                )
            };
            if !same {
                *is_equal = false;
            }
        }
    }
}

/// Compares `len` readable bytes at `a` and `b` using a closure-free `#[inline(always)]` SIMD
/// loop (safe inside `#[target_feature]` `SimdTask::run` with zero outlined helpers).
///
/// # Safety
/// Both `a` and `b` point to at least `len` readable bytes.
#[inline(always)]
pub unsafe fn equal_view_bytes(a: *const u8, b: *const u8, len: usize) -> bool {
    if a == b {
        return true;
    }
    // SAFETY: caller guarantees `a` and `b` point to at least `len` readable bytes.
    unsafe {
        if len >= 32 {
            let mut i = 0usize;
            while i + 32 <= len {
                let va = u8x32::from_array((a.add(i) as *const [u8; 32]).read_unaligned());
                let vb = u8x32::from_array((b.add(i) as *const [u8; 32]).read_unaligned());
                if va != vb {
                    return false;
                }
                i += 32;
            }
            if i < len {
                let tail = len - 32;
                let va = u8x32::from_array((a.add(tail) as *const [u8; 32]).read_unaligned());
                let vb = u8x32::from_array((b.add(tail) as *const [u8; 32]).read_unaligned());
                return va == vb;
            }
            return true;
        }
        if len >= 16 {
            let mut i = 0usize;
            while i + 16 <= len {
                let va = u8x16::from_array((a.add(i) as *const [u8; 16]).read_unaligned());
                let vb = u8x16::from_array((b.add(i) as *const [u8; 16]).read_unaligned());
                if va != vb {
                    return false;
                }
                i += 16;
            }
            if i < len {
                let tail = len - 16;
                let va = u8x16::from_array((a.add(tail) as *const [u8; 16]).read_unaligned());
                let vb = u8x16::from_array((b.add(tail) as *const [u8; 16]).read_unaligned());
                return va == vb;
            }
            return true;
        }
        if len >= 8 {
            return (a as *const u64).read_unaligned() == (b as *const u64).read_unaligned()
                && (a.add(len - 8) as *const u64).read_unaligned()
                    == (b.add(len - 8) as *const u64).read_unaligned();
        }
        if len >= 4 {
            return (a as *const u32).read_unaligned() == (b as *const u32).read_unaligned()
                && (a.add(len - 4) as *const u32).read_unaligned()
                    == (b.add(len - 4) as *const u32).read_unaligned();
        }
        for i in 0..len {
            if *a.add(i) != *b.add(i) {
                return false;
            }
        }
        true
    }
}

/// Compares an input `VARCHAR` [`View`] against an inline-packed stored key-row slot without
/// `pack_inline_text` or `SqlType::STRING` branching.
///
/// # Safety
/// `value` is a readable `VARCHAR` input view and `other` is an inline-packed stored `VARCHAR`
/// view whose out-of-line payload (when `len > 12`) remains readable.
#[inline(always)]
pub unsafe fn is_same_varchar_view_and_stored_inline(value: View, other: View) -> bool {
    if (value.head() ^ other.head()) & KEY_MASK != 0 {
        return false;
    }
    let len = value.len();
    if len <= PREFIX_BYTES {
        true
    } else if len <= MAX_INLINE_TEXT_BYTES {
        // SAFETY: `value` is a live input view of `len` bytes; `other.address()` holds bytes
        // `4..len` zero-padded in LE.
        unsafe { read_inline_tail(value.address(), len) == other.address() }
    } else {
        // SAFETY: `len > 12`, so both views point to `len` readable bytes.
        unsafe {
            equal_view_bytes(
                value.address() as *const u8,
                other.address() as *const u8,
                len,
            )
        }
    }
}

/// Compares a live input [`View`] directly against an inline-packed stored key-row [`View`] of
/// type `ty` without calling `pack_inline_text` on hits.
///
/// # Safety
/// `value` is a valid live input [`View`] of type `ty`, and `other` is a valid inline-packed
/// key-row slot of type `ty` whose out-of-line payload (when `len > 12`) remains readable.
#[inline(always)]
pub unsafe fn is_same_view_and_stored_inline(ty: SqlType, value: View, other: View) -> bool {
    let has_same_head = (value.head() ^ other.head()) & KEY_MASK == 0;
    if !has_same_head {
        return false;
    }
    let len = if ty == SqlType::STRING {
        value.len() << 1
    } else {
        value.len()
    };
    if len <= PREFIX_BYTES {
        true
    } else if len <= MAX_INLINE_TEXT_BYTES {
        // SAFETY: `value` is a live input view of `len` bytes; `other.address()` holds bytes
        // `4..len` zero-padded in LE.
        unsafe { read_inline_tail(value.address(), len) == other.address() }
    } else {
        // SAFETY: `len > 12`, so both views point to `len` readable bytes.
        unsafe {
            equal_view_bytes(
                value.address() as *const u8,
                other.address() as *const u8,
                len,
            )
        }
    }
}

/// Prefetches the out-of-line text payload of an inline-packed stored key-row slot at `row + offset`.
///
/// # Safety
/// `row + offset` holds a valid inline-packed `View` slot of type `ty`.
#[inline(always)]
pub unsafe fn prefetch_inline_text_slot(ty: SqlType, row: u64, offset: usize) {
    // SAFETY: forwarded to the caller.
    unsafe {
        if ty == SqlType::STRING {
            prefetch_inline_slot::<1>(row, offset);
        } else {
            prefetch_inline_slot::<0>(row, offset);
        }
    }
}

/// Compares two 16-byte inline-packed `VARCHAR` slots (`a` and `b`) without `SqlType` branching.
///
/// # Safety
/// Both pointers reference 16-byte inline-packed key-row `VARCHAR` slots whose out-of-line
/// payloads (when `len > 12`) remain readable.
#[inline(always)]
pub unsafe fn is_same_stored_inline_varchar(a: *const u8, b: *const u8) -> bool {
    // SAFETY: forwarded to the caller.
    unsafe { is_same_stored_inline_unit::<0>(a as *const [u64; 2], b as *const [u64; 2]) }
}

/// Compares two 16-byte inline-packed text slots (`a` and `b`) of type `ty`.
///
/// # Safety
/// Both pointers reference 16-byte inline-packed key-row text slots of type `ty`, whose out-of-line
/// payloads (when `size > 12`) remain readable.
#[inline(always)]
pub unsafe fn is_same_stored_inline(ty: SqlType, a: *const u8, b: *const u8) -> bool {
    // SAFETY: forwarded to the caller, in both arms.
    unsafe {
        if ty == SqlType::STRING {
            is_same_stored_inline_unit::<1>(a as *const [u64; 2], b as *const [u64; 2])
        } else {
            is_same_stored_inline_unit::<0>(a as *const [u64; 2], b as *const [u64; 2])
        }
    }
}

#[inline(always)]
unsafe fn is_same_stored_inline_unit<const UNIT: u32>(
    a_ptr: *const [u64; 2],
    b_ptr: *const [u64; 2],
) -> bool {
    // SAFETY: forwarded to the caller.
    let va = u64x2::from_array(unsafe { a_ptr.read_unaligned() });
    let vb = u64x2::from_array(unsafe { b_ptr.read_unaligned() });
    let diff = (va ^ vb) & INLINE_KEY_MASK;
    if diff == u64x2::splat(0) {
        return true;
    }
    let a = va.to_array();
    let len = ((a[0] & LEN_MASK) as usize) << UNIT;
    if len <= MAX_INLINE_TEXT_BYTES || diff.to_array()[0] != 0 {
        return false;
    }
    let b = vb.to_array();
    // SAFETY: `len > 12` and heads match, so word 1 in both slots is a valid pointer to `len` bytes.
    unsafe { equal_view_bytes(a[1] as *const u8, b[1] as *const u8, len) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::view::{Encoding, Utf16, Utf8};
    use crate::kernel::hash::{finish_columns, COLUMNS_SEED};
    use crate::kernel::simd::Isa;
    use crate::kernel::test_seed;
    use crate::kernel::text_words::tests::assert_texts_spread;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::collections::HashSet;
    use std::mem::offset_of;
    use std::ops::RangeInclusive;

    fn tiers() -> impl Iterator<Item = Tier> {
        let tiers = Isa::ALL.iter().filter(|isa| isa.is_supported());
        tiers.map(|&isa| Tier::new(isa).unwrap())
    }

    struct Fold<'a>(SqlType, &'a mut [u64], &'a [View]);

    impl SimdTask for Fold<'_> {
        type Output = ();

        #[inline(always)]
        fn run<S: Simd>(self, _simd: S) {
            // SAFETY: the texts live to the end of the test.
            unsafe { fold(self.0, self.1, self.2) }
        }
    }

    /// A row with a key behind a word.
    #[repr(C)]
    struct Row(u64, View);

    /// Texts of units that `unit` makes of a number, in memory of their own.
    struct Texts<E: Encoding>(Vec<Option<Vec<E::Unit>>>);

    impl<E: Encoding> Texts<E> {
        /// As many texts as a loop of whole chunks and a rest need, of `lens` units, or of
        /// fewer or more one time in 400. Many are equal, or nearly.
        fn random(rng: &mut StdRng, lens: RangeInclusive<usize>, unit: fn(u8) -> E::Unit) -> Self {
            let mut texts: Vec<Option<Vec<E::Unit>>> = vec![None, Some(vec![])];
            while texts.len() < 2 * CHUNK + 9 {
                let lens = if rng.random_range(0..400) == 0 {
                    0..=80
                } else {
                    lens.clone()
                };
                let len = rng.random_range(lens);
                let mut text: Vec<_> = (0..len as u8).map(unit).collect();
                if let Some(at) = rng.random_range(0..2 * len + 1).checked_sub(len + 1) {
                    text[at] = unit(b'x'.wrapping_add(at as u8));
                }
                texts.push(Some(text));
            }
            texts.rotate_left(rng.random_range(0..2));
            Self(texts)
        }

        fn views(&self, rng: &mut StdRng) -> Vec<View> {
            let view = |text: &Option<Vec<E::Unit>>| match text {
                None => View::NULL,
                // a text need not know that it is ASCII
                Some(text) => {
                    let is_ascii = E::is_ascii(text) && rng.random();
                    View::text::<E>(text, is_ascii).unwrap()
                }
            };
            self.0.iter().map(view).collect()
        }
    }

    fn check<E: Encoding>(unit: fn(u8) -> E::Unit) {
        let mut rng = StdRng::seed_from_u64(test_seed());
        for lens in [
            0..=2,
            0..=4,
            1..=8,
            4..=8,
            8..=16,
            3..=16,
            8..=32,
            16..=64,
            17..=32,
            33..=64,
            5..=20,
            1..=70,
            60..=250,
        ] {
            let texts = Texts::<E>::random(&mut rng, lens.clone(), unit);
            let views = texts.views(&mut rng);
            for tier in tiers() {
                let hash = |views: &[View]| {
                    let mut words = vec![COLUMNS_SEED; views.len()];
                    dispatch(tier, Fold(E::TYPE, &mut words, views));
                    words
                };
                let together = hash(&views);
                for (row, view) in views.iter().enumerate() {
                    let alone = hash(&[*view])[0];
                    assert_eq!(together[row], alone, "{} {lens:?} {row}", tier.isa().name());
                    if E::TYPE == SqlType::VARCHAR {
                        // SAFETY: the text lives.
                        let word = unsafe { word_of(view) };
                        assert_eq!(alone, fold_word(COLUMNS_SEED, word), "{lens:?} {row}");
                    }
                }
                // NULL is another key than the empty text
                let found = |text: &Option<Vec<E::Unit>>| {
                    together[texts.0.iter().position(|it| it == text).unwrap()]
                };
                assert_ne!(found(&None), found(&Some(vec![])));
            }

            // each row against one of the others, most of the time an equal one
            let others = Texts::<E>(texts.0.clone());
            let stored: Vec<_> = others
                .views(&mut rng)
                .into_iter()
                .map(|view| Row(7, view))
                .collect();
            let at: Vec<u32> = (0..views.len() as u32)
                .filter(|_| rng.random_range(0..9) > 0)
                .collect();
            let picked: Vec<usize> = at
                .iter()
                .map(|&at| match rng.random_range(0..3) {
                    0 => rng.random_range(0..stored.len()),
                    _ => at as usize,
                })
                .collect();
            let rows: Vec<_> = picked
                .iter()
                .map(|&row| &raw const stored[row] as u64)
                .collect();
            let mut is_equal: Vec<bool> = at.iter().map(|_| rng.random_range(0..9) > 0).collect();
            let expected: Vec<bool> = at
                .iter()
                .zip(&picked)
                .zip(&is_equal)
                .map(|((&at, &row), &is_equal)| is_equal && texts.0[at as usize] == others.0[row])
                .collect();
            let before = is_equal.clone();
            for tier in tiers() {
                is_equal.copy_from_slice(&before);
                let values = at.iter().map(|&at| &raw const views[at as usize]);
                // SAFETY: the views lie behind a word in each row, and the texts live.
                unsafe {
                    compare(
                        tier,
                        E::TYPE,
                        values,
                        &rows,
                        offset_of!(Row, 1),
                        &mut is_equal,
                    )
                };
                assert_eq!(is_equal, expected, "{} {lens:?}", tier.isa().name());
            }
        }
    }

    #[test]
    fn a_text_is_the_same_key_whatever_texts_lie_around_it() {
        check::<Utf8>(|at| b'a' + at % 26);
        check::<Utf16>(|at| [b'a' + at % 26, at / 50]);
    }

    /// What [`compare`] says of `text` and each of `others`, the same in every tier.
    fn equals<E: Encoding>(text: &[E::Unit], others: &[Option<Vec<E::Unit>>]) -> Vec<bool> {
        let views = vec![View::text::<E>(text, true).unwrap(); others.len()];
        let row = |other: &Option<Vec<E::Unit>>| {
            let view = other.as_ref().map(|it| View::text::<E>(it, false));
            Row(1, view.map_or(View::NULL, Result::unwrap))
        };
        let stored: Vec<_> = others.iter().map(row).collect();
        let rows: Vec<_> = stored.iter().map(|row| &raw const *row as u64).collect();
        let answers: Vec<_> = tiers()
            .map(|tier| {
                let mut is_equal = vec![true; others.len()];
                let values = views.iter().map(|view| &raw const *view);
                // SAFETY: the views lie behind a word in each row, and the texts live.
                unsafe {
                    compare(
                        tier,
                        E::TYPE,
                        values,
                        &rows,
                        offset_of!(Row, 1),
                        &mut is_equal,
                    )
                };
                is_equal
            })
            .collect();
        assert!(answers.iter().all(|it| *it == answers[0]));
        answers[0].clone()
    }

    fn check_differences<E: Encoding>(unit: fn(u8) -> E::Unit, flip: fn(E::Unit, u8) -> E::Unit) {
        for len in (0..=140).chain([255]) {
            let text: Vec<_> = (0..len as u8).map(unit).collect();
            let mut others = vec![Some(text.clone())];
            for at in 0..len {
                for bit in 0..8 * size_of::<E::Unit>() as u8 {
                    if at < 20 || at + 20 > len || bit == at as u8 % 8 {
                        let mut other = text.clone();
                        other[at] = flip(other[at], bit);
                        others.push(Some(other));
                    }
                }
            }
            others.push(None);
            let mut longer = text.clone();
            longer.push(unit(0));
            others.push(Some(longer));
            for shorter in [0, 1, 2, 4, len.saturating_sub(1)] {
                if shorter < len {
                    others.push(Some(text[..shorter].to_vec()));
                }
            }
            let is_equal = equals::<E>(&text, &others);
            let expected: Vec<_> = (0..others.len()).map(|at| at == 0).collect();
            assert_eq!(is_equal, expected, "{len}");
        }
    }

    #[test]
    fn a_text_equals_none_that_differs_in_one_bit_or_in_length() {
        check_differences::<Utf8>(|at| b'a' + at % 26, |unit, bit| unit ^ 1 << bit);
        check_differences::<Utf16>(
            |at| [b'a' + at % 26, at / 50],
            |[low, high], bit| match bit {
                0..8 => [low ^ 1 << bit, high],
                _ => [low, high ^ 1 << (bit - 8)],
            },
        );
    }

    #[test]
    fn compare_reads_no_further_than_the_shortest_list() {
        let texts = ["abcdefghij", "abcdefghiX"];
        let view = |at: usize| View::text::<Utf8>(texts[at % 2].as_bytes(), true).unwrap();
        let stored: Vec<_> = (0..20).map(|at| Row(3, view(at))).collect();
        let rows: Vec<_> = stored.iter().map(|row| &raw const *row as u64).collect();
        let value = view(0);
        for (values, rows_len, len) in [(20, 13, 20), (20, 20, 12), (14, 20, 20), (15, 0, 15)] {
            let mut is_equal = vec![true; len];
            let values_of = std::iter::repeat_n(&raw const value, values);
            let (rows, offset) = (&rows[..rows_len], offset_of!(Row, 1));
            // SAFETY: the views lie behind a word in each row, and the texts live.
            unsafe {
                compare(
                    Tier::detect(),
                    Utf8::TYPE,
                    values_of,
                    rows,
                    offset,
                    &mut is_equal,
                )
            };
            let compared = values.min(rows_len).min(len);
            for (at, &is_equal) in is_equal.iter().enumerate() {
                assert_eq!(is_equal, at >= compared || at % 2 == 0, "{at}");
            }
        }
    }

    /// The hash of a key of one text, whose bytes `text` holds, of units of `unit` bytes.
    fn hash_of(text: &[u8], unit: usize) -> u64 {
        let mut words = [COLUMNS_SEED];
        let view = if unit == 1 {
            View::text::<Utf8>(text, false)
        } else {
            View::text::<Utf16>(text.as_chunks().0, false)
        };
        let ty = if unit == 1 { Utf8::TYPE } else { Utf16::TYPE };
        // SAFETY: the text lives.
        unsafe { fold(ty, &mut words, &[view.unwrap()]) };
        finish_columns(words[0])
    }

    #[test]
    fn like_texts_spread() {
        assert_texts_spread(hash_of);
    }

    #[test]
    fn every_bit_and_the_length_count() {
        for (unit, letters) in [(1, vec![b'a']), (2, vec![b'a', 0])] {
            let mut hashes = HashSet::new();
            let mut count = 0;
            for len in (0..=140).step_by(unit) {
                let mut text: Vec<_> = (0..len).map(|at| letters[at % unit]).collect();
                for bit in 0..=8 * len {
                    if let Some(byte) = text.get_mut(bit / 8) {
                        *byte ^= 1 << (bit % 8);
                    }
                    hashes.insert(hash_of(&text, unit));
                    count += 1;
                    if let Some(byte) = text.get_mut(bit / 8) {
                        *byte ^= 1 << (bit % 8);
                    }
                }
            }
            assert_eq!(hashes.len(), count, "{unit}");
        }
    }

    #[test]
    fn inline_short_text_compare_matches_exact_across_boundaries_and_tiers() {
        use crate::kernel::row_store::pack_inline_text;

        fn check_inline<E: Encoding>(unit: fn(u8) -> E::Unit, flip: fn(E::Unit, u8) -> E::Unit) {
            let lens_u = [
                0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 16, 64, 1000,
            ];
            for &len in &lens_u {
                let text: Vec<E::Unit> = (0..len).map(|i| unit((i % 251) as u8)).collect();
                let mut variants: Vec<Option<Vec<E::Unit>>> =
                    vec![Some(text.clone()), None, Some(vec![])];
                // Flip a bit at first, 4th-byte boundary, 12th-byte boundary, and last unit.
                for pos in [0, 1, 3, 4, 5, 8, 9, 11, len.saturating_sub(1)] {
                    if pos < len {
                        let mut diff = text.clone();
                        diff[pos] = flip(diff[pos], (pos as u8) & 7);
                        variants.push(Some(diff));
                    }
                }
                let mut longer = text.clone();
                longer.push(unit(b'z'));
                variants.push(Some(longer));

                // Input views (non-packed) and stored rows (inline-packed when <= 12B, with
                // ASCII flag deliberately flipped on stored side to test KEY_MASK invariance).
                let in_view = View::text::<E>(&text, true).unwrap();
                let packed_in = if in_view.size(E::TYPE) <= MAX_INLINE_TEXT_BYTES {
                    // SAFETY: `in_view` points into live `text`.
                    unsafe { pack_inline_text(in_view, E::TYPE) }
                } else {
                    in_view
                };
                let stored: Vec<Row> = variants
                    .iter()
                    .map(|v| {
                        let raw = match v {
                            None => View::NULL,
                            Some(u) => View::text::<E>(u, false).unwrap(),
                        };
                        let slot = if raw.size(E::TYPE) <= MAX_INLINE_TEXT_BYTES {
                            // SAFETY: `raw` points into live `v`.
                            unsafe { pack_inline_text(raw, E::TYPE) }
                        } else {
                            raw
                        };
                        Row(99, slot)
                    })
                    .collect();
                let rows: Vec<u64> = stored.iter().map(|r| &raw const *r as u64).collect();
                let expected: Vec<bool> = variants
                    .iter()
                    .map(|v| v.as_deref() == Some(text.as_slice()))
                    .collect();

                for tier in tiers() {
                    let mut eq_input = vec![true; rows.len()];
                    let in_iter = std::iter::repeat_n(&raw const in_view, rows.len());
                    // SAFETY: input views and stored rows are live.
                    unsafe {
                        compare_inline(
                            tier,
                            E::TYPE,
                            in_iter,
                            &rows,
                            offset_of!(Row, 1),
                            &mut eq_input,
                        );
                    }
                    assert_eq!(
                        eq_input,
                        expected,
                        "compare_inline {} len={len}",
                        tier.isa().name()
                    );

                    let mut eq_stored = vec![true; rows.len()];
                    let stored_iter = std::iter::repeat_n(&raw const packed_in, rows.len());
                    // SAFETY: both sides hold inline-packed slots.
                    unsafe {
                        compare_stored_inline(
                            tier,
                            E::TYPE,
                            stored_iter,
                            &rows,
                            offset_of!(Row, 1),
                            &mut eq_stored,
                        );
                    }
                    assert_eq!(
                        eq_stored,
                        expected,
                        "compare_stored_inline {} len={len}",
                        tier.isa().name()
                    );
                }
            }
        }

        check_inline::<Utf8>(|i| b'a' + (i % 26), |b, bit| b ^ (1 << bit));
        check_inline::<Utf16>(
            |i| [b'a' + (i % 26), i / 26],
            |[lo, hi], bit| [lo ^ (1 << (bit & 7)), hi],
        );
    }

    #[test]
    fn utf8_helpers_match_fold_and_finish_across_lengths_and_nulls() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        for lens in [
            0..=0,
            0..=4,
            1..=8,
            5..=16,
            9..=32,
            17..=64,
            33..=120,
            0..=250,
        ] {
            let texts = Texts::<Utf8>::random(&mut rng, lens.clone(), |i| b'a' + (i % 26));
            let views = texts.views(&mut rng);
            let mut expected = vec![COLUMNS_SEED; views.len()];
            for tier in tiers() {
                expected.fill(COLUMNS_SEED);
                dispatch(tier, Fold(SqlType::VARCHAR, &mut expected, &views));
                for (row, &h) in expected.iter().enumerate() {
                    let expected_final = finish_columns(h);
                    if let Some(bytes) = texts.0[row].as_deref() {
                        assert_eq!(
                            word_of_utf8(bytes),
                            unsafe { word_of(&views[row]) },
                            "{lens:?} row={row}"
                        );
                        assert_eq!(hash_utf8(bytes), expected_final, "{lens:?} row={row}");
                    }
                }
                for chunk_start in (0..views.len()).step_by(CHUNK) {
                    let slice = &views[chunk_start..views.len().min(chunk_start + CHUNK)];
                    let mut hashes = [0u64; CHUNK];
                    struct HashChunk<'a>(&'a [View], &'a mut [u64; CHUNK]);
                    impl SimdTask for HashChunk<'_> {
                        type Output = [u64; 4];
                        fn run<S: Simd>(self, _simd: S) -> [u64; 4] {
                            // SAFETY: `self.0` holds live views for the test.
                            unsafe { hash_utf8_chunk(self.0, self.1) }
                        }
                    }
                    let nm = dispatch(tier, HashChunk(slice, &mut hashes));
                    for (j, v) in slice.iter().enumerate() {
                        let is_null_bit = ((nm[j >> 6] >> (j & 63)) & 1) != 0;
                        assert_eq!(
                            is_null_bit,
                            v.is_null(),
                            "null mask {lens:?} row={}",
                            chunk_start + j
                        );
                        if !v.is_null() {
                            assert_eq!(
                                hashes[j],
                                finish_columns(expected[chunk_start + j]),
                                "hash_utf8_chunk {} {lens:?} row={}",
                                tier.isa().name(),
                                chunk_start + j
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn compare_stored_inline_rows_matches_oracle_across_lengths_and_prefetch_edges() {
        use crate::kernel::row_store::pack_inline_text;

        fn check_rows<E: Encoding>(unit: fn(u8) -> E::Unit, flip: fn(E::Unit, u8) -> E::Unit) {
            let lengths = [0usize, 1, 4, 12, 13, 63, 64, 65, 127, 128, 129, 256];
            let mut texts_a: Vec<Option<Vec<E::Unit>>> = Vec::new();
            let mut texts_b: Vec<Option<Vec<E::Unit>>> = Vec::new();
            let mut pre_equal: Vec<bool> = Vec::new();

            // NULL vs NULL, NULL vs empty, empty vs empty
            for &(a_null, b_null) in &[(true, true), (true, false), (false, true), (false, false)] {
                texts_a.push(if a_null { None } else { Some(Vec::new()) });
                texts_b.push(if b_null { None } else { Some(Vec::new()) });
                pre_equal.push(true);
            }
            for &len in &lengths {
                let base: Vec<E::Unit> = (0..len).map(|i| unit((i % 251) as u8)).collect();
                // Equal pair (pre_equal = true) and equal pair already cleared (pre_equal = false).
                for &eq in &[true, false] {
                    texts_a.push(Some(base.clone()));
                    texts_b.push(Some(base.clone()));
                    pre_equal.push(eq);
                }
                // Differing at head, inline boundary (12), cache-line boundaries (64, 128), tail.
                for &pos in &[0, 4, 11, 12, 63, 64, 127, 128, len.saturating_sub(1)] {
                    if pos < len {
                        let mut diff = base.clone();
                        diff[pos] = flip(diff[pos], (pos as u8) & 7);
                        texts_a.push(Some(base.clone()));
                        texts_b.push(Some(diff));
                        pre_equal.push(true);
                    }
                }
            }

            let pack_rows = |items: &[Option<Vec<E::Unit>>], flip_ascii: bool| -> Vec<Row> {
                items
                    .iter()
                    .map(|opt| {
                        let raw = match opt {
                            None => View::NULL,
                            Some(u) => View::text::<E>(u, !flip_ascii).unwrap(),
                        };
                        let slot = if raw.size(E::TYPE) <= MAX_INLINE_TEXT_BYTES {
                            // SAFETY: `raw` points into live `items`.
                            unsafe { pack_inline_text(raw, E::TYPE) }
                        } else {
                            raw
                        };
                        Row(42, slot)
                    })
                    .collect()
            };

            let rows_a = pack_rows(&texts_a, false);
            let rows_b = pack_rows(&texts_b, true);
            let ptrs_a: Vec<u64> = rows_a.iter().map(|r| &raw const *r as u64).collect();
            let ptrs_b: Vec<u64> = rows_b.iter().map(|r| &raw const *r as u64).collect();
            let expected_all: Vec<bool> = texts_a
                .iter()
                .zip(&texts_b)
                .zip(&pre_equal)
                .map(|((a, b), &pre)| pre && a == b)
                .collect();

            // Test counts spanning `< PREFETCH_DIST (8)`, `== 8`, and full list.
            for &count in &[0usize, 1, 2, 7, 8, 9, 15, 16, 63, 64, ptrs_a.len()] {
                let count = count.min(ptrs_a.len());
                for tier in tiers() {
                    let mut got = pre_equal[..count].to_vec();
                    // SAFETY: both row slices hold valid inline-packed text slots at `offset_of!(Row, 1)`.
                    unsafe {
                        compare_stored_inline_rows(
                            tier,
                            E::TYPE,
                            &ptrs_a[..count],
                            &ptrs_b[..count],
                            offset_of!(Row, 1),
                            &mut got,
                        );
                    }
                    assert_eq!(
                        got,
                        expected_all[..count],
                        "compare_stored_inline_rows {} count={count}",
                        tier.isa().name()
                    );
                }
            }
        }

        check_rows::<Utf8>(|i| b'a' + (i % 26), |b, bit| b ^ (1 << bit));
        check_rows::<Utf16>(
            |i| [b'a' + (i % 26), i / 26],
            |[lo, hi], bit| [lo ^ (1 << (bit & 7)), hi],
        );
    }
}
