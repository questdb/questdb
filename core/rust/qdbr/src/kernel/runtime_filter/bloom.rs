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

//! A Bloom filter whose keys have all their bits in one word, and an exact dense bitset, for the
//! runtime filters of hash joins.
//!
//! All allocations are OOM-safe: on allocation failure or when `distinct_keys > MAX_BLOOM_KEYS`,
//! the thread-local allocator error is cleared cleanly and construction returns `None` with zero
//! leaked bytes so callers degrade gracefully to `MinMaxOnly` or `Bypassed`.
//!
//! # What a probe of the Bloom filter costs
//!
//! The upper half of a hash names a word of the filter, and its lowest 12 bits one of 4,096
//! patterns of 6 bits. A key may be there when the word has all bits of the pattern. A row takes
//! two instructions each for the place of the word and for that of the pattern, one load for each
//! of them, the second of which joins them, and two instructions that collect the result: 8 on
//! x86, and as many on AArch64. No tier does better with vectors: they would have to gather the
//! words, or to compute the bits of a key by a multiplication for each, as the filter with blocks
//! of 256 bits did that was here before (13.5 instructions with AVX2, 17 with NEON).
//!
//! Of the keys that are not there 1.2% pass at 12 bits a key, and 0.25% at 21.

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::prefetch::{l2_cache_bytes, prefetch_read};
use crate::kernel::row_store::Block;
use crate::kernel::simd::{dispatch, first_rows, Simd, Tier};
use crate::kernel::sort::run::Loop;
use std::mem::size_of;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::{u16x32, u32x16, u64x8, u8x64, Select};
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering};

/// The bits of the filter for each distinct key, before the number of words is rounded up to a
/// power of two.
pub const BITS_PER_KEY: usize = 12;

/// Maximum Bloom filter buffer size (16 MiB).
pub const MAX_BLOOM_BYTES: usize = 16 * 1024 * 1024;

/// The most words of a filter, a power of two.
const MAX_BLOOM_WORDS: usize = MAX_BLOOM_BYTES / size_of::<u64>();

/// The fewest words of a filter.
const MIN_BLOOM_WORDS: usize = 4;

/// Distinct-key ceiling above which Bloom construction is skipped in favour of Min/Max or Bypass.
pub const MAX_BLOOM_KEYS: usize = 8_000_000;

/// Upper bound / default threshold above which probing and bulk insertion issue software
/// prefetches (`256 KiB`). See [`prefetch_threshold_bytes`] for the runtime L2-derived cutoff.
pub const PREFETCH_THRESHOLD_BYTES: usize = 256 * 1024;

/// Runtime prefetch cutoff for Bloom filters, derived from the detected per-core L2 cache size
/// (`l2 / 4`, clamped to `[64 KiB, PREFETCH_THRESHOLD_BYTES]`).
#[inline]
pub fn prefetch_threshold_bytes() -> usize {
    (l2_cache_bytes() / 4).clamp(64 * 1024, PREFETCH_THRESHOLD_BYTES)
}

/// How many keys ahead of a probe or an insertion its word is prefetched.
const PREFETCH_DISTANCE: usize = 16;

/// Inclusive integer range distance (`max - min`) up to which every build gets an exact dense
/// bitset, however few keys it has (`<= 65_537` bits = `<= 8_200` bytes, in the L1 cache).
pub const SMALL_BITSET_DISTANCE: u64 = 65_536;

/// How many times the bytes of the Bloom filter for the same keys an exact bitset may take. A row
/// needs no hash there and lets no other key pass: that pays for a bitset in the next larger cache.
const EXACT_BITSET_FACTOR: usize = 8;

/// Maximum exact bitset size before deferring to a Bloom filter, derived at runtime from the
/// detected per-core L2 cache size (`2 * l2`, clamped to `[512 KiB, 8 MiB]`).
const MIN_LARGE_BITSET_BYTES: usize = 512 * 1024;
const MAX_LARGE_BITSET_BYTES: usize = 8 * 1024 * 1024;

/// The number of patterns, a power of two.
const PATTERNS: usize = 4_096;

/// The bits that a pattern does not have: those of the pattern `n` are the 8 bytes from the byte
/// `n` on. So 4 KiB hold all patterns, and two patterns that share bytes have them in other
/// places. Of any 8 bytes in a row, 6 have one bit of a pattern each.
static OTHER_BITS: OtherBits = OtherBits(other_bits());

#[repr(C, align(64))]
struct OtherBits([u8; PATTERNS + 7]);

const fn other_bits() -> [u8; PATTERNS + 7] {
    let mut bytes = [u8::MAX; PATTERNS + 7];
    let mut state = 0u64;
    let mut at = 0;
    while at < bytes.len() {
        // SplitMix64
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mixed = (state ^ state >> 30).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let mixed = (mixed ^ mixed >> 27).wrapping_mul(0x94D0_49BB_1331_11EB);
        if at % 8 < 6 {
            bytes[at] = !(1 << (mixed >> 61));
        }
        at += 1;
    }
    bytes
}

/// The bits that the pattern of the key with the hash `hash` does not have.
#[inline(always)]
fn other_bits_of(hash: u64) -> u64 {
    let place = hash as usize & (PATTERNS - 1);
    // SAFETY: the list has 7 bytes behind the last place.
    unsafe { (OTHER_BITS.0.as_ptr().add(place) as *const u64).read_unaligned() }
}

/// Shifts `hits` up by one and adds whether `bits` are all set. That is the carry of `bits + 1`,
/// which the second instruction adds along; what the compiler makes of a comparison takes twice
/// as many.
#[inline(always)]
fn push_hit(hits: &mut u64, bits: u64) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: it computes with registers alone.
    unsafe {
        std::arch::asm!(
            "add {bits}, 1",
            "adc {hits}, {hits}",
            bits = inout(reg) bits => _,
            hits = inout(reg) *hits,
            options(pure, nomem, nostack),
        );
    }
    #[cfg(target_arch = "aarch64")]
    // SAFETY: as above.
    unsafe {
        std::arch::asm!(
            "cmn {bits}, #1",
            "adc {hits}, {hits}, {hits}",
            bits = in(reg) bits,
            hits = inout(reg) *hits,
            options(pure, nomem, nostack),
        );
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    {
        *hits = *hits << 1 | (bits == u64::MAX) as u64;
    }
}

/// The words of an active filter, as the loops over keys hold them.
#[derive(Copy, Clone)]
struct Table {
    words: *mut u64,
    last: u32,
}

impl Table {
    /// The word of the key with the hash `hash`.
    #[inline(always)]
    fn word(self, hash: u64) -> *mut u64 {
        self.words
            .wrapping_add(((hash >> 32) as u32 & self.last) as usize)
    }

    /// The bits of the word of the key with the hash `hash`, and those that the key does not have
    /// in it: all are set when the key may be there.
    ///
    /// # Safety
    /// The filter has the words, and no other thread writes to them.
    #[inline(always)]
    unsafe fn bits(self, hash: u64) -> u64 {
        // SAFETY: forwarded to the caller.
        unsafe { *self.word(hash) | other_bits_of(hash) }
    }
}

/// A Bloom filter of a power of two of 64-bit words, each of which has all bits of its keys.
pub struct WordBloom {
    /// 64-byte cache-line-aligned backing allocation. May be kept across [`Renew`] for reuse.
    words: Block,
    /// Number of active words for the current build (0 when unbuilt, else a power of two in
    /// `MIN_BLOOM_WORDS..=MAX_BLOOM_WORDS`).
    active_words: usize,
}

impl Renew for WordBloom {
    fn renew(&mut self, excess: &mut Excess) {
        self.active_words = 0;
        if excess.takes(self.words.size()) {
            self.words.free();
        }
    }
}

impl WordBloom {
    /// An empty Bloom container with no allocated memory.
    pub fn empty(allocator: &QdbAllocator) -> Self {
        Self { words: Block::empty(allocator), active_words: 0 }
    }

    /// The number of words for `expected_distinct` keys, or `None` when
    /// `expected_distinct > MAX_BLOOM_KEYS`.
    pub fn words_for_keys(expected_distinct: usize) -> Option<usize> {
        if expected_distinct > MAX_BLOOM_KEYS {
            return None;
        }
        let bits = expected_distinct.saturating_mul(BITS_PER_KEY);
        let words = bits.div_ceil(u64::BITS as usize).next_power_of_two();
        Some(words.clamp(MIN_BLOOM_WORDS, MAX_BLOOM_WORDS))
    }

    /// Allocates a zeroed Bloom filter for `expected_distinct` keys.
    ///
    /// Returns `None` (never fails the query, clearing any allocator error) when
    /// `expected_distinct > MAX_BLOOM_KEYS` or when allocation hits an out-of-memory limit.
    #[cfg(test)]
    pub fn try_new(expected_distinct: usize, allocator: &QdbAllocator) -> Option<Self> {
        let mut bloom = Self::empty(allocator);
        if bloom.prepare(expected_distinct, allocator) {
            Some(bloom)
        } else {
            None
        }
    }

    /// Sizes and zeroes this filter for `expected_distinct` keys, reusing its existing 64-byte
    /// aligned block if the size matches. On OOM or excess cardinality, frees any previous buffer,
    /// clears any thread-local allocator error, and returns `false`.
    #[cfg(test)]
    pub fn prepare(&mut self, expected_distinct: usize, allocator: &QdbAllocator) -> bool {
        self.prepare_with_budget(expected_distinct, allocator, usize::MAX)
    }

    /// Like [`Self::prepare`], but refuses allocations larger than `max_bytes` so optional runtime
    /// filters never starve required join or sort buffers under a query memory limit.
    pub fn prepare_with_budget(
        &mut self,
        expected_distinct: usize,
        allocator: &QdbAllocator,
        max_bytes: usize,
    ) -> bool {
        self.active_words = 0;
        let Some(words) = Self::words_for_keys(expected_distinct) else {
            self.words.free();
            return false;
        };
        let needed_bytes = words * size_of::<u64>();
        if self.words.size() == needed_bytes {
            // SAFETY: `self.words` holds `needed_bytes` writable bytes owned exclusively here.
            unsafe { self.words.ptr().write_bytes(0, needed_bytes) };
            self.active_words = words;
            return true;
        }
        // Release the old buffer first so it does not count against the query memory limit while
        // allocating the new one.
        self.words.free();
        if needed_bytes > max_bytes {
            return false;
        }
        match Block::zeroed_aligned(needed_bytes, allocator) {
            Ok(block) => {
                self.words = block;
                self.active_words = words;
                true
            }
            Err(_) => {
                let _ = take_last_alloc_error();
                false
            }
        }
    }

    /// Frees the backing buffer unconditionally.
    pub fn clear_and_free(&mut self) {
        self.active_words = 0;
        self.words.free();
    }

    #[inline(always)]
    pub fn is_active(&self) -> bool {
        self.active_words > 0
    }

    #[inline(always)]
    pub fn bytes(&self) -> usize {
        self.active_words * size_of::<u64>()
    }

    #[inline(always)]
    pub fn needs_prefetch(&self) -> bool {
        self.bytes() > prefetch_threshold_bytes()
    }

    #[inline(always)]
    fn ptr(&self) -> *mut u64 {
        self.words.ptr() as *mut u64
    }

    /// The active words.
    #[cfg(test)]
    pub fn words(&self) -> &[u64] {
        if self.active_words == 0 {
            return &[];
        }
        // SAFETY: the block holds the active words, which `prepare` zeroed.
        unsafe { slice::from_raw_parts(self.ptr(), self.active_words) }
    }

    /// The active words, None when the filter is not active.
    #[inline(always)]
    fn table(&self) -> Option<Table> {
        let last = (self.active_words as u32).checked_sub(1)?;
        Some(Table { words: self.ptr(), last })
    }

    /// Inserts one 64-bit hash without atomics (single-threaded build fast path).
    #[cfg(test)]
    #[inline(always)]
    pub fn insert_hash(&mut self, hash: u64) {
        self.insert_hashes(&[hash]);
    }

    /// Inserts a batch of 64-bit hashes without atomics, prefetching ahead when larger than L2.
    #[inline]
    pub fn insert_hashes(&mut self, hashes: &[u64]) {
        // SAFETY: the word is one of the active ones, which this filter owns.
        self.for_each_word(hashes, |word, bits| unsafe { *word |= bits });
    }

    /// Inserts one 64-bit hash as [`WordBloom::insert_hashes_atomic`] does.
    #[cfg(test)]
    #[inline(always)]
    pub fn insert_hash_atomic(&self, hash: u64) {
        self.insert_hashes_atomic(&[hash]);
    }

    /// Inserts a batch of 64-bit hashes while other threads insert theirs, prefetching ahead when
    /// larger than L2. A word that has the bits of a key already is not written, so that it stays
    /// in the caches of the others.
    #[inline]
    pub fn insert_hashes_atomic(&self, hashes: &[u64]) {
        self.for_each_word(hashes, |word, bits| {
            // SAFETY: the word is one of the active ones, which all threads access by atomics
            // alone while they build the filter.
            let word = unsafe { AtomicU64::from_ptr(word) };
            if word.load(Ordering::Relaxed) & bits != bits {
                word.fetch_or(bits, Ordering::Relaxed);
            }
        });
    }

    /// Calls `insert` with the word of each key and the bits that the key has in it.
    #[inline(always)]
    fn for_each_word(&self, hashes: &[u64], mut insert: impl FnMut(*mut u64, u64)) {
        let Some(table) = self.table() else {
            return;
        };
        let mut insert = |hash| insert(table.word(hash), !other_bits_of(hash));
        let ahead = hashes.get(PREFETCH_DISTANCE..).unwrap_or_default();
        let ahead = if self.needs_prefetch() { ahead } else { &[] };
        let (first, rest) = hashes.split_at(ahead.len());
        for (&hash, &next) in first.iter().zip(ahead) {
            prefetch_read(table.word(next));
            insert(hash);
        }
        rest.iter().for_each(|&hash| insert(hash));
    }

    /// Bitwise OR-merges `other` (with identical word count) into `self`.
    #[cfg(test)]
    pub fn merge_from(&mut self, other: &Self) -> bool {
        if self.active_words == 0 || self.active_words != other.active_words {
            return false;
        }
        for (at, &bits) in other.words().iter().enumerate() {
            // SAFETY: both filters have the word `at`.
            unsafe { *self.ptr().add(at) |= bits };
        }
        true
    }

    /// Whether the key with the hash `hash` may be there.
    #[inline(always)]
    pub fn probe_hash(&self, hash: u64) -> bool {
        self.table().is_none_or(|table| {
            // SAFETY: the filter has the words, and is built.
            unsafe { table.bits(hash) == u64::MAX }
        })
    }

    /// Probes the first `len` (`<= 64`) hashes of `hashes`: the bit `i` of the result tells
    /// whether the key with the hash `hashes[i]` may be there. The hashes behind them are those
    /// of the next probe, whose words are prefetched.
    #[inline(always)]
    pub fn probe_word(&self, hashes: &[u64], len: usize) -> u64 {
        let len = len.min(64).min(hashes.len());
        let Some(table) = self.table() else {
            return first_rows(len);
        };
        let own = hashes.get(..len).unwrap_or_default();
        // SAFETY: the filter has the words, and is built.
        let push = |hits: &mut u64, hash: u64| push_hit(hits, unsafe { table.bits(hash) });
        let mut hits = 0;
        if !self.needs_prefetch() {
            // from the last one on, as each hit shifts those before it up
            let (rest, chunks) = own.as_rchunks::<8>();
            for chunk in chunks.iter().rev() {
                chunk.iter().rev().for_each(|&hash| push(&mut hits, hash));
            }
            rest.iter().rev().for_each(|&hash| push(&mut hits, hash));
            return hits;
        }
        let ahead = hashes.get(PREFETCH_DISTANCE..).unwrap_or_default();
        let ahead = ahead.get(..len).unwrap_or(ahead);
        let (first, rest) = own.split_at(ahead.len());
        for (&hash, &next) in first.iter().zip(ahead) {
            prefetch_read(table.word(next));
            push(&mut hits, hash);
        }
        rest.iter().for_each(|&hash| push(&mut hits, hash));
        // the first one is the highest of the `len` hits
        hits.reverse_bits()
            .checked_shr(u64::BITS - len as u32)
            .unwrap_or(0)
    }
}

/// Exact dense bitset for integer / `CHAR` / `IPV4` keys that lie close enough to each other, see
/// [`ExactBitset::is_dense`].
///
/// Zero false positives, zero hashing, ~0.4 ns/row in the L1 cache.
pub struct ExactBitset {
    /// Minimum value encoded as `u64` (two's-complement bit pattern for signed types, zero-extended
    /// for unsigned types).
    min: u64,
    /// Inclusive distance `max.wrapping_sub(min)`.
    span: u64,
    /// Active 64-bit word count (`(span + 1).div_ceil(64)`), 0 when inactive.
    active_words: usize,
    words: AcVec<u64>,
}

impl Renew for ExactBitset {
    fn renew(&mut self, excess: &mut Excess) {
        self.min = 0;
        self.span = 0;
        self.active_words = 0;
        self.words.renew(excess);
    }
}

impl ExactBitset {
    pub fn empty(allocator: &QdbAllocator) -> Self {
        Self {
            min: 0,
            span: 0,
            active_words: 0,
            words: AcVec::new_in(allocator.clone()),
        }
    }

    /// Runtime cap (in bytes) beyond which [`Self::is_dense`] caps an exact bitset unless the
    /// equivalent Bloom filter is at least as large itself.
    #[inline]
    pub fn large_bitset_bytes() -> usize {
        l2_cache_bytes()
            .saturating_mul(2)
            .clamp(MIN_LARGE_BITSET_BYTES, MAX_LARGE_BITSET_BYTES)
    }

    /// Whether `rows` build rows whose keys span the inclusive distance `span` get a bitset: it
    /// takes at most [`EXACT_BITSET_FACTOR`] times the bytes of their Bloom filter, or of the
    /// largest one when they are too many for any, but no more than [`Self::large_bitset_bytes`]
    /// unless the Bloom filter is as large itself.
    pub fn is_dense(span: u64, rows: usize) -> bool {
        let bloom = WordBloom::words_for_keys(rows);
        let bloom = bloom.map_or(MAX_BLOOM_BYTES, |words| words * size_of::<u64>());
        let bytes = (bloom * EXACT_BITSET_FACTOR)
            .min(Self::large_bitset_bytes())
            .max(bloom);
        span <= SMALL_BITSET_DISTANCE || span < bytes as u64 * 8
    }

    /// Allocates or reuses a zeroed bitset covering `[min, min.wrapping_add(span)]`, for a `span`
    /// that [`Self::is_dense`]. OOM-safe: returns `false` and clears allocator error.
    #[cfg(test)]
    pub fn prepare(&mut self, min: u64, span: u64) -> bool {
        self.prepare_with_budget(min, span, usize::MAX)
    }

    /// Like `prepare`, but refuses growth beyond `max_bytes` so optional runtime filters never
    /// starve required join or sort buffers under a query memory limit.
    pub fn prepare_with_budget(&mut self, min: u64, span: u64, max_bytes: usize) -> bool {
        debug_assert!(span < MAX_BLOOM_BYTES as u64 * 8);
        let word_count = (span as usize + 1).div_ceil(64);
        let needed_bytes = word_count * size_of::<u64>();
        let current_bytes = self.words.capacity() * size_of::<u64>();
        if needed_bytes > current_bytes && needed_bytes - current_bytes > max_bytes {
            self.clear_and_free();
            return false;
        }
        self.words.clear();
        if self.words.resize(word_count, 0).is_err() {
            let _ = take_last_alloc_error();
            self.clear_and_free();
            return false;
        }
        self.min = min;
        self.span = span;
        self.active_words = word_count;
        true
    }

    pub fn clear_and_free(&mut self) {
        self.min = 0;
        self.span = 0;
        self.active_words = 0;
        let allocator = self.words.allocator().clone();
        self.words = AcVec::new_in(allocator);
    }

    #[inline(always)]
    pub fn is_active(&self) -> bool {
        self.active_words > 0
    }

    #[inline(always)]
    pub fn bytes(&self) -> usize {
        self.active_words * size_of::<u64>()
    }

    /// Inserts a value (already encoded in the same signed/unsigned 64-bit domain as `min`).
    #[inline(always)]
    pub fn insert_raw(&mut self, value: u64) {
        let d = value.wrapping_sub(self.min);
        if d <= self.span {
            let word_idx = (d >> 6) as usize;
            if let Some(word) = self.words.get_mut(word_idx) {
                *word |= 1u64 << (d & 63);
            }
        }
    }

    /// Inserts a value concurrently using lock-free relaxed `AtomicU64::fetch_or`.
    #[inline(always)]
    pub fn insert_raw_atomic(&self, value: u64) {
        let d = value.wrapping_sub(self.min);
        if d <= self.span {
            let word_idx = (d >> 6) as usize;
            if word_idx < self.active_words {
                let bit = 1u64 << (d & 63);
                // SAFETY: `word_idx < self.active_words <= self.words.len()`; `u64` and
                // `AtomicU64` share size and alignment.
                unsafe {
                    let atom = AtomicU64::from_ptr(self.words.as_ptr().add(word_idx) as *mut u64);
                    if atom.load(Ordering::Relaxed) & bit == 0 {
                        atom.fetch_or(bit, Ordering::Relaxed);
                    }
                }
            }
        }
    }

    /// Exact membership test for a single non-NULL encoded value.
    #[inline(always)]
    pub fn contains_raw(&self, value: u64) -> bool {
        if self.active_words == 0 {
            return false;
        }
        let d = value.wrapping_sub(self.min);
        if d > self.span {
            return false;
        }
        // SAFETY: `d <= self.span` and `self.active_words > 0` imply `(d >> 6) < self.active_words`.
        let word = unsafe { *self.words.get_unchecked((d >> 6) as usize) };
        ((word >> (d & 63)) & 1) != 0
    }

    /// Counts distinct values currently set in the bitset.
    pub fn count_ones(&self, tier: Tier) -> u64 {
        let words = &self.words[..self.active_words];
        dispatch(
            tier,
            Loop(
                #[inline(always)]
                || {
                    let mut sum = 0u64;
                    for &w in words {
                        sum += w.count_ones() as u64;
                    }
                    sum
                },
            ),
        )
    }

    /// Inclusive signed 64-bit bounds `[min, max]` of an active signed bitset.
    #[inline(always)]
    fn signed_bounds(&self) -> (i64, i64) {
        let min = self.min as i64;
        let max = self.min.wrapping_add(self.span) as i64;
        (min, max)
    }

    /// Prepares a register-resident copy of this bitset if it fits in `S`'s vector registers
    /// (`<= S::REG_BITSET_MAX_BITS` bit positions). Call once per batch outside the 64-row loop.
    #[inline(always)]
    pub fn reg_bitset<S: Simd>(&self) -> Option<RegBitset> {
        let max_words = S::REG_BITSET_MAX_BITS / 64;
        if max_words == 0 || self.active_words == 0 || self.active_words > max_words {
            return None;
        }
        let mut table = [0u64; 16];
        let n = self.active_words;
        table[..n].copy_from_slice(&self.words[..n]);
        Some(RegBitset { table, word_count: n })
    }

    /// Probes up to 64 signed `i64` values with 2-op unsigned shifted `u64x8` SIMD range check
    /// and register-resident SIMD lookup when `reg` is `Some`, else fused single-load lookup.
    #[inline(always)]
    pub fn probe_i64_word_simd<S: Simd>(
        &self,
        simd: S,
        reg: Option<&RegBitset>,
        values: &[i64],
        null_sentinel: Option<i64>,
        pass_null: bool,
    ) -> u64 {
        self.probe_signed_word_i64_simd(simd, reg, values, null_sentinel, pass_null)
    }

    /// Probes up to 64 signed `i32` values directly with `u32x16` SIMD and optional register lookup.
    #[inline(always)]
    pub fn probe_i32_word_simd<S: Simd>(
        &self,
        simd: S,
        reg: Option<&RegBitset>,
        values: &[i32],
        null_sentinel: Option<i32>,
        pass_null: bool,
    ) -> u64 {
        self.probe_signed_word_i32_simd(simd, reg, values, null_sentinel, pass_null)
    }

    /// Probes up to 64 signed `i16` values directly with `u16x32` SIMD and optional register lookup.
    #[inline(always)]
    pub fn probe_i16_word_simd<S: Simd>(
        &self,
        simd: S,
        reg: Option<&RegBitset>,
        values: &[i16],
        null_sentinel: Option<i16>,
        pass_null: bool,
    ) -> u64 {
        self.probe_signed_word_i16_simd(simd, reg, values, null_sentinel, pass_null)
    }

    /// Probes up to 64 signed `i8` values directly with `u8x64` SIMD and optional register lookup.
    #[inline(always)]
    pub fn probe_i8_word_simd<S: Simd>(
        &self,
        simd: S,
        reg: Option<&RegBitset>,
        values: &[i8],
        null_sentinel: Option<i8>,
        pass_null: bool,
    ) -> u64 {
        self.probe_signed_word_i8_simd(simd, reg, values, null_sentinel, pass_null)
    }

    /// Probes up to 64 unsigned `u32` values (`IPV4` where `0` is NULL) with `u32x16` SIMD.
    #[inline(always)]
    pub fn probe_u32_word_simd<S: Simd>(
        &self,
        simd: S,
        reg: Option<&RegBitset>,
        values: &[u32],
        pass_null: bool,
    ) -> u64 {
        self.probe_unsigned_word_u32_simd(simd, reg, values, pass_null)
    }

    /// Probes up to 64 unsigned `u16` values (`CHAR` where `0` is NULL) with `u16x32` SIMD.
    #[inline(always)]
    pub fn probe_u16_word_simd<S: Simd>(
        &self,
        simd: S,
        reg: Option<&RegBitset>,
        values: &[u16],
        pass_null: bool,
    ) -> u64 {
        self.probe_unsigned_word_u16_simd(simd, reg, values, pass_null)
    }

    /// Probes up to 64 signed `i64` values with 2-op unsigned shifted `u64x8` SIMD range check
    /// and fused single-load bitset lookup, returning a 64-bit hit bitmask.
    #[cfg(test)]
    #[inline(always)]
    pub fn probe_i64_word(
        &self,
        values: &[i64],
        null_sentinel: Option<i64>,
        pass_null: bool,
    ) -> u64 {
        self.probe_signed_word_i64_memory(values, null_sentinel, pass_null)
    }

    /// Probes up to 64 signed `i32` values directly with 2-op unsigned shifted `u32x16` SIMD.
    #[cfg(test)]
    #[inline(always)]
    pub fn probe_i32_word(
        &self,
        values: &[i32],
        null_sentinel: Option<i32>,
        pass_null: bool,
    ) -> u64 {
        self.probe_signed_word_i32_memory(values, null_sentinel, pass_null)
    }

    /// Probes up to 64 signed `i16` values directly with 2-op unsigned shifted `u16x32` SIMD.
    #[cfg(test)]
    #[inline(always)]
    pub fn probe_i16_word(
        &self,
        values: &[i16],
        null_sentinel: Option<i16>,
        pass_null: bool,
    ) -> u64 {
        self.probe_signed_word_i16_memory(values, null_sentinel, pass_null)
    }

    /// Probes up to 64 signed `i8` values directly with 2-op unsigned shifted `u8x64` SIMD.
    #[cfg(test)]
    #[inline(always)]
    pub fn probe_i8_word(&self, values: &[i8], null_sentinel: Option<i8>, pass_null: bool) -> u64 {
        self.probe_signed_word_i8_memory(values, null_sentinel, pass_null)
    }

    /// Probes up to 64 unsigned `u32` values (`IPV4` where `0` is NULL) with 2-op unsigned
    /// shifted `u32x16` SIMD and fused single-load bitset lookup.
    #[cfg(test)]
    #[inline(always)]
    pub fn probe_u32_word(&self, values: &[u32], pass_null: bool) -> u64 {
        self.probe_unsigned_word_u32_memory(values, pass_null)
    }

    /// Probes up to 64 unsigned `u16` values (`CHAR` where `0` is NULL) with 2-op unsigned
    /// shifted `u16x32` SIMD and fused single-load bitset lookup.
    #[cfg(test)]
    #[inline(always)]
    pub fn probe_u16_word(&self, values: &[u16], pass_null: bool) -> u64 {
        self.probe_unsigned_word_u16_memory(values, pass_null)
    }
}

/// Zero-padded copy of a small [`ExactBitset`] sized to live in SIMD registers across a batch.
#[derive(Copy, Clone)]
pub struct RegBitset {
    table: [u64; 16],
    word_count: usize,
}

trait RegBitsetVec: Copy {
    const FITS_ANY_DELTA: bool;
    fn probe_reg<S: Simd>(simd: S, reg: &RegBitset, d: &[Self], valid_mask: u64) -> u64;
}

impl RegBitsetVec for u64x8 {
    const FITS_ANY_DELTA: bool = true;

    #[inline(always)]
    fn probe_reg<S: Simd>(simd: S, reg: &RegBitset, d: &[Self], valid_mask: u64) -> u64 {
        // SAFETY: `impl_probe_signed_word!` always passes a slice of length `64 / 8 == 8`.
        let arr = unsafe { &*(d.as_ptr() as *const [u64x8; 8]) };
        simd.reg_bitset_u64_64(&reg.table, reg.word_count, arr, valid_mask)
    }
}

impl RegBitsetVec for u32x16 {
    const FITS_ANY_DELTA: bool = true;

    #[inline(always)]
    fn probe_reg<S: Simd>(simd: S, reg: &RegBitset, d: &[Self], valid_mask: u64) -> u64 {
        // SAFETY: callers always pass a slice of length `64 / 16 == 4`.
        let arr = unsafe { &*(d.as_ptr() as *const [u32x16; 4]) };
        simd.reg_bitset_u32_64(&reg.table, reg.word_count, arr, valid_mask)
    }
}

impl RegBitsetVec for u16x32 {
    const FITS_ANY_DELTA: bool = true;

    #[inline(always)]
    fn probe_reg<S: Simd>(simd: S, reg: &RegBitset, d: &[Self], valid_mask: u64) -> u64 {
        // SAFETY: callers always pass a slice of length `64 / 32 == 2`.
        let arr = unsafe { &*(d.as_ptr() as *const [u16x32; 2]) };
        simd.reg_bitset_u16_64(&reg.table, reg.word_count, arr, valid_mask)
    }
}

impl RegBitsetVec for u8x64 {
    const FITS_ANY_DELTA: bool = false;

    #[inline(always)]
    fn probe_reg<S: Simd>(simd: S, reg: &RegBitset, d: &[Self], valid_mask: u64) -> u64 {
        // SAFETY: callers always pass a slice of length `64 / 64 == 1`.
        let v = unsafe { *d.get_unchecked(0) };
        simd.reg_bitset_u8_64(&reg.table, reg.word_count, v, valid_mask)
    }
}

trait BitsetOffset: Copy {
    fn as_usize(self) -> usize;
}

impl BitsetOffset for u64 {
    #[inline(always)]
    fn as_usize(self) -> usize {
        self as usize
    }
}

impl BitsetOffset for u32 {
    #[inline(always)]
    fn as_usize(self) -> usize {
        self as usize
    }
}

impl BitsetOffset for u16 {
    #[inline(always)]
    fn as_usize(self) -> usize {
        self as usize
    }
}

impl BitsetOffset for u8 {
    #[inline(always)]
    fn as_usize(self) -> usize {
        self as usize
    }
}

/// Evaluates bitset membership directly from already-computed shifted offsets `d` in registers
/// (zero second load of `values`). Every lane of `d` MUST satisfy `delta + d[j] <= span` (clamped
/// via `ok.select(d, 0)`), and `ok_mask` MUST only set bits `< N` (where `N` is a multiple of 4).
#[inline(always)]
unsafe fn lookup_chunk<T: BitsetOffset, const N: usize>(
    words: *const u64,
    delta: usize,
    d: [T; N],
    ok_mask: u64,
) -> u64 {
    let mut hits = 0u64;
    if ok_mask.count_ones() <= (N as u32 / 4).max(2) {
        let mut rem = ok_mask;
        while rem != 0 {
            let j = rem.trailing_zeros() as usize;
            rem &= rem - 1;
            // SAFETY: caller guarantees `j < N` and `(delta + d[j]) >> 6 < active_words`.
            unsafe {
                let off = delta + d.get_unchecked(j).as_usize();
                let w = *words.add(off >> 6);
                hits |= ((w >> (off & 63)) & 1) << j;
            }
        }
        return hits;
    }
    let mut j = 0usize;
    while j + 4 <= N {
        // SAFETY: `j + 3 < N` and every clamped offset satisfies `(off >> 6) < active_words`.
        unsafe {
            let o0 = delta + d.get_unchecked(j).as_usize();
            let o1 = delta + d.get_unchecked(j + 1).as_usize();
            let o2 = delta + d.get_unchecked(j + 2).as_usize();
            let o3 = delta + d.get_unchecked(j + 3).as_usize();
            let b0 = (*words.add(o0 >> 6) >> (o0 & 63)) & 1;
            let b1 = (*words.add(o1 >> 6) >> (o1 & 63)) & 1;
            let b2 = (*words.add(o2 >> 6) >> (o2 & 63)) & 1;
            let b3 = (*words.add(o3 >> 6) >> (o3 & 63)) & 1;
            hits |= (b0 | (b1 << 1) | (b2 << 2) | (b3 << 3)) << j;
        }
        j += 4;
    }
    hits & ok_mask
}

macro_rules! impl_probe_signed_word {
    ($fn_simd:ident, $fn_mem:ident, $signed:ty, $unsigned:ty, $vec:ty, $lanes:literal) => {
        impl ExactBitset {
            #[inline(always)]
            fn $fn_simd<S: Simd>(
                &self,
                simd: S,
                reg: Option<&RegBitset>,
                values: &[$signed],
                null_sentinel: Option<$signed>,
                pass_null: bool,
            ) -> u64 {
                if self.active_words == 0 {
                    return 0;
                }
                let len = values.len().min(64);
                let slice = &values[..len];
                // SAFETY: `$signed` and `$unsigned` have identical size, alignment, and valid bits.
                let u_slice =
                    unsafe { slice::from_raw_parts(slice.as_ptr() as *const $unsigned, len) };
                let (min64, max64) = self.signed_bounds();
                let type_lo = if null_sentinel == Some(<$signed>::MIN) {
                    <$signed>::MIN as i64 + 1
                } else {
                    <$signed>::MIN as i64
                };
                let lo = min64.max(type_lo);
                let hi = max64.min(<$signed>::MAX as i64);
                if lo > hi {
                    if !pass_null {
                        return 0;
                    }
                    let Some(s) = null_sentinel else {
                        return 0;
                    };
                    let su = s as $unsigned;
                    let mut null_mask = 0u64;
                    if len == 64 {
                        let vnull = <$vec>::splat(su);
                        for (i, ch) in u_slice.as_chunks::<$lanes>().0.iter().enumerate() {
                            null_mask |=
                                <$vec>::from_array(*ch).simd_eq(vnull).to_bitmask() << (i * $lanes);
                        }
                    } else {
                        for (i, &vu) in u_slice.iter().enumerate() {
                            null_mask |= ((vu == su) as u64) << i;
                        }
                    }
                    return null_mask;
                }
                let u_min = (lo as $signed) as $unsigned;
                let u_span = ((hi as $signed) as $unsigned).wrapping_sub(u_min);
                let delta = (lo as u64).wrapping_sub(self.min) as usize;
                let interior_null = match null_sentinel {
                    Some(s) if (s as i64) >= lo && (s as i64) <= hi => Some(s as $unsigned),
                    _ => None,
                };
                if len == 64 {
                    if let Some(reg) = reg {
                        if <$vec>::FITS_ANY_DELTA || delta == 0 || self.span < 256 {
                            let vmin = <$vec>::splat(u_min);
                            let vspan = <$vec>::splat(u_span);
                            let vdelta = <$vec>::splat(delta as $unsigned);
                            let (chunks, _) = u_slice.as_chunks::<$lanes>();
                            let mut d_buf = [<$vec>::splat(0); 64 / $lanes];
                            let mut ok_mask = 0u64;
                            let mut null_mask = 0u64;
                            if let Some(su) = interior_null {
                                let vnull = <$vec>::splat(su);
                                for (i, ch) in chunks.iter().enumerate() {
                                    let vu = <$vec>::from_array(*ch);
                                    let is_null = vu.simd_eq(vnull);
                                    let d = vu - vmin;
                                    let ok = d.simd_le(vspan) & !is_null;
                                    d_buf[i] = if delta == 0 { d } else { d + vdelta };
                                    ok_mask |= ok.to_bitmask() << (i * $lanes);
                                    if pass_null {
                                        null_mask |= is_null.to_bitmask() << (i * $lanes);
                                    }
                                }
                            } else if pass_null {
                                if let Some(s) = null_sentinel {
                                    let vnull = <$vec>::splat(s as $unsigned);
                                    for (i, ch) in chunks.iter().enumerate() {
                                        let vu = <$vec>::from_array(*ch);
                                        let d = vu - vmin;
                                        let ok = d.simd_le(vspan);
                                        d_buf[i] = if delta == 0 { d } else { d + vdelta };
                                        ok_mask |= ok.to_bitmask() << (i * $lanes);
                                        null_mask |= vu.simd_eq(vnull).to_bitmask() << (i * $lanes);
                                    }
                                } else {
                                    for (i, ch) in chunks.iter().enumerate() {
                                        let vu = <$vec>::from_array(*ch);
                                        let d = vu - vmin;
                                        let ok = d.simd_le(vspan);
                                        d_buf[i] = if delta == 0 { d } else { d + vdelta };
                                        ok_mask |= ok.to_bitmask() << (i * $lanes);
                                    }
                                }
                            } else {
                                for (i, ch) in chunks.iter().enumerate() {
                                    let vu = <$vec>::from_array(*ch);
                                    let d = vu - vmin;
                                    let ok = d.simd_le(vspan);
                                    d_buf[i] = if delta == 0 { d } else { d + vdelta };
                                    ok_mask |= ok.to_bitmask() << (i * $lanes);
                                }
                            }
                            return <$vec>::probe_reg(simd, reg, &d_buf, ok_mask) | null_mask;
                        }
                    }
                }
                self.$fn_mem(values, null_sentinel, pass_null)
            }

            #[inline(always)]
            fn $fn_mem(
                &self,
                values: &[$signed],
                null_sentinel: Option<$signed>,
                pass_null: bool,
            ) -> u64 {
                if self.active_words == 0 {
                    return 0;
                }
                let len = values.len().min(64);
                let slice = &values[..len];
                // SAFETY: `$signed` and `$unsigned` have identical size, alignment, and valid bits.
                let u_slice =
                    unsafe { slice::from_raw_parts(slice.as_ptr() as *const $unsigned, len) };
                let (min64, max64) = self.signed_bounds();
                // Clamp `lo` above `T::MIN` when `T::MIN` is the NULL sentinel so the unsigned
                // shifted range check `(v - lo) <= span` excludes NULL automatically (2 ops).
                let type_lo = if null_sentinel == Some(<$signed>::MIN) {
                    <$signed>::MIN as i64 + 1
                } else {
                    <$signed>::MIN as i64
                };
                let lo = min64.max(type_lo);
                let hi = max64.min(<$signed>::MAX as i64);
                if lo > hi {
                    if !pass_null {
                        return 0;
                    }
                    let Some(s) = null_sentinel else {
                        return 0;
                    };
                    let su = s as $unsigned;
                    let mut null_mask = 0u64;
                    if len == 64 {
                        let vnull = <$vec>::splat(su);
                        for (i, ch) in u_slice.as_chunks::<$lanes>().0.iter().enumerate() {
                            null_mask |=
                                <$vec>::from_array(*ch).simd_eq(vnull).to_bitmask() << (i * $lanes);
                        }
                    } else {
                        for (i, &vu) in u_slice.iter().enumerate() {
                            null_mask |= ((vu == su) as u64) << i;
                        }
                    }
                    return null_mask;
                }
                let u_min = (lo as $signed) as $unsigned;
                let u_span = ((hi as $signed) as $unsigned).wrapping_sub(u_min);
                let delta = (lo as u64).wrapping_sub(self.min) as usize;
                let words = self.words.as_ptr();
                let interior_null = match null_sentinel {
                    Some(s) if (s as i64) >= lo && (s as i64) <= hi => Some(s as $unsigned),
                    _ => None,
                };
                let mut hits = 0u64;
                if len == 64 {
                    let vmin = <$vec>::splat(u_min);
                    let vspan = <$vec>::splat(u_span);
                    let vzero = <$vec>::splat(0);
                    let (chunks, _) = u_slice.as_chunks::<$lanes>();
                    if let Some(su) = interior_null {
                        let vnull = <$vec>::splat(su);
                        for (i, ch) in chunks.iter().enumerate() {
                            let vu = <$vec>::from_array(*ch);
                            let is_null = vu.simd_eq(vnull);
                            let d = vu - vmin;
                            let ok = d.simd_le(vspan) & !is_null;
                            let ok_mask = ok.to_bitmask();
                            if ok_mask != 0 {
                                let d_safe = ok.select(d, vzero).to_array();
                                // SAFETY: `d_safe` is clamped to `[0, hi - lo]` and `delta + (hi - lo) <= self.span`.
                                hits |= unsafe { lookup_chunk(words, delta, d_safe, ok_mask) }
                                    << (i * $lanes);
                            }
                            if pass_null {
                                hits |= is_null.to_bitmask() << (i * $lanes);
                            }
                        }
                    } else if pass_null {
                        if let Some(s) = null_sentinel {
                            let vnull = <$vec>::splat(s as $unsigned);
                            for (i, ch) in chunks.iter().enumerate() {
                                let vu = <$vec>::from_array(*ch);
                                let d = vu - vmin;
                                let ok = d.simd_le(vspan);
                                let ok_mask = ok.to_bitmask();
                                if ok_mask != 0 {
                                    let d_safe = ok.select(d, vzero).to_array();
                                    // SAFETY: `d_safe` is clamped to `[0, hi - lo]` and `delta + (hi - lo) <= self.span`.
                                    hits |= unsafe { lookup_chunk(words, delta, d_safe, ok_mask) }
                                        << (i * $lanes);
                                }
                                hits |= vu.simd_eq(vnull).to_bitmask() << (i * $lanes);
                            }
                        } else {
                            for (i, ch) in chunks.iter().enumerate() {
                                let vu = <$vec>::from_array(*ch);
                                let d = vu - vmin;
                                let ok = d.simd_le(vspan);
                                let ok_mask = ok.to_bitmask();
                                if ok_mask != 0 {
                                    let d_safe = ok.select(d, vzero).to_array();
                                    // SAFETY: `d_safe` is clamped to `[0, hi - lo]` and `delta + (hi - lo) <= self.span`.
                                    hits |= unsafe { lookup_chunk(words, delta, d_safe, ok_mask) }
                                        << (i * $lanes);
                                }
                            }
                        }
                    } else {
                        for (i, ch) in chunks.iter().enumerate() {
                            let vu = <$vec>::from_array(*ch);
                            let d = vu - vmin;
                            let ok = d.simd_le(vspan);
                            let ok_mask = ok.to_bitmask();
                            if ok_mask != 0 {
                                let d_safe = ok.select(d, vzero).to_array();
                                // SAFETY: `d_safe` is clamped to `[0, hi - lo]` and `delta + (hi - lo) <= self.span`.
                                hits |= unsafe { lookup_chunk(words, delta, d_safe, ok_mask) }
                                    << (i * $lanes);
                            }
                        }
                    }
                } else {
                    for (i, &vu) in u_slice.iter().enumerate() {
                        if null_sentinel == Some(vu as $signed) {
                            if pass_null {
                                hits |= 1u64 << i;
                            }
                        } else {
                            let d = vu.wrapping_sub(u_min);
                            if d <= u_span {
                                let off = delta + d as usize;
                                // SAFETY: `off <= self.span`, so `(off >> 6) < self.active_words`.
                                let w = unsafe { *words.add(off >> 6) };
                                hits |= ((w >> (off & 63)) & 1) << i;
                            }
                        }
                    }
                }
                hits
            }
        }
    };
}

macro_rules! impl_probe_unsigned_word {
    ($fn_simd:ident, $fn_mem:ident, $unsigned:ty, $vec:ty, $lanes:literal) => {
        impl ExactBitset {
            #[inline(always)]
            fn $fn_simd<S: Simd>(
                &self,
                simd: S,
                reg: Option<&RegBitset>,
                values: &[$unsigned],
                pass_null: bool,
            ) -> u64 {
                if self.active_words == 0 {
                    return 0;
                }
                let len = values.len().min(64);
                let slice = &values[..len];
                let lo64 = self.min.max(1);
                let hi64 = self
                    .min
                    .saturating_add(self.span)
                    .min(<$unsigned>::MAX as u64);
                if lo64 > hi64 {
                    if !pass_null {
                        return 0;
                    }
                    let mut null_mask = 0u64;
                    if len == 64 {
                        let vzero = <$vec>::splat(0);
                        for (i, ch) in slice.as_chunks::<$lanes>().0.iter().enumerate() {
                            null_mask |=
                                <$vec>::from_array(*ch).simd_eq(vzero).to_bitmask() << (i * $lanes);
                        }
                    } else {
                        for (i, &v) in slice.iter().enumerate() {
                            null_mask |= ((v == 0) as u64) << i;
                        }
                    }
                    return null_mask;
                }
                if len == 64 {
                    if let Some(reg) = reg {
                        let u_min = lo64 as $unsigned;
                        let u_span = (hi64 - lo64) as $unsigned;
                        let delta = (lo64 - self.min) as usize;
                        let vmin = <$vec>::splat(u_min);
                        let vspan = <$vec>::splat(u_span);
                        let vdelta = <$vec>::splat(delta as $unsigned);
                        let vzero = <$vec>::splat(0);
                        let (chunks, _) = slice.as_chunks::<$lanes>();
                        let mut d_buf = [vzero; 64 / $lanes];
                        let mut ok_mask = 0u64;
                        let mut null_mask = 0u64;
                        if pass_null {
                            for (i, ch) in chunks.iter().enumerate() {
                                let vu = <$vec>::from_array(*ch);
                                let d = vu - vmin;
                                let ok = d.simd_le(vspan);
                                d_buf[i] = if delta == 0 { d } else { d + vdelta };
                                ok_mask |= ok.to_bitmask() << (i * $lanes);
                                null_mask |= vu.simd_eq(vzero).to_bitmask() << (i * $lanes);
                            }
                        } else {
                            for (i, ch) in chunks.iter().enumerate() {
                                let vu = <$vec>::from_array(*ch);
                                let d = vu - vmin;
                                let ok = d.simd_le(vspan);
                                d_buf[i] = if delta == 0 { d } else { d + vdelta };
                                ok_mask |= ok.to_bitmask() << (i * $lanes);
                            }
                        }
                        return <$vec>::probe_reg(simd, reg, &d_buf, ok_mask) | null_mask;
                    }
                }
                self.$fn_mem(values, pass_null)
            }

            #[inline(always)]
            fn $fn_mem(&self, values: &[$unsigned], pass_null: bool) -> u64 {
                if self.active_words == 0 {
                    return 0;
                }
                let len = values.len().min(64);
                let slice = &values[..len];
                // Clamp `lo64 >= 1` so NULL `0` is strictly outside `[lo64, hi64]`.
                let lo64 = self.min.max(1);
                let hi64 = self
                    .min
                    .saturating_add(self.span)
                    .min(<$unsigned>::MAX as u64);
                if lo64 > hi64 {
                    if !pass_null {
                        return 0;
                    }
                    let mut null_mask = 0u64;
                    if len == 64 {
                        let vzero = <$vec>::splat(0);
                        for (i, ch) in slice.as_chunks::<$lanes>().0.iter().enumerate() {
                            null_mask |=
                                <$vec>::from_array(*ch).simd_eq(vzero).to_bitmask() << (i * $lanes);
                        }
                    } else {
                        for (i, &v) in slice.iter().enumerate() {
                            null_mask |= ((v == 0) as u64) << i;
                        }
                    }
                    return null_mask;
                }
                let u_min = lo64 as $unsigned;
                let u_span = (hi64 - lo64) as $unsigned;
                let delta = (lo64 - self.min) as usize;
                let words = self.words.as_ptr();
                let mut hits = 0u64;
                if len == 64 {
                    let vmin = <$vec>::splat(u_min);
                    let vspan = <$vec>::splat(u_span);
                    let vzero = <$vec>::splat(0);
                    let (chunks, _) = slice.as_chunks::<$lanes>();
                    if pass_null {
                        for (i, ch) in chunks.iter().enumerate() {
                            let vu = <$vec>::from_array(*ch);
                            let d = vu - vmin;
                            let ok = d.simd_le(vspan);
                            let ok_mask = ok.to_bitmask();
                            if ok_mask != 0 {
                                let d_safe = ok.select(d, vzero).to_array();
                                // SAFETY: `d_safe` is clamped to `[0, hi64 - lo64]` and `delta + (hi64 - lo64) <= self.span`.
                                hits |= unsafe { lookup_chunk(words, delta, d_safe, ok_mask) }
                                    << (i * $lanes);
                            }
                            hits |= vu.simd_eq(vzero).to_bitmask() << (i * $lanes);
                        }
                    } else {
                        for (i, ch) in chunks.iter().enumerate() {
                            let vu = <$vec>::from_array(*ch);
                            let d = vu - vmin;
                            let ok = d.simd_le(vspan);
                            let ok_mask = ok.to_bitmask();
                            if ok_mask != 0 {
                                let d_safe = ok.select(d, vzero).to_array();
                                // SAFETY: `d_safe` is clamped to `[0, hi64 - lo64]` and `delta + (hi64 - lo64) <= self.span`.
                                hits |= unsafe { lookup_chunk(words, delta, d_safe, ok_mask) }
                                    << (i * $lanes);
                            }
                        }
                    }
                } else {
                    for (i, &v) in slice.iter().enumerate() {
                        if v == 0 {
                            if pass_null {
                                hits |= 1u64 << i;
                            }
                        } else {
                            let d = v.wrapping_sub(u_min);
                            if d <= u_span {
                                let off = delta + d as usize;
                                // SAFETY: `off <= self.span`, so `(off >> 6) < self.active_words`.
                                let w = unsafe { *words.add(off >> 6) };
                                hits |= ((w >> (off & 63)) & 1) << i;
                            }
                        }
                    }
                }
                hits
            }
        }
    };
}

impl_probe_signed_word!(
    probe_signed_word_i64_simd,
    probe_signed_word_i64_memory,
    i64,
    u64,
    u64x8,
    8
);
impl_probe_signed_word!(
    probe_signed_word_i32_simd,
    probe_signed_word_i32_memory,
    i32,
    u32,
    u32x16,
    16
);
impl_probe_signed_word!(
    probe_signed_word_i16_simd,
    probe_signed_word_i16_memory,
    i16,
    u16,
    u16x32,
    32
);
impl_probe_signed_word!(
    probe_signed_word_i8_simd,
    probe_signed_word_i8_memory,
    i8,
    u8,
    u8x64,
    64
);
impl_probe_unsigned_word!(
    probe_unsigned_word_u32_simd,
    probe_unsigned_word_u32_memory,
    u32,
    u32x16,
    16
);
impl_probe_unsigned_word!(
    probe_unsigned_word_u16_simd,
    probe_unsigned_word_u16_memory,
    u16,
    u16x32,
    32
);
