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

//! Single-word 6-bit Bloom filter (`WordBloom`) and exact dense bitset (`ExactBitset`) for hash
//! join runtime filters. All allocations are OOM-safe with zero leaked bytes.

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

pub const BITS_PER_KEY: usize = 12;
pub const MAX_BLOOM_BYTES: usize = 16 * 1024 * 1024;
const MAX_BLOOM_WORDS: usize = MAX_BLOOM_BYTES / size_of::<u64>();
const MIN_BLOOM_WORDS: usize = 4;
pub const MAX_BLOOM_KEYS: usize = 8_000_000;
pub const PREFETCH_THRESHOLD_BYTES: usize = 256 * 1024;
const PREFETCH_DISTANCE: usize = 16;
pub const SMALL_BITSET_DISTANCE: u64 = 65_536;
const EXACT_BITSET_FACTOR: usize = 8;
const MIN_LARGE_BITSET_BYTES: usize = 512 * 1024;
const MAX_LARGE_BITSET_BYTES: usize = 8 * 1024 * 1024;
const PATTERNS: usize = 4_096;

/// Runtime prefetch cutoff derived from detected per-core L2 cache (`l2 / 4`, clamped to
/// `[64 KiB, PREFETCH_THRESHOLD_BYTES]`).
#[inline]
pub fn prefetch_threshold_bytes() -> usize {
    (l2_cache_bytes() / 4).clamp(64 * 1024, PREFETCH_THRESHOLD_BYTES)
}

#[repr(C, align(64))]
struct OtherBits([u8; PATTERNS + 7]);

static OTHER_BITS: OtherBits = OtherBits({
    let mut bytes = [u8::MAX; PATTERNS + 7];
    let (mut state, mut at) = (0u64, 0);
    while at < bytes.len() {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let m = (state ^ state >> 30).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let m = (m ^ m >> 27).wrapping_mul(0x94D0_49BB_1331_11EB);
        if at % 8 < 6 {
            bytes[at] = !(1 << (m >> 61));
        }
        at += 1;
    }
    bytes
});

#[inline(always)]
fn other_bits_of(hash: u64) -> u64 {
    let place = hash as usize & (PATTERNS - 1);
    // SAFETY: `OTHER_BITS` has 7 trailing bytes past `PATTERNS - 1`.
    unsafe { (OTHER_BITS.0.as_ptr().add(place) as *const u64).read_unaligned() }
}

/// Shifts `hits` left by 1 and sets bit 0 iff `bits == u64::MAX`.
#[inline(always)]
fn push_hit(hits: &mut u64, bits: u64) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: operates on general registers only.
    unsafe {
        std::arch::asm!(
            "add {bits}, 1", "adc {hits}, {hits}",
            bits = inout(reg) bits => _, hits = inout(reg) *hits,
            options(pure, nomem, nostack),
        );
    }
    #[cfg(target_arch = "aarch64")]
    // SAFETY: operates on general registers only.
    unsafe {
        std::arch::asm!(
            "cmn {bits}, #1", "adc {hits}, {hits}, {hits}",
            bits = in(reg) bits, hits = inout(reg) *hits,
            options(pure, nomem, nostack),
        );
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    {
        *hits = *hits << 1 | (bits == u64::MAX) as u64;
    }
}

macro_rules! for_each_prefetched {
    ($slice:expr, $do_pf:expr, $next:ident => $pf:expr, $item:ident => $body:expr) => {{
        let ahead = if $do_pf {
            $slice.get(PREFETCH_DISTANCE..).unwrap_or_default()
        } else {
            &[]
        };
        let (first, rest) = $slice.split_at(ahead.len());
        for (&$item, &$next) in first.iter().zip(ahead) {
            $pf;
            $body;
        }
        for &$item in rest {
            $body;
        }
    }};
}

#[derive(Copy, Clone)]
struct Table {
    words: *mut u64,
    last: u32,
}

impl Table {
    #[inline(always)]
    fn word(self, hash: u64) -> *mut u64 {
        self.words
            .wrapping_add(((hash >> 32) as u32 & self.last) as usize)
    }

    #[inline(always)]
    unsafe fn bits(self, hash: u64) -> u64 {
        // SAFETY: caller guarantees `self.words` holds `last + 1` initialized words.
        unsafe { *self.word(hash) | other_bits_of(hash) }
    }
}

/// Power-of-two array of 64-bit words, each holding all 6 Bloom bits for its keys.
pub struct WordBloom {
    words: Block,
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
    pub fn empty(allocator: &QdbAllocator) -> Self {
        Self { words: Block::empty(allocator), active_words: 0 }
    }

    pub fn words_for_keys(expected_distinct: usize) -> Option<usize> {
        (expected_distinct <= MAX_BLOOM_KEYS).then(|| {
            expected_distinct
                .saturating_mul(BITS_PER_KEY)
                .div_ceil(64)
                .next_power_of_two()
                .clamp(MIN_BLOOM_WORDS, MAX_BLOOM_WORDS)
        })
    }

    #[cfg(test)]
    pub fn try_new(n: usize, a: &QdbAllocator) -> Option<Self> {
        let mut b = Self::empty(a);
        b.prepare_with_budget(n, a, usize::MAX).then_some(b)
    }

    #[cfg(test)]
    pub fn prepare(&mut self, n: usize, a: &QdbAllocator) -> bool {
        self.prepare_with_budget(n, a, usize::MAX)
    }

    pub fn prepare_with_budget(
        &mut self,
        n: usize,
        alloc: &QdbAllocator,
        max_bytes: usize,
    ) -> bool {
        self.active_words = 0;
        let Some(words) = Self::words_for_keys(n) else {
            self.words.free();
            return false;
        };
        let needed = words * size_of::<u64>();
        if self.words.size() == needed {
            // SAFETY: `self.words` holds `needed` exclusively owned writable bytes.
            unsafe { self.words.ptr().write_bytes(0, needed) };
            self.active_words = words;
            return true;
        }
        self.words.free();
        if needed > max_bytes {
            return false;
        }
        match Block::zeroed_aligned(needed, alloc) {
            Ok(block) => {
                (self.words, self.active_words) = (block, words);
                true
            }
            Err(_) => {
                let _ = take_last_alloc_error();
                false
            }
        }
    }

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
    fn table(&self) -> Option<Table> {
        let last = (self.active_words as u32).checked_sub(1)?;
        Some(Table { words: self.words.ptr() as *mut u64, last })
    }

    #[cfg(test)]
    pub fn words(&self) -> &[u64] {
        if self.active_words == 0 {
            &[]
        } else {
            // SAFETY: `prepare_with_budget` zeroed `active_words` words.
            unsafe { slice::from_raw_parts(self.words.ptr() as *const u64, self.active_words) }
        }
    }

    #[cfg(test)]
    pub fn insert_hash(&mut self, h: u64) {
        self.insert_hashes(&[h]);
    }

    #[cfg(test)]
    pub fn insert_hash_atomic(&self, h: u64) {
        self.insert_hashes_atomic(&[h]);
    }

    #[inline(always)]
    pub fn insert_hashes(&mut self, hashes: &[u64]) {
        self.insert_hashes_inner::<false>(hashes);
    }

    #[inline(always)]
    pub fn insert_hashes_atomic(&self, hashes: &[u64]) {
        self.insert_hashes_inner::<true>(hashes);
    }

    #[inline(always)]
    fn insert_hashes_inner<const ATOMIC: bool>(&self, hashes: &[u64]) {
        let Some(table) = self.table() else { return };
        for_each_prefetched!(hashes, self.needs_prefetch(),
            next => prefetch_read(table.word(next)),
            hash => {
                let (bits, ptr) = (!other_bits_of(hash), table.word(hash));
                if ATOMIC {
                    // SAFETY: parallel build mutates active words only via relaxed atomics.
                    let w = unsafe { AtomicU64::from_ptr(ptr) };
                    if w.load(Ordering::Relaxed) & bits != bits {
                        w.fetch_or(bits, Ordering::Relaxed);
                    }
                } else {
                    // SAFETY: exclusive `&mut self` caller guarantees unique ownership.
                    unsafe { *ptr |= bits };
                }
            }
        );
    }

    #[cfg(test)]
    pub fn merge_from(&mut self, other: &Self) -> bool {
        if self.active_words == 0 || self.active_words != other.active_words {
            return false;
        }
        let dst = self.words.ptr() as *mut u64;
        for (at, &bits) in other.words().iter().enumerate() {
            // SAFETY: both filters hold `active_words` words.
            unsafe { *dst.add(at) |= bits };
        }
        true
    }

    #[inline(always)]
    pub fn probe_hash(&self, hash: u64) -> bool {
        // SAFETY: filter is published and immutable during probing.
        self.table()
            .is_none_or(|t| unsafe { t.bits(hash) == u64::MAX })
    }

    #[inline(always)]
    pub fn probe_word(&self, hashes: &[u64], len: usize) -> u64 {
        let len = len.min(64).min(hashes.len());
        let Some(table) = self.table() else {
            return first_rows(len);
        };
        let own = hashes.get(..len).unwrap_or_default();
        let mut hits = 0u64;
        if !self.needs_prefetch() {
            let (rest, chunks) = own.as_rchunks::<8>();
            for chunk in chunks.iter().rev() {
                for &hash in chunk.iter().rev() {
                    // SAFETY: filter is published and immutable during probing.
                    push_hit(&mut hits, unsafe { table.bits(hash) });
                }
            }
            for &hash in rest.iter().rev() {
                // SAFETY: filter is published and immutable during probing.
                push_hit(&mut hits, unsafe { table.bits(hash) });
            }
            return hits;
        }
        let ahead = hashes.get(PREFETCH_DISTANCE..).unwrap_or_default();
        let ahead = ahead.get(..len).unwrap_or(ahead);
        let (first, rest) = own.split_at(ahead.len());
        for (&hash, &next) in first.iter().zip(ahead) {
            prefetch_read(table.word(next));
            // SAFETY: filter is published and immutable during probing.
            push_hit(&mut hits, unsafe { table.bits(hash) });
        }
        for &hash in rest {
            // SAFETY: filter is published and immutable during probing.
            push_hit(&mut hits, unsafe { table.bits(hash) });
        }
        hits.reverse_bits()
            .checked_shr(u64::BITS - len as u32)
            .unwrap_or(0)
    }
}

/// Exact dense bitset for bounded integer / `CHAR` / `IPV4` keys (0% FPP, zero hashing).
/// Small bitsets (`<= Simd::REG_BITSET_MAX_BITS`) stay register-resident via [`RegBitset`].
pub struct ExactBitset {
    min: u64,
    span: u64,
    active_words: usize,
    words: AcVec<u64>,
}

impl Renew for ExactBitset {
    fn renew(&mut self, excess: &mut Excess) {
        (self.min, self.span, self.active_words) = (0, 0, 0);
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

    #[inline]
    pub fn large_bitset_bytes() -> usize {
        l2_cache_bytes()
            .saturating_mul(2)
            .clamp(MIN_LARGE_BITSET_BYTES, MAX_LARGE_BITSET_BYTES)
    }

    pub fn is_dense(span: u64, rows: usize) -> bool {
        let bloom =
            WordBloom::words_for_keys(rows).map_or(MAX_BLOOM_BYTES, |w| w * size_of::<u64>());
        let bytes = (bloom * EXACT_BITSET_FACTOR)
            .min(Self::large_bitset_bytes())
            .max(bloom);
        span <= SMALL_BITSET_DISTANCE || span < bytes as u64 * 8
    }

    #[cfg(test)]
    pub fn prepare(&mut self, min: u64, span: u64) -> bool {
        self.prepare_with_budget(min, span, usize::MAX)
    }

    pub fn prepare_with_budget(&mut self, min: u64, span: u64, max_bytes: usize) -> bool {
        debug_assert!(span < MAX_BLOOM_BYTES as u64 * 8);
        let word_count = (span as usize + 1).div_ceil(64);
        let needed = word_count * size_of::<u64>();
        let current = self.words.capacity() * size_of::<u64>();
        if needed > current && needed - current > max_bytes {
            self.clear_and_free();
            return false;
        }
        self.words.clear();
        if self.words.resize(word_count, 0).is_err() {
            let _ = take_last_alloc_error();
            self.clear_and_free();
            return false;
        }
        (self.min, self.span, self.active_words) = (min, span, word_count);
        true
    }

    pub fn clear_and_free(&mut self) {
        (self.min, self.span, self.active_words) = (0, 0, 0);
        let alloc = self.words.allocator().clone();
        self.words = AcVec::new_in(alloc);
    }

    #[inline(always)]
    pub fn is_active(&self) -> bool {
        self.active_words > 0
    }

    #[inline(always)]
    pub fn bytes(&self) -> usize {
        self.active_words * size_of::<u64>()
    }

    #[cfg(test)]
    pub fn insert_raw(&mut self, value: u64) {
        self.insert_raw_batch(&[value]);
    }

    #[inline(always)]
    pub fn insert_raw_batch(&mut self, values: &[u64]) {
        self.insert_raw_batch_inner::<false>(values);
    }

    #[inline(always)]
    pub fn insert_raw_batch_atomic(&self, values: &[u64]) {
        self.insert_raw_batch_inner::<true>(values);
    }

    #[inline(always)]
    fn insert_raw_batch_inner<const ATOMIC: bool>(&self, values: &[u64]) {
        if self.active_words == 0 {
            return;
        }
        let (min, span, ptr) = (self.min, self.span, self.words.as_ptr() as *mut u64);
        let do_pf = self.bytes() > prefetch_threshold_bytes();
        for_each_prefetched!(values, do_pf,
            next => {
                let dn = next.wrapping_sub(min);
                if dn <= span { prefetch_read(ptr.wrapping_add((dn >> 6) as usize)); }
            },
            v => {
                let d = v.wrapping_sub(min);
                if d <= span {
                    let bit = 1u64 << (d & 63);
                    // SAFETY: `d <= span` implies `(d >> 6) < active_words`.
                    let slot = unsafe { ptr.add((d >> 6) as usize) };
                    if ATOMIC {
                        // SAFETY: parallel build mutates only via relaxed atomics.
                        let atom = unsafe { AtomicU64::from_ptr(slot) };
                        if atom.load(Ordering::Relaxed) & bit == 0 {
                            atom.fetch_or(bit, Ordering::Relaxed);
                        }
                    } else {
                        // SAFETY: exclusive `&mut self` caller guarantees unique ownership.
                        unsafe { *slot |= bit };
                    }
                }
            }
        );
    }

    #[inline(always)]
    pub fn contains_raw(&self, value: u64) -> bool {
        if self.active_words == 0 {
            return false;
        }
        let d = value.wrapping_sub(self.min);
        // SAFETY: `d <= span` implies `(d >> 6) < active_words`.
        d <= self.span
            && ((unsafe { *self.words.get_unchecked((d >> 6) as usize) } >> (d & 63)) & 1) != 0
    }

    pub fn count_ones(&self, tier: Tier) -> u64 {
        let words = &self.words[..self.active_words];
        dispatch(
            tier,
            Loop(
                #[inline(always)]
                || words.iter().map(|&w| w.count_ones() as u64).sum(),
            ),
        )
    }

    #[inline(always)]
    pub fn reg_bitset<S: Simd>(&self) -> Option<RegBitset> {
        let max_words = S::REG_BITSET_MAX_BITS / 64;
        if max_words == 0 || self.active_words == 0 || self.active_words > max_words {
            return None;
        }
        let mut table = [0u64; 16];
        table[..self.active_words].copy_from_slice(&self.words[..self.active_words]);
        Some(RegBitset { table, word_count: self.active_words })
    }
}

#[derive(Copy, Clone)]
pub struct RegBitset {
    pub(crate) table: [u64; 16],
    pub(crate) word_count: usize,
}

trait RegProbe<S: Simd>: Sized {
    fn probe_reg(simd: S, reg: &RegBitset, buf: &Self, mask: u64) -> u64;
}
impl<S: Simd> RegProbe<S> for [u64x8; 8] {
    #[inline(always)]
    fn probe_reg(s: S, r: &RegBitset, b: &Self, m: u64) -> u64 {
        s.reg_bitset_u64_64(&r.table, r.word_count, b, m)
    }
}
impl<S: Simd> RegProbe<S> for [u32x16; 4] {
    #[inline(always)]
    fn probe_reg(s: S, r: &RegBitset, b: &Self, m: u64) -> u64 {
        s.reg_bitset_u32_64(&r.table, r.word_count, b, m)
    }
}
impl<S: Simd> RegProbe<S> for [u16x32; 2] {
    #[inline(always)]
    fn probe_reg(s: S, r: &RegBitset, b: &Self, m: u64) -> u64 {
        s.reg_bitset_u16_64(&r.table, r.word_count, b, m)
    }
}
impl<S: Simd> RegProbe<S> for [u8x64; 1] {
    #[inline(always)]
    fn probe_reg(s: S, r: &RegBitset, b: &Self, m: u64) -> u64 {
        s.reg_bitset_u8_64(&r.table, r.word_count, b[0], m)
    }
}

pub(crate) trait AsUsize: Copy {
    fn as_usize(self) -> usize;
}
impl AsUsize for u8 {
    #[inline(always)]
    fn as_usize(self) -> usize {
        self as usize
    }
}
impl AsUsize for u16 {
    #[inline(always)]
    fn as_usize(self) -> usize {
        self as usize
    }
}
impl AsUsize for u32 {
    #[inline(always)]
    fn as_usize(self) -> usize {
        self as usize
    }
}
impl AsUsize for u64 {
    #[inline(always)]
    fn as_usize(self) -> usize {
        self as usize
    }
}

/// Tests `N` bit positions `delta + d[j]` in `words`, masking hits by `ok_mask`.
///
/// # Safety
/// Every index with `ok_mask` set (and every `d[j]` when dense) satisfies `(delta + d[j]) >> 6`
/// in bounds of `words`.
#[inline(always)]
pub(crate) unsafe fn lookup_chunk<T: AsUsize, const N: usize>(
    words: *const u64,
    delta: usize,
    d: [T; N],
    ok_mask: u64,
) -> u64 {
    const { assert!(N > 0 && N <= 64 && N.is_multiple_of(4)) };
    let mut hits = 0u64;
    if ok_mask.count_ones() <= (N as u32 / 4).max(2) {
        let mut rem = ok_mask;
        while rem != 0 {
            let j = rem.trailing_zeros() as usize;
            rem &= rem - 1;
            // SAFETY: forwarded to caller.
            unsafe {
                let off = delta + d.get_unchecked(j).as_usize();
                hits |= ((*words.add(off >> 6) >> (off & 63)) & 1) << j;
            }
        }
        return hits;
    }
    let mut j = 0;
    while j + 4 <= N {
        // SAFETY: forwarded to caller; `j + 3 < N`.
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

macro_rules! probe_u_words_core {
    ($self:expr, $simd:expr, $reg:expr, $u_slice:expr, $u_min:expr, $u_span:expr, $delta:expr,
     $null_check:expr, $exclude_null:expr, $pass_null:expr, $unsigned:ty, $vec:ty, $lanes:literal, $fits_delta:expr) => {{
        let (u_slice, words) = ($u_slice, $self.words.as_ptr());
        if u_slice.len() != 64 {
            let mut hits = 0u64;
            for (i, &vu) in u_slice.iter().enumerate() {
                if $null_check == Some(vu) {
                    if $pass_null {
                        hits |= 1u64 << i;
                    }
                    continue;
                }
                let d = vu.wrapping_sub($u_min);
                if d <= $u_span {
                    let off = $delta + d as usize;
                    // SAFETY: `off <= self.span` implies `(off >> 6) < active_words`.
                    hits |= ((unsafe { *words.add(off >> 6) } >> (off & 63)) & 1) << i;
                }
            }
            return hits;
        }
        let (vmin, vspan, vzero) = (
            <$vec>::splat($u_min),
            <$vec>::splat($u_span),
            <$vec>::splat(0),
        );
        let (chunks, _) = u_slice.as_chunks::<$lanes>();
        if let Some(reg) = $reg {
            if $fits_delta || $delta == 0 || $self.span < 256 {
                match ($null_check, $delta == 0) {
                    (None, true) => {
                        let (mut d_buf, mut ok_mask) = ([vzero; 64 / $lanes], 0u64);
                        for (i, ch) in chunks.iter().enumerate() {
                            let d = <$vec>::from_array(*ch) - vmin;
                            d_buf[i] = d;
                            ok_mask |= d.simd_le(vspan).to_bitmask() << (i * $lanes);
                        }
                        return if ok_mask == 0 {
                            0
                        } else {
                            RegProbe::probe_reg($simd, reg, &d_buf, ok_mask)
                        };
                    }
                    (None, false) => {
                        let (vdelta, mut d_buf, mut ok_mask) =
                            (<$vec>::splat($delta as $unsigned), [vzero; 64 / $lanes], 0u64);
                        for (i, ch) in chunks.iter().enumerate() {
                            let d = <$vec>::from_array(*ch) - vmin;
                            d_buf[i] = d + vdelta;
                            ok_mask |= d.simd_le(vspan).to_bitmask() << (i * $lanes);
                        }
                        return if ok_mask == 0 {
                            0
                        } else {
                            RegProbe::probe_reg($simd, reg, &d_buf, ok_mask)
                        };
                    }
                    (Some(su), is_zero_delta) => {
                        let (vnull, vdelta) = (<$vec>::splat(su), <$vec>::splat($delta as $unsigned));
                        let (mut d_buf, mut ok_mask, mut null_mask) =
                            ([vzero; 64 / $lanes], 0u64, 0u64);
                        for (i, ch) in chunks.iter().enumerate() {
                            let vu = <$vec>::from_array(*ch);
                            let is_n = vu.simd_eq(vnull);
                            let d = vu - vmin;
                            let mut ok = d.simd_le(vspan);
                            if $exclude_null {
                                ok &= !is_n;
                            }
                            if $pass_null {
                                null_mask |= is_n.to_bitmask() << (i * $lanes);
                            }
                            d_buf[i] = if is_zero_delta { d } else { d + vdelta };
                            ok_mask |= ok.to_bitmask() << (i * $lanes);
                        }
                        return if ok_mask == 0 {
                            null_mask
                        } else {
                            RegProbe::probe_reg($simd, reg, &d_buf, ok_mask) | null_mask
                        };
                    }
                }
            }
        }
        let mut hits = 0u64;
        if let Some(su) = $null_check {
            let vnull = <$vec>::splat(su);
            for (i, ch) in chunks.iter().enumerate() {
                let vu = <$vec>::from_array(*ch);
                let is_n = vu.simd_eq(vnull);
                let d = vu - vmin;
                let mut ok = d.simd_le(vspan);
                if $exclude_null {
                    ok &= !is_n;
                }
                if $pass_null {
                    hits |= is_n.to_bitmask() << (i * $lanes);
                }
                let ok_mask = ok.to_bitmask();
                if ok_mask != 0 {
                    // SAFETY: `ok.select(d, vzero)` is in `[0, u_span]` and `delta + u_span <= span`.
                    hits |= unsafe {
                        lookup_chunk(words, $delta, ok.select(d, vzero).to_array(), ok_mask)
                    } << (i * $lanes);
                }
            }
        } else {
            for (i, ch) in chunks.iter().enumerate() {
                let d = <$vec>::from_array(*ch) - vmin;
                let ok = d.simd_le(vspan);
                let ok_mask = ok.to_bitmask();
                if ok_mask != 0 {
                    // SAFETY: `ok.select(d, vzero)` is in `[0, u_span]` and `delta + u_span <= span`.
                    hits |= unsafe {
                        lookup_chunk(words, $delta, ok.select(d, vzero).to_array(), ok_mask)
                    } << (i * $lanes);
                }
            }
        }
        hits
    }};
}

macro_rules! null_only_mask {
    ($u_slice:expr, $sentinel:expr, $vec:ty, $lanes:literal) => {{
        let (u_slice, mut mask) = ($u_slice, 0u64);
        if u_slice.len() == 64 {
            let vnull = <$vec>::splat($sentinel);
            for (i, ch) in u_slice.as_chunks::<$lanes>().0.iter().enumerate() {
                mask |= <$vec>::from_array(*ch).simd_eq(vnull).to_bitmask() << (i * $lanes);
            }
        } else {
            for (i, &vu) in u_slice.iter().enumerate() {
                mask |= ((vu == $sentinel) as u64) << i;
            }
        }
        mask
    }};
}

macro_rules! impl_exact_probe {
    (signed, $pub_simd:ident, $pub_test:ident, $signed:ty, $unsigned:ty, $vec:ty, $lanes:literal, $fits_delta:expr) => {
        impl ExactBitset {
            #[inline(always)]
            pub fn $pub_simd<S: Simd>(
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
                // SAFETY: `$signed` and `$unsigned` share size and alignment.
                let u_slice =
                    unsafe { slice::from_raw_parts(values.as_ptr() as *const $unsigned, len) };
                let (min64, max64) = (self.min as i64, self.min.wrapping_add(self.span) as i64);
                let type_lo =
                    <$signed>::MIN as i64 + i64::from(null_sentinel == Some(<$signed>::MIN));
                let (lo, hi) = (min64.max(type_lo), max64.min(<$signed>::MAX as i64));
                if lo > hi {
                    return match null_sentinel {
                        Some(s) if pass_null => {
                            null_only_mask!(u_slice, s as $unsigned, $vec, $lanes)
                        }
                        _ => 0,
                    };
                }
                let u_min = (lo as $signed) as $unsigned;
                let u_span = ((hi as $signed) as $unsigned).wrapping_sub(u_min);
                let delta = (lo as u64).wrapping_sub(self.min) as usize;
                let (mut interior, mut null_check) = (false, None);
                if let Some(s) = null_sentinel {
                    if (s as i64) >= lo && (s as i64) <= hi {
                        (interior, null_check) = (true, Some(s as $unsigned));
                    } else if pass_null {
                        null_check = Some(s as $unsigned);
                    }
                }
                probe_u_words_core!(
                    self,
                    simd,
                    reg,
                    u_slice,
                    u_min,
                    u_span,
                    delta,
                    null_check,
                    interior,
                    pass_null,
                    $unsigned,
                    $vec,
                    $lanes,
                    $fits_delta
                )
            }

            #[cfg(test)]
            pub fn $pub_test(
                &self,
                values: &[$signed],
                null_sentinel: Option<$signed>,
                pass_null: bool,
            ) -> u64 {
                struct T<'a>(&'a ExactBitset, &'a [$signed], Option<$signed>, bool);
                impl crate::kernel::simd::SimdTask for T<'_> {
                    type Output = u64;
                    fn run<S: Simd>(self, simd: S) -> u64 {
                        self.0.$pub_simd(simd, None, self.1, self.2, self.3)
                    }
                }
                dispatch(Tier::detect(), T(self, values, null_sentinel, pass_null))
            }
        }
    };
    (unsigned, $pub_simd:ident, $pub_test:ident, $unsigned:ty, $vec:ty, $lanes:literal) => {
        impl ExactBitset {
            #[inline(always)]
            pub fn $pub_simd<S: Simd>(
                &self,
                simd: S,
                reg: Option<&RegBitset>,
                values: &[$unsigned],
                pass_null: bool,
            ) -> u64 {
                if self.active_words == 0 {
                    return 0;
                }
                let u_slice = &values[..values.len().min(64)];
                let (lo64, hi64) = (
                    self.min.max(1),
                    self.min
                        .saturating_add(self.span)
                        .min(<$unsigned>::MAX as u64),
                );
                if lo64 > hi64 {
                    return if pass_null {
                        null_only_mask!(u_slice, 0 as $unsigned, $vec, $lanes)
                    } else {
                        0
                    };
                }
                probe_u_words_core!(
                    self,
                    simd,
                    reg,
                    u_slice,
                    lo64 as $unsigned,
                    (hi64 - lo64) as $unsigned,
                    (lo64 - self.min) as usize,
                    pass_null.then_some(0 as $unsigned),
                    false,
                    pass_null,
                    $unsigned,
                    $vec,
                    $lanes,
                    true
                )
            }

            #[cfg(test)]
            pub fn $pub_test(&self, values: &[$unsigned], pass_null: bool) -> u64 {
                struct T<'a>(&'a ExactBitset, &'a [$unsigned], bool);
                impl crate::kernel::simd::SimdTask for T<'_> {
                    type Output = u64;
                    fn run<S: Simd>(self, simd: S) -> u64 {
                        self.0.$pub_simd(simd, None, self.1, self.2)
                    }
                }
                dispatch(Tier::detect(), T(self, values, pass_null))
            }
        }
    };
}

impl_exact_probe!(
    signed,
    probe_i64_word_simd,
    probe_i64_word,
    i64,
    u64,
    u64x8,
    8,
    true
);
impl_exact_probe!(
    signed,
    probe_i32_word_simd,
    probe_i32_word,
    i32,
    u32,
    u32x16,
    16,
    true
);
impl_exact_probe!(
    signed,
    probe_i16_word_simd,
    probe_i16_word,
    i16,
    u16,
    u16x32,
    32,
    true
);
impl_exact_probe!(
    signed,
    probe_i8_word_simd,
    probe_i8_word,
    i8,
    u8,
    u8x64,
    64,
    false
);
impl_exact_probe!(
    unsigned,
    probe_u32_word_simd,
    probe_u32_word,
    u32,
    u32x16,
    16
);
impl_exact_probe!(
    unsigned,
    probe_u16_word_simd,
    probe_u16_word,
    u16,
    u16x32,
    32
);
