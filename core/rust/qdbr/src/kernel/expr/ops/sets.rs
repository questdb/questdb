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

//! The sets and maps kernels prepare from values that do not change from row
//! to row, and look up a vector of keys at a time: the elements of an IN, the
//! WHEN values of a SWITCH.
//!
//! - [`WordSet`] and [`WordMap`]: 64-bit words;
//! - [`WideSet`]: values of several words, a UUID or a LONG256;
//! - [`DoubleSet`] and [`DoubleMap`]: doubles, which equal within a tolerance;
//! - [`TextSet`] and [`TextMap`]: texts.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::ops::arith::DOUBLE_TOLERANCE;
use crate::kernel::expr::ops::blocks::equal;
use crate::kernel::expr::ops::kernels::{gather, splat, LANES, V};
use crate::kernel::expr::ops::text::kernels::{
    heads, is_ascii, is_null, keys, longer_than, settle, Views,
};
use crate::kernel::expr::ops::text::utf::{equal_bytes, equal_encodings};
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View, KEY_MASK};
use crate::kernel::hash::hash_var;
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};
use std::array::from_fn;
use std::marker::PhantomData;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{mask8x64, u8x64, Mask, Select, Simd};

/// The lanes of a vector of 64-bit values.
pub type Lanes = Mask<i64, LANES>;

/// A set of 64-bit words, which tests a vector of them at once.
///
/// A few elements compare with every key. More are a hash table of open
/// addressing, at most half full, whose slots hold the elements themselves:
/// the probe of a vector gathers a slot per lane, and goes on with the next
/// slots only for the lanes that found another element.
pub struct WordSet {
    /// The elements, or the slots of the table.
    slots: AcVec<i64>,
    /// What an empty slot of the table holds, which is no element.
    empty: i64,
    /// The bits of a hash above the index of a slot, or 0 without a table.
    shift: u32,
}

/// The largest set that compares every element, or every word of its values.
pub const MAX_LISTED: usize = 16;
/// Maximum range span (`max - min + 1`) represented as an L1-resident bitmap (`<= 8 KiB`).
const BITMAP_MAX_SPAN: u64 = 65_536;
/// The largest set, whose table has slots a hash of 32 bits indexes.
const MAX_ELEMENTS: usize = 1 << 30;

impl WordSet {
    pub fn new(mut elements: AcVec<i64>) -> KernelResult<Self> {
        elements.sort_unstable();
        dedup(&mut elements, |a, b| a == b);
        let count = elements.len();
        if count <= MAX_LISTED {
            return Ok(Self { slots: elements, empty: 0, shift: 0 });
        }
        // the first gap from 0 on
        let from = elements.partition_point(|&element| element < 0);
        let mut empty = 0;
        for &element in elements.iter().skip(from) {
            if element != empty {
                break;
            }
            empty = element.wrapping_add(1);
        }
        if count > MAX_ELEMENTS {
            return Err(KernelError::query(format!(
                "a set of too many values [count={count}, max={MAX_ELEMENTS}]"
            )));
        }
        let size = (count * 2).next_power_of_two();
        let mut slots = AcVec::with_capacity_in(size, elements.allocator().clone())?;
        slots.resize(size, empty)?;
        let shift = u32::BITS - size.trailing_zeros();
        for &element in elements.iter() {
            let mut slot = (hash(splat(element)).as_array()[0] >> shift) as usize;
            while slots[slot] != empty {
                slot = (slot + 1) & (size - 1);
            }
            slots[slot] = element;
        }
        Ok(Self { slots, empty, shift })
    }

    /// The number of slots, which number the elements.
    pub fn slots(&self) -> usize {
        self.slots.len()
    }

    /// The slot of `element`.
    pub fn slot(&self, element: i64) -> Option<usize> {
        let (found, slots) = self.find(splat(element));
        found.test(0).then(|| slots.as_array()[0] as usize)
    }

    /// The lanes of `keys` that are elements.
    #[inline(always)]
    pub fn contains(&self, keys: V<i64>) -> Lanes {
        if self.shift == 0 {
            return self
                .slots
                .iter()
                .fold(Mask::splat(false), |found, &element| {
                    found | keys.simd_eq(splat(element))
                });
        }
        self.probe(keys, |_, _| {})
    }

    /// The lanes of `keys` that are elements, and the slot of each, 0 in the
    /// other lanes.
    #[inline(always)]
    pub fn find(&self, keys: V<i64>) -> (Lanes, V<u32>) {
        let mut at = splat(0u32);
        if self.shift != 0 {
            let found = self.probe(
                keys,
                #[inline(always)]
                |lanes, slots| at = lanes.cast::<i32>().select(slots, at),
            );
            return (found, at);
        }
        let mut found = Mask::splat(false);
        for (slot, &element) in self.slots.iter().enumerate() {
            let equal = keys.simd_eq(splat(element));
            at = equal.cast::<i32>().select(splat(slot as u32), at);
            found |= equal;
        }
        (found, at)
    }

    /// The lanes of `keys` the table holds. `on_found` receives lanes whose
    /// slot the probe found, and the slots.
    #[inline(always)]
    fn probe(&self, keys: V<i64>, mut on_found: impl FnMut(Lanes, V<u32>)) -> Lanes {
        let last = splat(self.slots.len() as u32 - 1);
        let empty = splat(self.empty);
        let mut at = hash(keys) >> splat(self.shift);
        let mut found = Mask::splat(false);
        // an empty slot is no element
        let mut open = keys.simd_ne(empty);
        // the table has an empty slot, so every probe ends
        while open.any() {
            at &= last;
            let slots = V::from_array(from_fn(
                #[inline(always)]
                // SAFETY: a table has slots, of which `last` is the last one.
                |lane| unsafe { *self.slots.get_unchecked(at.as_array()[lane] as usize) },
            ));
            let equal = open & slots.simd_eq(keys);
            on_found(equal, at);
            found |= equal;
            open &= slots.simd_ne(keys) & slots.simd_ne(empty);
            at += splat(1);
        }
        found
    }
}

/// Removes each element of a sorted list that is the `same` as the one before
/// it.
fn dedup<T: Copy>(elements: &mut AcVec<T>, same: impl Fn(&T, &T) -> bool) {
    let mut count = 0;
    for index in 0..elements.len() {
        if index == 0 || !same(&elements[index], &elements[count - 1]) {
            elements[count] = elements[index];
            count += 1;
        }
    }
    elements.truncate(count);
}

/// Spreads `key` over the high bits, which index a table, by products of 32
/// bits: only AVX-512 multiplies vectors of 64.
#[inline(always)]
fn hash(key: V<i64>) -> V<u32> {
    let key = key.cast::<u64>();
    let (low, high) = (key.cast::<u32>(), (key >> splat(32)).cast::<u32>());
    // two of the primes of xxHash
    (low ^ (high * splat(0x9E37_79B1))) * splat(0x85EB_CA77)
}

/// Spreads 32-bit `key` across all 32 bits for compact 32-bit open-addressed table probing.
#[inline(always)]
fn hash_u32<const N: usize>(key: Simd<i32, N>) -> Simd<u32, N> {
    let h = key.cast::<u32>() * Simd::splat(0x9E37_79B1);
    (h ^ (h >> Simd::splat(16))) * Simd::splat(0x85EB_CA77)
}

/// Membership set for 64-bit integer keys (`> MAX_LISTED` elements), accelerating tight-range
/// sets with an inline 64-bit mask or L1-resident bitmap before falling back to [`WordSet`].
pub enum LongSet {
    Mask64 {
        min: i64,
        max_diff: u64,
        bits: u64,
    },
    Bitmap {
        min: i64,
        max_diff: u64,
        words: AcVec<u64>,
    },
    Table(WordSet),
}

impl LongSet {
    pub fn new(mut elements: AcVec<i64>) -> KernelResult<Self> {
        elements.sort_unstable();
        dedup(&mut elements, |a, b| a == b);
        if elements.len() <= MAX_LISTED {
            return Ok(Self::Table(WordSet::new(elements)?));
        }
        let min = elements[0];
        let max = elements[elements.len() - 1];
        let max_diff = (max as u64).wrapping_sub(min as u64);
        if max_diff < 64 {
            let mut bits = 0u64;
            for &elem in elements.iter() {
                bits |= 1u64 << (elem as u64).wrapping_sub(min as u64);
            }
            return Ok(Self::Mask64 { min, max_diff, bits });
        }
        if max_diff < BITMAP_MAX_SPAN {
            let word_count = (max_diff as usize) / 64 + 1;
            let mut words = AcVec::with_capacity_in(word_count, elements.allocator().clone())?;
            words.resize(word_count, 0u64)?;
            for &elem in elements.iter() {
                let d = (elem as u64).wrapping_sub(min as u64) as usize;
                words[d >> 6] |= 1u64 << (d & 63);
            }
            return Ok(Self::Bitmap { min, max_diff, words });
        }
        Ok(Self::Table(WordSet::new(elements)?))
    }

    #[inline(always)]
    pub fn contains(&self, keys: V<i64>) -> Lanes {
        match self {
            Self::Mask64 { min, max_diff, bits } => {
                let diff = keys.cast::<u64>() - splat(*min as u64);
                let in_range = diff.simd_le(splat(*max_diff));
                let shifted = splat(*bits) >> (diff & splat(63));
                in_range & (shifted & splat(1)).simd_ne(splat(0))
            }
            Self::Bitmap { min, max_diff, words } => {
                let diff = keys.cast::<u64>() - splat(*min as u64);
                let in_range = diff.simd_le(splat(*max_diff));
                let word_idx = in_range.select(diff >> splat(6), splat(0));
                let word = V::from_array(from_fn(
                    #[inline(always)]
                    // SAFETY: `words` has `(max_diff / 64) + 1 >= 1` words and `word_idx` is
                    // masked to `0` whenever `diff > max_diff`.
                    |lane| unsafe { *words.get_unchecked(word_idx.as_array()[lane] as usize) },
                ));
                let shifted = word >> (diff & splat(63));
                in_range & (shifted & splat(1)).simd_ne(splat(0))
            }
            Self::Table(set) => set.contains(keys),
        }
    }

    /// Probes a dense `Sel::All` `LONG` key vector using register-resident `Simd::reg_bitset_u64_64`
    /// when `self` is a `Bitmap` fitting in the active tier's bitset registers.
    /// Returns `Ok(true)` if handled, or `Ok(false)` to fall back to the general path.
    pub fn try_probe_reg_bitset(
        &self,
        cx: &Cx,
        keys: &Vector,
        out: &mut Vector,
    ) -> KernelResult<bool> {
        let Self::Bitmap { min, max_diff, words } = self else {
            return Ok(false);
        };
        if cx.rows < 64 || keys.is_scalar() || !matches!(cx.sel, Sel::All(_)) {
            return Ok(false);
        }
        let word_count = (*max_diff as usize >> 6) + 1;
        if word_count > 16
            || word_count * 64 > cx.tier.reg_bitset_max_bits()
            || word_count > words.len()
        {
            return Ok(false);
        }
        let mut table = [0u64; 16];
        table[..word_count].copy_from_slice(&words[..word_count]);
        let src = keys.values::<i64>()?;
        let dst = out.dense::<u8>(cx.rows)?;
        let n = src.len().min(dst.len());
        struct Task<'a> {
            table: &'a [u64; 16],
            word_count: usize,
            min: u64,
            max_diff: u64,
            src: &'a [i64],
            dst: &'a mut [u8],
        }
        impl SimdTask for Task<'_> {
            type Output = ();
            #[inline(always)]
            fn run<S: Isa>(self, simd: S) {
                let Self { table, word_count, min, max_diff, src, dst } = self;
                let min_v = Simd::<u64, 8>::splat(min);
                let max_v = Simd::<u64, 8>::splat(max_diff);
                let (src_chunks, src_tail) = src.as_chunks::<64>();
                let (dst_chunks, dst_tail) = dst.as_chunks_mut::<64>();
                for (chunk, out_chunk) in src_chunks.iter().zip(dst_chunks) {
                    let mut d = [Simd::<u64, 8>::splat(0); 8];
                    let mut valid_mask = 0u64;
                    for g in 0..8 {
                        let diff = Simd::<i64, 8>::from_slice(&chunk[g * 8..(g + 1) * 8])
                            .cast::<u64>()
                            - min_v;
                        valid_mask |= diff.simd_le(max_v).to_bitmask() << (g * 8);
                        d[g] = diff;
                    }
                    let hits = if valid_mask == 0 {
                        0u64
                    } else {
                        simd.reg_bitset_u64_64(table, word_count, &d, valid_mask)
                    };
                    *out_chunk = mask8x64::from_bitmask(hits)
                        .select(u8x64::splat(1), u8x64::splat(0))
                        .to_array();
                }
                for (&k, o) in src_tail.iter().zip(dst_tail) {
                    let diff = (k as u64).wrapping_sub(min);
                    *o = (diff <= max_diff
                        && ((table[(diff >> 6) as usize] >> (diff & 63)) & 1) != 0)
                        as u8;
                }
            }
        }
        dispatch(
            cx.tier,
            Task {
                table: &table,
                word_count,
                min: *min as u64,
                max_diff: *max_diff,
                src: &src[..n],
                dst: &mut dst[..n],
            },
        );
        Ok(true)
    }
}

/// Compact 32-bit membership set for `INT` and `IPV4` (`> MAX_LISTED` elements), avoiding 64-bit
/// widening via inline 64-bit bitmask, L1-resident 32-bit bitmap, or compact 32-bit hash table
/// (`expr.md` sec. 4).
pub enum IntSet {
    Mask64 {
        min: i32,
        max_diff: u32,
        lo: u32,
        hi: u32,
    },
    Bitmap {
        min: i32,
        max_diff: u32,
        words: AcVec<u32>,
    },
    Table {
        slots: AcVec<i32>,
        empty: i32,
        shift: u32,
    },
}

impl IntSet {
    pub fn new(mut elements: AcVec<i32>) -> KernelResult<Self> {
        elements.sort_unstable();
        dedup(&mut elements, |a, b| a == b);
        let count = elements.len();
        if count > MAX_ELEMENTS {
            return Err(KernelError::query(format!(
                "a set of too many values [count={count}, max={MAX_ELEMENTS}]"
            )));
        }
        if count == 0 {
            return Ok(Self::Mask64 { min: 0, max_diff: 0, lo: 0, hi: 0 });
        }
        let min = elements[0];
        let max = elements[count - 1];
        let max_diff = (max as u32).wrapping_sub(min as u32);
        if max_diff < 64 {
            let mut bits = 0u64;
            for &elem in elements.iter() {
                bits |= 1u64 << (elem as u32).wrapping_sub(min as u32);
            }
            return Ok(Self::Mask64 {
                min,
                max_diff,
                lo: bits as u32,
                hi: (bits >> 32) as u32,
            });
        }
        if (max_diff as u64) < BITMAP_MAX_SPAN {
            let word_count = (max_diff as usize) / 32 + 1;
            let mut words = AcVec::with_capacity_in(word_count, elements.allocator().clone())?;
            words.resize(word_count, 0u32)?;
            for &elem in elements.iter() {
                let d = (elem as u32).wrapping_sub(min as u32) as usize;
                words[d >> 5] |= 1u32 << (d & 31);
            }
            return Ok(Self::Bitmap { min, max_diff, words });
        }
        // Find an unused `i32` sentinel value starting from 0 (wrapping into negatives if needed).
        let from = elements.partition_point(|&elem| elem < 0);
        let mut empty = 0i32;
        for &elem in elements.iter().skip(from).chain(elements.iter().take(from)) {
            if elem != empty {
                break;
            }
            empty = empty.wrapping_add(1);
        }
        let size = (count * 2).next_power_of_two();
        let mut slots = AcVec::with_capacity_in(size, elements.allocator().clone())?;
        slots.resize(size, empty)?;
        let shift = u32::BITS - size.trailing_zeros();
        let mask = size - 1;
        for &elem in elements.iter() {
            let mut slot = (hash_u32(Simd::<i32, 1>::splat(elem)).as_array()[0] >> shift) as usize;
            while slots[slot] != empty {
                slot = (slot + 1) & mask;
            }
            slots[slot] = elem;
        }
        Ok(Self::Table { slots, empty, shift })
    }

    #[inline(always)]
    pub fn contains<const N: usize>(&self, keys: Simd<i32, N>) -> Mask<i32, N> {
        match self {
            Self::Mask64 { min, max_diff, lo, hi } => {
                let diff = keys.cast::<u32>() - Simd::splat(*min as u32);
                let in_range = diff.simd_le(Simd::splat(*max_diff));
                let is_hi = diff.simd_ge(Simd::splat(32));
                let word = is_hi.select(Simd::splat(*hi), Simd::splat(*lo));
                let shifted = word >> (diff & Simd::splat(31));
                in_range & (shifted & Simd::splat(1)).simd_ne(Simd::splat(0))
            }
            Self::Bitmap { min, max_diff, words } => {
                let diff = keys.cast::<u32>() - Simd::splat(*min as u32);
                let in_range = diff.simd_le(Simd::splat(*max_diff));
                let word_idx = in_range.select(diff >> Simd::splat(5), Simd::splat(0));
                let word = Simd::from_array(from_fn(
                    #[inline(always)]
                    // SAFETY: `words` has `(max_diff / 32) + 1 >= 1` words and `word_idx` is
                    // masked to `0` whenever `diff > max_diff`.
                    |lane| unsafe { *words.get_unchecked(word_idx.as_array()[lane] as usize) },
                ));
                let shifted = word >> (diff & Simd::splat(31));
                in_range & (shifted & Simd::splat(1)).simd_ne(Simd::splat(0))
            }
            Self::Table { slots, empty, shift } => {
                let last = Simd::splat(slots.len() as u32 - 1);
                let empty_v = Simd::splat(*empty);
                let mut at = hash_u32(keys) >> Simd::splat(*shift);
                let mut found = Mask::splat(false);
                let mut open = keys.simd_ne(empty_v);
                while open.any() {
                    at &= last;
                    let probed = Simd::from_array(from_fn(
                        #[inline(always)]
                        // SAFETY: `slots` has power-of-two length `last + 1`.
                        |lane| unsafe { *slots.get_unchecked(at.as_array()[lane] as usize) },
                    ));
                    let equal = open & probed.simd_eq(keys);
                    found |= equal;
                    open &= probed.simd_ne(keys) & probed.simd_ne(empty_v);
                    at += Simd::splat(1);
                }
                found
            }
        }
    }

    /// Probes a dense `Sel::All` `INT`/`IPV4` key vector using register-resident
    /// `Simd::reg_bitset_u32_64` when `self` is a `Bitmap` fitting in the active tier's registers.
    /// Returns `Ok(true)` if handled, or `Ok(false)` to fall back to the general path.
    pub fn try_probe_reg_bitset(
        &self,
        cx: &Cx,
        keys: &Vector,
        out: &mut Vector,
    ) -> KernelResult<bool> {
        let Self::Bitmap { min, max_diff, words } = self else {
            return Ok(false);
        };
        if cx.rows < 64 || keys.is_scalar() || !matches!(cx.sel, Sel::All(_)) {
            return Ok(false);
        }
        let word_count = (*max_diff as usize >> 6) + 1;
        if word_count > 16 || word_count * 64 > cx.tier.reg_bitset_max_bits() {
            return Ok(false);
        }
        let mut table = [0u64; 16];
        for (i, &w) in words.iter().enumerate() {
            let dst = i >> 1;
            if dst < word_count {
                table[dst] |= (w as u64) << ((i & 1) * 32);
            }
        }
        let src = keys.values::<i32>()?;
        let dst = out.dense::<u8>(cx.rows)?;
        let n = src.len().min(dst.len());
        struct Task<'a> {
            table: &'a [u64; 16],
            word_count: usize,
            min: u32,
            max_diff: u32,
            src: &'a [i32],
            dst: &'a mut [u8],
        }
        impl SimdTask for Task<'_> {
            type Output = ();
            #[inline(always)]
            fn run<S: Isa>(self, simd: S) {
                let Self { table, word_count, min, max_diff, src, dst } = self;
                let min_v = Simd::<u32, 16>::splat(min);
                let max_v = Simd::<u32, 16>::splat(max_diff);
                let (src_chunks, src_tail) = src.as_chunks::<64>();
                let (dst_chunks, dst_tail) = dst.as_chunks_mut::<64>();
                for (chunk, out_chunk) in src_chunks.iter().zip(dst_chunks) {
                    let mut d = [Simd::<u32, 16>::splat(0); 4];
                    let mut valid_mask = 0u64;
                    for g in 0..4 {
                        let diff = Simd::<i32, 16>::from_slice(&chunk[g * 16..(g + 1) * 16])
                            .cast::<u32>()
                            - min_v;
                        valid_mask |= diff.simd_le(max_v).to_bitmask() << (g * 16);
                        d[g] = diff;
                    }
                    let hits = if valid_mask == 0 {
                        0u64
                    } else {
                        simd.reg_bitset_u32_64(table, word_count, &d, valid_mask)
                    };
                    *out_chunk = mask8x64::from_bitmask(hits)
                        .select(u8x64::splat(1), u8x64::splat(0))
                        .to_array();
                }
                for (&k, o) in src_tail.iter().zip(dst_tail) {
                    let diff = (k as u32).wrapping_sub(min);
                    *o = (diff <= max_diff
                        && ((table[(diff >> 6) as usize] >> (diff & 63)) & 1) != 0)
                        as u8;
                }
            }
        }
        dispatch(
            cx.tier,
            Task {
                table: &table,
                word_count,
                min: *min as u32,
                max_diff: *max_diff,
                src: &src[..n],
                dst: &mut dst[..n],
            },
        );
        Ok(true)
    }
}

/// Full-domain 16-bit membership set for `SHORT` (`i16`) and `CHAR` (`u16`): every possible set
/// fits either in an inline 64-bit mask or an L1-resident `<= 8 KiB` 16-bit bitmap with zero
/// widening (`expr.md` sec. 4 & 5).
pub enum ShortSet {
    Mask64 {
        min: u16,
        max_diff: u16,
        w: [u16; 4],
    },
    Bitmap {
        min: u16,
        max_diff: u16,
        words: AcVec<u16>,
    },
}

impl ShortSet {
    pub fn from_i16(mut elements: AcVec<i16>) -> KernelResult<Self> {
        elements.sort_unstable();
        dedup(&mut elements, |a, b| a == b);
        if elements.is_empty() {
            return Ok(Self::Mask64 { min: 0, max_diff: 0, w: [0; 4] });
        }
        let min = elements[0] as u16;
        let max = elements[elements.len() - 1] as u16;
        let max_diff = max.wrapping_sub(min);
        Self::build(
            min,
            max_diff,
            elements.iter().map(|&e| (e as u16).wrapping_sub(min)),
            elements.allocator(),
        )
    }

    pub fn from_u16(mut elements: AcVec<u16>) -> KernelResult<Self> {
        elements.sort_unstable();
        dedup(&mut elements, |a, b| a == b);
        if elements.is_empty() {
            return Ok(Self::Mask64 { min: 0, max_diff: 0, w: [0; 4] });
        }
        let min = elements[0];
        let max = elements[elements.len() - 1];
        let max_diff = max.wrapping_sub(min);
        Self::build(
            min,
            max_diff,
            elements.iter().map(|&e| e.wrapping_sub(min)),
            elements.allocator(),
        )
    }

    fn build(
        min: u16,
        max_diff: u16,
        diffs: impl Iterator<Item = u16>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if max_diff < 64 {
            let mut bits = 0u64;
            for d in diffs {
                bits |= 1u64 << d;
            }
            return Ok(Self::Mask64 {
                min,
                max_diff,
                w: [
                    bits as u16,
                    (bits >> 16) as u16,
                    (bits >> 32) as u16,
                    (bits >> 48) as u16,
                ],
            });
        }
        let word_count = (max_diff as usize) / 16 + 1;
        let mut words = AcVec::with_capacity_in(word_count, allocator.clone())?;
        words.resize(word_count, 0u16)?;
        for d in diffs {
            let idx = (d >> 4) as usize;
            words[idx] |= 1u16 << (d & 15);
        }
        Ok(Self::Bitmap { min, max_diff, words })
    }

    #[inline(always)]
    pub fn contains_u16<const N: usize>(&self, keys: Simd<u16, N>) -> Mask<i16, N> {
        match self {
            Self::Mask64 { min, max_diff, w } => {
                let diff = keys - Simd::splat(*min);
                let in_range = diff.simd_le(Simd::splat(*max_diff));
                let bit4 = (diff & Simd::splat(16)).simd_ne(Simd::splat(0));
                let bit5 = (diff & Simd::splat(32)).simd_ne(Simd::splat(0));
                let w01 = bit4.select(Simd::splat(w[1]), Simd::splat(w[0]));
                let w23 = bit4.select(Simd::splat(w[3]), Simd::splat(w[2]));
                let word = bit5.select(w23, w01);
                let shifted = word >> (diff & Simd::splat(15));
                in_range & (shifted & Simd::splat(1)).simd_ne(Simd::splat(0))
            }
            Self::Bitmap { min, max_diff, words } => {
                let diff = keys - Simd::splat(*min);
                let in_range = diff.simd_le(Simd::splat(*max_diff));
                let word_idx = in_range.select(diff >> Simd::splat(4), Simd::splat(0));
                let word = Simd::from_array(from_fn(
                    #[inline(always)]
                    // SAFETY: `words` has `(max_diff / 16) + 1 >= 1` words and `word_idx` is
                    // masked to `0` whenever `diff > max_diff`.
                    |lane| unsafe { *words.get_unchecked(word_idx.as_array()[lane] as usize) },
                ));
                let shifted = word >> (diff & Simd::splat(15));
                in_range & (shifted & Simd::splat(1)).simd_ne(Simd::splat(0))
            }
        }
    }

    /// Probes a dense `Sel::All` `SHORT`/`CHAR` key vector using register-resident
    /// `Simd::reg_bitset_u16_64` when `self` is a `Bitmap` fitting in the active tier's registers.
    /// Returns `Ok(true)` if handled, or `Ok(false)` to fall back to the general path.
    pub fn try_probe_reg_bitset(
        &self,
        cx: &Cx,
        keys: &Vector,
        out: &mut Vector,
    ) -> KernelResult<bool> {
        let Self::Bitmap { min, max_diff, words } = self else {
            return Ok(false);
        };
        if cx.rows < 64 || keys.is_scalar() || !matches!(cx.sel, Sel::All(_)) {
            return Ok(false);
        }
        let word_count = (*max_diff as usize >> 6) + 1;
        if word_count > 16 || word_count * 64 > cx.tier.reg_bitset_max_bits() {
            return Ok(false);
        }
        let mut table = [0u64; 16];
        for (i, &w) in words.iter().enumerate() {
            let dst = i >> 2;
            if dst < word_count {
                table[dst] |= (w as u64) << ((i & 3) * 16);
            }
        }
        let src = keys.values::<u16>()?;
        let dst = out.dense::<u8>(cx.rows)?;
        let n = src.len().min(dst.len());
        struct Task<'a> {
            table: &'a [u64; 16],
            word_count: usize,
            min: u16,
            max_diff: u16,
            src: &'a [u16],
            dst: &'a mut [u8],
        }
        impl SimdTask for Task<'_> {
            type Output = ();
            #[inline(always)]
            fn run<S: Isa>(self, simd: S) {
                let Self { table, word_count, min, max_diff, src, dst } = self;
                let min_v = Simd::<u16, 32>::splat(min);
                let max_v = Simd::<u16, 32>::splat(max_diff);
                let (src_chunks, src_tail) = src.as_chunks::<64>();
                let (dst_chunks, dst_tail) = dst.as_chunks_mut::<64>();
                for (chunk, out_chunk) in src_chunks.iter().zip(dst_chunks) {
                    let d0 = Simd::<u16, 32>::from_slice(&chunk[..32]) - min_v;
                    let d1 = Simd::<u16, 32>::from_slice(&chunk[32..]) - min_v;
                    let valid_mask =
                        d0.simd_le(max_v).to_bitmask() | (d1.simd_le(max_v).to_bitmask() << 32);
                    let hits = if valid_mask == 0 {
                        0u64
                    } else {
                        simd.reg_bitset_u16_64(table, word_count, &[d0, d1], valid_mask)
                    };
                    *out_chunk = mask8x64::from_bitmask(hits)
                        .select(u8x64::splat(1), u8x64::splat(0))
                        .to_array();
                }
                for (&k, o) in src_tail.iter().zip(dst_tail) {
                    let diff = k.wrapping_sub(min);
                    *o = (diff <= max_diff
                        && ((table[(diff >> 6) as usize] >> (diff & 63)) & 1) != 0)
                        as u8;
                }
            }
        }
        dispatch(
            cx.tier,
            Task {
                table: &table,
                word_count,
                min: *min,
                max_diff: *max_diff,
                src: &src[..n],
                dst: &mut dst[..n],
            },
        );
        Ok(true)
    }
}

/// Full-domain 8-bit membership lookup table for `BYTE` (`i8`) and `u8` (zero heap allocation).
pub struct ByteSet {
    table: [u8; 256],
    words: [u64; 16],
}

impl ByteSet {
    pub fn from_bytes(bytes: impl Iterator<Item = u8>) -> Self {
        let mut table = [0u8; 256];
        let mut words = [0u64; 16];
        for b in bytes {
            table[b as usize] = 1;
            words[(b >> 6) as usize] |= 1u64 << (b & 63);
        }
        Self { table, words }
    }

    #[inline(always)]
    pub fn contains_u8<const N: usize>(&self, keys: Simd<u8, N>) -> Simd<u8, N> {
        Simd::from_array(from_fn(
            #[inline(always)]
            |lane| self.table[keys.as_array()[lane] as usize],
        ))
    }

    /// Probes a dense `Sel::All` `BYTE`/`u8` key vector using register-resident
    /// `Simd::reg_bitset_u8_64` when the active tier supports 256-bit register bitsets.
    /// Returns `Ok(true)` if handled, or `Ok(false)` to fall back to the general path.
    pub fn try_probe_reg_bitset(
        &self,
        cx: &Cx,
        keys: &Vector,
        out: &mut Vector,
    ) -> KernelResult<bool> {
        if cx.rows < 64
            || keys.is_scalar()
            || !matches!(cx.sel, Sel::All(_))
            || cx.tier.reg_bitset_max_bits() < 256
        {
            return Ok(false);
        }
        let src = keys.values::<u8>()?;
        let dst = out.dense::<u8>(cx.rows)?;
        let n = src.len().min(dst.len());
        struct Task<'a> {
            set: &'a ByteSet,
            src: &'a [u8],
            dst: &'a mut [u8],
        }
        impl SimdTask for Task<'_> {
            type Output = ();
            #[inline(always)]
            fn run<S: Isa>(self, simd: S) {
                let Self { set, src, dst } = self;
                let (src_chunks, src_tail) = src.as_chunks::<64>();
                let (dst_chunks, dst_tail) = dst.as_chunks_mut::<64>();
                for (chunk, out_chunk) in src_chunks.iter().zip(dst_chunks) {
                    let hits = simd.reg_bitset_u8_64(
                        &set.words,
                        4,
                        Simd::<u8, 64>::from_array(*chunk),
                        u64::MAX,
                    );
                    *out_chunk = mask8x64::from_bitmask(hits)
                        .select(u8x64::splat(1), u8x64::splat(0))
                        .to_array();
                }
                for (&b, o) in src_tail.iter().zip(dst_tail) {
                    *o = set.table[b as usize];
                }
            }
        }
        dispatch(
            cx.tier,
            Task { set: self, src: &src[..n], dst: &mut dst[..n] },
        );
        Ok(true)
    }
}

/// The number a map gives a key it does not hold.
pub const ABSENT: i32 = -1;

/// Maps 64-bit words to numbers.
pub struct WordMap {
    words: WordSet,
    /// The number of the word in each slot of `words`.
    values: AcVec<i32>,
}

impl WordMap {
    /// Maps each word to its position; the first of equal words counts.
    pub fn new(words: AcVec<i64>) -> KernelResult<Self> {
        let set = WordSet::new(copy_of(&words)?)?;
        let values = numbers(&words, set.slots(), |&word| set.slot(word))?;
        Ok(Self { words: set, values })
    }

    /// The number of each key, or [`ABSENT`].
    #[inline(always)]
    pub fn get(&self, keys: V<i64>) -> V<i32> {
        number_at(&self.values, self.words.find(keys))
    }
}

fn copy_of<T: Copy>(elements: &AcVec<T>) -> KernelResult<AcVec<T>> {
    let mut copy = AcVec::with_capacity_in(elements.len(), elements.allocator().clone())?;
    for &element in elements.iter() {
        copy.push(element)?;
    }
    Ok(copy)
}

/// The numbers of a map whose set has `slots` slots: at the slot of each
/// element its position, that of the first of equal ones.
fn numbers<T>(
    elements: &AcVec<T>,
    slots: usize,
    slot: impl Fn(&T) -> Option<usize>,
) -> KernelResult<AcVec<i32>> {
    let mut values = AcVec::with_capacity_in(slots, elements.allocator().clone())?;
    values.resize(slots, ABSENT)?;
    for (value, element) in elements.iter().enumerate() {
        if let Some(slot) = slot(element) {
            if values[slot] == ABSENT {
                values[slot] = value as i32;
            }
        }
    }
    Ok(values)
}

/// The number at the slot of each lane that a set found, and [`ABSENT`].
#[inline(always)]
fn number_at(values: &[i32], (found, slots): (Lanes, V<u32>)) -> V<i32> {
    found.cast::<i32>().select(
        gather(values, slots.cast(), Mask::splat(true)),
        splat(ABSENT),
    )
}

/// A set of values of `N` words.
///
/// A word of each value, its fold, is in a [`WordSet`], whose slot names the
/// one value with that fold: a vector of keys compares with the values its
/// folds name. Values that share a fold, which only a list made to collide
/// has, are a sorted list of their own. The keys compare with a few values
/// directly.
pub struct WideSet<const N: usize> {
    folds: WordSet,
    /// The words of a value with the fold of each slot, one value after the
    /// other.
    values: AcVec<u64>,
    /// The other values, sorted.
    others: AcVec<[u64; N]>,
}

#[inline(always)]
fn fold<const N: usize>(words: &[V<u64>; N]) -> V<i64> {
    let mut fold = splat(0);
    for word in words {
        fold = mix(fold) ^ word;
    }
    fold.cast()
}

/// Spreads the bits of `fold` by two products of 32 bits, as [`hash`] does.
#[inline(always)]
fn mix(fold: V<u64>) -> V<u64> {
    let (low, high) = (fold & splat(0xFFFF_FFFF), fold >> splat(32));
    let high = high * splat(0x85EB_CA77);
    (low * splat(0x9E37_79B1)) ^ (high << splat(32) | high >> splat(32))
}

impl<const N: usize> WideSet<N> {
    pub fn new(mut elements: AcVec<[u64; N]>) -> KernelResult<Self> {
        elements.sort_unstable();
        dedup(&mut elements, |a, b| a == b);
        let allocator = elements.allocator().clone();
        let mut folds = AcVec::with_capacity_in(elements.len(), allocator.clone())?;
        for element in elements.iter() {
            folds.push(Self::fold_of(element))?;
        }
        let folds = WordSet::new(folds)?;
        let mut values = AcVec::with_capacity_in(folds.slots() * N, allocator.clone())?;
        values.resize(folds.slots() * N, 0)?;
        let mut is_taken = AcVec::with_capacity_in(folds.slots(), allocator.clone())?;
        is_taken.resize(folds.slots(), false)?;
        let mut others = AcVec::new_in(allocator);
        for &element in elements.iter() {
            let Some(slot) = folds.slot(Self::fold_of(&element)) else {
                continue;
            };
            if is_taken[slot] {
                others.push(element)?;
            } else {
                is_taken[slot] = true;
                values[slot * N..][..N].copy_from_slice(&element);
            }
        }
        Ok(Self { folds, values, others })
    }

    fn fold_of(element: &[u64; N]) -> i64 {
        fold(&element.map(splat)).as_array()[0]
    }

    /// The number of slots, which number the elements.
    fn slots(&self) -> usize {
        self.folds.slots() + self.others.len()
    }

    /// The slot of `element`.
    fn slot(&self, element: &[u64; N]) -> Option<usize> {
        let (found, slots) = self.find(&element.map(splat));
        found.test(0).then(|| slots.as_array()[0] as usize)
    }

    /// The lanes of `keys` that are elements.
    #[inline(always)]
    pub fn contains(&self, keys: &[V<u64>; N]) -> Lanes {
        self.find(keys).0
    }

    /// The lanes of `keys` that are elements, and the slot of each, any value
    /// in the other lanes.
    #[inline(always)]
    fn find(&self, keys: &[V<u64>; N]) -> (Lanes, V<u32>) {
        if self.values.len() <= MAX_LISTED && self.others.is_empty() {
            let (mut found, mut slots) = (Mask::splat(false), splat(0));
            for (slot, value) in self.values.as_chunks::<N>().0.iter().enumerate() {
                let is_equal = equal(*keys, value.map(splat));
                slots = is_equal.cast::<i32>().select(splat(slot as u32), slots);
                found |= is_equal;
            }
            return (found, slots);
        }
        let (found, mut slots) = self.folds.find(fold(keys));
        let at = slots.cast::<usize>() * Simd::splat(N);
        let mut equal = found;
        for (index, key) in keys.iter().enumerate() {
            let words = gather(&self.values, at + Simd::splat(index), Mask::splat(true));
            equal &= words.simd_eq(*key);
        }
        if self.others.is_empty() {
            return (equal, slots);
        }
        let mut open = (found & !equal).to_bitmask();
        let mut bits = equal.to_bitmask();
        while open != 0 {
            let lane = open.trailing_zeros() as usize % LANES;
            open &= open - 1;
            let key: [u64; N] = from_fn(|index| keys[index].as_array()[lane]);
            if let Ok(index) = self.others.binary_search(&key) {
                bits |= 1 << lane;
                slots.as_mut_array()[lane] = (self.folds.slots() + index) as u32;
            }
        }
        (Mask::from_bitmask(bits), slots)
    }
}

/// Maps values of `N` words to numbers.
pub struct WideMap<const N: usize> {
    keys: WideSet<N>,
    /// The number of the value in each slot of `keys`.
    values: AcVec<i32>,
}

impl<const N: usize> WideMap<N> {
    /// Maps each value to its position; the first of equal values counts.
    pub fn new(elements: AcVec<[u64; N]>) -> KernelResult<Self> {
        let keys = WideSet::new(copy_of(&elements)?)?;
        let values = numbers(&elements, keys.slots(), |element| keys.slot(element))?;
        Ok(Self { keys, values })
    }

    /// The number of each key, or [`ABSENT`].
    #[inline(always)]
    pub fn get(&self, keys: &[V<u64>; N]) -> V<i32> {
        number_at(&self.values, self.keys.find(keys))
    }
}

/// The lanes whose finite values are equal within [`DOUBLE_TOLERANCE`].
#[inline(always)]
fn double_equals(a: V<f64>, b: V<f64>) -> Lanes {
    (a - b).abs().simd_le(splat(DOUBLE_TOLERANCE))
}

/// A set of doubles, which are equal within [`DOUBLE_TOLERANCE`]. Every value
/// that is not finite is NULL.
pub struct DoubleSet {
    /// The finite elements, in order.
    elements: AcVec<f64>,
    pub has_null: bool,
}

impl DoubleSet {
    pub fn new(mut elements: AcVec<f64>) -> Self {
        elements.sort_unstable_by(f64::total_cmp);
        let count = elements.len();
        let mut kept = 0;
        for index in 0..count {
            if elements[index].is_finite() {
                elements[kept] = elements[index];
                kept += 1;
            }
        }
        elements.truncate(kept);
        dedup(&mut elements, |a, b| a == b);
        Self { elements, has_null: kept < count }
    }

    /// The lanes of `keys` that equal a finite element, and the element, any
    /// value in the other lanes. No key that is not finite equals one.
    #[inline(always)]
    pub fn find(&self, keys: V<f64>) -> (Lanes, V<f64>) {
        if self.elements.len() <= MAX_LISTED {
            let mut found = Mask::splat(false);
            let mut value = keys;
            for &element in self.elements.iter() {
                let equal = double_equals(keys, splat(element));
                value = equal.select(splat(element), value);
                found |= equal;
            }
            return (found, value);
        }
        let (found, at) = search(&self.elements, keys);
        (found, element_at(&self.elements, at))
    }
}

/// The lanes of `keys` that equal one of `elements`, which are finite, ascend and
/// are not empty, and its position, any one in the other lanes.
#[inline(always)]
fn search(elements: &[f64], keys: V<f64>) -> (Lanes, Simd<usize, LANES>) {
    // the last element that is at most the key, or the first
    let mut at = Simd::splat(0);
    let mut size = elements.len();
    while size > 1 {
        let half = size / 2;
        let middle = at + Simd::splat(half);
        let is_past = element_at(elements, middle).simd_le(keys);
        at = is_past.cast::<isize>().select(middle, at);
        size -= half;
    }
    // an equal element is that one or the next
    let next = at + Simd::splat(1);
    let is_below = double_equals(keys, element_at(elements, at));
    let is_above = double_equals(keys, element_at(elements, next));
    (
        is_below | is_above,
        is_below.cast::<isize>().select(at, next),
    )
}

/// The elements at the positions `at`; past the end, NaN, which equals nothing.
#[inline(always)]
fn element_at(elements: &[f64], at: Simd<usize, LANES>) -> V<f64> {
    let is_element = at.simd_lt(Simd::splat(elements.len()));
    let values = gather(elements, at, is_element);
    is_element.cast::<i64>().select(values, splat(f64::NAN))
}

/// Maps doubles to numbers. Values are equal as those of a [`DoubleSet`] are, so a
/// key can equal several, of which the first counts.
pub struct DoubleMap {
    /// The finite values: in the order of their numbers, or, with `is_sorted`,
    /// ascending and so far apart that a key equals one alone.
    keys: AcVec<f64>,
    is_sorted: bool,
    /// The number of each of `keys`.
    values: AcVec<i32>,
    /// The number of NULL, or [`ABSENT`].
    null: i32,
}

impl DoubleMap {
    /// Maps each value to its position.
    pub fn new(elements: AcVec<f64>) -> KernelResult<Self> {
        let null = elements.iter().position(|element| !element.is_finite());
        let null = null.map_or(ABSENT, |at| at as i32);
        let sorted = DoubleSet::new(copy_of(&elements)?).elements;
        // the rounding of a difference is far below a tolerance
        let is_apart = |pair: &[f64]| pair[1] - pair[0] > 3.0 * DOUBLE_TOLERANCE;
        if sorted.len() > MAX_LISTED && sorted.windows(2).all(is_apart) {
            let values = numbers(&elements, sorted.len(), |&element| {
                let at = sorted.partition_point(|&key| key < element);
                element.is_finite().then_some(at)
            })?;
            return Ok(Self { keys: sorted, is_sorted: true, values, null });
        }
        let mut keys = AcVec::with_capacity_in(sorted.len(), elements.allocator().clone())?;
        let mut values = AcVec::with_capacity_in(sorted.len(), elements.allocator().clone())?;
        for (value, &element) in elements.iter().enumerate() {
            if element.is_finite() {
                keys.push(element)?;
                values.push(value as i32)?;
            }
        }
        Ok(Self { keys, is_sorted: false, values, null })
    }

    /// The number of each key, or [`ABSENT`].
    #[inline(always)]
    pub fn get(&self, keys: V<f64>) -> V<i32> {
        let mut number = keys
            .is_finite()
            .cast::<i32>()
            .select(splat(ABSENT), splat(self.null));
        if self.is_sorted {
            let (found, at) = search(&self.keys, keys);
            if !found.any() {
                return number;
            }
            let numbers = gather(&self.values, at, found.cast::<isize>());
            return found.cast::<i32>().select(numbers, number);
        }
        for (&key, &value) in self.keys.iter().zip(self.values.iter()).rev() {
            let equal = double_equals(keys, splat(key));
            number = equal.cast::<i32>().select(splat(value), number);
        }
        number
    }
}

/// The texts of `E` longer than the prefix a head holds, in a hash table of
/// open addressing at most half full.
struct LongTexts<E> {
    /// NULL marks an empty slot.
    slots: AcVec<View>,
    /// What the views point at.
    texts: Arena,
    encoding: PhantomData<fn() -> E>,
}

impl<E: Encoding> LongTexts<E> {
    /// Copies the long texts of `texts`.
    ///
    /// # Safety
    /// As for [`View::units`], for every one.
    unsafe fn new(texts: &[View], allocator: &QdbAllocator) -> KernelResult<Self> {
        let is_long = |text: &&View| text.len() > E::PREFIX_UNITS;
        let count = texts.iter().filter(is_long).count();
        let mut table = Self {
            slots: AcVec::new_in(allocator.clone()),
            texts: Arena::new(allocator.clone()),
            encoding: PhantomData,
        };
        if count == 0 {
            return Ok(table);
        }
        table
            .slots
            .resize_with((count * 2).next_power_of_two(), || View::NULL)?;
        for text in texts.iter().filter(is_long) {
            // SAFETY: forwarded to the caller.
            let slot = unsafe { table.probe(text) };
            if table.slots[slot].is_null() {
                // SAFETY: forwarded to the caller.
                table.slots[slot] = unsafe { text.copy_to(E::TYPE, &mut table.texts) }?;
            }
        }
        Ok(table)
    }

    /// The slot of the long text of `key`.
    ///
    /// # Safety
    /// As for [`View::units`].
    #[inline(always)]
    unsafe fn find(&self, key: &View) -> Option<usize> {
        if self.slots.is_empty() {
            return None;
        }
        // SAFETY: forwarded to the caller.
        let slot = unsafe { self.probe(key) };
        (!self.slots[slot].is_null()).then_some(slot)
    }

    /// The slot that holds the text of `key`, or the empty one it would take.
    /// The table is not empty.
    ///
    /// # Safety
    /// As for [`View::units`].
    #[inline(always)]
    unsafe fn probe(&self, key: &View) -> usize {
        // SAFETY: forwarded to the caller.
        let text = E::bytes(unsafe { key.units::<E>() });
        let last = self.slots.len() - 1;
        let mut slot = hash_var(text) as usize & last;
        loop {
            let element = &self.slots[slot];
            if element.is_null() {
                return slot;
            }
            if (element.head() ^ key.head()) & KEY_MASK == 0 {
                // SAFETY: the table owns the texts of its elements.
                let other = E::bytes(unsafe { element.units::<E>() });
                if equal_bytes(text, other) {
                    return slot;
                }
            }
            slot = (slot + 1) & last;
        }
    }
}

/// The part of the head of `text` that equal texts share, as a word.
fn key_of(text: &View) -> i64 {
    (text.head() & KEY_MASK) as i64
}

/// A set of texts of the encoding `E`, in which NULL is a text like any other.
///
/// The part of the heads two equal texts share is a word, so a [`WordSet`] of
/// them rejects most keys and decides those that fit in the prefix. The others
/// look the whole text up in a hash table.
pub struct TextSet<E> {
    heads: WordSet,
    long: LongTexts<E>,
    /// The texts of a set of at most [`MAX_FEW`], in the memory of `long`, which has no
    /// table then: they compare with a key in less time than its hash takes.
    few: AcVec<View>,
    /// The STRING of a set of [spellings](TextSet::of_spellings), in the memory of `long`.
    spelled: Option<View>,
}

/// The most texts that [`TextSet::few`] tells.
pub const MAX_FEW: usize = 4;

impl<E: Encoding> TextSet<E> {
    /// The set of `texts`, which it copies.
    ///
    /// # Safety
    /// As for [`View::units`], for every one.
    pub unsafe fn new(texts: &[View], allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut words = AcVec::with_capacity_in(texts.len(), allocator.clone())?;
        for text in texts {
            words.push(key_of(text))?;
        }
        let is_few = texts.len() <= MAX_FEW;
        // SAFETY: forwarded to the caller.
        let mut long = unsafe { LongTexts::new(if is_few { &[] } else { texts }, allocator) }?;
        let mut few = AcVec::new_in(allocator.clone());
        for text in texts.iter().filter(|_| is_few) {
            // SAFETY: forwarded to the caller.
            few.push(unsafe { text.copy_to(E::TYPE, &mut long.texts) }?)?;
        }
        Ok(Self {
            heads: WordSet::new(words)?,
            long,
            few,
            spelled: None,
        })
    }

    /// The set of every VARCHAR that `Utf8s.equalsUtf16` finds equal to the STRING `string`, of
    /// which `text` is one. The others are no UTF-8, if `text` is.
    ///
    /// # Safety
    /// As for [`View::units`], for both.
    pub unsafe fn of_spellings(
        text: View,
        string: View,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        // SAFETY: forwarded to the caller, here and below.
        let mut set = unsafe { Self::new(&[text], allocator) }?;
        set.spelled = Some(unsafe { string.copy_to(SqlType::STRING, &mut set.long.texts) }?);
        Ok(set)
    }

    /// Whether a key that is not ASCII may be an element that [`TextSet::few`] does not tell.
    pub fn has_spellings(&self) -> bool {
        self.spelled.is_some()
    }

    /// The texts of a small set, none of a larger one or of an empty one.
    pub fn few(&self) -> &[View] {
        &self.few
    }

    pub fn is_empty(&self) -> bool {
        self.heads.slots.is_empty()
    }

    /// Whether NULL is an element.
    pub fn has_null(&self) -> bool {
        self.heads.contains(splat(key_of(&View::NULL))).test(0)
    }

    /// Whether the text of `view` is an element of a set that has [`TextSet::few`].
    ///
    /// # Safety
    /// As for [`View::units`].
    #[inline(always)]
    pub unsafe fn is_one_of_few(&self, view: &View) -> bool {
        let key = key_of(view);
        for text in self.few.iter() {
            if key_of(text) == key
                && (text.len() <= E::PREFIX_UNITS
                    // SAFETY: the set owns its texts; the other one is forwarded to the
                    // caller.
                    || unsafe {
                        equal_bytes(E::bytes(text.units::<E>()), E::bytes(view.units::<E>()))
                    })
            {
                return true;
            }
        }
        match &self.spelled {
            Some(string) => {
                !view.is_null()
                    && !view.is_ascii()
                    // SAFETY: as above; the keys of such a set are VARCHARs.
                    && unsafe { equal_encodings(string.units::<Utf16>(), view.units::<Utf8>()) }
            }
            None => false,
        }
    }

    /// The lanes of `views` that are elements.
    ///
    /// # Safety
    /// As for [`View::units`], for every view.
    #[inline(always)]
    pub unsafe fn contains(&self, views: &Views) -> Mask<i8, LANES> {
        let heads = heads(views);
        let found = self.heads.contains(keys(heads).cast::<i64>());
        let mut open = found & longer_than(heads, E::PREFIX_UNITS);
        let mut found = found;
        if self.has_spellings() {
            let others = !(is_ascii(heads) | is_null(heads));
            (found, open) = (found | others, open | others);
        }
        Mask::from_bitmask(settle(
            found.to_bitmask(),
            open.to_bitmask(),
            #[inline(always)]
            |lane| {
                // SAFETY: forwarded to the caller.
                unsafe {
                    if self.few.is_empty() {
                        self.long.find(&views[lane]).is_some()
                    } else {
                        self.is_one_of_few(&views[lane])
                    }
                }
            },
        ))
    }
}

/// Maps texts of the encoding `E`, and NULL, to numbers.
pub struct TextMap<E> {
    /// The number of each short text by its head. The number of a long one is
    /// in `values`.
    heads: WordMap,
    long: LongTexts<E>,
    /// The number of the text in each slot of `long`.
    values: AcVec<i32>,
}

impl<E: Encoding> TextMap<E> {
    /// Maps each of `texts`, which it copies, to its position; the first of
    /// equal texts counts.
    ///
    /// # Safety
    /// As for [`View::units`], for every one.
    pub unsafe fn new(texts: &[View], allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut words = AcVec::with_capacity_in(texts.len(), allocator.clone())?;
        for text in texts {
            words.push(key_of(text))?;
        }
        // SAFETY: forwarded to the caller.
        let long = unsafe { LongTexts::<E>::new(texts, allocator) }?;
        let mut values = AcVec::with_capacity_in(long.slots.len(), allocator.clone())?;
        values.resize(long.slots.len(), ABSENT)?;
        for (value, text) in texts.iter().enumerate() {
            if text.len() > E::PREFIX_UNITS {
                // SAFETY: forwarded to the caller.
                if let Some(slot) = unsafe { long.find(text) } {
                    if values[slot] == ABSENT {
                        values[slot] = value as i32;
                    }
                }
            }
        }
        Ok(Self { heads: WordMap::new(words)?, long, values })
    }

    /// The number of the text of each view, or [`ABSENT`].
    ///
    /// # Safety
    /// As for [`View::units`], for every view.
    #[inline(always)]
    pub unsafe fn get(&self, views: &Views) -> V<i32> {
        let heads = heads(views);
        let mut values = self.heads.get(keys(heads).cast::<i64>());
        let is_long = longer_than(heads, E::PREFIX_UNITS);
        let mut open = (is_long & values.simd_ne(splat(ABSENT)).cast::<i64>()).to_bitmask();
        while open != 0 {
            let lane = open.trailing_zeros() as usize % LANES;
            open &= open - 1;
            // SAFETY: forwarded to the caller.
            let slot = unsafe { self.long.find(&views[lane]) };
            values.as_mut_array()[lane] = slot.map_or(ABSENT, |slot| self.values[slot]);
        }
        values
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::view::Utf8;

    fn list<T: Copy>(tas: &TestAllocatorState, elements: &[T]) -> AcVec<T> {
        let mut values = AcVec::new_in(tas.allocator());
        for &element in elements {
            values.push(element).unwrap();
        }
        values
    }

    /// Lists of every size, clustered, spread, with duplicates, the extremes,
    /// 0 and its neighbours.
    fn words() -> Vec<Vec<i64>> {
        let mut lists = vec![];
        for count in [0, 1, 2, MAX_LISTED, MAX_LISTED + 1, 100, 5_000] {
            for step in [1, 2, 1 << 20, 1 << 40] {
                let mut elements: Vec<i64> = (0..count as i64)
                    .map(|i| (i - count as i64 / 2).wrapping_mul(step))
                    .collect();
                elements.extend(elements.clone());
                if count > 2 {
                    elements.extend([i64::MIN, i64::MAX, -1, 0, 1]);
                }
                lists.push(elements);
            }
        }
        lists
    }

    fn probes(elements: &[i64], empty: i64) -> Vec<i64> {
        let mut probes = elements.to_vec();
        probes.extend(elements.iter().map(|element| element.wrapping_add(1)));
        probes.extend([i64::MIN, i64::MAX, 0, empty]);
        probes
    }

    #[test]
    fn word_sets_of_every_size_hold_their_elements_alone() {
        let tas = TestAllocatorState::new();
        for elements in words() {
            let set = WordSet::new(list(&tas, &elements)).unwrap();
            for chunk in probes(&elements, set.empty).chunks(LANES) {
                let keys = V::load_or_default(chunk);
                let found = set.contains(keys);
                let (also_found, slots) = set.find(keys);
                assert_eq!(found, also_found);
                for (lane, key) in chunk.iter().enumerate() {
                    let is_found = found.test(lane);
                    assert_eq!(is_found, elements.contains(key), "{key} in {elements:?}");
                    if is_found {
                        assert_eq!(*key, set.slots[slots.as_array()[lane] as usize]);
                    }
                }
            }
        }
    }

    #[test]
    fn a_word_maps_to_its_first_position() {
        let tas = TestAllocatorState::new();
        for elements in words() {
            let map = WordMap::new(list(&tas, &elements)).unwrap();
            for chunk in probes(&elements, map.words.empty).chunks(LANES) {
                let values = map.get(V::load_or_default(chunk));
                for (lane, key) in chunk.iter().enumerate() {
                    let expected = elements.iter().position(|element| element == key);
                    assert_eq!(
                        values.as_array()[lane],
                        expected.map_or(-1, |position| position as i32)
                    );
                }
            }
        }
    }

    #[test]
    fn wide_sets_compare_every_word() {
        let tas = TestAllocatorState::new();
        // values that differ in one word, and values whose folds collide
        let next = |a: u64| mix(splat(a)).as_array()[0];
        let mut elements = vec![[0, 0], [0, 1], [1, 0], [u64::MAX; 2]];
        elements.extend((0..200).map(|i| [i * 3, i << 40]));
        elements.extend((0..50u64).map(|i| [i + 1_000, next(i + 1_000) ^ 42]));
        let folds: Vec<i64> = elements.iter().map(WideSet::<2>::fold_of).collect();
        assert_eq!(50, folds.iter().filter(|&&fold| fold == 42).count());
        let set = WideSet::new(list(&tas, &elements)).unwrap();
        assert_eq!(49, set.others.len());
        let mut probes = elements.clone();
        probes.extend(elements.iter().map(|&[a, b]| [a, b ^ 1]));
        probes.extend(elements.iter().map(|&[a, b]| [a ^ 1 << 63, b]));
        // of a fold in the set, and of none of its values
        probes.extend((0..50u64).map(|i| [i + 5_000, next(i + 5_000) ^ 42]));
        for chunk in probes.as_chunks::<LANES>().0 {
            let keys = from_fn(|word| V::from_array(from_fn(|lane| chunk[lane][word])));
            let found = set.contains(&keys);
            for (lane, key) in chunk.iter().enumerate() {
                assert_eq!(found.test(lane), elements.contains(key), "{key:?}");
            }
        }
    }

    #[test]
    fn double_sets_take_values_within_the_tolerance_for_equal() {
        let tas = TestAllocatorState::new();
        for count in [0, 1, MAX_LISTED, MAX_LISTED + 1, 1_000] {
            let mut elements: Vec<f64> = (0..count).map(|i| (i as f64 - 7.0) * 0.5).collect();
            elements.reverse();
            if count > 1 {
                elements.extend([f64::INFINITY, 1e300, -1e300, -0.0]);
            }
            let set = DoubleSet::new(list(&tas, &elements));
            assert_eq!(count > 1, set.has_null);
            let mut probes = elements.clone();
            for &element in &elements {
                for distance in [0.5e-10, 2e-10] {
                    probes.extend([element + distance, element - distance]);
                }
            }
            probes.extend([
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY,
                0.25,
                -1e301,
                1e301,
            ]);
            probes.resize(probes.len().next_multiple_of(LANES), 0.25);
            for chunk in probes.chunks(LANES) {
                let (found, values) = set.find(V::from_slice(chunk));
                for (lane, &key) in chunk.iter().enumerate() {
                    let equal = |element: &&f64| (**element - key).abs() <= 0.000_000_000_1;
                    let expected = elements.iter().find(equal);
                    assert_eq!(found.test(lane), expected.is_some(), "{key}");
                    if let Some(&element) = expected {
                        assert_eq!(element, values.as_array()[lane]);
                    }
                }
            }
        }
    }

    #[test]
    fn doubles_map_to_the_first_value_within_the_tolerance() {
        let tas = TestAllocatorState::new();
        let apart = |count: i32| (0..count).map(move |i| f64::from(i * 7 % count) * 0.5 - 7.0);
        // values a key equals several of, in and out of order
        let close = |count: i32| (0..count).map(move |i| f64::from(i * 7 % count) * 0.6e-10);
        for count in [0, 1, MAX_LISTED as i32, MAX_LISTED as i32 + 1, 1_000] {
            for mut elements in [Vec::from_iter(apart(count)), Vec::from_iter(close(count))] {
                if count > 1 {
                    elements.insert(1, f64::NEG_INFINITY);
                    elements.extend([f64::NAN, 1e300, -0.0, 0.0, 1e300]);
                }
                let map = DoubleMap::new(list(&tas, &elements)).unwrap();
                let mut probes = elements.clone();
                for &element in &elements {
                    for distance in [0.5e-10, 1.5e-10, 1e-9] {
                        probes.extend([element + distance, element - distance]);
                    }
                }
                probes.extend([f64::NAN, f64::INFINITY, 0.25, -1e301]);
                probes.resize(probes.len().next_multiple_of(LANES), 0.25);
                for chunk in probes.chunks(LANES) {
                    let numbers = map.get(V::from_slice(chunk));
                    for (&key, &number) in chunk.iter().zip(numbers.as_array()) {
                        let equal = |&element: &f64| match (element.is_finite(), key.is_finite()) {
                            (true, true) => (element - key).abs() <= 0.000_000_000_1,
                            (is_finite, is_key_finite) => is_finite == is_key_finite,
                        };
                        let expected = elements.iter().position(equal);
                        assert_eq!(expected.map_or(ABSENT, |at| at as i32), number, "{key}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_text_maps_to_its_first_position() {
        let tas = TestAllocatorState::new();
        let mut texts: Vec<String> = ["", "a", "abcd", "abcde", "abcdf", "abce"]
            .map(str::to_owned)
            .to_vec();
        texts.extend((0..100).map(|i| format!("a long text {i}")));
        texts.extend(texts.clone());
        let view = |text: &str| View::text::<Utf8>(text.as_bytes(), true).unwrap();
        let mut views: Vec<View> = texts.iter().map(|text| view(text)).collect();
        // SAFETY: `texts` holds the texts.
        let without_null = unsafe { TextMap::<Utf8>::new(&views, &tas.allocator()) }.unwrap();
        views.push(View::NULL);
        // SAFETY: `texts` holds the texts.
        let map = unsafe { TextMap::<Utf8>::new(&views, &tas.allocator()) }.unwrap();
        // SAFETY: `texts` holds the texts.
        let set = unsafe { TextSet::<Utf8>::new(&views, &tas.allocator()) }.unwrap();
        let probes = [
            "a",
            "",
            "abcde",
            "abcdef",
            "abcdg",
            "a long text 57",
            "a long text 100",
            "abce",
        ];
        let views: Views = probes.map(view);
        // SAFETY: the texts are static.
        let (values, found) = unsafe { (map.get(&views), set.contains(&views)) };
        for (lane, &probe) in probes.iter().enumerate() {
            let expected = texts.iter().position(|text| text == probe);
            assert_eq!(expected.is_some(), found.test(lane), "{probe}");
            assert_eq!(
                expected.map_or(-1, |position| position as i32),
                values.as_array()[lane],
                "{probe}"
            );
        }
        let nulls = [View::NULL; LANES];
        // SAFETY: NULL has no text.
        let (value, absent, found) = unsafe {
            (
                map.get(&nulls),
                without_null.get(&nulls),
                set.contains(&nulls),
            )
        };
        assert_eq!(texts.len() as i32, value.as_array()[0]);
        assert_eq!(ABSENT, absent.as_array()[0]);
        assert!(found.all());
    }

    #[test]
    fn wave4a_int_long_short_byte_sets_cover_mask_bitmap_table_and_extremes() {
        use std::collections::HashSet;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // 1. IntSet: Mask64, Bitmap, and compact 32-bit Table (including overflow-spanning extremes)
        let int_cases: Vec<Vec<i32>> = vec![
            // Mask64 near 0 (20 elements)
            (-10..=25).step_by(2).chain([0, 1, 2]).collect(),
            // Mask64 at i32::MIN boundary
            (0..20).map(|i| i32::MIN + i * 3).collect(),
            // Mask64 at i32::MAX boundary
            (0..20).map(|i| i32::MAX - i * 3).collect(),
            // Bitmap (span ~20_000 crossing 0)
            (-10_000..=10_000).step_by(37).collect(),
            // Compact 32-bit Table (full i32::MIN..=i32::MAX span + power-of-2 strided + 0)
            [i32::MIN, i32::MIN + 1, -1, 0, 1, i32::MAX - 1, i32::MAX]
                .into_iter()
                .chain((1..=60).map(|k| k << 16))
                .collect(),
        ];
        let mut int_probes: Vec<i32> = vec![
            i32::MIN,
            i32::MIN + 1,
            i32::MIN + 63,
            i32::MIN + 64,
            -10_001,
            -10_000,
            -11,
            -10,
            -1,
            0,
            1,
            25,
            26,
            10_000,
            10_001,
            1 << 16,
            (1 << 16) + 1,
            60 << 16,
            i32::MAX - 64,
            i32::MAX - 1,
            i32::MAX,
        ];
        for case in &int_cases {
            let mut vec = AcVec::new_in(alloc.clone());
            for &v in case {
                vec.push(v).unwrap();
            }
            let set = IntSet::new(vec).unwrap();
            let oracle: HashSet<i32> = case.iter().copied().collect();
            let mut probes = int_probes.clone();
            probes.extend(case.iter().take(32).copied());
            probes.resize(probes.len().next_multiple_of(16), 0);
            for chunk in probes.chunks(8) {
                let m = set.contains(Simd::<i32, 8>::from_slice(chunk));
                for (lane, &k) in chunk.iter().enumerate() {
                    assert_eq!(m.test(lane), oracle.contains(&k), "IntSet8 key={k}");
                }
            }
            for chunk in probes.chunks(16) {
                let m = set.contains(Simd::<i32, 16>::from_slice(chunk));
                for (lane, &k) in chunk.iter().enumerate() {
                    assert_eq!(m.test(lane), oracle.contains(&k), "IntSet16 key={k}");
                }
            }
        }
        int_probes.clear();

        // 2. LongSet: Mask64, Bitmap, and Table (spanning i64::MIN..=i64::MAX)
        let long_cases: Vec<Vec<i64>> = vec![
            (0..22).map(|i| i64::MIN + i * 2).collect(),
            (0..22).map(|i| i64::MAX - i * 2).collect(),
            (-5_000..=5_000).step_by(29).collect(),
            [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX]
                .into_iter()
                .chain((1..=40).map(|k| k * 1_000_000_007))
                .collect(),
        ];
        for case in &long_cases {
            let mut vec = AcVec::new_in(alloc.clone());
            for &v in case {
                vec.push(v).unwrap();
            }
            let set = LongSet::new(vec).unwrap();
            let oracle: HashSet<i64> = case.iter().copied().collect();
            let mut probes: Vec<i64> = vec![
                i64::MIN,
                i64::MIN + 1,
                i64::MIN + 64,
                -5_001,
                -5_000,
                -1,
                0,
                1,
                5_000,
                5_001,
                i64::MAX - 64,
                i64::MAX - 1,
                i64::MAX,
            ];
            probes.extend(case.iter().take(32).copied());
            probes.resize(probes.len().next_multiple_of(LANES), 0);
            for chunk in probes.chunks(LANES) {
                let m = set.contains(V::from_slice(chunk));
                for (lane, &k) in chunk.iter().enumerate() {
                    assert_eq!(m.test(lane), oracle.contains(&k), "LongSet key={k}");
                }
            }
        }

        // 3. ShortSet (i16 & u16, Mask64 and full-domain 65_536-value Bitmap at 16 and 32 lanes)
        for is_full_domain in [false, true] {
            let elems: Vec<i16> = if is_full_domain {
                [
                    i16::MIN,
                    i16::MIN + 1,
                    -1,
                    0,
                    1,
                    1000,
                    i16::MAX - 1,
                    i16::MAX,
                ]
                .into_iter()
                .chain((-20_000..=20_000).step_by(331))
                .collect()
            } else {
                (-20..=25).step_by(2).collect()
            };
            let mut vec = AcVec::new_in(alloc.clone());
            for &v in &elems {
                vec.push(v).unwrap();
            }
            let set = ShortSet::from_i16(vec).unwrap();
            let oracle: HashSet<i16> = elems.iter().copied().collect();
            let all_i16: Vec<i16> = (i16::MIN..=i16::MAX).collect();
            for chunk in all_i16.chunks(32) {
                let v = Simd::<i16, 32>::from_slice(chunk).cast::<u16>();
                let m = set.contains_u16(v);
                for (lane, &k) in chunk.iter().enumerate() {
                    assert_eq!(m.test(lane), oracle.contains(&k), "ShortSet32 key={k}");
                }
            }
        }

        // 4. ByteSet (exhaustive all 256 i8 values at 32 and 64 lanes)
        let byte_elems: Vec<i8> = (-128..=127i16).step_by(5).map(|v| v as i8).collect();
        let byte_set = ByteSet::from_bytes(byte_elems.iter().map(|&b| b as u8));
        let byte_oracle: HashSet<i8> = byte_elems.iter().copied().collect();
        let all_u8: Vec<u8> = (0u8..=255).collect();
        for chunk in all_u8.chunks(64) {
            let res = byte_set.contains_u8(Simd::<u8, 64>::from_slice(chunk));
            for (lane, &b) in chunk.iter().enumerate() {
                assert_eq!(
                    res[lane] != 0,
                    byte_oracle.contains(&(b as i8)),
                    "ByteSet64 key={b}"
                );
            }
        }
    }

    #[test]
    fn reg_bitset_probes_and_double_map_match_oracle_across_tiers() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::errors::Failures;
        use crate::kernel::expr::services::Services;
        use crate::kernel::expr::vector::OwnedVector;
        use crate::kernel::simd::{Isa as SimdIsa, Tier};
        use std::collections::HashSet;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // DoubleMap::get with sorted keys (hits, misses below min, misses above max, NaN)
        let mut d_elems = AcVec::new_in(alloc.clone());
        for i in 0..32 {
            d_elems.push((i as f64) * 2.5 - 20.0).unwrap();
        }
        let dmap = DoubleMap::new(d_elems).unwrap();
        assert!(dmap.is_sorted);
        let probe_vals: [f64; LANES] = [
            -1000.0,
            -20.0,
            -17.5,
            0.0,
            57.5,
            1000.0,
            f64::NAN,
            f64::INFINITY,
        ];
        let got = dmap.get(V::from_array(probe_vals)).to_array();
        assert_eq!(got, [ABSENT, 0, 1, 8, 31, ABSENT, ABSENT, ABSENT]);
        // All-miss batch past max (tests `!found.any()` and out-of-range `at == len`)
        let all_high = dmap.get(V::splat(1e9)).to_array();
        assert_eq!(all_high, [ABSENT; LANES]);

        // ByteSet, ShortSet, IntSet, LongSet reg_bitset_64 probes across every tier
        let byte_elems: Vec<u8> = (0u8..=255).filter(|&b| b % 7 == 0 || b == 255).collect();
        let byte_set = ByteSet::from_bytes(byte_elems.iter().copied());
        let byte_oracle: HashSet<u8> = byte_elems.iter().copied().collect();

        let short_elems: Vec<i16> = (-120i16..=320).step_by(9).collect();
        let mut sv = AcVec::new_in(alloc.clone());
        for &e in &short_elems {
            sv.push(e).unwrap();
        }
        let short_set = ShortSet::from_i16(sv).unwrap();
        let short_oracle: HashSet<i16> = short_elems.iter().copied().collect();

        let int_elems: Vec<i32> = (10_000..=10_500).step_by(11).collect();
        let mut iv = AcVec::new_in(alloc.clone());
        for &e in &int_elems {
            iv.push(e).unwrap();
        }
        let int_set = IntSet::new(iv).unwrap();
        let int_oracle: HashSet<i32> = int_elems.iter().copied().collect();

        let long_elems: Vec<i64> = (-500i64..=400).step_by(13).collect();
        let mut lv = AcVec::new_in(alloc.clone());
        for &e in &long_elems {
            lv.push(e).unwrap();
        }
        let long_set = LongSet::new(lv).unwrap();
        let long_oracle: HashSet<i64> = long_elems.iter().copied().collect();

        let mut failures = Failures::new(alloc.clone());
        for &isa in SimdIsa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            for rows in [1usize, 63, 64, 65, 135] {
                let cx = Cx {
                    tier,
                    rows,
                    sel: Sel::All(rows),
                    failures: &mut failures,
                    ty: SqlType::BOOLEAN,
                    imms: &[],
                    services: Services::NONE,
                    texts: None,
                };
                // ByteSet
                let mut kvec = OwnedVector::new(1, alloc.clone());
                let mut ovec = OwnedVector::new(1, alloc.clone());
                {
                    let dst = kvec.with_room(rows).unwrap().dense::<u8>(rows).unwrap();
                    for (i, slot) in dst.iter_mut().enumerate() {
                        *slot = (i.wrapping_mul(37)) as u8;
                    }
                }
                let handled = byte_set
                    .try_probe_reg_bitset(&cx, kvec.vector_mut(), ovec.with_room(rows).unwrap())
                    .unwrap();
                assert_eq!(handled, rows >= 64 && tier.reg_bitset_max_bits() >= 256);
                if handled {
                    let ks = kvec.vector_mut().values::<u8>().unwrap();
                    let os = ovec.vector_mut().values::<u8>().unwrap();
                    for i in 0..rows {
                        assert_eq!(os[i] != 0, byte_oracle.contains(&ks[i]));
                    }
                }

                // ShortSet (with in-range and out-of-range keys, including i16::MIN/MAX)
                let mut sk = OwnedVector::new(2, alloc.clone());
                let mut so = OwnedVector::new(1, alloc.clone());
                {
                    let dst = sk.with_room(rows).unwrap().dense::<i16>(rows).unwrap();
                    for (i, slot) in dst.iter_mut().enumerate() {
                        *slot = match i % 5 {
                            0 => i16::MIN,
                            1 => i16::MAX,
                            2 => -120 + (i as i16 * 3) % 460,
                            3 => 10_000,
                            _ => -121,
                        };
                    }
                }
                let handled = short_set
                    .try_probe_reg_bitset(&cx, sk.vector_mut(), so.with_room(rows).unwrap())
                    .unwrap();
                if rows < 64 {
                    assert!(!handled, "ShortSet reg_bitset must skip small batches");
                }
                if handled {
                    let ks = sk.vector_mut().values::<i16>().unwrap();
                    let os = so.vector_mut().values::<u8>().unwrap();
                    for i in 0..rows {
                        assert_eq!(os[i] != 0, short_oracle.contains(&ks[i]));
                    }
                }

                // IntSet
                let mut ik = OwnedVector::new(4, alloc.clone());
                let mut io = OwnedVector::new(1, alloc.clone());
                {
                    let dst = ik.with_room(rows).unwrap().dense::<i32>(rows).unwrap();
                    for (i, slot) in dst.iter_mut().enumerate() {
                        *slot = match i % 5 {
                            0 => i32::MIN,
                            1 => i32::MAX,
                            2 => 10_000 + (i as i32 * 7) % 520,
                            3 => 9_999,
                            _ => 10_501,
                        };
                    }
                }
                let handled = int_set
                    .try_probe_reg_bitset(&cx, ik.vector_mut(), io.with_room(rows).unwrap())
                    .unwrap();
                if rows < 64 {
                    assert!(!handled, "IntSet reg_bitset must skip small batches");
                }
                if handled {
                    let ks = ik.vector_mut().values::<i32>().unwrap();
                    let os = io.vector_mut().values::<u8>().unwrap();
                    for i in 0..rows {
                        assert_eq!(os[i] != 0, int_oracle.contains(&ks[i]));
                    }
                }

                // LongSet
                let mut lk = OwnedVector::new(8, alloc.clone());
                let mut lo = OwnedVector::new(1, alloc.clone());
                {
                    let dst = lk.with_room(rows).unwrap().dense::<i64>(rows).unwrap();
                    for (i, slot) in dst.iter_mut().enumerate() {
                        *slot = match i % 5 {
                            0 => i64::MIN,
                            1 => i64::MAX,
                            2 => -500 + (i as i64 * 13) % 920,
                            3 => -501,
                            _ => 401,
                        };
                    }
                }
                let handled = long_set
                    .try_probe_reg_bitset(&cx, lk.vector_mut(), lo.with_room(rows).unwrap())
                    .unwrap();
                if rows < 64 {
                    assert!(!handled, "LongSet reg_bitset must skip small batches");
                }
                if handled {
                    let ks = lk.vector_mut().values::<i64>().unwrap();
                    let os = lo.vector_mut().values::<u8>().unwrap();
                    for i in 0..rows {
                        assert_eq!(os[i] != 0, long_oracle.contains(&ks[i]));
                    }
                }
            }
        }
        drop((dmap, short_set, int_set, long_set, failures, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
