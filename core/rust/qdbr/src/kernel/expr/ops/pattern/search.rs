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

//! The search for a literal in a text, over units of either encoding, exact or
//! without regard to the case of ASCII letters.
//!
//! The search compares two units of the literal, chosen to be rare, with many
//! places of the text at once, and compares the whole literal only
//! where both match. A text on which that goes wrong too often, such as a long
//! run of one letter, continues with the algorithm of Knuth, Morris and Pratt,
//! so no text and literal cost more than a small multiple of their lengths.
//!
//! Folding the case is a bit: a letter's lower case is the letter with bit
//! 0x20 set, so a byte `t` of the text matches a byte `n` of the literal, in
//! lower case, when `t | f == n`, where `f` is 0x20 for a letter `n` and 0 for
//! any other byte. An exact search is one whose folds are all 0.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::view::{Encoding, Utf16, Utf8};
use crate::kernel::simd::{dispatch, has_any, Simd as Isa, SimdTask, Tier};
use std::simd::cmp::SimdPartialEq;
use std::simd::Simd;

/// The longest literal whose comparison costs a constant.
pub(crate) const SHORT: usize = 32;

/// What folding sets in a byte of the text that should be `byte`, a byte in
/// lower case.
#[inline(always)]
pub fn fold_of(byte: u8) -> u8 {
    if byte.is_ascii_lowercase() {
        0x20
    } else {
        0
    }
}

/// The two units of a literal that a search looks for first, each with what folding sets
/// in it.
#[derive(Copy, Clone)]
pub struct Probes<U> {
    units: [U; 2],
    folds: [U; 2],
}

/// An encoding whose texts the search reads.
pub trait SearchEncoding: Encoding + Sized {
    /// The places that [`SearchEncoding::has_place`] tests, four times those of the widest
    /// step.
    const PLACES: usize;

    /// Whether any of [`SearchEncoding::PLACES`] places has both units of `probes`: the first
    /// from `texts[0]` on, and the second from `texts[1]` on, or the first alone without
    /// `IS_PAIR`.
    ///
    /// # Safety
    /// As many units can be read from either address on.
    unsafe fn has_place<const HAS_FOLD: bool, const IS_PAIR: bool>(
        texts: [*const Self::Unit; 2],
        probes: Probes<Self::Unit>,
    ) -> bool;

    /// Whether each of `N` units equals `unit` after folding with `fold`, as
    /// bits. `units` holds `N` units.
    fn equal<const N: usize, const HAS_FOLD: bool>(
        units: &[Self::Unit; N],
        unit: Self::Unit,
        fold: Self::Unit,
    ) -> u64;

    /// Bitmask of positions in `0..N` where both `a[i]` matches `(unit_a, fold_a)`
    /// and `b[i]` matches `(unit_b, fold_b)`, computing the SIMD AND before testing
    /// `.any()` so non-matching blocks avoid bitmask extraction.
    fn equal_pair<const N: usize, const HAS_FOLD: bool>(
        a: &[Self::Unit; N],
        unit_a: Self::Unit,
        fold_a: Self::Unit,
        b: &[Self::Unit; N],
        unit_b: Self::Unit,
        fold_b: Self::Unit,
    ) -> u64;

    /// Dispatches `Needle::find` across the encoding's natural SIMD block widths.
    fn find_simd<S: Isa>(
        simd: S,
        needle: &Needle<Self>,
        text: &[Self::Unit],
        from: usize,
        last: usize,
        room: usize,
    ) -> Option<usize>;

    /// Dispatches contiguous batch-buffer search using the encoding's single wide SIMD width.
    fn find_buffer_simd<const HAS_FOLD: bool, S: Isa>(
        simd: S,
        needle: &Needle<Self>,
        text: &[Self::Unit],
        from: usize,
        last: usize,
        room: usize,
    ) -> Option<usize>;

    /// Downcasts a needle to `Needle<Utf8>` when `Self` is `Utf8`.
    #[inline(always)]
    fn as_utf8(_needle: &Needle<Self>) -> Option<&Needle<Utf8>> {
        None
    }

    /// Downcasts a needle to `Needle<Utf16>` when `Self` is `Utf16`.
    #[inline(always)]
    fn as_utf16(_needle: &Needle<Self>) -> Option<&Needle<Utf16>> {
        None
    }

    /// The unit that folds nothing.
    const NO_FOLD: Self::Unit;

    /// What folding sets in a unit that should be `unit`, a unit in lower
    /// case.
    fn fold(unit: Self::Unit) -> Self::Unit;

    /// Whether `units` start or end with half a character that a neighbour
    /// could complete.
    fn has_half(units: &[Self::Unit]) -> bool;

    /// Whether the place `at` of a text lies between two halves of a character
    /// that match only together.
    fn splits_char(text: &[Self::Unit], at: usize) -> bool;

    /// How rare a unit is in the texts databases hold: 0 is the rarest.
    fn frequency(unit: Self::Unit) -> u8;

    /// Whether `unit`, folded with `fold`, equals `other`.
    fn is_equal(unit: Self::Unit, fold: Self::Unit, other: Self::Unit) -> bool;
}

impl SearchEncoding for Utf8 {
    const PLACES: usize = 128;
    const NO_FOLD: u8 = 0;

    #[inline(always)]
    unsafe fn has_place<const HAS_FOLD: bool, const IS_PAIR: bool>(
        texts: [*const u8; 2],
        Probes { units, folds }: Probes<u8>,
    ) -> bool {
        type Block = Simd<u8, 64>;
        const { assert!(Self::PLACES == 2 * Block::LEN) };
        let [first, second] = [0, Block::LEN].map(
            #[inline(always)]
            |from| {
                let [a, b] = [0, 1].map(
                    #[inline(always)]
                    |probe| {
                        // SAFETY: forwarded to the caller.
                        let block =
                            unsafe { texts[probe].add(from).cast::<Block>().read_unaligned() };
                        let block = if HAS_FOLD {
                            block | Block::splat(folds[probe])
                        } else {
                            block
                        };
                        block.simd_eq(Block::splat(units[probe]))
                    },
                );
                if IS_PAIR {
                    a & b
                } else {
                    a
                }
            },
        );
        has_any(first | second)
    }

    #[inline(always)]
    fn as_utf8(needle: &Needle<Self>) -> Option<&Needle<Utf8>> {
        Some(needle)
    }

    #[inline(always)]
    fn find_simd<S: Isa>(
        simd: S,
        needle: &Needle<Self>,
        text: &[u8],
        from: usize,
        last: usize,
        room: usize,
    ) -> Option<usize> {
        if needle.has_fold {
            if room >= 32 {
                needle.scan::<32, true, _>(simd, text, from, last)
            } else if room >= 16 {
                needle.scan::<16, true, _>(simd, text, from, last)
            } else if room >= 8 {
                needle.scan::<8, true, _>(simd, text, from, last)
            } else {
                needle.find_scalar(simd, text, from, last)
            }
        } else if room >= 32 {
            needle.scan::<32, false, _>(simd, text, from, last)
        } else if room >= 16 {
            needle.scan::<16, false, _>(simd, text, from, last)
        } else if room >= 8 {
            needle.scan::<8, false, _>(simd, text, from, last)
        } else {
            needle.find_scalar(simd, text, from, last)
        }
    }

    #[inline(always)]
    fn find_buffer_simd<const HAS_FOLD: bool, S: Isa>(
        simd: S,
        needle: &Needle<Self>,
        text: &[u8],
        from: usize,
        last: usize,
        room: usize,
    ) -> Option<usize> {
        if room >= 32 {
            needle.scan::<32, HAS_FOLD, _>(simd, text, from, last)
        } else {
            needle.find_scalar(simd, text, from, last)
        }
    }

    #[inline(always)]
    fn equal<const N: usize, const HAS_FOLD: bool>(units: &[u8; N], unit: u8, fold: u8) -> u64 {
        let v = Simd::from_array(*units);
        let equal = if HAS_FOLD {
            (v | Simd::splat(fold)).simd_eq(Simd::splat(unit))
        } else {
            v.simd_eq(Simd::splat(unit))
        };
        // most blocks hold no place, and that is cheaper to tell than the
        // places are to number
        if equal.any() {
            equal.to_bitmask()
        } else {
            0
        }
    }

    #[inline(always)]
    fn equal_pair<const N: usize, const HAS_FOLD: bool>(
        a: &[u8; N],
        unit_a: u8,
        fold_a: u8,
        b: &[u8; N],
        unit_b: u8,
        fold_b: u8,
    ) -> u64 {
        let va = Simd::from_array(*a);
        let vb = Simd::from_array(*b);
        let eq = if HAS_FOLD {
            (va | Simd::splat(fold_a)).simd_eq(Simd::splat(unit_a))
                & (vb | Simd::splat(fold_b)).simd_eq(Simd::splat(unit_b))
        } else {
            va.simd_eq(Simd::splat(unit_a)) & vb.simd_eq(Simd::splat(unit_b))
        };
        if eq.any() {
            eq.to_bitmask()
        } else {
            0
        }
    }

    #[inline(always)]
    fn fold(unit: u8) -> u8 {
        fold_of(unit)
    }

    fn has_half(_units: &[u8]) -> bool {
        // a pattern has whole characters
        false
    }

    #[inline(always)]
    fn splits_char(_text: &[u8], _at: usize) -> bool {
        // the bytes of a character match no others
        false
    }

    #[inline(always)]
    fn frequency(unit: u8) -> u8 {
        frequency(unit)
    }

    #[inline(always)]
    fn is_equal(unit: u8, fold: u8, other: u8) -> bool {
        unit | fold == other
    }
}

impl SearchEncoding for Utf16 {
    const PLACES: usize = 64;
    const NO_FOLD: [u8; 2] = [0; 2];

    #[inline(always)]
    unsafe fn has_place<const HAS_FOLD: bool, const IS_PAIR: bool>(
        texts: [*const [u8; 2]; 2],
        Probes { units, folds }: Probes<[u8; 2]>,
    ) -> bool {
        type Block = Simd<u16, 32>;
        const { assert!(Self::PLACES == 2 * Block::LEN) };
        let [first, second] = [0, Block::LEN].map(
            #[inline(always)]
            |from| {
                let [a, b] = [0, 1].map(
                    #[inline(always)]
                    |probe| {
                        // SAFETY: forwarded to the caller.
                        let block =
                            unsafe { texts[probe].add(from).cast::<Block>().read_unaligned() };
                        let block = if HAS_FOLD {
                            block | Block::splat(u16::from_le_bytes(folds[probe]))
                        } else {
                            block
                        };
                        block.simd_eq(Block::splat(u16::from_le_bytes(units[probe])))
                    },
                );
                if IS_PAIR {
                    a & b
                } else {
                    a
                }
            },
        );
        has_any(first | second)
    }

    #[inline(always)]
    fn as_utf16(needle: &Needle<Self>) -> Option<&Needle<Utf16>> {
        Some(needle)
    }

    #[inline(always)]
    fn find_simd<S: Isa>(
        simd: S,
        needle: &Needle<Self>,
        text: &[[u8; 2]],
        from: usize,
        last: usize,
        room: usize,
    ) -> Option<usize> {
        if needle.has_fold {
            if room >= 16 {
                needle.scan::<16, true, _>(simd, text, from, last)
            } else if room >= 8 {
                needle.scan::<8, true, _>(simd, text, from, last)
            } else {
                needle.find_scalar(simd, text, from, last)
            }
        } else if room >= 16 {
            needle.scan::<16, false, _>(simd, text, from, last)
        } else if room >= 8 {
            needle.scan::<8, false, _>(simd, text, from, last)
        } else {
            needle.find_scalar(simd, text, from, last)
        }
    }

    #[inline(always)]
    fn find_buffer_simd<const HAS_FOLD: bool, S: Isa>(
        simd: S,
        needle: &Needle<Self>,
        text: &[[u8; 2]],
        from: usize,
        last: usize,
        room: usize,
    ) -> Option<usize> {
        if room >= 16 {
            needle.scan::<16, HAS_FOLD, _>(simd, text, from, last)
        } else {
            needle.find_scalar(simd, text, from, last)
        }
    }

    #[inline(always)]
    fn equal<const N: usize, const HAS_FOLD: bool>(
        units: &[[u8; 2]; N],
        unit: [u8; 2],
        fold: [u8; 2],
    ) -> u64 {
        let mut lanes = [0u16; N];
        for (lane, unit) in lanes.iter_mut().zip(units) {
            *lane = u16::from_le_bytes(*unit);
        }
        let v = Simd::from_array(lanes);
        let equal = if HAS_FOLD {
            (v | Simd::splat(u16::from_le_bytes(fold)))
                .simd_eq(Simd::splat(u16::from_le_bytes(unit)))
        } else {
            v.simd_eq(Simd::splat(u16::from_le_bytes(unit)))
        };
        if equal.any() {
            equal.to_bitmask()
        } else {
            0
        }
    }

    #[inline(always)]
    fn equal_pair<const N: usize, const HAS_FOLD: bool>(
        a: &[[u8; 2]; N],
        unit_a: [u8; 2],
        fold_a: [u8; 2],
        b: &[[u8; 2]; N],
        unit_b: [u8; 2],
        fold_b: [u8; 2],
    ) -> u64 {
        let mut la = [0u16; N];
        let mut lb = [0u16; N];
        for (lane, unit) in la.iter_mut().zip(a) {
            *lane = u16::from_le_bytes(*unit);
        }
        for (lane, unit) in lb.iter_mut().zip(b) {
            *lane = u16::from_le_bytes(*unit);
        }
        let va = Simd::from_array(la);
        let vb = Simd::from_array(lb);
        let eq = if HAS_FOLD {
            (va | Simd::splat(u16::from_le_bytes(fold_a)))
                .simd_eq(Simd::splat(u16::from_le_bytes(unit_a)))
                & (vb | Simd::splat(u16::from_le_bytes(fold_b)))
                    .simd_eq(Simd::splat(u16::from_le_bytes(unit_b)))
        } else {
            va.simd_eq(Simd::splat(u16::from_le_bytes(unit_a)))
                & vb.simd_eq(Simd::splat(u16::from_le_bytes(unit_b)))
        };
        if eq.any() {
            eq.to_bitmask()
        } else {
            0
        }
    }

    #[inline(always)]
    fn fold([low, high]: [u8; 2]) -> [u8; 2] {
        [if high == 0 { fold_of(low) } else { 0 }, 0]
    }

    fn has_half(units: &[[u8; 2]]) -> bool {
        units.first().is_some_and(|[_, high]| high & 0xFC == 0xDC)
            || units.last().is_some_and(|[_, high]| high & 0xFC == 0xD8)
    }

    #[inline(always)]
    fn splits_char(text: &[[u8; 2]], at: usize) -> bool {
        match (at.checked_sub(1).and_then(|at| text.get(at)), text.get(at)) {
            (Some([_, high]), Some([_, low])) => high & 0xFC == 0xD8 && low & 0xFC == 0xDC,
            _ => false,
        }
    }

    #[inline(always)]
    fn frequency([low, high]: [u8; 2]) -> u8 {
        if high == 0 {
            frequency(low)
        } else {
            // texts in another script repeat its few letters
            u8::MAX / 2
        }
    }

    #[inline(always)]
    fn is_equal(unit: [u8; 2], fold: [u8; 2], other: [u8; 2]) -> bool {
        [unit[0] | fold[0], unit[1]] == other
    }
}

/// A guess at how often a byte occurs, by its class: spaces and vowels are
/// frequent, punctuation and capitals are not.
const fn frequency(byte: u8) -> u8 {
    /// The letters of English, the most frequent first.
    const LETTERS: &[u8] = b"etaoinsrhldcumfpgwybvkxjqz";
    match byte {
        b' ' => u8::MAX,
        b'a'..=b'z' => {
            let mut at = 0;
            while LETTERS[at] != byte {
                at += 1;
            }
            240 - 4 * at as u8
        }
        b'0'..=b'9' => 150,
        b'.' | b'-' | b'/' | b'_' | b',' => 130,
        b'A'..=b'Z' => 100,
        // the first byte of a character repeats through a text of its script
        0xC0..=0xFF => 180,
        0x80..=0xBF => 90,
        _ => 40,
    }
}

/// A literal to search for, and whether the search folds the case of ASCII
/// letters.
pub struct Needle<E: Encoding> {
    /// The units, letters in lower case when the search folds them.
    units: AcVec<E::Unit>,
    /// What folding sets in the unit of the text at each place.
    folds: AcVec<E::Unit>,
    /// The places of the two units the search looks for first.
    probes: [usize; 2],
    /// Whether any unit in `folds` is non-zero.
    has_fold: bool,
    /// For each length of a matched start, the longest shorter start that
    /// ends it: the table of the linear search. Empty for a short literal.
    borders: AcVec<u32>,
}

impl<E: SearchEncoding> Needle<E> {
    /// The needle of `units`, whose ASCII letters are in lower case with
    /// `FOLDS`, which makes the search fold those of the text.
    pub fn new<const FOLDS: bool>(
        units: &[E::Unit],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut folds = AcVec::with_capacity_in(units.len(), allocator.clone())?;
        folds.extend(
            units
                .iter()
                .map(|&unit| if FOLDS { E::fold(unit) } else { E::NO_FOLD }),
        )?;
        Self::from_units_and_folds(units, folds, allocator)
    }

    /// Builds a needle from pre-computed `units` and per-unit `folds` of equal length.
    pub fn from_units_and_folds(
        units: &[E::Unit],
        folds: AcVec<E::Unit>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut own = AcVec::with_capacity_in(units.len(), allocator.clone())?;
        own.extend(units.iter().copied())?;
        let has_fold = folds.iter().any(|&fold| fold != E::NO_FOLD);
        let uniform_folds = !has_fold
            || units
                .iter()
                .zip(folds.iter())
                .all(|(&unit, &fold)| fold == E::fold(unit));
        let mut borders = AcVec::new_in(allocator.clone());
        if units.len() > SHORT && uniform_folds {
            borders.resize(units.len() + 1, 0)?;
            let mut border = 0;
            for at in 1..units.len() {
                while border > 0 && (units[at] != units[border] || folds[at] != folds[border]) {
                    border = borders[border] as usize;
                }
                border += (units[at] == units[border] && folds[at] == folds[border]) as usize;
                borders[at + 1] = border as u32;
            }
        }
        Ok(Self {
            probes: probes::<E>(units),
            units: own,
            folds,
            has_fold,
            borders,
        })
    }

    #[inline(always)]
    pub fn has_fold(&self) -> bool {
        self.has_fold
    }

    /// Frequency score of the rarest probe unit (lower is rarer).
    #[inline(always)]
    pub fn rarest_frequency(&self) -> u8 {
        self.units
            .get(self.probes[0])
            .map_or(u8::MAX, |&unit| E::frequency(unit))
    }

    #[inline(always)]
    pub fn len(&self) -> usize {
        self.units.len()
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.units.is_empty()
    }

    #[inline(always)]
    pub fn units(&self) -> &[E::Unit] {
        &self.units
    }

    /// The first bytes of the literal, up to 4 and zero-padded, and what
    /// folding sets in them.
    pub fn prefix(&self) -> (u32, u32) {
        let first = |units: &[E::Unit]| {
            let mut out = [0; 4];
            for (out, &byte) in out.iter_mut().zip(E::bytes(units)) {
                *out = byte;
            }
            u32::from_le_bytes(out)
        };
        (first(&self.units), first(&self.folds))
    }

    /// The first bytes of the literal, up to 6 and zero-padded, and what
    /// folding sets in them.
    pub fn prefix6(&self) -> (u64, u64) {
        let first = |units: &[E::Unit]| {
            let mut out = [0; 8];
            for (out, &byte) in out.iter_mut().zip(E::bytes(units)).take(6) {
                *out = byte;
            }
            u64::from_le_bytes(out)
        };
        (first(&self.units), first(&self.folds))
    }

    /// Whether `text` holds the literal at `at`.
    #[inline(always)]
    pub fn is_at<S: Isa>(&self, simd: S, text: &[E::Unit], at: usize) -> bool {
        match at.checked_add(self.len()).and_then(|end| text.get(at..end)) {
            Some(slice) => self.equals(simd, slice),
            None => false,
        }
    }

    /// Whether `text`, as long as the literal, is the literal.
    #[inline(always)]
    pub fn equals<S: Isa>(&self, simd: S, text: &[E::Unit]) -> bool {
        equals_folded(
            simd,
            E::bytes(text),
            E::bytes(&self.units),
            E::bytes(&self.folds),
        )
    }

    /// Inline check used inside already out-of-line tier helpers ([`VerifyAt`], [`FindScalar`]).
    #[inline(always)]
    fn is_at_inline(&self, text: &[E::Unit], at: usize) -> bool {
        match at.checked_add(self.len()).and_then(|end| text.get(at..end)) {
            Some(slice) => equals_folded_inline(
                E::bytes(slice),
                E::bytes(&self.units),
                E::bytes(&self.folds),
            ),
            None => false,
        }
    }

    /// Out-of-line full verification for needles longer than 2 units, compiled per tier so
    /// the hot SIMD scan loop keeps minimal register pressure without dropping back to SSE2.
    #[inline(always)]
    fn verify_at<S: Isa>(&self, simd: S, text: &[E::Unit], at: usize) -> bool {
        simd.call(VerifyAt { needle: self, text, at })
    }

    /// The first place from `from` on where `text` holds the literal, compiled for the active
    /// SIMD tier as one shared copy per tier.
    #[inline(always)]
    pub fn find_with<S: Isa>(&self, simd: S, text: &[E::Unit], from: usize) -> Option<usize> {
        let last = text.len().checked_sub(self.len())?;
        if from > last {
            return None;
        }
        if self.units.is_empty() {
            return Some(from);
        }
        // the places a step of `N` reads, from the second probe on
        let room = text.len() - from - self.probes[1];
        simd.call(FindNeedle { needle: self, text, from, last, room })
    }

    /// The first place from `from` on where `text` holds the literal.
    #[inline]
    pub fn find(&self, text: &[E::Unit], from: usize) -> Option<usize> {
        let last = text.len().checked_sub(self.len())?;
        if from > last {
            return None;
        }
        if self.units.is_empty() {
            return Some(from);
        }
        let room = text.len() - from - self.probes[1];
        dispatch(
            Tier::detect(),
            FindNeedle { needle: self, text, from, last, room },
        )
    }

    /// The first place from `from` on where contiguous batch buffer `text` holds the literal,
    /// using the encoding's single wide SIMD scan specialized for `HAS_FOLD`.
    #[inline(always)]
    pub fn find_in_buffer<const HAS_FOLD: bool, S: Isa>(
        &self,
        simd: S,
        text: &[E::Unit],
        from: usize,
    ) -> Option<usize> {
        let last = text.len().checked_sub(self.len())?;
        if from > last {
            return None;
        }
        if self.units.is_empty() {
            return Some(from);
        }
        let room = text.len() - from - self.probes[1];
        E::find_buffer_simd::<HAS_FOLD, _>(simd, self, text, from, last, room)
    }

    #[inline(always)]
    fn find_scalar<S: Isa>(
        &self,
        simd: S,
        text: &[E::Unit],
        from: usize,
        last: usize,
    ) -> Option<usize> {
        simd.call(FindScalar { needle: self, text, from, last })
    }

    /// [`Needle::find`] by steps of `N` places up to the place `last`. The
    /// text holds `N` units from the second probe of place `from` on.
    #[inline(always)]
    fn scan<const N: usize, const HAS_FOLD: bool, S: Isa>(
        &self,
        simd: S,
        text: &[E::Unit],
        from: usize,
        last: usize,
    ) -> Option<usize> {
        let [first, second] = self.probes;
        let probe = #[inline(always)]
        |at: usize| Some((*self.units.get(at)?, *self.folds.get(at)?));
        let ((unit0, fold0), (unit1, fold1)) = (probe(first)?, probe(second)?);
        let probes = Probes { units: [unit0, unit1], folds: [fold0, fold1] };
        let len = self.units.len();
        let is_pair = len > 1;
        // the last step that stays inside the text
        let last_step = text.len() - second - N;
        // the units compared in vain, past the first of each place
        let mut wasted = 0;
        let mut at = from;
        while at <= last {
            let mut end = last;
            if 4 * N == E::PLACES {
                let count = (last + 1 - at) / E::PLACES;
                // SAFETY: the text has both probes of each place up to `last`.
                let free = unsafe {
                    let texts = [first, second].map(
                        #[inline(always)]
                        |probe| text.as_ptr().add(at + probe),
                    );
                    if is_pair {
                        skip::<E, HAS_FOLD, true>(texts, probes, count)
                    } else {
                        skip::<E, HAS_FOLD, false>(texts, probes, count)
                    }
                };
                at += free * E::PLACES;
                if free < count {
                    end = at + E::PLACES - 1;
                }
            }
            while at <= end {
                // the last step repeats places of the one before
                let step = at.min(last_step);
                // SAFETY: the text has `N` units from the second probe of the last step on, and
                // the first probe is no later.
                let [a, b] = [first, second].map(
                    #[inline(always)]
                    |probe| unsafe { &*text.as_ptr().add(step + probe).cast::<[E::Unit; N]>() },
                );
                let mut places = if is_pair {
                    E::equal_pair::<N, HAS_FOLD>(a, unit0, fold0, b, unit1, fold1)
                } else {
                    E::equal::<N, HAS_FOLD>(a, unit0, fold0)
                };
                if places != 0 {
                    places &= u64::MAX << (at - step);
                    while places != 0 {
                        let place = step + places.trailing_zeros() as usize;
                        places &= places - 1;
                        if place > last {
                            return None;
                        }
                        // the probes are all units of a short literal
                        if len <= 2 || self.verify_at(simd, text, place) {
                            return Some(place);
                        }
                        wasted += len;
                    }
                    if wasted > 8 * (step + N - from) && !self.borders.is_empty() {
                        return self.find_linear(text, step + N);
                    }
                }
                at = step + N;
            }
        }
        None
    }

    /// [`Needle::find`] in time linear in the text.
    #[cold]
    #[inline(never)]
    fn find_linear(&self, text: &[E::Unit], from: usize) -> Option<usize> {
        let mut matched = 0;
        (from..text.len())
            .find(|&at| self.is_end(&mut matched, text[at]))
            .map(|at| at + 1 - self.len())
    }

    /// Whether `unit` ends the literal, of which the `matched` units before it
    /// are the start, and counts it in `matched`.
    #[inline(always)]
    fn is_end(&self, matched: &mut usize, unit: E::Unit) -> bool {
        let is_next = |at: usize| E::is_equal(unit, self.folds[at], self.units[at]);
        while *matched > 0 && !is_next(*matched) {
            *matched = self.borders[*matched] as usize;
        }
        *matched += is_next(*matched) as usize;
        *matched == self.len()
    }

    /// Whether the units of `text` hold the literal once `fold` has mapped
    /// each, using the active SIMD tier.
    #[inline(always)]
    pub fn is_in_folded_with<S: Isa>(
        &self,
        simd: S,
        text: &[E::Unit],
        fold: impl Fn(E::Unit) -> E::Unit,
    ) -> bool {
        const WINDOW: usize = 512;
        const { assert!(WINDOW > 2 * SHORT) };
        if !self.borders.is_empty() {
            let mut matched = 0;
            for &unit in text {
                if self.is_end(&mut matched, fold(unit)) {
                    return true;
                }
            }
            return false;
        }
        // windows that overlap by all but one unit of the literal
        let step = WINDOW - self.len().saturating_sub(1);
        let mut window = [E::NO_FOLD; WINDOW];
        let mut from = 0;
        loop {
            let rest = &text[from..];
            let window = &mut window[..rest.len().min(WINDOW)];
            for (folded, &unit) in window.iter_mut().zip(rest) {
                *folded = fold(unit);
            }
            if self.find_with(simd, window, 0).is_some() {
                return true;
            }
            if rest.len() <= WINDOW {
                return false;
            }
            from += step;
        }
    }
}

struct FindNeedle<'a, E: SearchEncoding> {
    needle: &'a Needle<E>,
    text: &'a [E::Unit],
    from: usize,
    last: usize,
    room: usize,
}

impl<E: SearchEncoding> SimdTask for FindNeedle<'_, E> {
    type Output = Option<usize>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> Option<usize> {
        E::find_simd(
            simd,
            self.needle,
            self.text,
            self.from,
            self.last,
            self.room,
        )
    }
}

struct VerifyAt<'a, E: SearchEncoding> {
    needle: &'a Needle<E>,
    text: &'a [E::Unit],
    at: usize,
}

impl<E: SearchEncoding> SimdTask for VerifyAt<'_, E> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Isa>(self, _simd: S) -> bool {
        self.needle.is_at_inline(self.text, self.at)
    }
}

struct FindScalar<'a, E: SearchEncoding> {
    needle: &'a Needle<E>,
    text: &'a [E::Unit],
    from: usize,
    last: usize,
}

impl<E: SearchEncoding> SimdTask for FindScalar<'_, E> {
    type Output = Option<usize>;

    #[inline(always)]
    #[allow(clippy::manual_find)]
    fn run<S: Isa>(self, _simd: S) -> Option<usize> {
        for at in self.from..=self.last {
            if self.needle.is_at_inline(self.text, at) {
                return Some(at);
            }
        }
        None
    }
}

impl Needle<Utf8> {
    /// Searches an inlined 16-byte native VARCHAR aux entry `[low, high]` whose
    /// `size` bytes (`<= 15`, typically `<= 9`) sit in `bytes[1..1 + size]`.
    #[inline(always)]
    pub fn find_inlined_varchar<S: Isa>(&self, simd: S, low: u64, high: u64, size: usize) -> bool {
        let len = self.units.len();
        if len == 0 {
            return true;
        }
        if size < len {
            return false;
        }
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&low.to_le_bytes());
        bytes[8..].copy_from_slice(&high.to_le_bytes());
        let v = Simd::<u8, 16>::from_array(bytes);
        let [p0, p1] = self.probes;
        let (u0, f0) = (self.units[p0], self.folds[p0]);
        let m0 = if self.has_fold {
            (v | Simd::splat(f0)).simd_eq(Simd::splat(u0)).to_bitmask()
        } else {
            v.simd_eq(Simd::splat(u0)).to_bitmask()
        };
        let valid = ((1u64 << (size + 1 - len)) - 1) << 1;
        let mut hits = (m0 >> p0) & valid;
        if len == 1 || hits == 0 {
            return hits != 0;
        }
        let (u1, f1) = (self.units[p1], self.folds[p1]);
        let m1 = if self.has_fold {
            (v | Simd::splat(f1)).simd_eq(Simd::splat(u1)).to_bitmask()
        } else {
            v.simd_eq(Simd::splat(u1)).to_bitmask()
        };
        hits &= m1 >> p1;
        if len == 2 || hits == 0 {
            return hits != 0;
        }
        let text = &bytes[1..1 + size];
        while hits != 0 {
            let pos = hits.trailing_zeros() as usize;
            hits &= hits - 1;
            if self.verify_at(simd, text, pos - 1) {
                return true;
            }
        }
        false
    }
}

/// How many of `count` times [`SearchEncoding::PLACES`] come before one that has a place,
/// as [`SearchEncoding::has_place`] tells: most have none.
///
/// # Safety
/// As many units can be read from either address on.
#[inline(always)]
unsafe fn skip<E: SearchEncoding, const HAS_FOLD: bool, const IS_PAIR: bool>(
    texts: [*const E::Unit; 2],
    probes: Probes<E::Unit>,
    count: usize,
) -> usize {
    for at in 0..count {
        // SAFETY: forwarded to the caller.
        let has_place = unsafe {
            let texts = texts.map(|text| text.add(at * E::PLACES));
            E::has_place::<HAS_FOLD, IS_PAIR>(texts, probes)
        };
        if has_place {
            return at;
        }
    }
    count
}

struct EqualsFolded<'a> {
    text: &'a [u8],
    literal: &'a [u8],
    folds: &'a [u8],
}

impl SimdTask for EqualsFolded<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Isa>(self, _simd: S) -> bool {
        equals_folded_inline(self.text, self.literal, self.folds)
    }
}

/// Whether `text`, with the bits of `folds` set, is `literal`. The three are
/// of one length. Compiled once per SIMD tier via [`Isa::call`].
#[inline(always)]
pub fn equals_folded<S: Isa>(simd: S, text: &[u8], literal: &[u8], folds: &[u8]) -> bool {
    simd.call(EqualsFolded { text, literal, folds })
}

#[inline(always)]
fn equals_folded_inline(text: &[u8], literal: &[u8], folds: &[u8]) -> bool {
    /// Whether the first and the last `N` bytes, which cover the text, match.
    #[inline(always)]
    fn ends<const N: usize>(text: &[u8], literal: &[u8], folds: &[u8]) -> Option<bool> {
        let first = Simd::from_array(*text.first_chunk::<N>()?)
            | Simd::from_array(*folds.first_chunk::<N>()?);
        let last = Simd::from_array(*text.last_chunk::<N>()?)
            | Simd::from_array(*folds.last_chunk::<N>()?);
        let differs = (first ^ Simd::from_array(*literal.first_chunk::<N>()?))
            | (last ^ Simd::from_array(*literal.last_chunk::<N>()?));
        Some(differs == Simd::splat(0))
    }
    const BYTES: usize = 32;
    match text.len() {
        0..4 => {
            for ((&text, &literal), &fold) in text.iter().zip(literal).zip(folds) {
                if text | fold != literal {
                    return false;
                }
            }
            true
        }
        4..=8 => ends::<4>(text, literal, folds).unwrap_or(false),
        9..=16 => ends::<8>(text, literal, folds).unwrap_or(false),
        17..=32 => ends::<16>(text, literal, folds).unwrap_or(false),
        _ => {
            let chunks = text
                .as_chunks::<BYTES>()
                .0
                .iter()
                .zip(literal.as_chunks::<BYTES>().0)
                .zip(folds.as_chunks::<BYTES>().0);
            for ((&text, &literal), &fold) in chunks {
                if Simd::from_array(text) | Simd::from_array(fold) != Simd::from_array(literal) {
                    return false;
                }
            }
            ends::<BYTES>(text, literal, folds).unwrap_or(false)
        }
    }
}

/// The places of the two rarest units of `units`, ascending. They differ when
/// the literal has two units or more.
fn probes<E: SearchEncoding>(units: &[E::Unit]) -> [usize; 2] {
    let rarest = |except: Option<usize>| {
        units
            .iter()
            .enumerate()
            .filter(|(at, _)| Some(*at) != except)
            .min_by_key(|(_, unit)| E::frequency(**unit))
            .map(|(at, _)| at)
    };
    let first = rarest(None).unwrap_or(0);
    let second = rarest(Some(first)).unwrap_or(first);
    [first.min(second), first.max(second)]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::view::units_of;

    trait Ascii: SearchEncoding {
        fn unit(byte: u8) -> Self::Unit;
    }

    impl Ascii for Utf8 {
        fn unit(byte: u8) -> u8 {
            byte
        }
    }

    impl Ascii for Utf16 {
        fn unit(byte: u8) -> [u8; 2] {
            [byte, 0]
        }
    }

    fn units<E: Ascii>(text: &[u8]) -> Vec<E::Unit> {
        text.iter().map(|&byte| E::unit(byte)).collect()
    }

    fn check<E: Ascii>(text: &[u8], literal: &[u8]) {
        let tas = TestAllocatorState::new();
        let lower = |text: &[u8]| text.to_ascii_lowercase();
        let model = |text: &[u8], literal: &[u8], from: usize| {
            (from..=text.len()).find(|&at| text[at..].starts_with(literal))
        };
        let exact = Needle::<E>::new::<false>(&units::<E>(literal), &tas.allocator()).unwrap();
        let folded =
            Needle::<E>::new::<true>(&units::<E>(&lower(literal)), &tas.allocator()).unwrap();
        let own = units::<E>(text);
        for from in 0..=text.len().min(70) {
            assert_eq!(
                exact.find(&own, from),
                model(text, literal, from),
                "{text:?} {literal:?} {from}"
            );
            assert_eq!(
                folded.find(&own, from),
                model(&lower(text), &lower(literal), from),
                "{text:?} {literal:?} {from}"
            );
        }
    }

    #[test]
    fn finds_what_a_plain_search_finds() {
        let mut random = crate::kernel::test_seed();
        let mut next = |bound: usize| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random as usize % bound
        };
        for round in 0..4_000 {
            // few letters, so that starts of the literal are everywhere
            let alphabet: &[u8] = [&b"ab"[..], b"aAbB", b"xyzXYZ @`[{"][round % 3];
            let mut text = |len: usize| -> Vec<u8> {
                (0..len).map(|_| alphabet[next(alphabet.len())]).collect()
            };
            let len = [3, 20, 90, 400][round % 4];
            let haystack = text(len);
            let literal = match round % 5 {
                // one the text holds
                0 | 1 => {
                    let from = next(haystack.len());
                    let to = from + next(haystack.len() - from + 1);
                    haystack[from..to].to_vec()
                }
                2 => text(60),
                _ => text(round % 7),
            };
            check::<Utf8>(&haystack, &literal);
            check::<Utf16>(&haystack, &literal);
        }
    }

    /// A literal at each kind of place of texts around the sizes of the steps, behind places
    /// that have some of its units.
    #[cfg(unix)]
    #[test]
    fn finds_a_literal_wherever_a_long_text_has_it() {
        use crate::kernel::fixtures::Guarded;
        use rand::{rngs::StdRng, RngExt, SeedableRng};

        fn check<E: Ascii>(text: &[u8], literal: &[u8], from: usize, page: &mut Guarded) {
            let tas = TestAllocatorState::new();
            let expected = (from..=text.len()).find(|&at| text[at..].starts_with(literal));
            let (own, literal) = (units::<E>(text), units::<E>(literal));
            let exact = Needle::<E>::new::<false>(&literal, &tas.allocator()).unwrap();
            let folded = Needle::<E>::new::<true>(&literal, &tas.allocator()).unwrap();
            struct FindInBuffer<'a, E: Encoding, const FOLD: bool> {
                needle: &'a Needle<E>,
                text: &'a [E::Unit],
                from: usize,
            }
            impl<E: Ascii, const FOLD: bool> SimdTask for FindInBuffer<'_, E, FOLD> {
                type Output = Option<usize>;

                #[inline(always)]
                fn run<S: Isa>(self, simd: S) -> Option<usize> {
                    self.needle
                        .find_in_buffer::<FOLD, S>(simd, self.text, self.from)
                }
            }
            let tier = Tier::detect();
            for bytes in page.copies(E::bytes(&own)) {
                let text = units_of::<E>(bytes);
                assert_eq!(exact.find(text, from), expected);
                assert_eq!(
                    dispatch(
                        tier,
                        FindInBuffer::<E, false> { needle: &exact, text, from }
                    ),
                    expected
                );
            }
            let upper = units::<E>(&text.to_ascii_uppercase());
            for bytes in page.copies(E::bytes(&upper)) {
                let text = units_of::<E>(bytes);
                assert_eq!(folded.find(text, from), expected);
                assert_eq!(
                    dispatch(
                        tier,
                        FindInBuffer::<E, true> { needle: &folded, text, from }
                    ),
                    expected
                );
            }
        }
        let mut page = Guarded::new();
        let mut random = StdRng::seed_from_u64(crate::kernel::test_seed());
        for len in (1..40)
            .chain(60..70)
            .chain(120..170)
            .chain(250..270)
            .chain(380..400)
        {
            for literal in [
                &b"q"[..],
                b"qz",
                b"qez",
                b"zeeeeeq",
                &[&[b'q'; 40][..], b"z"].concat(),
            ] {
                for has_literal in [true, true, false] {
                    let mut text = vec![b'e'; len];
                    // the rare units, which are no match
                    for _ in 0..random.random_range(0..3) {
                        let at = random.random_range(0..len);
                        text[at] = b"qz"[random.random_range(0..2)];
                        if let Some(other) = text.get_mut(at + literal.len() - 1) {
                            *other = b"qz"[random.random_range(0..2)];
                        }
                    }
                    if let Some(last) = len.checked_sub(literal.len()).filter(|_| has_literal) {
                        let at =
                            [0, last, random.random_range(0..=last)][random.random_range(0..3)];
                        text[at..at + literal.len()].copy_from_slice(literal);
                    }
                    let from = random.random_range(0..=len);
                    for from in [0, from] {
                        check::<Utf8>(&text, literal, from, &mut page);
                        check::<Utf16>(&text, literal, from, &mut page);
                    }
                }
            }
        }
    }

    #[test]
    fn a_hostile_text_takes_the_linear_search() {
        fn find<E: Ascii>(text: &[u8], literal: &[u8]) -> Option<usize> {
            let tas = TestAllocatorState::new();
            let needle = Needle::<E>::new::<false>(&units::<E>(literal), &tas.allocator());
            needle.unwrap().find(&units::<E>(text), 0)
        }
        const RUN: usize = 1_000_000;
        // each place of the run matches all of the literal but its end, or but
        // its start
        let mut literal = vec![b'a'; 20_000];
        literal.push(b'a' + 1);
        let mut text = vec![b'a'; RUN];
        assert_eq!(find::<Utf8>(&text, &literal), None);
        assert_eq!(find::<Utf16>(&text, &literal), None);
        text.push(b'b');
        assert_eq!(find::<Utf8>(&text, &literal), Some(RUN - 20_000));
        assert_eq!(find::<Utf16>(&text, &literal), Some(RUN - 20_000));
        // units as rare as each other, which the search looks for in vain
        let literal = [vec![b'a'; 20_000], b"ba".to_vec()].concat();
        let text = [vec![b'a'; RUN], literal.clone()].concat();
        assert_eq!(find::<Utf8>(&text, &literal), Some(RUN));
        assert_eq!(find::<Utf16>(&text, &literal), Some(RUN));
    }

    #[test]
    fn folding_matches_letters_alone() {
        let tas = TestAllocatorState::new();
        for literal in 0..=u8::MAX {
            if literal.is_ascii_uppercase() {
                continue;
            }
            let needle = Needle::<Utf8>::new::<true>(&[literal], &tas.allocator()).unwrap();
            let wide = Needle::<Utf16>::new::<true>(&[[literal, 0]], &tas.allocator()).unwrap();
            let other = Needle::<Utf16>::new::<true>(&[[literal, 1]], &tas.allocator()).unwrap();
            for text in 0..=u8::MAX {
                let is_equal = text.to_ascii_lowercase() == literal;
                assert_eq!(needle.find(&[text], 0).is_some(), is_equal);
                assert_eq!(wide.find(&[[text, 0]], 0).is_some(), is_equal);
                assert!(wide.find(&[[text, 1]], 0).is_none());
                assert_eq!(other.find(&[[text, 1]], 0).is_some(), text == literal);
            }
        }
    }
}
