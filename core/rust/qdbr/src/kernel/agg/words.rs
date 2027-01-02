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

//! The texts that the sets of the groups hold.

use crate::allocator::AcVec;
use crate::kernel::agg::fold::Column;
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::sets::{Slot, AHEAD};
use crate::kernel::agg::types::Source;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::text::utf::equal_bytes;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::vector::Sel;
use crate::kernel::expr::view::{copy_bytes, Encoding, Utf16, View};
use crate::kernel::hash::{hash_lanes_seeded, hash_var};

/// The bit of a size that says that the text is ASCII for certain. No text has as many
/// bytes.
const ASCII: u32 = 1 << 31;

/// A text of a set with what the aggregate keeps of it. The set owns the bytes, those of
/// a row are the batch's.
#[derive(Copy, Clone)]
#[repr(C)]
pub struct Word<X> {
    /// The low bits of the hash.
    hash: u32,
    /// The bytes, and [`ASCII`].
    size: u32,
    /// Where the bytes are: never 0, but for a free slot.
    address: u64,
    pub kept: X,
}

/// What an aggregate keeps of a text.
pub trait Kept: Copy + Send + Sync + 'static {
    /// In a free slot.
    const NOTHING: Self;

    /// Adds what `other` keeps of other rows with the text.
    fn combine(&mut self, other: &Self);
}

impl Kept for () {
    const NOTHING: Self = ();

    #[inline(always)]
    fn combine(&mut self, _other: &Self) {}
}

/// The token of the first row.
impl Kept for i64 {
    const NOTHING: Self = 0;

    #[inline(always)]
    fn combine(&mut self, other: &Self) {
        *self = (*self).min(*other);
    }
}

impl<X: Kept> Slot for Word<X> {
    /// With a size that no text has.
    const FREE: Self = Self {
        hash: 0,
        size: !ASCII,
        address: 0,
        kept: X::NOTHING,
    };

    const ONE_BY_ONE: bool = true;

    #[inline(always)]
    fn is_free(&self) -> bool {
        self.address == 0
    }

    #[inline(always)]
    fn hash(&self) -> u64 {
        self.hash as u64
    }

    #[inline(always)]
    fn hash_all_seeded(elements: &[Self], seed: u64, hashes: &mut [u64; AHEAD]) {
        let (lanes, _) = hashes.as_chunks_mut::<8>();
        let (eights, rest) = elements.as_chunks::<8>();
        for (elems, out) in eights.iter().zip(&mut *lanes) {
            *out = hash_lanes_seeded(
                &[
                    elems[0].hash as u64,
                    elems[1].hash as u64,
                    elems[2].hash as u64,
                    elems[3].hash as u64,
                    elems[4].hash as u64,
                    elems[5].hash as u64,
                    elems[6].hash as u64,
                    elems[7].hash as u64,
                ],
                seed,
            );
        }
        if let (Some(out), false) = (lanes.get_mut(eights.len()), rest.is_empty()) {
            let mut words = [0u64; 8];
            for (dst, elem) in words.iter_mut().zip(rest) {
                *dst = elem.hash as u64;
            }
            *out = hash_lanes_seeded(&words, seed);
        }
    }

    #[inline(always)]
    fn is_same(&self, other: &Self) -> bool {
        self.hash == other.hash
            && (self.size ^ other.size) & !ASCII == 0
            && (self.address == other.address || equal_bytes(self.bytes(), other.bytes()))
    }

    #[inline(always)]
    fn combine(&mut self, other: &Self) {
        self.kept.combine(&other.kept);
    }

    /// The word with a copy of its bytes in the heap.
    #[inline(always)]
    fn own(&self, heap: &mut Heap) -> KernelResult<Self> {
        let bytes = self.bytes();
        // an empty text has an address as well
        let copy = heap.allocate(bytes.len().max(1))?;
        // SAFETY: the block has as many bytes and nobody else knows it.
        copy_bytes(bytes, unsafe {
            std::slice::from_raw_parts_mut(copy, bytes.len())
        });
        Ok(Self { address: copy as u64, ..*self })
    }
}

impl<X: Kept> Word<X> {
    /// The text of `value`, in the encoding `E`; a free slot for NULL.
    ///
    /// # Safety
    /// As for [`Source::view`], for as long as the word lives.
    #[inline(always)]
    pub unsafe fn of<E: Encoding>(value: impl Source, kept: X) -> KernelResult<Self> {
        if value.is_null() {
            return Ok(Self::FREE);
        }
        // SAFETY: forwarded to the caller.
        let (bytes, is_ascii) = unsafe { value.text::<E>() }?;
        Ok(Self {
            hash: hash_var(bytes) as u32,
            size: bytes.len() as u32 | if is_ascii { ASCII } else { 0 },
            address: bytes.as_ptr() as u64,
            kept,
        })
    }

    /// The text of the SYMBOL `key`, one of `texts`, see [`take_texts`]; a free slot for
    /// NULL.
    #[inline(always)]
    pub fn of_symbol(key: i32, texts: &[View], kept: X) -> Self {
        let Some(text) = texts.get(key as usize).filter(|text| text.address() != 0) else {
            return Self::FREE;
        };
        let size = text.len() as u32 * 2;
        // SAFETY: `take_texts` owns the UTF-16 bytes of every populated entry in `texts`.
        let bytes =
            unsafe { std::slice::from_raw_parts(text.address() as *const u8, size as usize) };
        Self {
            hash: hash_var(bytes) as u32,
            size,
            address: text.address(),
            kept,
        }
    }

    #[inline(always)]
    pub fn bytes(&self) -> &[u8] {
        let size = (self.size & !ASCII) as usize;
        // SAFETY: a word names the bytes of a text that is alive: `of` for a row, and
        // `own` for a set.
        unsafe { std::slice::from_raw_parts(self.address as *const u8, size) }
    }

    pub fn is_ascii(&self) -> bool {
        self.size & ASCII != 0
    }

    /// The view of the text, which is in the encoding `E`.
    pub fn view<E: Encoding>(&self) -> KernelResult<View> {
        View::of_encoded::<E>(self.bytes(), self.is_ascii())
    }
}

/// The texts of the keys that the rows of `sel` hold, by key: the copies the heap keeps
/// until it clears, which this takes out of it and which the caller gives back.
pub fn take_texts(
    keys: Column<i32>,
    symbols: Option<&Symbols>,
    sel: Sel,
    heap: &mut Heap,
) -> KernelResult<AcVec<View>> {
    let none = AcVec::new_in(heap.allocator().clone());
    let mut texts = std::mem::replace(&mut heap.texts, none);
    let is_same = symbols
        .zip(heap.dictionary.as_ref())
        .is_some_and(|(symbols, last)| symbols.is_same(last));
    if !is_same {
        // the keys have other texts
        texts.clear();
        heap.dictionary = symbols.copied();
    }
    sel.try_for_each(|row| {
        let key = keys.at(row);
        match texts.get(key as usize) {
            _ if key < 0 => Ok(()),
            Some(text) if text.address() != 0 => Ok(()),
            _ => add_text(key as usize, symbols, &mut texts, heap),
        }
    })?;
    Ok(texts)
}

#[cold]
fn add_text(
    key: usize,
    symbols: Option<&Symbols>,
    texts: &mut AcVec<View>,
    heap: &mut Heap,
) -> KernelResult<()> {
    let symbols = symbols.ok_or_else(|| KernelError::invalid("symbols without a dictionary"))?;
    // SAFETY: the dictionary is that of the batch, as the keys are.
    let text = unsafe { symbols.text(key as i32) }?;
    // SAFETY: as above.
    let word = unsafe { Word::of::<Utf16>(text, ()) }?;
    if word.is_free() {
        return Err(KernelError::invalid(format!("symbol {key} has no text")));
    }
    let copy = View::of_head(text.head(), word.own(heap)?.address);
    if texts.len() <= key {
        let missing = key + 1 - texts.len();
        texts.extend(std::iter::repeat_n(View::default(), missing))?;
    }
    if let Some(text) = texts.get_mut(key) {
        *text = copy;
    }
    Ok(())
}
