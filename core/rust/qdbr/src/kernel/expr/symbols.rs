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

//! The dictionaries of SYMBOL values.
//!
//! A SYMBOL value is an INT key, and its text is the entry of that key in a
//! dictionary. [`Symbols`] is a dictionary as a kernel reads it: for each key
//! an offset, and at that offset the text in the layout of a STRING column,
//! its length in characters and then its UTF-16 units. That is the layout of
//! the files of a table's symbol map, so the keys of a table read the mapped
//! files and nothing copies a text.
//!
//! # Who owns a dictionary
//!
//! - The dictionary of an input column is Java's: the mapped files of a
//!   `SymbolMapReader`, or the copy Java keeps of any other `SymbolTable`.
//!   Java describes it with a [`SymbolsDesc`], whose address it writes into
//!   the descriptor of the column with every batch.
//! - The dictionary of a value the program casts to SYMBOL is the state's: an
//!   [`Interner`], which hands out the keys in the order it meets the texts.
//!
//! # Threads and changes
//!
//! No evaluation writes a dictionary it reads. Drivers that share a table's
//! dictionary read the same memory, and each keeps in its own state what it
//! derives from it, see [`crate::kernel::expr::keyed`]. Writers only append to
//! a symbol map, past the count of keys the descriptor states.
//!
//! The vector that holds the keys holds the dictionary of the same batch, so a
//! kernel never pairs a key with the dictionary of another batch. What a state
//! keeps from batch to batch names the dictionary it is of by its `id` and
//! `generation`: a dictionary that changes other than by new keys takes
//! another generation, and one that promises nothing has the generation
//! [`NO_GENERATION`], from which a state keeps nothing.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::nulls;
use crate::kernel::expr::view::{Encoding, Utf16, View};
use crate::kernel::hash::hash_var;
use std::mem::size_of;
use std::slice;
use std::sync::atomic::{AtomicI64, Ordering};

/// The generation of a dictionary whose texts may change under its keys:
/// `StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION`.
pub const NO_GENERATION: i64 = -1;

/// The flag of a dictionary that holds no text twice, so that two of its keys
/// are equal exactly when their texts are.
pub const FLAG_UNIQUE: i32 = 1;

/// A dictionary, as Java describes it, and as an output describes the one of
/// a computed SYMBOL.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct SymbolsDesc {
    /// The offsets, one long per key, each the start of the key's text in
    /// `values`.
    pub offsets: u64,
    /// The texts: a length in characters, an int, and the UTF-16 units.
    pub values: u64,
    pub values_size: u64,
    /// The identity of the dictionary: no other one of the process has it.
    pub id: i64,
    pub generation: i64,
    /// The number of keys, from 0 on.
    pub count: i32,
    /// `FLAG_*`.
    pub flags: i32,
}

/// The size Java writes for each [`SymbolsDesc`].
pub const SYMBOLS_DESC_SIZE: usize = size_of::<SymbolsDesc>();

/// The size of the length of a text.
const LEN_SIZE: u64 = 4;

/// A dictionary of the current batch.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Symbols(SymbolsDesc);

impl Symbols {
    /// The dictionary `desc` describes.
    pub fn new(desc: SymbolsDesc) -> KernelResult<Self> {
        if desc.count < 0 || desc.count > 0 && (desc.offsets == 0 || desc.values == 0) {
            return Err(KernelError::invalid(format!(
                "a dictionary without its texts [count={}]",
                desc.count
            )));
        }
        Ok(Self(desc))
    }

    /// The dictionary whose descriptor is at `address`, or none at 0.
    ///
    /// # Safety
    /// `address` is 0 or that of a readable [`SymbolsDesc`].
    pub unsafe fn at(address: u64) -> KernelResult<Option<Self>> {
        if address == 0 {
            return Ok(None);
        }
        // SAFETY: forwarded to the caller.
        Self::new(unsafe { (address as *const SymbolsDesc).read_unaligned() }).map(Some)
    }

    pub fn desc(&self) -> &SymbolsDesc {
        &self.0
    }

    /// The number of keys.
    #[inline(always)]
    pub fn count(&self) -> u32 {
        self.0.count as u32
    }

    /// Whether the texts of the keys of `self` are those of `other`, as far as
    /// both hold them.
    pub fn is_same(&self, other: &Self) -> bool {
        self.is_stable() && (self.0.id, self.0.generation) == (other.0.id, other.0.generation)
    }

    /// Whether two keys are equal exactly when their texts are.
    pub fn is_unique(&self) -> bool {
        self.0.flags & FLAG_UNIQUE != 0
    }

    /// Whether the text of a key stays the same until the generation changes.
    pub fn is_stable(&self) -> bool {
        self.0.generation != NO_GENERATION
    }

    /// Whether the texts are where those of `other` are.
    pub fn is_at(&self, other: &Self) -> bool {
        self.0.values == other.0.values
    }

    /// Whether the text of `view` lies in the dictionary.
    pub fn holds(&self, view: &View) -> bool {
        view.address().wrapping_sub(self.0.values) < self.0.values_size
    }

    /// The text of `key`, a view into the dictionary: NULL for a key it does
    /// not hold, as `SymbolTable.valueOf` reads it.
    ///
    /// # Safety
    /// The dictionary is that of the current batch, whose memory holds what
    /// its descriptor says.
    #[inline(always)]
    pub unsafe fn text(&self, key: i32) -> KernelResult<View> {
        let Self(desc) = self;
        if key as u32 >= self.count() {
            return Ok(View::NULL);
        }
        // SAFETY: the offsets hold one long per key.
        let offset = unsafe {
            (desc.offsets as *const u64)
                .add(key as usize)
                .read_unaligned()
        };
        let start = offset.wrapping_add(LEN_SIZE);
        if start < LEN_SIZE || start > desc.values_size {
            return Err(outside(key, desc));
        }
        let address = desc.values + start;
        // SAFETY: the length lies in the values.
        let len = unsafe { ((address - LEN_SIZE) as *const i32).read_unaligned() };
        if len < 0 {
            return Ok(View::NULL);
        }
        if len as u64 * 2 > desc.values_size - start {
            return Err(outside(key, desc));
        }
        // SAFETY: the units lie in the values.
        let units = unsafe { slice::from_raw_parts(address as *const [u8; 2], len as usize) };
        View::text::<Utf16>(units, false)
    }
}

#[cold]
#[inline(never)]
fn outside(key: i32, desc: &SymbolsDesc) -> KernelError {
    KernelError::invalid(format!(
        "the text of symbol {key} is outside its dictionary [size={}]",
        desc.values_size
    ))
}

/// The dictionary of a value a program casts to SYMBOL: it gives each new text
/// the next key, from 0 on, and lasts for one execution.
pub struct Interner {
    id: i64,
    generation: i64,
    offsets: AcVec<i64>,
    values: AcVec<u8>,
    /// The keys in slots of open addressing, at most half full; a slot
    /// without one holds [`NO_KEY`].
    slots: AcVec<i32>,
}

/// The mark of a slot without a key.
const NO_KEY: i32 = -1;
/// The slots of the first table.
const MIN_SLOTS: usize = 64;
/// The identities of the interners, below those Java counts up from 0.
static NEXT_ID: AtomicI64 = AtomicI64::new(-1);

impl Interner {
    pub fn new(allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            id: NEXT_ID.fetch_sub(1, Ordering::Relaxed),
            generation: 0,
            offsets: AcVec::new_in(allocator.clone()),
            values: AcVec::new_in(allocator.clone()),
            slots: AcVec::new_in(allocator.clone()),
        })
    }

    /// Forgets every text, whose keys then mean nothing.
    pub fn clear(&mut self) {
        self.offsets.clear();
        self.values.clear();
        self.slots.iter_mut().for_each(|slot| *slot = NO_KEY);
        self.generation += 1;
    }

    /// The key of `text`, which it adds when it is new; NULL has its own.
    ///
    /// # Safety
    /// As for [`View::units`], for a STRING.
    pub unsafe fn intern(&mut self, text: View) -> KernelResult<i32> {
        if text.is_null() {
            return Ok(nulls::INT);
        }
        if self.offsets.len() * 2 >= self.slots.len() {
            self.grow()?;
        }
        // SAFETY: forwarded to the caller.
        let bytes = Utf16::bytes(unsafe { text.units::<Utf16>() });
        let last = self.slots.len() - 1;
        let mut slot = hash_var(bytes) as usize & last;
        while self.slots[slot] != NO_KEY {
            let key = self.slots[slot];
            if self.bytes(key) == bytes {
                return Ok(key);
            }
            slot = (slot + 1) & last;
        }
        let key = i32::try_from(self.offsets.len())
            .map_err(|_| KernelError::invalid("too many distinct symbols"))?;
        self.offsets.push(self.values.len() as i64)?;
        self.values
            .extend_from_slice(&(text.len() as i32).to_le_bytes())?;
        self.values.extend_from_slice(bytes)?;
        self.slots[slot] = key;
        Ok(key)
    }

    /// The dictionary of the texts interned so far, which the next text may
    /// move.
    pub fn symbols(&self) -> KernelResult<Symbols> {
        Symbols::new(SymbolsDesc {
            offsets: self.offsets.as_ptr() as u64,
            values: self.values.as_ptr() as u64,
            values_size: self.values.len() as u64,
            id: self.id,
            generation: self.generation,
            count: self.offsets.len() as i32,
            flags: FLAG_UNIQUE,
        })
    }

    /// The bytes of the text of `key`, which the interner handed out.
    fn bytes(&self, key: i32) -> &[u8] {
        let at = |key: usize| {
            self.offsets
                .get(key)
                .map_or(self.values.len(), |&offset| offset as usize)
        };
        let key = key as usize;
        self.values
            .get(at(key) + LEN_SIZE as usize..at(key + 1))
            .unwrap_or_default()
    }

    /// Doubles the slots.
    fn grow(&mut self) -> KernelResult<()> {
        let size = (self.slots.len() * 2).max(MIN_SLOTS);
        self.slots.clear();
        self.slots.resize(size, NO_KEY)?;
        for key in 0..self.offsets.len() as i32 {
            let mut slot = hash_var(self.bytes(key)) as usize & (size - 1);
            while self.slots[slot] != NO_KEY {
                slot = (slot + 1) & (size - 1);
            }
            self.slots[slot] = key;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    fn view(units: &[u16]) -> View {
        // SAFETY: two bytes are the bytes of a unit.
        let units = unsafe { slice::from_raw_parts(units.as_ptr() as *const [u8; 2], units.len()) };
        View::text::<Utf16>(units, false).unwrap()
    }

    fn units(text: View) -> Vec<u16> {
        // SAFETY: the tests read the texts of live dictionaries.
        unsafe { text.units::<Utf16>() }
            .iter()
            .map(|&unit| u16::from_le_bytes(unit))
            .collect()
    }

    #[test]
    fn an_interner_hands_out_keys_in_order_and_describes_the_texts() {
        let tas = TestAllocatorState::new();
        let mut interner = Interner::new(&tas.allocator()).unwrap();
        let texts: Vec<Vec<u16>> = (0..1_000)
            .map(|i| format!("text {i}").encode_utf16().collect())
            .chain([vec![], vec![0], vec![0, 0], vec![0xD83D]])
            .collect();
        for generation in 0..2 {
            for _ in 0..2 {
                for (key, text) in texts.iter().enumerate() {
                    // SAFETY: the texts live.
                    assert_eq!(unsafe { interner.intern(view(text)) }.unwrap(), key as i32);
                }
                assert_eq!(unsafe { interner.intern(View::NULL) }.unwrap(), i32::MIN);
            }
            let symbols = interner.symbols().unwrap();
            assert_eq!(symbols.count() as usize, texts.len());
            assert!(symbols.is_unique() && symbols.is_stable());
            assert_eq!(symbols.0.generation, generation);
            for (key, text) in texts.iter().enumerate() {
                assert_eq!(&units(unsafe { symbols.text(key as i32) }.unwrap()), text);
            }
            for key in [-1, -2, i32::MIN, texts.len() as i32, i32::MAX] {
                assert!(unsafe { symbols.text(key) }.unwrap().is_null(), "{key}");
            }
            interner.clear();
        }
        assert_eq!(interner.symbols().unwrap().count(), 0);
        let other = Interner::new(&tas.allocator()).unwrap();
        assert_ne!(other.id, interner.id);
    }

    #[test]
    fn a_text_outside_its_dictionary_is_an_error() {
        // the length of key 0 reaches past the values, key 1 starts past them
        let values = [3i32.to_le_bytes(), [b'a', 0, b'b', 0]].concat();
        let offsets = [0u64, 6, u64::MAX];
        let desc = SymbolsDesc {
            offsets: offsets.as_ptr() as u64,
            values: values.as_ptr() as u64,
            values_size: values.len() as u64,
            count: 3,
            ..SymbolsDesc::default()
        };
        let symbols = Symbols::new(desc).unwrap();
        for key in 0..3 {
            // SAFETY: the memory holds what the descriptor says.
            let error = unsafe { symbols.text(key) }.unwrap_err();
            assert_eq!(
                error.message(),
                format!("the text of symbol {key} is outside its dictionary [size=8]")
            );
        }
        for invalid in [
            SymbolsDesc { count: -1, ..desc },
            SymbolsDesc { offsets: 0, ..desc },
            SymbolsDesc { values: 0, ..desc },
        ] {
            assert!(Symbols::new(invalid).is_err());
        }
    }
}
