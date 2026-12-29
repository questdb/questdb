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
//! - The dictionary of a table's column is Java's: the mapped files of a
//!   `SymbolMapReader`, or the copy Java keeps of any other `SymbolTable` that
//!   is not one of ours.
//! - The dictionary of a value a program casts to SYMBOL is a [`Dictionary`]:
//!   the drivers of an execution share one per cast, see [`Dictionaries`],
//!   and add the texts they meet. Its texts are not in one piece of memory, so
//!   a reader finds them through its [`Directory`], see [`FLAG_SHARED`].
//!
//! Java describes either with a [`SymbolsDesc`], whose address it writes into
//! the descriptor of the column with every batch.
//!
//! # Threads and changes
//!
//! Drivers that share a dictionary read the same memory, and each keeps in its
//! own state what it derives from it, see [`crate::kernel::expr::keyed`].
//! Writers only append to a symbol map, past the count of keys the descriptor
//! states. A shared dictionary gets new keys at any time; the count of keys of
//! a batch is taken when its evaluation begins, and holds every key of the
//! batch.
//!
//! The vector that holds the keys holds the dictionary of the same batch, so a
//! kernel never pairs a key with the dictionary of another batch. What a state
//! keeps from batch to batch names the dictionary it is of by its `id` and
//! `generation`: a dictionary that changes other than by new keys takes
//! another generation, and one that promises nothing has the generation
//! [`NO_GENERATION`], from which a state keeps nothing.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::assert_layout;
use crate::kernel::dictionary::{Dictionary, Directory};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops;
use crate::kernel::expr::program::Program;
use crate::kernel::expr::registry::Op;
use crate::kernel::expr::view::{Encoding, Utf16, View};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::symbol_map::{SymbolMap, SymbolMapDesc};
use std::mem::{align_of, size_of};
use std::slice;
use std::sync::Arc;

/// The generation of a dictionary whose texts may change under its keys:
/// `StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION`.
pub const NO_GENERATION: i64 = -1;

/// The flag of a dictionary that holds no text twice, so that two of its keys
/// are equal exactly when their texts are.
pub const FLAG_UNIQUE: i32 = 1;

/// The flag of a [`Dictionary`] that threads share: `offsets` is the address of
/// its [`Directory`], which has the count of keys too, and the rest of the
/// description but for the identity says nothing.
pub const FLAG_SHARED: i32 = 2;

/// The flag of a dictionary whose offsets and texts are in the files of a symbol map. Each driver
/// describes the map itself, with an identity of its own, and all of them point at the same files.
pub const FLAG_FILES: i32 = 4;

/// A dictionary, as Java describes it, and as an output describes the one of
/// a computed SYMBOL.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct SymbolsDesc {
    /// The offsets, one long per key, each the start of the key's text in
    /// `values`; or a [`Directory`], see [`FLAG_SHARED`].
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
    /// What Java looked up in the dictionary: an array of [`LookupDesc`], which
    /// lives as long as the description does.
    pub lookups: u64,
    pub lookup_count: i64,
    /// Optional address of a [`SymbolMapDesc`] describing the dictionary's hash index, or 0.
    pub symbol_map: u64,
}

// NativeExpressions.java writes or reads it at these places.
assert_layout!(
    SymbolsDesc,
    72,
    offsets = 0,
    values = 8,
    values_size = 16,
    id = 24,
    generation = 32,
    count = 40,
    flags = 44,
    lookups = 48,
    lookup_count = 56,
    symbol_map = 64
);

/// The keys that a dictionary has for the values that a condition compares its keys
/// with: Java finds the key of a text by its hash, once for each dictionary, where a
/// program would compare the texts of the rows, or those of all keys.
#[repr(C)]
#[derive(Copy, Clone, Debug)]
pub struct LookupDesc {
    /// The name of the lookup: no other one of the process has it.
    pub id: i64,
    /// The keys, an INT each: that of NULL for NULL, and none for a text that the
    /// dictionary does not hold.
    pub keys: u64,
    pub count: i64,
}

// NativeExpressions.java writes or reads it at these places.
assert_layout!(LookupDesc, 24, id = 0, keys = 8, count = 16);

impl SymbolsDesc {
    /// Describes a dictionary for as long as it lives.
    pub fn of(dictionary: &Dictionary) -> Self {
        Self {
            offsets: std::ptr::from_ref(dictionary.directory()) as u64,
            id: dictionary.id(),
            flags: FLAG_UNIQUE | FLAG_SHARED,
            ..Self::default()
        }
    }
}

/// The size Java writes for each [`SymbolsDesc`].
pub const SYMBOLS_DESC_SIZE: usize = size_of::<SymbolsDesc>();

/// The size of the length of a text.
const LEN_SIZE: u64 = 4;

/// A dictionary of the current batch.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Symbols(SymbolsDesc);

impl Symbols {
    /// The dictionary `desc` describes, which is in one piece: only
    /// [`Symbols::at`] reads one that threads share.
    pub fn new(desc: SymbolsDesc) -> KernelResult<Self> {
        if desc.flags & FLAG_SHARED != 0 {
            return Err(KernelError::invalid(
                "a shared dictionary without its count",
            ));
        }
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
    /// `address` is 0 or that of a readable [`SymbolsDesc`], whose directory
    /// lives if it has one.
    pub unsafe fn at(address: u64) -> KernelResult<Option<Self>> {
        if address == 0 {
            return Ok(None);
        }
        // SAFETY: forwarded to the caller.
        let mut desc = unsafe { (address as *const SymbolsDesc).read_unaligned() };
        if desc.flags & FLAG_SHARED != 0 {
            if desc.offsets == 0 || !(desc.offsets as usize).is_multiple_of(align_of::<Directory>())
            {
                return Err(KernelError::invalid(
                    "a shared dictionary without a valid directory",
                ));
            }
            // SAFETY: `desc.offsets` is non-null and aligned for `Directory`; lifetime forwarded to
            // the caller.
            let directory = unsafe { &*(desc.offsets as *const Directory) };
            desc.count = directory.count() as i32;
            return Ok(Some(Self(desc)));
        }
        Self::new(desc).map(Some)
    }

    /// The texts `dictionary` holds now. The caller keeps the dictionary for as
    /// long as anyone reads them.
    pub fn of(dictionary: &Dictionary) -> Self {
        let mut desc = SymbolsDesc::of(dictionary);
        desc.count = dictionary.directory().count() as i32;
        Self(desc)
    }

    pub fn desc(&self) -> &SymbolsDesc {
        &self.0
    }

    /// Whether the descriptor exposes a pre-built symbol map index for text-to-key lookups.
    #[inline(always)]
    pub fn has_symbol_map(&self) -> bool {
        self.0.symbol_map != 0
    }

    /// Reads the optional [`SymbolMap`] described by [`SymbolsDesc::symbol_map`], or `None` when
    /// none is attached.
    ///
    /// # Safety
    /// When `symbol_map` is non-zero, it points to a readable [`SymbolMapDesc`] whose mapped files
    /// live as long as the returned [`SymbolMap`].
    pub unsafe fn symbol_map(&self) -> KernelResult<Option<SymbolMap>> {
        if self.0.symbol_map == 0 {
            return Ok(None);
        }
        // SAFETY: forwarded to the caller.
        let desc = unsafe { (self.0.symbol_map as *const SymbolMapDesc).read_unaligned() };
        // SAFETY: forwarded to the caller.
        unsafe { SymbolMap::at(&desc) }
    }

    /// The number of keys, those that have no text among them, see
    /// [`Symbols::has_text`].
    #[inline(always)]
    pub fn count(&self) -> u32 {
        self.0.count as u32
    }

    /// Whether threads add keys to the dictionary, see [`FLAG_SHARED`].
    #[inline(always)]
    pub fn is_shared(&self) -> bool {
        self.0.flags & FLAG_SHARED != 0
    }

    /// Whether `key`, one below the count, has a text. A key of a shared
    /// dictionary that no value has yet may have none and get one later.
    ///
    /// # Safety
    /// As for [`Symbols::text`].
    pub unsafe fn has_text(&self, key: i32) -> bool {
        // SAFETY: forwarded to the caller.
        !self.is_shared() || unsafe { self.directory() }.text_address(key) != 0
    }

    /// # Safety
    /// The dictionary is a shared one that lives.
    #[inline(always)]
    unsafe fn directory(&self) -> &Directory {
        // SAFETY: forwarded to the caller.
        unsafe { &*(self.0.offsets as *const Directory) }
    }

    /// The keys that Java found for the values of the lookup `id`, or none when it
    /// did not look: nothing is wrong then, and the texts tell as much.
    ///
    /// # Safety
    /// As for [`Symbols::text`].
    pub unsafe fn looked_up(&self, id: i64) -> KernelResult<Option<&[i32]>> {
        let Self(desc) = self;
        if desc.lookup_count <= 0 {
            return Ok(None);
        }
        // SAFETY: forwarded to the caller.
        let lookups = unsafe { array::<LookupDesc>(desc.lookups, desc.lookup_count) }?;
        match lookups.iter().find(|lookup| lookup.id == id) {
            // SAFETY: forwarded to the caller.
            Some(lookup) => unsafe { array::<i32>(lookup.keys, lookup.count) }.map(Some),
            None => Ok(None),
        }
    }

    /// What tells the dictionary from any other one that an execution reads: the files that it is
    /// in or else its identity, and its generation.
    pub fn name(&self) -> (u64, i64, i64) {
        let Self(desc) = self;
        if desc.flags & FLAG_FILES != 0 && desc.offsets != 0 {
            (desc.offsets, 0, desc.generation)
        } else {
            (0, desc.id, desc.generation)
        }
    }

    /// As [`Symbols::is_same`], for two dictionaries that one execution reads, which two drivers
    /// may have described.
    pub fn has_name_of(&self, other: &Self) -> bool {
        self.is_stable() && self.name() == other.name()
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

    /// Whether the text of `view`, which depends on no other text of the
    /// dictionary than that of `key`, lies in the dictionary.
    ///
    /// # Safety
    /// As for [`Symbols::text`].
    pub unsafe fn holds(&self, key: i32, view: &View) -> KernelResult<bool> {
        let (start, size) = if self.is_shared() {
            // SAFETY: forwarded to the caller.
            let text = unsafe { self.text(key) }?;
            (text.address(), text.len() as u64 * 2)
        } else {
            (self.0.values, self.0.values_size)
        };
        Ok(view.address().wrapping_sub(start) < size)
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
        if self.is_shared() {
            // SAFETY: forwarded to the caller.
            return unsafe { self.shared_text(key) };
        }
        if key as u32 >= self.count() {
            return Ok(View::NULL);
        }
        // SAFETY: the offsets hold one long per key.
        let offset = unsafe {
            (desc.offsets as *const u64)
                .add(key as usize)
                .read_unaligned()
        };
        let Some(start) = offset.checked_add(LEN_SIZE) else {
            return Err(outside(key, desc));
        };
        if start > desc.values_size {
            return Err(outside(key, desc));
        }
        let Some(len_address) = desc.values.checked_add(offset) else {
            return Err(outside(key, desc));
        };
        let Some(address) = desc.values.checked_add(start) else {
            return Err(outside(key, desc));
        };
        // SAFETY: the length lies in the values.
        let len = unsafe { (len_address as *const i32).read_unaligned() };
        if len < 0 {
            return Ok(View::NULL);
        }
        let bytes = len as u64 * 2;
        if bytes > desc.values_size - start || address.checked_add(bytes).is_none() {
            return Err(outside(key, desc));
        }
        // SAFETY: the units lie in the values.
        let units = unsafe { slice::from_raw_parts(address as *const [u8; 2], len as usize) };
        View::text::<Utf16>(units, false)
    }

    /// Writes the UTF-16 units of the texts of `keys`, `None` for one without a text. That of a
    /// key depends on three reads, each of which most likely misses the caches in a dictionary
    /// of many keys: so each asks for the memory of the next one for all keys first.
    ///
    /// # Safety
    /// As for [`Symbols::text`].
    pub unsafe fn units_of(&self, keys: &[u32], units: &mut [Option<&[u8]>]) -> KernelResult<()> {
        keys.iter().for_each(|&key| self.prefetch(key as i32));
        // SAFETY: forwarded to the caller, here and below.
        keys.iter()
            .for_each(|&key| unsafe { self.prefetch_text(key as i32) });
        for (&key, units) in keys.iter().zip(units) {
            let text = unsafe { self.text(key as i32) }?;
            *units = (!text.is_null()).then(|| Utf16::bytes(unsafe { text.units::<Utf16>() }));
        }
        Ok(())
    }

    /// Has the caches get the place of the text of `key`, which may be any number.
    #[inline(always)]
    pub fn prefetch(&self, key: i32) {
        if !self.is_shared() {
            prefetch_read((self.0.offsets as *const u64).wrapping_add(key as u32 as usize));
        }
    }

    /// Has the caches get the text of `key`, which may be any number.
    ///
    /// # Safety
    /// As for [`Symbols::text`].
    #[inline(always)]
    pub unsafe fn prefetch_text(&self, key: i32) {
        if key as u32 >= self.count() {
            return;
        }
        let address = if self.is_shared() {
            // SAFETY: forwarded to the caller.
            unsafe { self.directory() }.text_address(key)
        } else {
            // SAFETY: the offsets hold one long per key.
            let offset = unsafe {
                (self.0.offsets as *const u64)
                    .add(key as usize)
                    .read_unaligned()
            };
            self.0.values.wrapping_add(offset)
        };
        prefetch_read(address as *const u8);
    }

    /// # Safety
    /// The dictionary is a shared one that lives.
    #[inline(always)]
    unsafe fn shared_text(&self, key: i32) -> KernelResult<View> {
        // SAFETY: forwarded to the caller.
        let address = unsafe { self.directory() }.text_address(key);
        if address == 0 {
            return Ok(View::NULL);
        }
        // SAFETY: the directory leads to a length and as many units, which stay as
        // they are for as long as the dictionary lives.
        let units = unsafe {
            let len = (address as *const i32).read_unaligned();
            slice::from_raw_parts((address + LEN_SIZE) as *const [u8; 2], len as usize)
        };
        View::text::<Utf16>(units, false)
    }
}

/// The `count` values at `address`.
///
/// # Safety
/// They are there and stay as they are for `'a`, unless the address is 0.
unsafe fn array<'a, T>(address: u64, count: i64) -> KernelResult<&'a [T]> {
    let values = address as *const T;
    match usize::try_from(count) {
        Ok(0) => Ok(&[]),
        Ok(count)
            if !values.is_null()
                && values.is_aligned()
                && count.checked_mul(size_of::<T>()).is_some_and(|bytes| {
                    bytes <= isize::MAX as usize
                        && (address as usize).checked_add(bytes).is_some()
                        && address.checked_add(bytes as u64).is_some()
                }) =>
        {
            // SAFETY: forwarded to the caller.
            Ok(unsafe { slice::from_raw_parts(values, count) })
        }
        _ => Err(KernelError::invalid(format!(
            "no {count} values at {address}"
        ))),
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

/// The dictionaries of the SYMBOL results of a program that the states of an
/// execution share: one for each cast to SYMBOL.
pub struct Dictionaries {
    casts: AcVec<Cast>,
    /// For each root of the program its place in `casts`, if it has one.
    roots: AcVec<Option<u16>>,
}

struct Cast {
    instr: u16,
    dictionary: Arc<Dictionary, QdbAllocator>,
    /// Describes the dictionary to Java.
    desc: SymbolsDesc,
}

impl Dictionaries {
    /// The dictionaries of an execution of `program`, without a text, which take
    /// their memory from `allocator`.
    pub fn new(program: &Program, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut casts: AcVec<Cast> = AcVec::new_in(allocator.clone());
        for preparation in program.preparations() {
            if ops::interns(&program.instr(preparation.instr as usize)?.op) {
                let dictionary = Dictionary::new(allocator)?;
                let desc = SymbolsDesc::of(&dictionary);
                casts.push(Cast { instr: preparation.instr, dictionary, desc })?;
            }
        }
        let mut roots = AcVec::with_capacity_in(program.roots().len(), allocator.clone())?;
        for &root in program.roots() {
            let at = named(program, root)?;
            let cast = casts.iter().position(|cast| cast.instr == at);
            roots.push(cast.map(|cast| cast as u16))?;
        }
        Ok(Self { casts, roots })
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.casts.allocator()
    }

    /// Has the cast that computes root `root` take its keys from `dictionary`, which
    /// other programs may use too, so that they give a text the same key.
    pub fn give(
        &mut self,
        root: usize,
        dictionary: Arc<Dictionary, QdbAllocator>,
    ) -> KernelResult<()> {
        let cast = self.roots.get(root).copied().flatten();
        let cast = cast
            .and_then(|cast| self.casts.get_mut(cast as usize))
            .ok_or_else(|| KernelError::invalid(format!("root {root} is no cast to SYMBOL")))?;
        cast.desc = SymbolsDesc::of(&dictionary);
        cast.dictionary = dictionary;
        Ok(())
    }

    /// The dictionary of the instruction `instr`, a cast to SYMBOL.
    pub fn of_cast(&self, instr: u16) -> Option<&Arc<Dictionary, QdbAllocator>> {
        let cast = self.casts.iter().find(|cast| cast.instr == instr)?;
        Some(&cast.dictionary)
    }

    /// The description of the dictionary of root `root`, which stays where it is;
    /// none for a root whose values have no dictionary here.
    pub fn of_root(&self, root: usize) -> Option<&SymbolsDesc> {
        let cast = (*self.roots.get(root)?)?;
        self.casts.get(cast as usize).map(|cast| &cast.desc)
    }
}

/// The instruction that computes the value of `instr`: that instruction, or the one
/// it names.
fn named(program: &Program, mut instr: u16) -> KernelResult<u16> {
    loop {
        let at = program.instr(instr as usize)?;
        let args = program.args(at);
        // both lead to instructions before them
        instr = match (at.op, args) {
            (Op::Ref, &[value]) => value,
            (Op::Let, &[_, body]) => body,
            _ => return Ok(instr),
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::dictionary::Interner;
    use crate::kernel::expr::view::Encoding;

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
    fn a_shared_dictionary_reads_as_one_in_one_piece() {
        let tas = TestAllocatorState::new();
        let dictionary = Dictionary::new(&tas.allocator()).unwrap();
        let mut interner = Interner::new(dictionary.clone());
        let desc = SymbolsDesc::of(&dictionary);
        // SAFETY: the descriptor and the dictionary live.
        let at = || {
            unsafe { Symbols::at(&raw const desc as u64) }
                .unwrap()
                .unwrap()
        };
        assert_eq!(at().count(), 0);
        assert!(at().is_unique() && at().is_stable() && at().is_shared());
        let texts: Vec<Vec<u16>> = (0..1_100)
            .map(|i| format!("text {i}").encode_utf16().collect())
            .chain([vec![], vec![0], vec![0, 0], vec![0xD83D]])
            .collect();
        for (key, text) in texts.iter().enumerate() {
            // SAFETY: the text lives.
            let bytes = Utf16::bytes(unsafe { view(text).units::<Utf16>() });
            assert_eq!(interner.intern(bytes).unwrap(), key as i32);
        }
        let symbols = at();
        assert_eq!(symbols, Symbols::of(&dictionary));
        assert!(symbols.count() as usize >= texts.len());
        for (key, text) in texts.iter().enumerate() {
            // SAFETY: the dictionary lives.
            unsafe {
                let found = symbols.text(key as i32).unwrap();
                assert!(symbols.has_text(key as i32));
                assert_eq!(&units(found), text);
                assert_eq!(symbols.holds(key as i32, &found).unwrap(), !text.is_empty());
                assert!(!symbols.holds(key as i32, &view(text)).unwrap());
            }
        }
        // the keys that the thread took and did not give
        for key in texts.len() as i32..symbols.count() as i32 {
            // SAFETY: the dictionary lives.
            unsafe {
                assert!(!symbols.has_text(key) && symbols.text(key).unwrap().is_null());
            }
        }
        for key in [-1, -2, i32::MIN, symbols.count() as i32, i32::MAX] {
            // SAFETY: the dictionary lives.
            assert!(unsafe { symbols.text(key) }.unwrap().is_null(), "{key}");
        }
        let other = Dictionary::new(&tas.allocator()).unwrap();
        assert!(!Symbols::of(&other).is_same(&symbols) && at().is_same(&symbols));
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
            SymbolsDesc { flags: FLAG_SHARED, ..desc },
        ] {
            assert!(Symbols::new(invalid).is_err());
        }
    }

    #[test]
    fn rejects_misaligned_shared_directory_and_overflowing_arrays() {
        // 1. Misaligned or null shared Directory in Symbols::at
        let bad_shared_null = SymbolsDesc {
            flags: FLAG_SHARED,
            offsets: 0,
            ..SymbolsDesc::default()
        };
        assert!(unsafe { Symbols::at(&raw const bad_shared_null as u64) }.is_err());

        let aligned_buf = [0u64; 8];
        let misaligned_ptr = (aligned_buf.as_ptr() as u64) + 1;
        let bad_shared_misaligned = SymbolsDesc {
            flags: FLAG_SHARED,
            offsets: misaligned_ptr,
            ..SymbolsDesc::default()
        };
        assert!(unsafe { Symbols::at(&raw const bad_shared_misaligned as u64) }.is_err());

        // 2. array<T> with count * size_of::<T>() > isize::MAX or address wraparound
        let dummy = [0u64; 2];
        let dummy_addr = dummy.as_ptr() as u64;
        assert!(unsafe { array::<u64>(dummy_addr, (isize::MAX as i64 / 8) + 1) }.is_err());
        assert!(unsafe { array::<u64>(u64::MAX - 7, 2) }.is_err());

        // 3. Symbols::text address wraparound (`desc.values + offset` overflows u64)
        let offsets = [16u64];
        let wrap_desc = SymbolsDesc {
            offsets: offsets.as_ptr() as u64,
            values: u64::MAX - 8,
            values_size: 100,
            count: 1,
            ..SymbolsDesc::default()
        };
        let symbols = Symbols::new(wrap_desc).unwrap();
        assert!(unsafe { symbols.text(0) }.is_err());
    }
}
