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

//! The table of a join: the build rows, and the index that finds them.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::join::by_symbol::BySymbol;
use crate::kernel::join::collect::Source;
use crate::kernel::join::fold::Fold;
use crate::kernel::join::found::Firsts;
use crate::kernel::join::index::Index;
use crate::kernel::join::numbers::RowNumbers;
use crate::kernel::join::spec::{Extension, JoinSpec};
use crate::kernel::key_columns::{
    with_word, BuildSymbols, KeyReader, StoredWord, SymbolKeys, Translator,
};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::{Block, FailedCells, RowRun};
use crate::kernel::simd::Tier;
use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicBool, Ordering};

/// The build rows without a match that one read covers.
const UNIT_ROWS: usize = 1 << 16;

/// The key whose values are all NULL.
#[derive(Copy, Clone, Debug, Default)]
pub struct NullKey {
    pub word: u64,
    /// The first build row with this word, or 0.
    pub first: u64,
    /// Exclusive end address of the contiguous run of build rows with this word, or 0.
    pub end: u64,
}

/// Table state present only for wide builds (`JoinSpec::values.is_some()`).
pub struct LinkedTable {
    /// The linked payload row that `Table::null_row` points at, kept alive by `Table`.
    _null_values: Block,
    /// The dictionary of each value of a linked payload row, by its index in `spec.values.layout`.
    pub symbols: AcVec<u64>,
    /// The failed values of linked payload rows, sorted.
    pub failed: FailedCells,
}

impl Renew for LinkedTable {
    fn renew(&mut self, excess: &mut Excess) {
        self.symbols.renew(excess);
        self.failed.renew(excess);
    }
}

/// The table, which any number of probes read at once.
pub struct Table {
    pub index: Index,
    /// The rows of the build side, of which a table that folds keeps fewer, and a set of keys
    /// none.
    pub rows: usize,
    /// Whether index and rows are larger than the caches.
    pub is_large: bool,
    /// Which rows of a key the table keeps, or `None` for all.
    pub fold: Option<Fold>,
    /// The row that a kept row of the other side without a match reads.
    pub null_row: Block,
    /// The dictionary of each value of an entry row, by its index in `spec.layout`.
    pub symbols: AcVec<u64>,
    /// The symbols of each key column by text, for one that is a SYMBOL.
    pub key_symbols: AcVec<Option<Translator<BuildSymbols>>>,
    /// The rows by the symbols of the probing side, for a key of one SYMBOL column.
    pub by_symbol: BySymbol,
    /// The kept rows, those whose key equals none included.
    pub runs: AcVec<RowRun>,
    /// The rows that the join may return without a match, cut for the threads that read
    /// them.
    pub units: AcVec<RowRun>,
    /// The failed values of entry rows, sorted.
    pub failed: FailedCells,
    /// Present only for wide builds (`JoinSpec::values.is_some()`).
    pub values: Option<Box<LinkedTable, QdbAllocator>>,
    /// Whether no key has two rows.
    pub is_unique: bool,
    /// Whether two different keys have the same hash, and so the same word.
    pub has_collisions: bool,
    /// The numbers of the rows, when each stands for the values that the join defers.
    pub numbers: Option<RowNumbers>,
    /// Whether the output has these values and no number, whatever `numbers` says, see
    /// [`Build::drop_row_numbers`](crate::kernel::join::Build::drop_row_numbers).
    pub is_unnumbered: AtomicBool,
    /// For a join that extends its rows by the residual.
    pub null_key: NullKey,
    /// Whether a probing row passed a residual that reads the probing side alone, which
    /// matches every build row with a NULL key.
    pub is_null_key_matched: AtomicBool,
    /// The memory of the rows, and the texts and errors that they point at.
    pub blocks: AcVec<UnsafeCell<Block>>,
    pub sources: AcVec<UnsafeCell<Source>>,
}

// SAFETY: the raw pointers of the parts lead into memory that the table owns, or that its
// caller keeps. Once it is complete, only the marks of its rows change, through atomics.
unsafe impl Send for Table {}
// SAFETY: as above.
unsafe impl Sync for Table {}

impl Renew for Table {
    fn renew(&mut self, excess: &mut Excess) {
        self.index = Index::none(self.units.allocator());
        self.rows = 0;
        self.is_large = false;
        self.fold = None;
        self.symbols.renew(excess);
        self.key_symbols.renew(excess);
        self.by_symbol.renew(excess);
        self.runs.renew(excess);
        self.units.renew(excess);
        self.failed.renew(excess);
        if let Some(values) = &mut self.values {
            values.renew(excess);
        }
        self.is_unique = true;
        self.has_collisions = false;
        self.numbers = None;
        self.is_unnumbered = AtomicBool::new(false);
        self.null_key = NullKey::default();
        self.is_null_key_matched = AtomicBool::new(false);
        self.blocks.clear();
        if excess.takes(self.blocks.capacity() * size_of::<UnsafeCell<Block>>()) {
            self.blocks = AcVec::new_in(self.units.allocator().clone());
        }
        self.sources.clear();
        if excess.takes(self.sources.capacity() * size_of::<UnsafeCell<Source>>()) {
            self.sources = AcVec::new_in(self.units.allocator().clone());
        }
    }
}

impl Table {
    /// A table without a row.
    pub fn new(spec: &JoinSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let (values, null_values_addr) = if spec.values.is_some() {
            let block = null_values(spec, allocator)?;
            let addr = block.ptr() as u64;
            let linked = Box::try_new_in(
                LinkedTable {
                    _null_values: block,
                    symbols: AcVec::new_in(allocator.clone()),
                    failed: FailedCells::new(allocator),
                },
                allocator.clone(),
            )?;
            (Some(linked), addr)
        } else {
            (None, 0)
        };
        let null_row = null_row(spec, null_values_addr, allocator)?;
        Ok(Self {
            index: Index::none(allocator),
            rows: 0,
            is_large: false,
            fold: None,
            null_row,
            symbols: AcVec::new_in(allocator.clone()),
            key_symbols: AcVec::new_in(allocator.clone()),
            by_symbol: BySymbol::new(allocator),
            runs: AcVec::new_in(allocator.clone()),
            units: AcVec::new_in(allocator.clone()),
            failed: FailedCells::new(allocator),
            values,
            is_unique: true,
            has_collisions: false,
            numbers: None,
            is_unnumbered: AtomicBool::new(false),
            null_key: NullKey::default(),
            is_null_key_matched: AtomicBool::new(false),
            blocks: AcVec::new_in(allocator.clone()),
            sources: AcVec::new_in(allocator.clone()),
        })
    }

    /// The address of the row that a kept row of the other side without a match reads.
    pub fn null_row(&self) -> u64 {
        self.null_row.ptr() as u64
    }

    /// Whether no two rows have equal keys.
    pub fn has_unique_keys(&self) -> bool {
        self.is_unique && !self.has_collisions
    }

    /// The numbers that the output has for the rows, or `None` when it has their values.
    pub fn returned_numbers(&self) -> Option<RowNumbers> {
        self.numbers
            .filter(|_| !self.is_unnumbered.load(Ordering::Relaxed))
    }

    /// Shared view of `sources` when no `free_part` runs concurrently.
    ///
    /// # Safety
    /// No thread mutates `self.sources` concurrently.
    pub unsafe fn sources_slice(&self) -> &[Source] {
        // SAFETY: `UnsafeCell<Source>` is `#[repr(transparent)]`; caller guarantees no concurrent writes.
        unsafe {
            std::slice::from_raw_parts(self.sources.as_ptr().cast::<Source>(), self.sources.len())
        }
    }

    /// Exclusive view of `sources`.
    pub fn sources_slice_mut(&mut self) -> &mut [Source] {
        // SAFETY: `&mut self` guarantees exclusive access and `UnsafeCell<Source>` is `#[repr(transparent)]`.
        unsafe {
            std::slice::from_raw_parts_mut(
                self.sources.as_mut_ptr().cast::<Source>(),
                self.sources.len(),
            )
        }
    }

    /// Makes the table ready for probes once all of its rows are at their place.
    pub fn complete(&mut self, spec: &JoinSpec) -> KernelResult<()> {
        for source in self.sources.iter_mut() {
            let source = source.get_mut();
            self.failed.append(&source.apart_failed)?;
            if let (Some(table_values), Some(source_values)) = (&mut self.values, &source.values) {
                table_values.failed.append(&source_values.failed)?;
            }
        }
        self.failed.sort();
        if let Some(table_values) = &mut self.values {
            table_values.failed.sort();
        }
        let stride = spec.layout.stride();
        if spec.extension == Extension::ByKeys {
            // only a join that marks its rows returns them once the probes ended
            for &run in self.runs.iter().filter(|_| spec.mark.is_some()) {
                add_units(&mut self.units, run, stride)?;
            }
        } else {
            // only the rows of the NULL key can be extended
            let (word, run) = self.find_null_key(spec)?;
            self.null_key = match run {
                Some(run) => {
                    let first = run.start as u64;
                    let end = first + (run.rows * stride) as u64;
                    add_units(&mut self.units, run, stride)?;
                    NullKey { word, first, end }
                }
                None => NullKey { word, first: 0, end: 0 },
            };
        }
        Ok(())
    }

    /// The word of the key whose values are all NULL, and the rows with this word, if there
    /// are any. With collisions these include some of other keys.
    pub(super) fn find_null_key(&self, spec: &JoinSpec) -> KernelResult<(u64, Option<RowRun>)> {
        let allocator = self.units.allocator();
        let mut columns = AcVec::new_in(allocator.clone());
        for (key, &at) in spec.keys.columns().iter().zip(spec.build_keys.iter()) {
            let count = columns.len().max(at as usize + 1);
            columns.resize(count, ColumnDesc::default())?;
            if let Some(column) = columns.get_mut(at as usize) {
                column.ty = key.ty.code();
            }
        }
        let mut reader = KeyReader::new(&spec.keys, allocator)?;
        let (keys, symbols, tier) = (&spec.build_keys, SymbolKeys::Own, Tier::detect());
        // SAFETY: a column of the layout ABSENT reads no memory.
        unsafe { reader.read(&spec.keys, &columns, keys, 1, symbols, tier) }?;
        reader.hash(tier)?;
        let stride = spec.layout.stride();
        let (words, hashes) = (reader.words(), reader.hashes());
        let word = words.first().copied().unwrap_or(0);
        let mut first = [0];
        let rows = with_word!(spec.keys.form(), W => {
            // SAFETY: every row is at its place, and the NULL row has the layout of the others.
            unsafe {
                self.index
                    .search::<W, _>(tier, words, hashes, stride, false, Firsts(&mut first))?;
                let end_of = |run: &RowRun| run.start as u64 + (run.rows * stride) as u64;
                let run = self
                    .runs
                    .iter()
                    .find(|run| (run.start as u64..end_of(run)).contains(&first[0]));
                // without collisions the one key with this word may be another
                let is_other = |row: u64| -> KernelResult<bool> {
                    Ok(!self.has_collisions && !spec.has_same_key(self.null_row(), row)?)
                };
                match run {
                    None => return Ok((word, None)),
                    Some(_) if is_other(first[0])? => return Ok((word, None)),
                    Some(run) => count_same::<W>(first[0], end_of(run), stride),
                }
            }
        });
        Ok((word, Some(RowRun { start: first[0] as *const u8, rows })))
    }
}

/// The NULL payload row that `null_row` links to for wide builds, or an empty block.
fn null_values(spec: &JoinSpec, allocator: &QdbAllocator) -> KernelResult<Block> {
    let Some(values) = &spec.values else {
        return Ok(Block::empty(allocator));
    };
    let stride = values.layout.stride();
    let block = Block::zeroed(stride, allocator)?;
    // SAFETY: `block` holds `stride` bytes owned exclusively here.
    unsafe {
        values
            .layout
            .write_nulls(std::slice::from_raw_parts_mut(block.ptr(), stride))?;
    }
    Ok(block)
}

/// The row that a kept row of the other side without a match reads, and one whose word ends
/// a walk from it.
fn null_row(spec: &JoinSpec, null_values: u64, allocator: &QdbAllocator) -> KernelResult<Block> {
    let stride = spec.layout.stride();
    let bytes = 2 * stride;
    let null_row = Block::zeroed(bytes, allocator)?;
    let start = null_row.ptr() as u64;
    let end = start.wrapping_add(bytes as u64);
    if start >> 48 != 0 || end >> 48 != 0 {
        return Err(crate::kernel::error::KernelError::invalid(
            "an address of more than 48 bits",
        ));
    }
    // SAFETY: the block has room for two rows, which nothing else reads or writes yet.
    unsafe {
        spec.layout
            .write_nulls(std::slice::from_raw_parts_mut(null_row.ptr(), stride))?;
        if let Some(count) = spec.count {
            // a kept row without a match counts once
            (null_row.ptr().add(count) as *mut u64).write_unaligned(1);
        }
        if let Some(values) = &spec.values {
            (null_row.ptr().add(values.link) as *mut u64).write_unaligned(null_values);
        }
        with_word!(spec.keys.form(), W => {
            let word = W::read(null_row.ptr() as u64).word();
            (null_row.ptr().add(stride) as *mut W).write_unaligned(W::of(!word));
        });
    }
    Ok(null_row)
}

/// Cuts `run` into units.
fn add_units(units: &mut AcVec<RowRun>, run: RowRun, stride: usize) -> KernelResult<()> {
    for first in (0..run.rows).step_by(UNIT_ROWS) {
        units.push(RowRun {
            start: (run.start as usize + first * stride) as *const u8,
            rows: UNIT_ROWS.min(run.rows - first),
        })?;
    }
    Ok(())
}

/// The number of rows from `first` on that have its word. They lie together before `end`,
/// and may be most of the table, so the search does not walk over them.
///
/// # Safety
/// The rows from `first` to `end`, `stride` bytes apart, start with a `W`.
unsafe fn count_same<W: StoredWord>(first: u64, end: u64, stride: usize) -> usize {
    let rows = (end - first) as usize / stride;
    let is_same = |at: usize| {
        // SAFETY: the row lies before the end (caller).
        at < rows && unsafe { W::read(first + (at * stride) as u64) == W::read(first) }
    };
    // the row `last` has the word, and the one `step` rows behind it will not have it
    let (mut last, mut step) = (0, 1);
    while is_same(last + step) {
        last += step;
        step *= 2;
    }
    while step > 1 {
        step /= 2;
        if is_same(last + step) {
            last += step;
        }
    }
    last + 1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_of_a_word_are_counted_without_a_walk() {
        for same in 1..70 {
            for others in [0, 1, 2, 40] {
                let word = |at| if at < same { 7u64 } else { 100 + at as u64 };
                let rows: Vec<[u64; 2]> = (0..same + others).map(|at| [word(at), 0]).collect();
                let first = rows.as_ptr() as u64;
                // SAFETY: the rows are two words each.
                let count = unsafe { count_same::<u64>(first, first + 16 * rows.len() as u64, 16) };
                assert_eq!(count, same);
            }
        }
    }
}
