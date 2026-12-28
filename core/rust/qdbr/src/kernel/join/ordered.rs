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

//! The table of a build as a list of rows per key, for the joins of
//! [`crate::kernel::time`], which put the rows of each key in time order and search them
//! by time instead of pairing all of them.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::join::build::Build;
use crate::kernel::join::found::Firsts;
use crate::kernel::join::index::Index;
use crate::kernel::join::spec::{JoinSpec, StoredField};
use crate::kernel::join::table::Table;
use crate::kernel::key_columns::{
    with_word, KeyForm, KeyReader, KeyShape, Keys, StoredWord, SymbolKeys,
};
use crate::kernel::row_store::{FailedCells, RowLayout};
use crate::kernel::simd::Tier;
use std::hint::select_unpredictable;

/// The rows of a key that are compared one after the other before a search gallops.
const NEAR_ROWS: usize = 8;
/// The keys that are compared with those of their heads at a time.
const COMPARED: usize = 256;

impl JoinSpec {
    pub fn keys(&self) -> &KeyShape {
        &self.keys
    }

    pub fn layout(&self) -> &RowLayout {
        &self.layout
    }

    /// The values of the output, by their index in the layout.
    pub fn inline_output(&self, allocator: &QdbAllocator) -> KernelResult<AcVec<u32>> {
        let mut fields = AcVec::with_capacity_in(self.output.len(), allocator.clone())?;
        for &field in self.output.iter() {
            match field {
                StoredField::Inline(index) => fields.push(index)?,
                StoredField::Linked(_) => {
                    return Err(KernelError::invalid(
                        "ordered join requires inline build columns",
                    ));
                }
            }
        }
        Ok(fields)
    }
}

impl Build {
    /// The table by key, once every round ended.
    pub fn by_key<'a>(&'a self, spec: &'a JoinSpec) -> KernelResult<ByKey<'a>> {
        if spec.values.is_some() {
            return Err(KernelError::invalid(
                "ordered join requires inline build columns",
            ));
        }
        Ok(ByKey { spec, id: self.id, table: self.table()? })
    }
}

/// The rows of a table, those of one key back to back. The first of them is the head of
/// the key.
#[derive(Copy, Clone)]
pub struct ByKey<'a> {
    spec: &'a JoinSpec,
    id: u64,
    table: &'a Table,
}

/// Memory of a driver for [`ByKey::find`] when comparing hashed keys.
struct Compared {
    at: [u32; COMPARED],
    heads: [u64; COMPARED],
    is_equal: [bool; COMPARED],
}

impl Default for Compared {
    fn default() -> Self {
        Self {
            at: [0; COMPARED],
            heads: [0; COMPARED],
            is_equal: [false; COMPARED],
        }
    }
}

impl<'a> ByKey<'a> {
    /// Tells the table from every other one of the process.
    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn rows(&self) -> usize {
        self.table.rows
    }

    /// Whether the table is larger than the caches near a core.
    pub fn is_large(&self) -> bool {
        self.table.is_large
    }

    /// The row whose values are all NULL.
    pub fn null_row(&self) -> u64 {
        self.table.null_row()
    }

    /// The dictionary of each value of a row, by its index in the layout.
    pub fn symbols(&self) -> &'a [u64] {
        &self.table.symbols
    }

    /// The values that failed, by the row that the build gave them.
    pub fn failed(&self) -> &'a FailedCells {
        &self.table.failed
    }

    /// The first row and the number of rows of each partition that has any. The join keeps
    /// no row whose key equals none.
    pub fn partitions(&self) -> impl Iterator<Item = (u64, usize)> + 'a {
        self.table
            .runs
            .iter()
            .map(|run| (run.start as u64, run.rows))
    }

    /// How many of the `rows` rows from `row` on have its word: those of its key, unless
    /// [`ByKey::has_collisions`].
    ///
    /// # Safety
    /// `rows` rows of the table lie from `row` on, at least one.
    pub unsafe fn same_word(&self, row: u64, rows: usize) -> usize {
        let stride = self.spec.layout.stride();
        with_word!(self.spec.keys.form(), W => {
            // SAFETY: the row and the positions below `rows` are rows of the table.
            let word = unsafe { W::read(row) };
            let is_same = |at: usize| unsafe { W::read(row + (at * stride) as u64) } == word;
            let near = rows.min(NEAR_ROWS);
            if let Some(end) = (1..near).find(|&at| !is_same(at)) {
                return end;
            }
            // the rows of a word lie back to back, so the test holds up to a point
            let (mut low, mut step) = (near, NEAR_ROWS);
            while low + step <= rows && is_same(low + step - 1) {
                low += step;
                step *= 2;
            }
            let mut high = rows.min(low + step);
            while low < high {
                let middle = low + (high - low) / 2;
                if is_same(middle) {
                    low = middle + 1;
                } else {
                    high = middle;
                }
            }
            low
        })
    }

    /// Whether two different keys have the same word.
    pub fn has_collisions(&self) -> bool {
        self.table.has_collisions
    }

    /// Whether two rows with the same word have the same key.
    ///
    /// # Safety
    /// Both are rows of the table.
    pub unsafe fn has_same_key(&self, a: u64, b: u64) -> KernelResult<bool> {
        // SAFETY: forwarded to the caller.
        unsafe { self.spec.has_same_key(a, b) }
    }

    /// Writes the head of the key of each row of a probing batch to `heads`, 0 without
    /// one, and returns the error of the first key that failed. `count_of` tells the number
    /// of rows of a head, behind which another key with the same word may follow.
    ///
    /// # Safety
    /// As for [`KeyReader::read`]. The rows of the table do not change.
    pub unsafe fn find(
        &self,
        keys: &mut KeyReader,
        columns: &[ColumnDesc],
        count_of: impl Fn(u64) -> usize,
        tier: Tier,
        heads: &mut [u64],
    ) -> KernelResult<Option<CellError>> {
        let Self { spec, table, .. } = self;
        let rows = heads.len();
        let symbols = SymbolKeys::Indexed(&table.key_symbols);
        // SAFETY: forwarded to the caller.
        let failure =
            unsafe { keys.read(&spec.keys, columns, &spec.probe_keys, rows, symbols, tier) }?;
        let (index, is_large) = (&table.index, table.is_large);
        if matches!(index, Index::Hashed(_)) {
            keys.hash(tier)?;
        }
        let stride = spec.layout.stride();
        let (words, hashes) = (keys.words(), keys.hashes());
        with_word!(spec.keys.form(), W => {
            // SAFETY: the table is built.
            unsafe {
                index.search::<W, _>(tier, words, hashes, stride, is_large, Firsts(heads))
            }?;
        });
        if let Some(unequal) = keys.unequal() {
            for (head, &is_unequal) in heads.iter_mut().zip(unequal) {
                *head = select_unpredictable(is_unequal, 0, *head);
            }
        }
        if spec.keys.form() == KeyForm::Hash {
            let mut room = Compared::default();
            let mut first = 0;
            for heads in heads.chunks_mut(COMPARED) {
                // SAFETY: forwarded to the caller.
                unsafe { self.compare(keys, &count_of, tier, &mut room, first, heads) }?;
                first += COMPARED;
            }
        }
        Ok(failure)
    }

    /// Moves each of `heads` whose key differs from that of its row, which count from
    /// `first` on, to the next key with the same hash, until they agree or there is none.
    ///
    /// # Safety
    /// As for [`ByKey::find`], which read `keys`.
    unsafe fn compare(
        &self,
        keys: &KeyReader,
        count_of: &impl Fn(u64) -> usize,
        tier: Tier,
        room: &mut Compared,
        first: usize,
        heads: &mut [u64],
    ) -> KernelResult<()> {
        let stride = self.spec.layout.stride();
        let Compared { at, heads: found, is_equal } = room;
        let mut len = 0;
        for (row, &head) in heads.iter().enumerate().take(COMPARED) {
            at[len] = (first + row) as u32;
            found[len] = head;
            len += (head != 0) as usize;
        }
        while len > 0 {
            is_equal[..len].fill(true);
            let (rows, equal) = (&found[..len], &mut is_equal[..len]);
            // SAFETY: the heads are rows of the table.
            unsafe {
                if self.table.is_large {
                    keys.compare_far(&self.spec.layout, tier, &at[..len], rows, equal)
                } else {
                    keys.compare(&self.spec.layout, tier, &at[..len], rows, equal)
                }
            }?;
            let mut left = 0;
            for i in 0..len {
                if is_equal[i] {
                    continue;
                }
                let (row, head) = (at[i], found[i]);
                let next = head + (count_of(head) * stride) as u64;
                // SAFETY: a row follows the last one of each partition.
                let next = unsafe {
                    if u64::read(next) == u64::read(head) {
                        next
                    } else {
                        0
                    }
                };
                if let Some(target) = heads.get_mut(row as usize - first) {
                    *target = next;
                }
                at[left] = row;
                found[left] = next;
                left += (next != 0) as usize;
            }
            len = left;
        }
        Ok(())
    }
}
