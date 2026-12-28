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

//! The keys that a driver looks for in one table or more, by number.
//!
//! The searches of a HORIZON JOIN in tables whose keys come from the same left columns share
//! the numbers: the driver reads the keys of a left batch once, and has the texts of a key in
//! memory once.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::pieces::column_from;
use crate::kernel::expr::types::SqlType;
use crate::kernel::key_columns::{KeyPart, KeyReader, KeyShape, SymbolKeys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::lists::{copied, renew_all, Excess, Renew};
use crate::kernel::simd::Tier;
use crate::kernel::time::table::frames::Table;

/// The rows whose keys a driver reads at once. With more of them it is no faster, and takes
/// memory for as many values, words and hashes.
pub(super) const READ_ROWS: usize = 512;

/// The keys that a driver has notes for before it thinks about starting over, which frees the
/// memory of keys that do not come again, as the ids of orders.
const MIN_FORGOTTEN: usize = if cfg!(test) { 1 << 10 } else { 1 << 20 };

/// The bytes that the query may take for each key that a driver has notes for. With more keys
/// the driver starts over, however far it reads for them.
const LIMIT_PER_KEY: usize = 1 << 10;

/// The rows per left row that a driver reads again, at most, because it started over.
const MAX_READ_AGAIN: u64 = 4;

/// The key of a table as the plan of its join knows it.
pub struct TableKeySpec {
    /// `None` without a key.
    shape: Option<KeyShape>,
    /// The columns of a left batch with the key.
    left: AcVec<u32>,
    /// The numbers of the key columns: 0, 1 and so on.
    order: AcVec<u32>,
}

impl TableKeySpec {
    pub fn new(parts: &[KeyPart], left: &[u32], allocator: &QdbAllocator) -> KernelResult<Self> {
        let shape = (!parts.is_empty()).then(|| KeyShape::new(parts, allocator));
        let mut order = AcVec::with_capacity_in(parts.len(), allocator.clone())?;
        order.extend(0..parts.len() as u32)?;
        Ok(Self {
            shape: shape.transpose()?,
            left: copied(left, allocator)?,
            order,
        })
    }

    pub fn parts(&self) -> &[KeyPart] {
        self.shape.as_ref().map_or(&[], KeyShape::columns)
    }

    pub fn left(&self) -> &[u32] {
        &self.left
    }

    /// Whether searches with either key can share their [`SearchKeys`]: it has the same values
    /// for a left row. The key of a SYMBOL is that of the dictionary of its table.
    pub fn is_shared_with(&self, other: &Self) -> bool {
        let is_same = |(own, other): (&KeyPart, &KeyPart)| {
            own.ty == other.ty
                && own.is_null_equal == other.is_null_equal
                && own.ty != SqlType::SYMBOL
        };
        self.left[..] == other.left[..] && self.parts().iter().zip(other.parts()).all(is_same)
    }
}

/// The keys of both sides.
struct Keys {
    map: KeyMap,
    /// Reads the keys of either side, which get their numbers at once.
    reader: KeyReader,
}

impl Renew for Keys {
    fn renew(&mut self, excess: &mut Excess) {
        renew_all(&mut [&mut self.map, &mut self.reader], excess);
    }
}

/// What one driver knows of the keys of its searches.
pub struct SearchKeys {
    /// `None` without a key: each row has the number 0.
    keys: Option<Box<Keys, QdbAllocator>>,
    /// The number of the key of each row of the left batch.
    left: AcVec<u32>,
    /// The key columns of the rows that the driver reads.
    columns: AcVec<ColumnDesc>,
    /// The left rows since the driver last thought about starting over, and the keys with which it
    /// does so again.
    left_rows: u64,
    most: usize,
    tier: Tier,
}

impl Renew for SearchKeys {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { keys, left, columns, left_rows, most, tier: _ } = self;
        (*left_rows, *most) = (0, MIN_FORGOTTEN);
        renew_all(&mut [keys, left, columns], excess);
    }
}

impl SearchKeys {
    pub fn new(spec: &TableKeySpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let tier = Tier::detect();
        let keys = spec
            .shape
            .as_ref()
            .map(|shape| {
                let map = KeyMap::new(shape, tier, allocator)?;
                let own = Keys { map, reader: KeyReader::new(shape, allocator)? };
                Ok::<_, KernelError>(Box::try_new_in(own, allocator.clone())?)
            })
            .transpose()?;
        Ok(Self {
            keys,
            left: AcVec::new_in(allocator.clone()),
            columns: AcVec::new_in(allocator.clone()),
            left_rows: 0,
            most: MIN_FORGOTTEN,
            tier,
        })
    }

    /// Reads the keys of a left batch that looks for rows of `table`, and returns the error of
    /// its first row whose key failed. The rows before that one have their numbers. A key that has
    /// none yet gets it when `is_learning`.
    ///
    /// # Safety
    /// As for [`KeyReader::read`].
    pub unsafe fn read_left(
        &mut self,
        spec: &TableKeySpec,
        table: &Table,
        columns: &[ColumnDesc],
        rows: usize,
        is_learning: bool,
    ) -> KernelResult<Option<CellError>> {
        self.left_rows += rows as u64;
        self.left.clear();
        self.left.resize(rows, 0)?;
        let Self { keys, left, columns: own, tier, .. } = self;
        let (Some(keys), Some(shape)) = (keys, &spec.shape) else {
            return Ok(None);
        };
        let Keys { map, reader } = &mut **keys;
        for (at, numbers) in left.chunks_mut(READ_ROWS).enumerate() {
            let first = at * READ_ROWS;
            own.clear();
            for &column in spec.left.iter() {
                let column = columns.get(column as usize);
                let column =
                    column.ok_or_else(|| KernelError::invalid("a key without its column"))?;
                own.push(column_from(column, first)?)?;
            }
            let mut read = |rows| {
                let symbols = SymbolKeys::Mapped(table.symbols());
                // SAFETY: forwarded to the caller, here and below.
                unsafe { reader.read(shape, own, &spec.order, rows, symbols, *tier) }
            };
            let failure = read(numbers.len())?;
            let rows = failure.map_or(numbers.len(), |error| error.row as usize);
            if failure.is_some() {
                read(rows)?;
            }
            unsafe { number(map, reader, is_learning, &mut numbers[..rows]) }?;
            if let Some(error) = failure {
                let row = first as u32 + error.row;
                return Ok(Some(CellError { row, ..error }));
            }
        }
        Ok(None)
    }

    /// The number of the key of each row of the left batch, or
    /// [`NO_NUMBER`](crate::kernel::key_map::NO_NUMBER) for a key that equals none.
    pub fn left(&self) -> &[u32] {
        &self.left
    }

    /// Writes the numbers of the keys in the first rows of `columns`, the key columns of a
    /// frame, to `numbers`. One that has none yet gets it when `is_learning`.
    ///
    /// # Safety
    /// As for [`KeyReader::read`].
    pub unsafe fn read_frame(
        &mut self,
        spec: &TableKeySpec,
        columns: &[ColumnDesc],
        is_learning: bool,
        numbers: &mut [u32],
    ) -> KernelResult<()> {
        let (Some(keys), Some(shape)) = (&mut self.keys, &spec.shape) else {
            numbers.fill(0);
            return Ok(());
        };
        let Keys { map, reader } = &mut **keys;
        let (own, rows, symbols) = (&spec.order, numbers.len(), SymbolKeys::Own);
        // SAFETY: forwarded to the caller, here and below.
        let failure = unsafe { reader.read(shape, columns, own, rows, symbols, self.tier) }?;
        if failure.is_some() {
            return Err(KernelError::invalid("a key of a table that failed"));
        }
        unsafe { number(map, reader, is_learning, numbers) }
    }

    /// How many keys have a number.
    pub fn count(&self) -> usize {
        self.keys.as_ref().map_or(1, |keys| keys.map.len())
    }

    /// The number of keys that the query has the memory for.
    fn limit(&self) -> usize {
        let limit = self.left.allocator().query_limit();
        limit.map_or(usize::MAX, |limit| limit / LIMIT_PER_KEY)
    }

    /// Whether the query has no memory for more keys.
    pub fn is_full(&self) -> bool {
        self.count() > self.limit()
    }

    /// Starts over when there are many keys, and returns whether it did: then all searches
    /// forget what they know, too. Unless the driver had to read far for the keys: then it would
    /// do so again, and keeps twice as many while the query has the memory for them.
    /// `rows_again` are the rows that a search would read again.
    pub fn forget(&mut self, rows_again: u64) -> bool {
        let (keys, limit) = (self.count(), self.limit());
        if keys <= self.most.min(limit) {
            return false;
        }
        if keys <= limit && rows_again > MAX_READ_AGAIN * self.left_rows {
            self.most = 2 * keys;
            return false;
        }
        self.clear();
        true
    }

    /// Takes the numbers from all keys, and keeps the memory.
    pub fn clear(&mut self) {
        self.keys.iter_mut().for_each(|keys| keys.map.clear());
        self.left_rows = 0;
    }
}

/// Writes the numbers of the keys that `reader` read to `numbers`. One that has none yet gets it
/// when `is_learning`.
///
/// # Safety
/// As for [`KeyMap::number`].
unsafe fn number(
    map: &mut KeyMap,
    reader: &mut KeyReader,
    is_learning: bool,
    numbers: &mut [u32],
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    unsafe {
        match is_learning {
            true => map.number(reader, numbers),
            false => map.find(reader, numbers),
        }
    }
}
