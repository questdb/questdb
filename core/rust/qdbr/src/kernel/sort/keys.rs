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

//! The keys of an ORDER BY: which columns they read, in which order, and where
//! the key of a row holds each of them.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::assert_layout;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::{tag, SqlType};
use std::mem::size_of;

/// The most bytes of a key that an entry holds whole, see
/// [`Fixed`](crate::kernel::sort::entry::Fixed). A longer key, and one with a
/// text, is a [`Variable`](crate::kernel::sort::entry::Variable) one.
pub const MAX_FIXED_BYTES: usize = 32;
/// A dictionary with this many times the symbols of the rows ranks only the
/// symbols that occur.
const SPARSE_FACTOR: u64 = 16;

/// The flags of a [`KeyDesc`].
pub mod flags {
    /// The key falls.
    pub const DESC: i32 = 1;
    /// The query tells where NULL goes.
    pub const HAS_NULL_ORDER: i32 = 2;
    /// The query tells that NULL goes first.
    pub const NULLS_FIRST: i32 = 4;
    /// The key is a SYMBOL whose keys keep their texts, which sorts by the ranks of
    /// these.
    pub const IS_RANKED: i32 = 8;
    pub const ALL: i32 = DESC | HAS_NULL_ORDER | NULLS_FIRST | IS_RANKED;
}

/// One key of an ORDER BY, as Java describes it.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct KeyDesc {
    /// The column of the batch.
    pub column: i32,
    /// The type of the column.
    pub ty: i32,
    /// See [`flags`].
    pub flags: i32,
    /// The symbols of the dictionary of a ranked key, or [`GROWING`].
    pub symbol_count: i32,
}

// NativeSort.java writes or reads it at these places.
assert_layout!(
    KeyDesc,
    16,
    column = 0,
    ty = 4,
    flags = 8,
    symbol_count = 12
);

/// The number of symbols of a dictionary that gets more of them until the sort has all rows,
/// which the ranks then wait for.
pub const GROWING: i32 = i32::MAX;

/// The size Java writes for each [`KeyDesc`].
pub const KEY_DESC_SIZE: usize = size_of::<KeyDesc>();

/// How the values of a key compare.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Kind {
    Boolean,
    /// An integer of the width of the key.
    Signed,
    Unsigned,
    Float,
    Double,
    /// The rank of a symbol.
    Rank,
    Uuid,
    Long128,
    Long256,
    /// A decimal of two or four words, the highest first.
    WideDecimal,
    /// UTF-8 text.
    Varchar,
    /// UTF-16 text.
    String,
    /// The text of a symbol.
    Symbol,
}

/// What a ranked key needs before entries by it can compare.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum RankNeed {
    Nothing = 0,
    /// The ranks of all symbols.
    All = 1,
    /// The ranks of the symbols that the rows of the sort hold.
    Occurring = 2,
}

/// Whether a sort of `rows` rows ranks all symbols of a dictionary of `count`.
pub fn is_dense(count: usize, rows: u64) -> bool {
    rows > count as u64 / SPARSE_FACTOR
}

/// One key of an ORDER BY.
pub struct Key {
    pub column: usize,
    pub ty: SqlType,
    pub kind: Kind,
    pub is_desc: bool,
    /// Whether the query tells where NULL goes.
    pub has_null_order: bool,
    /// Whether the query asked for NULLS FIRST.
    is_nulls_first: bool,
    /// Whether NULL goes to the other end than the values of the type put it.
    pub is_null_moved: bool,
    /// The bytes the key takes, 0 for a text.
    pub width: usize,
    /// The first bit of the key in the lanes, see [`SortKeys::lanes`]. A text
    /// takes none.
    pub offset: usize,
    symbol_count: usize,
    /// The ranks of the symbols by the order of their texts, from 1 on, at their keys.
    /// Equal texts have equal ranks. `None` for a key that waits for them.
    ranks: Option<AcVec<u32>>,
}

impl Key {
    fn new(desc: &KeyDesc) -> KernelResult<Self> {
        let ty = SqlType::of(desc.ty);
        let has = |flag: i32| desc.flags & flag != 0;
        let is_ranked = has(flags::IS_RANKED);
        let (Ok(column), Ok(symbol_count)) = (
            usize::try_from(desc.column),
            usize::try_from(desc.symbol_count),
        ) else {
            return Err(KernelError::invalid(format!("not a sort key: {desc:?}")));
        };
        if desc.flags & !flags::ALL != 0 || is_ranked && ty != SqlType::SYMBOL {
            return Err(KernelError::invalid(format!("not a sort key: {desc:?}")));
        }
        let kind = match ty.tag() {
            tag::BOOLEAN => Kind::Boolean,
            tag::CHAR | tag::IPV4 => Kind::Unsigned,
            tag::BYTE
            | tag::SHORT
            | tag::INT
            | tag::LONG
            | tag::DATE
            | tag::TIMESTAMP
            | tag::GEOBYTE
            | tag::GEOSHORT
            | tag::GEOINT
            | tag::GEOLONG
            | tag::DECIMAL8
            | tag::DECIMAL16
            | tag::DECIMAL32
            | tag::DECIMAL64 => Kind::Signed,
            tag::FLOAT => Kind::Float,
            tag::DOUBLE => Kind::Double,
            tag::UUID => Kind::Uuid,
            tag::LONG128 => Kind::Long128,
            tag::LONG256 => Kind::Long256,
            tag::DECIMAL128 | tag::DECIMAL256 => Kind::WideDecimal,
            tag::VARCHAR => Kind::Varchar,
            tag::STRING => Kind::String,
            tag::SYMBOL if is_ranked => Kind::Rank,
            tag::SYMBOL => Kind::Symbol,
            _ => {
                return Err(KernelError::invalid(format!("no sort key is a {ty}")));
            }
        };
        let width = match kind {
            Kind::Rank if symbol_count <= u8::MAX as usize => 1,
            Kind::Rank if symbol_count <= u16::MAX as usize => 2,
            Kind::Varchar | Kind::String | Kind::Symbol => 0,
            _ => ty.fixed_width().unwrap_or(0),
        };
        // NULL is the lowest value of its type but in a LONG128, whose order
        // under a written placement counts from its NULL too; these types have none
        let has_null = !matches!(ty.tag(), tag::BOOLEAN | tag::BYTE | tag::SHORT);
        let has_null_order = has(flags::HAS_NULL_ORDER);
        let is_nulls_first = has(flags::NULLS_FIRST);
        let is_desc = has(flags::DESC);
        Ok(Self {
            column,
            ty,
            kind,
            is_desc,
            has_null_order,
            is_nulls_first,
            is_null_moved: has_null_order && has_null && is_nulls_first == is_desc,
            width,
            offset: 0,
            symbol_count,
            ranks: None,
        })
    }

    /// Whether this key was constructed from a descriptor with identical column, type, and ordering
    /// flags (ignoring `IS_RANKED` and `symbol_count` for `SYMBOL` keys whose dictionaries may vary).
    pub(crate) fn matches_desc(&self, desc: &KeyDesc) -> bool {
        let Ok(column) = usize::try_from(desc.column) else {
            return false;
        };
        if usize::try_from(desc.symbol_count).is_err() || desc.flags & !flags::ALL != 0 {
            return false;
        }
        let ty = SqlType::of(desc.ty);
        if column != self.column || ty != self.ty {
            return false;
        }
        if desc.flags & flags::IS_RANKED != 0 && ty != SqlType::SYMBOL {
            return false;
        }
        (desc.flags & flags::DESC != 0) == self.is_desc
            && (desc.flags & flags::HAS_NULL_ORDER != 0) == self.has_null_order
            && (desc.flags & flags::NULLS_FIRST != 0) == self.is_nulls_first
    }

    pub fn is_text(&self) -> bool {
        self.width == 0
    }

    /// Whether the key is a text of UTF-16 units rather than of UTF-8.
    pub fn is_wide_text(&self) -> bool {
        matches!(self.kind, Kind::String | Kind::Symbol)
    }

    /// The ranks of the symbols by their keys, none for a key that is pending.
    pub fn ranks(&self) -> &[u32] {
        self.ranks.as_deref().unwrap_or(&[])
    }

    /// Whether the key waits for its ranks: an entry holds the keys of the symbols
    /// in their place.
    pub fn is_pending(&self) -> bool {
        self.kind == Kind::Rank && self.symbol_count > 0 && self.ranks.is_none()
    }
}

/// The keys of an ORDER BY in one execution, which every sort of the execution by
/// them shares. They change only as they get their ranks, see
/// [`SortKeys::rank_need`], while no other call uses them.
pub struct SortKeys {
    keys: AcVec<Key>,
    /// The words of a key of fixed size, 0 when the size varies.
    words: usize,
    lanes: usize,
    row_key: Option<usize>,
    /// See [`SortKeys::with_row_mask`].
    row_mask: u64,
}

impl SortKeys {
    /// The keys `descs`. With `has_row_key` equal keys go by the ids of their
    /// rows, a last key that no column holds.
    pub fn new(
        allocator: QdbAllocator,
        descs: &[KeyDesc],
        has_row_key: bool,
    ) -> KernelResult<Self> {
        let mut keys = AcVec::with_capacity_in(descs.len(), allocator)?;
        let mut bytes = if has_row_key { 8 } else { 0 };
        let mut is_fixed = true;
        for desc in descs {
            let key = Key::new(desc)?;
            bytes += key.width;
            is_fixed &= !key.is_text();
            keys.push(key)?;
        }
        if descs.is_empty() || descs.len() > u16::MAX as usize {
            return Err(KernelError::invalid(format!("{} sort keys", descs.len())));
        }
        is_fixed &= bytes <= MAX_FIXED_BYTES;
        // the parts of a key of fixed size follow each other; those of another one
        // start a lane each, from which the row copies them between its texts
        let mut end = 0;
        let mut place = |width: usize| {
            let offset = end;
            end += if is_fixed {
                width
            } else {
                width.next_multiple_of(8)
            } * 8;
            offset
        };
        for key in keys.iter_mut() {
            key.offset = place(key.width);
        }
        let row_key = has_row_key.then(|| place(8));
        let lanes = end.div_ceil(64);
        Ok(Self {
            keys,
            words: if is_fixed { lanes } else { 0 },
            lanes,
            row_key,
            row_mask: 0,
        })
    }

    /// These keys, but the bits of `row_mask` order the ids of rows with equal ones the other
    /// way round: with all of them the highest id goes first.
    pub fn with_row_mask(self, row_mask: u64) -> Self {
        Self { row_mask, ..self }
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.keys.allocator()
    }

    pub fn keys(&self) -> &[Key] {
        &self.keys
    }

    /// Whether `descs` specify the exact same keys (column, type, and ordering flags).
    pub(crate) fn matches_descs(&self, descs: &[KeyDesc]) -> bool {
        self.keys.len() == descs.len()
            && self
                .keys
                .iter()
                .zip(descs)
                .all(|(key, desc)| key.matches_desc(desc))
    }

    /// The key that tells the values of `column`, of type `ty`, in an entry, see
    /// [`Key::has_value`]. An entry of varying size has the beginning of its key alone.
    pub fn value_key(&self, column: usize, ty: SqlType) -> Option<usize> {
        let is_of = |key: &Key| key.column == column && key.ty == ty && key.has_value();
        let index = self.keys.iter().position(is_of);
        index.filter(|_| self.words > 0)
    }

    /// The words of a key, or `None` when the size varies.
    pub fn words(&self) -> Option<usize> {
        (self.words > 0).then_some(self.words)
    }

    /// The lanes that the parts of fixed size take: lane `i` holds the `i`-th 64
    /// bits of them for each row of a batch.
    pub fn lanes(&self) -> usize {
        self.lanes
    }

    /// The first bit in the lanes of the ids of the rows, if they are a key.
    pub fn row_key(&self) -> Option<usize> {
        self.row_key
    }

    /// The bits of an id that its key has the other way round.
    pub fn row_mask(&self) -> u64 {
        self.row_mask
    }

    /// Whether a key waits for its ranks.
    pub fn is_pending(&self) -> bool {
        self.keys.iter().any(Key::is_pending)
    }

    /// Whether the entries hold the keys of symbols where a rank of 4 bytes goes, as
    /// long as one of the keys waits for its ranks.
    pub fn holds_symbols(&self) -> bool {
        self.words > 0 && self.is_pending()
    }

    /// Which ranks the key at `index` needs in a sort of `rows` rows. A sort of few
    /// rows ranks only the symbols that occur, when it has all rows. Until then the
    /// entries hold the symbols, but not those of a key that starts anywhere, or is
    /// shorter than a symbol: such a key needs the ranks from the first row on.
    pub fn rank_need(&self, index: usize, rows: u64) -> RankNeed {
        match self.keys.get(index) {
            Some(key) if key.is_pending() => {
                let is_dense = is_dense(key.symbol_count, rows);
                if self.words == 0 || key.width < 4 || is_dense {
                    RankNeed::All
                } else {
                    RankNeed::Occurring
                }
            }
            _ => RankNeed::Nothing,
        }
    }

    /// Gives the key at `index`, which waits for them, the ranks of its symbols, see
    /// [`ranks`](super::ranks::ranks).
    pub fn set_ranks(&mut self, index: usize, ranks: AcVec<u32>) -> KernelResult<()> {
        let key = self.pending(index)?;
        if ranks.len() != key.symbol_count && key.symbol_count != GROWING as usize {
            return Err(KernelError::invalid(format!(
                "{} ranks of {} symbols",
                ranks.len(),
                key.symbol_count
            )));
        }
        key.ranks = Some(ranks);
        Ok(())
    }

    fn pending(&mut self, index: usize) -> KernelResult<&mut Key> {
        self.keys
            .get_mut(index)
            .filter(|key| key.is_pending())
            .ok_or_else(|| KernelError::invalid(format!("sort key {index} waits for no ranks")))
    }
}
