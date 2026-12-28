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

//! What the plan knows of a LATEST ON, and the batches of its input.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::pieces::{column_from, columns_from};
use crate::kernel::expr::types::SqlType;
use crate::kernel::key_spec::KeySpec;
use crate::kernel::row_store::RowLayout;

/// Which of two rows of a key is the later one.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Newness {
    /// That with the greater time, which this column has, and of two with the same time the one
    /// with the greater [`Rank`].
    Time(u32, SqlType),
    /// The last one, as the input comes oldest first.
    Last,
    /// The first one, as the input comes newest first.
    First,
}

/// What tells the rows of the input apart, and gives them their order: a number that no two rows
/// have, and that is greater for the later one.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Rank {
    /// The order token of the row, with all bits flipped in an input that comes newest first.
    Token,
    /// The id of the row in its table, with the bits of `flip` flipped.
    Id { flip: u64 },
}

/// The order of the output.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Order {
    /// That of the rows by their [`Rank`], from the oldest on.
    Rows,
    /// That in which the keys first came in the input.
    Keys,
    /// That of the symbols that the query lists, see [`Keys::listed`](super::Keys::listed).
    Listed,
}

/// The columns of a LATEST ON. One per plan, for any number of executions.
pub struct LatestSpec {
    pub(super) key: KeySpec,
    pub(super) newness: Newness,
    pub(super) rank: Rank,
    pub(super) order: Order,
    /// The columns of a batch whose values are kept, and their types.
    kept: AcVec<(u32, SqlType)>,
    /// The values of the output.
    pub(super) fields: AcVec<u32>,
    /// Whether the output has the ids of the rows, which their ranks tell.
    pub(super) has_ids: bool,
    /// Whether the size of a kept value varies.
    pub(super) has_texts: bool,
}

impl LatestSpec {
    /// The latest row of each value of the columns `keys`, where NULL equals NULL.
    ///
    /// The output has the columns `kept`, and behind them the id of each row, a LONG, when
    /// `has_ids`: then `rank` is [`Rank::Id`].
    pub fn new(
        keys: &[(u32, SqlType)],
        newness: Newness,
        rank: Rank,
        kept: AcVec<(u32, SqlType)>,
        has_ids: bool,
        order: Order,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if has_ids && rank == Rank::Token {
            return Err(KernelError::invalid("ids of rows that no rank tells"));
        }
        let mut fields = AcVec::with_capacity_in(kept.len(), allocator.clone())?;
        fields.extend(0..kept.len() as u32)?;
        Ok(Self {
            key: KeySpec::new(keys, allocator)?,
            newness,
            rank,
            order,
            fields,
            has_ids,
            has_texts: kept.iter().any(|(_, ty)| ty.is_variable()),
            kept,
        })
    }

    /// The columns of a batch whose values are kept.
    pub(super) fn columns(&self) -> impl ExactSizeIterator<Item = u32> + '_ {
        self.kept.iter().map(|&(column, _)| column)
    }

    /// A row that a driver keeps: `head` bytes of its own, and the values of the columns.
    pub(super) fn layout(&self, head: usize, allocator: &QdbAllocator) -> KernelResult<RowLayout> {
        let types = self.kept.iter().map(|&(_, ty)| (ty, None));
        RowLayout::new(head, types, allocator)
    }

    /// The bits of a rank to flip for the id of its row, which it has with [`Rank::Id`].
    pub(super) fn flip(&self) -> u64 {
        match self.rank {
            Rank::Token => 0,
            Rank::Id { flip } => flip,
        }
    }
}

/// The rows of a batch.
#[derive(Copy, Clone)]
pub struct Input<'a> {
    pub columns: &'a [ColumnDesc],
    pub rows: usize,
    /// The order token of the first row, from which those of the others count up. The batches
    /// of a driver come in the order of their tokens.
    pub first_token: u64,
    /// The ids that the rows have in their table, of the layout
    /// [`ROW_ID`](crate::kernel::expr::input::layout::ROW_ID), for [`Rank::Id`].
    pub ids: Option<&'a ColumnDesc>,
}

impl<'a> Input<'a> {
    /// The rows from `first` on, at most `most`, whose columns go to `columns` and `ids`.
    pub(super) fn part<'b>(
        &self,
        first: usize,
        most: usize,
        columns: &'b mut AcVec<ColumnDesc>,
        ids: &'b mut Option<ColumnDesc>,
    ) -> KernelResult<Input<'b>>
    where
        'a: 'b,
    {
        if first == 0 && self.rows <= most {
            return Ok(*self);
        }
        Ok(Input {
            columns: columns_from(self.columns, first, columns)?,
            rows: most.min(self.rows - first),
            first_token: self.first_token + first as u64,
            ids: match self.ids {
                Some(own) => Some(ids.insert(column_from(own, first)?)),
                None => None,
            },
        })
    }
}
