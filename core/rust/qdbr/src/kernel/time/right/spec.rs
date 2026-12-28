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

//! What the plan of a join knows about its right side, and how a row says which key it is
//! the first one of.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::SqlType;
use crate::kernel::join::{Extension, JoinKind, JoinSpec, KeyColumn, SpecParts};
use crate::kernel::lists::copied;
use crate::kernel::row_store::RowLayout;
use std::sync::Arc;

/// The most rows of a key whose times are read from the rows themselves.
pub const SHORT_ROWS: usize = 8;
/// The bits of a head for the number of rows of a short key, which is 0 for any other.
const COUNT_BITS: u32 = 4;

/// What makes a [`RightSpec`].
#[derive(Copy, Clone)]
pub struct RightParts<'a> {
    /// The key columns, none for a join by time alone. `build` is the column of the right
    /// side and `probe` that of the left one.
    pub keys: &'a [KeyColumn],
    /// The number of columns of a batch of the right side.
    pub columns: u32,
    /// The column of the times, and its type.
    pub time: (u32, SqlType),
    /// The columns that the join returns, none for one that reads the rows
    /// [by position](super::Rows::positions).
    pub output: &'a [(u32, SqlType)],
    /// The columns whose values lie in arrays by position.
    pub dense: &'a [(u32, SqlType)],
}

/// The right side of a join as its plan knows it, which every execution shares.
pub struct RightSpec {
    pub(super) join: Arc<JoinSpec, QdbAllocator>,
    is_keyed: bool,
    pub(super) columns: u32,
    pub(super) time: (u32, SqlType),
    /// Where a row has its time and its token.
    time_at: usize,
    token_at: usize,
    /// The values of the output, by their index in the layout.
    output: AcVec<u32>,
    /// The values that lie in arrays by position, too.
    dense: AcVec<u32>,
    /// Whether the array of the times has those of keys with few rows, too.
    pub(super) has_all_times: bool,
}

impl RightSpec {
    pub fn new(parts: RightParts, allocator: &QdbAllocator) -> KernelResult<Self> {
        let token = parts.columns;
        let no_key = parts
            .columns
            .checked_add(1)
            .ok_or_else(|| KernelError::invalid("too many columns on right side"))?;
        let mut stored = AcVec::new_in(allocator.clone());
        stored.push(parts.time)?;
        stored.push((token, SqlType::LONG))?;
        let mut wanted = AcVec::new_in(allocator.clone());
        wanted.extend([0, 1])?;
        for &column in parts.output.iter().chain(parts.dense) {
            let place = stored.iter().position(|&stored| stored == column);
            wanted.push(place.unwrap_or(stored.len()) as u32)?;
            if place.is_none() {
                stored.push(column)?;
            }
        }
        let same = [KeyColumn {
            ty: SqlType::INT,
            build: no_key,
            probe: 0,
            is_null_equal: true,
        }];
        let is_keyed = !parts.keys.is_empty();
        let join = JoinSpec::new_inline(
            SpecParts {
                kind: JoinKind::INNER,
                keys: if is_keyed { parts.keys } else { &same },
                stored: &stored,
                output: &wanted,
                residual: None,
                extension: Extension::ByKeys,
                is_marked: false,
                is_counting: false,
                extremes: None,
                deferred: None,
            },
            allocator,
        )?;
        let fields = join.inline_output(allocator)?;
        let offset = |at: usize| {
            let field = fields.get(at).copied().unwrap_or(u32::MAX);
            join.layout()
                .field(field as usize)
                .map(|field| field.offset)
        };
        let (time_at, token_at) = (offset(0)?, offset(1)?);
        let (output, dense) = fields
            .get(2..)
            .and_then(|fields| fields.split_at_checked(parts.output.len()))
            .ok_or_else(|| KernelError::invalid("a right side without its columns"))?;
        let (output, dense) = (copied(output, allocator)?, copied(dense, allocator)?);
        Ok(Self {
            join: Arc::try_new_in(join, allocator.clone())?,
            is_keyed,
            columns: parts.columns,
            time: parts.time,
            time_at,
            token_at,
            output,
            dense,
            has_all_times: parts.output.is_empty() || !parts.dense.is_empty(),
        })
    }

    /// Whether the dense timestamp array holds timestamps for every key, including short keys.
    pub fn has_all_times(&self) -> bool {
        self.has_all_times
    }

    pub fn is_keyed(&self) -> bool {
        self.is_keyed
    }

    pub fn join(&self) -> &JoinSpec {
        &self.join
    }

    pub fn layout(&self) -> &RowLayout {
        self.join.layout()
    }

    /// The values of the output, by their index in the layout.
    pub fn output(&self) -> &[u32] {
        &self.output
    }

    /// The values that lie in arrays by position, by their index in the layout.
    pub fn dense(&self) -> &[u32] {
        &self.dense
    }

    /// The type of the column `at` of [`RightSpec::dense`].
    pub fn dense_type(&self, at: usize) -> KernelResult<SqlType> {
        let field = self.dense.get(at).copied().unwrap_or(u32::MAX);
        self.layout().field(field as usize).map(|field| field.ty)
    }

    pub fn time_type(&self) -> SqlType {
        self.time.1
    }

    /// # Safety
    /// `row` is a row of this side.
    #[inline(always)]
    pub(super) unsafe fn time_of(&self, row: u64) -> i64 {
        // SAFETY: the time lies in the row (caller).
        unsafe { ((row as usize + self.time_at) as *const i64).read_unaligned() }
    }

    /// # Safety
    /// As for [`RightSpec::time_of`].
    #[inline(always)]
    pub(super) unsafe fn token_of(&self, row: u64) -> u64 {
        // SAFETY: the token lies in the row (caller).
        unsafe { ((row as usize + self.token_at) as *const u64).read_unaligned() }
    }

    /// Writes where the `rows` rows of the key at `head` begin, and the list of their
    /// order, or null when they lie in it.
    ///
    /// # Safety
    /// `head` is that of a key with these rows, which no one else reads or writes.
    pub(super) unsafe fn set_head(&self, head: u64, first: usize, rows: usize, order: *const u32) {
        let stride = self.layout().stride() as u64;
        let short = if rows > SHORT_ROWS { 0 } else { rows };
        // SAFETY: forwarded to the caller; a key that is not short has three rows or more.
        unsafe {
            self.set_token(head, ((first << COUNT_BITS) | short) as u64);
            if rows > SHORT_ROWS {
                self.set_token(head + stride, rows as u64);
                self.set_token(head + 2 * stride, order as u64);
            }
        }
    }

    /// The first position and the number of rows of the key at `head`.
    ///
    /// # Safety
    /// [`RightSpec::set_head`] wrote the key.
    #[inline(always)]
    pub(super) unsafe fn head(&self, head: u64) -> (usize, usize) {
        // SAFETY: forwarded to the caller.
        unsafe {
            let own = self.token_of(head) as usize;
            let short = own & ((1 << COUNT_BITS) - 1);
            let rows = if short == 0 {
                self.token_of(head + self.layout().stride() as u64) as usize
            } else {
                short
            };
            (own >> COUNT_BITS, rows)
        }
    }

    /// # Safety
    /// As for [`RightSpec::time_of`], and no one else reads or writes the row.
    #[inline(always)]
    unsafe fn set_token(&self, row: u64, token: u64) {
        // SAFETY: the token lies in the row (caller).
        unsafe { ((row as usize + self.token_at) as *mut u64).write_unaligned(token) };
    }
}
