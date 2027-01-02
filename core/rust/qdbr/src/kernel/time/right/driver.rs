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

//! A driver of the collection of a right side.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::pieces::columns_from;
use crate::kernel::expr::types::SqlType;
use crate::kernel::join::BuildDriver;
use crate::kernel::lists::{renew_all, room_for, Excess};
use crate::kernel::row_store::ColumnReader;
use crate::kernel::simd::Tier;
use crate::kernel::sort::entry::Fixed;
use crate::kernel::sort::run;
use crate::kernel::time::clocks::NULL_TIME;
use crate::kernel::time::dense;
use crate::kernel::time::right::spec::RightSpec;
use crate::kernel::time::right::Right;
use crate::kernel::tokens::Tokens;
use crate::kernel::BATCH_ROWS;
use std::sync::Arc;

/// An entry of the sort of the rows of a key: the time and the token of a row, and its
/// place among the rows of the key.
pub(super) type TimeEntry = Fixed<2>;

/// Memory of a driver that every task it runs uses.
pub(super) struct Scratch {
    pub(super) entries: AcVec<TimeEntry>,
    pub(super) sort: run::Scratch<TimeEntry>,
    pub(super) rows: AcVec<u64>,
    pub(super) tokens: AcVec<u64>,
}

/// The state of one driver of the right side: it takes batches and keeps their rows, and
/// later runs tasks.
pub struct RightDriver {
    spec: Arc<RightSpec, QdbAllocator>,
    /// Tells the driver from the others of the execution, which count from 0.
    pub(super) number: usize,
    tier: Tier,
    pub(super) build: BuildDriver,
    times: ColumnReader,
    columns: AcVec<ColumnDesc>,
    moved: AcVec<ColumnDesc>,
    pub(super) has_null_time: bool,
    failure: CellErrors,
    pub(super) scratch: Scratch,
}

/// The key of every row of a right side without one.
static SAME_KEY: [i32; 1] = [0];

impl RightDriver {
    pub fn new(
        spec: Arc<RightSpec, QdbAllocator>,
        number: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let tier = Tier::detect();
        Ok(Self {
            number,
            tier,
            build: BuildDriver::new(Arc::clone(&spec.join), allocator)?,
            times: ColumnReader::new(spec.time.1, allocator)?,
            columns: AcVec::new_in(allocator.clone()),
            moved: AcVec::new_in(allocator.clone()),
            has_null_time: false,
            failure: CellErrors::new(allocator.clone()),
            scratch: Scratch {
                entries: AcVec::new_in(allocator.clone()),
                sort: run::Scratch::new(allocator.clone(), tier),
                rows: AcVec::new_in(allocator.clone()),
                tokens: AcVec::new_in(allocator.clone()),
            },
            spec,
        })
    }

    /// Resets the driver for another execution of `right`, freeing `excess` bytes or all it can.
    pub fn renew(&mut self, right: &mut Right, excess: &mut Excess) {
        self.build.renew(&mut right.build, excess);
        self.has_null_time = false;
        let Self { times, columns, moved, failure, scratch, .. } = self;
        let Scratch { entries, sort, rows, tokens } = scratch;
        renew_all(&mut [times, columns, moved, failure], excess);
        renew_all(&mut [entries, sort, rows, tokens], excess);
    }

    /// The error of the time or of the key for which [`RightDriver::push`] returned
    /// `false`.
    pub fn failure(&self) -> Option<&CellError> {
        self.failure
            .records()
            .first()
            .or_else(|| self.build.failure())
    }

    /// Keeps the rows of a batch of any size, and returns whether it did: a time or a key
    /// that failed ends the collection, see [`RightDriver::failure`]. `lasting` is as for
    /// [`BuildDriver::push`].
    ///
    /// # Safety
    /// As for [`BuildDriver::push`].
    pub unsafe fn push(
        &mut self,
        right: &Right,
        columns: &[ColumnDesc],
        rows: usize,
        tokens: Tokens,
        lasting: &[u8],
    ) -> KernelResult<bool> {
        if columns.len() != self.spec.columns as usize {
            return Err(KernelError::invalid(format!(
                "a right side with {} columns instead of {}",
                columns.len(),
                self.spec.columns
            )));
        }
        for first in (0..rows).step_by(BATCH_ROWS) {
            let len = BATCH_ROWS.min(rows - first);
            // SAFETY: forwarded to the caller.
            if !unsafe { self.push_piece(right, columns, first, len, tokens, lasting) }? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Keeps the rows from `first` on of a batch, at most [`BATCH_ROWS`].
    ///
    /// # Safety
    /// As for [`RightDriver::push`].
    unsafe fn push_piece(
        &mut self,
        right: &Right,
        columns: &[ColumnDesc],
        first: usize,
        rows: usize,
        tokens: Tokens,
        lasting: &[u8],
    ) -> KernelResult<bool> {
        let Self { spec, times, moved, scratch, .. } = self;
        let columns = columns_from(columns, first, moved)?;
        let (column, _) = spec.time;
        let desc = columns.get(column as usize);
        let desc = desc.ok_or_else(|| KernelError::invalid("a right side without its time"))?;
        // SAFETY: forwarded to the caller.
        unsafe { times.read(desc, column, rows, self.tier) }?;
        if let Some(error) = times.errors().iter().min_by_key(|error| error.row) {
            self.failure.clear();
            // SAFETY: the data of the error lies in the batch.
            unsafe { self.failure.push(*error) }?;
            return Ok(false);
        }
        let values: &[i64] = times.vector().values()?;
        self.has_null_time |= values
            .iter()
            .fold(false, |any, &time| any | (time == NULL_TIME));
        let own = room_for(rows, &mut scratch.tokens)?;
        match tokens {
            Tokens::From(base) => {
                let base = base
                    .checked_add(first as u64)
                    .ok_or_else(|| KernelError::invalid("right row token overflow"))?;
                if rows > 0 && base.checked_add((rows - 1) as u64).is_none() {
                    return Err(KernelError::invalid("right row token overflow"));
                }
                for (at, token) in own.iter_mut().enumerate() {
                    *token = base + at as u64;
                }
            }
            Tokens::Down(base) => {
                let base = base
                    .checked_sub(first as u64)
                    .ok_or_else(|| KernelError::invalid("right row token underflow"))?;
                if rows > 0 && base.checked_sub((rows - 1) as u64).is_none() {
                    return Err(KernelError::invalid("right row token underflow"));
                }
                for (at, token) in own.iter_mut().enumerate() {
                    *token = base - at as u64;
                }
            }
            Tokens::Each(tokens) => {
                let tokens = tokens.get(first..first + rows);
                own.copy_from_slice(
                    tokens.ok_or_else(|| KernelError::invalid("a batch with too few tokens"))?,
                );
            }
        }
        self.columns.clear();
        self.columns.extend_from_slice(columns)?;
        self.columns.push(dense(SqlType::LONG, own))?;
        let same = dense(SqlType::INT, &SAME_KEY);
        self.columns.push(ColumnDesc { identity_step: 0, ..same })?;
        let partitioning = right.build.partitioning();
        // SAFETY: forwarded to the caller, and the two columns of the driver last as long
        // as the call.
        unsafe { self.build.push(partitioning, &self.columns, rows, lasting) }
    }
}
