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
//! The rows of data that a driver of a FILL with keys keeps: by column, in the order in which it
//! gets them.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::fill::columns::Column;
use crate::kernel::fill::spec::FillSpec;
use crate::kernel::held::shared;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::{ColumnReader, Kept};
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use std::sync::Arc;

/// The bytes of the rows of a chunk. Its memory is free once its rows are in the order of the
/// output.
const CHUNK_BYTES: usize = 1 << 18;

/// Rows of a chunk whose tokens count up.
#[derive(Copy, Clone, Debug)]
pub(super) struct Run {
    /// The order token of the first one.
    pub token: u64,
    pub start: u32,
    pub end: u32,
}

impl Claim for Run {}

/// Some rows of a driver.
pub(super) struct Chunk {
    /// The first ones of [`FillSpec::columns`]: the values and the bucket.
    pub columns: AcVec<Column>,
    /// The number that the driver gave the key of each row.
    pub keys: AcVec<u32>,
    pub runs: AcVec<Run>,
}

/// The rows of a driver, and what they point at.
pub(super) struct DriverRows {
    /// The most bytes of the rows of a chunk.
    chunk_bytes: usize,
    /// Those that are full.
    full: AcVec<Arc<Chunk, QdbAllocator>>,
    last: Option<Chunk>,
    /// Goes by the tokens of the rows.
    pub kept: Kept,
    rows: usize,
}

impl Renew for Chunk {
    fn renew(&mut self, excess: &mut Excess) {
        self.columns.iter_mut().for_each(|own| own.renew(excess));
        self.keys.renew(excess);
        self.runs.renew(excess);
    }
}

impl Chunk {
    /// No rows, and room for `rows`.
    fn new(spec: &FillSpec, rows: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        let types = spec.columns.iter().take(spec.bucket_at() + 1);
        let mut columns = AcVec::with_capacity_in(types.len(), allocator.clone())?;
        for &ty in types {
            columns.push(Column::with_room(ty, rows, allocator)?)?;
        }
        Ok(Self {
            columns,
            keys: AcVec::with_capacity_in(rows, allocator.clone())?,
            runs: AcVec::new_in(allocator.clone()),
        })
    }

    pub fn rows(&self) -> usize {
        self.keys.len()
    }

    /// The bucket of each row.
    pub fn buckets(&self) -> KernelResult<&[i64]> {
        self.columns.last().map_or(Ok(&[]), Column::values)
    }

    /// The order token of a row.
    pub fn token(&self, row: usize) -> u64 {
        let run = self.runs.partition_point(|run| run.end as usize <= row);
        self.runs
            .get(run)
            .map_or(u64::MAX, |run| run.token + (row as u64 - run.start as u64))
    }
}

impl Renew for DriverRows {
    fn renew(&mut self, excess: &mut Excess) {
        self.full.renew(excess);
        if let Some(last) = &mut self.last {
            last.renew(excess);
            if excess.takes(last.columns.capacity() * size_of::<Column>()) {
                self.last = None;
            }
        }
        self.kept.renew(excess);
        self.rows = 0;
    }
}

impl DriverRows {
    /// None, for a driver that takes at most `ahead` bytes for rows that are not there yet, and
    /// for texts as many.
    pub fn new(ahead: usize, allocator: &QdbAllocator) -> Self {
        let mut kept = Kept::new(allocator);
        kept.texts.limit_chunks(ahead);
        Self {
            chunk_bytes: CHUNK_BYTES.min(ahead),
            full: AcVec::new_in(allocator.clone()),
            last: None,
            kept,
            rows: 0,
        }
    }

    /// Reuses a chunk and `kept` recycled from an earlier execution.
    pub fn from_spare(chunk: Option<Chunk>, kept: Kept, allocator: &QdbAllocator) -> Self {
        Self {
            chunk_bytes: CHUNK_BYTES,
            full: AcVec::new_in(allocator.clone()),
            last: chunk,
            kept,
            rows: 0,
        }
    }

    pub fn share_limit(&mut self, ahead: usize) {
        self.chunk_bytes = CHUNK_BYTES.min(ahead);
        self.kept.texts.limit_chunks(ahead);
    }

    pub fn len(&self) -> usize {
        self.rows
    }

    /// Keeps the rows of a batch: the values that `readers` read, the buckets, and the numbers of
    /// the keys. Their tokens count up from `token`.
    ///
    /// # Safety
    /// The batch of the readers is still there.
    pub unsafe fn push(
        &mut self,
        spec: &FillSpec,
        readers: &mut [ColumnReader],
        buckets: &[i64],
        keys: &[u32],
        token: u64,
    ) -> KernelResult<()> {
        let Self { chunk_bytes, full, last, kept, rows } = self;
        let most = (*chunk_bytes / spec.row_bytes())
            .max(BATCH_ROWS)
            .next_multiple_of(BATCH_ROWS);
        if last
            .as_ref()
            .is_some_and(|last| last.rows() + keys.len() > most)
        {
            if let Some(chunk) = last.take() {
                full.push(shared(chunk, full.allocator())?)?;
            }
        }
        let chunk = match last {
            Some(chunk) => chunk,
            none => {
                // the first one grows with its rows
                let room = if full.is_empty() { keys.len() } else { most };
                none.insert(Chunk::new(spec, room, full.allocator())?)
            }
        };
        for ((field, reader), column) in (0..).zip(readers).zip(chunk.columns.iter_mut()) {
            // SAFETY: forwarded to the caller.
            unsafe { kept.keep_column(reader, field, token) }?;
            column.append(reader.vector().bytes())?;
        }
        let column = chunk.columns.last_mut();
        column
            .ok_or_else(|| KernelError::invalid("a row without a bucket"))?
            .append_values(buckets)?;
        let start = chunk.keys.len() as u32;
        chunk.keys.extend_from_slice(keys)?;
        let end = chunk.keys.len() as u32;
        match chunk.runs.last_mut() {
            Some(run) if run.token + (run.end - run.start) as u64 == token => run.end = end,
            _ => chunk.runs.push(Run { token, start, end })?,
        }
        *rows += keys.len();
        Ok(())
    }

    /// Ends the rows: all chunks, and what they point at.
    pub fn end(mut self) -> KernelResult<(AcVec<Arc<Chunk, QdbAllocator>>, Kept)> {
        if let Some(chunk) = self.last.filter(|chunk| chunk.rows() > 0) {
            self.full.push(shared(chunk, self.full.allocator())?)?;
        }
        Ok((self.full, self.kept))
    }
}
