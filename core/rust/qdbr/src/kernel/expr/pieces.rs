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

//! The pieces of a batch that evaluate one after another.
//!
//! The values between the columns and the outputs of a program, its scratch,
//! take memory that no reader of the outputs sees: `length(rpad(s, 100_000))`
//! returns 4 bytes a row and computes 100,000. Java computes it a row at a time.
//! The engine computes a vector at a time, and so evaluates as many rows at once
//! as keep the scratch within its share, and adds what each piece of the batch
//! computes to the outputs. What the outputs take is not scratch: whoever sizes
//! the batches sizes it, see [`crate::kernel::expr::output`].
//!
//! The size of a piece follows from the types of the instructions, and, where
//! some of them compute values that vary in size, from the bytes those of a row
//! took in the pieces before. The first piece of a state is one row, and no piece
//! has many times the rows of those before, whose rows may have been short ones.
//! Pieces are ranges of rows in the order of the batch, and no row
//! evaluates twice, so the random sequence and the kernels that count their rows
//! see what they see in one piece.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::output::Root;
use crate::kernel::expr::program::Program;
use crate::kernel::expr::registry::Op;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Vector;

/// How many times the rows of the largest piece before it a piece may have, for a
/// program whose scratch varies in size.
const GROWTH: usize = 8;
/// The most the scratch of a state takes under any memory limit: a whole batch of
/// most programs, and little enough to stay in the caches.
const MAX_SHARE: usize = 1 << 20;

/// Rows of a batch that evaluate at once.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Piece {
    /// The row of the batch it starts with.
    pub first: usize,
    pub rows: usize,
    pub batch_rows: usize,
}

impl Piece {
    /// A batch of `rows` rows that evaluate at once.
    pub fn whole(rows: usize) -> Self {
        Self { first: 0, rows, batch_rows: rows }
    }

    pub fn is_whole(&self) -> bool {
        self.rows == self.batch_rows
    }

    /// The bytes to expect of values of the whole batch, of which the pieces
    /// before this one took `before` bytes and this one takes `added`.
    pub fn expect(&self, before: usize, added: usize) -> usize {
        let bytes = before + added;
        let rows = (self.first + self.rows).max(1);
        bytes.max((bytes as u128 * self.batch_rows as u128 / rows as u128) as usize)
    }

    /// Whether no other piece follows.
    pub fn is_last(&self) -> bool {
        self.first + self.rows >= self.batch_rows
    }
}

/// Sizes the pieces of the batches of one state.
pub struct Pieces {
    /// The bytes a row takes in the vectors that are neither columns nor
    /// outputs.
    vector_bytes: usize,
    /// The instructions whose arenas hold scratch.
    arenas: AcVec<u16>,
    /// The most rows a piece had, 0 before the first.
    most_rows: usize,
    /// The bytes a row takes in those arenas: what it took in the last piece, or
    /// a little less than the estimate before, as a piece of few rows tells little.
    arena_bytes: usize,
    /// The bytes in those arenas that the pieces before left.
    kept: usize,
}

impl Pieces {
    /// The pieces of `program`, whose `roots` go to outputs.
    pub fn new(program: &Program, roots: &[Root], allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut pieces = Self {
            vector_bytes: 0,
            arenas: AcVec::new_in(allocator.clone()),
            most_rows: 0,
            arena_bytes: 0,
            kept: 0,
        };
        for (at, instr) in program.instrs().iter().enumerate() {
            let is_root = roots.iter().any(|root| root.instr as usize == at);
            let is_computed = match instr.op {
                Op::Constant { .. }
                | Op::ConstantList { .. }
                | Op::Bind { .. }
                | Op::BindList { .. }
                | Op::Fixed { .. }
                | Op::Let
                | Op::Ref => continue,
                Op::Column { .. } => false,
                _ => true,
            };
            if instr.ty.is_variable() || is_computed && !is_root {
                pieces.vector_bytes += instr.ty.vector_width().unwrap_or_default();
            }
            // the text of a SYMBOL is no longer than its dictionary has it
            let is_symbol = program.args(instr).first().is_some_and(|&arg| {
                let arg = program.instrs().get(arg as usize);
                arg.is_some_and(|arg| arg.ty.tag() == tag::SYMBOL)
            });
            let is_output = is_root && instr.ty == SqlType::VARCHAR;
            if instr.ty.is_variable() && is_computed && !is_symbol && !is_output {
                pieces.arenas.push(at as u16)?;
            }
        }
        Ok(pieces)
    }

    /// Forgets what the pieces of the last execution took.
    pub fn renew(&mut self) {
        self.most_rows = 0;
        self.arena_bytes = 0;
        self.kept = 0;
    }

    /// The most rows that evaluate at once within `share` bytes of scratch, or
    /// within [`MAX_SHARE`] where that is less or `share` is 0.
    pub fn rows(&self, share: usize) -> usize {
        let share = if share == 0 {
            MAX_SHARE
        } else {
            share.min(MAX_SHARE)
        };
        let rows = match self.vector_bytes + self.arena_bytes {
            0 => usize::MAX,
            bytes => (share / bytes).max(1),
        };
        if self.arenas.is_empty() {
            rows
        } else {
            rows.min(self.most_rows.saturating_mul(GROWTH)).max(1)
        }
    }

    /// The first rows of a batch of `batch_rows`, before which the arenas are
    /// empty.
    pub fn first(&mut self, share: usize, batch_rows: usize) -> Piece {
        self.kept = 0;
        Piece {
            first: 0,
            rows: self.rows(share).min(batch_rows),
            batch_rows,
        }
    }

    /// The rows after those of `piece`, which is not the last.
    pub fn next(&self, share: usize, piece: &Piece) -> Piece {
        let first = piece.first + piece.rows;
        let rows = self.rows(share).min(piece.batch_rows - first);
        Piece { first, rows, ..*piece }
    }

    /// Records what the `rows` rows that just evaluated took in `vectors`.
    pub fn measure(&mut self, rows: usize, vectors: &[Vector]) {
        if rows > 0 && !self.arenas.is_empty() {
            let taken: usize = self
                .arenas
                .iter()
                .filter_map(|&at| vectors.get(at as usize))
                .map(Vector::arena_bytes)
                .sum();
            let row_bytes = taken.saturating_sub(self.kept).div_ceil(rows);
            self.arena_bytes = row_bytes.max(self.arena_bytes - self.arena_bytes / 8);
            self.kept = taken;
            self.most_rows = self.most_rows.max(rows);
        }
    }

    /// The bytes the arenas of the scratch allocated.
    pub fn allocated(&self, vectors: &[Vector]) -> usize {
        self.arenas
            .iter()
            .filter_map(|&at| vectors.get(at as usize))
            .map(Vector::allocated)
            .sum()
    }

    /// Empties the arenas of the scratch.
    pub fn clear(&mut self, vectors: &mut [Vector]) {
        self.kept = 0;
        for &at in self.arenas.iter() {
            if let Some(vector) = vectors.get_mut(at as usize) {
                vector.begin();
            }
        }
    }
}

/// Describes in `target` the columns `columns` from their row `first` on.
pub fn columns_from<'a>(
    columns: &[ColumnDesc],
    first: usize,
    target: &'a mut AcVec<ColumnDesc>,
) -> KernelResult<&'a [ColumnDesc]> {
    let past = || KernelError::invalid(format!("no row {first} in a column"));
    target.clear();
    for column in columns {
        let mut column = *column;
        if column.index != 0 {
            column.index += first as u64 * size_of::<i32>() as u64;
        } else {
            column.identity_start = i32::try_from(first)
                .ok()
                .and_then(|first| first.checked_mul(column.identity_step))
                .and_then(|rows| column.identity_start.checked_add(rows))
                .ok_or_else(past)?;
        }
        target.push(column)?;
    }
    Ok(target)
}
