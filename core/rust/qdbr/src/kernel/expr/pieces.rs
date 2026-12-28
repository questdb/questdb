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
//! The size of a piece follows from the [registers](crate::kernel::expr::registers) of a
//! row, and, where some instructions compute values that vary in size, from the bytes
//! those of a row took in the pieces before. The first piece of a state is one row, and no piece
//! has many times the rows of those before, whose rows may have been short ones.
//! Pieces are ranges of rows in the order of the batch, and no row
//! evaluates twice, so the random sequence and the kernels that count their rows
//! see what they see in one piece. A program whose conditions decide which random
//! calls a row makes may evaluate one row at a time, see
//! [`crate::kernel::expr::order`].
//!
//! A piece has no more rows either than take [`MAX_EFFORT`] together, where some take a time
//! that nobody knows before, as those of a regular expression do. A kernel that finds its piece
//! past that [cuts](KernelError::cut) it: the rows before evaluate again as a piece of their
//! own, as if nothing had happened. A call returns with the rows of the batch that are done once
//! its pieces took as much, and the next one goes on behind them, so that a caller sees a
//! cancelled query soon.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Texts;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::program::Program;
use crate::kernel::expr::registry::Op;
use crate::kernel::expr::types::tag;

/// How many times the rows of the largest piece before it a piece may have, for a
/// program whose scratch varies in size.
const GROWTH: usize = 8;
/// The most the scratch of a state takes under any memory limit: a whole batch of
/// most programs, and little enough to stay in the caches.
const MAX_SHARE: usize = 1 << 20;

/// The steps, of a few nanoseconds each, after which the rows of a call that take long are
/// enough. A row that takes more by itself ends the call.
pub const MAX_EFFORT: u64 = if cfg!(test) { 1 << 12 } else { 1 << 23 };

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

    /// The row behind the piece.
    pub fn end(&self) -> usize {
        self.first + self.rows
    }

    /// Whether no other piece follows.
    pub fn is_last(&self) -> bool {
        self.end() >= self.batch_rows
    }
}

/// The scratch of a program.
#[derive(Copy, Clone, Debug, Default)]
pub struct Scratch {
    /// The bytes a row takes in the registers.
    row_bytes: usize,
    /// Whether it holds texts of the program's own, and other values that vary in size.
    has_texts: bool,
    /// Whether a VARCHAR output does.
    has_output_texts: bool,
}

impl Scratch {
    pub fn of(program: &Program) -> Self {
        let mut scratch = Self {
            row_bytes: program.layout().row_bytes,
            ..Self::default()
        };
        for instr in program.instrs() {
            let is_computed = !instr.is_held
                && !matches!(instr.op, Op::Column { .. } | Op::BindList { .. })
                && !matches!(instr.op, Op::ConstantList { .. } | Op::Let | Op::Ref);
            // the text of a SYMBOL is no longer than its dictionary has it
            let is_symbol = program.args(instr).first().is_some_and(|&arg| {
                let arg = program.instrs().get(arg as usize);
                arg.is_some_and(|arg| arg.ty.tag() == tag::SYMBOL)
            });
            if instr.ty.is_variable() && is_computed && !is_symbol {
                let is_output = instr.arena >= Texts::OUTPUTS;
                scratch.has_texts |= !is_output;
                scratch.has_output_texts |= is_output;
            }
        }
        scratch
    }

    /// The scratch of evaluations that have no outputs.
    pub fn without_outputs(self) -> Self {
        Self {
            has_texts: self.has_texts || self.has_output_texts,
            ..self
        }
    }
}

/// Sizes the pieces of the batches of one state.
pub struct Pieces {
    scratch: Scratch,
    /// See [`Pieces::limit`].
    limit: usize,
    /// The most rows a piece had, 0 before the first.
    most_rows: usize,
    /// The bytes the texts of a row take: what they took in the last piece, or
    /// a little less than the estimate before, as a piece of few rows tells little.
    text_bytes: usize,
    /// The steps of a row, in the same way.
    effort: u64,
}

impl Pieces {
    pub fn new(scratch: Scratch) -> Self {
        Self {
            scratch,
            limit: usize::MAX,
            most_rows: 0,
            text_bytes: 0,
            effort: 0,
        }
    }

    /// From now on, no piece has more than `rows` rows.
    pub fn limit(&mut self, rows: usize) {
        self.limit = rows;
    }

    /// Forgets what the pieces of the last execution took.
    pub fn renew(&mut self) {
        self.most_rows = 0;
        self.text_bytes = 0;
        self.effort = 0;
    }

    /// The most rows of a batch of `batch_rows` that ever evaluate at once within `share`
    /// bytes of scratch, whatever their texts take, see [`Pieces::rows`].
    pub fn most(&self, share: usize, batch_rows: usize) -> usize {
        rows_of(share, self.scratch.row_bytes)
            .min(self.limit)
            .min(batch_rows)
    }

    /// The most rows that evaluate at once within `share` bytes of scratch, or
    /// within [`MAX_SHARE`] where that is less or `share` is 0, and within [`MAX_EFFORT`].
    pub fn rows(&self, share: usize) -> usize {
        let quick = MAX_EFFORT
            .checked_div(self.effort)
            .map_or(usize::MAX, |rows| rows.max(1) as usize);
        let rows = rows_of(share, self.scratch.row_bytes + self.text_bytes)
            .min(self.limit)
            .min(quick);
        if self.scratch.has_texts {
            rows.min(self.most_rows.saturating_mul(GROWTH)).max(1)
        } else {
            rows
        }
    }

    /// The rows of a batch of `batch_rows` from `first` on.
    pub fn from(&self, first: usize, share: usize, batch_rows: usize) -> Piece {
        let rows = self.rows(share).min(batch_rows.saturating_sub(first));
        Piece { first, rows, batch_rows }
    }

    /// Records that the texts of the `rows` rows that just evaluated took `taken` bytes, and
    /// the rows `effort` steps.
    pub fn measure(&mut self, rows: usize, taken: usize, effort: u64) {
        if rows == 0 {
            return;
        }
        self.effort = effort
            .div_ceil(rows as u64)
            .max(self.effort - self.effort / 8);
        if self.scratch.has_texts {
            let row_bytes = taken.div_ceil(rows);
            self.text_bytes = row_bytes.max(self.text_bytes - self.text_bytes / 8);
            self.most_rows = self.most_rows.max(rows);
        }
    }
}

/// The rows of `row_bytes` bytes each that fit in `share`, see [`Pieces::rows`].
fn rows_of(share: usize, row_bytes: usize) -> usize {
    let share = if share == 0 {
        MAX_SHARE
    } else {
        share.min(MAX_SHARE)
    };
    share
        .checked_div(row_bytes)
        .map_or(usize::MAX, |rows| rows.max(1))
}

/// Describes in `target` the columns `columns` from their row `first` on.
pub fn columns_from<'a>(
    columns: &[ColumnDesc],
    first: usize,
    target: &'a mut AcVec<ColumnDesc>,
) -> KernelResult<&'a [ColumnDesc]> {
    target.clear();
    for column in columns {
        target.push(column_from(column, first)?)?;
    }
    Ok(target)
}

/// The column from its row `first` on.
pub fn column_from(column: &ColumnDesc, first: usize) -> KernelResult<ColumnDesc> {
    let mut column = *column;
    if column.index != 0 {
        column.index += first as u64 * size_of::<i32>() as u64;
    } else {
        column.identity_start = i32::try_from(first)
            .ok()
            .and_then(|first| first.checked_mul(column.identity_step))
            .and_then(|rows| column.identity_start.checked_add(rows))
            .ok_or_else(|| KernelError::invalid(format!("no row {first} in a column")))?;
    }
    Ok(column)
}

/// The column from its row `first` stepping backward by one row per output row.
pub fn column_reverse_from(column: &ColumnDesc, first: usize) -> KernelResult<ColumnDesc> {
    let mut column = *column;
    if column.index != 0 {
        return Err(KernelError::invalid("cannot reverse an indexed column"));
    }
    column.identity_start = i32::try_from(first)
        .ok()
        .and_then(|first| first.checked_mul(column.identity_step))
        .and_then(|rows| column.identity_start.checked_add(rows))
        .ok_or_else(|| KernelError::invalid(format!("no row {first} in a column")))?;
    column.identity_step = column
        .identity_step
        .checked_neg()
        .ok_or_else(|| KernelError::invalid("invalid column step"))?;
    Ok(column)
}
