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

//! Rows that a kernel keeps past the batch they came with: the build side of a
//! join, and what a sort, a window or an ASOF join reads later.
//!
//! # A row
//!
//! A row is a run of bytes at an address, laid out by a [`RowLayout`]: a head
//! that belongs to the kernel, such as the key a join compares, and then the
//! values. The rows of a table lie back to back, `stride` bytes apart, and a
//! kernel names a row by its address, a `u64`.
//!
//! Values lie in rows, not in columns, because the rows a probe finds are
//! scattered over a table that is larger than the caches: the cache miss that
//! brings the key then brings the values too. Measured in a prototype of the table of
//! [`crate::kernel::join`], with the same search for all three layouts, one thread on an
//! Apple M4, 4 million rows, every probe finds one, values gathered (nanoseconds per
//! row):
//!
//! | 8-byte values | columns | rows apart from the keys | values next to the key |
//! |---|---|---|---|
//! | 1 | 12.9 | 13.7 | 10.4 |
//! | 2 | 16.2 | 16.2 | 11.9 |
//! | 4 | 26.5 | 15.2 | 14.3 |
//! | 8 | 42.6 | 19.6 | 17.2 |
//!
//! A row longer than its key's line needs [`RowBatch::gather`] to ask for its lines
//! again, a few hundred rows at a time: without that the last column takes 16.0 ns with 4
//! values and 28 with 8.
//!
//! With 1,000 rows, where nothing misses, the three differ by at most 0.6 ns.
//!
//! - A value of a fixed width is in the row.
//! - A value whose size varies is a [`View`](crate::kernel::expr::view::View) in
//!   the row. Its bytes are copied once into the arena of the driver that took
//!   the row, or stay where they are when the column says that its memory lasts as
//!   long as the query, as the mapped pages of a table do.
//! - A SYMBOL is its key. Its dictionary stays with the column.
//! - NULL is the type's NULL value, as in a vector.
//! - A cell that failed holds NULL, and its error travels beside the rows, see
//!   [`Failed`]: a table without failed cells pays nothing for them.
//!
//! # Reading and writing
//!
//! [`scatter`] and [`RowBatch::gather`] move one column at a time between
//! [`Vector`](crate::kernel::expr::vector::Vector)s and any list of rows, in a
//! loop for the width of the value, and load each value with a scalar load. Vector
//! gathers would not pay: NEON has none, AMD's cores decode them into microcode,
//! and Intel's before Sapphire Rapids slow them down against gather data sampling.
//! On Sapphire Rapids LLVM's machine model gives a gather of 8 values 3.0 cycles
//! and the scalar loads 5.7, a third of a cycle per value when every row is in L1,
//! where the rows of a probe seldom are.

mod batch;
mod block;
mod columns;
mod fetch;
#[cfg(feature = "jni-exports")]
mod fetch_ffi;
mod layout;
mod pages;
mod texts;
mod writer;

pub use batch::{ColumnBuffer, FilterMask, Mapping, RowBatch, RowBatchDesc};
pub use block::{
    address_rows, copy_row, copy_rows, copy_stride_to_targets, fill_rows, Block, RowArray,
    RowBuffer, RowList, RowRun,
};
pub use columns::{keep_error, scatter_columns, ColumnReader, Failed, FailedCells, NULL_FLAG};
pub use fetch::{RowFetch, Texts};
pub use layout::{Field, RowLayout};
pub use pages::{split_id, TablePages};
pub use texts::{HeldTexts, LeftTexts, SharedTexts};
pub use writer::{column_of, Kept, RowWriter};

pub(crate) use batch::compose;
pub(crate) use columns::{
    contiguous_stride, gather_columns_stride, prepare_dense_ptr, scatter, scatter_arg_columns,
    scatter_arg_columns_selected, scatter_compact_pair_16, scatter_compact_pair_24, scatter_pair_0,
    scatter_pair_packed8, scatter_word32_0, scatter_word32_packed4, scatter_word64_0,
    scatter_word64_1x8, scatter_word64_2x8, scatter_word64_packed8, with_value, PackedArg,
    MAX_STACK_COLUMNS,
};
#[cfg(test)]
pub(crate) use layout::inline_text_bytes;
pub(crate) use layout::{pack_inline_text, read_inline_tail, MAX_INLINE_TEXT_BYTES};
