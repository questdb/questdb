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

//! The entry points of an index read, bound through `java.lang.foreign` (see
//! [`crate::kernel::boundary`]).
//!
//! One driver at a time uses a [`KeyRows`]. The files of an index, the keys and their bits stay
//! as they are until the driver destroys it, the symbols of a frame until its next span.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::QdbAllocator;
use crate::kernel::bitmap_index::{BitmapIndex, Direction};
use crate::kernel::boundary::{assert_layout, call, free_handle, live_mut, read, slice_at_mut};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::held::{make, size, values_at, Held};
use crate::kernel::key_rows::{elias_fano, list_symbols, KeyRows, Span};
use crate::kernel::simd::{Tier, WORD};
use std::ptr;
use std::sync::OnceLock;

const CONTEXT: &str = "native index read";

#[inline(always)]
fn cached_tier() -> Tier {
    static TIER: OnceLock<Tier> = OnceLock::new();
    *TIER.get_or_init(Tier::detect)
}

/// What Java holds: the rows, and at the address of the handle the span that Java writes for them.
#[repr(C)]
pub struct DescribedRows {
    desc: SpanDesc,
    rows: KeyRows,
}

/// A [`Span`] and what its rows come from.
#[repr(C)]
pub struct SpanDesc {
    pub index: BitmapIndex,
    /// The row of the partition that is row 0 of the frame.
    pub first: i64,
    /// The rows of the frame.
    pub start: i64,
    pub end: i64,
    pub is_backward: i64,
    /// The keys of the index, 0 for NULL.
    pub keys: *const i32,
    pub key_count: i64,
    /// Where the symbol of row 0 of the frame is, or would be: the rows of the span have one each.
    /// Null for a column without values.
    pub symbols: *const i32,
    /// A bit for each key, and the number of their words, for more keys than
    /// [`MAX_COMPARED`](crate::kernel::key_rows::MAX_COMPARED).
    pub bits: *const u64,
    pub bits_size: i64,
}

// NativeKeyRows.java writes or reads it at these places.
assert_layout!(
    SpanDesc,
    120,
    index = 0,
    first = 48,
    start = 56,
    end = 64,
    is_backward = 72,
    keys = 80,
    key_count = 88,
    symbols = 96,
    bits = 104,
    bits_size = 112
);

impl SpanDesc {
    fn new() -> Self {
        Self {
            index: BitmapIndex::default(),
            first: 0,
            start: 0,
            end: 0,
            is_backward: 0,
            keys: ptr::null(),
            key_count: 0,
            symbols: ptr::null(),
            bits: ptr::null(),
            bits_size: 0,
        }
    }

    fn span(&self) -> KernelResult<Span> {
        let rows = size(self.start, "row")?..size(self.end, "row")?;
        if rows.start > rows.end || rows.end > i32::MAX as usize {
            return Err(KernelError::invalid(format!(
                "not a range of rows {rows:?}"
            )));
        }
        let direction = match self.is_backward {
            0 => Direction::OldestFirst,
            _ => Direction::NewestFirst,
        };
        Ok(Span {
            first: size(self.first, "row")? as u64,
            rows,
            direction,
        })
    }
}

#[no_mangle]
pub extern "C" fn qdb_key_rows_create(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes the allocator of the execution, which outlives the object.
    let run = || unsafe {
        make(allocator, allocator, |_, allocator| {
            Ok(DescribedRows {
                desc: SpanDesc::new(),
                rows: KeyRows::new(allocator),
            })
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_key_rows_destroy(rows: *mut Held<DescribedRows>) {
    // SAFETY: Java destroys an object once, after its last call.
    unsafe { free_handle(rows) }
}

/// Begins the rows of keys of a bitmap index, see [`KeyRows::of_index`].
#[no_mangle]
pub extern "C" fn qdb_key_rows_of_index(rows: *mut Held<DescribedRows>) -> i64 {
    // SAFETY: the thread owns the rows, and Java describes the files that its reader mapped.
    let run = || unsafe {
        let DescribedRows { desc, rows } = &mut live_mut(rows, "rows")?.value;
        desc.index.validate()?;
        let keys = values_at(desc.keys, desc.key_count, "key")?;
        rows.of_index(desc.span()?, &desc.index, keys)
    };
    call(CONTEXT, run)
}

/// Begins rows that the caller adds, see [`KeyRows::of_marks`].
#[no_mangle]
pub extern "C" fn qdb_key_rows_of_marks(rows: *mut Held<DescribedRows>) -> i64 {
    // SAFETY: the thread owns the rows.
    let run = || unsafe {
        let DescribedRows { desc, rows } = &mut live_mut(rows, "rows")?.value;
        rows.of_marks(desc.span()?)
    };
    call(CONTEXT, run)
}

/// Begins windows, whose rows the caller adds, see [`KeyRows::of_windows`].
#[no_mangle]
pub extern "C" fn qdb_key_rows_of_windows(rows: *mut Held<DescribedRows>) -> i64 {
    // SAFETY: the thread owns the rows.
    let run = || unsafe {
        let DescribedRows { desc, rows } = &mut live_mut(rows, "rows")?.value;
        rows.of_windows(desc.span()?, size(desc.key_count, "key count")?)
    };
    call(CONTEXT, run)
}

/// Begins the next window and returns its first row and, in the high half, the row behind its last
/// one, or 0 after the last window, see [`KeyRows::next_window`].
#[no_mangle]
pub extern "C" fn qdb_key_rows_next_window(rows: *mut Held<DescribedRows>) -> i64 {
    // SAFETY: the thread owns the rows.
    let run = || unsafe {
        let window = live_mut(rows, "rows")?.value.rows.next_window();
        Ok(window.map_or(0, |rows| (rows.end as i64) << 32 | rows.start as i64))
    };
    call(CONTEXT, run)
}

/// Begins the rows whose symbol is one of the keys, see [`KeyRows::of_symbols`].
#[no_mangle]
pub extern "C" fn qdb_key_rows_of_symbols(rows: *mut Held<DescribedRows>) -> i64 {
    // SAFETY: the thread owns the rows, and Java describes the column of the frame.
    let run = || unsafe {
        let DescribedRows { desc, rows } = &mut live_mut(rows, "rows")?.value;
        let keys = values_at(desc.keys, desc.key_count, "key")?;
        let bits = values_at(desc.bits, desc.bits_size, "bits")?;
        rows.of_symbols(desc.span()?, desc.symbols, keys, bits)
    };
    call(CONTEXT, run)
}

/// Adds rows, see [`KeyRows::mark`].
#[no_mangle]
pub extern "C" fn qdb_key_rows_mark(
    rows: *mut Held<DescribedRows>,
    list: *const u32,
    count: i64,
) -> i64 {
    // SAFETY: the thread owns the rows and the list.
    let run = || unsafe {
        let list = values_at(list, count, "row")?;
        live_mut(rows, "rows")?.value.rows.mark(list);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Writes the next rows to `output`, at most `count`, and returns their number, see
/// [`KeyRows::next`].
#[no_mangle]
pub extern "C" fn qdb_key_rows_next(
    rows: *mut Held<DescribedRows>,
    output: *mut u32,
    count: i64,
) -> i64 {
    // SAFETY: the thread owns the rows and the output.
    let run = || unsafe {
        let output = slice_at_mut(output, size(count, "row count")?, "output")?;
        Ok(live_mut(rows, "rows")?.value.rows.next(output))
    };
    call(CONTEXT, run)
}

/// Writes the `count` rows of the span at `list` to `sorted` in its order, see [`KeyRows::sort`].
#[no_mangle]
pub extern "C" fn qdb_key_rows_sort(
    rows: *mut Held<DescribedRows>,
    list: *const u32,
    count: i64,
    sorted: *mut u32,
    places: *mut u32,
) -> i64 {
    // SAFETY: the thread owns the rows and the lists.
    let run = || unsafe {
        let list = values_at(list, count, "row")?;
        let sorted = slice_at_mut(sorted, list.len(), "sorted rows")?;
        let places = slice_at_mut(places, list.len(), "places")?;
        let DescribedRows { desc, rows } = &mut live_mut(rows, "rows")?.value;
        rows.sort(desc.span()?, list, sorted, places)
    };
    call(CONTEXT, run)
}

/// Writes the symbols of the keys whose bits are set in the `word_count` words at `keys` to
/// `output`, which has room for `count` of them. Returns their number and, in the high half, the
/// word to go on with, see [`list_symbols`].
#[no_mangle]
pub extern "C" fn qdb_key_rows_list_symbols(
    keys: *const u64,
    word_count: i64,
    first: i64,
    from: i64,
    output: *mut u32,
    count: i64,
) -> i64 {
    // SAFETY: the thread owns the bits and the output.
    let run = || unsafe {
        let keys = values_at(keys, word_count, "word")?;
        let count = size(count, "symbol count")?;
        if count < WORD {
            return Err(KernelError::invalid(format!(
                "symbol output room {count} is less than {WORD}"
            )));
        }
        let first = size(first, "key")?;
        let from = size(from, "word")?;
        if from > i32::MAX as usize || keys.len() > i32::MAX as usize || count > u32::MAX as usize {
            return Err(KernelError::invalid(
                "symbol range exceeds 32-bit FFI return",
            ));
        }
        if keys
            .len()
            .checked_mul(WORD)
            .and_then(|span| first.checked_add(span))
            .is_none_or(|end| end > u32::MAX as usize + 1)
        {
            return Err(KernelError::invalid("symbol key range overflows"));
        }
        let output = slice_at_mut(output, count, "output")?;
        let (next, listed) = list_symbols(cached_tier(), keys, first, from, output);
        Ok((next as i64) << 32 | listed as i64)
    };
    call(CONTEXT, run)
}

/// Decodes a complete Elias-Fano posting blob at `src` into `dest` (bounded by `max_values`),
/// returning the number of decoded values. See [`elias_fano::decode_all`].
#[no_mangle]
pub extern "C" fn qdb_ef_decode_all(src: *const u8, max_values: i64, dest: *mut u64) -> i64 {
    // SAFETY: caller passes valid native buffers for the duration of the call.
    let run = || unsafe {
        let max_values = size(max_values, "max values")?;
        elias_fano::decode_all(cached_tier(), src, max_values, dest)
    };
    read(CONTEXT, run)
}

/// Decodes up to `max_words` Elias-Fano high-bit words starting at `start_word_idx` into `dest`
/// (bounded by `capacity`), returning `((next_word_idx as i64) << 32) | (decoded_count as i64)`.
/// See [`elias_fano::decode_chunk`].
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "C" fn qdb_ef_decode_chunk(
    low: *const u8,
    low_bytes: i64,
    high: *const u8,
    num_high_words: i64,
    total_count: i64,
    bits_l: i64,
    start_word_idx: i64,
    start_output_idx: i64,
    max_words: i64,
    dest: *mut u64,
    capacity: i64,
) -> i64 {
    // SAFETY: caller passes valid native buffers for the duration of the call.
    let run = || unsafe {
        let low_bytes = size(low_bytes, "low bytes")?;
        let num_high_words = size(num_high_words, "high word count")?;
        let total_count = size(total_count, "total count")?;
        let bits_l = size(bits_l, "bits_l")?;
        if bits_l > 63 {
            return Err(KernelError::invalid(format!(
                "corrupt posting index: invalid EF bitsL [bitsL={bits_l}]"
            )));
        }
        let start_word_idx = size(start_word_idx, "start word")?;
        let start_output_idx = size(start_output_idx, "start output")?;
        let max_words = size(max_words, "max words")?;
        let capacity = size(capacity, "capacity")?;
        let (next_word_idx, decoded_count) = elias_fano::decode_chunk(
            cached_tier(),
            low,
            low_bytes,
            high,
            num_high_words,
            total_count,
            bits_l as u32,
            start_word_idx,
            start_output_idx,
            max_words,
            dest,
            capacity,
        )?;
        Ok(((next_word_idx as i64) << 32) | (decoded_count as i64))
    };
    read(CONTEXT, run)
}
