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

//! The entry points of reads of a covering index, bound through `java.lang.foreign` (see
//! [`crate::kernel::boundary`]). They keep nothing from one call to the next.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::kernel::bitmap_index::Direction;
use crate::kernel::boundary::{call, slice_at, slice_at_mut};
use crate::kernel::covering::{copy_texts, read, Copied, Kind, Offsets, Texts};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::held::size;
use crate::kernel::simd::Tier;

const CONTEXT: &str = "native covering index read";

fn direction_of(is_backward: i64) -> Direction {
    match is_backward {
        0 => Direction::OldestFirst,
        _ => Direction::NewestFirst,
    }
}

/// Writes `count` values of `width` bytes, from place `first` on of the block at `block`, to
/// `output`, see [`read`]. `block_size`: the bytes to the end of its file; `kind`: 0 for values side
/// by side, 1 for packed ones, and 2 for packed floating-point values.
#[no_mangle]
pub extern "C" fn qdb_covering_read(
    block: *const u8,
    block_size: i64,
    kind: i64,
    width: i64,
    first: i64,
    count: i64,
    is_backward: i64,
    output: *mut u8,
) -> i64 {
    let run = || {
        let kind = match (kind, width) {
            (0, _) => Kind::Plain(size(width, "width")?),
            (1, _) => Kind::Packed(size(width, "width")?),
            (2, 8) => Kind::Double,
            (2, 4) => Kind::Float,
            _ => {
                return Err(KernelError::invalid(format!(
                    "no values of kind {kind} have {width} bytes"
                )))
            }
        };
        let first = size(first, "place")?;
        let count = size(count, "row count")?;
        let end = first
            .checked_add(count)
            .ok_or_else(|| KernelError::invalid("covering read row range overflows"))?;
        let rows = first..end;
        let direction = direction_of(is_backward);
        // SAFETY: Java describes the file that its reader mapped, and has room for the values.
        unsafe {
            let block = slice_at(block, size(block_size, "block")?, "block")?;
            read(Tier::detect(), kind, block, rows, direction, output)
        }
    };
    call(CONTEXT, run)
}

/// Appends `count` texts to a column, see [`copy_texts`], and returns the bytes that its data has
/// then. `width`: the bytes of an offset, or 0 for NULLs; `kind`: 0 for VARCHAR, 1 for STRING and 2
/// for BINARY. The entries begin at `entries`, and the data at `data`, which has `before` bytes, and
/// room for `room`.
#[no_mangle]
pub extern "C" fn qdb_covering_copy_texts(
    kind: i64,
    offsets: *const u8,
    width: i64,
    count: i64,
    bytes: *const u8,
    bytes_size: i64,
    is_backward: i64,
    entries: *mut u8,
    data: *mut u8,
    before: i64,
    room: i64,
) -> i64 {
    // SAFETY: as above, and the column is the caller's.
    let run = || -> KernelResult<usize> {
        let (texts, entry) = match kind {
            0 => (Texts::Varchar, 16),
            1 => (Texts::String, 8),
            2 => (Texts::Binary, 8),
            _ => return Err(KernelError::invalid(format!("no text is of kind {kind}"))),
        };
        let count = size(count, "row count")?;
        let before = size(before, "data size")?;
        let room = size(room, "room")?;
        let left = room.checked_sub(before).ok_or_else(|| {
            KernelError::invalid(format!("data size {before} exceeds room {room}"))
        })?;
        let offset_count = count
            .checked_add(1)
            .ok_or_else(|| KernelError::invalid("covering offset count overflows"))?;
        let entries_bytes = count
            .checked_mul(entry)
            .ok_or_else(|| KernelError::invalid("covering entries size overflows"))?;
        if data.is_null() && (before > 0 || left > 0) {
            return Err(KernelError::invalid("null data"));
        }
        unsafe {
            let offsets = match width {
                0 => Offsets::Nulls(count),
                4 => Offsets::Ints(slice_at(offsets.cast(), offset_count, "offsets")?),
                8 => Offsets::Longs(slice_at(offsets.cast(), offset_count, "offsets")?),
                _ => return Err(KernelError::invalid(format!("no offset has {width} bytes"))),
            };
            let bytes = slice_at(bytes, size(bytes_size, "bytes")?, "bytes")?;
            let data = if left == 0 {
                &mut []
            } else {
                slice_at_mut(data.wrapping_add(before), left, "data")?
            };
            let column = Copied {
                entries: slice_at_mut(entries, entries_bytes, "entries")?,
                data,
                before,
            };
            let taken = copy_texts(texts, offsets, bytes, direction_of(is_backward), column)?;
            before
                .checked_add(taken)
                .ok_or_else(|| KernelError::invalid("covering data size overflows"))
        }
    };
    call(CONTEXT, run)
}
