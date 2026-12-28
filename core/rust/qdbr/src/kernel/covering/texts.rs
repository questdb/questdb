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

//! The texts of a covering index as columns of a batch.

use crate::kernel::bitmap_index::Direction;
use crate::kernel::covering::corrupt;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::input::{VARCHAR_ASCII, VARCHAR_INLINED, VARCHAR_NULL};
use crate::kernel::expr::view::copy_bytes;
use std::ops::Range;

/// The longest VARCHAR that its entry holds, the bytes of a longer one that it does, and the
/// largest VARCHAR length representable in its 28-bit size field.
const INLINED: usize = 9;
const PREFIX: usize = 6;
const MAX_VARCHAR_LEN: usize = (1 << 28) - 1;

/// The type of the texts: a block has a VARCHAR behind a byte that tells it from NULL, and the
/// others with their length as a column has them.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Texts {
    Varchar,
    String,
    Binary,
}

/// Where neighbouring texts of a block start, and at last where they end, little endian and at any
/// address. A text that ends where it starts is NULL.
#[derive(Copy, Clone)]
pub enum Offsets<'a> {
    Ints(&'a [[u8; 4]]),
    Longs(&'a [[u8; 8]]),
    /// So many NULLs, of a block that is not there.
    Nulls(usize),
}

impl Offsets<'_> {
    fn count(&self) -> usize {
        match self {
            Self::Ints(offsets) => offsets.len().saturating_sub(1),
            Self::Longs(offsets) => offsets.len().saturating_sub(1),
            Self::Nulls(count) => *count,
        }
    }

    #[inline(always)]
    fn text(&self, at: usize) -> KernelResult<Range<usize>> {
        let (start, end) = match self {
            Self::Ints(offsets) => {
                let of = |at: usize| u32::from_le_bytes(offsets[at]) as usize;
                (of(at), of(at + 1))
            }
            Self::Longs(offsets) => {
                let of = |at: usize| u64::from_le_bytes(offsets[at]) as usize;
                (of(at), of(at + 1))
            }
            Self::Nulls(_) => (0, 0),
        };
        if start > end {
            return Err(corrupt("backwards text offsets"));
        }
        Ok(start..end)
    }
}

/// Where a column goes on: the entry of its next row, and its data.
pub struct Copied<'a> {
    /// The next entries, of 16 bytes for a VARCHAR and of 8 for the others.
    pub entries: &'a mut [u8],
    /// Room for the next texts.
    pub data: &'a mut [u8],
    /// The bytes of the data that the rows before them have.
    pub before: usize,
}

/// Appends texts of `bytes` to a column in the order of `direction`, and returns the bytes that they
/// took of its data.
pub fn copy_texts(
    texts: Texts,
    offsets: Offsets,
    bytes: &[u8],
    direction: Direction,
    column: Copied,
) -> KernelResult<usize> {
    let count = offsets.count();
    let Copied { entries, data, before } = column;
    let mut taken = 0;
    let place = |row: usize| match direction {
        Direction::OldestFirst => row,
        Direction::NewestFirst => count - 1 - row,
    };
    match texts {
        Texts::Varchar => {
            let (entries, _) = entries.as_chunks_mut::<16>();
            for (row, entry) in entries.iter_mut().enumerate().take(count) {
                let text = offsets.text(place(row))?;
                let offset = before.checked_add(taken).ok_or_else(end)? as u128;
                let value = match text.is_empty() {
                    true => VARCHAR_NULL as u128,
                    false => {
                        // behind the byte that tells an empty text from NULL
                        let text = bytes.get(text.start + 1..text.end).ok_or_else(end)?;
                        if text.len() > INLINED {
                            let end_at = taken.checked_add(text.len()).ok_or_else(end)?;
                            let to = data.get_mut(taken..end_at).ok_or_else(end)?;
                            copy_bytes(text, to);
                            taken = end_at;
                        }
                        varchar(text)?
                    }
                };
                *entry = (value | offset << 80).to_le_bytes();
            }
        }
        Texts::String | Texts::Binary => {
            let null: &[u8] = match texts {
                Texts::String => &[0xff; 4],
                _ => &[0xff; 8],
            };
            let (entries, _) = entries.as_chunks_mut::<8>();
            for (row, entry) in entries.iter_mut().enumerate().take(count) {
                let text = offsets.text(place(row))?;
                let text = match text.is_empty() {
                    true => null,
                    false => framed(texts, bytes.get(text).ok_or_else(end)?)?,
                };
                let end_at = taken.checked_add(text.len()).ok_or_else(end)?;
                let to = data.get_mut(taken..end_at).ok_or_else(end)?;
                copy_bytes(text, to);
                taken = end_at;
                // these have the end of each row
                let entry_end = before.checked_add(taken).ok_or_else(end)?;
                *entry = (entry_end as u64).to_le_bytes();
            }
        }
    }
    Ok(taken)
}

/// The bytes of a STRING or a BINARY, unless their length says otherwise: the column takes both, and
/// its reads believe the length.
#[inline(always)]
fn framed(texts: Texts, text: &[u8]) -> KernelResult<&[u8]> {
    let length = match texts {
        Texts::String => text
            .first_chunk()
            .map(|&length| i32::from_le_bytes(length) as i64),
        _ => text.first_chunk().map(|&length| i64::from_le_bytes(length)),
    };
    // of NULL, the length alone, which is -1
    let (head, unit) = if texts == Texts::String {
        (4, 2)
    } else {
        (8, 1)
    };
    let size = length.and_then(|length| match length {
        -1 => Some(head),
        0.. => length.checked_mul(unit)?.checked_add(head),
        _ => None,
    });
    match size == Some(text.len() as i64) {
        true => Ok(text),
        false => Err(corrupt("a length that its text has not")),
    }
}

#[cold]
fn end() -> crate::kernel::error::KernelError {
    corrupt("no end")
}

/// Rejects a VARCHAR whose byte length does not fit in its 28-bit header field.
#[inline(always)]
fn check_varchar_len(len: usize) -> KernelResult<()> {
    if len > MAX_VARCHAR_LEN {
        return Err(corrupt("varchar length exceeds 28-bit limit"));
    }
    Ok(())
}

/// The entry of a VARCHAR but for its offset.
#[inline(always)]
fn varchar(text: &[u8]) -> KernelResult<u128> {
    check_varchar_len(text.len())?;
    let ascii = if text.is_ascii() { VARCHAR_ASCII } else { 0 };
    let size = (text.len() as u128) << 4;
    let (header, first, start) = match text.len() <= INLINED {
        true => (size | (ascii | VARCHAR_INLINED) as u128, text, 1),
        false => (size | ascii as u128, &text[..PREFIX], 4),
    };
    let mut entry = [0; 16];
    copy_bytes(first, &mut entry[start..start + first.len()]);
    Ok(header | u128::from_le_bytes(entry))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varchar_rejects_lengths_above_28_bit_limit() {
        assert!(check_varchar_len(0).is_ok());
        assert!(check_varchar_len(MAX_VARCHAR_LEN).is_ok());
        let err = check_varchar_len(MAX_VARCHAR_LEN + 1).unwrap_err();
        assert!(err.message().contains("28-bit limit"), "{}", err.message());
        assert!(check_varchar_len(usize::MAX).is_err());
    }
}
