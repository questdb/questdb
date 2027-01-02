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
//! The codes of keys: up to 16 bytes that tell a key apart, as the memory of its columns has
//! them.
//!
//! A search among keys that it saw before needs neither the values of a key nor a hash of them.
//! The code of a row puts side by side
//! - a value of a fixed width as it is,
//! - of a VARCHAR the first 4 or 8 bytes of its entry, which hold the size and all bytes of a
//!   text of up to 3 or 7 of them,
//! - of a column with a dictionary the number of the value in it.
//!
//! To read it takes one load and one store for each column, and one load for the row that the
//! index of the batch names. Nothing checks here whether a text fits: the code of one that does
//! not is that of other texts too, which [`CodeFormat::is_exact`] tells from the code alone. So
//! who remembers exact codes only finds no row by any other, and asks once per code instead of
//! once per row.
//!
//! Equal keys may have several codes, as an entry also tells whether its text is known to be
//! ASCII.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::input::{
    layout, ColumnDesc, VARCHAR_ASCII, VARCHAR_INLINED, VARCHAR_NULL,
};
use crate::kernel::expr::types::SqlType;
use crate::kernel::key_columns::KeyShape;
use crate::kernel::lists::{Excess, Renew};
use std::slice;

/// The most words of a code.
pub const CODE_WORDS: usize = 2;
/// The most bytes of a code.
const MAX_SIZE: usize = CODE_WORDS * size_of::<u64>();
/// The most columns of a key with codes.
const MAX_PARTS: usize = 4;
/// The bytes of the entry of a VARCHAR.
const ENTRY_SIZE: usize = 16;
/// The bytes of an entry for a text of up to 3 bytes, and for one of up to 7.
const SHORT_TEXT: usize = 4;
const LONG_TEXT: usize = 8;

/// A code, of which a shorter one leaves the last word 0.
pub type Code = [u64; CODE_WORDS];

/// The bytes of a code that belong to a column.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
struct Part {
    /// The id of the dictionary that they are a number in, or else 0.
    dictionary: u64,
    /// Where they begin in the code, and how many there are.
    at: u8,
    size: u8,
    /// Whether they are the start of an entry of a VARCHAR column.
    is_text: bool,
}

/// What the codes of a batch mean. Codes of one format are equal only when the keys are, if they
/// are [exact](CodeFormat::is_exact). Those of two formats have nothing to do with each other.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct CodeFormat {
    parts: [Part; MAX_PARTS],
    count: u8,
    size: u8,
}

impl CodeFormat {
    /// The words of a code.
    pub fn words(&self) -> usize {
        (self.size as usize).div_ceil(size_of::<u64>())
    }

    fn parts(&self) -> &[Part] {
        self.parts.get(..self.count as usize).unwrap_or_default()
    }

    /// Whether no other key has the code `code` of a row.
    pub fn is_exact(&self, code: Code) -> bool {
        let bytes = (code[1] as u128) << 64 | code[0] as u128;
        self.parts().iter().all(|part| {
            let head = (bytes >> (8 * part.at)) as u64;
            let is_whole = || {
                // the size of an inlined text, whose bytes follow the first one
                head & VARCHAR_INLINED != 0 && (head >> 4 & 0xF) < part.size as u64
            };
            !part.is_text || head & VARCHAR_NULL != 0 || is_whole()
        })
    }

    /// The format of the codes of the columns `own` of a batch, whose texts take `text_size`
    /// bytes, if they have codes.
    fn of(shape: &KeyShape, columns: &[ColumnDesc], own: &[u32], text_size: usize) -> Option<Self> {
        let mut format = Self::default();
        if own.len() != shape.columns().len() || own.len() > MAX_PARTS {
            return None;
        }
        for (part, (key, &column)) in format.parts.iter_mut().zip(shape.columns().iter().zip(own)) {
            let desc = columns.get(column as usize)?;
            if !key.is_null_equal || desc.ty != key.ty.code() || desc.error_count > 0 {
                return None;
            }
            let size = match desc.layout {
                layout::VARCHAR if key.ty == SqlType::VARCHAR => text_size,
                layout::FIXED if !key.ty.is_variable() => key.ty.fixed_width()?,
                // a single column has a cache of its own dictionary
                layout::DICT if own.len() > 1 && desc.symbols != 0 => size_of::<i32>(),
                _ => return None,
            };
            if format.size as usize + size > MAX_SIZE {
                return None;
            }
            *part = Part {
                dictionary: if desc.layout == layout::DICT || key.ty == SqlType::SYMBOL {
                    desc.symbols
                } else {
                    0
                },
                at: format.size,
                size: size as u8,
                is_text: desc.layout == layout::VARCHAR,
            };
            format.size += size as u8;
        }
        format.count = own.len() as u8;
        Some(format)
    }
}

/// The codes of a batch of keys. The list is as long as the largest batch yet.
pub struct KeyCodes {
    format: CodeFormat,
    /// Those of all rows, [`CodeFormat::words`] for each. The bytes that belong to no column
    /// are 0.
    codes: AcVec<u64>,
    /// None when the last batch has no codes.
    rows: usize,
    /// Whether some text had more than 3 bytes.
    has_long_texts: bool,
}

impl Renew for KeyCodes {
    fn renew(&mut self, excess: &mut Excess) {
        self.codes.renew(excess);
        (self.format, self.rows) = (CodeFormat::default(), 0);
        self.has_long_texts = false;
    }
}

impl KeyCodes {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            format: CodeFormat::default(),
            codes: AcVec::new_in(allocator.clone()),
            rows: 0,
            has_long_texts: false,
        }
    }

    pub fn format(&self) -> &CodeFormat {
        &self.format
    }

    /// The code of each row, in `W` words. None when the last batch has no codes, or codes of
    /// another size.
    pub fn of_size<const W: usize>(&self) -> &[[u64; W]] {
        if W != self.format.words() {
            return &[];
        }
        let codes = self.codes.get(..self.rows * W).unwrap_or_default();
        codes.as_chunks().0
    }

    /// The code of each row, none when the last batch has no codes.
    pub fn iter(&self) -> impl Iterator<Item = Code> + '_ {
        let words = self.format.words().max(1);
        let codes = self.codes.get(..self.rows * words).unwrap_or_default();
        let codes = codes.chunks_exact(words);
        codes.map(|code| std::array::from_fn(|at| code.get(at).copied().unwrap_or(0)))
    }

    /// Whether the last batch has codes.
    pub fn has_rows(&self) -> bool {
        self.rows > 0
    }

    /// Forgets the codes of the last batch.
    pub fn clear(&mut self) {
        self.rows = 0;
    }

    /// Has the codes of the next batches hold texts of up to 7 bytes, for which they may need a
    /// second word.
    pub fn take_long_texts(&mut self) {
        self.has_long_texts = true;
    }

    /// Reads the codes of the columns `own` of `columns`, and returns whether the batch has
    /// some. It has none when a cell failed, or when a column has another layout or values that
    /// take too much room.
    ///
    /// # Safety
    /// As for [`load`](crate::kernel::expr::input::load).
    pub unsafe fn read(
        &mut self,
        shape: &KeyShape,
        columns: &[ColumnDesc],
        own: &[u32],
        rows: usize,
    ) -> KernelResult<bool> {
        self.rows = 0;
        let of_size = |text_size| CodeFormat::of(shape, columns, own, text_size);
        // one word while it can be, and as much of the texts as fits
        let format = match (of_size(LONG_TEXT), of_size(SHORT_TEXT)) {
            (Some(long), Some(short)) if short.words() < long.words() && !self.has_long_texts => {
                short
            }
            (Some(format), _) | (None, Some(format)) => format,
            (None, None) => return Ok(false),
        };
        let words = format.words();
        if format != self.format || self.codes.len() < rows * words {
            self.codes.clear();
            self.codes.resize(rows * words, 0)?;
            self.format = format;
        }
        let codes = self.codes.as_mut_ptr() as *mut u8;
        // the rows of the column before, whose index the next one mostly has too
        let mut last_index = LastIndex { address: 0, bits: 0 };
        for (part, &column) in format.parts().iter().zip(own) {
            let Some(desc) = columns.get(column as usize) else {
                return Ok(false);
            };
            let (part_size, at) = (part.size as usize, part.at as usize);
            let (from, size, stride) = match part.is_text {
                true => (desc.aux, desc.aux_size, ENTRY_SIZE),
                false => (desc.data, desc.data_size, part_size),
            };
            // SAFETY: forwarded to the caller.
            let places = unsafe { Places::of(desc, size / stride as u64, rows, &mut last_index) };
            let Some(places) = places.filter(|_| from != 0) else {
                return Ok(false);
            };
            let from = from as *const u8;
            // SAFETY: the places are rows of the column, which has `stride` bytes for each, and
            // the list has a code for each row of the batch, in which the part lies.
            unsafe {
                let to = codes.add(at);
                match words {
                    1 => put_part::<8>(part_size, stride, from, places, rows, to),
                    _ => put_part::<16>(part_size, stride, from, places, rows, to),
                }
            }
        }
        self.rows = rows;
        Ok(true)
    }
}

/// The bits that any row of an index has.
struct LastIndex {
    address: u64,
    bits: u32,
}

/// The physical rows of a column that the rows of a batch read.
#[derive(Copy, Clone)]
enum Places<'a> {
    Listed(&'a [i32]),
    /// This one and those after it.
    From(usize),
    /// This one alone.
    One(usize),
}

impl<'a> Places<'a> {
    /// Those of `rows` rows, if all are among the `physical_rows` first ones and lie in an order
    /// that the loops know.
    ///
    /// # Safety
    /// The index of the column has an entry for each row.
    unsafe fn of(
        desc: &ColumnDesc,
        physical_rows: u64,
        rows: usize,
        last: &mut LastIndex,
    ) -> Option<Self> {
        if desc.index != 0 {
            if !desc.index.is_multiple_of(align_of::<i32>() as u64) {
                return None;
            }
            // SAFETY: forwarded to the caller.
            let index = unsafe { slice::from_raw_parts(desc.index as *const i32, rows) };
            if last.address != desc.index {
                let bits = index.iter().fold(0, |bits, &row| bits | row as u32);
                *last = LastIndex { address: desc.index, bits };
            }
            // Cap at `1 << 31` so negative `i32` indices (whose `u32` cast has bit 31 set)
            // cannot bypass bounds checks on columns with >2^31 physical rows.
            let limit = physical_rows.min(1 << 31);
            // no row is larger than their bits together
            let is_inside = (last.bits as u64) < limit
                || index.iter().all(|&row| ((row as u32) as u64) < limit);
            return is_inside.then_some(Self::Listed(index));
        }
        let first = u64::try_from(desc.identity_start).ok()?;
        match desc.identity_step {
            0 if first < physical_rows => Some(Self::One(first as usize)),
            1 if first + rows as u64 <= physical_rows => Some(Self::From(first as usize)),
            _ => None,
        }
    }
}

/// Copies `size` bytes for each of `rows` rows to the codes at `to`, `CODE` bytes apart, from
/// the values at `from`, `stride` bytes apart.
///
/// # Safety
/// The values and the codes are there, and `places` are rows of the values.
unsafe fn put_part<const CODE: usize>(
    size: usize,
    stride: usize,
    from: *const u8,
    places: Places,
    rows: usize,
    to: *mut u8,
) {
    // SAFETY: forwarded to the caller, in every arm.
    unsafe {
        match (size, stride) {
            (SHORT_TEXT, ENTRY_SIZE) => put::<u32, ENTRY_SIZE, CODE>(from, places, rows, to),
            (LONG_TEXT, ENTRY_SIZE) => put::<u64, ENTRY_SIZE, CODE>(from, places, rows, to),
            (1, _) => put::<u8, 1, CODE>(from, places, rows, to),
            (2, _) => put::<u16, 2, CODE>(from, places, rows, to),
            (4, _) => put::<u32, 4, CODE>(from, places, rows, to),
            (8, _) => put::<u64, 8, CODE>(from, places, rows, to),
            _ => put::<[u64; 2], 16, CODE>(from, places, rows, to),
        }
    }
}

/// # Safety
/// As for [`put_part`], with a `T` as each value.
unsafe fn put<T: Copy, const STRIDE: usize, const CODE: usize>(
    from: *const u8,
    places: Places,
    rows: usize,
    to: *mut u8,
) {
    // SAFETY: forwarded to the caller, in both.
    let value = |place: usize| unsafe { (from.add(place * STRIDE) as *const T).read_unaligned() };
    let write =
        |row: usize, value: T| unsafe { (to.add(row * CODE) as *mut T).write_unaligned(value) };
    match places {
        Places::Listed(index) => {
            for (row, &place) in index.iter().enumerate() {
                write(row, value(place as u32 as usize));
            }
        }
        Places::From(first) => (0..rows).for_each(|row| write(row, value(first + row))),
        Places::One(place) => {
            let value = value(place);
            (0..rows).for_each(|row| write(row, value));
        }
    }
}

// the size of an inlined text lies above the flags
const _: () = assert!((VARCHAR_INLINED | VARCHAR_ASCII | VARCHAR_NULL) >> 4 == 0);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::key_columns::KeyPart;

    /// Reads `rows` codes of a LONG and an INT column with 4 physical rows each, whose rows
    /// `edit` names.
    fn read(rows: usize, is_null_equal: bool, edit: impl Fn(&mut [ColumnDesc; 2])) -> Vec<Code> {
        let tas = TestAllocatorState::new();
        let parts = [SqlType::LONG, SqlType::INT].map(|ty| KeyPart { ty, is_null_equal });
        let shape = KeyShape::new(&parts, &tas.allocator()).unwrap();
        let (longs, ints) = ([10i64, 11, 12, i64::MIN], [-1i32, 1, 2, 3]);
        let long = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: longs.as_ptr() as u64,
            data_size: 32,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let int = ColumnDesc {
            ty: SqlType::INT.code(),
            data: ints.as_ptr() as u64,
            data_size: 16,
            ..long
        };
        let mut columns = [int, long];
        edit(&mut columns);
        let mut codes = KeyCodes::new(&tas.allocator());
        // SAFETY: the columns are there, and so is an index for each row.
        let has_codes = unsafe { codes.read(&shape, &columns, &[1, 0], rows) }.unwrap();
        assert_eq!(codes.has_rows(), has_codes);
        assert!(codes.iter().all(|code| codes.format().is_exact(code)));
        codes.iter().collect()
    }

    const ALL: [Code; 4] = [[10, 0xFFFF_FFFF], [11, 1], [12, 2], [i64::MIN as u64, 3]];

    #[test]
    fn reads_the_rows_that_an_index_or_a_step_names() {
        assert_eq!(read(4, true, |_| ()), ALL);
        assert_eq!(
            read(3, true, |of| of[0].identity_start = 1),
            [[10, 1], [11, 2], [12, 3],]
        );
        let constant =
            |of: &mut [ColumnDesc; 2]| (of[1].identity_start, of[1].identity_step) = (2, 0);
        assert_eq!(
            read(3, true, constant),
            [[12, 0xFFFF_FFFF], [12, 1], [12, 2]]
        );
        let index = [3i32, 0, 0, 2, 1];
        let listed = |of: &mut [ColumnDesc; 2]| {
            for column in of {
                column.index = index.as_ptr() as u64;
            }
        };
        assert_eq!(
            read(5, true, listed),
            [3, 0, 0, 2, 1].map(|row: usize| ALL[row])
        );
        // no code for a row of one column
        let only_one = |of: &mut [ColumnDesc; 2]| of[0].index = index.as_ptr() as u64;
        assert_eq!(
            read(4, true, only_one),
            [
                [10, 3],
                [11, 0xFFFF_FFFF],
                [12, 0xFFFF_FFFF],
                [i64::MIN as u64, 2],
            ]
        );
    }

    /// A batch without codes is for the readers of the columns, which name the error.
    #[test]
    fn a_column_that_does_not_fit_has_no_codes() {
        let none: [Code; 0] = [];
        assert_eq!(read(4, false, |_| ()), none, "a NULL that equals nothing");
        assert_eq!(
            read(5, true, |_| ()),
            none,
            "more rows than the columns have"
        );
        assert_eq!(read(4, true, |of| of[1].identity_start = 1), none);
        assert_eq!(read(4, true, |of| of[1].identity_start = -1), none);
        let down = |of: &mut [ColumnDesc; 2]| (of[0].identity_start, of[0].identity_step) = (3, -1);
        assert_eq!(read(4, true, down), none);
        for index in [[0, 1, 2, 4], [0, -1, 1, 2], [i32::MAX, 0, 0, 0]] {
            let listed = |of: &mut [ColumnDesc; 2]| of[0].index = index.as_ptr() as u64;
            assert_eq!(read(4, true, listed), none, "{index:?}");
        }
        assert_eq!(read(4, true, |of| of[1].data = 0), none);
        assert_eq!(read(4, true, |of| of[1].ty = SqlType::DATE.code()), none);
        assert_eq!(read(4, true, |of| of[1].error_count = 1), none);
        assert_eq!(read(4, true, |of| of[1].layout = layout::COMPACT), none);
        assert_eq!(read(4, true, |of| of[1].layout = layout::VARCHAR), none);
    }

    /// The bytes of a constant lie in the code as those of a column do, and no byte of a batch
    /// before stays in a code.
    #[test]
    fn a_code_has_no_bytes_of_an_earlier_batch() {
        let tas = TestAllocatorState::new();
        let mut codes = KeyCodes::new(&tas.allocator());
        let values = [u64::MAX; 8];
        let mut read = |types: &[SqlType], rows: usize| -> Vec<Code> {
            let parts: Vec<_> = types
                .iter()
                .map(|&ty| KeyPart { ty, is_null_equal: true })
                .collect();
            let shape = KeyShape::new(&parts, &tas.allocator()).unwrap();
            let column = |ty: &SqlType| ColumnDesc {
                layout: layout::FIXED,
                ty: ty.code(),
                data: values.as_ptr() as u64,
                data_size: 64,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            let columns: Vec<_> = types.iter().map(column).collect();
            let own: Vec<u32> = (0..types.len() as u32).collect();
            // SAFETY: the values are there.
            assert!(unsafe { codes.read(&shape, &columns, &own, rows) }.unwrap());
            codes.iter().collect()
        };
        use SqlType as T;
        assert_eq!(read(&[T::UUID], 4), [[u64::MAX, u64::MAX]; 4]);
        assert_eq!(read(&[T::LONG, T::SHORT], 4), [[u64::MAX, 0xFFFF]; 4]);
        assert_eq!(read(&[T::LONG, T::BYTE], 3), [[u64::MAX, 0xFF]; 3]);
        assert_eq!(read(&[T::BYTE, T::SHORT], 3), [[0xFF_FFFF, 0]; 3]);
        assert_eq!(
            read(&[T::BYTE, T::SHORT, T::INT, T::BYTE], 2),
            [[u64::MAX, 0]; 2]
        );
        assert_eq!(
            read(&[T::LONG, T::INT, T::BYTE], 4),
            [[u64::MAX, 0xFF_FFFF_FFFF]; 4]
        );
        assert_eq!(read(&[T::BYTE], 8), [[0xFF, 0]; 8]);
    }

    #[test]
    fn symbol_records_dictionary_and_negative_index_rejected_on_large_columns() {
        let tas = TestAllocatorState::new();
        let shape = KeyShape::new(
            &[KeyPart { ty: SqlType::SYMBOL, is_null_equal: true }],
            &tas.allocator(),
        )
        .unwrap();
        let data = [0i32, 1, 2, 3];
        let col_a = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::SYMBOL.code(),
            data: data.as_ptr() as u64,
            data_size: std::mem::size_of_val(&data) as u64,
            symbols: 0x1000,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let col_b = ColumnDesc { symbols: 0x2000, ..col_a };
        let fmt_a = CodeFormat::of(&shape, &[col_a], &[0], SHORT_TEXT).unwrap();
        let fmt_b = CodeFormat::of(&shape, &[col_b], &[0], SHORT_TEXT).unwrap();
        assert_eq!(fmt_a.parts()[0].dictionary, 0x1000);
        assert_eq!(fmt_b.parts()[0].dictionary, 0x2000);
        assert_ne!(fmt_a, fmt_b);

        // Negative i32 index must be rejected even when `physical_rows > 2^31`.
        let neg_index = [0i32, -1i32, 2i32, 3i32];
        let desc = ColumnDesc {
            index: neg_index.as_ptr() as u64,
            ..ColumnDesc::default()
        };
        let mut last = LastIndex { address: 0, bits: 0 };
        // SAFETY: `neg_index` has 4 readable entries.
        let places = unsafe { Places::of(&desc, 1u64 << 32, neg_index.len(), &mut last) };
        assert!(places.is_none());
    }
}
