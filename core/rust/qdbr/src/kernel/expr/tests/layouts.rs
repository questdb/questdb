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

//! Columns of values that vary in size, in the layouts Java's storage writes,
//! and the values of such outputs.

use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::output::OutputDesc;
use crate::kernel::expr::types::{tag, SqlType};

/// The bytes of a value, or `None` for NULL.
pub type Bytes = Option<Vec<u8>>;

/// The shape of an array and its elements in row-major order, or `None` for
/// NULL.
pub type Shaped = Option<(Vec<i32>, Vec<f64>)>;

/// A column and the memory its descriptor points at.
pub struct Column {
    pub layout: i32,
    pub ty: SqlType,
    pub aux: Vec<u64>,
    pub data: Vec<u8>,
    /// The texts of a VARCHAR_SLICE column.
    _texts: Vec<Vec<u8>>,
}

impl Column {
    fn new(layout: i32, ty: SqlType) -> Self {
        // the data of an ARRAY needs an aligned start, which no other does:
        // a Vec<u8> of some size has one in practice, and `desc` checks it
        Self {
            layout,
            ty,
            aux: vec![],
            data: Vec::with_capacity(1 << 16),
            _texts: vec![],
        }
    }

    /// A native VARCHAR column, as `VarcharTypeDriver.appendValue` writes it.
    pub fn varchar(values: &[Bytes]) -> Self {
        let mut column = Self::new(layout::VARCHAR, SqlType::VARCHAR);
        for value in values {
            let mut entry = [0u8; 16];
            let offset = column.data.len() as u64;
            match value {
                None => entry[0] = 4,
                Some(text) if text.len() <= 9 => {
                    entry[0] = (text.len() as u8) << 4 | (text.is_ascii() as u8) << 1 | 1;
                    entry[1..=text.len()].copy_from_slice(text);
                    // what follows an inlined text is not zero
                    entry[text.len() + 1..10].fill(0xEE);
                }
                Some(text) => {
                    let head = (text.len() as u32) << 4 | (text.is_ascii() as u32) << 1;
                    entry[..4].copy_from_slice(&head.to_le_bytes());
                    entry[4..10].copy_from_slice(&text[..6]);
                    column.data.extend_from_slice(text);
                }
            }
            entry[10..].copy_from_slice(&offset.to_le_bytes()[..6]);
            let words = u128::from_le_bytes(entry);
            column.aux.extend([words as u64, (words >> 64) as u64]);
        }
        column
    }

    /// The VARCHAR column a Parquet decoder leaves.
    pub fn slices(values: &[Bytes]) -> Self {
        let mut column = Self::new(layout::VARCHAR_SLICE, SqlType::VARCHAR);
        for value in values {
            let entry = match value {
                None => [4, 0],
                Some(text) => {
                    column._texts.push(text.clone());
                    let address = column._texts[column._texts.len() - 1].as_ptr() as u64;
                    [
                        (text.len() as u64) << 4 | (text.is_ascii() as u64) << 1,
                        address,
                    ]
                }
            };
            column.aux.extend(entry);
        }
        column
    }

    /// A STRING column over the UTF-16 bytes of its values.
    pub fn strings(values: &[Bytes]) -> Self {
        Self::prefixed(layout::STRING, SqlType::STRING, values, |value| {
            let len = value.as_ref().map_or(-1, |text| text.len() as i32 / 2);
            len.to_le_bytes().to_vec()
        })
    }

    pub fn binary(values: &[Bytes]) -> Self {
        Self::prefixed(layout::BINARY, SqlType::BINARY, values, |value| {
            let len = value.as_ref().map_or(-1, |bytes| bytes.len() as i64);
            len.to_le_bytes().to_vec()
        })
    }

    /// A column of a fixed width over the bytes of its values.
    pub fn fixed(ty: SqlType, values: &[Bytes]) -> Self {
        let mut column = Self::new(layout::FIXED, ty);
        column.data.extend(values.iter().flatten().flatten());
        column
    }

    fn prefixed(
        layout: i32,
        ty: SqlType,
        values: &[Bytes],
        prefix: impl Fn(&Bytes) -> Vec<u8>,
    ) -> Self {
        let mut column = Self::new(layout, ty);
        for value in values {
            column.aux.push(column.data.len() as u64);
            column.data.extend(prefix(value));
            column.data.extend(value.iter().flatten());
        }
        column.aux.push(column.data.len() as u64);
        column
    }

    /// A one-dimensional DOUBLE[] column.
    pub fn arrays(values: &[Option<Vec<f64>>], ty: SqlType) -> Self {
        let shaped = |value: &Vec<f64>| (vec![value.len() as i32], value.clone());
        let values: Vec<Shaped> = values.iter().map(|v| v.as_ref().map(shaped)).collect();
        Self::shaped_arrays(&values, ty)
    }

    /// A DOUBLE array column, as `ArrayTypeDriver` writes it: the entry of each
    /// value holds its shape, the padding to 8 bytes, and the elements. Entries
    /// start at multiples of 4 alone.
    pub fn shaped_arrays(values: &[Shaped], ty: SqlType) -> Self {
        let mut column = Self::new(layout::ARRAY, ty);
        for (row, value) in values.iter().enumerate() {
            // entries that start at a multiple of 4 but not of 8
            if row % 2 == 1 {
                column.data.extend([0xEE; 4]);
            }
            let offset = column.data.len();
            let Some((shape, value)) = value else {
                column.aux.extend([offset as u64, 0]);
                continue;
            };
            column
                .data
                .extend(shape.iter().flat_map(|x| x.to_le_bytes()));
            while !column.data.len().is_multiple_of(8) {
                column.data.push(0);
            }
            for element in value {
                column.data.extend(element.to_le_bytes());
            }
            let size = (column.data.len() - offset) as u64;
            // every third entry names its type
            let entry_ty = if row % 3 == 0 {
                ty.code() as u32 as u64
            } else {
                0
            };
            column.aux.extend([offset as u64, size | entry_ty << 32]);
        }
        column
    }

    /// An ARRAY column whose non-null entries are already serialized array bytes (shape + pad + data).
    pub fn raw_arrays(values: &[Bytes], ty: SqlType) -> Self {
        let mut column = Self::new(layout::ARRAY, ty);
        for value in values {
            while !column.data.len().is_multiple_of(8) {
                column.data.push(0);
            }
            let offset = column.data.len();
            match value {
                None => column.aux.extend([offset as u64, 0]),
                Some(entry) => {
                    column.data.extend(entry);
                    let size = entry.len() as u64;
                    column
                        .aux
                        .extend([offset as u64, size | (ty.code() as u32 as u64) << 32]);
                }
            }
        }
        column
    }

    /// The column of the one value `value` of a slot: the units of a text, the bytes
    /// of a BINARY or a fixed width, or the data entry of an array of the type `ty`,
    /// which `declared`, the type of the slot, may not tell.
    pub fn of_value(declared: SqlType, ty: SqlType, value: Bytes) -> Self {
        let column = match (declared.tag(), &value) {
            (tag::VARCHAR, _) => Self::varchar(&[value]),
            (tag::STRING, _) => Self::strings(&[value]),
            (tag::BINARY, _) => Self::binary(&[value]),
            (_, None) => Self::new(layout::ABSENT, declared),
            (tag::ARRAY, Some(entry)) => {
                let mut column = Self::new(layout::ARRAY, declared);
                column.data.extend(entry);
                let size = entry.len() as u64;
                column
                    .aux
                    .extend([0, size | (ty.code() as u32 as u64) << 32]);
                column
            }
            _ => Self::fixed(declared, &[value]),
        };
        Self { ty: declared, ..column }
    }

    /// The column, read row for row.
    pub fn desc(&self) -> ColumnDesc {
        assert_eq!(self.data.as_ptr() as usize % 8, 0);
        ColumnDesc {
            layout: self.layout,
            ty: self.ty.code(),
            data: self.data.as_ptr() as u64,
            data_size: self.data.len() as u64,
            aux: self.aux.as_ptr() as u64,
            aux_size: self.aux.len() as u64 * 8,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }
}

/// The UTF-16 bytes of `text`.
pub fn utf16(text: &str) -> Vec<u8> {
    text.encode_utf16().flat_map(u16::to_le_bytes).collect()
}

/// `size` bytes at `address`.
fn bytes_at(address: u64, size: usize) -> Vec<u8> {
    if size == 0 {
        return vec![];
    }
    // SAFETY: the tests read outputs before the next evaluation.
    unsafe { std::slice::from_raw_parts(address as *const u8, size) }.to_vec()
}

fn word<const N: usize>(address: u64) -> [u8; N] {
    let mut out = [0; N];
    out.copy_from_slice(&bytes_at(address, N));
    out
}

/// The arrays of `dims` dimensions of an output of `rows` rows.
pub fn read_arrays(output: &OutputDesc, rows: usize, dims: usize) -> Vec<Shaped> {
    assert_eq!(output.layout, layout::ARRAY);
    let held = output.rows as usize;
    assert!(held == rows || held == 1, "{held} rows of {rows}");
    assert_eq!(output.aux_size as usize, held * 16);
    let one = |row: usize| -> Shaped {
        let entry = output.aux + row as u64 * 16;
        let offset = u64::from_le_bytes(word(entry));
        let size = u32::from_le_bytes(word(entry + 8)) as u64;
        if size == 0 {
            return None;
        }
        assert!(offset + size <= output.data_size);
        let start = output.data + offset;
        let shape: Vec<i32> = (0..dims as u64)
            .map(|dim| i32::from_le_bytes(word(start + dim * 4)))
            .collect();
        let count: usize = shape.iter().map(|&len| len as usize).product();
        // the reader aligns the elements from the start of the data
        let elements = (offset + dims as u64 * 4).next_multiple_of(8);
        assert_eq!(elements + count as u64 * 8, offset + size);
        let bytes = bytes_at(output.data + elements, count * 8);
        let values = bytes.as_chunks::<8>().0;
        Some((
            shape,
            values.iter().map(|x| f64::from_le_bytes(*x)).collect(),
        ))
    };
    let values: Vec<Shaped> = (0..held).map(one).collect();
    (0..rows).map(|row| values[row % held].clone()).collect()
}

/// The values of an output of `rows` rows, read as Java reads its layout: the
/// bytes of a text or a BINARY, and the elements of an ARRAY.
pub fn read(output: &OutputDesc, rows: usize) -> Vec<Bytes> {
    let held = output.rows as usize;
    assert!(held == rows || held == 1, "{held} rows of {rows}");
    let one = |row: usize| -> Bytes {
        let entry = |size: usize| {
            assert!((row + 1) * size <= output.aux_size as usize);
            output.aux + (row * size) as u64
        };
        let in_data = |offset: u64, size: usize| {
            assert!(offset + size as u64 <= output.data_size);
            bytes_at(output.data + offset, size)
        };
        match output.layout {
            layout::VARCHAR_SLICE => {
                let head = u32::from_le_bytes(word(entry(16)));
                let text = bytes_at(
                    u64::from_le_bytes(word(entry(16) + 8)),
                    (head >> 4) as usize,
                );
                assert!(head & 2 == 0 || text.is_ascii());
                (head & 4 == 0).then_some(text)
            }
            layout::STRING => {
                let offset = u64::from_le_bytes(word(entry(8)));
                let len = i32::from_le_bytes(in_data(offset, 4).try_into().unwrap());
                (len >= 0).then(|| in_data(offset + 4, len as usize * 2))
            }
            layout::BINARY => {
                let offset = u64::from_le_bytes(word(entry(8)));
                let len = i64::from_le_bytes(in_data(offset, 8).try_into().unwrap());
                (len >= 0).then(|| in_data(offset + 8, len as usize))
            }
            layout::ARRAY => {
                let offset = u64::from_le_bytes(word(entry(16)));
                let size = u32::from_le_bytes(word(entry(16) + 8)) as usize;
                if size == 0 {
                    return None;
                }
                assert!(offset + size as u64 <= output.data_size);
                let count = i32::from_le_bytes(in_data(offset, 4).try_into().unwrap());
                // the reader aligns the elements from the start of the data
                let elements = (offset + 4).next_multiple_of(8);
                assert_eq!(elements + count as u64 * 8, offset + size as u64);
                Some(in_data(elements, count as usize * 8))
            }
            other => panic!("layout {other}"),
        }
    };
    let values: Vec<Bytes> = (0..held).map(one).collect();
    (0..rows).map(|row| values[row % held].clone()).collect()
}

/// `Mapping::placed` (via `input::load_placed`) allows null data/aux pointers when
/// `placed.rows == 0` across fixed, compact, and variable-width column layouts.
#[test]
fn load_placed_allows_zero_rows_with_null_memory() {
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::input::{load_placed, Placed};
    use crate::kernel::expr::vector::OwnedVector;

    let tas = TestAllocatorState::new();
    let cases = [
        (SqlType::LONG, layout::FIXED),
        (SqlType::decimal(20, 2), layout::COMPACT),
        (SqlType::VARCHAR, layout::VARCHAR),
        (SqlType::VARCHAR, layout::VARCHAR_SLICE),
        (SqlType::STRING, layout::STRING),
        (SqlType::BINARY, layout::BINARY),
        (SqlType::double_array(1), layout::ARRAY),
    ];
    for (ty, col_layout) in cases {
        let desc = ColumnDesc {
            layout: col_layout,
            ty: ty.code(),
            data: 0,
            data_size: 0,
            aux: 0,
            aux_size: 0,
            index: 0,
            identity_start: 0,
            identity_step: 1,
            errors: 0,
            error_count: 0,
            symbols: 0,
            slice_pages: 0,
            slice_pages_count: 0,
        };
        let placed = Placed {
            rows: 0,
            moves: std::iter::empty::<(usize, usize)>(),
            is_last: true,
        };
        let mut out = OwnedVector::new(ty.vector_width().unwrap(), tas.allocator());
        // SAFETY: `placed.rows == 0` and `placed.moves` is empty, so no memory is read.
        unsafe { load_placed(&desc, 0, &placed, ty, 0, true, &mut out) }
            .unwrap_or_else(|err| panic!("{ty} layout {col_layout}: {err:?}"));
    }
}
