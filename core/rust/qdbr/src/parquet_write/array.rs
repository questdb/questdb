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

use crate::parquet::util::{align8b, ARRAY_NDIMS_LIMIT};
use parquet2::compression::CompressionOptions;
use parquet2::metadata::Descriptor;
use parquet2::page::{DataPage, DataPageHeader, DataPageHeaderV1, DataPageHeaderV2};
use parquet2::statistics::ParquetStatistics;
use parquet2::write::Version;
use qdb_core::col_driver::ArrayAuxEntry;
use std::mem;

use parquet2::encoding::{delta_bitpacked, Encoding};
use parquet2::page::Page;
use parquet2::schema::types::PrimitiveType;

use super::util::ArrayStats;
use crate::allocator::AcVec;
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_write::file::WriteOptions;
use crate::parquet_write::util::{
    build_plain_page, encode_group_levels, encode_primitive_def_levels, ExactSizedIter,
};

const HEADER_SIZE_NULL: [u8; 8] = [0u8, 0u8, 0u8, 0u8, 0u8, 0u8, 0u8, 0u8];

#[inline]
fn read_aux_entry(bytes: &[u8; 16]) -> ArrayAuxEntry {
    // SAFETY: `ArrayAuxEntry` is `#[repr(transparent)]` over `u128` (16 bytes),
    // every bit pattern is valid, and `read_unaligned` handles 1-byte alignment.
    unsafe { std::ptr::read_unaligned(bytes.as_ptr().cast::<ArrayAuxEntry>()) }
}

#[derive(Clone, Copy)]
struct ArrayShape {
    dims: [i32; ARRAY_NDIMS_LIMIT],
    len: usize,
}

impl ArrayShape {
    #[inline]
    fn as_slice(&self) -> &[i32] {
        &self.dims[..self.len]
    }
}

#[derive(Clone, Copy)]
enum ArrayF64Slice<'a> {
    Aligned(&'a [f64]),
    Unaligned(&'a [u8]),
}

impl<'a> ArrayF64Slice<'a> {
    #[inline]
    fn len(self) -> usize {
        match self {
            ArrayF64Slice::Aligned(s) => s.len(),
            ArrayF64Slice::Unaligned(b) => b.len() / size_of::<f64>(),
        }
    }

    #[inline]
    fn is_empty(self) -> bool {
        self.len() == 0
    }

    #[inline]
    fn get(self, index: usize) -> f64 {
        match self {
            ArrayF64Slice::Aligned(s) => s[index],
            ArrayF64Slice::Unaligned(b) => {
                let off = index * size_of::<f64>();
                f64::from_le_bytes(b[off..off + size_of::<f64>()].try_into().unwrap())
            }
        }
    }
}

// Helper struct for array data access
struct ArrayDataParser<'a> {
    data: &'a [u8],
    dim: usize,
    data_offset: usize,
}

impl<'a> ArrayDataParser<'a> {
    fn get_array_data(
        &self,
        entry: ArrayAuxEntry,
    ) -> ParquetResult<Option<(ArrayShape, ArrayF64Slice<'a>)>> {
        let size = entry.size() as usize;
        if size == 0 {
            return Ok(None);
        }
        let offset = usize::try_from(entry.offset()).map_err(|_| {
            fmt_err!(
                Layout,
                "Data corruption in ARRAY column: offset {} exceeds addressable range",
                entry.offset()
            )
        })?;
        let end = offset.checked_add(size).ok_or_else(|| {
            fmt_err!(
                Layout,
                "Data corruption in ARRAY column: offset {offset} + size {size} overflows"
            )
        })?;
        if end > self.data.len() {
            return Err(fmt_err!(
                Layout,
                "Data corruption in ARRAY column: range {offset}..{end} exceeds data length {}",
                self.data.len()
            ));
        }
        if size < self.data_offset {
            return Err(fmt_err!(
                Layout,
                "Data corruption in ARRAY column: entry size {size} smaller than data offset {}",
                self.data_offset
            ));
        }
        let arr = &self.data[offset..end];
        let mut dims = [0i32; ARRAY_NDIMS_LIMIT];
        for (i, d) in dims[..self.dim].iter_mut().enumerate() {
            let off = i * size_of::<i32>();
            *d = i32::from_le_bytes(arr[off..off + size_of::<i32>()].try_into().unwrap());
        }
        let shape = ArrayShape { dims, len: self.dim };
        let values_bytes = &arr[self.data_offset..];
        if !values_bytes.len().is_multiple_of(size_of::<f64>()) {
            return Err(fmt_err!(
                Layout,
                "Data corruption in ARRAY column: values byte length {} is not a multiple of 8",
                values_bytes.len()
            ));
        }
        let values = if (values_bytes.as_ptr() as usize).is_multiple_of(align_of::<f64>()) {
            // SAFETY: Alignment to `f64` and length multiple of `size_of::<f64>()` are checked
            // above; every 8-byte pattern is a valid `f64`.
            ArrayF64Slice::Aligned(unsafe {
                std::slice::from_raw_parts(
                    values_bytes.as_ptr().cast::<f64>(),
                    values_bytes.len() / size_of::<f64>(),
                )
            })
        } else {
            ArrayF64Slice::Unaligned(values_bytes)
        };
        Ok(Some((shape, values)))
    }
}

// Helper struct for raw array data access
struct RawArrayDataParser<'a> {
    data: &'a [u8],
}

impl<'a> RawArrayDataParser<'a> {
    fn get_raw_array_data(&self, entry: ArrayAuxEntry) -> ParquetResult<Option<&'a [u8]>> {
        let size = entry.size() as usize;
        if size == 0 {
            return Ok(None);
        }
        let offset = usize::try_from(entry.offset()).map_err(|_| {
            fmt_err!(
                Layout,
                "Data corruption in ARRAY column: offset {} exceeds addressable range",
                entry.offset()
            )
        })?;
        let end = offset.checked_add(size).ok_or_else(|| {
            fmt_err!(
                Layout,
                "Data corruption in ARRAY column: offset {offset} + size {size} overflows"
            )
        })?;
        if end > self.data.len() {
            return Err(fmt_err!(
                Layout,
                "Data corruption in ARRAY column: range {offset}..{end} exceeds data length {}",
                self.data.len()
            ));
        }
        Ok(Some(&self.data[offset..end]))
    }
}

// generates rep levels values for the given array shape and number of elements
#[derive(Clone, Copy)]
struct RepLevelsIterator {
    shape: [i32; ARRAY_NDIMS_LIMIT],
    shape_len: usize,
    data_len: usize,
    flat_index: usize,
    nd_indexes: [i32; ARRAY_NDIMS_LIMIT],
}

impl RepLevelsIterator {
    pub fn new(shape: &[i32], data_len: usize) -> Self {
        let mut dims = [0_i32; ARRAY_NDIMS_LIMIT];
        let len = shape.len().min(ARRAY_NDIMS_LIMIT);
        dims[..len].copy_from_slice(&shape[..len]);
        RepLevelsIterator {
            shape: dims,
            shape_len: len,
            data_len,
            flat_index: 0,
            nd_indexes: [0_i32; ARRAY_NDIMS_LIMIT],
        }
    }

    // returns single zero item
    pub fn new_single() -> Self {
        RepLevelsIterator {
            shape: [0_i32; ARRAY_NDIMS_LIMIT],
            shape_len: 0,
            data_len: 1,
            flat_index: 0,
            nd_indexes: [0_i32; ARRAY_NDIMS_LIMIT],
        }
    }

    /// Calculates repetition level of the next element.
    /// To do that, increments nd_indexes and returns the index of the lowest dimension
    /// where nd_indexes values had an overflow.
    ///
    /// E.g. for the shapes of [2, 3] and initial nd_indexes of [0, 2],
    /// the incremented nd_indexes value will be [1, 0] and the returned value will be 0.
    fn next_rep_level(&mut self) -> u32 {
        for i in (0..self.shape_len).rev() {
            self.nd_indexes[i] += 1;
            if self.nd_indexes[i] < self.shape[i] {
                return (i + 1) as u32;
            } else {
                // we've got an overflow in i-th dimension,
                // so carry on to the previous dimension
                self.nd_indexes[i] = 0;
            }
        }
        0
    }
}

impl Iterator for RepLevelsIterator {
    type Item = u32;

    fn next(&mut self) -> Option<Self::Item> {
        if self.flat_index >= self.data_len {
            return None;
        }

        let rep_level = if self.flat_index == 0 {
            0 // First element always has repetition level 0
        } else {
            self.next_rep_level()
        };
        self.flat_index += 1;

        Some(rep_level)
    }
}

const DEF_LEVELS_STUB_DATA: [f64; 1] = [42.0];

// Branch-free def-level iterator for pages without nested empty ND arrays.
#[derive(Clone, Copy)]
struct DefLevelsIterator<'a> {
    max_def_level: u32,
    data: ArrayF64Slice<'a>,
    flat_index: usize,
}

impl<'a> DefLevelsIterator<'a> {
    #[cfg(test)]
    pub fn new(data: &'a [f64], max_def_level: u32) -> Self {
        Self::from_slice(ArrayF64Slice::Aligned(data), max_def_level)
    }

    pub fn from_slice(data: ArrayF64Slice<'a>, max_def_level: u32) -> Self {
        DefLevelsIterator { max_def_level, data, flat_index: 0 }
    }

    pub fn new_single(max_def_level: u32) -> Self {
        DefLevelsIterator {
            max_def_level,
            data: ArrayF64Slice::Aligned(&DEF_LEVELS_STUB_DATA),
            flat_index: 0,
        }
    }
}

impl Iterator for DefLevelsIterator<'_> {
    type Item = u32;

    fn next(&mut self) -> Option<Self::Item> {
        if self.flat_index >= self.data.len() {
            return None;
        }

        let def_level = if self.data.get(self.flat_index).is_nan() {
            self.max_def_level - 1
        } else {
            self.max_def_level
        };
        self.flat_index += 1;

        Some(def_level)
    }
}

/// Maximum number of repetition/definition level entries emitted to preserve
/// leading non-zero dimensions of a single zero-element array (e.g. `[2, 0]`).
/// Shapes whose leading product exceeds this cap (or overflows `usize`) collapse
/// to a single empty outer list `(0, 1)` to prevent unbounded level expansion,
/// OOM, and `i32` page-header overflow.
const MAX_EMPTY_ARRAY_PREFIX_LEVELS: usize = 1024;

/// For a zero-element array, returns `(k, count)` where `k` is the index of
/// the first zero dimension and `count` is the product of `shape[..k]`
/// (or 1 when `k == 0`). Collapses to `(0, 1)` if the product overflows
/// `usize` or exceeds [`MAX_EMPTY_ARRAY_PREFIX_LEVELS`].
#[inline]
fn empty_array_prefix(shape: &[i32]) -> (usize, usize) {
    let mut count = 1usize;
    for (i, &dim) in shape.iter().enumerate() {
        if dim <= 0 {
            return (i, count);
        }
        match count.checked_mul(dim as usize) {
            Some(next) if next <= MAX_EMPTY_ARRAY_PREFIX_LEVELS => count = next,
            _ => return (0, 1),
        }
    }
    (0, 1)
}

// Def-level iterator used only when a page contains nested empty ND arrays (e.g. [2, 0]).
#[derive(Clone, Copy)]
enum NestedDefLevelsIterator<'a> {
    Values {
        max_def_level: u32,
        data: ArrayF64Slice<'a>,
        flat_index: usize,
    },
    Repeated {
        def_level: u32,
        remaining: usize,
    },
}

impl<'a> NestedDefLevelsIterator<'a> {
    pub fn from_slice(data: ArrayF64Slice<'a>, max_def_level: u32) -> Self {
        NestedDefLevelsIterator::Values { max_def_level, data, flat_index: 0 }
    }

    pub fn new_single(def_level: u32) -> Self {
        NestedDefLevelsIterator::Repeated { def_level, remaining: 1 }
    }

    pub fn new_repeated(def_level: u32, count: usize) -> Self {
        NestedDefLevelsIterator::Repeated { def_level, remaining: count }
    }
}

impl Iterator for NestedDefLevelsIterator<'_> {
    type Item = u32;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            NestedDefLevelsIterator::Values { max_def_level, data, flat_index } => {
                if *flat_index >= data.len() {
                    return None;
                }
                let def_level = if data.get(*flat_index).is_nan() {
                    *max_def_level - 1
                } else {
                    *max_def_level
                };
                *flat_index += 1;
                Some(def_level)
            }
            NestedDefLevelsIterator::Repeated { def_level, remaining } => {
                if *remaining == 0 {
                    return None;
                }
                *remaining -= 1;
                Some(*def_level)
            }
        }
    }
}

// encodes array as nested lists
pub fn array_to_page(
    // inner-most type of the array group field
    primitive_type: PrimitiveType,
    dim: usize,
    aux: &[[u8; 16]],
    data: &[u8],
    column_top: usize,
    options: WriteOptions,
    encoding: Encoding,
) -> ParquetResult<Page> {
    assert_eq!(
        mem::size_of::<ArrayAuxEntry>(),
        16,
        "size_of(ArrayAuxEntry) is not 16"
    );

    if dim > ARRAY_NDIMS_LIMIT {
        return Err(fmt_err!(
            Unsupported,
            "too large number of array dimensions {dim}"
        ));
    }

    let num_rows = column_top + aux.len();
    let mut buffer = vec![];
    let mut null_count = 0usize;

    let shape_size = 4 * dim;
    // data offset is aligned to 8 bytes
    let data_offset = align8b(shape_size);

    let parser = ArrayDataParser { data, dim, data_offset };

    // Validate all aux entries and calculate lengths of rep and def levels ahead of time.
    let mut num_values = column_top;
    let mut has_nested_empty = false;
    for raw_entry in aux.iter() {
        let entry = read_aux_entry(raw_entry);
        let add = if let Some((shape, arr_data)) = parser.get_array_data(entry)? {
            if arr_data.is_empty() {
                let (k, count) = empty_array_prefix(shape.as_slice());
                if k > 0 {
                    has_nested_empty = true;
                }
                count
            } else {
                arr_data.len()
            }
        } else {
            null_count += 1;
            1
        };
        num_values = num_values
            .checked_add(add)
            .ok_or_else(|| fmt_err!(InvalidLayout, "array page level count overflow"))?;
    }
    if i32::try_from(num_values).is_err() {
        return Err(fmt_err!(
            InvalidLayout,
            "array page num_values {num_values} exceeds i32::MAX"
        ));
    }

    let max_rep_level = dim as u32;
    let max_def_level = (dim + 2) as u32;
    let repetition_levels_byte_length;

    if !has_nested_empty {
        let rep_levels_iter = (0..num_rows).flat_map(|i| {
            if i < column_top {
                RepLevelsIterator::new_single()
            } else {
                let entry = read_aux_entry(&aux[i - column_top]);
                match parser.get_array_data(entry).expect("validated in pass 1") {
                    Some((shape, data)) => {
                        if data.is_empty() {
                            RepLevelsIterator::new_single()
                        } else {
                            RepLevelsIterator::new(shape.as_slice(), data.len())
                        }
                    }
                    None => RepLevelsIterator::new_single(),
                }
            }
        });
        encode_group_levels(
            &mut buffer,
            rep_levels_iter,
            num_values,
            max_rep_level,
            options.version,
        )?;
        repetition_levels_byte_length = buffer.len();

        let def_levels_iter = (0..num_rows).flat_map(|i| {
            if i < column_top {
                DefLevelsIterator::new_single(0)
            } else {
                let entry = read_aux_entry(&aux[i - column_top]);
                match parser.get_array_data(entry).expect("validated in pass 1") {
                    Some((_shape, data)) => {
                        if data.is_empty() {
                            DefLevelsIterator::new_single(1)
                        } else {
                            DefLevelsIterator::from_slice(data, max_def_level)
                        }
                    }
                    None => DefLevelsIterator::new_single(0),
                }
            }
        });
        encode_group_levels(
            &mut buffer,
            def_levels_iter,
            num_values,
            max_def_level,
            options.version,
        )?;
    } else {
        let rep_levels_iter = (0..num_rows).flat_map(|i| {
            if i < column_top {
                RepLevelsIterator::new_single()
            } else {
                let entry = read_aux_entry(&aux[i - column_top]);
                match parser.get_array_data(entry).expect("validated in pass 1") {
                    Some((shape, data)) => {
                        let shape_slice = shape.as_slice();
                        if data.is_empty() {
                            let (k, count) = empty_array_prefix(shape_slice);
                            if k == 0 {
                                RepLevelsIterator::new_single()
                            } else {
                                RepLevelsIterator::new(&shape_slice[..k], count)
                            }
                        } else {
                            RepLevelsIterator::new(shape_slice, data.len())
                        }
                    }
                    None => RepLevelsIterator::new_single(),
                }
            }
        });
        encode_group_levels(
            &mut buffer,
            rep_levels_iter,
            num_values,
            max_rep_level,
            options.version,
        )?;
        repetition_levels_byte_length = buffer.len();

        let def_levels_iter = (0..num_rows).flat_map(|i| {
            if i < column_top {
                NestedDefLevelsIterator::new_single(0)
            } else {
                let entry = read_aux_entry(&aux[i - column_top]);
                match parser.get_array_data(entry).expect("validated in pass 1") {
                    Some((shape, data)) => {
                        if data.is_empty() {
                            let (k, count) = empty_array_prefix(shape.as_slice());
                            NestedDefLevelsIterator::new_repeated((k + 1) as u32, count)
                        } else {
                            NestedDefLevelsIterator::from_slice(data, max_def_level)
                        }
                    }
                    None => NestedDefLevelsIterator::new_single(0),
                }
            }
        });
        encode_group_levels(
            &mut buffer,
            def_levels_iter,
            num_values,
            max_def_level,
            options.version,
        )?;
    }

    let definition_levels_byte_length = buffer.len() - repetition_levels_byte_length;

    match encoding {
        Encoding::Plain => {
            encode_data_plain_streaming(aux, &parser, &mut buffer)?;
        }
        _ => {
            return Err(fmt_err!(
                Unsupported,
                "unsupported encoding {encoding:?} while writing an array column"
            ));
        }
    };

    let null_count = column_top + null_count;
    let stats = ArrayStats::new(null_count);
    build_array_page(
        primitive_type,
        buffer,
        num_values,
        num_rows,
        null_count,
        repetition_levels_byte_length,
        definition_levels_byte_length,
        if options.write_statistics {
            Some(stats.into_parquet_stats())
        } else {
            None
        },
        options,
        encoding,
    )
    .map(Page::Data)
}

// Streaming version that processes arrays on-demand without intermediate allocation
fn encode_data_plain_streaming(
    aux: &[[u8; 16]],
    parser: &ArrayDataParser,
    buffer: &mut Vec<u8>,
) -> ParquetResult<()> {
    for raw_entry in aux.iter() {
        let entry = read_aux_entry(raw_entry);
        if let Some((_shape, data)) = parser.get_array_data(entry)? {
            for idx in 0..data.len() {
                let v = data.get(idx);
                if !v.is_nan() {
                    buffer.extend_from_slice(&v.to_le_bytes());
                }
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn build_array_page(
    // inner-most type of array group field
    primitive_type: PrimitiveType,
    buffer: Vec<u8>,
    num_values: usize,
    num_rows: usize,
    null_count: usize,
    repetition_levels_byte_length: usize,
    definition_levels_byte_length: usize,
    statistics: Option<ParquetStatistics>,
    options: WriteOptions,
    encoding: Encoding,
) -> ParquetResult<DataPage> {
    let num_values_i32 = i32::try_from(num_values).map_err(|_| {
        fmt_err!(
            InvalidLayout,
            "array page num_values {num_values} exceeds i32::MAX"
        )
    })?;
    let header = match options.version {
        Version::V1 => DataPageHeader::V1(DataPageHeaderV1 {
            num_values: num_values_i32,
            encoding: encoding.into(),
            definition_level_encoding: Encoding::Rle.into(),
            repetition_level_encoding: Encoding::Rle.into(),
            statistics,
        }),
        Version::V2 => DataPageHeader::V2(DataPageHeaderV2 {
            num_values: num_values_i32,
            encoding: encoding.into(),
            num_nulls: null_count as i32,
            num_rows: num_rows as i32,
            definition_levels_byte_length: definition_levels_byte_length as i32,
            repetition_levels_byte_length: repetition_levels_byte_length as i32,
            is_compressed: Some(options.compression != CompressionOptions::Uncompressed),
            statistics,
        }),
    };
    Ok(DataPage::new(
        header,
        buffer,
        Descriptor {
            primitive_type,
            // max level values are ignored and recalculated for group types
            max_def_level: 0,
            max_rep_level: 0,
        },
        Some(num_rows),
    ))
}

// encodes in native QDB format
pub fn array_to_raw_page(
    aux: &[[u8; 16]],
    data: &[u8],
    column_top: usize,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    encoding: Encoding,
) -> ParquetResult<Page> {
    assert_eq!(
        mem::size_of::<ArrayAuxEntry>(),
        16,
        "size_of(ArrayAuxEntry) is not 16"
    );

    let num_rows = column_top + aux.len();
    let mut buffer = vec![];
    let mut null_count = 0usize;

    let raw_parser = RawArrayDataParser { data };

    // Validate all aux entries and count nulls during streaming.
    for raw_entry in aux.iter() {
        let entry = read_aux_entry(raw_entry);
        if raw_parser.get_raw_array_data(entry)?.is_none() {
            null_count += 1;
        }
    }

    let def_levels_iter = (0..num_rows).map(|i| {
        i >= column_top
            && raw_parser
                .get_raw_array_data(read_aux_entry(&aux[i - column_top]))
                .expect("validated in pass 1")
                .is_some()
    });
    encode_primitive_def_levels(&mut buffer, def_levels_iter, num_rows, options.version)?;

    let definition_levels_byte_length = buffer.len();

    match encoding {
        Encoding::Plain => {
            encode_raw_plain_streaming(aux, &raw_parser, &mut buffer)?;
        }
        Encoding::DeltaLengthByteArray => {
            encode_raw_delta_streaming(aux, &raw_parser, null_count, &mut buffer)?;
        }
        _ => {
            return Err(fmt_err!(
                Unsupported,
                "unsupported encoding {encoding:?} while writing an array column"
            ));
        }
    };

    let null_count = column_top + null_count;
    let stats = ArrayStats::new(null_count);
    build_plain_page(
        buffer,
        num_rows,
        null_count,
        definition_levels_byte_length,
        if options.write_statistics {
            Some(stats.into_parquet_stats())
        } else {
            None
        },
        primitive_type,
        options,
        encoding,
        false,
    )
    .map(Page::Data)
}

// Streaming versions that process arrays on-demand
fn encode_raw_plain_streaming(
    aux: &[[u8; 16]],
    raw_parser: &RawArrayDataParser,
    buffer: &mut Vec<u8>,
) -> ParquetResult<()> {
    for raw_entry in aux.iter() {
        let entry = read_aux_entry(raw_entry);
        if let Some(arr) = raw_parser.get_raw_array_data(entry)? {
            let len = (arr.len() as u32).to_le_bytes();
            buffer.extend_from_slice(&len);
            buffer.extend_from_slice(arr);
        }
    }
    Ok(())
}

fn encode_raw_delta_streaming(
    aux: &[[u8; 16]],
    raw_parser: &RawArrayDataParser,
    null_count: usize,
    buffer: &mut Vec<u8>,
) -> ParquetResult<()> {
    // First pass: collect lengths
    let lengths = aux.iter().filter_map(|raw_entry| {
        raw_parser
            .get_raw_array_data(read_aux_entry(raw_entry))
            .expect("validated in pass 1")
            .map(|arr| arr.len() as i64)
    });
    let lengths = ExactSizedIter::new(lengths, aux.len() - null_count);
    delta_bitpacked::encode(lengths, buffer);

    // Second pass: write data
    for raw_entry in aux.iter() {
        let entry = read_aux_entry(raw_entry);
        if let Some(arr) = raw_parser.get_raw_array_data(entry)? {
            buffer.extend_from_slice(arr);
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::needless_range_loop)]
pub fn calculate_array_shape(
    shape: &mut [u32; ARRAY_NDIMS_LIMIT],
    max_rep_level: u32,
    rep_levels: &[u32],
) {
    if rep_levels.is_empty() {
        return;
    }

    let max_rep_level = max_rep_level as usize;

    let mut counts = [0_u32; ARRAY_NDIMS_LIMIT];

    match max_rep_level {
        // Common case optimization for small dimensions - unrolled loops
        1 => {
            shape[0] = rep_levels.len() as u32;
        }
        2 => {
            for &rep_level in rep_levels {
                let rep_level = rep_level.max(1) as usize;

                if rep_level < 2 {
                    counts[0] += 1;
                    counts[1] = 1;
                } else {
                    counts[1] += 1;
                }

                shape[1] = shape[1].max(counts[1]);
            }
            shape[0] = shape[0].max(counts[0]);
        }
        3 => {
            for &rep_level in rep_levels {
                let rep_level = rep_level.max(1) as usize;

                if rep_level < 2 {
                    counts[0] += 1;
                    counts[1] = 0;
                }
                if rep_level < 3 {
                    counts[1] += 1;
                    counts[2] = 1;
                } else {
                    counts[2] += 1;
                }

                shape[1] = shape[1].max(counts[1]);
                shape[2] = shape[2].max(counts[2]);
            }
            shape[0] = shape[0].max(counts[0]);
        }
        4 => {
            for &rep_level in rep_levels {
                let rep_level = rep_level.max(1) as usize;

                if rep_level < 2 {
                    counts[0] += 1;
                    counts[1] = 0;
                }
                if rep_level < 3 {
                    counts[1] += 1;
                    counts[2] = 0;
                }
                if rep_level < 4 {
                    counts[2] += 1;
                    counts[3] = 1;
                } else {
                    counts[3] += 1;
                }

                shape[1] = shape[1].max(counts[1]);
                shape[2] = shape[2].max(counts[2]);
                shape[3] = shape[3].max(counts[3]);
            }
            shape[0] = shape[0].max(counts[0]);
        }
        _ => {
            // General case for higher dimensions
            let mut last_rep_level = max_rep_level;
            for dim in 0..max_rep_level {
                shape[dim] = 1;
            }
            for &rep_level in rep_levels {
                let rep_level = rep_level.max(1) as usize;
                // Increment count at the deepest level (where actual values are)
                counts[rep_level - 1] += 1;
                shape[rep_level - 1] = shape[rep_level - 1].max(counts[rep_level - 1]);
                for dim in rep_level..last_rep_level {
                    // Reset counts for dimensions deeper than repetition level
                    counts[dim] = 1;
                }
                last_rep_level = rep_level;
            }
        }
    }
}

pub fn append_raw_array(
    aux_mem: &mut AcVec<u8>,
    data_mem: &mut AcVec<u8>,
    value: &[u8],
) -> ParquetResult<()> {
    let value_size = value.len();
    aux_mem.extend_from_slice(&data_mem.len().to_le_bytes())?;
    aux_mem.extend_from_slice(&value_size.to_le_bytes())?;
    data_mem.extend_from_slice(value)?;
    Ok(())
}

pub fn append_array_null(aux_mem: &mut AcVec<u8>, data_mem: &[u8]) -> ParquetResult<()> {
    aux_mem.extend_from_slice(&data_mem.len().to_le_bytes())?;
    aux_mem.extend_from_slice(&HEADER_SIZE_NULL)?;
    Ok(())
}

pub fn append_array_nulls(
    aux_mem: &mut AcVec<u8>,
    data_mem: &[u8],
    count: usize,
) -> ParquetResult<()> {
    match count {
        0 => Ok(()),
        1 => append_array_null(aux_mem, data_mem),
        2 => {
            append_array_null(aux_mem, data_mem)?;
            append_array_null(aux_mem, data_mem)
        }
        3 => {
            append_array_null(aux_mem, data_mem)?;
            append_array_null(aux_mem, data_mem)?;
            append_array_null(aux_mem, data_mem)
        }
        4 => {
            append_array_null(aux_mem, data_mem)?;
            append_array_null(aux_mem, data_mem)?;
            append_array_null(aux_mem, data_mem)?;
            append_array_null(aux_mem, data_mem)
        }
        _ => {
            const ENTRY_SIZE: usize = 16; // 8 bytes offset + 8 bytes header

            let mut null_entry = [0u8; ENTRY_SIZE];
            null_entry[..8].copy_from_slice(&data_mem.len().to_le_bytes());
            let base = aux_mem.len();
            let total_bytes = count
                .checked_mul(ENTRY_SIZE)
                .ok_or_else(|| fmt_err!(Layout, "append_array_nulls overflow"))?;

            aux_mem.reserve(total_bytes)?;
            // SAFETY: `reserve` guarantees capacity for `total_bytes`. `copy_nonoverlapping` initializes
            // the memory before `set_len` makes it accessible.
            unsafe {
                let ptr = aux_mem.as_mut_ptr().add(base);
                for i in 0..count {
                    std::ptr::copy_nonoverlapping(
                        null_entry.as_ptr(),
                        ptr.add(i * ENTRY_SIZE),
                        ENTRY_SIZE,
                    );
                }
                let new_len = base
                    .checked_add(total_bytes)
                    .ok_or_else(|| fmt_err!(Layout, "append_array_nulls overflow"))?;
                aux_mem.set_len(new_len);
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::parquet_read::array_levels::LevelsIterator;

    #[test]
    fn test_null_or_empty() {
        let rep_levels: Vec<u32> = RepLevelsIterator::new_single().collect();
        assert_eq!(rep_levels, vec![0]);
        let def_levels: Vec<u32> = DefLevelsIterator::new_single(0).collect();
        assert_eq!(def_levels, vec![0]);
        let def_levels: Vec<u32> = DefLevelsIterator::new_single(1).collect();
        assert_eq!(def_levels, vec![1]);
    }

    #[test]
    fn test_single_element_1d_array() {
        // 1d array, e.g. [42]
        let shape = vec![1];
        let data = vec![42.0];
        let rep_levels: Vec<u32> = RepLevelsIterator::new(shape.as_slice(), 1).collect();
        assert_eq!(rep_levels, vec![0]);
        let def_levels: Vec<u32> = DefLevelsIterator::new(data.as_slice(), 3).collect();
        assert_eq!(def_levels, vec![3]);
    }

    #[test]
    fn test_1d_array() {
        // 1d array
        let shape = vec![4];
        let data = vec![1.0, 2.0, 3.0, 4.0];
        let rep_levels: Vec<u32> = RepLevelsIterator::new(shape.as_slice(), 4).collect();
        assert_eq!(rep_levels, vec![0, 1, 1, 1]);
        let def_levels: Vec<u32> = DefLevelsIterator::new(data.as_slice(), 3).collect();
        assert_eq!(def_levels, vec![3, 3, 3, 3]);
    }

    #[test]
    fn test_1d_array_with_nulls() {
        // 1d array
        let shape = vec![4];
        let data = vec![f64::NAN, 2.0, f64::NAN, 4.0];
        let rep_levels: Vec<u32> = RepLevelsIterator::new(shape.as_slice(), 4).collect();
        assert_eq!(rep_levels, vec![0, 1, 1, 1]);
        let def_levels: Vec<u32> = DefLevelsIterator::new(data.as_slice(), 3).collect();
        assert_eq!(def_levels, vec![2, 3, 2, 3]);
    }

    #[test]
    fn test_2d_array() {
        // 2x3 array
        let shape = vec![2, 3];
        // [[1.0, 2.0, 3.0], [4.0, 5.0, 6.0]]
        let data = vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0];
        let rep_levels: Vec<u32> = RepLevelsIterator::new(shape.as_slice(), 6).collect();
        assert_eq!(rep_levels, vec![0, 2, 2, 1, 2, 2]);
        let def_levels: Vec<u32> = DefLevelsIterator::new(data.as_slice(), 4).collect();
        assert_eq!(def_levels, vec![4, 4, 4, 4, 4, 4]);
    }

    #[test]
    fn test_3d_array() {
        // 2x2x2 array
        let shape = vec![2, 2, 2];
        // [[[1.0, 2.0], [3.0, 4.0]], [[5.0, 6.0], [7.0, 8.0]]]
        let data = vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        let rep_levels: Vec<u32> = RepLevelsIterator::new(shape.as_slice(), 8).collect();
        assert_eq!(rep_levels, vec![0, 3, 2, 3, 1, 3, 2, 3]);
        let def_levels: Vec<u32> = DefLevelsIterator::new(data.as_slice(), 5).collect();
        assert_eq!(def_levels, vec![5, 5, 5, 5, 5, 5, 5, 5]);
    }

    #[test]
    fn test_3d_array_with_nulls() {
        // 2x2x2 array
        let shape = vec![2, 2, 2];
        // [[[1.0, null], [null, 4.0]], [[5.0, 6.0], [7.0, 8.0]]]
        let data = vec![1.0, f64::NAN, f64::NAN, 4.0, 5.0, 6.0, 7.0, 8.0];
        let rep_levels: Vec<u32> = RepLevelsIterator::new(shape.as_slice(), 8).collect();
        assert_eq!(rep_levels, vec![0, 3, 2, 3, 1, 3, 2, 3]);
        let def_levels: Vec<u32> = DefLevelsIterator::new(data.as_slice(), 5).collect();
        assert_eq!(def_levels, vec![5, 4, 4, 5, 5, 5, 5, 5]);
    }

    #[test]
    fn test_levels_iter_empty() -> ParquetResult<()> {
        let mut iter = LevelsIterator::try_new(0, 1, 1, &[], &[])?;
        assert_eq!(collect_levels(&mut iter)?, vec![]);
        Ok(())
    }

    #[test]
    fn test_levels_iter_1d_array() -> ParquetResult<()> {
        let rep_levels = vec![0_u32, 1, 1];
        let def_levels = vec![2_u32, 2, 2];
        let expected: Vec<(Vec<u32>, Vec<u32>)> = vec![(vec![0, 1, 1], vec![2, 2, 2])];
        assert_levels_iter(&rep_levels, &def_levels, &expected)?;
        Ok(())
    }

    #[test]
    fn test_levels_iter_1d_array2() -> ParquetResult<()> {
        let rep_levels = vec![0_u32, 1, 1, 0, 0];
        let def_levels = vec![2_u32, 2, 2, 2, 2];
        let expected: Vec<(Vec<u32>, Vec<u32>)> = vec![
            (vec![0, 1, 1], vec![2, 2, 2]),
            (vec![0], vec![2]),
            (vec![0], vec![2]),
        ];
        assert_levels_iter(&rep_levels, &def_levels, &expected)?;
        Ok(())
    }

    #[test]
    fn test_levels_iter_2d_array() -> ParquetResult<()> {
        let rep_levels = vec![0_u32, 2, 1, 2, 0];
        let def_levels = vec![3_u32, 2, 3, 2, 3];
        let expected: Vec<(Vec<u32>, Vec<u32>)> =
            vec![(vec![0, 2, 1, 2], vec![3, 2, 3, 2]), (vec![0], vec![3])];
        assert_levels_iter(&rep_levels, &def_levels, &expected)?;
        Ok(())
    }

    #[test]
    fn test_calculate_array_shape_empty() {
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let rep_levels = vec![];
        calculate_array_shape(&mut shape, 0, &rep_levels);
        assert_eq!(shape, [0_u32; ARRAY_NDIMS_LIMIT]);
    }

    #[test]
    fn test_calculate_array_shape_1d() {
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let rep_levels = vec![0, 1, 1, 1];
        calculate_array_shape(&mut shape, 1, &rep_levels);
        assert_eq!(shape[0..1], [4_u32]);
    }

    #[test]
    fn test_calculate_array_shape_2d() {
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let rep_levels = vec![0, 2, 2, 1, 2, 2, 1, 2, 2];
        calculate_array_shape(&mut shape, 2, &rep_levels);
        assert_eq!(shape[0..2], [3_u32, 3]);
    }

    #[test]
    fn test_calculate_array_shape_2d2() {
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let rep_levels = vec![0, 2, 2, 1, 2, 2];
        calculate_array_shape(&mut shape, 2, &rep_levels);
        assert_eq!(shape[0..2], [2_u32, 3]);
    }

    #[test]
    fn test_calculate_array_shape_3d() {
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let rep_levels = vec![0, 3, 3, 2, 3, 3, 1, 3, 3, 2, 3, 3];
        calculate_array_shape(&mut shape, 3, &rep_levels);
        assert_eq!(shape[0..3], [2_u32, 2, 3]);
    }

    #[test]
    fn test_calculate_array_shape_3d2() {
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let rep_levels = vec![0, 3, 3, 2, 3, 3];
        calculate_array_shape(&mut shape, 3, &rep_levels);
        assert_eq!(shape[0..3], [1_u32, 2, 3]);
    }

    #[test]
    fn test_calculate_array_shape_4d() {
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let rep_levels = vec![0, 4, 4, 3, 4, 4, 1, 4, 4, 3, 4, 4];
        calculate_array_shape(&mut shape, 4, &rep_levels);
        assert_eq!(shape[0..4], [2_u32, 1, 2, 3]);
    }

    #[test]
    fn test_calculate_array_shape_5d() {
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let rep_levels = vec![0, 4, 4, 3, 4, 4, 1, 4, 4, 3, 4, 4];
        calculate_array_shape(&mut shape, 5, &rep_levels);
        assert_eq!(shape[0..5], [2_u32, 1, 2, 3, 1]);
    }

    #[test]
    fn test_calculate_array_shape_edge_cases() {
        // Test single element array
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        calculate_array_shape(&mut shape, 1, &[0]);
        assert_eq!(shape[0], 1);

        // Test jagged 2D array - [[1,2,3], [4,5]]
        // Jagged arrays are not yet supported by QDB query engine,
        // but calculate_array_shape() understands them
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let rep_levels = vec![0, 2, 2, 1, 2];
        calculate_array_shape(&mut shape, 2, &rep_levels);
        assert_eq!(shape[0], 2); // 2 sub-arrays
        assert_eq!(shape[1], 3); // max 3 elements in a sub-array

        // Test with all zeros (multiple new records)
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let rep_levels = vec![0, 0, 0];
        calculate_array_shape(&mut shape, 1, &rep_levels);
        assert_eq!(shape[0], 3); // three separate single-element arrays, max size is 3

        // Test large repetition levels
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let rep_levels = vec![0, 5, 5, 5, 5];
        calculate_array_shape(&mut shape, 5, &rep_levels);
        assert_eq!(shape[0..5], [1_u32, 1, 1, 1, 5]);
    }

    #[test]
    fn test_calculate_array_shape_large_array() {
        // Test performance with larger array (over CHUNK_SIZE)
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let mut rep_levels = vec![0]; // start with new record
        rep_levels.extend(std::iter::repeat_n(1, 100)); // continue in same array
        calculate_array_shape(&mut shape, 1, &rep_levels);
        assert_eq!(shape[0], 101);

        // Test 2D array with multiple chunks
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let mut rep_levels = vec![];
        for i in 0..10 {
            if i > 0 {
                rep_levels.push(1); // new sub-array
            } else {
                rep_levels.push(0); // new record
            }
            rep_levels.extend(std::iter::repeat_n(2, 15)); // elements in sub-array
        }
        calculate_array_shape(&mut shape, 2, &rep_levels);
        assert_eq!(shape[0], 10); // 10 sub-arrays
        assert_eq!(shape[1], 16); // 16 elements per sub-array (including first)
    }

    #[test]
    fn test_calculate_array_shape_max_dimensions() {
        // Test near maximum dimensionality
        let mut shape = [0_u32; ARRAY_NDIMS_LIMIT];
        let max_dim = 10_u32; // use 10 dimensions for testing
        let mut rep_levels = vec![0]; // new record

        // Add elements at deepest level
        rep_levels.extend(std::iter::repeat_n(max_dim, 5));
        calculate_array_shape(&mut shape, max_dim, &rep_levels);

        // Should have shape [1,1,1,...,1,6] with 6 at the deepest level
        for (i, &value) in shape[0..(max_dim as usize - 1)].iter().enumerate() {
            assert_eq!(value, 1, "dimension {} should be 1", i);
        }
        assert_eq!(shape[max_dim as usize - 1], 6);
    }

    fn assert_levels_iter(
        rep_levels: &[u32],
        def_levels: &[u32],
        expected: &Vec<(Vec<u32>, Vec<u32>)>,
    ) -> ParquetResult<()> {
        let max_rep_level = *rep_levels.iter().max().unwrap();
        let mut rep_levels_buf: Vec<u8> = vec![];
        encode_group_levels(
            &mut rep_levels_buf,
            rep_levels.iter().copied(),
            rep_levels.len(),
            max_rep_level,
            Version::V2,
        )?;

        let max_def_level = *def_levels.iter().max().unwrap();
        let mut def_levels_buf: Vec<u8> = vec![];
        encode_group_levels(
            &mut def_levels_buf,
            def_levels.iter().copied(),
            def_levels.len(),
            max_def_level,
            Version::V2,
        )?;

        let mut iter = LevelsIterator::try_new(
            rep_levels.len(),
            max_rep_level as i16,
            max_def_level as i16,
            &rep_levels_buf,
            &def_levels_buf,
        )?;
        assert_eq!(collect_levels(&mut iter)?, expected.as_slice());
        Ok(())
    }

    fn collect_levels(iter: &mut LevelsIterator) -> ParquetResult<Vec<(Vec<u32>, Vec<u32>)>> {
        let mut level_pairs: Vec<(Vec<u32>, Vec<u32>)> = vec![];
        while let Some(levels) = iter.next_levels() {
            let levels = levels?;
            level_pairs.push((levels.rep_levels.clone(), levels.def_levels.clone()));
        }
        Ok(level_pairs)
    }

    #[test]
    fn test_append_array_nulls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let data_mem: &[u8] = &[1, 2, 3, 4]; // data_mem.len() = 4

        let mut aux = AcVec::new_in(allocator.clone());
        append_array_nulls(&mut aux, data_mem, 0).unwrap();
        assert_eq!(aux.len(), 0);

        // Test count = 1..=4 (fast path)
        for count in 1..=4 {
            let mut aux = AcVec::new_in(allocator.clone());
            append_array_nulls(&mut aux, data_mem, count).unwrap();
            assert_eq!(aux.len(), count * 16, "count={}", count);

            for i in 0..count {
                let offset = i * 16;
                let stored_offset = u64::from_le_bytes(aux[offset..offset + 8].try_into().unwrap());
                let stored_header =
                    u64::from_le_bytes(aux[offset + 8..offset + 16].try_into().unwrap());
                assert_eq!(stored_offset, 4, "count={}, i={}", count, i); // data_mem.len()
                assert_eq!(stored_header, 0, "count={}, i={}", count, i); // null header
            }
        }

        // Test count > 4 (general path)
        for count in [5, 10, 100] {
            let mut aux = AcVec::new_in(allocator.clone());
            append_array_nulls(&mut aux, data_mem, count).unwrap();
            assert_eq!(aux.len(), count * 16, "count={}", count);

            for i in 0..count {
                let offset = i * 16;
                let stored_offset = u64::from_le_bytes(aux[offset..offset + 8].try_into().unwrap());
                let stored_header =
                    u64::from_le_bytes(aux[offset + 8..offset + 16].try_into().unwrap());
                assert_eq!(stored_offset, 4, "count={}, i={}", count, i);
                assert_eq!(stored_header, 0, "count={}, i={}", count, i);
            }
        }

        let data_mem_large: Vec<u8> = vec![0; 1000];
        let mut aux = AcVec::new_in(allocator.clone());
        append_array_nulls(&mut aux, &data_mem_large, 3).unwrap();
        assert_eq!(aux.len(), 48);
        for i in 0..3 {
            let offset = i * 16;
            let stored_offset = u64::from_le_bytes(aux[offset..offset + 8].try_into().unwrap());
            assert_eq!(stored_offset, 1000);
        }
    }

    #[test]
    fn test_array_to_page_preserves_empty_nd_shapes() -> ParquetResult<()> {
        use parquet2::schema::types::PhysicalType;
        use parquet2::schema::Repetition;

        let primitive = PrimitiveType::from_physical("element".to_string(), PhysicalType::Double);
        let options = WriteOptions {
            write_statistics: false,
            compression: CompressionOptions::Uncompressed,
            version: Version::V2,
            row_group_size: None,
            data_page_size: None,
            raw_array_encoding: false,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
        };

        let make_row = |shape: &[i32], data: &mut Vec<u8>, aux: &mut Vec<[u8; 16]>| {
            let offset = data.len();
            for &d in shape {
                data.extend_from_slice(&d.to_le_bytes());
            }
            if !shape.len().is_multiple_of(2) {
                data.extend_from_slice(&0i32.to_le_bytes());
            }
            let size = data.len() - offset;
            let mut entry = [0u8; 16];
            entry[0..8].copy_from_slice(&(offset as u64).to_le_bytes());
            entry[8..16].copy_from_slice(&(size as u64).to_le_bytes());
            aux.push(entry);
        };

        // 2D: shapes [0, 0], [1, 0], [2, 0], [3, 0]
        {
            let mut data = Vec::new();
            let mut aux = Vec::new();
            make_row(&[0, 0], &mut data, &mut aux);
            make_row(&[1, 0], &mut data, &mut aux);
            make_row(&[2, 0], &mut data, &mut aux);
            make_row(&[3, 0], &mut data, &mut aux);

            let mut pt = primitive.clone();
            pt.field_info.repetition = Repetition::Optional;
            let Page::Data(page) = array_to_page(pt, 2, &aux, &data, 0, options, Encoding::Plain)?
            else {
                panic!("expected DataPage");
            };
            let DataPageHeader::V2(hdr) = page.header() else {
                panic!("expected V2 header");
            };
            assert_eq!(hdr.num_values, 1 + 1 + 2 + 3);
            let rep_len = hdr.repetition_levels_byte_length as usize;
            let def_len = hdr.definition_levels_byte_length as usize;
            let buf = page.buffer();
            let mut iter = LevelsIterator::try_new(
                hdr.num_values as usize,
                2,
                4,
                &buf[..rep_len],
                &buf[rep_len..rep_len + def_len],
            )?;
            assert_eq!(
                collect_levels(&mut iter)?,
                vec![
                    (vec![0], vec![1]),
                    (vec![0], vec![2]),
                    (vec![0, 1], vec![2, 2]),
                    (vec![0, 1, 1], vec![2, 2, 2]),
                ]
            );
        }

        // 3D: shapes [0, 0, 0], [2, 0, 0], [2, 3, 0]
        {
            let mut data = Vec::new();
            let mut aux = Vec::new();
            make_row(&[0, 0, 0], &mut data, &mut aux);
            make_row(&[2, 0, 0], &mut data, &mut aux);
            make_row(&[2, 3, 0], &mut data, &mut aux);

            let mut pt = primitive;
            pt.field_info.repetition = Repetition::Optional;
            let Page::Data(page) = array_to_page(pt, 3, &aux, &data, 0, options, Encoding::Plain)?
            else {
                panic!("expected DataPage");
            };
            let DataPageHeader::V2(hdr) = page.header() else {
                panic!("expected V2 header");
            };
            assert_eq!(hdr.num_values, 1 + 2 + 6);
            let rep_len = hdr.repetition_levels_byte_length as usize;
            let def_len = hdr.definition_levels_byte_length as usize;
            let buf = page.buffer();
            let mut iter = LevelsIterator::try_new(
                hdr.num_values as usize,
                3,
                5,
                &buf[..rep_len],
                &buf[rep_len..rep_len + def_len],
            )?;
            assert_eq!(
                collect_levels(&mut iter)?,
                vec![
                    (vec![0], vec![1]),
                    (vec![0, 1], vec![2, 2]),
                    (vec![0, 2, 2, 1, 2, 2], vec![3, 3, 3, 3, 3, 3]),
                ]
            );
        }

        // 2D with column_top > 0 and nested empty shapes ([1, 0], [2, 0]).
        {
            let mut data = Vec::new();
            let mut aux = Vec::new();
            make_row(&[1, 0], &mut data, &mut aux);
            make_row(&[2, 0], &mut data, &mut aux);

            let mut pt = PrimitiveType::from_physical("element".to_string(), PhysicalType::Double);
            pt.field_info.repetition = Repetition::Optional;
            let Page::Data(page) = array_to_page(pt, 2, &aux, &data, 2, options, Encoding::Plain)?
            else {
                panic!("expected DataPage");
            };
            let DataPageHeader::V2(hdr) = page.header() else {
                panic!("expected V2 header");
            };
            assert_eq!(hdr.num_rows, 4);
            assert_eq!(hdr.num_values, 2 + 1 + 2);
            let rep_len = hdr.repetition_levels_byte_length as usize;
            let def_len = hdr.definition_levels_byte_length as usize;
            let buf = page.buffer();
            let mut iter = LevelsIterator::try_new(
                hdr.num_values as usize,
                2,
                4,
                &buf[..rep_len],
                &buf[rep_len..rep_len + def_len],
            )?;
            assert_eq!(
                collect_levels(&mut iter)?,
                vec![
                    (vec![0], vec![0]),
                    (vec![0], vec![0]),
                    (vec![0], vec![2]),
                    (vec![0, 1], vec![2, 2]),
                ]
            );
        }

        Ok(())
    }

    #[test]
    fn test_array_to_page_caps_overflowing_and_large_empty_nd_shapes() -> ParquetResult<()> {
        use parquet2::schema::types::PhysicalType;
        use parquet2::schema::Repetition;

        let options = WriteOptions {
            write_statistics: false,
            compression: CompressionOptions::Uncompressed,
            version: Version::V2,
            row_group_size: None,
            data_page_size: None,
            raw_array_encoding: false,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
        };

        let make_row =
            |shape: &[i32], elems: &[f64], data: &mut Vec<u8>, aux: &mut Vec<[u8; 16]>| {
                let offset = data.len();
                for &d in shape {
                    data.extend_from_slice(&d.to_le_bytes());
                }
                if !shape.len().is_multiple_of(2) {
                    data.extend_from_slice(&0i32.to_le_bytes());
                }
                for &v in elems {
                    data.extend_from_slice(&v.to_le_bytes());
                }
                let size = data.len() - offset;
                let mut entry = [0u8; 16];
                entry[0..8].copy_from_slice(&(offset as u64).to_le_bytes());
                entry[8..16].copy_from_slice(&(size as u64).to_le_bytes());
                aux.push(entry);
            };

        // 4D empty array whose leading dimensions multiply to 2^66 (overflows usize to 0 in release)
        // followed by a normal 4D row: must neither panic nor drop Row 0.
        {
            let mut data = Vec::new();
            let mut aux = Vec::new();
            make_row(
                &[4_194_304, 4_194_304, 4_194_304, 0],
                &[],
                &mut data,
                &mut aux,
            );
            make_row(&[1, 1, 1, 1], &[1.0], &mut data, &mut aux);

            let mut pt = PrimitiveType::from_physical("element".to_string(), PhysicalType::Double);
            pt.field_info.repetition = Repetition::Optional;
            let Page::Data(page) = array_to_page(pt, 4, &aux, &data, 0, options, Encoding::Plain)?
            else {
                panic!("expected DataPage");
            };
            let DataPageHeader::V2(hdr) = page.header() else {
                panic!("expected V2 header");
            };
            assert_eq!(hdr.num_rows, 2);
            assert_eq!(hdr.num_values, 2);
            let rep_len = hdr.repetition_levels_byte_length as usize;
            let def_len = hdr.definition_levels_byte_length as usize;
            let buf = page.buffer();
            let mut iter = LevelsIterator::try_new(
                hdr.num_values as usize,
                4,
                6,
                &buf[..rep_len],
                &buf[rep_len..rep_len + def_len],
            )?;
            assert_eq!(
                collect_levels(&mut iter)?,
                vec![(vec![0], vec![1]), (vec![0], vec![6])]
            );
        }

        // Large empty prefix (> MAX_EMPTY_ARRAY_PREFIX_LEVELS) collapses to (0, 1) without OOM,
        // while small shapes in the same page retain their leading dimensions.
        {
            let mut data = Vec::new();
            let mut aux = Vec::new();
            make_row(&[10_000_000, 0], &[], &mut data, &mut aux);
            make_row(&[2, 0], &[], &mut data, &mut aux);

            let mut pt = PrimitiveType::from_physical("element".to_string(), PhysicalType::Double);
            pt.field_info.repetition = Repetition::Optional;
            let Page::Data(page) = array_to_page(pt, 2, &aux, &data, 0, options, Encoding::Plain)?
            else {
                panic!("expected DataPage");
            };
            let DataPageHeader::V2(hdr) = page.header() else {
                panic!("expected V2 header");
            };
            assert_eq!(hdr.num_rows, 2);
            assert_eq!(hdr.num_values, 3);
            let rep_len = hdr.repetition_levels_byte_length as usize;
            let def_len = hdr.definition_levels_byte_length as usize;
            let buf = page.buffer();
            let mut iter = LevelsIterator::try_new(
                hdr.num_values as usize,
                2,
                4,
                &buf[..rep_len],
                &buf[rep_len..rep_len + def_len],
            )?;
            assert_eq!(
                collect_levels(&mut iter)?,
                vec![(vec![0], vec![1]), (vec![0, 1], vec![2, 2])]
            );
        }

        Ok(())
    }

    #[test]
    fn test_array_to_page_unaligned_aux_and_data_and_corrupt_entries() {
        use parquet2::schema::types::PhysicalType;
        use parquet2::schema::Repetition;

        let options = WriteOptions {
            write_statistics: false,
            compression: CompressionOptions::Uncompressed,
            version: Version::V2,
            row_group_size: None,
            data_page_size: None,
            raw_array_encoding: false,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
        };
        let mut pt = PrimitiveType::from_physical("element".to_string(), PhysicalType::Double);
        pt.field_info.repetition = Repetition::Optional;

        // Deliberately unaligned data buffer (offset = 1) and unaligned aux array.
        let mut data = vec![0xAAu8]; // 1-byte prefix forces unaligned f64/i32 reads
        let start = data.len();
        data.extend_from_slice(&2i32.to_le_bytes()); // shape [2]
        data.extend_from_slice(&0i32.to_le_bytes()); // padding to 8B data_offset
        data.extend_from_slice(&1.5f64.to_le_bytes());
        data.extend_from_slice(&2.5f64.to_le_bytes());
        let size = data.len() - start;

        let mut aux_entry = [0u8; 16];
        aux_entry[0..8].copy_from_slice(&(start as u64).to_le_bytes());
        aux_entry[8..16].copy_from_slice(&(size as u64).to_le_bytes());
        let aux = [aux_entry];

        let page = array_to_page(pt.clone(), 1, &aux, &data, 0, options, Encoding::Plain)
            .expect("unaligned valid array must succeed without UB");
        let Page::Data(dp) = page else {
            panic!("expected DataPage");
        };
        let DataPageHeader::V2(hdr) = dp.header() else {
            panic!("expected V2 header");
        };
        assert_eq!(hdr.num_values, 2);

        // Corrupt entry: size < data_offset must return Err, not panic.
        let mut bad_small = [0u8; 16];
        bad_small[0..8].copy_from_slice(&0u64.to_le_bytes());
        bad_small[8..16].copy_from_slice(&4u64.to_le_bytes());
        assert!(array_to_page(
            pt.clone(),
            1,
            &[bad_small],
            &data,
            0,
            options,
            Encoding::Plain
        )
        .is_err());

        // Corrupt entry: offset + size > data.len() must return Err, not panic.
        let mut bad_oob = [0u8; 16];
        bad_oob[0..8].copy_from_slice(&(data.len() as u64).to_le_bytes());
        bad_oob[8..16].copy_from_slice(&16u64.to_le_bytes());
        assert!(array_to_page(
            pt.clone(),
            1,
            &[bad_oob],
            &data,
            0,
            options,
            Encoding::Plain
        )
        .is_err());
        assert!(array_to_raw_page(&[bad_oob], &data, 0, options, pt, Encoding::Plain).is_err());
    }
}
