use std::sync::{Arc, Mutex};

use parquet2::bloom_filter::{hash_byte, BloomFilterBuilder};
use parquet2::encoding::Encoding;
use parquet2::page::Page;
use parquet2::schema::types::PrimitiveType;
use parquet2::types;
use qdb_core::col_type::{ColumnType, ColumnTypeTag};

use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_write::encoders::delta_length_array;
use crate::parquet_write::encoders::helpers::{
    collect_varlen_segments, lock_bloom_set, varlen_max_page_size, FlatValidity,
};
use crate::parquet_write::file::WriteOptions;
use crate::parquet_write::schema::Column;
use crate::parquet_write::util::{build_plain_page, transmute_slice, BinaryMaxMinStats};
use crate::parquet_write::varchar::are_slices_ascii;

struct PlainVarlenBuilder<'p, 'd> {
    validity: FlatValidity,
    payload: Vec<u8>,
    stats: BinaryMaxMinStats,
    page_rows: usize,
    page_bytes: usize,
    max_page_size: usize,
    options: WriteOptions,
    primitive_type: &'p PrimitiveType,
    pages: Vec<Page>,
    is_ascii: bool,
    ascii_slices: Vec<&'d [u8]>,
}

impl<'p, 'd> PlainVarlenBuilder<'p, 'd> {
    fn new(primitive_type: &'p PrimitiveType, options: WriteOptions, check_ascii: bool) -> Self {
        let mut validity = FlatValidity::new();
        validity.clear_streaming();
        Self {
            validity,
            payload: Vec::new(),
            stats: BinaryMaxMinStats::new(primitive_type),
            page_rows: 0,
            page_bytes: 0,
            max_page_size: varlen_max_page_size(&options),
            options,
            primitive_type,
            pages: Vec::new(),
            is_ascii: check_ascii,
            ascii_slices: Vec::new(),
        }
    }

    fn flush(&mut self) -> ParquetResult<()> {
        if self.is_ascii {
            self.is_ascii = are_slices_ascii(&self.ascii_slices);
        }
        self.ascii_slices.clear();

        let num_rows = self.page_rows;
        let mut buffer = Vec::with_capacity(self.payload.len() + num_rows.div_ceil(8) + 16);
        let def_levels = self
            .validity
            .encode_def_levels(&mut buffer, self.options.version)?;
        let definition_levels_byte_length = def_levels.definition_levels_byte_length;
        let null_count = def_levels.null_count;
        buffer.extend_from_slice(&self.payload);

        let finished_stats =
            std::mem::replace(&mut self.stats, BinaryMaxMinStats::new(self.primitive_type));
        let page = build_plain_page(
            buffer,
            num_rows,
            null_count,
            definition_levels_byte_length,
            if self.options.write_statistics {
                Some(finished_stats.into_parquet_stats(null_count))
            } else {
                None
            },
            self.primitive_type.clone(),
            self.options,
            Encoding::Plain,
            false,
        )
        .map(Page::Data)?;
        self.pages.push(page);

        self.validity.clear_streaming();
        self.payload.clear();
        self.page_rows = 0;
        self.page_bytes = 0;
        Ok(())
    }

    fn push_column_top(&mut self, mut rem_top: usize) -> ParquetResult<()> {
        while rem_top > 0 {
            if self.page_rows > 0 && self.page_bytes >= self.max_page_size {
                self.flush()?;
            }
            let take = rem_top.min(self.max_page_size.saturating_sub(self.page_bytes).max(1));
            self.validity.push_nulls_growing(take);
            self.page_rows += take;
            self.page_bytes += take;
            rem_top -= take;
        }
        Ok(())
    }

    #[inline]
    fn push_present(
        &mut self,
        value: &[u8],
        bloom: &mut Option<&mut BloomFilterBuilder>,
    ) -> ParquetResult<()> {
        let row_bytes = 4 + value.len();
        if self.page_rows > 0 && self.page_bytes.saturating_add(row_bytes) > self.max_page_size {
            self.flush()?;
        }
        self.validity.push_present_growing();
        self.payload
            .extend_from_slice(&(value.len() as u32).to_le_bytes());
        self.payload.extend_from_slice(value);
        if self.options.write_statistics {
            self.stats.update(value);
        }
        if let Some(ref mut h) = bloom {
            h.insert(hash_byte(value));
        }
        self.page_rows += 1;
        self.page_bytes += row_bytes;
        Ok(())
    }

    #[inline]
    fn push_present_borrowed(
        &mut self,
        value: &'d [u8],
        bloom: &mut Option<&mut BloomFilterBuilder>,
    ) -> ParquetResult<()> {
        self.push_present(value, bloom)?;
        if self.is_ascii {
            self.ascii_slices.push(value);
        }
        Ok(())
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        if self.page_rows > 0 && self.page_bytes.saturating_add(1) > self.max_page_size {
            self.flush()?;
        }
        self.validity.push_null_growing();
        self.page_rows += 1;
        self.page_bytes += 1;
        Ok(())
    }

    fn finish(mut self) -> ParquetResult<(Vec<Page>, bool)> {
        if self.page_rows > 0 {
            self.flush()?;
        }
        Ok((self.pages, self.is_ascii))
    }
}

/// Encode a String column (UTF-16 source) as byte-sized Plain data pages.
pub fn encode_string(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
) -> ParquetResult<Vec<Page>> {
    let segments = collect_varlen_segments(
        columns,
        first_partition_start,
        last_partition_end,
        // SAFETY: Data originates from JNI/Java memory-mapped column data, which is
        // page-aligned. The byte content represents valid `i64` offsets.
        |column| Ok(unsafe { transmute_slice(column.secondary_data) }),
        |column| column.primary_data,
    )?;

    let mut bloom_guard = lock_bloom_set(bloom_set.as_ref())?;
    let mut bloom = bloom_guard.as_deref_mut();
    let mut builder = PlainVarlenBuilder::new(primitive_type, options, false);
    let mut tmp_utf8 = Vec::new();

    for segment in &segments {
        builder.push_column_top(segment.adjusted_column_top)?;
        for &offset in segment.index {
            match string_get_utf16_at_offset(segment.data, offset)? {
                Some(utf16) => {
                    tmp_utf8.clear();
                    append_utf8_from_utf16(&mut tmp_utf8, utf16);
                    builder.push_present(&tmp_utf8, &mut bloom)?;
                }
                None => builder.push_null()?,
            }
        }
    }

    Ok(builder.finish()?.0)
}

/// Encode a Binary column as byte-sized Plain data pages.
pub fn encode_binary(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
) -> ParquetResult<Vec<Page>> {
    let segments = collect_varlen_segments(
        columns,
        first_partition_start,
        last_partition_end,
        // SAFETY: Data originates from JNI/Java memory-mapped column data, which is
        // page-aligned. The byte content represents valid `i64` offsets.
        |column| Ok(unsafe { transmute_slice(column.secondary_data) }),
        |column| column.primary_data,
    )?;

    let mut bloom_guard = lock_bloom_set(bloom_set.as_ref())?;
    let mut bloom = bloom_guard.as_deref_mut();
    let mut builder = PlainVarlenBuilder::new(primitive_type, options, false);

    for segment in &segments {
        builder.push_column_top(segment.adjusted_column_top)?;
        for &offset in segment.index {
            match binary_get_slice(segment.data, offset)? {
                Some(value) => builder.push_present(value, &mut bloom)?,
                None => builder.push_null()?,
            }
        }
    }

    Ok(builder.finish()?.0)
}

/// Encode a Varchar column as byte-sized Plain data pages. With `check_ascii`, also returns
/// whether the bytes of every value are ASCII; without it, returns `false` and checks no value.
pub fn encode_varchar(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
    check_ascii: bool,
) -> ParquetResult<(Vec<Page>, bool)> {
    let segments = collect_varlen_segments(
        columns,
        first_partition_start,
        last_partition_end,
        // SAFETY: Data originates from JNI/Java memory-mapped column data, which is
        // page-aligned. The byte content represents valid `[u8; 16]` aux entries.
        |column| Ok(unsafe { transmute_slice(column.secondary_data) }),
        |column| column.primary_data,
    )?;

    let mut bloom_guard = lock_bloom_set(bloom_set.as_ref())?;
    let mut bloom = bloom_guard.as_deref_mut();
    let mut builder = PlainVarlenBuilder::new(primitive_type, options, check_ascii);

    for segment in &segments {
        builder.push_column_top(segment.adjusted_column_top)?;
        for entry in segment.index {
            match varchar_get_slice(entry, segment.data)? {
                Some(value) => builder.push_present_borrowed(value, &mut bloom)?,
                None => builder.push_null()?,
            }
        }
    }

    builder.finish()
}

type VarlenEncodeFn = fn(
    &[Column],
    usize,
    usize,
    &PrimitiveType,
    WriteOptions,
    Option<Arc<Mutex<BloomFilterBuilder>>>,
) -> ParquetResult<Vec<Page>>;

/// Thin single-page adapter for benchmarks delegating to the production multi-page encoders.
#[allow(clippy::too_many_arguments)]
fn encode_single_varlen_page(
    tag: ColumnTypeTag,
    data: &[u8],
    aux_ptr: *const u8,
    aux_bytes: usize,
    aux_len: usize,
    column_top: usize,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    encoding: Encoding,
    bloom_hashes: Option<&mut BloomFilterBuilder>,
    encode_plain: VarlenEncodeFn,
    encode_delta: VarlenEncodeFn,
) -> ParquetResult<Page> {
    let total_rows = column_top + aux_len;
    let col = Column::from_raw_data(
        0,
        "col",
        ColumnType::new(tag, 0).code(),
        column_top as i64,
        total_rows,
        data.as_ptr(),
        data.len(),
        aux_ptr,
        aux_bytes,
        std::ptr::null(),
        0,
        false,
        false,
        0,
    )?;
    let single_page_opts = WriteOptions { data_page_size: Some(usize::MAX), ..options };
    let bloom_arc = bloom_hashes
        .as_ref()
        .map(|_| Arc::new(Mutex::new(BloomFilterBuilder::new())));
    let pages = match encoding {
        Encoding::Plain => encode_plain(
            &[col],
            0,
            total_rows,
            &primitive_type,
            single_page_opts,
            bloom_arc.clone(),
        )?,
        Encoding::DeltaLengthByteArray => encode_delta(
            &[col],
            0,
            total_rows,
            &primitive_type,
            single_page_opts,
            bloom_arc.clone(),
        )?,
        _ => {
            return Err(fmt_err!(
                Unsupported,
                "unsupported encoding {encoding:?} while writing a {tag:?} column"
            ));
        }
    };
    if let (Some(dst), Some(src)) = (bloom_hashes, bloom_arc) {
        dst.merge_from(&mut src.lock().expect("bloom mutex"));
    }
    if let Some(page) = pages.into_iter().next() {
        return Ok(page);
    }
    let stats = if options.write_statistics {
        Some(BinaryMaxMinStats::new(&primitive_type).into_parquet_stats(0))
    } else {
        None
    };
    let mut buf = Vec::new();
    if encoding == Encoding::DeltaLengthByteArray {
        parquet2::encoding::delta_bitpacked::encode(std::iter::empty(), &mut buf);
    }
    build_plain_page(
        buf,
        0,
        0,
        0,
        stats,
        primitive_type,
        options,
        encoding,
        false,
    )
    .map(Page::Data)
}

/// Encode a Binary column as a single Plain or DeltaLengthByteArray data page.
pub fn binary_to_page(
    offsets: &[i64],
    data: &[u8],
    column_top: usize,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    encoding: Encoding,
    bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<Page> {
    encode_single_varlen_page(
        ColumnTypeTag::Binary,
        data,
        offsets.as_ptr() as *const u8,
        std::mem::size_of_val(offsets),
        offsets.len(),
        column_top,
        options,
        primitive_type,
        encoding,
        bloom_hashes,
        encode_binary,
        delta_length_array::encode_binary,
    )
}

/// Encode a String column (UTF-16 source) as a single Plain or DeltaLengthByteArray data page.
pub fn string_to_page(
    offsets: &[i64],
    data: &[u8],
    column_top: usize,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    encoding: Encoding,
    bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<Page> {
    encode_single_varlen_page(
        ColumnTypeTag::String,
        data,
        offsets.as_ptr() as *const u8,
        std::mem::size_of_val(offsets),
        offsets.len(),
        column_top,
        options,
        primitive_type,
        encoding,
        bloom_hashes,
        encode_string,
        delta_length_array::encode_string,
    )
}

/// Encode a Varchar column as a single Plain or DeltaLengthByteArray data page.
pub fn varchar_to_page(
    aux: &[[u8; 16]],
    data: &[u8],
    column_top: usize,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    encoding: Encoding,
    bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<Page> {
    encode_single_varlen_page(
        ColumnTypeTag::Varchar,
        data,
        aux.as_ptr() as *const u8,
        std::mem::size_of_val(aux),
        aux.len(),
        column_top,
        options,
        primitive_type,
        encoding,
        bloom_hashes,
        |cols, s, e, pt, opts, bloom| Ok(encode_varchar(cols, s, e, pt, opts, bloom, false)?.0),
        |cols, s, e, pt, opts, bloom| {
            Ok(delta_length_array::encode_varchar(cols, s, e, pt, opts, bloom, false)?.0)
        },
    )
}

const BINARY_HEADER_SIZE: usize = std::mem::size_of::<i64>();
const STRING_HEADER_SIZE: usize = std::mem::size_of::<i32>();
const VARCHAR_HEADER_FLAG_INLINED: u8 = 1 << 0;
const VARCHAR_HEADER_FLAG_NULL: u8 = 1 << 2;
const VARCHAR_HEADER_FLAGS_WIDTH: u32 = 4;

pub(crate) fn binary_get_slice(values: &[u8], offset: i64) -> ParquetResult<Option<&[u8]>> {
    let offset = usize::try_from(offset).map_err(|_| {
        fmt_err!(
            Layout,
            "invalid offset value in binary aux column: {offset}"
        )
    })?;
    let value_offset = offset.checked_add(BINARY_HEADER_SIZE).ok_or_else(|| {
        fmt_err!(
            Layout,
            "invalid offset value in binary aux column: {offset}"
        )
    })?;
    let len = values.get(offset..value_offset).ok_or_else(|| {
        fmt_err!(
            Layout,
            "invalid offset value in binary aux column: {offset}"
        )
    })?;
    let len = types::decode::<i64>(len);
    if len < 0 {
        return Ok(None);
    }
    let end = value_offset.checked_add(len as usize).ok_or_else(|| {
        fmt_err!(
            Layout,
            "invalid offset and length in binary aux column: offset {offset}, length {len}"
        )
    })?;
    if end > values.len() {
        return Err(fmt_err!(
            Layout,
            "invalid offset and length in binary aux column: offset {offset}, length {len}"
        ));
    }
    Ok(Some(&values[value_offset..end]))
}

pub(crate) fn append_utf8_from_utf16(buffer: &mut Vec<u8>, utf16_le: &[u8]) -> usize {
    crate::parquet_write::encoders::helpers::write_utf8_from_utf16_le_bytes(buffer, utf16_le)
}

pub(crate) fn string_get_utf16_at_offset(data: &[u8], offset: i64) -> ParquetResult<Option<&[u8]>> {
    let offset = usize::try_from(offset).map_err(|_| {
        fmt_err!(
            Layout,
            "invalid offset value in string aux column: {offset}"
        )
    })?;
    let data = data.get(offset..).ok_or_else(|| {
        fmt_err!(
            Layout,
            "offset value {offset} is out of bounds for string aux column data"
        )
    })?;
    let (header, value_tail) = data
        .split_at_checked(STRING_HEADER_SIZE)
        .ok_or_else(|| fmt_err!(Layout, "not enough bytes for string header"))?;
    let len_raw = types::decode::<i32>(header);
    if len_raw < 0 {
        return Ok(None);
    }
    let byte_len = (len_raw as usize)
        .checked_mul(std::mem::size_of::<u16>())
        .ok_or_else(|| fmt_err!(Layout, "string value byte length overflow"))?;
    let chars = value_tail
        .get(..byte_len)
        .ok_or_else(|| fmt_err!(Layout, "not enough bytes for string value"))?;
    Ok(Some(chars))
}

#[repr(C, packed)]
struct VarcharAuxInlined {
    header: u8,
    chars: [u8; 9],
    _offset: [u8; 6],
}

#[repr(C, packed)]
struct VarcharAuxSplit {
    header: u32,
    chars: [u8; 6],
    offset_lo: u16,
    offset_hi: u32,
}

#[inline(always)]
fn varchar_is_null(header: u8) -> bool {
    (header & VARCHAR_HEADER_FLAG_NULL) == VARCHAR_HEADER_FLAG_NULL
}

#[inline(always)]
fn varchar_is_inlined(header: u8) -> bool {
    (header & VARCHAR_HEADER_FLAG_INLINED) == VARCHAR_HEADER_FLAG_INLINED
}

pub(crate) fn varchar_get_slice<'a>(
    entry: &'a [u8; 16],
    data: &'a [u8],
) -> ParquetResult<Option<&'a [u8]>> {
    debug_assert_eq!(std::mem::size_of::<VarcharAuxInlined>(), 16);
    debug_assert_eq!(std::mem::size_of::<VarcharAuxSplit>(), 16);

    // SAFETY: `VarcharAuxInlined` is `#[repr(C, packed)]` and exactly 16 bytes.
    // The source `&[[u8; 16]]` has compatible size and alignment 1.
    let entry: &VarcharAuxInlined = unsafe { std::mem::transmute(entry) };
    if varchar_is_null(entry.header) {
        Ok(None)
    } else if varchar_is_inlined(entry.header) {
        let size = (entry.header >> VARCHAR_HEADER_FLAGS_WIDTH) as usize;
        if size > 9 {
            return Err(fmt_err!(
                Layout,
                "data corruption in VARCHAR column: inlined size {} exceeds maximum 9",
                size
            ));
        }
        Ok(Some(&entry.chars[..size]))
    } else {
        // SAFETY: Both `VarcharAuxInlined` and `VarcharAuxSplit` are
        // `#[repr(C, packed)]` and 16 bytes. The header flag check
        // determines which interpretation is valid.
        let entry: &VarcharAuxSplit = unsafe { std::mem::transmute(entry) };
        let header = entry.header;
        let size = (header >> VARCHAR_HEADER_FLAGS_WIDTH) as usize;
        let offset = entry.offset_lo as usize | ((entry.offset_hi as usize) << 16);
        let end = offset.checked_add(size).ok_or_else(|| {
            fmt_err!(
                Layout,
                "data corruption in VARCHAR column: offset {} + size {} overflow",
                offset,
                size
            )
        })?;
        if end > data.len() {
            return Err(fmt_err!(
                Layout,
                "data corruption in VARCHAR column: offset {} + size {} exceeds data length {}",
                offset,
                size,
                data.len()
            ));
        }
        Ok(Some(&data[offset..end]))
    }
}

#[cfg(test)]
mod varlen_safety_tests {
    use super::*;

    #[test]
    fn varchar_inlined_size_over_9_and_binary_overflow_return_err() {
        let mut corrupt_inlined = [0u8; 16];
        // inlined flag (bit 0) + size = 15 (> 9)
        corrupt_inlined[0] = (15u8 << VARCHAR_HEADER_FLAGS_WIDTH) | VARCHAR_HEADER_FLAG_INLINED;
        assert!(varchar_get_slice(&corrupt_inlined, &[]).is_err());

        // binary_get_slice with huge offset / huge length must not overflow or panic.
        assert!(binary_get_slice(&[0u8; 16], i64::MAX).is_err());
        let mut huge_len = [0u8; 16];
        huge_len[..8].copy_from_slice(&i64::MAX.to_le_bytes());
        assert!(binary_get_slice(&huge_len, 0).is_err());

        // string_get_utf16_at_offset works on odd-aligned buffers without alignment UB.
        let mut buf = vec![0xFFu8];
        buf.extend_from_slice(&3i32.to_le_bytes());
        for c in ['a' as u16, 'b' as u16, 'c' as u16] {
            buf.extend_from_slice(&c.to_le_bytes());
        }
        let slice = string_get_utf16_at_offset(&buf, 1).unwrap().unwrap();
        let mut out = Vec::new();
        assert_eq!(append_utf8_from_utf16(&mut out, slice), 3);
        assert_eq!(&out, b"abc");
    }
}
