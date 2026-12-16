use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet::util::{align8b, ARRAY_NDIMS_LIMIT};
use crate::parquet_read::array_levels::LevelRuns;
use crate::parquet_read::column_sink::var::ARRAY_AUX_SIZE;
use crate::parquet_read::page::{split_buffer, DataPage};
use crate::parquet_read::slicer::{ByteSink, DataPageSlicer};
use crate::parquet_read::ColumnChunkBuffers;
use crate::parquet_write::array::{append_array_null, append_array_nulls, LevelsIterator};

fn page_levels<'a>(page: &DataPage<'a>) -> ParquetResult<LevelsIterator<'a>> {
    let (rep_levels, def_levels, _) = split_buffer(page)?;
    let dims = page.descriptor.max_rep_level;
    if dims > ARRAY_NDIMS_LIMIT as i16 {
        return Err(fmt_err!(
            Unsupported,
            "too large number of array dimensions {dims}"
        ));
    }
    LevelsIterator::try_new(
        page.num_values(),
        dims,
        page.descriptor.max_def_level,
        rep_levels,
        def_levels,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn decode_array_page_filtered<T: DataPageSlicer, const FILL_NULLS: bool>(
    page: &DataPage<'_>,
    page_row_start: usize,
    page_row_count: usize,
    row_group_lo: usize,
    row_lo: usize,
    row_hi: usize,
    rows_filter: &[i64],
    slicer: &mut T,
    buffers: &mut ColumnChunkBuffers,
) -> ParquetResult<()> {
    if FILL_NULLS {
        let output_count = row_hi - row_lo;
        buffers.aux_vec.reserve(output_count * ARRAY_AUX_SIZE)?;
        if rows_filter.is_empty() {
            append_array_nulls(&mut buffers.aux_vec, &buffers.data_vec, output_count)?;
            return Ok(());
        }
    } else {
        if rows_filter.is_empty() {
            return Ok(());
        }
        buffers
            .aux_vec
            .reserve(rows_filter.len() * ARRAY_AUX_SIZE)?;
    }

    let mut levels_iter = page_levels(page)?;
    let max_rep_level = page.descriptor.max_rep_level;
    let max_def_level = page.descriptor.max_def_level;
    match max_rep_level {
        1 => decode_array_filtered_loop::<T, FILL_NULLS, 1>(
            &mut levels_iter,
            max_rep_level,
            max_def_level,
            page_row_start,
            page_row_count,
            row_group_lo,
            row_lo,
            row_hi,
            rows_filter,
            slicer,
            buffers,
        ),
        2 => decode_array_filtered_loop::<T, FILL_NULLS, 2>(
            &mut levels_iter,
            max_rep_level,
            max_def_level,
            page_row_start,
            page_row_count,
            row_group_lo,
            row_lo,
            row_hi,
            rows_filter,
            slicer,
            buffers,
        ),
        _ => decode_array_filtered_loop::<T, FILL_NULLS, 0>(
            &mut levels_iter,
            max_rep_level,
            max_def_level,
            page_row_start,
            page_row_count,
            row_group_lo,
            row_lo,
            row_hi,
            rows_filter,
            slicer,
            buffers,
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_array_filtered_loop<T: DataPageSlicer, const FILL_NULLS: bool, const REP_LEVEL: usize>(
    levels_iter: &mut LevelsIterator,
    max_rep_level: i16,
    max_def_level: i16,
    page_row_start: usize,
    page_row_count: usize,
    row_group_lo: usize,
    row_lo: usize,
    row_hi: usize,
    rows_filter: &[i64],
    slicer: &mut T,
    buffers: &mut ColumnChunkBuffers,
) -> ParquetResult<()> {
    let mut current_row = 0;
    for (i, &row) in rows_filter.iter().enumerate() {
        let next = (row as usize)
            .checked_add(row_group_lo)
            .and_then(|abs| abs.checked_sub(page_row_start))
            .filter(|&r| {
                r >= current_row
                    && r < page_row_count
                    && (!FILL_NULLS || (row_lo..row_hi).contains(&r))
            })
            .ok_or_else(|| fmt_err!(Layout, "invalid array row filter"))?;
        if next > current_row {
            let present = levels_iter.skip_rows(next - current_row, max_def_level as u32)?;
            slicer.skip(present)?;
            if FILL_NULLS {
                append_array_nulls(
                    &mut buffers.aux_vec,
                    &buffers.data_vec,
                    next - current_row.max(row_lo),
                )?;
            }
        }
        let size = read_and_append_one_row::<_, REP_LEVEL>(
            levels_iter,
            max_rep_level as usize,
            max_def_level as u32,
            slicer,
            buffers,
        )?;
        if i == 0 && rows_filter.len() > 1 {
            reserve_rows(
                levels_iter,
                buffers,
                max_rep_level as usize,
                size,
                rows_filter.len() - 1,
            )?;
        }
        current_row = next + 1;
    }
    if FILL_NULLS && current_row < row_hi {
        append_array_nulls(
            &mut buffers.aux_vec,
            &buffers.data_vec,
            row_hi - current_row.max(row_lo),
        )?;
    }
    Ok(())
}

pub(super) fn decode_array_page<T: DataPageSlicer>(
    page: &DataPage,
    row_lo: usize,
    row_hi: usize,
    slicer: &mut T,
    buffers: &mut ColumnChunkBuffers,
) -> ParquetResult<()> {
    let mut levels_iter = page_levels(page)?;
    let max_rep_level = page.descriptor.max_rep_level;
    let max_def_level = page.descriptor.max_def_level;
    buffers
        .aux_vec
        .reserve((row_hi - row_lo) * ARRAY_AUX_SIZE)?;

    match max_rep_level {
        1 => decode_array_rows::<_, 1>(
            &mut levels_iter,
            1,
            max_def_level as u32,
            row_lo,
            row_hi,
            slicer,
            buffers,
        ),
        2 => decode_array_rows::<_, 2>(
            &mut levels_iter,
            2,
            max_def_level as u32,
            row_lo,
            row_hi,
            slicer,
            buffers,
        ),
        _ => decode_array_rows::<_, 0>(
            &mut levels_iter,
            max_rep_level as usize,
            max_def_level as u32,
            row_lo,
            row_hi,
            slicer,
            buffers,
        ),
    }
}

fn decode_array_rows<T: DataPageSlicer, const D: usize>(
    levels: &mut LevelsIterator,
    dims: usize,
    max_def: u32,
    row_lo: usize,
    row_hi: usize,
    slicer: &mut T,
    buffers: &mut ColumnChunkBuffers,
) -> ParquetResult<()> {
    if row_lo > 0 {
        slicer.skip(levels.skip_rows(row_lo, max_def)?)?;
    }
    for row in row_lo..row_hi {
        let size = read_and_append_one_row::<_, D>(levels, dims, max_def, slicer, buffers)?;
        if row == row_lo && row_hi - row > 1 {
            reserve_rows(levels, buffers, dims, size, row_hi - row - 1)?;
        }
    }
    Ok(())
}

// A wide first row followed by short rows can greatly overestimate the page.
fn reserve_rows(
    levels: &LevelsIterator,
    buffers: &mut ColumnChunkBuffers,
    dims: usize,
    first_size: usize,
    rows: usize,
) -> ParquetResult<()> {
    let upper_bound = levels.rep_levels_iter.remaining() * 8 + rows * align8b(dims * 4);
    buffers
        .data_vec
        .reserve(first_size.saturating_mul(rows).min(upper_bound))?;
    Ok(())
}

#[inline]
fn read_shape_3d(reps: &mut LevelRuns) -> ParquetResult<([u32; 3], usize)> {
    reps.start_row()?;
    let (mut planes, mut rows, mut cols) = (1, 1, 1);
    let (mut max_rows, mut max_cols) = (1, 1);
    let mut count = 1;
    while let Some(rep @ 1..) = reps.peek()? {
        let n = reps.len as u32;
        if rep == 3 {
            cols += n;
        } else {
            max_cols = max_cols.max(cols);
            cols = 1;
            if rep == 2 {
                rows += n;
            } else {
                max_rows = max_rows.max(rows);
                rows = 1;
                planes += n;
            }
        }
        count += n;
        reps.len = 0;
    }
    let shape = [planes, max_rows.max(rows), max_cols.max(cols)];
    if shape.into_iter().try_fold(1, u32::checked_mul) != Some(count) {
        return Err(fmt_err!(InvalidLayout, "incomplete array structure"));
    }
    Ok((shape, count as usize))
}

#[inline]
fn read_and_append_one_row<T: DataPageSlicer, const D: usize>(
    levels: &mut LevelsIterator,
    dims: usize,
    max_def: u32,
    slicer: &mut T,
    buffers: &mut ColumnChunkBuffers,
) -> ParquetResult<usize> {
    let reps = &mut levels.rep_levels_iter;
    let mut shape = [1u32; ARRAY_NDIMS_LIMIT];
    let mut count = 1;
    if D == 1 {
        count = reps.take_row_len()?;
    } else if D == 2 {
        reps.start_row()?;
        let mut inner = 1;
        while let Some(rep @ 1..) = reps.peek()? {
            if rep == 1 {
                shape[1] = shape[1].max(inner);
                inner = 1;
                shape[0] += reps.len as u32;
            } else {
                inner += reps.len as u32;
            }
            count += reps.len;
            reps.len = 0;
        }
        shape[1] = shape[1].max(inner);
    } else if dims == 3 {
        let (dimensions, len) = read_shape_3d(reps)?;
        shape[..3].copy_from_slice(&dimensions);
        count = len;
    } else {
        reps.start_row()?;
        let mut indices = [1u32; ARRAY_NDIMS_LIMIT];
        while let Some(rep @ 1..) = reps.peek()? {
            // A repetition at depth k begins a new item in dimension k-1.
            // Every deeper dimension starts over at its first item.
            let k = rep as usize;
            indices[k - 1] += reps.len as u32;
            shape[k - 1] = shape[k - 1].max(indices[k - 1]);
            indices[k..dims].fill(1);
            count += reps.len;
            reps.len = 0;
        }
        let expected = shape[..dims]
            .iter()
            .try_fold(1usize, |n, &d| n.checked_mul(d as usize));
        if expected != Some(count) {
            return Err(fmt_err!(InvalidLayout, "incomplete array structure"));
        }
    }

    let (mut def, mut len) = levels.take_definitions(count)?;
    if def == 0 {
        if count != 1 {
            return Err(fmt_err!(Layout, "null array has repeated elements"));
        }
        append_array_null(&mut buffers.aux_vec, &buffers.data_vec)?;
        return Ok(0);
    }

    let data = &mut buffers.data_vec;
    let shape_size = if D != 0 { 8 } else { align8b(4 * dims) };
    let value_size = shape_size + 8 * count;
    // ArrayTypeDriver reads the auxiliary entry size as a signed Java int.
    if value_size > i32::MAX as usize {
        return Err(fmt_err!(Layout, "array exceeds maximum entry size"));
    }
    // ByteSink and the slicer write into spare capacity. Reserve the aligned
    // shape and exactly eight bytes per element, including nulls. Each span
    // consumes at most the remaining element count.
    data.reserve(value_size)?;
    let aux = [data.len().to_le_bytes(), value_size.to_le_bytes()];
    buffers.aux_vec.extend_from_slice(aux.as_flattened())?;
    if D == 1 {
        ByteSink::extend_from_slice(data, &(count as u64).to_le_bytes())?;
    } else if D == 2 {
        let header = [shape[0].to_le_bytes(), shape[1].to_le_bytes()];
        ByteSink::extend_from_slice(data, header.as_flattened())?;
    } else {
        for &d in &shape[..dims] {
            ByteSink::extend_from_slice(data, &d.to_le_bytes())?;
        }
        if !dims.is_multiple_of(2) {
            ByteSink::extend_from_slice(data, &0u32.to_le_bytes())?;
        }
    }
    loop {
        if def == max_def {
            slicer.next_slice_into(len, data)?;
        } else {
            for _ in 0..len {
                ByteSink::extend_from_slice(data, &f64::NAN.to_le_bytes())?;
            }
        }
        count -= len;
        if count == 0 {
            break;
        }
        (def, len) = levels.take_definitions(count)?;
    }
    Ok(value_size)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::parquet::error::ParquetErrorReason;
    use crate::parquet_read::slicer::DataPageFixedSlicer;
    use parquet2::encoding::hybrid_rle::encode_u32;
    use parquet2::encoding::Encoding;
    use parquet2::metadata::Descriptor;
    use parquet2::page::{DataPageHeader, DataPageHeaderV1};
    use parquet2::read::levels::get_bit_width;
    use parquet2::schema::types::{PhysicalType, PrimitiveType};

    fn with_page<R>(
        dims: i16,
        count: i32,
        rep: &[u8],
        def: &[u8],
        values: &[u8],
        test: impl FnOnce(&DataPage, &mut DataPageFixedSlicer<8>) -> R,
    ) -> R {
        let header = DataPageHeader::V1(DataPageHeaderV1 {
            num_values: count,
            encoding: Encoding::Plain.into(),
            definition_level_encoding: Encoding::Rle.into(),
            repetition_level_encoding: Encoding::Rle.into(),
            statistics: None,
        });
        let descriptor = Descriptor {
            primitive_type: PrimitiveType::from_physical("a".into(), PhysicalType::Double),
            max_rep_level: dims,
            max_def_level: dims + 2,
        };
        let mut bytes = vec![];
        for stream in [rep, def] {
            bytes.extend_from_slice(&(stream.len() as u32).to_le_bytes());
            bytes.extend_from_slice(stream);
        }
        bytes.extend_from_slice(values);
        let page = DataPage {
            header: &header,
            descriptor: &descriptor,
            buffer: &bytes,
        };
        test(
            &page,
            &mut DataPageFixedSlicer::new(values, values.len() / 8),
        )
    }

    fn encoded(levels: &[u32], max: i16) -> Vec<u8> {
        let mut bytes = vec![];
        encode_u32(
            &mut bytes,
            levels.iter().copied(),
            levels.len(),
            get_bit_width(max),
        )
        .unwrap();
        bytes
    }

    type InvalidPage<'a> = (i16, i32, &'a [u8], &'a [u8], &'a str);

    #[test]
    fn array_3d_shape_across_repeated_levels() {
        let shapes = [
            [1, 1, 1],
            [1, 1, 37],
            [1, 35, 1],
            [35, 1, 1],
            [2, 1, 8],
            [2, 3, 1],
            [3, 3, 7],
            [2, 4, 17],
        ];
        let mut rep = vec![];
        for [planes, rows, cols] in shapes {
            for plane in 0..planes {
                for row in 0..rows {
                    for col in 0..cols {
                        rep.push(if col > 0 {
                            3
                        } else if row > 0 {
                            2
                        } else if plane > 0 {
                            1
                        } else {
                            0
                        });
                    }
                }
            }
        }
        let bytes = encoded(&rep, 3);
        let mut levels = LevelsIterator::try_new(rep.len(), 3, 5, &bytes, &[]).unwrap();
        for shape in shapes {
            let (actual, count) = read_shape_3d(&mut levels.rep_levels_iter).unwrap();
            assert_eq!(actual, shape);
            assert_eq!(count, shape.iter().product::<u32>() as usize);
        }
        assert_eq!(levels.rep_levels_iter.remaining(), 0);
    }

    #[test]
    fn array_rejects_oversized_row_before_allocation() {
        let tas = TestAllocatorState::new();
        // One row of 2^28 doubles needs more than a signed Java int for its
        // byte size. The streams themselves consist of only three RLE runs.
        let n = 1 << 28;
        let rep = [2, 0, 0xfe, 0xff, 0xff, 0xff, 1, 1];
        let def = [0x80, 0x80, 0x80, 0x80, 2, 3];
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        tas.set_mem_rss_limit(tas.rss_mem_used() + 256);
        with_page(1, n, &rep, &def, &[], |page, slicer| {
            let err = decode_array_page(page, 0, 1, slicer, &mut buffers).unwrap_err();
            assert_eq!(err.to_string(), "array exceeds maximum entry size");
        });
        drop(buffers);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn array_level_iterator_skip_after_read() {
        let rep = encoded(&[0, 0, 1, 1, 0], 1);
        let def = encoded(&[0, 3, 2, 3, 3], 3);
        let mut levels = LevelsIterator::try_new(5, 1, 3, &rep, &def).unwrap();
        assert_eq!(levels.next_levels().unwrap().unwrap().def_levels, [0]);
        assert_eq!(levels.skip_rows(1, 3).unwrap(), 2);
        assert_eq!(levels.next_levels().unwrap().unwrap().def_levels, [3]);
        assert!(levels.next_levels().is_none());
        let err = levels.skip_rows(1, 3).unwrap_err();
        assert_eq!(err.to_string(), "array levels exhausted");

        let mut levels = LevelsIterator::try_new(1, 1, 256, &[2, 0], &[2, 1]).unwrap();
        let err = levels.next_levels().unwrap().err().unwrap();
        assert_eq!(err.to_string(), "truncated array level run");
    }

    #[test]
    fn array_rejects_truncated_values_in_skipped_row() {
        let tas = TestAllocatorState::new();
        with_page(1, 2, &[4, 0], &[2, 3, 2, 0], &[], |page, slicer| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            let err = decode_array_page(page, 1, 2, slicer, &mut buffers).unwrap_err();
            assert_eq!(err.to_string(), "fixed value skip exceeds values buffer");
        });
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn array_rejects_bad_metadata_and_lengths() {
        let tas = TestAllocatorState::new();
        let cases: &[InvalidPage] = &[
            (2, 8, &[3, 0x00], &[16, 4], "truncated array level run"),
            (
                4,
                3,
                &[3, 0b01_100_000, 0, 0],
                &[6, 6],
                "incomplete array structure",
            ),
            (0, 1, &[], &[2, 2], "invalid array level metadata"),
            (1, -1, &[2, 0], &[2, 3], "invalid array level metadata"),
            (
                33,
                1,
                &[2, 0],
                &[2, 35],
                "too large number of array dimensions 33",
            ),
            (1, 1, &[4, 0], &[2, 3], "invalid array level run length"),
            (1, 1, &[5, 0, 0], &[2, 3], "invalid array level run length"),
            (
                1,
                1,
                &[2, 0],
                &[2, 3],
                "fixed value slice exceeds values buffer",
            ),
            (
                3,
                3,
                &[3, 0b01_11_00, 0],
                &[6, 5],
                "incomplete array structure",
            ),
        ];
        for &(dims, count, rep, def, msg) in cases {
            with_page(dims, count, rep, def, &[], |page, slicer| {
                let mut buffers = ColumnChunkBuffers::new(tas.allocator());
                let err = decode_array_page(page, 0, 1, slicer, &mut buffers).unwrap_err();
                assert_eq!(err.to_string(), msg);
            });
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }

    #[test]
    fn array_empty_page_and_filters() {
        let tas = TestAllocatorState::new();
        with_page(1, 0, &[], &[], &[], |page, slicer| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            decode_array_page(page, 0, 0, slicer, &mut buffers).unwrap();
            assert!(buffers.data_vec.is_empty());
            assert!(buffers.aux_vec.is_empty());
        });
        with_page(1, 4, &[8, 0], &[8, 0], &[], |page, slicer| {
            for is_fill in [false, true] {
                for filter in [&[][..], &[0, 3], &[0, 0], &[-1], &[4]] {
                    let mut buffers = ColumnChunkBuffers::new(tas.allocator());
                    let result = if is_fill {
                        decode_array_page_filtered::<_, true>(
                            page,
                            0,
                            4,
                            0,
                            0,
                            4,
                            filter,
                            slicer,
                            &mut buffers,
                        )
                    } else {
                        decode_array_page_filtered::<_, false>(
                            page,
                            0,
                            4,
                            0,
                            0,
                            0,
                            filter,
                            slicer,
                            &mut buffers,
                        )
                    };
                    if filter.is_empty() || filter == [0, 3] {
                        result.unwrap();
                        assert!(buffers.data_vec.is_empty());
                        let expected = if is_fill { 4 } else { filter.len() };
                        assert_eq!(buffers.aux_vec.as_slice(), vec![0; expected * 16]);
                    } else {
                        assert_eq!(result.unwrap_err().to_string(), "invalid array row filter");
                    }
                }
            }
        });
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn array_jagged_inner_lists_and_filtered_page_offsets() {
        // Rows: NULL, [[-0, 2], [], [3]], empty outer list, [[4]], NULL.
        // Preserve the existing LIST layout: each empty marker occupies a NaN
        // slot. The 2D header stores the maximum inner width without padding.
        let rep = encoded(&[0, 0, 2, 1, 1, 0, 0, 0], 2);
        let def = encoded(&[0, 4, 4, 2, 4, 1, 4, 0], 4);
        let values = [-0.0, 2.0, 3.0, 4.0].map(f64::to_le_bytes).concat();
        let tas = TestAllocatorState::new();
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        let jagged = [
            3u64 | (2 << 32),
            (-0.0f64).to_bits(),
            2.0f64.to_bits(),
            f64::NAN.to_bits(),
            3.0f64.to_bits(),
        ];
        let empty = [1u64 | (1 << 32), f64::NAN.to_bits()];
        let single = [1u64 | (1 << 32), 4.0f64.to_bits()];
        let mut expected = Vec::new();
        let mut aux = Vec::new();
        for mode in 0..4 {
            with_page(2, 8, &rep, &def, &values, |page, slicer| {
                match mode {
                    0 => decode_array_page(page, 0, 5, slicer, &mut buffers),
                    1 => decode_array_page(page, 1, 4, slicer, &mut buffers),
                    2 => decode_array_page_filtered::<_, false>(
                        page,
                        100,
                        5,
                        98,
                        0,
                        0,
                        &[3, 5],
                        slicer,
                        &mut buffers,
                    ),
                    _ => decode_array_page_filtered::<_, true>(
                        page,
                        100,
                        5,
                        101,
                        1,
                        5,
                        &[0, 2],
                        slicer,
                        &mut buffers,
                    ),
                }
                .unwrap();
            });
            let rows: &[&[u64]] = match mode {
                0 => &[&[], &jagged, &empty, &single, &[]],
                1 => &[&jagged, &empty, &single],
                2 => &[&jagged, &single],
                _ => &[&jagged, &[], &single, &[]],
            };
            for row in rows {
                aux.extend_from_slice(&expected.len().to_le_bytes());
                aux.extend_from_slice(&std::mem::size_of_val(*row).to_le_bytes());
                expected.extend(row.iter().flat_map(|x| x.to_le_bytes()));
            }
            assert_eq!(buffers.aux_vec.as_slice(), aux);
            assert_eq!(buffers.data_vec.as_slice(), expected);
        }
        drop(buffers);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn array_mixed_runs_and_padded_tail() {
        let tas = TestAllocatorState::new();
        // One 1D row crosses packed -> RLE -> packed. The next starts in
        // the last packed group, whose unused high bits are deliberately set.
        let rep = [3, 0xfe, 18, 1, 3, 0xf9];
        let def = [36, 3, 2, 0, 2, 3];
        let values = (0..19)
            .flat_map(|i| (i as f64).to_le_bytes())
            .collect::<Vec<_>>();
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        with_page(1, 20, &rep, &def, &values, |page, slicer| {
            decode_array_page_filtered::<_, false>(page, 0, 3, 0, 0, 0, &[2], slicer, &mut buffers)
                .unwrap();
        });
        assert_eq!(
            buffers.aux_vec.as_slice(),
            [0u64, 16].map(u64::to_le_bytes).concat()
        );
        assert_eq!(
            buffers.data_vec.as_slice(),
            [1u64, 18.0f64.to_bits()].map(u64::to_le_bytes).concat()
        );
        drop(buffers);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn array_v1_count_checks_runs_and_ignores_padding() {
        use crate::parquet_read::decode::page_row_count;
        use qdb_core::col_type::{encode_array_type, ColumnTypeTag};
        for dims in [1, 2, 3, 5, 32] {
            let ty = encode_array_type(ColumnTypeTag::Double, dims as i32).unwrap();
            let bad = with_page(dims, 11, &[2, 0], &[], &[], |page, _| {
                page_row_count(page, ty)
            });
            assert_eq!(bad.unwrap_err().to_string(), "missing array level run");
            for n in [0, 1, 7, 8, 9, 63, 64, 65, 1031] {
                let rep: Vec<_> = (0..n)
                    .map(|i| if i % 17 < 3 { 0 } else { dims as u32 })
                    .collect();
                let expected = rep.iter().filter(|&&r| r == 0).count();
                with_page(dims, n, &encoded(&rep, dims), &[], &[], |page, _| {
                    assert_eq!(page_row_count(page, ty).unwrap(), expected);
                });
            }
        }
    }

    #[test]
    fn array_legacy_unpadded_singleton() {
        let tas = TestAllocatorState::new();
        let value = 1.0_f64.to_le_bytes();
        // The last group holds one two-bit definition level and no padding byte.
        with_page(1, 1, &[2, 0], &[3, 3], &value, |page, slicer| {
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            decode_array_page(page, 0, 1, slicer, &mut buffers).unwrap();
            assert_eq!(
                buffers.data_vec.as_slice(),
                [1u64.to_le_bytes(), value].concat()
            );
            assert_eq!(
                buffers.aux_vec.as_slice(),
                [0u64, 16].map(u64::to_le_bytes).concat()
            );
        });
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn array_legacy_unpadded_v1_filtered() {
        use crate::parquet_read::decode::page_row_count;
        use qdb_core::col_type::{encode_array_type, ColumnTypeTag};

        // [[1]], [[null, 2]]: repetitions [0, 0, 2], definitions [4, 3, 4].
        // Both streams end one byte short of a full group.
        let tas = TestAllocatorState::new();
        let ty = encode_array_type(ColumnTypeTag::Double, 2).unwrap();
        let values = [1.0, 2.0].map(f64::to_le_bytes).concat();
        with_page(2, 3, &[3, 0x20], &[3, 0x1c, 1], &values, |page, slicer| {
            assert_eq!(page_row_count(page, ty).unwrap(), 2);
            let mut buffers = ColumnChunkBuffers::new(tas.allocator());
            decode_array_page_filtered::<_, false>(page, 0, 2, 0, 0, 0, &[1], slicer, &mut buffers)
                .unwrap();
            let expected = [1u64 | (2 << 32), f64::NAN.to_bits(), 2.0f64.to_bits()];
            assert_eq!(
                buffers.data_vec.as_slice(),
                expected.map(u64::to_le_bytes).concat()
            );
            assert_eq!(
                buffers.aux_vec.as_slice(),
                [0u64, 24].map(u64::to_le_bytes).concat()
            );
        });
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn array_rejects_malformed_levels() {
        let tas = TestAllocatorState::new();
        let cases: &[InvalidPage] = &[
            (1, 1, &[], &[2, 3], "missing array level run"),
            (1, 1, &[2, 0], &[], "missing array level run"),
            (1, 1, &[2], &[2, 3], "truncated array level run"),
            (1, 5, &[3, 0x1e], &[3, 0xff], "truncated array level run"),
            (1, 1, &[2, 0], &[0x80], "truncated array level run"),
            (1, 1, &[0, 0], &[2, 3], "invalid array level run length"),
            (1, 1, &[1, 0], &[2, 3], "invalid array level run length"),
            (1, 1, &[2, 1], &[2, 3], "expected array row start"),
            (1, 1, &[3, 1], &[2, 3], "expected array row start"),
            (2, 1, &[2, 3], &[2, 4], "array level exceeds maximum"),
            (2, 1, &[2, 0], &[3, 5, 0, 0], "array level exceeds maximum"),
            (1, 2, &[3, 2], &[2, 3], "missing array level run"),
            (
                1,
                2,
                &[3, 2],
                &[4, 3],
                "fixed value slice exceeds values buffer",
            ),
            (1, 2, &[3, 2], &[4, 0], "null array has repeated elements"),
            (
                1,
                1,
                &[2, 0],
                &[0xff, 0xff, 0xff, 0xff, 0x7f, 0],
                "invalid array level run length",
            ),
        ];
        for &(dims, count, rep, def, msg) in cases {
            let err = with_page(
                dims,
                count,
                rep,
                def,
                &1.0_f64.to_le_bytes(),
                |page, slicer| {
                    let mut buffers = ColumnChunkBuffers::new(tas.allocator());
                    decode_array_page(page, 0, 1, slicer, &mut buffers).unwrap_err()
                },
            );
            assert_eq!(err.to_string(), msg);
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }

    #[test]
    fn array_mixed_definitions_need_no_scratch() {
        // Preallocate only the final output. No array length should require a second
        // allocation to materialize definitions or repetitions.
        let tas = TestAllocatorState::new();
        for dims in [1, 2, 3, 4, 5, 32] {
            for n in [1, 7, 8, 9, 31, 32, 63, 64, 65, 127, 128, 4097] {
                let mut buffers = ColumnChunkBuffers::new(tas.allocator());
                let mut rep = vec![dims as u32; n];
                rep[0] = 0;
                let mut def = vec![];
                let mut values = vec![];
                let mut expected = vec![];
                for i in 1..=dims {
                    expected
                        .extend_from_slice(&(if i == dims { n as u32 } else { 1 }).to_le_bytes());
                }
                expected.resize(align8b(expected.len()), 0);
                for i in 0..n {
                    let is_null = i % 2 == 0;
                    def.push((dims + 2) as u32 - u32::from(is_null));
                    let value = match i % 8 {
                        1 => -0.0,
                        3 => f64::INFINITY,
                        5 => f64::from_bits(0x7ff8_0000_0000_0001),
                        _ => f64::from_bits(1),
                    };
                    if !is_null {
                        values.extend_from_slice(&value.to_le_bytes());
                    }
                    expected
                        .extend_from_slice(&if is_null { f64::NAN } else { value }.to_le_bytes());
                }
                buffers.aux_vec.reserve(16).unwrap();
                buffers.data_vec.reserve(expected.len()).unwrap();
                tas.set_mem_rss_limit(tas.rss_mem_used() + 1);
                with_page(
                    dims,
                    n as i32,
                    &encoded(&rep, dims),
                    &encoded(&def, dims + 2),
                    &values,
                    |page, slicer| {
                        decode_array_page(page, 0, 1, slicer, &mut buffers).unwrap();
                    },
                );
                tas.set_mem_rss_limit(0);
                assert_eq!(&buffers.data_vec[..], expected);
                assert_eq!(
                    &buffers.aux_vec[..],
                    [0, expected.len()].map(usize::to_le_bytes).concat()
                );
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // The memory limit must still reject an oversized output row even though
    // the reader no longer allocates scratch space for individual levels.
    fn check_null_elements<const D: usize, const FILTERED: bool>(n: usize, has_limit: bool) {
        let tas = TestAllocatorState::new();
        let mut rep = vec![D as u32; n];
        rep[0] = 0;
        let rep = encoded(&rep, D as i16);
        let def = encoded(&vec![D as u32; n], D as i16 + 1);
        let mut levels = LevelsIterator::try_new(n, D as i16, D as i16 + 1, &rep, &def).unwrap();
        let mut buffers = ColumnChunkBuffers::new(tas.allocator());
        let mut slicer = DataPageFixedSlicer::<8>::new(&[], 0);
        if has_limit {
            tas.set_mem_rss_limit(tas.rss_mem_used() + 256);
        }
        let result = if FILTERED {
            decode_array_filtered_loop::<_, false, D>(
                &mut levels,
                D as i16,
                D as i16 + 1,
                0,
                1,
                0,
                0,
                1,
                &[0],
                &mut slicer,
                &mut buffers,
            )
        } else {
            decode_array_rows::<_, D>(
                &mut levels,
                D,
                D as u32 + 1,
                0,
                1,
                &mut slicer,
                &mut buffers,
            )
        };
        if has_limit {
            let err = result.expect_err("the oversized row must exceed the memory limit");
            assert!(
                matches!(err.reason(), ParquetErrorReason::OutOfMemory(_)),
                "{err:?}"
            );
        } else {
            result.unwrap();
            let shape = if D == 1 {
                n as u64
            } else {
                1 | (n as u64) << 32
            };
            let mut expected = shape.to_le_bytes().to_vec();
            expected.extend_from_slice(&f64::NAN.to_le_bytes().repeat(n));
            assert_eq!(
                buffers.aux_vec.as_slice(),
                [0, expected.len()].map(usize::to_le_bytes).concat()
            );
            assert_eq!(buffers.data_vec.as_slice(), expected);
        }
        drop(buffers);
        assert_eq!(tas.rss_mem_used(), 0, "decode leaked memory");
    }

    #[test]
    fn array_null_elements_decode_without_values() {
        check_null_elements::<1, false>(256, false);
        check_null_elements::<2, false>(256, false);
        check_null_elements::<1, true>(256, false);
        check_null_elements::<2, true>(256, false);
    }

    #[test]
    fn array_null_elements_allocation_failure_returns_error() {
        check_null_elements::<1, false>(4096, true);
        check_null_elements::<2, false>(4096, true);
        check_null_elements::<1, true>(4096, true);
        check_null_elements::<2, true>(4096, true);
    }
}
