use super::{make_room, DecodeModeContext, FilterDecodeContext};
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet::util::{align8b, ARRAY_NDIMS_LIMIT};
use crate::parquet_read::array_levels::{ArrayLevels, LevelRuns};
use crate::parquet_read::column_sink::var::ARRAY_AUX_SIZE;
use crate::parquet_read::page::{split_buffer, DataPage};
use crate::parquet_read::slicer::{ByteSink, DataPageSlicer};
use crate::parquet_read::ColumnChunkBuffers;
use crate::parquet_write::array::{append_array_null, append_array_nulls, append_raw_array};
use std::ops::Range;

fn page_levels<'a>(page: &DataPage<'a>) -> ParquetResult<ArrayLevels<'a>> {
    let (rep_levels, def_levels, _) = split_buffer(page)?;
    let dims = page.descriptor.max_rep_level;
    if dims < 1 {
        return Err(fmt_err!(
            InvalidLayout,
            "invalid array max repetition level {dims}"
        ));
    }
    if dims > ARRAY_NDIMS_LIMIT as i16 {
        return Err(fmt_err!(
            Unsupported,
            "too large number of array dimensions {dims}"
        ));
    }
    ArrayLevels::try_new(
        page.num_values(),
        dims,
        page.descriptor.max_def_level,
        rep_levels,
        def_levels,
    )
}

pub(super) fn decode_array_page<T: DataPageSlicer, const FILL_NULLS: bool>(
    page: &DataPage,
    mode: DecodeModeContext<'_>,
    slicer: &mut T,
    buffers: &mut ColumnChunkBuffers,
) -> ParquetResult<()> {
    if mode
        .filter
        .is_some_and(|filter| filter.rows_filter.is_empty())
    {
        if FILL_NULLS {
            reserve_aux(buffers, mode.row_lo, mode.row_hi)?;
            append_array_nulls(
                &mut buffers.aux_vec,
                &buffers.data_vec,
                mode.output_row_count(),
            )?;
        }
        return Ok(());
    }

    let mut levels = page_levels(page)?;
    match levels.dims() {
        1 => decode_array_rows::<_, FILL_NULLS, 1>(&mut levels, mode, slicer, buffers),
        2 => decode_array_rows::<_, FILL_NULLS, 2>(&mut levels, mode, slicer, buffers),
        _ => decode_array_rows::<_, FILL_NULLS, 0>(&mut levels, mode, slicer, buffers),
    }
}

fn decode_array_rows<T: DataPageSlicer, const FILL_NULLS: bool, const D: usize>(
    levels: &mut ArrayLevels,
    mode: DecodeModeContext<'_>,
    slicer: &mut T,
    buffers: &mut ColumnChunkBuffers,
) -> ParquetResult<()> {
    let DecodeModeContext { row_lo, row_hi, filter } = mode;
    if let Some(filter) = filter {
        return decode_filtered_rows::<_, FILL_NULLS, D>(
            levels,
            row_lo..row_hi,
            filter,
            slicer,
            buffers,
        );
    }

    reserve_aux(buffers, row_lo, row_hi)?;
    if row_lo > 0 {
        slicer.skip(levels.skip_rows(row_lo)?)?;
    }
    for row in row_lo..row_hi {
        let size = read_and_append_one_row::<_, D>(levels, slicer, buffers)?;
        if row == row_lo && row_hi - row > 1 {
            reserve_rows(levels, buffers, size, row_hi - row - 1)?;
        }
    }
    Ok(())
}

fn decode_filtered_rows<T: DataPageSlicer, const FILL_NULLS: bool, const D: usize>(
    levels: &mut ArrayLevels,
    rows: Range<usize>,
    filter: FilterDecodeContext<'_>,
    slicer: &mut T,
    buffers: &mut ColumnChunkBuffers,
) -> ParquetResult<()> {
    let FilterDecodeContext {
        page_row_start,
        page_row_count,
        row_group_lo,
        rows_filter,
    } = filter;
    if FILL_NULLS {
        reserve_aux(buffers, rows.start, rows.end)?;
    } else {
        reserve_aux(buffers, 0, rows_filter.len())?;
    }
    let mut current_row = 0;
    for (i, &row) in rows_filter.iter().enumerate() {
        let next = (row as usize)
            .checked_add(row_group_lo)
            .and_then(|abs| abs.checked_sub(page_row_start))
            .filter(|&r| {
                r >= current_row && r < page_row_count && (!FILL_NULLS || rows.contains(&r))
            })
            .ok_or_else(|| fmt_err!(Layout, "invalid array row filter"))?;
        if next > current_row {
            let present = levels.skip_rows(next - current_row)?;
            slicer.skip(present)?;
            if FILL_NULLS {
                append_array_nulls(
                    &mut buffers.aux_vec,
                    &buffers.data_vec,
                    next - current_row.max(rows.start),
                )?;
            }
        }
        let size = read_and_append_one_row::<_, D>(levels, slicer, buffers)?;
        if i == 0 && rows_filter.len() > 1 {
            reserve_rows(levels, buffers, size, rows_filter.len() - 1)?;
        }
        current_row = next + 1;
    }
    if FILL_NULLS && current_row < rows.end {
        append_array_nulls(
            &mut buffers.aux_vec,
            &buffers.data_vec,
            rows.end - current_row.max(rows.start),
        )?;
    }
    Ok(())
}

fn reserve_aux(buffers: &mut ColumnChunkBuffers, lo: usize, hi: usize) -> ParquetResult<()> {
    let rows = hi
        .checked_sub(lo)
        .filter(|rows| rows.checked_mul(ARRAY_AUX_SIZE).is_some())
        .ok_or_else(|| fmt_err!(Layout, "invalid array row range"))?;
    make_room(&mut buffers.aux_vec, rows, ARRAY_AUX_SIZE)
}

// A wide first row followed by short rows can greatly overestimate the page.
fn reserve_rows(
    levels: &ArrayLevels,
    buffers: &mut ColumnChunkBuffers,
    first_size: usize,
    rows: usize,
) -> ParquetResult<()> {
    let upper_bound = levels.reps.remaining() * 8 + rows * align8b(levels.dims() * 4);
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
    while let Some((rep, len)) = reps.take_continuation_run()? {
        let n = len as u32;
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
    }
    let shape = [planes, max_rows.max(rows), max_cols.max(cols)];
    Ok((shape, count as usize))
}

fn append_empty_array(
    buffers: &mut ColumnChunkBuffers,
    shape: &[u32],
    count: usize,
    deepest: u32,
    max_def: u32,
) -> ParquetResult<usize> {
    let dims = shape.len();
    let prefix = if count == 1 && deepest == 1 {
        0
    } else {
        // Repetitions reveal dimensions with multiple items. Definitions
        // also reveal singleton lists before the first empty dimension.
        let repeated = shape.iter().rposition(|&n| n > 1).map_or(0, |i| i + 1);
        let defined = if max_def as usize == dims + 2 {
            deepest as usize - 1
        } else if max_def as usize == 2 * dims + 1 {
            deepest as usize / 2
        } else {
            1
        };
        defined.max(repeated).min(dims - 1)
    };
    let mut header = [[0; 4]; ARRAY_NDIMS_LIMIT];
    for (dst, dim) in header.iter_mut().zip(&shape[..prefix]) {
        *dst = dim.to_le_bytes();
    }
    let size = align8b(dims * 4);
    append_raw_array(
        &mut buffers.aux_vec,
        &mut buffers.data_vec,
        &header.as_flattened()[..size],
    )?;
    Ok(size)
}

#[inline]
fn read_and_append_one_row<T: DataPageSlicer, const D: usize>(
    levels: &mut ArrayLevels,
    slicer: &mut T,
    buffers: &mut ColumnChunkBuffers,
) -> ParquetResult<usize> {
    let dims = levels.dims();
    let max_def = levels.max_def();
    let reps = &mut levels.reps;
    let mut shape = [1u32; ARRAY_NDIMS_LIMIT];
    let mut count = 1;
    if D == 1 {
        count = reps.take_row_len()?;
    } else if D == 2 {
        reps.start_row()?;
        let mut inner = 1;
        while let Some((rep, len)) = reps.take_continuation_run()? {
            if rep == 1 {
                shape[1] = shape[1].max(inner);
                inner = 1;
                shape[0] += len as u32;
            } else {
                inner += len as u32;
            }
            count += len;
        }
        shape[1] = shape[1].max(inner);
    } else if dims == 3 {
        let (dimensions, len) = read_shape_3d(reps)?;
        shape[..3].copy_from_slice(&dimensions);
        count = len;
    } else {
        reps.start_row()?;
        let mut indices = [1u32; ARRAY_NDIMS_LIMIT];
        while let Some((rep, len)) = reps.take_continuation_run()? {
            // A repetition at depth k begins a new item in dimension k-1.
            // Every deeper dimension starts over at its first item.
            let k = rep as usize;
            indices[k - 1] += len as u32;
            shape[k - 1] = shape[k - 1].max(indices[k - 1]);
            indices[k..dims].fill(1);
            count += len;
        }
    }

    let defs = &mut levels.defs;
    let (mut def, mut len) = defs.take_definitions(count)?;
    if def == 0 {
        if count != 1 {
            return Err(fmt_err!(Layout, "null array has repeated elements"));
        }
        append_array_null(&mut buffers.aux_vec, &buffers.data_vec)?;
        return Ok(0);
    }

    // A null leaf counts as an element. Lower levels can mark empty
    // lists when the schema has at least two optional nodes.
    if def + 1 < max_def && max_def as usize >= dims + 2 {
        (def, len) = defs.take_list_markers(def, len, count)?;
        if len == count {
            return append_empty_array(buffers, &shape[..dims], count, def, max_def);
        }
    }

    // Empty prefixes need no rectangular element grid.
    if D != 1 {
        let dim_count = if D == 2 { 2 } else { dims };
        match shape[..dim_count]
            .iter()
            .try_fold(1usize, |n, &d| n.checked_mul(d as usize))
        {
            Some(expected) if expected == count => {}
            Some(expected) => {
                return Err(fmt_err!(
                    InvalidLayout,
                    "incomplete array structure: expected {expected} elements, present {count}"
                ));
            }
            None => {
                return Err(fmt_err!(
                    InvalidLayout,
                    "incomplete array structure: expected element count overflows, present {count}"
                ));
            }
        }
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
    // Both loops reserve one entry per output row, including any nulls
    // inserted between the strictly increasing filtered row indices.
    debug_assert!(buffers.aux_vec.capacity() - buffers.aux_vec.len() >= ARRAY_AUX_SIZE);
    ByteSink::extend_from_slice(&mut buffers.aux_vec, aux.as_flattened())?;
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
        } else if def == 0 {
            return Err(fmt_err!(Layout, "null array has repeated elements"));
        } else {
            for _ in 0..len {
                ByteSink::extend_from_slice(data, &f64::NAN.to_le_bytes())?;
            }
        }
        count -= len;
        if count == 0 {
            break;
        }
        if defs.has_packed_definitions(count) {
            count -= append_packed_definitions(defs, count, slicer, data)?;
            if count == 0 {
                break;
            }
        }
        (def, len) = defs.take_definitions(count)?;
    }
    Ok(value_size)
}

// A mixed packed group may contain a new run at every position. Borrow
// its physical values once and expand them in the order of the set bits.
#[inline(never)]
fn append_packed_definitions<T: DataPageSlicer>(
    defs: &mut LevelRuns,
    count: usize,
    slicer: &mut T,
    data: &mut crate::allocator::AcVec<u8>,
) -> ParquetResult<usize> {
    let mut left = count;
    while let Some((len, mut mask, width)) = defs.take_packed_definitions(left)? {
        let present = mask.count_ones() as usize;
        if present == len {
            slicer.next_slice_into(len, data)?;
        } else if let Some(raw) = slicer.next_raw_slice(present) {
            const NULLS: [[u8; 8]; 32] = [f64::NAN.to_le_bytes(); 32];
            let start = data.len();
            ByteSink::extend_from_slice(data, NULLS[..len].as_flattened())?;
            let values = data[start..].as_chunks_mut::<8>().0;
            for value in raw.as_chunks::<8>().0 {
                let bit = mask.trailing_zeros() as usize;
                let index = match width {
                    2 => bit / 2,
                    3 => bit / 3,
                    _ => bit / width,
                };
                values[index] = *value;
                mask &= mask - 1;
            }
        } else {
            // Dictionary slicers cannot provide a contiguous slice.
            for _ in 0..len {
                if mask & 1 != 0 {
                    slicer.next_slice_into(1, data)?;
                } else {
                    ByteSink::extend_from_slice(data, &f64::NAN.to_le_bytes())?;
                }
                mask >>= width;
            }
        }
        left -= len;
    }
    Ok(count - left)
}

#[cfg(test)]
mod tests;
