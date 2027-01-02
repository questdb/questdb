use crate::allocator::QdbAllocator;
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet::qdb_metadata::{QdbMetaCol, QdbMetaColFormat};
use crate::parquet_metadata::reader::ParquetMetaReader;
use crate::parquet_metadata::row_group::RowGroupBlockReader;
use crate::parquet_metadata::types::{ColumnFlags, StatFlags};
use crate::parquet_read::column_chunk::{ChunkBytes, ColumnChunk, FileExtents};
use crate::parquet_read::column_sink::var::copy_varchar_slices;
use crate::parquet_read::decode_column::{
    decode_column_chunk_filtered_with_options, decode_column_chunk_with_options,
    pre_reserve_output_buffers, reconstruct_descriptor, DecodeColumnOptions,
};
use crate::parquet_read::decode_progress::{ChunkState, WantedRows, WindowDecode};
#[cfg(feature = "batch-engine")]
use crate::parquet_read::dictionary_filter::FilterChunk;
use crate::parquet_read::page_index::ValidatedOffsetIndex;
use crate::parquet_read::row_groups::{
    decode_records_top_rows, has_no_null_sentinel, plan_decode_conversion, post_convert, DecodeAs,
};
#[cfg(target_os = "linux")]
use crate::parquet_read::row_groups::{
    maybe_prefetch_filtered_row_group, maybe_prefetch_row_groups,
};
use crate::parquet_read::{DecodeContext, RowGroupBuffers, VarcharSliceBufGuard};
use parquet2::compression::Compression;
use parquet2::metadata::Descriptor;
use parquet2::schema::Repetition;
use qdb_core::col_type::{ColumnType, ColumnTypeTag};
use std::sync::Arc;

use crate::parquet_read::row_groups::ParquetColumnIndex;

/// Source of column-chunk bytes for a row-group decode.
#[derive(Clone, Copy)]
pub enum ColumnChunkSource<'a> {
    File(&'a [u8]),
    Buffers(&'a [u64]),
    /// The parts of the file that its reader has read, see [`FileExtents`].
    Extents(&'a FileExtents),
}

impl<'a> ColumnChunkSource<'a> {
    /// Validate the source shape against the requested column count.
    /// `File` and `Extents` have no per-column shape to check; `Buffers`
    /// must hold two entries (addr, size) per column.
    fn validate(&self, col_pairs_len: usize) -> ParquetResult<()> {
        match self {
            Self::File(file_data) => {
                if file_data.is_empty() {
                    return Err(fmt_err!(InvalidType, "parquet file data is empty"));
                }
                Ok(())
            }
            Self::Buffers(chunks) => {
                if chunks.len() != 2 * col_pairs_len {
                    return Err(fmt_err!(
                        InvalidType,
                        "chunks slice length {} does not match expected {} (2 * column count)",
                        chunks.len(),
                        2 * col_pairs_len
                    ));
                }
                Ok(())
            }
            Self::Extents(_) => Ok(()),
        }
    }

    /// Return the bytes of the column chunk for column at `dest_col_idx`.
    fn chunk_data(
        &self,
        dest_col_idx: usize,
        parquet_col_idx: usize,
        col_start: usize,
        col_len: usize,
    ) -> ParquetResult<ChunkBytes<'a>> {
        match self {
            Self::File(file_data) => col_start
                .checked_add(col_len)
                .and_then(|col_end| file_data.get(col_start..col_end))
                .map(ChunkBytes::from)
                .ok_or_else(|| {
                    fmt_err!(
                        InvalidType,
                        "column chunk range {}..{} exceeds file data length {} (parquet column {})",
                        col_start,
                        col_start.saturating_add(col_len),
                        file_data.len(),
                        parquet_col_idx
                    )
                }),
            Self::Buffers(chunks) => {
                let slice = chunk_slice(chunks, dest_col_idx, parquet_col_idx)?;
                // Pages self-terminate, so a wrong lease size is otherwise
                // silently tolerated; assert it matches the `_pm` length.
                debug_assert_eq!(
                    slice.len(),
                    col_len,
                    "buffer chunk length {} != _pm col_len {} (parquet column {})",
                    slice.len(),
                    col_len,
                    parquet_col_idx
                );
                Ok(slice.into())
            }
            Self::Extents(extents) => ChunkBytes::read(extents, col_start, col_len),
        }
    }

    /// Return the chunk of the column at `dest_col_idx`, which `prepared` describes.
    fn column_chunk(
        &self,
        dest_col_idx: usize,
        parquet_col_idx: usize,
        prepared: &PreparedColumn<'_>,
    ) -> ParquetResult<ColumnChunk<'a>> {
        Ok(ColumnChunk {
            bytes: self.chunk_data(
                dest_col_idx,
                parquet_col_idx,
                prepared.col_start,
                prepared.col_len,
            )?,
            compression: prepared.compression,
            descriptor: prepared.descriptor.clone(),
            num_values: prepared.num_values,
        })
    }
}

/// Per-column data derived from `_pm` metadata, ready for handoff to
/// `decode_column_chunk_with_params`. Shared between the mmap and
/// buffer-based decode paths.
struct PreparedColumn<'a> {
    col_info: QdbMetaCol,
    compression: Compression,
    descriptor: Descriptor,
    num_values: i64,
    /// Absolute byte offset of the column chunk inside the parquet file.
    /// Used by the mmap path; ignored by the buffer-based path.
    col_start: usize,
    /// Compressed byte length of the column chunk.
    col_len: usize,
    column_name: &'a str,
    /// True when the column is statistically all-null and the caller should
    /// skip the actual page decode.
    is_all_null: bool,
    original_column_type: ColumnType,
    col_top: usize,
}

/// The row-group-invariant half of a [`PreparedColumn`]: the column type/info,
/// the reconstructed parquet descriptor, and the column name. These depend only
/// on `column_idx`, so `decode_row_group_range` builds them once per column
/// instead of once per (column, row group).
struct PreparedColumnMeta<'a> {
    col_info: QdbMetaCol,
    descriptor: Descriptor,
    column_name: &'a str,
    original_column_type: ColumnType,
}

/// The per-row-group half of a [`PreparedColumn`]: column-chunk codec, value
/// count, byte range, and the all-null fast-path flag. Read fresh for each row
/// group from its [`RowGroupBlockReader`].
struct PreparedChunk {
    compression: Compression,
    num_values: i64,
    col_start: usize,
    col_len: usize,
    is_all_null: bool,
    col_top: usize,
    /// Every value of the chunk is ASCII, by the chunk's own flag.
    is_ascii: bool,
}

impl PreparedChunk {
    /// The column info to decode this chunk with: the column's, with the ASCII flag the chunk
    /// adds for itself.
    fn col_info(&self, mut col_info: QdbMetaCol) -> QdbMetaCol {
        if self.is_ascii {
            col_info.ascii = Some(true);
        }
        col_info
    }
}

/// Resolve the decode-time column type from the sidecar's stored column type
/// and the caller-requested target type. Mirrors the resolution that
/// [`crate::parquet_read::row_groups::ParquetDecoder::decode_row_group`]
/// performs on the legacy file path so both planning paths share semantics.
///
/// Returns `(column_type, original_column_type)` where `column_type` is what
/// the per-page decoder should produce, and `original_column_type` is the
/// type the buffer holds before [`post_convert`] runs. They differ when
/// [`plan_decode_conversion`] picks `DecodeAs::Source` and post_convert is
/// expected to convert in place.
fn resolve_decode_column_type(
    sidecar_column_type: ColumnType,
    to_column_type: ColumnType,
    column_idx: usize,
) -> ParquetResult<(ColumnType, ColumnType)> {
    let mut column_type = sidecar_column_type;

    // Symbol columns in QDB-written parquet are stored as BYTE_ARRAY (UTF-8),
    // matching String/Varchar/VarcharSlice physically.
    if column_type.tag() == ColumnTypeTag::Symbol
        && (to_column_type.tag() == ColumnTypeTag::Varchar
            || to_column_type.tag() == ColumnTypeTag::VarcharSlice
            || to_column_type.tag() == ColumnTypeTag::String)
    {
        column_type = to_column_type;
    }

    // VarcharSlice is a zero-copy decode format over the same UTF-8 bytes
    // that back Varchar/String.
    if (column_type.tag() == ColumnTypeTag::Varchar || column_type.tag() == ColumnTypeTag::String)
        && to_column_type.tag() == ColumnTypeTag::VarcharSlice
    {
        column_type = to_column_type;
    }

    let original_column_type = column_type;
    if column_type != to_column_type {
        match plan_decode_conversion(column_type.tag(), to_column_type.tag()) {
            Some(DecodeAs::Target) => column_type = to_column_type,
            Some(DecodeAs::Source) => {} // post_convert handles the conversion
            None => {
                return Err(fmt_err!(
                    InvalidType,
                    "requested column type {} does not match file column type {}, column index: {}",
                    to_column_type,
                    column_type,
                    column_idx
                ));
            }
        }
    }

    Ok((column_type, original_column_type))
}

/// Count of column-top rows that fall inside the decoded window.
///
/// `rg_column_top` is the per-row-group column top: for a no-sentinel source in a chunk without
/// definition levels (a Required column of QuestDB 9.4.x and older) it equals the column chunk's
/// null count and leads the chunk. The decoded buffer starts at row-group row `row_group_lo`, so
/// the leading nulls present in this window are the column-top rows minus those skipped before
/// the window start, clamped to the window length.
fn window_leading_nulls(rg_column_top: usize, row_group_lo: usize, row_group_hi: usize) -> usize {
    rg_column_top
        .saturating_sub(row_group_lo)
        .min(row_group_hi.saturating_sub(row_group_lo))
}

/// Whether a `_pm` decode that records no column-top rows takes them from the chunk null counts,
/// as leading rows: a source type without a NULL sentinel whose chunk has no definition levels (a
/// Required column of QuestDB 9.4.x and older), which decodes its top rows as the stored 0 at any
/// width. The decode of a chunk with definition levels at the width of such a type records them
/// itself, and to a type with a NULL writes that NULL. The null count of a source type with a
/// NULL counts its NULLs, not a column top.
fn takes_counted_column_top(
    original_column_type: ColumnType,
    decode_type: ColumnType,
    has_def_levels: bool,
) -> bool {
    has_no_null_sentinel(original_column_type.tag())
        && (!has_def_levels || has_no_null_sentinel(decode_type.tag()))
}

/// Builds the row-group-invariant [`PreparedColumnMeta`] from the `_pm` column
/// descriptor: bounds check, base column type with the Symbol->Varchar /
/// Varchar->VarcharSlice overrides, column name, and reconstructed descriptor.
fn prepare_column_meta<'a>(
    parquet_meta_reader: &'a ParquetMetaReader,
    column_idx: usize,
    to_column_type: ColumnType,
    col_count: u32,
) -> ParquetResult<PreparedColumnMeta<'a>> {
    if column_idx >= col_count as usize {
        return Err(fmt_err!(
            InvalidType,
            "column index {} out of range [0,{})",
            column_idx,
            col_count
        ));
    }

    let col_desc = parquet_meta_reader.column_descriptor(column_idx)?;
    let col_type_code = col_desc.col_type;
    let sidecar_column_type = ColumnType::try_from(col_type_code)?;

    let (column_type, original_column_type) =
        resolve_decode_column_type(sidecar_column_type, to_column_type, column_idx)?;

    let flags = ColumnFlags(col_desc.flags);
    let field_rep = flags
        .repetition()
        .unwrap_or(crate::parquet_metadata::types::FieldRepetition::Optional);
    let repetition: Repetition = field_rep.into();

    let column_name = parquet_meta_reader
        .column_name(column_idx)
        .unwrap_or("<unknown>");

    let format = if flags.is_local_key_global() {
        Some(QdbMetaColFormat::LocalKeyIsGlobal)
    } else {
        None
    };
    // The header flag covers the whole column, but only in a snapshot that still vouches for
    // it; prepare_chunk() reads the flag each chunk carries for itself.
    let ascii = if flags.is_ascii() && parquet_meta_reader.is_header_ascii_valid() {
        Some(true)
    } else {
        None
    };

    let col_info = QdbMetaCol {
        id: None,
        column_type,
        column_top: 0,
        format,
        ascii,
    };

    if col_desc.physical_type == 7 && col_desc.fixed_byte_len <= 0 {
        return Err(fmt_err!(
            InvalidLayout,
            "invalid FixedLenByteArray byte length {} for column {:?}",
            col_desc.fixed_byte_len,
            column_name
        ));
    }
    let descriptor = reconstruct_descriptor(
        col_desc.physical_type,
        col_desc.fixed_byte_len,
        col_desc.max_rep_level,
        col_desc.max_def_level,
        repetition,
    );

    Ok(PreparedColumnMeta {
        col_info,
        descriptor,
        column_name,
        original_column_type,
    })
}

/// Reads the per-row-group [`PreparedChunk`] for `column_idx` from `rg_block`:
/// byte range (mmap path only), compressed length, codec, value count, and the
/// statistically-all-null flag.
fn prepare_chunk(
    rg_block: &RowGroupBlockReader<'_>,
    column_idx: usize,
) -> ParquetResult<PreparedChunk> {
    let chunk = rg_block.column_chunk(column_idx)?;
    let stat_flags = StatFlags(chunk.stat_flags);
    let is_all_null = stat_flags.has_null_count() && chunk.null_count == chunk.num_values;

    let col_start = chunk.byte_range_start as usize;
    let col_len = chunk.total_compressed as usize;
    let compression: Compression = chunk
        .codec()
        .map_err(|e| fmt_err!(InvalidType, "invalid codec: {}", e))?
        .into();
    let num_values = i64::try_from(chunk.num_values).map_err(|_| {
        fmt_err!(
            InvalidType,
            "num_values {} out of i64 range",
            chunk.num_values
        )
    })?;

    let col_top = if stat_flags.has_null_count() {
        usize::try_from(chunk.null_count).unwrap_or(0)
    } else {
        0
    };

    Ok(PreparedChunk {
        compression,
        num_values,
        col_start,
        col_len,
        is_all_null,
        col_top,
        is_ascii: chunk.flags().is_ascii(),
    })
}

/// Builds a [`PreparedColumn`] from the `_pm` metadata for the given column.
/// This is the shared body of `decode_row_group`/`decode_row_group_filtered`
/// (and their buffer-based variants): the row-group-invariant column metadata
/// joined with the per-row-group chunk metadata.
fn prepare_column<'a>(
    parquet_meta_reader: &'a ParquetMetaReader,
    rg_block: &RowGroupBlockReader<'_>,
    column_idx: usize,
    to_column_type: ColumnType,
    col_count: u32,
) -> ParquetResult<PreparedColumn<'a>> {
    let meta = prepare_column_meta(parquet_meta_reader, column_idx, to_column_type, col_count)?;
    let chunk = prepare_chunk(rg_block, column_idx)?;
    Ok(PreparedColumn {
        col_info: chunk.col_info(meta.col_info),
        compression: chunk.compression,
        descriptor: meta.descriptor,
        num_values: chunk.num_values,
        col_start: chunk.col_start,
        col_len: chunk.col_len,
        column_name: meta.column_name,
        is_all_null: chunk.is_all_null,
        original_column_type: meta.original_column_type,
        col_top: chunk.col_top,
    })
}

/// Decode a row group using metadata from a `_pm` sidecar file.
///
/// Column types, byte ranges, codecs, and descriptors are read from the
/// `_pm` binary format via [`ParquetMetaReader`]. The `col_pairs` array
/// uses the same `[parquet_column_index, column_type]` pair format as
/// `PartitionDecoder` for compatibility with `PageFrameMemoryPool`.
/// The `column_type` from Java is used for Symbol->Varchar and
/// Varchar->VarcharSlice overrides; the base type comes from `_pm`.
///
/// `source` selects where the column-chunk bytes come from: the mmap'd
/// parquet file, or per-column buffers fetched from object storage.
#[allow(clippy::too_many_arguments)]
pub fn decode_row_group(
    ctx: &mut DecodeContext,
    row_group_bufs: &mut RowGroupBuffers,
    source: ColumnChunkSource<'_>,
    parquet_meta_reader: &ParquetMetaReader,
    col_pairs: &[(ParquetColumnIndex, ColumnType)],
    row_group_index: usize,
    row_group_lo: usize,
    row_group_hi: usize,
) -> ParquetResult<usize> {
    // Release the varchar-slice reuse pool and scratch vecs on every exit
    // path, including the error returns below: buffers stranded in the
    // context after a failed decode are invisible to the Java cache budget.
    let mut ctx_guard = VarcharSliceBufGuard::new(ctx);
    let ctx = ctx_guard.ctx();
    // SAFETY: the owner of the progress sets the pointer for the duration of this call and keeps
    // the progress alive meanwhile; the progress is an allocation of its own, which nothing else
    // the call reaches aliases.
    let mut progress = unsafe { ctx.progress.as_mut() };
    let rg_block = row_group_block(parquet_meta_reader, row_group_index)?;
    let rg_row_count = rg_block.num_rows() as usize;
    if row_group_lo > row_group_hi || row_group_hi > rg_row_count {
        return Err(fmt_err!(
            InvalidLayout,
            "row group range [{},{}) exceeds row group {} size {}",
            row_group_lo,
            row_group_hi,
            row_group_index,
            rg_row_count
        ));
    }
    let expected_rows = row_group_hi - row_group_lo;
    source.validate(col_pairs.len())?;
    let col_count = parquet_meta_reader.column_count();

    row_group_bufs.ensure_n_columns(col_pairs.len())?;
    row_group_bufs.reset_trailing_slots(col_pairs.len());
    row_group_bufs.mmap_referenced = false;

    #[cfg(target_os = "linux")]
    if let ColumnChunkSource::File(file_data) = source {
        let is_descending = progress.as_deref().is_some_and(|p| p.is_descending());
        let is_rg_start = if is_descending {
            row_group_hi >= rg_row_count
        } else {
            row_group_lo == 0
        };
        let is_scan_decode = progress.is_some()
            || (row_group_hi > row_group_lo + 1
                && row_group_hi.saturating_sub(row_group_lo).saturating_mul(2) >= rg_row_count);
        if is_rg_start && is_scan_decode && !col_pairs.is_empty() {
            maybe_prefetch_row_groups(
                ctx,
                file_data,
                row_group_index,
                parquet_meta_reader.row_group_count() as usize,
                ctx.prefetch_lookahead_rgs,
                is_descending,
                col_pairs,
                |rg, col| {
                    let block = parquet_meta_reader.row_group(rg).ok()?;
                    let meta = block.column_chunk(col).ok()?;
                    Some((meta.byte_range_start, meta.total_compressed))
                },
            );
        }
    }

    let mut decoded = 0usize;
    for (dest_col_idx, &(column_idx, to_column_type)) in col_pairs.iter().enumerate() {
        let prepared = prepare_column(
            parquet_meta_reader,
            &rg_block,
            column_idx as usize,
            to_column_type,
            col_count,
        )?;

        let (column_chunk_bufs, mut pages) =
            row_group_bufs.decode_slot(dest_col_idx, progress.as_deref_mut())?;
        if prepared.is_all_null {
            column_chunk_bufs.reset();
            decoded = row_group_hi.saturating_sub(row_group_lo);
            continue;
        }

        let offset_index = resolve_offset_index(
            ctx,
            source,
            row_group_index,
            column_idx as usize,
            prepared.col_start,
            prepared.col_len,
            rg_row_count,
        );
        let chunk = source.column_chunk(dest_col_idx, column_idx as usize, &prepared)?;
        let has_def_levels = prepared.descriptor.max_def_level > 0;
        let records_top_rows = decode_records_top_rows(
            prepared.original_column_type,
            prepared.col_info.column_type,
            &prepared.descriptor,
        );
        let takes_counted_top = !records_top_rows
            && takes_counted_column_top(
                prepared.original_column_type,
                prepared.col_info.column_type,
                has_def_levels,
            );
        let is_buffers = matches!(source, ColumnChunkSource::Buffers(_));
        let will_copy_varchar_slices = ctx.copies_varchar_slices
            && prepared.col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;
        let allow_borrowed = ctx.allow_borrowed_data
            && !is_buffers
            && prepared.original_column_type == to_column_type
            && !records_top_rows
            && prepared.col_top == 0;
        let want_aux_only = ctx.wants_aux_only(dest_col_idx)
            && !is_buffers
            && prepared.original_column_type == to_column_type
            && prepared.col_info.column_type.tag() == ColumnTypeTag::VarcharSlice
            && !records_top_rows;
        let want_dict_codes = !want_aux_only
            && ctx.wants_dict_codes(dest_col_idx)
            && !ctx.copies_varchar_slices
            && !is_buffers
            && prepared.original_column_type == to_column_type
            && prepared.col_info.column_type.tag() == ColumnTypeTag::VarcharSlice
            && !records_top_rows
            && !(takes_counted_top && prepared.col_top > 0);
        // Borrow uncompressed VarcharSlice bytes only when the caller explicitly permits
        // borrowing (`ctx.allow_borrowed_data`), when `copy_varchar_slices` will copy them
        // before return, or when backed by `FileExtents` (where `chunk.bytes.refer()` pins
        // `ChunkStorage`). Transient `Buffers` (ofLocalFile/remote chunks) must never be borrowed.
        let allow_borrowed_varchar = (!is_buffers
            && (ctx.allow_borrowed_data || will_copy_varchar_slices))
            || matches!(source, ColumnChunkSource::Extents(_));
        let page_index_ptr = ctx.page_index;
        let chunk_decoded = decode_column_chunk_with_options(
            ctx,
            column_chunk_bufs,
            chunk,
            prepared.col_info,
            DecodeColumnOptions {
                row_lo: row_group_lo,
                row_hi: row_group_hi,
                column_name: prepared.column_name,
                row_group_index,
                reset_bufs: true,
                records_top_rows,
                window: progress
                    .as_deref_mut()
                    .zip(pages.as_deref_mut())
                    .map(|(p, pages)| {
                        let (chunk_progress, pool) = p.chunk_and_pool(column_idx);
                        WindowDecode { progress: chunk_progress, pages, pool }
                    }),
                offset_index: offset_index.as_deref(),
                // SAFETY: owner of `ctx` keeps `ctx.page_index` alive for the duration of the call.
                page_index: unsafe { page_index_ptr.as_ref() },
                col_index: column_idx as usize,
                allow_borrowed_data: allow_borrowed,
                allow_borrowed_varchar,
                want_dict_codes,
                want_aux_only,
                defer_varchar_slice_fixup: false,
                is_returning_chunk_rows: false,
            },
        );
        if chunk_decoded.is_err() {
            // a failed decode may have read past what the progress records: the next one starts over
            if let Some(progress) = progress.as_deref_mut() {
                progress.chunk(column_idx).discard();
                progress.release_spare_pages();
            }
        }
        let column_chunk_decoded = chunk_decoded?;
        if column_chunk_decoded != expected_rows {
            return Err(fmt_err!(
                InvalidLayout,
                "column chunk for column index {} in row group {} decoded {} rows, expected {}",
                column_idx,
                row_group_index,
                column_chunk_decoded,
                expected_rows,
            ));
        }
        decoded = column_chunk_decoded;

        if will_copy_varchar_slices
            && column_chunk_bufs.dict_id == 0
            && column_chunk_bufs.is_aux_only == 0
        {
            copy_varchar_slices(column_chunk_bufs)?;
            if let Some(pages) = pages {
                if let Some(p) = progress.as_deref_mut() {
                    p.recycle_window_pages(pages, column_chunk_bufs.data_vec.allocator());
                } else {
                    pages.release();
                }
            }
        }

        if takes_counted_top {
            let leading_nulls = window_leading_nulls(prepared.col_top, row_group_lo, row_group_hi);
            column_chunk_bufs.add_top_rows(0, leading_nulls)?;
        }
        post_convert(
            prepared.original_column_type,
            to_column_type,
            column_chunk_bufs,
        )?;
        row_group_bufs.mmap_referenced |= column_chunk_bufs.refers_to_file();
    }

    Ok(decoded)
}

/// The bytes of the decompressed pages that [`decode_row_group`] of rows
/// `[row_group_lo, row_group_hi)` of the columns `col_pairs` would hold through the progress of
/// `ctx`, which a reader reserves before the decode, see [`ChunkState::window_bytes`]; `allocator`
/// charges the directory the measure reads into the progress.
#[allow(clippy::too_many_arguments)]
pub fn window_page_bytes(
    ctx: &mut DecodeContext,
    allocator: &QdbAllocator,
    source: ColumnChunkSource<'_>,
    parquet_meta_reader: &ParquetMetaReader,
    col_pairs: &[(ParquetColumnIndex, ColumnType)],
    row_group_index: usize,
    row_group_lo: usize,
    row_group_hi: usize,
) -> ParquetResult<usize> {
    let mut bytes = 0usize;
    let page_index_ptr = ctx.page_index;
    begin_chunks(
        ctx,
        allocator,
        source,
        parquet_meta_reader,
        col_pairs,
        row_group_index,
        |col_idx, chunk, col_type, _want_aux_only, state, buffer, zstd_dctx, decompressed_pages| {
            let was_oi = state.has_offset_index;
            let wb = state.window_bytes(
                chunk,
                col_type,
                row_group_lo,
                row_group_hi,
                buffer,
                zstd_dctx,
                decompressed_pages,
            )?;
            if was_oi && !state.has_offset_index {
                // SAFETY: owner of `ctx` keeps `ctx.page_index` alive for this call.
                if let Some(pi) = unsafe { page_index_ptr.as_ref() } {
                    pi.mark_offset_index_absent(row_group_index, col_idx);
                }
            }
            bytes = bytes.saturating_add(wb);
            Ok(())
        },
    )?;
    Ok(bytes)
}

/// Tells the owner of `extents` what it has to read before a decode of the rows `wanted` of the
/// columns `col_pairs` through the progress of `ctx`, see [`ChunkState::list_missing`]. The owner
/// reads it and asks again, until nothing is missing.
#[allow(clippy::too_many_arguments)]
pub(crate) fn list_missing(
    ctx: &mut DecodeContext,
    allocator: &QdbAllocator,
    extents: &FileExtents,
    parquet_meta_reader: &ParquetMetaReader,
    col_pairs: &[(ParquetColumnIndex, ColumnType)],
    row_group_index: usize,
    wanted: &WantedRows,
) -> ParquetResult<()> {
    let mut missing = std::mem::take(&mut ctx.missing);
    missing.clear();
    let gap_bytes = extents.gap_bytes();
    let page_index_ptr = ctx.page_index;
    let result = begin_chunks(
        ctx,
        allocator,
        ColumnChunkSource::Extents(extents),
        parquet_meta_reader,
        col_pairs,
        row_group_index,
        |col_idx, chunk, col_type, want_aux_only, state, buffer, zstd_dctx, decompressed_pages| {
            if state.has_offset_index {
                let intact = state.validate_ready_wanted_headers(
                    chunk,
                    col_type,
                    wanted,
                    buffer,
                    zstd_dctx,
                    decompressed_pages,
                )?;
                if !intact {
                    // SAFETY: owner of `ctx` keeps `ctx.page_index` alive for this call.
                    if let Some(pi) = unsafe { page_index_ptr.as_ref() } {
                        pi.mark_offset_index_absent(row_group_index, col_idx);
                    }
                }
            }
            state.list_missing_with_mode(chunk, wanted, gap_bytes, want_aux_only, &mut missing);
            Ok(())
        },
    );
    extents.set_missing(&mut missing);
    ctx.missing = missing;
    result
}

/// Resolves a validated `OffsetIndex` for `(row_group, col)` from `ctx.page_index` when attached.
pub(crate) fn resolve_offset_index(
    ctx: &DecodeContext,
    source: ColumnChunkSource<'_>,
    row_group: usize,
    col: usize,
    chunk_start: usize,
    chunk_len: usize,
    rg_row_count: usize,
) -> Option<Arc<ValidatedOffsetIndex>> {
    // SAFETY: the owner of `ctx` keeps `ctx.page_index` alive for the duration of the call.
    let page_index = unsafe { ctx.page_index.as_ref() }?;
    match source {
        ColumnChunkSource::File(file_data) => page_index.get_or_load_offset_index_from_file(
            row_group,
            col,
            file_data,
            chunk_start as u64,
            chunk_len as u64,
            rg_row_count,
        ),
        ColumnChunkSource::Extents(_) => page_index.get_cached_offset_index(row_group, col),
        ColumnChunkSource::Buffers(_) => None,
    }
}

/// Begins a decode of each chunk of the columns `col_pairs` that has values through the progress of
/// `ctx`, and hands it to `each` with where its decode stands.
fn begin_chunks(
    ctx: &mut DecodeContext,
    allocator: &QdbAllocator,
    source: ColumnChunkSource<'_>,
    parquet_meta_reader: &ParquetMetaReader,
    col_pairs: &[(ParquetColumnIndex, ColumnType)],
    row_group_index: usize,
    mut each: impl FnMut(
        usize,
        &ColumnChunk,
        ColumnType,
        bool,
        &mut ChunkState,
        &mut Vec<u8>,
        &mut Option<zstd::zstd_safe::DCtx<'static>>,
        &mut u64,
    ) -> ParquetResult<()>,
) -> ParquetResult<()> {
    // SAFETY: as in `decode_row_group`, the owner of the progress keeps it alive for this call.
    let progress = unsafe { ctx.progress.as_mut() }
        .ok_or_else(|| fmt_err!(InvalidType, "column chunks without a decode progress"))?;
    source.validate(col_pairs.len())?;
    let rg_block = row_group_block(parquet_meta_reader, row_group_index)?;
    let rg_row_count = rg_block.num_rows() as usize;
    let col_count = parquet_meta_reader.column_count();
    for (dest_col_idx, &(column_idx, to_column_type)) in col_pairs.iter().enumerate() {
        let prepared = prepare_column(
            parquet_meta_reader,
            &rg_block,
            column_idx as usize,
            to_column_type,
            col_count,
        )?;
        if prepared.is_all_null {
            continue;
        }
        let offset_index = resolve_offset_index(
            ctx,
            source,
            row_group_index,
            column_idx as usize,
            prepared.col_start,
            prepared.col_len,
            rg_row_count,
        );
        let chunk = source.column_chunk(dest_col_idx, column_idx as usize, &prepared)?;
        let want_aux_only = ctx.wants_aux_only(dest_col_idx)
            && prepared.col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;
        let parts = progress.chunk(column_idx).begin_with_offset_index(
            &chunk,
            row_group_index,
            prepared.col_info.column_type,
            allocator,
            &mut ctx.decompress_buffer,
            &mut ctx.zstd_dctx,
            offset_index.as_deref(),
        )?;
        each(
            column_idx as usize,
            &chunk,
            prepared.col_info.column_type,
            want_aux_only,
            parts.state,
            &mut ctx.decompress_buffer,
            &mut ctx.zstd_dctx,
            parts.decompressed_pages,
        )?;
    }
    Ok(())
}

fn row_group_block<'a>(
    parquet_meta_reader: &'a ParquetMetaReader,
    row_group_index: usize,
) -> ParquetResult<RowGroupBlockReader<'a>> {
    let rg_count = parquet_meta_reader.row_group_count();
    if row_group_index >= rg_count as usize {
        return Err(fmt_err!(
            InvalidType,
            "row group index {} out of range [0,{})",
            row_group_index,
            rg_count
        ));
    }
    Ok(parquet_meta_reader.row_group(row_group_index)?)
}

/// The chunk of column `column_idx` in row group `row_group_index` of the file of `source`,
/// whose dictionary may filter the rows that [`decode_row_group`] decodes as `to_column_type`.
#[cfg(feature = "batch-engine")]
pub fn filter_chunk<'a>(
    source: ColumnChunkSource<'a>,
    parquet_meta_reader: &ParquetMetaReader,
    column_idx: ParquetColumnIndex,
    to_column_type: ColumnType,
    row_group_index: usize,
) -> ParquetResult<FilterChunk<'a>> {
    let rg_block = row_group_block(parquet_meta_reader, row_group_index)?;
    let prepared = prepare_column(
        parquet_meta_reader,
        &rg_block,
        column_idx as usize,
        to_column_type,
        parquet_meta_reader.column_count(),
    )?;
    if prepared.is_all_null {
        return Ok(FilterChunk::Null);
    }
    let physical_type = &prepared.descriptor.primitive_type.physical_type;
    let chunk_meta = rg_block.column_chunk(column_idx as usize)?;
    let has_dictionary = chunk_meta.encodings == 0 || chunk_meta.encodings().has_rle_dictionary();
    let has_no_nulls = if prepared.col_top == 0
        && crate::parquet_read::ParquetDecoder::is_null_preserving_decode(
            prepared.original_column_type,
            to_column_type,
            physical_type,
        ) {
        let stat_flags = StatFlags(chunk_meta.stat_flags);
        let null_count = if prepared.descriptor.max_def_level == 0 {
            Some(0)
        } else if stat_flags.has_null_count() {
            i64::try_from(chunk_meta.null_count).ok()
        } else {
            None
        };
        let (min_bytes, max_bytes) = crate::parquet_metadata::skip::decode_pm_chunk_min_max(
            rg_block.out_of_line_region(),
            chunk_meta,
            physical_type,
        );
        let written_by_qdb = parquet_meta_reader
            .footer()
            .feature_flags()
            .is_written_by_questdb();
        crate::parquet_read::ParquetDecoder::has_no_sql_nulls(
            to_column_type.code(),
            physical_type,
            null_count,
            min_bytes,
            max_bytes,
            written_by_qdb,
        )
    } else {
        false
    };
    Ok(FilterChunk::new(
        source.column_chunk(0, column_idx as usize, &prepared)?,
        column_idx,
        prepared.col_info,
        prepared.original_column_type,
        to_column_type,
        prepared.col_top > 0,
    )
    .with_no_nulls(has_no_nulls)
    .with_has_dictionary(has_dictionary))
}

/// Like [`filter_chunk`], but enables UTF-8 `SYMBOL` dictionary filtering for single-key dynamic
/// runtime filters via [`FilterChunk::new_for_rf`].
#[cfg(feature = "batch-engine")]
pub fn filter_chunk_for_rf<'a>(
    source: ColumnChunkSource<'a>,
    parquet_meta_reader: &ParquetMetaReader,
    column_idx: ParquetColumnIndex,
    to_column_type: ColumnType,
    row_group_index: usize,
) -> ParquetResult<FilterChunk<'a>> {
    let rg_block = row_group_block(parquet_meta_reader, row_group_index)?;
    let prepared = prepare_column(
        parquet_meta_reader,
        &rg_block,
        column_idx as usize,
        to_column_type,
        parquet_meta_reader.column_count(),
    )?;
    if prepared.is_all_null {
        return Ok(FilterChunk::Null);
    }
    let physical_type = &prepared.descriptor.primitive_type.physical_type;
    let chunk_meta = rg_block.column_chunk(column_idx as usize)?;
    let has_dictionary = chunk_meta.encodings == 0 || chunk_meta.encodings().has_rle_dictionary();
    let has_no_nulls = if prepared.col_top == 0
        && crate::parquet_read::ParquetDecoder::is_null_preserving_decode(
            prepared.original_column_type,
            to_column_type,
            physical_type,
        ) {
        let stat_flags = StatFlags(chunk_meta.stat_flags);
        let null_count = if prepared.descriptor.max_def_level == 0 {
            Some(0)
        } else if stat_flags.has_null_count() {
            i64::try_from(chunk_meta.null_count).ok()
        } else {
            None
        };
        let (min_bytes, max_bytes) = crate::parquet_metadata::skip::decode_pm_chunk_min_max(
            rg_block.out_of_line_region(),
            chunk_meta,
            physical_type,
        );
        let written_by_qdb = parquet_meta_reader
            .footer()
            .feature_flags()
            .is_written_by_questdb();
        crate::parquet_read::ParquetDecoder::has_no_sql_nulls(
            to_column_type.code(),
            physical_type,
            null_count,
            min_bytes,
            max_bytes,
            written_by_qdb,
        )
    } else {
        false
    };
    Ok(FilterChunk::new_for_rf(
        source.column_chunk(0, column_idx as usize, &prepared)?,
        column_idx,
        prepared.col_info,
        prepared.original_column_type,
        to_column_type,
        prepared.col_top > 0,
    )
    .with_no_nulls(has_no_nulls)
    .with_has_dictionary(has_dictionary))
}

/// Decode a contiguous run of whole row groups [row_group_lo_idx, row_group_hi_idx]
/// (both inclusive) into one set of column buffers, as if they were a single row group.
///
/// The chunk `source` must be [`ColumnChunkSource::File`]. The `Buffers` layout carries
/// one `[addr, size]` pair per column with no row-group dimension (see `chunk_slice`), so
/// it cannot express more than one row group's chunks; it is rejected up front rather than
/// silently re-decoding the first group's buffer for every group in the range.
///
/// Used by the O3 parquet merge when a timestamp value straddles row-group boundaries:
/// the tied groups must be decoded and deduplicated together so a dedup key at the shared
/// timestamp is compared against every existing copy, regardless of which row group holds
/// it. Each column resets its buffer on the first group of the run and appends the rest;
/// the var-size sinks write absolute data_vec offsets, so appended chunks stay consistent
/// without offset fixup. The all-null-chunk fast path is intentionally NOT taken here so
/// that every group contributes its full row count to the concatenation. The column-top rows
/// of a no-in-band-sentinel source sit at their rows of the concatenation, each group's from
/// its own offset: an earlier group that an O3 merge rewrote holds values where a later group
/// still holds its top, so the tops of a run are not one leading block in general.
/// post_convert stamps the target NULL sentinel over them, and the result equals the
/// per-group decode_row_group results laid end to end.
pub fn decode_row_group_range(
    ctx: &mut DecodeContext,
    row_group_bufs: &mut RowGroupBuffers,
    source: ColumnChunkSource<'_>,
    parquet_meta_reader: &ParquetMetaReader,
    col_pairs: &[(ParquetColumnIndex, ColumnType)],
    row_group_lo_idx: usize,
    row_group_hi_idx: usize,
) -> ParquetResult<usize> {
    let mut guard = VarcharSliceBufGuard::new(ctx);
    let ctx = guard.ctx();

    // Buffers has one [addr,size] pair per column and no row-group dimension,
    // so a multi-row-group range would silently re-decode one group's buffer.
    // Range decode is the local-mmap (File) path only.
    if matches!(source, ColumnChunkSource::Buffers(_)) {
        return Err(fmt_err!(
            InvalidType,
            "decode_row_group_range requires a File source; Buffers has no row-group dimension"
        ));
    }

    source.validate(col_pairs.len())?;

    let rg_count = parquet_meta_reader.row_group_count() as usize;
    if row_group_hi_idx >= rg_count {
        return Err(fmt_err!(
            InvalidType,
            "row group index {} out of range [0,{})",
            row_group_hi_idx,
            rg_count
        ));
    }
    if row_group_lo_idx > row_group_hi_idx {
        return Err(fmt_err!(
            InvalidType,
            "row group range [{},{}] is empty",
            row_group_lo_idx,
            row_group_hi_idx
        ));
    }

    let col_count = parquet_meta_reader.column_count();
    row_group_bufs.ensure_n_columns(col_pairs.len())?;
    row_group_bufs.reset_trailing_slots(col_pairs.len());
    row_group_bufs.mmap_referenced = false;

    let mut total = 0usize;
    for (dest_col_idx, &(column_idx, to_column_type)) in col_pairs.iter().enumerate() {
        // Column type, name and descriptor are invariant across the row groups in
        // the range, so build them once per column rather than once per row group.
        let meta = prepare_column_meta(
            parquet_meta_reader,
            column_idx as usize,
            to_column_type,
            col_count,
        )?;
        let (column_chunk_bufs, _) = row_group_bufs.decode_slot(dest_col_idx, None)?;
        let mut col_decoded = 0usize;
        // The column-top rows of a no-in-band-sentinel source (Boolean/Byte/Short/Char) sit
        // at their own rows of each group, which the concatenation shifts by the rows of the
        // groups before it. The decode of a chunk with definition levels records them as it
        // reads them; a chunk without (a 9.4.x Required column) leads with them.
        let records_top_rows = decode_records_top_rows(
            meta.original_column_type,
            meta.col_info.column_type,
            &meta.descriptor,
        );
        let takes_counted_top = !records_top_rows
            && takes_counted_column_top(
                meta.original_column_type,
                meta.col_info.column_type,
                meta.descriptor.max_def_level > 0,
            );
        for rg in row_group_lo_idx..=row_group_hi_idx {
            let rg_block = parquet_meta_reader.row_group(rg)?;
            let chunk = prepare_chunk(&rg_block, column_idx as usize)?;

            let chunk_decoded = decode_column_chunk_with_options(
                ctx,
                column_chunk_bufs,
                ColumnChunk {
                    bytes: source.chunk_data(
                        dest_col_idx,
                        column_idx as usize,
                        chunk.col_start,
                        chunk.col_len,
                    )?,
                    compression: chunk.compression,
                    descriptor: meta.descriptor.clone(),
                    num_values: chunk.num_values,
                },
                chunk.col_info(meta.col_info),
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: chunk.num_values as usize,
                    column_name: meta.column_name,
                    row_group_index: rg,
                    reset_bufs: rg == row_group_lo_idx,
                    records_top_rows,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: column_idx as usize,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: rg != row_group_hi_idx,
                    is_returning_chunk_rows: false,
                },
            )?;
            if takes_counted_top {
                let leading_nulls = window_leading_nulls(chunk.col_top, 0, chunk_decoded);
                column_chunk_bufs.add_top_rows(col_decoded, col_decoded + leading_nulls)?;
            }
            col_decoded += chunk_decoded;
            // Room for the other row groups at once. Their metadata may claim any count of rows, so
            // it takes no more than if each had as many as the first.
            if rg == row_group_lo_idx && meta.descriptor.max_rep_level == 0 {
                let mut rows = 0usize;
                for later in rg + 1..=row_group_hi_idx {
                    let later = parquet_meta_reader.row_group(later)?;
                    rows = rows.saturating_add((later.num_rows() as usize).min(chunk_decoded));
                }
                pre_reserve_output_buffers(column_chunk_bufs, meta.col_info, rows, false)?;
            }
        }

        // decode_column_chunk_with_params emits the source physical width for every
        // DecodeAs::Source conversion (e.g. INT->LONG stays i32 here, decimal narrowing
        // keeps the source width, DATE<->TIMESTAMP stays unscaled); finish the conversion
        // in place exactly as decode_row_group does, so the O3 merge sees target-typed
        // buffers rather than raw source bytes. The column-top rows collected above stamp
        // the target NULL sentinel for a no-in-band-sentinel source, and reach Java for
        // fixed->var conversions.
        post_convert(meta.original_column_type, to_column_type, column_chunk_bufs)?;

        if dest_col_idx > 0 && total != col_decoded {
            return Err(fmt_err!(
                InvalidLayout,
                "column chunk size {col_decoded} does not match previous size {total}",
            ));
        }
        total = col_decoded;
    }

    Ok(total)
}

/// Decodes one row group of a multi-row-group range from caller-supplied column chunk buffers,
/// appending into `row_group_bufs` (`is_first` resets slots; `is_last` runs `post_convert`).
/// `prior_decoded_rows` is the count of rows decoded in earlier row groups of the range so
/// counted column-top runs are placed at the right offsets.
#[allow(clippy::too_many_arguments)]
pub fn decode_row_group_range_step_from_buffers(
    ctx: &mut DecodeContext,
    row_group_bufs: &mut RowGroupBuffers,
    chunks: &[u64],
    parquet_meta_reader: &ParquetMetaReader,
    col_pairs: &[(ParquetColumnIndex, ColumnType)],
    row_group_idx: usize,
    prior_decoded_rows: usize,
    is_first: bool,
    is_last: bool,
) -> ParquetResult<usize> {
    let mut guard = VarcharSliceBufGuard::new(ctx);
    let ctx = guard.ctx();
    let source = ColumnChunkSource::Buffers(chunks);
    source.validate(col_pairs.len())?;

    let rg_count = parquet_meta_reader.row_group_count() as usize;
    if row_group_idx >= rg_count {
        return Err(fmt_err!(
            InvalidType,
            "row group index {} out of range [0,{})",
            row_group_idx,
            rg_count
        ));
    }

    let col_count = parquet_meta_reader.column_count();
    if is_first {
        row_group_bufs.ensure_n_columns(col_pairs.len())?;
        row_group_bufs.reset_trailing_slots(col_pairs.len());
        row_group_bufs.mmap_referenced = false;
    }

    let rg_block = parquet_meta_reader.row_group(row_group_idx)?;
    let mut step_decoded = 0usize;
    for (dest_col_idx, &(column_idx, to_column_type)) in col_pairs.iter().enumerate() {
        let meta = prepare_column_meta(
            parquet_meta_reader,
            column_idx as usize,
            to_column_type,
            col_count,
        )?;
        let (column_chunk_bufs, _) = row_group_bufs.decode_slot(dest_col_idx, None)?;
        let records_top_rows = decode_records_top_rows(
            meta.original_column_type,
            meta.col_info.column_type,
            &meta.descriptor,
        );
        let takes_counted_top = !records_top_rows
            && takes_counted_column_top(
                meta.original_column_type,
                meta.col_info.column_type,
                meta.descriptor.max_def_level > 0,
            );
        let chunk = prepare_chunk(&rg_block, column_idx as usize)?;
        let chunk_decoded = decode_column_chunk_with_options(
            ctx,
            column_chunk_bufs,
            ColumnChunk {
                bytes: source.chunk_data(
                    dest_col_idx,
                    column_idx as usize,
                    chunk.col_start,
                    chunk.col_len,
                )?,
                compression: chunk.compression,
                descriptor: meta.descriptor,
                num_values: chunk.num_values,
            },
            chunk.col_info(meta.col_info),
            DecodeColumnOptions {
                row_lo: 0,
                row_hi: chunk.num_values as usize,
                column_name: meta.column_name,
                row_group_index: row_group_idx,
                reset_bufs: is_first,
                records_top_rows,
                window: None,
                offset_index: None,
                page_index: None,
                col_index: column_idx as usize,
                allow_borrowed_data: false,
                allow_borrowed_varchar: false,
                want_dict_codes: false,
                want_aux_only: false,
                defer_varchar_slice_fixup: !is_last,
                is_returning_chunk_rows: false,
            },
        )?;
        if takes_counted_top {
            let leading_nulls = window_leading_nulls(chunk.col_top, 0, chunk_decoded);
            column_chunk_bufs
                .add_top_rows(prior_decoded_rows, prior_decoded_rows + leading_nulls)?;
        }
        if is_last {
            post_convert(meta.original_column_type, to_column_type, column_chunk_bufs)?;
        }
        if dest_col_idx > 0 && step_decoded != chunk_decoded {
            return Err(fmt_err!(
                InvalidLayout,
                "column chunk size {chunk_decoded} does not match previous size {step_decoded}",
            ));
        }
        step_decoded = chunk_decoded;
    }

    Ok(step_decoded)
}

/// Decode a row group with row-level filtering using `_pm` metadata.
///
/// When `FILL_NULLS` is true, unfiltered rows are filled with nulls.
/// When false, unfiltered rows are skipped. `source` selects the
/// column-chunk byte source, same as [`decode_row_group`].
#[allow(clippy::too_many_arguments)]
pub fn decode_row_group_filtered<const FILL_NULLS: bool>(
    ctx: &mut DecodeContext,
    row_group_bufs: &mut RowGroupBuffers,
    source: ColumnChunkSource<'_>,
    parquet_meta_reader: &ParquetMetaReader,
    column_offset: usize,
    col_pairs: &[(ParquetColumnIndex, ColumnType)],
    row_group_index: usize,
    row_group_lo: usize,
    row_group_hi: usize,
    filtered_rows: &[i64],
) -> ParquetResult<usize> {
    source.validate(col_pairs.len())?;

    // Release the varchar-slice reuse pool and scratch vecs on every exit
    // path, including the error returns below: buffers stranded in the
    // context after a failed decode are invisible to the Java cache budget.
    let mut ctx_guard = VarcharSliceBufGuard::new(ctx);
    let ctx = ctx_guard.ctx();
    // SAFETY: as for decode_row_group; a decode that fills the rows the filter skips takes none.
    let mut progress = if FILL_NULLS {
        None
    } else {
        unsafe { ctx.progress.as_mut() }
    };
    let rg_block = parquet_meta_reader.row_group(row_group_index)?;
    let rg_row_count = rg_block.num_rows() as usize;
    if row_group_lo > row_group_hi || row_group_hi > rg_row_count {
        return Err(fmt_err!(
            InvalidLayout,
            "row group range [{},{}) exceeds row group {} size {}",
            row_group_lo,
            row_group_hi,
            row_group_index,
            rg_row_count
        ));
    }
    let expected_rows = if FILL_NULLS {
        row_group_hi - row_group_lo
    } else {
        filtered_rows.len()
    };
    let col_count = parquet_meta_reader.column_count();

    row_group_bufs.ensure_n_columns(column_offset + col_pairs.len())?;
    if column_offset == 0 {
        row_group_bufs.reset_trailing_slots(col_pairs.len());
        row_group_bufs.mmap_referenced = false;
    }

    #[cfg(target_os = "linux")]
    if (FILL_NULLS || !filtered_rows.is_empty())
        && row_group_lo < row_group_hi
        && !col_pairs.is_empty()
    {
        if let ColumnChunkSource::File(file_data) = source {
            let page_index_ptr = ctx.page_index;
            maybe_prefetch_filtered_row_group(
                ctx,
                file_data,
                col_pairs,
                row_group_lo,
                row_group_hi,
                FILL_NULLS,
                filtered_rows,
                |col_idx| {
                    let meta = rg_block.column_chunk(col_idx).ok()?;
                    Some((meta.byte_range_start, meta.total_compressed))
                },
                |col_idx, chunk_start, chunk_len| {
                    // SAFETY: `ctx.page_index` is null or points to a live `FilePageIndex` for this call.
                    let pi = unsafe { page_index_ptr.as_ref() }?;
                    pi.get_or_load_offset_index_from_file(
                        row_group_index,
                        col_idx,
                        file_data,
                        chunk_start,
                        chunk_len,
                        rg_row_count,
                    )
                },
            );
        }
    }

    let mut decoded = 0usize;
    for (dest_col_idx, &(column_idx, to_column_type)) in col_pairs.iter().enumerate() {
        let prepared = prepare_column(
            parquet_meta_reader,
            &rg_block,
            column_idx as usize,
            to_column_type,
            col_count,
        )?;

        let (column_chunk_bufs, mut pages) =
            row_group_bufs.decode_slot(column_offset + dest_col_idx, progress.as_deref_mut())?;
        if prepared.is_all_null {
            column_chunk_bufs.reset();
            decoded = if FILL_NULLS {
                row_group_hi.saturating_sub(row_group_lo)
            } else {
                filtered_rows.len()
            };
            continue;
        }

        let offset_index = resolve_offset_index(
            ctx,
            source,
            row_group_index,
            column_idx as usize,
            prepared.col_start,
            prepared.col_len,
            rg_row_count,
        );
        let chunk = source.column_chunk(dest_col_idx, column_idx as usize, &prepared)?;
        let has_def_levels = prepared.descriptor.max_def_level > 0;
        let records_top_rows = decode_records_top_rows(
            prepared.original_column_type,
            prepared.col_info.column_type,
            &prepared.descriptor,
        );
        let takes_counted_top = !records_top_rows
            && takes_counted_column_top(
                prepared.original_column_type,
                prepared.col_info.column_type,
                has_def_levels,
            );
        let is_buffers = matches!(source, ColumnChunkSource::Buffers(_));
        let will_copy_varchar_slices = !FILL_NULLS
            && ctx.copies_varchar_slices
            && prepared.col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;
        let want_aux_only = ctx.wants_aux_only(dest_col_idx)
            && !is_buffers
            && prepared.original_column_type == to_column_type
            && prepared.col_info.column_type.tag() == ColumnTypeTag::VarcharSlice
            && !records_top_rows;
        let want_dict_codes = !want_aux_only
            && ctx.wants_dict_codes(dest_col_idx)
            && !is_buffers
            && prepared.original_column_type == to_column_type
            && prepared.col_info.column_type.tag() == ColumnTypeTag::VarcharSlice
            && !records_top_rows
            && !(takes_counted_top && prepared.col_top > 0);
        let allow_borrowed_varchar = (!is_buffers
            && (ctx.allow_borrowed_data || will_copy_varchar_slices))
            || matches!(source, ColumnChunkSource::Extents(_));
        let page_index_ptr = ctx.page_index;
        let chunk_decoded = decode_column_chunk_filtered_with_options::<FILL_NULLS>(
            ctx,
            column_chunk_bufs,
            chunk,
            prepared.col_info,
            filtered_rows,
            DecodeColumnOptions {
                row_lo: row_group_lo,
                row_hi: row_group_hi,
                column_name: prepared.column_name,
                row_group_index,
                reset_bufs: true,
                records_top_rows,
                window: progress
                    .as_deref_mut()
                    .zip(pages.as_deref_mut())
                    .map(|(p, pages)| {
                        let (chunk_progress, pool) = p.chunk_and_pool(column_idx);
                        WindowDecode { progress: chunk_progress, pages, pool }
                    }),
                offset_index: offset_index.as_deref(),
                // SAFETY: owner of `ctx` keeps `ctx.page_index` alive for the duration of the call.
                page_index: unsafe { page_index_ptr.as_ref() },
                col_index: column_idx as usize,
                allow_borrowed_data: false,
                allow_borrowed_varchar,
                want_dict_codes,
                want_aux_only,
                defer_varchar_slice_fixup: false,
                is_returning_chunk_rows: false,
            },
        );
        if chunk_decoded.is_err() {
            // a failed decode may have read past what the progress records: the next one starts over
            if let Some(progress) = progress.as_deref_mut() {
                progress.chunk(column_idx).discard();
                progress.release_spare_pages();
            }
        }
        let column_chunk_decoded = chunk_decoded?;
        if column_chunk_decoded != expected_rows {
            return Err(fmt_err!(
                InvalidLayout,
                "column chunk for column index {} in row group {} decoded {} rows, expected {}",
                column_idx,
                row_group_index,
                column_chunk_decoded,
                expected_rows,
            ));
        }
        decoded = column_chunk_decoded;

        if will_copy_varchar_slices
            && column_chunk_bufs.dict_id == 0
            && column_chunk_bufs.is_aux_only == 0
        {
            copy_varchar_slices(column_chunk_bufs)?;
            // no value of the chunk points into the pages its window shares any more
            if let Some(pages) = pages {
                if let Some(p) = progress.as_deref_mut() {
                    p.recycle_window_pages(pages, column_chunk_bufs.data_vec.allocator());
                } else {
                    pages.release();
                }
            }
        }

        if takes_counted_top {
            // Column-top rows fall at the window start. FILL_NULLS keeps every window row, so
            // the leading-null count is the window column top directly; the compacting
            // (FILL_NULLS = false) path emits only matched rows, so count just the matched rows
            // whose window-relative index lands inside the column top. Mirrors the canonical
            // ParquetDecoder::decode_row_group_filtered in row_groups.rs.
            let window_column_top =
                window_leading_nulls(prepared.col_top, row_group_lo, row_group_hi);
            let leading_nulls = if FILL_NULLS {
                window_column_top
            } else {
                filtered_rows.partition_point(|&r| (r as usize) < window_column_top)
            };
            column_chunk_bufs.add_top_rows(0, leading_nulls)?;
        }
        post_convert(
            prepared.original_column_type,
            to_column_type,
            column_chunk_bufs,
        )?;
        row_group_bufs.mmap_referenced |= column_chunk_bufs.refers_to_file();
    }

    Ok(decoded)
}

/// Borrow the column-chunk byte slice at position `dest_col_idx` from the
/// flat `[addr0, size0, addr1, size1, ...]` chunk descriptor array.
fn chunk_slice<'a>(
    chunks: &[u64],
    dest_col_idx: usize,
    parquet_column_idx: usize,
) -> ParquetResult<&'a [u8]> {
    let addr = chunks[2 * dest_col_idx] as *const u8;
    let len = chunks[2 * dest_col_idx + 1] as usize;
    if addr.is_null() || len == 0 {
        return Err(fmt_err!(
            InvalidType,
            "chunk buffer null or empty for parquet column {} (slot {})",
            parquet_column_idx,
            dest_col_idx
        ));
    }
    Ok(unsafe { std::slice::from_raw_parts(addr, len) })
}

/// Find the row group containing the given timestamp using `_pm` metadata.
///
/// Reads min/max timestamp stats directly from `_pm` column chunks.
/// Falls back to `decode_ts(rg_idx, ts_col, row_lo, row_hi)` when inline
/// stats are unavailable (should not happen for QDB-written partitions).
#[allow(clippy::too_many_arguments)]
pub fn find_row_group_by_timestamp(
    parquet_meta_reader: &ParquetMetaReader,
    timestamp: i64,
    row_lo: usize,
    row_hi: usize,
    ts_col: usize,
    decode_ts: impl Fn(usize, usize, usize, usize) -> ParquetResult<i64>,
) -> ParquetResult<u64> {
    let row_group_count = parquet_meta_reader.row_group_count() as usize;
    let col_count = parquet_meta_reader.column_count() as usize;

    if ts_col >= col_count {
        return Err(fmt_err!(
            InvalidType,
            "timestamp column index {} out of range [0,{})",
            ts_col,
            col_count
        ));
    }

    let mut row_count = 0usize;
    for rg_idx in 0..row_group_count {
        let rg_block = parquet_meta_reader.row_group(rg_idx)?;
        let num_rows = rg_block.num_rows() as usize;

        if num_rows == 0 {
            continue;
        }
        // row_hi + 1 may overflow on a crafted call; saturating_add keeps
        // the comparison meaningful (row_count is bounded by file rows).
        if row_hi.saturating_add(1) < row_count {
            break;
        }

        let row_count_end = row_count.checked_add(num_rows).ok_or_else(|| {
            fmt_err!(
                InvalidType,
                "row count overflow: {} + {}",
                row_count,
                num_rows
            )
        })?;
        if row_lo < row_count_end {
            let chunk = rg_block.column_chunk(ts_col)?;
            let stat_flags = StatFlags(chunk.stat_flags);

            let min_value = if stat_flags.has_min_stat() && stat_flags.is_min_inlined() {
                chunk.min_stat as i64
            } else {
                decode_ts(rg_idx, ts_col, 0, 1)?
            };

            if timestamp < min_value {
                let marker = (rg_idx as u64)
                    .checked_mul(2)
                    .and_then(|v| v.checked_add(1))
                    .ok_or_else(|| {
                        fmt_err!(InvalidType, "row group marker overflow at rg {}", rg_idx)
                    })?;
                return Ok(marker);
            }

            let max_value = if stat_flags.has_max_stat() && stat_flags.is_max_inlined() {
                chunk.max_stat as i64
            } else {
                let num_vals = chunk.num_values as usize;
                if num_vals == 0 {
                    continue;
                }
                decode_ts(rg_idx, ts_col, num_vals - 1, num_vals)?
            };

            if timestamp < max_value {
                let marker = (rg_idx as u64)
                    .checked_add(1)
                    .and_then(|v| v.checked_mul(2))
                    .ok_or_else(|| {
                        fmt_err!(InvalidType, "row group marker overflow at rg {}", rg_idx)
                    })?;
                return Ok(marker);
            }
        }
        row_count = row_count_end;
    }

    let end_marker = (row_group_count as u64)
        .checked_mul(2)
        .and_then(|v| v.checked_add(1))
        .ok_or_else(|| {
            fmt_err!(
                InvalidType,
                "row group end marker overflow for count {}",
                row_group_count
            )
        })?;
    Ok(end_marker)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::error::ParquetResult;
    use crate::parquet_metadata::column_chunk::ColumnChunkRaw;
    use crate::parquet_metadata::row_group::RowGroupBlockBuilder;
    use crate::parquet_metadata::types::{encode_stat_sizes, Codec, FieldRepetition};
    use crate::parquet_metadata::writer::ParquetMetaWriter;

    /// Physical type ordinal for Int64 in the `_pm` format.
    const PHYS_INT64: u8 = 2;

    /// Build a `_pm` file with one Timestamp column and the given row groups.
    /// Each row group entry is `(num_rows, min_ts, max_ts)`.
    fn build_ts_parquet_meta(row_groups: &[(u64, i64, i64)]) -> ParquetResult<(Vec<u8>, u64)> {
        let mut writer = ParquetMetaWriter::new();
        writer
            .designated_timestamp(0)
            .add_column(
                "ts",
                0,
                ColumnTypeTag::Timestamp as i32,
                ColumnFlags::new().with_repetition(FieldRepetition::Required),
                0,
                PHYS_INT64,
                0,
                0,
            )
            .parquet_footer(0, 0);

        for &(num_rows, min_ts, max_ts) in row_groups {
            let mut rg = RowGroupBlockBuilder::new(1);
            rg.set_num_rows(num_rows);

            let mut chunk = ColumnChunkRaw::zeroed();
            chunk.codec = Codec::Uncompressed as u8;
            chunk.num_values = num_rows;
            chunk.stat_flags = StatFlags::new()
                .with_min(true, true)
                .with_max(true, true)
                .with_null_count()
                .0;
            chunk.stat_sizes = encode_stat_sizes(8, 8);
            chunk.min_stat = min_ts as u64;
            chunk.max_stat = max_ts as u64;
            rg.set_column_chunk(0, chunk)?;

            writer.add_row_group(rg);
        }

        Ok(writer.finish()?)
    }

    // -----------------------------------------------------------------------
    // find_row_group_by_timestamp
    // -----------------------------------------------------------------------

    #[test]
    fn find_ts_before_all_data() -> ParquetResult<()> {
        let (parquet_meta, fo) = build_ts_parquet_meta(&[(100, 1000, 2000)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        // timestamp < min of first row group -> 2*0+1 = 1
        let result = find_row_group_by_timestamp(&reader, 500, 0, 100, 0, |_, _, _, _| {
            panic!("decode should not be called when inline stats exist");
        })?;
        assert_eq!(result, 1);
        Ok(())
    }

    #[test]
    fn find_ts_within_row_group() -> ParquetResult<()> {
        let (parquet_meta, fo) = build_ts_parquet_meta(&[(100, 1000, 2000)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        // 1000 <= 1500 < 2000 -> inside rg 0 -> 2*(0+1) = 2
        let result = find_row_group_by_timestamp(&reader, 1500, 0, 100, 0, |_, _, _, _| {
            panic!("decode should not be called");
        })?;
        assert_eq!(result, 2);
        Ok(())
    }

    #[test]
    fn find_ts_after_all_data() -> ParquetResult<()> {
        let (parquet_meta, fo) = build_ts_parquet_meta(&[(100, 1000, 2000)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        // timestamp >= max -> end marker: 2*1+1 = 3
        let result = find_row_group_by_timestamp(&reader, 3000, 0, 100, 0, |_, _, _, _| {
            panic!("decode should not be called");
        })?;
        assert_eq!(result, 3);
        Ok(())
    }

    #[test]
    fn find_ts_multiple_row_groups() -> ParquetResult<()> {
        let (parquet_meta, fo) =
            build_ts_parquet_meta(&[(100, 1000, 2000), (100, 2000, 3000), (100, 3000, 4000)])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        // Before first -> 1
        assert_eq!(
            find_row_group_by_timestamp(&reader, 500, 0, 300, 0, |_, _, _, _| unreachable!())?,
            1
        );

        // In second row group: 2000 <= 2500 < 3000 -> 2*(1+1) = 4
        assert_eq!(
            find_row_group_by_timestamp(&reader, 2500, 0, 300, 0, |_, _, _, _| unreachable!())?,
            4
        );

        // In third row group: 3000 <= 3500 < 4000 -> 2*(2+1) = 6
        assert_eq!(
            find_row_group_by_timestamp(&reader, 3500, 0, 300, 0, |_, _, _, _| unreachable!())?,
            6
        );

        // After all -> 2*3+1 = 7
        assert_eq!(
            find_row_group_by_timestamp(&reader, 5000, 0, 300, 0, |_, _, _, _| unreachable!())?,
            7
        );

        Ok(())
    }

    #[test]
    fn find_ts_empty_row_group_skipped() -> ParquetResult<()> {
        let (parquet_meta, fo) = build_ts_parquet_meta(&[
            (0, 0, 0), // empty, skipped
            (100, 1000, 2000),
        ])?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        // Should skip rg 0 (empty) and find timestamp in rg 1.
        let result =
            find_row_group_by_timestamp(&reader, 1500, 0, 100, 0, |_, _, _, _| unreachable!())?;
        assert_eq!(result, 2 * (1 + 1) as u64);
        Ok(())
    }

    #[test]
    fn find_ts_decode_fallback_called() -> ParquetResult<()> {
        // Build _pm without inline stats on the timestamp column.
        let mut writer = ParquetMetaWriter::new();
        writer
            .designated_timestamp(0)
            .add_column(
                "ts",
                0,
                ColumnTypeTag::Timestamp as i32,
                ColumnFlags::new().with_repetition(FieldRepetition::Required),
                0,
                PHYS_INT64,
                0,
                0,
            )
            .parquet_footer(0, 0);

        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(100);
        let mut chunk = ColumnChunkRaw::zeroed();
        chunk.codec = Codec::Uncompressed as u8;
        chunk.num_values = 100;
        // No stat flags set -> fallback to decode.
        rg.set_column_chunk(0, chunk)?;
        writer.add_row_group(rg);

        let (parquet_meta, fo) = writer.finish()?;
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo)?;

        // The closure returns min=1000 (row_lo=0, row_hi=1) and max=2000
        // (row_lo=99, row_hi=100).
        let result = find_row_group_by_timestamp(
            &reader,
            1500,
            0,
            100,
            0,
            |_rg_idx, _ts_col, row_lo, row_hi| {
                if row_lo == 0 && row_hi == 1 {
                    Ok(1000i64) // min
                } else {
                    Ok(2000i64) // max
                }
            },
        )?;
        // 1000 <= 1500 < 2000 -> inside rg 0 -> 2*(0+1) = 2
        assert_eq!(result, 2);
        Ok(())
    }

    #[test]
    fn find_ts_col_out_of_range() {
        let (parquet_meta, fo) = build_ts_parquet_meta(&[(100, 1000, 2000)]).unwrap();
        let reader = ParquetMetaReader::from_file_size(&parquet_meta, fo).unwrap();

        let err =
            find_row_group_by_timestamp(&reader, 1500, 0, 100, 99, |_, _, _, _| unreachable!());
        assert!(err.is_err());
        assert!(err
            .unwrap_err()
            .to_string()
            .contains("timestamp column index 99 out of range"));
    }

    // -----------------------------------------------------------------------
    // decode_row_group
    // -----------------------------------------------------------------------

    #[test]
    fn decode_invalid_sidecar_column_type() -> ParquetResult<()> {
        for code in [-1, 0, 255] {
            let mut writer = ParquetMetaWriter::new();
            writer.add_column("x", 0, code, ColumnFlags::new(), 0, PHYS_INT64, 0, 0);
            let mut rg = RowGroupBlockBuilder::new(1);
            rg.set_num_rows(1);
            let mut chunk = ColumnChunkRaw::zeroed();
            chunk.num_values = 1;
            rg.set_column_chunk(0, chunk)?;
            writer.add_row_group(rg);
            let (pm_bytes, file_size) = writer.finish()?;
            let reader = ParquetMetaReader::from_file_size(&pm_bytes, file_size)?;
            let tas = crate::allocator::TestAllocatorState::new();
            let mut ctx = DecodeContext::new(std::ptr::null(), 0);
            let mut bufs = RowGroupBuffers::new(tas.allocator());
            let col_pairs = [(0, ColumnType::new(ColumnTypeTag::Long, 0))];
            // Type validation must precede accessing page bytes on both mmap and
            // buffered (remote) reads, including filtered and multi-group reads.
            for is_buffered in [false, true] {
                let source = || {
                    if is_buffered {
                        ColumnChunkSource::Buffers(&[0, 0])
                    } else {
                        ColumnChunkSource::File(&[0])
                    }
                };
                let err =
                    decode_row_group(&mut ctx, &mut bufs, source(), &reader, &col_pairs, 0, 0, 1)
                        .unwrap_err();
                assert!(
                    err.to_string().contains("column type")
                        || err.to_string().contains("column tag"),
                    "{err}"
                );
                let err = decode_row_group_filtered::<false>(
                    &mut ctx,
                    &mut bufs,
                    source(),
                    &reader,
                    0,
                    &col_pairs,
                    0,
                    0,
                    1,
                    &[0],
                )
                .unwrap_err();
                assert!(
                    err.to_string().contains("column type")
                        || err.to_string().contains("column tag"),
                    "{err}"
                );
                let err = decode_row_group_filtered::<true>(
                    &mut ctx,
                    &mut bufs,
                    source(),
                    &reader,
                    0,
                    &col_pairs,
                    0,
                    0,
                    1,
                    &[0],
                )
                .unwrap_err();
                assert!(
                    err.to_string().contains("column type")
                        || err.to_string().contains("column tag"),
                    "{err}"
                );
            }
            let err = decode_row_group_range(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(&[0]),
                &reader,
                &col_pairs,
                0,
                0,
            )
            .unwrap_err();
            assert!(
                err.to_string().contains("column type") || err.to_string().contains("column tag"),
                "{err}"
            );
        }
        Ok(())
    }

    #[test]
    fn decode_single_timestamp_column() -> ParquetResult<()> {
        let (parquet_data, parquet_meta_bytes, parquet_meta_file_size) =
            build_matched_parquet_meta(10)?;

        let reader =
            ParquetMetaReader::from_file_size(&parquet_meta_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
        let mut bufs = RowGroupBuffers::new(allocator);

        let col_pairs = [(0i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];
        let decoded = decode_row_group(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            &col_pairs,
            0,
            0,
            10,
        )?;
        assert_eq!(decoded, 10);

        // Verify decoded timestamp values: 0, 1, 2, ..., 9.
        let data = &bufs.column_bufs[0].data_vec;
        assert_eq!(data.len(), 10 * 8);
        for i in 0..10 {
            let val = i64::from_le_bytes(data[i * 8..(i + 1) * 8].try_into().unwrap());
            assert_eq!(val, i as i64, "timestamp at index {}", i);
        }

        Ok(())
    }

    #[test]
    fn decode_row_group_index_out_of_range() -> ParquetResult<()> {
        let (parquet_data, parquet_meta_bytes, parquet_meta_file_size) =
            build_matched_parquet_meta(10)?;
        let reader =
            ParquetMetaReader::from_file_size(&parquet_meta_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
        let mut bufs = RowGroupBuffers::new(allocator);

        let col_pairs = [(0i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];
        let err = decode_row_group(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            &col_pairs,
            5,
            0,
            10,
        );
        assert!(err.is_err());
        assert!(err
            .unwrap_err()
            .to_string()
            .contains("row group index 5 out of range"));
        Ok(())
    }

    #[test]
    fn decode_column_index_out_of_range() -> ParquetResult<()> {
        let (parquet_data, parquet_meta_bytes, parquet_meta_file_size) =
            build_matched_parquet_meta(10)?;
        let reader =
            ParquetMetaReader::from_file_size(&parquet_meta_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
        let mut bufs = RowGroupBuffers::new(allocator);

        // Column 99 doesn't exist.
        let col_pairs = [(99i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];
        let err = decode_row_group(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            &col_pairs,
            0,
            0,
            10,
        );
        assert!(err.is_err());
        assert!(err
            .unwrap_err()
            .to_string()
            .contains("column index 99 out of range"));
        Ok(())
    }

    #[test]
    fn decode_row_group_error_releases_varchar_slice_bufs() -> ParquetResult<()> {
        let (parquet_data, parquet_meta_bytes, parquet_meta_file_size) =
            build_matched_parquet_meta(10)?;
        let reader =
            ParquetMetaReader::from_file_size(&parquet_meta_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
        let mut bufs = RowGroupBuffers::new(allocator);

        // Simulate buffers parked or staged by an in-flight decode.
        ctx.varchar_slice_buf_pool.park(vec![0u8; 4096]);
        ctx.varchar_slice_page_bufs_scratch.push(vec![0u8; 1024]);
        ctx.varchar_slice_dict_bufs_scratch.push(vec![0u8; 1024]);

        // Column 99 doesn't exist, so the decode fails.
        let col_pairs = [(99i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];
        let res = decode_row_group(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            &col_pairs,
            0,
            0,
            10,
        );
        assert!(res.is_err());
        assert!(
            ctx.varchar_slice_buf_pool.is_empty(),
            "a failed row-group decode must release the varchar-slice reuse pool"
        );
        assert!(
            ctx.varchar_slice_page_bufs_scratch.is_empty(),
            "a failed row-group decode must release the page-buffer scratch"
        );
        assert!(
            ctx.varchar_slice_dict_bufs_scratch.is_empty(),
            "a failed row-group decode must release the dict-buffer scratch"
        );
        Ok(())
    }

    #[test]
    fn decode_row_group_filtered_error_releases_varchar_slice_bufs() -> ParquetResult<()> {
        let (parquet_data, parquet_meta_bytes, parquet_meta_file_size) =
            build_matched_parquet_meta(10)?;
        let reader =
            ParquetMetaReader::from_file_size(&parquet_meta_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
        let mut bufs = RowGroupBuffers::new(allocator);

        // Simulate buffers parked or staged by an in-flight decode.
        ctx.varchar_slice_buf_pool.park(vec![0u8; 4096]);
        ctx.varchar_slice_page_bufs_scratch.push(vec![0u8; 1024]);
        ctx.varchar_slice_dict_bufs_scratch.push(vec![0u8; 1024]);

        // Column 99 doesn't exist, so the decode fails.
        let col_pairs = [(99i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];
        let res = decode_row_group_filtered::<false>(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            0,
            &col_pairs,
            0,
            0,
            10,
            &[0, 1],
        );
        assert!(res.is_err());
        assert!(
            ctx.varchar_slice_buf_pool.is_empty(),
            "a failed filtered decode must release the varchar-slice reuse pool"
        );
        assert!(
            ctx.varchar_slice_page_bufs_scratch.is_empty(),
            "a failed filtered decode must release the page-buffer scratch"
        );
        assert!(
            ctx.varchar_slice_dict_bufs_scratch.is_empty(),
            "a failed filtered decode must release the dict-buffer scratch"
        );
        Ok(())
    }

    #[test]
    fn decode_row_group_range_error_releases_varchar_slice_bufs() -> ParquetResult<()> {
        let (parquet_data, parquet_meta_bytes, parquet_meta_file_size) =
            build_matched_parquet_meta(10)?;
        let reader =
            ParquetMetaReader::from_file_size(&parquet_meta_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
        let mut bufs = RowGroupBuffers::new(allocator);

        // Simulate buffers parked or staged by an in-flight decode.
        ctx.varchar_slice_buf_pool.park(vec![0u8; 4096]);
        ctx.varchar_slice_page_bufs_scratch.push(vec![0u8; 1024]);
        ctx.varchar_slice_dict_bufs_scratch.push(vec![0u8; 1024]);

        // Column 99 doesn't exist, so the range decode fails inside the column loop.
        let col_pairs = [(99i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];
        let res = decode_row_group_range(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            &col_pairs,
            0,
            0,
        );
        assert!(res.is_err());
        assert!(
            ctx.varchar_slice_buf_pool.is_empty(),
            "a failed range decode must release the varchar-slice reuse pool"
        );
        assert!(
            ctx.varchar_slice_page_bufs_scratch.is_empty(),
            "a failed range decode must release the page-buffer scratch"
        );
        assert!(
            ctx.varchar_slice_dict_bufs_scratch.is_empty(),
            "a failed range decode must release the dict-buffer scratch"
        );
        Ok(())
    }

    #[test]
    fn decode_partial_row_range() -> ParquetResult<()> {
        let (parquet_data, parquet_meta_bytes, parquet_meta_file_size) =
            build_matched_parquet_meta(100)?;
        let reader =
            ParquetMetaReader::from_file_size(&parquet_meta_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
        let mut bufs = RowGroupBuffers::new(allocator);

        let col_pairs = [(0i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];
        decode_row_group(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            &col_pairs,
            0,
            10,
            20,
        )?;

        // The data buffer contains only the requested 10-row slice.
        let data = &bufs.column_bufs[0].data_vec;
        assert_eq!(data.len(), 10 * 8);
        for i in 0..10 {
            let val = i64::from_le_bytes(data[i * 8..(i + 1) * 8].try_into().unwrap());
            assert_eq!(val, (i + 10) as i64);
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // decode_row_group_filtered
    // -----------------------------------------------------------------------

    #[test]
    fn decode_filtered_subset() -> ParquetResult<()> {
        let (parquet_data, parquet_meta_bytes, parquet_meta_file_size) =
            build_matched_parquet_meta(100)?;
        let reader =
            ParquetMetaReader::from_file_size(&parquet_meta_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
        let mut bufs = RowGroupBuffers::new(allocator);

        let col_pairs = [(0i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];
        let filtered_rows: Vec<i64> = vec![0, 5, 10, 50, 99];

        let decoded = decode_row_group_filtered::<false>(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            0,
            &col_pairs,
            0,
            0,
            100,
            &filtered_rows,
        )?;
        assert_eq!(decoded, filtered_rows.len());

        let data = &bufs.column_bufs[0].data_vec;
        assert_eq!(data.len(), filtered_rows.len() * 8);
        for (i, &expected_row) in filtered_rows.iter().enumerate() {
            let val = i64::from_le_bytes(data[i * 8..(i + 1) * 8].try_into().unwrap());
            assert_eq!(val, expected_row, "filtered row at index {}", i);
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /// Create matched parquet file + `_pm` bytes using `convert_from_parquet`.
    /// Returns `(parquet_bytes, parquet_meta_bytes, parquet_meta_file_size)`.
    fn build_matched_parquet_meta(row_count: usize) -> ParquetResult<(Vec<u8>, Vec<u8>, u64)> {
        use crate::parquet::qdb_metadata::QdbMeta;
        use crate::parquet::tests::ColumnTypeTagExt;
        use crate::parquet_metadata::convert::{convert_from_parquet, NoBloomFilterSource};
        use crate::parquet_write::file::ParquetWriter;
        use crate::parquet_write::schema::{Column, ParquetEncodingConfig, Partition};
        use parquet2::compression::CompressionOptions;
        use parquet2::read::read_metadata_with_size;
        use parquet2::write::Version;
        use std::io::Cursor;

        let col_data: Vec<i64> = (0..row_count as i64).collect();
        let data_bytes: &[u8] = unsafe {
            std::slice::from_raw_parts(col_data.as_ptr() as *const u8, col_data.len() * 8)
        };
        let data_static: &'static [u8] = Box::leak(data_bytes.to_vec().into_boxed_slice());

        let col = Column {
            name: "ts",
            data_type: ColumnTypeTag::Timestamp.into_type(),
            id: 0,
            row_count,
            primary_data: data_static,
            secondary_data: &[],
            symbol_offsets: &[],
            column_top: 0,
            designated_timestamp: true,
            not_null_hint: true,
            strided_timestamp_16: false,
            designated_timestamp_ascending: true,
            parquet_encoding_config: ParquetEncodingConfig::from_raw(0),
            dense_symbol_dictionary: false,
        };

        let partition = Partition { table: "test".to_string(), columns: vec![col] };

        let mut parquet_buf = Vec::new();
        ParquetWriter::new(&mut parquet_buf)
            .with_statistics(true)
            .with_compression(CompressionOptions::Uncompressed)
            .with_version(Version::V1)
            .with_row_group_size(Some(row_count))
            .finish(partition)
            .unwrap();

        let mut cursor = Cursor::new(&parquet_buf);
        let metadata = read_metadata_with_size(&mut cursor, parquet_buf.len() as u64).unwrap();
        let qdb_meta = metadata
            .key_value_metadata
            .as_ref()
            .and_then(|kvs| {
                kvs.iter()
                    .find(|kv| kv.key == "questdb")
                    .and_then(|kv| kv.value.as_deref())
            })
            .map(|j| QdbMeta::deserialize(j).unwrap());

        let (parquet_meta_bytes, parquet_meta_file_size) = convert_from_parquet(
            &metadata,
            qdb_meta.as_ref(),
            0,
            0,
            &NoBloomFilterSource,
            None,
        )?;

        Ok((parquet_buf, parquet_meta_bytes, parquet_meta_file_size))
    }

    /// Build a parquet + `_pm` with a designated timestamp column ("ts", index 0)
    /// and an INT value column ("v", index 1) written across `row_group_size`-sized
    /// row groups, so a range decode can span more than one group. `values` is the
    /// raw i32 content of "v".
    fn build_int_col_parquet_meta(
        values: &[i32],
        row_group_size: usize,
    ) -> ParquetResult<(Vec<u8>, Vec<u8>, u64)> {
        use crate::parquet::qdb_metadata::QdbMeta;
        use crate::parquet::tests::ColumnTypeTagExt;
        use crate::parquet_metadata::convert::{convert_from_parquet, NoBloomFilterSource};
        use crate::parquet_write::file::ParquetWriter;
        use crate::parquet_write::schema::{Column, ParquetEncodingConfig, Partition};
        use parquet2::compression::CompressionOptions;
        use parquet2::read::read_metadata_with_size;
        use parquet2::write::Version;
        use std::io::Cursor;

        let row_count = values.len();
        let ts_values: Vec<i64> = (0..row_count as i64).collect();
        let ts_bytes: &[u8] = unsafe {
            std::slice::from_raw_parts(ts_values.as_ptr() as *const u8, ts_values.len() * 8)
        };
        let ts_static: &'static [u8] = Box::leak(ts_bytes.to_vec().into_boxed_slice());
        let int_bytes: &[u8] =
            unsafe { std::slice::from_raw_parts(values.as_ptr() as *const u8, values.len() * 4) };
        let int_static: &'static [u8] = Box::leak(int_bytes.to_vec().into_boxed_slice());

        let ts_col = Column {
            name: "ts",
            data_type: ColumnTypeTag::Timestamp.into_type(),
            id: 0,
            row_count,
            primary_data: ts_static,
            secondary_data: &[],
            symbol_offsets: &[],
            column_top: 0,
            designated_timestamp: true,
            not_null_hint: true,
            strided_timestamp_16: false,
            designated_timestamp_ascending: true,
            parquet_encoding_config: ParquetEncodingConfig::from_raw(0),
            dense_symbol_dictionary: false,
        };
        let int_col = Column {
            name: "v",
            data_type: ColumnTypeTag::Int.into_type(),
            id: 1,
            row_count,
            primary_data: int_static,
            secondary_data: &[],
            symbol_offsets: &[],
            column_top: 0,
            designated_timestamp: false,
            not_null_hint: false,
            strided_timestamp_16: false,
            designated_timestamp_ascending: false,
            parquet_encoding_config: ParquetEncodingConfig::from_raw(0),
            dense_symbol_dictionary: false,
        };

        let partition = Partition {
            table: "test".to_string(),
            columns: vec![ts_col, int_col],
        };

        let mut parquet_buf = Vec::new();
        ParquetWriter::new(&mut parquet_buf)
            .with_statistics(true)
            .with_compression(CompressionOptions::Uncompressed)
            .with_version(Version::V1)
            .with_row_group_size(Some(row_group_size))
            .finish(partition)
            .unwrap();

        let mut cursor = Cursor::new(&parquet_buf);
        let metadata = read_metadata_with_size(&mut cursor, parquet_buf.len() as u64).unwrap();
        let qdb_meta = metadata
            .key_value_metadata
            .as_ref()
            .and_then(|kvs| {
                kvs.iter()
                    .find(|kv| kv.key == "questdb")
                    .and_then(|kv| kv.value.as_deref())
            })
            .map(|j| QdbMeta::deserialize(j).unwrap());

        let (parquet_meta_bytes, parquet_meta_file_size) = convert_from_parquet(
            &metadata,
            qdb_meta.as_ref(),
            0,
            0,
            &NoBloomFilterSource,
            None,
        )?;

        Ok((parquet_buf, parquet_meta_bytes, parquet_meta_file_size))
    }

    /// Slice the parquet file into one owned byte vector per requested column,
    /// using the chunks' byte_range_start/total_compressed recorded in `_pm`.
    /// Returns the owned buffers (kept alive by the caller) and a flat
    /// `[addr, size, addr, size, ...]` chunks array referencing them.
    fn slice_chunks_from_parquet(
        parquet_data: &[u8],
        reader: &ParquetMetaReader,
        row_group_index: usize,
        col_pairs: &[(ParquetColumnIndex, ColumnType)],
    ) -> ParquetResult<(Vec<Vec<u8>>, Vec<u64>)> {
        let rg = reader.row_group(row_group_index)?;
        let mut bufs = Vec::with_capacity(col_pairs.len());
        let mut chunks = Vec::with_capacity(2 * col_pairs.len());
        for &(col_idx, _) in col_pairs {
            let chunk = rg.column_chunk(col_idx as usize)?;
            let start = chunk.byte_range_start as usize;
            let len = chunk.total_compressed as usize;
            let owned = parquet_data[start..start + len].to_vec();
            chunks.push(owned.as_ptr() as u64);
            chunks.push(len as u64);
            bufs.push(owned);
        }
        Ok((bufs, chunks))
    }

    #[test]
    fn decode_row_group_buffers_matches_file() -> ParquetResult<()> {
        let (parquet_data, pm_bytes, parquet_meta_file_size) = build_matched_parquet_meta(50)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let col_pairs = [(0i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];

        let mut ref_ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
        let mut ref_bufs = RowGroupBuffers::new(allocator.clone());
        let ref_decoded = decode_row_group(
            &mut ref_ctx,
            &mut ref_bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            &col_pairs,
            0,
            0,
            50,
        )?;

        let (_owned, chunks) = slice_chunks_from_parquet(&parquet_data, &reader, 0, &col_pairs)?;
        let mut buf_ctx = DecodeContext::new(std::ptr::null(), 0);
        let mut buf_bufs = RowGroupBuffers::new(allocator);
        let buf_decoded = decode_row_group(
            &mut buf_ctx,
            &mut buf_bufs,
            ColumnChunkSource::Buffers(&chunks),
            &reader,
            &col_pairs,
            0,
            0,
            50,
        )?;

        assert_eq!(ref_decoded, buf_decoded);
        assert_eq!(
            ref_bufs.column_bufs[0].data_vec,
            buf_bufs.column_bufs[0].data_vec
        );
        Ok(())
    }

    #[test]
    fn decode_row_group_filtered_from_buffers_matches_mmap() -> ParquetResult<()> {
        let (parquet_data, pm_bytes, parquet_meta_file_size) = build_matched_parquet_meta(100)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let col_pairs = [(0i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];
        let filtered_rows: Vec<i64> = vec![0, 5, 10, 50, 99];

        let mut ref_ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
        let mut ref_bufs = RowGroupBuffers::new(allocator.clone());
        let ref_decoded = decode_row_group_filtered::<false>(
            &mut ref_ctx,
            &mut ref_bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            0,
            &col_pairs,
            0,
            0,
            100,
            &filtered_rows,
        )?;

        let (_owned, chunks) = slice_chunks_from_parquet(&parquet_data, &reader, 0, &col_pairs)?;
        let mut buf_ctx = DecodeContext::new(std::ptr::null(), 0);
        let mut buf_bufs = RowGroupBuffers::new(allocator);
        let buf_decoded = decode_row_group_filtered::<false>(
            &mut buf_ctx,
            &mut buf_bufs,
            ColumnChunkSource::Buffers(&chunks),
            &reader,
            0,
            &col_pairs,
            0,
            0,
            100,
            &filtered_rows,
        )?;

        assert_eq!(ref_decoded, buf_decoded);
        assert_eq!(
            ref_bufs.column_bufs[0].data_vec,
            buf_bufs.column_bufs[0].data_vec
        );
        Ok(())
    }

    #[test]
    fn decode_row_group_filtered_fill_nulls_buffers_matches_file() -> ParquetResult<()> {
        let (parquet_data, pm_bytes, parquet_meta_file_size) = build_matched_parquet_meta(20)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let col_pairs = [(0i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];
        let filtered_rows: Vec<i64> = vec![1, 3, 7, 15];

        let mut ref_ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
        let mut ref_bufs = RowGroupBuffers::new(allocator.clone());
        let ref_decoded = decode_row_group_filtered::<true>(
            &mut ref_ctx,
            &mut ref_bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            0,
            &col_pairs,
            0,
            0,
            20,
            &filtered_rows,
        )?;

        let (_owned, chunks) = slice_chunks_from_parquet(&parquet_data, &reader, 0, &col_pairs)?;
        let mut buf_ctx = DecodeContext::new(std::ptr::null(), 0);
        let mut buf_bufs = RowGroupBuffers::new(allocator);
        let buf_decoded = decode_row_group_filtered::<true>(
            &mut buf_ctx,
            &mut buf_bufs,
            ColumnChunkSource::Buffers(&chunks),
            &reader,
            0,
            &col_pairs,
            0,
            0,
            20,
            &filtered_rows,
        )?;

        assert_eq!(ref_decoded, buf_decoded);
        assert_eq!(
            ref_bufs.column_bufs[0].data_vec,
            buf_bufs.column_bufs[0].data_vec
        );
        Ok(())
    }

    #[test]
    fn decode_row_group_from_buffers_rejects_short_chunks_array() -> ParquetResult<()> {
        let (_parquet_data, pm_bytes, parquet_meta_file_size) = build_matched_parquet_meta(10)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let col_pairs = [(0i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];
        let chunks: Vec<u64> = vec![]; // expected 2, got 0

        let mut ctx = DecodeContext::new(std::ptr::null(), 0);
        let mut bufs = RowGroupBuffers::new(allocator);
        let err = decode_row_group(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::Buffers(&chunks),
            &reader,
            &col_pairs,
            0,
            0,
            10,
        );
        assert!(err.is_err());
        let msg = err.unwrap_err().to_string();
        assert!(
            msg.contains("chunks slice length 0 does not match expected 2"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    #[test]
    fn decode_row_group_from_buffers_rejects_null_chunk() -> ParquetResult<()> {
        let (_parquet_data, pm_bytes, parquet_meta_file_size) = build_matched_parquet_meta(10)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let col_pairs = [(0i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];
        // The non-all-null timestamp column has a null/empty buffer pair.
        let chunks: Vec<u64> = vec![0, 0];

        let mut ctx = DecodeContext::new(std::ptr::null(), 0);
        let mut bufs = RowGroupBuffers::new(allocator);
        let err = decode_row_group(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::Buffers(&chunks),
            &reader,
            &col_pairs,
            0,
            0,
            10,
        );
        assert!(err.is_err());
        let msg = err.unwrap_err().to_string();
        assert!(
            msg.contains("chunk buffer null or empty"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    #[test]
    fn decode_row_group_range_rejects_buffers_source() -> ParquetResult<()> {
        // The range path is local-mmap only: the Buffers layout has no row-group
        // dimension, so even a well-formed single-group chunks array is rejected
        // rather than risk silently re-decoding one group's buffer for a range.
        let (parquet_data, pm_bytes, parquet_meta_file_size) = build_matched_parquet_meta(10)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, parquet_meta_file_size)?;

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let col_pairs = [(0i32, ColumnType::new(ColumnTypeTag::Timestamp, 0))];

        let (_owned, chunks) = slice_chunks_from_parquet(&parquet_data, &reader, 0, &col_pairs)?;
        let mut ctx = DecodeContext::new(std::ptr::null(), 0);
        let mut bufs = RowGroupBuffers::new(allocator);
        let err = decode_row_group_range(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::Buffers(&chunks),
            &reader,
            &col_pairs,
            0,
            0,
        );
        assert!(err.is_err());
        let msg = err.unwrap_err().to_string();
        assert!(
            msg.contains("decode_row_group_range requires a File source"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    #[test]
    fn decode_row_group_range_finishes_source_conversion() -> ParquetResult<()> {
        // A lazy ALTER COLUMN TYPE INT->LONG that stays parquet decodes the column at
        // its source i32 width; plan_decode_conversion classifies it DecodeAs::Source, so
        // post_convert must widen the buffer to i64 (mapping the i32::MIN null sentinel to
        // i64::MIN). The O3 merge decodes a run of row groups that share a boundary
        // timestamp via decode_row_group_range. Regression for that range path skipping
        // post_convert, which left a half-width i32 buffer that the merge then read as i64
        // (out-of-bounds / garbled values written to the partition).
        let values: Vec<i32> = vec![10, 20, 30, i32::MIN, 50, 60];
        let (parquet_data, pm_bytes, parquet_meta_file_size) =
            build_int_col_parquet_meta(&values, 3)?; // two row groups of three
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, parquet_meta_file_size)?;
        assert_eq!(reader.row_group_count() as usize, 2);

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        // Decode the "v" column (parquet index 1) as LONG across both row groups.
        let col_pairs = [(1i32, ColumnType::new(ColumnTypeTag::Long, 0))];

        let mut ctx = DecodeContext::new(std::ptr::null(), 0);
        let mut bufs = RowGroupBuffers::new(allocator);
        let decoded = decode_row_group_range(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            &col_pairs,
            0,
            1,
        )?;
        assert_eq!(decoded, values.len());

        let data = &bufs.column_bufs[0].data_vec;
        // Without post_convert the buffer stays i32-width (len == rows*4) and every value
        // is misread; the fix widens it to i64.
        assert_eq!(data.len(), values.len() * 8, "expected widened i64 buffer");
        for (i, &src) in values.iter().enumerate() {
            let got = i64::from_le_bytes(data[i * 8..(i + 1) * 8].try_into().unwrap());
            let want = if src == i32::MIN {
                i64::MIN
            } else {
                src as i64
            };
            assert_eq!(got, want, "row {i}");
        }
        Ok(())
    }

    #[test]
    fn file_chunk_data_overflow_returns_error() {
        let data = vec![0u8; 64];
        let source = ColumnChunkSource::File(&data);
        // col_start + col_len wraps (old unchecked add passes the guard, new checked_add catches it)
        for (start, len) in [
            (usize::MAX - 5, 10), // sum wraps to 4 < 64, old guard passes -> panic; checked_add -> Err
            (data.len() + 1, 1),  // start alone past end
            (1, data.len()),      // start + len = 65 > 64
        ] {
            let result = source.chunk_data(0, 0, start, len);
            assert!(
                result.is_err(),
                "expected Err for out-of-bounds range start={start} len={len}",
            );
        }
    }

    /// Build a parquet + `_pm` with a designated timestamp ("ts", index 0) and a
    /// SHORT value column ("v", index 1) carrying a `col_top`-row column top. SHORT
    /// has no in-band null sentinel, so its only NULLs are the column-top rows,
    /// written as def-level-0 -- exactly the case the surfaced `column_top` and
    /// post_convert's leading-null stamping exist for. The first `col_top` rows of
    /// "v" are absent; the remaining `values` rows hold `values`. `row_group_size`
    /// splits the column across row groups so a range decode can span the top.
    fn build_col_top_short_parquet_meta(
        values: &[i16],
        col_top: usize,
        row_group_size: usize,
    ) -> ParquetResult<(Vec<u8>, Vec<u8>, u64)> {
        use crate::parquet::qdb_metadata::QdbMeta;
        use crate::parquet::tests::ColumnTypeTagExt;
        use crate::parquet_metadata::convert::{convert_from_parquet, NoBloomFilterSource};
        use crate::parquet_write::file::ParquetWriter;
        use crate::parquet_write::schema::{Column, ParquetEncodingConfig, Partition};
        use parquet2::compression::CompressionOptions;
        use parquet2::read::read_metadata_with_size;
        use parquet2::write::Version;
        use std::io::Cursor;

        let row_count = values.len() + col_top;
        let ts_values: Vec<i64> = (0..row_count as i64).collect();
        let ts_bytes: &[u8] = unsafe {
            std::slice::from_raw_parts(ts_values.as_ptr() as *const u8, ts_values.len() * 8)
        };
        let ts_static: &'static [u8] = Box::leak(ts_bytes.to_vec().into_boxed_slice());
        let short_bytes: &[u8] =
            unsafe { std::slice::from_raw_parts(values.as_ptr() as *const u8, values.len() * 2) };
        let short_static: &'static [u8] = Box::leak(short_bytes.to_vec().into_boxed_slice());

        let ts_col = Column {
            name: "ts",
            data_type: ColumnTypeTag::Timestamp.into_type(),
            id: 0,
            row_count,
            primary_data: ts_static,
            secondary_data: &[],
            symbol_offsets: &[],
            column_top: 0,
            designated_timestamp: true,
            not_null_hint: true,
            strided_timestamp_16: false,
            designated_timestamp_ascending: true,
            parquet_encoding_config: ParquetEncodingConfig::from_raw(0),
            dense_symbol_dictionary: false,
        };
        let short_col = Column {
            name: "v",
            data_type: ColumnTypeTag::Short.into_type(),
            id: 1,
            row_count,
            primary_data: short_static,
            secondary_data: &[],
            symbol_offsets: &[],
            column_top: col_top,
            designated_timestamp: false,
            not_null_hint: false,
            strided_timestamp_16: false,
            designated_timestamp_ascending: false,
            parquet_encoding_config: ParquetEncodingConfig::from_raw(0),
            dense_symbol_dictionary: false,
        };

        let partition = Partition {
            table: "test".to_string(),
            columns: vec![ts_col, short_col],
        };

        let mut parquet_buf = Vec::new();
        ParquetWriter::new(&mut parquet_buf)
            .with_statistics(true)
            .with_compression(CompressionOptions::Uncompressed)
            .with_version(Version::V1)
            .with_row_group_size(Some(row_group_size))
            .finish(partition)
            .unwrap();

        let mut cursor = Cursor::new(&parquet_buf);
        let metadata = read_metadata_with_size(&mut cursor, parquet_buf.len() as u64).unwrap();
        let qdb_meta = metadata
            .key_value_metadata
            .as_ref()
            .and_then(|kvs| {
                kvs.iter()
                    .find(|kv| kv.key == "questdb")
                    .and_then(|kv| kv.value.as_deref())
            })
            .map(|j| QdbMeta::deserialize(j).unwrap());

        let (parquet_meta_bytes, parquet_meta_file_size) = convert_from_parquet(
            &metadata,
            qdb_meta.as_ref(),
            0,
            0,
            &NoBloomFilterSource,
            None,
        )?;

        Ok((parquet_buf, parquet_meta_bytes, parquet_meta_file_size))
    }

    #[test]
    fn decode_filtered_skip_surfaces_matched_column_top_only() -> ParquetResult<()> {
        // decode_row_group_filtered::<false> (FilterSkip) compacts to
        // only the matched rows, so the leading-NULL count it surfaces must be the
        // matched rows that fall inside the column top
        // (filtered_rows.partition_point(< window_column_top)), NOT the whole window
        // column top. post_convert / Java stamp exactly this many leading NULLs over the
        // compacted buffer, so the buggy full-window count NULLs real matched data rows.
        // "v" is a no-in-band-sentinel SHORT with a 3-row column top, then [100,200,300,400].
        let values: [i16; 4] = [100, 200, 300, 400];
        let (parquet_data, pm_bytes, pm_size) = build_col_top_short_parquet_meta(&values, 3, 7)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size)?;
        assert_eq!(reader.row_group_count() as usize, 1);

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let col_pairs = [(1i32, ColumnType::new(ColumnTypeTag::Short, 0))];
        // Match rows 1,2 (inside the 3-row top) and 4,6 (real data): 2 matched leading NULLs.
        let filtered_rows: [i64; 4] = [1, 2, 4, 6];

        let mut ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
        let mut bufs = RowGroupBuffers::new(allocator);
        let decoded = decode_row_group_filtered::<false>(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            0,
            &col_pairs,
            0,
            0,
            7,
            &filtered_rows,
        )?;
        assert_eq!(decoded, filtered_rows.len());
        assert_eq!(
            bufs.column_bufs[0].top_rows(),
            &[[0, 2]],
            "FilterSkip must surface only the 2 matched rows inside the column top, \
             not the full window column top (3)"
        );
        Ok(())
    }

    #[test]
    fn decode_range_surfaces_accumulated_column_top() -> ParquetResult<()> {
        // decode_row_group_range concatenates whole row groups; the
        // column-top NULLs of a no-in-band-sentinel SHORT sit at the front of the
        // concatenation and must be surfaced (and stamped by post_convert) as leading
        // NULLs. The buggy hard-coded 0 drops them, so the column-top rows read back as
        // 0 instead of NULL. "v" has a 3-row column top, then [100,200,300,400], split
        // across two row groups (size 4) so the range spans the top.
        let values: [i16; 4] = [100, 200, 300, 400];
        let (parquet_data, pm_bytes, pm_size) = build_col_top_short_parquet_meta(&values, 3, 4)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size)?;
        assert_eq!(reader.row_group_count() as usize, 2);

        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        let col_pairs = [(1i32, ColumnType::new(ColumnTypeTag::Short, 0))];

        let mut ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
        let mut bufs = RowGroupBuffers::new(allocator);
        let decoded = decode_row_group_range(
            &mut ctx,
            &mut bufs,
            ColumnChunkSource::File(&parquet_data),
            &reader,
            &col_pairs,
            0,
            1,
        )?;
        assert_eq!(decoded, values.len() + 3);
        assert_eq!(
            bufs.column_bufs[0].top_rows(),
            &[[0, 3]],
            "range decode must surface the 3-row column top accumulated across groups, not 0"
        );
        Ok(())
    }

    /// Build a parquet + `_pm` with a designated timestamp ("ts", index 0) and a column "v"
    /// (index 1) of type `tag`, BYTE or SHORT, laid out as CONVERT TO PARQUET writes a split
    /// or composite partition: each row group comes from the folders of one `row_groups`
    /// entry, in order, and each folder is a (column top, values) pair. A folder's values can
    /// so come ahead of the next folder's top rows, which the writer stores as def-level-0
    /// NULLs: the chunk null count then covers rows that hold values.
    fn build_folder_rows_no_sentinel_parquet_meta(
        tag: ColumnTypeTag,
        row_groups: &[&[(usize, &[i16])]],
    ) -> ParquetResult<(Vec<u8>, Vec<u8>, u64)> {
        use crate::parquet::qdb_metadata::QdbMeta;
        use crate::parquet::tests::ColumnTypeTagExt;
        use crate::parquet_metadata::convert::{convert_from_parquet, NoBloomFilterSource};
        use crate::parquet_write::file::ParquetWriter;
        use crate::parquet_write::schema::{
            to_encodings, to_parquet_schema, Column, ParquetEncodingConfig, Partition,
        };
        use parquet2::read::read_metadata_with_size;
        use qdb_parquet_meta::SeqTxn;
        use std::io::Cursor;

        let mut ts = 0i64;
        let mut partitions: Vec<Vec<Partition>> = Vec::new();
        for folders in row_groups {
            let mut row_group = Vec::new();
            for &(column_top, values) in folders.iter() {
                let row_count = column_top + values.len();
                let ts_values: Vec<i64> = (ts..ts + row_count as i64).collect();
                ts += row_count as i64;
                let ts_bytes: Vec<u8> = ts_values.iter().flat_map(|v| v.to_le_bytes()).collect();
                let value_bytes: Vec<u8> = match tag {
                    ColumnTypeTag::Byte => values.iter().map(|&v| v as i8 as u8).collect(),
                    _ => values.iter().flat_map(|v| v.to_le_bytes()).collect(),
                };
                let ts_col = Column {
                    name: "ts",
                    data_type: ColumnTypeTag::Timestamp.into_type(),
                    id: 0,
                    row_count,
                    primary_data: Box::leak(ts_bytes.into_boxed_slice()),
                    secondary_data: &[],
                    symbol_offsets: &[],
                    column_top: 0,
                    designated_timestamp: true,
                    not_null_hint: true,
                    strided_timestamp_16: false,
                    designated_timestamp_ascending: true,
                    parquet_encoding_config: ParquetEncodingConfig::from_raw(0),
                    dense_symbol_dictionary: false,
                };
                let value_col = Column {
                    name: "v",
                    data_type: tag.into_type(),
                    id: 1,
                    row_count,
                    primary_data: Box::leak(value_bytes.into_boxed_slice()),
                    secondary_data: &[],
                    symbol_offsets: &[],
                    column_top,
                    designated_timestamp: false,
                    not_null_hint: false,
                    strided_timestamp_16: false,
                    designated_timestamp_ascending: false,
                    parquet_encoding_config: ParquetEncodingConfig::from_raw(0),
                    dense_symbol_dictionary: false,
                };
                row_group.push(Partition {
                    table: "test".to_string(),
                    columns: vec![ts_col, value_col],
                });
            }
            partitions.push(row_group);
        }

        let mut parquet_buf = Vec::new();
        let (schema, additional_meta) =
            to_parquet_schema(&partitions[0][0], false, -1, SeqTxn::UNSET)?;
        let encodings = to_encodings(&partitions[0][0]);
        let mut chunked = ParquetWriter::new(&mut parquet_buf)
            .with_statistics(true)
            .chunked(schema, encodings)?;
        for row_group in &partitions {
            let parts: Vec<&Partition> = row_group.iter().collect();
            let last_end = parts[parts.len() - 1].columns[0].row_count;
            chunked.write_row_group_from_partitions(&parts, 0, last_end)?;
        }
        chunked.finish(additional_meta)?;

        let mut cursor = Cursor::new(&parquet_buf);
        let metadata = read_metadata_with_size(&mut cursor, parquet_buf.len() as u64)?;
        let qdb_meta = metadata
            .key_value_metadata
            .as_ref()
            .and_then(|kvs| {
                kvs.iter()
                    .find(|kv| kv.key == "questdb")
                    .and_then(|kv| kv.value.as_deref())
            })
            .map(|j| QdbMeta::deserialize(j).unwrap());
        let (parquet_meta_bytes, parquet_meta_file_size) = convert_from_parquet(
            &metadata,
            qdb_meta.as_ref(),
            0,
            0,
            &NoBloomFilterSource,
            None,
        )?;
        Ok((parquet_buf, parquet_meta_bytes, parquet_meta_file_size))
    }

    /// Decodes column 0 of `bufs` as `to_type` values, an INT or LONG/TIMESTAMP layout, with
    /// None for the NULL of the type.
    fn decoded_values(bufs: &RowGroupBuffers, to_type: ColumnType) -> Vec<Option<i64>> {
        let data = bufs.column_bufs[0].data_vec.as_slice();
        if to_type.tag() == ColumnTypeTag::Int {
            data.as_chunks::<4>()
                .0
                .iter()
                .map(|c| i32::from_le_bytes(*c))
                .map(|v| (v != i32::MIN).then_some(v as i64))
                .collect()
        } else {
            data.as_chunks::<8>()
                .0
                .iter()
                .map(|c| i64::from_le_bytes(*c))
                .map(|v| (v != i64::MIN).then_some(v))
                .collect()
        }
    }

    /// BYTE and SHORT have no NULL of their own: their only NULLs are column-top rows, and
    /// native ALTER COLUMN TYPE INT, LONG or TIMESTAMP reads those as NULL and every stored
    /// value, 0 included, as itself. Row group 0 holds 5, 0 and 7 of one folder ahead of the
    /// 4 top rows of the next, row group 1 a stored 9 between top rows and a -3 after them,
    /// so the null counts, 4 and 3, cover rows that hold values. Every `_pm` decode, of a
    /// row group, a window of it, its filtered rows and a run of row groups, reads the
    /// stored values and the NULLs where the folders put them.
    #[test]
    fn decode_keeps_values_ahead_of_a_later_folder_top() -> ParquetResult<()> {
        use qdb_core::col_type::QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG;
        let folders0: &[(usize, &[i16])] = &[(0, &[5, 0, 7]), (4, &[])];
        let folders1: &[(usize, &[i16])] = &[(1, &[9]), (2, &[-3])];
        let rg0 = [Some(5), Some(0), Some(7), None, None, None, None];
        let rg1 = [None, Some(9), None, None, Some(-3)];
        let ts_ns = ColumnType::new(ColumnTypeTag::Timestamp, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG);
        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();
        for tag in [ColumnTypeTag::Byte, ColumnTypeTag::Short] {
            let (parquet_data, pm_bytes, pm_size) =
                build_folder_rows_no_sentinel_parquet_meta(tag, &[folders0, folders1])?;
            let reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size)?;
            assert_eq!(reader.row_group_count(), 2);
            for (rg, null_count) in [(0usize, 4u64), (1, 3)] {
                assert_eq!(
                    reader.row_group(rg)?.column_chunk(1)?.null_count,
                    null_count,
                    "{tag:?} row group {rg}"
                );
            }
            for to_type in [
                ColumnType::new(ColumnTypeTag::Int, 0),
                ColumnType::new(ColumnTypeTag::Long, 0),
                ColumnType::new(ColumnTypeTag::Timestamp, 0),
                ts_ns,
            ] {
                let what = format!("{tag:?} -> {to_type}");
                let col_pairs = [(1i32, to_type)];
                let mut ctx = DecodeContext::new(parquet_data.as_ptr(), parquet_data.len() as u64);
                let mut bufs = RowGroupBuffers::new(allocator.clone());
                let source = || ColumnChunkSource::File(&parquet_data);

                decode_row_group(&mut ctx, &mut bufs, source(), &reader, &col_pairs, 0, 0, 7)?;
                assert_eq!(decoded_values(&bufs, to_type), rg0, "{what}, row group 0");
                decode_row_group(&mut ctx, &mut bufs, source(), &reader, &col_pairs, 1, 0, 5)?;
                assert_eq!(decoded_values(&bufs, to_type), rg1, "{what}, row group 1");
                // a window that starts inside the folder ahead of the top
                decode_row_group(&mut ctx, &mut bufs, source(), &reader, &col_pairs, 0, 1, 6)?;
                assert_eq!(decoded_values(&bufs, to_type), rg0[1..6], "{what}, window");

                // the filling filtered decode reads rows 0, 2 and 5 and fills NULL in the rest
                let filtered_rows: [i64; 3] = [0, 2, 5];
                decode_row_group_filtered::<true>(
                    &mut ctx,
                    &mut bufs,
                    source(),
                    &reader,
                    0,
                    &col_pairs,
                    0,
                    0,
                    7,
                    &filtered_rows,
                )?;
                assert_eq!(
                    decoded_values(&bufs, to_type),
                    [Some(5), None, Some(7), None, None, None, None],
                    "{what}, filling filter"
                );
                // the compacting filtered decode returns rows 0, 2 and 5 only
                decode_row_group_filtered::<false>(
                    &mut ctx,
                    &mut bufs,
                    source(),
                    &reader,
                    0,
                    &col_pairs,
                    0,
                    0,
                    7,
                    &filtered_rows,
                )?;
                assert_eq!(
                    decoded_values(&bufs, to_type),
                    [Some(5), Some(7), None],
                    "{what}, compacting filter"
                );

                // the O3 merge decodes a run of row groups into one buffer
                assert_eq!(
                    decode_row_group_range(
                        &mut ctx,
                        &mut bufs,
                        source(),
                        &reader,
                        &col_pairs,
                        0,
                        1
                    )?,
                    rg0.len() + rg1.len()
                );
                let run: Vec<Option<i64>> = rg0.iter().chain(rg1.iter()).copied().collect();
                assert_eq!(decoded_values(&bufs, to_type), run, "{what}, range");

                // Verify decode_row_group_range_step_from_buffers produces bit-identical output
                // with only one row group's chunk buffers supplied per step.
                let mut step_bufs = RowGroupBuffers::new(allocator.clone());
                let mut prior = 0usize;
                for rg_idx in 0..=1 {
                    let rg_block = reader.row_group(rg_idx)?;
                    let c = rg_block.column_chunk(1)?;
                    let chunk_slice = &parquet_data[c.byte_range_start as usize
                        ..(c.byte_range_start + c.total_compressed) as usize];
                    let chunk_pair = [chunk_slice.as_ptr() as u64, chunk_slice.len() as u64];
                    let n = decode_row_group_range_step_from_buffers(
                        &mut ctx,
                        &mut step_bufs,
                        &chunk_pair,
                        &reader,
                        &col_pairs,
                        rg_idx,
                        prior,
                        rg_idx == 0,
                        rg_idx == 1,
                    )?;
                    prior += n;
                }
                assert_eq!(prior, rg0.len() + rg1.len(), "{what}, step range row count");
                assert_eq!(
                    decoded_values(&step_bufs, to_type),
                    run,
                    "{what}, step range"
                );
            }
        }
        Ok(())
    }

    /// Decoding a multi-row-group `DELTA_BYTE_ARRAY` `VarcharSlice` column across
    /// two or more row groups must defer `fixup_varchar_slice_spill_pointers` until the final
    /// row group so `data_vec` reallocation on RG 1 never leaves dangling pointers for RG 0.
    #[test]
    fn decode_row_group_range_multi_rg_delta_byte_array_varchar_slice_survives_realloc(
    ) -> ParquetResult<()> {
        use crate::parquet::tests::ColumnTypeTagExt;
        use crate::parquet_metadata::convert::{convert_from_parquet, NoBloomFilterSource};
        use parquet::basic::{
            Compression as P1Compression, Encoding as P1Encoding, LogicalType as P1LogicalType,
            Repetition as P1Repetition, Type as P1PhysicalType,
        };
        use parquet::data_type::{ByteArray, ByteArrayType, Int64Type};
        use parquet::file::properties::{WriterProperties, WriterVersion};
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::types::Type as P1Type;
        use parquet2::read::read_metadata_with_size;
        use std::io::Cursor;

        let schema = Arc::new(
            P1Type::group_type_builder("schema")
                .with_fields(vec![
                    Arc::new(
                        P1Type::primitive_type_builder("id", P1PhysicalType::INT64)
                            .with_repetition(P1Repetition::REQUIRED)
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        P1Type::primitive_type_builder("vc", P1PhysicalType::BYTE_ARRAY)
                            .with_repetition(P1Repetition::OPTIONAL)
                            .with_logical_type(Some(P1LogicalType::String))
                            .build()
                            .unwrap(),
                    ),
                ])
                .build()
                .unwrap(),
        );

        let props = Arc::new(
            WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_2_0)
                .set_compression(P1Compression::UNCOMPRESSED)
                .set_dictionary_enabled(false)
                .set_column_encoding("vc".into(), P1Encoding::DELTA_BYTE_ARRAY)
                .build(),
        );

        // RG 0: 64 small strings (~2.5 KiB spill); RG 1: 2000 larger strings (~160 KiB spill),
        // guaranteed to reallocate `data_vec` after RG 0 completes.
        let rg0_vals: Vec<Option<String>> = (0..64usize)
            .map(|i| {
                if i.is_multiple_of(9) {
                    None
                } else {
                    Some(format!("rg0-common-prefix-row-{i:04}-payload-abcdefgh"))
                }
            })
            .collect();
        let rg1_vals: Vec<Option<String>> = (0..2_000usize)
            .map(|i| {
                if i.is_multiple_of(11) {
                    None
                } else {
                    Some(format!(
                        "rg1-common-prefix-row-{i:05}-much-longer-spill-payload-0123456789abcdefghijklmnopqrstuvwxyz"
                    ))
                }
            })
            .collect();

        let mut parquet_buf = Vec::new();
        {
            let mut writer = SerializedFileWriter::new(&mut parquet_buf, schema, props).unwrap();
            let mut row_id = 0i64;
            for vals in [&rg0_vals, &rg1_vals] {
                let mut rg_writer = writer.next_row_group().unwrap();
                {
                    let mut col = rg_writer.next_column().unwrap().unwrap();
                    let ids: Vec<i64> = (row_id..row_id + vals.len() as i64).collect();
                    row_id += vals.len() as i64;
                    col.typed::<Int64Type>()
                        .write_batch(&ids, None, None)
                        .unwrap();
                    col.close().unwrap();
                }
                {
                    let mut col = rg_writer.next_column().unwrap().unwrap();
                    let defs: Vec<i16> = vals.iter().map(|v| i16::from(v.is_some())).collect();
                    let non_nulls: Vec<ByteArray> = vals
                        .iter()
                        .filter_map(|v| v.as_ref().map(|s| ByteArray::from(s.as_str())))
                        .collect();
                    col.typed::<ByteArrayType>()
                        .write_batch(&non_nulls, Some(&defs), None)
                        .unwrap();
                    col.close().unwrap();
                }
                rg_writer.close().unwrap();
            }
            writer.close().unwrap();
        }

        let mut cursor = Cursor::new(&parquet_buf);
        let metadata = read_metadata_with_size(&mut cursor, parquet_buf.len() as u64)?;
        let (pm_bytes, pm_size) =
            convert_from_parquet(&metadata, None, 0, 0, &NoBloomFilterSource, None)?;
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size)?;
        assert_eq!(reader.row_group_count(), 2);

        let read_all_slices = |bufs: &RowGroupBuffers| -> Vec<Option<String>> {
            bufs.column_bufs[0]
                .aux_vec
                .as_chunks::<16>()
                .0
                .iter()
                .map(|entry| {
                    let header = u32::from_le_bytes(entry[0..4].try_into().unwrap());
                    let reserved = u32::from_le_bytes(entry[4..8].try_into().unwrap());
                    assert_eq!(
                        reserved, 0,
                        "spill marker bit must be cleared after final RG fixup"
                    );
                    if header & 4 != 0 {
                        None
                    } else {
                        let len = (header >> 4) as usize;
                        let ptr = u64::from_le_bytes(entry[8..16].try_into().unwrap()) as *const u8;
                        let bytes = unsafe { std::slice::from_raw_parts(ptr, len) };
                        Some(std::str::from_utf8(bytes).unwrap().to_string())
                    }
                })
                .collect()
        };

        let expected: Vec<Option<String>> =
            rg0_vals.iter().chain(rg1_vals.iter()).cloned().collect();
        let col_pairs = [(1i32, ColumnTypeTag::VarcharSlice.into_type())];
        let tas = crate::allocator::TestAllocatorState::new();
        let allocator = tas.allocator();

        // 1. decode_row_group_range (File source)
        let mut ctx = DecodeContext::new(parquet_buf.as_ptr(), parquet_buf.len() as u64);
        let mut range_bufs = RowGroupBuffers::new(allocator.clone());
        let range_n = decode_row_group_range(
            &mut ctx,
            &mut range_bufs,
            ColumnChunkSource::File(&parquet_buf),
            &reader,
            &col_pairs,
            0,
            1,
        )?;
        assert_eq!(range_n, expected.len());
        assert_eq!(
            read_all_slices(&range_bufs),
            expected,
            "decode_row_group_range corrupted RG 0 VarcharSlice after RG 1 data_vec realloc"
        );

        // 2. decode_row_group_range_step_from_buffers (Buffers source)
        let mut step_bufs = RowGroupBuffers::new(allocator.clone());
        let mut cap_after_rg0 = 0usize;
        let mut prior = 0usize;
        for rg_idx in 0..=1 {
            let rg_block = reader.row_group(rg_idx)?;
            let c = rg_block.column_chunk(1)?;
            let chunk_slice = &parquet_buf
                [c.byte_range_start as usize..(c.byte_range_start + c.total_compressed) as usize];
            let chunk_pair = [chunk_slice.as_ptr() as u64, chunk_slice.len() as u64];
            let n = decode_row_group_range_step_from_buffers(
                &mut ctx,
                &mut step_bufs,
                &chunk_pair,
                &reader,
                &col_pairs,
                rg_idx,
                prior,
                rg_idx == 0,
                rg_idx == 1,
            )?;
            prior += n;
            if rg_idx == 0 {
                cap_after_rg0 = step_bufs.column_bufs[0].data_vec.capacity();
                assert!(
                    cap_after_rg0 > 0,
                    "RG 0 DeltaByteArray must spill into data_vec"
                );
            }
        }
        assert!(
            step_bufs.column_bufs[0].data_vec.capacity() > cap_after_rg0,
            "test must force data_vec reallocation between RG 0 ({cap_after_rg0}) and RG 1"
        );
        assert_eq!(prior, expected.len());
        assert_eq!(
            read_all_slices(&step_bufs),
            expected,
            "decode_row_group_range_step_from_buffers corrupted RG 0 VarcharSlice after RG 1 realloc"
        );
        Ok(())
    }
}
