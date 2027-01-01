use crate::bloom_filter::BloomFilterBuilder;
use std::io::Write;
use std::sync::{Arc, Mutex};

#[cfg(feature = "async")]
use futures::AsyncWrite;

use parquet_format_safe::{ColumnChunk, RowGroup, SortingColumn};

use crate::{
    error::{Error, Result},
    metadata::{ColumnChunkMetaData, ColumnDescriptor},
    page::CompressedPage,
};

#[cfg(feature = "async")]
use super::column_chunk::write_column_chunk_async;

use super::{
    column_chunk::write_column_chunk,
    page::{is_data_page, PageWriteSpec},
    DynIter, DynStreamingIterator,
};

pub struct ColumnOffsetsMetadata {
    pub dictionary_page_offset: Option<i64>,
    pub data_page_offset: Option<i64>,
}

impl ColumnOffsetsMetadata {
    pub fn from_column_chunk(column_chunk: &ColumnChunk) -> ColumnOffsetsMetadata {
        ColumnOffsetsMetadata {
            dictionary_page_offset: column_chunk
                .meta_data
                .as_ref()
                .map(|meta| meta.dictionary_page_offset)
                .unwrap_or(None),
            data_page_offset: column_chunk
                .meta_data
                .as_ref()
                .map(|meta| meta.data_page_offset),
        }
    }

    pub fn from_column_chunk_metadata(
        column_chunk_metadata: &ColumnChunkMetaData,
    ) -> ColumnOffsetsMetadata {
        ColumnOffsetsMetadata {
            dictionary_page_offset: column_chunk_metadata.dictionary_page_offset(),
            data_page_offset: Some(column_chunk_metadata.data_page_offset()),
        }
    }

    pub fn calc_row_group_file_offset(&self) -> Option<i64> {
        self.dictionary_page_offset
            .filter(|x| *x > 0_i64)
            .or(self.data_page_offset)
    }
}

fn compute_num_rows(columns: &[(ColumnChunk, Vec<PageWriteSpec>, Option<Vec<u8>>)]) -> Result<i64> {
    num_rows_from_specs(columns.first().map(|(_, specs, _)| specs.as_slice()))
}

fn num_rows_from_specs(specs: Option<&[PageWriteSpec]>) -> Result<i64> {
    specs
        .map(|specs| {
            let mut num_rows = 0;
            specs
                .iter()
                .filter(|x| is_data_page(x))
                .try_for_each(|spec| {
                    num_rows += spec.num_rows.ok_or_else(|| {
                        Error::oos("All data pages must declare the number of rows on it")
                    })? as i64;
                    Result::Ok(())
                })?;
            Result::Ok(num_rows)
        })
        .unwrap_or(Ok(0))
}

#[allow(clippy::too_many_arguments)]
pub fn write_row_group<
    'a,
    W,
    E, // external error any of the iterators may emit
>(
    writer: &mut W,
    mut offset: u64,
    descriptors: &[ColumnDescriptor],
    columns: DynIter<'a, std::result::Result<DynStreamingIterator<'a, CompressedPage, E>, E>>,
    sorting_columns: &Option<Vec<SortingColumn>>,
    ordinal: usize,
    bloom_filter_fpp: f64,
    bloom_hashes: &[Option<Arc<Mutex<BloomFilterBuilder>>>],
) -> std::result::Result<(RowGroup, Vec<Vec<PageWriteSpec>>, u64, Vec<Option<Vec<u8>>>), E>
where
    W: Write,
    E: std::error::Error + From<Error>,
{
    let column_iter = descriptors.iter().zip(columns).zip(bloom_hashes.iter());

    let initial = offset;
    let columns = column_iter
        .map(|((descriptor, page_iter), bloom)| {
            let bloom_ref = bloom.as_ref().map(|arc| arc.as_ref());
            let (column, page_specs, size, bf_bitset) = write_column_chunk(
                writer,
                offset,
                descriptor,
                page_iter?,
                bloom_filter_fpp,
                bloom_ref,
            )?;
            offset += size;
            Ok((column, page_specs, bf_bitset))
        })
        .collect::<std::result::Result<Vec<_>, E>>()?;
    let bytes_written = offset - initial;

    let num_rows = compute_num_rows(&columns)?;

    // compute row group stats
    let file_offset = columns
        .first()
        .map(|(column_chunk, _, _)| {
            ColumnOffsetsMetadata::from_column_chunk(column_chunk).calc_row_group_file_offset()
        })
        .unwrap_or(None);

    let total_byte_size = columns
        .iter()
        .map(|(c, _, _)| c.meta_data.as_ref().unwrap().total_uncompressed_size)
        .sum();
    let total_compressed_size = columns
        .iter()
        .map(|(c, _, _)| c.meta_data.as_ref().unwrap().total_compressed_size)
        .sum();

    let mut bloom_bitsets = Vec::with_capacity(columns.len());
    let mut col_chunks = Vec::with_capacity(columns.len());
    let mut specs = Vec::with_capacity(columns.len());
    for (chunk, page_specs, bf) in columns {
        col_chunks.push(chunk);
        specs.push(page_specs);
        bloom_bitsets.push(bf);
    }

    Ok((
        RowGroup {
            columns: col_chunks,
            total_byte_size,
            num_rows,
            sorting_columns: sorting_columns.clone(),
            file_offset,
            total_compressed_size: Some(total_compressed_size),
            ordinal: i16::try_from(ordinal).ok(),
        },
        specs,
        bytes_written,
        bloom_bitsets,
    ))
}

#[cfg(feature = "async")]
#[cfg_attr(docsrs, doc(cfg(feature = "async")))]
pub async fn write_row_group_async<
    'a,
    W,
    E, // external error any of the iterators may emit
>(
    writer: &mut W,
    mut offset: u64,
    descriptors: &[ColumnDescriptor],
    columns: DynIter<'a, std::result::Result<DynStreamingIterator<'a, CompressedPage, E>, E>>,
    sorting_columns: &Option<Vec<SortingColumn>>,
    ordinal: usize,
    bloom_filter_fpp: f64,
    bloom_hashes: &[Option<Arc<Mutex<BloomFilterBuilder>>>],
) -> Result<(RowGroup, Vec<Vec<PageWriteSpec>>, u64)>
where
    W: AsyncWrite + Unpin + Send,
    Error: From<E>,
    E: std::error::Error,
{
    let column_iter = descriptors.iter().zip(columns).zip(bloom_hashes.iter());

    let initial = offset;
    let mut columns = vec![];
    for ((descriptor, page_iter), bloom) in column_iter {
        let bloom_ref = bloom.as_ref().map(|arc| arc.as_ref());
        let (column, page_specs, size) = write_column_chunk_async(
            writer,
            offset,
            descriptor,
            page_iter?,
            bloom_filter_fpp,
            bloom_ref,
        )
        .await?;
        offset += size;
        columns.push((column, page_specs));
    }
    let bytes_written = offset - initial;

    let num_rows = compute_num_rows(&columns)?;

    // compute row group stats
    let file_offset = columns
        .get(0)
        .map(|(column_chunk, _)| {
            ColumnOffsetsMetadata::from_column_chunk(column_chunk).calc_row_group_file_offset()
        })
        .unwrap_or(None);

    let total_byte_size = columns
        .iter()
        .map(|(c, _)| c.meta_data.as_ref().unwrap().total_uncompressed_size)
        .sum();
    let total_compressed_size = columns
        .iter()
        .map(|(c, _)| c.meta_data.as_ref().unwrap().total_compressed_size)
        .sum();

    let (columns, specs) = columns.into_iter().unzip();

    Ok((
        RowGroup {
            columns,
            total_byte_size,
            num_rows: num_rows as i64,
            sorting_columns: sorting_columns.clone(),
            file_offset,
            total_compressed_size: Some(total_compressed_size),
            ordinal: i16::try_from(ordinal).ok(),
        },
        specs,
        bytes_written,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_write_row_group_omits_ordinal_past_i16_max() {
        let mut sink = Vec::new();
        let (rg_max, _, _, _) = write_row_group(
            &mut sink,
            4,
            &[],
            DynIter::new(std::iter::empty::<
                std::result::Result<DynStreamingIterator<'_, CompressedPage, Error>, Error>,
            >()),
            &None,
            i16::MAX as usize,
            0.01,
            &[],
        )
        .unwrap();
        assert_eq!(rg_max.ordinal, Some(i16::MAX));

        let (rg_over, _, _, _) = write_row_group(
            &mut sink,
            4,
            &[],
            DynIter::new(std::iter::empty::<
                std::result::Result<DynStreamingIterator<'_, CompressedPage, Error>, Error>,
            >()),
            &None,
            i16::MAX as usize + 1,
            0.01,
            &[],
        )
        .unwrap();
        assert_eq!(rg_over.ordinal, None);
    }
}
