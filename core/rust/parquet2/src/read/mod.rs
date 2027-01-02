mod indexes;
pub mod levels;
mod metadata;
mod page;

use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

pub(crate) mod thrift_fast;

pub use metadata::{
    deserialize_metadata, deserialize_metadata_slice, read_metadata, read_metadata_lazy_with_size,
    read_metadata_with_footer_bytes, read_metadata_with_size,
};
pub use page::{
    PageFilter, PageMetaData, PageReader, SlicePageReader, SlicedDataPage, SlicedDictPage,
    SlicedPage,
};
pub use thrift_fast::{
    deserialize_metadata_lazy, deserialize_metadata_lazy_with_page_index,
    deserialize_metadata_projected_with_page_index, PageIndexLocation, PageIndexSink,
    SharedFooterBytes,
};

use crate::error::Result;
use crate::metadata::ColumnChunkMetaData;

pub use indexes::{read_columns_indexes, read_pages_locations};

/// Returns a new [`PageReader`] by seeking `reader` to the beginning of `column_chunk`.
pub fn get_page_iterator<R: Read + Seek>(
    column_chunk: &ColumnChunkMetaData,
    mut reader: R,
    pages_filter: Option<PageFilter>,
    scratch: Vec<u8>,
    max_page_size: usize,
) -> Result<PageReader<R>> {
    let pages_filter = pages_filter.unwrap_or_else(|| Arc::new(|_, _| true));

    let (col_start, _) = column_chunk.byte_range();
    reader.seek(SeekFrom::Start(col_start))?;
    Ok(PageReader::new(
        reader,
        column_chunk,
        pages_filter,
        scratch,
        max_page_size,
    ))
}

#[cfg(test)]
mod tests {
    use std::fs::File;

    use super::*;

    use crate::tests::get_path;

    #[test]
    fn basic() -> Result<()> {
        let mut testdata = get_path();
        testdata.push("alltypes_plain.parquet");
        let mut file = File::open(testdata).unwrap();

        let metadata = read_metadata(&mut file)?;

        let row_group = 0;
        let column = 0;
        let column_metadata = &metadata.row_groups[row_group].columns()[column];
        let buffer = vec![];
        let mut iter = get_page_iterator(column_metadata, &mut file, None, buffer, 1024 * 1024)?;

        let dict = iter.next().unwrap().unwrap();
        assert_eq!(dict.num_values(), 0);
        let page = iter.next().unwrap().unwrap();
        assert_eq!(page.num_values(), 8);
        Ok(())
    }
}
