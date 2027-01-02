use parquet2::compression::Compression;
use parquet2::encoding::get_length;
use parquet2::error::{Error, Result};
use parquet2::page::DataPageHeaderExt;
use parquet2::read::SlicedDataPage;
use parquet2::{encoding::Encoding, metadata::Descriptor, page::DataPageHeader};
use std::cell::{Cell, RefCell};

/// Saved mid-page state for `DELTA_BYTE_ARRAY` so subsequent decode windows resume in O(1)
/// instead of re-decoding the prefix/suffix length streams and every earlier string from index 0.
#[derive(Clone, Debug, Default)]
pub struct DeltaBytesResume {
    /// Number of values already decoded (0 = uninitialized / start of page).
    pub values: usize,
    /// Byte offset in `values_buffer` where the suffix `DELTA_BINARY_PACKED` stream starts.
    pub suffix_stream_offset: usize,
    /// Byte offset in `values_buffer` of the next value's suffix bytes.
    pub data_offset: usize,
    /// Pack-aligned resume position for the prefix `DeltaPacks` stream.
    pub prefix_pos: ValuePosition,
    /// Pack-aligned resume position for the suffix `DeltaPacks` stream.
    pub suffix_pos: ValuePosition,
    /// Remaining lengths in the current 32-value prefix/suffix packs (`pack_index..pack_valid`).
    pub prefix_pack: [u32; 32],
    pub suffix_pack: [u32; 32],
    pub pack_index: usize,
    pub pack_valid: usize,
    /// Reconstructed bytes of value `values - 1` (the prefix source for value `values`).
    pub last_value: Vec<u8>,
    /// True when `last_value` holds the actual bytes of value `values - 1` (false for aux-only saves).
    pub has_last_value: bool,
    /// Length of value `values - 1` (used by aux-only decoders that don't store `last_value`).
    pub last_len: usize,
    /// Whether `last_value` is known to be pure ASCII.
    pub last_is_ascii: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct DataPage<'a> {
    pub header: &'a DataPageHeader,
    pub descriptor: &'a Descriptor,
    pub buffer: &'a [u8],
    /// Where the last decode of the page stopped, for a page that windows decode one after the
    /// other.
    pub position: Option<&'a Cell<PagePosition>>,
    /// Lazily populated resume state for `DELTA_BYTE_ARRAY` pages decoded across windows.
    pub delta_resume: Option<&'a RefCell<Option<Box<DeltaBytesResume>>>>,
}

/// Where a decode can enter the runs of a page that wants no row before `row`: at the page's first
/// run, the default, or where the decode of the rows before stopped.
#[derive(Clone, Copy, Debug, Default)]
pub struct PagePosition {
    pub row: usize,
    pub levels: LevelPosition,
    pub values: ValuePosition,
}

/// A place in the definition levels of a page: byte `offset`, behind the levels of `rows` rows, of
/// which `values` have a value. A run starts there, unless `bits` is not 0: the levels of that many
/// rows are left of a bit-packed run.
#[derive(Clone, Copy, Debug, Default)]
pub struct LevelPosition {
    pub rows: usize,
    pub values: usize,
    pub offset: usize,
    pub bits: usize,
}

/// A place in the encoded values of a page where its decoder can start: byte `offset`, behind
/// `values` values.
///
/// Where the page packs deltas, the place is a pack of them, and `offset` is where its block starts.
/// Only such pages use the other fields.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct ValuePosition {
    pub values: usize,
    pub offset: usize,
    /// The number that the first delta of the pack adds to.
    pub last: i64,
    /// Where the next value starts, if the numbers are the lengths of the values.
    pub bytes: usize,
}

impl DataPage<'_> {
    /// Where a decode of the rows from `row` on enters the page.
    pub fn start(&self, row: usize) -> PagePosition {
        match self.position.map(Cell::get) {
            Some(position) if position.row <= row => position,
            _ => PagePosition::default(),
        }
    }

    /// Tells the decode of the next window that this one stopped behind the rows before `row`, at
    /// `place`, as long as the page has more rows.
    pub fn stop(&self, row: usize, place: impl FnOnce() -> (LevelPosition, ValuePosition)) {
        if let Some(cell) = self.position.filter(|_| row < self.num_values()) {
            let (levels, values) = place();
            cell.set(PagePosition { row, levels, values });
        }
    }

    pub fn encoding(&self) -> Encoding {
        match &self.header {
            DataPageHeader::V1(d) => d.encoding(),
            DataPageHeader::V2(d) => d.encoding(),
        }
    }

    pub fn num_values(&self) -> usize {
        self.header.num_values()
    }
}
/// A data page as its chunk stores it: `page` has the bytes in the file, which may be compressed.
#[derive(Clone, Copy)]
pub struct StoredPage<'a> {
    pub page: DataPage<'a>,
    pub compression: Compression,
    pub uncompressed_size: usize,
}

impl StoredPage<'_> {
    pub fn is_compressed(&self) -> bool {
        if self.compression == Compression::Uncompressed {
            return false;
        }
        match self.page.header {
            DataPageHeader::V1(_) => true,
            DataPageHeader::V2(header) => header.is_compressed.unwrap_or(true),
        }
    }
}

impl<'a> From<&'a SlicedDataPage<'_>> for StoredPage<'a> {
    fn from(page: &'a SlicedDataPage<'_>) -> Self {
        StoredPage {
            page: DataPage {
                header: &page.header,
                descriptor: &page.descriptor,
                buffer: page.buffer,
                position: None,
                delta_resume: None,
            },
            compression: page.compression,
            uncompressed_size: page.uncompressed_size,
        }
    }
}

/// An uncompressed, encoded dictionary page.
#[derive(Debug)]
pub struct DictPage<'a> {
    pub buffer: &'a [u8],
    pub num_values: usize,
    pub is_sorted: bool,
}

/// Splits the page buffer into 3 slices corresponding to (encoded rep levels, encoded def levels, encoded values) for v1 pages.
#[inline]
pub fn split_buffer_v1(
    buffer: &[u8],
    has_rep: bool,
    has_def: bool,
) -> Result<(&[u8], &[u8], &[u8])> {
    let (rep, buffer) = if has_rep {
        let level_buffer_length = get_length(buffer).ok_or_else(|| {
            Error::oos("The number of bytes declared in v1 rep levels is higher than the page size")
        })?;
        (
            buffer.get(4..4 + level_buffer_length).ok_or_else(|| {
                Error::oos(
                    "The number of bytes declared in v1 rep levels is higher than the page size",
                )
            })?,
            buffer.get(4 + level_buffer_length..).ok_or_else(|| {
                Error::oos(
                    "The number of bytes declared in v1 rep levels is higher than the page size",
                )
            })?,
        )
    } else {
        (&[] as &[u8], buffer)
    };

    let (def, buffer) = if has_def {
        let level_buffer_length = get_length(buffer).ok_or_else(|| {
            Error::oos("The number of bytes declared in v1 def levels is higher than the page size")
        })?;
        (
            buffer.get(4..4 + level_buffer_length).ok_or_else(|| {
                Error::oos(
                    "The number of bytes declared in v1 def levels is higher than the page size",
                )
            })?,
            buffer.get(4 + level_buffer_length..).ok_or_else(|| {
                Error::oos(
                    "The number of bytes declared in v1 def levels is higher than the page size",
                )
            })?,
        )
    } else {
        (&[] as &[u8], buffer)
    };

    Ok((rep, def, buffer))
}

/// Splits the page buffer into 3 slices corresponding to (encoded rep levels, encoded def levels, encoded values) for v2 pages.
pub fn split_buffer_v2(
    buffer: &[u8],
    rep_level_buffer_length: usize,
    def_level_buffer_length: usize,
) -> Result<(&[u8], &[u8], &[u8])> {
    let rep = buffer.get(..rep_level_buffer_length).ok_or_else(|| {
        Error::oos("The number of bytes declared in v2 rep levels is higher than the page size")
    })?;
    let def = buffer
        .get(rep_level_buffer_length..rep_level_buffer_length + def_level_buffer_length)
        .ok_or_else(|| {
            Error::oos("The number of bytes declared in v2 def levels is higher than the page size")
        })?;
    let values = buffer.get(rep_level_buffer_length + def_level_buffer_length..).ok_or_else(|| {
                Error::oos(
                    "The number of bytes declared in v2 rep and def levels is higher than the page size",
                )
            })?;
    Ok((rep, def, values))
}

/// Splits the page buffer into 3 slices corresponding to (encoded rep levels, encoded def levels, encoded values).
pub fn split_buffer<'a>(page: &DataPage<'a>) -> Result<(&'a [u8], &'a [u8], &'a [u8])> {
    match page.header {
        DataPageHeader::V1(_) => split_buffer_v1(
            page.buffer,
            page.descriptor.max_rep_level > 0,
            page.descriptor.max_def_level > 0,
        ),
        DataPageHeader::V2(header) => {
            let def_level_buffer_length: usize = header.definition_levels_byte_length.try_into()?;
            let rep_level_buffer_length: usize = header.repetition_levels_byte_length.try_into()?;
            split_buffer_v2(
                page.buffer,
                rep_level_buffer_length,
                def_level_buffer_length,
            )
        }
    }
}
