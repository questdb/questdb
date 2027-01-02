use std::fmt;
use std::sync::{Arc, OnceLock};

use parquet_format_safe::{ColumnChunk, ColumnMetaData, Encoding};

use super::column_descriptor::ColumnDescriptor;
use crate::compression::Compression;
use crate::error::{Error, Result};
use crate::read::thrift_fast::LazyFooterState;
use crate::schema::types::PhysicalType;
use crate::statistics::{deserialize_statistics, Statistics};

#[cfg(feature = "serde_types")]
mod serde_types {
    pub use parquet_format_safe::thrift::protocol::{
        TCompactInputProtocol, TCompactOutputProtocol,
    };
    pub use serde::de::Error as DeserializeError;
    pub use serde::ser::Error as SerializeError;
    pub use serde::{Deserialize, Deserializer, Serialize, Serializer};
    pub use std::io::Cursor;
}
#[cfg(feature = "serde_types")]
use serde_types::*;

enum ColumnChunkBacking {
    Eager {
        chunk: Box<ColumnChunk>,
        column_descr: Arc<ColumnDescriptor>,
    },
    Lazy {
        state: Arc<LazyFooterState>,
        col_idx: u32,
        start: u32,
        end: u32,
        parsed: OnceLock<Box<ColumnChunk>>,
    },
}

impl Clone for ColumnChunkBacking {
    fn clone(&self) -> Self {
        match self {
            Self::Eager {
                chunk,
                column_descr,
            } => Self::Eager {
                chunk: chunk.clone(),
                column_descr: Arc::clone(column_descr),
            },
            Self::Lazy {
                state,
                col_idx,
                start,
                end,
                parsed,
            } => {
                let cloned_parsed = OnceLock::new();
                if let Some(chunk) = parsed.get() {
                    let _ = cloned_parsed.set(chunk.clone());
                }
                Self::Lazy {
                    state: Arc::clone(state),
                    col_idx: *col_idx,
                    start: *start,
                    end: *end,
                    parsed: cloned_parsed,
                }
            }
        }
    }
}

impl fmt::Debug for ColumnChunkBacking {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Eager { chunk, .. } => fmt::Debug::fmt(chunk, f),
            Self::Lazy {
                col_idx,
                start,
                end,
                parsed,
                ..
            } => {
                if let Some(chunk) = parsed.get() {
                    fmt::Debug::fmt(chunk, f)
                } else {
                    f.debug_struct("LazyColumnChunk")
                        .field("col_idx", col_idx)
                        .field("start", start)
                        .field("end", end)
                        .finish()
                }
            }
        }
    }
}

/// Metadata for a column chunk.
// This contains the `ColumnDescriptor` associated with the chunk so that deserializers have
// access to the descriptor (e.g. physical, converted, logical).
#[derive(Debug, Clone)]
pub struct ColumnChunkMetaData {
    backing: ColumnChunkBacking,
}

#[cfg(feature = "serde_types")]
#[derive(Deserialize, Serialize)]
struct SerdeColumnChunkMetaData {
    #[serde(serialize_with = "serialize_column_chunk")]
    #[serde(deserialize_with = "deserialize_column_chunk")]
    column_chunk: ColumnChunk,
    column_descr: ColumnDescriptor,
}

#[cfg(feature = "serde_types")]
impl Serialize for ColumnChunkMetaData {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let helper = SerdeColumnChunkMetaData {
            column_chunk: self.column_chunk().clone(),
            column_descr: self.descriptor().clone(),
        };
        helper.serialize(serializer)
    }
}

#[cfg(feature = "serde_types")]
impl<'de> Deserialize<'de> for ColumnChunkMetaData {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let helper = SerdeColumnChunkMetaData::deserialize(deserializer)?;
        Ok(Self::new(helper.column_chunk, helper.column_descr))
    }
}

#[cfg(feature = "serde_types")]
fn serialize_column_chunk<S>(
    column_chunk: &ColumnChunk,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut buf = vec![];
    let cursor = Cursor::new(&mut buf[..]);
    let mut protocol = TCompactOutputProtocol::new(cursor);
    column_chunk
        .write_to_out_protocol(&mut protocol)
        .map_err(S::Error::custom)?;
    serializer.serialize_bytes(&buf)
}

#[cfg(feature = "serde_types")]
fn deserialize_column_chunk<'de, D>(deserializer: D) -> std::result::Result<ColumnChunk, D::Error>
where
    D: Deserializer<'de>,
{
    let buf = Vec::<u8>::deserialize(deserializer)?;
    let mut cursor = Cursor::new(&buf[..]);
    let mut protocol = TCompactInputProtocol::new(&mut cursor, usize::MAX);
    ColumnChunk::read_from_in_protocol(&mut protocol).map_err(D::Error::custom)
}

// Represents common operations for a column chunk.
impl ColumnChunkMetaData {
    /// Returns a new [`ColumnChunkMetaData`]
    pub fn new(column_chunk: ColumnChunk, column_descr: ColumnDescriptor) -> Self {
        Self {
            backing: ColumnChunkBacking::Eager {
                chunk: Box::new(column_chunk),
                column_descr: Arc::new(column_descr),
            },
        }
    }

    pub(crate) fn new_lazy(
        state: Arc<LazyFooterState>,
        col_idx: u32,
        start: u32,
        end: u32,
    ) -> Self {
        Self {
            backing: ColumnChunkBacking::Lazy {
                state,
                col_idx,
                start,
                end,
                parsed: OnceLock::new(),
            },
        }
    }

    /// Returns whether this chunk's Thrift `ColumnChunk` payload is already materialized in memory.
    #[inline]
    pub fn is_parsed(&self) -> bool {
        match &self.backing {
            ColumnChunkBacking::Eager { .. } => true,
            ColumnChunkBacking::Lazy { parsed, .. } => parsed.get().is_some(),
        }
    }

    /// Ensures this chunk's Thrift `ColumnChunk` is parsed and cached, returning any parse error
    /// explicitly.
    pub fn try_ensure_parsed(&self) -> Result<&ColumnChunk> {
        match &self.backing {
            ColumnChunkBacking::Eager { chunk, .. } => Ok(chunk),
            ColumnChunkBacking::Lazy {
                state,
                start,
                end,
                parsed,
                ..
            } => {
                if let Some(chunk) = parsed.get() {
                    return Ok(chunk);
                }
                let decoded = Box::new(state.parse_chunk(*start, *end)?);
                let _ = parsed.set(decoded);
                Ok(parsed
                    .get()
                    .expect("OnceLock initialized immediately above"))
            }
        }
    }

    /// File where the column chunk is stored.
    ///
    /// If not set, assumed to belong to the same file as the metadata.
    /// This path is relative to the current file.
    pub fn file_path(&self) -> &Option<String> {
        &self.column_chunk().file_path
    }

    /// Byte offset in `file_path()`.
    pub fn file_offset(&self) -> i64 {
        self.column_chunk().file_offset
    }

    /// Returns this column's [`ColumnChunk`]
    pub fn column_chunk(&self) -> &ColumnChunk {
        match &self.backing {
            ColumnChunkBacking::Eager { chunk, .. } => chunk,
            ColumnChunkBacking::Lazy {
                state,
                start,
                end,
                parsed,
                ..
            } => parsed.get_or_init(|| {
                Box::new(
                    state
                        .parse_chunk(*start, *end)
                        .expect("column chunk pre-validated during lazy footer scan"),
                )
            }),
        }
    }

    /// The column's [`ColumnMetaData`]
    pub fn metadata(&self) -> &ColumnMetaData {
        self.column_chunk().meta_data.as_ref().unwrap()
    }

    /// The [`ColumnDescriptor`] for this column. This descriptor contains the physical and logical type
    /// of the pages.
    #[inline]
    pub fn descriptor(&self) -> &ColumnDescriptor {
        match &self.backing {
            ColumnChunkBacking::Eager { column_descr, .. } => column_descr,
            ColumnChunkBacking::Lazy { state, col_idx, .. } => state.descriptor(*col_idx as usize),
        }
    }

    /// The [`PhysicalType`] of this column.
    pub fn physical_type(&self) -> PhysicalType {
        self.descriptor().descriptor.primitive_type.physical_type
    }

    /// Decodes the raw statistics into [`Statistics`].
    pub fn statistics(&self) -> Option<Result<Arc<dyn Statistics>>> {
        let primitive_type = self.descriptor().descriptor.primitive_type.clone();
        self.metadata()
            .statistics
            .as_ref()
            .map(|x| deserialize_statistics(x, primitive_type.clone()))
    }

    /// Total number of values in this column chunk. Note that this is not necessarily the number
    /// of rows. E.g. the (nested) array `[[1, 2], [3]]` has 2 rows and 3 values.
    pub fn num_values(&self) -> i64 {
        self.metadata().num_values
    }

    /// [`Compression`] for this column.
    pub fn compression(&self) -> Compression {
        self.metadata().codec.try_into().unwrap()
    }

    /// Returns the total compressed data size of this column chunk.
    pub fn compressed_size(&self) -> i64 {
        self.metadata().total_compressed_size
    }

    /// Returns the total uncompressed data size of this column chunk.
    pub fn uncompressed_size(&self) -> i64 {
        self.metadata().total_uncompressed_size
    }

    /// Returns the offset for the column data.
    pub fn data_page_offset(&self) -> i64 {
        self.metadata().data_page_offset
    }

    /// Returns `true` if this column chunk contains a index page, `false` otherwise.
    pub fn has_index_page(&self) -> bool {
        self.metadata().index_page_offset.is_some()
    }

    /// Returns the offset for the index page.
    pub fn index_page_offset(&self) -> Option<i64> {
        self.metadata().index_page_offset
    }

    /// Returns the offset for the dictionary page, if any.
    pub fn dictionary_page_offset(&self) -> Option<i64> {
        self.metadata().dictionary_page_offset
    }

    /// Returns the encoding for this column
    pub fn column_encoding(&self) -> &Vec<Encoding> {
        &self.metadata().encodings
    }

    /// Returns the column index offset in bytes from the start of the file, if present.
    pub fn column_index_offset(&self) -> Option<i64> {
        self.column_chunk().column_index_offset
    }

    /// Returns the column index length in bytes, if present.
    pub fn column_index_length(&self) -> Option<i32> {
        self.column_chunk().column_index_length
    }

    /// Returns the offset index offset in bytes from the start of the file, if present.
    pub fn offset_index_offset(&self) -> Option<i64> {
        self.column_chunk().offset_index_offset
    }

    /// Returns the offset index length in bytes, if present.
    pub fn offset_index_length(&self) -> Option<i32> {
        self.column_chunk().offset_index_length
    }

    /// Returns the offset and length in bytes of the column chunk within the file
    pub fn byte_range(&self) -> (u64, u64) {
        let start = if let Some(dict_page_offset) = self.dictionary_page_offset() {
            dict_page_offset as u64
        } else {
            self.data_page_offset() as u64
        };
        let length = self.compressed_size() as u64;
        // this has been validated in [`try_from_thrift`]
        (start, length)
    }

    /// Method to convert from Thrift.
    pub(crate) fn try_from_thrift_shared(
        column_descr: Arc<ColumnDescriptor>,
        column_chunk: ColumnChunk,
    ) -> Result<Self> {
        // validate metadata
        if let Some(meta) = &column_chunk.meta_data {
            let _: u64 = meta.total_compressed_size.try_into()?;

            if let Some(offset) = meta.dictionary_page_offset {
                let _: u64 = offset.try_into()?;
            }
            let _: u64 = meta.data_page_offset.try_into()?;

            let _: Compression = meta.codec.try_into()?;
        } else {
            return Err(Error::oos("Column chunk requires metdata"));
        }

        Ok(Self {
            backing: ColumnChunkBacking::Eager {
                chunk: Box::new(column_chunk),
                column_descr,
            },
        })
    }

    /// Method to convert to Thrift.
    pub fn into_thrift(self) -> ColumnChunk {
        match self.backing {
            ColumnChunkBacking::Eager { chunk, .. } => *chunk,
            ColumnChunkBacking::Lazy {
                state,
                start,
                end,
                parsed,
                ..
            } => {
                if let Some(boxed) = parsed.into_inner() {
                    *boxed
                } else {
                    state
                        .parse_chunk(start, end)
                        .expect("column chunk pre-validated during lazy footer scan")
                }
            }
        }
    }
}
