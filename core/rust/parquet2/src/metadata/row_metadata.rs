use std::fmt;
use std::sync::{Arc, OnceLock};

use parquet_format_safe::{RowGroup, SortingColumn};

use super::{
    column_chunk_metadata::ColumnChunkMetaData, column_descriptor::ColumnDescriptor,
    schema_descriptor::SchemaDescriptor,
};
use crate::read::thrift_fast::LazyFooterState;
use crate::{
    error::{Error, Result},
    write::ColumnOffsetsMetadata,
};
#[cfg(feature = "serde_types")]
use serde::{Deserialize, Deserializer, Serialize, Serializer};

enum RowGroupColumns {
    Eager(Vec<ColumnChunkMetaData>),
    Lazy {
        state: Arc<LazyFooterState>,
        rg_index: usize,
        has_bloom_filter: bool,
        has_page_index: bool,
        slots: OnceLock<Vec<ColumnChunkMetaData>>,
    },
}

impl Clone for RowGroupColumns {
    fn clone(&self) -> Self {
        match self {
            Self::Eager(cols) => Self::Eager(cols.clone()),
            Self::Lazy {
                state,
                rg_index,
                has_bloom_filter,
                has_page_index,
                slots,
            } => {
                let cloned_slots = OnceLock::new();
                if let Some(existing) = slots.get() {
                    let _ = cloned_slots.set(existing.clone());
                }
                Self::Lazy {
                    state: Arc::clone(state),
                    rg_index: *rg_index,
                    has_bloom_filter: *has_bloom_filter,
                    has_page_index: *has_page_index,
                    slots: cloned_slots,
                }
            }
        }
    }
}

impl fmt::Debug for RowGroupColumns {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Eager(cols) => fmt::Debug::fmt(cols, f),
            Self::Lazy {
                state,
                rg_index,
                slots,
                ..
            } => {
                if let Some(cols) = slots.get() {
                    fmt::Debug::fmt(cols, f)
                } else {
                    f.debug_struct("LazyRowGroupColumns")
                        .field("rg_index", rg_index)
                        .field("col_count", &state.col_count())
                        .finish()
                }
            }
        }
    }
}

/// Metadata for a row group.
#[derive(Debug, Clone)]
pub struct RowGroupMetaData {
    columns: RowGroupColumns,
    num_rows: usize,
    sorting_columns: Option<Vec<SortingColumn>>,
    total_byte_size: usize,
}

#[cfg(feature = "serde_types")]
#[derive(Deserialize, Serialize)]
struct SerdeRowGroupMetaData {
    columns: Vec<ColumnChunkMetaData>,
    num_rows: usize,
    sorting_columns: Option<Vec<SortingColumn>>,
    total_byte_size: usize,
}

#[cfg(feature = "serde_types")]
impl Serialize for RowGroupMetaData {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let helper = SerdeRowGroupMetaData {
            columns: self.columns().to_vec(),
            num_rows: self.num_rows,
            sorting_columns: self.sorting_columns.clone(),
            total_byte_size: self.total_byte_size,
        };
        helper.serialize(serializer)
    }
}

#[cfg(feature = "serde_types")]
impl<'de> Deserialize<'de> for RowGroupMetaData {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let helper = SerdeRowGroupMetaData::deserialize(deserializer)?;
        Ok(Self {
            columns: RowGroupColumns::Eager(helper.columns),
            num_rows: helper.num_rows,
            sorting_columns: helper.sorting_columns,
            total_byte_size: helper.total_byte_size,
        })
    }
}

impl RowGroupMetaData {
    /// Create a new [`RowGroupMetaData`]
    pub fn _new(
        columns: Vec<ColumnChunkMetaData>,
        num_rows: usize,
        total_byte_size: usize,
    ) -> RowGroupMetaData {
        Self {
            columns: RowGroupColumns::Eager(columns),
            num_rows,
            sorting_columns: None,
            total_byte_size,
        }
    }

    pub fn with_sorting_columns(
        columns: Vec<ColumnChunkMetaData>,
        num_rows: usize,
        sorting_columns: Option<Vec<SortingColumn>>,
        total_byte_size: usize,
    ) -> RowGroupMetaData {
        Self {
            columns: RowGroupColumns::Eager(columns),
            num_rows,
            total_byte_size,
            sorting_columns,
        }
    }

    pub(crate) fn new_lazy(
        state: Arc<LazyFooterState>,
        rg_index: usize,
        num_rows: usize,
        sorting_columns: Option<Vec<SortingColumn>>,
        total_byte_size: usize,
        has_bloom_filter: bool,
        has_page_index: bool,
    ) -> Self {
        Self {
            columns: RowGroupColumns::Lazy {
                state,
                rg_index,
                has_bloom_filter,
                has_page_index,
                slots: OnceLock::new(),
            },
            num_rows,
            sorting_columns,
            total_byte_size,
        }
    }

    /// Returns slice of column chunk metadata.
    ///
    /// For lazily parsed footers, this initializes lightweight per-column stubs once per row
    /// group without deserializing any Thrift `ColumnChunk` until an individual column entry is
    /// inspected.
    pub fn columns(&self) -> &[ColumnChunkMetaData] {
        match &self.columns {
            RowGroupColumns::Eager(cols) => cols,
            RowGroupColumns::Lazy {
                state,
                rg_index,
                slots,
                ..
            } => slots.get_or_init(|| state.build_rg_slots(*rg_index)),
        }
    }

    /// Ensures the column chunk at `col_idx` is parsed and cached, returning it.
    pub fn ensure_column_parsed(&self, col_idx: usize) -> Result<&ColumnChunkMetaData> {
        let cols: &[ColumnChunkMetaData] = match &self.columns {
            RowGroupColumns::Eager(cols) => cols,
            RowGroupColumns::Lazy {
                state,
                rg_index,
                slots,
                ..
            } => {
                if let Some(cols) = slots.get() {
                    cols
                } else {
                    let built = state.try_build_rg_slots(*rg_index)?;
                    let _ = slots.set(built);
                    slots.get().expect("OnceLock initialized immediately above")
                }
            }
        };
        let col = cols.get(col_idx).ok_or_else(|| {
            Error::oos(format!(
                "column index {} out of range (column count: {})",
                col_idx,
                cols.len()
            ))
        })?;
        col.try_ensure_parsed()?;
        Ok(col)
    }

    /// Returns whether `col_idx` in this row group already has its Thrift `ColumnChunk` parsed.
    pub fn is_column_parsed(&self, col_idx: usize) -> bool {
        match &self.columns {
            RowGroupColumns::Eager(cols) => cols.get(col_idx).is_some_and(|c| c.is_parsed()),
            RowGroupColumns::Lazy { slots, .. } => slots
                .get()
                .and_then(|cols| cols.get(col_idx))
                .is_some_and(|c| c.is_parsed()),
        }
    }

    /// Returns how many column chunks in this row group currently have parsed Thrift `ColumnChunk`s.
    pub fn parsed_column_count(&self) -> usize {
        match &self.columns {
            RowGroupColumns::Eager(cols) => cols.iter().filter(|c| c.is_parsed()).count(),
            RowGroupColumns::Lazy { slots, .. } => slots
                .get()
                .map_or(0, |cols| cols.iter().filter(|c| c.is_parsed()).count()),
        }
    }

    /// Returns whether any column chunk in this row group advertises a Bloom filter, in O(1)
    /// without parsing lazy `ColumnChunk`s.
    pub fn has_bloom_filter(&self) -> bool {
        match &self.columns {
            RowGroupColumns::Lazy {
                has_bloom_filter, ..
            } => *has_bloom_filter,
            RowGroupColumns::Eager(cols) => cols
                .iter()
                .any(|c| c.metadata().bloom_filter_offset.is_some()),
        }
    }

    /// Returns whether any column chunk in this row group advertises a Page Index
    /// (`OffsetIndex` or `ColumnIndex`), in O(1) without parsing lazy `ColumnChunk`s.
    pub fn has_page_index(&self) -> bool {
        match &self.columns {
            RowGroupColumns::Lazy { has_page_index, .. } => *has_page_index,
            RowGroupColumns::Eager(cols) => cols.iter().any(|c| {
                let cc = c.column_chunk();
                (cc.offset_index_offset.unwrap_or(0) > 0 && cc.offset_index_length.unwrap_or(0) > 0)
                    || (cc.column_index_offset.unwrap_or(0) > 0
                        && cc.column_index_length.unwrap_or(0) > 0)
            }),
        }
    }

    /// Takes ownership of the column chunk metadata, leaving an empty vec.
    pub fn take_columns(&mut self) -> Vec<ColumnChunkMetaData> {
        let prev = std::mem::replace(&mut self.columns, RowGroupColumns::Eager(Vec::new()));
        match prev {
            RowGroupColumns::Eager(cols) => cols,
            RowGroupColumns::Lazy {
                state,
                rg_index,
                slots,
                ..
            } => slots
                .into_inner()
                .unwrap_or_else(|| state.build_rg_slots(rg_index)),
        }
    }

    /// Number of rows in this row group.
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// If set, specifies a sort ordering of the rows in this RowGroup.
    /// The sorting columns can be a subset of all the columns.
    pub fn sorting_columns(&self) -> &Option<Vec<SortingColumn>> {
        &self.sorting_columns
    }

    /// Total byte size of all uncompressed column data in this row group.
    pub fn total_byte_size(&self) -> usize {
        self.total_byte_size
    }

    /// Total size of all compressed column data in this row group.
    pub fn compressed_size(&self) -> usize {
        self.columns()
            .iter()
            .map(|c| c.compressed_size() as usize)
            .sum::<usize>()
    }

    /// Method to convert from Thrift, sharing `Arc<ColumnDescriptor>` across row groups.
    pub(crate) fn try_from_thrift_shared(
        schema_descr: &SchemaDescriptor,
        descriptors: &[Arc<ColumnDescriptor>],
        rg: RowGroup,
    ) -> Result<RowGroupMetaData> {
        if schema_descr.columns().len() != rg.columns.len() {
            return Err(Error::oos(format!(
                "The number of columns in the row group ({}) must be equal to the number of columns in the schema ({})",
                rg.columns.len(),
                schema_descr.columns().len()
            )));
        }
        let total_byte_size = rg.total_byte_size.try_into()?;
        let num_rows = rg.num_rows.try_into()?;
        let columns = rg
            .columns
            .into_iter()
            .zip(descriptors.iter())
            .map(|(column_chunk, descriptor)| {
                ColumnChunkMetaData::try_from_thrift_shared(Arc::clone(descriptor), column_chunk)
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(RowGroupMetaData {
            columns: RowGroupColumns::Eager(columns),
            num_rows,
            sorting_columns: rg.sorting_columns,
            total_byte_size,
        })
    }

    /// Method to convert to Thrift.
    pub fn into_thrift(mut self) -> RowGroup {
        let columns = self.take_columns();
        let file_offset = columns
            .iter()
            .map(|c| {
                ColumnOffsetsMetadata::from_column_chunk_metadata(c).calc_row_group_file_offset()
            })
            .next()
            .unwrap_or(None);
        let total_compressed_size = Some(
            columns
                .iter()
                .map(|c| c.compressed_size() as usize)
                .sum::<usize>() as i64,
        );
        RowGroup {
            columns: columns.into_iter().map(|v| v.into_thrift()).collect(),
            total_byte_size: self.total_byte_size as i64,
            num_rows: self.num_rows as i64,
            sorting_columns: self.sorting_columns,
            file_offset,
            total_compressed_size,
            ordinal: None,
        }
    }
}
