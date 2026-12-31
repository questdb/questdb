//! Fast slice-based Thrift Compact Protocol reader and lazy-column Parquet footer parser.
//!
//! Standard `parquet2::read::deserialize_metadata` deserializes every `ColumnChunk`,
//! `ColumnMetaData`, `Statistics`, `path_in_schema`, and `ColumnDescriptor` clone across every
//! row group eagerly through byte-at-a-time `std::io::Read`, performing hundreds of thousands of
//! heap allocations on wide multi-row-group files (e.g. 105 columns x 226 row groups).
//!
//! [`deserialize_metadata_lazy`] scans the raw Thrift footer slice in a single zero-allocation
//! pass over the `ColumnChunk` structs:
//! - Eagerly parses `version`, `schema`, `num_rows`, `key_value_metadata`, `created_by`,
//!   `column_orders`, and per-row-group `num_rows` / `total_byte_size` / `sorting_columns`.
//! - Eagerly validates every `ColumnChunk` and `ColumnMetaData` (wire types, required fields,
//!   UTF-8 strings, codec enum, non-negative offsets/sizes, nesting depth cap, and allocation
//!   budget) without heap-allocating any `ColumnChunk` or nested vectors/strings.
//! - Records exact `(start, end)` byte offsets for every `ColumnChunk` in a compact flat `u32`
//!   table and pre-computes per-row-group `has_bloom_filter` / `has_page_index` flags.
//! - Retains the caller-provided [`SharedFooterBytes`] (memory-tracked via `QdbAllocator` in
//!   `qdbr`) so each `(row_group, column)` is parsed on demand via lock-free `OnceLock` and
//!   cached for subsequent queries sharing the same decoder.

use std::fmt;
use std::io;
use std::mem::size_of;
use std::sync::Arc;

use parquet_format_safe::thrift::protocol::{
    ReadThrift, TFieldIdentifier, TInputProtocol, TListIdentifier, TMapIdentifier,
    TMessageIdentifier, TMessageType, TSetIdentifier, TStructIdentifier, TType,
};
use parquet_format_safe::thrift::{Error as ThriftError, ProtocolError, ProtocolErrorKind};
use parquet_format_safe::{
    ColumnChunk, ColumnCryptoMetaData, ColumnMetaData, ColumnOrder as TColumnOrder,
    CompressionCodec, Encoding, EncryptionAlgorithm, KeyValue, PageEncodingStats, PageType,
    SchemaElement, SortingColumn, Statistics as TStatistics, Type as TPhysicalType,
};

use crate::compression::Compression;
use crate::error::{Error, Result};
use crate::metadata::{
    parse_column_orders, ColumnChunkMetaData, ColumnDescriptor, FileMetaData, RowGroupMetaData,
    SchemaDescriptor,
};

const COMPACT_PROTOCOL_ID: u8 = 0x82;
const COMPACT_VERSION: u8 = 0x01;
const COMPACT_VERSION_MASK: u8 = 0x1F;

const COMPACT_STOP: u8 = 0x00;
const COMPACT_BOOL_TRUE: u8 = 0x01;
const COMPACT_BOOL_FALSE: u8 = 0x02;
const COMPACT_I08: u8 = 0x03;
const COMPACT_I16: u8 = 0x04;
const COMPACT_I32: u8 = 0x05;
const COMPACT_I64: u8 = 0x06;
const COMPACT_DOUBLE: u8 = 0x07;
const COMPACT_BINARY: u8 = 0x08;
const COMPACT_LIST: u8 = 0x09;
const COMPACT_SET: u8 = 0x0A;
const COMPACT_MAP: u8 = 0x0B;
const COMPACT_STRUCT: u8 = 0x0C;

/// Maximum Thrift struct/collection nesting depth, matching `parquet-format-safe`'s
/// `MAXIMUM_SKIP_DEPTH`.
const MAX_NESTING_DEPTH: u8 = 64;

/// Upper bound on initial `Vec` pre-reservation for wire-controlled Thrift list counts so a
/// forged count on a padded buffer cannot force an upfront multi-hundred-MiB allocation before
/// elements are validated.
const MAX_INITIAL_LIST_CAP: usize = 1024;

#[inline(always)]
fn try_push<T>(
    vec: &mut Vec<T>,
    val: T,
) -> std::result::Result<(), std::collections::TryReserveError> {
    if vec.len() == vec.capacity() {
        vec.try_reserve(1)?;
    }
    vec.push(val);
    Ok(())
}

/// Shared immutable raw Thrift footer bytes, allowing callers (such as `qdbr`) to back the
/// retained buffer with a custom memory-tracked container (`AcVec<u8>`) without introducing a
/// dependency cycle into `parquet2`.
#[derive(Clone)]
pub struct SharedFooterBytes(Arc<dyn AsRef<[u8]> + Send + Sync>);

impl SharedFooterBytes {
    /// Wraps any `Send + Sync` byte buffer (e.g. a memory-tracked `AcVec<u8>` wrapper).
    pub fn new<B: AsRef<[u8]> + Send + Sync + 'static>(buf: B) -> Self {
        Self(Arc::new(buf))
    }

    /// Wraps a standard `Vec<u8>`.
    pub fn from_vec(buf: Vec<u8>) -> Self {
        Self(Arc::new(buf))
    }

    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        (*self.0).as_ref()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }
}

impl fmt::Debug for SharedFooterBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedFooterBytes")
            .field("len", &self.len())
            .finish()
    }
}

/// Immutable shared state behind lazily parsed `RowGroupMetaData` and `ColumnChunkMetaData`
/// instances belonging to the same Parquet footer.
pub(crate) struct LazyFooterState {
    raw_bytes: SharedFooterBytes,
    col_count: usize,
    /// Flat contiguous `ColumnChunk` byte boundaries: for row group `rg` (when `col_count > 0`),
    /// column `c` occupies `chunk_offsets[rg * (col_count + 1) + c] .. chunk_offsets[rg * (col_count + 1) + c + 1]`.
    chunk_offsets: Vec<u32>,
    descriptors: Vec<Arc<ColumnDescriptor>>,
    max_chunk_budget: usize,
}

impl fmt::Debug for LazyFooterState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LazyFooterState")
            .field("raw_bytes_len", &self.raw_bytes.len())
            .field("col_count", &self.col_count)
            .field("chunk_offsets_len", &self.chunk_offsets.len())
            .finish()
    }
}

impl LazyFooterState {
    #[inline]
    pub(crate) fn col_count(&self) -> usize {
        self.col_count
    }

    #[inline]
    pub(crate) fn descriptor(&self, col_idx: usize) -> &ColumnDescriptor {
        &self.descriptors[col_idx]
    }

    /// Fallibly builds lightweight lazy [`ColumnChunkMetaData`] stubs for every column in
    /// `rg_index` without parsing any Thrift `ColumnChunk` bytes.
    pub(crate) fn try_build_rg_slots(
        self: &Arc<Self>,
        rg_index: usize,
    ) -> Result<Vec<ColumnChunkMetaData>> {
        if self.col_count == 0 {
            return Ok(Vec::new());
        }
        let stride = self.col_count + 1;
        let base = rg_index * stride;
        let offsets = &self.chunk_offsets[base..base + stride];
        let mut slots = Vec::new();
        slots.try_reserve_exact(self.col_count)?;
        for col_idx in 0..self.col_count {
            let start = offsets[col_idx];
            let end = offsets[col_idx + 1];
            slots.push(ColumnChunkMetaData::new_lazy(
                Arc::clone(self),
                col_idx as u32,
                start,
                end,
            ));
        }
        Ok(slots)
    }

    /// Builds lightweight lazy [`ColumnChunkMetaData`] stubs for every column in `rg_index`
    /// without parsing any Thrift `ColumnChunk` bytes.
    pub(crate) fn build_rg_slots(self: &Arc<Self>, rg_index: usize) -> Vec<ColumnChunkMetaData> {
        self.try_build_rg_slots(rg_index)
            .expect("failed to allocate lazy row group column slots")
    }

    /// Deserializes a single `ColumnChunk` from its recorded byte range `[start..end)`.
    pub(crate) fn parse_chunk(&self, start: u32, end: u32) -> Result<ColumnChunk> {
        let raw = self.raw_bytes.as_slice();
        let slice = raw
            .get(start as usize..end as usize)
            .ok_or_else(|| Error::oos("lazy column chunk offset out of bounds"))?;
        parse_column_chunk_slice(slice, self.max_chunk_budget)
    }
}

#[inline]
fn zigzag_decode_u64(from: u64) -> i64 {
    ((from >> 1) ^ (-((from & 1) as i64)) as u64) as i64
}

#[cold]
fn unexpected_eof() -> ThriftError {
    ThriftError::from(io::Error::new(io::ErrorKind::UnexpectedEof, "Reached EOF"))
}

#[cold]
fn invalid_data(msg: impl Into<String>) -> ThriftError {
    ThriftError::Protocol(ProtocolError::new(ProtocolErrorKind::InvalidData, msg))
}

#[cold]
fn size_limit_err() -> ThriftError {
    ThriftError::Protocol(ProtocolError::new(
        ProtocolErrorKind::SizeLimit,
        "The thrift file would allocate more bytes than allowed",
    ))
}

#[cold]
fn depth_limit_err(msg: impl Into<String>) -> ThriftError {
    ThriftError::Protocol(ProtocolError::new(ProtocolErrorKind::DepthLimit, msg))
}

#[inline]
fn u8_to_ttype(b: u8) -> parquet_format_safe::thrift::Result<TType> {
    match b {
        COMPACT_STOP => Ok(TType::Stop),
        COMPACT_I08 => Ok(TType::I08),
        COMPACT_I16 => Ok(TType::I16),
        COMPACT_I32 => Ok(TType::I32),
        COMPACT_I64 => Ok(TType::I64),
        COMPACT_DOUBLE => Ok(TType::Double),
        COMPACT_BINARY => Ok(TType::String),
        COMPACT_LIST => Ok(TType::List),
        COMPACT_SET => Ok(TType::Set),
        COMPACT_MAP => Ok(TType::Map),
        COMPACT_STRUCT => Ok(TType::Struct),
        other => Err(invalid_data(format!("cannot convert {other} into TType"))),
    }
}

#[inline]
fn collection_u8_to_ttype(b: u8) -> parquet_format_safe::thrift::Result<TType> {
    match b {
        COMPACT_BOOL_TRUE => Ok(TType::Bool),
        other => u8_to_ttype(other),
    }
}

/// Fast slice-backed Thrift Compact Protocol reader with stack-allocated field-ID nesting stack,
/// inline varint decoding, strict depth capping, and exact `remaining` budget accounting.
pub(crate) struct CompactSliceReader<'a> {
    data: &'a [u8],
    pos: usize,
    remaining: usize,
    last_field_id: i16,
    field_id_stack: [i16; MAX_NESTING_DEPTH as usize],
    stack_depth: u8,
    pending_bool: Option<bool>,
}

impl<'a> CompactSliceReader<'a> {
    #[inline]
    pub(crate) fn new(data: &'a [u8], max_bytes: usize) -> Self {
        Self {
            data,
            pos: 0,
            remaining: max_bytes,
            last_field_id: 0,
            field_id_stack: [0; MAX_NESTING_DEPTH as usize],
            stack_depth: 0,
            pending_bool: None,
        }
    }

    #[inline(always)]
    fn charge<T>(&mut self, count: usize) -> parquet_format_safe::thrift::Result<()> {
        let bytes = count.saturating_mul(size_of::<T>());
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .ok_or_else(size_limit_err)?;
        Ok(())
    }

    #[inline(always)]
    fn remaining_input(&self) -> usize {
        self.data.len() - self.pos
    }

    #[inline(always)]
    fn bounded_initial_cap(&self, count: usize, min_wire_bytes: usize) -> usize {
        let max_possible = if min_wire_bytes <= 1 {
            self.remaining_input()
        } else {
            self.remaining_input() / min_wire_bytes
        };
        count.min(max_possible).min(MAX_INITIAL_LIST_CAP)
    }

    #[inline(always)]
    fn read_u8(&mut self) -> parquet_format_safe::thrift::Result<u8> {
        let pos = self.pos;
        if pos >= self.data.len() {
            return Err(unexpected_eof());
        }
        self.pos = pos + 1;
        Ok(self.data[pos])
    }

    #[inline(always)]
    fn read_varint_u64(
        &mut self,
        max_bytes: usize,
        last_byte_max: u8,
    ) -> parquet_format_safe::thrift::Result<u64> {
        let data = self.data;
        let mut pos = self.pos;
        let len = data.len();
        if pos >= len {
            return Err(unexpected_eof());
        }
        let b0 = data[pos];
        if b0 < 0x80 {
            self.pos = pos + 1;
            return Ok(b0 as u64);
        }
        pos += 1;
        let mut result: u64 = (b0 & 0x7F) as u64;
        let mut shift = 7u32;
        for step in 1..max_bytes {
            if pos >= len {
                return Err(unexpected_eof());
            }
            let b = data[pos];
            pos += 1;
            if step == max_bytes - 1 && b > last_byte_max {
                return Err(invalid_data("varint overflow"));
            }
            result |= ((b & 0x7F) as u64) << shift;
            if b < 0x80 {
                self.pos = pos;
                return Ok(result);
            }
            shift += 7;
        }
        Err(invalid_data("Unterminated varint"))
    }

    #[inline(always)]
    fn skip_varint(
        &mut self,
        max_bytes: usize,
        last_byte_max: u8,
    ) -> parquet_format_safe::thrift::Result<()> {
        let data = self.data;
        let mut pos = self.pos;
        let len = data.len();
        if pos >= len {
            return Err(unexpected_eof());
        }
        if data[pos] < 0x80 {
            self.pos = pos + 1;
            return Ok(());
        }
        pos += 1;
        for step in 1..max_bytes {
            if pos >= len {
                return Err(unexpected_eof());
            }
            let b = data[pos];
            pos += 1;
            if step == max_bytes - 1 && b > last_byte_max {
                return Err(invalid_data("varint overflow"));
            }
            if b < 0x80 {
                self.pos = pos;
                return Ok(());
            }
        }
        Err(invalid_data("Unterminated varint"))
    }

    #[inline(always)]
    fn read_bytes_exact(&mut self) -> parquet_format_safe::thrift::Result<Vec<u8>> {
        let len = self.read_nonneg_i32_len()? as usize;
        if len > self.remaining_input() {
            return Err(unexpected_eof());
        }
        self.charge::<u8>(len)?;
        let slice = self.read_slice_checked(len)?;
        let mut buf = Vec::new();
        buf.try_reserve_exact(len)?;
        buf.extend_from_slice(slice);
        Ok(buf)
    }

    #[inline(always)]
    fn read_string_exact(&mut self) -> parquet_format_safe::thrift::Result<String> {
        let len = self.read_nonneg_i32_len()? as usize;
        if len > self.remaining_input() {
            return Err(unexpected_eof());
        }
        self.charge::<u8>(len)?;
        let slice = self.read_slice_checked(len)?;
        let s = std::str::from_utf8(slice)
            .map_err(|_| invalid_data("invalid utf-8 sequence in thrift string"))?;
        let mut out = String::new();
        out.try_reserve_exact(s.len())?;
        out.push_str(s);
        Ok(out)
    }

    #[inline(always)]
    fn read_u32_varint(&mut self) -> parquet_format_safe::thrift::Result<u32> {
        // Full 32-bit unsigned varint (5 bytes, top byte holds at most 4 bits: `0x0F`).
        self.read_varint_u64(5, 0x0F).map(|v| v as u32)
    }

    #[inline(always)]
    fn read_nonneg_i32_len(&mut self) -> parquet_format_safe::thrift::Result<u32> {
        // Non-negative `i32` length (`0..=i32::MAX`, 31 bits: top byte holds at most 3 bits `0x07`).
        self.read_varint_u64(5, 0x07).map(|v| v as u32)
    }

    #[inline(always)]
    fn read_i16_raw(&mut self) -> parquet_format_safe::thrift::Result<i16> {
        // 16-bit zigzag varint (3 bytes, top byte holds at most 2 bits: `0x03`).
        self.read_varint_u64(3, 0x03)
            .map(|v| zigzag_decode_u64(v) as i16)
    }

    #[inline(always)]
    fn read_i32_raw(&mut self) -> parquet_format_safe::thrift::Result<i32> {
        // 32-bit zigzag varint (5 bytes, top byte holds at most 4 bits: `0x0F`).
        self.read_varint_u64(5, 0x0F)
            .map(|v| zigzag_decode_u64(v) as i32)
    }

    #[inline(always)]
    fn read_i64_raw(&mut self) -> parquet_format_safe::thrift::Result<i64> {
        // 64-bit zigzag varint (10 bytes, top byte holds at most 1 bit: `0x01`).
        self.read_varint_u64(10, 0x01).map(zigzag_decode_u64)
    }

    #[inline(always)]
    fn read_slice_checked(&mut self, len: usize) -> parquet_format_safe::thrift::Result<&'a [u8]> {
        let end = self.pos.checked_add(len).ok_or_else(unexpected_eof)?;
        if end > self.data.len() {
            return Err(unexpected_eof());
        }
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    #[inline(always)]
    fn skip_bytes_checked(&mut self) -> parquet_format_safe::thrift::Result<()> {
        let len = self.read_nonneg_i32_len()? as usize;
        if len > self.remaining_input() {
            return Err(unexpected_eof());
        }
        self.charge::<u8>(len)?;
        let _ = self.read_slice_checked(len)?;
        Ok(())
    }

    #[inline(always)]
    fn validate_utf8_string_checked(&mut self) -> parquet_format_safe::thrift::Result<()> {
        let len = self.read_nonneg_i32_len()? as usize;
        if len > self.remaining_input() {
            return Err(unexpected_eof());
        }
        self.charge::<u8>(len)?;
        let slice = self.read_slice_checked(len)?;
        if !slice.is_ascii() {
            std::str::from_utf8(slice).map_err(|e| invalid_data(format!("invalid utf-8: {e}")))?;
        }
        Ok(())
    }

    #[inline(always)]
    fn read_raw_field_header(
        &mut self,
        last_field_id: &mut i16,
    ) -> parquet_format_safe::thrift::Result<(i16, u8)> {
        let byte = self.read_u8()?;
        let field_type = byte & 0x0F;
        if field_type == COMPACT_STOP {
            return Ok((0, COMPACT_STOP));
        }
        let delta = (byte >> 4) & 0x0F;
        if delta != 0 {
            *last_field_id = last_field_id
                .checked_add(delta as i16)
                .ok_or_else(|| depth_limit_err(""))?;
        } else {
            *last_field_id = self.read_i16_raw()?;
        }
        Ok((*last_field_id, field_type))
    }

    #[inline(always)]
    fn read_raw_list_header(&mut self) -> parquet_format_safe::thrift::Result<(u8, u32)> {
        let header = self.read_u8()?;
        let elem_type = header & 0x0F;
        let possible_count = (header >> 4) & 0x0F;
        let count = if possible_count != 0x0F {
            possible_count as u32
        } else {
            self.read_nonneg_i32_len()?
        };
        if count as usize > self.remaining_input() {
            return Err(unexpected_eof());
        }
        self.charge::<usize>(count as usize)?;
        Ok((elem_type, count))
    }

    /// Skips a struct field value (where `COMPACT_BOOL_TRUE`/`COMPACT_BOOL_FALSE` occupy 0 bytes)
    /// without heap allocation, enforcing `depth` and `remaining` limits.
    #[cold]
    #[inline(never)]
    fn skip_raw_field(
        &mut self,
        field_type: u8,
        depth: u8,
    ) -> parquet_format_safe::thrift::Result<()> {
        if depth == 0 {
            return Err(depth_limit_err("thrift nesting depth exceeded"));
        }
        match field_type {
            COMPACT_BOOL_TRUE | COMPACT_BOOL_FALSE => Ok(()),
            COMPACT_I08 => {
                let _ = self.read_u8()?;
                Ok(())
            }
            COMPACT_I16 => self.skip_varint(3, 0x03),
            COMPACT_I32 => self.skip_varint(5, 0x0F),
            COMPACT_I64 => self.skip_varint(10, 0x01),
            COMPACT_DOUBLE => {
                let _ = self.read_slice_checked(8)?;
                Ok(())
            }
            COMPACT_BINARY => self.skip_bytes_checked(),
            COMPACT_LIST | COMPACT_SET => {
                let (elem_type, count) = self.read_raw_list_header()?;
                // Validate element type even for 0-element lists, matching `collection_u8_to_type`.
                let _ = collection_u8_to_ttype(elem_type)?;
                for _ in 0..count {
                    self.skip_raw_collection_elem(elem_type, depth - 1)?;
                }
                Ok(())
            }
            COMPACT_MAP => {
                let count = self.read_nonneg_i32_len()?;
                if count > 0 {
                    let types = self.read_u8()?;
                    let key_type = (types >> 4) & 0x0F;
                    let val_type = types & 0x0F;
                    let _ = collection_u8_to_ttype(key_type)?;
                    let _ = collection_u8_to_ttype(val_type)?;
                    if (count as usize).saturating_mul(2) > self.remaining_input() {
                        return Err(unexpected_eof());
                    }
                    self.charge::<usize>(count as usize)?;
                    for _ in 0..count {
                        self.skip_raw_collection_elem(key_type, depth - 1)?;
                        self.skip_raw_collection_elem(val_type, depth - 1)?;
                    }
                }
                Ok(())
            }
            COMPACT_STRUCT => self.skip_raw_struct(depth - 1),
            other => Err(invalid_data(format!("cannot convert {other} into TType"))),
        }
    }

    /// Skips a collection (list/set/map) element where `COMPACT_BOOL_TRUE` (0x01) represents
    /// `TType::Bool` and occupies 1 byte (`0x01` or `0x02`).
    #[cold]
    #[inline(never)]
    fn skip_raw_collection_elem(
        &mut self,
        elem_type: u8,
        depth: u8,
    ) -> parquet_format_safe::thrift::Result<()> {
        if depth == 0 {
            return Err(depth_limit_err("thrift nesting depth exceeded"));
        }
        if elem_type == COMPACT_BOOL_TRUE {
            let b = self.read_u8()?;
            return match b {
                COMPACT_BOOL_TRUE | COMPACT_BOOL_FALSE => Ok(()),
                other => Err(invalid_data(format!("cannot convert {other} into bool"))),
            };
        }
        self.skip_raw_field(elem_type, depth)
    }

    #[cold]
    #[inline(never)]
    fn skip_raw_struct(&mut self, depth: u8) -> parquet_format_safe::thrift::Result<()> {
        if depth == 0 {
            return Err(depth_limit_err("thrift struct nesting depth exceeded"));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        loop {
            let (_, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                return Ok(());
            }
            self.skip_raw_field(field_type, depth)?;
        }
    }

    fn read_list_set_begin(&mut self) -> parquet_format_safe::thrift::Result<(TType, u32)> {
        self.pending_bool = None;
        let header = self.read_u8()?;
        let element_type = collection_u8_to_ttype(header & 0x0F)?;
        let possible_count = (header & 0xF0) >> 4;
        let element_count = if possible_count != 15 {
            possible_count.into()
        } else {
            self.read_nonneg_i32_len()?
        };
        if element_count as usize > self.remaining_input() {
            return Err(unexpected_eof());
        }
        self.charge::<usize>(element_count as usize)?;
        Ok((element_type, element_count))
    }

    /// Reads `list<P>` using fallible `try_reserve` and delegates each element to `ReadThrift`.
    fn read_thrift_list<P: ReadThrift>(&mut self) -> parquet_format_safe::thrift::Result<Vec<P>> {
        TInputProtocol::read_list(self)
    }
}

impl TInputProtocol for CompactSliceReader<'_> {
    fn read_message_begin(&mut self) -> parquet_format_safe::thrift::Result<TMessageIdentifier> {
        let compact_id = self.read_u8()?;
        if compact_id != COMPACT_PROTOCOL_ID {
            return Err(ThriftError::Protocol(ProtocolError::new(
                ProtocolErrorKind::BadVersion,
                format!("invalid compact protocol header {compact_id:?}"),
            )));
        }
        let type_and_byte = self.read_u8()?;
        let received_version = type_and_byte & COMPACT_VERSION_MASK;
        if received_version != COMPACT_VERSION {
            return Err(ThriftError::Protocol(ProtocolError::new(
                ProtocolErrorKind::BadVersion,
                format!("cannot process compact protocol version {received_version:?}"),
            )));
        }
        let message_type: TMessageType = TMessageType::try_from(type_and_byte >> 5)?;
        let sequence_number = self.read_u32_varint()?;
        let service_call_name = self.read_string()?;
        self.last_field_id = 0;
        Ok(TMessageIdentifier::new(
            service_call_name,
            message_type,
            sequence_number,
        ))
    }

    fn read_message_end(&mut self) -> parquet_format_safe::thrift::Result<()> {
        Ok(())
    }

    #[inline(always)]
    fn read_struct_begin(
        &mut self,
    ) -> parquet_format_safe::thrift::Result<Option<TStructIdentifier>> {
        self.pending_bool = None;
        if self.stack_depth as usize >= self.field_id_stack.len() {
            return Err(depth_limit_err("thrift struct nesting depth exceeded"));
        }
        self.charge::<i16>(1)?;
        self.field_id_stack[self.stack_depth as usize] = self.last_field_id;
        self.stack_depth += 1;
        self.last_field_id = 0;
        Ok(None)
    }

    #[inline(always)]
    fn read_struct_end(&mut self) -> parquet_format_safe::thrift::Result<()> {
        if self.stack_depth == 0 {
            return Err(invalid_data("unbalanced read_struct_end"));
        }
        self.stack_depth -= 1;
        self.last_field_id = self.field_id_stack[self.stack_depth as usize];
        Ok(())
    }

    #[inline(always)]
    fn read_field_begin(&mut self) -> parquet_format_safe::thrift::Result<TFieldIdentifier> {
        let byte = self.read_u8()?;
        let field_delta = (byte & 0xF0) >> 4;
        let field_type = match byte & 0x0F {
            COMPACT_BOOL_TRUE => {
                self.pending_bool = Some(true);
                TType::Bool
            }
            COMPACT_BOOL_FALSE => {
                self.pending_bool = Some(false);
                TType::Bool
            }
            other => {
                self.pending_bool = None;
                u8_to_ttype(other)?
            }
        };
        if field_type == TType::Stop {
            return Ok(
                TFieldIdentifier::new::<Option<String>, String, Option<i16>>(
                    None,
                    TType::Stop,
                    None,
                ),
            );
        }
        if field_delta != 0 {
            self.last_field_id = self
                .last_field_id
                .checked_add(field_delta as i16)
                .ok_or_else(|| depth_limit_err(""))?;
        } else {
            self.last_field_id = self.read_i16_raw()?;
        }
        Ok(TFieldIdentifier {
            name: None,
            field_type,
            id: Some(self.last_field_id),
        })
    }

    #[inline(always)]
    fn read_field_end(&mut self) -> parquet_format_safe::thrift::Result<()> {
        Ok(())
    }

    #[inline(always)]
    fn read_bool(&mut self) -> parquet_format_safe::thrift::Result<bool> {
        if let Some(b) = self.pending_bool.take() {
            return Ok(b);
        }
        match self.read_u8()? {
            COMPACT_BOOL_TRUE => Ok(true),
            COMPACT_BOOL_FALSE => Ok(false),
            other => Err(invalid_data(format!("cannot convert {other} into bool"))),
        }
    }

    #[inline]
    fn read_bytes(&mut self) -> parquet_format_safe::thrift::Result<Vec<u8>> {
        self.read_bytes_exact()
    }

    #[inline(always)]
    fn read_i8(&mut self) -> parquet_format_safe::thrift::Result<i8> {
        self.read_u8().map(|b| b as i8)
    }

    #[inline(always)]
    fn read_i16(&mut self) -> parquet_format_safe::thrift::Result<i16> {
        self.read_i16_raw()
    }

    #[inline(always)]
    fn read_i32(&mut self) -> parquet_format_safe::thrift::Result<i32> {
        self.read_i32_raw()
    }

    #[inline(always)]
    fn read_i64(&mut self) -> parquet_format_safe::thrift::Result<i64> {
        self.read_i64_raw()
    }

    #[inline(always)]
    fn read_double(&mut self) -> parquet_format_safe::thrift::Result<f64> {
        let slice = self.read_slice_checked(8)?;
        Ok(f64::from_le_bytes(slice.try_into().unwrap()))
    }

    #[inline]
    fn read_string(&mut self) -> parquet_format_safe::thrift::Result<String> {
        self.read_string_exact()
    }

    #[inline(always)]
    fn read_list_begin(&mut self) -> parquet_format_safe::thrift::Result<TListIdentifier> {
        let (element_type, element_count) = self.read_list_set_begin()?;
        Ok(TListIdentifier::new(element_type, element_count))
    }

    #[inline(always)]
    fn read_list_end(&mut self) -> parquet_format_safe::thrift::Result<()> {
        Ok(())
    }

    #[inline(always)]
    fn read_set_begin(&mut self) -> parquet_format_safe::thrift::Result<TSetIdentifier> {
        let (element_type, element_count) = self.read_list_set_begin()?;
        Ok(TSetIdentifier::new(element_type, element_count))
    }

    #[inline(always)]
    fn read_set_end(&mut self) -> parquet_format_safe::thrift::Result<()> {
        Ok(())
    }

    #[inline(always)]
    fn read_map_begin(&mut self) -> parquet_format_safe::thrift::Result<TMapIdentifier> {
        self.pending_bool = None;
        let element_count = self.read_nonneg_i32_len()?;
        if element_count == 0 {
            Ok(TMapIdentifier::new(None, None, 0))
        } else {
            let type_header = self.read_u8()?;
            let key_type = collection_u8_to_ttype((type_header & 0xF0) >> 4)?;
            let val_type = collection_u8_to_ttype(type_header & 0x0F)?;
            if (element_count as usize).saturating_mul(2) > self.remaining_input() {
                return Err(unexpected_eof());
            }
            self.charge::<usize>(element_count as usize)?;
            Ok(TMapIdentifier::new(key_type, val_type, element_count))
        }
    }

    #[inline(always)]
    fn read_map_end(&mut self) -> parquet_format_safe::thrift::Result<()> {
        Ok(())
    }

    /// Zero-allocation Thrift field skip matching Compact Protocol wire rules.
    fn skip_till_depth(
        &mut self,
        field_type: TType,
        depth: i8,
    ) -> parquet_format_safe::thrift::Result<()> {
        if depth <= 0 {
            return Err(depth_limit_err(format!("cannot parse past {field_type:?}")));
        }
        match field_type {
            TType::Bool => self.read_bool().map(|_| ()),
            TType::I08 => self.read_u8().map(|_| ()),
            TType::I16 => self.read_i16_raw().map(|_| ()),
            TType::I32 => self.read_i32_raw().map(|_| ()),
            TType::I64 => self.read_i64_raw().map(|_| ()),
            TType::Double => self.read_slice_checked(8).map(|_| ()),
            TType::String => self.skip_bytes_checked(),
            TType::Struct => {
                self.read_struct_begin()?;
                loop {
                    let field_ident = self.read_field_begin()?;
                    if field_ident.field_type == TType::Stop {
                        break;
                    }
                    self.skip_till_depth(field_ident.field_type, depth - 1)?;
                }
                self.read_struct_end()
            }
            TType::List => {
                let list_ident = self.read_list_begin()?;
                for _ in 0..list_ident.size {
                    self.skip_till_depth(list_ident.element_type, depth - 1)?;
                }
                self.read_list_end()
            }
            TType::Set => {
                let set_ident = self.read_set_begin()?;
                for _ in 0..set_ident.size {
                    self.skip_till_depth(set_ident.element_type, depth - 1)?;
                }
                self.read_set_end()
            }
            TType::Map => {
                let map_ident = self.read_map_begin()?;
                for _ in 0..map_ident.size {
                    let key_type = map_ident
                        .key_type
                        .ok_or_else(|| invalid_data("non-zero map missing key type"))?;
                    let val_type = map_ident
                        .value_type
                        .ok_or_else(|| invalid_data("non-zero map missing value type"))?;
                    self.skip_till_depth(key_type, depth - 1)?;
                    self.skip_till_depth(val_type, depth - 1)?;
                }
                self.read_map_end()
            }
            other => Err(ThriftError::Protocol(ProtocolError::new(
                ProtocolErrorKind::Unknown,
                format!("cannot skip field type {other:?}"),
            ))),
        }
    }

    fn read_list<P: ReadThrift>(&mut self) -> parquet_format_safe::thrift::Result<Vec<P>> {
        let list_ident = self.read_list_begin()?;
        let count = list_ident.size as usize;
        let mut val: Vec<P> = Vec::new();
        val.try_reserve(self.bounded_initial_cap(count, 1))?;
        for _ in 0..count {
            try_push(&mut val, P::read_from_in_protocol(self)?)?;
        }
        self.read_list_end()?;
        Ok(val)
    }

    #[inline(always)]
    fn read_byte(&mut self) -> parquet_format_safe::thrift::Result<u8> {
        self.read_u8()
    }
}

/// Validates wire type match for known Thrift fields inside our zero-allocation scanner.
#[inline(always)]
fn expect_type(actual: u8, expected: u8) -> Result<()> {
    if actual == expected {
        Ok(())
    } else {
        Err(Error::oos(format!(
            "unexpected thrift wire type {actual}, expected {expected}"
        )))
    }
}

/// Raw Parquet Thrift `ColumnChunk` Page Index byte locations extracted during Pass-1 footer scan.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PageIndexLocation {
    pub offset_index_offset: i64,
    pub offset_index_length: i32,
    pub column_index_offset: i64,
    pub column_index_length: i32,
}

/// Optional Pass-1 receiver for `(row_group, column)` [`PageIndexLocation`]s collected while
/// [`deserialize_metadata_lazy_with_page_index`] scans `ColumnChunk` structs, eliminating any
/// second Thrift footer pass.
pub trait PageIndexSink {
    /// Resets any previously collected entries (called when field 4 `row_groups` starts).
    fn clear(&mut self);
    /// Returns a checkpoint length before scanning a `RowGroup`'s `columns` list.
    fn mark(&self) -> usize;
    /// Truncates back to `mark` if a duplicate `RowGroup.columns` field overwrites an earlier list.
    fn truncate(&mut self, mark: usize);
    /// Provides a hostile-input-bounded estimate of the total chunk count (`rg_count * col_count`).
    fn hint_total_chunks(&mut self, total: usize);
    /// Appends one `ColumnChunk`'s page index location in row-major `(rg, col)` order.
    fn push(&mut self, loc: PageIndexLocation);
}

struct NoopPageIndexSink;

impl PageIndexSink for NoopPageIndexSink {
    #[inline(always)]
    fn clear(&mut self) {}
    #[inline(always)]
    fn mark(&self) -> usize {
        0
    }
    #[inline(always)]
    fn truncate(&mut self, _mark: usize) {}
    #[inline(always)]
    fn hint_total_chunks(&mut self, _total: usize) {}
    #[inline(always)]
    fn push(&mut self, _loc: PageIndexLocation) {}
}

struct ChunkScanFlags {
    has_page_index: bool,
    has_bloom_filter: bool,
    page_index_loc: PageIndexLocation,
}

struct ScannedRowGroup {
    total_byte_size: i64,
    num_rows: i64,
    sorting_columns: Option<Vec<SortingColumn>>,
    col_count: usize,
    has_bloom_filter: bool,
    has_page_index: bool,
}

impl CompactSliceReader<'_> {
    #[cold]
    #[inline(never)]
    fn scan_key_value(&mut self, depth: u8) -> Result<()> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err("KeyValue nesting depth")));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        let mut has_key = false;
        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    self.validate_utf8_string_checked()?;
                    has_key = true;
                }
                2 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    self.validate_utf8_string_checked()?;
                }
                _ => self.skip_raw_field(field_type, depth - 1)?,
            }
        }
        if !has_key {
            return Err(Error::oos("missing required field KeyValue.key"));
        }
        Ok(())
    }

    #[inline(always)]
    fn scan_page_encoding_stats(&mut self, depth: u8) -> Result<()> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err(
                "PageEncodingStats nesting depth",
            )));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        let mut required_mask: u8 = 0;
        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    expect_type(field_type, COMPACT_I32)?;
                    self.skip_varint(5, 0x0F)?;
                    required_mask |= 1 << 0;
                }
                2 => {
                    expect_type(field_type, COMPACT_I32)?;
                    self.skip_varint(5, 0x0F)?;
                    required_mask |= 1 << 1;
                }
                3 => {
                    expect_type(field_type, COMPACT_I32)?;
                    self.skip_varint(5, 0x0F)?;
                    required_mask |= 1 << 2;
                }
                _ => self.skip_raw_field(field_type, depth - 1)?,
            }
        }
        if required_mask != 0b111 {
            return Err(Error::oos("missing required field in PageEncodingStats"));
        }
        Ok(())
    }

    #[inline(always)]
    fn scan_statistics(&mut self, depth: u8) -> Result<()> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err("Statistics nesting depth")));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 | 2 | 5 | 6 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    self.skip_bytes_checked()?;
                }
                3 | 4 => {
                    expect_type(field_type, COMPACT_I64)?;
                    self.skip_varint(10, 0x01)?;
                }
                7 | 8 => {
                    if field_type != COMPACT_BOOL_TRUE && field_type != COMPACT_BOOL_FALSE {
                        return Err(Error::oos(
                            "unexpected thrift wire type for Statistics bool",
                        ));
                    }
                }
                _ => self.skip_raw_field(field_type, depth - 1)?,
            }
        }
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn scan_column_crypto_metadata(&mut self, depth: u8) -> Result<()> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err(
                "ColumnCryptoMetaData nesting depth",
            )));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        let mut received_field_count = 0usize;
        let mut has_known_variant = false;
        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    // EncryptionWithFooterKey: empty struct (skip unknown fields)
                    expect_type(field_type, COMPACT_STRUCT)?;
                    self.skip_raw_struct(depth - 1)?;
                    has_known_variant = true;
                    received_field_count += 1;
                }
                2 => {
                    // EncryptionWithColumnKey: required 1 path_in_schema: list<string>, optional 2 key_metadata: bytes
                    expect_type(field_type, COMPACT_STRUCT)?;
                    self.scan_encryption_with_column_key(depth - 1)?;
                    has_known_variant = true;
                    received_field_count += 1;
                }
                _ => {
                    self.skip_raw_field(field_type, depth - 1)?;
                    received_field_count += 1;
                }
            }
        }
        if received_field_count != 1 || !has_known_variant {
            return Err(Error::oos("invalid ColumnCryptoMetaData union"));
        }
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn scan_encryption_with_column_key(&mut self, depth: u8) -> Result<()> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err(
                "EncryptionWithColumnKey nesting depth",
            )));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        let mut has_path = false;
        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let (elem_type, count) = self.read_raw_list_header()?;
                    let _ = collection_u8_to_ttype(elem_type)?;
                    if count > 0 {
                        expect_type(elem_type, COMPACT_BINARY)?;
                    }
                    for _ in 0..count {
                        self.validate_utf8_string_checked()?;
                    }
                    has_path = true;
                }
                2 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    self.skip_bytes_checked()?;
                }
                _ => self.skip_raw_field(field_type, depth - 1)?,
            }
        }
        if !has_path {
            return Err(Error::oos(
                "missing required field EncryptionWithColumnKey.path_in_schema",
            ));
        }
        Ok(())
    }

    /// Validates a `ColumnMetaData` Thrift struct with zero heap allocations and returns whether
    /// `bloom_filter_offset` (field 14) is present.
    #[inline(always)]
    fn scan_column_metadata(&mut self, depth: u8) -> Result<bool> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err("ColumnMetaData nesting depth")));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        let mut required_mask: u8 = 0;
        let mut codec_raw: i32 = 0;
        let mut total_compressed_size: i64 = 0;
        let mut data_page_offset: i64 = 0;
        let mut dictionary_page_offset: Option<i64> = None;
        let mut has_bloom_filter = false;

        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    expect_type(field_type, COMPACT_I32)?;
                    self.skip_varint(5, 0x0F)?;
                    required_mask |= 1 << 0;
                }
                2 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let (elem_type, count) = self.read_raw_list_header()?;
                    let _ = collection_u8_to_ttype(elem_type)?;
                    if count > 0 {
                        expect_type(elem_type, COMPACT_I32)?;
                    }
                    for _ in 0..count {
                        self.skip_varint(5, 0x0F)?;
                    }
                    required_mask |= 1 << 1;
                }
                3 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let (elem_type, count) = self.read_raw_list_header()?;
                    let _ = collection_u8_to_ttype(elem_type)?;
                    if count > 0 {
                        expect_type(elem_type, COMPACT_BINARY)?;
                    }
                    for _ in 0..count {
                        self.validate_utf8_string_checked()?;
                    }
                    required_mask |= 1 << 2;
                }
                4 => {
                    expect_type(field_type, COMPACT_I32)?;
                    codec_raw = self.read_i32_raw()?;
                    required_mask |= 1 << 3;
                }
                5 => {
                    expect_type(field_type, COMPACT_I64)?;
                    self.skip_varint(10, 0x01)?;
                    required_mask |= 1 << 4;
                }
                6 => {
                    expect_type(field_type, COMPACT_I64)?;
                    self.skip_varint(10, 0x01)?;
                    required_mask |= 1 << 5;
                }
                7 => {
                    expect_type(field_type, COMPACT_I64)?;
                    total_compressed_size = self.read_i64_raw()?;
                    required_mask |= 1 << 6;
                }
                8 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let (elem_type, count) = self.read_raw_list_header()?;
                    let _ = collection_u8_to_ttype(elem_type)?;
                    if count > 0 {
                        expect_type(elem_type, COMPACT_STRUCT)?;
                    }
                    for _ in 0..count {
                        self.scan_key_value(depth - 1)?;
                    }
                }
                9 => {
                    expect_type(field_type, COMPACT_I64)?;
                    data_page_offset = self.read_i64_raw()?;
                    required_mask |= 1 << 7;
                }
                10 => {
                    expect_type(field_type, COMPACT_I64)?;
                    self.skip_varint(10, 0x01)?;
                }
                11 => {
                    expect_type(field_type, COMPACT_I64)?;
                    dictionary_page_offset = Some(self.read_i64_raw()?);
                }
                12 => {
                    expect_type(field_type, COMPACT_STRUCT)?;
                    self.scan_statistics(depth - 1)?;
                }
                13 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let (elem_type, count) = self.read_raw_list_header()?;
                    let _ = collection_u8_to_ttype(elem_type)?;
                    if count > 0 {
                        expect_type(elem_type, COMPACT_STRUCT)?;
                    }
                    for _ in 0..count {
                        self.scan_page_encoding_stats(depth - 1)?;
                    }
                }
                14 => {
                    expect_type(field_type, COMPACT_I64)?;
                    self.skip_varint(10, 0x01)?;
                    has_bloom_filter = true;
                }
                15 => {
                    expect_type(field_type, COMPACT_I32)?;
                    self.skip_varint(5, 0x0F)?;
                }
                _ => self.skip_raw_field(field_type, depth - 1)?,
            }
        }

        if required_mask != 0xFF {
            return Err(Error::oos("missing required field in ColumnMetaData"));
        }
        // Mirror `ColumnChunkMetaData::try_from_thrift` validation upfront so lazy access never
        // encounters invalid metadata.
        let _: u64 = total_compressed_size.try_into()?;
        if let Some(offset) = dictionary_page_offset {
            let _: u64 = offset.try_into()?;
        }
        let _: u64 = data_page_offset.try_into()?;
        let _: Compression = CompressionCodec::from(codec_raw).try_into()?;
        Ok(has_bloom_filter)
    }

    /// Validates a `ColumnChunk` Thrift struct with zero heap allocations and extracts page-index
    /// and Bloom-filter presence flags.
    #[inline(always)]
    fn scan_column_chunk(&mut self, depth: u8) -> Result<ChunkScanFlags> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err("ColumnChunk nesting depth")));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        let mut has_file_offset = false;
        let mut has_meta_data = false;
        let mut has_bloom_filter = false;
        let mut offset_index_offset: i64 = 0;
        let mut offset_index_length: i32 = 0;
        let mut column_index_offset: i64 = 0;
        let mut column_index_length: i32 = 0;

        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    self.validate_utf8_string_checked()?;
                }
                2 => {
                    expect_type(field_type, COMPACT_I64)?;
                    self.skip_varint(10, 0x01)?;
                    has_file_offset = true;
                }
                3 => {
                    expect_type(field_type, COMPACT_STRUCT)?;
                    has_bloom_filter = self.scan_column_metadata(depth - 1)?;
                    has_meta_data = true;
                }
                4 => {
                    expect_type(field_type, COMPACT_I64)?;
                    offset_index_offset = self.read_i64_raw()?;
                }
                5 => {
                    expect_type(field_type, COMPACT_I32)?;
                    offset_index_length = self.read_i32_raw()?;
                }
                6 => {
                    expect_type(field_type, COMPACT_I64)?;
                    column_index_offset = self.read_i64_raw()?;
                }
                7 => {
                    expect_type(field_type, COMPACT_I32)?;
                    column_index_length = self.read_i32_raw()?;
                }
                8 => {
                    expect_type(field_type, COMPACT_STRUCT)?;
                    self.scan_column_crypto_metadata(depth - 1)?;
                }
                9 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    self.skip_bytes_checked()?;
                }
                _ => self.skip_raw_field(field_type, depth - 1)?,
            }
        }

        if !has_file_offset {
            return Err(Error::oos("missing required field ColumnChunk.file_offset"));
        }
        if !has_meta_data {
            return Err(Error::oos("Column chunk requires metdata"));
        }
        let has_page_index = (offset_index_offset > 0 && offset_index_length > 0)
            || (column_index_offset > 0 && column_index_length > 0);
        Ok(ChunkScanFlags {
            has_page_index,
            has_bloom_filter,
            page_index_loc: PageIndexLocation {
                offset_index_offset,
                offset_index_length,
                column_index_offset,
                column_index_length,
            },
        })
    }

    /// Scans a `RowGroup` struct: validates and records byte boundaries for every `ColumnChunk`
    /// into `chunk_offsets` without allocating any `ColumnChunk`s, while parsing `total_byte_size`,
    /// `num_rows`, and `sorting_columns`.
    fn scan_row_group<S: PageIndexSink>(
        &mut self,
        chunk_offsets: &mut Vec<u32>,
        page_index_sink: &mut S,
        rg_count_hint: usize,
        depth: u8,
    ) -> Result<ScannedRowGroup> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err("RowGroup nesting depth")));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        let offsets_mark = chunk_offsets.len();
        let page_index_mark = page_index_sink.mark();
        let mut col_count: Option<usize> = None;
        let mut total_byte_size: Option<i64> = None;
        let mut num_rows: Option<i64> = None;
        let mut sorting_columns: Option<Vec<SortingColumn>> = None;
        let mut has_bloom_filter = false;
        let mut has_page_index = false;

        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let (elem_type, count) = self.read_raw_list_header()?;
                    let _ = collection_u8_to_ttype(elem_type)?;
                    if count > 0 {
                        expect_type(elem_type, COMPACT_STRUCT)?;
                    }
                    // Handle duplicate field 1 in malformed/non-canonical Thrift by overwriting.
                    chunk_offsets.truncate(offsets_mark);
                    page_index_sink.truncate(page_index_mark);
                    has_bloom_filter = false;
                    has_page_index = false;
                    let count_usize = count as usize;
                    if count_usize > 0 {
                        let _ = count_usize
                            .checked_add(1)
                            .ok_or_else(|| Error::oos("row group column count overflow"))?;
                        let init_cap = self.bounded_initial_cap(count_usize, 8).saturating_add(1);
                        chunk_offsets.try_reserve(init_cap)?;
                        if page_index_mark == 0 {
                            // Bound total hint by physical wire minimum (>= 21 bytes/ColumnChunk)
                            // so a forged rg_count/col_count can never trigger huge upfront malloc.
                            let max_possible = self.remaining_input() / 21;
                            let hint = rg_count_hint.saturating_mul(count_usize).min(max_possible);
                            page_index_sink.hint_total_chunks(hint);
                        }
                        for _ in 0..count_usize {
                            let start = u32::try_from(self.pos)
                                .map_err(|_| Error::oos("footer exceeds 4 GiB offset limit"))?;
                            try_push(chunk_offsets, start)?;
                            let flags = self.scan_column_chunk(depth - 1)?;
                            has_bloom_filter |= flags.has_bloom_filter;
                            has_page_index |= flags.has_page_index;
                            page_index_sink.push(flags.page_index_loc);
                        }
                        let end = u32::try_from(self.pos)
                            .map_err(|_| Error::oos("footer exceeds 4 GiB offset limit"))?;
                        try_push(chunk_offsets, end)?;
                    }
                    col_count = Some(count_usize);
                }
                2 => {
                    expect_type(field_type, COMPACT_I64)?;
                    total_byte_size = Some(self.read_i64_raw()?);
                }
                3 => {
                    expect_type(field_type, COMPACT_I64)?;
                    num_rows = Some(self.read_i64_raw()?);
                }
                4 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let saved = self.last_field_id;
                    self.last_field_id = 0;
                    let parsed = self.read_thrift_list::<SortingColumn>()?;
                    self.last_field_id = saved;
                    sorting_columns = Some(parsed);
                }
                5 => {
                    expect_type(field_type, COMPACT_I64)?;
                    let _ = self.read_i64_raw()?;
                }
                6 => {
                    expect_type(field_type, COMPACT_I64)?;
                    let _ = self.read_i64_raw()?;
                }
                7 => {
                    expect_type(field_type, COMPACT_I16)?;
                    let _ = self.read_i16_raw()?;
                }
                _ => self.skip_raw_field(field_type, depth - 1)?,
            }
        }

        let col_count =
            col_count.ok_or_else(|| Error::oos("missing required field RowGroup.columns"))?;
        let total_byte_size = total_byte_size
            .ok_or_else(|| Error::oos("missing required field RowGroup.total_byte_size"))?;
        let num_rows =
            num_rows.ok_or_else(|| Error::oos("missing required field RowGroup.num_rows"))?;

        Ok(ScannedRowGroup {
            total_byte_size,
            num_rows,
            sorting_columns,
            col_count,
            has_bloom_filter,
            has_page_index,
        })
    }

    #[cold]
    #[inline(never)]
    fn parse_key_value_fast(&mut self, depth: u8) -> Result<KeyValue> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err("KeyValue nesting depth")));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        let mut key: Option<String> = None;
        let mut value: Option<String> = None;
        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    key = Some(self.read_string_exact()?);
                }
                2 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    value = Some(self.read_string_exact()?);
                }
                _ => self.skip_raw_field(field_type, depth - 1)?,
            }
        }
        let key = key.ok_or_else(|| Error::oos("missing required field KeyValue.key"))?;
        Ok(KeyValue { key, value })
    }

    #[inline(always)]
    fn parse_page_encoding_stats_fast(&mut self, depth: u8) -> Result<PageEncodingStats> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err(
                "PageEncodingStats nesting depth",
            )));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        let mut page_type: Option<PageType> = None;
        let mut encoding: Option<Encoding> = None;
        let mut count: Option<i32> = None;
        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    expect_type(field_type, COMPACT_I32)?;
                    page_type = Some(PageType::from(self.read_i32_raw()?));
                }
                2 => {
                    expect_type(field_type, COMPACT_I32)?;
                    encoding = Some(Encoding::from(self.read_i32_raw()?));
                }
                3 => {
                    expect_type(field_type, COMPACT_I32)?;
                    count = Some(self.read_i32_raw()?);
                }
                _ => self.skip_raw_field(field_type, depth - 1)?,
            }
        }
        Ok(PageEncodingStats {
            page_type: page_type
                .ok_or_else(|| Error::oos("missing required field PageEncodingStats.page_type"))?,
            encoding: encoding
                .ok_or_else(|| Error::oos("missing required field PageEncodingStats.encoding"))?,
            count: count
                .ok_or_else(|| Error::oos("missing required field PageEncodingStats.count"))?,
        })
    }

    #[inline(always)]
    fn parse_statistics_fast(&mut self, depth: u8) -> Result<TStatistics> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err("Statistics nesting depth")));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        let mut max: Option<Vec<u8>> = None;
        let mut min: Option<Vec<u8>> = None;
        let mut null_count: Option<i64> = None;
        let mut distinct_count: Option<i64> = None;
        let mut max_value: Option<Vec<u8>> = None;
        let mut min_value: Option<Vec<u8>> = None;
        let mut is_max_value_exact: Option<bool> = None;
        let mut is_min_value_exact: Option<bool> = None;

        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    max = Some(self.read_bytes_exact()?);
                }
                2 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    min = Some(self.read_bytes_exact()?);
                }
                3 => {
                    expect_type(field_type, COMPACT_I64)?;
                    null_count = Some(self.read_i64_raw()?);
                }
                4 => {
                    expect_type(field_type, COMPACT_I64)?;
                    distinct_count = Some(self.read_i64_raw()?);
                }
                5 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    max_value = Some(self.read_bytes_exact()?);
                }
                6 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    min_value = Some(self.read_bytes_exact()?);
                }
                7 => {
                    if field_type == COMPACT_BOOL_TRUE {
                        is_max_value_exact = Some(true);
                    } else if field_type == COMPACT_BOOL_FALSE {
                        is_max_value_exact = Some(false);
                    } else {
                        return Err(Error::oos(
                            "unexpected thrift wire type for Statistics.is_max_value_exact",
                        ));
                    }
                }
                8 => {
                    if field_type == COMPACT_BOOL_TRUE {
                        is_min_value_exact = Some(true);
                    } else if field_type == COMPACT_BOOL_FALSE {
                        is_min_value_exact = Some(false);
                    } else {
                        return Err(Error::oos(
                            "unexpected thrift wire type for Statistics.is_min_value_exact",
                        ));
                    }
                }
                _ => self.skip_raw_field(field_type, depth - 1)?,
            }
        }

        Ok(TStatistics {
            max,
            min,
            null_count,
            distinct_count,
            max_value,
            min_value,
            is_max_value_exact,
            is_min_value_exact,
        })
    }

    #[inline(always)]
    fn parse_column_metadata_fast(&mut self, depth: u8) -> Result<ColumnMetaData> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err("ColumnMetaData nesting depth")));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        let mut type_: Option<TPhysicalType> = None;
        let mut encodings: Option<Vec<Encoding>> = None;
        let mut path_in_schema: Option<Vec<String>> = None;
        let mut codec: Option<CompressionCodec> = None;
        let mut num_values: Option<i64> = None;
        let mut total_uncompressed_size: Option<i64> = None;
        let mut total_compressed_size: Option<i64> = None;
        let mut key_value_metadata: Option<Vec<KeyValue>> = None;
        let mut data_page_offset: Option<i64> = None;
        let mut index_page_offset: Option<i64> = None;
        let mut dictionary_page_offset: Option<i64> = None;
        let mut statistics: Option<TStatistics> = None;
        let mut encoding_stats: Option<Vec<PageEncodingStats>> = None;
        let mut bloom_filter_offset: Option<i64> = None;
        let mut bloom_filter_length: Option<i32> = None;

        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    expect_type(field_type, COMPACT_I32)?;
                    type_ = Some(TPhysicalType::from(self.read_i32_raw()?));
                }
                2 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let (elem_type, count) = self.read_raw_list_header()?;
                    let _ = collection_u8_to_ttype(elem_type)?;
                    if count > 0 {
                        expect_type(elem_type, COMPACT_I32)?;
                    }
                    let mut list = Vec::new();
                    list.try_reserve(self.bounded_initial_cap(count as usize, 1))?;
                    for _ in 0..count {
                        try_push(&mut list, Encoding::from(self.read_i32_raw()?))?;
                    }
                    encodings = Some(list);
                }
                3 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let (elem_type, count) = self.read_raw_list_header()?;
                    let _ = collection_u8_to_ttype(elem_type)?;
                    if count > 0 {
                        expect_type(elem_type, COMPACT_BINARY)?;
                    }
                    let mut list = Vec::new();
                    list.try_reserve(self.bounded_initial_cap(count as usize, 1))?;
                    for _ in 0..count {
                        try_push(&mut list, self.read_string_exact()?)?;
                    }
                    path_in_schema = Some(list);
                }
                4 => {
                    expect_type(field_type, COMPACT_I32)?;
                    codec = Some(CompressionCodec::from(self.read_i32_raw()?));
                }
                5 => {
                    expect_type(field_type, COMPACT_I64)?;
                    num_values = Some(self.read_i64_raw()?);
                }
                6 => {
                    expect_type(field_type, COMPACT_I64)?;
                    total_uncompressed_size = Some(self.read_i64_raw()?);
                }
                7 => {
                    expect_type(field_type, COMPACT_I64)?;
                    total_compressed_size = Some(self.read_i64_raw()?);
                }
                8 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let (elem_type, count) = self.read_raw_list_header()?;
                    let _ = collection_u8_to_ttype(elem_type)?;
                    if count > 0 {
                        expect_type(elem_type, COMPACT_STRUCT)?;
                    }
                    let mut list = Vec::new();
                    list.try_reserve(self.bounded_initial_cap(count as usize, 2))?;
                    for _ in 0..count {
                        try_push(&mut list, self.parse_key_value_fast(depth - 1)?)?;
                    }
                    key_value_metadata = Some(list);
                }
                9 => {
                    expect_type(field_type, COMPACT_I64)?;
                    data_page_offset = Some(self.read_i64_raw()?);
                }
                10 => {
                    expect_type(field_type, COMPACT_I64)?;
                    index_page_offset = Some(self.read_i64_raw()?);
                }
                11 => {
                    expect_type(field_type, COMPACT_I64)?;
                    dictionary_page_offset = Some(self.read_i64_raw()?);
                }
                12 => {
                    expect_type(field_type, COMPACT_STRUCT)?;
                    statistics = Some(self.parse_statistics_fast(depth - 1)?);
                }
                13 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let (elem_type, count) = self.read_raw_list_header()?;
                    let _ = collection_u8_to_ttype(elem_type)?;
                    if count > 0 {
                        expect_type(elem_type, COMPACT_STRUCT)?;
                    }
                    let mut list = Vec::new();
                    list.try_reserve(self.bounded_initial_cap(count as usize, 4))?;
                    for _ in 0..count {
                        try_push(&mut list, self.parse_page_encoding_stats_fast(depth - 1)?)?;
                    }
                    encoding_stats = Some(list);
                }
                14 => {
                    expect_type(field_type, COMPACT_I64)?;
                    bloom_filter_offset = Some(self.read_i64_raw()?);
                }
                15 => {
                    expect_type(field_type, COMPACT_I32)?;
                    bloom_filter_length = Some(self.read_i32_raw()?);
                }
                _ => self.skip_raw_field(field_type, depth - 1)?,
            }
        }

        Ok(ColumnMetaData {
            type_: type_
                .ok_or_else(|| Error::oos("missing required field ColumnMetaData.type_"))?,
            encodings: encodings
                .ok_or_else(|| Error::oos("missing required field ColumnMetaData.encodings"))?,
            path_in_schema: path_in_schema.ok_or_else(|| {
                Error::oos("missing required field ColumnMetaData.path_in_schema")
            })?,
            codec: codec
                .ok_or_else(|| Error::oos("missing required field ColumnMetaData.codec"))?,
            num_values: num_values
                .ok_or_else(|| Error::oos("missing required field ColumnMetaData.num_values"))?,
            total_uncompressed_size: total_uncompressed_size.ok_or_else(|| {
                Error::oos("missing required field ColumnMetaData.total_uncompressed_size")
            })?,
            total_compressed_size: total_compressed_size.ok_or_else(|| {
                Error::oos("missing required field ColumnMetaData.total_compressed_size")
            })?,
            key_value_metadata,
            data_page_offset: data_page_offset.ok_or_else(|| {
                Error::oos("missing required field ColumnMetaData.data_page_offset")
            })?,
            index_page_offset,
            dictionary_page_offset,
            statistics,
            encoding_stats,
            bloom_filter_offset,
            bloom_filter_length,
        })
    }

    /// Direct zero-trait-dispatch deserialization of a `ColumnChunk` from raw Compact Protocol
    /// bytes, avoiding `TFieldIdentifier` construction and field-ID stack bookkeeping.
    #[inline]
    fn parse_column_chunk_fast(&mut self, depth: u8) -> Result<ColumnChunk> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err("ColumnChunk nesting depth")));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        let mut file_path: Option<String> = None;
        let mut file_offset: Option<i64> = None;
        let mut meta_data: Option<ColumnMetaData> = None;
        let mut offset_index_offset: Option<i64> = None;
        let mut offset_index_length: Option<i32> = None;
        let mut column_index_offset: Option<i64> = None;
        let mut column_index_length: Option<i32> = None;
        let mut crypto_metadata: Option<ColumnCryptoMetaData> = None;
        let mut encrypted_column_metadata: Option<Vec<u8>> = None;

        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    file_path = Some(self.read_string_exact()?);
                }
                2 => {
                    expect_type(field_type, COMPACT_I64)?;
                    file_offset = Some(self.read_i64_raw()?);
                }
                3 => {
                    expect_type(field_type, COMPACT_STRUCT)?;
                    meta_data = Some(self.parse_column_metadata_fast(depth - 1)?);
                }
                4 => {
                    expect_type(field_type, COMPACT_I64)?;
                    offset_index_offset = Some(self.read_i64_raw()?);
                }
                5 => {
                    expect_type(field_type, COMPACT_I32)?;
                    offset_index_length = Some(self.read_i32_raw()?);
                }
                6 => {
                    expect_type(field_type, COMPACT_I64)?;
                    column_index_offset = Some(self.read_i64_raw()?);
                }
                7 => {
                    expect_type(field_type, COMPACT_I32)?;
                    column_index_length = Some(self.read_i32_raw()?);
                }
                8 => {
                    expect_type(field_type, COMPACT_STRUCT)?;
                    let saved = self.last_field_id;
                    self.last_field_id = 0;
                    crypto_metadata = Some(ColumnCryptoMetaData::read_from_in_protocol(self)?);
                    self.last_field_id = saved;
                }
                9 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    encrypted_column_metadata = Some(self.read_bytes_exact()?);
                }
                _ => self.skip_raw_field(field_type, depth - 1)?,
            }
        }

        let file_offset = file_offset
            .ok_or_else(|| Error::oos("missing required field ColumnChunk.file_offset"))?;
        Ok(ColumnChunk {
            file_path,
            file_offset,
            meta_data,
            offset_index_offset,
            offset_index_length,
            column_index_offset,
            column_index_length,
            crypto_metadata,
            encrypted_column_metadata,
        })
    }

    fn parse_row_group_fast(&mut self, depth: u8) -> Result<parquet_format_safe::RowGroup> {
        if depth == 0 {
            return Err(Error::from(depth_limit_err("RowGroup nesting depth")));
        }
        self.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;
        let mut columns: Option<Vec<ColumnChunk>> = None;
        let mut total_byte_size: Option<i64> = None;
        let mut num_rows: Option<i64> = None;
        let mut sorting_columns: Option<Vec<SortingColumn>> = None;
        let mut file_offset: Option<i64> = None;
        let mut total_compressed_size: Option<i64> = None;
        let mut ordinal: Option<i16> = None;

        loop {
            let (field_id, field_type) = self.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let (elem_type, count) = self.read_raw_list_header()?;
                    let _ = collection_u8_to_ttype(elem_type)?;
                    if count > 0 {
                        expect_type(elem_type, COMPACT_STRUCT)?;
                    }
                    let mut list = Vec::new();
                    list.try_reserve(self.bounded_initial_cap(count as usize, 8))?;
                    for _ in 0..count {
                        try_push(&mut list, self.parse_column_chunk_fast(depth - 1)?)?;
                    }
                    columns = Some(list);
                }
                2 => {
                    expect_type(field_type, COMPACT_I64)?;
                    total_byte_size = Some(self.read_i64_raw()?);
                }
                3 => {
                    expect_type(field_type, COMPACT_I64)?;
                    num_rows = Some(self.read_i64_raw()?);
                }
                4 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let saved = self.last_field_id;
                    self.last_field_id = 0;
                    sorting_columns = Some(self.read_thrift_list::<SortingColumn>()?);
                    self.last_field_id = saved;
                }
                5 => {
                    expect_type(field_type, COMPACT_I64)?;
                    file_offset = Some(self.read_i64_raw()?);
                }
                6 => {
                    expect_type(field_type, COMPACT_I64)?;
                    total_compressed_size = Some(self.read_i64_raw()?);
                }
                7 => {
                    expect_type(field_type, COMPACT_I16)?;
                    ordinal = Some(self.read_i16_raw()?);
                }
                _ => self.skip_raw_field(field_type, depth - 1)?,
            }
        }

        Ok(parquet_format_safe::RowGroup {
            columns: columns
                .ok_or_else(|| Error::oos("missing required field RowGroup.columns"))?,
            total_byte_size: total_byte_size
                .ok_or_else(|| Error::oos("missing required field RowGroup.total_byte_size"))?,
            num_rows: num_rows
                .ok_or_else(|| Error::oos("missing required field RowGroup.num_rows"))?,
            sorting_columns,
            file_offset,
            total_compressed_size,
            ordinal,
        })
    }
}

/// Deserializes a single Thrift `ColumnChunk` from an exact byte slice using the specialized
/// zero-trait-dispatch Compact Protocol parser.
pub(crate) fn parse_column_chunk_slice(slice: &[u8], max_size: usize) -> Result<ColumnChunk> {
    let mut reader = CompactSliceReader::new(slice, max_size);
    reader.parse_column_chunk_fast(MAX_NESTING_DEPTH)
}

/// Parses a Parquet Thrift footer eagerly from an in-memory slice using the specialized
/// direct Compact Protocol parser.
pub(crate) fn deserialize_metadata_fast_eager(
    bytes: &[u8],
    max_size: usize,
) -> Result<FileMetaData> {
    let mut reader = CompactSliceReader::new(bytes, max_size);
    reader.charge::<i16>(1)?;
    let mut last_field_id: i16 = 0;

    let mut version: Option<i32> = None;
    let mut schema: Option<Vec<SchemaElement>> = None;
    let mut num_rows: Option<i64> = None;
    let mut row_groups: Option<Vec<parquet_format_safe::RowGroup>> = None;
    let mut key_value_metadata: Option<Vec<KeyValue>> = None;
    let mut created_by: Option<String> = None;
    let mut column_orders: Option<Vec<TColumnOrder>> = None;
    let mut encryption_algorithm: Option<EncryptionAlgorithm> = None;
    let mut footer_signing_key_metadata: Option<Vec<u8>> = None;

    loop {
        let (field_id, field_type) = reader.read_raw_field_header(&mut last_field_id)?;
        if field_type == COMPACT_STOP {
            break;
        }
        match field_id {
            1 => {
                expect_type(field_type, COMPACT_I32)?;
                version = Some(reader.read_i32_raw()?);
            }
            2 => {
                expect_type(field_type, COMPACT_LIST)?;
                reader.last_field_id = 0;
                schema = Some(reader.read_thrift_list::<SchemaElement>()?);
            }
            3 => {
                expect_type(field_type, COMPACT_I64)?;
                num_rows = Some(reader.read_i64_raw()?);
            }
            4 => {
                expect_type(field_type, COMPACT_LIST)?;
                let (elem_type, rg_count) = reader.read_raw_list_header()?;
                let _ = collection_u8_to_ttype(elem_type)?;
                if rg_count > 0 {
                    expect_type(elem_type, COMPACT_STRUCT)?;
                }
                let mut rgs = Vec::new();
                rgs.try_reserve(reader.bounded_initial_cap(rg_count as usize, 4))?;
                for _ in 0..rg_count {
                    try_push(
                        &mut rgs,
                        reader.parse_row_group_fast(MAX_NESTING_DEPTH - 1)?,
                    )?;
                }
                row_groups = Some(rgs);
            }
            5 => {
                expect_type(field_type, COMPACT_LIST)?;
                reader.last_field_id = 0;
                key_value_metadata = Some(reader.read_thrift_list::<KeyValue>()?);
            }
            6 => {
                expect_type(field_type, COMPACT_BINARY)?;
                created_by = Some(reader.read_string_exact()?);
            }
            7 => {
                expect_type(field_type, COMPACT_LIST)?;
                reader.last_field_id = 0;
                column_orders = Some(reader.read_thrift_list::<TColumnOrder>()?);
            }
            8 => {
                expect_type(field_type, COMPACT_STRUCT)?;
                reader.last_field_id = 0;
                encryption_algorithm =
                    Some(EncryptionAlgorithm::read_from_in_protocol(&mut reader)?);
            }
            9 => {
                expect_type(field_type, COMPACT_BINARY)?;
                footer_signing_key_metadata = Some(reader.read_bytes_exact()?);
            }
            _ => reader.skip_raw_field(field_type, MAX_NESTING_DEPTH - 1)?,
        }
    }

    let thrift = parquet_format_safe::FileMetaData {
        version: version
            .ok_or_else(|| Error::oos("missing required field FileMetaData.version"))?,
        schema: schema.ok_or_else(|| Error::oos("missing required field FileMetaData.schema"))?,
        num_rows: num_rows
            .ok_or_else(|| Error::oos("missing required field FileMetaData.num_rows"))?,
        row_groups: row_groups
            .ok_or_else(|| Error::oos("missing required field FileMetaData.row_groups"))?,
        key_value_metadata,
        created_by,
        column_orders,
        encryption_algorithm,
        footer_signing_key_metadata,
    };
    FileMetaData::try_from_thrift(thrift)
}

/// Parses a Parquet Thrift footer lazily from [`SharedFooterBytes`].
///
/// Eagerly parses `version`, `schema`, `num_rows`, `key_value_metadata`, `created_by`,
/// `column_orders`, and per-row-group summaries (`num_rows`, `total_byte_size`,
/// `sorting_columns`), while validating every `ColumnChunk` in-place with zero heap allocations
/// and deferring `ColumnChunk` / `ColumnMetaData` / `Statistics` deserialization until each
/// individual `(row_group, column)` is accessed.
pub fn deserialize_metadata_lazy(
    raw_bytes: SharedFooterBytes,
    max_size: usize,
) -> Result<FileMetaData> {
    let mut noop = NoopPageIndexSink;
    deserialize_metadata_lazy_with_page_index(raw_bytes, max_size, &mut noop)
}

/// Parses a Parquet Thrift footer lazily from [`SharedFooterBytes`] while streaming every
/// `(row_group, column)` [`PageIndexLocation`] into `page_index_sink` during the same single
/// Thrift pass.
pub fn deserialize_metadata_lazy_with_page_index<S: PageIndexSink>(
    raw_bytes: SharedFooterBytes,
    max_size: usize,
    page_index_sink: &mut S,
) -> Result<FileMetaData> {
    if raw_bytes.len() > u32::MAX as usize {
        return Err(Error::oos("parquet footer exceeds 4 GiB limit"));
    }

    let (
        version,
        schema_elements,
        num_rows_i64,
        scanned_row_groups,
        chunk_offsets,
        key_value_metadata,
        created_by,
        raw_column_orders,
    ) = {
        let mut reader = CompactSliceReader::new(raw_bytes.as_slice(), max_size);
        reader.charge::<i16>(1)?;
        let mut last_field_id: i16 = 0;

        let mut version: Option<i32> = None;
        let mut schema: Option<Vec<SchemaElement>> = None;
        let mut num_rows: Option<i64> = None;
        let mut scanned_row_groups: Option<Vec<ScannedRowGroup>> = None;
        let mut chunk_offsets: Vec<u32> = Vec::new();
        let mut key_value_metadata: Option<Vec<KeyValue>> = None;
        let mut created_by: Option<String> = None;
        let mut column_orders: Option<Vec<TColumnOrder>> = None;

        loop {
            let (field_id, field_type) = reader.read_raw_field_header(&mut last_field_id)?;
            if field_type == COMPACT_STOP {
                break;
            }
            match field_id {
                1 => {
                    expect_type(field_type, COMPACT_I32)?;
                    version = Some(reader.read_i32_raw()?);
                }
                2 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    reader.last_field_id = 0;
                    schema = Some(reader.read_thrift_list::<SchemaElement>()?);
                }
                3 => {
                    expect_type(field_type, COMPACT_I64)?;
                    num_rows = Some(reader.read_i64_raw()?);
                }
                4 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    let (elem_type, rg_count) = reader.read_raw_list_header()?;
                    let _ = collection_u8_to_ttype(elem_type)?;
                    if rg_count > 0 {
                        expect_type(elem_type, COMPACT_STRUCT)?;
                    }
                    chunk_offsets.clear();
                    page_index_sink.clear();
                    let rg_count_usize = rg_count as usize;
                    let mut rgs = Vec::new();
                    rgs.try_reserve(reader.bounded_initial_cap(rg_count_usize, 4))?;
                    for _ in 0..rg_count_usize {
                        try_push(
                            &mut rgs,
                            reader.scan_row_group(
                                &mut chunk_offsets,
                                page_index_sink,
                                rg_count_usize,
                                MAX_NESTING_DEPTH - 1,
                            )?,
                        )?;
                    }
                    scanned_row_groups = Some(rgs);
                }
                5 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    reader.last_field_id = 0;
                    key_value_metadata = Some(reader.read_thrift_list::<KeyValue>()?);
                }
                6 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    created_by = Some(reader.read_string()?);
                }
                7 => {
                    expect_type(field_type, COMPACT_LIST)?;
                    reader.last_field_id = 0;
                    column_orders = Some(reader.read_thrift_list::<TColumnOrder>()?);
                }
                8 => {
                    expect_type(field_type, COMPACT_STRUCT)?;
                    reader.last_field_id = 0;
                    let _ = EncryptionAlgorithm::read_from_in_protocol(&mut reader)?;
                }
                9 => {
                    expect_type(field_type, COMPACT_BINARY)?;
                    reader.skip_bytes_checked()?;
                }
                _ => reader.skip_raw_field(field_type, MAX_NESTING_DEPTH - 1)?,
            }
        }

        let version =
            version.ok_or_else(|| Error::oos("missing required field FileMetaData.version"))?;
        let schema =
            schema.ok_or_else(|| Error::oos("missing required field FileMetaData.schema"))?;
        let num_rows =
            num_rows.ok_or_else(|| Error::oos("missing required field FileMetaData.num_rows"))?;
        let scanned_row_groups = scanned_row_groups
            .ok_or_else(|| Error::oos("missing required field FileMetaData.row_groups"))?;

        (
            version,
            schema,
            num_rows,
            scanned_row_groups,
            chunk_offsets,
            key_value_metadata,
            created_by,
            column_orders,
        )
    };

    let schema_descr = SchemaDescriptor::try_from_thrift(&schema_elements)?;
    let col_count = schema_descr.columns().len();
    let num_rows: usize = num_rows_i64.try_into()?;

    for rg in &scanned_row_groups {
        if rg.col_count != col_count {
            return Err(Error::oos(format!(
                "The number of columns in the row group ({}) must be equal to the number of columns in the schema ({})",
                rg.col_count, col_count
            )));
        }
        let _: usize = rg.total_byte_size.try_into()?;
        let _: usize = rg.num_rows.try_into()?;
    }

    let mut descriptors: Vec<Arc<ColumnDescriptor>> = Vec::new();
    descriptors.try_reserve_exact(col_count)?;
    for col in schema_descr.columns() {
        descriptors.push(Arc::new(col.clone()));
    }

    debug_assert_eq!(
        chunk_offsets.len(),
        if col_count == 0 {
            0
        } else {
            scanned_row_groups.len() * (col_count + 1)
        }
    );

    let state = Arc::new(LazyFooterState {
        raw_bytes,
        col_count,
        chunk_offsets,
        descriptors,
        max_chunk_budget: max_size,
    });

    let mut row_groups = Vec::new();
    row_groups.try_reserve(scanned_row_groups.len())?;
    for (rg_index, rg) in scanned_row_groups.into_iter().enumerate() {
        let total_byte_size: usize = rg.total_byte_size.try_into()?;
        let rg_num_rows: usize = rg.num_rows.try_into()?;
        row_groups.push(RowGroupMetaData::new_lazy(
            Arc::clone(&state),
            rg_index,
            rg_num_rows,
            rg.sorting_columns,
            total_byte_size,
            rg.has_bloom_filter,
            rg.has_page_index,
        ));
    }

    let column_orders = raw_column_orders
        .as_deref()
        .map(|orders| parse_column_orders(orders, &schema_descr));

    Ok(FileMetaData {
        version,
        num_rows,
        created_by,
        row_groups,
        key_value_metadata,
        schema_descr,
        column_orders,
    })
}

/// Parses a Parquet Thrift footer lazily and optionally pre-parses only the columns marked
/// `true` in `needed_cols` across all row groups. Unmarked columns remain lazily parsable on
/// demand if a later query reusing the cached footer requests them.
pub fn deserialize_metadata_projected(
    raw_bytes: SharedFooterBytes,
    max_size: usize,
    needed_cols: Option<&[bool]>,
) -> Result<FileMetaData> {
    let mut noop = NoopPageIndexSink;
    deserialize_metadata_projected_with_page_index(raw_bytes, max_size, needed_cols, &mut noop)
}

/// Parses a Parquet Thrift footer lazily in a single pass -- simultaneously streaming
/// [`PageIndexLocation`]s into `page_index_sink` -- and optionally pre-parses only the columns
/// marked `true` in `needed_cols` across all row groups.
pub fn deserialize_metadata_projected_with_page_index<S: PageIndexSink>(
    raw_bytes: SharedFooterBytes,
    max_size: usize,
    needed_cols: Option<&[bool]>,
    page_index_sink: &mut S,
) -> Result<FileMetaData> {
    let metadata = deserialize_metadata_lazy_with_page_index(raw_bytes, max_size, page_index_sink)?;
    if let Some(mask) = needed_cols {
        let col_count = metadata.schema_descr.columns().len();
        let needed_count = mask
            .iter()
            .take(col_count)
            .filter(|&&needed| needed)
            .count();
        let mut cols: Vec<usize> = Vec::new();
        cols.try_reserve_exact(needed_count)?;
        for (idx, &needed) in mask.iter().enumerate().take(col_count) {
            if needed {
                cols.push(idx);
            }
        }
        if !cols.is_empty() {
            metadata.ensure_columns_parsed(&cols)?;
        }
    }
    Ok(metadata)
}
