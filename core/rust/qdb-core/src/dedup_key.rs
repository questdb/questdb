/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/
//! Sortable dedup-key bytes, using the same physical comparisons as WAL apply.
//!
//! WAL compares fixed-width values as signed integer containers (including float
//! bit patterns), with every FLOAT or DOUBLE NaN as the one NaN, which SQL reads as
//! NULL. Variable values compare length first, then their native bytes.
//! In particular this is not SQL's lexical STRING/VARCHAR ordering.
//!
//! The `_pm` footer stores the first and last dedup key of a row group in this
//! encoding: the non-timestamp keys in column id order, one after another.

use crate::col_type::{ColumnType, ColumnTypeTag, nulls};
use crate::error::{CoreResult, fmt_err};
use std::cmp::Ordering;

const NULL_BOOL: [u8; 1] = [0];
const NULL_BYTE: [u8; 1] = nulls::BYTE.to_le_bytes();
const NULL_SHORT: [u8; 2] = nulls::SHORT.to_le_bytes();
const NULL_CHAR: [u8; 2] = 0u16.to_le_bytes();
const NULL_INT: [u8; 4] = nulls::INT.to_le_bytes();
const NULL_LONG: [u8; 8] = nulls::LONG.to_le_bytes();
const NULL_DATE: [u8; 8] = i64::MIN.to_le_bytes();
const NULL_TIMESTAMP: [u8; 8] = nulls::TIMESTAMP.to_le_bytes();
const NULL_FLOAT: [u8; 4] = nulls::FLOAT.to_bits().to_le_bytes();
const NULL_DOUBLE: [u8; 8] = nulls::DOUBLE.to_bits().to_le_bytes();
const NULL_SYMBOL: [u8; 4] = nulls::SYMBOL.to_le_bytes();
const NULL_IPV4: [u8; 4] = nulls::IPV4.to_le_bytes();
const NULL_GEO_BYTE: [u8; 1] = nulls::GEOHASH_BYTE.to_le_bytes();
const NULL_GEO_SHORT: [u8; 2] = nulls::GEOHASH_SHORT.to_le_bytes();
const NULL_GEO_INT: [u8; 4] = nulls::GEOHASH_INT.to_le_bytes();
const NULL_GEO_LONG: [u8; 8] = nulls::GEOHASH_LONG.to_le_bytes();
const NULL_UUID: [u8; 16] = nulls::UUID.to_le_bytes();
const NULL_LONG256: [u8; 32] = {
    let p = i64::MIN.to_le_bytes();
    [
        p[0], p[1], p[2], p[3], p[4], p[5], p[6], p[7], p[0], p[1], p[2], p[3], p[4], p[5], p[6],
        p[7], p[0], p[1], p[2], p[3], p[4], p[5], p[6], p[7], p[0], p[1], p[2], p[3], p[4], p[5],
        p[6], p[7],
    ]
};
const NULL_DECIMAL8: [u8; 1] = nulls::DECIMAL8.to_le_bytes();
const NULL_DECIMAL16: [u8; 2] = nulls::DECIMAL16.to_le_bytes();
const NULL_DECIMAL32: [u8; 4] = nulls::DECIMAL32.to_le_bytes();
const NULL_DECIMAL64: [u8; 8] = nulls::DECIMAL64.to_le_bytes();
const NULL_DECIMAL128: [u8; 16] = nulls::DECIMAL128.to_le_bytes();
const NULL_DECIMAL256: [u8; 32] = {
    let lo = nulls::DECIMAL256[0].to_le_bytes();
    let hi = nulls::DECIMAL256[1].to_le_bytes();
    [
        lo[0], lo[1], lo[2], lo[3], lo[4], lo[5], lo[6], lo[7], lo[8], lo[9], lo[10], lo[11],
        lo[12], lo[13], lo[14], lo[15], hi[0], hi[1], hi[2], hi[3], hi[4], hi[5], hi[6], hi[7],
        hi[8], hi[9], hi[10], hi[11], hi[12], hi[13], hi[14], hi[15],
    ]
};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum KeyKind {
    I8,
    I16,
    I32,
    I64,
    I128,
    I256,
    F32,
    F64,
    Varchar,
    String,
    Binary,
}

/// A pre-resolved dedup key column for in-place row comparisons using the same
/// physical ordering as [`append_key_from`] and [`append_null_key`].
#[derive(Copy, Clone, Debug)]
pub struct DedupKeyColumn<'a> {
    ty: ColumnType,
    kind: KeyKind,
    column_top: usize,
    data: &'a [u8],
    aux: Option<&'a [u8]>,
    null_bytes: &'static [u8],
}

impl<'a> DedupKeyColumn<'a> {
    /// Classifies `ty` once and validates that it is a supported dedup key type.
    pub fn new(
        ty: ColumnType,
        column_top: usize,
        data: &'a [u8],
        aux: Option<&'a [u8]>,
    ) -> CoreResult<Self> {
        let kind = match ty.tag() {
            ColumnTypeTag::Boolean
            | ColumnTypeTag::Byte
            | ColumnTypeTag::GeoByte
            | ColumnTypeTag::Decimal8 => KeyKind::I8,
            ColumnTypeTag::Short
            | ColumnTypeTag::Char
            | ColumnTypeTag::GeoShort
            | ColumnTypeTag::Decimal16 => KeyKind::I16,
            ColumnTypeTag::Int
            | ColumnTypeTag::Symbol
            | ColumnTypeTag::IPv4
            | ColumnTypeTag::GeoInt
            | ColumnTypeTag::Decimal32 => KeyKind::I32,
            ColumnTypeTag::Float => KeyKind::F32,
            ColumnTypeTag::Long
            | ColumnTypeTag::Date
            | ColumnTypeTag::Timestamp
            | ColumnTypeTag::GeoLong
            | ColumnTypeTag::Decimal64 => KeyKind::I64,
            ColumnTypeTag::Double => KeyKind::F64,
            ColumnTypeTag::Uuid | ColumnTypeTag::Long128 | ColumnTypeTag::Decimal128 => {
                KeyKind::I128
            }
            ColumnTypeTag::Long256 | ColumnTypeTag::Decimal256 => KeyKind::I256,
            ColumnTypeTag::Varchar => KeyKind::Varchar,
            ColumnTypeTag::String => KeyKind::String,
            ColumnTypeTag::Binary => KeyKind::Binary,
            _ => {
                return Err(fmt_err!(
                    InvalidType,
                    "unsupported dedup key type {}",
                    ty.code()
                ));
            }
        };
        let null_bytes = match kind {
            KeyKind::Varchar | KeyKind::String | KeyKind::Binary => &[],
            _ => null_fixed_bytes(ty).expect("fixed key type has null bytes"),
        };
        Ok(Self {
            ty,
            kind,
            column_top,
            data,
            aux,
            null_bytes,
        })
    }

    /// Compares two rows of this column directly in native representation.
    #[inline]
    pub fn compare_in_column(&self, a: usize, b: usize) -> CoreResult<Ordering> {
        self.compare_same_kind(a, self, b)
    }

    /// Compares `row` of this column against `other_row` of `other`.
    #[inline]
    pub fn compare_rows(&self, row: usize, other: &Self, other_row: usize) -> CoreResult<Ordering> {
        if self.kind == other.kind {
            self.compare_same_kind(row, other, other_row)
        } else {
            let mut a = Vec::new();
            let mut b = Vec::new();
            self.append_row_key(&mut a, row)?;
            other.append_row_key(&mut b, other_row)?;
            Ok(a.cmp(&b))
        }
    }

    #[inline]
    fn compare_same_kind(
        &self,
        row: usize,
        other: &Self,
        other_row: usize,
    ) -> CoreResult<Ordering> {
        match self.kind {
            KeyKind::I8 => Ok(i8::from_le_bytes(self.fixed_array::<1>(row)?)
                .cmp(&i8::from_le_bytes(other.fixed_array::<1>(other_row)?))),
            KeyKind::I16 => Ok(i16::from_le_bytes(self.fixed_array::<2>(row)?)
                .cmp(&i16::from_le_bytes(other.fixed_array::<2>(other_row)?))),
            KeyKind::I32 => Ok(i32::from_le_bytes(self.fixed_array::<4>(row)?)
                .cmp(&i32::from_le_bytes(other.fixed_array::<4>(other_row)?))),
            KeyKind::I64 => Ok(i64::from_le_bytes(self.fixed_array::<8>(row)?)
                .cmp(&i64::from_le_bytes(other.fixed_array::<8>(other_row)?))),
            KeyKind::I128 => Ok(i128::from_le_bytes(self.fixed_array::<16>(row)?)
                .cmp(&i128::from_le_bytes(other.fixed_array::<16>(other_row)?))),
            KeyKind::I256 => {
                let a = split_i256(self.fixed_array::<32>(row)?);
                let b = split_i256(other.fixed_array::<32>(other_row)?);
                Ok(a.cmp(&b))
            }
            KeyKind::F32 => {
                let a = canonical_f32_key(self.fixed_array::<4>(row)?);
                let b = canonical_f32_key(other.fixed_array::<4>(other_row)?);
                Ok(a.cmp(&b))
            }
            KeyKind::F64 => {
                let a = canonical_f64_key(self.fixed_array::<8>(row)?);
                let b = canonical_f64_key(other.fixed_array::<8>(other_row)?);
                Ok(a.cmp(&b))
            }
            KeyKind::Varchar | KeyKind::String | KeyKind::Binary => {
                let (len_a, bytes_a) = self.read_variable_row(row)?;
                let (len_b, bytes_b) = other.read_variable_row(other_row)?;
                Ok(len_a.cmp(&len_b).then_with(|| bytes_a.cmp(bytes_b)))
            }
        }
    }

    #[inline]
    fn fixed_array<const N: usize>(&self, row: usize) -> CoreResult<[u8; N]> {
        let bytes = if row < self.column_top {
            self.null_bytes
        } else {
            range(self.data, (row - self.column_top).checked_mul(N), N)?
        };
        Ok(*bytes.first_chunk::<N>().expect("fixed key width matches"))
    }

    #[inline]
    fn read_variable_row(&self, row: usize) -> CoreResult<(i64, &'a [u8])> {
        if row < self.column_top {
            Ok((-1, &[]))
        } else {
            read_variable(self.ty, self.data, self.aux, row - self.column_top)
        }
    }

    fn append_row_key(&self, out: &mut Vec<u8>, row: usize) -> CoreResult<()> {
        if row < self.column_top {
            append_null_key(out, self.ty)
        } else {
            append_key_from(out, self.ty, self.data, self.aux, row - self.column_top)
        }
    }
}

#[inline]
fn split_i256(bytes: [u8; 32]) -> (i128, i128) {
    let (chunks, _) = bytes.as_chunks::<16>();
    (
        i128::from_le_bytes(chunks[1]),
        i128::from_le_bytes(chunks[0]),
    )
}

#[inline]
fn canonical_f32_key(bytes: [u8; 4]) -> i32 {
    let value = f32::from_le_bytes(bytes);
    let value = if value.is_nan() { f32::NAN } else { value };
    value.to_bits() as i32
}

#[inline]
fn canonical_f64_key(bytes: [u8; 8]) -> i64 {
    let value = f64::from_le_bytes(bytes);
    let value = if value.is_nan() { f64::NAN } else { value };
    value.to_bits() as i64
}

/// Appends the key bytes of `row` of a column in its native layout: `data`, and `aux` for a
/// variable type.
pub fn append_key_from(
    out: &mut Vec<u8>,
    ty: ColumnType,
    data: &[u8],
    aux: Option<&[u8]>,
    row: usize,
) -> CoreResult<()> {
    let appended = append_key_from_bounded(out, ty, data, aux, row, usize::MAX)?;
    debug_assert!(appended);
    Ok(())
}

/// As [`append_key_from`], returning `Ok(false)` without modifying `out` when appending the key
/// would push `out.len()` past `max_len`.
pub fn append_key_from_bounded(
    out: &mut Vec<u8>,
    ty: ColumnType,
    data: &[u8],
    aux: Option<&[u8]>,
    row: usize,
    max_len: usize,
) -> CoreResult<bool> {
    if let Some(width) = ty.tag().fixed_size() {
        let bytes = range(data, row.checked_mul(width), width)?;
        if out.len().saturating_add(bytes.len()) > max_len {
            return Ok(false);
        }
        append_fixed(out, ty, bytes);
        return Ok(true);
    }
    let (length, bytes) = read_variable(ty, data, aux, row)?;
    if out.len().saturating_add(8).saturating_add(bytes.len()) > max_len {
        return Ok(false);
    }
    append_variable(out, length, bytes);
    Ok(true)
}

/// Appends the key bytes of a NULL, as a column top reads.
pub fn append_null_key(out: &mut Vec<u8>, ty: ColumnType) -> CoreResult<()> {
    let appended = append_null_key_bounded(out, ty, usize::MAX)?;
    debug_assert!(appended);
    Ok(())
}

/// As [`append_null_key`], returning `Ok(false)` without modifying `out` when appending the NULL
/// key would push `out.len()` past `max_len`.
pub fn append_null_key_bounded(
    out: &mut Vec<u8>,
    ty: ColumnType,
    max_len: usize,
) -> CoreResult<bool> {
    match ty.tag() {
        ColumnTypeTag::String | ColumnTypeTag::Binary | ColumnTypeTag::Varchar => {
            if out.len().saturating_add(8) > max_len {
                return Ok(false);
            }
            append_variable(out, -1, &[]);
            Ok(true)
        }
        _ => {
            let bytes = null_fixed_bytes(ty)?;
            if out.len().saturating_add(bytes.len()) > max_len {
                return Ok(false);
            }
            append_fixed(out, ty, bytes);
            Ok(true)
        }
    }
}

fn null_fixed_bytes(ty: ColumnType) -> CoreResult<&'static [u8]> {
    match ty.tag() {
        ColumnTypeTag::Boolean => Ok(&NULL_BOOL),
        ColumnTypeTag::Byte => Ok(&NULL_BYTE),
        ColumnTypeTag::Short => Ok(&NULL_SHORT),
        ColumnTypeTag::Char => Ok(&NULL_CHAR),
        ColumnTypeTag::Int => Ok(&NULL_INT),
        ColumnTypeTag::Long => Ok(&NULL_LONG),
        ColumnTypeTag::Date => Ok(&NULL_DATE),
        ColumnTypeTag::Timestamp => Ok(&NULL_TIMESTAMP),
        ColumnTypeTag::Float => Ok(&NULL_FLOAT),
        ColumnTypeTag::Double => Ok(&NULL_DOUBLE),
        ColumnTypeTag::Symbol => Ok(&NULL_SYMBOL),
        ColumnTypeTag::IPv4 => Ok(&NULL_IPV4),
        ColumnTypeTag::GeoByte => Ok(&NULL_GEO_BYTE),
        ColumnTypeTag::GeoShort => Ok(&NULL_GEO_SHORT),
        ColumnTypeTag::GeoInt => Ok(&NULL_GEO_INT),
        ColumnTypeTag::GeoLong => Ok(&NULL_GEO_LONG),
        ColumnTypeTag::Uuid | ColumnTypeTag::Long128 => Ok(&NULL_UUID),
        ColumnTypeTag::Long256 => Ok(&NULL_LONG256),
        ColumnTypeTag::Decimal8 => Ok(&NULL_DECIMAL8),
        ColumnTypeTag::Decimal16 => Ok(&NULL_DECIMAL16),
        ColumnTypeTag::Decimal32 => Ok(&NULL_DECIMAL32),
        ColumnTypeTag::Decimal64 => Ok(&NULL_DECIMAL64),
        ColumnTypeTag::Decimal128 => Ok(&NULL_DECIMAL128),
        ColumnTypeTag::Decimal256 => Ok(&NULL_DECIMAL256),
        _ => Err(fmt_err!(
            InvalidType,
            "unsupported dedup key type {}",
            ty.code()
        )),
    }
}

fn read_variable<'a>(
    ty: ColumnType,
    data: &'a [u8],
    aux: Option<&'a [u8]>,
    row: usize,
) -> CoreResult<(i64, &'a [u8])> {
    let aux = aux.ok_or_else(|| fmt_err!(InvalidLayout, "dedup key has no auxiliary buffer"))?;
    match ty.tag() {
        ColumnTypeTag::Varchar => {
            let entry = range(aux, row.checked_mul(16), 16)?;
            let header = u32::from_le_bytes([entry[0], entry[1], entry[2], entry[3]]);
            if header & 4 != 0 {
                Ok((-1, &[][..]))
            } else if header & 1 != 0 {
                let length = (entry[0] >> 4) as usize;
                if length > 9 {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "invalid inline dedup VARCHAR length {length}"
                    ));
                }
                Ok((length as i64, &entry[1..1 + length]))
            } else {
                let length = (header >> 4) as usize;
                let mut offset = [0u8; 8];
                offset.copy_from_slice(&entry[8..]);
                let offset = u64::from_le_bytes(offset) >> 16;
                Ok((
                    length as i64,
                    range(data, usize::try_from(offset).ok(), length)?,
                ))
            }
        }
        ColumnTypeTag::String | ColumnTypeTag::Binary => {
            let mut offset = [0u8; 8];
            offset.copy_from_slice(range(aux, row.checked_mul(8), 8)?);
            let offset = usize::try_from(u64::from_le_bytes(offset))
                .map_err(|_| fmt_err!(InvalidLayout, "dedup key offset out of range"))?;
            let (header_bytes, item_bytes) = if ty.tag() == ColumnTypeTag::String {
                (4, 2)
            } else {
                (8, 1)
            };
            let header = range(data, Some(offset), header_bytes)?;
            let length = if header_bytes == 4 {
                i32::from_le_bytes([header[0], header[1], header[2], header[3]]) as i64
            } else {
                let mut length = [0u8; 8];
                length.copy_from_slice(header);
                i64::from_le_bytes(length)
            };
            if length < -1 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid variable dedup key length {length}"
                ));
            }
            let bytes = usize::try_from(length.max(0))
                .ok()
                .and_then(|n| n.checked_mul(item_bytes))
                .ok_or_else(|| fmt_err!(InvalidLayout, "variable dedup key length overflow"))?;
            Ok((
                length,
                range(data, offset.checked_add(header_bytes), bytes)?,
            ))
        }
        _ => Err(fmt_err!(
            InvalidType,
            "unsupported dedup key type {}",
            ty.code()
        )),
    }
}

fn append_fixed(out: &mut Vec<u8>, ty: ColumnType, bytes: &[u8]) {
    match ty.tag() {
        // WAL's int256 compares two signed 128-bit halves, high then low.
        _ if bytes.len() == 32 => {
            append_signed(out, &bytes[16..]);
            append_signed(out, &bytes[..16]);
        }
        ColumnTypeTag::Float => {
            let value = f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            let value = if value.is_nan() { f32::NAN } else { value };
            append_signed(out, &value.to_bits().to_le_bytes());
        }
        ColumnTypeTag::Double => {
            let mut value = [0u8; 8];
            value.copy_from_slice(bytes);
            let value = f64::from_le_bytes(value);
            let value = if value.is_nan() { f64::NAN } else { value };
            append_signed(out, &value.to_bits().to_le_bytes());
        }
        _ => append_signed(out, bytes),
    }
}

fn append_variable(out: &mut Vec<u8>, length: i64, bytes: &[u8]) {
    out.extend_from_slice(&((length as u64) ^ (1_u64 << 63)).to_be_bytes());
    out.extend_from_slice(bytes);
}

fn append_signed(out: &mut Vec<u8>, bytes: &[u8]) {
    let start = out.len();
    out.extend(bytes.iter().rev().copied());
    out[start] ^= 0x80;
}

fn range(bytes: &[u8], offset: Option<usize>, length: usize) -> CoreResult<&[u8]> {
    offset
        .and_then(|offset| bytes.get(offset..))
        .and_then(|tail| tail.get(..length))
        .ok_or_else(|| fmt_err!(InvalidLayout, "dedup key exceeds its column"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ty(tag: ColumnTypeTag) -> ColumnType {
        ColumnType::new(tag, 0)
    }

    #[test]
    fn null_keys_match_stored_nulls() {
        for (tag, null) in [
            (ColumnTypeTag::Int, nulls::INT.to_le_bytes().to_vec()),
            (ColumnTypeTag::Symbol, nulls::SYMBOL.to_le_bytes().to_vec()),
            (ColumnTypeTag::Long, nulls::LONG.to_le_bytes().to_vec()),
            (
                ColumnTypeTag::Double,
                nulls::DOUBLE.to_bits().to_le_bytes().to_vec(),
            ),
            (ColumnTypeTag::Uuid, nulls::UUID.to_le_bytes().to_vec()),
        ] {
            let mut stored = Vec::new();
            append_key_from(&mut stored, ty(tag), &null, None, 0).unwrap();
            let mut top = Vec::new();
            append_null_key(&mut top, ty(tag)).unwrap();
            assert_eq!(stored, top, "{tag:?}");
        }
        let mut aux = vec![0u8; 16];
        aux[0] = 4;
        let mut stored = Vec::new();
        append_key_from(&mut stored, ty(ColumnTypeTag::Varchar), &[], Some(&aux), 0).unwrap();
        let mut top = Vec::new();
        append_null_key(&mut top, ty(ColumnTypeTag::Varchar)).unwrap();
        assert_eq!(stored, top);
    }

    #[test]
    fn null_sorts_below_values() {
        let mut null = Vec::new();
        append_null_key(&mut null, ty(ColumnTypeTag::Int)).unwrap();
        let mut zero = Vec::new();
        append_key_from(
            &mut zero,
            ty(ColumnTypeTag::Int),
            &0i32.to_le_bytes(),
            None,
            0,
        )
        .unwrap();
        assert!(null < zero);
    }

    fn encode_varchar_column(values: &[Option<&[u8]>]) -> (Vec<u8>, Vec<u8>) {
        let mut data = Vec::new();
        let mut aux = Vec::new();
        for value in values {
            let mut entry = [0u8; 16];
            match value {
                None => {
                    // Bit 2 marks NULL.
                    entry[0] = 4;
                }
                Some(bytes) if bytes.len() <= 9 => {
                    // Bit 0 marks inline; high nibble stores length.
                    entry[0] = ((bytes.len() as u8) << 4) | 1;
                    entry[1..1 + bytes.len()].copy_from_slice(bytes);
                }
                Some(bytes) => {
                    let offset = data.len() as u64;
                    data.extend_from_slice(bytes);
                    let header = (bytes.len() as u32) << 4;
                    entry[0..4].copy_from_slice(&header.to_le_bytes());
                    entry[8..16].copy_from_slice(&(offset << 16).to_le_bytes());
                }
            }
            aux.extend_from_slice(&entry);
        }
        (data, aux)
    }

    fn encode_string_column(values: &[Option<&str>]) -> (Vec<u8>, Vec<u8>) {
        let mut data = Vec::new();
        let mut aux = Vec::new();
        for value in values {
            aux.extend_from_slice(&(data.len() as u64).to_le_bytes());
            match value {
                None => {
                    data.extend_from_slice(&(-1i32).to_le_bytes());
                }
                Some(s) => {
                    let units: Vec<u16> = s.encode_utf16().collect();
                    data.extend_from_slice(&(units.len() as i32).to_le_bytes());
                    for unit in units {
                        data.extend_from_slice(&unit.to_le_bytes());
                    }
                }
            }
        }
        (data, aux)
    }

    fn encode_binary_column(values: &[Option<&[u8]>]) -> (Vec<u8>, Vec<u8>) {
        let mut data = Vec::new();
        let mut aux = Vec::new();
        for value in values {
            aux.extend_from_slice(&(data.len() as u64).to_le_bytes());
            match value {
                None => {
                    data.extend_from_slice(&(-1i64).to_le_bytes());
                }
                Some(bytes) => {
                    data.extend_from_slice(&(bytes.len() as i64).to_le_bytes());
                    data.extend_from_slice(bytes);
                }
            }
        }
        (data, aux)
    }

    fn serialized_row_key(
        col_type: ColumnType,
        column_top: usize,
        data: &[u8],
        aux: Option<&[u8]>,
        row: usize,
    ) -> Vec<u8> {
        let mut out = Vec::new();
        if row < column_top {
            append_null_key(&mut out, col_type).unwrap();
        } else {
            append_key_from(&mut out, col_type, data, aux, row - column_top).unwrap();
        }
        out
    }

    fn assert_all_pairs_match_oracle(
        col_type: ColumnType,
        column_top: usize,
        row_count: usize,
        data: &[u8],
        aux: Option<&[u8]>,
    ) {
        let col = DedupKeyColumn::new(col_type, column_top, data, aux).unwrap();
        let keys: Vec<Vec<u8>> = (0..row_count)
            .map(|row| serialized_row_key(col_type, column_top, data, aux, row))
            .collect();
        for a in 0..row_count {
            for b in 0..row_count {
                let expected = keys[a].cmp(&keys[b]);
                assert_eq!(
                    col.compare_in_column(a, b).unwrap(),
                    expected,
                    "{col_type:?} compare_in_column({a}, {b})"
                );
                assert_eq!(
                    col.compare_rows(a, &col, b).unwrap(),
                    expected,
                    "{col_type:?} compare_rows({a}, {b})"
                );
            }
        }
    }

    #[test]
    fn compare_matches_serialized_for_all_types_and_values() {
        use std::cmp::Ordering;

        // Boolean
        let bool_data = [0u8, 1, 0x80, 0xFF];
        assert_all_pairs_match_oracle(ty(ColumnTypeTag::Boolean), 1, 5, &bool_data, None);

        // 1-byte signed types
        let i8_vals = [
            nulls::BYTE,
            nulls::GEOHASH_BYTE,
            nulls::DECIMAL8,
            i8::MIN,
            i8::MIN + 1,
            -1,
            0,
            1,
            i8::MAX - 1,
            i8::MAX,
        ];
        let i8_data: Vec<u8> = i8_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        for tag in [
            ColumnTypeTag::Byte,
            ColumnTypeTag::GeoByte,
            ColumnTypeTag::Decimal8,
        ] {
            assert_all_pairs_match_oracle(ty(tag), 1, 1 + i8_vals.len(), &i8_data, None);
        }

        // 2-byte signed types
        let i16_vals = [
            nulls::SHORT,
            nulls::GEOHASH_SHORT,
            nulls::DECIMAL16,
            i16::MIN,
            i16::MIN + 1,
            -1,
            0,
            1,
            i16::MAX - 1,
            i16::MAX,
        ];
        let i16_data: Vec<u8> = i16_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        for tag in [
            ColumnTypeTag::Short,
            ColumnTypeTag::GeoShort,
            ColumnTypeTag::Decimal16,
        ] {
            assert_all_pairs_match_oracle(ty(tag), 1, 1 + i16_vals.len(), &i16_data, None);
        }

        // Char with sign-bit boundary (0x7FFF vs 0x8000)
        let char_vals: [u16; 7] = [0, 1, 0x7FFE, 0x7FFF, 0x8000, 0x8001, 0xFFFF];
        let char_data: Vec<u8> = char_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        assert_all_pairs_match_oracle(
            ty(ColumnTypeTag::Char),
            1,
            1 + char_vals.len(),
            &char_data,
            None,
        );
        let char_col = DedupKeyColumn::new(ty(ColumnTypeTag::Char), 1, &char_data, None).unwrap();
        // row 4 is 0x7FFF (+32767), row 5 is 0x8000 (-32768 as signed i16)
        assert_eq!(char_col.compare_in_column(5, 4).unwrap(), Ordering::Less);
        assert_eq!(char_col.compare_in_column(0, 1).unwrap(), Ordering::Equal);

        // 4-byte signed types
        let i32_vals = [
            nulls::INT,
            nulls::SYMBOL,
            nulls::GEOHASH_INT,
            nulls::DECIMAL32,
            i32::MIN,
            i32::MIN + 1,
            -1,
            0,
            1,
            i32::MAX - 1,
            i32::MAX,
        ];
        let i32_data: Vec<u8> = i32_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        for tag in [
            ColumnTypeTag::Int,
            ColumnTypeTag::Symbol,
            ColumnTypeTag::GeoInt,
            ColumnTypeTag::Decimal32,
        ] {
            assert_all_pairs_match_oracle(ty(tag), 1, 1 + i32_vals.len(), &i32_data, None);
        }

        // IPv4 with sign-bit boundary (0x7FFF_FFFF vs 0x8000_0000)
        let ipv4_vals: [u32; 7] = [
            0,
            1,
            0x7FFF_FFFE,
            0x7FFF_FFFF,
            0x8000_0000,
            0x8000_0001,
            0xFFFF_FFFF,
        ];
        let ipv4_data: Vec<u8> = ipv4_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        assert_all_pairs_match_oracle(
            ty(ColumnTypeTag::IPv4),
            1,
            1 + ipv4_vals.len(),
            &ipv4_data,
            None,
        );
        let ipv4_col = DedupKeyColumn::new(ty(ColumnTypeTag::IPv4), 1, &ipv4_data, None).unwrap();
        assert_eq!(ipv4_col.compare_in_column(5, 4).unwrap(), Ordering::Less);
        assert_eq!(ipv4_col.compare_in_column(0, 1).unwrap(), Ordering::Equal);

        // 8-byte signed types
        let i64_vals = [
            nulls::LONG,
            nulls::TIMESTAMP,
            nulls::GEOHASH_LONG,
            nulls::DECIMAL64,
            i64::MIN,
            i64::MIN + 1,
            -1,
            0,
            1,
            i64::MAX - 1,
            i64::MAX,
        ];
        let i64_data: Vec<u8> = i64_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        for tag in [
            ColumnTypeTag::Long,
            ColumnTypeTag::Date,
            ColumnTypeTag::Timestamp,
            ColumnTypeTag::GeoLong,
            ColumnTypeTag::Decimal64,
        ] {
            assert_all_pairs_match_oracle(ty(tag), 1, 1 + i64_vals.len(), &i64_data, None);
        }

        // Float: special values and all NaN flavors
        let f32_bits: [u32; 12] = [
            f32::NEG_INFINITY.to_bits(),
            (-1.0f32).to_bits(),
            (-0.0f32).to_bits(),
            0.0f32.to_bits(),
            1u32, // smallest positive subnormal
            1.0f32.to_bits(),
            f32::INFINITY.to_bits(),
            f32::NAN.to_bits(),
            0x7FC0_0000, // +qNaN
            0xFFC0_0000, // -qNaN
            0x7F80_0001, // +sNaN
            0xFF80_0001, // -sNaN
        ];
        let f32_data: Vec<u8> = f32_bits.iter().flat_map(|b| b.to_le_bytes()).collect();
        assert_all_pairs_match_oracle(
            ty(ColumnTypeTag::Float),
            1,
            1 + f32_bits.len(),
            &f32_data,
            None,
        );
        let f32_col = DedupKeyColumn::new(ty(ColumnTypeTag::Float), 1, &f32_data, None).unwrap();
        // Column-top NULL (row 0) equals every NaN flavor (rows 8..=12)
        for nan_row in 8..=12 {
            assert_eq!(
                f32_col.compare_in_column(0, nan_row).unwrap(),
                Ordering::Equal
            );
        }

        // Double: special values and all NaN flavors
        let f64_bits: [u64; 12] = [
            f64::NEG_INFINITY.to_bits(),
            (-1.0f64).to_bits(),
            (-0.0f64).to_bits(),
            0.0f64.to_bits(),
            1u64, // smallest positive subnormal
            1.0f64.to_bits(),
            f64::INFINITY.to_bits(),
            f64::NAN.to_bits(),
            0x7FF8_0000_0000_0000, // +qNaN
            0xFFF8_0000_0000_0000, // -qNaN
            0x7FF0_0000_0000_0001, // +sNaN
            0xFFF0_0000_0000_0001, // -sNaN
        ];
        let f64_data: Vec<u8> = f64_bits.iter().flat_map(|b| b.to_le_bytes()).collect();
        assert_all_pairs_match_oracle(
            ty(ColumnTypeTag::Double),
            1,
            1 + f64_bits.len(),
            &f64_data,
            None,
        );
        let f64_col = DedupKeyColumn::new(ty(ColumnTypeTag::Double), 1, &f64_data, None).unwrap();
        for nan_row in 8..=12 {
            assert_eq!(
                f64_col.compare_in_column(0, nan_row).unwrap(),
                Ordering::Equal
            );
        }

        // 16-byte types: Uuid, Long128, Decimal128 with high/low half sign boundaries
        let i128_vals: [i128; 13] = [
            nulls::UUID as i128,
            nulls::DECIMAL128 as i128,
            i128::MIN,
            i128::MIN + 1,
            (-1i128) << 64,
            ((-1i128) << 64) | (i64::MAX as u64 as i128),
            -1,
            0,
            1,
            i64::MAX as i128,
            (i64::MAX as u64 as i128) + 1,
            i128::MAX - 1,
            i128::MAX,
        ];
        let i128_data: Vec<u8> = i128_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        for tag in [
            ColumnTypeTag::Uuid,
            ColumnTypeTag::Long128,
            ColumnTypeTag::Decimal128,
        ] {
            assert_all_pairs_match_oracle(ty(tag), 1, 1 + i128_vals.len(), &i128_data, None);
        }

        // 32-byte types: Long256, Decimal256 (two signed 128-bit halves, high then low)
        let mut i256_data = Vec::new();
        let mut i256_count = 0usize;
        // Stored Long256 null
        for _ in 0..4 {
            i256_data.extend_from_slice(&i64::MIN.to_le_bytes());
        }
        i256_count += 1;
        // Stored Decimal256 null
        i256_data.extend_from_slice(&nulls::DECIMAL256[0].to_le_bytes());
        i256_data.extend_from_slice(&nulls::DECIMAL256[1].to_le_bytes());
        i256_count += 1;
        for hi in [i128::MIN, -1, 0, i128::MAX] {
            for lo in [i128::MIN, -1, 0, i128::MAX] {
                i256_data.extend_from_slice(&lo.to_le_bytes());
                i256_data.extend_from_slice(&hi.to_le_bytes());
                i256_count += 1;
            }
        }
        for tag in [ColumnTypeTag::Long256, ColumnTypeTag::Decimal256] {
            assert_all_pairs_match_oracle(ty(tag), 1, 1 + i256_count, &i256_data, None);
        }
        // Stored nulls equal column-top nulls for Long256 (row 1) and Decimal256 (row 2)
        let l256_col =
            DedupKeyColumn::new(ty(ColumnTypeTag::Long256), 1, &i256_data, None).unwrap();
        assert_eq!(l256_col.compare_in_column(0, 1).unwrap(), Ordering::Equal);
        let d256_col =
            DedupKeyColumn::new(ty(ColumnTypeTag::Decimal256), 1, &i256_data, None).unwrap();
        assert_eq!(d256_col.compare_in_column(0, 2).unwrap(), Ordering::Equal);

        // Varchar: NULL, empty, 1B, 9B inline, 10B split, multi-byte & 4-byte UTF-8, invalid UTF-8, 1KB
        let long_x = vec![b'x'; 1024];
        let long_y = vec![b'y'; 1024];
        let vc_vals: Vec<Option<&[u8]>> = vec![
            None,
            Some(b""),
            Some(b"a"),
            Some(b"b"),
            Some(b"aa"),
            Some(b"123456789"),
            Some(b"12345678a"),
            Some(b"0123456789"),
            Some("é".as_bytes()),
            Some("€".as_bytes()),
            Some("🦀".as_bytes()),
            Some(&[0xFF, 0xFE]),
            Some(&long_x),
            Some(&long_y),
        ];
        let (vc_data, vc_aux) = encode_varchar_column(&vc_vals);
        assert_all_pairs_match_oracle(
            ty(ColumnTypeTag::Varchar),
            1,
            1 + vc_vals.len(),
            &vc_data,
            Some(&vc_aux),
        );
        let vc_col =
            DedupKeyColumn::new(ty(ColumnTypeTag::Varchar), 1, &vc_data, Some(&vc_aux)).unwrap();
        // Column-top NULL (row 0) == stored NULL (row 1) < empty (row 2) < "b" (row 4) < "aa" (row 5)
        assert_eq!(vc_col.compare_in_column(0, 1).unwrap(), Ordering::Equal);
        assert_eq!(vc_col.compare_in_column(1, 2).unwrap(), Ordering::Less);
        assert_eq!(vc_col.compare_in_column(4, 5).unwrap(), Ordering::Less);

        // String: NULL, empty, ASCII, length-first ordering, multi-byte UTF-16 & surrogate pair
        let str_vals = [
            None,
            Some(""),
            Some("a"),
            Some("b"),
            Some("aa"),
            Some("é"),
            Some("🦀"),
        ];
        let (str_data, str_aux) = encode_string_column(&str_vals);
        assert_all_pairs_match_oracle(
            ty(ColumnTypeTag::String),
            1,
            1 + str_vals.len(),
            &str_data,
            Some(&str_aux),
        );
        let str_col =
            DedupKeyColumn::new(ty(ColumnTypeTag::String), 1, &str_data, Some(&str_aux)).unwrap();
        assert_eq!(str_col.compare_in_column(0, 1).unwrap(), Ordering::Equal);
        assert_eq!(str_col.compare_in_column(4, 5).unwrap(), Ordering::Less);

        // Binary: NULL, empty, 1B, 2B length-first, 1KB
        let bin_vals: Vec<Option<&[u8]>> = vec![
            None,
            Some(&[]),
            Some(&[0]),
            Some(&[0xFF]),
            Some(&[0, 0]),
            Some(&long_x),
            Some(&long_y),
        ];
        let (bin_data, bin_aux) = encode_binary_column(&bin_vals);
        assert_all_pairs_match_oracle(
            ty(ColumnTypeTag::Binary),
            1,
            1 + bin_vals.len(),
            &bin_data,
            Some(&bin_aux),
        );
        let bin_col =
            DedupKeyColumn::new(ty(ColumnTypeTag::Binary), 1, &bin_data, Some(&bin_aux)).unwrap();
        assert_eq!(bin_col.compare_in_column(0, 1).unwrap(), Ordering::Equal);
        assert_eq!(bin_col.compare_in_column(4, 5).unwrap(), Ordering::Less);
    }

    #[test]
    fn column_top_null_matches_stored_null_for_all_remaining_fixed_types() {
        let cases: [(ColumnTypeTag, Vec<u8>); 15] = [
            (ColumnTypeTag::Boolean, vec![0u8]),
            (ColumnTypeTag::Byte, 0i8.to_le_bytes().to_vec()),
            (ColumnTypeTag::GeoByte, (-1i8).to_le_bytes().to_vec()),
            (ColumnTypeTag::Decimal8, i8::MIN.to_le_bytes().to_vec()),
            (ColumnTypeTag::Short, 0i16.to_le_bytes().to_vec()),
            (ColumnTypeTag::GeoShort, (-1i16).to_le_bytes().to_vec()),
            (ColumnTypeTag::Decimal16, i16::MIN.to_le_bytes().to_vec()),
            (ColumnTypeTag::GeoInt, (-1i32).to_le_bytes().to_vec()),
            (ColumnTypeTag::Decimal32, i32::MIN.to_le_bytes().to_vec()),
            (ColumnTypeTag::Date, i64::MIN.to_le_bytes().to_vec()),
            (ColumnTypeTag::Timestamp, i64::MIN.to_le_bytes().to_vec()),
            (ColumnTypeTag::GeoLong, (-1i64).to_le_bytes().to_vec()),
            (ColumnTypeTag::Decimal64, i64::MIN.to_le_bytes().to_vec()),
            (
                ColumnTypeTag::Long128,
                [i64::MIN.to_le_bytes(), i64::MIN.to_le_bytes()].concat(),
            ),
            (
                ColumnTypeTag::Decimal128,
                [i64::MIN.to_le_bytes(), 0i64.to_le_bytes()].concat(),
            ),
        ];
        for (tag, stored_null) in cases {
            let col_type = ty(tag);
            let col = DedupKeyColumn::new(col_type, 1, &stored_null, None).unwrap();
            assert_eq!(
                col.compare_in_column(0, 1).unwrap(),
                Ordering::Equal,
                "{tag:?}"
            );
            assert_eq!(
                col.compare_in_column(1, 0).unwrap(),
                Ordering::Equal,
                "{tag:?}"
            );

            let mut top = Vec::new();
            append_null_key(&mut top, col_type).unwrap();
            let mut stored = Vec::new();
            append_key_from(&mut stored, col_type, &stored_null, None, 0).unwrap();
            assert_eq!(top, stored, "{tag:?}");
        }
    }

    #[test]
    fn equal_length_variable_payload_ordering() {
        let long_x = vec![b'x'; 1024];
        let long_y = vec![b'y'; 1024];

        // Varchar: 1B inline, 9B inline, and 1KB split values at non-zero offsets
        // (row 4 occupies bytes 0..10 in data so rows 5 and 6 sit at offsets 10 and 1034).
        let vc_vals: Vec<Option<&[u8]>> = vec![
            Some(b"a"),
            Some(b"b"),
            Some(b"123456789"),
            Some(b"12345678a"),
            Some(b"0123456789"),
            Some(&long_x),
            Some(&long_y),
        ];
        let (vc_data, vc_aux) = encode_varchar_column(&vc_vals);
        let vc_col =
            DedupKeyColumn::new(ty(ColumnTypeTag::Varchar), 0, &vc_data, Some(&vc_aux)).unwrap();
        for (lo, hi, label) in [
            (0, 1, "inline 1B"),
            (2, 3, "inline 9B"),
            (5, 6, "split 1KB at non-zero offsets"),
        ] {
            assert_eq!(
                vc_col.compare_in_column(lo, hi).unwrap(),
                Ordering::Less,
                "varchar {label}"
            );
            assert_eq!(
                vc_col.compare_in_column(hi, lo).unwrap(),
                Ordering::Greater,
                "varchar reverse {label}"
            );
        }

        // String: equal-length payloads
        let (str_data, str_aux) = encode_string_column(&[Some("a"), Some("b")]);
        let str_col =
            DedupKeyColumn::new(ty(ColumnTypeTag::String), 0, &str_data, Some(&str_aux)).unwrap();
        assert_eq!(str_col.compare_in_column(0, 1).unwrap(), Ordering::Less);
        assert_eq!(str_col.compare_in_column(1, 0).unwrap(), Ordering::Greater);

        // Binary: 1B and 1KB equal-length payloads
        let bin_vals: Vec<Option<&[u8]>> =
            vec![Some(&[0]), Some(&[0xFF]), Some(&long_x), Some(&long_y)];
        let (bin_data, bin_aux) = encode_binary_column(&bin_vals);
        let bin_col =
            DedupKeyColumn::new(ty(ColumnTypeTag::Binary), 0, &bin_data, Some(&bin_aux)).unwrap();
        assert_eq!(bin_col.compare_in_column(0, 1).unwrap(), Ordering::Less);
        assert_eq!(bin_col.compare_in_column(1, 0).unwrap(), Ordering::Greater);
        assert_eq!(bin_col.compare_in_column(2, 3).unwrap(), Ordering::Less);
        assert_eq!(bin_col.compare_in_column(3, 2).unwrap(), Ordering::Greater);
    }

    #[test]
    fn unsupported_types_rejected() {
        use crate::error::CoreErrorReason;

        for tag in [ColumnTypeTag::Array, ColumnTypeTag::VarcharSlice] {
            let err = DedupKeyColumn::new(ty(tag), 0, &[], Some(&[])).unwrap_err();
            assert!(matches!(err.into_tuple().0, CoreErrorReason::InvalidType));

            let mut out = Vec::new();
            let err = append_key_from(&mut out, ty(tag), &[], Some(&[]), 0).unwrap_err();
            assert!(matches!(err.into_tuple().0, CoreErrorReason::InvalidType));

            let err = append_null_key(&mut out, ty(tag)).unwrap_err();
            assert!(matches!(err.into_tuple().0, CoreErrorReason::InvalidType));
        }
    }

    #[test]
    fn compare_rows_cross_kind_fallback() {
        let int_data: Vec<u8> = [1i32, 2].iter().flat_map(|v| v.to_le_bytes()).collect();
        let long_data: Vec<u8> = [1i64, 2].iter().flat_map(|v| v.to_le_bytes()).collect();
        let int_col = DedupKeyColumn::new(ty(ColumnTypeTag::Int), 1, &int_data, None).unwrap();
        let long_col = DedupKeyColumn::new(ty(ColumnTypeTag::Long), 1, &long_data, None).unwrap();
        for a in 0..3 {
            for b in 0..3 {
                let ka = serialized_row_key(ty(ColumnTypeTag::Int), 1, &int_data, None, a);
                let kb = serialized_row_key(ty(ColumnTypeTag::Long), 1, &long_data, None, b);
                assert_eq!(
                    int_col.compare_rows(a, &long_col, b).unwrap(),
                    ka.cmp(&kb),
                    "int({a}) vs long({b})"
                );
            }
        }

        let (vc_data, vc_aux) = encode_varchar_column(&[None, Some(b"a")]);
        let (str_data, str_aux) = encode_string_column(&[None, Some("a")]);
        let vc_col =
            DedupKeyColumn::new(ty(ColumnTypeTag::Varchar), 0, &vc_data, Some(&vc_aux)).unwrap();
        let str_col =
            DedupKeyColumn::new(ty(ColumnTypeTag::String), 0, &str_data, Some(&str_aux)).unwrap();
        for a in 0..2 {
            for b in 0..2 {
                let ka =
                    serialized_row_key(ty(ColumnTypeTag::Varchar), 0, &vc_data, Some(&vc_aux), a);
                let kb =
                    serialized_row_key(ty(ColumnTypeTag::String), 0, &str_data, Some(&str_aux), b);
                assert_eq!(
                    vc_col.compare_rows(a, &str_col, b).unwrap(),
                    ka.cmp(&kb),
                    "varchar({a}) vs string({b})"
                );
            }
        }
    }

    #[test]
    fn failure_paths_and_malformed_layouts() {
        use crate::error::CoreErrorReason;
        use std::cmp::Ordering;

        let assert_invalid_layout = |res: CoreResult<Ordering>| {
            let err = res.unwrap_err();
            assert!(
                matches!(err.into_tuple().0, CoreErrorReason::InvalidLayout),
                "expected InvalidLayout"
            );
        };

        // Truncated fixed data and row index overflow
        let short_int = DedupKeyColumn::new(ty(ColumnTypeTag::Int), 0, &[1, 2, 3], None).unwrap();
        assert_invalid_layout(short_int.compare_in_column(0, 0));
        assert_invalid_layout(short_int.compare_in_column(usize::MAX, 0));

        // Variable column with aux = None: column-top succeeds, stored row fails
        let vc_no_aux = DedupKeyColumn::new(ty(ColumnTypeTag::Varchar), 1, &[], None).unwrap();
        assert_eq!(vc_no_aux.compare_in_column(0, 0).unwrap(), Ordering::Equal);
        assert_invalid_layout(vc_no_aux.compare_in_column(0, 1));

        let str_no_aux = DedupKeyColumn::new(ty(ColumnTypeTag::String), 0, &[], None).unwrap();
        assert_invalid_layout(str_no_aux.compare_in_column(0, 0));

        // Varchar truncated aux, inline len > 9, split offset out of range, row overflow
        let vc_short_aux =
            DedupKeyColumn::new(ty(ColumnTypeTag::Varchar), 0, &[], Some(&[0u8; 8])).unwrap();
        assert_invalid_layout(vc_short_aux.compare_in_column(0, 0));

        let mut bad_inline = [0u8; 16];
        bad_inline[0] = (10u8 << 4) | 1; // len = 10 > 9 inline
        let vc_bad_inline =
            DedupKeyColumn::new(ty(ColumnTypeTag::Varchar), 0, &[], Some(&bad_inline)).unwrap();
        assert_invalid_layout(vc_bad_inline.compare_in_column(0, 0));

        let mut bad_split = [0u8; 16];
        bad_split[0..4].copy_from_slice(&(12u32 << 4).to_le_bytes());
        bad_split[8..16].copy_from_slice(&(100u64 << 16).to_le_bytes());
        let vc_bad_split =
            DedupKeyColumn::new(ty(ColumnTypeTag::Varchar), 0, &[0u8; 4], Some(&bad_split))
                .unwrap();
        assert_invalid_layout(vc_bad_split.compare_in_column(0, 0));
        assert_invalid_layout(vc_bad_split.compare_in_column(usize::MAX, 0));

        // String: truncated aux, truncated header, length < -1, truncated payload
        let str_short_aux =
            DedupKeyColumn::new(ty(ColumnTypeTag::String), 0, &[], Some(&[0u8; 4])).unwrap();
        assert_invalid_layout(str_short_aux.compare_in_column(0, 0));

        let aux_zero = 0u64.to_le_bytes();
        let str_short_hdr =
            DedupKeyColumn::new(ty(ColumnTypeTag::String), 0, &[0u8; 2], Some(&aux_zero)).unwrap();
        assert_invalid_layout(str_short_hdr.compare_in_column(0, 0));

        let neg_str = (-2i32).to_le_bytes();
        let str_neg =
            DedupKeyColumn::new(ty(ColumnTypeTag::String), 0, &neg_str, Some(&aux_zero)).unwrap();
        assert_invalid_layout(str_neg.compare_in_column(0, 0));

        let trunc_str = 10i32.to_le_bytes();
        let str_trunc =
            DedupKeyColumn::new(ty(ColumnTypeTag::String), 0, &trunc_str, Some(&aux_zero)).unwrap();
        assert_invalid_layout(str_trunc.compare_in_column(0, 0));

        // Binary: length < -1, i64::MAX length, truncated payload
        let neg_bin = (-2i64).to_le_bytes();
        let bin_neg =
            DedupKeyColumn::new(ty(ColumnTypeTag::Binary), 0, &neg_bin, Some(&aux_zero)).unwrap();
        assert_invalid_layout(bin_neg.compare_in_column(0, 0));

        let max_bin = i64::MAX.to_le_bytes();
        let bin_max =
            DedupKeyColumn::new(ty(ColumnTypeTag::Binary), 0, &max_bin, Some(&aux_zero)).unwrap();
        assert_invalid_layout(bin_max.compare_in_column(0, 0));
    }
}
