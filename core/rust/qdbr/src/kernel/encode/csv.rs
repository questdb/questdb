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

//! CSV export batch encoder matching `ExportQueryProcessor` byte for byte.

use crate::kernel::encode::datetime::{
    write_iso_date, write_iso_timestamp_micro, write_iso_timestamp_nano, MAX_DATETIME_LEN,
};
use crate::kernel::encode::escape::{write_char_utf8, write_csv_utf16, write_csv_utf8};
use crate::kernel::encode::values::{
    read_decimal_magnitude, write_decimal_text, write_f32_finite, write_f64_finite, write_geohash,
    write_i32, write_i64, write_ipv4, write_long256, write_symbol, write_uuid, BufWriter,
    PreparedColumn, SymCache, MAX_INLINE_SYM_CACHES,
};
use crate::kernel::encode::{EncodeOutcome, EncodeStatus};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::types::{nulls, tag};
use crate::kernel::simd::Simd as Isa;

/// Encodes `[start_row, start_row + max_rows)` into `out` as QuestDB CSV lines (`\r\n` terminated).
///
/// Stops cleanly on a complete line boundary when `out` cannot hold the next row.
///
/// # Safety
/// Every [`PreparedColumn`] must reference live batch memory for the duration of this call.
#[inline(always)]
pub unsafe fn encode<I: Isa>(
    simd: I,
    cols: &mut [PreparedColumn],
    delimiter: u8,
    start_row: usize,
    max_rows: usize,
    out: &mut BufWriter,
) -> KernelResult<EncodeOutcome> {
    let mut sym_caches = [SymCache::new(); MAX_INLINE_SYM_CACHES];
    let mut rows_written = 0usize;

    for i in 0..max_rows {
        let logical_row = start_row + i;
        let row_start = out.pos();
        let mut is_row_fit = true;

        for (col_idx, col) in cols.iter_mut().enumerate() {
            if col_idx > 0 && !out.push_byte(delimiter) {
                is_row_fit = false;
                break;
            }
            // SAFETY: forwarded to caller.
            if !unsafe { encode_col(simd, col, logical_row, &mut sym_caches, out)? } {
                is_row_fit = false;
                break;
            }
        }

        if is_row_fit && !out.push_bytes(b"\r\n") {
            is_row_fit = false;
        }

        if !is_row_fit {
            out.set_pos(row_start);
            return Ok(EncodeOutcome {
                rows_written,
                bytes_written: row_start,
                status: EncodeStatus::BufferFull,
            });
        }
        // SAFETY: `rows_written < max_rows`.
        unsafe { out.record_row_end(rows_written) };
        rows_written += 1;
    }

    Ok(EncodeOutcome {
        rows_written,
        bytes_written: out.pos(),
        status: EncodeStatus::Ok,
    })
}

#[inline(always)]
unsafe fn encode_col<I: Isa>(
    simd: I,
    col: &mut PreparedColumn,
    logical_row: usize,
    sym_caches: &mut [SymCache; MAX_INLINE_SYM_CACHES],
    out: &mut BufWriter,
) -> KernelResult<bool> {
    match col.tag {
        tag::TIMESTAMP => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(true);
            };
            if v == nulls::LONG {
                return Ok(true);
            }
            if let Some(dst) = out.reserve(MAX_DATETIME_LEN + 2) {
                // SAFETY: `dst` has >= MAX_DATETIME_LEN + 2 writable bytes.
                unsafe {
                    *dst = b'"';
                    let n = if col.ty.is_timestamp_nano() {
                        write_iso_timestamp_nano(v, &mut col.day_cache, dst.add(1))
                    } else {
                        write_iso_timestamp_micro(v, &mut col.day_cache, dst.add(1))
                    };
                    *dst.add(1 + n) = b'"';
                    out.advance(n + 2);
                }
                return Ok(true);
            }
            let mut tmp = [0u8; MAX_DATETIME_LEN + 2];
            tmp[0] = b'"';
            let n = if col.ty.is_timestamp_nano() {
                unsafe { write_iso_timestamp_nano(v, &mut col.day_cache, tmp.as_mut_ptr().add(1)) }
            } else {
                unsafe { write_iso_timestamp_micro(v, &mut col.day_cache, tmp.as_mut_ptr().add(1)) }
            };
            tmp[1 + n] = b'"';
            Ok(out.push_bytes(&tmp[..n + 2]))
        }
        tag::INT => {
            let Some(v) = (unsafe { col.read_fixed::<i32>(logical_row)? }) else {
                return Ok(true);
            };
            if v == nulls::INT {
                return Ok(true);
            }
            Ok(write_i32(v, out))
        }
        tag::LONG => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(true);
            };
            if v == nulls::LONG {
                return Ok(true);
            }
            Ok(write_i64(v, out))
        }
        tag::DOUBLE => {
            let Some(v) = (unsafe { col.read_fixed::<f64>(logical_row)? }) else {
                return Ok(true);
            };
            if !v.is_finite() {
                return Ok(true);
            }
            Ok(write_f64_finite(v, out))
        }
        tag::FLOAT => {
            let Some(v) = (unsafe { col.read_fixed::<f32>(logical_row)? }) else {
                return Ok(true);
            };
            if !v.is_finite() {
                return Ok(true);
            }
            Ok(write_f32_finite(v, out))
        }
        tag::VARCHAR => {
            let Some(bytes) = (unsafe { col.read_varchar(logical_row)? }) else {
                return Ok(true);
            };
            if !out.push_byte(b'"') {
                return Ok(false);
            }
            if !write_csv_utf8(simd, bytes, out) {
                return Ok(false);
            }
            Ok(out.push_byte(b'"'))
        }
        tag::SYMBOL => {
            let saved = out.pos();
            if !out.push_byte(b'"') {
                return Ok(false);
            }
            match unsafe { write_symbol::<I, 1>(simd, col, logical_row, sym_caches, out)? } {
                None => {
                    out.set_pos(saved);
                    Ok(true)
                }
                Some(true) => Ok(out.push_byte(b'"')),
                Some(false) => Ok(false),
            }
        }
        tag::STRING | tag::ARRAY_STRING => {
            let Some(units) = (unsafe { col.read_string(logical_row)? }) else {
                return Ok(true);
            };
            if !out.push_byte(b'"') {
                return Ok(false);
            }
            if !write_csv_utf16(simd, units, out) {
                return Ok(false);
            }
            Ok(out.push_byte(b'"'))
        }
        tag::BOOLEAN => {
            let v = unsafe { col.read_fixed::<u8>(logical_row)? }.unwrap_or(0);
            Ok(out.push_bytes(if v != 0 { b"true" } else { b"false" }))
        }
        tag::BYTE => {
            let v = unsafe { col.read_fixed::<i8>(logical_row)? }.unwrap_or(0);
            Ok(write_i32(v as i32, out))
        }
        tag::SHORT => {
            let v = unsafe { col.read_fixed::<i16>(logical_row)? }.unwrap_or(0);
            Ok(write_i32(v as i32, out))
        }
        tag::CHAR => {
            let c = unsafe { col.read_fixed::<u16>(logical_row)? }.unwrap_or(0);
            if c == 0 {
                return Ok(true);
            }
            Ok(write_char_utf8(c, out))
        }
        tag::DATE => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(true);
            };
            if v == nulls::LONG {
                return Ok(true);
            }
            if let Some(dst) = out.reserve(MAX_DATETIME_LEN + 2) {
                unsafe {
                    *dst = b'"';
                    let n = write_iso_date(v, &mut col.day_cache, dst.add(1));
                    *dst.add(1 + n) = b'"';
                    out.advance(n + 2);
                }
                return Ok(true);
            }
            let mut tmp = [0u8; MAX_DATETIME_LEN + 2];
            tmp[0] = b'"';
            let n = unsafe { write_iso_date(v, &mut col.day_cache, tmp.as_mut_ptr().add(1)) };
            tmp[1 + n] = b'"';
            Ok(out.push_bytes(&tmp[..n + 2]))
        }
        tag::UUID => {
            let Some([lo, hi]) = (unsafe { col.read_fixed::<[u64; 2]>(logical_row)? }) else {
                return Ok(true);
            };
            if lo == nulls::LONG as u64 && hi == nulls::LONG as u64 {
                return Ok(true);
            }
            Ok(write_uuid(simd, lo, hi, out))
        }
        tag::IPV4 => {
            let Some(v) = (unsafe { col.read_fixed::<u32>(logical_row)? }) else {
                return Ok(true);
            };
            if v == 0 {
                return Ok(true);
            }
            Ok(write_ipv4(v, out))
        }
        tag::LONG256 => {
            let Some(words) = (unsafe { col.read_fixed::<[u64; 4]>(logical_row)? }) else {
                return Ok(true);
            };
            if words == [nulls::LONG as u64; 4] {
                return Ok(true);
            }
            Ok(write_long256(words, out))
        }
        tag::GEOBYTE | tag::GEOSHORT | tag::GEOINT | tag::GEOLONG => {
            // `ExportQueryProcessor.putGeoHashStringValue` writes unquoted `null` for GeoHashes.NULL
            // and quoted geohash text for non-null values.
            let v: i64 = match col.tag {
                tag::GEOBYTE => unsafe { col.read_fixed::<i8>(logical_row)? }
                    .map(i64::from)
                    .unwrap_or(-1),
                tag::GEOSHORT => unsafe { col.read_fixed::<i16>(logical_row)? }
                    .map(i64::from)
                    .unwrap_or(-1),
                tag::GEOINT => unsafe { col.read_fixed::<i32>(logical_row)? }
                    .map(i64::from)
                    .unwrap_or(-1),
                _ => unsafe { col.read_fixed::<i64>(logical_row)? }.unwrap_or(-1),
            };
            if v == -1 {
                return Ok(out.push_bytes(b"null"));
            }
            Ok(out.push_byte(b'"')
                && write_geohash(v, col.geohash_bits, out)
                && out.push_byte(b'"'))
        }
        tag::DECIMAL8
        | tag::DECIMAL16
        | tag::DECIMAL32
        | tag::DECIMAL64
        | tag::DECIMAL128
        | tag::DECIMAL256 => {
            let Some((is_neg, mag)) = (unsafe { read_decimal_magnitude(col, logical_row)? }) else {
                return Ok(true);
            };
            Ok(out.push_byte(b'"')
                && write_decimal_text(is_neg, mag, col.decimal_scale as usize, out)
                && out.push_byte(b'"'))
        }
        tag::NULL | tag::BINARY | tag::RECORD => Ok(true),
        _ => Ok(false),
    }
}
