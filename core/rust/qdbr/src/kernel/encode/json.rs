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

//! HTTP JSON `dataset` array batch encoder matching `JsonQueryProcessorState` byte for byte.

use crate::kernel::encode::datetime::{
    write_iso_date, write_iso_timestamp_micro, write_iso_timestamp_nano, MAX_DATETIME_LEN,
};
use crate::kernel::encode::escape::{write_json_char, write_json_utf16, write_json_utf8};
use crate::kernel::encode::values::{
    read_decimal_value, write_decimal_text, write_f32_finite, write_f64_finite, write_geohash,
    write_i32, write_i64, write_ipv4, write_long256, write_symbol, write_uuid, BufWriter, ColWrite,
    PreparedColumn, SymCachePool,
};
use crate::kernel::encode::{EncodeOutcome, EncodeStatus};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::types::{nulls, tag};
use crate::kernel::simd::Simd as Isa;

/// Encodes `[start_row, start_row + max_rows)` into `out` as JSON dataset rows (`[v0,v1,...]`).
///
/// Emits a leading `,` before row 0 when `has_preceding_row` is true, and `,` between
/// consecutive encoded rows. Stops cleanly on a complete row boundary on buffer overflow.
///
/// # Safety
/// Every [`PreparedColumn`] must reference live batch memory for the duration of this call.
#[inline(always)]
pub unsafe fn encode<I: Isa>(
    simd: I,
    cols: &mut [PreparedColumn],
    is_quote_large_num: bool,
    has_preceding_row: bool,
    start_row: usize,
    max_rows: usize,
    out: &mut BufWriter,
) -> KernelResult<EncodeOutcome> {
    let mut sym_caches = SymCachePool::for_cols(cols);
    let mut rows_written = 0usize;

    for i in 0..max_rows {
        let logical_row = start_row + i;
        let row_start = out.pos();
        let mut is_row_fit = true;

        if has_preceding_row || rows_written > 0 {
            if !out.push_bytes(b",[") {
                is_row_fit = false;
            }
        } else if !out.push_byte(b'[') {
            is_row_fit = false;
        }

        if is_row_fit {
            for (col_idx, col) in cols.iter_mut().enumerate() {
                if col_idx > 0 && !out.push_byte(b',') {
                    is_row_fit = false;
                    break;
                }
                // SAFETY: forwarded to caller.
                match unsafe {
                    encode_col(
                        simd,
                        col,
                        logical_row,
                        is_quote_large_num,
                        &mut sym_caches,
                        out,
                    )?
                } {
                    ColWrite::Written => {}
                    ColWrite::BufferFull => {
                        is_row_fit = false;
                        break;
                    }
                    ColWrite::Fallback => {
                        out.set_pos(row_start);
                        return Ok(EncodeOutcome {
                            rows_written,
                            bytes_written: row_start,
                            status: if rows_written > 0 {
                                EncodeStatus::BufferFull
                            } else {
                                EncodeStatus::Fallback
                            },
                        });
                    }
                }
            }
        }

        if is_row_fit && !out.push_byte(b']') {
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
    is_quote_large_num: bool,
    sym_caches: &mut SymCachePool,
    out: &mut BufWriter,
) -> KernelResult<ColWrite> {
    match col.tag {
        tag::TIMESTAMP => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            };
            if v == nulls::LONG {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            }
            if let Some(dst) = out.reserve(MAX_DATETIME_LEN + 2) {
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
                return Ok(ColWrite::Written);
            }
            let mut tmp = [0u8; MAX_DATETIME_LEN + 2];
            tmp[0] = b'"';
            let n = if col.ty.is_timestamp_nano() {
                unsafe { write_iso_timestamp_nano(v, &mut col.day_cache, tmp.as_mut_ptr().add(1)) }
            } else {
                unsafe { write_iso_timestamp_micro(v, &mut col.day_cache, tmp.as_mut_ptr().add(1)) }
            };
            tmp[1 + n] = b'"';
            Ok(ColWrite::from_fit(out.push_bytes(&tmp[..n + 2])))
        }
        tag::INT => {
            let Some(v) = (unsafe { col.read_fixed::<i32>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            };
            if v == nulls::INT {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            }
            Ok(ColWrite::from_fit(write_i32(v, out)))
        }
        tag::LONG => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            };
            if v == nulls::LONG {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            }
            if is_quote_large_num {
                Ok(ColWrite::from_fit(
                    out.push_byte(b'"') && write_i64(v, out) && out.push_byte(b'"'),
                ))
            } else {
                Ok(ColWrite::from_fit(write_i64(v, out)))
            }
        }
        tag::DOUBLE => {
            let Some(v) = (unsafe { col.read_fixed::<f64>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            };
            if !v.is_finite() {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            }
            Ok(ColWrite::from_fit(write_f64_finite(v, out)))
        }
        tag::FLOAT => {
            let Some(v) = (unsafe { col.read_fixed::<f32>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            };
            if !v.is_finite() {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            }
            Ok(ColWrite::from_fit(write_f32_finite(v, out)))
        }
        tag::VARCHAR => {
            let Some(bytes) = (unsafe { col.read_varchar(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            };
            if !out.push_byte(b'"') {
                return Ok(ColWrite::BufferFull);
            }
            if !write_json_utf8(simd, bytes, out) {
                return Ok(ColWrite::BufferFull);
            }
            Ok(ColWrite::from_fit(out.push_byte(b'"')))
        }
        tag::SYMBOL => {
            let saved = out.pos();
            if !out.push_byte(b'"') {
                return Ok(ColWrite::BufferFull);
            }
            match unsafe { write_symbol::<I, 2>(simd, col, logical_row, sym_caches, out)? } {
                None => {
                    out.set_pos(saved);
                    Ok(ColWrite::from_fit(out.push_bytes(b"null")))
                }
                Some(true) => Ok(ColWrite::from_fit(out.push_byte(b'"'))),
                Some(false) => Ok(ColWrite::BufferFull),
            }
        }
        tag::STRING | tag::ARRAY_STRING => {
            let Some(units) = (unsafe { col.read_string(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            };
            if !out.push_byte(b'"') {
                return Ok(ColWrite::BufferFull);
            }
            if !write_json_utf16(simd, units, out) {
                return Ok(ColWrite::BufferFull);
            }
            Ok(ColWrite::from_fit(out.push_byte(b'"')))
        }
        tag::BOOLEAN => {
            let v = unsafe { col.read_fixed::<u8>(logical_row)? }.unwrap_or(0);
            Ok(ColWrite::from_fit(out.push_bytes(if v != 0 {
                b"true"
            } else {
                b"false"
            })))
        }
        tag::BYTE => {
            let v = unsafe { col.read_fixed::<i8>(logical_row)? }.unwrap_or(0);
            Ok(ColWrite::from_fit(write_i32(v as i32, out)))
        }
        tag::SHORT => {
            let v = unsafe { col.read_fixed::<i16>(logical_row)? }.unwrap_or(0);
            Ok(ColWrite::from_fit(write_i32(v as i32, out)))
        }
        tag::CHAR => {
            let c = unsafe { col.read_fixed::<u16>(logical_row)? }.unwrap_or(0);
            Ok(ColWrite::from_fit(write_json_char(c, out)))
        }
        tag::DATE => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            };
            if v == nulls::LONG {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            }
            if let Some(dst) = out.reserve(MAX_DATETIME_LEN + 2) {
                unsafe {
                    *dst = b'"';
                    let n = write_iso_date(v, &mut col.day_cache, dst.add(1));
                    *dst.add(1 + n) = b'"';
                    out.advance(n + 2);
                }
                return Ok(ColWrite::Written);
            }
            let mut tmp = [0u8; MAX_DATETIME_LEN + 2];
            tmp[0] = b'"';
            let n = unsafe { write_iso_date(v, &mut col.day_cache, tmp.as_mut_ptr().add(1)) };
            tmp[1 + n] = b'"';
            Ok(ColWrite::from_fit(out.push_bytes(&tmp[..n + 2])))
        }
        tag::UUID => {
            let Some([lo, hi]) = (unsafe { col.read_fixed::<[u64; 2]>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            };
            if lo == nulls::LONG as u64 && hi == nulls::LONG as u64 {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            }
            Ok(ColWrite::from_fit(
                out.push_byte(b'"') && write_uuid(simd, lo, hi, out) && out.push_byte(b'"'),
            ))
        }
        tag::IPV4 => {
            let Some(v) = (unsafe { col.read_fixed::<u32>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            };
            if v == 0 {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            }
            Ok(ColWrite::from_fit(
                out.push_byte(b'"') && write_ipv4(v, out) && out.push_byte(b'"'),
            ))
        }
        tag::LONG256 => {
            // `JsonQueryProcessorState.putLong256Value` always wraps in quotes, so NULL emits `""`.
            let Some(words) = (unsafe { col.read_fixed::<[u64; 4]>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_bytes(b"\"\"")));
            };
            if words == [nulls::LONG as u64; 4] {
                return Ok(ColWrite::from_fit(out.push_bytes(b"\"\"")));
            }
            Ok(ColWrite::from_fit(
                out.push_byte(b'"') && write_long256(simd, words, out) && out.push_byte(b'"'),
            ))
        }
        tag::GEOBYTE | tag::GEOSHORT | tag::GEOINT | tag::GEOLONG => {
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
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            }
            Ok(ColWrite::from_fit(
                out.push_byte(b'"')
                    && write_geohash(v, col.geohash_bits, out)
                    && out.push_byte(b'"'),
            ))
        }
        tag::DECIMAL8
        | tag::DECIMAL16
        | tag::DECIMAL32
        | tag::DECIMAL64
        | tag::DECIMAL128
        | tag::DECIMAL256 => {
            let Some(val) = (unsafe { read_decimal_value(col, logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_bytes(b"null")));
            };
            Ok(ColWrite::from_fit(
                out.push_byte(b'"')
                    && write_decimal_text(val, col.decimal_scale as usize, out)
                    && out.push_byte(b'"'),
            ))
        }
        tag::BINARY => Ok(ColWrite::from_fit(out.push_bytes(b"[]"))),
        tag::NULL | tag::RECORD => Ok(ColWrite::from_fit(out.push_bytes(b"null"))),
        _ => Ok(ColWrite::Fallback),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::encode::datetime::DayCache;
    use crate::kernel::encode::values::RowMap;
    use crate::kernel::expr::input::layout;
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::simd::{dispatch, SimdTask, Tier};

    #[test]
    fn unrecognized_tag_returns_fallback_not_buffer_full() {
        struct JsonTask<'a> {
            cols: &'a mut [PreparedColumn],
            buf: &'a mut [u8],
        }
        impl SimdTask for JsonTask<'_> {
            type Output = KernelResult<EncodeOutcome>;
            #[inline(always)]
            fn run<S: Isa>(self, simd: S) -> KernelResult<EncodeOutcome> {
                let mut writer = unsafe {
                    BufWriter::new(
                        self.buf.as_mut_ptr(),
                        self.buf.len(),
                        std::ptr::null_mut(),
                        0,
                    )
                };
                unsafe { encode(simd, self.cols, false, false, 0, 2, &mut writer) }
            }
        }

        let mut bad_col = PreparedColumn {
            ty: SqlType::of(tag::INTERVAL as i32),
            tag: 255,
            layout: layout::ABSENT,
            is_binary: false,
            map: RowMap::Constant(0),
            data: std::ptr::null(),
            data_size: 0,
            aux: std::ptr::null(),
            aux_size: 0,
            symbols: None,
            day_cache: DayCache::new(),
            sym_cache_slot: u8::MAX,
            geohash_bits: 0,
            decimal_scale: 0,
        };
        let mut buf = [0u8; 256];
        let res = dispatch(
            Tier::detect(),
            JsonTask {
                cols: std::slice::from_mut(&mut bad_col),
                buf: &mut buf,
            },
        )
        .unwrap();
        assert_eq!(res.status, EncodeStatus::Fallback);
        assert_eq!(res.rows_written, 0);
        assert_eq!(res.bytes_written, 0);
    }
}
