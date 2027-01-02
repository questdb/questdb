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

use super::*;
use crate::kernel::expr::input::layout;
use crate::kernel::expr::symbols::SymbolsDesc;
use crate::kernel::expr::types::{nulls, tag, SqlType};

fn fixed_col<T>(ty: SqlType, values: &[T]) -> ColumnDesc {
    ColumnDesc {
        layout: layout::FIXED,
        ty: ty.code(),
        data: values.as_ptr() as u64,
        data_size: std::mem::size_of_val(values) as u64,
        aux: 0,
        aux_size: 0,
        index: 0,
        identity_start: 0,
        identity_step: 1,
        errors: 0,
        error_count: 0,
        symbols: 0,
        slice_pages: 0,
        slice_pages_count: 0,
    }
}

struct OwnedVarchar {
    aux: Vec<u8>,
    data: Vec<u8>,
}

impl OwnedVarchar {
    fn from_opts(vals: &[Option<&[u8]>]) -> Self {
        let mut aux = Vec::with_capacity(vals.len() * 16);
        let mut data = Vec::new();
        for val in vals {
            let mut entry = [0u8; 16];
            match val {
                None => {
                    entry[0] = 4; // NULL
                    let off = data.len() as u64;
                    entry[10..16].copy_from_slice(&off.to_le_bytes()[..6]);
                }
                Some(bytes) if bytes.len() <= 9 => {
                    let is_ascii = bytes.iter().all(|&b| b < 0x80);
                    let flags = 1u8 | if is_ascii { 2 } else { 0 };
                    entry[0] = ((bytes.len() as u8) << 4) | flags;
                    entry[1..1 + bytes.len()].copy_from_slice(bytes);
                    let off = data.len() as u64;
                    entry[10..16].copy_from_slice(&off.to_le_bytes()[..6]);
                }
                Some(bytes) => {
                    let is_ascii = bytes.iter().all(|&b| b < 0x80);
                    let flags = if is_ascii { 2u32 } else { 0u32 };
                    let hdr = ((bytes.len() as u32) << 4) | flags;
                    entry[0..4].copy_from_slice(&hdr.to_le_bytes());
                    entry[4..10].copy_from_slice(&bytes[..6]);
                    let off = data.len() as u64;
                    entry[10..16].copy_from_slice(&off.to_le_bytes()[..6]);
                    data.extend_from_slice(bytes);
                }
            }
            aux.extend_from_slice(&entry);
        }
        Self { aux, data }
    }

    fn desc(&self) -> ColumnDesc {
        ColumnDesc {
            layout: layout::VARCHAR,
            ty: SqlType::VARCHAR.code(),
            data: if self.data.is_empty() {
                0
            } else {
                self.data.as_ptr() as u64
            },
            data_size: self.data.len() as u64,
            aux: self.aux.as_ptr() as u64,
            aux_size: self.aux.len() as u64,
            index: 0,
            identity_start: 0,
            identity_step: 1,
            errors: 0,
            error_count: 0,
            symbols: 0,
            slice_pages: 0,
            slice_pages_count: 0,
        }
    }
}

struct OwnedVarcharSlice {
    aux: Vec<[u64; 2]>,
    backing: Vec<Vec<u8>>,
}

impl OwnedVarcharSlice {
    fn from_opts(vals: &[Option<&[u8]>]) -> Self {
        let backing: Vec<Vec<u8>> = vals
            .iter()
            .map(|o| o.map(|s| s.to_vec()).unwrap_or_default())
            .collect();
        let mut aux = Vec::with_capacity(vals.len());
        for (i, val) in vals.iter().enumerate() {
            match val {
                None => aux.push([4, 0]),
                Some(bytes) => {
                    let is_ascii = bytes.iter().all(|&b| b < 0x80);
                    let flags = if is_ascii { 2u64 } else { 0u64 };
                    let low = ((bytes.len() as u64) << 4) | flags;
                    let addr = if bytes.is_empty() {
                        0
                    } else {
                        backing[i].as_ptr() as u64
                    };
                    aux.push([low, addr]);
                }
            }
        }
        Self { aux, backing }
    }

    fn desc(&self) -> ColumnDesc {
        let _ = &self.backing;
        ColumnDesc {
            layout: layout::VARCHAR_SLICE,
            ty: SqlType::VARCHAR.code(),
            data: 0,
            data_size: 0,
            aux: self.aux.as_ptr() as u64,
            aux_size: (self.aux.len() * 16) as u64,
            index: 0,
            identity_start: 0,
            identity_step: 1,
            errors: 0,
            error_count: 0,
            symbols: 0,
            slice_pages: 0,
            slice_pages_count: 0,
        }
    }
}

struct OwnedString {
    aux: Vec<u64>,
    data: Vec<u8>,
}

impl OwnedString {
    fn from_utf16(vals: &[Option<&[u16]>]) -> Self {
        let mut aux = Vec::with_capacity(vals.len());
        let mut data = Vec::new();
        for val in vals {
            aux.push(data.len() as u64);
            match val {
                None => data.extend_from_slice(&(-1i32).to_le_bytes()),
                Some(units) => {
                    data.extend_from_slice(&(units.len() as i32).to_le_bytes());
                    for &u in *units {
                        data.extend_from_slice(&u.to_le_bytes());
                    }
                }
            }
        }
        Self { aux, data }
    }

    fn from_strs(vals: &[Option<&str>]) -> Self {
        let encoded: Vec<Option<Vec<u16>>> = vals
            .iter()
            .map(|o| o.map(|s| s.encode_utf16().collect()))
            .collect();
        let refs: Vec<Option<&[u16]>> = encoded.iter().map(|o| o.as_deref()).collect();
        Self::from_utf16(&refs)
    }

    fn desc(&self) -> ColumnDesc {
        ColumnDesc {
            layout: layout::STRING,
            ty: SqlType::STRING.code(),
            data: self.data.as_ptr() as u64,
            data_size: self.data.len() as u64,
            aux: self.aux.as_ptr() as u64,
            aux_size: (self.aux.len() * 8) as u64,
            index: 0,
            identity_start: 0,
            identity_step: 1,
            errors: 0,
            error_count: 0,
            symbols: 0,
            slice_pages: 0,
            slice_pages_count: 0,
        }
    }
}

struct OwnedSymbols {
    strings: OwnedString,
    keys: Vec<i32>,
    sym_desc: SymbolsDesc,
}

impl OwnedSymbols {
    fn new(dict: &[&str], keys: Vec<i32>) -> Self {
        let opts: Vec<Option<&str>> = dict.iter().map(|&s| Some(s)).collect();
        let strings = OwnedString::from_strs(&opts);
        let sym_desc = SymbolsDesc {
            offsets: strings.aux.as_ptr() as u64,
            values: strings.data.as_ptr() as u64,
            values_size: strings.data.len() as u64,
            id: 1,
            generation: 1,
            count: dict.len() as i32,
            flags: 1,
            lookups: 0,
            lookup_count: 0,
            symbol_map: 0,
        };
        Self { strings, keys, sym_desc }
    }

    fn desc(&self) -> ColumnDesc {
        let _ = &self.strings;
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::SYMBOL.code(),
            data: self.keys.as_ptr() as u64,
            data_size: (self.keys.len() * 4) as u64,
            aux: 0,
            aux_size: 0,
            index: 0,
            identity_start: 0,
            identity_step: 1,
            errors: 0,
            error_count: 0,
            symbols: &self.sym_desc as *const SymbolsDesc as u64,
            slice_pages: 0,
            slice_pages_count: 0,
        }
    }
}

fn parse_pg_data_rows(mut bytes: &[u8]) -> Vec<Vec<Option<Vec<u8>>>> {
    let mut rows = Vec::new();
    while !bytes.is_empty() {
        assert_eq!(bytes[0], b'D');
        let msg_len = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
        let payload = &bytes[5..1 + msg_len];
        bytes = &bytes[1 + msg_len..];
        let col_count = u16::from_be_bytes(payload[0..2].try_into().unwrap()) as usize;
        let mut p = 2usize;
        let mut row = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            let col_len = i32::from_be_bytes(payload[p..p + 4].try_into().unwrap());
            p += 4;
            if col_len < 0 {
                assert_eq!(col_len, -1);
                row.push(None);
            } else {
                let len = col_len as usize;
                row.push(Some(payload[p..p + len].to_vec()));
                p += len;
            }
        }
        assert_eq!(p, payload.len());
        rows.push(row);
    }
    rows
}

fn encode_all(
    cols: &[ColumnDesc],
    specs: &[EncodeColSpec],
    options: EncodeOptions,
    rows: usize,
) -> Vec<u8> {
    let mut out = vec![0u8; 64 * 1024];
    let res = unsafe { encode_batch(cols, specs, options, 0, rows, &mut out) }.unwrap();
    assert_eq!(res.status, EncodeStatus::Ok);
    assert_eq!(res.rows_written, rows);
    out.truncate(res.bytes_written);
    out
}

#[test]
fn test_pg_text_and_binary_all_scalar_types() {
    let ts: [i64; 4] = [
        1_704_067_200_123_456, // 2024-01-01 00:00:00.123456
        -1,                    // 1969-12-31 23:59:59.999999
        0,                     // 1970-01-01 00:00:00.000000
        nulls::LONG,
    ];
    let ts_ns: [i64; 4] = [
        1_704_067_200_123_456_789,
        -500, // pre-1970 sub-microsecond
        1_704_067_200_000_000_001,
        nulls::LONG,
    ];
    let dates: [i64; 4] = [1_704_067_200_123, -1, 0, nulls::LONG];
    let bools: [u8; 4] = [1, 0, 1, 0];
    let bytes_col: [i8; 4] = [0, -128, 127, 42];
    let shorts: [i16; 4] = [0, -32768, 32767, -7];
    let chars: [u16; 4] = [b'A' as u16, 0x00E9, 0xD800, 0]; // 'A', e-acute, lone surrogate -> '?', NULL
    let ints: [i32; 4] = [0, -1, i32::MAX, nulls::INT];
    let longs: [i64; 4] = [0, -1, i64::MAX, nulls::LONG];
    let floats: [f32; 4] = [1.5, -0.0, f32::INFINITY, f32::NAN];
    let doubles: [f64; 4] = [std::f64::consts::PI, -0.0, f64::NEG_INFINITY, f64::NAN];
    let ipv4s: [u32; 4] = [0xC0A8_0101, 0x0102_0304, 0xFFFF_FFFF, 0];
    let uuids: [[u64; 2]; 4] = [
        [0xbb6d_6bb9_bd38_0a11, 0x00ee_bc99_9c0b_4ef8],
        [0, 0],
        [u64::MAX, u64::MAX],
        [nulls::LONG as u64, nulls::LONG as u64],
    ];
    let l256s: [[u64; 4]; 4] = [
        [0, 0, 0, 0],
        [0x0f, 0, 0, 0],
        [1, 2, 3, 4],
        [nulls::LONG as u64; 4],
    ];
    let geo_chars: [i32; 4] = [0x15555, 0, 0x3fffff, -1]; // 20 bits (4 base32 chars)
    let geo_bits: [i8; 4] = [0b1010, 0, 0b1111, -1]; // 4 bits (binary)
    let dec32: [i32; 4] = [12345, -5, 0, i32::MIN]; // DECIMAL(9, 3)
    let vc = OwnedVarchar::from_opts(&[
        Some(b"short"),
        Some(b"a long utf8 string > 9 bytes \xF0\x9F\x98\x80"),
        Some(b""),
        None,
    ]);
    let st = OwnedString::from_strs(&[Some("hello"), Some("world\u{1F600}"), Some(""), None]);
    let sy = OwnedSymbols::new(&["AA", "BB\u{00E9}"], vec![0, 1, 0, -1]);

    let cols = [
        fixed_col(SqlType::TIMESTAMP_MICRO, &ts),
        fixed_col(SqlType::TIMESTAMP_NANO, &ts_ns),
        fixed_col(SqlType::DATE, &dates),
        fixed_col(SqlType::BOOLEAN, &bools),
        fixed_col(SqlType::BYTE, &bytes_col),
        fixed_col(SqlType::SHORT, &shorts),
        fixed_col(SqlType::CHAR, &chars),
        fixed_col(SqlType::INT, &ints),
        fixed_col(SqlType::LONG, &longs),
        fixed_col(SqlType::FLOAT, &floats),
        fixed_col(SqlType::DOUBLE, &doubles),
        fixed_col(SqlType::IPV4, &ipv4s),
        fixed_col(SqlType::UUID, &uuids),
        fixed_col(SqlType::LONG256, &l256s),
        fixed_col(SqlType::geohash(20), &geo_chars),
        fixed_col(SqlType::geohash(4), &geo_bits),
        fixed_col(SqlType::decimal(9, 3), &dec32),
        vc.desc(),
        st.desc(),
        sy.desc(),
    ];

    // PG Text
    let specs_txt: Vec<EncodeColSpec> = (0..cols.len())
        .map(|i| EncodeColSpec { col_index: i as i32, flags: 0 })
        .collect();
    let txt_opts = EncodeOptions {
        format: Format::Pg,
        is_quote_large_num: false,
        has_preceding_row: false,
        csv_delimiter: b',',
    };
    let txt_bytes = encode_all(&cols, &specs_txt, txt_opts, 4);
    let parsed_txt = parse_pg_data_rows(&txt_bytes);
    assert_eq!(parsed_txt.len(), 4);

    let as_str = |r: usize, c: usize| -> Option<String> {
        parsed_txt[r][c]
            .as_ref()
            .map(|b| String::from_utf8(b.clone()).unwrap())
    };
    assert_eq!(as_str(0, 0).as_deref(), Some("2024-01-01 00:00:00.123456"));
    assert_eq!(as_str(1, 0).as_deref(), Some("1969-12-31 23:59:59.999999"));
    assert_eq!(as_str(2, 0).as_deref(), Some("1970-01-01 00:00:00.000000"));
    assert_eq!(as_str(3, 0), None);
    assert_eq!(as_str(0, 1).as_deref(), Some("2024-01-01 00:00:00.123456"));
    assert_eq!(as_str(1, 1).as_deref(), Some("1969-12-31 23:59:59.999999"));
    assert_eq!(as_str(0, 2).as_deref(), Some("2024-01-01 00:00:00.123"));
    assert_eq!(as_str(1, 2).as_deref(), Some("1969-12-31 23:59:59.999"));
    assert_eq!(as_str(0, 3).as_deref(), Some("t"));
    assert_eq!(as_str(1, 3).as_deref(), Some("f"));
    assert_eq!(as_str(1, 4).as_deref(), Some("-128"));
    assert_eq!(as_str(1, 5).as_deref(), Some("-32768"));
    assert_eq!(as_str(0, 6).as_deref(), Some("A"));
    assert_eq!(as_str(1, 6).as_deref(), Some("\u{00E9}"));
    assert_eq!(as_str(2, 6).as_deref(), Some("?"));
    assert_eq!(as_str(3, 6), None);
    assert_eq!(as_str(3, 7), None);
    assert_eq!(as_str(3, 8), None);
    assert_eq!(as_str(0, 9).as_deref(), Some("1.5"));
    assert_eq!(as_str(1, 9).as_deref(), Some("-0.0"));
    assert_eq!(as_str(2, 9), None); // +Inf -> NULL
    assert_eq!(as_str(3, 9), None); // NaN -> NULL
    assert_eq!(as_str(0, 10).as_deref(), Some("3.141592653589793"));
    assert_eq!(as_str(1, 10).as_deref(), Some("-0.0"));
    assert_eq!(as_str(2, 10), None); // -Inf -> NULL
    assert_eq!(as_str(3, 10), None); // NaN -> NULL
    assert_eq!(as_str(0, 11).as_deref(), Some("192.168.1.1"));
    assert_eq!(as_str(3, 11), None);
    assert_eq!(
        as_str(0, 12).as_deref(),
        Some("00eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
    );
    assert_eq!(as_str(3, 12), None);
    assert_eq!(as_str(0, 13).as_deref(), Some("0x00"));
    assert_eq!(as_str(1, 13).as_deref(), Some("0x0f"));
    assert_eq!(as_str(3, 13), None);
    assert_eq!(as_str(1, 14).as_deref(), Some("0000"));
    assert_eq!(as_str(3, 14), None);
    assert_eq!(as_str(0, 15).as_deref(), Some("1010"));
    assert_eq!(as_str(3, 15), None);
    assert_eq!(as_str(0, 16).as_deref(), Some("12.345"));
    assert_eq!(as_str(1, 16).as_deref(), Some("-0.005"));
    assert_eq!(as_str(2, 16).as_deref(), Some("0.000"));
    assert_eq!(as_str(3, 16), None);
    assert_eq!(as_str(0, 17).as_deref(), Some("short"));
    assert_eq!(
        as_str(1, 17).as_deref(),
        Some("a long utf8 string > 9 bytes \u{1F600}")
    );
    assert_eq!(as_str(2, 17).as_deref(), Some(""));
    assert_eq!(as_str(3, 17), None);
    assert_eq!(as_str(1, 18).as_deref(), Some("world\u{1F600}"));
    assert_eq!(as_str(3, 18), None);
    assert_eq!(as_str(0, 19).as_deref(), Some("AA"));
    assert_eq!(as_str(1, 19).as_deref(), Some("BB\u{00E9}"));
    assert_eq!(as_str(3, 19), None);

    // PG Binary
    let specs_bin: Vec<EncodeColSpec> = (0..cols.len())
        .map(|i| EncodeColSpec { col_index: i as i32, flags: COL_FLAG_PG_BINARY })
        .collect();
    let bin_bytes = encode_all(&cols, &specs_bin, txt_opts, 4);
    let parsed_bin = parse_pg_data_rows(&bin_bytes);
    assert_eq!(parsed_bin.len(), 4);
    // Timestamp micro: value - PG_EPOCH_OFFSET_USEC
    assert_eq!(
        parsed_bin[0][0].as_deref(),
        Some(&(1_704_067_200_123_456i64 - 946_684_800_000_000i64).to_be_bytes()[..])
    );
    // Timestamp nano: truncates toward zero (-500 / 1000 == 0)
    assert_eq!(
        parsed_bin[1][1].as_deref(),
        Some(&(-946_684_800_000_000i64).to_be_bytes()[..])
    );
    // Byte sent as 2-byte signed BE short
    assert_eq!(
        parsed_bin[1][4].as_deref(),
        Some(&(-128i16).to_be_bytes()[..])
    );
    // Double -0.0 preserves sign bit
    assert_eq!(
        parsed_bin[1][10].as_deref(),
        Some(&(-0.0f64).to_bits().to_be_bytes()[..])
    );
    assert_eq!(parsed_bin[2][10], None); // -Inf -> NULL
                                         // UUID binary: hi then lo big-endian
    let mut expected_uuid = [0u8; 16];
    expected_uuid[..8].copy_from_slice(&0x00ee_bc99_9c0b_4ef8u64.to_be_bytes());
    expected_uuid[8..].copy_from_slice(&0xbb6d_6bb9_bd38_0a11u64.to_be_bytes());
    assert_eq!(parsed_bin[0][12].as_deref(), Some(&expected_uuid[..]));
    // DECIMAL(9,3) 12.345 -> ndigits=2, weight=0, sign=0, dscale=3, digits=[12, 3450]
    let mut expected_dec = Vec::new();
    for s in [2u16, 0u16, 0u16, 3u16, 12u16, 3450u16] {
        expected_dec.extend_from_slice(&s.to_be_bytes());
    }
    assert_eq!(parsed_bin[0][16].as_deref(), Some(expected_dec.as_slice()));
    // DECIMAL(9,3) -0.005 -> ndigits=1, weight=-1 (0xFFFF), sign=0x4000, dscale=3, digits=[50]
    let mut expected_neg = Vec::new();
    for s in [1u16, (-1i16) as u16, 0x4000u16, 3u16, 50u16] {
        expected_neg.extend_from_slice(&s.to_be_bytes());
    }
    assert_eq!(parsed_bin[1][16].as_deref(), Some(expected_neg.as_slice()));
    // DECIMAL(9,3) 0.000 -> ndigits=0, weight=0, sign=0, dscale=3
    let mut expected_zero = Vec::new();
    for s in [0u16, 0u16, 0u16, 3u16] {
        expected_zero.extend_from_slice(&s.to_be_bytes());
    }
    assert_eq!(parsed_bin[2][16].as_deref(), Some(expected_zero.as_slice()));
}

#[test]
fn test_json_and_csv_escaping_and_edge_cases() {
    // Test NUL byte (0x00) difference in CSV: VARCHAR emits raw 0x00 while STRING emits \u0000.
    let vc = OwnedVarchar::from_opts(&[
        Some(b"a\"b\\c\n\r\t\x08\x0C\x01\x1F\x00"),
        Some(b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_long_no_escape_64bytes!"),
        None,
    ]);
    let st_units_0: Vec<u16> = vec![
        b'a' as u16,
        b'"' as u16,
        b'\\' as u16,
        b'\n' as u16,
        0x00,
        0x01,
        0xD83D,
        0xDE00,
        0xD800,
    ];
    let st_units_1: Vec<u16> = "plain_ascii_text_1234".encode_utf16().collect();
    let st = OwnedString::from_utf16(&[Some(&st_units_0), Some(&st_units_1), None]);
    let chars: [u16; 3] = [0, b'"' as u16, 0x0A];
    let longs: [i64; 3] = [9_007_199_254_740_993, -42, nulls::LONG];
    let l256: [[u64; 4]; 3] = [[0, 0, 0, 0], [0xab, 0, 0, 0], [nulls::LONG as u64; 4]];
    let geo: [i8; 3] = [0b101, -1, 0]; // 5 bits (1 base32 char)

    let cols = [
        vc.desc(),
        st.desc(),
        fixed_col(SqlType::CHAR, &chars),
        fixed_col(SqlType::LONG, &longs),
        fixed_col(SqlType::LONG256, &l256),
        fixed_col(SqlType::geohash(5), &geo),
    ];
    let specs: Vec<EncodeColSpec> = (0..cols.len())
        .map(|i| EncodeColSpec { col_index: i as i32, flags: 0 })
        .collect();

    // JSON with quoteLargeNum=true and has_preceding_row=true
    let json_bytes = encode_all(
        &cols,
        &specs,
        EncodeOptions {
            format: Format::Json,
            is_quote_large_num: true,
            has_preceding_row: true,
            csv_delimiter: b',',
        },
        3,
    );
    let json_str = String::from_utf8(json_bytes).unwrap();
    let expected_json = concat!(
        ",[\"a\\\"b\\\\c\\n\\r\\t\\b\\f\\u0001\\u001f\\u0000\",",
        "\"a\\\"\\\\\\n\\u0000\\u0001\u{1F600}?\",",
        "\"\",\"9007199254740993\",\"0x00\",\"5\"]",
        ",[\"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_long_no_escape_64bytes!\",",
        "\"plain_ascii_text_1234\",",
        "\"\\\"\",\"-42\",\"0xab\",null]",
        ",[null,null,\"\\n\",null,\"\",\"0\"]"
    );
    assert_eq!(json_str, expected_json);

    // CSV with custom delimiter ';'
    let csv_bytes = encode_all(
        &cols,
        &specs,
        EncodeOptions {
            format: Format::Csv,
            is_quote_large_num: false,
            has_preceding_row: false,
            csv_delimiter: b';',
        },
        3,
    );
    let mut expected_csv = Vec::new();
    expected_csv.extend_from_slice(b"\"a\"\"b\\\\c\\n\\r\\t\\b\\f\\u0001\\u001f\x00\";");
    expected_csv.extend_from_slice(
        "\"a\"\"\\\\\\n\\u0000\\u0001\u{1F600}?\";;9007199254740993;0x00;\"5\"\r\n".as_bytes(),
    );
    expected_csv.extend_from_slice(
        b"\"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_long_no_escape_64bytes!\";\"plain_ascii_text_1234\";\";-42;0xab;null\r\n",
    );
    expected_csv.extend_from_slice(b";;\n;;;\"0\"\r\n");
    assert_eq!(csv_bytes, expected_csv);
}

#[test]
fn test_buffer_full_resume_every_byte_boundary() {
    let ts: [i64; 5] = [
        1_704_067_200_000_000,
        1_704_067_200_000_001,
        1_704_153_600_000_000, // next day
        -86_400_000_000,       // 1969-12-31
        nulls::LONG,
    ];
    let ints: [i32; 5] = [1, 22, 333, -4444, nulls::INT];
    let vc = OwnedVarchar::from_opts(&[
        Some(b"hi"),
        Some(b"a\"quoted\\long_string"),
        Some(b""),
        None,
        Some(b"tail"),
    ]);
    let sy = OwnedSymbols::new(&["S0", "S1"], vec![0, 1, 0, -1, 1]);
    let cols = [
        fixed_col(SqlType::TIMESTAMP_MICRO, &ts),
        fixed_col(SqlType::INT, &ints),
        vc.desc(),
        sy.desc(),
    ];

    for (fmt, is_bin) in [
        (Format::Pg, false),
        (Format::Pg, true),
        (Format::Csv, false),
        (Format::Json, false),
    ] {
        let specs: Vec<EncodeColSpec> = (0..cols.len())
            .map(|i| EncodeColSpec {
                col_index: i as i32,
                flags: if is_bin { COL_FLAG_PG_BINARY } else { 0 },
            })
            .collect();
        let base_opts = EncodeOptions {
            format: fmt,
            is_quote_large_num: false,
            has_preceding_row: false,
            csv_delimiter: b',',
        };
        let full = encode_all(&cols, &specs, base_opts, 5);

        // Compute the largest single row so we know the minimum cap that guarantees progress.
        let mut max_row_len = 0usize;
        for r in 0..5 {
            let mut tmp = vec![0u8; 4096];
            let mut opts = base_opts;
            opts.has_preceding_row = fmt == Format::Json && r > 0;
            let res = unsafe { encode_batch(&cols, &specs, opts, r, 1, &mut tmp) }.unwrap();
            assert_eq!(res.status, EncodeStatus::Ok);
            max_row_len = max_row_len.max(res.bytes_written);
        }

        // Test capacities smaller than a row: must cleanly return rows_written=0, bytes_written=0.
        for small_cap in [0usize, 1, 4, 7, max_row_len.saturating_sub(1)] {
            let mut buf = vec![0xAAu8; small_cap];
            let res = unsafe { encode_batch(&cols, &specs, base_opts, 0, 5, &mut buf) }.unwrap();
            if res.rows_written == 0 {
                assert_eq!(res.bytes_written, 0);
                assert_eq!(res.status, EncodeStatus::BufferFull);
            }
        }

        // Test resuming at EVERY capacity from max_row_len through full.len() + 8.
        for cap in max_row_len..=full.len() + 8 {
            let mut collected = Vec::new();
            let mut start = 0usize;
            while start < 5 {
                let mut buf = vec![0u8; cap];
                let mut opts = base_opts;
                opts.has_preceding_row = fmt == Format::Json && start > 0;
                let res = unsafe { encode_batch(&cols, &specs, opts, start, 5 - start, &mut buf) }
                    .unwrap();
                assert!(
                    res.rows_written > 0,
                    "stuck at fmt={fmt:?} bin={is_bin} cap={cap} start={start}"
                );
                collected.extend_from_slice(&buf[..res.bytes_written]);
                start += res.rows_written;
            }
            assert_eq!(
                collected, full,
                "mismatch on resume fmt={fmt:?} bin={is_bin} cap={cap}"
            );
        }
    }
}

#[test]
fn test_mappings_slices_dict_compact_and_fallbacks() {
    // Indexed, constant, reverse, VARCHAR_SLICE, DICT, COMPACT decimal, ABSENT.
    let ints: [i32; 4] = [10, 20, 30, 40];
    let idx: [i32; 3] = [3, 1, 2];
    let mut indexed_col = fixed_col(SqlType::INT, &ints);
    indexed_col.index = idx.as_ptr() as u64;

    let mut const_col = fixed_col(SqlType::INT, &ints);
    const_col.identity_start = 2;
    const_col.identity_step = 0;

    let mut rev_col = fixed_col(SqlType::INT, &ints);
    rev_col.identity_start = 3;
    rev_col.identity_step = -1;

    let slice_vc = OwnedVarcharSlice::from_opts(&[Some(b"alpha"), None, Some(b"gamma")]);
    let dict_codes: [i32; 3] = [2, -1, 0];
    let mut dict_vc = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::VARCHAR.code(),
        data: dict_codes.as_ptr() as u64,
        data_size: 12,
        aux: slice_vc.aux.as_ptr() as u64,
        aux_size: (slice_vc.aux.len() * 16) as u64,
        index: 0,
        identity_start: 0,
        identity_step: 1,
        errors: 0,
        error_count: 0,
        symbols: 0,
        slice_pages: 0,
        slice_pages_count: 0,
    };
    let _ = &mut dict_vc;

    let compact_vals: [i64; 3] = [123456, i64::MIN, -7];
    let compact_dec = ColumnDesc {
        layout: layout::COMPACT,
        ty: SqlType::decimal(30, 4).code(),
        data: compact_vals.as_ptr() as u64,
        data_size: 24,
        aux: 0,
        aux_size: 0,
        index: 0,
        identity_start: 0,
        identity_step: 1,
        errors: 0,
        error_count: 0,
        symbols: 0,
        slice_pages: 0,
        slice_pages_count: 0,
    };

    let absent_col = ColumnDesc {
        layout: layout::ABSENT,
        ty: SqlType::INT.code(),
        ..ColumnDesc::default()
    };

    let cols = [
        indexed_col,
        const_col,
        rev_col,
        slice_vc.desc(),
        dict_vc,
        compact_dec,
        absent_col,
    ];
    let specs: Vec<EncodeColSpec> = (0..cols.len())
        .map(|i| EncodeColSpec { col_index: i as i32, flags: 0 })
        .collect();
    let json = String::from_utf8(encode_all(
        &cols,
        &specs,
        EncodeOptions {
            format: Format::Json,
            is_quote_large_num: false,
            has_preceding_row: false,
            csv_delimiter: b',',
        },
        3,
    ))
    .unwrap();
    assert_eq!(
        json,
        "[40,30,40,\"alpha\",\"gamma\",\"12.3456\",null],[20,30,30,null,null,null,null],[30,30,20,\"gamma\",\"alpha\",\"-0.0007\",null]"
    );

    // Column with row errors must return Fallback with 0 rows written.
    let mut err_col = fixed_col(SqlType::INT, &ints);
    err_col.error_count = 1;
    let err_cols = [err_col];
    let one_spec = [EncodeColSpec { col_index: 0, flags: 0 }];
    let mut out = [0u8; 256];
    let res = unsafe {
        encode_batch(
            &err_cols,
            &one_spec,
            EncodeOptions {
                format: Format::Json,
                is_quote_large_num: false,
                has_preceding_row: false,
                csv_delimiter: b',',
            },
            0,
            4,
            &mut out,
        )
    }
    .unwrap();
    assert_eq!(res.status, EncodeStatus::Fallback);
    assert_eq!(res.rows_written, 0);

    // Unsupported ARRAY column must return Fallback.
    let arr_col = ColumnDesc {
        layout: layout::ARRAY,
        ty: tag::ARRAY as i32,
        ..ColumnDesc::default()
    };
    let arr_cols = [arr_col];
    let res = unsafe {
        encode_batch(
            &arr_cols,
            &one_spec,
            EncodeOptions {
                format: Format::Pg,
                is_quote_large_num: false,
                has_preceding_row: false,
                csv_delimiter: b',',
            },
            0,
            1,
            &mut out,
        )
    }
    .unwrap();
    assert_eq!(res.status, EncodeStatus::Fallback);
}

#[test]
fn test_extreme_dates_year_zero_negative_and_far_future() {
    // Micros: year 0 (0000-06-15), negative year (-0005-03-01), year 5 (0005-01-01), year 10000.
    // Day 0 is 1970-01-01.
    // 1970-01-01 = 0
    // 0000-01-01 in proleptic Gregorian is day -719528.
    let day_us = 86_400_000_000i64;
    let day_ms = 86_400_000i64;
    let ts = [
        -719_528 * day_us,         // year 0 -> PG "1-01-01 ...", ISO "0001-01-01T...Z"
        (-719_528 - 365) * day_us, // year -1 -> PG "-1-01-01 ...", ISO "000-1-01-01T...Z"
        2_932_897 * day_us,        // year 10000-01-01
    ];
    let dt = [-719_528 * day_ms, 0, 2_932_897 * day_ms];
    let cols = [
        fixed_col(SqlType::TIMESTAMP_MICRO, &ts),
        fixed_col(SqlType::DATE, &dt),
    ];
    let specs = [
        EncodeColSpec { col_index: 0, flags: 0 },
        EncodeColSpec { col_index: 1, flags: 0 },
    ];
    let pg = parse_pg_data_rows(&encode_all(
        &cols,
        &specs,
        EncodeOptions {
            format: Format::Pg,
            is_quote_large_num: false,
            has_preceding_row: false,
            csv_delimiter: b',',
        },
        3,
    ));
    assert_eq!(
        std::str::from_utf8(pg[0][0].as_ref().unwrap()).unwrap(),
        "1-01-01 00:00:00.000000"
    );
    // DATE PG text uses OP_YEAR_ONE_DIGIT which prints year 0 as "0"!
    assert_eq!(
        std::str::from_utf8(pg[0][1].as_ref().unwrap()).unwrap(),
        "0-01-01 00:00:00.000"
    );
    assert_eq!(
        std::str::from_utf8(pg[1][0].as_ref().unwrap()).unwrap(),
        "-1-01-01 00:00:00.000000"
    );
    assert_eq!(
        std::str::from_utf8(pg[2][0].as_ref().unwrap()).unwrap(),
        "10000-01-01 00:00:00.000000"
    );

    let json = String::from_utf8(encode_all(
        &cols,
        &specs,
        EncodeOptions {
            format: Format::Json,
            is_quote_large_num: false,
            has_preceding_row: false,
            csv_delimiter: b',',
        },
        3,
    ))
    .unwrap();
    assert_eq!(
        json,
        "[\"0001-01-01T00:00:00.000000Z\",\"0001-01-01T00:00:00.000Z\"],[\"000-1-01-01T00:00:00.000000Z\",\"1970-01-01T00:00:00.000Z\"],[\"10000-01-01T00:00:00.000000Z\",\"10000-01-01T00:00:00.000Z\"]"
    );
}

#[test]
fn test_all_decimal_widths_text_and_pg_binary() {
    let d8: [i8; 3] = [-12, 0, i8::MIN];
    let d16: [i16; 3] = [1234, -5, i16::MIN];
    let d64: [i64; 3] = [1_000_000_000_001, -99, i64::MIN];
    let d128_v0: i128 = 123_456_789_012_345_678_901_234;
    let d128_v1: i128 = -1;
    let d128: [[u64; 2]; 3] = [
        [(d128_v0 as u128 >> 64) as u64, d128_v0 as u64],
        [(d128_v1 as u128 >> 64) as u64, d128_v1 as u64],
        [i64::MIN as u64, 0], // DECIMAL128 NULL
    ];
    let d256: [[u64; 4]; 3] = [
        [0, 0, 0, 42000],
        [u64::MAX, u64::MAX, u64::MAX, (-5i64) as u64],
        [i64::MIN as u64, 0, 0, 0], // DECIMAL256 NULL
    ];

    let cols = [
        fixed_col(SqlType::decimal(2, 1), &d8),
        fixed_col(SqlType::decimal(4, 2), &d16),
        fixed_col(SqlType::decimal(18, 6), &d64),
        fixed_col(SqlType::decimal(30, 5), &d128),
        fixed_col(SqlType::decimal(50, 4), &d256),
    ];
    let specs: Vec<EncodeColSpec> = (0..cols.len())
        .map(|i| EncodeColSpec { col_index: i as i32, flags: 0 })
        .collect();
    let json = String::from_utf8(encode_all(
        &cols,
        &specs,
        EncodeOptions {
            format: Format::Json,
            is_quote_large_num: false,
            has_preceding_row: false,
            csv_delimiter: b',',
        },
        3,
    ))
    .unwrap();
    assert_eq!(
        json,
        concat!(
            "[\"-1.2\",\"12.34\",\"1000000.000001\",\"1234567890123456789.01234\",\"4.2000\"],",
            "[\"0.0\",\"-0.05\",\"-0.000099\",\"-0.00001\",\"-0.0005\"],",
            "[null,null,null,null,null]"
        )
    );

    // PG binary NUMERIC check for d8 (-1.2, 0.0, NULL) and d256 (4.2000, -0.0005, NULL)
    let bin_specs = [
        EncodeColSpec { col_index: 0, flags: COL_FLAG_PG_BINARY },
        EncodeColSpec { col_index: 4, flags: COL_FLAG_PG_BINARY },
    ];
    let pg_bin = parse_pg_data_rows(&encode_all(
        &cols,
        &bin_specs,
        EncodeOptions {
            format: Format::Pg,
            is_quote_large_num: false,
            has_preceding_row: false,
            csv_delimiter: b',',
        },
        3,
    ));
    // -1.2 (scale 1): ndigits=2, weight=0, sign=0x4000, dscale=1, digits=[1, 2000]
    let mut exp_neg = Vec::new();
    for w in [2u16, 0u16, 0x4000u16, 1u16, 1u16, 2000u16] {
        exp_neg.extend_from_slice(&w.to_be_bytes());
    }
    assert_eq!(pg_bin[0][0].as_deref(), Some(exp_neg.as_slice()));
    // 4.2000 (scale 4): ndigits=2, weight=0, sign=0, dscale=4, digits=[4, 2000]
    let mut exp_d256 = Vec::new();
    for w in [2u16, 0u16, 0u16, 4u16, 4u16, 2000u16] {
        exp_d256.extend_from_slice(&w.to_be_bytes());
    }
    assert_eq!(pg_bin[0][1].as_deref(), Some(exp_d256.as_slice()));
    // -0.0005 (scale 4): ndigits=1, weight=-1, sign=0x4000, dscale=4, digits=[5]
    let mut exp_frac = Vec::new();
    for w in [1u16, (-1i16) as u16, 0x4000u16, 4u16, 5u16] {
        exp_frac.extend_from_slice(&w.to_be_bytes());
    }
    assert_eq!(pg_bin[1][1].as_deref(), Some(exp_frac.as_slice()));
    assert_eq!(pg_bin[2][0], None);
    assert_eq!(pg_bin[2][1], None);
}

#[test]
fn test_wide_schema_over_32_columns_and_symbol_cache_eviction() {
    // 36 columns exercises the heap Vec<PreparedColumn> path (> STACK_COLS=32).
    // 80 distinct symbols exercises 64-slot SymCache eviction & reuse.
    let sym_names: Vec<String> = (0..80).map(|i| format!("SYM_{i:02}")).collect();
    let sym_refs: Vec<&str> = sym_names.iter().map(String::as_str).collect();
    let sym_keys: Vec<i32> = (0..100).map(|i| i % 80).collect();
    let syms = OwnedSymbols::new(&sym_refs, sym_keys);
    let ints: Vec<i32> = (0..100).collect();

    let mut cols = Vec::with_capacity(36);
    cols.push(syms.desc());
    for _ in 1..36 {
        cols.push(fixed_col(SqlType::INT, &ints));
    }
    let specs: Vec<EncodeColSpec> = (0..36)
        .map(|i| EncodeColSpec { col_index: i, flags: 0 })
        .collect();
    let csv = String::from_utf8(encode_all(
        &cols,
        &specs,
        EncodeOptions {
            format: Format::Csv,
            is_quote_large_num: false,
            has_preceding_row: false,
            csv_delimiter: b',',
        },
        100,
    ))
    .unwrap();
    let lines: Vec<&str> = csv.split("\r\n").filter(|s| !s.is_empty()).collect();
    assert_eq!(lines.len(), 100);
    assert!(lines[0].starts_with("\"SYM_00\",0,0,"));
    assert!(lines[79].starts_with("\"SYM_79\",79,79,"));
    assert!(lines[99].starts_with("\"SYM_19\",99,99,"));
}

#[cfg(feature = "jni-exports")]
#[test]
fn test_ffi_qdb_encode_batch_and_validation() {
    use crate::kernel::boundary::FAILED;
    use crate::kernel::encode::ffi::{qdb_encode_batch, EncodeResultDesc};

    let ints: [i32; 2] = [7, 8];
    let cols = [fixed_col(SqlType::INT, &ints)];
    let specs = [EncodeColSpec { col_index: 0, flags: 0 }];
    let mut out = [0u8; 64];
    let mut res = EncodeResultDesc::default();

    let rc = unsafe {
        qdb_encode_batch(
            cols.as_ptr(),
            1,
            specs.as_ptr(),
            1,
            2, // JSON
            0,
            0,
            2,
            out.as_mut_ptr(),
            out.len() as i64,
            &mut res,
        )
    };
    assert_eq!(rc, 0);
    assert_eq!(res.status, 0);
    assert_eq!(res.rows_written, 2);
    assert_eq!(&out[..res.bytes_written as usize], b"[7],[8]");

    // Invalid format code returns FAILED.
    let rc_bad_fmt = unsafe {
        qdb_encode_batch(
            cols.as_ptr(),
            1,
            specs.as_ptr(),
            1,
            99,
            0,
            0,
            2,
            out.as_mut_ptr(),
            out.len() as i64,
            &mut res,
        )
    };
    assert_eq!(rc_bad_fmt, FAILED);

    // Negative max_rows returns FAILED.
    let rc_neg = unsafe {
        qdb_encode_batch(
            cols.as_ptr(),
            1,
            specs.as_ptr(),
            1,
            2,
            0,
            0,
            -1,
            out.as_mut_ptr(),
            out.len() as i64,
            &mut res,
        )
    };
    assert_eq!(rc_neg, FAILED);

    // Out-of-bounds col_index returns FAILED.
    let bad_specs = [EncodeColSpec { col_index: 5, flags: 0 }];
    let rc_oob = unsafe {
        qdb_encode_batch(
            cols.as_ptr(),
            1,
            bad_specs.as_ptr(),
            1,
            2,
            0,
            0,
            1,
            out.as_mut_ptr(),
            out.len() as i64,
            &mut res,
        )
    };
    assert_eq!(rc_oob, FAILED);
}

#[test]
fn test_pg_binary_simd_blocks_all_fixed_and_mixed_with_nulls() {
    // 140 rows crosses multiple 64-row SIMD blocks (64 + 64 + 12 tail) and exercises
    // Stage 2A (all-fixed non-null), Stage 2B (nullable/mixed), and partial-buffer resume.
    const N: usize = 140;
    const PG_EPOCH: i64 = 946_684_800_000_000;

    let mut ts = Vec::with_capacity(N);
    let mut dates = Vec::with_capacity(N);
    let mut longs = Vec::with_capacity(N);
    let mut doubles = Vec::with_capacity(N);
    let mut ints = Vec::with_capacity(N);
    let mut floats = Vec::with_capacity(N);
    let mut shorts = Vec::with_capacity(N);
    let mut bytes = Vec::with_capacity(N);
    let mut bools = Vec::with_capacity(N);
    for i in 0..N {
        let k = i as i64;
        ts.push(1_704_067_200_000_000 + k * 86_400);
        dates.push(1_704_067_200_000 + k * 1_000);
        longs.push(k * 1_000_000_007 - 500_000_000);
        doubles.push((i as f64) * 1.25 - 50.5);
        ints.push((i as i32) * 31 - 100);
        floats.push((i as f32) * 0.5 - 10.0);
        shorts.push((i as i16) * 7 - 200);
        bytes.push((i as i8).wrapping_sub(64));
        bools.push(if i % 3 == 0 { 0u8 } else { 7u8 }); // non-1 truthy normalized to 1
    }

    // 1. All-fixed non-null (Stage 2A) across tight buffers.
    let cols = [
        fixed_col(SqlType::TIMESTAMP_MICRO, &ts),
        fixed_col(SqlType::DATE, &dates),
        fixed_col(SqlType::LONG, &longs),
        fixed_col(SqlType::DOUBLE, &doubles),
        fixed_col(SqlType::INT, &ints),
        fixed_col(SqlType::FLOAT, &floats),
        fixed_col(SqlType::SHORT, &shorts),
        fixed_col(SqlType::BYTE, &bytes),
        fixed_col(SqlType::BOOLEAN, &bools),
    ];
    let specs: Vec<EncodeColSpec> = (0..cols.len())
        .map(|i| EncodeColSpec { col_index: i as i32, flags: COL_FLAG_PG_BINARY })
        .collect();
    let opts = EncodeOptions {
        format: Format::Pg,
        is_quote_large_num: false,
        has_preceding_row: false,
        csv_delimiter: b',',
    };
    let full = encode_all(&cols, &specs, opts, N);
    let parsed = parse_pg_data_rows(&full);
    assert_eq!(parsed.len(), N);
    for i in [0, 1, 7, 15, 63, 64, 65, 127, 128, 139] {
        assert_eq!(
            parsed[i][0].as_deref(),
            Some(&(ts[i] - PG_EPOCH).to_be_bytes()[..])
        );
        assert_eq!(
            parsed[i][1].as_deref(),
            Some(&(dates[i] * 1_000 - PG_EPOCH).to_be_bytes()[..])
        );
        assert_eq!(parsed[i][2].as_deref(), Some(&longs[i].to_be_bytes()[..]));
        assert_eq!(
            parsed[i][3].as_deref(),
            Some(&doubles[i].to_bits().to_be_bytes()[..])
        );
        assert_eq!(parsed[i][4].as_deref(), Some(&ints[i].to_be_bytes()[..]));
        assert_eq!(
            parsed[i][5].as_deref(),
            Some(&floats[i].to_bits().to_be_bytes()[..])
        );
        assert_eq!(parsed[i][6].as_deref(), Some(&shorts[i].to_be_bytes()[..]));
        assert_eq!(
            parsed[i][7].as_deref(),
            Some(&(bytes[i] as i16).to_be_bytes()[..])
        );
        let expected_bool = [u8::from(bools[i] != 0)];
        assert_eq!(parsed[i][8].as_deref(), Some(&expected_bool[..]));
    }

    // Resume mid-block with a buffer that holds ~3 rows per call.
    let mut resumed = Vec::new();
    let mut start = 0usize;
    while start < N {
        let mut buf = [0u8; 250];
        let res = unsafe { encode_batch(&cols, &specs, opts, start, N - start, &mut buf) }.unwrap();
        assert!(res.rows_written > 0);
        resumed.extend_from_slice(&buf[..res.bytes_written]);
        start += res.rows_written;
    }
    assert_eq!(resumed, full);

    // 2. Scattered NULLs + VARCHAR column (Stage 2B mixed path) across block boundaries.
    ts[63] = nulls::LONG;
    doubles[64] = f64::NAN;
    doubles[128] = f64::INFINITY;
    ints[0] = nulls::INT;
    floats[139] = f32::NEG_INFINITY;
    let vc_vals: Vec<Option<&[u8]>> = (0..N)
        .map(|i| {
            if i % 17 == 0 {
                None
            } else if i % 2 == 0 {
                Some(&b"abcdefgh12"[..]) // 10 bytes (exercises 8..15B SIMD path in CSV/JSON too)
            } else {
                Some(&b"short"[..])
            }
        })
        .collect();
    let vc = OwnedVarchar::from_opts(&vc_vals);
    let mixed_cols = [
        fixed_col(SqlType::TIMESTAMP_MICRO, &ts),
        fixed_col(SqlType::DOUBLE, &doubles),
        fixed_col(SqlType::INT, &ints),
        fixed_col(SqlType::FLOAT, &floats),
        vc.desc(),
    ];
    let mixed_specs: Vec<EncodeColSpec> = (0..mixed_cols.len())
        .map(|i| EncodeColSpec { col_index: i as i32, flags: COL_FLAG_PG_BINARY })
        .collect();
    let mixed_parsed = parse_pg_data_rows(&encode_all(&mixed_cols, &mixed_specs, opts, N));
    assert_eq!(mixed_parsed.len(), N);
    assert_eq!(mixed_parsed[0][2], None);
    assert_eq!(mixed_parsed[0][4], None);
    assert_eq!(mixed_parsed[63][0], None);
    assert_eq!(mixed_parsed[64][1], None);
    assert_eq!(mixed_parsed[128][1], None);
    assert_eq!(mixed_parsed[139][3], None);
    assert_eq!(mixed_parsed[2][4].as_deref(), Some(&b"abcdefgh12"[..]));
}

#[test]
fn test_short_utf8_and_long_utf16_simd_escaping() {
    // 8..15 byte UTF-8 strings (clean + quote at every position 0..14) + >32 char UTF-16 string.
    let mut samples: Vec<String> = Vec::new();
    samples.push("01234567".to_string()); // 8B clean
    samples.push("0123456789abcde".to_string()); // 15B clean
    for pos in 0..12 {
        let mut s = "abcdefghijkl".to_string();
        s.replace_range(pos..pos + 1, "\"");
        samples.push(s);
    }
    let vc_refs: Vec<Option<&[u8]>> = samples.iter().map(|s| Some(s.as_bytes())).collect();
    let vc = OwnedVarchar::from_opts(&vc_refs);

    let long_ascii: String = "0123456789abcdef".repeat(6); // 96 UTF-16 code units (exercises u16x32/u16x16/u16x8!)
    let mut long_escaped = long_ascii.clone();
    long_escaped.push_str("\\\"tail");
    let st_strs: Vec<Option<&str>> = samples
        .iter()
        .enumerate()
        .map(|(i, _)| {
            if i == 0 {
                Some(long_ascii.as_str())
            } else {
                Some(long_escaped.as_str())
            }
        })
        .collect();
    let st = OwnedString::from_strs(&st_strs);

    let cols = [vc.desc(), st.desc()];
    let specs = [
        EncodeColSpec { col_index: 0, flags: 0 },
        EncodeColSpec { col_index: 1, flags: 0 },
    ];
    let json = String::from_utf8(encode_all(
        &cols,
        &specs,
        EncodeOptions {
            format: Format::Json,
            is_quote_large_num: false,
            has_preceding_row: false,
            csv_delimiter: b',',
        },
        samples.len(),
    ))
    .unwrap();
    assert!(json.starts_with(&format!("[\"01234567\",\"{long_ascii}\"],")));
    assert!(json.contains("[\"0123456789abcde\","));
    for pos in 0..12 {
        let mut expected = "abcdefghijkl".to_string();
        expected.replace_range(pos..pos + 1, "\\\"");
        assert!(
            json.contains(&format!("[\"{expected}\",")),
            "missing pos={pos}"
        );
    }
}

#[test]
fn test_hostile_descriptors_rejected_without_ub() {
    use crate::kernel::encode::values::{is_supported_column, prepare_column};
    use crate::kernel::expr::types::tag;

    let mut out = [0u8; 256];
    let spec0 = [EncodeColSpec { col_index: 0, flags: 0 }];
    let spec0_bin = [EncodeColSpec { col_index: 0, flags: COL_FLAG_PG_BINARY }];
    let pg_opts = EncodeOptions {
        format: Format::Pg,
        is_quote_large_num: false,
        has_preceding_row: false,
        csv_delimiter: b',',
    };
    let json_opts = EncodeOptions {
        format: Format::Json,
        is_quote_large_num: false,
        has_preceding_row: false,
        csv_delimiter: b',',
    };
    let csv_opts = EncodeOptions {
        format: Format::Csv,
        is_quote_large_num: false,
        has_preceding_row: false,
        csv_delimiter: b',',
    };

    // 1. SYMBOL + layout::DICT with bogus dict_id in `symbols` must never dereference `symbols`.
    let dict_codes: [i32; 2] = [0, 0];
    let sym_dict_desc = ColumnDesc {
        ty: SqlType::SYMBOL.code(),
        layout: layout::DICT,
        data: dict_codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&dict_codes) as u64,
        aux: 0,
        aux_size: 0,
        symbols: 0xDEAD_BEEF_CAFE_0000u64,
        index: 0,
        identity_start: 0,
        identity_step: 1,
        errors: 0,
        error_count: 0,
        slice_pages: 0,
        slice_pages_count: 0,
    };
    assert!(!is_supported_column(&sym_dict_desc, true));
    assert!(!is_supported_column(&sym_dict_desc, false));
    for opts in [pg_opts, json_opts, csv_opts] {
        let res = unsafe { encode_batch(&[sym_dict_desc], &spec0, opts, 0, 2, &mut out) }.unwrap();
        assert_eq!(res.status, EncodeStatus::Fallback);
        assert_eq!(res.rows_written, 0);
    }
    let mut sc = 0usize;
    assert!(unsafe { prepare_column(&sym_dict_desc, false, 0, 2, &mut sc) }.is_err());

    // 2. RowMap::Indexed with null data/aux must return Err(InvalidArgument), never deref NULL.
    let idx: [i32; 2] = [0, 1];
    let indexed_null_fixed = ColumnDesc {
        ty: SqlType::INT.code(),
        layout: layout::FIXED,
        data: 0,
        data_size: 16,
        index: idx.as_ptr() as u64,
        ..Default::default()
    };
    assert!(
        unsafe { encode_batch(&[indexed_null_fixed], &spec0, pg_opts, 0, 2, &mut out) }.is_err()
    );

    let indexed_null_varchar = ColumnDesc {
        ty: SqlType::VARCHAR.code(),
        layout: layout::VARCHAR,
        aux: 0,
        aux_size: 64,
        index: idx.as_ptr() as u64,
        ..Default::default()
    };
    assert!(
        unsafe { encode_batch(&[indexed_null_varchar], &spec0, json_opts, 0, 2, &mut out) }
            .is_err()
    );

    let indexed_null_string = ColumnDesc {
        ty: SqlType::STRING.code(),
        layout: layout::STRING,
        aux: 0,
        aux_size: 64,
        index: idx.as_ptr() as u64,
        ..Default::default()
    };
    assert!(
        unsafe { encode_batch(&[indexed_null_string], &spec0, csv_opts, 0, 2, &mut out) }.is_err()
    );

    // 3. layout::DICT with null aux (both aux_size > 0 and aux_size == 0 with code >= 0).
    let dict_null_aux_nonzero_sz = ColumnDesc {
        ty: SqlType::INT.code(),
        layout: layout::DICT,
        data: dict_codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&dict_codes) as u64,
        aux: 0,
        aux_size: 16,
        identity_step: 1,
        ..Default::default()
    };
    assert!(
        unsafe { encode_batch(&[dict_null_aux_nonzero_sz], &spec0, pg_opts, 0, 2, &mut out) }
            .is_err()
    );

    let dict_null_aux_empty = ColumnDesc {
        ty: SqlType::VARCHAR.code(),
        layout: layout::DICT,
        data: dict_codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&dict_codes) as u64,
        aux: 0,
        aux_size: 0,
        identity_step: 1,
        ..Default::default()
    };
    assert!(
        unsafe { encode_batch(&[dict_null_aux_empty], &spec0, json_opts, 0, 2, &mut out) }.is_err()
    );

    // 4. DECIMAL with scale > 76 must fall back in encode_batch and error in prepare_column.
    let bad_scale_code =
        ((SqlType::decimal(50, 4).code() as u32 & !(0xFF << 18)) | (80u32 << 18)) as i32;
    let dec_words: [[u64; 4]; 1] = [[0, 0, 0, 123]];
    let bad_dec_desc = ColumnDesc {
        ty: bad_scale_code,
        layout: layout::FIXED,
        data: dec_words.as_ptr() as u64,
        data_size: std::mem::size_of_val(&dec_words) as u64,
        identity_step: 1,
        ..Default::default()
    };
    assert!(!is_supported_column(&bad_dec_desc, true));
    assert!(!is_supported_column(&bad_dec_desc, false));
    let res =
        unsafe { encode_batch(&[bad_dec_desc], &spec0_bin, pg_opts, 0, 1, &mut out) }.unwrap();
    assert_eq!(res.status, EncodeStatus::Fallback);
    assert!(unsafe { prepare_column(&bad_dec_desc, true, 0, 1, &mut sc) }.is_err());

    // 5. start_row + max_rows overflow must return Err(InvalidArgument), not wrap/panic.
    let ints: [i32; 2] = [1, 2];
    let int_desc = fixed_col(SqlType::INT, &ints);
    assert!(
        unsafe { encode_batch(&[int_desc], &spec0, pg_opts, usize::MAX, 1, &mut out) }.is_err()
    );

    // 6. Non-absent SYMBOL with symbols == 0 must fall back (not silently emit NULL).
    let sym_no_dict = ColumnDesc {
        ty: SqlType::SYMBOL.code(),
        layout: layout::FIXED,
        data: dict_codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&dict_codes) as u64,
        symbols: 0,
        identity_step: 1,
        ..Default::default()
    };
    assert!(!is_supported_column(&sym_no_dict, true));
    assert!(!is_supported_column(&sym_no_dict, false));
    let res = unsafe { encode_batch(&[sym_no_dict], &spec0, json_opts, 0, 2, &mut out) }.unwrap();
    assert_eq!(res.status, EncodeStatus::Fallback);
    assert!(unsafe { prepare_column(&sym_no_dict, false, 0, 2, &mut sc) }.is_err());

    // 7. ARRAY_STRING must be rejected on CSV and JSON, allowed on PG.
    let st = OwnedString::from_strs(&[Some("{1,2}")]);
    let arr_str_desc = ColumnDesc { ty: tag::ARRAY_STRING as i32, ..st.desc() };
    assert!(is_supported_column(&arr_str_desc, true));
    assert!(!is_supported_column(&arr_str_desc, false));
    for opts in [json_opts, csv_opts] {
        let res = unsafe { encode_batch(&[arr_str_desc], &spec0, opts, 0, 1, &mut out) }.unwrap();
        assert_eq!(res.status, EncodeStatus::Fallback);
    }

    // 8. PG col_count > i16::MAX must return Fallback upfront without truncating col_count_u16.
    let many_specs = vec![EncodeColSpec { col_index: 0, flags: 0 }; i16::MAX as usize + 1];
    let res = unsafe { encode_batch(&[int_desc], &many_specs, pg_opts, 0, 1, &mut out) }.unwrap();
    assert_eq!(res.status, EncodeStatus::Fallback);
    assert_eq!(res.rows_written, 0);
}

#[test]
fn test_encode_batch_indexed_row_ends_all_formats_and_resume() {
    use crate::kernel::encode::encode_batch_indexed;

    let ints: [i32; 70] = std::array::from_fn(|i| (i as i32) * 11 - 35);
    let longs: [i64; 70] = std::array::from_fn(|i| (i as i64) * 1000 + 7);
    let cols = [
        fixed_col(SqlType::INT, &ints),
        fixed_col(SqlType::LONG, &longs),
    ];

    // 1. CSV row_ends with split buffer resume.
    let specs = [
        EncodeColSpec { col_index: 0, flags: 0 },
        EncodeColSpec { col_index: 1, flags: 0 },
    ];
    let csv_opts = EncodeOptions {
        format: Format::Csv,
        is_quote_large_num: false,
        has_preceding_row: false,
        csv_delimiter: b',',
    };
    let mut csv_buf = vec![0u8; 4096];
    let mut csv_ends = vec![0u32; 70];
    let r1 = unsafe {
        encode_batch_indexed(
            &cols,
            &specs,
            csv_opts,
            0,
            70,
            &mut csv_buf[..80],
            Some((&mut csv_ends[..], 0)),
        )
    }
    .unwrap();
    assert_eq!(r1.status, EncodeStatus::BufferFull);
    assert!(r1.rows_written > 0 && r1.rows_written < 70);
    let r2 = unsafe {
        encode_batch_indexed(
            &cols,
            &specs,
            csv_opts,
            r1.rows_written,
            70 - r1.rows_written,
            &mut csv_buf[r1.bytes_written..],
            Some((&mut csv_ends[r1.rows_written..], r1.bytes_written as u32)),
        )
    }
    .unwrap();
    assert_eq!(r2.status, EncodeStatus::Ok);
    assert_eq!(r1.rows_written + r2.rows_written, 70);
    let total_csv = r1.bytes_written + r2.bytes_written;
    assert_eq!(csv_ends[69] as usize, total_csv);
    for i in 0..70 {
        let lo = if i == 0 { 0 } else { csv_ends[i - 1] as usize };
        let hi = csv_ends[i] as usize;
        let expected = format!("{},{}\r\n", ints[i], longs[i]);
        assert_eq!(&csv_buf[lo..hi], expected.as_bytes());
    }

    // 2. JSON with has_preceding_row = true: every row begins with `,[`.
    let json_opts = EncodeOptions {
        format: Format::Json,
        is_quote_large_num: false,
        has_preceding_row: true,
        csv_delimiter: b',',
    };
    let mut json_buf = vec![0u8; 4096];
    let mut json_ends = vec![0u32; 70];
    let rj = unsafe {
        encode_batch_indexed(
            &cols,
            &specs,
            json_opts,
            0,
            70,
            &mut json_buf,
            Some((&mut json_ends, 0)),
        )
    }
    .unwrap();
    assert_eq!(rj.status, EncodeStatus::Ok);
    assert_eq!(json_ends[69] as usize, rj.bytes_written);
    for i in 0..70 {
        let lo = if i == 0 { 0 } else { json_ends[i - 1] as usize };
        let hi = json_ends[i] as usize;
        let expected = format!(",[{},{}]", ints[i], longs[i]);
        assert_eq!(&json_buf[lo..hi], expected.as_bytes());
    }

    // 3. PG binary (Stage 2A fixed-width 64-row SIMD block + 6-row tail) and PG text.
    let bin_specs = [
        EncodeColSpec { col_index: 0, flags: COL_FLAG_PG_BINARY },
        EncodeColSpec { col_index: 1, flags: COL_FLAG_PG_BINARY },
    ];
    let pg_opts = EncodeOptions {
        format: Format::Pg,
        is_quote_large_num: false,
        has_preceding_row: false,
        csv_delimiter: b',',
    };
    let mut pg_bin_buf = vec![0u8; 4096];
    let mut pg_bin_ends = vec![0u32; 70];
    // Split mid-SIMD-block at 300 bytes to verify Stage 2A partial resume + base offset.
    let rb1 = unsafe {
        encode_batch_indexed(
            &cols,
            &bin_specs,
            pg_opts,
            0,
            70,
            &mut pg_bin_buf[..300],
            Some((&mut pg_bin_ends, 0)),
        )
    }
    .unwrap();
    assert_eq!(rb1.status, EncodeStatus::BufferFull);
    assert!(rb1.rows_written > 0 && rb1.rows_written < 70);
    let rb2 = unsafe {
        encode_batch_indexed(
            &cols,
            &bin_specs,
            pg_opts,
            rb1.rows_written,
            70 - rb1.rows_written,
            &mut pg_bin_buf[rb1.bytes_written..],
            Some((
                &mut pg_bin_ends[rb1.rows_written..],
                rb1.bytes_written as u32,
            )),
        )
    }
    .unwrap();
    assert_eq!(rb2.status, EncodeStatus::Ok);
    assert_eq!(rb1.rows_written + rb2.rows_written, 70);
    // Each row is 7 (header) + 8 (int) + 12 (long) = 27 bytes.
    for i in 0..70 {
        let lo = if i == 0 {
            0
        } else {
            pg_bin_ends[i - 1] as usize
        };
        let hi = pg_bin_ends[i] as usize;
        assert_eq!(hi - lo, 27);
        assert_eq!(pg_bin_buf[lo], b'D');
    }

    // PG text.
    let mut pg_txt_buf = vec![0u8; 4096];
    let mut pg_txt_ends = vec![0u32; 70];
    let rt = unsafe {
        encode_batch_indexed(
            &cols,
            &specs,
            pg_opts,
            0,
            70,
            &mut pg_txt_buf,
            Some((&mut pg_txt_ends, 0)),
        )
    }
    .unwrap();
    assert_eq!(rt.status, EncodeStatus::Ok);
    assert_eq!(pg_txt_ends[69] as usize, rt.bytes_written);
    for i in 0..70 {
        let lo = if i == 0 {
            0
        } else {
            pg_txt_ends[i - 1] as usize
        };
        let hi = pg_txt_ends[i] as usize;
        assert_eq!(pg_txt_buf[lo], b'D');
        let msg_len = u32::from_be_bytes(pg_txt_buf[lo + 1..lo + 5].try_into().unwrap()) as usize;
        assert_eq!(hi - lo, msg_len + 1);
    }

    // 4. Validation: undersized row_ends slice, i32::MAX base overflow, and u32::MAX overflow return Err.
    let mut tiny_ends = [0u32; 2];
    assert!(unsafe {
        encode_batch_indexed(
            &cols,
            &specs,
            csv_opts,
            0,
            5,
            &mut csv_buf,
            Some((&mut tiny_ends, 0)),
        )
    }
    .is_err());
    assert!(unsafe {
        encode_batch_indexed(
            &cols,
            &specs,
            csv_opts,
            0,
            2,
            &mut csv_buf[..64],
            Some((&mut tiny_ends, i32::MAX as u32)),
        )
    }
    .is_err());
    assert!(unsafe {
        encode_batch_indexed(
            &cols,
            &specs,
            csv_opts,
            0,
            2,
            &mut csv_buf[..64],
            Some((&mut tiny_ends, u32::MAX)),
        )
    }
    .is_err());

    // 5. PG binary Stage 2B (mixed fixed nullable INT + variable VARCHAR) with buffer-full resume.
    let nullable_ints: Vec<i32> = (0..70)
        .map(|i| if i % 7 == 0 { nulls::INT } else { i * 5 })
        .collect();
    let vc_vals: Vec<Option<Vec<u8>>> = (0..70)
        .map(|i| match i % 5 {
            0 => None,
            1 => Some(b"".to_vec()),
            2 => Some(format!("s{i}").into_bytes()),
            _ => Some(format!("long_payload_value_{i:04}").into_bytes()),
        })
        .collect();
    let vc_refs: Vec<Option<&[u8]>> = vc_vals.iter().map(|v| v.as_deref()).collect();
    let vc = OwnedVarchar::from_opts(&vc_refs);
    let mixed_bin_cols = [fixed_col(SqlType::INT, &nullable_ints), vc.desc()];
    let mixed_bin_specs = [
        EncodeColSpec { col_index: 0, flags: COL_FLAG_PG_BINARY },
        EncodeColSpec { col_index: 1, flags: COL_FLAG_PG_BINARY },
    ];
    let mut s2b_buf = vec![0u8; 8192];
    let mut s2b_ends = vec![0u32; 70];
    let rs1 = unsafe {
        encode_batch_indexed(
            &mixed_bin_cols,
            &mixed_bin_specs,
            pg_opts,
            0,
            70,
            &mut s2b_buf[..420],
            Some((&mut s2b_ends, 0)),
        )
    }
    .unwrap();
    assert_eq!(rs1.status, EncodeStatus::BufferFull);
    assert!(rs1.rows_written > 0 && rs1.rows_written < 70);
    let rs2 = unsafe {
        encode_batch_indexed(
            &mixed_bin_cols,
            &mixed_bin_specs,
            pg_opts,
            rs1.rows_written,
            70 - rs1.rows_written,
            &mut s2b_buf[rs1.bytes_written..],
            Some((&mut s2b_ends[rs1.rows_written..], rs1.bytes_written as u32)),
        )
    }
    .unwrap();
    assert_eq!(rs2.status, EncodeStatus::Ok);
    assert_eq!(rs1.rows_written + rs2.rows_written, 70);
    let s2b_total = rs1.bytes_written + rs2.bytes_written;
    assert_eq!(s2b_ends[69] as usize, s2b_total);
    for i in 0..70 {
        let lo = if i == 0 { 0 } else { s2b_ends[i - 1] as usize };
        let hi = s2b_ends[i] as usize;
        assert_eq!(s2b_buf[lo], b'D');
        let msg_len = u32::from_be_bytes(s2b_buf[lo + 1..lo + 5].try_into().unwrap()) as usize;
        assert_eq!(hi - lo, msg_len + 1);
    }

    // 6. PG all-binary non-SIMD path (encode_loop::<I, true>, no fixed SIMD columns).
    let vc_only_cols = [vc.desc()];
    let vc_only_specs = [EncodeColSpec { col_index: 0, flags: COL_FLAG_PG_BINARY }];
    let mut nsb_buf = vec![0u8; 4096];
    let mut nsb_ends = vec![0u32; 70];
    let rn1 = unsafe {
        encode_batch_indexed(
            &vc_only_cols,
            &vc_only_specs,
            pg_opts,
            0,
            70,
            &mut nsb_buf[..300],
            Some((&mut nsb_ends, 0)),
        )
    }
    .unwrap();
    assert_eq!(rn1.status, EncodeStatus::BufferFull);
    assert!(rn1.rows_written > 0 && rn1.rows_written < 70);
    let rn2 = unsafe {
        encode_batch_indexed(
            &vc_only_cols,
            &vc_only_specs,
            pg_opts,
            rn1.rows_written,
            70 - rn1.rows_written,
            &mut nsb_buf[rn1.bytes_written..],
            Some((&mut nsb_ends[rn1.rows_written..], rn1.bytes_written as u32)),
        )
    }
    .unwrap();
    assert_eq!(rn2.status, EncodeStatus::Ok);
    assert_eq!(rn1.rows_written + rn2.rows_written, 70);
    assert_eq!(nsb_ends[69] as usize, rn1.bytes_written + rn2.bytes_written);
    for i in 0..70 {
        let lo = if i == 0 { 0 } else { nsb_ends[i - 1] as usize };
        let hi = nsb_ends[i] as usize;
        assert_eq!(nsb_buf[lo], b'D');
        let msg_len = u32::from_be_bytes(nsb_buf[lo + 1..lo + 5].try_into().unwrap()) as usize;
        assert_eq!(hi - lo, msg_len + 1);
    }

    // 7. STATUS_FALLBACK (column with error_count > 0) leaves row_ends sentinel values untouched.
    let mut err_col = fixed_col(SqlType::INT, &ints);
    err_col.error_count = 1;
    let err_cols = [err_col];
    let err_specs = [EncodeColSpec { col_index: 0, flags: 0 }];
    let sentinel = 0xDEAD_BEEFu32;
    let mut fallback_ends = [sentinel; 5];
    let rf = unsafe {
        encode_batch_indexed(
            &err_cols,
            &err_specs,
            csv_opts,
            0,
            5,
            &mut csv_buf,
            Some((&mut fallback_ends, 0)),
        )
    }
    .unwrap();
    assert_eq!(rf.status, EncodeStatus::Fallback);
    assert_eq!(rf.rows_written, 0);
    assert_eq!(rf.bytes_written, 0);
    assert_eq!(fallback_ends, [sentinel; 5]);
}

#[cfg(feature = "jni-exports")]
#[test]
fn test_ffi_qdb_encode_batch_indexed_and_validation() {
    use crate::kernel::boundary::FAILED;
    use crate::kernel::encode::ffi::{qdb_encode_batch_indexed, EncodeResultDesc};

    let ints: [i32; 3] = [10, 20, 30];
    let cols = [fixed_col(SqlType::INT, &ints)];
    let specs = [EncodeColSpec { col_index: 0, flags: 0 }];
    let mut out = [0u8; 64];
    let mut ends = [0u32; 3];
    let mut res = EncodeResultDesc::default();

    let rc = unsafe {
        qdb_encode_batch_indexed(
            cols.as_ptr(),
            1,
            specs.as_ptr(),
            1,
            2, // JSON
            FLAG_HAS_PRECEDING_ROW,
            0,
            3,
            out.as_mut_ptr(),
            out.len() as i64,
            ends.as_mut_ptr(),
            0,
            &mut res,
        )
    };
    assert_eq!(rc, 0);
    assert_eq!(res.status, 0);
    assert_eq!(res.rows_written, 3);
    assert_eq!(&out[..res.bytes_written as usize], b",[10],[20],[30]");
    assert_eq!(ends, [5, 10, 15]);

    // Negative row_ends_base returns FAILED.
    let rc_neg_base = unsafe {
        qdb_encode_batch_indexed(
            cols.as_ptr(),
            1,
            specs.as_ptr(),
            1,
            2,
            FLAG_HAS_PRECEDING_ROW,
            0,
            3,
            out.as_mut_ptr(),
            out.len() as i64,
            ends.as_mut_ptr(),
            -1,
            &mut res,
        )
    };
    assert_eq!(rc_neg_base, FAILED);

    // Null out_row_ends with max_rows > 0 returns FAILED.
    let rc_null_ends = unsafe {
        qdb_encode_batch_indexed(
            cols.as_ptr(),
            1,
            specs.as_ptr(),
            1,
            2,
            FLAG_HAS_PRECEDING_ROW,
            0,
            3,
            out.as_mut_ptr(),
            out.len() as i64,
            std::ptr::null_mut(),
            0,
            &mut res,
        )
    };
    assert_eq!(rc_null_ends, FAILED);

    // Unaligned out_row_ends pointer returns FAILED.
    let mut aligned_ends = [0u32; 4];
    let unaligned_ends = (aligned_ends.as_mut_ptr() as usize + 1) as *mut u32;
    let rc_unaligned = unsafe {
        qdb_encode_batch_indexed(
            cols.as_ptr(),
            1,
            specs.as_ptr(),
            1,
            2,
            FLAG_HAS_PRECEDING_ROW,
            0,
            3,
            out.as_mut_ptr(),
            out.len() as i64,
            unaligned_ends,
            0,
            &mut res,
        )
    };
    assert_eq!(rc_unaligned, FAILED);

    // max_rows == 0 with null out_row_ends succeeds with 0 rows written and status == 0.
    res = EncodeResultDesc { rows_written: 99, status: 99, bytes_written: 99 };
    let rc_zero_rows = unsafe {
        qdb_encode_batch_indexed(
            cols.as_ptr(),
            1,
            specs.as_ptr(),
            1,
            2,
            FLAG_HAS_PRECEDING_ROW,
            0,
            0,
            out.as_mut_ptr(),
            out.len() as i64,
            std::ptr::null_mut(),
            0,
            &mut res,
        )
    };
    assert_eq!(rc_zero_rows, 0);
    assert_eq!(res.status, 0);
    assert_eq!(res.rows_written, 0);
    assert_eq!(res.bytes_written, 0);

    // Base + out_cap > i32::MAX returns FAILED.
    let rc_overflow = unsafe {
        qdb_encode_batch_indexed(
            cols.as_ptr(),
            1,
            specs.as_ptr(),
            1,
            2,
            FLAG_HAS_PRECEDING_ROW,
            0,
            3,
            out.as_mut_ptr(),
            out.len() as i64,
            ends.as_mut_ptr(),
            i32::MAX,
            &mut res,
        )
    };
    assert_eq!(rc_overflow, FAILED);
}
