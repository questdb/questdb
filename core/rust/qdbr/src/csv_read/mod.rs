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

//! SIMD-vectorized columnar CSV/TSV reader (`read_csv()`).
//!
//! Splits input into 64-byte SIMD blocks to extract structural bitmasks
//! (delimiters, newlines, quotes) with branchless prefix-XOR quote propagation,
//! skips unprojected columns completely, and parses projected columns directly
//! into QuestDB native batch buffers (`LAYOUT_FIXED`, `LAYOUT_VARCHAR_SLICE`,
//! `LAYOUT_STRING`) with zero per-row heap allocations.

pub mod batch;
#[cfg(feature = "jni-exports")]
pub mod jni;
pub mod parsers;
pub mod simd_scan;
pub mod sniffer;

use std::alloc::AllocError;
use std::collections::TryReserveError;
use std::fmt::{Display, Formatter};

use crate::allocator::take_last_alloc_error;

/// Maximum UTF-8 byte length of a single VARCHAR value (exclusive).
pub const VARCHAR_LENGTH_LIMIT_BYTES: usize = 1 << 28;

/// Error returned by the SIMD CSV reader.
#[derive(Debug)]
pub struct CsvError {
    pub is_oom: bool,
    pub message: String,
}

impl CsvError {
    #[cold]
    #[inline(never)]
    pub fn syntax(msg: impl Into<String>) -> Self {
        Self { is_oom: false, message: msg.into() }
    }

    #[cold]
    #[inline(never)]
    pub fn parse(msg: impl Into<String>) -> Self {
        Self { is_oom: false, message: msg.into() }
    }

    #[cold]
    #[inline(never)]
    pub fn invalid_config(msg: impl Into<String>) -> Self {
        Self { is_oom: false, message: msg.into() }
    }

    #[cold]
    #[inline(never)]
    pub fn out_of_memory() -> Self {
        let message = match take_last_alloc_error() {
            Some(failure) => failure.to_string(),
            None => "memory allocation failed".to_string(),
        };
        Self { is_oom: true, message }
    }
}

impl Display for CsvError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CsvError {}

impl From<AllocError> for CsvError {
    fn from(_: AllocError) -> Self {
        Self::out_of_memory()
    }
}

impl From<TryReserveError> for CsvError {
    fn from(_: TryReserveError) -> Self {
        Self::out_of_memory()
    }
}

pub type CsvResult<T> = Result<T, CsvError>;

#[cfg(test)]
mod tests {
    use super::batch::{CsvBatchBuffers, CsvColumnSpec};
    use super::parsers::{
        parse_bool, parse_char, parse_date, parse_f32, parse_f64, parse_i16, parse_i32, parse_i64,
        parse_i8, parse_ipv4, parse_timestamp_ns, parse_timestamp_us, parse_uuid,
    };
    use super::simd_scan::{
        find_first_unquoted_nl, find_last_unquoted_nl, scan_quote_parity, scan_structural,
        ScanConfig, NL_BIT, POS_MASK,
    };
    use super::sniffer::{sniff_sample, SniffOptions};
    use crate::allocator::TestAllocatorState;
    use crate::kernel::simd::{Isa, Tier};
    use qdb_core::col_type::{ColumnType, ColumnTypeTag, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG};
    use std::time::Instant;

    fn all_supported_tiers() -> Vec<Tier> {
        Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect()
    }

    #[test]
    fn simd_structural_scan_matches_scalar_across_tiers_and_boundaries() {
        let cases: &[(&[u8], u8, bool)] = &[
            (b"", b',', true),
            (b"a,b,c\n", b',', true),
            (b"a,b,c\r\nd,e,f", b',', true),
            (b"1\t2\t3\n4\t5\t6\n", b'\t', false),
            (b"\"a,b\",\"c\"\"d\",\"e\nf\"\n1,2,3\n", b',', true),
            (b"\"\",\"\"\"\",\"a\"\"b\"\"c\",,\n", b',', true),
        ];

        // Also build strings with quotes and delimiters right on bytes 62, 63, 64, 65, 127, 128.
        let mut boundary_str = Vec::new();
        for pad in [0usize, 1, 61, 62, 63, 64, 65, 126, 127, 128] {
            boundary_str.extend(std::iter::repeat_n(b'x', pad));
            boundary_str.extend_from_slice(b",\"hello,world\nline2\"\"q\",tail\n");
        }

        let tiers = all_supported_tiers();
        let scalar_tier = Tier::new(Isa::Scalar).unwrap();

        for &(input, delim, has_quotes) in
            cases
                .iter()
                .chain(std::iter::once(&(boundary_str.as_slice(), b',', true)))
        {
            let mut ref_tokens = vec![0u32; input.len() + 64];
            let ref_out = scan_structural(
                input,
                0,
                input.len(),
                ScanConfig { delimiter: delim, has_quotes },
                false,
                &mut ref_tokens,
                scalar_tier,
            );
            for &tier in &tiers {
                let mut tokens = vec![0u32; input.len() + 64];
                let out = scan_structural(
                    input,
                    0,
                    input.len(),
                    ScanConfig { delimiter: delim, has_quotes },
                    false,
                    &mut tokens,
                    tier,
                );
                assert_eq!(out.tokens_written, ref_out.tokens_written, "tier={tier:?}");
                assert_eq!(out.bytes_consumed, ref_out.bytes_consumed, "tier={tier:?}");
                assert_eq!(out.in_quote, ref_out.in_quote, "tier={tier:?}");
                assert_eq!(out.is_all_ascii, ref_out.is_all_ascii, "tier={tier:?}");
                assert_eq!(
                    &tokens[..out.tokens_written],
                    &ref_tokens[..ref_out.tokens_written],
                    "tier={tier:?}"
                );
            }
        }
    }

    #[test]
    fn simd_parity_and_unquoted_nl_finders_match_reference() {
        let mut data = Vec::new();
        for i in 0..300 {
            if i % 7 == 0 {
                data.extend_from_slice(b"\"quoted\nwith\nnewlines,and\"\"quotes\"\",end\",42\n");
            } else {
                data.extend_from_slice(b"plain_field,123456789\n");
            }
        }

        let tiers = all_supported_tiers();
        let ref_parity = (data.iter().filter(|&&b| b == b'"').count() & 1) as u8;
        for &tier in &tiers {
            assert_eq!(scan_quote_parity(&data, tier), ref_parity);
            // Verify split points at every offset around 64-byte boundaries.
            for split in [0usize, 1, 7, 15, 31, 63, 64, 65, 127, 128, 255, 513] {
                if split >= data.len() {
                    continue;
                }
                let prefix_parity = scan_quote_parity(&data[..split], tier) != 0;
                let first_nl = find_first_unquoted_nl(&data[split..], prefix_parity, true, tier);
                // Compute scalar ground truth from 0 to verify exactness.
                let mut in_q = false;
                let mut expected = None;
                for (idx, &b) in data.iter().enumerate() {
                    if b == b'"' {
                        in_q = !in_q;
                    } else if b == b'\n' && !in_q && idx >= split {
                        expected = Some(idx - split);
                        break;
                    }
                }
                assert_eq!(first_nl, expected, "split={split} tier={tier:?}");
            }

            // Verify find_last_unquoted_nl against scalar scan.
            let mut in_q = false;
            let mut expected_last = None;
            for (idx, &b) in data.iter().enumerate() {
                if b == b'"' {
                    in_q = !in_q;
                } else if b == b'\n' && !in_q {
                    expected_last = Some(idx);
                }
            }
            let (last_nl, end_q) = find_last_unquoted_nl(&data, false, true, tier);
            assert_eq!(last_nl, expected_last, "tier={tier:?}");
            assert_eq!(end_q, in_q, "tier={tier:?}");
        }
    }

    #[test]
    fn parsers_cover_all_value_classes_and_errors() {
        // Integers: 0, negative, positive, min+1, max, overflow, sentinel rejection, empty/null
        assert_eq!(parse_i8(b"").unwrap(), 0);
        assert_eq!(parse_i8(b"null").unwrap(), 0);
        assert_eq!(parse_i8(b"-128").unwrap(), -128);
        assert_eq!(parse_i8(b"127").unwrap(), 127);
        assert!(parse_i8(b"128").is_err());
        assert!(parse_i8(b"-129").is_err());

        assert_eq!(parse_i16(b"").unwrap(), 0);
        assert_eq!(parse_i16(b"-32768").unwrap(), -32768);
        assert_eq!(parse_i16(b"32767").unwrap(), 32767);
        assert!(parse_i16(b"32768").is_err());
        assert!(parse_i16(b"-32769").is_err());

        assert_eq!(parse_i32(b"").unwrap(), i32::MIN);
        assert_eq!(parse_i32(b"NULL").unwrap(), i32::MIN);
        assert_eq!(parse_i32(b"0").unwrap(), 0);
        assert_eq!(parse_i32(b"-2147483647").unwrap(), i32::MIN + 1);
        assert_eq!(parse_i32(b"2147483647").unwrap(), i32::MAX);
        assert_eq!(parse_i32(b"12345678").unwrap(), 12345678);
        assert!(parse_i32(b"-2147483648").is_err()); // QuestDB INT_NULL sentinel
        assert!(parse_i32(b"2147483648").is_err());
        assert!(parse_i32(b"12a").is_err());

        assert_eq!(parse_i64(b"").unwrap(), i64::MIN);
        assert_eq!(parse_i64(b"null").unwrap(), i64::MIN);
        assert_eq!(parse_i64(b"-9223372036854775807").unwrap(), i64::MIN + 1);
        assert_eq!(parse_i64(b"9223372036854775807").unwrap(), i64::MAX);
        assert_eq!(
            parse_i64(b"123456789012345678").unwrap(),
            123456789012345678
        );
        assert!(parse_i64(b"-9223372036854775808").is_err()); // QuestDB LONG_NULL sentinel
        assert!(parse_i64(b"9223372036854775808").is_err());

        // Floats & Doubles
        assert!(parse_f64(b"").unwrap().is_nan());
        assert!(parse_f64(b"NaN").unwrap().is_nan());
        assert_eq!(parse_f64(b"-0.0").unwrap().to_bits(), (-0.0f64).to_bits());
        assert_eq!(parse_f64(b"Infinity").unwrap(), f64::INFINITY);
        assert_eq!(parse_f64(b"-Infinity").unwrap(), f64::NEG_INFINITY);
        assert_eq!(parse_f64(b"12345.6789").unwrap(), 12345.6789);
        assert_eq!(parse_f64(b"-1.7976931348623157e308").unwrap(), f64::MIN);
        assert_eq!(parse_f64(b"5e-324").unwrap(), f64::from_bits(1));
        assert!(parse_f32(b"").unwrap().is_nan());
        assert_eq!(parse_f32(b"3.5").unwrap(), 3.5f32);
        assert_eq!(parse_f32(b"-inf").unwrap(), f32::NEG_INFINITY);
        assert!(parse_f64(b"not_a_float").is_err());

        // Boolean
        assert_eq!(parse_bool(b"").unwrap(), 0);
        assert_eq!(parse_bool(b"true").unwrap(), 1);
        assert_eq!(parse_bool(b"TRUE").unwrap(), 1);
        assert_eq!(parse_bool(b"t").unwrap(), 1);
        assert_eq!(parse_bool(b"1").unwrap(), 1);
        assert_eq!(parse_bool(b"false").unwrap(), 0);
        assert_eq!(parse_bool(b"FALSE").unwrap(), 0);
        assert_eq!(parse_bool(b"f").unwrap(), 0);
        assert_eq!(parse_bool(b"0").unwrap(), 0);
        assert!(parse_bool(b"yes").is_err());

        // Date / Timestamp / Timestamp NS
        assert_eq!(parse_date(b"1970-01-01").unwrap(), 0);
        assert_eq!(parse_date(b"1969-12-31").unwrap(), -86_400_000);
        assert_eq!(
            parse_date(b"2024-02-29T12:34:56.789Z").unwrap(),
            1_709_210_096_789
        );
        assert!(parse_date(b"2023-02-29").is_err());
        assert!(parse_date(b"1900-02-29").is_err());
        assert_eq!(parse_date(b"2000-02-29").unwrap(), 951_782_400_000);

        assert_eq!(
            parse_timestamp_us(b"2013-07-15 12:34:56").unwrap(),
            1_373_891_696_000_000
        );
        assert_eq!(
            parse_timestamp_us(b"2024-01-01T00:00:00.123456Z").unwrap(),
            1_704_067_200_123_456
        );
        assert_eq!(
            parse_timestamp_us(b"1969-12-31T23:59:59.999999Z").unwrap(),
            -1
        );
        assert_eq!(
            parse_timestamp_us(b"2024-01-01T02:00:00+02:00").unwrap(),
            1_704_067_200_000_000
        );
        assert_eq!(
            parse_timestamp_ns(b"2024-01-01T00:00:00.123456789Z").unwrap(),
            1_704_067_200_123_456_789
        );
        assert_eq!(
            parse_timestamp_ns(b"1969-12-31T23:59:59.999999999Z").unwrap(),
            -1
        );

        // UUID
        assert_eq!(parse_uuid(b"").unwrap(), [i64::MIN, i64::MIN]);
        let [lo, hi] = parse_uuid(b"11111111-2222-3333-4444-555555555555").unwrap();
        assert_eq!(hi as u64, 0x1111_1111_2222_3333);
        assert_eq!(lo as u64, 0x4444_5555_5555_5555);
        assert!(parse_uuid(b"not-a-uuid").is_err());

        // IPv4
        assert_eq!(parse_ipv4(b"").unwrap(), 0);
        assert_eq!(parse_ipv4(b"0.0.0.0").unwrap(), 0);
        assert_eq!(parse_ipv4(b"10.0.0.1").unwrap(), 0x0A00_0001);
        assert_eq!(parse_ipv4(b"255.255.255.255").unwrap(), u32::MAX as i32);
        assert!(parse_ipv4(b"256.0.0.1").is_err());

        // Char
        assert_eq!(parse_char(b"").unwrap(), 0);
        assert_eq!(parse_char(b"A").unwrap(), b'A' as u16);
        assert_eq!(parse_char("é".as_bytes()).unwrap(), 'é' as u16);
        assert!(parse_char(b"AB").is_err());
    }

    #[test]
    fn sniffer_detects_delimiter_header_and_types() {
        let csv = b"\xEF\xBB\xBFid,flag,score,day,ts,ip,uid,msg\n\
            1,true,1.5,2024-01-01,2024-01-01 12:00:00,10.0.0.1,11111111-2222-3333-4444-555555555555,hello\n\
            2,false,2,2024-01-02,2024-01-02T13:30:00.500Z,192.168.1.1,ffffffff-ffff-ffff-ffff-ffffffffffff,\"world,2\"\n";
        let sniffed = sniff_sample(csv, SniffOptions::default()).unwrap();
        assert_eq!(sniffed.delimiter, b',');
        assert!(sniffed.has_header);
        assert_eq!(
            sniffed.column_names,
            vec!["id", "flag", "score", "day", "ts", "ip", "uid", "msg"]
        );
        assert_eq!(
            sniffed.column_types,
            vec![
                ColumnType::new(ColumnTypeTag::Long, 0),
                ColumnType::new(ColumnTypeTag::Boolean, 0),
                ColumnType::new(ColumnTypeTag::Double, 0),
                ColumnType::new(ColumnTypeTag::Date, 0),
                ColumnType::new(ColumnTypeTag::Timestamp, 0),
                ColumnType::new(ColumnTypeTag::IPv4, 0),
                ColumnType::new(ColumnTypeTag::Uuid, 0),
                ColumnType::new(ColumnTypeTag::Varchar, 0),
            ]
        );

        // Headerless TSV
        let tsv = b"101\t2013-07-15 12:34:56\thttp://example.com\n102\t2013-07-15 12:35:00\t\n";
        let sniffed_tsv = sniff_sample(tsv, SniffOptions::default()).unwrap();
        assert_eq!(sniffed_tsv.delimiter, b'\t');
        assert!(!sniffed_tsv.has_header);
        assert_eq!(sniffed_tsv.data_start_offset, 0);
        assert_eq!(sniffed_tsv.column_names, vec!["f0", "f1", "f2"]);
        assert_eq!(
            sniffed_tsv.column_types,
            vec![
                ColumnType::new(ColumnTypeTag::Long, 0),
                ColumnType::new(ColumnTypeTag::Timestamp, 0),
                ColumnType::new(ColumnTypeTag::Varchar, 0),
            ]
        );
    }

    #[test]
    fn batch_parser_supports_projection_quotes_escapes_and_all_types() {
        let csv = concat!(
            "1,-5,1000,42,9999999999,1.5,2.25,true,2024-02-29,2024-02-29 10:20:30.123456,",
            "2024-02-29T10:20:30.123456789Z,\"hello, \"\"world\"\"\",str_val,",
            "11111111-2222-3333-4444-555555555555,10.1.2.3,Z\r\n",
            ",,,,,,,,,,\"\",,\"\",,,\n"
        );
        let tas = TestAllocatorState::new();
        let ts_ns = ColumnType::new_raw(
            ColumnType::new(ColumnTypeTag::Timestamp, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG).code(),
        )
        .unwrap();
        let specs = [
            CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec {
                file_col_idx: 1,
                col_type: ColumnType::new(ColumnTypeTag::Byte, 0),
            },
            CsvColumnSpec {
                file_col_idx: 2,
                col_type: ColumnType::new(ColumnTypeTag::Short, 0),
            },
            CsvColumnSpec {
                file_col_idx: 3,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec {
                file_col_idx: 4,
                col_type: ColumnType::new(ColumnTypeTag::Long, 0),
            },
            CsvColumnSpec {
                file_col_idx: 5,
                col_type: ColumnType::new(ColumnTypeTag::Float, 0),
            },
            CsvColumnSpec {
                file_col_idx: 6,
                col_type: ColumnType::new(ColumnTypeTag::Double, 0),
            },
            CsvColumnSpec {
                file_col_idx: 7,
                col_type: ColumnType::new(ColumnTypeTag::Boolean, 0),
            },
            CsvColumnSpec {
                file_col_idx: 8,
                col_type: ColumnType::new(ColumnTypeTag::Date, 0),
            },
            CsvColumnSpec {
                file_col_idx: 9,
                col_type: ColumnType::new(ColumnTypeTag::Timestamp, 0),
            },
            CsvColumnSpec { file_col_idx: 10, col_type: ts_ns },
            CsvColumnSpec {
                file_col_idx: 11,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
            },
            CsvColumnSpec {
                file_col_idx: 12,
                col_type: ColumnType::new(ColumnTypeTag::String, 0),
            },
            CsvColumnSpec {
                file_col_idx: 13,
                col_type: ColumnType::new(ColumnTypeTag::Uuid, 0),
            },
            CsvColumnSpec {
                file_col_idx: 14,
                col_type: ColumnType::new(ColumnTypeTag::IPv4, 0),
            },
            CsvColumnSpec {
                file_col_idx: 15,
                col_type: ColumnType::new(ColumnTypeTag::Char, 0),
            },
        ];

        let mut bufs = CsvBatchBuffers::new(tas.allocator(), &specs).unwrap();
        let mut cursor = 0usize;
        let rows = bufs
            .parse_batch(
                csv.as_bytes(),
                &mut cursor,
                csv.len(),
                true,
                b',',
                true,
                16,
                2048,
                Tier::detect(),
            )
            .unwrap();
        assert_eq!(rows, 2);
        assert_eq!(cursor, csv.len());

        // Check unescaped VARCHAR value on row 0 and NULL on row 1.
        let v_aux = bufs.column_aux_slice(11);
        assert_eq!(v_aux.len(), 32);
        let h0 = u64::from_le_bytes(v_aux[0..8].try_into().unwrap());
        let p0 = u64::from_le_bytes(v_aux[8..16].try_into().unwrap());
        let len0 = (h0 >> 4) as usize;
        // SAFETY: pointer points into bufs.unescape_arena which is alive.
        let s0 = unsafe { std::slice::from_raw_parts(p0 as *const u8, len0) };
        assert_eq!(s0, b"hello, \"world\"");
        let h1 = u64::from_le_bytes(v_aux[16..24].try_into().unwrap());
        assert_eq!(h1 & 4, 4, "row 1 unquoted empty VARCHAR must be NULL");

        // Verify projection pushdown (only column 11 and column 4).
        let proj = [specs[11], specs[4]];
        let mut pbufs = CsvBatchBuffers::new(tas.allocator(), &proj).unwrap();
        let mut pcur = 0usize;
        let prows = pbufs
            .parse_batch(
                csv.as_bytes(),
                &mut pcur,
                csv.len(),
                true,
                b',',
                true,
                16,
                2048,
                Tier::detect(),
            )
            .unwrap();
        assert_eq!(prows, 2);
        let longs = pbufs.column_data_slice(1);
        assert_eq!(
            i64::from_le_bytes(longs[0..8].try_into().unwrap()),
            9_999_999_999
        );
        assert_eq!(
            i64::from_le_bytes(longs[8..16].try_into().unwrap()),
            i64::MIN
        );

        // Verify token flag bits are disjoint.
        assert_eq!(NL_BIT & POS_MASK, 0);
    }

    #[test]
    fn batch_parser_handles_multiline_quotes_parallel_split_and_zero_projection() {
        // Build a CSV with embedded newlines inside quotes, CRLF and LF, 4-byte UTF-8,
        // and quotes spanning 64-byte SIMD boundaries and chunk split points.
        let mut csv = Vec::new();
        for i in 0..500usize {
            let line = if i % 5 == 0 {
                format!("{i},\"line1\nline2,with,commas\nand \"\"quotes\"\" 🚀 日本語\",{i}.5\r\n")
            } else if i % 7 == 0 {
                format!("{i},\"\",{}\n", i as f64 * -1.25)
            } else if i % 11 == 0 {
                format!("{i},,\n")
            } else {
                format!("{i},plain_val_{i},{i}.25\n")
            };
            csv.extend_from_slice(line.as_bytes());
        }

        let specs = [
            CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec {
                file_col_idx: 1,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
            },
            CsvColumnSpec {
                file_col_idx: 2,
                col_type: ColumnType::new(ColumnTypeTag::Double, 0),
            },
        ];
        let tas = TestAllocatorState::new();
        let tier = Tier::detect();

        // Serial reference parse
        let mut ref_bufs = CsvBatchBuffers::new(tas.allocator(), &specs).unwrap();
        let mut ref_ids = Vec::new();
        let mut ref_strs: Vec<Option<Vec<u8>>> = Vec::new();
        let mut ref_cur = 0usize;
        while ref_cur < csv.len() {
            let n = ref_bufs
                .parse_batch(&csv, &mut ref_cur, csv.len(), true, b',', true, 3, 64, tier)
                .unwrap();
            for r in 0..n {
                let id = i32::from_le_bytes(
                    ref_bufs.column_data_slice(0)[r * 4..r * 4 + 4]
                        .try_into()
                        .unwrap(),
                );
                ref_ids.push(id);
                let aux = &ref_bufs.column_aux_slice(1)[r * 16..r * 16 + 16];
                let hdr = u64::from_le_bytes(aux[0..8].try_into().unwrap());
                let ptr = u64::from_le_bytes(aux[8..16].try_into().unwrap());
                if (hdr & 4) != 0 {
                    ref_strs.push(None);
                } else {
                    let len = (hdr >> 4) as usize;
                    let s = if len == 0 {
                        Vec::new()
                    } else {
                        // SAFETY: pointer valid while ref_bufs & csv are alive.
                        unsafe { std::slice::from_raw_parts(ptr as *const u8, len) }.to_vec()
                    };
                    ref_strs.push(Some(s));
                }
            }
        }
        assert_eq!(ref_ids.len(), 500);
        assert_eq!(
            ref_strs[0].as_deref(),
            Some("line1\nline2,with,commas\nand \"quotes\" 🚀 日本語".as_bytes())
        );
        assert_eq!(ref_strs[7].as_deref(), Some(&[][..])); // quoted "" -> empty string
        assert_eq!(ref_strs[11], None); // unquoted empty -> NULL

        // Chunked split using exact quote-parity + find_first_unquoted_nl every 1024 bytes!
        let mut chunk_ids = Vec::new();
        let mut chunk_strs: Vec<Option<Vec<u8>>> = Vec::new();
        let mut start = 0usize;
        while start < csv.len() {
            let raw_end = (start + 1024).min(csv.len());
            let end = if raw_end >= csv.len() {
                csv.len()
            } else {
                let in_q = scan_quote_parity(&csv[start..raw_end], tier) != 0;
                find_first_unquoted_nl(&csv[raw_end..], in_q, true, tier)
                    .map_or(csv.len(), |off| raw_end + off + 1)
            };
            let mut cur = 0usize;
            let chunk = &csv[start..end];
            while cur < chunk.len() {
                let n = ref_bufs
                    .parse_batch(chunk, &mut cur, chunk.len(), true, b',', true, 3, 128, tier)
                    .unwrap();
                for r in 0..n {
                    let id = i32::from_le_bytes(
                        ref_bufs.column_data_slice(0)[r * 4..r * 4 + 4]
                            .try_into()
                            .unwrap(),
                    );
                    chunk_ids.push(id);
                    let aux = &ref_bufs.column_aux_slice(1)[r * 16..r * 16 + 16];
                    let hdr = u64::from_le_bytes(aux[0..8].try_into().unwrap());
                    let ptr = u64::from_le_bytes(aux[8..16].try_into().unwrap());
                    if (hdr & 4) != 0 {
                        chunk_strs.push(None);
                    } else {
                        let len = (hdr >> 4) as usize;
                        let s = if len == 0 {
                            Vec::new()
                        } else {
                            // SAFETY: pointer valid while ref_bufs & csv are alive.
                            unsafe { std::slice::from_raw_parts(ptr as *const u8, len) }.to_vec()
                        };
                        chunk_strs.push(Some(s));
                    }
                }
            }
            start = end;
        }
        assert_eq!(chunk_ids, ref_ids);
        assert_eq!(chunk_strs, ref_strs);

        // Zero-column projection (SELECT count() FROM read_csv(...))
        let mut cnt_bufs = CsvBatchBuffers::new(tas.allocator(), &[]).unwrap();
        let mut cur = 0usize;
        let mut total = 0usize;
        while cur < csv.len() {
            total += cnt_bufs
                .parse_batch(&csv, &mut cur, csv.len(), true, b',', true, 3, 2048, tier)
                .unwrap();
        }
        assert_eq!(total, 500);
    }

    #[test]
    fn batch_parser_rejects_malformed_and_handles_huge_line_and_utf8() {
        let tas = TestAllocatorState::new();
        let tier = Tier::detect();
        let specs = [
            CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec {
                file_col_idx: 1,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
            },
        ];
        let mut bufs = CsvBatchBuffers::new(tas.allocator(), &specs).unwrap();

        // Unterminated quote at EOF
        let mut cur = 0;
        let err = bufs
            .parse_batch(
                b"1,\"unterminated",
                &mut cur,
                15,
                true,
                b',',
                true,
                2,
                16,
                tier,
            )
            .unwrap_err();
        assert!(err.message.contains("unterminated quoted field"), "{err}");

        // Too few columns
        cur = 0;
        let err = bufs
            .parse_batch(b"1\n", &mut cur, 2, true, b',', true, 2, 16, tier)
            .unwrap_err();
        assert!(err.message.contains("expected 2"), "{err}");

        // Too many columns
        cur = 0;
        let err = bufs
            .parse_batch(b"1,a,extra\n", &mut cur, 10, true, b',', true, 2, 16, tier)
            .unwrap_err();
        assert!(err.message.contains("expected 2"), "{err}");

        // Junk after closing quote
        cur = 0;
        let err = bufs
            .parse_batch(
                b"1,\"abc\"junk\n",
                &mut cur,
                12,
                true,
                b',',
                true,
                2,
                16,
                tier,
            )
            .unwrap_err();
        assert!(err.message.contains("malformed quoted field"), "{err}");

        // Invalid UTF-8 bytes in VARCHAR succeed with ascii=false; STRING rejects invalid UTF-8.
        let bad_utf8: &[u8] = &[b'1', b',', 0xFF, 0xFE, b'\n'];
        cur = 0;
        let n = bufs
            .parse_batch(
                bad_utf8,
                &mut cur,
                bad_utf8.len(),
                true,
                b',',
                true,
                2,
                16,
                tier,
            )
            .unwrap();
        assert_eq!(n, 1);
        let hdr = u64::from_le_bytes(bufs.column_aux_slice(1)[0..8].try_into().unwrap());
        assert_eq!(hdr & 2, 0, "invalid UTF-8 must clear ASCII flag");

        let str_specs = [
            CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec {
                file_col_idx: 1,
                col_type: ColumnType::new(ColumnTypeTag::String, 0),
            },
        ];
        let mut sbufs = CsvBatchBuffers::new(tas.allocator(), &str_specs).unwrap();
        cur = 0;
        assert!(sbufs
            .parse_batch(
                bad_utf8,
                &mut cur,
                bad_utf8.len(),
                true,
                b',',
                true,
                2,
                16,
                tier
            )
            .is_err());

        // Huge single line (256 KiB payload)
        let mut huge = Vec::with_capacity(262_200);
        huge.extend_from_slice(b"99,");
        huge.extend(std::iter::repeat_n(b'A', 262_144));
        huge.push(b'\n');
        cur = 0;
        let n = bufs
            .parse_batch(&huge, &mut cur, huge.len(), true, b',', true, 2, 16, tier)
            .unwrap();
        assert_eq!(n, 1);
        let hdr = u64::from_le_bytes(bufs.column_aux_slice(1)[0..8].try_into().unwrap());
        assert_eq!((hdr >> 4) as usize, 262_144);
        assert_eq!(hdr & 2, 2, "pure ASCII huge line must set ASCII flag");
    }

    #[test]
    #[ignore = "throughput microbenchmark; run explicitly in release mode with -- --ignored --nocapture"]
    fn bench_clickbench_shaped_tsv_200mb() {
        // Synthesize ~200 MB of 24-column ClickBench-shaped TSV rows.
        let mut row_template = Vec::new();
        for r in 0..1024usize {
            let line = format!(
                "{}\t1\t2013-07-{:02} {:02}:{:02}:{:02}\t2013-07-{:02}\t{}\t{}\t{}\t{}\t{}\t10.0.{}.{}\t{}\t{}\t{}\thttp://example.com/news/item/{}?utm_source=bench&page={}\thttp://referer.example.org/search?q={}\t{}\t{}\t{}\t{:.4}\t{:.2}\t{}\t{}\t{}\t{}\n",
                1_000_000_000_000i64 + r as i64 * 17,
                1 + (r % 28),
                r % 24,
                r % 60,
                (r * 7) % 60,
                1 + (r % 28),
                100 + (r % 500),
                200_000 + (r % 90_000),
                (r * 13) % 1000,
                r % 2,
                r % 4,
                (r >> 8) & 255,
                r & 255,
                1920,
                1080,
                24,
                r,
                r % 100,
                r % 50,
                if r % 3 == 0 { "" } else { "questdb simd csv benchmark" },
                if r % 5 == 0 { "title sample article" } else { "homepage" },
                r % 120,
                (r as f64) * 0.125,
                (r as f64) * 1.5,
                (r % 2) == 0,
                r % 127,
                r % 32000,
                (r % 10) + 1
            );
            row_template.extend_from_slice(line.as_bytes());
        }
        let target_bytes = 200 * 1024 * 1024;
        let repeats = target_bytes / row_template.len() + 1;
        let mut data = Vec::with_capacity(repeats * row_template.len());
        for _ in 0..repeats {
            data.extend_from_slice(&row_template);
        }
        let total_bytes = data.len();

        let specs = [
            CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(ColumnTypeTag::Long, 0),
            },
            CsvColumnSpec {
                file_col_idx: 1,
                col_type: ColumnType::new(ColumnTypeTag::Short, 0),
            },
            CsvColumnSpec {
                file_col_idx: 2,
                col_type: ColumnType::new(ColumnTypeTag::Timestamp, 0),
            },
            CsvColumnSpec {
                file_col_idx: 3,
                col_type: ColumnType::new(ColumnTypeTag::Date, 0),
            },
            CsvColumnSpec {
                file_col_idx: 4,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec {
                file_col_idx: 5,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec {
                file_col_idx: 6,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec {
                file_col_idx: 7,
                col_type: ColumnType::new(ColumnTypeTag::Short, 0),
            },
            CsvColumnSpec {
                file_col_idx: 8,
                col_type: ColumnType::new(ColumnTypeTag::Short, 0),
            },
            CsvColumnSpec {
                file_col_idx: 9,
                col_type: ColumnType::new(ColumnTypeTag::IPv4, 0),
            },
            CsvColumnSpec {
                file_col_idx: 10,
                col_type: ColumnType::new(ColumnTypeTag::Short, 0),
            },
            CsvColumnSpec {
                file_col_idx: 11,
                col_type: ColumnType::new(ColumnTypeTag::Short, 0),
            },
            CsvColumnSpec {
                file_col_idx: 12,
                col_type: ColumnType::new(ColumnTypeTag::Short, 0),
            },
            CsvColumnSpec {
                file_col_idx: 13,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
            },
            CsvColumnSpec {
                file_col_idx: 14,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
            },
            CsvColumnSpec {
                file_col_idx: 15,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
            },
            CsvColumnSpec {
                file_col_idx: 16,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
            },
            CsvColumnSpec {
                file_col_idx: 17,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec {
                file_col_idx: 18,
                col_type: ColumnType::new(ColumnTypeTag::Double, 0),
            },
            CsvColumnSpec {
                file_col_idx: 19,
                col_type: ColumnType::new(ColumnTypeTag::Float, 0),
            },
            CsvColumnSpec {
                file_col_idx: 20,
                col_type: ColumnType::new(ColumnTypeTag::Boolean, 0),
            },
            CsvColumnSpec {
                file_col_idx: 21,
                col_type: ColumnType::new(ColumnTypeTag::Byte, 0),
            },
            CsvColumnSpec {
                file_col_idx: 22,
                col_type: ColumnType::new(ColumnTypeTag::Short, 0),
            },
            CsvColumnSpec {
                file_col_idx: 23,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
        ];

        let tas = TestAllocatorState::new();
        let tier = Tier::detect();

        // Single-thread all 24 columns
        let mut bufs = CsvBatchBuffers::new(tas.allocator(), &specs).unwrap();
        let t0 = Instant::now();
        let mut cur = 0usize;
        let mut total_rows = 0usize;
        while cur < total_bytes {
            let n = bufs
                .parse_batch(
                    &data,
                    &mut cur,
                    total_bytes,
                    true,
                    b'\t',
                    false,
                    24,
                    2048,
                    tier,
                )
                .unwrap();
            total_rows += n;
        }
        let dt_1t_all = t0.elapsed().as_secs_f64();

        // Single-thread 2-column projection pushdown
        let proj2 = [specs[2], specs[13]];
        let mut bufs2 = CsvBatchBuffers::new(tas.allocator(), &proj2).unwrap();
        let t1 = Instant::now();
        let mut cur2 = 0usize;
        let mut rows2 = 0usize;
        while cur2 < total_bytes {
            let n = bufs2
                .parse_batch(
                    &data,
                    &mut cur2,
                    total_bytes,
                    true,
                    b'\t',
                    false,
                    24,
                    2048,
                    tier,
                )
                .unwrap();
            rows2 += n;
        }
        let dt_1t_proj2 = t1.elapsed().as_secs_f64();
        assert_eq!(rows2, total_rows);

        // Multi-thread parallel chunk parse across rayon POOL (all 24 cols + 2-col projection)
        use rayon::prelude::*;
        let chunk_size = 4 * 1024 * 1024;
        let mut ranges = Vec::new();
        let mut start = 0usize;
        while start < total_bytes {
            let raw_end = (start + chunk_size).min(total_bytes);
            let end = if raw_end >= total_bytes {
                total_bytes
            } else {
                find_first_unquoted_nl(&data[raw_end..], false, false, tier)
                    .map_or(total_bytes, |off| raw_end + off + 1)
            };
            ranges.push((start, end));
            start = end;
        }

        let t2 = Instant::now();
        let par_rows: usize = crate::POOL.install(|| {
            ranges
                .par_iter()
                .map(|&(s, e)| {
                    let tas_local = TestAllocatorState::new();
                    let mut local_bufs =
                        CsvBatchBuffers::new(tas_local.allocator(), &specs).unwrap();
                    let mut c = s;
                    let mut r = 0usize;
                    while c < e {
                        r += local_bufs
                            .parse_batch(&data, &mut c, e, true, b'\t', false, 24, 2048, tier)
                            .unwrap();
                    }
                    r
                })
                .sum()
        });
        let dt_mt_all = t2.elapsed().as_secs_f64();
        assert_eq!(par_rows, total_rows);

        let t3 = Instant::now();
        let par_rows2: usize = crate::POOL.install(|| {
            ranges
                .par_iter()
                .map(|&(s, e)| {
                    let tas_local = TestAllocatorState::new();
                    let mut local_bufs =
                        CsvBatchBuffers::new(tas_local.allocator(), &proj2).unwrap();
                    let mut c = s;
                    let mut r = 0usize;
                    while c < e {
                        r += local_bufs
                            .parse_batch(&data, &mut c, e, true, b'\t', false, 24, 2048, tier)
                            .unwrap();
                    }
                    r
                })
                .sum()
        });
        let dt_mt_proj2 = t3.elapsed().as_secs_f64();
        assert_eq!(par_rows2, total_rows);

        let gb = total_bytes as f64 / 1e9;
        println!(
            "ClickBench-shaped 24-col TSV: {:.1} MB, {} rows, threads={}",
            total_bytes as f64 / (1024.0 * 1024.0),
            total_rows,
            crate::POOL.current_num_threads()
        );
        println!(
            "  1T all-24-cols:  {:.2} GB/s ({:.2} M rows/s, {:.1} ms)",
            gb / dt_1t_all,
            total_rows as f64 / dt_1t_all / 1e6,
            dt_1t_all * 1e3
        );
        println!(
            "  1T proj-2-cols:  {:.2} GB/s ({:.2} M rows/s, {:.1} ms)",
            gb / dt_1t_proj2,
            total_rows as f64 / dt_1t_proj2 / 1e6,
            dt_1t_proj2 * 1e3
        );
        println!(
            "  MT all-24-cols:  {:.2} GB/s ({:.2} M rows/s, {:.1} ms)",
            gb / dt_mt_all,
            total_rows as f64 / dt_mt_all / 1e6,
            dt_mt_all * 1e3
        );
        println!(
            "  MT proj-2-cols:  {:.2} GB/s ({:.2} M rows/s, {:.1} ms)",
            gb / dt_mt_proj2,
            total_rows as f64 / dt_mt_proj2 / 1e6,
            dt_mt_proj2 * 1e3
        );
    }
}
