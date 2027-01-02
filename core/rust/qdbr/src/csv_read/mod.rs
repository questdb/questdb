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
pub mod copy_ingest;
pub(crate) mod file_stream;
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
    pub is_fallback: bool,
    pub message: String,
}

impl CsvError {
    #[cold]
    #[inline(never)]
    pub fn syntax(msg: impl Into<String>) -> Self {
        Self {
            is_oom: false,
            is_fallback: false,
            message: msg.into(),
        }
    }

    #[cold]
    #[inline(never)]
    pub fn parse(msg: impl Into<String>) -> Self {
        Self {
            is_oom: false,
            is_fallback: false,
            message: msg.into(),
        }
    }

    #[cold]
    #[inline(never)]
    pub fn invalid_config(msg: impl Into<String>) -> Self {
        Self {
            is_oom: false,
            is_fallback: false,
            message: msg.into(),
        }
    }

    #[cold]
    #[inline(never)]
    pub fn fallback(msg: impl Into<String>) -> Self {
        Self {
            is_oom: false,
            is_fallback: true,
            message: msg.into(),
        }
    }

    #[cold]
    #[inline(never)]
    pub fn out_of_memory() -> Self {
        let message = match take_last_alloc_error() {
            Some(failure) => failure.to_string(),
            None => "memory allocation failed".to_string(),
        };
        Self { is_oom: true, is_fallback: false, message }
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
        parse_bool, parse_char, parse_date, parse_f32_copy, parse_f64_copy, parse_i16, parse_i32,
        parse_i64, parse_i8, parse_ipv4, parse_timestamp_ns, parse_timestamp_us, parse_uuid,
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
                ScanConfig::new(delim, has_quotes),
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
                    ScanConfig::new(delim, has_quotes),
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

        // Floats & Doubles (unified parse_f64_copy / parse_f32_copy used by both read_csv and COPY)
        assert!(parse_f64_copy(b"").unwrap().is_nan());
        assert!(parse_f64_copy(b"NaN").unwrap().is_nan());
        assert_eq!(
            parse_f64_copy(b"-0.0").unwrap().to_bits(),
            (-0.0f64).to_bits()
        );
        assert_eq!(parse_f64_copy(b"Infinity").unwrap(), f64::INFINITY);
        assert_eq!(parse_f64_copy(b"-Infinity").unwrap(), f64::NEG_INFINITY);
        assert_eq!(parse_f64_copy(b"12345.6789").unwrap(), 12345.6789);
        assert_eq!(
            parse_f64_copy(b"-1.7976931348623157e308").unwrap(),
            f64::MIN
        );
        assert_eq!(parse_f64_copy(b"5e-324").unwrap(), f64::from_bits(1));
        assert!(parse_f32_copy(b"").unwrap().is_nan());
        assert_eq!(parse_f32_copy(b"3.5").unwrap(), 3.5f32);
        assert_eq!(parse_f32_copy(b"-Infinity").unwrap(), f32::NEG_INFINITY);
        assert_eq!(parse_f32_copy(b"1.2345679").unwrap(), 1.2345679f32);
        assert!(parse_f64_copy(b"not_a_float").is_err());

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
    fn review_regression_h1_h2_h3_h4_h5_m4_m5_l2_l4_d1_and_32b_path() {
        use crate::csv_read::simd_scan::scan_structural_narrow_for_test;

        let tier = Tier::detect();
        let tas = TestAllocatorState::new();

        // H1 & L2: out_tokens.len() < 64 returns 0 tokens / 0 bytes consumed cleanly (no OOB writes).
        let sample_csv = b"a,b,c\n1,2,3\n\"x,y\",z,w\n";
        for cap in [0usize, 1, 63] {
            let mut small = vec![0xDEAD_BEEFu32; cap];
            for has_quotes in [false, true] {
                let cfg = ScanConfig::new(b',', has_quotes);
                let out_w =
                    scan_structural(sample_csv, 0, usize::MAX, cfg, false, &mut small, tier);
                assert_eq!(out_w.tokens_written, 0);
                assert_eq!(out_w.bytes_consumed, 0);
                assert!(small.iter().all(|&v| v == 0xDEAD_BEEF));

                let out_n = scan_structural_narrow_for_test(
                    sample_csv,
                    0,
                    usize::MAX,
                    cfg,
                    false,
                    &mut small,
                );
                assert_eq!(out_n.tokens_written, 0);
                assert_eq!(out_n.bytes_consumed, 0);
                assert!(small.iter().all(|&v| v == 0xDEAD_BEEF));
            }
        }

        // M8: 32-byte (!use_wide) SIMD branch matches wide branch identically across quotes, UTF-8, tails.
        let mut wide_csv = Vec::new();
        for i in 0..20usize {
            let row = format!("{i},\"quoted,line1\nline2 \"\"esc\"\" 🚀_{i}\",tail_{i}\r\n");
            wide_csv.extend_from_slice(row.as_bytes());
        }
        for has_quotes in [false, true] {
            let cfg = ScanConfig::new(b',', has_quotes);
            let mut tok_wide = vec![0u32; 4096];
            let mut tok_narrow = vec![0u32; 4096];
            let ow = scan_structural(
                &wide_csv,
                0,
                wide_csv.len(),
                cfg,
                false,
                &mut tok_wide,
                tier,
            );
            let on = scan_structural_narrow_for_test(
                &wide_csv,
                0,
                wide_csv.len(),
                cfg,
                false,
                &mut tok_narrow,
            );
            assert_eq!(ow, on);
            assert_eq!(
                &tok_wide[..ow.tokens_written],
                &tok_narrow[..on.tokens_written]
            );
        }

        // L4: CsvBatchBuffers::new eagerly rejects unsupported ColumnTypeTags.
        for bad_tag in [
            ColumnTypeTag::Symbol,
            ColumnTypeTag::Binary,
            ColumnTypeTag::Decimal32,
        ] {
            let bad_specs = [CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(bad_tag, 0),
            }];
            assert!(
                CsvBatchBuffers::new(tas.allocator(), &bad_specs).is_err(),
                "expected eager rejection of {bad_tag:?}"
            );
        }

        // H2: parse_batch rejects projected file_col_idx >= num_file_cols before any unsafe indexing.
        let oob_specs = [CsvColumnSpec {
            file_col_idx: 3,
            col_type: ColumnType::new(ColumnTypeTag::Int, 0),
        }];
        let mut oob_bufs = CsvBatchBuffers::new(tas.allocator(), &oob_specs).unwrap();
        let mut cur = 0usize;
        let err = oob_bufs
            .parse_batch(b"1,2\n", &mut cur, 4, true, b',', true, 2, 16, tier)
            .unwrap_err();
        assert!(
            err.to_string().contains("out of bounds"),
            "unexpected H2 error: {err}"
        );

        // M4: Empty data_vec / aux_vec expose null pointers (never dangling 0x1).
        let vc_specs = [CsvColumnSpec {
            file_col_idx: 0,
            col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
        }];
        let mut vc_bufs = CsvBatchBuffers::new(tas.allocator(), &vc_specs).unwrap();
        assert!(vc_bufs.column_data_ptr(0).is_null());
        assert!(vc_bufs.column_aux_ptr(0).is_null());
        cur = 0;
        let n = vc_bufs
            .parse_batch(b"hello\n", &mut cur, 6, true, b',', true, 1, 16, tier)
            .unwrap();
        assert_eq!(n, 1);
        assert!(
            vc_bufs.column_data_ptr(0).is_null(),
            "VARCHAR slice column has empty data_vec and must return null pointer"
        );
        assert!(!vc_bufs.column_aux_ptr(0).is_null());

        // H3: Single record exceeding the window limit returns a clear syntax error, not Ok(0).
        let long_line =
            b"1,abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789\n";
        let h3_specs = [
            CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec {
                file_col_idx: 1,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
            },
        ];
        let mut h3_bufs = CsvBatchBuffers::new(tas.allocator(), &h3_specs).unwrap();
        cur = 0;
        let err = h3_bufs
            .parse_batch_with_window_limit(
                long_line,
                &mut cur,
                long_line.len(),
                true,
                b',',
                true,
                2,
                16,
                tier,
                32,
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("exceeds maximum supported length"),
            "unexpected H3 error: {err}"
        );

        // H4: TIMESTAMP_NS boundary around i64::MIN + 1 (1677-09-21T00:12:43.145224193Z).
        assert_eq!(
            parse_timestamp_ns(b"1677-09-21T00:12:43.145224193Z").unwrap(),
            i64::MIN + 1
        );
        assert_eq!(
            parse_timestamp_ns(b"1677-09-21T00:12:43.999999999Z").unwrap(),
            -9_223_372_036_000_000_001i64
        );
        assert_eq!(
            parse_timestamp_ns(b"2262-04-11T23:47:16.854775807Z").unwrap(),
            i64::MAX
        );
        // i64::MIN (QuestDB NULL sentinel) and out-of-range timestamps must be rejected.
        assert!(parse_timestamp_ns(b"1677-09-21T00:12:43.145224192Z").is_err());
        assert!(parse_timestamp_ns(b"2262-04-11T23:47:16.854775808Z").is_err());

        // M5: CHAR null keyword & 4-byte UTF-8 rejection; IPv4 i32::MIN & unsigned u32 fallback.
        assert_eq!(parse_char(b"null").unwrap(), 0);
        assert_eq!(parse_char(b"NULL").unwrap(), 0);
        assert!(parse_char("🚀".as_bytes()).is_err());
        assert_eq!(parse_ipv4(b"-2147483648").unwrap(), i32::MIN); // 128.0.0.0
        assert_eq!(parse_ipv4(b"2147483648").unwrap(), i32::MIN); // 128.0.0.0 unsigned u32
        assert_eq!(parse_ipv4(b"4294967295").unwrap(), -1); // 255.255.255.255
        assert!(parse_ipv4(b"4294967296").is_err());
        assert!(parse_ipv4(b"-2147483649").is_err());

        // M5: Sniffer excludes inf/infinity/nan/1e-400/10d from DOUBLE inference; Java CsvNativeDecoder
        // owns post-sanitization Unicode case-insensitive column-name deduplication.
        let s_nonfinite = sniff_sample(
            b"id,x,x,x\n1,inf,infinity,nan\n2,-inf,NaN,Infinity\n",
            SniffOptions::default(),
        )
        .unwrap();
        assert!(s_nonfinite.has_header);
        assert_eq!(s_nonfinite.column_names, vec!["id", "x", "x", "x"]);
        assert_eq!(s_nonfinite.column_types[0].tag(), ColumnTypeTag::Long);
        assert_eq!(s_nonfinite.column_types[1].tag(), ColumnTypeTag::Varchar);
        assert_eq!(s_nonfinite.column_types[2].tag(), ColumnTypeTag::Varchar);
        assert_eq!(s_nonfinite.column_types[3].tag(), ColumnTypeTag::Varchar);

        let s_dup_only = sniff_sample(
            b"x,x,x\ninf,infinity,nan\n-inf,NaN,Infinity\n",
            SniffOptions { delimiter: None, has_header: Some(true) },
        )
        .unwrap();
        assert_eq!(s_dup_only.column_names, vec!["x", "x", "x"]);
        assert!(s_dup_only
            .column_types
            .iter()
            .all(|t| t.tag() == ColumnTypeTag::Varchar));

        // M5 consistency: underflow/Java-suffix tokens that parse_f64_copy rejects or shouldn't auto-type
        // stay VARCHAR in sniffer rather than failing during scan.
        let s_underflow = sniff_sample(
            b"a,b,c\n1e-400,10d,0x1p3\n1.5,2.5,3.5\n",
            SniffOptions::default(),
        )
        .unwrap();
        assert_eq!(s_underflow.column_types[0].tag(), ColumnTypeTag::Varchar);
        assert_eq!(s_underflow.column_types[1].tag(), ColumnTypeTag::Varchar);
        assert_eq!(s_underflow.column_types[2].tag(), ColumnTypeTag::Varchar);

        // Leading ASCII control bytes (0x00..=0x1F) must NOT classify as DOUBLE.
        let s_ctrl = sniff_sample(b"c\n\x011.5\n", SniffOptions::default()).unwrap();
        assert_eq!(s_ctrl.column_types[0].tag(), ColumnTypeTag::Varchar);

        // H5: Sniffer & SIMD scanner reconciliation for literal `"` in TSV & CSV vs quoted TSV.
        let tsv_lit = b"1\t5\" pipe\n2\tplain\n";
        let s_tsv_lit = sniff_sample(
            tsv_lit,
            SniffOptions { delimiter: Some(b'\t'), has_header: Some(false) },
        )
        .unwrap();
        assert!(!s_tsv_lit.has_quotes);
        cur = 0;
        let n = h3_bufs
            .parse_batch(
                tsv_lit,
                &mut cur,
                tsv_lit.len(),
                true,
                b'\t',
                s_tsv_lit.has_quotes,
                2,
                16,
                tier,
            )
            .unwrap();
        assert_eq!(n, 2);

        let tsv_quoted = b"1\t\"hello\tworld\"\n2\t\"a \"\"b\"\"\"\n";
        let s_tsv_q = sniff_sample(
            tsv_quoted,
            SniffOptions { delimiter: Some(b'\t'), has_header: Some(false) },
        )
        .unwrap();
        assert!(s_tsv_q.has_quotes);
        cur = 0;
        let n = h3_bufs
            .parse_batch(
                tsv_quoted,
                &mut cur,
                tsv_quoted.len(),
                true,
                b'\t',
                s_tsv_q.has_quotes,
                2,
                16,
                tier,
            )
            .unwrap();
        assert_eq!(n, 2);

        let csv_lit = b"id,desc\n1,5\" pipe\n2,plain\n";
        let s_csv_lit = sniff_sample(csv_lit, SniffOptions::default()).unwrap();
        assert!(!s_csv_lit.has_quotes);

        // R-H1: Unquoted TSV fields starting with literal `"` (closed before trailing text or unclosed).
        for (input, expected_rows, expected_last) in [
            (
                b"1\t\"Breaking News\" at 10\n".as_slice(),
                1usize,
                b"\"Breaking News\" at 10".as_slice(),
            ),
            (
                b"1\thello\n2\t\"Breaking News\" at 10\n".as_slice(),
                2usize,
                b"\"Breaking News\" at 10".as_slice(),
            ),
            (
                b"1\thello\n2\t\"unclosed quote in title\n3\tplain\n".as_slice(),
                3usize,
                b"plain".as_slice(),
            ),
        ] {
            let s = sniff_sample(
                input,
                SniffOptions { delimiter: Some(b'\t'), has_header: Some(false) },
            )
            .unwrap();
            assert!(!s.has_quotes, "expected has_quotes=false for {input:?}");
            assert_eq!(s.column_names.len(), 2);
            cur = 0;
            let n = h3_bufs
                .parse_batch(
                    input,
                    &mut cur,
                    input.len(),
                    true,
                    b'\t',
                    s.has_quotes,
                    2,
                    16,
                    tier,
                )
                .unwrap();
            assert_eq!(n, expected_rows);
            let aux = &h3_bufs.column_aux_slice(1)[(n - 1) * 16..n * 16];
            let hdr = u64::from_le_bytes(aux[0..8].try_into().unwrap());
            let ptr = u64::from_le_bytes(aux[8..16].try_into().unwrap());
            let got = unsafe { std::slice::from_raw_parts(ptr as *const u8, (hdr >> 4) as usize) };
            assert_eq!(got, expected_last);
        }

        // R2-H1 & R2-M1: Truncated 256 KiB sample boundaries on valid multi-line / CRLF quoted TSVs.
        for truncated_sample in [
            // Truncated mid-quoted-field after embedded `\n` on a later row (R2-H1).
            b"1\t\"hello\nworld\"\n2\t\"line1\nstraddling_sample_boundary".as_slice(),
            // Truncated right after closing `"` at exact sample end (R2-M1).
            b"1\t\"hello\"\n2\t\"cut_after_quote\"".as_slice(),
            // Truncated between `"\r` and `\n` at exact sample end (R2-M1).
            b"1\t\"hello\"\r\n2\t\"cut_after_cr\"\r".as_slice(),
        ] {
            let s = crate::csv_read::sniffer::sniff_sample_with_eof(
                truncated_sample,
                SniffOptions { delimiter: Some(b'\t'), has_header: Some(false) },
                false,
            )
            .unwrap();
            assert!(
                s.has_quotes,
                "expected has_quotes=true for truncated quoted TSV {truncated_sample:?}"
            );
            assert_eq!(s.column_names.len(), 2);
        }

        // L4: Sniffer rejects > 65,536 columns cleanly.
        let mut wide_commas = vec![b','; 70_000];
        wide_commas.push(b'\n');
        let err = sniff_sample(
            &wide_commas,
            SniffOptions { delimiter: Some(b','), has_header: Some(false) },
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("maximum supported column count"),
            "unexpected L4 error: {err}"
        );

        // D1: Bare \r inside unquoted field is preserved verbatim without breaking row framing.
        let bare_cr = b"1,foo\rbar\n2,baz\r\n";
        cur = 0;
        let n = h3_bufs
            .parse_batch(
                bare_cr,
                &mut cur,
                bare_cr.len(),
                true,
                b',',
                true,
                2,
                16,
                tier,
            )
            .unwrap();
        assert_eq!(n, 2);
        let aux0 = &h3_bufs.column_aux_slice(1)[0..16];
        let hdr0 = u64::from_le_bytes(aux0[0..8].try_into().unwrap());
        let ptr0 = u64::from_le_bytes(aux0[8..16].try_into().unwrap());
        let s0 = unsafe { std::slice::from_raw_parts(ptr0 as *const u8, (hdr0 >> 4) as usize) };
        assert_eq!(s0, b"foo\rbar");
        let aux1 = &h3_bufs.column_aux_slice(1)[16..32];
        let hdr1 = u64::from_le_bytes(aux1[0..8].try_into().unwrap());
        let ptr1 = u64::from_le_bytes(aux1[8..16].try_into().unwrap());
        let s1 = unsafe { std::slice::from_raw_parts(ptr1 as *const u8, (hdr1 >> 4) as usize) };
        assert_eq!(s1, b"baz");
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

    #[test]
    fn simd_chunk_boundary_matches_reference_across_tiers() {
        use super::simd_scan::scan_chunk_boundary;

        let mut data = Vec::new();
        for pad in [0usize, 1, 7, 31, 63, 64, 65, 127, 128] {
            data.extend(std::iter::repeat_n(b'a', pad));
            data.extend_from_slice(b",\"line1\nline2\"\"q\",tail\nplain,line\r\n");
        }
        let plain = b"col1,col2,col3\n1,2,3\n4,5,6\n";
        let tiers = all_supported_tiers();

        for slice in [
            data.as_slice(),
            plain.as_slice(),
            b"".as_slice(),
            b"\"".as_slice(),
        ] {
            // Compute exact scalar ground truth.
            let mut in_q = false;
            let mut first_even = None;
            let mut first_odd = None;
            let mut even_cnt = 0u64;
            let mut odd_cnt = 0u64;
            let mut had_q = false;
            for (i, &b) in slice.iter().enumerate() {
                if b == b'"' {
                    had_q = true;
                    in_q = !in_q;
                } else if b == b'\n' {
                    if !in_q {
                        if first_even.is_none() {
                            first_even = Some(i);
                        }
                        even_cnt += 1;
                    } else {
                        if first_odd.is_none() {
                            first_odd = Some(i);
                        }
                        odd_cnt += 1;
                    }
                }
            }
            for &tier in &tiers {
                let st = scan_chunk_boundary(slice, b',', None, None, None, tier);
                assert_eq!(st.quote_parity, u8::from(in_q), "tier={tier:?}");
                assert_eq!(st.first_even_nl, first_even, "tier={tier:?}");
                assert_eq!(st.first_odd_nl, first_odd, "tier={tier:?}");
                assert_eq!(st.even_nl_count, even_cnt, "tier={tier:?}");
                assert_eq!(st.odd_nl_count, odd_cnt, "tier={tier:?}");
                assert_eq!(st.had_quotes, had_q, "tier={tier:?}");
            }
        }
    }

    #[test]
    fn copy_parsers_match_questdb_type_adapter_semantics() {
        use super::parsers::*;

        // BooleanAdapter: case-insensitive "true" -> 1, anything else -> 0 (never errors)
        assert_eq!(parse_bool_copy(b"true").unwrap(), 1);
        assert_eq!(parse_bool_copy(b"TRUE").unwrap(), 1);
        assert_eq!(parse_bool_copy(b"TrUe").unwrap(), 1);
        assert_eq!(parse_bool_copy(b"false").unwrap(), 0);
        assert_eq!(parse_bool_copy(b"BOOL").unwrap(), 0);
        assert_eq!(parse_bool_copy(b"").unwrap(), 0);

        // CharAdapter: empty/"null" -> 0, else first byte
        assert_eq!(parse_char_copy(b"").unwrap(), 0);
        assert_eq!(parse_char_copy(b"null").unwrap(), 0);
        assert_eq!(parse_char_copy(b"CHAR").unwrap(), b'C' as u16);

        // Byte/Short truncation matching (byte)/(short) Numbers.parseInt
        assert_eq!(parse_i8_copy(b"106").unwrap(), 106);
        assert_eq!(parse_i16_copy(b"120000").unwrap(), 120_000i32 as i16);
        assert!(parse_i8_copy(b"BYTE").is_err());

        // Int/Long sentinel values, underscores, and trailing L
        assert_eq!(parse_i32_copy(b"-2147483648").unwrap(), i32::MIN);
        assert_eq!(parse_i32_copy(b"1_000_000").unwrap(), 1_000_000);
        assert_eq!(parse_i64_copy(b"-9223372036854775808").unwrap(), i64::MIN);
        assert_eq!(parse_i64_copy(b"1_000_000L").unwrap(), 1_000_000);
        assert_eq!(parse_i64_copy(b"-42l").unwrap(), -42);

        // UUID: empty -> NULL, "null" -> error
        assert_eq!(parse_uuid_copy(b"").unwrap(), [i64::MIN, i64::MIN]);
        assert!(parse_uuid_copy(b"null").is_err());

        // Strict timestamp format modes
        assert_eq!(
            parse_timestamp_us_copy(b"2024-01-01T00:00:00.123456Z", TS_FMT_ISO_T_MICROS_Z).unwrap(),
            1_704_067_200_123_456
        );
        assert_eq!(
            parse_timestamp_us_copy(
                b"2024-01-01T02:00:00.123456UTC+02:00",
                TS_FMT_ISO_T_MICROS_Z
            )
            .unwrap(),
            1_704_067_200_123_456
        );
        assert_eq!(
            parse_timestamp_us_copy(b"2024-01-01T00:00:00.123456GMT", TS_FMT_ISO_T_MICROS_Z)
                .unwrap(),
            1_704_067_200_123_456
        );
        assert!(
            parse_timestamp_us_copy(b"2024-01-01T00:00:00.123456789Z", TS_FMT_ISO_T_MICROS_Z)
                .is_err()
        );
        // Optional fractional seconds for U+ / N+
        assert_eq!(
            parse_timestamp_us_copy(b"2024-01-01T00:00:00Z", TS_FMT_ISO_T_VAR_FRAC_6_Z).unwrap(),
            1_704_067_200_000_000
        );
        assert_eq!(
            parse_timestamp_us_copy(b"2024-01-01T00:00:00.5Z", TS_FMT_ISO_T_VAR_FRAC_6_Z).unwrap(),
            1_704_067_200_500_000
        );
        assert!(parse_timestamp_us_copy(
            b"2024-01-01T00:00:00.1234567Z",
            TS_FMT_ISO_T_VAR_FRAC_6_Z
        )
        .is_err());
        assert_eq!(
            parse_timestamp_ns_copy(b"2024-01-01T00:00:00.123456789Z", TS_FMT_ISO_T_VAR_FRAC_9_Z)
                .unwrap(),
            1_704_067_200_123_456_789
        );
        assert_eq!(
            parse_timestamp_ns_copy(b"9214646399999999999", TS_FMT_RAW_INT64).unwrap(),
            COPY_MAX_VALID_TS_NANOS
        );
        assert!(is_valid_designated_ts(COPY_MAX_VALID_TS_NANOS, true));
        assert!(!is_valid_designated_ts(COPY_MAX_VALID_TS_NANOS + 1, true));
        assert!(!is_valid_designated_ts(-1, false));
        assert!(is_valid_designated_ts(COPY_MAX_VALID_TS_MICROS, false));
        assert!(!is_valid_designated_ts(COPY_MAX_VALID_TS_MICROS + 1, false));
    }

    #[test]
    fn batch_copy_handles_skip_row_abort_blank_lines_and_trailing_comma() {
        use super::batch::CsvCopyOptions;
        use super::parsers::{TS_FMT_ISO_T_MICROS_Z, TS_FMT_RAW_INT64};

        let tas = TestAllocatorState::new();
        let tier = Tier::detect();
        let specs = [
            CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec {
                file_col_idx: 1,
                col_type: ColumnType::new(ColumnTypeTag::Timestamp, 0),
            },
            CsvColumnSpec {
                file_col_idx: 2,
                col_type: ColumnType::new(ColumnTypeTag::Symbol, 0),
            },
        ];
        let mut bufs = CsvBatchBuffers::new_for_copy(tas.allocator(), &specs).unwrap();
        let modes = [0u8, TS_FMT_ISO_T_MICROS_Z, 0u8];

        // Mix valid rows, blank line, trailing comma, bad timestamp, bad int, empty quoted symbol
        let csv = concat!(
            "1,2024-01-01T00:00:00.000000Z,\"symA\"\n",
            "\n",
            "bad_int,2024-01-01T00:01:00.000000Z,symB\n",
            "3,NOT_A_TS,symC\n",
            "4,2024-01-01T00:02:00.000000Z,\"\",extra_trailing\n",
            "5,1969-12-31T23:59:59.000000Z,pre1970\n",
        );

        let mut cur = 0usize;
        let out = bufs
            .parse_batch_copy(
                csv.as_bytes(),
                &mut cur,
                csv.len(),
                true,
                b',',
                true,
                3,
                1024,
                CsvCopyOptions {
                    skip_bad_rows: true,
                    designated_ts_proj_idx: Some(1),
                    designated_ts_is_nano: false,
                    col_ts_modes: &modes,
                    start_line_num: 0,
                    has_omitted_cols: false,
                },
                tier,
            )
            .unwrap();
        // 5 non-blank rows seen: row 0 valid, row 1 col_err, row 2 ts_err, row 3 valid (""->NULL),
        // row 4 ts_err (pre-1970 OOB).
        assert_eq!(out.rows_seen, 5);
        assert_eq!(out.rows_valid, 2);
        assert_eq!(out.ts_errors, 2);
        assert_eq!(out.col_errors, 1);

        // Verify row 3 quoted empty SYMBOL became NULL (header bit 4 set).
        let sym_aux = bufs.column_aux_slice(2);
        let h1 = u64::from_le_bytes(sym_aux[16..24].try_into().unwrap());
        assert_eq!(h1 & 4, 4, "quoted empty SYMBOL must be NULL in COPY mode");

        // In ABORT mode, timestamp error in same tile must report before earlier col error!
        cur = 0;
        let err = bufs
            .parse_batch_copy(
                csv.as_bytes(),
                &mut cur,
                csv.len(),
                true,
                b',',
                true,
                3,
                1024,
                CsvCopyOptions {
                    skip_bad_rows: false,
                    designated_ts_proj_idx: Some(1),
                    designated_ts_is_nano: false,
                    col_ts_modes: &modes,
                    start_line_num: 0,
                    has_omitted_cols: false,
                },
                tier,
            )
            .unwrap_err();
        assert!(err.is_ts_error);
        assert!(!err.is_ts_oob);
        assert_eq!(err.file_col_idx, 1);
        assert_eq!(err.line_num, 2);

        // Verify nanos raw int64 OOB sets is_ts_oob = true.
        let ns_type = ColumnType::new_raw(
            ColumnType::new(ColumnTypeTag::Timestamp, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG).code(),
        )
        .unwrap();
        let ns_specs = [
            CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec { file_col_idx: 1, col_type: ns_type },
        ];
        let mut ns_bufs = CsvBatchBuffers::new(tas.allocator(), &ns_specs).unwrap();
        let ns_csv = b"1,9214646399999999999\n2,9214646400000000000\n";
        let mut ns_cur = 0usize;
        let ns_err = ns_bufs
            .parse_batch_copy(
                ns_csv,
                &mut ns_cur,
                ns_csv.len(),
                true,
                b',',
                false,
                2,
                16,
                CsvCopyOptions {
                    skip_bad_rows: false,
                    designated_ts_proj_idx: Some(1),
                    designated_ts_is_nano: true,
                    col_ts_modes: &[0, TS_FMT_RAW_INT64],
                    start_line_num: 0,
                    has_omitted_cols: false,
                },
                tier,
            )
            .unwrap_err();
        assert!(ns_err.is_ts_error);
        assert!(ns_err.is_ts_oob);
        assert_eq!(ns_err.line_num, 1);
        assert_eq!(ns_err.file_col_idx, 1);
    }

    #[test]
    fn copy_ingest_parallel_native_and_parquet_roundtrip_zero_leak() {
        use super::copy_ingest::{CopyColSpec, CopyIngestSession};
        use super::parsers::TS_FMT_ISO_T_MICROS_Z;
        use crate::parquet_write::direct_sink::{
            DirectEncodeOptions, PartitionEncodeTarget, SymbolEncodeDesc, PARTITION_BY_DAY,
        };

        // Generate > 1.2 MiB multi-day O3 CSV to force multi-worker chunking & partition merging.
        let mut csv = Vec::with_capacity(1_500_000);
        let total_good = 16_000usize;
        for i in 0..total_good {
            // Interleave 3 days out of order with quotes, multi-line fields, symbols, and NULLs.
            let day = (i % 3) + 1;
            let sec = (total_good - i) % 3600;
            let mm = sec / 60;
            let ss = sec % 60;
            let sym = if i % 11 == 0 {
                ""
            } else if i % 3 == 0 {
                "alpha"
            } else if i % 3 == 1 {
                "beta"
            } else {
                "gamma"
            };
            let line = if i % 17 == 0 {
                format!(
                    "{i},2024-01-0{day}T00:{mm:02}:{ss:02}.000000Z,\"{sym}\",\"multi\nline \"\"quoted\"\" {i}\",\"str_{i}\"\r\n"
                )
            } else {
                format!("{i},2024-01-0{day}T00:{mm:02}:{ss:02}.000000Z,{sym},v_{i},s_{i}\n")
            };
            csv.extend_from_slice(line.as_bytes());
        }
        // Append one bad timestamp and one bad int row to test SKIP_ROW stats across workers.
        csv.extend_from_slice(b"99999,BAD_TS,alpha,v,s\n");
        csv.extend_from_slice(b"BAD_INT,2024-01-01T00:00:00.000000Z,alpha,v,s\n");

        let specs = vec![
            CopyColSpec {
                name: "id".to_string(),
                col_id: 0,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
                file_col_idx: Some(0),
                ts_format_mode: 0,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
            },
            CopyColSpec {
                name: "ts".to_string(),
                col_id: 1,
                col_type: ColumnType::new(ColumnTypeTag::Timestamp, 0),
                file_col_idx: Some(1),
                ts_format_mode: TS_FMT_ISO_T_MICROS_Z,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: true,
            },
            CopyColSpec {
                name: "sym".to_string(),
                col_id: 2,
                col_type: ColumnType::new(ColumnTypeTag::Symbol, 0),
                file_col_idx: Some(2),
                ts_format_mode: 0,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
            },
            CopyColSpec {
                name: "vc".to_string(),
                col_id: 3,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
                file_col_idx: Some(3),
                ts_format_mode: 0,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
            },
            CopyColSpec {
                name: "st".to_string(),
                col_id: 4,
                col_type: ColumnType::new(ColumnTypeTag::String, 0),
                file_col_idx: Some(4),
                ts_format_mode: 0,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
            },
            CopyColSpec {
                name: "omitted".to_string(),
                col_id: 5,
                col_type: ColumnType::new(ColumnTypeTag::Long, 0),
                file_col_idx: None,
                ts_format_mode: 0,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
            },
        ];

        let tas = TestAllocatorState::new();
        let tmp_dir =
            std::env::temp_dir().join(format!("qdb_copy_ingest_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir).unwrap();

        // 1. Native finalization across 4 workers
        {
            let mut session = CopyIngestSession::stage(
                tas.allocator(),
                "test_tbl".to_string(),
                specs.clone(),
                1,
                PARTITION_BY_DAY,
                false,
                &csv,
                0,
                0,
                b',',
                5,
                true,
                4,
                None,
            )
            .unwrap();
            let st = session.stats();
            assert_eq!(st.rows_valid as usize, total_good);
            assert_eq!(st.rows_seen as usize, total_good + 2);
            assert_eq!(st.ts_errors, 1);
            assert_eq!(st.col_errors, 1);
            assert_eq!(st.partition_count, 3);

            // Parse unified symbols wire format: 1 symbol column with 3 distinct values + has_null.
            let wire = session.unified_symbols_wire();
            assert_eq!(u32::from_le_bytes(wire[0..4].try_into().unwrap()), 1);
            assert_eq!(u32::from_le_bytes(wire[4..8].try_into().unwrap()), 2);
            assert_eq!(wire[8], 1, "symbol column must record has_null");
            let u_cnt = u32::from_le_bytes(wire[12..16].try_into().unwrap()) as usize;
            assert_eq!(u_cnt, 3);
            let remap: Vec<i32> = (0..u_cnt as i32).collect();

            let u2g = [None, None, Some(remap.as_slice()), None, None, None];
            session.prepare_native(&u2g, None).unwrap();
            let summaries = session.partition_summaries().to_vec();
            assert_eq!(summaries.len(), 3);
            let sum_rows: usize = summaries.iter().map(|(_, r)| *r).sum();
            assert_eq!(sum_rows, total_good);

            // Verify timestamps in partition 0 are sorted non-decreasing!
            let ts_ptrs = session.merged_column_buffer_ptrs(0, 1).unwrap();
            assert_eq!(ts_ptrs[1] as usize, summaries[0].1 * 8);
            let ts_bytes =
                unsafe { std::slice::from_raw_parts(ts_ptrs[0] as *const u8, ts_ptrs[1] as usize) };
            let mut prev = i64::MIN;
            for chunk in ts_bytes.as_chunks::<8>().0 {
                let v = i64::from_le_bytes(*chunk);
                assert!(v >= prev, "native partition timestamps must be sorted");
                prev = v;
            }
            // Verify omitted column buffer is all LONG_NULL (i64::MIN).
            let omit_ptrs = session.merged_column_buffer_ptrs(0, 5).unwrap();
            assert_eq!(omit_ptrs[1] as usize, summaries[0].1 * 8);
            let omit_bytes = unsafe {
                std::slice::from_raw_parts(omit_ptrs[0] as *const u8, omit_ptrs[1] as usize)
            };
            for chunk in omit_bytes.as_chunks::<8>().0 {
                assert_eq!(i64::from_le_bytes(*chunk), i64::MIN);
            }
            for p in 0..3 {
                session.release_merged_partition(p);
            }
        }
        assert_eq!(tas.rss_mem_used(), 0, "native copy_ingest leaked memory");

        // 2. Direct Parquet finalization across 4 workers
        {
            let mut session = CopyIngestSession::stage(
                tas.allocator(),
                "test_tbl".to_string(),
                specs,
                1,
                PARTITION_BY_DAY,
                false,
                &csv,
                0,
                0,
                b',',
                5,
                true,
                4,
                None,
            )
            .unwrap();
            // Build QuestDB SymbolMapWriter-compatible UTF-16 values + offsets from wire buffer.
            let wire = session.unified_symbols_wire();
            let u_cnt = u32::from_le_bytes(wire[12..16].try_into().unwrap()) as usize;
            let mut pos = 16usize;
            let mut sym_vals: Vec<u8> = Vec::new();
            let mut sym_offs: Vec<u64> = Vec::with_capacity(u_cnt);
            for _ in 0..u_cnt {
                let blen = u32::from_le_bytes(wire[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                let s = std::str::from_utf8(&wire[pos..pos + blen]).unwrap();
                pos += blen;
                sym_offs.push(sym_vals.len() as u64);
                let utf16: Vec<u16> = s.encode_utf16().collect();
                sym_vals.extend_from_slice(&(utf16.len() as i32).to_le_bytes());
                for u in utf16 {
                    sym_vals.extend_from_slice(&u.to_le_bytes());
                }
            }
            let remap: Vec<i32> = (0..u_cnt as i32).collect();
            let sym_desc = SymbolEncodeDesc {
                col_idx: 2,
                not_null_hint: 0,
                values_ptr: sym_vals.as_ptr() as u64,
                values_size: sym_vals.len() as u64,
                offsets_ptr: sym_offs.as_ptr() as u64,
                symbol_count: u_cnt as u64,
                remap_ptr: remap.as_ptr() as u64,
                remap_len: remap.len() as u64,
            };

            let pq_paths: Vec<String> = (0..3)
                .map(|p| {
                    tmp_dir
                        .join(format!("pq_p{p}.parquet"))
                        .to_string_lossy()
                        .into_owned()
                })
                .collect();
            let pq_targets: Vec<PartitionEncodeTarget> = pq_paths
                .iter()
                .enumerate()
                .map(|(p, path)| PartitionEncodeTarget {
                    partition_idx: p as i32,
                    parquet_meta_fd: -1,
                    dest_path_ptr: path.as_ptr() as u64,
                    dest_path_len: path.len() as i32,
                    _pad: 0,
                })
                .collect();
            let opts = DirectEncodeOptions {
                compression_codec: 0,
                statistics_enabled: true,
                raw_array_encoding: false,
                row_group_size: Some(4096),
                row_group_max_bytes: None,
                data_page_size: Some(64 * 1024),
                version: 1,
                bloom_filter_fpp: 0.01,
                min_compression_ratio: 0.0,
                seq_txn: 0,
            };
            let res = session
                .finalize_parquet(&pq_targets, &[sym_desc], opts, None)
                .unwrap();
            assert_eq!(res.len(), 3);
            let sum_rows: i64 = res.iter().map(|r| r.row_count).sum();
            assert_eq!(sum_rows as usize, total_good);
            for (p, r) in res.iter().enumerate() {
                assert!(r.parquet_file_size > 100);
                let meta = std::fs::metadata(&pq_paths[p]).unwrap();
                assert_eq!(meta.len() as i64, r.parquet_file_size);
            }
        }
        assert_eq!(tas.rss_mem_used(), 0, "parquet copy_ingest leaked memory");
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn c1_parse_batch_copy_non_eof_trailing_partial_line_does_not_loop() {
        use super::batch::CsvCopyOptions;

        let tas = TestAllocatorState::new();
        let tier = Tier::detect();
        let specs = [
            CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec {
                file_col_idx: 1,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
        ];
        let mut bufs = CsvBatchBuffers::new_for_copy(tas.allocator(), &specs).unwrap();
        let modes = [0u8, 0u8];
        let opts = CsvCopyOptions {
            skip_bad_rows: false,
            designated_ts_proj_idx: None,
            designated_ts_is_nano: false,
            col_ts_modes: &modes,
            start_line_num: 0,
            has_omitted_cols: false,
        };

        // Multi-column partial trailing line with is_eof=false must stop cleanly at byte 4.
        let csv = b"1,2\n3,4";
        let mut cur = 0usize;
        let out = bufs
            .parse_batch_copy(
                csv,
                &mut cur,
                csv.len(),
                false,
                b',',
                false,
                2,
                16,
                opts,
                tier,
            )
            .unwrap();
        assert_eq!(out.rows_valid, 1);
        assert_eq!(out.rows_seen, 1);
        assert_eq!(
            cur, 4,
            "cursor must stop at start of incomplete trailing row"
        );

        // Second call on only the trailing partial line with is_eof=false must return 0 without looping.
        let out2 = bufs
            .parse_batch_copy(
                csv,
                &mut cur,
                csv.len(),
                false,
                b',',
                false,
                2,
                16,
                opts,
                tier,
            )
            .unwrap();
        assert_eq!(out2.rows_valid, 0);
        assert_eq!(cur, 4);

        // Final call with is_eof=true finishes the trailing row.
        let out3 = bufs
            .parse_batch_copy(
                csv,
                &mut cur,
                csv.len(),
                true,
                b',',
                false,
                2,
                16,
                opts,
                tier,
            )
            .unwrap();
        assert_eq!(out3.rows_valid, 1);
        assert_eq!(cur, csv.len());
    }

    #[test]
    fn c5_h8b_m6_scan_chunk_boundary_wide_narrow_scalar_parity() {
        use super::simd_scan::{
            scan_chunk_boundary, scan_chunk_boundary_narrow_for_test, ChunkBoundaryStats,
        };

        fn scalar_reference(
            bytes: &[u8],
            delim: u8,
            prev_byte: Option<u8>,
            prev_prev_byte: Option<u8>,
            next_byte: Option<u8>,
        ) -> ChunkBoundaryStats {
            let is_soq = |opt: Option<u8>| match opt {
                None => true,
                Some(b) => b == delim || b == b'\n' || b == b'\r' || b == b'"',
            };
            let mut in_q = false;
            let mut st = ChunkBoundaryStats::default();
            for i in 0..bytes.len() {
                let b = bytes[i];
                let prev1 = if i > 0 { Some(bytes[i - 1]) } else { prev_byte };
                let prev2 = if i >= 2 {
                    Some(bytes[i - 2])
                } else if i == 1 {
                    prev_byte
                } else {
                    prev_prev_byte
                };
                let next1 = if i + 1 < bytes.len() {
                    Some(bytes[i + 1])
                } else {
                    next_byte
                };
                if b == b'\r' && next1 != Some(b'\n') {
                    if !in_q {
                        st.had_bare_cr_even = true;
                    } else {
                        st.had_bare_cr_odd = true;
                    }
                }
                if b == b'"' {
                    st.had_quotes = true;
                    in_q = !in_q;
                    // Under even initial parity: in_q==true means opening quote, false means closing.
                    if in_q {
                        if !is_soq(prev1) {
                            st.had_non_rfc_quote_even = true;
                        }
                        if !is_soq(next1) {
                            st.had_non_rfc_quote_odd = true;
                        }
                    } else {
                        if !is_soq(next1) {
                            st.had_non_rfc_quote_even = true;
                        }
                        if !is_soq(prev1) {
                            st.had_non_rfc_quote_odd = true;
                        }
                    }
                } else if b == b'\n' {
                    let is_blank = matches!(prev1, None | Some(b'\n'))
                        || (prev1 == Some(b'\r') && matches!(prev2, None | Some(b'\n')));
                    if !in_q {
                        if st.first_even_nl.is_none() {
                            st.first_even_nl = Some(i);
                        }
                        st.last_even_nl = Some(i);
                        if !is_blank {
                            st.even_nl_count += 1;
                        }
                    } else {
                        if st.first_odd_nl.is_none() {
                            st.first_odd_nl = Some(i);
                        }
                        st.last_odd_nl = Some(i);
                        if !is_blank {
                            st.odd_nl_count += 1;
                        }
                    }
                }
            }
            st.quote_parity = u8::from(in_q);
            st
        }

        let tier = Tier::detect();
        let scalar_tier = Tier::new(crate::kernel::simd::Isa::Scalar).unwrap();
        let samples: &[(&[u8], bool, bool)] = &[
            (b"a,b\nc,d\n", false, false),
            (b"a,\"b\"\"c\"\r\n\r\nd,e\n", false, false),
            // RFC-4180 bare CR inside quoted field (e.g. ClickBench hits.csv `"p\r"`): valid!
            (b"0,0,5,\"p\r\",1,1,1,6\n", false, false),
            (b"1,\"foo\rbar\rbaz\",2\r\n", false, false),
            (b"12\" pipe,1\n", false, true),
            (b"a\"\"b,1\n", false, true),
            (b"\"foo\"bar,1\n", false, true),
            (b"a,b\rc,d\n", true, false),
            (b"a,b\r", true, false),
            (b"\n\r\n\"x\n\ny\",1\n", false, false),
        ];

        for &(sample, exp_cr, exp_non_rfc) in samples {
            let ref_st = scalar_reference(sample, b',', None, None, None);
            assert_eq!(ref_st.had_bare_cr_even, exp_cr);
            assert_eq!(ref_st.had_non_rfc_quote_even, exp_non_rfc);
            let wide = scan_chunk_boundary(sample, b',', None, None, None, tier);
            let narrow = scan_chunk_boundary_narrow_for_test(sample, b',', None, None, None, tier);
            let scalar = scan_chunk_boundary(sample, b',', None, None, None, scalar_tier);
            assert_eq!(wide, ref_st, "wide mismatch on {:?}", sample);
            assert_eq!(narrow, ref_st, "narrow mismatch on {:?}", sample);
            assert_eq!(scalar, ref_st, "scalar mismatch on {:?}", sample);
        }

        // Sweep every length 0..=130 across SIMD 32-byte and 64-byte boundaries with context bytes,
        // including quoted bare CR `"p\r"` landing right on 32B/64B chunk boundaries.
        let pattern = b"1,\"ab\"\"cd\nef\r\",\"p\r\",2\r\n\n3,12\"pipe,4\r5,\"x\"\n";
        let mut buf = Vec::with_capacity(140);
        while buf.len() < 140 {
            buf.extend_from_slice(pattern);
        }
        for len in 0..=130 {
            let s = &buf[..len];
            for &(p2, p1, n1) in &[
                (None, None, None),
                (Some(b'\n'), Some(b'\r'), Some(b'\n')),
                (Some(b'a'), Some(b'"'), Some(b'z')),
                (Some(b'\n'), Some(b','), Some(b',')),
            ] {
                let ref_st = scalar_reference(s, b',', p1, p2, n1);
                let wide = scan_chunk_boundary(s, b',', p1, p2, n1, tier);
                let narrow = scan_chunk_boundary_narrow_for_test(s, b',', p1, p2, n1, tier);
                let scalar = scan_chunk_boundary(s, b',', p1, p2, n1, scalar_tier);
                assert_eq!(wide, ref_st, "wide mismatch len={len}");
                assert_eq!(narrow, ref_st, "narrow mismatch len={len}");
                assert_eq!(scalar, ref_st, "scalar mismatch len={len}");
            }
        }
    }

    #[test]
    fn h7_h8_copy_parsers_parity_floats_nanos_tz_char_ipv4() {
        use super::parsers::{
            parse_char_copy, parse_f32_copy, parse_f64_copy, parse_ipv4_copy,
            parse_timestamp_ns_copy, parse_timestamp_us_copy, TS_FMT_ISO_T_MICROS_Z,
            TS_FMT_ISO_T_NANOS_Z,
        };

        // H7: Double / Float overflow, underflow, exact special literals, suffixes, hex floats
        assert!(
            parse_f64_copy(b"1e400").is_err(),
            "f64 overflow must reject"
        );
        assert!(parse_f64_copy(b"-1e400").is_err());
        assert!(
            parse_f64_copy(b"1e-400").is_err(),
            "f64 underflow must reject"
        );
        assert!(parse_f32_copy(b"1e40").is_err(), "f32 overflow must reject");
        assert!(
            parse_f32_copy(b"1e-50").is_err(),
            "f32 underflow must reject"
        );
        assert!(parse_f64_copy(b"NaN").unwrap().is_nan());
        assert_eq!(parse_f64_copy(b"Infinity").unwrap(), f64::INFINITY);
        assert_eq!(parse_f64_copy(b"+Infinity").unwrap(), f64::INFINITY);
        assert_eq!(parse_f64_copy(b"-Infinity").unwrap(), f64::NEG_INFINITY);
        assert!(parse_f64_copy(b"inf").is_err(), "lowercase inf must reject");
        assert!(parse_f64_copy(b"nan").is_err(), "lowercase nan must reject");
        assert!(parse_f64_copy(b"NAN").is_err(), "uppercase NAN must reject");
        assert_eq!(parse_f64_copy(b"  3.5d ").unwrap(), 3.5);
        assert_eq!(parse_f32_copy(b" 1.25f ").unwrap(), 1.25f32);
        assert_eq!(parse_f64_copy(b"0x1.0p0").unwrap(), 1.0);
        assert_eq!(parse_f64_copy(b"-0x1.8p3").unwrap(), -12.0);
        assert_eq!(parse_f32_copy(b"0x1.0p-2f").unwrap(), 0.25f32);

        // H8a: 1677-09-21T00:12:43.145224193Z..999999999Z exact i128 arithmetic
        assert_eq!(
            parse_timestamp_ns_copy(b"1677-09-21T00:12:43.145224193Z", TS_FMT_ISO_T_NANOS_Z)
                .unwrap(),
            i64::MIN + 1
        );
        assert_eq!(
            parse_timestamp_ns_copy(b"1677-09-21T00:12:43.999999999Z", TS_FMT_ISO_T_NANOS_Z)
                .unwrap(),
            -9_223_372_036_000_000_001
        );

        // H8b + R2-M1: Named timezone (including IANA GMT0/GMT+0/GMT-0 and malformed GMT* suffixes)
        // triggers clean fallback error while bare invalid offsets remain parse errors.
        for sample in [
            b"2024-01-01T00:00:00.000000EST".as_slice(),
            b"2024-01-01T00:00:00.000000 EST".as_slice(),
            b"2024-01-01T00:00:00.000000America/New_York".as_slice(),
            b"2024-01-01T00:00:00.000000 America/New_York".as_slice(),
            b"2024-01-01T00:00:00.000000GMT0".as_slice(),
            b"2024-01-01T00:00:00.000000GMT+0".as_slice(),
            b"2024-01-01T00:00:00.000000GMT-0".as_slice(),
            b"2024-01-01T00:00:00.000000GMTxyz".as_slice(),
            b"2024-01-01T00:00:00.000000UTC+0".as_slice(),
        ] {
            let tz_err = parse_timestamp_us_copy(sample, TS_FMT_ISO_T_MICROS_Z).unwrap_err();
            assert!(
                tz_err.is_fallback,
                "named TZ must request fallback for {:?}",
                std::str::from_utf8(sample)
            );
        }
        for bad_bare in [
            b"2024-01-01T00:00:00.000000+0".as_slice(),
            b"2024-01-01T00:00:00.000000+25:00".as_slice(),
            b"2024-01-01T00:00:00.000000-99".as_slice(),
            b"2024-01-01T00:00:00.0000000".as_slice(),
        ] {
            let err = parse_timestamp_us_copy(bad_bare, TS_FMT_ISO_T_MICROS_Z).unwrap_err();
            assert!(
                !err.is_fallback,
                "bare invalid offset must not request fallback for {:?}",
                std::str::from_utf8(bad_bare)
            );
        }

        // H8c: Char sign extension on bytes >= 0x80 matching Java `(char) value.byteAt(0)`
        assert_eq!(parse_char_copy(&[0xC3, 0xA9]).unwrap(), 0xFFC3);
        assert_eq!(parse_char_copy(b"A").unwrap(), b'A' as u16);
        assert_eq!(parse_char_copy(b"").unwrap(), 0);

        // H8c: IPv4 leading/trailing dots & >3-digit leading-zero octets matching Numbers.parseIPv4_0
        assert_eq!(
            parse_ipv4_copy(b"0001.0002.0003.0004").unwrap(),
            0x0102_0304
        );
        assert_eq!(parse_ipv4_copy(b".1.2.3.4").unwrap(), 0x0102_0304);
        assert_eq!(parse_ipv4_copy(b"1.2.3.4.").unwrap(), 0x0102_0304);
        assert_eq!(parse_ipv4_copy(b"..1.2.3.4..").unwrap(), 0x0102_0304);
        assert!(parse_ipv4_copy(b".1.2.3").is_err());
        assert!(parse_ipv4_copy(b"1.2.3.").is_err());
        assert!(parse_ipv4_copy(b"...").is_err());
    }

    #[test]
    fn h5_h10_h11_copy_ingest_abort_priority_oom_and_blank_line_numbers() {
        use super::copy_ingest::{
            CopyColSpec, CopyIngestSession, COPY_ERR_FALLBACK, COPY_ERR_OOM, COPY_ERR_TS_PARSE,
        };
        use super::parsers::TS_FMT_ISO_T_MICROS_Z;
        use crate::parquet_write::direct_sink::PARTITION_BY_DAY;

        let specs = vec![
            CopyColSpec {
                name: "id".to_string(),
                col_id: 0,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
                file_col_idx: Some(0),
                ts_format_mode: 0,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
            },
            CopyColSpec {
                name: "ts".to_string(),
                col_id: 1,
                col_type: ColumnType::new(ColumnTypeTag::Timestamp, 0),
                file_col_idx: Some(1),
                ts_format_mode: TS_FMT_ISO_T_MICROS_Z,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: true,
            },
            CopyColSpec {
                name: "sym".to_string(),
                col_id: 2,
                col_type: ColumnType::new(ColumnTypeTag::Symbol, 0),
                file_col_idx: Some(2),
                ts_format_mode: 0,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
            },
        ];

        // H5 + H11: Build >1.2 MiB CSV across multiple chunks & tiles with:
        // - Blank lines in chunk 0
        // - A column syntax error on row 2 (Tile 0, Worker 0)
        // - A bad designated timestamp much later in Worker 1 (after >20_000 rows & blank lines)
        // Designated TS error MUST win deterministically with exact non-blank line number!
        let mut csv = Vec::with_capacity(1_400_000);
        let mut nonblank_rows = 0u64;
        for i in 0..24_000usize {
            if i % 1000 == 500 {
                csv.extend_from_slice(b"\n\r\n");
            }
            if i == 2 {
                csv.extend_from_slice(b"BAD_INT,2024-01-01T00:00:02.000000Z,alpha\n");
            } else if i == 20_000 {
                csv.extend_from_slice(b"20000,NOT_A_TIMESTAMP,beta\n");
            } else {
                let line = format!("{i},2024-01-01T00:00:00.000000Z,sym_{}\n", i % 50);
                csv.extend_from_slice(line.as_bytes());
            }
            nonblank_rows += 1;
        }
        assert_eq!(nonblank_rows, 24_000);

        let tas = TestAllocatorState::new();
        let err = CopyIngestSession::stage(
            tas.allocator(),
            "h5_tbl".to_string(),
            specs.clone(),
            1,
            PARTITION_BY_DAY,
            false,
            &csv,
            0,
            0,
            b',',
            3,
            false,
            4,
            None,
        )
        .err()
        .expect("must abort on designated timestamp error");
        assert_eq!(err.error_kind, COPY_ERR_TS_PARSE);
        assert_eq!(
            err.error_line_num, 20_000,
            "non-blank line number must not drift across chunks or blank lines"
        );
        assert_eq!(err.error_file_col_idx, 1);
        assert_eq!(tas.rss_mem_used(), 0, "aborted stage leaked memory");

        // C5: Mid-field quote in unquoted field must trigger COPY_ERR_FALLBACK
        let mid_quote_csv = b"1,2024-01-01T00:00:00.000000Z,12\" pipe\n";
        let fb = CopyIngestSession::stage(
            tas.allocator(),
            "c5_tbl".to_string(),
            specs.clone(),
            1,
            PARTITION_BY_DAY,
            false,
            mid_quote_csv,
            0,
            0,
            b',',
            3,
            false,
            1,
            None,
        )
        .err()
        .expect("mid-field quote must trigger fallback");
        assert_eq!(fb.error_kind, COPY_ERR_FALLBACK);
        assert_eq!(tas.rss_mem_used(), 0);

        // H10: Tight RSS memory limit triggers COPY_ERR_OOM cleanly with zero leak!
        let mut oom_csv = Vec::with_capacity(200_000);
        for i in 0..4_000usize {
            let line = format!("{i},2024-01-01T00:00:00.000000Z,unique_sym_{i}\n");
            oom_csv.extend_from_slice(line.as_bytes());
        }
        let tight = TestAllocatorState::new();
        tight.set_mem_rss_limit(64 * 1024);
        let oom_err = CopyIngestSession::stage(
            tight.allocator(),
            "oom_tbl".to_string(),
            specs,
            1,
            PARTITION_BY_DAY,
            false,
            &oom_csv,
            0,
            0,
            b',',
            3,
            false,
            1,
            None,
        )
        .err()
        .expect("tight memory limit must trigger COPY_ERR_OOM");
        assert_eq!(oom_err.error_kind, COPY_ERR_OOM);
        assert_eq!(tight.rss_mem_used(), 0, "OOM stage leaked memory");
    }

    #[test]
    fn r2_h1_skip_row_recover_tile_propagates_named_tz_fallback() {
        use super::batch::CsvCopyOptions;
        use super::parsers::TS_FMT_ISO_T_MICROS_Z;

        let tas = TestAllocatorState::new();
        let tier = Tier::detect();
        let specs = [
            CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
            },
            CsvColumnSpec {
                file_col_idx: 1,
                col_type: ColumnType::new(ColumnTypeTag::Timestamp, 0),
            },
            CsvColumnSpec {
                file_col_idx: 2,
                col_type: ColumnType::new(ColumnTypeTag::Symbol, 0),
            },
        ];
        let mut bufs = CsvBatchBuffers::new_for_copy(tas.allocator(), &specs).unwrap();
        let modes = [0u8, TS_FMT_ISO_T_MICROS_Z, 0u8];
        // Short row forces recover_tile_copy in SKIP_ROW mode; named TZ row in same tile must
        // propagate is_fallback instead of being silently dropped!
        let csv = concat!(
            "bad_int,2024-01-01T00:00:00.000000Z,a\n",
            "2,2024-01-01T00:01:00.000000Z\n",
            "3,2024-01-01T12:00:00.000000EST,c\n",
        );
        let mut cur = 0usize;
        let err = bufs
            .parse_batch_copy(
                csv.as_bytes(),
                &mut cur,
                csv.len(),
                true,
                b',',
                false,
                3,
                64,
                CsvCopyOptions {
                    skip_bad_rows: true,
                    designated_ts_proj_idx: Some(1),
                    designated_ts_is_nano: false,
                    col_ts_modes: &modes,
                    start_line_num: 0,
                    has_omitted_cols: false,
                },
                tier,
            )
            .unwrap_err();
        assert!(
            err.is_fallback,
            "recover_tile_copy must propagate named-TZ fallback in SKIP_ROW mode"
        );
    }

    #[test]
    fn copy_ingest_multi_worker_skip_row_unclosed_quote_and_error_priority() {
        use super::copy_ingest::{
            CopyColSpec, CopyIngestSession, COPY_ERR_FALLBACK, COPY_ERR_TS_PARSE,
        };
        use super::parsers::TS_FMT_ISO_T_MICROS_Z;
        use crate::parquet_write::direct_sink::PARTITION_BY_DAY;

        let tas = TestAllocatorState::new();
        let specs = vec![
            CopyColSpec {
                name: "id".to_string(),
                col_id: 0,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                file_col_idx: Some(0),
                ts_format_mode: 0,
            },
            CopyColSpec {
                name: "ts".to_string(),
                col_id: 1,
                col_type: ColumnType::new(ColumnTypeTag::Timestamp, 0),
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: true,
                file_col_idx: Some(1),
                ts_format_mode: TS_FMT_ISO_T_MICROS_Z,
            },
            CopyColSpec {
                name: "note".to_string(),
                col_id: 2,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                file_col_idx: Some(2),
                ts_format_mode: 0,
            },
        ];

        // Case 1 (L3 Finding #3): Multi-worker (>= 1 MiB -> >= 2 slices) SKIP_ROW CSV where
        // an unclosed quote opens inside Worker 0 and runs to EOF. Phase 2 re-syncs Worker 1+
        // to empty slices (parity 0), so EOF quote balance must check ALL workers, not just last!
        let mut unclosed_csv = Vec::with_capacity(1_300_000);
        for i in 0..10_000usize {
            let line = format!("{i},2024-01-01T00:00:00.000000Z,ok_row_{i:06}\n");
            unclosed_csv.extend_from_slice(line.as_bytes());
        }
        // Open an unclosed quote in Worker 0's slice (~400 KiB < 512 KiB).
        unclosed_csv
            .extend_from_slice(b"10000,2024-01-01T00:00:01.000000Z,\"unclosed_quote_to_eof\n");
        for i in 10_001..35_000usize {
            let line = format!("{i},2024-01-01T00:00:02.000000Z,tail_row_{i:06}\n");
            unclosed_csv.extend_from_slice(line.as_bytes());
        }
        assert!(unclosed_csv.len() > 1_024 * 1024);
        let fb = CopyIngestSession::stage(
            tas.allocator(),
            "l3_unclosed_quote".to_string(),
            specs.clone(),
            1,
            PARTITION_BY_DAY,
            false,
            &unclosed_csv,
            0,
            0,
            b',',
            3,
            true, // SKIP_ROW
            4,
            None,
        )
        .err()
        .expect("unclosed quote in Worker 0 under SKIP_ROW must trigger COPY_ERR_FALLBACK");
        assert_eq!(fb.error_kind, COPY_ERR_FALLBACK);
        assert_eq!(tas.rss_mem_used(), 0);

        // Case 2 (L3 Finding #4): Multi-worker ABORT CSV where Worker 0 hits a column error AND
        // a later short row, while Worker 1 hits a higher-priority timestamp parse error.
        // Worker 0's deferred scan must not clobber Worker 1's TS error with a bogus actual_end!
        let mut prio_csv = Vec::with_capacity(1_300_000);
        for i in 0..5_000usize {
            let line = format!("{i},2024-01-01T00:00:00.000000Z,ok_row_{i:06}\n");
            prio_csv.extend_from_slice(line.as_bytes());
        }
        // Worker 0: bad int column error followed by a short-column structural error.
        prio_csv.extend_from_slice(b"not_an_int,2024-01-01T00:00:01.000000Z,bad_col\n");
        prio_csv.extend_from_slice(b"5001,2024-01-01T00:00:01.000000Z\n");
        for i in 5_002..25_000usize {
            let line = format!("{i},2024-01-01T00:00:02.000000Z,mid_row_{i:06}\n");
            prio_csv.extend_from_slice(line.as_bytes());
        }
        // Worker 1+: invalid timestamp (must beat Worker 0's earlier column error!).
        prio_csv.extend_from_slice(b"25000,not_a_timestamp,bad_ts_in_worker1\n");
        for i in 25_001..35_000usize {
            let line = format!("{i},2024-01-01T00:00:03.000000Z,end_row_{i:06}\n");
            prio_csv.extend_from_slice(line.as_bytes());
        }
        assert!(prio_csv.len() > 1_024 * 1024);
        let ts_err = CopyIngestSession::stage(
            tas.allocator(),
            "l3_err_priority".to_string(),
            specs,
            1,
            PARTITION_BY_DAY,
            false,
            &prio_csv,
            0,
            0,
            b',',
            3,
            false, // ABORT
            4,
            None,
        )
        .err()
        .expect("Worker 1 TS error must beat Worker 0 column error");
        assert_eq!(ts_err.error_kind, COPY_ERR_TS_PARSE);
        assert_eq!(ts_err.error_line_num, 25_000);
        assert_eq!(tas.rss_mem_used(), 0);

        // Case 3 (L3 Round-2 Finding #3): ABORT CSV with an early non-TS column error followed by
        // 3,000 valid rows and a trailing unclosed quote at EOF must finish in O(B) time and
        // preserve the earlier column error cleanly (no O(B^2) re-parsing).
        let mut eof_quote_csv = Vec::with_capacity(140_000);
        eof_quote_csv.extend_from_slice(b"not_an_int,2024-01-01T00:00:00.000000Z,first_col_err\n");
        for i in 1..3_001usize {
            let line = format!("{i},2024-01-01T00:00:01.000000Z,ok_row_{i:04}\n");
            eof_quote_csv.extend_from_slice(line.as_bytes());
        }
        eof_quote_csv.extend_from_slice(b"3001,2024-01-01T00:00:02.000000Z,\"unterminated_eof");
        let specs_eof = vec![
            CopyColSpec {
                name: "id".to_string(),
                col_id: 0,
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                file_col_idx: Some(0),
                ts_format_mode: 0,
            },
            CopyColSpec {
                name: "ts".to_string(),
                col_id: 1,
                col_type: ColumnType::new(ColumnTypeTag::Timestamp, 0),
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: true,
                file_col_idx: Some(1),
                ts_format_mode: TS_FMT_ISO_T_MICROS_Z,
            },
            CopyColSpec {
                name: "note".to_string(),
                col_id: 2,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                file_col_idx: Some(2),
                ts_format_mode: 0,
            },
        ];
        let col_err = CopyIngestSession::stage(
            tas.allocator(),
            "l3_abort_eof_quote".to_string(),
            specs_eof,
            1,
            PARTITION_BY_DAY,
            false,
            &eof_quote_csv,
            0,
            0,
            b',',
            3,
            false, // ABORT
            1,
            None,
        )
        .err()
        .expect("early column error with trailing unclosed quote must return COPY_ERR_COL_SYNTAX");
        assert_eq!(col_err.error_kind, super::copy_ingest::COPY_ERR_COL_SYNTAX);
        assert_eq!(col_err.error_line_num, 0);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn p0_14_malformed_quote_rejected_across_all_simd_tiers_and_boundaries() {
        use super::simd_scan::{scan_structural, scan_structural_narrow_for_test, ScanConfig};
        use crate::kernel::simd::Isa;

        let tier = Tier::detect();
        let scalar_tier = Tier::new(Isa::Scalar).unwrap();
        let cfg = ScanConfig::new(b',', true);

        // 1. Exact P0-14 reproducer: stray mid-field quotes across two rows must NOT silently
        // swallow the newline and merge/drop rows.
        let cases: &[(&[u8], Option<usize>)] = &[
            (b"1,\"a, b\"\n2,5\" pipe\n3,6\" pipe\n4,z\n", Some(12)),
            (b"1,\"abc\"junk\n", Some(6)),
            (b"1,\"abc\"\"def\"junk\n", Some(11)),
            (b"1,a\r\"b\"\n", Some(4)),
            (b"1,\"abc\"\rjunk\n", Some(6)),
            (b"1,5\"\"6\n", Some(3)),
            // Valid RFC-4180 cases must report None.
            (b"1,\"a, b\"\n2,\"p\r\"\n3,\"\"\"x\"\"\"\n4,\"\"\n", None),
            (b"\"first\",\"second\"\r\n\"third\",\"fourth\"\r\n", None),
        ];

        let mut tok_w = vec![0u32; 256];
        let mut tok_n = vec![0u32; 256];
        let mut tok_s = vec![0u32; 256];
        for &(input, expected) in cases {
            let ow = scan_structural(input, 0, input.len(), cfg, false, &mut tok_w, tier);
            let on = scan_structural_narrow_for_test(input, 0, input.len(), cfg, false, &mut tok_n);
            let os = scan_structural(input, 0, input.len(), cfg, false, &mut tok_s, scalar_tier);
            assert_eq!(
                ow.malformed_quote_offset,
                expected,
                "wide: {:?}",
                std::str::from_utf8(input)
            );
            assert_eq!(
                on.malformed_quote_offset,
                expected,
                "narrow: {:?}",
                std::str::from_utf8(input)
            );
            assert_eq!(
                os.malformed_quote_offset,
                expected,
                "scalar: {:?}",
                std::str::from_utf8(input)
            );
            assert_eq!(&tok_w[..ow.tokens_written], &tok_s[..os.tokens_written]);
            assert_eq!(&tok_n[..on.tokens_written], &tok_s[..os.tokens_written]);
        }

        // 2. Boundary sweep: place opening/closing quotes, CRLF, and bare CR right across the
        // 32-byte and 64-byte SIMD block edges.
        for pad in 0..=70usize {
            let mut valid_crlf = vec![b'a'; pad];
            valid_crlf.extend_from_slice(b",\"xy\"\r\n");
            let ow = scan_structural(
                &valid_crlf,
                0,
                valid_crlf.len(),
                cfg,
                false,
                &mut tok_w,
                tier,
            );
            let on = scan_structural_narrow_for_test(
                &valid_crlf,
                0,
                valid_crlf.len(),
                cfg,
                false,
                &mut tok_n,
            );
            let os = scan_structural(
                &valid_crlf,
                0,
                valid_crlf.len(),
                cfg,
                false,
                &mut tok_s,
                scalar_tier,
            );
            assert_eq!(ow.malformed_quote_offset, None, "valid_crlf pad={pad}");
            assert_eq!(
                on.malformed_quote_offset, None,
                "valid_crlf narrow pad={pad}"
            );
            assert_eq!(
                os.malformed_quote_offset, None,
                "valid_crlf scalar pad={pad}"
            );

            let mut valid_escaped = vec![b'a'; pad];
            valid_escaped.extend_from_slice(b",\"x\"\"y\"\n");
            let ow = scan_structural(
                &valid_escaped,
                0,
                valid_escaped.len(),
                cfg,
                false,
                &mut tok_w,
                tier,
            );
            let on = scan_structural_narrow_for_test(
                &valid_escaped,
                0,
                valid_escaped.len(),
                cfg,
                false,
                &mut tok_n,
            );
            let os = scan_structural(
                &valid_escaped,
                0,
                valid_escaped.len(),
                cfg,
                false,
                &mut tok_s,
                scalar_tier,
            );
            assert_eq!(ow.malformed_quote_offset, None, "valid_escaped pad={pad}");
            assert_eq!(
                on.malformed_quote_offset, None,
                "valid_escaped narrow pad={pad}"
            );
            assert_eq!(
                os.malformed_quote_offset, None,
                "valid_escaped scalar pad={pad}"
            );

            let mut bad_mid = vec![b'a'; pad];
            bad_mid.extend_from_slice(b",5\" pipe\n");
            let exp_mid = Some(pad + 2);
            let ow = scan_structural(&bad_mid, 0, bad_mid.len(), cfg, false, &mut tok_w, tier);
            let on =
                scan_structural_narrow_for_test(&bad_mid, 0, bad_mid.len(), cfg, false, &mut tok_n);
            let os = scan_structural(
                &bad_mid,
                0,
                bad_mid.len(),
                cfg,
                false,
                &mut tok_s,
                scalar_tier,
            );
            assert_eq!(ow.malformed_quote_offset, exp_mid, "bad_mid pad={pad}");
            assert_eq!(
                on.malformed_quote_offset, exp_mid,
                "bad_mid narrow pad={pad}"
            );
            assert_eq!(
                os.malformed_quote_offset, exp_mid,
                "bad_mid scalar pad={pad}"
            );

            let mut bad_cr_after_close = vec![b'a'; pad];
            bad_cr_after_close.extend_from_slice(b",\"xy\"\rz\n");
            let exp_cr = Some(pad + 4);
            let ow = scan_structural(
                &bad_cr_after_close,
                0,
                bad_cr_after_close.len(),
                cfg,
                false,
                &mut tok_w,
                tier,
            );
            let on = scan_structural_narrow_for_test(
                &bad_cr_after_close,
                0,
                bad_cr_after_close.len(),
                cfg,
                false,
                &mut tok_n,
            );
            let os = scan_structural(
                &bad_cr_after_close,
                0,
                bad_cr_after_close.len(),
                cfg,
                false,
                &mut tok_s,
                scalar_tier,
            );
            assert_eq!(ow.malformed_quote_offset, exp_cr, "bad_cr pad={pad}");
            assert_eq!(on.malformed_quote_offset, exp_cr, "bad_cr narrow pad={pad}");
            assert_eq!(os.malformed_quote_offset, exp_cr, "bad_cr scalar pad={pad}");
        }

        // 3. End-to-end parse_batch: LIMIT 1 before malformed row 2 succeeds, then row 2 errors.
        let tas = TestAllocatorState::new();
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
        let csv = b"1,\"a, b\"\n2,5\" pipe\n3,6\" pipe\n4,z\n";

        let mut cur = 0usize;
        let rows = bufs
            .parse_batch(csv, &mut cur, csv.len(), true, b',', true, 2, 1, tier)
            .expect("LIMIT 1 before malformed row must succeed");
        assert_eq!(rows, 1);
        assert_eq!(cur, 9);

        let err = bufs
            .parse_batch(csv, &mut cur, csv.len(), true, b',', true, 2, 16, tier)
            .unwrap_err();
        assert!(
            err.message.contains("malformed quoted field"),
            "unexpected error: {}",
            err.message
        );
        assert!(
            err.message.contains("byteOffset=12"),
            "expected byteOffset=12 in: {}",
            err.message
        );

        // Full batch without LIMIT also rejects immediately instead of merging rows 2 and 3.
        let mut cur_all = 0usize;
        let err_all = bufs
            .parse_batch(csv, &mut cur_all, csv.len(), true, b',', true, 2, 16, tier)
            .unwrap_err();
        assert!(err_all.message.contains("malformed quoted field"));
        assert!(err_all.message.contains("byteOffset=12"));

        // Single-column CSV with stray quote on row 2 must also reject via the 1-col fast path.
        let specs1 = [CsvColumnSpec {
            file_col_idx: 0,
            col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
        }];
        let mut bufs1 = CsvBatchBuffers::new(tas.allocator(), &specs1).unwrap();
        let csv1 = b"\"ok\"\n5\" pipe\n6\" pipe\n";
        let mut cur1 = 0usize;
        let err1 = bufs1
            .parse_batch(csv1, &mut cur1, csv1.len(), true, b',', true, 1, 16, tier)
            .unwrap_err();
        assert!(err1.message.contains("malformed quoted field"));
        assert!(err1.message.contains("byteOffset=6"));
    }

    #[test]
    fn sniffer_full_buffer_and_unquoted_mode_quote_detection() {
        let tier = Tier::detect();
        let tas = TestAllocatorState::new();

        // 1. First quoted field appears at row 300 (> 256 rows, well within 256 KiB sample):
        //    sniffer must scan the full sample buffer and enable `has_quotes = true`.
        let mut tsv_late_quote = Vec::new();
        for i in 0..299 {
            tsv_late_quote.extend_from_slice(format!("{i}\tplain_{i}\n").as_bytes());
        }
        tsv_late_quote.extend_from_slice(b"300\t\"a\n301\tb\"\n302\t\"He said \"\"hi\"\"\"\n");
        let sniffed = sniff_sample(
            &tsv_late_quote,
            SniffOptions { delimiter: Some(b'\t'), has_header: Some(false) },
        )
        .unwrap();
        assert!(
            sniffed.has_quotes,
            "sniffer must detect quoted fields appearing past row 256 within sample buffer"
        );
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
        let mut cur = 0usize;
        let rows = bufs
            .parse_batch(
                &tsv_late_quote,
                &mut cur,
                tsv_late_quote.len(),
                true,
                b'\t',
                sniffed.has_quotes,
                2,
                512,
                tier,
            )
            .unwrap();
        assert_eq!(rows, 301);

        // 2. When strict unquoted mode (`!has_quotes && !saw_unquoted_quote`) encounters a genuine
        //    quoted field later in the file (e.g. past the 256 KiB sniff buffer),
        //    `parse_batch_with_quote_check` must fail cleanly rather than silently keeping literal
        //    quotes or splitting records.
        for (label, payload) in [
            (
                "single_line_quoted",
                b"1\tplain\n2\t\"He said \"\"hi\"\"\"\n".as_slice(),
            ),
            ("empty_quoted", b"1\tplain\n2\t\"\"\n".as_slice()),
            ("crlf_quoted", b"1\tplain\r\n2\t\"hello\"\r\n".as_slice()),
            ("eof_quoted", b"1\tplain\n2\t\"hello\"".as_slice()),
        ] {
            let mut cur = 0usize;
            let err = bufs
                .parse_batch_with_quote_check(
                    payload,
                    &mut cur,
                    payload.len(),
                    true,
                    b'\t',
                    false,
                    true,
                    2,
                    16,
                    tier,
                )
                .unwrap_err();
            assert!(
                err.message.contains("unexpected quoted field"),
                "{label}: unexpected error {:?}",
                err.message
            );
        }
        // Quoted multiline / embedded-delimiter field in unquoted mode also fails cleanly.
        for (label, payload) in [
            ("multi_line_quoted", b"1\tplain\n2\t\"a\nb\"\n".as_slice()),
            ("embedded_delim", b"1\tplain\n2\t\"a\tb\"\n".as_slice()),
        ] {
            let mut cur = 0usize;
            assert!(
                bufs.parse_batch_with_quote_check(
                    payload,
                    &mut cur,
                    payload.len(),
                    true,
                    b'\t',
                    false,
                    true,
                    2,
                    16,
                    tier,
                )
                .is_err(),
                "{label}: expected clean syntax error"
            );
        }

        // Cross-64-byte-boundary escaped `""` in strict unquoted mode still detects closing `"`.
        let mut cross_boundary = vec![b'1', b'\t', b'"'];
        cross_boundary.resize(63, b'x');
        cross_boundary.extend_from_slice(b"\"\"tail\"\n");
        let mut cur = 0usize;
        let err = bufs
            .parse_batch_with_quote_check(
                &cross_boundary,
                &mut cur,
                cross_boundary.len(),
                true,
                b'\t',
                false,
                true,
                2,
                16,
                tier,
            )
            .unwrap_err();
        assert!(err.message.contains("unexpected quoted field"));

        use crate::csv_read::sniffer::sniff_sample_with_eof;
        let read_varchar_col = |bufs: &CsvBatchBuffers, col: usize, row: usize| -> Option<String> {
            let aux = &bufs.column_aux_slice(col)[row * 16..row * 16 + 16];
            let hdr = u64::from_le_bytes(aux[0..8].try_into().unwrap());
            let ptr = u64::from_le_bytes(aux[8..16].try_into().unwrap());
            if (hdr & 4) != 0 {
                return None;
            }
            let len = (hdr >> 4) as usize;
            let bytes = if len == 0 {
                &[][..]
            } else {
                // SAFETY: slice points into live `bufs` / input buffer for the current batch.
                unsafe { std::slice::from_raw_parts(ptr as *const u8, len) }
            };
            Some(String::from_utf8(bytes.to_vec()).unwrap())
        };

        // 3. TSV with BOTH literal `12" monitor` AND `"The Godfather"` (ClickBench hits.tsv shape):
        //    sniffer deliberately chooses literal-quote unquoted mode (`saw_unquoted_quote = true`,
        //    `detect_unexpected_quotes() == false`), so parsing MUST succeed verbatim.
        let tsv_mixed = b"1\t12\" monitor\n2\t\"The Godfather\"\n3\t\"Title\" at 10\n";
        let sniffed_mixed = sniff_sample(
            tsv_mixed,
            SniffOptions { delimiter: Some(b'\t'), has_header: Some(false) },
        )
        .unwrap();
        assert!(!sniffed_mixed.has_quotes);
        assert!(sniffed_mixed.saw_unquoted_quote);
        assert!(!sniffed_mixed.detect_unexpected_quotes());
        let mut cur = 0usize;
        let rows = bufs
            .parse_batch_with_quote_check(
                tsv_mixed,
                &mut cur,
                tsv_mixed.len(),
                true,
                sniffed_mixed.delimiter,
                sniffed_mixed.has_quotes,
                sniffed_mixed.detect_unexpected_quotes(),
                2,
                16,
                tier,
            )
            .unwrap();
        assert_eq!(rows, 3);
        assert_eq!(
            read_varchar_col(&bufs, 1, 0).as_deref(),
            Some("12\" monitor")
        );
        assert_eq!(
            read_varchar_col(&bufs, 1, 1).as_deref(),
            Some("\"The Godfather\"")
        );
        assert_eq!(
            read_varchar_col(&bufs, 1, 2).as_deref(),
            Some("\"Title\" at 10")
        );

        // 4. Cross-row isolation in strict unquoted mode: an unclosed literal field-start `"`
        //    on row 1 (`1\t"Best Movies\tnote\n`) MUST NOT poison row 500 (`500\t12"\tmonitor\n`).
        let specs3 = [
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
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
            },
        ];
        let mut bufs3 = CsvBatchBuffers::new(tas.allocator(), &specs3).unwrap();
        let mut cross_row = Vec::new();
        cross_row.extend_from_slice(b"1\t\"Best Movies\tnote\n");
        for i in 2..500 {
            cross_row.extend_from_slice(format!("{i}\tplain_{i}\tok\n").as_bytes());
        }
        cross_row.extend_from_slice(b"500\t12\"\tmonitor\n");
        let mut cur = 0usize;
        let rows3 = bufs3
            .parse_batch_with_quote_check(
                &cross_row,
                &mut cur,
                cross_row.len(),
                true,
                b'\t',
                false,
                true,
                3,
                1024,
                tier,
            )
            .unwrap();
        assert_eq!(rows3, 500);
        assert_eq!(
            read_varchar_col(&bufs3, 1, 0).as_deref(),
            Some("\"Best Movies")
        );
        assert_eq!(read_varchar_col(&bufs3, 1, 499).as_deref(), Some("12\""));
        assert_eq!(read_varchar_col(&bufs3, 2, 499).as_deref(), Some("monitor"));

        // 5. Streaming non-EOF window boundary right after closing `"` in `"Title" at 10`:
        //    must NOT falsely trigger unexpected-quote error before the trailing bytes arrive.
        let streaming = b"1\tplain\n2\t\"Title\" at 10\n";
        let split_after_close_quote = b"1\tplain\n2\t\"Title\"".len();
        let mut cur = 0usize;
        let r_win1 = bufs
            .parse_batch_with_quote_check(
                streaming,
                &mut cur,
                split_after_close_quote,
                false,
                b'\t',
                false,
                true,
                2,
                16,
                tier,
            )
            .unwrap();
        assert_eq!(r_win1, 1);
        assert_eq!(cur, b"1\tplain\n".len());
        let r_win2 = bufs
            .parse_batch_with_quote_check(
                streaming,
                &mut cur,
                streaming.len(),
                true,
                b'\t',
                false,
                true,
                2,
                16,
                tier,
            )
            .unwrap();
        assert_eq!(r_win2, 1);
        assert_eq!(
            read_varchar_col(&bufs, 1, 0).as_deref(),
            Some("\"Title\" at 10")
        );

        // 6. Quote-free 256 KiB sniff sample (`detect_unexpected_quotes() == true`) followed by
        //    a genuine quoted field past 256 KiB must fail cleanly.
        let mut big_tsv = Vec::with_capacity(280 * 1024);
        let mut row_id = 0usize;
        while big_tsv.len() < 260 * 1024 {
            big_tsv.extend_from_slice(format!("{row_id}\tplain_value_{row_id:08}\n").as_bytes());
            row_id += 1;
        }
        let sample_end = big_tsv.len().min(256 * 1024);
        big_tsv.extend_from_slice(format!("{row_id}\t\"late_quoted_field\"\n").as_bytes());
        let sniffed_big = sniff_sample_with_eof(
            &big_tsv[..sample_end],
            SniffOptions { delimiter: Some(b'\t'), has_header: Some(false) },
            false,
        )
        .unwrap();
        assert!(!sniffed_big.has_quotes);
        assert!(!sniffed_big.saw_unquoted_quote);
        assert!(sniffed_big.detect_unexpected_quotes());
        let mut cur = 0usize;
        let mut saw_err = None;
        while cur < big_tsv.len() {
            match bufs.parse_batch_with_quote_check(
                &big_tsv,
                &mut cur,
                big_tsv.len(),
                true,
                sniffed_big.delimiter,
                sniffed_big.has_quotes,
                sniffed_big.detect_unexpected_quotes(),
                2,
                4096,
                tier,
            ) {
                Ok(0) => break,
                Ok(_) => continue,
                Err(e) => {
                    saw_err = Some(e);
                    break;
                }
            }
        }
        let err_big = saw_err.expect("expected unexpected-quote error on late quoted field");
        assert!(
            err_big.message.contains("unexpected quoted field"),
            "unexpected error: {:?}",
            err_big.message
        );
    }

    #[test]
    fn fast_swar_f64_parser_parity_and_boundary_safety() {
        use super::parsers::parse_f64_copy;

        // 1. Short/exact heap allocations (1..=32 bytes) to verify zero backward or forward OOB reads.
        let edge_cases: &[&[u8]] = &[
            b"",
            b"0",
            b"-0",
            b"-0.0",
            b"0.0",
            b"5",
            b"-5",
            b"-",
            b".",
            b"-.",
            b"+",
            b"+1.5",
            b".5",
            b"-.5",
            b"123.",
            b"-123.",
            b"71821.81",
            b"178.38314129604004",
            b"-178.38314129604004",
            b"0.12345678",
            b"0.123456789",
            b"0.1234567890123456",
            b"0.12345678901234567",
            b"0.123456789012345678",
            b"12345678.12345678",
            b"123456789.123456789",
            b"9999999999999999999",
            b"12345678901234567890",
            b"00000000000000000001.5",
            b"0.000000000000000000001",
            b"1.7976931348623157e308",
            b"5e-324",
            b"1e400",
            b"1e-400",
            b"NaN",
            b"Infinity",
            b"-Infinity",
            b"123.456abc",
            b"12345678x",
            b"1.12345678e2",
        ];
        for &case in edge_cases {
            // Allocate exact-sized Box<[u8]> with zero slack bytes before or after.
            let exact: Box<[u8]> = case.to_vec().into_boxed_slice();
            let got = parse_f64_copy(&exact);
            let s = std::str::from_utf8(case).unwrap();
            match case {
                b"" | b"NaN" => assert!(got.unwrap().is_nan(), "case={s:?}"),
                b"-" | b"." | b"-." | b"+" | b"1e400" | b"1e-400" | b"123.456abc"
                | b"12345678x" => assert!(got.is_err(), "expected err for {s:?}, got {got:?}"),
                _ => {
                    let expected: f64 = s.parse().unwrap();
                    assert_eq!(
                        got.unwrap().to_bits(),
                        expected.to_bits(),
                        "bit mismatch for {s:?}"
                    );
                }
            }
        }

        // 2. Deterministic pseudo-random sweep across 1..=20 digits, varied dot positions & signs.
        let mut rng = 0xD1B5_4A32_D192_ED03u64;
        let mut next = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let mut buf = String::with_capacity(32);
        for _ in 0..8_000 {
            buf.clear();
            if next() & 1 != 0 {
                buf.push('-');
            }
            let int_len = (next() % 12) as usize + 1;
            for _ in 0..int_len {
                buf.push((b'0' + (next() % 10) as u8) as char);
            }
            if next() % 4 != 0 {
                buf.push('.');
                let frac_len = (next() % 19) as usize;
                for _ in 0..frac_len {
                    buf.push((b'0' + (next() % 10) as u8) as char);
                }
            }
            let exact: Box<[u8]> = buf.as_bytes().to_vec().into_boxed_slice();
            let actual = parse_f64_copy(&exact).unwrap();
            let expected: f64 = buf.parse().unwrap();
            assert_eq!(
                actual.to_bits(),
                expected.to_bits(),
                "bit mismatch for {buf:?}"
            );
        }
    }

    #[test]
    fn copy_wide_delimiter_line_terminates_linearly() {
        let tas = TestAllocatorState::new();
        let tier = Tier::detect();
        let specs = [
            CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
            },
            CsvColumnSpec {
                file_col_idx: 1,
                col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
            },
        ];
        let mut bufs = CsvBatchBuffers::new_for_copy(tas.allocator(), &specs).unwrap();

        // Single row with 200_000 delimiters exceeds MAX_SNIFF_COLUMNS and exits cleanly
        // via fallback without quadratic token re-scanning.
        let mut wide = vec![b','; 200_000];
        wide.push(b'\n');
        let mut cur = 0usize;
        let opts = crate::csv_read::batch::CsvCopyOptions {
            skip_bad_rows: true,
            designated_ts_proj_idx: None,
            designated_ts_is_nano: false,
            col_ts_modes: &[],
            start_line_num: 1,
            has_omitted_cols: false,
        };
        let err = bufs
            .parse_batch_copy(
                &wide,
                &mut cur,
                wide.len(),
                true,
                b',',
                true,
                2,
                16,
                opts,
                tier,
            )
            .unwrap_err();
        assert!(err.is_fallback, "expected fallback error, got {err:?}");

        // Also test a moderately wide irregular row (40_000 delimiters < 65_536) with
        // has_omitted_cols = true: fails immediately on the first refill.
        let mut wide_omitted = vec![b','; 40_000];
        wide_omitted.push(b'\n');
        let mut cur2 = 0usize;
        let opts_omitted =
            crate::csv_read::batch::CsvCopyOptions { has_omitted_cols: true, ..opts };
        let err2 = bufs
            .parse_batch_copy(
                &wide_omitted,
                &mut cur2,
                wide_omitted.len(),
                true,
                b',',
                true,
                2,
                16,
                opts_omitted,
                tier,
            )
            .unwrap_err();
        assert!(err2.is_fallback);
    }

    #[test]
    fn late_quoted_fields_past_sniff_window_and_mixed_tsv_quotes() {
        use crate::csv_read::sniffer::sniff_sample_with_eof;

        let tas = TestAllocatorState::new();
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
        let tier = Tier::detect();

        let assert_late_quote_rejected = |bufs: &mut CsvBatchBuffers, data: &[u8], delim: u8| {
            let sample_end = data.len().min(256 * 1024);
            let sniffed = sniff_sample_with_eof(
                &data[..sample_end],
                SniffOptions { delimiter: Some(delim), has_header: Some(false) },
                false,
            )
            .unwrap();
            assert!(!sniffed.has_quotes);
            assert!(sniffed.detect_unexpected_quotes());

            let mut cur = 0usize;
            let mut saw_err = None;
            while cur < data.len() {
                match bufs.parse_batch_with_quote_check(
                    data,
                    &mut cur,
                    data.len(),
                    true,
                    sniffed.delimiter,
                    sniffed.has_quotes,
                    sniffed.detect_unexpected_quotes(),
                    2,
                    4096,
                    tier,
                ) {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(e) => {
                        saw_err = Some(e);
                        break;
                    }
                }
            }
            let err = saw_err.expect("expected unexpected-quote error");
            assert!(
                err.message.contains("unexpected quoted field"),
                "unexpected error: {:?}",
                err.message
            );
        };

        // 1. Late multiline quoted field past 256 KiB in TSV.
        let mut late_multi = Vec::with_capacity(280 * 1024);
        let mut row_id = 0usize;
        while late_multi.len() < 260 * 1024 {
            late_multi.extend_from_slice(format!("{row_id}\tplain_{row_id:08}\n").as_bytes());
            row_id += 1;
        }
        late_multi.extend_from_slice(format!("{row_id}\t\"a\n{}\tb\"\n", row_id + 1).as_bytes());
        assert_late_quote_rejected(&mut bufs, &late_multi, b'\t');

        // 2. Late embedded-delimiter quoted field past 256 KiB in TSV.
        let mut late_delim = Vec::with_capacity(280 * 1024);
        row_id = 0;
        while late_delim.len() < 260 * 1024 {
            late_delim.extend_from_slice(format!("{row_id}\tplain_{row_id:08}\n").as_bytes());
            row_id += 1;
        }
        late_delim.extend_from_slice(format!("{row_id}\t\"a\tb\"\n").as_bytes());
        assert_late_quote_rejected(&mut bufs, &late_delim, b'\t');

        // 3. Comma-delimited CSV with stray literal quote in sniff window and late quoted field.
        let mut stray_late_csv = Vec::with_capacity(280 * 1024);
        stray_late_csv.extend_from_slice(b"0,12\" monitor\n");
        row_id = 1;
        while stray_late_csv.len() < 260 * 1024 {
            stray_late_csv.extend_from_slice(format!("{row_id},plain_{row_id:08}\n").as_bytes());
            row_id += 1;
        }
        stray_late_csv.extend_from_slice(format!("{row_id},\"a,b\"\n").as_bytes());
        assert_late_quote_rejected(&mut bufs, &stray_late_csv, b',');

        // 4. TSV mixing stray literal quote and structural multiline quoted field in sniff window
        //    must enable quote mode rather than silently splitting the multiline row.
        let tsv_mixed_multi = b"1\t12\" monitor\n2\t\"a\nb\"\n";
        let sniffed_multi = sniff_sample(
            tsv_mixed_multi,
            SniffOptions { delimiter: Some(b'\t'), has_header: Some(false) },
        )
        .unwrap();
        assert!(
            sniffed_multi.has_quotes,
            "TSV with structural multiline quoted field must enable quote mode"
        );
    }

    #[test]
    fn copy_non_eof_window_consumes_multiple_tiles_without_premature_break() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let tier = Tier::detect();
        let specs = [
            CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(ColumnTypeTag::Long, 0),
            },
            CsvColumnSpec {
                file_col_idx: 1,
                col_type: ColumnType::new(ColumnTypeTag::String, 0),
            },
        ];
        let mut bufs = CsvBatchBuffers::new_for_copy(alloc, &specs).unwrap();

        // 700 rows (> 2 tiles of 256 rows) + trailing partial line without `\n`.
        let mut csv = Vec::new();
        for i in 0..700usize {
            csv.extend_from_slice(
                format!("{i},row_value_{i:04}_padded_ascii_payload\n").as_bytes(),
            );
        }
        let complete_end = csv.len();
        csv.extend_from_slice(b"700,partial_without_nl");

        let mut cur = 0usize;
        let opts = super::batch::CsvCopyOptions {
            skip_bad_rows: false,
            designated_ts_proj_idx: None,
            designated_ts_is_nano: false,
            col_ts_modes: &[],
            start_line_num: 0,
            has_omitted_cols: false,
        };
        // With is_eof=false and max_rows=1024, ONE parse_batch_copy call must drain all 700
        // complete rows across all 3 tiles (not stop after tile 1 at 256 rows!).
        let out = bufs
            .parse_batch_copy(
                &csv,
                &mut cur,
                csv.len(),
                false,
                b',',
                false,
                2,
                1024,
                opts,
                tier,
            )
            .unwrap();
        assert_eq!(out.rows_valid, 700);
        assert_eq!(cur, complete_end);
    }

    #[test]
    fn trailing_bare_cr_at_eof_preserved_and_crlf_still_trimmed() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let tier = Tier::detect();
        let specs = [
            CsvColumnSpec {
                file_col_idx: 0,
                col_type: ColumnType::new(ColumnTypeTag::Long, 0),
            },
            CsvColumnSpec {
                file_col_idx: 1,
                col_type: ColumnType::new(ColumnTypeTag::String, 0),
            },
        ];
        let mut bufs = CsvBatchBuffers::new(alloc, &specs).unwrap();

        // Row 0 ends with CRLF (`\r\n` -> `\r` trimmed); Row 1 ends with bare `\r` at EOF (`\r` kept!).
        let csv = b"1,hello_crlf_1234567890\r\n2,hello_bare_cr_1234567890\r";
        let mut cur = 0usize;
        let rows = bufs
            .parse_batch(csv, &mut cur, csv.len(), true, b',', false, 2, 16, tier)
            .unwrap();
        assert_eq!(rows, 2);
        assert_eq!(cur, csv.len());

        let data = bufs.column_data_slice(1);
        let aux = bufs.column_aux_slice(1);
        let read_str = |row: usize| -> String {
            let start = u64::from_ne_bytes(aux[row * 8..row * 8 + 8].try_into().unwrap()) as usize;
            let len = i32::from_ne_bytes(data[start..start + 4].try_into().unwrap()) as usize;
            let u16s: Vec<u16> = data[start + 4..start + 4 + len * 2]
                .as_chunks::<2>()
                .0
                .iter()
                .map(|c| u16::from_ne_bytes(*c))
                .collect();
            String::from_utf16(&u16s).unwrap()
        };
        assert_eq!(read_str(0), "hello_crlf_1234567890");
        assert_eq!(read_str(1), "hello_bare_cr_1234567890\r");
    }

    #[test]
    fn vectorized_string_cell_widening_matches_across_lengths_and_tiers() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let tiers: Vec<Tier> = crate::kernel::simd::Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect();
        let specs = [CsvColumnSpec {
            file_col_idx: 0,
            col_type: ColumnType::new(ColumnTypeTag::String, 0),
        }];

        // Cover ASCII lengths across 0, 15, 16, 17, 31, 32, 33, 63, 64, 65, 129 + non-ASCII UTF-8.
        let mut lines: Vec<String> = [1, 15, 16, 17, 31, 32, 33, 63, 64, 65, 129]
            .into_iter()
            .map(|n| (0..n).map(|i| (b'a' + (i % 26) as u8) as char).collect())
            .collect();
        lines.push(format!("{}\u{00E9}\u{6F22}\u{1F600}tail", "z".repeat(35)));
        let csv: Vec<u8> = lines
            .iter()
            .flat_map(|s| format!("{s}\n").into_bytes())
            .collect();

        for tier in tiers {
            let mut bufs = CsvBatchBuffers::new(alloc.clone(), &specs).unwrap();
            let mut cur = 0usize;
            let rows = bufs
                .parse_batch(&csv, &mut cur, csv.len(), true, b',', false, 1, 64, tier)
                .unwrap();
            assert_eq!(rows, lines.len(), "tier={tier:?}");
            let data = bufs.column_data_slice(0);
            let aux = bufs.column_aux_slice(0);
            for (r, expected) in lines.iter().enumerate() {
                let start = u64::from_ne_bytes(aux[r * 8..r * 8 + 8].try_into().unwrap()) as usize;
                let len = i32::from_ne_bytes(data[start..start + 4].try_into().unwrap()) as usize;
                let u16s: Vec<u16> = data[start + 4..start + 4 + len * 2]
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|c| u16::from_ne_bytes(*c))
                    .collect();
                let got = String::from_utf16(&u16s).unwrap();
                assert_eq!(&got, expected, "row={r} tier={tier:?}");
            }
        }
    }
}
