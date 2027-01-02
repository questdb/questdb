//! Single integration-test crate for `qdbr`.
//!
//! Consolidating all integration suites under one binary links `qdbr` once
//! instead of twenty times in parallel, cutting link time, disk usage, and
//! peak linker memory across local runs and coverage CI while preserving
//! every suite's module namespace and test names.

mod common;

#[path = "suites/adaptive_encoding.rs"]
mod adaptive_encoding;
#[path = "suites/decode_array.rs"]
mod decode_array;
#[path = "suites/decode_binary.rs"]
mod decode_binary;
#[path = "suites/decode_decimal.rs"]
mod decode_decimal;
#[path = "suites/decode_pm_e2e.rs"]
mod decode_pm_e2e;
#[path = "suites/decode_primitives.rs"]
mod decode_primitives;
#[path = "suites/decode_strings.rs"]
mod decode_strings;
#[path = "suites/decode_symbol.rs"]
mod decode_symbol;
#[path = "suites/decode_varchar.rs"]
mod decode_varchar;
#[path = "suites/decode_varchar_slice.rs"]
mod decode_varchar_slice;
#[path = "suites/encode_array.rs"]
mod encode_array;
#[path = "suites/encode_binary.rs"]
mod encode_binary;
#[path = "suites/encode_decimal.rs"]
mod encode_decimal;
#[path = "suites/encode_primitives.rs"]
mod encode_primitives;
#[path = "suites/encode_statistics.rs"]
mod encode_statistics;
#[path = "suites/encode_strings.rs"]
mod encode_strings;
#[path = "suites/encode_symbol.rs"]
mod encode_symbol;
#[path = "suites/encode_varchar.rs"]
mod encode_varchar;
#[path = "suites/pm_inspect_e2e.rs"]
mod pm_inspect_e2e;
#[path = "suites/row_groups.rs"]
mod row_groups;
