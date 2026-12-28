/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! Typed Min/Max bounds, NULL tracking, small exact value sets (`<= 64` distinct values), and
//! canonical UTF-8 text encoding across all QuestDB column types.

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::lists::{Excess, Renew};
use std::cmp::Ordering;

/// Maximum number of distinct non-NULL values captured in [`ExactValues`] for Level 2 Parquet
/// `OP_EQ` (Parquet Bloom) pushdown and fast exact checks.
pub const MAX_EXACT_VALUES: usize = 64;

/// Maximum UTF-8 prefix bytes stored for text Min/Max bounds (`VARCHAR`, `STRING`, `SYMBOL`).
pub const MAX_TEXT_PREFIX: usize = 64;

/// Maximum total UTF-8 byte budget for text [`ExactValues`] so long strings never inflate memory.
pub const MAX_EXACT_TEXT_BYTES: usize = 4_096;

/// `RecordSinkFactory.MAX_MICRO_FOR_NANO` and `MIN_MICRO_FOR_NANO`.
pub const MAX_MICRO_FOR_NANO: i64 = i64::MAX / 1_000;
pub const MIN_MICRO_FOR_NANO: i64 = i64::MIN / 1_000;

/// Fast multiplicative inverse of 125 mod 2^64 (identical to `key_columns::ToMicros`).
pub(crate) const INV_125: i64 = 0x1CAC_0831_26E9_78D5;
const _: () = assert!(INV_125.wrapping_mul(125) == 1);

/// Converts a non-NULL `TIMESTAMP_NANO` to an exact `TIMESTAMP_MICRO`, or `None` if it does not
/// fall on an exact microsecond boundary.
#[inline(always)]
pub fn nano_to_exact_micro(nanos: i64) -> Option<i64> {
    if nanos == nulls::LONG {
        return None;
    }
    let micros = (nanos >> 3).wrapping_mul(INV_125);
    let is_exact = (nanos & 7 == 0) & (-MAX_MICRO_FOR_NANO..=MAX_MICRO_FOR_NANO).contains(&micros);
    is_exact.then_some(micros)
}

/// Converts a non-NULL `TIMESTAMP_MICRO` to `TIMESTAMP_NANO`, or `None` if out of nano range.
#[inline(always)]
pub fn micro_to_exact_nano(micros: i64) -> Option<i64> {
    if micros == nulls::LONG {
        return None;
    }
    (MIN_MICRO_FOR_NANO..=MAX_MICRO_FOR_NANO)
        .contains(&micros)
        .then(|| micros.wrapping_mul(1_000))
}

/// Returns whether `ty` has a NULL value in QuestDB (`BOOLEAN`, `BYTE`, `SHORT` are non-nullable).
#[inline(always)]
pub const fn is_nullable_type(ty: SqlType) -> bool {
    !matches!(ty.tag(), tag::BOOLEAN | tag::BYTE | tag::SHORT)
}

/// Returns the signed `i64` NULL sentinel for single-word signed types, or `None` for
/// non-nullable types (`BOOLEAN`, `BYTE`, `SHORT`).
#[cfg(test)]
#[inline(always)]
pub const fn signed64_null_sentinel(ty: SqlType) -> Option<i64> {
    match ty.tag() {
        tag::BOOLEAN | tag::BYTE | tag::SHORT => None,
        tag::DECIMAL8 => Some(i8::MIN as i64),
        tag::DECIMAL16 => Some(i16::MIN as i64),
        tag::INT | tag::SYMBOL | tag::DECIMAL32 => Some(i32::MIN as i64),
        tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => Some(i64::MIN),
        tag::GEOBYTE | tag::GEOSHORT | tag::GEOINT | tag::GEOLONG => Some(-1),
        _ => None,
    }
}

/// Signed two's-complement comparison of two QuestDB `DECIMAL256` values `[hh, hl, lh, ll]`.
#[inline(always)]
pub fn cmp_decimal256(a: [u64; 4], b: [u64; 4]) -> Ordering {
    (a[0] as i64, a[1], a[2], a[3]).cmp(&(b[0] as i64, b[1], b[2], b[3]))
}

/// Returns whether a QuestDB `DECIMAL256` value `[hh, hl, lh, ll]` is NULL.
#[inline(always)]
pub const fn is_decimal256_null(w: [u64; 4]) -> bool {
    w[0] == i64::MIN as u64 && w[1] == 0 && w[2] == 0 && w[3] == 0
}

/// Decodes a QuestDB `DECIMAL128` `[hi, lo]` word pair into signed `i128`.
#[inline(always)]
pub const fn decimal128_to_i128(w: [u64; 2]) -> i128 {
    (((w[0] as u128) << 64) | w[1] as u128) as i128
}

/// Encodes a signed `i128` into QuestDB `DECIMAL128` `[hi, lo]` word pair.
#[inline(always)]
pub const fn i128_to_decimal128(v: i128) -> [u64; 2] {
    [(v >> 64) as u64, v as u64]
}

/// Returns whether a QuestDB `UUID`/`LONG128` `[lo, hi]` word pair is NULL.
#[inline(always)]
pub const fn is_uuid_null(w: [u64; 2]) -> bool {
    w[0] == i64::MIN as u64 && w[1] == i64::MIN as u64
}

/// Returns whether a QuestDB `LONG256` `[w0, w1, w2, w3]` is NULL.
#[inline(always)]
pub const fn is_long256_null(w: [u64; 4]) -> bool {
    w[0] == i64::MIN as u64
        && w[1] == i64::MIN as u64
        && w[2] == i64::MIN as u64
        && w[3] == i64::MIN as u64
}

/// Converts raw little-endian UTF-16 byte pairs (`STRING` / `SYMBOL`) into canonical UTF-8
/// (WTF-8 for any unpaired UTF-16 surrogates, byte-identical to standard UTF-8 for all valid
/// Unicode scalar values), writing into `QdbAllocator`-tracked `out`.
///
/// Uses an ASCII fast path before falling back to full UTF-16 surrogate decoding. Never panics on
/// arbitrary UTF-16 sequences; propagates allocation failure through [`KernelResult`].
#[inline]
pub fn utf16_bytes_to_canonical_utf8(utf16_le: &[u8], out: &mut AcVec<u8>) -> KernelResult<()> {
    out.clear();
    let unit_count = utf16_le.len() / 2;
    if unit_count == 0 {
        return Ok(());
    }
    // Fast path: check if all units are ASCII (`hi_byte == 0 && lo_byte < 0x80`).
    let mut is_ascii = true;
    for chunk in utf16_le.as_chunks::<2>().0 {
        if chunk[1] != 0 || chunk[0] >= 0x80 {
            is_ascii = false;
            break;
        }
    }
    if is_ascii {
        out.reserve(unit_count)?;
        for chunk in utf16_le.as_chunks::<2>().0 {
            out.push(chunk[0])?;
        }
        return Ok(());
    }
    out.reserve(unit_count.saturating_mul(3))?;
    let mut i = 0;
    while i < unit_count {
        let u = u16::from_le_bytes([utf16_le[i * 2], utf16_le[i * 2 + 1]]);
        i += 1;
        if u < 0x80 {
            out.push(u as u8)?;
        } else if u < 0x800 {
            out.push(0xC0 | (u >> 6) as u8)?;
            out.push(0x80 | (u & 0x3F) as u8)?;
        } else if (0xD800..=0xDBFF).contains(&u) && i < unit_count {
            let low = u16::from_le_bytes([utf16_le[i * 2], utf16_le[i * 2 + 1]]);
            if (0xDC00..=0xDFFF).contains(&low) {
                i += 1;
                let cp = 0x10000 + (((u as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
                out.push(0xF0 | (cp >> 18) as u8)?;
                out.push(0x80 | ((cp >> 12) & 0x3F) as u8)?;
                out.push(0x80 | ((cp >> 6) & 0x3F) as u8)?;
                out.push(0x80 | (cp & 0x3F) as u8)?;
            } else {
                // Unpaired high surrogate: deterministic 3-byte WTF-8 encoding.
                out.push(0xE0 | (u >> 12) as u8)?;
                out.push(0x80 | ((u >> 6) & 0x3F) as u8)?;
                out.push(0x80 | (u & 0x3F) as u8)?;
            }
        } else {
            // BMP or unpaired low surrogate: deterministic 3-byte UTF-8 / WTF-8 encoding.
            out.push(0xE0 | (u >> 12) as u8)?;
            out.push(0x80 | ((u >> 6) & 0x3F) as u8)?;
            out.push(0x80 | (u & 0x3F) as u8)?;
        }
    }
    Ok(())
}

/// Discriminant for [`RfMinMaxDesc::kind`](super::ffi::RfMinMaxDesc) across the C ABI.
#[repr(i32)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum MinMaxKind {
    None = 0,
    Signed64 = 1,
    Unsigned32 = 2,
    Float64 = 3,
    Signed128 = 4,
    Unsigned128 = 5,
    Signed256 = 6,
    TextPrefix = 7,
}

/// Typed exact Min/Max bounds for a single-key runtime filter (excluding NULLs).
#[derive(Clone, Debug, PartialEq)]
pub enum MinMax {
    /// No range bounds (e.g. `LONG256`, `GEOHASH`, `BINARY`, `ARRAY`, composite keys, or no
    /// non-NULL values seen yet).
    None,
    /// Signed 64-bit bounds for `BOOLEAN`, `BYTE`, `SHORT`, `INT`, `LONG`, `DATE`,
    /// `TIMESTAMP_MICRO`, `TIMESTAMP_NANO`, `DECIMAL8/16/32/64`.
    Signed64 { min: i64, max: i64 },
    /// Unsigned 32-bit bounds for `IPV4` and `CHAR` (NULL `0` excluded).
    Unsigned32 { min: u32, max: u32 },
    /// Finite `f64` bounds plus explicit infinity flags for `FLOAT` and `DOUBLE` (`NaN` excluded).
    Float64 {
        min: f64,
        max: f64,
        has_finite: bool,
        has_neg_inf: bool,
        has_pos_inf: bool,
    },
    /// Signed 128-bit bounds for `DECIMAL128`.
    Signed128 { min: i128, max: i128 },
    /// Unsigned 128-bit bounds `(hi, lo)` for `UUID` and `LONG128`.
    Unsigned128 {
        min_hi: u64,
        min_lo: u64,
        max_hi: u64,
        max_lo: u64,
    },
    /// Signed 256-bit bounds `[hh, hl, lh, ll]` for `DECIMAL256`.
    Signed256 { min: [u64; 4], max: [u64; 4] },
    /// Up to 64-byte canonical UTF-8 prefix bounds for `VARCHAR`, `VARCHAR_SLICE`, `STRING`,
    /// `SYMBOL`.
    TextPrefix {
        min: [u8; MAX_TEXT_PREFIX],
        min_len: u8,
        min_truncated: bool,
        max: [u8; MAX_TEXT_PREFIX],
        max_len: u8,
        max_truncated: bool,
    },
}

impl MinMax {
    #[inline(always)]
    pub fn kind(&self) -> MinMaxKind {
        match self {
            Self::None => MinMaxKind::None,
            Self::Signed64 { .. } => MinMaxKind::Signed64,
            Self::Unsigned32 { .. } => MinMaxKind::Unsigned32,
            Self::Float64 { .. } => MinMaxKind::Float64,
            Self::Signed128 { .. } => MinMaxKind::Signed128,
            Self::Unsigned128 { .. } => MinMaxKind::Unsigned128,
            Self::Signed256 { .. } => MinMaxKind::Signed256,
            Self::TextPrefix { .. } => MinMaxKind::TextPrefix,
        }
    }

    /// Returns whether this `MinMax` carries usable filtering bounds.
    #[inline(always)]
    pub fn has_bounds(&self) -> bool {
        !matches!(self, Self::None)
    }

    #[inline(always)]
    pub fn update_signed64(&mut self, value: i64) {
        match self {
            Self::Signed64 { min, max } => {
                if value < *min {
                    *min = value;
                }
                if value > *max {
                    *max = value;
                }
            }
            _ => *self = Self::Signed64 { min: value, max: value },
        }
    }

    #[inline(always)]
    pub fn update_unsigned32(&mut self, value: u32) {
        match self {
            Self::Unsigned32 { min, max } => {
                if value < *min {
                    *min = value;
                }
                if value > *max {
                    *max = value;
                }
            }
            _ => *self = Self::Unsigned32 { min: value, max: value },
        }
    }

    #[inline(always)]
    pub fn update_float64(&mut self, value: f64) {
        debug_assert!(!value.is_nan());
        if !matches!(self, Self::Float64 { .. }) {
            *self = Self::Float64 {
                min: f64::INFINITY,
                max: f64::NEG_INFINITY,
                has_finite: false,
                has_neg_inf: false,
                has_pos_inf: false,
            };
        }
        if let Self::Float64 { min, max, has_finite, has_neg_inf, has_pos_inf } = self {
            if value.is_infinite() {
                if value.is_sign_negative() {
                    *has_neg_inf = true;
                } else {
                    *has_pos_inf = true;
                }
            } else if !*has_finite {
                *min = value;
                *max = value;
                *has_finite = true;
            } else {
                if value < *min {
                    *min = value;
                }
                if value > *max {
                    *max = value;
                }
            }
        }
    }

    #[inline(always)]
    pub fn update_signed128(&mut self, value: i128) {
        match self {
            Self::Signed128 { min, max } => {
                if value < *min {
                    *min = value;
                }
                if value > *max {
                    *max = value;
                }
            }
            _ => *self = Self::Signed128 { min: value, max: value },
        }
    }

    #[inline(always)]
    pub fn update_unsigned128(&mut self, lo: u64, hi: u64) {
        match self {
            Self::Unsigned128 { min_hi, min_lo, max_hi, max_lo } => {
                if (hi, lo) < (*min_hi, *min_lo) {
                    *min_hi = hi;
                    *min_lo = lo;
                }
                if (hi, lo) > (*max_hi, *max_lo) {
                    *max_hi = hi;
                    *max_lo = lo;
                }
            }
            _ => {
                *self = Self::Unsigned128 { min_hi: hi, min_lo: lo, max_hi: hi, max_lo: lo };
            }
        }
    }

    #[inline(always)]
    pub fn update_signed256(&mut self, value: [u64; 4]) {
        match self {
            Self::Signed256 { min, max } => {
                if cmp_decimal256(value, *min) == Ordering::Less {
                    *min = value;
                }
                if cmp_decimal256(value, *max) == Ordering::Greater {
                    *max = value;
                }
            }
            _ => *self = Self::Signed256 { min: value, max: value },
        }
    }

    #[inline]
    pub fn update_utf8(&mut self, bytes: &[u8]) {
        let len = bytes.len().min(MAX_TEXT_PREFIX);
        let truncated = bytes.len() > MAX_TEXT_PREFIX;
        let prefix = &bytes[..len];
        match self {
            Self::TextPrefix {
                min,
                min_len,
                min_truncated,
                max,
                max_len,
                max_truncated,
            } => {
                let cur_min = &min[..*min_len as usize];
                match prefix.cmp(cur_min) {
                    Ordering::Less => {
                        min[..len].copy_from_slice(prefix);
                        *min_len = len as u8;
                        *min_truncated = truncated;
                    }
                    Ordering::Equal if !truncated => {
                        // Exact non-truncated string is <= a truncated string sharing the prefix.
                        *min_truncated = false;
                    }
                    _ => {}
                }
                let cur_max = &max[..*max_len as usize];
                match prefix.cmp(cur_max) {
                    Ordering::Greater => {
                        max[..len].copy_from_slice(prefix);
                        *max_len = len as u8;
                        *max_truncated = truncated;
                    }
                    Ordering::Equal if truncated => {
                        // A longer string sharing the 64-byte prefix is strictly greater than an
                        // exact 64-byte string.
                        *max_truncated = true;
                    }
                    _ => {}
                }
            }
            _ => {
                let mut min_buf = [0u8; MAX_TEXT_PREFIX];
                let mut max_buf = [0u8; MAX_TEXT_PREFIX];
                min_buf[..len].copy_from_slice(prefix);
                max_buf[..len].copy_from_slice(prefix);
                *self = Self::TextPrefix {
                    min: min_buf,
                    min_len: len as u8,
                    min_truncated: truncated,
                    max: max_buf,
                    max_len: len as u8,
                    max_truncated: truncated,
                };
            }
        }
    }

    /// Merges `other` into `self` (used when combining parallel worker partials).
    pub fn merge_from(&mut self, other: &Self) {
        match other {
            Self::None => {}
            Self::Signed64 { min, max } => {
                self.update_signed64(*min);
                self.update_signed64(*max);
            }
            Self::Unsigned32 { min, max } => {
                self.update_unsigned32(*min);
                self.update_unsigned32(*max);
            }
            Self::Float64 { min, max, has_finite, has_neg_inf, has_pos_inf } => {
                if *has_finite {
                    self.update_float64(*min);
                    self.update_float64(*max);
                }
                if *has_neg_inf {
                    self.update_float64(f64::NEG_INFINITY);
                }
                if *has_pos_inf {
                    self.update_float64(f64::INFINITY);
                }
            }
            Self::Signed128 { min, max } => {
                self.update_signed128(*min);
                self.update_signed128(*max);
            }
            Self::Unsigned128 { min_hi, min_lo, max_hi, max_lo } => {
                self.update_unsigned128(*min_lo, *min_hi);
                self.update_unsigned128(*max_lo, *max_hi);
            }
            Self::Signed256 { min, max } => {
                self.update_signed256(*min);
                self.update_signed256(*max);
            }
            Self::TextPrefix {
                min,
                min_len,
                min_truncated,
                max,
                max_len,
                max_truncated,
            } => {
                let o_min = &min[..*min_len as usize];
                let o_max = &max[..*max_len as usize];
                match self {
                    Self::TextPrefix {
                        min: s_min,
                        min_len: s_min_len,
                        min_truncated: s_min_trunc,
                        max: s_max,
                        max_len: s_max_len,
                        max_truncated: s_max_trunc,
                    } => {
                        match o_min.cmp(&s_min[..*s_min_len as usize]) {
                            Ordering::Less => {
                                s_min[..*min_len as usize].copy_from_slice(o_min);
                                *s_min_len = *min_len;
                                *s_min_trunc = *min_truncated;
                            }
                            Ordering::Equal => {
                                *s_min_trunc &= *min_truncated;
                            }
                            Ordering::Greater => {}
                        }
                        match o_max.cmp(&s_max[..*s_max_len as usize]) {
                            Ordering::Greater => {
                                s_max[..*max_len as usize].copy_from_slice(o_max);
                                *s_max_len = *max_len;
                                *s_max_trunc = *max_truncated;
                            }
                            Ordering::Equal => {
                                *s_max_trunc |= *max_truncated;
                            }
                            Ordering::Less => {}
                        }
                    }
                    _ => *self = other.clone(),
                }
            }
        }
    }

    /// Sound containment check for non-NULL `f64` values (zero false negatives).
    #[inline(always)]
    pub fn contains_float64(&self, value: f64) -> bool {
        debug_assert!(!value.is_nan());
        match *self {
            Self::Float64 { min, max, has_finite, has_neg_inf, has_pos_inf } => {
                if value.is_infinite() {
                    if value.is_sign_negative() {
                        has_neg_inf
                    } else {
                        has_pos_inf
                    }
                } else {
                    has_finite && value >= min && value <= max
                }
            }
            Self::None => true,
            _ => true,
        }
    }

    /// Sound containment check for non-NULL canonical UTF-8 bytes (zero false negatives, even
    /// when `max` was truncated at 64 bytes).
    #[inline(always)]
    pub fn contains_utf8(&self, bytes: &[u8]) -> bool {
        match self {
            Self::TextPrefix { min, min_len, max, max_len, max_truncated, .. } => {
                let min_slice = &min[..*min_len as usize];
                if bytes < min_slice {
                    return false;
                }
                let max_slice = &max[..*max_len as usize];
                if *max_truncated {
                    let cmp_len = bytes.len().min(MAX_TEXT_PREFIX);
                    &bytes[..cmp_len] <= max_slice
                } else {
                    bytes <= max_slice
                }
            }
            Self::None => true,
            _ => true,
        }
    }

    /// Returns `[min, max]` widened from `TIMESTAMP_MICRO` to `TIMESTAMP_NANO`, clamped cleanly
    /// without overflowing or colliding with `LONG_NULL`. Returns `None` if no finite nanosecond
    /// value can equal any microsecond in `[min, max]`.
    pub fn widened_micro_to_nano(&self) -> Option<(i64, i64)> {
        let Self::Signed64 { min, max } = *self else {
            return None;
        };
        if max < MIN_MICRO_FOR_NANO || min > MAX_MICRO_FOR_NANO {
            return None;
        }
        let lo = min.max(MIN_MICRO_FOR_NANO).wrapping_mul(1_000);
        let hi = max.min(MAX_MICRO_FOR_NANO).wrapping_mul(1_000);
        Some((lo, hi))
    }

    /// Intersects signed 64-bit bounds with the representable non-NULL range of a narrower signed
    /// integer probe column (`BYTE`, `SHORT`, `INT`, `LONG`), supporting lossless widened-cast
    /// pushdown (`CAST(probe_int AS LONG)`). Returns `None` if the intersection is empty.
    pub fn narrowed_signed_bounds(&self, probe_ty: SqlType) -> Option<(i64, i64)> {
        let Self::Signed64 { min, max } = *self else {
            return None;
        };
        let (type_min, type_max) = match probe_ty.tag() {
            tag::BYTE => (i8::MIN as i64, i8::MAX as i64),
            tag::SHORT => (i16::MIN as i64, i16::MAX as i64),
            tag::INT => (i32::MIN as i64 + 1, i32::MAX as i64),
            tag::LONG | tag::DATE | tag::TIMESTAMP => (i64::MIN + 1, i64::MAX),
            tag::DECIMAL8 => (i8::MIN as i64 + 1, i8::MAX as i64),
            tag::DECIMAL16 => (i16::MIN as i64 + 1, i16::MAX as i64),
            tag::DECIMAL32 => (i32::MIN as i64 + 1, i32::MAX as i64),
            tag::DECIMAL64 => (i64::MIN + 1, i64::MAX),
            _ => return Some((min, max)),
        };
        let lo = min.max(type_min);
        let hi = max.min(type_max);
        (lo <= hi).then_some((lo, hi))
    }
}

/// Captures up to [`MAX_EXACT_VALUES`] (`64`) distinct non-NULL values of a single-key filter.
///
/// Used by Level 2 Parquet row-group pushdown to emit `OP_EQ` (activating Parquet `_pm` inline
/// and footer Bloom filters even on unsorted columns!) and for exact `SYMBOL` / text lookups.
///
/// Strictly OOM-safe: on overflow (`> 64` distinct values or `> MAX_EXACT_TEXT_BYTES` bytes) or
/// allocation failure, marks `overflowed = true` and frees internal buffers cleanly.
pub struct ExactValues {
    /// Width in bytes for fixed-width values (`1, 2, 4, 8, 16, 32`), or `0` for variable-width
    /// canonical UTF-8 text values.
    value_width: usize,
    count: usize,
    overflowed: bool,
    /// Raw value bytes (`count * value_width` for fixed-width, concatenated UTF-8 for text).
    data: AcVec<u8>,
    /// For text (`value_width == 0`): `count + 1` byte offsets into `data`.
    offsets: AcVec<u32>,
}

impl Renew for ExactValues {
    fn renew(&mut self, excess: &mut Excess) {
        self.count = 0;
        self.overflowed = false;
        self.data.renew(excess);
        self.offsets.renew(excess);
    }
}

impl ExactValues {
    pub fn new(value_width: usize, allocator: &QdbAllocator) -> Self {
        Self {
            value_width,
            count: 0,
            overflowed: false,
            data: AcVec::new_in(allocator.clone()),
            offsets: AcVec::new_in(allocator.clone()),
        }
    }

    pub fn reset(&mut self, value_width: usize) {
        self.value_width = value_width;
        self.count = 0;
        self.overflowed = false;
        self.data.clear();
        self.offsets.clear();
    }

    pub fn mark_overflowed(&mut self) {
        self.overflowed = true;
        self.count = 0;
        let alloc = self.data.allocator().clone();
        self.data = AcVec::new_in(alloc.clone());
        self.offsets = AcVec::new_in(alloc);
    }

    #[inline(always)]
    pub fn is_valid(&self) -> bool {
        !self.overflowed
    }

    #[inline(always)]
    pub fn count(&self) -> usize {
        if self.overflowed {
            0
        } else {
            self.count
        }
    }

    #[inline(always)]
    pub fn value_width(&self) -> usize {
        self.value_width
    }

    #[inline(always)]
    pub fn data(&self) -> &[u8] {
        &self.data
    }

    #[inline(always)]
    pub fn offsets(&self) -> &[u32] {
        &self.offsets
    }

    /// Inserts a fixed-width value (`bytes.len() == self.value_width`). Deduplicates linearly
    /// (`<= 64` entries, ~L1-cache scan). OOM-safe.
    #[inline]
    pub fn insert_fixed(&mut self, bytes: &[u8]) {
        if self.overflowed || self.value_width == 0 || bytes.len() != self.value_width {
            return;
        }
        let w = self.value_width;
        for chunk in self.data.chunks_exact(w) {
            if chunk == bytes {
                return;
            }
        }
        if self.count >= MAX_EXACT_VALUES {
            self.mark_overflowed();
            return;
        }
        if self.data.extend_from_slice(bytes).is_err() {
            let _ = take_last_alloc_error();
            self.mark_overflowed();
            return;
        }
        self.count += 1;
    }

    /// Inserts a canonical UTF-8 text value (`self.value_width == 0`). Deduplicates and caps at
    /// `MAX_EXACT_VALUES` entries and `MAX_EXACT_TEXT_BYTES` bytes. OOM-safe.
    #[inline]
    pub fn insert_utf8(&mut self, bytes: &[u8]) {
        if self.overflowed || self.value_width != 0 {
            return;
        }
        if self.contains_utf8(bytes) {
            return;
        }
        if self.count >= MAX_EXACT_VALUES
            || self.data.len().saturating_add(bytes.len()) > MAX_EXACT_TEXT_BYTES
        {
            self.mark_overflowed();
            return;
        }
        if self.offsets.is_empty() && self.offsets.push(0).is_err() {
            let _ = take_last_alloc_error();
            self.mark_overflowed();
            return;
        }
        if self.data.extend_from_slice(bytes).is_err()
            || self.offsets.push(self.data.len() as u32).is_err()
        {
            let _ = take_last_alloc_error();
            self.mark_overflowed();
            return;
        }
        self.count += 1;
    }

    /// Exact membership check for a canonical UTF-8 slice when `!self.overflowed`.
    #[inline]
    pub fn contains_utf8(&self, bytes: &[u8]) -> bool {
        if self.overflowed || self.value_width != 0 || self.count == 0 {
            return false;
        }
        for i in 0..self.count {
            let start = self.offsets[i] as usize;
            let end = self.offsets[i + 1] as usize;
            if &self.data[start..end] == bytes {
                return true;
            }
        }
        false
    }

    /// Merges `other` into `self` (for parallel merge reduction).
    pub fn merge_from(&mut self, other: &Self) {
        if self.overflowed {
            return;
        }
        if other.overflowed {
            self.mark_overflowed();
            return;
        }
        if self.value_width == 0 {
            for i in 0..other.count {
                let start = other.offsets[i] as usize;
                let end = other.offsets[i + 1] as usize;
                self.insert_utf8(&other.data[start..end]);
                if self.overflowed {
                    return;
                }
            }
        } else {
            for chunk in other.data.chunks_exact(self.value_width) {
                self.insert_fixed(chunk);
                if self.overflowed {
                    return;
                }
            }
        }
    }
}
