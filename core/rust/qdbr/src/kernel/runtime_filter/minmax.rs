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

//! Typed Min/Max bounds, NULL tracking, small exact value sets (`<= 64` distinct values), and
//! canonical UTF-8 text encoding across all QuestDB column types.

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::lists::{Excess, Renew};
use std::cmp::Ordering;

pub const MAX_EXACT_VALUES: usize = 64;
pub const MAX_TEXT_PREFIX: usize = 64;
pub const MAX_EXACT_TEXT_BYTES: usize = 4_096;
pub const MAX_MICRO_FOR_NANO: i64 = i64::MAX / 1_000;
pub const MIN_MICRO_FOR_NANO: i64 = i64::MIN / 1_000;
pub(crate) const INV_125: i64 = 0x1CAC_0831_26E9_78D5;
const _: () = assert!(INV_125.wrapping_mul(125) == 1);

#[inline(always)]
pub fn nano_to_exact_micro(nanos: i64) -> Option<i64> {
    if nanos == nulls::LONG {
        return None;
    }
    let micros = (nanos >> 3).wrapping_mul(INV_125);
    ((nanos & 7 == 0) & (-MAX_MICRO_FOR_NANO..=MAX_MICRO_FOR_NANO).contains(&micros))
        .then_some(micros)
}

#[inline(always)]
pub fn micro_to_exact_nano(micros: i64) -> Option<i64> {
    (micros != nulls::LONG && (MIN_MICRO_FOR_NANO..=MAX_MICRO_FOR_NANO).contains(&micros))
        .then(|| micros.wrapping_mul(1_000))
}

#[inline(always)]
pub const fn is_nullable_type(ty: SqlType) -> bool {
    !matches!(ty.tag(), tag::BOOLEAN | tag::BYTE | tag::SHORT)
}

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

#[inline(always)]
pub fn cmp_decimal256(a: [u64; 4], b: [u64; 4]) -> Ordering {
    (a[0] as i64, a[1], a[2], a[3]).cmp(&(b[0] as i64, b[1], b[2], b[3]))
}

#[inline(always)]
pub const fn is_decimal256_null(w: [u64; 4]) -> bool {
    w[0] == i64::MIN as u64 && w[1] == 0 && w[2] == 0 && w[3] == 0
}

#[inline(always)]
pub const fn decimal128_to_i128(w: [u64; 2]) -> i128 {
    (((w[0] as u128) << 64) | w[1] as u128) as i128
}

#[inline(always)]
pub const fn i128_to_decimal128(v: i128) -> [u64; 2] {
    [(v >> 64) as u64, v as u64]
}

#[inline(always)]
pub const fn is_uuid_null(w: [u64; 2]) -> bool {
    w[0] == i64::MIN as u64 && w[1] == i64::MIN as u64
}

#[inline(always)]
pub const fn is_long256_null(w: [u64; 4]) -> bool {
    let n = i64::MIN as u64;
    w[0] == n && w[1] == n && w[2] == n && w[3] == n
}

/// Converts raw little-endian UTF-16 byte pairs into canonical UTF-8 (WTF-8 for unpaired surrogates).
#[inline]
pub fn utf16_bytes_to_canonical_utf8(utf16_le: &[u8], out: &mut AcVec<u8>) -> KernelResult<()> {
    out.clear();
    let pairs = utf16_le.as_chunks::<2>().0;
    if pairs.is_empty() {
        return Ok(());
    }
    if pairs.iter().all(|c| c[1] == 0 && c[0] < 0x80) {
        out.reserve(pairs.len())?;
        for c in pairs {
            out.push(c[0])?;
        }
        return Ok(());
    }
    out.reserve(pairs.len().saturating_mul(3))?;
    let mut i = 0;
    while i < pairs.len() {
        let u = u16::from_le_bytes(pairs[i]);
        i += 1;
        if u < 0x80 {
            out.push(u as u8)?;
        } else if u < 0x800 {
            out.extend_from_slice(&[0xC0 | (u >> 6) as u8, 0x80 | (u & 0x3F) as u8])?;
        } else if (0xD800..=0xDBFF).contains(&u)
            && i < pairs.len()
            && (0xDC00..=0xDFFF).contains(&u16::from_le_bytes(pairs[i]))
        {
            let low = u16::from_le_bytes(pairs[i]);
            i += 1;
            let cp = 0x10000 + (((u as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
            let b = [
                0xF0 | (cp >> 18) as u8,
                0x80 | ((cp >> 12) & 0x3F) as u8,
                0x80 | ((cp >> 6) & 0x3F) as u8,
                0x80 | (cp & 0x3F) as u8,
            ];
            out.extend_from_slice(&b)?;
        } else {
            let b = [
                0xE0 | (u >> 12) as u8,
                0x80 | ((u >> 6) & 0x3F) as u8,
                0x80 | (u & 0x3F) as u8,
            ];
            out.extend_from_slice(&b)?;
        }
    }
    Ok(())
}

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

#[derive(Clone, Debug, PartialEq)]
pub enum MinMax {
    None,
    Signed64 {
        min: i64,
        max: i64,
    },
    Unsigned32 {
        min: u32,
        max: u32,
    },
    Float64 {
        min: f64,
        max: f64,
        has_finite: bool,
        has_neg_inf: bool,
        has_pos_inf: bool,
    },
    Signed128 {
        min: i128,
        max: i128,
    },
    Unsigned128 {
        min_hi: u64,
        min_lo: u64,
        max_hi: u64,
        max_lo: u64,
    },
    Signed256 {
        min: [u64; 4],
        max: [u64; 4],
    },
    TextPrefix {
        min: [u8; MAX_TEXT_PREFIX],
        min_len: u8,
        min_truncated: bool,
        max: [u8; MAX_TEXT_PREFIX],
        max_len: u8,
        max_truncated: bool,
    },
}

#[inline(always)]
fn merge_prefix_bound(
    dst: &mut [u8; MAX_TEXT_PREFIX],
    dst_len: &mut u8,
    dst_trunc: &mut bool,
    src: &[u8],
    src_trunc: bool,
    is_max: bool,
) {
    match src.cmp(&dst[..*dst_len as usize]) {
        Ordering::Greater if is_max => {
            dst[..src.len()].copy_from_slice(src);
            (*dst_len, *dst_trunc) = (src.len() as u8, src_trunc);
        }
        Ordering::Less if !is_max => {
            dst[..src.len()].copy_from_slice(src);
            (*dst_len, *dst_trunc) = (src.len() as u8, src_trunc);
        }
        Ordering::Equal if is_max => *dst_trunc |= src_trunc,
        Ordering::Equal => *dst_trunc &= src_trunc,
        _ => {}
    }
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

    #[inline(always)]
    pub fn has_bounds(&self) -> bool {
        !matches!(self, Self::None)
    }

    #[inline(always)]
    pub fn update_signed64(&mut self, v: i64) {
        match self {
            Self::Signed64 { min, max } => (*min, *max) = ((*min).min(v), (*max).max(v)),
            _ => *self = Self::Signed64 { min: v, max: v },
        }
    }

    #[inline(always)]
    pub fn update_unsigned32(&mut self, v: u32) {
        match self {
            Self::Unsigned32 { min, max } => (*min, *max) = ((*min).min(v), (*max).max(v)),
            _ => *self = Self::Unsigned32 { min: v, max: v },
        }
    }

    #[inline(always)]
    pub fn update_float64(&mut self, v: f64) {
        debug_assert!(!v.is_nan());
        let Self::Float64 { min, max, has_finite, has_neg_inf, has_pos_inf } = self else {
            *self = if v.is_infinite() {
                Self::Float64 {
                    min: f64::INFINITY,
                    max: f64::NEG_INFINITY,
                    has_finite: false,
                    has_neg_inf: v.is_sign_negative(),
                    has_pos_inf: v.is_sign_positive(),
                }
            } else {
                Self::Float64 {
                    min: v,
                    max: v,
                    has_finite: true,
                    has_neg_inf: false,
                    has_pos_inf: false,
                }
            };
            return;
        };
        if v.is_infinite() {
            if v.is_sign_negative() {
                *has_neg_inf = true;
            } else {
                *has_pos_inf = true;
            }
        } else if !*has_finite {
            (*min, *max, *has_finite) = (v, v, true);
        } else {
            if v < *min {
                *min = v;
            }
            if v > *max {
                *max = v;
            }
        }
    }

    #[inline(always)]
    pub fn update_signed128(&mut self, v: i128) {
        match self {
            Self::Signed128 { min, max } => (*min, *max) = ((*min).min(v), (*max).max(v)),
            _ => *self = Self::Signed128 { min: v, max: v },
        }
    }

    #[inline(always)]
    pub fn update_unsigned128(&mut self, lo: u64, hi: u64) {
        match self {
            Self::Unsigned128 { min_hi, min_lo, max_hi, max_lo } => {
                if (hi, lo) < (*min_hi, *min_lo) {
                    (*min_hi, *min_lo) = (hi, lo);
                }
                if (hi, lo) > (*max_hi, *max_lo) {
                    (*max_hi, *max_lo) = (hi, lo);
                }
            }
            _ => *self = Self::Unsigned128 { min_hi: hi, min_lo: lo, max_hi: hi, max_lo: lo },
        }
    }

    #[inline(always)]
    pub fn update_signed256(&mut self, v: [u64; 4]) {
        match self {
            Self::Signed256 { min, max } => {
                if cmp_decimal256(v, *min) == Ordering::Less {
                    *min = v;
                }
                if cmp_decimal256(v, *max) == Ordering::Greater {
                    *max = v;
                }
            }
            _ => *self = Self::Signed256 { min: v, max: v },
        }
    }

    #[inline]
    pub fn update_utf8(&mut self, bytes: &[u8]) {
        let len = bytes.len().min(MAX_TEXT_PREFIX);
        let (prefix, trunc) = (&bytes[..len], bytes.len() > MAX_TEXT_PREFIX);
        match self {
            Self::TextPrefix {
                min,
                min_len,
                min_truncated,
                max,
                max_len,
                max_truncated,
            } => {
                merge_prefix_bound(min, min_len, min_truncated, prefix, trunc, false);
                merge_prefix_bound(max, max_len, max_truncated, prefix, trunc, true);
            }
            _ => {
                let mut buf = [0u8; MAX_TEXT_PREFIX];
                buf[..len].copy_from_slice(prefix);
                *self = Self::TextPrefix {
                    min: buf,
                    min_len: len as u8,
                    min_truncated: trunc,
                    max: buf,
                    max_len: len as u8,
                    max_truncated: trunc,
                };
            }
        }
    }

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
                if let Self::TextPrefix {
                    min: sm,
                    min_len: sml,
                    min_truncated: smt,
                    max: sx,
                    max_len: sxl,
                    max_truncated: sxt,
                } = self
                {
                    merge_prefix_bound(
                        sm,
                        sml,
                        smt,
                        &min[..*min_len as usize],
                        *min_truncated,
                        false,
                    );
                    merge_prefix_bound(
                        sx,
                        sxl,
                        sxt,
                        &max[..*max_len as usize],
                        *max_truncated,
                        true,
                    );
                } else {
                    *self = other.clone();
                }
            }
        }
    }

    #[inline(always)]
    pub fn contains_float64(&self, v: f64) -> bool {
        debug_assert!(!v.is_nan());
        match *self {
            Self::Float64 { min, max, has_finite, has_neg_inf, has_pos_inf } => {
                if v.is_infinite() {
                    if v.is_sign_negative() {
                        has_neg_inf
                    } else {
                        has_pos_inf
                    }
                } else {
                    has_finite && v >= min && v <= max
                }
            }
            _ => true,
        }
    }

    #[inline(always)]
    pub fn contains_utf8(&self, bytes: &[u8]) -> bool {
        match self {
            Self::TextPrefix { min, min_len, max, max_len, max_truncated, .. } => {
                bytes >= &min[..*min_len as usize]
                    && if *max_truncated {
                        bytes[..bytes.len().min(MAX_TEXT_PREFIX)] <= max[..*max_len as usize]
                    } else {
                        bytes <= &max[..*max_len as usize]
                    }
            }
            _ => true,
        }
    }

    pub fn widened_micro_to_nano(&self) -> Option<(i64, i64)> {
        let Self::Signed64 { min, max } = *self else {
            return None;
        };
        (max >= MIN_MICRO_FOR_NANO && min <= MAX_MICRO_FOR_NANO).then(|| {
            (
                min.max(MIN_MICRO_FOR_NANO).wrapping_mul(1_000),
                max.min(MAX_MICRO_FOR_NANO).wrapping_mul(1_000),
            )
        })
    }

    pub fn narrowed_signed_bounds(&self, probe_ty: SqlType) -> Option<(i64, i64)> {
        let Self::Signed64 { min, max } = *self else {
            return None;
        };
        let (t_min, t_max) = match probe_ty.tag() {
            tag::BYTE => (i8::MIN as i64, i8::MAX as i64),
            tag::SHORT => (i16::MIN as i64, i16::MAX as i64),
            tag::INT | tag::DECIMAL32 => (i32::MIN as i64 + 1, i32::MAX as i64),
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => (i64::MIN + 1, i64::MAX),
            tag::DECIMAL8 => (i8::MIN as i64 + 1, i8::MAX as i64),
            tag::DECIMAL16 => (i16::MIN as i64 + 1, i16::MAX as i64),
            _ => return Some((min, max)),
        };
        let (lo, hi) = (min.max(t_min), max.min(t_max));
        (lo <= hi).then_some((lo, hi))
    }
}

/// Captures up to [`MAX_EXACT_VALUES`] (`64`) distinct non-NULL values (OOM-safe).
pub struct ExactValues {
    value_width: usize,
    count: usize,
    overflowed: bool,
    data: AcVec<u8>,
    offsets: AcVec<u32>,
}

impl Renew for ExactValues {
    fn renew(&mut self, excess: &mut Excess) {
        (self.count, self.overflowed) = (0, false);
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
        (self.value_width, self.count, self.overflowed) = (value_width, 0, false);
        self.data.clear();
        self.offsets.clear();
    }

    pub fn mark_overflowed(&mut self) {
        (self.overflowed, self.count) = (true, 0);
        let alloc = self.data.allocator().clone();
        (self.data, self.offsets) = (AcVec::new_in(alloc.clone()), AcVec::new_in(alloc));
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

    #[inline]
    pub fn insert_fixed(&mut self, bytes: &[u8]) {
        if self.overflowed
            || self.value_width == 0
            || bytes.len() != self.value_width
            || self.data.chunks_exact(self.value_width).any(|c| c == bytes)
        {
            return;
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

    #[inline]
    pub fn insert_utf8(&mut self, bytes: &[u8]) {
        if self.overflowed || self.value_width != 0 || self.contains_utf8(bytes) {
            return;
        }
        if self.count >= MAX_EXACT_VALUES
            || self.data.len().saturating_add(bytes.len()) > MAX_EXACT_TEXT_BYTES
        {
            self.mark_overflowed();
            return;
        }
        if (self.offsets.is_empty() && self.offsets.push(0).is_err())
            || self.data.extend_from_slice(bytes).is_err()
            || self.offsets.push(self.data.len() as u32).is_err()
        {
            let _ = take_last_alloc_error();
            self.mark_overflowed();
            return;
        }
        self.count += 1;
    }

    #[inline]
    pub fn contains_utf8(&self, bytes: &[u8]) -> bool {
        !self.overflowed
            && self.value_width == 0
            && (0..self.count).any(|i| {
                &self.data[self.offsets[i] as usize..self.offsets[i + 1] as usize] == bytes
            })
    }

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
                self.insert_utf8(
                    &other.data[other.offsets[i] as usize..other.offsets[i + 1] as usize],
                );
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
