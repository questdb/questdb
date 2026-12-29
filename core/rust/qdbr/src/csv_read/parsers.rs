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

//! Fast SWAR and branchless type parsers for QuestDB native column layouts.

use super::{CsvError, CsvResult};

/// Returns `true` if `s` is ASCII case-insensitive `"null"`.
#[inline(always)]
pub fn is_null_keyword(s: &[u8]) -> bool {
    if s.len() != 4 {
        return false;
    }
    // SAFETY: `s.len() == 4`.
    let w = unsafe { s.as_ptr().cast::<u32>().read_unaligned() };
    (w | 0x2020_2020) == u32::from_le_bytes(*b"null")
}

/// Parses 8 ASCII digits from `ptr` using SWAR arithmetic. Returns `None` if
/// any byte is not in `b'0'..=b'9'`.
///
/// # Safety
/// `ptr` must be valid to read 8 bytes.
#[inline(always)]
unsafe fn parse_8_digits_swar(ptr: *const u8) -> Option<u64> {
    // SAFETY: forwarded to caller.
    let val = u64::from_le(unsafe { ptr.cast::<u64>().read_unaligned() });
    // Validate all 8 bytes are in '0'..='9' simultaneously (rejecting >= 0x80 before carry).
    let sub = val.wrapping_sub(0x3030_3030_3030_3030);
    let high = val.wrapping_add(0x4646_4646_4646_4646);
    if ((val | sub | high) & 0x8080_8080_8080_8080) != 0 {
        return None;
    }
    // Little-endian bytes [d0, d1, d2, d3, d4, d5, d6, d7] (d0 at lowest byte).
    let v = (sub.wrapping_mul(0x0A01) >> 8) & 0x00FF_00FF_00FF_00FF;
    let v = (v.wrapping_mul(0x0064_0001) >> 16) & 0x0000_FFFF_0000_FFFF;
    let v = v.wrapping_mul(0x0000_2710_0000_0001) >> 32;
    Some(v)
}

/// Parses 4 ASCII digits from `ptr` using SWAR arithmetic.
///
/// # Safety
/// `ptr` must be valid to read 4 bytes.
#[inline(always)]
unsafe fn parse_4_digits_swar(ptr: *const u8) -> Option<u32> {
    // SAFETY: forwarded to caller.
    let val = u32::from_le(unsafe { ptr.cast::<u32>().read_unaligned() });
    let sub = val.wrapping_sub(0x3030_3030);
    let high = val.wrapping_add(0x4646_4646);
    if ((val | sub | high) & 0x8080_8080) != 0 {
        return None;
    }
    let v = (sub.wrapping_mul(0x0A01) >> 8) & 0x00FF_00FF;
    let v = v.wrapping_mul(0x0064_0001) >> 16;
    Some(v)
}

/// Parses 2 ASCII digits at `ptr`.
///
/// # Safety
/// `ptr` must be valid to read 2 bytes.
#[inline(always)]
unsafe fn parse_2_digits(ptr: *const u8) -> Option<u32> {
    // SAFETY: forwarded to caller.
    let d0 = unsafe { *ptr }.wrapping_sub(b'0');
    let d1 = unsafe { *ptr.add(1) }.wrapping_sub(b'0');
    if d0 > 9 || d1 > 9 {
        return None;
    }
    Some(d0 as u32 * 10 + d1 as u32)
}

/// Parses an unsigned decimal integer from non-empty `digits` into `u64`,
/// returning `None` on invalid characters or `u64` overflow.
#[inline(always)]
fn parse_u64_digits(digits: &[u8]) -> Option<u64> {
    let len = digits.len();
    if len == 0 {
        return None;
    }
    let ptr = digits.as_ptr();
    let mut acc: u64 = 0;
    let mut i = 0usize;

    // Fast 8-digit SWAR chunks for up to 16 digits (cannot overflow u64).
    if len >= 8 {
        // SAFETY: `i + 8 <= len`.
        acc = unsafe { parse_8_digits_swar(ptr)? };
        i = 8;
        if len >= 16 {
            // SAFETY: `i + 8 <= len`.
            let chunk = unsafe { parse_8_digits_swar(ptr.add(8))? };
            acc = acc * 100_000_000 + chunk;
            i = 16;
        }
    }

    // Remaining digits (or short integers 1..7 digits).
    if len <= 19 {
        while i < len {
            // SAFETY: `i < len`.
            let d = unsafe { *ptr.add(i) }.wrapping_sub(b'0');
            if d > 9 {
                return None;
            }
            acc = acc * 10 + d as u64;
            i += 1;
        }
        return Some(acc);
    }

    // Slow checked path for 20+ digits (e.g., leading zeros or near u64::MAX).
    while i < len {
        // SAFETY: `i < len`.
        let d = unsafe { *ptr.add(i) }.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add(d as u64)?;
        i += 1;
    }
    Some(acc)
}

/// Parses a signed `i64`, rejecting QuestDB's `LONG_NULL` sentinel (`i64::MIN`).
/// Empty or `"null"` returns `i64::MIN`.
#[inline(always)]
pub fn parse_i64(s: &[u8]) -> CsvResult<i64> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(i64::MIN);
    }
    let (neg, digits) = match s[0] {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    let Some(mag) = parse_u64_digits(digits) else {
        return Err(bad_value("LONG", s));
    };
    if mag > i64::MAX as u64 {
        // Rejects both > i64::MAX and -9223372036854775808 (QuestDB LONG_NULL sentinel).
        return Err(bad_value("LONG", s));
    }
    let val = mag as i64;
    Ok(if neg { -val } else { val })
}

/// Parses a signed `i32`, rejecting QuestDB's `INT_NULL` sentinel (`i32::MIN`).
/// Empty or `"null"` returns `i32::MIN`.
#[inline(always)]
pub fn parse_i32(s: &[u8]) -> CsvResult<i32> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(i32::MIN);
    }
    let (neg, digits) = match s[0] {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    let Some(mag) = parse_u64_digits(digits) else {
        return Err(bad_value("INT", s));
    };
    if mag > i32::MAX as u64 {
        // Rejects both > i32::MAX and -2147483648 (QuestDB INT_NULL sentinel).
        return Err(bad_value("INT", s));
    }
    let val = mag as i32;
    Ok(if neg { -val } else { val })
}

/// Parses a signed `i16`. QuestDB `SHORT` has no NULL sentinel; empty or `"null"` returns `0`.
#[inline(always)]
pub fn parse_i16(s: &[u8]) -> CsvResult<i16> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(0);
    }
    let (neg, digits) = match s[0] {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    let Some(mag) = parse_u64_digits(digits) else {
        return Err(bad_value("SHORT", s));
    };
    if neg {
        if mag > 32_768 {
            return Err(bad_value("SHORT", s));
        }
        Ok(0i16.wrapping_sub(mag as i16))
    } else {
        if mag > i16::MAX as u64 {
            return Err(bad_value("SHORT", s));
        }
        Ok(mag as i16)
    }
}

/// Parses a signed `i8`. QuestDB `BYTE` has no NULL sentinel; empty or `"null"` returns `0`.
#[inline(always)]
pub fn parse_i8(s: &[u8]) -> CsvResult<i8> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(0);
    }
    let (neg, digits) = match s[0] {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    let Some(mag) = parse_u64_digits(digits) else {
        return Err(bad_value("BYTE", s));
    };
    if neg {
        if mag > 128 {
            return Err(bad_value("BYTE", s));
        }
        Ok(0i8.wrapping_sub(mag as i8))
    } else {
        if mag > i8::MAX as u64 {
            return Err(bad_value("BYTE", s));
        }
        Ok(mag as i8)
    }
}

/// Exact powers of 10 representable in IEEE-754 `f64` (10^0 .. 10^22).
const POW10_F64: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
];

/// Fast exact decimal `f64` parser for common analytical floats (up to 15
/// significant digits and up to 22 fractional digits), falling back to Rust's
/// Eisel-Lemire `str::parse::<f64>()` for scientific notation, subnormals, and
/// exact rounding boundaries.
#[inline(always)]
pub fn parse_f64(s: &[u8]) -> CsvResult<f64> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(f64::NAN);
    }
    let len = s.len();
    let ptr = s.as_ptr();
    let mut i = 0usize;
    let neg = match s[0] {
        b'-' => {
            i = 1;
            true
        }
        b'+' => {
            i = 1;
            false
        }
        _ => false,
    };
    if i < len && s[i].is_ascii_digit() {
        let mut mantissa: u64 = 0;
        let mut sig_digits: usize = 0;
        let mut frac_digits: usize = 0;
        let mut has_dot = false;
        let mut fast_ok = true;

        while i < len {
            // SAFETY: `i < len`.
            let b = unsafe { *ptr.add(i) };
            let d = b.wrapping_sub(b'0');
            if d <= 9 {
                if mantissa != 0 || d != 0 {
                    sig_digits += 1;
                    if sig_digits > 15 {
                        fast_ok = false;
                        break;
                    }
                }
                mantissa = mantissa * 10 + d as u64;
                if has_dot {
                    frac_digits += 1;
                }
                i += 1;
            } else if b == b'.' && !has_dot {
                has_dot = true;
                i += 1;
            } else {
                fast_ok = false;
                break;
            }
        }

        if fast_ok && frac_digits <= 22 {
            // IEEE-754 guarantees `(mantissa as f64) / POW10_F64[frac_digits]` is
            // correctly rounded to nearest-even whenever `mantissa < 2^53` (<= 15 digits)
            // and `frac_digits <= 22` (both operands are exact in f64!).
            let v = if frac_digits == 0 {
                mantissa as f64
            } else {
                (mantissa as f64) / POW10_F64[frac_digits]
            };
            return Ok(if neg { -v } else { v });
        }
    }
    parse_f64_slow(s)
}

#[cold]
#[inline(never)]
fn parse_f64_slow(s: &[u8]) -> CsvResult<f64> {
    if let Ok(text) = std::str::from_utf8(s) {
        if let Ok(v) = text.parse::<f64>() {
            return Ok(v);
        }
    }
    Err(bad_value("DOUBLE", s))
}

/// Parses an `f32`. Empty or `"null"` returns `f32::NAN`.
#[inline(always)]
pub fn parse_f32(s: &[u8]) -> CsvResult<f32> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(f32::NAN);
    }
    // Fast path for up to 7 significant digits (exact in f32 without double rounding).
    let len = s.len();
    let ptr = s.as_ptr();
    let mut i = 0usize;
    let neg = match s[0] {
        b'-' => {
            i = 1;
            true
        }
        b'+' => {
            i = 1;
            false
        }
        _ => false,
    };
    if i < len && s[i].is_ascii_digit() {
        let mut mantissa: u32 = 0;
        let mut sig_digits: usize = 0;
        let mut frac_digits: usize = 0;
        let mut has_dot = false;
        let mut fast_ok = true;

        while i < len {
            // SAFETY: `i < len`.
            let b = unsafe { *ptr.add(i) };
            let d = b.wrapping_sub(b'0');
            if d <= 9 {
                if mantissa != 0 || d != 0 {
                    sig_digits += 1;
                    if sig_digits > 7 {
                        fast_ok = false;
                        break;
                    }
                }
                mantissa = mantissa * 10 + d as u32;
                if has_dot {
                    frac_digits += 1;
                }
                i += 1;
            } else if b == b'.' && !has_dot {
                has_dot = true;
                i += 1;
            } else {
                fast_ok = false;
                break;
            }
        }

        if fast_ok && frac_digits <= 10 {
            const POW10_F32: [f32; 11] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10];
            let v = if frac_digits == 0 {
                mantissa as f32
            } else {
                (mantissa as f32) / POW10_F32[frac_digits]
            };
            return Ok(if neg { -v } else { v });
        }
    }
    parse_f32_slow(s)
}

#[cold]
#[inline(never)]
fn parse_f32_slow(s: &[u8]) -> CsvResult<f32> {
    if let Ok(text) = std::str::from_utf8(s) {
        if let Ok(v) = text.parse::<f32>() {
            return Ok(v);
        }
    }
    Err(bad_value("FLOAT", s))
}

/// Parses a QuestDB `BOOLEAN` (`0` or `1`). Accepts case-insensitive
/// `true`/`false`/`t`/`f`/`1`/`0`; empty or `"null"` returns `0`.
#[inline(always)]
pub fn parse_bool(s: &[u8]) -> CsvResult<u8> {
    match s.len() {
        0 => Ok(0),
        1 => match s[0] | 0x20 {
            b't' => Ok(1),
            b'f' => Ok(0),
            _ if s[0] == b'1' => Ok(1),
            _ if s[0] == b'0' => Ok(0),
            _ => Err(bad_value("BOOLEAN", s)),
        },
        4 => {
            // SAFETY: `s.len() == 4`.
            let w = unsafe { s.as_ptr().cast::<u32>().read_unaligned() } | 0x2020_2020;
            if w == u32::from_le_bytes(*b"true") {
                Ok(1)
            } else if w == u32::from_le_bytes(*b"null") {
                Ok(0)
            } else {
                Err(bad_value("BOOLEAN", s))
            }
        }
        5 => {
            // SAFETY: `s.len() == 5`.
            let w = unsafe { s.as_ptr().cast::<u32>().read_unaligned() } | 0x2020_2020;
            if w == u32::from_le_bytes(*b"fals") && (s[4] | 0x20) == b'e' {
                Ok(0)
            } else {
                Err(bad_value("BOOLEAN", s))
            }
        }
        _ => Err(bad_value("BOOLEAN", s)),
    }
}

/// Howard Hinnant's proleptic Gregorian civil-date to days-since-1970-01-01.
#[inline(always)]
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

#[inline(always)]
fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

#[inline(always)]
fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Parses an ISO-8601 date/timestamp into `(epoch_seconds, subsec_nanos)`.
/// Supports `YYYY-MM-DD`, `YYYY-MM-DD[T ]HH:MM:SS`, optional `.f..fffffffff`,
/// and optional `Z` / `±HH:MM` / `±HHMM` / `±HH` timezone offset.
#[inline(always)]
fn parse_iso8601_parts(s: &[u8]) -> Option<(i64, u32)> {
    let len = s.len();
    if len < 10 {
        return None;
    }
    let ptr = s.as_ptr();
    // SAFETY: `len >= 10`.
    let (year, month, day) = unsafe {
        if *ptr.add(4) != b'-' || *ptr.add(7) != b'-' {
            return None;
        }
        let y = parse_4_digits_swar(ptr)? as i64;
        let m = parse_2_digits(ptr.add(5))?;
        let d = parse_2_digits(ptr.add(8))?;
        (y, m, d)
    };
    if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    if len == 10 {
        return Some((days.checked_mul(86_400)?, 0));
    }

    // Must have time separator 'T', 't', or ' ' followed by HH:MM:SS (19 bytes).
    if len < 19 {
        return None;
    }
    // SAFETY: `len >= 19`.
    let (hour, min, sec) = unsafe {
        let sep = *ptr.add(10);
        if (sep != b' ' && sep != b'T' && sep != b't')
            || *ptr.add(13) != b':'
            || *ptr.add(16) != b':'
        {
            return None;
        }
        let h = parse_2_digits(ptr.add(11))?;
        let m = parse_2_digits(ptr.add(14))?;
        let sc = parse_2_digits(ptr.add(17))?;
        (h, m, sc)
    };
    if hour > 23 || min > 59 || sec > 59 {
        return None;
    }
    let mut epoch_secs = days
        .checked_mul(86_400)?
        .checked_add(hour as i64 * 3600 + min as i64 * 60 + sec as i64)?;
    if len == 19 {
        return Some((epoch_secs, 0));
    }

    let mut pos = 19usize;
    let mut nanos: u32 = 0;

    // Optional fractional seconds `.f..fffffffff`.
    if pos < len && s[pos] == b'.' {
        pos += 1;
        let frac_start = pos;
        let mut scale: u32 = 100_000_000;
        while pos < len {
            let d = s[pos].wrapping_sub(b'0');
            if d > 9 {
                break;
            }
            if scale > 0 {
                nanos += d as u32 * scale;
                scale /= 10;
            }
            pos += 1;
        }
        if pos == frac_start {
            return None;
        }
    }

    // Optional timezone suffix: 'Z'/'z' or ±HH[:MM] / ±HHMM.
    if pos < len {
        match s[pos] {
            b'Z' | b'z' => {
                pos += 1;
            }
            b'+' | b'-' => {
                let tz_sign: i64 = if s[pos] == b'+' { 1 } else { -1 };
                pos += 1;
                if pos + 2 > len {
                    return None;
                }
                // SAFETY: `pos + 2 <= len`.
                let tz_h = unsafe { parse_2_digits(ptr.add(pos))? };
                pos += 2;
                let tz_m = if pos < len && s[pos] == b':' {
                    pos += 1;
                    if pos + 2 > len {
                        return None;
                    }
                    // SAFETY: `pos + 2 <= len`.
                    let m = unsafe { parse_2_digits(ptr.add(pos))? };
                    pos += 2;
                    m
                } else if pos + 2 <= len && s[pos].is_ascii_digit() {
                    // SAFETY: `pos + 2 <= len`.
                    let m = unsafe { parse_2_digits(ptr.add(pos))? };
                    pos += 2;
                    m
                } else {
                    0
                };
                if tz_h > 23 || tz_m > 59 {
                    return None;
                }
                let tz_offset = tz_sign * (tz_h as i64 * 3600 + tz_m as i64 * 60);
                epoch_secs = epoch_secs.checked_sub(tz_offset)?;
            }
            _ => return None,
        }
    }

    if pos != len {
        return None;
    }
    Some((epoch_secs, nanos))
}

/// Parses a QuestDB `DATE` (milliseconds since 1970-01-01T00:00:00Z).
#[inline(always)]
pub fn parse_date(s: &[u8]) -> CsvResult<i64> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(i64::MIN);
    }
    if s.len() >= 10 && s[4] == b'-' {
        if let Some((secs, nanos)) = parse_iso8601_parts(s) {
            if let Some(ms) = secs
                .checked_mul(1_000)
                .and_then(|v| v.checked_add((nanos / 1_000_000) as i64))
            {
                if ms != i64::MIN {
                    return Ok(ms);
                }
            }
        }
        return Err(bad_value("DATE", s));
    }
    parse_i64(s).map_err(|_| bad_value("DATE", s))
}

/// Parses a QuestDB `TIMESTAMP` (microseconds since 1970-01-01T00:00:00Z).
#[inline(always)]
pub fn parse_timestamp_us(s: &[u8]) -> CsvResult<i64> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(i64::MIN);
    }
    if s.len() >= 10 && s[4] == b'-' {
        if let Some((secs, nanos)) = parse_iso8601_parts(s) {
            let us = (secs as i128) * 1_000_000 + ((nanos / 1_000) as i128);
            if us > i64::MIN as i128 && us <= i64::MAX as i128 {
                return Ok(us as i64);
            }
        }
        return Err(bad_value("TIMESTAMP", s));
    }
    parse_i64(s).map_err(|_| bad_value("TIMESTAMP", s))
}

/// Parses a QuestDB `TIMESTAMP_NS` (nanoseconds since 1970-01-01T00:00:00Z).
#[inline(always)]
pub fn parse_timestamp_ns(s: &[u8]) -> CsvResult<i64> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(i64::MIN);
    }
    if s.len() >= 10 && s[4] == b'-' {
        if let Some((secs, nanos)) = parse_iso8601_parts(s) {
            let ns = (secs as i128) * 1_000_000_000 + (nanos as i128);
            if ns > i64::MIN as i128 && ns <= i64::MAX as i128 {
                return Ok(ns as i64);
            }
        }
        return Err(bad_value("TIMESTAMP_NS", s));
    }
    parse_i64(s).map_err(|_| bad_value("TIMESTAMP_NS", s))
}

/// Hex lookup table mapping ASCII hex bytes to `0..16`, invalid bytes to `0xFF`.
const HEX_LUT: [u8; 256] = {
    let mut t = [0xFFu8; 256];
    let mut i = 0usize;
    while i < 10 {
        t[b'0' as usize + i] = i as u8;
        i += 1;
    }
    let mut i = 0usize;
    while i < 6 {
        t[b'a' as usize + i] = (10 + i) as u8;
        t[b'A' as usize + i] = (10 + i) as u8;
        i += 1;
    }
    t
};

#[inline(always)]
fn parse_hex_u64(bytes: &[u8]) -> Option<u64> {
    let mut acc = 0u64;
    let mut bad = 0u8;
    for &b in bytes {
        let v = HEX_LUT[b as usize];
        bad |= v;
        acc = (acc << 4) | (v & 0x0F) as u64;
    }
    if (bad & 0xF0) != 0 {
        None
    } else {
        Some(acc)
    }
}

/// Parses an RFC-4122 UUID into QuestDB's `[lo, hi]` 16-byte representation.
/// Empty or `"null"` returns `[i64::MIN, i64::MIN]`.
#[inline(always)]
pub fn parse_uuid(s: &[u8]) -> CsvResult<[i64; 2]> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok([i64::MIN, i64::MIN]);
    }
    if s.len() != 36 || s[8] != b'-' || s[13] != b'-' || s[18] != b'-' || s[23] != b'-' {
        return Err(bad_value("UUID", s));
    }
    let (Some(p1), Some(p2), Some(p3), Some(p4), Some(p5)) = (
        parse_hex_u64(&s[0..8]),
        parse_hex_u64(&s[9..13]),
        parse_hex_u64(&s[14..18]),
        parse_hex_u64(&s[19..23]),
        parse_hex_u64(&s[24..36]),
    ) else {
        return Err(bad_value("UUID", s));
    };
    let hi = ((p1 << 32) | (p2 << 16) | p3) as i64;
    let lo = ((p4 << 48) | p5) as i64;
    Ok([lo, hi])
}

/// Parses a QuestDB `IPv4` value (dotted-quad `a.b.c.d` or integer fallback).
/// Empty, `"null"`, or `"0.0.0.0"` returns `0` (`Numbers.IPv4_NULL`).
#[inline(always)]
pub fn parse_ipv4(s: &[u8]) -> CsvResult<i32> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(0);
    }
    if let Some(ip) = parse_ipv4_dotted(s) {
        return Ok(ip);
    }
    // Fallback to raw integer representation (signed i32 including i32::MIN = 128.0.0.0,
    // and unsigned u32 2147483648..=4294967295; IPv4 NULL sentinel is 0).
    if let Ok(v) = parse_i64(s) {
        if (i32::MIN as i64..=u32::MAX as i64).contains(&v) {
            return Ok(v as i32);
        }
    }
    Err(bad_value("IPv4", s))
}

/// Parses strictly dotted-quad `a.b.c.d` where each octet is `0..=255`.
#[inline(always)]
pub fn parse_ipv4_dotted(s: &[u8]) -> Option<i32> {
    let len = s.len();
    if !(7..=15).contains(&len) {
        return None;
    }
    let mut result: u32 = 0;
    let mut octet: u32 = 0;
    let mut octet_digits: u32 = 0;
    let mut dots: u32 = 0;
    for &b in s {
        if b == b'.' {
            if octet_digits == 0 || octet > 255 || dots >= 3 {
                return None;
            }
            result = (result << 8) | octet;
            octet = 0;
            octet_digits = 0;
            dots += 1;
        } else {
            let d = b.wrapping_sub(b'0');
            if d > 9 || octet_digits >= 3 {
                return None;
            }
            octet = octet * 10 + d as u32;
            octet_digits += 1;
        }
    }
    if dots != 3 || octet_digits == 0 || octet > 255 {
        return None;
    }
    result = (result << 8) | octet;
    Some(result as i32)
}

/// Parses a QuestDB `CHAR` (16-bit UTF-16 BMP code unit). Empty or `"null"` returns `0`.
#[inline(always)]
pub fn parse_char(s: &[u8]) -> CsvResult<u16> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(0);
    }
    if s.len() == 1 && s[0] < 0x80 {
        return Ok(s[0] as u16);
    }
    if let Ok(text) = std::str::from_utf8(s) {
        let mut chars = text.chars();
        if let (Some(c), None) = (chars.next(), chars.next()) {
            let code = c as u32;
            if code <= 0xFFFF {
                return Ok(code as u16);
            }
        }
    }
    Err(bad_value("CHAR", s))
}

#[cold]
#[inline(never)]
fn bad_value(type_name: &str, s: &[u8]) -> CsvError {
    let preview_len = s.len().min(64);
    let preview = String::from_utf8_lossy(&s[..preview_len]);
    CsvError::parse(format!(
        "failed to parse CSV field as {type_name} [value='{preview}']"
    ))
}
