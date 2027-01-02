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

/// Exact powers of 10 representable in IEEE-754 `f32` (10^0 .. 10^10).
const POW10_F32: [f32; 11] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10];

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

/// Single-entry thread-local cache mapping a validated 10-byte `YYYY-MM-DD` prefix to its
/// `epoch_day_secs = days_from_civil(y, m, d) * 86_400`.
///
/// Pre-seeded with the real valid date `"1970-01-01" -> 0` so there is no invalid sentinel state
/// that arbitrary input bytes could accidentally match.
#[derive(Clone, Copy)]
struct YmdCacheEntry {
    prefix_lo: u64,
    prefix_hi: u16,
    day_secs: i64,
}

thread_local! {
    static YMD_CACHE: std::cell::Cell<YmdCacheEntry> = const {
        std::cell::Cell::new(YmdCacheEntry {
            prefix_lo: u64::from_le_bytes(*b"1970-01-"),
            prefix_hi: u16::from_le_bytes(*b"01"),
            day_secs: 0,
        })
    };
}

#[cold]
#[inline(never)]
fn parse_ymd_day_secs_cold(lo: u64, hi: u16) -> Option<i64> {
    let mut buf = [0u8; 10];
    buf[..8].copy_from_slice(&lo.to_le_bytes());
    buf[8..10].copy_from_slice(&hi.to_le_bytes());
    let ptr = buf.as_ptr();
    // SAFETY: `buf` has 10 bytes.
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
    let day_secs = days_from_civil(year, month, day).checked_mul(86_400)?;
    YMD_CACHE.set(YmdCacheEntry { prefix_lo: lo, prefix_hi: hi, day_secs });
    Some(day_secs)
}

/// Parses a 10-byte `YYYY-MM-DD` prefix at `ptr` into `days_from_civil * 86_400`, hitting the
/// thread-local cache on repeated dates.
///
/// # Safety
/// `ptr` must be readable for at least 10 bytes.
#[inline(always)]
unsafe fn parse_ymd_day_secs(ptr: *const u8) -> Option<i64> {
    // SAFETY: caller guarantees at least 10 readable bytes at `ptr`.
    let lo = unsafe { ptr.cast::<u64>().read_unaligned() };
    let hi = unsafe { ptr.add(8).cast::<u16>().read_unaligned() };
    let cached = YMD_CACHE.get();
    if lo == cached.prefix_lo && hi == cached.prefix_hi {
        return Some(cached.day_secs);
    }
    parse_ymd_day_secs_cold(lo, hi)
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
    let day_secs = unsafe { parse_ymd_day_secs(ptr)? };
    if len == 10 {
        return Some((day_secs, 0));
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
    let mut epoch_secs = day_secs.checked_add(hour as i64 * 3600 + min as i64 * 60 + sec as i64)?;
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

// ---------------------------------------------------------------------------
// COPY-exact type parsers (100% parity with QuestDB TypeAdapter / Numbers)
// ---------------------------------------------------------------------------

/// Format mode constants for `TIMESTAMP`, `TIMESTAMP_NS`, and `DATE` columns
/// during `COPY ... FROM` ingestion.
pub const TS_FMT_ISO_FLEXIBLE: u8 = 0;
pub const TS_FMT_RAW_INT64: u8 = 1;
pub const TS_FMT_ISO_T_MICROS_Z: u8 = 2;
pub const TS_FMT_ISO_T_NANOS_Z: u8 = 3;
pub const TS_FMT_ISO_T_MILLIS_Z: u8 = 4;
pub const TS_FMT_ISO_SPACE_SECS: u8 = 5;
pub const TS_FMT_ISO_T_SECS: u8 = 6;
pub const TS_FMT_ISO_T_SECS_Z: u8 = 7;
pub const TS_FMT_ISO_DATE_ONLY: u8 = 8;
pub const TS_FMT_ISO_T_VAR_FRAC_6: u8 = 9;
pub const TS_FMT_ISO_T_VAR_FRAC_6_Z: u8 = 10;
pub const TS_FMT_ISO_SPACE_VAR_FRAC_6: u8 = 11;
pub const TS_FMT_ISO_SPACE_MICROS_Z: u8 = 12;
pub const TS_FMT_ISO_SPACE_VAR_FRAC_6_Z: u8 = 13;
pub const TS_FMT_ISO_SPACE_MICROS: u8 = 14;
pub const TS_FMT_ISO_SPACE_NANOS_Z: u8 = 15;
pub const TS_FMT_ISO_SPACE_NANOS: u8 = 16;
pub const TS_FMT_ISO_T_VAR_FRAC_9: u8 = 17;
pub const TS_FMT_ISO_T_VAR_FRAC_9_Z: u8 = 18;
pub const TS_FMT_ISO_SPACE_VAR_FRAC_9: u8 = 19;
pub const TS_FMT_ISO_SPACE_VAR_FRAC_9_Z: u8 = 20;
pub const TS_FMT_ISO_T_MICROS: u8 = 21;
pub const TS_FMT_ISO_T_NANOS: u8 = 22;
pub const TS_FMT_ISO_T_MILLIS: u8 = 23;
pub const TS_FMT_ISO_SPACE_MILLIS: u8 = 24;
pub const TS_FMT_ISO_SPACE_MILLIS_Z: u8 = 25;
pub const TS_FMT_ISO_SPACE_SECS_Z: u8 = 26;

/// QuestDB `Micros.YEAR_10000 - 1` (inclusive max valid designated microsecond timestamp).
pub const COPY_MAX_VALID_TS_MICROS: i64 = 253_402_300_799_999_999;
/// QuestDB `CommonUtils.MAX_TIMESTAMP` (2261-12-31T23:59:59.999999999Z).
pub const COPY_MAX_VALID_TS_NANOS: i64 = 9_214_646_399_999_999_999;

/// Validates that `ts` is within QuestDB designated timestamp bounds (`0..=max`).
#[inline(always)]
pub fn is_valid_designated_ts(ts: i64, is_nano: bool) -> bool {
    let max = if is_nano {
        COPY_MAX_VALID_TS_NANOS as u64
    } else {
        COPY_MAX_VALID_TS_MICROS as u64
    };
    (ts as u64) <= max
}

/// Parses a QuestDB `BOOLEAN` matching `BooleanAdapter` / `SqlKeywords.isTrueKeyword`:
/// case-insensitive `"true"` -> `1`, anything else -> `0` (never errors).
#[inline(always)]
pub fn parse_bool_copy(s: &[u8]) -> CsvResult<u8> {
    if s.len() == 4 {
        // SAFETY: `s.len() == 4`.
        let w = unsafe { s.as_ptr().cast::<u32>().read_unaligned() } | 0x2020_2020;
        if w == u32::from_le_bytes(*b"true") {
            return Ok(1);
        }
    }
    Ok(0)
}

/// Parses a QuestDB `CHAR` matching `CharAdapter`: empty or `"null"` -> `0`,
/// otherwise first byte sign-extended to `char` (`(char) value.byteAt(0)` in Java).
#[inline(always)]
pub fn parse_char_copy(s: &[u8]) -> CsvResult<u16> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(0);
    }
    Ok((s[0] as i8) as i16 as u16)
}

/// Decoded decimal floating-point components shared by `parse_f64_copy` and `parse_f32_copy`.
struct DecimalFloat {
    neg: bool,
    mantissa: u64,
    sig_digits: usize,
    frac_digits: i32,
    exp10: i32,
    has_exp: bool,
    is_truncated: bool,
}

/// Parses an ASCII decimal floating-point token (optional sign, up to 19 significant
/// digits + truncation bit, optional fractional part, optional `e`/`E` exponent)
/// without heap allocation. Returns `None` for non-decimal forms (whitespace, NaN,
/// Infinity, hex floats, type suffixes, huge exponents) to fall back to the slow path.
#[inline(always)]
fn parse_decimal_float(s: &[u8]) -> Option<DecimalFloat> {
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
    if i >= len || !(s[i].is_ascii_digit() || s[i] == b'.') {
        return None;
    }

    let mut mantissa: u64 = 0;
    let mut sig_digits: usize = 0;
    let mut frac_digits: i32 = 0;
    let mut extra_int_digits: i32 = 0;
    let mut has_dot = false;
    let mut has_digit = false;
    let mut is_truncated = false;
    let mut explicit_exp: i32 = 0;
    let mut has_exp = false;

    while i < len {
        // SAFETY: `i < len`.
        let b = unsafe { *ptr.add(i) };
        let d = b.wrapping_sub(b'0');
        if d <= 9 {
            has_digit = true;
            if mantissa != 0 || d != 0 {
                if sig_digits < 19 {
                    sig_digits += 1;
                    mantissa = mantissa * 10 + d as u64;
                    if has_dot {
                        frac_digits = frac_digits.saturating_add(1);
                    }
                } else {
                    if d != 0 {
                        is_truncated = true;
                    }
                    if !has_dot {
                        extra_int_digits = extra_int_digits.saturating_add(1);
                    }
                }
            } else if has_dot {
                frac_digits = frac_digits.saturating_add(1);
            }
            i += 1;
        } else if b == b'.' && !has_dot {
            has_dot = true;
            i += 1;
        } else if (b == b'e' || b == b'E') && has_digit {
            has_exp = true;
            i += 1;
            let exp_neg = if i < len {
                // SAFETY: `i < len`.
                let eb = unsafe { *ptr.add(i) };
                if eb == b'-' {
                    i += 1;
                    true
                } else if eb == b'+' {
                    i += 1;
                    false
                } else {
                    false
                }
            } else {
                false
            };
            let mut exp_digits = 0usize;
            let mut exp_val: i32 = 0;
            while i < len {
                // SAFETY: `i < len`.
                let eb = unsafe { *ptr.add(i) };
                let ed = eb.wrapping_sub(b'0');
                if ed <= 9 {
                    exp_digits += 1;
                    if exp_val < 10_000 {
                        exp_val = exp_val * 10 + ed as i32;
                    } else {
                        return None;
                    }
                    i += 1;
                } else {
                    return None;
                }
            }
            if exp_digits == 0 || exp_val >= 10_000 {
                return None;
            }
            explicit_exp = if exp_neg { -exp_val } else { exp_val };
            break;
        } else {
            return None;
        }
    }

    if !has_digit || frac_digits >= 10_000 || extra_int_digits >= 10_000 {
        return None;
    }
    let exp10 = explicit_exp
        .saturating_add(extra_int_digits)
        .saturating_sub(frac_digits);
    Some(DecimalFloat {
        neg,
        mantissa,
        sig_digits,
        frac_digits,
        exp10,
        has_exp,
        is_truncated,
    })
}

/// Returns `true` iff all 8 little-endian bytes of `chunk` are ASCII decimal digits (`b'0'..=b'9'`).
#[inline(always)]
fn is_8_digits_swar(chunk: u64) -> bool {
    let a = chunk.wrapping_add(0x4646_4646_4646_4646);
    let b = chunk.wrapping_sub(0x3030_3030_3030_3030);
    ((a | b) & 0x8080_8080_8080_8080) == 0
}

/// Decodes 8 little-endian ASCII decimal digits into `0..=99_999_999`.
#[inline(always)]
fn parse_8_digits_swar_u64(mut val: u64) -> u64 {
    val = val.wrapping_sub(0x3030_3030_3030_3030);
    val = (val * 10 + (val >> 8)) & 0x00FF_00FF_00FF_00FF;
    val = (val * 100 + (val >> 16)) & 0x0000_FFFF_0000_FFFF;
    val = (val * 10_000 + (val >> 32)) & 0x0000_0000_FFFF_FFFF;
    val
}

/// Safe forward-SWAR fast path for plain decimal `f64` tokens (`-?<int>(.<frac>)?` up to 19
/// total digits, no exponent or leading `+`). All 8-byte loads are strictly forward-guarded
/// on `len - p >= 8`, never reading outside `s`. Returns `None` on edge cases to fall back
/// to [`parse_decimal_float`] / [`parse_float_copy_slow`].
#[inline(always)]
fn try_parse_f64_fast(s: &[u8]) -> Option<f64> {
    let len = s.len();
    if len == 0 {
        return None;
    }
    let ptr = s.as_ptr();
    // SAFETY: `len > 0` checked above.
    let first = unsafe { *ptr };
    let (neg, mut p) = if first == b'-' {
        if len == 1 {
            return None;
        }
        (true, 1usize)
    } else {
        (false, 0usize)
    };

    let mut m: u64 = 0;
    let int_start = p;
    while len - p >= 8 {
        // SAFETY: `p + 8 <= len`.
        let chunk = u64::from_le_bytes(unsafe { ptr.add(p).cast::<[u8; 8]>().read() });
        if !is_8_digits_swar(chunk) {
            break;
        }
        if (p - int_start) + 8 > 19 {
            return None;
        }
        m = m * 100_000_000 + parse_8_digits_swar_u64(chunk);
        p += 8;
    }
    while p < len {
        // SAFETY: `p < len`.
        let d = unsafe { *ptr.add(p) }.wrapping_sub(b'0');
        if d > 9 {
            break;
        }
        if (p - int_start) + 1 > 19 {
            return None;
        }
        m = m * 10 + d as u64;
        p += 1;
    }
    let int_digits = p - int_start;
    if int_digits == 0 {
        return None;
    }

    let mut frac_digits = 0usize;
    if p < len {
        // SAFETY: `p < len`.
        if unsafe { *ptr.add(p) } != b'.' {
            return None;
        }
        p += 1;
        let frac_start = p;
        while len - p >= 8 {
            // SAFETY: `p + 8 <= len`.
            let chunk = u64::from_le_bytes(unsafe { ptr.add(p).cast::<[u8; 8]>().read() });
            if !is_8_digits_swar(chunk) {
                break;
            }
            if int_digits + (p - frac_start) + 8 > 19 {
                return None;
            }
            m = m * 100_000_000 + parse_8_digits_swar_u64(chunk);
            p += 8;
        }
        while p < len {
            // SAFETY: `p < len`.
            let d = unsafe { *ptr.add(p) }.wrapping_sub(b'0');
            if d > 9 {
                return None;
            }
            if int_digits + (p - frac_start) + 1 > 19 {
                return None;
            }
            m = m * 10 + d as u64;
            p += 1;
        }
        frac_digits = p - frac_start;
    }

    if m == 0 {
        return Some(if neg { -0.0 } else { 0.0 });
    }
    if m < (1u64 << 53) && frac_digits <= 22 {
        let v = if frac_digits == 0 {
            m as f64
        } else {
            (m as f64) / POW10_F64[frac_digits]
        };
        return Some(if neg { -v } else { v });
    }
    let v = crate::kernel::expr::ops::digits::nearest::<f64>(m, -(frac_digits as i32), false)?;
    if v.is_infinite() || v == 0.0 {
        return None;
    }
    Some(if neg { -v } else { v })
}

/// Parses a QuestDB `DOUBLE` matching `DoubleAdapter` (`Numbers.parseDouble` ->
/// `FastDoubleParser.parseDouble(..., rejectOverflow = true)`).
#[inline(always)]
pub fn parse_f64_copy(s: &[u8]) -> CsvResult<f64> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(f64::NAN);
    }
    if let Some(v) = try_parse_f64_fast(s) {
        return Ok(v);
    }
    if let Some(df) = parse_decimal_float(s) {
        if df.mantissa == 0 {
            return Ok(if df.neg { -0.0 } else { 0.0 });
        }
        if !df.has_exp && !df.is_truncated && df.sig_digits <= 15 && df.frac_digits <= 22 {
            let v = if df.frac_digits == 0 {
                df.mantissa as f64
            } else {
                (df.mantissa as f64) / POW10_F64[df.frac_digits as usize]
            };
            return Ok(if df.neg { -v } else { v });
        }
        if let Some(v) =
            crate::kernel::expr::ops::digits::nearest::<f64>(df.mantissa, df.exp10, df.is_truncated)
        {
            if v.is_infinite() || v == 0.0 {
                return Err(bad_value("DOUBLE", s));
            }
            return Ok(if df.neg { -v } else { v });
        }
    }
    parse_float_copy_slow::<f64>(s)
}

/// Parses a QuestDB `FLOAT` matching `FloatAdapter` (`Numbers.parseFloat` ->
/// `FastFloatParser.parseFloat(..., rejectOverflow = true)`).
#[inline(always)]
pub fn parse_f32_copy(s: &[u8]) -> CsvResult<f32> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(f32::NAN);
    }
    if let Some(df) = parse_decimal_float(s) {
        if df.mantissa == 0 {
            return Ok(if df.neg { -0.0 } else { 0.0 });
        }
        if !df.has_exp && !df.is_truncated && df.sig_digits <= 7 && df.frac_digits <= 10 {
            let v = if df.frac_digits == 0 {
                df.mantissa as f32
            } else {
                (df.mantissa as f32) / POW10_F32[df.frac_digits as usize]
            };
            return Ok(if df.neg { -v } else { v });
        }
        if let Some(v) =
            crate::kernel::expr::ops::digits::nearest::<f32>(df.mantissa, df.exp10, df.is_truncated)
        {
            if v.is_infinite() || v == 0.0 {
                return Err(bad_value("FLOAT", s));
            }
            return Ok(if df.neg { -v } else { v });
        }
    }
    parse_float_copy_slow::<f32>(s)
}

#[inline]
fn trim_java_ws(s: &[u8]) -> &[u8] {
    let mut lo = 0usize;
    let mut hi = s.len();
    while lo < hi && s[lo] <= b' ' {
        lo += 1;
    }
    while hi > lo && s[hi - 1] <= b' ' {
        hi -= 1;
    }
    &s[lo..hi]
}

/// Parses a Java hexadecimal floating-point literal (`[+-]?0[xX]<hex>[.<hex>][pP][+-]?<digits>[fFdD]?`).
/// Returns `Ok((f64, has_nonzero))` on valid syntax or `Err(())` on invalid syntax/overflow.
#[cold]
#[inline(never)]
fn parse_java_hex_float(trimmed: &[u8], is_f32: bool) -> Result<f64, ()> {
    let mut pos = 0usize;
    let neg = match trimmed.first().copied() {
        Some(b'-') => {
            pos = 1;
            true
        }
        Some(b'+') => {
            pos = 1;
            false
        }
        Some(_) => false,
        None => return Err(()),
    };
    if pos + 2 > trimmed.len() || trimmed[pos] != b'0' || (trimmed[pos + 1] | 0x20) != b'x' {
        return Err(());
    }
    pos += 2;
    let mut end = trimmed.len();
    if end > pos && matches!(trimmed[end - 1], b'f' | b'F' | b'd' | b'D') {
        // Only strip type suffix if it appears AFTER the binary exponent marker 'p'/'P'.
        let has_p_before_last = trimmed[pos..end - 1]
            .iter()
            .any(|&b| b == b'p' || b == b'P');
        if has_p_before_last {
            end -= 1;
        }
    }
    let body = &trimmed[pos..end];
    let p_idx = body
        .iter()
        .position(|&b| b == b'p' || b == b'P')
        .ok_or(())?;
    let sig_part = &body[..p_idx];
    let exp_part = &body[p_idx + 1..];
    if sig_part.is_empty() || exp_part.is_empty() {
        return Err(());
    }

    // Parse binary exponent
    let mut epos = 0usize;
    let exp_neg = match exp_part[0] {
        b'-' => {
            epos = 1;
            true
        }
        b'+' => {
            epos = 1;
            false
        }
        _ => false,
    };
    if epos >= exp_part.len() {
        return Err(());
    }
    let mut exp_val: i64 = 0;
    for &b in &exp_part[epos..] {
        if !b.is_ascii_digit() {
            return Err(());
        }
        exp_val = exp_val.saturating_mul(10).saturating_add((b - b'0') as i64);
        if exp_val > 1_000_000 {
            exp_val = 1_000_000;
        }
    }
    if exp_neg {
        exp_val = -exp_val;
    }

    // Parse hex significand into up to 128-bit accumulator + sticky bit.
    let mut mant: u128 = 0;
    let mut digits = 0usize;
    let mut seen_dot = false;
    let mut frac_hex_digits: i64 = 0;
    let mut nonzero = false;
    let mut mant_bits_used = 0u32;
    let mut dropped_bits_shift: i64 = 0;
    let mut sticky = false;

    for &b in sig_part {
        if b == b'.' {
            if seen_dot {
                return Err(());
            }
            seen_dot = true;
            continue;
        }
        let nib = match b {
            b'0'..=b'9' => (b - b'0') as u128,
            b'a'..=b'f' => (b - b'a' + 10) as u128,
            b'A'..=b'F' => (b - b'A' + 10) as u128,
            _ => return Err(()),
        };
        digits += 1;
        if seen_dot {
            frac_hex_digits += 1;
        }
        if !nonzero {
            if nib == 0 {
                continue;
            }
            nonzero = true;
            mant = nib;
            mant_bits_used = 128 - nib.leading_zeros();
        } else if mant_bits_used + 4 <= 120 {
            mant = (mant << 4) | nib;
            mant_bits_used += 4;
        } else {
            if nib != 0 {
                sticky = true;
            }
            dropped_bits_shift += 4;
        }
    }
    if digits == 0 {
        return Err(());
    }
    if !nonzero {
        return Ok(if neg { -0.0 } else { 0.0 });
    }

    // Value = (mant + sticky_eps) * 2^(exp_val - 4 * frac_hex_digits + dropped_bits_shift)
    let total_exp = exp_val
        .saturating_sub(frac_hex_digits.saturating_mul(4))
        .saturating_add(dropped_bits_shift);
    let msb = 127 - mant.leading_zeros() as i64; // position of highest 1-bit in mant
    let unbiased_exp = total_exp.saturating_add(msb);

    let (prec, exp_min, exp_max, exp_bias): (i64, i64, i64, i64) = if is_f32 {
        (24, -126, 127, 127)
    } else {
        (53, -1022, 1023, 1023)
    };

    if unbiased_exp > exp_max {
        return Err(());
    }
    if unbiased_exp < exp_min - prec {
        // Strictly underflows to zero with rejectOverflow = true
        return Err(());
    }

    // Align `mant` so the LSB of the target significand sits at bit 0, tracking round + sticky.
    let target_lsb_pos: i64 = if unbiased_exp >= exp_min {
        msb - (prec - 1)
    } else {
        // Subnormal: LSB is at `exp_min - (prec - 1) - total_exp`
        exp_min - (prec - 1) - total_exp
    };

    let mut sig: u64 = if target_lsb_pos <= 0 {
        let sh = (-target_lsb_pos) as u32;
        (mant << sh) as u64
    } else if target_lsb_pos >= 128 {
        0
    } else {
        let sh = target_lsb_pos as u32;
        let round_bit = ((mant >> (sh - 1)) & 1) != 0;
        let below_mask = (1u128 << (sh - 1)) - 1;
        if (mant & below_mask) != 0 {
            sticky = true;
        }
        let mut q = (mant >> sh) as u64;
        if round_bit && (sticky || (q & 1) != 0) {
            q += 1;
        }
        q
    };

    if sig == 0 {
        return Err(());
    }

    if is_f32 {
        let mut bexp: i64 = if unbiased_exp >= exp_min {
            unbiased_exp + exp_bias
        } else if sig >= (1u64 << (prec - 1)) {
            1
        } else {
            0
        };
        if sig >= (1u64 << prec) {
            sig >>= 1;
            bexp += 1;
        }
        if bexp >= 255 {
            return Err(());
        }
        let bits = (u32::from(neg) << 31) | ((bexp as u32) << 23) | ((sig as u32) & 0x007F_FFFF);
        Ok(f32::from_bits(bits) as f64)
    } else {
        let mut bexp: i64 = if unbiased_exp >= exp_min {
            unbiased_exp + exp_bias
        } else if sig >= (1u64 << (prec - 1)) {
            1
        } else {
            0
        };
        if sig >= (1u64 << prec) {
            sig >>= 1;
            bexp += 1;
        }
        if bexp >= 2047 {
            return Err(());
        }
        let bits = (u64::from(neg) << 63) | ((bexp as u64) << 52) | (sig & 0x000F_FFFF_FFFF_FFFF);
        Ok(f64::from_bits(bits))
    }
}

trait CopyFloat: Copy {
    const TYPE_NAME: &'static str;
    const IS_F32: bool;
    const NAN: Self;
    const INF: Self;
    const NEG_INF: Self;
    fn from_hex_f64(v: f64) -> Self;
    fn parse_std(text: &str) -> Option<Self>;
    fn is_inf(self) -> bool;
    fn is_zero(self) -> bool;
}

impl CopyFloat for f64 {
    const TYPE_NAME: &'static str = "DOUBLE";
    const IS_F32: bool = false;
    const NAN: Self = f64::NAN;
    const INF: Self = f64::INFINITY;
    const NEG_INF: Self = f64::NEG_INFINITY;
    fn from_hex_f64(v: f64) -> Self {
        v
    }
    fn parse_std(text: &str) -> Option<Self> {
        text.parse::<f64>().ok()
    }
    fn is_inf(self) -> bool {
        self.is_infinite()
    }
    fn is_zero(self) -> bool {
        self == 0.0
    }
}

impl CopyFloat for f32 {
    const TYPE_NAME: &'static str = "FLOAT";
    const IS_F32: bool = true;
    const NAN: Self = f32::NAN;
    const INF: Self = f32::INFINITY;
    const NEG_INF: Self = f32::NEG_INFINITY;
    fn from_hex_f64(v: f64) -> Self {
        v as f32
    }
    fn parse_std(text: &str) -> Option<Self> {
        text.parse::<f32>().ok()
    }
    fn is_inf(self) -> bool {
        self.is_infinite()
    }
    fn is_zero(self) -> bool {
        self == 0.0
    }
}

#[cold]
#[inline(never)]
fn parse_float_copy_slow<F: CopyFloat>(s: &[u8]) -> CsvResult<F> {
    let trimmed = trim_java_ws(s);
    if trimmed.is_empty() {
        return Err(bad_value(F::TYPE_NAME, s));
    }
    match trimmed {
        b"NaN" | b"+NaN" | b"-NaN" => return Ok(F::NAN),
        b"Infinity" | b"+Infinity" => return Ok(F::INF),
        b"-Infinity" => return Ok(F::NEG_INF),
        _ => {}
    }
    let unsigned = match trimmed[0] {
        b'+' | b'-' => &trimmed[1..],
        _ => trimmed,
    };
    if unsigned.is_empty() {
        return Err(bad_value(F::TYPE_NAME, s));
    }
    if unsigned.len() >= 2 && unsigned[0] == b'0' && (unsigned[1] | 0x20) == b'x' {
        return parse_java_hex_float(trimmed, F::IS_F32)
            .map(F::from_hex_f64)
            .map_err(|()| bad_value(F::TYPE_NAME, s));
    }
    // Reject non-numeric literals such as "inf", "nan", "NAN", "+inf", etc.
    if !(unsigned[0].is_ascii_digit() || unsigned[0] == b'.') {
        return Err(bad_value(F::TYPE_NAME, s));
    }
    // Optional trailing Java float type suffix: f, F, d, D.
    let core = if matches!(trimmed[trimmed.len() - 1], b'f' | b'F' | b'd' | b'D') {
        &trimmed[..trimmed.len() - 1]
    } else {
        trimmed
    };
    let core_unsigned = match core.first().copied() {
        Some(b'+' | b'-') => &core[1..],
        _ => core,
    };
    let mut has_nonzero = false;
    for &b in core_unsigned {
        if b == b'e' || b == b'E' {
            break;
        }
        if (b'1'..=b'9').contains(&b) {
            has_nonzero = true;
        }
    }
    if let Ok(text) = std::str::from_utf8(core) {
        if let Some(v) = F::parse_std(text) {
            if v.is_inf() || (v.is_zero() && has_nonzero) {
                return Err(bad_value(F::TYPE_NAME, s));
            }
            return Ok(v);
        }
    }
    Err(bad_value(F::TYPE_NAME, s))
}

/// Parses a QuestDB `INT` matching `IntAdapter` / `Numbers.parseInt0`:
/// supports `-2147483648` -> `INT_NULL` and underscore thousands separators (`1_000`).
#[inline(always)]
pub fn parse_i32_copy(s: &[u8]) -> CsvResult<i32> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(i32::MIN);
    }
    let (neg, digits) = match s[0] {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    if let Some(mag) = parse_u64_digits(digits) {
        if neg {
            if mag <= (i32::MAX as u64) + 1 {
                return Ok(0i32.wrapping_sub(mag as i32));
            }
            return Err(bad_value("INT", s));
        } else if mag <= i32::MAX as u64 {
            return Ok(mag as i32);
        } else {
            return Err(bad_value("INT", s));
        }
    }
    parse_i32_copy_slow(s)
}

#[cold]
#[inline(never)]
fn parse_i32_copy_slow(s: &[u8]) -> CsvResult<i32> {
    let (neg, rest) = match s[0] {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    if rest.is_empty() {
        return Err(bad_value("INT", s));
    }
    let mut val: i32 = 0;
    let mut digit_counter: usize = 0;
    for &b in rest {
        if b == b'_' {
            if digit_counter == 0 {
                return Err(bad_value("INT", s));
            }
            digit_counter = 0;
        } else if b.is_ascii_digit() {
            if val < i32::MIN / 10 {
                return Err(bad_value("INT", s));
            }
            let r = val.wrapping_mul(10).wrapping_sub((b - b'0') as i32);
            if r > val {
                return Err(bad_value("INT", s));
            }
            val = r;
            digit_counter += 1;
        } else {
            return Err(bad_value("INT", s));
        }
    }
    if (val == i32::MIN && !neg) || digit_counter == 0 {
        return Err(bad_value("INT", s));
    }
    Ok(if neg { val } else { -val })
}

/// Parses a QuestDB `BYTE` matching `ByteAdapter`: `(byte) Numbers.parseInt(value)`.
#[inline(always)]
pub fn parse_i8_copy(s: &[u8]) -> CsvResult<i8> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(0);
    }
    parse_i32_copy(s).map(|v| v as i8)
}

/// Parses a QuestDB `SHORT` matching `ShortAdapter`: `(short) Numbers.parseInt(value)`.
#[inline(always)]
pub fn parse_i16_copy(s: &[u8]) -> CsvResult<i16> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(0);
    }
    parse_i32_copy(s).map(|v| v as i16)
}

/// Parses a QuestDB `LONG` matching `LongAdapter` / `Numbers.parseLong0`:
/// supports `-9223372036854775808` -> `LONG_NULL`, underscore separators (`1_000_000`),
/// and optional trailing `L`/`l`.
#[inline(always)]
pub fn parse_i64_copy(s: &[u8]) -> CsvResult<i64> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(i64::MIN);
    }
    let (neg, digits) = if s[0] == b'-' {
        (true, &s[1..])
    } else {
        (false, s)
    };
    if let Some(mag) = parse_u64_digits(digits) {
        if neg {
            if mag <= (i64::MAX as u64) + 1 {
                return Ok(0i64.wrapping_sub(mag as i64));
            }
            return Err(bad_value("LONG", s));
        } else if mag <= i64::MAX as u64 {
            return Ok(mag as i64);
        } else {
            return Err(bad_value("LONG", s));
        }
    }
    parse_i64_copy_slow(s)
}

#[cold]
#[inline(never)]
fn parse_i64_copy_slow(s: &[u8]) -> CsvResult<i64> {
    let (neg, rest) = if s[0] == b'-' {
        (true, &s[1..])
    } else {
        (false, s)
    };
    if rest.is_empty() {
        return Err(bad_value("LONG", s));
    }
    let mut val: i64 = 0;
    let mut digit_counter: usize = 0;
    for (idx, &b) in rest.iter().enumerate() {
        if (b | 32) == b'l' {
            if (idx == 0 && !neg) || idx + 1 < rest.len() {
                return Err(bad_value("LONG", s));
            }
            break;
        } else if b == b'_' {
            if digit_counter == 0 {
                return Err(bad_value("LONG", s));
            }
            digit_counter = 0;
        } else if b.is_ascii_digit() {
            if val < i64::MIN / 10 {
                return Err(bad_value("LONG", s));
            }
            let r = val.wrapping_mul(10).wrapping_sub((b - b'0') as i64);
            if r > val {
                return Err(bad_value("LONG", s));
            }
            val = r;
            digit_counter += 1;
        } else {
            return Err(bad_value("LONG", s));
        }
    }
    if (val == i64::MIN && !neg) || digit_counter == 0 {
        return Err(bad_value("LONG", s));
    }
    Ok(if neg { val } else { -val })
}

/// Parses a QuestDB `IPv4` matching `IPv4Adapter` / `Numbers.parseIPv4_0`:
/// empty or `"null"` -> `0`; if any `.` is present, parses dotted-quad (allowing
/// leading/trailing dots and multi-digit leading-zero octets via `parse_i32_copy`);
/// otherwise falls back to `Numbers.parseInt`.
#[inline(always)]
pub fn parse_ipv4_copy(s: &[u8]) -> CsvResult<i32> {
    if s.is_empty() || is_null_keyword(s) {
        return Ok(0);
    }
    if let Some(ip) = parse_ipv4_dotted(s) {
        return Ok(ip);
    }
    if s.contains(&b'.') {
        return parse_ipv4_dotted_copy_slow(s).ok_or_else(|| bad_value("IPv4", s));
    }
    parse_i32_copy(s).map_err(|_| bad_value("IPv4", s))
}

/// Slow dotted-quad parser matching `Numbers.parseIPv4_0` (leading/trailing dots,
/// arbitrary leading-zero octets, and underscore separators).
#[cold]
#[inline(never)]
fn parse_ipv4_dotted_copy_slow(s: &[u8]) -> Option<i32> {
    let lim = s.len();
    let mut lo = 0usize;
    if s[lo] == b'.' {
        while lo < lim && s[lo] == b'.' {
            lo += 1;
        }
    } else if !s[lo].is_ascii_digit() {
        return None;
    }

    let mut ipv4: i32 = 0;
    let mut count = 0usize;
    while count < 3 && lo < lim {
        let rel = s[lo..lim].iter().position(|&b| b == b'.')?;
        let hi = lo + rel;
        let octet = &s[lo..hi];
        if octet.is_empty() || is_null_keyword(octet) {
            return None;
        }
        let num = parse_i32_copy(octet).ok()?;
        if !(0..=255).contains(&num) {
            return None;
        }
        ipv4 = (ipv4 << 8) | num;
        count += 1;
        lo = hi + 1;
    }
    if count != 3 || lo >= lim {
        return None;
    }

    let num = if let Some(rel) = s[lo..lim].iter().position(|&b| b == b'.') {
        let hi = lo + rel;
        let octet = &s[lo..hi];
        if octet.is_empty() || is_null_keyword(octet) {
            return None;
        }
        let n = parse_i32_copy(octet).ok()?;
        for &b in &s[hi + 1..lim] {
            if b != b'.' {
                return None;
            }
        }
        n
    } else {
        let octet = &s[lo..lim];
        if is_null_keyword(octet) {
            return None;
        }
        parse_i32_copy(octet).ok()?
    };

    if !(0..=255).contains(&num) {
        return None;
    }
    Some((ipv4 << 8) | num)
}

/// Parses a QuestDB `UUID` matching `UuidAdapter`: empty -> NULL sentinel,
/// non-empty must be strict 36-char RFC-4122 UUID.
#[inline(always)]
pub fn parse_uuid_copy(s: &[u8]) -> CsvResult<[i64; 2]> {
    if s.is_empty() {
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IsoTzResult {
    Ok(i64),
    Invalid,
    FallbackNamedTz,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IsoModeResult {
    Ok(i64, u32),
    Invalid,
    FallbackNamedTz,
}

/// Parses timezone suffix at `s[pos..]`: `Z`/`z`, `UTC`/`GMT` (optionally followed by
/// `+/-HH[:MM]`/`+/-HHMM`), or `+/-HH[:MM]` / `+/-HHMM`.
/// Returns `FallbackNamedTz` when a named timezone token (e.g. `EST`, `America/New_York`)
/// appears so COPY cleanly delegates to QuestDB's Java `DateFormat`.
#[inline(always)]
fn parse_iso_tz_suffix(s: &[u8], mut pos: usize, mut epoch_secs: i64) -> IsoTzResult {
    let len = s.len();
    if pos >= len {
        return IsoTzResult::Invalid;
    }
    let ptr = s.as_ptr();
    let mut had_named_prefix = false;
    match s[pos] {
        b'Z' | b'z' => {
            pos += 1;
            if pos == len {
                return IsoTzResult::Ok(epoch_secs);
            }
            return IsoTzResult::FallbackNamedTz;
        }
        b'U' | b'u' if pos + 3 <= len => {
            if (s[pos + 1] | 0x20) == b't' && (s[pos + 2] | 0x20) == b'c' {
                pos += 3;
                if pos == len {
                    return IsoTzResult::Ok(epoch_secs);
                }
                had_named_prefix = true;
            } else {
                return IsoTzResult::FallbackNamedTz;
            }
        }
        b'G' | b'g' if pos + 3 <= len => {
            if (s[pos + 1] | 0x20) == b'm' && (s[pos + 2] | 0x20) == b't' {
                pos += 3;
                if pos == len {
                    return IsoTzResult::Ok(epoch_secs);
                }
                had_named_prefix = true;
            } else {
                return IsoTzResult::FallbackNamedTz;
            }
        }
        b'+' | b'-' => {}
        b' ' if pos + 1 < len && s[pos + 1].is_ascii_alphabetic() => {
            return IsoTzResult::FallbackNamedTz;
        }
        b if b.is_ascii_alphabetic() => return IsoTzResult::FallbackNamedTz,
        _ => return IsoTzResult::Invalid,
    }
    let bad_offset = if had_named_prefix {
        IsoTzResult::FallbackNamedTz
    } else {
        IsoTzResult::Invalid
    };
    let tz_sign: i64 = match s[pos] {
        b'+' => 1,
        b'-' => -1,
        _ => return bad_offset,
    };
    pos += 1;
    if pos + 2 > len {
        return bad_offset;
    }
    // SAFETY: `pos + 2 <= len`.
    let Some(tz_h) = (unsafe { parse_2_digits(ptr.add(pos)) }) else {
        return bad_offset;
    };
    pos += 2;
    let tz_m = if pos < len && s[pos] == b':' {
        pos += 1;
        if pos + 2 > len {
            return bad_offset;
        }
        // SAFETY: `pos + 2 <= len`.
        let Some(m) = (unsafe { parse_2_digits(ptr.add(pos)) }) else {
            return bad_offset;
        };
        pos += 2;
        m
    } else if pos + 2 <= len && s[pos].is_ascii_digit() {
        // SAFETY: `pos + 2 <= len`.
        let Some(m) = (unsafe { parse_2_digits(ptr.add(pos)) }) else {
            return bad_offset;
        };
        pos += 2;
        m
    } else {
        0
    };
    if tz_h > 23 || tz_m > 59 || pos != len {
        return bad_offset;
    }
    let tz_offset = tz_sign * (tz_h as i64 * 3600 + tz_m as i64 * 60);
    match epoch_secs.checked_sub(tz_offset) {
        Some(v) => {
            epoch_secs = v;
            IsoTzResult::Ok(epoch_secs)
        }
        None => IsoTzResult::Invalid,
    }
}

/// Parses `YYYY-MM-DD<sep>HH:MM:SS` at `s[0..19]` returning `epoch_secs`.
#[inline(always)]
fn parse_iso_ymd_hms(s: &[u8], expected_sep: u8) -> Option<i64> {
    if s.len() < 19 {
        return None;
    }
    let ptr = s.as_ptr();
    // SAFETY: `s.len() >= 19`.
    let (hour, min, sec) = unsafe {
        if *ptr.add(10) != expected_sep || *ptr.add(13) != b':' || *ptr.add(16) != b':' {
            return None;
        }
        let h = parse_2_digits(ptr.add(11))?;
        let mi = parse_2_digits(ptr.add(14))?;
        let sc = parse_2_digits(ptr.add(17))?;
        (h, mi, sc)
    };
    if hour > 23 || min > 59 || sec > 59 {
        return None;
    }
    // SAFETY: `s.len() >= 19 >= 10`.
    let day_secs = unsafe { parse_ymd_day_secs(ptr)? };
    day_secs.checked_add(hour as i64 * 3600 + min as i64 * 60 + sec as i64)
}

/// Parses exact `n` fractional digits after `.` at `s[19..]` into sub-second nanoseconds.
#[inline(always)]
fn parse_iso_exact_frac(s: &[u8], n: usize) -> Option<(u32, usize)> {
    if s.len() < 20 + n || s[19] != b'.' {
        return None;
    }
    let ptr = s.as_ptr();
    let nanos = match n {
        3 => {
            // SAFETY: `20 + 3 <= s.len()`.
            let d0 = unsafe { *ptr.add(20) }.wrapping_sub(b'0');
            let d12 = unsafe { parse_2_digits(ptr.add(21))? };
            if d0 > 9 {
                return None;
            }
            (d0 as u32 * 100 + d12) * 1_000_000
        }
        6 => {
            // SAFETY: `20 + 6 <= s.len()`.
            let hi = unsafe { parse_4_digits_swar(ptr.add(20))? };
            let lo = unsafe { parse_2_digits(ptr.add(24))? };
            (hi * 100 + lo) * 1_000
        }
        9 => {
            // SAFETY: `20 + 9 <= s.len()`.
            let first8 = unsafe { parse_8_digits_swar(ptr.add(20))? } as u32;
            let last = unsafe { *ptr.add(28) }.wrapping_sub(b'0');
            if last > 9 {
                return None;
            }
            first8 * 10 + last as u32
        }
        _ => return None,
    };
    Some((nanos, 20 + n))
}

/// Parses optional variable fractional digits (`0` or `.` + `1..=max_digits`) at `s[19..]`.
/// Matches QuestDB `MicrosFormatCompiler.collapseOptionalFractions` for `.U+` and `.N+`.
#[inline(always)]
fn parse_iso_opt_var_frac(s: &[u8], max_digits: usize) -> Option<(u32, usize)> {
    let len = s.len();
    if len <= 19 || s[19] != b'.' {
        return Some((0, 19));
    }
    let mut pos = 20usize;
    let mut nanos: u32 = 0;
    let mut scale: u32 = 100_000_000;
    let mut digits = 0usize;
    while pos < len {
        let d = s[pos].wrapping_sub(b'0');
        if d > 9 {
            break;
        }
        digits += 1;
        if digits > max_digits {
            return None;
        }
        nanos += d as u32 * scale;
        scale /= 10;
        pos += 1;
    }
    if digits == 0 {
        return None;
    }
    Some((nanos, pos))
}

/// Helper converting `(Option<(i64, u32)>)` into `IsoModeResult`.
#[inline(always)]
fn opt_to_iso_mode(v: Option<(i64, u32)>) -> IsoModeResult {
    match v {
        Some((secs, nanos)) => IsoModeResult::Ok(secs, nanos),
        None => IsoModeResult::Invalid,
    }
}

/// Helper applying `parse_iso_tz_suffix` after valid `(secs, nanos, pos)`.
#[inline(always)]
fn apply_tz_suffix(s: &[u8], pos: usize, secs: i64, nanos: u32) -> IsoModeResult {
    match parse_iso_tz_suffix(s, pos, secs) {
        IsoTzResult::Ok(adj) => IsoModeResult::Ok(adj, nanos),
        IsoTzResult::Invalid => IsoModeResult::Invalid,
        IsoTzResult::FallbackNamedTz => IsoModeResult::FallbackNamedTz,
    }
}

/// Parses strict ISO-8601 date/time according to `TS_FMT_*` into `(epoch_secs, nanos)`.
#[inline(always)]
fn parse_iso8601_mode(s: &[u8], mode: u8) -> IsoModeResult {
    match mode {
        TS_FMT_ISO_T_MICROS_Z => {
            let Some(secs) = parse_iso_ymd_hms(s, b'T') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_exact_frac(s, 6) else {
                return IsoModeResult::Invalid;
            };
            apply_tz_suffix(s, pos, secs, nanos)
        }
        TS_FMT_ISO_T_NANOS_Z => {
            let Some(secs) = parse_iso_ymd_hms(s, b'T') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_exact_frac(s, 9) else {
                return IsoModeResult::Invalid;
            };
            apply_tz_suffix(s, pos, secs, nanos)
        }
        TS_FMT_ISO_T_MILLIS_Z => {
            let Some(secs) = parse_iso_ymd_hms(s, b'T') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_exact_frac(s, 3) else {
                return IsoModeResult::Invalid;
            };
            apply_tz_suffix(s, pos, secs, nanos)
        }
        TS_FMT_ISO_SPACE_SECS => {
            if s.len() != 19 {
                return IsoModeResult::Invalid;
            }
            opt_to_iso_mode(parse_iso_ymd_hms(s, b' ').map(|secs| (secs, 0)))
        }
        TS_FMT_ISO_SPACE_SECS_Z => {
            let Some(secs) = parse_iso_ymd_hms(s, b' ') else {
                return IsoModeResult::Invalid;
            };
            apply_tz_suffix(s, 19, secs, 0)
        }
        TS_FMT_ISO_T_SECS => {
            if s.len() != 19 {
                return IsoModeResult::Invalid;
            }
            opt_to_iso_mode(parse_iso_ymd_hms(s, b'T').map(|secs| (secs, 0)))
        }
        TS_FMT_ISO_T_SECS_Z => {
            let Some(secs) = parse_iso_ymd_hms(s, b'T') else {
                return IsoModeResult::Invalid;
            };
            apply_tz_suffix(s, 19, secs, 0)
        }
        TS_FMT_ISO_DATE_ONLY => {
            if s.len() != 10 {
                return IsoModeResult::Invalid;
            }
            opt_to_iso_mode(parse_iso8601_parts(s))
        }
        TS_FMT_ISO_T_VAR_FRAC_6 => {
            let Some(secs) = parse_iso_ymd_hms(s, b'T') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_opt_var_frac(s, 6) else {
                return IsoModeResult::Invalid;
            };
            opt_to_iso_mode((pos == s.len()).then_some((secs, nanos)))
        }
        TS_FMT_ISO_T_VAR_FRAC_6_Z => {
            let Some(secs) = parse_iso_ymd_hms(s, b'T') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_opt_var_frac(s, 6) else {
                return IsoModeResult::Invalid;
            };
            apply_tz_suffix(s, pos, secs, nanos)
        }
        TS_FMT_ISO_SPACE_VAR_FRAC_6 => {
            let Some(secs) = parse_iso_ymd_hms(s, b' ') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_opt_var_frac(s, 6) else {
                return IsoModeResult::Invalid;
            };
            opt_to_iso_mode((pos == s.len()).then_some((secs, nanos)))
        }
        TS_FMT_ISO_SPACE_VAR_FRAC_6_Z => {
            let Some(secs) = parse_iso_ymd_hms(s, b' ') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_opt_var_frac(s, 6) else {
                return IsoModeResult::Invalid;
            };
            apply_tz_suffix(s, pos, secs, nanos)
        }
        TS_FMT_ISO_T_VAR_FRAC_9 => {
            let Some(secs) = parse_iso_ymd_hms(s, b'T') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_opt_var_frac(s, 9) else {
                return IsoModeResult::Invalid;
            };
            opt_to_iso_mode((pos == s.len()).then_some((secs, nanos)))
        }
        TS_FMT_ISO_T_VAR_FRAC_9_Z => {
            let Some(secs) = parse_iso_ymd_hms(s, b'T') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_opt_var_frac(s, 9) else {
                return IsoModeResult::Invalid;
            };
            apply_tz_suffix(s, pos, secs, nanos)
        }
        TS_FMT_ISO_SPACE_VAR_FRAC_9 => {
            let Some(secs) = parse_iso_ymd_hms(s, b' ') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_opt_var_frac(s, 9) else {
                return IsoModeResult::Invalid;
            };
            opt_to_iso_mode((pos == s.len()).then_some((secs, nanos)))
        }
        TS_FMT_ISO_SPACE_VAR_FRAC_9_Z => {
            let Some(secs) = parse_iso_ymd_hms(s, b' ') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_opt_var_frac(s, 9) else {
                return IsoModeResult::Invalid;
            };
            apply_tz_suffix(s, pos, secs, nanos)
        }
        TS_FMT_ISO_SPACE_MICROS_Z => {
            let Some(secs) = parse_iso_ymd_hms(s, b' ') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_exact_frac(s, 6) else {
                return IsoModeResult::Invalid;
            };
            apply_tz_suffix(s, pos, secs, nanos)
        }
        TS_FMT_ISO_SPACE_MICROS => {
            let Some(secs) = parse_iso_ymd_hms(s, b' ') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_exact_frac(s, 6) else {
                return IsoModeResult::Invalid;
            };
            opt_to_iso_mode((pos == s.len()).then_some((secs, nanos)))
        }
        TS_FMT_ISO_SPACE_NANOS_Z => {
            let Some(secs) = parse_iso_ymd_hms(s, b' ') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_exact_frac(s, 9) else {
                return IsoModeResult::Invalid;
            };
            apply_tz_suffix(s, pos, secs, nanos)
        }
        TS_FMT_ISO_SPACE_NANOS => {
            let Some(secs) = parse_iso_ymd_hms(s, b' ') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_exact_frac(s, 9) else {
                return IsoModeResult::Invalid;
            };
            opt_to_iso_mode((pos == s.len()).then_some((secs, nanos)))
        }
        TS_FMT_ISO_T_MICROS => {
            let Some(secs) = parse_iso_ymd_hms(s, b'T') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_exact_frac(s, 6) else {
                return IsoModeResult::Invalid;
            };
            opt_to_iso_mode((pos == s.len()).then_some((secs, nanos)))
        }
        TS_FMT_ISO_T_NANOS => {
            let Some(secs) = parse_iso_ymd_hms(s, b'T') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_exact_frac(s, 9) else {
                return IsoModeResult::Invalid;
            };
            opt_to_iso_mode((pos == s.len()).then_some((secs, nanos)))
        }
        TS_FMT_ISO_T_MILLIS => {
            let Some(secs) = parse_iso_ymd_hms(s, b'T') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_exact_frac(s, 3) else {
                return IsoModeResult::Invalid;
            };
            opt_to_iso_mode((pos == s.len()).then_some((secs, nanos)))
        }
        TS_FMT_ISO_SPACE_MILLIS => {
            let Some(secs) = parse_iso_ymd_hms(s, b' ') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_exact_frac(s, 3) else {
                return IsoModeResult::Invalid;
            };
            opt_to_iso_mode((pos == s.len()).then_some((secs, nanos)))
        }
        TS_FMT_ISO_SPACE_MILLIS_Z => {
            let Some(secs) = parse_iso_ymd_hms(s, b' ') else {
                return IsoModeResult::Invalid;
            };
            let Some((nanos, pos)) = parse_iso_exact_frac(s, 3) else {
                return IsoModeResult::Invalid;
            };
            apply_tz_suffix(s, pos, secs, nanos)
        }
        _ => opt_to_iso_mode(parse_iso8601_parts(s)),
    }
}

/// Parses a `TIMESTAMP` (microseconds) field in `COPY` mode according to `mode`.
#[inline(always)]
pub fn parse_timestamp_us_copy(s: &[u8], mode: u8) -> CsvResult<i64> {
    if s.is_empty() {
        return Ok(i64::MIN);
    }
    match mode {
        TS_FMT_ISO_FLEXIBLE => parse_timestamp_us(s),
        TS_FMT_RAW_INT64 => {
            // OtherToTimestampAdapter(LongAdapter) calls Numbers.parseLong without isNullKeyword.
            if is_null_keyword(s) {
                return Err(bad_value("TIMESTAMP", s));
            }
            parse_i64_copy(s).map_err(|_| bad_value("TIMESTAMP", s))
        }
        _ => match parse_iso8601_mode(s, mode) {
            IsoModeResult::Ok(secs, nanos) => {
                let us = (secs as i128) * 1_000_000 + ((nanos / 1_000) as i128);
                if us > i64::MIN as i128 && us <= i64::MAX as i128 {
                    return Ok(us as i64);
                }
                Err(bad_value("TIMESTAMP", s))
            }
            IsoModeResult::FallbackNamedTz => Err(CsvError::fallback(
                "named timezone requires legacy COPY parser",
            )),
            IsoModeResult::Invalid => Err(bad_value("TIMESTAMP", s)),
        },
    }
}

/// Parses a `TIMESTAMP_NS` (nanoseconds) field in `COPY` mode according to `mode`.
#[inline(always)]
pub fn parse_timestamp_ns_copy(s: &[u8], mode: u8) -> CsvResult<i64> {
    if s.is_empty() {
        return Ok(i64::MIN);
    }
    match mode {
        TS_FMT_ISO_FLEXIBLE => parse_timestamp_ns(s),
        TS_FMT_RAW_INT64 => {
            if is_null_keyword(s) {
                return Err(bad_value("TIMESTAMP_NS", s));
            }
            parse_i64_copy(s).map_err(|_| bad_value("TIMESTAMP_NS", s))
        }
        _ => match parse_iso8601_mode(s, mode) {
            IsoModeResult::Ok(secs, nanos) => {
                let ns = (secs as i128) * 1_000_000_000 + (nanos as i128);
                if ns > i64::MIN as i128 && ns <= i64::MAX as i128 {
                    return Ok(ns as i64);
                }
                Err(bad_value("TIMESTAMP_NS", s))
            }
            IsoModeResult::FallbackNamedTz => Err(CsvError::fallback(
                "named timezone requires legacy COPY parser",
            )),
            IsoModeResult::Invalid => Err(bad_value("TIMESTAMP_NS", s)),
        },
    }
}

/// Parses a `DATE` (milliseconds) field in `COPY` mode according to `mode`.
#[inline(always)]
pub fn parse_date_copy(s: &[u8], mode: u8) -> CsvResult<i64> {
    if s.is_empty() {
        return Ok(i64::MIN);
    }
    match mode {
        TS_FMT_ISO_FLEXIBLE => parse_date(s),
        TS_FMT_RAW_INT64 => {
            if is_null_keyword(s) {
                return Err(bad_value("DATE", s));
            }
            parse_i64_copy(s).map_err(|_| bad_value("DATE", s))
        }
        _ => match parse_iso8601_mode(s, mode) {
            IsoModeResult::Ok(secs, nanos) => {
                let ms = (secs as i128) * 1_000 + ((nanos / 1_000_000) as i128);
                if ms > i64::MIN as i128 && ms <= i64::MAX as i128 {
                    return Ok(ms as i64);
                }
                Err(bad_value("DATE", s))
            }
            IsoModeResult::FallbackNamedTz => Err(CsvError::fallback(
                "named timezone requires legacy COPY parser",
            )),
            IsoModeResult::Invalid => Err(bad_value("DATE", s)),
        },
    }
}

#[cfg(test)]
mod ymd_cache_tests {
    use super::*;

    #[test]
    fn ymd_prefix_cache_hits_rolls_over_and_rejects_invalid_and_nul_dates() {
        // NUL bytes must never falsely match the initial cache entry.
        assert!(parse_iso8601_parts(b"\0\0\0\0\0\0\0\0\0\0").is_none());
        assert!(parse_iso_ymd_hms(b"\0\0\0\0\0\0\0\0\0\0T00:00:00", b'T').is_none());

        // Seeded epoch date 1970-01-01.
        assert_eq!(parse_iso8601_parts(b"1970-01-01"), Some((0, 0)));
        assert_eq!(parse_iso8601_parts(b"1970-01-01T00:00:01"), Some((1, 0)));

        // Repeated date (cache hit), leap day, non-leap Feb 29 rejection, and pre-1970 date.
        let d_2024_02_29 = days_from_civil(2024, 2, 29) * 86_400;
        assert_eq!(
            parse_iso8601_parts(b"2024-02-29T00:00:00"),
            Some((d_2024_02_29, 0))
        );
        assert_eq!(
            parse_iso8601_parts(b"2024-02-29T23:59:59.123456"),
            Some((d_2024_02_29 + 86_399, 123_456_000))
        );
        assert_eq!(
            parse_iso_ymd_hms(b"2024-02-29 01:02:03", b' '),
            Some(d_2024_02_29 + 3723)
        );

        // Day rollover updates cache cleanly.
        let d_2024_03_01 = days_from_civil(2024, 3, 1) * 86_400;
        assert_eq!(
            parse_iso_ymd_hms(b"2024-03-01T00:00:00", b'T'),
            Some(d_2024_03_01)
        );
        assert_eq!(
            parse_iso8601_parts(b"2024-03-01T12:00:00"),
            Some((d_2024_03_01 + 43_200, 0))
        );

        // Invalid calendar dates must be rejected without poisoning the cache.
        assert!(parse_iso8601_parts(b"2023-02-29T00:00:00").is_none());
        assert!(parse_iso_ymd_hms(b"2024-04-31T00:00:00", b'T').is_none());
        assert!(parse_iso8601_parts(b"2024-13-01").is_none());
        assert!(parse_iso8601_parts(b"2024/03/01").is_none());

        // Pre-1970 date.
        let d_1969_12_31 = days_from_civil(1969, 12, 31) * 86_400;
        assert_eq!(d_1969_12_31, -86_400);
        assert_eq!(parse_iso8601_parts(b"1969-12-31T23:59:59"), Some((-1, 0)));
        assert_eq!(
            parse_iso_ymd_hms(b"1969-12-31T00:00:00", b'T'),
            Some(-86_400)
        );
    }
}
