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

//! Fast UTC date and timestamp formatting with per-column day prefix caching.
//!
//! Each formatter reproduces QuestDB's `MicrosFormatUtils`, `NanosFormatUtils`,
//! and `DateFormatUtils` output byte for byte, including pre-1970 dates, year 0,
//! negative years, and years beyond 9999.

use crate::kernel::expr::ops::text::format::integer;
use std::ptr::copy_nonoverlapping;

const DAY_MILLIS: i64 = 86_400_000;
const DAY_MICROS: i64 = 86_400_000_000;
const DAY_NANOS: i64 = 86_400_000_000_000;

/// Maximum bytes written by any timestamp or date format (negative 7-digit year + time + Z).
pub const MAX_DATETIME_LEN: usize = 40;

/// Two-digit ASCII lookup table for `00..=99`.
pub(crate) static DIGIT_PAIRS: [u8; 200] = {
    let mut table = [0u8; 200];
    let mut i = 0;
    while i < 100 {
        table[2 * i] = b'0' + (i / 10) as u8;
        table[2 * i + 1] = b'0' + (i % 10) as u8;
        i += 1;
    }
    table
};

/// Cached formatted `YYYY-MM-DD<sep>` prefix for a single UTC day.
#[derive(Copy, Clone)]
pub struct DayCache {
    day: i64,
    len: u8,
    buf: [u8; 24],
}

impl DayCache {
    #[inline(always)]
    pub const fn new() -> Self {
        Self { day: i64::MIN, len: 0, buf: [0u8; 24] }
    }

    /// Populates `self` for `day` (days since 1970-01-01) if `day != self.day`.
    ///
    /// Matches Java's `DateFormatCompiler` (`is_pad_year4`, `is_never_zero`) and
    /// `sep` (`b' '` for PG text, `b'T'` for ISO-8601).
    #[cold]
    #[inline(never)]
    fn refill(&mut self, day: i64, sep: u8, is_pad_year4: bool, is_never_zero: bool) {
        let (year, month, dom) = civil_from_days(day);
        let mut at = 0usize;
        if (1000..=9999).contains(&year) {
            let y = year as usize;
            let hi = y / 100;
            let lo = y - hi * 100;
            self.buf[0] = DIGIT_PAIRS[2 * hi];
            self.buf[1] = DIGIT_PAIRS[2 * hi + 1];
            self.buf[2] = DIGIT_PAIRS[2 * lo];
            self.buf[3] = DIGIT_PAIRS[2 * lo + 1];
            at = 4;
        } else {
            if is_pad_year4 {
                let abs = year.unsigned_abs();
                if abs < 10 {
                    self.buf[at] = b'0';
                    self.buf[at + 1] = b'0';
                    self.buf[at + 2] = b'0';
                    at += 3;
                } else if abs < 100 {
                    self.buf[at] = b'0';
                    self.buf[at + 1] = b'0';
                    at += 2;
                } else if abs < 1000 {
                    self.buf[at] = b'0';
                    at += 1;
                }
            }
            let printed = if is_never_zero && year == 0 { 1 } else { year };
            let text = integer(printed as i64);
            let bytes = text.as_bytes();
            self.buf[at..at + bytes.len()].copy_from_slice(bytes);
            at += bytes.len();
        }
        let m = month as usize;
        let d = dom as usize;
        self.buf[at] = b'-';
        self.buf[at + 1] = DIGIT_PAIRS[2 * m];
        self.buf[at + 2] = DIGIT_PAIRS[2 * m + 1];
        self.buf[at + 3] = b'-';
        self.buf[at + 4] = DIGIT_PAIRS[2 * d];
        self.buf[at + 5] = DIGIT_PAIRS[2 * d + 1];
        self.buf[at + 6] = sep;
        self.len = (at + 7) as u8;
        self.day = day;
    }

    /// Writes the cached `YYYY-MM-DD<sep>` prefix to `dst` and returns bytes written.
    ///
    /// # Safety
    /// `dst` has room for at least 24 writable bytes.
    #[inline(always)]
    unsafe fn write_prefix(
        &mut self,
        day: i64,
        sep: u8,
        is_pad_year4: bool,
        is_never_zero: bool,
        dst: *mut u8,
    ) -> usize {
        if self.day != day {
            self.refill(day, sep, is_pad_year4, is_never_zero);
        }
        let len = self.len as usize;
        // SAFETY: `dst` has >= 24 bytes (caller) and `self.buf` has 24 bytes.
        // Fast path for standard 4-digit years (`len == 11`) copies a fixed 16-byte chunk.
        unsafe {
            if len == 11 {
                copy_nonoverlapping(self.buf.as_ptr(), dst, 16);
            } else {
                copy_nonoverlapping(self.buf.as_ptr(), dst, len);
            }
        }
        len
    }
}

/// Converts days since 1970-01-01 to proleptic Gregorian `(year, month 1..=12, day 1..=31)`.
#[inline(always)]
fn civil_from_days(day: i64) -> (i32, i32, i32) {
    let shifted = day + 719_468;
    let era = shifted.div_euclid(146_097);
    let of_era = shifted.rem_euclid(146_097) as i32;
    let year_of_era = (of_era - of_era / 1_460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let mp = (5 * of_year + 2) / 153;
    let dom = of_year - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = (era * 400) as i32 + year_of_era + (month <= 2) as i32;
    (year, month, dom)
}

#[inline(always)]
fn split_day(instant: i64, day_units: i64) -> (i64, u64) {
    if instant >= 0 {
        let day = instant / day_units;
        let rem = (instant - day * day_units) as u64;
        (day, rem)
    } else {
        (
            instant.div_euclid(day_units),
            instant.rem_euclid(day_units) as u64,
        )
    }
}

/// Writes two ASCII digits for `v < 100` to `dst`.
///
/// # Safety
/// `dst` has room for 2 writable bytes and `v < 100`.
#[inline(always)]
pub(crate) unsafe fn put_d2(dst: *mut u8, v: usize) {
    debug_assert!(v < 100);
    let pair = DIGIT_PAIRS.as_ptr().add(2 * v);
    // SAFETY: `pair` points to 2 bytes inside `DIGIT_PAIRS`, `dst` has >= 2 bytes.
    unsafe {
        copy_nonoverlapping(pair, dst, 2);
    }
}

/// Writes `HH:MM:SS.` (9 bytes) for `secs < 86_400` to `dst`.
///
/// # Safety
/// `dst` has room for 9 writable bytes.
#[inline(always)]
unsafe fn write_hms_dot(dst: *mut u8, secs: u32) {
    let hh = (secs / 3600) as usize;
    let rem = secs - (hh as u32) * 3600;
    let mm = (rem / 60) as usize;
    let ss = (rem - (mm as u32) * 60) as usize;
    // SAFETY: caller guarantees >= 9 writable bytes; `hh < 24`, `mm < 60`, `ss < 60`.
    unsafe {
        put_d2(dst, hh);
        *dst.add(2) = b':';
        put_d2(dst.add(3), mm);
        *dst.add(5) = b':';
        put_d2(dst.add(6), ss);
        *dst.add(8) = b'.';
    }
}

/// Writes 3 zero-padded digits (`000..=999`) to `dst`.
///
/// # Safety
/// `dst` has room for 3 writable bytes and `v < 1000`.
#[inline(always)]
unsafe fn write_d3(dst: *mut u8, v: u32) {
    let hi = (v / 100) as u8;
    let lo = (v - (hi as u32) * 100) as usize;
    // SAFETY: caller guarantees >= 3 bytes; `hi < 10`, `lo < 100`.
    unsafe {
        *dst = b'0' + hi;
        put_d2(dst.add(1), lo);
    }
}

/// Writes 6 zero-padded digits (`000000..=999999`) to `dst` using branchless SWAR arithmetic.
///
/// # Safety
/// `dst` has room for 8 writable bytes (writes 6 digits via a 4-byte + 2-byte unaligned store)
/// and `v < 1_000_000`.
#[inline(always)]
unsafe fn write_d6(dst: *mut u8, v: u32) {
    // SWAR 8-digit conversion into ASCII, shifted right by 2 bytes (dropping leading "00").
    let val = v as u64;
    let hi4 = val / 10_000;
    let lo4 = val - hi4 * 10_000;
    let halves = hi4 | (lo4 << 32);
    let hundreds = ((halves * 10_486) >> 20) & 0x0000_007F_0000_007F;
    let pairs = hundreds | ((halves - hundreds * 100) << 16);
    let tens = ((pairs * 103) >> 10) & 0x000F_000F_000F_000F;
    let ascii = (tens | ((pairs - tens * 10) << 8)) | u64::from_le_bytes([b'0'; 8]);
    let six = ascii >> 16;
    // SAFETY: caller guarantees >= 6 writable bytes inside `MAX_DATETIME_LEN`.
    unsafe {
        (dst as *mut u32).write_unaligned(six as u32);
        (dst.add(4) as *mut u16).write_unaligned((six >> 32) as u16);
    }
}

/// Formats microsecond timestamp as PG text: `y-MM-dd HH:mm:ss.SSSUUU`.
///
/// # Safety
/// `dst` has room for at least [`MAX_DATETIME_LEN`] writable bytes.
#[inline(always)]
pub unsafe fn write_pg_timestamp_micro(us: i64, cache: &mut DayCache, dst: *mut u8) -> usize {
    let (day, rem) = split_day(us, DAY_MICROS);
    // SAFETY: `dst` has >= MAX_DATETIME_LEN bytes.
    unsafe {
        let p = cache.write_prefix(day, b' ', false, true, dst);
        let secs = (rem / 1_000_000) as u32;
        let frac = (rem - (secs as u64) * 1_000_000) as u32;
        write_hms_dot(dst.add(p), secs);
        write_d6(dst.add(p + 9), frac);
        p + 15
    }
}

/// Formats nanosecond timestamp as PG text (truncated to microsecond precision):
/// `y-MM-dd HH:mm:ss.SSSUUU`.
///
/// # Safety
/// `dst` has room for at least [`MAX_DATETIME_LEN`] writable bytes.
#[inline(always)]
pub unsafe fn write_pg_timestamp_nano(ns: i64, cache: &mut DayCache, dst: *mut u8) -> usize {
    let (day, rem) = split_day(ns, DAY_NANOS);
    // SAFETY: `dst` has >= MAX_DATETIME_LEN bytes.
    unsafe {
        let p = cache.write_prefix(day, b' ', false, true, dst);
        let secs = (rem / 1_000_000_000) as u32;
        let nanos = (rem - (secs as u64) * 1_000_000_000) as u32;
        write_hms_dot(dst.add(p), secs);
        write_d6(dst.add(p + 9), nanos / 1_000);
        p + 15
    }
}

/// Formats millisecond DATE as PG text: `y-MM-dd HH:mm:ss.SSS`.
///
/// # Safety
/// `dst` has room for at least [`MAX_DATETIME_LEN`] writable bytes.
#[inline(always)]
pub unsafe fn write_pg_date(ms: i64, cache: &mut DayCache, dst: *mut u8) -> usize {
    let (day, rem) = split_day(ms, DAY_MILLIS);
    // SAFETY: `dst` has >= MAX_DATETIME_LEN bytes.
    unsafe {
        let p = cache.write_prefix(day, b' ', false, false, dst);
        let secs = (rem / 1_000) as u32;
        let frac = (rem - (secs as u64) * 1_000) as u32;
        write_hms_dot(dst.add(p), secs);
        write_d3(dst.add(p + 9), frac);
        p + 12
    }
}

/// Formats microsecond timestamp as ISO-8601 UTC: `yyyy-MM-ddTHH:mm:ss.SSSUUUZ`.
///
/// # Safety
/// `dst` has room for at least [`MAX_DATETIME_LEN`] writable bytes.
#[inline(always)]
pub unsafe fn write_iso_timestamp_micro(us: i64, cache: &mut DayCache, dst: *mut u8) -> usize {
    let (day, rem) = split_day(us, DAY_MICROS);
    // SAFETY: `dst` has >= MAX_DATETIME_LEN bytes.
    unsafe {
        let p = cache.write_prefix(day, b'T', true, true, dst);
        let secs = (rem / 1_000_000) as u32;
        let frac = (rem - (secs as u64) * 1_000_000) as u32;
        write_hms_dot(dst.add(p), secs);
        write_d6(dst.add(p + 9), frac);
        *dst.add(p + 15) = b'Z';
        p + 16
    }
}

/// Formats nanosecond timestamp as ISO-8601 UTC: `yyyy-MM-ddTHH:mm:ss.SSSUUUNNNZ`.
///
/// # Safety
/// `dst` has room for at least [`MAX_DATETIME_LEN`] writable bytes.
#[inline(always)]
pub unsafe fn write_iso_timestamp_nano(ns: i64, cache: &mut DayCache, dst: *mut u8) -> usize {
    let (day, rem) = split_day(ns, DAY_NANOS);
    // SAFETY: `dst` has >= MAX_DATETIME_LEN bytes.
    unsafe {
        let p = cache.write_prefix(day, b'T', true, true, dst);
        let secs = (rem / 1_000_000_000) as u32;
        let nanos = (rem - (secs as u64) * 1_000_000_000) as u32;
        let us = nanos / 1_000;
        let ns_rem = nanos - us * 1_000;
        write_hms_dot(dst.add(p), secs);
        write_d6(dst.add(p + 9), us);
        write_d3(dst.add(p + 15), ns_rem);
        *dst.add(p + 18) = b'Z';
        p + 19
    }
}

/// Formats millisecond DATE as ISO-8601 UTC: `yyyy-MM-ddTHH:mm:ss.SSSZ`.
///
/// # Safety
/// `dst` has room for at least [`MAX_DATETIME_LEN`] writable bytes.
#[inline(always)]
pub unsafe fn write_iso_date(ms: i64, cache: &mut DayCache, dst: *mut u8) -> usize {
    let (day, rem) = split_day(ms, DAY_MILLIS);
    // SAFETY: `dst` has >= MAX_DATETIME_LEN bytes.
    unsafe {
        let p = cache.write_prefix(day, b'T', true, true, dst);
        let secs = (rem / 1_000) as u32;
        let frac = (rem - (secs as u64) * 1_000) as u32;
        write_hms_dot(dst.add(p), secs);
        write_d3(dst.add(p + 9), frac);
        *dst.add(p + 12) = b'Z';
        p + 13
    }
}
