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

const SEC_MILLIS: i64 = 1_000;
const SEC_MICROS: i64 = 1_000_000;
const SEC_NANOS: i64 = 1_000_000_000;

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

/// Cached formatted `YYYY-MM-DD<sep>HH:MM:SS.` prefix for a single UTC second
/// (and `YYYY-MM-DD<sep>` prefix for its UTC day).
///
/// Consecutive timestamps sharing the same UTC second hit `sec_base` with zero
/// divisions, copying the 20-byte `YYYY-MM-DD<sep>HH:MM:SS.` prefix directly and
/// formatting only sub-second digits.
#[derive(Copy, Clone)]
pub struct DayCache {
    day: i64,
    sec_base: i64,
    day_len: u8,
    sec_len: u8,
    buf: [u8; 32],
}

impl DayCache {
    #[inline(always)]
    pub const fn new() -> Self {
        Self {
            day: i64::MIN,
            sec_base: i64::MIN,
            day_len: 0,
            sec_len: 0,
            buf: [0u8; 32],
        }
    }

    /// Populates `self.buf[..day_len]` for `day` (days since 1970-01-01).
    ///
    /// Matches Java's `DateFormatCompiler` (`is_pad_year4`, `is_never_zero`) and
    /// `sep` (`b' '` for PG text, `b'T'` for ISO-8601).
    #[cold]
    #[inline(never)]
    fn refill_day(&mut self, day: i64, sep: u8, is_pad_year4: bool, is_never_zero: bool) {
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
        self.day_len = (at + 7) as u8;
        self.day = day;
    }

    /// Recomputes `HH:MM:SS.` (and the UTC day prefix if `day != self.day`), copies the full
    /// `YYYY-MM-DD<sep>HH:MM:SS.` prefix to `dst`, updates the second cache, and returns
    /// `(prefix_len, subsecond_units)`.
    ///
    /// # Safety
    /// `dst` has room for at least [`MAX_DATETIME_LEN`] writable bytes.
    #[cold]
    #[inline(never)]
    unsafe fn refill_second<const SEC_UNITS: i64>(
        &mut self,
        instant: i64,
        sep: u8,
        is_pad_year4: bool,
        is_never_zero: bool,
        dst: *mut u8,
    ) -> (usize, u32) {
        let (sec, frac) = if instant >= 0 {
            let s = instant / SEC_UNITS;
            (s, (instant - s * SEC_UNITS) as u32)
        } else {
            (
                instant.div_euclid(SEC_UNITS),
                instant.rem_euclid(SEC_UNITS) as u32,
            )
        };
        let (day, sec_of_day) = if sec >= 0 {
            let d = sec / 86_400;
            (d, (sec - d * 86_400) as u32)
        } else {
            (sec.div_euclid(86_400), sec.rem_euclid(86_400) as u32)
        };
        if self.day != day {
            self.refill_day(day, sep, is_pad_year4, is_never_zero);
        }
        let day_len = self.day_len as usize;
        // SAFETY: `day_len <= 18`, so `day_len + 9 <= 27 <= self.buf.len() (32)`.
        unsafe {
            write_hms_dot(self.buf.as_mut_ptr().add(day_len), sec_of_day);
        }
        let total_len = day_len + 9;
        // SAFETY: `dst` has >= MAX_DATETIME_LEN (40) writable bytes and `total_len <= 32`.
        unsafe {
            copy_nonoverlapping(self.buf.as_ptr(), dst, total_len);
        }
        if let Some(base) = sec.checked_mul(SEC_UNITS) {
            self.sec_base = base;
            self.sec_len = total_len as u8;
        } else {
            self.sec_len = 0;
        }
        (total_len, frac)
    }

    /// Writes `YYYY-MM-DD<sep>HH:MM:SS.` into `dst` and returns `(prefix_len, subsecond_units)`.
    ///
    /// On a same-second hit, performs zero divisions and copies the cached prefix directly.
    ///
    /// # Safety
    /// `dst` has room for at least [`MAX_DATETIME_LEN`] writable bytes.
    #[inline(always)]
    unsafe fn write_sec_prefix<const SEC_UNITS: i64>(
        &mut self,
        instant: i64,
        sep: u8,
        is_pad_year4: bool,
        is_never_zero: bool,
        dst: *mut u8,
    ) -> (usize, u32) {
        if self.sec_len != 0 && instant >= self.sec_base {
            let delta = instant.wrapping_sub(self.sec_base) as u64;
            if delta < SEC_UNITS as u64 {
                let len = self.sec_len as usize;
                // SAFETY: `dst` has >= MAX_DATETIME_LEN (40) bytes and `self.buf` has 32 bytes.
                // Standard 4-digit years (`len == 20`) copy a constant 20-byte chunk.
                unsafe {
                    if len == 20 {
                        copy_nonoverlapping(self.buf.as_ptr(), dst, 20);
                    } else {
                        copy_nonoverlapping(self.buf.as_ptr(), dst, len);
                    }
                }
                return (len, delta as u32);
            }
        }
        // SAFETY: forwarded to caller.
        unsafe { self.refill_second::<SEC_UNITS>(instant, sep, is_pad_year4, is_never_zero, dst) }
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
    // SAFETY: `dst` has >= MAX_DATETIME_LEN bytes.
    unsafe {
        let (p, frac) = cache.write_sec_prefix::<SEC_MICROS>(us, b' ', false, true, dst);
        write_d6(dst.add(p), frac);
        p + 6
    }
}

/// Formats nanosecond timestamp as PG text (truncated to microsecond precision):
/// `y-MM-dd HH:mm:ss.SSSUUU`.
///
/// # Safety
/// `dst` has room for at least [`MAX_DATETIME_LEN`] writable bytes.
#[inline(always)]
pub unsafe fn write_pg_timestamp_nano(ns: i64, cache: &mut DayCache, dst: *mut u8) -> usize {
    // SAFETY: `dst` has >= MAX_DATETIME_LEN bytes.
    unsafe {
        let (p, nanos) = cache.write_sec_prefix::<SEC_NANOS>(ns, b' ', false, true, dst);
        write_d6(dst.add(p), nanos / 1_000);
        p + 6
    }
}

/// Formats millisecond DATE as PG text: `y-MM-dd HH:mm:ss.SSS`.
///
/// # Safety
/// `dst` has room for at least [`MAX_DATETIME_LEN`] writable bytes.
#[inline(always)]
pub unsafe fn write_pg_date(ms: i64, cache: &mut DayCache, dst: *mut u8) -> usize {
    // SAFETY: `dst` has >= MAX_DATETIME_LEN bytes.
    unsafe {
        let (p, frac) = cache.write_sec_prefix::<SEC_MILLIS>(ms, b' ', false, false, dst);
        write_d3(dst.add(p), frac);
        p + 3
    }
}

/// Formats microsecond timestamp as ISO-8601 UTC: `yyyy-MM-ddTHH:mm:ss.SSSUUUZ`.
///
/// # Safety
/// `dst` has room for at least [`MAX_DATETIME_LEN`] writable bytes.
#[inline(always)]
pub unsafe fn write_iso_timestamp_micro(us: i64, cache: &mut DayCache, dst: *mut u8) -> usize {
    // SAFETY: `dst` has >= MAX_DATETIME_LEN bytes.
    unsafe {
        let (p, frac) = cache.write_sec_prefix::<SEC_MICROS>(us, b'T', true, true, dst);
        write_d6(dst.add(p), frac);
        *dst.add(p + 6) = b'Z';
        p + 7
    }
}

/// Formats nanosecond timestamp as ISO-8601 UTC: `yyyy-MM-ddTHH:mm:ss.SSSUUUNNNZ`.
///
/// # Safety
/// `dst` has room for at least [`MAX_DATETIME_LEN`] writable bytes.
#[inline(always)]
pub unsafe fn write_iso_timestamp_nano(ns: i64, cache: &mut DayCache, dst: *mut u8) -> usize {
    // SAFETY: `dst` has >= MAX_DATETIME_LEN bytes.
    unsafe {
        let (p, nanos) = cache.write_sec_prefix::<SEC_NANOS>(ns, b'T', true, true, dst);
        let us = nanos / 1_000;
        let ns_rem = nanos - us * 1_000;
        write_d6(dst.add(p), us);
        write_d3(dst.add(p + 6), ns_rem);
        *dst.add(p + 9) = b'Z';
        p + 10
    }
}

/// Formats millisecond DATE as ISO-8601 UTC: `yyyy-MM-ddTHH:mm:ss.SSSZ`.
///
/// # Safety
/// `dst` has room for at least [`MAX_DATETIME_LEN`] writable bytes.
#[inline(always)]
pub unsafe fn write_iso_date(ms: i64, cache: &mut DayCache, dst: *mut u8) -> usize {
    // SAFETY: `dst` has >= MAX_DATETIME_LEN bytes.
    unsafe {
        let (p, frac) = cache.write_sec_prefix::<SEC_MILLIS>(ms, b'T', true, true, dst);
        write_d3(dst.add(p), frac);
        *dst.add(p + 3) = b'Z';
        p + 4
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fmt_with(
        f: unsafe fn(i64, &mut DayCache, *mut u8) -> usize,
        v: i64,
        cache: &mut DayCache,
    ) -> String {
        let mut buf = [0u8; MAX_DATETIME_LEN];
        // SAFETY: `buf` has `MAX_DATETIME_LEN` writable bytes.
        let n = unsafe { f(v, cache, buf.as_mut_ptr()) };
        String::from_utf8(buf[..n].to_vec()).unwrap()
    }

    #[test]
    fn second_cache_matches_uncached_across_hits_misses_and_extremes() {
        let micro_seq: &[i64] = &[
            1_704_067_200_000_000,                // 2024-01-01 00:00:00.000000
            1_704_067_200_123_456,                // same second hit
            1_704_067_200_999_999,                // same second end hit
            1_704_067_201_000_000,                // next second same day
            1_704_067_201_000_001,                // same second hit
            1_704_067_200_500_000,                // backward to previous second
            1_704_153_600_000_042,                // next day
            0,                                    // epoch
            999_999,                              // same second hit at epoch
            -1,                                   // 1969-12-31 23:59:59.999999
            -500_000,                             // same negative second hit
            -1_000_000,                           // same negative second start hit
            -1_000_001,                           // previous negative second
            -719_528 * 86_400_000_000,            // year 0
            (-719_528 * 86_400_000_000) + 42,     // same year-0 second hit (len != 20)
            (-719_528 - 365) * 86_400_000_000,    // year -1
            2_932_897 * 86_400_000_000,           // year 10000
            2_932_897 * 86_400_000_000 + 777_777, // same year-10000 second hit (len != 20)
            i64::MAX,                             // extreme max
            i64::MIN + 1, // extreme min right after max (must never false-hit!)
            i64::MIN + 2, // consecutive extreme min
        ];
        for f in [write_pg_timestamp_micro, write_iso_timestamp_micro] {
            let mut cached = DayCache::new();
            for &v in micro_seq {
                let mut fresh = DayCache::new();
                assert_eq!(
                    fmt_with(f, v, &mut cached),
                    fmt_with(f, v, &mut fresh),
                    "v={v}"
                );
            }
        }

        let nano_seq: &[i64] = &[
            1_704_067_200_000_000_000,
            1_704_067_200_123_456_789,
            1_704_067_200_999_999_999,
            1_704_067_201_000_000_001,
            -1,
            -500,
            -999_999_999,
            -1_000_000_000,
            -1_000_000_001,
            i64::MAX,
            i64::MIN + 1,
            i64::MIN + 123_456,
        ];
        for f in [write_pg_timestamp_nano, write_iso_timestamp_nano] {
            let mut cached = DayCache::new();
            for &v in nano_seq {
                let mut fresh = DayCache::new();
                assert_eq!(
                    fmt_with(f, v, &mut cached),
                    fmt_with(f, v, &mut fresh),
                    "v={v}"
                );
            }
        }

        let date_seq: &[i64] = &[
            1_704_067_200_000,
            1_704_067_200_123,
            1_704_067_200_999,
            1_704_067_201_000,
            0,
            -1,
            -1_000,
            -1_001,
            -719_528 * 86_400_000,
            -719_528 * 86_400_000 + 555,
            i64::MAX,
            i64::MIN + 1,
        ];
        for f in [write_pg_date, write_iso_date] {
            let mut cached = DayCache::new();
            for &v in date_seq {
                let mut fresh = DayCache::new();
                assert_eq!(
                    fmt_with(f, v, &mut cached),
                    fmt_with(f, v, &mut fresh),
                    "v={v}"
                );
            }
        }
    }
}
