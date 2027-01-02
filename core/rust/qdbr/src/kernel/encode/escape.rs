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

//! SIMD-accelerated UTF-8/UTF-16 copying and JSON/CSV escaping.
//!
//! Every hot function is `#[inline(always)]` and parameterized on `I: Simd` so
//! x86-64 AVX2 and AVX-512 tiers compile every vector scan with VEX/EVEX
//! instructions and never drop back to baseline SSE2.

use crate::kernel::encode::values::BufWriter;
use crate::kernel::simd::Simd as Isa;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdUint;
use std::simd::{u16x16, u16x32, u16x8, u8x16, u8x32, u8x64, u8x8, Simd};

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

/// Writes a single JSON control-character escape (`c < 0x20`), matching
/// `CharSink.escapeJsonStrChar(char)`.
#[inline(always)]
pub fn write_json_ctrl(c: u8, out: &mut BufWriter) -> bool {
    match c {
        0x08 => out.push_bytes(b"\\b"),
        0x0C => out.push_bytes(b"\\f"),
        0x0A => out.push_bytes(b"\\n"),
        0x0D => out.push_bytes(b"\\r"),
        0x09 => out.push_bytes(b"\\t"),
        _ => {
            let seq = [
                b'\\',
                b'u',
                b'0',
                b'0',
                b'0' + (c >> 4),
                HEX_LOWER[(c & 0x0F) as usize],
            ];
            out.push_bytes(&seq)
        }
    }
}

/// Encodes one Java `char` (UTF-16 code unit) to UTF-8 matching `Utf8Sink.put(char)`:
/// surrogates emit `'?'`.
#[inline(always)]
pub fn write_char_utf8(c: u16, out: &mut BufWriter) -> bool {
    if c < 0x80 {
        out.push_byte(c as u8)
    } else if c < 0x800 {
        let bytes = [0xC0 | (c >> 6) as u8, 0x80 | (c & 0x3F) as u8];
        out.push_bytes(&bytes)
    } else if (0xD800..=0xDFFF).contains(&c) {
        out.push_byte(b'?')
    } else {
        let bytes = [
            0xE0 | (c >> 12) as u8,
            0x80 | ((c >> 6) & 0x3F) as u8,
            0x80 | (c & 0x3F) as u8,
        ];
        out.push_bytes(&bytes)
    }
}

/// Writes a single non-ASCII UTF-16 code unit (or surrogate pair) to `out`, matching
/// `Utf8s.encodeUtf16Char`, and returns the updated index `i` (after consuming any trail surrogate).
#[inline(always)]
fn write_utf16_non_ascii(
    units: &[[u8; 2]],
    mut i: usize,
    c: u16,
    out: &mut BufWriter,
) -> Option<usize> {
    if c < 0x800 {
        let bytes = [0xC0 | (c >> 6) as u8, 0x80 | (c & 0x3F) as u8];
        return out.push_bytes(&bytes).then_some(i);
    }
    if !(0xD800..=0xDFFF).contains(&c) {
        let bytes = [
            0xE0 | (c >> 12) as u8,
            0x80 | ((c >> 6) & 0x3F) as u8,
            0x80 | (c & 0x3F) as u8,
        ];
        return out.push_bytes(&bytes).then_some(i);
    }
    // Surrogate handling matches `Utf8s.encodeUtf16Char`:
    // valid high+low pair encodes as 4-byte UTF-8, lone surrogate emits '?'.
    if c <= 0xDBFF && i < units.len() {
        let low = u16::from_le_bytes(units[i]);
        if (0xDC00..=0xDFFF).contains(&low) {
            i += 1;
            let cp = 0x10000u32 + (((c as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
            let bytes = [
                0xF0 | (cp >> 18) as u8,
                0x80 | ((cp >> 12) & 0x3F) as u8,
                0x80 | ((cp >> 6) & 0x3F) as u8,
                0x80 | (cp & 0x3F) as u8,
            ];
            return out.push_bytes(&bytes).then_some(i);
        }
    }
    out.push_byte(b'?').then_some(i)
}

/// Scans `src` for the first byte needing JSON escaping (`< 0x20`, `"` or `\`) or
/// CSV UTF-8 escaping (same except `0x00` is NOT escaped in `escapeCsvStr(Utf8Sequence)`).
///
/// Uses full-width SIMD on every tier: 64B (AVX-512), 32B (AVX2), 16B (NEON/SSE2),
/// plus an overlapping 2x8B SIMD fast path for 8..15-byte strings.
#[inline(always)]
fn find_escape_utf8<I: Isa, const ESCAPE_NUL: bool>(simd: I, src: &[u8]) -> usize {
    let len = src.len();
    // Fast 2-vector overlapping SIMD path for 8..15-byte strings (zero loop iterations).
    if (8..16).contains(&len) {
        let v0 = u8x8::from_slice(&src[..8]);
        let v1 = u8x8::from_slice(&src[len - 8..]);
        let m0 = needs_escape_mask::<8, ESCAPE_NUL>(v0);
        let m1 = needs_escape_mask::<8, ESCAPE_NUL>(v1);
        if !(m0 | m1).any() {
            return len;
        }
        let b0 = m0.to_bitmask();
        if b0 != 0 {
            return b0.trailing_zeros() as usize;
        }
        return (len - 8) + m1.to_bitmask().trailing_zeros() as usize;
    }

    let mut i = 0usize;
    if I::HAS_WIDE_BYTES {
        while i + 64 <= len {
            let chunk = u8x64::from_slice(&src[i..i + 64]);
            let mask = needs_escape_mask::<64, ESCAPE_NUL>(chunk);
            let bits = simd.places(mask);
            if bits != 0 {
                return i + bits.trailing_zeros() as usize;
            }
            i += 64;
        }
    }
    if I::HAS_WIDE_BYTES || (cfg!(target_arch = "x86_64") && I::HAS_SHUFFLE) {
        while i + 32 <= len {
            let chunk = u8x32::from_slice(&src[i..i + 32]);
            let mask = needs_escape_mask::<32, ESCAPE_NUL>(chunk);
            let bits = simd.places(mask);
            if bits != 0 {
                return i + bits.trailing_zeros() as usize;
            }
            i += 32;
        }
    }
    while i + 16 <= len {
        let chunk = u8x16::from_slice(&src[i..i + 16]);
        let mask = needs_escape_mask::<16, ESCAPE_NUL>(chunk);
        let bits = simd.places(mask);
        if bits != 0 {
            return i + bits.trailing_zeros() as usize;
        }
        i += 16;
    }
    if i + 8 <= len {
        let chunk = u8x8::from_slice(&src[i..i + 8]);
        let mask = needs_escape_mask::<8, ESCAPE_NUL>(chunk);
        let bits = mask.to_bitmask();
        if bits != 0 {
            return i + bits.trailing_zeros() as usize;
        }
        i += 8;
    }
    while i < len {
        let b = src[i];
        let is_ctrl = if ESCAPE_NUL {
            b < 0x20
        } else {
            b > 0 && b < 0x20
        };
        if is_ctrl || b == b'"' || b == b'\\' {
            return i;
        }
        i += 1;
    }
    len
}

#[inline(always)]
fn needs_escape_mask<const N: usize, const ESCAPE_NUL: bool>(
    v: Simd<u8, N>,
) -> std::simd::Mask<i8, N> {
    let ctrl = if ESCAPE_NUL {
        v.simd_lt(Simd::splat(0x20))
    } else {
        v.simd_gt(Simd::splat(0)) & v.simd_lt(Simd::splat(0x20))
    };
    ctrl | v.simd_eq(Simd::splat(b'"')) | v.simd_eq(Simd::splat(b'\\'))
}

/// Writes UTF-8 bytes escaped as a JSON string body (without outer quotes).
#[inline(always)]
pub fn write_json_utf8<I: Isa>(simd: I, src: &[u8], out: &mut BufWriter) -> bool {
    let mut pos = 0usize;
    let len = src.len();
    while pos < len {
        let run = find_escape_utf8::<I, true>(simd, &src[pos..]);
        if run > 0 && !out.push_bytes(&src[pos..pos + run]) {
            return false;
        }
        pos += run;
        if pos >= len {
            break;
        }
        let b = src[pos];
        pos += 1;
        let ok = if b < 0x20 {
            write_json_ctrl(b, out)
        } else {
            // `b` is '"' or '\\'.
            out.push_bytes(&[b'\\', b])
        };
        if !ok {
            return false;
        }
    }
    true
}

/// Writes UTF-8 bytes escaped as a CSV string body (without outer quotes), matching
/// `Utf8Sink.escapeCsvStr(Utf8Sequence)` byte for byte.
#[inline(always)]
pub fn write_csv_utf8<I: Isa>(simd: I, src: &[u8], out: &mut BufWriter) -> bool {
    let mut pos = 0usize;
    let len = src.len();
    while pos < len {
        let run = find_escape_utf8::<I, false>(simd, &src[pos..]);
        if run > 0 && !out.push_bytes(&src[pos..pos + run]) {
            return false;
        }
        pos += run;
        if pos >= len {
            break;
        }
        let b = src[pos];
        pos += 1;
        let ok = if b < 0x20 {
            write_json_ctrl(b, out)
        } else if b == b'"' {
            out.push_bytes(b"\"\"")
        } else {
            out.push_bytes(b"\\\\")
        };
        if !ok {
            return false;
        }
    }
    true
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum RunStop {
    /// Consumed all full `N`-unit SIMD chunks; `< N` units remain.
    Done,
    /// Copied any safe ASCII prefix and stopped with `*i` pointing at the first non-ASCII/escape unit.
    HitBad,
    /// Output buffer filled before completing the copy.
    BufferFull,
}

/// Vectorized UTF-16 ASCII narrowing loop over `N` code units per step (`u16x32` AVX-512
/// `vpmovwb`, `u16x16` AVX2 `vpackuswb`, `u16x8` NEON `uzp1`/`xtn`).
///
/// Advances `*i` while chunks contain only safe ASCII characters, and copies any safe ASCII
/// prefix before the first non-ASCII/escape lane when a chunk hits one.
#[inline(always)]
fn copy_utf16_ascii_run<const N: usize, const CHECK_ESCAPE: bool>(
    units: &[[u8; 2]],
    i: &mut usize,
    out: &mut BufWriter,
) -> RunStop {
    let len = units.len();
    while *i + N <= len {
        // SAFETY: QuestDB targets little-endian only (enforced in `kernel::simd`);
        // `*i + N <= len` guarantees `N * 2` readable bytes.
        let v: Simd<u16, N> =
            unsafe { (units.as_ptr().add(*i) as *const Simd<u16, N>).read_unaligned() };
        let bad = if CHECK_ESCAPE {
            v.simd_lt(Simd::splat(0x20))
                | v.simd_ge(Simd::splat(0x80))
                | v.simd_eq(Simd::splat(b'"' as u16))
                | v.simd_eq(Simd::splat(b'\\' as u16))
        } else {
            v.simd_ge(Simd::splat(0x80))
        };
        if bad.any() {
            let prefix = bad.to_bitmask().trailing_zeros() as usize;
            if prefix > 0 {
                let narrowed: Simd<u8, N> = v.cast::<u8>();
                if let Some(dst) = out.reserve(N) {
                    // SAFETY: `dst` has `N >= prefix` writable bytes.
                    unsafe {
                        (dst as *mut Simd<u8, N>).write_unaligned(narrowed);
                    }
                    out.advance(prefix);
                } else {
                    let bytes = narrowed.to_array();
                    if !out.push_bytes(&bytes[..prefix]) {
                        return RunStop::BufferFull;
                    }
                }
                *i += prefix;
            }
            return RunStop::HitBad;
        }
        let narrowed: Simd<u8, N> = v.cast::<u8>();
        let Some(dst) = out.reserve(N) else {
            return RunStop::BufferFull;
        };
        // SAFETY: `dst` has `N` writable bytes.
        unsafe {
            (dst as *mut Simd<u8, N>).write_unaligned(narrowed);
        }
        out.advance(N);
        *i += N;
    }
    RunStop::Done
}

/// Copies a full-width SIMD run of safe ASCII UTF-16 code units, matching the tier's register width.
#[inline(always)]
fn copy_utf16_ascii_tiered<I: Isa, const CHECK_ESCAPE: bool>(
    _simd: I,
    units: &[[u8; 2]],
    i: &mut usize,
    out: &mut BufWriter,
) -> bool {
    if I::HAS_WIDE_BYTES {
        match copy_utf16_ascii_run::<32, CHECK_ESCAPE>(units, i, out) {
            RunStop::Done => {}
            RunStop::HitBad => return true,
            RunStop::BufferFull => return false,
        }
    }
    if I::HAS_WIDE_BYTES || (cfg!(target_arch = "x86_64") && I::HAS_SHUFFLE) {
        match copy_utf16_ascii_run::<16, CHECK_ESCAPE>(units, i, out) {
            RunStop::Done => {}
            RunStop::HitBad => return true,
            RunStop::BufferFull => return false,
        }
    }
    copy_utf16_ascii_run::<8, CHECK_ESCAPE>(units, i, out) != RunStop::BufferFull
}

/// Writes UTF-16 code units as raw UTF-8 (for PG text/binary STRING and SYMBOL).
#[inline(always)]
pub fn write_utf16_raw<I: Isa>(simd: I, units: &[[u8; 2]], out: &mut BufWriter) -> bool {
    let mut i = 0usize;
    let len = units.len();
    // Silence unused type aliases on tiers that pick narrower widths.
    let _ = (u16x8::LEN, u16x16::LEN, u16x32::LEN);
    while i < len {
        if !copy_utf16_ascii_tiered::<I, false>(simd, units, &mut i, out) {
            return false;
        }
        if i >= len {
            break;
        }
        let c = u16::from_le_bytes(units[i]);
        i += 1;
        if c < 0x80 {
            if !out.push_byte(c as u8) {
                return false;
            }
        } else {
            let Some(next) = write_utf16_non_ascii(units, i, c, out) else {
                return false;
            };
            i = next;
        }
    }
    true
}

/// Writes UTF-16 code units as JSON-escaped UTF-8 (without outer quotes).
#[inline(always)]
pub fn write_json_utf16<I: Isa>(simd: I, units: &[[u8; 2]], out: &mut BufWriter) -> bool {
    let mut i = 0usize;
    let len = units.len();
    while i < len {
        if !copy_utf16_ascii_tiered::<I, true>(simd, units, &mut i, out) {
            return false;
        }
        if i >= len {
            break;
        }
        let c = u16::from_le_bytes(units[i]);
        i += 1;
        if c < 0x20 {
            if !write_json_ctrl(c as u8, out) {
                return false;
            }
        } else if c < 0x80 {
            let b = c as u8;
            let ok = if b == b'"' || b == b'\\' {
                out.push_bytes(&[b'\\', b])
            } else {
                out.push_byte(b)
            };
            if !ok {
                return false;
            }
        } else {
            let Some(next) = write_utf16_non_ascii(units, i, c, out) else {
                return false;
            };
            i = next;
        }
    }
    true
}

/// Writes UTF-16 code units as CSV-escaped UTF-8 (without outer quotes), matching
/// `Utf8Sink.escapeCsvStr(CharSequence)` byte for byte (including `\u0000` for NUL).
#[inline(always)]
pub fn write_csv_utf16<I: Isa>(simd: I, units: &[[u8; 2]], out: &mut BufWriter) -> bool {
    let mut i = 0usize;
    let len = units.len();
    while i < len {
        if !copy_utf16_ascii_tiered::<I, true>(simd, units, &mut i, out) {
            return false;
        }
        if i >= len {
            break;
        }
        let c = u16::from_le_bytes(units[i]);
        i += 1;
        if c < 0x20 {
            if !write_json_ctrl(c as u8, out) {
                return false;
            }
        } else if c < 0x80 {
            let b = c as u8;
            let ok = if b == b'"' {
                out.push_bytes(b"\"\"")
            } else if b == b'\\' {
                out.push_bytes(b"\\\\")
            } else {
                out.push_byte(b)
            };
            if !ok {
                return false;
            }
        } else {
            let Some(next) = write_utf16_non_ascii(units, i, c, out) else {
                return false;
            };
            i = next;
        }
    }
    true
}

/// Writes a single non-zero `CHAR` escaped as a JSON string literal (`"..."`), matching
/// `JsonQueryProcessorState.putCharValue`.
#[inline(always)]
pub fn write_json_char(c: u16, out: &mut BufWriter) -> bool {
    if c == 0 {
        return out.push_bytes(b"\"\"");
    }
    if !out.push_byte(b'"') {
        return false;
    }
    let ok = if c < 0x20 {
        write_json_ctrl(c as u8, out)
    } else if c == b'"' as u16 || c == b'\\' as u16 {
        out.push_bytes(&[b'\\', c as u8])
    } else {
        write_char_utf8(c, out)
    };
    ok && out.push_byte(b'"')
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::{dispatch, Isa as SimdIsa, SimdTask, Tier};

    fn to_le_units(s: &str) -> Vec<[u8; 2]> {
        s.encode_utf16().map(u16::to_le_bytes).collect()
    }

    struct Utf16Task<'a> {
        mode: u8, // 0 = raw, 1 = json, 2 = csv
        units: &'a [[u8; 2]],
        buf: &'a mut [u8],
    }

    impl SimdTask for Utf16Task<'_> {
        type Output = (bool, usize);

        #[inline(always)]
        fn run<S: Isa>(self, simd: S) -> (bool, usize) {
            // SAFETY: `self.buf` is live for the duration of `writer`.
            let mut writer = unsafe {
                BufWriter::new(
                    self.buf.as_mut_ptr(),
                    self.buf.len(),
                    std::ptr::null_mut(),
                    0,
                )
            };
            let ok = match self.mode {
                0 => write_utf16_raw(simd, self.units, &mut writer),
                1 => write_json_utf16(simd, self.units, &mut writer),
                _ => write_csv_utf16(simd, self.units, &mut writer),
            };
            (ok, writer.pos())
        }
    }

    #[test]
    fn utf16_raw_and_escaped_handle_non_ascii_prefix_and_every_lane_offset() {
        // Non-ASCII at index 0 followed by 200 ASCII chars, mid-string emoji, and trailing non-ASCII.
        let long_tail: String = "abcdefghij0123456789".repeat(10);
        let raw_input = format!("\u{00E9}{long_tail}\u{1F600}{long_tail}\u{20AC}");
        let raw_units = to_le_units(&raw_input);

        for &isa in SimdIsa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };

            // 1) write_utf16_raw: exact output and tight buffer boundaries.
            let mut buf = vec![0u8; raw_input.len() + 16];
            let (ok, n) = dispatch(
                tier,
                Utf16Task { mode: 0, units: &raw_units, buf: &mut buf },
            );
            assert!(ok, "isa={}", isa.name());
            assert_eq!(&buf[..n], raw_input.as_bytes(), "isa={}", isa.name());
            for cap in [0usize, 1, 2, 10, 35, raw_input.len() - 1] {
                let mut short = vec![0u8; cap];
                let (ok, _) = dispatch(
                    tier,
                    Utf16Task { mode: 0, units: &raw_units, buf: &mut short },
                );
                assert!(!ok, "isa={} cap={cap}", isa.name());
            }

            // 2) Non-ASCII / escape char at lane offsets inside a 68-unit string,
            //    exercising `copy_utf16_ascii_run` prefix copy across 32/16/8-lane chunks.
            #[cfg(miri)]
            let positions = [0usize, 1, 7, 8, 15, 16, 31, 32, 33];
            #[cfg(not(miri))]
            let positions: [usize; 34] = std::array::from_fn(|i| i);
            for pos in positions {
                for (special, json_rep, csv_rep, raw_rep) in [
                    ("\"", "\\\"", "\"\"", "\""),
                    ("\\", "\\\\", "\\\\", "\\"),
                    ("\n", "\\n", "\\n", "\n"),
                    ("\u{00E9}", "\u{00E9}", "\u{00E9}", "\u{00E9}"),
                ] {
                    let prefix = "a".repeat(pos);
                    let suffix = "b".repeat(67 - pos);
                    let s = format!("{prefix}{special}{suffix}");
                    let units = to_le_units(&s);
                    let exp_raw = format!("{prefix}{raw_rep}{suffix}");
                    let exp_json = format!("{prefix}{json_rep}{suffix}");
                    let exp_csv = format!("{prefix}{csv_rep}{suffix}");

                    for (mode, exp) in [(0u8, &exp_raw), (1u8, &exp_json), (2u8, &exp_csv)] {
                        let mut out = vec![0u8; exp.len() + 8];
                        let (ok, n) =
                            dispatch(tier, Utf16Task { mode, units: &units, buf: &mut out });
                        assert!(ok, "isa={} mode={mode} pos={pos}", isa.name());
                        assert_eq!(
                            &out[..n],
                            exp.as_bytes(),
                            "isa={} mode={mode} pos={pos}",
                            isa.name()
                        );

                        // Exact-fit capacity must succeed; 1 byte short must fail.
                        let mut exact = vec![0u8; exp.len()];
                        let (ok, n) =
                            dispatch(tier, Utf16Task { mode, units: &units, buf: &mut exact });
                        assert!(
                            ok && n == exp.len(),
                            "isa={} mode={mode} pos={pos}",
                            isa.name()
                        );
                        assert_eq!(&exact[..n], exp.as_bytes());

                        let mut short = vec![0u8; exp.len() - 1];
                        let (ok, _) =
                            dispatch(tier, Utf16Task { mode, units: &units, buf: &mut short });
                        assert!(!ok, "isa={} mode={mode} pos={pos}", isa.name());
                    }
                }
            }
        }
    }
}
