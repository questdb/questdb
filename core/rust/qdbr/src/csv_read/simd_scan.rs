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

//! SIMD structural scanner and chunk-boundary helpers for CSV/TSV input.
//!
//! All hot scanning loops run inside [`SimdTask`] implementations dispatched
//! through [`crate::kernel::simd::dispatch`] over a unified [`ByteBlock`] loader
//! (`Wide64` for AVX-512 / NEON / Scalar and `Pair32` for AVX2 / SSE2), with zero
//! heap allocations and zero closures to guarantee full vector codegen.
//!
//! Supports RFC-4180 LF (`\n`) and CRLF (`\r\n`) record endings; bare `\r`
//! bytes without a following `\n` are not treated as row delimiters and are
//! preserved verbatim inside field values.

use std::simd::cmp::SimdPartialEq;
use std::simd::{u8x32, u8x64};
use std::sync::atomic::{AtomicBool, Ordering};

use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};

/// Mask extracting the 31-bit byte offset relative to the chunk base from a
/// structural token.
pub const POS_MASK: u32 = 0x7FFF_FFFF;

/// Bit 31 set when a structural token marks a newline (`\n`), clear when it
/// marks a field delimiter.
pub const NL_BIT: u32 = 0x8000_0000;

/// Configuration for the SIMD structural scanner.
#[derive(Clone, Copy, Debug)]
pub struct ScanConfig {
    pub delimiter: u8,
    pub has_quotes: bool,
    /// When `!has_quotes`, detect genuine RFC-4180 quoted fields (for files whose sniff sample
    /// contained zero quotes and defaulted to unquoted mode). Disabled when unquoted mode was
    /// deliberately selected for literal-quote data (`saw_unquoted_quote == true`).
    pub detect_unexpected_quotes: bool,
    /// Whether `end` in `scan_structural` is the true end of the input file (rather than a
    /// streaming non-EOF window boundary where the trailing partial row will be rescanned once
    /// more bytes arrive).
    pub is_window_eof: bool,
}

impl ScanConfig {
    #[inline]
    pub const fn new(delimiter: u8, has_quotes: bool) -> Self {
        Self {
            delimiter,
            has_quotes,
            detect_unexpected_quotes: false,
            is_window_eof: true,
        }
    }
}

/// Output of one SIMD structural scan pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScanOutput {
    pub tokens_written: usize,
    pub bytes_consumed: usize,
    pub in_quote: bool,
    pub had_quotes: bool,
    pub is_all_ascii: bool,
    /// Byte offset (relative to `input`) of the first non-RFC-4180 quote
    /// (mid-field opening `"` or closing `"` followed by non-delimiter text),
    /// if any was observed while `has_quotes` was enabled.
    pub malformed_quote_offset: Option<usize>,
}

/// Branchless prefix-XOR across 64 bits: bit `i` of the output is the XOR of
/// bits `0..=i` of `x`.
#[inline(always)]
fn prefix_xor(mut x: u64) -> u64 {
    x ^= x << 1;
    x ^= x << 2;
    x ^= x << 4;
    x ^= x << 8;
    x ^= x << 16;
    x ^= x << 32;
    x
}

/// Returns whether every byte across `v` has its high bit clear (pure ASCII).
#[inline(always)]
fn is_ascii_vec64(v: u8x64) -> bool {
    // SAFETY: `[u8; 64]` has the exact same layout as `[u64; 8]` and all bit patterns are valid.
    let words: [u64; 8] = unsafe { std::mem::transmute(v.to_array()) };
    let or =
        (words[0] | words[1] | words[2] | words[3]) | (words[4] | words[5] | words[6] | words[7]);
    (or & 0x8080_8080_8080_8080) == 0
}

#[inline(always)]
fn is_ascii_vec32(lo: u8x32, hi: u8x32) -> bool {
    let combined = lo | hi;
    // SAFETY: `[u8; 32]` has the exact same layout as `[u64; 4]`.
    let words: [u64; 4] = unsafe { std::mem::transmute(combined.to_array()) };
    ((words[0] | words[1] | words[2] | words[3]) & 0x8080_8080_8080_8080) == 0
}

/// 64-byte SIMD block loader abstracting over 64B (`Wide64`) and 2x32B (`Pair32`)
/// vector registers so every scanner task writes its loop logic once.
trait ByteBlock: Copy {
    type Splat: Copy;
    type Acc: Copy;

    fn splat(b: u8) -> Self::Splat;
    fn zero_acc() -> Self::Acc;

    /// # Safety
    /// `ptr` must be readable for 64 bytes.
    unsafe fn load_64(ptr: *const u8) -> Self;

    /// # Safety
    /// `ptr` must be readable for `rem` bytes (`1 <= rem < 64`).
    unsafe fn load_tail<S: Isa>(simd: S, ptr: *const u8, rem: usize) -> Self;

    fn eq_mask<S: Isa>(self, simd: S, target: Self::Splat) -> u64;
    fn acc_or(acc: Self::Acc, block: Self) -> Self::Acc;
    fn acc_is_ascii(acc: Self::Acc) -> bool;
    fn is_ascii(self) -> bool;
}

#[derive(Clone, Copy)]
struct Wide64(u8x64);

impl ByteBlock for Wide64 {
    type Splat = u8x64;
    type Acc = u8x64;

    #[inline(always)]
    fn splat(b: u8) -> Self::Splat {
        u8x64::splat(b)
    }

    #[inline(always)]
    fn zero_acc() -> Self::Acc {
        u8x64::splat(0)
    }

    #[inline(always)]
    unsafe fn load_64(ptr: *const u8) -> Self {
        // SAFETY: forwarded to caller.
        Self(u8x64::from_array(unsafe {
            ptr.cast::<[u8; 64]>().read_unaligned()
        }))
    }

    #[inline(always)]
    unsafe fn load_tail<S: Isa>(simd: S, ptr: *const u8, rem: usize) -> Self {
        // SAFETY: forwarded to caller.
        Self(unsafe { simd.first_bytes(ptr, rem) })
    }

    #[inline(always)]
    fn eq_mask<S: Isa>(self, simd: S, target: Self::Splat) -> u64 {
        simd.places(self.0.simd_eq(target))
    }

    #[inline(always)]
    fn acc_or(acc: Self::Acc, block: Self) -> Self::Acc {
        acc | block.0
    }

    #[inline(always)]
    fn acc_is_ascii(acc: Self::Acc) -> bool {
        is_ascii_vec64(acc)
    }

    #[inline(always)]
    fn is_ascii(self) -> bool {
        is_ascii_vec64(self.0)
    }
}

#[derive(Clone, Copy)]
struct Pair32(u8x32, u8x32);

impl ByteBlock for Pair32 {
    type Splat = u8x32;
    type Acc = (u8x32, u8x32);

    #[inline(always)]
    fn splat(b: u8) -> Self::Splat {
        u8x32::splat(b)
    }

    #[inline(always)]
    fn zero_acc() -> Self::Acc {
        (u8x32::splat(0), u8x32::splat(0))
    }

    #[inline(always)]
    unsafe fn load_64(ptr: *const u8) -> Self {
        // SAFETY: forwarded to caller.
        unsafe {
            Self(
                u8x32::from_array(ptr.cast::<[u8; 32]>().read_unaligned()),
                u8x32::from_array(ptr.add(32).cast::<[u8; 32]>().read_unaligned()),
            )
        }
    }

    #[inline(always)]
    unsafe fn load_tail<S: Isa>(_simd: S, ptr: *const u8, rem: usize) -> Self {
        let mut tail_buf = [0u8; 64];
        // SAFETY: forwarded to caller (`rem < 64`).
        unsafe {
            std::ptr::copy_nonoverlapping(ptr, tail_buf.as_mut_ptr(), rem);
            Self::load_64(tail_buf.as_ptr())
        }
    }

    #[inline(always)]
    fn eq_mask<S: Isa>(self, simd: S, target: Self::Splat) -> u64 {
        simd.places(self.0.simd_eq(target)) | (simd.places(self.1.simd_eq(target)) << 32)
    }

    #[inline(always)]
    fn acc_or(acc: Self::Acc, block: Self) -> Self::Acc {
        (acc.0 | block.0, acc.1 | block.1)
    }

    #[inline(always)]
    fn acc_is_ascii(acc: Self::Acc) -> bool {
        is_ascii_vec32(acc.0, acc.1)
    }

    #[inline(always)]
    fn is_ascii(self) -> bool {
        is_ascii_vec32(self.0, self.1)
    }
}

/// Extracts set-bit offsets of `bits` into `out_ptr`, tagging newline bits with
/// [`NL_BIT`], and returns the updated output pointer.
///
/// # Safety
/// `out_ptr` must have room for at least `bits.count_ones()` `u32` writes (up to 64).
#[inline(always)]
unsafe fn extract_tokens_64(
    mut bits: u64,
    nl_mask: u64,
    base_offset: u32,
    mut out_ptr: *mut u32,
) -> *mut u32 {
    while bits != 0 {
        let tz = bits.trailing_zeros();
        bits &= bits - 1;
        let is_nl = ((nl_mask >> tz) & 1) as u32;
        // SAFETY: caller guarantees at least 64 free slots in `out_ptr`.
        unsafe {
            out_ptr.write((base_offset + tz) | (is_nl << 31));
            out_ptr = out_ptr.add(1);
        }
    }
    out_ptr
}

struct SimdScanTask<'a, const HAS_QUOTES: bool, const DETECT_UNQUOTED_QUOTES: bool> {
    input: &'a [u8],
    start: usize,
    end: usize,
    delimiter: u8,
    in_quote: bool,
    is_window_eof: bool,
    out_tokens: &'a mut [u32],
}

impl<const HAS_QUOTES: bool, const DETECT_UNQUOTED_QUOTES: bool> SimdTask
    for SimdScanTask<'_, HAS_QUOTES, DETECT_UNQUOTED_QUOTES>
{
    type Output = ScanOutput;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> ScanOutput {
        if S::HAS_WIDE_BYTES || cfg!(target_arch = "aarch64") {
            self.run_blocks::<S, Wide64>(simd)
        } else {
            self.run_blocks::<S, Pair32>(simd)
        }
    }
}

impl<const HAS_QUOTES: bool, const DETECT_UNQUOTED_QUOTES: bool>
    SimdScanTask<'_, HAS_QUOTES, DETECT_UNQUOTED_QUOTES>
{
    #[inline(always)]
    fn run_blocks<S: Isa, B: ByteBlock>(self, simd: S) -> ScanOutput {
        let input_ptr = self.input.as_ptr();
        let end = self.end.min(self.input.len()).min(POS_MASK as usize);
        let mut offset = self.start.min(end);
        let out_base = self.out_tokens.as_mut_ptr();
        let out_cap = self.out_tokens.len();
        if out_cap < 64 {
            return ScanOutput {
                tokens_written: 0,
                bytes_consumed: 0,
                in_quote: self.in_quote,
                had_quotes: self.in_quote,
                is_all_ascii: true,
                malformed_quote_offset: None,
            };
        }
        // Reserve 64 slots of headroom so the inner bit-extraction loop needs zero bounds checks.
        // SAFETY: `out_cap >= 64` so `out_cap - 64 <= out_cap`.
        let safe_out_end = unsafe { out_base.add(out_cap - 64) };
        let mut out_ptr = out_base;

        let mut in_quote_carry: u64 = u64::from(self.in_quote);
        let mut had_quotes = self.in_quote;
        let mut malformed_quote_offset: Option<usize> = None;

        let v_delim = B::splat(self.delimiter);
        let v_nl = B::splat(b'\n');
        let v_cr = B::splat(b'\r');
        let v_quote = B::splat(b'"');
        let mut ascii_acc = B::zero_acc();

        #[allow(clippy::too_many_arguments)]
        #[inline(always)]
        unsafe fn process_block<
            S: Isa,
            B: ByteBlock,
            const HAS_QUOTES: bool,
            const DETECT_UNQUOTED_QUOTES: bool,
        >(
            simd: S,
            block: B,
            chunk_len: usize,
            valid_mask: u64,
            offset: usize,
            end: usize,
            is_window_eof: bool,
            input_ptr: *const u8,
            delimiter: u8,
            v_delim: B::Splat,
            v_nl: B::Splat,
            v_cr: B::Splat,
            v_quote: B::Splat,
            in_quote_carry: &mut u64,
            had_quotes: &mut bool,
            malformed_quote_offset: &mut Option<usize>,
            mut out_ptr: *mut u32,
        ) -> *mut u32 {
            let delim_mask = block.eq_mask(simd, v_delim) & valid_mask;
            let nl_mask = block.eq_mask(simd, v_nl) & valid_mask;
            if HAS_QUOTES {
                let quote_mask = block.eq_mask(simd, v_quote) & valid_mask;
                if (quote_mask | *in_quote_carry) == 0 {
                    let bits = delim_mask | nl_mask;
                    if bits != 0 {
                        // SAFETY: caller ensures `out_ptr <= safe_out_end`.
                        out_ptr =
                            unsafe { extract_tokens_64(bits, nl_mask, offset as u32, out_ptr) };
                    }
                } else {
                    *had_quotes = true;
                    let last_shift = chunk_len - 1;
                    let prev_mask = 0u64.wrapping_sub(*in_quote_carry);
                    let in_quote = (prefix_xor(quote_mask) ^ prev_mask) & valid_mask;
                    *in_quote_carry = (in_quote >> last_shift) & 1;

                    if quote_mask != 0 && malformed_quote_offset.is_none() {
                        let open_mask = quote_mask & in_quote;
                        let close_mask = quote_mask & !in_quote;
                        let prev_open_ok = if offset == 0 {
                            1u64
                        } else {
                            // SAFETY: `offset > 0 && offset <= end <= input.len()`.
                            let pb = unsafe { *input_ptr.add(offset - 1) };
                            u64::from(pb == delimiter || pb == b'\n' || pb == b'"')
                        };
                        let after_open_ok = (((delim_mask | nl_mask | quote_mask) << 1)
                            | prev_open_ok)
                            & valid_mask;

                        let cr_mask = block.eq_mask(simd, v_cr) & valid_mask;
                        let next_pos = offset + chunk_len;
                        let last_cr_valid = if ((cr_mask >> last_shift) & 1) != 0 {
                            // SAFETY: `next_pos <= end <= input.len()`.
                            next_pos >= end || unsafe { *input_ptr.add(next_pos) } == b'\n'
                        } else {
                            false
                        };
                        let valid_cr =
                            (cr_mask & (nl_mask >> 1)) | (u64::from(last_cr_valid) << last_shift);
                        let next_close_ok = if ((close_mask >> last_shift) & 1) != 0 {
                            if next_pos >= end {
                                true
                            } else {
                                // SAFETY: `next_pos < end <= input.len()`.
                                let nb = unsafe { *input_ptr.add(next_pos) };
                                nb == delimiter
                                    || nb == b'\n'
                                    || nb == b'"'
                                    || (nb == b'\r'
                                        && (next_pos + 1 >= end
                                            || unsafe { *input_ptr.add(next_pos + 1) } == b'\n'))
                            }
                        } else {
                            true
                        };
                        let before_close_ok = ((delim_mask | nl_mask | quote_mask | valid_cr) >> 1)
                            | (u64::from(next_close_ok) << last_shift);

                        let bad_quotes =
                            (open_mask & !after_open_ok) | (close_mask & !before_close_ok);
                        if bad_quotes != 0 {
                            *malformed_quote_offset =
                                Some(offset + bad_quotes.trailing_zeros() as usize);
                        }
                    }

                    let valid_delim = delim_mask & !in_quote;
                    let valid_nl = nl_mask & !in_quote;
                    let bits = valid_delim | valid_nl;
                    if bits != 0 {
                        // SAFETY: caller ensures `out_ptr <= safe_out_end`.
                        out_ptr =
                            unsafe { extract_tokens_64(bits, valid_nl, offset as u32, out_ptr) };
                    }
                }
            } else {
                let bits = delim_mask | nl_mask;
                if DETECT_UNQUOTED_QUOTES && malformed_quote_offset.is_none() {
                    let quote_mask = block.eq_mask(simd, v_quote) & valid_mask;
                    if quote_mask == 0 {
                        // Any delimiter or newline ends an unclosed literal field-start `"` so
                        // later fields/rows never inherit stale quote tracking.
                        if *in_quote_carry != 0 && bits != 0 {
                            *in_quote_carry = 0;
                        }
                    } else {
                        let mut qm = quote_mask;
                        let mut prev_bit: i32 = -1;
                        if *in_quote_carry == 2 {
                            // Consume the second `"` of a `""` escape straddling the prior block boundary.
                            qm &= !1u64;
                            *in_quote_carry = 1;
                            prev_bit = 0;
                        }
                        while qm != 0 {
                            let bit = qm.trailing_zeros() as usize;
                            qm &= qm - 1;
                            if *in_quote_carry != 0 {
                                let above_prev = if prev_bit < 0 {
                                    !0u64
                                } else if prev_bit >= 63 {
                                    0u64
                                } else {
                                    !0u64 << (prev_bit + 1)
                                };
                                let below_bit = (1u64 << bit) - 1;
                                if (bits & above_prev & below_bit) != 0 {
                                    *in_quote_carry = 0;
                                }
                            }
                            prev_bit = bit as i32;
                            let pos = offset + bit;
                            if *in_quote_carry == 0 {
                                let at_field_start = if pos == 0 {
                                    true
                                } else {
                                    // SAFETY: `pos > 0 && pos < end <= input.len()`.
                                    let pb = unsafe { *input_ptr.add(pos - 1) };
                                    pb == delimiter || pb == b'\n'
                                };
                                if at_field_start {
                                    *in_quote_carry = 1;
                                }
                            } else {
                                let next_pos = pos + 1;
                                if next_pos < end {
                                    // SAFETY: `next_pos < end <= input.len()`.
                                    let nb = unsafe { *input_ptr.add(next_pos) };
                                    if nb == b'"' {
                                        if bit + 1 < chunk_len {
                                            qm &= !(1u64 << (bit + 1));
                                            prev_bit = (bit + 1) as i32;
                                        } else {
                                            *in_quote_carry = 2;
                                        }
                                        continue;
                                    }
                                    let is_cr_eol = nb == b'\r'
                                        && if next_pos + 1 < end {
                                            // SAFETY: `next_pos + 1 < end <= input.len()`.
                                            unsafe { *input_ptr.add(next_pos + 1) == b'\n' }
                                        } else {
                                            is_window_eof
                                        };
                                    let at_field_end = nb == delimiter || nb == b'\n' || is_cr_eol;
                                    if at_field_end {
                                        *malformed_quote_offset = Some(pos);
                                        *in_quote_carry = 0;
                                        break;
                                    }
                                    // Closed before trailing unquoted text (e.g. `"Title" at 10`):
                                    // literal unquoted text, reset tracking.
                                    *in_quote_carry = 0;
                                } else {
                                    // At a streaming non-EOF window boundary, wait for the next
                                    // window to inspect the byte following `"` when this trailing
                                    // partial row is rescanned from `row_start`.
                                    if is_window_eof {
                                        *malformed_quote_offset = Some(pos);
                                    }
                                    *in_quote_carry = 0;
                                    break;
                                }
                            }
                        }
                        if *in_quote_carry == 1
                            && prev_bit < 63
                            && (bits & (!0u64 << (prev_bit + 1))) != 0
                        {
                            *in_quote_carry = 0;
                        }
                    }
                }
                if bits != 0 {
                    // SAFETY: caller ensures `out_ptr <= safe_out_end`.
                    out_ptr = unsafe { extract_tokens_64(bits, nl_mask, offset as u32, out_ptr) };
                }
            }
            out_ptr
        }

        while offset + 64 <= end && out_ptr <= safe_out_end {
            // SAFETY: `offset + 64 <= end <= self.input.len()`.
            let block = unsafe { B::load_64(input_ptr.add(offset)) };
            ascii_acc = B::acc_or(ascii_acc, block);
            // SAFETY: `out_ptr <= safe_out_end` and `offset + 64 <= end`.
            out_ptr = unsafe {
                process_block::<S, B, HAS_QUOTES, DETECT_UNQUOTED_QUOTES>(
                    simd,
                    block,
                    64,
                    !0u64,
                    offset,
                    end,
                    self.is_window_eof,
                    input_ptr,
                    self.delimiter,
                    v_delim,
                    v_nl,
                    v_cr,
                    v_quote,
                    &mut in_quote_carry,
                    &mut had_quotes,
                    &mut malformed_quote_offset,
                    out_ptr,
                )
            };
            offset += 64;
        }

        let mut is_all_ascii = B::acc_is_ascii(ascii_acc);

        if offset < end && out_ptr <= safe_out_end {
            let rem = end - offset;
            debug_assert!(rem < 64);
            // SAFETY: `offset + rem == end <= self.input.len()`.
            let block = unsafe { B::load_tail(simd, input_ptr.add(offset), rem) };
            if !block.is_ascii() {
                is_all_ascii = false;
            }
            let valid_mask = (1u64 << rem) - 1;
            // SAFETY: `out_ptr <= safe_out_end` and `offset + rem == end`.
            out_ptr = unsafe {
                process_block::<S, B, HAS_QUOTES, DETECT_UNQUOTED_QUOTES>(
                    simd,
                    block,
                    rem,
                    valid_mask,
                    offset,
                    end,
                    self.is_window_eof,
                    input_ptr,
                    self.delimiter,
                    v_delim,
                    v_nl,
                    v_cr,
                    v_quote,
                    &mut in_quote_carry,
                    &mut had_quotes,
                    &mut malformed_quote_offset,
                    out_ptr,
                )
            };
            offset = end;
        }

        if !HAS_QUOTES && DETECT_UNQUOTED_QUOTES && in_quote_carry == 2 && offset < end {
            // `input[offset]` is the second `"` of a cross-boundary `""` (pure ASCII, non-delim).
            offset += 1;
            in_quote_carry = 1;
        }

        // SAFETY: `out_ptr` advances from `out_base` within `self.out_tokens`.
        let tokens_written = unsafe { out_ptr.offset_from(out_base) as usize };
        ScanOutput {
            tokens_written,
            bytes_consumed: offset - self.start.min(end),
            in_quote: in_quote_carry != 0,
            had_quotes,
            is_all_ascii,
            malformed_quote_offset,
        }
    }
}

/// Scans `input[start..end]` with SIMD, appending structural delimiter and
/// newline positions into `out_tokens` (which must have at least 64 elements).
#[inline]
pub fn scan_structural(
    input: &[u8],
    start: usize,
    end: usize,
    config: ScanConfig,
    in_quote: bool,
    out_tokens: &mut [u32],
    tier: Tier,
) -> ScanOutput {
    if config.has_quotes {
        dispatch(
            tier,
            SimdScanTask::<true, false> {
                input,
                start,
                end,
                delimiter: config.delimiter,
                in_quote,
                is_window_eof: config.is_window_eof,
                out_tokens,
            },
        )
    } else if config.detect_unexpected_quotes {
        dispatch(
            tier,
            SimdScanTask::<false, true> {
                input,
                start,
                end,
                delimiter: config.delimiter,
                in_quote,
                is_window_eof: config.is_window_eof,
                out_tokens,
            },
        )
    } else {
        dispatch(
            tier,
            SimdScanTask::<false, false> {
                input,
                start,
                end,
                delimiter: config.delimiter,
                in_quote,
                is_window_eof: config.is_window_eof,
                out_tokens,
            },
        )
    }
}

#[cfg(test)]
struct NarrowScanTask<'a, const HAS_QUOTES: bool, const DETECT_UNQUOTED_QUOTES: bool>(
    SimdScanTask<'a, HAS_QUOTES, DETECT_UNQUOTED_QUOTES>,
);

#[cfg(test)]
impl<const HAS_QUOTES: bool, const DETECT_UNQUOTED_QUOTES: bool> SimdTask
    for NarrowScanTask<'_, HAS_QUOTES, DETECT_UNQUOTED_QUOTES>
{
    type Output = ScanOutput;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> ScanOutput {
        self.0.run_blocks::<S, Pair32>(simd)
    }
}

/// Test-only entry point exercising the 32-byte (`Pair32`, AVX2/SSE2) scan
/// branch directly on non-x86 hosts (e.g. Apple Silicon) for parity testing.
#[cfg(test)]
pub(super) fn scan_structural_narrow_for_test(
    input: &[u8],
    start: usize,
    end: usize,
    config: ScanConfig,
    in_quote: bool,
    out_tokens: &mut [u32],
) -> ScanOutput {
    let tier = Tier::detect();
    if config.has_quotes {
        dispatch(
            tier,
            NarrowScanTask(SimdScanTask::<true, false> {
                input,
                start,
                end,
                delimiter: config.delimiter,
                in_quote,
                is_window_eof: config.is_window_eof,
                out_tokens,
            }),
        )
    } else if config.detect_unexpected_quotes {
        dispatch(
            tier,
            NarrowScanTask(SimdScanTask::<false, true> {
                input,
                start,
                end,
                delimiter: config.delimiter,
                in_quote,
                is_window_eof: config.is_window_eof,
                out_tokens,
            }),
        )
    } else {
        dispatch(
            tier,
            NarrowScanTask(SimdScanTask::<false, false> {
                input,
                start,
                end,
                delimiter: config.delimiter,
                in_quote,
                is_window_eof: config.is_window_eof,
                out_tokens,
            }),
        )
    }
}

/// Computes `(count of '"' bytes in bytes) & 1` via 2x64B unrolled SIMD.
struct SimdQuoteParityTask<'a> {
    bytes: &'a [u8],
}

impl SimdTask for SimdQuoteParityTask<'_> {
    type Output = u8;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> u8 {
        if S::HAS_WIDE_BYTES || cfg!(target_arch = "aarch64") {
            self.run_blocks::<S, Wide64>(simd)
        } else {
            self.run_blocks::<S, Pair32>(simd)
        }
    }
}

impl SimdQuoteParityTask<'_> {
    #[inline(always)]
    fn run_blocks<S: Isa, B: ByteBlock>(self, simd: S) -> u8 {
        let len = self.bytes.len();
        let ptr = self.bytes.as_ptr();
        let mut offset = 0usize;
        let mut parity: u64 = 0;
        let v_quote = B::splat(b'"');

        while offset + 128 <= len {
            // SAFETY: `offset + 128 <= len`.
            let b0 = unsafe { B::load_64(ptr.add(offset)) };
            let b1 = unsafe { B::load_64(ptr.add(offset + 64)) };
            parity ^= b0.eq_mask(simd, v_quote) ^ b1.eq_mask(simd, v_quote);
            offset += 128;
        }
        if offset + 64 <= len {
            // SAFETY: `offset + 64 <= len`.
            let b0 = unsafe { B::load_64(ptr.add(offset)) };
            parity ^= b0.eq_mask(simd, v_quote);
            offset += 64;
        }
        if offset < len {
            let rem = len - offset;
            // SAFETY: `offset + rem == len`.
            let b0 = unsafe { B::load_tail(simd, ptr.add(offset), rem) };
            parity ^= b0.eq_mask(simd, v_quote) & ((1u64 << rem) - 1);
        }
        (parity.count_ones() & 1) as u8
    }
}

/// Returns the quote parity (`0` for even, `1` for odd) over `bytes`.
#[inline]
pub fn scan_quote_parity(bytes: &[u8], tier: Tier) -> u8 {
    dispatch(tier, SimdQuoteParityTask { bytes })
}

/// Computes unquoted `\n` mask for one block and updates `in_quote_carry`.
#[inline(always)]
fn unquoted_nl_mask<S: Isa, B: ByteBlock, const HAS_QUOTES: bool>(
    simd: S,
    block: B,
    chunk_len: usize,
    valid_mask: u64,
    v_nl: B::Splat,
    v_quote: B::Splat,
    in_quote_carry: &mut u64,
) -> u64 {
    let nl_mask = block.eq_mask(simd, v_nl) & valid_mask;
    if !HAS_QUOTES {
        return nl_mask;
    }
    let quote_mask = block.eq_mask(simd, v_quote) & valid_mask;
    if (quote_mask | *in_quote_carry) == 0 {
        nl_mask
    } else {
        let prev_mask = 0u64.wrapping_sub(*in_quote_carry);
        let in_quote = (prefix_xor(quote_mask) ^ prev_mask) & valid_mask;
        *in_quote_carry = (in_quote >> (chunk_len - 1)) & 1;
        nl_mask & !in_quote
    }
}

/// Finds the first unquoted `\n` in `bytes` starting with `start_in_quote`.
struct SimdFirstUnquotedNlTask<'a, const HAS_QUOTES: bool> {
    bytes: &'a [u8],
    start_in_quote: bool,
}

impl<const HAS_QUOTES: bool> SimdTask for SimdFirstUnquotedNlTask<'_, HAS_QUOTES> {
    type Output = Option<usize>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> Option<usize> {
        if S::HAS_WIDE_BYTES || cfg!(target_arch = "aarch64") {
            self.run_blocks::<S, Wide64>(simd)
        } else {
            self.run_blocks::<S, Pair32>(simd)
        }
    }
}

impl<const HAS_QUOTES: bool> SimdFirstUnquotedNlTask<'_, HAS_QUOTES> {
    #[inline(always)]
    fn run_blocks<S: Isa, B: ByteBlock>(self, simd: S) -> Option<usize> {
        let len = self.bytes.len();
        let ptr = self.bytes.as_ptr();
        let mut offset = 0usize;
        let mut in_quote_carry = u64::from(self.start_in_quote);
        let v_nl = B::splat(b'\n');
        let v_quote = B::splat(b'"');

        while offset + 64 <= len {
            // SAFETY: `offset + 64 <= len`.
            let block = unsafe { B::load_64(ptr.add(offset)) };
            let valid_nl = unquoted_nl_mask::<S, B, HAS_QUOTES>(
                simd,
                block,
                64,
                !0u64,
                v_nl,
                v_quote,
                &mut in_quote_carry,
            );
            if valid_nl != 0 {
                return Some(offset + valid_nl.trailing_zeros() as usize);
            }
            offset += 64;
        }
        if offset < len {
            let rem = len - offset;
            // SAFETY: `offset + rem == len`.
            let block = unsafe { B::load_tail(simd, ptr.add(offset), rem) };
            let valid_nl = unquoted_nl_mask::<S, B, HAS_QUOTES>(
                simd,
                block,
                rem,
                (1u64 << rem) - 1,
                v_nl,
                v_quote,
                &mut in_quote_carry,
            );
            if valid_nl != 0 {
                return Some(offset + valid_nl.trailing_zeros() as usize);
            }
        }
        None
    }
}

/// Returns the byte offset of the first unquoted `\n` in `bytes`.
#[inline]
pub fn find_first_unquoted_nl(
    bytes: &[u8],
    start_in_quote: bool,
    has_quotes: bool,
    tier: Tier,
) -> Option<usize> {
    if has_quotes {
        dispatch(
            tier,
            SimdFirstUnquotedNlTask::<true> { bytes, start_in_quote },
        )
    } else {
        dispatch(
            tier,
            SimdFirstUnquotedNlTask::<false> { bytes, start_in_quote: false },
        )
    }
}

/// Finds the last unquoted `\n` in `bytes` and returns `(last_nl_offset, end_in_quote)`.
struct SimdLastUnquotedNlTask<'a, const HAS_QUOTES: bool> {
    bytes: &'a [u8],
    start_in_quote: bool,
}

impl<const HAS_QUOTES: bool> SimdTask for SimdLastUnquotedNlTask<'_, HAS_QUOTES> {
    type Output = (Option<usize>, bool);

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> (Option<usize>, bool) {
        if S::HAS_WIDE_BYTES || cfg!(target_arch = "aarch64") {
            self.run_blocks::<S, Wide64>(simd)
        } else {
            self.run_blocks::<S, Pair32>(simd)
        }
    }
}

impl<const HAS_QUOTES: bool> SimdLastUnquotedNlTask<'_, HAS_QUOTES> {
    #[inline(always)]
    fn run_blocks<S: Isa, B: ByteBlock>(self, simd: S) -> (Option<usize>, bool) {
        let len = self.bytes.len();
        let ptr = self.bytes.as_ptr();
        let mut offset = 0usize;
        let mut in_quote_carry = u64::from(self.start_in_quote);
        let mut last_nl: Option<usize> = None;
        let v_nl = B::splat(b'\n');
        let v_quote = B::splat(b'"');

        while offset + 64 <= len {
            // SAFETY: `offset + 64 <= len`.
            let block = unsafe { B::load_64(ptr.add(offset)) };
            let valid_nl = unquoted_nl_mask::<S, B, HAS_QUOTES>(
                simd,
                block,
                64,
                !0u64,
                v_nl,
                v_quote,
                &mut in_quote_carry,
            );
            if valid_nl != 0 {
                last_nl = Some(offset + (63 - valid_nl.leading_zeros() as usize));
            }
            offset += 64;
        }
        if offset < len {
            let rem = len - offset;
            // SAFETY: `offset + rem == len`.
            let block = unsafe { B::load_tail(simd, ptr.add(offset), rem) };
            let valid_nl = unquoted_nl_mask::<S, B, HAS_QUOTES>(
                simd,
                block,
                rem,
                (1u64 << rem) - 1,
                v_nl,
                v_quote,
                &mut in_quote_carry,
            );
            if valid_nl != 0 {
                last_nl = Some(offset + (63 - valid_nl.leading_zeros() as usize));
            }
        }
        (last_nl, in_quote_carry != 0)
    }
}

/// Scans `bytes` once and returns `(offset_of_last_unquoted_nl, end_in_quote)`.
#[inline]
pub fn find_last_unquoted_nl(
    bytes: &[u8],
    start_in_quote: bool,
    has_quotes: bool,
    tier: Tier,
) -> (Option<usize>, bool) {
    if has_quotes {
        dispatch(
            tier,
            SimdLastUnquotedNlTask::<true> { bytes, start_in_quote },
        )
    } else {
        dispatch(
            tier,
            SimdLastUnquotedNlTask::<false> { bytes, start_in_quote: false },
        )
    }
}

/// Summary produced by [`scan_chunk_boundary`] in a single SIMD pass over a
/// raw file slice for parallel RFC-4180 chunk boundary alignment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChunkBoundaryStats {
    /// Total parity (`0` or `1`) of `"` bytes inside the slice.
    pub quote_parity: u8,
    /// Offset of the first `\n` reached with even quote count since slice start.
    pub first_even_nl: Option<usize>,
    /// Offset of the first `\n` reached with odd quote count since slice start.
    pub first_odd_nl: Option<usize>,
    /// Total number of non-blank `\n` reached with even quote count since slice start.
    pub even_nl_count: u64,
    /// Total number of non-blank `\n` reached with odd quote count since slice start.
    pub odd_nl_count: u64,
    /// Whether any `"` byte appeared anywhere in the slice.
    pub had_quotes: bool,
    /// Whether any bare `\r` (not immediately followed by `\n`) appeared OUTSIDE quotes
    /// assuming starting outside quotes (`parity == 0`). Bare `\r` inside quoted fields
    /// is valid RFC-4180 data and does not set this flag.
    pub had_bare_cr_even: bool,
    /// Same as `had_bare_cr_even` assuming starting inside quotes (`parity == 1`).
    pub had_bare_cr_odd: bool,
    /// Whether a non-RFC-4180 quote (mid-field opening `"` or non-delimiter-terminated closing `"`)
    /// appeared assuming starting outside quotes (`parity == 0`).
    pub had_non_rfc_quote_even: bool,
    /// Same as `had_non_rfc_quote_even` assuming starting inside quotes (`parity == 1`).
    pub had_non_rfc_quote_odd: bool,
    /// True when the scan exited early because `abort_flag` was tripped.
    pub aborted: bool,
}

struct BoundaryState {
    in_quote_carry: u64,
    first_even_nl: Option<usize>,
    first_odd_nl: Option<usize>,
    even_nl_count: u64,
    odd_nl_count: u64,
    had_quotes: bool,
    had_bare_cr_even: bool,
    had_bare_cr_odd: bool,
    had_non_rfc_quote_even: bool,
    had_non_rfc_quote_odd: bool,
    prev_is_soq: u64,
    prev_was_nl: u64,
    prev_was_nl_cr: u64,
    prev_ended_with_cr: bool,
    prev_close_even: bool,
    prev_close_odd: bool,
}

impl BoundaryState {
    #[inline(always)]
    fn new(delimiter: u8, prev_byte: Option<u8>, prev_prev_byte: Option<u8>) -> Self {
        Self {
            in_quote_carry: 0,
            first_even_nl: None,
            first_odd_nl: None,
            even_nl_count: 0,
            odd_nl_count: 0,
            had_quotes: false,
            had_bare_cr_even: false,
            had_bare_cr_odd: false,
            had_non_rfc_quote_even: false,
            had_non_rfc_quote_odd: false,
            prev_is_soq: match prev_byte {
                None => 1,
                Some(b) if b == delimiter || b == b'\n' || b == b'\r' || b == b'"' => 1,
                Some(_) => 0,
            },
            prev_was_nl: match prev_byte {
                None | Some(b'\n') => 1,
                Some(_) => 0,
            },
            prev_was_nl_cr: match (prev_prev_byte, prev_byte) {
                (None | Some(b'\n'), Some(b'\r')) => 1,
                _ => 0,
            },
            prev_ended_with_cr: false,
            prev_close_even: false,
            prev_close_odd: false,
        }
    }

    #[inline(always)]
    fn should_abort(&self, abort_flag: Option<&AtomicBool>, is_first_slice: bool) -> bool {
        let Some(flag) = abort_flag else {
            return false;
        };
        if flag.load(Ordering::Relaxed) {
            return true;
        }
        let even_bad = self.had_bare_cr_even || self.had_non_rfc_quote_even;
        let odd_bad = self.had_bare_cr_odd || self.had_non_rfc_quote_odd;
        if (is_first_slice && even_bad) || (!is_first_slice && even_bad && odd_bad) {
            flag.store(true, Ordering::Relaxed);
            return true;
        }
        false
    }

    #[inline(always)]
    fn step(
        &mut self,
        offset: usize,
        chunk_len: usize,
        quote_mask: u64,
        nl_mask: u64,
        cr_mask: u64,
        delim_mask: u64,
    ) {
        let valid_mask = if chunk_len == 64 {
            !0u64
        } else {
            (1u64 << chunk_len) - 1
        };
        let quote_mask = quote_mask & valid_mask;
        let nl_mask = nl_mask & valid_mask;
        let cr_mask = cr_mask & valid_mask;
        let delim_mask = delim_mask & valid_mask;
        let last_shift = chunk_len - 1;
        let sep_or_quote = delim_mask | nl_mask | cr_mask | quote_mask;

        // A trailing `\r` from the previous chunk is never `"` so its quote state equals
        // `self.in_quote_carry` before this chunk updates `self.in_quote_carry`.
        if self.prev_ended_with_cr && (nl_mask & 1) == 0 {
            if self.in_quote_carry == 0 {
                self.had_bare_cr_even = true;
            } else {
                self.had_bare_cr_odd = true;
            }
        }
        if self.prev_close_even && (sep_or_quote & 1) == 0 {
            self.had_non_rfc_quote_even = true;
        }
        if self.prev_close_odd && (sep_or_quote & 1) == 0 {
            self.had_non_rfc_quote_odd = true;
        }

        // Bare CR mask for bytes 0..chunk_len-1; last byte carries to next chunk / next_byte.
        let inner_mask = valid_mask >> 1;
        let bare_cr = cr_mask & inner_mask & !(nl_mask >> 1);
        self.prev_ended_with_cr = ((cr_mask >> last_shift) & 1) != 0;

        // Identify non-blank newlines (a blank line is `\n` preceded by SOF/`\n` or SOF/`\n`+`\r`).
        let after_nl = ((nl_mask << 1) | self.prev_was_nl) & valid_mask;
        let nl_then_cr = after_nl & cr_mask;
        let after_nl_cr = ((nl_then_cr << 1) | self.prev_was_nl_cr) & valid_mask;
        let nonblank_nl = nl_mask & !(after_nl | after_nl_cr);
        self.prev_was_nl = (nl_mask >> last_shift) & 1;
        self.prev_was_nl_cr = (nl_then_cr >> last_shift) & 1;

        if (quote_mask | self.in_quote_carry) == 0 {
            if bare_cr != 0 {
                self.had_bare_cr_even = true;
            }
            if nl_mask != 0 {
                if self.first_even_nl.is_none() {
                    self.first_even_nl = Some(offset + nl_mask.trailing_zeros() as usize);
                }
                self.even_nl_count += nonblank_nl.count_ones() as u64;
            }
            self.prev_close_even = false;
            self.prev_close_odd = false;
        } else {
            self.had_quotes |= quote_mask != 0;
            let prev_mask = 0u64.wrapping_sub(self.in_quote_carry);
            let in_quote = (prefix_xor(quote_mask) ^ prev_mask) & valid_mask;
            self.in_quote_carry = (in_quote >> last_shift) & 1;

            if bare_cr != 0 {
                if (bare_cr & !in_quote) != 0 {
                    self.had_bare_cr_even = true;
                }
                if (bare_cr & in_quote) != 0 {
                    self.had_bare_cr_odd = true;
                }
            }

            if nl_mask != 0 {
                let even_nl = nl_mask & !in_quote;
                if even_nl != 0 {
                    if self.first_even_nl.is_none() {
                        self.first_even_nl = Some(offset + even_nl.trailing_zeros() as usize);
                    }
                    self.even_nl_count += (nonblank_nl & !in_quote).count_ones() as u64;
                }
                let odd_nl = nl_mask & in_quote;
                if odd_nl != 0 {
                    if self.first_odd_nl.is_none() {
                        self.first_odd_nl = Some(offset + odd_nl.trailing_zeros() as usize);
                    }
                    self.odd_nl_count += (nonblank_nl & in_quote).count_ones() as u64;
                }
            }

            if quote_mask != 0 {
                let after_soq = ((sep_or_quote << 1) | self.prev_is_soq) & valid_mask;
                let before_soq = (sep_or_quote >> 1) | (1u64 << last_shift);

                let open_even = quote_mask & in_quote;
                let close_even = quote_mask & !in_quote;
                if ((open_even & !after_soq) | (close_even & !before_soq)) != 0 {
                    self.had_non_rfc_quote_even = true;
                }
                self.prev_close_even = ((close_even >> last_shift) & 1) != 0;

                let open_odd = quote_mask & !in_quote;
                let close_odd = quote_mask & in_quote;
                if ((open_odd & !after_soq) | (close_odd & !before_soq)) != 0 {
                    self.had_non_rfc_quote_odd = true;
                }
                self.prev_close_odd = ((close_odd >> last_shift) & 1) != 0;
            } else {
                self.prev_close_even = false;
                self.prev_close_odd = false;
            }
        }

        self.prev_is_soq = (sep_or_quote >> last_shift) & 1;
    }

    #[inline(always)]
    fn finish(mut self, delimiter: u8, next_byte: Option<u8>, aborted: bool) -> ChunkBoundaryStats {
        if !aborted {
            if self.prev_ended_with_cr && next_byte != Some(b'\n') {
                if self.in_quote_carry == 0 {
                    self.had_bare_cr_even = true;
                } else {
                    self.had_bare_cr_odd = true;
                }
            }
            let next_is_soq = match next_byte {
                None => true,
                Some(b) => b == delimiter || b == b'\n' || b == b'\r' || b == b'"',
            };
            if self.prev_close_even && !next_is_soq {
                self.had_non_rfc_quote_even = true;
            }
            if self.prev_close_odd && !next_is_soq {
                self.had_non_rfc_quote_odd = true;
            }
        }

        ChunkBoundaryStats {
            quote_parity: (self.in_quote_carry & 1) as u8,
            first_even_nl: self.first_even_nl,
            first_odd_nl: self.first_odd_nl,
            even_nl_count: self.even_nl_count,
            odd_nl_count: self.odd_nl_count,
            had_quotes: self.had_quotes,
            had_bare_cr_even: self.had_bare_cr_even,
            had_bare_cr_odd: self.had_bare_cr_odd,
            had_non_rfc_quote_even: self.had_non_rfc_quote_even,
            had_non_rfc_quote_odd: self.had_non_rfc_quote_odd,
            aborted,
        }
    }
}

struct SimdChunkBoundaryTask<'a> {
    bytes: &'a [u8],
    delimiter: u8,
    prev_byte: Option<u8>,
    prev_prev_byte: Option<u8>,
    next_byte: Option<u8>,
    abort_flag: Option<&'a AtomicBool>,
    is_first_slice: bool,
}

impl SimdTask for SimdChunkBoundaryTask<'_> {
    type Output = ChunkBoundaryStats;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> ChunkBoundaryStats {
        if S::HAS_WIDE_BYTES || cfg!(target_arch = "aarch64") {
            self.run_blocks::<S, Wide64>(simd)
        } else {
            self.run_blocks::<S, Pair32>(simd)
        }
    }
}

impl SimdChunkBoundaryTask<'_> {
    #[inline(always)]
    fn run_blocks<S: Isa, B: ByteBlock>(self, simd: S) -> ChunkBoundaryStats {
        let len = self.bytes.len();
        if len == 0 {
            return ChunkBoundaryStats::default();
        }
        let ptr = self.bytes.as_ptr();
        let mut offset = 0usize;
        let mut aborted = false;
        let mut state = BoundaryState::new(self.delimiter, self.prev_byte, self.prev_prev_byte);

        let v_nl = B::splat(b'\n');
        let v_cr = B::splat(b'\r');
        let v_quote = B::splat(b'"');
        let v_delim = B::splat(self.delimiter);

        while offset + 64 <= len {
            if (offset & 0xFFFF) == 0 && state.should_abort(self.abort_flag, self.is_first_slice) {
                aborted = true;
                break;
            }
            // SAFETY: `offset + 64 <= len`.
            let block = unsafe { B::load_64(ptr.add(offset)) };
            state.step(
                offset,
                64,
                block.eq_mask(simd, v_quote),
                block.eq_mask(simd, v_nl),
                block.eq_mask(simd, v_cr),
                block.eq_mask(simd, v_delim),
            );
            offset += 64;
        }
        if !aborted && offset < len {
            let rem = len - offset;
            // SAFETY: `offset + rem == len`.
            let block = unsafe { B::load_tail(simd, ptr.add(offset), rem) };
            state.step(
                offset,
                rem,
                block.eq_mask(simd, v_quote),
                block.eq_mask(simd, v_nl),
                block.eq_mask(simd, v_cr),
                block.eq_mask(simd, v_delim),
            );
        }

        state.finish(self.delimiter, self.next_byte, aborted)
    }
}

/// Scans `bytes` in one SIMD pass and returns quote parity, first even/odd
/// newline offsets, non-blank newline counts, quote-aware bare-CR flags, and non-RFC quote flags.
#[inline]
pub fn scan_chunk_boundary(
    bytes: &[u8],
    delimiter: u8,
    prev_byte: Option<u8>,
    prev_prev_byte: Option<u8>,
    next_byte: Option<u8>,
    tier: Tier,
) -> ChunkBoundaryStats {
    dispatch(
        tier,
        SimdChunkBoundaryTask {
            bytes,
            delimiter,
            prev_byte,
            prev_prev_byte,
            next_byte,
            abort_flag: None,
            is_first_slice: false,
        },
    )
}

/// Cancellable / early-exit variant of [`scan_chunk_boundary`] that polls `abort_flag`
/// every 64 KiB and trips it as soon as a fatal unquoted bare `\r` or non-RFC quote is observed.
#[inline]
#[allow(clippy::too_many_arguments)]
pub fn scan_chunk_boundary_cancellable(
    bytes: &[u8],
    delimiter: u8,
    prev_byte: Option<u8>,
    prev_prev_byte: Option<u8>,
    next_byte: Option<u8>,
    abort_flag: &AtomicBool,
    is_first_slice: bool,
    tier: Tier,
) -> ChunkBoundaryStats {
    dispatch(
        tier,
        SimdChunkBoundaryTask {
            bytes,
            delimiter,
            prev_byte,
            prev_prev_byte,
            next_byte,
            abort_flag: Some(abort_flag),
            is_first_slice,
        },
    )
}

#[cfg(test)]
struct NarrowChunkBoundaryTask<'a>(SimdChunkBoundaryTask<'a>);

#[cfg(test)]
impl SimdTask for NarrowChunkBoundaryTask<'_> {
    type Output = ChunkBoundaryStats;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> ChunkBoundaryStats {
        self.0.run_blocks::<S, Pair32>(simd)
    }
}

/// Test-only entry point exercising the 32-byte (`Pair32`, AVX2/SSE2) chunk
/// boundary branch directly on non-x86 hosts (e.g. Apple Silicon).
#[cfg(test)]
pub(super) fn scan_chunk_boundary_narrow_for_test(
    bytes: &[u8],
    delimiter: u8,
    prev_byte: Option<u8>,
    prev_prev_byte: Option<u8>,
    next_byte: Option<u8>,
    tier: Tier,
) -> ChunkBoundaryStats {
    dispatch(
        tier,
        NarrowChunkBoundaryTask(SimdChunkBoundaryTask {
            bytes,
            delimiter,
            prev_byte,
            prev_prev_byte,
            next_byte,
            abort_flag: None,
            is_first_slice: false,
        }),
    )
}
