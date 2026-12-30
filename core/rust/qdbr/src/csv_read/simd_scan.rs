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
//! through [`crate::kernel::simd::dispatch`] with zero heap allocations and
//! zero out-of-line helpers, guaranteeing full AVX-512 / AVX2 / NEON codegen.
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
}

/// Output of one SIMD structural scan pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScanOutput {
    pub tokens_written: usize,
    pub bytes_consumed: usize,
    pub in_quote: bool,
    pub had_quotes: bool,
    pub is_all_ascii: bool,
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
    let arr = v.to_array();
    // Fold 64 bytes via 8 u64 words so LLVM compiles to scalar/vector OR with no SSE2 fallback.
    // SAFETY: `[u8; 64]` has the exact same layout as `[u64; 8]` and all bit patterns are valid.
    let words: [u64; 8] = unsafe { std::mem::transmute(arr) };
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

/// Extracts set-bit offsets of `delim_or_nl` into `out_ptr`, tagging newline
/// bits with [`NL_BIT`], and returns the updated output pointer.
///
/// # Safety
/// `out_ptr` must have room for at least `delim_or_nl.count_ones()` `u32`
/// writes (up to 64).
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

struct SimdScanTask<'a, const HAS_QUOTES: bool> {
    input: &'a [u8],
    start: usize,
    end: usize,
    delimiter: u8,
    in_quote: bool,
    out_tokens: &'a mut [u32],
}

impl<const HAS_QUOTES: bool> SimdTask for SimdScanTask<'_, HAS_QUOTES> {
    type Output = ScanOutput;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> ScanOutput {
        self.run_with_width(simd, S::HAS_WIDE_BYTES || cfg!(target_arch = "aarch64"))
    }
}

impl<const HAS_QUOTES: bool> SimdScanTask<'_, HAS_QUOTES> {
    #[inline(always)]
    fn run_with_width<S: Isa>(self, simd: S, use_wide: bool) -> ScanOutput {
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
            };
        }
        // Reserve 64 slots of headroom so the inner bit-extraction loop needs zero bounds checks.
        // SAFETY: `out_cap >= 64` so `out_cap - 64 <= out_cap`.
        let safe_out_end = unsafe { out_base.add(out_cap - 64) };
        let mut out_ptr = out_base;

        let mut in_quote_carry: u64 = u64::from(self.in_quote);
        let mut had_quotes = self.in_quote;
        let mut is_all_ascii = true;

        if use_wide {
            let v_delim = u8x64::splat(self.delimiter);
            let v_nl = u8x64::splat(b'\n');
            let v_quote = u8x64::splat(b'"');
            let mut ascii_or = u8x64::splat(0);

            while offset + 64 <= end && out_ptr <= safe_out_end {
                // SAFETY: `offset + 64 <= end <= self.input.len()`.
                let chunk = u8x64::from_array(unsafe {
                    input_ptr.add(offset).cast::<[u8; 64]>().read_unaligned()
                });
                ascii_or |= chunk;

                let delim_mask = simd.places(chunk.simd_eq(v_delim));
                let nl_mask = simd.places(chunk.simd_eq(v_nl));

                if HAS_QUOTES {
                    let quote_mask = simd.places(chunk.simd_eq(v_quote));
                    if (quote_mask | in_quote_carry) == 0 {
                        let bits = delim_mask | nl_mask;
                        if bits != 0 {
                            // SAFETY: `out_ptr <= safe_out_end` guarantees 64 slots.
                            out_ptr =
                                unsafe { extract_tokens_64(bits, nl_mask, offset as u32, out_ptr) };
                        }
                    } else {
                        had_quotes = true;
                        let prev_mask = 0u64.wrapping_sub(in_quote_carry);
                        let in_quote = prefix_xor(quote_mask) ^ prev_mask;
                        in_quote_carry = in_quote >> 63;
                        let valid_delim = delim_mask & !in_quote;
                        let valid_nl = nl_mask & !in_quote;
                        let bits = valid_delim | valid_nl;
                        if bits != 0 {
                            // SAFETY: `out_ptr <= safe_out_end` guarantees 64 slots.
                            out_ptr = unsafe {
                                extract_tokens_64(bits, valid_nl, offset as u32, out_ptr)
                            };
                        }
                    }
                } else {
                    let bits = delim_mask | nl_mask;
                    if bits != 0 {
                        // SAFETY: `out_ptr <= safe_out_end` guarantees 64 slots.
                        out_ptr =
                            unsafe { extract_tokens_64(bits, nl_mask, offset as u32, out_ptr) };
                    }
                }
                offset += 64;
            }

            if !is_ascii_vec64(ascii_or) {
                is_all_ascii = false;
            }

            // SIMD masked tail for remaining < 64 bytes when output buffer still has 64 slots.
            if offset < end && out_ptr <= safe_out_end {
                let rem = end - offset;
                debug_assert!(rem < 64);
                // SAFETY: `offset + rem == end <= self.input.len()`.
                let chunk = unsafe { simd.first_bytes(input_ptr.add(offset), rem) };
                let valid_mask = (1u64 << rem) - 1;
                if !is_ascii_vec64(chunk) {
                    is_all_ascii = false;
                }
                let delim_mask = simd.places(chunk.simd_eq(v_delim)) & valid_mask;
                let nl_mask = simd.places(chunk.simd_eq(v_nl)) & valid_mask;
                if HAS_QUOTES {
                    let quote_mask = simd.places(chunk.simd_eq(v_quote)) & valid_mask;
                    if (quote_mask | in_quote_carry) == 0 {
                        let bits = delim_mask | nl_mask;
                        if bits != 0 {
                            // SAFETY: `out_ptr <= safe_out_end` guarantees 64 slots.
                            out_ptr =
                                unsafe { extract_tokens_64(bits, nl_mask, offset as u32, out_ptr) };
                        }
                    } else {
                        had_quotes = true;
                        let prev_mask = 0u64.wrapping_sub(in_quote_carry);
                        let in_quote = prefix_xor(quote_mask) ^ prev_mask;
                        in_quote_carry = (in_quote >> (rem - 1)) & 1;
                        let valid_delim = delim_mask & !in_quote;
                        let valid_nl = nl_mask & !in_quote;
                        let bits = valid_delim | valid_nl;
                        if bits != 0 {
                            // SAFETY: `out_ptr <= safe_out_end` guarantees 64 slots.
                            out_ptr = unsafe {
                                extract_tokens_64(bits, valid_nl, offset as u32, out_ptr)
                            };
                        }
                    }
                } else {
                    let bits = delim_mask | nl_mask;
                    if bits != 0 {
                        // SAFETY: `out_ptr <= safe_out_end` guarantees 64 slots.
                        out_ptr =
                            unsafe { extract_tokens_64(bits, nl_mask, offset as u32, out_ptr) };
                    }
                }
                offset = end;
            }
        } else {
            // Native 32-byte (AVX2 ymm) / 16-byte (SSE2) path processing 64 bytes per step.
            let v_delim = u8x32::splat(self.delimiter);
            let v_nl = u8x32::splat(b'\n');
            let v_quote = u8x32::splat(b'"');
            let mut ascii_or_lo = u8x32::splat(0);
            let mut ascii_or_hi = u8x32::splat(0);

            while offset + 64 <= end && out_ptr <= safe_out_end {
                // SAFETY: `offset + 64 <= end <= self.input.len()`.
                let lo = u8x32::from_array(unsafe {
                    input_ptr.add(offset).cast::<[u8; 32]>().read_unaligned()
                });
                let hi = u8x32::from_array(unsafe {
                    input_ptr
                        .add(offset + 32)
                        .cast::<[u8; 32]>()
                        .read_unaligned()
                });
                ascii_or_lo |= lo;
                ascii_or_hi |= hi;

                let delim_mask =
                    simd.places(lo.simd_eq(v_delim)) | (simd.places(hi.simd_eq(v_delim)) << 32);
                let nl_mask = simd.places(lo.simd_eq(v_nl)) | (simd.places(hi.simd_eq(v_nl)) << 32);

                if HAS_QUOTES {
                    let quote_mask =
                        simd.places(lo.simd_eq(v_quote)) | (simd.places(hi.simd_eq(v_quote)) << 32);
                    if (quote_mask | in_quote_carry) == 0 {
                        let bits = delim_mask | nl_mask;
                        if bits != 0 {
                            // SAFETY: `out_ptr <= safe_out_end` guarantees 64 slots.
                            out_ptr =
                                unsafe { extract_tokens_64(bits, nl_mask, offset as u32, out_ptr) };
                        }
                    } else {
                        had_quotes = true;
                        let prev_mask = 0u64.wrapping_sub(in_quote_carry);
                        let in_quote = prefix_xor(quote_mask) ^ prev_mask;
                        in_quote_carry = in_quote >> 63;
                        let valid_delim = delim_mask & !in_quote;
                        let valid_nl = nl_mask & !in_quote;
                        let bits = valid_delim | valid_nl;
                        if bits != 0 {
                            // SAFETY: `out_ptr <= safe_out_end` guarantees 64 slots.
                            out_ptr = unsafe {
                                extract_tokens_64(bits, valid_nl, offset as u32, out_ptr)
                            };
                        }
                    }
                } else {
                    let bits = delim_mask | nl_mask;
                    if bits != 0 {
                        // SAFETY: `out_ptr <= safe_out_end` guarantees 64 slots.
                        out_ptr =
                            unsafe { extract_tokens_64(bits, nl_mask, offset as u32, out_ptr) };
                    }
                }
                offset += 64;
            }

            if !is_ascii_vec32(ascii_or_lo, ascii_or_hi) {
                is_all_ascii = false;
            }

            if offset < end && out_ptr <= safe_out_end {
                let rem = end - offset;
                debug_assert!(rem < 64);
                let mut tail_buf = [0u8; 64];
                // SAFETY: `offset + rem == end <= self.input.len()` and `rem < 64`.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        input_ptr.add(offset),
                        tail_buf.as_mut_ptr(),
                        rem,
                    );
                }
                let lo = u8x32::from_slice(&tail_buf[..32]);
                let hi = u8x32::from_slice(&tail_buf[32..64]);
                if !is_ascii_vec32(lo, hi) {
                    is_all_ascii = false;
                }
                let valid_mask = (1u64 << rem) - 1;
                let delim_mask = (simd.places(lo.simd_eq(v_delim))
                    | (simd.places(hi.simd_eq(v_delim)) << 32))
                    & valid_mask;
                let nl_mask = (simd.places(lo.simd_eq(v_nl))
                    | (simd.places(hi.simd_eq(v_nl)) << 32))
                    & valid_mask;
                if HAS_QUOTES {
                    let quote_mask = (simd.places(lo.simd_eq(v_quote))
                        | (simd.places(hi.simd_eq(v_quote)) << 32))
                        & valid_mask;
                    if (quote_mask | in_quote_carry) == 0 {
                        let bits = delim_mask | nl_mask;
                        if bits != 0 {
                            // SAFETY: `out_ptr <= safe_out_end` guarantees 64 slots.
                            out_ptr =
                                unsafe { extract_tokens_64(bits, nl_mask, offset as u32, out_ptr) };
                        }
                    } else {
                        had_quotes = true;
                        let prev_mask = 0u64.wrapping_sub(in_quote_carry);
                        let in_quote = prefix_xor(quote_mask) ^ prev_mask;
                        in_quote_carry = (in_quote >> (rem - 1)) & 1;
                        let valid_delim = delim_mask & !in_quote;
                        let valid_nl = nl_mask & !in_quote;
                        let bits = valid_delim | valid_nl;
                        if bits != 0 {
                            // SAFETY: `out_ptr <= safe_out_end` guarantees 64 slots.
                            out_ptr = unsafe {
                                extract_tokens_64(bits, valid_nl, offset as u32, out_ptr)
                            };
                        }
                    }
                } else {
                    let bits = delim_mask | nl_mask;
                    if bits != 0 {
                        // SAFETY: `out_ptr <= safe_out_end` guarantees 64 slots.
                        out_ptr =
                            unsafe { extract_tokens_64(bits, nl_mask, offset as u32, out_ptr) };
                    }
                }
                offset = end;
            }
        }

        // SAFETY: `out_ptr` advances from `out_base` within `self.out_tokens`.
        let tokens_written = unsafe { out_ptr.offset_from(out_base) as usize };
        ScanOutput {
            tokens_written,
            bytes_consumed: offset - self.start.min(end),
            in_quote: in_quote_carry != 0,
            had_quotes,
            is_all_ascii,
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
            SimdScanTask::<true> {
                input,
                start,
                end,
                delimiter: config.delimiter,
                in_quote,
                out_tokens,
            },
        )
    } else {
        dispatch(
            tier,
            SimdScanTask::<false> {
                input,
                start,
                end,
                delimiter: config.delimiter,
                in_quote: false,
                out_tokens,
            },
        )
    }
}

#[cfg(test)]
struct NarrowScanTask<'a, const HAS_QUOTES: bool>(SimdScanTask<'a, HAS_QUOTES>);

#[cfg(test)]
impl<const HAS_QUOTES: bool> SimdTask for NarrowScanTask<'_, HAS_QUOTES> {
    type Output = ScanOutput;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> ScanOutput {
        self.0.run_with_width(simd, false)
    }
}

/// Test-only entry point exercising the 32-byte (`!use_wide`, AVX2/SSE2) scan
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
            NarrowScanTask(SimdScanTask::<true> {
                input,
                start,
                end,
                delimiter: config.delimiter,
                in_quote,
                out_tokens,
            }),
        )
    } else {
        dispatch(
            tier,
            NarrowScanTask(SimdScanTask::<false> {
                input,
                start,
                end,
                delimiter: config.delimiter,
                in_quote: false,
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
        let len = self.bytes.len();
        let ptr = self.bytes.as_ptr();
        let mut offset = 0usize;
        let mut parity: u64 = 0;

        if S::HAS_WIDE_BYTES || cfg!(target_arch = "aarch64") {
            let v_quote = u8x64::splat(b'"');
            while offset + 128 <= len {
                // SAFETY: `offset + 128 <= len`.
                let c0 = u8x64::from_array(unsafe {
                    ptr.add(offset).cast::<[u8; 64]>().read_unaligned()
                });
                let c1 = u8x64::from_array(unsafe {
                    ptr.add(offset + 64).cast::<[u8; 64]>().read_unaligned()
                });
                let m0 = simd.places(c0.simd_eq(v_quote));
                let m1 = simd.places(c1.simd_eq(v_quote));
                parity ^= m0 ^ m1;
                offset += 128;
            }
            if offset + 64 <= len {
                // SAFETY: `offset + 64 <= len`.
                let c0 = u8x64::from_array(unsafe {
                    ptr.add(offset).cast::<[u8; 64]>().read_unaligned()
                });
                parity ^= simd.places(c0.simd_eq(v_quote));
                offset += 64;
            }
            if offset < len {
                let rem = len - offset;
                // SAFETY: `offset + rem == len`.
                let c0 = unsafe { simd.first_bytes(ptr.add(offset), rem) };
                let valid = (1u64 << rem) - 1;
                parity ^= simd.places(c0.simd_eq(v_quote)) & valid;
            }
        } else {
            let v_quote = u8x32::splat(b'"');
            while offset + 64 <= len {
                // SAFETY: `offset + 64 <= len`.
                let lo = u8x32::from_array(unsafe {
                    ptr.add(offset).cast::<[u8; 32]>().read_unaligned()
                });
                let hi = u8x32::from_array(unsafe {
                    ptr.add(offset + 32).cast::<[u8; 32]>().read_unaligned()
                });
                let m = simd.places(lo.simd_eq(v_quote)) | (simd.places(hi.simd_eq(v_quote)) << 32);
                parity ^= m;
                offset += 64;
            }
            if offset < len {
                let rem = len - offset;
                let mut tail_buf = [0u8; 64];
                // SAFETY: `offset + rem == len` and `rem < 64`.
                unsafe {
                    std::ptr::copy_nonoverlapping(ptr.add(offset), tail_buf.as_mut_ptr(), rem);
                }
                let lo = u8x32::from_slice(&tail_buf[..32]);
                let hi = u8x32::from_slice(&tail_buf[32..64]);
                let valid = (1u64 << rem) - 1;
                let m = (simd.places(lo.simd_eq(v_quote))
                    | (simd.places(hi.simd_eq(v_quote)) << 32))
                    & valid;
                parity ^= m;
            }
        }
        (parity.count_ones() & 1) as u8
    }
}

/// Returns the quote parity (`0` for even, `1` for odd) over `bytes`.
#[inline]
pub fn scan_quote_parity(bytes: &[u8], tier: Tier) -> u8 {
    dispatch(tier, SimdQuoteParityTask { bytes })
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
        let len = self.bytes.len();
        let ptr = self.bytes.as_ptr();
        let mut offset = 0usize;
        let mut in_quote_carry = u64::from(self.start_in_quote);

        if S::HAS_WIDE_BYTES || cfg!(target_arch = "aarch64") {
            let v_nl = u8x64::splat(b'\n');
            let v_quote = u8x64::splat(b'"');
            while offset + 64 <= len {
                // SAFETY: `offset + 64 <= len`.
                let chunk = u8x64::from_array(unsafe {
                    ptr.add(offset).cast::<[u8; 64]>().read_unaligned()
                });
                let nl_mask = simd.places(chunk.simd_eq(v_nl));
                let valid_nl = if HAS_QUOTES {
                    let quote_mask = simd.places(chunk.simd_eq(v_quote));
                    if (quote_mask | in_quote_carry) == 0 {
                        nl_mask
                    } else {
                        let prev_mask = 0u64.wrapping_sub(in_quote_carry);
                        let in_quote = prefix_xor(quote_mask) ^ prev_mask;
                        in_quote_carry = in_quote >> 63;
                        nl_mask & !in_quote
                    }
                } else {
                    nl_mask
                };
                if valid_nl != 0 {
                    return Some(offset + valid_nl.trailing_zeros() as usize);
                }
                offset += 64;
            }
            if offset < len {
                let rem = len - offset;
                // SAFETY: `offset + rem == len`.
                let chunk = unsafe { simd.first_bytes(ptr.add(offset), rem) };
                let valid_mask = (1u64 << rem) - 1;
                let nl_mask = simd.places(chunk.simd_eq(v_nl)) & valid_mask;
                let valid_nl = if HAS_QUOTES {
                    let quote_mask = simd.places(chunk.simd_eq(v_quote)) & valid_mask;
                    let prev_mask = 0u64.wrapping_sub(in_quote_carry);
                    let in_quote = prefix_xor(quote_mask) ^ prev_mask;
                    nl_mask & !in_quote
                } else {
                    nl_mask
                };
                if valid_nl != 0 {
                    return Some(offset + valid_nl.trailing_zeros() as usize);
                }
            }
        } else {
            let v_nl = u8x32::splat(b'\n');
            let v_quote = u8x32::splat(b'"');
            while offset + 64 <= len {
                // SAFETY: `offset + 64 <= len`.
                let lo = u8x32::from_array(unsafe {
                    ptr.add(offset).cast::<[u8; 32]>().read_unaligned()
                });
                let hi = u8x32::from_array(unsafe {
                    ptr.add(offset + 32).cast::<[u8; 32]>().read_unaligned()
                });
                let nl_mask = simd.places(lo.simd_eq(v_nl)) | (simd.places(hi.simd_eq(v_nl)) << 32);
                let valid_nl = if HAS_QUOTES {
                    let quote_mask =
                        simd.places(lo.simd_eq(v_quote)) | (simd.places(hi.simd_eq(v_quote)) << 32);
                    if (quote_mask | in_quote_carry) == 0 {
                        nl_mask
                    } else {
                        let prev_mask = 0u64.wrapping_sub(in_quote_carry);
                        let in_quote = prefix_xor(quote_mask) ^ prev_mask;
                        in_quote_carry = in_quote >> 63;
                        nl_mask & !in_quote
                    }
                } else {
                    nl_mask
                };
                if valid_nl != 0 {
                    return Some(offset + valid_nl.trailing_zeros() as usize);
                }
                offset += 64;
            }
            if offset < len {
                let rem = len - offset;
                let mut tail_buf = [0u8; 64];
                // SAFETY: `offset + rem == len` and `rem < 64`.
                unsafe {
                    std::ptr::copy_nonoverlapping(ptr.add(offset), tail_buf.as_mut_ptr(), rem);
                }
                let lo = u8x32::from_slice(&tail_buf[..32]);
                let hi = u8x32::from_slice(&tail_buf[32..64]);
                let valid_mask = (1u64 << rem) - 1;
                let nl_mask = (simd.places(lo.simd_eq(v_nl))
                    | (simd.places(hi.simd_eq(v_nl)) << 32))
                    & valid_mask;
                let valid_nl = if HAS_QUOTES {
                    let quote_mask = (simd.places(lo.simd_eq(v_quote))
                        | (simd.places(hi.simd_eq(v_quote)) << 32))
                        & valid_mask;
                    let prev_mask = 0u64.wrapping_sub(in_quote_carry);
                    let in_quote = prefix_xor(quote_mask) ^ prev_mask;
                    nl_mask & !in_quote
                } else {
                    nl_mask
                };
                if valid_nl != 0 {
                    return Some(offset + valid_nl.trailing_zeros() as usize);
                }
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
        let len = self.bytes.len();
        let ptr = self.bytes.as_ptr();
        let mut offset = 0usize;
        let mut in_quote_carry = u64::from(self.start_in_quote);
        let mut last_nl: Option<usize> = None;

        if S::HAS_WIDE_BYTES || cfg!(target_arch = "aarch64") {
            let v_nl = u8x64::splat(b'\n');
            let v_quote = u8x64::splat(b'"');
            while offset + 64 <= len {
                // SAFETY: `offset + 64 <= len`.
                let chunk = u8x64::from_array(unsafe {
                    ptr.add(offset).cast::<[u8; 64]>().read_unaligned()
                });
                let nl_mask = simd.places(chunk.simd_eq(v_nl));
                let valid_nl = if HAS_QUOTES {
                    let quote_mask = simd.places(chunk.simd_eq(v_quote));
                    if (quote_mask | in_quote_carry) == 0 {
                        nl_mask
                    } else {
                        let prev_mask = 0u64.wrapping_sub(in_quote_carry);
                        let in_quote = prefix_xor(quote_mask) ^ prev_mask;
                        in_quote_carry = in_quote >> 63;
                        nl_mask & !in_quote
                    }
                } else {
                    nl_mask
                };
                if valid_nl != 0 {
                    last_nl = Some(offset + (63 - valid_nl.leading_zeros() as usize));
                }
                offset += 64;
            }
            if offset < len {
                let rem = len - offset;
                // SAFETY: `offset + rem == len`.
                let chunk = unsafe { simd.first_bytes(ptr.add(offset), rem) };
                let valid_mask = (1u64 << rem) - 1;
                let nl_mask = simd.places(chunk.simd_eq(v_nl)) & valid_mask;
                let valid_nl = if HAS_QUOTES {
                    let quote_mask = simd.places(chunk.simd_eq(v_quote)) & valid_mask;
                    let prev_mask = 0u64.wrapping_sub(in_quote_carry);
                    let in_quote = prefix_xor(quote_mask) ^ prev_mask;
                    in_quote_carry = (in_quote >> (rem - 1)) & 1;
                    nl_mask & !in_quote
                } else {
                    nl_mask
                };
                if valid_nl != 0 {
                    last_nl = Some(offset + (63 - valid_nl.leading_zeros() as usize));
                }
            }
        } else {
            let v_nl = u8x32::splat(b'\n');
            let v_quote = u8x32::splat(b'"');
            while offset + 64 <= len {
                // SAFETY: `offset + 64 <= len`.
                let lo = u8x32::from_array(unsafe {
                    ptr.add(offset).cast::<[u8; 32]>().read_unaligned()
                });
                let hi = u8x32::from_array(unsafe {
                    ptr.add(offset + 32).cast::<[u8; 32]>().read_unaligned()
                });
                let nl_mask = simd.places(lo.simd_eq(v_nl)) | (simd.places(hi.simd_eq(v_nl)) << 32);
                let valid_nl = if HAS_QUOTES {
                    let quote_mask =
                        simd.places(lo.simd_eq(v_quote)) | (simd.places(hi.simd_eq(v_quote)) << 32);
                    if (quote_mask | in_quote_carry) == 0 {
                        nl_mask
                    } else {
                        let prev_mask = 0u64.wrapping_sub(in_quote_carry);
                        let in_quote = prefix_xor(quote_mask) ^ prev_mask;
                        in_quote_carry = in_quote >> 63;
                        nl_mask & !in_quote
                    }
                } else {
                    nl_mask
                };
                if valid_nl != 0 {
                    last_nl = Some(offset + (63 - valid_nl.leading_zeros() as usize));
                }
                offset += 64;
            }
            if offset < len {
                let rem = len - offset;
                let mut tail_buf = [0u8; 64];
                // SAFETY: `offset + rem == len` and `rem < 64`.
                unsafe {
                    std::ptr::copy_nonoverlapping(ptr.add(offset), tail_buf.as_mut_ptr(), rem);
                }
                let lo = u8x32::from_slice(&tail_buf[..32]);
                let hi = u8x32::from_slice(&tail_buf[32..64]);
                let valid_mask = (1u64 << rem) - 1;
                let nl_mask = (simd.places(lo.simd_eq(v_nl))
                    | (simd.places(hi.simd_eq(v_nl)) << 32))
                    & valid_mask;
                let valid_nl = if HAS_QUOTES {
                    let quote_mask = (simd.places(lo.simd_eq(v_quote))
                        | (simd.places(hi.simd_eq(v_quote)) << 32))
                        & valid_mask;
                    let prev_mask = 0u64.wrapping_sub(in_quote_carry);
                    let in_quote = prefix_xor(quote_mask) ^ prev_mask;
                    in_quote_carry = (in_quote >> (rem - 1)) & 1;
                    nl_mask & !in_quote
                } else {
                    nl_mask
                };
                if valid_nl != 0 {
                    last_nl = Some(offset + (63 - valid_nl.leading_zeros() as usize));
                }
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
        self.run_with_width(simd, S::HAS_WIDE_BYTES || cfg!(target_arch = "aarch64"))
    }
}

impl SimdChunkBoundaryTask<'_> {
    #[inline(always)]
    fn run_with_width<S: Isa>(self, simd: S, use_wide: bool) -> ChunkBoundaryStats {
        let len = self.bytes.len();
        if len == 0 {
            return ChunkBoundaryStats::default();
        }
        let ptr = self.bytes.as_ptr();
        let mut offset = 0usize;
        let mut in_quote_carry = 0u64;
        let mut first_even_nl: Option<usize> = None;
        let mut first_odd_nl: Option<usize> = None;
        let mut even_nl_count = 0u64;
        let mut odd_nl_count = 0u64;
        let mut had_quotes = false;
        let mut had_bare_cr_even = false;
        let mut had_bare_cr_odd = false;
        let mut had_non_rfc_quote_even = false;
        let mut had_non_rfc_quote_odd = false;
        let mut aborted = false;

        let mut prev_is_soq: u64 = match self.prev_byte {
            None => 1,
            Some(b) if b == self.delimiter || b == b'\n' || b == b'\r' || b == b'"' => 1,
            Some(_) => 0,
        };
        let mut prev_was_nl: u64 = match self.prev_byte {
            None | Some(b'\n') => 1,
            Some(_) => 0,
        };
        let mut prev_was_nl_cr: u64 = match (self.prev_prev_byte, self.prev_byte) {
            (None | Some(b'\n'), Some(b'\r')) => 1,
            _ => 0,
        };
        let mut prev_ended_with_cr = false;
        let mut prev_close_even = false;
        let mut prev_close_odd = false;

        #[allow(clippy::too_many_arguments)]
        #[inline(always)]
        fn process_masks(
            offset: usize,
            chunk_len: usize,
            quote_mask: u64,
            nl_mask: u64,
            cr_mask: u64,
            delim_mask: u64,
            in_quote_carry: &mut u64,
            first_even_nl: &mut Option<usize>,
            first_odd_nl: &mut Option<usize>,
            even_nl_count: &mut u64,
            odd_nl_count: &mut u64,
            had_quotes: &mut bool,
            had_bare_cr_even: &mut bool,
            had_bare_cr_odd: &mut bool,
            had_non_rfc_quote_even: &mut bool,
            had_non_rfc_quote_odd: &mut bool,
            prev_is_soq: &mut u64,
            prev_was_nl: &mut u64,
            prev_was_nl_cr: &mut u64,
            prev_ended_with_cr: &mut bool,
            prev_close_even: &mut bool,
            prev_close_odd: &mut bool,
        ) {
            let valid_mask = if chunk_len == 64 {
                !0u64
            } else {
                (1u64 << chunk_len) - 1
            };
            let last_shift = chunk_len - 1;
            let sep_or_quote = delim_mask | nl_mask | cr_mask | quote_mask;

            // A trailing `\r` from the previous chunk is never `"` so its quote state equals
            // `*in_quote_carry` before this chunk updates `*in_quote_carry`.
            if *prev_ended_with_cr && (nl_mask & 1) == 0 {
                if *in_quote_carry == 0 {
                    *had_bare_cr_even = true;
                } else {
                    *had_bare_cr_odd = true;
                }
            }
            if *prev_close_even && (sep_or_quote & 1) == 0 {
                *had_non_rfc_quote_even = true;
            }
            if *prev_close_odd && (sep_or_quote & 1) == 0 {
                *had_non_rfc_quote_odd = true;
            }

            // Bare CR mask for bytes 0..chunk_len-1; last byte carries to next chunk / next_byte.
            let inner_mask = valid_mask >> 1;
            let bare_cr = cr_mask & inner_mask & !(nl_mask >> 1);
            *prev_ended_with_cr = ((cr_mask >> last_shift) & 1) != 0;

            // Identify non-blank newlines (a blank line is `\n` preceded by SOF/`\n` or SOF/`\n`+`\r`).
            let after_nl = ((nl_mask << 1) | *prev_was_nl) & valid_mask;
            let nl_then_cr = after_nl & cr_mask;
            let after_nl_cr = ((nl_then_cr << 1) | *prev_was_nl_cr) & valid_mask;
            let nonblank_nl = nl_mask & !(after_nl | after_nl_cr);
            *prev_was_nl = (nl_mask >> last_shift) & 1;
            *prev_was_nl_cr = (nl_then_cr >> last_shift) & 1;

            if (quote_mask | *in_quote_carry) == 0 {
                if bare_cr != 0 {
                    *had_bare_cr_even = true;
                }
                if nl_mask != 0 {
                    if first_even_nl.is_none() {
                        *first_even_nl = Some(offset + nl_mask.trailing_zeros() as usize);
                    }
                    *even_nl_count += nonblank_nl.count_ones() as u64;
                }
                *prev_close_even = false;
                *prev_close_odd = false;
            } else {
                *had_quotes |= quote_mask != 0;
                let prev_mask = 0u64.wrapping_sub(*in_quote_carry);
                let in_quote = (prefix_xor(quote_mask) ^ prev_mask) & valid_mask;
                *in_quote_carry = (in_quote >> last_shift) & 1;

                if bare_cr != 0 {
                    if (bare_cr & !in_quote) != 0 {
                        *had_bare_cr_even = true;
                    }
                    if (bare_cr & in_quote) != 0 {
                        *had_bare_cr_odd = true;
                    }
                }

                if nl_mask != 0 {
                    let even_nl = nl_mask & !in_quote;
                    if even_nl != 0 {
                        if first_even_nl.is_none() {
                            *first_even_nl = Some(offset + even_nl.trailing_zeros() as usize);
                        }
                        *even_nl_count += (nonblank_nl & !in_quote).count_ones() as u64;
                    }
                    let odd_nl = nl_mask & in_quote;
                    if odd_nl != 0 {
                        if first_odd_nl.is_none() {
                            *first_odd_nl = Some(offset + odd_nl.trailing_zeros() as usize);
                        }
                        *odd_nl_count += (nonblank_nl & in_quote).count_ones() as u64;
                    }
                }

                if quote_mask != 0 {
                    let after_soq = ((sep_or_quote << 1) | *prev_is_soq) & valid_mask;
                    let before_soq = (sep_or_quote >> 1) | (1u64 << last_shift);

                    let open_even = quote_mask & in_quote;
                    let close_even = quote_mask & !in_quote;
                    if ((open_even & !after_soq) | (close_even & !before_soq)) != 0 {
                        *had_non_rfc_quote_even = true;
                    }
                    *prev_close_even = ((close_even >> last_shift) & 1) != 0;

                    let open_odd = quote_mask & !in_quote;
                    let close_odd = quote_mask & in_quote;
                    if ((open_odd & !after_soq) | (close_odd & !before_soq)) != 0 {
                        *had_non_rfc_quote_odd = true;
                    }
                    *prev_close_odd = ((close_odd >> last_shift) & 1) != 0;
                } else {
                    *prev_close_even = false;
                    *prev_close_odd = false;
                }
            }

            *prev_is_soq = (sep_or_quote >> last_shift) & 1;
        }

        #[inline(always)]
        fn should_abort(
            abort_flag: Option<&AtomicBool>,
            is_first_slice: bool,
            had_bare_cr_even: bool,
            had_bare_cr_odd: bool,
            had_non_rfc_quote_even: bool,
            had_non_rfc_quote_odd: bool,
        ) -> bool {
            let Some(flag) = abort_flag else {
                return false;
            };
            if flag.load(Ordering::Relaxed) {
                return true;
            }
            let even_bad = had_bare_cr_even || had_non_rfc_quote_even;
            let odd_bad = had_bare_cr_odd || had_non_rfc_quote_odd;
            if (is_first_slice && even_bad) || (!is_first_slice && even_bad && odd_bad) {
                flag.store(true, Ordering::Relaxed);
                return true;
            }
            false
        }

        if use_wide {
            let v_nl = u8x64::splat(b'\n');
            let v_cr = u8x64::splat(b'\r');
            let v_quote = u8x64::splat(b'"');
            let v_delim = u8x64::splat(self.delimiter);
            while offset + 64 <= len {
                if (offset & 0xFFFF) == 0
                    && should_abort(
                        self.abort_flag,
                        self.is_first_slice,
                        had_bare_cr_even,
                        had_bare_cr_odd,
                        had_non_rfc_quote_even,
                        had_non_rfc_quote_odd,
                    )
                {
                    aborted = true;
                    break;
                }
                // SAFETY: `offset + 64 <= len`.
                let chunk = u8x64::from_array(unsafe {
                    ptr.add(offset).cast::<[u8; 64]>().read_unaligned()
                });
                let quote_mask = simd.places(chunk.simd_eq(v_quote));
                let nl_mask = simd.places(chunk.simd_eq(v_nl));
                let cr_mask = simd.places(chunk.simd_eq(v_cr));
                let delim_mask = simd.places(chunk.simd_eq(v_delim));
                process_masks(
                    offset,
                    64,
                    quote_mask,
                    nl_mask,
                    cr_mask,
                    delim_mask,
                    &mut in_quote_carry,
                    &mut first_even_nl,
                    &mut first_odd_nl,
                    &mut even_nl_count,
                    &mut odd_nl_count,
                    &mut had_quotes,
                    &mut had_bare_cr_even,
                    &mut had_bare_cr_odd,
                    &mut had_non_rfc_quote_even,
                    &mut had_non_rfc_quote_odd,
                    &mut prev_is_soq,
                    &mut prev_was_nl,
                    &mut prev_was_nl_cr,
                    &mut prev_ended_with_cr,
                    &mut prev_close_even,
                    &mut prev_close_odd,
                );
                offset += 64;
            }
            if !aborted && offset < len {
                let rem = len - offset;
                // SAFETY: `offset + rem == len`.
                let chunk = unsafe { simd.first_bytes(ptr.add(offset), rem) };
                let valid_mask = (1u64 << rem) - 1;
                let quote_mask = simd.places(chunk.simd_eq(v_quote)) & valid_mask;
                let nl_mask = simd.places(chunk.simd_eq(v_nl)) & valid_mask;
                let cr_mask = simd.places(chunk.simd_eq(v_cr)) & valid_mask;
                let delim_mask = simd.places(chunk.simd_eq(v_delim)) & valid_mask;
                process_masks(
                    offset,
                    rem,
                    quote_mask,
                    nl_mask,
                    cr_mask,
                    delim_mask,
                    &mut in_quote_carry,
                    &mut first_even_nl,
                    &mut first_odd_nl,
                    &mut even_nl_count,
                    &mut odd_nl_count,
                    &mut had_quotes,
                    &mut had_bare_cr_even,
                    &mut had_bare_cr_odd,
                    &mut had_non_rfc_quote_even,
                    &mut had_non_rfc_quote_odd,
                    &mut prev_is_soq,
                    &mut prev_was_nl,
                    &mut prev_was_nl_cr,
                    &mut prev_ended_with_cr,
                    &mut prev_close_even,
                    &mut prev_close_odd,
                );
            }
        } else {
            let v_nl = u8x32::splat(b'\n');
            let v_cr = u8x32::splat(b'\r');
            let v_quote = u8x32::splat(b'"');
            let v_delim = u8x32::splat(self.delimiter);
            while offset + 64 <= len {
                if (offset & 0xFFFF) == 0
                    && should_abort(
                        self.abort_flag,
                        self.is_first_slice,
                        had_bare_cr_even,
                        had_bare_cr_odd,
                        had_non_rfc_quote_even,
                        had_non_rfc_quote_odd,
                    )
                {
                    aborted = true;
                    break;
                }
                // SAFETY: `offset + 64 <= len`.
                let lo = u8x32::from_array(unsafe {
                    ptr.add(offset).cast::<[u8; 32]>().read_unaligned()
                });
                let hi = u8x32::from_array(unsafe {
                    ptr.add(offset + 32).cast::<[u8; 32]>().read_unaligned()
                });
                let quote_mask =
                    simd.places(lo.simd_eq(v_quote)) | (simd.places(hi.simd_eq(v_quote)) << 32);
                let nl_mask = simd.places(lo.simd_eq(v_nl)) | (simd.places(hi.simd_eq(v_nl)) << 32);
                let cr_mask = simd.places(lo.simd_eq(v_cr)) | (simd.places(hi.simd_eq(v_cr)) << 32);
                let delim_mask =
                    simd.places(lo.simd_eq(v_delim)) | (simd.places(hi.simd_eq(v_delim)) << 32);
                process_masks(
                    offset,
                    64,
                    quote_mask,
                    nl_mask,
                    cr_mask,
                    delim_mask,
                    &mut in_quote_carry,
                    &mut first_even_nl,
                    &mut first_odd_nl,
                    &mut even_nl_count,
                    &mut odd_nl_count,
                    &mut had_quotes,
                    &mut had_bare_cr_even,
                    &mut had_bare_cr_odd,
                    &mut had_non_rfc_quote_even,
                    &mut had_non_rfc_quote_odd,
                    &mut prev_is_soq,
                    &mut prev_was_nl,
                    &mut prev_was_nl_cr,
                    &mut prev_ended_with_cr,
                    &mut prev_close_even,
                    &mut prev_close_odd,
                );
                offset += 64;
            }
            if !aborted && offset < len {
                let rem = len - offset;
                let mut tail_buf = [0u8; 64];
                // SAFETY: `offset + rem == len` and `rem < 64`.
                unsafe {
                    std::ptr::copy_nonoverlapping(ptr.add(offset), tail_buf.as_mut_ptr(), rem);
                }
                let lo = u8x32::from_slice(&tail_buf[..32]);
                let hi = u8x32::from_slice(&tail_buf[32..64]);
                let valid_mask = (1u64 << rem) - 1;
                let quote_mask = (simd.places(lo.simd_eq(v_quote))
                    | (simd.places(hi.simd_eq(v_quote)) << 32))
                    & valid_mask;
                let nl_mask = (simd.places(lo.simd_eq(v_nl))
                    | (simd.places(hi.simd_eq(v_nl)) << 32))
                    & valid_mask;
                let cr_mask = (simd.places(lo.simd_eq(v_cr))
                    | (simd.places(hi.simd_eq(v_cr)) << 32))
                    & valid_mask;
                let delim_mask = (simd.places(lo.simd_eq(v_delim))
                    | (simd.places(hi.simd_eq(v_delim)) << 32))
                    & valid_mask;
                process_masks(
                    offset,
                    rem,
                    quote_mask,
                    nl_mask,
                    cr_mask,
                    delim_mask,
                    &mut in_quote_carry,
                    &mut first_even_nl,
                    &mut first_odd_nl,
                    &mut even_nl_count,
                    &mut odd_nl_count,
                    &mut had_quotes,
                    &mut had_bare_cr_even,
                    &mut had_bare_cr_odd,
                    &mut had_non_rfc_quote_even,
                    &mut had_non_rfc_quote_odd,
                    &mut prev_is_soq,
                    &mut prev_was_nl,
                    &mut prev_was_nl_cr,
                    &mut prev_ended_with_cr,
                    &mut prev_close_even,
                    &mut prev_close_odd,
                );
            }
        }

        if !aborted {
            if prev_ended_with_cr && self.next_byte != Some(b'\n') {
                if in_quote_carry == 0 {
                    had_bare_cr_even = true;
                } else {
                    had_bare_cr_odd = true;
                }
            }
            let next_is_soq = match self.next_byte {
                None => true,
                Some(b) => b == self.delimiter || b == b'\n' || b == b'\r' || b == b'"',
            };
            if prev_close_even && !next_is_soq {
                had_non_rfc_quote_even = true;
            }
            if prev_close_odd && !next_is_soq {
                had_non_rfc_quote_odd = true;
            }
        }

        ChunkBoundaryStats {
            quote_parity: (in_quote_carry & 1) as u8,
            first_even_nl,
            first_odd_nl,
            even_nl_count,
            odd_nl_count,
            had_quotes,
            had_bare_cr_even,
            had_bare_cr_odd,
            had_non_rfc_quote_even,
            had_non_rfc_quote_odd,
            aborted,
        }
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
        self.0.run_with_width(simd, false)
    }
}

/// Test-only entry point exercising the 32-byte (`!use_wide`, AVX2/SSE2) chunk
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
