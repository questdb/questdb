//! Fast SIMD ASCII checks for Parquet `VARCHAR_SLICE` decoders.

use std::simd::cmp::SimdPartialOrd;
use std::simd::num::SimdUint;
use std::simd::Simd;

use crate::kernel::simd::Tier;
#[cfg(any(target_arch = "x86_64", test))]
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};

/// Returns whether every byte in `bytes` (which has length `< 16`) is ASCII (`< 0x80`).
#[inline(always)]
pub(crate) fn is_ascii_short(bytes: &[u8]) -> bool {
    let len = bytes.len();
    debug_assert!(len < 16);
    if len >= 8 {
        // SAFETY: `8 <= len < 16`, so both overlapping 8-byte unaligned loads lie in `bytes`.
        let a = unsafe { bytes.as_ptr().cast::<u64>().read_unaligned() };
        let b = unsafe { bytes.as_ptr().add(len - 8).cast::<u64>().read_unaligned() };
        return ((a | b) & 0x8080_8080_8080_8080) == 0;
    }
    if len >= 4 {
        // SAFETY: `4 <= len < 8`, so both overlapping 4-byte unaligned loads lie in `bytes`.
        let a = unsafe { bytes.as_ptr().cast::<u32>().read_unaligned() };
        let b = unsafe { bytes.as_ptr().add(len - 4).cast::<u32>().read_unaligned() };
        return ((a | b) & 0x8080_8080) == 0;
    }
    if len == 0 {
        return true;
    }
    // SAFETY: `1 <= len <= 3`, so offsets `0`, `len >> 1`, and `len - 1` cover every byte.
    let ptr = bytes.as_ptr();
    let or = unsafe { *ptr | *ptr.add(len >> 1) | *ptr.add(len - 1) };
    (or & 0x80) == 0
}

/// Returns whether every byte in `bytes` (length `16..32`) is ASCII (`< 0x80`).
#[inline(always)]
fn is_ascii_16_31(bytes: &[u8]) -> bool {
    let len = bytes.len();
    debug_assert!((16..32).contains(&len));
    // SAFETY: `16 <= len < 32`, so both overlapping 16-byte loads lie in `bytes`.
    let a = unsafe { bytes.as_ptr().cast::<[u64; 2]>().read_unaligned() };
    let b = unsafe {
        bytes
            .as_ptr()
            .add(len - 16)
            .cast::<[u64; 2]>()
            .read_unaligned()
    };
    (((a[0] | b[0]) | (a[1] | b[1])) & 0x8080_8080_8080_8080) == 0
}

#[inline(always)]
fn chunk_has_non_ascii<const N: usize>(v: Simd<u8, N>) -> bool {
    v.cast::<i8>().simd_lt(Simd::splat(0)).any()
}

/// Vectorized ASCII scan for slices of at least 32 bytes.
///
/// Uses a 2x64-byte unrolled SIMD OR loop with periodic early exit every 1 KiB so
/// non-ASCII pages abort promptly while pure-ASCII buffers run at memory bandwidth.
#[inline(always)]
fn is_ascii_wide_impl(bytes: &[u8]) -> bool {
    let len = bytes.len();
    debug_assert!(len >= 32);
    let ptr = bytes.as_ptr();
    if len < 64 {
        // SAFETY: `32 <= len < 64`, so both overlapping 32-byte loads lie in `bytes`.
        let a = unsafe { ptr.cast::<[u8; 32]>().read_unaligned() };
        let b = unsafe { ptr.add(len - 32).cast::<[u8; 32]>().read_unaligned() };
        let or = Simd::from_array(a) | Simd::from_array(b);
        return !chunk_has_non_ascii(or);
    }

    let mut offset = 0usize;
    let end_128 = len & !127;
    while offset < end_128 {
        let mut acc0 = Simd::<u8, 64>::splat(0);
        let mut acc1 = Simd::<u8, 64>::splat(0);
        let block_end = (offset + 1024).min(end_128);
        while offset < block_end {
            // SAFETY: `offset + 128 <= end_128 <= len`.
            let c0 = unsafe { ptr.add(offset).cast::<[u8; 64]>().read_unaligned() };
            let c1 = unsafe { ptr.add(offset + 64).cast::<[u8; 64]>().read_unaligned() };
            acc0 |= Simd::from_array(c0);
            acc1 |= Simd::from_array(c1);
            offset += 128;
        }
        if chunk_has_non_ascii(acc0 | acc1) {
            return false;
        }
    }

    let mut tail = Simd::<u8, 64>::splat(0);
    if offset + 64 <= len {
        // SAFETY: `offset + 64 <= len`.
        let c = unsafe { ptr.add(offset).cast::<[u8; 64]>().read_unaligned() };
        tail |= Simd::from_array(c);
    }
    // Overlapping final 64-byte load covers any trailing `1..64` bytes branchlessly.
    // SAFETY: `len >= 64`.
    let last = unsafe { ptr.add(len - 64).cast::<[u8; 64]>().read_unaligned() };
    tail |= Simd::from_array(last);
    !chunk_has_non_ascii(tail)
}

#[cfg(any(target_arch = "x86_64", test))]
struct IsAsciiWide<'a>(&'a [u8]);

#[cfg(any(target_arch = "x86_64", test))]
impl SimdTask for IsAsciiWide<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> bool {
        is_ascii_wide_impl(self.0)
    }
}

/// Returns whether every byte in `bytes` is ASCII (`< 0x80`) without re-dispatching on `Tier`.
/// Intended for callers already inside a `SimdTask::run` target-feature region so the 2x64B SIMD
/// loop inherits the enclosing AVX-512 / AVX2 / NEON features directly.
#[inline(always)]
pub(crate) fn is_ascii_bytes_inline(bytes: &[u8]) -> bool {
    let len = bytes.len();
    if len < 16 {
        return is_ascii_short(bytes);
    }
    if len < 32 {
        return is_ascii_16_31(bytes);
    }
    is_ascii_wide_impl(bytes)
}

/// Returns whether every byte in `bytes` is ASCII (`< 0x80`), dispatching wide scans on `tier`.
#[inline(always)]
pub(crate) fn is_ascii_bytes_with_tier(bytes: &[u8], tier: Tier) -> bool {
    let len = bytes.len();
    if len < 16 {
        return is_ascii_short(bytes);
    }
    if len < 32 {
        return is_ascii_16_31(bytes);
    }
    #[cfg(all(target_arch = "aarch64", not(test)))]
    {
        let _ = tier;
        is_ascii_wide_impl(bytes)
    }
    #[cfg(any(target_arch = "x86_64", test))]
    {
        dispatch(tier, IsAsciiWide(bytes))
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64", test)))]
    {
        let _ = tier;
        is_ascii_wide_impl(bytes)
    }
}

/// Returns whether every byte in `bytes` is ASCII (`< 0x80`).
#[inline(always)]
pub(crate) fn is_ascii_bytes(bytes: &[u8]) -> bool {
    let len = bytes.len();
    if len < 16 {
        return is_ascii_short(bytes);
    }
    if len < 32 {
        return is_ascii_16_31(bytes);
    }
    #[cfg(target_arch = "aarch64")]
    {
        is_ascii_wide_impl(bytes)
    }
    #[cfg(not(target_arch = "aarch64"))]
    {
        is_ascii_bytes_with_tier(bytes, Tier::detect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ascii_check_covers_all_lengths_and_positions() {
        for tier in crate::kernel::simd::Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
        {
            // Test every length 0..=300 and key boundaries around 1 KiB.
            let mut lens: Vec<usize> = (0..=300).collect();
            lens.extend_from_slice(&[511, 512, 513, 1023, 1024, 1025, 1100, 2048, 2500]);
            for &len in &lens {
                let mut buf = vec![b'a'; len];
                assert!(
                    is_ascii_bytes_with_tier(&buf, tier),
                    "pure ASCII len={len} tier={tier:?}"
                );
                assert!(is_ascii_bytes(&buf), "pure ASCII len={len}");
                if len == 0 {
                    continue;
                }
                // Check every non-ASCII position on short buffers, and boundary positions on long ones.
                let positions: Vec<usize> = if len <= 140 {
                    (0..len).collect()
                } else {
                    vec![
                        0,
                        1,
                        7,
                        8,
                        15,
                        16,
                        31,
                        32,
                        63,
                        64,
                        127,
                        128,
                        len / 2,
                        len - 65,
                        len - 64,
                        len - 32,
                        len - 16,
                        len - 2,
                        len - 1,
                    ]
                };
                for pos in positions {
                    if pos < len {
                        buf[pos] = 0x80;
                        assert!(
                            !is_ascii_bytes_with_tier(&buf, tier),
                            "non-ASCII 0x80 at pos={pos} len={len} tier={tier:?}"
                        );
                        assert!(
                            !is_ascii_bytes(&buf),
                            "non-ASCII 0x80 at pos={pos} len={len}"
                        );
                        buf[pos] = 0xFF;
                        assert!(
                            !is_ascii_bytes_with_tier(&buf, tier),
                            "non-ASCII 0xFF at pos={pos} len={len} tier={tier:?}"
                        );
                        buf[pos] = 0x7F;
                        assert!(
                            is_ascii_bytes_with_tier(&buf, tier),
                            "0x7F is ASCII at pos={pos} len={len} tier={tier:?}"
                        );
                        buf[pos] = b'a';
                    }
                }
            }
        }
    }
}
