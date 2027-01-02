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

//! What the searches of texts take from a tier: which lanes of a block of bytes a test
//! holds for, and the first bytes of a block alone.

#[cfg(test)]
use super::scalar::Scalar;
#[cfg(target_arch = "x86_64")]
use super::{avx2::Avx2, avx512::Avx512, sse2::Sse2};
use std::simd::{u8x64, Mask, MaskElement, Simd, ToBytes};

/// Whether `mask` has any lane of a block of 64 bytes. NEON has an instruction for each 16
/// bytes of it, where the compiler collects their bits first.
#[inline(always)]
pub fn has_any<T: MaskElement, const N: usize>(mask: Mask<T, N>) -> bool
where
    Simd<T, N>: ToBytes<Bytes = u8x64>,
{
    #[cfg(target_arch = "aarch64")]
    {
        use std::arch::aarch64::*;
        let lanes = mask.to_simd().to_ne_bytes();
        // SAFETY: both are 64 bytes, and all values of them are valid.
        let [a, b, c, d] = unsafe { std::mem::transmute::<u8x64, [uint8x16_t; 4]>(lanes) };
        // SAFETY: register-only NEON arithmetic.
        unsafe { vmaxvq_u8(vorrq_u8(vorrq_u8(a, b), vorrq_u8(c, d))) != 0 }
    }
    #[cfg(not(target_arch = "aarch64"))]
    mask.any()
}

/// See the [module](self).
pub trait Bytes: Copy {
    /// Whether the tier compares 64 bytes in one instruction, and loads the first of them
    /// in one.
    const HAS_WIDE_BYTES: bool = false;

    /// A bit for each lane of `mask`, of which there are 64 at most.
    #[inline(always)]
    fn places<const N: usize>(self, mask: Mask<i8, N>) -> u64 {
        mask.to_bitmask()
    }

    /// The `len` bytes at `from`, 64 at most, and zeros after them. It reads no others.
    ///
    /// # Safety
    /// The bytes are readable.
    #[inline(always)]
    unsafe fn first_bytes(self, from: *const u8, len: usize) -> u8x64 {
        let mut bytes = [0; 64];
        // SAFETY: forwarded to the caller; the array has room for them.
        unsafe { std::ptr::copy_nonoverlapping(from, bytes.as_mut_ptr(), len) };
        u8x64::from_array(bytes)
    }
}

/// The oracle has the blocks of the widest tier, so that every CPU tests the searches in them.
#[cfg(test)]
impl Bytes for Scalar {
    const HAS_WIDE_BYTES: bool = true;
}

#[cfg(target_arch = "x86_64")]
impl Bytes for Sse2 {}

#[cfg(target_arch = "x86_64")]
impl Bytes for Avx2 {}

#[cfg(target_arch = "x86_64")]
impl Bytes for Avx512 {
    const HAS_WIDE_BYTES: bool = true;

    #[inline(always)]
    unsafe fn first_bytes(self, from: *const u8, len: usize) -> u8x64 {
        use std::arch::x86_64::*;
        // SAFETY: the load skips the bytes that the mask leaves out, and the caller vouches
        // for the others. The rest is register-only arithmetic.
        unsafe { _mm512_maskz_loadu_epi8(_bzhi_u64(u64::MAX, len as u32), from.cast()) }.into()
    }
}

#[cfg(target_arch = "aarch64")]
impl Bytes for super::neon::Neon {
    /// NEON has no instruction for it. The compiler adds the bits of each 16 lanes by
    /// themselves; here all lanes share the additions.
    #[inline(always)]
    fn places<const N: usize>(self, mask: Mask<i8, N>) -> u64 {
        use std::arch::aarch64::*;
        use std::simd::num::SimdInt;
        use std::simd::u8x16;
        const WEIGHTS: u8x16 =
            u8x16::from_array([1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128]);
        if N != 32 && N != 64 {
            return mask.to_bitmask();
        }
        let lanes = mask.to_simd().resize::<64>(0).to_array();
        let bits = |at: usize| {
            let lanes: [i8; 16] = std::array::from_fn(|lane| lanes[at * 16 + lane]);
            uint8x16_t::from(std::simd::i8x16::from_array(lanes).cast::<u8>() & WEIGHTS)
        };
        // SAFETY: register-only NEON arithmetic.
        unsafe {
            let low = vpaddq_u8(bits(0), bits(1));
            if N == 32 {
                let sums = vpaddq_u8(low, low);
                return vgetq_lane_u32::<0>(vreinterpretq_u32_u8(vpaddq_u8(sums, sums))) as u64;
            }
            let sums = vpaddq_u8(low, vpaddq_u8(bits(2), bits(3)));
            vgetq_lane_u64::<0>(vreinterpretq_u64_u8(vpaddq_u8(sums, sums)))
        }
    }
}
