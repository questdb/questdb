//! Bit-packed integers that a decoder can read at any position.
//!
//! Parquet stores value `i` of a run in the bits `[i * num_bits, (i + 1) * num_bits)`, least
//! significant bit first. Any value then takes a single unaligned load, a shift and a mask, so
//! there is no need to unpack the values around it. Many consecutive values unpack eight at a time
//! with a byte shuffle, which moves each value to a lane of its own, and a shift per lane.

use crate::parquet::error::{fmt_err, ParquetResult};

/// Values of up to this many bits span four bytes at most, wherever they start.
#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
const MAX_VECTOR_BITS: usize = 25;

/// Bytes that a vector load reads.
#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
const LOAD_SIZE: usize = 16;

/// Values that take a whole number of bytes for any bit width.
const GROUP_SIZE: usize = 8;

/// Values in a pack of the DELTA_BINARY_PACKED encoding.
pub(crate) const PACK_SIZE: usize = 32;

/// The bit-packed values of a hybrid RLE run.
pub struct PackedValues<'a> {
    data: &'a [u8],
    num_bits: usize,
    mask: u64,
    pos: usize,
    end: usize,
}

impl<'a> PackedValues<'a> {
    /// Takes all values that `data` holds.
    pub fn try_new(data: &'a [u8], num_bits: usize) -> ParquetResult<Self> {
        if num_bits == 0 {
            return Err(fmt_err!(Layout, "packed values have a bit width of 0"));
        }
        if num_bits > u32::BITS as usize {
            return Err(fmt_err!(
                Layout,
                "bit width {num_bits} of packed values exceeds 32"
            ));
        }
        Ok(Self {
            data,
            num_bits,
            mask: (1 << num_bits) - 1,
            pos: 0,
            end: data.len() * 8 / num_bits,
        })
    }

    /// Returns the next value.
    #[inline(always)]
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Option<u32> {
        if self.pos == self.end {
            return None;
        }
        // SAFETY: `pos` is below `end`.
        let value = unsafe { self.read(self.pos) };
        self.pos += 1;
        Some(value)
    }

    #[inline(always)]
    pub fn remaining(&self) -> usize {
        self.end - self.pos
    }

    /// Skips up to `count` values and returns how many.
    #[inline(always)]
    pub fn skip(&mut self, count: usize) -> usize {
        let skipped = count.min(self.remaining());
        self.pos += skipped;
        skipped
    }

    /// Writes the next `count` values to `output` and returns the largest one, or 0 for none.
    ///
    /// # Safety
    /// At least `count` values must remain, and `output` must be valid for writing them.
    pub unsafe fn unpack(&mut self, output: *mut u32, count: usize) -> u32 {
        debug_assert!(count <= self.remaining());
        let mut max = 0;
        let mut done = 0;
        let head = self.pos.wrapping_neg() % GROUP_SIZE;
        if count >= head + GROUP_SIZE {
            // SAFETY: the caller vouches for `count` values.
            unsafe {
                max = self.unpack_each(output, head);
                let groups = (count - head) / GROUP_SIZE;
                max = max.max(self.unpack_groups(output.add(head), groups));
                done = head + groups * GROUP_SIZE;
            }
        }
        // SAFETY: as above.
        max.max(unsafe { self.unpack_each(output.add(done), count - done) })
    }

    /// # Safety
    /// `index` must be below `end`.
    #[inline(always)]
    unsafe fn read(&self, index: usize) -> u32 {
        let bit = index * self.num_bits;
        let byte = bit / 8;
        let word = if byte + size_of::<u64>() <= self.data.len() {
            // SAFETY: the word lies in `data`.
            unsafe { self.data.as_ptr().add(byte).cast::<u64>().read_unaligned() }
        } else {
            let mut word = [0u8; size_of::<u64>()];
            let rest = &self.data[byte..];
            word[..rest.len()].copy_from_slice(rest);
            u64::from_ne_bytes(word)
        };
        (u64::from_le(word) >> (bit % 8) & self.mask) as u32
    }

    /// # Safety
    /// As for [`Self::unpack`].
    #[inline(always)]
    unsafe fn unpack_each(&mut self, output: *mut u32, count: usize) -> u32 {
        let mut max = 0;
        for i in 0..count {
            // SAFETY: the caller vouches for `count` values.
            unsafe {
                let value = self.read(self.pos + i);
                max = max.max(value);
                output.add(i).write(value);
            }
        }
        self.pos += count;
        max
    }

    /// Unpacks `groups` groups of [`GROUP_SIZE`] values, the first of which starts at `pos`.
    ///
    /// # Safety
    /// As for [`Self::unpack`]. `pos` must be a multiple of [`GROUP_SIZE`].
    unsafe fn unpack_groups(&mut self, output: *mut u32, groups: usize) -> u32 {
        #[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
        if self.num_bits <= MAX_VECTOR_BITS && has_vectors() {
            let from = &self.data[self.pos / GROUP_SIZE * self.num_bits..];
            // The second half of a group starts in the middle of it.
            let overread = self.num_bits / 2 + LOAD_SIZE;
            let whole = if from.len() < overread {
                0
            } else {
                groups.min((from.len() - overread) / self.num_bits + 1)
            };
            // SAFETY: `has_vectors` checked the CPU features, `overread` bytes lie in `from` after the
            // start of each of the `whole` groups, and the caller vouches for the output.
            let mut max = unsafe { unpack_vectors(from.as_ptr(), self.num_bits, whole, output) };
            let rest = groups - whole;
            if rest > 0 {
                // The groups that are left take fewer than `overread` bytes, 28 at most.
                let mut tail = [0u8; 2 * (MAX_VECTOR_BITS / 2 + LOAD_SIZE)];
                let rest_data = &from[whole * self.num_bits..][..rest * self.num_bits];
                tail[..rest_data.len()].copy_from_slice(rest_data);
                // SAFETY: as above, with `tail` for `from`.
                let tail_max = unsafe {
                    unpack_vectors(
                        tail.as_ptr(),
                        self.num_bits,
                        rest,
                        output.add(whole * GROUP_SIZE),
                    )
                };
                max = max.max(tail_max);
            }
            self.pos += groups * GROUP_SIZE;
            return max;
        }
        // SAFETY: the caller vouches for the values.
        unsafe { self.unpack_each(output, groups * GROUP_SIZE) }
    }
}

/// Unpacks the [`PACK_SIZE`] values that `data` starts with. Bytes that follow them in `data`, up to
/// [`LOAD_SIZE`], make this faster.
///
/// # Panics
/// Panics when `num_bits` exceeds 32 or `data` is shorter than the values.
pub(crate) fn unpack32(data: &[u8], num_bits: usize, output: &mut [u32; PACK_SIZE]) {
    assert!(num_bits <= u32::BITS as usize && data.len() >= PACK_SIZE / 8 * num_bits);
    if num_bits == 0 {
        output.fill(0);
        return;
    }
    #[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
    if num_bits <= MAX_VECTOR_BITS && has_vectors() {
        const GROUPS: usize = PACK_SIZE / GROUP_SIZE;
        if data.len() >= pack_load_size(num_bits) {
            // SAFETY: `has_vectors` checked the CPU features, and the last load stays in `data`.
            unsafe { unpack_vectors(data.as_ptr(), num_bits, GROUPS, output.as_mut_ptr()) };
            return;
        }
    }
    let mask = u32::MAX >> (u32::BITS as usize - num_bits);
    for (i, value) in output.iter_mut().enumerate() {
        *value = read_bits(data, i * num_bits) as u32 & mask;
    }
}

/// As [`unpack32`], for values of up to 64 bits.
pub(crate) fn unpack64(data: &[u8], num_bits: usize, output: &mut [u64; PACK_SIZE]) {
    assert!(num_bits <= u64::BITS as usize && data.len() >= PACK_SIZE / 8 * num_bits);
    if num_bits == 0 {
        output.fill(0);
        return;
    }
    #[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
    if num_bits <= MAX_WIDE_VECTOR_BITS && has_vectors() {
        const GROUPS: usize = PACK_SIZE / GROUP_SIZE;
        if data.len() >= pack_load_size_wide(num_bits) {
            // SAFETY: `has_vectors` checked the CPU features, and the last load stays in `data`.
            unsafe { unpack_wide_vectors(data.as_ptr(), num_bits, GROUPS, output.as_mut_ptr()) };
            return;
        }
    }
    let mask = u64::MAX >> (u64::BITS as usize - num_bits);
    for (i, value) in output.iter_mut().enumerate() {
        *value = read_bits(data, i * num_bits) as u64 & mask;
    }
}

/// Unpacks the [`PACK_SIZE`] deltas that `data` starts with and writes the values that follow
/// `current` to `output`: each is the one before plus `min_delta` and its delta. Returns the last
/// value, or `None` when it wrote nothing because this needs AVX2 or NEON, 25 bits per delta at most and
/// [`LOAD_SIZE`] more bytes in `data`.
///
/// # Safety
/// `output` must be valid for writing [`PACK_SIZE`] values.
#[inline(always)]
#[allow(unused_variables)]
pub(crate) unsafe fn add_up32(
    data: &[u8],
    num_bits: usize,
    min_delta: i32,
    current: i32,
    output: *mut i32,
) -> Option<i32> {
    #[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
    if num_bits <= MAX_VECTOR_BITS && data.len() >= pack_load_size(num_bits) && has_vectors() {
        // SAFETY: `has_vectors` checked the CPU features, the last load stays in `data`, and the
        // caller vouches for the output.
        return Some(unsafe {
            add_up_vectors(data.as_ptr(), num_bits, min_delta, current, output)
        });
    }
    None
}

/// As [`add_up32`], for up to 57 bits per delta.
///
/// # Safety
/// `output` must be valid for writing [`PACK_SIZE`] values.
#[inline(always)]
#[allow(unused_variables)]
pub(crate) unsafe fn add_up64(
    data: &[u8],
    num_bits: usize,
    min_delta: i64,
    current: i64,
    output: *mut i64,
) -> Option<i64> {
    #[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
    if num_bits <= MAX_WIDE_VECTOR_BITS
        && data.len() >= pack_load_size_wide(num_bits)
        && has_vectors()
    {
        // SAFETY: as in `add_up32`.
        return Some(unsafe {
            add_up_wide_vectors(data.as_ptr(), num_bits, min_delta, current, output)
        });
    }
    None
}

/// The bytes that vector loads of a pack reach, from the start of the pack.
#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
#[inline(always)]
fn pack_load_size(num_bits: usize) -> usize {
    (PACK_SIZE / GROUP_SIZE - 1) * num_bits + num_bits / 2 + LOAD_SIZE
}

/// As [`pack_load_size`], for values in 64-bit lanes.
#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
#[inline(always)]
fn pack_load_size_wide(num_bits: usize) -> usize {
    (PACK_SIZE / GROUP_SIZE - 1) * num_bits + 3 * num_bits / 4 + LOAD_SIZE
}

/// Reads at least 64 bits from position `bit` on, with zeros past the end of `data`.
#[inline(always)]
fn read_bits(data: &[u8], bit: usize) -> u128 {
    let rest = &data[bit / 8..];
    let word = match rest.first_chunk::<16>() {
        Some(word) => *word,
        None => {
            let mut word = [0u8; 16];
            word[..rest.len()].copy_from_slice(rest);
            word
        }
    };
    u128::from_le_bytes(word) >> (bit % 8)
}

/// How to move the four values of each half of a group to 32-bit lanes.
#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
#[repr(C, align(64))]
struct GroupLayout {
    /// The four bytes of the half that each value starts in.
    bytes: [[u8; 16]; 2],
    /// The bits below each value in its first byte.
    shifts: [[u32; 4]; 2],
}

#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
static GROUP_LAYOUTS: [GroupLayout; MAX_VECTOR_BITS + 1] = {
    const EMPTY: GroupLayout = GroupLayout { bytes: [[0; 16]; 2], shifts: [[0; 4]; 2] };
    let mut layouts = [EMPTY; MAX_VECTOR_BITS + 1];
    let mut num_bits = 1;
    while num_bits <= MAX_VECTOR_BITS {
        let mut i = 0;
        while i < GROUP_SIZE {
            let half = i / 4;
            let half_byte = half * num_bits / 2;
            let bit = i * num_bits - half_byte * 8;
            layouts[num_bits].shifts[half][i % 4] = (bit % 8) as u32;
            let mut byte = 0;
            while byte < 4 {
                layouts[num_bits].bytes[half][i % 4 * 4 + byte] = (bit / 8 + byte) as u8;
                byte += 1;
            }
            i += 1;
        }
        num_bits += 1;
    }
    layouts
};

/// Values of up to this many bits span eight bytes at most, wherever they start.
#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
const MAX_WIDE_VECTOR_BITS: usize = 57;

/// How to move the two values of each quarter of a group to 64-bit lanes.
#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
#[repr(C, align(64))]
struct WideGroupLayout {
    /// The eight bytes of the quarter that each value starts in.
    bytes: [[u8; 16]; 4],
    /// The bits below each value in its first byte.
    shifts: [[u64; 2]; 4],
}

#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
static WIDE_GROUP_LAYOUTS: [WideGroupLayout; MAX_WIDE_VECTOR_BITS + 1] = {
    const EMPTY: WideGroupLayout = WideGroupLayout { bytes: [[0; 16]; 4], shifts: [[0; 2]; 4] };
    let mut layouts = [EMPTY; MAX_WIDE_VECTOR_BITS + 1];
    let mut num_bits = 1;
    while num_bits <= MAX_WIDE_VECTOR_BITS {
        let mut i = 0;
        while i < GROUP_SIZE {
            let quarter = i / 2;
            let quarter_byte = quarter * num_bits / 4;
            let bit = i * num_bits - quarter_byte * 8;
            layouts[num_bits].shifts[quarter][i % 2] = (bit % 8) as u64;
            let mut byte = 0;
            while byte < 8 {
                layouts[num_bits].bytes[quarter][i % 2 * 8 + byte] = (bit / 8 + byte) as u8;
                byte += 1;
            }
            i += 1;
        }
        num_bits += 1;
    }
    layouts
};

#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn has_vectors() -> bool {
    is_x86_feature_detected!("avx2")
}

#[cfg(target_arch = "aarch64")]
#[inline(always)]
fn has_vectors() -> bool {
    cfg!(target_feature = "neon")
}

#[cfg(target_arch = "x86_64")]
use avx2::*;

#[cfg(target_arch = "x86_64")]
mod avx2 {
    use super::*;
    use std::arch::x86_64::*;

    /// Loads the values of a group to 32-bit lanes.
    ///
    /// # Safety
    /// `num_bits / 2 + LOAD_SIZE` bytes must be readable from `group`.
    #[inline]
    #[target_feature(enable = "avx2")]
    unsafe fn load_group(group: *const u8, num_bits: usize, layout: &GroupLayout) -> __m256i {
        // SAFETY: the caller vouches for `group`, and the loads need no alignment.
        unsafe {
            let bytes = _mm256_loadu_si256(layout.bytes.as_ptr().cast());
            let shifts = _mm256_loadu_si256(layout.shifts.as_ptr().cast());
            let packed = _mm256_inserti128_si256::<1>(
                _mm256_castsi128_si256(_mm_loadu_si128(group.cast())),
                _mm_loadu_si128(group.add(num_bits / 2).cast()),
            );
            let words = _mm256_shuffle_epi8(packed, bytes);
            let mask = _mm256_set1_epi32((1 << num_bits) - 1);
            _mm256_and_si256(_mm256_srlv_epi32(words, shifts), mask)
        }
    }

    /// Loads the values of one half of a group to 64-bit lanes.
    ///
    /// # Safety
    /// `3 * num_bits / 4 + LOAD_SIZE` bytes must be readable from `group`.
    #[inline]
    #[target_feature(enable = "avx2")]
    unsafe fn load_half_group(
        group: *const u8,
        num_bits: usize,
        half: usize,
        layout: &WideGroupLayout,
    ) -> __m256i {
        let quarter = 2 * half;
        // SAFETY: the caller vouches for `group`, and the loads need no alignment.
        unsafe {
            let bytes = _mm256_loadu_si256(layout.bytes[quarter].as_ptr().cast());
            let shifts = _mm256_loadu_si256(layout.shifts[quarter].as_ptr().cast());
            let packed = _mm256_inserti128_si256::<1>(
                _mm256_castsi128_si256(_mm_loadu_si128(group.add(quarter * num_bits / 4).cast())),
                _mm_loadu_si128(group.add((quarter + 1) * num_bits / 4).cast()),
            );
            let words = _mm256_shuffle_epi8(packed, bytes);
            let mask = _mm256_set1_epi64x((1 << num_bits) - 1);
            _mm256_and_si256(_mm256_srlv_epi64(words, shifts), mask)
        }
    }

    /// Unpacks `groups` groups of [`GROUP_SIZE`] values and returns the largest value.
    ///
    /// # Safety
    /// The CPU must have AVX2, `num_bits` must be at most [`MAX_VECTOR_BITS`],
    /// `num_bits / 2 + LOAD_SIZE` bytes must be readable from the start of each group, and `output`
    /// valid for writing the values.
    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn unpack_vectors(
        input: *const u8,
        num_bits: usize,
        groups: usize,
        output: *mut u32,
    ) -> u32 {
        let layout = &GROUP_LAYOUTS[num_bits];
        // SAFETY: the caller vouches for the pointers, and the stores need no alignment.
        unsafe {
            let mut max = _mm256_setzero_si256();
            for group in 0..groups {
                let values = load_group(input.add(group * num_bits), num_bits, layout);
                max = _mm256_max_epu32(max, values);
                _mm256_storeu_si256(output.add(group * GROUP_SIZE).cast(), values);
            }
            let mut lanes = [0u32; GROUP_SIZE];
            _mm256_storeu_si256(lanes.as_mut_ptr().cast(), max);
            lanes.into_iter().fold(0, u32::max)
        }
    }

    /// Unpacks `groups` groups of [`GROUP_SIZE`] values.
    ///
    /// # Safety
    /// The CPU must have AVX2, `num_bits` must be at most [`MAX_WIDE_VECTOR_BITS`],
    /// `3 * num_bits / 4 + LOAD_SIZE` bytes must be readable from the start of each group, and
    /// `output` valid for writing the values.
    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn unpack_wide_vectors(
        input: *const u8,
        num_bits: usize,
        groups: usize,
        output: *mut u64,
    ) {
        let layout = &WIDE_GROUP_LAYOUTS[num_bits];
        // SAFETY: the caller vouches for the pointers, and the stores need no alignment.
        unsafe {
            for i in 0..2 * groups {
                let group = input.add(i / 2 * num_bits);
                let values = load_half_group(group, num_bits, i % 2, layout);
                _mm256_storeu_si256(output.add(i * 4).cast(), values);
            }
        }
    }

    /// Unpacks a pack of deltas and adds them up, see [`add_up32`]. The deltas of a vector add up
    /// first and the value before them comes last, so that a vector waits for a single addition of
    /// the vector before it.
    ///
    /// # Safety
    /// As for [`unpack_vectors`] with the groups of a pack.
    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn add_up_vectors(
        input: *const u8,
        num_bits: usize,
        min_delta: i32,
        current: i32,
        output: *mut i32,
    ) -> i32 {
        let layout = &GROUP_LAYOUTS[num_bits];
        let min_delta = _mm256_set1_epi32(min_delta);
        let last = _mm256_set1_epi32(7);
        let mut before = _mm256_set1_epi32(current);
        // SAFETY: the caller vouches for the pointers, and the stores need no alignment.
        unsafe {
            for group in 0..PACK_SIZE / GROUP_SIZE {
                let deltas = load_group(input.add(group * num_bits), num_bits, layout);
                let sums = _mm256_add_epi32(deltas, min_delta);
                let sums = _mm256_add_epi32(sums, _mm256_slli_si256::<4>(sums));
                let sums = _mm256_add_epi32(sums, _mm256_slli_si256::<8>(sums));
                // The sum of the low half goes to all values of the high half.
                let halves = _mm256_shuffle_epi32::<0xff>(sums);
                let low = _mm256_permute2x128_si256::<0x08>(halves, halves);
                let sums = _mm256_add_epi32(sums, low);
                let values = _mm256_add_epi32(sums, before);
                _mm256_storeu_si256(output.add(group * GROUP_SIZE).cast(), values);
                before = _mm256_add_epi32(before, _mm256_permutevar8x32_epi32(sums, last));
            }
        }
        _mm256_cvtsi256_si32(before)
    }

    /// As [`add_up_vectors`], for [`add_up64`].
    ///
    /// # Safety
    /// As for [`unpack_wide_vectors`] with the groups of a pack.
    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn add_up_wide_vectors(
        input: *const u8,
        num_bits: usize,
        min_delta: i64,
        current: i64,
        output: *mut i64,
    ) -> i64 {
        let layout = &WIDE_GROUP_LAYOUTS[num_bits];
        let min_delta = _mm256_set1_epi64x(min_delta);
        let zero = _mm256_setzero_si256();
        let mut before = _mm256_set1_epi64x(current);
        // SAFETY: the caller vouches for the pointers, and the stores need no alignment.
        unsafe {
            for i in 0..PACK_SIZE / 4 {
                let group = input.add(i / 2 * num_bits);
                let deltas = load_half_group(group, num_bits, i % 2, layout);
                let sums = _mm256_add_epi64(deltas, min_delta);
                let sums = _mm256_add_epi64(sums, _mm256_slli_si256::<8>(sums));
                // The sum of the low half goes to both values of the high half.
                let low = _mm256_blend_epi32::<0xf0>(zero, _mm256_permute4x64_epi64::<0x55>(sums));
                let sums = _mm256_add_epi64(sums, low);
                let values = _mm256_add_epi64(sums, before);
                _mm256_storeu_si256(output.add(i * 4).cast(), values);
                before = _mm256_add_epi64(before, _mm256_permute4x64_epi64::<0xff>(sums));
            }
        }
        _mm_cvtsi128_si64(_mm256_castsi256_si128(before))
    }
}

#[cfg(target_arch = "aarch64")]
use neon::*;

#[cfg(target_arch = "aarch64")]
mod neon {
    use super::*;
    use std::arch::aarch64::*;

    /// Loads the values of one half of a group to 32-bit lanes.
    ///
    /// # Safety
    /// `num_bits / 2 + LOAD_SIZE` bytes must be readable from `group`.
    #[inline(always)]
    unsafe fn load_half_group(
        group: *const u8,
        num_bits: usize,
        half: usize,
        layout: &GroupLayout,
    ) -> uint32x4_t {
        // SAFETY: the caller vouches for `group`, and NEON is a baseline feature.
        unsafe {
            let packed = vld1q_u8(group.add(half * (num_bits / 2)));
            let bytes = vld1q_u8(layout.bytes[half].as_ptr());
            // A shift to the left by a negative count goes to the right.
            let shifts = vnegq_s32(vld1q_s32(layout.shifts[half].as_ptr().cast()));
            let words = vreinterpretq_u32_u8(vqtbl1q_u8(packed, bytes));
            vandq_u32(vshlq_u32(words, shifts), vdupq_n_u32((1 << num_bits) - 1))
        }
    }

    /// Loads the values of one quarter of a group to 64-bit lanes.
    ///
    /// # Safety
    /// `3 * num_bits / 4 + LOAD_SIZE` bytes must be readable from `group`.
    #[inline(always)]
    unsafe fn load_quarter_group(
        group: *const u8,
        num_bits: usize,
        quarter: usize,
        layout: &WideGroupLayout,
    ) -> uint64x2_t {
        // SAFETY: as in `load_half_group`.
        unsafe {
            let packed = vld1q_u8(group.add(quarter * num_bits / 4));
            let bytes = vld1q_u8(layout.bytes[quarter].as_ptr());
            let shifts = vnegq_s64(vld1q_s64(layout.shifts[quarter].as_ptr().cast()));
            let words = vreinterpretq_u64_u8(vqtbl1q_u8(packed, bytes));
            vandq_u64(vshlq_u64(words, shifts), vdupq_n_u64((1 << num_bits) - 1))
        }
    }

    /// Unpacks `groups` groups of [`GROUP_SIZE`] values and returns the largest value.
    ///
    /// # Safety
    /// `num_bits` must be at most [`MAX_VECTOR_BITS`], `num_bits / 2 + LOAD_SIZE` bytes must be
    /// readable from the start of each group, and `output` valid for writing the values.
    pub(super) unsafe fn unpack_vectors(
        input: *const u8,
        num_bits: usize,
        groups: usize,
        output: *mut u32,
    ) -> u32 {
        let layout = &GROUP_LAYOUTS[num_bits];
        // SAFETY: the caller vouches for the pointers.
        unsafe {
            let mut max = vdupq_n_u32(0);
            for group in 0..groups {
                for half in 0..2 {
                    let from = input.add(group * num_bits);
                    let values = load_half_group(from, num_bits, half, layout);
                    max = vmaxq_u32(max, values);
                    vst1q_u32(output.add(group * GROUP_SIZE + half * 4), values);
                }
            }
            vmaxvq_u32(max)
        }
    }

    /// Unpacks `groups` groups of [`GROUP_SIZE`] values.
    ///
    /// # Safety
    /// `num_bits` must be at most [`MAX_WIDE_VECTOR_BITS`], `3 * num_bits / 4 + LOAD_SIZE` bytes
    /// must be readable from the start of each group, and `output` valid for writing the values.
    pub(super) unsafe fn unpack_wide_vectors(
        input: *const u8,
        num_bits: usize,
        groups: usize,
        output: *mut u64,
    ) {
        let layout = &WIDE_GROUP_LAYOUTS[num_bits];
        // SAFETY: the caller vouches for the pointers.
        unsafe {
            for group in 0..groups {
                for quarter in 0..4 {
                    let from = input.add(group * num_bits);
                    let values = load_quarter_group(from, num_bits, quarter, layout);
                    vst1q_u64(output.add(group * GROUP_SIZE + quarter * 2), values);
                }
            }
        }
    }

    /// Unpacks a pack of deltas and adds them up, see [`add_up32`]. The deltas of a vector add up
    /// first and the value before them comes last, so that a vector waits for a single addition of
    /// the vector before it.
    ///
    /// # Safety
    /// As for [`unpack_vectors`] with the groups of a pack.
    pub(super) unsafe fn add_up_vectors(
        input: *const u8,
        num_bits: usize,
        min_delta: i32,
        current: i32,
        output: *mut i32,
    ) -> i32 {
        let layout = &GROUP_LAYOUTS[num_bits];
        // SAFETY: the caller vouches for the pointers.
        unsafe {
            let min_delta = vdupq_n_s32(min_delta);
            let zero = vdupq_n_s32(0);
            let mut before = vdupq_n_s32(current);
            for group in 0..PACK_SIZE / GROUP_SIZE {
                for half in 0..2 {
                    let from = input.add(group * num_bits);
                    let deltas = load_half_group(from, num_bits, half, layout);
                    let sums = vaddq_s32(vreinterpretq_s32_u32(deltas), min_delta);
                    let sums = vaddq_s32(sums, vextq_s32::<3>(zero, sums));
                    let sums = vaddq_s32(sums, vextq_s32::<2>(zero, sums));
                    let values = vaddq_s32(sums, before);
                    vst1q_s32(output.add(group * GROUP_SIZE + half * 4), values);
                    before = vaddq_s32(before, vdupq_laneq_s32::<3>(sums));
                }
            }
            vgetq_lane_s32::<0>(before)
        }
    }

    /// As [`add_up_vectors`], for [`add_up64`].
    ///
    /// # Safety
    /// As for [`unpack_wide_vectors`] with the groups of a pack.
    pub(super) unsafe fn add_up_wide_vectors(
        input: *const u8,
        num_bits: usize,
        min_delta: i64,
        current: i64,
        output: *mut i64,
    ) -> i64 {
        let layout = &WIDE_GROUP_LAYOUTS[num_bits];
        // SAFETY: the caller vouches for the pointers.
        unsafe {
            let min_delta = vdupq_n_s64(min_delta);
            let zero = vdupq_n_s64(0);
            let mut before = vdupq_n_s64(current);
            for group in 0..PACK_SIZE / GROUP_SIZE {
                for quarter in 0..4 {
                    let from = input.add(group * num_bits);
                    let deltas = load_quarter_group(from, num_bits, quarter, layout);
                    let sums = vaddq_s64(vreinterpretq_s64_u64(deltas), min_delta);
                    let sums = vaddq_s64(sums, vextq_s64::<1>(zero, sums));
                    let values = vaddq_s64(sums, before);
                    vst1q_s64(output.add(group * GROUP_SIZE + quarter * 2), values);
                    before = vaddq_s64(before, vdupq_laneq_s64::<1>(sums));
                }
            }
            vgetq_lane_s64::<0>(before)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    /// Packs the values bit by bit, as the Parquet specification describes it.
    fn pack<T: Copy + Into<u64>>(values: &[T], num_bits: usize) -> Vec<u8> {
        let mut data = vec![0u8; (values.len() * num_bits).div_ceil(8)];
        for (i, &value) in values.iter().enumerate() {
            for bit in 0..num_bits {
                let at = i * num_bits + bit;
                data[at / 8] |= ((value.into() >> bit & 1) as u8) << (at % 8);
            }
        }
        data
    }

    #[test]
    fn unpacks_every_bit_width_in_random_pieces() {
        let mut rnd = StdRng::seed_from_u64(0xb175);
        for num_bits in 1..=32 {
            for round in 0..60 {
                let count = rnd.random_range(0..if round < 40 { 70 } else { 3000 });
                let max = u32::MAX >> (32 - num_bits);
                let expected: Vec<u32> = (0..count).map(|_| rnd.random_range(0..=max)).collect();
                let data = pack(&expected, num_bits);
                let mut packed = PackedValues::try_new(&data, num_bits).unwrap();
                // Padding bits may hold a few more values.
                assert_eq!(packed.remaining(), data.len() * 8 / num_bits);
                assert!(packed.remaining() >= count);

                let mut at = 0;
                while at < count {
                    let longest = rnd.random_range(1..500);
                    let piece = rnd.random_range(1..=longest).min(count - at);
                    match rnd.random_range(0..4) {
                        0 => assert_eq!(packed.next(), Some(expected[at])),
                        1 => assert_eq!(packed.skip(piece), piece),
                        _ => {
                            // A guard value after the output catches writes past it.
                            let mut output = vec![0xdead_beef_u32; piece + 1];
                            let max = unsafe { packed.unpack(output.as_mut_ptr(), piece) };
                            assert_eq!(output[..piece], expected[at..at + piece]);
                            assert_eq!(output[piece], 0xdead_beef);
                            assert_eq!(Some(&max), expected[at..at + piece].iter().max());
                            at += piece;
                            continue;
                        }
                    }
                    at = data.len() * 8 / num_bits - packed.remaining();
                }
            }
        }
    }

    #[test]
    fn unpacks_packs_of_every_bit_width() {
        let mut rnd = StdRng::seed_from_u64(0xb176);
        for num_bits in 0..=64 {
            let max = u64::MAX.checked_shr(64 - num_bits as u32).unwrap_or(0);
            for slack in 0..80 {
                let expected: [u64; PACK_SIZE] = std::array::from_fn(|i| match i % 7 {
                    0 => max,
                    1 => 0,
                    _ => rnd.random_range(0..=max),
                });
                let mut data = pack(&expected, num_bits);
                assert_eq!(data.len(), 4 * num_bits);
                data.extend((0..slack).map(|_| rnd.random::<u8>()));

                let mut wide = [u64::MAX; PACK_SIZE];
                unpack64(&data, num_bits, &mut wide);
                assert_eq!(wide, expected, "{num_bits} bits");
                if num_bits <= 32 {
                    let mut narrow = [u32::MAX; PACK_SIZE];
                    unpack32(&data, num_bits, &mut narrow);
                    assert_eq!(narrow.map(u64::from), expected, "{num_bits} bits");
                }
            }
        }
    }

    #[test]
    fn adds_up_packs_of_every_bit_width() {
        let mut rnd = StdRng::seed_from_u64(0xb177);
        for num_bits in 0..=64 {
            let max = u64::MAX.checked_shr(64 - num_bits as u32).unwrap_or(0);
            for slack in 0..80 {
                let deltas: [u64; PACK_SIZE] = std::array::from_fn(|_| rnd.random_range(0..=max));
                let mut data = pack(&deltas, num_bits);
                data.extend((0..slack).map(|_| rnd.random::<u8>()));
                // Sums wrap around.
                let (min_delta, current) = (rnd.random::<i64>(), rnd.random::<i64>());

                let mut value = current;
                let expected = deltas.map(|delta| {
                    value = value.wrapping_add(min_delta).wrapping_add(delta as i64);
                    value
                });
                let mut output = [0i64; PACK_SIZE];
                let last =
                    unsafe { add_up64(&data, num_bits, min_delta, current, output.as_mut_ptr()) };
                match last {
                    Some(last) => {
                        assert_eq!(output, expected, "{num_bits} bits");
                        assert_eq!(last, value);
                    }
                    None => assert_eq!(output, [0; PACK_SIZE]),
                }
                // A page has room for the loads after all but its last packs.
                let has_vectors =
                    cfg!(any(target_arch = "aarch64", target_arch = "x86_64")) && has_vectors();
                assert!(!has_vectors || num_bits > 57 || slack < 16 || last.is_some());

                let mut output = [0i32; PACK_SIZE];
                let last = unsafe {
                    add_up32(
                        &data,
                        num_bits,
                        min_delta as i32,
                        current as i32,
                        output.as_mut_ptr(),
                    )
                };
                match last {
                    Some(last) => {
                        assert_eq!(
                            output,
                            expected.map(|value| value as i32),
                            "{num_bits} bits"
                        );
                        assert_eq!(last, value as i32);
                    }
                    None => assert_eq!(output, [0; PACK_SIZE]),
                }
                assert!(!has_vectors || num_bits > 25 || slack < 16 || last.is_some());
            }
        }
    }

    #[test]
    fn ends_after_the_last_value() {
        // Three bytes hold four values of five bits and four bits of padding.
        let mut packed = PackedValues::try_new(&[0xff, 0xff, 0xff], 5).unwrap();
        assert_eq!(packed.skip(2), 2);
        assert_eq!(packed.next(), Some(31));
        assert_eq!(packed.remaining(), 1);
        assert_eq!(packed.skip(5), 1);
        assert_eq!(packed.next(), None);
        assert_eq!(packed.skip(1), 0);
        assert_eq!(unsafe { packed.unpack(std::ptr::null_mut(), 0) }, 0);

        assert_eq!(PackedValues::try_new(&[], 7).unwrap().next(), None);
    }

    #[test]
    fn rejects_bit_widths_out_of_range() {
        for (num_bits, message) in [
            (0, "packed values have a bit width of 0"),
            (33, "bit width 33 of packed values exceeds 32"),
            (255, "bit width 255 of packed values exceeds 32"),
        ] {
            let error = PackedValues::try_new(&[0; 64], num_bits).err().unwrap();
            assert!(error.to_string().contains(message), "{error}");
        }
    }
}
