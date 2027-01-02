//! Decoder for Parquet `DELTA_BINARY_PACKED` encoded primitive data.
//!
//! Decodes bit-packed relative deltas and runs SIMD prefix sums (NEON, AVX2,
//! AVX-512) on the hot identical-width specializations (`i32 -> i32`, `i64 -> i64`),
//! with bit-width-0 arithmetic progression and SIMD horizontal sums in `skip_packs`.

#![allow(clippy::manual_is_multiple_of)]

use std::any::TypeId;
use std::fmt::Debug;

use num_traits::{AsPrimitive, WrappingAdd};
use parquet2::encoding::{uleb128, zigzag_leb128};

use crate::kernel::simd::{Isa, Tier};
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::column_sink::{Pushable, SparseRows, Values};
use crate::parquet_read::decode::make_room;
use crate::parquet_read::decoders::simd_unpack::{LaneShuffle, NarrowPlan, WidePlan};
use crate::parquet_read::decoders::spread::{can_spread, spread};
use crate::parquet_read::decoders::unpack::unpack64;
use crate::parquet_read::decoders::{Converter, PrimitiveConverter};
use crate::parquet_read::page::ValuePosition;
use crate::parquet_read::ColumnChunkBuffers;

#[derive(Debug, Default)]
pub(crate) struct Miniblock<'a> {
    pub(crate) data: &'a [u8],
    pub(crate) num_bits: u8,
}

pub(crate) struct MiniblockIterator<'a, U> {
    /// The encoded values of the page, and those from the current block on.
    data: &'a [u8],
    page_data: &'a [u8],
    miniblocks_per_block: usize,
    // Number of blocks remaining to be read
    blocks_remaining: u64,
    // The page header's declared value count (including the first value). Only
    // get_end_pointer reads it: the last block writes a bit-width byte for every
    // miniblock but a body only for the miniblocks that actually hold values, so
    // the end-of-stream walk must stop at ceil(values_in_block / miniblock_size)
    // miniblocks per block. Counting all miniblocks_per_block overshoots the
    // length stream on a foreign file that declares more than one miniblock per
    // block (QuestDB's own writer always emits one).
    value_count: u64,
    // offset in data for the bidwidths field of the current/next block depending on the state of the iterator
    block_bitwidths_offset: usize,
    // miniblock size in number of values, this is constant across all blocks
    pub(crate) miniblock_size: usize,
    // offset of the next miniblock to decode
    miniblock_offset: usize,
    // index of the next miniblock to decode
    miniblock_index: usize,
    pub(crate) min_delta: U,
    // Whether the page declares at least one value (value_count >= 1). When
    // false -- an empty values buffer or a value_count=0 header -- the page's
    // first value is a phantom default; the decoder must reject a value request
    // rather than emit it.
    pub(crate) has_values: bool,
}

impl<'a, U> MiniblockIterator<'a, U>
where
    U: Default + WrappingAdd + Copy + 'static,
    i64: AsPrimitive<U>,
{
    pub fn try_new(data: &'a [u8]) -> ParquetResult<(Self, U)> {
        let page_data = data;
        if page_data.is_empty() {
            // A DELTA_BINARY_PACKED page with no non-null values can be written
            // as an empty values buffer (no header at all). QuestDB's current
            // writer does not do this -- since the all-null fix it emits a
            // self-describing value_count=0 header, which the normal path below
            // parses -- but pre-fix QuestDB files and foreign encoders can, so
            // this branch keeps them readable. The page's definition levels drive
            // null filling, so the value decoder is only asked for nulls and
            // never reads this iterator. `has_values` is false: if a value IS
            // requested anyway (a corrupt/truncated page whose definition levels
            // claim a non-null), the decoder rejects it on the first request with
            // "not enough values to iterate" rather than silently decoding the
            // phantom first value as 0.
            let iterator = Self {
                data,
                page_data,
                miniblocks_per_block: 0,
                blocks_remaining: 0,
                value_count: 0,
                block_bitwidths_offset: 0,
                miniblock_size: 0,
                miniblock_offset: 0,
                miniblock_index: 0,
                min_delta: U::default(),
                has_values: false,
            };
            return Ok((iterator, U::default()));
        }
        let (block_size, offset) = uleb128::decode(page_data)
            .map_err(|_| fmt_err!(Layout, "failed to decode block size"))?;
        if block_size == 0 {
            return Err(fmt_err!(
                Layout,
                "delta binary packed block size must be greater than zero"
            ));
        }
        // The parquet spec requires the block size to be a multiple of 128, and the
        // vendored parquet2 length decoder enforces it. MiniblockIterator computes
        // the value-bytes offset on the same page the parquet2 decoder reads the
        // lengths from, so it must agree on which headers are valid; without this
        // the two parsers could accept/reject a foreign page differently.
        if block_size % 128 != 0 {
            return Err(fmt_err!(
                Layout,
                "delta binary packed block size {block_size} must be a multiple of 128"
            ));
        }
        let page_data = &page_data[offset..];
        let (miniblocks_per_block, offset) = uleb128::decode(page_data)
            .map_err(|_| fmt_err!(Layout, "failed to decode miniblock count"))?;
        if miniblocks_per_block == 0 {
            return Err(fmt_err!(
                Layout,
                "delta binary packed miniblocks-per-block must be greater than zero"
            ));
        }
        if block_size % miniblocks_per_block != 0 {
            return Err(fmt_err!(
                Layout,
                "delta binary packed block size {block_size} is not divisible by miniblock count {miniblocks_per_block}"
            ));
        }
        let miniblock_size: usize = (block_size / miniblocks_per_block)
            .try_into()
            .map_err(|_| fmt_err!(Layout, "delta binary packed miniblock size overflow"))?;
        if miniblock_size == 0 || !miniblock_size.is_multiple_of(32) {
            return Err(fmt_err!(
                Layout,
                "delta binary packed miniblock size {miniblock_size} must be a non-zero multiple of 32 values"
            ));
        }
        let miniblocks_per_block: usize = miniblocks_per_block
            .try_into()
            .map_err(|_| fmt_err!(Layout, "delta binary packed miniblock count overflow"))?;
        let page_data = &page_data[offset..];
        let (value_count, offset) = uleb128::decode(page_data)
            .map_err(|_| fmt_err!(Layout, "failed to decode value count"))?;
        let _: usize = value_count
            .try_into()
            .map_err(|_| fmt_err!(Layout, "delta binary packed value count overflow"))?;
        let page_data = &page_data[offset..];
        let (first_value, offset) = zigzag_leb128::decode(page_data)
            .map_err(|_| fmt_err!(Layout, "failed to decode first value"))?;
        if TypeId::of::<U>() == TypeId::of::<u32>()
            && value_count > 0
            && i32::try_from(first_value).is_err()
        {
            return Err(fmt_err!(
                Layout,
                "invalid string length in DELTA_LENGTH_BYTE_ARRAY page: {}",
                first_value
            ));
        }
        let page_data = &page_data[offset..];

        let blocks_remaining = if value_count > 1 {
            let blocks_values = value_count - 1; // the first value is not included in the blocks
            let blocks_values = blocks_values
                .checked_add(block_size - 1)
                .ok_or_else(|| fmt_err!(Layout, "delta binary packed block count overflow"))?; // add padding values to be able to decode the last block
            blocks_values / block_size
        } else {
            0
        };

        let mut s = Self {
            data,
            page_data,
            miniblocks_per_block,
            blocks_remaining,
            value_count,
            block_bitwidths_offset: 0,
            miniblock_size,
            miniblock_offset: 0,
            miniblock_index: if blocks_remaining > 0 {
                0
            } else {
                miniblocks_per_block
            }, // if there are no blocks, we want next_miniblock to return None, so we set the index to the end.
            min_delta: U::default(),
            // A value_count=0 header still parses, but its first_value is a
            // phantom default rather than a real value.
            has_values: value_count > 0,
        };
        s.advance_block(0)?;
        Ok((s, first_value.as_()))
    }

    pub(crate) fn get_end_pointer(&self) -> ParquetResult<*const u8> {
        self.get_end_pointer_inner(false)
    }

    pub(crate) fn get_end_pointer_validated(&self) -> ParquetResult<*const u8> {
        self.get_end_pointer_inner(true)
    }

    fn get_end_pointer_inner(&self, validate_bitwidth: bool) -> ParquetResult<*const u8> {
        // No block was initialized (e.g. value_count <= 1 in DELTA_BINARY_PACKED header).
        if self.blocks_remaining == 0 && self.miniblock_index == 0 && self.miniblock_offset == 0 {
            return Ok(self.page_data.as_ptr());
        }

        let mut blocks_remaining = self.blocks_remaining;
        let mut page_data = self.page_data;
        let miniblocks_per_block = self.miniblocks_per_block;
        let mut miniblock_index = self.miniblock_index;
        let block_bitwidths_offset = self.block_bitwidths_offset;
        let mut miniblock_offset = self.miniblock_offset;
        let miniblock_size = self.miniblock_size;

        // The values are laid out [first_value][block 0][block 1]... The first
        // value lives in the header, so the blocks hold value_count - 1 values.
        // Every block writes a bit-width byte for each of its miniblocks_per_block
        // miniblocks (already covered by miniblock_offset, which starts past the
        // whole bit-width array), but it writes a body only for the miniblocks that
        // actually hold values. Only the LAST block can be partial; every earlier
        // block fills all miniblocks_per_block. The trailing miniblocks of the last
        // block hold no values and carry no body bytes -- the spec leaves their
        // bit-width bytes arbitrary -- so bounding the last block's walk to
        // ceil(values_in_last_block / miniblock_size) miniblocks is what keeps this
        // from overshooting the length stream on a foreign page with more than one
        // miniblock per block (QuestDB's own writer always emits one).
        let block_size_values = miniblocks_per_block
            .checked_mul(miniblock_size)
            .ok_or_else(|| fmt_err!(Layout, "delta binary packed block size overflow"))?;
        // Guard the divisors below: miniblock_size (hence block_size_values) is a
        // validated non-zero multiple of 32 for any iterator that reaches here (the
        // empty-buffer iterator short-circuits above), but a div-by-zero would
        // panic and abort the JVM.
        if block_size_values == 0 {
            return Ok(self.page_data.as_ptr());
        }
        // Locate the last block and its populated-miniblock count from the header,
        // independent of how far the iterator has been advanced. blocks_remaining
        // identifies the last block correctly whether get_end_pointer is called on
        // a fresh iterator or mid-decode.
        let total_block_values = (self.value_count as usize).saturating_sub(1);
        let total_blocks = total_block_values.div_ceil(block_size_values);
        let last_block_values =
            total_block_values.saturating_sub(total_blocks.saturating_sub(1) * block_size_values);
        let last_block_miniblocks = last_block_values.div_ceil(miniblock_size);

        // Skip the populated miniblocks of the current block. It is the last block
        // when no full blocks follow it (blocks_remaining == 0).
        let current_block_miniblocks = if blocks_remaining == 0 {
            last_block_miniblocks
        } else {
            miniblocks_per_block
        };
        let max_bits = if TypeId::of::<U>() == TypeId::of::<i32>() {
            33
        } else {
            size_of::<U>() * 8
        };
        while miniblock_index < current_block_miniblocks {
            let bitwidth_idx = block_bitwidths_offset
                .checked_add(miniblock_index)
                .ok_or_else(|| fmt_err!(Layout, "delta binary packed bit width index overflow"))?;
            let num_bits = *page_data
                .get(bitwidth_idx)
                .ok_or_else(|| fmt_err!(Layout, "delta binary packed bit width out of bounds"))?;
            if validate_bitwidth && num_bits as usize > max_bits {
                return Err(fmt_err!(
                    Layout,
                    "delta binary packed bit width {} exceeds {}-bit target width",
                    num_bits,
                    max_bits
                ));
            }
            let miniblock_bytes =
                miniblock_size
                    .checked_mul(num_bits as usize)
                    .ok_or_else(|| {
                        fmt_err!(Layout, "delta binary packed miniblock byte size overflow")
                    })?
                    / 8;
            miniblock_offset = miniblock_offset
                .checked_add(miniblock_bytes)
                .ok_or_else(|| fmt_err!(Layout, "delta binary packed miniblock offset overflow"))?;
            miniblock_index += 1;
        }

        // Skip the remaining blocks
        while blocks_remaining > 0 {
            page_data = page_data.get(miniblock_offset..).ok_or_else(|| {
                fmt_err!(Layout, "delta binary packed block offset out of bounds")
            })?;
            let (_min_delta, offset) = zigzag_leb128::decode(page_data)
                .map_err(|_| fmt_err!(Layout, "failed to decode min delta"))?;
            page_data = &page_data[offset..];
            miniblock_offset = miniblocks_per_block;
            blocks_remaining -= 1;

            // This block is the last one when none remain after it.
            let block_miniblocks = if blocks_remaining == 0 {
                last_block_miniblocks
            } else {
                miniblocks_per_block
            };
            for i in 0..block_miniblocks {
                let num_bits = *page_data.get(i).ok_or_else(|| {
                    fmt_err!(Layout, "delta binary packed bit width out of bounds")
                })?;
                if validate_bitwidth && num_bits as usize > max_bits {
                    return Err(fmt_err!(
                        Layout,
                        "delta binary packed bit width {} exceeds {}-bit target width",
                        num_bits,
                        max_bits
                    ));
                }
                let miniblock_bytes =
                    miniblock_size
                        .checked_mul(num_bits as usize)
                        .ok_or_else(|| {
                            fmt_err!(Layout, "delta binary packed miniblock byte size overflow")
                        })?
                        / 8;
                miniblock_offset =
                    miniblock_offset
                        .checked_add(miniblock_bytes)
                        .ok_or_else(|| {
                            fmt_err!(Layout, "delta binary packed miniblock offset overflow")
                        })?;
            }
        }

        let end = page_data
            .get(miniblock_offset..)
            .ok_or_else(|| fmt_err!(Layout, "delta binary packed block exceeds page size"))?;
        Ok(end.as_ptr())
    }

    /// How many values the header of the page declares.
    pub(crate) fn value_count(&self) -> usize {
        self.value_count as usize
    }

    /// Where the current block starts in the encoded values.
    fn block_offset(&self) -> usize {
        self.data.len() - self.page_data.len()
    }

    /// Total number of blocks declared by the header (`0` when `value_count <= 1`).
    fn total_blocks(&self) -> ParquetResult<u64> {
        if self.value_count <= 1 {
            return Ok(0);
        }
        let block_size = (self.miniblocks_per_block as u64)
            .checked_mul(self.miniblock_size as u64)
            .ok_or_else(|| fmt_err!(Layout, "delta binary packed block size overflow"))?;
        if block_size == 0 {
            return Ok(0);
        }
        Ok((self.value_count - 1).div_ceil(block_size))
    }

    /// Goes to block `block`, which starts at `offset` (`block == total_blocks` lands at the end).
    fn go_to_block(&mut self, block: usize, offset: usize) -> ParquetResult<()> {
        let outside = || fmt_err!(Layout, "delta binary packed block offset out of bounds");
        let total_blocks = self.total_blocks()?;
        self.blocks_remaining = total_blocks.checked_sub(block as u64).ok_or_else(outside)?;
        self.page_data = self.data.get(offset..).ok_or_else(outside)?;
        // the end of the page, if it has no such block
        self.miniblock_index = self.miniblocks_per_block;
        self.miniblock_offset = 0;
        self.advance_block(0)
    }

    #[inline]
    pub fn advance_block(&mut self, offset: usize) -> ParquetResult<()> {
        if self.blocks_remaining == 0 {
            return Ok(());
        }

        self.page_data = self
            .page_data
            .get(offset..)
            .ok_or_else(|| fmt_err!(Layout, "delta binary packed block offset out of bounds"))?;
        let (min_delta, offset) = zigzag_leb128::decode(self.page_data)
            .map_err(|_| fmt_err!(Layout, "failed to decode min delta"))?;
        if TypeId::of::<U>() == TypeId::of::<u32>() && i32::try_from(min_delta).is_err() {
            return Err(fmt_err!(
                Layout,
                "delta binary packed min delta {} exceeds 32-bit range",
                min_delta
            ));
        }
        self.min_delta = min_delta.as_();
        self.block_bitwidths_offset = offset;
        self.miniblock_offset = offset
            .checked_add(self.miniblocks_per_block)
            .ok_or_else(|| fmt_err!(Layout, "delta binary packed miniblock offset overflow"))?;
        if self.miniblock_offset > self.page_data.len() {
            return Err(fmt_err!(
                Layout,
                "delta binary packed block header exceeds page size"
            ));
        }
        self.miniblock_index = 0;
        self.blocks_remaining -= 1;
        Ok(())
    }

    #[inline]
    pub(crate) fn next_miniblock(&mut self) -> ParquetResult<Option<Miniblock<'a>>> {
        if self.miniblock_index == self.miniblocks_per_block {
            // The current block is exhausted. If there are no more blocks, we're done.
            if self.blocks_remaining == 0 {
                return Ok(None);
            }
            // Advance lazily so the last miniblock in the previous block is decoded
            // with its own min_delta.
            self.advance_block(self.miniblock_offset)?;
        }

        let bitwidth_idx = self
            .block_bitwidths_offset
            .checked_add(self.miniblock_index)
            .ok_or_else(|| fmt_err!(Layout, "delta binary packed bit width index overflow"))?;
        let num_bits = *self
            .page_data
            .get(bitwidth_idx)
            .ok_or_else(|| fmt_err!(Layout, "delta binary packed bit width out of bounds"))?;
        let miniblock_bytes = self
            .miniblock_size
            .checked_mul(num_bits as usize)
            .ok_or_else(|| fmt_err!(Layout, "delta binary packed miniblock byte size overflow"))?
            / 8;
        let next_miniblock_offset = self
            .miniblock_offset
            .checked_add(miniblock_bytes)
            .ok_or_else(|| fmt_err!(Layout, "delta binary packed miniblock offset overflow"))?;
        let current = Miniblock {
            data: self
                .page_data
                .get(self.miniblock_offset..next_miniblock_offset)
                .ok_or_else(|| {
                    fmt_err!(Layout, "delta binary packed miniblock exceeds page size")
                })?,
            num_bits,
        };

        self.miniblock_index += 1;
        self.miniblock_offset = next_miniblock_offset;

        Ok(Some(current))
    }
}

/// The values of a pack.
pub(crate) const PACK: usize = 32;

/// The packs of a page of deltas: [`PACK`] of them each, of which the size of every miniblock is a
/// multiple. The decoders read one pack at a time, which spreads what a bit width costs over its
/// values and keeps the memory of a decoder small.
pub(crate) struct DeltaPacks<'a, U> {
    miniblocks: MiniblockIterator<'a, U>,
    miniblock: Miniblock<'a>,
    /// The next pack of the miniblock.
    pack_index: usize,
}

impl<'a, U> DeltaPacks<'a, U>
where
    U: Default + WrappingAdd + Copy + 'static,
    i64: AsPrimitive<U>,
{
    pub fn new(miniblocks: MiniblockIterator<'a, U>) -> Self {
        // an empty miniblock that ends, so that the first pack takes the first miniblock
        let pack_index = miniblocks.miniblock_size / PACK;
        Self {
            miniblocks,
            miniblock: Miniblock::default(),
            pack_index,
        }
    }

    /// Where the encoded values of the page end.
    pub(crate) fn end_offset(&self) -> ParquetResult<usize> {
        let end = self.miniblocks.get_end_pointer()?;
        Ok(end as usize - self.miniblocks.data.as_ptr() as usize)
    }

    /// Where the encoded values of the page end, also validating every populated miniblock's
    /// bit-width against `U`'s target width.
    pub(crate) fn end_offset_validated(&self) -> ParquetResult<usize> {
        let end = self.miniblocks.get_end_pointer_validated()?;
        Ok(end as usize - self.miniblocks.data.as_ptr() as usize)
    }

    /// Where the block of the last pack starts in the encoded values.
    pub(crate) fn block_offset(&self) -> usize {
        self.miniblocks.block_offset()
    }

    /// Where the block of the next pack starts in the encoded values.
    pub(crate) fn next_block_offset(&self) -> usize {
        let miniblocks = &self.miniblocks;
        let is_end = miniblocks.miniblock_index == miniblocks.miniblocks_per_block
            && self.pack_index == miniblocks.miniblock_size / PACK;
        miniblocks.block_offset()
            + if is_end {
                miniblocks.miniblock_offset
            } else {
                0
            }
    }

    /// Goes from the first pack of the page to the one behind `values` values, which are at least
    /// one, and whole packs behind the first one. The block of that pack starts at `offset`.
    pub(crate) fn resume(&mut self, values: usize, offset: usize) -> ParquetResult<()> {
        if values == 0 {
            return Ok(());
        }
        let miniblocks = &mut self.miniblocks;
        if !miniblocks.has_values || values > miniblocks.value_count() {
            return Err(fmt_err!(Layout, "not enough values to iterate"));
        }
        if !(values - 1).is_multiple_of(PACK) {
            return Err(fmt_err!(
                Layout,
                "delta binary packed resume position {} is not pack-aligned",
                values
            ));
        }
        let packs_per_mb = miniblocks.miniblock_size / PACK;
        let block_packs = miniblocks
            .miniblocks_per_block
            .checked_mul(packs_per_mb)
            .filter(|&n| n > 0)
            .ok_or_else(|| fmt_err!(Layout, "not enough values to iterate"))?;
        let mut packs = (values - 1) / PACK;
        self.pack_index = packs_per_mb;
        if packs >= block_packs {
            miniblocks.go_to_block(packs / block_packs, offset)?;
            packs %= block_packs;
        }
        while packs > 0 {
            let (.., passed) = self.next_miniblock_chunk(packs)?;
            packs -= passed;
        }
        Ok(())
    }

    /// Borrows up to `max_packs` consecutive raw packs from the current (or next)
    /// miniblock, advancing `pack_index` by the returned pack count (`>= 1`).
    ///
    /// Returns `(packed_bytes, num_bits, min_delta, packs_taken)`.
    #[inline]
    pub(crate) fn next_miniblock_chunk(
        &mut self,
        max_packs: usize,
    ) -> ParquetResult<(&'a [u8], usize, U, usize)> {
        debug_assert!(max_packs > 0);
        let packs_per_mb = self.miniblocks.miniblock_size / PACK;
        if self.pack_index == packs_per_mb {
            self.miniblock = self
                .miniblocks
                .next_miniblock()?
                .ok_or_else(|| fmt_err!(Layout, "not enough values to iterate"))?;
            self.pack_index = 0;
        }
        let num_bits = self.miniblock.num_bits as usize;
        let max_bits = if TypeId::of::<U>() == TypeId::of::<i32>() {
            33
        } else {
            size_of::<U>() * 8
        };
        if num_bits > max_bits {
            return Err(fmt_err!(
                Layout,
                "delta binary packed bit width {} exceeds {}-bit target width",
                num_bits,
                max_bits
            ));
        }
        let avail_packs = packs_per_mb - self.pack_index;
        let take_packs = max_packs.min(avail_packs);
        let pack_bytes = PACK / 8 * num_bits;
        let start = self.pack_index * pack_bytes;
        let total_bytes = take_packs * pack_bytes;
        let data = self
            .miniblock
            .data
            .get(start..start + total_bytes)
            .ok_or_else(|| fmt_err!(Layout, "delta binary packed pack exceeds miniblock size"))?;
        self.pack_index += take_packs;
        Ok((data, num_bits, self.miniblocks.min_delta, take_packs))
    }
}

/// SIMD Hillis-Steele prefix sum over 33-bit wrapping `INT32` deltas (after 64-bit bit-unpack).
struct DecodeI32Wide<'a> {
    data: &'a [u8],
    num_bits: usize,
    min_delta: i32,
    last: i32,
    packs: usize,
    out: *mut i32,
}

impl crate::kernel::simd::SimdTask for DecodeI32Wide<'_> {
    type Output = i32;

    #[inline(always)]
    fn run<S: crate::kernel::simd::Simd>(self, _: S) -> i32 {
        use std::simd::num::SimdUint;
        use std::simd::{simd_swizzle, Simd};

        let Self {
            data,
            num_bits,
            min_delta,
            mut last,
            packs,
            mut out,
        } = self;
        let pack_bytes = 4 * num_bits;
        let min_v = Simd::<i32, 8>::splat(min_delta);
        let zero = Simd::<i32, 8>::splat(0);
        let mut tmp = [0u64; PACK];
        for p in 0..packs {
            let slice = &data[p * pack_bytes..(p + 1) * pack_bytes];
            unpack64(slice, tmp.as_mut_ptr(), num_bits);
            for chunk in tmp.as_chunks::<8>().0 {
                let d = Simd::<u64, 8>::from_array(*chunk).cast::<i32>() + min_v;
                // 3-step Hillis-Steele inclusive prefix sum across 8 `i32` lanes.
                let s1 = d + simd_swizzle!(d, zero, [8, 0, 1, 2, 3, 4, 5, 6]);
                let s2 = s1 + simd_swizzle!(s1, zero, [8, 8, 0, 1, 2, 3, 4, 5]);
                let s3 = s2 + simd_swizzle!(s2, zero, [8, 8, 8, 8, 0, 1, 2, 3]);
                let res = s3 + Simd::<i32, 8>::splat(last);
                let arr = res.to_array();
                last = arr[7];
                // SAFETY: caller guarantees `out` has room for `packs * PACK` elements.
                unsafe {
                    out.cast::<[i32; 8]>().write_unaligned(arr);
                    out = out.add(8);
                }
            }
        }
        last
    }
}

/// SIMD horizontal sum of 33-bit wrapping `INT32` relative deltas mod 2^32.
struct SumI32Wide<'a> {
    data: &'a [u8],
    num_bits: usize,
    packs: usize,
}

impl crate::kernel::simd::SimdTask for SumI32Wide<'_> {
    type Output = i32;

    #[inline(always)]
    fn run<S: crate::kernel::simd::Simd>(self, _: S) -> i32 {
        use std::simd::num::{SimdInt, SimdUint};
        use std::simd::Simd;

        let Self { data, num_bits, packs } = self;
        let pack_bytes = 4 * num_bits;
        let mut tmp = [0u64; PACK];
        let mut acc0 = Simd::<i32, 8>::splat(0);
        let mut acc1 = Simd::<i32, 8>::splat(0);
        for p in 0..packs {
            let slice = &data[p * pack_bytes..(p + 1) * pack_bytes];
            unpack64(slice, tmp.as_mut_ptr(), num_bits);
            let chunks = tmp.as_chunks::<8>().0;
            acc0 += Simd::<u64, 8>::from_array(chunks[0]).cast::<i32>();
            acc1 += Simd::<u64, 8>::from_array(chunks[1]).cast::<i32>();
            acc0 += Simd::<u64, 8>::from_array(chunks[2]).cast::<i32>();
            acc1 += Simd::<u64, 8>::from_array(chunks[3]).cast::<i32>();
        }
        (acc0 + acc1).reduce_sum()
    }
}

/// Dispatches SIMD delta decode for `packs` full 32-element packs of `i32`.
///
/// # Safety
/// `out` must be writable for `packs * PACK` `i32` values.
#[inline]
pub(crate) unsafe fn decode_i32_chunk(
    tier: Tier,
    data: &[u8],
    num_bits: usize,
    min_delta: i32,
    last: i32,
    packs: usize,
    out: *mut i32,
) -> i32 {
    if num_bits > 32 {
        return crate::kernel::simd::dispatch(
            tier,
            DecodeI32Wide { data, num_bits, min_delta, last, packs, out },
        );
    }
    match tier.isa() {
        #[cfg(target_arch = "x86_64")]
        Isa::Avx512 => unsafe {
            avx512_prefix::decode_i32_chunk(data, num_bits, min_delta, last, packs, out)
        },
        #[cfg(target_arch = "x86_64")]
        Isa::Avx2 => unsafe {
            avx2_prefix::decode_i32_chunk(data, num_bits, min_delta, last, packs, out)
        },
        #[cfg(target_arch = "aarch64")]
        Isa::Neon => unsafe {
            neon_prefix::decode_i32_chunk(data, num_bits, min_delta, last, packs, out)
        },
        #[cfg(target_arch = "x86_64")]
        Isa::Sse2 => unsafe {
            scalar_prefix::decode_i32_chunk(data, num_bits, min_delta, last, packs, out)
        },
        #[cfg(test)]
        Isa::Scalar => unsafe {
            scalar_prefix::decode_i32_chunk(data, num_bits, min_delta, last, packs, out)
        },
    }
}

/// Dispatches SIMD delta decode for `packs` full 32-element packs of `i64`.
///
/// # Safety
/// `out` must be writable for `packs * PACK` `i64` values.
#[inline]
unsafe fn decode_i64_chunk(
    tier: Tier,
    data: &[u8],
    num_bits: usize,
    min_delta: i64,
    last: i64,
    packs: usize,
    out: *mut i64,
) -> i64 {
    match tier.isa() {
        #[cfg(target_arch = "x86_64")]
        Isa::Avx512 => unsafe {
            avx512_prefix::decode_i64_chunk(data, num_bits, min_delta, last, packs, out)
        },
        #[cfg(target_arch = "x86_64")]
        Isa::Avx2 => unsafe {
            avx2_prefix::decode_i64_chunk(data, num_bits, min_delta, last, packs, out)
        },
        #[cfg(target_arch = "aarch64")]
        Isa::Neon => unsafe {
            neon_prefix::decode_i64_chunk(data, num_bits, min_delta, last, packs, out)
        },
        #[cfg(target_arch = "x86_64")]
        Isa::Sse2 => unsafe {
            scalar_prefix::decode_i64_chunk(data, num_bits, min_delta, last, packs, out)
        },
        #[cfg(test)]
        Isa::Scalar => unsafe {
            scalar_prefix::decode_i64_chunk(data, num_bits, min_delta, last, packs, out)
        },
    }
}

/// Dispatches SIMD horizontal sum of `packs * PACK` unsigned `i32` relative deltas.
#[inline]
fn sum_i32_chunk(tier: Tier, data: &[u8], num_bits: usize, packs: usize) -> i32 {
    if num_bits == 0 {
        return 0;
    }
    if num_bits > 32 {
        return crate::kernel::simd::dispatch(tier, SumI32Wide { data, num_bits, packs });
    }
    match tier.isa() {
        #[cfg(target_arch = "x86_64")]
        Isa::Avx512 => unsafe { avx512_prefix::sum_i32_chunk(data, num_bits, packs) },
        #[cfg(target_arch = "x86_64")]
        Isa::Avx2 => unsafe { avx2_prefix::sum_i32_chunk(data, num_bits, packs) },
        #[cfg(target_arch = "aarch64")]
        Isa::Neon => neon_prefix::sum_i32_chunk(data, num_bits, packs),
        #[cfg(target_arch = "x86_64")]
        Isa::Sse2 => scalar_prefix::sum_i32_chunk(data, num_bits, packs),
        #[cfg(test)]
        Isa::Scalar => scalar_prefix::sum_i32_chunk(data, num_bits, packs),
    }
}

/// Dispatches SIMD horizontal sum of `packs * PACK` unsigned `i64` relative deltas.
#[inline]
fn sum_i64_chunk(tier: Tier, data: &[u8], num_bits: usize, packs: usize) -> i64 {
    if num_bits == 0 {
        return 0;
    }
    match tier.isa() {
        #[cfg(target_arch = "x86_64")]
        Isa::Avx512 => unsafe { avx512_prefix::sum_i64_chunk(data, num_bits, packs) },
        #[cfg(target_arch = "x86_64")]
        Isa::Avx2 => unsafe { avx2_prefix::sum_i64_chunk(data, num_bits, packs) },
        #[cfg(target_arch = "aarch64")]
        Isa::Neon => neon_prefix::sum_i64_chunk(data, num_bits, packs),
        #[cfg(target_arch = "x86_64")]
        Isa::Sse2 => scalar_prefix::sum_i64_chunk(data, num_bits, packs),
        #[cfg(test)]
        Isa::Scalar => scalar_prefix::sum_i64_chunk(data, num_bits, packs),
    }
}

#[cfg(any(test, target_arch = "x86_64"))]
mod scalar_prefix {
    use super::PACK;
    use crate::parquet_read::decoders::unpack::{unpack32, unpack64};

    #[inline]
    pub(super) unsafe fn decode_i32_chunk(
        data: &[u8],
        num_bits: usize,
        min_delta: i32,
        mut last: i32,
        packs: usize,
        mut out: *mut i32,
    ) -> i32 {
        if num_bits == 0 {
            for _ in 0..packs * PACK {
                last = last.wrapping_add(min_delta);
                unsafe {
                    out.write_unaligned(last);
                    out = out.add(1);
                }
            }
            return last;
        }
        if num_bits == 32 {
            for p in 0..packs {
                let slice = &data[p * 128..(p + 1) * 128];
                let (chunks, _) = slice.as_chunks::<4>();
                for bytes in chunks {
                    let d = i32::from_le_bytes(*bytes);
                    last = last.wrapping_add(min_delta.wrapping_add(d));
                    unsafe {
                        out.write_unaligned(last);
                        out = out.add(1);
                    }
                }
            }
            return last;
        }
        let pack_bytes = 4 * num_bits;
        let mut tmp = [0u32; PACK];
        for p in 0..packs {
            let slice = &data[p * pack_bytes..(p + 1) * pack_bytes];
            unpack32(slice, tmp.as_mut_ptr(), num_bits);
            for &d in &tmp {
                last = last.wrapping_add(min_delta.wrapping_add(d as i32));
                unsafe {
                    out.write_unaligned(last);
                    out = out.add(1);
                }
            }
        }
        last
    }

    #[inline]
    pub(super) unsafe fn decode_i64_chunk(
        data: &[u8],
        num_bits: usize,
        min_delta: i64,
        mut last: i64,
        packs: usize,
        mut out: *mut i64,
    ) -> i64 {
        if num_bits == 0 {
            for _ in 0..packs * PACK {
                last = last.wrapping_add(min_delta);
                unsafe {
                    out.write_unaligned(last);
                    out = out.add(1);
                }
            }
            return last;
        }
        if num_bits == 32 {
            for p in 0..packs {
                let slice = &data[p * 128..(p + 1) * 128];
                let (chunks, _) = slice.as_chunks::<4>();
                for bytes in chunks {
                    let d = u32::from_le_bytes(*bytes) as i64;
                    last = last.wrapping_add(min_delta.wrapping_add(d));
                    unsafe {
                        out.write_unaligned(last);
                        out = out.add(1);
                    }
                }
            }
            return last;
        }
        if num_bits == 64 {
            for p in 0..packs {
                let slice = &data[p * 256..(p + 1) * 256];
                let (chunks, _) = slice.as_chunks::<8>();
                for bytes in chunks {
                    let d = i64::from_le_bytes(*bytes);
                    last = last.wrapping_add(min_delta.wrapping_add(d));
                    unsafe {
                        out.write_unaligned(last);
                        out = out.add(1);
                    }
                }
            }
            return last;
        }
        let pack_bytes = 4 * num_bits;
        let mut tmp = [0u64; PACK];
        for p in 0..packs {
            let slice = &data[p * pack_bytes..(p + 1) * pack_bytes];
            unpack64(slice, tmp.as_mut_ptr(), num_bits);
            for &d in &tmp {
                last = last.wrapping_add(min_delta.wrapping_add(d as i64));
                unsafe {
                    out.write_unaligned(last);
                    out = out.add(1);
                }
            }
        }
        last
    }

    #[inline]
    pub(super) fn sum_i32_chunk(data: &[u8], num_bits: usize, packs: usize) -> i32 {
        if num_bits == 32 {
            let mut sum = 0i32;
            for p in 0..packs {
                let (chunks, _) = data[p * 128..(p + 1) * 128].as_chunks::<4>();
                for bytes in chunks {
                    sum = sum.wrapping_add(i32::from_le_bytes(*bytes));
                }
            }
            return sum;
        }
        let pack_bytes = 4 * num_bits;
        let mut tmp = [0u32; PACK];
        let mut sum = 0i32;
        for p in 0..packs {
            let slice = &data[p * pack_bytes..(p + 1) * pack_bytes];
            unpack32(slice, tmp.as_mut_ptr(), num_bits);
            for &d in &tmp {
                sum = sum.wrapping_add(d as i32);
            }
        }
        sum
    }

    #[inline]
    pub(super) fn sum_i64_chunk(data: &[u8], num_bits: usize, packs: usize) -> i64 {
        if num_bits == 32 {
            let mut sum = 0i64;
            for p in 0..packs {
                let (chunks, _) = data[p * 128..(p + 1) * 128].as_chunks::<4>();
                for bytes in chunks {
                    sum = sum.wrapping_add(u32::from_le_bytes(*bytes) as i64);
                }
            }
            return sum;
        }
        if num_bits == 64 {
            let mut sum = 0i64;
            for p in 0..packs {
                let (chunks, _) = data[p * 256..(p + 1) * 256].as_chunks::<8>();
                for bytes in chunks {
                    sum = sum.wrapping_add(i64::from_le_bytes(*bytes));
                }
            }
            return sum;
        }
        let pack_bytes = 4 * num_bits;
        let mut tmp = [0u64; PACK];
        let mut sum = 0i64;
        for p in 0..packs {
            let slice = &data[p * pack_bytes..(p + 1) * pack_bytes];
            unpack64(slice, tmp.as_mut_ptr(), num_bits);
            for &d in &tmp {
                sum = sum.wrapping_add(d as i64);
            }
        }
        sum
    }
}

#[cfg(target_arch = "aarch64")]
mod neon_prefix {
    use super::{LaneShuffle, NarrowPlan, WidePlan, PACK};
    use crate::parquet_read::decoders::unpack::{unpack32, unpack64};
    use std::arch::aarch64::*;
    use std::mem::transmute;
    use std::simd::{u8x32, u8x64};

    #[derive(Copy, Clone)]
    struct NeonShuffle;

    impl LaneShuffle for NeonShuffle {
        const HAS_SHUFFLE: bool = true;

        #[inline(always)]
        fn shuffle_32(self, tables: u8x32, indexes: u8x32) -> u8x32 {
            unsafe {
                let t: [uint8x16_t; 2] = transmute(tables);
                let i: [uint8x16_t; 2] = transmute(indexes);
                transmute([vqtbl1q_u8(t[0], i[0]), vqtbl1q_u8(t[1], i[1])])
            }
        }

        #[inline(always)]
        fn shuffle_64(self, tables: u8x64, indexes: u8x64) -> u8x64 {
            unsafe {
                let t: [uint8x16_t; 4] = transmute(tables);
                let i: [uint8x16_t; 4] = transmute(indexes);
                transmute([
                    vqtbl1q_u8(t[0], i[0]),
                    vqtbl1q_u8(t[1], i[1]),
                    vqtbl1q_u8(t[2], i[2]),
                    vqtbl1q_u8(t[3], i[3]),
                ])
            }
        }
    }

    /// Inclusive prefix sum of one 4-lane `i32` vector: `[a, a+b, a+b+c, a+b+c+d]`.
    #[inline(always)]
    unsafe fn prefix4_i32(x: int32x4_t, zero: int32x4_t) -> int32x4_t {
        unsafe {
            let v1 = vaddq_s32(x, vextq_s32::<3>(zero, x));
            vaddq_s32(v1, vextq_s32::<2>(zero, v1))
        }
    }

    /// Prefix-sums 8 elements (`d0`, `d1`), chains `carry`, and stores to `dst[0..8]`.
    #[inline(always)]
    unsafe fn prefix_store_8_i32(
        d0: int32x4_t,
        d1: int32x4_t,
        v_min: int32x4_t,
        zero: int32x4_t,
        carry: &mut int32x4_t,
        dst: *mut i32,
    ) {
        unsafe {
            let p0 = prefix4_i32(vaddq_s32(d0, v_min), zero);
            let p1 = prefix4_i32(vaddq_s32(d1, v_min), zero);
            let s0 = vdupq_laneq_s32::<3>(p0);
            let s1 = vdupq_laneq_s32::<3>(p1);
            let p1_s = vaddq_s32(p1, s0);
            let s01 = vaddq_s32(s0, s1);
            let c = *carry;
            vst1q_s32(dst, vaddq_s32(p0, c));
            vst1q_s32(dst.add(4), vaddq_s32(p1_s, c));
            *carry = vaddq_s32(c, s01);
        }
    }

    /// Prefix-sums 32 `i32` relative deltas in `[int32x4_t; 8]`, chaining `carry`.
    #[inline(always)]
    unsafe fn prefix_store_32_i32(
        vecs: [int32x4_t; 8],
        v_min: int32x4_t,
        zero: int32x4_t,
        carry: &mut int32x4_t,
        dst: *mut i32,
    ) {
        unsafe {
            prefix_store_8_i32(vecs[0], vecs[1], v_min, zero, carry, dst);
            prefix_store_8_i32(vecs[2], vecs[3], v_min, zero, carry, dst.add(8));
            prefix_store_8_i32(vecs[4], vecs[5], v_min, zero, carry, dst.add(16));
            prefix_store_8_i32(vecs[6], vecs[7], v_min, zero, carry, dst.add(24));
        }
    }

    #[inline(always)]
    unsafe fn widen_u8x16x2_to_i32x4x8(b0: uint8x16_t, b1: uint8x16_t) -> [int32x4_t; 8] {
        unsafe {
            let w0 = vmovl_u8(vget_low_u8(b0));
            let w1 = vmovl_high_u8(b0);
            let w2 = vmovl_u8(vget_low_u8(b1));
            let w3 = vmovl_high_u8(b1);
            [
                vreinterpretq_s32_u32(vmovl_u16(vget_low_u16(w0))),
                vreinterpretq_s32_u32(vmovl_high_u16(w0)),
                vreinterpretq_s32_u32(vmovl_u16(vget_low_u16(w1))),
                vreinterpretq_s32_u32(vmovl_high_u16(w1)),
                vreinterpretq_s32_u32(vmovl_u16(vget_low_u16(w2))),
                vreinterpretq_s32_u32(vmovl_high_u16(w2)),
                vreinterpretq_s32_u32(vmovl_u16(vget_low_u16(w3))),
                vreinterpretq_s32_u32(vmovl_high_u16(w3)),
            ]
        }
    }

    #[inline(always)]
    unsafe fn widen_u8x32_to_i32x4x8(bytes: *const u8) -> [int32x4_t; 8] {
        unsafe { widen_u8x16x2_to_i32x4x8(vld1q_u8(bytes), vld1q_u8(bytes.add(16))) }
    }

    #[inline(always)]
    unsafe fn widen_u16x32_to_i32x4x8(bytes: *const u8) -> [int32x4_t; 8] {
        unsafe {
            let w0 = vreinterpretq_u16_u8(vld1q_u8(bytes));
            let w1 = vreinterpretq_u16_u8(vld1q_u8(bytes.add(16)));
            let w2 = vreinterpretq_u16_u8(vld1q_u8(bytes.add(32)));
            let w3 = vreinterpretq_u16_u8(vld1q_u8(bytes.add(48)));
            [
                vreinterpretq_s32_u32(vmovl_u16(vget_low_u16(w0))),
                vreinterpretq_s32_u32(vmovl_high_u16(w0)),
                vreinterpretq_s32_u32(vmovl_u16(vget_low_u16(w1))),
                vreinterpretq_s32_u32(vmovl_high_u16(w1)),
                vreinterpretq_s32_u32(vmovl_u16(vget_low_u16(w2))),
                vreinterpretq_s32_u32(vmovl_high_u16(w2)),
                vreinterpretq_s32_u32(vmovl_u16(vget_low_u16(w3))),
                vreinterpretq_s32_u32(vmovl_high_u16(w3)),
            ]
        }
    }

    #[inline]
    pub(super) unsafe fn decode_i32_chunk(
        data: &[u8],
        num_bits: usize,
        min_delta: i32,
        last: i32,
        packs: usize,
        mut out: *mut i32,
    ) -> i32 {
        unsafe {
            if num_bits == 0 {
                let m1 = min_delta;
                let m2 = m1.wrapping_add(m1);
                let m3 = m2.wrapping_add(m1);
                let m4 = m2.wrapping_add(m2);
                let ramp_arr = [m1, m2, m3, m4];
                let ramp = vld1q_s32(ramp_arr.as_ptr());
                let step4 = vdupq_n_s32(m4);
                let step8 = vdupq_n_s32(m4.wrapping_add(m4));
                let mut v0 = vaddq_s32(vdupq_n_s32(last), ramp);
                let mut v1 = vaddq_s32(v0, step4);
                for _ in 0..packs * 4 {
                    vst1q_s32(out, v0);
                    vst1q_s32(out.add(4), v1);
                    v0 = vaddq_s32(v0, step8);
                    v1 = vaddq_s32(v1, step8);
                    out = out.add(8);
                }
                return last.wrapping_add(min_delta.wrapping_mul((packs * PACK) as i32));
            }

            let pack_bytes = 4 * num_bits;
            let v_min = vdupq_n_s32(min_delta);
            let zero = vdupq_n_s32(0);
            let mut carry = vdupq_n_s32(last);

            match num_bits {
                1..=7 => {
                    let plan = *NarrowPlan::for_width(num_bits);
                    let mut p = 0;
                    while p + 2 <= packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let b: [uint8x16_t; 4] = transmute(
                            plan.unpack_64_raw(NeonShuffle, data.as_ptr().add(p * pack_bytes)),
                        );
                        let vecs0 = widen_u8x16x2_to_i32x4x8(b[0], b[1]);
                        prefix_store_32_i32(vecs0, v_min, zero, &mut carry, out);
                        let vecs1 = widen_u8x16x2_to_i32x4x8(b[2], b[3]);
                        prefix_store_32_i32(vecs1, v_min, zero, &mut carry, out.add(PACK));
                        out = out.add(2 * PACK);
                        p += 2;
                    }
                    while p < packs {
                        let b: [uint8x16_t; 2] =
                            transmute(plan.unpack_32_safe(NeonShuffle, &data[p * pack_bytes..]));
                        let vecs = widen_u8x16x2_to_i32x4x8(b[0], b[1]);
                        prefix_store_32_i32(vecs, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                        p += 1;
                    }
                }
                8 => {
                    for p in 0..packs {
                        let vecs = widen_u8x32_to_i32x4x8(data.as_ptr().add(p * pack_bytes));
                        prefix_store_32_i32(vecs, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                16 => {
                    for p in 0..packs {
                        let vecs = widen_u16x32_to_i32x4x8(data.as_ptr().add(p * pack_bytes));
                        prefix_store_32_i32(vecs, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                9..=25 => {
                    let plan = *WidePlan::for_width(num_bits);
                    let mut p = 0;
                    while p < packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let (lo, hi) =
                            plan.unpack_32_raw(NeonShuffle, data.as_ptr().add(p * pack_bytes));
                        let lo_v: [int32x4_t; 4] = transmute(lo);
                        let hi_v: [int32x4_t; 4] = transmute(hi);
                        let vecs = [
                            lo_v[0], lo_v[1], lo_v[2], lo_v[3], hi_v[0], hi_v[1], hi_v[2], hi_v[3],
                        ];
                        prefix_store_32_i32(vecs, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                        p += 1;
                    }
                    while p < packs {
                        let (lo, hi) = plan.unpack_32_safe(NeonShuffle, &data[p * pack_bytes..]);
                        let lo_v: [int32x4_t; 4] = transmute(lo);
                        let hi_v: [int32x4_t; 4] = transmute(hi);
                        let vecs = [
                            lo_v[0], lo_v[1], lo_v[2], lo_v[3], hi_v[0], hi_v[1], hi_v[2], hi_v[3],
                        ];
                        prefix_store_32_i32(vecs, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                        p += 1;
                    }
                }
                32 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<i32>();
                        let vecs = [
                            vld1q_s32(ptr),
                            vld1q_s32(ptr.add(4)),
                            vld1q_s32(ptr.add(8)),
                            vld1q_s32(ptr.add(12)),
                            vld1q_s32(ptr.add(16)),
                            vld1q_s32(ptr.add(20)),
                            vld1q_s32(ptr.add(24)),
                            vld1q_s32(ptr.add(28)),
                        ];
                        prefix_store_32_i32(vecs, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                _ => {
                    let mut tmp = [0u32; PACK];
                    for p in 0..packs {
                        let slice = &data[p * pack_bytes..(p + 1) * pack_bytes];
                        unpack32(slice, tmp.as_mut_ptr(), num_bits);
                        let ptr = tmp.as_ptr().cast::<i32>();
                        let vecs = [
                            vld1q_s32(ptr),
                            vld1q_s32(ptr.add(4)),
                            vld1q_s32(ptr.add(8)),
                            vld1q_s32(ptr.add(12)),
                            vld1q_s32(ptr.add(16)),
                            vld1q_s32(ptr.add(20)),
                            vld1q_s32(ptr.add(24)),
                            vld1q_s32(ptr.add(28)),
                        ];
                        prefix_store_32_i32(vecs, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
            }
            vgetq_lane_s32::<0>(carry)
        }
    }

    /// Prefix-sums 4 `i64` elements (`d0`, `d1`), chains `carry`, and stores to `dst[0..4]`.
    #[inline(always)]
    unsafe fn prefix_store_4_i64(
        d0: int64x2_t,
        d1: int64x2_t,
        v_min: int64x2_t,
        zero: int64x2_t,
        carry: &mut int64x2_t,
        dst: *mut i64,
    ) {
        unsafe {
            let x0 = vaddq_s64(d0, v_min);
            let x1 = vaddq_s64(d1, v_min);
            let p0 = vaddq_s64(x0, vextq_s64::<1>(zero, x0));
            let p1 = vaddq_s64(x1, vextq_s64::<1>(zero, x1));
            let s0 = vdupq_laneq_s64::<1>(p0);
            let s1 = vdupq_laneq_s64::<1>(p1);
            let p1_s = vaddq_s64(p1, s0);
            let s01 = vaddq_s64(s0, s1);
            let c = *carry;
            vst1q_s64(dst, vaddq_s64(p0, c));
            vst1q_s64(dst.add(2), vaddq_s64(p1_s, c));
            *carry = vaddq_s64(c, s01);
        }
    }

    /// Zero-extends 8 `u32` elements (`u0`, `u1`) to `i64` and prefix-stores them.
    #[inline(always)]
    unsafe fn prefix_store_8_u32_to_i64(
        u0: uint32x4_t,
        u1: uint32x4_t,
        v_min: int64x2_t,
        zero: int64x2_t,
        carry: &mut int64x2_t,
        dst: *mut i64,
    ) {
        unsafe {
            prefix_store_4_i64(
                vreinterpretq_s64_u64(vmovl_u32(vget_low_u32(u0))),
                vreinterpretq_s64_u64(vmovl_high_u32(u0)),
                v_min,
                zero,
                carry,
                dst,
            );
            prefix_store_4_i64(
                vreinterpretq_s64_u64(vmovl_u32(vget_low_u32(u1))),
                vreinterpretq_s64_u64(vmovl_high_u32(u1)),
                v_min,
                zero,
                carry,
                dst.add(4),
            );
        }
    }

    #[inline(always)]
    unsafe fn prefix_store_32_u32_to_i64(
        vecs: [uint32x4_t; 8],
        v_min: int64x2_t,
        zero: int64x2_t,
        carry: &mut int64x2_t,
        dst: *mut i64,
    ) {
        unsafe {
            prefix_store_8_u32_to_i64(vecs[0], vecs[1], v_min, zero, carry, dst);
            prefix_store_8_u32_to_i64(vecs[2], vecs[3], v_min, zero, carry, dst.add(8));
            prefix_store_8_u32_to_i64(vecs[4], vecs[5], v_min, zero, carry, dst.add(16));
            prefix_store_8_u32_to_i64(vecs[6], vecs[7], v_min, zero, carry, dst.add(24));
        }
    }

    #[inline]
    pub(super) unsafe fn decode_i64_chunk(
        data: &[u8],
        num_bits: usize,
        min_delta: i64,
        last: i64,
        packs: usize,
        mut out: *mut i64,
    ) -> i64 {
        unsafe {
            if num_bits == 0 {
                let m1 = min_delta;
                let m2 = m1.wrapping_add(m1);
                let ramp_arr = [m1, m2];
                let ramp = vld1q_s64(ramp_arr.as_ptr());
                let step2 = vdupq_n_s64(m2);
                let step4 = vdupq_n_s64(m2.wrapping_add(m2));
                let mut v0 = vaddq_s64(vdupq_n_s64(last), ramp);
                let mut v1 = vaddq_s64(v0, step2);
                for _ in 0..packs * 8 {
                    vst1q_s64(out, v0);
                    vst1q_s64(out.add(2), v1);
                    v0 = vaddq_s64(v0, step4);
                    v1 = vaddq_s64(v1, step4);
                    out = out.add(4);
                }
                return last.wrapping_add(min_delta.wrapping_mul((packs * PACK) as i64));
            }

            let pack_bytes = 4 * num_bits;
            let v_min = vdupq_n_s64(min_delta);
            let zero = vdupq_n_s64(0);
            let mut carry = vdupq_n_s64(last);

            match num_bits {
                1..=7 => {
                    let plan = *NarrowPlan::for_width(num_bits);
                    let mut p = 0;
                    while p + 2 <= packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let b: [uint8x16_t; 4] = transmute(
                            plan.unpack_64_raw(NeonShuffle, data.as_ptr().add(p * pack_bytes)),
                        );
                        let u32s0: [uint32x4_t; 8] =
                            transmute(widen_u8x16x2_to_i32x4x8(b[0], b[1]));
                        prefix_store_32_u32_to_i64(u32s0, v_min, zero, &mut carry, out);
                        let u32s1: [uint32x4_t; 8] =
                            transmute(widen_u8x16x2_to_i32x4x8(b[2], b[3]));
                        prefix_store_32_u32_to_i64(u32s1, v_min, zero, &mut carry, out.add(PACK));
                        out = out.add(2 * PACK);
                        p += 2;
                    }
                    while p < packs {
                        let b: [uint8x16_t; 2] =
                            transmute(plan.unpack_32_safe(NeonShuffle, &data[p * pack_bytes..]));
                        let u32s: [uint32x4_t; 8] = transmute(widen_u8x16x2_to_i32x4x8(b[0], b[1]));
                        prefix_store_32_u32_to_i64(u32s, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                        p += 1;
                    }
                }
                8 => {
                    for p in 0..packs {
                        let u32s: [uint32x4_t; 8] =
                            transmute(widen_u8x32_to_i32x4x8(data.as_ptr().add(p * pack_bytes)));
                        prefix_store_32_u32_to_i64(u32s, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                16 => {
                    for p in 0..packs {
                        let u32s: [uint32x4_t; 8] =
                            transmute(widen_u16x32_to_i32x4x8(data.as_ptr().add(p * pack_bytes)));
                        prefix_store_32_u32_to_i64(u32s, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                9..=25 => {
                    let plan = *WidePlan::for_width(num_bits);
                    let mut p = 0;
                    while p < packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let (lo, hi) =
                            plan.unpack_32_raw(NeonShuffle, data.as_ptr().add(p * pack_bytes));
                        let lo_v: [uint32x4_t; 4] = transmute(lo);
                        let hi_v: [uint32x4_t; 4] = transmute(hi);
                        let u32s = [
                            lo_v[0], lo_v[1], lo_v[2], lo_v[3], hi_v[0], hi_v[1], hi_v[2], hi_v[3],
                        ];
                        prefix_store_32_u32_to_i64(u32s, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                        p += 1;
                    }
                    while p < packs {
                        let (lo, hi) = plan.unpack_32_safe(NeonShuffle, &data[p * pack_bytes..]);
                        let lo_v: [uint32x4_t; 4] = transmute(lo);
                        let hi_v: [uint32x4_t; 4] = transmute(hi);
                        let u32s = [
                            lo_v[0], lo_v[1], lo_v[2], lo_v[3], hi_v[0], hi_v[1], hi_v[2], hi_v[3],
                        ];
                        prefix_store_32_u32_to_i64(u32s, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                        p += 1;
                    }
                }
                26..=31 => {
                    let mut tmp = [0u32; PACK];
                    for p in 0..packs {
                        let slice = &data[p * pack_bytes..(p + 1) * pack_bytes];
                        unpack32(slice, tmp.as_mut_ptr(), num_bits);
                        let ptr = tmp.as_ptr();
                        let u32s = [
                            vld1q_u32(ptr),
                            vld1q_u32(ptr.add(4)),
                            vld1q_u32(ptr.add(8)),
                            vld1q_u32(ptr.add(12)),
                            vld1q_u32(ptr.add(16)),
                            vld1q_u32(ptr.add(20)),
                            vld1q_u32(ptr.add(24)),
                            vld1q_u32(ptr.add(28)),
                        ];
                        prefix_store_32_u32_to_i64(u32s, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                32 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<u32>();
                        let u32s = [
                            vld1q_u32(ptr),
                            vld1q_u32(ptr.add(4)),
                            vld1q_u32(ptr.add(8)),
                            vld1q_u32(ptr.add(12)),
                            vld1q_u32(ptr.add(16)),
                            vld1q_u32(ptr.add(20)),
                            vld1q_u32(ptr.add(24)),
                            vld1q_u32(ptr.add(28)),
                        ];
                        prefix_store_32_u32_to_i64(u32s, v_min, zero, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                64 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<i64>();
                        for j in (0..PACK).step_by(4) {
                            prefix_store_4_i64(
                                vld1q_s64(ptr.add(j)),
                                vld1q_s64(ptr.add(j + 2)),
                                v_min,
                                zero,
                                &mut carry,
                                out.add(j),
                            );
                        }
                        out = out.add(PACK);
                    }
                }
                _ => {
                    let mut tmp = [0u64; PACK];
                    for p in 0..packs {
                        let slice = &data[p * pack_bytes..(p + 1) * pack_bytes];
                        unpack64(slice, tmp.as_mut_ptr(), num_bits);
                        let ptr = tmp.as_ptr().cast::<i64>();
                        for j in (0..PACK).step_by(4) {
                            prefix_store_4_i64(
                                vld1q_s64(ptr.add(j)),
                                vld1q_s64(ptr.add(j + 2)),
                                v_min,
                                zero,
                                &mut carry,
                                out.add(j),
                            );
                        }
                        out = out.add(PACK);
                    }
                }
            }
            vgetq_lane_s64::<0>(carry)
        }
    }

    #[inline(always)]
    unsafe fn acc_8_i32(vecs: [int32x4_t; 8], acc0: &mut int32x4_t, acc1: &mut int32x4_t) {
        unsafe {
            let s01 = vaddq_s32(vecs[0], vecs[1]);
            let s23 = vaddq_s32(vecs[2], vecs[3]);
            let s45 = vaddq_s32(vecs[4], vecs[5]);
            let s67 = vaddq_s32(vecs[6], vecs[7]);
            *acc0 = vaddq_s32(*acc0, vaddq_s32(s01, s23));
            *acc1 = vaddq_s32(*acc1, vaddq_s32(s45, s67));
        }
    }

    #[inline]
    pub(super) fn sum_i32_chunk(data: &[u8], num_bits: usize, packs: usize) -> i32 {
        let pack_bytes = 4 * num_bits;
        unsafe {
            match num_bits {
                1..=7 => {
                    let plan = *NarrowPlan::for_width(num_bits);
                    let mut acc0 = vdupq_n_u32(0);
                    let mut acc1 = vdupq_n_u32(0);
                    let mut p = 0;
                    while p + 2 <= packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let b: [uint8x16_t; 4] = transmute(
                            plan.unpack_64_raw(NeonShuffle, data.as_ptr().add(p * pack_bytes)),
                        );
                        let s0 = vpadalq_u8(vpaddlq_u8(b[0]), b[1]);
                        let s1 = vpadalq_u8(vpaddlq_u8(b[2]), b[3]);
                        acc0 = vpadalq_u16(acc0, s0);
                        acc1 = vpadalq_u16(acc1, s1);
                        p += 2;
                    }
                    while p < packs {
                        let b: [uint8x16_t; 2] =
                            transmute(plan.unpack_32_safe(NeonShuffle, &data[p * pack_bytes..]));
                        let s0 = vpadalq_u8(vpaddlq_u8(b[0]), b[1]);
                        acc0 = vpadalq_u16(acc0, s0);
                        p += 1;
                    }
                    vaddvq_u32(vaddq_u32(acc0, acc1)) as i32
                }
                8 => {
                    let mut acc0 = vdupq_n_u32(0);
                    let mut acc1 = vdupq_n_u32(0);
                    let mut p = 0;
                    while p + 2 <= packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        let s0 = vpadalq_u8(vpaddlq_u8(vld1q_u8(ptr)), vld1q_u8(ptr.add(16)));
                        let s1 =
                            vpadalq_u8(vpaddlq_u8(vld1q_u8(ptr.add(32))), vld1q_u8(ptr.add(48)));
                        acc0 = vpadalq_u16(acc0, s0);
                        acc1 = vpadalq_u16(acc1, s1);
                        p += 2;
                    }
                    while p < packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        let s0 = vpadalq_u8(vpaddlq_u8(vld1q_u8(ptr)), vld1q_u8(ptr.add(16)));
                        acc0 = vpadalq_u16(acc0, s0);
                        p += 1;
                    }
                    vaddvq_u32(vaddq_u32(acc0, acc1)) as i32
                }
                16 => {
                    let mut acc0 = vdupq_n_u32(0);
                    let mut acc1 = vdupq_n_u32(0);
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        acc0 = vpadalq_u16(acc0, vreinterpretq_u16_u8(vld1q_u8(ptr)));
                        acc1 = vpadalq_u16(acc1, vreinterpretq_u16_u8(vld1q_u8(ptr.add(16))));
                        acc0 = vpadalq_u16(acc0, vreinterpretq_u16_u8(vld1q_u8(ptr.add(32))));
                        acc1 = vpadalq_u16(acc1, vreinterpretq_u16_u8(vld1q_u8(ptr.add(48))));
                    }
                    vaddvq_u32(vaddq_u32(acc0, acc1)) as i32
                }
                9..=25 => {
                    let plan = *WidePlan::for_width(num_bits);
                    let mut acc0 = vdupq_n_s32(0);
                    let mut acc1 = vdupq_n_s32(0);
                    let mut p = 0;
                    while p < packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let (lo, hi) =
                            plan.unpack_32_raw(NeonShuffle, data.as_ptr().add(p * pack_bytes));
                        let lo_v: [int32x4_t; 4] = transmute(lo);
                        let hi_v: [int32x4_t; 4] = transmute(hi);
                        acc_8_i32(
                            [
                                lo_v[0], lo_v[1], lo_v[2], lo_v[3], hi_v[0], hi_v[1], hi_v[2],
                                hi_v[3],
                            ],
                            &mut acc0,
                            &mut acc1,
                        );
                        p += 1;
                    }
                    while p < packs {
                        let (lo, hi) = plan.unpack_32_safe(NeonShuffle, &data[p * pack_bytes..]);
                        let lo_v: [int32x4_t; 4] = transmute(lo);
                        let hi_v: [int32x4_t; 4] = transmute(hi);
                        acc_8_i32(
                            [
                                lo_v[0], lo_v[1], lo_v[2], lo_v[3], hi_v[0], hi_v[1], hi_v[2],
                                hi_v[3],
                            ],
                            &mut acc0,
                            &mut acc1,
                        );
                        p += 1;
                    }
                    vaddvq_s32(vaddq_s32(acc0, acc1))
                }
                32 => {
                    let mut acc0 = vdupq_n_s32(0);
                    let mut acc1 = vdupq_n_s32(0);
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<i32>();
                        acc_8_i32(
                            [
                                vld1q_s32(ptr),
                                vld1q_s32(ptr.add(4)),
                                vld1q_s32(ptr.add(8)),
                                vld1q_s32(ptr.add(12)),
                                vld1q_s32(ptr.add(16)),
                                vld1q_s32(ptr.add(20)),
                                vld1q_s32(ptr.add(24)),
                                vld1q_s32(ptr.add(28)),
                            ],
                            &mut acc0,
                            &mut acc1,
                        );
                    }
                    vaddvq_s32(vaddq_s32(acc0, acc1))
                }
                _ => {
                    let mut acc0 = vdupq_n_s32(0);
                    let mut acc1 = vdupq_n_s32(0);
                    let mut tmp = [0u32; PACK];
                    for p in 0..packs {
                        unpack32(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr().cast::<i32>();
                        acc_8_i32(
                            [
                                vld1q_s32(ptr),
                                vld1q_s32(ptr.add(4)),
                                vld1q_s32(ptr.add(8)),
                                vld1q_s32(ptr.add(12)),
                                vld1q_s32(ptr.add(16)),
                                vld1q_s32(ptr.add(20)),
                                vld1q_s32(ptr.add(24)),
                                vld1q_s32(ptr.add(28)),
                            ],
                            &mut acc0,
                            &mut acc1,
                        );
                    }
                    vaddvq_s32(vaddq_s32(acc0, acc1))
                }
            }
        }
    }

    #[inline(always)]
    unsafe fn acc_8_u32_to_i64(
        vecs: [uint32x4_t; 8],
        acc0: &mut uint64x2_t,
        acc1: &mut uint64x2_t,
    ) {
        unsafe {
            for &v in &vecs[..4] {
                *acc0 = vpadalq_u32(*acc0, v);
            }
            for &v in &vecs[4..] {
                *acc1 = vpadalq_u32(*acc1, v);
            }
        }
    }

    #[inline]
    pub(super) fn sum_i64_chunk(data: &[u8], num_bits: usize, packs: usize) -> i64 {
        let pack_bytes = 4 * num_bits;
        unsafe {
            let mut acc0 = vdupq_n_u64(0);
            let mut acc1 = vdupq_n_u64(0);
            match num_bits {
                1..=7 => {
                    let plan = *NarrowPlan::for_width(num_bits);
                    let mut p = 0;
                    while p + 2 <= packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let b: [uint8x16_t; 4] = transmute(
                            plan.unpack_64_raw(NeonShuffle, data.as_ptr().add(p * pack_bytes)),
                        );
                        let s0 = vpadalq_u8(vpaddlq_u8(b[0]), b[1]);
                        let s1 = vpadalq_u8(vpaddlq_u8(b[2]), b[3]);
                        acc0 = vpadalq_u32(acc0, vpaddlq_u16(s0));
                        acc1 = vpadalq_u32(acc1, vpaddlq_u16(s1));
                        p += 2;
                    }
                    while p < packs {
                        let b: [uint8x16_t; 2] =
                            transmute(plan.unpack_32_safe(NeonShuffle, &data[p * pack_bytes..]));
                        let s0 = vpadalq_u8(vpaddlq_u8(b[0]), b[1]);
                        acc0 = vpadalq_u32(acc0, vpaddlq_u16(s0));
                        p += 1;
                    }
                }
                8 => {
                    let mut p = 0;
                    while p + 2 <= packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        let s0 = vpadalq_u8(vpaddlq_u8(vld1q_u8(ptr)), vld1q_u8(ptr.add(16)));
                        let s1 =
                            vpadalq_u8(vpaddlq_u8(vld1q_u8(ptr.add(32))), vld1q_u8(ptr.add(48)));
                        acc0 = vpadalq_u32(acc0, vpaddlq_u16(s0));
                        acc1 = vpadalq_u32(acc1, vpaddlq_u16(s1));
                        p += 2;
                    }
                    while p < packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        let s0 = vpadalq_u8(vpaddlq_u8(vld1q_u8(ptr)), vld1q_u8(ptr.add(16)));
                        acc0 = vpadalq_u32(acc0, vpaddlq_u16(s0));
                        p += 1;
                    }
                }
                16 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        let t0 = vpadalq_u16(
                            vpaddlq_u16(vreinterpretq_u16_u8(vld1q_u8(ptr))),
                            vreinterpretq_u16_u8(vld1q_u8(ptr.add(16))),
                        );
                        let t1 = vpadalq_u16(
                            vpaddlq_u16(vreinterpretq_u16_u8(vld1q_u8(ptr.add(32)))),
                            vreinterpretq_u16_u8(vld1q_u8(ptr.add(48))),
                        );
                        acc0 = vpadalq_u32(acc0, t0);
                        acc1 = vpadalq_u32(acc1, t1);
                    }
                }
                9..=25 => {
                    let plan = *WidePlan::for_width(num_bits);
                    let mut p = 0;
                    while p < packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let (lo, hi) =
                            plan.unpack_32_raw(NeonShuffle, data.as_ptr().add(p * pack_bytes));
                        let lo_v: [uint32x4_t; 4] = transmute(lo);
                        let hi_v: [uint32x4_t; 4] = transmute(hi);
                        acc_8_u32_to_i64(
                            [
                                lo_v[0], lo_v[1], lo_v[2], lo_v[3], hi_v[0], hi_v[1], hi_v[2],
                                hi_v[3],
                            ],
                            &mut acc0,
                            &mut acc1,
                        );
                        p += 1;
                    }
                    while p < packs {
                        let (lo, hi) = plan.unpack_32_safe(NeonShuffle, &data[p * pack_bytes..]);
                        let lo_v: [uint32x4_t; 4] = transmute(lo);
                        let hi_v: [uint32x4_t; 4] = transmute(hi);
                        acc_8_u32_to_i64(
                            [
                                lo_v[0], lo_v[1], lo_v[2], lo_v[3], hi_v[0], hi_v[1], hi_v[2],
                                hi_v[3],
                            ],
                            &mut acc0,
                            &mut acc1,
                        );
                        p += 1;
                    }
                }
                26..=31 => {
                    let mut tmp = [0u32; PACK];
                    for p in 0..packs {
                        unpack32(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr();
                        acc_8_u32_to_i64(
                            [
                                vld1q_u32(ptr),
                                vld1q_u32(ptr.add(4)),
                                vld1q_u32(ptr.add(8)),
                                vld1q_u32(ptr.add(12)),
                                vld1q_u32(ptr.add(16)),
                                vld1q_u32(ptr.add(20)),
                                vld1q_u32(ptr.add(24)),
                                vld1q_u32(ptr.add(28)),
                            ],
                            &mut acc0,
                            &mut acc1,
                        );
                    }
                }
                32 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<u32>();
                        acc_8_u32_to_i64(
                            [
                                vld1q_u32(ptr),
                                vld1q_u32(ptr.add(4)),
                                vld1q_u32(ptr.add(8)),
                                vld1q_u32(ptr.add(12)),
                                vld1q_u32(ptr.add(16)),
                                vld1q_u32(ptr.add(20)),
                                vld1q_u32(ptr.add(24)),
                                vld1q_u32(ptr.add(28)),
                            ],
                            &mut acc0,
                            &mut acc1,
                        );
                    }
                }
                64 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<u64>();
                        for j in (0..PACK).step_by(4) {
                            acc0 = vaddq_u64(acc0, vld1q_u64(ptr.add(j)));
                            acc1 = vaddq_u64(acc1, vld1q_u64(ptr.add(j + 2)));
                        }
                    }
                }
                _ => {
                    let mut tmp = [0u64; PACK];
                    for p in 0..packs {
                        unpack64(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr();
                        for j in (0..PACK).step_by(4) {
                            acc0 = vaddq_u64(acc0, vld1q_u64(ptr.add(j)));
                            acc1 = vaddq_u64(acc1, vld1q_u64(ptr.add(j + 2)));
                        }
                    }
                }
            }
            vaddvq_u64(vaddq_u64(acc0, acc1)) as i64
        }
    }
}

#[cfg(target_arch = "x86_64")]
mod avx2_prefix {
    use super::{LaneShuffle, NarrowPlan, WidePlan, PACK};
    use crate::parquet_read::decoders::unpack::{unpack32, unpack64};
    use std::arch::x86_64::*;
    use std::mem::transmute;
    use std::simd::{u8x32, u8x64};

    #[derive(Copy, Clone)]
    struct Avx2Shuffle(());

    impl LaneShuffle for Avx2Shuffle {
        const HAS_SHUFFLE: bool = true;

        #[inline(always)]
        fn shuffle_32(self, tables: u8x32, indexes: u8x32) -> u8x32 {
            // SAFETY: token only constructed inside `#[target_feature(enable = "avx2")]`.
            unsafe { _mm256_shuffle_epi8(tables.into(), indexes.into()) }.into()
        }

        #[inline(always)]
        fn shuffle_64(self, tables: u8x64, indexes: u8x64) -> u8x64 {
            // SAFETY: token only constructed inside `#[target_feature(enable = "avx2")]`.
            unsafe {
                let t: [__m256i; 2] = transmute(tables);
                let i: [__m256i; 2] = transmute(indexes);
                transmute([
                    _mm256_shuffle_epi8(t[0], i[0]),
                    _mm256_shuffle_epi8(t[1], i[1]),
                ])
            }
        }
    }

    #[inline(always)]
    unsafe fn prefix8_i32(x: __m256i) -> __m256i {
        unsafe {
            let t1 = _mm256_add_epi32(x, _mm256_slli_si256::<4>(x));
            let t2 = _mm256_add_epi32(t1, _mm256_slli_si256::<8>(t1));
            let lo_sum = _mm256_shuffle_epi32::<0xFF>(t2);
            let lo_to_hi = _mm256_permute2x128_si256::<0x08>(lo_sum, lo_sum);
            _mm256_add_epi32(t2, lo_to_hi)
        }
    }

    #[inline(always)]
    unsafe fn prefix_store_16_i32(
        d0: __m256i,
        d1: __m256i,
        v_min: __m256i,
        idx7: __m256i,
        carry: &mut __m256i,
        dst: *mut i32,
    ) {
        unsafe {
            let p0 = prefix8_i32(_mm256_add_epi32(d0, v_min));
            let p1 = prefix8_i32(_mm256_add_epi32(d1, v_min));
            let s0 = _mm256_permutevar8x32_epi32(p0, idx7);
            let s1 = _mm256_permutevar8x32_epi32(p1, idx7);
            let p1_s = _mm256_add_epi32(p1, s0);
            let s01 = _mm256_add_epi32(s0, s1);
            let c = *carry;
            _mm256_storeu_si256(dst.cast::<__m256i>(), _mm256_add_epi32(p0, c));
            _mm256_storeu_si256(dst.add(8).cast::<__m256i>(), _mm256_add_epi32(p1_s, c));
            *carry = _mm256_add_epi32(c, s01);
        }
    }

    #[inline(always)]
    unsafe fn prefix_store_32_i32(
        v: [__m256i; 4],
        v_min: __m256i,
        idx7: __m256i,
        carry: &mut __m256i,
        dst: *mut i32,
    ) {
        unsafe {
            prefix_store_16_i32(v[0], v[1], v_min, idx7, carry, dst);
            prefix_store_16_i32(v[2], v[3], v_min, idx7, carry, dst.add(16));
        }
    }

    #[inline(always)]
    unsafe fn widen_m256i_u8_to_i32x8x4(v: __m256i) -> [__m256i; 4] {
        unsafe {
            let lo128 = _mm256_castsi256_si128(v);
            let hi128 = _mm256_extracti128_si256::<1>(v);
            [
                _mm256_cvtepu8_epi32(lo128),
                _mm256_cvtepu8_epi32(_mm_srli_si128::<8>(lo128)),
                _mm256_cvtepu8_epi32(hi128),
                _mm256_cvtepu8_epi32(_mm_srli_si128::<8>(hi128)),
            ]
        }
    }

    #[inline(always)]
    unsafe fn load_u8x32_as_i32x8x4(ptr: *const u8) -> [__m256i; 4] {
        unsafe { widen_m256i_u8_to_i32x8x4(_mm256_loadu_si256(ptr.cast::<__m256i>())) }
    }

    #[inline(always)]
    unsafe fn load_u16x32_as_i32x8x4(ptr: *const u8) -> [__m256i; 4] {
        unsafe {
            [
                _mm256_cvtepu16_epi32(_mm_loadu_si128(ptr.cast::<__m128i>())),
                _mm256_cvtepu16_epi32(_mm_loadu_si128(ptr.add(16).cast::<__m128i>())),
                _mm256_cvtepu16_epi32(_mm_loadu_si128(ptr.add(32).cast::<__m128i>())),
                _mm256_cvtepu16_epi32(_mm_loadu_si128(ptr.add(48).cast::<__m128i>())),
            ]
        }
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn decode_i32_chunk(
        data: &[u8],
        num_bits: usize,
        min_delta: i32,
        last: i32,
        packs: usize,
        mut out: *mut i32,
    ) -> i32 {
        unsafe {
            if num_bits == 0 {
                let ramp_arr: [i32; 8] =
                    std::array::from_fn(|i| min_delta.wrapping_mul((i + 1) as i32));
                let ramp = _mm256_loadu_si256(ramp_arr.as_ptr().cast::<__m256i>());
                let step8 = _mm256_set1_epi32(min_delta.wrapping_mul(8));
                let step16 = _mm256_set1_epi32(min_delta.wrapping_mul(16));
                let mut v0 = _mm256_add_epi32(_mm256_set1_epi32(last), ramp);
                let mut v1 = _mm256_add_epi32(v0, step8);
                for _ in 0..packs * 2 {
                    _mm256_storeu_si256(out.cast::<__m256i>(), v0);
                    _mm256_storeu_si256(out.add(8).cast::<__m256i>(), v1);
                    v0 = _mm256_add_epi32(v0, step16);
                    v1 = _mm256_add_epi32(v1, step16);
                    out = out.add(16);
                }
                return last.wrapping_add(min_delta.wrapping_mul((packs * PACK) as i32));
            }

            let shuffle = Avx2Shuffle(());
            let pack_bytes = 4 * num_bits;
            let v_min = _mm256_set1_epi32(min_delta);
            let idx7 = _mm256_set1_epi32(7);
            let mut carry = _mm256_set1_epi32(last);

            match num_bits {
                1..=7 => {
                    let plan = *NarrowPlan::for_width(num_bits);
                    let mut p = 0;
                    while p + 2 <= packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let [v0, v1]: [__m256i; 2] = transmute(
                            plan.unpack_64_raw(shuffle, data.as_ptr().add(p * pack_bytes)),
                        );
                        prefix_store_32_i32(
                            widen_m256i_u8_to_i32x8x4(v0),
                            v_min,
                            idx7,
                            &mut carry,
                            out,
                        );
                        prefix_store_32_i32(
                            widen_m256i_u8_to_i32x8x4(v1),
                            v_min,
                            idx7,
                            &mut carry,
                            out.add(PACK),
                        );
                        out = out.add(2 * PACK);
                        p += 2;
                    }
                    while p < packs {
                        let v: __m256i =
                            plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]).into();
                        prefix_store_32_i32(
                            widen_m256i_u8_to_i32x8x4(v),
                            v_min,
                            idx7,
                            &mut carry,
                            out,
                        );
                        out = out.add(PACK);
                        p += 1;
                    }
                }
                8 => {
                    for p in 0..packs {
                        let v = load_u8x32_as_i32x8x4(data.as_ptr().add(p * pack_bytes));
                        prefix_store_32_i32(v, v_min, idx7, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                16 => {
                    for p in 0..packs {
                        let v = load_u16x32_as_i32x8x4(data.as_ptr().add(p * pack_bytes));
                        prefix_store_32_i32(v, v_min, idx7, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                9..=25 => {
                    let plan = *WidePlan::for_width(num_bits);
                    let mut p = 0;
                    while p < packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let (lo, hi) =
                            plan.unpack_32_raw(shuffle, data.as_ptr().add(p * pack_bytes));
                        let lo_v: [__m256i; 2] = transmute(lo);
                        let hi_v: [__m256i; 2] = transmute(hi);
                        prefix_store_32_i32(
                            [lo_v[0], lo_v[1], hi_v[0], hi_v[1]],
                            v_min,
                            idx7,
                            &mut carry,
                            out,
                        );
                        out = out.add(PACK);
                        p += 1;
                    }
                    while p < packs {
                        let (lo, hi) = plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]);
                        let lo_v: [__m256i; 2] = transmute(lo);
                        let hi_v: [__m256i; 2] = transmute(hi);
                        prefix_store_32_i32(
                            [lo_v[0], lo_v[1], hi_v[0], hi_v[1]],
                            v_min,
                            idx7,
                            &mut carry,
                            out,
                        );
                        out = out.add(PACK);
                        p += 1;
                    }
                }
                32 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m256i>();
                        let v = [
                            _mm256_loadu_si256(ptr),
                            _mm256_loadu_si256(ptr.add(1)),
                            _mm256_loadu_si256(ptr.add(2)),
                            _mm256_loadu_si256(ptr.add(3)),
                        ];
                        prefix_store_32_i32(v, v_min, idx7, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                _ => {
                    let mut tmp = [0u32; PACK];
                    for p in 0..packs {
                        unpack32(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr().cast::<__m256i>();
                        let v = [
                            _mm256_loadu_si256(ptr),
                            _mm256_loadu_si256(ptr.add(1)),
                            _mm256_loadu_si256(ptr.add(2)),
                            _mm256_loadu_si256(ptr.add(3)),
                        ];
                        prefix_store_32_i32(v, v_min, idx7, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
            }
            _mm_cvtsi128_si32(_mm256_castsi256_si128(carry))
        }
    }

    #[inline(always)]
    unsafe fn prefix4_i64(x: __m256i) -> __m256i {
        unsafe {
            let t1 = _mm256_add_epi64(x, _mm256_slli_si256::<8>(x));
            let lo_sum = _mm256_unpackhi_epi64(t1, t1);
            let lo_to_hi = _mm256_permute2x128_si256::<0x08>(lo_sum, lo_sum);
            _mm256_add_epi64(t1, lo_to_hi)
        }
    }

    #[inline(always)]
    unsafe fn prefix_store_8_i64(
        d0: __m256i,
        d1: __m256i,
        v_min: __m256i,
        carry: &mut __m256i,
        dst: *mut i64,
    ) {
        unsafe {
            let p0 = prefix4_i64(_mm256_add_epi64(d0, v_min));
            let p1 = prefix4_i64(_mm256_add_epi64(d1, v_min));
            let s0 = _mm256_permute4x64_epi64::<0xFF>(p0);
            let s1 = _mm256_permute4x64_epi64::<0xFF>(p1);
            let p1_s = _mm256_add_epi64(p1, s0);
            let s01 = _mm256_add_epi64(s0, s1);
            let c = *carry;
            _mm256_storeu_si256(dst.cast::<__m256i>(), _mm256_add_epi64(p0, c));
            _mm256_storeu_si256(dst.add(4).cast::<__m256i>(), _mm256_add_epi64(p1_s, c));
            *carry = _mm256_add_epi64(c, s01);
        }
    }

    #[inline(always)]
    unsafe fn prefix_store_32_m256i_u8_to_i64(
        v: __m256i,
        v_min: __m256i,
        carry: &mut __m256i,
        dst: *mut i64,
    ) {
        unsafe {
            let lo128 = _mm256_castsi256_si128(v);
            let hi128 = _mm256_extracti128_si256::<1>(v);
            prefix_store_8_i64(
                _mm256_cvtepu8_epi64(lo128),
                _mm256_cvtepu8_epi64(_mm_srli_si128::<4>(lo128)),
                v_min,
                carry,
                dst,
            );
            prefix_store_8_i64(
                _mm256_cvtepu8_epi64(_mm_srli_si128::<8>(lo128)),
                _mm256_cvtepu8_epi64(_mm_srli_si128::<12>(lo128)),
                v_min,
                carry,
                dst.add(8),
            );
            prefix_store_8_i64(
                _mm256_cvtepu8_epi64(hi128),
                _mm256_cvtepu8_epi64(_mm_srli_si128::<4>(hi128)),
                v_min,
                carry,
                dst.add(16),
            );
            prefix_store_8_i64(
                _mm256_cvtepu8_epi64(_mm_srli_si128::<8>(hi128)),
                _mm256_cvtepu8_epi64(_mm_srli_si128::<12>(hi128)),
                v_min,
                carry,
                dst.add(24),
            );
        }
    }

    #[inline(always)]
    unsafe fn prefix_store_32_u32_vecs_to_i64(
        vecs: [__m256i; 4],
        v_min: __m256i,
        carry: &mut __m256i,
        dst: *mut i64,
    ) {
        unsafe {
            for (i, &v) in vecs.iter().enumerate() {
                let d0 = _mm256_cvtepu32_epi64(_mm256_castsi256_si128(v));
                let d1 = _mm256_cvtepu32_epi64(_mm256_extracti128_si256::<1>(v));
                prefix_store_8_i64(d0, d1, v_min, carry, dst.add(i * 8));
            }
        }
    }

    #[inline(always)]
    unsafe fn prefix_store_32_u32_to_i64(
        ptr: *const u32,
        v_min: __m256i,
        carry: &mut __m256i,
        dst: *mut i64,
    ) {
        unsafe {
            for j in (0..PACK).step_by(8) {
                let d0 = _mm256_cvtepu32_epi64(_mm_loadu_si128(ptr.add(j).cast::<__m128i>()));
                let d1 = _mm256_cvtepu32_epi64(_mm_loadu_si128(ptr.add(j + 4).cast::<__m128i>()));
                prefix_store_8_i64(d0, d1, v_min, carry, dst.add(j));
            }
        }
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn decode_i64_chunk(
        data: &[u8],
        num_bits: usize,
        min_delta: i64,
        last: i64,
        packs: usize,
        mut out: *mut i64,
    ) -> i64 {
        unsafe {
            if num_bits == 0 {
                let ramp_arr: [i64; 4] =
                    std::array::from_fn(|i| min_delta.wrapping_mul((i + 1) as i64));
                let ramp = _mm256_loadu_si256(ramp_arr.as_ptr().cast::<__m256i>());
                let step4 = _mm256_set1_epi64x(min_delta.wrapping_mul(4));
                let step8 = _mm256_set1_epi64x(min_delta.wrapping_mul(8));
                let mut v0 = _mm256_add_epi64(_mm256_set1_epi64x(last), ramp);
                let mut v1 = _mm256_add_epi64(v0, step4);
                for _ in 0..packs * 4 {
                    _mm256_storeu_si256(out.cast::<__m256i>(), v0);
                    _mm256_storeu_si256(out.add(4).cast::<__m256i>(), v1);
                    v0 = _mm256_add_epi64(v0, step8);
                    v1 = _mm256_add_epi64(v1, step8);
                    out = out.add(8);
                }
                return last.wrapping_add(min_delta.wrapping_mul((packs * PACK) as i64));
            }

            let shuffle = Avx2Shuffle(());
            let pack_bytes = 4 * num_bits;
            let v_min = _mm256_set1_epi64x(min_delta);
            let mut carry = _mm256_set1_epi64x(last);

            match num_bits {
                1..=7 => {
                    let plan = *NarrowPlan::for_width(num_bits);
                    let mut p = 0;
                    while p + 2 <= packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let [v0, v1]: [__m256i; 2] = transmute(
                            plan.unpack_64_raw(shuffle, data.as_ptr().add(p * pack_bytes)),
                        );
                        prefix_store_32_m256i_u8_to_i64(v0, v_min, &mut carry, out);
                        prefix_store_32_m256i_u8_to_i64(v1, v_min, &mut carry, out.add(PACK));
                        out = out.add(2 * PACK);
                        p += 2;
                    }
                    while p < packs {
                        let v: __m256i =
                            plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]).into();
                        prefix_store_32_m256i_u8_to_i64(v, v_min, &mut carry, out);
                        out = out.add(PACK);
                        p += 1;
                    }
                }
                8 => {
                    for p in 0..packs {
                        let v =
                            _mm256_loadu_si256(data.as_ptr().add(p * pack_bytes).cast::<__m256i>());
                        prefix_store_32_m256i_u8_to_i64(v, v_min, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                16 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        for j in (0..PACK).step_by(8) {
                            let d0 = _mm256_cvtepu16_epi64(_mm_loadl_epi64(
                                ptr.add(j * 2).cast::<__m128i>(),
                            ));
                            let d1 = _mm256_cvtepu16_epi64(_mm_loadl_epi64(
                                ptr.add((j + 4) * 2).cast::<__m128i>(),
                            ));
                            prefix_store_8_i64(d0, d1, v_min, &mut carry, out.add(j));
                        }
                        out = out.add(PACK);
                    }
                }
                9..=25 => {
                    let plan = *WidePlan::for_width(num_bits);
                    let mut p = 0;
                    while p < packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let (lo, hi) =
                            plan.unpack_32_raw(shuffle, data.as_ptr().add(p * pack_bytes));
                        let lo_v: [__m256i; 2] = transmute(lo);
                        let hi_v: [__m256i; 2] = transmute(hi);
                        prefix_store_32_u32_vecs_to_i64(
                            [lo_v[0], lo_v[1], hi_v[0], hi_v[1]],
                            v_min,
                            &mut carry,
                            out,
                        );
                        out = out.add(PACK);
                        p += 1;
                    }
                    while p < packs {
                        let (lo, hi) = plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]);
                        let lo_v: [__m256i; 2] = transmute(lo);
                        let hi_v: [__m256i; 2] = transmute(hi);
                        prefix_store_32_u32_vecs_to_i64(
                            [lo_v[0], lo_v[1], hi_v[0], hi_v[1]],
                            v_min,
                            &mut carry,
                            out,
                        );
                        out = out.add(PACK);
                        p += 1;
                    }
                }
                26..=31 => {
                    let mut tmp = [0u32; PACK];
                    for p in 0..packs {
                        unpack32(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        prefix_store_32_u32_to_i64(tmp.as_ptr(), v_min, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                32 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<u32>();
                        prefix_store_32_u32_to_i64(ptr, v_min, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                64 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m256i>();
                        for j in 0..4 {
                            let d0 = _mm256_loadu_si256(ptr.add(j * 2));
                            let d1 = _mm256_loadu_si256(ptr.add(j * 2 + 1));
                            prefix_store_8_i64(d0, d1, v_min, &mut carry, out.add(j * 8));
                        }
                        out = out.add(PACK);
                    }
                }
                _ => {
                    let mut tmp = [0u64; PACK];
                    for p in 0..packs {
                        unpack64(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr().cast::<__m256i>();
                        for j in 0..4 {
                            let d0 = _mm256_loadu_si256(ptr.add(j * 2));
                            let d1 = _mm256_loadu_si256(ptr.add(j * 2 + 1));
                            prefix_store_8_i64(d0, d1, v_min, &mut carry, out.add(j * 8));
                        }
                        out = out.add(PACK);
                    }
                }
            }
            _mm_cvtsi128_si64(_mm256_castsi256_si128(carry))
        }
    }

    #[inline(always)]
    unsafe fn hsum_i32(v: __m256i) -> i32 {
        unsafe {
            let hi = _mm256_extracti128_si256::<1>(v);
            let lo = _mm256_castsi256_si128(v);
            let s4 = _mm_add_epi32(lo, hi);
            let s2 = _mm_add_epi32(s4, _mm_shuffle_epi32::<0x4E>(s4));
            let s1 = _mm_add_epi32(s2, _mm_shuffle_epi32::<0xB1>(s2));
            _mm_cvtsi128_si32(s1)
        }
    }

    #[inline(always)]
    unsafe fn hsum_i64(v: __m256i) -> i64 {
        unsafe {
            let hi = _mm256_extracti128_si256::<1>(v);
            let lo = _mm256_castsi256_si128(v);
            let s2 = _mm_add_epi64(lo, hi);
            let s1 = _mm_add_epi64(s2, _mm_unpackhi_epi64(s2, s2));
            _mm_cvtsi128_si64(s1)
        }
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn sum_i32_chunk(data: &[u8], num_bits: usize, packs: usize) -> i32 {
        unsafe {
            let shuffle = Avx2Shuffle(());
            let pack_bytes = 4 * num_bits;
            let mut acc0 = _mm256_setzero_si256();
            let mut acc1 = _mm256_setzero_si256();
            match num_bits {
                1..=7 => {
                    let plan = *NarrowPlan::for_width(num_bits);
                    let zero = _mm256_setzero_si256();
                    let mut p = 0;
                    while p + 2 <= packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let [v0, v1]: [__m256i; 2] = transmute(
                            plan.unpack_64_raw(shuffle, data.as_ptr().add(p * pack_bytes)),
                        );
                        acc0 = _mm256_add_epi64(acc0, _mm256_sad_epu8(v0, zero));
                        acc1 = _mm256_add_epi64(acc1, _mm256_sad_epu8(v1, zero));
                        p += 2;
                    }
                    while p < packs {
                        let v: __m256i =
                            plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]).into();
                        acc0 = _mm256_add_epi64(acc0, _mm256_sad_epu8(v, zero));
                        p += 1;
                    }
                    return hsum_i64(_mm256_add_epi64(acc0, acc1)) as i32;
                }
                8 => {
                    let zero = _mm256_setzero_si256();
                    let mut p = 0;
                    while p + 2 <= packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m256i>();
                        acc0 =
                            _mm256_add_epi64(acc0, _mm256_sad_epu8(_mm256_loadu_si256(ptr), zero));
                        acc1 = _mm256_add_epi64(
                            acc1,
                            _mm256_sad_epu8(_mm256_loadu_si256(ptr.add(1)), zero),
                        );
                        p += 2;
                    }
                    while p < packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m256i>();
                        acc0 =
                            _mm256_add_epi64(acc0, _mm256_sad_epu8(_mm256_loadu_si256(ptr), zero));
                        p += 1;
                    }
                    return hsum_i64(_mm256_add_epi64(acc0, acc1)) as i32;
                }
                16 => {
                    for p in 0..packs {
                        let v = load_u16x32_as_i32x8x4(data.as_ptr().add(p * pack_bytes));
                        acc0 = _mm256_add_epi32(acc0, _mm256_add_epi32(v[0], v[1]));
                        acc1 = _mm256_add_epi32(acc1, _mm256_add_epi32(v[2], v[3]));
                    }
                }
                9..=25 => {
                    let plan = *WidePlan::for_width(num_bits);
                    let mut p = 0;
                    while p < packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let (lo, hi) =
                            plan.unpack_32_raw(shuffle, data.as_ptr().add(p * pack_bytes));
                        let lo_v: [__m256i; 2] = transmute(lo);
                        let hi_v: [__m256i; 2] = transmute(hi);
                        acc0 = _mm256_add_epi32(acc0, _mm256_add_epi32(lo_v[0], lo_v[1]));
                        acc1 = _mm256_add_epi32(acc1, _mm256_add_epi32(hi_v[0], hi_v[1]));
                        p += 1;
                    }
                    while p < packs {
                        let (lo, hi) = plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]);
                        let lo_v: [__m256i; 2] = transmute(lo);
                        let hi_v: [__m256i; 2] = transmute(hi);
                        acc0 = _mm256_add_epi32(acc0, _mm256_add_epi32(lo_v[0], lo_v[1]));
                        acc1 = _mm256_add_epi32(acc1, _mm256_add_epi32(hi_v[0], hi_v[1]));
                        p += 1;
                    }
                }
                32 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m256i>();
                        acc0 = _mm256_add_epi32(
                            acc0,
                            _mm256_add_epi32(
                                _mm256_loadu_si256(ptr),
                                _mm256_loadu_si256(ptr.add(1)),
                            ),
                        );
                        acc1 = _mm256_add_epi32(
                            acc1,
                            _mm256_add_epi32(
                                _mm256_loadu_si256(ptr.add(2)),
                                _mm256_loadu_si256(ptr.add(3)),
                            ),
                        );
                    }
                }
                _ => {
                    let mut tmp = [0u32; PACK];
                    for p in 0..packs {
                        unpack32(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr().cast::<__m256i>();
                        acc0 = _mm256_add_epi32(
                            acc0,
                            _mm256_add_epi32(
                                _mm256_loadu_si256(ptr),
                                _mm256_loadu_si256(ptr.add(1)),
                            ),
                        );
                        acc1 = _mm256_add_epi32(
                            acc1,
                            _mm256_add_epi32(
                                _mm256_loadu_si256(ptr.add(2)),
                                _mm256_loadu_si256(ptr.add(3)),
                            ),
                        );
                    }
                }
            }
            hsum_i32(_mm256_add_epi32(acc0, acc1))
        }
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn sum_i64_chunk(data: &[u8], num_bits: usize, packs: usize) -> i64 {
        unsafe {
            let shuffle = Avx2Shuffle(());
            let pack_bytes = 4 * num_bits;
            let mut acc0 = _mm256_setzero_si256();
            let mut acc1 = _mm256_setzero_si256();
            match num_bits {
                1..=7 => {
                    let plan = *NarrowPlan::for_width(num_bits);
                    let zero = _mm256_setzero_si256();
                    let mut p = 0;
                    while p + 2 <= packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let [v0, v1]: [__m256i; 2] = transmute(
                            plan.unpack_64_raw(shuffle, data.as_ptr().add(p * pack_bytes)),
                        );
                        acc0 = _mm256_add_epi64(acc0, _mm256_sad_epu8(v0, zero));
                        acc1 = _mm256_add_epi64(acc1, _mm256_sad_epu8(v1, zero));
                        p += 2;
                    }
                    while p < packs {
                        let v: __m256i =
                            plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]).into();
                        acc0 = _mm256_add_epi64(acc0, _mm256_sad_epu8(v, zero));
                        p += 1;
                    }
                }
                8 => {
                    let zero = _mm256_setzero_si256();
                    let mut p = 0;
                    while p + 2 <= packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m256i>();
                        acc0 =
                            _mm256_add_epi64(acc0, _mm256_sad_epu8(_mm256_loadu_si256(ptr), zero));
                        acc1 = _mm256_add_epi64(
                            acc1,
                            _mm256_sad_epu8(_mm256_loadu_si256(ptr.add(1)), zero),
                        );
                        p += 2;
                    }
                    while p < packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m256i>();
                        acc0 =
                            _mm256_add_epi64(acc0, _mm256_sad_epu8(_mm256_loadu_si256(ptr), zero));
                        p += 1;
                    }
                }
                16 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        for j in (0..PACK).step_by(8) {
                            acc0 = _mm256_add_epi64(
                                acc0,
                                _mm256_cvtepu16_epi64(_mm_loadl_epi64(
                                    ptr.add(j * 2).cast::<__m128i>(),
                                )),
                            );
                            acc1 = _mm256_add_epi64(
                                acc1,
                                _mm256_cvtepu16_epi64(_mm_loadl_epi64(
                                    ptr.add((j + 4) * 2).cast::<__m128i>(),
                                )),
                            );
                        }
                    }
                }
                9..=25 => {
                    let plan = *WidePlan::for_width(num_bits);
                    let mut p = 0;
                    while p < packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let (lo, hi) =
                            plan.unpack_32_raw(shuffle, data.as_ptr().add(p * pack_bytes));
                        let lo_v: [__m256i; 2] = transmute(lo);
                        let hi_v: [__m256i; 2] = transmute(hi);
                        for v in [lo_v[0], lo_v[1], hi_v[0], hi_v[1]] {
                            acc0 = _mm256_add_epi64(
                                acc0,
                                _mm256_cvtepu32_epi64(_mm256_castsi256_si128(v)),
                            );
                            acc1 = _mm256_add_epi64(
                                acc1,
                                _mm256_cvtepu32_epi64(_mm256_extracti128_si256::<1>(v)),
                            );
                        }
                        p += 1;
                    }
                    while p < packs {
                        let (lo, hi) = plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]);
                        let lo_v: [__m256i; 2] = transmute(lo);
                        let hi_v: [__m256i; 2] = transmute(hi);
                        for v in [lo_v[0], lo_v[1], hi_v[0], hi_v[1]] {
                            acc0 = _mm256_add_epi64(
                                acc0,
                                _mm256_cvtepu32_epi64(_mm256_castsi256_si128(v)),
                            );
                            acc1 = _mm256_add_epi64(
                                acc1,
                                _mm256_cvtepu32_epi64(_mm256_extracti128_si256::<1>(v)),
                            );
                        }
                        p += 1;
                    }
                }
                26..=31 => {
                    let mut tmp = [0u32; PACK];
                    for p in 0..packs {
                        unpack32(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr();
                        for j in (0..PACK).step_by(8) {
                            acc0 = _mm256_add_epi64(
                                acc0,
                                _mm256_cvtepu32_epi64(_mm_loadu_si128(
                                    ptr.add(j).cast::<__m128i>(),
                                )),
                            );
                            acc1 = _mm256_add_epi64(
                                acc1,
                                _mm256_cvtepu32_epi64(_mm_loadu_si128(
                                    ptr.add(j + 4).cast::<__m128i>(),
                                )),
                            );
                        }
                    }
                }
                32 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<u32>();
                        for j in (0..PACK).step_by(8) {
                            acc0 = _mm256_add_epi64(
                                acc0,
                                _mm256_cvtepu32_epi64(_mm_loadu_si128(
                                    ptr.add(j).cast::<__m128i>(),
                                )),
                            );
                            acc1 = _mm256_add_epi64(
                                acc1,
                                _mm256_cvtepu32_epi64(_mm_loadu_si128(
                                    ptr.add(j + 4).cast::<__m128i>(),
                                )),
                            );
                        }
                    }
                }
                64 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m256i>();
                        for j in 0..4 {
                            acc0 = _mm256_add_epi64(acc0, _mm256_loadu_si256(ptr.add(j * 2)));
                            acc1 = _mm256_add_epi64(acc1, _mm256_loadu_si256(ptr.add(j * 2 + 1)));
                        }
                    }
                }
                _ => {
                    let mut tmp = [0u64; PACK];
                    for p in 0..packs {
                        unpack64(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr().cast::<__m256i>();
                        for j in 0..4 {
                            acc0 = _mm256_add_epi64(acc0, _mm256_loadu_si256(ptr.add(j * 2)));
                            acc1 = _mm256_add_epi64(acc1, _mm256_loadu_si256(ptr.add(j * 2 + 1)));
                        }
                    }
                }
            }
            hsum_i64(_mm256_add_epi64(acc0, acc1))
        }
    }
}

#[cfg(target_arch = "x86_64")]
mod avx512_prefix {
    use super::{LaneShuffle, NarrowPlan, WidePlan, PACK};
    use crate::parquet_read::decoders::unpack::{unpack32, unpack64};
    use std::arch::x86_64::*;
    use std::mem::transmute;
    use std::simd::{u8x32, u8x64};

    static PERM4_I32: [i32; 16] = [0, 0, 0, 0, 3, 3, 3, 3, 0, 0, 0, 0, 11, 11, 11, 11];
    static PERM8_I32: [i32; 16] = [0, 0, 0, 0, 0, 0, 0, 0, 7, 7, 7, 7, 7, 7, 7, 7];
    static PERM2_I64: [i64; 8] = [0, 0, 1, 1, 0, 0, 5, 5];
    static PERM4_I64: [i64; 8] = [0, 0, 0, 0, 3, 3, 3, 3];

    #[derive(Copy, Clone)]
    struct Avx512Shuffle(());

    impl LaneShuffle for Avx512Shuffle {
        const HAS_SHUFFLE: bool = true;

        #[inline(always)]
        fn shuffle_32(self, tables: u8x32, indexes: u8x32) -> u8x32 {
            unsafe { _mm256_shuffle_epi8(tables.into(), indexes.into()) }.into()
        }

        #[inline(always)]
        fn shuffle_64(self, tables: u8x64, indexes: u8x64) -> u8x64 {
            unsafe { _mm512_shuffle_epi8(tables.into(), indexes.into()) }.into()
        }
    }

    #[inline(always)]
    unsafe fn prefix16_i32(x: __m512i, perm4: __m512i, perm8: __m512i) -> __m512i {
        unsafe {
            let t1 = _mm512_add_epi32(x, _mm512_bslli_epi128::<4>(x));
            let t2 = _mm512_add_epi32(t1, _mm512_bslli_epi128::<8>(t1));
            let t3 = _mm512_add_epi32(t2, _mm512_maskz_permutexvar_epi32(0xF0F0, perm4, t2));
            _mm512_add_epi32(t3, _mm512_maskz_permutexvar_epi32(0xFF00, perm8, t3))
        }
    }

    #[inline(always)]
    unsafe fn prefix_store_32_i32(
        d0: __m512i,
        d1: __m512i,
        v_min: __m512i,
        perms: (__m512i, __m512i, __m512i),
        carry: &mut __m512i,
        dst: *mut i32,
    ) {
        let (perm4, perm8, idx15) = perms;
        unsafe {
            let p0 = prefix16_i32(_mm512_add_epi32(d0, v_min), perm4, perm8);
            let p1 = prefix16_i32(_mm512_add_epi32(d1, v_min), perm4, perm8);
            let s0 = _mm512_permutexvar_epi32(idx15, p0);
            let s1 = _mm512_permutexvar_epi32(idx15, p1);
            let p1_s = _mm512_add_epi32(p1, s0);
            let s01 = _mm512_add_epi32(s0, s1);
            let c = *carry;
            _mm512_storeu_si512(dst.cast::<__m512i>(), _mm512_add_epi32(p0, c));
            _mm512_storeu_si512(dst.add(16).cast::<__m512i>(), _mm512_add_epi32(p1_s, c));
            *carry = _mm512_add_epi32(c, s01);
        }
    }

    #[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq")]
    pub(super) unsafe fn decode_i32_chunk(
        data: &[u8],
        num_bits: usize,
        min_delta: i32,
        last: i32,
        packs: usize,
        mut out: *mut i32,
    ) -> i32 {
        unsafe {
            if num_bits == 0 {
                let ramp_arr: [i32; 16] =
                    std::array::from_fn(|i| min_delta.wrapping_mul((i + 1) as i32));
                let ramp = _mm512_loadu_si512(ramp_arr.as_ptr().cast::<__m512i>());
                let step16 = _mm512_set1_epi32(min_delta.wrapping_mul(16));
                let step32 = _mm512_set1_epi32(min_delta.wrapping_mul(32));
                let mut v0 = _mm512_add_epi32(_mm512_set1_epi32(last), ramp);
                let mut v1 = _mm512_add_epi32(v0, step16);
                for _ in 0..packs {
                    _mm512_storeu_si512(out.cast::<__m512i>(), v0);
                    _mm512_storeu_si512(out.add(16).cast::<__m512i>(), v1);
                    v0 = _mm512_add_epi32(v0, step32);
                    v1 = _mm512_add_epi32(v1, step32);
                    out = out.add(PACK);
                }
                return last.wrapping_add(min_delta.wrapping_mul((packs * PACK) as i32));
            }

            let shuffle = Avx512Shuffle(());
            let pack_bytes = 4 * num_bits;
            let v_min = _mm512_set1_epi32(min_delta);
            let perms = (
                _mm512_loadu_si512(PERM4_I32.as_ptr().cast::<__m512i>()),
                _mm512_loadu_si512(PERM8_I32.as_ptr().cast::<__m512i>()),
                _mm512_set1_epi32(15),
            );
            let mut carry = _mm512_set1_epi32(last);

            match num_bits {
                1..=7 => {
                    let plan = *NarrowPlan::for_width(num_bits);
                    let mut p = 0;
                    while p + 2 <= packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let [v0, v1]: [__m256i; 2] = transmute(
                            plan.unpack_64_raw(shuffle, data.as_ptr().add(p * pack_bytes)),
                        );
                        let d0 = _mm512_cvtepu8_epi32(_mm256_castsi256_si128(v0));
                        let d1 = _mm512_cvtepu8_epi32(_mm256_extracti128_si256::<1>(v0));
                        prefix_store_32_i32(d0, d1, v_min, perms, &mut carry, out);
                        let d2 = _mm512_cvtepu8_epi32(_mm256_castsi256_si128(v1));
                        let d3 = _mm512_cvtepu8_epi32(_mm256_extracti128_si256::<1>(v1));
                        prefix_store_32_i32(d2, d3, v_min, perms, &mut carry, out.add(PACK));
                        out = out.add(2 * PACK);
                        p += 2;
                    }
                    while p < packs {
                        let v: __m256i =
                            plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]).into();
                        let d0 = _mm512_cvtepu8_epi32(_mm256_castsi256_si128(v));
                        let d1 = _mm512_cvtepu8_epi32(_mm256_extracti128_si256::<1>(v));
                        prefix_store_32_i32(d0, d1, v_min, perms, &mut carry, out);
                        out = out.add(PACK);
                        p += 1;
                    }
                }
                8 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        let d0 = _mm512_cvtepu8_epi32(_mm_loadu_si128(ptr.cast::<__m128i>()));
                        let d1 =
                            _mm512_cvtepu8_epi32(_mm_loadu_si128(ptr.add(16).cast::<__m128i>()));
                        prefix_store_32_i32(d0, d1, v_min, perms, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                16 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        let d0 = _mm512_cvtepu16_epi32(_mm256_loadu_si256(ptr.cast::<__m256i>()));
                        let d1 = _mm512_cvtepu16_epi32(_mm256_loadu_si256(
                            ptr.add(32).cast::<__m256i>(),
                        ));
                        prefix_store_32_i32(d0, d1, v_min, perms, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                9..=25 => {
                    let plan = *WidePlan::for_width(num_bits);
                    let mut p = 0;
                    while p < packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let (lo, hi) =
                            plan.unpack_32_raw(shuffle, data.as_ptr().add(p * pack_bytes));
                        let d0: __m512i = lo.into();
                        let d1: __m512i = hi.into();
                        prefix_store_32_i32(d0, d1, v_min, perms, &mut carry, out);
                        out = out.add(PACK);
                        p += 1;
                    }
                    while p < packs {
                        let (lo, hi) = plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]);
                        let d0: __m512i = lo.into();
                        let d1: __m512i = hi.into();
                        prefix_store_32_i32(d0, d1, v_min, perms, &mut carry, out);
                        out = out.add(PACK);
                        p += 1;
                    }
                }
                32 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m512i>();
                        let d0 = _mm512_loadu_si512(ptr);
                        let d1 = _mm512_loadu_si512(ptr.add(1));
                        prefix_store_32_i32(d0, d1, v_min, perms, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
                _ => {
                    let mut tmp = [0u32; PACK];
                    for p in 0..packs {
                        unpack32(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr().cast::<__m512i>();
                        let d0 = _mm512_loadu_si512(ptr);
                        let d1 = _mm512_loadu_si512(ptr.add(1));
                        prefix_store_32_i32(d0, d1, v_min, perms, &mut carry, out);
                        out = out.add(PACK);
                    }
                }
            }
            _mm_cvtsi128_si32(_mm512_castsi512_si128(carry))
        }
    }

    #[inline(always)]
    unsafe fn prefix8_i64(x: __m512i, perm2: __m512i, perm4: __m512i) -> __m512i {
        unsafe {
            let t1 = _mm512_add_epi64(x, _mm512_bslli_epi128::<8>(x));
            let t2 = _mm512_add_epi64(t1, _mm512_maskz_permutexvar_epi64(0xCC, perm2, t1));
            _mm512_add_epi64(t2, _mm512_maskz_permutexvar_epi64(0xF0, perm4, t2))
        }
    }

    #[inline(always)]
    unsafe fn prefix_store_16_i64(
        d0: __m512i,
        d1: __m512i,
        v_min: __m512i,
        perms: (__m512i, __m512i, __m512i),
        carry: &mut __m512i,
        dst: *mut i64,
    ) {
        let (perm2, perm4, idx7) = perms;
        unsafe {
            let p0 = prefix8_i64(_mm512_add_epi64(d0, v_min), perm2, perm4);
            let p1 = prefix8_i64(_mm512_add_epi64(d1, v_min), perm2, perm4);
            let s0 = _mm512_permutexvar_epi64(idx7, p0);
            let s1 = _mm512_permutexvar_epi64(idx7, p1);
            let p1_s = _mm512_add_epi64(p1, s0);
            let s01 = _mm512_add_epi64(s0, s1);
            let c = *carry;
            _mm512_storeu_si512(dst.cast::<__m512i>(), _mm512_add_epi64(p0, c));
            _mm512_storeu_si512(dst.add(8).cast::<__m512i>(), _mm512_add_epi64(p1_s, c));
            *carry = _mm512_add_epi64(c, s01);
        }
    }

    #[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq")]
    pub(super) unsafe fn decode_i64_chunk(
        data: &[u8],
        num_bits: usize,
        min_delta: i64,
        last: i64,
        packs: usize,
        mut out: *mut i64,
    ) -> i64 {
        unsafe {
            if num_bits == 0 {
                let ramp_arr: [i64; 8] =
                    std::array::from_fn(|i| min_delta.wrapping_mul((i + 1) as i64));
                let ramp = _mm512_loadu_si512(ramp_arr.as_ptr().cast::<__m512i>());
                let step8 = _mm512_set1_epi64(min_delta.wrapping_mul(8));
                let step16 = _mm512_set1_epi64(min_delta.wrapping_mul(16));
                let mut v0 = _mm512_add_epi64(_mm512_set1_epi64(last), ramp);
                let mut v1 = _mm512_add_epi64(v0, step8);
                for _ in 0..packs * 2 {
                    _mm512_storeu_si512(out.cast::<__m512i>(), v0);
                    _mm512_storeu_si512(out.add(8).cast::<__m512i>(), v1);
                    v0 = _mm512_add_epi64(v0, step16);
                    v1 = _mm512_add_epi64(v1, step16);
                    out = out.add(16);
                }
                return last.wrapping_add(min_delta.wrapping_mul((packs * PACK) as i64));
            }

            let shuffle = Avx512Shuffle(());
            let pack_bytes = 4 * num_bits;
            let v_min = _mm512_set1_epi64(min_delta);
            let perms = (
                _mm512_loadu_si512(PERM2_I64.as_ptr().cast::<__m512i>()),
                _mm512_loadu_si512(PERM4_I64.as_ptr().cast::<__m512i>()),
                _mm512_set1_epi64(7),
            );
            let mut carry = _mm512_set1_epi64(last);

            match num_bits {
                1..=7 => {
                    let plan = *NarrowPlan::for_width(num_bits);
                    let mut p = 0;
                    while p + 2 <= packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let [v0, v1]: [__m256i; 2] = transmute(
                            plan.unpack_64_raw(shuffle, data.as_ptr().add(p * pack_bytes)),
                        );
                        for v in [v0, v1] {
                            let lo128 = _mm256_castsi256_si128(v);
                            let hi128 = _mm256_extracti128_si256::<1>(v);
                            let d0 = _mm512_cvtepu8_epi64(lo128);
                            let d1 = _mm512_cvtepu8_epi64(_mm_srli_si128::<8>(lo128));
                            let d2 = _mm512_cvtepu8_epi64(hi128);
                            let d3 = _mm512_cvtepu8_epi64(_mm_srli_si128::<8>(hi128));
                            prefix_store_16_i64(d0, d1, v_min, perms, &mut carry, out);
                            prefix_store_16_i64(d2, d3, v_min, perms, &mut carry, out.add(16));
                            out = out.add(PACK);
                        }
                        p += 2;
                    }
                    while p < packs {
                        let v: __m256i =
                            plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]).into();
                        let lo128 = _mm256_castsi256_si128(v);
                        let hi128 = _mm256_extracti128_si256::<1>(v);
                        let d0 = _mm512_cvtepu8_epi64(lo128);
                        let d1 = _mm512_cvtepu8_epi64(_mm_srli_si128::<8>(lo128));
                        let d2 = _mm512_cvtepu8_epi64(hi128);
                        let d3 = _mm512_cvtepu8_epi64(_mm_srli_si128::<8>(hi128));
                        prefix_store_16_i64(d0, d1, v_min, perms, &mut carry, out);
                        prefix_store_16_i64(d2, d3, v_min, perms, &mut carry, out.add(16));
                        out = out.add(PACK);
                        p += 1;
                    }
                }
                8 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        let d0 = _mm512_cvtepu8_epi64(_mm_loadl_epi64(ptr.cast::<__m128i>()));
                        let d1 =
                            _mm512_cvtepu8_epi64(_mm_loadl_epi64(ptr.add(8).cast::<__m128i>()));
                        let d2 =
                            _mm512_cvtepu8_epi64(_mm_loadl_epi64(ptr.add(16).cast::<__m128i>()));
                        let d3 =
                            _mm512_cvtepu8_epi64(_mm_loadl_epi64(ptr.add(24).cast::<__m128i>()));
                        prefix_store_16_i64(d0, d1, v_min, perms, &mut carry, out);
                        prefix_store_16_i64(d2, d3, v_min, perms, &mut carry, out.add(16));
                        out = out.add(PACK);
                    }
                }
                16 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        let d0 = _mm512_cvtepu16_epi64(_mm_loadu_si128(ptr.cast::<__m128i>()));
                        let d1 =
                            _mm512_cvtepu16_epi64(_mm_loadu_si128(ptr.add(16).cast::<__m128i>()));
                        let d2 =
                            _mm512_cvtepu16_epi64(_mm_loadu_si128(ptr.add(32).cast::<__m128i>()));
                        let d3 =
                            _mm512_cvtepu16_epi64(_mm_loadu_si128(ptr.add(48).cast::<__m128i>()));
                        prefix_store_16_i64(d0, d1, v_min, perms, &mut carry, out);
                        prefix_store_16_i64(d2, d3, v_min, perms, &mut carry, out.add(16));
                        out = out.add(PACK);
                    }
                }
                9..=25 => {
                    let plan = *WidePlan::for_width(num_bits);
                    let mut p = 0;
                    while p < packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let (lo, hi) =
                            plan.unpack_32_raw(shuffle, data.as_ptr().add(p * pack_bytes));
                        let lo_z: __m512i = lo.into();
                        let hi_z: __m512i = hi.into();
                        let d0 = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(lo_z));
                        let d1 = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64::<1>(lo_z));
                        let d2 = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(hi_z));
                        let d3 = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64::<1>(hi_z));
                        prefix_store_16_i64(d0, d1, v_min, perms, &mut carry, out);
                        prefix_store_16_i64(d2, d3, v_min, perms, &mut carry, out.add(16));
                        out = out.add(PACK);
                        p += 1;
                    }
                    while p < packs {
                        let (lo, hi) = plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]);
                        let lo_z: __m512i = lo.into();
                        let hi_z: __m512i = hi.into();
                        let d0 = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(lo_z));
                        let d1 = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64::<1>(lo_z));
                        let d2 = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(hi_z));
                        let d3 = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64::<1>(hi_z));
                        prefix_store_16_i64(d0, d1, v_min, perms, &mut carry, out);
                        prefix_store_16_i64(d2, d3, v_min, perms, &mut carry, out.add(16));
                        out = out.add(PACK);
                        p += 1;
                    }
                }
                26..=31 => {
                    let mut tmp = [0u32; PACK];
                    for p in 0..packs {
                        unpack32(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr().cast::<__m256i>();
                        let d0 = _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr));
                        let d1 = _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr.add(1)));
                        let d2 = _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr.add(2)));
                        let d3 = _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr.add(3)));
                        prefix_store_16_i64(d0, d1, v_min, perms, &mut carry, out);
                        prefix_store_16_i64(d2, d3, v_min, perms, &mut carry, out.add(16));
                        out = out.add(PACK);
                    }
                }
                32 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m256i>();
                        let d0 = _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr));
                        let d1 = _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr.add(1)));
                        let d2 = _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr.add(2)));
                        let d3 = _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr.add(3)));
                        prefix_store_16_i64(d0, d1, v_min, perms, &mut carry, out);
                        prefix_store_16_i64(d2, d3, v_min, perms, &mut carry, out.add(16));
                        out = out.add(PACK);
                    }
                }
                64 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m512i>();
                        let d0 = _mm512_loadu_si512(ptr);
                        let d1 = _mm512_loadu_si512(ptr.add(1));
                        let d2 = _mm512_loadu_si512(ptr.add(2));
                        let d3 = _mm512_loadu_si512(ptr.add(3));
                        prefix_store_16_i64(d0, d1, v_min, perms, &mut carry, out);
                        prefix_store_16_i64(d2, d3, v_min, perms, &mut carry, out.add(16));
                        out = out.add(PACK);
                    }
                }
                _ => {
                    let mut tmp = [0u64; PACK];
                    for p in 0..packs {
                        unpack64(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr().cast::<__m512i>();
                        let d0 = _mm512_loadu_si512(ptr);
                        let d1 = _mm512_loadu_si512(ptr.add(1));
                        let d2 = _mm512_loadu_si512(ptr.add(2));
                        let d3 = _mm512_loadu_si512(ptr.add(3));
                        prefix_store_16_i64(d0, d1, v_min, perms, &mut carry, out);
                        prefix_store_16_i64(d2, d3, v_min, perms, &mut carry, out.add(16));
                        out = out.add(PACK);
                    }
                }
            }
            _mm_cvtsi128_si64(_mm512_castsi512_si128(carry))
        }
    }

    #[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq")]
    pub(super) unsafe fn sum_i32_chunk(data: &[u8], num_bits: usize, packs: usize) -> i32 {
        unsafe {
            let shuffle = Avx512Shuffle(());
            let pack_bytes = 4 * num_bits;
            let mut acc0 = _mm512_setzero_si512();
            let mut acc1 = _mm512_setzero_si512();
            match num_bits {
                1..=7 => {
                    let plan = *NarrowPlan::for_width(num_bits);
                    let zero512 = _mm512_setzero_si512();
                    let zero256 = _mm256_setzero_si256();
                    let mut p = 0;
                    while p + 2 <= packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let v: __m512i = plan
                            .unpack_64_raw(shuffle, data.as_ptr().add(p * pack_bytes))
                            .into();
                        acc0 = _mm512_add_epi64(acc0, _mm512_sad_epu8(v, zero512));
                        p += 2;
                    }
                    while p < packs {
                        let v: __m256i =
                            plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]).into();
                        acc0 = _mm512_add_epi64(
                            acc0,
                            _mm512_zextsi256_si512(_mm256_sad_epu8(v, zero256)),
                        );
                        p += 1;
                    }
                    return _mm512_reduce_add_epi64(acc0) as i32;
                }
                8 => {
                    let zero512 = _mm512_setzero_si512();
                    let zero256 = _mm256_setzero_si256();
                    let mut p = 0;
                    while p + 2 <= packs {
                        let v =
                            _mm512_loadu_si512(data.as_ptr().add(p * pack_bytes).cast::<__m512i>());
                        acc0 = _mm512_add_epi64(acc0, _mm512_sad_epu8(v, zero512));
                        p += 2;
                    }
                    while p < packs {
                        let v =
                            _mm256_loadu_si256(data.as_ptr().add(p * pack_bytes).cast::<__m256i>());
                        acc0 = _mm512_add_epi64(
                            acc0,
                            _mm512_zextsi256_si512(_mm256_sad_epu8(v, zero256)),
                        );
                        p += 1;
                    }
                    return _mm512_reduce_add_epi64(acc0) as i32;
                }
                16 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        acc0 = _mm512_add_epi32(
                            acc0,
                            _mm512_cvtepu16_epi32(_mm256_loadu_si256(ptr.cast::<__m256i>())),
                        );
                        acc1 = _mm512_add_epi32(
                            acc1,
                            _mm512_cvtepu16_epi32(_mm256_loadu_si256(
                                ptr.add(32).cast::<__m256i>(),
                            )),
                        );
                    }
                }
                9..=25 => {
                    let plan = *WidePlan::for_width(num_bits);
                    let mut p = 0;
                    while p < packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let (lo, hi) =
                            plan.unpack_32_raw(shuffle, data.as_ptr().add(p * pack_bytes));
                        acc0 = _mm512_add_epi32(acc0, lo.into());
                        acc1 = _mm512_add_epi32(acc1, hi.into());
                        p += 1;
                    }
                    while p < packs {
                        let (lo, hi) = plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]);
                        acc0 = _mm512_add_epi32(acc0, lo.into());
                        acc1 = _mm512_add_epi32(acc1, hi.into());
                        p += 1;
                    }
                }
                32 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m512i>();
                        acc0 = _mm512_add_epi32(acc0, _mm512_loadu_si512(ptr));
                        acc1 = _mm512_add_epi32(acc1, _mm512_loadu_si512(ptr.add(1)));
                    }
                }
                _ => {
                    let mut tmp = [0u32; PACK];
                    for p in 0..packs {
                        unpack32(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr().cast::<__m512i>();
                        acc0 = _mm512_add_epi32(acc0, _mm512_loadu_si512(ptr));
                        acc1 = _mm512_add_epi32(acc1, _mm512_loadu_si512(ptr.add(1)));
                    }
                }
            }
            _mm512_reduce_add_epi32(_mm512_add_epi32(acc0, acc1))
        }
    }

    #[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq")]
    pub(super) unsafe fn sum_i64_chunk(data: &[u8], num_bits: usize, packs: usize) -> i64 {
        unsafe {
            let shuffle = Avx512Shuffle(());
            let pack_bytes = 4 * num_bits;
            let mut acc0 = _mm512_setzero_si512();
            let mut acc1 = _mm512_setzero_si512();
            match num_bits {
                1..=7 => {
                    let plan = *NarrowPlan::for_width(num_bits);
                    let zero512 = _mm512_setzero_si512();
                    let zero256 = _mm256_setzero_si256();
                    let mut p = 0;
                    while p + 2 <= packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let v: __m512i = plan
                            .unpack_64_raw(shuffle, data.as_ptr().add(p * pack_bytes))
                            .into();
                        acc0 = _mm512_add_epi64(acc0, _mm512_sad_epu8(v, zero512));
                        p += 2;
                    }
                    while p < packs {
                        let v: __m256i =
                            plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]).into();
                        acc0 = _mm512_add_epi64(
                            acc0,
                            _mm512_zextsi256_si512(_mm256_sad_epu8(v, zero256)),
                        );
                        p += 1;
                    }
                }
                8 => {
                    let zero512 = _mm512_setzero_si512();
                    let zero256 = _mm256_setzero_si256();
                    let mut p = 0;
                    while p + 2 <= packs {
                        let v =
                            _mm512_loadu_si512(data.as_ptr().add(p * pack_bytes).cast::<__m512i>());
                        acc0 = _mm512_add_epi64(acc0, _mm512_sad_epu8(v, zero512));
                        p += 2;
                    }
                    while p < packs {
                        let v =
                            _mm256_loadu_si256(data.as_ptr().add(p * pack_bytes).cast::<__m256i>());
                        acc0 = _mm512_add_epi64(
                            acc0,
                            _mm512_zextsi256_si512(_mm256_sad_epu8(v, zero256)),
                        );
                        p += 1;
                    }
                }
                16 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes);
                        let s01 = _mm512_add_epi64(
                            _mm512_cvtepu16_epi64(_mm_loadu_si128(ptr.cast::<__m128i>())),
                            _mm512_cvtepu16_epi64(_mm_loadu_si128(ptr.add(16).cast::<__m128i>())),
                        );
                        let s23 = _mm512_add_epi64(
                            _mm512_cvtepu16_epi64(_mm_loadu_si128(ptr.add(32).cast::<__m128i>())),
                            _mm512_cvtepu16_epi64(_mm_loadu_si128(ptr.add(48).cast::<__m128i>())),
                        );
                        acc0 = _mm512_add_epi64(acc0, s01);
                        acc1 = _mm512_add_epi64(acc1, s23);
                    }
                }
                9..=25 => {
                    let plan = *WidePlan::for_width(num_bits);
                    let mut p = 0;
                    while p < packs && data.len() - p * pack_bytes >= plan.min_load_bytes {
                        let (lo, hi) =
                            plan.unpack_32_raw(shuffle, data.as_ptr().add(p * pack_bytes));
                        let lo_z: __m512i = lo.into();
                        let hi_z: __m512i = hi.into();
                        let s01 = _mm512_add_epi64(
                            _mm512_cvtepu32_epi64(_mm512_castsi512_si256(lo_z)),
                            _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64::<1>(lo_z)),
                        );
                        let s23 = _mm512_add_epi64(
                            _mm512_cvtepu32_epi64(_mm512_castsi512_si256(hi_z)),
                            _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64::<1>(hi_z)),
                        );
                        acc0 = _mm512_add_epi64(acc0, s01);
                        acc1 = _mm512_add_epi64(acc1, s23);
                        p += 1;
                    }
                    while p < packs {
                        let (lo, hi) = plan.unpack_32_safe(shuffle, &data[p * pack_bytes..]);
                        let lo_z: __m512i = lo.into();
                        let hi_z: __m512i = hi.into();
                        let s01 = _mm512_add_epi64(
                            _mm512_cvtepu32_epi64(_mm512_castsi512_si256(lo_z)),
                            _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64::<1>(lo_z)),
                        );
                        let s23 = _mm512_add_epi64(
                            _mm512_cvtepu32_epi64(_mm512_castsi512_si256(hi_z)),
                            _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64::<1>(hi_z)),
                        );
                        acc0 = _mm512_add_epi64(acc0, s01);
                        acc1 = _mm512_add_epi64(acc1, s23);
                        p += 1;
                    }
                }
                26..=31 => {
                    let mut tmp = [0u32; PACK];
                    for p in 0..packs {
                        unpack32(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr().cast::<__m256i>();
                        let s01 = _mm512_add_epi64(
                            _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr)),
                            _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr.add(1))),
                        );
                        let s23 = _mm512_add_epi64(
                            _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr.add(2))),
                            _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr.add(3))),
                        );
                        acc0 = _mm512_add_epi64(acc0, s01);
                        acc1 = _mm512_add_epi64(acc1, s23);
                    }
                }
                32 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m256i>();
                        let s01 = _mm512_add_epi64(
                            _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr)),
                            _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr.add(1))),
                        );
                        let s23 = _mm512_add_epi64(
                            _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr.add(2))),
                            _mm512_cvtepu32_epi64(_mm256_loadu_si256(ptr.add(3))),
                        );
                        acc0 = _mm512_add_epi64(acc0, s01);
                        acc1 = _mm512_add_epi64(acc1, s23);
                    }
                }
                64 => {
                    for p in 0..packs {
                        let ptr = data.as_ptr().add(p * pack_bytes).cast::<__m512i>();
                        acc0 = _mm512_add_epi64(
                            acc0,
                            _mm512_add_epi64(
                                _mm512_loadu_si512(ptr),
                                _mm512_loadu_si512(ptr.add(1)),
                            ),
                        );
                        acc1 = _mm512_add_epi64(
                            acc1,
                            _mm512_add_epi64(
                                _mm512_loadu_si512(ptr.add(2)),
                                _mm512_loadu_si512(ptr.add(3)),
                            ),
                        );
                    }
                }
                _ => {
                    let mut tmp = [0u64; PACK];
                    for p in 0..packs {
                        unpack64(
                            &data[p * pack_bytes..(p + 1) * pack_bytes],
                            tmp.as_mut_ptr(),
                            num_bits,
                        );
                        let ptr = tmp.as_ptr().cast::<__m512i>();
                        acc0 = _mm512_add_epi64(
                            acc0,
                            _mm512_add_epi64(
                                _mm512_loadu_si512(ptr),
                                _mm512_loadu_si512(ptr.add(1)),
                            ),
                        );
                        acc1 = _mm512_add_epi64(
                            acc1,
                            _mm512_add_epi64(
                                _mm512_loadu_si512(ptr.add(2)),
                                _mm512_loadu_si512(ptr.add(3)),
                            ),
                        );
                    }
                }
            }
            _mm512_reduce_add_epi64(_mm512_add_epi64(acc0, acc1))
        }
    }
}

/// Decodes the values of a page of primitives that are delta-binary packed as `U` to type `T`.
///
/// The decoder keeps a pack it reads some values of as values, not as deltas: to read a value or to
/// skip some within the pack costs an index, however many rows a filter leaves out. The values of a
/// pack that is read whole go straight to the output, and a pack that no row reads costs the sum of
/// its deltas.
pub struct DeltaBinaryPackedDecoder<'a, T, U, C = PrimitiveConverter<U, T>>
where
    T: Copy + Debug + 'static,
    C: Converter<U, T>,
{
    buffers: &'a mut ColumnChunkBuffers,
    buffers_ptr: *mut T,
    buffers_offset: usize,
    null_value: T,
    converter: C,
    packs: DeltaPacks<'a, U>,
    tier: Tier,
    /// The values of the pack, or only the last one, which is what the next pack starts from: before
    /// the first pack, the first value of the page, which the page holds itself.
    values: [U; PACK],
    /// The value before those of the pack.
    before: U,
    /// The next value of the pack to read, `PACK` behind the last one.
    value_index: usize,
}

impl<'a, T, U> DeltaBinaryPackedDecoder<'a, T, U, PrimitiveConverter<U, T>>
where
    T: Copy + Debug + 'static,
    U: AsPrimitive<T> + Into<i64> + Default + WrappingAdd + Copy + 'static,
    i64: AsPrimitive<U>,
{
    pub fn try_new(
        data: &'a [u8],
        buffers: &'a mut ColumnChunkBuffers,
        null_value: T,
    ) -> ParquetResult<Self> {
        Self::try_new_with_tier(data, buffers, null_value, Tier::detect())
    }

    pub(crate) fn try_new_with_tier(
        data: &'a [u8],
        buffers: &'a mut ColumnChunkBuffers,
        null_value: T,
        tier: Tier,
    ) -> ParquetResult<Self> {
        Self::try_new_with_converter_and_tier(
            data,
            buffers,
            null_value,
            PrimitiveConverter::<U, T>::new(),
            tier,
        )
    }
}

impl<'a, T, U, C> DeltaBinaryPackedDecoder<'a, T, U, C>
where
    T: Copy + Debug + 'static,
    U: Into<i64> + Default + WrappingAdd + Copy + 'static,
    i64: AsPrimitive<U>,
    C: Converter<U, T>,
{
    pub fn try_new_with(
        data: &'a [u8],
        buffers: &'a mut ColumnChunkBuffers,
        null_value: T,
        converter: C,
    ) -> ParquetResult<Self> {
        Self::try_new_with_converter_and_tier(data, buffers, null_value, converter, Tier::detect())
    }

    pub(crate) fn try_new_with_converter_and_tier(
        data: &'a [u8],
        buffers: &'a mut ColumnChunkBuffers,
        null_value: T,
        converter: C,
        tier: Tier,
    ) -> ParquetResult<Self> {
        assert!(
            TypeId::of::<U>() == TypeId::of::<i32>() || TypeId::of::<U>() == TypeId::of::<i64>(),
            "DeltaBinaryPackedDecoder supports only i32 and i64 physical types"
        );
        let (miniblocks, first_value) = MiniblockIterator::try_new(data)?;
        let mut values = [U::default(); PACK];
        values[PACK - 1] = first_value;
        Ok(Self {
            buffers_ptr: buffers.data_vec.as_mut_ptr().cast(),
            buffers_offset: buffers.data_vec.len() / size_of::<T>(),
            buffers,
            null_value,
            converter,
            // A zero-value page (empty values buffer or a value_count=0 header) has no real first
            // value: a request for one fails for want of a pack. All-null pages are unaffected:
            // their definition levels drive only push_nulls.
            value_index: if miniblocks.has_values {
                PACK - 1
            } else {
                PACK
            },
            packs: DeltaPacks::new(miniblocks),
            tier,
            values,
            before: first_value,
        })
    }

    #[inline]
    fn load_pack(&mut self) -> ParquetResult<()> {
        self.before = self.values[PACK - 1];
        if TypeId::of::<U>() == TypeId::of::<i32>() {
            let last = unsafe { *(&self.values[PACK - 1] as *const U as *const i32) };
            let (data, num_bits, min_delta_u, _) = self.packs.next_miniblock_chunk(1)?;
            let min_delta = unsafe { *(&min_delta_u as *const U as *const i32) };
            // SAFETY: `U == i32`, so `self.values` holds `PACK` `i32` elements.
            unsafe {
                decode_i32_chunk(
                    self.tier,
                    data,
                    num_bits,
                    min_delta,
                    last,
                    1,
                    self.values.as_mut_ptr().cast::<i32>(),
                );
            }
            self.value_index = 0;
            return Ok(());
        }
        if TypeId::of::<U>() == TypeId::of::<i64>() {
            let last = unsafe { *(&self.values[PACK - 1] as *const U as *const i64) };
            let (data, num_bits, min_delta_u, _) = self.packs.next_miniblock_chunk(1)?;
            let min_delta = unsafe { *(&min_delta_u as *const U as *const i64) };
            // SAFETY: `U == i64`, so `self.values` holds `PACK` `i64` elements.
            unsafe {
                decode_i64_chunk(
                    self.tier,
                    data,
                    num_bits,
                    min_delta,
                    last,
                    1,
                    self.values.as_mut_ptr().cast::<i64>(),
                );
            }
            self.value_index = 0;
            return Ok(());
        }
        unreachable!("DeltaBinaryPackedDecoder supports only i32 and i64 physical types")
    }

    /// Reads `n_packs` full packs straight to the output, for which the output has room.
    #[inline(always)]
    fn push_packs(&mut self, mut n_packs: usize) -> ParquetResult<()> {
        if C::IDENTITY
            && TypeId::of::<T>() == TypeId::of::<i32>()
            && TypeId::of::<U>() == TypeId::of::<i32>()
        {
            let mut last = unsafe { *(&self.values[PACK - 1] as *const U as *const i32) };
            let mut dst = unsafe { self.buffers_ptr.add(self.buffers_offset).cast::<i32>() };
            while n_packs > 0 {
                let (data, num_bits, min_delta_u, take_packs) =
                    self.packs.next_miniblock_chunk(n_packs)?;
                let min_delta = unsafe { *(&min_delta_u as *const U as *const i32) };
                // SAFETY: `T == U == i32` and `reserve()` ensured space for all `n_packs * PACK`.
                last = unsafe {
                    decode_i32_chunk(self.tier, data, num_bits, min_delta, last, take_packs, dst)
                };
                unsafe {
                    dst = dst.add(take_packs * PACK);
                }
                self.buffers_offset += take_packs * PACK;
                unsafe {
                    *(&mut self.values[PACK - 1] as *mut U as *mut i32) = last;
                }
                n_packs -= take_packs;
            }
            return Ok(());
        }
        if C::IDENTITY
            && TypeId::of::<T>() == TypeId::of::<i64>()
            && TypeId::of::<U>() == TypeId::of::<i64>()
        {
            let mut last = unsafe { *(&self.values[PACK - 1] as *const U as *const i64) };
            let mut dst = unsafe { self.buffers_ptr.add(self.buffers_offset).cast::<i64>() };
            while n_packs > 0 {
                let (data, num_bits, min_delta_u, take_packs) =
                    self.packs.next_miniblock_chunk(n_packs)?;
                let min_delta = unsafe { *(&min_delta_u as *const U as *const i64) };
                // SAFETY: `T == U == i64` and `reserve()` ensured space for all `n_packs * PACK`.
                last = unsafe {
                    decode_i64_chunk(self.tier, data, num_bits, min_delta, last, take_packs, dst)
                };
                unsafe {
                    dst = dst.add(take_packs * PACK);
                }
                self.buffers_offset += take_packs * PACK;
                unsafe {
                    *(&mut self.values[PACK - 1] as *mut U as *mut i64) = last;
                }
                n_packs -= take_packs;
            }
            return Ok(());
        }
        self.push_packs_converted(n_packs)
    }

    /// Reads `n_packs` full packs using batched SIMD delta decoding and hoisted SIMD `U -> T`
    /// conversion so `DATE` (`* 86_400_000`), `DECIMAL8/16`, and `INT32 -> DOUBLE` amortize
    /// `simd::dispatch` across up to 1024 values per batch instead of once per 32-value pack.
    fn push_packs_converted(&mut self, mut n_packs: usize) -> ParquetResult<()> {
        const CONVERT_BATCH_PACKS: usize = 32;
        struct ConvertSlice<'a, U, T, C> {
            values: &'a [U],
            dst: *mut T,
            converter: &'a C,
        }
        impl<U: Copy, T: Copy, C: Converter<U, T>> crate::kernel::simd::SimdTask
            for ConvertSlice<'_, U, T, C>
        {
            type Output = ();

            #[inline(always)]
            fn run<S: crate::kernel::simd::Simd>(self, _: S) {
                for (i, &val) in self.values.iter().enumerate() {
                    // SAFETY: destination pointer stays in-bounds because decode paths reserve output
                    // upfront.
                    unsafe {
                        self.dst.add(i).write(self.converter.convert(val));
                    }
                }
            }
        }

        let mut scratch = [U::default(); CONVERT_BATCH_PACKS * PACK];
        // SAFETY: caller reserved space for `self.buffers_offset + n_packs * PACK`.
        let mut dst = unsafe { self.buffers_ptr.add(self.buffers_offset) };
        if TypeId::of::<U>() == TypeId::of::<i32>() {
            let mut last = unsafe { *(&self.values[PACK - 1] as *const U as *const i32) };
            while n_packs > 0 {
                let (data, num_bits, min_delta_u, take_packs) =
                    self.packs.next_miniblock_chunk(n_packs)?;
                let min_delta = unsafe { *(&min_delta_u as *const U as *const i32) };
                let pack_bytes = 4 * num_bits;
                let mut done = 0usize;
                while done < take_packs {
                    let batch = (take_packs - done).min(CONVERT_BATCH_PACKS);
                    let slice = &data[done * pack_bytes..(done + batch) * pack_bytes];
                    // SAFETY: `U == i32` and `scratch` holds `CONVERT_BATCH_PACKS * PACK` elements.
                    last = unsafe {
                        decode_i32_chunk(
                            self.tier,
                            slice,
                            num_bits,
                            min_delta,
                            last,
                            batch,
                            scratch.as_mut_ptr().cast::<i32>(),
                        )
                    };
                    let count = batch * PACK;
                    crate::kernel::simd::dispatch(
                        self.tier,
                        ConvertSlice {
                            values: &scratch[..count],
                            dst,
                            converter: &self.converter,
                        },
                    );
                    unsafe {
                        dst = dst.add(count);
                    }
                    self.buffers_offset += count;
                    done += batch;
                }
                unsafe {
                    *(&mut self.values[PACK - 1] as *mut U as *mut i32) = last;
                }
                n_packs -= take_packs;
            }
            self.value_index = PACK;
            return Ok(());
        }
        if TypeId::of::<U>() == TypeId::of::<i64>() {
            let mut last = unsafe { *(&self.values[PACK - 1] as *const U as *const i64) };
            while n_packs > 0 {
                let (data, num_bits, min_delta_u, take_packs) =
                    self.packs.next_miniblock_chunk(n_packs)?;
                let min_delta = unsafe { *(&min_delta_u as *const U as *const i64) };
                let pack_bytes = 4 * num_bits;
                let mut done = 0usize;
                while done < take_packs {
                    let batch = (take_packs - done).min(CONVERT_BATCH_PACKS);
                    let slice = &data[done * pack_bytes..(done + batch) * pack_bytes];
                    // SAFETY: `U == i64` and `scratch` holds `CONVERT_BATCH_PACKS * PACK` elements.
                    last = unsafe {
                        decode_i64_chunk(
                            self.tier,
                            slice,
                            num_bits,
                            min_delta,
                            last,
                            batch,
                            scratch.as_mut_ptr().cast::<i64>(),
                        )
                    };
                    let count = batch * PACK;
                    crate::kernel::simd::dispatch(
                        self.tier,
                        ConvertSlice {
                            values: &scratch[..count],
                            dst,
                            converter: &self.converter,
                        },
                    );
                    unsafe {
                        dst = dst.add(count);
                    }
                    self.buffers_offset += count;
                    done += batch;
                }
                unsafe {
                    *(&mut self.values[PACK - 1] as *mut U as *mut i64) = last;
                }
                n_packs -= take_packs;
            }
            self.value_index = PACK;
            return Ok(());
        }
        unreachable!("DeltaBinaryPackedDecoder supports only i32 and i64 physical types")
    }

    /// Skips `count` values behind the pack.
    fn skip_packs(&mut self, count: usize) -> ParquetResult<()> {
        self.value_index = PACK;
        let mut packs_left = count / PACK;
        if TypeId::of::<U>() == TypeId::of::<i32>() {
            let mut last = unsafe { *(&self.values[PACK - 1] as *const U as *const i32) };
            while packs_left > 0 {
                let (data, num_bits, min_delta_u, take_packs) =
                    self.packs.next_miniblock_chunk(packs_left)?;
                let min_delta = unsafe { *(&min_delta_u as *const U as *const i32) };
                let delta_sum = sum_i32_chunk(self.tier, data, num_bits, take_packs);
                last = last
                    .wrapping_add(min_delta.wrapping_mul((take_packs * PACK) as i32))
                    .wrapping_add(delta_sum);
                unsafe {
                    *(&mut self.values[PACK - 1] as *mut U as *mut i32) = last;
                }
                packs_left -= take_packs;
            }
        } else if TypeId::of::<U>() == TypeId::of::<i64>() {
            let mut last = unsafe { *(&self.values[PACK - 1] as *const U as *const i64) };
            while packs_left > 0 {
                let (data, num_bits, min_delta_u, take_packs) =
                    self.packs.next_miniblock_chunk(packs_left)?;
                let min_delta = unsafe { *(&min_delta_u as *const U as *const i64) };
                let delta_sum = sum_i64_chunk(self.tier, data, num_bits, take_packs);
                last = last
                    .wrapping_add(min_delta.wrapping_mul((take_packs * PACK) as i64))
                    .wrapping_add(delta_sum);
                unsafe {
                    *(&mut self.values[PACK - 1] as *mut U as *mut i64) = last;
                }
                packs_left -= take_packs;
            }
        } else {
            unreachable!("DeltaBinaryPackedDecoder supports only i32 and i64 physical types")
        }
        let rest = count % PACK;
        if rest > 0 {
            self.load_pack()?;
            self.value_index = rest;
        }
        Ok(())
    }
}

impl<'a, T, U, C> Pushable for DeltaBinaryPackedDecoder<'a, T, U, C>
where
    T: Copy + Debug + 'static,
    U: Into<i64> + Default + WrappingAdd + Copy + 'static,
    i64: AsPrimitive<U>,
    C: Converter<U, T>,
{
    const SPREADS: bool = can_spread::<T>();

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        if self.value_index == PACK {
            self.load_pack()?;
        }
        // SAFETY: destination pointer stays in-bounds because decode paths reserve output upfront.
        unsafe {
            self.buffers_ptr
                .add(self.buffers_offset)
                .write(self.converter.convert(self.values[self.value_index]));
        }
        self.buffers_offset += 1;
        self.value_index += 1;
        Ok(())
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        // SAFETY: destination pointer stays in-bounds because decode paths reserve output upfront.
        unsafe {
            *self.buffers_ptr.add(self.buffers_offset) = self.null_value;
        }
        self.buffers_offset += 1;
        Ok(())
    }

    #[inline(always)]
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        // SAFETY: destination pointer stays in-bounds because decode paths reserve output upfront.
        let out = unsafe { self.buffers_ptr.add(self.buffers_offset) };
        for i in 0..count {
            // SAFETY: `out` points to reserved output space and `i < count`.
            unsafe {
                *out.add(i) = self.null_value;
            }
        }
        self.buffers_offset += count;
        Ok(())
    }

    #[inline(always)]
    fn push_slice(&mut self, mut count: usize) -> ParquetResult<()> {
        while count > 0 {
            if self.value_index == PACK {
                if count >= PACK {
                    let n_packs = count / PACK;
                    self.push_packs(n_packs)?;
                    count -= n_packs * PACK;
                    continue;
                }
                self.load_pack()?;
            }
            let values = &self.values[self.value_index..];
            let values = &values[..count.min(values.len())];
            for (i, &value) in values.iter().enumerate() {
                // SAFETY: destination pointer stays in-bounds because decode paths reserve output
                // upfront.
                unsafe {
                    self.buffers_ptr
                        .add(self.buffers_offset + i)
                        .write(self.converter.convert(value));
                }
            }
            self.buffers_offset += values.len();
            self.value_index += values.len();
            count -= values.len();
        }
        Ok(())
    }

    #[inline]
    fn push_sparse(&mut self, rows: SparseRows<'_>, values: Values<'_>) -> ParquetResult<()> {
        let pad = rows.len.checked_sub(rows.values).ok_or_else(|| {
            fmt_err!(
                Layout,
                "DELTA_BINARY_PACKED sparse rows {} fewer than values {}",
                rows.len,
                rows.values
            )
        })?;
        if values.count() != rows.values {
            return Err(fmt_err!(
                Layout,
                "DELTA_BINARY_PACKED sparse value count {} does not match mask count {}",
                values.count(),
                rows.values
            ));
        }
        if rows.values == 0 {
            return self.push_nulls(rows.len);
        }
        let saved_buf_offset = self.buffers_offset;
        let tail_offset = saved_buf_offset
            .checked_add(pad)
            .ok_or_else(|| fmt_err!(Layout, "DELTA_BINARY_PACKED buffer offset overflow"))?;
        self.buffers_offset = tail_offset;
        if let Err(err) = self.push_values(values) {
            self.buffers_offset = saved_buf_offset;
            return Err(err);
        }
        // SAFETY: `reserve()` made room for `rows.len` entries starting at `saved_buf_offset`, and
        // `push_values` wrote `rows.values` entries at `tail_offset` before `spread` moves them.
        unsafe {
            let out = self.buffers_ptr.add(saved_buf_offset);
            spread(out, &rows, self.null_value);
        }
        Ok(())
    }

    #[inline]
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        let needed = self
            .buffers_offset
            .checked_add(count)
            .and_then(|n| n.checked_mul(size_of::<T>()))
            .ok_or_else(|| fmt_err!(Layout, "requested reserve size exceeds usize limits"))?;
        if self.buffers.data_vec.len() < needed {
            let additional = needed - self.buffers.data_vec.len();
            make_room(&mut self.buffers.data_vec, additional, 1)?;
            // SAFETY: `needed <= capacity` after reserve; values are initialized before read.
            unsafe {
                self.buffers.data_vec.set_len(needed);
            }
        }
        self.buffers_ptr = self.buffers.data_vec.as_mut_ptr().cast();
        Ok(())
    }

    #[inline]
    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        let left = PACK - self.value_index;
        if count <= left {
            self.value_index += count;
            return Ok(());
        }
        self.skip_packs(count - left)
    }

    fn position(&self, read: usize) -> ValuePosition {
        if read == 0 {
            return ValuePosition::default();
        }
        let (values, offset, last) = if self.value_index == PACK {
            let last = self.values[PACK - 1];
            (read, self.packs.next_block_offset(), last)
        } else {
            let values = read - self.value_index;
            (values, self.packs.block_offset(), self.before)
        };
        ValuePosition { values, offset, last: last.into(), bytes: 0 }
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        if at.values > 0 {
            self.packs.resume(at.values, at.offset)?;
            self.values[PACK - 1] = at.last.as_();
            self.value_index = PACK;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {

    use parquet2::encoding::{uleb128, zigzag_leb128};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use crate::allocator::TestAllocatorState;
    use crate::parquet_read::column_sink::Pushable;
    use crate::parquet_read::decoders::delta_binary_packed::{
        DeltaBinaryPackedDecoder, MiniblockIterator,
    };
    use crate::parquet_read::page::ValuePosition;
    use crate::parquet_read::ColumnChunkBuffers;

    fn create_buffers(allocator: &crate::allocator::QdbAllocator) -> ColumnChunkBuffers {
        ColumnChunkBuffers::new(allocator.clone())
    }

    fn write_uleb128(buf: &mut Vec<u8>, value: u64) {
        let mut tmp = [0u8; 10];
        let len = uleb128::encode(value, &mut tmp);
        buf.extend_from_slice(&tmp[..len]);
    }

    fn write_zigzag(buf: &mut Vec<u8>, value: i64) {
        let (tmp, len) = zigzag_leb128::encode(value);
        buf.extend_from_slice(&tmp[..len]);
    }

    /// Bit-pack 32 values at the given bit width (little-endian, LSB first).
    fn bitpack32(values: &[u64], num_bits: u8) -> Vec<u8> {
        assert_eq!(values.len(), 32);
        if num_bits == 0 {
            return vec![];
        }
        let total_bits = 32 * num_bits as usize;
        let mut bytes = vec![0u8; total_bits / 8];
        for (i, &v) in values.iter().enumerate() {
            let bit_offset = i * num_bits as usize;
            for b in 0..num_bits as usize {
                if v & (1 << b) != 0 {
                    let pos = bit_offset + b;
                    bytes[pos / 8] |= 1 << (pos % 8);
                }
            }
        }
        bytes
    }

    /// Encode a slice of i64 values into DELTA_BINARY_PACKED format.
    /// Uses block_size=128, miniblocks_per_block=4 (miniblock_size=32).
    fn encode_delta_binary_packed(values: &[i64]) -> Vec<u8> {
        let block_size: u64 = 128;
        let miniblocks_per_block: u64 = 4;
        let miniblock_size = 32usize;
        let value_count = values.len() as u64;

        let mut buf = Vec::new();
        write_uleb128(&mut buf, block_size);
        write_uleb128(&mut buf, miniblocks_per_block);
        write_uleb128(&mut buf, value_count);

        if values.is_empty() {
            write_zigzag(&mut buf, 0); // first_value placeholder
            return buf;
        }

        write_zigzag(&mut buf, values[0]);

        if values.len() <= 1 {
            return buf;
        }

        // Compute deltas (wrapping to handle extreme values)
        let deltas: Vec<i64> = values.windows(2).map(|w| w[1].wrapping_sub(w[0])).collect();

        // Process in blocks of block_size values (128 deltas)
        for block_start in (0..deltas.len()).step_by(block_size as usize) {
            let block_end = (block_start + block_size as usize).min(deltas.len());
            let block_deltas = &deltas[block_start..block_end];
            let min_delta = *block_deltas.iter().min().unwrap();

            write_zigzag(&mut buf, min_delta);

            // Compute relative deltas (subtract min_delta)
            let mut relative: Vec<u64> = block_deltas
                .iter()
                .map(|&d| d.wrapping_sub(min_delta) as u64)
                .collect();
            // Pad to full block size with zeros
            relative.resize(block_size as usize, 0);

            // Compute bitwidths per miniblock
            let mut bitwidths = Vec::new();
            for mb in 0..miniblocks_per_block as usize {
                let start = mb * miniblock_size;
                let end = start + miniblock_size;
                let max_val = *relative[start..end].iter().max().unwrap();
                let bw = if max_val == 0 {
                    0u8
                } else {
                    (64 - max_val.leading_zeros()) as u8
                };
                bitwidths.push(bw);
            }
            buf.extend_from_slice(&bitwidths);

            // Bit-pack each miniblock
            for (mb, bitwidth) in bitwidths
                .iter()
                .enumerate()
                .take(miniblocks_per_block as usize)
            {
                let start = mb * miniblock_size;
                let end = start + miniblock_size;
                let packed = bitpack32(&relative[start..end], *bitwidth);
                buf.extend_from_slice(&packed);
            }
        }

        buf
    }

    /// Helper to decode i32 values using the decoder.
    fn decode_i32_push_slice(data: &[u8], count: usize) -> Vec<i32> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);
        {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i32, i32>::try_new(data, &mut buffers, i32::MIN)
                    .unwrap();
            decoder.reserve(count).unwrap();
            decoder.push_slice(count).unwrap();
        }
        let out: &[i32] =
            unsafe { std::slice::from_raw_parts(buffers.data_vec.as_ptr().cast(), count) };
        out.to_vec()
    }

    /// Helper to decode i64 values using the decoder.
    fn decode_i64_push_slice(data: &[u8], count: usize) -> Vec<i64> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);
        {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(data, &mut buffers, i64::MIN)
                    .unwrap();
            decoder.reserve(count).unwrap();
            decoder.push_slice(count).unwrap();
        }
        let out: &[i64] =
            unsafe { std::slice::from_raw_parts(buffers.data_vec.as_ptr().cast(), count) };
        out.to_vec()
    }

    /// Helper to decode i32 values one-by-one using push().
    fn decode_i32_push_one_by_one(data: &[u8], count: usize) -> Vec<i32> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);
        {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i32, i32>::try_new(data, &mut buffers, i32::MIN)
                    .unwrap();
            decoder.reserve(count).unwrap();
            for _ in 0..count {
                decoder.push().unwrap();
            }
        }
        let out: &[i32] =
            unsafe { std::slice::from_raw_parts(buffers.data_vec.as_ptr().cast(), count) };
        out.to_vec()
    }

    // ─── Happy path tests ───

    #[test]
    fn single_value_i32() {
        let data = encode_delta_binary_packed(&[42]);
        let result = decode_i32_push_slice(&data, 1);
        assert_eq!(result, vec![42]);
    }

    #[test]
    fn single_value_i64() {
        let data = encode_delta_binary_packed(&[42]);
        let result = decode_i64_push_slice(&data, 1);
        assert_eq!(result, vec![42i64]);
    }

    #[test]
    fn single_value_negative() {
        let data = encode_delta_binary_packed(&[-100]);
        let result = decode_i64_push_slice(&data, 1);
        assert_eq!(result, vec![-100i64]);
    }

    #[test]
    fn ascending_sequence_push() {
        let values: Vec<i64> = (100..133).collect(); // 33 values
        let data = encode_delta_binary_packed(&values);
        let result = decode_i32_push_one_by_one(&data, values.len());
        let expected: Vec<i32> = values.iter().map(|&v| v as i32).collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn ascending_sequence_push_slice() {
        let values: Vec<i64> = (100..133).collect();
        let data = encode_delta_binary_packed(&values);
        let result = decode_i32_push_slice(&data, values.len());
        let expected: Vec<i32> = values.iter().map(|&v| v as i32).collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn descending_sequence() {
        let values: Vec<i64> = (0..33).rev().collect(); // 32, 31, ..., 0
        let data = encode_delta_binary_packed(&values);
        let result = decode_i64_push_slice(&data, values.len());
        assert_eq!(result, values);
    }

    #[test]
    fn constant_values() {
        let values = vec![7i64; 33];
        let data = encode_delta_binary_packed(&values);
        let result = decode_i64_push_slice(&data, values.len());
        assert_eq!(result, values);
    }

    #[test]
    fn variable_deltas() {
        // Deltas: 1, 3, 2, 5, 1, 4, ...
        let values: Vec<i64> = vec![
            10, 11, 14, 16, 21, 22, 26, 30, 31, 35, 40, 41, 45, 50, 51, 55, 60, 61, 65, 70, 71, 75,
            80, 81, 85, 90, 91, 95, 100, 101, 105, 110, 111,
        ];
        let data = encode_delta_binary_packed(&values);
        let result = decode_i64_push_slice(&data, values.len());
        assert_eq!(result, values);
    }

    #[test]
    fn multiple_miniblocks() {
        // 97 values = 96 deltas = 3 miniblocks of 32
        let values: Vec<i64> = (0..97).map(|i| i * 2).collect();
        let data = encode_delta_binary_packed(&values);
        let result = decode_i64_push_slice(&data, values.len());
        assert_eq!(result, values);
    }

    #[test]
    fn multiple_blocks() {
        // 130 values = 129 deltas, which exceeds block_size=128
        let values: Vec<i64> = (0..130).map(|i| i * 3 + 1).collect();
        let data = encode_delta_binary_packed(&values);
        let result = decode_i64_push_slice(&data, values.len());
        assert_eq!(result, values);
    }

    #[test]
    fn push_null_and_push_nulls() {
        let values: Vec<i64> = (0..5).collect();
        let data = encode_delta_binary_packed(&values);
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);
        let null_val: i64 = i64::MIN;
        let total = 8; // 5 real + 3 nulls
        {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&data, &mut buffers, null_val)
                    .unwrap();
            decoder.reserve(total).unwrap();
            // push 2 values, 1 null, 3 values, 2 nulls
            decoder.push_slice(2).unwrap();
            decoder.push_null().unwrap();
            decoder.push_slice(3).unwrap();
            decoder.push_nulls(2).unwrap();
        }
        let out: &[i64] =
            unsafe { std::slice::from_raw_parts(buffers.data_vec.as_ptr().cast(), total) };
        assert_eq!(out, &[0, 1, null_val, 2, 3, 4, null_val, null_val]);
    }

    #[test]
    fn skip_values() {
        // [0, 1, 2, 3, 4, 5, 6, 7, ...] — skip first 3, then read next 5
        let values: Vec<i64> = (0..33).collect();
        let data = encode_delta_binary_packed(&values);
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);
        let count = 5;
        {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&data, &mut buffers, i64::MIN)
                    .unwrap();
            decoder.reserve(count).unwrap();
            decoder.skip(3).unwrap();
            decoder.push_slice(count).unwrap();
        }
        let out: &[i64] =
            unsafe { std::slice::from_raw_parts(buffers.data_vec.as_ptr().cast(), count) };
        assert_eq!(out, &[3, 4, 5, 6, 7]);
    }

    #[test]
    fn mixed_push_skip_null() {
        let values: Vec<i64> = (10..43).collect(); // 33 values: 10..42
        let data = encode_delta_binary_packed(&values);
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);
        let null_val: i64 = -1;
        // push 1, skip 2, null 1, push 3
        let total = 5;
        {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&data, &mut buffers, null_val)
                    .unwrap();
            decoder.reserve(total).unwrap();
            decoder.push().unwrap(); // 10
            decoder.skip(2).unwrap(); // skip 11, 12
            decoder.push_null().unwrap(); // null
            decoder.push_slice(3).unwrap(); // 13, 14, 15
        }
        let out: &[i64] =
            unsafe { std::slice::from_raw_parts(buffers.data_vec.as_ptr().cast(), total) };
        assert_eq!(out, &[10, null_val, 13, 14, 15]);
    }

    #[test]
    fn push_slice_zero_is_noop() {
        let data = encode_delta_binary_packed(&[42]);
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);
        {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&data, &mut buffers, i64::MIN)
                    .unwrap();
            decoder.reserve(1).unwrap();
            decoder.push_slice(0).unwrap();
            decoder.push_slice(1).unwrap();
        }
        let out: &[i64] =
            unsafe { std::slice::from_raw_parts(buffers.data_vec.as_ptr().cast(), 1) };
        assert_eq!(out, &[42]);
    }

    #[test]
    fn skip_zero_is_noop() {
        let data = encode_delta_binary_packed(&[42]);
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);
        {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&data, &mut buffers, i64::MIN)
                    .unwrap();
            decoder.reserve(1).unwrap();
            decoder.skip(0).unwrap();
            decoder.push_slice(1).unwrap();
        }
        let out: &[i64] =
            unsafe { std::slice::from_raw_parts(buffers.data_vec.as_ptr().cast(), 1) };
        assert_eq!(out, &[42]);
    }

    #[test]
    fn large_values_i32() {
        // Values near i32 boundaries with small deltas (stay within 32-bit delta range).
        let values: Vec<i64> = vec![
            i32::MAX as i64 - 2,
            i32::MAX as i64 - 1,
            i32::MAX as i64,
            i32::MAX as i64 - 5,
            i32::MAX as i64 - 10,
        ];
        let data = encode_delta_binary_packed(&values);
        let result = decode_i32_push_slice(&data, values.len());
        let expected: Vec<i32> = values.iter().map(|&v| v as i32).collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn large_values_i64() {
        // Values near i64 boundaries with small deltas.
        let values = vec![
            i64::MAX - 10,
            i64::MAX - 5,
            i64::MAX - 2,
            i64::MAX - 1,
            i64::MAX,
        ];
        let data = encode_delta_binary_packed(&values);
        let result = decode_i64_push_slice(&data, values.len());
        assert_eq!(result, values);
    }

    #[test]
    fn get_end_pointer_single_value() {
        let data = encode_delta_binary_packed(&[42]);
        let (iter, _first) = MiniblockIterator::<i64>::try_new(&data).unwrap();
        let end = iter.get_end_pointer().unwrap();
        // Single value: no blocks, end pointer should equal page_data start
        let page_data_ptr = iter.page_data.as_ptr();
        assert_eq!(end, page_data_ptr);
    }

    #[test]
    fn get_end_pointer_with_blocks() {
        let values: Vec<i64> = (0..33).collect();
        let data = encode_delta_binary_packed(&values);
        let (iter, _first) = MiniblockIterator::<i64>::try_new(&data).unwrap();
        let end = iter.get_end_pointer().unwrap();
        let walk = end as usize - data.as_ptr() as usize;

        // Exact offset: get_end_pointer must equal the trusted parquet2 decoder's
        // byte count after a full decode -- the true end of the length stream --
        // not merely fall somewhere inside the buffer. encode_delta_binary_packed
        // emits only the delta stream, so that end is the whole buffer.
        let mut dec = parquet2::encoding::delta_bitpacked::Decoder::try_new(&data).unwrap();
        let decoded = dec.by_ref().count();
        assert_eq!(decoded, values.len());
        assert_eq!(walk, dec.consumed_bytes());
        assert_eq!(walk, data.len());
    }

    // Builds a single-block DELTA_BINARY_PACKED stream with miniblocks_per_block=4
    // -- a foreign shape, since QuestDB's writer always emits 1. The block holds
    // value_count-1 deltas, populating ceil((value_count-1)/32) of its 4
    // miniblocks. The UNUSED trailing miniblocks get a non-zero garbage bit-width
    // byte (the spec permits any value there) and NO body bytes. Requires
    // value_count-1 <= 128 (a single block).
    fn build_multi_miniblock_stream(value_count: u64) -> Vec<u8> {
        const MINIBLOCKS: usize = 4;
        const MINIBLOCK_SIZE: usize = 32;
        let deltas = (value_count as usize).saturating_sub(1);
        assert!(
            deltas <= MINIBLOCKS * MINIBLOCK_SIZE,
            "test builds one block"
        );
        let populated = deltas.div_ceil(MINIBLOCK_SIZE);

        let mut data = Vec::new();
        write_uleb128(&mut data, (MINIBLOCKS * MINIBLOCK_SIZE) as u64); // block_size = 128
        write_uleb128(&mut data, MINIBLOCKS as u64);
        write_uleb128(&mut data, value_count);
        write_zigzag(&mut data, 0); // first_value
        write_zigzag(&mut data, 0); // block 0 min_delta
        for i in 0..MINIBLOCKS {
            // bit width 1 for a populated miniblock (each gets a 4-byte body), a
            // non-zero garbage value for the unused trailing ones (no body follows).
            data.push(if i < populated { 1 } else { 7 });
        }
        for _ in 0..populated {
            // 1-bit body: MINIBLOCK_SIZE bits = 4 bytes, all ones (delta == 1).
            data.extend_from_slice(&[0xFF; MINIBLOCK_SIZE / 8]);
        }
        data
    }

    #[test]
    fn get_end_pointer_ignores_unused_trailing_miniblocks() {
        // Regression: get_end_pointer used to add a body for EVERY miniblock of a
        // block, including the unused trailing ones of the last block, whose
        // bit-width bytes are arbitrary per spec. On a foreign page with
        // miniblocks_per_block > 1 that overshot the length stream, shifting every
        // value on a partial range read (silent corruption) or tripping a spurious
        // "exceeds page size" error. The trusted parquet2 decoder's consumed_bytes()
        // after a full decode is the true stream end; get_end_pointer must equal it.
        // Cases: 1 populated miniblock + 3 unused; 2 populated (last one partial) +
        // 2 unused; all 4 populated (no unused -- a sanity check).
        for value_count in [33u64, 40, 129] {
            let data = build_multi_miniblock_stream(value_count);

            let mut dec = parquet2::encoding::delta_bitpacked::Decoder::try_new(&data).unwrap();
            let decoded = dec.by_ref().count();
            assert_eq!(decoded, value_count as usize, "value_count={value_count}");
            let true_end = dec.consumed_bytes();

            let (iter, _): (MiniblockIterator<i32>, _) = MiniblockIterator::try_new(&data).unwrap();
            let end = iter.get_end_pointer().unwrap();
            let walk = end as usize - data.as_ptr() as usize;
            assert_eq!(
                walk, true_end,
                "get_end_pointer must equal parquet2 consumed_bytes (value_count={value_count})"
            );
        }
    }

    // Builds a MULTI-block DELTA_BINARY_PACKED stream with miniblocks_per_block=4 --
    // a foreign shape, since QuestDB's writer always emits 1. Every block but the
    // last is fully populated (all 4 miniblocks carry a body); the last block is
    // partial and its UNUSED trailing miniblocks carry a non-zero garbage bit-width
    // byte (the spec permits any value there) and NO body bytes. Unlike
    // build_multi_miniblock_stream this spans more than one block. Requires
    // value_count-1 > 128.
    fn build_multi_block_multi_miniblock_stream(value_count: u64) -> Vec<u8> {
        const MINIBLOCKS: usize = 4;
        const MINIBLOCK_SIZE: usize = 32;
        const BLOCK_SIZE: usize = MINIBLOCKS * MINIBLOCK_SIZE; // 128
        let total_deltas = (value_count as usize).saturating_sub(1);
        let total_blocks = total_deltas.div_ceil(BLOCK_SIZE);
        assert!(total_blocks >= 2, "test builds more than one block");

        let mut data = Vec::new();
        write_uleb128(&mut data, BLOCK_SIZE as u64); // block_size = 128
        write_uleb128(&mut data, MINIBLOCKS as u64);
        write_uleb128(&mut data, value_count);
        write_zigzag(&mut data, 0); // first_value

        let mut remaining = total_deltas;
        for _ in 0..total_blocks {
            // Only the last block can be partial; every earlier block fills all
            // MINIBLOCKS miniblocks.
            let block_deltas = remaining.min(BLOCK_SIZE);
            let populated = block_deltas.div_ceil(MINIBLOCK_SIZE);
            write_zigzag(&mut data, 0); // min_delta
            for i in 0..MINIBLOCKS {
                // bit width 1 for a populated miniblock (a 4-byte body follows), a
                // non-zero garbage value for the unused trailing ones (no body).
                data.push(if i < populated { 1 } else { 7 });
            }
            for _ in 0..populated {
                // 1-bit body: MINIBLOCK_SIZE bits = 4 bytes, all ones (delta == 1).
                data.extend_from_slice(&[0xFF; MINIBLOCK_SIZE / 8]);
            }
            remaining -= block_deltas;
        }
        data
    }

    #[test]
    fn get_end_pointer_multi_block_partial_last_block() {
        // The single-block get_end_pointer_ignores_unused_trailing_miniblocks only
        // reaches get_end_pointer's FIRST miniblock walk (the current block). With
        // miniblocks_per_block > 1 AND more than one block AND a partial last block,
        // get_end_pointer must also bound the last block INSIDE its remaining-blocks
        // loop to last_block_miniblocks -- otherwise it adds phantom bodies for the
        // unused trailing miniblocks (whose bit-width bytes are arbitrary per spec)
        // and overshoots the length stream, shifting every value on a partial range
        // read (silent corruption) or tripping a spurious "exceeds page size" error.
        // get_end_pointer_multiple_remaining_blocks does span multiple blocks but
        // uses the well-formed encoder (no garbage trailing miniblocks), so old and
        // new code agree there; only a foreign multi-block page with garbage trailing
        // bit-widths exercises this branch. QuestDB's own writer never emits this
        // shape (always 1 miniblock/block), so it is a foreign-input path reachable
        // from read_parquet(). The trusted parquet2 decoder's consumed_bytes() after
        // a full decode is the true stream end; get_end_pointer must equal it.
        //
        // Cases: 2 blocks, last block 1 delta (1 populated + 3 garbage); 2 blocks,
        // last block 40 deltas (2 populated + 2 garbage); 2 blocks, last block FULL
        // (4 populated, no garbage -- a multi-block sanity check); 3 blocks, last
        // block 40 deltas (the loop walks two full blocks before the partial one).
        for value_count in [130u64, 169, 257, 297] {
            let data = build_multi_block_multi_miniblock_stream(value_count);

            let mut dec = parquet2::encoding::delta_bitpacked::Decoder::try_new(&data).unwrap();
            let decoded = dec.by_ref().count();
            assert_eq!(decoded, value_count as usize, "value_count={value_count}");
            let true_end = dec.consumed_bytes();

            let (iter, _): (MiniblockIterator<i32>, _) = MiniblockIterator::try_new(&data).unwrap();
            let end = iter.get_end_pointer().unwrap();
            let walk = end as usize - data.as_ptr() as usize;
            assert_eq!(
                walk, true_end,
                "get_end_pointer must equal parquet2 consumed_bytes (value_count={value_count})"
            );
            // The builder emits only the delta stream, so the true end is the whole buffer.
            assert_eq!(walk, data.len(), "value_count={value_count}");
        }
    }

    // ─── Unhappy path tests ───

    #[test]
    fn empty_data_yields_no_values() {
        // An empty values buffer (an all-null data page) is treated as zero
        // values, not an error: try_new succeeds and yields no miniblocks.
        let (mut iter, first) = MiniblockIterator::<i64>::try_new(&[]).unwrap();
        assert_eq!(first, 0);
        assert!(!iter.has_values, "empty buffer declares no values");
        assert!(iter.next_miniblock().unwrap().is_none());
        let end = iter.get_end_pointer().unwrap();
        assert_eq!(end, iter.page_data.as_ptr());
    }

    #[test]
    fn all_null_page_pushes_nulls() {
        // Simulates decoding an all-null data page: the values buffer is empty
        // and the decoder is only ever asked to emit nulls (definition levels
        // are all zero). Regression for the suspended-table fuzz failure.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);
        let null_val: i64 = i64::MIN;
        let count = 10;
        {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&[], &mut buffers, null_val).unwrap();
            decoder.reserve(count).unwrap();
            decoder.push_nulls(count).unwrap();
        }
        let out: &[i64] =
            unsafe { std::slice::from_raw_parts(buffers.data_vec.as_ptr().cast(), count) };
        assert_eq!(out, &[null_val; 10]);
    }

    #[test]
    fn empty_page_value_request_errors() {
        // Companion to `all_null_page_pushes_nulls`: an all-null page only ever
        // fills nulls, but if a value is requested anyway (a corrupt page whose
        // definition levels claim a non-null), the FIRST request fails with
        // "not enough values to iterate" and writes nothing -- the phantom first
        // value of 0 is never emitted. The value_count=0 header variant is
        // covered by `value_count_zero_header_value_request_errors`.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // push(): the first value request errors.
        let mut buffers = create_buffers(&allocator);
        let err = {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&[], &mut buffers, i64::MIN).unwrap();
            decoder.reserve(2).unwrap();
            decoder.push().unwrap_err()
        };
        assert!(
            format!("{err}").contains("not enough values to iterate"),
            "got: {err}"
        );

        // push_slice(1): same contract via the batched path.
        let mut buffers = create_buffers(&allocator);
        let err = {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&[], &mut buffers, i64::MIN).unwrap();
            decoder.reserve(2).unwrap();
            decoder.push_slice(1).unwrap_err()
        };
        assert!(
            format!("{err}").contains("not enough values to iterate"),
            "got: {err}"
        );
    }

    #[test]
    fn value_count_zero_header_value_request_errors() {
        // A real value_count=0 header (what QuestDB's writer now emits for an
        // all-null page) behaves like the empty buffer: a value request fails
        // rather than decoding the phantom first value as 0.
        let mut header = Vec::new();
        parquet2::encoding::delta_bitpacked::encode(std::iter::empty::<i64>(), &mut header);
        assert!(!header.is_empty(), "value_count=0 header must carry bytes");

        let (iter, first) = MiniblockIterator::<i64>::try_new(&header).unwrap();
        assert_eq!(first, 0);
        assert!(!iter.has_values, "value_count=0 header has no values");

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);
        let err = {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&header, &mut buffers, i64::MIN)
                    .unwrap();
            decoder.reserve(1).unwrap();
            decoder.push().unwrap_err()
        };
        assert!(
            format!("{err}").contains("not enough values to iterate"),
            "got: {err}"
        );
    }

    #[test]
    fn block_size_zero() {
        let mut data = Vec::new();
        write_uleb128(&mut data, 0); // block_size = 0
        write_uleb128(&mut data, 4); // miniblocks_per_block
        write_uleb128(&mut data, 1); // value_count
        write_zigzag(&mut data, 0); // first_value

        let err = MiniblockIterator::<i64>::try_new(&data).err().unwrap();
        let msg = format!("{err}");
        assert!(
            msg.contains("block size must be greater than zero"),
            "got: {msg}"
        );
    }

    #[test]
    fn miniblocks_per_block_zero() {
        let mut data = Vec::new();
        write_uleb128(&mut data, 128); // block_size
        write_uleb128(&mut data, 0); // miniblocks_per_block = 0
        write_uleb128(&mut data, 1); // value_count
        write_zigzag(&mut data, 0); // first_value

        let err = MiniblockIterator::<i64>::try_new(&data).err().unwrap();
        let msg = format!("{err}");
        assert!(
            msg.contains("miniblocks-per-block must be greater than zero"),
            "got: {msg}"
        );
    }

    #[test]
    fn block_size_not_multiple_of_128() {
        let mut data = Vec::new();
        write_uleb128(&mut data, 64); // block_size = 64, not a multiple of 128
        write_uleb128(&mut data, 1); // miniblocks_per_block
        write_uleb128(&mut data, 1); // value_count
        write_zigzag(&mut data, 0); // first_value

        let err = MiniblockIterator::<i64>::try_new(&data).err().unwrap();
        let msg = format!("{err}");
        assert!(msg.contains("must be a multiple of 128"), "got: {msg}");
    }

    #[test]
    fn block_size_not_divisible_by_miniblock_count() {
        let mut data = Vec::new();
        write_uleb128(&mut data, 128); // block_size = 128 (multiple of 128), not divisible by 3
        write_uleb128(&mut data, 3); // miniblocks_per_block
        write_uleb128(&mut data, 1); // value_count
        write_zigzag(&mut data, 0); // first_value

        let err = MiniblockIterator::<i64>::try_new(&data).err().unwrap();
        let msg = format!("{err}");
        assert!(
            msg.contains("not divisible by miniblock count"),
            "got: {msg}"
        );
    }

    #[test]
    fn miniblock_size_not_multiple_of_32() {
        let mut data = Vec::new();
        write_uleb128(&mut data, 128); // block_size = 128 (multiple of 128)
        write_uleb128(&mut data, 8); // miniblocks_per_block = 8 → miniblock_size = 16
        write_uleb128(&mut data, 1); // value_count
        write_zigzag(&mut data, 0); // first_value

        let err = MiniblockIterator::<i64>::try_new(&data).err().unwrap();
        let msg = format!("{err}");
        assert!(
            msg.contains("must be a non-zero multiple of 32"),
            "got: {msg}"
        );
    }

    #[test]
    fn truncated_after_block_size() {
        // block_size=128 [0x80, 0x01], then only a single byte left.
        // ULEB128 decode is tolerant, but the decoded values will be nonsensical
        // and downstream validation catches the error.
        let data = vec![0x80, 0x01]; // block_size=128, miniblocks_per_block will decode as 0
        let err = MiniblockIterator::<i64>::try_new(&data).err().unwrap();
        let msg = format!("{err}");
        // miniblocks_per_block decodes as 0, which triggers the zero check
        assert!(
            msg.contains("miniblocks-per-block must be greater than zero"),
            "got: {msg}"
        );
    }

    #[test]
    fn truncated_block_missing_min_delta() {
        // Valid header indicating 33 values (requiring blocks), but no block data at all.
        let mut data = Vec::new();
        write_uleb128(&mut data, 128); // block_size
        write_uleb128(&mut data, 4); // miniblocks_per_block
        write_uleb128(&mut data, 33); // value_count > 1, needs blocks
        write_zigzag(&mut data, 0); // first_value
                                    // Block needs min_delta + bitwidths + packed data, but nothing follows.

        let err = MiniblockIterator::<i64>::try_new(&data).err().unwrap();
        let msg = format!("{err}");
        assert!(
            msg.contains("block header exceeds page size")
                || msg.contains("block offset out of bounds"),
            "got: {msg}"
        );
    }

    #[test]
    fn header_only_no_block_data() {
        // Valid header with value_count=5 but no block data after header.
        // The decoder should fail when trying to advance to the first block.
        let mut data = Vec::new();
        write_uleb128(&mut data, 128);
        write_uleb128(&mut data, 4);
        write_uleb128(&mut data, 5);
        write_zigzag(&mut data, 100); // first_value
                                      // No block data follows

        let err = MiniblockIterator::<i64>::try_new(&data).err().unwrap();
        let msg = format!("{err}");
        assert!(
            msg.contains("block header exceeds page size")
                || msg.contains("failed to decode min delta")
                || msg.contains("block offset out of bounds"),
            "got: {msg}"
        );
    }

    #[test]
    fn push_beyond_available_values() {
        // Encode only 2 values but try to decode 5
        let data = encode_delta_binary_packed(&[1, 2]);
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);
        let result = {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&data, &mut buffers, i64::MIN)
                    .unwrap();
            // We can decode up to block_size + 1 values (padded), but eventually run out of miniblocks.
            // Requesting far more values than available triggers "not enough values to iterate".
            decoder.reserve(200).unwrap();
            decoder.push_slice(200)
        };
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(msg.contains("not enough values"), "got: {msg}");
    }

    #[test]
    fn get_end_pointer_multiple_remaining_blocks() {
        // 400+ values => 4+ blocks of 128 values each
        let values: Vec<i64> = (0..401).map(|i| i * 5 + 3).collect();
        let data = encode_delta_binary_packed(&values);
        let (mut iter, _first) = MiniblockIterator::<i64>::try_new(&data).unwrap();

        // Consume only 2 miniblocks from the first block
        let _mb1 = iter.next_miniblock().unwrap().unwrap();
        let _mb2 = iter.next_miniblock().unwrap().unwrap();

        let end = iter.get_end_pointer().unwrap();
        let walk = end as usize - data.as_ptr() as usize;

        // get_end_pointer returns the absolute end of the length stream regardless
        // of how far the iterator has advanced, so even mid-decode it must equal the
        // trusted parquet2 decoder's full-decode byte count (here the whole buffer).
        let mut dec = parquet2::encoding::delta_bitpacked::Decoder::try_new(&data).unwrap();
        let decoded = dec.by_ref().count();
        assert_eq!(decoded, values.len());
        assert_eq!(walk, dec.consumed_bytes());
        assert_eq!(walk, data.len());
    }

    #[test]
    fn push_slice_partial_pack_tail() {
        // 51 values: 1 initial + 50 deltas = 1 full pack of 32 + 18 in tail loop
        let values: Vec<i64> = (0..51).map(|i| i * 7 + 10).collect();
        let data = encode_delta_binary_packed(&values);
        let result = decode_i64_push_slice(&data, values.len());
        assert_eq!(result, values);
    }

    #[test]
    fn bit_width_exceeds_target_width_i32() {
        // Manually craft a page where a miniblock's bitwidth is 34 (exceeds 33 for wrapping i32).
        let mut data = Vec::new();
        write_uleb128(&mut data, 128); // block_size
        write_uleb128(&mut data, 4); // miniblocks_per_block
        write_uleb128(&mut data, 33); // value_count (needs 1 block)
        write_zigzag(&mut data, 0); // first_value
                                    // Block: min_delta
        write_zigzag(&mut data, 0);
        // Bitwidths: 33 is valid for wrapping i32 deltas (Parquet spec / DuckDB v2), so 34 is
        // the smallest invalid width for i32.
        data.push(34);
        data.push(0);
        data.push(0);
        data.push(0);
        // Provide enough packed data for a 34-bit miniblock (34*32/8 = 136 bytes)
        data.extend_from_slice(&[0u8; 136]);

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);
        let result = {
            let mut decoder =
                DeltaBinaryPackedDecoder::<i32, i32>::try_new(&data, &mut buffers, i32::MIN)
                    .unwrap();
            decoder.reserve(33).unwrap();
            decoder.push_slice(33)
        };
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(
            msg.contains("bit width") && msg.contains("exceeds"),
            "got: {msg}"
        );
    }

    #[test]
    fn truncated_block_data() {
        // Build a valid header for multiple values but truncate the block data.
        let mut data = Vec::new();
        write_uleb128(&mut data, 128); // block_size
        write_uleb128(&mut data, 4); // miniblocks_per_block
        write_uleb128(&mut data, 33); // value_count (needs blocks)
        write_zigzag(&mut data, 0); // first_value
                                    // Block header needs min_delta + 4 bitwidth bytes + packed data, but we provide nothing.

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_buffers(&allocator);
        let result = DeltaBinaryPackedDecoder::<i64, i64>::try_new(&data, &mut buffers, i64::MIN);
        assert!(result.is_err());
    }

    #[test]
    fn a_decode_resumes_where_another_one_stood() {
        // INT values on both sides of 0, and as many as fill some blocks, or all but one value
        for count in [1i64, 2, 33, 34, 129, 130, 385, 400] {
            let values: Vec<i64> = (0..count).map(|i| (i % 7 - 3) * 100_003 - 5 * i).collect();
            let page = encode_delta_binary_packed(&values);
            let tas = TestAllocatorState::new();
            for read in 0..=values.len() {
                let mut buffers = create_buffers(&tas.allocator());
                let mut decoder =
                    DeltaBinaryPackedDecoder::<i32, i32>::try_new(&page, &mut buffers, i32::MIN)
                        .unwrap();
                decoder.reserve(read).unwrap();
                decoder.skip(read / 2).unwrap();
                decoder.push_slice(read - read / 2).unwrap();
                let at = decoder.position(read);
                // no more than a pack is read again
                assert!(
                    at.values <= read && read - at.values < super::PACK,
                    "{at:?} of {read}"
                );

                let mut buffers = create_buffers(&tas.allocator());
                let mut decoder =
                    DeltaBinaryPackedDecoder::<i32, i32>::try_new(&page, &mut buffers, i32::MIN)
                        .unwrap();
                decoder.resume(at).unwrap();
                let rest = values.len() - read;
                decoder.reserve(rest).unwrap();
                decoder.skip(read - at.values).unwrap();
                decoder.push_slice(rest).unwrap();
                let expected: Vec<i32> = values[read..].iter().map(|&v| v as i32).collect();
                assert_eq!(expected, read_i32(&buffers, rest), "{read} of {count}");
            }
        }
    }

    #[test]
    fn resume_rejects_empty_page_and_out_of_bounds_block_offset() {
        let tas = TestAllocatorState::new();
        let mut buffers = create_buffers(&tas.allocator());
        let mut empty =
            DeltaBinaryPackedDecoder::<i32, i32>::try_new(&[], &mut buffers, i32::MIN).unwrap();
        let err = empty
            .resume(ValuePosition { values: 1, offset: 0, last: 0, bytes: 0 })
            .unwrap_err();
        assert!(err.to_string().contains("not enough values"), "{err}");

        let values: Vec<i64> = (0..200).collect();
        let page = encode_delta_binary_packed(&values);
        let mut buffers = create_buffers(&tas.allocator());
        let mut decoder =
            DeltaBinaryPackedDecoder::<i64, i64>::try_new(&page, &mut buffers, i64::MIN).unwrap();
        let err = decoder
            .resume(ValuePosition {
                values: 129,
                offset: page.len() + 10,
                last: 0,
                bytes: 0,
            })
            .unwrap_err();
        assert!(err.to_string().contains("out of bounds"), "{err}");

        // Non-pack-aligned resume position must be rejected.
        let mut buffers = create_buffers(&tas.allocator());
        let mut decoder =
            DeltaBinaryPackedDecoder::<i64, i64>::try_new(&page, &mut buffers, i64::MIN).unwrap();
        let err = decoder
            .resume(ValuePosition { values: 2, offset: 0, last: 0, bytes: 0 })
            .unwrap_err();
        assert!(err.to_string().contains("not pack-aligned"), "{err}");

        // Non-empty header with value_count == 0 must reject any non-zero resume position.
        let mut zero_hdr = Vec::new();
        write_uleb128(&mut zero_hdr, 128);
        write_uleb128(&mut zero_hdr, 1);
        write_uleb128(&mut zero_hdr, 0);
        write_zigzag(&mut zero_hdr, 0);
        for values in [1, 129] {
            let mut buffers = create_buffers(&tas.allocator());
            let mut decoder =
                DeltaBinaryPackedDecoder::<i32, i32>::try_new(&zero_hdr, &mut buffers, i32::MIN)
                    .unwrap();
            let err = decoder
                .resume(ValuePosition { values, offset: 0, last: 0, bytes: 0 })
                .unwrap_err();
            assert!(err.to_string().contains("not enough values"), "{err}");
        }

        // Non-empty header with value_count == 1 accepts values=1 (end of single value) and rejects values=129.
        let one_val = encode_delta_binary_packed(&[42]);
        let mut buffers = create_buffers(&tas.allocator());
        let mut decoder =
            DeltaBinaryPackedDecoder::<i32, i32>::try_new(&one_val, &mut buffers, i32::MIN)
                .unwrap();
        decoder
            .resume(ValuePosition {
                values: 1,
                offset: one_val.len(),
                last: 42,
                bytes: 0,
            })
            .unwrap();
        assert!(decoder.push().is_err());

        let mut buffers = create_buffers(&tas.allocator());
        let mut decoder =
            DeltaBinaryPackedDecoder::<i32, i32>::try_new(&one_val, &mut buffers, i32::MIN)
                .unwrap();
        let err = decoder
            .resume(ValuePosition { values: 129, offset: 0, last: 42, bytes: 0 })
            .unwrap_err();
        assert!(err.to_string().contains("not enough values"), "{err}");
    }

    #[test]
    fn multi_miniblock_partial_last_block_with_trailing_garbage_bitwidths() {
        // 4 miniblocks of 32 values per block = block_size 128.
        // 161 values = 1 first_value + 128 deltas (full block 0) + 32 deltas (1st miniblock of block 1).
        // The 3 trailing empty miniblocks of block 1 carry arbitrary garbage bitwidths (99, 255, 77).
        let mut page = Vec::new();
        write_uleb128(&mut page, 128);
        write_uleb128(&mut page, 4);
        write_uleb128(&mut page, 161);
        write_zigzag(&mut page, 10);
        // Block 0: min_delta = 1, 4 miniblocks with bitwidth 0 (constant step +1).
        write_zigzag(&mut page, 1);
        page.extend_from_slice(&[0, 0, 0, 0]);
        // Block 1 (partial): min_delta = 2, miniblock 0 has bitwidth 0, trailing 3 empty miniblocks have garbage.
        write_zigzag(&mut page, 2);
        page.extend_from_slice(&[0, 99, 255, 77]);

        let expected: Vec<i64> = (0..161)
            .map(|i| {
                if i <= 128 {
                    10 + i as i64
                } else {
                    138 + 2 * (i as i64 - 128)
                }
            })
            .collect();
        let tas = TestAllocatorState::new();
        for read in [0usize, 1, 32, 33, 128, 129, 130, 160, 161] {
            let mut b1 = create_buffers(&tas.allocator());
            let mut d1 =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&page, &mut b1, i64::MIN).unwrap();
            d1.reserve(read).unwrap();
            d1.push_slice(read).unwrap();
            let at = d1.position(read);

            let mut b2 = create_buffers(&tas.allocator());
            let mut d2 =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&page, &mut b2, i64::MIN).unwrap();
            d2.resume(at).unwrap();
            let rest = 161 - read;
            d2.reserve(rest).unwrap();
            d2.skip(read - at.values).unwrap();
            d2.push_slice(rest).unwrap();
            assert_eq!(expected[read..], read_i64(&b2, rest), "read={read}");
        }
    }

    #[test]
    fn skips_of_any_length_between_reads() {
        // stretches of a constant delta, of small and of wide ones, which wrap
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let mut value = i64::MAX - 3;
        let values: Vec<i64> = (0..6_000)
            .map(|i| {
                value = value.wrapping_add(match i / 400 % 3 {
                    0 => 5,
                    1 => rng.random_range(-9..100),
                    _ => rng.random(),
                });
                value
            })
            .collect();
        let page = encode_delta_binary_packed(&values);
        let tas = TestAllocatorState::new();
        for _ in 0..200 {
            let mut buffers = create_buffers(&tas.allocator());
            let mut decoder =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&page, &mut buffers, i64::MIN)
                    .unwrap();
            decoder.reserve(values.len()).unwrap();
            let mut expected = Vec::new();
            let mut at = 0;
            loop {
                let skipped = [0, 1, 7, 31, 32, 33, 64, 96, 500][rng.random_range(0..9)];
                let read = [1, 1, 2, 31, 32, 33, 70][rng.random_range(0..7)];
                if at + skipped + read > values.len() {
                    break;
                }
                decoder.skip(skipped).unwrap();
                if read == 1 {
                    decoder.push().unwrap();
                } else {
                    decoder.push_slice(read).unwrap();
                }
                at += skipped + read;
                expected.extend_from_slice(&values[at - read..at]);
            }
            assert_eq!(expected, read_i64(&buffers, expected.len()));
        }
    }

    fn read_i64(buffers: &ColumnChunkBuffers, count: usize) -> Vec<i64> {
        buffers.data_vec.as_chunks().0[..count]
            .iter()
            .map(|value| i64::from_le_bytes(*value))
            .collect()
    }

    fn read_i32(buffers: &ColumnChunkBuffers, count: usize) -> Vec<i32> {
        buffers.data_vec.as_chunks().0[..count]
            .iter()
            .map(|value| i32::from_le_bytes(*value))
            .collect()
    }

    fn all_supported_tiers() -> Vec<crate::kernel::simd::Tier> {
        crate::kernel::simd::Isa::ALL
            .iter()
            .filter_map(|&isa| crate::kernel::simd::Tier::new(isa).ok())
            .collect()
    }

    /// Encodes a single-block or multi-block DELTA_BINARY_PACKED stream with explicit
    /// `block_size`, `miniblocks_per_block`, `num_bits` per miniblock, `min_delta` per block,
    /// and exact `relative` delta values.
    fn encode_explicit_bitwidth(
        first_value: i64,
        min_delta: i64,
        num_bits: u8,
        relatives: &[u64],
        block_size: usize,
        miniblocks_per_block: usize,
    ) -> Vec<u8> {
        assert_eq!(block_size % 128, 0);
        assert_eq!(block_size % miniblocks_per_block, 0);
        let miniblock_size = block_size / miniblocks_per_block;
        assert_eq!(miniblock_size % 32, 0);
        let packs_per_mb = miniblock_size / 32;
        let value_count = relatives.len() as u64 + 1;

        let mut buf = Vec::new();
        write_uleb128(&mut buf, block_size as u64);
        write_uleb128(&mut buf, miniblocks_per_block as u64);
        write_uleb128(&mut buf, value_count);
        write_zigzag(&mut buf, first_value);

        for chunk in relatives.chunks(block_size) {
            write_zigzag(&mut buf, min_delta);
            let mut padded = chunk.to_vec();
            padded.resize(block_size, 0);
            for _ in 0..miniblocks_per_block {
                buf.push(num_bits);
            }
            for mb in 0..miniblocks_per_block {
                for pack in 0..packs_per_mb {
                    let start = mb * miniblock_size + pack * 32;
                    buf.extend_from_slice(&bitpack32(&padded[start..start + 32], num_bits));
                }
            }
        }
        buf
    }

    #[test]
    fn i32_all_bitwidths_0_to_32_wrapping_and_skip_across_tiers() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers = all_supported_tiers();
        let counts = [1usize, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 129, 260];
        // Test both Arrow/DuckDB layout (miniblock=32, packs=1) and QuestDB writer layout
        // (miniblock=128, packs=4), which exercises direct SIMD loads and multi-pack carry chaining.
        let layouts = [(128usize, 4usize), (128usize, 1usize)];

        for width in 0..=32u8 {
            let mask: u64 = if width == 0 {
                0
            } else if width == 32 {
                u32::MAX as u64
            } else {
                (1u64 << width) - 1
            };
            // Alternate extreme wrapping first_value and negative/extreme min_delta.
            let first_val: i32 = match width % 4 {
                0 => i32::MAX - 5,
                1 => i32::MIN + 3,
                2 => -1_000_000,
                _ => 0,
            };
            let min_delta: i32 = match width % 5 {
                0 => 1,
                1 => -1,
                2 => i32::MIN,
                3 => i32::MAX,
                _ => -777,
            };
            let max_count = *counts.last().unwrap();
            let mut state = 0x1234_5678_9ABC_DEF0u64 ^ ((width as u64) << 24);
            let relatives: Vec<u64> = (0..max_count - 1)
                .map(|i| {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    match i {
                        0 => 0,
                        1 => mask,
                        2 => mask >> 1,
                        _ => (state >> 32) & mask,
                    }
                })
                .collect();

            // Independent plain-Rust reference sequence using exact wrapping mod-2^32.
            let mut expected = Vec::with_capacity(max_count);
            let mut cur = first_val;
            expected.push(cur);
            for &rel in &relatives {
                cur = cur.wrapping_add(min_delta.wrapping_add(rel as u32 as i32));
                expected.push(cur);
            }

            for &(block_size, mbs) in &layouts {
                let encoded = encode_explicit_bitwidth(
                    first_val as i64,
                    min_delta as i64,
                    width,
                    &relatives,
                    block_size,
                    mbs,
                );

                for &tier in &tiers {
                    for &count in &counts {
                        let mut buffers = create_buffers(&allocator);
                        {
                            let mut dec = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                                &encoded,
                                &mut buffers,
                                i32::MIN,
                                tier,
                            )
                            .unwrap();
                            dec.reserve(count).unwrap();
                            dec.push_slice(count).unwrap();
                        }
                        assert_eq!(
                            read_i32(&buffers, count),
                            expected[..count],
                            "i32 decode mismatch tier={tier:?} width={width} mbs={mbs} count={count}"
                        );
                    }

                    // Partial reads crossing pack_index = 1, 2, 3 and block boundaries.
                    {
                        let mut buffers = create_buffers(&allocator);
                        {
                            let mut dec = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                                &encoded,
                                &mut buffers,
                                i32::MIN,
                                tier,
                            )
                            .unwrap();
                            dec.reserve(max_count).unwrap();
                            dec.push_slice(35).unwrap();
                            dec.push_slice(30).unwrap();
                            dec.push_slice(40).unwrap();
                            dec.push_slice(max_count - 105).unwrap();
                        }
                        assert_eq!(
                            read_i32(&buffers, max_count),
                            expected,
                            "i32 partial mismatch tier={tier:?} width={width} mbs={mbs}"
                        );
                    }

                    // Skip packs + tail across single & multiple miniblocks & blocks.
                    for skip in [1usize, 31, 32, 33, 64, 96, 128, 129, 200] {
                        let read = max_count - skip;
                        let mut buffers = create_buffers(&allocator);
                        {
                            let mut dec = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                                &encoded,
                                &mut buffers,
                                i32::MIN,
                                tier,
                            )
                            .unwrap();
                            dec.reserve(read).unwrap();
                            dec.skip(skip).unwrap();
                            dec.push_slice(read).unwrap();
                        }
                        assert_eq!(
                            read_i32(&buffers, read),
                            expected[skip..],
                            "i32 skip mismatch tier={tier:?} width={width} mbs={mbs} skip={skip}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn i64_all_bitwidths_0_to_64_wrapping_and_skip_across_tiers() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers = all_supported_tiers();
        let counts = [1usize, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 129, 260];
        let layouts = [(128usize, 4usize), (128usize, 1usize)];

        for width in 0..=64u8 {
            let mask: u64 = if width == 0 {
                0
            } else if width == 64 {
                u64::MAX
            } else {
                (1u64 << width) - 1
            };
            let first_val: i64 = match width % 4 {
                0 => i64::MAX - 5,
                1 => i64::MIN + 3,
                2 => -9_000_000_000_000,
                _ => 0,
            };
            let min_delta: i64 = match width % 5 {
                0 => 1,
                1 => -1,
                2 => i64::MIN,
                3 => i64::MAX,
                _ => -123_456_789_012,
            };
            let max_count = *counts.last().unwrap();
            let mut state = 0xCAFE_BABE_DEAD_BEEFu64 ^ ((width as u64) << 24);
            let relatives: Vec<u64> = (0..max_count - 1)
                .map(|i| {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    match i {
                        0 => 0,
                        1 => mask,
                        2 => mask >> 1,
                        _ => state & mask,
                    }
                })
                .collect();

            let mut expected = Vec::with_capacity(max_count);
            let mut cur = first_val;
            expected.push(cur);
            for &rel in &relatives {
                cur = cur.wrapping_add(min_delta.wrapping_add(rel as i64));
                expected.push(cur);
            }

            for &(block_size, mbs) in &layouts {
                let encoded = encode_explicit_bitwidth(
                    first_val, min_delta, width, &relatives, block_size, mbs,
                );

                for &tier in &tiers {
                    for &count in &counts {
                        let mut buffers = create_buffers(&allocator);
                        {
                            let mut dec = DeltaBinaryPackedDecoder::<i64, i64>::try_new_with_tier(
                                &encoded,
                                &mut buffers,
                                i64::MIN,
                                tier,
                            )
                            .unwrap();
                            dec.reserve(count).unwrap();
                            dec.push_slice(count).unwrap();
                        }
                        assert_eq!(
                            read_i64(&buffers, count),
                            expected[..count],
                            "i64 decode mismatch tier={tier:?} width={width} mbs={mbs} count={count}"
                        );
                    }

                    // Partial reads crossing pack_index = 1, 2, 3 and block boundaries.
                    {
                        let mut buffers = create_buffers(&allocator);
                        {
                            let mut dec = DeltaBinaryPackedDecoder::<i64, i64>::try_new_with_tier(
                                &encoded,
                                &mut buffers,
                                i64::MIN,
                                tier,
                            )
                            .unwrap();
                            dec.reserve(max_count).unwrap();
                            dec.push_slice(35).unwrap();
                            dec.push_slice(30).unwrap();
                            dec.push_slice(40).unwrap();
                            dec.push_slice(max_count - 105).unwrap();
                        }
                        assert_eq!(
                            read_i64(&buffers, max_count),
                            expected,
                            "i64 partial mismatch tier={tier:?} width={width} mbs={mbs}"
                        );
                    }

                    for skip in [1usize, 31, 32, 33, 64, 96, 128, 129, 200] {
                        let read = max_count - skip;
                        let mut buffers = create_buffers(&allocator);
                        {
                            let mut dec = DeltaBinaryPackedDecoder::<i64, i64>::try_new_with_tier(
                                &encoded,
                                &mut buffers,
                                i64::MIN,
                                tier,
                            )
                            .unwrap();
                            dec.reserve(read).unwrap();
                            dec.skip(skip).unwrap();
                            dec.push_slice(read).unwrap();
                        }
                        assert_eq!(
                            read_i64(&buffers, read),
                            expected[skip..],
                            "i64 skip mismatch tier={tier:?} width={width} mbs={mbs} skip={skip}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn bitwidth_zero_extreme_min_deltas_multi_pack_across_tiers() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers = all_supported_tiers();
        let count = 290usize;
        let relatives = vec![0u64; count - 1];

        for &(block_size, mbs) in &[(128usize, 1usize), (256usize, 1usize)] {
            for &min_delta in &[0i32, 1, -1, i32::MIN, i32::MAX] {
                let first_val = i32::MAX - 17;
                let mut expected = Vec::with_capacity(count);
                let mut cur = first_val;
                expected.push(cur);
                for _ in 0..count - 1 {
                    cur = cur.wrapping_add(min_delta);
                    expected.push(cur);
                }
                let encoded = encode_explicit_bitwidth(
                    first_val as i64,
                    min_delta as i64,
                    0,
                    &relatives,
                    block_size,
                    mbs,
                );
                for &tier in &tiers {
                    let mut buffers = create_buffers(&allocator);
                    {
                        let mut dec = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                            &encoded,
                            &mut buffers,
                            i32::MIN,
                            tier,
                        )
                        .unwrap();
                        dec.reserve(count).unwrap();
                        dec.push_slice(count).unwrap();
                    }
                    assert_eq!(
                        read_i32(&buffers, count),
                        expected,
                        "i32 bw=0 tier={tier:?} block={block_size} min_delta={min_delta}"
                    );

                    for skip in [33usize, 96, 128, 256] {
                        let read = count - skip;
                        let mut buffers = create_buffers(&allocator);
                        {
                            let mut dec = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                                &encoded,
                                &mut buffers,
                                i32::MIN,
                                tier,
                            )
                            .unwrap();
                            dec.reserve(read).unwrap();
                            dec.skip(skip).unwrap();
                            dec.push_slice(read).unwrap();
                        }
                        assert_eq!(
                            read_i32(&buffers, read),
                            expected[skip..],
                            "i32 bw=0 skip tier={tier:?} block={block_size} min_delta={min_delta} skip={skip}"
                        );
                    }
                }
            }

            for &min_delta in &[0i64, 1, -1, i64::MIN, i64::MAX] {
                let first_val = i64::MAX - 17;
                let mut expected = Vec::with_capacity(count);
                let mut cur = first_val;
                expected.push(cur);
                for _ in 0..count - 1 {
                    cur = cur.wrapping_add(min_delta);
                    expected.push(cur);
                }
                let encoded =
                    encode_explicit_bitwidth(first_val, min_delta, 0, &relatives, block_size, mbs);
                for &tier in &tiers {
                    let mut buffers = create_buffers(&allocator);
                    {
                        let mut dec = DeltaBinaryPackedDecoder::<i64, i64>::try_new_with_tier(
                            &encoded,
                            &mut buffers,
                            i64::MIN,
                            tier,
                        )
                        .unwrap();
                        dec.reserve(count).unwrap();
                        dec.push_slice(count).unwrap();
                    }
                    assert_eq!(
                        read_i64(&buffers, count),
                        expected,
                        "i64 bw=0 tier={tier:?} block={block_size} min_delta={min_delta}"
                    );

                    for skip in [33usize, 96, 128, 256] {
                        let read = count - skip;
                        let mut buffers = create_buffers(&allocator);
                        {
                            let mut dec = DeltaBinaryPackedDecoder::<i64, i64>::try_new_with_tier(
                                &encoded,
                                &mut buffers,
                                i64::MIN,
                                tier,
                            )
                            .unwrap();
                            dec.reserve(read).unwrap();
                            dec.skip(skip).unwrap();
                            dec.push_slice(read).unwrap();
                        }
                        assert_eq!(
                            read_i64(&buffers, read),
                            expected[skip..],
                            "i64 bw=0 skip tier={tier:?} block={block_size} min_delta={min_delta} skip={skip}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn delta_reserve_overflow_oom_and_i64_bitwidth_65_errors() {
        use crate::parquet::error::ParquetErrorReason;

        let values: Vec<i64> = (0..64).collect();
        let valid_page = encode_delta_binary_packed(&values);

        // Checked reserve overflow for both i32 and i64.
        {
            let tas = TestAllocatorState::new();
            let allocator = tas.allocator();
            let mut b32 = create_buffers(&allocator);
            let mut d32 =
                DeltaBinaryPackedDecoder::<i32, i32>::try_new(&valid_page, &mut b32, i32::MIN)
                    .unwrap();
            assert!(d32
                .reserve(usize::MAX)
                .unwrap_err()
                .to_string()
                .contains("exceeds usize limits"));

            let mut b64 = create_buffers(&allocator);
            let mut d64 =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&valid_page, &mut b64, i64::MIN)
                    .unwrap();
            assert!(d64
                .reserve(usize::MAX)
                .unwrap_err()
                .to_string()
                .contains("exceeds usize limits"));
        }

        // OOM fault injection for both i32 and i64 with zero leak.
        {
            let tas = TestAllocatorState::new();
            tas.set_mem_rss_limit(64);
            let allocator = tas.allocator();
            {
                let mut b32 = create_buffers(&allocator);
                let mut d32 =
                    DeltaBinaryPackedDecoder::<i32, i32>::try_new(&valid_page, &mut b32, i32::MIN)
                        .unwrap();
                let err32 = d32.reserve(1000).unwrap_err();
                assert!(
                    matches!(err32.reason(), ParquetErrorReason::OutOfMemory(_)),
                    "expected OutOfMemory for i32, got: {err32:?}"
                );

                let mut b64 = create_buffers(&allocator);
                let mut d64 =
                    DeltaBinaryPackedDecoder::<i64, i64>::try_new(&valid_page, &mut b64, i64::MIN)
                        .unwrap();
                let err64 = d64.reserve(1000).unwrap_err();
                assert!(
                    matches!(err64.reason(), ParquetErrorReason::OutOfMemory(_)),
                    "expected OutOfMemory for i64, got: {err64:?}"
                );
            }
            assert_eq!(tas.rss_mem_used(), 0, "OOM error path leaked memory");
        }

        // Bit width 65 (> 64) for i64 must error cleanly via both push_slice and skip.
        let mut bad65 = Vec::new();
        write_uleb128(&mut bad65, 128);
        write_uleb128(&mut bad65, 4);
        write_uleb128(&mut bad65, 100);
        write_zigzag(&mut bad65, 0);
        write_zigzag(&mut bad65, 0);
        bad65.extend_from_slice(&[65, 0, 0, 0]);
        bad65.resize(bad65.len() + 512, 0);

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        for tier in all_supported_tiers() {
            let mut b1 = create_buffers(&allocator);
            let mut d1 = DeltaBinaryPackedDecoder::<i64, i64>::try_new_with_tier(
                &bad65,
                &mut b1,
                i64::MIN,
                tier,
            )
            .unwrap();
            d1.reserve(64).unwrap();
            let err_push = d1.push_slice(64).unwrap_err();
            assert!(
                err_push.to_string().contains("65"),
                "unexpected push_slice error for width=65 tier={tier:?}: {err_push}"
            );

            let mut b2 = create_buffers(&allocator);
            let mut d2 = DeltaBinaryPackedDecoder::<i64, i64>::try_new_with_tier(
                &bad65,
                &mut b2,
                i64::MIN,
                tier,
            )
            .unwrap();
            let err_skip = d2.skip(64).unwrap_err();
            assert!(
                err_skip.to_string().contains("65"),
                "unexpected skip error for width=65 tier={tier:?}: {err_skip}"
            );
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn i32_and_i64_narrowing_widening_conversions_match_across_tiers() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let values: Vec<i64> = (0..135).map(|i| (i % 50) - 25).collect();
        let encoded = encode_delta_binary_packed(&values);

        for tier in all_supported_tiers() {
            // i32 -> i8
            let mut b8 = create_buffers(&allocator);
            {
                let mut dec = DeltaBinaryPackedDecoder::<i8, i32>::try_new_with_tier(
                    &encoded, &mut b8, 0, tier,
                )
                .unwrap();
                dec.reserve(values.len() - 10).unwrap();
                dec.skip(10).unwrap();
                dec.push_slice(values.len() - 10).unwrap();
            }
            let got8: Vec<i8> = b8.data_vec[..values.len() - 10]
                .iter()
                .map(|&b| b as i8)
                .collect();
            let exp8: Vec<i8> = values[10..].iter().map(|&v| v as i8).collect();
            assert_eq!(got8, exp8, "i8<-i32 tier={tier:?}");

            // i64 -> i16
            let mut b16 = create_buffers(&allocator);
            {
                let mut dec = DeltaBinaryPackedDecoder::<i16, i64>::try_new_with_tier(
                    &encoded, &mut b16, 0, tier,
                )
                .unwrap();
                dec.reserve(values.len() - 35).unwrap();
                dec.skip(35).unwrap();
                dec.push_slice(values.len() - 35).unwrap();
            }
            let got16: &[i16] = unsafe {
                std::slice::from_raw_parts(b16.data_vec.as_ptr().cast(), values.len() - 35)
            };
            let exp16: Vec<i16> = values[35..].iter().map(|&v| v as i16).collect();
            assert_eq!(got16, exp16.as_slice(), "i16<-i64 tier={tier:?}");
        }
    }

    #[test]
    fn simd_tiers_match_scalar_across_all_widths_and_pack_counts() {
        use crate::kernel::simd::{Isa, Tier};
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers = all_supported_tiers();
        let scalar_tier = Tier::new(Isa::Scalar).unwrap();

        // Test every i32 width 0..=32 across single, 2-pack, odd, and multi-pack miniblocks.
        for width in 0..=32u32 {
            let max_delta: u64 = if width == 0 {
                0
            } else if width == 32 {
                u32::MAX as u64
            } else {
                (1u64 << width) - 1
            };
            for &count in &[33usize, 65, 97, 129, 257] {
                let mut vals = Vec::with_capacity(count);
                let mut cur: i32 = -1_000_000_000i32.wrapping_add((width as i32) * 13_337);
                vals.push(cur);
                let min_d: i32 = if width == 0 { 7 } else { -123 };
                for i in 1..count {
                    let rel = if max_delta == 0 {
                        0u32
                    } else if i == 1 {
                        // Force exact bit-width `width` on miniblock 0.
                        max_delta as u32
                    } else {
                        ((i as u64)
                            .wrapping_mul(2_654_435_761)
                            .wrapping_add(width as u64)
                            & max_delta) as u32
                    };
                    cur = cur.wrapping_add(min_d).wrapping_add(rel as i32);
                    vals.push(cur);
                }
                // Encode i32 values with wrapping 32-bit deltas (matching Parquet INT32 spec).
                let mut encoded = Vec::new();
                write_uleb128(&mut encoded, 128);
                write_uleb128(&mut encoded, 4);
                write_uleb128(&mut encoded, count as u64);
                write_zigzag(&mut encoded, vals[0] as i64);
                let deltas: Vec<i32> = vals.windows(2).map(|w| w[1].wrapping_sub(w[0])).collect();
                for block in deltas.chunks(128) {
                    let block_min = *block.iter().min().unwrap();
                    write_zigzag(&mut encoded, block_min as i64);
                    let mut rels: Vec<u32> = block
                        .iter()
                        .map(|&d| d.wrapping_sub(block_min) as u32)
                        .collect();
                    rels.resize(128, 0);
                    let mut bws = [0u8; 4];
                    for mb in 0..4 {
                        let m = *rels[mb * 32..(mb + 1) * 32].iter().max().unwrap();
                        bws[mb] = if m == 0 {
                            0
                        } else {
                            (32 - m.leading_zeros()) as u8
                        };
                    }
                    encoded.extend_from_slice(&bws);
                    for mb in 0..4 {
                        let bw = bws[mb] as usize;
                        if bw == 0 {
                            continue;
                        }
                        let mut bit_buf: u128 = 0;
                        let mut bits = 0usize;
                        for &v in &rels[mb * 32..(mb + 1) * 32] {
                            bit_buf |= (v as u128) << bits;
                            bits += bw;
                            while bits >= 8 {
                                encoded.push((bit_buf & 0xff) as u8);
                                bit_buf >>= 8;
                                bits -= 8;
                            }
                        }
                        if bits > 0 {
                            encoded.push((bit_buf & 0xff) as u8);
                        }
                    }
                }

                let mut scalar_buf = create_buffers(&allocator);
                {
                    let mut dec = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                        &encoded,
                        &mut scalar_buf,
                        i32::MIN,
                        scalar_tier,
                    )
                    .unwrap();
                    dec.reserve(count).unwrap();
                    dec.push_slice(count).unwrap();
                }
                let expected: Vec<i32> = unsafe {
                    std::slice::from_raw_parts(scalar_buf.data_vec.as_ptr().cast::<i32>(), count)
                }
                .to_vec();
                assert_eq!(expected, vals, "scalar i32 width={width} count={count}");

                let skip_n = count - 1;
                for &tier in &tiers {
                    let mut buf = create_buffers(&allocator);
                    {
                        let mut dec = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                            &encoded,
                            &mut buf,
                            i32::MIN,
                            tier,
                        )
                        .unwrap();
                        dec.reserve(count).unwrap();
                        dec.push_slice(count).unwrap();
                    }
                    let got: &[i32] = unsafe {
                        std::slice::from_raw_parts(buf.data_vec.as_ptr().cast::<i32>(), count)
                    };
                    assert_eq!(
                        got,
                        expected.as_slice(),
                        "decode i32 width={width} count={count} tier={tier:?}"
                    );

                    // Exercise sum_i32_chunk via skip() + final push().
                    let mut sbuf = create_buffers(&allocator);
                    {
                        let mut dec = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                            &encoded,
                            &mut sbuf,
                            i32::MIN,
                            tier,
                        )
                        .unwrap();
                        dec.reserve(1).unwrap();
                        dec.skip(skip_n).unwrap();
                        dec.push().unwrap();
                    }
                    let got_last = unsafe { *sbuf.data_vec.as_ptr().cast::<i32>() };
                    assert_eq!(
                        got_last,
                        vals[count - 1],
                        "skip i32 width={width} count={count} tier={tier:?}"
                    );
                }
            }
        }

        // Test every i64 width 0..=64 across single, 2-pack, odd, and multi-pack miniblocks.
        for width in 0..=64u32 {
            let mask: u64 = if width == 0 {
                0
            } else if width == 64 {
                u64::MAX
            } else {
                (1u64 << width) - 1
            };
            for &count in &[33usize, 65, 97, 129, 257] {
                let mut vals = Vec::with_capacity(count);
                let mut cur: i64 = (width as i64).wrapping_mul(-9_876_543_210_123);
                vals.push(cur);
                let min_d: i64 = if width == 0 { -19 } else { -1024 };
                for i in 1..count {
                    let rel = if mask == 0 {
                        0u64
                    } else {
                        (i as u64)
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1_442_695_040_888_963_407)
                            & mask
                    };
                    cur = cur.wrapping_add(min_d).wrapping_add(rel as i64);
                    vals.push(cur);
                }
                let encoded = encode_delta_binary_packed(&vals);
                let skip_n = count - 1;
                for &tier in &tiers {
                    let mut buf = create_buffers(&allocator);
                    {
                        let mut dec = DeltaBinaryPackedDecoder::<i64, i64>::try_new_with_tier(
                            &encoded,
                            &mut buf,
                            i64::MIN,
                            tier,
                        )
                        .unwrap();
                        dec.reserve(count).unwrap();
                        dec.push_slice(count).unwrap();
                    }
                    let got: &[i64] = unsafe {
                        std::slice::from_raw_parts(buf.data_vec.as_ptr().cast::<i64>(), count)
                    };
                    assert_eq!(
                        got,
                        vals.as_slice(),
                        "decode i64 width={width} count={count} tier={tier:?}"
                    );

                    // Exercise sum_i64_chunk via skip() + final push().
                    let mut sbuf = create_buffers(&allocator);
                    {
                        let mut dec = DeltaBinaryPackedDecoder::<i64, i64>::try_new_with_tier(
                            &encoded,
                            &mut sbuf,
                            i64::MIN,
                            tier,
                        )
                        .unwrap();
                        dec.reserve(1).unwrap();
                        dec.skip(skip_n).unwrap();
                        dec.push().unwrap();
                    }
                    let got_last = unsafe { *sbuf.data_vec.as_ptr().cast::<i64>() };
                    assert_eq!(
                        got_last,
                        vals[count - 1],
                        "skip i64 width={width} count={count} tier={tier:?}"
                    );
                }
            }
        }
    }

    /// Encodes a sequence of `i32` values using 64-bit delta arithmetic (matching DuckDB's
    /// `PARQUET_VERSION v2` writer, which emits 33-bit relative deltas and out-of-`i32` `min_delta`
    /// when consecutive values differ by more than `i32::MAX`).
    fn encode_i32_wide_deltas(vals: &[i32]) -> Vec<u8> {
        let block_size = 128usize;
        let miniblocks_per_block = 4usize;
        let mut encoded = Vec::new();
        write_uleb128(&mut encoded, block_size as u64);
        write_uleb128(&mut encoded, miniblocks_per_block as u64);
        write_uleb128(&mut encoded, vals.len() as u64);
        write_zigzag(&mut encoded, vals[0] as i64);

        let deltas: Vec<i64> = vals.windows(2).map(|w| w[1] as i64 - w[0] as i64).collect();
        for block in deltas.chunks(block_size) {
            let min_delta = *block.iter().min().unwrap_or(&0);
            write_zigzag(&mut encoded, min_delta);
            let mut rels = vec![0u64; block_size];
            for (i, &d) in block.iter().enumerate() {
                rels[i] = (d as i128 - min_delta as i128) as u64;
            }
            let mut bws = [0u8; 4];
            for mb in 0..4 {
                let max_r = *rels[mb * 32..(mb + 1) * 32].iter().max().unwrap();
                bws[mb] = if max_r == 0 {
                    0
                } else {
                    (64 - max_r.leading_zeros()) as u8
                };
            }
            encoded.extend_from_slice(&bws);
            for (mb, &bw_u8) in bws.iter().enumerate() {
                let bw = bw_u8 as usize;
                let mut bit_buf = 0u128;
                let mut bits = 0usize;
                for &v in &rels[mb * 32..(mb + 1) * 32] {
                    bit_buf |= (v as u128) << bits;
                    bits += bw;
                    while bits >= 8 {
                        encoded.push((bit_buf & 0xff) as u8);
                        bit_buf >>= 8;
                        bits -= 8;
                    }
                }
                if bits > 0 {
                    encoded.push((bit_buf & 0xff) as u8);
                }
            }
        }
        encoded
    }

    #[test]
    fn wrapping_33bit_int32_deltas_and_converters() {
        use crate::kernel::simd::{Isa, Tier};
        use crate::parquet_read::decoders::int32::DayToMillisConverter;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers: Vec<Tier> = Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect();

        // 1. DuckDB v2 alternating +/-2_000_000_000 (min_delta = -4_000_000_000, num_bits = 33)
        //    and extreme i32::MAX / i32::MIN alternating (delta span = 2^33 - 2, num_bits = 33).
        let sequences: &[Vec<i32>] = &[
            (0..200)
                .map(|i| {
                    if i % 2 == 0 {
                        2_000_000_000
                    } else {
                        -2_000_000_000
                    }
                })
                .collect(),
            (0..150)
                .map(|i| if i % 2 == 0 { i32::MAX } else { i32::MIN })
                .collect(),
            (0..97)
                .map(|i| match i % 4 {
                    0 => i32::MAX,
                    1 => i32::MIN + 1,
                    2 => 0,
                    _ => -1_500_000_000,
                })
                .collect(),
        ];

        for vals in sequences {
            let encoded = encode_i32_wide_deltas(vals);
            for &tier in &tiers {
                // Full slice decode
                let mut buf = create_buffers(&allocator);
                let mut dec = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                    &encoded,
                    &mut buf,
                    i32::MIN,
                    tier,
                )
                .unwrap();
                dec.reserve(vals.len()).unwrap();
                dec.push_slice(vals.len()).unwrap();
                let got: Vec<i32> = buf
                    .data_vec
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|&b| i32::from_le_bytes(b))
                    .collect();
                assert_eq!(got, *vals, "33-bit slice decode tier={tier:?}");

                // Skip + push + resume
                let mut sbuf = create_buffers(&allocator);
                let mut sdec = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                    &encoded,
                    &mut sbuf,
                    i32::MIN,
                    tier,
                )
                .unwrap();
                sdec.skip(vals.len() - 1).unwrap();
                sdec.reserve(1).unwrap();
                sdec.push().unwrap();
                let got_last = i32::from_le_bytes(sbuf.data_vec[..4].try_into().unwrap());
                assert_eq!(got_last, *vals.last().unwrap(), "33-bit skip tier={tier:?}");

                // Position + resume across pack boundary (1 + 32 = 33 values)
                let mut rbuf1 = create_buffers(&allocator);
                let mut rdec1 = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                    &encoded,
                    &mut rbuf1,
                    i32::MIN,
                    tier,
                )
                .unwrap();
                rdec1.reserve(33).unwrap();
                rdec1.push_slice(33).unwrap();
                let pos = rdec1.position(33);

                let mut rbuf2 = create_buffers(&allocator);
                let mut rdec2 = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                    &encoded,
                    &mut rbuf2,
                    i32::MIN,
                    tier,
                )
                .unwrap();
                rdec2.resume(pos).unwrap();
                let rest = vals.len() - 33;
                rdec2.reserve(rest).unwrap();
                rdec2.push_slice(rest).unwrap();
                let got_rest: Vec<i32> = rbuf2
                    .data_vec
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|&b| i32::from_le_bytes(b))
                    .collect();
                assert_eq!(got_rest, vals[33..], "33-bit resume tier={tier:?}");
            }
        }

        // 2. DayToMillisConverter DATE + Decimal8/16/32 through DeltaBinaryPackedDecoder
        let days: Vec<i32> = (-20..80).map(|d| d * 365 + 18262).collect();
        let encoded_days = encode_i32_wide_deltas(&days);
        let mut dbuf = create_buffers(&allocator);
        let mut ddec = DeltaBinaryPackedDecoder::<i64, i32, DayToMillisConverter>::try_new_with(
            &encoded_days,
            &mut dbuf,
            i64::MIN,
            DayToMillisConverter::new(),
        )
        .unwrap();
        ddec.reserve(days.len()).unwrap();
        ddec.push_slice(days.len()).unwrap();
        let got_ms: Vec<i64> = dbuf
            .data_vec
            .as_chunks::<8>()
            .0
            .iter()
            .map(|&b| i64::from_le_bytes(b))
            .collect();
        let exp_ms: Vec<i64> = days.iter().map(|&d| (d as i64) * 86_400_000).collect();
        assert_eq!(got_ms, exp_ms);

        // 3. num_bits == 34 for i32 MUST still error cleanly.
        let mut bad34 = Vec::new();
        write_uleb128(&mut bad34, 128);
        write_uleb128(&mut bad34, 4);
        write_uleb128(&mut bad34, 33);
        write_zigzag(&mut bad34, 0);
        write_zigzag(&mut bad34, 0);
        bad34.extend_from_slice(&[34, 0, 0, 0]);
        bad34.extend_from_slice(&[0u8; 32 * 34 / 8]);
        let mut bad_buf = create_buffers(&allocator);
        let mut bad_dec =
            DeltaBinaryPackedDecoder::<i32, i32>::try_new(&bad34, &mut bad_buf, i32::MIN).unwrap();
        bad_dec.reserve(33).unwrap();
        assert!(
            bad_dec.push_slice(33).is_err(),
            "num_bits=34 must be rejected for i32"
        );
    }

    #[test]
    fn delta_push_sparse_errors_rollback_zero_values_and_narrow_types() {
        use crate::parquet_read::column_sink::{SparseRows, Values};

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let vals: Vec<i64> = (10..50).collect();
        let encoded = encode_delta_binary_packed(&vals);

        // 1. Error: rows.len < rows.values
        {
            let mut buf = create_buffers(&allocator);
            let mut dec =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&encoded, &mut buf, i64::MIN)
                    .unwrap();
            dec.reserve(4).unwrap();
            let bits = [0xFFu8];
            let err = dec.push_sparse(
                SparseRows { bits: &bits, offset: 0, len: 3, values: 4 },
                Values::Next(4),
            );
            assert!(err.is_err());
            assert_eq!(dec.buffers_offset, 0);
        }

        // 2. Error: values.count() != rows.values
        {
            let mut buf = create_buffers(&allocator);
            let mut dec =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&encoded, &mut buf, i64::MIN)
                    .unwrap();
            dec.reserve(8).unwrap();
            let bits = [0b0101_0101u8];
            let err = dec.push_sparse(
                SparseRows { bits: &bits, offset: 0, len: 8, values: 4 },
                Values::Next(3),
            );
            assert!(err.is_err());
            assert_eq!(dec.buffers_offset, 0);
        }

        // 3. Error rollback: truncated multi-block page restores buffers_offset
        {
            let multi_vals: Vec<i64> = (0..200).map(|i| i * i).collect();
            let multi_encoded = encode_delta_binary_packed(&multi_vals);
            let truncated = &multi_encoded[..multi_encoded.len() - 2];
            let mut buf = create_buffers(&allocator);
            let mut dec =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(truncated, &mut buf, i64::MIN)
                    .unwrap();
            dec.reserve(multi_vals.len()).unwrap();
            dec.push().unwrap(); // buffers_offset = 1
            let saved = dec.buffers_offset;
            assert_eq!(saved, 1);
            let remaining = multi_vals.len() - 1;
            let bits = vec![0xFFu8; remaining.div_ceil(8)];
            let err = dec.push_sparse(
                SparseRows {
                    bits: &bits,
                    offset: 0,
                    len: remaining,
                    values: remaining,
                },
                Values::Next(remaining),
            );
            assert!(err.is_err());
            assert_eq!(
                dec.buffers_offset, saved,
                "buffers_offset must roll back on push_sparse decode error"
            );
        }

        // 4. All-NULL sparse chunk (rows.values == 0) short-circuits without touching value stream
        {
            let mut buf = create_buffers(&allocator);
            // Empty page (0 values) — would error if push_sparse tried to read any value.
            let empty_page = encode_delta_binary_packed(&[]);
            let mut dec =
                DeltaBinaryPackedDecoder::<i64, i64>::try_new(&empty_page, &mut buf, i64::MIN)
                    .unwrap();
            dec.reserve(10).unwrap();
            let bits = [0u8; 2];
            dec.push_sparse(
                SparseRows { bits: &bits, offset: 0, len: 10, values: 0 },
                Values::Next(0),
            )
            .unwrap();
            assert_eq!(dec.buffers_offset, 10);
            let out: &[i64] =
                unsafe { std::slice::from_raw_parts(buf.data_vec.as_ptr().cast(), 10) };
            assert_eq!(out, &[i64::MIN; 10]);
        }

        // 5. Narrow types i8 and i16 (can_spread == false) still decode cleanly via push_sparse
        {
            let narrow_vals: Vec<i64> = vec![1, 2, 3, 4, 5, 6];
            let enc = encode_delta_binary_packed(&narrow_vals);
            // Mask: 10 rows, bits set at 0, 2, 3, 5, 8, 9 (6 values)
            let bits = [0b0010_1101u8, 0b0000_0011u8];

            const { assert!(!<DeltaBinaryPackedDecoder<'_, i8, i32> as Pushable>::SPREADS) };
            let mut buf8 = create_buffers(&allocator);
            let mut dec8 =
                DeltaBinaryPackedDecoder::<i8, i32>::try_new(&enc, &mut buf8, -1i8).unwrap();
            dec8.reserve(10).unwrap();
            dec8.push_sparse(
                SparseRows { bits: &bits, offset: 0, len: 10, values: 6 },
                Values::Next(6),
            )
            .unwrap();
            let out8: &[i8] =
                unsafe { std::slice::from_raw_parts(buf8.data_vec.as_ptr().cast(), 10) };
            assert_eq!(out8, &[1, -1, 2, 3, -1, 4, -1, -1, 5, 6]);

            const { assert!(!<DeltaBinaryPackedDecoder<'_, i16, i32> as Pushable>::SPREADS) };
            let mut buf16 = create_buffers(&allocator);
            let mut dec16 =
                DeltaBinaryPackedDecoder::<i16, i32>::try_new(&enc, &mut buf16, -1i16).unwrap();
            dec16.reserve(10).unwrap();
            dec16
                .push_sparse(
                    SparseRows { bits: &bits, offset: 0, len: 10, values: 6 },
                    Values::Next(6),
                )
                .unwrap();
            let out16: &[i16] =
                unsafe { std::slice::from_raw_parts(buf16.data_vec.as_ptr().cast(), 10) };
            assert_eq!(out16, &[1, -1, 2, 3, -1, 4, -1, -1, 5, 6]);
        }
    }

    #[test]
    fn direct_32_and_64_bit_delta_and_batched_conversion_match_across_tiers() {
        use crate::kernel::simd::{Isa, Tier};
        use crate::parquet_read::decoders::int32::DayToMillisConverter;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers: Vec<Tier> = Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect();

        // Exact 32-bit deltas: alternating near 0 and +2_000_000_000 yields deltas in
        // [-2e9, +2e9] (span ~4e9 -> bit_width == 32), valid in both i32 and i64.
        let mut i32_vals = Vec::with_capacity(140);
        i32_vals.push(0i64);
        for i in 1..140usize {
            let v: i64 = if i % 2 == 0 {
                i as i64
            } else {
                2_000_000_000 + i as i64
            };
            i32_vals.push(v);
        }
        let enc32 = encode_delta_binary_packed(&i32_vals);

        // Exact 64-bit deltas: alternating between -2^61 and +2^61 yields deltas +/- 2^62
        // (span 2^63 -> bit_width == 64) with zero signed i64 overflow.
        let mut i64_vals = Vec::with_capacity(140);
        i64_vals.push(0i64);
        for i in 1..140usize {
            let v: i64 = if i % 2 == 0 {
                (1i64 << 61) + i as i64
            } else {
                -(1i64 << 61) - i as i64
            };
            i64_vals.push(v);
        }
        let enc64 = encode_delta_binary_packed(&i64_vals);

        // Large converted stream (> 32 packs = 1024 values) to test multi-batch push_packs_converted.
        let date_days: Vec<i64> = (0..1200i64).map(|i| 10_000 + i * 3 - (i % 7)).collect();
        let enc_dates = encode_delta_binary_packed(&date_days);

        for tier in tiers {
            // 1. i32 decode & skip (exercises 32-bit fast path)
            let mut buf32 = create_buffers(&allocator);
            let mut dec32 = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                &enc32, &mut buf32, 0, tier,
            )
            .unwrap();
            dec32.reserve(i32_vals.len()).unwrap();
            dec32.push_slice(i32_vals.len()).unwrap();
            let got32: &[i32] = unsafe {
                std::slice::from_raw_parts(buf32.data_vec.as_ptr().cast(), i32_vals.len())
            };
            let exp32: Vec<i32> = i32_vals.iter().map(|&v| v as i32).collect();
            assert_eq!(got32, exp32.as_slice(), "32-bit i32 decode tier={tier:?}");

            let mut buf32_skip = create_buffers(&allocator);
            let mut dec32_skip = DeltaBinaryPackedDecoder::<i32, i32>::try_new_with_tier(
                &enc32,
                &mut buf32_skip,
                0,
                tier,
            )
            .unwrap();
            dec32_skip.reserve(40).unwrap();
            dec32_skip.skip(100).unwrap();
            dec32_skip.push_slice(40).unwrap();
            let got32_skip: &[i32] =
                unsafe { std::slice::from_raw_parts(buf32_skip.data_vec.as_ptr().cast(), 40) };
            assert_eq!(got32_skip, &exp32[100..], "32-bit i32 skip tier={tier:?}");

            // 2. i64 decode & skip (exercises 64-bit fast path)
            let mut buf64 = create_buffers(&allocator);
            let mut dec64 = DeltaBinaryPackedDecoder::<i64, i64>::try_new_with_tier(
                &enc64, &mut buf64, 0, tier,
            )
            .unwrap();
            dec64.reserve(i64_vals.len()).unwrap();
            dec64.push_slice(i64_vals.len()).unwrap();
            let got64: &[i64] = unsafe {
                std::slice::from_raw_parts(buf64.data_vec.as_ptr().cast(), i64_vals.len())
            };
            assert_eq!(
                got64,
                i64_vals.as_slice(),
                "64-bit i64 decode tier={tier:?}"
            );

            let mut buf64_skip = create_buffers(&allocator);
            let mut dec64_skip = DeltaBinaryPackedDecoder::<i64, i64>::try_new_with_tier(
                &enc64,
                &mut buf64_skip,
                0,
                tier,
            )
            .unwrap();
            dec64_skip.reserve(40).unwrap();
            dec64_skip.skip(100).unwrap();
            dec64_skip.push_slice(40).unwrap();
            let got64_skip: &[i64] =
                unsafe { std::slice::from_raw_parts(buf64_skip.data_vec.as_ptr().cast(), 40) };
            assert_eq!(
                got64_skip,
                &i64_vals[100..],
                "64-bit i64 skip tier={tier:?}"
            );

            // 3. Multi-batch converted decode (> 1024 values)
            let mut buf_dates = create_buffers(&allocator);
            let mut dec_dates =
                DeltaBinaryPackedDecoder::<i64, i32, DayToMillisConverter>::try_new_with_converter_and_tier(
                    &enc_dates,
                    &mut buf_dates,
                    i64::MIN,
                    DayToMillisConverter::new(),
                    tier,
                )
                .unwrap();
            dec_dates.reserve(date_days.len()).unwrap();
            dec_dates.push_slice(date_days.len()).unwrap();
            let got_dates: &[i64] = unsafe {
                std::slice::from_raw_parts(buf_dates.data_vec.as_ptr().cast(), date_days.len())
            };
            let exp_dates: Vec<i64> = date_days.iter().map(|&d| d * 86_400_000).collect();
            assert_eq!(got_dates, exp_dates.as_slice(), "converted tier={tier:?}");
        }
    }
}
