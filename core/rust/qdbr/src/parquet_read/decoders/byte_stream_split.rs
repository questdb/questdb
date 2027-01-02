//! Decoder for Parquet `BYTE_STREAM_SPLIT` encoded floating-point (`FLOAT`, `DOUBLE`) values.
//!
//! `BYTE_STREAM_SPLIT` stores `N` little-endian `K`-byte values as `K` contiguous byte streams
//! of `N` bytes each (stream `b` holds byte `b` of every value). This decoder interleaves 16
//! values per SIMD step on NEON, AVX2, and AVX-512 when decoding identity `f32`/`f64` pages, and
//! supports arbitrary `Converter<T, U>` type conversions, sparse filtered reads (`SPREADS`),
//! skipping, and multi-window `position`/`resume`.

use std::any::TypeId;
use std::mem::size_of;
use std::ptr;
use std::simd::{u16x16, u16x32, u16x8, u32x16, u32x4, u32x8, u8x16, u8x32, u8x64, ToBytes};

use num_traits::AsPrimitive;

use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::column_sink::{Pushable, SparseRows, Values};
use crate::parquet_read::decode::make_room;
use crate::parquet_read::decoders::spread::{can_spread, spread};
use crate::parquet_read::decoders::{Converter, PrimitiveConverter};
use crate::parquet_read::page::ValuePosition;
use crate::parquet_read::ColumnChunkBuffers;

mod sealed {
    pub trait Sealed {}
    impl Sealed for f32 {}
    impl Sealed for f64 {}
}

/// Sealed marker trait for fixed-width types decoded by [`ByteStreamSplitDecoder`] (`f32`, `f64`).
pub trait SplitElement: sealed::Sealed + Copy + 'static {
    const WIDTH: usize = size_of::<Self>();

    /// Reconstructs one value at `index` from `total` split streams starting at `streams`.
    ///
    /// # Safety
    /// `streams` points to at least `Self::WIDTH * total` readable bytes and `index < total`.
    unsafe fn read_at(streams: *const u8, total: usize, index: usize) -> Self;
}

impl SplitElement for f32 {
    #[inline(always)]
    unsafe fn read_at(streams: *const u8, total: usize, index: usize) -> Self {
        // SAFETY: forwarded to caller; all 4 byte stream offsets lie within `4 * total`.
        let bytes = unsafe {
            [
                *streams.add(index),
                *streams.add(total + index),
                *streams.add(2 * total + index),
                *streams.add(3 * total + index),
            ]
        };
        f32::from_le_bytes(bytes)
    }
}

impl SplitElement for f64 {
    #[inline(always)]
    unsafe fn read_at(streams: *const u8, total: usize, index: usize) -> Self {
        // SAFETY: forwarded to caller; all 8 byte stream offsets lie within `8 * total`.
        let bytes = unsafe {
            [
                *streams.add(index),
                *streams.add(total + index),
                *streams.add(2 * total + index),
                *streams.add(3 * total + index),
                *streams.add(4 * total + index),
                *streams.add(5 * total + index),
                *streams.add(6 * total + index),
                *streams.add(7 * total + index),
            ]
        };
        f64::from_le_bytes(bytes)
    }
}

/// Decoder for Parquet `BYTE_STREAM_SPLIT` primitive pages (`FLOAT` and `DOUBLE`).
pub struct ByteStreamSplitDecoder<'a, T, U = T, V = PrimitiveConverter<T, U>>
where
    T: SplitElement,
    U: Copy + 'static,
    V: Converter<T, U>,
{
    streams: *const u8,
    total_values: usize,
    offset: usize,
    buffers: &'a mut ColumnChunkBuffers,
    buffers_ptr: *mut U,
    buffers_offset: usize,
    null_value: U,
    converter: V,
    tier: Tier,
    _marker: std::marker::PhantomData<T>,
}

impl<'a, T, U, V> ByteStreamSplitDecoder<'a, T, U, V>
where
    T: SplitElement,
    U: Copy + 'static,
    V: Converter<T, U>,
{
    pub fn try_new_with(
        values: &'a [u8],
        buffers: &'a mut ColumnChunkBuffers,
        null_value: U,
        converter: V,
    ) -> ParquetResult<Self> {
        Self::try_new_with_tier(values, buffers, null_value, converter, Tier::detect())
    }

    pub(crate) fn try_new_with_tier(
        values: &'a [u8],
        buffers: &'a mut ColumnChunkBuffers,
        null_value: U,
        converter: V,
        tier: Tier,
    ) -> ParquetResult<Self> {
        let width = size_of::<T>();
        if !values.len().is_multiple_of(width) {
            return Err(fmt_err!(
                Layout,
                "BYTE_STREAM_SPLIT buffer length {} is not a multiple of element width {}",
                values.len(),
                width
            ));
        }
        let existing = buffers.data_vec.len();
        if !existing.is_multiple_of(size_of::<U>()) {
            return Err(fmt_err!(
                Layout,
                "column buffer length {} is not aligned to element width {}",
                existing,
                size_of::<U>()
            ));
        }
        Ok(Self {
            streams: values.as_ptr(),
            total_values: values.len() / width,
            offset: 0,
            buffers_ptr: buffers.data_vec.as_mut_ptr().cast(),
            buffers_offset: existing / size_of::<U>(),
            buffers,
            null_value,
            converter,
            tier,
            _marker: std::marker::PhantomData,
        })
    }

    #[inline(always)]
    fn check_available(&self, count: usize) -> ParquetResult<()> {
        let end = self.offset.checked_add(count).ok_or_else(|| {
            fmt_err!(
                Layout,
                "BYTE_STREAM_SPLIT offset overflow: {} + {}",
                self.offset,
                count
            )
        })?;
        if end > self.total_values {
            return Err(fmt_err!(
                Layout,
                "not enough BYTE_STREAM_SPLIT values: need {}, have {}",
                end,
                self.total_values
            ));
        }
        Ok(())
    }
}

impl<'a, T, U> ByteStreamSplitDecoder<'a, T, U, PrimitiveConverter<T, U>>
where
    T: SplitElement + AsPrimitive<U>,
    U: Copy + 'static,
{
    pub fn try_new(
        values: &'a [u8],
        buffers: &'a mut ColumnChunkBuffers,
        null_value: U,
    ) -> ParquetResult<Self> {
        Self::try_new_with(
            values,
            buffers,
            null_value,
            PrimitiveConverter::<T, U>::new(),
        )
    }
}

/// Total vector register file size of AVX-512 (`32 * 64` bytes), matching `kernel::simd::avx512`.
const AVX512_REGISTER_BYTES: usize = 32 * 64;
/// Total vector register file size of AVX2 (`16 * 32` bytes), matching `kernel::simd::avx2`.
const AVX2_REGISTER_BYTES: usize = 16 * 32;

/// Full-width SIMD 4-stream byte interleaver (`f32`):
/// - AVX-512: 64 values (256 bytes) per step in 512-bit ZMM registers
/// - AVX2: 32 values (128 bytes) per step in 256-bit YMM registers
/// - NEON / SSE2 / tail: 16 values (64 bytes) per step in 128-bit registers
macro_rules! interleave4_step {
    ($streams:expr, $total:expr, $offset:expr, $end:expr, $dst:expr, $u8v:ty, $u16v:ty, $n:literal) => {
        while $offset + $n <= $end {
            // SAFETY: `$offset + $n <= $end <= $total`, and `$dst` has room for `$n * 4` bytes.
            unsafe {
                let s0 =
                    <$u8v>::from_array($streams.add($offset).cast::<[u8; $n]>().read_unaligned());
                let s1 = <$u8v>::from_array(
                    $streams
                        .add($total + $offset)
                        .cast::<[u8; $n]>()
                        .read_unaligned(),
                );
                let s2 = <$u8v>::from_array(
                    $streams
                        .add(2 * $total + $offset)
                        .cast::<[u8; $n]>()
                        .read_unaligned(),
                );
                let s3 = <$u8v>::from_array(
                    $streams
                        .add(3 * $total + $offset)
                        .cast::<[u8; $n]>()
                        .read_unaligned(),
                );
                let (p01_lo, p01_hi) = s0.interleave(s1);
                let (p23_lo, p23_hi) = s2.interleave(s3);
                let (w0, w1) =
                    <$u16v>::from_le_bytes(p01_lo).interleave(<$u16v>::from_le_bytes(p23_lo));
                let (w2, w3) =
                    <$u16v>::from_le_bytes(p01_hi).interleave(<$u16v>::from_le_bytes(p23_hi));
                $dst.cast::<[u8; $n]>()
                    .write_unaligned(w0.to_le_bytes().to_array());
                $dst.add($n)
                    .cast::<[u8; $n]>()
                    .write_unaligned(w1.to_le_bytes().to_array());
                $dst.add(2 * $n)
                    .cast::<[u8; $n]>()
                    .write_unaligned(w2.to_le_bytes().to_array());
                $dst.add(3 * $n)
                    .cast::<[u8; $n]>()
                    .write_unaligned(w3.to_le_bytes().to_array());
                $dst = $dst.add(4 * $n);
            }
            $offset += $n;
        }
    };
}

/// Full-width SIMD 8-stream byte interleaver (`f64`):
/// - AVX-512: 64 values (512 bytes) per step in 512-bit ZMM registers
/// - AVX2: 32 values (256 bytes) per step in 256-bit YMM registers
/// - NEON / SSE2 / tail: 16 values (128 bytes) per step in 128-bit registers
macro_rules! interleave8_step {
    ($streams:expr, $total:expr, $offset:expr, $end:expr, $dst:expr, $u8v:ty, $u16v:ty, $u32v:ty, $n:literal) => {
        while $offset + $n <= $end {
            // SAFETY: `$offset + $n <= $end <= $total`, and `$dst` has room for `$n * 8` bytes.
            unsafe {
                let s0 =
                    <$u8v>::from_array($streams.add($offset).cast::<[u8; $n]>().read_unaligned());
                let s1 = <$u8v>::from_array(
                    $streams
                        .add($total + $offset)
                        .cast::<[u8; $n]>()
                        .read_unaligned(),
                );
                let s2 = <$u8v>::from_array(
                    $streams
                        .add(2 * $total + $offset)
                        .cast::<[u8; $n]>()
                        .read_unaligned(),
                );
                let s3 = <$u8v>::from_array(
                    $streams
                        .add(3 * $total + $offset)
                        .cast::<[u8; $n]>()
                        .read_unaligned(),
                );
                let s4 = <$u8v>::from_array(
                    $streams
                        .add(4 * $total + $offset)
                        .cast::<[u8; $n]>()
                        .read_unaligned(),
                );
                let s5 = <$u8v>::from_array(
                    $streams
                        .add(5 * $total + $offset)
                        .cast::<[u8; $n]>()
                        .read_unaligned(),
                );
                let s6 = <$u8v>::from_array(
                    $streams
                        .add(6 * $total + $offset)
                        .cast::<[u8; $n]>()
                        .read_unaligned(),
                );
                let s7 = <$u8v>::from_array(
                    $streams
                        .add(7 * $total + $offset)
                        .cast::<[u8; $n]>()
                        .read_unaligned(),
                );

                let (p01_l, p01_h) = s0.interleave(s1);
                let (p23_l, p23_h) = s2.interleave(s3);
                let (p45_l, p45_h) = s4.interleave(s5);
                let (p67_l, p67_h) = s6.interleave(s7);

                let (q03_0, q03_1) =
                    <$u16v>::from_le_bytes(p01_l).interleave(<$u16v>::from_le_bytes(p23_l));
                let (q03_2, q03_3) =
                    <$u16v>::from_le_bytes(p01_h).interleave(<$u16v>::from_le_bytes(p23_h));
                let (q47_0, q47_1) =
                    <$u16v>::from_le_bytes(p45_l).interleave(<$u16v>::from_le_bytes(p67_l));
                let (q47_2, q47_3) =
                    <$u16v>::from_le_bytes(p45_h).interleave(<$u16v>::from_le_bytes(p67_h));

                let (d0, d1) = <$u32v>::from_le_bytes(q03_0.to_le_bytes())
                    .interleave(<$u32v>::from_le_bytes(q47_0.to_le_bytes()));
                let (d2, d3) = <$u32v>::from_le_bytes(q03_1.to_le_bytes())
                    .interleave(<$u32v>::from_le_bytes(q47_1.to_le_bytes()));
                let (d4, d5) = <$u32v>::from_le_bytes(q03_2.to_le_bytes())
                    .interleave(<$u32v>::from_le_bytes(q47_2.to_le_bytes()));
                let (d6, d7) = <$u32v>::from_le_bytes(q03_3.to_le_bytes())
                    .interleave(<$u32v>::from_le_bytes(q47_3.to_le_bytes()));

                for (i, d) in [d0, d1, d2, d3, d4, d5, d6, d7].into_iter().enumerate() {
                    $dst.add(i * $n)
                        .cast::<[u8; $n]>()
                        .write_unaligned(d.to_le_bytes().to_array());
                }
                $dst = $dst.add(8 * $n);
            }
            $offset += $n;
        }
    };
}

struct Interleave4 {
    streams: *const u8,
    total: usize,
    offset: usize,
    count: usize,
    dst: *mut u8,
}

impl SimdTask for Interleave4 {
    type Output = ();

    #[inline(always)]
    fn run<S: Isa>(self, _: S) {
        let Self { streams, total, mut offset, count, mut dst } = self;
        let end = offset + count;
        if S::REGISTER_BYTES >= AVX512_REGISTER_BYTES {
            interleave4_step!(streams, total, offset, end, dst, u8x64, u16x32, 64);
        } else if cfg!(target_arch = "x86_64") && S::REGISTER_BYTES >= AVX2_REGISTER_BYTES {
            interleave4_step!(streams, total, offset, end, dst, u8x32, u16x16, 32);
        }
        interleave4_step!(streams, total, offset, end, dst, u8x16, u16x8, 16);
        while offset < end {
            // SAFETY: `offset < end <= total` and `dst` has room for remaining bytes.
            unsafe {
                let bytes = [
                    *streams.add(offset),
                    *streams.add(total + offset),
                    *streams.add(2 * total + offset),
                    *streams.add(3 * total + offset),
                ];
                dst.cast::<[u8; 4]>().write_unaligned(bytes);
                dst = dst.add(4);
            }
            offset += 1;
        }
    }
}

struct Interleave8 {
    streams: *const u8,
    total: usize,
    offset: usize,
    count: usize,
    dst: *mut u8,
}

impl SimdTask for Interleave8 {
    type Output = ();

    #[inline(always)]
    fn run<S: Isa>(self, _: S) {
        let Self { streams, total, mut offset, count, mut dst } = self;
        let end = offset + count;
        if S::REGISTER_BYTES >= AVX512_REGISTER_BYTES {
            interleave8_step!(streams, total, offset, end, dst, u8x64, u16x32, u32x16, 64);
        } else if cfg!(target_arch = "x86_64") && S::REGISTER_BYTES >= AVX2_REGISTER_BYTES {
            interleave8_step!(streams, total, offset, end, dst, u8x32, u16x16, u32x8, 32);
        }
        interleave8_step!(streams, total, offset, end, dst, u8x16, u16x8, u32x4, 16);
        while offset < end {
            // SAFETY: `offset < end <= total` and `dst` has room for remaining bytes.
            unsafe {
                let bytes = [
                    *streams.add(offset),
                    *streams.add(total + offset),
                    *streams.add(2 * total + offset),
                    *streams.add(3 * total + offset),
                    *streams.add(4 * total + offset),
                    *streams.add(5 * total + offset),
                    *streams.add(6 * total + offset),
                    *streams.add(7 * total + offset),
                ];
                dst.cast::<[u8; 8]>().write_unaligned(bytes);
                dst = dst.add(8);
            }
            offset += 1;
        }
    }
}

/// Numbers of sparse values inspected together for contiguous runs.
const NUMBERS: usize = 64;

impl<T, U, V> Pushable for ByteStreamSplitDecoder<'_, T, U, V>
where
    T: SplitElement,
    U: Copy + 'static,
    V: Converter<T, U>,
{
    const SPREADS: bool = can_spread::<U>();

    #[inline]
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        let needed = self
            .buffers_offset
            .checked_add(count)
            .and_then(|n| n.checked_mul(size_of::<U>()))
            .ok_or_else(|| fmt_err!(Layout, "requested reserve size exceeds usize limits"))?;
        if self.buffers.data_vec.len() < needed {
            let additional = needed - self.buffers.data_vec.len();
            make_room(&mut self.buffers.data_vec, additional, 1)?;
            // SAFETY: `needed <= capacity` after reserve; values are written before read.
            unsafe {
                self.buffers.data_vec.set_len(needed);
            }
        }
        self.buffers_ptr = self.buffers.data_vec.as_mut_ptr().cast();
        Ok(())
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        self.check_available(1)?;
        // SAFETY: `offset < total_values` and `reserve` ensured destination capacity.
        unsafe {
            let val = T::read_at(self.streams, self.total_values, self.offset);
            ptr::write_unaligned(
                self.buffers_ptr.add(self.buffers_offset),
                self.converter.convert(val),
            );
        }
        self.offset += 1;
        self.buffers_offset += 1;
        Ok(())
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        // SAFETY: `reserve` ensured destination capacity.
        unsafe {
            ptr::write_unaligned(self.buffers_ptr.add(self.buffers_offset), self.null_value);
        }
        self.buffers_offset += 1;
        Ok(())
    }

    #[inline]
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        // SAFETY: `reserve` ensured destination capacity for `count` elements.
        let mut dst = unsafe { self.buffers_ptr.add(self.buffers_offset) };
        for _ in 0..count {
            // SAFETY: within reserved region.
            unsafe {
                ptr::write_unaligned(dst, self.null_value);
                dst = dst.add(1);
            }
        }
        self.buffers_offset += count;
        Ok(())
    }

    #[inline]
    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        if count == 0 {
            return Ok(());
        }
        self.check_available(count)?;
        if V::IDENTITY && TypeId::of::<T>() == TypeId::of::<U>() {
            // SAFETY: `reserve` ensured capacity for `count` elements of width `size_of::<T>()`.
            let dst = unsafe { self.buffers_ptr.add(self.buffers_offset).cast::<u8>() };
            match size_of::<T>() {
                4 => dispatch(
                    self.tier,
                    Interleave4 {
                        streams: self.streams,
                        total: self.total_values,
                        offset: self.offset,
                        count,
                        dst,
                    },
                ),
                8 => dispatch(
                    self.tier,
                    Interleave8 {
                        streams: self.streams,
                        total: self.total_values,
                        offset: self.offset,
                        count,
                        dst,
                    },
                ),
                width => {
                    return Err(fmt_err!(
                        Layout,
                        "unsupported BYTE_STREAM_SPLIT element width {}",
                        width
                    ));
                }
            }
            self.offset += count;
            self.buffers_offset += count;
            return Ok(());
        }
        // Conversion path: decode and convert each value.
        // SAFETY: `offset + count <= total_values` and `reserve` ensured capacity.
        let dst = unsafe { self.buffers_ptr.add(self.buffers_offset) };
        for i in 0..count {
            // SAFETY: `self.offset + i < total_values` and `i < count`.
            unsafe {
                let val = T::read_at(self.streams, self.total_values, self.offset + i);
                ptr::write_unaligned(dst.add(i), self.converter.convert(val));
            }
        }
        self.offset += count;
        self.buffers_offset += count;
        Ok(())
    }

    fn push_values(&mut self, values: Values<'_>) -> ParquetResult<()> {
        let (numbers, next) = match values {
            Values::Next(count) => return self.push_slice(count),
            Values::Numbers { numbers, next } => (numbers, next),
        };
        let Some(&last) = numbers.last() else {
            return Ok(());
        };
        let first = self.offset;
        let span = last
            .checked_sub(next)
            .and_then(|d| usize::try_from(d).ok())
            .and_then(|d| d.checked_add(1))
            .ok_or_else(|| fmt_err!(Layout, "BYTE_STREAM_SPLIT value index out of range"))?;
        let end = first
            .checked_add(span)
            .ok_or_else(|| fmt_err!(Layout, "BYTE_STREAM_SPLIT value index overflow"))?;
        if end > self.total_values {
            return Err(fmt_err!(
                Layout,
                "not enough BYTE_STREAM_SPLIT values: {} of {} needed",
                end,
                self.total_values
            ));
        }
        // Pre-validate every index against `next..=last` before mutating decoder state or buffers.
        for &number in numbers {
            if number < next || number > last {
                return Err(fmt_err!(
                    Layout,
                    "BYTE_STREAM_SPLIT value index {} outside [{}, {}]",
                    number,
                    next,
                    last
                ));
            }
        }
        for numbers in numbers.chunks(NUMBERS) {
            let chunk_first = numbers[0];
            let chunk_last = numbers[numbers.len() - 1];
            let start = first + (chunk_first - next) as usize;
            let is_contiguous = chunk_last
                .checked_sub(chunk_first)
                .is_some_and(|d| d == numbers.len() as i64 - 1)
                && numbers.windows(2).all(|w| w[1] == w[0] + 1);
            if is_contiguous {
                self.offset = start;
                self.push_slice(numbers.len())?;
                continue;
            }
            // SAFETY: every `number` was validated in `next..=last`, so `first + (number - next)`
            // lies strictly below `end <= total_values`, and `reserve` ensured room in `buffers_ptr`.
            unsafe {
                let out = self.buffers_ptr.add(self.buffers_offset);
                for (i, &number) in numbers.iter().enumerate() {
                    let idx = first + (number - next) as usize;
                    let raw = T::read_at(self.streams, self.total_values, idx);
                    ptr::write_unaligned(out.add(i), self.converter.convert(raw));
                }
            }
            self.buffers_offset += numbers.len();
        }
        self.offset = end;
        Ok(())
    }

    #[inline]
    fn push_sparse(&mut self, rows: SparseRows<'_>, values: Values<'_>) -> ParquetResult<()> {
        let pad = rows.len.checked_sub(rows.values).ok_or_else(|| {
            fmt_err!(
                Layout,
                "BYTE_STREAM_SPLIT sparse rows {} fewer than values {}",
                rows.len,
                rows.values
            )
        })?;
        let saved_buf_offset = self.buffers_offset;
        let saved_offset = self.offset;
        let tail_offset = saved_buf_offset
            .checked_add(pad)
            .ok_or_else(|| fmt_err!(Layout, "BYTE_STREAM_SPLIT buffer offset overflow"))?;
        self.buffers_offset = tail_offset;
        if let Err(err) = self.push_values(values) {
            self.buffers_offset = saved_buf_offset;
            self.offset = saved_offset;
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
    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.check_available(count)?;
        self.offset += count;
        Ok(())
    }

    #[inline]
    fn position(&self, _read: usize) -> ValuePosition {
        ValuePosition { values: self.offset, ..ValuePosition::default() }
    }

    #[inline]
    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        if at.values > self.total_values {
            return Err(fmt_err!(
                Layout,
                "BYTE_STREAM_SPLIT resume position {} exceeds page value count {}",
                at.values,
                self.total_values
            ));
        }
        self.offset = at.values;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::parquet_read::decoders::FloatToIntRangeCheckConverter;

    fn encode_bss_f32(vals: &[f32]) -> Vec<u8> {
        let n = vals.len();
        let mut out = vec![0u8; n * 4];
        for (i, &v) in vals.iter().enumerate() {
            let b = v.to_le_bytes();
            for byte in 0..4 {
                out[byte * n + i] = b[byte];
            }
        }
        out
    }

    fn encode_bss_f64(vals: &[f64]) -> Vec<u8> {
        let n = vals.len();
        let mut out = vec![0u8; n * 8];
        for (i, &v) in vals.iter().enumerate() {
            let b = v.to_le_bytes();
            for byte in 0..8 {
                out[byte * n + i] = b[byte];
            }
        }
        out
    }

    #[test]
    fn byte_stream_split_f32_special_values_and_tails() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let specials = [
            0.0f32,
            -0.0,
            1.0,
            -1.0,
            f32::MIN_POSITIVE,
            f32::MAX,
            f32::MIN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::NAN,
            f32::from_bits(0x7FC0_1234),
            f32::from_bits(0x0000_0001),
            std::f32::consts::PI,
            -std::f32::consts::E,
        ];
        for tier in crate::kernel::simd::Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
        {
            for count in [
                0usize, 1, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 100, 128, 131,
            ] {
                let vals: Vec<f32> = (0..count)
                    .map(|i| {
                        if i < specials.len() {
                            specials[i]
                        } else {
                            (i as f32) * 1.375 - 50.0
                        }
                    })
                    .collect();
                let encoded = encode_bss_f32(&vals);
                let mut bufs = ColumnChunkBuffers::new(allocator.clone());
                let mut dec = ByteStreamSplitDecoder::<f32>::try_new_with_tier(
                    &encoded,
                    &mut bufs,
                    f32::NAN,
                    PrimitiveConverter::new(),
                    tier,
                )
                .unwrap();
                dec.reserve(count).unwrap();
                dec.push_slice(count).unwrap();
                assert_eq!(bufs.data_vec.len(), count * 4);
                for (i, &exp) in vals.iter().enumerate() {
                    let got =
                        f32::from_le_bytes(bufs.data_vec[i * 4..i * 4 + 4].try_into().unwrap());
                    assert_eq!(
                        got.to_bits(),
                        exp.to_bits(),
                        "f32 tier={tier:?} count={count} i={i}"
                    );
                }
            }
        }
    }

    #[test]
    fn byte_stream_split_f64_special_values_nulls_skip_resume() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let specials = [
            0.0f64,
            -0.0,
            1.0,
            -1.0,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::MIN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            f64::from_bits(0x7FF8_0000_DEAD_BEEF),
            f64::from_bits(0x0000_0000_0000_0001),
            std::f64::consts::PI,
            -std::f64::consts::E,
        ];
        for tier in crate::kernel::simd::Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
        {
            let vals: Vec<f64> = (0..135)
                .map(|i| {
                    if i < specials.len() {
                        specials[i]
                    } else {
                        (i as f64) * 1.125 - 40.5
                    }
                })
                .collect();
            let encoded = encode_bss_f64(&vals);

            // Full slice + nulls + skip + resume
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let mut dec = ByteStreamSplitDecoder::<f64>::try_new_with_tier(
                &encoded,
                &mut bufs,
                f64::NAN,
                PrimitiveConverter::new(),
                tier,
            )
            .unwrap();
            dec.reserve(23).unwrap();
            dec.push_slice(19).unwrap();
            dec.push_null().unwrap();
            dec.skip(5).unwrap();
            dec.push().unwrap();
            dec.push_nulls(2).unwrap();
            let pos = dec.position(25);
            assert_eq!(pos.values, 25);

            // Resume in a fresh decoder from `pos`
            let mut bufs2 = ColumnChunkBuffers::new(allocator.clone());
            let mut dec2 = ByteStreamSplitDecoder::<f64>::try_new_with_tier(
                &encoded,
                &mut bufs2,
                f64::NAN,
                PrimitiveConverter::new(),
                tier,
            )
            .unwrap();
            dec2.resume(pos).unwrap();
            let rest = vals.len() - 25;
            dec2.reserve(rest).unwrap();
            dec2.push_slice(rest).unwrap();

            let read_f64 = |buf: &[u8], idx: usize| {
                f64::from_le_bytes(buf[idx * 8..idx * 8 + 8].try_into().unwrap())
            };
            for (i, &exp) in vals.iter().enumerate().take(19) {
                assert_eq!(read_f64(&bufs.data_vec, i).to_bits(), exp.to_bits());
            }
            assert!(read_f64(&bufs.data_vec, 19).is_nan());
            assert_eq!(read_f64(&bufs.data_vec, 20).to_bits(), vals[24].to_bits());
            assert!(read_f64(&bufs.data_vec, 21).is_nan());
            assert!(read_f64(&bufs.data_vec, 22).is_nan());
            for i in 0..rest {
                assert_eq!(
                    read_f64(&bufs2.data_vec, i).to_bits(),
                    vals[25 + i].to_bits()
                );
            }
        }
    }

    #[test]
    fn byte_stream_split_conversions_and_malformed_errors() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // Malformed buffer lengths (not multiple of 4 or 8) must error cleanly.
        let mut bufs = ColumnChunkBuffers::new(allocator.clone());
        assert!(ByteStreamSplitDecoder::<f32>::try_new(&[1, 2, 3], &mut bufs, f32::NAN).is_err());
        assert!(
            ByteStreamSplitDecoder::<f64>::try_new(&[1, 2, 3, 4, 5], &mut bufs, f64::NAN).is_err()
        );

        // Conversion: f64 -> i32 range-checked
        let vals = [0.0f64, 42.9, -100.5, f64::NAN, 1e20, i32::MIN as f64];
        let encoded = encode_bss_f64(&vals);
        let mut dec = ByteStreamSplitDecoder::try_new_with(
            &encoded,
            &mut bufs,
            i32::MIN,
            FloatToIntRangeCheckConverter::<f64, i32, true>::new(
                i32::MIN,
                i32::MAX as f64,
                i32::MIN as f64,
            ),
        )
        .unwrap();
        dec.reserve(vals.len()).unwrap();
        dec.push_slice(vals.len()).unwrap();
        let got: Vec<i32> = bufs
            .data_vec
            .as_chunks::<4>()
            .0
            .iter()
            .map(|&c| i32::from_le_bytes(c))
            .collect();
        assert_eq!(got, vec![0, 42, -100, i32::MIN, i32::MIN, i32::MIN]);
    }

    #[test]
    fn byte_stream_split_push_values_and_push_sparse() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let n = 160usize;
        let vals_f32: Vec<f32> = (0..n).map(|i| i as f32 * 0.5 - 30.25).collect();
        let vals_f64: Vec<f64> = (0..n).map(|i| i as f64 * 1.25 - 70.5).collect();
        let enc32 = encode_bss_f32(&vals_f32);
        let enc64 = encode_bss_f64(&vals_f64);

        // Exercises >64-element contiguous chunk, sparse jumps, empty numbers, and Values::Next.
        let mut numbers: Vec<i64> = (10..85).collect();
        numbers.extend([90, 95, 96, 97, 120, 159]);
        let next = 4i64;

        for tier in crate::kernel::simd::Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
        {
            // f32 push_values
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let mut dec = ByteStreamSplitDecoder::<f32>::try_new_with_tier(
                &enc32,
                &mut bufs,
                f32::NAN,
                PrimitiveConverter::new(),
                tier,
            )
            .unwrap();
            dec.reserve(2 + numbers.len()).unwrap();
            dec.push_values(Values::Next(2)).unwrap();
            dec.push_values(Values::Numbers { numbers: &[], next: 2 })
                .unwrap();
            dec.push_values(Values::Numbers { numbers: &numbers, next })
                .unwrap();
            let got: Vec<u32> = bufs
                .data_vec
                .as_chunks::<4>()
                .0
                .iter()
                .map(|&c| u32::from_le_bytes(c))
                .collect();
            let mut expected = vec![vals_f32[0].to_bits(), vals_f32[1].to_bits()];
            for &num in &numbers {
                expected.push(vals_f32[2 + (num - next) as usize].to_bits());
            }
            assert_eq!(got, expected, "f32 push_values tier={tier:?}");

            // f64 push_values
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let mut dec = ByteStreamSplitDecoder::<f64>::try_new_with_tier(
                &enc64,
                &mut bufs,
                f64::NAN,
                PrimitiveConverter::new(),
                tier,
            )
            .unwrap();
            dec.reserve(2 + numbers.len()).unwrap();
            dec.push_values(Values::Next(2)).unwrap();
            dec.push_values(Values::Numbers { numbers: &numbers, next })
                .unwrap();
            let got: Vec<u64> = bufs
                .data_vec
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| u64::from_le_bytes(c))
                .collect();
            let mut expected = vec![vals_f64[0].to_bits(), vals_f64[1].to_bits()];
            for &num in &numbers {
                expected.push(vals_f64[2 + (num - next) as usize].to_bits());
            }
            assert_eq!(got, expected, "f64 push_values tier={tier:?}");

            // push_sparse with SparseRows (mixed nulls and values, bits = 0b10_0110_0101 -> rows 0, 2, 5, 6, 9)
            let spread_positions = [0usize, 2, 5, 6, 9];
            let spread_bits: [u8; 2] = [0b0110_0101, 0b0000_0010];
            let sparse_nums = [0i64, 3, 7, 8, 12];
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let mut dec = ByteStreamSplitDecoder::<f64>::try_new_with_tier(
                &enc64,
                &mut bufs,
                f64::NAN,
                PrimitiveConverter::new(),
                tier,
            )
            .unwrap();
            dec.reserve(10 + 3).unwrap();
            dec.push_sparse(
                SparseRows { bits: &spread_bits, offset: 0, len: 10, values: 5 },
                Values::Numbers { numbers: &sparse_nums, next: 0 },
            )
            .unwrap();
            dec.push_sparse(
                SparseRows { bits: &[0b0000_0111], offset: 0, len: 3, values: 3 },
                Values::Next(3),
            )
            .unwrap();
            let got: Vec<f64> = bufs
                .data_vec
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| f64::from_le_bytes(c))
                .collect();
            assert_eq!(got.len(), 13);
            let mut val_idx = 0usize;
            for (row, &v) in got.iter().enumerate().take(10) {
                if spread_positions.contains(&row) {
                    assert_eq!(
                        v.to_bits(),
                        vals_f64[sparse_nums[val_idx] as usize].to_bits(),
                        "spread row={row} tier={tier:?}"
                    );
                    val_idx += 1;
                } else {
                    assert!(v.is_nan(), "expected NULL at spread row={row}");
                }
            }
            for i in 0..3 {
                assert_eq!(got[10 + i].to_bits(), vals_f64[13 + i].to_bits());
            }
        }
    }

    #[test]
    fn byte_stream_split_hostile_and_error_paths() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // 0-value page edge cases
        {
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let mut dec = ByteStreamSplitDecoder::<f32>::try_new(&[], &mut bufs, f32::NAN).unwrap();
            assert!(dec.push_slice(0).is_ok());
            assert!(dec.skip(0).is_ok());
            assert!(dec
                .resume(ValuePosition { values: 0, ..ValuePosition::default() })
                .is_ok());
            assert!(dec.push().is_err());
            assert!(dec.push_slice(1).is_err());
            assert!(dec.skip(1).is_err());
            assert!(dec
                .resume(ValuePosition { values: 1, ..ValuePosition::default() })
                .is_err());
        }

        // OOB push/push_slice/skip/resume + push_values wraparound & unsorted errors
        let vals = [1.0f64, 2.0, 3.0, 4.0, 5.0];
        let encoded = encode_bss_f64(&vals);
        {
            let mut bufs = ColumnChunkBuffers::new(allocator.clone());
            let mut dec =
                ByteStreamSplitDecoder::<f64>::try_new(&encoded, &mut bufs, f64::NAN).unwrap();
            dec.reserve(vals.len()).unwrap();
            assert!(dec.push_slice(vals.len() + 1).is_err());
            assert!(dec.skip(vals.len() + 1).is_err());
            assert!(dec
                .resume(ValuePosition { values: vals.len() + 1, ..ValuePosition::default() })
                .is_err());

            // Wraparound and OOB indices in push_values must error without mutating state.
            for (bad_nums, bad_next) in [
                (&[0i64][..], 1i64),              // last < next
                (&[i64::MAX][..], i64::MIN),      // checked_sub overflow
                (&[i64::MIN][..], 0i64),          // negative diff
                (&[0, 100, 2][..], 0i64),         // middle element > last
                (&[0, -1, 2][..], 0i64),          // middle element < next
                (&[0, vals.len() as i64][..], 0), // exceeds total_values
            ] {
                assert!(
                    dec.push_values(Values::Numbers { numbers: bad_nums, next: bad_next })
                        .is_err(),
                    "bad_nums={bad_nums:?} bad_next={bad_next}"
                );
                assert_eq!(dec.offset, 0);
                assert_eq!(dec.buffers_offset, 0);
            }

            // push_sparse: rows.len < rows.values and failing push_values must NOT corrupt
            // buffers_offset or offset.
            assert!(dec
                .push_sparse(
                    SparseRows { bits: &[0xFF], offset: 0, len: 2, values: 3 },
                    Values::Next(3),
                )
                .is_err());
            assert_eq!(dec.offset, 0);
            assert_eq!(dec.buffers_offset, 0);

            assert!(dec
                .push_sparse(
                    SparseRows { bits: &[0b0000_0101], offset: 0, len: 4, values: 2 },
                    Values::Numbers { numbers: &[0, 99], next: 0 },
                )
                .is_err());
            assert_eq!(dec.offset, 0);
            assert_eq!(dec.buffers_offset, 0);

            // Decoder remains intact and can decode all 5 values cleanly.
            dec.push_slice(vals.len()).unwrap();
            assert!(dec.push().is_err());
            let got: Vec<f64> = bufs
                .data_vec
                .as_chunks::<8>()
                .0
                .iter()
                .map(|&c| f64::from_le_bytes(c))
                .collect();
            assert_eq!(got, vals);
        }
    }
}
