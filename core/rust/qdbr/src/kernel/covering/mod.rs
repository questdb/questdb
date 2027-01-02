/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! The values that a covering index keeps beside the rows of its keys.
//!
//! A sealed index has a *block* for each key and each column that it covers: the values of all rows
//! of the key in a partition, in their order. A driver reads the rows of a key a batch at a time,
//! and gets the values of these rows alone, straight where the batch has them: [`read`] decodes
//! neither those in front of them nor those behind, and makes no copy of a whole block.
//! [`copy_texts`] does the same for texts, which a block has behind the places where they start.
//!
//! # Blocks of numbers
//!
//! `CoveringCompressor` writes them. A block starts with the number of its values, an INT, and
//! goes on, little endian and without gaps, with
//!
//! | Values | Header | Behind the packed values |
//! |---|---|---|
//! | 16 and 32 bytes | | the values |
//! | DOUBLE | exponent, factor, bits, INT number of exceptions, LONG base | the places of the exceptions, INTs, and their values |
//! | FLOAT | as for a DOUBLE, but an INT base | as for a DOUBLE |
//! | 8 bytes | bits, LONG base | |
//! | 8 bytes on a line | bits, LONG base, LONG first value, LONG step | |
//! | 4, 2 and 1 bytes | bits, base of the size of a value | |
//!
//! A value is its base and a difference to it, which take `bits` bits each. That of a floating-point
//! block is a decimal number, whose exceptions are values that none stands for. A block with the
//! [`RAW`] flag in its count has floating-point values as they are.
//!
//! # What it costs
//!
//! A step of [`STEP`] values unpacks their bits, and then turns them into values with vectors. A
//! shuffle brings two values that lie in 16 bytes to words of their own, see [`Lanes`]. SSE2 has no
//! shuffle, and takes a load, two shifts and a mask for each value, as do values of more than
//! [`SHUFFLED`] bits on any tier. To unpack a value takes
//!
//! | | with shuffles | with a load each |
//! |---|---|---|
//! | NEON, instructions | 2.6 | 6 |
//! | AVX2, estimated instructions and cycles | 1.75, 0.6 | 8.6, 2.8 |
//! | AVX-512, estimated instructions and cycles | 1.4, 0.3 | 1.75, 3.5 |

#[cfg(feature = "jni-exports")]
mod ffi;
#[cfg(test)]
mod tests;
mod texts;

use crate::kernel::bitmap_index::Direction;
use crate::kernel::boundary::slice_at_mut;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use std::array;
use std::mem::MaybeUninit;
use std::ops::Range;
use std::simd::num::SimdUint;
use std::simd::{u16x8, u32x8, u64x8, u8x64, u8x8, ToBytes};

pub use texts::{copy_texts, Copied, Offsets, Texts};

/// The values that a step decodes: they stay in the first-level cache.
const STEP: usize = 256;
/// The bytes that a load takes behind the first bit of a value.
const LOAD: usize = 16;
/// The widest value that a word has wherever in a byte the value starts.
const SHUFFLED: usize = 57;
/// The values of a read from which it takes less time to find where they lie in the lanes.
const FEW: usize = 32;
/// The flag of a count whose floating-point values are not packed.
const RAW: u32 = 1 << 31;
/// The flags of the bits of LONGs near a line.
const LINE: u8 = 0b1100_0000;

/// The most that a decimal exponent is.
const MAX_EXPONENT: usize = 18;
/// The powers of ten, and their inverses, as `CoveringCompressor` has them.
const POWERS: [f64; MAX_EXPONENT + 1] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18,
];
const INVERSES: [f64; MAX_EXPONENT + 1] = [
    1e-0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14,
    1e-15, 1e-16, 1e-17, 1e-18,
];
const POWERS_F32: [f32; 10] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9];
const INVERSES_F32: [f32; 10] = [1e-0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9];

/// The values of a type, as a block has them.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Kind {
    Double,
    Float,
    /// Integers of 1, 2, 4 or 8 bytes, or values of 16 or 32, which no writer packs.
    Packed(usize),
    /// Values of as many bytes side by side, without a header, as an index has them that is not
    /// sealed yet.
    Plain(usize),
}

/// Writes the values of `rows`, places of the block at the start of `block`, to `output`, in the
/// order of `direction`. Behind the block follows the rest of its file.
///
/// # Safety
/// `output` has room for the values, and is aligned for them.
pub unsafe fn read(
    tier: Tier,
    kind: Kind,
    block: &[u8],
    rows: Range<usize>,
    direction: Direction,
    output: *mut u8,
) -> KernelResult<()> {
    let mut block = Block { bytes: block };
    let (count, is_raw) = match kind {
        Kind::Plain(width) => (block.bytes.len() / width.max(1), false),
        _ => {
            let count = u32::from_le_bytes(block.take()?);
            let is_raw = matches!(kind, Kind::Double | Kind::Float) && count & RAW != 0;
            (if is_raw { count & !RAW } else { count } as usize, is_raw)
        }
    };
    if rows.start > rows.end || rows.end > count {
        return Err(corrupt(format!("{count} values, not those of {rows:?}")));
    }
    let read = Read { tier, rows, count, direction, output };
    // SAFETY: forwarded to the caller, in the whole expression.
    unsafe {
        match kind {
            Kind::Double if is_raw => read.copy::<8>(block),
            Kind::Float if is_raw => read.copy::<4>(block),
            Kind::Double => read.doubles(block),
            Kind::Float => read.floats(block),
            Kind::Packed(1) => read.integers::<u8>(block),
            Kind::Packed(2) => read.integers::<u16>(block),
            Kind::Packed(4) => read.integers::<u32>(block),
            Kind::Packed(8) => read.longs(block),
            Kind::Plain(1) => read.copy::<1>(block),
            Kind::Plain(2) => read.copy::<2>(block),
            Kind::Plain(4) => read.copy::<4>(block),
            Kind::Plain(8) => read.copy::<8>(block),
            Kind::Packed(16) | Kind::Plain(16) => read.copy::<16>(block),
            Kind::Packed(32) | Kind::Plain(32) => read.copy::<32>(block),
            Kind::Packed(width) | Kind::Plain(width) => Err(KernelError::invalid(format!(
                "no covering index has values of {width} bytes"
            ))),
        }
    }
}

#[cold]
fn corrupt(what: impl std::fmt::Display) -> KernelError {
    KernelError::invalid(format!("a covering index is corrupt: a block has {what}"))
}

/// What is left of the bytes of a block, and of those behind it.
#[derive(Copy, Clone)]
struct Block<'a> {
    bytes: &'a [u8],
}

impl<'a> Block<'a> {
    fn take<const N: usize>(&mut self) -> KernelResult<[u8; N]> {
        let (taken, left) = self
            .bytes
            .split_first_chunk()
            .ok_or_else(|| corrupt("no end"))?;
        self.bytes = left;
        Ok(*taken)
    }

    fn byte(&mut self) -> KernelResult<u8> {
        Ok(self.take::<1>()?[0])
    }

    fn long(&mut self) -> KernelResult<u64> {
        Ok(u64::from_le_bytes(self.take()?))
    }

    fn skip(&mut self, count: usize) -> KernelResult<&'a [u8]> {
        let (taken, left) = self
            .bytes
            .split_at_checked(count)
            .ok_or_else(|| corrupt("no end"))?;
        self.bytes = left;
        Ok(taken)
    }

    /// The packed values, which are next.
    fn packed(&self, bits: u8) -> KernelResult<Packed<'a>> {
        match bits as usize {
            bits @ 0..=64 => Ok(Packed { bytes: self.bytes, bits }),
            bits => Err(corrupt(format!("values of {bits} bits"))),
        }
    }
}

/// Which values of a block a read writes, and where.
struct Read {
    tier: Tier,
    rows: Range<usize>,
    /// The values of the block.
    count: usize,
    direction: Direction,
    output: *mut u8,
}

impl Read {
    /// # Safety
    /// As for [`read`], for values of `N` bytes. So for the others.
    unsafe fn copy<const N: usize>(self, mut block: Block) -> KernelResult<()> {
        block.skip(self.rows.start * N)?;
        let (values, _) = block.skip(self.rows.len() * N)?.as_chunks::<N>();
        // SAFETY: bytes need no alignment, and the caller has room for them.
        let output =
            unsafe { slice_at_mut(self.output.cast::<[u8; N]>(), values.len(), "output") }?;
        output.copy_from_slice(values);
        self.turn(output);
        Ok(())
    }

    unsafe fn doubles(self, mut block: Block) -> KernelResult<()> {
        let (exponent, factor, bits) = (block.byte()?, block.byte()?, block.byte()?);
        let exceptions = u32::from_le_bytes(block.take()?) as usize;
        let base = block.long()?;
        let of = |powers: &[f64], at: u8| powers.get(at as usize).copied();
        let (Some(power), Some(inverse)) = (of(&POWERS, factor), of(&INVERSES, exponent)) else {
            return Err(corrupt(format!("the exponents {exponent} and {factor}")));
        };
        let decimals = Decimals { base, power, inverse };
        // SAFETY: forwarded to the caller, here and below.
        let output = unsafe { self.decode(block.packed(bits)?, decimals) }?;
        self.except(block, bits, exceptions, f64::from_le_bytes, output)?;
        self.turn(output);
        Ok(())
    }

    unsafe fn floats(self, mut block: Block) -> KernelResult<()> {
        let (exponent, factor, bits) = (block.byte()?, block.byte()?, block.byte()?);
        let exceptions = u32::from_le_bytes(block.take()?) as usize;
        let base = u32::from_le_bytes(block.take()?);
        let of = |powers: &[f32], at: u8| powers.get(at as usize).copied();
        let (Some(power), Some(inverse)) = (of(&POWERS_F32, factor), of(&INVERSES_F32, exponent))
        else {
            return Err(corrupt(format!("the exponents {exponent} and {factor}")));
        };
        let decimals = Decimals { base, power, inverse };
        let output = unsafe { self.decode(block.packed(bits)?, decimals) }?;
        self.except(block, bits, exceptions, f32::from_le_bytes, output)?;
        self.turn(output);
        Ok(())
    }

    unsafe fn longs(self, block: Block) -> KernelResult<()> {
        let mut line = block;
        let bits = line.byte()?;
        if bits & LINE != LINE {
            return unsafe { self.integers::<u64>(block) };
        }
        let (base, first, step) = (line.long()?, line.long()?, line.long()?);
        let next = step.wrapping_mul(self.rows.start as u64);
        let decoding = Line {
            next: next.wrapping_add(first).wrapping_add(base),
            step,
        };
        let output = unsafe { self.decode(line.packed(bits & !LINE)?, decoding) }?;
        self.turn(output);
        Ok(())
    }

    unsafe fn integers<T: Low>(self, mut block: Block) -> KernelResult<()> {
        let bits = block.byte()?;
        let base = T::base(&mut block)?;
        let output = unsafe { self.decode(block.packed(bits)?, Above::<T>::new(base)) }?;
        self.turn(output);
        Ok(())
    }

    /// Writes the values in the order of the block.
    unsafe fn decode<'a, D: Decoding>(
        &self,
        packed: Packed,
        decoding: D,
    ) -> KernelResult<&'a mut [D::Value]> {
        // SAFETY: the caller has room for the values, which nobody reads before they are there.
        let output: &mut [D::Value] =
            unsafe { slice_at_mut(self.output.cast(), self.rows.len(), "output") }?;
        packed.check(self.count)?;
        let first = self.rows.start;
        dispatch(self.tier, Decode { packed, first, decoding, output });
        Ok(output)
    }

    /// Puts the exceptions of a block of decimals, which follow its `packed` values, in the place of
    /// what stands for them.
    fn except<T, const N: usize>(
        &self,
        mut packed: Block,
        bits: u8,
        count: usize,
        value: impl Fn([u8; N]) -> T,
        output: &mut [T],
    ) -> KernelResult<()> {
        if count == 0 {
            return Ok(());
        }
        packed.skip((self.count * bits as usize).div_ceil(8))?;
        let (places, _) = packed.skip(count.saturating_mul(4))?.as_chunks::<4>();
        let (values, _) = packed.skip(count.saturating_mul(N))?.as_chunks::<N>();
        let place = |place: &[u8; 4]| u32::from_le_bytes(*place) as usize;
        let from = places.partition_point(|at| place(at) < self.rows.start);
        for (at, bytes) in places.iter().zip(values).skip(from) {
            match output.get_mut(place(at).wrapping_sub(self.rows.start)) {
                Some(output) => *output = value(*bytes),
                None => break,
            }
        }
        Ok(())
    }

    /// Puts the values in the order of the read.
    fn turn<T>(&self, output: &mut [T]) {
        if self.direction == Direction::NewestFirst {
            output.reverse();
        }
    }
}

/// Values of `bits` bits each, the first in the low ones.
#[derive(Copy, Clone)]
struct Packed<'a> {
    /// The values, and what follows them.
    bytes: &'a [u8],
    bits: usize,
}

impl Packed<'_> {
    /// Fails unless there are `count` values.
    fn check(&self, count: usize) -> KernelResult<()> {
        match count.saturating_mul(self.bits).div_ceil(8) <= self.bytes.len() {
            true => Ok(()),
            false => Err(corrupt("no end")),
        }
    }

    /// Writes the values from `first` on, which are there, and lie in `lanes` if there are any.
    #[inline(always)]
    fn unpack<S: Simd>(
        &self,
        simd: S,
        lanes: Option<&Lanes>,
        first: usize,
        output: &mut [MaybeUninit<u64>],
    ) {
        let start = first * self.bits;
        let bytes = self.bytes.get(start / 8..).unwrap_or_default();
        match self.bits {
            8 if bytes.len() >= output.len() => {
                let mut ptr = bytes.as_ptr();
                let (chunks, tail) = output.as_chunks_mut::<8>();
                for chunk in chunks {
                    // SAFETY: `bytes.len() >= output.len()` guarantees 8 readable bytes per chunk.
                    let v = unsafe { ptr.cast::<u8x8>().read_unaligned() }.cast::<u64>();
                    *chunk = v.to_array().map(MaybeUninit::new);
                    // SAFETY: advances within `bytes`.
                    ptr = unsafe { ptr.add(8) };
                }
                for slot in tail {
                    // SAFETY: `bytes` has 1 readable byte per remaining element.
                    slot.write(unsafe { *ptr } as u64);
                    // SAFETY: advances within `bytes`.
                    ptr = unsafe { ptr.add(1) };
                }
                return;
            }
            16 if bytes.len() >= output.len() * 2 => {
                let mut ptr = bytes.as_ptr();
                let (chunks, tail) = output.as_chunks_mut::<8>();
                for chunk in chunks {
                    // SAFETY: `bytes.len() >= output.len() * 2` guarantees 16 readable bytes.
                    let v = unsafe { ptr.cast::<u16x8>().read_unaligned() }.cast::<u64>();
                    *chunk = v.to_array().map(MaybeUninit::new);
                    // SAFETY: advances within `bytes`.
                    ptr = unsafe { ptr.add(16) };
                }
                for slot in tail {
                    // SAFETY: `bytes` has 2 readable bytes per remaining element.
                    slot.write(unsafe { ptr.cast::<u16>().read_unaligned().to_le() } as u64);
                    // SAFETY: advances within `bytes`.
                    ptr = unsafe { ptr.add(2) };
                }
                return;
            }
            32 if bytes.len() >= output.len() * 4 => {
                let mut ptr = bytes.as_ptr();
                let (chunks, tail) = output.as_chunks_mut::<8>();
                for chunk in chunks {
                    // SAFETY: `bytes.len() >= output.len() * 4` guarantees 32 readable bytes.
                    let v = unsafe { ptr.cast::<u32x8>().read_unaligned() }.cast::<u64>();
                    *chunk = v.to_array().map(MaybeUninit::new);
                    // SAFETY: advances within `bytes`.
                    ptr = unsafe { ptr.add(32) };
                }
                for slot in tail {
                    // SAFETY: `bytes` has 4 readable bytes per remaining element.
                    slot.write(unsafe { ptr.cast::<u32>().read_unaligned().to_le() } as u64);
                    // SAFETY: advances within `bytes`.
                    ptr = unsafe { ptr.add(4) };
                }
                return;
            }
            64 if bytes.len() >= output.len() * 8 => {
                let mut ptr = bytes.as_ptr();
                let (chunks, tail) = output.as_chunks_mut::<8>();
                for chunk in chunks {
                    // SAFETY: `bytes.len() >= output.len() * 8` guarantees 64 readable bytes.
                    let v = unsafe { ptr.cast::<u64x8>().read_unaligned() };
                    *chunk = v.to_array().map(MaybeUninit::new);
                    // SAFETY: advances within `bytes`.
                    ptr = unsafe { ptr.add(64) };
                }
                for slot in tail {
                    // SAFETY: `bytes` has 8 readable bytes per remaining element.
                    slot.write(unsafe { ptr.cast::<u64>().read_unaligned().to_le() });
                    // SAFETY: advances within `bytes`.
                    ptr = unsafe { ptr.add(8) };
                }
                return;
            }
            _ => {}
        }
        let needed = (start % 8 + output.len() * self.bits).div_ceil(8);
        if needed + LOAD <= bytes.len() {
            // SAFETY: the values end `LOAD` bytes before the end.
            unsafe {
                match lanes {
                    Some(lanes) => lanes.unpack(simd, bytes, output),
                    None => unpack(bytes, start % 8, self.bits, output),
                }
            }
        } else {
            self.unpack_last(bytes, start % 8, output);
        }
    }

    /// As [`Self::unpack`], where the file ends soon behind the values.
    #[cold]
    #[inline(never)]
    fn unpack_last(&self, bytes: &[u8], shift: usize, output: &mut [MaybeUninit<u64>]) {
        const MOST: usize = STEP * 8 + 1;
        let mut padded = [0; MOST + LOAD];
        for (to, from) in padded.iter_mut().zip(bytes.iter().take(MOST)) {
            *to = *from;
        }
        // SAFETY: the values of a step have no more bytes than that.
        unsafe { unpack(&padded, shift, self.bits, output) }
    }
}

/// Where 8 values of up to [`SHUFFLED`] bits lie, the first from bit `shift` on: two in each lane of
/// 16 bytes, which a shuffle brings to a word each. The next 8 lie the same way, as many bytes
/// further on as a value has bits.
struct Lanes {
    shift: usize,
    bits: usize,
    /// Where the lanes start.
    starts: [usize; 4],
    bytes: u8x64,
    /// The bits in front of the values in their words.
    shifts: u64x8,
}

impl Lanes {
    fn new(shift: usize, bits: usize) -> Self {
        let bit = |value: usize| shift + value * bits;
        let start = |lane: usize| bit(2 * lane) / 8;
        // of a byte behind the lane the value has no bit
        let byte = |at: usize| (bit(at / 8) / 8 - start(at / 16) + at % 8).min(15);
        Self {
            shift,
            bits,
            starts: array::from_fn(start),
            bytes: u8x64::from_array(array::from_fn(|at| byte(at) as u8)),
            shifts: u64x8::from_array(array::from_fn(|value| bit(value) as u64 % 8)),
        }
    }

    /// Writes the values at `bytes`.
    ///
    /// # Safety
    /// As for [`unpack`].
    #[inline(always)]
    unsafe fn unpack<S: Simd>(&self, simd: S, bytes: &[u8], output: &mut [MaybeUninit<u64>]) {
        let mask = u64x8::splat(mask(self.bits));
        let mut from = bytes.as_ptr();
        let (steps, last) = output.as_chunks_mut::<8>();
        for output in steps.iter_mut() {
            let mut lanes = [0; 64];
            for (lane, start) in lanes.as_chunks_mut::<16>().0.iter_mut().zip(self.starts) {
                // SAFETY: a value starts there, and the caller has `LOAD` bytes behind it.
                *lane = unsafe { from.add(start).cast::<[u8; LOAD]>().read() };
            }
            let words = simd.shuffle_lanes(u8x64::from_array(lanes), self.bytes);
            let values = u64x8::from_le_bytes(words) >> self.shifts & mask;
            *output = values.to_array().map(MaybeUninit::new);
            // SAFETY: the next values start there, or it is the end.
            from = unsafe { from.add(self.bits) };
        }
        let read = steps.len() * self.bits;
        // SAFETY: forwarded to the caller.
        unsafe { unpack(bytes.get_unchecked(read..), self.shift, self.bits, last) }
    }
}

/// The low `bits` bits.
#[inline(always)]
fn mask(bits: usize) -> u64 {
    u64::MAX.checked_shr(64 - bits as u32).unwrap_or(0)
}

/// Writes the values of `bits` bits from bit `shift` of `bytes` on.
///
/// # Safety
/// The values end [`LOAD`] bytes before the end of `bytes`.
#[inline(always)]
unsafe fn unpack(bytes: &[u8], shift: usize, bits: usize, output: &mut [MaybeUninit<u64>]) {
    let bytes = bytes.as_ptr();
    let mask = mask(bits);
    let mut bit = shift;
    if bits <= SHUFFLED {
        for output in output {
            // SAFETY: the caller has bytes there.
            let word = unsafe { bytes.add(bit / 8).cast::<u64>().read_unaligned() };
            output.write(word >> (bit % 8) & mask);
            bit += bits;
        }
    } else {
        // such a value may take nine bytes
        for output in output {
            // SAFETY: as above.
            let word = unsafe { bytes.add(bit / 8).cast::<u128>().read_unaligned() };
            output.write((word >> (bit % 8)) as u64 & mask);
            bit += bits;
        }
    }
}

/// What the bits of a value stand for.
trait Decoding {
    type Value: Copy;

    /// The next value.
    fn value(&mut self, bits: u64) -> Self::Value;
}

/// An integer that has the low bits of a word.
trait Low: Copy {
    fn low(word: u64) -> Self;

    /// The base of a block, which is next. A sum with it has the same low bits however it is
    /// extended to a word.
    fn base(block: &mut Block) -> KernelResult<u64>;
}

macro_rules! low {
    ($($ty:ty),*) => {$(
        impl Low for $ty {
            #[inline(always)]
            fn low(word: u64) -> Self {
                word as Self
            }

            fn base(block: &mut Block) -> KernelResult<u64> {
                Ok(<$ty>::from_le_bytes(block.take()?) as u64)
            }
        }
    )*};
}
low!(u8, u16, u32, u64);

/// Integers above a base.
struct Above<T> {
    base: u64,
    of: std::marker::PhantomData<T>,
}

impl<T> Above<T> {
    fn new(base: u64) -> Self {
        Self { base, of: std::marker::PhantomData }
    }
}

impl<T: Low> Decoding for Above<T> {
    type Value = T;

    #[inline(always)]
    fn value(&mut self, bits: u64) -> T {
        T::low(self.base.wrapping_add(bits))
    }
}

/// LONGs above a line.
struct Line {
    next: u64,
    step: u64,
}

impl Decoding for Line {
    type Value = u64;

    #[inline(always)]
    fn value(&mut self, bits: u64) -> u64 {
        let value = self.next.wrapping_add(bits);
        self.next = self.next.wrapping_add(self.step);
        value
    }
}

/// Decimal numbers above a base.
struct Decimals<I, F> {
    base: I,
    power: F,
    inverse: F,
}

impl Decoding for Decimals<u64, f64> {
    type Value = f64;

    #[inline(always)]
    fn value(&mut self, bits: u64) -> f64 {
        // the numbers have 52 bits with their sign, so that adding them to those of this
        // one converts them: AVX2 has no instruction for that
        const MIDDLE: f64 = (1u64 << 52) as f64 + (1u64 << 51) as f64;
        let number = self.base.wrapping_add(bits).wrapping_add(MIDDLE.to_bits());
        (f64::from_bits(number) - MIDDLE) * self.power * self.inverse
    }
}

impl Decoding for Decimals<u32, f32> {
    type Value = f32;

    #[inline(always)]
    fn value(&mut self, bits: u64) -> f32 {
        self.base.wrapping_add(bits as u32) as i32 as f32 * self.power * self.inverse
    }
}

struct Decode<'a, D: Decoding> {
    packed: Packed<'a>,
    first: usize,
    decoding: D,
    output: &'a mut [D::Value],
}

impl<D: Decoding> SimdTask for Decode<'_, D> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(mut self, simd: S) {
        let bits = self.packed.bits;
        if bits == 0 {
            for output in self.output.iter_mut() {
                *output = self.decoding.value(0);
            }
            return;
        }
        let mut words = [MaybeUninit::uninit(); STEP];
        let mut first = self.first;
        // Byte-aligned widths (8/16/32/64) unpack via direct SIMD widen/load without shuffles.
        let is_byte_aligned = matches!(bits, 8 | 16 | 32 | 64);
        // each step ends with a byte
        let lanes =
            (S::HAS_SHUFFLE && !is_byte_aligned && bits <= SHUFFLED && self.output.len() >= FEW)
                .then(|| Lanes::new(first * bits % 8, bits));
        for output in self.output.chunks_mut(STEP) {
            let Some(words) = words.get_mut(..output.len()) else {
                break;
            };
            self.packed.unpack(simd, lanes.as_ref(), first, words);
            first += output.len();
            for (output, bits) in output.iter_mut().zip(words) {
                // SAFETY: it unpacked as many.
                *output = self.decoding.value(unsafe { bits.assume_init() });
            }
        }
    }
}
