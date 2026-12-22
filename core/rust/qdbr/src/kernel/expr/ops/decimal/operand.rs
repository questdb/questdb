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
//! How a decimal kernel reads its operands, writes its result and records
//! its failures.
//!
//! A kernel computes in one of three classes, the narrowest that holds every
//! value it computes: 64-bit integers, [`LANES`] rows at a time through
//! [`lanes1`], [`lanes2`] and [`lanes3`]; or `i128` or [`I256`], in the loops
//! of [`vectors`] or row by row through [`rows`]. In each class NULL is the
//! smallest value, whatever NULL the storage has, so a formula never sees the
//! storage of its operands.
//!
//! Dense 64-bit operands, the common case, run in loops of their own. Every
//! other storage shares one loop per formula, which matches the storage once
//! per vector, a branch that always goes the same way: a loop for each
//! combination of the four narrow widths would cost more code than it saves
//! time. The row loops do the same with the storage of a kernel's class.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, Failures, RowError};
use crate::kernel::expr::ops::blocks::{Cell, Source, Words};
pub use crate::kernel::expr::ops::kernels::rows;
use crate::kernel::expr::ops::kernels::{
    gather, lanes, scatter, sparse, splat, Lane, ALL_LANES, LANES, V,
};
use crate::kernel::expr::registry::{Args, Cx};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};
use std::marker::PhantomData;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Mask, Select, Simd};

use super::vectors::{self, Form};
use super::wide::{mul_wide, pow10, pow10_u64, I256, MAX_DIGITS};

/// NULL of the 64-bit class.
pub const NULL: i64 = i64::MIN;

/// The most digits every value of which a 64-bit and a 128-bit integer hold.
pub const DIGITS_64: u32 = 18;
pub const DIGITS_128: u32 = 38;

/// An integer a kernel computes decimals in. Its smallest value is NULL, and
/// every conversion keeps it.
pub trait Class: Copy + PartialEq + Ord + 'static {
    const NULL: Self;
    fn of_i64(value: i64) -> Self;
    fn of_i128(value: i128) -> Self;
    fn of_i256(value: I256) -> Self;
    fn i64(self) -> i64;
    fn i128(self) -> i128;
    fn i256(self) -> I256;
    fn add(self, other: Self) -> Self;
    fn sub(self, other: Self) -> Self;
    /// `self * 10^k`, which the class holds.
    fn times_pow10(self, power: Self) -> Self;
    fn pow10(k: u32) -> Self;

    #[inline(always)]
    fn is_null(self) -> bool {
        self == Self::NULL
    }
}

impl Class for i64 {
    const NULL: Self = NULL;

    #[inline(always)]
    fn of_i64(value: i64) -> Self {
        value
    }

    #[inline(always)]
    fn of_i128(value: i128) -> Self {
        if value == i128::MIN {
            NULL
        } else {
            value as i64
        }
    }

    #[inline(always)]
    fn of_i256(value: I256) -> Self {
        if value.is_null() {
            NULL
        } else {
            value.lo as i64
        }
    }

    #[inline(always)]
    fn i64(self) -> i64 {
        self
    }

    #[inline(always)]
    fn i128(self) -> i128 {
        if self == NULL {
            i128::MIN
        } else {
            self as i128
        }
    }

    #[inline(always)]
    fn i256(self) -> I256 {
        if self == NULL {
            I256::NULL
        } else {
            I256::of(self as i128)
        }
    }

    #[inline(always)]
    fn add(self, other: Self) -> Self {
        self.wrapping_add(other)
    }

    #[inline(always)]
    fn sub(self, other: Self) -> Self {
        self.wrapping_sub(other)
    }

    #[inline(always)]
    fn times_pow10(self, power: Self) -> Self {
        self.wrapping_mul(power)
    }

    #[inline(always)]
    fn pow10(k: u32) -> Self {
        pow10_u64(k) as i64
    }
}

impl Class for i128 {
    const NULL: Self = i128::MIN;

    #[inline(always)]
    fn of_i64(value: i64) -> Self {
        value.i128()
    }

    #[inline(always)]
    fn of_i128(value: i128) -> Self {
        value
    }

    #[inline(always)]
    fn of_i256(value: I256) -> Self {
        if value.is_null() {
            i128::MIN
        } else {
            value.lo as i128
        }
    }

    #[inline(always)]
    fn i64(self) -> i64 {
        i64::of_i128(self)
    }

    #[inline(always)]
    fn i128(self) -> i128 {
        self
    }

    #[inline(always)]
    fn i256(self) -> I256 {
        if self == i128::MIN {
            I256::NULL
        } else {
            I256::of(self)
        }
    }

    #[inline(always)]
    fn add(self, other: Self) -> Self {
        self.wrapping_add(other)
    }

    #[inline(always)]
    fn sub(self, other: Self) -> Self {
        self.wrapping_sub(other)
    }

    #[inline(always)]
    fn times_pow10(self, power: Self) -> Self {
        self.wrapping_mul(power)
    }

    #[inline(always)]
    fn pow10(k: u32) -> Self {
        pow10(k).lo as i128
    }
}

impl Class for I256 {
    const NULL: Self = I256::NULL;

    #[inline(always)]
    fn of_i64(value: i64) -> Self {
        value.i256()
    }

    #[inline(always)]
    fn of_i128(value: i128) -> Self {
        value.i256()
    }

    #[inline(always)]
    fn of_i256(value: I256) -> Self {
        value
    }

    #[inline(always)]
    fn i64(self) -> i64 {
        i64::of_i256(self)
    }

    #[inline(always)]
    fn i128(self) -> i128 {
        i128::of_i256(self)
    }

    #[inline(always)]
    fn i256(self) -> I256 {
        self
    }

    #[inline(always)]
    fn add(self, other: Self) -> Self {
        self.wrapping_add(other)
    }

    #[inline(always)]
    fn sub(self, other: Self) -> Self {
        self.wrapping_add(other.wrapping_neg())
    }

    #[inline(always)]
    fn times_pow10(self, power: Self) -> Self {
        // the low 256 bits of a product do not depend on the signs
        let mut product = mul_wide(self.lo, power.lo);
        product.hi = product
            .hi
            .wrapping_add((self.hi as u128).wrapping_mul(power.lo))
            .wrapping_add(self.lo.wrapping_mul(power.hi as u128));
        Self { hi: product.hi as i128, lo: product.lo }
    }

    #[inline(always)]
    fn pow10(k: u32) -> Self {
        let power = pow10(k);
        Self { hi: power.hi as i128, lo: power.lo }
    }
}

/// A value as a decimal column of its width stores it.
pub trait Stored: Cell {
    fn to<T: Class>(self) -> T;
    fn of<T: Class>(value: T) -> Self;
    /// [`Self::of`] of the values of the 64-bit class.
    fn of_longs(values: V<i64>) -> Self::Lanes;
    /// [`Self::of`] of wide values, the highest word first.
    fn of_words<const W: usize>(words: Words<W>) -> Self::Lanes;
}

macro_rules! narrow_stored {
    ($($t:ty),*) => {$(
        impl Stored for $t {
            #[inline(always)]
            fn to<T: Class>(self) -> T {
                T::of_i64(if self == <$t>::MIN { NULL } else { self as i64 })
            }

            #[inline(always)]
            fn of<T: Class>(value: T) -> Self {
                if value.is_null() {
                    <$t>::MIN
                } else {
                    value.i64() as $t
                }
            }

            #[inline(always)]
            fn of_longs(values: V<i64>) -> V<$t> {
                nulls_as(values, <$t>::MIN as i64).cast()
            }

            #[inline(always)]
            fn of_words<const W: usize>(words: Words<W>) -> V<$t> {
                Self::of_longs(i64::of_words(words))
            }
        }
    )*};
}

narrow_stored!(i8, i16, i32);

impl Stored for i64 {
    #[inline(always)]
    fn to<T: Class>(self) -> T {
        T::of_i64(self)
    }

    #[inline(always)]
    fn of<T: Class>(value: T) -> Self {
        value.i64()
    }

    #[inline(always)]
    fn of_longs(values: V<i64>) -> V<i64> {
        values
    }

    #[inline(always)]
    fn of_words<const W: usize>(words: Words<W>) -> V<i64> {
        vectors::is_null(words).select(splat(NULL), words[W - 1].cast())
    }
}

impl Stored for [u64; 2] {
    #[inline(always)]
    fn to<T: Class>(self) -> T {
        T::of_i128(((self[0] as u128) << 64 | self[1] as u128) as i128)
    }

    #[inline(always)]
    fn of<T: Class>(value: T) -> Self {
        let value = value.i128();
        [(value >> 64) as u64, value as u64]
    }

    #[inline(always)]
    fn of_longs(values: V<i64>) -> Self::Lanes {
        Form::of_longs(values)
    }

    #[inline(always)]
    fn of_words<const W: usize>(words: Words<W>) -> Self::Lanes {
        Form::of_words(words)
    }
}

impl Stored for [u64; 4] {
    #[inline(always)]
    fn to<T: Class>(self) -> T {
        T::of_i256(I256::of_words(self))
    }

    #[inline(always)]
    fn of<T: Class>(value: T) -> Self {
        value.i256().words()
    }

    #[inline(always)]
    fn of_longs(values: V<i64>) -> Self::Lanes {
        Form::of_longs(values)
    }

    #[inline(always)]
    fn of_words<const W: usize>(words: Words<W>) -> Self::Lanes {
        Form::of_words(words)
    }
}

/// The values of an operand, in the storage of its type. BYTE and SHORT have
/// no NULL; the decimals of their widths do.
#[derive(Copy, Clone)]
pub enum Cells<'a> {
    /// One value for every row.
    Same(I256),
    Byte(&'a [i8]),
    Short(&'a [i16]),
    W8(&'a [i8]),
    W16(&'a [i16]),
    W32(&'a [i32]),
    W64(&'a [i64]),
    W128(&'a [[u64; 2]]),
    W256(&'a [[u64; 4]]),
}

impl Cells<'_> {
    /// The bytes of a value.
    fn width(&self) -> usize {
        match self {
            Cells::Byte(_) | Cells::W8(_) => 1,
            Cells::Short(_) | Cells::W16(_) => 2,
            Cells::W32(_) => 4,
            Cells::W64(_) => 8,
            Cells::W128(_) => 16,
            Cells::Same(_) | Cells::W256(_) => 32,
        }
    }

    /// The value of `row`; a row outside the operand is NULL.
    #[inline(always)]
    pub fn at<T: Class>(&self, row: usize) -> T {
        #[inline(always)]
        fn get<S: Stored, T: Class>(values: &[S], row: usize) -> T {
            values.get(row).map_or(T::NULL, |value| value.to())
        }
        match *self {
            Cells::Same(value) => T::of_i256(value),
            Cells::Byte(values) => values.get(row).map_or(T::NULL, |&v| T::of_i64(v as i64)),
            Cells::Short(values) => values.get(row).map_or(T::NULL, |&v| T::of_i64(v as i64)),
            Cells::W8(values) => get(values, row),
            Cells::W16(values) => get(values, row),
            Cells::W32(values) => get(values, row),
            Cells::W64(values) => get(values, row),
            Cells::W128(values) => get(values, row),
            Cells::W256(values) => get(values, row),
        }
    }
}

/// An operand of a decimal kernel: a decimal, or an integer, which is a
/// decimal with no digits after its point.
#[derive(Copy, Clone)]
pub struct Operand<'a> {
    pub cells: Cells<'a>,
    pub scale: u32,
}

impl<'a> Operand<'a> {
    /// Argument `index` of an instruction.
    pub fn of(cx: &Cx, args: &Args<'a>, index: usize) -> KernelResult<Self> {
        let ty = args.ty(index)?;
        let vector = args.get(index)?;
        let scale = if ty.is_decimal() {
            ty.decimal_scale()
        } else {
            0
        };
        let cells = match ty.tag() {
            tag::BYTE => Cells::Byte(vector.values()?),
            tag::SHORT => Cells::Short(vector.values()?),
            tag::DECIMAL8 => Cells::W8(vector.values()?),
            tag::DECIMAL16 => Cells::W16(vector.values()?),
            tag::INT | tag::DECIMAL32 => Cells::W32(vector.values()?),
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => Cells::W64(vector.values()?),
            tag::DECIMAL128 => Cells::W128(vector.values()?),
            tag::DECIMAL256 => Cells::W256(vector.values()?),
            _ => return Err(KernelError::invalid(format!("{ty} is no decimal operand"))),
        };
        if vector.is_scalar() {
            return Ok(Self { cells: Cells::Same(cells.at(0)), scale });
        }
        if vector.rows() != cx.rows {
            return Err(KernelError::invalid(format!(
                "an operand of {} rows in a batch of {}",
                vector.rows(),
                cx.rows
            )));
        }
        Ok(Self { cells, scale })
    }

    pub fn is_scalar(&self) -> bool {
        matches!(self.cells, Cells::Same(_))
    }

    /// The operand at `scale`, at least its own, for a kernel whose class
    /// holds its values there: one value for every row rescales here, once,
    /// and the values of the rows of any other operand multiply by the power
    /// of ten the kernel gets back, 10^0 when they need not.
    pub fn at_scale(self, scale: u32) -> (Self, u32) {
        let up = scale.saturating_sub(self.scale);
        match self.cells {
            Cells::Same(value) => {
                let scaled = if value.is_null() {
                    value
                } else {
                    value.times_pow10(I256::pow10(up))
                };
                (Self { cells: Cells::Same(scaled), scale }, 0)
            }
            cells => (Self { cells, scale }, up),
        }
    }
}

/// Reads the value of a row in the class `T`.
pub trait Read<T>: Copy {
    fn read(self, row: usize) -> T;
}

/// One value for every row.
#[derive(Copy, Clone)]
pub struct Same<T>(pub T);

impl<T: Copy> Read<T> for Same<T> {
    #[inline(always)]
    fn read(self, _: usize) -> T {
        self.0
    }
}

/// The values of a dense operand in one storage.
#[derive(Copy, Clone)]
pub struct Dense<'a, S>(pub &'a [S]);

impl<S: Stored, T: Class> Read<T> for Dense<'_, S> {
    #[inline(always)]
    fn read(self, row: usize) -> T {
        self.0.get(row).map_or(T::NULL, |value| value.to())
    }
}

/// The values of an operand in any storage.
#[derive(Copy, Clone)]
pub struct Any<'a>(pub Cells<'a>);

impl<T: Class> Read<T> for Any<'_> {
    #[inline(always)]
    fn read(self, row: usize) -> T {
        self.0.at(row)
    }
}

/// Evaluates `$body` with `$reader`, a [`Read`] of the values of `$operand`
/// in the class `$class`: one of its own for one value for every row and for
/// each of the storages `$cells`, and one for all others.
macro_rules! reading {
    ($operand:expr, $class:ty, [$($cells:ident),*], |$reader:ident| $body:expr) => {
        match $operand.cells {
            $crate::kernel::expr::ops::decimal::operand::Cells::Same(value) => {
                let $reader = $crate::kernel::expr::ops::decimal::operand::Same(
                    <$class as $crate::kernel::expr::ops::decimal::operand::Class>::of_i256(value),
                );
                $body
            }
            $(
                $crate::kernel::expr::ops::decimal::operand::Cells::$cells(values) => {
                    let $reader = $crate::kernel::expr::ops::decimal::operand::Dense(values);
                    $body
                }
            )*
            cells => {
                let $reader = $crate::kernel::expr::ops::decimal::operand::Any(cells);
                $body
            }
        }
    };
}

/// Evaluates `$body` with `$s` the type that stores a decimal of `$width`
/// bytes.
macro_rules! storing {
    ($width:expr, $s:ident => $body:expr) => {
        match $width {
            1 => {
                type $s = i8;
                $body
            }
            2 => {
                type $s = i16;
                $body
            }
            4 => {
                type $s = i32;
                $body
            }
            8 => {
                type $s = i64;
                $body
            }
            16 => {
                type $s = [u64; 2];
                $body
            }
            32 => {
                type $s = [u64; 4];
                $body
            }
            width => Err($crate::kernel::error::KernelError::invalid(format!(
                "no decimal is {width} bytes wide"
            ))),
        }
    };
}

pub(super) use {reading, storing};

/// A formula of `N` operands of the 64-bit class over a vector of rows.
///
/// A formula is a type rather than a closure: its method inlines into the
/// loop of each instruction set, which a closure need not.
pub trait Formula<const N: usize>: Copy {
    type R: Output;

    /// The values of the lanes, and the bits of the lanes that have one.
    fn apply(self, x: [V<i64>; N]) -> (V<Self::R>, u64);

    /// Why a lane has no value. A formula whose lanes always have one needs
    /// no error of its own.
    #[cold]
    fn error(self, _: [i64; N]) -> RowError {
        RowError::new(ErrorKind::DecimalOperation, [])
    }
}

/// Loads the values of an operand a vector at a time.
trait Load: Copy {
    /// The rows from `block * LANES`; lanes past the last row are zero.
    fn block(self, block: usize) -> V<i64>;
    /// The rows of the enabled lanes.
    fn gather(self, rows: Simd<usize, LANES>, enable: Mask<isize, LANES>) -> V<i64>;
}

/// [`Load`] for each operand of a formula.
trait Loads<const N: usize>: Copy {
    fn block(self, block: usize) -> [V<i64>; N];
    fn gather(self, rows: Simd<usize, LANES>, enable: Mask<isize, LANES>) -> [V<i64>; N];
}

#[inline(always)]
fn load_block<T: Lane>(values: &[T], block: usize) -> V<T> {
    let (chunks, tail) = values.as_chunks::<LANES>();
    match chunks.get(block) {
        Some(chunk) => V::from_array(*chunk),
        None => V::load_or_default(tail),
    }
}

impl Load for Dense<'_, i64> {
    #[inline(always)]
    fn block(self, block: usize) -> V<i64> {
        load_block(self.0, block)
    }

    #[inline(always)]
    fn gather(self, rows: Simd<usize, LANES>, enable: Mask<isize, LANES>) -> V<i64> {
        gather(self.0, rows, enable)
    }
}

impl Load for Same<V<i64>> {
    #[inline(always)]
    fn block(self, _: usize) -> V<i64> {
        self.0
    }

    #[inline(always)]
    fn gather(self, _: Simd<usize, LANES>, _: Mask<isize, LANES>) -> V<i64> {
        self.0
    }
}

/// The values of an operand of any narrow storage.
#[derive(Copy, Clone)]
pub enum Narrow<'a> {
    Same(V<i64>),
    Byte(&'a [i8]),
    Short(&'a [i16]),
    W8(&'a [i8]),
    W16(&'a [i16]),
    W32(&'a [i32]),
    W64(&'a [i64]),
}

impl<'a> Narrow<'a> {
    pub fn of(operand: &Operand<'a>) -> KernelResult<Self> {
        Ok(match operand.cells {
            Cells::Same(value) => Narrow::Same(splat(i64::of_i256(value))),
            Cells::Byte(values) => Narrow::Byte(values),
            Cells::Short(values) => Narrow::Short(values),
            Cells::W8(values) => Narrow::W8(values),
            Cells::W16(values) => Narrow::W16(values),
            Cells::W32(values) => Narrow::W32(values),
            Cells::W64(values) => Narrow::W64(values),
            Cells::W128(_) | Cells::W256(_) => {
                return Err(KernelError::invalid("a wide decimal in a narrow kernel"))
            }
        })
    }

    /// The value of each lane as the 64-bit class has it; `load` returns the
    /// lanes of a storage.
    #[inline(always)]
    fn widen(self, load: impl LoadStored) -> V<i64> {
        #[inline(always)]
        fn null(value: V<i64>, null: i64) -> V<i64> {
            value.simd_eq(splat(null)).select(splat(NULL), value)
        }
        match self {
            Narrow::Same(value) => value,
            Narrow::Byte(values) => load.load(values).cast(),
            Narrow::Short(values) => load.load(values).cast(),
            Narrow::W8(values) => null(load.load(values).cast(), i8::MIN as i64),
            Narrow::W16(values) => null(load.load(values).cast(), i16::MIN as i64),
            Narrow::W32(values) => null(load.load(values).cast(), i32::MIN as i64),
            Narrow::W64(values) => load.load(values),
        }
    }
}

/// Which lanes of a storage [`Narrow::widen`] loads.
trait LoadStored: Copy {
    fn load<T: Lane>(self, values: &[T]) -> V<T>;
}

#[derive(Copy, Clone)]
struct Block(usize);

#[derive(Copy, Clone)]
struct Rows(Simd<usize, LANES>, Mask<isize, LANES>);

impl LoadStored for Block {
    #[inline(always)]
    fn load<T: Lane>(self, values: &[T]) -> V<T> {
        load_block(values, self.0)
    }
}

impl LoadStored for Rows {
    #[inline(always)]
    fn load<T: Lane>(self, values: &[T]) -> V<T> {
        gather(values, self.0, self.1)
    }
}

impl Load for Narrow<'_> {
    #[inline(always)]
    fn block(self, block: usize) -> V<i64> {
        self.widen(Block(block))
    }

    #[inline(always)]
    fn gather(self, rows: Simd<usize, LANES>, enable: Mask<isize, LANES>) -> V<i64> {
        self.widen(Rows(rows, enable))
    }
}

/// The values of a type of up to 64 bits, for the loops of [`super::vectors`].
impl Source for Narrow<'_> {
    type Lanes = V<i64>;

    #[inline(always)]
    fn zeros() -> V<i64> {
        splat(0)
    }

    fn is_shared(&self) -> bool {
        matches!(self, Narrow::Same(_))
    }

    #[inline(always)]
    fn block(&self, block: usize) -> V<i64> {
        Load::block(*self, block)
    }

    #[inline(always)]
    fn pick(&self, rows: &[u32]) -> V<i64> {
        let (rows, enable) = lanes(rows);
        self.gather(rows, enable)
    }
}

macro_rules! loads {
    ($n:literal: $($t:ident $at:tt),*) => {
        impl<$($t: Load),*> Loads<$n> for ($($t,)*) {
            #[inline(always)]
            fn block(self, block: usize) -> [V<i64>; $n] {
                [$(self.$at.block(block)),*]
            }

            #[inline(always)]
            fn gather(
                self,
                rows: Simd<usize, LANES>,
                enable: Mask<isize, LANES>,
            ) -> [V<i64>; $n] {
                [$(self.$at.gather(rows, enable)),*]
            }
        }
    };
}

loads!(1: A 0);
loads!(2: A 0, B 1);
loads!(3: A 0, B 1, C 2);

/// Stores the values of a formula a vector at a time.
pub trait Store<R> {
    fn block(&mut self, block: usize, value: V<R>)
    where
        R: Lane;
    fn scatter(&mut self, rows: Simd<usize, LANES>, enable: Mask<isize, LANES>, value: V<R>)
    where
        R: Lane;
}

/// The result of a formula in the storage of the lanes.
pub struct Exact<'a, R>(&'a mut [R]);

#[inline(always)]
fn store_block<T: Lane>(values: &mut [T], block: usize, value: V<T>) {
    let (chunks, tail) = values.as_chunks_mut::<LANES>();
    match chunks.get_mut(block) {
        Some(chunk) => *chunk = value.to_array(),
        None => value.store_select(tail, Mask::splat(true)),
    }
}

impl<R: Lane> Store<R> for Exact<'_, R> {
    #[inline(always)]
    fn block(&mut self, block: usize, value: V<R>) {
        store_block(self.0, block, value);
    }

    #[inline(always)]
    fn scatter(&mut self, rows: Simd<usize, LANES>, enable: Mask<isize, LANES>, value: V<R>) {
        scatter(value, self.0, rows, enable);
    }
}

/// The result of a formula in any storage.
pub enum AnyOut<'a> {
    W8(&'a mut [i8]),
    W16(&'a mut [i16]),
    W32(&'a mut [i32]),
    W64(&'a mut [i64]),
    W128(&'a mut [[u64; 2]]),
    W256(&'a mut [[u64; 4]]),
}

/// The value of each lane with `null` for NULL.
#[inline(always)]
fn nulls_as(value: V<i64>, null: i64) -> V<i64> {
    value.simd_eq(splat(NULL)).select(splat(null), value)
}

impl Store<i64> for AnyOut<'_> {
    #[inline(always)]
    fn block(&mut self, block: usize, value: V<i64>) {
        #[inline(always)]
        fn store<S: Stored>(out: &mut [S], block: usize, value: V<i64>) {
            let value = <S as Cell>::store(S::of_longs(value));
            let (chunks, tail) = out.as_chunks_mut::<LANES>();
            match chunks.get_mut(block) {
                Some(chunk) => *chunk = value,
                None => tail
                    .iter_mut()
                    .zip(value)
                    .for_each(|(slot, value)| *slot = value),
            }
        }
        match self {
            AnyOut::W8(out) => store(out, block, value),
            AnyOut::W16(out) => store(out, block, value),
            AnyOut::W32(out) => store(out, block, value),
            AnyOut::W64(out) => store(out, block, value),
            AnyOut::W128(out) => store(out, block, value),
            AnyOut::W256(out) => store(out, block, value),
        }
    }

    #[inline(always)]
    fn scatter(&mut self, rows: Simd<usize, LANES>, enable: Mask<isize, LANES>, value: V<i64>) {
        #[inline(always)]
        fn store<S: Stored>(
            out: &mut [S],
            rows: Simd<usize, LANES>,
            enable: Mask<isize, LANES>,
            value: V<i64>,
        ) {
            for (lane, value) in <S as Cell>::store(S::of_longs(value))
                .into_iter()
                .enumerate()
            {
                if enable.test(lane) {
                    if let Some(slot) = out.get_mut(rows[lane]) {
                        *slot = value;
                    }
                }
            }
        }
        match self {
            AnyOut::W8(out) => scatter(i8::of_longs(value), out, rows, enable),
            AnyOut::W16(out) => scatter(i16::of_longs(value), out, rows, enable),
            AnyOut::W32(out) => scatter(i32::of_longs(value), out, rows, enable),
            AnyOut::W64(out) => scatter(value, out, rows, enable),
            AnyOut::W128(out) => store(out, rows, enable, value),
            AnyOut::W256(out) => store(out, rows, enable, value),
        }
    }
}

/// What a formula returns: a BOOLEAN, or a value of the 64-bit class, which a
/// decimal of any width stores.
pub trait Output: Lane {
    type Any<'a>: Store<Self>;

    /// The storage of the batch in `out` when it is that of the lanes.
    fn exact(out: &mut Vector, rows: usize) -> KernelResult<Option<Exact<'_, Self>>>;
    fn any(out: &mut Vector, rows: usize) -> KernelResult<Self::Any<'_>>;
    /// Makes `out` the one value of every row.
    fn scalar(out: &mut Vector, value: Self) -> KernelResult<()>;
}

impl Output for u8 {
    type Any<'a> = Exact<'a, u8>;

    fn exact(out: &mut Vector, rows: usize) -> KernelResult<Option<Exact<'_, u8>>> {
        Ok(Some(Exact(out.dense(rows)?)))
    }

    fn any(out: &mut Vector, rows: usize) -> KernelResult<Exact<'_, u8>> {
        Ok(Exact(out.dense(rows)?))
    }

    fn scalar(out: &mut Vector, value: u8) -> KernelResult<()> {
        out.set_scalar(value)
    }
}

impl Output for i64 {
    type Any<'a> = AnyOut<'a>;

    fn exact(out: &mut Vector, rows: usize) -> KernelResult<Option<Exact<'_, i64>>> {
        if out.width() != size_of::<i64>() {
            return Ok(None);
        }
        Ok(Some(Exact(out.dense(rows)?)))
    }

    fn any(out: &mut Vector, rows: usize) -> KernelResult<AnyOut<'_>> {
        Ok(match out.width() {
            1 => AnyOut::W8(out.dense(rows)?),
            2 => AnyOut::W16(out.dense(rows)?),
            4 => AnyOut::W32(out.dense(rows)?),
            16 => AnyOut::W128(out.dense(rows)?),
            32 => AnyOut::W256(out.dense(rows)?),
            _ => AnyOut::W64(out.dense(rows)?),
        })
    }

    fn scalar(out: &mut Vector, value: i64) -> KernelResult<()> {
        storing!(out.width(), S => out.set_scalar(S::of(value)))
    }
}

/// The loop of a formula over the rows of a batch, inside an instruction
/// set.
struct Loop<'a, const N: usize, F, L, S> {
    formula: F,
    loads: L,
    store: S,
    rows: usize,
    sel: Sel<'a>,
    /// Whether a row can fail: the loop then computes only the selection.
    can_fail: bool,
    failures: &'a mut Failures,
    operands: PhantomData<[(); N]>,
}

impl<const N: usize, F, L, S> SimdTask for Loop<'_, N, F, L, S>
where
    F: Formula<N>,
    L: Loads<N>,
    S: Store<F::R>,
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<I: Isa>(self, _: I) -> KernelResult<()> {
        let Self {
            formula,
            loads,
            mut store,
            rows,
            sel,
            can_fail,
            failures,
            ..
        } = self;
        let selected = match sel {
            Sel::Rows(selected) if can_fail => Some(selected),
            _ => sparse(sel, rows),
        };
        if let Some(selected) = selected {
            for chunk in selected.chunks(LANES) {
                let (at, enable) = lanes(chunk);
                let x = loads.gather(at, enable);
                let (value, ok) = formula.apply(x);
                store.scatter(at, enable, value);
                let bad = !ok & enable.to_bitmask();
                if bad != 0 {
                    fail(formula, x, bad, failures, |lane| {
                        chunk.get(lane).map_or(usize::MAX, |&row| row as usize)
                    })?;
                }
            }
            return Ok(());
        }
        for block in 0..rows.div_ceil(LANES) {
            let x = loads.block(block);
            let (value, ok) = formula.apply(x);
            store.block(block, value);
            if ok != ALL_LANES {
                let base = block * LANES;
                let valid = ALL_LANES >> LANES.saturating_sub(rows - base);
                let bad = !ok & valid;
                if bad != 0 {
                    fail(formula, x, bad, failures, |lane| base + lane)?;
                }
            }
        }
        Ok(())
    }
}

/// Records the failure of the row of each lane of `bad`.
#[cold]
#[inline(never)]
fn fail<const N: usize, F: Formula<N>>(
    formula: F,
    x: [V<i64>; N],
    mut bad: u64,
    failures: &mut Failures,
    row_of: impl Fn(usize) -> usize,
) -> KernelResult<()> {
    let x = x.map(|x| x.to_array());
    while bad != 0 {
        let lane = bad.trailing_zeros() as usize & (LANES - 1);
        bad &= bad - 1;
        let error = formula.error(x.map(|x| x[lane & (LANES - 1)]));
        failures.fail(row_of(lane), error)?;
    }
    Ok(())
}

fn run<const N: usize, F: Formula<N>>(
    cx: &mut Cx,
    formula: F,
    can_fail: bool,
    loads: impl Loads<N>,
    store: impl Store<F::R>,
) -> KernelResult<()> {
    dispatch(
        cx.tier,
        Loop {
            formula,
            loads,
            store,
            rows: cx.rows,
            sel: cx.sel,
            can_fail,
            failures: &mut *cx.failures,
            operands: PhantomData,
        },
    )
}

/// The one value of a formula whose operands are the same on every row.
fn run_scalar<const N: usize, F: Formula<N>>(
    cx: &mut Cx,
    formula: F,
    x: [V<i64>; N],
    out: &mut Vector,
) -> KernelResult<()> {
    let (value, ok) = formula.apply(x);
    if ok & 1 != 0 {
        return F::R::scalar(out, value.to_array()[0]);
    }
    F::R::any(out, cx.rows)?;
    let failures = &mut *cx.failures;
    let error = formula.error(x.map(|x| x.to_array()[0]));
    cx.sel.try_for_each(|row| failures.fail(row, error))
}

/// Computes `formula` over one operand.
pub fn lanes1<F: Formula<1>>(
    cx: &mut Cx,
    a: Operand,
    out: &mut Vector,
    can_fail: bool,
    formula: F,
) -> KernelResult<()> {
    let a = Narrow::of(&a)?;
    if let Narrow::Same(a) = a {
        return run_scalar(cx, formula, [a], out);
    }
    let rows = cx.rows;
    if let (Narrow::W64(a), Some(exact)) = (a, F::R::exact(out, rows)?) {
        return run(cx, formula, can_fail, (Dense(a),), exact);
    }
    run(cx, formula, can_fail, (a,), F::R::any(out, rows)?)
}

/// Computes `formula` over two operands.
pub fn lanes2<F: Formula<2>>(
    cx: &mut Cx,
    a: Operand,
    b: Operand,
    out: &mut Vector,
    can_fail: bool,
    formula: F,
) -> KernelResult<()> {
    let (a, b) = (Narrow::of(&a)?, Narrow::of(&b)?);
    if let (Narrow::Same(a), Narrow::Same(b)) = (a, b) {
        return run_scalar(cx, formula, [a, b], out);
    }
    let rows = cx.rows;
    if let Some(exact) = F::R::exact(out, rows)? {
        match (a, b) {
            (Narrow::W64(a), Narrow::W64(b)) => {
                return run(cx, formula, can_fail, (Dense(a), Dense(b)), exact)
            }
            (Narrow::W64(a), Narrow::Same(b)) => {
                return run(cx, formula, can_fail, (Dense(a), Same(b)), exact)
            }
            (Narrow::Same(a), Narrow::W64(b)) => {
                return run(cx, formula, can_fail, (Same(a), Dense(b)), exact)
            }
            _ => {}
        }
    }
    run(cx, formula, can_fail, (a, b), F::R::any(out, rows)?)
}

/// Computes `formula` over three operands.
pub fn lanes3<F: Formula<3>>(
    cx: &mut Cx,
    [a, b, c]: [Operand; 3],
    out: &mut Vector,
    can_fail: bool,
    formula: F,
) -> KernelResult<()> {
    let (a, b, c) = (Narrow::of(&a)?, Narrow::of(&b)?, Narrow::of(&c)?);
    if let (Narrow::Same(a), Narrow::Same(b), Narrow::Same(c)) = (a, b, c) {
        return run_scalar(cx, formula, [a, b, c], out);
    }
    let rows = cx.rows;
    if let (Narrow::W64(a), Narrow::Same(b), Narrow::Same(c)) = (a, b, c) {
        if let Some(exact) = F::R::exact(out, rows)? {
            return run(cx, formula, can_fail, (Dense(a), Same(b), Same(c)), exact);
        }
    }
    run(cx, formula, can_fail, (a, b, c), F::R::any(out, rows)?)
}

/// The digits of the largest value of a decimal operand's type and its scale,
/// or `None` for a type that is neither a decimal nor an integer a decimal
/// operation reads.
pub fn digits_of(ty: SqlType) -> Option<(u32, u32)> {
    match ty.tag() {
        tag::BYTE => Some((3, 0)),
        tag::SHORT => Some((5, 0)),
        tag::INT => Some((10, 0)),
        tag::LONG => Some((19, 0)),
        _ if ty.is_decimal() => Some((ty.decimal_precision(), ty.decimal_scale())),
        _ => None,
    }
}

/// The integer a kernel computes in.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Width {
    W64,
    W128,
    W256,
}

/// The narrowest integer that holds every value of `operands`, each with the
/// digits of its type, at `scale`, NULL aside. One value for every row counts
/// with its own digits.
pub fn width_at(operands: &[(Operand, u32)], scale: u32) -> Width {
    let fits = |&(operand, digits): &(Operand, u32), width: usize, capacity: u32| {
        let up = scale.saturating_sub(operand.scale);
        match operand.cells {
            Cells::Same(value) => {
                value.is_null() || up <= capacity && value.magnitude() < pow10(capacity - up)
            }
            // an integer has more digits than a decimal of its width
            cells => cells.width() <= width && up == 0 || digits + up <= capacity,
        }
    };
    if operands.iter().all(|operand| fits(operand, 8, DIGITS_64)) {
        Width::W64
    } else if operands.iter().all(|operand| fits(operand, 16, DIGITS_128)) {
        Width::W128
    } else {
        Width::W256
    }
}

/// The operands at `scale`, when none multiplies its rows by a power of ten
/// and each one value for every row is a decimal there.
pub fn unscaled<const N: usize>(mut operands: [Operand; N], scale: u32) -> Option<[Operand; N]> {
    for operand in &mut operands {
        let up = scale.saturating_sub(operand.scale);
        let is_decimal = match operand.cells {
            Cells::Same(value) => value.is_null() || value.magnitude() < pow10(MAX_DIGITS - up),
            _ => up == 0,
        };
        if !is_decimal {
            return None;
        }
        (*operand, _) = operand.at_scale(scale);
    }
    Some(operands)
}
