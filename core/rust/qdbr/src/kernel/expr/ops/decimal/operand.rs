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
//! The operands of decimal kernels: the integers a kernel computes in, the
//! storages of decimals, and the narrowest integer for the digits of some
//! operands.
//!
//! A kernel computes in one of four classes: 32-bit integers, 64-bit ones,
//! `i128` or [`I256`]. In each class, and in each storage, NULL is the smallest
//! value.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::blocks::{Cell, Lanes64, Words};
use crate::kernel::expr::ops::kernels::{splat, LANES, V};
use crate::kernel::expr::registry::{Args, Cx};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Vector;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Mask, Select};

use super::strips::Output;
use super::vectors;
use super::wide::{mul_wide, pow10, pow10_u64, I256, MAX_DIGITS};

/// NULL of the 64-bit class.
pub const NULL: i64 = i64::MIN;

/// The most digits every value of which a 32-bit, a 64-bit and a 128-bit
/// integer hold.
pub const DIGITS_32: u32 = 9;
pub const DIGITS_64: u32 = 18;
pub const DIGITS_128: u32 = 38;

/// The values of a class, as a formula sees them.
pub type Lanes<T> = <<T as Output>::Cell as Cell>::Lanes;

/// An integer a kernel computes decimals in, whose [`Output::Cell`] is the
/// storage of a decimal of its width. Its smallest value is NULL, and every
/// conversion keeps it.
pub trait Class: Output<Cell: Stored> + PartialEq + Ord + 'static {
    const NULL: Self;
    /// Whether an operation on a value costs less than a wrong guess of whether
    /// the value is NULL, so that a loop is better off without that branch.
    const IS_LONG: bool = size_of::<Self>() <= size_of::<i64>();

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
    /// The highest 64 bits, which are [`NULL`] in NULL and in no other value.
    fn head(self) -> i64;

    #[inline(always)]
    fn is_null(self) -> bool {
        self.head() == NULL
    }

    /// Whether any of two values is NULL. The smaller one tells with one test. Of
    /// two, the compiler moves each result to a register, which takes half as long
    /// again in the loop of a product.
    #[inline(always)]
    fn has_null(self, other: Self) -> bool {
        self.head().min(other.head()) == NULL
    }
}

impl Class for i32 {
    const NULL: Self = i32::MIN;

    #[inline(always)]
    fn of_i64(value: i64) -> Self {
        if value == NULL {
            i32::MIN
        } else {
            value as i32
        }
    }

    #[inline(always)]
    fn of_i128(value: i128) -> Self {
        Self::of_i64(i64::of_i128(value))
    }

    #[inline(always)]
    fn of_i256(value: I256) -> Self {
        Self::of_i64(i64::of_i256(value))
    }

    #[inline(always)]
    fn i64(self) -> i64 {
        if self == i32::MIN {
            NULL
        } else {
            self as i64
        }
    }

    #[inline(always)]
    fn i128(self) -> i128 {
        self.i64().i128()
    }

    #[inline(always)]
    fn i256(self) -> I256 {
        self.i64().i256()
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
        pow10_u64(k) as i32
    }

    #[inline(always)]
    fn head(self) -> i64 {
        (self as i64) << 32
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
        if value.is_null() {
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

    #[inline(always)]
    fn head(self) -> i64 {
        self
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
        if self.is_null() {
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

    #[inline(always)]
    fn head(self) -> i64 {
        (self >> 64) as i64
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

    #[inline(always)]
    fn head(self) -> i64 {
        self.hi.head()
    }
}

/// Values of decimals as a formula takes them, whatever stores them.
pub trait Form: Copy {
    fn of_longs(values: Longs) -> Self;
    /// The values of a wide decimal, the highest word first.
    fn of_words<const W: usize>(words: Words<W>) -> Self;
}

/// Values of up to 64 bits, and which are NULL.
#[derive(Copy, Clone)]
pub struct Longs {
    /// The value of each lane; any number in one that is NULL.
    pub value: V<i64>,
    pub is_null: Lanes64,
}

impl Longs {
    /// The values, [`NULL`] in the lanes that are NULL.
    #[inline(always)]
    pub fn or_null(self) -> V<i64> {
        self.is_null.select(splat(NULL), self.value)
    }
}

impl Form for Longs {
    #[inline(always)]
    fn of_longs(values: Longs) -> Self {
        values
    }

    /// The values, which 64 bits hold.
    #[inline(always)]
    fn of_words<const W: usize>(words: Words<W>) -> Self {
        Self {
            value: words[W - 1].cast(),
            is_null: vectors::is_null(words),
        }
    }
}

/// A value as a decimal column of its width stores it.
pub trait Stored: Cell {
    /// The form that holds every value of the storage.
    type Form: Form;

    fn to<T: Class>(self) -> T;
    fn of<T: Class>(value: T) -> Self;
    /// The values of `lanes`, all of which are present unless `HAS_NULL`.
    fn form<F: Form, const HAS_NULL: bool>(lanes: Self::Lanes) -> F;
    fn lanes_of(values: Self::Form) -> Self::Lanes;
    /// The values of `cells`, when this is their storage.
    fn cells<'a>(cells: &Cells<'a>) -> Option<&'a [Self]>;
}

macro_rules! narrow_stored {
    ($($t:ty: $cells:ident),*) => {$(
        impl Stored for $t {
            type Form = Longs;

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
            fn form<F: Form, const HAS_NULL: bool>(lanes: V<$t>) -> F {
                F::of_longs(Longs {
                    value: lanes.cast(),
                    // in the lanes of the storage, more of which fill a register
                    is_null: if HAS_NULL {
                        lanes.simd_eq(splat(<$t>::MIN)).cast()
                    } else {
                        Mask::splat(false)
                    },
                })
            }

            #[inline(always)]
            fn lanes_of(Longs { value, is_null }: Longs) -> V<$t> {
                <Self as Cell>::select(is_null, splat(<$t>::MIN), value.cast())
            }

            fn cells<'a>(cells: &Cells<'a>) -> Option<&'a [Self]> {
                match *cells {
                    Cells::$cells(values) => Some(values),
                    _ => None,
                }
            }
        }
    )*};
}

narrow_stored!(i8: W8, i16: W16, i32: W32, i64: W64);

macro_rules! wide_stored {
    ($($w:literal: $cells:ident, |$value:ident| $to:expr, |$of:ident| $words:expr;)*) => {$(
        impl Stored for [u64; $w] {
            type Form = Words<$w>;

            #[inline(always)]
            fn to<T: Class>(self) -> T {
                let $value = self;
                $to
            }

            #[inline(always)]
            fn of<T: Class>($of: T) -> Self {
                $words
            }

            #[inline(always)]
            fn form<F: Form, const HAS_NULL: bool>(lanes: Words<$w>) -> F {
                F::of_words(lanes)
            }

            #[inline(always)]
            fn lanes_of(values: Words<$w>) -> Words<$w> {
                values
            }

            fn cells<'a>(cells: &Cells<'a>) -> Option<&'a [Self]> {
                match *cells {
                    Cells::$cells(values) => Some(values),
                    _ => None,
                }
            }
        }
    )*};
}

wide_stored! {
    2: W128,
        |value| T::of_i128(((value[0] as u128) << 64 | value[1] as u128) as i128),
        |value| [(value.i128() >> 64) as u64, value.i128() as u64];
    4: W256, |value| T::of_i256(I256::of_words(value)), |value| value.i256().words();
}

/// The lanes that hold `values` in the storage of the class `T`.
#[inline(always)]
pub fn lanes_of<T: Class>(values: Longs) -> Lanes<T> {
    T::Cell::lanes_of(<T::Cell as Stored>::Form::of_longs(values))
}

/// The values of `lanes` of the class `T`.
#[inline(always)]
pub fn form<T: Class, F: Form>(lanes: Lanes<T>) -> F {
    T::Cell::form::<F, true>(lanes)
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

impl<'a> Cells<'a> {
    /// The values of argument `index` of an instruction.
    pub fn of(args: &Args<'a>, index: usize) -> KernelResult<Self> {
        let ty = args.ty(index)?;
        let vector = args.get(index)?;
        Ok(match ty.tag() {
            tag::BYTE => Cells::Byte(vector.values()?),
            tag::SHORT => Cells::Short(vector.values()?),
            tag::DECIMAL8 => Cells::W8(vector.values()?),
            tag::DECIMAL16 => Cells::W16(vector.values()?),
            tag::INT | tag::DECIMAL32 => Cells::W32(vector.values()?),
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => Cells::W64(vector.values()?),
            tag::DECIMAL128 | tag::DECIMAL256 if vector.is_compact() => {
                Cells::W64(vector.values()?)
            }
            tag::DECIMAL128 => Cells::W128(vector.values()?),
            tag::DECIMAL256 => Cells::W256(vector.values()?),
            _ => return Err(KernelError::invalid(format!("{ty} is no decimal operand"))),
        })
    }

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
        let scale = if ty.is_decimal() {
            ty.decimal_scale()
        } else {
            0
        };
        Self::of_cells(cx, args.get(index)?, Cells::of(args, index)?, scale)
    }

    /// The operand of the values `cells` of `vector`.
    fn of_cells(cx: &Cx, vector: &Vector, cells: Cells<'a>, scale: u32) -> KernelResult<Self> {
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

    /// The bits of the DOUBLE or FLOAT numbers `vector`, for a kernel of the
    /// class of their width.
    pub fn of_bits(cx: &Cx, vector: &'a Vector) -> KernelResult<Self> {
        let cells = if vector.width() == size_of::<f32>() {
            Cells::W32(vector.values()?)
        } else {
            Cells::W64(vector.values()?)
        };
        Self::of_cells(cx, vector, cells, 0)
    }

    pub fn is_scalar(&self) -> bool {
        matches!(self.cells, Cells::Same(_))
    }

    /// The bytes of the narrowest storage that holds the values: that of the
    /// operand, or for one value for every row the one its magnitude needs.
    pub fn width(&self) -> usize {
        match self.cells {
            Cells::Same(value) if value.is_null() => 1,
            Cells::Same(value) => match value.magnitude() {
                magnitude if magnitude.hi != 0 || magnitude.lo >> 127 != 0 => 32,
                magnitude if magnitude.lo >> 63 != 0 => 16,
                magnitude if magnitude.lo >> 31 != 0 => 8,
                _ => 4,
            },
            cells => cells.width(),
        }
    }

    /// The one value of every row in the class `T`.
    pub fn same<T: Class>(&self) -> Option<Lanes<T>> {
        match self.cells {
            Cells::Same(value) => Some(T::Cell::load(&[T::Cell::of(value); LANES])),
            _ => None,
        }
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

/// Evaluates `$body` with `$t` the narrowest class of 64 bits or more that
/// holds a decimal of `$width` bytes.
macro_rules! in_class {
    ($width:expr, $t:ident => $body:expr) => {
        match $width {
            ..=8 => {
                type $t = i64;
                $body
            }
            16 => {
                type $t = i128;
                $body
            }
            _ => {
                type $t = $crate::kernel::expr::ops::decimal::wide::I256;
                $body
            }
        }
    };
}

/// [`in_class`], with the class of 32 bits for a decimal of up to 4 bytes.
macro_rules! in_narrowest_class {
    ($width:expr, $t:ident => $body:expr) => {
        match $width {
            ..=4 => {
                type $t = i32;
                $body
            }
            width => in_class!(width, $t => $body),
        }
    };
}

pub(super) use {in_class, in_narrowest_class, storing};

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
    W32,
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
    if operands.iter().all(|operand| fits(operand, 4, DIGITS_32)) {
        Width::W32
    } else if operands.iter().all(|operand| fits(operand, 8, DIGITS_64)) {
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
