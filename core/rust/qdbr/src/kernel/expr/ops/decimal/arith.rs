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
//! ABS, NEG, SIGN, the sum, difference, product, quotient and remainder of
//! decimals.
//!
//! A sum, a difference or a product whose type has room for every value of
//! its operands' digits is exact, see [`is_exact_sum`]: it cannot fail and
//! its kernel checks nothing. Only a type at the most digits a decimal has
//! can lack the room; its kernel then checks each row and fails with the
//! message of Java's `Decimal256`.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, RowError};
use crate::kernel::expr::ops::blocks::{self, Words};
use crate::kernel::expr::ops::division::rem_long;
use crate::kernel::expr::ops::kernels::{per_lane2, splat, ALL_LANES, V};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Op};
use crate::kernel::expr::vector::Vector;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Select, StdFloat};

use super::operand::{
    digits_of, lanes1, lanes2, reading, rows, storing, Cells, Class, Formula, Operand, Read,
    Stored, DIGITS_64, NULL,
};
use super::vectors::{self, small, Vectors};
use super::wide::{compare_half, mul_wide, mul_wide_64, pow10, Divisor, I256, MAX_DIGITS, U256};
use super::{decimal_arg, guarded};

/// The operators, as the character that names each in an error, and as the
/// parameter of the kernels they share.
const ADD: u8 = b'+';
const SUB: u8 = b'-';
const MUL: u8 = b'*';
const DIV: u8 = b'/';
const REM: u8 = b'%';

/// The messages of the `NumericException`s of Java's decimals, the
/// `NativeExpressions.DECIMAL_*` constants.
#[repr(i64)]
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum Message {
    /// "Overflow in scale adjustment": the number is the power of ten.
    ScaleAdjustment = 1,
    /// "Overflow in addition: result exceeds maximum precision".
    SumPrecision = 2,
    /// "Overflow in multiplication: result exceeds maximum precision".
    ProductPrecision = 3,
    /// "Overflow in multiplication (A-bit x B-bit): product exceeds 256-bit
    /// capacity": the number is `A * 1000 + B`.
    ProductCapacity = 4,
    /// "Overflow in division: resulting scale would exceed maximum (76)".
    DivisionScale = 5,
    /// "Division by zero".
    DivisionByZero = 6,
    /// "Invalid scale": the number is the scale.
    InvalidScale = 7,
}

/// The failure of the operation `operator`, or, for 0, of an operation that
/// lets the exception through.
#[cold]
pub fn error(operator: u8, message: Message, number: i64) -> RowError {
    RowError::new(
        ErrorKind::DecimalOperation,
        [operator as i64, message as i64, number],
    )
}

/// `v * 10^k`, or the failure of Java's `Decimal256.multiplyByPowerOf10InPlace`.
#[inline(always)]
pub fn scale_up(v: U256, k: u32, operator: u8) -> Result<U256, RowError> {
    if k == 0 || v.is_zero() {
        return Ok(v);
    }
    // the values below 10^(76 - k) are those whose product has 76 digits
    if k >= MAX_DIGITS || v >= pow10(MAX_DIGITS - k) {
        return Err(error(operator, Message::ScaleAdjustment, k as i64));
    }
    Ok(if v.hi == 0 && pow10(k).hi == 0 {
        mul_wide(v.lo, pow10(k).lo)
    } else {
        v.wrapping_mul(pow10(k))
    })
}

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let unary: Option<(_, KernelFn)> = match raw.name {
        "ABS_DECIMAL" => Some(("ABS_DECIMAL", sign::<ABS>)),
        "NEG_DECIMAL" => Some(("NEG_DECIMAL", sign::<NEG>)),
        "SIGN_DECIMAL" => Some(("SIGN_DECIMAL", sign::<SIGN>)),
        _ => None,
    };
    if let Some((name, run)) = unary {
        if raw.args.len() != 1 || !raw.ty.is_decimal() {
            return Ok(None);
        }
        let Some(_) = decimal_arg(raw, cx, 0, conversions)? else {
            return Ok(None);
        };
        // ABS and NEG keep the type of their argument
        if raw.name != "SIGN_DECIMAL" && cx.arg_type(raw, 0)? != raw.ty {
            return Ok(None);
        }
        return Ok(Some(Op::Kernel(Kernel::new(name, run, false))));
    }
    let (name, operator, run): (_, u8, KernelFn) = match raw.name {
        "ADD_DECIMAL" => ("ADD_DECIMAL", ADD, sum::<false>),
        "SUB_DECIMAL" => ("SUB_DECIMAL", SUB, sum::<true>),
        "MUL_DECIMAL" => ("MUL_DECIMAL", MUL, product),
        "DIV_DECIMAL" => ("DIV_DECIMAL", DIV, quotient),
        "REM_DECIMAL" => ("REM_DECIMAL", REM, remainder),
        _ => return Ok(None),
    };
    if raw.args.len() != 2 || !raw.ty.is_decimal() {
        return Ok(None);
    }
    let (Some(a), Some(b)) = (
        decimal_arg(raw, cx, 0, conversions)?,
        decimal_arg(raw, cx, 1, conversions)?,
    ) else {
        return Ok(None);
    };
    let (precision, scale) = (raw.ty.decimal_precision(), raw.ty.decimal_scale());
    let is_widest = precision == MAX_DIGITS;
    // the types the binder gives each operation, see `ResultTypes`; with any
    // other, Java would cut the digits its type has no room for
    let (is_typed, can_fail) = match operator {
        ADD | SUB => {
            let is_exact = is_exact_sum(a, b, precision);
            (scale == a.1.max(b.1) && (is_exact || is_widest), !is_exact)
        }
        MUL => (
            is_widest && scale == (a.1 + b.1).min(MAX_DIGITS),
            !is_exact_product(a, b),
        ),
        DIV => (is_widest, true),
        _ => (
            scale == a.1.max(b.1) && precision >= common_digits(a, b).min(MAX_DIGITS),
            true,
        ),
    };
    let left = cx.arg_type(raw, 0)?;
    if !is_typed {
        return Ok(None);
    }
    guarded(Kernel::new(name, run, can_fail), left).map(Some)
}

/// The digits that two decimals of the given digits and scales have at the
/// larger of the scales.
pub fn common_digits(a: (u32, u32), b: (u32, u32)) -> u32 {
    a.0.saturating_sub(a.1).max(b.0.saturating_sub(b.1)) + a.1.max(b.1)
}

/// Whether a sum of `precision` digits holds every sum of values of the
/// digits and the scales `a` and `b`, as `DecimalDigits.isExact` tells: Java
/// adds decimals of up to 64 bits in 18 digits, and others in 76.
fn is_exact_sum(a: (u32, u32), b: (u32, u32), precision: u32) -> bool {
    common_digits(a, b) < precision
}

/// Whether every product of values of the digits and scales `a` and `b` is a
/// decimal.
fn is_exact_product(a: (u32, u32), b: (u32, u32)) -> bool {
    a.0 + b.0 <= MAX_DIGITS && a.1 + b.1 <= MAX_DIGITS
}

const ABS: u8 = 0;
const NEG: u8 = 1;
const SIGN: u8 = 2;

/// ABS, NEG or SIGN of the 64-bit class.
#[derive(Copy, Clone)]
struct Sign<const OP: u8>;

impl<const OP: u8> Formula<1> for Sign<OP> {
    type R = i64;

    #[inline(always)]
    fn apply(self, [a]: [V<i64>; 1]) -> (V<i64>, u64) {
        // the negation of NULL, the smallest value, wraps to NULL
        let value = match OP {
            ABS => a.simd_lt(splat(0)).select(-a, a),
            NEG => -a,
            _ => a
                .simd_eq(splat(NULL))
                .select(a, a.simd_clamp(splat(-1), splat(1))),
        };
        (value, ALL_LANES)
    }
}

/// [`Sign`] of a wide decimal.
#[inline(always)]
fn signed<const OP: u8, const W: usize>(a: Words<W>) -> Words<W> {
    match OP {
        ABS => vectors::magnitude(a),
        NEG => vectors::negate(a),
        _ => {
            let mut bits = splat(0);
            for word in a {
                bits |= word;
            }
            let sign = (a[0].cast::<i64>() >> splat(63)).cast::<u64>();
            let mut value = [sign; W];
            value[W - 1] = bits.simd_eq(splat(0)).select(bits, sign | splat(1));
            vectors::or_null(vectors::is_null(a), value)
        }
    }
}

fn sign<const OP: u8>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = Operand::of(cx, args, 0)?;
    macro_rules! wide {
        ($w:literal) => {
            storing!(out.width(), S => blocks::map_operands::<_, S, 1>(
                cx,
                [Vectors::of(&a)?],
                out,
                #[inline(always)]
                |[a]| S::of_words(signed::<OP, $w>(a)),
            ))
        };
    }
    match args.get(0)?.width() {
        16 => wide!(2),
        32 => wide!(4),
        _ => lanes1(cx, a, out, false, Sign::<OP>),
    }
}

/// The powers of ten a sum multiplies its operands by.
const UNSCALED: u8 = 0;
const SCALED_A: u8 = 1;
const SCALED_B: u8 = 2;

/// `a + b` or `a - b` of the 64-bit class, one of them times a power of ten.
#[derive(Copy, Clone)]
struct Sum<const IS_SUB: bool, const SCALED: u8>(i64);

impl<const IS_SUB: bool, const SCALED: u8> Formula<2> for Sum<IS_SUB, SCALED> {
    type R = i64;

    #[inline(always)]
    fn apply(self, [a, b]: [V<i64>; 2]) -> (V<i64>, u64) {
        let is_null = a.simd_eq(splat(NULL)) | b.simd_eq(splat(NULL));
        let (a, b) = match SCALED {
            SCALED_A => (a * splat(self.0), b),
            SCALED_B => (a, b * splat(self.0)),
            _ => (a, b),
        };
        let sum = if IS_SUB { a - b } else { a + b };
        (is_null.select(splat(NULL), sum), ALL_LANES)
    }
}

fn sum<const IS_SUB: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (Operand::of(cx, args, 0)?, Operand::of(cx, args, 1)?);
    let scale = a.scale.max(b.scale);
    if cx.ty.fixed_width() == Some(32)
        && !is_exact_sum(digits(args, 0)?, digits(args, 1)?, MAX_DIGITS)
    {
        return checked_sum::<IS_SUB>(cx, a, b, out);
    }
    let is_scalar = a.is_scalar() && b.is_scalar();
    // 64 bits hold the sum of two values of 18 digits
    let is_wide = common_digits(digits(args, 0)?, digits(args, 1)?) > DIGITS_64;
    let ((a, up_a), (b, up_b)) = (a.at_scale(scale), b.at_scale(scale));
    /// The sum of two rows of a class that holds it.
    #[inline(always)]
    fn add<const IS_SUB: bool, T: Class>(a: T, b: T) -> T {
        if IS_SUB {
            a.sub(b)
        } else {
            a.add(b)
        }
    }
    macro_rules! wide {
        ($t:ty, $s:ty, [$($cells:ident),*]) => {{
            if up_a == 0 && up_b == 0 {
                return reading!(a, $t, [$($cells),*], |a| reading!(b, $t, [$($cells),*], |b| {
                    rows::<$s>(cx, out, is_scalar, |row| {
                        let (a, b): ($t, $t) = (a.read(row), b.read(row));
                        Ok(<$s>::of(if a.is_null() || b.is_null() {
                            <$t>::NULL
                        } else {
                            add::<IS_SUB, _>(a, b)
                        }))
                    })
                }));
            }
            let (power_a, power_b) = (<$t>::pow10(up_a), <$t>::pow10(up_b));
            reading!(a, $t, [$($cells),*], |a| reading!(b, $t, [$($cells),*], |b| {
                rows::<$s>(cx, out, is_scalar, |row| {
                    let (a, b): ($t, $t) = (a.read(row), b.read(row));
                    Ok(<$s>::of(if a.is_null() || b.is_null() {
                        <$t>::NULL
                    } else {
                        // the operand of the larger scale has no zeros to append
                        let a = if up_a > 0 { a.times_pow10(power_a) } else { a };
                        let b = if up_b > 0 { b.times_pow10(power_b) } else { b };
                        add::<IS_SUB, _>(a, b)
                    }))
                })
            }))
        }};
    }
    match cx.ty.fixed_width() {
        Some(16) if is_wide => wide!(i128, [u64; 2], [W64, W128]),
        Some(32) if is_wide => wide!(I256, [u64; 4], [W128, W256]),
        _ if up_a > 0 => {
            let formula = Sum::<IS_SUB, SCALED_A>(i64::pow10(up_a));
            lanes2(cx, a, b, out, false, formula)
        }
        _ if up_b > 0 => {
            let formula = Sum::<IS_SUB, SCALED_B>(i64::pow10(up_b));
            lanes2(cx, a, b, out, false, formula)
        }
        _ => lanes2(cx, a, b, out, false, Sum::<IS_SUB, UNSCALED>(1)),
    }
}

/// A sum of 76 digits whose operands can need more.
fn checked_sum<const IS_SUB: bool>(
    cx: &mut Cx,
    a: Operand,
    b: Operand,
    out: &mut Vector,
) -> KernelResult<()> {
    let is_scalar = a.is_scalar() && b.is_scalar();
    let scale = a.scale.max(b.scale);
    let (up_a, up_b) = (scale - a.scale, scale - b.scale);
    let operator = if IS_SUB { SUB } else { ADD };
    let scaled = |v: I256, k: u32| -> Result<I256, RowError> {
        if k == 0 {
            return Ok(v);
        }
        Ok(scale_up(v.magnitude(), k, operator)?.signed(v.is_negative()))
    };
    reading!(a, I256, [W128, W256], |a| reading!(
        b,
        I256,
        [W128, W256],
        |b| {
            rows::<[u64; 4]>(cx, out, is_scalar, |row| {
                let (a, b): (I256, I256) = (a.read(row), b.read(row));
                if a.is_null() || b.is_null() {
                    return Ok(I256::NULL.words());
                }
                let (a, b) = (scaled(a, up_a)?, scaled(b, up_b)?);
                // both have at most 76 digits, so 256 bits hold their sum
                let sum = if IS_SUB { a.sub(b) } else { a.add(b) };
                if sum.magnitude() >= pow10(MAX_DIGITS) {
                    return Err(error(operator, Message::SumPrecision, 0));
                }
                Ok(sum.words())
            })
        }
    ))
}

/// `a * b` where neither is NULL, exactly.
trait Product<B>: Class {
    fn times(self, b: B) -> I256;
}

impl Product<i64> for i64 {
    #[inline(always)]
    fn times(self, b: i64) -> I256 {
        I256::of(self as i128 * b as i128)
    }
}

impl Product<i64> for i128 {
    #[inline(always)]
    fn times(self, b: i64) -> I256 {
        mul_wide_64(self.unsigned_abs(), b.unsigned_abs()).signed((self < 0) != (b < 0))
    }
}

impl Product<i128> for i64 {
    #[inline(always)]
    fn times(self, b: i128) -> I256 {
        b.times(self)
    }
}

impl Product<i128> for i128 {
    #[inline(always)]
    fn times(self, b: i128) -> I256 {
        mul_wide(self.unsigned_abs(), b.unsigned_abs()).signed((self < 0) != (b < 0))
    }
}

fn product(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (Operand::of(cx, args, 0)?, Operand::of(cx, args, 1)?);
    let is_scalar = a.is_scalar() && b.is_scalar();
    if !is_exact_product(digits(args, 0)?, digits(args, 1)?) {
        return checked_product(cx, a, b, out);
    }
    macro_rules! exact {
        ($a:ty, [$($cells_a:ident),*], $b:ty, [$($cells_b:ident),*]) => {
            reading!(a, $a, [$($cells_a),*], |a| reading!(b, $b, [$($cells_b),*], |b| {
                rows::<[u64; 4]>(cx, out, is_scalar, |row| {
                    let (a, b): ($a, $b) = (a.read(row), b.read(row));
                    Ok(if a.is_null() || b.is_null() {
                        I256::NULL
                    } else {
                        a.times(b)
                    }
                    .words())
                })
            }))
        };
    }
    // the digits of an exact product leave neither factor more than 128 bits
    // but where the other has a few: those take the checked product
    match (args.get(0)?.width(), args.get(1)?.width()) {
        (..=8, ..=8) => exact!(i64, [W32, W64], i64, [W32, W64]),
        (..=8, 16) => exact!(i64, [W64], i128, [W128]),
        (16, ..=8) => exact!(i128, [W128], i64, [W64]),
        (16, 16) => exact!(i128, [W128], i128, [W128]),
        _ => checked_product(cx, a, b, out),
    }
}

/// A product whose digits or whose scale can exceed those of a decimal.
fn checked_product(cx: &mut Cx, a: Operand, b: Operand, out: &mut Vector) -> KernelResult<()> {
    let is_scalar = a.is_scalar() && b.is_scalar();
    let scale = a.scale + b.scale;
    reading!(a, I256, [W256], |a| reading!(b, I256, [W256], |b| {
        rows::<[u64; 4]>(cx, out, is_scalar, |row| {
            let (a, b): (I256, I256) = (a.read(row), b.read(row));
            if a.is_null() || b.is_null() {
                return Ok(I256::NULL.words());
            }
            if scale > MAX_DIGITS {
                return Err(error(MUL, Message::InvalidScale, scale as i64));
            }
            let (x, y) = (a.magnitude(), b.magnitude());
            match x.checked_mul(y) {
                Some(product) if product < pow10(MAX_DIGITS) => {
                    Ok(product.signed(a.is_negative() != b.is_negative()).words())
                }
                product => Err(product_overflow(product, y)),
            }
        })
    }))
}

/// The failure of a product of more than 76 digits. Java multiplies by the
/// width of the second factor, which the message of a product past 255 bits
/// names.
#[cold]
fn product_overflow(product: Option<U256>, b: U256) -> RowError {
    if product.is_some_and(|product| product.hi >> 127 == 0) {
        return error(MUL, Message::ProductPrecision, 0);
    }
    let widths = if b.hi >> 63 != 0 {
        256_256
    } else if b.hi != 0 || b.lo >> 127 != 0 {
        256_128
    } else if b.lo >> 63 != 0 {
        128_128
    } else {
        256_064
    };
    error(MUL, Message::ProductCapacity, widths)
}

/// Whether Java's division refuses to rescale one operand by `10^delta`,
/// whatever the values: the scale it would reach is that of no decimal.
fn is_scale_refused(scale: u32, up: u32) -> bool {
    up > 0 && scale + up >= MAX_DIGITS
}

/// The quotient, rounded half to even, at the scale of the result.
fn quotient(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (Operand::of(cx, args, 0)?, Operand::of(cx, args, 1)?);
    let is_scalar = a.is_scalar() && b.is_scalar();
    // a / 10^sa / (b / 10^sb) * 10^s = a * 10^(s + sb) / (b * 10^sa)
    let (raised, lowered) = (cx.ty.decimal_scale() + b.scale, a.scale);
    let (up_a, up_b) = (
        raised.saturating_sub(lowered),
        lowered.saturating_sub(raised),
    );
    let is_refused = is_scale_refused(a.scale, up_a) || is_scale_refused(b.scale, up_b);
    let divide = |a: I256, b: I256, divisor: &Divisor| -> Result<I256, RowError> {
        let dividend = scale_up(a.magnitude(), up_a, DIV)?;
        if divisor.is_zero() {
            return Err(error(DIV, Message::DivisionByZero, 0));
        }
        let (quotient, remainder) = divisor.div_rem(dividend);
        // no branch: either way is as likely
        let half = compare_half(remainder, divisor.value());
        let is_up = half.is_gt() | half.is_eq() & quotient.is_odd();
        let rounded = quotient.wrapping_add(U256::of(is_up as u128));
        Ok(rounded.signed(a.is_negative() != b.is_negative()))
    };
    let quotient_of = |a: I256, b: I256| -> Result<[u64; 4], RowError> {
        if a.is_null() || b.is_null() {
            return Ok(I256::NULL.words());
        }
        if is_refused {
            return Err(error(DIV, Message::DivisionScale, 0));
        }
        let divisor = Divisor::of(scale_up(b.magnitude(), up_b, DIV)?);
        Ok(divide(a, b, &divisor)?.words())
    };
    let (power_a, power_b) = (vectors::power(up_a), vectors::power(up_b));
    let is_done = !is_refused
        && small::<[u64; 4], 2>(
            cx,
            [a, b],
            out,
            #[inline(always)]
            |[a, b]| {
                let (x, y) = (a.times(power_a), b.times(power_b));
                // no number for a divisor zero
                let quotient = (x.value / y.value).round_ties_even();
                let is_known = x.is_known & y.is_known;
                vectors::stored::<[u64; 4]>(quotient, is_known, a.is_null | b.is_null)
            },
            |row| quotient_of(a.cells.at(row), b.cells.at(row)),
        )?;
    if is_done {
        return Ok(());
    }
    if let (Cells::Same(b), false) = (b.cells, is_refused || is_scalar) {
        // one divisor for the batch: its reciprocal serves every row
        if !b.is_null() {
            if let Ok(value) = scale_up(b.magnitude(), up_b, DIV) {
                let divisor = Divisor::prepared(value);
                return reading!(a, I256, [W128], |a| {
                    rows::<[u64; 4]>(cx, out, false, |row| {
                        let a: I256 = a.read(row);
                        if a.is_null() {
                            return Ok(a.words());
                        }
                        Ok(divide(a, b, &divisor)?.words())
                    })
                });
            }
        }
    }
    reading!(a, I256, [W128], |a| reading!(b, I256, [W128], |b| {
        rows::<[u64; 4]>(cx, out, is_scalar, |row| {
            quotient_of(a.read(row), b.read(row))
        })
    }))
}

/// The remainder of the 64-bit class, whose operands multiply by powers of
/// ten first.
#[derive(Copy, Clone)]
struct Remainder(i64, i64);

impl Formula<2> for Remainder {
    type R = i64;

    #[inline(always)]
    fn apply(self, [a, b]: [V<i64>; 2]) -> (V<i64>, u64) {
        let is_null = a.simd_eq(splat(NULL)) | b.simd_eq(splat(NULL));
        let (power_a, power_b) = (self.0, self.1);
        let is_valid = is_null | b.simd_ne(splat(0));
        let value = if cfg!(target_arch = "aarch64") {
            // its products of longs and its divisions are scalar
            let value = per_lane2(a, b, |a, b| {
                a.wrapping_mul(power_a)
                    .checked_rem(b.wrapping_mul(power_b))
                    .unwrap_or(0)
            });
            is_null.select(splat(NULL), value)
        } else {
            let (a, b) = (a * splat(power_a), b * splat(power_b));
            rem_long(a, b, is_null | !is_valid, NULL)
        };
        (value, is_valid.to_bitmask())
    }

    fn error(self, _: [i64; 2]) -> RowError {
        error(REM, Message::DivisionByZero, 0)
    }
}

fn remainder(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (Operand::of(cx, args, 0)?, Operand::of(cx, args, 1)?);
    let is_scalar = a.is_scalar() && b.is_scalar();
    let scale = a.scale.max(b.scale);
    let (up_a, up_b) = (scale - a.scale, scale - b.scale);
    let width = out.width();
    if width <= 8 && common_digits(digits(args, 0)?, digits(args, 1)?) <= DIGITS_64 {
        let formula = Remainder(i64::pow10(up_a), i64::pow10(up_b));
        return lanes2(cx, a, b, out, true, formula);
    }
    if width <= 16 {
        let (power_a, power_b) = (i128::pow10(up_a), i128::pow10(up_b));
        return storing!(width, S => reading!(a, i128, [W128], |a| reading!(b, i128, [W128], |b| {
            rows(cx, out, is_scalar, |row| {
                let (a, b): (i128, i128) = (a.read(row), b.read(row));
                if a.is_null() || b.is_null() {
                    return Ok(S::of(i128::NULL));
                }
                if b == 0 {
                    return Err(error(REM, Message::DivisionByZero, 0));
                }
                let (a, b) = (a.times_pow10(power_a), b.times_pow10(power_b));
                Ok(S::of(match (i64::try_from(a), i64::try_from(b)) {
                    // the division instruction of the CPU
                    (Ok(a), Ok(b)) => a.wrapping_rem(b) as i128,
                    _ => a.wrapping_rem(b),
                }))
            })
        })));
    }
    // Java computes a - trunc(a / b) * b, which fails where its division does
    let is_refused = is_scale_refused(a.scale, up_a) || is_scale_refused(b.scale, up_b);
    reading!(a, I256, [W256], |a| reading!(b, I256, [W256], |b| {
        rows::<[u64; 4]>(cx, out, is_scalar, |row| {
            let (a, b): (I256, I256) = (a.read(row), b.read(row));
            if a.is_null() || b.is_null() {
                return Ok(I256::NULL.words());
            }
            if b.is_zero() {
                return Err(error(REM, Message::DivisionByZero, 0));
            }
            if is_refused {
                return Err(error(REM, Message::DivisionScale, 0));
            }
            let dividend = scale_up(a.magnitude(), up_a, REM)?;
            let divisor = scale_up(b.magnitude(), up_b, REM)?;
            let (_, remainder) = Divisor::of(divisor).div_rem(dividend);
            Ok(remainder.signed(a.is_negative()).words())
        })
    }))
}

/// The digits and the scale of the type of argument `index`.
fn digits(args: &Args, index: usize) -> KernelResult<(u32, u32)> {
    let ty = args.ty(index)?;
    digits_of(ty).ok_or_else(|| KernelError::invalid(format!("{ty} is no decimal operand")))
}
