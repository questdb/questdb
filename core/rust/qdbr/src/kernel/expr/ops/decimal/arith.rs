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
//!
//! The digits of the factors pick the multiplication. The times are those of a
//! row on an Apple M4 Pro, the instructions those of the loop on AVX2:
//!
//! - Factors of 9 digits: 32 by 32 bits to 64, one instruction for two or more
//!   rows; 0.20 ns, 2.0 instructions.
//! - A product of 18 digits: 64 bits by 64, which only AVX-512 has. NEON computes
//!   it in 0.31 ns from halves and the scalar registers in 0.28, which is too
//!   little to give up the vectors of the other tiers; 3.8 instructions.
//! - A product of 38 digits: 64 by 64 bits to 128. The scalar registers take two
//!   instructions for it, 0.4 ns with NULL; vectors of four rows or more take
//!   four products of halves, 9.6 instructions a row against 12 to 16.
//! - Wider products take four multiplications of halves in scalar registers, with
//!   their signs: 128 by 64 bits in 0.65 ns, 128 by 128 in 1.1. The magnitudes and
//!   a negation took twice as long.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, RowError};
use crate::kernel::expr::ops::blocks::{each_word, Words};
use crate::kernel::expr::ops::division::rem_long;
use crate::kernel::expr::ops::kernels::{per_lane2, splat, V};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Op, Role};
use crate::kernel::expr::vector::Vector;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Select, StdFloat};

use super::operand::{
    digits_of, form, in_class, in_narrowest_class, Cells, Class, Longs, Operand, Stored, Width,
    DIGITS_128, DIGITS_32, DIGITS_64, NULL,
};
use super::strips::{compute, compute_all, compute_pairs, compute_rows, compute_watched};
use super::vectors::{self, magnitude, negate, Small};
use super::wide::{compare_half, mul_wide, pow10, Divisor, I256, MAX_DIGITS, U256};
use super::{decimal_arg, guarded, weighed, widest};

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
    let unary: Option<KernelFn> = match raw.name {
        "ABS_DECIMAL" => Some(sign::<ABS>),
        "NEG_DECIMAL" => Some(sign::<NEG>),
        "SIGN_DECIMAL" => Some(sign::<SIGN>),
        _ => None,
    };
    if let Some(run) = unary {
        if raw.args.len() != 1 || !raw.ty.is_decimal() {
            return Ok(None);
        }
        let Some(_) = decimal_arg(raw, cx, 0, conversions)? else {
            return Ok(None);
        };
        // ABS and NEG keep the type of their argument
        if raw.name != "SIGN_DECIMAL" && cx.arg(raw, 0)?.declared != raw.declared {
            return Ok(None);
        }
        let kernel = Kernel::new(run, false)
            .of_role(Role::AnyStorage)
            .taking_compact();
        return Ok(Some(Op::Kernel(weighed(kernel, widest(raw, cx)?))));
    }
    let (operator, run): (u8, KernelFn) = match raw.name {
        "ADD_DECIMAL" => (ADD, sum::<false>),
        "SUB_DECIMAL" => (SUB, sum::<true>),
        "MUL_DECIMAL" => (MUL, product),
        "DIV_DECIMAL" => (DIV, quotient),
        "REM_DECIMAL" => (REM, remainder),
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
    let (precision, scale) = (
        raw.declared.decimal_precision(),
        raw.declared.decimal_scale(),
    );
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
            product_digits(a, b).is_none(),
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
    let mut kernel = Kernel::new(run, can_fail).taking_compact();
    if !can_fail {
        kernel = kernel.of_role(Role::AnyStorage);
    }
    guarded(weighed(kernel, widest(raw, cx)?), left).map(Some)
}

/// The digits that two decimals of the given digits and scales have at the
/// larger of the scales.
pub fn common_digits(a: (u32, u32), b: (u32, u32)) -> u32 {
    a.0.saturating_sub(a.1).max(b.0.saturating_sub(b.1)) + a.1.max(b.1)
}

/// The most digits of a sum of values of the digits and the scales `a` and `b`,
/// at the larger scale.
pub fn sum_digits(a: (u32, u32), b: (u32, u32)) -> u32 {
    common_digits(a, b) + 1
}

/// Whether a sum of `precision` digits holds every sum of values of the
/// digits and the scales `a` and `b`, as `DecimalDigits.isExact` tells: Java
/// adds decimals of up to 64 bits in 18 digits, and others in 76.
fn is_exact_sum(a: (u32, u32), b: (u32, u32), precision: u32) -> bool {
    sum_digits(a, b) <= precision
}

/// The most digits of a product of values of the digits and the scales `a` and
/// `b`, at the sum of the scales, or `None` where a decimal has no room for one.
pub fn product_digits(a: (u32, u32), b: (u32, u32)) -> Option<u32> {
    let digits = a.0 + b.0;
    (digits <= MAX_DIGITS && a.1 + b.1 <= MAX_DIGITS).then_some(digits)
}

const ABS: u8 = 0;
const NEG: u8 = 1;
const SIGN: u8 = 2;

/// SIGN of values of one lane, of which NULL is the smallest, as the storage of
/// a digit.
macro_rules! signum {
    ($a:expr) => {{
        let a = $a;
        // masks narrow for less than numbers, and are minus one in their lanes
        let (is_negative, is_positive) = (a.simd_lt(splat(0)), a.simd_gt(splat(0)));
        let sign = is_negative.cast::<i8>().to_simd() - is_positive.cast::<i8>().to_simd();
        Longs {
            value: sign.cast(),
            is_null: a.simd_eq(splat(Class::NULL)).cast(),
        }
    }};
}

/// SIGN of a wide decimal.
#[inline(always)]
fn signum_of_words<const W: usize>(a: Words<W>) -> Longs {
    let mut bits = splat(0);
    each_word::<W>(
        #[inline(always)]
        |word| bits |= a[word],
    );
    let sign = a[0].cast::<i64>().simd_lt(splat(0)).cast::<i8>().to_simd() | splat(1);
    let is_zero = bits.simd_eq(splat(0)).cast::<i8>();
    Longs {
        value: is_zero.select(splat(0), sign).cast(),
        is_null: vectors::is_null(a),
    }
}

fn sign<const OP: u8>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = [Operand::of(cx, args, 0)?];
    macro_rules! each {
        ($t:ty, |$a:ident: $lanes:ty| $signum:expr, $magnitude:expr, $negated:expr) => {
            if OP == SIGN {
                compute_all::<$t, i8, 1>(
                    cx,
                    a,
                    out,
                    #[inline(always)]
                    move |[$a]: [$lanes; 1]| i8::lanes_of($signum),
                )
            } else {
                compute_all::<$t, $t, 1>(
                    cx,
                    a,
                    out,
                    #[inline(always)]
                    // NULL, the smallest value, is its own magnitude
                    move |[$a]: [$lanes; 1]| if OP == ABS { $magnitude } else { $negated },
                )
            }
        };
    }
    if OP != SIGN && args.get(0)?.is_compact() {
        // which the magnitudes are as well
        out.try_compact();
    }
    match a[0].width() {
        ..=4 => each!(i32, |a: V<i32>| signum!(a), a.abs(), -a),
        8 => each!(i64, |a: V<i64>| signum!(a), a.abs(), -a),
        16 => each!(
            i128,
            |a: Words<2>| signum_of_words(a),
            magnitude(a),
            negate(a)
        ),
        _ => each!(
            I256,
            |a: Words<4>| signum_of_words(a),
            magnitude(a),
            negate(a)
        ),
    }
}

/// Which operand of a sum multiplies by a power of ten first.
const NEITHER: u8 = 0;
const LEFT: u8 = 1;
const RIGHT: u8 = 2;

/// `a + b` or `a - b` of operands of the class `T` in 64 bits, one of them times
/// `power`, which `T` holds.
#[inline(always)]
fn long_sum<T: Class, const IS_SUB: bool, const SCALED: u8>(
    cx: &mut Cx,
    operands: [Operand; 2],
    out: &mut Vector,
    power: T,
) -> KernelResult<()> {
    let power = power.i64();
    compute_pairs::<T, i64>(
        cx,
        operands,
        out,
        #[inline(always)]
        move |a, b| {
            let (a, b): (Longs, Longs) = (form::<T, _>(a), form::<T, _>(b));
            let is_null = a.is_null | b.is_null;
            let (a, b) = match SCALED {
                LEFT => (factor::<T>(a.value) * factor::<T>(splat(power)), b.value),
                RIGHT => (a.value, factor::<T>(b.value) * factor::<T>(splat(power))),
                _ => (a.value, b.value),
            };
            Longs { value: if IS_SUB { a - b } else { a + b }, is_null }.or_null()
        },
    )
}

/// Values of the class `T` as factors: a vector multiplies two of 32 bits into 64
/// in one instruction, but has none, or a slow one, for two of 64.
#[inline(always)]
fn factor<T: Class>(value: V<i64>) -> V<i64> {
    if size_of::<T>() <= size_of::<i32>() {
        value.cast::<i32>().cast()
    } else {
        value
    }
}

/// `a + b` or `a - b` of a class that holds it, where neither is NULL.
#[inline(always)]
fn add<const IS_SUB: bool, T: Class>(a: T, b: T) -> T {
    if IS_SUB {
        a.sub(b)
    } else {
        a.add(b)
    }
}

/// `a + b` or `a - b` of a wide class that holds it, each times a power of ten,
/// one of which is 1.
fn scaled_sum<T: Class, const IS_SUB: bool>(
    cx: &mut Cx,
    operands: [Operand; 2],
    out: &mut Vector,
    [up_a, up_b]: [u32; 2],
) -> KernelResult<()> {
    let (power_a, power_b) = (T::pow10(up_a), T::pow10(up_b));
    compute_rows::<T, T, 2>(
        cx,
        operands,
        out,
        #[inline(always)]
        move |[a, b]| {
            if a.has_null(b) {
                return Ok(T::NULL);
            }
            // the operand of the larger scale has no zeros to append
            let a = if up_a > 0 { a.times_pow10(power_a) } else { a };
            let b = if up_b > 0 { b.times_pow10(power_b) } else { b };
            Ok(add::<IS_SUB, _>(a, b))
        },
    )
}

/// How a compact sum multiplies operand `index` of the scale `scale` first, see [`compact_sum`]:
/// the zeros to append, or `None` where it cannot take the operand.
fn compact_term(args: &Args, index: usize, scale: u32) -> KernelResult<Option<u32>> {
    let vector = args.get(index)?;
    let (digits, own) = digits(args, index)?;
    let up = scale - own;
    let is_taken = if vector.is_compact() {
        up == 0
    } else {
        digits + up <= DIGITS_64
    };
    Ok(is_taken.then_some(up))
}

/// `a + b` or `a - b` in 64 bits, although its type has more, or false where it needs more.
/// Operands may span the full compact 64-bit range (`i64::MIN + 1..=i64::MAX`), so overflow is
/// detected directly from two's-complement sign bits and the `NULL` (`i64::MIN`) sentinel.
fn compact_sum<const IS_SUB: bool>(
    cx: &mut Cx,
    operands: [Operand; 2],
    out: &mut Vector,
    [up_a, up_b]: [u32; 2],
) -> KernelResult<bool> {
    let (power_a, power_b) = (splat(i64::pow10(up_a)), splat(i64::pow10(up_b)));
    macro_rules! watched {
        (|$a:ident, $b:ident| $scaled:expr) => {
            compute_watched(
                cx,
                operands,
                out,
                #[inline(always)]
                move |$a, $b| {
                    let is_null = $a.simd_eq(splat(NULL)) | $b.simd_eq(splat(NULL));
                    let (a, b) = $scaled;
                    let sum = if IS_SUB { a - b } else { a + b };
                    // Signed 64-bit overflow sets bit 63; a non-overflowing sum equal to `NULL`
                    // (`i64::MIN`) also cannot be represented as a non-NULL compact value.
                    let overflow = if IS_SUB {
                        (a ^ b) & (a ^ sum)
                    } else {
                        (a ^ sum) & (b ^ sum)
                    };
                    let is_null_sum = sum.simd_eq(splat(NULL)).to_simd();
                    let is_past = is_null.select(splat(0), overflow | is_null_sum);
                    (is_null.select(splat(NULL), sum), [is_past])
                },
                #[inline(always)]
                |[is_past]| is_past >= 0,
            )
        };
    }
    match (up_a, up_b) {
        (0, 0) => watched!(|a, b| (a, b)),
        (_, 0) => watched!(|a, b| (a * power_a, b)),
        _ => watched!(|a, b| (a, b * power_b)),
    }
}

/// Maximum bit sum for compact 64-bit multiplication, see [`compact_product`].
const COMPACT_BITS: u32 = 62;

fn sum<const IS_SUB: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (Operand::of(cx, args, 0)?, Operand::of(cx, args, 1)?);
    if !(a.is_scalar() && b.is_scalar()) {
        let scale = a.scale.max(b.scale);
        let ups = (compact_term(args, 0, scale)?, compact_term(args, 1, scale)?);
        if let (Some(up_a), Some(up_b)) = ups {
            if out.try_compact() {
                if compact_sum::<IS_SUB>(cx, [a, b], out, [up_a, up_b])? {
                    return Ok(());
                }
                out.refuse_compact();
            }
        }
    }
    let digits = common_digits(digits(args, 0)?, digits(args, 1)?);
    if digits >= MAX_DIGITS {
        return checked_sum::<IS_SUB>(cx, [a, b], out);
    }
    let scale = a.scale.max(b.scale);
    let ((a, up_a), (b, up_b)) = (a.at_scale(scale), b.at_scale(scale));
    let (operands, up) = ([a, b], [up_a, up_b]);
    let is_scaled = up != [0, 0];
    let is_int = a.width().max(b.width()) <= 4 && up_a.max(up_b) <= DIGITS_32;
    macro_rules! long_sum {
        ($t:ty) => {
            match up {
                [0, 0] => long_sum::<$t, IS_SUB, NEITHER>(cx, operands, out, 1),
                [_, 0] => long_sum::<$t, IS_SUB, LEFT>(cx, operands, out, <$t>::pow10(up_a)),
                _ => long_sum::<$t, IS_SUB, RIGHT>(cx, operands, out, <$t>::pow10(up_b)),
            }
        };
    }
    // 64 bits hold the sum of two values of 18 digits, and 128 bits that of two
    // of 37, not of 38
    let width = if digits > DIGITS_64 {
        if digits < DIGITS_128 {
            Width::W128
        } else {
            Width::W256
        }
    } else if is_int {
        Width::W32
    } else {
        Width::W64
    };
    match width {
        Width::W32 => long_sum!(i32),
        Width::W64 => long_sum!(i64),
        Width::W128 if is_scaled => scaled_sum::<i128, IS_SUB>(cx, operands, out, up),
        Width::W128 => compute_all::<i128, i128, 2>(
            cx,
            operands,
            out,
            #[inline(always)]
            move |[a, b]| vectors::sum::<IS_SUB, 2>(a, b),
        ),
        Width::W256 if is_scaled => scaled_sum::<I256, IS_SUB>(cx, operands, out, up),
        Width::W256 => compute_all::<I256, I256, 2>(
            cx,
            operands,
            out,
            #[inline(always)]
            move |[a, b]| vectors::sum::<IS_SUB, 4>(a, b),
        ),
    }
}

/// A sum of 76 digits whose operands can need more.
fn checked_sum<const IS_SUB: bool>(
    cx: &mut Cx,
    operands: [Operand; 2],
    out: &mut Vector,
) -> KernelResult<()> {
    let [a, b] = operands;
    let scale = a.scale.max(b.scale);
    let (up_a, up_b) = (scale - a.scale, scale - b.scale);
    let operator = if IS_SUB { SUB } else { ADD };
    let scaled = |v: I256, k: u32| -> Result<I256, RowError> {
        if k == 0 {
            return Ok(v);
        }
        Ok(scale_up(v.magnitude(), k, operator)?.signed(v.is_negative()))
    };
    compute_rows::<I256, I256, 2>(cx, operands, out, move |[a, b]| {
        if a.has_null(b) {
            return Ok(I256::NULL);
        }
        // both have at most 76 digits, so 256 bits hold their sum
        let sum = add::<IS_SUB, _>(scaled(a, up_a)?, scaled(b, up_b)?);
        if sum.magnitude() >= pow10(MAX_DIGITS) {
            return Err(error(operator, Message::SumPrecision, 0));
        }
        Ok(sum)
    })
}

/// `a * b` of operands of the class `T` in 64 bits, which hold it. The class
/// `FACTOR` holds the values of both.
fn long_product<T: Class, FACTOR: Class>(
    cx: &mut Cx,
    operands: [Operand; 2],
    out: &mut Vector,
) -> KernelResult<()> {
    compute_pairs::<T, i64>(
        cx,
        operands,
        out,
        #[inline(always)]
        move |a, b| {
            let (a, b): (Longs, Longs) = (form::<T, _>(a), form::<T, _>(b));
            Longs {
                value: factor::<FACTOR>(a.value) * factor::<FACTOR>(b.value),
                is_null: a.is_null | b.is_null,
            }
            .or_null()
        },
    )
}

/// `a * b` of operands of the class `T` in the class `R`, which holds it, as
/// `multiply` computes it, whatever it does with NULL.
fn wide_product<T: Class, R: Class>(
    cx: &mut Cx,
    operands: [Operand; 2],
    out: &mut Vector,
    multiply: impl Fn(T, T) -> R + Copy,
) -> KernelResult<()> {
    compute_rows::<T, R, 2>(
        cx,
        operands,
        out,
        #[inline(always)]
        move |[a, b]| {
            let product = multiply(a, b);
            // no branch: the product costs less than a wrong guess
            Ok(if a.has_null(b) { R::NULL } else { product })
        },
    )
}

/// The bits of the smallest power of two that is no less than the magnitude of any value whose
/// [`magnitude_bits`] are among `bits`.
#[inline(always)]
fn bits_of(bits: i64) -> u32 {
    i64::BITS - bits.leading_zeros()
}

/// `a * b` in 64 bits, although its type has more, or false where a product might need more: a
/// value is below 2^p, and one of the other operand below 2^q, and p + q is at most
/// [`COMPACT_BITS`]. The loops find p and q as they multiply, for a strip of rows.
fn compact_product(cx: &mut Cx, operands: [Operand; 2], out: &mut Vector) -> KernelResult<bool> {
    // most numbers are neither negative nor NULL, nor have more than 32 bits, of which a vector
    // multiplies two in one instruction
    let is_small = compute_watched(
        cx,
        operands,
        out,
        #[inline(always)]
        |a, b| {
            let low = |x: V<i64>| x.cast::<u32>().cast::<u64>();
            ((low(a) * low(b)).cast(), [a, b])
        },
        #[inline(always)]
        |[a, b]| {
            let (a, b) = (bits_of(a), bits_of(b));
            a.max(b) <= u32::BITS && a + b <= COMPACT_BITS
        },
    )?;
    if is_small {
        return Ok(true);
    }
    compute_watched(
        cx,
        operands,
        out,
        #[inline(always)]
        |a, b| {
            let is_null = a.simd_eq(splat(NULL)) | b.simd_eq(splat(NULL));
            // the magnitude, or one less for a negative value
            let bits = |x: V<i64>| is_null.select(splat(0), x ^ (x >> splat(63)));
            (is_null.select(splat(NULL), a * b), [bits(a), bits(b)])
        },
        #[inline(always)]
        |[a, b]| bits_of(a) + bits_of(b) <= COMPACT_BITS,
    )
}

fn product(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let operands = [Operand::of(cx, args, 0)?, Operand::of(cx, args, 1)?];
    let (digits_a, digits_b) = (digits(args, 0)?, digits(args, 1)?);
    let is_long = operands.iter().all(|operand| operand.width() <= 8);
    let is_shared = operands.iter().all(Operand::is_scalar);
    // a scale that no decimal has fails with every row
    if is_long && !is_shared && digits_a.1 + digits_b.1 <= MAX_DIGITS && out.try_compact() {
        if compact_product(cx, operands, out)? {
            return Ok(());
        }
        out.refuse_compact();
    }
    let Some(most) = product_digits(digits_a, digits_b) else {
        return checked_product(cx, operands, out);
    };
    let widths = (operands[0].width(), operands[1].width());
    let is_small = digits_a.0.max(digits_b.0) <= DIGITS_32;
    let by_long = |a: i128, b: i128| I256::product_64(a, b as i64);
    match (most, widths) {
        (0..=DIGITS_64, (..=4, ..=4)) if is_small => long_product::<i32, i32>(cx, operands, out),
        (0..=DIGITS_64, _) if is_small => long_product::<i64, i32>(cx, operands, out),
        (_, (..=8, ..=8)) if out.width() == size_of::<I256>() && !vectors::multiplies(cx.tier) => {
            // in the storage of the result, which needs no conversion then
            compute_rows::<i64, I256, 2>(
                cx,
                operands,
                out,
                #[inline(always)]
                |[a, b]| {
                    let is_null = a.has_null(b);
                    Ok(widened(if is_null {
                        i128::NULL
                    } else {
                        a as i128 * b as i128
                    }))
                },
            )
        }
        (0..=DIGITS_64, _) => long_product::<i64, i64>(cx, operands, out),
        (_, (..=8, ..=8)) if vectors::multiplies(cx.tier) => compute_pairs::<i64, i128>(
            cx,
            operands,
            out,
            #[inline(always)]
            move |a, b| vectors::product(form::<i64, _>(a), form::<i64, _>(b)),
        ),
        (_, (..=8, ..=8)) => wide_product::<i64, i128>(
            cx,
            operands,
            out,
            #[inline(always)]
            |a, b| a as i128 * b as i128,
        ),
        (0..=DIGITS_128, _) => wide_product(cx, operands, out, i128::wrapping_mul),
        // the digits leave neither factor more than 128 bits but where the
        // other has a few: those take the checked product
        (_, (..=8, 16)) => {
            let [a, b] = operands;
            wide_product(cx, [b, a], out, by_long)
        }
        (_, (16, ..=8)) => wide_product(cx, operands, out, by_long),
        (_, (16, 16)) => wide_product(cx, operands, out, I256::product),
        _ => checked_product(cx, operands, out),
    }
}

/// A product of two longs in 256 bits. NULL alone has two highest bits that
/// differ, which gives its words without a comparison.
#[inline(always)]
fn widened(product: i128) -> I256 {
    let value = (product << 1) >> 1;
    let null = product & i128::NULL;
    I256 {
        hi: null | (value >> 127) & i128::MAX,
        lo: value as u128,
    }
}

/// A product whose digits or whose scale can exceed those of a decimal.
fn checked_product(cx: &mut Cx, operands: [Operand; 2], out: &mut Vector) -> KernelResult<()> {
    let scale = operands[0].scale + operands[1].scale;
    compute_rows::<I256, I256, 2>(cx, operands, out, move |[a, b]| {
        if a.has_null(b) {
            return Ok(I256::NULL);
        }
        if scale > MAX_DIGITS {
            return Err(error(MUL, Message::InvalidScale, scale as i64));
        }
        let (x, y) = (a.magnitude(), b.magnitude());
        match x.checked_mul(y) {
            Some(product) if product < pow10(MAX_DIGITS) => {
                Ok(product.signed(a.is_negative() != b.is_negative()))
            }
            product => Err(product_overflow(product, y)),
        }
    })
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

/// A division, rounded half to even at the scale of its result.
#[derive(Copy, Clone)]
struct Quotient {
    /// The powers of ten the operands multiply by: `a / 10^sa / (b / 10^sb) *
    /// 10^s` is `a * 10^(s + sb) / (b * 10^sa)`, less the zeros both have.
    up_a: u32,
    up_b: u32,
    is_refused: bool,
}

impl Quotient {
    fn of(a: &Operand, b: &Operand, scale: u32) -> Self {
        let (raised, lowered) = (scale + b.scale, a.scale);
        let (up_a, up_b) = (
            raised.saturating_sub(lowered),
            lowered.saturating_sub(raised),
        );
        let is_refused = is_scale_refused(a.scale, up_a) || is_scale_refused(b.scale, up_b);
        Self { up_a, up_b, is_refused }
    }

    fn divisor(self, b: I256) -> Result<U256, RowError> {
        scale_up(b.magnitude(), self.up_b, DIV)
    }

    /// `a / b`, whose rescaled magnitude `divisor` divides by.
    #[inline(always)]
    fn divide(self, a: I256, b: I256, divisor: &Divisor) -> Result<I256, RowError> {
        let dividend = scale_up(a.magnitude(), self.up_a, DIV)?;
        if divisor.is_zero() {
            return Err(error(DIV, Message::DivisionByZero, 0));
        }
        let (quotient, remainder) = divisor.div_rem(dividend);
        // no branch: either way is as likely
        let half = compare_half(remainder, divisor.value());
        let is_up = half.is_gt() | half.is_eq() & quotient.is_odd();
        let rounded = quotient.wrapping_add(U256::of(is_up as u128));
        Ok(rounded.signed(a.is_negative() != b.is_negative()))
    }

    #[inline(always)]
    fn compute(self, a: I256, b: I256) -> Result<I256, RowError> {
        if a.has_null(b) {
            return Ok(I256::NULL);
        }
        if self.is_refused {
            return Err(error(DIV, Message::DivisionScale, 0));
        }
        self.divide(a, b, &Divisor::of(self.divisor(b)?))
    }
}

fn quotient(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (Operand::of(cx, args, 0)?, Operand::of(cx, args, 1)?);
    let quotient = Quotient::of(&a, &b, cx.ty.decimal_scale());
    // NaN leaves every row to the scalar code, which refuses them
    let power = |up| {
        if quotient.is_refused {
            f64::NAN
        } else {
            vectors::power(up)
        }
    };
    let (power_a, power_b) = (power(quotient.up_a), power(quotient.up_b));
    // the type tells of the shortest decimals that a double holds every dividend
    let has_long_dividends = digits(args, 0)?.0 + quotient.up_a > vectors::EXACT_DIGITS;
    let fuses = has_long_dividends && vectors::fuses(cx.tier);
    let small = {
        #[inline(always)]
        move |a: Small, b: Small, is_shared: bool| {
            let (x, y) = (a.times(power_a), b.times(power_b));
            let is_null = a.is_null | b.is_null;
            // a divisor zero makes infinities and NaN, which are not exact
            let (quotient, is_known) = if !fuses || (x.is_known | is_null).all() {
                ((x.value / y.value).round_ties_even(), x.is_known)
            } else {
                let inverse = splat(1.0) / y.value;
                let estimate = |x: V<f64>| if is_shared { x * inverse } else { x / y.value };
                let quotient =
                    vectors::rounded_quotient(a.value, splat(power_a), y.value, estimate);
                (quotient, a.is_known)
            };
            let is_known = is_known & y.is_known & vectors::is_exact(quotient);
            vectors::stored::<I256>(quotient, is_known, is_null)
        }
    };
    if let (Cells::Same(divisor), Some(lanes)) = (b.cells, b.same::<I256>()) {
        if !quotient.is_refused && !divisor.is_null() {
            if let Ok(value) = quotient.divisor(divisor) {
                // one divisor for the batch: its reciprocal serves every row
                let prepared = Divisor::prepared(value);
                let b = form::<I256, _>(lanes);
                return in_narrowest_class!(a.width(), T => compute::<T, I256, 1>(
                    cx,
                    [a],
                    out,
                    #[inline(always)]
                    move |[a]| small(form::<T, _>(a), b, true),
                    move |[a]| {
                        if a.is_null() {
                            return Ok(I256::NULL);
                        }
                        quotient.divide(a.i256(), divisor, &prepared)
                    },
                ));
            }
        }
    }
    in_narrowest_class!(a.width().max(b.width()), T => compute::<T, I256, 2>(
        cx,
        [a, b],
        out,
        #[inline(always)]
        move |[a, b]| small(form::<T, _>(a), form::<T, _>(b), false),
        move |[a, b]| quotient.compute(a.i256(), b.i256()),
    ))
}

fn remainder(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let operands = [Operand::of(cx, args, 0)?, Operand::of(cx, args, 1)?];
    let [a, b] = operands;
    let scale = a.scale.max(b.scale);
    let (up_a, up_b) = (scale - a.scale, scale - b.scale);
    let by_zero = || error(REM, Message::DivisionByZero, 0);
    let width = out.width();
    if width <= 8 && common_digits(digits(args, 0)?, digits(args, 1)?) <= DIGITS_64 {
        let (power_a, power_b) = (i64::pow10(up_a), i64::pow10(up_b));
        return compute::<i64, i64, 2>(
            cx,
            operands,
            out,
            #[inline(always)]
            move |[a, b]: [V<i64>; 2]| {
                let is_null = a.simd_eq(splat(NULL)) | b.simd_eq(splat(NULL));
                let is_valid = is_null | b.simd_ne(splat(0));
                let value = if cfg!(target_arch = "aarch64") {
                    // its products of longs and its divisions are scalar
                    per_lane2(a, b, |a, b| {
                        a.wrapping_mul(power_a)
                            .checked_rem(b.wrapping_mul(power_b))
                            .unwrap_or(0)
                    })
                } else {
                    let (a, b) = (a * splat(power_a), b * splat(power_b));
                    rem_long(a, b, is_null | !is_valid, NULL)
                };
                (Longs { value, is_null }.or_null(), is_valid.to_bitmask())
            },
            move |[a, b]| {
                if a.has_null(b) {
                    return Ok(NULL);
                }
                a.wrapping_mul(power_a)
                    .checked_rem(b.wrapping_mul(power_b))
                    .ok_or_else(by_zero)
            },
        );
    }
    if width <= 16 {
        let (power_a, power_b) = (i128::pow10(up_a), i128::pow10(up_b));
        return compute_rows::<i128, i128, 2>(cx, operands, out, move |[a, b]| {
            if a.has_null(b) {
                return Ok(i128::NULL);
            }
            if b == 0 {
                return Err(by_zero());
            }
            let (a, b) = (a.times_pow10(power_a), b.times_pow10(power_b));
            Ok(match (i64::try_from(a), i64::try_from(b)) {
                // the division instruction of the CPU
                (Ok(a), Ok(b)) => a.wrapping_rem(b) as i128,
                _ => a.wrapping_rem(b),
            })
        });
    }
    // Java computes a - trunc(a / b) * b, which fails where its division does
    let is_refused = is_scale_refused(a.scale, up_a) || is_scale_refused(b.scale, up_b);
    compute_rows::<I256, I256, 2>(cx, operands, out, move |[a, b]| {
        if a.has_null(b) {
            return Ok(I256::NULL);
        }
        if b.is_zero() {
            return Err(by_zero());
        }
        if is_refused {
            return Err(error(REM, Message::DivisionScale, 0));
        }
        let dividend = scale_up(a.magnitude(), up_a, REM)?;
        let divisor = scale_up(b.magnitude(), up_b, REM)?;
        let (_, remainder) = Divisor::of(divisor).div_rem(dividend);
        Ok(remainder.signed(a.is_negative()))
    })
}

/// The digits and the scale of the type of argument `index`.
fn digits(args: &Args, index: usize) -> KernelResult<(u32, u32)> {
    let ty = args.ty(index)?;
    digits_of(ty).ok_or_else(|| KernelError::invalid(format!("{ty} is no decimal operand")))
}
