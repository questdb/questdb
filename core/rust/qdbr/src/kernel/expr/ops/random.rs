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

//! The random functions, `RndFunctionFactory` in Java: each draws its value of
//! a row from the sequence of the execution, [`Rnd`], as its factory does.
//!
//! The arguments are constants, or values of the execution, that the lowering
//! already checked and converted as the factory does. A rate of NULLs, the last
//! argument where there is one, is as in SQL: one value in `rate + 1` is NULL.
//!
//! - `RND_BOOLEAN()`, `RND_CHAR()`, `RND_GEOHASH()`, `RND_INTERVAL()`, and
//!   `RND_NUMBER()`, any value of a SHORT, an INT, an IPv4 or a LONG;
//! - `RND_SMALL(lo INT, hi INT)`: a BYTE or a SHORT;
//! - `RND_RANGE(lo LONG, hi LONG[, rate INT])`: an INT, an IPv4, a LONG, a DATE
//!   or a TIMESTAMP;
//! - `RND_FLOATING([rate INT])`: a FLOAT or a DOUBLE from 0 to below 1;
//! - `RND_DECIMAL(rate INT)`, `RND_UUID([rate INT])`, `RND_LONG256()`, and
//!   `RND_LONG256(count INT)`, one of as many values;
//! - `RND_TEXT(lo INT, hi INT, rate INT)`: a STRING or a VARCHAR of so many
//!   characters;
//! - `RND_POOL(count INT, lo INT, hi INT, rate INT)`: a STRING or a SYMBOL, one
//!   of as many texts;
//! - `RND_LIST(text, ...)`: a STRING, a VARCHAR or a SYMBOL, one of the texts,
//!   and `LIST(text, ...)`, a SYMBOL, the texts in turns;
//! - `RND_WEIGHTED(text, weight DOUBLE, ...)`, `RND_ZIPF(alpha DOUBLE, text,
//!   ...)`, and `RND_ZIPF_COUNT(alpha DOUBLE, count INT)`, which names its
//!   symbols `sym0`, `sym1` and so on: a SYMBOL;
//! - `RND_BINARY([lo LONG, hi LONG, rate INT])`: 32 bytes, or that many;
//! - `RND_ARRAY(rate INT, max INT, limit INT, position INT)`: a DOUBLE array of
//!   random lengths, at most `max`, and a random number of dimensions, at most
//!   that of the type, and `RND_ARRAY(rate, max, limit, position, length INT,
//!   ...)`, of the lengths given. An array of more than `limit` elements fails
//!   at `position`.
//!
//! A value draws in the order of the rows, see
//! [`crate::kernel::expr::order`]. The draws depend on each other, so nothing
//! here is vector code.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::dictionary::{Dictionary, Interner, NULL_KEY};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::draws::{Numbers, Places};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::arith::DOUBLE_TOLERANCE;
use crate::kernel::expr::ops::division::Divisor;
use crate::kernel::expr::ops::kernels::{splat, LANES, V};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::{convert_arg, vmath, Family};
use crate::kernel::expr::prepared::{
    PrepareFn, Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx,
};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::random::{Rnd, Sequence};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Mode, Op, Scope};
use crate::kernel::expr::services::Services;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{Value, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};
use std::array::from_fn;
use std::cell::Cell;
use std::io::Write;
use std::marker::PhantomData;
use std::sync::Arc;

pub(super) const FAMILY: Family = Family::new(resolve);

/// The types of a call's arguments.
enum Reads {
    Fixed(&'static [SqlType]),
    /// One type for each argument from the position on.
    Rest(&'static [SqlType], SqlType),
    /// A text of the type of the call, and a DOUBLE, in turns.
    Pairs,
}

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    use Reads::*;
    const INT: SqlType = SqlType::INT;
    const LONG: SqlType = SqlType::LONG;
    const DOUBLE: SqlType = SqlType::DOUBLE;
    const STRING: SqlType = SqlType::STRING;
    let count = raw.args.len();
    let ty = raw.ty;
    let (reads, prepare): (_, PrepareFn) = match (raw.name, ty.tag()) {
        ("RND_BOOLEAN", tag::BOOLEAN) => (Fixed(&[]), |cx, _| drawn(cx, AnyBoolean)),
        ("RND_CHAR", tag::CHAR) => (Fixed(&[]), |cx, _| drawn(cx, AnyChar)),
        ("RND_NUMBER", tag::SHORT) => (Fixed(&[]), |cx, _| drawn(cx, AnyNumber::<i16>::NEW)),
        ("RND_NUMBER", tag::INT | tag::IPV4) => {
            (Fixed(&[]), |cx, _| drawn(cx, AnyNumber::<i32>::NEW))
        }
        ("RND_NUMBER", tag::LONG) => (Fixed(&[]), |cx, _| drawn(cx, AnyNumber::<i64>::NEW)),
        ("RND_GEOHASH", tag::GEOBYTE) => (Fixed(&[]), prepare_geohash::<i8>),
        ("RND_GEOHASH", tag::GEOSHORT) => (Fixed(&[]), prepare_geohash::<i16>),
        ("RND_GEOHASH", tag::GEOINT) => (Fixed(&[]), prepare_geohash::<i32>),
        ("RND_GEOHASH", tag::GEOLONG) => (Fixed(&[]), prepare_geohash::<i64>),
        ("RND_INTERVAL", tag::INTERVAL) => (Fixed(&[]), |cx, _| drawn(cx, AnyInterval)),
        ("RND_SMALL", tag::BYTE) => (Fixed(&[INT, INT]), prepare_small::<i8>),
        ("RND_SMALL", tag::SHORT) => (Fixed(&[INT, INT]), prepare_small::<i16>),
        ("RND_RANGE", tag::INT | tag::IPV4) => (range_args(count), prepare_range::<i32>),
        ("RND_RANGE", tag::LONG | tag::DATE | tag::TIMESTAMP) => {
            (range_args(count), prepare_range::<i64>)
        }
        ("RND_FLOATING", tag::FLOAT) => (rate_arg(count), prepare_floating::<f32>),
        ("RND_FLOATING", tag::DOUBLE) => (rate_arg(count), prepare_floating::<f64>),
        ("RND_DECIMAL", tag::DECIMAL8) => (Fixed(&[INT]), prepare_decimal::<i8>),
        ("RND_DECIMAL", tag::DECIMAL16) => (Fixed(&[INT]), prepare_decimal::<i16>),
        ("RND_DECIMAL", tag::DECIMAL32) => (Fixed(&[INT]), prepare_decimal::<i32>),
        ("RND_DECIMAL", tag::DECIMAL64) => (Fixed(&[INT]), prepare_decimal::<i64>),
        ("RND_DECIMAL", tag::DECIMAL128) => (Fixed(&[INT]), prepare_decimal::<[u64; 2]>),
        ("RND_DECIMAL", tag::DECIMAL256) => (Fixed(&[INT]), prepare_decimal::<[u64; 4]>),
        ("RND_UUID", tag::UUID) => (rate_arg(count), prepare_uuid),
        ("RND_LONG256", tag::LONG256) if count == 0 => (Fixed(&[]), |cx, _| drawn(cx, AnyLong256)),
        ("RND_LONG256", tag::LONG256) => (Fixed(&[INT]), prepare_long256_pool),
        ("RND_TEXT", tag::STRING) => (Fixed(&[INT, INT, INT]), prepare_text::<Letters>),
        ("RND_TEXT", tag::VARCHAR) => (Fixed(&[INT, INT, INT]), prepare_text::<Characters>),
        ("RND_POOL", tag::STRING | tag::SYMBOL) => (Fixed(&[INT, INT, INT, INT]), prepare_pool),
        ("RND_LIST", tag::STRING) => (Rest(&[], STRING), prepare_list::<Utf16>),
        ("RND_LIST", tag::VARCHAR) => (Rest(&[], SqlType::VARCHAR), prepare_list::<Utf8>),
        ("RND_LIST", tag::SYMBOL) => (Rest(&[], STRING), |cx, args| {
            symbols(cx, args, 0, 1, Choice::of)
        }),
        ("LIST", tag::SYMBOL) => (Rest(&[], STRING), prepare_turns),
        ("RND_WEIGHTED", tag::SYMBOL) => (Pairs, prepare_weighted),
        ("RND_ZIPF", tag::SYMBOL) => (Rest(&[DOUBLE], STRING), prepare_zipf),
        ("RND_ZIPF_COUNT", tag::SYMBOL) => (Fixed(&[DOUBLE, INT]), prepare_zipf_count),
        ("RND_BINARY", tag::BINARY) if count == 0 => (Fixed(&[]), prepare_binary),
        ("RND_BINARY", tag::BINARY) => (Fixed(&[LONG, LONG, INT]), prepare_binary),
        ("RND_ARRAY", tag::ARRAY) => (Rest(&[INT; 4], INT), prepare_array),
        _ => return Ok(None),
    };
    for index in 0..count {
        let target = match reads {
            Fixed(types) => types.get(index).copied(),
            Rest(types, rest) => Some(types.get(index).copied().unwrap_or(rest)),
            Pairs if index % 2 == 0 => Some(STRING),
            Pairs => Some(DOUBLE),
        };
        let Some(target) = target else {
            return Ok(None);
        };
        if cx.arg(raw, index)?.scope == Scope::Row {
            return Ok(None);
        }
        convert_arg(raw, cx, index, target, Mode::Implicit, conversions)?;
    }
    let is_complete = match reads {
        Fixed(types) => count == types.len(),
        Rest(types, _) => count > types.len() || raw.name == "RND_ARRAY" && count == types.len(),
        Pairs => count > 0 && count.is_multiple_of(2),
    };
    let preparer = Preparer::failing(prepare, SetupArgs::from(0));
    Ok(is_complete.then_some(if raw.name == "LIST" {
        // it counts its rows, and draws nothing
        Op::Prepared(preparer)
    } else {
        Op::Ordered(preparer)
    }))
}

fn range_args(count: usize) -> Reads {
    Reads::Fixed(if count == 2 {
        &[SqlType::LONG, SqlType::LONG]
    } else {
        &[SqlType::LONG, SqlType::LONG, SqlType::INT]
    })
}

fn rate_arg(count: usize) -> Reads {
    Reads::Fixed(if count == 0 { &[] } else { &[SqlType::INT] })
}

fn int(args: &Args, index: usize) -> KernelResult<i32> {
    args.get(index)?.first()
}

/// The `ArithmeticException` of a remainder by 0.
const BY_ZERO: RowError = RowError::new(ErrorKind::DivisionByZero, [0; 0]);

/// The remainder of a number by one that every row shares, as Java's `%`.
#[derive(Copy, Clone)]
struct Remainder {
    by: i64,
    /// The magnitude of `by`, as Java's remainder takes the sign of the dividend, or none
    /// where a LONG has no such positive number.
    divisor: Option<Divisor>,
}

impl Remainder {
    fn by(by: i64) -> Self {
        Self { by, divisor: Divisor::new(by.wrapping_abs()) }
    }

    #[inline(always)]
    fn of(self, value: i64) -> Result<i64, RowError> {
        match self.divisor {
            Some(divisor) => Ok(divisor.rem_one(value)),
            None if self.by == 0 => Err(BY_ZERO),
            None => Ok(value.wrapping_rem(self.by)),
        }
    }
}

/// One of some things, with equal odds.
#[derive(Copy, Clone)]
struct Choice(Divisor);

impl Choice {
    fn of(count: usize) -> KernelResult<Self> {
        Divisor::new(count as i64)
            .map(Self)
            .ok_or_else(|| KernelError::invalid("a random function without values"))
    }

    fn count(self) -> usize {
        self.0.value as usize
    }

    #[inline(always)]
    fn next(self, rnd: &mut impl Sequence) -> usize {
        self.0.rem_one(rnd.next_positive_int() as i64) as usize
    }
}

/// How often a value is NULL, one time in one more than the rate of SQL: where the
/// remainder is 1.
#[derive(Copy, Clone)]
struct NullRate(Remainder);

impl NullRate {
    /// The rate of the argument at `index`.
    fn of(args: &Args, index: usize) -> KernelResult<Self> {
        Ok(Self::new(int(args, index)?))
    }

    fn new(rate: i32) -> Self {
        Self(Remainder::by(rate.wrapping_add(1) as i64))
    }

    /// Whether `number` makes a value NULL.
    #[inline(always)]
    fn holds(self, number: i64) -> Result<bool, RowError> {
        Ok(self.0.of(number)? == 1)
    }

    #[inline(always)]
    fn is_null(self, rnd: &mut impl Sequence) -> Result<bool, RowError> {
        self.holds(rnd.next_int() as i64)
    }

    /// As [`NullRate::is_null`], for a factory that draws a positive number.
    #[inline(always)]
    fn is_null_positive(self, rnd: &mut impl Sequence) -> Result<bool, RowError> {
        self.holds(rnd.next_positive_int() as i64)
    }

    /// The numbers that tell whether a value is NULL, for a rate that leaves every value as
    /// it is: another one ends the drawing where the value is NULL.
    fn numbers(rate: Option<Self>) -> Option<u16> {
        match rate {
            None => Some(0),
            Some(Self(Remainder { by: 1, .. })) => Some(1),
            Some(_) => None,
        }
    }
}

/// How often a value is NULL, for a factory that takes one value in as many as the rate
/// says, and none, without a draw, for 0.
#[derive(Copy, Clone)]
struct OneIn(Option<Choice>);

impl OneIn {
    fn of(rate: i32) -> Self {
        Self(
            usize::try_from(rate)
                .ok()
                .and_then(|rate| Choice::of(rate).ok()),
        )
    }

    #[inline(always)]
    fn is_null(self, rnd: &mut impl Sequence) -> bool {
        self.0.is_some_and(|choice| choice.next(rnd) == 0)
    }
}

/// The sequence of the execution.
fn sequence<'a>(services: &Services<'a>) -> KernelResult<&'a Cell<Rnd>> {
    services
        .random
        .ok_or_else(|| KernelError::invalid("no random sequence"))
}

/// A function that draws a value of a fixed width.
///
/// A loop over the rows draws with a copy of its own, whose fields stay in registers: no
/// store of a value can change them. Its closures are inlined, as each stands in the loops
/// of two kinds of selections, and a call for each row takes longer than most draws.
trait Draw: Copy + Send + Sync + 'static {
    type Out: Value;

    /// See [`PreparedKernel::numbers`].
    fn numbers(&self) -> Option<u16> {
        None
    }

    fn draw(&self, rnd: &mut impl Sequence) -> Result<Self::Out, RowError>;
}

/// The kernel of a [`Draw`].
struct Drawn<D>(D);

fn drawn(cx: &SetupCx, draw: impl Draw) -> Result<Prepared, Fault> {
    Ok(Prepared::new(Drawn(draw), cx.allocator)?)
}

/// The value that `draw`, which does not fail, makes of the `numbers` from `place` on.
#[inline(always)]
fn draw_at<D: Draw>(draw: D, numbers: &Numbers, place: usize) -> D::Out {
    draw.draw(&mut numbers.made(place)).unwrap_or_default()
}

impl<D: Draw> PreparedKernel for Drawn<D> {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn numbers(&self) -> Option<u16> {
        self.0.numbers()
    }

    fn draw(
        &self,
        cx: &Cx,
        numbers: &Numbers,
        places: Places,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let out = out.dense::<D::Out>(cx.rows)?;
        let call = self.0;
        match places {
            Places::Every { first, step } => {
                for (row, out) in out.iter_mut().enumerate() {
                    *out = draw_at(call, numbers, first + row * step);
                }
            }
            Places::Each { places, stride } => {
                let mut places = places.iter();
                cx.sel.for_each(
                    #[inline(always)]
                    |row| {
                        if let (Some(out), Some(&place)) = (out.get_mut(row), places.next()) {
                            *out = draw_at(call, numbers, place as usize * stride);
                        }
                    },
                );
            }
        }
        Ok(())
    }

    fn run(&self, cx: &mut Cx, _args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let sequence = sequence(&cx.services)?;
        let mut rnd = sequence.get();
        let failures = &mut *cx.failures;
        let out = out.dense::<D::Out>(cx.rows)?;
        let call = self.0;
        cx.sel.try_for_each(
            #[inline(always)]
            |row| {
                if let Some(out) = out.get_mut(row).filter(|_| !failures.is_failed(row)) {
                    match call.draw(&mut rnd) {
                        Ok(value) => *out = value,
                        Err(error) => failures.fail(row, error)?,
                    }
                }
                Ok(())
            },
        )?;
        sequence.set(rnd);
        Ok(())
    }
}

/// An integer a draw narrows to.
trait Narrow: Value + Send + Sync {
    /// The NULL of the type's decimals.
    const MIN: Self;

    fn narrow(value: i64) -> Self;
}

macro_rules! narrow {
    ($($ty:ty),*) => {$(
        impl Narrow for $ty {
            const MIN: Self = <$ty>::MIN;

            #[inline(always)]
            fn narrow(value: i64) -> Self {
                value as Self
            }
        }
    )*};
}

narrow!(i8, i16, i32, i64);

#[derive(Copy, Clone)]
struct AnyBoolean;

impl Draw for AnyBoolean {
    type Out = u8;

    fn numbers(&self) -> Option<u16> {
        Some(1)
    }

    #[inline(always)]
    fn draw(&self, rnd: &mut impl Sequence) -> Result<u8, RowError> {
        Ok(rnd.next_boolean() as u8)
    }
}

#[derive(Copy, Clone)]
struct AnyChar;

impl Draw for AnyChar {
    type Out = u16;

    fn numbers(&self) -> Option<u16> {
        Some(1)
    }

    #[inline(always)]
    fn draw(&self, rnd: &mut impl Sequence) -> Result<u16, RowError> {
        Ok(rnd.next_char())
    }
}

/// Any value of an integer.
#[derive(Copy, Clone)]
struct AnyNumber<T>(PhantomData<T>);

impl<T> AnyNumber<T> {
    const NEW: Self = Self(PhantomData);
}

impl<T: Narrow> Draw for AnyNumber<T> {
    type Out = T;

    fn numbers(&self) -> Option<u16> {
        Some(1)
    }

    #[inline(always)]
    fn draw(&self, rnd: &mut impl Sequence) -> Result<T, RowError> {
        Ok(T::narrow(rnd.next_long()))
    }
}

#[derive(Copy, Clone)]
struct AnyGeohash<T> {
    bits: u32,
    value: PhantomData<T>,
}

fn prepare_geohash<T: Narrow>(cx: &SetupCx, _args: &Args) -> Result<Prepared, Fault> {
    // `ColumnType.getGeoHashBits`
    let bits = cx.ty.code() as u32 >> 8 & 0xFF;
    if !(1..=60).contains(&bits) {
        return Err(KernelError::invalid(format!("a geohash of {bits} bits")).into());
    }
    drawn(cx, AnyGeohash::<T> { bits, value: PhantomData })
}

impl<T: Narrow> Draw for AnyGeohash<T> {
    type Out = T;

    fn numbers(&self) -> Option<u16> {
        Some(4)
    }

    #[inline(always)]
    fn draw(&self, rnd: &mut impl Sequence) -> Result<T, RowError> {
        Ok(T::narrow(rnd.next_geohash(self.bits)))
    }
}

/// `rnd_interval()`: microseconds of a start until 2033 and of a length of up
/// to 6 years.
#[derive(Copy, Clone)]
struct AnyInterval;

impl Draw for AnyInterval {
    type Out = [u64; 2];

    fn numbers(&self) -> Option<u16> {
        Some(2)
    }

    fn draw(&self, rnd: &mut impl Sequence) -> Result<[u64; 2], RowError> {
        let lo = rnd.next_positive_long() % 1_999_999_000_000_000;
        let range = rnd.next_positive_long() % 199_999_000_000_000;
        Ok([lo as u64, (lo + range) as u64])
    }
}

/// `rnd_byte(lo, hi)` and `rnd_short(lo, hi)`: the bounds and the size of the
/// range wrap in the type.
#[derive(Copy, Clone)]
struct Small<T> {
    lo: i32,
    range: Remainder,
    value: PhantomData<T>,
}

fn prepare_small<T: Narrow + Into<i32>>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let narrow = |value: i32| -> i32 { T::narrow(value as i64).into() };
    let (lo, hi) = (narrow(int(args, 0)?), narrow(int(args, 1)?));
    drawn(
        cx,
        Small::<T> {
            lo,
            range: Remainder::by(narrow(hi - lo + 1) as i64),
            value: PhantomData,
        },
    )
}

impl<T: Narrow> Draw for Small<T> {
    type Out = T;

    fn numbers(&self) -> Option<u16> {
        (self.range.by != 0).then_some(1)
    }

    #[inline(always)]
    fn draw(&self, rnd: &mut impl Sequence) -> Result<T, RowError> {
        let offset = self.range.of(rnd.next_short() as i64)?.abs();
        Ok(T::narrow(self.lo as i64 + offset))
    }
}

/// A number from a range, whose size wraps in the type.
#[derive(Copy, Clone)]
struct Range<T> {
    lo: i64,
    range: Remainder,
    null: T,
    /// None for `rnd_date()`, which draws for no NULL.
    rate: Option<NullRate>,
}

trait RangeOf: Narrow + Into<i64> {
    /// Draws a number from 0 to below the range.
    fn draw(range: Remainder, rnd: &mut impl Sequence) -> Result<i64, RowError>;
}

impl RangeOf for i32 {
    #[inline(always)]
    fn draw(range: Remainder, rnd: &mut impl Sequence) -> Result<i64, RowError> {
        range.of(rnd.next_positive_int() as i64)
    }
}

impl RangeOf for i64 {
    #[inline(always)]
    fn draw(range: Remainder, rnd: &mut impl Sequence) -> Result<i64, RowError> {
        range.of(rnd.next_positive_long())
    }
}

fn prepare_range<T: RangeOf>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let (lo, hi) = (args.get(0)?.first::<i64>()?, args.get(1)?.first::<i64>()?);
    let rate = if args.len() > 2 {
        Some(NullRate::of(args, 2)?)
    } else {
        None
    };
    let is_ipv4 = cx.ty == SqlType::IPV4;
    drawn(
        cx,
        Range::<T> {
            lo,
            range: Remainder::by(T::narrow(hi.wrapping_sub(lo).wrapping_add(1)).into()),
            null: if is_ipv4 { T::narrow(0) } else { T::MIN },
            rate,
        },
    )
}

impl<T: RangeOf> Draw for Range<T> {
    type Out = T;

    fn numbers(&self) -> Option<u16> {
        let own = (self.range.by != 0).then_some(1)?;
        Some(own + NullRate::numbers(self.rate)?)
    }

    #[inline(always)]
    fn draw(&self, rnd: &mut impl Sequence) -> Result<T, RowError> {
        if let Some(rate) = self.rate {
            if rate.is_null(rnd)? {
                return Ok(self.null);
            }
        }
        Ok(T::narrow(self.lo.wrapping_add(T::draw(self.range, rnd)?)))
    }
}

/// `rnd_float` and `rnd_double`.
#[derive(Copy, Clone)]
struct Floating<T> {
    rate: Option<NullRate>,
    value: PhantomData<T>,
}

trait FloatingOf: Value + Send + Sync {
    const NULL: Self;
    /// The numbers a value takes.
    const NUMBERS: u16;

    fn next(rnd: &mut impl Sequence) -> Self;
}

impl FloatingOf for f32 {
    const NULL: f32 = f32::from_bits(nulls::FLOAT_BITS);
    const NUMBERS: u16 = 1;

    #[inline(always)]
    fn next(rnd: &mut impl Sequence) -> f32 {
        rnd.next_float()
    }
}

impl FloatingOf for f64 {
    const NULL: f64 = f64::from_bits(nulls::DOUBLE_BITS);
    const NUMBERS: u16 = 2;

    #[inline(always)]
    fn next(rnd: &mut impl Sequence) -> f64 {
        rnd.next_double()
    }
}

fn prepare_floating<T: FloatingOf>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let rate = if args.is_empty() {
        None
    } else {
        Some(NullRate::of(args, 0)?)
    };
    drawn(cx, Floating::<T> { rate, value: PhantomData })
}

impl<T: FloatingOf> Draw for Floating<T> {
    type Out = T;

    fn numbers(&self) -> Option<u16> {
        Some(T::NUMBERS + NullRate::numbers(self.rate)?)
    }

    #[inline(always)]
    fn draw(&self, rnd: &mut impl Sequence) -> Result<T, RowError> {
        if let Some(rate) = self.rate {
            if rate.is_null(rnd)? {
                return Ok(T::NULL);
            }
        }
        Ok(T::next(rnd))
    }
}

/// `rnd_decimal`, by the storage of the type.
#[derive(Copy, Clone)]
struct AnyDecimal<T> {
    /// For each word that draws from a range the size of it, 0 for a word that
    /// stays 0.
    ranges: [Remainder; 2],
    rate: NullRate,
    value: PhantomData<T>,
}

trait DecimalOf: Value + Send + Sync {
    const NULL: Self;

    fn ranges(precision: u32) -> [i64; 2];

    fn next(ranges: [Remainder; 2], rnd: &mut impl Sequence) -> Result<Self, RowError>;
}

/// `Numbers.getMaxValue`: the largest number of so many digits.
fn max_value(precision: u32) -> i64 {
    match precision {
        0 => 0,
        1..=18 => 10i64.pow(precision) - 1,
        _ => i64::MAX,
    }
}

macro_rules! small_decimal {
    ($($ty:ty),*) => {$(
        impl DecimalOf for $ty {
            const NULL: Self = <$ty>::MIN;

            fn ranges(precision: u32) -> [i64; 2] {
                [max_value(precision) as $ty as i64, 0]
            }

            #[inline(always)]
            fn next(ranges: [Remainder; 2], rnd: &mut impl Sequence) -> Result<Self, RowError> {
                Ok(ranges[0].of(rnd.next_positive_int() as i64)? as $ty)
            }
        }
    )*};
}

small_decimal!(i8, i16, i32);

impl DecimalOf for i64 {
    const NULL: Self = i64::MIN;

    fn ranges(precision: u32) -> [i64; 2] {
        [max_value(precision), 0]
    }

    #[inline(always)]
    fn next(ranges: [Remainder; 2], rnd: &mut impl Sequence) -> Result<Self, RowError> {
        ranges[0].of(rnd.next_positive_long())
    }
}

/// The digits a LONG has room for, as `Numbers.getPrecision` counts them.
const LONG_DIGITS: u32 = 19;

#[inline(always)]
fn leading_word(range: Remainder, rnd: &mut impl Sequence) -> Result<u64, RowError> {
    if range.by > 0 {
        Ok(range.of(rnd.next_positive_long())? as u64)
    } else {
        Ok(0)
    }
}

impl DecimalOf for [u64; 2] {
    const NULL: Self = [i64::MIN as u64, 0];

    fn ranges(precision: u32) -> [i64; 2] {
        [max_value(precision.saturating_sub(LONG_DIGITS + 1)), 0]
    }

    fn next(ranges: [Remainder; 2], rnd: &mut impl Sequence) -> Result<Self, RowError> {
        Ok([leading_word(ranges[0], rnd)?, rnd.next_long() as u64])
    }
}

impl DecimalOf for [u64; 4] {
    const NULL: Self = [i64::MIN as u64, 0, 0, 0];

    fn ranges(precision: u32) -> [i64; 2] {
        [3, 2].map(|words| max_value(precision.saturating_sub(words * LONG_DIGITS + 1)))
    }

    fn next(ranges: [Remainder; 2], rnd: &mut impl Sequence) -> Result<Self, RowError> {
        Ok([
            leading_word(ranges[0], rnd)?,
            leading_word(ranges[1], rnd)?,
            rnd.next_long() as u64,
            rnd.next_long() as u64,
        ])
    }
}

fn prepare_decimal<T: DecimalOf>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    drawn(
        cx,
        AnyDecimal::<T> {
            ranges: T::ranges(cx.ty.decimal_precision()).map(Remainder::by),
            rate: NullRate::of(args, 0)?,
            value: PhantomData,
        },
    )
}

impl<T: DecimalOf> Draw for AnyDecimal<T> {
    type Out = T;

    #[inline(always)]
    fn draw(&self, rnd: &mut impl Sequence) -> Result<T, RowError> {
        if self.rate.is_null(rnd)? {
            Ok(T::NULL)
        } else {
            T::next(self.ranges, rnd)
        }
    }
}

/// `rnd_uuid4`: the low word draws first, and decides on NULL.
#[derive(Copy, Clone)]
struct AnyUuid {
    rate: Option<NullRate>,
}

fn prepare_uuid(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let rate = if args.is_empty() {
        None
    } else {
        Some(NullRate::of(args, 0)?)
    };
    drawn(cx, AnyUuid { rate })
}

impl Draw for AnyUuid {
    type Out = [u64; 2];

    #[inline(always)]
    fn draw(&self, rnd: &mut impl Sequence) -> Result<[u64; 2], RowError> {
        let lo = rnd.next_long();
        if let Some(rate) = self.rate {
            if rate.holds(lo)? {
                return Ok([nulls::LONG as u64; 2]);
            }
        }
        // the variant 1, and the version 4
        let lo = lo as u64 & 0x3FFF_FFFF_FFFF_FFFF | 0x8000_0000_0000_0000;
        let hi = rnd.next_long() as u64 & 0xFFFF_FFFF_FFFF_0FFF | 0x4000;
        Ok([lo, hi])
    }
}

#[derive(Copy, Clone)]
struct AnyLong256;

impl Draw for AnyLong256 {
    type Out = [u64; 4];

    #[inline(always)]
    fn draw(&self, rnd: &mut impl Sequence) -> Result<[u64; 4], RowError> {
        Ok(from_fn(|_| rnd.next_long() as u64))
    }
}

/// `rnd_long256(count)`: one of the values each execution draws when it opens.
struct Long256Pool {
    choice: Choice,
}

fn prepare_long256_pool(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let choice = Choice::of(positive(int(args, 0)?, "values")?)?;
    Ok(Prepared::new(Long256Pool { choice }, cx.allocator)?)
}

fn positive(count: i32, what: &str) -> KernelResult<usize> {
    match count {
        1.. => Ok(count as usize),
        _ => Err(KernelError::invalid(format!(
            "a random function of {count} {what}"
        ))),
    }
}

impl PreparedKernel for Long256Pool {
    type Scratch = AcVec<[u64; 4]>;

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<AcVec<[u64; 4]>> {
        Ok(AcVec::with_capacity_in(
            self.choice.count(),
            allocator.clone(),
        )?)
    }

    fn open(&self, pool: &mut AcVec<[u64; 4]>, services: &Services) -> KernelResult<()> {
        let sequence = sequence(services)?;
        let mut rnd = sequence.get();
        pool.clear();
        for _ in 0..self.choice.count() {
            pool.push(from_fn(|_| rnd.next_long() as u64))?;
        }
        sequence.set(rnd);
        Ok(())
    }

    fn run(
        &self,
        cx: &mut Cx,
        _args: &Args,
        pool: &mut AcVec<[u64; 4]>,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let sequence = sequence(&cx.services)?;
        let mut rnd = sequence.get();
        let out = out.dense::<[u64; 4]>(cx.rows)?;
        cx.sel.for_each(|row| {
            if let Some(out) = out.get_mut(row) {
                *out = pool[self.choice.next(&mut rnd)];
            }
        });
        sequence.set(rnd);
        Ok(())
    }
}

/// How a random text of `len` characters draws them.
trait Spelling: Send + Sync + 'static {
    /// Draws the text of a call whose texts have different lengths, or one
    /// length.
    fn spell(rnd: &mut Rnd, len: usize, has_range: bool, arena: &mut Arena) -> KernelResult<View>;
}

/// The letters of `Rnd.nextChars`, in UTF-16.
struct Letters;

impl Spelling for Letters {
    #[inline(always)]
    fn spell(rnd: &mut Rnd, len: usize, _: bool, arena: &mut Arena) -> KernelResult<View> {
        for unit in arena.reserve(len * 2, 2)?.as_chunks_mut::<2>().0 {
            *unit = rnd.next_char().to_le_bytes();
        }
        let bytes = arena.commit(len * 2)?;
        View::text::<Utf16>(bytes.as_chunks::<2>().0, true)
    }
}

/// The characters of `rnd_varchar`, in UTF-8: a text of random length is ASCII
/// or not with equal odds.
struct Characters;

impl Spelling for Characters {
    #[inline(always)]
    fn spell(rnd: &mut Rnd, len: usize, has_range: bool, arena: &mut Arena) -> KernelResult<View> {
        if has_range && rnd.next_boolean() {
            arena
                .reserve(len, 1)?
                .iter_mut()
                .for_each(|byte| *byte = rnd.next_printable());
            return View::text::<Utf8>(arena.commit(len)?, true);
        }
        let mut room = arena.reserve(len * 4, 1)?;
        let mut size = 0;
        for _ in 0..len {
            let mut bytes = [0; 4];
            let count = rnd.next_utf8(&mut bytes);
            size += count;
            // four bytes fit: the room has as many for each character left
            let (target, _) = room
                .split_at_mut_checked(4)
                .ok_or_else(|| KernelError::invalid("a text past its room"))?;
            target.copy_from_slice(&bytes);
            room = &mut room[count..];
        }
        let bytes = arena.commit(size)?;
        View::text::<Utf8>(bytes, bytes.is_ascii())
    }
}

/// `rnd_str(lo, hi, rate)` and `rnd_varchar(lo, hi, rate)`.
struct AnyText<S> {
    lo: i32,
    /// The number of lengths, or none for the length `lo`, which draws nothing.
    range: Option<Remainder>,
    rate: NullRate,
    spelling: PhantomData<fn() -> S>,
}

fn prepare_text<S: Spelling>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let (lo, hi) = (int(args, 0)?, int(args, 1)?);
    let kernel = AnyText::<S> {
        lo,
        range: (lo != hi).then(|| Remainder::by(hi.wrapping_sub(lo).wrapping_add(1) as i64)),
        rate: NullRate::of(args, 2)?,
        spelling: PhantomData,
    };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

impl<S: Spelling> PreparedKernel for AnyText<S> {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, _args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let sequence = sequence(&cx.services)?;
        let mut rnd = sequence.get();
        compute(cx, false, out, |_, arena| {
            if self.rate.is_null(&mut rnd)? {
                return Ok(View::NULL);
            }
            let len = match self.range {
                Some(range) => self.lo + range.of(rnd.next_positive_int() as i64)? as i32,
                None => self.lo,
            };
            // a negative length spells the empty text, as Java's loop does
            let len = len.max(0) as usize;
            Ok(S::spell(&mut rnd, len, self.range.is_some(), arena)?)
        })?;
        sequence.set(rnd);
        Ok(())
    }
}

/// `rnd_str(count, lo, hi, rate)` and `rnd_symbol(count, lo, hi, rate)`: one of
/// the texts each execution draws when it opens.
struct Pool {
    choice: Choice,
    lo: i32,
    range: i32,
    /// How often a SYMBOL is NULL, and how often a STRING is.
    symbol_rate: NullRate,
    string_rate: OneIn,
}

/// The texts of a [`Pool`]: the key of each in a dictionary, which holds a text
/// that came up twice once.
struct PoolTexts {
    dictionary: Arc<Dictionary, QdbAllocator>,
    keys: AcVec<i32>,
    text: Arena,
}

/// The key of `text`, which `interner` adds when it is new.
///
/// # Safety
/// As for [`View::units`].
unsafe fn key_of(interner: &mut Interner, text: View) -> KernelResult<i32> {
    if text.is_null() {
        return Ok(NULL_KEY);
    }
    // SAFETY: forwarded to the caller.
    interner.intern(Utf16::bytes(unsafe { text.units::<Utf16>() }))
}

fn prepare_pool(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let (lo, hi, rate) = (int(args, 1)?, int(args, 2)?, int(args, 3)?);
    let kernel = Pool {
        choice: Choice::of(positive(int(args, 0)?, "texts")?)?,
        lo,
        range: hi.wrapping_sub(lo).wrapping_add(1),
        symbol_rate: NullRate::new(rate),
        string_rate: OneIn::of(rate),
    };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

impl PreparedKernel for Pool {
    type Scratch = PoolTexts;

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<PoolTexts> {
        Ok(PoolTexts {
            dictionary: Dictionary::new(allocator)?,
            keys: AcVec::with_capacity_in(self.choice.count(), allocator.clone())?,
            text: Arena::new(allocator.clone()),
        })
    }

    fn open(&self, texts: &mut PoolTexts, services: &Services) -> KernelResult<()> {
        let sequence = sequence(services)?;
        let mut rnd = sequence.get();
        let PoolTexts { dictionary, keys, text } = texts;
        *dictionary = Dictionary::new(keys.allocator())?;
        let mut interner = Interner::new(dictionary.clone());
        keys.clear();
        for _ in 0..self.choice.count() {
            let len = match self.range {
                1 => self.lo,
                _ => self.lo + rnd.next_positive_int() % self.range.max(1),
            };
            text.clear();
            let view = Letters::spell(&mut rnd, len.max(0) as usize, false, text)?;
            // SAFETY: the arena holds the text.
            keys.push(unsafe { key_of(&mut interner, view) }?)?;
        }
        sequence.set(rnd);
        Ok(())
    }

    fn run(
        &self,
        cx: &mut Cx,
        _args: &Args,
        texts: &mut PoolTexts,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let sequence = sequence(&cx.services)?;
        let mut rnd = sequence.get();
        let PoolTexts { dictionary, keys, .. } = texts;
        let symbols = Symbols::of(dictionary);
        let key = |rnd: &mut Rnd, is_symbol: bool| -> Result<i32, RowError> {
            let is_null = if is_symbol {
                self.symbol_rate.is_null_positive(rnd)?
            } else {
                self.string_rate.is_null(rnd)
            };
            Ok(if is_null {
                nulls::INT
            } else {
                keys[self.choice.next(rnd)]
            })
        };
        if cx.ty == SqlType::SYMBOL {
            draw_keys(cx, symbols, out, || key(&mut rnd, true))?;
        } else {
            compute(cx, false, out, |_, _| {
                let key = key(&mut rnd, false)?;
                // SAFETY: the scratch holds the dictionary, which stays as it
                // is until the next execution.
                Ok(unsafe { symbols.text(key) }?)
            })?;
        }
        sequence.set(rnd);
        Ok(())
    }
}

/// Writes the key `next` returns for each selected row, one of `symbols`.
fn draw_keys(
    cx: &mut Cx,
    symbols: Symbols,
    out: &mut Vector,
    mut next: impl FnMut() -> Result<i32, RowError>,
) -> KernelResult<()> {
    let failures = &mut *cx.failures;
    let keys = out.dense::<i32>(cx.rows)?;
    cx.sel.try_for_each(
        #[inline(always)]
        |row| {
            if let Some(key) = keys.get_mut(row).filter(|_| !failures.is_failed(row)) {
                match next() {
                    Ok(next) => *key = next,
                    Err(error) => failures.fail(row, error)?,
                }
            }
            Ok(())
        },
    )?;
    out.set_symbols(Some(symbols));
    Ok(())
}

/// `rnd_str(V)` and `rnd_varchar(V)`: one of the texts of the list.
struct TextList<E> {
    texts: AcVec<View>,
    choice: Choice,
    /// What the views point at.
    _arena: Arena,
    encoding: PhantomData<fn() -> E>,
}

fn prepare_list<E: Encoding>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let mut texts = AcVec::new_in(cx.allocator.clone());
    let mut arena = Arena::new(cx.allocator.clone());
    for index in 0..args.len() {
        for view in args.get(index)?.values::<View>()? {
            // SAFETY: the preparation evaluated the text.
            texts.push(unsafe { view.copy_to(E::TYPE, &mut arena) }?)?;
        }
    }
    let choice = Choice::of(texts.len())?;
    let kernel = TextList::<E> {
        texts,
        choice,
        _arena: arena,
        encoding: PhantomData,
    };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

impl<E: Encoding> PreparedKernel for TextList<E> {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, _args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let sequence = sequence(&cx.services)?;
        let mut rnd = sequence.get();
        compute(cx, false, out, |_, _| {
            Ok(self.texts[self.choice.next(&mut rnd)])
        })?;
        sequence.set(rnd);
        Ok(())
    }
}

/// How a function picks one of its symbols.
trait Pick: Send + Sync + 'static {
    fn pick(&self, rnd: &mut Rnd) -> usize;
}

impl Pick for Choice {
    #[inline(always)]
    fn pick(&self, rnd: &mut Rnd) -> usize {
        self.next(rnd)
    }
}

/// With odds of their own.
struct Weighted {
    /// For each symbol the probability of it or one before.
    cumulative: AcVec<f64>,
}

impl Weighted {
    /// `weights` holds a weight per symbol.
    fn new(mut weights: AcVec<f64>, sum: f64) -> Self {
        let mut cumulative = 0.0;
        for weight in weights.iter_mut() {
            cumulative += *weight / sum;
            *weight = cumulative;
        }
        Self { cumulative: weights }
    }

    /// The symbols of ranks 1 to `count`, whose odds fall as the power `alpha`
    /// of the rank.
    fn zipf(count: usize, alpha: f64, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut weights = AcVec::with_capacity_in(count, allocator.clone())?;
        let mut sum = 0.0;
        for ranks in (1..=count).step_by(LANES) {
            let powers = vmath::pow(
                V::from_array(from_fn(|at| (ranks + at) as f64)),
                splat(alpha),
            );
            for power in powers.as_array().iter().take(count + 1 - ranks) {
                let weight = 1.0 / power;
                sum += weight;
                weights.push(weight)?;
            }
        }
        Ok(Self::new(weights, sum))
    }
}

impl Pick for Weighted {
    #[inline(always)]
    fn pick(&self, rnd: &mut Rnd) -> usize {
        let value = rnd.next_double();
        // `Numbers.compare` takes values a tolerance apart for equal, and
        // rounding may leave the last probability below 1
        self.cumulative
            .partition_point(|&probability| value - probability > DOUBLE_TOLERANCE)
            .min(self.cumulative.len() - 1)
    }
}

/// A symbol a [`Pick`] picks. All states share the dictionary, which nothing
/// changes.
struct SymbolList<P> {
    /// The key of each symbol: a text listed twice has one key, and NULL its
    /// own.
    keys: AcVec<i32>,
    dictionary: Arc<Dictionary, QdbAllocator>,
    pick: P,
}

/// A symbol of the texts of every `step`-th argument from `first` on.
fn symbols<P: Pick>(
    cx: &SetupCx,
    args: &Args,
    first: usize,
    step: usize,
    pick: impl FnOnce(usize) -> KernelResult<P>,
) -> Result<Prepared, Fault> {
    let (keys, dictionary) = listed(cx, args, first, step)?;
    let pick = pick(keys.len())?;
    Ok(Prepared::new(
        SymbolList { keys, dictionary, pick },
        cx.allocator,
    )?)
}

/// The key of each text of the arguments, and their dictionary.
fn listed(
    cx: &SetupCx,
    args: &Args,
    first: usize,
    step: usize,
) -> KernelResult<(AcVec<i32>, Arc<Dictionary, QdbAllocator>)> {
    let mut keys = AcVec::new_in(cx.allocator.clone());
    let dictionary = Dictionary::new(cx.allocator)?;
    let mut interner = Interner::new(dictionary.clone());
    for index in (first..args.len()).step_by(step) {
        for &view in args.get(index)?.values::<View>()? {
            // SAFETY: the preparation evaluated the text.
            keys.push(unsafe { key_of(&mut interner, view) }?)?;
        }
    }
    if keys.is_empty() {
        return Err(KernelError::invalid("a symbol of an empty list"));
    }
    Ok((keys, dictionary))
}

fn prepare_weighted(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let mut weights = AcVec::new_in(cx.allocator.clone());
    let mut sum = 0.0;
    for index in (1..args.len()).step_by(2) {
        let weight = args.get(index)?.first::<f64>()?;
        sum += weight;
        weights.push(weight)?;
    }
    symbols(cx, args, 0, 2, |count| {
        if weights.len() != count {
            return Err(KernelError::invalid("a weight for each symbol"));
        }
        Ok(Weighted::new(weights, sum))
    })
}

fn prepare_zipf(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let alpha = args.get(0)?.first::<f64>()?;
    symbols(cx, args, 1, 1, |count| {
        Weighted::zipf(count, alpha, cx.allocator)
    })
}

fn prepare_zipf_count(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let alpha = args.get(0)?.first::<f64>()?;
    let count = positive(int(args, 1)?, "symbols")?;
    let mut keys = AcVec::with_capacity_in(count, cx.allocator.clone())?;
    let dictionary = Dictionary::new(cx.allocator)?;
    let mut interner = Interner::new(dictionary.clone());
    for symbol in 0..count {
        // "sym" and the ten digits of the largest INT
        let mut name = [0u8; 16];
        let mut rest = name.as_mut_slice();
        write!(rest, "sym{symbol}").map_err(|_| KernelError::invalid("a name past its room"))?;
        let len = 16 - rest.len();
        let units = name.map(|byte| [byte, 0]);
        keys.push(interner.intern(Utf16::bytes(&units[..len]))?)?;
    }
    let kernel = SymbolList {
        keys,
        dictionary,
        pick: Weighted::zipf(count, alpha, cx.allocator)?,
    };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

impl<P: Pick> PreparedKernel for SymbolList<P> {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, _args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let sequence = sequence(&cx.services)?;
        let mut rnd = sequence.get();
        draw_keys(cx, Symbols::of(&self.dictionary), out, || {
            Ok(self.keys[self.pick.pick(&mut rnd)])
        })?;
        sequence.set(rnd);
        Ok(())
    }
}

/// `list(V)`: the symbols in turns, from the first of each execution on.
struct Turns {
    keys: AcVec<i32>,
    dictionary: Arc<Dictionary, QdbAllocator>,
}

fn prepare_turns(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let (keys, dictionary) = listed(cx, args, 0, 1)?;
    Ok(Prepared::new(Turns { keys, dictionary }, cx.allocator)?)
}

impl PreparedKernel for Turns {
    /// The symbol of the next row.
    type Scratch = i64;

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<i64> {
        Ok(0)
    }

    fn open(&self, next: &mut i64, _services: &Services) -> KernelResult<()> {
        *next = 0;
        Ok(())
    }

    fn count<'a>(&self, next: &'a mut i64) -> Option<&'a mut i64> {
        Some(next)
    }

    fn run(&self, cx: &mut Cx, _args: &Args, next: &mut i64, out: &mut Vector) -> KernelResult<()> {
        draw_keys(cx, Symbols::of(&self.dictionary), out, || {
            let key = self.keys[*next as usize];
            *next += 1;
            if *next as usize == self.keys.len() {
                *next = 0;
            }
            Ok(key)
        })
    }
}

/// `rnd_bin`: bytes, each the low byte of a draw.
struct AnyBinary {
    lo: i64,
    /// The number of lengths, or none for the length `lo`, which draws nothing.
    range: Option<Remainder>,
    rate: Option<NullRate>,
}

/// The length of `rnd_bin()`.
const BINARY_SIZE: i64 = 32;

fn prepare_binary(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let kernel = if args.is_empty() {
        AnyBinary { lo: BINARY_SIZE, range: None, rate: None }
    } else {
        let (lo, hi) = (args.get(0)?.first::<i64>()?, args.get(1)?.first::<i64>()?);
        AnyBinary {
            lo,
            range: (lo < hi).then(|| Remainder::by(hi - lo + 1)),
            rate: Some(NullRate::of(args, 2)?),
        }
    };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

impl PreparedKernel for AnyBinary {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, _args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let sequence = sequence(&cx.services)?;
        let mut rnd = sequence.get();
        compute(cx, false, out, |_, arena| {
            if let Some(rate) = self.rate {
                if rate.is_null_positive(&mut rnd)? {
                    return Ok(View::NULL);
                }
            }
            let size = match self.range {
                Some(range) => self.lo + range.of(rnd.next_positive_long())?,
                None => self.lo,
            } as usize;
            arena
                .reserve(size, 1)?
                .iter_mut()
                .for_each(|byte| *byte = rnd.next_byte() as u8);
            Ok(View::binary(arena.commit(size)?))
        })?;
        sequence.set(rnd);
        Ok(())
    }
}

/// `ColumnType.ARRAY_NDIMS_LIMIT`.
const MAX_DIMS: usize = 32;

/// `rnd_double_array`.
struct AnyArray {
    rate: OneIn,
    /// The exclusive bound of a random length, less one.
    max_len: i32,
    /// The lengths, or none for random ones.
    lengths: AcVec<i32>,
    dims: usize,
    /// The most elements an array has.
    limit: i32,
    /// Where an array of more elements fails.
    position: i32,
}

fn prepare_array(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let dims = array_dims(cx.ty);
    let mut lengths = AcVec::new_in(cx.allocator.clone());
    for index in 4..args.len() {
        lengths.push(int(args, index)?)?;
    }
    if !(1..=MAX_DIMS).contains(&dims) || !lengths.is_empty() && lengths.len() != dims {
        return Err(KernelError::invalid(format!(
            "a random array of {dims} dimensions and {} lengths",
            lengths.len()
        ))
        .into());
    }
    let kernel = AnyArray {
        rate: OneIn::of(int(args, 0)?),
        max_len: int(args, 1)?,
        lengths,
        dims,
        limit: int(args, 2)?,
        position: int(args, 3)?,
    };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

/// `ColumnType.decodeArrayDimensionality`.
fn array_dims(ty: SqlType) -> usize {
    (ty.code() >> 14 & 0x1F) as usize + 1
}

/// The type of an array as `ty`, of `dims` dimensions.
fn with_dims(ty: SqlType, dims: usize) -> SqlType {
    SqlType::of(ty.code() & !(0x1F << 14) | (dims as i32 - 1) << 14)
}

impl PreparedKernel for AnyArray {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, _args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let sequence = sequence(&cx.services)?;
        let mut rnd = sequence.get();
        let ty = cx.ty;
        compute(cx, false, out, |_, arena| {
            let mut lengths = [0i32; MAX_DIMS];
            let dims = if self.lengths.is_empty() {
                let dims = rnd.next_exponential(self.dims as i32 - 1) as usize + 1;
                for length in &mut lengths[..dims] {
                    *length = rnd.next_exponential(self.max_len) + 1;
                }
                dims
            } else {
                lengths[..self.dims].copy_from_slice(&self.lengths);
                self.dims
            };
            let lengths = &lengths[..dims];
            let count = if lengths.iter().any(|&length| length <= 0) {
                0
            } else {
                lengths
                    .iter()
                    .fold(1u64, |count, &length| count.saturating_mul(length as u64))
            };
            if count > self.limit.max(0) as u64 {
                let shape = arena.reserve(dims * 4, 4)?;
                for (target, length) in shape.as_chunks_mut::<4>().0.iter_mut().zip(lengths) {
                    *target = length.to_le_bytes();
                }
                let args = [self.position as i64, self.limit as i64];
                let error = RowError::new(ErrorKind::RandomArraySize, args);
                return Err(error.with_data(arena.commit(dims * 4)?).into());
            }
            // the shape, and the elements from the next multiple of 8 on
            let shape_size = (dims * 4).next_multiple_of(8);
            let size = (count as usize)
                .checked_mul(8)
                .and_then(|size| size.checked_add(shape_size))
                .filter(|&size| size <= i32::MAX as usize)
                .ok_or_else(|| {
                    KernelError::query(format!("a random array too large {lengths:?}"))
                })?;
            let entry = arena.reserve(size, 8)?;
            let (shape, elements) = entry.split_at_mut(shape_size);
            shape.fill(0);
            for (target, length) in shape.as_chunks_mut::<4>().0.iter_mut().zip(lengths) {
                *target = length.to_le_bytes();
            }
            for element in elements.as_chunks_mut::<8>().0 {
                let value = if self.rate.is_null(&mut rnd) {
                    f64::from_bits(nulls::DOUBLE_BITS)
                } else {
                    rnd.next_double()
                };
                *element = value.to_le_bytes();
            }
            let entry = arena.commit(size)?;
            // the value may have fewer dimensions than the type of the call says
            Ok(View::array(entry, with_dims(ty, dims).code())?)
        })?;
        sequence.set(rnd);
        Ok(())
    }
}
