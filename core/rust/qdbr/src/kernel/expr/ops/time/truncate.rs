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

//! Truncation: DATE_TRUNC, TIMESTAMP_FLOOR, TIMESTAMP_FLOOR_FROM and
//! TIMESTAMP_CEIL, over the floors and ceilings of
//! `Micros` and `Nanos`.
//!
//! The unit is a constant, so the preparation reads it once and turns it into
//! one of a few [`Floor`]s, each a loop of its own: a unit of fixed length is
//! a grid of that width, and a calendar unit a grid of months, whatever the
//! number of units and the origin.
//!
//! A bucket that starts before the instants is NULL, and one that ends after
//! them ends at the largest LONG.

use std::marker::PhantomData;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Select, StdFloat};

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::cast::has_long_conversions;
use crate::kernel::expr::ops::division::{to_double, to_long, Divisor, IntDivisor, SMALL};
use crate::kernel::expr::ops::kernels::{map1, splat, V};
use crate::kernel::expr::ops::time::buckets::FixedBuckets;
use crate::kernel::expr::ops::time::calendar::{
    batch_span, ceil_with_step, day_of, day_start, day_time_or_null, days_before_month,
    days_in_month, floor_with_remainder, is_leap_year, split, Civil, Micros, Nanos, Unit,
    LONG_NULL,
};
use crate::kernel::expr::ops::time::number::parse_int;
use crate::kernel::expr::ops::time::{setup_text, timestamp_arg};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Mode, Op};
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::Vector;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

/// Buckets of a fixed width.
#[derive(Copy, Clone, Debug)]
pub struct Grid {
    width: Divisor,
    /// Where a bucket starts, less whole widths.
    phase: i64,
    /// The width is `odd << zeros`, and `reciprocal` is `1 / odd`, rounded up.
    zeros: u32,
    odd: f64,
    reciprocal: f64,
    /// The largest distance from the phase that [`Self::floor`] divides as a
    /// double.
    reach: u64,
}

impl Grid {
    /// The grid of `width` with a bucket that starts at `origin`.
    pub fn new(width: i64, origin: i64) -> Option<Self> {
        let width = Divisor::new(width)?;
        let zeros = width.value.trailing_zeros();
        let odd = (width.value >> zeros) as f64;
        // below SMALL without the zeros, and below that of an instant less than
        // the phase, which wraps
        let reach = ((SMALL as u128 - 1) << zeros).min((i64::MAX - width.value) as u128);
        Some(Self {
            width,
            phase: origin.rem_euclid(width.value),
            zeros,
            odd,
            reciprocal: (1.0 / odd).next_up(),
            reach: reach as u64,
        })
    }

    /// The start of the bucket of each instant, or NULL when that is no
    /// instant; any number for a NULL.
    ///
    /// The distance from the phase loses the zeros it shares with the width, and
    /// the microseconds of a time after 1970 then fit a double, as do the
    /// nanoseconds for a width of a minute or more. Its product with the
    /// reciprocal is the quotient or above by less than `1 / odd`, so it has the
    /// integer below the quotient, and takes half the instructions of a division
    /// in integers.
    #[inline(always)]
    pub fn floor(self, instant: V<i64>) -> V<i64> {
        self.floor_as::<{ cfg!(target_arch = "aarch64") }>(instant)
    }

    /// [`Self::floor`] specialized on whether the tier has native `i64 <-> f64` vector
    /// conversions (`vcvtqq2pd`/`vcvttpd2qq` on AVX-512, `scvtf`/`fcvtzs` on NEON).
    #[inline(always)]
    pub fn floor_as<const IS_NATIVE: bool>(self, instant: V<i64>) -> V<i64> {
        // a NULL must not send its vector the long way
        let is_null = instant.simd_eq(splat(LONG_NULL));
        let distance = is_null.select(splat(0), instant - splat(self.phase));
        let distance = distance.cast::<u64>();
        if distance.simd_le(splat(self.reach)).all() {
            let zeros = splat(self.zeros as u64);
            // `distance <= self.reach <= i64::MAX`, so unsigned shift matches signed shift
            // while emitting a single `vpsrlvq` on AVX2 instead of 3-instruction `vpsraq` emu.
            let shifted = distance >> zeros;
            if IS_NATIVE {
                let units = shifted.cast::<i64>().cast::<f64>();
                let buckets = (units * splat(self.reciprocal)).floor();
                let prod = buckets * splat(self.odd);
                // SAFETY: `shifted < SMALL = 2^51`, so `0 <= prod < 2^51 < 2^63` and finite.
                let scaled = unsafe { prod.to_int_unchecked::<i64>() };
                return (scaled.cast::<u64>() << zeros).cast::<i64>() + splat(self.phase);
            }
            let units = to_double(shifted.cast::<i64>());
            let buckets = (units * splat(self.reciprocal)).floor();
            return (to_long(buckets * splat(self.odd)).cast::<u64>() << zeros).cast::<i64>()
                + splat(self.phase);
        }
        floor_with_remainder(instant, self.remainder(instant))
    }

    /// [`Self::floor`] dispatched to the active SIMD tier's conversion capability.
    #[inline(always)]
    pub fn floor_with<S: crate::kernel::simd::Simd>(self, _simd: S, instant: V<i64>) -> V<i64> {
        if S::HAS_LONG_CONVERSIONS {
            self.floor_as::<true>(instant)
        } else {
            self.floor_as::<false>(instant)
        }
    }

    /// The instants from one bucket to the next.
    pub fn width(self) -> i64 {
        self.width.value
    }

    /// `CommonUtils.gridRemainder`: the distance of each instant from the
    /// start of its bucket.
    #[inline(always)]
    pub fn remainder(self, instant: V<i64>) -> V<i64> {
        let remainder = self.width.floor_mod(instant) - splat(self.phase);
        let is_before = remainder.simd_lt(splat(0));
        remainder + is_before.select(splat(self.width.value), splat(0))
    }
}

/// Buckets of a number of months.
#[derive(Copy, Clone, Debug)]
pub struct MonthGrid {
    /// The months of a bucket.
    stride: i32,
    /// `1 / stride`, rounded up.
    reciprocal: f64,
    /// A multiple of the stride that makes the months from the origin to any
    /// instant positive.
    bias: i32,
    /// The month a bucket starts in, counted from January of the year 0.
    month: i32,
    /// The day of the month a bucket starts on, the last one of a shorter
    /// month, and its time of the day.
    day: i32,
    time: i64,
}

/// More months than lie between any two instants, of the 7.1 million at most.
const ALL_MONTHS: i32 = 12 * 700_000;

impl MonthGrid {
    /// The buckets of `stride` months, one of which starts with the month
    /// `month`.
    pub fn new(stride: i64, month: i32) -> Option<Self> {
        if stride <= 0 {
            return None;
        }
        // a longer bucket holds every instant from its origin on, too
        let stride = stride.min(ALL_MONTHS as i64) as i32;
        Some(Self {
            stride,
            reciprocal: (1.0 / stride as f64).next_up(),
            bias: (ALL_MONTHS as u32).next_multiple_of(stride as u32) as i32,
            month,
            day: 1,
            time: 0,
        })
    }

    /// The buckets of `stride` months from `origin`.
    fn from<U: Unit>(stride: i64, origin: i64) -> Option<Self> {
        let (day, time) = split::<U>(splat(origin));
        let civil = Civil::of(day);
        let month = (civil.year * splat(12) + civil.month).as_array()[0] - 1;
        Some(Self {
            day: civil.day.as_array()[0],
            time: time.as_array()[0],
            ..Self::new(stride, month)?
        })
    }

    /// The months from one bucket to the next.
    pub fn stride(self) -> i32 {
        self.stride
    }

    /// The start of the bucket of each instant.
    #[inline(always)]
    pub fn floor<U: Unit>(self, instant: V<i64>) -> V<i64> {
        self.start::<U>(self.month::<U>(instant))
    }

    /// The month that the bucket of each instant starts in, counted from January of the
    /// year 0.
    #[inline(always)]
    pub fn month<U: Unit>(self, instant: V<i64>) -> V<i32> {
        let (day, time) = split::<U>(instant);
        let civil = Civil::of(day);
        let month = civil.year * splat(12) + civil.month - splat(1);
        // the division rounds down, and is exact as that of `quotient`
        let since = month - splat(self.month) + splat(self.bias);
        // SAFETY: the quotient lies between 0 and the dividend.
        let buckets: V<i32> =
            unsafe { (since.cast::<f64>() * splat(self.reciprocal)).to_int_unchecked() };
        let past = since - buckets * splat(self.stride);
        // a bucket that starts later in the month of the instant is the next
        let start_day = splat(self.day).simd_min(civil.days_in_month());
        let is_earlier = civil.day.simd_lt(start_day)
            | (civil.day.simd_eq(start_day) & time.simd_lt(splat(self.time)).cast::<i32>());
        let is_next = past.simd_eq(splat(0)) & is_earlier;
        month - past - is_next.select(splat(self.stride), splat(0))
    }

    /// The start of the bucket that starts in `month`, as [`MonthGrid::month`] tells.
    #[inline(always)]
    pub fn start<U: Unit>(self, month: V<i32>) -> V<i64> {
        const YEARS: i32 = 4_000_000;
        let shifted = (month + splat(12 * YEARS)).cast::<u32>();
        let year = const { IntDivisor::of(12) }.quotient(shifted);
        let month = (shifted - year * splat(12)).cast::<i32>() + splat(1);
        let year = year.cast::<i32>() - splat(YEARS);
        let last = days_in_month(month, is_leap_year(year));
        let day = day_of(year, month, splat(self.day).simd_min(last));
        day_time_or_null::<U>(day, self.time)
    }
}

/// How an operation truncates instants, none of them NULL.
#[derive(Copy, Clone, Debug)]
pub enum Floor {
    /// To the instant itself: a unit no longer than the precision.
    Same,
    Grid(Grid),
    /// To a bucket of nanoseconds, over microseconds: `floorNanosGrid`.
    Nanos {
        grid: Grid,
        stride: Divisor,
    },
    Month,
    Year,
    /// To a bucket of 2, 3, 4 or 6 months, the first of which starts the year.
    PartOfYear(i32),
    Months(MonthGrid),
    /// Up to the next bucket, even from the start of one.
    Ceil(Grid),
    CeilMonth,
    CeilYear,
}

/// The months from January of the year 0 to 1970, where the grids of days
/// and months start.
pub const EPOCH_MONTH: i32 = 12 * 1970;
/// The month the centuries and millennia start with.
const FIRST_MONTH: i32 = 12;

impl Floor {
    /// The floor to `stride` units of the length `unit`, as the letters of
    /// `TimestampFloorWithOriginMethod` name them, with a bucket at `origin`,
    /// or at the unit's own when that is NULL. `None` for a character that is
    /// no unit.
    pub fn new<U: Unit>(unit: u8, stride: i64, origin: i64) -> Option<Self> {
        let has_origin = origin != LONG_NULL;
        let from = |origin| if has_origin { origin } else { 0 };
        let grid = |width: i64, own: i64| {
            let width = width.checked_mul(stride)?;
            Grid::new(width, if has_origin { origin } else { own }).map(Self::Grid)
        };
        let months = |count: i64| {
            let stride = stride.saturating_mul(count);
            if !has_origin && matches!(stride, 2 | 3 | 4 | 6) {
                return Some(Self::PartOfYear(stride as i32));
            }
            Some(Self::Months(if has_origin {
                MonthGrid::from::<U>(stride, origin)?
            } else {
                MonthGrid::new(stride, EPOCH_MONTH)?
            }))
        };
        match unit {
            b'M' if stride == 1 && !has_origin => Some(Self::Month),
            b'y' if stride == 1 && !has_origin => Some(Self::Year),
            b'M' => months(1),
            b'y' => months(12),
            b'w' => grid(U::WEEK, U::WEEK_ORIGIN),
            b'd' => grid(U::DAY, 0),
            b'h' => grid(U::HOUR, 0),
            b'm' => grid(U::MINUTE, 0),
            b's' => grid(U::SECOND, 0),
            b'T' => grid(U::MILLI, 0),
            b'U' if U::MICRO == 1 && stride == 1 => Some(Self::Same),
            b'U' => grid(U::MICRO, 0),
            b'n' if stride == 1 => Some(Self::Same),
            b'n' if U::MICRO == 1 => Some(Self::Nanos {
                grid: Grid::new(stride, from(origin))?,
                stride: Divisor::new(stride)?,
            }),
            b'n' => grid(1, 0),
            _ => None,
        }
    }

    /// The floor DATE_TRUNC names, in the singular.
    fn named<U: Unit>(unit: &str) -> Option<Self> {
        let years = |count: i64, month: i32| MonthGrid::new(12 * count, month).map(Self::Months);
        match unit {
            "nanosecond" => Self::new::<U>(b'n', 1, LONG_NULL),
            "microsecond" => Self::new::<U>(b'U', 1, LONG_NULL),
            "millisecond" => Self::new::<U>(b'T', 1, LONG_NULL),
            "second" => Self::new::<U>(b's', 1, LONG_NULL),
            "minute" => Self::new::<U>(b'm', 1, LONG_NULL),
            "hour" => Self::new::<U>(b'h', 1, LONG_NULL),
            "day" => Self::new::<U>(b'd', 1, LONG_NULL),
            "week" => Self::new::<U>(b'w', 1, LONG_NULL),
            "month" => Self::new::<U>(b'M', 1, LONG_NULL),
            "quarter" => Self::new::<U>(b'M', 3, LONG_NULL),
            "year" => Self::new::<U>(b'y', 1, LONG_NULL),
            "decade" => years(10, EPOCH_MONTH),
            "century" => years(100, FIRST_MONTH),
            "millennium" => years(1000, FIRST_MONTH),
            _ => None,
        }
    }

    /// The ceiling `getTimestampCeilMethod` returns.
    fn ceil<U: Unit>(unit: u8) -> Option<Self> {
        let grid = |width: i64, origin: i64| Grid::new(width, origin).map(Self::Ceil);
        match unit {
            b'M' => Some(Self::CeilMonth),
            b'y' => Some(Self::CeilYear),
            b'w' => grid(U::WEEK, U::WEEK_ORIGIN),
            b'd' => grid(U::DAY, 0),
            b'h' => grid(U::HOUR, 0),
            b'm' => grid(U::MINUTE, 0),
            b's' => grid(U::SECOND, 0),
            b'T' => grid(U::MILLI, 0),
            b'U' if U::MICRO != 1 => grid(U::MICRO, 0),
            b'U' | b'n' => Some(Self::Same),
            _ => None,
        }
    }

    /// The buckets of the instants `first` and `last`, if all between them have the same width.
    /// Those before `origin` belong to the bucket that starts there.
    pub fn fixed_buckets<U: Unit>(
        self,
        first: i64,
        last: i64,
        origin: i64,
    ) -> Option<FixedBuckets> {
        let width = match self {
            Self::Same => 1,
            Self::Grid(grid) => grid.width(),
            _ => return None,
        };
        let bucket_of = |instant| self.eval_one::<U>(instant, origin);
        FixedBuckets::new(bucket_of(first), bucket_of(last), width)
    }

    /// Evaluates this floor on a single non-NULL instant with optional `origin`
    /// clamping, matching the vector loop bit-for-bit.
    #[inline(never)]
    pub fn eval_one<U: Unit>(self, instant: i64, origin: i64) -> i64 {
        if instant == LONG_NULL {
            return LONG_NULL;
        }
        if origin != LONG_NULL && instant < origin {
            return origin;
        }
        let instant = splat(instant);
        let result = match self {
            Self::Same => instant,
            Self::Grid(grid) => grid.floor(instant),
            Self::Nanos { grid, stride } => {
                let nanos = stride.floor_mod(grid.remainder(instant) * splat(Nanos::MICRO));
                let micros = const { Divisor::of(Nanos::MICRO) }.floor_div(nanos);
                let is_partial =
                    nanos.simd_ne(micros * splat(Nanos::MICRO)) & instant.simd_gt(micros);
                floor_with_remainder(instant, micros + is_partial.select(splat(1), splat(0)))
            }
            Self::Month => {
                let (day, time) = split::<U>(instant);
                let days = Civil::of(day).day - splat(1);
                floor_with_remainder(instant, day_start::<U>(days) + time)
            }
            Self::Year => {
                let (day, time) = split::<U>(instant);
                let days = Civil::of(day).day_of_year - splat(1);
                floor_with_remainder(instant, day_start::<U>(days) + time)
            }
            Self::PartOfYear(stride) => {
                let (day, time) = split::<U>(instant);
                let civil = Civil::of(day);
                let month = civil.month - splat(1);
                let first = ((month * splat(256 / stride + 1)) >> splat(8)) * splat(stride);
                let start = days_before_month(first + splat(1), civil.is_leap);
                let days = civil.day_of_year - splat(1) - start;
                floor_with_remainder(instant, day_start::<U>(days) + time)
            }
            Self::Months(grid) => grid.floor::<U>(instant),
            Self::Ceil(grid) => {
                ceil_with_step(instant, splat(grid.width.value) - grid.remainder(instant))
            }
            Self::CeilMonth => {
                let (day, time) = split::<U>(instant);
                let civil = Civil::of(day);
                let days = civil.days_in_month() - civil.day + splat(1);
                ceil_with_step(instant, day_start::<U>(days) - time)
            }
            Self::CeilYear => {
                let (day, time) = split::<U>(instant);
                let civil = Civil::of(day);
                let length = civil.is_leap.select(splat(366), splat(365));
                let days = length - civil.day_of_year + splat(1);
                ceil_with_step(instant, day_start::<U>(days) - time)
            }
        };
        result.as_array()[0]
    }

    /// Truncates the instants of `a`, an instant before `origin` to `origin`,
    /// which is NULL when there is none.
    pub fn run<U: Unit>(
        self,
        cx: &mut Cx,
        a: &Vector,
        origin: i64,
        out: &mut Vector,
    ) -> KernelResult<()> {
        if !matches!(self, Self::Same) {
            if let Some((min, _)) = batch_span(cx, a, |lo, hi| {
                let bucket = self.eval_one::<U>(lo, origin);
                bucket != LONG_NULL && bucket == self.eval_one::<U>(hi, origin)
            })? {
                return out.set_scalar(self.eval_one::<U>(min, origin));
            }
        }
        macro_rules! each {
            (|$instant:ident| $floor:expr) => {
                if origin == LONG_NULL {
                    map1(
                        cx,
                        a,
                        out,
                        #[inline(always)]
                        move |$instant: V<i64>| {
                            let is_null = $instant.simd_eq(splat(LONG_NULL));
                            is_null.select($instant, $floor)
                        },
                    )
                } else {
                    map1(
                        cx,
                        a,
                        out,
                        #[inline(always)]
                        move |$instant: V<i64>| {
                            let is_null = $instant.simd_eq(splat(LONG_NULL));
                            let is_before = $instant.simd_lt(splat(origin));
                            let floor = is_before.select(splat(origin), $floor);
                            is_null.select($instant, floor)
                        },
                    )
                }
            };
        }
        match self {
            Self::Same => each!(|instant| instant),
            Self::Grid(grid) => {
                if has_long_conversions(cx.tier) {
                    each!(|instant| grid.floor_as::<true>(instant))
                } else {
                    each!(|instant| grid.floor_as::<false>(instant))
                }
            }
            Self::Nanos { grid, stride } => each!(|instant| {
                let nanos = stride.floor_mod(grid.remainder(instant) * splat(Nanos::MICRO));
                let micros = const { Divisor::of(Nanos::MICRO) }.floor_div(nanos);
                let is_partial =
                    nanos.simd_ne(micros * splat(Nanos::MICRO)) & instant.simd_gt(micros);
                floor_with_remainder(instant, micros + is_partial.select(splat(1), splat(0)))
            }),
            Self::Month => each!(|instant| {
                let (day, time) = split::<U>(instant);
                let days = Civil::of(day).day - splat(1);
                floor_with_remainder(instant, day_start::<U>(days) + time)
            }),
            Self::Year => each!(|instant| {
                let (day, time) = split::<U>(instant);
                let days = Civil::of(day).day_of_year - splat(1);
                floor_with_remainder(instant, day_start::<U>(days) + time)
            }),
            Self::PartOfYear(stride) => each!(|instant| {
                let (day, time) = split::<U>(instant);
                let civil = Civil::of(day);
                let month = civil.month - splat(1);
                // the reciprocal, rounded up, is exact up to 11
                let first = ((month * splat(256 / stride + 1)) >> splat(8)) * splat(stride);
                let start = days_before_month(first + splat(1), civil.is_leap);
                let days = civil.day_of_year - splat(1) - start;
                floor_with_remainder(instant, day_start::<U>(days) + time)
            }),
            Self::Months(grid) => each!(|instant| grid.floor::<U>(instant)),
            Self::Ceil(grid) => each!(|instant| {
                ceil_with_step(instant, splat(grid.width.value) - grid.remainder(instant))
            }),
            Self::CeilMonth => each!(|instant| {
                let (day, time) = split::<U>(instant);
                let civil = Civil::of(day);
                let days = civil.days_in_month() - civil.day + splat(1);
                ceil_with_step(instant, day_start::<U>(days) - time)
            }),
            Self::CeilYear => each!(|instant| {
                let (day, time) = split::<U>(instant);
                let civil = Civil::of(day);
                let length = civil.is_leap.select(splat(366), splat(365));
                let days = length - civil.day_of_year + splat(1);
                ceil_with_step(instant, day_start::<U>(days) - time)
            }),
        }
    }
}

/// A truncation over timestamps of the precision `U`.
struct Truncation<U> {
    floor: Floor,
    origin: i64,
    unit: PhantomData<U>,
}

impl<U: Unit> PreparedKernel for Truncation<U> {
    type Scratch = ();

    fn scratch(&self, _: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn fixed_buckets(&self, first: i64, last: i64) -> Option<FixedBuckets> {
        self.floor.fixed_buckets::<U>(first, last, self.origin)
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        self.floor.run::<U>(cx, args.get(1)?, self.origin, out)
    }
}

/// `TimestampFloorFunctionFactory.stride` and `unit`, or the units of
/// `CommonUtils.getStrideMultiple` and `getStrideUnit`, which agree on every
/// text either accepts.
pub fn stride_and_unit(text: &str) -> Option<(i32, u8)> {
    let (&unit, stride) = text.as_bytes().split_last()?;
    let stride = if stride.is_empty() {
        1
    } else {
        parse_int(stride).filter(|&stride| stride > 0)?
    };
    Some((stride, unit))
}

/// `DateTruncFunctionFactory.unit`: the unit in the singular.
fn singular(unit: &str) -> &str {
    match unit {
        "centuries" => "century",
        unit => unit.strip_suffix('s').unwrap_or(unit),
    }
}

/// Reads argument `index` as the origin of the buckets.
pub fn origin_arg(
    raw: &RawInstr,
    cx: &Context,
    index: usize,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<()> {
    if cx.arg_type(raw, index)?.timestamp_type() == SqlType::UNDEFINED {
        // Java takes a number for an instant of the result's type
        return convert_arg(raw, cx, index, raw.ty, Mode::Implicit, conversions);
    }
    timestamp_arg(raw, cx, index, conversions)?;
    Ok(())
}

/// The origin in the precision `U`: `TimestampDriver.from`, which rounds
/// nanoseconds towards 0.
pub fn origin_of<U: Unit>(args: &Args) -> Result<i64, Fault> {
    let origin = args.get(2)?.first::<i64>()?;
    let source = args.ty(2)?;
    if origin == LONG_NULL || source == U::TYPE {
        return Ok(origin);
    }
    if source.is_timestamp_nano() {
        return Ok(origin / Nanos::MICRO);
    }
    origin.checked_mul(Nanos::MICRO).ok_or_else(|| {
        let types = [source.code() as i64, U::TYPE.code() as i64];
        RowError::new(ErrorKind::InconvertibleLong, [origin, types[0], types[1]]).into()
    })
}

fn prepare<U: Unit>(
    cx: &SetupCx,
    args: &Args,
    find: fn(&str, i64) -> Option<Floor>,
    origin: i64,
) -> Result<Prepared, Fault> {
    let unit = setup_text(args, 0)?.unwrap_or_default();
    let floor = find(&unit, origin)
        .ok_or_else(|| KernelError::invalid(format!("no unit of time [unit={unit}]")))?;
    let kernel = Truncation::<U> { floor, origin, unit: PhantomData };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

fn date_trunc<U: Unit>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let find = |unit: &str, _| Floor::named::<U>(singular(unit));
    prepare::<U>(cx, args, find, LONG_NULL)
}

fn timestamp_floor<U: Unit>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let find = |text: &str, _| {
        let (stride, unit) = stride_and_unit(text)?;
        Floor::new::<U>(unit, stride.into(), LONG_NULL)
    };
    prepare::<U>(cx, args, find, LONG_NULL)
}

fn timestamp_floor_from<U: Unit>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let find = |text: &str, origin| {
        let (stride, unit) = stride_and_unit(text)?;
        Floor::new::<U>(unit, stride.into(), origin)
    };
    prepare::<U>(cx, args, find, origin_of::<U>(args)?)
}

fn timestamp_ceil<U: Unit>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let find = |unit: &str, _| match unit.as_bytes() {
        [unit] => Floor::ceil::<U>(*unit),
        _ => None,
    };
    prepare::<U>(cx, args, find, LONG_NULL)
}

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let unit = SetupArgs::at(0);
    macro_rules! preparer {
        ($prepare:ident, $setup:expr) => {{
            let ty = timestamp_arg(raw, cx, 1, conversions)?;
            let prepare = if ty.is_timestamp_nano() {
                $prepare::<Nanos>
            } else {
                $prepare::<Micros>
            };
            Ok(Some(Op::Prepared(Preparer::new(prepare, $setup))))
        }};
    }
    match raw.name {
        "DATE_TRUNC" if raw.ty.is_timestamp() => preparer!(date_trunc, unit),
        "TIMESTAMP_CEIL" => preparer!(timestamp_ceil, unit),
        "TIMESTAMP_FLOOR" => preparer!(timestamp_floor, unit),
        "TIMESTAMP_FLOOR_FROM" => {
            origin_arg(raw, cx, 2, conversions)?;
            preparer!(timestamp_floor_from, unit.and(SetupArgs::at(2)))
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::ops::kernels::LANES;
    use rand::rngs::StdRng;
    use rand::{Rng, RngExt, SeedableRng};

    /// The start of the bucket of `instant`, which counts from `origin`.
    fn floor_of(instant: i64, width: i64, origin: i64) -> i64 {
        let distance = (instant as i128 - origin as i128).rem_euclid(width as i128);
        i64::try_from(instant as i128 - distance).unwrap_or(LONG_NULL)
    }

    #[test]
    fn a_grid_floors_every_instant() {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let mut widths = vec![1, 2, 3, 7, SMALL - 1, SMALL, SMALL + 1, 3 << 61, i64::MAX];
        widths.extend([1, 60, 900, 3_600, 86_400, 604_800].map(|seconds| seconds * 1_000_000));
        widths.extend([1, 60, 900, 3_600, 86_400, 604_800].map(|seconds| seconds * 1_000_000_000));
        widths
            .extend((0..3_000).map(|_| (rng.next_u64() >> rng.random_range(1..64)).max(1) as i64));
        let mut in_reach = 0;
        for width in widths {
            let origin = rng.next_u64() as i64 >> rng.random_range(0..64);
            let grid = Grid::new(width, origin).unwrap();
            for round in 0..20 {
                let sign = if round % 2 == 0 { i64::MAX } else { -1 };
                let bits = rng.random_range(0..64);
                let instants: [i64; LANES] = std::array::from_fn(|lane| match round {
                    0 => [
                        i64::MIN,
                        i64::MIN + 1,
                        -1,
                        0,
                        1,
                        grid.phase,
                        i64::MAX - 1,
                        i64::MAX,
                    ][lane],
                    1..6 if lane == round => LONG_NULL,
                    // around the start of a bucket
                    1..10 => ((rng.next_u64() as i64 & sign) >> bits)
                        .wrapping_div(width)
                        .wrapping_mul(width)
                        .wrapping_add(grid.phase)
                        .wrapping_add(rng.random_range(-1..2)),
                    _ => (rng.next_u64() as i64 & sign) >> bits,
                });
                let is_in_reach = |&instant: &i64| {
                    instant == LONG_NULL || (instant.wrapping_sub(grid.phase) as u64) <= grid.reach
                };
                in_reach += instants.iter().all(is_in_reach) as usize;
                let floors = grid.floor(V::from_array(instants)).to_array();
                let floors_native = grid.floor_as::<true>(V::from_array(instants)).to_array();
                let floors_sw = grid.floor_as::<false>(V::from_array(instants)).to_array();
                for ((instant, floor), (native, sw)) in instants
                    .into_iter()
                    .zip(floors)
                    .zip(floors_native.into_iter().zip(floors_sw))
                {
                    if instant != LONG_NULL {
                        let expected = floor_of(instant, width, origin);
                        assert_eq!(floor, expected, "{instant} by {width} from {origin}");
                        assert_eq!(
                            native, expected,
                            "native: {instant} by {width} from {origin}"
                        );
                        assert_eq!(sw, expected, "sw: {instant} by {width} from {origin}");
                    }
                }
            }
        }
        assert!(in_reach > 1_000, "{in_reach}");
    }
}
