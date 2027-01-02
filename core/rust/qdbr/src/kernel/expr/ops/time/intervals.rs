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

//! The kernels of intervals, of BETWEEN, of an IN over instants and intervals,
//! and of the comparison of an instant with a text that may be more precise
//! than it.
//!
//! The bounds of such a comparison are an INTERVAL: the first instant of the
//! operand's type not before the one the other side spells, and the last one
//! not after it. An IN reads the ranges its elements spell as INTERVALs too.
//!
//! The lowering writes these operations, which are no operations of Java:
//! - `EQ_TEMPORAL(a, b)`, whose sides are instants or bounds;
//! - `IN_RANGES(key, interval, ...)`, whose ranges are the same for all rows;
//! - `IN_ELEMENTS(key, element, ...)`, whose elements change from row to row:
//!   instants, or the BOOLEAN of an IN over some of the elements;
//! - `IN_INTERVAL(key, interval)`;
//! - `DAY_INTERVAL(now[, zone])`, the day of TODAY, TOMORROW and YESTERDAY,
//!   whose immediate is the number of days from the one of `now`.

use std::ops::Range;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Mask, Select, Simd};

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::division::Divisor;
use crate::kernel::expr::ops::kernels::{
    boolean, gather, is_true, lanes, map1, map2, scatter, splat, try_map1, Operand, ALL_LANES,
    LANES, V,
};
use crate::kernel::expr::ops::ranges::{self, Integers};
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::time::calendar::{Micros, Nanos, LONG_NULL};
use crate::kernel::expr::ops::time::locale::{locale, ENGLISH};
use crate::kernel::expr::ops::time::rows::{for_lanes, map_rows, Enable, Rows};
use crate::kernel::expr::ops::time::scalar::Scale;
use crate::kernel::expr::ops::time::texts::{rescale, Shared};
use crate::kernel::expr::ops::time::zone::ZoneFn;
use crate::kernel::expr::ops::time::zones::{map_zone, ZoneCache, ZoneUnit};
use crate::kernel::expr::ops::time::{bound_type, imm, timestamp_arg};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx};
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{
    one_by_one, source_type, Args, Conversion, Cx, Kernel, KernelFn, Mode, Op, Scope, Staging,
};
use crate::kernel::expr::rows::keep_present;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Sel, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};

pub(in crate::kernel::expr::ops) const FAMILY: Family =
    Family::new(resolve).with_conversions(conversion);

const NULL_INTERVAL: [u64; 2] = [LONG_NULL as u64; 2];
/// The nanoseconds of a microsecond (and microseconds of a millisecond).
const MICRO: i64 = 1_000;
/// Largest DATE (milliseconds) whose multiplication by [`MICRO`] does not overflow `i64`.
const MAX_MICROS_DATE: i64 = i64::MAX / MICRO;
/// Bias shifting `[-2^52, 2^52 - 1]` (about +-142.8 million years of DATE milliseconds) into
/// `[0, 2^53 - 1]`, where bits 53..=63 are all zero.
const SAFE_DATE_BIAS: i64 = 1i64 << 52;
/// High bits that are zero iff `d.wrapping_add(SAFE_DATE_BIAS)` lies in `[0, 2^53 - 1]`.
const SAFE_DATE_MASK: u64 = 0xFFE0_0000_0000_0000;

/// An operand that holds the first and the last instant of a range at each
/// row: an INTERVAL, or an instant that is both.
#[derive(Copy, Clone)]
enum Span<'a> {
    Instant(Operand<'a, i64>),
    /// Instants in nanoseconds, each the range from the first microsecond not
    /// before it to the last one not after it.
    Nanos(Operand<'a, i64>),
    Shared(V<i64>, V<i64>),
    /// The bounds of each row, one after the other.
    Each(&'a [u64]),
}

impl<'a> Span<'a> {
    /// The range of a vector of the type `ty`.
    fn of(vector: &'a Vector, ty: SqlType, rows: usize) -> KernelResult<Self> {
        if ty.tag() != tag::INTERVAL {
            return Ok(Self::Instant(Operand::of_rows(vector, rows)?));
        }
        Ok(match vector.per_row::<[u64; 2]>(rows)? {
            PerRow::Shared([first, last]) => Self::Shared(splat(first as i64), splat(last as i64)),
            PerRow::Each(ranges) => Self::Each(ranges.as_flattened()),
        })
    }

    /// The range of a vector of the type `ty` in the precision of `key`.
    fn within(vector: &'a Vector, ty: SqlType, key: SqlType, rows: usize) -> KernelResult<Self> {
        if ty.is_timestamp_nano() && !key.is_timestamp_nano() {
            return Ok(Self::Nanos(Operand::of_rows(vector, rows)?));
        }
        Self::of(vector, ty, rows)
    }

    /// The first and the last instant of the rows of the enabled lanes.
    #[inline(always)]
    fn gather(self, rows: Rows, enable: Enable) -> (V<i64>, V<i64>) {
        match self {
            Self::Instant(instants) => {
                let instant = instants.gather(rows, enable);
                (instant, instant)
            }
            Self::Nanos(instants) => {
                let instant = instants.gather(rows, enable);
                let quotient = const { Divisor::of(MICRO) }.div(instant);
                let rest = instant - quotient * splat(MICRO);
                let is_null = instant.simd_eq(splat(LONG_NULL));
                // the lanes of a mask are -1 where it is set
                let last = quotient + rest.simd_lt(splat(0)).to_simd();
                let first = quotient - rest.simd_gt(splat(0)).to_simd();
                (
                    is_null.select(instant, first),
                    is_null.select(instant, last),
                )
            }
            Self::Shared(first, last) => (first, last),
            Self::Each(bounds) => {
                let first = rows + rows;
                let bound = |rows| gather(bounds, rows, enable).cast::<i64>();
                (bound(first), bound(first + Rows::splat(1)))
            }
        }
    }
}

fn no_failure(_: Rows, _: Enable) -> KernelResult<RowError> {
    Err(KernelError::invalid("a comparison of instants cannot fail"))
}

/// Computes a BOOLEAN from the ranges of two operands.
#[inline(always)]
fn compare(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    f: impl Fn((V<i64>, V<i64>), (V<i64>, V<i64>)) -> Mask<i64, LANES> + Copy,
) -> KernelResult<()> {
    let (left, right) = (args.get(0)?, args.get(1)?);
    let is_shared = left.is_scalar() && right.is_scalar();
    let a = Span::of(left, args.ty(0)?, cx.rows)?;
    let b = Span::of(right, args.ty(1)?, cx.rows)?;
    match (a, b) {
        // the instants of a column and the range a text spells
        (Span::Instant(_), Span::Shared(first, last)) => {
            return map1(
                cx,
                left,
                out,
                #[inline(always)]
                |a| boolean(f((a, a), (first, last))),
            );
        }
        (Span::Shared(first, last), Span::Instant(_)) => {
            return map1(
                cx,
                right,
                out,
                #[inline(always)]
                |b| boolean(f((first, last), (b, b))),
            );
        }
        (Span::Instant(_), Span::Instant(_)) => {
            return map2(
                cx,
                left,
                right,
                out,
                #[inline(always)]
                |a, b| boolean(f((a, a), (b, b))),
            );
        }
        _ => {}
    }
    map_rows(
        cx,
        is_shared,
        out,
        #[inline(always)]
        |rows, enable| {
            let holds = f(a.gather(rows, enable), b.gather(rows, enable));
            (boolean(holds), ALL_LANES)
        },
        no_failure,
    )
}

/// An instant equals a text when the text spells it exactly at the precision
/// of the operand. NULL equals NULL.
fn equal<const NEGATED: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    compare(
        cx,
        args,
        out,
        #[inline(always)]
        |a, b| a.0.simd_max(b.0).simd_le(a.1.simd_min(b.1)) ^ Mask::splat(NEGATED),
    )
}

/// Reads side `index` of an equality of instants in `target`, the type the
/// equality compares in.
pub(in crate::kernel::expr::ops) fn equality_side(
    raw: &RawInstr,
    cx: &Context,
    index: usize,
    target: SqlType,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<()> {
    let side = cx.arg(raw, index)?;
    let mode = if side.scope == Scope::Execution && is_instant(side.ty) {
        Mode::CompareOnce
    } else {
        Mode::Compare
    };
    convert_arg(raw, cx, index, target, mode, conversions)
}

fn is_instant(ty: SqlType) -> bool {
    matches!(ty.tag(), tag::DATE | tag::TIMESTAMP)
}

/// An INTERVAL of microseconds in nanoseconds, and [`Mode::CompareOnce`].
fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    let Conversion { target, mode } = conversion;
    if source.tag() == tag::INTERVAL && mode == Mode::Cast {
        let bounds = (bound_type(source)?, bound_type(target)?);
        let is_widening = bounds == (SqlType::TIMESTAMP_MICRO, SqlType::TIMESTAMP_NANO);
        return is_widening.then_some(Op::Kernel(Kernel::new(widen, true)));
    }
    if mode != Mode::CompareOnce || !is_instant(source) || !is_instant(target) {
        return None;
    }
    Some(Op::Prepared(Preparer::new(
        |cx, args| {
            let instant = args.get(0)?.first::<i64>()?;
            let compared = rescale(instant, source_type(cx.imms)?, cx.ty)?;
            Ok(Prepared::new(Shared(compared), cx.allocator)?)
        },
        SetupArgs::at(0),
    )))
}

/// An INTERVAL of microseconds in nanoseconds, each bound as the instant it is.
fn widen(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let widened = |[first, last]: [u64; 2]| -> Result<[u64; 2], RowError> {
        let bound = |instant: u64| {
            rescale(
                instant as i64,
                SqlType::TIMESTAMP_MICRO,
                SqlType::TIMESTAMP_NANO,
            )
        };
        Ok([bound(first)? as u64, bound(last)? as u64])
    };
    let ranges = args.get(0)?.per_row::<[u64; 2]>(cx.rows)?;
    let (sel, failures) = (cx.sel, &mut *cx.failures);
    if let PerRow::Shared(range) = ranges {
        return match widened(range) {
            Ok(range) => out.set_scalar(range),
            Err(error) => {
                out.set_scalar(NULL_INTERVAL)?;
                sel.try_for_each(|row| failures.fail(row, error))
            }
        };
    }
    let values = out.dense::<[u64; 2]>(cx.rows)?;
    if let (Sel::All(_), PerRow::Each(ranges)) = (sel, &ranges) {
        let task = Widen {
            from: ranges.as_flattened(),
            to: values.as_flattened_mut(),
        };
        if dispatch(cx.tier, task) {
            return Ok(());
        }
    }
    sel.try_for_each(|row| match widened(ranges.at(row)) {
        Ok(range) => {
            values[row] = range;
            Ok(())
        }
        Err(error) => failures.fail(row, error),
    })
}

/// Converts instants from microseconds to nanoseconds, NULL to NULL, and
/// returns whether each fits.
struct Widen<'a> {
    from: &'a [u64],
    to: &'a mut [u64],
}

impl SimdTask for Widen<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> bool {
        let nanos = |instants: V<i64>| {
            let is_null = instants.simd_eq(splat(LONG_NULL));
            let fits = instants.simd_ge(splat(i64::MIN / MICRO))
                & instants.simd_le(splat(i64::MAX / MICRO));
            (
                is_null.select(instants, instants * splat(MICRO)),
                is_null | fits,
            )
        };
        let mut all_fit = Mask::splat(true);
        let (from, from_rest) = self.from.as_chunks::<LANES>();
        let (to, to_rest) = self.to.as_chunks_mut::<LANES>();
        for (from, to) in from.iter().zip(to) {
            let (value, fits) = nanos(V::from_array(*from).cast());
            *to = value.cast().to_array();
            all_fit &= fits;
        }
        // the lanes past the end are zeros, which fit
        let mut last = [0; LANES];
        last[..from_rest.len()].copy_from_slice(from_rest);
        let (value, fits) = nanos(V::from_array(last).cast());
        to_rest.copy_from_slice(&value.cast().to_array()[..from_rest.len()]);
        (all_fit & fits).all()
    }
}

/// EQ_INTERVAL of two intervals of one type.
fn equal_intervals<const NEGATED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    compare(
        cx,
        args,
        out,
        #[inline(always)]
        |a, b| (a.0.simd_eq(b.0) & a.1.simd_eq(b.1)) ^ Mask::splat(NEGATED),
    )
}

/// INTERVAL_START and INTERVAL_END.
fn bound<const IS_END: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let intervals = args.get(0)?;
    let is_shared = intervals.is_scalar();
    let intervals = Span::of(intervals, args.ty(0)?, cx.rows)?;
    map_rows(
        cx,
        is_shared,
        out,
        #[inline(always)]
        |rows, enable| {
            let (start, end) = intervals.gather(rows, enable);
            (if IS_END { end } else { start }, ALL_LANES)
        },
        no_failure,
    )
}

/// Whether an instant lies between the first instant of one endpoint and the
/// last one of the other, in either order. Nothing is between NULL and
/// another instant, and no NULL is between two. An endpoint in microseconds
/// that the nanoseconds of the key cannot hold fails, the first one before
/// the second is read.
fn between<const WIDENS: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let key = args.ty(0)?;
    let is_date = key == SqlType::DATE;
    let (instants, a, b) = (args.get(0)?, args.get(1)?, args.get(2)?);
    let is_shared = instants.is_scalar() && a.is_scalar() && b.is_scalar();
    let has_shared_endpoints = a.is_scalar() && b.is_scalar();
    let a = Endpoint::<WIDENS>::of(a, args.ty(1)?, key, cx.rows)?;
    let b = Endpoint::<WIDENS>::of(b, args.ty(2)?, key, cx.rows)?;
    let error = |rows: Rows, enable: Enable| {
        let (first, second) = (a.range.gather(rows, enable), b.range.gather(rows, enable));
        let first = first.0.as_array()[0];
        let is_first = a.is_micros && first != LONG_NULL && first.checked_mul(MICRO).is_none();
        beyond_nanos(if is_first {
            first
        } else {
            second.0.as_array()[0]
        })
    };
    if has_shared_endpoints {
        // any row has them
        let (rows, enable) = lanes(&[0]);
        let (first, second) = (a.gather(rows, enable), b.gather(rows, enable));
        if (first.1 & second.1).test(0) {
            let (low, high) = bounds(first.0, second.0);
            let ([low, ..], [high, ..]) = (low.to_array(), high.to_array());
            if is_date {
                return between_date_shared(cx, instants, low, high, out);
            }
            return ranges::is_between(
                cx,
                instants,
                Integers::Long,
                [low, high].map(i128::from),
                out,
            );
        }
        return try_map1(
            cx,
            instants,
            out,
            #[inline(always)]
            |instant| {
                let instant = if is_date {
                    date_to_micros_vec(instant)
                } else {
                    instant
                };
                is_between(instant, first, second)
            },
            |_| error(rows, enable),
        );
    }
    let instants = Operand::<i64>::of_rows(instants, cx.rows)?;
    map_rows(
        cx,
        is_shared,
        out,
        #[inline(always)]
        |rows, enable| {
            let mut instant = instants.gather(rows, enable);
            if is_date {
                instant = date_to_micros_vec(instant);
            }
            is_between(instant, a.gather(rows, enable), b.gather(rows, enable))
        },
        |rows, enable| Ok(error(rows, enable)),
    )
}

/// Converts a vector of DATE milliseconds to microseconds using Java's wrapping multiplication,
/// preserving `LONG_NULL`.
#[inline(always)]
fn date_to_micros_vec(dates: V<i64>) -> V<i64> {
    let null = splat(LONG_NULL);
    dates.simd_eq(null).select(null, dates * splat(MICRO))
}

/// Moves inclusive microsecond bounds `[low_us, high_us]` inward into DATE milliseconds:
/// `low_ms = ceil(low_us / 1000)` and `high_ms = floor(high_us / 1000)`.
/// Requires `low_us <= high_us` (so neither is `LONG_NULL`).
#[inline(always)]
fn date_bounds_from_micros(low_us: i64, high_us: i64) -> (i64, i64) {
    let low_ms = low_us.div_euclid(MICRO) + i64::from(low_us.rem_euclid(MICRO) != 0);
    let high_ms = high_us.div_euclid(MICRO);
    (low_ms, high_ms)
}

/// Evaluates `date BETWEEN low_us AND high_us` directly in DATE milliseconds without multiplying
/// every row by 1000, while matching `MicrosTimestampDriver.fromDate` wrapping semantics for
/// extreme out-of-range dates via a cold batch-level fixup.
fn between_date_shared(
    cx: &Cx,
    instants: &Vector,
    low_us: i64,
    high_us: i64,
    out: &mut Vector,
) -> KernelResult<()> {
    if low_us > high_us {
        return out.set_scalar(0u8);
    }
    if instants.is_scalar() {
        let d = instants.first::<i64>()?;
        let is_within = if d == LONG_NULL {
            false
        } else {
            let us = d.wrapping_mul(MICRO);
            us != LONG_NULL && low_us <= us && us <= high_us
        };
        return out.set_scalar(is_within as u8);
    }
    let xs = instants
        .values::<i64>()?
        .get(..cx.rows)
        .ok_or_else(|| KernelError::invalid("date column shorter than batch"))?;
    let (low_ms, high_ms) = date_bounds_from_micros(low_us, high_us);
    if let Sel::Rows(selected) = cx.sel {
        // Dense selections (`>= 25%` of batch rows) run the branchless SIMD path below instead
        // of the scalar loop (`expr.md` M3); sparse selections evaluate only the selected rows
        // with branchless range comparison on the common safe-date path.
        if selected.len().saturating_mul(4) < cx.rows {
            let dst = out.dense::<u8>(cx.rows)?;
            for &row in selected {
                let row = row as usize;
                let (&d, slot) = (
                    xs.get(row).ok_or_else(|| {
                        KernelError::invalid(format!("row {row} outside the batch"))
                    })?,
                    dst.get_mut(row).ok_or_else(|| {
                        KernelError::invalid(format!("row {row} outside the batch"))
                    })?,
                );
                let is_safe = d == LONG_NULL
                    || ((d.wrapping_add(SAFE_DATE_BIAS) as u64) & SAFE_DATE_MASK) == 0;
                let is_within = if is_safe {
                    (d != LONG_NULL) & (d >= low_ms) & (d <= high_ms)
                } else {
                    let us = d.wrapping_mul(MICRO);
                    us != LONG_NULL && low_us <= us && us <= high_us
                };
                *slot = is_within as u8;
            }
            return Ok(());
        }
    }
    if low_ms > high_ms {
        if !dispatch(cx.tier, HasOutOfRangeDate { xs }) {
            return out.set_scalar(0u8);
        }
        let dst = out.dense::<u8>(cx.rows)?;
        dst.fill(0);
        fixup_wrapping_dates(xs, low_us, high_us, dst);
        return Ok(());
    }
    let dst = out.dense::<u8>(cx.rows)?;
    let has_out_of_range = dispatch(cx.tier, BetweenDate { xs, low_ms, high_ms, out: dst });
    if has_out_of_range {
        fixup_wrapping_dates(xs, low_us, high_us, dst);
    }
    Ok(())
}

/// Fused range test on DATE milliseconds that also checks whether any row leaves
/// `[-2^52, 2^52 - 1]`. Returns `true` when the cold wrapping fixup must inspect the batch.
struct BetweenDate<'a> {
    xs: &'a [i64],
    low_ms: i64,
    high_ms: i64,
    out: &'a mut [u8],
}

impl SimdTask for BetweenDate<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<I: Isa>(self, simd: I) -> bool {
        let Self { xs, low_ms, high_ms, out } = self;
        let bias = splat(SAFE_DATE_BIAS);
        let null_v = splat(LONG_NULL);
        let mut or_bits = Simd::<u64, LANES>::splat(0);
        // `low_ms >= -MAX_MICROS_DATE > i64::MIN` and `high_ms <= MAX_MICROS_DATE`, so the shifted
        // signed test `(x - start) < end` works for both `low_ms == high_ms` (`end = i64::MIN + 1`)
        // and `low_ms < high_ms`, never overflows, and always rejects `LONG_NULL`.
        let start = low_ms.wrapping_sub(i64::MIN);
        let end = high_ms.wrapping_sub(start).wrapping_add(1);
        let (start_v, end_v) = (splat(start), splat(end));
        let (x_chunks, x_tail) = xs.as_chunks::<32>();
        let (o_chunks, o_tail) = out.as_chunks_mut::<32>();
        for (x_chunk, o_chunk) in x_chunks.iter().zip(o_chunks.iter_mut()) {
            let mut masks = [0i64; 32];
            for lane in 0..4 {
                let x = V::<i64>::from_slice(&x_chunk[lane * LANES..]);
                or_bits |= x.simd_ne(null_v).to_simd().cast::<u64>() & (x + bias).cast::<u64>();
                masks[lane * LANES..(lane + 1) * LANES]
                    .copy_from_slice(&(x - start_v).simd_lt(end_v).to_simd().to_array());
            }
            // SAFETY: every lane came from `Mask::to_simd()`.
            let combined = unsafe { Mask::from_simd_unchecked(Simd::from_array(masks)) };
            *o_chunk = simd.booleans(combined).to_array();
        }
        for (&d, slot) in x_tail.iter().zip(o_tail.iter_mut()) {
            if d != LONG_NULL {
                or_bits[0] |= d.wrapping_add(SAFE_DATE_BIAS) as u64;
            }
            *slot = (low_ms <= d && d <= high_ms) as u8;
        }
        (or_bits.reduce_or() & SAFE_DATE_MASK) != 0
    }
}

/// Checks whether any non-NULL DATE value in `xs` lies outside `[-2^52, 2^52 - 1]`.
struct HasOutOfRangeDate<'a> {
    xs: &'a [i64],
}

impl SimdTask for HasOutOfRangeDate<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<I: Isa>(self, _: I) -> bool {
        let bias = splat(SAFE_DATE_BIAS);
        let null_v = splat(LONG_NULL);
        let mut or_bits = Simd::<u64, LANES>::splat(0);
        let (chunks, tail) = self.xs.as_chunks::<LANES>();
        for chunk in chunks {
            let x = V::<i64>::from_array(*chunk);
            or_bits |= x.simd_ne(null_v).to_simd().cast::<u64>() & (x + bias).cast::<u64>();
        }
        for &d in tail {
            if d != LONG_NULL {
                or_bits[0] |= d.wrapping_add(SAFE_DATE_BIAS) as u64;
            }
        }
        (or_bits.reduce_or() & SAFE_DATE_MASK) != 0
    }
}

/// Recomputes `d.wrapping_mul(MICRO) in [low_us, high_us]` for any extreme DATE whose
/// conversion to microseconds wraps in `i64`.
#[cold]
#[inline(never)]
fn fixup_wrapping_dates(xs: &[i64], low_us: i64, high_us: i64, out: &mut [u8]) {
    for (&d, slot) in xs.iter().zip(out.iter_mut()) {
        if d != LONG_NULL && !(-MAX_MICROS_DATE..=MAX_MICROS_DATE).contains(&d) {
            let us = d.wrapping_mul(MICRO);
            *slot = (us != LONG_NULL && low_us <= us && us <= high_us) as u8;
        }
    }
}

/// The first and the last instant between the endpoints. No instant is as late as
/// the first one and as early as the last one where an endpoint is NULL, and NULL
/// is before all of the first ones.
#[inline(always)]
fn bounds(a: (V<i64>, V<i64>), b: (V<i64>, V<i64>)) -> (V<i64>, V<i64>) {
    let null = splat(LONG_NULL);
    let has_none = a.0.simd_eq(null) | b.0.simd_eq(null);
    (
        has_none.select(splat(i64::MAX), a.0.simd_min(b.0)),
        has_none.select(null, a.1.simd_max(b.1)),
    )
}

/// Whether the instants lie between the endpoints, each with the lanes that
/// have one, and the bits of the lanes that do not fail.
#[inline(always)]
fn is_between(
    instants: V<i64>,
    (a, is_a): ((V<i64>, V<i64>), Mask<i64, LANES>),
    (b, is_b): ((V<i64>, V<i64>), Mask<i64, LANES>),
) -> (V<u8>, u64) {
    let null = splat(LONG_NULL);
    let is_first = instants.simd_ne(null) & a.0.simd_ne(null);
    let is_present = is_first & b.0.simd_ne(null);
    let is_within = a.0.simd_min(b.0).simd_le(instants) & instants.simd_le(a.1.simd_max(b.1));
    // no row reads an endpoint after a NULL
    let ok = instants.simd_eq(null) | is_a & (is_b | !is_first);
    (boolean(is_present & is_within), ok.to_bitmask())
}

/// The error of an instant in microseconds beyond the range of nanoseconds.
fn beyond_nanos(micros: i64) -> RowError {
    let types = [SqlType::TIMESTAMP_MICRO, SqlType::TIMESTAMP_NANO].map(|ty| ty.code() as i64);
    RowError::new(ErrorKind::InconvertibleLong, [micros, types[0], types[1]])
}

/// An endpoint of a BETWEEN; `WIDENS` where one may be in microseconds and the
/// key in nanoseconds.
#[derive(Copy, Clone)]
struct Endpoint<'a, const WIDENS: bool> {
    range: Span<'a>,
    is_micros: bool,
}

impl<'a, const WIDENS: bool> Endpoint<'a, WIDENS> {
    fn of(vector: &'a Vector, ty: SqlType, key: SqlType, rows: usize) -> KernelResult<Self> {
        Ok(Self {
            range: Span::within(vector, ty, key, rows)?,
            is_micros: WIDENS && widens(ty, key),
        })
    }

    /// The range of each row in the precision of the key, and the lanes that
    /// have one.
    #[inline(always)]
    fn gather(self, rows: Rows, enable: Enable) -> ((V<i64>, V<i64>), Mask<i64, LANES>) {
        let (first, last) = self.range.gather(rows, enable);
        if WIDENS && self.is_micros {
            let (nanos, is_within) = to_nanos(first);
            return ((nanos, nanos), is_within);
        }
        ((first, last), Mask::splat(true))
    }
}

/// Whether the values of an endpoint of the type `ty` are in microseconds and
/// those of the key in nanoseconds. A number is in the precision of the key.
fn widens(ty: SqlType, key: SqlType) -> bool {
    ty.is_timestamp_micro() && key.is_timestamp_nano()
}

/// Keeps the rows whose operands are present: BETWEEN reads no operand after a
/// NULL, or after one that fails.
fn keep_bounded(
    tier: Tier,
    args: &Args,
    stages: Range<usize>,
    rows: usize,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let key = args.ty(0)?;
    let is_date = key == SqlType::DATE;
    // the key is a range of one instant; index by actual argument position so stage 2
    // (`stages = 1..2`) stores `args[1]` at slot 1 and never treats it as `args[0]` (DATE).
    let mut operands = [None; 3];
    for index in stages {
        if let Some(slot) = operands.get_mut(index) {
            *slot = Some(Endpoint::<true>::of(
                args.get(index)?,
                args.ty(index)?,
                key,
                rows,
            )?);
        }
    }
    keep_lanes(
        tier,
        sel,
        kept,
        #[inline(always)]
        |rows, enable| {
            let mut is_open = Mask::splat(true);
            for (index, operand) in operands.iter().enumerate() {
                let Some(operand) = operand else {
                    continue;
                };
                let ((mut first, _), is_within) = operand.gather(rows, enable);
                if index == 0 && is_date {
                    first = date_to_micros_vec(first);
                }
                is_open &= is_within & first.simd_ne(splat(LONG_NULL));
            }
            Ok(is_open.to_bitmask())
        },
    )
}

/// `RecordSinkFactory.microsEqualsNanos`: whether instants in microseconds and
/// in nanoseconds are the same.
#[inline(always)]
fn micros_equal_nanos(micros: V<i64>, nanos: V<i64>) -> Mask<i64, LANES> {
    const LAST: i64 = i64::MAX / MICRO;
    let is_within = micros.simd_ge(splat(-LAST)) & micros.simd_le(splat(LAST));
    let is_equal = is_within & (micros * splat(MICRO)).simd_eq(nanos);
    let null = splat(LONG_NULL);
    is_equal | (micros.simd_eq(null) & nanos.simd_eq(null))
}

/// An element of an IN that changes from row to row.
#[derive(Copy, Clone)]
enum Element<'a> {
    /// Whether an IN over other elements holds.
    Found(Operand<'a, u8>),
    Instant(Operand<'a, i64>),
    /// Instants in nanoseconds for a key in microseconds.
    Nanos(Operand<'a, i64>),
}

impl<'a> Element<'a> {
    fn of(args: &Args<'a>, index: usize, rows: usize) -> KernelResult<Self> {
        let (value, ty) = (args.get(index)?, args.ty(index)?);
        Ok(if ty.tag() == tag::BOOLEAN {
            Self::Found(Operand::of_rows(value, rows)?)
        } else if ty.is_timestamp_nano() && !args.ty(0)?.is_timestamp_nano() {
            Self::Nanos(Operand::of_rows(value, rows)?)
        } else {
            Self::Instant(Operand::of_rows(value, rows)?)
        })
    }

    /// The lanes that hold the element's instant in `keys`.
    #[inline(always)]
    fn holds(self, keys: V<i64>, rows: Rows, enable: Enable) -> V<u8> {
        match self {
            Self::Found(found) => boolean(is_true(found.gather(rows, enable))),
            Self::Instant(instants) => boolean(instants.gather(rows, enable).simd_eq(keys)),
            Self::Nanos(nanos) => boolean(micros_equal_nanos(keys, nanos.gather(rows, enable))),
        }
    }
}

/// Whether an instant is one of the elements; NULL is one when an element is
/// NULL. A row reads no element after the first that holds its key, so what
/// the others say of the row counts for nothing.
fn in_elements(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let mut is_shared = true;
    for index in 0..args.len() {
        is_shared &= args.get(index)?.is_scalar();
    }
    let (sel, rows) = if is_shared {
        (Sel::All(1), 1)
    } else {
        (cx.sel, cx.rows)
    };
    let found = out.dense::<u8>(rows)?;
    let keys = Operand::<i64>::of_rows(args.get(0)?, cx.rows)?;
    for index in 1..args.len() {
        let element = Element::of(args, index, cx.rows)?;
        dispatch(
            cx.tier,
            Search { sel, keys, element, is_first: index == 1, found },
        )?;
    }
    if is_shared {
        out.share_first()?;
    }
    Ok(())
}

/// Adds to `found` the rows whose key is `element`.
struct Search<'a, 'f> {
    sel: Sel<'a>,
    keys: Operand<'a, i64>,
    element: Element<'a>,
    is_first: bool,
    found: &'f mut [u8],
}

impl SimdTask for Search<'_, '_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<I: Isa>(self, _: I) -> KernelResult<()> {
        let Self { sel, keys, element, is_first, found } = self;
        for_lanes(
            sel,
            #[inline(always)]
            |rows, enable| {
                let mut holds = element.holds(keys.gather(rows, enable), rows, enable);
                if !is_first {
                    holds |= gather(found, rows, enable);
                }
                scatter(holds, found, rows, enable);
                Ok(())
            },
        )
    }
}

/// Keeps the rows whose key none of the elements holds.
fn keep_unfound(
    tier: Tier,
    args: &Args,
    stages: Range<usize>,
    rows: usize,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let keys = Operand::<i64>::of_rows(args.get(0)?, rows)?;
    // the first stage reads the key
    let elements = stages.start.max(1)..stages.end;
    keep_lanes(
        tier,
        sel,
        kept,
        #[inline(always)]
        |lanes, enable| {
            let key = keys.gather(lanes, enable);
            let mut found = V::splat(0);
            for index in elements.clone() {
                found |= Element::of(args, index, rows)?.holds(key, lanes, enable);
            }
            Ok(!is_true(found).to_bitmask())
        },
    )
}

/// Appends to `kept` the rows of `sel` in the lanes whose bits `is_open` sets.
fn keep_lanes(
    tier: Tier,
    sel: Sel,
    kept: &mut AcVec<u32>,
    is_open: impl Fn(Rows, Enable) -> KernelResult<u64>,
) -> KernelResult<()> {
    // Reserve `+ LANES` so `simd.write_kept` always has 8 writable `u32` slots at the tail.
    kept.reserve(sel.len() + LANES)?;
    dispatch(tier, Keep { sel, is_open, kept })
}

struct Keep<'a, 'k, F> {
    sel: Sel<'a>,
    is_open: F,
    kept: &'k mut AcVec<u32>,
}

impl<F: Fn(Rows, Enable) -> KernelResult<u64>> SimdTask for Keep<'_, '_, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<I: Isa>(self, simd: I) -> KernelResult<()> {
        let Self { sel, is_open, kept } = self;
        for_lanes(
            sel,
            #[inline(always)]
            |rows, enable| {
                let open = (enable.to_bitmask() & is_open(rows, enable)?) as u8;
                if open != 0 {
                    let row_arr: [u32; LANES] = rows.cast::<u32>().to_array();
                    let len = kept.len();
                    debug_assert!(kept.capacity() - len >= LANES);
                    // SAFETY: `keep_lanes` reserved `sel.len() + LANES` and at most `sel.len()`
                    // rows are ever written, so `len..len + LANES` is within allocated capacity.
                    let written =
                        unsafe { simd.write_kept(&row_arr, open, kept.as_mut_ptr().add(len)) };
                    // SAFETY: `write_kept` initialized `written` rows in `len..len + written`.
                    unsafe { kept.set_len(len + written) };
                }
                Ok(())
            },
        )
    }
}

/// The union of ranges as disjoint ones in ascending order.
struct Ranges {
    first: AcVec<i64>,
    last: AcVec<i64>,
}

impl Ranges {
    /// `IntervalUtils.sortAndUnionInPlace`.
    fn new(ranges: &mut [[i64; 2]], allocator: &QdbAllocator) -> KernelResult<Self> {
        ranges.sort_unstable();
        let mut first = AcVec::with_capacity_in(ranges.len(), allocator.clone())?;
        let mut last = AcVec::<i64>::with_capacity_in(ranges.len(), allocator.clone())?;
        for &[start, end] in ranges.iter() {
            match last.last_mut() {
                Some(before) if start <= *before => *before = end.max(*before),
                _ => {
                    first.push(start)?;
                    last.push(end)?;
                }
            }
        }
        Ok(Self { first, last })
    }

    /// The lanes whose instant is in a range, for at least one range.
    #[inline(always)]
    fn holds(&self, instants: V<i64>) -> Mask<i64, LANES> {
        let (first, last) = (&self.first[..], &self.last[..]);
        // the first range that ends at or after an instant is among the
        // `count` ranges from `at`, or none is
        let mut at = Rows::splat(0);
        let mut count = first.len();
        while count > 1 {
            let half = count / 2;
            let ends = gather(last, at + Rows::splat(half - 1), Mask::splat(true));
            let is_after = ends.simd_lt(instants);
            at += is_after
                .cast::<isize>()
                .select(Rows::splat(half), Rows::splat(0));
            count -= half;
        }
        let first = gather(first, at, Mask::splat(true));
        let last = gather(last, at, Mask::splat(true));
        first.simd_le(instants) & instants.simd_le(last)
    }
}

/// Whether an instant is in one of the ranges, NULL included.
struct InRanges(Ranges);

impl PreparedKernel for InRanges {
    type Scratch = ();

    fn scratch(&self, _: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        map1(
            cx,
            args.get(0)?,
            out,
            #[inline(always)]
            |instants| boolean(self.0.holds(instants)),
        )
    }
}

fn prepare_ranges(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let mut ranges = AcVec::new_in(cx.allocator.clone());
    for index in 1..args.len() {
        for range in args.get(index)?.values::<[u64; 2]>()? {
            let range = range.map(|bound| bound as i64);
            // a range that wraps around the ends of the 64 bits holds nothing
            if range[0] <= range[1] {
                ranges.push(range)?;
            }
        }
    }
    if ranges.is_empty() {
        return Ok(Prepared::new(Shared(0u8), cx.allocator)?);
    }
    let ranges = Ranges::new(&mut ranges, cx.allocator)?;
    Ok(Prepared::new(InRanges(ranges), cx.allocator)?)
}

/// The nanoseconds of instants in microseconds, NULL for NULL, and the lanes
/// that have some.
#[inline(always)]
fn to_nanos(micros: V<i64>) -> (V<i64>, Mask<i64, LANES>) {
    const LAST: i64 = i64::MAX / MICRO;
    let is_null = micros.simd_eq(splat(LONG_NULL));
    let is_within = micros.simd_ge(splat(-LAST)) & micros.simd_le(splat(LAST));
    (
        is_null.select(micros, micros * splat(MICRO)),
        is_null | is_within,
    )
}

/// `TimestampDriver.inInterval`: whether an instant is in the interval of its
/// row. An instant or a bound that the nanoseconds of the other cannot hold
/// fails; Java looks at the bounds from the start.
fn in_interval(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (key, bounds) = (args.ty(0)?, bound_type(args.ty(1)?));
    let (keys, intervals) = (args.get(0)?, args.get(1)?);
    let is_shared = keys.is_scalar() && intervals.is_scalar();
    let keys = Operand::<i64>::of_rows(keys, cx.rows)?;
    let intervals = Span::of(intervals, args.ty(1)?, cx.rows)?;
    let bounds = bounds.unwrap_or(key);
    let null = splat(LONG_NULL);
    let (widens_key, widens_bounds) = (
        !key.is_timestamp_nano() && bounds.is_timestamp_nano(),
        key.is_timestamp_nano() && !bounds.is_timestamp_nano(),
    );
    map_rows(
        cx,
        is_shared,
        out,
        #[inline(always)]
        |rows, enable| {
            let mut key = keys.gather(rows, enable);
            let (mut start, mut end) = intervals.gather(rows, enable);
            let is_present = key.simd_ne(null) & (start.simd_ne(null) | end.simd_ne(null));
            let mut ok = Mask::splat(true);
            if widens_key {
                (key, ok) = to_nanos(key);
            }
            if widens_bounds {
                let (nanos, is_start) = to_nanos(start);
                start = nanos;
                let (nanos, is_end) = to_nanos(end);
                end = nanos;
                ok = is_start & is_end;
            }
            let is_within = key.simd_ge(start) & key.simd_le(end);
            (
                boolean(is_present & is_within),
                (ok | !is_present).to_bitmask(),
            )
        },
        |rows, enable| {
            let value = if widens_key {
                keys.gather(rows, enable).as_array()[0]
            } else {
                let (start, end) = intervals.gather(rows, enable);
                let start = start.as_array()[0];
                if start != LONG_NULL && start.checked_mul(MICRO).is_none() {
                    start
                } else {
                    end.as_array()[0]
                }
            };
            Ok(beyond_nanos(value))
        },
    )
}

/// The interval of two instants of the types `types`, in the precision of the
/// interval type `ty`. NULL when a bound is.
fn interval_of(
    bounds: [i64; 2],
    types: [SqlType; 2],
    ty: SqlType,
    position: i64,
) -> Result<[u64; 2], RowError> {
    let to = |index: usize| match (bound_type(ty), bound_type_of(types[index])) {
        (Some(to), Some(from)) => rescale(bounds[index], from, to),
        _ => Ok(bounds[index]),
    };
    let (start, end) = (to(0)?, to(1)?);
    if start == LONG_NULL || end == LONG_NULL {
        return Ok(NULL_INTERVAL);
    }
    if start > end {
        return Err(RowError::new(ErrorKind::IntervalBoundaries, [position]));
    }
    Ok([start as u64, end as u64])
}

/// The precision a bound has of itself: a number has none.
fn bound_type_of(ty: SqlType) -> Option<SqlType> {
    let ty = ty.timestamp_type();
    (ty != SqlType::UNDEFINED).then_some(ty)
}

/// The types an INTERVAL's bounds have in the call, before their conversion.
fn declared_types(imms: &[i64]) -> KernelResult<[SqlType; 2]> {
    Ok([
        SqlType::of(imm(imms, 0)? as i32),
        SqlType::of(imm(imms, 1)? as i32),
    ])
}

/// Computes the interval of each selected row, once when no operand changes
/// from row to row.
fn map_intervals(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    mut f: impl FnMut(usize) -> Result<[u64; 2], RowError>,
) -> KernelResult<()> {
    let mut is_shared = true;
    for index in 0..args.len() {
        is_shared &= args.get(index)?.is_scalar();
    }
    let (sel, failures) = (cx.sel, &mut *cx.failures);
    if is_shared {
        return match f(0) {
            Ok(interval) => out.set_scalar(interval),
            Err(error) => {
                out.set_scalar(NULL_INTERVAL)?;
                sel.try_for_each(|row| failures.fail(row, error))
            }
        };
    }
    let intervals = out.dense::<[u64; 2]>(cx.rows)?;
    sel.try_for_each(|row| {
        match f(row) {
            Ok(interval) => intervals[row] = interval,
            Err(error) => failures.fail(row, error)?,
        }
        Ok(())
    })
}

fn interval(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (types, ty) = (declared_types(cx.imms)?, cx.ty);
    let starts = args.get(0)?.per_row::<i64>(cx.rows)?;
    let ends = args.get(1)?.per_row::<i64>(cx.rows)?;
    map_intervals(cx, args, out, |row| {
        interval_of([starts.at(row), ends.at(row)], types, ty, 0)
    })
}

/// INTERVAL of two values that are the same for all rows, which Java computes
/// when the expression opens.
fn prepare_interval(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let bounds = [args.get(0)?.first::<i64>()?, args.get(1)?.first::<i64>()?];
    let position = cx.imms.get(2).copied().unwrap_or(0);
    let interval = interval_of(bounds, declared_types(cx.imms)?, cx.ty, position)?;
    Ok(Prepared::new(Shared(interval), cx.allocator)?)
}

/// INT_INTERVAL, which ends with the largest LONG when it has no end.
fn int_interval(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let widen = |value: i32| match value {
        nulls::INT => LONG_NULL as u64,
        value => value as i64 as u64,
    };
    let starts = args.get(0)?.per_row::<i32>(cx.rows)?;
    let ends = match args.len() {
        1 => None,
        _ => Some(args.get(1)?.per_row::<i32>(cx.rows)?),
    };
    map_intervals(cx, args, out, |row| {
        let end = ends.map_or(i64::MAX as u64, |ends| widen(ends.at(row)));
        Ok([widen(starts.at(row)), end])
    })
}

/// `AbstractDayIntervalWithTimezoneFunction.calculateInterval`: the day so many
/// days after the one of an instant in the zone of the row; NULL when the text
/// names no zone, and the day in UTC when it is NULL.
fn day_interval<U: ZoneUnit>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let shift = imm(cx.imms, args.len())?;
    let nows = args.get(0)?.per_row::<i64>(cx.rows)?;
    let zones = match args.len() {
        1 => PerRow::Shared(View::NULL),
        _ => args.get(1)?.per_row::<View>(cx.rows)?,
    };
    let locale = locale(ENGLISH)?;
    let mut cache = ZoneCache::<U>::new(&locale);
    let day = <U as Scale>::DAY;
    map_intervals(cx, args, out, |row| {
        let (now, text) = (nows.at(row), zones.at(row));
        let zone = if text.is_null() {
            None
        } else {
            // SAFETY: the row is selected, and the operand a STRING.
            let zone = unsafe { cache.zone(text) };
            if zone.is_none() {
                return Ok(NULL_INTERVAL);
            }
            zone
        };
        let mapped = |function, instant: i64| match zone {
            Some(zone) => map_zone(zone, function, splat(instant)).as_array()[0],
            None => instant,
        };
        let shifted = mapped(ZoneFn::ToLocal, now).wrapping_add(shift.wrapping_mul(day));
        let start = shifted.div_euclid(day).wrapping_mul(day);
        let end = start.wrapping_add(day - 1);
        Ok([start, end].map(|bound| mapped(ZoneFn::ToUtc, bound) as u64))
    })
}

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let negated = raw.flags & flags::NEGATED != 0;
    let ty = |index| cx.arg_type(raw, index);
    let is_interval = |ty: SqlType| ty.tag() == tag::INTERVAL;
    let op = |run: KernelFn, can_fail| Ok(Some(Op::Kernel(Kernel::new(run, can_fail))));
    match (raw.name, raw.args.len()) {
        ("EQ_TEMPORAL", 2) if raw.imms.len() > 2 => {
            let target = SqlType::of(imm(raw.imms, 2)? as i32);
            for index in 0..2 {
                if !is_interval(ty(index)?) {
                    equality_side(raw, cx, index, target, conversions)?;
                }
            }
            op(
                if negated {
                    equal::<true>
                } else {
                    equal::<false>
                },
                false,
            )
        }
        ("EQ_INTERVAL", 2) => {
            // an untyped NULL is the NULL interval of the other argument's type
            let (a, b) = match (ty(0)?, ty(1)?) {
                (a, SqlType::NULL) => (a, a),
                (SqlType::NULL, b) => (b, b),
                types => types,
            };
            if a != b {
                // no two intervals of different types are equal
                let mut value = [0; 32];
                value[0] = negated as u8;
                return Ok(Some(cx.fixed(value)?));
            }
            if !is_interval(a) {
                return Ok(None);
            }
            for index in 0..2 {
                convert_arg(raw, cx, index, a, Mode::Implicit, conversions)?;
            }
            let run = if negated {
                equal_intervals::<true>
            } else {
                equal_intervals::<false>
            };
            op(run, false)
        }
        ("INTERVAL_START", 1) if is_interval(ty(0)?) => op(bound::<false>, false),
        ("INTERVAL_END", 1) if is_interval(ty(0)?) => op(bound::<true>, false),
        ("INT_INTERVAL", 1 | 2) => {
            for index in 0..raw.args.len() {
                convert_arg(raw, cx, index, SqlType::INT, Mode::Implicit, conversions)?;
            }
            op(int_interval, false)
        }
        ("INTERVAL", 2) => {
            timestamp_arg(raw, cx, 0, conversions)?;
            timestamp_arg(raw, cx, 1, conversions)?;
            if cx.arg(raw, 0)?.scope.max(cx.arg(raw, 1)?.scope) == Scope::Row {
                return op(interval, true);
            }
            Ok(Some(Op::Prepared(Preparer::new(
                prepare_interval,
                SetupArgs::from(0),
            ))))
        }
        ("DAY_INTERVAL", count @ (1 | 2)) if raw.imms.len() > count => {
            let Some(precision) = bound_type(raw.ty) else {
                return Ok(None);
            };
            if ty(0)? != precision
                || count > 1 && !text_arg(raw, cx, 1, SqlType::STRING, conversions)?
            {
                return Ok(None);
            }
            let run = if precision.is_timestamp_nano() {
                day_interval::<Nanos>
            } else {
                day_interval::<Micros>
            };
            op(run, false)
        }
        ("BETWEEN", 3) => {
            let is_shared_date = ty(0)? == SqlType::DATE
                && cx.arg(raw, 1)?.scope != Scope::Row
                && cx.arg(raw, 2)?.scope != Scope::Row;
            let key = if is_shared_date {
                SqlType::TIMESTAMP_MICRO
            } else {
                timestamp_arg(raw, cx, 0, conversions)?
            };
            let mut widens_any = false;
            for index in 1..3 {
                let endpoint = ty(index)?;
                if is_interval(endpoint) {
                    continue;
                }
                if endpoint == SqlType::DATE && key.is_timestamp_nano() {
                    // a DATE the nanoseconds cannot hold fails as a DATE, not as its microseconds
                    convert_arg(raw, cx, index, key, Mode::Compare, conversions)?;
                    continue;
                }
                let is_timed = endpoint.timestamp_type() != SqlType::UNDEFINED;
                let endpoint = timestamp_arg(raw, cx, index, conversions)?;
                if is_timed {
                    widens_any |= widens(endpoint, key);
                } else {
                    // a number is an instant in the precision of the key
                    convert_arg(raw, cx, index, SqlType::LONG, Mode::Implicit, conversions)?;
                }
            }
            let has_shared_endpoints =
                cx.arg(raw, 1)?.scope != Scope::Row && cx.arg(raw, 2)?.scope != Scope::Row;
            let has_fallible_endpoint = cx.arg(raw, 1)?.can_fail
                || cx.arg(raw, 2)?.can_fail
                || conversion_can_fail(ty(1)?, conversions.get(1).copied().flatten())
                || conversion_can_fail(ty(2)?, conversions.get(2).copied().flatten());
            let is_fast_kernel = has_shared_endpoints && !widens_any && !has_fallible_endpoint;
            let run = if widens_any {
                between::<true>
            } else {
                between::<false>
            };
            if is_fast_kernel {
                Ok(Some(Op::Kernel(Kernel::new(run, false).of_work(2))))
            } else {
                let kernel = Kernel::new(run, widens_any);
                Ok(Some(Op::Staged {
                    kernel,
                    staging: &Staging { operand: one_by_one, keep: keep_bounded },
                }))
            }
        }
        ("IN_TIMESTAMP" | "IN_TIMESTAMP_INTERVAL", 1) => Ok(Some(cx.fixed(Default::default())?)),
        ("IN_INTERVAL", 2) if is_interval(ty(1)?) => {
            timestamp_arg(raw, cx, 0, conversions)?;
            Ok(Some(Op::Guarded {
                kernel: Kernel::new(in_interval, true),
                first: 0,
                guard: keep_present::<{ tag::TIMESTAMP as i32 }>,
            }))
        }
        ("IN_RANGES", _) => {
            timestamp_arg(raw, cx, 0, conversions)?;
            for index in 1..raw.args.len() {
                let arg = cx.arg(raw, index)?;
                if !is_interval(arg.ty) || arg.scope == Scope::Row {
                    return Ok(None);
                }
            }
            Ok(Some(Op::Prepared(Preparer::new(
                prepare_ranges,
                SetupArgs::from(1),
            ))))
        }
        ("IN_ELEMENTS", 2..) => {
            let key = timestamp_arg(raw, cx, 0, conversions)?;
            for index in 1..raw.args.len() {
                let element = ty(index)?;
                match element.tag() {
                    tag::BOOLEAN => {}
                    // nanoseconds compare as they are
                    tag::TIMESTAMP if !key.is_timestamp_nano() => {}
                    tag::DATE | tag::TIMESTAMP => {
                        convert_arg(raw, cx, index, key, Mode::Compare, conversions)?;
                    }
                    _ if element.is_text() => return Ok(None),
                    _ => {
                        convert_arg(raw, cx, index, SqlType::LONG, Mode::Implicit, conversions)?;
                    }
                }
            }
            let kernel = Kernel::new(in_elements, false);
            Ok(Some(Op::Staged {
                kernel,
                staging: &Staging { operand: one_by_one, keep: keep_unfound },
            }))
        }
        _ => Ok(None),
    }
}

/// Returns whether applying `conv` to `source` (including through multi-step `Op::Through`) can
/// fail at runtime.
fn conversion_can_fail(mut source: SqlType, conv: Option<Conversion>) -> bool {
    let Some(conv) = conv else {
        return false;
    };
    for _ in 0..4 {
        let Ok(op) = crate::kernel::expr::registry::conversion(source, conv) else {
            return true;
        };
        match op {
            Op::Through(first) => {
                if conversion_can_fail(source, Some(first)) {
                    return true;
                }
                source = first.target;
            }
            other => return other.can_fail(),
        }
    }
    true
}

#[cfg(test)]
mod keep_lanes_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::simd::Isa as SimdIsa;

    #[test]
    fn keep_lanes_write_kept_matches_scalar_across_tiers() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        for &isa in SimdIsa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            for rows in [0usize, 1, 7, 8, 9, 16, 65] {
                let mut kept = AcVec::new_in(alloc.clone());
                keep_lanes(
                    tier,
                    Sel::All(rows),
                    &mut kept,
                    #[inline(always)]
                    |lanes, _| {
                        let arr = lanes.to_array();
                        let mut m = 0u64;
                        for (i, &r) in arr.iter().enumerate() {
                            if r % 3 == 0 || r % 7 == 1 {
                                m |= 1u64 << i;
                            }
                        }
                        Ok(m)
                    },
                )
                .unwrap();
                let expected: Vec<u32> = (0..rows)
                    .filter(|&r| r % 3 == 0 || r % 7 == 1)
                    .map(|r| r as u32)
                    .collect();
                assert_eq!(
                    kept.as_slice(),
                    expected.as_slice(),
                    "isa={} Sel::All({rows})",
                    isa.name()
                );

                let sparse: Vec<u32> = (0..rows as u32).filter(|&r| r % 2 == 1).collect();
                let mut kept_sparse = AcVec::new_in(alloc.clone());
                keep_lanes(
                    tier,
                    Sel::Rows(&sparse),
                    &mut kept_sparse,
                    #[inline(always)]
                    |lanes, _| {
                        let arr = lanes.to_array();
                        let mut m = 0u64;
                        for (i, &r) in arr.iter().enumerate() {
                            if r % 5 == 1 || r % 5 == 3 {
                                m |= 1u64 << i;
                            }
                        }
                        Ok(m)
                    },
                )
                .unwrap();
                let exp_sparse: Vec<u32> = sparse
                    .iter()
                    .copied()
                    .filter(|&r| r % 5 == 1 || r % 5 == 3)
                    .collect();
                assert_eq!(
                    kept_sparse.as_slice(),
                    exp_sparse.as_slice(),
                    "isa={} Sel::Rows len={}",
                    isa.name(),
                    sparse.len()
                );
            }
        }
    }
}
