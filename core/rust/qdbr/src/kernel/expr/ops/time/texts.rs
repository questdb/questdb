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

//! The conversions between text and DATE, TIMESTAMP and INTERVAL, and the text that a comparison
//! compares with an instant, `TemporalTextFunctionFactory`.
//!
//! A cast reads a timestamp literal, and NULL from any other text. An implicit
//! conversion also reads a number of instants and a PostgreSQL date, and fails
//! on any other text; it reads a timestamp in nanoseconds, whatever the
//! precision of the position that reads it. A comparison reads the instant a
//! text spells at the precision of the text, and compares with the instants of
//! its operand around it, see [`literal`](super::literal).

use std::sync::OnceLock;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::text::number::inconvertible_text;
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::time::calendar::{Micros, Nanos, LONG_NULL};
use crate::kernel::expr::ops::time::literal::{
    parse_bounds, parse_implicit, parse_literal, postgres_dates, utc_dates, Bounds, LiteralScale,
    Text,
};
use crate::kernel::expr::ops::time::pattern::{Pattern, PatternScale, Precision};
use crate::kernel::expr::ops::time::print::{Ink, PrintScale, Printer, ROWS};
use crate::kernel::expr::ops::time::rows::Chunks;
use crate::kernel::expr::ops::time::scalar::Millis;
use crate::kernel::expr::ops::time::{bound_type, imm, precision_of};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::prepared::{
    PrepareFn, Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx,
};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{
    text_arena, Args, Conversion, Cx, Kernel, KernelFn, Mode, Op, Scope,
};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Sel, Value, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};

pub(in crate::kernel::expr::ops) const FAMILY: Family =
    Family::new(resolve).with_conversions(conversion);

/// The kernel `$run` over the precision of `$ty` and the encoding of `$text`,
/// both types of the program.
macro_rules! by_types {
    ($run:ident, $ty:expr, $text:expr) => {{
        let (ty, is_utf8) = ($ty, $text.tag() == tag::VARCHAR);
        match (precision_of(ty), is_utf8) {
            (Precision::Millis, false) => $run::<Millis, Utf16>,
            (Precision::Millis, true) => $run::<Millis, Utf8>,
            (Precision::Micros, false) => $run::<Micros, Utf16>,
            (Precision::Micros, true) => $run::<Micros, Utf8>,
            (Precision::Nanos, false) => $run::<Nanos, Utf16>,
            (Precision::Nanos, true) => $run::<Nanos, Utf8>,
        }
    }};
}

fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    let Conversion { target, mode } = conversion;
    let is_text = |ty: SqlType| matches!(ty.tag(), tag::STRING | tag::VARCHAR);
    let (run, can_fail): (KernelFn, _) = match (source.tag(), target.tag()) {
        (_, tag::DATE | tag::TIMESTAMP) if is_text(source) => match mode {
            Mode::Cast => (by_types!(cast_text, target, source), false),
            Mode::Implicit => {
                let read = getter_type(target);
                (by_types!(read_text, read, source), true)
            }
            Mode::Compare if target != SqlType::TIMESTAMP_MICRO => {
                (by_types!(read_text, target, source), true)
            }
            _ => return None,
        },
        (tag::DATE | tag::TIMESTAMP, _) if is_text(target) => {
            (by_types!(print_time, source, target), false)
        }
        (tag::INTERVAL, tag::STRING) => (print_interval::<Utf16>, false),
        (tag::INTERVAL, tag::VARCHAR) => (print_interval::<Utf8>, false),
        _ => return None,
    };
    Some(Op::Kernel(Kernel::new(run, can_fail)))
}

/// Computes a value from the text of each selected row, and `null` from a NULL
/// one.
fn read_rows<E: Encoding, R: Value>(
    cx: &mut Cx,
    texts: &Vector,
    out: &mut Vector,
    null: R,
    read: impl Fn(&[E::Unit], View) -> Result<R, RowError>,
) -> KernelResult<()> {
    let texts = texts.per_row::<View>(cx.rows)?;
    let read = |row: usize| {
        let text = texts.at(row);
        if text.is_null() {
            return Ok(null);
        }
        // SAFETY: the row is selected, and the operand a text of `E`.
        read(unsafe { text.units::<E>() }, text)
    };
    let (sel, failures) = (cx.sel, &mut *cx.failures);
    if matches!(texts, PerRow::Shared(_)) {
        return match read(0) {
            Ok(value) => out.set_scalar(value),
            Err(error) => {
                out.set_scalar(null)?;
                sel.try_for_each(|row| failures.fail(row, error))
            }
        };
    }
    let values = out.dense::<R>(cx.rows)?;
    sel.try_for_each(|row| {
        match read(row) {
            Ok(value) => values[row] = value,
            Err(error) => failures.fail(row, error)?,
        }
        Ok(())
    })
}

/// A text as Java's `parseFloorLiteral` reads it, and as NULL when it is no
/// literal. The DATE of a SYMBOL has one form alone, see [`utc_dates`].
fn cast_text<S, E>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()>
where
    S: LiteralScale,
    E: Encoding,
    for<'a> &'a [E::Unit]: Text,
{
    if cx.ty == SqlType::DATE && cx.source_type()? == SqlType::SYMBOL {
        let dates = utc_dates()?;
        return read_rows::<E, i64>(cx, args.get(0)?, out, LONG_NULL, |text, _| {
            Ok(dates.parse(text))
        });
    }
    read_rows::<E, i64>(cx, args.get(0)?, out, LONG_NULL, |text, _| {
        Ok(parse_literal::<S>(text).unwrap_or(LONG_NULL))
    })
}

/// The type in which the getter of `target` reads a text: `getTimestamp` of a
/// text function returns nanoseconds, whoever reads them.
fn getter_type(target: SqlType) -> SqlType {
    if target == SqlType::TIMESTAMP_MICRO {
        SqlType::TIMESTAMP_NANO
    } else {
        target
    }
}

/// A text as an implicit conversion reads it, `TimestampDriver.implicitCast`.
fn read_text<S, E>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()>
where
    S: LiteralScale,
    E: Encoding,
    for<'a> &'a [E::Unit]: Text,
{
    let reading = Reading {
        source: cx.source_type()?,
        target: getter_type(cx.ty),
        position: 0,
        is_lenient: false,
    };
    read_instants::<S, E>(cx, args.get(0)?, out, reading)
}

fn read_instants<S, E>(
    cx: &mut Cx,
    texts: &Vector,
    out: &mut Vector,
    reading: Reading,
) -> KernelResult<()>
where
    S: LiteralScale,
    E: Encoding,
    for<'a> &'a [E::Unit]: Text,
{
    let dates = postgres_dates()?;
    read_rows::<E, i64>(cx, texts, out, LONG_NULL, |text, view| {
        reading.settle::<E, _>(parse_implicit::<S>(text, dates), LONG_NULL, view)
    })
}

/// How an operation reads a text that spells no instant.
#[derive(Copy, Clone)]
struct Reading {
    /// The type of the text.
    source: SqlType,
    /// The type it converts to.
    target: SqlType,
    position: i64,
    /// Whether the text reads as NULL, and does not fail.
    is_lenient: bool,
}

impl Reading {
    #[inline(always)]
    fn settle<E: Encoding, R>(self, value: Option<R>, null: R, text: View) -> Result<R, RowError> {
        match value {
            Some(value) => Ok(value),
            None if self.is_lenient => Ok(null),
            None => {
                let (source, target) = (self.source, self.target);
                Err(inconvertible_text(
                    text,
                    E::TYPE,
                    source,
                    target,
                    self.position,
                ))
            }
        }
    }
}

/// How a comparison reads the instant of a text as one value, as
/// `TemporalReading` names the ways.
#[derive(Copy, Clone, PartialEq, Eq)]
enum Side {
    /// No comparison reads it: the text converts implicitly.
    None,
    /// The last value not after the instant.
    Floor,
    /// The first value not before it.
    Ceil,
}

impl Side {
    fn of(code: i64) -> KernelResult<Self> {
        match code {
            0 => Ok(Self::None),
            1 => Ok(Self::Floor),
            2 => Ok(Self::Ceil),
            _ => Err(KernelError::invalid(format!("no reading of a text {code}"))),
        }
    }
}

/// The instant a text spells for a comparison. Its immediates after the type of
/// the text are the position of the text, its [`Side`] and whether it is
/// lenient.
fn temporal_text<S, E>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()>
where
    S: LiteralScale,
    E: Encoding,
    for<'a> &'a [E::Unit]: Text,
{
    let (reading, side) = temporal_reading(cx.imms, cx.ty)?;
    if side == Side::None {
        return read_instants::<S, E>(cx, args.get(0)?, out, reading);
    }
    let dates = postgres_dates()?;
    read_rows::<E, i64>(cx, args.get(0)?, out, LONG_NULL, |text, view| {
        let bounds = parse_bounds::<S>(text, dates);
        let bounds = reading.settle::<E, _>(bounds, Bounds::NULL, view)?;
        Ok(if side == Side::Ceil {
            bounds.ceil
        } else {
            bounds.floor
        })
    })
}

fn temporal_reading(imms: &[i64], target: SqlType) -> KernelResult<(Reading, Side)> {
    let reading = Reading {
        source: SqlType::of(imm(imms, 0)? as i32),
        target,
        position: imm(imms, 1)?,
        is_lenient: imm(imms, 3)? != 0,
    };
    Ok((reading, Side::of(imm(imms, 2)?)?))
}

/// The instants of an operand's type
/// around the one a text spells, the first not before it and the last not
/// after it, in the type the comparison compares in. The immediates after the
/// type of the text are its position, the type of the operand, the type of the
/// comparison and whether the text is lenient.
fn temporal_range<S, E>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()>
where
    S: LiteralScale,
    E: Encoding,
    for<'a> &'a [E::Unit]: Text,
{
    let (reading, compared) = range_reading(cx.imms)?;
    let dates = postgres_dates()?;
    let null = to_words(Bounds::NULL);
    read_rows::<E, [u64; 2]>(cx, args.get(0)?, out, null, |text, view| {
        let bounds = reading.settle::<E, _>(parse_bounds::<S>(text, dates), Bounds::NULL, view)?;
        Ok(to_words(rescale_bounds(bounds, reading.target, compared)?))
    })
}

fn range_reading(imms: &[i64]) -> KernelResult<(Reading, SqlType)> {
    let reading = Reading {
        source: SqlType::of(imm(imms, 0)? as i32),
        position: imm(imms, 1)?,
        target: SqlType::of(imm(imms, 2)? as i32),
        is_lenient: imm(imms, 4)? != 0,
    };
    Ok((reading, SqlType::of(imm(imms, 3)? as i32)))
}

fn to_words(bounds: Bounds) -> [u64; 2] {
    [bounds.ceil as u64, bounds.floor as u64]
}

/// The nanoseconds between two values of a DATE or a timestamp.
fn nanos_of(ty: SqlType) -> i64 {
    match precision_of(ty) {
        Precision::Millis => 1_000_000,
        Precision::Micros => 1_000,
        Precision::Nanos => 1,
    }
}

/// The instants of the type `to` that are not before the first and not after
/// the last one of `bounds`, instants of the type `from`:
/// `TimestampDriver.ceilFrom` and `floorFrom`. NULL stays NULL.
fn rescale_bounds(bounds: Bounds, from: SqlType, to: SqlType) -> Result<Bounds, RowError> {
    let ratio = nanos_of(to) / nanos_of(from);
    if ratio > 1 {
        return Ok(Bounds {
            ceil: Bounds::over(bounds.ceil, ratio).ceil,
            floor: Bounds::over(bounds.floor, ratio).floor,
        });
    }
    // Java converts the last instant first
    let floor = rescale(bounds.floor, from, to)?;
    Ok(Bounds { ceil: rescale(bounds.ceil, from, to)?, floor })
}

/// The instant of the type `to` that an instant of the type `from` is:
/// `TimestampDriver.from` and `fromDate`. NULL stays NULL.
pub(super) fn rescale(instant: i64, from: SqlType, to: SqlType) -> Result<i64, RowError> {
    let (source, target) = (nanos_of(from), nanos_of(to));
    if instant == LONG_NULL || source == target {
        return Ok(instant);
    }
    if source < target {
        return Ok(instant / (target / source));
    }
    match instant.checked_mul(source / target) {
        Some(instant) => Ok(instant),
        // only the nanoseconds check their range
        None if to != SqlType::TIMESTAMP_NANO => Ok(instant.wrapping_mul(source / target)),
        None => Err(RowError::new(
            ErrorKind::InconvertibleLong,
            [instant, from.code() as i64, to.code() as i64],
        )),
    }
}

/// A kernel that prepared the one value of its instruction.
pub(super) struct Shared<T>(pub T);

impl<T: Value + Send + Sync> PreparedKernel for Shared<T> {
    type Scratch = ();

    fn scratch(&self, _: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, _: &mut Cx, _: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        out.set_scalar(self.0)
    }
}

/// The text of argument 0 of a setup, a STRING or a VARCHAR, read by `read`
/// unless it is NULL.
fn setup_bounds<S, E>(args: &Args, reading: Reading) -> Result<Bounds, Fault>
where
    S: LiteralScale,
    E: Encoding,
    for<'a> &'a [E::Unit]: Text,
{
    let text = args.get(0)?.first::<View>()?;
    if text.is_null() {
        return Ok(Bounds::NULL);
    }
    // SAFETY: the preparation evaluated the argument, a text of `E`.
    let bounds = parse_bounds::<S>(unsafe { text.units::<E>() }, postgres_dates()?);
    Ok(reading.settle::<E, _>(bounds, Bounds::NULL, text)?)
}

/// [`temporal_text`] of a text that is the same for all rows, which Java reads
/// when the expression opens.
fn prepare_temporal_text<S, E>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault>
where
    S: LiteralScale,
    E: Encoding,
    for<'a> &'a [E::Unit]: Text,
{
    let (reading, side) = temporal_reading(cx.imms, cx.ty)?;
    let bounds = setup_bounds::<S, E>(args, reading)?;
    let instant = if side == Side::Ceil {
        bounds.ceil
    } else {
        bounds.floor
    };
    Ok(Prepared::new(Shared(instant), cx.allocator)?)
}

/// [`temporal_range`] of a text that is the same for all rows.
fn prepare_temporal_range<S, E>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault>
where
    S: LiteralScale,
    E: Encoding,
    for<'a> &'a [E::Unit]: Text,
{
    let (reading, compared) = range_reading(cx.imms)?;
    let bounds = setup_bounds::<S, E>(args, reading)?;
    let bounds = rescale_bounds(bounds, reading.target, compared)?;
    Ok(Prepared::new(Shared(to_words(bounds)), cx.allocator)?)
}

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    // a comparison with a SYMBOL reads its text for the rows, even one that no
    // row changes, and any other text of that kind when the expression opens
    let is_range = matches!(raw.name, "TEMPORAL_RANGE" | "SYMBOL_RANGE");
    let imm_count = if is_range { 5 } else { 4 };
    if !is_range && raw.name != "TEMPORAL_TEXT" || raw.args.len() != 1 || raw.imms.len() < imm_count
    {
        return Ok(None);
    }
    let source = if cx.arg_type(raw, 0)?.tag() == tag::VARCHAR {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    };
    if !text_arg(raw, cx, 0, source, conversions)? {
        return Ok(None);
    }
    let operand = if is_range {
        SqlType::of(imm(raw.imms, 2)? as i32)
    } else {
        raw.ty
    };
    let is_read = is_range || Side::of(imm(raw.imms, 2)?)? != Side::None;
    let is_opened = raw.name != "SYMBOL_RANGE" && cx.arg(raw, 0)?.scope != Scope::Row;
    if is_read && is_opened {
        let prepare: PrepareFn = if is_range {
            by_types!(prepare_temporal_range, operand, source)
        } else {
            by_types!(prepare_temporal_text, operand, source)
        };
        let setup = SetupArgs::at(0);
        return Ok(Some(Op::Prepared(Preparer::new(prepare, setup))));
    }
    let run: KernelFn = if is_range {
        by_types!(temporal_range, operand, source)
    } else {
        by_types!(temporal_text, operand, source)
    };
    let is_lenient = imm(raw.imms, imm_count - 1)? != 0;
    Ok(Some(Op::Kernel(Kernel::new(run, is_range || !is_lenient))))
}

/// A precision with the format `CAST` prints an instant in.
pub(super) trait CastScale: PrintScale {
    const PATTERN: &'static str;

    fn printer() -> KernelResult<&'static Printer<Self>>;
}

macro_rules! cast_scale {
    ($scale:ty, $pattern:literal) => {
        impl CastScale for $scale {
            const PATTERN: &'static str = $pattern;

            fn printer() -> KernelResult<&'static Printer<Self>> {
                static PRINTER: OnceLock<Printer<$scale>> = OnceLock::new();
                printer_of(&PRINTER, Self::PATTERN)
            }
        }
    };
}

cast_scale!(Millis, "yyyy-MM-ddTHH:mm:ss.SSSz");
cast_scale!(Micros, "yyyy-MM-ddTHH:mm:ss.SSSUUUz");
cast_scale!(Nanos, "yyyy-MM-ddTHH:mm:ss.SSSUUUNNNz");

fn printer_of<S: PatternScale + PrintScale>(
    cell: &'static OnceLock<Printer<S>>,
    pattern: &str,
) -> KernelResult<&'static Printer<S>> {
    if let Some(printer) = cell.get() {
        return Ok(printer);
    }
    let printer = Printer::new(&Pattern::of(pattern, S::PRECISION), None)?;
    Ok(cell.get_or_init(|| printer))
}

fn print_time<S: CastScale, E: Ink>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    S::printer()?.print::<E>(cx, args.get(0)?, out)
}

/// The printer of the bounds of an interval, which show milliseconds in any
/// precision, `TimestampDriver.toMSecString`.
fn bound_printer<S: PrintScale>(
    cell: &'static OnceLock<Printer<S>>,
) -> KernelResult<&'static Printer<S>> {
    printer_of(cell, Millis::PATTERN)
}

/// `Interval.toSink`: `('2024-01-01T00:00:00.000Z', null)`.
fn print_interval<E: Ink>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    static MICROS: OnceLock<Printer<Micros>> = OnceLock::new();
    static NANOS: OnceLock<Printer<Nanos>> = OnceLock::new();
    let intervals = args.get(0)?;
    match bound_type(SqlType::of(imm(cx.imms, 0)? as i32)) {
        Some(SqlType::TIMESTAMP_NANO) => {
            let printer = bound_printer(&NANOS)?;
            print_intervals::<E>(
                cx,
                intervals,
                out,
                printer.stride(),
                #[inline(always)]
                |bounds, texts| printer.fill::<E>(bounds, texts),
            )
        }
        Some(_) => {
            let printer = bound_printer(&MICROS)?;
            print_intervals::<E>(
                cx,
                intervals,
                out,
                printer.stride(),
                #[inline(always)]
                |bounds, texts| printer.fill::<E>(bounds, texts),
            )
        }
        None => print_intervals::<E>(
            cx,
            intervals,
            out,
            NUMBER_UNITS,
            #[inline(always)]
            |bounds, texts| {
                let mut lengths = [0; ROWS];
                let (texts, _) = texts.as_chunks_mut::<NUMBER_UNITS>();
                for ((bound, text), length) in bounds.iter().zip(texts).zip(&mut lengths) {
                    *length = print_number::<E>(*bound, text);
                }
                lengths
            },
        ),
    }
}

/// The units of the longest LONG.
const NUMBER_UNITS: usize = 20;

/// Writes the decimal digits of `value` and returns their count.
#[inline(always)]
fn print_number<E: Ink>(value: i64, text: &mut [E::Unit]) -> u32 {
    let mut digits = [0u8; NUMBER_UNITS];
    let mut at = NUMBER_UNITS;
    let mut rest = value.unsigned_abs();
    loop {
        at -= 1;
        digits[at] = b'0' + (rest % 10) as u8;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    if value < 0 {
        at -= 1;
        digits[at] = b'-';
    }
    for (unit, &digit) in text.iter_mut().zip(&digits[at..]) {
        *unit = E::unit(digit as u16);
    }
    (NUMBER_UNITS - at) as u32
}

/// The intervals of a chunk, whose bounds print together.
const INTERVALS: usize = ROWS / 2;
/// The units a chunk of bounds prints to.
const BOUND_UNITS: usize = ROWS * 40;
const NULL_TEXT: &[u8; 4] = b"null";
/// The units of an interval besides those of its bounds.
const FRAME_UNITS: usize = "('', '')".len();

struct PrintIntervals<'a, 'c, E, F> {
    cx: &'a mut Cx<'c>,
    intervals: PerRow<'a, [u64; 2]>,
    out: &'a mut Vector,
    stride: usize,
    print: F,
    encoding: std::marker::PhantomData<E>,
}

impl<E: Ink, F: Fn(&[i64], &mut [E::Unit]) -> [u32; ROWS]> SimdTask
    for PrintIntervals<'_, '_, E, F>
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { cx, intervals, out, stride, print, .. } = self;
        let is_shared = matches!(intervals, PerRow::Shared(_));
        let (rows, sel) = if is_shared {
            (1, Sel::All(1))
        } else {
            (cx.rows, cx.sel)
        };
        let mut texts = [E::unit(0); BOUND_UNITS];
        if stride * ROWS > BOUND_UNITS {
            return Err(KernelError::invalid(
                "the bounds of an interval are too long",
            ));
        }
        let views = out.dense::<View>(rows)?;
        let arena = text_arena(&mut cx.texts)?;
        let mut chunks = Chunks::<[u64; 2], INTERVALS>::new(sel, [0; 2]);
        while chunks.next(
            #[inline(always)]
            |row| {
                let interval = intervals.at(row);
                if interval == to_words(Bounds::NULL) {
                    views[row] = View::NULL;
                    return None;
                }
                Some(interval)
            },
        ) {
            let (rows, intervals) = chunks.rows();
            let mut bounds = [0; ROWS];
            for (bound, &word) in bounds.iter_mut().zip(intervals.as_flattened()) {
                *bound = word as i64;
            }
            let bounds = &bounds[..2 * intervals.len()];
            let lengths = print(bounds, &mut texts);
            for (index, &row) in rows.iter().enumerate() {
                let longest = FRAME_UNITS + 2 * stride.max(NULL_TEXT.len());
                let room = E::units(arena.reserve(longest * size_of::<E::Unit>(), 1)?);
                let mut len = 0;
                let mut put = #[inline(always)]
                |text: &[E::Unit]| {
                    room[len..len + text.len()].copy_from_slice(text);
                    len += text.len();
                };
                let ink = #[inline(always)]
                |c: u8| [E::unit(c as u16)];
                for at in [2 * index, 2 * index + 1] {
                    if at % 2 == 0 {
                        put(&ink(b'('));
                    } else {
                        put(&ink(b','));
                        put(&ink(b' '));
                    }
                    if bounds[at] == LONG_NULL {
                        put(&NULL_TEXT.map(|c| E::unit(c as u16)));
                    } else {
                        put(&ink(b'\''));
                        let from = at * stride;
                        put(&texts[from..from + lengths[at] as usize]);
                        put(&ink(b'\''));
                    }
                }
                put(&ink(b')'));
                let text = E::written(arena.commit(len * size_of::<E::Unit>())?);
                views[row as usize] = View::text::<E>(text, true)?;
            }
        }
        if is_shared {
            out.share_first()?;
        }
        Ok(())
    }
}

fn print_intervals<E: Ink>(
    cx: &mut Cx,
    intervals: &Vector,
    out: &mut Vector,
    stride: usize,
    print: impl Fn(&[i64], &mut [E::Unit]) -> [u32; ROWS],
) -> KernelResult<()> {
    let intervals = intervals.per_row::<[u64; 2]>(cx.rows)?;
    let tier = cx.tier;
    dispatch(
        tier,
        PrintIntervals::<E, _> {
            cx,
            intervals,
            out,
            stride,
            print,
            encoding: std::marker::PhantomData,
        },
    )
}
