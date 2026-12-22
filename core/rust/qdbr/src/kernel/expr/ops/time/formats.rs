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

//! The kernels of TO_STR, TO_DATE, TO_TIMESTAMP and TO_PG_DATE.
//!
//! The pattern is a constant, which compiles once for all drivers. The names
//! of months, weekdays and zones come from the date locale Java registers, see
//! [`locale`](super::locale).

use std::marker::PhantomData;
use std::sync::Arc;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::text::utf::decode;
use crate::kernel::expr::ops::time::calendar::{Micros, Nanos, LONG_NULL};
use crate::kernel::expr::ops::time::locale::{locale, Locale, ParserScale};
use crate::kernel::expr::ops::time::number::{parse_long, Chars};
use crate::kernel::expr::ops::time::parse::{Parser, Years};
use crate::kernel::expr::ops::time::pattern::{Pattern, PatternScale};
use crate::kernel::expr::ops::time::print::{Ink, PrintScale, Printer};
use crate::kernel::expr::ops::time::rows::Chunks;
use crate::kernel::expr::ops::time::scalar::Millis;
use crate::kernel::expr::ops::time::{imm, setup_text, timestamp_arg};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{
    PrepareFn, Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx,
};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Sel, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

/// TO_STR.
struct Print<S: PrintScale>(Printer<S>);

impl<S: PrintScale> PreparedKernel for Print<S> {
    type Scratch = ();

    fn scratch(&self, _: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        self.0.print::<Utf16>(cx, args.get(0)?, out)
    }
}

fn prepare_print<S: PrintScale>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let pattern = setup_pattern::<S>(args)?;
    let printer = Printer::<S>::new(&pattern, Some(locale(imm(cx.imms, 2)?)?))?;
    Ok(Prepared::new(Print(printer), cx.allocator)?)
}

/// The pattern of argument 1, a constant. The lowering reports a NULL one.
fn setup_pattern<S: PatternScale>(args: &Args) -> KernelResult<Pattern> {
    let text = setup_text(args, 1)?.unwrap_or_default();
    Ok(Pattern::of(&text, S::PRECISION))
}

/// TO_DATE and TO_TIMESTAMP by a pattern, and TO_PG_DATE.
struct Parse<S, E> {
    parser: Parser<S>,
    locale: Arc<Locale>,
    /// Whether a text may hold more than ASCII, and match. Java reads the
    /// bytes of a VARCHAR as characters when only ASCII matches.
    is_unicode: bool,
    encoding: PhantomData<fn(E)>,
}

/// The rows of a chunk.
const ROWS: usize = 64;

impl<S, E> PreparedKernel for Parse<S, E>
where
    S: PatternScale + ParserScale,
    E: Ink,
    for<'a> &'a [E::Unit]: Chars,
{
    /// The UTF-16 of a VARCHAR that is no ASCII.
    type Scratch = AcVec<[u8; 2]>;

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<Self::Scratch> {
        Ok(AcVec::new_in(allocator.clone()))
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        scratch: &mut Self::Scratch,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let texts = args.get(0)?;
        let tier = cx.tier;
        dispatch(tier, ParseTask { kernel: self, cx, texts, scratch, out })
    }
}

struct ParseTask<'a, 'c, S, E> {
    kernel: &'a Parse<S, E>,
    cx: &'a Cx<'c>,
    texts: &'a Vector,
    scratch: &'a mut AcVec<[u8; 2]>,
    out: &'a mut Vector,
}

impl<S, E> SimdTask for ParseTask<'_, '_, S, E>
where
    S: PatternScale + ParserScale,
    E: Ink,
    for<'a> &'a [E::Unit]: Chars,
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<I: Isa>(self, _: I) -> KernelResult<()> {
        let Self {
            kernel: Parse { parser, locale, is_unicode, .. },
            cx,
            texts,
            scratch,
            out,
        } = self;
        let texts = texts.per_row::<View>(cx.rows)?;
        let is_shared = matches!(texts, PerRow::Shared(_));
        let (rows, sel) = if is_shared {
            (1, Sel::All(1))
        } else {
            (cx.rows, cx.sel)
        };
        let instants = out.dense::<i64>(rows)?;
        let mut chunks = Chunks::<&[E::Unit], ROWS>::new(sel, &[]);
        let mut result = Ok(());
        while chunks.next(
            #[inline(always)]
            |row| {
                let text = texts.at(row);
                if text.is_null() {
                    instants[row] = LONG_NULL;
                    return None;
                }
                // SAFETY: the row is selected, and the operand a text of `E`.
                let units = unsafe { text.units::<E>() };
                if *is_unicode && !text.is_ascii() {
                    // SAFETY: as above.
                    let bytes = unsafe { text.bytes(E::TYPE) };
                    if !bytes.is_ascii() {
                        match parse_utf8(parser, locale, bytes, scratch) {
                            Ok(instant) => instants[row] = instant,
                            Err(error) => result = Err(error),
                        }
                        return None;
                    }
                }
                Some(units)
            },
        ) {
            let (rows, texts) = chunks.rows();
            let parsed = parser.parse::<_, ROWS>(texts, locale);
            for (&row, instant) in rows.iter().zip(parsed) {
                instants[row as usize] = instant;
            }
        }
        result?;
        if is_shared {
            out.share_first()?;
        }
        Ok(())
    }
}

/// Reads a VARCHAR that is no ASCII in UTF-16.
#[cold]
#[inline(never)]
fn parse_utf8<S: PatternScale + ParserScale>(
    parser: &Parser<S>,
    locale: &Locale,
    bytes: &[u8],
    units: &mut AcVec<[u8; 2]>,
) -> KernelResult<i64> {
    if units.len() < bytes.len() {
        units.resize(bytes.len(), [0; 2])?;
    }
    Ok(match decode(bytes, units) {
        Some(len) => {
            let [instant] = parser.parse::<_, 1>(&[&units[..len]], locale);
            instant
        }
        None => LONG_NULL,
    })
}

fn prepare_parse<S, E>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault>
where
    S: PatternScale + ParserScale,
    E: Ink,
    for<'a> &'a [E::Unit]: Chars,
{
    let pattern = setup_pattern::<S>(args)?;
    let years = Years {
        century: imm(cx.imms, 3)? as i32,
        millennium: imm(cx.imms, 4)? as i32,
    };
    let kernel = Parse::<S, E> {
        parser: Parser::new(&pattern, years),
        locale: locale(imm(cx.imms, 2)?)?,
        is_unicode: E::TYPE == SqlType::VARCHAR && !pattern.is_ascii_only(),
        encoding: PhantomData,
    };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

/// `DateFormatUtils.PG_DATE_FORMAT`.
const PG_DATE: &str = "y-MM-dd";

fn prepare_pg_date<E>(cx: &SetupCx, _: &Args) -> Result<Prepared, Fault>
where
    E: Ink,
    for<'a> &'a [E::Unit]: Chars,
{
    let years = Years { century: imm(cx.imms, 2)? as i32, millennium: 0 };
    let kernel = Parse::<Millis, E> {
        parser: Parser::new(&Pattern::of(PG_DATE, Millis::PRECISION), years),
        locale: locale(imm(cx.imms, 1)?)?,
        is_unicode: false,
        encoding: PhantomData,
    };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

/// TO_DATE and TO_TIMESTAMP without a pattern read the instants as numbers,
/// and NULL from other texts.
fn parse_number<E>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()>
where
    E: Encoding,
    for<'a> &'a [E::Unit]: Chars,
{
    let texts = args.get(0)?.per_row::<View>(cx.rows)?;
    let read = |row: usize| {
        let text = texts.at(row);
        if text.is_null() {
            return LONG_NULL;
        }
        // SAFETY: the row is selected, and the operand a text of `E`.
        let units = unsafe { text.units::<E>() };
        parse_long(units).unwrap_or(LONG_NULL)
    };
    if matches!(texts, PerRow::Shared(_)) {
        return out.set_scalar(read(0));
    }
    let instants = out.dense::<i64>(cx.rows)?;
    for index in 0..cx.sel.len() {
        let row = cx.sel.row(index);
        instants[row] = read(row);
    }
    Ok(())
}

fn prepared(name: &'static str, prepare: PrepareFn, setup: SetupArgs) -> Option<Op> {
    Some(Op::Prepared(Preparer {
        name,
        prepare,
        setup,
        can_fail: false,
    }))
}

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let count = raw.args.len();
    let name = match raw.name {
        "TO_STR" => "TO_STR",
        "TO_DATE" => "TO_DATE",
        "TO_TIMESTAMP" => "TO_TIMESTAMP",
        "TO_PG_DATE" => "TO_PG_DATE",
        _ => return Ok(None),
    };
    let declared = SqlType::of(imm(raw.imms, 0)? as i32);
    let pattern = SetupArgs::at(1);
    if name == "TO_STR" {
        // the locale follows the types of the arguments
        if count != 2 || raw.imms.len() < 3 {
            return Ok(None);
        }
        let prepare = if declared.tag() == tag::DATE {
            convert_arg(raw, cx, 0, SqlType::DATE, Mode::Implicit, conversions)?;
            prepare_print::<Millis>
        } else if timestamp_arg(raw, cx, 0, conversions)?.is_timestamp_nano() {
            prepare_print::<Nanos>
        } else {
            prepare_print::<Micros>
        };
        return Ok(prepared(name, prepare, pattern));
    }
    let is_utf8 = declared.tag() == tag::VARCHAR;
    let source = if is_utf8 {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    };
    if !text_arg(raw, cx, 0, source, conversions)? {
        return Ok(None);
    }
    Ok(match count {
        1 if name == "TO_PG_DATE" => {
            if raw.imms.len() < 3 {
                return Ok(None);
            }
            let prepare = if is_utf8 {
                prepare_pg_date::<Utf8>
            } else {
                prepare_pg_date::<Utf16>
            };
            prepared(name, prepare, SetupArgs::NONE)
        }
        1 => {
            let run: KernelFn = if is_utf8 {
                parse_number::<Utf8>
            } else {
                parse_number::<Utf16>
            };
            Some(Op::Kernel(Kernel::new(name, run, false)))
        }
        2 if raw.imms.len() >= 5 => {
            macro_rules! parse {
                ($scale:ty) => {
                    if is_utf8 {
                        prepare_parse::<$scale, Utf8>
                    } else {
                        prepare_parse::<$scale, Utf16>
                    }
                };
            }
            let prepare: PrepareFn = match raw.ty {
                SqlType::DATE => parse!(Millis),
                SqlType::TIMESTAMP_MICRO => parse!(Micros),
                SqlType::TIMESTAMP_NANO => parse!(Nanos),
                _ => return Ok(None),
            };
            prepared(name, prepare, pattern)
        }
        _ => None,
    })
}
