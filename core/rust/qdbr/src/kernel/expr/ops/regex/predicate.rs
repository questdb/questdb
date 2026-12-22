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

//! MATCH and NOT_MATCH, the operators `~` and `!~`: whether a text has a match
//! of a pattern, or has the CHAR that stands for one.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::ops::regex::automaton::{Form, Goal};
use crate::kernel::expr::ops::regex::matcher::{Matcher, Regex};
use crate::kernel::expr::ops::regex::{
    compile, out_of_steps, own_encoding, setup_text, SubjectEncoding, Unit16,
};
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{
    PrepareFn, Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx,
};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{
    declared_type, Args, Conversion, Cx, Kernel, KernelFn, Mode, Op, Scope,
};
use crate::kernel::expr::rows::keep_present;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Utf16, Utf8, View};
use std::marker::PhantomData;
use std::simd::cmp::SimdPartialEq;
use std::simd::Simd;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let is_negated = match raw.name {
        "MATCH" => false,
        "NOT_MATCH" => true,
        _ => return Ok(None),
    };
    if raw.ty.tag() != tag::BOOLEAN || raw.args.len() != 2 {
        return Ok(None);
    }
    if declared_type(raw, 1)?.tag() == tag::CHAR {
        if !text_arg(raw, cx, 0, SqlType::STRING, conversions)? {
            return Ok(None);
        }
        convert_arg(raw, cx, 1, SqlType::CHAR, Mode::Implicit, conversions)?;
        let run: KernelFn = if is_negated {
            find_char::<true>
        } else {
            find_char::<false>
        };
        return Ok(Some(Op::Guarded {
            kernel: Kernel::new("MATCH_CHAR", run, false),
            // Java reads the CHAR of a text that is not NULL
            first: 0,
            guard: keep_present::<{ SqlType::STRING.code() }>,
        }));
    }
    if cx.arg(raw, 1)?.scope == Scope::Row {
        return Ok(None);
    }
    let ty = own_encoding(cx.arg_type(raw, 0)?);
    let prepare: PrepareFn = match (ty.tag() == tag::VARCHAR, is_negated) {
        (true, false) => prepare::<Utf8, false>,
        (true, true) => prepare::<Utf8, true>,
        (false, false) => prepare::<Utf16, false>,
        (false, true) => prepare::<Utf16, true>,
    };
    if !text_arg(raw, cx, 0, ty, conversions)?
        || !text_arg(raw, cx, 1, SqlType::STRING, conversions)?
    {
        return Ok(None);
    }
    Ok(Some(Op::Prepared(Preparer {
        name: "MATCH",
        prepare,
        setup: SetupArgs::at(1),
        can_fail: true,
    })))
}

/// `Chars.indexOf` of a CHAR in a STRING.
fn find_char<const NEGATED: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (texts, chars) = (args.get(0)?, args.get(1)?);
    let is_shared = texts.is_scalar() && chars.is_scalar();
    let (views, units) = (
        texts.per_row::<View>(cx.rows)?,
        chars.per_row::<u16>(cx.rows)?,
    );
    let test = |row: usize| {
        let view = views.at(row);
        if view.is_null() {
            return 0;
        }
        // SAFETY: the row is selected, and the program converted the operand to
        // STRING.
        let text = unsafe { view.units::<Utf16>() };
        (has_unit(text, units.at(row).to_le_bytes()) != NEGATED) as u8
    };
    if is_shared {
        return out.set_scalar(test(0));
    }
    let values = out.dense::<u8>(cx.rows)?;
    cx.sel.for_each(|row| values[row] = test(row));
    Ok(())
}

#[inline(always)]
fn has_unit(text: &[Unit16], unit: Unit16) -> bool {
    const UNITS: usize = 16;
    let [low, high] = unit.map(Simd::<u8, UNITS>::splat);
    let (chunks, rest) = text.as_chunks::<UNITS>();
    let mut chunks = chunks.iter();
    chunks.any(|chunk| {
        let bytes: &[[u8; UNITS]] = chunk.as_flattened().as_chunks().0;
        let (a, b) = Simd::from_array(bytes[0]).deinterleave(Simd::from_array(bytes[1]));
        (a.simd_eq(low) & b.simd_eq(high)).any()
    }) || rest.contains(&unit)
}

fn prepare<E: SubjectEncoding, const NEGATED: bool>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault> {
    let regex = match setup_text(args, 1)? {
        Some(pattern) => {
            let tree = compile(cx, pattern, cx.imm(args.len())?)?;
            Some(Regex::new(&tree, Goal::Test, Form::Chars, cx.allocator)?)
        }
        None => None,
    };
    let kernel = Match::<E, NEGATED> { regex, encoding: PhantomData };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

struct Match<E, const NEGATED: bool> {
    /// The pattern, or `None` when it is NULL: the result is false either way,
    /// without a look at the value.
    regex: Option<Regex>,
    encoding: PhantomData<fn() -> E>,
}

impl<E: SubjectEncoding, const NEGATED: bool> PreparedKernel for Match<E, NEGATED> {
    type Scratch = Option<Matcher>;

    fn reads_operands(&self) -> bool {
        self.regex.is_some()
    }

    fn scratch(&self, _: &QdbAllocator) -> KernelResult<Option<Matcher>> {
        Ok(self.regex.as_ref().map(Matcher::new))
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        matcher: &mut Option<Matcher>,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let (Some(regex), Some(matcher)) = (&self.regex, matcher) else {
            return out.set_scalar(0u8);
        };
        matcher.begin(regex);
        let values = args.get(0)?;
        let views = values.per_row::<View>(cx.rows)?;
        // the result, or `None` without the steps for it
        let mut test = |row: usize| -> KernelResult<Option<u8>> {
            let view = views.at(row);
            if view.is_null() {
                return Ok(Some(NEGATED as u8));
            }
            // SAFETY: the row is selected, and the program converted the
            // operand to the encoding.
            let subject = E::subject(unsafe { view.units::<E>() }, view.is_ascii());
            // a text that is no UTF-8 is NULL
            let is_match = matcher.test(regex, subject)?;
            Ok(is_match.ok().map(|is_match| (is_match != NEGATED) as u8))
        };
        let failures = &mut *cx.failures;
        if values.is_scalar() {
            let value = test(0)?;
            out.set_scalar(value.unwrap_or(0))?;
            if value.is_none() {
                cx.sel
                    .try_for_each(|row| failures.fail(row, out_of_steps()))?;
            }
        } else {
            let results = out.dense::<u8>(cx.rows)?;
            cx.sel.try_for_each(|row| {
                let value = test(row)?;
                results[row] = value.unwrap_or(0);
                match value {
                    Some(_) => Ok(()),
                    None => failures.fail(row, out_of_steps()),
                }
            })?;
        }
        matcher.end()
    }
}
