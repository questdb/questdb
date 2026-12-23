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

//! LIKE, ILIKE and GLOB.
//!
//! LIKE and ILIKE match characters. Java matches a constant pattern that is a
//! literal with `%` before it, after it, or both by comparing units, and every
//! other pattern by a regular expression, which reads the value as a STRING:
//! a VARCHAR that is no UTF-8 reads as NULL there, and matches nothing. ILIKE
//! by units folds the characters of a STRING as `Character.toLowerCase` does;
//! by a regular expression, and in a VARCHAR, it folds ASCII letters alone.
//!
//! GLOB matches bytes.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::kernels::{boolean, splat, ALL_LANES};
use crate::kernel::expr::ops::pattern::case::{lower_text, lower_unit};
use crate::kernel::expr::ops::pattern::search::SearchEncoding;
use crate::kernel::expr::ops::pattern::segments::{
    Builder, ByteSet, Chars, Segments, Shape, Steps, Units,
};
use crate::kernel::expr::ops::text::kernels::{
    heads, is_ascii, is_null, lengths, map1, settle, Views,
};
use crate::kernel::expr::ops::text::{is_constant, is_null_constant, text_arg};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::prepared::{
    PrepareFn, Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx,
};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{declared_type, Args, Conversion, Cx, Op, Scope};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View, LEN_MASK};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::Mask;

type Unit16 = <Utf16 as Encoding>::Unit;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let is_insensitive = match raw.name {
        "LIKE" => false,
        "ILIKE" => true,
        "GLOB" => return resolve_glob(raw, cx, conversions),
        _ => return Ok(None),
    };
    if raw.ty.tag() != tag::BOOLEAN || raw.args.len() != 2 || cx.arg(raw, 1)?.scope == Scope::Row {
        return Ok(None);
    }
    let is_varchar = declared_type(raw, 0)?.tag() == tag::VARCHAR;
    let (prepare, ty): (PrepareFn, _) = match constant_pattern(raw, cx)? {
        // Java does not read the value
        ConstantPattern::Nothing => return Ok(Some(Op::Fixed { value: Default::default() })),
        ConstantPattern::Literal { is_ascii } => {
            if is_varchar && (is_ascii || !is_insensitive) {
                if is_insensitive {
                    (prepare_literal::<Utf8, true>, SqlType::VARCHAR)
                } else {
                    (prepare_literal::<Utf8, false>, SqlType::VARCHAR)
                }
            } else if is_insensitive {
                (prepare_folded, SqlType::STRING)
            } else {
                (prepare_literal::<Utf16, false>, SqlType::STRING)
            }
        }
        ConstantPattern::Other => match (is_varchar, is_insensitive) {
            (true, false) => (prepare_like::<Utf8, false>, SqlType::VARCHAR),
            (true, true) => (prepare_like::<Utf8, true>, SqlType::VARCHAR),
            (false, false) => (prepare_like::<Utf16, false>, SqlType::STRING),
            (false, true) => (prepare_like::<Utf16, true>, SqlType::STRING),
        },
    };
    if !text_arg(raw, cx, 0, ty, conversions)?
        || !text_arg(raw, cx, 1, SqlType::STRING, conversions)?
    {
        return Ok(None);
    }
    Ok(Some(Op::Prepared(Preparer {
        name: "LIKE",
        prepare,
        setup: SetupArgs::at(1),
        can_fail: false,
    })))
}

fn resolve_glob(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    // Java accepts no pattern but a constant, and no NULL
    let is_call = raw.ty.tag() == tag::BOOLEAN && raw.args.len() == 2;
    if !is_call || !is_constant(raw, cx, 1)? || is_null_constant(raw, cx, 1)? {
        return Ok(None);
    }
    for index in 0..2 {
        if !text_arg(raw, cx, index, SqlType::VARCHAR, conversions)? {
            return Ok(None);
        }
    }
    Ok(Some(Op::Prepared(Preparer {
        name: "GLOB",
        prepare: prepare_glob,
        setup: SetupArgs::at(1),
        can_fail: false,
    })))
}

/// The pattern of a LIKE as the program knows it, which decides how Java
/// matches it: `AbstractLikeStrFunctionFactory.likeShape`.
enum ConstantPattern {
    /// NULL or empty: no value matches.
    Nothing,
    /// A literal, which may be empty, next to one `%`, or between two.
    Literal { is_ascii: bool },
    /// Any other pattern, or one the program does not know.
    Other,
}

fn constant_pattern(raw: &RawInstr, cx: &Context) -> KernelResult<ConstantPattern> {
    if !is_constant(raw, cx, 1)? {
        return Ok(ConstantPattern::Other);
    }
    if is_null_constant(raw, cx, 1)? {
        return Ok(ConstantPattern::Nothing);
    }
    let arg = cx.arg(raw, 1)?;
    let value = match arg.op {
        Op::Fixed { value } => value,
        // the only CHAR of a shape of its own; there is no room for a literal
        // beside the wildcard
        Op::Constant { offset }
            if arg.ty.tag() == tag::CHAR
                && cx.pool().get(offset as usize..offset as usize + 2) == Some(b"%\0") =>
        {
            return Ok(ConstantPattern::Literal { is_ascii: true });
        }
        _ => return Ok(ConstantPattern::Other),
    };
    // SAFETY: the constant points into the pool of the program that resolves
    // the call.
    let bytes = unsafe { View::of_value_bytes(&value).bytes(arg.ty) };
    // the characters with a meaning are ASCII, and no byte of another
    // character looks like one in either encoding, but for the high byte of a
    // unit, which a STRING skips
    let step = if arg.ty.tag() == tag::STRING { 2 } else { 1 };
    let (mut len, mut cuts) = (0, 0);
    let (mut starts, mut ends) = (false, false);
    let mut is_ascii = true;
    for unit in bytes.chunks(step) {
        let c = match unit {
            &[byte] | &[byte, 0] if byte < 0x80 => byte,
            _ => {
                is_ascii = false;
                0
            }
        };
        if matches!(c, b'_' | b'\\') {
            return Ok(ConstantPattern::Other);
        }
        ends = c == b'%';
        starts |= ends && len == 0;
        cuts += ends as usize;
        len += 1;
    }
    Ok(match (cuts, len) {
        (_, 0) => ConstantPattern::Nothing,
        (1, _) if starts || ends => ConstantPattern::Literal { is_ascii },
        (2, _) if starts && ends => ConstantPattern::Literal { is_ascii },
        _ => ConstantPattern::Other,
    })
}

/// An encoding in which a pattern is written.
trait PatternEncoding: SearchEncoding {
    /// Appends `text` to `out`, a surrogate without its other half as Java
    /// writes it, and returns whether it has none.
    fn encode(text: &[Unit16], out: &mut AcVec<Self::Unit>) -> KernelResult<bool>;

    /// Whether Java can read `text` as a STRING.
    fn is_valid(text: &[Self::Unit]) -> bool;
}

impl PatternEncoding for Utf8 {
    fn encode(text: &[Unit16], out: &mut AcVec<u8>) -> KernelResult<bool> {
        let mut is_whole = true;
        let mut bytes = [0; 4];
        let mut units = char::decode_utf16(text.iter().map(|&unit| u16::from_le_bytes(unit)));
        while let Some(c) = units.next() {
            let c = c.unwrap_or_else(|lone| {
                is_whole = false;
                if lone.unpaired_surrogate() < 0xDC00 {
                    // Java drops the unit after half a character too
                    units.next();
                }
                '?'
            });
            out.extend_from_slice(c.encode_utf8(&mut bytes).as_bytes())?;
        }
        Ok(is_whole)
    }

    #[inline(always)]
    fn is_valid(text: &[u8]) -> bool {
        std::str::from_utf8(text).is_ok()
    }
}

impl PatternEncoding for Utf16 {
    fn encode(text: &[Unit16], out: &mut AcVec<Unit16>) -> KernelResult<bool> {
        out.extend_from_slice(text)?;
        Ok(true)
    }

    #[inline(always)]
    fn is_valid(_text: &[Unit16]) -> bool {
        true
    }
}

/// The text of the pattern, or `None` when it is NULL.
fn pattern<'a, E: Encoding>(args: &Args<'a>) -> KernelResult<Option<&'a [E::Unit]>> {
    let view = args.get(1)?.first::<View>()?;
    // SAFETY: the preparation evaluated the pattern, in the encoding the
    // program converted it to.
    Ok((!view.is_null()).then(|| unsafe { view.units::<E>() }))
}

/// Prepares a LIKE that Java matches by a regular expression.
fn prepare_like<E: PatternEncoding, const INSENSITIVE: bool>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault>
where
    Chars: Steps<E>,
{
    let segments = match pattern::<Utf16>(args)? {
        Some(pattern) if !pattern.is_empty() => {
            Some(compile_like::<E>(pattern, INSENSITIVE, cx.allocator)?)
        }
        _ => None,
    };
    let kernel = TextMatch { segments, is_checked: E::TYPE == SqlType::VARCHAR };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

/// The character that keeps the meaning of the next one in an escaped
/// pattern.
const ESCAPE: Unit16 = [b'\\', 0];
const ANY: Unit16 = [b'.', 0];
const CUT: &[Unit16] = &[[b'.', 0], [b'*', 0], [b'?', 0]];

fn compile_like<E: PatternEncoding>(
    pattern: &[Unit16],
    is_insensitive: bool,
    allocator: &QdbAllocator,
) -> Result<Segments<E>, Fault> {
    // Java lowers the case of the regular expression, in which the letters of
    // the pattern may have other neighbours than in the pattern
    let mut escaped = escape(pattern, allocator)?;
    if is_insensitive {
        let mut lower = AcVec::with_capacity_in(escaped.len(), allocator.clone())?;
        lower_text(&escaped, &mut lower)?;
        escaped = lower;
    }
    let mut builder = Builder::<E>::new(is_insensitive, allocator);
    let mut literal = AcVec::new_in(allocator.clone());
    let mut encoded = AcVec::new_in(allocator.clone());
    let mut rest = escaped.as_slice();
    loop {
        let next = match rest {
            [ESCAPE, unit, more @ ..] => {
                literal.push(*unit)?;
                rest = more;
                continue;
            }
            [] | [ANY, ..] => rest,
            [unit, more @ ..] => {
                literal.push(*unit)?;
                rest = more;
                continue;
            }
        };
        encoded.clear();
        if !E::encode(&literal, &mut encoded)? {
            // half a character is in no text that is UTF-8
            builder.never();
        }
        builder.literal(&encoded)?;
        literal.clear();
        if next.is_empty() {
            return Ok(builder.finish()?);
        }
        rest = if let Some(more) = next.strip_prefix(CUT) {
            builder.cut()?;
            more
        } else {
            builder.any()?;
            &next[1..]
        };
    }
}

/// `AbstractLikeStrFunctionFactory.escapeSpecialChars`: the pattern as a
/// regular expression.
fn escape(pattern: &[Unit16], allocator: &QdbAllocator) -> Result<AcVec<Unit16>, Fault> {
    let mut out = AcVec::with_capacity_in(pattern.len(), allocator.clone())?;
    let is_special = |unit: Unit16| unit[1] == 0 && b"[](){}.*+?$^|#\\".contains(&unit[0]);
    let mut units = pattern.iter().copied();
    while let Some(unit) = units.next() {
        let unit = match unit {
            [b'_', 0] => {
                out.push(ANY)?;
                continue;
            }
            [b'%', 0] => {
                out.extend_from_slice(CUT)?;
                continue;
            }
            ESCAPE => units.next().ok_or_else(|| {
                let last = pattern.len() as i64 - 1;
                RowError::new(ErrorKind::LikeEscape, [last]).with_data(pattern.as_flattened())
            })?,
            unit => unit,
        };
        if is_special(unit) {
            out.push(ESCAPE)?;
        }
        out.push(unit)?;
    }
    Ok(out)
}

/// Prepares a LIKE of a constant literal between its wildcards, which Java
/// compares unit by unit.
fn prepare_literal<E: PatternEncoding, const INSENSITIVE: bool>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault>
where
    Chars: Steps<E>,
{
    let segments = compile_literal::<E>(args, INSENSITIVE, cx.allocator)?;
    let kernel = TextMatch { segments: Some(segments), is_checked: false };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

/// Prepares an ILIKE of such a literal that folds the characters of a STRING.
fn prepare_folded(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let segments = compile_literal::<Utf16>(args, true, cx.allocator)?;
    Ok(Prepared::new(FoldedMatch { segments }, cx.allocator)?)
}

fn compile_literal<E: PatternEncoding>(
    args: &Args,
    is_insensitive: bool,
    allocator: &QdbAllocator,
) -> KernelResult<Segments<E>> {
    const CUT: Unit16 = [b'%', 0];
    let pattern = pattern::<Utf16>(args)?.unwrap_or_default();
    let mut builder = Builder::<E>::new(is_insensitive, allocator);
    builder.match_units();
    let (is_open, literal) = match pattern.strip_prefix(&[CUT]) {
        Some(literal) => (true, literal),
        None => (false, pattern),
    };
    if is_open {
        builder.cut()?;
    }
    let (literal, is_open) = match literal.strip_suffix(&[CUT]) {
        Some(literal) => (literal, true),
        None => (literal, false),
    };
    let mut lower = AcVec::new_in(allocator.clone());
    if is_insensitive {
        lower_text(literal, &mut lower)?;
    } else {
        lower.extend_from_slice(literal)?;
    }
    let mut encoded = AcVec::new_in(allocator.clone());
    E::encode(&lower, &mut encoded)?;
    builder.literal(&encoded)?;
    if is_open {
        builder.cut()?;
    }
    builder.finish()
}

fn prepare_glob(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let segments = match pattern::<Utf8>(args)? {
        Some(pattern) => Some(compile_glob(pattern, cx.allocator)?),
        None => None,
    };
    Ok(Prepared::new(GlobMatch { segments }, cx.allocator)?)
}

/// `GlobFilesFunctionFactory.globMatch`: `*` matches any bytes, `?` one byte,
/// and `[...]` a byte of a set.
fn compile_glob(pattern: &[u8], allocator: &QdbAllocator) -> KernelResult<Segments<Utf8>> {
    let mut builder = Builder::<Utf8>::new(false, allocator);
    let slashes = byte_set(|byte| matches!(byte, b'/' | b'\\'));
    let mut rest = pattern;
    while let Some((&byte, more)) = rest.split_first() {
        rest = more;
        match byte {
            b'*' => builder.cut()?,
            b'?' => builder.any()?,
            b'[' => match parse_set(more) {
                Some((set, more)) => {
                    builder.set(set)?;
                    rest = more;
                }
                None => {
                    // a set without its end matches no byte
                    builder.never();
                    break;
                }
            },
            // a path has either separator, and the pattern may name the
            // one of Windows there
            b'/' => builder.set(slashes)?,
            b'\\' if cfg!(windows) => builder.set(slashes)?,
            b'\\' => match more.split_first() {
                Some((&next, more)) if b"*?[]\\".contains(&next) => {
                    builder.literal(&[next])?;
                    rest = more;
                }
                _ => builder.literal(&[byte])?,
            },
            _ => builder.literal(&[byte])?,
        }
    }
    builder.finish()
}

fn byte_set(contains: impl Fn(u8) -> bool) -> ByteSet {
    let mut set = ByteSet::default();
    for byte in (0..=u8::MAX).filter(|&byte| contains(byte)) {
        set[byte as usize / 64] |= 1 << (byte % 64);
    }
    set
}

/// The set that `pattern` starts with, after its opening bracket, and what
/// follows it, or `None` when the bracket does not close. The bytes of a range
/// are signed.
fn parse_set(pattern: &[u8]) -> Option<(ByteSet, &[u8])> {
    let (is_inverse, mut rest) = match pattern.strip_prefix(b"!") {
        Some(rest) => (true, rest),
        None => (false, pattern),
    };
    let mut set = ByteSet::default();
    let mut is_first = true;
    loop {
        let (&byte, more) = rest.split_first()?;
        rest = more;
        if byte == b']' && !is_first {
            break;
        }
        is_first = false;
        let last = match more {
            [b'-', last, more @ ..] if *last != b']' => {
                rest = more;
                *last
            }
            _ => byte,
        };
        let range = byte as i8..=last as i8;
        let added = byte_set(|byte| range.contains(&(byte as i8)));
        for (set, added) in set.iter_mut().zip(added) {
            *set |= added;
        }
    }
    if is_inverse {
        set = set.map(|bits| !bits);
    }
    Some((set, rest))
}

/// LIKE, or ILIKE of ASCII letters.
struct TextMatch<E: Encoding> {
    /// The pattern, or `None` when it is NULL or empty: no value matches.
    segments: Option<Segments<E>>,
    /// Whether a value that is no text of its encoding matches nothing.
    is_checked: bool,
}

impl<E: PatternEncoding> PreparedKernel for TextMatch<E>
where
    Chars: Steps<E>,
{
    type Scratch = ();

    fn reads_operands(&self) -> bool {
        self.segments.is_some()
    }

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let Some(segments) = &self.segments else {
            return out.set_scalar(0u8);
        };
        let values = args.get(0)?;
        if self.is_checked {
            match_texts::<E, Chars, true>(cx, values, segments, out)
        } else {
            match_texts::<E, Chars, false>(cx, values, segments, out)
        }
    }
}

/// GLOB.
struct GlobMatch {
    /// The pattern, or `None` when it is NULL.
    segments: Option<Segments<Utf8>>,
}

impl PreparedKernel for GlobMatch {
    type Scratch = ();

    fn reads_operands(&self) -> bool {
        self.segments.is_some()
    }

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        match &self.segments {
            Some(segments) => match_texts::<Utf8, Units, false>(cx, args.get(0)?, segments, out),
            None => out.set_scalar(0u8),
        }
    }
}

/// What the head of a text tells about a match.
#[derive(Copy, Clone)]
struct HeadTest {
    min_len: u64,
    max_len: u64,
    /// The prefix the text has once `fold` is set in it, under `mask`.
    prefix: u64,
    fold: u64,
    mask: u64,
}

impl HeadTest {
    fn of<E: SearchEncoding>(segments: &Segments<E>) -> Self {
        let literal = segments.literal();
        let is_start = !matches!(segments.shape(), Shape::Suffix | Shape::Contains);
        let bytes = if is_start {
            E::bytes(literal.units()).len().min(4)
        } else {
            0
        };
        let (prefix, fold) = literal.prefix();
        // the prefix is the high half of a head
        let mask = ((1u64 << (8 * bytes)) - 1) << 32;
        let min_len = segments.min_len() as u64;
        Self {
            min_len,
            max_len: if segments.shape() == Shape::Equal {
                min_len
            } else {
                LEN_MASK
            },
            prefix: (prefix as u64) << 32 & mask,
            fold: (fold as u64) << 32 & mask,
            mask,
        }
    }

    /// The lanes whose texts may match. NULL does not.
    #[inline(always)]
    fn test(self, views: &Views) -> Mask<i64, { crate::kernel::expr::ops::kernels::LANES }> {
        let heads = heads(views);
        let lengths = lengths(heads);
        !is_null(heads)
            & lengths.simd_ge(splat(self.min_len))
            & lengths.simd_le(splat(self.max_len))
            & ((heads | splat(self.fold)) & splat(self.mask)).simd_eq(splat(self.prefix))
    }
}

/// Matches the texts of `values`. With `CHECKED`, a text that is not valid
/// matches nothing.
fn match_texts<E: PatternEncoding, S: Steps<E>, const CHECKED: bool>(
    cx: &Cx,
    values: &Vector,
    segments: &Segments<E>,
    out: &mut Vector,
) -> KernelResult<()> {
    let literal = segments.literal();
    let len = literal.len();
    let head = HeadTest::of(segments);
    let is_short = len <= E::PREFIX_UNITS;
    match segments.shape() {
        Shape::Never => {
            // the value failed or not, no text matches
            out.set_scalar(0u8)
        }
        Shape::Always => test::<E, CHECKED>(
            cx,
            values,
            out,
            head,
            true,
            #[inline(always)]
            |_, _| true,
        ),
        // a valid literal makes the text valid
        Shape::Equal => test::<E, false>(
            cx,
            values,
            out,
            head,
            is_short,
            #[inline(always)]
            |text, _| literal.equals(text),
        ),
        Shape::Prefix => test::<E, CHECKED>(
            cx,
            values,
            out,
            head,
            is_short,
            #[inline(always)]
            |text, _| literal.is_at(text, 0),
        ),
        Shape::Suffix => test::<E, CHECKED>(
            cx,
            values,
            out,
            head,
            false,
            #[inline(always)]
            |text, _| literal.is_at(text, text.len().wrapping_sub(len)),
        ),
        Shape::Contains => test::<E, CHECKED>(
            cx,
            values,
            out,
            head,
            false,
            #[inline(always)]
            |text, _| literal.find(text, 0).is_some(),
        ),
        Shape::General => test::<E, CHECKED>(
            cx,
            values,
            out,
            head,
            false,
            #[inline(always)]
            |text, is_ascii| {
                if is_ascii {
                    segments.is_match::<Units>(text)
                } else {
                    segments.is_match::<S>(text)
                }
            },
        ),
    }
}

/// Tests the head of each text, and the text with `f` where the head does not
/// tell: `is_decided` when it always does. `f` receives whether the text is
/// ASCII for certain.
#[inline(always)]
fn test<E: PatternEncoding, const CHECKED: bool>(
    cx: &Cx,
    values: &Vector,
    out: &mut Vector,
    head: HeadTest,
    is_decided: bool,
    f: impl Fn(&[E::Unit], bool) -> bool + Copy,
) -> KernelResult<()> {
    map1(
        cx,
        values,
        out,
        #[inline(always)]
        |views| {
            let found = head.test(views);
            let bits = found.to_bitmask();
            if bits == 0 {
                return splat(0u8);
            }
            let ascii = is_ascii(heads(views)).to_bitmask();
            let open = if !is_decided {
                bits
            } else if CHECKED {
                bits & !ascii
            } else {
                0
            };
            let bits = settle(
                bits,
                open,
                #[inline(always)]
                |lane| {
                    // SAFETY: `map1` passes the views of selected rows, and
                    // the program converted the operand to the encoding.
                    let text = unsafe { views[lane].units::<E>() };
                    let is_ascii = ascii >> lane & 1 != 0;
                    (is_decided || f(text, is_ascii)) && (!CHECKED || is_ascii || E::is_valid(text))
                },
            );
            boolean(Mask::<i64, _>::from_bitmask(bits & ALL_LANES))
        },
    )
}

/// ILIKE of a constant literal in a STRING, whose characters it folds as
/// `Character.toLowerCase` does.
struct FoldedMatch {
    segments: Segments<Utf16>,
}

impl FoldedMatch {
    #[inline(always)]
    fn fold(unit: Unit16) -> Unit16 {
        lower_unit(u16::from_le_bytes(unit)).to_le_bytes()
    }

    /// Whether `text` holds the literal at `at`.
    #[inline(always)]
    fn is_at(&self, text: &[Unit16], is_ascii: bool, at: usize) -> bool {
        let literal = self.segments.literal();
        if is_ascii {
            return literal.is_at(text, at);
        }
        let text = &text[at..at + literal.len()];
        text.iter()
            .zip(literal.units())
            .all(|(&unit, &other)| Self::fold(unit) == other)
    }
}

impl PreparedKernel for FoldedMatch {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let literal = self.segments.literal();
        let len = literal.len();
        // characters that are not ASCII fold to letters that are, so the
        // prefix of a text does not tell
        let head = HeadTest {
            mask: 0,
            prefix: 0,
            fold: 0,
            ..HeadTest::of(&self.segments)
        };
        let values = args.get(0)?;
        match self.segments.shape() {
            Shape::Always => test::<Utf16, false>(
                cx,
                values,
                out,
                head,
                true,
                #[inline(always)]
                |_, _| true,
            ),
            Shape::Prefix => test::<Utf16, false>(
                cx,
                values,
                out,
                head,
                false,
                #[inline(always)]
                |text, is_ascii| self.is_at(text, is_ascii, 0),
            ),
            Shape::Suffix => test::<Utf16, false>(
                cx,
                values,
                out,
                head,
                false,
                #[inline(always)]
                |text, is_ascii| self.is_at(text, is_ascii, text.len() - len),
            ),
            _ => test::<Utf16, false>(
                cx,
                values,
                out,
                head,
                false,
                #[inline(always)]
                |text, is_ascii| {
                    if is_ascii || Utf16::is_ascii(text) {
                        literal.find(text, 0).is_some()
                    } else {
                        literal.is_in_folded(text, Self::fold)
                    }
                },
            ),
        }
    }
}
