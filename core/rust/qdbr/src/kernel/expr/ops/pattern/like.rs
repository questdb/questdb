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
use crate::kernel::expr::input::{
    fail_column_errors, load_multi_contains_matches_cached, load_pattern_matches,
    load_pattern_matches_cached, load_substring_matches, load_substring_matches_cached,
    load_substring_matches_counted, load_suffix_matches_cached, ColumnDesc, DictBitCache,
    PatternHead, TextPred,
};
use crate::kernel::expr::ops::kernels::{boolean, splat, ALL_LANES, V};
use crate::kernel::expr::ops::pattern::case::{lower_text, lower_unit};
use crate::kernel::expr::ops::pattern::search::{Needle, SearchEncoding};
use crate::kernel::expr::ops::pattern::segments::{
    Builder, ByteSet, Chars, Segments, Shape, Steps, Units,
};
use crate::kernel::expr::ops::text::kernels::{
    heads, is_ascii, is_null, lengths, map1_simd, settle, ViewMap1, Views,
};
use crate::kernel::expr::ops::text::search::prepare_strpos_positive;
use crate::kernel::expr::ops::text::{is_constant, is_null_constant, text_arg};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::prepared::{
    PrepareFn, Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx,
};
use crate::kernel::expr::program::{flags, Context, Program, RawInstr};
use crate::kernel::expr::registry::{self, declared_type, Args, Conversion, Cx, Mode, Op, Scope};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Sel, Vector, MAX_WIDTH};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View, LEN_MASK};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};
use regex_automata::util::prefilter::Prefilter as MultiPrefilter;
use regex_automata::{MatchKind, Span as RegexSpan};
use std::marker::PhantomData;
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
        ConstantPattern::Nothing => return Ok(Some(cx.fixed(Default::default())?)),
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
    Ok(Some(Op::Prepared(
        Preparer::new(prepare, SetupArgs::at(1)).on_column(0),
    )))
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
    Ok(Some(Op::Prepared(
        Preparer::new(prepare_glob, SetupArgs::at(1)).on_column(0),
    )))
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
    let Some(value) = cx.constant(raw, 1)? else {
        return Ok(ConstantPattern::Other);
    };
    if is_null_constant(raw, cx, 1)? {
        return Ok(ConstantPattern::Nothing);
    }
    let ty = cx.arg_type(raw, 1)?;
    if ty.tag() == tag::CHAR {
        // the wildcard is the only CHAR of a shape of its own: there is no room for a
        // literal beside it
        return Ok(match value.starts_with(b"%\0") {
            true => ConstantPattern::Literal { is_ascii: true },
            false => ConstantPattern::Other,
        });
    }
    if !ty.is_text() {
        return Ok(ConstantPattern::Other);
    }
    // SAFETY: the constant points into the pool of the program that resolves
    // the call.
    let bytes = unsafe { View::of_value_bytes(&value).bytes(ty) };
    // the characters with a meaning are ASCII, and no byte of another
    // character looks like one in either encoding, but for the high byte of a
    // unit, which a STRING skips
    let step = if ty.tag() == tag::STRING { 2 } else { 1 };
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
    let pattern = pattern::<Utf16>(args)?.unwrap_or_default();
    let (segments, _) = compile_literal_units::<E>(pattern, is_insensitive, allocator)?;
    Ok(segments)
}

fn compile_literal_units<E: PatternEncoding>(
    pattern: &[Unit16],
    is_insensitive: bool,
    allocator: &QdbAllocator,
) -> KernelResult<(Segments<E>, bool)> {
    const CUT: Unit16 = [b'%', 0];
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
    let is_whole = E::encode(&lower, &mut encoded)?;
    builder.literal(&encoded)?;
    if is_open {
        builder.cut()?;
    }
    Ok((builder.finish()?, is_whole))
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

/// Tracks candidate hit rates across up to 4 required literals of a `Shape::General` pattern
/// (e.g. `'%special%requests%'`) over initial batches and locks onto the lowest-hit-rate literal.
struct AdaptiveLiteral {
    probe_idx: u8,
    locked: u8,
    rows: [u64; 4],
    candidates: [u64; 4],
}

impl AdaptiveLiteral {
    const PROBE_ROWS: u64 = 4_096;

    fn new() -> Self {
        Self {
            probe_idx: 0,
            locked: u8::MAX,
            rows: [0; 4],
            candidates: [0; 4],
        }
    }

    fn clear(&mut self) {
        *self = Self::new();
    }

    #[inline(always)]
    fn is_locked(&self) -> bool {
        self.locked != u8::MAX
    }

    #[inline(always)]
    fn pick(&self, count: usize) -> usize {
        if self.locked != u8::MAX {
            (self.locked as usize).min(count - 1)
        } else {
            (self.probe_idx as usize).min(count - 1)
        }
    }

    #[inline]
    fn record(&mut self, count: usize, batch_rows: u64, hits: u64) {
        if self.locked != u8::MAX || count <= 1 {
            return;
        }
        let idx = (self.probe_idx as usize).min(count - 1);
        self.rows[idx] = self.rows[idx].saturating_add(batch_rows);
        self.candidates[idx] = self.candidates[idx].saturating_add(hits);
        if self.rows[idx] >= Self::PROBE_ROWS {
            if idx + 1 < count {
                self.probe_idx = (idx + 1) as u8;
            } else {
                let mut best = 0usize;
                for k in 1..count {
                    // Compare candidates[k] / rows[k] < candidates[best] / rows[best] exactly.
                    let lhs = (self.candidates[k] as u128) * (self.rows[best].max(1) as u128);
                    let rhs = (self.candidates[best] as u128) * (self.rows[k].max(1) as u128);
                    if lhs < rhs {
                        best = k;
                    }
                }
                self.locked = best as u8;
            }
        }
    }
}

struct TextMatchScratch {
    dict: DictBitCache,
    adaptive: AdaptiveLiteral,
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
    type Scratch = TextMatchScratch;

    fn reads_operands(&self) -> bool {
        self.segments.is_some()
    }

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<TextMatchScratch> {
        Ok(TextMatchScratch {
            dict: DictBitCache::new(allocator.clone()),
            adaptive: AdaptiveLiteral::new(),
        })
    }

    fn open(
        &self,
        scratch: &mut TextMatchScratch,
        _services: &crate::kernel::expr::services::Services,
    ) -> KernelResult<()> {
        scratch.dict.clear();
        scratch.adaptive.clear();
        Ok(())
    }

    fn renew(
        &self,
        scratch: &mut TextMatchScratch,
        excess: &mut crate::kernel::lists::Excess,
    ) -> bool {
        scratch.adaptive.clear();
        scratch.dict.renew(excess)
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        _: &mut TextMatchScratch,
        out: &mut Vector,
    ) -> KernelResult<()> {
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

    unsafe fn run_on(
        &self,
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        scratch: &mut TextMatchScratch,
        out: &mut Vector,
    ) -> KernelResult<()> {
        // When `segments` is `None`, `reads_operands()` is `false`: Java does not touch column 0.
        let Some(segments) = &self.segments else {
            return out.set_scalar(0u8);
        };
        // SAFETY: forwarded to the caller.
        unsafe {
            if self.is_checked {
                match_column::<E, Chars, true>(
                    desc,
                    column,
                    cx,
                    segments,
                    &mut scratch.dict,
                    Some(&mut scratch.adaptive),
                    out,
                )
            } else {
                match_column::<E, Chars, false>(
                    desc,
                    column,
                    cx,
                    segments,
                    &mut scratch.dict,
                    Some(&mut scratch.adaptive),
                    out,
                )
            }
        }
    }
}

/// Fused `col LIKE '%a%' OR col LIKE '%b%' ...` on one `VARCHAR` column using a single Teddy
/// multi-needle prefilter pass.
struct MultiContainsMatch {
    prefilter: Option<MultiPrefilter>,
    needles: AcVec<Needle<Utf8>>,
    min_len: usize,
}

impl PreparedKernel for MultiContainsMatch {
    type Scratch = DictBitCache;

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<DictBitCache> {
        Ok(DictBitCache::new(allocator.clone()))
    }

    fn open(
        &self,
        scratch: &mut DictBitCache,
        _services: &crate::kernel::expr::services::Services,
    ) -> KernelResult<()> {
        scratch.clear();
        Ok(())
    }

    fn renew(&self, scratch: &mut DictBitCache, excess: &mut crate::kernel::lists::Excess) -> bool {
        scratch.renew(excess)
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        _: &mut DictBitCache,
        out: &mut Vector,
    ) -> KernelResult<()> {
        struct MultiContainsTask<'a> {
            needles: &'a [Needle<Utf8>],
            prefilter: Option<&'a MultiPrefilter>,
            min_len: usize,
            views: PerRow<'a, View>,
            is_scalar: bool,
            rows: usize,
            sel: Sel<'a>,
            out: &'a mut Vector,
        }

        impl SimdTask for MultiContainsTask<'_> {
            type Output = KernelResult<()>;

            #[inline(always)]
            fn run<S: Isa>(self, simd: S) -> KernelResult<()> {
                let Self {
                    needles,
                    prefilter,
                    min_len,
                    views,
                    is_scalar,
                    rows,
                    sel,
                    out,
                } = self;
                let test = #[inline(always)]
                |row: usize| -> u8 {
                    let view = views.at(row);
                    if view.is_null() {
                        return 0;
                    }
                    // SAFETY: argument 0 is VARCHAR.
                    let bytes = unsafe { view.units::<Utf8>() };
                    if bytes.len() < min_len {
                        return 0;
                    }
                    if let Some(pf) = prefilter {
                        if pf
                            .find(bytes, RegexSpan { start: 0, end: bytes.len() })
                            .is_none()
                        {
                            return 0;
                        }
                    }
                    for n in needles {
                        if n.find_on(simd, bytes, 0).is_some() {
                            return 1;
                        }
                    }
                    0
                };
                if is_scalar {
                    return out.set_scalar(test(0));
                }
                let out_slice = out.dense::<u8>(rows)?;
                sel.for_each(
                    #[inline(always)]
                    |row| out_slice[row] = test(row),
                );
                Ok(())
            }
        }

        let values = args.get(0)?;
        let views = values.per_row::<View>(cx.rows)?;
        dispatch(
            cx.tier,
            MultiContainsTask {
                needles: &self.needles,
                prefilter: self.prefilter.as_ref(),
                min_len: self.min_len,
                views,
                is_scalar: values.is_scalar(),
                rows: cx.rows,
                sel: cx.sel,
                out,
            },
        )
    }

    unsafe fn run_on(
        &self,
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        cache: &mut DictBitCache,
        out: &mut Vector,
    ) -> KernelResult<()> {
        if let Some(pf) = &self.prefilter {
            // SAFETY: forwarded to the caller.
            return unsafe {
                load_multi_contains_matches_cached(
                    desc,
                    column,
                    cx,
                    pf,
                    self.min_len,
                    &self.needles,
                    Some(cache),
                    out,
                )
            };
        }
        #[derive(Copy, Clone)]
        struct NeedlesPred<'a>(&'a [Needle<Utf8>]);
        impl TextPred<u8> for NeedlesPred<'_> {
            #[inline(always)]
            fn test<S: Isa>(self, simd: S, text: &[u8], _: bool) -> bool {
                for n in self.0 {
                    if n.find_with(simd, text, 0).is_some() {
                        return true;
                    }
                }
                false
            }
        }
        let head = PatternHead::new(self.min_len, usize::MAX, 0, false, 0, 0);
        // SAFETY: forwarded to the caller.
        unsafe {
            load_pattern_matches_cached::<Utf8, false>(
                desc,
                column,
                cx,
                head,
                NeedlesPred(&self.needles),
                |_| true,
                Some(cache),
                out,
            )
        }
    }
}

/// Returns whether `prepare` is the case-sensitive UTF-8 literal `LIKE` preparer.
pub(in crate::kernel::expr) fn is_utf8_literal_like(prepare: PrepareFn) -> bool {
    std::ptr::fn_addr_eq(prepare, prepare_literal::<Utf8, false> as PrepareFn)
}

/// Returns whether `prepare` is the fused multi-needle `LIKE '%a%' OR LIKE '%b%'` preparer.
pub(in crate::kernel::expr) fn is_multi_contains_like(prepare: PrepareFn) -> bool {
    std::ptr::fn_addr_eq(prepare, prepare_multi_contains as PrepareFn)
}

/// Returns whether a UTF-16 `STRING` constant pattern is strictly `'%<non-empty-literal>%'`
/// with no `_` or `\` wildcards (so it compiles to exact UTF-8 `Shape::Contains`).
pub(in crate::kernel::expr) fn is_pure_contains_utf16(bytes: &[u8]) -> bool {
    if bytes.len() < 6 || !bytes.len().is_multiple_of(2) {
        return false;
    }
    let units = crate::kernel::expr::view::units_of::<Utf16>(bytes);
    const PCT: Unit16 = [b'%', 0];
    let Some(mid) = units
        .strip_prefix(&[PCT])
        .and_then(|u| u.strip_suffix(&[PCT]))
    else {
        return false;
    };
    if mid.is_empty() {
        return false;
    }
    !mid.iter()
        .any(|&u| u[1] == 0 && matches!(u[0], b'%' | b'_' | b'\\'))
}

/// Prepares a fused multi-needle `MultiContainsMatch` kernel from setup args `1..args.len()`,
/// each a UTF-16 `'%<literal>%'` pattern constant.
pub(in crate::kernel::expr) fn prepare_multi_contains(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault> {
    const PCT: Unit16 = [b'%', 0];
    let count = args.len().saturating_sub(1);
    let mut needles = AcVec::with_capacity_in(count, cx.allocator.clone())?;
    let mut encoded = AcVec::new_in(cx.allocator.clone());
    let mut min_len = usize::MAX;
    for idx in 1..args.len() {
        let view = args.get(idx)?.first::<View>()?;
        // SAFETY: setup evaluated each pattern constant as STRING.
        let pat = unsafe { view.units::<Utf16>() };
        let mid = pat
            .strip_prefix(&[PCT])
            .and_then(|u| u.strip_suffix(&[PCT]))
            .unwrap_or(pat);
        encoded.clear();
        Utf8::encode(mid, &mut encoded)?;
        if encoded.is_empty() {
            continue;
        }
        min_len = min_len.min(encoded.len());
        let needle = Needle::<Utf8>::new::<false>(&encoded, cx.allocator)?;
        if !needles
            .iter()
            .any(|existing: &Needle<Utf8>| existing.units() == needle.units())
        {
            needles.push(needle)?;
        }
    }
    if min_len == usize::MAX {
        min_len = 0;
    }
    let prefilter = {
        let mut slices = AcVec::with_capacity_in(needles.len(), cx.allocator.clone())?;
        for needle in needles.iter() {
            slices.push(needle.units())?;
        }
        MultiPrefilter::new(MatchKind::LeftmostFirst, &slices)
    };
    Ok(Prepared::new(
        MultiContainsMatch { prefilter, needles, min_len },
        cx.allocator,
    )?)
}

/// GLOB.
struct GlobMatch {
    /// The pattern, or `None` when it is NULL.
    segments: Option<Segments<Utf8>>,
}

impl PreparedKernel for GlobMatch {
    type Scratch = DictBitCache;

    fn reads_operands(&self) -> bool {
        self.segments.is_some()
    }

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<DictBitCache> {
        Ok(DictBitCache::new(allocator.clone()))
    }

    fn open(
        &self,
        scratch: &mut DictBitCache,
        _services: &crate::kernel::expr::services::Services,
    ) -> KernelResult<()> {
        scratch.clear();
        Ok(())
    }

    fn renew(&self, scratch: &mut DictBitCache, excess: &mut crate::kernel::lists::Excess) -> bool {
        scratch.renew(excess)
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        _: &mut DictBitCache,
        out: &mut Vector,
    ) -> KernelResult<()> {
        match &self.segments {
            Some(segments) => match_texts::<Utf8, Units, false>(cx, args.get(0)?, segments, out),
            None => out.set_scalar(0u8),
        }
    }

    unsafe fn run_on(
        &self,
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        cache: &mut DictBitCache,
        out: &mut Vector,
    ) -> KernelResult<()> {
        match &self.segments {
            // SAFETY: forwarded to the caller.
            Some(segments) => unsafe {
                match_column::<Utf8, Units, false>(desc, column, cx, segments, cache, None, out)
            },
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

/// Builds a [`PatternHead`] for direct-column matching over `segments`.
/// `VARCHAR` columns store up to 6 inline prefix bytes; `STRING` columns check up to 4 bytes
/// (2 UTF-16 units) in one 8-byte load.
fn column_head<E: SearchEncoding>(segments: &Segments<E>, is_decided: bool) -> PatternHead {
    let literal = segments.literal();
    let max_prefix = if E::TYPE.tag() == tag::VARCHAR { 6 } else { 4 };
    let is_start = !matches!(segments.shape(), Shape::Suffix | Shape::Contains);
    let prefix_bytes = if is_start {
        E::bytes(literal.units()).len().min(max_prefix)
    } else {
        0
    };
    let (prefix, fold) = if max_prefix == 6 {
        literal.prefix6()
    } else {
        let (p, f) = literal.prefix();
        (p as u64, f as u64)
    };
    let min_len = segments.min_len();
    let max_len = if segments.shape() == Shape::Equal {
        min_len
    } else {
        LEN_MASK as usize
    };
    PatternHead::new(min_len, max_len, prefix_bytes, is_decided, prefix, fold)
}

struct EqualPred<'a, E: SearchEncoding>(&'a Needle<E>);

impl<E: SearchEncoding> Copy for EqualPred<'_, E> {}

impl<E: SearchEncoding> Clone for EqualPred<'_, E> {
    #[inline(always)]
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: SearchEncoding> TextPred<E::Unit> for EqualPred<'_, E> {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, text: &[E::Unit], _: bool) -> bool {
        self.0.equals(simd, text)
    }
}

struct PrefixPred<'a, E: SearchEncoding>(&'a Needle<E>);

impl<E: SearchEncoding> Copy for PrefixPred<'_, E> {}

impl<E: SearchEncoding> Clone for PrefixPred<'_, E> {
    #[inline(always)]
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: SearchEncoding> TextPred<E::Unit> for PrefixPred<'_, E> {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, text: &[E::Unit], _: bool) -> bool {
        self.0.is_at(simd, text, 0)
    }
}

struct SuffixPred<'a, E: SearchEncoding>(&'a Needle<E>, usize);

impl<E: SearchEncoding> Copy for SuffixPred<'_, E> {}

impl<E: SearchEncoding> Clone for SuffixPred<'_, E> {
    #[inline(always)]
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: SearchEncoding> TextPred<E::Unit> for SuffixPred<'_, E> {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, text: &[E::Unit], _: bool) -> bool {
        self.0.is_at(simd, text, text.len().wrapping_sub(self.1))
    }
}

#[derive(Copy, Clone)]
struct FoldedPrefixPred<'a>(&'a FoldedMatch);

impl TextPred<Unit16> for FoldedPrefixPred<'_> {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, text: &[Unit16], is_ascii: bool) -> bool {
        self.0.is_at(simd, text, is_ascii, 0)
    }
}

#[derive(Copy, Clone)]
struct FoldedSuffixPred<'a>(&'a FoldedMatch, usize);

impl TextPred<Unit16> for FoldedSuffixPred<'_> {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, text: &[Unit16], is_ascii: bool) -> bool {
        self.0.is_at(simd, text, is_ascii, text.len() - self.1)
    }
}

struct ContainsPred<'a, E: SearchEncoding>(&'a Needle<E>);

impl<E: SearchEncoding> Copy for ContainsPred<'_, E> {}

impl<E: SearchEncoding> Clone for ContainsPred<'_, E> {
    #[inline(always)]
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: SearchEncoding> TextPred<E::Unit> for ContainsPred<'_, E> {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, text: &[E::Unit], _: bool) -> bool {
        self.0.find_with(simd, text, 0).is_some()
    }
}

struct GeneralPred<'a, E: SearchEncoding, S>(&'a Segments<E>, PhantomData<S>);

impl<E: SearchEncoding, S> Copy for GeneralPred<'_, E, S> {}

impl<E: SearchEncoding, S> Clone for GeneralPred<'_, E, S> {
    #[inline(always)]
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: SearchEncoding, S: Steps<E>> TextPred<E::Unit> for GeneralPred<'_, E, S> {
    #[inline(always)]
    fn test<T: Isa>(self, simd: T, text: &[E::Unit], is_ascii: bool) -> bool {
        if is_ascii {
            self.0.is_match_with::<Units, _>(simd, text)
        } else {
            self.0.is_match_with::<S, _>(simd, text)
        }
    }
}

#[derive(Copy, Clone)]
struct FoldedContainsPred<'a>(&'a Needle<Utf16>);

impl TextPred<Unit16> for FoldedContainsPred<'_> {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, text: &[Unit16], is_ascii: bool) -> bool {
        if is_ascii || Utf16::is_ascii(text) {
            self.0.find_with(simd, text, 0).is_some()
        } else {
            self.0.is_in_folded_with(simd, text, FoldedMatch::fold)
        }
    }
}

#[derive(Copy, Clone)]
struct AlwaysPred;

impl<U> TextPred<U> for AlwaysPred {
    #[inline(always)]
    fn test<S: Isa>(self, _simd: S, _text: &[U], _is_ascii: bool) -> bool {
        true
    }
}

/// Matches `segments` directly against column `desc` without materializing a `View` vector.
///
/// # Safety
/// As for [`load_pattern_matches`].
unsafe fn match_column<E: PatternEncoding, S: Steps<E>, const CHECKED: bool>(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    segments: &Segments<E>,
    cache: &mut DictBitCache,
    adaptive: Option<&mut AdaptiveLiteral>,
    out: &mut Vector,
) -> KernelResult<()> {
    let literal = segments.literal();
    let len = literal.len();
    let max_prefix_bytes = if E::TYPE.tag() == tag::VARCHAR { 6 } else { 4 };
    let is_short = E::bytes(literal.units()).len() <= max_prefix_bytes;
    // SAFETY: forwarded to the caller, in every arm.
    unsafe {
        match segments.shape() {
            Shape::Never => {
                out.set_scalar(0u8)?;
                fail_column_errors(desc, column, cx)
            }
            Shape::Always => load_pattern_matches_cached::<E, CHECKED>(
                desc,
                column,
                cx,
                column_head(segments, true),
                AlwaysPred,
                E::is_valid,
                Some(cache),
                out,
            ),
            // a valid literal makes the text valid
            Shape::Equal => load_pattern_matches_cached::<E, false>(
                desc,
                column,
                cx,
                column_head(segments, is_short),
                EqualPred(literal),
                E::is_valid,
                Some(cache),
                out,
            ),
            Shape::Prefix => load_pattern_matches_cached::<E, CHECKED>(
                desc,
                column,
                cx,
                column_head(segments, is_short),
                PrefixPred(literal),
                E::is_valid,
                Some(cache),
                out,
            ),
            Shape::Suffix => {
                if let Some(utf8_lit) = E::as_utf8(literal) {
                    let is_valid_u8 =
                        #[inline(always)]
                        |bytes: &[u8]| E::is_valid(crate::kernel::expr::view::units_of::<E>(bytes));
                    load_suffix_matches_cached::<CHECKED>(
                        desc,
                        column,
                        cx,
                        column_head(segments, false),
                        utf8_lit,
                        SuffixPred(utf8_lit, utf8_lit.len()),
                        is_valid_u8,
                        Some(cache),
                        out,
                    )
                } else {
                    load_pattern_matches_cached::<E, CHECKED>(
                        desc,
                        column,
                        cx,
                        column_head(segments, false),
                        SuffixPred(literal, len),
                        E::is_valid,
                        Some(cache),
                        out,
                    )
                }
            }
            Shape::Contains => load_substring_matches_cached::<E, CHECKED, true>(
                desc,
                column,
                cx,
                column_head(segments, false),
                literal,
                ContainsPred(literal),
                E::is_valid,
                Some(cache),
                out,
            ),
            Shape::General => {
                let head = column_head(segments, false);
                let check = GeneralPred::<E, S>(segments, PhantomData);
                if head.prefix_bytes == 0 {
                    let (lits, count) = segments.required_literals();
                    if count == 1 {
                        if let Some(required) = lits[0] {
                            return load_substring_matches_cached::<E, CHECKED, false>(
                                desc,
                                column,
                                cx,
                                head,
                                required,
                                check,
                                E::is_valid,
                                Some(cache),
                                out,
                            );
                        }
                    } else if count >= 2 {
                        let pick_idx = adaptive.as_deref().map_or(0, |a| a.pick(count));
                        if let Some(required) = lits[pick_idx] {
                            let is_probing = adaptive.as_deref().is_some_and(|a| !a.is_locked());
                            if is_probing {
                                let hits = load_substring_matches_counted::<E, CHECKED, false>(
                                    desc,
                                    column,
                                    cx,
                                    head,
                                    required,
                                    check,
                                    E::is_valid,
                                    Some(cache),
                                    out,
                                )?;
                                if let (Some(a), Some(hits)) = (adaptive, hits) {
                                    a.record(count, cx.sel.len() as u64, hits as u64);
                                }
                            } else {
                                load_substring_matches_cached::<E, CHECKED, false>(
                                    desc,
                                    column,
                                    cx,
                                    head,
                                    required,
                                    check,
                                    E::is_valid,
                                    Some(cache),
                                    out,
                                )?;
                            }
                            return Ok(());
                        }
                    }
                }
                load_pattern_matches_cached::<E, CHECKED>(
                    desc,
                    column,
                    cx,
                    head,
                    check,
                    E::is_valid,
                    Some(cache),
                    out,
                )
            }
        }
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
        Shape::Always => test::<E, CHECKED>(cx, values, out, head, true, AlwaysPred),
        // a valid literal makes the text valid
        Shape::Equal => test::<E, false>(cx, values, out, head, is_short, EqualPred(literal)),
        Shape::Prefix => test::<E, CHECKED>(cx, values, out, head, is_short, PrefixPred(literal)),
        Shape::Suffix => test::<E, CHECKED>(cx, values, out, head, false, SuffixPred(literal, len)),
        Shape::Contains => test::<E, CHECKED>(cx, values, out, head, false, ContainsPred(literal)),
        Shape::General => test::<E, CHECKED>(
            cx,
            values,
            out,
            head,
            false,
            GeneralPred::<E, S>(segments, PhantomData),
        ),
    }
}

struct TestViews<E, F, const CHECKED: bool> {
    head: HeadTest,
    is_decided: bool,
    f: F,
    encoding: PhantomData<E>,
}

impl<E, F: Copy, const CHECKED: bool> Copy for TestViews<E, F, CHECKED> {}

impl<E, F: Copy, const CHECKED: bool> Clone for TestViews<E, F, CHECKED> {
    #[inline(always)]
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: PatternEncoding, F: TextPred<E::Unit>, const CHECKED: bool> ViewMap1<u8>
    for TestViews<E, F, CHECKED>
{
    #[inline(always)]
    fn apply<S: Isa>(self, simd: S, views: &Views) -> V<u8> {
        let found = self.head.test(views);
        let bits = found.to_bitmask();
        if bits == 0 {
            return splat(0u8);
        }
        let ascii = is_ascii(heads(views)).to_bitmask();
        let open = if !self.is_decided {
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
                // SAFETY: `map1_simd` passes the views of selected rows, and
                // the program converted the operand to the encoding.
                let text = unsafe { views[lane].units::<E>() };
                let is_ascii = ascii >> lane & 1 != 0;
                (self.is_decided || self.f.test(simd, text, is_ascii))
                    && (!CHECKED || is_ascii || E::is_valid(text))
            },
        );
        boolean(Mask::<i64, _>::from_bitmask(bits & ALL_LANES))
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
    f: impl TextPred<E::Unit>,
) -> KernelResult<()> {
    map1_simd(
        cx,
        values,
        out,
        TestViews::<E, _, CHECKED> { head, is_decided, f, encoding: PhantomData },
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
    fn is_at<S: Isa>(&self, simd: S, text: &[Unit16], is_ascii: bool, at: usize) -> bool {
        let literal = self.segments.literal();
        if is_ascii {
            return literal.is_at(simd, text, at);
        }
        let text = &text[at..at + literal.len()];
        for (&unit, &other) in text.iter().zip(literal.units()) {
            if Self::fold(unit) != other {
                return false;
            }
        }
        true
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
            Shape::Always => test::<Utf16, false>(cx, values, out, head, true, AlwaysPred),
            Shape::Prefix => {
                test::<Utf16, false>(cx, values, out, head, false, FoldedPrefixPred(self))
            }
            Shape::Suffix => {
                test::<Utf16, false>(cx, values, out, head, false, FoldedSuffixPred(self, len))
            }
            _ => test::<Utf16, false>(cx, values, out, head, false, FoldedContainsPred(literal)),
        }
    }

    unsafe fn run_on(
        &self,
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        _: &mut (),
        out: &mut Vector,
    ) -> KernelResult<()> {
        let literal = self.segments.literal();
        let len = literal.len();
        let min_len = self.segments.min_len();
        let max_len = if self.segments.shape() == Shape::Equal {
            min_len
        } else {
            LEN_MASK as usize
        };
        let is_always = self.segments.shape() == Shape::Always;
        let head = PatternHead::new(min_len, max_len, 0, is_always, 0, 0);
        // SAFETY: forwarded to the caller, in every arm.
        unsafe {
            match self.segments.shape() {
                Shape::Always => load_pattern_matches::<Utf16, false>(
                    desc,
                    column,
                    cx,
                    head,
                    AlwaysPred,
                    Utf16::is_valid,
                    out,
                ),
                Shape::Prefix => load_pattern_matches::<Utf16, false>(
                    desc,
                    column,
                    cx,
                    head,
                    FoldedPrefixPred(self),
                    Utf16::is_valid,
                    out,
                ),
                Shape::Suffix => load_pattern_matches::<Utf16, false>(
                    desc,
                    column,
                    cx,
                    head,
                    FoldedSuffixPred(self, len),
                    Utf16::is_valid,
                    out,
                ),
                _ => {
                    // In Unicode simple lowercase (`lower_unit`), only U+0130 ('i') and U+212A ('k')
                    // fold from non-ASCII BMP to ASCII. If the lowercased literal is purely ASCII
                    // without 'i' or 'k', ASCII case-folding is 100% exact over UTF-16 buffers!
                    let ascii_fold_exact = self.segments.shape() == Shape::Contains
                        && literal
                            .units()
                            .iter()
                            .all(|&[lo, hi]| hi == 0 && lo < 0x80 && lo != b'i' && lo != b'k');
                    if ascii_fold_exact {
                        load_substring_matches::<Utf16, false, true>(
                            desc,
                            column,
                            cx,
                            head,
                            literal,
                            ContainsPred(literal),
                            Utf16::is_valid,
                            out,
                        )
                    } else {
                        load_pattern_matches::<Utf16, false>(
                            desc,
                            column,
                            cx,
                            head,
                            FoldedContainsPred(literal),
                            Utf16::is_valid,
                            out,
                        )
                    }
                }
            }
        }
    }
}

/// Compiled UTF-8 pattern matcher extracted from a single-column constant-pattern predicate
/// (`LIKE`, `ILIKE`, `GLOB`, fused `LIKE ... OR LIKE ...`, `STRPOS > 0`), evaluated directly
/// against raw Parquet UTF-8 `ByteArray` page bytes.
pub(crate) struct PageTextMatcher {
    kind: PageTextKind,
    /// Whether a matching row must also be valid UTF-8 (`VARCHAR` regex-mode `LIKE`/`ILIKE`
    /// or `STRPOS` reading `VARCHAR` as `STRING`).
    is_checked: bool,
    /// Whether `FoldedMatch` (`STRING ILIKE`) requires the page payload to be pure ASCII
    /// because the lowercased ASCII literal contains `'i'` or `'k'` (into which `U+0130` and
    /// `U+212A` fold under `Character.toLowerCase`).
    needs_ascii_for_folded: bool,
}

enum PageTextKind {
    /// Matches no row (neither NULL nor any non-null value).
    Never,
    /// Single `Segments<Utf8>` pattern with a non-empty mandatory literal needle.
    Segments {
        segments: Box<Segments<Utf8>, QdbAllocator>,
        is_by_units: bool,
        is_contains_exact: bool,
    },
    /// Fused `col LIKE '%a%' OR col LIKE '%b%' ...` on `VARCHAR`.
    MultiContains {
        prefilter: MultiPrefilter,
        needles: AcVec<Needle<Utf8>>,
    },
}

impl PageTextMatcher {
    /// A matcher that rejects every row (e.g. contradictory `LIKE ... AND IS NULL`).
    pub(crate) fn never() -> Self {
        Self {
            kind: PageTextKind::Never,
            is_checked: false,
            needs_ascii_for_folded: false,
        }
    }

    #[inline(always)]
    pub(crate) fn is_never(&self) -> bool {
        matches!(self.kind, PageTextKind::Never)
    }

    #[inline(always)]
    pub(crate) fn needs_ascii_for_folded(&self) -> bool {
        self.needs_ascii_for_folded
    }

    #[inline(always)]
    pub(crate) fn is_multi_contains(&self) -> bool {
        matches!(self.kind, PageTextKind::MultiContains { .. })
    }

    /// Returns the raw needle bytes when this matcher drives a case-sensitive single-needle
    /// `memchr::memmem::Finder` scan.
    #[inline(always)]
    pub(crate) fn case_sensitive_needle(&self) -> Option<&[u8]> {
        match &self.kind {
            PageTextKind::Segments { segments, .. } => {
                let needle = segments.best_required_literal()?;
                (!needle.has_fold()).then(|| needle.units())
            }
            _ => None,
        }
    }

    /// Static selectivity rank for choosing the primary page-scanning predicate when a single
    /// column carries multiple text conjuncts (higher tuple is preferred).
    pub(crate) fn selectivity_rank(&self) -> (u8, usize, u8, usize) {
        match &self.kind {
            PageTextKind::Never => (4, usize::MAX, u8::MAX, usize::MAX),
            PageTextKind::Segments { segments, .. } => {
                let Some(needle) = segments.best_required_literal() else {
                    return (0, 0, 0, 0);
                };
                let tier = if needle.has_fold() { 2 } else { 3 };
                (
                    tier,
                    needle.len().min(8),
                    u8::MAX - needle.rarest_frequency(),
                    needle.len(),
                )
            }
            PageTextKind::MultiContains { needles, .. } => {
                let min_len = needles.iter().map(Needle::len).min().unwrap_or(0);
                (1, min_len.min(8), 0, min_len)
            }
        }
    }

    /// Finds the leftmost candidate span `(hit_start, hit_end)` in `haystack` starting at `from`.
    #[inline(always)]
    pub(crate) fn find_next<S: Isa>(
        &self,
        simd: S,
        finder: Option<&memchr::memmem::Finder<'_>>,
        haystack: &[u8],
        from: usize,
    ) -> Option<(usize, usize)> {
        if from >= haystack.len() {
            return None;
        }
        match &self.kind {
            PageTextKind::Never => None,
            PageTextKind::Segments { segments, .. } => {
                let needle = segments.best_required_literal()?;
                if !needle.has_fold() {
                    let hit = match finder {
                        Some(f) => f.find(&haystack[from..]).map(|off| from + off)?,
                        None => needle.find_in_buffer::<false, _>(simd, haystack, from)?,
                    };
                    Some((hit, hit + needle.len()))
                } else {
                    let hit = needle.find_in_buffer::<true, _>(simd, haystack, from)?;
                    Some((hit, hit + needle.len()))
                }
            }
            PageTextKind::MultiContains { prefilter, .. } => prefilter
                .find(haystack, RegexSpan { start: from, end: haystack.len() })
                .map(|span| (span.start, span.end)),
        }
    }

    /// Evaluates the full predicate on `row_bytes` after `self.find_next` already confirmed a
    /// non-crossing hit of `self`'s mandatory literal inside `row_bytes`.
    #[inline(always)]
    pub(crate) fn matches_after_hit<S: Isa>(
        &self,
        simd: S,
        row_bytes: &[u8],
        page_is_ascii: bool,
    ) -> bool {
        match &self.kind {
            PageTextKind::Never => false,
            PageTextKind::Segments { segments, is_by_units, is_contains_exact } => {
                if *is_contains_exact {
                    return !self.is_checked
                        || page_is_ascii
                        || std::str::from_utf8(row_bytes).is_ok();
                }
                self.matches_segments(simd, segments, *is_by_units, row_bytes, page_is_ascii)
            }
            PageTextKind::MultiContains { needles, .. } => {
                for n in needles.as_slice() {
                    if n.find_with(simd, row_bytes, 0).is_some() {
                        return true;
                    }
                }
                false
            }
        }
    }

    /// Evaluates the full predicate on `row_bytes` from scratch (used for secondary conjuncts
    /// on the same column or `MultiContains` verification).
    #[inline(always)]
    pub(crate) fn matches_row<S: Isa>(
        &self,
        simd: S,
        row_bytes: &[u8],
        page_is_ascii: bool,
    ) -> bool {
        match &self.kind {
            PageTextKind::Never => false,
            PageTextKind::Segments { segments, is_by_units, .. } => {
                self.matches_segments(simd, segments, *is_by_units, row_bytes, page_is_ascii)
            }
            PageTextKind::MultiContains { needles, .. } => {
                for n in needles.as_slice() {
                    if n.find_with(simd, row_bytes, 0).is_some() {
                        return true;
                    }
                }
                false
            }
        }
    }

    #[inline(always)]
    fn matches_segments<S: Isa>(
        &self,
        simd: S,
        segments: &Segments<Utf8>,
        is_by_units: bool,
        row_bytes: &[u8],
        page_is_ascii: bool,
    ) -> bool {
        if row_bytes.len() < segments.min_len() {
            return false;
        }
        let lit = segments.literal();
        let matched = match segments.shape() {
            Shape::Never => return false,
            Shape::Always => true,
            Shape::Equal => row_bytes.len() == lit.len() && lit.equals(simd, row_bytes),
            Shape::Prefix => lit.is_at(simd, row_bytes, 0),
            Shape::Suffix => lit.is_at(simd, row_bytes, row_bytes.len() - lit.len()),
            Shape::Contains => lit.find_with(simd, row_bytes, 0).is_some(),
            Shape::General => {
                if is_by_units || page_is_ascii || row_bytes.is_ascii() {
                    segments.is_match_with::<Units, _>(simd, row_bytes)
                } else {
                    segments.is_match_with::<Chars, _>(simd, row_bytes)
                }
            }
        };
        if !matched {
            return false;
        }
        // A valid UTF-8 literal makes an Equal match valid UTF-8 automatically.
        !self.is_checked
            || segments.shape() == Shape::Equal
            || page_is_ascii
            || std::str::from_utf8(row_bytes).is_ok()
    }
}

enum ConstUtf16<'a> {
    Null,
    Borrowed(&'a [Unit16]),
    Owned(AcVec<Unit16>),
}

impl ConstUtf16<'_> {
    fn as_slice(&self) -> Option<&[Unit16]> {
        match self {
            ConstUtf16::Null => None,
            ConstUtf16::Borrowed(units) => Some(units),
            ConstUtf16::Owned(units) => Some(units.as_slice()),
        }
    }
}

enum ConstUtf8<'a> {
    Null,
    Borrowed(&'a [u8]),
    Owned(AcVec<u8>),
}

impl ConstUtf8<'_> {
    fn as_slice(&self) -> Option<&[u8]> {
        match self {
            ConstUtf8::Null => None,
            ConstUtf8::Borrowed(bytes) => Some(bytes),
            ConstUtf8::Owned(bytes) => Some(bytes.as_slice()),
        }
    }
}

fn read_constant_raw(program: &Program, at: u32) -> KernelResult<[u8; MAX_WIDTH]> {
    let constant = *program.constant(at)?;
    let mut raw = [0u8; MAX_WIDTH];
    for (chunk, word) in raw.as_chunks_mut().0.iter_mut().zip(constant) {
        *chunk = word.to_le_bytes();
    }
    Ok(raw)
}

fn is_encoding_conversion(op: Op, source: SqlType, target: SqlType) -> bool {
    let Op::Kernel(actual) = op else {
        return false;
    };
    let Ok(Op::Kernel(expected)) =
        registry::conversion(source, Conversion { target, mode: Mode::Implicit })
    else {
        return false;
    };
    std::ptr::fn_addr_eq(actual.run, expected.run)
}

fn has_unpaired_surrogate(units: &[Unit16]) -> bool {
    char::decode_utf16(units.iter().map(|&u| u16::from_le_bytes(u))).any(|r| r.is_err())
}

fn extract_const_utf16<'a>(
    program: &'a Program,
    arg: u16,
    allocator: &QdbAllocator,
) -> KernelResult<Option<ConstUtf16<'a>>> {
    let instr = program.instr(arg as usize)?;
    if instr.is_leaf() {
        if let Op::Constant { at } = instr.op {
            if instr.ty.tag() == tag::NULL {
                return Ok(Some(ConstUtf16::Null));
            }
            if instr.ty == SqlType::STRING {
                let raw = read_constant_raw(program, at)?;
                let view = View::of_value_bytes(&raw);
                if view.is_null() {
                    return Ok(Some(ConstUtf16::Null));
                }
                // SAFETY: `constant` holds a `SqlType::STRING` `View` pointing into `program.pool()`.
                let units = unsafe { view.units::<Utf16>() };
                return Ok(Some(ConstUtf16::Borrowed(units)));
            }
        }
        return Ok(None);
    }
    let args = program.args(instr);
    if args.len() != 1 || instr.ty != SqlType::STRING {
        return Ok(None);
    }
    let child = program.instr(args[0] as usize)?;
    if !child.is_leaf() {
        return Ok(None);
    }
    let Op::Constant { at } = child.op else {
        return Ok(None);
    };
    if !is_encoding_conversion(instr.op, child.ty, SqlType::STRING) {
        return Ok(None);
    }
    let raw = read_constant_raw(program, at)?;
    match child.ty.tag() {
        tag::VARCHAR => {
            let view = View::of_value_bytes(&raw);
            if view.is_null() {
                return Ok(Some(ConstUtf16::Null));
            }
            // SAFETY: `constant` holds a `SqlType::VARCHAR` `View` pointing into `program.pool()`.
            let bytes = unsafe { view.units::<Utf8>() };
            let Ok(text) = std::str::from_utf8(bytes) else {
                // `varchar_to_string` yields NULL on invalid UTF-8.
                return Ok(Some(ConstUtf16::Null));
            };
            let mut out = AcVec::with_capacity_in(bytes.len(), allocator.clone())?;
            let mut pair = [0u16; 2];
            for ch in text.chars() {
                for &mut u in ch.encode_utf16(&mut pair) {
                    out.push(u.to_le_bytes())?;
                }
            }
            Ok(Some(ConstUtf16::Owned(out)))
        }
        tag::CHAR => {
            let code = u16::from_le_bytes([raw[0], raw[1]]);
            if code == 0 {
                return Ok(Some(ConstUtf16::Null));
            }
            let mut out = AcVec::with_capacity_in(1, allocator.clone())?;
            out.push(code.to_le_bytes())?;
            Ok(Some(ConstUtf16::Owned(out)))
        }
        _ => Ok(None),
    }
}

fn extract_const_utf8<'a>(
    program: &'a Program,
    arg: u16,
    allocator: &QdbAllocator,
) -> KernelResult<Option<ConstUtf8<'a>>> {
    let instr = program.instr(arg as usize)?;
    if instr.is_leaf() {
        if let Op::Constant { at } = instr.op {
            if instr.ty.tag() == tag::NULL {
                return Ok(Some(ConstUtf8::Null));
            }
            if instr.ty == SqlType::VARCHAR {
                let raw = read_constant_raw(program, at)?;
                let view = View::of_value_bytes(&raw);
                if view.is_null() {
                    return Ok(Some(ConstUtf8::Null));
                }
                // SAFETY: `constant` holds a `SqlType::VARCHAR` `View` pointing into `program.pool()`.
                let bytes = unsafe { view.units::<Utf8>() };
                return Ok(Some(ConstUtf8::Borrowed(bytes)));
            }
        }
        return Ok(None);
    }
    let args = program.args(instr);
    if args.len() != 1 || instr.ty != SqlType::VARCHAR {
        return Ok(None);
    }
    let child = program.instr(args[0] as usize)?;
    if !child.is_leaf() {
        return Ok(None);
    }
    let Op::Constant { at } = child.op else {
        return Ok(None);
    };
    if !is_encoding_conversion(instr.op, child.ty, SqlType::VARCHAR) {
        return Ok(None);
    }
    let raw = read_constant_raw(program, at)?;
    match child.ty.tag() {
        tag::STRING => {
            let view = View::of_value_bytes(&raw);
            if view.is_null() {
                return Ok(Some(ConstUtf8::Null));
            }
            // SAFETY: `constant` holds a `SqlType::STRING` `View` pointing into `program.pool()`.
            let units = unsafe { view.units::<Utf16>() };
            let mut out = AcVec::with_capacity_in(units.len(), allocator.clone())?;
            let mut buf = [0u8; 4];
            for decoded in char::decode_utf16(units.iter().map(|&u| u16::from_le_bytes(u))) {
                let Ok(ch) = decoded else {
                    return Ok(None);
                };
                out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes())?;
            }
            Ok(Some(ConstUtf8::Owned(out)))
        }
        tag::CHAR => {
            let code = u16::from_le_bytes([raw[0], raw[1]]);
            if code == 0 {
                return Ok(Some(ConstUtf8::Null));
            }
            let Some(ch) = char::from_u32(code as u32) else {
                return Ok(None);
            };
            let mut out = AcVec::with_capacity_in(4, allocator.clone())?;
            let mut buf = [0u8; 4];
            out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes())?;
            Ok(Some(ConstUtf8::Owned(out)))
        }
        _ => Ok(None),
    }
}

fn finish_segments_matcher(
    segments: Segments<Utf8>,
    is_by_units: bool,
    is_checked: bool,
    needs_ascii_for_folded: bool,
    allocator: &QdbAllocator,
) -> KernelResult<Option<PageTextMatcher>> {
    if segments.shape() == Shape::Never {
        return Ok(Some(PageTextMatcher::never()));
    }
    if segments.best_required_literal().is_none() {
        return Ok(None);
    }
    let is_contains_exact = segments.shape() == Shape::Contains;
    let segments = Box::try_new_in(segments, allocator.clone())?;
    Ok(Some(PageTextMatcher {
        kind: PageTextKind::Segments { segments, is_by_units, is_contains_exact },
        is_checked,
        needs_ascii_for_folded,
    }))
}

/// Extracts a page-scannable UTF-8 text matcher from conjunct instruction `instr_at` on `column`,
/// or `Ok(None)` when the conjunct is not a supported constant-pattern text predicate.
pub(crate) fn extract_page_pattern(
    program: &Program,
    instr_at: u16,
    column: u32,
    allocator: &QdbAllocator,
) -> KernelResult<Option<PageTextMatcher>> {
    let instr = program.instr(instr_at as usize)?;
    if instr.can_fail {
        return Ok(None);
    }
    let Op::Prepared(preparer) = instr.op else {
        return Ok(None);
    };
    let args = program.args(instr);
    if args.len() < 2 {
        return Ok(None);
    }
    let col_instr = program.instr(args[0] as usize)?;
    let Op::Column { index } = col_instr.op else {
        return Ok(None);
    };
    if index != column {
        return Ok(None);
    }
    let prepare = preparer.prepare;

    // 0. Fused `STRPOS(col, const) > 0` (`LT_INT(0, pos)`) and `>= 1` (`LT_INT[NEGATED](pos, 1)`).
    // Note: `fuse_strpos_positive` preserves `raw.flags` (including `NEGATED` from `>= 1`) on
    // the fused `Instr` even though `StrposPositive` evaluates the positive predicate directly.
    let strpos_cfg =
        if std::ptr::fn_addr_eq(prepare, prepare_strpos_positive::<Utf8, false> as PrepareFn) {
            Some((false, false))
        } else if std::ptr::fn_addr_eq(prepare, prepare_strpos_positive::<Utf8, true> as PrepareFn)
        {
            Some((false, true))
        } else if std::ptr::fn_addr_eq(
            prepare,
            prepare_strpos_positive::<Utf16, false> as PrepareFn,
        ) {
            Some((true, false))
        } else {
            None
        };
    if let Some((is_utf16, is_checked)) = strpos_cfg {
        let mut utf8_owned = AcVec::new_in(allocator.clone());
        let utf8_bytes: &[u8] = if is_utf16 {
            let Some(const_pat) = extract_const_utf16(program, args[1], allocator)? else {
                return Ok(None);
            };
            let Some(units) = const_pat.as_slice() else {
                return Ok(Some(PageTextMatcher::never()));
            };
            if units.is_empty() || has_unpaired_surrogate(units) {
                return Ok(None);
            }
            let is_whole = Utf8::encode(units, &mut utf8_owned)?;
            if !is_whole || utf8_owned.is_empty() {
                return Ok(None);
            }
            utf8_owned.as_slice()
        } else {
            let Some(const_pat) = extract_const_utf8(program, args[1], allocator)? else {
                return Ok(None);
            };
            let Some(bytes) = const_pat.as_slice() else {
                return Ok(Some(PageTextMatcher::never()));
            };
            if bytes.is_empty() {
                return Ok(None);
            }
            utf8_owned.extend_from_slice(bytes)?;
            utf8_owned.as_slice()
        };
        let mut builder = Builder::<Utf8>::new(false, allocator);
        builder.match_units();
        builder.cut()?;
        builder.literal(utf8_bytes)?;
        builder.cut()?;
        let segments = builder.finish()?;
        return finish_segments_matcher(segments, false, is_checked, false, allocator);
    }

    if instr.flags & flags::NEGATED != 0 {
        return Ok(None);
    }

    // 1. `LIKE` / `ILIKE` literal fast-path kernels (`prepare_literal`).
    if std::ptr::fn_addr_eq(prepare, prepare_literal::<Utf8, false> as PrepareFn)
        || std::ptr::fn_addr_eq(prepare, prepare_literal::<Utf8, true> as PrepareFn)
        || std::ptr::fn_addr_eq(prepare, prepare_literal::<Utf16, false> as PrepareFn)
    {
        let is_insensitive =
            std::ptr::fn_addr_eq(prepare, prepare_literal::<Utf8, true> as PrepareFn);
        let is_utf16 = std::ptr::fn_addr_eq(prepare, prepare_literal::<Utf16, false> as PrepareFn);
        let Some(const_pat) = extract_const_utf16(program, args[1], allocator)? else {
            return Ok(None);
        };
        let Some(pat) = const_pat.as_slice() else {
            return Ok(Some(PageTextMatcher::never()));
        };
        if pat.is_empty() {
            return Ok(Some(PageTextMatcher::never()));
        }
        if is_utf16 && has_unpaired_surrogate(pat) {
            return Ok(None);
        }
        let (segments, is_whole) = compile_literal_units::<Utf8>(pat, is_insensitive, allocator)?;
        if is_utf16 && !is_whole {
            return Ok(None);
        }
        return finish_segments_matcher(segments, false, false, false, allocator);
    }

    // 2. General `LIKE` / `ILIKE` regex-mode kernels (`prepare_like`).
    if std::ptr::fn_addr_eq(prepare, prepare_like::<Utf8, false> as PrepareFn)
        || std::ptr::fn_addr_eq(prepare, prepare_like::<Utf8, true> as PrepareFn)
        || std::ptr::fn_addr_eq(prepare, prepare_like::<Utf16, false> as PrepareFn)
        || std::ptr::fn_addr_eq(prepare, prepare_like::<Utf16, true> as PrepareFn)
    {
        let is_insensitive = std::ptr::fn_addr_eq(prepare, prepare_like::<Utf8, true> as PrepareFn)
            || std::ptr::fn_addr_eq(prepare, prepare_like::<Utf16, true> as PrepareFn);
        let is_utf16 = std::ptr::fn_addr_eq(prepare, prepare_like::<Utf16, false> as PrepareFn)
            || std::ptr::fn_addr_eq(prepare, prepare_like::<Utf16, true> as PrepareFn);
        let Some(const_pat) = extract_const_utf16(program, args[1], allocator)? else {
            return Ok(None);
        };
        let Some(pat) = const_pat.as_slice() else {
            return Ok(Some(PageTextMatcher::never()));
        };
        if pat.is_empty() {
            return Ok(Some(PageTextMatcher::never()));
        }
        if is_utf16 && has_unpaired_surrogate(pat) {
            return Ok(None);
        }
        let segments = match compile_like::<Utf8>(pat, is_insensitive, allocator) {
            Ok(s) => s,
            Err(Fault::Value(_)) => return Ok(None),
            Err(Fault::Kernel(e)) => return Err(e),
        };
        return finish_segments_matcher(segments, false, !is_utf16, false, allocator);
    }

    // 3. `STRING ILIKE` folded literal (`prepare_folded`).
    if std::ptr::fn_addr_eq(prepare, prepare_folded as PrepareFn) {
        let Some(const_pat) = extract_const_utf16(program, args[1], allocator)? else {
            return Ok(None);
        };
        let Some(pat) = const_pat.as_slice() else {
            return Ok(Some(PageTextMatcher::never()));
        };
        if pat.is_empty() {
            return Ok(Some(PageTextMatcher::never()));
        }
        if has_unpaired_surrogate(pat) {
            return Ok(None);
        }
        let (segments, is_whole) = compile_literal_units::<Utf8>(pat, true, allocator)?;
        if !is_whole {
            return Ok(None);
        }
        let lit = segments.literal().units();
        if lit.is_empty() || !lit.is_ascii() {
            return Ok(None);
        }
        // In Unicode simple lowercase (`case::lower_unit`), only U+0130 ('i') and U+212A ('k')
        // fold from non-ASCII BMP units into ASCII.
        let needs_ascii_for_folded = lit.iter().any(|&b| b == b'i' || b == b'k');
        return finish_segments_matcher(segments, false, false, needs_ascii_for_folded, allocator);
    }

    // 4. `GLOB` on `VARCHAR`.
    if std::ptr::fn_addr_eq(prepare, prepare_glob as PrepareFn) {
        let Some(const_pat) = extract_const_utf8(program, args[1], allocator)? else {
            return Ok(None);
        };
        let Some(pat) = const_pat.as_slice() else {
            return Ok(Some(PageTextMatcher::never()));
        };
        let segments = compile_glob(pat, allocator)?;
        return finish_segments_matcher(segments, true, false, false, allocator);
    }

    // 5. Fused `col LIKE '%a%' OR col LIKE '%b%' ...` (`prepare_multi_contains`).
    if std::ptr::fn_addr_eq(prepare, prepare_multi_contains as PrepareFn) {
        const PCT: Unit16 = [b'%', 0];
        let count = args.len() - 1;
        let mut needles = AcVec::with_capacity_in(count, allocator.clone())?;
        let mut encoded = AcVec::new_in(allocator.clone());
        for &pat_arg in &args[1..] {
            let Some(const_pat) = extract_const_utf16(program, pat_arg, allocator)? else {
                return Ok(None);
            };
            let Some(pat) = const_pat.as_slice() else {
                return Ok(None);
            };
            let mid = pat
                .strip_prefix(&[PCT])
                .and_then(|u| u.strip_suffix(&[PCT]))
                .unwrap_or(pat);
            encoded.clear();
            Utf8::encode(mid, &mut encoded)?;
            if encoded.is_empty() {
                return Ok(None);
            }
            let needle = Needle::<Utf8>::new::<false>(&encoded, allocator)?;
            if !needles
                .iter()
                .any(|existing: &Needle<Utf8>| existing.units() == needle.units())
            {
                needles.push(needle)?;
            }
        }
        if needles.is_empty() {
            return Ok(None);
        }
        if needles.len() == 1 {
            let mut builder = Builder::<Utf8>::new(false, allocator);
            builder.match_units();
            builder.cut()?;
            builder.literal(needles[0].units())?;
            builder.cut()?;
            let segments = builder.finish()?;
            return finish_segments_matcher(segments, false, false, false, allocator);
        }
        let mut slices = AcVec::with_capacity_in(needles.len(), allocator.clone())?;
        for needle in needles.iter() {
            slices.push(needle.units())?;
        }
        let Some(prefilter) = MultiPrefilter::new(MatchKind::LeftmostFirst, &slices) else {
            return Ok(None);
        };
        return Ok(Some(PageTextMatcher {
            kind: PageTextKind::MultiContains { prefilter, needles },
            is_checked: false,
            needs_ascii_for_folded: false,
        }));
    }

    Ok(None)
}
