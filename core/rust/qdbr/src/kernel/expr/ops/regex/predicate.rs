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
use crate::kernel::expr::input::{load_regex_matches_cached, ColumnDesc, DictRegexCache};
use crate::kernel::expr::ops::pattern::search::{Needle, SearchEncoding, SHORT};
use crate::kernel::expr::ops::regex::automaton::{Form, Goal};
use crate::kernel::expr::ops::regex::matcher::{Matcher, Regex};
use crate::kernel::expr::ops::regex::syntax::{Node, Tree};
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
use alloc_checked::claim::Claim;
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
            kernel: Kernel::new(run, false),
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
    let preparer = Preparer::failing(prepare, SetupArgs::at(1));
    Ok(Some(Op::Prepared(preparer.cutting().on_column(0))))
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

/// A single character required by a regex match: exact Unicode scalar or ASCII
/// case-insensitive letter (stored lowercase).
#[derive(Copy, Clone, PartialEq, Eq)]
enum ReqChar {
    Exact(char),
    AsciiFold(u8),
}

impl Claim for ReqChar {}

const MAX_REQ_LEN: usize = 32;

#[derive(Copy, Clone, Default)]
struct ReqSpan {
    start: u32,
    len: u8,
}

#[derive(Copy, Clone, Default)]
struct ReqSummary {
    is_exact: bool,
    prefix: ReqSpan,
    suffix: ReqSpan,
    best: ReqSpan,
}

fn req_score(lit: &[ReqChar]) -> (usize, usize) {
    // Prefer literals of length >= 2 (for 2-byte SIMD filter) and longer overall.
    (lit.len().min(4), lit.len())
}

fn pick_better(best: &mut AcVec<ReqChar>, cand: &[ReqChar]) -> KernelResult<()> {
    if req_score(cand) > req_score(best) {
        best.clear();
        best.extend_from_slice(&cand[..cand.len().min(MAX_REQ_LEN)])?;
    }
    Ok(())
}

fn span_slice(pool: &[ReqChar], span: ReqSpan) -> &[ReqChar] {
    let start = span.start as usize;
    &pool[start..start + span.len as usize]
}

fn push_span(pool: &mut AcVec<ReqChar>, src: &[ReqChar]) -> KernelResult<ReqSpan> {
    let len = src.len().min(MAX_REQ_LEN);
    if len == 0 {
        return Ok(ReqSpan::default());
    }
    let Some(start) = u32::try_from(pool.len()).ok() else {
        return Ok(ReqSpan::default());
    };
    pool.extend_from_slice(&src[..len])?;
    Ok(ReqSpan { start, len: len as u8 })
}

/// Extracts a sound required literal that must appear in every text matching `tree`,
/// or `None` if no non-empty literal is guaranteed.
fn extract_required_chars(
    tree: &Tree,
    allocator: &QdbAllocator,
) -> KernelResult<Option<AcVec<ReqChar>>> {
    if tree.nodes.is_empty() {
        return Ok(None);
    }
    let mut pool: AcVec<ReqChar> = AcVec::new_in(allocator.clone());
    let mut parts: AcVec<ReqSummary> =
        AcVec::with_capacity_in(tree.nodes.len(), allocator.clone())?;
    let mut cur: AcVec<ReqChar> = AcVec::new_in(allocator.clone());
    let mut prefix: AcVec<ReqChar> = AcVec::new_in(allocator.clone());
    let mut suffix: AcVec<ReqChar> = AcVec::new_in(allocator.clone());
    let mut best: AcVec<ReqChar> = AcVec::new_in(allocator.clone());
    for node in &tree.nodes {
        let summary = match node {
            Node::Empty => ReqSummary { is_exact: true, ..Default::default() },
            &Node::Char(code) => match char::from_u32(code) {
                Some(ch) => {
                    let span = push_span(&mut pool, &[ReqChar::Exact(ch)])?;
                    ReqSummary {
                        is_exact: true,
                        prefix: span,
                        suffix: span,
                        best: span,
                    }
                }
                None => ReqSummary::default(),
            },
            &Node::Set(set_id) => {
                let ranges = &tree.sets[set_id as usize];
                let ch = match *ranges.as_slice() {
                    [(c, d)] if c == d => char::from_u32(c).map(ReqChar::Exact),
                    [(u, u2), (l, l2)]
                        if u == u2
                            && l == l2
                            && (b'A' as u32..=b'Z' as u32).contains(&u)
                            && l == u + 32 =>
                    {
                        Some(ReqChar::AsciiFold(l as u8))
                    }
                    _ => None,
                };
                match ch {
                    Some(req) => {
                        let span = push_span(&mut pool, &[req])?;
                        ReqSummary {
                            is_exact: true,
                            prefix: span,
                            suffix: span,
                            best: span,
                        }
                    }
                    None => ReqSummary::default(),
                }
            }
            &Node::Group { body, .. } | &Node::Atomic(body) => parts[body as usize],
            &Node::Ahead { body, is_negated: false }
            | &Node::Behind { body, is_negated: false, .. } => ReqSummary {
                is_exact: false,
                prefix: ReqSpan::default(),
                suffix: ReqSpan::default(),
                best: parts[body as usize].best,
            },
            Node::Sequence(nodes) => {
                cur.clear();
                prefix.clear();
                best.clear();
                let mut all_exact = true;
                for &id in nodes {
                    let p = parts[id as usize];
                    let p_prefix = span_slice(&pool, p.prefix);
                    let p_suffix = span_slice(&pool, p.suffix);
                    let p_best = span_slice(&pool, p.best);
                    if all_exact {
                        let take = MAX_REQ_LEN.saturating_sub(prefix.len());
                        prefix.extend_from_slice(&p_prefix[..p_prefix.len().min(take)])?;
                    }
                    cur.extend_from_slice(p_prefix)?;
                    pick_better(&mut best, &cur)?;
                    pick_better(&mut best, p_best)?;
                    if p.is_exact {
                        if cur.len() > MAX_REQ_LEN {
                            all_exact = false;
                            let drop = cur.len() - MAX_REQ_LEN;
                            cur.copy_within(drop.., 0);
                            cur.truncate(MAX_REQ_LEN);
                        }
                    } else {
                        all_exact = false;
                        cur.clear();
                        cur.extend_from_slice(p_suffix)?;
                        pick_better(&mut best, &cur)?;
                    }
                }
                ReqSummary {
                    is_exact: all_exact,
                    prefix: push_span(&mut pool, &prefix)?,
                    suffix: push_span(&mut pool, &cur)?,
                    best: push_span(&mut pool, &best)?,
                }
            }
            Node::Choice(nodes) => {
                if nodes.is_empty() {
                    ReqSummary::default()
                } else {
                    let first = parts[nodes[0] as usize];
                    prefix.clear();
                    suffix.clear();
                    best.clear();
                    prefix.extend_from_slice(span_slice(&pool, first.prefix))?;
                    suffix.extend_from_slice(span_slice(&pool, first.suffix))?;
                    let first_prefix = span_slice(&pool, first.prefix);
                    let mut all_exact = first.is_exact;
                    for &id in &nodes[1..] {
                        let p = parts[id as usize];
                        let p_prefix = span_slice(&pool, p.prefix);
                        let p_suffix = span_slice(&pool, p.suffix);
                        let common_pre = prefix
                            .iter()
                            .zip(p_prefix)
                            .take_while(|(a, b)| a == b)
                            .count();
                        prefix.truncate(common_pre);
                        let common_suf = suffix
                            .iter()
                            .rev()
                            .zip(p_suffix.iter().rev())
                            .take_while(|(a, b)| a == b)
                            .count();
                        let drop = suffix.len() - common_suf;
                        if drop > 0 {
                            suffix.copy_within(drop.., 0);
                            suffix.truncate(common_suf);
                        }
                        all_exact &= p.is_exact && p_prefix == first_prefix;
                    }
                    pick_better(&mut best, &prefix)?;
                    pick_better(&mut best, &suffix)?;
                    ReqSummary {
                        is_exact: all_exact,
                        prefix: push_span(&mut pool, &prefix)?,
                        suffix: push_span(&mut pool, &suffix)?,
                        best: push_span(&mut pool, &best)?,
                    }
                }
            }
            Node::Repeat(r) => {
                if r.min == 0 {
                    ReqSummary::default()
                } else {
                    let b = parts[r.body as usize];
                    if b.is_exact && b.prefix.len > 0 {
                        let b_len = b.prefix.len as usize;
                        let times = (r.min as usize).min(MAX_REQ_LEN / b_len).max(1);
                        cur.clear();
                        for _ in 0..times {
                            let take = MAX_REQ_LEN.saturating_sub(cur.len());
                            let b_prefix = span_slice(&pool, b.prefix);
                            cur.extend_from_slice(&b_prefix[..b_prefix.len().min(take)])?;
                        }
                        let is_exact = r.min == r.max
                            && (r.min as usize).checked_mul(b_len) == Some(cur.len());
                        let span = push_span(&mut pool, &cur)?;
                        ReqSummary { is_exact, prefix: span, suffix: span, best: span }
                    } else {
                        best.clear();
                        best.extend_from_slice(span_slice(&pool, b.best))?;
                        if r.min >= 2 && b.suffix.len > 0 && b.prefix.len > 0 {
                            cur.clear();
                            cur.extend_from_slice(span_slice(&pool, b.suffix))?;
                            let take = MAX_REQ_LEN.saturating_sub(cur.len());
                            let b_prefix = span_slice(&pool, b.prefix);
                            cur.extend_from_slice(&b_prefix[..b_prefix.len().min(take)])?;
                            pick_better(&mut best, &cur)?;
                        }
                        ReqSummary {
                            is_exact: false,
                            prefix: b.prefix,
                            suffix: b.suffix,
                            best: push_span(&mut pool, &best)?,
                        }
                    }
                }
            }
            _ => ReqSummary::default(),
        };
        parts.push(summary)?;
    }
    let Some(root) = parts.get(tree.root as usize) else {
        return Ok(None);
    };
    let root_best = span_slice(&pool, root.best);
    if root_best.is_empty() {
        return Ok(None);
    }
    let mut out = AcVec::with_capacity_in(root_best.len(), allocator.clone())?;
    out.extend_from_slice(root_best)?;
    Ok(Some(out))
}

/// Encodes `ReqChar` sequence into a `Needle<E>` (UTF-8 or UTF-16).
trait ReqNeedleEncoding: SubjectEncoding + SearchEncoding {
    fn build_needle(chars: &[ReqChar], allocator: &QdbAllocator) -> KernelResult<Needle<Self>>;
}

impl ReqNeedleEncoding for Utf8 {
    fn build_needle(chars: &[ReqChar], allocator: &QdbAllocator) -> KernelResult<Needle<Self>> {
        let mut units = AcVec::new_in(allocator.clone());
        let mut folds = AcVec::new_in(allocator.clone());
        let mut buf = [0u8; 4];
        for &c in chars {
            match c {
                ReqChar::Exact(ch) => {
                    let encoded = ch.encode_utf8(&mut buf).as_bytes();
                    if units.len() + encoded.len() > SHORT {
                        break;
                    }
                    for &b in encoded {
                        units.push(b)?;
                        folds.push(0)?;
                    }
                }
                ReqChar::AsciiFold(b) => {
                    if units.len() + 1 > SHORT {
                        break;
                    }
                    units.push(b)?;
                    folds.push(0x20)?;
                }
            }
        }
        Needle::from_units_and_folds(&units, folds, allocator)
    }
}

impl ReqNeedleEncoding for Utf16 {
    fn build_needle(chars: &[ReqChar], allocator: &QdbAllocator) -> KernelResult<Needle<Self>> {
        let mut units = AcVec::new_in(allocator.clone());
        let mut folds = AcVec::new_in(allocator.clone());
        let mut buf = [0u16; 2];
        for &c in chars {
            match c {
                ReqChar::Exact(ch) => {
                    let encoded = ch.encode_utf16(&mut buf);
                    if units.len() + encoded.len() > SHORT {
                        break;
                    }
                    for &u in encoded.iter() {
                        units.push(u.to_le_bytes())?;
                        folds.push([0, 0])?;
                    }
                }
                ReqChar::AsciiFold(b) => {
                    if units.len() + 1 > SHORT {
                        break;
                    }
                    units.push([b, 0])?;
                    folds.push([0x20, 0])?;
                }
            }
        }
        Needle::from_units_and_folds(&units, folds, allocator)
    }
}

fn prepare<E: ReqNeedleEncoding, const NEGATED: bool>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault> {
    let (regex, required) = match setup_text(args, 1)? {
        Some(pattern) => {
            let tree = compile(cx, pattern, cx.imm(args.len())?)?;
            let regex = Regex::new(&tree, Goal::Test, Form::Chars, cx.allocator)?;
            // Only pre-filter automaton-backed regexes so backtracking step-limit /
            // cancellation behavior on hostile patterns stays unchanged.
            let required = if regex.has_automaton() {
                match extract_required_chars(&tree, cx.allocator)? {
                    Some(chars) => Some(E::build_needle(&chars, cx.allocator)?),
                    None => None,
                }
            } else {
                None
            };
            (Some(regex), required)
        }
        None => (None, None),
    };
    let kernel = Match::<E, NEGATED> { regex, required };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

struct Match<E: SearchEncoding, const NEGATED: bool> {
    /// The pattern, or `None` when it is NULL: the result is false either way,
    /// without a look at the value.
    regex: Option<Regex>,
    /// Required literal extracted from the AST for fast batch-buffer pre-filtering.
    required: Option<Needle<E>>,
}

struct MatchScratch {
    matcher: Option<Matcher>,
    dict: DictRegexCache,
}

impl<E: ReqNeedleEncoding, const NEGATED: bool> PreparedKernel for Match<E, NEGATED> {
    type Scratch = MatchScratch;

    fn reads_operands(&self) -> bool {
        self.regex.is_some()
    }

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<MatchScratch> {
        Ok(MatchScratch {
            matcher: self.regex.as_ref().map(Matcher::new),
            dict: DictRegexCache::new(allocator.clone()),
        })
    }

    fn open(
        &self,
        scratch: &mut MatchScratch,
        _services: &crate::kernel::expr::services::Services,
    ) -> KernelResult<()> {
        scratch.dict.clear();
        Ok(())
    }

    fn renew(&self, scratch: &mut MatchScratch, excess: &mut crate::kernel::lists::Excess) -> bool {
        if let Some(matcher) = &mut scratch.matcher {
            matcher.renew(excess);
        }
        scratch.dict.renew(excess);
        !excess.takes(size_of::<MatchScratch>())
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        scratch: &mut MatchScratch,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let (Some(regex), Some(matcher)) = (&self.regex, &mut scratch.matcher) else {
            return out.set_scalar(0u8);
        };
        matcher.begin(regex, cx.tier);
        let result = (|| -> KernelResult<()> {
            let values = args.get(0)?;
            let views = values.per_row::<View>(cx.rows)?;
            let required = self.required.as_ref();
            // the result, or `None` without the steps for it
            let mut test = |row: usize| -> KernelResult<Option<u8>> {
                matcher.begin_row(row)?;
                let view = views.at(row);
                if view.is_null() {
                    return Ok(Some(NEGATED as u8));
                }
                // SAFETY: the row is selected, and the program converted the
                // operand to the encoding.
                let units = unsafe { view.units::<E>() };
                if let Some(needle) = required {
                    if needle.find(units, 0).is_none() {
                        return Ok(Some(NEGATED as u8));
                    }
                }
                let subject = E::subject(units, view.is_ascii());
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
            Ok(())
        })();
        let end = matcher.end(&cx.services);
        match result {
            Ok(()) => end,
            Err(err) => {
                if err.cuts(cx.rows).is_some() {
                    end?;
                }
                Err(err)
            }
        }
    }

    unsafe fn run_on(
        &self,
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        scratch: &mut MatchScratch,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let (Some(regex), Some(matcher)) = (&self.regex, &mut scratch.matcher) else {
            return out.set_scalar(0u8);
        };
        matcher.begin(regex, cx.tier);
        // SAFETY: forwarded to the caller.
        let result = unsafe {
            load_regex_matches_cached::<E, NEGATED>(
                desc,
                column,
                cx,
                self.required.as_ref(),
                Some(&mut scratch.dict),
                out,
                |row, units, is_ascii| {
                    matcher.begin_row(row)?;
                    let subject = E::subject(units, is_ascii);
                    Ok(matcher.test(regex, subject)?.ok())
                },
                out_of_steps,
            )
        };
        let end = matcher.end(&cx.services);
        match result {
            Ok(()) => end,
            Err(err) => {
                if err.cuts(cx.rows).is_some() {
                    end?;
                }
                Err(err)
            }
        }
    }
}
