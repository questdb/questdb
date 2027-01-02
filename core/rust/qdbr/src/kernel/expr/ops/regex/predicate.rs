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
use crate::kernel::expr::input::{
    load_regex_matches_prefiltered, AnchoredPrefix, AnchoredPrefixes, AnchoredSuffix, ColumnDesc,
    DictRegexCache, RegexPrefilter,
};
use crate::kernel::expr::ops::pattern::search::{Needle, SearchEncoding, SHORT};
use crate::kernel::expr::ops::regex::automaton::{Form, Goal};
use crate::kernel::expr::ops::regex::matcher::{Matcher, Regex};
use crate::kernel::expr::ops::regex::scan::ByteSet;
use crate::kernel::expr::ops::regex::syntax::{Assert, Node, NodeId, Tree};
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
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::expr::view::{Utf16, Utf8, View};
use alloc_checked::claim::Claim;
use regex_automata::util::prefilter::Prefilter as MultiPrefilter;
use regex_automata::{MatchKind, Span as RegexSpan};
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

type ExtractedPrefilter = (
    Option<AcVec<ReqChar>>,
    Option<(MultiPrefilter, usize, bool)>,
);

/// Extracts either a single required literal or, when a UTF-8 regex has a top-level alternation
/// (`a|b|c`) whose branches each require an exact non-empty literal, a Teddy multi-needle
/// prefilter (`(prefilter, min_len, is_exact)`).
fn extract_required_or_multi(
    tree: &Tree,
    is_multi_allowed: bool,
    allocator: &QdbAllocator,
) -> KernelResult<ExtractedPrefilter> {
    if tree.nodes.is_empty() {
        return Ok((None, None));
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
        return Ok((None, None));
    };
    let root_best = span_slice(&pool, root.best);
    if root_best.len() >= 2 {
        let mut out = AcVec::with_capacity_in(root_best.len(), allocator.clone())?;
        out.extend_from_slice(root_best)?;
        return Ok((Some(out), None));
    }
    if is_multi_allowed {
        // Look for a required Choice node at the root or directly inside a root Sequence.
        let unwrap_id = |mut id: u32| -> u32 {
            while let Some(node) = tree.nodes.get(id as usize) {
                match *node {
                    Node::Group { body, .. } | Node::Atomic(body) => id = body,
                    _ => break,
                }
            }
            id
        };
        let root_id = unwrap_id(tree.root);
        let mut choice_candidates: AcVec<(&[u32], bool)> = AcVec::new_in(allocator.clone());
        match tree.nodes.get(root_id as usize) {
            Some(Node::Choice(branches)) => choice_candidates.push((branches.as_slice(), true))?,
            Some(Node::Sequence(items)) => {
                for &item in items {
                    if let Some(Node::Choice(branches)) = tree.nodes.get(unwrap_id(item) as usize) {
                        choice_candidates.push((branches.as_slice(), false))?;
                    }
                }
            }
            _ => {}
        }
        let min_required = if root_best.is_empty() {
            1
        } else {
            root_best.len() + 1
        };
        let mut best_bytes: AcVec<u8> = AcVec::new_in(allocator.clone());
        let mut best_spans: AcVec<std::ops::Range<usize>> = AcVec::new_in(allocator.clone());
        let mut best_meta: Option<(usize, bool)> = None;
        let mut cand_bytes: AcVec<u8> = AcVec::new_in(allocator.clone());
        let mut cand_spans: AcVec<std::ops::Range<usize>> = AcVec::new_in(allocator.clone());
        for &(branches, is_root_choice) in choice_candidates.iter() {
            if branches.len() < 2 || branches.len() > 64 {
                continue;
            }
            cand_bytes.clear();
            cand_spans.clear();
            let mut min_len = usize::MAX;
            let mut is_ok = true;
            let mut is_all_exact = is_root_choice;
            let mut buf = [0u8; 4];
            for &branch_id in branches {
                let Some(summary) = parts.get(branch_id as usize) else {
                    is_ok = false;
                    break;
                };
                is_all_exact &= summary.is_exact;
                let lit = span_slice(&pool, summary.best);
                if lit.is_empty() {
                    is_ok = false;
                    break;
                }
                let start = cand_bytes.len();
                for &ch in lit {
                    match ch {
                        ReqChar::Exact(c) => {
                            cand_bytes.extend_from_slice(c.encode_utf8(&mut buf).as_bytes())?;
                        }
                        ReqChar::AsciiFold(_) => {
                            is_ok = false;
                            break;
                        }
                    }
                }
                let end = cand_bytes.len();
                if !is_ok || end == start {
                    is_ok = false;
                    break;
                }
                min_len = min_len.min(end - start);
                cand_spans.push(start..end)?;
            }
            if is_ok
                && min_len >= min_required
                && best_meta.is_none_or(|(best_min, _)| min_len > best_min)
            {
                std::mem::swap(&mut best_bytes, &mut cand_bytes);
                std::mem::swap(&mut best_spans, &mut cand_spans);
                best_meta = Some((min_len, is_all_exact));
            }
        }
        if let Some((min_len, is_exact)) = best_meta {
            let mut slices: AcVec<&[u8]> =
                AcVec::with_capacity_in(best_spans.len(), allocator.clone())?;
            for span in best_spans.iter() {
                slices.push(&best_bytes[span.clone()])?;
            }
            if let Some(prefilter) = MultiPrefilter::new(MatchKind::LeftmostFirst, &slices) {
                return Ok((None, Some((prefilter, min_len, is_exact))));
            }
        }
    }
    if !root_best.is_empty() {
        let mut out = AcVec::with_capacity_in(root_best.len(), allocator.clone())?;
        out.extend_from_slice(root_best)?;
        return Ok((Some(out), None));
    }
    Ok((None, None))
}

/// Converts a regex character set to an ASCII-only `[u64; 2]` bitmask and popcount when it
/// contains only ASCII characters (`<= 0x7F`) and is selective (`1..=64` bytes).
fn selective_ascii_set(ranges: &[(u32, u32)]) -> Option<([u64; 2], u32)> {
    let mut ascii = [0u64; 2];
    for &(lo, hi) in ranges {
        if hi > 0x7F {
            return None;
        }
        for code in lo..=hi {
            ascii[(code >> 6) as usize] |= 1u64 << (code & 63);
        }
    }
    let size = ascii[0].count_ones() + ascii[1].count_ones();
    (1..=64).contains(&size).then_some((ascii, size))
}

/// Extracts an ASCII character (or ASCII case-fold letter pair) from a single AST node.
fn ascii_char_of_node(tree: &Tree, id: NodeId) -> Option<(u8, u8)> {
    match &tree.nodes[id as usize] {
        &Node::Char(ch) if ch <= 0x7F => Some((ch as u8, 0)),
        &Node::Set(set_id) => {
            let ranges = &tree.sets[set_id as usize];
            match *ranges.as_slice() {
                [(a, b)] if a == b && a <= 0x7F => Some((a as u8, 0)),
                [(a, b), (c, d)]
                    if a == b
                        && c == d
                        && a <= 0x7F
                        && c <= 0x7F
                        && (a as u8).is_ascii_uppercase()
                        && c == a + 32 =>
                {
                    Some((c as u8, 0x20))
                }
                _ => None,
            }
        }
        &Node::Group { body, .. } | &Node::Atomic(body) => ascii_char_of_node(tree, body),
        _ => None,
    }
}

/// Appends one exact ASCII literal node (single char, sequence, or group) onto `dst`.
/// Returns `false` if the node is not a pure short ASCII literal or exceeds 32 bytes.
fn append_exact_ascii(tree: &Tree, id: NodeId, dst: &mut AnchoredPrefix) -> bool {
    if let Some((byte, fold)) = ascii_char_of_node(tree, id) {
        let len = dst.len as usize;
        if len >= 32 {
            return false;
        }
        dst.bytes[len] = byte;
        dst.folds[len] = fold;
        dst.len = (len + 1) as u8;
        return true;
    }
    match &tree.nodes[id as usize] {
        Node::Empty => true,
        &Node::Group { body, .. } | &Node::Atomic(body) => append_exact_ascii(tree, body, dst),
        Node::Sequence(nodes) => {
            for &child in nodes {
                if !append_exact_ascii(tree, child, dst) {
                    return false;
                }
            }
            true
        }
        _ => false,
    }
}

/// Unwraps transparent `Group` / `Atomic` wrappers around `id`.
fn unwrap_group(tree: &Tree, mut id: NodeId) -> NodeId {
    loop {
        match tree.nodes[id as usize] {
            Node::Group { body, .. } | Node::Atomic(body) => id = body,
            _ => return id,
        }
    }
}

/// Extracts start-anchored ASCII prefixes (e.g. `^https`, `^https?://www`, `^(foo|bar)baz`)
/// from a sequence that starts with `Assert::Start`.
fn extract_anchored_seq(
    tree: &Tree,
    nodes: &[NodeId],
    out: &mut [AnchoredPrefix; 8],
    count: &mut usize,
) -> Option<bool> {
    let first = unwrap_group(tree, *nodes.first()?);
    if !matches!(tree.nodes[first as usize], Node::Assert(Assert::Start)) {
        return None;
    }
    let start_count = *count;
    if start_count >= 8 {
        return None;
    }
    out[start_count] = AnchoredPrefix::default();
    *count = start_count + 1;
    let mut is_exact = true;

    let stack_extend = |slice: &[NodeId],
                        out: &mut [AnchoredPrefix; 8],
                        count: &mut usize,
                        is_exact: &mut bool| {
        for &raw_id in slice {
            let id = unwrap_group(tree, raw_id);
            if matches!(tree.nodes[id as usize], Node::Empty) {
                continue;
            }
            if matches!(tree.nodes[id as usize], Node::Assert(Assert::Start)) {
                if out[start_count..*count].iter().all(|item| item.len == 0) {
                    continue;
                }
                *is_exact = false;
                break;
            }
            if let Some((byte, fold)) = ascii_char_of_node(tree, id) {
                let mut fits = true;
                for item in &mut out[start_count..*count] {
                    if item.len as usize >= 32 {
                        fits = false;
                        break;
                    }
                }
                if !fits {
                    *is_exact = false;
                    break;
                }
                for item in &mut out[start_count..*count] {
                    let len = item.len as usize;
                    item.bytes[len] = byte;
                    item.folds[len] = fold;
                    item.len = (len + 1) as u8;
                }
                continue;
            }
            match &tree.nodes[id as usize] {
                Node::Repeat(r) if r.min == 0 && r.max == 1 => {
                    let cur = *count - start_count;
                    if start_count + cur * 2 > 8 {
                        *is_exact = false;
                        break;
                    }
                    let mut piece = AnchoredPrefix::default();
                    if !append_exact_ascii(tree, r.body, &mut piece) || piece.len == 0 {
                        *is_exact = false;
                        break;
                    }
                    let mut fits = true;
                    for item in &out[start_count..*count] {
                        if item.len as usize + piece.len as usize > 32 {
                            fits = false;
                            break;
                        }
                    }
                    if !fits {
                        *is_exact = false;
                        break;
                    }
                    for idx in 0..cur {
                        let mut copy = out[start_count + idx];
                        let base = copy.len as usize;
                        let plen = piece.len as usize;
                        copy.bytes[base..base + plen].copy_from_slice(&piece.bytes[..plen]);
                        copy.folds[base..base + plen].copy_from_slice(&piece.folds[..plen]);
                        copy.len = (base + plen) as u8;
                        out[start_count + cur + idx] = copy;
                    }
                    *count += cur;
                }
                Node::Choice(alts) if !alts.is_empty() => {
                    let cur = *count - start_count;
                    if start_count + cur * alts.len() > 8 {
                        *is_exact = false;
                        break;
                    }
                    let mut alt_pieces = [AnchoredPrefix::default(); 8];
                    let mut ok = true;
                    for (k, &alt) in alts.iter().enumerate() {
                        if !append_exact_ascii(tree, alt, &mut alt_pieces[k]) {
                            ok = false;
                            break;
                        }
                    }
                    if !ok {
                        *is_exact = false;
                        break;
                    }
                    let mut next = [AnchoredPrefix::default(); 8];
                    let mut next_len = 0usize;
                    for item in &out[start_count..*count] {
                        for piece in &alt_pieces[..alts.len()] {
                            let base = item.len as usize;
                            let plen = piece.len as usize;
                            if base + plen > 32 {
                                ok = false;
                                break;
                            }
                            let mut combined = *item;
                            combined.bytes[base..base + plen].copy_from_slice(&piece.bytes[..plen]);
                            combined.folds[base..base + plen].copy_from_slice(&piece.folds[..plen]);
                            combined.len = (base + plen) as u8;
                            next[next_len] = combined;
                            next_len += 1;
                        }
                        if !ok {
                            break;
                        }
                    }
                    if !ok {
                        *is_exact = false;
                        break;
                    }
                    out[start_count..start_count + next_len].copy_from_slice(&next[..next_len]);
                    *count = start_count + next_len;
                }
                _ => {
                    *is_exact = false;
                    break;
                }
            }
        }
    };

    stack_extend(&nodes[1..], out, count, &mut is_exact);
    Some(is_exact)
}

/// Extracts start-anchored ASCII prefixes (`^https`, `^https?://www`, `^http://|^https://`) from
/// `tree`. Returns `None` if the root is not start-anchored or produces empty prefixes.
fn extract_anchored_prefixes(tree: &Tree) -> Option<AnchoredPrefixes> {
    if tree.nodes.is_empty() {
        return None;
    }
    let root = unwrap_group(tree, tree.root);
    let mut items = [AnchoredPrefix::default(); 8];
    let mut count = 0usize;
    let is_exact = match &tree.nodes[root as usize] {
        Node::Sequence(nodes) => extract_anchored_seq(tree, nodes, &mut items, &mut count)?,
        Node::Choice(alts) if !alts.is_empty() && alts.len() <= 8 => {
            let mut all_exact = true;
            for &alt in alts {
                let alt_id = unwrap_group(tree, alt);
                let Node::Sequence(nodes) = &tree.nodes[alt_id as usize] else {
                    return None;
                };
                all_exact &= extract_anchored_seq(tree, nodes, &mut items, &mut count)?;
            }
            all_exact
        }
        _ => return None,
    };
    if count == 0 {
        return None;
    }
    let min_len = items[..count].iter().map(|p| p.len).min().unwrap_or(0);
    if min_len == 0 || (!is_exact && min_len < 2) {
        return None;
    }
    Some(AnchoredPrefixes { items, count: count as u8, min_len, is_exact })
}

/// Extracts an exact end-anchored ASCII literal suffix (`final$` or `final\z`) from `tree`.
fn extract_anchored_suffix(tree: &Tree) -> Option<AnchoredSuffix> {
    if tree.nodes.is_empty() {
        return None;
    }
    let root = unwrap_group(tree, tree.root);
    let Node::Sequence(nodes) = &tree.nodes[root as usize] else {
        return None;
    };
    if nodes.len() < 2 {
        return None;
    }
    let last = unwrap_group(tree, *nodes.last()?);
    let is_strict_end = match tree.nodes[last as usize] {
        Node::Assert(Assert::End) => true,
        Node::Assert(Assert::LineEnd { is_multiline: false, .. }) => false,
        _ => return None,
    };
    let mut prefix = AnchoredPrefix::default();
    for &node in &nodes[..nodes.len() - 1] {
        if !append_exact_ascii(tree, node, &mut prefix) {
            return None;
        }
    }
    if prefix.len == 0 {
        return None;
    }
    Some(AnchoredSuffix {
        bytes: prefix.bytes,
        folds: prefix.folds,
        len: prefix.len,
        is_strict_end,
    })
}

/// Extracts a sound required consecutive ASCII character-class run (e.g. `[0-9]{6}`) from `tree`,
/// returning `(byte_set, min_run, class_size, is_exact)`.
fn extract_class_run(
    tree: &Tree,
    allocator: &QdbAllocator,
) -> KernelResult<Option<(ByteSet, usize, u32, bool)>> {
    if tree.nodes.is_empty() {
        return Ok(None);
    }
    #[derive(Copy, Clone)]
    struct RunInfo {
        /// Exact single-set match (if this node matches 1 char of a selective ASCII set).
        single_set: Option<([u64; 2], u32)>,
        /// Best required run of >= 2 consecutive chars from a selective ASCII set inside this node.
        best: Option<([u64; 2], u32, usize)>,
        /// Non-None when this entire node is exact-equivalent (under `Goal::Test`) to a run of
        /// `len` (`2..=64`) consecutive chars from a selective ASCII set.
        exact: Option<([u64; 2], u32, usize)>,
    }
    let score =
        |(_ascii, size, len): ([u64; 2], u32, usize)| -> (usize, u32) { (len.min(16), 128 - size) };
    let pick = |cur: &mut Option<([u64; 2], u32, usize)>, cand: Option<([u64; 2], u32, usize)>| {
        if let Some(c) = cand {
            if c.2 >= 2 && cur.is_none_or(|b| score(c) > score(b)) {
                *cur = Some(c);
            }
        }
    };
    let mut infos: AcVec<RunInfo> = AcVec::with_capacity_in(tree.nodes.len(), allocator.clone())?;
    for node in &tree.nodes {
        let info = match node {
            &Node::Set(set_id) => RunInfo {
                single_set: selective_ascii_set(&tree.sets[set_id as usize]),
                best: None,
                exact: None,
            },
            &Node::Group { body, .. } | &Node::Atomic(body) => infos[body as usize],
            &Node::Ahead { body, is_negated: false }
            | &Node::Behind { body, is_negated: false, .. } => RunInfo {
                single_set: None,
                best: infos[body as usize].best,
                exact: None,
            },
            Node::Repeat(r) => {
                if r.min == 0 {
                    RunInfo { single_set: None, best: None, exact: None }
                } else {
                    let b = infos[r.body as usize];
                    let mut best = b.best;
                    let mut exact = None;
                    if r.min >= 2 {
                        if let Some((ascii, size)) = b.single_set {
                            let capped = (r.min as usize).min(64);
                            pick(&mut best, Some((ascii, size, capped)));
                            if r.min <= 64 {
                                // Under unanchored `Goal::Test`, matching `S{m,n}` (for any `n >= m`)
                                // is equivalent to having at least `m` consecutive chars in `S`.
                                exact = Some((ascii, size, r.min as usize));
                            }
                        }
                    } else if r.min == 1 && r.max == 1 {
                        exact = b.exact;
                    }
                    RunInfo {
                        single_set: (r.min == 1 && r.max == 1).then_some(b.single_set).flatten(),
                        best,
                        exact,
                    }
                }
            }
            Node::Sequence(nodes) => {
                let mut best = None;
                let mut run_set: Option<([u64; 2], u32)> = None;
                let mut run_len = 0usize;
                let mut all_same_set = !nodes.is_empty();
                let mut seq_set: Option<([u64; 2], u32)> = None;
                for &id in nodes {
                    let child = infos[id as usize];
                    pick(&mut best, child.best);
                    if let Some((ascii, size)) = child.single_set {
                        if run_set == Some((ascii, size)) {
                            run_len = run_len.saturating_add(1);
                        } else {
                            run_set = Some((ascii, size));
                            run_len = 1;
                        }
                        if run_len >= 2 {
                            pick(&mut best, Some((ascii, size, run_len.min(64))));
                        }
                        match seq_set {
                            None => seq_set = Some((ascii, size)),
                            Some(prev) if prev == (ascii, size) => {}
                            _ => all_same_set = false,
                        }
                    } else {
                        run_set = None;
                        run_len = 0;
                        all_same_set = false;
                    }
                }
                let exact = if all_same_set && (2..=64).contains(&nodes.len()) {
                    seq_set.map(|(ascii, size)| (ascii, size, nodes.len()))
                } else if nodes.len() == 1 {
                    infos[nodes[0] as usize].exact
                } else {
                    None
                };
                RunInfo { single_set: None, best, exact }
            }
            _ => RunInfo { single_set: None, best: None, exact: None },
        };
        infos.push(info)?;
    }
    let Some(root) = infos.get(tree.root as usize) else {
        return Ok(None);
    };
    if let Some((ascii, size, len)) = root.exact {
        return Ok(Some((ByteSet::new(ascii, false), len, size, true)));
    }
    Ok(root
        .best
        .map(|(ascii, size, len)| (ByteSet::new(ascii, false), len, size, false)))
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

#[allow(clippy::large_enum_variant)]
enum OwnedRegexPrefilter<E: SearchEncoding> {
    Single(Needle<E>),
    Multi {
        prefilter: MultiPrefilter,
        min_len: usize,
        is_exact: bool,
    },
    ClassRun {
        set: ByteSet,
        min_run: usize,
        is_exact: bool,
    },
    AnchoredPrefixes(AnchoredPrefixes),
    AnchoredSuffix(AnchoredSuffix),
}

impl<E: SearchEncoding> OwnedRegexPrefilter<E> {
    fn as_ref(&self) -> RegexPrefilter<'_, E> {
        match self {
            Self::Single(needle) => RegexPrefilter::Single(needle),
            Self::Multi { prefilter, min_len, is_exact } => {
                RegexPrefilter::Multi { prefilter, min_len: *min_len, is_exact: *is_exact }
            }
            Self::ClassRun { set, min_run, is_exact } => {
                RegexPrefilter::ClassRun { set, min_run: *min_run, is_exact: *is_exact }
            }
            Self::AnchoredPrefixes(ap) => RegexPrefilter::AnchoredPrefixes(ap),
            Self::AnchoredSuffix(suf) => RegexPrefilter::AnchoredSuffix(suf),
        }
    }
}

fn prepare<E: ReqNeedleEncoding, const NEGATED: bool>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault> {
    let (regex, prefilter) = match setup_text(args, 1)? {
        Some(pattern) => {
            let tree = compile(cx, pattern, cx.imm(args.len())?)?;
            let regex = Regex::new(&tree, Goal::Test, Form::Chars, cx.allocator)?;
            // Only pre-filter automaton-backed regexes so backtracking step-limit /
            // cancellation behavior on hostile patterns stays unchanged.
            let is_utf8 = E::TYPE.tag() == tag::VARCHAR;
            let prefilter =
                if regex.has_automaton() {
                    let anchored_prefixes = extract_anchored_prefixes(&tree);
                    if let Some(ap) = anchored_prefixes.filter(|ap| ap.is_exact) {
                        Some(OwnedRegexPrefilter::AnchoredPrefixes(ap))
                    } else if let Some(suf) = extract_anchored_suffix(&tree) {
                        Some(OwnedRegexPrefilter::AnchoredSuffix(suf))
                    } else if let Some(ap) = anchored_prefixes {
                        Some(OwnedRegexPrefilter::AnchoredPrefixes(ap))
                    } else {
                        let (single, multi) =
                            extract_required_or_multi(&tree, is_utf8, cx.allocator)?;
                        let class_run = extract_class_run(&tree, cx.allocator)?;
                        if let Some((set, min_run, _, true)) = class_run {
                            Some(OwnedRegexPrefilter::ClassRun { set, min_run, is_exact: true })
                        } else if let Some(chars) = single.as_ref().filter(|c| c.len() >= 2) {
                            Some(OwnedRegexPrefilter::Single(E::build_needle(
                                chars,
                                cx.allocator,
                            )?))
                        } else if let Some((set, min_run, _size, is_exact)) =
                            class_run.filter(|&(_, min_run, size, _)| min_run >= 3 && size <= 32)
                        {
                            Some(OwnedRegexPrefilter::ClassRun { set, min_run, is_exact })
                        } else if let Some(chars) = single {
                            Some(OwnedRegexPrefilter::Single(E::build_needle(
                                &chars,
                                cx.allocator,
                            )?))
                        } else if let Some((prefilter, min_len, is_exact)) = multi {
                            Some(OwnedRegexPrefilter::Multi { prefilter, min_len, is_exact })
                        } else {
                            class_run.map(|(set, min_run, _, is_exact)| {
                                OwnedRegexPrefilter::ClassRun { set, min_run, is_exact }
                            })
                        }
                    }
                } else {
                    None
                };
            (Some(regex), prefilter)
        }
        None => (None, None),
    };
    let kernel = Match::<E, NEGATED> { regex, prefilter };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

struct Match<E: SearchEncoding, const NEGATED: bool> {
    /// The pattern, or `None` when it is NULL: the result is false either way,
    /// without a look at the value.
    regex: Option<Regex>,
    /// Sound prefilter extracted from the AST for fast batch-buffer pre-filtering.
    prefilter: Option<OwnedRegexPrefilter<E>>,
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
            let prefilter = self.prefilter.as_ref();
            let tier = cx.tier;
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
                if let Some(pf) = prefilter {
                    let is_utf8 = E::TYPE.tag() == tag::VARCHAR;
                    let is_passed = match pf {
                        OwnedRegexPrefilter::Single(needle) => {
                            needle.find_tier(tier, units, 0).is_some()
                        }
                        OwnedRegexPrefilter::Multi { prefilter, min_len, is_exact } => {
                            let bytes = E::bytes(units);
                            let is_matched = bytes.len() >= *min_len
                                && prefilter
                                    .find(bytes, RegexSpan { start: 0, end: bytes.len() })
                                    .is_some();
                            if is_matched && *is_exact && view.is_ascii() {
                                return Ok(Some((!NEGATED) as u8));
                            }
                            is_matched
                        }
                        OwnedRegexPrefilter::ClassRun { set, min_run, is_exact } => {
                            let is_matched = if is_utf8 {
                                set.has_run_bytes(tier, E::bytes(units), *min_run)
                            } else {
                                let utf16 =
                                    crate::kernel::expr::view::units_of::<Utf16>(E::bytes(units));
                                set.has_run_utf16(tier, utf16, *min_run)
                            };
                            if is_matched && *is_exact && (!is_utf8 || view.is_ascii()) {
                                return Ok(Some((!NEGATED) as u8));
                            }
                            is_matched
                        }
                        OwnedRegexPrefilter::AnchoredPrefixes(ap) => {
                            let is_matched = if is_utf8 {
                                ap.matches_utf8(E::bytes(units))
                            } else {
                                let utf16 =
                                    crate::kernel::expr::view::units_of::<Utf16>(E::bytes(units));
                                ap.matches_utf16(utf16)
                            };
                            if is_matched && ap.is_exact && (!is_utf8 || view.is_ascii()) {
                                return Ok(Some((!NEGATED) as u8));
                            }
                            is_matched
                        }
                        OwnedRegexPrefilter::AnchoredSuffix(suf) => {
                            let res = if is_utf8 {
                                suf.test_utf8(E::bytes(units))
                            } else {
                                let utf16 =
                                    crate::kernel::expr::view::units_of::<Utf16>(E::bytes(units));
                                suf.test_utf16(utf16)
                            };
                            match res {
                                Some(false) => false,
                                Some(true) if !is_utf8 || view.is_ascii() => {
                                    return Ok(Some((!NEGATED) as u8));
                                }
                                Some(true) | None => true,
                            }
                        }
                    };
                    if !is_passed {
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
                let has_live_row = match cx.sel {
                    Sel::All(rows) => (0..rows).any(|row| !failures.is_failed(row)),
                    Sel::Rows(rows) => rows.iter().any(|&row| !failures.is_failed(row as usize)),
                };
                if !has_live_row {
                    out.set_scalar(0)?;
                } else {
                    let value = test(0)?;
                    out.set_scalar(value.unwrap_or(0))?;
                    if value.is_none() {
                        cx.sel
                            .try_for_each(|row| failures.fail(row, out_of_steps()))?;
                    }
                }
            } else {
                let results = out.dense::<u8>(cx.rows)?;
                cx.sel.try_for_each(|row| {
                    if failures.is_failed(row) {
                        results[row] = 0;
                        return Ok(());
                    }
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
            load_regex_matches_prefiltered::<E, NEGATED>(
                desc,
                column,
                cx,
                self.prefilter.as_ref().map(OwnedRegexPrefilter::as_ref),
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

#[cfg(test)]
mod tests {
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::errors::ErrorKind;
    use crate::kernel::expr::tests::layouts::{utf16, Column};
    use crate::kernel::expr::tests::{fixed, state_on, values, Writer};
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::simd::Tier;

    #[test]
    fn match_run_skips_already_failed_rows() {
        let tas = TestAllocatorState::new();
        let mut w = Writer::default();
        let ch = w.column(0, SqlType::CHAR);
        let num = w.call("CAST", SqlType::LONG, &[ch]);
        let txt = w.column(1, SqlType::VARCHAR);
        let combined = w.call("CONCAT", SqlType::STRING, &[num, txt]);
        let pat = w.constant(SqlType::STRING, &utf16("^[0-9]+ok$"));
        let imms = [
            SqlType::STRING.code() as i64,
            SqlType::STRING.code() as i64,
            10,
        ];
        let matched = w.instr("MATCH", 0, SqlType::BOOLEAN, &[combined, pat], &imms);
        w.root(matched);

        let mut s = state_on(&w, Tier::detect(), &tas);
        s.open().unwrap();
        let chars = [b'!' as u16, b'7' as u16, b'9' as u16];
        let texts = Column::varchar(&[
            Some(b"ok".to_vec()),
            Some(b"ok".to_vec()),
            Some(b"no".to_vec()),
        ]);
        // SAFETY: input buffers outlive `evaluate`.
        unsafe { s.evaluate(&[fixed(SqlType::CHAR, &chars), texts.desc()], 3) }.unwrap();
        assert_eq!(s.errors().len(), 1);
        assert_eq!(s.errors()[0].row, 0);
        assert_eq!(s.errors()[0].kind, ErrorKind::InconvertibleChar as u16);
        assert_eq!(values::<u8>(&s.outputs()[0], 3), vec![0, 1, 0]);
    }
}
