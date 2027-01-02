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

//! REGEXP_REPLACE.
//!
//! Java has two kernels. The general one writes a STRING, as
//! `Matcher.replaceAll` does. With a constant pattern from `^` to `$` and a
//! constant replacement that is a group, it takes the group out of the value
//! instead. Of a VARCHAR it then reads the bytes as characters when it takes
//! the pattern to care about ASCII alone, and the result is a VARCHAR.

use alloc_checked::claim::Claim;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::regex::automaton::{Form, Goal};
use crate::kernel::expr::ops::regex::matcher::{
    Group, Matcher, Matches, Regex, Source, Subject, Taker,
};
use crate::kernel::expr::ops::regex::syntax::Tree;
use crate::kernel::expr::ops::regex::{
    compile, out_of_steps, own_encoding, setup_text, SubjectEncoding, Unit16,
};
use crate::kernel::expr::ops::text::convert::to_utf16;
use crate::kernel::expr::ops::text::kernels::{compute, compute_on, RowView};
use crate::kernel::expr::ops::text::utf;
use crate::kernel::expr::ops::text::{is_constant, is_null_constant, text_arg};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::prepared::{
    PrepareFn, Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx,
};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{declared_type, Args, Conversion, Cx, Op, Scope};
use crate::kernel::expr::types::{null_bytes, tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Vector};
use crate::kernel::expr::view::{copy_bytes, Encoding, Utf16, Utf8, View};
use crate::kernel::simd::Simd as Isa;
use std::marker::PhantomData;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

/// The immediates after the types of the arguments: the length the result may
/// have before a match, and the positions of the call, the pattern and the
/// replacement in the query.
const MAX_LENGTH: usize = 3;
const CALL_POSITION: usize = 4;
const PATTERN_POSITION: usize = 5;
const REPLACEMENT_POSITION: usize = 6;

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.name != "REGEXP_REPLACE"
        || raw.args.len() != 3
        || cx.arg(raw, 1)?.scope == Scope::Row
        || cx.arg(raw, 2)?.scope == Scope::Row
    {
        return Ok(None);
    }
    let is_fixed = declared_type(raw, 0)?.tag() == tag::VARCHAR
        && is_constant(raw, cx, 1)?
        && is_constant(raw, cx, 2)?;
    let (ty, prepare): (_, PrepareFn) = if is_fixed {
        if is_null_constant(raw, cx, 1)? || is_null_constant(raw, cx, 2)? {
            return null_bytes(raw.ty).map(|value| cx.fixed(value)).transpose();
        }
        match raw.ty.tag() {
            tag::VARCHAR => (SqlType::VARCHAR, prepare_bytes),
            tag::STRING => match own_encoding(cx.arg_type(raw, 0)?) {
                SqlType::VARCHAR => (SqlType::VARCHAR, prepare_fixed::<Utf8>),
                ty => (ty, prepare_fixed::<Utf16>),
            },
            _ => return Ok(None),
        }
    } else {
        match own_encoding(cx.arg_type(raw, 0)?) {
            _ if raw.ty.tag() != tag::STRING => return Ok(None),
            SqlType::VARCHAR => (SqlType::VARCHAR, prepare::<Utf8>),
            ty => (ty, prepare::<Utf16>),
        }
    };
    if !text_arg(raw, cx, 0, ty, conversions)?
        || !text_arg(raw, cx, 1, SqlType::STRING, conversions)?
        || !text_arg(raw, cx, 2, SqlType::STRING, conversions)?
    {
        return Ok(None);
    }
    let preparer = Preparer::failing(prepare, SetupArgs::at(1).and(SetupArgs::at(2)));
    Ok(Some(Op::Prepared(preparer.cutting())))
}

/// `RegexpReplaceVarcharFunctionFactory.replacementGroup`: the group that
/// replaces the whole value, if `pattern` and `replacement` ask for that.
fn replacement_group(pattern: &[Unit16], replacement: &[Unit16]) -> Option<u32> {
    let is_whole = pattern.len() > 2
        && pattern.first() == Some(&[b'^', 0])
        && pattern.last() == Some(&[b'$', 0]);
    match replacement {
        [[b'$', 0], number @ ..] if is_whole => parse_group(number),
        _ => None,
    }
}

/// `Numbers.parseInt`, of a number that is not negative.
fn parse_group(number: &[Unit16]) -> Option<u32> {
    let (is_negative, digits) = match number {
        [[b'-', 0], digits @ ..] => (true, digits),
        [[b'+', 0], digits @ ..] => (false, digits),
        digits => (false, digits),
    };
    let mut value = 0i32;
    let mut has_digit = false;
    for &unit in digits {
        match unit {
            [b'_', 0] if has_digit => has_digit = false,
            [digit @ b'0'..=b'9', 0] => {
                value = value.checked_mul(10)?.checked_add((digit - b'0') as i32)?;
                has_digit = true;
            }
            _ => return None,
        }
    }
    (has_digit && (!is_negative || value == 0)).then_some(value as u32)
}

fn prepare_bytes(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let (pattern, replacement) = (setup_text(args, 1)?, setup_text(args, 2)?);
    let (Some(pattern), Some(replacement)) = (pattern, replacement) else {
        return Err(KernelError::invalid("a NULL where a constant was not").into());
    };
    let Some(group) = replacement_group(pattern, replacement) else {
        return Err(KernelError::invalid("a VARCHAR for a replacement that is no group").into());
    };
    let (regex, group) = compile_group(cx, pattern, group, Form::Bytes)?;
    Ok(Prepared::new(TakeBytes { regex, group }, cx.allocator)?)
}

/// Prepares a call with a constant pattern and a constant replacement.
fn prepare_fixed<E: SubjectEncoding>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    if let (Some(pattern), Some(replacement)) = (setup_text(args, 1)?, setup_text(args, 2)?) {
        if let Some(group) = replacement_group(pattern, replacement) {
            let (regex, group) = compile_group(cx, pattern, group, Form::Chars)?;
            let kernel = Take::<E> { regex, group, encoding: PhantomData };
            return Ok(Prepared::new(kernel, cx.allocator)?);
        }
    }
    prepare::<E>(cx, args)
}

fn compile_group(
    cx: &SetupCx,
    pattern: &[Unit16],
    index: u32,
    form: Form,
) -> Result<(Regex, Group), Fault> {
    let tree = compile(cx, pattern, cx.imm(PATTERN_POSITION)?)?;
    if index > tree.group_count {
        let args = [cx.imm(REPLACEMENT_POSITION)?, index as i64];
        return Err(RowError::new(ErrorKind::RegexGroup, args).into());
    }
    let groups: &[u32] = if index == 0 { &[] } else { &[index] };
    let regex = Regex::new(&tree, Goal::Find(groups), form, cx.allocator)?;
    Ok((regex, Group { index, place: groups.len() as u32 }))
}

fn prepare<E: SubjectEncoding>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let replacement = setup_text(args, 2)?;
    let mut state = None;
    // Java compiles the pattern also for a NULL replacement
    if let Some(pattern) = setup_text(args, 1)? {
        let tree = compile(cx, pattern, cx.imm(PATTERN_POSITION)?)?;
        if let Some(replacement) = replacement {
            let mut groups = Vec::new();
            let template = template(replacement, &tree, &mut groups, cx.allocator)?;
            let mut regex = Regex::new(&tree, Goal::Find(&groups), Form::Chars, cx.allocator)?;
            if template.utf8.is_none() {
                // the result is no UTF-8, so its parts cannot be either
                regex.read_units();
            }
            state = Some((regex, template));
        }
    }
    let kernel = Replace::<E> {
        state,
        max_length: cx.imm(MAX_LENGTH)? as usize,
        position: cx.imm(CALL_POSITION)?,
        encoding: PhantomData,
    };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

/// What the replacement of a match consists of.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Piece {
    /// The next of the [`Literals`].
    Literal,
    Group(Group),
}

/// The literals of a replacement in one encoding.
struct Literals<U: 'static> {
    /// The literals, and units after them so that [`Output::push`] copies a short
    /// one at once.
    text: AcVec<U>,
    /// Where each ends in the text, and the next starts.
    ends: AcVec<usize>,
}

impl<U: Unit> Literals<U> {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            text: AcVec::new_in(allocator.clone()),
            ends: AcVec::new_in(allocator.clone()),
        }
    }

    fn pad(&mut self) -> KernelResult<()> {
        Ok(self.text.resize(self.text.len() + U::SHORT, U::default())?)
    }
}

/// A replacement, or the message of the exception that Java throws for it at
/// the first match.
struct Template {
    pieces: AcVec<Piece>,
    utf16: Literals<Unit16>,
    /// `None` when a literal has a surrogate without its other half.
    utf8: Option<Literals<u8>>,
    error: Option<AcVec<Unit16>>,
}

/// `Matcher.appendExpandedReplacement`: compiles `replacement`, and adds the
/// groups it has to `groups`, in order.
fn template(
    replacement: &[Unit16],
    tree: &Tree,
    groups: &mut Vec<u32>,
    allocator: &QdbAllocator,
) -> KernelResult<Template> {
    let mut template = Template {
        pieces: AcVec::new_in(allocator.clone()),
        utf16: Literals::new(allocator),
        utf8: Some(Literals::new(allocator)),
        error: None,
    };
    let mut references = Vec::new();
    if let Err(message) = read_pieces(replacement, tree, &mut template, &mut references)? {
        let mut error = AcVec::new_in(allocator.clone());
        error.extend(message.encode_utf16().map(u16::to_le_bytes))?;
        template.error = Some(error);
        template.pieces.clear();
        return Ok(template);
    }
    references.retain(|&group| group != 0);
    references.sort_unstable();
    references.dedup();
    for piece in template.pieces.iter_mut() {
        if let Piece::Group(Group { index, place }) = piece {
            *place =
                references.partition_point(|group| *group < *index) as u32 + (*index != 0) as u32;
        }
    }
    *groups = references;
    template.utf8 = encode(&template.utf16, allocator)?;
    template.utf16.pad()?;
    Ok(template)
}

/// `literals` in UTF-8, unless one has a surrogate without its other half.
fn encode(
    literals: &Literals<Unit16>,
    allocator: &QdbAllocator,
) -> KernelResult<Option<Literals<u8>>> {
    let mut encoded = Literals::new(allocator);
    let mut start = 0;
    for &end in literals.ends.iter() {
        let units = literals.text[start..end].iter();
        for c in char::decode_utf16(units.map(|&unit| u16::from_le_bytes(unit))) {
            let Ok(c) = c else {
                return Ok(None);
            };
            encoded
                .text
                .extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes())?;
        }
        encoded.ends.push(encoded.text.len())?;
        start = end;
    }
    encoded.pad()?;
    Ok(Some(encoded))
}

/// Reads the pieces of `replacement`, or the message of its error.
fn read_pieces(
    replacement: &[Unit16],
    tree: &Tree,
    template: &mut Template,
    references: &mut Vec<u32>,
) -> KernelResult<Result<(), String>> {
    let ascii = |at: usize| match replacement.get(at) {
        Some(&[byte, 0]) if byte < 0x80 => byte as char,
        // no character with a meaning
        _ => '\0',
    };
    let error = |message: &str| Ok(Err(message.to_string()));
    let mut at = 0;
    while at < replacement.len() {
        let c = ascii(at);
        if c != '$' {
            at += (c == '\\') as usize;
            let Some(&unit) = replacement.get(at) else {
                return error("character to be escaped is missing");
            };
            at += 1;
            let Literals { text, ends } = &mut template.utf16;
            text.push(unit)?;
            match (template.pieces.last(), ends.last_mut()) {
                (Some(Piece::Literal), Some(end)) => *end = text.len(),
                _ => {
                    template.pieces.push(Piece::Literal)?;
                    ends.push(text.len())?;
                }
            }
            continue;
        }
        at += 1;
        if at == replacement.len() {
            return error("Illegal group reference: group index is missing");
        }
        let index = if ascii(at) == '{' {
            let start = at + 1;
            let len = (start..)
                .take_while(|&at| ascii(at).is_ascii_alphanumeric())
                .count();
            let name: String = (start..start + len).map(ascii).collect();
            at = start + len;
            if name.is_empty() {
                return error("named capturing group has 0 length name");
            }
            if ascii(at) != '}' {
                return error("named capturing group is missing trailing '}'");
            }
            at += 1;
            if name.starts_with(|c: char| c.is_ascii_digit()) {
                return Ok(Err(format!(
                    "capturing group name {{{name}}} starts with digit character"
                )));
            }
            match tree.names.iter().find(|(known, _)| *known == name) {
                Some(&(_, index)) => index,
                None => return Ok(Err(format!("No group with name {{{name}}}"))),
            }
        } else {
            let Some(mut index) = ascii(at).to_digit(10) else {
                return error("Illegal group reference");
            };
            at += 1;
            // the longest number that is a group
            while let Some(digit) = ascii(at).to_digit(10) {
                let longer = index * 10 + digit;
                if longer > tree.group_count {
                    break;
                }
                index = longer;
                at += 1;
            }
            if index > tree.group_count {
                return Ok(Err(format!("No group {index}")));
            }
            index
        };
        references.push(index);
        template
            .pieces
            .push(Piece::Group(Group { index, place: 0 }))?;
    }
    Ok(Ok(()))
}

/// The view of `units`, which the arena has yet to hold.
fn store(units: &[Unit16], arena: &mut Arena) -> KernelResult<View> {
    let bytes = arena.store(units.as_flattened(), align_of::<u16>())?;
    View::text::<Utf16>(bytes.as_chunks().0, Utf16::is_ascii(units))
}

/// The units of a text that a match has places in.
trait Unit: Claim + Copy + Default + 'static {
    /// The units of 16 bytes.
    const SHORT: usize = 16 / size_of::<Self>();

    /// Copies `from` into `to`, which is as long.
    fn copy(from: &[Self], to: &mut [Self]);

    /// The length of `text` in UTF-16 is greater than `length`.
    fn is_longer(text: &[Self], length: usize) -> bool;
}

impl Unit for u8 {
    #[inline(always)]
    fn copy(from: &[u8], to: &mut [u8]) {
        copy_bytes(from, to);
    }

    #[inline(always)]
    fn is_longer(text: &[u8], length: usize) -> bool {
        text.len() > length && utf::utf16_len(text) > length
    }
}

impl Unit for Unit16 {
    #[inline(always)]
    fn copy(from: &[Unit16], to: &mut [Unit16]) {
        copy_bytes(from.as_flattened(), to.as_flattened_mut());
    }

    #[inline(always)]
    fn is_longer(text: &[Unit16], length: usize) -> bool {
        text.len() > length
    }
}

/// The view of `text`, UTF-8, as a STRING, or NULL when it is no UTF-8.
fn decoded(text: &[u8], is_ascii: bool, arena: &mut Arena) -> KernelResult<View> {
    Ok(to_utf16(text, is_ascii || text.is_ascii(), arena)?.unwrap_or(View::NULL))
}

/// A text that grows by short parts.
struct Output<U: 'static> {
    /// The text, and room for more.
    units: AcVec<U>,
    len: usize,
}

impl<U: Unit> Output<U> {
    fn new(allocator: &QdbAllocator) -> Self {
        Self { units: AcVec::new_in(allocator.clone()), len: 0 }
    }

    #[inline(always)]
    fn get(&self) -> &[U] {
        &self.units[..self.len]
    }

    /// Appends `text[start..end]`.
    #[inline(always)]
    fn push(&mut self, text: &[U], start: usize, end: usize) -> KernelResult<()> {
        let (at, len) = (self.len, end - start);
        if at + len + U::SHORT > self.units.len() {
            self.grow(at + len + U::SHORT)?;
        }
        match text.get(start..start + U::SHORT) {
            // one copy of a fixed size, whatever the length: no branch on it
            Some(short) if len <= U::SHORT => {
                self.units[at..at + U::SHORT].copy_from_slice(short);
            }
            _ => U::copy(&text[start..end], &mut self.units[at..at + len]),
        }
        self.len += len;
        Ok(())
    }

    #[cold]
    fn grow(&mut self, len: usize) -> KernelResult<()> {
        const MIN_LEN: usize = 256;
        let len = len.max(self.units.len() * 2).max(MIN_LEN);
        Ok(self.units.resize(len, U::default())?)
    }
}

/// `RegexpReplaceStrFunctionFactory.Replacement`.
struct Replace<E> {
    /// The pattern and the replacement, unless one is NULL.
    state: Option<(Regex, Template)>,
    max_length: usize,
    position: i64,
    encoding: PhantomData<fn() -> E>,
}

/// A text with its matches replaced.
enum Replaced<'a, U> {
    /// The text itself, which has no match.
    Same,
    /// A part of the text.
    Part(&'a [U]),
    /// What [`Replace::expand`] wrote.
    New,
}

impl<E> Replace<E> {
    /// Replaces the matches of `text`, and writes the result into `out` unless
    /// it is a part of the text.
    #[inline(always)]
    fn expand<'a, U: Unit>(
        &self,
        template: &Template,
        literals: &Literals<U>,
        matches: &mut Matches,
        text: &'a [U],
        out: &mut Output<U>,
    ) -> Result<Replaced<'a, U>, Fault> {
        out.len = 0;
        let mut done = 0;
        let mut is_last = false;
        while !is_last {
            if !matches.next()?.map_err(|_| out_of_steps())? {
                if done == 0 && out.len == 0 {
                    return Ok(Replaced::Same);
                }
                break;
            }
            if U::is_longer(out.get(), self.max_length) {
                let args = [self.max_length as i64];
                return Err(RowError::new(ErrorKind::ReplaceLength, args).into());
            }
            if let Some(error) = &template.error {
                let failed = RowError::new(ErrorKind::ReplaceFailed, [self.position]);
                return Err(failed.with_data(error.as_flattened()).into());
            }
            let (start, end) = matches.whole();
            is_last = matches.is_last(end, text.len());
            if let (true, true, &[Piece::Group(group)]) =
                (is_last, end - start == text.len(), &*template.pieces)
            {
                let (start, end) = matches.span(group).unwrap_or_default();
                return Ok(Replaced::Part(&text[start..end]));
            }
            out.push(text, done, start)?;
            done = end;
            let (mut literal, mut ends) = (0, literals.ends.iter());
            for piece in template.pieces.iter() {
                match *piece {
                    Piece::Literal => {
                        let end = ends.next().copied().unwrap_or(literal);
                        out.push(&literals.text, literal, end)?;
                        literal = end;
                    }
                    Piece::Group(group) => {
                        if let Some((start, end)) = matches.span(group) {
                            out.push(text, start, end)?;
                        }
                    }
                }
            }
        }
        out.push(text, done, text.len())?;
        Ok(Replaced::New)
    }
}

/// What a state writes for [`Replace`].
struct Scratch {
    matcher: Matcher,
    /// The result of a row, in the encoding the matcher reads.
    utf8: Output<u8>,
    utf16: Output<Unit16>,
}

impl Scratch {
    fn new(regex: &Regex, allocator: &QdbAllocator) -> Self {
        Self {
            matcher: Matcher::new(regex),
            utf8: Output::new(allocator),
            utf16: Output::new(allocator),
        }
    }
}

impl<E: SubjectEncoding> PreparedKernel for Replace<E> {
    type Scratch = Option<Scratch>;

    fn reads_operands(&self) -> bool {
        self.state.is_some()
    }

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<Option<Scratch>> {
        let state = self.state.as_ref();
        Ok(state.map(|(regex, _)| Scratch::new(regex, allocator)))
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        scratch: &mut Option<Scratch>,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let (Some((regex, template)), Some(scratch)) = (&self.state, scratch) else {
            return out.set_scalar(View::NULL);
        };
        let Scratch { matcher, utf8, utf16 } = scratch;
        map_views(cx, args, regex, matcher, out, |view, matcher, arena| {
            // SAFETY: the row is selected, and the program converted the value to
            // the encoding.
            let subject = E::subject(unsafe { view.units::<E>() }, view.is_ascii());
            let Some(mut matches) = matcher.open(regex, subject)? else {
                return Ok(View::NULL);
            };
            match (matches.source(), &template.utf8) {
                (Source::Bytes(text), Some(literals)) => {
                    match self.expand(template, literals, &mut matches, text, utf8) {
                        Ok(Replaced::Same) if E::TYPE == SqlType::STRING => Ok(view),
                        Ok(Replaced::Same) => Ok(decoded(text, view.is_ascii(), arena)?),
                        // Java reads the text before it matches
                        _ if !subject.is_text() => Ok(View::NULL),
                        Ok(Replaced::Part(part)) => Ok(decoded(part, view.is_ascii(), arena)?),
                        Ok(Replaced::New) => Ok(decoded(utf8.get(), false, arena)?),
                        Err(error) => Err(error),
                    }
                }
                (Source::Units(text), _) => {
                    let literals = &template.utf16;
                    match self.expand(template, literals, &mut matches, text, utf16)? {
                        Replaced::Same if E::TYPE == SqlType::STRING => Ok(view),
                        Replaced::Same => Ok(store(text, arena)?),
                        // the text is the value itself
                        Replaced::Part(part) if E::TYPE == SqlType::STRING => {
                            Ok(View::text::<Utf16>(part, Utf16::is_ascii(part))?)
                        }
                        Replaced::Part(part) => Ok(store(part, arena)?),
                        Replaced::New => Ok(store(utf16.get(), arena)?),
                    }
                }
                (Source::Bytes(_), None) => {
                    Err(KernelError::invalid("an automaton without a replacement").into())
                }
            }
        })
    }
}

/// The group of a value that the pattern matches whole, or the value.
struct Take<E> {
    regex: Regex,
    group: Group,
    encoding: PhantomData<fn() -> E>,
}

/// The part of the text that `group` has in the first match, empty when the
/// group did not match, or `None` without a match.
fn take(matches: &mut Matches, group: Group) -> Result<Option<(usize, usize)>, Fault> {
    let is_match = matches.next()?.map_err(|_| out_of_steps())?;
    Ok(is_match.then(|| matches.span(group).unwrap_or_default()))
}

impl<E: SubjectEncoding> PreparedKernel for Take<E> {
    type Scratch = Matcher;

    fn scratch(&self, _: &QdbAllocator) -> KernelResult<Matcher> {
        Ok(Matcher::new(&self.regex))
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        matcher: &mut Matcher,
        out: &mut Vector,
    ) -> KernelResult<()> {
        map_views(
            cx,
            args,
            &self.regex,
            matcher,
            out,
            |view, matcher, arena| {
                // SAFETY: the row is selected, and the program converted the value to
                // the encoding.
                let text = unsafe { view.units::<E>() };
                let subject = E::subject(text, view.is_ascii());
                if !subject.is_text() {
                    return Ok(View::NULL);
                }
                let Some(mut matches) = matcher.open(&self.regex, subject)? else {
                    return Ok(View::NULL);
                };
                let taken = take(&mut matches, self.group)?;
                let source = matches.source();
                let (start, end) = match (taken, source) {
                    (Some(span), _) => span,
                    (None, _) if E::TYPE == SqlType::STRING => return Ok(view),
                    (None, Source::Units(text)) => (0, text.len()),
                    (None, Source::Bytes(text)) => (0, text.len()),
                };
                Ok(match source {
                    Source::Units(text) => store(&text[start..end], arena)?,
                    Source::Bytes(text) => decoded(&text[start..end], view.is_ascii(), arena)?,
                })
            },
        )
    }
}

/// [`Take`] of a VARCHAR whose bytes are characters.
struct TakeBytes {
    regex: Regex,
    group: Group,
}

impl PreparedKernel for TakeBytes {
    type Scratch = Matcher;

    fn scratch(&self, _: &QdbAllocator) -> KernelResult<Matcher> {
        Ok(Matcher::new(&self.regex))
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        matcher: &mut Matcher,
        out: &mut Vector,
    ) -> KernelResult<()> {
        if let Some(taker) = matcher.taker(&self.regex, self.group)? {
            let values = args.get(0)?;
            let views = values.per_row::<View>(cx.rows)?;
            let result = compute_on(cx, values.is_scalar(), out, TakeDirect { views, taker });
            return end_piece(cx, matcher, result);
        }
        map_views(cx, args, &self.regex, matcher, out, |view, matcher, _| {
            // SAFETY: the row is selected, and the program converted the value to
            // the encoding.
            let text = unsafe { view.units::<Utf8>() };
            let Some(mut matches) = matcher.open(&self.regex, Subject::Bytes(text))? else {
                return Ok(View::NULL);
            };
            Ok(match take(&mut matches, self.group)? {
                Some((start, end)) => View::text::<Utf8>(&text[start..end], view.is_ascii())?,
                None => view,
            })
        })
    }
}

/// The rows of [`TakeBytes`] with a pattern that needs no stack.
struct TakeDirect<'a> {
    views: PerRow<'a, View>,
    taker: Taker<'a>,
}

impl RowView for TakeDirect<'_> {
    #[inline(always)]
    fn view<S: Isa>(&mut self, simd: S, row: usize, _: &mut Arena) -> Result<View, Fault> {
        self.taker.begin_row(row)?;
        let view = self.views.at(row);
        if view.is_null() {
            return Ok(View::NULL);
        }
        // SAFETY: the row is selected, and the program converted the value to the encoding.
        let text = unsafe { view.units::<Utf8>() };
        Ok(match self.taker.take(simd, text) {
            Some((start, end)) => View::text::<Utf8>(&text[start..end], view.is_ascii())?,
            None => view,
        })
    }
}

/// Computes a view for each selected row from that of the value, which is not
/// NULL.
fn map_views(
    cx: &mut Cx,
    args: &Args,
    regex: &Regex,
    matcher: &mut Matcher,
    out: &mut Vector,
    mut f: impl FnMut(View, &mut Matcher, &mut Arena) -> Result<View, Fault>,
) -> KernelResult<()> {
    matcher.begin(regex, cx.tier);
    let result = (|| -> KernelResult<()> {
        let values = args.get(0)?;
        let views = values.per_row::<View>(cx.rows)?;
        compute(
            cx,
            values.is_scalar(),
            out,
            #[inline(always)]
            |row, arena| {
                matcher.begin_row(row)?;
                let view = views.at(row);
                if view.is_null() {
                    return Ok(View::NULL);
                }
                match f(view, matcher, arena) {
                    Err(Fault::Value(RowError { kind: ErrorKind::RegexSteps, .. }))
                        if matcher.run_automaton(regex) =>
                    {
                        f(view, matcher, arena)
                    }
                    result => result,
                }
            },
        )
    })();
    end_piece(cx, matcher, result)
}

/// Ends a piece whose rows had `result`.
fn end_piece(cx: &Cx, matcher: &mut Matcher, result: KernelResult<()>) -> KernelResult<()> {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn units(text: &str) -> Vec<Unit16> {
        text.encode_utf16().map(u16::to_le_bytes).collect()
    }

    #[test]
    fn groups_replace_whole_values() {
        let group = |pattern: &str, with: &str| replacement_group(&units(pattern), &units(with));
        for (number, expected) in [
            ("0", Some(0)),
            ("1", Some(1)),
            ("+1", Some(1)),
            ("-0", Some(0)),
            ("-1", None),
            ("01_2", Some(12)),
            ("1__2", None),
            ("_1", None),
            ("1_", None),
            ("", None),
            ("+", None),
            ("1a", None),
            ("2147483647", Some(i32::MAX as u32)),
            ("2147483648", None),
        ] {
            assert_eq!(group("^a$", &format!("${number}")), expected, "{number}");
        }
        assert_eq!(group("^$", "$1"), None);
        assert_eq!(group("a$", "$1"), None);
        assert_eq!(group("^a", "$1"), None);
        assert_eq!(group("^a$", "1"), None);
    }
}
