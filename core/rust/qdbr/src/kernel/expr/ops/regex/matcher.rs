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

//! A compiled pattern, and which engine matches a text.
//!
//! The backtracking [`Machine`] matches as Java does, and finds the groups of a
//! short text sooner than an automaton. It can also take exponentially long, so
//! where the [`Automaton`] matches as Java does, the machine has few steps for
//! a text, and the automaton takes over when they are not enough. A test
//! whether a text has a match needs no groups, so the automaton starts there.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::regex::automaton::{self, Automaton, Form, Goal};
use crate::kernel::expr::ops::regex::machine::{Found, Machine};
use crate::kernel::expr::ops::regex::program::Program;
use crate::kernel::expr::ops::regex::syntax::{parse, Names, ParseError, Tree};
use crate::kernel::expr::ops::regex::text::{Bytes, Text, Units};
use crate::kernel::expr::ops::text::utf;
use crate::kernel::expr::view::{Encoding, Utf16};
use alloc_checked::claim::Claim;
use regex_automata::util::captures::Captures;
use regex_automata::{meta, Input};

type Unit16 = [u8; 2];

/// The steps the backtracking matcher takes at most for the rows of a batch
/// that need more than their length explains: seconds of work. Java has no
/// limit, and a query cannot end it.
pub const MAX_STEPS: u64 = if cfg!(test) { 1 << 16 } else { 1 << 31 };

/// A pattern, for all states that run it.
pub struct Regex {
    program: Program,
    automaton: Option<Automaton>,
    is_test: bool,
    /// Whether the places of a match in a VARCHAR may be those in its bytes.
    reads_bytes: bool,
    charge: Charge,
}

/// Bytes that a crate allocated, charged to the memory limit of the query.
struct Charge {
    allocator: QdbAllocator,
    bytes: usize,
}

impl Charge {
    fn new(allocator: &QdbAllocator) -> Self {
        Self { allocator: allocator.clone(), bytes: 0 }
    }

    fn set(&mut self, bytes: usize) -> KernelResult<()> {
        if bytes > self.bytes {
            self.allocator.charge_tracked(bytes - self.bytes)?;
        } else {
            self.allocator.credit_tracked(self.bytes - bytes);
        }
        self.bytes = bytes;
        Ok(())
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.allocator.credit_tracked(self.bytes);
    }
}

/// The characters of a pattern as Java reads them.
pub fn code_points(pattern: &[Unit16]) -> Vec<u32> {
    let text = Units(pattern);
    let mut codes = Vec::with_capacity(pattern.len());
    let mut at = 0;
    while at < pattern.len() {
        let (code, len) = text.code_at(at);
        codes.push(code);
        at += len;
    }
    codes
}

/// Parses `pattern`: `Pattern.compile`.
pub fn compile(pattern: &[Unit16], names: &Names) -> Result<Tree, ParseError> {
    parse(&code_points(pattern), names)
}

impl Regex {
    pub fn new(
        tree: &Tree,
        goal: Goal,
        form: Form,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let program = Program::new(tree);
        let automaton = automaton::build(tree, goal, form);
        let mut charge = Charge::new(allocator);
        charge.set(program.memory() + automaton.as_ref().map_or(0, Automaton::memory))?;
        let is_test = matches!(goal, Goal::Test);
        Ok(Self {
            program,
            automaton,
            is_test,
            reads_bytes: true,
            charge,
        })
    }

    /// Lets every match have its places in UTF-16.
    pub fn read_units(&mut self) {
        self.automaton = None;
        self.reads_bytes = false;
    }
}

/// What a state needs to match a [`Regex`].
pub struct Matcher {
    machine: Machine,
    /// What the automaton needs, once it ran.
    cache: Option<(meta::Cache, Captures)>,
    /// Whether the automaton takes the texts of the batch.
    runs_automaton: bool,
    charge: Charge,
    /// The text of a row as an engine reads it.
    units: AcVec<Unit16>,
    bytes: AcVec<u8>,
}

/// A text to match.
#[derive(Copy, Clone, Debug)]
pub enum Subject<'a> {
    /// A VARCHAR, and whether it is ASCII for certain.
    Utf8(&'a [u8], bool),
    /// A STRING, and whether it is ASCII for certain.
    Utf16(&'a [Unit16], bool),
    /// A VARCHAR of which each byte is a unit, see [`Bytes`].
    Bytes(&'a [u8]),
}

impl Subject<'_> {
    /// Whether the text is one to Java, which reads a VARCHAR that is no UTF-8
    /// as NULL.
    #[inline(always)]
    pub fn is_text(&self) -> bool {
        match self {
            Self::Utf8(text, is_ascii) => *is_ascii || utf::is_utf8(text),
            Self::Utf16(..) | Self::Bytes(_) => true,
        }
    }
}

/// A text as an engine reads it, in whose units the engine counts.
#[derive(Copy, Clone)]
pub enum Source<'a> {
    Bytes(&'a [u8]),
    Units(&'a [Unit16]),
}

impl Matcher {
    pub fn new(regex: &Regex) -> Self {
        let allocator = &regex.charge.allocator;
        Self {
            machine: Machine::new(allocator),
            cache: None,
            runs_automaton: false,
            charge: Charge::new(allocator),
            units: AcVec::new_in(allocator.clone()),
            bytes: AcVec::new_in(allocator.clone()),
        }
    }

    /// Starts a batch.
    pub fn begin(&mut self, regex: &Regex) {
        self.machine.allow(MAX_STEPS);
        self.runs_automaton = false;
        if regex.is_test {
            self.run_automaton(regex);
        }
    }

    /// Lets the automaton take the rest of the batch, from the text on that ran
    /// out of steps. Returns whether that changes anything.
    pub fn run_automaton(&mut self, regex: &Regex) -> bool {
        let Some(Automaton { regex, .. }) = &regex.automaton else {
            return false;
        };
        self.cache
            .get_or_insert_with(|| (regex.create_cache(), regex.create_captures()));
        !std::mem::replace(&mut self.runs_automaton, true)
    }

    /// Ends a batch.
    pub fn end(&mut self) -> KernelResult<()> {
        let memory = |(cache, _): &(meta::Cache, Captures)| cache.memory_usage();
        self.charge.set(self.cache.as_ref().map_or(0, memory))
    }

    /// Whether `subject` has a match, which one that is no text has not.
    #[inline(always)]
    pub fn test(&mut self, regex: &Regex, subject: Subject) -> Found<bool> {
        if let Some(Automaton { test: Some(test), guard, .. }) = &regex.automaton {
            let is_match = match subject {
                Subject::Utf8(text, is_ascii)
                    if text.len() <= test.max_len && guard.admits(text, is_ascii, Form::Chars) =>
                {
                    test.is_match(text.iter().map(|&byte| Some(byte)))
                }
                Subject::Utf16(text, _)
                    if text.len() <= test.max_len && guard.admits_ascii(text) =>
                {
                    let ascii = |&[low, high]: &Unit16| (low < 0x80 && high == 0).then_some(low);
                    test.is_match(text.iter().map(ascii))
                }
                _ => None,
            };
            if let Some(is_match) = is_match {
                return Ok(Ok(is_match && subject.is_text()));
            }
        }
        self.open_and_test(regex, subject)
    }

    /// [`Self::test`] without the table of a small pattern.
    #[inline(never)]
    pub(super) fn open_and_test(&mut self, regex: &Regex, subject: Subject) -> Found<bool> {
        let Some(mut matches) = self.open(regex, subject)? else {
            return Ok(Ok(false));
        };
        Ok(matches
            .test()?
            .map(|is_match| is_match && subject.is_text()))
    }

    /// Starts to match `subject`, or returns `None` when it is a VARCHAR that
    /// is no UTF-8. The matches of such a text can also mean nothing.
    #[inline]
    pub fn open<'a>(
        &'a mut self,
        regex: &'a Regex,
        subject: Subject<'a>,
    ) -> KernelResult<Option<Matches<'a>>> {
        let Self { machine, cache, runs_automaton, units, bytes, .. } = self;
        let program = &regex.program;
        let automaton = regex.automaton.as_ref();
        if let (true, Some(automaton), Some((cache, captures))) =
            (*runs_automaton, automaton, cache)
        {
            let form = match subject {
                Subject::Bytes(_) => Form::Bytes,
                _ => Form::Chars,
            };
            // the text, and whether it is ASCII
            let encoded = match subject {
                Subject::Utf8(text, is_ascii) => Some((text, is_ascii)),
                Subject::Utf16(text, is_ascii) => encode(text, is_ascii, bytes)?,
                Subject::Bytes(text) => Some((text, false)),
            };
            if let Some((text, is_ascii)) = encoded {
                if automaton.guard.admits(text, is_ascii, form) {
                    let regex = &automaton.regex;
                    let engine = Engine::Automaton { regex, cache, captures, text, form };
                    return Ok(Some(Matches { program, engine, from: 0 }));
                }
            }
        }
        let text = match subject {
            Subject::Utf8(text, is_ascii) if regex.reads_bytes && (is_ascii || text.is_ascii()) => {
                Source::Bytes(text)
            }
            Subject::Utf8(text, _) => match decode(text, units)? {
                Some(text) => Source::Units(text),
                None => return Ok(None),
            },
            Subject::Utf16(text, _) => Source::Units(text),
            Subject::Bytes(text) => Source::Bytes(text),
        };
        let len = match text {
            Source::Units(text) => text.len(),
            Source::Bytes(text) => text.len(),
        };
        machine.reset(len, automaton.is_some() && !*runs_automaton);
        let engine = Engine::Machine { machine, text };
        Ok(Some(Matches { program, engine, from: 0 }))
    }
}

enum Engine<'a> {
    Automaton {
        regex: &'a meta::Regex,
        cache: &'a mut meta::Cache,
        captures: &'a mut Captures,
        text: &'a [u8],
        form: Form,
    },
    Machine {
        machine: &'a mut Machine,
        text: Source<'a>,
    },
}

/// The matches of a text, from the first on: `Matcher.find`.
pub struct Matches<'a> {
    program: &'a Program,
    engine: Engine<'a>,
    /// Where the next match can start.
    from: usize,
}

/// A group of a match, by its number and its place among those the
/// [`Goal`] has, from 1 on. The whole match is 0 in both.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Group {
    pub index: u32,
    pub place: u32,
}

impl<'a> Matches<'a> {
    /// Whether the text has a match.
    fn test(&mut self) -> Found<bool> {
        match &mut self.engine {
            Engine::Automaton { regex, cache, text, .. } => {
                let input = Input::new(*text).earliest(true);
                Ok(Ok(regex.search_half_with(cache, &input).is_some()))
            }
            Engine::Machine { .. } => self.next(),
        }
    }

    /// Finds the next match.
    pub fn next(&mut self) -> Found<bool> {
        match &mut self.engine {
            Engine::Automaton { regex, cache, captures, text, form } => {
                if self.from > text.len() {
                    return Ok(Ok(false));
                }
                let input = Input::new(*text).range(self.from..);
                regex.search_captures_with(cache, &input, captures);
                let Some(found) = captures.get_match() else {
                    return Ok(Ok(false));
                };
                self.from = found.end();
                if found.is_empty() {
                    self.from += match (form, text.get(self.from)) {
                        (Form::Chars, Some(&byte)) => char_len(byte),
                        _ => 1,
                    };
                }
            }
            Engine::Machine { machine, text } => {
                let program = self.program;
                let found = match *text {
                    Source::Units(text) => machine.find(program, Units(text), self.from)?,
                    Source::Bytes(text) => machine.find(program, Bytes(text), self.from)?,
                };
                match (found, machine.group(0)) {
                    (Ok(true), Some((start, end))) => self.from = end + (start == end) as usize,
                    (found, _) => return Ok(found),
                }
            }
        }
        Ok(Ok(true))
    }

    /// Whether the last match, which ends at `end` of the `len` units of the
    /// text, is the last one it has.
    #[inline(always)]
    pub fn is_last(&self, end: usize, len: usize) -> bool {
        self.program.is_anchored || self.program.skips && end == len
    }

    /// Where the last match, or a group of it, is in [`Self::source`].
    #[inline(always)]
    pub fn span(&self, group: Group) -> Option<(usize, usize)> {
        match &self.engine {
            Engine::Automaton { captures, .. } => captures
                .get_group(group.place as usize)
                .map(|span| (span.start, span.end)),
            Engine::Machine { machine, .. } => machine.group(group.index),
        }
    }

    /// Where the last match is.
    #[inline(always)]
    pub fn whole(&self) -> (usize, usize) {
        self.span(Group { index: 0, place: 0 }).unwrap_or_default()
    }

    pub fn source(&self) -> Source<'a> {
        match self.engine {
            Engine::Automaton { text, .. } => Source::Bytes(text),
            Engine::Machine { text, .. } => text,
        }
    }
}

/// The bytes of the character that starts with `byte`.
fn char_len(byte: u8) -> usize {
    match byte {
        0..0xC0 => 1,
        0xC0..0xE0 => 2,
        0xE0..0xF0 => 3,
        _ => 4,
    }
}

/// The first `len` units of `out`, which has room for them.
#[inline(always)]
fn reserve<U: Claim + Default>(out: &mut AcVec<U>, len: usize) -> KernelResult<&mut [U]> {
    if out.len() < len {
        out.resize(len, U::default())?;
    }
    Ok(&mut out[..len])
}

/// `text`, UTF-8, as UTF-16 in `out`.
fn decode<'a>(text: &[u8], out: &'a mut AcVec<Unit16>) -> KernelResult<Option<&'a [Unit16]>> {
    let out = reserve(out, text.len())?;
    Ok(utf::decode(text, out).map(|len| &out[..len]))
}

/// `text` as UTF-8 in `out`, and whether it is ASCII, or `None` when a
/// surrogate lacks its other half.
fn encode<'a>(
    text: &[Unit16],
    is_ascii: bool,
    out: &'a mut AcVec<u8>,
) -> KernelResult<Option<(&'a [u8], bool)>> {
    let is_ascii = is_ascii || Utf16::is_ascii(text);
    let room = text.len()
        * if is_ascii {
            1
        } else {
            utf::UTF8_BYTES_PER_UNIT
        };
    let out = reserve(out, room)?;
    if is_ascii {
        utf::narrow(text, out);
        return Ok(Some((out, true)));
    }
    let mut len = 0;
    for c in char::decode_utf16(text.iter().map(|&unit| u16::from_le_bytes(unit))) {
        let Ok(c) = c else {
            return Ok(None);
        };
        len += c.encode_utf8(&mut out[len..]).len();
    }
    Ok(Some((&out[..len], false)))
}
