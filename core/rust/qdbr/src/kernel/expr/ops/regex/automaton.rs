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

//! The automatons of the crate `regex-automata` for the patterns that need no
//! backtracking.
//!
//! The crate matches as Java does, the preferred way first, except where the
//! meaning of a pattern differs. [`build`] declines a pattern with such a
//! construct. Where the meaning differs for a few texts alone, a [`Guard`]
//! tells them, and the backtracking matcher takes them.

use crate::kernel::expr::ops::regex::set::is_in;
use crate::kernel::expr::ops::regex::syntax::{Assert, How, Mode, Node, NodeId, Tree, UNBOUNDED};
use crate::kernel::expr::ops::regex::text::unit_of;
use crate::kernel::expr::ops::regex::unicode;
use crate::kernel::expr::ops::regex::Unit16;
use regex_automata::dfa::{dense, Automaton as _, StartKind};
use regex_automata::meta;
use regex_automata::nfa::thompson::{self, WhichCaptures};
use regex_automata::util::primitives::StateID;
use regex_automata::util::start;
use regex_automata::Anchored;
use regex_syntax::hir::{
    Capture, Class, ClassBytes, ClassBytesRange, ClassUnicode, ClassUnicodeRange, Hir, HirKind,
    Look, Repetition,
};

/// The crate walks a pattern recursively, so a deeper one would take too much
/// of the thread's stack.
const MAX_DEPTH: u32 = 200;
/// The most bytes of the automaton a pattern compiles to. The counted
/// repetitions of a larger one cost the other matcher less.
const MAX_SIZE: usize = 4 << 20;
/// The most bytes of a [`Test`], and of the work to build it.
const MAX_TEST_SIZE: usize = 64 << 10;

/// What a pattern runs for.
#[derive(Copy, Clone, Debug)]
pub enum Goal<'a> {
    /// Whether a text has a match.
    Test,
    /// Where the matches are, and in each the groups with these numbers, which
    /// ascend.
    Find(&'a [u32]),
}

/// The texts an automaton runs on.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Form {
    /// UTF-8, of which Java matches the characters.
    Chars,
    /// Bytes, each a unit to Java: [`super::text::Bytes`].
    Bytes,
}

/// The texts on which an automaton does not match as Java does.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct Guard {
    /// Those that end with a line terminator, a line feed when `unix_end`
    /// alone is set: Java's `$` matches before it.
    end: bool,
    unix_end: bool,
    /// Those with a line terminator, and the empty one.
    lines: bool,
    /// Those with a mark, which Java counts to the word before it.
    marks: bool,
    /// Those with a character of two units: Java finds a match between them.
    pairs: bool,
}

impl Guard {
    /// Whether the automaton matches `text` as Java does.
    #[inline(always)]
    pub fn admits(&self, text: &[u8], is_ascii: bool, form: Form) -> bool {
        *self == Self::default() || self.check(text, is_ascii || form == Form::Bytes)
    }

    /// Whether the automaton matches `text` as Java does, if the text is ASCII;
    /// it may also deny that for one it does.
    #[inline(always)]
    pub fn admits_ascii(&self, text: &[Unit16]) -> bool {
        let is_end = |unit: Option<&Unit16>| matches!(unit, Some(&[b'\n' | b'\r', 0]));
        !self.lines && !((self.end || self.unix_end) && is_end(text.last()))
    }

    fn check(&self, text: &[u8], is_ascii: bool) -> bool {
        let is_end = |byte: u8| byte == b'\n' || byte == b'\r';
        if self.unix_end && text.last() == Some(&b'\n')
            || self.end && text.last().copied().is_some_and(is_end)
            || self.lines && (text.is_empty() || text.iter().copied().any(is_end))
        {
            return false;
        }
        const OTHER_ENDS: [&[u8]; 3] = [b"\xC2\x85", b"\xE2\x80\xA8", b"\xE2\x80\xA9"];
        is_ascii
            || !(self.end && OTHER_ENDS.iter().any(|end| text.ends_with(end))
                || self.lines && OTHER_ENDS.iter().any(|end| has(text, end))
                || self.marks && has_mark(text)
                || self.pairs && text.iter().any(|&byte| byte >= 0xF0))
    }
}

/// The choice between `hirs`, the first preferred.
///
/// `Hir::alternation` takes what all of them start with out of the choice:
/// `a+b|a+c` becomes `a+(?:b|c)`. That prefers a longer `a+` to an earlier
/// alternative, unless the prefix has one length. An alternative that never
/// matches, and is no sequence, prevents it.
fn alternation(mut hirs: Vec<Hir>) -> Hir {
    let prefix = |hir: &Hir| match hir.kind() {
        HirKind::Concat(hirs) => hirs.clone(),
        _ => Vec::new(),
    };
    if let [first, others @ ..] = &*hirs {
        let first = prefix(first);
        let shared = others.iter().fold(first.len(), |shared, hir| {
            let is_same = |(a, b): &(&Hir, &Hir)| a == b;
            first[..shared]
                .iter()
                .zip(&prefix(hir))
                .take_while(is_same)
                .count()
        });
        let has_one_length = |hir: &Hir| {
            let len = hir.properties().minimum_len();
            len.is_some() && len == hir.properties().maximum_len()
        };
        if !first[..shared].iter().all(has_one_length) {
            hirs.push(Hir::fail());
        }
    }
    Hir::alternation(hirs)
}

fn has(text: &[u8], end: &[u8]) -> bool {
    text.windows(end.len()).any(|window| window == end)
}

fn has_mark(text: &[u8]) -> bool {
    /// The first byte of U+0300, the first mark.
    const FIRST: u8 = 0xCC;
    text.iter().any(|&byte| byte >= FIRST)
        && std::str::from_utf8(text)
            .is_ok_and(|text| text.chars().any(|c| is_in(&unicode::MARKS, c as u32)))
}

/// The automaton of a pattern.
#[derive(Debug)]
pub struct Automaton {
    pub regex: meta::Regex,
    pub test: Option<Test>,
    pub guard: Guard,
}

impl Automaton {
    /// The bytes the automaton takes.
    pub fn memory(&self) -> usize {
        let test = self.test.as_ref();
        self.regex.memory_usage() + test.map_or(0, |test| test.dfa.memory_usage())
    }
}

/// A table that tells whether a text has a match, of a pattern with a small
/// one. `meta::Regex` chooses among its engines for each search, which takes
/// longer than to step through a short text.
#[derive(Debug)]
pub struct Test {
    dfa: dense::DFA<Vec<u32>>,
    start: StateID,
    /// The longest text to step through.
    pub max_len: usize,
}

impl Test {
    /// `is_accelerated`: whether `meta::Regex` searches for parts of a match
    /// with vectors, which pays off sooner than its other ways.
    fn new(hir: &Hir, is_accelerated: bool) -> Option<Self> {
        let nfa = thompson::Compiler::new()
            .configure(
                thompson::Config::new()
                    .nfa_size_limit(Some(MAX_TEST_SIZE))
                    .which_captures(WhichCaptures::None),
            )
            .build_from_hir(hir)
            .ok()?;
        let config = dense::Config::new()
            .accelerate(false)
            .determinize_size_limit(Some(MAX_TEST_SIZE))
            .dfa_size_limit(Some(MAX_TEST_SIZE))
            .start_kind(StartKind::Unanchored);
        let dfa = dense::Builder::new()
            .configure(config)
            .build_from_nfa(&nfa)
            .ok()?;
        let start = start::Config::new().anchored(Anchored::No);
        let start = dfa.start_state(&start).ok()?;
        let max_len = if is_accelerated { 24 } else { 128 };
        Some(Self { dfa, start, max_len })
    }

    /// Whether `text` has a match, or `None` when a part of it is no byte.
    #[inline(always)]
    pub fn is_match(&self, text: impl Iterator<Item = Option<u8>>) -> Option<bool> {
        let mut state = self.start;
        for byte in text {
            state = self.dfa.next_state(state, byte?);
            // a match is found, or a dead state left without one
            if self.dfa.is_special_state(state) {
                return Some(self.dfa.is_match_state(state));
            }
        }
        let end = self.dfa.next_eoi_state(state);
        Some(self.dfa.is_match_state(end))
    }
}

/// The automaton of `tree`, unless the pattern needs backtracking, or is too
/// deep or too large.
pub fn build(tree: &Tree, goal: Goal, form: Form) -> Option<Automaton> {
    let mut translation = Translation {
        tree,
        goal,
        form,
        guard: Guard::default(),
        parts: Vec::with_capacity(tree.nodes.len()),
    };
    for node in &tree.nodes {
        let part = translation.node(node)?;
        if part.depth > MAX_DEPTH {
            return None;
        }
        translation.parts.push(part);
    }
    let is_nullable = tree.facts[tree.root as usize].is_nullable;
    if is_nullable && form == Form::Chars && tree.nodes.iter().any(is_ascii_non_boundary) {
        return None;
    }
    let has_groups = matches!(goal, Goal::Find(groups) if !groups.is_empty());
    let Part { hir, .. } = translation.take(tree.root);
    let mut guard = translation.guard;
    if matches!(goal, Goal::Find(_)) {
        // an empty match can be between the units of a character
        guard.pairs |= is_nullable;
    }
    let config = meta::Config::new()
        .utf8_empty(form == Form::Chars)
        .nfa_size_limit(Some(MAX_SIZE))
        .which_captures(if has_groups {
            WhichCaptures::All
        } else {
            WhichCaptures::Implicit
        });
    let regex = meta::Builder::new()
        .configure(config)
        .build_from_hir(&hir)
        .ok()?;
    // the crate finds no empty match inside a character, which a step through
    // the bytes does
    let has_test = matches!(goal, Goal::Test) && !is_nullable;
    let test = has_test
        .then(|| Test::new(&hir, regex.is_accelerated()))
        .flatten();
    Some(Automaton { regex, test, guard })
}

/// Whether `node` is a `\B` over ASCII, which also matches inside a character
/// of several bytes. The crate drops an empty match there and goes on after the
/// character, so it can miss a match that starts before it.
fn is_ascii_non_boundary(node: &Node) -> bool {
    matches!(
        node,
        Node::Assert(Assert::Boundary { is_negated: true, is_unicode: false })
    )
}

/// A translated node, which its parent takes.
struct Part {
    hir: Hir,
    depth: u32,
    /// Whether it has a line break, which Java matches in one way in a
    /// repetition.
    has_line_break: bool,
    /// Whether it captures a group that the goal reads.
    has_group: bool,
}

struct Translation<'a> {
    tree: &'a Tree,
    goal: Goal<'a>,
    form: Form,
    guard: Guard,
    /// The parts of the nodes so far.
    parts: Vec<Part>,
}

impl Translation<'_> {
    fn take(&mut self, id: NodeId) -> Part {
        let part = &mut self.parts[id as usize];
        Part {
            hir: std::mem::replace(&mut part.hir, Hir::empty()),
            ..*part
        }
    }

    fn node(&mut self, node: &Node) -> Option<Part> {
        let leaf = |hir| Part {
            hir,
            depth: 1,
            has_line_break: false,
            has_group: false,
        };
        Some(match node {
            Node::Empty => leaf(Hir::empty()),
            &Node::Char(code) => leaf(self.class(&[(code, code)])),
            &Node::Set(set) => leaf(self.class(&self.tree.sets[set as usize])),
            &Node::Assert(assert) => leaf(Hir::look(self.look(assert)?)),
            Node::LineBreak => {
                let one = self.class(unicode::VERTICAL_SPACE);
                let hir = Hir::alternation(vec![Hir::literal(*b"\r\n"), one]);
                Part { has_line_break: true, ..leaf(hir) }
            }
            Node::Sequence(nodes) => self.join(nodes, Hir::concat),
            Node::Choice(nodes) => self.join(nodes, alternation),
            &Node::Group { index, body } => {
                let body = self.take(body);
                let place = match self.goal {
                    Goal::Test => None,
                    Goal::Find(groups) => groups.iter().position(|&group| group == index),
                };
                let Some(place) = place else {
                    return Some(body);
                };
                let hir = Hir::capture(Capture {
                    index: place as u32 + 1,
                    name: None,
                    sub: Box::new(body.hir),
                });
                Part {
                    hir,
                    depth: body.depth + 1,
                    has_group: true,
                    ..body
                }
            }
            Node::Repeat(repeat) => {
                let is_nullable = self.tree.facts[repeat.body as usize].is_nullable;
                let mut body = self.take(repeat.body);
                if let (Goal::Find(groups), How::Group(Some(group))) = (self.goal, repeat.how) {
                    body.has_group |= groups.contains(&group);
                }
                let is_atomic = !matches!(repeat.how, How::Loop { .. });
                // Java ends a loop with the first iteration that matches
                // nothing, and keeps the last text of a group in it, also when
                // it gives the iteration back
                let is_same = repeat.mode != Mode::Possessive
                    && !(is_atomic && body.has_line_break)
                    && match self.goal {
                        Goal::Test => !is_nullable || repeat.min < 2,
                        Goal::Find(_) => !is_nullable && !body.has_group,
                    };
                if !is_same {
                    return None;
                }
                let hir = Hir::repetition(Repetition {
                    min: repeat.min,
                    max: (repeat.max != UNBOUNDED).then_some(repeat.max),
                    greedy: repeat.mode == Mode::Greedy,
                    sub: Box::new(body.hir),
                });
                Part { hir, depth: body.depth + 1, ..body }
            }
            Node::Grapheme
            | Node::Reference { .. }
            | Node::Ahead { .. }
            | Node::Behind { .. }
            | Node::Atomic(_) => return None,
        })
    }

    fn join(&mut self, nodes: &[NodeId], join: fn(Vec<Hir>) -> Hir) -> Part {
        let (mut depth, mut has_line_break, mut has_group) = (0, false, false);
        let mut hirs = Vec::with_capacity(nodes.len());
        for &id in nodes {
            let part = self.take(id);
            depth = depth.max(part.depth);
            has_line_break |= part.has_line_break;
            has_group |= part.has_group;
            hirs.push(part.hir);
        }
        Part {
            hir: join(hirs),
            depth: depth + 1,
            has_line_break,
            has_group,
        }
    }

    /// The characters of `ranges` that a text can have.
    fn class(&self, ranges: &[(u32, u32)]) -> Hir {
        let class = match self.form {
            Form::Chars => {
                let mut class = ClassUnicode::empty();
                for &(from, to) in ranges {
                    // no surrogate is in UTF-8
                    for (from, to) in [(from, to.min(0xD7FF)), (from.max(0xE000), to)] {
                        if let (Some(from), Some(to)) = (char::from_u32(from), char::from_u32(to)) {
                            if from <= to {
                                class.push(ClassUnicodeRange::new(from, to));
                            }
                        }
                    }
                }
                Class::Unicode(class)
            }
            Form::Bytes => {
                let mut class = ClassBytes::empty();
                for byte in (0..=u8::MAX).filter(|&byte| is_in(ranges, unit_of(byte))) {
                    class.push(ClassBytesRange::new(byte, byte));
                }
                Class::Bytes(class)
            }
        };
        Hir::class(class)
    }

    fn look(&mut self, assert: Assert) -> Option<Look> {
        Some(match assert {
            Assert::Start => Look::Start,
            Assert::End => Look::End,
            Assert::LineStart { .. } => {
                self.guard.lines = true;
                Look::Start
            }
            Assert::LineEnd { is_multiline: true, .. } => {
                self.guard.lines = true;
                Look::End
            }
            Assert::LineEnd { is_unix, .. } => {
                self.guard.unix_end |= is_unix;
                self.guard.end |= !is_unix;
                Look::End
            }
            Assert::Boundary { .. } if self.form == Form::Bytes => return None,
            Assert::Boundary { is_negated, is_unicode } => {
                self.guard.marks |= !is_unicode;
                self.guard.pairs |= !self.tree.starts_at_chars;
                match (is_unicode, is_negated) {
                    (true, false) => Look::WordUnicode,
                    (true, true) => Look::WordUnicodeNegate,
                    (false, false) => Look::WordAscii,
                    (false, true) => Look::WordAsciiNegate,
                }
            }
            Assert::Resume | Assert::GraphemeBoundary => return None,
        })
    }
}
