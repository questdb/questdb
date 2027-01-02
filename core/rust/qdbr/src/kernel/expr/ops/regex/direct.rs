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

//! The matcher of the patterns that leave it one way at almost every place.
//!
//! Such a pattern starts at the start of the text, and is a sequence of literals, of runs
//! that never have to give a character back, and of groups around them. A literal can be one
//! of several, as in `https?` or `(?:www\.|m\.)?`. The matcher takes the first in the order
//! of Java that the text has. If the rest does not match, it goes on with the next, for
//! which it remembers a place at most, not a stack: a pattern where more than one such
//! choice could need that is none of these.

use crate::kernel::expr::ops::regex::machine::is_line_end;
use crate::kernel::expr::ops::regex::program::{CharSet, Inst, Op};
use crate::kernel::expr::ops::regex::scan::find_unit;
use crate::kernel::expr::ops::regex::syntax::{Assert, Mode, UNBOUNDED};
use crate::kernel::expr::ops::regex::text::Text;
use crate::kernel::simd::Simd as Isa;
use std::simd::prelude::*;

/// The most characters of a [`Literal`].
const LONGEST: usize = 16;
/// The most literals of a [`Choice`].
const WIDTH: usize = 4;
/// The most choices inside of each other.
const DEPTH: u32 = 4;

/// See the [module](self).
#[derive(Debug)]
pub struct Direct {
    steps: Vec<Step>,
    /// The choice of which a text can have several literals.
    open: Option<usize>,
}

/// Has its tag in a byte of its own, as a tag inside of a set or a choice takes more to read.
#[derive(Debug)]
#[repr(u8)]
enum Step {
    Literal(Literal),
    Choice(Choice),
    /// A character of the set.
    Set(CharSet),
    Run(Run),
    Until(Until),
    /// Keeps the position in the slot.
    Open(u32),
    /// Captures the text since the slot `start`.
    Close {
        start: u32,
        group: Group,
    },
    End,
    LineEnd {
        is_unix: bool,
        is_multiline: bool,
    },
}

#[derive(Debug)]
struct Literal {
    /// The bits of the characters, and those of the 16 units that have to be these.
    units: u8x16,
    mask: u8x16,
    len: usize,
}

/// Literals in the order in which Java tries them.
#[derive(Debug)]
struct Choice {
    /// For each literal two words, as of a [`Literal`]. No text has one that is left.
    units: u64x8,
    masks: u64x8,
    /// The length of the literal of each second word.
    lens: [u8; 2 * WIDTH],
    /// Whether a text can have several of them.
    is_open: bool,
}

/// All characters of a set that follow, one at least unless `is_optional`.
#[derive(Debug)]
struct Run {
    set: CharSet,
    is_optional: bool,
    group: Group,
}

/// All characters before the first `unit` that follows, one at least unless `is_optional`,
/// and the unit.
#[derive(Debug)]
struct Until {
    unit: u8,
    is_optional: bool,
    group: Group,
}

/// The first slot of a group, or [`Self::NONE`].
#[derive(Copy, Clone, Debug)]
struct Group(u32);

impl Group {
    /// No program has the slot.
    const NONE: Self = Self(u32::MAX);

    fn new(index: u32) -> Self {
        Self(index * 2)
    }

    /// Captures the text from `start` to `end`.
    #[inline(always)]
    fn capture(self, slots: &mut [u32], start: usize, end: usize) {
        let at = self.0 as usize;
        if let Some(slots) = slots.get_mut(at..at + 2) {
            slots.copy_from_slice(&[start as u32, end as u32]);
        }
    }
}

impl Literal {
    fn new(text: &[u8]) -> Self {
        let mut units = [0; LONGEST];
        units[..text.len()].copy_from_slice(text);
        Self {
            units: units.into(),
            mask: units.map(|unit| if unit != 0 { u8::MAX } else { 0 }).into(),
            len: text.len(),
        }
    }
}

impl Choice {
    fn new(literals: &[Vec<u8>], is_open: bool) -> Self {
        // a unit without a bit of the mask is 0
        let (mut units, mut masks) = ([1; 2 * WIDTH], [0; 2 * WIDTH]);
        let mut lens = [0; 2 * WIDTH];
        for (at, text) in literals.iter().enumerate() {
            let literal = Literal::new(text);
            let words = at * 2..at * 2 + 2;
            units[words.clone()].copy_from_slice(words_of(literal.units).as_array());
            masks[words].copy_from_slice(words_of(literal.mask).as_array());
            lens[at * 2] = literal.len as u8;
        }
        Self {
            units: units.into(),
            masks: masks.into(),
            lens,
            is_open,
        }
    }

    /// A bit at the place in [`Self::lens`] of each literal that starts `units`.
    #[inline(always)]
    fn literals_of(&self, units: u8x16) -> u64 {
        let words = simd_swizzle!(words_of(units), [0, 1, 0, 1, 0, 1, 0, 1]);
        let equal = (words & self.masks).simd_eq(self.units).to_bitmask();
        equal & equal >> 1 & 0b0101_0101
    }
}

#[inline(always)]
fn words_of(units: u8x16) -> u64x2 {
    u64x2::from_ne_bytes(units)
}

/// The 16 units of `text` from `at` on, with zeros for those that it lacks.
#[inline(always)]
fn units_at(text: impl Text, at: usize) -> u8x16 {
    if at + LONGEST <= text.len() {
        // SAFETY: the text has the units.
        unsafe { text.block(at) }
    } else {
        text.padded(at)
    }
}

impl Direct {
    /// The form of the program of a pattern from `start` on, which matches at the start of
    /// a text alone. Its jumps are gone, and none of its characters are joined.
    pub fn new(insts: &[Inst], targets: &[u32], sets: &[CharSet], start: u32) -> Option<Self> {
        let mut builder = Builder {
            steps: Vec::new(),
            open: None,
            literals: vec![Vec::new()],
        };
        let source = Source { insts, targets, sets };
        let mut at = start;
        loop {
            let Inst { op, mut next } = insts[at as usize];
            if let Some(literals) = source.literals(at, DEPTH) {
                builder.add_literals(literals)?;
                at = next;
                continue;
            }
            let step = match op {
                Op::Accept { from, to, is_behind: false } if from == to => {
                    builder.end_literals()?;
                    let Builder { steps, open, .. } = builder;
                    return Some(Self { steps, open });
                }
                Op::Set(set) => Step::Set(sets[set as usize].clone()),
                Op::Open { start } => Step::Open(start),
                Op::Close { start, group } => Step::Close { start, group: Group::new(group) },
                Op::Assert(Assert::End) => Step::End,
                Op::Assert(Assert::LineEnd { is_unix, is_multiline }) => {
                    Step::LineEnd { is_unix, is_multiline }
                }
                Op::Run {
                    set,
                    min: min @ 0..=1,
                    max: UNBOUNDED,
                    mode: Mode::Possessive,
                    group,
                    ..
                } => {
                    let (is_optional, group) = (min == 0, group.map_or(Group::NONE, Group::new));
                    let set = &sets[set as usize];
                    let follower = insts[next as usize];
                    match follower.op {
                        Op::Char(code) if set.is_all_but(code) => {
                            next = follower.next;
                            Step::Until(Until { unit: code as u8, is_optional, group })
                        }
                        _ => Step::Run(Run { set: set.clone(), is_optional, group }),
                    }
                }
                _ => return None,
            };
            builder.end_literals()?;
            builder.steps.push(step);
            at = next;
        }
    }

    /// The steps, as the machine counts them, that a text of `len` units takes. Some 32
    /// units take the time of one.
    #[inline(always)]
    pub fn steps(len: usize) -> u64 {
        1 + len as u64 / 32
    }

    /// The bytes that the steps take.
    pub fn memory(&self) -> usize {
        let sets = self.steps.iter().map(|step| match step {
            Step::Set(set) | Step::Run(Run { set, .. }) => set.memory(),
            _ => 0,
        });
        size_of_val(&*self.steps) + sets.sum::<usize>()
    }

    /// Where the match of `text` ends, unless it has none. `slots` are those of the program;
    /// with a match they have its groups.
    #[inline(always)]
    pub fn find<S: Isa, T: Text>(&self, simd: S, text: T, slots: &mut [u32]) -> Option<usize> {
        let mut steps = self.steps.iter();
        let mut at = 0;
        // the other literals of the open choice that the text has, and where they start
        let (mut others, mut choice_at) = (0, 0);
        loop {
            let Some(step) = steps.next() else {
                return Some(at);
            };
            let next = match step {
                Step::Literal(literal) => {
                    let is_there = units_at(text, at) & literal.mask == literal.units;
                    is_there.then_some(at + literal.len)
                }
                Step::Choice(choice) => {
                    let mut literals = choice.literals_of(units_at(text, at));
                    let next = choice.take(&mut literals, at);
                    if choice.is_open {
                        (others, choice_at) = (literals, at);
                    }
                    next
                }
                Step::Set(set) => (at < text.len())
                    .then(|| text.code_at(at))
                    .filter(|&(code, _)| set.contains(code))
                    .map(|(_, len)| at + len),
                Step::Run(run) => run.take(simd, text, at, slots),
                Step::Until(until) => until.take(simd, text, at, slots),
                &Step::Open(slot) => {
                    slots[slot as usize] = at as u32;
                    Some(at)
                }
                &Step::Close { start, group } => {
                    group.capture(slots, slots[start as usize] as usize, at);
                    Some(at)
                }
                Step::End => (at == text.len()).then_some(at),
                &Step::LineEnd { is_unix, is_multiline } => {
                    let is_end = at == text.len() || is_line_end(text, at, is_unix, is_multiline);
                    is_end.then_some(at)
                }
            };
            at = match (next, self.open) {
                (Some(next), _) => next,
                (None, Some(open)) => {
                    let (before, after) = self.steps.split_at(open + 1);
                    let Some(Step::Choice(choice)) = before.last() else {
                        return None;
                    };
                    steps = after.iter();
                    choice.take(&mut others, choice_at)?
                }
                (None, None) => return None,
            };
        }
    }
}

impl Choice {
    /// Where the first of `literals` ends, a bit for each, that starts at `at`, and takes it
    /// away from them.
    #[inline(always)]
    fn take(&self, literals: &mut u64, at: usize) -> Option<usize> {
        if *literals == 0 {
            return None;
        }
        let len = self.lens[literals.trailing_zeros() as usize % self.lens.len()];
        *literals &= *literals - 1;
        Some(at + len as usize)
    }
}

impl Run {
    #[inline(always)]
    fn take<S: Isa, T: Text>(
        &self,
        simd: S,
        text: T,
        at: usize,
        slots: &mut [u32],
    ) -> Option<usize> {
        let end = self.set.end_of_run(simd, text, at);
        self.group.capture(slots, at, end);
        (end > at || self.is_optional).then_some(end)
    }
}

impl Until {
    #[inline(always)]
    fn take<S: Isa, T: Text>(
        &self,
        simd: S,
        text: T,
        at: usize,
        slots: &mut [u32],
    ) -> Option<usize> {
        let end = find_unit(simd, self.unit, text, at);
        self.group.capture(slots, at, end);
        (end < text.len() && (end > at || self.is_optional)).then_some(end + 1)
    }
}

/// The literals between two other steps.
struct Builder {
    steps: Vec<Step>,
    open: Option<usize>,
    literals: Vec<Vec<u8>>,
}

impl Builder {
    /// Goes on with each of `literals`, which fit into a step.
    fn add_literals(&mut self, literals: Vec<Vec<u8>>) -> Option<()> {
        let joined = join(&self.literals, &literals);
        self.literals = if fits(&joined) {
            joined
        } else {
            self.end_literals()?;
            literals
        };
        Some(())
    }

    /// Adds the step for the literals so far, unless the pattern needs more than one place to
    /// go back to.
    fn end_literals(&mut self) -> Option<()> {
        let literals = std::mem::replace(&mut self.literals, vec![Vec::new()]);
        if let [literal] = &*literals {
            if !literal.is_empty() {
                self.steps.push(Step::Literal(Literal::new(literal)));
            }
            return Some(());
        }
        // a text can have two literals when one starts the other
        let is_open = (1..literals.len()).any(|at| {
            let has_start = |other: &Vec<u8>| {
                other.starts_with(&literals[at]) || literals[at].starts_with(other)
            };
            literals[..at].iter().any(has_start)
        });
        if is_open && self.open.replace(self.steps.len()).is_some() {
            return None;
        }
        self.steps
            .push(Step::Choice(Choice::new(&literals, is_open)));
        Some(())
    }
}

/// The program of a pattern before it is one of a [`Direct`].
struct Source<'a> {
    insts: &'a [Inst],
    targets: &'a [u32],
    sets: &'a [CharSet],
}

impl Source<'_> {
    /// What the instruction `at` matches before the pattern goes on at the next one, in the
    /// order of Java, if that is one of a few literals. Looks into `depth` choices at most.
    fn literals(&self, at: u32, depth: u32) -> Option<Vec<Vec<u8>>> {
        // a zero stands for the end of a text
        let ascii = |code: u32| (1..0x80).contains(&code).then_some(code as u8);
        let Inst { op, next } = self.insts[at as usize];
        match op {
            Op::Char(code) => Some(vec![vec![ascii(code)?]]),
            Op::Run { set, min: 0, max: 1, mode, after, group: None, .. } => {
                let set = &self.sets[set as usize];
                // where nothing that the run gives back can follow it, no text matches without
                // the character that matches with it, so the order does not matter
                let gives_back = match mode {
                    Mode::Greedy => true,
                    Mode::Possessive => !after.intersects(set.first()),
                    Mode::Lazy => false,
                };
                let unit = set.only().and_then(ascii).filter(|_| gives_back)?;
                Some(vec![vec![unit], Vec::new()])
            }
            Op::Choice { from, to } if depth > 0 => {
                let mut literals = Vec::new();
                for &target in &self.targets[from as usize..to as usize] {
                    let (mut joined, mut at) = (vec![Vec::new()], target);
                    while at != next {
                        joined = join(&joined, &self.literals(at, depth - 1)?);
                        if !fits(&joined) {
                            return None;
                        }
                        at = self.insts[at as usize].next;
                    }
                    literals.append(&mut joined);
                    if !fits(&literals) {
                        return None;
                    }
                }
                Some(literals)
            }
            _ => None,
        }
    }
}

/// Each of `first` with each of `then` after it.
fn join(first: &[Vec<u8>], then: &[Vec<u8>]) -> Vec<Vec<u8>> {
    first
        .iter()
        .flat_map(|first| then.iter().map(|then| [&**first, then].concat()))
        .collect()
}

/// Whether a [`Choice`] can have the literals.
fn fits(literals: &[Vec<u8>]) -> bool {
    literals.len() <= WIDTH && literals.iter().all(|text| text.len() <= LONGEST)
}
