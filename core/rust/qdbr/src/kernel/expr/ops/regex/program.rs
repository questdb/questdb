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

//! A pattern as the program of the backtracking matcher
//! ([`machine`](super::machine)).

use crate::kernel::expr::ops::regex::set::is_in;
use crate::kernel::expr::ops::regex::syntax::{
    Assert, Fold, How, Mode, Node, NodeId, Repeat, Tree, UNBOUNDED,
};
use crate::kernel::expr::ops::regex::text::{Text, BLOCK};
use crate::kernel::expr::ops::regex::unicode;
use std::simd::prelude::*;

/// The value of a slot without a position.
pub const UNSET: u32 = u32::MAX;

/// ASCII characters in so few ranges that vectors compare with each.
#[derive(Copy, Clone, Debug)]
struct Ranges {
    from: [u8; Self::COUNT],
    /// The last of each, less the first.
    last: [u8; Self::COUNT],
}

impl Ranges {
    /// Enough for `\w`.
    const COUNT: usize = 4;

    /// The ranges of the bits of `ascii`, unless there are none or too many.
    fn of([low, high]: [u64; 2]) -> Option<Self> {
        let mut rest = (high as u128) << 64 | low as u128;
        if rest == 0 {
            return None;
        }
        let (mut from, mut last) = ([0; Self::COUNT], [0; Self::COUNT]);
        for at in 0..Self::COUNT {
            if rest == 0 {
                // the first once more
                (from[at], last[at]) = (from[0], last[0]);
                continue;
            }
            let start = rest.trailing_zeros();
            let count = (rest >> start).trailing_ones();
            (from[at], last[at]) = (start as u8, count as u8 - 1);
            rest &= u128::MAX.checked_shl(start + count).unwrap_or(0);
        }
        (rest == 0).then_some(Self { from, last })
    }

    #[inline(always)]
    fn contain(&self, units: Simd<u16, BLOCK>) -> Mask<i16, BLOCK> {
        let ranges = self.from.iter().zip(&self.last);
        ranges.fold(Mask::splat(false), |is_in, (&from, &last)| {
            is_in | (units - Simd::splat(from as u16)).simd_le(Simd::splat(last as u16))
        })
    }
}

/// The characters a step tests one of.
#[derive(Debug)]
pub struct CharSet {
    /// A bit for each ASCII character.
    ascii: [u64; 2],
    ascii_ranges: Option<Ranges>,
    /// The ranges with others, in order.
    ranges: Vec<(u32, u32)>,
}

impl CharSet {
    fn new(ranges: &[(u32, u32)]) -> Self {
        let ascii = ascii_of(ranges);
        let ranges = ranges.iter().copied().filter(|&(_, to)| to >= 0x80);
        Self {
            ascii,
            ascii_ranges: Ranges::of(ascii),
            ranges: ranges.collect(),
        }
    }

    fn first(&self) -> First {
        First::new(self.ascii, !self.ranges.is_empty())
    }

    #[inline(always)]
    pub fn contains(&self, code: u32) -> bool {
        match self.ascii.get(code as usize / 64) {
            Some(word) => word >> (code % 64) & 1 != 0,
            None => is_in(&self.ranges, code),
        }
    }

    /// The characters of the set that `text` has from `at` on without another
    /// between them, `limit` at most: how many, and where they end.
    #[inline(always)]
    pub fn run(&self, text: impl Text, at: usize, limit: u32) -> (u32, usize) {
        /// The characters before the first vector: most runs are short.
        const FEW: u32 = 4;
        const INDEXES: Simd<u16, BLOCK> = Simd::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
        let (mut taken, mut end) = (0, at);
        let take = |taken: &mut u32, end: &mut usize, limit: u32| {
            while *taken < limit {
                if *end == text.len() {
                    return false;
                }
                // most characters are ASCII, and one unit
                let unit = text.unit(*end) as usize;
                let (is_in, len) = match self.ascii.get(unit / 64) {
                    Some(word) => (word >> (unit % 64) & 1 != 0, 1),
                    None => {
                        let (code, len) = text.code_at(*end);
                        (is_in(&self.ranges, code), len)
                    }
                };
                if !is_in {
                    return false;
                }
                *end += len;
                *taken += 1;
            }
            true
        };
        if !take(&mut taken, &mut end, limit.min(FEW)) {
            return (taken, end);
        }
        if let Some(ranges) = &self.ascii_ranges {
            loop {
                let rest = text.len() - end;
                // the last block starts with units that the run has
                let seen = BLOCK.saturating_sub(rest);
                if rest == 0 || seen > end || ((limit - taken) as usize) < rest.min(BLOCK) {
                    break;
                }
                let Some(units) = text.block(end - seen) else {
                    break;
                };
                let is_new = INDEXES.simd_ge(Simd::splat(seen as u16));
                let stop = (!ranges.contain(units) & is_new).first_set();
                let count = stop.unwrap_or(BLOCK) - seen;
                taken += count as u32;
                end += count;
                if stop.is_some() {
                    break;
                }
            }
        }
        take(&mut taken, &mut end, limit);
        (taken, end)
    }
}

/// A bit for each ASCII character in `ranges`.
fn ascii_of(ranges: &[(u32, u32)]) -> [u64; 2] {
    let mut ascii = [0; 2];
    let codes = ranges.iter().flat_map(|&(from, to)| from..=to.min(0x7F));
    codes.for_each(|code| ascii[code as usize / 64] |= 1 << (code % 64));
    ascii
}

/// What an instruction does. A `body` is an instruction too; it ends where the
/// matcher returns to the instruction that has it.
#[derive(Copy, Clone, Debug)]
pub enum Op {
    /// The end of the pattern, or of a body, that settles the groups
    /// `Program::settled(from, to)`.
    Accept {
        from: u32,
        to: u32,
        /// Whether the body is that of a look behind, which has to end where
        /// the look is.
        is_behind: bool,
    },
    Jump,
    Char(u32),
    /// The ASCII characters `Program::text(from, to)`.
    Text {
        from: u32,
        to: u32,
    },
    Set(u32),
    Assert(Assert),
    LineBreak,
    Grapheme,
    Reference {
        group: u32,
        fold: Fold,
    },
    /// Tries the instructions `Program::targets[from..to]` in order.
    Choice {
        from: u32,
        to: u32,
    },
    /// Keeps the position in the slot `start`.
    Open {
        start: u32,
    },
    /// Captures the text since the slot `start` as `group`.
    Close {
        start: u32,
        group: u32,
    },
    /// Repeats the characters of a set, and captures them as `group`.
    Run {
        set: u32,
        min: u32,
        max: u32,
        mode: Mode,
        /// Whether each character is a body to Java, whose end counts for
        /// `\b{g}`.
        has_bodies: bool,
        /// What can follow where the run gives back a character.
        after: First,
        /// A lazy run has none.
        group: Option<u32>,
    },
    Ahead {
        body: u32,
        is_negated: bool,
    },
    Behind {
        body: u32,
        is_negated: bool,
        min: i32,
        max: i32,
        in_code_points: bool,
    },
    Atomic {
        body: u32,
    },
    /// Repeats a body that matches in one way, and captures it as `group`.
    Repeat {
        body: u32,
        min: u32,
        max: u32,
        mode: Mode,
        group: Option<u32>,
        /// Whether the body is that of a group, captured or not, which Java
        /// repeats in another way than an atom.
        is_group: bool,
        /// The slots of a [`Settled`] group.
        settled: Option<u32>,
        /// Whether it matters that Java tries some ways twice, see
        /// [`remembers_failures`].
        has_retries: bool,
    },
    /// Starts a loop, whose slots `counter` and `counter + 1` have the number
    /// of its iterations and the start of the last. Its body ends in a
    /// [`Op::Again`].
    Loop(Loop),
    /// The end of an iteration.
    Again(Loop),
}

#[derive(Copy, Clone, Debug)]
pub struct Loop {
    pub body: u32,
    pub min: u32,
    pub max: u32,
    pub is_lazy: bool,
    pub counter: u32,
    /// The positions where an iteration failed: [`Program::memos`], if the
    /// matcher keeps them.
    pub memo: Option<u32>,
    /// The instruction after the loop, which [`Op::Again`] lacks.
    pub exit: u32,
}

/// A group that a greedy repetition in a loop captures.
///
/// Each iteration of the loop runs the repetition again. Java captures the
/// group once more when all that follows the repetition has matched, so the
/// text of the first run is the last to be written, and stays.
#[derive(Copy, Clone, Debug)]
pub struct Settled {
    pub group: u32,
    /// The slots `slot` and `slot + 1` have the text to capture.
    pub slot: u32,
}

#[derive(Copy, Clone, Debug)]
pub struct Inst {
    pub op: Op,
    pub next: u32,
}

/// The first units of the texts that a pattern, or a part of it, matches.
#[derive(Copy, Clone, Debug)]
pub struct First {
    /// A bit for each ASCII character.
    ascii: [u64; 2],
    ascii_ranges: Option<Ranges>,
    /// Whether a unit that is not ASCII can be the first.
    has_other: bool,
}

impl First {
    const NONE: Self = Self {
        ascii: [0; 2],
        ascii_ranges: None,
        has_other: false,
    };
    const ANY: Self = Self {
        ascii: [u64::MAX; 2],
        ascii_ranges: None,
        has_other: true,
    };

    fn new(ascii: [u64; 2], has_other: bool) -> Self {
        Self { ascii, ascii_ranges: Ranges::of(ascii), has_other }
    }

    fn of(ranges: &[(u32, u32)]) -> Self {
        let has_other = ranges.last().is_some_and(|&(_, to)| to >= 0x80);
        Self::new(ascii_of(ranges), has_other)
    }

    fn or(self, other: Self) -> Self {
        let ascii = [0, 1].map(|half| self.ascii[half] | other.ascii[half]);
        Self::new(ascii, self.has_other || other.has_other)
    }

    fn intersects(self, other: Self) -> bool {
        (0..2).any(|half| self.ascii[half] & other.ascii[half] != 0)
            || self.has_other && other.has_other
    }

    #[inline(always)]
    pub fn contains(&self, unit: u32) -> bool {
        match self.ascii.get(unit as usize / 64) {
            Some(word) => word >> (unit % 64) & 1 != 0,
            None => self.has_other,
        }
    }

    /// Where the units of `text` from `at` on can be one of these for the first
    /// time. Skips only ASCII, and in vectors alone.
    #[inline(always)]
    pub fn skip(&self, text: impl Text, mut at: usize) -> usize {
        let Some(ranges) = &self.ascii_ranges else {
            return at;
        };
        while let Some(units) = text.block(at) {
            if let Some(count) = Self::stops(ranges, units).first_set() {
                return at + count;
            }
            at += BLOCK;
        }
        at
    }

    /// As [`Self::skip`], back from `end`: the units of `text` from the result
    /// to `end` are none of these. The result is `floor` at least.
    #[inline(always)]
    pub fn skip_back(&self, text: impl Text, floor: usize, mut end: usize) -> usize {
        let Some(ranges) = &self.ascii_ranges else {
            return end;
        };
        while end > floor {
            let units = end.checked_sub(BLOCK).and_then(|at| text.block(at));
            let Some(units) = units else {
                break;
            };
            let count = Self::stops(ranges, units.reverse()).first_set();
            end = floor.max(end - count.unwrap_or(BLOCK));
            if count.is_some() {
                break;
            }
        }
        end
    }

    #[inline(always)]
    fn stops(ranges: &Ranges, units: Simd<u16, BLOCK>) -> Mask<i16, BLOCK> {
        ranges.contain(units) | units.simd_ge(Simd::splat(0x80))
    }
}

#[derive(Debug)]
pub struct Program {
    insts: Vec<Inst>,
    targets: Vec<u32>,
    settled: Vec<Settled>,
    sets: Vec<CharSet>,
    text: Vec<u8>,
    pub start: u32,
    /// The positions a match keeps: the start and the end of each group, group
    /// 0 among them, and what the instructions keep.
    pub slots: usize,
    /// The slots of the groups, which come first.
    pub group_slots: usize,
    pub memos: usize,
    /// What a match that is not empty can start with.
    pub first: First,
    /// Whether a match starts with a unit of [`Self::first`], and a start
    /// without one leaves no trace: a body that matched there would leave what
    /// it captured, and its end.
    pub skips: bool,
    /// Whether a match can start only at the start of the text.
    pub is_anchored: bool,
    pub starts_at_chars: bool,
    /// The run that is all the pattern has, such as that of `([0-9]+)` or `a`.
    pub only_run: Option<OnlyRun>,
}

/// A run of one or more characters of a set that has all the characters which are
/// not ASCII, or none.
#[derive(Copy, Clone, Debug)]
pub struct OnlyRun {
    ascii_ranges: Ranges,
    has_other: bool,
    /// Whether the run is one character, not all there are.
    pub is_one: bool,
    pub group: Option<u32>,
}

impl OnlyRun {
    fn new(set: &CharSet, is_one: bool, group: Option<u32>) -> Option<Self> {
        let has_other = match set.ranges[..] {
            [] => false,
            [(..=0x80, 0x10_FFFF)] => true,
            _ => return None,
        };
        let ascii_ranges = set.ascii_ranges?;
        Some(Self { ascii_ranges, has_other, is_one, group })
    }

    /// A bit for each of the 64 units of `text` from `at` on, or of those it has,
    /// that says whether the set has it, and where those units end.
    #[inline(always)]
    pub fn members(&self, text: impl Text, at: usize) -> (u64, usize) {
        let end = text.len().min(at + 64);
        let (mut bits, mut position) = (0, at);
        while position < end {
            // the last block starts with units that another one has
            let block_at = position.min(text.len().saturating_sub(BLOCK));
            let units = text.block(block_at).unwrap_or_else(|| {
                let unit = |at| if at < end { text.unit(at) as u16 } else { 0 };
                Simd::from_array(std::array::from_fn(unit))
            });
            let others = units.simd_ge(Simd::splat(0x80)) & Mask::splat(self.has_other);
            let members = (self.ascii_ranges.contain(units) | others).to_bitmask();
            bits |= members >> (position - block_at) << (position - at);
            position += BLOCK;
        }
        // a text shorter than a block ends inside of it
        bits &= u64::MAX >> (at + 64 - end);
        (bits, end)
    }
}

impl Program {
    pub fn new(tree: &Tree) -> Self {
        let group_slots = (tree.group_count as usize + 1) * 2;
        let mut builder = Builder {
            tree,
            sets: tree
                .sets
                .iter()
                .map(|ranges| CharSet::new(ranges))
                .collect(),
            insts: vec![Inst { op: Op::Jump, next: 0 }; tree.nodes.len()],
            targets: Vec::new(),
            settled: Vec::new(),
            slots: group_slots,
            memos: 0,
            remembers_failures: remembers_failures(tree),
        };
        builder.build();
        let (start, text) = builder.link();
        let is_anchored = builder.is_anchored();
        let only_run = if is_anchored {
            // the run may start anywhere, the match only at the start
            None
        } else {
            builder.only_run(start)
        };
        let first = first_of(tree);
        let Builder { sets, insts, targets, settled, slots, memos, .. } = builder;
        Self {
            insts,
            targets,
            settled: settled.into_iter().map(|(_, settled)| settled).collect(),
            sets,
            text,
            start,
            slots,
            group_slots,
            memos,
            first,
            skips: !tree.facts[tree.root as usize].is_nullable && !leaves_trace(tree),
            is_anchored,
            starts_at_chars: tree.starts_at_chars,
            only_run,
        }
    }

    #[inline(always)]
    pub fn inst(&self, at: u32) -> &Inst {
        &self.insts[at as usize]
    }

    #[inline(always)]
    pub fn text(&self, from: u32, to: u32) -> &[u8] {
        &self.text[from as usize..to as usize]
    }

    #[inline(always)]
    pub fn target(&self, at: u32) -> u32 {
        self.targets[at as usize]
    }

    pub fn settled(&self, from: u32, to: u32) -> &[Settled] {
        &self.settled[from as usize..to as usize]
    }

    #[inline(always)]
    pub fn set(&self, set: u32) -> &CharSet {
        &self.sets[set as usize]
    }

    /// The bytes the program takes.
    pub fn memory(&self) -> usize {
        let ranges = self.sets.iter().map(|set| size_of_val(&*set.ranges));
        size_of_val(&*self.insts)
            + size_of_val(&*self.targets)
            + size_of_val(&*self.settled)
            + size_of_val(&*self.sets)
            + size_of_val(&*self.text)
            + ranges.sum::<usize>()
    }
}

struct Builder<'a> {
    tree: &'a Tree,
    sets: Vec<CharSet>,
    /// The instructions of the nodes, and then those that end one.
    insts: Vec<Inst>,
    targets: Vec<u32>,
    /// Each with the [`Op::Accept`] that settles it.
    settled: Vec<(u32, Settled)>,
    slots: usize,
    memos: usize,
    remembers_failures: bool,
}

/// Where a node is.
#[derive(Copy, Clone)]
struct Place {
    /// What follows it.
    next: u32,
    /// The [`Op::Accept`] of the innermost body around it.
    accept: u32,
    /// Whether a loop is around it in that body.
    is_looped: bool,
}

impl Builder<'_> {
    fn add(&mut self, op: Op, next: u32) -> u32 {
        self.insts.push(Inst { op, next });
        self.insts.len() as u32 - 1
    }

    fn take_slots(&mut self, count: usize) -> u32 {
        let slot = self.slots as u32;
        self.slots += count;
        slot
    }

    /// Adds the end of a body, and returns the place of what it has.
    fn body(&mut self, is_behind: bool) -> Place {
        let accept = self.add(Op::Accept { from: 0, to: 0, is_behind }, 0);
        Place { next: accept, accept, is_looped: false }
    }

    /// A node follows its children, so a pass from the last to the first knows
    /// where a node is when it gets there.
    fn build(&mut self) {
        let tree = self.tree;
        let mut places = vec![self.body(false); tree.nodes.len()];
        for id in (0..tree.nodes.len()).rev() {
            let place = places[id];
            let mut next = place.next;
            let mut enter = |body: NodeId, place: Place| {
                places[body as usize] = place;
                body
            };
            let op = match &tree.nodes[id] {
                Node::Empty => Op::Jump,
                &Node::Char(code) => Op::Char(code),
                &Node::Set(set) => Op::Set(set),
                &Node::Assert(assert) => Op::Assert(assert),
                Node::LineBreak => Op::LineBreak,
                Node::Grapheme => Op::Grapheme,
                // no text has a group that the pattern lacks
                &Node::Reference { group, .. } if group > tree.group_count => {
                    Op::Choice { from: 0, to: 0 }
                }
                &Node::Reference { group, fold } => Op::Reference { group, fold },
                Node::Sequence(nodes) => {
                    for &node in nodes.iter().rev() {
                        next = enter(node, Place { next, ..place });
                    }
                    Op::Jump
                }
                Node::Choice(nodes) => {
                    let from = self.targets.len() as u32;
                    self.targets
                        .extend(nodes.iter().map(|&node| enter(node, place)));
                    Op::Choice { from, to: self.targets.len() as u32 }
                }
                &Node::Group { index, body } => {
                    let start = self.take_slots(1);
                    let close = self.add(Op::Close { start, group: index }, next);
                    next = enter(body, Place { next: close, ..place });
                    Op::Open { start }
                }
                &Node::Ahead { body, is_negated } => {
                    Op::Ahead { body: enter(body, self.body(false)), is_negated }
                }
                &Node::Behind { body, is_negated, min, max, in_code_points } => {
                    let body = enter(body, self.body(true));
                    Op::Behind { body, is_negated, min, max, in_code_points }
                }
                &Node::Atomic(body) => Op::Atomic { body: enter(body, self.body(false)) },
                &Node::Repeat(repeat) => self.repeat(repeat, place, enter),
            };
            self.insts[id] = Inst { op, next };
        }
        self.settled.sort_by_key(|&(accept, _)| accept);
        for (index, &(at, _)) in self.settled.iter().enumerate() {
            if let Op::Accept { from, to, .. } = &mut self.insts[at as usize].op {
                if from == to {
                    *from = index as u32;
                }
                *to = index as u32 + 1;
            }
        }
    }

    /// Takes the jumps out of the ways through the program, joins the
    /// characters that follow each other, and finds what follows the runs.
    /// Returns where the program starts, and the [`Op::Text`]s.
    fn link(&mut self) -> (u32, Vec<u8>) {
        let mut start = self.tree.root;
        for at in 0..self.insts.len() {
            let Inst { mut op, mut next } = self.insts[at];
            next = self.land(next);
            match &mut op {
                Op::Ahead { body, .. }
                | Op::Behind { body, .. }
                | Op::Atomic { body }
                | Op::Repeat { body, .. } => *body = self.land(*body),
                Op::Loop(state) | Op::Again(state) => {
                    state.body = self.land(state.body);
                    state.exit = self.land(state.exit);
                }
                _ => {}
            }
            self.insts[at] = Inst { op, next };
        }
        for at in 0..self.targets.len() {
            self.targets[at] = self.land(self.targets[at]);
        }
        start = self.land(start);
        if self.is_anchored() {
            // the matcher starts nowhere else
            start = self.insts[start as usize].next;
        }
        for at in 0..self.insts.len() {
            self.join_group(at);
        }

        let char_of = |inst: &Inst| match inst.op {
            Op::Char(code) if code < 0x80 => Some(code as u8),
            _ => None,
        };
        for at in 0..self.insts.len() {
            let Inst { op: Op::Run { set, mode, .. }, next } = self.insts[at] else {
                continue;
            };
            let follower = self.first_at(next, 8);
            if let Op::Run { after, mode: linked, .. } = &mut self.insts[at].op {
                *after = follower;
                let taken = self.sets[set as usize].first();
                if mode == Mode::Greedy && !follower.intersects(taken) {
                    // nothing that the run gives back can follow it
                    *linked = Mode::Possessive;
                }
            }
        }

        // a character comes before the one that follows it in a sequence
        let mut text = Vec::new();
        let mut is_joined = vec![false; self.insts.len()];
        for at in 0..self.insts.len() {
            let from = text.len();
            let (mut last, mut end) = (at, at);
            while let Some(c) = char_of(&self.insts[end]).filter(|_| !is_joined[end]) {
                is_joined[end] = true;
                text.push(c);
                (last, end) = (end, self.insts[end].next as usize);
            }
            if last == at {
                text.truncate(from);
            } else {
                let op = Op::Text { from: from as u32, to: text.len() as u32 };
                self.insts[at] = Inst { op, next: self.insts[last].next };
            }
        }
        (start, text)
    }

    /// Whether a match can start only at the start of the text.
    fn is_anchored(&self) -> bool {
        let first = match &self.tree.nodes[self.tree.root as usize] {
            Node::Sequence(nodes) => nodes[0],
            _ => self.tree.root,
        };
        self.tree.nodes[first as usize] == Node::Assert(Assert::Start)
    }

    /// The run at `start` when nothing follows it.
    fn only_run(&self, start: u32) -> Option<OnlyRun> {
        let Inst { op, next } = self.insts[start as usize];
        match self.insts[next as usize].op {
            Op::Accept { from, to, is_behind: false } if from == to => {}
            _ => return None,
        }
        match op {
            Op::Char(code) => OnlyRun::new(&CharSet::new(&[(code, code)]), true, None),
            Op::Set(set) => OnlyRun::new(&self.sets[set as usize], true, None),
            Op::Run { set, min: 1, max: 1, group, .. } => {
                OnlyRun::new(&self.sets[set as usize], true, group)
            }
            Op::Run { set, min: 1, max: UNBOUNDED, mode, group, .. } if mode != Mode::Lazy => {
                OnlyRun::new(&self.sets[set as usize], false, group)
            }
            _ => None,
        }
    }

    /// Lets a run capture the group that has nothing else, when that starts at
    /// the instruction `at`.
    fn join_group(&mut self, at: usize) {
        let Inst { op: Op::Open { start }, next } = self.insts[at] else {
            return;
        };
        let Inst { op, next } = self.insts[next as usize];
        let Inst { op: Op::Close { start: closed, group }, next } = self.insts[next as usize]
        else {
            return;
        };
        let once = |set: u32| Op::Run {
            set,
            min: 1,
            max: 1,
            mode: Mode::Possessive,
            has_bodies: false,
            after: First::ANY,
            group: Some(group),
        };
        let op = match op {
            _ if closed != start => return,
            Op::Char(code) => {
                self.sets.push(CharSet::new(&[(code, code)]));
                once(self.sets.len() as u32 - 1)
            }
            Op::Set(set) => once(set),
            Op::Run { mode: Mode::Lazy, .. } => return,
            Op::Run { set, min, max, mode, has_bodies, after, .. } => Op::Run {
                set,
                min,
                max,
                mode,
                has_bodies,
                after,
                group: Some(group),
            },
            _ => return,
        };
        self.insts[at] = Inst { op, next };
    }

    /// The units that a run which gives back characters has to stop at, for a
    /// match from the instruction `at` on that there was not without it. Looks
    /// at `depth` instructions at most.
    fn first_at(&self, at: u32, depth: u32) -> First {
        if depth == 0 {
            return First::ANY;
        }
        let Inst { op, next } = self.insts[at as usize];
        let after = |at: u32| self.first_at(at, depth - 1);
        match op {
            Op::Char(code) => First::of(&[(code, code)]),
            Op::Set(set) => self.sets[set as usize].first(),
            Op::Run { set, min, .. } => {
                let first = self.sets[set as usize].first();
                if min > 0 {
                    first
                } else {
                    first.or(after(next))
                }
            }
            Op::Open { .. } | Op::Close { .. } => after(next),
            Op::Assert(Assert::End) => First::NONE,
            // the first way to the end is the one that counts
            Op::Accept { is_behind: false, .. } => First::NONE,
            Op::Assert(Assert::LineEnd { .. }) => First::of(unicode::VERTICAL_SPACE),
            _ => First::ANY,
        }
    }

    /// The instruction that a way to `at` leads to past the jumps, which from
    /// now on go there at once.
    fn land(&mut self, at: u32) -> u32 {
        let next_of = |insts: &[Inst], at: u32| match insts[at as usize] {
            Inst { op: Op::Jump, next } => Some(next),
            _ => None,
        };
        let mut end = at;
        while let Some(next) = next_of(&self.insts, end) {
            end = next;
        }
        let mut at = at;
        while let Some(next) = next_of(&self.insts, at) {
            self.insts[at as usize].next = end;
            at = next;
        }
        end
    }

    fn repeat(
        &mut self,
        repeat: Repeat,
        place: Place,
        mut enter: impl FnMut(NodeId, Place) -> u32,
    ) -> Op {
        let Repeat { body, min, max, mode, how, .. } = repeat;
        let group = match how {
            How::Loop { has_memo } => {
                let memo = has_memo.then_some(self.memos as u32);
                self.memos += has_memo as usize;
                let mut state = Loop {
                    body,
                    min,
                    max,
                    is_lazy: mode == Mode::Lazy,
                    counter: self.take_slots(2),
                    memo,
                    exit: place.next,
                };
                let again = self.add(Op::Again(state), place.next);
                state.body = enter(body, Place { next: again, is_looped: true, ..place });
                return Op::Loop(state);
            }
            How::Group(group) => group,
            How::Atom => None,
        };
        let set = match self.tree.nodes[body as usize] {
            _ if group.is_some() => None,
            Node::Set(set) => Some(set),
            Node::Char(code) => {
                self.sets.push(CharSet::new(&[(code, code)]));
                Some(self.sets.len() as u32 - 1)
            }
            _ => None,
        };
        if let Some(set) = set {
            let has_bodies = !self.tree.is_run(&repeat);
            return Op::Run {
                set,
                min,
                max,
                mode,
                has_bodies,
                after: First::ANY,
                group: None,
            };
        }
        let settled = group
            .filter(|_| place.is_looped && mode == Mode::Greedy)
            .map(|group| {
                let slot = self.take_slots(2);
                self.settled.push((place.accept, Settled { group, slot }));
                slot
            });
        let has_retries = mode == Mode::Greedy && self.remembers_failures;
        let is_group = matches!(how, How::Group(_));
        let body = enter(body, self.body(false));
        Op::Repeat {
            body,
            min,
            max,
            mode,
            group,
            is_group,
            settled,
            has_retries,
        }
    }
}

/// Whether a pattern that does not match may still change what a later start
/// sees.
fn leaves_trace(tree: &Tree) -> bool {
    let has_boundary = |node: &Node| matches!(node, Node::Assert(Assert::GraphemeBoundary));
    let has_body = |node: &Node| match node {
        Node::Ahead { .. } | Node::Behind { .. } | Node::Atomic(_) => true,
        Node::Repeat(repeat) => !matches!(repeat.how, How::Loop { .. }),
        _ => false,
    };
    tree.nodes.iter().any(has_boundary) || tree.group_count > 0 && tree.nodes.iter().any(has_body)
}

/// Whether what follows a part of the pattern may match otherwise, or leave
/// other captures, when it runs again at the same position after it failed.
/// Loops remember the positions where they failed, and a failed way leaves
/// captures to references and its end to `\b{g}`.
fn remembers_failures(tree: &Tree) -> bool {
    tree.nodes.iter().any(|node| match node {
        Node::Reference { .. } | Node::Assert(Assert::GraphemeBoundary) => true,
        Node::Repeat(Repeat { how: How::Loop { has_memo: true }, .. }) => tree.group_count > 0,
        _ => false,
    })
}

fn first_of(tree: &Tree) -> First {
    let mut firsts: Vec<First> = Vec::with_capacity(tree.nodes.len());
    for node in &tree.nodes {
        let of = |id: &NodeId| firsts[*id as usize];
        let is_nullable = |id: &NodeId| tree.facts[*id as usize].is_nullable;
        let first = match node {
            Node::Empty | Node::Assert(_) | Node::Ahead { .. } | Node::Behind { .. } => First::NONE,
            &Node::Char(code) => First::of(&[(code, code)]),
            &Node::Set(set) => First::of(&tree.sets[set as usize]),
            Node::LineBreak => First::of(unicode::VERTICAL_SPACE),
            Node::Grapheme | Node::Reference { .. } => First::ANY,
            Node::Sequence(nodes) => {
                let after = nodes.iter().position(|id| !is_nullable(id));
                let read = after.map_or(nodes.len(), |at| at + 1);
                nodes[..read].iter().map(of).fold(First::NONE, First::or)
            }
            Node::Choice(nodes) => nodes.iter().map(of).fold(First::NONE, First::or),
            Node::Group { body, .. } | Node::Atomic(body) => of(body),
            Node::Repeat(repeat) => of(&repeat.body),
        };
        firsts.push(first);
    }
    firsts[tree.root as usize]
}
