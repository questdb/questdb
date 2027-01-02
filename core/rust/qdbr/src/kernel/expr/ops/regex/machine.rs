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

//! The backtracking matcher, which runs every pattern.
//!
//! It tries the ways of a pattern in Java's order, and so finds the match that
//! Java finds, with the same captures. Two rules of Java show in them:
//!
//! - A body that matches, of a look, an atomic group or most quantifiers,
//!   keeps the first way it found. What it captured stays, also when the
//!   pattern fails after it and tries something else.
//! - The matches before the current one count for `\G`, and the last body that
//!   matched for `\b{g}`.
//!
//! The ways not tried yet are on a stack of the matcher's own, so a long text
//! cannot overflow that of the thread, as it does in Java. A step budget ends a
//! match that takes too long.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::regex::direct::Direct;
use crate::kernel::expr::ops::regex::grapheme::next_boundary;
use crate::kernel::expr::ops::regex::program::{Loop, OnlyRun, Op, Program, Settled, UNSET};
use crate::kernel::expr::ops::regex::set::is_in;
use crate::kernel::expr::ops::regex::syntax::{Assert, Fold, Mode, UNBOUNDED};
use crate::kernel::expr::ops::regex::text::Text;
use crate::kernel::expr::ops::regex::unicode;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};
use std::sync::LazyLock;

/// The most ways the matcher keeps: a pattern that reaches it would run out of
/// its steps soon.
const MAX_FRAMES: usize = 1 << 24;

/// What a [`Frame`] does when the way after it fails.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Kind {
    /// Runs the instruction `at` from `position`.
    Resume,
    /// Runs the alternative `state` of the choice `at`.
    Alternative,
    /// Gives back a character of the greedy run `at`, down to the position
    /// `state`.
    Shrink,
    /// Takes a character more for the lazy run `at`, `state` at most.
    Extend,
    /// Runs another iteration of the lazy repetition `at`, which had `state`.
    Repeat,
    /// Runs the iteration `state` of the lazy loop `at`.
    Iterate,
    /// Leaves the greedy repetition `at`, whose group is settled when `state`
    /// is not 0.
    Settle,
    /// Leaves the loop `at`, and notes that an iteration failed.
    Leave,
    /// Leaves the body of `at`, which did not match.
    Body,
}

/// A way the matcher has not tried.
#[derive(Copy, Clone, Debug)]
struct Frame {
    kind: Kind,
    at: u32,
    position: u32,
    /// Depends on the kind. For a [`Kind::Body`]: the iterations before this
    /// one, or for a look behind the start of the body.
    state: u32,
    /// Of a look behind, the first position its body may start at. Of a greedy
    /// run, where it starts. Of a
    /// repetition, the length of the optional iterations before this one, or 0
    /// when it is the first or Java counts anew.
    floor: u32,
    /// The changes of the slots to keep.
    changes: u32,
    /// The [`Kind::Body`] before this one.
    outer: u32,
}

/// The value a slot had before a change.
#[derive(Copy, Clone, Debug)]
struct Change {
    slot: u32,
    value: u32,
}

/// Why the matcher gave up.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct OutOfSteps;

/// A result with memory errors outside and the end of the budget inside.
pub type Found<T> = KernelResult<Result<T, OutOfSteps>>;

pub struct Machine {
    slots: AcVec<u32>,
    changes: AcVec<Change>,
    frames: AcVec<Frame>,
    /// The innermost [`Kind::Body`].
    body: u32,
    /// A bit per loop and position, see [`Loop::memo`], and those that are set.
    memo: AcVec<u64>,
    noted: AcVec<usize>,
    /// `Matcher.last`: the end of the last match, or of the last body that
    /// matched, unless it was of a look behind.
    last: u32,
    /// The end of the match before, where `\G` matches.
    resume: u32,
    /// The steps that a text may take besides those it comes with.
    budget: u64,
    /// The steps that the text may take, and those that it has left.
    allowed: u64,
    steps: u64,
    /// The steps of the texts before it.
    taken: u64,
    members: Members,
}

/// What [`OnlyRun::members`] last returned, for the units `from..to`.
#[derive(Copy, Clone, Default)]
struct Members {
    bits: u64,
    from: usize,
    to: usize,
}

/// The steps that a unit of a text comes with, more than most patterns take.
const STEPS_PER_UNIT: u64 = 256;
/// The steps that a unit comes with in a trial. An automaton takes about as
/// long for a unit.
const TRIAL_STEPS_PER_UNIT: u64 = 8;
/// The steps that a text comes with in a trial besides those.
const TRIAL_STEPS: u64 = 64;

/// What a step leads to.
enum Way {
    /// The instruction and the position to go on from.
    On(u32, usize),
    Fail,
    /// The pattern matched up to the position.
    Done(usize),
}

use Way::{Done, Fail, On};

/// [`Machine::find`] on a tier.
struct Find<'a, T> {
    machine: &'a mut Machine,
    program: &'a Program,
    text: T,
    from: usize,
}

impl<T: Text> SimdTask for Find<'_, T> {
    type Output = Found<bool>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> Found<bool> {
        let Self { machine, program, text, from } = self;
        machine.find_on(simd, program, text, from)
    }
}

impl Machine {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            slots: AcVec::new_in(allocator.clone()),
            changes: AcVec::new_in(allocator.clone()),
            frames: AcVec::new_in(allocator.clone()),
            body: UNSET,
            memo: AcVec::new_in(allocator.clone()),
            noted: AcVec::new_in(allocator.clone()),
            last: 0,
            resume: 0,
            budget: 0,
            allowed: 0,
            steps: 0,
            taken: 0,
            members: Members::default(),
        }
    }

    /// Releases per-execution state and frees reusable vectors while `excess` asks.
    pub fn renew(&mut self, excess: &mut Excess) {
        self.slots.renew(excess);
        self.changes.renew(excess);
        self.frames.renew(excess);
        self.memo.renew(excess);
        self.noted.renew(excess);
        self.body = UNSET;
        self.last = 0;
        self.resume = 0;
        self.budget = 0;
        self.allowed = 0;
        self.steps = 0;
        self.taken = 0;
        self.members = Members::default();
    }

    /// Allows each of the texts that follow `steps` steps besides those it comes with, and
    /// counts what they take from 0 on.
    pub fn allow(&mut self, steps: u64) {
        self.budget = steps;
        (self.allowed, self.steps, self.taken) = (0, 0, 0);
    }

    /// The steps of the texts so far.
    #[inline(always)]
    pub fn taken(&self) -> u64 {
        self.taken + (self.allowed - self.steps)
    }

    /// Starts a text of `len` units: `Matcher.reset`. In a trial it has few
    /// steps, because something else can match it when it runs out of them.
    pub fn reset(&mut self, len: usize, is_trial: bool) {
        self.taken = self.taken();
        self.allowed = if is_trial {
            TRIAL_STEPS + TRIAL_STEPS_PER_UNIT * len as u64
        } else {
            self.budget + STEPS_PER_UNIT * (len as u64 + 1)
        };
        self.steps = self.allowed;
        self.last = 0;
        self.resume = 0;
        self.members = Members::default();
    }

    /// `Matcher.find`: finds the first match that starts at `from` or later.
    /// Its groups are [`Self::group`].
    pub fn find<T: Text>(
        &mut self,
        tier: Tier,
        program: &Program,
        text: T,
        from: usize,
    ) -> Found<bool> {
        dispatch(tier, Find { machine: self, program, text, from })
    }

    /// The slots for the matches of `program`, and the steps of the texts so far, for a
    /// [`Direct`].
    #[inline(always)]
    pub fn slots(&mut self, program: &Program) -> KernelResult<(&mut [u32], &mut u64)> {
        if self.slots.len() != program.slots {
            self.slots.resize(program.slots, UNSET)?;
        }
        Ok((&mut self.slots, &mut self.taken))
    }

    #[inline(always)]
    pub fn find_on<S: Isa, T: Text>(
        &mut self,
        simd: S,
        program: &Program,
        text: T,
        from: usize,
    ) -> Found<bool> {
        if program.is_anchored && from > 0 {
            return Ok(Ok(false));
        }
        let (slots, steps) = self.slots(program)?;
        if let Some(direct) = &program.direct {
            *steps += Direct::steps(text.len());
            let end = direct.find(simd, text, slots);
            if let Some(end) = end {
                (slots[0], slots[1]) = (0, end as u32);
            }
            return Ok(Ok(end.is_some()));
        }
        if let Some(run) = &program.only_run {
            return Ok(Ok(self.find_run(simd, run, text, from)));
        }
        self.slots.fill(UNSET);
        self.clear_memo();
        if program.memos > 0 {
            let words = (program.memos * (text.len() + 1)).div_ceil(64);
            if self.memo.len() < words {
                self.memo.resize(words, 0)?;
            }
        }
        let mut start = from;
        while start <= text.len() {
            if program.is_anchored && start > 0 {
                break;
            }
            let is_start = start < text.len() && program.first.contains(text.unit(start));
            if is_start || !program.skips {
                match self.run(simd, program, text, start)? {
                    Ok(false) => {}
                    Ok(true) => {
                        self.slots[0] = start as u32;
                        self.slots[1] = self.last;
                        self.resume = self.last;
                        return Ok(Ok(true));
                    }
                    Err(OutOfSteps) => return Ok(Err(OutOfSteps)),
                }
            }
            start += if program.starts_at_chars && start < text.len() {
                text.code_at(start).1
            } else {
                1
            };
            if program.skips && !is_start {
                let before = start;
                start = program.first.skip(simd, text, start);
                self.spend(start - before);
            }
        }
        Ok(Ok(false))
    }

    /// [`Self::find`] of a pattern that is one run, in time linear in the text.
    #[inline(always)]
    fn find_run<S: Isa, T: Text>(&mut self, simd: S, run: &OnlyRun, text: T, from: usize) -> bool {
        let mut start = from;
        loop {
            let (bits, count) = self.members(simd, run, text, start);
            if bits != 0 {
                start += bits.trailing_zeros() as usize;
                break;
            }
            if count == 0 {
                return false;
            }
            start += count;
        }
        let mut end = start;
        if run.is_one {
            end += text.code_at(start).1;
        } else {
            loop {
                let (bits, count) = self.members(simd, run, text, end);
                let more = bits.trailing_ones() as usize;
                end += more;
                if more < count || count == 0 {
                    break;
                }
            }
        }
        for group in [Some(0), run.group].into_iter().flatten() {
            let at = group as usize * 2;
            self.slots[at] = start as u32;
            self.slots[at + 1] = end as u32;
        }
        true
    }

    /// A bit for each unit of `text` from `at` on that says whether `run` has it,
    /// and the number of the bits, 0 at the end of the text alone.
    #[inline(always)]
    fn members<S: Isa, T: Text>(
        &mut self,
        simd: S,
        run: &OnlyRun,
        text: T,
        at: usize,
    ) -> (u64, usize) {
        let Members { from, to, .. } = self.members;
        if at < from || at >= to {
            if at >= text.len() {
                return (0, 0);
            }
            let (bits, to) = run.members(simd, text, at);
            self.members = Members { bits, from: at, to };
        }
        let Members { bits, from, to } = self.members;
        (bits >> (at - from), to - at)
    }

    /// The start and the end of `group` in the last match, unless the group did
    /// not match.
    pub fn group(&self, group: u32) -> Option<(usize, usize)> {
        let at = group as usize * 2;
        match (self.slots.get(at), self.slots.get(at + 1)) {
            (Some(&start), Some(&end)) if start != UNSET => Some((start as usize, end as usize)),
            _ => None,
        }
    }

    fn clear_memo(&mut self) {
        for &bit in self.noted.iter() {
            self.memo[bit / 64] = 0;
        }
        self.noted.clear();
    }

    /// Matches the pattern at `start`. Without a match, the slots are as they
    /// were, but for the groups that a body captured.
    #[inline(always)]
    fn run<S: Isa, T: Text>(
        &mut self,
        simd: S,
        program: &Program,
        text: T,
        start: usize,
    ) -> Found<bool> {
        self.frames.clear();
        self.changes.clear();
        self.body = UNSET;
        let mut way = On(program.start, start);
        loop {
            if self.steps == 0 {
                return Ok(Err(OutOfSteps));
            }
            self.steps -= 1;
            way = match way {
                On(at, position) => self.step(simd, program, text, at, position)?,
                Done(end) => {
                    self.last = end as u32;
                    return Ok(Ok(true));
                }
                Fail => {
                    let Some(&frame) = self.frames.last() else {
                        self.undo(0, 0);
                        return Ok(Ok(false));
                    };
                    self.frames.truncate(self.frames.len() - 1);
                    self.undo(frame.changes as usize, 0);
                    self.retry(simd, program, text, frame)?
                }
            };
        }
    }

    /// Runs the instruction `at`.
    #[inline(always)]
    fn step<S: Isa, T: Text>(
        &mut self,
        simd: S,
        program: &Program,
        text: T,
        at: u32,
        position: usize,
    ) -> KernelResult<Way> {
        let inst = program.inst(at);
        let next = inst.next;
        Ok(match inst.op {
            Op::Jump => On(next, position),
            Op::Char(expected) => {
                if position < text.len() {
                    let (code, len) = text.code_at(position);
                    if code == expected {
                        return Ok(On(next, position + len));
                    }
                }
                Fail
            }
            Op::Set(set) => {
                if position < text.len() {
                    let (code, len) = text.code_at(position);
                    if program.set(set).contains(code) {
                        return Ok(On(next, position + len));
                    }
                }
                Fail
            }
            Op::Text { from, to } => {
                let expected = program.text(from, to);
                let end = position + expected.len();
                let is_match = end <= text.len()
                    && expected
                        .iter()
                        .enumerate()
                        .all(|(index, &c)| text.unit(position + index) == c as u32);
                if is_match {
                    On(next, end)
                } else {
                    Fail
                }
            }
            Op::Assert(assert) => {
                if self.holds(assert, text, position) {
                    On(next, position)
                } else {
                    Fail
                }
            }
            Op::LineBreak => {
                if position == text.len() || !is_in(unicode::VERTICAL_SPACE, text.unit(position)) {
                    return Ok(Fail);
                }
                let after = position + 1;
                let is_pair = text.unit(position) == '\r' as u32
                    && after < text.len()
                    && text.unit(after) == '\n' as u32;
                if is_pair {
                    self.push(Kind::Resume, next, after, 0)?;
                    return Ok(On(next, after + 1));
                }
                On(next, after)
            }
            Op::Grapheme => {
                if position == text.len() {
                    return Ok(Fail);
                }
                let end = next_boundary(text, position);
                self.spend(end - position);
                On(next, end)
            }
            Op::Reference { group, fold } => {
                let Some((start, end)) = self.group(group) else {
                    return Ok(Fail);
                };
                let len = end - start;
                self.spend(len);
                if position + len <= text.len() && is_repeated(text, start, position, len, fold) {
                    On(next, position + len)
                } else {
                    Fail
                }
            }
            Op::Choice { from, to } => {
                if from == to {
                    return Ok(Fail);
                }
                self.choose(program, at, from, to, position)?
            }
            Op::Open { start } => {
                self.set_slot(start, position as u32)?;
                On(next, position)
            }
            Op::Close { start, group } => {
                let start = self.slots[start as usize];
                self.capture(group, start as usize, position)?;
                On(next, position)
            }
            Op::Run { set, min, max, mode, has_bodies, group, .. } => {
                let set = program.set(set);
                let (taken, floor) = match min {
                    0 => (0, position),
                    _ => set.run(simd, text, position, min),
                };
                if has_bodies && taken > 0 {
                    self.last = floor as u32;
                }
                if taken < min {
                    self.spend(taken as usize);
                    return Ok(Fail);
                }
                if mode == Mode::Lazy {
                    self.spend(taken as usize);
                    if max > min {
                        self.push(Kind::Extend, at, floor, max - min)?;
                    }
                    return Ok(On(next, floor));
                }
                let end = if max == UNBOUNDED {
                    set.end_of_run(simd, text, floor)
                } else {
                    set.run(simd, text, floor, max - min).1
                };
                if has_bodies && end > floor {
                    self.last = end as u32;
                }
                self.spend(end - position);
                if mode == Mode::Greedy && end > floor {
                    self.push_run(at, position, end, floor as u32)?;
                }
                if let Some(group) = group {
                    self.capture(group, position, end)?;
                }
                On(next, end)
            }
            Op::Ahead { body, .. } | Op::Atomic { body } => {
                self.enter(at, position, 0, 0)?;
                On(body, position)
            }
            Op::Behind { body, min, max, in_code_points, .. } => {
                // Java computes with 32 bits, where a length without a maximum
                // may be negative
                let mut back = |chars: i32| {
                    if in_code_points {
                        self.spend(chars.unsigned_abs().min(position as u32) as usize);
                        position as i32 - count_units(text, position, chars.wrapping_neg())
                    } else {
                        (position as i32).wrapping_sub(chars)
                    }
                };
                // a body that starts after the position cannot end there
                let start = back(min).min(position as i32);
                let floor = back(max).max(0);
                self.enter(at, position, start.max(0) as u32, floor as u32)?;
                if start < floor {
                    Fail
                } else {
                    On(body, start as usize)
                }
            }
            Op::Repeat { .. } => self.repeat(program, at, position, 0, 0)?,
            Op::Loop(state) => {
                if state.is_lazy && state.min == 0 {
                    if state.max > 0 {
                        self.push(Kind::Iterate, at, position, 1)?;
                    }
                    On(next, position)
                } else if state.max > 0 {
                    if state.min == 0 {
                        self.push(Kind::Resume, next, position, 0)?;
                    }
                    self.iterate(state, 1, position)?
                } else {
                    On(next, position)
                }
            }
            Op::Again(state) => {
                let count = self.slots[state.counter as usize];
                let begin = self.slots[state.counter as usize + 1];
                if position as u32 <= begin {
                    // the iteration matched nothing
                    On(state.exit, position)
                } else if count < state.min {
                    self.iterate(state, count + 1, position)?
                } else if state.is_lazy {
                    if count < state.max {
                        self.push(Kind::Iterate, at, position, count + 1)?;
                    }
                    On(state.exit, position)
                } else if count < state.max && !self.is_noted(state, text.len(), position) {
                    self.push(Kind::Leave, at, position, 0)?;
                    self.iterate(state, count + 1, position)?
                } else {
                    On(state.exit, position)
                }
            }
            Op::Accept { from, to, .. } if self.body == UNSET => {
                self.settle(program, from, to);
                Done(position)
            }
            Op::Accept { from, to, is_behind } => {
                if !is_behind {
                    self.last = position as u32;
                } else if self.frames[self.body as usize].position != position as u32 {
                    return Ok(Fail);
                }
                self.accept(program, position, from, to)?
            }
        })
    }

    /// Goes on with the way of `frame`, whose slots are back.
    #[inline(always)]
    fn retry<S: Isa, T: Text>(
        &mut self,
        simd: S,
        program: &Program,
        text: T,
        frame: Frame,
    ) -> KernelResult<Way> {
        let Frame { at, state, .. } = frame;
        let position = frame.position as usize;
        let inst = program.inst(at);
        Ok(match (frame.kind, inst.op) {
            (Kind::Resume, _) => On(at, position),
            (Kind::Alternative, Op::Choice { to, .. }) => {
                self.choose(program, at, state, to, position)?
            }
            (Kind::Shrink, Op::Run { after, group, .. }) => {
                let floor = state as usize;
                let mut position = position;
                loop {
                    let before = position;
                    position = after.skip_back(simd, text, floor, position);
                    self.spend(before - position);
                    if position == floor {
                        return Ok(Fail);
                    }
                    let (_, len) = text.code_before(position);
                    // the run may start inside a character
                    position = floor.max(position - len);
                    if after.contains(text.unit(position)) {
                        break;
                    }
                    self.spend(1);
                }
                if position > floor {
                    self.push_run(at, frame.floor as usize, position, state)?;
                }
                if let Some(group) = group {
                    self.capture(group, frame.floor as usize, position)?;
                }
                On(inst.next, position)
            }
            (Kind::Extend, Op::Run { set, has_bodies, .. }) => {
                if position == text.len() {
                    return Ok(Fail);
                }
                let (code, len) = text.code_at(position);
                if !program.set(set).contains(code) {
                    return Ok(Fail);
                }
                let end = position + len;
                if has_bodies {
                    self.last = end as u32;
                }
                if state > 1 {
                    self.push(Kind::Extend, at, end, state - 1)?;
                }
                On(inst.next, end)
            }
            (Kind::Repeat, Op::Repeat { body, .. }) => {
                self.enter(at, position, state, 0)?;
                On(body, position)
            }
            (Kind::Iterate, Op::Loop(state) | Op::Again(state)) => {
                self.iterate(state, frame.state, position)?
            }
            (Kind::Settle, Op::Repeat { group: Some(group), settled: Some(slot), .. }) => {
                if state != 0 && self.slots[slot as usize] == UNSET {
                    let [start, end] = [0, 1].map(|side| self.slots[(group * 2 + side) as usize]);
                    self.set_slot(slot, start)?;
                    self.set_slot(slot + 1, end)?;
                }
                On(inst.next, position)
            }
            (Kind::Leave, Op::Again(state)) => {
                self.note(state, text.len(), position)?;
                On(state.exit, position)
            }
            (Kind::Body, op) => {
                self.body = frame.outer;
                match op {
                    Op::Ahead { is_negated: true, .. } => On(inst.next, position),
                    Op::Repeat { mode: Mode::Possessive, min, .. } if state >= min => {
                        On(inst.next, position)
                    }
                    Op::Behind { body, is_negated, in_code_points, .. } => {
                        if state <= frame.floor {
                            return Ok(if is_negated {
                                On(inst.next, position)
                            } else {
                                Fail
                            });
                        }
                        let start = state as usize;
                        let start = start
                            - if in_code_points {
                                text.code_before(start).1
                            } else {
                                1
                            };
                        if start < frame.floor as usize {
                            return Ok(if is_negated {
                                On(inst.next, position)
                            } else {
                                Fail
                            });
                        }
                        self.enter(at, position, start as u32, frame.floor)?;
                        On(body, start)
                    }
                    _ => Fail,
                }
            }
            // no other instruction pushes such a frame
            _ => Fail,
        })
    }

    /// Settles the groups of a body that matched.
    #[inline(always)]
    fn settle(&mut self, program: &Program, from: u32, to: u32) {
        for &Settled { group, slot } in program.settled(from, to) {
            let (group, slot) = (group as usize * 2, slot as usize);
            if self.slots[slot] != UNSET {
                self.slots.copy_within(slot..slot + 2, group);
            }
        }
    }

    /// Ends the innermost body, which matched up to `end`, with the
    /// [`Op::Accept`] that has `from` and `to`.
    fn accept(&mut self, program: &Program, end: usize, from: u32, to: u32) -> KernelResult<Way> {
        let body = self.body as usize;
        let frame = self.frames[body];
        self.body = frame.outer;
        self.frames.truncate(body);
        self.settle(program, from, to);
        // the groups stay
        self.undo(frame.changes as usize, program.group_slots as u32);
        let start = frame.position as usize;
        let inst = program.inst(frame.at);
        Ok(match inst.op {
            Op::Atomic { .. } => On(inst.next, end),
            Op::Ahead { is_negated: false, .. } | Op::Behind { is_negated: false, .. } => {
                On(inst.next, start)
            }
            Op::Repeat {
                body, min, max, mode, group, is_group, has_retries, ..
            } => {
                let len = (end - start) as u32;
                let is_optional = frame.state >= min;
                let is_alike = frame.floor == 0 || frame.floor == len;
                if !is_alike && is_group {
                    // Java matches an iteration of another length by a call,
                    // which runs it again and goes on without it, as the caller
                    // then does once more. The call does not settle the group
                    // for the iterations before it. The repetition is greedy: a
                    // lazy one keeps no length, and a possessive one has its
                    // group in the body.
                    if let Some(without) = self.frames.last_mut() {
                        let again = *without;
                        if without.kind == Kind::Settle {
                            without.state = 0;
                        }
                        if has_retries {
                            let first = std::mem::replace(without, again);
                            self.frames.push(first)?;
                            self.enter(frame.at, start, frame.state, 0)?;
                            return Ok(On(body, start));
                        }
                    }
                }
                if end == start && is_optional {
                    // An optional iteration that matches nothing does not
                    // count. Java goes on after a lone one, whose captures
                    // stay, and after the one of a `?`, before it goes on
                    // without it.
                    let goes_on = match mode {
                        Mode::Possessive => true,
                        Mode::Lazy => max == 1,
                        Mode::Greedy => max == 1 && has_retries && !is_group,
                    };
                    if goes_on {
                        return Ok(On(inst.next, end));
                    }
                    if has_retries && !is_group && frame.floor > 0 {
                        // Java counts the iteration when it follows others, and
                        // calls itself, which runs it once more
                        let count = frame.state + 1;
                        if count == max {
                            return Ok(On(inst.next, end));
                        }
                        self.push(Kind::Resume, inst.next, end, 0)?;
                        self.enter(frame.at, end, count, 0)?;
                        return Ok(On(body, end));
                    }
                    return Ok(Fail);
                }
                if let Some(group) = group {
                    self.capture(group, start, end)?;
                }
                let mut count = frame.state + 1;
                if end == start && count as usize > program.slots {
                    // the iterations to come match nothing either
                    count = count.max(min);
                }
                // the call for a group starts with this iteration, any other
                // with the next one
                let is_counted = is_optional && (is_alike || is_group);
                let len = if is_counted { len } else { 0 };
                self.repeat(program, frame.at, end, count, len)?
            }
            _ => Fail,
        })
    }

    /// Goes on with the repetition `at` after `count` iterations. The last
    /// optional ones have the length `len` each, or 0 when Java counts anew.
    fn repeat(
        &mut self,
        program: &Program,
        at: u32,
        position: usize,
        count: u32,
        len: u32,
    ) -> KernelResult<Way> {
        let inst = program.inst(at);
        let Op::Repeat { body, min, max, mode, settled, .. } = inst.op else {
            return Ok(Fail);
        };
        if count >= min {
            if settled.is_some() {
                self.push(Kind::Settle, at, position, (count > min) as u32)?;
                if count >= max {
                    return Ok(Fail);
                }
                self.enter(at, position, count, len)?;
                return Ok(On(body, position));
            }
            if count >= max {
                return Ok(On(inst.next, position));
            }
            match mode {
                Mode::Greedy => self.push(Kind::Resume, inst.next, position, 0)?,
                Mode::Lazy => {
                    self.push(Kind::Repeat, at, position, count)?;
                    return Ok(On(inst.next, position));
                }
                Mode::Possessive => {}
            }
        }
        self.enter(at, position, count, len)?;
        Ok(On(body, position))
    }

    /// Starts the iteration `count` of a loop.
    fn iterate(&mut self, state: Loop, count: u32, position: usize) -> KernelResult<Way> {
        self.set_slot(state.counter, count)?;
        self.set_slot(state.counter + 1, position as u32)?;
        Ok(On(state.body, position))
    }

    fn choose(
        &mut self,
        program: &Program,
        at: u32,
        from: u32,
        to: u32,
        position: usize,
    ) -> KernelResult<Way> {
        if from + 1 < to {
            self.push(Kind::Alternative, at, position, from + 1)?;
        }
        Ok(On(program.target(from), position))
    }

    /// Enters a body of the instruction `at`.
    fn enter(&mut self, at: u32, position: usize, state: u32, floor: u32) -> KernelResult<()> {
        let outer = self.body;
        self.body = self.frames.len() as u32;
        self.push_frame(Frame {
            kind: Kind::Body,
            at,
            position: position as u32,
            state,
            floor,
            changes: self.changes.len() as u32,
            outer,
        })
    }

    #[inline(always)]
    fn push(&mut self, kind: Kind, at: u32, position: usize, state: u32) -> KernelResult<()> {
        self.push_frame(Frame {
            kind,
            at,
            position: position as u32,
            state,
            floor: 0,
            changes: self.changes.len() as u32,
            outer: 0,
        })
    }

    /// Keeps the ways of the greedy run `at` from `start` to `position`, which
    /// gives back what comes after `floor`.
    #[inline(always)]
    fn push_run(&mut self, at: u32, start: usize, position: usize, floor: u32) -> KernelResult<()> {
        self.push_frame(Frame {
            kind: Kind::Shrink,
            at,
            position: position as u32,
            state: floor,
            floor: start as u32,
            changes: self.changes.len() as u32,
            outer: 0,
        })
    }

    #[inline(always)]
    fn push_frame(&mut self, frame: Frame) -> KernelResult<()> {
        if self.frames.len() == MAX_FRAMES {
            self.steps = 0;
        }
        Ok(self.frames.push(frame)?)
    }

    #[inline(always)]
    fn set_slot(&mut self, slot: u32, value: u32) -> KernelResult<()> {
        let old = std::mem::replace(&mut self.slots[slot as usize], value);
        self.changes.push(Change { slot, value: old })?;
        Ok(())
    }

    fn capture(&mut self, group: u32, start: usize, end: usize) -> KernelResult<()> {
        self.set_slot(group * 2, start as u32)?;
        self.set_slot(group * 2 + 1, end as u32)
    }

    /// Takes back the changes after the first `keep`, of the slots from `from`
    /// on.
    #[inline(always)]
    fn undo(&mut self, keep: usize, from: u32) {
        for change in self.changes[keep..].iter().rev() {
            if change.slot >= from {
                self.slots[change.slot as usize] = change.value;
            }
        }
        self.changes.truncate(keep);
    }

    #[inline(always)]
    fn spend(&mut self, chars: usize) {
        // a character of a run takes less than a step
        self.steps = self.steps.saturating_sub(chars as u64 / 4);
    }

    fn is_noted(&self, state: Loop, len: usize, position: usize) -> bool {
        state.memo.is_some_and(|memo| {
            let bit = memo as usize * (len + 1) + position;
            self.memo[bit / 64] >> (bit % 64) & 1 != 0
        })
    }

    fn note(&mut self, state: Loop, len: usize, position: usize) -> KernelResult<()> {
        if let Some(memo) = state.memo {
            let bit = memo as usize * (len + 1) + position;
            self.memo[bit / 64] |= 1 << (bit % 64);
            self.noted.push(bit)?;
        }
        Ok(())
    }

    fn holds<T: Text>(&mut self, assert: Assert, text: T, at: usize) -> bool {
        match assert {
            Assert::Start => at == 0,
            Assert::End => at == text.len(),
            Assert::LineStart { is_unix } => {
                if at == text.len() {
                    // not even after a line that ends the text
                    return false;
                }
                at == 0
                    || match char::from_u32(text.unit(at - 1)) {
                        Some('\n') => true,
                        Some('\r') if !is_unix => text.unit(at) != '\n' as u32,
                        Some('\u{85}' | '\u{2028}' | '\u{2029}') => !is_unix,
                        _ => false,
                    }
            }
            Assert::LineEnd { is_unix, is_multiline } => {
                is_line_end(text, at, is_unix, is_multiline)
            }
            Assert::Resume => at == self.resume as usize,
            Assert::Boundary { is_negated, is_unicode } => {
                let mut is_word = |code: u32, start: usize| {
                    if is_unicode {
                        return is_in(&UNICODE_WORD, code);
                    }
                    is_in(unicode::WORD, code)
                        || code >= 0x300 && is_in(&unicode::MARKS, code) && {
                            let (has_base, read) = find_base(text, start);
                            self.spend(read);
                            has_base
                        }
                };
                let left = at > 0 && is_word(text.code_before(at).0, at - 1);
                let right = at < text.len() && is_word(text.code_at(at).0, at);
                (left != right) != is_negated
            }
            Assert::GraphemeBoundary => {
                if at == 0 || at == text.len() {
                    return true;
                }
                let last = self.last as usize;
                if text.code_before(at + 1).1 == 2 || last > at {
                    return false;
                }
                let end = next_boundary(text, last);
                self.spend(end - last);
                end <= at
            }
        }
    }
}

/// Whether `$` holds at `at`.
pub fn is_line_end(text: impl Text, at: usize, is_unix: bool, is_multiline: bool) -> bool {
    let rest = text.len() - at;
    if rest == 0 {
        return true;
    }
    let is_pair = |at: usize| {
        text.unit(at) == '\r' as u32 && at + 1 < text.len() && text.unit(at + 1) == '\n' as u32
    };
    if !is_multiline && rest > 1 && (is_unix || rest > 2 || !is_pair(at)) {
        return false;
    }
    match char::from_u32(text.unit(at)) {
        Some('\n') => is_unix || at == 0 || !is_pair(at - 1),
        Some('\r' | '\u{85}' | '\u{2028}' | '\u{2029}') => !is_unix,
        _ => false,
    }
}

static UNICODE_WORD: LazyLock<Vec<(u32, u32)>> =
    LazyLock::new(|| unicode::unicode_word().into_ranges());

/// `Pattern.hasBaseCharacter`: whether a letter or a digit is before the marks
/// that end at `at`, and the characters it read to know.
fn find_base(text: impl Text, at: usize) -> (bool, usize) {
    for start in (0..=at).rev() {
        let (code, _) = text.code_at(start);
        let is_base = unicode::is_letter_or_digit(code);
        if is_base || !is_in(&unicode::MARKS, code) {
            return (is_base, at - start);
        }
    }
    (false, at)
}

/// Whether the `len` units at `at` repeat those at `group`.
fn is_repeated(text: impl Text, group: usize, at: usize, len: usize, fold: Fold) -> bool {
    if fold == Fold::None {
        return (0..len).all(|index| text.unit(group + index) == text.unit(at + index));
    }
    let is_equal = |a: u32, b: u32| {
        a == b
            || match fold {
                Fold::Unicode => {
                    let (a, b) = (unicode::upper(a), unicode::upper(b));
                    a == b || unicode::lower(a) == unicode::lower(b)
                }
                _ => unicode::lower_ascii(a) == unicode::lower_ascii(b),
            }
    };
    let (mut a, mut b) = (at, group);
    let mut index = 0;
    // of two characters of other lengths, the one at `at` counts
    let mut chars = len;
    while index < chars {
        let (code, units) = text.code_at(a);
        let (other, other_units) = text.code_at(b);
        if !is_equal(code, other) {
            return false;
        }
        a += units;
        b += other_units;
        chars -= units - 1;
        index += 1;
    }
    true
}

/// `Pattern.countChars`: the units of the `chars` characters after `at`, or of
/// those before it when `chars` is negative.
fn count_units(text: impl Text, at: usize, chars: i32) -> i32 {
    let mut end = at;
    let mut left = chars.unsigned_abs();
    if chars == i32::MIN {
        // its negative overflows in Java
        return 0;
    }
    while left > 0 {
        left -= 1;
        end = match chars > 0 {
            true if end < text.len() => end + text.code_at(end).1,
            false if end > 0 => end - text.code_before(end).1,
            _ => break,
        };
    }
    end.abs_diff(at) as i32
}
