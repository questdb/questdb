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

//! The order in which a driver evaluates the conjuncts of a filter.
//!
//! The best order depends on what a conjunct costs a row and on how many rows
//! it drops, and on the data. Nobody knows either before the rows come, so a
//! driver measures both while it filters: it times one conjunct of a batch,
//! works out from the times which two neighbours would do better in the other
//! order, has them change places, and measures them again. They change back
//! when the rows take no less time.
//!
//! - *The clock.* Every other batch at most times one conjunct, with two reads.
//!   Once no pair promises a gain the clock rests, longer each time.
//! - *What may move.* Two neighbours change places only when neither can fail
//!   and neither draws a value of its own for each row: no other order lets
//!   a row fail that did not, spares one that did, or draws other numbers.
//! - *What evaluates neighbouring rows.* Light conjuncts still gain from
//!   running more-selective predicates first: an empty chunk stops before
//!   reading later columns, and a sparse survivor set switches later conjuncts
//!   to row-indexed evaluation.
//! - *What a wrong guess costs.* A pair changes places only when the times
//!   measured promise a gain, so conjuncts in their best order stay there. A
//!   guess can be wrong where few rows reached a conjunct. The first batch timed
//!   after the change tells, and ends the trial.
//!
//! Each driver learns for itself, and keeps what it learnt for as long as it
//! keeps its state.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;

/// The batches that time a conjunct before its cost counts. The fastest tells
/// the cost: the others may count the time of whatever interrupted them.
const SAMPLES: u32 = 4;
/// About what it takes to evaluate a conjunct for no rows and to read the clock,
/// which says nothing about what more rows cost.
const CALL_NANOS: f64 = 64.0;
/// The part of the current cost that another order has to stay below to be
/// tried.
const PROMISE: f64 = 0.875;
/// The batches without the clock after a round that moved a conjunct. Each round
/// that moves none doubles them, up to [`MAX_REST`].
const MIN_REST: u32 = 64;
const MAX_REST: u32 = 1024;

/// What the program knows of a conjunct.
#[derive(Copy, Clone, Debug)]
pub struct Traits {
    /// Whether the conjunct may change places with a neighbour that may too.
    pub is_movable: bool,
    /// Whether the conjunct evaluates only the rows that every conjunct before it
    /// kept, rather than those its predecessor evaluated.
    pub is_narrowing: bool,
    /// Approximate byte width per row of the column(s) the conjunct reads (used to weigh
    /// memory bandwidth against selectivity when ordering light conjuncts).
    pub width: u8,
}

struct Conjunct {
    traits: Traits,
    /// The nanoseconds a row takes that the conjunct evaluates, NaN before the
    /// first measurement.
    cost: f64,
    /// The part of the rows it evaluates that it keeps.
    share: f64,
    /// The conjunct in front of which it did no better in this round.
    refused: Option<u16>,
}

#[derive(Copy, Clone, Debug)]
enum Phase {
    /// No batch reads the clock, for the number of batches.
    Rest(u32),
    /// The conjunct at the place is timed.
    Measure(usize),
    /// The conjuncts at two places changed them, and the one at `at` is timed.
    Trial {
        first: usize,
        second: usize,
        at: usize,
        /// The cost of the run before the change.
        before: f64,
    },
}

/// The times of the conjunct that is measured.
#[derive(Copy, Clone)]
struct Sample {
    count: u32,
    cost: f64,
    rows: u64,
    kept: u64,
}

impl Sample {
    const NONE: Self = Self { count: 0, cost: f64::INFINITY, rows: 0, kept: 0 };
}

/// The order of the conjuncts of a filter, by their indexes in the order of the
/// query.
pub struct Adaptive {
    conjuncts: AcVec<Conjunct>,
    order: AcVec<u16>,
    /// The conjuncts that the batches do not evaluate, a bit for each of the first
    /// 64.
    skipped: u64,
    phase: Phase,
    /// Whether the last batch read the clock.
    has_timed: bool,
    sample: Sample,
    rest: u32,
    /// Whether two conjuncts changed places for good in this round.
    has_moved: bool,
}

impl Adaptive {
    pub fn new(
        conjuncts: impl ExactSizeIterator<Item = Traits>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut own = AcVec::with_capacity_in(conjuncts.len(), allocator.clone())?;
        let mut order = AcVec::with_capacity_in(conjuncts.len(), allocator.clone())?;
        for (at, traits) in conjuncts.enumerate() {
            own.push(Conjunct {
                traits,
                cost: f64::NAN,
                share: f64::NAN,
                refused: None,
            })?;
            order.push(at as u16)?;
        }
        let mut adaptive = Self {
            conjuncts: own,
            order,
            skipped: 0,
            phase: Phase::Rest(u32::MAX),
            has_timed: false,
            sample: Sample::NONE,
            rest: MIN_REST,
            has_moved: false,
        };
        adaptive.start_round();
        Ok(adaptive)
    }

    /// The conjuncts in the order in which a batch evaluates them.
    pub fn order(&self) -> &[u16] {
        &self.order
    }

    #[cfg(test)]
    pub fn is_measuring(&self) -> bool {
        !matches!(self.phase, Phase::Rest(_))
    }

    /// Starts a batch that evaluates every conjunct but those of `skipped`, and
    /// returns the place in the order of the conjunct to time, if any.
    pub fn next(&mut self, skipped: u64) -> Option<usize> {
        if skipped != self.skipped {
            self.skipped = skipped;
            self.rest = MIN_REST;
            self.start_round();
        }
        if let Phase::Rest(batches) = &mut self.phase {
            // a filter with no two conjuncts to choose from rests for good
            if *batches == u32::MAX {
                return None;
            }
            if *batches > 0 {
                *batches -= 1;
                return None;
            }
            self.start_round();
        }
        self.has_timed = !self.has_timed;
        match self.phase {
            _ if !self.has_timed => None,
            Phase::Rest(_) => None,
            Phase::Measure(at) | Phase::Trial { at, .. } => Some(at),
        }
    }

    /// Tells that the conjunct at the place [`Adaptive::next`] returned took
    /// `nanos` nanoseconds for `rows` rows, of which it keeps `kept`.
    pub fn record(&mut self, rows: usize, kept: usize, nanos: u64) {
        if rows == 0 {
            return;
        }
        let cost = (nanos as f64 - CALL_NANOS).max(0.0) / rows as f64;
        self.sample = Sample {
            count: self.sample.count + 1,
            cost: self.sample.cost.min(cost),
            rows: self.sample.rows + rows as u64,
            kept: self.sample.kept + kept as u64,
        };
        let is_measured = self.sample.count == SAMPLES;
        match self.phase {
            Phase::Rest(_) => {}
            Phase::Measure(at) if is_measured => {
                self.learn(at);
                match self.next_measured(at + 1) {
                    Some(next) => self.phase = Phase::Measure(next),
                    None => self.choose(),
                }
            }
            Phase::Measure(_) => {}
            Phase::Trial { first, second, at, before } => {
                let known = self.stats(at);
                self.learn_from(at, self.sample);
                if self.cost_from(first) >= before {
                    // the conjunct that moved to the front keeps its measurement,
                    // as more rows reached it there
                    if at == second {
                        self.set_stats(at, known);
                    }
                    self.order.swap(first, second);
                    let [front, back] = self.pair(first, second);
                    self.conjuncts[back as usize].refused = Some(front);
                    self.choose();
                } else if !is_measured {
                    self.set_stats(at, known);
                } else if at == first {
                    self.sample = Sample::NONE;
                    self.phase = Phase::Trial { first, second, at: second, before };
                } else {
                    self.has_moved = true;
                    self.choose();
                }
            }
        }
    }

    fn start_round(&mut self) {
        self.has_moved = false;
        self.sample = Sample::NONE;
        for conjunct in self.conjuncts.iter_mut() {
            conjunct.refused = None;
        }
        self.phase = match self.next_measured(0) {
            Some(at) => Phase::Measure(at),
            None => Phase::Rest(u32::MAX),
        };
    }

    /// Has the two neighbours change places that promise the most from it, or ends
    /// the round when none does.
    fn choose(&mut self) {
        self.sample = Sample::NONE;
        // Order adjacent light (`!is_narrowing`) conjuncts by cache-line footprint
        // `F = sum_i min(kept_before[i] * 64, width[i])`, breaking ties when both orders stay
        // dense via Smith's rule `width / (1 - share)`. Every swap strictly decreases `(F, G)`
        // lexicographically where `G = sum_i width[i] * kept_before[i]`, guaranteeing convergence.
        let max_passes = self.order.len().saturating_mul(self.order.len()).max(1);
        for _ in 0..max_passes {
            let mut swapped = false;
            let mut kept_in = 1.0_f64;
            for first in 0..self.order.len() {
                if self.is_skipped(self.order[first]) {
                    continue;
                }
                if let Some(second) = self.next_movable(first) {
                    let is_free = !self.is_narrowing(first) && !self.is_narrowing(second);
                    if is_free {
                        let s1 = self.stats(first).1;
                        let s2 = self.stats(second).1;
                        let w1 = self.width(first);
                        let w2 = self.width(second);
                        if should_swap_light(kept_in, w1, s1, w2, s2) {
                            self.order.swap(first, second);
                            swapped = true;
                            self.has_moved = true;
                        }
                    }
                }
                let share = self.stats(first).1;
                if share.is_finite() {
                    kept_in *= share;
                }
            }
            if !swapped {
                break;
            }
        }
        let mut best = (PROMISE, None);
        for first in 0..self.order.len() {
            let Some(second) = self.neighbour(first) else {
                continue;
            };
            let [front, back] = self.pair(first, second);
            if self.conjuncts[back as usize].refused == Some(front) {
                continue;
            }
            let before = self.cost_from(first);
            self.order.swap(first, second);
            let part = self.cost_from(first) / before;
            self.order.swap(first, second);
            // a part of an unknown cost compares as false
            if part < best.0 {
                best = (part, Some((first, second, before)));
            }
        }
        self.phase = match best.1 {
            Some((first, second, before)) => {
                self.order.swap(first, second);
                Phase::Trial { first, second, at: first, before }
            }
            None => {
                self.rest = if self.has_moved {
                    MIN_REST
                } else {
                    (2 * self.rest).min(MAX_REST)
                };
                Phase::Rest(self.rest)
            }
        };
    }

    /// The nanoseconds that a row takes which reaches the place `first`, in it and
    /// in the places after it up to one that keeps its place. What the places
    /// before it do is the same in every order of the others.
    fn cost_from(&self, first: usize) -> f64 {
        // the parts of the rows that the last conjunct evaluated, and that every
        // one kept
        let (mut evaluated, mut kept) = (1.0, 1.0);
        let mut cost = 0.0;
        let mut at = Some(first);
        while let Some(place) = at {
            let conjunct = &self.conjuncts[self.order[place] as usize];
            if conjunct.traits.is_narrowing {
                evaluated = kept;
            }
            cost += evaluated * conjunct.cost;
            kept *= conjunct.share;
            at = self.next_movable(place);
        }
        cost
    }

    fn is_skipped(&self, conjunct: u16) -> bool {
        conjunct < 64 && self.skipped >> conjunct & 1 != 0
    }

    /// The place of the next conjunct the batches evaluate after that at `place`,
    /// when both may move and so may those between them.
    fn next_movable(&self, place: usize) -> Option<usize> {
        let is_movable =
            |place: usize| self.conjuncts[self.order[place] as usize].traits.is_movable;
        if self.is_skipped(self.order[place]) || !is_movable(place) {
            return None;
        }
        (place + 1..self.order.len())
            .take_while(|&next| is_movable(next))
            .find(|&next| !self.is_skipped(self.order[next]))
    }

    /// As [`Adaptive::next_movable`], when the order of the two makes a difference.
    fn neighbour(&self, place: usize) -> Option<usize> {
        self.next_movable(place)
            .filter(|&next| self.is_narrowing(place) || self.is_narrowing(next))
    }

    fn is_narrowing(&self, place: usize) -> bool {
        self.conjuncts[self.order[place] as usize]
            .traits
            .is_narrowing
    }

    fn width(&self, place: usize) -> f64 {
        self.conjuncts[self.order[place] as usize]
            .traits
            .width
            .max(1) as f64
    }

    /// The first place from `from` on whose conjunct moves with at least one other conjunct:
    /// even light conjuncts benefit from ordering more-selective predicates earlier so empty
    /// chunks short-circuit and sparse batches narrow before reading later columns.
    fn next_measured(&self, from: usize) -> Option<usize> {
        let mut start = 0;
        while start < self.order.len() {
            // the places of a run, which starts anywhere
            let mut run = (start, 0usize);
            let mut at = Some(start);
            while let Some(place) = at {
                run = (place, run.1 + 1);
                at = self.next_movable(place);
            }
            let (end, count) = run;
            if count > 1 && end >= from {
                return (from.max(start)..=end).find(|&place| !self.is_skipped(self.order[place]));
            }
            start = end + 1;
        }
        None
    }

    fn pair(&self, first: usize, second: usize) -> [u16; 2] {
        [self.order[first], self.order[second]]
    }

    /// Ends the measurement of the conjunct at `place`.
    fn learn(&mut self, place: usize) {
        self.learn_from(place, self.sample);
        self.sample = Sample::NONE;
    }

    fn learn_from(&mut self, place: usize, sample: Sample) {
        self.set_stats(
            place,
            (sample.cost, sample.kept as f64 / sample.rows as f64),
        );
    }

    fn stats(&self, place: usize) -> (f64, f64) {
        let conjunct = &self.conjuncts[self.order[place] as usize];
        (conjunct.cost, conjunct.share)
    }

    fn set_stats(&mut self, place: usize, (cost, share): (f64, f64)) {
        let conjunct = &mut self.conjuncts[self.order[place] as usize];
        conjunct.cost = cost;
        conjunct.share = share;
    }
}

/// Whether swapping two adjacent light conjuncts `(w1, s1)` and `(w2, s2)` at incoming survival
/// fraction `kept_in` strictly reduces expected cache-line footprint (or Smith's rule cost per
/// dropped row when both orders stay dense).
#[inline]
fn should_swap_light(kept_in: f64, w1: f64, s1: f64, w2: f64, s2: f64) -> bool {
    if !s1.is_finite() || !s2.is_finite() {
        return false;
    }
    const CACHE_LINE_BYTES: f64 = 64.0;
    let before = (kept_in * CACHE_LINE_BYTES).min(w1) + (kept_in * s1 * CACHE_LINE_BYTES).min(w2);
    let after = (kept_in * CACHE_LINE_BYTES).min(w2) + (kept_in * s2 * CACHE_LINE_BYTES).min(w1);
    if after < PROMISE * before {
        return true;
    }
    if after <= before {
        return w2 * (1.0 - s1) < PROMISE * w1 * (1.0 - s2);
    }
    false
}
