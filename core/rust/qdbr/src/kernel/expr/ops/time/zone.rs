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

//! Time zones: the offsets Java's `TimeZoneRules` compute, for the precisions
//! of time.
//!
//! The rules are the JVM's: Java passes those of every zone it knows once per
//! process ([`super::locale`]), as the seconds of their transitions, so that no
//! database of the engine's own can differ from it.
//!
//! [`Rules`] ports `AbstractTimeZoneRules`, one instant at a time, and is
//! what the zone means. No kernel evaluates it per row: between two
//! transitions, each of the functions a kernel needs adds a constant to its
//! instant or returns one, so [`Steps`] tabulates it over the years in
//! common use, and maps a vector of instants with a few loads each. The rare
//! instant outside of the table asks the rules.

use std::simd::cmp::{SimdOrd, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Mask, Select};

use crate::kernel::expr::ops::kernels::{gather, splat, ALL_LANES, LANES, V};
use crate::kernel::expr::ops::time::calendar::{Lanes, Micros, Nanos};
use crate::kernel::expr::ops::time::scalar::{
    day_of_week, days_before_month, days_in_month, is_leap_year, Date, Millis, Scale,
};

/// How the local time of a [`Transition`] of the last rules is defined.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum Definition {
    Utc,
    Standard,
    Wall,
}

/// `TransitionRule`: a change of the offset that recurs every year. The
/// offsets are in seconds.
#[derive(Copy, Clone, Debug)]
pub struct TransitionRule {
    pub before: i32,
    pub after: i32,
    pub standard: i32,
    /// From 1 for Monday, or -1 for the day of the month alone.
    pub day_of_week: i32,
    /// The first day of the month the rule considers, or its distance from
    /// the end, from -1 for the last day.
    pub day_of_month: i32,
    pub month: i32,
    pub is_end_of_day: bool,
    /// The seconds since midnight.
    pub time: i32,
    pub definition: Definition,
}

/// The rules of a zone as `java.time.zone.ZoneRules` holds them, in seconds.
#[derive(Clone, Debug, Default)]
pub struct ZoneRules {
    /// The one offset of a zone that never changes it.
    pub fixed: Option<i32>,
    /// The last standard offset.
    pub standard: i32,
    /// The instants of the transitions, ascending.
    pub transitions: Vec<i64>,
    /// The local time before and after each transition, the lesser first.
    pub local_transitions: Vec<i64>,
    /// The offsets between the transitions, one more than those.
    pub offsets: Vec<i32>,
    /// The changes of each year after the last transition.
    pub rules: Vec<TransitionRule>,
}

/// The transitions of a year.
#[derive(Copy, Clone, Default)]
struct Transition {
    before: i64,
    after: i64,
    instant: i64,
}

/// A zone has two rules, or none; java.time allows 16.
const MAX_RULES: usize = 16;

/// `addClamped`, which never returns NULL.
pub fn add_clamped(a: i64, b: i64) -> i64 {
    a.saturating_add(b).max(i64::MIN + 1)
}

/// `subClamped`, which never returns NULL.
pub fn sub_clamped(a: i64, b: i64) -> i64 {
    a.saturating_sub(b).max(i64::MIN + 1)
}

/// `TimeZoneRules` over the instants of a precision.
pub trait Rules {
    /// `getOffset`: the offset at an instant.
    fn offset(&self, instant: i64) -> i64;

    /// `getLocalOffset`: the offset at a local time, the one before a
    /// transition where that makes the time ambiguous or skips it.
    fn local_offset(&self, local: i64) -> i64;

    /// `getDstGapOffset`: the distance of a skipped local time from the first
    /// one that is skipped with it, or 0.
    fn gap_offset(&self, local: i64) -> i64;

    /// `getNextDST`: the next transition after an instant, or the largest
    /// LONG.
    fn next_transition(&self, instant: i64) -> i64;

    /// `getFirstInstantAtOrAfter`: the first instant whose local time is not
    /// before `local`.
    fn first_instant(&self, local: i64) -> i64 {
        sub_clamped(
            local,
            self.gap_offset(local)
                .wrapping_add(self.local_offset(local)),
        )
    }

    /// `getWallClockHighWater`: the latest local time up to an instant.
    fn high_water(&self, instant: i64) -> i64 {
        let offset = self.offset(instant);
        let Some(local) = instant.checked_add(offset) else {
            return if offset < 0 { i64::MIN + 1 } else { i64::MAX };
        };
        if local == i64::MIN {
            return i64::MIN + 1;
        }
        let first = self.local_offset(local);
        if first <= offset {
            return local;
        }
        // the local time repeats: that of the next transition is the latest
        match self.next_transition(sub_clamped(local, first)) {
            i64::MAX => i64::MAX,
            next => add_clamped(next, first - 1),
        }
    }
}

/// `AbstractTimeZoneRules` in the precision `S`.
pub struct ScaledRules<S> {
    fixed: Option<i64>,
    transitions: Vec<i64>,
    local_transitions: Vec<i64>,
    offsets: Vec<i64>,
    rules: Vec<TransitionRule>,
    scale: std::marker::PhantomData<S>,
}

impl<S: Scale> ScaledRules<S> {
    fn new(rules: &ZoneRules) -> Self {
        let scaled = |seconds: &Vec<i64>| {
            seconds
                .iter()
                .map(|second| second.wrapping_mul(S::SECOND))
                .collect()
        };
        let mut offsets: Vec<i64> = rules
            .offsets
            .iter()
            .map(|&offset| offset as i64 * S::SECOND)
            .collect();
        // every index of a transition has an offset before and after it
        offsets.resize(rules.transitions.len() + 1, 0);
        Self {
            fixed: rules.fixed.map(|offset| offset as i64 * S::SECOND),
            transitions: scaled(&rules.transitions),
            local_transitions: scaled(&rules.local_transitions),
            offsets,
            rules: rules.rules.iter().take(MAX_RULES).copied().collect(),
            scale: std::marker::PhantomData,
        }
    }

    /// The last of the transitions that are not computed by rules.
    fn cutoff(&self) -> i64 {
        self.transitions.last().copied().unwrap_or(-1)
    }

    fn local_cutoff(&self) -> i64 {
        self.local_transitions.last().copied().unwrap_or(-1)
    }

    fn last_offset(&self) -> i64 {
        self.offsets.last().copied().unwrap_or(0)
    }

    /// The number of `values` up to `value`, the first of equal ones alone:
    /// one more than the index `LongList.binarySearch` leads to.
    fn position(values: &[i64], value: i64) -> usize {
        let at = values.partition_point(|&other| other < value);
        at + (values.get(at) == Some(&value)) as usize
    }

    /// `computeTransitions`, which adds up in wrapping arithmetic.
    fn transitions_of(&self, year: i32, out: &mut [Transition; MAX_RULES]) -> usize {
        let is_leap = is_leap_year(year);
        for (rule, out) in self.rules.iter().zip(out.iter_mut()) {
            let day_of_month = if rule.day_of_month < 0 {
                days_in_month(rule.month, is_leap) + 1 + rule.day_of_month
            } else {
                rule.day_of_month
            };
            let day = days_before_month(rule.month, is_leap) + day_of_month - 1;
            let mut instant = S::year_start(year)
                .wrapping_add(day as i64 * S::DAY)
                .wrapping_add(rule.time as i64 * S::SECOND);
            if rule.day_of_week > -1 {
                let this = day_of_week(instant.div_euclid(S::DAY));
                let days = if rule.day_of_month < 0 {
                    -(this - rule.day_of_week).rem_euclid(7)
                } else {
                    (rule.day_of_week - this).rem_euclid(7)
                };
                instant = instant.wrapping_add(days as i64 * S::DAY);
            }
            if rule.is_end_of_day {
                instant = instant.wrapping_add(S::DAY);
            }
            let shift = match rule.definition {
                Definition::Utc => rule.before,
                Definition::Standard => rule.before - rule.standard,
                Definition::Wall => 0,
            };
            *out = Transition {
                before: rule.before as i64 * S::SECOND,
                after: rule.after as i64 * S::SECOND,
                instant: instant
                    .wrapping_add(shift as i64 * S::SECOND)
                    .wrapping_sub(rule.before as i64 * S::SECOND),
            };
        }
        self.rules.len()
    }

    /// `getOffset`.
    fn offset(&self, instant: i64) -> i64 {
        if let Some(offset) = self.fixed {
            return offset;
        }
        if instant <= self.cutoff() {
            return self.offsets[Self::position(&self.transitions, instant)];
        }
        if self.rules.is_empty() {
            return self.last_offset();
        }
        self.rule_offset(instant, Date::of::<S>(instant).year)
    }

    /// `offsetFromRules`.
    fn rule_offset(&self, instant: i64, year: i32) -> i64 {
        let mut transitions = Default::default();
        let count = self.transitions_of(year, &mut transitions);
        let mut offset = 0;
        for transition in &transitions[..count] {
            if instant < transition.instant {
                return transition.before;
            }
            offset = transition.after;
        }
        offset
    }

    /// `getOffset(epoch, year)`, of a year that need not be that of the
    /// instant: the parsers pass the year they read.
    fn offset_in_year(&self, instant: i64, year: i32) -> i64 {
        if self.fixed.is_some() || instant <= self.cutoff() || self.rules.is_empty() {
            self.offset(instant)
        } else {
            self.rule_offset(instant, year)
        }
    }

    /// `getLocalOffset`.
    fn local_offset(&self, local: i64) -> i64 {
        if let Some(offset) = self.fixed {
            return offset;
        }
        if local <= self.local_cutoff() {
            let position = Self::position(&self.local_transitions, local);
            // from the later local time of a transition on, its offset holds
            return self.offsets.get(position / 2).copied().unwrap_or(0);
        }
        if self.rules.is_empty() {
            return self.last_offset();
        }
        let mut transitions = Default::default();
        let count = self.transitions_of(Date::of::<S>(local).year, &mut transitions);
        let mut offset = 0;
        for transition in &transitions[..count] {
            let start = transition.instant.wrapping_add(transition.before);
            let gap = (transition.after - transition.before).max(0);
            if local < start || local < start.wrapping_add(gap) {
                return transition.before;
            }
            offset = transition.after;
        }
        offset
    }

    /// `getDstGapOffset`.
    fn gap_offset(&self, local: i64) -> i64 {
        if self.fixed.is_some() {
            return 0;
        }
        if local <= self.local_cutoff() {
            let position = Self::position(&self.local_transitions, local);
            let is_inside = position % 2 == 1
                && matches!(
                    (self.offsets.get(position / 2), self.offsets.get(position / 2 + 1)),
                    (Some(before), Some(after)) if before < after
                );
            return if is_inside {
                local.wrapping_sub(self.local_transitions[position - 1])
            } else {
                0
            };
        }
        if self.rules.is_empty() {
            return 0;
        }
        let mut transitions = Default::default();
        let count = self.transitions_of(Date::of::<S>(local).year, &mut transitions);
        for transition in &transitions[..count] {
            let start = transition.instant.wrapping_add(transition.before);
            if local >= start && local < transition.instant.wrapping_add(transition.after) {
                return local.wrapping_sub(start);
            }
        }
        0
    }

    /// `getNextDST`.
    fn next_transition(&self, instant: i64) -> i64 {
        if self.fixed.is_some() {
            return i64::MAX;
        }
        if instant < self.cutoff() {
            let position = Self::position(&self.transitions, instant);
            return self.transitions.get(position).copied().unwrap_or(i64::MAX);
        }
        if self.rules.is_empty() {
            return i64::MAX;
        }
        let year = Date::of::<S>(instant).year;
        let mut transitions = Default::default();
        let count = self.transitions_of(year, &mut transitions);
        for transition in &transitions[..count] {
            if instant < transition.instant {
                return transition.instant;
            }
        }
        self.transitions_of(year + 1, &mut transitions);
        transitions[0].instant
    }

    /// `getFirstInstantAtOrAfter` of the zone `zone`, whose rules these are.
    fn first_instant(&self, zone: &impl Rules, local: i64) -> i64 {
        if let Some(offset) = self.fixed {
            return sub_clamped(local, offset);
        }
        if self.rules.is_empty() || local <= self.local_cutoff() {
            return sub_clamped(
                local,
                zone.gap_offset(local)
                    .wrapping_add(zone.local_offset(local)),
            );
        }
        let mut transitions = Default::default();
        let count = self.transitions_of(Date::of::<S>(local).year, &mut transitions);
        let mut offset = 0;
        for transition in &transitions[..count] {
            if local < transition.instant.wrapping_add(transition.before) {
                return sub_clamped(local, transition.before);
            }
            if local < transition.instant.wrapping_add(transition.after) {
                return transition.instant;
            }
            offset = transition.after;
        }
        sub_clamped(local, offset)
    }
}

/// `TimeZoneRulesMicros` and `TimeZoneRulesMillis`.
impl<S: Scale> Rules for ScaledRules<S> {
    fn offset(&self, instant: i64) -> i64 {
        self.offset(instant)
    }

    fn local_offset(&self, local: i64) -> i64 {
        self.local_offset(local)
    }

    fn gap_offset(&self, local: i64) -> i64 {
        self.gap_offset(local)
    }

    fn next_transition(&self, instant: i64) -> i64 {
        self.next_transition(instant)
    }

    fn first_instant(&self, local: i64) -> i64 {
        self.first_instant(self, local)
    }
}

/// `TimeZoneRulesNanos`, which computes the last years of the nanoseconds in
/// microseconds, whose transitions do not wrap there.
pub struct NanosRules {
    lower: ScaledRules<Nanos>,
    upper: ScaledRules<Micros>,
}

/// The first instant of 2261.
const UPPER_RANGE: i64 = 9_183_110_400_000_000_000;
const MICRO: i64 = 1000;

impl Rules for NanosRules {
    fn offset(&self, instant: i64) -> i64 {
        if instant < UPPER_RANGE {
            self.lower.offset(instant)
        } else {
            self.upper.offset(instant.div_euclid(MICRO)) * MICRO
        }
    }

    fn local_offset(&self, local: i64) -> i64 {
        if local < UPPER_RANGE {
            self.lower.local_offset(local)
        } else {
            self.upper.local_offset(local.div_euclid(MICRO)) * MICRO
        }
    }

    fn gap_offset(&self, local: i64) -> i64 {
        if local < UPPER_RANGE {
            return self.lower.gap_offset(local);
        }
        let (micros, rest) = (local.div_euclid(MICRO), local.rem_euclid(MICRO));
        let gap = self.upper.gap_offset(micros);
        if gap == 0 && (rest == 0 || self.upper.gap_offset(micros + 1) == 0) {
            0
        } else {
            gap * MICRO + rest
        }
    }

    fn next_transition(&self, instant: i64) -> i64 {
        if instant < UPPER_RANGE {
            self.lower.next_transition(instant)
        } else {
            self.upper
                .next_transition(instant.div_euclid(MICRO))
                .saturating_mul(MICRO)
        }
    }

    fn first_instant(&self, local: i64) -> i64 {
        if local < UPPER_RANGE {
            self.lower.first_instant(self, local)
        } else {
            sub_clamped(
                local,
                self.gap_offset(local)
                    .wrapping_add(self.local_offset(local)),
            )
        }
    }
}

/// How a function of [`Steps`] maps the instants from the start of its piece
/// on: `instant & keep`, plus `add`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
struct Piece {
    start: i64,
    keep: i64,
    add: i64,
}

/// A function of instants that, between its breaks, adds a constant or is
/// one, as a table.
///
/// The instants divide into buckets of equal length, each of which knows the
/// piece it starts in. A bucket that holds the starts of further pieces takes
/// a comparison for each, [`Steps::probes`] at most.
pub struct Steps {
    /// The instants the table covers, from `from` to `to`, exclusive.
    from: i64,
    to: i64,
    /// Where the first bucket starts; the instants before it are in the first
    /// piece.
    base: i64,
    shift: u32,
    probes: usize,
    first: Vec<u32>,
    starts: Vec<i64>,
    keep: Vec<i64>,
    add: Vec<i64>,
}

/// The most buckets of a table, some 25 days each for four centuries.
const MAX_BUCKETS: u64 = 1 << 13;

impl Steps {
    /// The table of `f` from `from` to `to`, exclusive. `breaks` holds where
    /// `f` may start another piece; the others are found by bisection.
    fn new(from: i64, to: i64, breaks: impl Iterator<Item = i64>, f: impl Fn(i64) -> i64) -> Self {
        let mut breaks: Vec<i64> = breaks.filter(|&at| from < at && at < to).collect();
        breaks.push(from);
        breaks.sort_unstable();
        breaks.dedup();
        let mut pieces = Vec::with_capacity(breaks.len());
        for (index, &start) in breaks.iter().enumerate() {
            let end = breaks.get(index + 1).copied().unwrap_or(to);
            Self::add_pieces(start, end - 1, &f, &mut pieces);
        }
        let base = pieces.get(1).unwrap_or(&pieces[0]).start;
        let last = pieces[pieces.len() - 1].start;
        let span = last.wrapping_sub(base) as u64;
        let mut shift = 0;
        while span >> shift >= MAX_BUCKETS {
            shift += 1;
        }
        let first: Vec<u32> = (0..=span >> shift)
            .map(|bucket| {
                // `bucket << shift <= span = last - base` as unsigned integers, so adding it
                // mod 2^64 yields the exact signed instant in `base..=last` even when
                // `base < 0 < last` and `span > i64::MAX as u64`.
                let start = base.wrapping_add_unsigned(bucket << shift);
                pieces.partition_point(|piece| piece.start <= start) as u32 - 1
            })
            .collect();
        let probes = (0..first.len())
            .map(|bucket| {
                let last = first
                    .get(bucket + 1)
                    .copied()
                    .unwrap_or(pieces.len() as u32 - 1);
                (last - first[bucket]) as usize
            })
            .max()
            .unwrap_or(0);
        // no instant reaches the end
        let end = [i64::MAX];
        Self {
            from,
            to,
            base,
            shift,
            probes,
            first,
            starts: pieces.iter().map(|piece| piece.start).chain(end).collect(),
            keep: pieces.iter().map(|piece| piece.keep).collect(),
            add: pieces.iter().map(|piece| piece.add).collect(),
        }
    }

    /// Appends the pieces of `f` from `start` to `end`, inclusive.
    fn add_pieces(start: i64, end: i64, f: &impl Fn(i64) -> i64, pieces: &mut Vec<Piece>) {
        let middle = start.midpoint(end);
        let probes = [start, middle, end];
        let shifted = Piece { start, keep: -1, add: f(start).wrapping_sub(start) };
        let constant = Piece { start, keep: 0, add: f(start) };
        let fits = |piece: &Piece| {
            probes
                .iter()
                .all(|&at| f(at) == (at & piece.keep).wrapping_add(piece.add))
        };
        let Some(piece) = [shifted, constant].into_iter().find(fits) else {
            Self::add_pieces(start, middle, f, pieces);
            Self::add_pieces(middle + 1, end, f, pieces);
            return;
        };
        match pieces.last() {
            Some(last) if (last.keep, last.add) == (piece.keep, piece.add) => {}
            _ => pieces.push(piece),
        }
    }

    /// If every instant in `min..=max` lies inside the table and within a single
    /// piece, returns `(keep, add)` such that `f(x) == (x & keep).wrapping_add(add)`
    /// holds across the whole range with no DST transition or break inside it.
    #[inline]
    pub fn uniform_piece(&self, min: i64, max: i64) -> Option<(i64, i64)> {
        if min < self.from || max >= self.to || min > max {
            return None;
        }
        let piece = if min < self.base {
            0
        } else {
            let bucket = (min.wrapping_sub(self.base) as u64 >> self.shift) as usize;
            let mut p = self.first[bucket.min(self.first.len() - 1)] as usize;
            while min >= self.starts[p + 1] {
                p += 1;
            }
            p
        };
        if max < self.starts[piece + 1] {
            Some((self.keep[piece], self.add[piece]))
        } else {
            None
        }
    }

    /// The values of the instants of `x`, and the lanes the table covers; the
    /// others hold any value.
    #[inline(always)]
    pub fn apply(&self, x: V<i64>) -> (V<i64>, Lanes) {
        let is_covered = x.simd_ge(splat(self.from)) & x.simd_lt(splat(self.to));
        let inside = x.simd_clamp(splat(self.from), splat(self.to - 1));
        // instants before the first bucket are in its piece or the one before
        let bucket = (inside.simd_max(splat(self.base)) - splat(self.base)).cast::<u64>()
            >> splat(self.shift as u64);
        let bucket = bucket.simd_min(splat(self.first.len() as u64 - 1));
        let all = Mask::splat(true);
        let first = gather(&self.first, bucket.cast(), all);
        let is_before = inside.simd_lt(splat(self.base));
        let mut piece = is_before.select(splat(0), first.cast::<i64>());
        for _ in 0..self.probes {
            let next = piece + splat(1);
            let start = gather(&self.starts, next.cast(), all);
            piece = (inside.simd_ge(start) & !is_before).select(next, piece);
        }
        let piece = piece.cast::<usize>();
        let keep = gather(&self.keep, piece, all);
        let add = gather(&self.add, piece, all);
        ((x & keep) + add, is_covered)
    }
}

/// The functions of a zone the kernels map vectors of instants with.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum ZoneFn {
    /// An instant to its local time: `t + getOffset(t)`.
    ToLocal,
    /// As [`ZoneFn::ToLocal`], but NULL for a local time before the instants
    /// and the largest LONG for one after them: `shiftWithinRange`.
    ToLocalWithin,
    /// A local time to its instant: `t - getLocalOffset(t)`.
    ToUtc,
    /// A skipped local time to the first one skipped with it: `t -
    /// getDstGapOffset(t)`.
    ToGapStart,
    /// `getWallClockHighWater`.
    HighWater,
    /// `getFirstInstantAtOrAfter`.
    FirstInstant,
}

const ZONE_FNS: usize = 6;

/// The precision of a timestamp whose zones have tables.
pub trait ZoneScale: Scale {
    /// The rules of a zone in the precision.
    type Rules: Rules + Send + Sync;

    fn rules(rules: &ZoneRules) -> Self::Rules;
}

impl ZoneScale for Micros {
    type Rules = ScaledRules<Self>;

    fn rules(rules: &ZoneRules) -> ScaledRules<Self> {
        ScaledRules::new(rules)
    }
}

impl ZoneScale for Nanos {
    type Rules = NanosRules;

    fn rules(rules: &ZoneRules) -> NanosRules {
        NanosRules {
            lower: ScaledRules::new(rules),
            upper: ScaledRules::new(rules),
        }
    }
}

/// A time zone in the precision `S`.
pub struct Zone<S: ZoneScale> {
    rules: S::Rules,
    fixed: Option<i64>,
    standard: i64,
    /// Where a table starts another piece, unless the rules never change.
    breaks: Vec<i64>,
    /// The end of the tables, exclusive.
    to: i64,
    tables: [std::sync::OnceLock<Steps>; ZONE_FNS],
}

/// The years the tables hold the transitions of the last rules for end before
/// this one.
const LAST_YEAR: i32 = 2200;

impl<S: ZoneScale> Zone<S> {
    pub fn new(rules: &ZoneRules) -> Self {
        let scaled = ScaledRules::<S>::new(rules);
        let mut breaks = Vec::new();
        // no offset exceeds 18 hours, so that no sum wraps in between
        let margin = 2 * S::DAY;
        let mut to = i64::MAX - margin;
        for (transition, offsets) in scaled.transitions.iter().zip(scaled.offsets.windows(2)) {
            add_breaks(&mut breaks, *transition, offsets[0], offsets[1]);
        }
        if scaled.fixed.is_none() && !scaled.rules.is_empty() {
            to = to.min(S::year_start(LAST_YEAR));
            let from = Date::of::<S>(scaled.cutoff()).year;
            for year in from..LAST_YEAR {
                breaks.push(S::year_start(year));
                let mut transitions = Default::default();
                let count = scaled.transitions_of(year, &mut transitions);
                for transition in &transitions[..count] {
                    add_breaks(
                        &mut breaks,
                        transition.instant,
                        transition.before,
                        transition.after,
                    );
                }
            }
        }
        Self {
            rules: S::rules(rules),
            fixed: scaled.fixed,
            standard: rules.standard as i64 * S::SECOND,
            breaks,
            to,
            tables: Default::default(),
        }
    }

    /// The offset of a zone that never changes it: `hasFixedOffset`.
    pub fn fixed_offset(&self) -> Option<i64> {
        self.fixed
    }

    /// `getStandardOffset`.
    pub fn standard_offset(&self) -> i64 {
        self.standard
    }

    /// The value of `function` for one instant.
    pub fn at(&self, function: ZoneFn, x: i64) -> i64 {
        let rules = &self.rules;
        match function {
            ZoneFn::ToLocal => x.wrapping_add(rules.offset(x)),
            ZoneFn::ToLocalWithin => {
                let offset = rules.offset(x);
                let beyond = if offset < 0 { i64::MIN } else { i64::MAX };
                x.checked_add(offset).unwrap_or(beyond)
            }
            ZoneFn::ToUtc => x.wrapping_sub(rules.local_offset(x)),
            ZoneFn::ToGapStart => x.wrapping_sub(rules.gap_offset(x)),
            ZoneFn::HighWater => rules.high_water(x),
            ZoneFn::FirstInstant => rules.first_instant(x),
        }
    }

    /// Prepares `function` for [`Zone::map`].
    pub fn table(&self, function: ZoneFn) -> &Steps {
        self.tables[function as usize].get_or_init(|| {
            let from = i64::MIN + 2 * S::DAY;
            Steps::new(from, self.to, self.breaks.iter().copied(), |x| {
                self.at(function, x)
            })
        })
    }

    /// The values of `function`, whose table is `table`, for each instant.
    #[inline(always)]
    pub fn map(&self, table: &Steps, function: ZoneFn, x: V<i64>) -> V<i64> {
        let (values, is_covered) = table.apply(x);
        let open = !is_covered.to_bitmask() & ALL_LANES;
        if open == 0 {
            return values;
        }
        self.map_rest(function, x, values, open)
    }

    /// Computes the lanes `open` from the rules.
    #[cold]
    #[inline(never)]
    fn map_rest(&self, function: ZoneFn, x: V<i64>, values: V<i64>, mut open: u64) -> V<i64> {
        let mut values = values.to_array();
        while open != 0 {
            let lane = open.trailing_zeros() as usize % LANES;
            open &= open - 1;
            values[lane] = self.at(function, x.as_array()[lane]);
        }
        V::from_array(values)
    }
}

/// Adds where the functions of a zone may start another piece around a
/// transition: at the instant, at its local time before and after it, and at
/// the end of the time it repeats.
fn add_breaks(breaks: &mut Vec<i64>, transition: i64, before: i64, after: i64) {
    let ends = [0, before, after, before.saturating_sub(after)];
    breaks.extend(ends.iter().map(|&end| transition.saturating_add(end)));
}

/// The offset of a zone at instants of any precision, as the parsers of
/// formats ask for it: with the year they read.
pub struct ParserZone<S> {
    rules: ScaledRules<S>,
    upper: Option<ScaledRules<Micros>>,
}

impl ParserZone<Millis> {
    pub fn new(rules: &ZoneRules) -> Self {
        Self { rules: ScaledRules::new(rules), upper: None }
    }
}

impl ParserZone<Micros> {
    pub fn new(rules: &ZoneRules) -> Self {
        Self { rules: ScaledRules::new(rules), upper: None }
    }
}

impl ParserZone<Nanos> {
    pub fn new(rules: &ZoneRules) -> Self {
        Self {
            rules: ScaledRules::new(rules),
            upper: Some(ScaledRules::new(rules)),
        }
    }
}

impl<S: Scale> ParserZone<S> {
    /// `getOffset(epoch, year)`.
    pub fn offset(&self, instant: i64, year: i32) -> i64 {
        match &self.upper {
            Some(upper) if instant >= UPPER_RANGE => {
                upper.offset_in_year(instant.div_euclid(MICRO), year) * MICRO
            }
            _ => self.rules.offset_in_year(instant, year),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL_FNS: [ZoneFn; ZONE_FNS] = [
        ZoneFn::ToLocal,
        ZoneFn::ToLocalWithin,
        ZoneFn::ToUtc,
        ZoneFn::ToGapStart,
        ZoneFn::HighWater,
        ZoneFn::FirstInstant,
    ];

    /// Builds local transition pairs matching `java.time.zone.ZoneRules`: lesser local time first.
    fn local_transitions_of(transitions: &[i64], offsets: &[i32]) -> Vec<i64> {
        let mut local = Vec::with_capacity(transitions.len() * 2);
        for (&instant, pair) in transitions.iter().zip(offsets.windows(2)) {
            let a = instant + pair[0] as i64;
            let b = instant + pair[1] as i64;
            local.push(a.min(b));
            local.push(a.max(b));
        }
        local
    }

    /// Realistic US-Eastern-like zone spanning pre-1970 (1883, 1942, 1945) to recurring DST rules
    /// through 2200. In `Nanos`, `last - base` exceeds `i64::MAX`.
    fn us_eastern_rules() -> ZoneRules {
        let transitions = vec![
            -2_717_647_200, // 1883-11-18T17:00:00Z (LMT -> EST)
            -880_218_000,   // 1942-02-09T07:00:00Z (EST -> EWT)
            -765_396_000,   // 1945-09-30T06:00:00Z (EWT -> EST)
            1_173_596_400,  // 2007-03-11T07:00:00Z (EST -> EDT)
            1_194_156_000,  // 2007-11-04T06:00:00Z (EDT -> EST)
        ];
        let offsets = vec![-17_762, -18_000, -14_400, -18_000, -14_400, -18_000];
        let local_transitions = local_transitions_of(&transitions, &offsets);
        ZoneRules {
            fixed: None,
            standard: -18_000,
            transitions,
            local_transitions,
            offsets,
            rules: vec![
                // Spring forward: 2nd Sunday of March at 02:00 wall time (-5h -> -4h)
                TransitionRule {
                    before: -18_000,
                    after: -14_400,
                    standard: -18_000,
                    day_of_week: 7,
                    day_of_month: 8,
                    month: 3,
                    is_end_of_day: false,
                    time: 7_200,
                    definition: Definition::Wall,
                },
                // Fall back: 1st Sunday of November at 02:00 wall time (-4h -> -5h)
                TransitionRule {
                    before: -14_400,
                    after: -18_000,
                    standard: -18_000,
                    day_of_week: 7,
                    day_of_month: 1,
                    month: 11,
                    is_end_of_day: false,
                    time: 7_200,
                    definition: Definition::Wall,
                },
            ],
        }
    }

    /// Zone with only explicit transitions spanning 1900 (`base < 0`) to 2261 (`last > 0`,
    /// near 2262) so `span = last.wrapping_sub(base) as u64 > i64::MAX as u64` without rules.
    fn wide_historical_rules() -> ZoneRules {
        let transitions = vec![
            -2_208_988_800, // 1900-01-01T00:00:00Z
            -946_771_200,   // 1940-01-01T00:00:00Z
            1_710_054_000,  // 2024-03-10T07:00:00Z
            9_209_395_200,  // 2261-11-01T00:00:00Z
        ];
        let offsets = vec![-18_000, -14_400, -18_000, -14_400, -18_000];
        let local_transitions = local_transitions_of(&transitions, &offsets);
        ZoneRules {
            fixed: None,
            standard: -18_000,
            transitions,
            local_transitions,
            offsets,
            rules: Vec::new(),
        }
    }

    fn check_table_matches_scalar<S: ZoneScale>(zone: &Zone<S>, samples: &[i64]) {
        for func in ALL_FNS {
            let table = zone.table(func);
            for chunk in samples.chunks(LANES) {
                let mut lanes = [0i64; LANES];
                lanes[..chunk.len()].copy_from_slice(chunk);
                let got = zone.map(table, func, V::from_array(lanes)).to_array();
                for (lane, &ts) in chunk.iter().enumerate() {
                    let expected = zone.at(func, ts);
                    assert_eq!(got[lane], expected, "func={func:?}, ts={ts}");
                }
            }
        }
    }

    #[test]
    fn nanos_zone_spanning_pre_1970_to_2262_does_not_overflow_and_matches_scalar() {
        let eastern = Zone::<Nanos>::new(&us_eastern_rules());
        let wide = Zone::<Nanos>::new(&wide_historical_rules());

        // Confirm both tables genuinely exercise `span > i64::MAX as u64` (`base < 0`, `last > 0`).
        for zone in [&eastern, &wide] {
            let table = zone.table(ZoneFn::ToLocal);
            assert!(table.base < 0, "expected pre-1970 base, got {}", table.base);
            let last_start = table.starts[table.starts.len() - 2];
            assert!(
                last_start.wrapping_sub(table.base) as u64 > i64::MAX as u64,
                "expected span > i64::MAX, base={}, last={last_start}",
                table.base
            );
        }

        let sec = <Nanos as Scale>::SECOND;
        let hour = <Nanos as Scale>::HOUR;
        let day = <Nanos as Scale>::DAY;

        // 2024-03-10T07:00:00Z: US Eastern spring forward (02:00 -> 03:00 local)
        let spring_utc = 1_710_054_000 * sec;
        // 2024-11-03T06:00:00Z: US Eastern fall back (02:00 -> 01:00 local)
        let fall_utc = 1_730_613_600 * sec;

        let samples = vec![
            i64::MIN,
            i64::MIN + 1,
            i64::MIN + 2 * day - 1,
            i64::MIN + 2 * day,
            -2_717_647_200 * sec - 1,
            -2_717_647_200 * sec,
            -2_717_647_200 * sec + 1,
            -2_208_988_800 * sec,
            -946_771_200 * sec,
            -1,
            0,
            1,
            spring_utc - 1,
            spring_utc,
            spring_utc + 1,
            spring_utc - 5 * hour, // 02:00 local (start of spring-forward gap)
            spring_utc - 5 * hour + 1_000, // inside spring-forward gap
            spring_utc - 4 * hour - 1, // last ns of spring-forward gap
            spring_utc - 4 * hour, // 03:00 local (end of spring-forward gap)
            fall_utc - 1,
            fall_utc,
            fall_utc + 1,
            fall_utc - 5 * hour, // 01:00 local (start of fall-back overlap)
            fall_utc - 4 * hour - 1,
            fall_utc - 4 * hour, // 02:00 local (after fall-back overlap)
            7_258_118_400 * sec - day,
            7_258_118_400 * sec,
            UPPER_RANGE - 1,
            UPPER_RANGE,
            UPPER_RANGE + 1,
            9_209_395_200 * sec - 1,
            9_209_395_200 * sec,
            9_209_395_200 * sec + 1,
            i64::MAX - 2 * day,
            i64::MAX - 1,
            i64::MAX,
        ];

        check_table_matches_scalar(&eastern, &samples);
        check_table_matches_scalar(&wide, &samples);

        // Verify `uniform_piece` works when `min > 0` and `min - base > i64::MAX`.
        let to_local = eastern.table(ZoneFn::ToLocal);
        let far_lo = 7_000_000_000 * sec;
        let far_hi = far_lo + day;
        assert!(far_lo.wrapping_sub(to_local.base) as u64 > i64::MAX as u64);
        let piece = to_local
            .uniform_piece(far_lo, far_hi)
            .expect("one day away from DST should lie in a uniform piece");
        assert_eq!(
            (far_lo & piece.0).wrapping_add(piece.1),
            eastern.at(ZoneFn::ToLocal, far_lo)
        );
        assert_eq!(
            (far_hi & piece.0).wrapping_add(piece.1),
            eastern.at(ZoneFn::ToLocal, far_hi)
        );
        // Straddling the spring-forward transition must return None.
        assert_eq!(
            to_local.uniform_piece(spring_utc - hour, spring_utc + hour),
            None
        );
    }

    #[test]
    fn dst_transitions_match_expected_semantics_in_micros_and_nanos() {
        fn check<S: ZoneScale>() {
            let zone = Zone::<S>::new(&us_eastern_rules());
            let sec = S::SECOND;
            let hour = S::HOUR;
            let day = S::DAY;

            // 2024-03-10T07:00:00Z: spring forward EST (-5h) -> EDT (-4h).
            // Local gap is [02:00, 03:00) = [spring_utc - 5h, spring_utc - 4h).
            let spring_utc = 1_710_054_000 * sec;
            let gap_start = spring_utc - 5 * hour;
            let gap_mid = gap_start + 30 * S::MINUTE;
            let gap_end = spring_utc - 4 * hour;

            assert_eq!(zone.at(ZoneFn::ToLocal, spring_utc - 1), gap_start - 1);
            assert_eq!(zone.at(ZoneFn::ToLocal, spring_utc), gap_end);
            assert_eq!(zone.at(ZoneFn::ToGapStart, gap_start - 1), gap_start - 1);
            assert_eq!(zone.at(ZoneFn::ToGapStart, gap_start), gap_start);
            assert_eq!(zone.at(ZoneFn::ToGapStart, gap_mid), gap_start);
            assert_eq!(zone.at(ZoneFn::ToGapStart, gap_end - 1), gap_start);
            assert_eq!(zone.at(ZoneFn::ToGapStart, gap_end), gap_end);
            assert_eq!(zone.at(ZoneFn::FirstInstant, gap_mid), spring_utc);
            assert_eq!(zone.at(ZoneFn::ToUtc, gap_start - 1), spring_utc - 1);
            assert_eq!(zone.at(ZoneFn::ToUtc, gap_end), spring_utc);

            // 2024-11-03T06:00:00Z: fall back EDT (-4h) -> EST (-5h).
            // Local overlap is [01:00, 02:00) = [fall_utc - 5h, fall_utc - 4h).
            let fall_utc = 1_730_613_600 * sec;
            let overlap_start = fall_utc - 5 * hour;
            let overlap_mid = overlap_start + 30 * S::MINUTE;
            let overlap_end = fall_utc - 4 * hour;

            assert_eq!(zone.at(ZoneFn::ToLocal, fall_utc - 1), overlap_end - 1);
            assert_eq!(zone.at(ZoneFn::ToLocal, fall_utc), overlap_start);
            // HighWater during second occurrence stays at the wall-clock high water mark (01:59:59.999...).
            assert_eq!(zone.at(ZoneFn::HighWater, fall_utc), overlap_end - 1);
            assert_eq!(
                zone.at(ZoneFn::HighWater, fall_utc + 30 * S::MINUTE),
                overlap_end - 1
            );
            assert_eq!(zone.at(ZoneFn::HighWater, fall_utc + hour), overlap_end);
            // FirstInstant in overlap returns the first (EDT) occurrence.
            assert_eq!(
                zone.at(ZoneFn::FirstInstant, overlap_mid),
                overlap_mid + 4 * hour
            );
            assert_eq!(zone.at(ZoneFn::ToGapStart, overlap_mid), overlap_mid);

            // Verify table evaluation matches scalar across boundaries and DST transitions.
            let samples = [
                i64::MIN,
                i64::MIN + 1,
                i64::MIN + 2 * day - 1,
                i64::MIN + 2 * day,
                -1,
                0,
                1,
                spring_utc - 1,
                spring_utc,
                gap_start,
                gap_mid,
                gap_end - 1,
                gap_end,
                fall_utc - 1,
                fall_utc,
                fall_utc + 30 * S::MINUTE,
                fall_utc + hour,
                overlap_start,
                overlap_mid,
                overlap_end,
                i64::MAX - 2 * day,
                i64::MAX - 1,
                i64::MAX,
            ];
            check_table_matches_scalar(&zone, &samples);
        }

        check::<Micros>();
        check::<Nanos>();
    }

    #[test]
    fn steps_handles_near_full_i64_range_span() {
        let from = i64::MIN + 16;
        let to = i64::MAX - 16;
        let b1 = i64::MIN + 100;
        let b2 = i64::MAX - 100;
        let f = |x: i64| {
            if x < b1 {
                x.wrapping_add(10)
            } else if x < 0 {
                x.wrapping_sub(5)
            } else if x < b2 {
                x.wrapping_add(7)
            } else {
                x.wrapping_sub(3)
            }
        };
        let steps = Steps::new(from, to, [b1, 0, b2].into_iter(), f);
        assert_eq!(steps.base, b1);
        assert!(
            steps.starts[steps.starts.len() - 2].wrapping_sub(steps.base) as u64 > i64::MAX as u64
        );

        let probes = [from, b1 - 1, b1, -1, 0, 1, b2 - 1, b2, to - 1];
        for chunk in probes.chunks(LANES) {
            let mut lanes = [0i64; LANES];
            lanes[..chunk.len()].copy_from_slice(chunk);
            let (out, covered) = steps.apply(V::from_array(lanes));
            for (lane, &x) in chunk.iter().enumerate() {
                assert!(covered.test(lane), "x={x} should be covered");
                assert_eq!(out[lane], f(x), "x={x}");
            }
        }
        assert_eq!(steps.uniform_piece(0, b2 - 1), Some((-1, 7)));
        assert_eq!(steps.uniform_piece(b2, to - 1), Some((-1, -3)));
        assert_eq!(steps.uniform_piece(b1, b2), None);
    }
}
