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

//! `haversine_dist_deg(latitude, longitude, timestamp)`: the length of the way
//! through the points of a group in the order of its rows, in kilometres.
//!
//! A batch of rows first finds the steps of the ways, from the last point of a group to the
//! next one, then computes the distances of all steps at once, and adds each to its way in
//! the order of the rows. So keyed and unkeyed rows both take vector code: by the estimate of
//! `llvm-mca` a distance takes 126 instructions with AVX2 and 58 with AVX-512.
//!
//! A linear fill goes on with the ways of the buckets, so the aggregate also returns the way
//! of a group itself, as the bytes of a BINARY.

use crate::kernel::agg::fold::Row;
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::types::LONG_NULL;
use crate::kernel::agg::{Aggregate, Finish, Groups, SharedStates, State, States};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::ops::kernels::LANES;
use crate::kernel::expr::ops::vmath::{atan2, cos, sin};
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use std::f64::consts::PI;
use std::simd::num::SimdFloat;
use std::simd::{Simd, StdFloat};

const EARTH_RADIUS: f64 = 6371.088;

/// The rows whose steps are found before the distances are computed.
const ROWS: usize = 256;

type Lanes = Simd<f64, LANES>;

#[derive(Copy, Clone)]
#[repr(C, packed)]
struct Point {
    latitude: f64,
    longitude: f64,
    timestamp: i64,
}

impl Point {
    const NONE: Self = Self {
        latitude: f64::NAN,
        longitude: f64::NAN,
        timestamp: LONG_NULL,
    };

    fn is_valid(self) -> bool {
        { self.latitude }.is_finite()
            && { self.longitude }.is_finite()
            && self.timestamp != LONG_NULL
    }
}

/// One end of a step per lane.
#[derive(Copy, Clone)]
struct End {
    latitude: Lanes,
    longitude: Lanes,
    /// See [`cosine`].
    cosine: Lanes,
}

#[inline(always)]
fn radians(degrees: Lanes) -> Lanes {
    degrees * Lanes::splat(PI) / Lanes::splat(180.0)
}

/// The cosine of a latitude, which the steps to a point and from it both need.
#[inline(always)]
fn cosine(latitude: Lanes) -> Lanes {
    cos(radians(latitude))
}

/// The haversine formula, with the operations in the order of LEGACY, whose bits it gives.
#[inline(always)]
fn distance(from: End, to: End) -> Lanes {
    let (zero, one, two) = (Lanes::splat(0.0), Lanes::splat(1.0), Lanes::splat(2.0));
    let latitude = sin((radians(to.latitude) - radians(from.latitude)) / two);
    let longitude = sin((radians(to.longitude) - radians(from.longitude)) / two);
    let a = latitude * latitude + from.cosine * to.cosine * longitude * longitude;
    // rounding can take it just outside [0, 1]
    let a = a.simd_clamp(zero, one);
    Lanes::splat(EARTH_RADIUS) * (two * atan2(a.sqrt(), (one - a).sqrt()))
}

/// The ends of the way so far and its length: the state of a group, which a linear fill goes on
/// with.
#[derive(Copy, Clone)]
#[repr(C, packed)]
pub struct Way {
    first: Point,
    last: Point,
    length: f64,
    /// The [`cosine`] of the last point.
    cosine: f64,
}

/// One deferred partial haversine step evaluated in 8-wide SIMD batches via [`Way::add_steps`].
#[derive(Copy, Clone)]
pub struct WayStep {
    from_lat: f64,
    from_lon: f64,
    from_cos: f64,
    to_lat: f64,
    to_lon: f64,
    width: f64,
    time: f64,
    target: u32,
}

impl WayStep {
    pub const ZERO: Self = Self {
        from_lat: 0.0,
        from_lon: 0.0,
        from_cos: 0.0,
        to_lat: 0.0,
        to_lon: 0.0,
        width: 0.0,
        time: 1.0,
        target: 0,
    };
}

impl Way {
    const NONE: Self = Self {
        first: Point::NONE,
        last: Point::NONE,
        length: 0.0,
        cosine: f64::NAN,
    };

    pub fn length(&self) -> f64 {
        self.length
    }

    /// Builds a deferred step for the part of `self -> next` lying before the instant `end`.
    #[inline(always)]
    pub fn next_step(&self, next: &Self, end: i64, target: u32) -> WayStep {
        self.part_step(next, end as i128 - self.last.timestamp as i128, target)
    }

    /// Builds a deferred step for the part of `previous -> self` lying after the instant `start`.
    #[inline(always)]
    pub fn previous_step(&self, previous: &Self, start: i64, target: u32) -> WayStep {
        previous.part_step(self, self.first.timestamp as i128 - start as i128, target)
    }

    /// Builds a deferred step for the part of `self -> next` taking `width` time units (using
    /// `i128` timestamp differences so spans over 292 years never wrap).
    #[inline(always)]
    pub fn part_step(&self, next: &Self, width: i128, target: u32) -> WayStep {
        let time = next.first.timestamp as i128 - self.last.timestamp as i128;
        WayStep {
            from_lat: self.last.latitude,
            from_lon: self.last.longitude,
            from_cos: self.cosine,
            to_lat: next.first.latitude,
            to_lon: next.first.longitude,
            width: width as f64,
            time: time as f64,
            target,
        }
    }

    /// Evaluates `steps` in 8-wide SIMD batches through `tier` and adds each scaled step distance
    /// `width * distance / time` into `lengths[step.target]`.
    pub fn add_steps(tier: Tier, steps: &[WayStep], lengths: &mut [f64]) {
        if !steps.is_empty() {
            dispatch(tier, AddWaySteps { steps, lengths });
        }
    }

    /// The way that ends at `last`, and has only that point where the one before is not
    /// valid.
    #[inline(always)]
    fn to(self, last: Point, cosine: f64) -> Self {
        let first = if self.last.is_valid() {
            self.first
        } else {
            last
        };
        Self { first, last, cosine, ..self }
    }
}

struct AddWaySteps<'a> {
    steps: &'a [WayStep],
    lengths: &'a mut [f64],
}

impl SimdTask for AddWaySteps<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        let Self { steps, lengths } = self;
        for chunk in steps.chunks(LANES) {
            let mut from_lat = [0.0; LANES];
            let mut from_lon = [0.0; LANES];
            let mut from_cos = [0.0; LANES];
            let mut to_lat = [0.0; LANES];
            let mut to_lon = [0.0; LANES];
            let mut widths = [0.0; LANES];
            let mut times = [1.0; LANES];
            for (lane, step) in chunk.iter().enumerate() {
                from_lat[lane] = step.from_lat;
                from_lon[lane] = step.from_lon;
                from_cos[lane] = step.from_cos;
                to_lat[lane] = step.to_lat;
                to_lon[lane] = step.to_lon;
                widths[lane] = step.width;
                times[lane] = step.time;
            }
            let to_lat_v = Lanes::from_array(to_lat);
            let from = End {
                latitude: Lanes::from_array(from_lat),
                longitude: Lanes::from_array(from_lon),
                cosine: Lanes::from_array(from_cos),
            };
            let to = End {
                latitude: to_lat_v,
                longitude: Lanes::from_array(to_lon),
                cosine: cosine(to_lat_v),
            };
            let dists = distance(from, to);
            let scaled = (Lanes::from_array(widths) * dists / Lanes::from_array(times)).to_array();
            for (lane, step) in chunk.iter().enumerate() {
                lengths[step.target as usize] += scaled[lane];
            }
        }
    }
}

struct MergeWays<'a> {
    into: States<'a>,
    from: SharedStates<'a>,
}

impl SimdTask for MergeWays<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        #[inline(always)]
        fn addr_bit(addr: usize) -> u64 {
            1u64 << (((addr >> 5) ^ (addr >> 11)) & 63)
        }

        #[inline(always)]
        #[allow(clippy::too_many_arguments)]
        fn flush(
            from_ends: &Ends,
            to_ends: &mut Ends,
            to_lats: &[f64; ROWS],
            pending_into: &[Option<State>; ROWS],
            pending_next: &[Way; ROWS],
            steps: &mut usize,
            seen_mask: &mut u64,
            last_addr: &mut usize,
        ) {
            let count = *steps;
            if count == 0 {
                return;
            }
            let chunks = count.div_ceil(LANES);
            for c in 0..chunks {
                let at = c * LANES;
                let lat = Lanes::from_array(to_lats.as_chunks::<LANES>().0[c]);
                let cos = cosine(lat).to_array();
                to_ends.cosines[at..(at + LANES)].copy_from_slice(&cos);
            }
            for c in 0..chunks {
                let at = c * LANES;
                let n = LANES.min(count - at);
                let dists = distance(from_ends.lanes(at), to_ends.lanes(at)).to_array();
                for (lane, &dist) in dists.iter().enumerate().take(n) {
                    let k = at + lane;
                    if let Some(into) = pending_into[k] {
                        let cur: Way = into.read();
                        let next = pending_next[k];
                        let length = cur.length + dist + next.length;
                        into.write(Way { first: cur.first, length, ..next });
                    }
                }
            }
            *steps = 0;
            *seen_mask = 0;
            *last_addr = 0;
        }

        let mut from_ends = Ends::NONE;
        let mut to_ends = Ends::NONE;
        let mut to_lats = [0.0f64; ROWS];
        let mut pending_into = [None::<State>; ROWS];
        let mut pending_next = [Way::NONE; ROWS];
        let mut steps = 0usize;
        let mut seen_mask = 0u64;
        let mut last_addr = 0usize;
        let mut last_way = Way::NONE;

        for (into, from) in self.into.iter().zip(self.from.iter()) {
            let next: Way = from.read();
            if !next.last.is_valid() {
                continue;
            }
            let addr = into.addr();
            let bit = addr_bit(addr);
            if steps > 0 && addr == last_addr {
                // Consecutive merge into the same group: chain directly off `last_way` so
                // multi-part single-group merges still batch all legs into 8-wide SIMD.
                if steps == ROWS {
                    flush(
                        &from_ends,
                        &mut to_ends,
                        &to_lats,
                        &pending_into,
                        &pending_next,
                        &mut steps,
                        &mut seen_mask,
                        &mut last_addr,
                    );
                }
                let prev = if steps == 0 { into.read() } else { last_way };
                if prev.last.is_valid() {
                    from_ends.set(steps, prev.last, prev.cosine);
                    to_ends.set(steps, next.first, 0.0);
                    to_lats[steps] = next.first.latitude;
                    pending_into[steps] = Some(into);
                    pending_next[steps] = next;
                    steps += 1;
                    seen_mask |= bit;
                    last_addr = addr;
                    last_way = next;
                } else {
                    into.write(next);
                }
                continue;
            }
            if steps == ROWS || (seen_mask & bit) != 0 {
                flush(
                    &from_ends,
                    &mut to_ends,
                    &to_lats,
                    &pending_into,
                    &pending_next,
                    &mut steps,
                    &mut seen_mask,
                    &mut last_addr,
                );
            }
            let way: Way = into.read();
            if way.last.is_valid() {
                from_ends.set(steps, way.last, way.cosine);
                to_ends.set(steps, next.first, 0.0);
                to_lats[steps] = next.first.latitude;
                pending_into[steps] = Some(into);
                pending_next[steps] = next;
                steps += 1;
                seen_mask |= bit;
                last_addr = addr;
                last_way = next;
            } else {
                into.write(next);
            }
        }
        flush(
            &from_ends,
            &mut to_ends,
            &to_lats,
            &pending_into,
            &pending_next,
            &mut steps,
            &mut seen_mask,
            &mut last_addr,
        );
    }
}

pub struct Haversine {
    /// Whether the result is the [`Way`] of a group in place of its length.
    returns_way: bool,
    tier: Tier,
}

type Columns<'a> = <(f64, f64, i64) as Row>::Columns<'a>;

impl Haversine {
    /// The lengths of the ways.
    pub fn new(tier: Tier) -> Self {
        Self { returns_way: false, tier }
    }

    /// The ways themselves, which a linear fill goes on with.
    pub fn of_ways(tier: Tier) -> Self {
        Self { returns_way: true, tier }
    }

    fn add(&self, args: &[Vector], sel: Sel, groups: impl Groups) -> KernelResult<()> {
        let columns = <(f64, f64, i64) as Row>::columns(args, sel)?;
        groups.check(sel.len())?;
        dispatch(self.tier, AddPoints { columns, sel, groups });
        Ok(())
    }
}

/// Adds the points of a batch to the ways of their groups.
struct AddPoints<'a, G> {
    columns: Columns<'a>,
    sel: Sel<'a>,
    groups: G,
}

/// The numbers of the steps of [`ROWS`] rows.
type Numbers = [f64; ROWS];

#[inline(always)]
fn lanes(numbers: &Numbers, from: usize) -> Lanes {
    let lanes = &numbers.as_chunks::<LANES>().0[from / LANES % (ROWS / LANES)];
    Lanes::from_array(*lanes)
}

/// The ends of steps.
struct Ends {
    latitudes: Numbers,
    longitudes: Numbers,
    cosines: Numbers,
}

impl Ends {
    const NONE: Self = Self {
        latitudes: [0.0; ROWS],
        longitudes: [0.0; ROWS],
        cosines: [0.0; ROWS],
    };

    #[inline(always)]
    fn set(&mut self, index: usize, point: Point, cosine: f64) {
        let index = index % ROWS;
        self.latitudes[index] = point.latitude;
        self.longitudes[index] = point.longitude;
        self.cosines[index] = cosine;
    }

    #[inline(always)]
    fn lanes(&self, from: usize) -> End {
        End {
            latitude: lanes(&self.latitudes, from),
            longitude: lanes(&self.longitudes, from),
            cosine: lanes(&self.cosines, from),
        }
    }
}

impl<G: Groups> SimdTask for AddPoints<'_, G> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        let (sel, groups, is_far) = (self.sel, self.groups, self.groups.is_far());
        // SAFETY: the caller checked the groups against the rows of the selection.
        let state_of = |index: usize| unsafe { groups.state(index) };
        let mut points = [Point::NONE; ROWS];
        let mut cosines = [0.0; ROWS];
        let (mut from, mut to) = (Ends::NONE, Ends::NONE);
        let mut rows = [0u8; ROWS];
        for start in (0..sel.len()).step_by(ROWS) {
            let count = (sel.len() - start).min(ROWS);
            for (index, point) in points[..count].iter_mut().enumerate() {
                let (latitude, longitude, timestamp) =
                    Row::at(&self.columns, sel.row(start + index));
                *point = Point { latitude, longitude, timestamp };
                if is_far {
                    state_of(start + index).prefetch();
                }
            }
            for (points, cosines) in points[..count]
                .chunks(LANES)
                .zip(cosines.as_chunks_mut::<LANES>().0)
            {
                let mut latitudes = [0.0; LANES];
                for (latitude, point) in latitudes.iter_mut().zip(points) {
                    *latitude = point.latitude;
                }
                *cosines = cosine(Lanes::from_array(latitudes)).to_array();
            }
            let mut steps = 0;
            for (index, (&point, &cosine)) in points[..count].iter().zip(&cosines).enumerate() {
                let state = state_of(start + index);
                let way: Way = state.read();
                if way.last.is_valid() {
                    if !point.is_valid() {
                        continue;
                    }
                    from.set(steps, way.last, way.cosine);
                    to.set(steps, point, cosine);
                    rows[steps] = index as u8;
                    steps += 1;
                }
                state.write(way.to(point, cosine));
            }
            for (index, rows) in rows[..steps].chunks(LANES).enumerate() {
                let at = index * LANES;
                let distances = distance(from.lanes(at), to.lanes(at)).to_array();
                for (&row, distance) in rows.iter().zip(distances) {
                    let state = state_of(start + row as usize);
                    let way: Way = state.read();
                    state.write(Way { length: way.length + distance, ..way });
                }
            }
        }
    }
}

impl Aggregate for Haversine {
    fn state_size(&self) -> usize {
        size_of::<Way>()
    }

    fn init(&self, states: States) {
        states.iter().for_each(|state| state.write(Way::NONE));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        _heap: &mut Heap,
    ) -> KernelResult<()> {
        self.add(args, sel, states)
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        _heap: &mut Heap,
    ) -> KernelResult<()> {
        self.add(args, sel, state)
    }

    /// The rows of a state of `from` come after those of the state it merges into.
    fn merge(&self, into: States, from: SharedStates, _heap: &mut Heap) -> KernelResult<()> {
        from.check(into.len())?;
        if !into.is_empty() {
            dispatch(self.tier, MergeWays { into, from });
        }
        Ok(())
    }
}

impl Finish for Haversine {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        _heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        if self.returns_way {
            let out = out.dense::<View>(states.len())?;
            for (state, out) in states.iter().zip(out) {
                *out = state.view::<Way>();
            }
            return Ok(());
        }
        let out = out.dense::<f64>(states.len())?;
        for (state, out) in states.iter().zip(out) {
            *out = state.read::<Way>().length;
        }
        Ok(())
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::kernel::simd::Isa;

    fn make_way(lat: f64, lon: f64, ts: i64, length: f64) -> Way {
        let p = Point { latitude: lat, longitude: lon, timestamp: ts };
        Way {
            first: p,
            last: p,
            length,
            cosine: (lat * PI / 180.0).cos(),
        }
    }

    #[test]
    fn way_steps_handle_over_292y_span_and_batch_simd_all_tiers() {
        // Span > i64::MAX (`-5e18` to `+5e18`, `dt = 1e19`) must not wrap via signed `i64`.
        let w0 = make_way(0.0, 0.0, -5_000_000_000_000_000_000, 0.0);
        let w1 = make_way(0.0, 1.0, 5_000_000_000_000_000_000, 0.0);
        // Half the span (`width = 5e18`) must yield half of 1 degree equatorial distance (~55.6 km).
        let step_half = w0.part_step(&w1, 5_000_000_000_000_000_000i128, 0);
        let step_next = w0.next_step(&w1, 0, 1); // `0 - (-5e18) = 5e18`
        let step_prev = w1.previous_step(&w0, 0, 2); // `5e18 - 0 = 5e18`
        let expected_full = EARTH_RADIUS * (PI / 180.0);
        let expected_half = expected_full * 0.5;

        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            let mut lengths = [0.0f64; 3];
            Way::add_steps(tier, &[step_half, step_next, step_prev], &mut lengths);
            for (idx, &got) in lengths.iter().enumerate() {
                assert!(
                    (got - expected_half).abs() < 1e-6,
                    "isa={isa:?} idx={idx}: got {got}, expected {expected_half}"
                );
            }

            // Exercise multi-chunk (> 8 lanes) `AddWaySteps` and `MergeWays` across all tiers.
            let n = 19usize;
            let mut into_ways: Vec<Way> = (0..n)
                .map(|i| make_way(0.0, i as f64, i as i64 * 100, 1.0))
                .collect();
            let from_ways: Vec<Way> = (0..n)
                .map(|i| make_way(0.0, (i + 1) as f64, (i as i64 + 1) * 100, 2.0))
                .collect();
            let into_bases: Vec<u64> = into_ways
                .iter_mut()
                .map(|w| (w as *mut Way) as u64)
                .collect();
            let from_bases: Vec<u64> = from_ways.iter().map(|w| (w as *const Way) as u64).collect();
            let into_states = unsafe { States::new(&into_bases, 0) };
            let from_states = unsafe { SharedStates::new(&from_bases, 0) };
            dispatch(tier, MergeWays { into: into_states, from: from_states });
            for (i, w) in into_ways.iter().enumerate() {
                let len = w.length;
                assert!(
                    (len - (3.0 + expected_full)).abs() < 1e-6,
                    "MergeWays isa={isa:?} i={i}: got {len}"
                );
            }

            // Exercise 31-part aliasing merge into ONE single group AND interleaved aliasing
            // `[g0, g1, g0, g1, ...]` so aliasing targets chain every leg without overwriting.
            let mut single_dst = Way::NONE;
            let parts: Vec<Way> = (0..31)
                .map(|i| make_way(0.0, i as f64, i as i64 * 10, 0.0))
                .collect();
            let single_into_bases = vec![(&mut single_dst as *mut Way) as u64; parts.len()];
            let single_from_bases: Vec<u64> =
                parts.iter().map(|w| (w as *const Way) as u64).collect();
            let single_into = unsafe { States::new(&single_into_bases, 0) };
            let single_from = unsafe { SharedStates::new(&single_from_bases, 0) };
            dispatch(tier, MergeWays { into: single_into, from: single_from });
            let single_len = single_dst.length;
            assert!(
                (single_len - 30.0 * expected_full).abs() < 1e-5,
                "31-part aliasing MergeWays isa={isa:?}: got {}, expected {}",
                single_len,
                30.0 * expected_full
            );

            let mut pair_dst = [Way::NONE; 2];
            let pair_into_bases: Vec<u64> = (0..20)
                .map(|i| (&mut pair_dst[i % 2] as *mut Way) as u64)
                .collect();
            let pair_parts: Vec<Way> = (0..20)
                .map(|i| make_way(0.0, (i / 2) as f64, i as i64 * 10, 0.0))
                .collect();
            let pair_from_bases: Vec<u64> = pair_parts
                .iter()
                .map(|w| (w as *const Way) as u64)
                .collect();
            let pair_into = unsafe { States::new(&pair_into_bases, 0) };
            let pair_from = unsafe { SharedStates::new(&pair_from_bases, 0) };
            dispatch(tier, MergeWays { into: pair_into, from: pair_from });
            for (g, dst) in pair_dst.iter().enumerate() {
                let dst_len = dst.length;
                assert!(
                    (dst_len - 9.0 * expected_full).abs() < 1e-5,
                    "interleaved aliasing MergeWays isa={isa:?} g={g}: got {}",
                    dst_len
                );
            }
        }
    }
}
