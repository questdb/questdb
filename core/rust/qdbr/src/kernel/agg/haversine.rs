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

use crate::kernel::agg::fold::{each_pair, Row};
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

    /// The end of a step in every lane, for the few steps that come alone.
    fn splat(self, cosine: Lanes) -> End {
        End {
            latitude: Lanes::splat(self.latitude),
            longitude: Lanes::splat(self.longitude),
            cosine,
        }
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

    /// Adds the part of the step to `next` that lies before the instant `end`.
    pub fn add_next(&mut self, next: &Self, end: i64) {
        self.length += self.part(next, end.wrapping_sub(self.last.timestamp));
    }

    /// Adds the part of the step from `previous` that lies after the instant `start`.
    pub fn add_previous(&mut self, previous: &Self, start: i64) {
        self.length += previous.part(self, self.first.timestamp.wrapping_sub(start));
    }

    /// The length of the part of the step to `next` that takes `width`.
    pub fn part(&self, next: &Self, width: i64) -> f64 {
        let time = next.first.timestamp.wrapping_sub(self.last.timestamp);
        width as f64 * self.step(next) / time as f64
    }

    /// The distance to `next`.
    fn step(&self, next: &Self) -> f64 {
        let to = next.first.splat(cosine(Lanes::splat(next.first.latitude)));
        distance(self.last.splat(Lanes::splat(self.cosine)), to)[0]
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
        each_pair(into, from, |into, from| {
            let (way, next): (Way, Way) = (into.read(), from.read());
            if next.last.is_valid() {
                into.write(if way.last.is_valid() {
                    let length = way.length + way.step(&next) + next.length;
                    Way { first: way.first, length, ..next }
                } else {
                    next
                });
            }
            Ok(())
        })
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
