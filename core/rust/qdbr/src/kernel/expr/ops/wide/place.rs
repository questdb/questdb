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

//! Places: whether a point lies in a box or a circle of
//! the plane, and distances on the globe.
//!
//! A distance on the globe is that of `GeoCoordinates`: one of the plane, whose
//! degrees of longitude shrink with the cosine of the latitude. A coordinate
//! out of its range fails the row, unless a NULL, which every value that is not
//! finite is, decides the row first.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{ErrorKind, RowError};
use crate::kernel::expr::ops::arith::DEGREES_TO_RADIANS;
use crate::kernel::expr::ops::blocks::{map, try_map, Lanes64};
use crate::kernel::expr::ops::kernels::{boolean, splat, V};
use crate::kernel::expr::ops::text::is_constant;
use crate::kernel::expr::ops::vmath::cos;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{
    argument_position, Args, Conversion, Cx, Kernel, KernelFn, Mode, Op, Staging,
};
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::simd::Tier;
use std::ops::Range;
use std::simd::cmp::SimdPartialOrd;
use std::simd::num::SimdFloat;
use std::simd::{Mask, Select, StdFloat};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

/// The length of a degree of latitude, and of one of longitude at the equator.
const METERS_PER_DEGREE: f64 = 111_320.0;
const MAX_LATITUDE: f64 = 90.0;
const MAX_LONGITUDE: f64 = 180.0;
/// The argument of the circles that holds the radius.
const RADIUS: usize = 4;

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let count = match raw.name {
        "WITHIN_BOX" => 6,
        "WITHIN_RADIUS" | "GEO_WITHIN_RADIUS_LATLON" => 5,
        "GEO_DISTANCE_METERS" => 4,
        _ => return Ok(None),
    };
    if raw.args.len() != count {
        return Ok(None);
    }
    for index in 0..count {
        convert_arg(raw, cx, index, SqlType::DOUBLE, Mode::Implicit, conversions)?;
    }
    // a function over constant places checks them when it compiles, and never
    // again
    let are_constants = |indexes: std::ops::Range<usize>| -> KernelResult<bool> {
        for index in indexes {
            if !is_constant(raw, cx, index)? {
                return Ok(false);
            }
        }
        Ok(true)
    };
    let kernel = |run: KernelFn, can_fail| Kernel::new("PLACE", run, can_fail);
    Ok(Some(match raw.name {
        "WITHIN_BOX" => Op::Kernel(kernel(within_box, false)),
        "WITHIN_RADIUS" => Op::Staged {
            kernel: kernel(within_radius, false),
            staging: Staging {
                operand: circle_operand,
                keep: keep_radius::<false>,
            },
        },
        "GEO_WITHIN_RADIUS_LATLON" => Op::Staged {
            kernel: if are_constants(2..5)? {
                kernel(within_meters::<true>, true)
            } else {
                kernel(within_meters::<false>, true)
            },
            staging: Staging { operand: globe_operand, keep: keep_radius::<true> },
        },
        _ if are_constants(0..2)? => Op::Staged {
            kernel: kernel(distance::<true>, true),
            staging: Staging { operand: point_operand, keep: keep_known },
        },
        _ => Op::Kernel(kernel(distance::<false>, true)),
    }))
}

/// The radius, then the others in order.
fn circle_operand(stage: usize, at: usize) -> Option<usize> {
    match (stage, at) {
        (0, 0) => Some(RADIUS),
        (1, 0..RADIUS) => Some(at),
        _ => None,
    }
}

/// The radius, then the center, then the point.
fn globe_operand(stage: usize, at: usize) -> Option<usize> {
    circle_operand(stage, at).map(|index| match stage {
        0 => index,
        _ => (index + 2) % RADIUS,
    })
}

/// The first point, then the second.
fn point_operand(stage: usize, at: usize) -> Option<usize> {
    (stage < 2 && at < 2).then_some(2 * stage + at)
}

/// The rows whose radius is not negative, nor NULL when `NEEDS_RADIUS`.
fn keep_radius<const NEEDS_RADIUS: bool>(
    _: Tier,
    args: &Args,
    _: Range<usize>,
    rows: usize,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let radius = args.get(RADIUS)?.per_row::<f64>(rows)?;
    sel.try_for_each(|row| {
        let radius = radius.at(row);
        let is_kept = if NEEDS_RADIUS {
            radius >= 0.0 && radius.is_finite()
        } else {
            radius >= 0.0 || radius.is_nan()
        };
        if is_kept {
            kept.push(row as u32)?;
        }
        Ok(())
    })
}

/// The rows whose first point is known.
fn keep_known(
    _: Tier,
    args: &Args,
    _: Range<usize>,
    rows: usize,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let (lat, lon) = (
        args.get(0)?.per_row::<f64>(rows)?,
        args.get(1)?.per_row::<f64>(rows)?,
    );
    sel.try_for_each(|row| {
        if lat.at(row).is_finite() && lon.at(row).is_finite() {
            kept.push(row as u32)?;
        }
        Ok(())
    })
}

/// The arguments of a call, in order.
#[inline(always)]
fn all<'a, const N: usize>(args: &Args<'a>) -> KernelResult<[&'a Vector; N]> {
    let mut out = [args.get(0)?; N];
    for (index, out) in out.iter_mut().enumerate() {
        *out = args.get(index)?;
    }
    Ok(out)
}

/// The lanes with a difference of 0 or more, by its sign bit, as Java tests
/// the bits of a DOUBLE: -0.0 counts as negative.
#[inline(always)]
fn is_not_negative(difference: V<f64>) -> Lanes64 {
    difference.is_sign_positive() & !difference.is_nan()
}

/// `WithinBoxFunctionFactory.isWithinBox`.
fn within_box(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    map::<f64, u8, 6>(
        cx,
        all(args)?,
        out,
        #[inline(always)]
        |[x, y, min_x, min_y, max_x, max_y]| {
            boolean(
                is_not_negative(x - min_x)
                    & is_not_negative(max_x - x)
                    & is_not_negative(y - min_y)
                    & is_not_negative(max_y - y),
            )
        },
    )
}

/// Whether `(dx, dy)` lies within `radius` of the origin.
#[inline(always)]
fn is_within(dx: V<f64>, dy: V<f64>, radius: V<f64>) -> Lanes64 {
    is_not_negative(radius * radius - (dx * dx + dy * dy))
}

/// `WithinRadiusFunctionFactory.isWithinRadius`, which a negative radius
/// contains nothing.
fn within_radius(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    map::<f64, u8, 5>(
        cx,
        all(args)?,
        out,
        #[inline(always)]
        |[x, y, center_x, center_y, radius]| {
            let is_inside = is_within(x - center_x, y - center_y, radius);
            boolean(is_inside & !radius.simd_lt(splat(0.0)))
        },
    )
}

/// `GeoCoordinates.metersPerDegreeLongitude`.
#[inline(always)]
fn meters_per_degree_longitude(latitude: V<f64>) -> V<f64> {
    splat(METERS_PER_DEGREE) * cos(latitude * splat(DEGREES_TO_RADIANS))
}

/// The meters between two points along each axis.
#[inline(always)]
fn meters(
    [lat, lon]: [V<f64>; 2],
    [other_lat, other_lon]: [V<f64>; 2],
    longitude: V<f64>,
) -> [V<f64>; 2] {
    [
        (lat - other_lat) * splat(METERS_PER_DEGREE),
        (lon - other_lon) * longitude,
    ]
}

/// The lanes whose coordinates are in range.
#[inline(always)]
fn is_valid(lat: V<f64>, lon: V<f64>) -> Lanes64 {
    lat.abs().simd_le(splat(MAX_LATITUDE)) & lon.abs().simd_le(splat(MAX_LONGITUDE))
}

/// The error of the first coordinate out of its range: `points` holds the
/// arguments of a latitude and of the longitude after it, in the order Java
/// checks them.
#[cold]
fn invalid_coordinate<const N: usize>(
    values: [f64; N],
    points: &[usize],
    positions: impl Fn(usize) -> i64,
) -> RowError {
    let coordinates = points
        .iter()
        .flat_map(|&at| [(at, MAX_LATITUDE, 0), (at + 1, MAX_LONGITUDE, 1)]);
    let mut args = [0; 3];
    for (at, max, is_longitude) in coordinates {
        let value = values.get(at).copied().unwrap_or_default();
        if value.abs() > max {
            args = [value.to_bits() as i64, is_longitude, positions(at)];
            break;
        }
    }
    RowError::new(ErrorKind::InvalidCoordinate, args)
}

/// The meters between two points, or NULL when a
/// coordinate is. `FIXED` when the first point is constant, whose latitude then
/// scales the longitudes, and whose coordinates the compiler checked.
fn distance<const FIXED: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let fixed_scale = if FIXED {
        meters_per_degree_longitude(splat(args.get(0)?.first::<f64>()?))
    } else {
        splat(0.0)
    };
    let imms = cx.imms;
    let points: &[usize] = if FIXED { &[2] } else { &[0, 2] };
    try_map::<f64, f64, 4>(
        cx,
        all(args)?,
        out,
        #[inline(always)]
        |[lat1, lon1, lat2, lon2]| {
            let is_known =
                lat1.is_finite() & lon1.is_finite() & lat2.is_finite() & lon2.is_finite();
            let is_valid = (Mask::splat(FIXED) | is_valid(lat1, lon1)) & is_valid(lat2, lon2);
            let scale = if FIXED {
                fixed_scale
            } else {
                meters_per_degree_longitude((lat1 + lat2) * splat(0.5))
            };
            let [north, east] = meters([lat2, lon2], [lat1, lon1], scale);
            let distance = (east * east + north * north).sqrt();
            (
                is_known.select(distance, splat(f64::NAN)),
                (!is_known | is_valid).to_bitmask(),
            )
        },
        |values| invalid_coordinate(values, points, |at| argument_position(imms, 4, at)),
    )
}

/// Whether a point lies within a distance in meters of a
/// center. No point does when the radius is negative or anything is NULL.
/// `FIXED` when the center and the radius are constant, which the compiler
/// checked.
fn within_meters<const FIXED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let center = args.get(2)?;
    // one center for all rows needs one cosine
    let shared_scale = if center.is_scalar() {
        Some(meters_per_degree_longitude(splat(center.first::<f64>()?)))
    } else {
        None
    };
    let imms = cx.imms;
    let points: &[usize] = if FIXED { &[0] } else { &[2, 0] };
    try_map::<f64, u8, 5>(
        cx,
        all(args)?,
        out,
        #[inline(always)]
        |[lat, lon, center_lat, center_lon, radius]| {
            let is_known = lat.is_finite()
                & lon.is_finite()
                & center_lat.is_finite()
                & center_lon.is_finite()
                & radius.is_finite()
                & radius.simd_ge(splat(0.0));
            let is_valid =
                (Mask::splat(FIXED) | is_valid(center_lat, center_lon)) & is_valid(lat, lon);
            let scale = match shared_scale {
                Some(scale) => scale,
                None => meters_per_degree_longitude(center_lat),
            };
            let [north, east] = meters([lat, lon], [center_lat, center_lon], scale);
            (
                boolean(is_known & is_within(east, north, radius)),
                (!is_known | is_valid).to_bitmask(),
            )
        },
        |values| invalid_coordinate(values, points, |at| argument_position(imms, 5, at)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_circle_reads_its_radius_first_and_a_globe_its_center_next() {
        let order = |operand: fn(usize, usize) -> Option<usize>| -> Vec<Vec<usize>> {
            (0..)
                .map(|stage| (0..).map_while(|at| operand(stage, at)).collect())
                .take_while(|stage: &Vec<usize>| !stage.is_empty())
                .collect()
        };
        assert_eq!(order(circle_operand), [vec![4], vec![0, 1, 2, 3]]);
        assert_eq!(order(globe_operand), [vec![4], vec![2, 3, 0, 1]]);
        assert_eq!(order(point_operand), [vec![0, 1], vec![2, 3]]);
    }

    #[test]
    fn the_sign_bit_decides_a_difference() {
        let values = [
            0.0,
            -0.0,
            1.0,
            -1.0,
            f64::NAN,
            -f64::NAN,
            f64::INFINITY,
            1e-308,
        ];
        assert_eq!(
            is_not_negative(V::from_array(values)).to_array(),
            [true, false, true, false, false, false, true, true]
        );
    }

    #[test]
    fn the_first_coordinate_out_of_range_is_the_error() {
        let position = |at: usize| 100 + at as i64;
        let error = |values, points: &[usize]| {
            let error = invalid_coordinate::<4>(values, points, position);
            assert_eq!(error.kind, ErrorKind::InvalidCoordinate);
            (
                f64::from_bits(error.args[0] as u64),
                error.args[1],
                error.args[2],
            )
        };
        assert_eq!(error([91.0, 181.0, 92.0, 182.0], &[0, 2]), (91.0, 0, 100));
        assert_eq!(error([91.0, 181.0, 92.0, 182.0], &[2, 0]), (92.0, 0, 102));
        assert_eq!(
            error([90.0, -181.0, 92.0, 182.0], &[0, 2]),
            (-181.0, 1, 101)
        );
        assert_eq!(error([90.0, 180.0, -90.0, 182.0], &[0, 2]), (182.0, 1, 103));
    }
}
