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

//! `percentile_cont` and `percentile_disc`, of one percentile or of a list of them.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::fail_cell;
use crate::kernel::agg::fold::{argument, Column};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::lists::{List, Listed};
use crate::kernel::agg::types::Nullable;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::array::{self, to_int};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::ops::text::format::float;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::View;
use std::cmp::Ordering;
use std::marker::PhantomData;

/// The percentiles of a call, fractions from 0 to 1.
pub struct Percentiles {
    pub fractions: AcVec<f64>,
    /// Output indexes in ascending fraction order when `fractions` is an unsorted list;
    /// empty when already non-decreasing or not a multi-element list.
    order: AcVec<usize>,
    /// The type of the results, an array of one dimension, unless there is one
    /// percentile, no list.
    pub list: Option<SqlType>,
    /// Why no group with values has a result, if that is so, and where the reason points
    /// at in the query.
    failure: Option<String>,
    position: i32,
}

/// What the second parameter says of the percentiles that follow it.
const ONE: i64 = 0;
const LIST: i64 = 1;
const NULL_LIST: i64 = 2;
const NESTED_LIST: i64 = 3;

impl Percentiles {
    /// Reads the position of the percentiles in the query, what they are, see [`ONE`],
    /// and the bits of each. `ty` is the type of the result.
    pub fn new(params: &[i64], ty: SqlType, allocator: &QdbAllocator) -> KernelResult<Self> {
        let [position, kind, fractions @ ..] = params else {
            return Err(KernelError::invalid("no percentiles"));
        };
        let mut out = AcVec::new_in(allocator.clone());
        out.extend(fractions.iter().map(|&bits| f64::from_bits(bits as u64)))?;
        let failure = match *kind {
            NULL_LIST => Some("percentile array must not be NULL".to_string()),
            NESTED_LIST => Some("array is not one-dimensional".to_string()),
            ONE if out.len() != 1 => return Err(KernelError::invalid("not one percentile")),
            ONE | LIST => out
                .iter()
                .find(|fraction| !(0.0..=1.0).contains(*fraction))
                .map(|&fraction| {
                    let text = float(fraction, fraction.is_sign_negative());
                    let text = String::from_utf8_lossy(text.as_bytes());
                    format!("invalid percentile [expected=range(0.0, 1.0), actual={text}]")
                }),
            kind => return Err(KernelError::invalid(format!("percentiles of kind {kind}"))),
        };
        let mut order = AcVec::new_in(allocator.clone());
        if *kind != ONE && failure.is_none() && out.len() > 1 {
            let is_ascending = out.windows(2).all(|pair| pair[0] <= pair[1]);
            if !is_ascending {
                order.extend(0..out.len())?;
                order.sort_unstable_by(|&a, &b| out[a].total_cmp(&out[b]));
            }
        }
        Ok(Self {
            fractions: out,
            order,
            list: (*kind != ONE).then_some(ty),
            failure,
            position: *position as i32,
        })
    }

    /// Whether every group with values fails.
    pub fn has_failure(&self) -> bool {
        self.failure.is_some()
    }

    /// Records that the group at `row`, which has values, has no result when no group has
    /// one, and returns whether that is so.
    pub fn fails(&self, row: usize, errors: &mut CellErrors) -> KernelResult<bool> {
        if let Some(failure) = &self.failure {
            fail_cell(errors, row, self.position, failure)?;
        }
        Ok(self.failure.is_some())
    }

    /// Writes the results of `groups`, of which each makes the `value` of each percentile, and
    /// `None` those of a group without values.
    pub fn write<G>(
        &self,
        groups: impl ExactSizeIterator<Item = Option<G>>,
        out: &mut OwnedVector,
        errors: &mut CellErrors,
        mut prepare: impl FnMut(&mut G) -> KernelResult<()>,
        value: impl Fn(&mut G, f64) -> f64,
    ) -> KernelResult<()> {
        let mut result = |row, group: Option<G>| {
            let Some(mut group) = group else {
                return Ok(None);
            };
            if self.fails(row, errors)? {
                return Ok(None);
            }
            prepare(&mut group)?;
            KernelResult::Ok(Some(group))
        };
        let Some(ty) = self.list else {
            let fraction = self.fractions.first().copied().unwrap_or(f64::NAN);
            let out = out.dense::<f64>(groups.len())?;
            for (row, (group, out)) in groups.zip(out).enumerate() {
                *out =
                    result(row, group)?.map_or(f64::NAN, |mut group| value(&mut group, fraction));
            }
            return Ok(());
        };
        let (views, arena) = out.views(groups.len())?;
        for (row, (group, view)) in groups.zip(views).enumerate() {
            *view = match result(row, group)? {
                None => View::NULL,
                Some(mut group) => {
                    let shape = [to_int(self.fractions.len())];
                    array::write(arena, ty, &shape, |out| {
                        if self.order.is_empty() {
                            for (out, &fraction) in out.iter_mut().zip(self.fractions.iter()) {
                                *out = value(&mut group, fraction);
                            }
                        } else {
                            for &index in self.order.iter() {
                                out[index] = value(&mut group, self.fractions[index]);
                            }
                        }
                        Ok(())
                    })?
                }
            };
        }
        Ok(())
    }
}

/// `percentile_cont` for `IS_CONTINUOUS`, else `percentile_disc`, of the values of type
/// `T`.
pub struct Percentile<T, const IS_CONTINUOUS: bool> {
    percentiles: Percentiles,
    values: PhantomData<T>,
}

impl<T, const IS_CONTINUOUS: bool> Percentile<T, IS_CONTINUOUS> {
    pub fn new(percentiles: Percentiles) -> Self {
        Self { percentiles, values: PhantomData }
    }

    /// The place of the percentile `fraction` in `len` sorted values, and how far it is to
    /// the next one.
    pub(crate) fn place(fraction: f64, len: usize) -> (usize, f64) {
        if !IS_CONTINUOUS {
            return (discrete_index(fraction, len), 0.0);
        }
        let position = fraction * (len - 1) as f64;
        let lower = position.floor();
        (lower as usize, position - lower)
    }

    /// Moves the values that the percentiles read to the places they have in a sorted
    /// list. `places` is scratch.
    fn select(&self, values: &mut [T], places: &mut AcVec<usize>) -> KernelResult<()>
    where
        T: Sorted,
    {
        places.clear();
        for &fraction in self.percentiles.fractions.iter() {
            let (place, rest) = Self::place(fraction, values.len());
            places.push(place)?;
            if rest > 0.0 {
                places.push(place + 1)?;
            }
        }
        places.sort_unstable();
        select(values, 0, places);
        Ok(())
    }
}

/// `SqlUtil.getPercentileDiscIndex`: the index of the first of `len` sorted values whose
/// cumulative distribution, as `cume_dist` computes it, reaches `fraction`.
pub(crate) fn discrete_index(fraction: f64, len: usize) -> usize {
    let size = len as f64;
    // the product has one rounding error, which moves its ceiling by one at most
    let mut count = ((fraction * size).ceil() as usize).max(1);
    while count > 1 && (count - 1) as f64 / size >= fraction {
        count -= 1;
    }
    while count < len && (count as f64) / size < fraction {
        count += 1;
    }
    count - 1
}

/// The order in which percentiles count values.
trait Sorted: Copy {
    fn order(&self, other: &Self) -> Ordering;
}

impl Sorted for i64 {
    #[inline(always)]
    fn order(&self, other: &Self) -> Ordering {
        self.cmp(other)
    }
}

/// -0.0 comes before 0.0, so the zero a percentile picks does not depend on the order of
/// the rows. LEGACY takes the one its quickselect happens to leave there.
impl Sorted for f64 {
    #[inline(always)]
    fn order(&self, other: &Self) -> Ordering {
        self.total_cmp(other)
    }
}

/// Puts the values of `values`, a part of the values that starts at `from`, that belong
/// at `places`, which ascend, there, the smaller ones in front of them and the greater
/// ones behind.
fn select<T: Sorted>(values: &mut [T], from: usize, places: &[usize]) {
    let middle = places.len() / 2;
    let Some(&place) = places.get(middle) else {
        return;
    };
    let index = place - from;
    if index >= values.len() {
        return;
    }
    let (left, _, right) = values.select_nth_unstable_by(index, T::order);
    // the same place may come more than once
    let before = places.partition_point(|&at| at < place);
    let after = places.partition_point(|&at| at <= place);
    select(left, from, places.get(..before).unwrap_or_default());
    select(right, place + 1, places.get(after..).unwrap_or_default());
}

/// `SqlUtil.interpolatePercentile`: the value at `fraction` of the way from `lo` to `hi`.
pub(crate) fn interpolate(lo: f64, hi: f64, fraction: f64) -> f64 {
    let delta = hi - lo;
    if delta.is_finite() {
        return lo + delta * fraction;
    }
    let half = lo * 0.5;
    let result = (half + (hi * 0.5 - half) * fraction) * 2.0;
    // rounding at the edge of the range pushes no result past `hi`
    lo.max(hi.min(result))
}

/// The values of a batch that a percentile counts.
#[inline(always)]
fn known<'a, T: Nullable>(
    args: &'a [Vector],
    sel: Sel,
) -> KernelResult<impl Fn(usize) -> (T, bool) + 'a> {
    let values = Column::<T>::of(argument(args, 0)?, sel)?;
    Ok(
        #[inline(always)]
        move |row| {
            let value = values.at(row);
            (value, !value.is_null())
        },
    )
}

impl<const IS_CONTINUOUS: bool> Listed for Percentile<f64, IS_CONTINUOUS> {
    type Entry = f64;

    #[inline(always)]
    fn entries<'a>(
        args: &'a [Vector],
        sel: Sel,
    ) -> KernelResult<impl Fn(usize) -> (f64, bool) + 'a> {
        known(args, sel)
    }

    fn finish(
        &self,
        lists: impl ExactSizeIterator<Item = List<f64>>,
        out: &mut OwnedVector,
        heap: &Heap,
        errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let mut places = AcVec::new_in(heap.allocator().clone());
        self.percentiles.write(
            lists.map(|list| (!list.is_empty()).then_some(list)),
            out,
            errors,
            |list| self.select(list.values_mut(), &mut places),
            |list, fraction| {
                let values = list.values();
                let (place, rest) = Self::place(fraction, values.len());
                let value = |at| values.get(at).copied().unwrap_or(f64::NAN);
                match rest > 0.0 {
                    true => interpolate(value(place), value(place + 1), rest),
                    false => value(place),
                }
            },
        )
    }
}

/// `percentile_disc` of a LONG, of one percentile.
impl Listed for Percentile<i64, false> {
    type Entry = i64;

    #[inline(always)]
    fn entries<'a>(
        args: &'a [Vector],
        sel: Sel,
    ) -> KernelResult<impl Fn(usize) -> (i64, bool) + 'a> {
        known(args, sel)
    }

    fn finish(
        &self,
        lists: impl ExactSizeIterator<Item = List<i64>>,
        out: &mut OwnedVector,
        heap: &Heap,
        errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let fraction = self.percentiles.fractions.first().copied();
        let mut places = AcVec::new_in(heap.allocator().clone());
        let out = out.dense::<i64>(lists.len())?;
        for (row, (mut list, out)) in lists.zip(out).enumerate() {
            *out = i64::NULL;
            if !list.is_empty() && !self.percentiles.fails(row, errors)? {
                self.select(list.values_mut(), &mut places)?;
                let (place, _) = Self::place(fraction.unwrap_or_default(), list.len());
                *out = list.values().get(place).copied().unwrap_or(i64::NULL);
            }
        }
        Ok(())
    }
}
