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

//! The functions of SUBSAMPLE: a BOOLEAN per row that tells whether the row stays.
//!
//! - [`ordinals`]: `cadence` and `uniform` pick rows by their number.
//! - [`buckets`]: `m4` and `minmax` pick the extremes of spans of time.
//! - [`lttb`]: `lttb` picks the points that change the shape of the line most.
//! - [`sdt`]: `sdt` picks the points without which the line would leave a corridor.
//!
//! The first two kinds cut a partition of any size among the tasks. So does `lttb` but for its
//! last step, which sees a few points for each one that it picks: a triangle depends on the
//! point picked before it. Each point of `sdt` depends on those before it, so as many threads
//! are busy as there are partitions.

pub(super) mod buckets;
pub(super) mod lttb;
pub(super) mod ordinals;
pub(super) mod sdt;

use crate::allocator::QdbAllocator;
use crate::kernel::agg::extreme::Extremal;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::simd::Simd;
use crate::kernel::window::memory::{Buffer, Cells, Order};
use crate::kernel::window::Run;
use std::ops::Range;
use std::ptr::NonNull;
use std::slice;

/// The most rows of a partition, and where the error over more points at in the query.
#[derive(Copy, Clone, Debug)]
pub struct Limit {
    pub rows: usize,
    pub position: i32,
}

impl Limit {
    fn check(self, partition: &Run) -> KernelResult<()> {
        let Self { rows, position } = self;
        if partition.end - partition.start <= rows {
            return Ok(());
        }
        Err(KernelError::query(format!(
            "SUBSAMPLE input exceeds maximum of {rows} rows (raise cairo.sql.subsample.max.rows)"
        ))
        .at(position))
    }
}

/// The value of a point.
pub trait Measure: Extremal<Out = Self> + PartialOrd {
    fn is_null(self) -> bool;

    /// `values` as doubles, in `buffer` unless they are.
    fn doubles<'a>(values: &'a [Self], buffer: &'a mut Buffer) -> KernelResult<&'a [f64]>;
}

impl Measure for i64 {
    #[inline(always)]
    fn is_null(self) -> bool {
        self == i64::MIN
    }

    #[inline(always)]
    fn doubles<'a>(values: &'a [i64], buffer: &'a mut Buffer) -> KernelResult<&'a [f64]> {
        let doubles = buffer.of::<f64>(values.len())?;
        for (double, &value) in doubles.iter_mut().zip(values) {
            *double = value as f64;
        }
        Ok(doubles)
    }
}

impl Measure for f64 {
    #[inline(always)]
    fn is_null(self) -> bool {
        !self.is_finite()
    }

    #[inline(always)]
    fn doubles<'a>(values: &'a [f64], _buffer: &'a mut Buffer) -> KernelResult<&'a [f64]> {
        Ok(values)
    }
}

/// The columns of a series.
#[derive(Copy, Clone)]
pub struct Series {
    pub times: Cells,
    pub values: Cells,
}

/// The points of neighbouring rows: those whose timestamp and value are not NULL.
struct Points {
    /// The timestamps and the values of the rows, unless they are neighbours in the columns.
    gathered: [Buffer; 2],
    /// The timestamps and the values of the points, and how far from the first row each is,
    /// where a row is no point.
    kept: [Buffer; 2],
    places: Buffer,
    /// Where the timestamps and the values are: in the columns or in a buffer.
    times: *const i64,
    values: *const u8,
    len: usize,
    /// The position of the first row.
    base: usize,
    /// Whether every row is a point.
    is_dense: bool,
}

impl Points {
    fn new(allocator: &QdbAllocator) -> Self {
        let buffer = || Buffer::new(allocator.clone());
        Self {
            gathered: [buffer(), buffer()],
            kept: [buffer(), buffer()],
            places: buffer(),
            times: NonNull::dangling().as_ptr(),
            values: NonNull::<u64>::dangling().as_ptr().cast(),
            len: 0,
            base: 0,
            is_dense: true,
        }
    }

    /// Loads the points of the rows at `positions`.
    ///
    /// # Safety
    /// Every row of `order` has a readable timestamp and `V` in the cells of `series`, which
    /// stay as they are until the next load.
    #[inline(always)]
    unsafe fn load<V: Measure>(
        &mut self,
        series: Series,
        order: Order,
        positions: Range<usize>,
    ) -> KernelResult<()> {
        let [times, values] = &mut self.gathered;
        // SAFETY: forwarded to the caller, in both calls.
        let times = unsafe { series.times.values::<i64>(order, positions.clone(), times) }?;
        // SAFETY: as above.
        let values = unsafe { series.values.values::<V>(order, positions.clone(), values) }?;
        let is_point = |time: i64, value: V| !time.is_null() & !value.is_null();
        self.base = positions.start;
        self.is_dense = times.iter().zip(values).fold(
            true,
            #[inline(always)]
            |is_dense, (&time, &value)| is_dense & is_point(time, value),
        );
        if self.is_dense {
            self.len = times.len();
            (self.times, self.values) = (times.as_ptr(), values.as_ptr().cast());
            return Ok(());
        }
        // 0.48 ns per row on ARM. The places from a table, 8 rows at a time, and a gather by
        // them take 0.5 to 0.65.
        // One more than the points, for the rows after the last one.
        let room = times.len() + 1;
        let [own_times, own_values] = &mut self.kept;
        let (own_times, own_values) = (own_times.of::<i64>(room)?, own_values.of::<V>(room)?);
        let places = self.places.of::<u64>(room)?;
        let mut len = 0;
        for (place, (&time, &value)) in (0..).zip(times.iter().zip(values)) {
            // SAFETY: no more points than rows, for which there is room.
            unsafe {
                *own_times.get_unchecked_mut(len) = time;
                *own_values.get_unchecked_mut(len) = value;
                *places.get_unchecked_mut(len) = place;
            }
            len += is_point(time, value) as usize;
        }
        self.len = len;
        (self.times, self.values) = (own_times.as_ptr(), own_values.as_ptr().cast());
        Ok(())
    }

    fn times(&self) -> &[i64] {
        // SAFETY: the last load left as many there.
        unsafe { slice::from_raw_parts(self.times, self.len) }
    }

    /// The values, of the type that was loaded.
    fn values<V: Measure>(&self) -> &[V] {
        // SAFETY: as above.
        unsafe { slice::from_raw_parts(self.values.cast(), self.len) }
    }

    /// The position of point `index`.
    #[inline(always)]
    fn position(&self, index: usize) -> usize {
        let place = if self.is_dense {
            index
        } else {
            self.places.read::<u64>(self.len)[index] as usize
        };
        self.base + place
    }

    /// The first point from `from` on that is not before `position`.
    #[inline(always)]
    fn point_at(&self, position: usize, from: usize) -> usize {
        let place = position - self.base;
        if self.is_dense {
            return place;
        }
        skip_while(self.places.read::<u64>(self.len), from, |&other| {
            other < place as u64
        })
    }
}

/// Whether the partition of a part of a task has rows in other tasks.
fn is_split(run: &Run) -> bool {
    run.start < run.lo || run.hi < run.end
}

/// Whether a timestamp is lower than the one before it.
#[inline(always)]
fn is_falling(times: &[i64]) -> bool {
    let pairs = times.iter().zip(times.iter().skip(1));
    pairs.fold(false, |is_falling, (before, time)| {
        is_falling | (time < before)
    })
}

/// The error of timestamps that do not ascend.
#[cold]
fn falls(name: &str, position: i32) -> KernelError {
    let message = format!("{name}() requires the timestamp argument in ascending ORDER BY order");
    KernelError::query(message).at(position)
}

/// The first index from `from` on whose value does not match `is_before`, which matches
/// none after it. Takes the fewer steps the closer it is.
#[inline(always)]
fn skip_while<T>(values: &[T], from: usize, is_before: impl Fn(&T) -> bool) -> usize {
    let mut lo = from;
    let mut step = 1;
    while let Some(value) = values.get(lo + step - 1) {
        if !is_before(value) {
            break;
        }
        lo += step;
        step *= 2;
    }
    let hi = (lo + step - 1).min(values.len());
    lo + values[lo..hi].partition_point(is_before)
}

/// Fewer values than this are compared one by one.
const SHORT: usize = 16;

/// Where the first of the least and the first of the greatest of `values` are, which has
/// some and no NULL.
#[inline(always)]
fn extremes<S: Simd, V: Measure>(simd: S, values: &[V]) -> (usize, usize) {
    if values.len() < SHORT {
        let (mut least, mut most) = (0, 0);
        for (index, value) in values.iter().enumerate() {
            if *value < values[least] {
                least = index;
            }
            if *value > values[most] {
                most = index;
            }
        }
        return (least, most);
    }
    let least = V::out::<false>(V::best::<false, _>(simd, values));
    let most = V::out::<true>(V::best::<true, _>(simd, values));
    (first_of(values, least), first_of(values, most))
}

/// Where the first of `values` is that equals `value`, which is among them.
#[inline(always)]
fn first_of<V: Measure>(values: &[V], value: V) -> usize {
    let mut blocks = values.chunks(SHORT);
    let block = blocks.position(
        #[inline(always)]
        |block| {
            block
                .iter()
                .fold(false, |found, other| found | (*other == value))
        },
    );
    let start = block.unwrap_or(0) * SHORT;
    let rest = values[start..].iter().position(|other| *other == value);
    start + rest.unwrap_or(0)
}

/// Numbers that lie evenly: number `i` is `(i * length + shift) / steps`, rounded down.
#[derive(Copy, Clone, Debug)]
struct Even {
    length: u64,
    shift: u64,
    steps: u64,
}

impl Even {
    /// The first number that is `value` or more, for a length above 0.
    fn from(self, value: u64) -> Mark {
        let Self { length, shift, steps } = self;
        let above = (value as u128 * steps as u128).saturating_sub(shift as u128);
        let index = above.div_ceil(length as u128);
        let scaled = index * length as u128 + shift as u128;
        Mark {
            index: index as u64,
            value: (scaled / steps as u128) as u64,
            rest: (scaled % steps as u128) as u64,
            width: length / steps,
            width_rest: length % steps,
            steps,
        }
    }
}

/// One of the numbers that lie evenly.
#[derive(Copy, Clone, Debug)]
struct Mark {
    index: u64,
    value: u64,
    rest: u64,
    width: u64,
    width_rest: u64,
    steps: u64,
}

impl Mark {
    /// Goes on to the next number.
    #[inline(always)]
    fn step(&mut self) {
        self.index += 1;
        self.value = self.value.wrapping_add(self.width);
        self.rest += self.width_rest;
        if self.rest >= self.steps {
            self.rest -= self.steps;
            self.value = self.value.wrapping_add(1);
        }
    }
}
