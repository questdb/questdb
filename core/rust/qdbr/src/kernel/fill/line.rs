/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! The values between two rows of data: on the line through their values, or a part of
//! the way between their points.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::haversine::Way;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::cast::d2i;
use crate::kernel::expr::ops::kernels::{splat, Lane, LANES, V};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{OwnedVector, Value};
use crate::kernel::expr::view::View;
use crate::kernel::fill::columns::{Column, Data, TAIL_FLAG};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use alloc_checked::claim::Claim;
use std::ops::Range;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Mask, Select};

/// Values at the start end of each line: carried state followed by rows of data in the batch.
#[derive(Copy, Clone)]
pub(super) struct FromValues<'a, T> {
    last: &'a [T],
    own: &'a [T],
}

impl<'a, T: Copy + Default> FromValues<'a, T> {
    pub fn new(last: &'a [T], own: &'a [T]) -> Self {
        Self { last, own }
    }

    #[inline(always)]
    pub fn get(self, pick: u32) -> T {
        let pick = pick as usize;
        if let Some(&value) = self.last.get(pick) {
            value
        } else {
            self.own
                .get(pick - self.last.len())
                .copied()
                .unwrap_or_default()
        }
    }
}

/// Values at the far end of each line: carried state followed by `data.nexts` into `base` / `tail`.
#[derive(Copy, Clone)]
pub(super) struct EndValues<'a, T> {
    last: &'a [T],
    base: &'a [T],
    tail: &'a [T],
    nexts: &'a [u32],
    first: usize,
}

impl<'a, T: Copy + Default> EndValues<'a, T> {
    pub fn new(
        last: &'a [T],
        base: &'a [T],
        tail: &'a [T],
        nexts: &'a [u32],
        first: usize,
    ) -> Self {
        Self { last, base, tail, nexts, first }
    }

    #[inline(always)]
    pub fn get(self, pick: u32) -> T {
        let pick = pick as usize;
        if let Some(&value) = self.last.get(pick) {
            return value;
        }
        let row = self.first + (pick - self.last.len());
        let next = self.nexts.get(row).copied().unwrap_or(0);
        if next & TAIL_FLAG == 0 {
            self.base.get(next as usize).copied().unwrap_or_default()
        } else {
            self.tail
                .get((next & !TAIL_FLAG) as usize)
                .copied()
                .unwrap_or_default()
        }
    }
}

/// The weights of the two values of [`LANES`] rows.
#[derive(Copy, Clone)]
struct Weights {
    from: V<f64>,
    to: V<f64>,
    sum: V<f64>,
}

impl Claim for Weights {}

/// The lines through the values that a batch reads, each with its two ends.
pub(super) struct LineTable {
    /// The buckets of the ends.
    buckets: AcVec<[i64; 2]>,
    /// See [`LineTable::weigh`].
    weights: AcVec<Weights>,
}

impl Renew for LineTable {
    fn renew(&mut self, excess: &mut Excess) {
        self.buckets.renew(excess);
        self.weights.renew(excess);
    }
}

impl LineTable {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            buckets: AcVec::new_in(allocator.clone()),
            weights: AcVec::new_in(allocator.clone()),
        }
    }

    /// Populates `buckets` for all `last.len() + own.len()` lines using `from` and `to`.
    pub fn begin_resolved(
        &mut self,
        from: FromValues<'_, i64>,
        to: EndValues<'_, i64>,
        count: usize,
    ) -> KernelResult<()> {
        self.buckets.clear();
        self.buckets.reserve(count)?;
        for pick in 0..count as u32 {
            self.buckets.push([from.get(pick), to.get(pick)])?;
        }
        Ok(())
    }

    /// The buckets of both ends of a line.
    pub fn ends(&self, line: usize) -> [i64; 2] {
        self.buckets.get(line).copied().unwrap_or_default()
    }

    /// Weighs the values at both ends for each of `buckets`, reading `[x1, x2]` from `self.buckets`.
    pub fn weigh(&mut self, buckets: &[i64], picks: &[u32]) -> KernelResult<()> {
        let ends = &self.buckets;
        weigh_into(
            Tier::detect(),
            &mut self.weights,
            buckets,
            picks,
            #[inline(always)]
            |line| ends.get(line as usize).copied().unwrap_or_default(),
        )
    }

    /// Weighs the values at both ends for each gap directly without populating `self.buckets`.
    pub fn weigh_direct(
        &mut self,
        buckets: &[i64],
        picks: &[u32],
        from: FromValues<'_, i64>,
        to: EndValues<'_, i64>,
    ) -> KernelResult<()> {
        weigh_into(
            Tier::detect(),
            &mut self.weights,
            buckets,
            picks,
            #[inline(always)]
            |line| [from.get(line), to.get(line)],
        )
    }

    /// Writes interpolated values for `picks` directly from `last` and `data`, placing `rows`
    /// data values either at their indices in `rows` or appended behind `picks` when `rows` is `None`.
    #[allow(clippy::too_many_arguments)]
    pub fn write(
        &self,
        ty: SqlType,
        last_from: &Column,
        last_to: &Column,
        data: &Data,
        own_base: usize,
        tail_idx: usize,
        data_rows: &Range<usize>,
        picks: &[u32],
        rows: Option<&[u32]>,
        values: &mut OwnedVector,
    ) -> KernelResult<()> {
        let base_col = data.base(own_base)?;
        let tail_col = data.tail(tail_idx)?;
        let own_bytes = base_col.bytes(data_rows.clone());
        let weights = &self.weights;
        with_number!(ty, T => {
            let own_count = data_rows.len();
            let values = values.dense::<T>(picks.len() + rows.map_or(own_count, |_| 0))?;
            let (values, behind) = values.split_at_mut(picks.len());
            copy_values(own_bytes, behind);
            if picks.is_empty() {
                return Ok(());
            }
            let base = base_col.values::<T>()?;
            let own = base.get(data_rows.clone()).unwrap_or_default();
            let from = FromValues::new(last_from.values::<T>()?, own);
            let to = EndValues::new(
                last_to.values::<T>()?,
                base,
                tail_col.values::<T>()?,
                &data.nexts,
                data_rows.start,
            );
            let ends = #[inline(always)]
            |row: usize| {
                let line = picks.get(row).copied().unwrap_or_default();
                (from.get(line), to.get(line))
            };
            dispatch(Tier::detect(), Interpolate { weights, ends, values });
            if let Some(rows) = rows {
                for (&row, &value) in rows.iter().zip(own) {
                    if let Some(slot) = values.get_mut(row as usize) {
                        *slot = value;
                    }
                }
            }
            Ok(())
        })
    }
}

fn weigh_into(
    tier: Tier,
    weights: &mut AcVec<Weights>,
    buckets: &[i64],
    picks: &[u32],
    ends: impl Fn(u32) -> [i64; 2],
) -> KernelResult<()> {
    let count = buckets.len().min(picks.len());
    weights.clear();
    if count == 0 {
        return Ok(());
    }
    let chunks = count.div_ceil(LANES);
    weights.resize(
        chunks,
        Weights { from: splat(0.0), to: splat(0.0), sum: splat(1.0) },
    )?;
    dispatch(
        tier,
        WeighInto {
            buckets: &buckets[..count],
            picks: &picks[..count],
            ends,
            out: &mut weights[..],
        },
    );
    Ok(())
}

struct WeighInto<'a, F> {
    buckets: &'a [i64],
    picks: &'a [u32],
    ends: F,
    out: &'a mut [Weights],
}

impl<F: Fn(u32) -> [i64; 2]> SimdTask for WeighInto<'_, F> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let Self { buckets, picks, ends, out } = self;
        let (b_chunks, b_tail) = buckets.as_chunks::<LANES>();
        let (p_chunks, p_tail) = picks.as_chunks::<LANES>();
        for ((b_chunk, p_chunk), dst) in b_chunks.iter().zip(p_chunks).zip(out.iter_mut()) {
            let (mut x1, mut x2) = ([0i64; LANES], [0i64; LANES]);
            for at in 0..LANES {
                [x1[at], x2[at]] = ends(p_chunk[at]);
            }
            let bv = V::from_array(*b_chunk);
            let x1v = V::from_array(x1);
            let x2v = V::from_array(x2);
            // When `x1`, `x2`, and `bucket` share the same sign bit in every lane, all pairwise
            // differences stay in `[i64::MIN + 1, i64::MAX]`, so neither subtraction nor negation
            // overflows `i64` and `i64 -> f64` is bit-exact with `i128 -> f64`.
            if ((x1v ^ x2v) | (x1v ^ bv)).simd_ge(splat(0)).all() {
                let flip = x2v.simd_lt(x1v).to_simd();
                let f_i = ((x2v - bv) ^ flip) - flip;
                let t_i = ((bv - x1v) ^ flip) - flip;
                let s_i = ((x2v - x1v) ^ flip) - flip;
                *dst = Weights {
                    from: simd.i64_to_f64(f_i),
                    to: simd.i64_to_f64(t_i),
                    sum: simd.i64_to_f64(s_i),
                };
            } else {
                *dst = weigh_chunk_i128(b_chunk, &x1, &x2);
            }
        }
        if !b_tail.is_empty() {
            if let Some(dst) = out.last_mut() {
                let (mut from, mut to, mut sum) = ([0.0; LANES], [0.0; LANES], [1.0; LANES]);
                for (at, (&bucket, &line)) in b_tail.iter().zip(p_tail).enumerate() {
                    let [x1, x2] = ends(line);
                    let (x1, x2, bucket) = (x1 as i128, x2 as i128, bucket as i128);
                    // the line behind the last row of a key leads back in time
                    let sign = if x2 < x1 { -1i128 } else { 1i128 };
                    from[at] = ((x2 - bucket) * sign) as f64;
                    to[at] = ((bucket - x1) * sign) as f64;
                    sum[at] = ((x2 - x1) * sign) as f64;
                }
                *dst = Weights {
                    from: V::from_array(from),
                    to: V::from_array(to),
                    sum: V::from_array(sum),
                };
            }
        }
    }
}

/// Exact `i128` fallback for chunks where `x1`, `x2`, and `bucket` span zero.
#[cold]
#[inline(never)]
fn weigh_chunk_i128(buckets: &[i64; LANES], x1s: &[i64; LANES], x2s: &[i64; LANES]) -> Weights {
    let (mut from, mut to, mut sum) = ([0.0; LANES], [0.0; LANES], [1.0; LANES]);
    for at in 0..LANES {
        let (x1, x2, bucket) = (x1s[at] as i128, x2s[at] as i128, buckets[at] as i128);
        // the line behind the last row of a key leads back in time
        let sign = if x2 < x1 { -1i128 } else { 1i128 };
        from[at] = ((x2 - bucket) * sign) as f64;
        to[at] = ((bucket - x1) * sign) as f64;
        sum[at] = ((x2 - x1) * sign) as f64;
    }
    Weights {
        from: V::from_array(from),
        to: V::from_array(to),
        sum: V::from_array(sum),
    }
}

fn copy_values<T: Value>(from: &[u8], to: &mut [T]) {
    let size = from.len().min(size_of_val(to));
    // SAFETY: both have as many bytes, which are not the same.
    unsafe { (to.as_mut_ptr() as *mut u8).copy_from_nonoverlapping(from.as_ptr(), size) };
}

/// Whether [`Lines::write`] computes values of a type.
pub(super) fn is_linear(ty: SqlType) -> bool {
    matches!(
        ty.tag(),
        tag::BYTE | tag::SHORT | tag::CHAR | tag::INT | tag::LONG | tag::FLOAT | tag::DOUBLE
    )
}

/// Runs `$body` with `$T` as the Rust type of a number of the SQL type `$ty`.
macro_rules! with_number {
    ($ty:expr, $T:ident => $body:expr) => {
        match $ty.tag() {
            tag::BYTE => {
                type $T = i8;
                $body
            }
            tag::SHORT => {
                type $T = i16;
                $body
            }
            tag::CHAR => {
                type $T = u16;
                $body
            }
            tag::INT => {
                type $T = i32;
                $body
            }
            tag::LONG => {
                type $T = i64;
                $body
            }
            tag::FLOAT => {
                type $T = f32;
                $body
            }
            tag::DOUBLE => {
                type $T = f64;
                $body
            }
            _ => Err(KernelError::invalid(format!(
                "no line through values of {}",
                $ty
            ))),
        }
    };
}
use with_number;

/// A number that lies on a line, converted as Java converts it.
trait Number: Lane + PartialEq {
    /// NULL, for a type that has a value of its own for it.
    const NULL: Option<Self>;

    fn to_doubles<S: Simd>(simd: S, values: V<Self>) -> V<f64>;

    /// Of values that are no NaN: a line that goes on behind its two rows may leave the range,
    /// whose last number it then has.
    fn of_doubles<S: Simd>(simd: S, values: V<f64>) -> V<Self>;
}

macro_rules! number {
    ($T:ty, $null:expr, ($simd:ident, $values:ident) => $to_doubles:expr, ($simd2:ident, $doubles:ident) => $of_doubles:expr) => {
        impl Number for $T {
            const NULL: Option<Self> = $null;

            #[inline(always)]
            fn to_doubles<S: Simd>($simd: S, $values: V<Self>) -> V<f64> {
                $to_doubles
            }

            #[inline(always)]
            fn of_doubles<S: Simd>($simd2: S, $doubles: V<f64>) -> V<Self> {
                $of_doubles
            }
        }
    };
}

// a double becomes a shorter integer than an INT by way of an INT, whose high bits go
number!(i8, None, (_s, values) => values.cast(), (_s, doubles) => d2i(doubles).cast());
number!(i16, None, (_s, values) => values.cast(), (_s, doubles) => d2i(doubles).cast());
number!(u16, Some(0), (_s, values) => values.cast(), (_s, doubles) => d2i(doubles).cast());
number!(i32, Some(i32::MIN), (_s, values) => values.cast(), (_s, doubles) => d2i(doubles));
number!(
    i64,
    Some(i64::MIN),
    (simd, values) => simd.i64_to_f64(values),
    (simd, doubles) => simd.f64_to_i64_sat(doubles)
);
number!(f32, None, (_s, values) => values.cast(), (_s, doubles) => doubles.cast());
number!(f64, None, (_s, values) => values, (_s, doubles) => doubles);

/// The value on the line between two, by their weights.
#[inline(always)]
fn between(from: V<f64>, to: V<f64>, weights: &Weights) -> V<f64> {
    let value = (from * weights.from + to * weights.to) / weights.sum;
    let is_finite = value.is_finite();
    if is_finite.all() {
        return value;
    }
    // the products of large values overflow where their parts of the sum do not
    let parts = from * (weights.from / weights.sum) + to * (weights.to / weights.sum);
    is_finite.select(value, parts)
}

/// The values between two rows of data each, or those of a row whose two are the same one.
#[inline(always)]
fn number_between<S: Simd, T: Number>(simd: S, from: V<T>, to: V<T>, weights: &Weights) -> V<T>
where
    V<T>: SimdPartialEq<Mask = Mask<T::Mask, LANES>>,
{
    let line = T::of_doubles(
        simd,
        between(T::to_doubles(simd, from), T::to_doubles(simd, to), weights),
    );
    let line = match T::NULL {
        Some(null) => {
            let is_null = from.simd_eq(splat(null)) | to.simd_eq(splat(null));
            is_null.select(splat(null), line)
        }
        None => line,
    };
    // a line without a second end has that one's value, NULL or what lasts
    let is_point = weights.sum.simd_eq(splat(0.0));
    is_point.cast::<T::Mask>().select(to, line)
}

/// Writes the value of each row on its line, whose ends `ends` returns.
struct Interpolate<'a, T, F> {
    weights: &'a [Weights],
    ends: F,
    values: &'a mut [T],
}

impl<T: Number, F: Fn(usize) -> (T, T)> SimdTask for Interpolate<'_, T, F>
where
    V<T>: SimdPartialEq<Mask = Mask<T::Mask, LANES>>,
{
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let Self { weights, ends, values } = self;
        let (chunks, rest) = values.as_chunks_mut::<LANES>();
        let mut first = 0;
        let mut weights = weights.iter();
        for (chunk, weights) in chunks.iter_mut().zip(&mut weights) {
            let (mut from, mut to) = ([T::default(); LANES], [T::default(); LANES]);
            for at in 0..LANES {
                (from[at], to[at]) = ends(first + at);
            }
            *chunk =
                number_between(simd, V::from_array(from), V::from_array(to), weights).to_array();
            first += LANES;
        }
        if !rest.is_empty() {
            if let Some(weights) = weights.next() {
                let (mut from, mut to) = ([T::default(); LANES], [T::default(); LANES]);
                for (at, (from, to)) in from.iter_mut().zip(&mut to).enumerate().take(rest.len()) {
                    (*from, *to) = ends(first + at);
                }
                let line = number_between(simd, V::from_array(from), V::from_array(to), weights)
                    .to_array();
                for (dst, &src) in rest.iter_mut().zip(line.iter()) {
                    *dst = src;
                }
            }
        }
    }
}

struct WritePoint<T> {
    from: T,
    to: T,
    weights: Weights,
}

impl<T: Number> SimdTask for WritePoint<T>
where
    V<T>: SimdPartialEq<Mask = Mask<T::Mask, LANES>>,
{
    type Output = T;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> T {
        number_between(simd, splat(self.from), splat(self.to), &self.weights)[0]
    }
}

/// Writes to `target` the value of the type `ty` at `x` on the line through `ends`, two others
/// at `x1` and `x2`.
///
/// # Safety
/// These are the places of values of the type, and no one else uses the one at `target`.
pub(super) unsafe fn write_point(
    ty: SqlType,
    ends: [*const u8; 2],
    target: *mut u8,
    [x1, x, x2]: [i64; 3],
) -> KernelResult<()> {
    with_number!(ty, T => {
        let (x1, x, x2) = (x1 as i128, x as i128, x2 as i128);
        let weights = Weights {
            from: splat((x2 - x) as f64),
            to: splat((x - x1) as f64),
            sum: splat((x2 - x1) as f64),
        };
        // SAFETY: forwarded to the caller, in the whole block.
        unsafe {
            let [from, to] = ends.map(|end| (end as *const T).read_unaligned());
            let value = dispatch(Tier::detect(), WritePoint { from, to, weights });
            (target as *mut T).write_unaligned(value);
        }
        Ok(())
    })
}

/// The state of a `haversine_dist_deg()`, a BINARY, unless it is NULL.
///
/// # Safety
/// Its bytes are readable.
pub(super) unsafe fn way_of(state: View) -> KernelResult<Option<Way>> {
    if state.is_null() {
        return Ok(None);
    }
    if state.len() != size_of::<Way>() {
        let size = state.len();
        return Err(KernelError::invalid(format!(
            "the state of a way in {size} bytes"
        )));
    }
    // SAFETY: the bytes are readable (caller), and as many as the state has.
    Ok(Some(unsafe {
        (state.address() as *const Way).read_unaligned()
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::simd::Isa;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    fn oracle_weights(x1: i64, x2: i64, bucket: i64) -> (f64, f64, f64) {
        let (x1, x2, bucket) = (x1 as i128, x2 as i128, bucket as i128);
        let sign = if x2 < x1 { -1i128 } else { 1i128 };
        (
            ((x2 - bucket) * sign) as f64,
            ((bucket - x1) * sign) as f64,
            ((x2 - x1) * sign) as f64,
        )
    }

    fn oracle_interp_i64(from: i64, to: i64, w: (f64, f64, f64)) -> i64 {
        if w.2 == 0.0 {
            return to;
        }
        if from == i64::MIN || to == i64::MIN {
            return i64::MIN;
        }
        let (f, t) = (from as f64, to as f64);
        let v = (f * w.0 + t * w.1) / w.2;
        let v = if v.is_finite() {
            v
        } else {
            f * (w.0 / w.2) + t * (w.1 / w.2)
        };
        v as i64
    }

    #[test]
    fn weigh_into_matches_i128_oracle_across_tiers() {
        let tas = TestAllocatorState::new();
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let cases: Vec<(Vec<i64>, Vec<[i64; 2]>)> = vec![
            // Same-sign post-1970 (fast SIMD path), including extreme positive spans
            (
                vec![0, 5, 10, 100, i64::MAX / 2, i64::MAX - 1, i64::MAX, 42, 17],
                vec![
                    [0, 10],
                    [0, 10],
                    [10, 0],
                    [50, 200],
                    [0, i64::MAX],
                    [i64::MAX, 0],
                    [i64::MAX, i64::MAX],
                    [100, 200],
                    [200, 100],
                ],
            ),
            // Same-sign pre-1970 negative timestamps (fast SIMD path)
            (
                vec![
                    i64::MIN,
                    i64::MIN + 1,
                    -1_000_000,
                    -50,
                    -1,
                    -100,
                    -10,
                    -2,
                    -5,
                ],
                vec![
                    [i64::MIN, -1],
                    [-1, i64::MIN],
                    [-2_000_000, -500_000],
                    [-100, -10],
                    [-10, -100],
                    [-1, -1],
                    [i64::MIN, i64::MIN + 1],
                    [i64::MIN + 1, i64::MIN],
                    [-5, -1],
                ],
            ),
            // Zero-crossing + overflow fallback chunks (`weigh_chunk_i128`)
            (
                vec![0, -1, 1, i64::MIN, i64::MAX, 0, -500, 500, 0],
                vec![
                    [i64::MIN, i64::MAX],
                    [i64::MAX, i64::MIN],
                    [-10, 10],
                    [i64::MIN, i64::MAX],
                    [i64::MIN, i64::MAX],
                    [-1, 1],
                    [-1000, 1000],
                    [1000, -1000],
                    [i64::MIN + 1, i64::MAX],
                ],
            ),
        ];

        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            let mut weights = AcVec::new_in(tas.allocator());
            for (buckets, ends_list) in &cases {
                let picks: Vec<u32> = (0..buckets.len() as u32).collect();
                weigh_into(tier, &mut weights, buckets, &picks, |i| {
                    ends_list[i as usize]
                })
                .unwrap();
                for (row, (&b, &[x1, x2])) in buckets.iter().zip(ends_list).enumerate() {
                    let w = &weights[row / LANES];
                    let lane = row % LANES;
                    let (ef, et, es) = oracle_weights(x1, x2, b);
                    assert_eq!(
                        w.from[lane].to_bits(),
                        ef.to_bits(),
                        "{}: row={row}",
                        tier.isa().name()
                    );
                    assert_eq!(
                        w.to[lane].to_bits(),
                        et.to_bits(),
                        "{}: row={row}",
                        tier.isa().name()
                    );
                    assert_eq!(
                        w.sum[lane].to_bits(),
                        es.to_bits(),
                        "{}: row={row}",
                        tier.isa().name()
                    );
                }
            }
            // Sweep sizes 0..=33 with mixed same-sign and crossing chunks
            for len in 0..=33 {
                let mut buckets = Vec::with_capacity(len);
                let mut ends_list = Vec::with_capacity(len);
                for i in 0..len {
                    let (b, x1, x2) = match (i / LANES) % 3 {
                        0 => (
                            rng.random_range(0..=i64::MAX),
                            rng.random_range(0..=i64::MAX),
                            rng.random_range(0..=i64::MAX),
                        ),
                        1 => (
                            rng.random_range(i64::MIN..0),
                            rng.random_range(i64::MIN..0),
                            rng.random_range(i64::MIN..0),
                        ),
                        _ => (
                            rng.random::<i64>(),
                            rng.random::<i64>(),
                            rng.random::<i64>(),
                        ),
                    };
                    buckets.push(b);
                    ends_list.push([x1, x2]);
                }
                let picks: Vec<u32> = (0..len as u32).collect();
                weigh_into(tier, &mut weights, &buckets, &picks, |i| {
                    ends_list[i as usize]
                })
                .unwrap();
                assert_eq!(weights.len(), len.div_ceil(LANES));
                for (row, (&b, &[x1, x2])) in buckets.iter().zip(&ends_list).enumerate() {
                    let w = &weights[row / LANES];
                    let lane = row % LANES;
                    let (ef, et, es) = oracle_weights(x1, x2, b);
                    assert_eq!(
                        w.from[lane].to_bits(),
                        ef.to_bits(),
                        "{}: len={len} row={row}",
                        tier.isa().name()
                    );
                    assert_eq!(
                        w.to[lane].to_bits(),
                        et.to_bits(),
                        "{}: len={len} row={row}",
                        tier.isa().name()
                    );
                    assert_eq!(
                        w.sum[lane].to_bits(),
                        es.to_bits(),
                        "{}: len={len} row={row}",
                        tier.isa().name()
                    );
                }
            }
            // Mismatched `buckets.len() != picks.len()` truncates to `min(buckets.len(), picks.len())`
            for &(b_len, p_len) in &[(5usize, 13usize), (19, 7), (0, 10), (10, 0)] {
                let buckets: Vec<i64> = (0..b_len as i64).map(|i| i * 10 + 5).collect();
                let picks: Vec<u32> = (0..p_len as u32).collect();
                let ends_list: Vec<[i64; 2]> = (0..b_len.max(p_len) as i64)
                    .map(|i| [i * 10, i * 10 + 20])
                    .collect();
                weigh_into(tier, &mut weights, &buckets, &picks, |i| {
                    ends_list[i as usize]
                })
                .unwrap();
                let expected_count = b_len.min(p_len);
                assert_eq!(weights.len(), expected_count.div_ceil(LANES));
                for row in 0..expected_count {
                    let w = &weights[row / LANES];
                    let lane = row % LANES;
                    let [x1, x2] = ends_list[row];
                    let (ef, et, es) = oracle_weights(x1, x2, buckets[row]);
                    assert_eq!(w.from[lane].to_bits(), ef.to_bits());
                    assert_eq!(w.to[lane].to_bits(), et.to_bits());
                    assert_eq!(w.sum[lane].to_bits(), es.to_bits());
                }
            }
        }
    }

    #[test]
    fn interpolate_i64_matches_oracle_across_tiers() {
        let tas = TestAllocatorState::new();
        let pairs: Vec<(i64, i64, (f64, f64, f64))> = vec![
            (i64::MIN, 100, (1.0, 1.0, 2.0)),
            (100, i64::MIN, (1.0, 1.0, 2.0)),
            (i64::MIN, i64::MIN, (1.0, 1.0, 2.0)),
            // sum == 0.0 -> between produces NaN, is_point selects `to` (including LONG_NULL)
            (10, 20, (0.0, 0.0, 0.0)),
            (10, i64::MIN, (0.0, 0.0, 0.0)),
            // Truncation toward zero for positive and negative fractions
            (0, 3, (1.0, 1.0, 2.0)),
            (0, -3, (1.0, 1.0, 2.0)),
            (-10, 5, (2.0, 1.0, 3.0)),
            // Extreme values + saturation past i64::MAX and below i64::MIN
            (i64::MIN + 1, i64::MAX, (1.0, 1.0, 2.0)),
            (0, i64::MAX, (-1.0, 2.0, 1.0)),
            (0, i64::MIN + 1, (-1.0, 2.0, 1.0)),
            (i64::MAX, i64::MAX, (1.0, 1.0, 2.0)),
            (i64::MIN + 1, i64::MIN + 1, (1.0, 1.0, 2.0)),
            // Large products triggering overflow fallback in `between`
            (i64::MAX, i64::MAX - 1024, (1e300, 1e300, 2e300)),
            (1_000_000_000_000, -1_000_000_000_000, (3.0, 7.0, 10.0)),
            (-1, 1, (1.0, 2.0, 3.0)),
            (42, 42, (5.0, 10.0, 15.0)),
        ];

        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for len in 0..=pairs.len() {
                let chunks = len.div_ceil(LANES);
                let mut weights = AcVec::new_in(tas.allocator());
                weights
                    .resize(
                        chunks,
                        Weights { from: splat(0.0), to: splat(0.0), sum: splat(1.0) },
                    )
                    .unwrap();
                for (i, &(_, _, (wf, wt, ws))) in pairs[..len].iter().enumerate() {
                    let w = &mut weights[i / LANES];
                    let lane = i % LANES;
                    w.from[lane] = wf;
                    w.to[lane] = wt;
                    w.sum[lane] = ws;
                }
                let mut out = vec![0i64; len];
                dispatch(
                    tier,
                    Interpolate {
                        weights: &weights[..],
                        ends: #[inline(always)]
                        |row: usize| (pairs[row].0, pairs[row].1),
                        values: &mut out,
                    },
                );
                for (row, &(from, to, w)) in pairs[..len].iter().enumerate() {
                    let expected = oracle_interp_i64(from, to, w);
                    assert_eq!(
                        out[row],
                        expected,
                        "{}: len={len} row={row} from={from} to={to} w={w:?}",
                        tier.isa().name()
                    );
                }
            }
        }

        // Exercise `write_point` for `SqlType::LONG` on normal, NULL, extreme saturation, and x1 == x2
        let point_cases: &[(i64, i64, [i64; 3], i64)] = &[
            (10, 20, [0, 5, 10], 15),
            (i64::MIN, 100, [0, 5, 10], i64::MIN),
            (100, i64::MIN, [0, 5, 10], i64::MIN),
            (i64::MIN, i64::MIN, [0, 5, 10], i64::MIN),
            // x1 == x2 -> sum == 0.0 -> selects `to` (including LONG_NULL)
            (10, 99, [42, 42, 42], 99),
            (10, i64::MIN, [42, 42, 42], i64::MIN),
            // Extreme extrapolation saturating past i64::MAX and below i64::MIN
            (0, i64::MAX, [0, 2, 1], i64::MAX),
            (0, i64::MIN + 1, [0, 2, 1], i64::MIN),
            (i64::MIN + 1, i64::MAX, [i64::MIN, 0, i64::MAX], 0),
        ];
        for &(from, to, xs, expected) in point_cases {
            let mut target = 0i64;
            let ends = [
                &from as *const i64 as *const u8,
                &to as *const i64 as *const u8,
            ];
            // SAFETY: `from`, `to`, and `target` are valid stack-allocated `i64`s.
            unsafe {
                write_point(SqlType::LONG, ends, &mut target as *mut i64 as *mut u8, xs).unwrap();
            }
            assert_eq!(
                target, expected,
                "write_point from={from} to={to} xs={xs:?}"
            );
        }
    }

    #[test]
    fn interpolates_f64_across_chunk_boundaries_and_specials() {
        let tas = TestAllocatorState::new();
        let pairs: &[(f64, f64, (f64, f64, f64))] = &[
            (10.0, 20.0, (1.0, 1.0, 2.0)),
            (20.0, 10.0, (1.0, 3.0, 4.0)),
            (-100.5, -250.5, (3.0, 1.0, 4.0)),
            (-0.0, -0.0, (1.0, 1.0, 2.0)),
            (-0.0, 0.0, (1.0, 1.0, 2.0)),
            (0.0, -0.0, (0.0, 0.0, 0.0)),
            (f64::NAN, 5.0, (1.0, 1.0, 2.0)),
            (5.0, f64::NAN, (1.0, 1.0, 2.0)),
            (f64::INFINITY, 10.0, (1.0, 1.0, 2.0)),
            (10.0, f64::NEG_INFINITY, (1.0, 1.0, 2.0)),
            (f64::INFINITY, f64::NEG_INFINITY, (1.0, 1.0, 2.0)),
            (1.0, f64::INFINITY, (0.0, 0.0, 0.0)),
            (1.0, f64::NEG_INFINITY, (0.0, 0.0, 0.0)),
            (1.0, f64::NAN, (0.0, 0.0, 0.0)),
            (-1.25e12, -3.75e12, (2.0, 6.0, 8.0)),
            (42.25, -17.75, (7.0, 3.0, 10.0)),
            (1e-300, -1e-300, (1.0, 1.0, 2.0)),
            (1e300, -1e300, (1.0, 3.0, 4.0)),
            (3.5, 3.5, (5.0, 9.0, 14.0)),
        ];
        assert!(pairs.len() >= 2 * LANES + 3);

        let lengths = [
            0,
            1,
            LANES - 1,
            LANES,
            LANES + 1,
            2 * LANES - 1,
            2 * LANES,
            2 * LANES + 3,
        ];
        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for len in lengths {
                let chunks = len.div_ceil(LANES);
                let mut weights = AcVec::new_in(tas.allocator());
                weights
                    .resize(
                        chunks,
                        Weights { from: splat(0.0), to: splat(0.0), sum: splat(1.0) },
                    )
                    .unwrap();
                for (i, &(_, _, (wf, wt, ws))) in pairs[..len].iter().enumerate() {
                    let w = &mut weights[i / LANES];
                    let lane = i % LANES;
                    w.from[lane] = wf;
                    w.to[lane] = wt;
                    w.sum[lane] = ws;
                }
                let mut out = vec![0.0f64; len];
                dispatch(
                    tier,
                    Interpolate {
                        weights: &weights[..],
                        ends: #[inline(always)]
                        |row: usize| (pairs[row].0, pairs[row].1),
                        values: &mut out,
                    },
                );
                for (row, &(from, to, (wf, wt, ws))) in pairs[..len].iter().enumerate() {
                    // Compare against single-lane `WritePoint` (exact SIMD semantics including FMA).
                    let point_w = Weights { from: splat(wf), to: splat(wt), sum: splat(ws) };
                    let expected = dispatch(tier, WritePoint { from, to, weights: point_w });
                    if expected.is_nan() {
                        assert!(
                            out[row].is_nan(),
                            "{}: len={len} row={row} from={from} to={to} got={}",
                            tier.isa().name(),
                            out[row]
                        );
                    } else {
                        assert_eq!(
                            out[row].to_bits(),
                            expected.to_bits(),
                            "{}: len={len} row={row} from={from} to={to} got={} expected={expected}",
                            tier.isa().name(),
                            out[row]
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn interpolates_all_numeric_types_across_chunk_boundaries_and_tiers() {
        let tas = TestAllocatorState::new();
        let lengths: [usize; 8] = [0, 1, 7, 8, 9, 15, 16, 17];
        let ws: &[(f64, f64, f64)] = &[
            (1.0, 1.0, 2.0),
            (3.0, 1.0, 4.0),
            (1.0, 3.0, 4.0),
            (0.0, 0.0, 0.0),
            (2.0, 5.0, 7.0),
            (1.0, 0.0, 1.0),
            (0.0, 1.0, 1.0),
            (5.0, 5.0, 10.0),
            (1.0, 2.0, 3.0),
            (4.0, 1.0, 5.0),
            (1.0, 4.0, 5.0),
            (0.0, 0.0, 0.0),
            (7.0, 3.0, 10.0),
            (3.0, 7.0, 10.0),
            (1.0, 1.0, 2.0),
            (2.0, 1.0, 3.0),
            (9.0, 1.0, 10.0),
        ];

        macro_rules! check_type {
            ($T:ty, $pairs:expr, $eq:expr) => {{
                let pairs: &[($T, $T)] = $pairs;
                for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                    for &len in &lengths {
                        let chunks = len.div_ceil(LANES);
                        let mut weights = AcVec::new_in(tas.allocator());
                        weights
                            .resize(
                                chunks,
                                Weights {
                                    from: splat(0.0),
                                    to: splat(0.0),
                                    sum: splat(1.0),
                                },
                            )
                            .unwrap();
                        for (i, &(wf, wt, wsum)) in ws[..len].iter().enumerate() {
                            let w = &mut weights[i / LANES];
                            let lane = i % LANES;
                            w.from[lane] = wf;
                            w.to[lane] = wt;
                            w.sum[lane] = wsum;
                        }
                        let mut out = vec![<$T>::default(); len];
                        dispatch(
                            tier,
                            Interpolate {
                                weights: &weights[..],
                                ends: #[inline(always)]
                                |row: usize| pairs[row],
                                values: &mut out,
                            },
                        );
                        for row in 0..len {
                            let (wf, wt, wsum) = ws[row];
                            let point_w = Weights {
                                from: splat(wf),
                                to: splat(wt),
                                sum: splat(wsum),
                            };
                            let expected = dispatch(
                                tier,
                                WritePoint {
                                    from: pairs[row].0,
                                    to: pairs[row].1,
                                    weights: point_w,
                                },
                            );
                            assert!(
                                $eq(out[row], expected),
                                "{} {}: len={len} row={row} got={:?} expected={:?}",
                                std::any::type_name::<$T>(),
                                tier.isa().name(),
                                out[row],
                                expected
                            );
                        }
                    }
                }
            }};
        }

        check_type!(
            i8,
            &[
                (-100, 100),
                (i8::MIN, i8::MAX),
                (0, 127),
                (-5, 12),
                (10, 20),
                (-128, -64),
                (42, 42),
                (-1, 1),
                (50, -50),
                (0, 0),
                (1, 3),
                (7, -7),
                (120, 126),
                (-120, -126),
                (33, 99),
                (-33, 99),
                (15, 30),
            ],
            |a, b| a == b
        );
        check_type!(
            i16,
            &[
                (-1000, 1000),
                (i16::MIN, i16::MAX),
                (0, 30_000),
                (-500, 250),
                (100, 200),
                (-32_000, -16_000),
                (42, 42),
                (-1, 1),
                (500, -500),
                (0, 0),
                (1, 3),
                (7, -7),
                (30_000, 32_000),
                (-30_000, -32_000),
                (333, 999),
                (-333, 999),
                (150, 300),
            ],
            |a, b| a == b
        );
        // CHAR: 0 is NULL
        check_type!(
            u16,
            &[
                (0, 100),
                (100, 0),
                (0, 0),
                (10, 0),
                (65, 90),
                (1, u16::MAX),
                (42, 42),
                (1000, 2000),
                (500, 100),
                (1, 2),
                (60_000, 65_000),
                (99, 77),
                (33, 99),
                (0, 99),
                (15, 30),
                (100, 400),
                (5, 50),
            ],
            |a, b| a == b
        );
        // INT: i32::MIN is NULL
        check_type!(
            i32,
            &[
                (i32::MIN, 100),
                (100, i32::MIN),
                (i32::MIN, i32::MIN),
                (10, i32::MIN),
                (i32::MIN + 1, i32::MAX),
                (-1_000_000, 1_000_000),
                (42, 42),
                (-1, 1),
                (500_000, -500_000),
                (0, 0),
                (1, 3),
                (7, -7),
                (2_000_000_000, 2_100_000_000),
                (-2_000_000_000, -2_100_000_000),
                (333, 999),
                (-333, 999),
                (150, 300),
            ],
            |a, b| a == b
        );
        check_type!(
            f32,
            &[
                (f32::NAN, 10.0),
                (10.0, f32::NAN),
                (f32::INFINITY, 10.0),
                (1.0, f32::NAN),
                (-0.0, 0.0),
                (10.0, 20.0),
                (20.0, 10.0),
                (-100.5, -250.5),
                (1e20, -1e20),
                (0.0, 0.0),
                (1.5, 4.5),
                (7.25, -7.25),
                (1e-30, -1e-30),
                (f32::NEG_INFINITY, 5.0),
                (3.5, 3.5),
                (-42.0, 84.0),
                (0.125, 0.875),
            ],
            |a: f32, b: f32| (a.is_nan() && b.is_nan()) || a.to_bits() == b.to_bits()
        );
    }
}
