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

//! The row selections of the evaluator in vector code: which rows of a
//! selection a test keeps, the merge of the values of operands at their
//! rows, and the BOOLEAN logic of AND and OR.
//!
//! A selection lists rows of the batch in ascending order: the evaluator
//! derives every selection from the whole batch, or from another selection,
//! by a test. Vector code reads and writes the rows of a selection with
//! gathers and scatters, which AVX2 and AVX-512 run as instructions of their
//! own; a lane whose row lies outside a vector reads zero and writes nothing,
//! so even a malformed selection reaches no memory outside its vectors.
//!
//! A test maps the values of [`LANES`] rows to the bits of the rows it
//! keeps. [`split`] appends the kept rows and the others without a branch
//! per row: each row goes to the next slot of both outputs, and only the
//! output its bit names advances.

use std::marker::PhantomData;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::{SimdFloat, SimdUint};
use std::simd::{Mask, Select};

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::blocks::{equal, padded, Cell};
use crate::kernel::expr::ops::kernels::{
    boolean, gather, is_true, lanes, scatter as scatter_lanes, splat, Lane, Operand, ALL_LANES,
    LANES, V,
};
use crate::kernel::expr::types::{null_bytes, nulls, tag, SqlType};
use crate::kernel::expr::vector::{Sel, Value, Vector, MAX_WIDTH};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};

/// The test of a BOOLEAN condition: Java reads a BOOLEAN as `byte == 1`.
#[inline(always)]
pub fn holds(value: V<u8>) -> u64 {
    is_true(value).to_bitmask()
}

/// Appends to `hit` the rows of `sel` whose value in `value` passes `test`,
/// and to `miss`, when given, the others, both in ascending order.
pub fn split<T: Cell, F: Fn(T::Lanes) -> u64 + Copy>(
    tier: Tier,
    value: &Vector,
    sel: Sel,
    test: F,
    hit: &mut AcVec<u32>,
    miss: Option<&mut AcVec<u32>>,
) -> KernelResult<()> {
    dispatch(
        tier,
        Split {
            value,
            sel,
            test,
            hit,
            miss,
            types: PhantomData::<T>,
        },
    )
}

struct Split<'a, T, F> {
    value: &'a Vector,
    sel: Sel<'a>,
    test: F,
    hit: &'a mut AcVec<u32>,
    miss: Option<&'a mut AcVec<u32>>,
    types: PhantomData<T>,
}

/// One output of [`split`]: the rows past `start` of `rows`, of which the
/// first `count` hold kept rows.
struct Output<'a> {
    rows: &'a mut [u32],
    count: usize,
}

impl Output<'_> {
    /// Appends the rows from `base` whose bits are set in `lanes`, of a whole
    /// block. An output holds no more rows than it was offered, so that it has
    /// room for a block, unless it takes none at all.
    #[inline(always)]
    fn put_block(&mut self, base: usize, lanes: u64) {
        let lanes = lanes & ALL_LANES;
        if let Some(slots) = self.rows.get_mut(self.count..self.count + LANES) {
            let offsets = V::<u8>::from_array(SET_LANES[lanes as usize]).cast::<u32>();
            (splat(base as u32) + offsets).copy_to_slice(slots);
        }
        self.count += lanes.count_ones() as usize;
    }

    /// Writes `row` to the next slot, and moves past it when `keep` is 1.
    #[inline(always)]
    fn put(&mut self, row: usize, keep: usize) {
        if let Some(slot) = self.rows.get_mut(self.count) {
            *slot = row as u32;
        }
        self.count += keep;
    }
}

/// The lanes set in each mask of a block, in order, then zeros.
static SET_LANES: [[u8; LANES]; 1 << LANES] = {
    let mut table = [[0; LANES]; 1 << LANES];
    let mut mask = 0;
    while mask < table.len() {
        let (mut lane, mut count) = (0, 0);
        while lane < LANES {
            if mask >> lane & 1 != 0 {
                table[mask][count] = lane as u8;
                count += 1;
            }
            lane += 1;
        }
        mask += 1;
    }
    table
};

/// The rows a test keeps, and the others.
struct Routes<'a> {
    kept: Output<'a>,
    dropped: Output<'a>,
}

impl Routes<'_> {
    /// Sends the rows from `base`, a whole block, to the kept rows where their
    /// bits are set in `keep`, to the others elsewhere.
    #[inline(always)]
    fn put_block(&mut self, base: usize, keep: u64) {
        self.kept.put_block(base, keep);
        self.dropped.put_block(base, !keep);
    }

    /// Sends `row` to the kept rows when `keep` is 1, to the others when 0.
    #[inline(always)]
    fn put(&mut self, row: usize, keep: usize) {
        self.kept.put(row, keep);
        self.dropped.put(row, keep ^ 1);
    }
}

/// Appends to `hit` the rows that `route` keeps, and to `miss`, when given, the
/// others; `route` routes at most `n` rows.
#[inline(always)]
fn append_routed(
    n: usize,
    hit: &mut AcVec<u32>,
    mut miss: Option<&mut AcVec<u32>>,
    route: impl FnOnce(&mut Routes) -> KernelResult<()>,
) -> KernelResult<()> {
    let hit_start = hit.len();
    hit.resize(hit_start + n, 0)?;
    let miss_start = miss.as_ref().map_or(0, |miss| miss.len());
    if let Some(miss) = miss.as_deref_mut() {
        miss.resize(miss_start + n, 0)?;
    }
    let mut routes = Routes {
        kept: Output {
            rows: hit.get_mut(hit_start..).unwrap_or_default(),
            count: 0,
        },
        dropped: Output {
            rows: match miss.as_deref_mut() {
                Some(miss) => miss.get_mut(miss_start..).unwrap_or_default(),
                None => &mut [],
            },
            count: 0,
        },
    };
    route(&mut routes)?;
    let (kept, dropped) = (routes.kept.count, routes.dropped.count);
    hit.truncate(hit_start + kept);
    if let Some(miss) = miss {
        miss.truncate(miss_start + dropped);
    }
    Ok(())
}

/// Appends all rows of `sel` to `hit` when `is_kept`, else to `miss`, when
/// given.
#[inline(always)]
fn append_all(
    is_kept: bool,
    sel: Sel,
    hit: &mut AcVec<u32>,
    miss: Option<&mut AcVec<u32>>,
) -> KernelResult<()> {
    let target = if is_kept { Some(hit) } else { miss };
    if let Some(target) = target {
        target.reserve(sel.len())?;
        sel.try_for_each(|row| Ok(target.push(row as u32)?))?;
    }
    Ok(())
}

impl<T: Cell, F: Fn(T::Lanes) -> u64 + Copy> SimdTask for Split<'_, T, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { value, sel, test, hit, miss, .. } = self;
        if value.is_scalar() {
            // every row passes or none does
            let is_kept = test(T::load(&[value.first::<T>()?; LANES])) & 1 != 0;
            return append_all(is_kept, sel, hit, miss);
        }
        let values = value.values::<T>()?;
        append_routed(
            sel.len(),
            hit,
            miss,
            #[inline(always)]
            |routes| route_rows(values, sel, test, routes),
        )
    }
}

/// Sends each row of `sel` to the route `test` chooses for its value.
#[inline(always)]
fn route_rows<T: Cell>(
    values: &[T],
    sel: Sel,
    test: impl Fn(T::Lanes) -> u64,
    routes: &mut Routes,
) -> KernelResult<()> {
    match sel {
        Sel::All(rows) => {
            let values = values
                .get(..rows)
                .ok_or_else(|| KernelError::invalid("a condition of fewer rows than the batch"))?;
            let (chunks, tail) = values.as_chunks::<LANES>();
            for (chunk, x) in chunks.iter().enumerate() {
                routes.put_block(chunk * LANES, test(T::load(x)));
            }
            let base = rows - tail.len();
            let bits = test(T::load(&padded(tail)));
            for lane in 0..tail.len() {
                routes.put(base + lane, (bits >> lane & 1) as usize);
            }
        }
        Sel::Rows(selected) => {
            for chunk in selected.chunks(LANES) {
                let bits = test(T::pick(values, chunk));
                for (lane, &row) in chunk.iter().enumerate() {
                    routes.put(row as usize, (bits >> lane & 1) as usize);
                }
            }
        }
    }
    Ok(())
}

/// Writes the rows of a batch where the BOOLEAN `value` is true to the start of
/// `target`, which has room for each row of the batch, in ascending order, and
/// returns how many there are.
pub fn select(tier: Tier, value: &Vector, target: &mut [u32]) -> KernelResult<usize> {
    dispatch(tier, TrueRows { value, target })
}

struct TrueRows<'a> {
    value: &'a Vector,
    target: &'a mut [u32],
}

impl SimdTask for TrueRows<'_> {
    type Output = KernelResult<usize>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<usize> {
        let Self { value, target } = self;
        let rows = target.len();
        if value.is_scalar() {
            if holds(splat(value.first::<u8>()?)) & 1 == 0 {
                return Ok(0);
            }
            for (row, slot) in target.iter_mut().enumerate() {
                *slot = row as u32;
            }
            return Ok(rows);
        }
        let mut routes = Routes {
            kept: Output { rows: target, count: 0 },
            dropped: Output { rows: &mut [], count: 0 },
        };
        route_rows(value.values::<u8>()?, Sel::All(rows), holds, &mut routes)?;
        Ok(routes.kept.count)
    }
}

/// The test of the values COALESCE reads as present: a FLOAT or DOUBLE that
/// is finite, any other value that is not the NULL of its type, `null`.
/// Appends the rows of `sel` where `value` is present to `hit`, and the others
/// to `miss`, when given.
pub fn split_present(
    tier: Tier,
    value: &Vector,
    ty: SqlType,
    null: &[u8; MAX_WIDTH],
    sel: Sel,
    hit: &mut AcVec<u32>,
    miss: Option<&mut AcVec<u32>>,
) -> KernelResult<()> {
    macro_rules! by_null {
        ($t:ty) => {{
            let null = splat(null_value::<$t>(null));
            split::<$t, _>(
                tier,
                value,
                sel,
                #[inline(always)]
                move |x: V<$t>| x.simd_ne(null).to_bitmask(),
                hit,
                miss,
            )
        }};
        (words $n:literal) => {{
            let null = null_value::<[u64; $n]>(null).map(splat);
            split::<[u64; $n], _>(
                tier,
                value,
                sel,
                #[inline(always)]
                move |words| !equal(words, null).to_bitmask(),
                hit,
                miss,
            )
        }};
    }
    match ty.tag() {
        tag::FLOAT => split::<f32, _>(
            tier,
            value,
            sel,
            |x: V<f32>| x.is_finite().to_bitmask(),
            hit,
            miss,
        ),
        tag::DOUBLE => split::<f64, _>(
            tier,
            value,
            sel,
            |x: V<f64>| x.is_finite().to_bitmask(),
            hit,
            miss,
        ),
        // Java tests the start of an INTERVAL alone
        tag::INTERVAL => split::<[u64; 2], _>(
            tier,
            value,
            sel,
            #[inline(always)]
            |[start, _]| start.simd_ne(splat(nulls::LONG as u64)).to_bitmask(),
            hit,
            miss,
        ),
        _ => match ty.vector_width() {
            Some(1) => by_null!(u8),
            Some(2) => by_null!(u16),
            Some(4) => by_null!(u32),
            Some(8) => by_null!(u64),
            // the NULL views are all the same
            Some(16) => by_null!(words 2),
            Some(32) => by_null!(words 4),
            _ => Err(KernelError::invalid(format!("no presence of {ty}"))),
        },
    }
}

/// The [`GuardFn`](crate::kernel::expr::registry::GuardFn) of an operation
/// that reads its other operands only where its first, of the type with the
/// code `TYPE`, is present, see [`split_present`]. The type must have a NULL.
pub fn keep_present<const TYPE: i32>(
    tier: Tier,
    value: &Vector,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let ty = const {
        let ty = SqlType::of(TYPE);
        assert!(!matches!(ty.tag(), tag::BOOLEAN | tag::BYTE | tag::SHORT));
        ty
    };
    let null = null_bytes(ty).ok_or_else(|| KernelError::invalid(format!("{ty} has no NULL")))?;
    split_present(tier, value, ty, &null, sel, kept, None)
}

/// The [`GuardFn`](crate::kernel::expr::registry::GuardFn) of an operation
/// that reads its other operands only where its first, a LONG, is NULL.
pub fn keep_null_long(
    tier: Tier,
    value: &Vector,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    split::<i64, _>(
        tier,
        value,
        sel,
        |x: V<i64>| x.simd_eq(splat(nulls::LONG)).to_bitmask(),
        kept,
        None,
    )
}

/// The value whose bytes are the first of `null`, the NULL of its type.
pub fn null_value<T: Value>(null: &[u8; MAX_WIDTH]) -> T {
    const { assert!(size_of::<T>() <= MAX_WIDTH) };
    // SAFETY: `null` holds the bytes of a `T`, which any bytes are.
    unsafe { (null.as_ptr() as *const T).read_unaligned() }
}

/// Writes the BOOLEAN AND, or OR, of `left` and `right` for every row.
pub fn logic(
    tier: Tier,
    is_and: bool,
    rows: usize,
    left: &Vector,
    right: &Vector,
    out: &mut Vector,
) -> KernelResult<()> {
    dispatch(tier, Logic { is_and, rows, left, right, out })
}

struct Logic<'a> {
    is_and: bool,
    rows: usize,
    left: &'a Vector,
    right: &'a Vector,
    out: &'a mut Vector,
}

impl SimdTask for Logic<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { is_and, rows, left, right, out } = self;
        let combine = |l: V<u8>, r: V<u8>| -> V<u8> {
            let (l, r) = (is_true(l), is_true(r));
            boolean(if is_and { l & r } else { l | r })
        };
        let (l, r) = (
            Operand::<u8>::of_rows(left, rows)?,
            Operand::<u8>::of_rows(right, rows)?,
        );
        if let (Operand::Scalar(l), Operand::Scalar(r)) = (l, r) {
            return out.set_scalar(combine(l, r).as_array()[0]);
        }
        let ys = out.dense::<u8>(rows)?;
        // the operands of the rows from `base`; the last rows of the batch
        // fill part of a vector
        let at = |operand: Operand<u8>, base: usize| -> V<u8> {
            match operand {
                Operand::Scalar(value) => value,
                Operand::Dense(values) => {
                    V::load_or_default(values.get(base..).unwrap_or_default())
                }
            }
        };
        let (chunks, tail) = ys.as_chunks_mut::<LANES>();
        for (chunk, y) in chunks.iter_mut().enumerate() {
            let base = chunk * LANES;
            *y = combine(at(l, base), at(r, base)).to_array();
        }
        let base = rows - tail.len();
        combine(at(l, base), at(r, base)).store_select(tail, Mask::splat(true));
        Ok(())
    }
}

/// Writes the value of `source` at each row of `sel` of `out`, a dense
/// vector of `width`-byte values: the merge of an operand of CASE or
/// COALESCE at the rows that read it.
pub fn scatter(
    tier: Tier,
    out: &mut Vector,
    width: usize,
    source: &Vector,
    sel: Sel,
) -> KernelResult<()> {
    fn typed<T: Lane>(tier: Tier, out: &mut Vector, source: &Vector, sel: Sel) -> KernelResult<()> {
        let rows = out.rows();
        let source = Operand::<T>::of_rows(source, rows)?;
        let target = out.dense::<T>(rows)?;
        dispatch(tier, Scatter { target, source, sel })
    }
    match width {
        1 => typed::<u8>(tier, out, source, sel),
        2 => typed::<u16>(tier, out, source, sel),
        4 => typed::<u32>(tier, out, source, sel),
        8 => typed::<u64>(tier, out, source, sel),
        16 => wide::<[u64; 2]>(out, source, sel),
        32 => wide::<[u64; 4]>(out, source, sel),
        _ => Err(KernelError::invalid(format!(
            "no value is {width} bytes wide"
        ))),
    }
}

struct Scatter<'a, T: Lane> {
    target: &'a mut [T],
    source: Operand<'a, T>,
    sel: Sel<'a>,
}

impl<T: Lane> SimdTask for Scatter<'_, T> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { target, source, sel } = self;
        match sel {
            Sel::All(rows) => {
                let target = target
                    .get_mut(..rows)
                    .ok_or_else(|| KernelError::invalid("a merge past the batch"))?;
                match source {
                    Operand::Scalar(value) => target.fill(value.as_array()[0]),
                    Operand::Dense(values) => target.copy_from_slice(
                        values
                            .get(..rows)
                            .ok_or_else(|| KernelError::invalid("a merge past the operand"))?,
                    ),
                }
            }
            Sel::Rows(selected) => {
                for chunk in selected.chunks(LANES) {
                    let (rows, enable) = lanes(chunk);
                    scatter_lanes(source.gather(rows, enable), target, rows, enable);
                }
            }
        }
        Ok(())
    }
}

/// [`scatter`] of values wider than a vector lane, row by row.
fn wide<T: Value>(out: &mut Vector, source: &Vector, sel: Sel) -> KernelResult<()> {
    let rows = out.rows();
    let values = source.values::<T>()?;
    let is_scalar = source.is_scalar();
    let target = out.dense::<T>(rows)?;
    sel.try_for_each(|row| {
        let value = if is_scalar {
            values.first()
        } else {
            values.get(row)
        };
        match (value, target.get_mut(row)) {
            (Some(&value), Some(slot)) => {
                *slot = value;
                Ok(())
            }
            _ => Err(KernelError::invalid(format!("row {row} outside the batch"))),
        }
    })
}

/// Writes `null` at the rows of `sel` where `out`, a dense FLOAT or DOUBLE
/// vector, holds a value that is not finite.
pub fn nullify_infinite<T: FloatLane>(
    tier: Tier,
    out: &mut Vector,
    sel: Sel,
    null: T,
) -> KernelResult<()> {
    let rows = out.rows();
    let values = out.dense::<T>(rows)?;
    dispatch(tier, Nullify { values, sel, null })
}

/// A FLOAT or a DOUBLE lane.
pub trait FloatLane: Lane {
    /// Each lane of `x`, or `null` where it is not finite.
    fn finite_or(x: V<Self>, null: Self) -> V<Self>;
}

impl FloatLane for f32 {
    #[inline(always)]
    fn finite_or(x: V<f32>, null: f32) -> V<f32> {
        x.is_finite().select(x, splat(null))
    }
}

impl FloatLane for f64 {
    #[inline(always)]
    fn finite_or(x: V<f64>, null: f64) -> V<f64> {
        x.is_finite().select(x, splat(null))
    }
}

struct Nullify<'a, T> {
    values: &'a mut [T],
    sel: Sel<'a>,
    null: T,
}

impl<T: FloatLane> SimdTask for Nullify<'_, T> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { values, sel, null } = self;
        let nullify = |x: V<T>| T::finite_or(x, null);
        match sel {
            Sel::All(rows) => {
                let values = values
                    .get_mut(..rows)
                    .ok_or_else(|| KernelError::invalid("a merge past the batch"))?;
                let (chunks, tail) = values.as_chunks_mut::<LANES>();
                for chunk in chunks {
                    *chunk = nullify(V::from_array(*chunk)).to_array();
                }
                nullify(V::load_or_default(tail)).store_select(tail, Mask::splat(true));
            }
            Sel::Rows(selected) => {
                for chunk in selected.chunks(LANES) {
                    let (rows, enable) = lanes(chunk);
                    scatter_lanes(nullify(gather(values, rows, enable)), values, rows, enable);
                }
            }
        }
        Ok(())
    }
}

/// Writes `constant`, `width` bytes, at the rows of `sel` of the dense
/// vector `out`.
pub fn fill(
    tier: Tier,
    out: &mut Vector,
    width: usize,
    constant: &[u8],
    sel: Sel,
) -> KernelResult<()> {
    fn typed<T: Lane>(tier: Tier, out: &mut Vector, constant: T, sel: Sel) -> KernelResult<()> {
        let rows = out.rows();
        let target = out.dense::<T>(rows)?;
        dispatch(
            tier,
            Scatter {
                target,
                source: Operand::Scalar(splat(constant)),
                sel,
            },
        )
    }
    let bytes = |n: usize| -> KernelResult<&[u8]> {
        constant
            .get(..n)
            .filter(|_| constant.len() == width)
            .ok_or_else(|| {
                KernelError::invalid(format!(
                    "a constant of {} bytes for {width}",
                    constant.len()
                ))
            })
    };
    match width {
        1 => typed(
            tier,
            out,
            u8::from_le_bytes(bytes(1)?.try_into().unwrap_or_default()),
            sel,
        ),
        2 => typed(
            tier,
            out,
            u16::from_le_bytes(bytes(2)?.try_into().unwrap_or_default()),
            sel,
        ),
        4 => typed(
            tier,
            out,
            u32::from_le_bytes(bytes(4)?.try_into().unwrap_or_default()),
            sel,
        ),
        8 => typed(
            tier,
            out,
            u64::from_le_bytes(bytes(8)?.try_into().unwrap_or_default()),
            sel,
        ),
        _ => {
            let target = out.dense_bytes(out.rows())?;
            sel.try_for_each(|row| {
                let at = row * width;
                let slot = target
                    .get_mut(at..at + width)
                    .ok_or_else(|| KernelError::invalid(format!("row {row} outside the batch")))?;
                slot.copy_from_slice(constant);
                Ok(())
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::registry::GuardFn;
    use crate::kernel::expr::view::View;

    /// The rows `guard` keeps of `values`, in vectors of every form: dense
    /// under the whole batch and under a selection, and one value for all.
    fn check<T: Value + PartialEq>(guard: GuardFn, values: &[T], is_present: impl Fn(&T) -> bool) {
        let tas = TestAllocatorState::new();
        let tier = Tier::detect();
        // no multiple of the lanes
        let rows = 3 * LANES + 5;
        let mut vector = Vector::new(size_of::<T>(), tas.allocator());
        for (slot, value) in vector
            .dense::<T>(rows)
            .unwrap()
            .iter_mut()
            .zip(values.iter().cycle())
        {
            *slot = *value;
        }
        let odd: Vec<u32> = (0..rows as u32).filter(|row| row % 2 == 1).collect();
        for sel in [Sel::All(rows), Sel::Rows(&odd), Sel::Rows(&[])] {
            let mut kept = AcVec::new_in(tas.allocator());
            guard(tier, &vector, sel, &mut kept).unwrap();
            let expected: Vec<u32> = (0..sel.len())
                .map(|index| sel.row(index) as u32)
                .filter(|&row| is_present(&values[row as usize % values.len()]))
                .collect();
            assert_eq!(kept.as_slice(), expected);
        }
        for value in values {
            vector.set_scalar(*value).unwrap();
            let mut kept = AcVec::new_in(tas.allocator());
            guard(tier, &vector, Sel::Rows(&odd), &mut kept).unwrap();
            let expected: &[u32] = if is_present(value) { &odd } else { &[] };
            assert_eq!(kept.as_slice(), expected);
        }
    }

    #[test]
    fn keep_present_drops_the_null_of_every_width() {
        const HIGH: u64 = 1 << 63;
        macro_rules! of {
            ($tag:ident) => {
                keep_present::<{ tag::$tag as i32 }>
            };
        }
        check(of!(DECIMAL8), &[i8::MIN, -1, 0, 1, i8::MAX], |&v| {
            v != i8::MIN
        });
        check(of!(DECIMAL16), &[0, i16::MIN, i16::MIN + 1], |&v| {
            v != i16::MIN
        });
        check(of!(INT), &[i32::MIN, i32::MIN + 1, 0], |&v| v != i32::MIN);
        check(of!(DECIMAL32), &[5, i32::MIN, 0, i32::MAX], |&v| {
            v != i32::MIN
        });
        check(of!(LONG), &[i64::MIN, 0, i64::MAX], |&v| v != i64::MIN);
        check(of!(DECIMAL64), &[i64::MIN + 1, i64::MIN], |&v| {
            v != i64::MIN
        });
        // a value that shares a word with NULL is none
        check(
            of!(DECIMAL128),
            &[[HIGH, 0], [HIGH, 1], [0, 0], [0, HIGH]],
            |&v| v != [HIGH, 0],
        );
        check(
            of!(DECIMAL256),
            &[
                [HIGH, 0, 0, 0],
                [HIGH, 0, 0, 1],
                [0; 4],
                [0, HIGH, 0, 0],
                [HIGH, 1, 0, 0],
            ],
            |&v| v != [HIGH, 0, 0, 0],
        );
        check(
            of!(LONG256),
            &[
                [HIGH; 4],
                [HIGH, HIGH, HIGH, 0],
                [0; 4],
                [0, HIGH, HIGH, HIGH],
            ],
            |&v| v != [HIGH; 4],
        );
        check(of!(UUID), &[[HIGH, HIGH], [HIGH, 0], [0, HIGH]], |&v| {
            v != [HIGH, HIGH]
        });
        // the start of an interval alone tells
        check(
            of!(INTERVAL),
            &[[HIGH, 5], [HIGH, HIGH], [0, HIGH], [5, 0]],
            |&v| v[0] != HIGH,
        );
        check(of!(IPV4), &[0, 1, -1, i32::MIN], |&v| v != 0);
        check(of!(GEOBYTE), &[-1i8, 0, i8::MAX], |&v| v != -1);
        check(of!(GEOLONG), &[-1i64, 0, i64::MAX], |&v| v != -1);
        // COALESCE and the roundings read an infinite DOUBLE as absent too
        check(
            of!(DOUBLE),
            &[f64::NAN, 0.0, f64::INFINITY, -1.5, f64::NEG_INFINITY],
            |v| v.is_finite(),
        );
        // an empty text is no NULL
        let empty = View::text::<crate::kernel::expr::view::Utf16>(&[], true).unwrap();
        check(of!(STRING), &[View::NULL, empty], |v| !v.is_null());
    }

    #[test]
    fn keep_present_needs_a_type_with_a_null() {
        let tas = TestAllocatorState::new();
        let mut vector = Vector::new(1, tas.allocator());
        vector.set_scalar(0u8).unwrap();
        let mut kept = AcVec::new_in(tas.allocator());
        let guard = keep_present::<{ tag::UNDEFINED as i32 }>;
        assert!(guard(Tier::detect(), &vector, Sel::All(1), &mut kept).is_err());
    }
}
