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
use std::simd::num::SimdFloat;
use std::simd::{Mask, Select};

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::kernels::{
    boolean, gather, is_true, lanes, scatter as scatter_lanes, splat, Lane, Operand, LANES, V,
};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};

/// The test of a BOOLEAN condition: Java reads a BOOLEAN as `byte == 1`.
#[inline(always)]
pub fn holds(value: V<u8>) -> u64 {
    is_true(value).to_bitmask()
}

/// Appends to `hit` the rows of `sel` whose value in `value` passes `test`,
/// and to `miss`, when given, the others, both in ascending order.
pub fn split<T: Lane, F: Fn(V<T>) -> u64 + Copy>(
    tier: Tier,
    value: &Vector,
    sel: Sel,
    test: F,
    hit: &mut AcVec<u32>,
    miss: Option<&mut AcVec<u32>>,
) -> KernelResult<()> {
    dispatch(
        tier,
        Split { value, sel, test, hit, miss, types: PhantomData },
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
    /// Writes `row` to the next slot, and moves past it when `keep` is 1.
    #[inline(always)]
    fn put(&mut self, row: usize, keep: usize) {
        if let Some(slot) = self.rows.get_mut(self.count) {
            *slot = row as u32;
        }
        self.count += keep;
    }
}

impl<T: Lane, F: Fn(V<T>) -> u64 + Copy> SimdTask for Split<'_, T, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { value, sel, test, hit, mut miss, .. } = self;
        let n = sel.len();
        if value.is_scalar() {
            // every row passes or none does
            let target = if (test)(splat(value.first::<T>()?)) & 1 != 0 {
                Some(hit)
            } else {
                miss
            };
            if let Some(target) = target {
                target.reserve(n)?;
                sel.try_for_each(|row| Ok(target.push(row as u32)?))?;
            }
            return Ok(());
        }
        let values = value.values::<T>()?;
        let hit_start = hit.len();
        hit.resize(hit_start + n, 0)?;
        let miss_start = miss.as_ref().map_or(0, |miss| miss.len());
        if let Some(miss) = miss.as_deref_mut() {
            miss.resize(miss_start + n, 0)?;
        }
        let mut kept = Output {
            rows: hit.get_mut(hit_start..).unwrap_or_default(),
            count: 0,
        };
        let mut dropped = Output {
            rows: match miss.as_deref_mut() {
                Some(miss) => miss.get_mut(miss_start..).unwrap_or_default(),
                None => &mut [],
            },
            count: 0,
        };
        let mut route = |row: usize, bits: u64, lane: usize| {
            let keep = ((bits >> lane) & 1) as usize;
            kept.put(row, keep);
            dropped.put(row, keep ^ 1);
        };
        match sel {
            Sel::All(rows) => {
                let values = values.get(..rows).ok_or_else(|| {
                    KernelError::invalid("a condition of fewer rows than the batch")
                })?;
                let (chunks, tail) = values.as_chunks::<LANES>();
                for (chunk, x) in chunks.iter().enumerate() {
                    let bits = test(V::from_array(*x));
                    let base = chunk * LANES;
                    for lane in 0..LANES {
                        route(base + lane, bits, lane);
                    }
                }
                let base = rows - tail.len();
                let bits = test(V::load_or_default(tail));
                for lane in 0..tail.len() {
                    route(base + lane, bits, lane);
                }
            }
            Sel::Rows(selected) => {
                for chunk in selected.chunks(LANES) {
                    let (rows, enable) = lanes(chunk);
                    let bits = test(gather(values, rows, enable));
                    for (lane, &row) in chunk.iter().enumerate() {
                        route(row as usize, bits, lane);
                    }
                }
            }
        }
        let (kept, dropped) = (kept.count, dropped.count);
        hit.truncate(hit_start + kept);
        if let Some(miss) = miss {
            miss.truncate(miss_start + dropped);
        }
        Ok(())
    }
}

/// The test of the values COALESCE reads as present: a FLOAT or DOUBLE that
/// is finite, any other value that is not the NULL of its type, `null`.
/// Appends the rows of `sel` where `value` is present to `hit`, the others
/// to `miss`.
pub fn split_present(
    tier: Tier,
    value: &Vector,
    ty: SqlType,
    null: &[u8; 32],
    sel: Sel,
    hit: &mut AcVec<u32>,
    miss: &mut AcVec<u32>,
) -> KernelResult<()> {
    macro_rules! by_null {
        ($t:ty, $n:literal) => {{
            let mut bytes = [0u8; $n];
            bytes.copy_from_slice(&null[..$n]);
            let null = <$t>::from_le_bytes(bytes);
            split::<$t, _>(
                tier,
                value,
                sel,
                move |x: V<$t>| x.simd_ne(splat(null)).to_bitmask(),
                hit,
                Some(miss),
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
            Some(miss),
        ),
        tag::DOUBLE => split::<f64, _>(
            tier,
            value,
            sel,
            |x: V<f64>| x.is_finite().to_bitmask(),
            hit,
            Some(miss),
        ),
        _ => match ty.fixed_width() {
            Some(1) => by_null!(u8, 1),
            Some(2) => by_null!(u16, 2),
            Some(4) => by_null!(u32, 4),
            Some(8) => by_null!(u64, 8),
            _ => Err(KernelError::invalid(format!("no presence of {ty}"))),
        },
    }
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
fn wide<T: crate::kernel::expr::vector::Value>(
    out: &mut Vector,
    source: &Vector,
    sel: Sel,
) -> KernelResult<()> {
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
