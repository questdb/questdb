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

//! The shapes kernels share: a function of one or two fixed-width operands,
//! applied to every row of the batch when it cannot fail, or to the rows of
//! the selection when it can.
//!
//! Kernels compute [`LANES`] rows at a time with `std::simd`: a formula
//! takes and returns vectors of [`LANES`] values, so every kernel is explicit
//! vector code, the same on every tier. [`map1`], [`map2`] and [`try_map1`]
//! run it through [`crate::kernel::simd::dispatch`], which compiles their
//! loops, with the formula inlined into them, for the tier of the state:
//! AVX-512 or AVX2 where the x86-64 CPU has them, NEON on AArch64. A batch
//! whose rows are no multiple of [`LANES`] computes its last rows from a
//! vector padded with zeros, so every formula is total: it never panics on
//! any lane, whatever value it holds.
//!
//! A formula that has no vector instructions, such as a division or the
//! `StrictMath` functions, computes lane by lane through [`per_lane1`] and
//! [`per_lane2`].
//!
//! A kernel that can fail computes the values of a whole vector and a mask
//! of the lanes that succeeded; only a vector with a failed lane takes the
//! cold path that records the failures of the selected rows.

use std::marker::PhantomData;
use std::simd::num::SimdUint;
use std::simd::{Mask, MaskElement, Select, Simd, SimdCast, SimdElement};

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{Failures, RowError};
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::vector::{Sel, Value, Vector};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};

/// The rows a formula computes at once: 512 bits of 64-bit values, one
/// AVX-512 register, two AVX2 registers or four NEON registers.
pub const LANES: usize = 8;

/// The lanes of a vector, as the bits of a mask.
pub const ALL_LANES: u64 = (1 << LANES) - 1;

/// [`LANES`] values of a kernel.
pub type V<T> = Simd<T, LANES>;

/// A value a formula computes on: a fixed-width integer or float, which
/// converts to the others.
pub trait Lane: Value + SimdElement + SimdCast {}

impl Lane for u8 {}
impl Lane for i8 {}
impl Lane for u16 {}
impl Lane for i16 {}
impl Lane for u32 {}
impl Lane for i32 {}
impl Lane for u64 {}
impl Lane for i64 {}
impl Lane for f32 {}
impl Lane for f64 {}

/// A vector of `value` in every lane.
#[inline(always)]
pub fn splat<T: Lane>(value: T) -> V<T> {
    V::splat(value)
}

/// The BOOLEAN of each lane of `mask`: 1 where it is set, else 0.
#[inline(always)]
pub fn boolean<M: MaskElement>(mask: Mask<M, LANES>) -> V<u8> {
    mask.cast::<i8>().select(splat(1u8), splat(0u8))
}

/// The lanes of `bits` where the BOOLEAN `value` holds: Java reads a BOOLEAN
/// as `byte == 1`.
#[inline(always)]
pub fn is_true(value: V<u8>) -> Mask<i8, LANES> {
    use std::simd::cmp::SimdPartialEq;
    value.simd_eq(splat(1u8))
}

/// Computes `f` on each lane of `a`, for a formula with no vector form.
#[inline(always)]
pub fn per_lane1<A: Lane, R: Lane>(a: V<A>, f: impl Fn(A) -> R) -> V<R> {
    V::from_array(a.to_array().map(f))
}

/// Computes `f` on each pair of lanes of `a` and `b`, for a formula with no
/// vector form.
#[inline(always)]
pub fn per_lane2<A: Lane, B: Lane, R: Lane>(a: V<A>, b: V<B>, f: impl Fn(A, B) -> R) -> V<R> {
    let (a, b) = (a.to_array(), b.to_array());
    let mut out = [R::default(); LANES];
    for ((out, a), b) in out.iter_mut().zip(a).zip(b) {
        *out = f(a, b);
    }
    V::from_array(out)
}

/// The values of a dense operand, which hold one per row of the batch.
#[inline]
pub fn dense_values<'a, T: Value>(cx: &Cx, vector: &'a Vector) -> KernelResult<&'a [T]> {
    let values = vector.values::<T>()?;
    if values.len() != cx.rows {
        return Err(KernelError::invalid(format!(
            "an operand of {} rows in a batch of {}",
            values.len(),
            cx.rows
        )));
    }
    Ok(values)
}

/// A selection of fewer than one row in `SPARSE` of the batch is sparse: a
/// kernel gathers its rows, which then costs less than computing every row.
const SPARSE: usize = 4;

/// The rows of `sel`, when it is sparse in a batch of `rows` rows.
#[inline(always)]
pub fn sparse<'a>(sel: Sel<'a>, rows: usize) -> Option<&'a [u32]> {
    match sel {
        Sel::Rows(selected) if selected.len() * SPARSE < rows => Some(selected),
        _ => None,
    }
}

/// The rows of a vector, at most [`LANES`] selected `rows`, as the indexes
/// of a gather or a scatter, and the lanes that hold one.
#[inline(always)]
pub fn lanes(rows: &[u32]) -> (Simd<usize, LANES>, Mask<isize, LANES>) {
    let indexes = Simd::<u32, LANES>::load_or_default(rows).cast::<usize>();
    let enable = Mask::from_bitmask(ALL_LANES >> (LANES - rows.len().min(LANES)));
    (indexes, enable)
}

/// The values of `values` at the rows of the enabled lanes, zero in the
/// others; a row outside `values` reads zero.
#[inline(always)]
pub fn gather<T: Lane>(values: &[T], rows: Simd<usize, LANES>, enable: Mask<isize, LANES>) -> V<T> {
    V::gather_select(values, enable, rows, splat(T::default()))
}

/// Writes the enabled lanes of `value` at their rows of `values`; a row
/// outside `values` is not written.
#[inline(always)]
pub fn scatter<T: Lane>(
    value: V<T>,
    values: &mut [T],
    rows: Simd<usize, LANES>,
    enable: Mask<isize, LANES>,
) {
    value.scatter_select(values, enable, rows)
}

/// An operand of a kernel: one value every row shares, or one per row.
#[derive(Copy, Clone)]
pub enum Operand<'a, T: Lane> {
    Scalar(V<T>),
    Dense(&'a [T]),
}

impl<'a, T: Lane> Operand<'a, T> {
    fn of(cx: &Cx, vector: &'a Vector) -> KernelResult<Self> {
        Self::of_rows(vector, cx.rows)
    }

    /// The operand `vector` of a batch of `rows` rows.
    pub fn of_rows(vector: &'a Vector, rows: usize) -> KernelResult<Self> {
        if vector.is_scalar() {
            return Ok(Operand::Scalar(splat(vector.first::<T>()?)));
        }
        let values = vector.values::<T>()?;
        if values.len() != rows {
            return Err(KernelError::invalid(format!(
                "an operand of {} rows in a batch of {rows}",
                values.len()
            )));
        }
        Ok(Operand::Dense(values))
    }

    /// The operands of the rows of the enabled lanes.
    #[inline(always)]
    pub fn gather(self, rows: Simd<usize, LANES>, enable: Mask<isize, LANES>) -> V<T> {
        match self {
            Operand::Scalar(value) => value,
            Operand::Dense(values) => gather(values, rows, enable),
        }
    }
}

/// The first `tail.len()` lanes of a vector from `tail`, fewer than
/// [`LANES`] values, and zeros.
#[inline(always)]
fn load_tail<T: Lane>(tail: &[T]) -> V<T> {
    V::load_or_default(tail)
}

/// Stores the first `tail.len()` lanes of `value` in `tail`.
#[inline(always)]
fn store_tail<T: Lane>(value: V<T>, tail: &mut [T]) {
    value.store_select(tail, Mask::splat(true))
}

/// Applies `f`, which cannot fail, to the operand of each selected row: of
/// every row of the batch, densely, unless the selection is sparse.
#[inline(always)]
pub fn map1<A: Lane, R: Lane, F: Fn(V<A>) -> V<R> + Copy>(
    cx: &Cx,
    a: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()> {
    dispatch(cx.tier, Map1 { cx, a, out, f, types: PhantomData })
}

struct Map1<'a, 'c, A, R, F> {
    cx: &'a Cx<'c>,
    a: &'a Vector,
    out: &'a mut Vector,
    f: F,
    types: PhantomData<(A, R)>,
}

impl<A: Lane, R: Lane, F: Fn(V<A>) -> V<R> + Copy> SimdTask for Map1<'_, '_, A, R, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { cx, a, out, f, .. } = self;
        if a.is_scalar() {
            return out.set_scalar(f(splat(a.first::<A>()?)).as_array()[0]);
        }
        let xs = dense_values::<A>(cx, a)?;
        let ys = out.dense::<R>(cx.rows)?;
        if let Some(selected) = sparse(cx.sel, cx.rows) {
            for chunk in selected.chunks(LANES) {
                let (rows, enable) = lanes(chunk);
                scatter(f(gather(xs, rows, enable)), ys, rows, enable);
            }
            return Ok(());
        }
        map_dense(xs, ys, f);
        Ok(())
    }
}

/// Applies `f` to every value of `xs`, into `ys` of the same length; the
/// caller runs it inside a tier.
#[inline(always)]
fn map_dense<A: Lane, R: Lane>(xs: &[A], ys: &mut [R], f: impl Fn(V<A>) -> V<R>) {
    let (x_chunks, x_tail) = xs.as_chunks::<LANES>();
    let (y_chunks, y_tail) = ys.as_chunks_mut::<LANES>();
    for (y, x) in y_chunks.iter_mut().zip(x_chunks) {
        *y = f(V::from_array(*x)).to_array();
    }
    if !x_tail.is_empty() {
        store_tail(f(load_tail(x_tail)), y_tail);
    }
}

/// Applies `f`, which cannot fail, to the operands of each selected row: of
/// every row of the batch, densely, unless the selection is sparse.
#[inline(always)]
pub fn map2<A: Lane, B: Lane, R: Lane, F: Fn(V<A>, V<B>) -> V<R> + Copy>(
    cx: &Cx,
    a: &Vector,
    b: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()> {
    dispatch(cx.tier, Map2 { cx, a, b, out, f, types: PhantomData })
}

struct Map2<'a, 'c, A, B, R, F> {
    cx: &'a Cx<'c>,
    a: &'a Vector,
    b: &'a Vector,
    out: &'a mut Vector,
    f: F,
    types: PhantomData<(A, B, R)>,
}

impl<A: Lane, B: Lane, R: Lane, F: Fn(V<A>, V<B>) -> V<R> + Copy> SimdTask
    for Map2<'_, '_, A, B, R, F>
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { cx, a, b, out, f, .. } = self;
        let (x, y) = (Operand::<A>::of(cx, a)?, Operand::<B>::of(cx, b)?);
        if let (Operand::Scalar(x), Operand::Scalar(y)) = (x, y) {
            return out.set_scalar(f(x, y).as_array()[0]);
        }
        let zs = out.dense::<R>(cx.rows)?;
        if let Some(selected) = sparse(cx.sel, cx.rows) {
            for chunk in selected.chunks(LANES) {
                let (rows, enable) = lanes(chunk);
                scatter(
                    f(x.gather(rows, enable), y.gather(rows, enable)),
                    zs,
                    rows,
                    enable,
                );
            }
            return Ok(());
        }
        // one loop of its own for each shape of the operands
        match (x, y) {
            (Operand::Dense(xs), Operand::Scalar(y)) => map_dense(
                xs,
                zs,
                #[inline(always)]
                |x: V<A>| f(x, y),
            ),
            (Operand::Scalar(x), Operand::Dense(ys)) => map_dense(
                ys,
                zs,
                #[inline(always)]
                |y: V<B>| f(x, y),
            ),
            (Operand::Dense(xs), Operand::Dense(ys)) => {
                let (x_chunks, x_tail) = xs.as_chunks::<LANES>();
                let (y_chunks, y_tail) = ys.as_chunks::<LANES>();
                let (z_chunks, z_tail) = zs.as_chunks_mut::<LANES>();
                for ((z, x), y) in z_chunks.iter_mut().zip(x_chunks).zip(y_chunks) {
                    *z = f(V::from_array(*x), V::from_array(*y)).to_array();
                }
                if !x_tail.is_empty() {
                    store_tail(f(load_tail(x_tail), load_tail(y_tail)), z_tail);
                }
            }
            (Operand::Scalar(_), Operand::Scalar(_)) => {}
        }
        Ok(())
    }
}

/// Applies `f`, which can fail, to the operand of each selected row, and
/// records the failure of each selected row that has not failed yet. `f`
/// returns the values of a vector and the bits of the lanes it computed;
/// `error` is the failure of a value whose lane `f` did not compute.
///
/// A row that fails holds any value: the root reads NULL there.
#[inline(always)]
pub fn try_map1<A, R, F, E>(
    cx: &mut Cx,
    a: &Vector,
    out: &mut Vector,
    f: F,
    error: E,
) -> KernelResult<()>
where
    A: Lane,
    R: Lane,
    F: Fn(V<A>) -> (V<R>, u64) + Copy,
    E: Fn(A) -> RowError + Copy,
{
    let tier = cx.tier;
    dispatch(tier, TryMap1 { cx, a, out, f, error, types: PhantomData })
}

struct TryMap1<'a, 'c, A, R, F, E> {
    cx: &'a mut Cx<'c>,
    a: &'a Vector,
    out: &'a mut Vector,
    f: F,
    error: E,
    types: PhantomData<(A, R)>,
}

impl<A, R, F, E> SimdTask for TryMap1<'_, '_, A, R, F, E>
where
    A: Lane,
    R: Lane,
    F: Fn(V<A>) -> (V<R>, u64) + Copy,
    E: Fn(A) -> RowError + Copy,
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { cx, a, out, f, error, .. } = self;
        let rows = cx.rows;
        let sel = cx.sel;
        if a.is_scalar() {
            let failures = &mut *cx.failures;
            let x = a.first::<A>()?;
            let (y, ok) = f(splat(x));
            if ok & 1 != 0 {
                return out.set_scalar(y.as_array()[0]);
            }
            // every selected row fails, and reads NULL at the root
            out.dense::<R>(rows)?;
            let failure = error(x);
            return sel.try_for_each(|row| failures.fail(row, failure));
        }
        let xs = dense_values::<A>(cx, a)?;
        let ys = out.dense::<R>(rows)?;
        let failures = &mut *cx.failures;
        match sel {
            Sel::All(_) => {
                let (x_chunks, x_tail) = xs.as_chunks::<LANES>();
                let (y_chunks, y_tail) = ys.as_chunks_mut::<LANES>();
                for (chunk, (y, x)) in y_chunks.iter_mut().zip(x_chunks).enumerate() {
                    let (values, ok) = f(V::from_array(*x));
                    *y = values.to_array();
                    if ok & ALL_LANES != ALL_LANES {
                        let base = chunk * LANES;
                        fail_lanes(failures, x, !ok & ALL_LANES, |lane| base + lane, error)?;
                    }
                }
                if !x_tail.is_empty() {
                    let x = load_tail(x_tail);
                    let (values, ok) = f(x);
                    store_tail(values, y_tail);
                    let valid = ALL_LANES >> (LANES - x_tail.len());
                    if ok & valid != valid {
                        let base = xs.len() - x_tail.len();
                        fail_lanes(
                            failures,
                            &x.to_array(),
                            !ok & valid,
                            |lane| base + lane,
                            error,
                        )?;
                    }
                }
            }
            // only the selected rows, which may fail
            Sel::Rows(selected) => {
                for chunk in selected.chunks(LANES) {
                    let (rows, enable) = lanes(chunk);
                    let x = gather(xs, rows, enable);
                    let (values, ok) = f(x);
                    scatter(values, ys, rows, enable);
                    let valid = enable.to_bitmask();
                    if ok & valid != valid {
                        fail_lanes(
                            failures,
                            &x.to_array(),
                            !ok & valid,
                            |lane| chunk.get(lane).map_or(usize::MAX, |&row| row as usize),
                            error,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Records the failure of the row of each lane of `bad` that has not failed
/// yet.
#[cold]
#[inline(never)]
fn fail_lanes<A: Lane>(
    failures: &mut Failures,
    x: &[A; LANES],
    mut bad: u64,
    row_of: impl Fn(usize) -> usize,
    error: impl Fn(A) -> RowError,
) -> KernelResult<()> {
    while bad != 0 {
        let lane = bad.trailing_zeros() as usize;
        bad &= bad - 1;
        let value = x
            .get(lane)
            .copied()
            .ok_or_else(|| KernelError::invalid("no lane"))?;
        failures.fail(row_of(lane), error(value))?;
    }
    Ok(())
}

/// Computes the value of each selected row with `f`, which returns it as `out`
/// stores it, or why the row fails. Operands that are the same on every row,
/// `is_scalar`, compute one value for the batch.
#[inline(always)]
pub fn rows<S: Value>(
    cx: &mut Cx,
    out: &mut Vector,
    is_scalar: bool,
    f: impl Fn(usize) -> Result<S, RowError>,
) -> KernelResult<()> {
    let failures = &mut *cx.failures;
    if is_scalar {
        return match f(0) {
            Ok(value) => out.set_scalar(value),
            Err(error) => {
                // every selected row fails, and reads NULL at the root
                out.dense::<S>(cx.rows)?;
                cx.sel.try_for_each(|row| failures.fail(row, error))
            }
        };
    }
    let values = out.dense::<S>(cx.rows)?;
    match cx.sel {
        Sel::All(_) => {
            for (row, slot) in values.iter_mut().enumerate() {
                match f(row) {
                    Ok(value) => *slot = value,
                    Err(error) => failures.fail(row, error)?,
                }
            }
        }
        Sel::Rows(selected) => {
            for &row in selected {
                let row = row as usize;
                match (f(row), values.get_mut(row)) {
                    (Ok(value), Some(slot)) => *slot = value,
                    (Err(error), _) => failures.fail(row, error)?,
                    (_, None) => {
                        return Err(KernelError::invalid(format!("row {row} outside the batch")))
                    }
                }
            }
        }
    }
    Ok(())
}

/// Declares a [`Kernel`](crate::kernel::expr::registry::Kernel) of one
/// operand that cannot fail, whose formula maps a vector of [`LANES`]
/// operands, `$x: V<$a>`, to a vector of results. `slow` before the name
/// marks a formula that takes more than a few vector instructions, see
/// [`Kernel::is_light`](crate::kernel::expr::registry::Kernel::is_light).
macro_rules! kernel1 {
    ($name:ident: $($formula:tt)*) => {
        $crate::kernel::expr::ops::kernels::kernel1!(@declare true, $name: $($formula)*);
    };
    (slow $name:ident: $($formula:tt)*) => {
        $crate::kernel::expr::ops::kernels::kernel1!(@declare false, $name: $($formula)*);
    };
    (@declare $is_light:literal, $name:ident: $a:ty => $r:ty, |$x:ident| $body:expr) => {
        pub const $name: $crate::kernel::expr::registry::Kernel =
            $crate::kernel::expr::registry::Kernel {
                name: stringify!($name),
                can_fail: false,
                is_light: $is_light,
                run: {
                    #[inline(always)]
                    fn formula(
                        $x: $crate::kernel::expr::ops::kernels::V<$a>,
                    ) -> $crate::kernel::expr::ops::kernels::V<$r> {
                        $body
                    }
                    fn run(
                        cx: &mut $crate::kernel::expr::registry::Cx<'_>,
                        args: &$crate::kernel::expr::registry::Args<'_>,
                        out: &mut $crate::kernel::expr::vector::Vector,
                    ) -> $crate::kernel::error::KernelResult<()> {
                        $crate::kernel::expr::ops::kernels::map1::<$a, $r, _>(
                            cx,
                            args.get(0)?,
                            out,
                            formula,
                        )
                    }
                    run
                },
            };
    };
}

/// Declares a [`Kernel`](crate::kernel::expr::registry::Kernel) of two
/// operands that cannot fail, whose formula maps vectors of [`LANES`]
/// operands, `$x: V<$a>` and `$y: V<$b>`, to a vector of results. `slow`
/// marks it as in [`kernel1`].
macro_rules! kernel2 {
    ($name:ident: $($formula:tt)*) => {
        $crate::kernel::expr::ops::kernels::kernel2!(@declare true, $name: $($formula)*);
    };
    (slow $name:ident: $($formula:tt)*) => {
        $crate::kernel::expr::ops::kernels::kernel2!(@declare false, $name: $($formula)*);
    };
    (@declare $is_light:literal, $name:ident: $a:ty, $b:ty => $r:ty, |$x:ident, $y:ident| $body:expr) => {
        pub const $name: $crate::kernel::expr::registry::Kernel =
            $crate::kernel::expr::registry::Kernel {
                name: stringify!($name),
                can_fail: false,
                is_light: $is_light,
                run: {
                    #[inline(always)]
                    fn formula(
                        $x: $crate::kernel::expr::ops::kernels::V<$a>,
                        $y: $crate::kernel::expr::ops::kernels::V<$b>,
                    ) -> $crate::kernel::expr::ops::kernels::V<$r> {
                        $body
                    }
                    fn run(
                        cx: &mut $crate::kernel::expr::registry::Cx<'_>,
                        args: &$crate::kernel::expr::registry::Args<'_>,
                        out: &mut $crate::kernel::expr::vector::Vector,
                    ) -> $crate::kernel::error::KernelResult<()> {
                        $crate::kernel::expr::ops::kernels::map2::<$a, $b, $r, _>(
                            cx,
                            args.get(0)?,
                            args.get(1)?,
                            out,
                            formula,
                        )
                    }
                    run
                },
            };
    };
}

pub(crate) use {kernel1, kernel2};
