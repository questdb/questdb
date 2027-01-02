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

//! The loops of the kernels over views: a formula maps the views of
//! [`LANES`] rows to a vector of results, or the operands of one row to a
//! view.
//!
//! Unlike the loops over fixed-width values, these compute the selected rows
//! alone, whether the selection is sparse or not: a formula may follow the
//! addresses of the views it receives, and only the views of selected rows
//! have one that is valid.
//!
//! A formula is a closure marked `#[inline(always)]`. Without the mark it may
//! compile to a function of its own, which on x86-64 lacks the instructions of
//! the tier that calls it.

use std::marker::PhantomData;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::{simd_swizzle, Mask};

use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::ops::kernels::{lanes, scatter, splat, Lane, LANES, V};
use crate::kernel::expr::registry::{text_arena, Cx};
use crate::kernel::expr::vector::{PerRow, Sel, Value, Vector};
use crate::kernel::expr::view::{View, ASCII_FLAG, KEY_MASK, LEN_MASK, NULL_HEAD};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};

/// The views of [`LANES`] rows. A lane without a row holds the empty text.
pub type Views = [View; LANES];

/// The heads of `views`.
#[inline(always)]
pub fn heads(views: &Views) -> V<u64> {
    let (low, high) = View::words(views).as_flattened().split_at(LANES);
    simd_swizzle!(
        V::from_slice(low),
        V::from_slice(high),
        [0, 2, 4, 6, 8, 10, 12, 14]
    )
}

/// The addresses of `views`.
#[inline(always)]
pub fn addresses(views: &Views) -> V<u64> {
    let (low, high) = View::words(views).as_flattened().split_at(LANES);
    simd_swizzle!(
        V::from_slice(low),
        V::from_slice(high),
        [1, 3, 5, 7, 9, 11, 13, 15]
    )
}

/// The lanes whose heads are NULL.
#[inline(always)]
pub fn is_null(heads: V<u64>) -> Mask<i64, LANES> {
    (heads & splat(NULL_HEAD)).simd_ne(splat(0))
}

/// The lanes whose texts are ASCII for certain.
#[inline(always)]
pub fn is_ascii(heads: V<u64>) -> Mask<i64, LANES> {
    (heads & splat(ASCII_FLAG)).simd_ne(splat(0))
}

/// The lengths of the texts, 0 for NULL.
#[inline(always)]
pub fn lengths(heads: V<u64>) -> V<u64> {
    heads & splat(LEN_MASK)
}

/// The lengths of BINARY values, 0 for NULL.
#[inline(always)]
pub fn binary_lengths(heads: V<u64>) -> V<u64> {
    heads & splat(LEN_MASK) | (heads >> splat(32)) << splat(LEN_MASK.trailing_ones() as u64)
}

/// The part of the heads two equal texts share.
#[inline(always)]
pub fn keys(heads: V<u64>) -> V<u64> {
    heads & splat(KEY_MASK)
}

/// The lanes whose texts are longer than `units`.
#[inline(always)]
pub fn longer_than(heads: V<u64>, units: usize) -> Mask<i64, LANES> {
    lengths(heads).simd_gt(splat(units as u64))
}

/// Clears each bit of `open` whose lane `keep` drops from `bits`.
#[inline(always)]
pub fn settle(mut bits: u64, mut open: u64, keep: impl Fn(usize) -> bool) -> u64 {
    while open != 0 {
        let lane = open.trailing_zeros() as usize % LANES;
        open &= open - 1;
        if !keep(lane) {
            bits &= !(1 << lane);
        }
    }
    bits
}

/// An operand of [`map1`] and [`map2`]: views, or the values an operation
/// takes beside a text.
enum Operand<'a, T> {
    Shared([T; LANES]),
    Each(&'a [T]),
}

impl<'a, T: Value> Operand<'a, T> {
    fn of(cx: &Cx, vector: &'a Vector) -> KernelResult<Self> {
        Ok(match vector.per_row::<T>(cx.rows)? {
            PerRow::Shared(value) => Self::Shared([value; LANES]),
            PerRow::Each(values) => Self::Each(values),
        })
    }

    /// The values of the whole chunk `chunk` of the batch.
    #[inline(always)]
    fn chunk(&self, chunk: usize) -> Option<&[T; LANES]> {
        match self {
            Self::Shared(values) => Some(values),
            Self::Each(values) => values.as_chunks::<LANES>().0.get(chunk),
        }
    }

    /// The values of at most [`LANES`] `rows`, padding unused lanes with `fill`.
    #[inline(always)]
    fn pick_or(&self, rows: impl Iterator<Item = usize>, fill: T) -> [T; LANES] {
        match self {
            Self::Shared(values) => *values,
            Self::Each(values) => {
                let mut out = [fill; LANES];
                for (out, row) in out.iter_mut().zip(rows) {
                    *out = values.get(row).copied().unwrap_or(fill);
                }
                out
            }
        }
    }

    /// The values of at most [`LANES`] `rows`.
    #[inline(always)]
    fn pick(&self, rows: impl Iterator<Item = usize>) -> [T; LANES] {
        self.pick_or(rows, T::default())
    }
}

/// Maps [`LANES`] views to a vector of results while inspecting the active SIMD tier.
pub trait ViewMap1<R: Lane>: Copy {
    fn apply<S: Isa>(self, simd: S, views: &Views) -> V<R>;
}

/// Applies `f`, which cannot fail, to the views of the selected rows with access to the active
/// SIMD tier.
pub fn map1_simd<R: Lane, F: ViewMap1<R>>(
    cx: &Cx,
    a: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()> {
    let a = Operand::<View>::of(cx, a)?;
    dispatch(cx.tier, Map1Simd { cx, out, a: &a, f, result: PhantomData })
}

struct Map1Simd<'a, 'c, R, F> {
    cx: &'a Cx<'c>,
    out: &'a mut Vector,
    a: &'a Operand<'a, View>,
    f: F,
    result: PhantomData<R>,
}

impl<R: Lane, F: ViewMap1<R>> SimdTask for Map1Simd<'_, '_, R, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> KernelResult<()> {
        let Self { cx, out, a, f, .. } = self;
        if let Operand::Shared(a) = a {
            return out.set_scalar(f.apply(simd, a).as_array()[0]);
        }
        let ys = out.dense::<R>(cx.rows)?;
        match cx.sel {
            Sel::All(rows) => {
                let (chunks, tail) = ys.as_chunks_mut::<LANES>();
                for (chunk, y) in chunks.iter_mut().enumerate() {
                    if let Some(a) = a.chunk(chunk) {
                        *y = f.apply(simd, a).to_array();
                    }
                }
                if !tail.is_empty() {
                    let from = rows - tail.len();
                    let y = f.apply(simd, &a.pick(from..rows));
                    y.store_select(tail, Mask::splat(true));
                }
            }
            Sel::Rows(selected) => {
                for chunk in selected.chunks(LANES) {
                    let rows = chunk.iter().map(|&row| row as usize);
                    let y = f.apply(simd, &a.pick(rows));
                    let (rows, enable) = lanes(chunk);
                    scatter(y, ys, rows, enable);
                }
            }
        }
        Ok(())
    }
}

/// Applies `f`, which cannot fail, to the views of the selected rows.
pub fn map1<R: Lane, F: Fn(&Views) -> V<R> + Copy>(
    cx: &Cx,
    a: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()> {
    map2(
        cx,
        a,
        a,
        out,
        #[inline(always)]
        |a, _: &Views| f(a),
    )
}

/// Maps [`LANES`] pairs of operands to a vector of results while inspecting the active SIMD tier.
pub trait ViewMap2<A: Value, B: Value, R: Lane>: Copy {
    fn apply<S: Isa>(self, simd: S, a: &[A; LANES], b: &[B; LANES]) -> V<R>;
}

/// Applies `f`, which cannot fail, to two operands of the selected rows with access to the active
/// SIMD tier.
pub fn map2_simd<A, B, R, F>(
    cx: &Cx,
    a: &Vector,
    b: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()>
where
    A: Value,
    B: Value,
    R: Lane,
    F: ViewMap2<A, B, R>,
{
    let (a, b) = (Operand::of(cx, a)?, Operand::of(cx, b)?);
    dispatch(
        cx.tier,
        Map2Simd { cx, out, a: &a, b: &b, f, result: PhantomData },
    )
}

struct Map2Simd<'a, 'c, A, B, R, F> {
    cx: &'a Cx<'c>,
    out: &'a mut Vector,
    a: &'a Operand<'a, A>,
    b: &'a Operand<'a, B>,
    f: F,
    result: PhantomData<R>,
}

impl<A, B, R, F> SimdTask for Map2Simd<'_, '_, A, B, R, F>
where
    A: Value,
    B: Value,
    R: Lane,
    F: ViewMap2<A, B, R>,
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> KernelResult<()> {
        let Self { cx, out, a, b, f, .. } = self;
        if let (Operand::Shared(a), Operand::Shared(b)) = (a, b) {
            return out.set_scalar(f.apply(simd, a, b).as_array()[0]);
        }
        let ys = out.dense::<R>(cx.rows)?;
        match cx.sel {
            Sel::All(rows) => {
                let (chunks, tail) = ys.as_chunks_mut::<LANES>();
                for (chunk, y) in chunks.iter_mut().enumerate() {
                    if let (Some(a), Some(b)) = (a.chunk(chunk), b.chunk(chunk)) {
                        *y = f.apply(simd, a, b).to_array();
                    }
                }
                if !tail.is_empty() {
                    let from = rows - tail.len();
                    let y = f.apply(simd, &a.pick(from..rows), &b.pick(from..rows));
                    y.store_select(tail, Mask::splat(true));
                }
            }
            Sel::Rows(selected) => {
                for chunk in selected.chunks(LANES) {
                    let rows = chunk.iter().map(|&row| row as usize);
                    let y = f.apply(simd, &a.pick(rows.clone()), &b.pick(rows));
                    let (rows, enable) = lanes(chunk);
                    scatter(y, ys, rows, enable);
                }
            }
        }
        Ok(())
    }
}

/// Applies `f`, which cannot fail, to the views, or other values, of the
/// selected rows.
pub fn map2<A, B, R, F>(cx: &Cx, a: &Vector, b: &Vector, out: &mut Vector, f: F) -> KernelResult<()>
where
    A: Value,
    B: Value,
    R: Lane,
    F: Fn(&[A; LANES], &[B; LANES]) -> V<R> + Copy,
{
    let (a, b) = (Operand::of(cx, a)?, Operand::of(cx, b)?);
    if let (Operand::Shared(a), Operand::Shared(b)) = (&a, &b) {
        return out.set_scalar(f(a, b).as_array()[0]);
    }
    dispatch(
        cx.tier,
        Map { cx, out, a: &a, b: &b, f, result: PhantomData },
    )
}

struct Map<'a, 'c, A, B, R, F> {
    cx: &'a Cx<'c>,
    out: &'a mut Vector,
    a: &'a Operand<'a, A>,
    b: &'a Operand<'a, B>,
    f: F,
    result: PhantomData<R>,
}

impl<A, B, R, F> SimdTask for Map<'_, '_, A, B, R, F>
where
    A: Value,
    B: Value,
    R: Lane,
    F: Fn(&[A; LANES], &[B; LANES]) -> V<R> + Copy,
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { cx, out, a, b, f, .. } = self;
        let ys = out.dense::<R>(cx.rows)?;
        match cx.sel {
            Sel::All(rows) => {
                let (chunks, tail) = ys.as_chunks_mut::<LANES>();
                for (chunk, y) in chunks.iter_mut().enumerate() {
                    if let (Some(a), Some(b)) = (a.chunk(chunk), b.chunk(chunk)) {
                        *y = f(a, b).to_array();
                    }
                }
                if !tail.is_empty() {
                    let from = rows - tail.len();
                    let y = f(&a.pick(from..rows), &b.pick(from..rows));
                    y.store_select(tail, Mask::splat(true));
                }
            }
            Sel::Rows(selected) => {
                for chunk in selected.chunks(LANES) {
                    let rows = chunk.iter().map(|&row| row as usize);
                    let y = f(&a.pick(rows.clone()), &b.pick(rows));
                    let (rows, enable) = lanes(chunk);
                    scatter(y, ys, rows, enable);
                }
            }
        }
        Ok(())
    }
}

/// Maps [`LANES`] views to [`LANES`] output views while inspecting the active SIMD tier.
pub trait ViewsMap1: Copy {
    fn apply<S: Isa>(self, simd: S, views: &Views) -> Views;
}

/// Applies `f`, which cannot fail, to [`LANES`] views at a time with access to the active SIMD
/// tier, producing [`LANES`] output views directly without arena overhead.
pub fn map_views1_simd<F: ViewsMap1>(
    cx: &Cx,
    a: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()> {
    let a = Operand::<View>::of(cx, a)?;
    dispatch(cx.tier, MapViews1Simd { cx, out, a: &a, f })
}

struct MapViews1Simd<'a, 'c, F> {
    cx: &'a Cx<'c>,
    out: &'a mut Vector,
    a: &'a Operand<'a, View>,
    f: F,
}

impl<F: ViewsMap1> SimdTask for MapViews1Simd<'_, '_, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> KernelResult<()> {
        let Self { cx, out, a, f } = self;
        if let Operand::Shared(a) = a {
            let mut sa = [View::NULL; LANES];
            sa[0] = a[0];
            return out.set_scalar(f.apply(simd, &sa)[0]);
        }
        let ys = out.dense::<View>(cx.rows)?;
        match cx.sel {
            Sel::All(rows) => {
                let (chunks, tail) = ys.as_chunks_mut::<LANES>();
                for (chunk, y) in chunks.iter_mut().enumerate() {
                    if let Some(a) = a.chunk(chunk) {
                        *y = f.apply(simd, a);
                    }
                }
                if !tail.is_empty() {
                    let from = rows - tail.len();
                    let y = f.apply(simd, &a.pick_or(from..rows, View::NULL));
                    tail.copy_from_slice(&y[..tail.len()]);
                }
            }
            Sel::Rows(selected) => {
                for chunk in selected.chunks(LANES) {
                    let rows = chunk.iter().map(|&row| row as usize);
                    let y = f.apply(simd, &a.pick_or(rows, View::NULL));
                    for (slot, &row) in y.iter().zip(chunk) {
                        if let Some(dst) = ys.get_mut(row as usize) {
                            *dst = *slot;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// Applies `f`, which cannot fail, to [`LANES`] views at a time, producing
/// [`LANES`] output views directly without arena overhead.
pub fn map_views1<F: Fn(&Views) -> Views + Copy>(
    cx: &Cx,
    a: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()> {
    map_views2(
        cx,
        a,
        a,
        out,
        #[inline(always)]
        |a, _: &Views| f(a),
    )
}

/// Applies `f`, which cannot fail, to two operands of [`LANES`] views at a time,
/// producing [`LANES`] output views directly without arena overhead.
pub fn map_views2<F: Fn(&Views, &Views) -> Views + Copy>(
    cx: &Cx,
    a: &Vector,
    b: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()> {
    let (a, b) = (Operand::<View>::of(cx, a)?, Operand::<View>::of(cx, b)?);
    if let (Operand::Shared(a), Operand::Shared(b)) = (&a, &b) {
        let mut sa = [View::NULL; LANES];
        let mut sb = [View::NULL; LANES];
        sa[0] = a[0];
        sb[0] = b[0];
        return out.set_scalar(f(&sa, &sb)[0]);
    }
    dispatch(cx.tier, MapViews { cx, out, a: &a, b: &b, f })
}

struct MapViews<'a, 'c, F> {
    cx: &'a Cx<'c>,
    out: &'a mut Vector,
    a: &'a Operand<'a, View>,
    b: &'a Operand<'a, View>,
    f: F,
}

impl<F: Fn(&Views, &Views) -> Views + Copy> SimdTask for MapViews<'_, '_, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { cx, out, a, b, f } = self;
        let ys = out.dense::<View>(cx.rows)?;
        match cx.sel {
            Sel::All(rows) => {
                let (chunks, tail) = ys.as_chunks_mut::<LANES>();
                for (chunk, y) in chunks.iter_mut().enumerate() {
                    if let (Some(a), Some(b)) = (a.chunk(chunk), b.chunk(chunk)) {
                        *y = f(a, b);
                    }
                }
                if !tail.is_empty() {
                    let from = rows - tail.len();
                    let y = f(
                        &a.pick_or(from..rows, View::NULL),
                        &b.pick_or(from..rows, View::NULL),
                    );
                    tail.copy_from_slice(&y[..tail.len()]);
                }
            }
            Sel::Rows(selected) => {
                for chunk in selected.chunks(LANES) {
                    let rows = chunk.iter().map(|&row| row as usize);
                    let y = f(
                        &a.pick_or(rows.clone(), View::NULL),
                        &b.pick_or(rows, View::NULL),
                    );
                    for (slot, &row) in y.iter().zip(chunk) {
                        if let Some(dst) = ys.get_mut(row as usize) {
                            *dst = *slot;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// Computes the view of a row for [`compute_on`].
pub trait RowView {
    /// The view of `row` from its operands, into memory of the arena when it does not point
    /// into one of them.
    fn view<S: Isa>(&mut self, simd: S, row: usize, arena: &mut Arena) -> Result<View, Fault>;
}

impl<F: FnMut(usize, &mut Arena) -> Result<View, Fault>> RowView for F {
    #[inline(always)]
    fn view<S: Isa>(&mut self, _: S, row: usize, arena: &mut Arena) -> Result<View, Fault> {
        self(row, arena)
    }
}

/// [`compute_on`] with a closure, which cannot tell the tier.
pub fn compute<F>(cx: &mut Cx, is_shared: bool, out: &mut Vector, f: F) -> KernelResult<()>
where
    F: FnMut(usize, &mut Arena) -> Result<View, Fault>,
{
    compute_on(cx, is_shared, out, f)
}

/// Computes a view for each selected row that has not failed with `f`. With `is_shared`,
/// every operand has one value for all rows, and so does the result.
pub fn compute_on(
    cx: &mut Cx,
    is_shared: bool,
    out: &mut Vector,
    f: impl RowView,
) -> KernelResult<()> {
    let tier = cx.tier;
    let (rows, sel) = if is_shared {
        (1, Sel::All(1))
    } else {
        (cx.rows, cx.sel)
    };
    let views = out.dense::<View>(rows)?;
    let arena = text_arena(&mut cx.texts)?;
    let shared = dispatch(
        tier,
        Compute {
            views,
            arena,
            failures: &mut *cx.failures,
            sel,
            is_shared,
            f,
        },
    )?;
    if !is_shared {
        return Ok(());
    }
    let Some(error) = shared else {
        return out.share_first();
    };
    fail_shared_views(cx, out, error)
}

#[cold]
#[inline(never)]
fn fail_shared_views(
    cx: &mut Cx,
    out: &mut Vector,
    error: crate::kernel::expr::errors::RowError,
) -> KernelResult<()> {
    let views = out.dense::<View>(cx.rows)?;
    for index in 0..cx.sel.len() {
        let row = cx.sel.row(index);
        views[row] = View::NULL;
        cx.failures.fail(row, error)?;
    }
    Ok(())
}

struct Compute<'a, F> {
    views: &'a mut [View],
    arena: &'a mut Arena,
    failures: &'a mut crate::kernel::expr::errors::Failures,
    sel: Sel<'a>,
    is_shared: bool,
    f: F,
}

impl<F: RowView> SimdTask for Compute<'_, F> {
    type Output = KernelResult<Option<crate::kernel::expr::errors::RowError>>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> Self::Output {
        let Self { views, arena, failures, sel, is_shared, mut f } = self;
        // the failure of every row, when they share their operands
        let mut shared = None;
        for index in 0..sel.len() {
            let row = sel.row(index);
            let Some(out) = views.get_mut(row) else {
                continue;
            };
            // a row that fails, or did, still has readers
            *out = View::NULL;
            if !is_shared && failures.is_failed(row) {
                continue;
            }
            match f.view(simd, row, arena) {
                Ok(view) => *out = view,
                Err(Fault::Value(error)) if is_shared => shared = Some(error),
                Err(Fault::Value(error)) => failures.fail(row, error)?,
                Err(Fault::Kernel(error)) => return Err(error),
            }
        }
        Ok(shared)
    }
}
