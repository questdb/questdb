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

//! The loops the array kernels share: over the rows of a batch, and over the
//! elements of the arrays of a row.
//!
//! The elements of a contiguous array, and any that lie side by side along the
//! innermost dimension of a strided one, take the vector loops. An element
//! that repeats along a dimension is a vector of its value. Elements some
//! distance apart load one by one.
//!
//! A formula is a closure marked `#[inline(always)]`, see
//! [`crate::kernel::expr::ops::text::kernels`].

use std::simd::Mask;

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::array::{double, to_int, Array, Element, Int, Run, MAX_DIMS};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::kernels::{splat, LANES, V};
use crate::kernel::expr::registry::{Args, Cx};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Sel, Value, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};

/// The ARRAY operand of a kernel.
#[derive(Copy, Clone)]
pub struct Arrays<'a> {
    views: PerRow<'a, View>,
    ty: SqlType,
}

impl<'a> Arrays<'a> {
    /// The argument `index` of a kernel in a batch of `rows` rows.
    pub fn of(args: &Args<'a>, index: usize, rows: usize) -> KernelResult<Self> {
        Ok(Self {
            views: args.get(index)?.per_row(rows)?,
            ty: args.ty(index)?,
        })
    }

    /// Whether this operand's declared type is a concrete 1D DOUBLE array.
    #[inline(always)]
    pub fn is_1d_double(&self) -> bool {
        self.ty.tag() == tag::ARRAY
            && !self.ty.has_weak_dims()
            && self.ty.array_dims() == 1
            && self.ty.array_element() == tag::DOUBLE
    }

    /// Fast path for a non-derived 1D DOUBLE stored entry at `row`.
    /// Returns `Some(None)` for NULL, `Some(Some(elements))` for a valid 1D entry,
    /// or `None` if derived/malformed (fall back to [`Self::at`]).
    #[inline(always)]
    pub fn at_1d(&self, row: usize) -> Option<Option<&'a [Element]>> {
        debug_assert!(self.is_1d_double());
        // SAFETY: `self.is_1d_double()` guarantees declared type is `DOUBLE_1D`;
        // as for `Self::at`, called only on selected rows of the current batch.
        unsafe { Array::read_1d_entry(self.views.at(row)) }
    }

    /// The array of `row`, a row of the kernel's selection, or `None` for
    /// NULL.
    #[inline(always)]
    pub fn at(&self, row: usize) -> KernelResult<Option<Array<'a>>> {
        // SAFETY: the kernels ask for the rows of their selection alone, whose
        // views this evaluation wrote, and keep no array past it.
        unsafe { Array::read(self.views.at(row), self.ty) }
    }

    /// The view of `row`.
    #[inline(always)]
    pub fn view(&self, row: usize) -> View {
        self.views.at(row)
    }

    /// Whether the array of `row`, any row, is NULL.
    #[inline(always)]
    pub fn is_null(&self, row: usize) -> bool {
        self.views.at(row).is_null()
    }
}

/// Whether every operand has one value for all rows.
pub fn is_shared(args: &Args) -> KernelResult<bool> {
    for index in 0..args.len() {
        if !args.get(index)?.is_scalar() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Computes a fixed-width value for each selected row that has not failed.
/// With `is_shared`, every operand has one value for all rows, and so does the
/// result. A row that fails holds any value: the root reads NULL there. `f` takes
/// the arena of the data of its errors.
pub fn compute_values<T, F>(
    cx: &mut Cx,
    is_shared: bool,
    out: &mut Vector,
    f: F,
) -> KernelResult<()>
where
    T: Value,
    F: FnMut(usize, &mut Arena) -> Result<T, Fault>,
{
    let tier = cx.tier;
    dispatch(tier, ComputeValues { cx, is_shared, out, f })
}

struct ComputeValues<'a, 'c, F> {
    cx: &'a mut Cx<'c>,
    is_shared: bool,
    out: &'a mut Vector,
    f: F,
}

impl<T: Value, F> SimdTask for ComputeValues<'_, '_, F>
where
    F: FnMut(usize, &mut Arena) -> Result<T, Fault>,
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { cx, is_shared, out, mut f } = self;
        let failures = &mut *cx.failures;
        if is_shared {
            return match f(0, failures.data()) {
                Ok(value) => out.set_scalar(value),
                Err(Fault::Kernel(error)) => Err(error),
                Err(Fault::Value(error)) => {
                    out.dense::<T>(cx.rows)?;
                    cx.sel.try_for_each(|row| failures.fail(row, error))
                }
            };
        }
        let values = out.dense::<T>(cx.rows)?;
        for index in 0..cx.sel.len() {
            let row = cx.sel.row(index);
            if failures.is_failed(row) {
                continue;
            }
            let Some(out) = values.get_mut(row) else {
                continue;
            };
            match f(row, failures.data()) {
                Ok(value) => *out = value,
                Err(Fault::Value(error)) => failures.fail(row, error)?,
                Err(Fault::Kernel(error)) => return Err(error),
            }
        }
        Ok(())
    }
}

/// Appends to `kept` the rows of `sel` for which `test` holds.
#[inline(always)]
pub fn keep_rows(
    sel: Sel,
    kept: &mut AcVec<u32>,
    mut test: impl FnMut(usize) -> KernelResult<bool>,
) -> KernelResult<()> {
    kept.reserve(sel.len())?;
    sel.try_for_each(|row| {
        if test(row)? {
            kept.push(row as u32)?;
        }
        Ok(())
    })
}

/// The lengths of an array a kernel computes.
pub struct Shape {
    lengths: [Int; MAX_DIMS],
    dims: usize,
}

impl Shape {
    /// `dims` dimensions, at most [`MAX_DIMS`], of length 0.
    #[inline(always)]
    pub fn new(dims: usize) -> KernelResult<Self> {
        if dims > MAX_DIMS {
            return Err(KernelError::invalid(format!(
                "an array of {dims} dimensions"
            )));
        }
        Ok(Self { lengths: [[0; 4]; MAX_DIMS], dims })
    }

    /// The array of `lengths`.
    #[inline(always)]
    pub fn of<const N: usize>(lengths: [usize; N]) -> Self {
        const { assert!(N <= MAX_DIMS) };
        let mut out = [[0; 4]; MAX_DIMS];
        for (out, length) in out.iter_mut().zip(lengths) {
            *out = to_int(length);
        }
        Self { lengths: out, dims: N }
    }

    #[inline(always)]
    pub fn as_slice(&self) -> &[Int] {
        &self.lengths[..self.dims.min(MAX_DIMS)]
    }

    #[inline(always)]
    pub fn as_mut_slice(&mut self) -> &mut [Int] {
        &mut self.lengths[..self.dims.min(MAX_DIMS)]
    }
}

/// How many elements an array may have, for the operations that compute one:
/// Java's `DirectArray.applyShape`.
#[derive(Copy, Clone)]
pub struct Limit {
    pub max: usize,
    /// The position Java's exception shows, or -1.
    pub position: i64,
}

impl Limit {
    /// The limit in the last immediate of a kernel, for errors at
    /// `position`.
    pub fn of(cx: &Cx, position: i64) -> KernelResult<Self> {
        let max = cx.imms.last().copied().unwrap_or(-1);
        let max = usize::try_from(max)
            .map_err(|_| KernelError::invalid(format!("an array limit of {max} elements")))?;
        Ok(Self { max, position })
    }

    /// Fails a 1D array of `len` elements past the limit without constructing
    /// a shape slice on the common in-bounds path.
    #[inline(always)]
    pub fn check_1d(self, len: usize, arena: &mut Arena) -> Result<(), Fault> {
        if len > self.max {
            let shape = [to_int(len)];
            return Err(self.exceeded(&shape, arena));
        }
        Ok(())
    }

    /// Fails an array of `len` elements and the lengths `shape` past the
    /// limit.
    #[inline(always)]
    pub fn check(self, len: usize, shape: &[Int], arena: &mut Arena) -> Result<(), Fault> {
        if len > self.max {
            return Err(self.exceeded(shape, arena));
        }
        Ok(())
    }

    #[cold]
    fn exceeded(self, shape: &[Int], arena: &mut Arena) -> Fault {
        let error = RowError::new(ErrorKind::ArrayTooLarge, [self.position, self.max as i64]);
        // the shape may lie on the stack of the kernel, which the error outlives
        match arena.store(shape.as_flattened(), size_of::<Int>()) {
            Ok(shape) => error.with_data(shape).into(),
            Err(error) => error.into(),
        }
    }
}

/// The error `kind` about the shapes of two operands, at `position`, which
/// `arena` keeps one after the other.
#[cold]
pub fn shapes_error(
    kind: ErrorKind,
    position: i64,
    a: &Array,
    b: &Array,
    arena: &mut Arena,
) -> Fault {
    let error = RowError::new(kind, [position, a.shape().len() as i64]);
    let (a, b) = (a.shape().as_flattened(), b.shape().as_flattened());
    let size = a.len() + b.len();
    let shapes = arena.reserve(size, size_of::<Int>()).map(|shapes| {
        let (left, right) = shapes.split_at_mut(a.len());
        left.copy_from_slice(a);
        right.copy_from_slice(b);
    });
    match shapes.and_then(|()| arena.commit(size)) {
        Ok(shapes) => error.with_data(shapes).into(),
        Err(error) => error.into(),
    }
}

/// The elements of one chunk.
#[inline(always)]
pub fn load(chunk: &[Element; LANES]) -> V<f64> {
    let mut out = [0.0; LANES];
    for (out, element) in out.iter_mut().zip(chunk) {
        *out = double(element);
    }
    V::from_array(out)
}

/// The elements of `tail`, fewer than [`LANES`], and 0 in the other lanes.
#[inline(always)]
fn load_tail(tail: &[Element]) -> V<f64> {
    let mut out = [0.0; LANES];
    for (out, element) in out.iter_mut().zip(tail) {
        *out = double(element);
    }
    V::from_array(out)
}

/// The elements of a run, [`LANES`] at a time.
pub trait Lanes: Copy {
    /// The elements `at` to `at + LANES`, which the run has.
    fn whole(self, at: usize) -> V<f64>;

    /// The elements from `at` on, fewer than [`LANES`], and any in the other
    /// lanes.
    fn tail(self, at: usize) -> V<f64>;
}

/// Elements side by side.
impl Lanes for &[Element] {
    #[inline(always)]
    fn whole(self, at: usize) -> V<f64> {
        match self.get(at..).and_then(|rest| rest.first_chunk()) {
            Some(chunk) => load(chunk),
            None => splat(0.0),
        }
    }

    #[inline(always)]
    fn tail(self, at: usize) -> V<f64> {
        load_tail(self.get(at..).unwrap_or_default())
    }
}

/// One element that repeats.
impl Lanes for V<f64> {
    #[inline(always)]
    fn whole(self, _: usize) -> V<f64> {
        self
    }

    #[inline(always)]
    fn tail(self, _: usize) -> V<f64> {
        self
    }
}

/// Elements any distance apart.
impl Lanes for Run<'_> {
    #[inline(always)]
    fn whole(self, at: usize) -> V<f64> {
        let mut out = [0.0; LANES];
        for (lane, out) in out.iter_mut().enumerate() {
            let element = self.elements.get((at + lane) * self.stride);
            *out = element.map_or(0.0, double);
        }
        V::from_array(out)
    }

    #[inline(always)]
    fn tail(self, at: usize) -> V<f64> {
        self.whole(at)
    }
}

/// Loads [`LANES`] numbers from `values`, or as many as it holds and 0 in the
/// other lanes.
#[inline(always)]
pub fn load_doubles(values: &[f64]) -> V<f64> {
    V::load_or_default(values)
}

/// Stores as many lanes of `value` as `out` holds.
#[inline(always)]
pub fn store_doubles(value: V<f64>, out: &mut [f64]) {
    match out.first_chunk_mut::<LANES>() {
        Some(out) => *out = value.to_array(),
        None => value.store_select(out, Mask::splat(true)),
    }
}

/// The first element of `run` in every lane.
#[inline(always)]
fn repeated(run: Run) -> V<f64> {
    splat(run.elements.first().map_or(0.0, double))
}

#[inline(always)]
fn fill(out: &mut [f64], f: impl Fn(usize) -> V<f64>, tail: impl Fn(usize) -> V<f64>) {
    let (chunks, rest) = out.as_chunks_mut::<LANES>();
    let count = chunks.len() * LANES;
    for (chunk, out) in chunks.iter_mut().enumerate() {
        *out = f(chunk * LANES).to_array();
    }
    if !rest.is_empty() {
        tail(count).store_select(rest, Mask::splat(true));
    }
}

/// Writes `f` of each element of contiguous `elements` to `out` (same length).
#[inline(always)]
pub fn map1_elems(elements: &[Element], out: &mut [f64], f: impl Fn(V<f64>) -> V<f64> + Copy) {
    let (in_chunks, in_rest) = elements.as_chunks::<LANES>();
    let (out_chunks, out_rest) = out.as_chunks_mut::<LANES>();
    for (src, dst) in in_chunks.iter().zip(out_chunks) {
        *dst = f(load(src)).to_array();
    }
    if !out_rest.is_empty() {
        let vals = f(load_tail(in_rest)).to_array();
        out_rest.copy_from_slice(&vals[..out_rest.len()]);
    }
}

/// Writes `f` of each pair of contiguous `a` and `b` to `out` (all same length).
#[inline(always)]
pub fn map2_elems(
    a: &[Element],
    b: &[Element],
    out: &mut [f64],
    f: impl Fn(V<f64>, V<f64>) -> V<f64> + Copy,
) {
    let (a_chunks, a_rest) = a.as_chunks::<LANES>();
    let (b_chunks, b_rest) = b.as_chunks::<LANES>();
    let (out_chunks, out_rest) = out.as_chunks_mut::<LANES>();
    for ((sa, sb), dst) in a_chunks.iter().zip(b_chunks).zip(out_chunks) {
        *dst = f(load(sa), load(sb)).to_array();
    }
    if !out_rest.is_empty() {
        let vals = f(load_tail(a_rest), load_tail(b_rest)).to_array();
        out_rest.copy_from_slice(&vals[..out_rest.len()]);
    }
}

/// Whether `test` holds for each pair of contiguous `a` and `b` (same length).
#[inline(always)]
pub fn all_lanes_elems(
    a: &[Element],
    b: &[Element],
    test: impl Fn(V<f64>, V<f64>) -> Mask<i64, LANES> + Copy,
) -> bool {
    let (a_chunks, a_rest) = a.as_chunks::<LANES>();
    let (b_chunks, b_rest) = b.as_chunks::<LANES>();
    for (sa, sb) in a_chunks.iter().zip(b_chunks) {
        if !test(load(sa), load(sb)).all() {
            return false;
        }
    }
    let rem = a_rest.len();
    if rem == 0 {
        return true;
    }
    let used = (1u64 << rem) - 1;
    test(load_tail(a_rest), load_tail(b_rest)).to_bitmask() & used == used
}

/// Writes `f` of each element of `run` to `out`, which holds as many.
#[inline(always)]
pub fn map1(run: Run, out: &mut [f64], f: impl Fn(V<f64>) -> V<f64> + Copy) {
    #[inline(always)]
    fn each(run: impl Lanes, out: &mut [f64], f: impl Fn(V<f64>) -> V<f64> + Copy) {
        fill(
            out,
            #[inline(always)]
            |at| f(run.whole(at)),
            #[inline(always)]
            |at| f(run.tail(at)),
        );
    }
    match run.stride {
        1 => each(run.elements, out, f),
        _ => each(run, out, f),
    }
}

/// Writes `f` of each pair of elements of `a` and `b` to `out`, which holds as
/// many.
#[inline(always)]
pub fn map2(a: Run, b: Run, out: &mut [f64], f: impl Fn(V<f64>, V<f64>) -> V<f64> + Copy) {
    #[inline(always)]
    fn each(
        a: impl Lanes,
        b: impl Lanes,
        out: &mut [f64],
        f: impl Fn(V<f64>, V<f64>) -> V<f64> + Copy,
    ) {
        fill(
            out,
            #[inline(always)]
            |at| f(a.whole(at), b.whole(at)),
            #[inline(always)]
            |at| f(a.tail(at), b.tail(at)),
        );
    }
    match (a.stride, b.stride) {
        (1, 1) => each(a.elements, b.elements, out, f),
        (1, 0) => each(a.elements, repeated(b), out, f),
        (0, 1) => each(repeated(a), b.elements, out, f),
        _ => each(a, b, out, f),
    }
}

/// Whether `test` holds for each pair of elements of `a` and `b`, runs of the
/// same length.
#[inline(always)]
pub fn all_lanes(a: Run, b: Run, test: impl Fn(V<f64>, V<f64>) -> Mask<i64, LANES> + Copy) -> bool {
    #[inline(always)]
    fn each(
        a: impl Lanes,
        b: impl Lanes,
        len: usize,
        test: impl Fn(V<f64>, V<f64>) -> Mask<i64, LANES> + Copy,
    ) -> bool {
        let whole = len - len % LANES;
        for at in (0..whole).step_by(LANES) {
            if !test(a.whole(at), b.whole(at)).all() {
                return false;
            }
        }
        let used = (1 << (len - whole)) - 1;
        used == 0 || test(a.tail(whole), b.tail(whole)).to_bitmask() & used == used
    }
    match (a.stride, b.stride) {
        (1, 1) => each(a.elements, b.elements, a.len, test),
        _ => each(a, b, a.len, test),
    }
}

/// Splits the next `len` numbers off `rest`, the room for the runs still to
/// write.
#[inline(always)]
pub fn next<'a>(rest: &mut &'a mut [f64], len: usize) -> KernelResult<&'a mut [f64]> {
    let (target, after) = std::mem::take(rest)
        .split_at_mut_checked(len)
        .ok_or_else(|| KernelError::invalid("an array past its size"))?;
    *rest = after;
    Ok(target)
}
