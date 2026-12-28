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
//! The loops of decimal kernels.
//!
//! A formula computes in one integer, its [`Class`], whose storage it reads
//! and writes. The operands and the result of a kernel have eight storages
//! though, and a loop for each combination would multiply the code of every
//! formula, while one that asks for the storages at each vector spends more on
//! asking than on many a formula. So a kernel runs over *strips* of its rows:
//! a formula finds an operand of its class in place, and any other in a buffer
//! in the L1 cache, to which [`load`](Operand::load) converted it, and a result
//! of another storage leaves a buffer the same way. Conversions are the same
//! few loops for all formulas, and a formula has one loop, which knows neither
//! storages nor selections: the rows of a selection pass through the buffers
//! too.
//!
//! [`compute_all`] runs a formula that computes every row in vectors,
//! [`compute`] one that leaves some rows to scalar code, and [`compute_rows`]
//! scalar code alone. [`compute_watched`] runs one that holds for values of few
//! digits alone, until it meets another.

use std::mem::MaybeUninit;
use std::simd::num::SimdInt;
use std::slice;

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::RowError;
use crate::kernel::expr::ops::blocks::{padded, Cell};
use crate::kernel::expr::ops::kernels::{
    sparse, splat, store_vectors_uninit, Cursor, ALL_LANES, LANES, V,
};
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::vector::{Sel, Value, Vector};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};

use super::operand::{in_class, storing, Cells, Class, Lanes, Operand, Stored};
use super::wide::I256;

/// The bytes of a buffer: those of two operands and a result fit the L1 cache
/// of any CPU several times.
const BUFFER: usize = 4096;

/// The values of a strip.
#[repr(align(64))]
struct Buffer(MaybeUninit<[u8; BUFFER]>);

impl Buffer {
    const fn new() -> Self {
        Self(MaybeUninit::uninit())
    }

    /// `count` uninitialized vector slots, or fewer when the buffer is full.
    fn uninit<T: Value>(&mut self, count: usize) -> &mut [MaybeUninit<[T; LANES]>] {
        let count = count.min(BUFFER / size_of::<[T; LANES]>());
        let values = self.0.as_mut_ptr().cast::<MaybeUninit<[T; LANES]>>();
        // SAFETY: the buffer has room for `count` vectors and is 64-byte aligned for any `Value`.
        unsafe { slice::from_raw_parts_mut(values, count) }
    }
}

/// The rows of a strip: consecutive ones, or some of a selection.
#[derive(Copy, Clone)]
pub enum At<'a> {
    From(usize),
    Rows(&'a [u32]),
}

impl At<'_> {
    /// The row at `index` of the strip.
    fn row(self, index: usize) -> usize {
        match self {
            At::From(from) => from + index,
            At::Rows(rows) => rows.get(index).map_or(usize::MAX, |&row| row as usize),
        }
    }
}

/// Records why the row at an index of a strip has no value.
type Fail<'a> = &'a mut dyn FnMut(usize, RowError) -> KernelResult<()>;

/// The operands of a formula and its result, as many vectors of each, whose
/// lanes are at least the rows.
struct Strip<'a, A, R, const N: usize> {
    xs: [&'a [[A; LANES]]; N],
    out: &'a mut [MaybeUninit<[R; LANES]>],
    /// The lanes of the last vector past them hold zeros.
    rows: usize,
}

impl<'a, A: Cell, R: Cell, const N: usize> Strip<'a, A, R, N> {
    fn new(
        xs: [&'a [[A; LANES]]; N],
        out: &'a mut [MaybeUninit<[R; LANES]>],
        rows: usize,
    ) -> KernelResult<Self> {
        let count = rows.div_ceil(LANES);
        if out.len() != count || xs.iter().any(|x| x.len() != count) {
            return Err(KernelError::invalid(format!(
                "a strip of {rows} rows with too few or too many values"
            )));
        }
        Ok(Self { xs, out, rows })
    }

    /// The operands of each vector of rows, from the first on.
    fn blocks(&self) -> Blocks<'a, A, N> {
        Blocks(self.xs.map(Cursor::new))
    }

    /// Computes the rows from `block * LANES` whose bit is set in `left`.
    #[cold]
    #[inline(never)]
    fn compute_lanes<T: Class<Cell = A>, O: Output<Cell = R>>(
        &mut self,
        block: usize,
        mut left: u64,
        fail: Fail,
        by_row: impl Fn([T; N]) -> Result<O, RowError>,
    ) -> KernelResult<()> {
        let from = block * LANES;
        // the lanes past the last row have none to compute
        left &= ALL_LANES >> (LANES - self.rows.saturating_sub(from).min(LANES));
        while left != 0 {
            let index = from + left.trailing_zeros() as usize;
            left &= left - 1;
            // SAFETY: `left` has the bits of rows of the strip alone.
            unsafe { self.compute_row(index, fail, &by_row)? };
        }
        Ok(())
    }

    /// Computes every row.
    fn compute_rows<T: Class<Cell = A>, O: Output<Cell = R>>(
        &mut self,
        fail: Fail,
        by_row: impl Fn([T; N]) -> Result<O, RowError>,
    ) -> KernelResult<()> {
        for index in 0..self.rows {
            // SAFETY: the strip has that row.
            unsafe { self.compute_row(index, fail, &by_row)? };
        }
        Ok(())
    }

    /// # Safety
    /// `index` is below `rows`.
    #[inline(always)]
    unsafe fn compute_row<T: Class<Cell = A>, O: Output<Cell = R>>(
        &mut self,
        index: usize,
        fail: &mut dyn FnMut(usize, RowError) -> KernelResult<()>,
        by_row: &impl Fn([T; N]) -> Result<O, RowError>,
    ) -> KernelResult<()> {
        // SAFETY: `new` checked that `out` and each of `xs` have `rows` values.
        let cell_ptr = self.out.as_mut_ptr().cast::<R>();
        match by_row(
            self.xs
                .map(|x| unsafe { x.as_flattened().get_unchecked(index) }.to()),
        ) {
            Ok(value) => unsafe {
                cell_ptr.add(index).write(value.cell());
            },
            Err(error) => {
                // SAFETY: ensure the slot is initialized even on error so downstream reads stay sound.
                unsafe {
                    cell_ptr.add(index).write(R::default());
                }
                fail(index, error)?;
            }
        }
        Ok(())
    }
}

/// The operands of a strip, a vector of rows at a time. Each operand advances a
/// pointer of its own: an index they share costs AArch64 two instructions more
/// per vector, which has no addresses at a multiple of a vector's bytes.
struct Blocks<'a, A, const N: usize>([Cursor<'a, [A; LANES]>; N]);

impl<A: Cell, const N: usize> Blocks<'_, A, N> {
    /// # Safety
    /// The caller asks once for each vector of the strip.
    #[inline(always)]
    unsafe fn next(&mut self) -> [A::Lanes; N] {
        let mut lanes = [A::Lanes::default(); N];
        for (lanes, x) in lanes.iter_mut().zip(&mut self.0) {
            // SAFETY: `Strip::new` checked that every operand has as many
            // vectors as the strip.
            *lanes = A::load(&unsafe { x.next() });
        }
        lanes
    }
}

/// What a formula computes: a decimal of a class, or a value of another type,
/// whose storage is that of the result.
pub trait Output: Copy {
    type Cell: Cell;

    fn cell(self) -> Self::Cell;

    /// Writes the first values of `values` at the rows `at` of `out`, a result of
    /// `rows` rows.
    fn write(
        values: &[Self::Cell],
        at: At,
        out: &mut Vector,
        rows: usize,
        _: Tier,
    ) -> KernelResult<()> {
        put(values, at, out.dense::<Self::Cell>(rows)?);
        Ok(())
    }
}

macro_rules! output {
    ($($t:ty),*) => {$(
        impl Output for $t {
            type Cell = $t;

            #[inline(always)]
            fn cell(self) -> $t {
                self
            }
        }
    )*};
}

output!(u8, f32, f64);

macro_rules! decimal_output {
    ($($t:ty: $cell:ty, |$value:ident| $stored:expr;)*) => {$(
        impl Output for $t {
            type Cell = $cell;

            #[inline(always)]
            fn cell(self) -> Self::Cell {
                let $value = self;
                $stored
            }

            fn write(
                values: &[Self::Cell],
                at: At,
                out: &mut Vector,
                rows: usize,
                tier: Tier,
            ) -> KernelResult<()> {
                if out.width() == size_of::<Self::Cell>() {
                    put(values, at, out.dense::<Self::Cell>(rows)?);
                    return Ok(());
                }
                storing!(out.width(), S => {
                    let out = out.dense::<S>(rows)?;
                    dispatch(tier, Store { values, at, out });
                    Ok(())
                })
            }
        }
    )*};
}

decimal_output! {
    i8: i8, |value| value;
    i32: i32, |value| value;
    i64: i64, |value| value;
    i128: [u64; 2], |value| Stored::of(value);
    I256: [u64; 4], |value| Stored::of(value);
}

/// Writes `values` at the rows `at` of `out`.
#[inline(always)]
fn put<R: Copy>(values: &[R], at: At, out: &mut [R]) {
    match at {
        At::From(from) => {
            let out = out.get_mut(from..).unwrap_or_default();
            for (slot, &value) in out.iter_mut().zip(values) {
                *slot = value;
            }
        }
        At::Rows(rows) => {
            for (&row, &value) in rows.iter().zip(values) {
                if let Some(slot) = out.get_mut(row as usize) {
                    *slot = value;
                }
            }
        }
    }
}

/// [`put`] of decimals in another storage.
struct Store<'a, A, S> {
    values: &'a [A],
    at: At<'a>,
    out: &'a mut [S],
}

impl<A: Stored, S: Stored> SimdTask for Store<'_, A, S> {
    type Output = ();

    #[inline(always)]
    fn run<I: Isa>(self, _: I) {
        let Self { values, at, out } = self;
        let (blocks, tail) = values.as_chunks::<LANES>();
        let store = {
            #[inline(always)]
            |values: &[A; LANES]| S::store(converted::<A, S, true>(A::load(values)))
        };
        match at {
            At::From(from) => {
                let out = out.get_mut(from..).unwrap_or_default();
                let (out, rest) = out.as_chunks_mut::<LANES>();
                for (out, values) in out.iter_mut().zip(blocks) {
                    *out = store(values);
                }
                if !tail.is_empty() {
                    put(&store(&padded(tail))[..tail.len()], At::From(0), rest);
                }
            }
            At::Rows(rows) => {
                for (rows, values) in rows.chunks(LANES).zip(values.chunks(LANES)) {
                    put(&store(&padded(values)), At::Rows(rows), out);
                }
            }
        }
    }
}

/// The values of a storage in another; the storage of an integer without a
/// NULL has none.
#[inline(always)]
fn converted<A: Stored, S: Stored, const HAS_NULL: bool>(lanes: A::Lanes) -> S::Lanes {
    S::lanes_of(A::form::<S::Form, HAS_NULL>(lanes))
}

/// Reads the rows `at` of an operand into the vectors `to`, zeros into the
/// lanes past them.
struct Load<'a, A, S, const HAS_NULL: bool> {
    values: &'a [A],
    at: At<'a>,
    to: &'a mut [MaybeUninit<[S; LANES]>],
}

impl<A: Stored, S: Stored, const HAS_NULL: bool> SimdTask for Load<'_, A, S, HAS_NULL> {
    type Output = ();

    #[inline(always)]
    fn run<I: Isa>(self, _: I) {
        let Self { values, at, to } = self;
        match at {
            At::From(from) => {
                let values = values.get(from..).unwrap_or_default();
                let (blocks, tail) = values.as_chunks::<LANES>();
                let whole = to.len().min(blocks.len());
                let (to, rest) = to.split_at_mut(whole);
                for (to, values) in to.iter_mut().zip(blocks) {
                    to.write(S::store(converted::<A, S, HAS_NULL>(A::load(values))));
                }
                if let Some((first, trailing)) = rest.split_first_mut() {
                    first.write(S::store(converted::<A, S, HAS_NULL>(A::load(&padded(
                        tail,
                    )))));
                    for slot in trailing {
                        slot.write([S::default(); LANES]);
                    }
                }
            }
            At::Rows(rows) => {
                let mut chunks = rows.chunks(LANES);
                for to in to.iter_mut() {
                    match chunks.next() {
                        Some(rows) => {
                            to.write(S::store(converted::<A, S, HAS_NULL>(A::pick(values, rows))));
                        }
                        None => {
                            to.write([S::default(); LANES]);
                        }
                    }
                }
            }
        }
    }
}

impl<'a> Operand<'a> {
    /// The `rows` rows `at` where the operand has them, when its storage is `S`
    /// and they fill their vectors.
    fn in_place<S: Stored>(&self, at: At, rows: usize) -> Option<&'a [[S; LANES]]> {
        let At::From(from) = at else {
            return None;
        };
        let values = S::cells(&self.cells)?.get(from..from + rows)?;
        let (blocks, tail) = values.as_chunks::<LANES>();
        tail.is_empty().then_some(blocks)
    }

    /// Reads the rows `at` into the uninitialized vectors `to`, zeros into the lanes past them,
    /// and returns the initialized slice.
    fn load_uninit<'b, S: Stored>(
        &self,
        tier: Tier,
        at: At,
        to: &'b mut [MaybeUninit<[S; LANES]>],
    ) -> &'b [[S; LANES]] {
        macro_rules! load {
            ($values:expr, $has_null:literal) => {
                dispatch(tier, Load::<_, S, $has_null> { values: $values, at, to })
            };
        }
        match self.cells {
            Cells::Same(_) => {}
            Cells::Byte(values) => load!(values, false),
            Cells::Short(values) => load!(values, false),
            Cells::W8(values) => load!(values, true),
            Cells::W16(values) => load!(values, true),
            Cells::W32(values) => load!(values, true),
            Cells::W64(values) => load!(values, true),
            Cells::W128(values) => load!(values, true),
            Cells::W256(values) => load!(values, true),
        }
        // SAFETY: `Load::run` initialized every element of `to` (and for `Cells::Same`, the caller
        // initialized `to` with `write_filled` before the strip loop).
        unsafe { slice::from_raw_parts(to.as_ptr().cast::<[S; LANES]>(), to.len()) }
    }

    /// Reads the rows `at` into the initialized vectors `to`, zeros into the lanes past them.
    fn load<S: Stored>(&self, tier: Tier, at: At, to: &mut [[S; LANES]]) {
        // SAFETY: `MaybeUninit<T>` has identical layout to `T` and `Load::run` writes valid values.
        let uninit = unsafe {
            slice::from_raw_parts_mut(to.as_mut_ptr().cast::<MaybeUninit<[S; LANES]>>(), to.len())
        };
        self.load_uninit(tier, at, uninit);
    }
}

/// Computes the rows of a strip, records those that have no value, and tells whether to go on
/// with the next strip.
type Compute<'a, A, R, const N: usize> =
    &'a mut dyn FnMut(Strip<A, R, N>, Fail) -> KernelResult<bool>;

/// Runs `compute` over the strips of the rows of `selected`, or of the batch, and returns
/// whether it went through all of them.
fn run<T: Class, R: Output, const N: usize>(
    cx: &mut Cx,
    operands: [Operand; N],
    out: &mut Vector,
    selected: Option<&[u32]>,
    compute: Compute<T::Cell, R::Cell, N>,
) -> KernelResult<bool> {
    let failures = &mut *cx.failures;
    let same = operands.map(|operand| match operand.cells {
        Cells::Same(value) => Some([T::Cell::of(value); LANES]),
        _ => None,
    });
    if same.iter().all(Option::is_some) {
        let mut failure = None;
        let mut value = [MaybeUninit::new([R::Cell::default(); LANES])];
        let xs = same.map(|same| same.unwrap_or_default());
        let xs = xs.each_ref().map(slice::from_ref);
        let is_done = compute(Strip::new(xs, &mut value, 1)?, &mut |_, error| {
            failure = Some(error);
            Ok(())
        })?;
        // SAFETY: `value` was initialized above and only overwritten with valid `R::Cell` values.
        let computed = unsafe { value[0].assume_init_ref() };
        R::write(&computed[..1], At::From(0), out, 1, cx.tier)?;
        match failure {
            None => out.share_first(),
            Some(error) => {
                // every selected row fails, and reads NULL at the root
                out.dense_bytes(cx.rows)?;
                cx.sel.try_for_each(|row| failures.fail(row, error))
            }
        }?;
        return Ok(is_done);
    }
    let rows = selected.map_or(cx.rows, <[u32]>::len);
    let is_exact = selected.is_none() && out.width() == size_of::<R::Cell>();
    // no buffer limits the strip of operands and a result in place
    let is_in_place = is_exact
        && operands
            .iter()
            .all(|operand| T::Cell::cells(&operand.cells).is_some());
    // a result in place has its last vector alone in a buffer
    let result_size = if is_exact { 0 } else { size_of::<R::Cell>() };
    let room = BUFFER / (LANES * size_of::<T::Cell>().max(result_size));
    let count = if is_in_place {
        1
    } else {
        rows.div_ceil(LANES).min(room)
    };
    let mut buffers = [const { Buffer::new() }; N];
    let mut buffers = buffers
        .each_mut()
        .map(|buffer| buffer.uninit::<T::Cell>(count));
    for (buffer, same) in buffers.iter_mut().zip(same) {
        if let Some(value) = same {
            buffer.write_filled(value);
        }
    }
    let mut result = Buffer::new();
    let result = result.uninit::<R::Cell>(if is_exact { 1 } else { count });
    let mut from = 0;
    while from < rows {
        let left = rows - from;
        // the last rows, too few for a vector, are a strip of their own
        let len = match left / LANES {
            0 => left,
            vectors if is_in_place => vectors * LANES,
            vectors => vectors.min(room) * LANES,
        };
        let at = match selected {
            Some(selected) => At::Rows(selected.get(from..from + len).unwrap_or_default()),
            None => At::From(from),
        };
        let count = len.div_ceil(LANES);
        let mut xs = [[].as_slice(); N];
        for ((x, buffer), operand) in xs.iter_mut().zip(&mut buffers).zip(&operands) {
            *x = match operand.in_place(at, len) {
                Some(values) => values,
                None => {
                    let buffer = buffer.get_mut(..count).unwrap_or_default();
                    operand.load_uninit(cx.tier, at, buffer)
                }
            };
        }
        let mut fail = |index: usize, error| failures.fail(at.row(index), error);
        let goes_on;
        if is_exact && len.is_multiple_of(LANES) {
            let values = out.dense::<R::Cell>(cx.rows)?;
            let values = values.get_mut(from..from + len).unwrap_or_default();
            let chunks = values.as_chunks_mut::<LANES>().0;
            // SAFETY: `MaybeUninit<T>` has identical layout to `T`, and `compute` only writes
            // valid `R::Cell` values.
            let uninit = unsafe {
                slice::from_raw_parts_mut(
                    chunks.as_mut_ptr().cast::<MaybeUninit<[R::Cell; LANES]>>(),
                    chunks.len(),
                )
            };
            goes_on = compute(Strip::new(xs, uninit, len)?, &mut fail)?;
            if !goes_on {
                return Ok(false);
            }
        } else {
            let values = result.get_mut(..count).unwrap_or_default();
            goes_on = compute(Strip::new(xs, values, len)?, &mut fail)?;
            if !goes_on {
                return Ok(false);
            }
            // SAFETY: when `goes_on` is true, `compute` wrote all `0..len` cells of `values`.
            let written = unsafe { slice::from_raw_parts(values.as_ptr().cast::<R::Cell>(), len) };
            R::write(written, at, out, cx.rows, cx.tier)?;
        }
        from += len;
    }
    if rows == 0 {
        out.dense_bytes(cx.rows)?;
    }
    Ok(true)
}

/// The selected rows, when they are not all.
fn selected<'a>(sel: Sel<'a>) -> Option<&'a [u32]> {
    match sel {
        Sel::Rows(rows) => Some(rows),
        Sel::All(_) => None,
    }
}

/// Computes each selected row: `f` returns the values of a vector and the bits
/// of the lanes it computed, and `by_row` the value of any other row, or why it
/// has none.
pub fn compute<T: Class, R: Output, const N: usize>(
    cx: &mut Cx,
    operands: [Operand; N],
    out: &mut Vector,
    f: impl Fn([Lanes<T>; N]) -> (<R::Cell as Cell>::Lanes, u64) + Copy,
    by_row: impl Fn([T; N]) -> Result<R, RowError> + Copy,
) -> KernelResult<()> {
    let (tier, selected) = (cx.tier, selected(cx.sel));
    run::<T, R, N>(cx, operands, out, selected, &mut |strip, fail| {
        dispatch(tier, Vectors::<T, R, _, _, N> { strip, fail, f, by_row })?;
        Ok(true)
    })?;
    Ok(())
}

/// [`compute`] of a formula that computes every row: of all rows, unless the
/// selection is sparse.
pub fn compute_all<T: Class, R: Output, const N: usize>(
    cx: &mut Cx,
    operands: [Operand; N],
    out: &mut Vector,
    f: impl Fn([Lanes<T>; N]) -> <R::Cell as Cell>::Lanes + Copy,
) -> KernelResult<()> {
    let (tier, selected) = (cx.tier, sparse(cx.sel, cx.rows));
    run::<T, R, N>(cx, operands, out, selected, &mut |strip, _| {
        dispatch(tier, AllVectors::<T, R, _, N> { strip, f });
        Ok(true)
    })?;
    Ok(())
}

/// [`compute_all`] of two operands in 64 bits by a formula that holds for some values alone.
/// With the values of a vector `f` returns `W` numbers to watch, and `holds` tells by the bits
/// that any row set in each whether the formula held for all of them. Returns whether it did
/// for every row, and otherwise ends early, without a value for any.
#[inline(always)]
pub fn compute_watched<const W: usize>(
    cx: &mut Cx,
    [a, b]: [Operand; 2],
    out: &mut Vector,
    f: impl Fn(V<i64>, V<i64>) -> (V<i64>, [V<i64>; W]) + Copy,
    holds: impl Fn([i64; W]) -> bool + Copy,
) -> KernelResult<bool> {
    match (a.same::<i64>(), b.same::<i64>()) {
        (Some(a), None) => watch(
            cx,
            [b],
            out,
            #[inline(always)]
            move |[b]| f(a, b),
            holds,
        ),
        (None, Some(b)) => watch(
            cx,
            [a],
            out,
            #[inline(always)]
            move |[a]| f(a, b),
            holds,
        ),
        _ => watch(
            cx,
            [a, b],
            out,
            #[inline(always)]
            move |[a, b]| f(a, b),
            holds,
        ),
    }
}

/// [`compute_watched`] of `N` operands.
fn watch<const N: usize, const W: usize>(
    cx: &mut Cx,
    operands: [Operand; N],
    out: &mut Vector,
    f: impl Fn([V<i64>; N]) -> (V<i64>, [V<i64>; W]) + Copy,
    holds: impl Fn([i64; W]) -> bool + Copy,
) -> KernelResult<bool> {
    // Only inspect selected rows so inactive/unwritten lanes in sparse branches cannot trip
    // false overflow checks and force unnecessary wide fallback.
    let (tier, selected) = (cx.tier, selected(cx.sel));
    run::<i64, i64, N>(cx, operands, out, selected, &mut |strip, _| {
        Ok(dispatch(tier, Watched { strip, f, holds }))
    })
}

/// [`compute_all`] of two operands, with a loop of its own for one value that
/// serves every row.
#[inline(always)]
pub fn compute_pairs<T: Class, R: Output>(
    cx: &mut Cx,
    [a, b]: [Operand; 2],
    out: &mut Vector,
    f: impl Fn(Lanes<T>, Lanes<T>) -> <R::Cell as Cell>::Lanes + Copy,
) -> KernelResult<()> {
    match (a.same::<T>(), b.same::<T>()) {
        (Some(a), None) => compute_all::<T, R, 1>(
            cx,
            [b],
            out,
            #[inline(always)]
            move |[b]| f(a, b),
        ),
        (None, Some(b)) => compute_all::<T, R, 1>(
            cx,
            [a],
            out,
            #[inline(always)]
            move |[a]| f(a, b),
        ),
        _ => compute_all::<T, R, 2>(
            cx,
            [a, b],
            out,
            #[inline(always)]
            move |[a, b]| f(a, b),
        ),
    }
}

/// Computes the value of each selected row with `by_row`, or why it has none.
pub fn compute_rows<T: Class, R: Output, const N: usize>(
    cx: &mut Cx,
    operands: [Operand; N],
    out: &mut Vector,
    by_row: impl Fn([T; N]) -> Result<R, RowError> + Copy,
) -> KernelResult<()> {
    let selected = selected(cx.sel);
    run::<T, R, N>(cx, operands, out, selected, &mut |mut strip, fail| {
        strip.compute_rows(fail, by_row)?;
        Ok(true)
    })?;
    Ok(())
}

/// Writes the decimals of `operand`, which the storage of `out` holds, there.
pub fn convert(cx: &mut Cx, operand: Operand, out: &mut Vector) -> KernelResult<()> {
    if operand.is_scalar() || sparse(cx.sel, cx.rows).is_some() {
        return in_class!(out.width(), T => compute_all::<T, T, 1>(
            cx,
            [operand],
            out,
            #[inline(always)]
            move |[value]| value,
        ));
    }
    storing!(out.width(), S => {
        let (blocks, tail) = out.dense::<S>(cx.rows)?.as_chunks_mut();
        operand.load(cx.tier, At::From(0), blocks);
        if !tail.is_empty() {
            let mut last = [[S::default(); LANES]];
            operand.load(cx.tier, At::From(blocks.len() * LANES), &mut last);
            put(last.as_flattened(), At::From(0), tail);
        }
        Ok(())
    })
}

/// The loop of [`compute`].
struct Vectors<'a, T: Class, R: Output, F, E, const N: usize> {
    strip: Strip<'a, T::Cell, R::Cell, N>,
    fail: Fail<'a>,
    f: F,
    by_row: E,
}

impl<T, R, F, E, const N: usize> SimdTask for Vectors<'_, T, R, F, E, N>
where
    T: Class,
    R: Output,
    F: Fn([Lanes<T>; N]) -> (<R::Cell as Cell>::Lanes, u64) + Copy,
    E: Fn([T; N]) -> Result<R, RowError> + Copy,
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { mut strip, fail, f, by_row } = self;
        let mut xs = strip.blocks();
        for block in 0..strip.out.len() {
            // SAFETY: the loop takes a turn per vector.
            let (value, known) = f(unsafe { xs.next() });
            let left = !known & ALL_LANES;
            // a formula that computes few of the first rows of a strip leaves
            // most of the others too: `by_row` then does them all for less
            if block == 0 && left.count_ones() > LANES as u32 / 2 {
                return strip.compute_rows(fail, by_row);
            }
            // SAFETY: `out` has more than `block` vectors.
            unsafe {
                strip
                    .out
                    .get_unchecked_mut(block)
                    .write(R::Cell::store(value))
            };
            if left != 0 {
                strip.compute_lanes(block, left, fail, by_row)?;
            }
        }
        Ok(())
    }
}

/// The loop of [`compute_all`].
struct AllVectors<'a, T: Class, R: Output, F, const N: usize> {
    strip: Strip<'a, T::Cell, R::Cell, N>,
    f: F,
}

impl<T, R, F, const N: usize> SimdTask for AllVectors<'_, T, R, F, N>
where
    T: Class,
    R: Output,
    F: Fn([Lanes<T>; N]) -> <R::Cell as Cell>::Lanes + Copy,
{
    type Output = ();

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) {
        let Self { strip, f } = self;
        let mut xs = strip.blocks();
        store_vectors_uninit::<S, T::Cell, _, true, LANES>(
            simd,
            strip.out,
            #[inline(always)]
            // SAFETY: the loop asks once for each vector.
            move || R::Cell::store(f(unsafe { xs.next() })),
        );
    }
}

/// The vectors after which [`Watched`] looks whether the formula held.
const WATCH: usize = 64;

/// The loop of [`compute_watched`].
struct Watched<'a, F, H, const N: usize> {
    strip: Strip<'a, i64, i64, N>,
    f: F,
    holds: H,
}

impl<F, H, const N: usize, const W: usize> SimdTask for Watched<'_, F, H, N>
where
    F: Fn([V<i64>; N]) -> (V<i64>, [V<i64>; W]) + Copy,
    H: Fn([i64; W]) -> bool + Copy,
{
    type Output = bool;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> bool {
        let Self { strip, f, holds } = self;
        let mut xs = strip.blocks();
        strip.out.chunks_mut(WATCH).all(|out| {
            let mut watched = [splat(0); W];
            store_vectors_uninit::<S, i64, _, true, LANES>(
                simd,
                out,
                #[inline(always)]
                || {
                    // SAFETY: the loops ask once for each vector.
                    let (value, bits) = f(unsafe { xs.next() });
                    for (watched, bits) in watched.iter_mut().zip(bits) {
                        *watched |= bits;
                    }
                    value.to_array()
                },
            );
            holds(watched.map(|bits| bits.reduce_or()))
        })
    }
}
