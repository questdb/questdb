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
//! A formula of more than a few instructions is a closure marked
//! `#[inline(always)]`. The compiler judges any other closure, and the shim
//! that makes a function an `impl Fn`, by its size, and compiles one that it
//! leaves out of the loop for the baseline of x86-64: a long formula, the one
//! with the most to gain, would run on SSE2 on every tier.
//!
//! A formula that has no vector instructions, such as a division or the
//! `StrictMath` functions, computes lane by lane through [`per_lane1`] and
//! [`per_lane2`].
//!
//! A kernel that can fail computes the values of a whole vector and a mask
//! of the lanes that succeeded; only a vector with a failed lane takes the
//! cold path that records the failures of the selected rows.

use std::marker::PhantomData;
use std::mem::transmute_copy;
use std::ptr;
use std::simd::cmp::SimdPartialOrd;
use std::simd::num::SimdUint;
use std::simd::{u8x32, Mask, MaskElement, Select, Simd, SimdCast, SimdElement};
use std::sync::atomic::{compiler_fence, Ordering};

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{Failures, RowError};
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::vector::{PerRow, Sel, Value, Vector};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier, Wide};

/// The rows a formula computes at once: 512 bits of 64-bit values, one
/// AVX-512 register, two AVX2 registers or four NEON registers.
pub const LANES: usize = 8;

/// The lanes of a vector, as the bits of a mask.
pub const ALL_LANES: u64 = (1 << LANES) - 1;

/// The rows that a formula of values of at most 4 bytes computes at once where a register
/// has 512 bits, see [`map1_by_width`].
pub const WIDE: usize = 16;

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
pub fn splat<T: Lane, const N: usize>(value: T) -> Simd<T, N> {
    Simd::splat(value)
}

/// The BOOLEAN of each lane of `mask`: 1 where it is set, else 0.
#[inline(always)]
pub fn boolean<M: MaskElement, const N: usize>(mask: Mask<M, N>) -> Simd<u8, N> {
    mask.cast::<i8>().select(splat(1u8), splat(0u8))
}

/// The lanes of `bits` where the BOOLEAN `value` holds: Java reads a BOOLEAN
/// as `byte == 1`.
#[inline(always)]
pub fn is_true<const N: usize>(value: Simd<u8, N>) -> Mask<i8, N> {
    use std::simd::cmp::SimdPartialEq;
    value.simd_eq(splat(1u8))
}

/// Computes `f` on each lane of `a`, for a formula with no vector form.
#[inline(always)]
pub fn per_lane1<A: Lane, R: Lane>(a: V<A>, f: impl Fn(A) -> R) -> V<R> {
    let mut out = [R::default(); LANES];
    for (out, a) in out.iter_mut().zip(a.to_array()) {
        *out = f(a);
    }
    V::from_array(out)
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
        return Err(bad_operand_rows(values.len(), cx.rows));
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

/// The rows of a vector, at most `N` selected `rows`, as the indexes of a gather or a
/// scatter, and the lanes that hold one.
#[inline(always)]
pub fn lanes<const N: usize>(rows: &[u32]) -> (Simd<usize, N>, Mask<isize, N>) {
    let indexes = Simd::<u32, N>::load_or_default(rows).cast::<usize>();
    // only AVX-512 makes a mask of bits at once
    let numbers = Simd::<isize, N>::from_array(const { numbers() });
    (indexes, numbers.simd_lt(Simd::splat(rows.len() as isize)))
}

/// The numbers from 0 to `N - 1`.
const fn numbers<const N: usize>() -> [isize; N] {
    let mut numbers = [0; N];
    let mut lane = 0;
    while lane < N {
        numbers[lane] = lane as isize;
        lane += 1;
    }
    numbers
}

/// Whether every lane is enabled and holds one of the first `count` rows,
/// which all but the last lanes of a batch do. A load or a store per lane then
/// takes less than half the time of a masked gather or scatter, for which the
/// compiler tests and branches lane by lane on NEON and AVX2.
#[inline(always)]
fn are_all_within<const N: usize>(
    rows: Simd<usize, N>,
    enable: Mask<isize, N>,
    count: usize,
) -> bool {
    (enable & rows.simd_lt(Simd::splat(count))).all()
}

/// The values of `values` at the rows of the enabled lanes, zero in the
/// others; a row outside `values` reads zero.
#[inline(always)]
pub fn gather<T: Lane, const N: usize>(
    values: &[T],
    rows: Simd<usize, N>,
    enable: Mask<isize, N>,
) -> Simd<T, N> {
    if are_all_within(rows, enable, values.len()) {
        let mut out = [T::default(); N];
        for (out, row) in out.iter_mut().zip(rows.to_array()) {
            // SAFETY: `values` holds every row.
            *out = unsafe { *values.get_unchecked(row) };
        }
        return Simd::from_array(out);
    }
    Simd::gather_select(values, enable, rows, splat(T::default()))
}

/// Writes the enabled lanes of `value` at their rows of `values`; a row
/// outside `values` is not written.
#[inline(always)]
pub fn scatter<T: Lane, const N: usize>(
    value: Simd<T, N>,
    values: &mut [T],
    rows: Simd<usize, N>,
    enable: Mask<isize, N>,
) {
    if are_all_within(rows, enable, values.len()) {
        for (row, value) in rows.to_array().into_iter().zip(value.to_array()) {
            // SAFETY: `values` holds every row.
            unsafe { *values.get_unchecked_mut(row) = value };
        }
        return;
    }
    value.scatter_select(values, enable, rows)
}

/// An operand of a kernel: one value every row shares, or one per row.
#[derive(Copy, Clone)]
pub enum Operand<'a, T: Lane, const N: usize = LANES> {
    Scalar(Simd<T, N>),
    Dense(&'a [T]),
}

#[cold]
#[inline(never)]
fn bad_operand_rows(got: usize, rows: usize) -> KernelError {
    KernelError::invalid(format!("an operand of {got} rows in a batch of {rows}"))
}

impl<'a, T: Lane, const N: usize> Operand<'a, T, N> {
    #[inline(always)]
    fn of(cx: &Cx, vector: &'a Vector) -> KernelResult<Self> {
        Self::of_rows(vector, cx.rows)
    }

    /// The operand `vector` of a batch of `rows` rows.
    #[inline(always)]
    pub fn of_rows(vector: &'a Vector, rows: usize) -> KernelResult<Self> {
        if vector.is_scalar() {
            return Ok(Operand::Scalar(splat(vector.first::<T>()?)));
        }
        let values = vector.values::<T>()?;
        if values.len() != rows {
            return Err(bad_operand_rows(values.len(), rows));
        }
        Ok(Operand::Dense(values))
    }

    /// The operands of the rows of the enabled lanes.
    #[inline(always)]
    pub fn gather(self, rows: Simd<usize, N>, enable: Mask<isize, N>) -> Simd<T, N> {
        match self {
            Operand::Scalar(value) => value,
            Operand::Dense(values) => gather(values, rows, enable),
        }
    }
}

/// The vectors a dense loop stores at a step where [`is_paired`].
const PAIR: usize = 2;
/// The rows it computes at a step where [`is_joined`].
const JOINED: usize = 32;

/// Whether a dense loop stores two vectors of `N` results at a step, the second one first:
/// on AArch64 (Apple Silicon's 128-byte cache lines), writing the second half of each line
/// before the first speeds up cold-column writes. x86-64 uses 64-byte cache lines, so wide
/// AVX-512 vectors must write linearly without reverse-half ordering or a compiler fence.
const fn is_paired<R, const N: usize>() -> bool {
    cfg!(target_arch = "aarch64") && size_of::<[[R; N]; PAIR]>() == 128
}

/// What a formula returns for `N` rows: a value of each, or the mask of those where a
/// BOOLEAN holds, which a loop that joins vectors narrows to bytes for all of them at once.
pub trait Results<const N: usize>: Copy {
    type Value: Value;

    fn values(self) -> [Self::Value; N];

    /// The bytes of the next [`JOINED`] results, of a byte each.
    #[inline(always)]
    fn join<S: Isa>(_: S, next: &mut impl FnMut() -> Self) -> u8x32 {
        const {
            assert!(JOINED == 4 * LANES && JOINED == 2 * WIDE);
        }
        // `store_vectors` monomorphizes `O::join` inside its `if const { is_joined(...) }` branch
        // even for wider types or lane counts >= JOINED, so enforce preconditions with dead-branch
        // `if const` checks (constant-folded away when valid, trapping otherwise).
        if const { size_of::<Self::Value>() != 1 || (N != LANES && N != WIDE) } {
            unreachable!("Results::join requires 1-byte values and N in {{LANES, WIDE}}");
        }
        // SAFETY: `N` is 8 or 16 (`JOINED` is 32) and `Self::Value` is 1 byte, so both types
        // have 32 bytes, of which any bit pattern is valid for either type.
        unsafe {
            if const { N == LANES } {
                transmute_copy(&[
                    next().values(),
                    next().values(),
                    next().values(),
                    next().values(),
                ])
            } else {
                transmute_copy(&[next().values(), next().values()])
            }
        }
    }
}

impl<T: Value, const N: usize> Results<N> for [T; N] {
    type Value = T;

    #[inline(always)]
    fn values(self) -> [T; N] {
        self
    }
}

impl<T: Lane, const N: usize> Results<N> for Simd<T, N> {
    type Value = T;

    #[inline(always)]
    fn values(self) -> [T; N] {
        self.to_array()
    }
}

impl<M: MaskElement, const N: usize> Results<N> for Mask<M, N> {
    type Value = u8;

    #[inline(always)]
    fn values(self) -> [u8; N] {
        boolean(self).to_array()
    }

    #[inline(always)]
    fn join<S: Isa>(simd: S, next: &mut impl FnMut() -> Self) -> u8x32 {
        const {
            assert!(JOINED == 4 * LANES && JOINED == 2 * WIDE);
        }
        // `store_vectors` monomorphizes `O::join` even when `is_joined` is false (`N >= JOINED`).
        if const { N != LANES && N != WIDE } {
            unreachable!("Mask::join requires N in {{LANES, WIDE}}");
        }
        // SAFETY: `N` is 8 or 16, so both types hold `JOINED` mask lanes one after
        // another and every lane is a valid mask element.
        unsafe {
            let lanes: Simd<M, JOINED> = if const { N == LANES } {
                transmute_copy(&[
                    next().to_simd(),
                    next().to_simd(),
                    next().to_simd(),
                    next().to_simd(),
                ])
            } else {
                transmute_copy(&[next().to_simd(), next().to_simd()])
            };
            simd.booleans(Mask::from_simd_unchecked(lanes))
        }
    }
}

/// The mask of a formula that combines those of 64-bit lanes, as the masks of its
/// halves: a register of AVX2 has 4 such lanes, and the compiler narrows the masks of
/// two registers one by one before it combines them.
#[derive(Copy, Clone)]
pub struct Halves<M: MaskElement>([Mask<M, HALF>; 2]);

impl<M: MaskElement> Halves<M> {
    #[inline(always)]
    fn mask(self) -> Mask<M, LANES> {
        // SAFETY: both types are the lanes of a mask, one after the other.
        unsafe { transmute_copy(&self) }
    }
}

impl<M: MaskElement> Results<LANES> for Halves<M> {
    type Value = u8;

    #[inline(always)]
    fn values(self) -> [u8; LANES] {
        self.mask().values()
    }

    #[inline(always)]
    fn join<S: Isa>(simd: S, next: &mut impl FnMut() -> Self) -> u8x32 {
        let mut next_mask = #[inline(always)]
        || next().mask();
        Mask::join(simd, &mut next_mask)
    }
}

/// `f` of each half of `a`.
#[inline(always)]
pub fn halves1<A: Lane>(a: V<A>, f: impl Fn(Half<A>) -> Mask<A::Mask, HALF>) -> Halves<A::Mask> {
    let [low, high] = split(a);
    Halves([f(low), f(high)])
}

/// `f` of each half of `a` and `b`.
#[inline(always)]
pub fn halves2<A: Lane>(
    a: V<A>,
    b: V<A>,
    f: impl Fn(Half<A>, Half<A>) -> Mask<A::Mask, HALF>,
) -> Halves<A::Mask> {
    let ([low_a, high_a], [low_b, high_b]) = (split(a), split(b));
    Halves([f(low_a, low_b), f(high_a, high_b)])
}

const HALF: usize = LANES / 2;

pub type Half<T> = Simd<T, HALF>;

#[inline(always)]
fn split<T: Lane>(vector: V<T>) -> [Half<T>; 2] {
    let (halves, _) = vector.as_array().as_chunks::<HALF>();
    [Half::from_array(halves[0]), Half::from_array(halves[1])]
}

/// Whether the dense loop of a formula of operands `A` stores the vectors of [`JOINED`]
/// results `R` as one: when the results take a byte each, as those of a
/// comparison do. Eight of them leave most of a register empty, and a step of 32
/// rows takes about 30% fewer instructions per row. It spills where the operands
/// of a row take more than 16 bytes, and on SSE2, which orders values of 8 bytes in
/// many instructions.
const fn is_joined<S: Isa, A, R, const N: usize>() -> bool {
    N < JOINED
        && size_of::<R>() == 1
        && size_of::<A>() <= 16
        && (align_of::<A>() < 8 || S::HAS_I64_ORDER)
}

/// Writes the vectors that `next` returns to `out`, from the first on; `next`
/// computes them from operands `A`. A formula that is light, `IS_LIGHT`, writes
/// several at a step where that pays, see [`is_paired`] and [`is_joined`]; a
/// longer one would run out of registers. The loops count their steps: the
/// compiler unrolls none that runs to an end pointer, as that of an iterator does.
#[inline(always)]
pub fn store_vectors<S: Isa, A, O: Results<N>, const IS_LIGHT: bool, const N: usize>(
    simd: S,
    mut out: &mut [[O::Value; N]],
    mut next: impl FnMut() -> O,
) {
    if const { IS_LIGHT && is_joined::<S, A, O::Value, N>() } {
        let (steps, rest) = out.as_flattened_mut().as_chunks_mut::<JOINED>();
        for step in steps {
            let values = O::join(simd, &mut next);
            // SAFETY: a value takes a byte, so both types have 32 of them, of which
            // any are a value of either.
            unsafe { ptr::from_mut(step).cast::<u8x32>().write_unaligned(values) };
        }
        (out, _) = rest.as_chunks_mut();
    } else if const { IS_LIGHT && is_paired::<O::Value, N>() } {
        let (pairs, rest) = out.as_chunks_mut::<PAIR>();
        let mut at = 0;
        while at < pairs.len() {
            let [low, high] = &mut pairs[at];
            let (first, second) = (next().values(), next().values());
            *high = second;
            // no instruction, but the compiler keeps the order
            compiler_fence(Ordering::SeqCst);
            *low = first;
            at += 1;
        }
        out = rest;
    }
    let mut at = 0;
    while at < out.len() {
        out[at] = next().values();
        at += 1;
    }
}

/// As [`store_vectors`], writing into uninitialized vector slots without prior zeroing.
#[inline(always)]
pub fn store_vectors_uninit<S: Isa, A, O: Results<N>, const IS_LIGHT: bool, const N: usize>(
    simd: S,
    mut out: &mut [std::mem::MaybeUninit<[O::Value; N]>],
    mut next: impl FnMut() -> O,
) {
    if const { IS_LIGHT && is_joined::<S, A, O::Value, N>() } {
        let total = out.len() * N;
        let ptr = out.as_mut_ptr().cast::<O::Value>();
        let steps = total / JOINED;
        for step in 0..steps {
            let values = O::join(simd, &mut next);
            // SAFETY: a value takes a byte, so both types have 32 of them, and `step * JOINED +
            // JOINED <= out.len() * N`.
            unsafe {
                ptr.add(step * JOINED)
                    .cast::<u8x32>()
                    .write_unaligned(values)
            };
        }
        out = &mut out[steps * (JOINED / N)..];
    } else if const { IS_LIGHT && is_paired::<O::Value, N>() } {
        let (pairs, rest) = out.as_chunks_mut::<PAIR>();
        let mut at = 0;
        while at < pairs.len() {
            let [low, high] = &mut pairs[at];
            let (first, second) = (next().values(), next().values());
            high.write(second);
            // no instruction, but the compiler keeps the order
            compiler_fence(Ordering::SeqCst);
            low.write(first);
            at += 1;
        }
        out = rest;
    }
    let mut at = 0;
    while at < out.len() {
        out[at].write(next().values());
        at += 1;
    }
}

/// Reads the vectors of a column one after the other, without a test for the
/// last one: in a loop that takes several at a step, the compiler keeps the test
/// of a slice's iterator even where its result is known.
pub struct Cursor<'a, T>(*const T, PhantomData<&'a T>);

impl<'a, T: Copy> Cursor<'a, T> {
    #[inline(always)]
    pub fn new(vectors: &'a [T]) -> Self {
        Self(vectors.as_ptr(), PhantomData)
    }

    /// # Safety
    /// The vectors are more than the calls before this one.
    #[inline(always)]
    pub unsafe fn next(&mut self) -> T {
        // SAFETY: the pointer is at one of the vectors, so that the next address
        // is at most their end.
        unsafe {
            let vector = self.0.read();
            self.0 = self.0.add(1);
            vector
        }
    }
}

/// The first `tail.len()` lanes of a vector from `tail`, fewer than `N` values, and zeros.
#[inline(always)]
fn load_tail<T: Lane, const N: usize>(tail: &[T]) -> Simd<T, N> {
    Simd::load_or_default(tail)
}

/// Stores the first `tail.len()` values of `results` in `tail`.
#[inline(always)]
fn store_tail<O: Results<N, Value: Lane>, const N: usize>(results: O, tail: &mut [O::Value]) {
    Simd::from_array(results.values()).store_select(tail, Mask::splat(true))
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
    run_map1::<A, R, _, F, false>(cx, a, out, f)
}

/// As [`map1`], for a formula that takes a few vector instructions when
/// `IS_LIGHT`, see [`Kernel::work`](crate::kernel::expr::registry::Kernel::work).
#[inline(always)]
pub fn run_map1<A, R, O, F, const IS_LIGHT: bool>(
    cx: &Cx,
    a: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()>
where
    A: Lane,
    R: Lane,
    O: Results<LANES, Value = R>,
    F: Fn(V<A>) -> O + Copy,
{
    run_map1_n::<A, R, O, F, IS_LIGHT, LANES>(cx, a, out, f)
}

/// [`run_map1`] with an explicit lane count `N` (e.g. `16`/`32`/`64` for `i16`/`i8`).
#[inline(always)]
pub fn run_map1_n<A, R, O, F, const IS_LIGHT: bool, const N: usize>(
    cx: &Cx,
    a: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()>
where
    A: Lane,
    R: Lane,
    O: Results<N, Value = R>,
    F: Fn(Simd<A, N>) -> O + Copy,
{
    if a.is_scalar() {
        let val = a.first::<A>()?;
        let mut res = R::default();
        dispatch(
            cx.tier,
            Map1::<_, _, _, IS_LIGHT, N> { args: Map1Args::Scalar { val, out: &mut res }, f },
        );
        return out.set_scalar(res);
    }
    let xs = dense_values::<A>(cx, a)?;
    let ys = out.dense::<R>(cx.rows)?;
    dispatch(
        cx.tier,
        Map1::<_, _, _, IS_LIGHT, N> {
            args: Map1Args::Dense { xs, ys, sel: cx.sel, rows: cx.rows },
            f,
        },
    );
    Ok(())
}

/// [`run_map1`] of a light formula of [`WIDE`] rows at once, see [`map1_by_width`].
#[inline(always)]
pub fn run_wide1<A, R, O, F>(
    tier: Wide,
    cx: &Cx,
    a: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()>
where
    A: Lane,
    R: Lane,
    O: Results<WIDE, Value = R>,
    F: Fn(Simd<A, WIDE>) -> O + Copy,
{
    run_wide1_n::<A, R, O, F, WIDE>(tier, cx, a, out, f)
}

/// [`run_wide1`] with an explicit lane count `N` on 512-bit tiers.
#[inline(always)]
pub fn run_wide1_n<A, R, O, F, const N: usize>(
    tier: Wide,
    cx: &Cx,
    a: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()>
where
    A: Lane,
    R: Lane,
    O: Results<N, Value = R>,
    F: Fn(Simd<A, N>) -> O + Copy,
{
    if a.is_scalar() {
        let val = a.first::<A>()?;
        let mut res = R::default();
        tier.run(Map1::<_, _, _, true, N> { args: Map1Args::Scalar { val, out: &mut res }, f });
        return out.set_scalar(res);
    }
    let xs = dense_values::<A>(cx, a)?;
    let ys = out.dense::<R>(cx.rows)?;
    tier.run(Map1::<_, _, _, true, N> {
        args: Map1Args::Dense { xs, ys, sel: cx.sel, rows: cx.rows },
        f,
    });
    Ok(())
}

enum Map1Args<'a, A, R> {
    Scalar {
        val: A,
        out: &'a mut R,
    },
    Dense {
        xs: &'a [A],
        ys: &'a mut [R],
        sel: Sel<'a>,
        rows: usize,
    },
}

struct Map1<'a, A, R, F, const IS_LIGHT: bool, const N: usize> {
    args: Map1Args<'a, A, R>,
    f: F,
}

impl<A, R, O, F, const IS_LIGHT: bool, const N: usize> SimdTask for Map1<'_, A, R, F, IS_LIGHT, N>
where
    A: Lane,
    R: Lane,
    O: Results<N, Value = R>,
    F: Fn(Simd<A, N>) -> O + Copy,
{
    type Output = ();

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) {
        let Self { args, f } = self;
        match args {
            Map1Args::Scalar { val, out } => {
                *out = f(splat(val)).values()[0];
            }
            Map1Args::Dense { xs, ys, sel, rows } => {
                if let Some(selected) = sparse(sel, rows) {
                    for chunk in selected.chunks(N) {
                        let (rows, enable) = lanes(chunk);
                        let values = f(gather(xs, rows, enable)).values();
                        scatter(Simd::from_array(values), ys, rows, enable);
                    }
                    return;
                }
                map_dense::<S, _, _, IS_LIGHT, N>(simd, xs, ys, f);
            }
        }
    }
}

/// Applies `f` to every value of `xs`, into `ys` of the same length; the
/// caller runs it inside the tier `S`.
#[inline(always)]
fn map_dense<S, A, O, const IS_LIGHT: bool, const N: usize>(
    simd: S,
    xs: &[A],
    ys: &mut [O::Value],
    f: impl Fn(Simd<A, N>) -> O + Copy,
) where
    S: Isa,
    A: Lane,
    O: Results<N, Value: Lane>,
{
    let (xs, x_tail) = xs.as_chunks::<N>();
    let (ys, y_tail) = ys.as_chunks_mut::<N>();
    // both have a value for each row
    assert_eq!(xs.len(), ys.len());
    let mut xs = Cursor::new(xs);
    store_vectors::<S, A, _, IS_LIGHT, N>(
        simd,
        ys,
        #[inline(always)]
        move || {
            // SAFETY: `ys` has no more vectors.
            let x = unsafe { xs.next() };
            f(Simd::from_array(x))
        },
    );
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
    run_map2::<A, B, R, _, F, false>(cx, a, b, out, f)
}

/// As [`map2`], for a formula that is light when `IS_LIGHT`, see [`run_map1`].
#[inline(always)]
pub fn run_map2<A, B, R, O, F, const IS_LIGHT: bool>(
    cx: &Cx,
    a: &Vector,
    b: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()>
where
    A: Lane,
    B: Lane,
    R: Lane,
    O: Results<LANES, Value = R>,
    F: Fn(V<A>, V<B>) -> O + Copy,
{
    dispatch(
        cx.tier,
        Map2::<_, _, _, _, IS_LIGHT, LANES> { cx, a, b, out, f, types: PhantomData },
    )
}

/// [`run_wide1`] of a formula of two operands.
#[inline(always)]
pub fn run_wide2<A, B, R, O, F>(
    tier: Wide,
    cx: &Cx,
    a: &Vector,
    b: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()>
where
    A: Lane,
    B: Lane,
    R: Lane,
    O: Results<WIDE, Value = R>,
    F: Fn(Simd<A, WIDE>, Simd<B, WIDE>) -> O + Copy,
{
    tier.run(Map2::<_, _, _, _, true, WIDE> { cx, a, b, out, f, types: PhantomData })
}

struct Map2<'a, 'c, A, B, R, F, const IS_LIGHT: bool, const N: usize> {
    cx: &'a Cx<'c>,
    a: &'a Vector,
    b: &'a Vector,
    out: &'a mut Vector,
    f: F,
    types: PhantomData<(A, B, R)>,
}

impl<A, B, R, O, F, const IS_LIGHT: bool, const N: usize> SimdTask
    for Map2<'_, '_, A, B, R, F, IS_LIGHT, N>
where
    A: Lane,
    B: Lane,
    R: Lane,
    O: Results<N, Value = R>,
    F: Fn(Simd<A, N>, Simd<B, N>) -> O + Copy,
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> KernelResult<()> {
        let Self { cx, a, b, out, f, .. } = self;
        run_map2_inner::<S, A, B, PlainBinary<F, O>, IS_LIGHT, N>(
            simd,
            cx,
            a,
            b,
            out,
            PlainBinary(f, PhantomData),
        )
    }
}

struct PlainBinary<F, O>(F, PhantomData<O>);

impl<F: Copy, O> Copy for PlainBinary<F, O> {}

impl<F: Copy, O> Clone for PlainBinary<F, O> {
    #[inline(always)]
    fn clone(&self) -> Self {
        *self
    }
}

impl<
        A: Lane,
        B: Lane,
        O: Results<N, Value: Lane>,
        F: Fn(Simd<A, N>, Simd<B, N>) -> O + Copy,
        const N: usize,
    > BinarySimd<A, B, N> for PlainBinary<F, O>
{
    type Output = O;

    #[inline(always)]
    fn apply<S: Isa>(self, _simd: S, a: Simd<A, N>, b: Simd<B, N>) -> O {
        (self.0)(a, b)
    }
}

#[inline(always)]
fn run_map2_inner<S, A, B, Op, const IS_LIGHT: bool, const N: usize>(
    simd: S,
    cx: &Cx,
    a: &Vector,
    b: &Vector,
    out: &mut Vector,
    op: Op,
) -> KernelResult<()>
where
    S: Isa,
    A: Lane,
    B: Lane,
    Op: BinarySimd<A, B, N>,
{
    let (x, y) = (Operand::<A, N>::of(cx, a)?, Operand::<B, N>::of(cx, b)?);
    if let (Operand::Scalar(x), Operand::Scalar(y)) = (x, y) {
        return out.set_scalar(op.apply(simd, x, y).values()[0]);
    }
    let zs = out.dense::<<Op::Output as Results<N>>::Value>(cx.rows)?;
    if let Some(selected) = sparse(cx.sel, cx.rows) {
        for chunk in selected.chunks(N) {
            let (rows, enable) = lanes(chunk);
            let values = op
                .apply(simd, x.gather(rows, enable), y.gather(rows, enable))
                .values();
            scatter(Simd::from_array(values), zs, rows, enable);
        }
        return Ok(());
    }
    // one loop of its own for each shape of the operands
    match (x, y) {
        (Operand::Dense(xs), Operand::Scalar(y)) => map_dense::<S, _, _, IS_LIGHT, N>(
            simd,
            xs,
            zs,
            #[inline(always)]
            move |x: Simd<A, N>| op.apply(simd, x, y),
        ),
        (Operand::Scalar(x), Operand::Dense(ys)) => map_dense::<S, _, _, IS_LIGHT, N>(
            simd,
            ys,
            zs,
            #[inline(always)]
            move |y: Simd<B, N>| op.apply(simd, x, y),
        ),
        (Operand::Dense(xs), Operand::Dense(ys)) => {
            let (xs, x_tail) = xs.as_chunks::<N>();
            let (ys, y_tail) = ys.as_chunks::<N>();
            let (zs, z_tail) = zs.as_chunks_mut::<N>();
            // all of them have a value for each row
            assert!(xs.len() == zs.len() && ys.len() == zs.len());
            let (mut xs, mut ys) = (Cursor::new(xs), Cursor::new(ys));
            store_vectors::<S, (A, B), _, IS_LIGHT, N>(
                simd,
                zs,
                #[inline(always)]
                move || {
                    // SAFETY: `zs` has no more vectors than each of them.
                    let (x, y) = unsafe { (xs.next(), ys.next()) };
                    op.apply(simd, Simd::from_array(x), Simd::from_array(y))
                },
            );
            if !x_tail.is_empty() {
                store_tail(op.apply(simd, load_tail(x_tail), load_tail(y_tail)), z_tail);
            }
        }
        (Operand::Scalar(_), Operand::Scalar(_)) => {}
    }
    Ok(())
}

/// A binary vector formula that inspects the active SIMD tier directly.
pub trait BinarySimd<A: Lane, B: Lane, const N: usize = LANES>: Copy {
    type Output: Results<N, Value: Lane>;

    fn apply<S: Isa>(self, simd: S, a: Simd<A, N>, b: Simd<B, N>) -> Self::Output;
}

/// [`run_map2`] for a [`BinarySimd`] formula.
#[inline(always)]
pub fn run_map2_simd<A, B, Op, const IS_LIGHT: bool>(
    cx: &Cx,
    a: &Vector,
    b: &Vector,
    out: &mut Vector,
    op: Op,
) -> KernelResult<()>
where
    A: Lane,
    B: Lane,
    Op: BinarySimd<A, B, LANES>,
{
    dispatch(
        cx.tier,
        Map2Simd::<_, _, _, IS_LIGHT> { cx, a, b, out, op, types: PhantomData },
    )
}

struct Map2Simd<'a, 'c, A, B, Op, const IS_LIGHT: bool> {
    cx: &'a Cx<'c>,
    a: &'a Vector,
    b: &'a Vector,
    out: &'a mut Vector,
    op: Op,
    types: PhantomData<(A, B)>,
}

impl<A, B, Op, const IS_LIGHT: bool> SimdTask for Map2Simd<'_, '_, A, B, Op, IS_LIGHT>
where
    A: Lane,
    B: Lane,
    Op: BinarySimd<A, B, LANES>,
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> KernelResult<()> {
        let Self { cx, a, b, out, op, .. } = self;
        run_map2_inner::<S, A, B, Op, IS_LIGHT, LANES>(simd, cx, a, b, out, op)
    }
}

/// Computes `f` of the byte of each row, letting LLVM vectorize at full register width
/// (32 bytes on AVX2, 64 bytes on AVX-512, 16 bytes on NEON/SSE2).
#[inline(always)]
pub fn map_bytes1<F: Fn(u8) -> u8 + Copy>(
    tier: Tier,
    rows: usize,
    a: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()> {
    dispatch(tier, MapBytes1 { rows, a, out, f })
}

struct MapBytes1<'a, F> {
    rows: usize,
    a: &'a Vector,
    out: &'a mut Vector,
    f: F,
}

impl<F: Fn(u8) -> u8 + Copy> SimdTask for MapBytes1<'_, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { rows, a, out, f } = self;
        match a.per_row::<u8>(rows)? {
            PerRow::Shared(a) => out.set_scalar(f(a)),
            PerRow::Each(a) => {
                for (slot, &a) in out.dense::<u8>(rows)?.iter_mut().zip(a) {
                    *slot = f(a);
                }
                Ok(())
            }
        }
    }
}

/// Computes `f` of the bytes of each row, which the compiler turns into vectors of
/// as many rows as a register has bytes: a vector of [`LANES`] fills an eighth of
/// one.
#[inline(always)]
pub fn map_bytes<F: Fn(u8, u8) -> u8 + Copy>(
    tier: Tier,
    rows: usize,
    [a, b]: [&Vector; 2],
    out: &mut Vector,
    f: F,
) -> KernelResult<()> {
    dispatch(tier, MapBytes { rows, a, b, out, f })
}

struct MapBytes<'a, F> {
    rows: usize,
    a: &'a Vector,
    b: &'a Vector,
    out: &'a mut Vector,
    f: F,
}

impl<F: Fn(u8, u8) -> u8 + Copy> SimdTask for MapBytes<'_, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { rows, a, b, out, f } = self;
        let (a, b) = (a.per_row::<u8>(rows)?, b.per_row::<u8>(rows)?);
        if let (PerRow::Shared(a), PerRow::Shared(b)) = (a, b) {
            return out.set_scalar(f(a, b));
        }
        let slots = out.dense::<u8>(rows)?.iter_mut();
        match (a, b) {
            (PerRow::Each(a), PerRow::Each(b)) => {
                for ((slot, &a), &b) in slots.zip(a).zip(b) {
                    *slot = f(a, b);
                }
            }
            (PerRow::Each(a), PerRow::Shared(b)) => {
                for (slot, &a) in slots.zip(a) {
                    *slot = f(a, b);
                }
            }
            (PerRow::Shared(a), PerRow::Each(b)) => {
                for (slot, &b) in slots.zip(b) {
                    *slot = f(a, b);
                }
            }
            (PerRow::Shared(_), PerRow::Shared(_)) => {}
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
            for index in 0..sel.len() {
                failures.fail(sel.row(index), failure)?;
            }
            return Ok(());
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
                        fail_lanes(
                            failures,
                            x,
                            !ok & ALL_LANES,
                            FailRows::Contiguous(chunk * LANES),
                            error,
                        )?;
                    }
                }
                if !x_tail.is_empty() {
                    let x = load_tail(x_tail);
                    let (values, ok) = f(x);
                    store_tail(values, y_tail);
                    let valid = ALL_LANES >> (LANES - x_tail.len());
                    if ok & valid != valid {
                        fail_lanes(
                            failures,
                            &x.to_array(),
                            !ok & valid,
                            FailRows::Contiguous(xs.len() - x_tail.len()),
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
                            FailRows::Selected(chunk),
                            error,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Which row each lane of a failing vector belongs to, passed to [`fail_lanes`] without
/// capturing the active `Simd` tier in a closure type.
enum FailRows<'a> {
    Contiguous(usize),
    Selected(&'a [u32]),
}

/// Records the failure of the row of each lane of `bad` that has not failed
/// yet.
#[cold]
#[inline(never)]
fn fail_lanes<A: Lane>(
    failures: &mut Failures,
    x: &[A; LANES],
    mut bad: u64,
    rows: FailRows<'_>,
    error: impl Fn(A) -> RowError,
) -> KernelResult<()> {
    while bad != 0 {
        let lane = bad.trailing_zeros() as usize;
        bad &= bad - 1;
        let value = x
            .get(lane)
            .copied()
            .ok_or_else(|| KernelError::invalid("no lane"))?;
        let row = match rows {
            FailRows::Contiguous(base) => base + lane,
            FailRows::Selected(chunk) => chunk.get(lane).map_or(usize::MAX, |&row| row as usize),
        };
        failures.fail(row, error(value))?;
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

/// [`run_map1`] of a light formula of values of at most 4 bytes: on vectors of [`WIDE`] lanes
/// where a register has 512 bits, which [`LANES`] of them fill to a half, and else of
/// [`LANES`]. The formula compiles for both.
macro_rules! map1_by_width {
    ($a:ty => $r:ty, $cx:expr, $x:expr, $out:expr, |$value:ident| $body:expr) => {{
        use $crate::kernel::expr::ops::kernels::{run_map1, run_wide1};
        let (cx, a, out) = ($cx, $x, $out);
        match cx.tier.wide() {
            Some(tier) => run_wide1::<$a, $r, _, _>(
                tier,
                cx,
                a,
                out,
                #[inline(always)]
                move |$value| $body,
            ),
            None => run_map1::<$a, $r, _, _, true>(
                cx,
                a,
                out,
                #[inline(always)]
                move |$value| $body,
            ),
        }
    }};
}

/// [`run_map1_n`] of a light formula of 2-byte values: 32 lanes on 512-bit tiers (AVX-512),
/// 16 lanes on 128/256-bit tiers (NEON / AVX2).
macro_rules! map1_short {
    ($a:ty => $r:ty, $cx:expr, $x:expr, $out:expr, |$value:ident| $body:expr) => {{
        use $crate::kernel::expr::ops::kernels::{run_map1_n, run_wide1_n};
        let (cx, a, out) = ($cx, $x, $out);
        match cx.tier.wide() {
            Some(tier) => run_wide1_n::<$a, $r, _, _, 32>(
                tier,
                cx,
                a,
                out,
                #[inline(always)]
                move |$value| $body,
            ),
            None => run_map1_n::<$a, $r, _, _, true, 16>(
                cx,
                a,
                out,
                #[inline(always)]
                move |$value| $body,
            ),
        }
    }};
}

/// [`run_map1_n`] of a light formula of 1-byte values: 64 lanes on 512-bit tiers (AVX-512),
/// 32 lanes on 128/256-bit tiers (NEON / AVX2).
macro_rules! map1_byte {
    ($a:ty => $r:ty, $cx:expr, $x:expr, $out:expr, |$value:ident| $body:expr) => {{
        use $crate::kernel::expr::ops::kernels::{run_map1_n, run_wide1_n};
        let (cx, a, out) = ($cx, $x, $out);
        match cx.tier.wide() {
            Some(tier) => run_wide1_n::<$a, $r, _, _, 64>(
                tier,
                cx,
                a,
                out,
                #[inline(always)]
                move |$value| $body,
            ),
            None => run_map1_n::<$a, $r, _, _, true, 32>(
                cx,
                a,
                out,
                #[inline(always)]
                move |$value| $body,
            ),
        }
    }};
}

/// [`map1_by_width`] of a formula of two operands.
macro_rules! map2_by_width {
    ($a:ty, $b:ty => $r:ty, $cx:expr, $x:expr, $y:expr, $out:expr, |$left:ident, $right:ident| $body:expr) => {{
        use $crate::kernel::expr::ops::kernels::{run_map2, run_wide2};
        let (cx, a, b, out) = ($cx, $x, $y, $out);
        match cx.tier.wide() {
            Some(tier) => run_wide2::<$a, $b, $r, _, _>(
                tier,
                cx,
                a,
                b,
                out,
                #[inline(always)]
                move |$left, $right| $body,
            ),
            None => run_map2::<$a, $b, $r, _, _, true>(
                cx,
                a,
                b,
                out,
                #[inline(always)]
                move |$left, $right| $body,
            ),
        }
    }};
}

/// Declares a [`Kernel`](crate::kernel::expr::registry::Kernel) of one
/// operand that cannot fail, whose formula maps a vector of [`LANES`]
/// operands, `$x: V<$a>`, to their [`Results`]. `slow` before the name
/// marks a formula that takes more than a few vector instructions, see
/// [`Kernel::work`](crate::kernel::expr::registry::Kernel::work), and `narrow` a light one
/// of values of at most 4 bytes, see [`map1_by_width`].
macro_rules! kernel1 {
    (bytes $name:ident: |$x:ident| $body:expr) => {
        pub const $name: $crate::kernel::expr::registry::Kernel =
            $crate::kernel::expr::registry::Kernel {
                can_fail: false,
                work: 1,
                role: $crate::kernel::expr::registry::Role::Any,
                takes_compact: false,
                run: |cx, args, out| {
                    $crate::kernel::expr::ops::kernels::map_bytes1(
                        cx.tier,
                        cx.rows,
                        args.get(0)?,
                        out,
                        #[inline(always)]
                        |$x| $body,
                    )
                },
            };
    };
    ($name:ident: $($formula:tt)*) => {
        $crate::kernel::expr::ops::kernels::kernel1!(@declare true, $name: $($formula)*);
    };
    (slow $name:ident: $($formula:tt)*) => {
        $crate::kernel::expr::ops::kernels::kernel1!(@declare false, $name: $($formula)*);
    };
    (narrow $name:ident: $a:ty => $r:ty, |$x:ident| $body:expr) => {
        pub const $name: $crate::kernel::expr::registry::Kernel =
            $crate::kernel::expr::registry::Kernel {
                can_fail: false,
                work: 1,
                role: $crate::kernel::expr::registry::Role::Any,
                takes_compact: false,
                run: |cx, args, out| {
                    $crate::kernel::expr::ops::kernels::map1_by_width!(
                        $a => $r, cx, args.get(0)?, out, |$x| $body
                    )
                },
            };
    };
    (short $name:ident: $a:ty => $r:ty, |$x:ident| $body:expr) => {
        pub const $name: $crate::kernel::expr::registry::Kernel =
            $crate::kernel::expr::registry::Kernel {
                can_fail: false,
                work: 1,
                role: $crate::kernel::expr::registry::Role::Any,
                takes_compact: false,
                run: |cx, args, out| {
                    $crate::kernel::expr::ops::kernels::map1_short!(
                        $a => $r, cx, args.get(0)?, out, |$x| $body
                    )
                },
            };
    };
    (byte $name:ident: $a:ty => $r:ty, |$x:ident| $body:expr) => {
        pub const $name: $crate::kernel::expr::registry::Kernel =
            $crate::kernel::expr::registry::Kernel {
                can_fail: false,
                work: 1,
                role: $crate::kernel::expr::registry::Role::Any,
                takes_compact: false,
                run: |cx, args, out| {
                    $crate::kernel::expr::ops::kernels::map1_byte!(
                        $a => $r, cx, args.get(0)?, out, |$x| $body
                    )
                },
            };
    };
    (@declare $is_light:literal, $name:ident: $a:ty => $r:ty, |$x:ident| $body:expr) => {
        pub const $name: $crate::kernel::expr::registry::Kernel =
            $crate::kernel::expr::registry::Kernel {
                can_fail: false,
                work: if $is_light { 1 } else { $crate::kernel::expr::program::HEAVY },
                role: $crate::kernel::expr::registry::Role::Any,
                takes_compact: false,
                run: |cx, args, out| {
                    $crate::kernel::expr::ops::kernels::run_map1::<$a, $r, _, _, $is_light>(
                        cx,
                        args.get(0)?,
                        out,
                        #[inline(always)]
                        |$x| $body,
                    )
                },
            };
    };
}

/// Declares a [`Kernel`](crate::kernel::expr::registry::Kernel) of two
/// operands that cannot fail, whose formula maps vectors of [`LANES`]
/// operands, `$x: V<$a>` and `$y: V<$b>`, to their [`Results`]. `slow`
/// and `narrow` mark it as in [`kernel1`].
///
/// `bytes` declares a kernel of operands and results of a byte each, whose
/// formula computes one row, see [`map_bytes`], and `halves` one whose formula
/// combines masks of two operands of 64 bits, see [`Halves`].
macro_rules! kernel2 {
    (halves $name:ident: $a:ty, |$x:ident, $y:ident| $body:expr) => {
        $crate::kernel::expr::ops::kernels::kernel2!(
            $name: $a, $a => u8, |$x, $y| $crate::kernel::expr::ops::kernels::halves2(
                $x,
                $y,
                #[inline(always)]
                |$x, $y| $body,
            )
        );
    };
    (bytes $name:ident: |$x:ident, $y:ident| $body:expr) => {
        pub const $name: $crate::kernel::expr::registry::Kernel =
            $crate::kernel::expr::registry::Kernel {
                can_fail: false,
                work: 1,
                role: $crate::kernel::expr::registry::Role::Any,
                takes_compact: false,
                run: |cx, args, out| {
                    $crate::kernel::expr::ops::kernels::map_bytes(
                        cx.tier,
                        cx.rows,
                        [args.get(0)?, args.get(1)?],
                        out,
                        |$x, $y| $body,
                    )
                },
            };
    };
    ($name:ident: $($formula:tt)*) => {
        $crate::kernel::expr::ops::kernels::kernel2!(@declare true, $name: $($formula)*);
    };
    (slow $name:ident: $($formula:tt)*) => {
        $crate::kernel::expr::ops::kernels::kernel2!(@declare false, $name: $($formula)*);
    };
    (narrow $name:ident: $a:ty, $b:ty => $r:ty, |$x:ident, $y:ident| $body:expr) => {
        pub const $name: $crate::kernel::expr::registry::Kernel =
            $crate::kernel::expr::registry::Kernel {
                can_fail: false,
                work: 1,
                role: $crate::kernel::expr::registry::Role::Any,
                takes_compact: false,
                run: |cx, args, out| {
                    $crate::kernel::expr::ops::kernels::map2_by_width!(
                        $a, $b => $r, cx, args.get(0)?, args.get(1)?, out, |$x, $y| $body
                    )
                },
            };
    };
    (@declare $is_light:literal, $name:ident: $a:ty, $b:ty => $r:ty, |$x:ident, $y:ident| $body:expr) => {
        pub const $name: $crate::kernel::expr::registry::Kernel =
            $crate::kernel::expr::registry::Kernel {
                can_fail: false,
                work: if $is_light { 1 } else { $crate::kernel::expr::program::HEAVY },
                role: $crate::kernel::expr::registry::Role::Any,
                takes_compact: false,
                run: |cx, args, out| {
                    $crate::kernel::expr::ops::kernels::run_map2::<$a, $b, $r, _, _, $is_light>(
                        cx,
                        args.get(0)?,
                        args.get(1)?,
                        out,
                        #[inline(always)]
                        |$x, $y| $body,
                    )
                },
            };
    };
}

pub(crate) use {kernel1, kernel2, map1_by_width, map1_byte, map1_short, map2_by_width};
