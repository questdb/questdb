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

//! The loops of formulas over any number of operands of one type, whose
//! values may be wider than a lane.
//!
//! As in [`kernels`](crate::kernel::expr::ops::kernels), a formula computes
//! [`LANES`] rows at once. A value of 16 or 32 bytes reaches it as vectors of
//! its words: word 0 of every row, word 1 of every row, and so on, so that
//! UUID, LONG128 and LONG256 compute with the vector code of a LONG.
//!
//! [`map`] applies a formula that cannot fail, [`try_map`] one that can, and
//! [`run`] one that leaves some rows to scalar code.

use std::simd::cmp::SimdPartialEq;
use std::simd::{simd_swizzle, Mask, MaskElement, Select};

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{Failures, RowError};
use crate::kernel::expr::ops::kernels::{gather, lanes, sparse, splat, Lane, ALL_LANES, LANES, V};
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::types::nulls;
use crate::kernel::expr::vector::{PerRow, Sel, Value, Vector};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};

/// A fixed-width value of any width, as a formula sees [`LANES`] of them.
pub trait Cell: Value {
    type Lanes: Copy + Default;

    fn load(values: &[Self; LANES]) -> Self::Lanes;
    fn store(lanes: Self::Lanes) -> [Self; LANES];
    /// The values of `values` at `rows`, at most [`LANES`] of them, and zeros
    /// in the other lanes; a row outside `values` reads zero.
    #[inline(always)]
    fn pick(values: &[Self], rows: &[u32]) -> Self::Lanes {
        let mut picked = [Self::default(); LANES];
        for (slot, &row) in picked.iter_mut().zip(rows) {
            *slot = values.get(row as usize).copied().unwrap_or_default();
        }
        Self::load(&picked)
    }

    /// The values of `a` in the lanes of `mask`, of `b` in the others.
    fn select<M: MaskElement>(mask: Mask<M, LANES>, a: Self::Lanes, b: Self::Lanes) -> Self::Lanes;
}

impl<T: Lane> Cell for T
where
    V<T>: Default,
{
    type Lanes = V<T>;

    #[inline(always)]
    fn load(values: &[T; LANES]) -> V<T> {
        V::from_array(*values)
    }

    #[inline(always)]
    fn store(lanes: V<T>) -> [T; LANES] {
        lanes.to_array()
    }

    #[inline(always)]
    fn pick(values: &[T], rows: &[u32]) -> V<T> {
        let (rows, enable) = lanes(rows);
        gather(values, rows, enable)
    }

    #[inline(always)]
    fn select<M: MaskElement>(mask: Mask<M, LANES>, a: V<T>, b: V<T>) -> V<T> {
        mask.cast::<T::Mask>().select(a, b)
    }
}

/// The words of [`LANES`] values of `N` words: a UUID or a LONG128, the low
/// word first, or a LONG256, the lowest word first.
pub type Words<const N: usize> = [V<u64>; N];

impl Cell for [u64; 2] {
    type Lanes = Words<2>;

    #[inline(always)]
    fn load(values: &[Self; LANES]) -> Words<2> {
        let (a, b) = values.as_flattened().split_at(LANES);
        let (a, b) = (V::from_slice(a), V::from_slice(b));
        [
            simd_swizzle!(a, b, [0, 2, 4, 6, 8, 10, 12, 14]),
            simd_swizzle!(a, b, [1, 3, 5, 7, 9, 11, 13, 15]),
        ]
    }

    #[inline(always)]
    fn store([lo, hi]: Words<2>) -> [Self; LANES] {
        let mut out = [[0; 2]; LANES];
        let (a, b) = out.as_flattened_mut().split_at_mut(LANES);
        simd_swizzle!(lo, hi, [0, 8, 1, 9, 2, 10, 3, 11]).copy_to_slice(a);
        simd_swizzle!(lo, hi, [4, 12, 5, 13, 6, 14, 7, 15]).copy_to_slice(b);
        out
    }

    #[inline(always)]
    fn select<M: MaskElement>(mask: Mask<M, LANES>, a: Words<2>, b: Words<2>) -> Words<2> {
        select_words(mask, a, b)
    }
}

impl Cell for [u64; 4] {
    type Lanes = Words<4>;

    #[inline(always)]
    fn load(values: &[Self; LANES]) -> Words<4> {
        let (front, back) = values.as_flattened().split_at(2 * LANES);
        let half = #[inline(always)]
        |rows: &[u64]| {
            let (a, b) = rows.split_at(LANES);
            let (a, b): (V<u64>, V<u64>) = (V::from_slice(a), V::from_slice(b));
            (
                simd_swizzle!(a, b, [0, 4, 8, 12, 1, 5, 9, 13]),
                simd_swizzle!(a, b, [2, 6, 10, 14, 3, 7, 11, 15]),
            )
        };
        let ((a01, a23), (b01, b23)) = (half(front), half(back));
        [
            simd_swizzle!(a01, b01, [0, 1, 2, 3, 8, 9, 10, 11]),
            simd_swizzle!(a01, b01, [4, 5, 6, 7, 12, 13, 14, 15]),
            simd_swizzle!(a23, b23, [0, 1, 2, 3, 8, 9, 10, 11]),
            simd_swizzle!(a23, b23, [4, 5, 6, 7, 12, 13, 14, 15]),
        ]
    }

    #[inline(always)]
    fn store([w0, w1, w2, w3]: Words<4>) -> [Self; LANES] {
        let mut out = [[0; 4]; LANES];
        let (front, back) = out.as_flattened_mut().split_at_mut(2 * LANES);
        let half = #[inline(always)]
        |rows: &mut [u64], w01: V<u64>, w23: V<u64>| {
            let (a, b) = rows.split_at_mut(LANES);
            simd_swizzle!(w01, w23, [0, 4, 8, 12, 1, 5, 9, 13]).copy_to_slice(a);
            simd_swizzle!(w01, w23, [2, 6, 10, 14, 3, 7, 11, 15]).copy_to_slice(b);
        };
        half(
            front,
            simd_swizzle!(w0, w1, [0, 1, 2, 3, 8, 9, 10, 11]),
            simd_swizzle!(w2, w3, [0, 1, 2, 3, 8, 9, 10, 11]),
        );
        half(
            back,
            simd_swizzle!(w0, w1, [4, 5, 6, 7, 12, 13, 14, 15]),
            simd_swizzle!(w2, w3, [4, 5, 6, 7, 12, 13, 14, 15]),
        );
        out
    }

    #[inline(always)]
    fn select<M: MaskElement>(mask: Mask<M, LANES>, a: Words<4>, b: Words<4>) -> Words<4> {
        select_words(mask, a, b)
    }
}

#[inline(always)]
fn select_words<M: MaskElement, const N: usize>(
    mask: Mask<M, LANES>,
    a: Words<N>,
    b: Words<N>,
) -> Words<N> {
    let mask = mask.cast::<i64>();
    let mut words = b;
    each_word::<N>(
        #[inline(always)]
        |word| words[word] = mask.select(a[word], b[word]),
    );
    words
}

/// Calls `f` with the index of each word of a value, from the last one down. A
/// loop over vectors, which the compiler takes for a large one and leaves as it
/// is, would keep the words in memory and expand a mask once for each.
#[inline(always)]
pub fn each_word<const N: usize>(mut f: impl FnMut(usize)) {
    const { assert!(N == 2 || N == 4) };
    if N == 4 {
        f(3);
        f(2);
    }
    f(1);
    f(0);
}

/// The lanes of a mask over 64-bit words.
pub type Lanes64 = std::simd::Mask<i64, LANES>;

/// The lanes whose values are NULL: every word of a UUID, a LONG128 or a
/// LONG256 is the LONG NULL.
#[inline(always)]
pub fn is_null<const N: usize>(words: Words<N>) -> Lanes64 {
    equal(words, [splat(nulls::LONG as u64); N])
}

/// The lanes whose words are equal.
#[inline(always)]
pub fn equal<const N: usize>(a: Words<N>, b: Words<N>) -> Lanes64 {
    let mut differences = splat(0);
    each_word::<N>(
        #[inline(always)]
        |word| differences |= a[word] ^ b[word],
    );
    differences.simd_eq(splat(0))
}

/// An operand as the loops read it, [`LANES`] values at once.
pub trait Source: Copy {
    type Lanes: Copy;

    fn zeros() -> Self::Lanes;
    /// Whether every row shares one value.
    fn is_shared(&self) -> bool;
    /// The values of the rows from `block * LANES`; the lanes past the last
    /// row hold zeros.
    fn block(&self, block: usize) -> Self::Lanes;
    /// [`Self::block`] in a loop, which would check the rows of every operand at
    /// every step, in more instructions than most formulas take.
    ///
    /// # Safety
    /// The operand has [`LANES`] rows from `block * LANES`, or one value for all.
    unsafe fn whole_block(&self, block: usize) -> Self::Lanes;
    /// The values of at most [`LANES`] `rows`.
    fn pick(&self, rows: &[u32]) -> Self::Lanes;
}

/// An operand of a formula: one value every row shares, or one per row.
#[derive(Copy, Clone)]
pub enum Operand<'a, A: Cell> {
    Shared(A, A::Lanes),
    Each(&'a [A]),
}

impl<'a, A: Cell> Operand<'a, A> {
    /// The operand `vector` of a batch of `rows` rows.
    #[inline(always)]
    pub fn of(vector: &'a Vector, rows: usize) -> KernelResult<Self> {
        Ok(match vector.per_row::<A>(rows)? {
            PerRow::Shared(value) => Self::shared(value),
            PerRow::Each(values) => Self::Each(values),
        })
    }

    /// The operand that holds `value` at every row.
    #[inline(always)]
    pub fn shared(value: A) -> Self {
        Self::Shared(value, A::load(&[value; LANES]))
    }

    fn at(&self, row: usize) -> A {
        match self {
            Self::Shared(value, _) => *value,
            Self::Each(values) => values.get(row).copied().unwrap_or_default(),
        }
    }
}

impl<A: Cell> Source for Operand<'_, A> {
    type Lanes = A::Lanes;

    #[inline(always)]
    fn zeros() -> A::Lanes {
        A::Lanes::default()
    }

    fn is_shared(&self) -> bool {
        matches!(self, Self::Shared(..))
    }

    #[inline(always)]
    fn block(&self, block: usize) -> A::Lanes {
        match self {
            Self::Shared(_, lanes) => *lanes,
            Self::Each(values) => {
                let (blocks, tail) = values.as_chunks::<LANES>();
                match blocks.get(block) {
                    Some(values) => A::load(values),
                    None => A::load(&padded(tail)),
                }
            }
        }
    }

    #[inline(always)]
    unsafe fn whole_block(&self, block: usize) -> A::Lanes {
        match self {
            Self::Shared(_, lanes) => *lanes,
            // SAFETY: the caller guarantees that the values have the block.
            Self::Each(values) => unsafe {
                A::load(values.as_chunks::<LANES>().0.get_unchecked(block))
            },
        }
    }

    #[inline(always)]
    fn pick(&self, rows: &[u32]) -> A::Lanes {
        match self {
            Self::Shared(_, lanes) => *lanes,
            Self::Each(values) => A::pick(values, rows),
        }
    }
}

/// The values of fewer than [`LANES`] rows, and zeros.
#[inline(always)]
pub fn padded<A: Cell>(tail: &[A]) -> [A; LANES] {
    let mut out = [A::default(); LANES];
    for (slot, value) in out.iter_mut().zip(tail) {
        *slot = *value;
    }
    out
}

/// Applies `f`, which cannot fail, to the operands of each selected row: of
/// every row of the batch, densely, unless the selection is sparse.
#[inline(always)]
pub fn map<A: Cell, R: Cell, const N: usize>(
    cx: &mut Cx,
    args: [&Vector; N],
    out: &mut Vector,
    f: impl Fn([A::Lanes; N]) -> R::Lanes + Copy,
) -> KernelResult<()> {
    let operands = operands::<A, N>(cx, args)?;
    map_operands::<_, R, N>(cx, operands, out, f)
}

/// [`map`] over operands that need not be of one type.
#[inline(always)]
pub fn map_operands<O: Source, R: Cell, const N: usize>(
    cx: &mut Cx,
    operands: [O; N],
    out: &mut Vector,
    f: impl Fn([O::Lanes; N]) -> R::Lanes + Copy,
) -> KernelResult<()> {
    let sel = match sparse(cx.sel, cx.rows) {
        Some(selected) => Sel::Rows(selected),
        None => Sel::All(cx.rows),
    };
    run_selected::<_, R, N>(
        cx,
        operands,
        out,
        sel,
        #[inline(always)]
        |values| (f(values), ALL_LANES),
        // no row: `f` computes every lane
        |_| Ok(R::default()),
    )
}

/// Applies `f`, which can fail, to the operands of each selected row, and
/// records the failure of each selected row that has not failed yet. `f`
/// returns the values of a vector and the bits of the lanes it computed;
/// `error` is the failure of a row whose lane `f` did not compute.
///
/// A row that fails holds any value: the root reads NULL there.
#[inline(always)]
pub fn try_map<A: Cell, R: Cell, const N: usize>(
    cx: &mut Cx,
    args: [&Vector; N],
    out: &mut Vector,
    f: impl Fn([A::Lanes; N]) -> (R::Lanes, u64) + Copy,
    error: impl Fn([A; N]) -> RowError + Copy,
) -> KernelResult<()> {
    let operands = operands::<A, N>(cx, args)?;
    run::<_, R, N>(cx, operands, out, f, |row| {
        let mut values = [A::default(); N];
        for (value, operand) in values.iter_mut().zip(&operands) {
            *value = operand.at(row);
        }
        Err(error(values))
    })
}

fn operands<'a, A: Cell, const N: usize>(
    cx: &Cx,
    args: [&'a Vector; N],
) -> KernelResult<[Operand<'a, A>; N]> {
    let mut operands = [Operand::Each(&[]); N];
    for (operand, vector) in operands.iter_mut().zip(args) {
        *operand = Operand::of(vector, cx.rows)?;
    }
    Ok(operands)
}

/// Applies `f` to the operands of each selected row. `f` returns the values
/// of a vector and the bits of the lanes it computed; `by_row` computes each
/// of the other rows, or tells why it fails.
#[inline(always)]
pub fn run<O: Source, R: Cell, const N: usize>(
    cx: &mut Cx,
    operands: [O; N],
    out: &mut Vector,
    f: impl Fn([O::Lanes; N]) -> (R::Lanes, u64) + Copy,
    by_row: impl Fn(usize) -> Result<R, RowError>,
) -> KernelResult<()> {
    let sel = cx.sel;
    run_selected::<_, R, N>(cx, operands, out, sel, f, by_row)
}

#[inline(always)]
fn run_selected<O: Source, R: Cell, const N: usize>(
    cx: &mut Cx,
    operands: [O; N],
    out: &mut Vector,
    sel: Sel,
    f: impl Fn([O::Lanes; N]) -> (R::Lanes, u64) + Copy,
    by_row: impl Fn(usize) -> Result<R, RowError>,
) -> KernelResult<()> {
    if operands.iter().all(O::is_shared) {
        let (value, ok) = f(load(&operands, |operand| operand.block(0)));
        let value = if ok & 1 != 0 {
            let [value, ..] = R::store(value);
            Ok(value)
        } else {
            by_row(0)
        };
        return match value {
            Ok(value) => out.set_scalar(value),
            Err(error) => {
                // every selected row fails, and reads NULL at the root
                out.dense::<R>(cx.rows)?;
                let failures = &mut *cx.failures;
                cx.sel.try_for_each(|row| failures.fail(row, error))
            }
        };
    }
    let values = out.dense::<R>(cx.rows)?;
    let failures = &mut *cx.failures;
    dispatch(
        cx.tier,
        Blocks {
            operands: &operands,
            values,
            sel,
            failures,
            f,
            by_row,
        },
    )
}

/// The values of each operand that `of` loads.
#[inline(always)]
fn load<O: Source, const N: usize>(
    operands: &[O; N],
    of: impl Fn(&O) -> O::Lanes,
) -> [O::Lanes; N] {
    let mut lanes = [O::zeros(); N];
    for (lanes, operand) in lanes.iter_mut().zip(operands) {
        *lanes = of(operand);
    }
    lanes
}

struct Blocks<'a, O, R, F, E, const N: usize> {
    operands: &'a [O; N],
    values: &'a mut [R],
    sel: Sel<'a>,
    failures: &'a mut Failures,
    f: F,
    by_row: E,
}

impl<O, R, F, E, const N: usize> SimdTask for Blocks<'_, O, R, F, E, N>
where
    O: Source,
    R: Cell,
    F: Fn([O::Lanes; N]) -> (R::Lanes, u64) + Copy,
    E: Fn(usize) -> Result<R, RowError>,
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { operands, values, sel, failures, f, by_row } = self;
        match sel {
            Sel::All(_) => {
                let (blocks, tail) = values.as_chunks_mut::<LANES>();
                let count = blocks.len();
                for (block, out) in blocks.iter_mut().enumerate() {
                    let (value, ok) = f(load(
                        operands,
                        #[inline(always)]
                        // SAFETY: every operand has a value for each row, as
                        // `values` does.
                        |operand| unsafe { operand.whole_block(block) },
                    ));
                    *out = R::store(value);
                    let left = !ok & ALL_LANES;
                    if left != 0 {
                        one_by_one(
                            failures,
                            left,
                            Slots::Contiguous(block * LANES),
                            &by_row,
                            out,
                        )?;
                    }
                }
                if !tail.is_empty() {
                    let (value, ok) = f(load(
                        operands,
                        #[inline(always)]
                        |operand| operand.block(count),
                    ));
                    for (out, value) in tail.iter_mut().zip(R::store(value)) {
                        *out = value;
                    }
                    let left = !ok & ALL_LANES >> (LANES - tail.len());
                    if left != 0 {
                        one_by_one(
                            failures,
                            left,
                            Slots::Contiguous(count * LANES),
                            &by_row,
                            tail,
                        )?;
                    }
                }
            }
            Sel::Rows(selected) => {
                for rows in selected.chunks(LANES) {
                    let (value, ok) = f(load(
                        operands,
                        #[inline(always)]
                        |operand| operand.pick(rows),
                    ));
                    for (&row, value) in rows.iter().zip(R::store(value)) {
                        if let Some(out) = values.get_mut(row as usize) {
                            *out = value;
                        }
                    }
                    let left = !ok & ALL_LANES >> (LANES - rows.len());
                    if left != 0 {
                        one_by_one(failures, left, Slots::Selected(rows), &by_row, values)?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Maps each lane of a fallback block to its logical row and output slot without capturing
/// the active `Simd` tier in a closure type.
enum Slots<'a> {
    Contiguous(usize),
    Selected(&'a [u32]),
}

/// Computes the row of each lane of `left` with `by_row`, or records why it
/// fails. `slots` maps each lane to its row and its place in `out`.
#[inline(never)]
fn one_by_one<R: Value>(
    failures: &mut Failures,
    mut left: u64,
    slots: Slots<'_>,
    by_row: &impl Fn(usize) -> Result<R, RowError>,
    out: &mut [R],
) -> KernelResult<()> {
    while left != 0 {
        let lane = left.trailing_zeros() as usize;
        left &= left - 1;
        let (row, slot) = match slots {
            Slots::Contiguous(first) => (first + lane, lane),
            Slots::Selected(rows) => {
                let row = rows.get(lane).map_or(usize::MAX, |&row| row as usize);
                (row, row)
            }
        };
        match (by_row(row), out.get_mut(slot)) {
            (Ok(value), Some(slot)) => *slot = value,
            (Err(error), _) => failures.fail(row, error)?,
            (_, None) => return Err(KernelError::invalid(format!("row {row} outside the batch"))),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Values whose every word differs from every other.
    fn cells<const W: usize>() -> [[u64; W]; LANES] {
        std::array::from_fn(|row| std::array::from_fn(|word| (row * 100 + word) as u64))
    }

    #[test]
    fn a_load_takes_the_words_apart_and_a_store_puts_them_together() {
        let pairs = cells::<2>();
        for (word, lanes) in <[u64; 2]>::load(&pairs).iter().enumerate() {
            assert_eq!(lanes.to_array(), pairs.map(|value| value[word]), "{word}");
        }
        assert_eq!(<[u64; 2]>::store(<[u64; 2]>::load(&pairs)), pairs);
        let quads = cells::<4>();
        for (word, lanes) in <[u64; 4]>::load(&quads).iter().enumerate() {
            assert_eq!(lanes.to_array(), quads.map(|value| value[word]), "{word}");
        }
        assert_eq!(<[u64; 4]>::store(<[u64; 4]>::load(&quads)), quads);
    }

    #[test]
    fn values_are_equal_when_every_word_is() {
        const NULL: u64 = nulls::LONG as u64;
        let all = [[NULL; 4]; LANES];
        for lane in 0..LANES {
            for word in 0..4 {
                let mut other = all;
                other[lane][word] ^= 1 << 13;
                let expected = ALL_LANES & !(1 << lane);
                let (a, b) = (<[u64; 4]>::load(&all), <[u64; 4]>::load(&other));
                assert_eq!(equal(a, b).to_bitmask(), expected);
                assert_eq!(is_null(b).to_bitmask(), expected);
            }
        }
    }
}
