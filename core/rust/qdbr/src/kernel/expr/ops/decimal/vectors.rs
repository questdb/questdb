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
//! Vectors of decimals of any width, for the operations that fit no 64-bit
//! integer.
//!
//! No instruction set computes with integers of 128 bits, and none divides
//! integers, so a formula takes [`LANES`] decimals in one of two forms:
//!
//! - [`Words`], the words of the values, which compare word by word: this form
//!   holds every value. The CPU adds with a carry as fast as vectors do.
//! - [`Small`], doubles, which are exact below [`LIMIT`], as nearly every
//!   decimal of a real column is. A multiplication by a power of ten, a
//!   division and a rounding take one instruction each. The rows that hold or
//!   compute a larger number stay with scalar code.
//!
//! The quotient of two integers below [`LIMIT`] rounds as the exact one does:
//! `n / d` lies at least `1 / 2d` away from every other integer and half, and
//! the DOUBLE closest to it is less than `n / d / 2^53`, thus less than
//! `1 / 4d`, away from `n / d`.

use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::Select;

use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::RowError;
use crate::kernel::expr::ops::blocks::{self, map_operands, Cell, Lanes64, Source, Words};
use crate::kernel::expr::ops::division::{is_small, to_double, to_long, SMALL};
use crate::kernel::expr::ops::kernels::{sparse, splat, ALL_LANES, LANES, V};
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::vector::{Sel, Vector};

use super::float::POW10_F64;
use super::operand::{Cells, Narrow, Operand, Stored, NULL};
use super::wide::I256;

/// The first word of a wide decimal that is NULL, and of no other.
const NULL_WORD: u64 = 1 << 63;

/// The doubles of a formula of [`Small`] are integers below it.
const LIMIT: f64 = SMALL as f64;

/// The form in which a formula takes [`LANES`] decimals.
pub trait Form: Copy {
    fn zeros() -> Self;
    /// The values of the 64-bit class.
    fn of_longs(values: V<i64>) -> Self;
    /// The values of a wide decimal, the highest word first.
    fn of_words<const W: usize>(words: Words<W>) -> Self;
}

impl<const W: usize> Form for Words<W> {
    #[inline(always)]
    fn zeros() -> Self {
        [splat(0); W]
    }

    #[inline(always)]
    fn of_longs(values: V<i64>) -> Self {
        let mut words = [(values >> splat(63)).cast::<u64>(); W];
        words[W - 1] = values.cast();
        or_null(values.simd_eq(splat(NULL)), words)
    }

    /// The words of the values in more words, or in fewer, which hold them.
    #[inline(always)]
    fn of_words<const FROM: usize>(words: Words<FROM>) -> Self {
        let mut resized = [(words[0].cast::<i64>() >> splat(63)).cast::<u64>(); W];
        for word in 1..=W.min(FROM) {
            resized[W - word] = words[FROM - word];
        }
        if FROM == W {
            resized
        } else {
            or_null(is_null(words), resized)
        }
    }
}

/// The lanes of a wide decimal that are NULL.
#[inline(always)]
pub fn is_null<const W: usize>(words: Words<W>) -> Lanes64 {
    words[0].simd_eq(splat(NULL_WORD))
}

/// NULL in the lanes of `is_null`, `words` in the others.
#[inline(always)]
pub fn or_null<const W: usize>(is_null: Lanes64, mut words: Words<W>) -> Words<W> {
    let mut null = splat(NULL_WORD);
    for word in &mut words {
        *word = is_null.select(null, *word);
        null = splat(0);
    }
    words
}

/// `-a`; the smallest value, NULL, wraps to itself.
#[inline(always)]
pub fn negate<const W: usize>(a: Words<W>) -> Words<W> {
    let mut negated = a;
    // the words below are all zeros
    let mut is_zero = Lanes64::splat(true);
    for word in (0..W).rev() {
        negated[word] = !a[word] - is_zero.to_simd().cast();
        is_zero &= a[word].simd_eq(splat(0));
    }
    negated
}

/// The magnitude of `a`; that of NULL is NULL.
#[inline(always)]
pub fn magnitude<const W: usize>(a: Words<W>) -> Words<W> {
    let is_negative = a[0].cast::<i64>().simd_lt(splat(0));
    let mut value = negate(a);
    for (value, a) in value.iter_mut().zip(a) {
        *value = is_negative.select(*value, a);
    }
    value
}

/// The lanes where `a` is less than `b`, and those where they are equal. NULL
/// is the smallest value, and equals itself.
#[inline(always)]
pub fn compare<const W: usize>(a: Words<W>, b: Words<W>) -> (Lanes64, Lanes64) {
    // the highest word is signed: with its sign flipped it orders as the
    // unsigned words below it
    let mut flip = splat(NULL_WORD);
    let mut is_less = Lanes64::splat(false);
    let mut is_equal = Lanes64::splat(true);
    for (a, b) in a.into_iter().zip(b) {
        is_less |= is_equal & (a ^ flip).simd_lt(b ^ flip);
        is_equal &= a.simd_eq(b);
        flip = splat(0);
    }
    (is_less, is_equal)
}

/// [`LANES`] decimals as doubles.
#[derive(Copy, Clone)]
pub struct Small {
    /// The integer of a lane of `is_known`, below [`LIMIT`]; any number in the
    /// others.
    pub value: V<f64>,
    pub is_known: Lanes64,
    pub is_null: Lanes64,
}

impl Small {
    #[inline(always)]
    fn of(values: V<i64>, is_known: Lanes64, is_null: Lanes64) -> Self {
        Self {
            value: to_double(values),
            is_known: is_small(values) & is_known,
            is_null,
        }
    }

    /// The values times `power`.
    #[inline(always)]
    pub fn times(self, power: f64) -> Self {
        let value = self.value * splat(power);
        Self {
            value,
            is_known: self.is_known & is_exact(value),
            is_null: self.is_null,
        }
    }
}

impl Form for Small {
    #[inline(always)]
    fn zeros() -> Self {
        Self::of_longs(splat(0))
    }

    #[inline(always)]
    fn of_longs(values: V<i64>) -> Self {
        Self::of(values, Lanes64::splat(true), values.simd_eq(splat(NULL)))
    }

    #[inline(always)]
    fn of_words<const W: usize>(words: Words<W>) -> Self {
        let values = words[W - 1].cast::<i64>();
        let sign = (values >> splat(63)).cast::<u64>();
        let mut rest = splat(0);
        for word in words.into_iter().take(W - 1) {
            rest |= word ^ sign;
        }
        Self::of(values, rest.simd_eq(splat(0)), is_null(words))
    }
}

/// The lanes whose integers a formula of [`Small`] computed exactly.
#[inline(always)]
pub fn is_exact(value: V<f64>) -> Lanes64 {
    value.abs().simd_lt(splat(LIMIT))
}

/// `10^k` for a formula of [`Small`]: NaN, which leaves every lane unknown,
/// for a power that is no DOUBLE.
pub fn power(k: u32) -> f64 {
    POW10_F64.get(k as usize).copied().unwrap_or(f64::NAN)
}

/// The decimals of the integers `value`, where `is_known`, and NULL where
/// `is_null`, as `S` stores them, and the bits of those lanes.
#[inline(always)]
pub fn stored<S: Stored>(value: V<f64>, is_known: Lanes64, is_null: Lanes64) -> (S::Lanes, u64) {
    let is_known = is_known & is_exact(value) | is_null;
    let values = is_null.select(splat(NULL), to_long(value));
    (S::of_longs(values), is_known.to_bitmask())
}

/// The values of the 64-bit class `f` computes, when all of `values` are small
/// and it computes every lane.
#[inline(always)]
pub fn all_small(values: V<i64>, f: impl Fn([Small; 1]) -> (V<i64>, u64)) -> Option<V<i64>> {
    let small = Small::of_longs(values);
    // a formula need not run to tell that a vector holds a large number
    if !(small.is_known | small.is_null).all() {
        return None;
    }
    let (computed, known) = f([small]);
    (known == ALL_LANES).then_some(computed)
}

/// The values of an operand of any storage in the form `F`.
#[derive(Copy, Clone)]
pub enum Vectors<'a, F> {
    Same(F),
    Narrow(Narrow<'a>),
    W128(blocks::Operand<'a, [u64; 2]>),
    W256(blocks::Operand<'a, [u64; 4]>),
}

impl<'a, F: Form> Vectors<'a, F> {
    pub fn of(operand: &Operand<'a>) -> KernelResult<Self> {
        Ok(match operand.cells {
            Cells::Same(value) => Self::Same(Self::same(value)),
            Cells::W128(values) => Self::W128(blocks::Operand::Each(values)),
            Cells::W256(values) => Self::W256(blocks::Operand::Each(values)),
            _ => Self::Narrow(Narrow::of(operand)?),
        })
    }
}

impl<F: Form> Vectors<'_, F> {
    /// `value` in every lane.
    pub fn same(value: I256) -> F {
        F::of_words(<[u64; 4]>::load(&[value.words(); LANES]))
    }
}

impl<F: Form> Source for Vectors<'_, F> {
    type Lanes = F;

    #[inline(always)]
    fn zeros() -> F {
        F::zeros()
    }

    fn is_shared(&self) -> bool {
        matches!(self, Self::Same(_))
    }

    #[inline(always)]
    fn block(&self, block: usize) -> F {
        match self {
            Self::Same(value) => *value,
            Self::Narrow(values) => F::of_longs(Source::block(values, block)),
            Self::W128(values) => F::of_words(values.block(block)),
            Self::W256(values) => F::of_words(values.block(block)),
        }
    }

    #[inline(always)]
    fn pick(&self, rows: &[u32]) -> F {
        match self {
            Self::Same(value) => *value,
            Self::Narrow(values) => F::of_longs(values.pick(rows)),
            Self::W128(values) => F::of_words(values.pick(rows)),
            Self::W256(values) => F::of_words(values.pick(rows)),
        }
    }
}

fn vectors<'a, F: Form, const N: usize>(
    operands: &[Operand<'a>; N],
) -> KernelResult<[Vectors<'a, F>; N]> {
    let mut vectors = [Vectors::Same(F::zeros()); N];
    for (vectors, operand) in vectors.iter_mut().zip(operands) {
        *vectors = Vectors::of(operand)?;
    }
    Ok(vectors)
}

/// Applies `f`, which cannot fail, to operands of up to `W` words. Returns
/// whether it did: the words of a few rows cost more to pick than to compute,
/// so a sparse selection stays with the scalar code of the caller.
pub fn wide<R: Cell, const W: usize, const N: usize>(
    cx: &mut Cx,
    operands: [Operand; N],
    out: &mut Vector,
    f: impl Fn([Words<W>; N]) -> R::Lanes + Copy,
) -> KernelResult<bool> {
    if sparse(cx.sel, cx.rows).is_some() {
        return Ok(false);
    }
    map_operands::<_, R, N>(cx, vectors::<Words<W>, N>(&operands)?, out, f)?;
    Ok(true)
}

/// Applies `f` to operands of any width, and `by_row` to the rows whose lane
/// `f` leaves, see [`blocks::run`]. Returns whether it did, see [`run_known`].
pub fn small<R: Cell, const N: usize>(
    cx: &mut Cx,
    operands: [Operand; N],
    out: &mut Vector,
    f: impl Fn([Small; N]) -> (R::Lanes, u64) + Copy,
    by_row: impl Fn(usize) -> Result<R, RowError>,
) -> KernelResult<bool> {
    run_known::<_, R, N>(cx, vectors::<Small, N>(&operands)?, out, f, by_row)
}

/// [`blocks::run`] where it pays. Returns whether it does: when the formula
/// computes fewer than half of the first rows, or the selection is sparse, the
/// batch stays with the scalar code of the caller.
pub fn run_known<O: Source, R: Cell, const N: usize>(
    cx: &mut Cx,
    operands: [O; N],
    out: &mut Vector,
    f: impl Fn([O::Lanes; N]) -> (R::Lanes, u64) + Copy,
    by_row: impl Fn(usize) -> Result<R, RowError>,
) -> KernelResult<bool> {
    if sparse(cx.sel, cx.rows).is_some() {
        return Ok(false);
    }
    let mut first = [O::zeros(); N];
    for (first, operand) in first.iter_mut().zip(&operands) {
        *first = match cx.sel {
            Sel::Rows(rows) => operand.pick(rows.get(..LANES).unwrap_or(rows)),
            Sel::All(_) => operand.block(0),
        };
    }
    let (_, known) = f(first);
    if (known & ALL_LANES).count_ones() * 2 < LANES as u32 {
        return Ok(false);
    }
    blocks::run::<_, R, N>(cx, operands, out, f, by_row)?;
    Ok(true)
}
