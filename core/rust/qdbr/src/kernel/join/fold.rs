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

//! Which rows of a key a table needs.
//!
//! Three joins need less than all of them:
//!
//! - One that counts its output needs a row with the number of rows, see
//!   [`SpecParts::is_counting`](crate::kernel::join::SpecParts::is_counting).
//! - SEMI, ANTI and mark joins ask whether a probing row matches. Without a residual any
//!   row of the key tells.
//! - With a residual that compares one build column with an expression of the probing side,
//!   by `<`, `<=`, `>`, `>=` or `<>`, three rows tell: when the comparison holds for some row
//!   of the key, it holds for the one with the smallest value, the one with the largest, or
//!   one with NULL. A DOUBLE or a FLOAT may need a fourth: SQL takes two infinities for
//!   equal, so of `-Infinity, 5, Infinity` only the 5 differs from NaN or Infinity. They
//!   are rows of the table like any others, so neither the probe nor the residual know of
//!   it.
//!
//! A [`Choice`] sees the rows of one key after another. The build writes those it chose over
//! the first ones, so that the table shrinks to them.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::{tag, SqlType};
use std::hint::select_unpredictable;

/// Which rows of a key a table keeps, when it does not need them all.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Fold {
    /// The first one.
    First,
    /// The first one, with the sum of the u64s at this offset of all.
    Sum(usize),
    /// Those with the smallest and the largest value at the offset `at`, one with NULL, and
    /// one with a finite value when both others are infinite.
    Extremes { at: usize, ty: SqlType },
}

impl Fold {
    /// The fold to the rows with the extremes of a value of type `ty`.
    pub fn extremes(at: usize, ty: SqlType) -> KernelResult<Self> {
        match ty.tag() {
            tag::BYTE | tag::SHORT | tag::INT | tag::LONG | tag::DATE | tag::TIMESTAMP => {}
            tag::FLOAT | tag::DOUBLE => {}
            _ => {
                return Err(KernelError::invalid(format!(
                    "a join by the extremes of a {ty}"
                )))
            }
        }
        Ok(Self::Extremes { at, ty })
    }
}

/// Runs `$body` with `$choice` as a new [`Choice`] of `$fold`.
macro_rules! with_choice {
    ($fold:expr, $choice:ident => $body:expr) => {{
        use $crate::kernel::expr::types::tag;
        use $crate::kernel::join::fold::{Extremes, First, Fold, Sum};
        match $fold {
            Fold::First => {
                let $choice = First::default();
                $body
            }
            Fold::Sum(at) => {
                let $choice = Sum::new(at);
                $body
            }
            Fold::Extremes { at, ty } => match ty.tag() {
                tag::BYTE => {
                    let $choice = Extremes::<i8>::new(at);
                    $body
                }
                tag::SHORT => {
                    let $choice = Extremes::<i16>::new(at);
                    $body
                }
                tag::INT => {
                    let $choice = Extremes::<i32>::new(at);
                    $body
                }
                tag::FLOAT => {
                    let $choice = Extremes::<f32>::new(at);
                    $body
                }
                tag::DOUBLE => {
                    let $choice = Extremes::<f64>::new(at);
                    $body
                }
                _ => {
                    let $choice = Extremes::<i64>::new(at);
                    $body
                }
            },
        }
    }};
}
pub(super) use with_choice;

/// Chooses rows of one key after another, each an address.
pub trait Choice {
    /// Takes the first row of a key.
    ///
    /// # Safety
    /// No other thread writes the value that the choice reads, nor reads the one it writes,
    /// for both methods.
    unsafe fn begin(&mut self, row: u64);

    /// Takes another row of it.
    ///
    /// # Safety
    /// As for [`Choice::begin`].
    unsafe fn add(&mut self, row: u64);

    /// The rows it keeps, by ascending address.
    fn rows(&self) -> Rows;
}

/// The rows that a [`Choice`] keeps of a key.
pub struct Rows {
    rows: [u64; 4],
    len: usize,
}

impl Rows {
    fn one(row: u64) -> Self {
        Self { rows: [row; 4], len: 1 }
    }

    /// Each of `rows` once, in ascending order. No branch depends on which they are, as
    /// nothing predicts that.
    #[inline(always)]
    fn distinct([a, b, c, d]: [u64; 4]) -> Self {
        let sort = |a: u64, b: u64| (a.min(b), a.max(b));
        let ((a, b), (c, d)) = (sort(a, b), sort(c, d));
        let ((a, c), (b, d)) = (sort(a, c), sort(b, d));
        let (b, c) = sort(b, c);
        // each goes behind those that differ from the one after them
        let mut rows = [d; 4];
        let mut len = 0;
        for (row, next) in [(a, b), (b, c), (c, d)] {
            if let Some(to) = rows.get_mut(len) {
                *to = row;
            }
            len += (row != next) as usize;
        }
        if let Some(to) = rows.get_mut(len) {
            *to = d;
        }
        Self { rows, len: len + 1 }
    }

    #[inline(always)]
    pub fn as_slice(&self) -> &[u64] {
        self.rows.get(..self.len).unwrap_or_default()
    }
}

/// See [`Fold::First`].
#[derive(Copy, Clone, Default)]
pub struct First {
    row: u64,
}

impl Choice for First {
    #[inline(always)]
    unsafe fn begin(&mut self, row: u64) {
        self.row = row;
    }

    #[inline(always)]
    unsafe fn add(&mut self, _row: u64) {}

    #[inline(always)]
    fn rows(&self) -> Rows {
        Rows::one(self.row)
    }
}

/// See [`Fold::Sum`].
#[derive(Copy, Clone)]
pub struct Sum {
    at: usize,
    row: u64,
}

impl Sum {
    pub fn new(at: usize) -> Self {
        Self { at, row: 0 }
    }
}

impl Choice for Sum {
    #[inline(always)]
    unsafe fn begin(&mut self, row: u64) {
        self.row = row;
    }

    #[inline(always)]
    unsafe fn add(&mut self, row: u64) {
        let count = |row: u64| (row as usize + self.at) as *mut u64;
        // SAFETY: the counts lie in the rows (caller).
        unsafe {
            let sum = count(self.row).read_unaligned() + count(row).read_unaligned();
            count(self.row).write_unaligned(sum);
        }
    }

    #[inline(always)]
    fn rows(&self) -> Rows {
        Rows::one(self.row)
    }
}

/// See [`Fold::Extremes`].
#[derive(Copy, Clone)]
pub struct Extremes<T> {
    at: usize,
    /// The least and the greatest rank, and the least one when NULL is the greatest value
    /// instead of the least, each with its row.
    least: (i64, u64),
    greatest: (i64, u64),
    least_value: (i64, u64),
    /// A row with a finite value, if there is one.
    finite: u64,
    of: std::marker::PhantomData<T>,
}

impl<T> Extremes<T> {
    pub fn new(at: usize) -> Self {
        Self {
            at,
            least: (0, 0),
            greatest: (0, 0),
            least_value: (0, 0),
            finite: 0,
            of: std::marker::PhantomData,
        }
    }
}

impl<T: Rank> Extremes<T> {
    /// # Safety
    /// As for [`Choice::begin`].
    #[inline(always)]
    unsafe fn rank(&self, row: u64) -> i64 {
        // SAFETY: the value lies in the row (caller).
        unsafe { ((row as usize + self.at) as *const T).read_unaligned() }.rank()
    }
}

impl<T: Rank> Choice for Extremes<T> {
    #[inline(always)]
    unsafe fn begin(&mut self, row: u64) {
        // SAFETY: forwarded to the caller.
        let rank = unsafe { self.rank(row) };
        self.least = (rank, row);
        self.greatest = (rank, row);
        self.least_value = (rank.wrapping_sub(1), row);
        self.finite = row;
    }

    #[inline(always)]
    unsafe fn add(&mut self, row: u64) {
        // SAFETY: forwarded to the caller.
        let rank = unsafe { self.rank(row) };
        let own = (rank, row);
        self.least = select_unpredictable(rank < self.least.0, own, self.least);
        self.greatest = select_unpredictable(rank > self.greatest.0, own, self.greatest);
        self.finite = select_unpredictable(T::is_finite(rank), row, self.finite);
        // the rank of NULL is the smallest, and becomes the largest
        let own = (rank.wrapping_sub(1), row);
        self.least_value = select_unpredictable(own.0 < self.least_value.0, own, self.least_value);
    }

    #[inline(always)]
    fn rows(&self) -> Rows {
        let least_value = self.least_value.0.wrapping_add(1);
        let has_finite = T::is_finite(least_value) || T::is_finite(self.greatest.0);
        Rows::distinct([
            self.least.1,
            self.greatest.1,
            self.least_value.1,
            select_unpredictable(has_finite, self.least.1, self.finite),
        ])
    }
}

/// A value whose order is that of integers.
pub trait Rank: Copy {
    /// The place of the value among those of its type: `i64::MIN` for NULL and no other,
    /// equal ones for equal values.
    fn rank(self) -> i64;

    /// Whether the value of this rank is finite, or NULL for a type without infinities.
    #[inline(always)]
    fn is_finite(_rank: i64) -> bool {
        true
    }
}

impl Rank for i8 {
    #[inline(always)]
    fn rank(self) -> i64 {
        self as i64
    }
}

impl Rank for i16 {
    #[inline(always)]
    fn rank(self) -> i64 {
        self as i64
    }
}

impl Rank for i32 {
    #[inline(always)]
    fn rank(self) -> i64 {
        if self == i32::MIN {
            i64::MIN
        } else {
            self as i64
        }
    }
}

impl Rank for i64 {
    #[inline(always)]
    fn rank(self) -> i64 {
        self
    }
}

impl Rank for f32 {
    #[inline(always)]
    fn rank(self) -> i64 {
        (self as f64).rank()
    }

    #[inline(always)]
    fn is_finite(rank: i64) -> bool {
        <f64 as Rank>::is_finite(rank)
    }
}

impl Rank for f64 {
    #[inline(always)]
    fn rank(self) -> i64 {
        if self.is_nan() {
            return i64::MIN;
        }
        // -0.0 becomes 0.0, and the bits of a negative number fall as it rises
        let bits = (self + 0.0).to_bits() as i64;
        bits ^ ((bits >> 63) as u64 >> 1) as i64
    }

    #[inline(always)]
    fn is_finite(rank: i64) -> bool {
        // the ranks of the infinities
        const INFINITY: i64 = 0x7FF0_0000_0000_0000;
        (-INFINITY..INFINITY).contains(&rank)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_rows_come_once_in_order() {
        for code in 0..256u64 {
            let rows = [code & 3, code >> 2 & 3, code >> 4 & 3, code >> 6];
            let mut expected = rows.to_vec();
            expected.sort_unstable();
            expected.dedup();
            assert_eq!(Rows::distinct(rows).as_slice(), expected, "{rows:?}");
        }
        assert_eq!(Rows::one(7).as_slice(), [7]);
    }

    #[test]
    fn ranks_follow_the_order_of_the_values() {
        fn check<T: Rank + std::fmt::Debug>(ascending: &[T]) {
            for pair in ascending.windows(2) {
                assert!(pair[0].rank() < pair[1].rank(), "{pair:?}");
            }
        }
        check(&[i8::MIN, -1, 0, 1, i8::MAX]);
        check(&[i16::MIN, -1, 0, 1, i16::MAX]);
        check(&[i32::MIN, i32::MIN + 1, -1, 0, 1, i32::MAX]);
        check(&[i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX]);
        let tiny = f32::from_bits(1);
        let (least, inf) = (f32::MIN, f32::INFINITY);
        check(&[
            f32::NAN,
            -inf,
            least,
            -1.0,
            -tiny,
            0.0,
            tiny,
            1.0,
            f32::MAX,
            inf,
        ]);
        let tiny = f64::from_bits(1);
        let (least, inf) = (f64::MIN, f64::INFINITY);
        check(&[
            f64::NAN,
            -inf,
            least,
            -1.0,
            -tiny,
            0.0,
            tiny,
            1.0,
            f64::MAX,
            inf,
        ]);
        assert_eq!((-0.0f64).rank(), 0.0f64.rank());
        assert_eq!((-0.0f32).rank(), 0.0f32.rank());
        // a NaN of any bits, and no value but NULL has its rank
        assert_eq!((-f64::NAN).rank(), i64::MIN);
        assert_ne!(i8::MIN.rank(), i64::MIN);
        assert_ne!(i16::MIN.rank(), i64::MIN);
        for value in [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MIN,
            -0.0,
            1.0,
        ] {
            let is_finite = <f64 as Rank>::is_finite(value.rank());
            assert_eq!(is_finite, value.is_finite(), "{value}");
            let is_finite = <f32 as Rank>::is_finite((value as f32).rank());
            assert_eq!(is_finite, (value as f32).is_finite(), "{value}");
        }
    }

    #[test]
    fn only_numbers_and_times_have_extremes() {
        assert!(Fold::extremes(8, SqlType::TIMESTAMP_NANO).is_ok());
        for ty in [
            SqlType::VARCHAR,
            SqlType::SYMBOL,
            SqlType::UUID,
            SqlType::CHAR,
        ] {
            let error = Fold::extremes(8, ty).unwrap_err();
            assert!(error.message().starts_with("a join by the extremes of a"));
        }
    }
}
