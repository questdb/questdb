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

//! `count(*)`, `count(value)`, and the `geomean` of a constant, which only tells whether a
//! group has rows.

use crate::kernel::agg::fold::Fold;
use crate::kernel::agg::types::Nullable;
use crate::kernel::agg::State;
use crate::kernel::expr::vector::Sel;
use crate::kernel::simd::Simd;
use std::hint::select_unpredictable;
use std::marker::PhantomData;

/// The rows of a group. The state is their number alone, which a caller that counts
/// rows itself may write.
#[derive(Copy, Clone)]
pub struct CountRows;

impl Fold for CountRows {
    type State = i64;
    type Row = ();
    type Out = i64;

    const HAS_RUNS: bool = true;
    const COUNTS_ONLY: bool = true;

    #[inline(always)]
    fn of_sum(self, _sum: i64, count: i64) -> i64 {
        count
    }

    fn empty(self) -> i64 {
        0
    }

    #[inline(always)]
    fn add(self, state: i64, _row: ()) -> i64 {
        state + 1
    }

    #[inline(always)]
    fn add_run<S: Simd>(self, _simd: S, state: i64, rows: &[()]) -> i64 {
        state + rows.len() as i64
    }

    /// Adds the number of the rows, however many: an operator that knows the size of its
    /// input counts it in one call.
    #[inline(always)]
    fn add_rows<S: Simd>(self, _simd: S, state: i64, _columns: &(), sel: Sel) -> i64 {
        state + sel.len() as i64
    }

    #[inline(always)]
    fn merge(self, into: i64, from: i64) -> i64 {
        into + from
    }

    #[inline(always)]
    fn finish(self, state: i64) -> i64 {
        state
    }
}

/// The rows of a group whose value is not NULL.
#[derive(Copy, Clone, Default)]
pub struct Count<T>(PhantomData<T>);

impl<T: Nullable + Send + Sync> Fold for Count<T> {
    type State = i64;
    type Row = T;
    type Out = i64;

    const HAS_RUNS: bool = true;
    const SUMS_INTEGERS: bool = true;
    const COUNTS_ONLY: bool = true;
    const HAS_NO_NULL_UPDATE: bool = true;

    #[inline(always)]
    fn has_no_nulls<S: Simd>(simd: S, rows: &[T]) -> bool {
        T::has_no_nulls(simd, rows)
    }

    #[inline(always)]
    fn is_null_row(row: T) -> bool {
        row.is_null()
    }

    #[inline(always)]
    fn add_to_present(self, state: State, _row: T) {
        state.write(state.read::<i64>() + 1);
    }

    #[inline(always)]
    fn integer(value: T) -> i64 {
        select_unpredictable(value.is_null(), i64::MIN, 0)
    }

    #[inline(always)]
    fn of_sum(self, _sum: i64, count: i64) -> i64 {
        count
    }

    fn empty(self) -> i64 {
        0
    }

    #[inline(always)]
    fn add(self, state: i64, value: T) -> i64 {
        state + !value.is_null() as i64
    }

    #[inline(always)]
    fn add_run<S: Simd>(self, simd: S, state: i64, values: &[T]) -> i64 {
        state + T::count_run(simd, values)
    }

    #[inline(always)]
    fn merge(self, into: i64, from: i64) -> i64 {
        into + from
    }

    #[inline(always)]
    fn finish(self, state: i64) -> i64 {
        state
    }
}

/// `geomean` of a constant: the constant when it is positive, for a group with rows.
#[derive(Copy, Clone)]
pub struct ConstantGeomean(pub f64);

impl Fold for ConstantGeomean {
    type State = i64;
    type Row = ();
    type Out = f64;

    const HAS_RUNS: bool = true;
    const COUNTS_ONLY: bool = true;

    #[inline(always)]
    fn of_sum(self, _sum: i64, count: i64) -> i64 {
        count
    }

    fn empty(self) -> i64 {
        CountRows.empty()
    }

    #[inline(always)]
    fn add(self, state: i64, row: ()) -> i64 {
        CountRows.add(state, row)
    }

    #[inline(always)]
    fn add_run<S: Simd>(self, simd: S, state: i64, rows: &[()]) -> i64 {
        CountRows.add_run(simd, state, rows)
    }

    #[inline(always)]
    fn add_rows<S: Simd>(self, simd: S, state: i64, columns: &(), sel: Sel) -> i64 {
        CountRows.add_rows(simd, state, columns, sel)
    }

    #[inline(always)]
    fn merge(self, into: i64, from: i64) -> i64 {
        CountRows.merge(into, from)
    }

    #[inline(always)]
    fn finish(self, state: i64) -> f64 {
        if state > 0 && self.0 > 0.0 && self.0.is_finite() {
            self.0
        } else {
            f64::NAN
        }
    }
}
