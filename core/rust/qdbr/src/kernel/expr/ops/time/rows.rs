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

//! The loop of the kernels that read more than two operands, or fail for
//! reasons that take more than one operand to tell.

use std::marker::PhantomData;
use std::simd::{Mask, Simd};

use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::RowError;
use crate::kernel::expr::ops::kernels::{lanes, scatter, Lane, LANES, V};
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};

/// The rows of a vector's lanes, as the indexes of a gather.
pub type Rows = Simd<usize, LANES>;
/// The lanes that hold a row.
pub type Enable = Mask<isize, LANES>;

/// Computes the values of the selected rows, [`LANES`] at a time. `f` gathers
/// the operands of the rows it receives, and returns their results and the
/// bits of the lanes it computed; `error` is the failure of the row of the
/// first lane of the rows it receives. With `is_shared`, every operand holds
/// one value for all rows, and so does the result.
///
/// A row that failed before keeps its first error.
#[inline(always)]
pub fn map_rows<R, F, E>(
    cx: &mut Cx,
    is_shared: bool,
    out: &mut Vector,
    f: F,
    error: E,
) -> KernelResult<()>
where
    R: Lane,
    F: FnMut(Rows, Enable) -> (V<R>, u64),
    E: FnMut(Rows, Enable) -> KernelResult<RowError>,
{
    let tier = cx.tier;
    dispatch(
        tier,
        MapRows { cx, is_shared, out, f, error, result: PhantomData },
    )
}

struct MapRows<'a, 'c, R, F, E> {
    cx: &'a mut Cx<'c>,
    is_shared: bool,
    out: &'a mut Vector,
    f: F,
    error: E,
    result: PhantomData<R>,
}

impl<R, F, E> SimdTask for MapRows<'_, '_, R, F, E>
where
    R: Lane,
    F: FnMut(Rows, Enable) -> (V<R>, u64),
    E: FnMut(Rows, Enable) -> KernelResult<RowError>,
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { cx, is_shared, out, mut f, mut error, .. } = self;
        let one = lanes(&[0]);
        if is_shared {
            let (value, ok) = f(one.0, one.1);
            if ok & 1 != 0 {
                return out.set_scalar(value.as_array()[0]);
            }
            // every selected row fails, and reads NULL at the root
            out.dense::<R>(cx.rows)?;
            let failure = error(one.0, one.1)?;
            let failures = &mut *cx.failures;
            return cx.sel.try_for_each(|row| failures.fail(row, failure));
        }
        let ys = out.dense::<R>(cx.rows)?;
        let chunk = |rows: Rows, enable: Enable| -> KernelResult<()> {
            let (value, ok) = f(rows, enable);
            scatter(value, ys, rows, enable);
            let mut failed = enable.to_bitmask() & !ok;
            while failed != 0 {
                let row = rows.as_array()[failed.trailing_zeros() as usize % LANES];
                failed &= failed - 1;
                if !cx.failures.is_failed(row) {
                    let error = error(Rows::splat(row), one.1)?;
                    cx.failures.fail(row, error)?;
                }
            }
            Ok(())
        };
        for_lanes(cx.sel, chunk)
    }
}

/// Calls `f` with the selected rows, [`LANES`] at a time, until it fails.
#[inline(always)]
pub fn for_lanes(
    sel: Sel,
    mut f: impl FnMut(Rows, Enable) -> KernelResult<()>,
) -> KernelResult<()> {
    match sel {
        Sel::All(count) => {
            let first = Rows::from_array(std::array::from_fn(|lane| lane));
            for from in (0..count).step_by(LANES) {
                let rows = first + Rows::splat(from);
                let enable = Mask::from_bitmask(
                    ((1u64 << LANES) - 1) >> (LANES - (count - from).min(LANES)),
                );
                f(rows, enable)?;
            }
        }
        Sel::Rows(selected) => {
            for selected in selected.chunks(LANES) {
                let (rows, enable) = lanes(selected);
                f(rows, enable)?;
            }
        }
    }
    Ok(())
}

/// The values of selected rows, up to `N` at a time, for a kernel that runs
/// step by step over many rows.
pub struct Chunks<'a, T, const N: usize> {
    sel: Sel<'a>,
    /// The rows of the selection read so far.
    at: usize,
    rows: [u32; N],
    values: [T; N],
    count: usize,
}

impl<'a, T: Copy, const N: usize> Chunks<'a, T, N> {
    /// The chunks of the rows of `sel`; `value` is any value.
    pub fn new(sel: Sel<'a>, value: T) -> Self {
        Self {
            sel,
            at: 0,
            rows: [0; N],
            values: [value; N],
            count: 0,
        }
    }

    /// Reads the values of the next rows that have one, and returns whether
    /// there are any.
    #[inline(always)]
    pub fn next(&mut self, mut read: impl FnMut(usize) -> Option<T>) -> bool {
        self.count = 0;
        while self.at < self.sel.len() && self.count < N {
            let row = self.sel.row(self.at);
            self.at += 1;
            if let Some(value) = read(row) {
                self.rows[self.count] = row as u32;
                self.values[self.count] = value;
                self.count += 1;
            }
        }
        self.count > 0
    }

    /// The rows of the chunk and their values.
    #[inline(always)]
    pub fn rows(&self) -> (&[u32], &[T]) {
        let count = self.count.min(N);
        (&self.rows[..count], &self.values[..count])
    }
}
