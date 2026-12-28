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

//! The joins that pair rows by time.
//!
//! - [`right`]: a right side that is a sub-query, collected by key and in time order.
//! - [`asof`]: ASOF and LT JOIN over a collected right side.
//! - [`horizon`]: HORIZON JOIN over collected right sides and tables.
//! - [`lookup`]: the search of a left batch in a collected right side.
//! - [`positions`]: the rows of a right side by position, for the windows of a WINDOW JOIN.
//! - [`reach`]: how far from its own time a left row looks.
//! - [`window`]: WINDOW JOIN over a collected right side, or slices of a table.
//! - [`table`]: ASOF and LT JOIN with a table, which stays where it is.
//! - [`streamed`]: ASOF and LT JOIN that reads both sides at once, on one thread.
//! - [`splice`]: SPLICE JOIN, and [`markout`]: MARKOUT JOIN.
//! - [`side`]: a collected right side as Java holds it, for any of these joins.
//! - [`search`]: the search for the rows up to a time, and [`clocks`]: times of two
//!   precisions.
//!
//! # On x86
//!
//! Instructions of the loops that run over all rows, counted in the compiled code. These are
//! estimates: nobody measured them. The keys of the rows cost more than each of them, see
//! [`key_map`](crate::kernel::key_map).
//!
//! | loop | SSE2 | AVX2 | AVX-512 |
//! |---|---|---|---|
//! | count how many of 8 times are at most a target | 54 | 11 | 6 |
//! | the same for each of 8 targets at once | 369 | 44 | 26 |
//! | see whether 64 times ascend | 506 | 55 | 26 |
//! | the addresses of 8 rows found, or that of the row of NULLs | 56 | 26 | 7 |
//! | the bounds of the windows of 8 left rows | 195 | 44 | 21 |
//! | see whether 8 windows reach into each other, and where they end | 138 | 27 | 7 |
//! | the states of 8 pairs that passed a filter | 43 | 37 | 8 |
//! | see whether left rows wait for the keys of 8 rows of a table | 45 | 32 | 9 |
//! | the same for a search that learns the keys | 103 | 57 | 11 |
//! | the sums of 8 times and an offset | 18 | 6 | 3 |
//! | the entries of 8 rows of MARKOUT JOIN for its sort | 120 | 38 | 15 |
//!
//! With AVX-512 they have little beside the loads, the comparisons and the store of each
//! vector. AVX2 has no masks and half as many lanes, and SSE2 no comparison of 64 bits.

pub mod asof;
pub(crate) mod clocks;
#[cfg(feature = "jni-exports")]
mod ffi;
pub mod horizon;
pub mod horizon_agg;
mod kept;
pub(crate) mod lookup;
pub mod markout;
pub(crate) mod positions;
pub mod reach;
pub mod right;
pub(crate) mod search;
pub mod side;
pub mod splice;
pub mod streamed;
mod sweep;
pub mod table;
#[cfg(test)]
mod tests;
pub mod window;

use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::types::SqlType;
use std::simd::prelude::*;
use std::simd::SimdElement;

/// Turns times into numbers without a sign that have their order, and back.
const SIGN: u64 = 1 << 63;

/// The values at `places`, and which of the places have one: one past the end has some value. A
/// gather of all lanes at places in range takes no branches, also where the processor has no
/// such instruction.
#[inline(always)]
fn at_places<T: SimdElement + Default>(values: &[T], places: u32x8) -> (Simd<T, 8>, mask32x8) {
    let none = Simd::splat(T::default());
    let Some(last) = values.len().checked_sub(1) else {
        return (none, Mask::splat(false));
    };
    let last = u32x8::splat(last.min(u32::MAX as usize) as u32);
    let near = places.simd_min(last).cast::<usize>();
    // SAFETY: no place is behind the last value.
    let found = unsafe { Simd::gather_select_unchecked(values, Mask::splat(true), near, none) };
    (found, places.simd_le(last))
}

/// A column of the type `ty` that holds `values` one after the other.
fn dense<T>(ty: SqlType, values: &[T]) -> ColumnDesc {
    ColumnDesc {
        layout: layout::FIXED,
        ty: ty.code(),
        data: values.as_ptr() as u64,
        data_size: size_of_val(values) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    }
}
