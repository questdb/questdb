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

//! The entry points of a SAMPLE BY, which Java's `NativeSampleBy` binds.
//!
//! Java describes a [grid](GridDesc) for these and for the
//! [FILL](crate::kernel::fill). The description is read during the call alone. The thread of
//! a driver owns its sampler, and destroys it after the last call that uses it, also one of the
//! GROUP BY.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::QdbAllocator;
use crate::kernel::boundary::{assert_layout, call, free_handle, live, live_mut, slice_at_mut};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::ops::time::buckets::{Clock, GridSpec};
use crate::kernel::expr::types::SqlType;
use crate::kernel::held::{excess_of, make, size, values_at, Held};
use crate::kernel::lists::Renew;
use crate::kernel::sample_by::Sampler;

const CONTEXT: &str = "native SAMPLE BY";

/// A [`GridSpec`].
#[repr(C)]
pub struct GridDesc {
    /// The time zone in UTF-8, or null for a clock that runs `ahead` of UTC.
    pub zone: *const u8,
    pub zone_size: i64,
    pub ahead: i64,
    pub origin: i64,
    pub first: i64,
    pub end: i64,
    pub stride: i64,
    pub unit: i32,
    pub is_nano: i32,
}

// GridDescription.java writes or reads it at these places.
assert_layout!(
    GridDesc,
    64,
    zone = 0,
    zone_size = 8,
    ahead = 16,
    origin = 24,
    first = 32,
    end = 40,
    stride = 48,
    unit = 56,
    is_nano = 60
);

/// # Safety
/// `desc` is null or a description whose addresses hold what their counts say.
pub unsafe fn grid_of<'a>(desc: *const GridDesc) -> KernelResult<GridSpec<'a>> {
    // SAFETY: forwarded to the caller, in this block.
    unsafe {
        let desc = live(desc, "grid")?;
        let clock = if desc.zone.is_null() {
            Clock::Ahead(desc.ahead)
        } else {
            let zone = values_at(desc.zone, desc.zone_size, "time zone byte")?;
            let zone = std::str::from_utf8(zone);
            Clock::Zone(zone.map_err(|_| KernelError::invalid("a time zone that is no text"))?)
        };
        let unit = u8::try_from(desc.unit)
            .map_err(|_| KernelError::invalid(format!("invalid grid unit {}", desc.unit)))?;
        Ok(GridSpec {
            is_nano: desc.is_nano != 0,
            unit,
            stride: desc.stride,
            clock,
            origin: desc.origin,
            first: desc.first,
            end: desc.end,
        })
    }
}

/// See [`Sampler::new`].
#[no_mangle]
pub extern "C" fn qdb_sample_by_create(
    ty: i32,
    is_strict: i32,
    is_filled: i32,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes a live allocator, which outlives the sampler.
    let run = || unsafe {
        make(allocator, allocator, |_, allocator| {
            Sampler::new(SqlType::of(ty), is_strict != 0, is_filled != 0, allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_sample_by_destroy(sampler: *mut Held<Sampler>) {
    // SAFETY: Java destroys a sampler once, after its last call.
    unsafe { free_handle(sampler) }
}

/// Resets `sampler` for the next execution while freeing up to `excess` idle bytes.
#[no_mangle]
pub extern "C" fn qdb_sample_by_renew(sampler: *mut Held<Sampler>, excess: i64) -> i64 {
    // SAFETY: Java renews a sampler while no execution uses it.
    let run = || unsafe {
        let sampler = &mut live_mut(sampler, "sampler")?.value;
        sampler.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Writes the first timestamp of the rows to `instant`, and returns whether there is one.
#[no_mangle]
pub extern "C" fn qdb_sample_by_first_instant(
    sampler: *mut Held<Sampler>,
    column: *const ColumnDesc,
    rows: i64,
    instant: *mut i64,
) -> i64 {
    // SAFETY: the thread owns the sampler, and the column holds the rows for the call, here
    // and below.
    let run = || unsafe {
        let sampler = &mut live_mut(sampler, "sampler")?.value;
        let column = live(column, "column")?;
        let first = sampler.first_instant(column, size(rows, "row count")?)?;
        if let Some(first) = first {
            *live_mut(instant, "instant")? = first;
        }
        Ok(first.is_some())
    };
    call(CONTEXT, run)
}

/// See [`Sampler::lay`].
#[no_mangle]
pub extern "C" fn qdb_sample_by_lay_grid(
    sampler: *mut Held<Sampler>,
    grid: *const GridDesc,
) -> i64 {
    // SAFETY: as above, and the description is there for the call.
    let run = || unsafe {
        let sampler = &mut live_mut(sampler, "sampler")?.value;
        sampler.lay(&grid_of(grid)?)
    };
    call(CONTEXT, run)
}

/// See [`Sampler::push`]. Returns the address of the error, or 0.
#[no_mangle]
pub extern "C" fn qdb_sample_by_push(
    sampler: *mut Held<Sampler>,
    column: *const ColumnDesc,
    rows: i64,
    buckets: *mut i64,
) -> i64 {
    // SAFETY: as above, and `buckets` has room for a LONG for each row.
    let run = || unsafe {
        let sampler = &mut live_mut(sampler, "sampler")?.value;
        let buckets = slice_at_mut(buckets, size(rows, "row count")?, "bucket")?;
        let failed = sampler.push(live(column, "column")?, buckets)?;
        Ok(failed.map_or(std::ptr::null(), |error| error as *const CellError))
    };
    call(CONTEXT, run)
}
