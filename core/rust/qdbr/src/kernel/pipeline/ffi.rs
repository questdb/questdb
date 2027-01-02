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

//! The entry points of a [`Pipeline`], bound through `java.lang.foreign` (see
//! [`crate::kernel::boundary`]).
//!
//! Every address is an `i64` in Java. What Rust relies on beyond it:
//!
//! - *Steps.* Java describes them for each call. A program's state, a probe and the build of its
//!   join are those of the thread and the execution, as for the calls of
//!   [`crate::kernel::expr`] and [`crate::kernel::join`].
//! - *Input.* The columns of a batch, and what they point at, stay until the call that returns
//!   [`Progress::NeedsInput`] or [`Progress::Failed`], and until Java has read its output.
//! - *Output.* As for a join. One that Java keeps past the next call says so with `is_kept`.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::QdbAllocator;
use crate::kernel::boundary::{assert_layout, call, free_handle, live, live_mut, non_negative};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::output::Lifetime;
use crate::kernel::expr::state::State;
use crate::kernel::group::{GroupDriver, Grouping};
use crate::kernel::held::{excess_of, make, size, values_at, Held, Shared};
use crate::kernel::join::{EitherBuild, EitherProbe};
use crate::kernel::lists::Renew;
use crate::kernel::pipeline::few::{CopyOutcome, FewRows};
use crate::kernel::pipeline::{Pipeline, Sizing, Step, Use};
#[cfg(doc)]
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::runtime_filter::ffi::live_filter;
use crate::kernel::runtime_filter::RuntimeFilter;
use std::mem::size_of;

const CONTEXT: &str = "native pipeline";

/// A [`Step`], as Java writes it.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct StepDesc {
    /// 0 [`Step::Filter`], 1 [`Step::Project`], 2 [`Step::Probe`], 3 [`Step::DynamicFilter`],
    /// 4 [`Step::FilterCount`], and 5 [`Step::GroupPush`].
    pub kind: i64,
    /// The state of the program, that of the residual for a probe, non-null for backward tokens
    /// on `kind == 5`, or null.
    pub state: *mut State,
    /// Scratch byte share for expression steps, or `first_token` for `kind == 5`.
    pub share: i64,
    /// Column indices for `kind == 1|2|3`, or `*const u8` lasting flags for `kind == 5`.
    pub columns: *const i32,
    pub column_count: i64,
    /// For `kind == 2`, `*mut Held<EitherProbe>`; for `kind == 5`, `*mut Held<GroupDriver>`.
    pub probe: *mut Held<EitherProbe>,
    /// For `kind == 2`, `*const Held<EitherBuild>`; for `kind == 3`, `*const Shared<RuntimeFilter>`;
    /// for `kind == 5`, `*const Held<Grouping>`.
    pub build: *const Held<EitherBuild>,
}

// NativePipelines.java writes or reads it at these places.
assert_layout!(
    StepDesc,
    56,
    kind = 0,
    state = 8,
    share = 16,
    columns = 24,
    column_count = 32,
    probe = 40,
    build = 48
);

impl StepDesc {
    /// # Safety
    /// Each address is null or that of what its field says, which no one else uses for `'a`.
    unsafe fn step<'a>(&self) -> KernelResult<Step<'a>> {
        // SAFETY: forwarded to the caller, in this block.
        unsafe {
            if self.kind == 5 {
                let lasting = if self.columns.is_null() {
                    &[]
                } else {
                    values_at(self.columns.cast::<u8>(), self.column_count, "lasting")?
                };
                return Ok(Step::GroupPush {
                    grouping: &live(self.build.cast::<Held<Grouping>>(), "grouping")?.value,
                    driver: &mut live_mut(self.probe.cast::<Held<GroupDriver>>(), "group driver")?
                        .value,
                    lasting,
                    first_token: self.share as u64,
                    is_backward: !self.state.is_null(),
                });
            }
            let share = size(self.share, "share")?;
            let columns = values_at(self.columns, self.column_count, "column")?;
            Ok(match self.kind {
                0 => Step::Filter { state: live_mut(self.state, "state")?, share },
                1 => Step::Project { state: self.state.as_mut(), share, columns },
                2 => Step::Probe {
                    probe: &mut live_mut(self.probe, "probe driver")?.value,
                    build: &live(self.build, "build")?.value,
                    residual: self.state.as_mut(),
                    columns,
                },
                3 => {
                    let filter = live_filter(self.build.cast::<Shared<RuntimeFilter>>())?;
                    if columns.iter().any(|&c| c < 0) {
                        return Err(KernelError::invalid("key column index is negative"));
                    }
                    // SAFETY: all elements in `columns` are validated non-negative; `i32` and
                    // `u32` have identical size and alignment.
                    let key_columns =
                        std::slice::from_raw_parts(columns.as_ptr().cast::<u32>(), columns.len());
                    Step::DynamicFilter { filter, key_columns }
                }
                4 => Step::FilterCount { state: live_mut(self.state, "state")?, share },
                kind => return Err(KernelError::invalid(format!("no step {kind}"))),
            })
        }
    }
}

/// Makes the pipeline of one driver.
#[no_mangle]
pub extern "C" fn qdb_pipeline_create(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes the allocator of the execution, which outlives the pipeline.
    let run = || unsafe {
        make(allocator, allocator, |_, allocator| {
            Ok(Pipeline::new(allocator))
        })
    };
    call(CONTEXT, run)
}

/// See [`Pipeline::begin`].
#[no_mangle]
pub extern "C" fn qdb_pipeline_begin(
    pipeline: *mut Held<Pipeline>,
    columns: *const ColumnDesc,
    column_count: i64,
    rows: i64,
    steps: i64,
    batch_bytes: i64,
    is_first: i64,
) -> i64 {
    // SAFETY: the thread owns the pipeline, and the columns stay until the batch is done.
    let run = || unsafe {
        let columns = values_at(columns, column_count, "column")?;
        let rows = non_negative(rows, "row count")? as usize;
        let pipeline = &mut live_mut(pipeline, "pipeline")?.value;
        let bytes = size(batch_bytes, "batch size")?;
        let sizing = Sizing { bytes, is_first: is_first != 0 };
        pipeline.begin(columns, rows, size(steps, "step count")?, sizing)
    };
    call(CONTEXT, run)
}

/// See [`Pipeline::next`]. Returns the code of the [`Progress`].
#[no_mangle]
pub extern "C" fn qdb_pipeline_next(
    pipeline: *mut Held<Pipeline>,
    steps: *const StepDesc,
    step_count: i64,
    is_kept: i64,
    wanted_rows: i64,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the pipeline, what the steps name and the batch, and the input is
    // still there.
    let run = || unsafe {
        let steps = values_at(steps, step_count, "step")?;
        let mut step = |at: usize| match steps.get(at) {
            Some(step) => step.step(),
            None => Err(KernelError::invalid("a pipeline without the step")),
        };
        let lifetime = if is_kept != 0 {
            Lifetime::Values
        } else {
            Lifetime::Batch
        };
        let batch = &mut live_mut(batch, "batch")?.value;
        let pipeline = &mut live_mut(pipeline, "pipeline")?.value;
        let rows = if wanted_rows == i64::MAX {
            usize::MAX
        } else {
            non_negative(wanted_rows, "wanted row count")? as usize
        };
        Ok(pipeline
            .next(&mut step, Use { lifetime, rows }, batch)?
            .code())
    };
    call(CONTEXT, run)
}

/// Ends the execution of a pipeline, which is to free `excess` bytes, see [`Renew`].
#[no_mangle]
pub extern "C" fn qdb_pipeline_renew(pipeline: *mut Held<Pipeline>, excess: i64) -> i64 {
    let run = || -> KernelResult<()> {
        // SAFETY: no thread uses the pipeline of an execution that ended.
        let pipeline = &mut unsafe { live_mut(pipeline, "pipeline") }?.value;
        pipeline.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

/// The size of the [`StepDesc`] that Java writes.
#[no_mangle]
pub extern "C" fn qdb_pipeline_step_size() -> i64 {
    size_of::<StepDesc>() as i64
}

/// Total rows pushed into a trailing [`Step::GroupPush`] during the current input batch.
#[no_mangle]
pub extern "C" fn qdb_pipeline_group_pushed_rows(pipeline: *const Held<Pipeline>) -> i64 {
    // SAFETY: Java owns `pipeline` on the calling thread.
    let run = || unsafe {
        let pipeline = &live(pipeline, "pipeline")?.value;
        Ok(pipeline.group_pushed_rows() as i64)
    };
    call(CONTEXT, run)
}

/// Frees a pipeline that no thread uses any more. The batches that its outputs hold stay.
#[no_mangle]
pub extern "C" fn qdb_pipeline_destroy(pipeline: *mut Held<Pipeline>) {
    // SAFETY: Java destroys a pipeline once.
    unsafe { free_handle(pipeline) }
}

/// Makes a reusable row copier for bounded window-storage release at `BatchLease.accept`.
#[no_mangle]
pub extern "C" fn qdb_row_copier_create(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes the allocator of the execution, which outlives the copier.
    let run = || unsafe {
        make(allocator, allocator, |_, allocator| {
            Ok(FewRows::new(allocator))
        })
    };
    call(CONTEXT, run)
}

/// Copies `rows` rows of `columns` into `batch` if their copied bytes fit within `max_bytes`.
/// Returns 1 when copied, 0 when skipped (budget exceeded, non-copyable column, or OOM).
#[no_mangle]
pub extern "C" fn qdb_row_copier_copy(
    copier: *mut Held<FewRows>,
    columns: *const ColumnDesc,
    column_count: i64,
    rows: i64,
    max_bytes: i64,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: Java owns `copier` and `batch` on the calling thread, and `columns` stay valid
    // during this call.
    let run = || unsafe {
        let copier = &mut live_mut(copier, "row copier")?.value;
        let columns = values_at(columns, column_count, "column")?;
        let rows = non_negative(rows, "row count")? as usize;
        let max_bytes = size(max_bytes, "max bytes")?;
        let batch = &mut live_mut(batch, "batch")?.value;
        let outcome = copier.copy_bounded(columns, rows, max_bytes, batch)?;
        Ok(match outcome {
            CopyOutcome::Copied => 1i64,
            CopyOutcome::Skipped => 0i64,
        })
    };
    call(CONTEXT, run)
}

/// Renews a row copier at the end of an execution, freeing up to `excess` bytes.
#[no_mangle]
pub extern "C" fn qdb_row_copier_renew(copier: *mut Held<FewRows>, excess: i64) -> i64 {
    let run = || -> KernelResult<()> {
        // SAFETY: no thread uses the copier of an execution that ended.
        let copier = &mut unsafe { live_mut(copier, "row copier") }?.value;
        copier.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Frees a row copier that no thread uses any more.
#[no_mangle]
pub extern "C" fn qdb_row_copier_destroy(copier: *mut Held<FewRows>) {
    // SAFETY: Java destroys a copier once.
    unsafe { free_handle(copier) }
}
