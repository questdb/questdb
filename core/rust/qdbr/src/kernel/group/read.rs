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
//! Groups as columns of a batch.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::{FinishStep, States};
use crate::kernel::error::{KernelError, KernelErrorKind, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::vector::OwnedVector;
use crate::kernel::group::hash::{Grouping, PartView};
use crate::kernel::group::inplace::{
    ArgGatherWork, ArgGroupLocation, InPlaceArgGroups, InPlaceStateGroups, LiveReadCursor,
};
use crate::kernel::group::spec::{ArgRowSpec, DirectSingletonOp, GroupSpec};
use crate::kernel::group::table::{address_run, GroupPart};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{
    contiguous_stride, split_id, FailedCells, RowArray, RowBatch, RowFetch, RowLayout,
};
use crate::kernel::simd::Tier;
use crate::kernel::BATCH_ROWS;
use std::sync::Arc;

struct CallColumn {
    call: u32,
    heap: Heap,
    resume: Option<Box<dyn FinishStep, QdbAllocator>>,
    dup_out: Option<OwnedVector>,
}

/// Turns groups into columns of a batch: the keys, then the aggregates. A SYMBOL column has
/// no dictionary: the reader of the batch knows whose keys they are.
pub(crate) struct GroupColumns {
    /// The keys, by their index in the rows that hold them.
    keys: AcVec<u32>,
    /// The calls, by their place in [`GroupSpec::results`], each with memory where a result may lie
    /// until the batch is read and optional resumable finalize state for bounded steps.
    calls: AcVec<CallColumn>,
    /// Reusable buffer of non-zero duplicate state addresses for direct singleton emission.
    dup_states: AcVec<u64>,
    /// Reusable empty cell-error collector for finishing infallible duplicate states.
    dup_errors: CellErrors,
    /// Next aggregate call index to write while resuming a bounded `Progress::NotDone` batch.
    write_next_call: usize,
    /// Next aggregate call index to prepare before writing a bounded `fetch_step` batch.
    prepare_next_call: usize,
    /// Whether keys have already been gathered into the current output batch.
    has_written_keys: bool,
    /// No cell of a key failed: the row did.
    no_errors: FailedCells,
}

impl Renew for GroupColumns {
    fn renew(&mut self, excess: &mut Excess) {
        self.reset_write_progress();
        self.dup_states.renew(excess);
        self.dup_errors.renew(excess);
        self.calls.iter_mut().for_each(|col| {
            col.heap.renew(excess);
            if let Some(dup_out) = &mut col.dup_out {
                dup_out.renew(excess);
            }
        });
    }
}

impl GroupColumns {
    /// The columns at `picked` among those of the result, or all of them.
    pub fn new(
        spec: &GroupSpec,
        picked: Option<&[u32]>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let is_picked =
            |column: usize| picked.is_none_or(|picked| picked.contains(&(column as u32)));
        let fields = spec.keys.as_ref().map_or(&[][..], |key| &key.fields);
        let mut keys = AcVec::with_capacity_in(fields.len(), allocator.clone())?;
        let own = fields.iter().enumerate().filter(|(at, _)| is_picked(*at));
        keys.extend(own.map(|(_, &field)| field))?;
        let mut calls = AcVec::with_capacity_in(spec.results.len(), allocator.clone())?;
        let own = (0..spec.results.len()).filter(|call| is_picked(fields.len() + call));
        calls.extend(own.map(|call| CallColumn {
            call: call as u32,
            heap: Heap::new(allocator.clone()),
            resume: None,
            dup_out: None,
        }))?;
        Ok(Self {
            keys,
            calls,
            dup_states: AcVec::new_in(allocator.clone()),
            dup_errors: CellErrors::new(allocator.clone()),
            write_next_call: 0,
            prepare_next_call: 0,
            has_written_keys: false,
            no_errors: FailedCells::new(allocator),
        })
    }

    pub fn has_no_keys(&self) -> bool {
        self.keys.is_empty()
    }

    pub fn has_no_calls(&self) -> bool {
        self.calls.is_empty()
    }

    /// Whether every projected aggregate call supports direct zero-state singleton emission from
    /// compact argument rows (bypassing `ArgGatherWork::materialize_singletons` completely).
    pub fn has_direct_singletons(&self, spec: &GroupSpec) -> bool {
        !self.calls.is_empty()
            && self
                .calls
                .iter()
                .all(|col| spec.results[col.call as usize].direct_singleton.is_some())
    }

    pub fn clear_heaps(&mut self) {
        for col in self.calls.iter_mut() {
            col.heap.clear(true);
        }
    }

    pub fn is_write_in_progress(&self) -> bool {
        self.has_written_keys
            || self.write_next_call > 0
            || self.prepare_next_call > 0
            || self.calls.iter().any(|col| col.resume.is_some())
    }

    pub fn reset_write_progress(&mut self) {
        self.write_next_call = 0;
        self.prepare_next_call = 0;
        self.has_written_keys = false;
        for col in self.calls.iter_mut() {
            col.resume = None;
        }
    }

    /// Adds the columns of the groups whose keys and states lie at `keys` and `states` to
    /// `batch`. With `is_far` the keys lie apart, see [`RowBatch::gather`].
    ///
    /// # Safety
    /// The addresses are those of groups of `spec` that no one writes.
    pub unsafe fn write(
        &mut self,
        spec: &GroupSpec,
        keys: &[u64],
        states: &[u64],
        is_far: bool,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        self.reset_write_progress();
        if let Some(key) = spec.keys.as_ref().filter(|_| !self.keys.is_empty()) {
            let failed = &self.no_errors;
            // SAFETY: forwarded to the caller.
            unsafe { batch.gather(&key.layout, &self.keys, keys, &[], failed, is_far) }?;
        }
        for col in self.calls.iter_mut() {
            let results = &spec.results[col.call as usize];
            let aggregation = spec.aggregations.get(results.aggregation as usize);
            let aggregation =
                aggregation.ok_or_else(|| KernelError::invalid("the results of no aggregation"))?;
            batch.compute(results.ty, 0, |out, errors| {
                // SAFETY: forwarded to the caller.
                let groups = unsafe { States::new(states, aggregation.offset) };
                results.located(match &results.finish {
                    Some(finish) => finish.finish(groups, out, &mut col.heap, errors),
                    None => aggregation
                        .aggregate
                        .finish(groups, out, &mut col.heap, errors),
                })
            })?;
        }
        Ok(())
    }

    /// Bounded cooperative version of [`GroupColumns::write`]. Returns `Ok(true)` once all columns
    /// have been written to `batch`, or `Ok(false)` when a long aggregate finalizer yielded so the
    /// caller can check cancellation and resume with the same `keys`, `states`, and `batch`.
    ///
    /// # Safety
    /// The addresses are those of groups of `spec` that no one writes.
    pub unsafe fn write_step(
        &mut self,
        spec: &GroupSpec,
        keys: &[u64],
        states: &[u64],
        is_far: bool,
        batch: &mut RowBatch,
    ) -> KernelResult<bool> {
        // SAFETY: forwarded to the caller.
        unsafe { self.write_step_with_layout(spec, None, keys, states, is_far, batch) }
    }

    /// Like [`GroupColumns::write_step`], with an optional `key_layout` override (used when
    /// gathering keys directly from G-1/G-3 hashless compact pair argument rows).
    ///
    /// # Safety
    /// The addresses in `keys` match `key_layout.unwrap_or(&spec.key()?.layout)` and those in
    /// `states` are valid aggregate states of `spec` that no one writes.
    pub unsafe fn write_step_with_layout(
        &mut self,
        spec: &GroupSpec,
        key_layout: Option<&RowLayout>,
        keys: &[u64],
        states: &[u64],
        is_far: bool,
        batch: &mut RowBatch,
    ) -> KernelResult<bool> {
        if !self.has_written_keys {
            if let Some(key) = spec.keys.as_ref().filter(|_| !self.keys.is_empty()) {
                let layout = key_layout.unwrap_or(&key.layout);
                let failed = &self.no_errors;
                // SAFETY: forwarded to the caller.
                unsafe { batch.gather(layout, &self.keys, keys, &[], failed, is_far) }?;
            }
            self.has_written_keys = true;
        }
        while self.write_next_call < self.calls.len() {
            let col = &mut self.calls[self.write_next_call];
            let results = &spec.results[col.call as usize];
            let aggregation = spec.aggregations.get(results.aggregation as usize);
            let aggregation =
                aggregation.ok_or_else(|| KernelError::invalid("the results of no aggregation"))?;
            // SAFETY: forwarded to the caller.
            let groups = unsafe { States::new(states, aggregation.offset) };
            let ready = results.located(match &results.finish {
                Some(finish) => finish.prepare_finish_step(groups, &mut col.heap, &mut col.resume),
                None => aggregation.aggregate.prepare_finish_step(
                    groups,
                    &mut col.heap,
                    &mut col.resume,
                ),
            })?;
            if !ready {
                return Ok(false);
            }
            batch.compute(results.ty, 0, |out, errors| {
                results.located(match &results.finish {
                    Some(finish) => finish.complete_finish_step(
                        groups,
                        out,
                        &mut col.heap,
                        errors,
                        &mut col.resume,
                    ),
                    None => aggregation.aggregate.complete_finish_step(
                        groups,
                        out,
                        &mut col.heap,
                        errors,
                        &mut col.resume,
                    ),
                })
            })?;
            self.write_next_call += 1;
        }
        self.write_next_call = 0;
        self.has_written_keys = false;
        Ok(true)
    }

    /// Zero-state direct emission of keys and fixed-width aggregates from [`InPlaceArgGroups`]
    /// rows: singletons (`states[i] == 0`) compute final outputs straight from `arg_addrs[i]`
    /// without allocating or updating temporary aggregate states; only the `batch_dup_count`
    /// non-zero duplicate states run `finish`.
    ///
    /// # Safety
    /// Every address in `arg_addrs` points to a readable compact arg row of `arg_row` matching
    /// `key_layout.unwrap_or(&spec.key()?.layout)`, and every non-zero address in `states` points
    /// to a valid finalized state row of `spec` (`arg_addrs.len() == states.len()`).
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn write_inplace_arg_direct(
        &mut self,
        spec: &GroupSpec,
        arg_row: &ArgRowSpec,
        key_layout: Option<&RowLayout>,
        arg_addrs: &[u64],
        states: &[u64],
        batch_dup_count: usize,
        reads_keys: bool,
        is_far: bool,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        debug_assert_eq!(arg_addrs.len(), states.len());
        self.reset_write_progress();
        if reads_keys {
            if let Some(key) = spec.keys.as_ref().filter(|_| !self.keys.is_empty()) {
                let layout = key_layout.unwrap_or(&key.layout);
                let failed = &self.no_errors;
                // SAFETY: forwarded to the caller.
                unsafe { batch.gather(layout, &self.keys, arg_addrs, &[], failed, is_far) }?;
            }
        }
        if self.calls.is_empty() {
            return Ok(());
        }
        let rows = states.len();
        if batch_dup_count > 0 && !spec.is_sole_count_star {
            self.dup_states.clear();
            self.dup_states.reserve(batch_dup_count)?;
            for &addr in states {
                if addr != 0 {
                    self.dup_states.push(addr)?;
                }
            }
            debug_assert_eq!(self.dup_states.len(), batch_dup_count);
        }
        let allocator = self.dup_states.allocator().clone();
        for col in self.calls.iter_mut() {
            let results = &spec.results[col.call as usize];
            let op = results
                .direct_singleton
                .ok_or_else(|| KernelError::invalid("call without direct singleton evaluator"))?;
            if op == DirectSingletonOp::ConstOne && spec.is_sole_count_star {
                batch.compute(results.ty, 0, |out, _errors| {
                    let dst: &mut [i64] = out.dense(rows)?;
                    // For sole `COUNT(*)`, `states` carries the direct `u64` count values from
                    // `InPlaceArgGroups::arg_counts` (zero pointer dereferences, branchless).
                    for (d, &cnt) in dst.iter_mut().zip(states.iter()) {
                        *d = cnt as i64;
                    }
                    Ok(())
                })?;
                continue;
            }
            if batch_dup_count > 0 {
                let aggregation = spec
                    .aggregations
                    .get(results.aggregation as usize)
                    .ok_or_else(|| KernelError::invalid("the results of no aggregation"))?;
                let width = results
                    .ty
                    .vector_width()
                    .ok_or_else(|| KernelError::invalid("direct singleton result width"))?;
                let dup_out = match &mut col.dup_out {
                    Some(v) => v,
                    none => none.insert(OwnedVector::new(width, allocator.clone())),
                };
                dup_out.vector_mut().clear();
                self.dup_errors.clear();
                // SAFETY: `self.dup_states` contains strictly non-zero valid state rows of `spec`.
                let groups = unsafe { States::new(&self.dup_states, aggregation.offset) };
                results.located(match &results.finish {
                    Some(finish) => {
                        finish.finish(groups, dup_out, &mut col.heap, &mut self.dup_errors)
                    }
                    None => aggregation.aggregate.finish(
                        groups,
                        dup_out,
                        &mut col.heap,
                        &mut self.dup_errors,
                    ),
                })?;
            }
            let dup_vec = col.dup_out.as_ref();
            batch.compute(results.ty, 0, |out, _errors| {
                // SAFETY: forwarded to the caller; `dup_vec` holds `batch_dup_count` values.
                unsafe {
                    emit_direct_singleton_col(
                        op,
                        arg_row,
                        arg_addrs,
                        states,
                        batch_dup_count,
                        dup_vec,
                        out,
                    )
                }
            })?;
        }
        Ok(())
    }

    /// Advances bounded cooperative preparation for all aggregate calls without touching `batch`.
    /// Returns `Ok(true)` once every call is ready for [`GroupColumns::complete_prepared`], or
    /// `Ok(false)` when a long aggregate finalizer yielded so the caller can check cancellation
    /// and resume with the same `states`.
    ///
    /// # Safety
    /// The addresses in `states` are those of groups of `spec` that no one writes (or `0` for
    /// singleton `COUNT(*)` groups when `has_zero_count_one` is true).
    pub unsafe fn prepare_step(
        &mut self,
        spec: &GroupSpec,
        states: &[u64],
        has_zero_count_one: bool,
    ) -> KernelResult<bool> {
        if has_zero_count_one && spec.is_sole_count_star {
            return Ok(true);
        }
        while self.prepare_next_call < self.calls.len() {
            let col = &mut self.calls[self.prepare_next_call];
            let results = &spec.results[col.call as usize];
            let aggregation = spec.aggregations.get(results.aggregation as usize);
            let aggregation =
                aggregation.ok_or_else(|| KernelError::invalid("the results of no aggregation"))?;
            // SAFETY: forwarded to the caller.
            let groups = unsafe { States::new(states, aggregation.offset) };
            let ready = results.located(match &results.finish {
                Some(finish) => finish.prepare_finish_step(groups, &mut col.heap, &mut col.resume),
                None => aggregation.aggregate.prepare_finish_step(
                    groups,
                    &mut col.heap,
                    &mut col.resume,
                ),
            })?;
            if !ready {
                return Ok(false);
            }
            self.prepare_next_call += 1;
        }
        Ok(true)
    }

    /// Emits keys and all aggregate calls prepared by [`GroupColumns::prepare_step`] into `batch`.
    ///
    /// # Safety
    /// The addresses in `keys` and `states` are those of groups of `spec` that no one writes,
    /// and `prepare_step` returned `Ok(true)` for the same `states`.
    pub unsafe fn complete_prepared(
        &mut self,
        spec: &GroupSpec,
        keys: &[u64],
        states: &[u64],
        has_zero_count_one: bool,
        is_far: bool,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        self.prepare_next_call = 0;
        if let Some(key) = spec.keys.as_ref().filter(|_| !self.keys.is_empty()) {
            let failed = &self.no_errors;
            // SAFETY: forwarded to the caller.
            unsafe { batch.gather(&key.layout, &self.keys, keys, &[], failed, is_far) }?;
        }
        if has_zero_count_one && spec.is_sole_count_star {
            for col in self.calls.iter() {
                let results = &spec.results[col.call as usize];
                batch.compute(results.ty, 0, |out, _errors| {
                    let dst: &mut [i64] = out.dense(states.len())?;
                    for (d, &addr) in dst.iter_mut().zip(states.iter()) {
                        // SAFETY: non-zero `addr` holds an `i64` COUNT(*) state at offset 0.
                        *d = if addr == 0 {
                            1
                        } else {
                            unsafe { (addr as *const i64).read_unaligned() }
                        };
                    }
                    Ok(())
                })?;
            }
            return Ok(());
        }
        for col in self.calls.iter_mut() {
            let results = &spec.results[col.call as usize];
            let aggregation = spec.aggregations.get(results.aggregation as usize);
            let aggregation =
                aggregation.ok_or_else(|| KernelError::invalid("the results of no aggregation"))?;
            batch.compute(results.ty, 0, |out, errors| {
                // SAFETY: forwarded to the caller.
                let groups = unsafe { States::new(states, aggregation.offset) };
                results.located(match &results.finish {
                    Some(finish) => finish.complete_finish_step(
                        groups,
                        out,
                        &mut col.heap,
                        errors,
                        &mut col.resume,
                    ),
                    None => aggregation.aggregate.complete_finish_step(
                        groups,
                        out,
                        &mut col.heap,
                        errors,
                        &mut col.resume,
                    ),
                })
            })?;
        }
        Ok(())
    }
}

/// Emits one direct-singleton column into `out` from `arg_addrs` (for `states[i] == 0`) and
/// pre-finished `dup_vec` (for `states[i] != 0`).
///
/// # Safety
/// Every `arg_addrs[i]` points to a readable compact arg row of `arg_row`, and `dup_vec` holds
/// at least `batch_dup_count` finished values matching `op`'s output type when `batch_dup_count > 0`.
unsafe fn emit_direct_singleton_col(
    op: DirectSingletonOp,
    arg_row: &ArgRowSpec,
    arg_addrs: &[u64],
    states: &[u64],
    batch_dup_count: usize,
    dup_vec: Option<&OwnedVector>,
    out: &mut OwnedVector,
) -> KernelResult<()> {
    let rows = states.len();
    macro_rules! emit_typed {
        ($out_ty:ty, $src_ty:ty, $input:expr, |$v:ident| $eval:expr) => {{
            let off = arg_row
                .fields
                .get($input as usize)
                .ok_or_else(|| KernelError::invalid("missing arg field for direct singleton"))?
                .offset as u64;
            let dst: &mut [$out_ty] = out.dense(rows)?;
            if batch_dup_count == 0 {
                if let Some((base, stride)) = contiguous_stride(arg_addrs) {
                    let mut p = base + off;
                    let step = stride as u64;
                    for d in dst.iter_mut() {
                        // SAFETY: contiguous arg rows validated by caller.
                        let $v = unsafe { (p as *const $src_ty).read_unaligned() };
                        *d = $eval;
                        p += step;
                    }
                } else {
                    for (d, &addr) in dst.iter_mut().zip(arg_addrs.iter()) {
                        // SAFETY: `addr + off` holds readable `$src_ty`.
                        let $v = unsafe { ((addr + off) as *const $src_ty).read_unaligned() };
                        *d = $eval;
                    }
                }
            } else {
                let dup_vals: &[$out_ty] = dup_vec
                    .ok_or_else(|| KernelError::invalid("missing finished duplicate values"))?
                    .values()?;
                let mut di = 0usize;
                for i in 0..rows {
                    // SAFETY: `i < rows == dst.len() == states.len() == arg_addrs.len()`.
                    unsafe {
                        let s = *states.get_unchecked(i);
                        if s == 0 {
                            let $v = ((*arg_addrs.get_unchecked(i) + off) as *const $src_ty)
                                .read_unaligned();
                            *dst.get_unchecked_mut(i) = $eval;
                        } else {
                            *dst.get_unchecked_mut(i) = *dup_vals.get_unchecked(di);
                            di += 1;
                        }
                    }
                }
                debug_assert_eq!(di, batch_dup_count);
            }
            Ok(())
        }};
    }

    match op {
        DirectSingletonOp::ConstOne => {
            let dst: &mut [i64] = out.dense(rows)?;
            if batch_dup_count == 0 {
                dst.fill(1);
            } else {
                let dup_vals: &[i64] = dup_vec
                    .ok_or_else(|| KernelError::invalid("missing finished duplicate values"))?
                    .values()?;
                let mut di = 0usize;
                for i in 0..rows {
                    // SAFETY: `i < rows`.
                    unsafe {
                        if *states.get_unchecked(i) == 0 {
                            *dst.get_unchecked_mut(i) = 1;
                        } else {
                            *dst.get_unchecked_mut(i) = *dup_vals.get_unchecked(di);
                            di += 1;
                        }
                    }
                }
                debug_assert_eq!(di, batch_dup_count);
            }
            Ok(())
        }
        DirectSingletonOp::CountChar(input) => {
            emit_typed!(i64, u16, input, |v| i64::from(v != 0))
        }
        DirectSingletonOp::CountI32(input) => {
            emit_typed!(i64, i32, input, |v| i64::from(v != i32::MIN))
        }
        DirectSingletonOp::CountIpv4(input) => {
            emit_typed!(i64, u32, input, |v| i64::from(v != 0))
        }
        DirectSingletonOp::CountI64(input) => {
            emit_typed!(i64, i64, input, |v| i64::from(v != i64::MIN))
        }
        DirectSingletonOp::CountF32(input) => {
            emit_typed!(i64, f32, input, |v| i64::from(v.is_finite()))
        }
        DirectSingletonOp::CountF64(input) => {
            emit_typed!(i64, f64, input, |v| i64::from(v.is_finite()))
        }
        DirectSingletonOp::SumShort(input) => {
            emit_typed!(i64, i16, input, |v| v as i64)
        }
        DirectSingletonOp::SumInt(input) => {
            emit_typed!(i64, i32, input, |v| if v == i32::MIN {
                i64::MIN
            } else {
                v as i64
            })
        }
        DirectSingletonOp::SumLong(input) => {
            emit_typed!(i64, i64, input, |v| v)
        }
        DirectSingletonOp::SumFloat(input) => {
            emit_typed!(f32, f32, input, |v| if v.is_nan() { f32::NAN } else { v })
        }
        DirectSingletonOp::SumDouble(input) => {
            emit_typed!(f64, f64, input, |v| if v.is_nan() { f64::NAN } else { v })
        }
        DirectSingletonOp::AvgShort(input) => {
            emit_typed!(f64, i16, input, |v| v as f64)
        }
        DirectSingletonOp::AvgInt(input) => {
            emit_typed!(f64, i32, input, |v| if v == i32::MIN {
                f64::NAN
            } else {
                v as f64
            })
        }
        DirectSingletonOp::AvgLong(input) => {
            emit_typed!(f64, i64, input, |v| if v == i64::MIN {
                f64::NAN
            } else {
                v as f64
            })
        }
        DirectSingletonOp::AvgDouble(input) => {
            emit_typed!(f64, f64, input, |v| if v.is_nan() { f64::NAN } else { v })
        }
        DirectSingletonOp::ExtremeCopy { input, width: 2 } => {
            emit_typed!(u16, u16, input, |v| v)
        }
        DirectSingletonOp::ExtremeCopy { input, width: 4 } => {
            emit_typed!(u32, u32, input, |v| v)
        }
        DirectSingletonOp::ExtremeCopy { input, .. } => {
            emit_typed!(u64, u64, input, |v| v)
        }
        DirectSingletonOp::ExtremeF32(input) => {
            emit_typed!(f32, f32, input, |v| if v.is_finite() {
                v
            } else {
                f32::NAN
            })
        }
        DirectSingletonOp::ExtremeF64(input) => {
            emit_typed!(f64, f64, input, |v| if v.is_finite() {
                v
            } else {
                f64::NAN
            })
        }
    }
}

/// Reads the result of a hash GROUP BY: its parts, one after the other, or groups of any parts by
/// their ids. One per thread.
pub struct GroupReader {
    spec: Arc<GroupSpec, QdbAllocator>,
    tier: Tier,
    columns: GroupColumns,
    keys: AcVec<u64>,
    states: AcVec<u64>,
    /// The part, and the groups of it that a batch returned.
    part: Option<(usize, usize)>,
    /// Whether `keys` and `states` are populated for a yielded [`GroupReader::fetch_step`] call.
    has_pending_fetch: bool,
    /// When true, copy external VARCHAR texts into each output batch so batches stay valid after
    /// the grouping is renewed or restarted per morsel.
    keeps_texts: bool,
    /// Lazily allocated scratch for materializing G-1/G-3 singleton argument-row states.
    arg_work: Option<Box<ArgGatherWork, QdbAllocator>>,
    /// Lazily allocated normalized key scratch for random `fetch_step` over hashless compact pairs.
    fetch_key_scratch: Option<RowArray>,
    /// Reusable count-state backing buffer for random `fetch_step` over flat-counted sole `COUNT(*)`.
    fetch_count_scratch: AcVec<i64>,
    /// Empty reusable slot vector for `collect_arg_range_cursor` when no singleton states are computed.
    empty_slots: AcVec<(usize, u64)>,
    /// O(1) sequential cursor for reading [`InPlaceStateGroups`] / [`InPlaceArgGroups`] partitions.
    inplace_cursor: Option<LiveReadCursor>,
}

impl Renew for GroupReader {
    fn renew(&mut self, excess: &mut Excess) {
        self.columns.renew(excess);
        self.keys.renew(excess);
        self.states.renew(excess);
        self.part = None;
        self.has_pending_fetch = false;
        if let Some(work) = &mut self.arg_work {
            work.renew(excess);
            if excess.takes(size_of::<ArgGatherWork>()) {
                self.arg_work = None;
            }
        }
        if let Some(scratch) = &mut self.fetch_key_scratch {
            scratch.renew(excess);
            if excess.takes(size_of::<RowArray>()) {
                self.fetch_key_scratch = None;
            }
        }
        self.fetch_count_scratch.renew(excess);
        self.empty_slots.renew(excess);
        self.inplace_cursor = None;
    }
}

impl GroupReader {
    /// A reader of the columns at `picked` among those of the result, or of all of them.
    pub fn new(
        spec: Arc<GroupSpec, QdbAllocator>,
        picked: Option<&[u32]>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            columns: GroupColumns::new(&spec, picked, allocator)?,
            spec,
            tier: Tier::detect(),
            keys: AcVec::new_in(allocator.clone()),
            states: AcVec::new_in(allocator.clone()),
            part: None,
            has_pending_fetch: false,
            keeps_texts: false,
            arg_work: None,
            fetch_key_scratch: None,
            fetch_count_scratch: AcVec::new_in(allocator.clone()),
            empty_slots: AcVec::new_in(allocator.clone()),
            inplace_cursor: None,
        })
    }

    /// Configures whether output batches copy external VARCHAR texts into their own arena.
    pub fn set_keep_texts(&mut self, keeps_texts: bool) {
        self.keeps_texts = keeps_texts;
    }

    /// Begins the part `part` of a result.
    pub fn begin(&mut self, part: usize) {
        self.columns.reset_write_progress();
        self.has_pending_fetch = false;
        self.inplace_cursor = None;
        self.part = Some((part, 0));
    }

    /// Returns the index of the active part started by [`GroupReader::begin`].
    pub(crate) fn active_part(&self) -> KernelResult<usize> {
        self.part
            .map(|(index, _)| index)
            .ok_or_else(|| KernelError::invalid("a reader of groups without a part"))
    }

    /// Writes the next groups of the part to `batch`: the keys, then the aggregates. Any
    /// number of readers may read any parts at once, but only one at a time reads a group whose
    /// aggregates keep memory for it: they put that in order to compute the result.
    ///
    /// # Safety
    /// The memory of the texts that the aggregates kept the address of is still there, and the
    /// grouping stays for as long as the batch is read.
    pub unsafe fn next(
        &mut self,
        grouping: &Grouping,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        loop {
            // SAFETY: forwarded to the caller.
            let progress = unsafe { self.next_step(grouping, batch) }?;
            if progress != Progress::NotDone {
                return Ok(progress);
            }
        }
    }

    /// Bounded cooperative version of [`GroupReader::next`]. May return [`Progress::NotDone`]
    /// while finalizing a large aggregate state (such as `mode()` with many distinct values);
    /// the caller checks cancellation and calls again with the same `grouping` and `batch`.
    ///
    /// # Safety
    /// As for [`GroupReader::next`].
    pub unsafe fn next_step(
        &mut self,
        grouping: &Grouping,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        let index = self
            .part
            .ok_or_else(|| KernelError::invalid("a reader of groups without a part"))?
            .0;
        match grouping.part_view(index)? {
            PartView::Contiguous(part) => {
                let part = GroupPart {
                    run: part.run,
                    first: part.first,
                    groups: part.groups,
                };
                // SAFETY: forwarded to the caller.
                unsafe { self.next_part_step(&grouping.spec, part, batch) }
            }
            PartView::InPlaceState(in_place) => {
                // SAFETY: forwarded to the caller.
                unsafe { self.next_inplace_state_step(&grouping.spec, in_place, batch) }
            }
            PartView::InPlaceArg(in_place) => {
                // SAFETY: forwarded to the caller.
                unsafe { self.next_inplace_arg_step(&grouping.spec, in_place, batch) }
            }
        }
    }

    unsafe fn next_inplace_state_step(
        &mut self,
        spec: &Arc<GroupSpec, QdbAllocator>,
        in_place: &InPlaceStateGroups,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        if !Arc::ptr_eq(&self.spec, spec) {
            return Err(KernelError::invalid("a reader of another GROUP BY"));
        }
        let (index, from) = self
            .part
            .ok_or_else(|| KernelError::invalid("a reader of groups without a part"))?;
        let total = in_place.len();
        let rows = BATCH_ROWS.min(total - from.min(total));
        if !self.columns.is_write_in_progress() {
            let reads_keys = self.spec.keys.is_some() && !self.columns.keys.is_empty();
            let reads_calls = !self.columns.calls.is_empty();
            let collected = in_place.collect_range_cursor(
                from,
                rows,
                reads_keys,
                reads_calls,
                &mut self.inplace_cursor,
                &mut self.keys,
                &mut self.states,
            )?;
            debug_assert_eq!(collected, rows);
            batch.clear();
        }
        // SAFETY: `in_place` buffers are complete and read-only; forwarded to caller.
        let done = match unsafe {
            self.columns.write_step_with_layout(
                &self.spec,
                None,
                &self.keys,
                &self.states,
                false,
                batch,
            )
        } {
            Ok(done) => done,
            Err(err) => {
                self.columns.reset_write_progress();
                return Err(err);
            }
        };
        if !done {
            return Ok(Progress::NotDone);
        }
        // SAFETY: forwarded to the caller.
        unsafe {
            if self.keeps_texts {
                batch.keep_texts()?;
                debug_assert!(batch.owns_all_varchar_texts());
            }
        }
        batch.end(rows, None)?;
        self.part = Some((index, from + rows));
        Ok(if from + rows < total {
            Progress::HasOutput
        } else {
            Progress::NeedsInput
        })
    }

    unsafe fn next_inplace_arg_step(
        &mut self,
        spec: &Arc<GroupSpec, QdbAllocator>,
        in_place: &InPlaceArgGroups,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        if !Arc::ptr_eq(&self.spec, spec) {
            return Err(KernelError::invalid("a reader of another GROUP BY"));
        }
        let (index, from) = self
            .part
            .ok_or_else(|| KernelError::invalid("a reader of groups without a part"))?;
        let total = in_place.len();
        let state_live = in_place.state_live_count();
        let reads_keys = self.spec.keys.is_some() && !self.columns.keys.is_empty();
        let reads_calls = !self.columns.calls.is_empty();
        let (rows, key_layout): (usize, Option<&RowLayout>) = if from < state_live {
            let rows = BATCH_ROWS.min(state_live - from);
            if !self.columns.is_write_in_progress() {
                let collected = in_place.collect_state_range_cursor(
                    from,
                    rows,
                    reads_keys,
                    reads_calls,
                    &mut self.inplace_cursor,
                    &mut self.keys,
                    &mut self.states,
                )?;
                debug_assert_eq!(collected, rows);
                batch.clear();
            }
            (rows, None)
        } else {
            let arg_from = from.saturating_sub(state_live);
            let rows = BATCH_ROWS.min(in_place.arg_live_count().saturating_sub(arg_from));
            let arg_row =
                self.spec.arg_row.as_ref().ok_or_else(|| {
                    KernelError::invalid("in-place arg partition without ArgRowSpec")
                })?;
            let layout = if in_place.is_hashless_pair() {
                arg_row.compact_key_layout.as_ref()
            } else {
                None
            };
            let is_direct_singletons =
                reads_calls && rows > 0 && self.columns.has_direct_singletons(&self.spec);
            if is_direct_singletons {
                let (collected, batch_dups) = in_place.collect_arg_range_cursor(
                    arg_from,
                    rows,
                    true,
                    true,
                    false,
                    &mut self.inplace_cursor,
                    &mut self.keys,
                    &mut self.states,
                    &mut self.empty_slots,
                )?;
                debug_assert_eq!(collected, rows);
                batch.clear();
                // SAFETY: `in_place` buffers stay live for this batch; non-zero `states` point
                // to finalized `dup_states` rows.
                unsafe {
                    self.columns.write_inplace_arg_direct(
                        &self.spec,
                        arg_row,
                        layout,
                        &self.keys,
                        &self.states,
                        batch_dups,
                        reads_keys,
                        false,
                        batch,
                    )?;
                    if self.keeps_texts {
                        batch.keep_texts()?;
                        debug_assert!(batch.owns_all_varchar_texts());
                    }
                }
                batch.end(rows, None)?;
                self.part = Some((index, from + rows));
                return Ok(if from + rows < total {
                    Progress::HasOutput
                } else {
                    Progress::NeedsInput
                });
            }
            if !self.columns.is_write_in_progress() {
                if rows == 0 {
                    if reads_keys {
                        self.keys.clear();
                    }
                    if reads_calls {
                        self.states.clear();
                    }
                } else if reads_calls && !self.spec.aggregations.is_empty() {
                    let allocator = self.keys.allocator().clone();
                    let work =
                        ensure_arg_work(&mut self.arg_work, &self.spec, arg_row, &allocator)?;
                    let (collected, _) = in_place.collect_arg_range_cursor(
                        arg_from,
                        rows,
                        reads_keys,
                        true,
                        true,
                        &mut self.inplace_cursor,
                        &mut self.keys,
                        &mut self.states,
                        &mut work.singleton_slots,
                    )?;
                    debug_assert_eq!(collected, rows);
                    // SAFETY: `in_place` arg buffers stay live for the batch.
                    unsafe {
                        work.materialize_singletons(
                            &self.spec,
                            arg_row,
                            self.tier,
                            &mut self.states,
                        )?;
                    }
                } else {
                    let (collected, _) = in_place.collect_arg_range_cursor(
                        arg_from,
                        rows,
                        reads_keys,
                        false,
                        false,
                        &mut self.inplace_cursor,
                        &mut self.keys,
                        &mut self.states,
                        &mut self.empty_slots,
                    )?;
                    debug_assert_eq!(collected, rows);
                }
                batch.clear();
            }
            (rows, layout)
        };
        // SAFETY: `in_place` buffers and `arg_work.singleton_states` are live and read-only.
        let done = match unsafe {
            self.columns.write_step_with_layout(
                &self.spec,
                key_layout,
                &self.keys,
                &self.states,
                false,
                batch,
            )
        } {
            Ok(done) => done,
            Err(err) => {
                self.columns.reset_write_progress();
                return Err(err);
            }
        };
        if !done {
            return Ok(Progress::NotDone);
        }
        // SAFETY: forwarded to the caller.
        unsafe {
            if self.keeps_texts {
                batch.keep_texts()?;
                debug_assert!(batch.owns_all_varchar_texts());
            }
        }
        batch.end(rows, None)?;
        self.part = Some((index, from + rows));
        Ok(if from + rows < total {
            Progress::HasOutput
        } else {
            Progress::NeedsInput
        })
    }

    /// Writes the next groups of `part`, belonging to `spec`, to `batch`.
    ///
    /// # Safety
    /// As for [`GroupReader::next`], and `part` belongs to `spec`.
    pub(crate) unsafe fn next_part(
        &mut self,
        spec: &Arc<GroupSpec, QdbAllocator>,
        part: GroupPart,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        loop {
            // SAFETY: forwarded to the caller.
            let progress = unsafe { self.next_part_step(spec, part, batch) }?;
            if progress != Progress::NotDone {
                return Ok(progress);
            }
        }
    }

    /// Bounded cooperative step of [`GroupReader::next_part`].
    ///
    /// # Safety
    /// As for [`GroupReader::next_part`].
    pub(crate) unsafe fn next_part_step(
        &mut self,
        spec: &Arc<GroupSpec, QdbAllocator>,
        part: GroupPart,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        if !Arc::ptr_eq(&self.spec, spec) {
            return Err(KernelError::invalid("a reader of another GROUP BY"));
        }
        let (index, from) = self
            .part
            .ok_or_else(|| KernelError::invalid("a reader of groups without a part"))?;
        let rows = BATCH_ROWS.min(part.groups - from.min(part.groups));
        if !self.columns.is_write_in_progress() {
            let (groups, first) = (part.run, part.first + from);
            if self.spec.keys.is_some() && !self.columns.keys.is_empty() {
                self.keys.resize(rows, 0)?;
                address_run(groups.key(first), groups.key_stride, &mut self.keys);
            }
            if !self.columns.calls.is_empty() {
                self.states.resize(rows, 0)?;
                address_run(groups.state(first), groups.state_stride, &mut self.states);
            }
            batch.clear();
        }
        // SAFETY: the groups are complete; the rest is forwarded to the caller.
        let done = match unsafe {
            self.columns
                .write_step(&self.spec, &self.keys, &self.states, false, batch)
        } {
            Ok(done) => done,
            Err(err) => {
                self.columns.reset_write_progress();
                return Err(err);
            }
        };
        if !done {
            return Ok(Progress::NotDone);
        }
        // SAFETY: forwarded to the caller.
        unsafe {
            if self.keeps_texts {
                batch.keep_texts()?;
                debug_assert!(batch.owns_all_varchar_texts());
            }
        }
        batch.end(rows, None)?;
        self.part = Some((index, from + rows));
        Ok(if from + rows < part.groups {
            Progress::HasOutput
        } else {
            Progress::NeedsInput
        })
    }

    /// Writes the groups added to `fetch` to `batch`. The id of a group has its part in place of a
    /// frame, and its place among those that [`GroupReader::next`] returns of the part.
    ///
    /// # Safety
    /// As for [`GroupReader::next`].
    pub unsafe fn fetch(
        &mut self,
        grouping: &Grouping,
        fetch: &mut RowFetch,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        loop {
            // SAFETY: forwarded to the caller.
            let progress = unsafe { self.fetch_step(grouping, fetch, batch) }?;
            if progress != Progress::NotDone {
                return Ok(());
            }
        }
    }

    /// Bounded cooperative version of [`GroupReader::fetch`]. May return [`Progress::NotDone`]
    /// while finalizing a large aggregate state (such as `mode()` with many distinct values);
    /// the caller checks cancellation and calls again with the same `grouping`, `fetch`, and
    /// `batch`. Returns [`Progress::HasOutput`] once the batch is complete.
    ///
    /// # Safety
    /// As for [`GroupReader::next`].
    pub unsafe fn fetch_step(
        &mut self,
        grouping: &Grouping,
        fetch: &mut RowFetch,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        if !Arc::ptr_eq(&self.spec, &grouping.spec) {
            return Err(KernelError::invalid("a reader of another GROUP BY"));
        }
        if self.has_pending_fetch {
            // SAFETY: `self.states` was validated and populated on the first call for this fetch.
            let ready = match unsafe { self.columns.prepare_step(&self.spec, &self.states, false) }
            {
                Ok(ready) => ready,
                Err(err) => {
                    self.has_pending_fetch = false;
                    self.columns.reset_write_progress();
                    return Err(err);
                }
            };
            if !ready {
                return Ok(Progress::NotDone);
            }
            let Self { spec, columns, keys, states, keeps_texts, .. } = self;
            let keeps_texts = *keeps_texts;
            let res = fetch.read_with(batch, |_ids, batch| {
                // SAFETY: all calls are prepared and groups are complete.
                unsafe {
                    columns.complete_prepared(spec, keys, states, false, true, batch)?;
                    if keeps_texts {
                        batch.keep_texts()?;
                        debug_assert!(batch.owns_all_varchar_texts());
                    }
                }
                Ok(())
            });
            self.has_pending_fetch = false;
            if res.is_err() {
                self.columns.reset_write_progress();
            }
            res?;
            return Ok(Progress::HasOutput);
        }

        let Self {
            spec,
            tier,
            columns,
            keys,
            states,
            has_pending_fetch,
            keeps_texts,
            arg_work,
            fetch_key_scratch,
            fetch_count_scratch,
            ..
        } = self;
        let keeps_texts = *keeps_texts;
        let tier = *tier;
        let res = fetch.read_with(batch, |ids, batch| {
            let reads_keys = !columns.keys.is_empty();
            let reads_calls = !columns.calls.is_empty();
            if reads_keys {
                keys.resize(ids.len(), 0)?;
            }
            if reads_calls {
                states.resize(ids.len(), 0)?;
            }
            if let Some(work) = arg_work.as_deref_mut() {
                work.singleton_slots.clear();
            }
            let mut has_scratch_keys = false;
            let mut has_scratch_counts = false;
            let mut has_zero_count_one = false;
            let allocator = keys.allocator().clone();
            for (at, &id) in ids.iter().enumerate() {
                let (part_idx, group) = split_id(id);
                match grouping.part_view(part_idx)? {
                    PartView::Contiguous(part) => {
                        if group >= part.groups {
                            return Err(KernelError::invalid(format!(
                                "group {group} of {} of a part",
                                part.groups
                            )));
                        }
                        if reads_keys {
                            keys[at] = part.run.key(part.first + group);
                        }
                        if reads_calls {
                            let state = part.run.state(part.first + group);
                            states[at] = state;
                            prefetch_read(state as *const u8);
                        }
                    }
                    PartView::InPlaceState(in_place) => {
                        let Some((key_addr, state_addr)) = in_place.locate(group) else {
                            return Err(KernelError::invalid(format!(
                                "group {group} of {} of a part",
                                in_place.len()
                            )));
                        };
                        if reads_keys {
                            keys[at] = key_addr;
                        }
                        if reads_calls {
                            states[at] = state_addr;
                            prefetch_read(state_addr as *const u8);
                        }
                    }
                    PartView::InPlaceArg(in_place) => {
                        let Some(loc) = in_place.locate_group(group) else {
                            return Err(KernelError::invalid(format!(
                                "group {group} of {} of a part",
                                in_place.len()
                            )));
                        };
                        let copy_compact_key = |arg_addr: u64,
                                                scratch_opt: &mut Option<RowArray>,
                                                has_scratch: &mut bool|
                         -> KernelResult<u64> {
                            if !in_place.is_hashless_pair() {
                                return Ok(arg_addr);
                            }
                            let scratch = match scratch_opt {
                                Some(s) => s,
                                none => none.insert(RowArray::new(spec.key_size(), &allocator)?),
                            };
                            if !*has_scratch {
                                scratch.clear();
                                scratch.extend(ids.len())?;
                                *has_scratch = true;
                            }
                            let dst = scratch.row(at);
                            // SAFETY: `arg_addr` holds a 16-byte compact pair at `0..16`,
                            // `dst` has `spec.key_size() >= 24` bytes so `dst + 8..24` matches `&key.layout`.
                            unsafe {
                                let pair = (arg_addr as *const [u64; 2]).read_unaligned();
                                (dst as *mut [u64; 3]).write_unaligned([0, pair[0], pair[1]]);
                            }
                            Ok(dst)
                        };
                        match loc {
                            ArgGroupLocation::State { key_addr, state_addr } => {
                                if reads_keys {
                                    keys[at] = key_addr;
                                }
                                if reads_calls {
                                    states[at] = state_addr;
                                    prefetch_read(state_addr as *const u8);
                                }
                            }
                            ArgGroupLocation::DupArg { arg_addr, state_addr } => {
                                if reads_keys {
                                    keys[at] = copy_compact_key(
                                        arg_addr,
                                        fetch_key_scratch,
                                        &mut has_scratch_keys,
                                    )?;
                                }
                                if reads_calls {
                                    states[at] = state_addr;
                                    prefetch_read(state_addr as *const u8);
                                }
                            }
                            ArgGroupLocation::CountedArg { arg_addr, count } => {
                                if reads_keys {
                                    keys[at] = copy_compact_key(
                                        arg_addr,
                                        fetch_key_scratch,
                                        &mut has_scratch_keys,
                                    )?;
                                }
                                if reads_calls {
                                    if count == 1 {
                                        states[at] = 0;
                                        has_zero_count_one = true;
                                    } else {
                                        if !has_scratch_counts {
                                            fetch_count_scratch.resize(ids.len(), 0)?;
                                            has_scratch_counts = true;
                                        }
                                        fetch_count_scratch[at] = count as i64;
                                        // SAFETY: `fetch_count_scratch` is sized once to `ids.len()`
                                        // and stays allocated for the entire fetch call.
                                        states[at] =
                                            unsafe { fetch_count_scratch.as_ptr().add(at) } as u64;
                                    }
                                }
                            }
                            ArgGroupLocation::SingletonArg { arg_addr } => {
                                if reads_keys {
                                    keys[at] = copy_compact_key(
                                        arg_addr,
                                        fetch_key_scratch,
                                        &mut has_scratch_keys,
                                    )?;
                                }
                                if reads_calls {
                                    if spec.is_sole_count_star {
                                        states[at] = 0;
                                        has_zero_count_one = true;
                                    } else if spec.aggregations.is_empty() {
                                        states[at] = 0;
                                    } else {
                                        let arg_row = spec.arg_row.as_ref().ok_or_else(|| {
                                            KernelError::invalid(
                                                "in-place arg partition without ArgRowSpec",
                                            )
                                        })?;
                                        let work =
                                            ensure_arg_work(arg_work, spec, arg_row, &allocator)?;
                                        work.singleton_slots.push((at, arg_addr))?;
                                        states[at] = 0;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            if reads_calls {
                if let (Some(work), Some(arg_row)) =
                    (arg_work.as_deref_mut(), spec.arg_row.as_ref())
                {
                    if !work.singleton_slots.is_empty() {
                        // SAFETY: every queued `arg_addr` lives in `grouping` for this call.
                        unsafe {
                            work.materialize_singletons(spec, arg_row, tier, states)?;
                        }
                    }
                }
            }
            columns.reset_write_progress();
            // SAFETY: the groups are complete; the rest is forwarded to the caller.
            let ready = unsafe { columns.prepare_step(spec, states, has_zero_count_one) }?;
            if !ready {
                *has_pending_fetch = true;
                return Err(KernelError::cut(0));
            }
            // SAFETY: all calls are prepared and groups are complete.
            unsafe {
                columns.complete_prepared(spec, keys, states, has_zero_count_one, true, batch)?;
                if keeps_texts {
                    batch.keep_texts()?;
                    debug_assert!(batch.owns_all_varchar_texts());
                }
            }
            Ok(())
        });
        match res {
            Ok(()) => Ok(Progress::HasOutput),
            Err(err) if self.has_pending_fetch && matches!(err.kind(), KernelErrorKind::Cut) => {
                Ok(Progress::NotDone)
            }
            Err(err) => {
                self.has_pending_fetch = false;
                self.columns.reset_write_progress();
                Err(err)
            }
        }
    }
}

fn ensure_arg_work<'a>(
    slot: &'a mut Option<Box<ArgGatherWork, QdbAllocator>>,
    spec: &GroupSpec,
    arg_row: &ArgRowSpec,
    allocator: &QdbAllocator,
) -> KernelResult<&'a mut ArgGatherWork> {
    Ok(match slot {
        Some(work) => work,
        none => none.insert(Box::try_new_in(
            ArgGatherWork::new(spec, arg_row, allocator)?,
            allocator.clone(),
        )?),
    })
}

#[cfg(test)]
mod tests {
    use super::GroupReader;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::agg::create::Function;
    use crate::kernel::expr::tests::fixed;
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::group::{AggregateCall, GroupDriver, GroupInput, GroupSpec, Grouping};
    use crate::kernel::progress::Progress;
    use crate::kernel::row_store::{RowBatch, RowFetch};
    use crate::kernel::tokens::Tokens;
    use std::sync::Arc;

    /// Scheduler F5 + M5: `GroupReader::fetch_step` yields `Progress::NotDone` cooperatively while
    /// finishing a large `mode()` state so query cancellation can interrupt finish within bounded
    /// work, then completes with exact output and zero memory leaks.
    #[test]
    fn round2_fetch_step_yields_cooperatively_on_large_mode_finish() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let calls = [AggregateCall {
            function: Function::Mode,
            args: &[(1, SqlType::LONG)],
            result: SqlType::LONG,
            params: &[f64::to_bits(0.6) as i64],
            condition: None,
            position: 0,
        }];
        let keys = [(0, SqlType::INT)];
        let spec = Arc::try_new_in(
            GroupSpec::new(&keys, &calls, &allocator).unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let grouping = Grouping::new(Arc::clone(&spec), 1, 1, 0, &allocator).unwrap();
        let mut driver = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

        // Insert 120,000 distinct values into 1 group (with value 4242 repeated 3x as the mode)
        // so `mode::finish_step` exceeds its per-step work budget and yields `Progress::NotDone`.
        const N: usize = 120_000;
        let g = vec![1i32; N];
        let mut v: Vec<i64> = (0..N as i64).collect();
        v[0] = 4242;
        v[1] = 4242;
        v[2] = 4242;
        let cols = [fixed(SqlType::INT, &g), fixed(SqlType::LONG, &v)];
        let input = GroupInput {
            columns: &cols,
            rows: N,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        // SAFETY: `cols` stays alive for the call.
        unsafe { driver.push(&grouping, &input) }.unwrap();
        grouping.finish(&mut driver).unwrap();
        while grouping.next_round().unwrap() > 0 {
            grouping.merge(&mut driver, 0).unwrap();
        }

        let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
        let mut out = RowBatch::new(&allocator);
        let mut fetch = RowFetch::new(false, None, &allocator);
        let ids = [0u64];
        let id_col = crate::kernel::expr::input::ColumnDesc {
            layout: crate::kernel::expr::input::layout::ROW_ID,
            data: ids.as_ptr() as u64,
            data_size: 8,
            identity_step: 1,
            ..crate::kernel::expr::input::ColumnDesc::default()
        };
        // SAFETY: `id_col` holds 1 valid group ID.
        unsafe { fetch.add(&id_col, 1) }.unwrap();
        let mut not_done_steps = 0usize;
        loop {
            // SAFETY: `grouping` is complete and `fetch` holds valid group ID 0.
            let p = unsafe { reader.fetch_step(&grouping, &mut fetch, &mut out) }.unwrap();
            match p {
                Progress::NotDone => {
                    not_done_steps += 1;
                    assert!(not_done_steps < 10_000, "fetch_step failed to terminate");
                }
                Progress::HasOutput => break,
                other => panic!("unexpected progress from fetch_step: {other:?}"),
            }
        }
        assert!(
            not_done_steps >= 1,
            "expected fetch_step to yield Progress::NotDone at least once on {N} distinct mode keys"
        );
        assert_eq!(out.rows(), 1);
        // SAFETY: output column 1 is a single i64 mode value.
        let got_mode = unsafe { *(out.columns()[1].data as *const i64) };
        assert_eq!(got_mode, 4242);

        drop((fetch, out, reader, driver, grouping, spec, allocator));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
