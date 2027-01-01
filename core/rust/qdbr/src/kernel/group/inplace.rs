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

//! G-1 In-place partition merge and G-3 lazy aggregate state creation for fixed-size aggregates.
//!
//! Instead of copying every row out of a spilled partition's [`RowBuffer`]s into a brand-new
//! `RowArray`, this module builds a reusable open-addressed hash index directly over the spilled
//! buffers, accumulates duplicates in-place into the first occurrence, and records live rows in a
//! compact bitset (`1 bit / row`):
//!
//! - [`InPlaceStateGroups`]: merges spilled `(key, state)` buffers in-place with zero key/state
//!   copies.
//! - [`InPlaceArgGroups`]: merges spilled compact `(key, args)` buffers (plus optional early
//!   `(key, state)` buffers) with **lazy aggregate state creation**: singleton keys allocate zero
//!   aggregate state bytes during merge, while duplicate keys lazily allocate and update states in
//!   `dup_states`. Singleton states are computed on demand during reads in L1-hot `<= BATCH_ROWS`
//!   chunks (or skipped entirely for `ORDER BY COUNT(*) DESC LIMIT K` once `K` multi-row groups
//!   fill the top-K heap).

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::States;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::rows::select;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::group::spec::{ArgRowSpec, GroupSpec};
use crate::kernel::group::table::{add_empty, arg_merge_chunk_rows, merge_states, StoredGroups};
use crate::kernel::hash::{hash_lanes, hash_word};
use crate::kernel::key_columns::{
    has_same_key, is_pair, is_same_stored_inline_varchar, prefetch_inline_text_slot,
    CompactPairHash, KeyForm,
};
use crate::kernel::key_spec::KeySpec;
use crate::kernel::lists::{room_for, Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{
    contiguous_stride, copy_row, gather_columns_stride, prepare_dense_ptr, Block, RowArray,
    RowBuffer, RowLayout, RowRun, MAX_STACK_COLUMNS,
};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier, CHUNK};
use crate::kernel::BATCH_ROWS;
use std::ptr;

/// Maximum rows supported in one in-place partition (fits in 30-bit `row_id`, reserving bit 30..31).
pub(super) const MAX_INPLACE_ROWS: usize = 1 << 30;

/// Minimum buffer byte size before compacting a mostly-dead (`< 25%` live) non-streaming in-place
/// partition into a tight [`StoredGroups`] to avoid retaining wasted buffer memory.
pub(super) const COMPACT_DEAD_MIN_BYTES: usize = 64 << 10;

/// Minimum net byte savings before compacting a slack-heavy retained in-place partition (e.g.,
/// many half-empty per-driver `RowBuffer` chunks whose allocated capacity exceeds `3.5x` the
/// contiguous `StoredGroups` footprint).
const COMPACT_SLACK_MIN_SAVINGS: usize = 64 << 10;

/// Lookahead distance (in rows) for software-pipelined hash-slot prefetching in in-place probe loops.
const PROBE_PREFETCH: usize = 8;

/// Returns whether a retained in-place merged partition should compact into a contiguous
/// [`StoredGroups`] and free its raw [`RowBuffer`] chunks immediately.
#[inline(always)]
pub(super) fn is_retained_compaction_needed(
    live_groups: usize,
    total_rows: usize,
    retained_bytes: usize,
    buffer_bytes: usize,
    stored_row_size: usize,
) -> bool {
    if live_groups.saturating_mul(4) < total_rows && buffer_bytes > COMPACT_DEAD_MIN_BYTES {
        return true;
    }
    let compact_bytes = live_groups.saturating_mul(stored_row_size);
    retained_bytes > compact_bytes.saturating_mul(7) / 2
        && retained_bytes.saturating_sub(compact_bytes) >= COMPACT_SLACK_MIN_SAVINGS
}

/// Sequential read cursor for [`InPlaceStateGroups`] and [`InPlaceArgGroups`], eliminating
/// per-batch binary searches over `word_prefix`, `run_starts`, and `dup_by_arg`.
#[derive(Copy, Clone, Default)]
pub(super) struct LiveReadCursor {
    next_rank: usize,
    word_idx: usize,
    bit_offset: usize,
    run_idx: usize,
    dup_pos: usize,
    /// `0` = state runs, `1` = arg runs.
    section: u8,
}

/// Minimum initial hash index slot count (power of two).
const MIN_SLOTS: usize = 64;
/// Maximum initial hash index slot count before dynamic doubling.
const MAX_INITIAL_SLOTS: usize = 1 << 17;

/// Computes a 32-bit hash tag independent of both the top 16 partition bits and low bucket bits.
#[inline(always)]
fn hash_tag(hash: u64) -> u32 {
    (hash >> 16) as u32
}

/// Packs `(tag, row_id)` into a non-zero `u64` hash table slot (`0` denotes empty).
#[inline(always)]
fn pack_slot(tag: u32, row_id: u32) -> u64 {
    ((tag as u64) << 32) | ((row_id as u64) + 1)
}

/// Unpacks `(tag, row_id)` from a non-zero `u64` hash table slot.
#[inline(always)]
fn unpack_slot(slot: u64) -> (u32, u32) {
    ((slot >> 32) as u32, ((slot as u32) - 1))
}

/// Key hashing and comparison mode for in-place partition merge.
#[derive(Copy, Clone)]
enum KeyMode {
    Word32,
    Word64,
    HashedPair(CompactPairHash),
    CompactPair(CompactPairHash),
    HashedVarchar1 { text_off: usize },
    HashedU64Varchar { fixed_off: usize, text_off: usize },
    HashedU32Varchar { fixed_off: usize, text_off: usize },
    HashedGeneric,
}

impl KeyMode {
    fn for_state(spec: &GroupSpec) -> KernelResult<Self> {
        let key = spec.key()?;
        Ok(match spec.form() {
            KeyForm::Word32 => Self::Word32,
            KeyForm::Word64 => Self::Word64,
            KeyForm::Hash if is_pair(&key.layout) => {
                Self::HashedPair(CompactPairHash::from_pair_layout(&key.layout))
            }
            KeyForm::Hash => {
                let fields = key.layout.fields();
                if fields.len() == 1
                    && fields[0].ty == SqlType::VARCHAR
                    && key.layout.uses_inline_text(SqlType::VARCHAR)
                {
                    Self::HashedVarchar1 { text_off: fields[0].offset }
                } else if fields.len() == 2 && key.layout.uses_inline_text(SqlType::VARCHAR) {
                    let (f0, f1) = (fields[0], fields[1]);
                    if f0.width == 8 && !f0.ty.is_variable() && f1.ty == SqlType::VARCHAR {
                        Self::HashedU64Varchar { fixed_off: f0.offset, text_off: f1.offset }
                    } else if f1.width == 8 && !f1.ty.is_variable() && f0.ty == SqlType::VARCHAR {
                        Self::HashedU64Varchar { fixed_off: f1.offset, text_off: f0.offset }
                    } else if f0.width == 4 && !f0.ty.is_variable() && f1.ty == SqlType::VARCHAR {
                        Self::HashedU32Varchar { fixed_off: f0.offset, text_off: f1.offset }
                    } else if f1.width == 4 && !f1.ty.is_variable() && f0.ty == SqlType::VARCHAR {
                        Self::HashedU32Varchar { fixed_off: f1.offset, text_off: f0.offset }
                    } else {
                        Self::HashedGeneric
                    }
                } else {
                    Self::HashedGeneric
                }
            }
        })
    }

    fn for_arg(spec: &GroupSpec, arg_row: &ArgRowSpec) -> KernelResult<Self> {
        if let Some(pair_hash) = arg_row.pair_hash {
            return Ok(Self::CompactPair(pair_hash));
        }
        Self::for_state(spec)
    }
}

/// Returns whether a partition with `spec` and `tables.is_empty()` is eligible for G-1 in-place
/// merge (fixed-size, order-independent, non-failing aggregates).
#[inline(always)]
pub(super) fn is_inplace_eligible(spec: &GroupSpec) -> bool {
    spec.keys.is_some() && !spec.has_growing_aggs && !spec.merges_in_order && !spec.can_fail_update
}

/// Reusable columnar gather & singleton-materialization scratch shared by G-1B merge,
/// [`GroupReader`](super::GroupReader), and fused consumers.
pub(super) struct ArgGatherWork {
    columns: AcVec<OwnedVector>,
    args: AcVec<Vector>,
    kept_rows: AcVec<u32>,
    filtered_addresses: AcVec<u64>,
    singleton_states: RowArray,
    singleton_arg_ptrs: AcVec<u64>,
    singleton_state_ptrs: AcVec<u64>,
    pub(super) singleton_slots: AcVec<(usize, u64)>,
    empty_heaps: AcVec<Heap>,
}

impl Renew for ArgGatherWork {
    fn renew(&mut self, excess: &mut Excess) {
        for column in self.columns.iter_mut() {
            column.renew(excess);
        }
        for arg in self.args.iter_mut() {
            arg.clear();
        }
        self.kept_rows.renew(excess);
        self.filtered_addresses.renew(excess);
        self.singleton_states.renew(excess);
        self.singleton_arg_ptrs.renew(excess);
        self.singleton_state_ptrs.renew(excess);
        self.singleton_slots.renew(excess);
        for heap in self.empty_heaps.iter_mut() {
            heap.renew(excess);
        }
    }
}

impl ArgGatherWork {
    pub(super) fn new(
        spec: &GroupSpec,
        arg_row: &ArgRowSpec,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut columns = AcVec::with_capacity_in(arg_row.fields.len(), allocator.clone())?;
        for field in arg_row.fields.iter() {
            columns.push(OwnedVector::new(field.width, allocator.clone()))?;
        }
        let max_args = spec
            .aggregations
            .iter()
            .map(|agg| agg.args.len())
            .max()
            .unwrap_or(0);
        let mut args = AcVec::with_capacity_in(max_args, allocator.clone())?;
        args.resize_with(max_args, || Vector::new(0))?;
        let mut empty_heaps = AcVec::with_capacity_in(spec.aggregations.len(), allocator.clone())?;
        empty_heaps.resize_with(spec.aggregations.len(), || Heap::new(allocator.clone()))?;
        Ok(Self {
            columns,
            args,
            kept_rows: AcVec::new_in(allocator.clone()),
            filtered_addresses: AcVec::new_in(allocator.clone()),
            singleton_states: RowArray::new(spec.state_size, allocator)?,
            singleton_arg_ptrs: AcVec::new_in(allocator.clone()),
            singleton_state_ptrs: AcVec::new_in(allocator.clone()),
            singleton_slots: AcVec::new_in(allocator.clone()),
            empty_heaps,
        })
    }

    /// Gathers fixed-width argument & condition columns from arbitrary row pointers `arg_ptrs`
    /// and updates the corresponding fixed-size aggregate states at `state_addrs`.
    ///
    /// # Safety
    /// Every address in `arg_ptrs` points to a readable compact arg row of `arg_row`, and every
    /// address in `state_addrs` points to a valid initialized state row of `spec` (`arg_ptrs.len()
    /// == state_addrs.len()`).
    pub(super) unsafe fn update_arg_rows(
        &mut self,
        spec: &GroupSpec,
        arg_row: &ArgRowSpec,
        tier: Tier,
        arg_ptrs: &[u64],
        state_addrs: &[u64],
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe {
            update_arg_rows_fields(
                &mut self.columns,
                &mut self.args,
                &mut self.kept_rows,
                &mut self.filtered_addresses,
                &mut self.empty_heaps,
                spec,
                arg_row,
                tier,
                arg_ptrs,
                state_addrs,
            )
        }
    }

    /// Lazily initializes singleton states in `self.singleton_states` for every `(slot_idx, arg_addr)`
    /// in `self.singleton_slots` and patches `out_state_addrs[slot_idx]` with the materialized state
    /// address.
    ///
    /// # Safety
    /// Every `arg_addr` in `self.singleton_slots` points to a readable compact arg row of `arg_row`.
    pub(super) unsafe fn materialize_singletons(
        &mut self,
        spec: &GroupSpec,
        arg_row: &ArgRowSpec,
        tier: Tier,
        out_state_addrs: &mut [u64],
    ) -> KernelResult<()> {
        let count = self.singleton_slots.len();
        if count == 0 {
            return Ok(());
        }
        self.singleton_states.clear();
        add_empty(&mut self.singleton_states, spec, count)?;
        self.singleton_arg_ptrs.clear();
        self.singleton_state_ptrs.clear();
        self.singleton_arg_ptrs.reserve(count)?;
        self.singleton_state_ptrs.reserve(count)?;
        for (i, &(pos, arg_addr)) in self.singleton_slots.iter().enumerate() {
            let state_addr = self.singleton_states.row(i);
            self.singleton_arg_ptrs.push(arg_addr)?;
            self.singleton_state_ptrs.push(state_addr)?;
            out_state_addrs[pos] = state_addr;
        }
        // SAFETY: disjoint field borrows inside `self`; pointers validated by caller.
        unsafe {
            update_arg_rows_fields(
                &mut self.columns,
                &mut self.args,
                &mut self.kept_rows,
                &mut self.filtered_addresses,
                &mut self.empty_heaps,
                spec,
                arg_row,
                tier,
                &self.singleton_arg_ptrs,
                &self.singleton_state_ptrs,
            )
        }
    }
}

/// Core gather + aggregate update helper over disjoint scratch buffers.
///
/// # Safety
/// Every address in `arg_ptrs` points to a readable compact arg row of `arg_row`, and every
/// address in `state_addrs` points to a valid initialized state row of `spec` (`arg_ptrs.len()
/// == state_addrs.len()`).
#[allow(clippy::too_many_arguments)]
unsafe fn update_arg_rows_fields(
    columns: &mut AcVec<OwnedVector>,
    args_buf: &mut AcVec<Vector>,
    kept_rows: &mut AcVec<u32>,
    filtered_addresses: &mut AcVec<u64>,
    empty_heaps: &mut AcVec<Heap>,
    spec: &GroupSpec,
    arg_row: &ArgRowSpec,
    tier: Tier,
    arg_ptrs: &[u64],
    state_addrs: &[u64],
) -> KernelResult<()> {
    let rows = arg_ptrs.len();
    if rows == 0 || spec.aggregations.is_empty() {
        return Ok(());
    }
    debug_assert_eq!(rows, state_addrs.len());
    if spec.is_sole_count_star {
        for &addr in state_addrs {
            // SAFETY: `addr` holds an `i64` count state at offset 0.
            unsafe {
                let p = addr as *mut i64;
                p.write_unaligned(p.read_unaligned() + 1);
            }
        }
        return Ok(());
    }
    let field_count = arg_row.fields.len();
    if let Some((base, stride)) = contiguous_stride(arg_ptrs) {
        if field_count <= MAX_STACK_COLUMNS {
            let mut out_ptrs = [ptr::null_mut::<u8>(); MAX_STACK_COLUMNS];
            for (col_idx, field) in arg_row.fields.iter().enumerate() {
                out_ptrs[col_idx] = prepare_dense_ptr(&mut columns[col_idx], field.width, rows)?;
            }
            // SAFETY: `arg_ptrs` was verified contiguous at `(base, stride)` and every `out_ptr`
            // holds `rows * field.width` writable bytes disjoint from `arg_ptrs`.
            unsafe {
                gather_columns_stride(
                    tier,
                    &arg_row.fields,
                    base,
                    stride,
                    rows,
                    &out_ptrs[..field_count],
                )?;
            }
        } else {
            let mut out_ptrs = AcVec::with_capacity_in(field_count, columns.allocator().clone())?;
            for (col_idx, field) in arg_row.fields.iter().enumerate() {
                out_ptrs.push(prepare_dense_ptr(&mut columns[col_idx], field.width, rows)?)?;
            }
            // SAFETY: `arg_ptrs` was verified contiguous at `(base, stride)` and every `out_ptr`
            // holds `rows * field.width` writable bytes disjoint from `arg_ptrs`.
            unsafe {
                gather_columns_stride(tier, &arg_row.fields, base, stride, rows, &out_ptrs)?;
            }
        }
    } else {
        for (col_idx, field) in arg_row.fields.iter().enumerate() {
            let out_ptr = prepare_dense_ptr(&mut columns[col_idx], field.width, rows)?;
            let off = field.offset as u64;
            // SAFETY: every `arg_ptr + off` holds `field.width` readable bytes; `out_ptr` holds
            // `rows * field.width` writable bytes disjoint from `arg_ptrs`.
            unsafe {
                gather_arg_column(tier, arg_ptrs, off, field.width, out_ptr);
            }
        }
    }
    let input_count = spec.inputs.len();
    let mut active_cond: Option<(u32, usize)> = None;
    for &at in spec.by_condition.iter() {
        let Some(aggregation) = spec.aggregations.get(at as usize) else {
            return Err(KernelError::invalid("an aggregate without a spec"));
        };
        let (sel, state_bases): (Sel, &[u64]) = match aggregation.condition {
            None => (Sel::All(rows), state_addrs),
            Some(cond_idx) => {
                let kept_count = match active_cond {
                    Some((prev, count)) if prev == cond_idx => count,
                    _ => {
                        let cond_vec =
                            columns
                                .get(input_count + cond_idx as usize)
                                .ok_or_else(|| {
                                    KernelError::invalid("missing gathered condition column")
                                })?;
                        let kept_buf = room_for(rows, kept_rows)?;
                        let count = select(tier, cond_vec, Sel::All(rows), kept_buf)?;
                        if count > 0 && count < rows {
                            let filtered = room_for(count, filtered_addresses)?;
                            for (dst, &row) in filtered.iter_mut().zip(kept_rows[..count].iter()) {
                                *dst = state_addrs.get(row as usize).copied().unwrap_or(0);
                            }
                        }
                        active_cond = Some((cond_idx, count));
                        count
                    }
                };
                if kept_count == 0 {
                    continue;
                } else if kept_count == rows {
                    (Sel::All(rows), state_addrs)
                } else {
                    (
                        Sel::Rows(&kept_rows[..kept_count]),
                        &filtered_addresses[..kept_count],
                    )
                }
            }
        };
        let arg_count = aggregation.args.len();
        if args_buf.len() < arg_count {
            args_buf.resize_with(arg_count, || Vector::new(0))?;
        }
        for (dst, &input_idx) in args_buf
            .iter_mut()
            .take(arg_count)
            .zip(aggregation.args.iter())
        {
            let src = columns
                .get(input_idx as usize)
                .ok_or_else(|| KernelError::invalid("missing gathered arg column"))?;
            *dst = Vector::new(src.room_width());
            // SAFETY: `columns` stays live and unmodified during `update`.
            unsafe { dst.alias(src) };
        }
        let args = args_buf.get(..arg_count).unwrap_or_default();
        // SAFETY: `state_bases` holds valid state addresses for every row in `sel`.
        let states = unsafe { States::new(state_bases, aggregation.offset) };
        let heap = empty_heaps
            .get_mut(at as usize)
            .ok_or_else(|| KernelError::invalid("an aggregate without a heap"))?;
        aggregation.located(aggregation.aggregate.update(args, sel, states, heap))?;
    }
    Ok(())
}

struct GatherArgColTask<'a, T: Copy> {
    arg_ptrs: &'a [u64],
    offset: u64,
    out: *mut T,
}

impl<T: Copy> SimdTask for GatherArgColTask<'_, T> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { arg_ptrs, offset, out } = self;
        let n = arg_ptrs.len();
        let src = arg_ptrs.as_ptr();
        let mut i = 0usize;
        // SAFETY: caller guarantees `src[0..n]` hold readable `T` at `+offset` and `out[0..n]`
        // is writable and disjoint.
        unsafe {
            while i + 4 <= n {
                let p0 = (*src.add(i) + offset) as *const T;
                let p1 = (*src.add(i + 1) + offset) as *const T;
                let p2 = (*src.add(i + 2) + offset) as *const T;
                let p3 = (*src.add(i + 3) + offset) as *const T;
                let v0 = p0.read_unaligned();
                let v1 = p1.read_unaligned();
                let v2 = p2.read_unaligned();
                let v3 = p3.read_unaligned();
                out.add(i).write_unaligned(v0);
                out.add(i + 1).write_unaligned(v1);
                out.add(i + 2).write_unaligned(v2);
                out.add(i + 3).write_unaligned(v3);
                i += 4;
            }
            while i < n {
                let v = ((*src.add(i) + offset) as *const T).read_unaligned();
                out.add(i).write_unaligned(v);
                i += 1;
            }
        }
    }
}

/// Dispatched 4x-unrolled gather for scattered compact argument columns.
///
/// # Safety
/// Every `arg_ptr + offset` holds `width` readable bytes; `out_ptr` holds `arg_ptrs.len() * width`
/// writable bytes disjoint from `arg_ptrs`.
unsafe fn gather_arg_column(
    tier: Tier,
    arg_ptrs: &[u64],
    offset: u64,
    width: usize,
    out_ptr: *mut u8,
) {
    match width {
        1 => dispatch(
            tier,
            GatherArgColTask::<u8> { arg_ptrs, offset, out: out_ptr },
        ),
        2 => dispatch(
            tier,
            GatherArgColTask::<u16> { arg_ptrs, offset, out: out_ptr as *mut u16 },
        ),
        4 => dispatch(
            tier,
            GatherArgColTask::<u32> { arg_ptrs, offset, out: out_ptr as *mut u32 },
        ),
        8 => dispatch(
            tier,
            GatherArgColTask::<u64> { arg_ptrs, offset, out: out_ptr as *mut u64 },
        ),
        16 => dispatch(
            tier,
            GatherArgColTask::<[u64; 2]> { arg_ptrs, offset, out: out_ptr as *mut [u64; 2] },
        ),
        32 => dispatch(
            tier,
            GatherArgColTask::<[u64; 4]> { arg_ptrs, offset, out: out_ptr as *mut [u64; 4] },
        ),
        w => {
            for (i, &row) in arg_ptrs.iter().enumerate() {
                // SAFETY: forwarded from caller.
                unsafe {
                    ptr::copy_nonoverlapping((row + offset) as *const u8, out_ptr.add(i * w), w);
                }
            }
        }
    }
}

/// Reusable worker-local scratch for G-1 in-place partition merges (allocated once per worker
/// inside `Merger`, zero per-partition hash-table churn).
pub(super) struct InPlaceScratch {
    slots: Block,
    slot_cap: usize,
    row_addrs: AcVec<u64>,
    into_states: AcVec<u64>,
    from_states: AcVec<u64>,
    state_arg_ptrs: AcVec<u64>,
    state_arg_targets: AcVec<u64>,
    dup_arg_ptrs: AcVec<u64>,
    dup_arg_indices: AcVec<u32>,
    dup_flush_targets: AcVec<u64>,
    arg_to_dup: AcVec<u32>,
    empty_heaps: AcVec<Heap>,
    arg_work: Option<Box<ArgGatherWork, QdbAllocator>>,
    /// Reusable run buffers for `count_distinct_inplace` (zero per-partition heap churn).
    tmp_runs: AcVec<RowRun>,
    tmp_starts: AcVec<u32>,
    /// Recycled streaming buffers for `merge_buffers_inplace_streaming` (returned via
    /// [`Self::recycle_state_groups`] / [`Self::recycle_arg_groups`] after each partition).
    recycle_state_runs: AcVec<RowRun>,
    recycle_state_starts: AcVec<u32>,
    recycle_state_bits: AcVec<u64>,
    recycle_state_prefix: AcVec<u32>,
    recycle_arg_runs: AcVec<RowRun>,
    recycle_arg_starts: AcVec<u32>,
    recycle_arg_bits: AcVec<u64>,
    recycle_arg_prefix: AcVec<u32>,
    recycle_dup_states: Option<RowArray>,
    recycle_dup_arg_rows: AcVec<u32>,
    recycle_dup_by_arg: AcVec<(u32, u32)>,
    recycle_arg_counts: AcVec<u32>,
    /// `(total_rows, live_groups)` from the previous in-place partition merged by this worker,
    /// used to size subsequent partitions' hash tables without resizes.
    pub(super) last_ratio: Option<(usize, usize)>,
}

impl Renew for InPlaceScratch {
    fn renew(&mut self, excess: &mut Excess) {
        if excess.takes(self.slots.size()) {
            self.slots.free();
            self.slot_cap = 0;
        }
        self.row_addrs.renew(excess);
        self.into_states.renew(excess);
        self.from_states.renew(excess);
        self.state_arg_ptrs.renew(excess);
        self.state_arg_targets.renew(excess);
        self.dup_arg_ptrs.renew(excess);
        self.dup_arg_indices.renew(excess);
        self.dup_flush_targets.renew(excess);
        self.arg_to_dup.renew(excess);
        for heap in self.empty_heaps.iter_mut() {
            heap.renew(excess);
        }
        if let Some(work) = &mut self.arg_work {
            work.renew(excess);
            if excess.takes(size_of::<ArgGatherWork>()) {
                self.arg_work = None;
            }
        }
        self.tmp_runs.renew(excess);
        self.tmp_starts.renew(excess);
        self.recycle_state_runs.renew(excess);
        self.recycle_state_starts.renew(excess);
        self.recycle_state_bits.renew(excess);
        self.recycle_state_prefix.renew(excess);
        self.recycle_arg_runs.renew(excess);
        self.recycle_arg_starts.renew(excess);
        self.recycle_arg_bits.renew(excess);
        self.recycle_arg_prefix.renew(excess);
        if let Some(dup_states) = &mut self.recycle_dup_states {
            dup_states.renew(excess);
        }
        self.recycle_dup_arg_rows.renew(excess);
        self.recycle_dup_by_arg.renew(excess);
        self.recycle_arg_counts.renew(excess);
        self.last_ratio = None;
    }
}

/// Clears `incoming` and stores it into `slot` only when it preserves or increases capacity,
/// preventing empty-partition early returns from clobbering warm recycled scratch buffers.
#[inline(always)]
fn recycle_vec<T>(slot: &mut AcVec<T>, mut incoming: AcVec<T>) {
    incoming.clear();
    if incoming.capacity() > slot.capacity() {
        *slot = incoming;
    }
}

impl InPlaceScratch {
    pub(super) fn new(spec: &GroupSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut empty_heaps = AcVec::with_capacity_in(spec.aggregations.len(), allocator.clone())?;
        empty_heaps.resize_with(spec.aggregations.len(), || Heap::new(allocator.clone()))?;
        Ok(Self {
            slots: Block::empty(allocator),
            slot_cap: 0,
            row_addrs: AcVec::new_in(allocator.clone()),
            into_states: AcVec::new_in(allocator.clone()),
            from_states: AcVec::new_in(allocator.clone()),
            state_arg_ptrs: AcVec::new_in(allocator.clone()),
            state_arg_targets: AcVec::new_in(allocator.clone()),
            dup_arg_ptrs: AcVec::new_in(allocator.clone()),
            dup_arg_indices: AcVec::new_in(allocator.clone()),
            dup_flush_targets: AcVec::new_in(allocator.clone()),
            arg_to_dup: AcVec::new_in(allocator.clone()),
            empty_heaps,
            arg_work: None,
            tmp_runs: AcVec::new_in(allocator.clone()),
            tmp_starts: AcVec::new_in(allocator.clone()),
            recycle_state_runs: AcVec::new_in(allocator.clone()),
            recycle_state_starts: AcVec::new_in(allocator.clone()),
            recycle_state_bits: AcVec::new_in(allocator.clone()),
            recycle_state_prefix: AcVec::new_in(allocator.clone()),
            recycle_arg_runs: AcVec::new_in(allocator.clone()),
            recycle_arg_starts: AcVec::new_in(allocator.clone()),
            recycle_arg_bits: AcVec::new_in(allocator.clone()),
            recycle_arg_prefix: AcVec::new_in(allocator.clone()),
            recycle_dup_states: None,
            recycle_dup_arg_rows: AcVec::new_in(allocator.clone()),
            recycle_dup_by_arg: AcVec::new_in(allocator.clone()),
            recycle_arg_counts: AcVec::new_in(allocator.clone()),
            last_ratio: None,
        })
    }

    /// Reclaims reusable metadata vectors from a consumed streaming [`InPlaceStateGroups`],
    /// immediately dropping its backing spilled `RowBuffer`s while preserving cached capacities
    /// across empty partitions.
    pub(super) fn recycle_state_groups(&mut self, mut groups: InPlaceStateGroups) {
        groups.live.buffers.clear();
        recycle_vec(&mut self.recycle_state_runs, groups.live.runs);
        recycle_vec(&mut self.recycle_state_starts, groups.live.run_starts);
        recycle_vec(&mut self.recycle_state_bits, groups.live.live_bits);
        recycle_vec(&mut self.recycle_state_prefix, groups.live.word_prefix);
    }

    /// Reclaims reusable metadata vectors and `dup_states` storage from a consumed streaming
    /// [`InPlaceArgGroups`], immediately dropping its backing spilled `RowBuffer`s while
    /// preserving cached capacities across empty partitions.
    pub(super) fn recycle_arg_groups(&mut self, mut groups: InPlaceArgGroups) {
        groups.state.buffers.clear();
        groups.arg.buffers.clear();
        recycle_vec(&mut self.recycle_state_runs, groups.state.runs);
        recycle_vec(&mut self.recycle_state_starts, groups.state.run_starts);
        recycle_vec(&mut self.recycle_state_bits, groups.state.live_bits);
        recycle_vec(&mut self.recycle_state_prefix, groups.state.word_prefix);
        recycle_vec(&mut self.recycle_arg_runs, groups.arg.runs);
        recycle_vec(&mut self.recycle_arg_starts, groups.arg.run_starts);
        recycle_vec(&mut self.recycle_arg_bits, groups.arg.live_bits);
        recycle_vec(&mut self.recycle_arg_prefix, groups.arg.word_prefix);
        groups.dup_states.clear();
        self.recycle_dup_states = Some(groups.dup_states);
        recycle_vec(&mut self.recycle_dup_arg_rows, groups.dup_arg_rows);
        recycle_vec(&mut self.recycle_dup_by_arg, groups.dup_by_arg);
        recycle_vec(&mut self.recycle_arg_counts, groups.arg_counts);
    }

    /// Estimates distinct groups in a partition of `total_rows` rows from `self.last_ratio`.
    pub(super) fn estimate_groups(&self, total_rows: usize) -> usize {
        match self.last_ratio {
            Some((prev_rows, prev_groups)) if prev_rows > 0 => {
                super::hash::room_like((prev_rows, prev_groups), total_rows)
            }
            _ => total_rows.min(8_192),
        }
    }

    /// Returns whether a non-streaming `state_buffers` partition should merge in-place via
    /// [`InPlaceStateGroups`] rather than directly into contiguous [`StoredGroups`].
    ///
    /// Partition 0 always merges in-place to measure the live ratio. If fewer than `25%` of rows
    /// survive (where `is_retained_compaction_needed` would copy the partition into `StoredGroups`
    /// anyway), subsequent partitions merge straight into `StoredGroups` in a single SIMD pass.
    #[inline(always)]
    pub(super) fn prefers_inplace_state(&self, is_streaming: bool) -> bool {
        if is_streaming {
            return true;
        }
        match self.last_ratio {
            Some((prev_rows, prev_live)) if prev_rows > 0 => {
                prev_live.saturating_mul(4) >= prev_rows
            }
            _ => true,
        }
    }

    /// Returns whether a non-streaming `arg_buffers` partition should use lazy-state
    /// [`InPlaceArgGroups`] rather than contiguous [`StoredGroups`].
    ///
    /// Sole `COUNT(*)` accumulates branchlessly into a flat `u32` count array and 0-aggregate
    /// partitions allocate no states at all; both stay in-place on streaming partitions and on
    /// retained partitions whenever at least `25%` of rows survive (avoiding an extra
    /// `compact_to_stored` copy on extreme duplication). For non-trivial aggregates, partition 0
    /// probes the live ratio and subsequent partitions stay in-place while singletons dominate
    /// (`live >= 75%` of rows).
    #[inline(always)]
    pub(super) fn prefers_inplace_arg(&self, spec: &GroupSpec, is_streaming: bool) -> bool {
        if is_streaming {
            return true;
        }
        if spec.is_sole_count_star || spec.aggregations.is_empty() {
            return match self.last_ratio {
                Some((prev_rows, prev_live)) if prev_rows > 0 => {
                    prev_live.saturating_mul(4) >= prev_rows
                }
                _ => true,
            };
        }
        match self.last_ratio {
            Some((prev_rows, prev_live)) if prev_rows > 0 => {
                prev_live.saturating_mul(4) >= prev_rows.saturating_mul(3)
            }
            _ => true,
        }
    }

    /// Prepares a zeroed power-of-two `u64` slot array with at least `desired_cap` slots.
    fn prepare_slots(&mut self, desired_cap: usize) -> KernelResult<usize> {
        let cap = desired_cap.next_power_of_two().max(MIN_SLOTS);
        let bytes = cap
            .checked_mul(size_of::<u64>())
            .ok_or_else(|| KernelError::invalid("in-place slot table overflow"))?;
        if self.slots.size() < bytes {
            self.slots.grow(bytes)?;
        }
        // SAFETY: `self.slots` has at least `bytes` writable bytes.
        unsafe { ptr::write_bytes(self.slots.ptr(), 0, bytes) };
        self.slot_cap = cap;
        Ok(cap)
    }

    #[inline(always)]
    fn slots_ptr(&mut self) -> *mut u64 {
        self.slots.ptr() as *mut u64
    }

    /// Doubles `self.slots` and re-inserts all non-zero entries using `hash_of(row_id)`.
    #[cold]
    #[inline(never)]
    fn grow_slots(
        &mut self,
        allocator: &QdbAllocator,
        hash_of: impl Fn(u32) -> u64,
    ) -> KernelResult<usize> {
        let new_cap = self
            .slot_cap
            .checked_mul(2)
            .ok_or_else(|| KernelError::invalid("in-place slot table overflow"))?;
        let new_bytes = new_cap
            .checked_mul(size_of::<u64>())
            .ok_or_else(|| KernelError::invalid("in-place slot table overflow"))?;
        let new_block = Block::zeroed_aligned(new_bytes, allocator)?;
        let new_mask = new_cap - 1;
        // SAFETY: `new_block` has `new_cap` zeroed aligned `u64` slots.
        let dst = unsafe { std::slice::from_raw_parts_mut(new_block.ptr() as *mut u64, new_cap) };
        let old_cap = self.slot_cap;
        // SAFETY: `self.slots` has `old_cap` valid `u64` slots.
        let src = unsafe { std::slice::from_raw_parts(self.slots.ptr() as *const u64, old_cap) };
        for &entry in src {
            if entry == 0 {
                continue;
            }
            let (_, row_id) = unpack_slot(entry);
            let h = hash_of(row_id);
            let mut idx = (h as usize) & new_mask;
            while dst[idx] != 0 {
                idx = (idx + 1) & new_mask;
            }
            dst[idx] = entry;
        }
        self.slots = new_block;
        self.slot_cap = new_cap;
        Ok(new_cap)
    }

    pub(super) fn arg_work_mut(
        &mut self,
        spec: &GroupSpec,
        arg_row: &ArgRowSpec,
        allocator: &QdbAllocator,
    ) -> KernelResult<&mut ArgGatherWork> {
        Ok(match &mut self.arg_work {
            Some(w) => w,
            none => none.insert(Box::try_new_in(
                ArgGatherWork::new(spec, arg_row, allocator)?,
                allocator.clone(),
            )?),
        })
    }
}

/// Computes the 64-bit hash of a stored row at `addr` according to `mode`.
///
/// # Safety
/// `addr` points to a readable row matching `mode`.
#[inline(always)]
unsafe fn hash_stored_row(mode: KeyMode, addr: u64) -> u64 {
    // SAFETY: forwarded to the caller.
    unsafe {
        match mode {
            KeyMode::Word32 => hash_word((addr as *const i32).read_unaligned() as i64 as u64),
            KeyMode::Word64 => hash_word((addr as *const u64).read_unaligned()),
            KeyMode::HashedPair(_)
            | KeyMode::HashedVarchar1 { .. }
            | KeyMode::HashedU64Varchar { .. }
            | KeyMode::HashedU32Varchar { .. }
            | KeyMode::HashedGeneric => (addr as *const u64).read_unaligned(),
            KeyMode::CompactPair(desc) => {
                let raw = (addr as *const [u64; 2]).read_unaligned();
                desc.hash_pair(desc.mask_pair(raw))
            }
        }
    }
}

struct FillWord32HashesTask<'a> {
    addrs: *const u64,
    len: usize,
    out: &'a mut [u64; CHUNK],
}

impl SimdTask for FillWord32HashesTask<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { addrs, len, out } = self;
        let mut i = 0usize;
        // SAFETY: caller guarantees `addrs[0..len]` hold readable `i32` rows and `len <= CHUNK`.
        unsafe {
            while i + 8 <= len {
                let mut words = [0u64; 8];
                for (k, w) in words.iter_mut().enumerate() {
                    let a = *addrs.add(i + k);
                    *w = (a as *const i32).read_unaligned() as i64 as u64;
                }
                let hashed = hash_lanes(&words);
                for (k, &h) in hashed.iter().enumerate() {
                    *out.get_unchecked_mut(i + k) = h;
                }
                i += 8;
            }
            while i < len {
                let a = *addrs.add(i);
                *out.get_unchecked_mut(i) =
                    hash_word((a as *const i32).read_unaligned() as i64 as u64);
                i += 1;
            }
        }
    }
}

struct FillWord64HashesTask<'a> {
    addrs: *const u64,
    len: usize,
    out: &'a mut [u64; CHUNK],
}

impl SimdTask for FillWord64HashesTask<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { addrs, len, out } = self;
        let mut i = 0usize;
        // SAFETY: caller guarantees `addrs[0..len]` hold readable `u64` rows and `len <= CHUNK`.
        unsafe {
            while i + 8 <= len {
                let mut words = [0u64; 8];
                for (k, w) in words.iter_mut().enumerate() {
                    let a = *addrs.add(i + k);
                    *w = (a as *const u64).read_unaligned();
                }
                let hashed = hash_lanes(&words);
                for (k, &h) in hashed.iter().enumerate() {
                    *out.get_unchecked_mut(i + k) = h;
                }
                i += 8;
            }
            while i < len {
                let a = *addrs.add(i);
                *out.get_unchecked_mut(i) = hash_word((a as *const u64).read_unaligned());
                i += 1;
            }
        }
    }
}

struct FillCompactPairHashesTask<'a> {
    desc: CompactPairHash,
    addrs: *const u64,
    len: usize,
    out: &'a mut [u64; CHUNK],
}

impl SimdTask for FillCompactPairHashesTask<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { desc, addrs, len, out } = self;
        let mut i = 0usize;
        // SAFETY: caller guarantees `addrs[0..len]` hold readable `[u64; 2]` rows and `len <= CHUNK`.
        unsafe {
            while i + 8 <= len {
                let mut batch = [[0u64; 2]; 8];
                for (k, slot) in batch.iter_mut().enumerate() {
                    let a = *addrs.add(i + k);
                    *slot = desc.mask_pair((a as *const [u64; 2]).read_unaligned());
                }
                let hashed = desc.hash_pairs_8(&batch);
                for (k, &h) in hashed.iter().enumerate() {
                    *out.get_unchecked_mut(i + k) = h;
                }
                i += 8;
            }
            while i < len {
                let a = *addrs.add(i);
                let raw = (a as *const [u64; 2]).read_unaligned();
                *out.get_unchecked_mut(i) = desc.hash_pair(desc.mask_pair(raw));
                i += 1;
            }
        }
    }
}

/// Fills `out[..len]` with 64-bit hashes for rows at `addrs[0..len]` using 8-lane SIMD hashing,
/// branching on `mode` ONCE outside the inner loop.
///
/// # Safety
/// `addrs` points to `len <= CHUNK` valid row addresses matching `mode`.
#[inline(always)]
unsafe fn fill_chunk_hashes(
    tier: Tier,
    mode: KeyMode,
    addrs: *const u64,
    len: usize,
    out: &mut [u64; CHUNK],
) {
    match mode {
        KeyMode::Word32 => dispatch(tier, FillWord32HashesTask { addrs, len, out }),
        KeyMode::Word64 => dispatch(tier, FillWord64HashesTask { addrs, len, out }),
        KeyMode::HashedPair(_)
        | KeyMode::HashedVarchar1 { .. }
        | KeyMode::HashedU64Varchar { .. }
        | KeyMode::HashedU32Varchar { .. }
        | KeyMode::HashedGeneric => {
            // SAFETY: forwarded to the caller.
            unsafe {
                for i in 0..len {
                    let a = *addrs.add(i);
                    *out.get_unchecked_mut(i) = (a as *const u64).read_unaligned();
                }
            }
        }
        KeyMode::CompactPair(desc) => {
            dispatch(tier, FillCompactPairHashesTask { desc, addrs, len, out });
        }
    }
}

/// Prefetches out-of-line variable-width key payloads stored in `row_addr` according to `layout`.
/// Verifies inline / length bounds before prefetching so short/inlined/NULL views never issue
/// bogus address prefetches.
///
/// # Safety
/// `row_addr` points to a valid stored key row matching `layout`.
#[inline(always)]
unsafe fn prefetch_generic_key_texts(layout: &RowLayout, row_addr: u64) {
    // SAFETY: forwarded to the caller across all variable-width fields.
    unsafe {
        for field in layout.fields() {
            if !field.ty.is_variable() || field.ty.tag() == tag::ARRAY {
                continue;
            }
            if layout.uses_inline_text(field.ty) {
                prefetch_inline_text_slot(field.ty, row_addr, field.offset);
            } else {
                let view = ((row_addr as usize + field.offset) as *const View).read_unaligned();
                let size = view.size(field.ty);
                if (field.ty.is_text() && size > 4) || (!field.ty.is_text() && size > 0) {
                    let addr = view.address() as *const u8;
                    prefetch_read(addr);
                    if size > 64 {
                        prefetch_read(addr.wrapping_add(64));
                    }
                }
            }
        }
    }
}

struct ProbeChunkSameModeTask<'a> {
    mode: KeyMode,
    key: &'a KeySpec,
    slots: *mut u64,
    mask: usize,
    all_addrs: *const u64,
    base_id: usize,
    hashes: &'a [u64; CHUNK],
    len: usize,
    out_found: &'a mut [u32; CHUNK],
}

impl SimdTask for ProbeChunkSameModeTask<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> KernelResult<()> {
        let Self {
            mode,
            key,
            slots,
            mask,
            all_addrs,
            base_id,
            hashes,
            len,
            out_found,
        } = self;
        // SAFETY: forwarded from `probe_chunk_same_mode` across all specialized arms.
        unsafe {
            match mode {
                KeyMode::Word32 => {
                    for i in 0..len {
                        if i + PROBE_PREFETCH < len {
                            let nh = *hashes.get_unchecked(i + PROBE_PREFETCH);
                            prefetch_read(slots.add((nh as usize) & mask) as *const u8);
                        }
                        let row_id = base_id + i;
                        let addr = *all_addrs.add(row_id);
                        let cur = (addr as *const u32).read_unaligned();
                        let hash = *hashes.get_unchecked(i);
                        let tag = hash_tag(hash);
                        let mut idx = (hash as usize) & mask;
                        let res = loop {
                            let entry = *slots.add(idx);
                            if entry == 0 {
                                *slots.add(idx) = pack_slot(tag, row_id as u32);
                                break u32::MAX;
                            }
                            let (etag, erow) = unpack_slot(entry);
                            if etag == tag {
                                let eaddr = *all_addrs.add(erow as usize);
                                if (eaddr as *const u32).read_unaligned() == cur {
                                    break erow;
                                }
                            }
                            idx = (idx + 1) & mask;
                        };
                        *out_found.get_unchecked_mut(i) = res;
                    }
                }
                KeyMode::Word64 => {
                    for i in 0..len {
                        if i + PROBE_PREFETCH < len {
                            let nh = *hashes.get_unchecked(i + PROBE_PREFETCH);
                            prefetch_read(slots.add((nh as usize) & mask) as *const u8);
                        }
                        let row_id = base_id + i;
                        let addr = *all_addrs.add(row_id);
                        let cur = (addr as *const u64).read_unaligned();
                        let hash = *hashes.get_unchecked(i);
                        let tag = hash_tag(hash);
                        let mut idx = (hash as usize) & mask;
                        let res = loop {
                            let entry = *slots.add(idx);
                            if entry == 0 {
                                *slots.add(idx) = pack_slot(tag, row_id as u32);
                                break u32::MAX;
                            }
                            let (etag, erow) = unpack_slot(entry);
                            if etag == tag {
                                let eaddr = *all_addrs.add(erow as usize);
                                if (eaddr as *const u64).read_unaligned() == cur {
                                    break erow;
                                }
                            }
                            idx = (idx + 1) & mask;
                        };
                        *out_found.get_unchecked_mut(i) = res;
                    }
                }
                KeyMode::HashedPair(desc) => {
                    for i in 0..len {
                        if i + PROBE_PREFETCH < len {
                            let nh = *hashes.get_unchecked(i + PROBE_PREFETCH);
                            prefetch_read(slots.add((nh as usize) & mask) as *const u8);
                        }
                        let row_id = base_id + i;
                        let addr = *all_addrs.add(row_id);
                        let cur = desc.mask_pair(((addr + 8) as *const [u64; 2]).read_unaligned());
                        let hash = *hashes.get_unchecked(i);
                        let tag = hash_tag(hash);
                        let mut idx = (hash as usize) & mask;
                        let res = loop {
                            let entry = *slots.add(idx);
                            if entry == 0 {
                                *slots.add(idx) = pack_slot(tag, row_id as u32);
                                break u32::MAX;
                            }
                            let (etag, erow) = unpack_slot(entry);
                            if etag == tag {
                                let eaddr = *all_addrs.add(erow as usize);
                                let other = desc
                                    .mask_pair(((eaddr + 8) as *const [u64; 2]).read_unaligned());
                                if cur == other {
                                    break erow;
                                }
                            }
                            idx = (idx + 1) & mask;
                        };
                        *out_found.get_unchecked_mut(i) = res;
                    }
                }
                KeyMode::CompactPair(desc) if desc.pair_mask[1] == 0 => {
                    let mask0 = desc.pair_mask[0];
                    for i in 0..len {
                        if i + PROBE_PREFETCH < len {
                            let nh = *hashes.get_unchecked(i + PROBE_PREFETCH);
                            prefetch_read(slots.add((nh as usize) & mask) as *const u8);
                        }
                        let row_id = base_id + i;
                        let addr = *all_addrs.add(row_id);
                        let cur = (addr as *const u64).read_unaligned() & mask0;
                        let hash = *hashes.get_unchecked(i);
                        let tag = hash_tag(hash);
                        let mut idx = (hash as usize) & mask;
                        let res = loop {
                            let entry = *slots.add(idx);
                            if entry == 0 {
                                *slots.add(idx) = pack_slot(tag, row_id as u32);
                                break u32::MAX;
                            }
                            let (etag, erow) = unpack_slot(entry);
                            if etag == tag {
                                let eaddr = *all_addrs.add(erow as usize);
                                if ((eaddr as *const u64).read_unaligned() & mask0) == cur {
                                    break erow;
                                }
                            }
                            idx = (idx + 1) & mask;
                        };
                        *out_found.get_unchecked_mut(i) = res;
                    }
                }
                KeyMode::CompactPair(desc) => {
                    for i in 0..len {
                        if i + PROBE_PREFETCH < len {
                            let nh = *hashes.get_unchecked(i + PROBE_PREFETCH);
                            prefetch_read(slots.add((nh as usize) & mask) as *const u8);
                        }
                        let row_id = base_id + i;
                        let addr = *all_addrs.add(row_id);
                        let cur = desc.mask_pair((addr as *const [u64; 2]).read_unaligned());
                        let hash = *hashes.get_unchecked(i);
                        let tag = hash_tag(hash);
                        let mut idx = (hash as usize) & mask;
                        let res = loop {
                            let entry = *slots.add(idx);
                            if entry == 0 {
                                *slots.add(idx) = pack_slot(tag, row_id as u32);
                                break u32::MAX;
                            }
                            let (etag, erow) = unpack_slot(entry);
                            if etag == tag {
                                let eaddr = *all_addrs.add(erow as usize);
                                let other =
                                    desc.mask_pair((eaddr as *const [u64; 2]).read_unaligned());
                                if cur == other {
                                    break erow;
                                }
                            }
                            idx = (idx + 1) & mask;
                        };
                        *out_found.get_unchecked_mut(i) = res;
                    }
                }
                KeyMode::HashedVarchar1 { text_off } => {
                    // 3-Pass chunked probe hiding DRAM/L3 latency on out-of-line URLs/strings:
                    // Pass 1a: read-only `slots` scan -> prefetch `eaddr` and `a`'s `View.address`.
                    let mut cand_erow = [u32::MAX; CHUNK];
                    for i in 0..len {
                        if i + PROBE_PREFETCH < len {
                            let nh = *hashes.get_unchecked(i + PROBE_PREFETCH);
                            prefetch_read(slots.add((nh as usize) & mask) as *const u8);
                        }
                        let hash = *hashes.get_unchecked(i);
                        let tag = hash_tag(hash);
                        let mut idx = (hash as usize) & mask;
                        let mut hit = u32::MAX;
                        loop {
                            let entry = *slots.add(idx);
                            if entry == 0 {
                                break;
                            }
                            let (etag, erow) = unpack_slot(entry);
                            if etag == tag {
                                hit = erow;
                                break;
                            }
                            idx = (idx + 1) & mask;
                        }
                        *cand_erow.get_unchecked_mut(i) = hit;
                        if hit != u32::MAX {
                            let eaddr = *all_addrs.add(hit as usize);
                            prefetch_read(eaddr as *const u8);
                            let addr = *all_addrs.add(base_id + i);
                            prefetch_inline_text_slot(SqlType::VARCHAR, addr, text_off);
                        }
                    }
                    // Pass 1b: `eaddr` now hot -> prefetch `b`'s out-of-line `View.address` (`+0`/`+64`).
                    for i in 0..len {
                        let erow = *cand_erow.get_unchecked(i);
                        if erow != u32::MAX {
                            let eaddr = *all_addrs.add(erow as usize);
                            if (eaddr as *const u64).read_unaligned() == *hashes.get_unchecked(i) {
                                prefetch_inline_text_slot(SqlType::VARCHAR, eaddr, text_off);
                            }
                        }
                    }
                    // Pass 2: verify exact key (both sides hot in L1/L2) or linear-probe & insert.
                    for i in 0..len {
                        let row_id = base_id + i;
                        let addr = *all_addrs.add(row_id);
                        let hash = *hashes.get_unchecked(i);
                        let erow = *cand_erow.get_unchecked(i);
                        if erow != u32::MAX {
                            let eaddr = *all_addrs.add(erow as usize);
                            if (eaddr as *const u64).read_unaligned() == hash
                                && is_same_stored_inline_varchar(
                                    (addr as usize + text_off) as *const u8,
                                    (eaddr as usize + text_off) as *const u8,
                                )
                            {
                                *out_found.get_unchecked_mut(i) = erow;
                                continue;
                            }
                        }
                        let tag = hash_tag(hash);
                        let mut idx = (hash as usize) & mask;
                        let res = loop {
                            let entry = *slots.add(idx);
                            if entry == 0 {
                                *slots.add(idx) = pack_slot(tag, row_id as u32);
                                break u32::MAX;
                            }
                            let (etag, cur_erow) = unpack_slot(entry);
                            if etag == tag {
                                let eaddr = *all_addrs.add(cur_erow as usize);
                                if (eaddr as *const u64).read_unaligned() == hash
                                    && is_same_stored_inline_varchar(
                                        (addr as usize + text_off) as *const u8,
                                        (eaddr as usize + text_off) as *const u8,
                                    )
                                {
                                    break cur_erow;
                                }
                            }
                            idx = (idx + 1) & mask;
                        };
                        *out_found.get_unchecked_mut(i) = res;
                    }
                }
                KeyMode::HashedU64Varchar { fixed_off, text_off } => {
                    // 3-Pass chunked probe for `(u64, VARCHAR)`.
                    let mut cand_erow = [u32::MAX; CHUNK];
                    for i in 0..len {
                        if i + PROBE_PREFETCH < len {
                            let nh = *hashes.get_unchecked(i + PROBE_PREFETCH);
                            prefetch_read(slots.add((nh as usize) & mask) as *const u8);
                        }
                        let hash = *hashes.get_unchecked(i);
                        let tag = hash_tag(hash);
                        let mut idx = (hash as usize) & mask;
                        let mut hit = u32::MAX;
                        loop {
                            let entry = *slots.add(idx);
                            if entry == 0 {
                                break;
                            }
                            let (etag, erow) = unpack_slot(entry);
                            if etag == tag {
                                hit = erow;
                                break;
                            }
                            idx = (idx + 1) & mask;
                        }
                        *cand_erow.get_unchecked_mut(i) = hit;
                        if hit != u32::MAX {
                            let eaddr = *all_addrs.add(hit as usize);
                            prefetch_read(eaddr as *const u8);
                            let addr = *all_addrs.add(base_id + i);
                            prefetch_inline_text_slot(SqlType::VARCHAR, addr, text_off);
                        }
                    }
                    for i in 0..len {
                        let erow = *cand_erow.get_unchecked(i);
                        if erow != u32::MAX {
                            let eaddr = *all_addrs.add(erow as usize);
                            if (eaddr as *const u64).read_unaligned() == *hashes.get_unchecked(i) {
                                prefetch_inline_text_slot(SqlType::VARCHAR, eaddr, text_off);
                            }
                        }
                    }
                    for i in 0..len {
                        let row_id = base_id + i;
                        let addr = *all_addrs.add(row_id);
                        let cur_fixed =
                            ((addr as usize + fixed_off) as *const u64).read_unaligned();
                        let hash = *hashes.get_unchecked(i);
                        let erow = *cand_erow.get_unchecked(i);
                        if erow != u32::MAX {
                            let eaddr = *all_addrs.add(erow as usize);
                            if (eaddr as *const u64).read_unaligned() == hash
                                && ((eaddr as usize + fixed_off) as *const u64).read_unaligned()
                                    == cur_fixed
                                && is_same_stored_inline_varchar(
                                    (addr as usize + text_off) as *const u8,
                                    (eaddr as usize + text_off) as *const u8,
                                )
                            {
                                *out_found.get_unchecked_mut(i) = erow;
                                continue;
                            }
                        }
                        let tag = hash_tag(hash);
                        let mut idx = (hash as usize) & mask;
                        let res = loop {
                            let entry = *slots.add(idx);
                            if entry == 0 {
                                *slots.add(idx) = pack_slot(tag, row_id as u32);
                                break u32::MAX;
                            }
                            let (etag, cur_erow) = unpack_slot(entry);
                            if etag == tag {
                                let eaddr = *all_addrs.add(cur_erow as usize);
                                if (eaddr as *const u64).read_unaligned() == hash
                                    && ((eaddr as usize + fixed_off) as *const u64).read_unaligned()
                                        == cur_fixed
                                    && is_same_stored_inline_varchar(
                                        (addr as usize + text_off) as *const u8,
                                        (eaddr as usize + text_off) as *const u8,
                                    )
                                {
                                    break cur_erow;
                                }
                            }
                            idx = (idx + 1) & mask;
                        };
                        *out_found.get_unchecked_mut(i) = res;
                    }
                }
                KeyMode::HashedU32Varchar { fixed_off, text_off } => {
                    // 3-Pass chunked probe for `(u32, VARCHAR)` (e.g., Q34 `GROUP BY 1, URL`).
                    let mut cand_erow = [u32::MAX; CHUNK];
                    for i in 0..len {
                        if i + PROBE_PREFETCH < len {
                            let nh = *hashes.get_unchecked(i + PROBE_PREFETCH);
                            prefetch_read(slots.add((nh as usize) & mask) as *const u8);
                        }
                        let hash = *hashes.get_unchecked(i);
                        let tag = hash_tag(hash);
                        let mut idx = (hash as usize) & mask;
                        let mut hit = u32::MAX;
                        loop {
                            let entry = *slots.add(idx);
                            if entry == 0 {
                                break;
                            }
                            let (etag, erow) = unpack_slot(entry);
                            if etag == tag {
                                hit = erow;
                                break;
                            }
                            idx = (idx + 1) & mask;
                        }
                        *cand_erow.get_unchecked_mut(i) = hit;
                        if hit != u32::MAX {
                            let eaddr = *all_addrs.add(hit as usize);
                            prefetch_read(eaddr as *const u8);
                            let addr = *all_addrs.add(base_id + i);
                            prefetch_inline_text_slot(SqlType::VARCHAR, addr, text_off);
                        }
                    }
                    for i in 0..len {
                        let erow = *cand_erow.get_unchecked(i);
                        if erow != u32::MAX {
                            let eaddr = *all_addrs.add(erow as usize);
                            if (eaddr as *const u64).read_unaligned() == *hashes.get_unchecked(i) {
                                prefetch_inline_text_slot(SqlType::VARCHAR, eaddr, text_off);
                            }
                        }
                    }
                    for i in 0..len {
                        let row_id = base_id + i;
                        let addr = *all_addrs.add(row_id);
                        let cur_fixed =
                            ((addr as usize + fixed_off) as *const u32).read_unaligned();
                        let hash = *hashes.get_unchecked(i);
                        let erow = *cand_erow.get_unchecked(i);
                        if erow != u32::MAX {
                            let eaddr = *all_addrs.add(erow as usize);
                            if (eaddr as *const u64).read_unaligned() == hash
                                && ((eaddr as usize + fixed_off) as *const u32).read_unaligned()
                                    == cur_fixed
                                && is_same_stored_inline_varchar(
                                    (addr as usize + text_off) as *const u8,
                                    (eaddr as usize + text_off) as *const u8,
                                )
                            {
                                *out_found.get_unchecked_mut(i) = erow;
                                continue;
                            }
                        }
                        let tag = hash_tag(hash);
                        let mut idx = (hash as usize) & mask;
                        let res = loop {
                            let entry = *slots.add(idx);
                            if entry == 0 {
                                *slots.add(idx) = pack_slot(tag, row_id as u32);
                                break u32::MAX;
                            }
                            let (etag, cur_erow) = unpack_slot(entry);
                            if etag == tag {
                                let eaddr = *all_addrs.add(cur_erow as usize);
                                if (eaddr as *const u64).read_unaligned() == hash
                                    && ((eaddr as usize + fixed_off) as *const u32).read_unaligned()
                                        == cur_fixed
                                    && is_same_stored_inline_varchar(
                                        (addr as usize + text_off) as *const u8,
                                        (eaddr as usize + text_off) as *const u8,
                                    )
                                {
                                    break cur_erow;
                                }
                            }
                            idx = (idx + 1) & mask;
                        };
                        *out_found.get_unchecked_mut(i) = res;
                    }
                }
                KeyMode::HashedGeneric => {
                    let has_var_texts = key
                        .layout
                        .fields()
                        .iter()
                        .any(|f| f.ty.is_variable() && f.ty.tag() != tag::ARRAY);
                    let mut cand_erow = [u32::MAX; CHUNK];
                    for i in 0..len {
                        if i + PROBE_PREFETCH < len {
                            let nh = *hashes.get_unchecked(i + PROBE_PREFETCH);
                            prefetch_read(slots.add((nh as usize) & mask) as *const u8);
                        }
                        let hash = *hashes.get_unchecked(i);
                        let tag = hash_tag(hash);
                        let mut idx = (hash as usize) & mask;
                        let mut hit = u32::MAX;
                        loop {
                            let entry = *slots.add(idx);
                            if entry == 0 {
                                break;
                            }
                            let (etag, erow) = unpack_slot(entry);
                            if etag == tag {
                                hit = erow;
                                break;
                            }
                            idx = (idx + 1) & mask;
                        }
                        *cand_erow.get_unchecked_mut(i) = hit;
                        if hit != u32::MAX {
                            let eaddr = *all_addrs.add(hit as usize);
                            prefetch_read(eaddr as *const u8);
                            if has_var_texts {
                                let addr = *all_addrs.add(base_id + i);
                                prefetch_generic_key_texts(&key.layout, addr);
                            }
                        }
                    }
                    if has_var_texts {
                        for i in 0..len {
                            let erow = *cand_erow.get_unchecked(i);
                            if erow != u32::MAX {
                                let eaddr = *all_addrs.add(erow as usize);
                                if (eaddr as *const u64).read_unaligned()
                                    == *hashes.get_unchecked(i)
                                {
                                    prefetch_generic_key_texts(&key.layout, eaddr);
                                }
                            }
                        }
                    }
                    for i in 0..len {
                        let row_id = base_id + i;
                        let addr = *all_addrs.add(row_id);
                        let hash = *hashes.get_unchecked(i);
                        let erow = *cand_erow.get_unchecked(i);
                        if erow != u32::MAX {
                            let eaddr = *all_addrs.add(erow as usize);
                            if (eaddr as *const u64).read_unaligned() == hash
                                && has_same_key(
                                    &key.shape,
                                    &key.layout,
                                    addr as *const u8,
                                    eaddr as *const u8,
                                )?
                            {
                                *out_found.get_unchecked_mut(i) = erow;
                                continue;
                            }
                        }
                        let tag = hash_tag(hash);
                        let mut idx = (hash as usize) & mask;
                        let res = loop {
                            let entry = *slots.add(idx);
                            if entry == 0 {
                                *slots.add(idx) = pack_slot(tag, row_id as u32);
                                break u32::MAX;
                            }
                            let (etag, cur_erow) = unpack_slot(entry);
                            if etag == tag {
                                let eaddr = *all_addrs.add(cur_erow as usize);
                                if (eaddr as *const u64).read_unaligned() == hash
                                    && has_same_key(
                                        &key.shape,
                                        &key.layout,
                                        addr as *const u8,
                                        eaddr as *const u8,
                                    )?
                                {
                                    break cur_erow;
                                }
                            }
                            idx = (idx + 1) & mask;
                        };
                        *out_found.get_unchecked_mut(i) = res;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Monomorphic, zero-bounds-check, SIMD-dispatched, software-prefetched hash probe over a chunk
/// of `len <= CHUNK` rows all sharing `mode`. Writes `u32::MAX` for each newly inserted row or
/// the existing `row_id` for each duplicate into `out_found[..len]`.
///
/// # Safety
/// - `slots` points to `mask + 1` valid `u64` slots with `< 50%` load after inserting `len` rows.
/// - `all_addrs` points to at least `base_id + len` valid row addresses matching `mode`.
/// - Every `row_id` stored in `slots` indexes a valid entry of `all_addrs` with the same `mode`.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
unsafe fn probe_chunk_same_mode(
    tier: Tier,
    mode: KeyMode,
    key: &KeySpec,
    slots: *mut u64,
    mask: usize,
    all_addrs: *const u64,
    base_id: usize,
    hashes: &[u64; CHUNK],
    len: usize,
    out_found: &mut [u32; CHUNK],
) -> KernelResult<()> {
    dispatch(
        tier,
        ProbeChunkSameModeTask {
            mode,
            key,
            slots,
            mask,
            all_addrs,
            base_id,
            hashes,
            len,
            out_found,
        },
    )
}

/// Monomorphic, software-prefetched probe for compact arg rows when `state_total > 0` and
/// `arg_mode == KeyMode::CompactPair(desc)` (mixed hashed-state + compact-arg rows).
///
/// # Safety
/// As for [`probe_chunk_same_mode`], with rows `< state_total` holding hashed pairs at `+8..+24`
/// and rows `>= state_total` holding compact pairs at `0..16`.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
unsafe fn probe_chunk_mixed_compact_pair(
    desc: CompactPairHash,
    state_total: usize,
    slots: *mut u64,
    mask: usize,
    all_addrs: *const u64,
    base_id: usize,
    hashes: &[u64; CHUNK],
    len: usize,
    out_found: &mut [u32; CHUNK],
) {
    // SAFETY: forwarded to the caller.
    unsafe {
        for i in 0..len {
            if i + PROBE_PREFETCH < len {
                let nh = *hashes.get_unchecked(i + PROBE_PREFETCH);
                prefetch_read(slots.add((nh as usize) & mask) as *const u8);
            }
            let row_id = base_id + i;
            let addr = *all_addrs.add(row_id);
            let cur = desc.mask_pair((addr as *const [u64; 2]).read_unaligned());
            let hash = *hashes.get_unchecked(i);
            let tag = hash_tag(hash);
            let mut idx = (hash as usize) & mask;
            let res = loop {
                let entry = *slots.add(idx);
                if entry == 0 {
                    *slots.add(idx) = pack_slot(tag, row_id as u32);
                    break u32::MAX;
                }
                let (etag, erow) = unpack_slot(entry);
                if etag == tag {
                    let eaddr = *all_addrs.add(erow as usize);
                    let other = if (erow as usize) < state_total {
                        desc.mask_pair(((eaddr + 8) as *const [u64; 2]).read_unaligned())
                    } else {
                        desc.mask_pair((eaddr as *const [u64; 2]).read_unaligned())
                    };
                    if cur == other {
                        break erow;
                    }
                }
                idx = (idx + 1) & mask;
            };
            *out_found.get_unchecked_mut(i) = res;
        }
    }
}

/// Builds `(runs, run_starts, total_rows)` from `buffers` and appends every flat row address into
/// `row_addrs`.
fn collect_runs_and_addrs(
    buffers: &mut [RowBuffer],
    stride: usize,
    runs: &mut AcVec<RowRun>,
    run_starts: &mut AcVec<u32>,
    row_addrs: &mut AcVec<u64>,
) -> KernelResult<usize> {
    runs.clear();
    run_starts.clear();
    let max_runs: usize = buffers.iter().map(RowBuffer::chunk_count).sum();
    runs.reserve(max_runs)?;
    let mut total = 0usize;
    for buffer in buffers.iter_mut() {
        buffer.runs(stride, runs)?;
    }
    for run in runs.iter() {
        total = total.saturating_add(run.rows);
    }
    if total >= MAX_INPLACE_ROWS {
        return Err(KernelError::invalid(
            "in-place partition row count exceeded",
        ));
    }
    run_starts.reserve(runs.len())?;
    row_addrs.reserve(total)?;
    let prev_len = row_addrs.len();
    // SAFETY: `row_addrs` reserved `total` elements past `prev_len`.
    let mut dst = unsafe { row_addrs.as_mut_ptr().add(prev_len) };
    let mut base_row = 0u32;
    let s = stride as u64;
    for run in runs.iter() {
        run_starts.push(base_row)?;
        let mut p = run.start as u64;
        for _ in 0..run.rows {
            // SAFETY: reserved `total` elements past `prev_len`.
            unsafe {
                dst.write(p);
                dst = dst.add(1);
            }
            p += s;
        }
        base_row += run.rows as u32;
    }
    // SAFETY: initialized exactly `total` elements past `prev_len`.
    unsafe { row_addrs.set_len(prev_len + total) };
    Ok(total)
}

/// Builds prefix `popcnt` array `word_prefix` over `live_bits` and returns total set bits.
fn build_word_prefix(live_bits: &[u64], word_prefix: &mut AcVec<u32>) -> KernelResult<usize> {
    word_prefix.clear();
    word_prefix.reserve(live_bits.len())?;
    let mut sum = 0u32;
    for &word in live_bits {
        word_prefix.push(sum)?;
        sum += word.count_ones();
    }
    Ok(sum as usize)
}

/// Returns the flat row index of the `rank`-th set bit in `live_bits`, using `word_prefix`.
#[inline(always)]
fn select_live_row(live_bits: &[u64], word_prefix: &[u32], rank: usize) -> Option<usize> {
    if live_bits.is_empty() {
        return None;
    }
    let rank_u32 = rank as u32;
    // Last word whose prefix sum is `<= rank`.
    let w = word_prefix
        .partition_point(|&p| p <= rank_u32)
        .checked_sub(1)?;
    let mut rem = rank_u32 - word_prefix[w];
    let mut bits = live_bits[w];
    while bits != 0 {
        let bit = bits.trailing_zeros();
        if rem == 0 {
            return Some(w * 64 + bit as usize);
        }
        rem -= 1;
        bits &= bits - 1;
    }
    None
}

/// Resolves flat `row_id` into its raw byte address across `runs` (`stride` bytes per row).
#[inline(always)]
fn flat_row_addr(runs: &[RowRun], run_starts: &[u32], stride: usize, row_id: usize) -> u64 {
    let idx = run_starts
        .partition_point(|&start| (start as usize) <= row_id)
        .saturating_sub(1);
    let off = row_id - run_starts[idx] as usize;
    runs[idx].start as u64 + (off * stride) as u64
}

/// Shared retained spilled [`RowBuffer`]s with flattened [`RowRun`]s and a live-row bitset,
/// backing both [`InPlaceStateGroups`] and each section of [`InPlaceArgGroups`].
struct LiveRuns {
    buffers: AcVec<RowBuffer>,
    runs: AcVec<RowRun>,
    run_starts: AcVec<u32>,
    live_bits: AcVec<u64>,
    word_prefix: AcVec<u32>,
    live_count: usize,
    total_rows: usize,
    row_size: usize,
}

impl LiveRuns {
    fn empty(
        buffers: AcVec<RowBuffer>,
        runs: AcVec<RowRun>,
        run_starts: AcVec<u32>,
        row_size: usize,
        allocator: &QdbAllocator,
    ) -> Self {
        Self {
            buffers,
            runs,
            run_starts,
            live_bits: AcVec::new_in(allocator.clone()),
            word_prefix: AcVec::new_in(allocator.clone()),
            live_count: 0,
            total_rows: 0,
            row_size,
        }
    }

    #[inline(always)]
    fn flat_addr(&self, flat: usize) -> u64 {
        flat_row_addr(&self.runs, &self.run_starts, self.row_size, flat)
    }

    #[inline(always)]
    fn locate_flat(&self, rank: usize) -> Option<usize> {
        if rank >= self.live_count {
            return None;
        }
        select_live_row(&self.live_bits, &self.word_prefix, rank)
    }

    fn buffer_bytes(&self) -> usize {
        self.buffers
            .iter()
            .map(RowBuffer::allocated_bytes)
            .fold(0usize, usize::saturating_add)
    }

    fn bytes(&self) -> usize {
        self.buffer_bytes()
            .saturating_add(self.runs.capacity() * size_of::<RowRun>())
            .saturating_add(self.run_starts.capacity() * size_of::<u32>())
            .saturating_add(self.live_bits.capacity() * size_of::<u64>())
            .saturating_add(self.word_prefix.capacity() * size_of::<u32>())
    }

    fn free(&mut self, all: &mut Excess) {
        self.buffers.renew(all);
        self.runs.renew(all);
        self.run_starts.renew(all);
        self.live_bits.renew(all);
        self.word_prefix.renew(all);
        self.live_count = 0;
        self.total_rows = 0;
    }

    /// Collects up to `max_rows` live `(key, state)` rows starting at rank `from`, reusing
    /// `cursor` for O(1) sequential resumption across batches and accelerating full 64-bit live
    /// words (`word == u64::MAX`) with tight pointer arithmetic.
    #[allow(clippy::too_many_arguments)]
    fn collect_state_range_cursor(
        &self,
        from: usize,
        max_rows: usize,
        key_size: usize,
        reads_keys: bool,
        reads_states: bool,
        cursor: &mut Option<LiveReadCursor>,
        keys: &mut AcVec<u64>,
        states: &mut AcVec<u64>,
    ) -> KernelResult<usize> {
        let count = max_rows.min(self.live_count.saturating_sub(from));
        if count == 0 {
            if reads_keys {
                keys.clear();
            }
            if reads_states {
                states.clear();
            }
            return Ok(0);
        }
        if reads_keys {
            keys.clear();
            keys.reserve(count)?;
        }
        if reads_states {
            states.clear();
            states.reserve(count)?;
        }
        let (mut word_idx, mut bit_offset, mut run_idx) = match *cursor {
            Some(c) if c.section == 0 && c.next_rank == from => {
                (c.word_idx, c.bit_offset, c.run_idx)
            }
            _ => {
                let first_flat = select_live_row(&self.live_bits, &self.word_prefix, from)
                    .ok_or_else(|| KernelError::invalid("in-place group rank out of bounds"))?;
                let r_idx = self
                    .run_starts
                    .partition_point(|&start| (start as usize) <= first_flat)
                    .saturating_sub(1);
                (first_flat / 64, first_flat % 64, r_idx)
            }
        };
        let mut run_start = self.run_starts[run_idx] as usize;
        let mut run_end = run_start + self.runs[run_idx].rows;
        let stride = self.row_size as u64;
        let mut run_base =
            (self.runs[run_idx].start as u64).wrapping_sub(run_start as u64 * stride);
        let mut collected = 0usize;
        let key_size_u64 = key_size as u64;
        let k_dst = keys.as_mut_ptr();
        let s_dst = states.as_mut_ptr();
        while collected < count && word_idx < self.live_bits.len() {
            let mut word = self.live_bits[word_idx];
            if bit_offset > 0 {
                word &= !((1u64 << bit_offset) - 1);
            }
            let base_row = word_idx * 64;
            if word == u64::MAX && collected + 64 <= count {
                while base_row >= run_end {
                    run_idx += 1;
                    run_start = self.run_starts[run_idx] as usize;
                    run_end = run_start + self.runs[run_idx].rows;
                    run_base =
                        (self.runs[run_idx].start as u64).wrapping_sub(run_start as u64 * stride);
                }
                if base_row + 64 <= run_end {
                    let mut addr = run_base.wrapping_add(base_row as u64 * stride);
                    // SAFETY: `keys` / `states` reserved `count >= collected + 64` entries.
                    unsafe {
                        if reads_keys && reads_states {
                            for k in 0..64 {
                                *k_dst.add(collected + k) = addr;
                                *s_dst.add(collected + k) = addr + key_size_u64;
                                addr += stride;
                            }
                        } else if reads_keys {
                            for k in 0..64 {
                                *k_dst.add(collected + k) = addr;
                                addr += stride;
                            }
                        } else if reads_states {
                            for k in 0..64 {
                                *s_dst.add(collected + k) = addr + key_size_u64;
                                addr += stride;
                            }
                        }
                    }
                    collected += 64;
                    word_idx += 1;
                    bit_offset = 0;
                    continue;
                }
            }
            let mut is_stopped_mid_word = false;
            while word != 0 {
                let bit = word.trailing_zeros() as usize;
                word &= word - 1;
                let flat = base_row + bit;
                if flat >= run_end {
                    loop {
                        run_idx += 1;
                        run_start = self.run_starts[run_idx] as usize;
                        run_end = run_start + self.runs[run_idx].rows;
                        if flat < run_end {
                            break;
                        }
                    }
                    run_base =
                        (self.runs[run_idx].start as u64).wrapping_sub(run_start as u64 * stride);
                }
                let addr = run_base.wrapping_add(flat as u64 * stride);
                // SAFETY: `keys` / `states` reserved `count > collected` entries.
                unsafe {
                    if reads_keys {
                        *k_dst.add(collected) = addr;
                    }
                    if reads_states {
                        *s_dst.add(collected) = addr + key_size_u64;
                    }
                }
                collected += 1;
                if collected == count {
                    if bit + 1 < 64 {
                        bit_offset = bit + 1;
                    } else {
                        word_idx += 1;
                        bit_offset = 0;
                    }
                    is_stopped_mid_word = true;
                    break;
                }
            }
            if is_stopped_mid_word {
                break;
            }
            word_idx += 1;
            bit_offset = 0;
        }
        // SAFETY: initialized `collected` entries in `keys` and/or `states`.
        unsafe {
            if reads_keys {
                keys.set_len(collected);
            }
            if reads_states {
                states.set_len(collected);
            }
        }
        *cursor = Some(LiveReadCursor {
            next_rank: from + collected,
            word_idx,
            bit_offset,
            run_idx,
            dup_pos: 0,
            section: 0,
        });
        Ok(collected)
    }
}

/// G-1A: In-place merged `(key, state)` partition keeping the spilled [`RowBuffer`]s directly
/// with zero key/state row copies and a compact live-row bitset.
pub(super) struct InPlaceStateGroups {
    live: LiveRuns,
    key_size: usize,
    state_size: usize,
}

// SAFETY: owns `live.buffers` exclusively; `live.runs` point into `live.buffers`.
unsafe impl Send for InPlaceStateGroups {}
// SAFETY: read-only access after merge; `free` is exclusive per `Grouping::free_part` contract.
unsafe impl Sync for InPlaceStateGroups {}

impl InPlaceStateGroups {
    #[inline(always)]
    pub(super) fn len(&self) -> usize {
        self.live.live_count
    }

    #[inline(always)]
    pub(super) fn total_rows(&self) -> usize {
        self.live.total_rows
    }

    pub(super) fn buffer_bytes(&self) -> usize {
        self.live.buffer_bytes()
    }

    pub(super) fn bytes(&self) -> usize {
        self.live.bytes()
    }

    pub(super) fn free(&mut self) {
        let mut all = Excess::new(usize::MAX);
        self.live.free(&mut all);
    }

    /// Returns `(key_addr, state_addr)` of the `group_idx`-th live group (`0..self.len()`).
    #[inline(always)]
    pub(super) fn locate(&self, group_idx: usize) -> Option<(u64, u64)> {
        let flat = self.live.locate_flat(group_idx)?;
        let addr = self.live.flat_addr(flat);
        Some((addr, addr + self.key_size as u64))
    }

    /// Populates `keys` and `states` with up to `max_rows` live groups starting at group rank
    /// `from`, resuming sequentially via `cursor`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn collect_range_cursor(
        &self,
        from: usize,
        max_rows: usize,
        reads_keys: bool,
        reads_states: bool,
        cursor: &mut Option<LiveReadCursor>,
        keys: &mut AcVec<u64>,
        states: &mut AcVec<u64>,
    ) -> KernelResult<usize> {
        self.live.collect_state_range_cursor(
            from,
            max_rows,
            self.key_size,
            reads_keys,
            reads_states,
            cursor,
            keys,
            states,
        )
    }

    /// Compacts all live rows into a tight contiguous [`StoredGroups`] (used for mostly-dead
    /// retained partitions so spilled [`RowBuffer`]s can be freed immediately).
    pub(super) fn compact_to_stored(
        &self,
        spec: &GroupSpec,
        allocator: &QdbAllocator,
    ) -> KernelResult<StoredGroups> {
        let mut keys = RowArray::new(spec.key_size(), allocator)?;
        let mut states = RowArray::new(spec.state_size, allocator)?;
        if self.live.live_count == 0 {
            return Ok(StoredGroups { keys, states });
        }
        keys.extend(self.live.live_count)?;
        states.extend(self.live.live_count)?;
        let mut dst_idx = 0usize;
        let mut run_idx = 0usize;
        let mut run_end = self.live.runs.first().map_or(0, |r| r.rows);
        for (w, &bits) in self.live.live_bits.iter().enumerate() {
            let mut word = bits;
            let base = w * 64;
            while word != 0 {
                let bit = word.trailing_zeros() as usize;
                word &= word - 1;
                let flat = base + bit;
                while flat >= run_end {
                    run_idx += 1;
                    run_end = self.live.run_starts[run_idx] as usize + self.live.runs[run_idx].rows;
                }
                let off = flat - self.live.run_starts[run_idx] as usize;
                let src = self.live.runs[run_idx].start as u64 + (off * self.live.row_size) as u64;
                // SAFETY: `src` holds `(key, state)`; `keys` and `states` have room for `live_count`.
                unsafe {
                    copy_row(src, keys.row(dst_idx), self.key_size);
                    copy_row(
                        src + self.key_size as u64,
                        states.row(dst_idx),
                        self.state_size,
                    );
                }
                dst_idx += 1;
            }
        }
        debug_assert_eq!(dst_idx, self.live.live_count);
        Ok(StoredGroups { keys, states })
    }
}

/// Merges `buffers` of packed `(key, state)` rows in-place with zero row copies (G-1A).
///
/// # Safety
/// Every buffer in `buffers` holds valid packed `(key, state)` rows of `spec`, whose key texts
/// remain readable for the call and for as long as the returned [`InPlaceStateGroups`] lives.
pub(super) unsafe fn merge_state_buffers_inplace(
    spec: &GroupSpec,
    tier: Tier,
    mut buffers: AcVec<RowBuffer>,
    estimated_groups: usize,
    scratch: &mut InPlaceScratch,
    allocator: &QdbAllocator,
) -> KernelResult<InPlaceStateGroups> {
    let key = spec.key()?;
    let mode = KeyMode::for_state(spec)?;
    let row_size = spec.row_size();
    let key_size = spec.key_size();
    let state_size = spec.state_size;

    let mut runs = std::mem::replace(
        &mut scratch.recycle_state_runs,
        AcVec::new_in(allocator.clone()),
    );
    let mut run_starts = std::mem::replace(
        &mut scratch.recycle_state_starts,
        AcVec::new_in(allocator.clone()),
    );
    scratch.row_addrs.clear();
    let total_rows = collect_runs_and_addrs(
        &mut buffers,
        row_size,
        &mut runs,
        &mut run_starts,
        &mut scratch.row_addrs,
    )?;

    if total_rows == 0 {
        return Ok(InPlaceStateGroups {
            live: LiveRuns::empty(buffers, runs, run_starts, row_size, allocator),
            key_size,
            state_size,
        });
    }

    let word_count = total_rows.div_ceil(64);
    let mut live_bits = std::mem::replace(
        &mut scratch.recycle_state_bits,
        AcVec::new_in(allocator.clone()),
    );
    live_bits.clear();
    live_bits.resize(word_count, 0u64)?;

    let init_cap = estimated_groups
        .min(total_rows)
        .saturating_mul(2)
        .clamp(MIN_SLOTS, MAX_INITIAL_SLOTS);
    let mut cap = scratch.prepare_slots(init_cap)?;
    let mut mask = cap - 1;
    let mut live_count = 0usize;
    scratch.into_states.clear();
    scratch.from_states.clear();
    let is_sole_count_star = spec.is_sole_count_star;

    let mut hashes = [0u64; CHUNK];
    let mut found = [u32::MAX; CHUNK];
    let live_bits_ptr = live_bits.as_mut_ptr();

    for first in (0..total_rows).step_by(CHUNK) {
        let len = CHUNK.min(total_rows - first);
        while (live_count + len) * 2 >= cap {
            let row_addrs = scratch.row_addrs.as_ptr();
            // SAFETY: `row_addrs` is not mutated during `grow_slots` and `id < total_rows`.
            cap = scratch.grow_slots(allocator, |id| unsafe {
                hash_stored_row(mode, *row_addrs.add(id as usize))
            })?;
            mask = cap - 1;
        }
        let all_addrs = scratch.row_addrs.as_ptr();
        let slots_ptr = scratch.slots_ptr();
        // SAFETY: `all_addrs + first` has `len` valid rows; `slots_ptr` has `< 50%` load for `len` inserts.
        unsafe {
            fill_chunk_hashes(tier, mode, all_addrs.add(first), len, &mut hashes);
            probe_chunk_same_mode(
                tier, mode, key, slots_ptr, mask, all_addrs, first, &hashes, len, &mut found,
            )?;
        }
        for (i, &hit) in found[..len].iter().enumerate() {
            let row_id = first + i;
            if hit == u32::MAX {
                // SAFETY: `row_id < total_rows`, so `row_id / 64 < live_bits.len()`.
                unsafe { *live_bits_ptr.add(row_id >> 6) |= 1u64 << (row_id & 63) };
                live_count += 1;
            } else if state_size > 0 {
                // SAFETY: `hit < total_rows` and `row_id < total_rows`.
                let first_state = unsafe { *all_addrs.add(hit as usize) } + key_size as u64;
                let dup_state = unsafe { *all_addrs.add(row_id) } + key_size as u64;
                if is_sole_count_star {
                    // SAFETY: sole `COUNT(*)` stores `i64` directly at `key_size`.
                    unsafe {
                        let dst = first_state as *mut i64;
                        let src = (dup_state as *const i64).read_unaligned();
                        dst.write_unaligned(dst.read_unaligned() + src);
                    }
                } else {
                    scratch.into_states.push(first_state)?;
                    scratch.from_states.push(dup_state)?;
                }
            }
        }
        if !scratch.into_states.is_empty() {
            // Flush per CHUNK while `first_state` and `dup_state` are still L1D-hot from probe.
            // SAFETY: disjoint state rows inside `buffers`, owned exclusively here.
            unsafe {
                merge_states(
                    spec,
                    &scratch.into_states,
                    &scratch.from_states,
                    &mut scratch.empty_heaps,
                )?;
            }
            scratch.into_states.clear();
            scratch.from_states.clear();
        }
    }

    let mut word_prefix = std::mem::replace(
        &mut scratch.recycle_state_prefix,
        AcVec::new_in(allocator.clone()),
    );
    let counted = build_word_prefix(&live_bits, &mut word_prefix)?;
    debug_assert_eq!(counted, live_count);
    scratch.last_ratio = Some((total_rows, live_count));

    Ok(InPlaceStateGroups {
        live: LiveRuns {
            buffers,
            runs,
            run_starts,
            live_bits,
            word_prefix,
            live_count,
            total_rows,
            row_size,
        },
        key_size,
        state_size,
    })
}

/// Location of a single group inside [`InPlaceArgGroups`].
#[derive(Copy, Clone, Debug)]
pub(super) enum ArgGroupLocation {
    /// Lives in `state` buffers with full `(key, state)` using standard `&key.layout`.
    State { key_addr: u64, state_addr: u64 },
    /// Lives in `arg` buffers with materialized multi-row state in `dup_states`.
    DupArg { arg_addr: u64, state_addr: u64 },
    /// Lives in `arg` buffers as a singleton (zero state allocated during merge).
    SingletonArg { arg_addr: u64 },
    /// Lives in `arg` buffers for sole `COUNT(*)` with its flat per-row `u32` occurrence count.
    CountedArg { arg_addr: u64, count: u32 },
}

/// G-1B + G-3: In-place merged compact argument-row partition (plus optional early state rows)
/// with **lazy aggregate state creation**: singleton keys never allocate aggregate states during
/// merge; only keys appearing `>= 2` times materialize states in `dup_states` (or, for sole
/// `COUNT(*)`, accumulate branchlessly into a flat `arg_counts` array).
pub(super) struct InPlaceArgGroups {
    state: LiveRuns,
    arg: LiveRuns,
    /// Materialized aggregate states ONLY for arg-buffer keys that had `>= 2` occurrences
    /// (unused when `arg_counts` is active for sole `COUNT(*)`).
    dup_states: RowArray,
    /// `dup_arg_rows[dup_idx]` = flat `arg_row_id` of the first occurrence in `arg.runs`.
    dup_arg_rows: AcVec<u32>,
    /// Sorted ascending by `arg_row_id`: `(arg_row_id, dup_idx)` for O(1) sequential merge and
    /// O(log D) random lookup.
    dup_by_arg: AcVec<(u32, u32)>,
    /// Flat per-arg-row counts for sole `COUNT(*)` (`0` for duplicate rows, `>= 1` for live
    /// first-occurrence rows); empty for all other specs.
    arg_counts: AcVec<u32>,
    key_size: usize,
    is_hashless_pair: bool,
}

// SAFETY: owns `state.buffers`, `arg.buffers`, and `dup_states` exclusively.
unsafe impl Send for InPlaceArgGroups {}
// SAFETY: read-only access after merge; `free` is exclusive per `Grouping::free_part` contract.
unsafe impl Sync for InPlaceArgGroups {}

impl InPlaceArgGroups {
    #[inline(always)]
    pub(super) fn len(&self) -> usize {
        self.state.live_count + self.arg.live_count
    }

    #[inline(always)]
    pub(super) fn state_live_count(&self) -> usize {
        self.state.live_count
    }

    #[inline(always)]
    pub(super) fn arg_live_count(&self) -> usize {
        self.arg.live_count
    }

    #[inline(always)]
    pub(super) fn total_rows(&self) -> usize {
        self.state.total_rows + self.arg.total_rows
    }

    #[inline(always)]
    pub(super) fn dup_count(&self) -> usize {
        self.dup_states.len()
    }

    #[inline(always)]
    pub(super) fn is_hashless_pair(&self) -> bool {
        self.is_hashless_pair
    }

    #[inline(always)]
    pub(super) fn has_arg_counts(&self) -> bool {
        !self.arg_counts.is_empty()
    }

    #[inline(always)]
    pub(super) fn arg_counts(&self) -> &[u32] {
        &self.arg_counts
    }

    #[inline(always)]
    pub(super) fn arg_count(&self, arg_row_id: usize) -> u32 {
        self.arg_counts[arg_row_id]
    }

    /// Returns `(arg_key_addr, state_addr)` for duplicate group `dup_idx` (`0..self.dup_count()`).
    #[inline(always)]
    pub(super) fn dup_key_and_state(&self, dup_idx: usize) -> (u64, u64) {
        let arg_id = self.dup_arg_rows[dup_idx] as usize;
        (self.arg.flat_addr(arg_id), self.dup_states.row(dup_idx))
    }

    /// Returns the state address for duplicate group `dup_idx` (`0..self.dup_count()`).
    #[inline(always)]
    pub(super) fn dup_state_addr(&self, dup_idx: usize) -> u64 {
        self.dup_states.row(dup_idx)
    }

    /// Returns the raw address of flat arg row `arg_row_id` (`0..self.arg.total_rows`).
    #[inline(always)]
    pub(super) fn arg_row_addr(&self, arg_row_id: usize) -> u64 {
        self.arg.flat_addr(arg_row_id)
    }

    /// Returns `(key_addr, state_addr)` of the `idx`-th live group in `state` buffers.
    #[inline(always)]
    pub(super) fn locate_state_group(&self, idx: usize) -> Option<(u64, u64)> {
        let flat = self.state.locate_flat(idx)?;
        let addr = self.state.flat_addr(flat);
        Some((addr, addr + self.key_size as u64))
    }

    /// Locates group `group_idx` (`0..self.len()`) for random `GroupReader::fetch` or two-stage Top-N.
    pub(super) fn locate_group(&self, group_idx: usize) -> Option<ArgGroupLocation> {
        if group_idx < self.state.live_count {
            let (key_addr, state_addr) = self.locate_state_group(group_idx)?;
            return Some(ArgGroupLocation::State { key_addr, state_addr });
        }
        let arg_rank = group_idx - self.state.live_count;
        let flat = self.arg.locate_flat(arg_rank)?;
        let arg_addr = self.arg.flat_addr(flat);
        if !self.arg_counts.is_empty() {
            return Some(ArgGroupLocation::CountedArg { arg_addr, count: self.arg_counts[flat] });
        }
        if let Ok(pos) = self
            .dup_by_arg
            .binary_search_by_key(&(flat as u32), |&(id, _)| id)
        {
            let dup_idx = self.dup_by_arg[pos].1 as usize;
            Some(ArgGroupLocation::DupArg { arg_addr, state_addr: self.dup_states.row(dup_idx) })
        } else {
            Some(ArgGroupLocation::SingletonArg { arg_addr })
        }
    }

    /// Collects up to `max_rows` live groups from `state` buffers starting at rank `from`,
    /// resuming sequentially via `cursor`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn collect_state_range_cursor(
        &self,
        from: usize,
        max_rows: usize,
        reads_keys: bool,
        reads_states: bool,
        cursor: &mut Option<LiveReadCursor>,
        keys: &mut AcVec<u64>,
        states: &mut AcVec<u64>,
    ) -> KernelResult<usize> {
        self.state.collect_state_range_cursor(
            from,
            max_rows,
            self.key_size,
            reads_keys,
            reads_states,
            cursor,
            keys,
            states,
        )
    }

    /// Collects up to `max_rows` live groups from `arg` buffers starting at arg-group rank
    /// `arg_from`, resuming sequentially via `cursor`.
    ///
    /// Writes `dup_state_addr` (`!= 0`) into `states` for duplicates and `0` for singletons.
    /// When `has_singleton_slots` is true, also appends `(pos_in_batch, arg_addr)` to
    /// `singleton_slots` for lazy state materialization; when false (direct zero-state singleton
    /// emission or 0-agg queries), skips `singleton_slots` completely.
    ///
    /// Returns `(collected_rows, batch_dup_count)`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn collect_arg_range_cursor(
        &self,
        arg_from: usize,
        max_rows: usize,
        reads_keys: bool,
        reads_states: bool,
        has_singleton_slots: bool,
        cursor: &mut Option<LiveReadCursor>,
        keys: &mut AcVec<u64>,
        states: &mut AcVec<u64>,
        singleton_slots: &mut AcVec<(usize, u64)>,
    ) -> KernelResult<(usize, usize)> {
        singleton_slots.clear();
        let count = max_rows.min(self.arg.live_count.saturating_sub(arg_from));
        if count == 0 {
            if reads_keys {
                keys.clear();
            }
            if reads_states {
                states.clear();
            }
            return Ok((0, 0));
        }
        if reads_keys {
            keys.clear();
            keys.reserve(count)?;
        }
        if reads_states {
            states.clear();
            states.reserve(count)?;
        }
        if !self.arg_counts.is_empty() {
            let (mut word_idx, mut bit_offset, mut run_idx) = match *cursor {
                Some(c) if c.section == 1 && c.next_rank == arg_from => {
                    (c.word_idx, c.bit_offset, c.run_idx)
                }
                _ => {
                    let first_flat =
                        select_live_row(&self.arg.live_bits, &self.arg.word_prefix, arg_from)
                            .ok_or_else(|| {
                                KernelError::invalid("in-place arg group rank out of bounds")
                            })?;
                    let r_idx = self
                        .arg
                        .run_starts
                        .partition_point(|&start| (start as usize) <= first_flat)
                        .saturating_sub(1);
                    (first_flat / 64, first_flat % 64, r_idx)
                }
            };
            let mut run_start = self.arg.run_starts[run_idx] as usize;
            let mut run_end = run_start + self.arg.runs[run_idx].rows;
            let stride = self.arg.row_size as u64;
            let mut run_base =
                (self.arg.runs[run_idx].start as u64).wrapping_sub(run_start as u64 * stride);
            let mut collected = 0usize;
            let counts_ptr = self.arg_counts.as_ptr();
            let k_dst = keys.as_mut_ptr();
            let s_dst = states.as_mut_ptr();
            while collected < count && word_idx < self.arg.live_bits.len() {
                let mut word = self.arg.live_bits[word_idx];
                if bit_offset > 0 {
                    word &= !((1u64 << bit_offset) - 1);
                }
                let base_row = word_idx * 64;
                if word == u64::MAX && collected + 64 <= count {
                    while base_row >= run_end {
                        run_idx += 1;
                        run_start = self.arg.run_starts[run_idx] as usize;
                        run_end = run_start + self.arg.runs[run_idx].rows;
                        run_base = (self.arg.runs[run_idx].start as u64)
                            .wrapping_sub(run_start as u64 * stride);
                    }
                    if base_row + 64 <= run_end {
                        // SAFETY: `keys` and `states` reserved `count >= collected + 64` and
                        // `base_row + 64 <= self.arg_counts.len()`.
                        unsafe {
                            if reads_keys {
                                let mut a = run_base.wrapping_add(base_row as u64 * stride);
                                for k in 0..64 {
                                    *k_dst.add(collected + k) = a;
                                    a += stride;
                                }
                            }
                            if reads_states {
                                for k in 0..64 {
                                    *s_dst.add(collected + k) =
                                        *counts_ptr.add(base_row + k) as u64;
                                }
                            }
                        }
                        collected += 64;
                        word_idx += 1;
                        bit_offset = 0;
                        continue;
                    }
                }
                let mut is_stopped_mid_word = false;
                while word != 0 {
                    let bit = word.trailing_zeros() as usize;
                    word &= word - 1;
                    let flat = base_row + bit;
                    if flat >= run_end {
                        loop {
                            run_idx += 1;
                            run_start = self.arg.run_starts[run_idx] as usize;
                            run_end = run_start + self.arg.runs[run_idx].rows;
                            if flat < run_end {
                                break;
                            }
                        }
                        run_base = (self.arg.runs[run_idx].start as u64)
                            .wrapping_sub(run_start as u64 * stride);
                    }
                    // SAFETY: reserved `count > collected` and `flat < self.arg_counts.len()`.
                    unsafe {
                        if reads_keys {
                            *k_dst.add(collected) = run_base.wrapping_add(flat as u64 * stride);
                        }
                        if reads_states {
                            *s_dst.add(collected) = *counts_ptr.add(flat) as u64;
                        }
                    }
                    collected += 1;
                    if collected == count {
                        if bit + 1 < 64 {
                            bit_offset = bit + 1;
                        } else {
                            word_idx += 1;
                            bit_offset = 0;
                        }
                        is_stopped_mid_word = true;
                        break;
                    }
                }
                if is_stopped_mid_word {
                    break;
                }
                word_idx += 1;
                bit_offset = 0;
            }
            // SAFETY: initialized `collected` entries in `keys` and `states`.
            unsafe {
                if reads_keys {
                    keys.set_len(collected);
                }
                if reads_states {
                    states.set_len(collected);
                }
            }
            *cursor = Some(LiveReadCursor {
                next_rank: arg_from + collected,
                word_idx,
                bit_offset,
                run_idx,
                dup_pos: 0,
                section: 1,
            });
            return Ok((collected, 0));
        }
        let dup_len = self.dup_by_arg.len();
        let dup_ptr = self.dup_by_arg.as_ptr();
        let (mut word_idx, mut bit_offset, mut run_idx, mut dup_pos) = match *cursor {
            Some(c) if c.section == 1 && c.next_rank == arg_from => {
                (c.word_idx, c.bit_offset, c.run_idx, c.dup_pos)
            }
            _ => {
                let first_flat =
                    select_live_row(&self.arg.live_bits, &self.arg.word_prefix, arg_from)
                        .ok_or_else(|| {
                            KernelError::invalid("in-place arg group rank out of bounds")
                        })?;
                let r_idx = self
                    .arg
                    .run_starts
                    .partition_point(|&start| (start as usize) <= first_flat)
                    .saturating_sub(1);
                let d_pos = self
                    .dup_by_arg
                    .partition_point(|&(id, _)| (id as usize) < first_flat);
                (first_flat / 64, first_flat % 64, r_idx, d_pos)
            }
        };
        let mut run_start = self.arg.run_starts[run_idx] as usize;
        let mut run_end = run_start + self.arg.runs[run_idx].rows;
        let stride = self.arg.row_size as u64;
        let mut run_base =
            (self.arg.runs[run_idx].start as u64).wrapping_sub(run_start as u64 * stride);
        let mut next_dup_id = if dup_pos < dup_len {
            // SAFETY: `dup_pos < dup_len`.
            unsafe { (*dup_ptr.add(dup_pos)).0 as usize }
        } else {
            usize::MAX
        };
        let mut collected = 0usize;
        let mut batch_dups = 0usize;
        let dup_states_base = self.dup_states.row(0);
        let dup_state_stride = self.dup_states.stride() as u64;
        let k_dst = keys.as_mut_ptr();
        let s_dst = states.as_mut_ptr();
        if has_singleton_slots {
            singleton_slots.reserve(count)?;
        }
        let mut sl_len = 0usize;
        let sl_dst = singleton_slots.as_mut_ptr();
        while collected < count && word_idx < self.arg.live_bits.len() {
            let mut word = self.arg.live_bits[word_idx];
            if bit_offset > 0 {
                word &= !((1u64 << bit_offset) - 1);
            }
            let base_row = word_idx * 64;
            if reads_states {
                while next_dup_id < base_row {
                    dup_pos += 1;
                    next_dup_id = if dup_pos < dup_len {
                        // SAFETY: `dup_pos < dup_len`.
                        unsafe { (*dup_ptr.add(dup_pos)).0 as usize }
                    } else {
                        usize::MAX
                    };
                }
            }
            let has_dup_in_word = reads_states && next_dup_id < base_row + 64;
            if word == u64::MAX && collected + 64 <= count && !has_dup_in_word {
                while base_row >= run_end {
                    run_idx += 1;
                    run_start = self.arg.run_starts[run_idx] as usize;
                    run_end = run_start + self.arg.runs[run_idx].rows;
                    run_base = (self.arg.runs[run_idx].start as u64)
                        .wrapping_sub(run_start as u64 * stride);
                }
                if base_row + 64 <= run_end {
                    let mut addr = run_base.wrapping_add(base_row as u64 * stride);
                    // SAFETY: `keys`, `states`, and `singleton_slots` reserved `count >= collected + 64`.
                    unsafe {
                        if reads_keys {
                            let mut a = addr;
                            for k in 0..64 {
                                *k_dst.add(collected + k) = a;
                                a += stride;
                            }
                        }
                        if reads_states {
                            for k in 0..64 {
                                *s_dst.add(collected + k) = 0;
                            }
                            if has_singleton_slots {
                                for k in 0..64 {
                                    sl_dst.add(sl_len + k).write((collected + k, addr));
                                    addr += stride;
                                }
                                sl_len += 64;
                            }
                        }
                    }
                    collected += 64;
                    word_idx += 1;
                    bit_offset = 0;
                    continue;
                }
            }
            let mut is_stopped_mid_word = false;
            if !has_dup_in_word {
                while word != 0 {
                    let bit = word.trailing_zeros() as usize;
                    word &= word - 1;
                    let flat = base_row + bit;
                    if flat >= run_end {
                        loop {
                            run_idx += 1;
                            run_start = self.arg.run_starts[run_idx] as usize;
                            run_end = run_start + self.arg.runs[run_idx].rows;
                            if flat < run_end {
                                break;
                            }
                        }
                        run_base = (self.arg.runs[run_idx].start as u64)
                            .wrapping_sub(run_start as u64 * stride);
                    }
                    let addr = run_base.wrapping_add(flat as u64 * stride);
                    // SAFETY: reserved `count > collected`.
                    unsafe {
                        if reads_keys {
                            *k_dst.add(collected) = addr;
                        }
                        if reads_states {
                            *s_dst.add(collected) = 0;
                            if has_singleton_slots {
                                sl_dst.add(sl_len).write((collected, addr));
                                sl_len += 1;
                            }
                        }
                    }
                    collected += 1;
                    if collected == count {
                        if bit + 1 < 64 {
                            bit_offset = bit + 1;
                        } else {
                            word_idx += 1;
                            bit_offset = 0;
                        }
                        is_stopped_mid_word = true;
                        break;
                    }
                }
            } else {
                while word != 0 {
                    let bit = word.trailing_zeros() as usize;
                    word &= word - 1;
                    let flat = base_row + bit;
                    if flat >= run_end {
                        loop {
                            run_idx += 1;
                            run_start = self.arg.run_starts[run_idx] as usize;
                            run_end = run_start + self.arg.runs[run_idx].rows;
                            if flat < run_end {
                                break;
                            }
                        }
                        run_base = (self.arg.runs[run_idx].start as u64)
                            .wrapping_sub(run_start as u64 * stride);
                    }
                    let addr = run_base.wrapping_add(flat as u64 * stride);
                    if reads_keys {
                        // SAFETY: reserved `count > collected`.
                        unsafe { *k_dst.add(collected) = addr };
                    }
                    while next_dup_id < flat {
                        dup_pos += 1;
                        next_dup_id = if dup_pos < dup_len {
                            // SAFETY: `dup_pos < dup_len`.
                            unsafe { (*dup_ptr.add(dup_pos)).0 as usize }
                        } else {
                            usize::MAX
                        };
                    }
                    let state_val = if flat == next_dup_id {
                        // SAFETY: `dup_pos < dup_len` because `flat < usize::MAX`.
                        let dup_idx = unsafe { (*dup_ptr.add(dup_pos)).1 as u64 };
                        dup_pos += 1;
                        next_dup_id = if dup_pos < dup_len {
                            // SAFETY: `dup_pos < dup_len`.
                            unsafe { (*dup_ptr.add(dup_pos)).0 as usize }
                        } else {
                            usize::MAX
                        };
                        batch_dups += 1;
                        dup_states_base + dup_idx * dup_state_stride
                    } else {
                        if has_singleton_slots {
                            // SAFETY: `singleton_slots` reserved `count > sl_len`.
                            unsafe {
                                sl_dst.add(sl_len).write((collected, addr));
                            }
                            sl_len += 1;
                        }
                        0
                    };
                    // SAFETY: reserved `count > collected`.
                    unsafe { *s_dst.add(collected) = state_val };
                    collected += 1;
                    if collected == count {
                        if bit + 1 < 64 {
                            bit_offset = bit + 1;
                        } else {
                            word_idx += 1;
                            bit_offset = 0;
                        }
                        is_stopped_mid_word = true;
                        break;
                    }
                }
            }
            if is_stopped_mid_word {
                break;
            }
            word_idx += 1;
            bit_offset = 0;
        }
        // SAFETY: initialized `collected` entries in `keys`/`states` and `sl_len` in `singleton_slots`.
        unsafe {
            if reads_keys {
                keys.set_len(collected);
            }
            if reads_states {
                states.set_len(collected);
            }
            if has_singleton_slots {
                singleton_slots.set_len(sl_len);
            }
        }
        *cursor = Some(LiveReadCursor {
            next_rank: arg_from + collected,
            word_idx,
            bit_offset,
            run_idx,
            dup_pos,
            section: 1,
        });
        Ok((collected, batch_dups))
    }

    /// Collects up to `need` live singleton `arg_row_id`s (skipping every entry in `dup_by_arg`),
    /// used by `DirectCountTopK` singleton-skipping fast paths.
    pub(super) fn collect_first_singleton_arg_ids(
        &self,
        need: usize,
        out: &mut AcVec<u32>,
    ) -> KernelResult<()> {
        out.clear();
        if need == 0 {
            return Ok(());
        }
        if !self.arg_counts.is_empty() {
            out.reserve(need)?;
            for (arg_id, &cnt) in self.arg_counts.iter().enumerate() {
                if cnt == 1 {
                    out.push(arg_id as u32)?;
                    if out.len() >= need {
                        return Ok(());
                    }
                }
            }
            return Ok(());
        }
        if self.arg.live_count <= self.dup_by_arg.len() {
            return Ok(());
        }
        out.reserve(need)?;
        let mut dup_pos = 0usize;
        for (w, &bits) in self.arg.live_bits.iter().enumerate() {
            let mut word = bits;
            let base = w * 64;
            while word != 0 {
                let bit = word.trailing_zeros() as usize;
                word &= word - 1;
                let flat = (base + bit) as u32;
                while dup_pos < self.dup_by_arg.len() && self.dup_by_arg[dup_pos].0 < flat {
                    dup_pos += 1;
                }
                if dup_pos < self.dup_by_arg.len() && self.dup_by_arg[dup_pos].0 == flat {
                    dup_pos += 1;
                    continue;
                }
                out.push(flat)?;
                if out.len() >= need {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    pub(super) fn buffer_bytes(&self) -> usize {
        self.state
            .buffer_bytes()
            .saturating_add(self.arg.buffer_bytes())
    }

    pub(super) fn bytes(&self) -> usize {
        self.state
            .bytes()
            .saturating_add(self.arg.bytes())
            .saturating_add(
                self.dup_states
                    .capacity()
                    .saturating_mul(self.dup_states.stride()),
            )
            .saturating_add(self.dup_arg_rows.capacity() * size_of::<u32>())
            .saturating_add(self.dup_by_arg.capacity() * size_of::<(u32, u32)>())
            .saturating_add(self.arg_counts.capacity() * size_of::<u32>())
    }

    pub(super) fn free(&mut self) {
        let mut all = Excess::new(usize::MAX);
        self.state.free(&mut all);
        self.arg.free(&mut all);
        self.dup_states.renew(&mut all);
        self.dup_arg_rows.renew(&mut all);
        self.dup_by_arg.renew(&mut all);
        self.arg_counts.renew(&mut all);
    }

    /// Compacts all live groups into a contiguous [`StoredGroups`] (used for mostly-dead retained
    /// partitions so large spilled arg buffers can be freed immediately).
    pub(super) fn compact_to_stored(
        &self,
        spec: &GroupSpec,
        arg_row: &ArgRowSpec,
        tier: Tier,
        work: &mut ArgGatherWork,
        allocator: &QdbAllocator,
    ) -> KernelResult<StoredGroups> {
        let total = self.len();
        let mut keys = RowArray::new(spec.key_size(), allocator)?;
        let mut states = RowArray::new(spec.state_size, allocator)?;
        if total == 0 {
            return Ok(StoredGroups { keys, states });
        }
        keys.extend(total)?;
        states.extend(total)?;
        let mut out_idx = 0usize;

        // 1) Copy live state rows directly.
        if self.state.live_count > 0 {
            let mut run_idx = 0usize;
            let mut run_end = self.state.runs.first().map_or(0, |r| r.rows);
            for (w, &bits) in self.state.live_bits.iter().enumerate() {
                let mut word = bits;
                let base = w * 64;
                while word != 0 {
                    let bit = word.trailing_zeros() as usize;
                    word &= word - 1;
                    let flat = base + bit;
                    while flat >= run_end {
                        run_idx += 1;
                        run_end =
                            self.state.run_starts[run_idx] as usize + self.state.runs[run_idx].rows;
                    }
                    let off = flat - self.state.run_starts[run_idx] as usize;
                    let src =
                        self.state.runs[run_idx].start as u64 + (off * self.state.row_size) as u64;
                    // SAFETY: `src` holds `(key, state)` and `keys`/`states` have room.
                    unsafe {
                        copy_row(src, keys.row(out_idx), self.key_size);
                        copy_row(
                            src + self.key_size as u64,
                            states.row(out_idx),
                            spec.state_size,
                        );
                    }
                    out_idx += 1;
                }
            }
        }

        // 2) Copy live arg rows (reconstructing `[hash, pair]` for hashless compact pairs,
        // copying `dup_states` for duplicates, and initializing + updating singletons in batches).
        if self.arg.live_count > 0 {
            let mut sing_args = AcVec::new_in(allocator.clone());
            let mut sing_targets = AcVec::new_in(allocator.clone());
            let mut run_idx = 0usize;
            let mut run_end = self.arg.runs.first().map_or(0, |r| r.rows);
            let mut dup_pos = 0usize;
            let pair_hash = arg_row.pair_hash;
            for (w, &bits) in self.arg.live_bits.iter().enumerate() {
                let mut word = bits;
                let base = w * 64;
                while word != 0 {
                    let bit = word.trailing_zeros() as usize;
                    word &= word - 1;
                    let flat = base + bit;
                    while flat >= run_end {
                        run_idx += 1;
                        run_end =
                            self.arg.run_starts[run_idx] as usize + self.arg.runs[run_idx].rows;
                    }
                    let off = flat - self.arg.run_starts[run_idx] as usize;
                    let src =
                        self.arg.runs[run_idx].start as u64 + (off * self.arg.row_size) as u64;
                    let dst_key = keys.row(out_idx);
                    // SAFETY: `src` holds valid compact arg row; `dst_key` has `key_size` bytes.
                    unsafe {
                        if let Some(desc) = pair_hash {
                            let pair = desc.mask_pair((src as *const [u64; 2]).read_unaligned());
                            let h = desc.hash_pair(pair);
                            debug_assert!(self.key_size >= 24);
                            (dst_key as *mut [u64; 3]).write_unaligned([h, pair[0], pair[1]]);
                            if self.key_size >= 32 {
                                ((dst_key + 24) as *mut u64).write_unaligned(0);
                            }
                        } else if spec.form() == KeyForm::Word32 {
                            let w32 = (src as *const u32).read_unaligned() as u64;
                            (dst_key as *mut u64).write_unaligned(w32);
                        } else {
                            copy_row(src, dst_key, self.key_size);
                        }
                    }
                    if !self.arg_counts.is_empty() {
                        // SAFETY: sole `COUNT(*)` stores `i64`.
                        unsafe {
                            (states.row(out_idx) as *mut i64)
                                .write_unaligned(self.arg_counts[flat] as i64);
                        }
                    } else {
                        while dup_pos < self.dup_by_arg.len()
                            && (self.dup_by_arg[dup_pos].0 as usize) < flat
                        {
                            dup_pos += 1;
                        }
                        if dup_pos < self.dup_by_arg.len()
                            && (self.dup_by_arg[dup_pos].0 as usize) == flat
                        {
                            let dup_idx = self.dup_by_arg[dup_pos].1 as usize;
                            dup_pos += 1;
                            // SAFETY: `dup_states[dup_idx]` and `states[out_idx]` are valid state rows.
                            unsafe {
                                copy_row(
                                    self.dup_states.row(dup_idx),
                                    states.row(out_idx),
                                    spec.state_size,
                                );
                            }
                        } else if spec.state_size > 0 {
                            let dst_state = states.row(out_idx);
                            if spec.is_sole_count_star {
                                // SAFETY: sole `COUNT(*)` stores `i64`.
                                unsafe { (dst_state as *mut i64).write_unaligned(1) };
                            } else {
                                // SAFETY: `spec.empty` holds `spec.state_size` bytes.
                                unsafe {
                                    copy_row(
                                        spec.empty.as_ptr() as u64,
                                        dst_state,
                                        spec.state_size,
                                    );
                                }
                                sing_args.push(src)?;
                                sing_targets.push(dst_state)?;
                                if sing_args.len() >= BATCH_ROWS {
                                    // SAFETY: `sing_args` and `sing_targets` hold valid rows.
                                    unsafe {
                                        work.update_arg_rows(
                                            spec,
                                            arg_row,
                                            tier,
                                            &sing_args,
                                            &sing_targets,
                                        )?;
                                    }
                                    sing_args.clear();
                                    sing_targets.clear();
                                }
                            }
                        }
                    }
                    out_idx += 1;
                }
            }
            if !sing_args.is_empty() {
                // SAFETY: `sing_args` and `sing_targets` hold valid rows.
                unsafe {
                    work.update_arg_rows(spec, arg_row, tier, &sing_args, &sing_targets)?;
                }
            }
        }
        debug_assert_eq!(out_idx, total);
        Ok(StoredGroups { keys, states })
    }
}

/// Merges `arg_buffers` (plus optional early `state_buffers`) in-place with lazy aggregate state
/// creation (G-1B + G-3).
///
/// # Safety
/// Every buffer in `state_buffers` holds valid `(key, state)` rows of `spec`, and every buffer in
/// `arg_buffers` holds valid compact `(key, args)` rows of `arg_row`, whose key texts remain
/// readable for the call and for as long as the returned [`InPlaceArgGroups`] lives.
#[allow(clippy::too_many_arguments)]
pub(super) unsafe fn merge_arg_buffers_inplace(
    spec: &GroupSpec,
    arg_row: &ArgRowSpec,
    tier: Tier,
    mut state_buffers: AcVec<RowBuffer>,
    mut arg_buffers: AcVec<RowBuffer>,
    estimated_groups: usize,
    scratch: &mut InPlaceScratch,
    allocator: &QdbAllocator,
) -> KernelResult<InPlaceArgGroups> {
    let key = spec.key()?;
    let state_mode = KeyMode::for_state(spec)?;
    let arg_mode = KeyMode::for_arg(spec, arg_row)?;
    let state_row_size = spec.row_size();
    let arg_row_size = arg_row.row_size;
    let key_size = spec.key_size();
    let state_size = spec.state_size;
    let is_hashless_pair = arg_row.is_hashless_pair;
    let is_sole_count_star = spec.is_sole_count_star;
    let chunk_rows = arg_merge_chunk_rows(spec);

    let mut state_runs = std::mem::replace(
        &mut scratch.recycle_state_runs,
        AcVec::new_in(allocator.clone()),
    );
    let mut state_run_starts = std::mem::replace(
        &mut scratch.recycle_state_starts,
        AcVec::new_in(allocator.clone()),
    );
    let mut arg_runs = std::mem::replace(
        &mut scratch.recycle_arg_runs,
        AcVec::new_in(allocator.clone()),
    );
    let mut arg_run_starts = std::mem::replace(
        &mut scratch.recycle_arg_starts,
        AcVec::new_in(allocator.clone()),
    );

    scratch.row_addrs.clear();
    let state_total = collect_runs_and_addrs(
        &mut state_buffers,
        state_row_size,
        &mut state_runs,
        &mut state_run_starts,
        &mut scratch.row_addrs,
    )?;
    let arg_total = collect_runs_and_addrs(
        &mut arg_buffers,
        arg_row_size,
        &mut arg_runs,
        &mut arg_run_starts,
        &mut scratch.row_addrs,
    )?;
    let total_rows = state_total + arg_total;
    if total_rows >= MAX_INPLACE_ROWS {
        return Err(KernelError::invalid(
            "in-place partition row count exceeded",
        ));
    }

    let mut dup_states = match scratch
        .recycle_dup_states
        .take()
        .filter(|ds| ds.stride() == state_size)
    {
        Some(mut ds) => {
            ds.clear();
            ds
        }
        None => RowArray::new(state_size, allocator)?,
    };
    let mut dup_arg_rows = std::mem::replace(
        &mut scratch.recycle_dup_arg_rows,
        AcVec::new_in(allocator.clone()),
    );
    dup_arg_rows.clear();

    let mut arg_counts = std::mem::replace(
        &mut scratch.recycle_arg_counts,
        AcVec::new_in(allocator.clone()),
    );
    arg_counts.clear();

    if total_rows == 0 {
        return Ok(InPlaceArgGroups {
            state: LiveRuns::empty(
                state_buffers,
                state_runs,
                state_run_starts,
                state_row_size,
                allocator,
            ),
            arg: LiveRuns::empty(
                arg_buffers,
                arg_runs,
                arg_run_starts,
                arg_row_size,
                allocator,
            ),
            dup_states,
            dup_arg_rows,
            dup_by_arg: AcVec::new_in(allocator.clone()),
            arg_counts,
            key_size,
            is_hashless_pair,
        });
    }

    let mut state_live_bits = std::mem::replace(
        &mut scratch.recycle_state_bits,
        AcVec::new_in(allocator.clone()),
    );
    state_live_bits.clear();
    state_live_bits.resize(state_total.div_ceil(64), 0u64)?;
    let mut arg_live_bits = std::mem::replace(
        &mut scratch.recycle_arg_bits,
        AcVec::new_in(allocator.clone()),
    );
    arg_live_bits.clear();
    arg_live_bits.resize(arg_total.div_ceil(64), 0u64)?;

    if is_sole_count_star {
        arg_counts.resize(arg_total, 0u32)?;
    } else if !spec.aggregations.is_empty() {
        scratch.arg_to_dup.clear();
        scratch.arg_to_dup.resize(arg_total, u32::MAX)?;
        if estimated_groups < total_rows {
            let est_dups = total_rows
                .saturating_sub(estimated_groups)
                .min(estimated_groups)
                .min(arg_total / 2);
            if est_dups > 0 {
                dup_states.reserve(est_dups)?;
                dup_arg_rows.reserve(est_dups)?;
            }
        }
    }

    let init_cap = estimated_groups
        .min(total_rows)
        .saturating_mul(2)
        .clamp(MIN_SLOTS, MAX_INITIAL_SLOTS);
    let mut cap = scratch.prepare_slots(init_cap)?;
    let mut mask = cap - 1;
    let mut total_live = 0usize;
    let mut state_live_count = 0usize;
    let mut arg_live_count = 0usize;

    scratch.into_states.clear();
    scratch.from_states.clear();
    scratch.state_arg_ptrs.clear();
    scratch.state_arg_targets.clear();
    scratch.dup_arg_ptrs.clear();
    scratch.dup_arg_indices.clear();

    let mut hashes = [0u64; CHUNK];
    let mut found = [u32::MAX; CHUNK];
    let state_live_ptr = state_live_bits.as_mut_ptr();
    let arg_live_ptr = arg_live_bits.as_mut_ptr();

    // Phase 1: index early state rows (0..state_total), merging duplicates in-place.
    for first in (0..state_total).step_by(CHUNK) {
        let len = CHUNK.min(state_total - first);
        while (total_live + len) * 2 >= cap {
            let row_addrs = scratch.row_addrs.as_ptr();
            // SAFETY: `row_addrs` is immutable during `grow_slots` and `id < total_rows`.
            cap = scratch.grow_slots(allocator, |id| unsafe {
                let m = if (id as usize) < state_total {
                    state_mode
                } else {
                    arg_mode
                };
                hash_stored_row(m, *row_addrs.add(id as usize))
            })?;
            mask = cap - 1;
        }
        let all_addrs = scratch.row_addrs.as_ptr();
        let slots_ptr = scratch.slots_ptr();
        // SAFETY: `all_addrs + first` has `len` valid state rows; `slots_ptr` has `< 50%` load.
        unsafe {
            fill_chunk_hashes(tier, state_mode, all_addrs.add(first), len, &mut hashes);
            probe_chunk_same_mode(
                tier, state_mode, key, slots_ptr, mask, all_addrs, first, &hashes, len, &mut found,
            )?;
        }
        for (i, &hit) in found[..len].iter().enumerate() {
            let row_id = first + i;
            if hit == u32::MAX {
                // SAFETY: `row_id < state_total`.
                unsafe { *state_live_ptr.add(row_id >> 6) |= 1u64 << (row_id & 63) };
                state_live_count += 1;
                total_live += 1;
            } else if state_size > 0 {
                let first_state = unsafe { *all_addrs.add(hit as usize) } + key_size as u64;
                let dup_state = unsafe { *all_addrs.add(row_id) } + key_size as u64;
                if is_sole_count_star {
                    // SAFETY: sole `COUNT(*)` stores `i64` at `key_size`.
                    unsafe {
                        let dst = first_state as *mut i64;
                        let src = (dup_state as *const i64).read_unaligned();
                        dst.write_unaligned(dst.read_unaligned() + src);
                    }
                } else {
                    scratch.into_states.push(first_state)?;
                    scratch.from_states.push(dup_state)?;
                }
            }
        }
        if !scratch.into_states.is_empty() {
            // Flush per CHUNK while `first_state` and `dup_state` are still L1D-hot from probe.
            // SAFETY: disjoint state rows inside `state_buffers`.
            unsafe {
                merge_states(
                    spec,
                    &scratch.into_states,
                    &scratch.from_states,
                    &mut scratch.empty_heaps,
                )?;
            }
            scratch.into_states.clear();
            scratch.from_states.clear();
        }
    }

    // Phase 2: index compact arg rows (state_total..state_total + arg_total) with lazy state creation.
    for arg_first in (0..arg_total).step_by(CHUNK) {
        let len = CHUNK.min(arg_total - arg_first);
        let base_id = state_total + arg_first;
        while (total_live + len) * 2 >= cap {
            let row_addrs = scratch.row_addrs.as_ptr();
            // SAFETY: `row_addrs` is immutable during `grow_slots` and `id < total_rows`.
            cap = scratch.grow_slots(allocator, |id| unsafe {
                let m = if (id as usize) < state_total {
                    state_mode
                } else {
                    arg_mode
                };
                hash_stored_row(m, *row_addrs.add(id as usize))
            })?;
            mask = cap - 1;
        }
        let all_addrs = scratch.row_addrs.as_ptr();
        let slots_ptr = scratch.slots_ptr();
        // SAFETY: `all_addrs + base_id` has `len` valid arg rows; `slots_ptr` has `< 50%` load.
        unsafe {
            fill_chunk_hashes(tier, arg_mode, all_addrs.add(base_id), len, &mut hashes);
            match arg_mode {
                KeyMode::CompactPair(desc) if state_total > 0 => {
                    probe_chunk_mixed_compact_pair(
                        desc,
                        state_total,
                        slots_ptr,
                        mask,
                        all_addrs,
                        base_id,
                        &hashes,
                        len,
                        &mut found,
                    );
                }
                _ => {
                    probe_chunk_same_mode(
                        tier, arg_mode, key, slots_ptr, mask, all_addrs, base_id, &hashes, len,
                        &mut found,
                    )?;
                }
            }
        }
        if is_sole_count_star && state_total == 0 {
            let counts_ptr = arg_counts.as_mut_ptr();
            // `arg_first` is a multiple of `CHUNK` (multiple of 64), so each 64-row sub-chunk
            // maps to a single `arg_live_bits` word with zero unpredictable branches per row.
            debug_assert_eq!(arg_first & 63, 0);
            let mut sub = 0usize;
            while sub < len {
                let sub_len = (len - sub).min(64);
                let base_arg = arg_first + sub;
                let mut word = 0u64;
                for k in 0..sub_len {
                    // SAFETY: `sub + k < len <= found.len()`.
                    let hit = unsafe { *found.get_unchecked(sub + k) };
                    let arg_idx = base_arg + k;
                    let is_new = hit == u32::MAX;
                    let target = std::hint::select_unpredictable(is_new, arg_idx, hit as usize);
                    // SAFETY: `arg_idx < arg_total` and when `!is_new`, `hit < arg_idx < arg_total`.
                    unsafe {
                        let c = counts_ptr.add(target);
                        *c += 1;
                    }
                    word |= (is_new as u64) << k;
                }
                // SAFETY: `(base_arg >> 6) < arg_live_bits.len()`.
                unsafe { *arg_live_ptr.add(base_arg >> 6) = word };
                let new_cnt = word.count_ones() as usize;
                arg_live_count += new_cnt;
                total_live += new_cnt;
                sub += sub_len;
            }
        } else if is_sole_count_star {
            let counts_ptr = arg_counts.as_mut_ptr();
            for (i, &hit) in found[..len].iter().enumerate() {
                let arg_idx = arg_first + i;
                if hit == u32::MAX {
                    // SAFETY: `arg_idx < arg_total`.
                    unsafe {
                        *arg_live_ptr.add(arg_idx >> 6) |= 1u64 << (arg_idx & 63);
                        *counts_ptr.add(arg_idx) = 1;
                    }
                    arg_live_count += 1;
                    total_live += 1;
                } else {
                    let first = hit as usize;
                    if first < state_total {
                        let target_state = unsafe { *all_addrs.add(first) } + key_size as u64;
                        // SAFETY: sole `COUNT(*)` stores `i64` at `key_size`.
                        unsafe {
                            let dst = target_state as *mut i64;
                            dst.write_unaligned(dst.read_unaligned() + 1);
                        }
                    } else {
                        // SAFETY: `first - state_total < arg_idx < arg_total`.
                        unsafe { *counts_ptr.add(first - state_total) += 1 };
                    }
                }
            }
        } else {
            for (i, &hit) in found[..len].iter().enumerate() {
                let arg_idx = arg_first + i;
                if hit == u32::MAX {
                    // Brand new singleton key: keep alive in `arg_live_bits`, allocate ZERO state!
                    // SAFETY: `arg_idx < arg_total`.
                    unsafe { *arg_live_ptr.add(arg_idx >> 6) |= 1u64 << (arg_idx & 63) };
                    arg_live_count += 1;
                    total_live += 1;
                    continue;
                }
                if spec.aggregations.is_empty() {
                    continue;
                }
                let addr = unsafe { *all_addrs.add(base_id + i) };
                let first = hit as usize;
                if first < state_total {
                    // Hit an existing early state row in `state_buffers`.
                    let target_state = unsafe { *all_addrs.add(first) } + key_size as u64;
                    scratch.state_arg_ptrs.push(addr)?;
                    scratch.state_arg_targets.push(target_state)?;
                    if scratch.state_arg_ptrs.len() >= chunk_rows {
                        let ptrs = scratch.state_arg_ptrs.as_ptr();
                        let targets = scratch.state_arg_targets.as_ptr();
                        let flush_len = scratch.state_arg_ptrs.len();
                        let work = scratch.arg_work_mut(spec, arg_row, allocator)?;
                        // SAFETY: both slices stay live and disjoint from `work`.
                        unsafe {
                            work.update_arg_rows(
                                spec,
                                arg_row,
                                tier,
                                std::slice::from_raw_parts(ptrs, flush_len),
                                std::slice::from_raw_parts(targets, flush_len),
                            )?;
                        }
                        scratch.state_arg_ptrs.clear();
                        scratch.state_arg_targets.clear();
                    }
                } else {
                    // Hit an earlier arg row: lazily allocate a `dup_states` slot on 1st duplicate.
                    let first_arg = first - state_total;
                    let existing_dup = scratch.arg_to_dup[first_arg];
                    let dup_idx = if existing_dup == u32::MAX {
                        let dup_idx = dup_states.len() as u32;
                        dup_states.extend(1)?;
                        // SAFETY: newly extended slot has `state_size` writable bytes; `spec.empty`
                        // has `state_size` readable bytes.
                        unsafe {
                            copy_row(
                                spec.empty.as_ptr() as u64,
                                dup_states.row(dup_idx as usize),
                                state_size,
                            );
                        }
                        dup_arg_rows.push(first_arg as u32)?;
                        scratch.arg_to_dup[first_arg] = dup_idx;
                        // Queue BOTH the original singleton occurrence AND this duplicate.
                        scratch
                            .dup_arg_ptrs
                            .push(unsafe { *all_addrs.add(first) })?;
                        scratch.dup_arg_indices.push(dup_idx)?;
                        dup_idx
                    } else {
                        existing_dup
                    };
                    scratch.dup_arg_ptrs.push(addr)?;
                    scratch.dup_arg_indices.push(dup_idx)?;
                    if scratch.dup_arg_ptrs.len() >= chunk_rows {
                        flush_dup_arg_updates(
                            spec,
                            arg_row,
                            tier,
                            &dup_states,
                            scratch,
                            allocator,
                        )?;
                    }
                }
            }
        }
    }

    if !scratch.state_arg_ptrs.is_empty() {
        let ptrs = scratch.state_arg_ptrs.as_ptr();
        let targets = scratch.state_arg_targets.as_ptr();
        let len = scratch.state_arg_ptrs.len();
        let work = scratch.arg_work_mut(spec, arg_row, allocator)?;
        // SAFETY: both slices stay live and disjoint from `work`.
        unsafe {
            work.update_arg_rows(
                spec,
                arg_row,
                tier,
                std::slice::from_raw_parts(ptrs, len),
                std::slice::from_raw_parts(targets, len),
            )?;
        }
        scratch.state_arg_ptrs.clear();
        scratch.state_arg_targets.clear();
    }
    if !scratch.dup_arg_ptrs.is_empty() {
        flush_dup_arg_updates(spec, arg_row, tier, &dup_states, scratch, allocator)?;
    }

    let mut state_word_prefix = std::mem::replace(
        &mut scratch.recycle_state_prefix,
        AcVec::new_in(allocator.clone()),
    );
    let sc = build_word_prefix(&state_live_bits, &mut state_word_prefix)?;
    debug_assert_eq!(sc, state_live_count);
    let mut arg_word_prefix = std::mem::replace(
        &mut scratch.recycle_arg_prefix,
        AcVec::new_in(allocator.clone()),
    );
    let ac = build_word_prefix(&arg_live_bits, &mut arg_word_prefix)?;
    debug_assert_eq!(ac, arg_live_count);

    let mut dup_by_arg = std::mem::replace(
        &mut scratch.recycle_dup_by_arg,
        AcVec::new_in(allocator.clone()),
    );
    dup_by_arg.clear();
    dup_by_arg.reserve(dup_arg_rows.len())?;
    if !dup_arg_rows.is_empty() {
        if dup_arg_rows.len().saturating_mul(8) >= arg_total {
            // Linear pass yields `dup_by_arg` already sorted by `arg_id` in O(arg_total).
            for (arg_id, &dup_idx) in scratch.arg_to_dup.iter().enumerate() {
                if dup_idx != u32::MAX {
                    dup_by_arg.push((arg_id as u32, dup_idx))?;
                }
            }
        } else {
            for (dup_idx, &arg_id) in dup_arg_rows.iter().enumerate() {
                dup_by_arg.push((arg_id, dup_idx as u32))?;
            }
            dup_by_arg.sort_unstable_by_key(|&(arg_id, _)| arg_id);
        }
    }
    scratch.last_ratio = Some((total_rows, total_live));

    Ok(InPlaceArgGroups {
        state: LiveRuns {
            buffers: state_buffers,
            runs: state_runs,
            run_starts: state_run_starts,
            live_bits: state_live_bits,
            word_prefix: state_word_prefix,
            live_count: state_live_count,
            total_rows: state_total,
            row_size: state_row_size,
        },
        arg: LiveRuns {
            buffers: arg_buffers,
            runs: arg_runs,
            run_starts: arg_run_starts,
            live_bits: arg_live_bits,
            word_prefix: arg_word_prefix,
            live_count: arg_live_count,
            total_rows: arg_total,
            row_size: arg_row_size,
        },
        dup_states,
        dup_arg_rows,
        dup_by_arg,
        arg_counts,
        key_size,
        is_hashless_pair,
    })
}

/// Flushes queued duplicate arg-row updates into `dup_states` using live `dup_idx` addresses.
fn flush_dup_arg_updates(
    spec: &GroupSpec,
    arg_row: &ArgRowSpec,
    tier: Tier,
    dup_states: &RowArray,
    scratch: &mut InPlaceScratch,
    allocator: &QdbAllocator,
) -> KernelResult<()> {
    let len = scratch.dup_arg_ptrs.len();
    if len == 0 {
        return Ok(());
    }
    scratch.dup_flush_targets.clear();
    scratch.dup_flush_targets.reserve(len)?;
    let dup_base = dup_states.row(0);
    let state_stride = dup_states.stride() as u64;
    let dst = scratch.dup_flush_targets.as_mut_ptr();
    for (i, &dup_idx) in scratch.dup_arg_indices.iter().enumerate() {
        // SAFETY: `dup_flush_targets` reserved `len` slots and `dup_idx < dup_states.len()`.
        unsafe {
            *dst.add(i) = dup_base + (dup_idx as u64) * state_stride;
        }
    }
    // SAFETY: initialized exactly `len` entries.
    unsafe { scratch.dup_flush_targets.set_len(len) };
    let ptrs = scratch.dup_arg_ptrs.as_ptr();
    let targets = scratch.dup_flush_targets.as_ptr();
    let work = scratch.arg_work_mut(spec, arg_row, allocator)?;
    // SAFETY: `ptrs` and `targets` point into `scratch` buffers disjoint from `work`.
    unsafe {
        work.update_arg_rows(
            spec,
            arg_row,
            tier,
            std::slice::from_raw_parts(ptrs, len),
            std::slice::from_raw_parts(targets, len),
        )?;
    }
    scratch.dup_arg_ptrs.clear();
    scratch.dup_arg_indices.clear();
    Ok(())
}

/// Counts distinct keys directly over `buffers` and `arg_buffers` with zero key/state allocation
/// (G-1 fast path for `is_count_only` `SELECT COUNT(DISTINCT ...)`).
///
/// # Safety
/// Every buffer in `buffers` holds valid key rows of `spec` and every buffer in `arg_buffers`
/// holds valid compact key rows of `spec.arg_row`, whose key texts stay live for the call.
pub(super) unsafe fn count_distinct_inplace(
    spec: &GroupSpec,
    tier: Tier,
    mut buffers: AcVec<RowBuffer>,
    mut arg_buffers: AcVec<RowBuffer>,
    estimated_groups: usize,
    scratch: &mut InPlaceScratch,
    allocator: &QdbAllocator,
) -> KernelResult<usize> {
    let key = spec.key()?;
    let state_mode = KeyMode::for_state(spec)?;
    let arg_mode = match spec.arg_row.as_ref() {
        Some(ar) => KeyMode::for_arg(spec, ar)?,
        None => state_mode,
    };
    let row_size = spec.row_size();
    let arg_row_size = spec.arg_row.as_ref().map_or(0, |a| a.row_size);

    scratch.row_addrs.clear();
    let state_total = collect_runs_and_addrs(
        &mut buffers,
        row_size,
        &mut scratch.tmp_runs,
        &mut scratch.tmp_starts,
        &mut scratch.row_addrs,
    )?;
    let arg_total = if arg_row_size > 0 && !arg_buffers.is_empty() {
        collect_runs_and_addrs(
            &mut arg_buffers,
            arg_row_size,
            &mut scratch.tmp_runs,
            &mut scratch.tmp_starts,
            &mut scratch.row_addrs,
        )?
    } else {
        0
    };
    let total = state_total + arg_total;
    if total == 0 {
        return Ok(0);
    }
    if total >= MAX_INPLACE_ROWS {
        return Err(KernelError::invalid(
            "in-place count-only row count exceeded",
        ));
    }

    let init_cap = estimated_groups
        .min(total)
        .saturating_mul(2)
        .clamp(MIN_SLOTS, MAX_INITIAL_SLOTS);
    let mut cap = scratch.prepare_slots(init_cap)?;
    let mut mask = cap - 1;
    let mut unique = 0usize;

    let mut hashes = [0u64; CHUNK];
    let mut found = [u32::MAX; CHUNK];

    for first in (0..state_total).step_by(CHUNK) {
        let len = CHUNK.min(state_total - first);
        while (unique + len) * 2 >= cap {
            let row_addrs = scratch.row_addrs.as_ptr();
            // SAFETY: `row_addrs` is immutable during `grow_slots` and `id < total`.
            cap = scratch.grow_slots(allocator, |id| unsafe {
                let m = if (id as usize) < state_total {
                    state_mode
                } else {
                    arg_mode
                };
                hash_stored_row(m, *row_addrs.add(id as usize))
            })?;
            mask = cap - 1;
        }
        let all_addrs = scratch.row_addrs.as_ptr();
        let slots_ptr = scratch.slots_ptr();
        // SAFETY: `all_addrs + first` has `len` valid state rows; `slots_ptr` has `< 50%` load.
        unsafe {
            fill_chunk_hashes(tier, state_mode, all_addrs.add(first), len, &mut hashes);
            probe_chunk_same_mode(
                tier, state_mode, key, slots_ptr, mask, all_addrs, first, &hashes, len, &mut found,
            )?;
        }
        for &hit in &found[..len] {
            unique += usize::from(hit == u32::MAX);
        }
    }

    for arg_first in (0..arg_total).step_by(CHUNK) {
        let len = CHUNK.min(arg_total - arg_first);
        let base_id = state_total + arg_first;
        while (unique + len) * 2 >= cap {
            let row_addrs = scratch.row_addrs.as_ptr();
            // SAFETY: `row_addrs` is immutable during `grow_slots` and `id < total`.
            cap = scratch.grow_slots(allocator, |id| unsafe {
                let m = if (id as usize) < state_total {
                    state_mode
                } else {
                    arg_mode
                };
                hash_stored_row(m, *row_addrs.add(id as usize))
            })?;
            mask = cap - 1;
        }
        let all_addrs = scratch.row_addrs.as_ptr();
        let slots_ptr = scratch.slots_ptr();
        // SAFETY: `all_addrs + base_id` has `len` valid arg rows; `slots_ptr` has `< 50%` load.
        unsafe {
            fill_chunk_hashes(tier, arg_mode, all_addrs.add(base_id), len, &mut hashes);
            match arg_mode {
                KeyMode::CompactPair(desc) if state_total > 0 => {
                    probe_chunk_mixed_compact_pair(
                        desc,
                        state_total,
                        slots_ptr,
                        mask,
                        all_addrs,
                        base_id,
                        &hashes,
                        len,
                        &mut found,
                    );
                }
                _ => {
                    probe_chunk_same_mode(
                        tier, arg_mode, key, slots_ptr, mask, all_addrs, base_id, &hashes, len,
                        &mut found,
                    )?;
                }
            }
        }
        for &hit in &found[..len] {
            unique += usize::from(hit == u32::MAX);
        }
    }
    scratch.last_ratio = Some((total, unique));
    Ok(unique)
}
