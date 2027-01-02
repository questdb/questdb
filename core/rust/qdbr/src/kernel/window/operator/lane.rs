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

//! The states of the partitions of a stream, and the functions that go on from them.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::key_columns::{hash_rows, KeyForm, StoredKeys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::lists::room_for;
use crate::kernel::partition::Partitioning;
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::RowList;
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier, CHUNK};
use crate::kernel::sort::run::Loop;
use crate::kernel::window::create::create_step;
use crate::kernel::window::memory::Cells;
use crate::kernel::window::operator::arrived::{Arrived, Partitions, MOST_LANES};
use crate::kernel::window::operator::spec::WindowSpec;
use crate::kernel::window::shared::{DoubleOp, SharedSingleDoubles, StreamMember};
use crate::kernel::window::stream::{Batch, States, Step};
use crate::kernel::BATCH_ROWS;
use std::ops::Range;
use std::simd::cmp::SimdPartialOrd;
use std::simd::num::SimdInt;
use std::simd::Simd;
use std::{ptr, slice};

/// States of more bytes are likely not in the L2 cache of a core.
pub const FAR_BYTES: usize = 1 << 20;

/// Maximum integer key span handled by a split lane's direct `u16` lookup table before falling
/// back to its hashed `KeyMap`. At 2 bytes/slot this caps per-lane direct memory at 512 KiB.
const MAX_SHARE_DIRECT_SPAN: usize = 1 << 18;

/// Direct flat `u16` partition table for a split lane with `Word32` (`SYMBOL` / `INT`) keys.
/// Eliminates per-row `StoredKeys` copying, re-hashing, and `KeyMap::Lines` probing on dense
/// integer keys while seamlessly materializing into `KeyMap` if keys exceed `max_span` or `u16`
/// capacity.
struct DirectWord32 {
    /// Minimum non-sentinel key value mapped to `slots[0]`. Guaranteed `>= i32::MIN + 1` when
    /// `sentinel == i32::MIN as i64`, and `base + slots.len() <= i32::MAX as i64 + 1`.
    base: i64,
    /// `0` if absent, else `partition_id + 1`.
    slots: AcVec<u16>,
    /// Sentinel value for NULL (`i32::MIN as i64` for single `INT`/`SYMBOL`, else `i64::MIN`).
    sentinel: i64,
    /// `0` if sentinel not yet seen, else `partition_id + 1`.
    sentinel_ticket: u16,
    /// Partition keys in exact partition-ID order (`keys[pid] = i32`), used only if we ever
    /// spill into `KeyMap::of_partition`.
    keys: AcVec<i32>,
    /// Maximum allowed slot count for this lane (respecting query memory budget).
    max_span: usize,
}

impl DirectWord32 {
    fn new(sentinel: i64, max_span: usize, allocator: &QdbAllocator) -> Self {
        Self {
            base: 0,
            slots: AcVec::new_in(allocator.clone()),
            sentinel,
            sentinel_ticket: 0,
            keys: AcVec::new_in(allocator.clone()),
            max_span,
        }
    }

    fn clear(&mut self) {
        self.base = 0;
        self.slots.clear();
        self.sentinel_ticket = 0;
        self.keys.clear();
    }

    /// Pre-sizes the direct table to cover all keys in `[min, max]` if within `max_span`.
    /// Returns `false` if the range cannot be represented directly (caller falls back to `KeyMap`).
    fn ensure_range(&mut self, min: i64, max: i64) -> KernelResult<bool> {
        if min > max {
            return Ok(true);
        }
        let min_allowed = if self.sentinel == i32::MIN as i64 {
            i32::MIN as i64 + 1
        } else {
            i32::MIN as i64
        };
        let max_allowed = i32::MAX as i64;
        if min < min_allowed || max > max_allowed {
            return Ok(false);
        }
        if self.slots.is_empty() {
            // Anchor small non-negative SYMBOL/INT ranges at 0 so later small keys never shift.
            let base = if (0..=4_096).contains(&min) && max < self.max_span as i64 {
                0
            } else {
                min
            };
            let need = (max - base + 1) as usize;
            if need > self.max_span {
                return Ok(false);
            }
            let max_room = (max_allowed - base + 1) as usize;
            let cap = need
                .max(64)
                .next_power_of_two()
                .min(self.max_span)
                .min(max_room);
            match self.slots.resize(cap, 0u16) {
                Ok(()) => {
                    self.base = base;
                    return Ok(true);
                }
                Err(err) => {
                    let kerr = KernelError::from(err);
                    return if kerr.is_out_of_memory() {
                        Ok(false)
                    } else {
                        Err(kerr)
                    };
                }
            }
        }
        let old_base = self.base;
        let old_len = self.slots.len();
        let old_end = old_base + old_len as i64 - 1;
        if min >= old_base && max <= old_end {
            return Ok(true);
        }
        let new_base = old_base.min(min);
        let new_end = old_end.max(max);
        let need = (new_end - new_base + 1) as usize;
        if need > self.max_span {
            return Ok(false);
        }
        let max_room = (max_allowed - new_base + 1) as usize;
        let new_cap = need.next_power_of_two().min(self.max_span).min(max_room);
        let shift = (old_base - new_base) as usize;
        if let Err(err) = self.slots.resize(new_cap, 0u16) {
            let kerr = KernelError::from(err);
            return if kerr.is_out_of_memory() {
                Ok(false)
            } else {
                Err(kerr)
            };
        }
        if shift > 0 {
            self.slots.copy_within(0..old_len, shift);
            self.slots[..shift].fill(0);
        }
        self.base = new_base;
        Ok(true)
    }

    /// Attempts to number `rows` keys stored at `start + i * stride`. Returns `Ok(Some(len))` on
    /// success, or `Ok(None)` if keys exceed `max_span` or `u16` capacity (caller spills to
    /// `KeyMap`).
    ///
    /// # Safety
    /// `start` holds `rows` readable rows `stride` bytes apart (`stride >= 4`), each starting
    /// with a 4-byte `Word32` key.
    unsafe fn try_number(
        &mut self,
        start: u64,
        stride: usize,
        rows: usize,
        tier: Tier,
        numbers: &mut [u32],
    ) -> KernelResult<Option<usize>> {
        if rows == 0 {
            return Ok(Some(self.keys.len()));
        }
        let ptr = start as *const u8;
        let mut from = 0usize;

        // Single-pass zero-copy fast path when the table is initialized: avoids zeroing a 4 KiB
        // stack buffer per 64-row lane piece and checks 8 keys at a time inside a dispatched
        // `SimdTask` so x86-64 builds emit full AVX2/AVX-512 instructions.
        if !self.slots.is_empty() {
            match dispatch(
                tier,
                DirectWord32FastTask {
                    ptr,
                    stride,
                    rows,
                    base32: self.base as i32,
                    slots: &mut self.slots[..],
                    keys: &mut self.keys,
                    numbers,
                },
            )? {
                DirectFastOutcome::Done(next_id) => return Ok(Some(next_id)),
                DirectFastOutcome::Spill => return Ok(None),
                DirectFastOutcome::SlowAt(at) => from = at,
            }
        }

        // Slow path for the remaining `from..rows` (first batch, out-of-range key, or NULL sentinel).
        let sentinel = self.sentinel;
        let (mut min, mut max) = (i64::MAX, i64::MIN);
        for i in from..rows {
            // SAFETY: `i < rows`.
            let v = unsafe { (ptr.add(i * stride) as *const i32).read_unaligned() } as i64;
            if v != sentinel {
                min = min.min(v);
                max = max.max(v);
            }
        }
        if !self.ensure_range(min, max)? {
            return Ok(None);
        }
        let base32 = self.base as i32;
        let mut next_id = self.keys.len();
        for (i, out) in (from..rows).zip(numbers[from..rows].iter_mut()) {
            // SAFETY: `i < rows`.
            let k = unsafe { (ptr.add(i * stride) as *const i32).read_unaligned() };
            if k as i64 == sentinel {
                let mut ticket = self.sentinel_ticket;
                if ticket == 0 {
                    if next_id >= u16::MAX as usize {
                        return Ok(None);
                    }
                    self.keys.push(k)?;
                    next_id += 1;
                    ticket = next_id as u16;
                    self.sentinel_ticket = ticket;
                }
                *out = (ticket - 1) as u32;
            } else {
                let idx = k.wrapping_sub(base32) as usize;
                let slot = &mut self.slots[idx];
                let mut ticket = *slot;
                if ticket == 0 {
                    if next_id >= u16::MAX as usize {
                        return Ok(None);
                    }
                    self.keys.push(k)?;
                    next_id += 1;
                    ticket = next_id as u16;
                    *slot = ticket;
                }
                *out = (ticket - 1) as u32;
            }
        }
        Ok(Some(next_id))
    }
}

/// A call, and where its state lies among those of a partition.
struct Call {
    step: Box<dyn Step>,
    offset: usize,
    call_index: usize,
}

/// Outcome of [`DirectWord32FastTask`].
enum DirectFastOutcome {
    Done(usize),
    Spill,
    SlowAt(usize),
}

struct DirectWord32FastTask<'a> {
    ptr: *const u8,
    stride: usize,
    rows: usize,
    base32: i32,
    slots: &'a mut [u16],
    keys: &'a mut AcVec<i32>,
    numbers: &'a mut [u32],
}

impl SimdTask for DirectWord32FastTask<'_> {
    type Output = KernelResult<DirectFastOutcome>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<DirectFastOutcome> {
        let Self { ptr, stride, rows, base32, slots, keys, numbers } = self;
        let len32 = slots.len() as u32;
        let base_v = Simd::<i32, 8>::splat(base32);
        let len_v = Simd::<u32, 8>::splat(len32);
        let mut next_id = keys.len();
        let mut from = 0usize;
        while from + 8 <= rows {
            // SAFETY: caller guarantees `rows` readable rows `stride` bytes apart (`stride >= 4`).
            let ks = unsafe {
                [
                    (ptr.add(from * stride) as *const i32).read_unaligned(),
                    (ptr.add((from + 1) * stride) as *const i32).read_unaligned(),
                    (ptr.add((from + 2) * stride) as *const i32).read_unaligned(),
                    (ptr.add((from + 3) * stride) as *const i32).read_unaligned(),
                    (ptr.add((from + 4) * stride) as *const i32).read_unaligned(),
                    (ptr.add((from + 5) * stride) as *const i32).read_unaligned(),
                    (ptr.add((from + 6) * stride) as *const i32).read_unaligned(),
                    (ptr.add((from + 7) * stride) as *const i32).read_unaligned(),
                ]
            };
            let diff = (Simd::from_array(ks) - base_v).cast::<u32>();
            if !diff.simd_lt(len_v).all() {
                return Ok(DirectFastOutcome::SlowAt(from));
            }
            let idxs = diff.to_array();
            for j in 0..8 {
                // SAFETY: `diff.simd_lt(len_v).all()` verified `idxs[j] < slots.len()`.
                let slot = unsafe { slots.get_unchecked_mut(idxs[j] as usize) };
                let mut ticket = *slot;
                if ticket == 0 {
                    if next_id >= u16::MAX as usize {
                        return Ok(DirectFastOutcome::Spill);
                    }
                    keys.push(ks[j])?;
                    next_id += 1;
                    ticket = next_id as u16;
                    *slot = ticket;
                }
                numbers[from + j] = (ticket - 1) as u32;
            }
            from += 8;
        }
        while from < rows {
            // SAFETY: `from < rows`.
            let k = unsafe { (ptr.add(from * stride) as *const i32).read_unaligned() };
            let idx = k.wrapping_sub(base32) as u32;
            if idx >= len32 {
                return Ok(DirectFastOutcome::SlowAt(from));
            }
            // SAFETY: `idx < len32 == slots.len()`.
            let slot = unsafe { slots.get_unchecked_mut(idx as usize) };
            let mut ticket = *slot;
            if ticket == 0 {
                if next_id >= u16::MAX as usize {
                    return Ok(DirectFastOutcome::Spill);
                }
                keys.push(k)?;
                next_id += 1;
                ticket = next_id as u16;
                *slot = ticket;
            }
            numbers[from] = (ticket - 1) as u32;
            from += 1;
        }
        Ok(DirectFastOutcome::Done(next_id))
    }
}

/// The partitions of a lane that has a share of them.
struct Share {
    /// Direct `u16` lookup table for dense `Word32` keys, or `None` once using `map`.
    direct: Option<DirectWord32>,
    /// The number of each key, whose texts are its own (used when `direct` is `None`).
    map: KeyMap,
    keys: StoredKeys,
    /// By row of a batch.
    numbers: AcVec<u32>,
}

impl Share {
    /// Gives the partitions of `rows` rows, whose keys lie from the address `start` on, their
    /// numbers, and returns how many partitions there are.
    ///
    /// # Safety
    /// The keys are rows of the layout of the map.
    unsafe fn number(&mut self, start: u64, rows: usize, tier: Tier) -> KernelResult<usize> {
        let stride = self.map.layout().stride();
        if let Some(direct) = &mut self.direct {
            // SAFETY: forwarded to the caller.
            if let Some(len) =
                unsafe { direct.try_number(start, stride, rows, tier, &mut self.numbers) }?
            {
                return Ok(len);
            }
            // Spill existing direct keys into `self.map` in exact partition-ID order.
            self.materialize_direct()?;
        }
        let Self { map, keys, numbers, .. } = self;
        // SAFETY: forwarded to the caller, in both calls.
        unsafe {
            keys.read(start, stride, rows)?;
            map.number(keys, &mut numbers[..rows])?;
        }
        map.keep_added()?;
        Ok(map.len())
    }

    /// Replays all keys recorded in `self.direct` into `self.map` in exact partition-ID order and
    /// drops `self.direct` so subsequent batches use `self.map` seamlessly.
    fn materialize_direct(&mut self) -> KernelResult<()> {
        let Some(direct) = self.direct.take() else {
            return Ok(());
        };
        // Release the lookup table (up to 512 KiB) before allocating fallback buffers and map.
        let DirectWord32 { keys: direct_keys, slots, .. } = direct;
        drop(slots);
        if direct_keys.is_empty() {
            return Ok(());
        }
        let stride = self.map.layout().stride();
        let words = stride / 8;
        let allocator = self.numbers.allocator().clone();
        let mut buf = AcVec::<u64>::new_in(allocator.clone());
        let mut tmp = AcVec::<u32>::new_in(allocator);
        buf.resize(BATCH_ROWS * words, 0)?;
        tmp.resize(BATCH_ROWS, 0)?;
        for (chunk_idx, chunk) in direct_keys.chunks(BATCH_ROWS).enumerate() {
            for (i, &k) in chunk.iter().enumerate() {
                let slot = &mut buf[i * words..(i + 1) * words];
                slot.fill(0);
                slot[0] = k as u32 as u64;
            }
            // SAFETY: `buf` holds `chunk.len()` valid `Word32` rows of `stride` bytes.
            unsafe {
                self.keys.read(buf.as_ptr() as u64, stride, chunk.len())?;
                self.map.number(&mut self.keys, &mut tmp[..chunk.len()])?;
            }
            let base_id = chunk_idx * BATCH_ROWS;
            debug_assert!(tmp[..chunk.len()]
                .iter()
                .enumerate()
                .all(|(i, &id)| id == (base_id + i) as u32));
        }
        self.map.keep_added()?;
        Ok(())
    }
}

/// Which partitions of a lane that had all go on in which lane.
pub(super) struct Shares {
    /// Where those of each lane start, and the end of the last.
    starts: [usize; MOST_LANES + 1],
    /// Their numbers, by lane.
    numbers: AcVec<u32>,
}

impl Shares {
    pub fn of(&self, lane: usize) -> &[u32] {
        &self.numbers[self.starts[lane]..self.starts[lane + 1]]
    }
}

/// Computes the results of the batches of a stream, one after another: of all their rows, or of
/// those of its share of the partitions, see [`Arrived::piece`].
pub(super) struct Lane {
    calls: AcVec<Call>,
    /// Shared unpartitioned `Single` groups combining 2+ DOUBLE sliding aggregates on the same
    /// `(frame, argument)`.
    shared_singles: AcVec<SharedSingleDoubles>,
    /// Scratch result cells for the active `SharedSingleDoubles` group.
    shared_results: AcVec<Cells>,
    /// The cells of the arguments of the call that runs.
    arguments: AcVec<Cells>,
    /// The states of a partition without rows, and those of the partitions of the lane. The
    /// latter lie in chunks, as many threads that move large memory at once wait for the system:
    /// a prototype took 600 ns per row instead of 23 for 10 million partitions on macOS.
    empty: AcVec<u64>,
    states: RowList,
    /// By row of a batch: the address of the states of its partition.
    addresses: AcVec<u64>,
    /// Those of the partitions that a batch added.
    added: AcVec<u64>,
    /// By ORDER BY key, if a call asks for peers: where the value of the last row of a partition
    /// lies among its states.
    last_keys: AcVec<usize>,
    is_first_peer: AcVec<u64>,
    share: Option<Share>,
}

// SAFETY: a lane owns the memory that its pointers lead to.
unsafe impl Send for Lane {}

impl Lane {
    /// A lane for all partitions, whose numbers come with the batches.
    pub fn new(spec: &WindowSpec, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        let new_words = || AcVec::new_in(allocator.clone());
        let mut calls = AcVec::new_in(allocator.clone());
        let mut shared_singles = AcVec::new_in(allocator.clone());
        let mut handled = AcVec::new_in(allocator.clone());
        handled.resize(spec.calls.len(), false)?;
        let mut shared_members = AcVec::new_in(allocator.clone());
        let mut size = 0;
        for index in 0..spec.calls.len() {
            if handled[index] {
                continue;
            }
            if spec.keys.is_none() {
                let call = spec.call(index);
                if let Some(op) = DoubleOp::from_call(&call)
                    .filter(|_| SharedSingleDoubles::is_eligible(call.frame))
                {
                    let arg_col = spec.calls[index].args[0];
                    shared_members.clear();
                    shared_members.push(StreamMember { call_index: index, op })?;
                    for other in index + 1..spec.calls.len() {
                        if handled[other] {
                            continue;
                        }
                        let other_call = spec.call(other);
                        if other_call.frame != call.frame
                            || spec.calls[other].args.first() != Some(&arg_col)
                        {
                            continue;
                        }
                        if let Some(other_op) = DoubleOp::from_call(&other_call) {
                            shared_members
                                .push(StreamMember { call_index: other, op: other_op })?;
                        }
                    }
                    if shared_members.len() >= 2 {
                        for m in shared_members.iter() {
                            handled[m.call_index] = true;
                        }
                        shared_singles.push(SharedSingleDoubles::new(
                            call.frame,
                            arg_col,
                            &shared_members,
                            tier,
                            allocator,
                        )?)?;
                        continue;
                    }
                }
            }
            let step = create_step(spec.call(index), spec.has_order(0), tier, allocator)?;
            let offset = size;
            size += step.state_size();
            calls.push(Call { step, offset, call_index: index })?;
        }
        let mut last_keys = AcVec::new_in(allocator.clone());
        if spec.has_peers(0) {
            for key in spec.peer_keys(0, |_| Ok(Cells::NONE)) {
                last_keys.push(size)?;
                size += key?.width.next_multiple_of(8);
            }
        }
        let mut empty = new_words();
        empty.resize(size.div_ceil(8), 0)?;
        for call in calls.iter() {
            // SAFETY: there is room for the state of each call at its offset.
            unsafe {
                call.step
                    .begin(empty.as_mut_ptr().cast::<u8>().add(call.offset))
            };
        }
        Ok(Self {
            calls,
            shared_singles,
            shared_results: AcVec::new_in(allocator.clone()),
            arguments: AcVec::new_in(allocator.clone()),
            states: RowList::new(8 * empty.len(), 1, allocator),
            empty,
            addresses: new_words(),
            added: new_words(),
            last_keys,
            is_first_peer: new_words(),
            share: None,
        })
    }

    /// A lane for a share of the partitions, which begins without any.
    pub fn of_share(
        spec: &WindowSpec,
        tier: Tier,
        lane_count: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut lane = Self::new(spec, tier, allocator)?;
        if let Some(own) = &spec.keys {
            let mut numbers = AcVec::new_in(allocator.clone());
            numbers.resize(BATCH_ROWS, 0)?;
            let direct = if own.shape.form() == KeyForm::Word32 {
                let max_span = (allocator.free_share((lane_count * 4).max(4)) / size_of::<u16>())
                    .min(MAX_SHARE_DIRECT_SPAN);
                (max_span >= 256)
                    .then(|| DirectWord32::new(own.shape.sentinel(), max_span, allocator))
            } else {
                None
            };
            lane.share = Some(Share {
                direct,
                map: KeyMap::of_partition(&own.shape, tier, allocator)?,
                keys: StoredKeys::new(own.shape.form(), allocator),
                numbers,
            });
        }
        Ok(lane)
    }

    /// The partitions of each lane once `partitioning` divides those of this one, which has all.
    /// `map` has their numbers.
    pub fn shares(
        &self,
        map: &KeyMap,
        partitioning: Partitioning,
        tier: Tier,
    ) -> KernelResult<Shares> {
        assert!(partitioning.count() <= MOST_LANES && self.states.len() <= map.len());
        let partitions = match self.empty.len() {
            // no call goes on from the rows before
            0 => 0,
            _ => self.states.len(),
        };
        let new_numbers = || AcVec::new_in(self.empty.allocator().clone());
        let (mut lanes, mut numbers) = (new_numbers(), new_numbers());
        lanes.resize(partitions, 0u32)?;
        numbers.resize(partitions, 0)?;
        let (mut hashes, stride) = ([0; CHUNK], map.layout().stride());
        let mut starts = [0; MOST_LANES + 1];
        for (chunk, lanes) in lanes.chunks_mut(CHUNK).enumerate() {
            let start = map.keys().row(chunk * CHUNK);
            // SAFETY: the map has a key for each partition.
            unsafe { hash_rows(map.form(), tier, start, stride, lanes.len(), &mut hashes) };
            for (lane, &hash) in lanes.iter_mut().zip(&hashes) {
                *lane = partitioning.of(hash) as u32;
                starts[*lane as usize + 1] += 1;
            }
        }
        for lane in 0..MOST_LANES {
            starts[lane + 1] += starts[lane];
        }
        let mut nexts = starts;
        for (number, &lane) in (0..).zip(lanes.iter()) {
            let next = &mut nexts[lane as usize];
            numbers[*next] = number;
            *next += 1;
        }
        Ok(Shares { starts, numbers })
    }

    /// Goes on from the states that `before`, a lane for all partitions, has for those with the
    /// numbers `own`, of which `map` has the keys.
    pub fn take_share(
        &mut self,
        before: &Lane,
        map: &KeyMap,
        own: &[u32],
        tier: Tier,
    ) -> KernelResult<()> {
        let Some(share) = &mut self.share else {
            return Ok(());
        };
        // Pre-size `DirectWord32` once across all keys of `own` to avoid incremental resizes.
        if let Some(direct) = &mut share.direct {
            if own.len() >= u16::MAX as usize {
                share.direct = None;
            } else {
                let sentinel = direct.sentinel;
                let (mut min, mut max) = (i64::MAX, i64::MIN);
                for &number in own {
                    // SAFETY: `map` has a `Word32` key for each partition.
                    let k = unsafe { *(map.keys().row(number as usize) as *const i32) } as i64;
                    if k != sentinel {
                        min = min.min(k);
                        max = max.max(k);
                    }
                }
                if !direct.ensure_range(min, max)? {
                    share.direct = None;
                }
            }
        }
        let words = map.layout().stride() / 8;
        let mut keys = AcVec::new_in(self.empty.allocator().clone());
        for own in own.chunks(BATCH_ROWS) {
            keys.clear();
            for &number in own {
                let key = map.keys().row(number as usize) as *const u64;
                // SAFETY: the map has a key for each partition, of so many words.
                keys.extend_from_slice(unsafe { slice::from_raw_parts(key, words) })?;
            }
            // SAFETY: they are copies of rows of a map with this layout.
            let partitions = unsafe { share.number(keys.as_ptr() as u64, own.len(), tier) }?;
            self.added.clear();
            let new = partitions - self.states.len();
            self.states.extend(new, &mut self.added)?;
            for (&from, &to) in own.iter().zip(share.numbers.iter()) {
                let from = before.states.row(from as usize) as *const u64;
                let to = self.states.row(to as usize) as *mut u64;
                // SAFETY: both are states of a partition, and different ones. Each of the new
                // partitions is that of one key.
                unsafe { ptr::copy_nonoverlapping(from, to, self.empty.len()) };
            }
        }
        Ok(())
    }

    /// Forgets all partitions, and keeps the memory for others.
    pub fn clear(&mut self) {
        self.states.clear();
        if let Some(share) = &mut self.share {
            if let Some(direct) = &mut share.direct {
                direct.clear();
            }
            share.map.clear();
        }
        self.calls.iter_mut().for_each(|call| call.step.clear());
        self.shared_singles
            .iter_mut()
            .for_each(SharedSingleDoubles::clear);
    }

    /// Frees the states, but not what the functions keep beside them.
    pub fn drop_states(&mut self) {
        self.states.free();
    }

    /// Whether any step in this lane stores pointers into step-owned heap blocks inside partition
    /// states, requiring this lane to stay alive until the stream drops.
    pub fn has_heap_state(&self) -> bool {
        self.calls.iter().any(|call| call.step.has_heap_state())
    }

    /// The bytes of the states, or 0 for a single partition.
    pub fn size_of_states(&self) -> usize {
        match self.states.len() {
            1 => 0,
            partitions => 8 * self.empty.len() * partitions,
        }
    }

    /// How many distinct partitions this lane holds.
    pub fn partitions(&self) -> usize {
        self.states.len()
    }

    /// Makes the partitions up to number `len` ones without rows.
    fn add_partitions(&mut self, len: usize) -> KernelResult<()> {
        self.added.clear();
        if len > self.states.len() {
            let new = len - self.states.len();
            self.states.extend(new, &mut self.added)?;
        }
        for &state in self.added.iter() {
            let (from, words) = (self.empty.as_ptr(), self.empty.len());
            // SAFETY: the list has room for the states of the partition.
            unsafe { ptr::copy_nonoverlapping(from, state as *mut u64, words) };
        }
        Ok(())
    }

    /// Computes the results of the piece `piece` of the rows of `batch`, which has some, up to the
    /// first that failed, which the batch ends before then. Returns whether one did.
    ///
    /// # Safety
    /// The batch reads memory that is still there, and has room for its results. Nobody else runs
    /// the piece.
    pub unsafe fn run(
        &mut self,
        spec: &WindowSpec,
        tier: Tier,
        batch: &Arrived,
        piece: usize,
    ) -> KernelResult<bool> {
        let Range { start, end } = batch.piece(piece);
        let mut rows = end - start;
        let partitions = batch.partitions(piece);
        let count = match (partitions, &mut self.share) {
            (Partitions::One, _) => 1,
            (Partitions::Numbered(_, count), _) => count,
            // SAFETY: the batch wrote the keys, whose texts are still there.
            (Partitions::Keyed(keys), Some(share)) => unsafe { share.number(keys, rows, tier) }?,
            (Partitions::Keyed(_), None) => {
                return Err(KernelError::invalid(
                    "a piece of a batch for all partitions",
                ))
            }
        };
        self.add_partitions(count)?;
        let numbers = match (partitions, &self.share) {
            (Partitions::Numbered(numbers, _), _) => Some(numbers),
            (Partitions::Keyed(_), Some(share)) => Some(&share.numbers[..rows]),
            _ => None,
        };
        let cells = |field| Ok(batch.cells(spec, field)?.from(start));
        let states = match numbers {
            None => States::One(self.states.row(0) as usize),
            Some(numbers) => {
                let addresses = room_for(rows, &mut self.addresses)?;
                self.states.address_all(tier, numbers, addresses);
                let size = 8 * self.empty.len();
                let state_bytes = size * self.states.len();
                // Prime only the first rolling window (`PREFETCH_DISTANCE = 16`) when states
                // exceed L2 (or exceed L1 on a migrating split lane); per-row loops roll forward
                // at distance 16 via `States::EachFar` instead of thrashing L1D upfront.
                if state_bytes > FAR_BYTES || (self.share.is_some() && state_bytes > (64 << 10)) {
                    for &state in addresses.iter().take(16) {
                        for line in (state..state + size as u64).step_by(64) {
                            prefetch_read(line as *const u8);
                        }
                    }
                    States::EachFar(&self.addresses, 0)
                } else {
                    States::Each(&self.addresses, 0)
                }
            }
        };
        if !self.last_keys.is_empty() {
            let is_first = room_for(rows.div_ceil(64), &mut self.is_first_peer)?;
            is_first.fill(0);
            for (&offset, key) in self.last_keys.iter().zip(spec.peer_keys(0, cells)) {
                let (key, last) = (key?, states.at(offset));
                let mark = Loop(
                    #[inline(always)]
                    // SAFETY: the columns have the rows, and the states of each partition a value.
                    || unsafe { key.mark_firsts(rows, last, is_first) },
                );
                dispatch(tier, mark);
            }
        }
        let times = spec.times(cells)?;
        let mut has_failed = false;
        for call in self.calls.iter_mut() {
            self.arguments.clear();
            for argument in spec.arguments(call.call_index, cells) {
                self.arguments.push(argument?)?;
            }
            let own = Batch {
                rows,
                states: states.at(call.offset),
                is_first_peer: &self.is_first_peer,
                times,
                arguments: &self.arguments,
                results: batch.results(call.call_index)?.from(start),
                failed: batch.failed(),
            };
            // SAFETY: the batch has a value of each argument and room for a result for every row,
            // and nothing else uses the states and the results.
            unsafe { call.step.run(&own) }?;
            let failures = call.step.failures();
            if let Some(failed) = failures.and_then(|failures| failures.first(0..rows)) {
                // the other calls only have to know whether they fail before
                rows = failed.row as usize;
                has_failed = true;
                // SAFETY: the step has the data of the error.
                unsafe { batch.fail(start + rows, &failed.error) }?;
            }
        }
        for shared in self.shared_singles.iter_mut() {
            let field = spec.field_of_kept(shared.arg_column() as usize)?;
            let arg_cells = cells(field)?;
            self.shared_results.clear();
            for member in shared.members() {
                self.shared_results
                    .push(batch.results(member.call_index)?.from(start))?;
            }
            // SAFETY: `arg_cells` holds `rows` readable values and each result slice is disjoint.
            unsafe { shared.run(rows, arg_cells, &self.shared_results) }?;
        }
        Ok(has_failed)
    }
}

/// A batch lacks what the plan of its window names.
#[cold]
pub(super) fn no_column() -> KernelError {
    KernelError::invalid("a batch lacks a column of a window")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::key_columns::{KeyPart, KeyShape};
    use std::collections::HashMap;

    #[test]
    fn direct_word32_handles_shifts_nulls_and_spills_preserving_ids() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let tier = Tier::detect();

        for &(parts, sentinel, test_keys) in &[
            (
                &[KeyPart { ty: SqlType::INT, is_null_equal: true }][..],
                i32::MIN as i64,
                &[
                    5,
                    10,
                    5,
                    i32::MIN,
                    0,
                    -50,
                    200,
                    i32::MIN,
                    -50,
                    10,
                    1_000_000,
                    i32::MAX,
                    -50,
                    i32::MIN,
                    5,
                    1_000_000,
                ][..],
            ),
            (
                &[
                    KeyPart { ty: SqlType::SHORT, is_null_equal: true },
                    KeyPart { ty: SqlType::SHORT, is_null_equal: true },
                ][..],
                i64::MIN,
                &[
                    0,
                    1,
                    2,
                    -10,
                    i32::MIN,
                    i32::MIN + 1,
                    0,
                    i32::MIN,
                    i32::MAX,
                    2,
                ][..],
            ),
        ] {
            let shape = KeyShape::new(parts, &alloc).unwrap();
            assert_eq!(shape.form(), KeyForm::Word32);
            assert_eq!(shape.sentinel(), sentinel);
            let mut numbers = AcVec::new_in(alloc.clone());
            numbers.resize(BATCH_ROWS, 0).unwrap();
            let mut share = Share {
                direct: Some(DirectWord32::new(sentinel, 1024, &alloc)),
                map: KeyMap::of_partition(&shape, tier, &alloc).unwrap(),
                keys: StoredKeys::new(shape.form(), &alloc),
                numbers,
            };
            let stride = share.map.layout().stride();
            let words = stride / 8;
            let mut oracle: HashMap<i32, u32> = HashMap::new();

            // Feed small batches so we hit init, fast path, negative shift, NULL, and spill to KeyMap.
            for batch in test_keys.chunks(4) {
                let mut rows = vec![0u64; batch.len() * words];
                for (i, &k) in batch.iter().enumerate() {
                    rows[i * words] = k as u32 as u64;
                }
                let len = unsafe { share.number(rows.as_ptr() as u64, batch.len(), tier) }.unwrap();
                for (i, &k) in batch.iter().enumerate() {
                    let next = oracle.len() as u32;
                    let exp = *oracle.entry(k).or_insert(next);
                    assert_eq!(share.numbers[i], exp, "key={k}");
                }
                assert_eq!(len, oracle.len());
            }
            // Wide key (1_000_000 / i32::MAX) must have materialized and dropped `direct`.
            assert!(share.direct.is_none());
            drop((share, shape));
        }

        // Exact `u16::MAX` (65,535 -> 65,536) spill boundary: keys 0..65_535 stay in `DirectWord32`,
        // key 65_535 spills seamlessly into `KeyMap` preserving exact IDs 0..=65_535.
        let shape =
            KeyShape::new(&[KeyPart { ty: SqlType::INT, is_null_equal: true }], &alloc).unwrap();
        let mut numbers = AcVec::new_in(alloc.clone());
        numbers.resize(BATCH_ROWS, 0).unwrap();
        let mut share = Share {
            direct: Some(DirectWord32::new(
                shape.sentinel(),
                MAX_SHARE_DIRECT_SPAN,
                &alloc,
            )),
            map: KeyMap::of_partition(&shape, tier, &alloc).unwrap(),
            keys: StoredKeys::new(shape.form(), &alloc),
            numbers,
        };
        let words = share.map.layout().stride() / 8;
        let max_direct = u16::MAX as usize;
        let all_keys: Vec<i32> = (0..=(max_direct as i32)).collect();
        for (chunk_idx, chunk) in all_keys[..max_direct].chunks(BATCH_ROWS).enumerate() {
            let mut rows = vec![0u64; chunk.len() * words];
            for (i, &k) in chunk.iter().enumerate() {
                rows[i * words] = k as u32 as u64;
            }
            let len = unsafe { share.number(rows.as_ptr() as u64, chunk.len(), tier) }.unwrap();
            let base = chunk_idx * BATCH_ROWS;
            assert_eq!(len, base + chunk.len());
            for i in 0..chunk.len() {
                assert_eq!(share.numbers[i], (base + i) as u32);
            }
        }
        assert!(
            share.direct.is_some(),
            "65,535 keys must still fit in DirectWord32"
        );
        let spill_batch = [max_direct as i32, 0, 42, (max_direct - 1) as i32];
        let mut spill_rows = vec![0u64; spill_batch.len() * words];
        for (i, &k) in spill_batch.iter().enumerate() {
            spill_rows[i * words] = k as u32 as u64;
        }
        let len =
            unsafe { share.number(spill_rows.as_ptr() as u64, spill_batch.len(), tier) }.unwrap();
        assert!(share.direct.is_none(), "65,536th key must spill to KeyMap");
        assert_eq!(len, max_direct + 1);
        assert_eq!(
            &share.numbers[..4],
            &[max_direct as u32, 0, 42, (max_direct - 1) as u32]
        );
        drop((share, shape, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
