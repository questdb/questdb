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
use crate::kernel::key_columns::{hash_rows, StoredKeys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::lists::room_for;
use crate::kernel::partition::Partitioning;
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::RowList;
use crate::kernel::simd::{dispatch, Tier, CHUNK};
use crate::kernel::sort::run::Loop;
use crate::kernel::window::create::create_step;
use crate::kernel::window::memory::Cells;
use crate::kernel::window::operator::arrived::{Arrived, Partitions, MOST_LANES};
use crate::kernel::window::operator::spec::WindowSpec;
use crate::kernel::window::shared::{DoubleOp, SharedSingleDoubles, StreamMember};
use crate::kernel::window::stream::{Batch, States, Step};
use crate::kernel::BATCH_ROWS;
use std::ops::Range;
use std::{ptr, slice};

/// States of more bytes are likely not in the L2 cache of a core.
pub const FAR_BYTES: usize = 1 << 20;

/// A call, and where its state lies among those of a partition.
struct Call {
    step: Box<dyn Step>,
    offset: usize,
    call_index: usize,
}

/// The partitions of a lane that has a share of them.
struct Share {
    /// The number of each key, whose texts are its own.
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
    unsafe fn number(&mut self, start: u64, rows: usize) -> KernelResult<usize> {
        let Self { map, keys, numbers } = self;
        // SAFETY: forwarded to the caller, in both calls.
        unsafe {
            keys.read(start, map.layout().stride(), rows)?;
            map.number(keys, &mut numbers[..rows])?;
        }
        map.keep_added()?;
        Ok(map.len())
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
    pub fn of_share(spec: &WindowSpec, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut lane = Self::new(spec, tier, allocator)?;
        if let Some(own) = &spec.keys {
            let mut numbers = AcVec::new_in(allocator.clone());
            numbers.resize(BATCH_ROWS, 0)?;
            lane.share = Some(Share {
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
    pub fn take_share(&mut self, before: &Lane, map: &KeyMap, own: &[u32]) -> KernelResult<()> {
        let Some(share) = &mut self.share else {
            return Ok(());
        };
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
            let partitions = unsafe { share.number(keys.as_ptr() as u64, own.len()) }?;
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
        self.calls.iter_mut().for_each(|call| call.step.clear());
        self.shared_singles
            .iter_mut()
            .for_each(SharedSingleDoubles::clear);
    }

    /// Frees the states, but not what the functions keep beside them.
    pub fn drop_states(&mut self) {
        self.states.free();
    }

    /// The bytes of the states, or 0 for a single partition.
    pub fn size_of_states(&self) -> usize {
        match self.states.len() {
            1 => 0,
            partitions => 8 * self.empty.len() * partitions,
        }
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
            (Partitions::Keyed(keys), Some(share)) => unsafe { share.number(keys, rows) }?,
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
                // the lanes with a share pass from core to core
                if self.share.is_some() || size * self.states.len() > FAR_BYTES {
                    for &state in addresses.iter() {
                        for line in (state..state + size as u64).step_by(64) {
                            prefetch_read(line as *const u8);
                        }
                    }
                }
                States::Each(&self.addresses, 0)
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
