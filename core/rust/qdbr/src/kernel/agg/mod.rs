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

//! The aggregate kernels: every aggregate function of the batch engine.
//!
//! An aggregate is an [`Aggregate`]: one implementation per family, monomorphic
//! over the physical types of its arguments. It knows nothing of where groups
//! live or how a row finds its group. The state of a group is
//! [`Aggregate::state_size`] bytes at an address the caller owns, and a call
//! gets one address per selected row, see [`States`]. GROUP BY, SAMPLE BY and
//! the joins that aggregate share the trait.
//!
//! - **Rows add up in any split.** [`Aggregate::merge`] makes the state of the
//!   rows of two states, so any split of the rows, merged in any order, gives the
//!   result of all of them, up to the rounding of floating-point additions. A
//!   family that keeps values by the place of their rows, such as `first()`, takes
//!   the order token of each row as its last argument.
//! - **A merge only reads a state of a fixed size that it adds to another**, so a state
//!   may merge into many, by many threads at the same time.
//! - **State that grows with its group**, such as a set of distinct values, lives
//!   in a [`heap::Heap`], which the caller passes to every call. A driver has one
//!   heap per aggregate. A merge consumes such a state: the other one may take its
//!   memory over, so it merges once, and the heaps of an aggregation live as long as
//!   each other's states.
//! - **States have no alignment.** The kernels read and write them unaligned, which
//!   costs nothing on x86-64 and AArch64, so a caller may pack the states of
//!   several aggregates.
//!
//! Most families fold fixed states and implement [`fold::Fold`] alone, from which
//! [`fold::FoldKernel`] makes every loop: selections, scalar arguments, groups that
//! do not fit the caches, and one state for all rows, where the family can add a
//! dense run of values with SIMD.

pub(crate) mod arrays;
pub(crate) mod bits;
pub(crate) mod count;
pub mod create;
pub(crate) mod decimal;
pub(crate) mod distinct;
pub(crate) mod extreme;
#[cfg(feature = "jni-exports")]
mod ffi;
pub(crate) mod fold;
pub(crate) mod haversine;
pub(crate) mod heap;
pub(crate) mod histogram;
pub(crate) mod hll;
mod hll_bias;
mod limbs;
pub(crate) mod lists;
pub(crate) mod mode;
pub(crate) mod ordered;
pub(crate) mod percentile;
pub(crate) mod place;
pub(crate) mod ranges;
pub(crate) mod runs;
pub(crate) mod sequence;
pub(crate) mod sets;
pub(crate) mod sparkline;
pub(crate) mod statistics;
pub(crate) mod sum;
#[cfg(test)]
pub(crate) mod tests;
pub(crate) mod text;
pub(crate) mod types;
pub(crate) mod union;
pub(crate) mod words;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors, ErrorKind};
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::prefetch::{prefetch_each, prefetch_read};
use fold::visit;
use heap::Heap;
use ranges::OverRanges;
use std::any::Any;
use std::ops::Range;

/// The rows between the one that a loop is at and the one whose state it prefetches.
const PREFETCH_ROWS: usize = 24;

/// The states of a batch: an address per selected row, or per group. Several
/// rows may share a state.
#[derive(Copy, Clone)]
pub struct States<'a> {
    bases: &'a [u64],
    offset: u64,
    is_prefetched: bool,
}

impl<'a> States<'a> {
    /// The states `offset` bytes after each address of `bases`.
    ///
    /// # Safety
    /// Every state is the [`Aggregate::state_size`] writable bytes of the
    /// aggregate the caller passes the states to, and holds a state that the
    /// aggregate made, unless the call is [`Aggregate::init`]. Nobody else reads or
    /// writes them for `'a`.
    pub unsafe fn new(bases: &'a [u64], offset: u64) -> Self {
        Self { bases, offset, is_prefetched: false }
    }

    /// Like [`States::new`], marking the states as already prefetched by the caller so each
    /// aggregate skips redundant per-row prefetch hints.
    ///
    /// # Safety
    /// As for [`States::new`].
    pub unsafe fn new_prefetched(bases: &'a [u64], offset: u64) -> Self {
        Self { bases, offset, is_prefetched: true }
    }

    pub fn len(&self) -> usize {
        self.bases.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bases.is_empty()
    }

    /// The states in order.
    #[inline(always)]
    pub fn iter(self) -> impl DoubleEndedIterator<Item = State> + ExactSizeIterator + 'a {
        self.bases
            .iter()
            .map(move |&base| State(base.wrapping_add(self.offset) as *mut u8))
    }

    /// The state at `index`, if any.
    #[inline(always)]
    pub fn get(&self, index: usize) -> Option<State> {
        let base = self.bases.get(index)?;
        Some(State(base.wrapping_add(self.offset) as *mut u8))
    }

    /// The states as those a merge reads.
    pub fn shared(self) -> SharedStates<'a> {
        SharedStates(self)
    }

    /// The first `len` states, or all when there are fewer.
    pub fn first(self, len: usize) -> Self {
        Self {
            bases: self.bases.get(..len).unwrap_or(self.bases),
            offset: self.offset,
            is_prefetched: self.is_prefetched,
        }
    }

    /// Whether the states are likely not in the L2 cache of a core.
    pub fn is_far(&self) -> bool {
        !self.is_prefetched && self.is_wider_than(256 * 1024)
    }

    /// Whether the states are likely in none of the caches.
    pub fn is_out_of_cache(&self) -> bool {
        !self.is_prefetched && self.is_wider_than(1 << 24)
    }

    /// Whether a sample of the states lies further apart than `bytes`.
    fn is_wider_than(&self, bytes: u64) -> bool {
        const SAMPLES: usize = 16;
        let step = (self.bases.len() / SAMPLES).max(1);
        let mut range = (u64::MAX, 0);
        for &base in self.bases.iter().step_by(step) {
            range = (base.min(range.0), base.max(range.1));
        }
        range.1.saturating_sub(range.0) > bytes
    }

    /// Whether most rows share the state of the row after them, as in a batch that
    /// comes in the order of its groups. It looks at a sample.
    pub fn has_runs(&self) -> bool {
        const SAMPLES: usize = 16;
        if self.bases.len() < 2 * SAMPLES {
            return false;
        }
        let step = self.bases.len() / SAMPLES;
        let shared = self
            .bases
            .chunks_exact(step)
            .filter(|bases| matches!(bases, [first, second, ..] if first == second))
            .count();
        4 * shared >= 3 * SAMPLES
    }

    /// Calls `f` with each state and the range of the neighbours that share it.
    #[inline(always)]
    pub fn for_each_run(&self, mut f: impl FnMut(State, usize, usize)) {
        let mut from = 0;
        while let Some(&base) = self.bases.get(from) {
            let mut to = from + 1;
            while self.bases.get(to) == Some(&base) {
                to += 1;
            }
            f(State(base.wrapping_add(self.offset) as *mut u8), from, to);
            from = to;
        }
    }

    /// Hints the CPU to load the state some rows after `index`.
    #[inline(always)]
    pub fn prefetch_after(&self, index: usize) {
        if let Some(state) = self.get(index + PREFETCH_ROWS) {
            state.prefetch();
        }
    }

    /// Calls `f` with the index and the state of each row, from the last row to the first when
    /// `is_back`, and has the CPU load the state [`PREFETCH_ROWS`] further on.
    ///
    /// A row takes two instructions for that, a load of the address and the hint: the last
    /// rows, which have none that far on, are a loop of their own over the same code, so no
    /// row compares its index with the end. On x86 a count per group takes 5.5 instructions
    /// a row, and 14 with the comparison, which also kept LLVM from unrolling the loop.
    #[inline(always)]
    pub fn each_ahead(self, is_back: bool, mut f: impl FnMut(usize, State)) {
        let len = self.len();
        let ahead = PREFETCH_ROWS.min(len);
        let parts = match is_back {
            false => [(0..len - ahead, ahead), (len - ahead..len, 0)],
            true => [(ahead..len, ahead.wrapping_neg()), (0..ahead, 0)],
        };
        for (rows, step) in parts {
            visit(
                is_back,
                rows,
                #[inline(always)]
                |index| {
                    // SAFETY: the rows of each part and those `step` further on are below
                    // `len`.
                    let (state, next) =
                        unsafe { (self.state(index), self.state(index.wrapping_add(step))) };
                    next.prefetch();
                    f(index, state);
                },
            );
        }
    }

    /// Fails unless there is one state per row of `sel`, or per state of another
    /// list.
    pub fn check(&self, len: usize) -> KernelResult<()> {
        if self.bases.len() != len {
            return Err(KernelError::invalid(format!(
                "{} aggregate states for {len} rows",
                self.bases.len()
            )));
        }
        Ok(())
    }
}

/// States that a merge reads, an address each.
#[derive(Copy, Clone)]
pub struct SharedStates<'a>(States<'a>);

impl<'a> SharedStates<'a> {
    /// The states `offset` bytes after each address of `bases`.
    ///
    /// # Safety
    /// Every state is the [`Aggregate::state_size`] readable bytes of a state that the
    /// aggregate the caller passes the states to made. Nobody writes them for `'a`, and
    /// nobody else uses them from now on if the aggregate [grows](Aggregate::grows).
    pub unsafe fn new(bases: &'a [u64], offset: u64) -> Self {
        Self(States { bases, offset, is_prefetched: false })
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The states in order.
    #[inline(always)]
    pub fn iter(self) -> impl ExactSizeIterator<Item = SharedState> + 'a {
        self.0.iter().map(SharedState::from)
    }

    /// See [`States::prefetch_after`].
    #[inline(always)]
    pub fn prefetch_after(&self, index: usize) {
        self.0.prefetch_after(index);
    }

    /// See [`States::check`].
    pub fn check(&self, len: usize) -> KernelResult<()> {
        self.0.check(len)
    }
}

/// The address of a state to read.
#[derive(Copy, Clone)]
pub struct SharedState(*const u8);

impl From<State> for SharedState {
    #[inline(always)]
    fn from(state: State) -> Self {
        Self(state.0)
    }
}

impl SharedState {
    /// Reads the state as a `T`, the type its aggregate stores.
    #[inline(always)]
    pub fn read<T: Copy>(self) -> T {
        // SAFETY: the state holds what the aggregate wrote (`SharedStates::new`), which
        // reads the type it writes.
        unsafe { (self.0 as *const T).read_unaligned() }
    }
}

/// The address of the state of one group.
#[derive(Copy, Clone)]
pub struct State(*mut u8);

impl State {
    /// The state at `address`.
    ///
    /// # Safety
    /// As for [`States::new`].
    pub unsafe fn at(address: *mut u8) -> Self {
        Self(address)
    }

    /// The state from its byte `offset` on.
    ///
    /// # Safety
    /// The state has the byte.
    #[inline(always)]
    pub unsafe fn part(self, offset: usize) -> Self {
        // SAFETY: forwarded to the caller.
        Self(unsafe { self.0.add(offset) })
    }

    /// Reads the state as a `T`, the type its aggregate stores.
    #[inline(always)]
    pub fn read<T: Copy>(self) -> T {
        SharedState::from(self).read()
    }

    /// The state, a `T`, as a BINARY value.
    pub fn view<T: Copy>(self) -> View {
        // SAFETY: the state is as large as the type its aggregate stores.
        View::binary(unsafe { std::slice::from_raw_parts(self.0, size_of::<T>()) })
    }

    /// Hints the CPU to load the state.
    #[inline(always)]
    pub fn prefetch(self) {
        prefetch_read(self.0);
    }

    /// The byte address of this state, for alias detection during batched merges.
    #[inline(always)]
    pub(crate) fn addr(self) -> usize {
        self.0 as usize
    }

    #[inline(always)]
    pub fn write<T: Copy>(self, state: T) {
        // SAFETY: the state is as large as the type its aggregate stores.
        unsafe { (self.0 as *mut T).write_unaligned(state) }
    }
}

/// Where the rows of a batch go.
pub trait Groups: Copy {
    /// Fails unless `rows` rows have a state.
    fn check(self, rows: usize) -> KernelResult<()>;

    /// The state of the row at `index` of the selection.
    ///
    /// # Safety
    /// The index is below a number of rows that `check` passed.
    unsafe fn state(self, index: usize) -> State;

    /// Whether the states are likely not in the caches.
    fn is_far(self) -> bool;

    /// Hints the CPU to load the states of `rows`, as far as there are.
    fn prefetch(self, rows: Range<usize>);
}

/// To a state each.
impl Groups for States<'_> {
    fn check(self, rows: usize) -> KernelResult<()> {
        States::check(&self, rows)
    }

    #[inline(always)]
    unsafe fn state(self, index: usize) -> State {
        debug_assert!(index < self.len());
        // SAFETY: forwarded to the caller.
        State(unsafe { self.bases.get_unchecked(index) }.wrapping_add(self.offset) as *mut u8)
    }

    #[inline(always)]
    fn is_far(self) -> bool {
        States::is_far(&self)
    }

    #[inline(always)]
    fn prefetch(self, rows: Range<usize>) {
        let bases = self.bases.get(rows).unwrap_or_default();
        prefetch_each(
            bases,
            #[inline(always)]
            |base| base.wrapping_add(self.offset) as *const u8,
        );
    }
}

/// All of them to one.
impl Groups for State {
    fn check(self, _rows: usize) -> KernelResult<()> {
        Ok(())
    }

    #[inline(always)]
    unsafe fn state(self, _index: usize) -> State {
        self
    }

    #[inline(always)]
    fn is_far(self) -> bool {
        false
    }

    #[inline(always)]
    fn prefetch(self, _rows: Range<usize>) {}
}

/// Opaque resumable state held by a reader across bounded `Progress::NotDone` steps of
/// [`Finish::prepare_finish_step`].
pub trait FinishStep: Send {
    fn as_any_mut(&mut self) -> &mut dyn Any;
}

/// Opaque resumable state held across bounded steps of [`Aggregate::merge_step`].
pub trait MergeStep: Send {
    fn as_any_mut(&mut self) -> &mut dyn Any;
}

/// How the states of groups become the results of a call.
pub trait Finish: Send + Sync {
    /// Writes the result of each group into `out`, which holds nothing yet. The
    /// result of a group that fails is NULL, and `errors` holds its error at the
    /// group's place. A result of a variable size may point into the state or the heap,
    /// which the caller leaves as they are until it has read `out`.
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        heap: &mut Heap,
        errors: &mut CellErrors,
    ) -> KernelResult<()>;

    /// Advances bounded cooperative preparation before [`Finish::complete_finish_step`].
    /// Returns `Ok(true)` once ready to emit into `out`, or `Ok(false)` when a work quantum
    /// expired and the caller should check cancellation and call again with the same `states`.
    fn prepare_finish_step(
        &self,
        _states: States,
        _heap: &mut Heap,
        _resume: &mut Option<Box<dyn FinishStep, QdbAllocator>>,
    ) -> KernelResult<bool> {
        Ok(true)
    }

    /// Writes the results prepared by [`Finish::prepare_finish_step`] into `out`.
    fn complete_finish_step(
        &self,
        states: States,
        out: &mut OwnedVector,
        heap: &mut Heap,
        errors: &mut CellErrors,
        resume: &mut Option<Box<dyn FinishStep, QdbAllocator>>,
    ) -> KernelResult<()> {
        *resume = None;
        self.finish(states, out, heap, errors)
    }
}

/// One aggregate call over arguments of fixed physical types. It holds what the
/// call is, such as the scale a decimal average divides at, and no state of a
/// group, so many drivers share it.
pub trait Aggregate: Finish {
    /// The bytes of a group's state.
    fn state_size(&self) -> usize;

    /// Whether a state grows with its group in the heap of the calls. The bytes of
    /// any other state are all of it.
    fn grows(&self) -> bool {
        false
    }

    /// Whether [`update`](Aggregate::update) or [`update_all`](Aggregate::update_all) can fail
    /// with a query error, such as an array element limit or a negative histogram value.
    fn can_fail_update(&self) -> bool {
        false
    }

    /// How long a row waits, in ns, when the row before it changed the same state: a caller
    /// weighs it against the time to give a group its rows in one call.
    fn wait(&self) -> f64 {
        2.0
    }

    /// Makes each state that of a group with no rows.
    fn init(&self, states: States);

    /// Adds each row of `sel` to its state: the state at the row's place in the
    /// selection.
    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()>;

    /// Adds every row of `sel` to one state.
    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()>;

    /// Adds the rows of each state of `from` to the state of `into` at its place. For a
    /// function that [merges in order](create::Call::merges_in_order) they come after those
    /// of `into`.
    ///
    /// A state of a fixed size stays as it is, and any thread may merge it again, also at
    /// the same time. A state that [grows](Aggregate::grows) is dead afterwards.
    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()>;

    /// Bounded cooperative version of [`Aggregate::merge`] for merging one state into another.
    /// Returns `Ok(true)` once `from` has been merged into `into`, or `Ok(false)` when a work
    /// quantum expired and the caller should check cancellation and call again with the same
    /// arguments.
    fn merge_step(
        &self,
        into: State,
        from: SharedState,
        heap: &mut Heap,
        _resume: &mut Option<Box<dyn MergeStep, QdbAllocator>>,
    ) -> KernelResult<bool> {
        let into_addr = [into.0 as u64];
        let from_addr = [from.0 as u64];
        // SAFETY: `into` and `from` are valid single states for this aggregate.
        unsafe {
            self.merge(
                States::new(&into_addr, 0),
                SharedStates::new(&from_addr, 0),
                heap,
            )?;
        }
        Ok(true)
    }

    /// Whether one call may give a state any number of rows, and not only those of a batch.
    fn takes_long_runs(&self) -> bool {
        false
    }

    /// Whether the aggregate accepts compact 64-bit decimal vectors, see [`Vector::is_compact`].
    fn takes_compact(&self) -> bool {
        false
    }

    /// Whether ungrouped morsel execution must isolate this aggregate's state per morsel.
    /// Commutative growing aggregates such as `count_distinct` return `false` so a driver
    /// accumulates all morsels into a single state instead of duplicating hash tables per morsel.
    fn is_morsel_ordered(&self) -> bool {
        true
    }

    /// Fails when the `bytes` bytes that the texts of all groups take are more than the results
    /// may: who joins the groups of several heaps adds up what these count, see
    /// [`Heap::text_bytes`].
    fn check_texts(&self, _bytes: i64) -> KernelResult<()> {
        Ok(())
    }

    /// Whether the update of `state` by `row` reads the row's value of the first
    /// argument; a `None` state is that of a group with no rows. A caller that
    /// computes the values of a row one by one leaves out those nobody reads, and an
    /// error of such a value fails nothing.
    fn reads(&self, _args: &[Vector], _row: usize, _state: Option<State>) -> KernelResult<bool> {
        Ok(true)
    }

    /// For an aggregate that keeps the row nearest to [one end](create::Call::end) of the
    /// input: whether `state` keeps its row whatever the row of the order token `token` has,
    /// and those further away from that end.
    fn is_settled(&self, _state: State, _token: i64) -> bool {
        false
    }

    /// For an aggregate whose states have a fixed size: its way to add up many ranges of the rows
    /// of a batch in one call, if it has one.
    fn over_ranges(&self) -> Option<&dyn OverRanges> {
        None
    }

    /// For an aggregate whose states can accumulate 7..=64 groups via 8-way interleaved
    /// stack accumulators (or shared per-group counts) without moving rows.
    fn tally(&self) -> Option<&dyn Tally> {
        None
    }

    /// For an aggregate that keeps the value of one row per group and decides by
    /// the other arguments and the state which: moves the states on to the rows
    /// they take, lists the places of those rows in the selection in `taken`, and
    /// reads no value of the first argument. [`Aggregate::apply`] writes them.
    /// `None` for any other aggregate.
    fn takes(&self) -> Option<&dyn Takes> {
        None
    }
}

/// See [`Aggregate::tally`].
pub trait Tally {
    /// Accumulates a dense batch (`group_bytes.len()` rows) into `states` (`counts.len()` group
    /// states, at most [`fold::TALLY_SLOTS`]) using 8-way interleaved accumulators or shared
    /// `counts`. Returns `Ok(false)` when the batch cannot be tallied (NULLs, out-of-range
    /// integers, NaN/Inf, or non-dense input) so the caller falls back to row-by-row updates.
    fn tally(
        &self,
        args: &[Vector],
        group_bytes: &[u8],
        counts: &[u32],
        states: States,
    ) -> KernelResult<bool>;
}

/// See [`Aggregate::takes`].
pub trait Takes {
    /// Moves the states on and lists the rows they take in `taken`, which has room
    /// for every row, and returns how many. It visits the rows from the first to the last, or
    /// the other way round when `is_back`: fewer of them take the place of another when the
    /// best row of a group comes first.
    fn decide(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        taken: &mut [u32],
        is_back: bool,
    ) -> KernelResult<usize>;

    /// Writes the values of the rows [`Takes::decide`] listed in `taken`, one per
    /// listed row, into the states of those rows, which `states` lists for all rows.
    fn apply(
        &self,
        values: &Vector,
        taken: &[u32],
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()>;
}

/// Records that the group at place `row` of a call has no result, for the reason
/// `message`, at `position` of the query.
#[cold]
pub(in crate::kernel) fn fail_cell(
    errors: &mut CellErrors,
    row: usize,
    position: i32,
    message: &str,
) -> KernelResult<()> {
    let mut data = AcVec::new_in(errors.allocator().clone());
    data.extend(message.encode_utf16().flat_map(u16::to_le_bytes))?;
    let error = CellError {
        row: row as u32,
        kind: ErrorKind::Message as u16,
        position,
        data_size: data.len() as u32,
        data: data.as_ptr() as u64,
        ..CellError::default()
    };
    // SAFETY: the data lives until the end of the function.
    unsafe { errors.push(error) }
}
