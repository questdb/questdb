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

//! The windows over the rows of one group: those whose partition keys hash alike, or all
//! rows without a PARTITION BY.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::row_store::{FailedCells, RowBatch, RowBuffer};
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use crate::kernel::sort::run::Loop;
use crate::kernel::window::create::{create_for_workers, create_total};
use crate::kernel::window::marks::Marks;
use crate::kernel::window::memory::{with_width, Cells, Order, Shared};
use crate::kernel::window::operator::number::{Numberer, Numbering};
use crate::kernel::window::operator::order::{Sorted, Sorting, Sources, Storage, Unsorted};
use crate::kernel::window::operator::reorder::{
    mark_reversed_peers, mark_sort_borders, reorder_prefix_task, reverse_runs_task, FastSuffix,
    LargeRun, LargeRunSort, PermOut, PrefixScratch,
};
use crate::kernel::window::operator::spec::WindowSpec;
use crate::kernel::window::shared::{DoubleOp, SharedMember, SharedSlidingDoubles};
use crate::kernel::window::sums::after;
use crate::kernel::window::totals::MergedStates;
use crate::kernel::window::{evaluate, task_positions, tasks_of, Function, Rows, TASK};
use alloc_checked::claim::Claim;
use std::simd::num::SimdUint;
use std::simd::Simd;
use std::sync::{Mutex, PoisonError};

/// Row count threshold above which `Order::Narrow` columnar result scatters stage outputs
/// sequentially and scatter through L2-resident radix buckets to avoid TLB/cache thrashing.
pub(crate) const RADIX_SCATTER_ROWS: usize = if cfg!(test) { 2048 } else { 4_000_000 };

/// Result column metadata for [`RadixScatter`].
#[derive(Copy, Clone)]
struct StagedColumn {
    cells: Cells,
    width: usize,
}

impl Claim for StagedColumn {}

/// Two-pass parallel radix scatter replacing random `Order::Narrow` result writes above
/// [`RADIX_SCATTER_ROWS`].
struct RadixScatter {
    rows: usize,
    tasks: usize,
    shift: u32,
    buckets: usize,
    columns: AcVec<StagedColumn>,
    col_index: usize,
    /// Per-task bucket counts before prefix sum; per-task bucket write offsets after.
    offsets: Shared<u32>,
    /// Global start offset of each bucket (`buckets + 1` entries).
    bucket_starts: AcVec<u32>,
    /// Bucketed destination row indices (`rows` entries), populated once during column 0.
    bucket_idx: Shared<u32>,
    /// Bucketed result values (`ceil(rows * max_width / 8)` u64 words), reused across columns.
    bucket_val: Shared<u64>,
}

impl RadixScatter {
    /// Allocates staging buffers for `order` if `storage` is columnar, `perm` is `Order::Narrow`
    /// with at least [`RADIX_SCATTER_ROWS`] rows, and memory fits comfortably in the query budget.
    fn try_new(
        spec: &WindowSpec,
        order_index: usize,
        storage: Storage,
        perm: Option<&OrderPerm>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Option<Self>> {
        if !matches!(storage, Storage::Columns(_)) || spec.is_total {
            return Ok(None);
        }
        let rows = match perm.map(OrderPerm::order) {
            Some(Order::Narrow(rows)) if rows.len() >= RADIX_SCATTER_ROWS => rows.len(),
            _ => return Ok(None),
        };
        let mut columns = AcVec::new_in(allocator.clone());
        let mut max_width = 0usize;
        for index in 0..spec.calls.len() {
            if spec.calls[index].order != order_index {
                continue;
            }
            let field = spec.field_of_result(index);
            let width = spec.layout.field(field)?.width;
            let cells = storage.cells(spec, field)?;
            max_width = max_width.max(width);
            columns.push(StagedColumn { cells, width })?;
        }
        if columns.is_empty() || max_width == 0 {
            return Ok(None);
        }
        let min_shift: u32 = if cfg!(test) { 8 } else { 17 };
        let mut shift = min_shift;
        while ((rows - 1) >> shift) >= 256 {
            shift += 1;
        }
        let buckets = ((rows - 1) >> shift) + 1;
        if buckets <= 1 {
            return Ok(None);
        }
        let tasks = tasks_of(rows);
        let val_words = (rows * max_width).div_ceil(8);
        let extra_bytes = tasks * buckets * size_of::<u32>()
            + rows * size_of::<u32>()
            + val_words * size_of::<u64>();
        if extra_bytes > allocator.free_share(4) {
            return Ok(None);
        }
        let Ok(offsets) = Shared::new(tasks * buckets, allocator) else {
            return Ok(None);
        };
        let Ok(bucket_idx) = Shared::new(rows, allocator) else {
            return Ok(None);
        };
        let Ok(bucket_val) = Shared::new(val_words, allocator) else {
            return Ok(None);
        };
        let mut bucket_starts = AcVec::new_in(allocator.clone());
        if bucket_starts.resize(buckets + 1, 0u32).is_err() {
            return Ok(None);
        }
        Ok(Some(Self {
            rows,
            tasks,
            shift,
            buckets,
            columns,
            col_index: 0,
            offsets,
            bucket_starts,
            bucket_idx,
            bucket_val,
        }))
    }

    /// Counts destination buckets for task `task` with 4-way/2-way unrolled histograms and SIMD
    /// combine to avoid store-to-load forwarding stalls on repeated buckets.
    ///
    /// # Safety
    /// No other call runs `task`; `perm.len() == self.rows`.
    unsafe fn count_task(&self, perm: &[u32], task: usize) -> KernelResult<()> {
        let base = task * self.buckets;
        // SAFETY: tasks own disjoint slices of `self.offsets`.
        let hist = unsafe { self.offsets.write(base..base + self.buckets) }?;
        let shift = self.shift;
        let range = task_positions(task, self.rows);
        let slice = &perm[range];
        if self.buckets <= 64 {
            let mut h0 = [0u32; 64];
            let mut h1 = [0u32; 64];
            let mut h2 = [0u32; 64];
            let mut h3 = [0u32; 64];
            let (quads, rest) = slice.as_chunks::<4>();
            for &[a, b, c, d] in quads {
                h0[(a >> shift) as usize] += 1;
                h1[(b >> shift) as usize] += 1;
                h2[(c >> shift) as usize] += 1;
                h3[(d >> shift) as usize] += 1;
            }
            for &row in rest {
                h0[(row >> shift) as usize] += 1;
            }
            let mut i = 0;
            while i + 8 <= self.buckets {
                let s = Simd::<u32, 8>::from_slice(&h0[i..i + 8])
                    + Simd::<u32, 8>::from_slice(&h1[i..i + 8])
                    + Simd::<u32, 8>::from_slice(&h2[i..i + 8])
                    + Simd::<u32, 8>::from_slice(&h3[i..i + 8]);
                hist[i..i + 8].copy_from_slice(&s.to_array());
                i += 8;
            }
            while i < self.buckets {
                hist[i] = h0[i] + h1[i] + h2[i] + h3[i];
                i += 1;
            }
            return Ok(());
        }
        let mut h0 = [0u32; 256];
        let mut h1 = [0u32; 256];
        let (pairs, rest) = slice.as_chunks::<2>();
        for &[a, b] in pairs {
            h0[(a >> shift) as usize] += 1;
            h1[(b >> shift) as usize] += 1;
        }
        for &row in rest {
            h0[(row >> shift) as usize] += 1;
        }
        let mut i = 0;
        while i + 8 <= self.buckets {
            let s = Simd::<u32, 8>::from_slice(&h0[i..i + 8])
                + Simd::<u32, 8>::from_slice(&h1[i..i + 8]);
            hist[i..i + 8].copy_from_slice(&s.to_array());
            i += 8;
        }
        while i < self.buckets {
            hist[i] = h0[i] + h1[i];
            i += 1;
        }
        Ok(())
    }

    /// Converts per-task bucket counts into disjoint per-task write offsets using 8-bucket SIMD
    /// prefix sums.
    ///
    /// # Safety
    /// All [`RadixScatter::count_task`] calls have completed and no other thread accesses `offsets`.
    unsafe fn prefix_sum(&mut self, tier: Tier) -> KernelResult<()> {
        // SAFETY: caller ensures exclusive access between rounds.
        let offsets = unsafe { self.offsets.write(0..self.tasks * self.buckets) }?;
        let cursor = dispatch(
            tier,
            RadixPrefixSumTask {
                offsets,
                bucket_starts: &mut self.bucket_starts,
                buckets: self.buckets,
                tasks: self.tasks,
            },
        );
        self.bucket_starts[self.buckets] = cursor;
        Ok(())
    }

    /// Buckets the current result column for task `task` (and records destination row indices
    /// during column 0).
    ///
    /// # Safety
    /// All evaluations (or prior column scatters) finished; no other call runs `task`.
    unsafe fn bucket_task(&self, perm: &[u32], task: usize) -> KernelResult<()> {
        let col = *self
            .columns
            .get(self.col_index)
            .ok_or_else(|| KernelError::invalid("radix bucket column out of bounds"))?;
        let base = task * self.buckets;
        // SAFETY: `prefix_sum` finished and `offsets` is read-only during `RadixBucket`.
        let all_offsets = unsafe { self.offsets.read() };
        let src_offsets = all_offsets
            .get(base..base + self.buckets)
            .ok_or_else(|| KernelError::invalid("radix bucket task out of bounds"))?;
        let mut local = [0u32; 256];
        local[..self.buckets].copy_from_slice(src_offsets);
        let shift = self.shift;
        let range = task_positions(task, self.rows);
        let perm_slice = perm
            .get(range.clone())
            .ok_or_else(|| KernelError::invalid("radix bucket permutation out of bounds"))?;
        let is_writing_idx = self.col_index == 0;
        let val_base = self.bucket_val.address() as *mut u8;
        with_width!(col.width, V => {
            let val_ptr = val_base as *mut V;
            for (pos, &row) in range.zip(perm_slice) {
                let b = (row >> shift) as usize;
                let dst = local[b] as usize;
                local[b] = (dst + 1) as u32;
                // SAFETY: per-task bucket ranges are strictly disjoint across tasks and within
                // `0..self.rows`; `col.cells` holds staged output at `pos`.
                unsafe {
                    if is_writing_idx {
                        self.bucket_idx.put(dst, row);
                    }
                    let val = col.cells.read::<V>(pos);
                    val_ptr.add(dst).write_unaligned(val);
                }
            }
        });
        Ok(())
    }

    /// Scatters bucket `bucket` of the current result column into its final L2-resident slice.
    ///
    /// # Safety
    /// All [`RadixScatter::bucket_task`] calls for `col_index` finished; no other call runs
    /// `bucket`.
    unsafe fn scatter_bucket(&self, bucket: usize) -> KernelResult<()> {
        let col = *self
            .columns
            .get(self.col_index)
            .ok_or_else(|| KernelError::invalid("radix scatter column out of bounds"))?;
        let start = *self
            .bucket_starts
            .get(bucket)
            .ok_or_else(|| KernelError::invalid("radix scatter bucket start out of bounds"))?
            as usize;
        let end = *self
            .bucket_starts
            .get(bucket + 1)
            .ok_or_else(|| KernelError::invalid("radix scatter bucket end out of bounds"))?
            as usize;
        if start == end {
            return Ok(());
        }
        // SAFETY: `bucket_idx` and `bucket_val` are read-only during `RadixScatter`.
        let idxs = unsafe { self.bucket_idx.read() }
            .get(start..end)
            .ok_or_else(|| KernelError::invalid("radix scatter bucket range out of bounds"))?;
        let val_base = self.bucket_val.address() as *const u8;
        with_width!(col.width, V => {
            let val_ptr = (val_base as *const V).wrapping_add(start);
            for (k, &row) in idxs.iter().enumerate() {
                // SAFETY: every `row` in `bucket` satisfies `(row >> shift) == bucket`, so
                // target ranges are strictly disjoint across parallel buckets.
                unsafe {
                    let val = val_ptr.add(k).read_unaligned();
                    col.cells.write::<V>(row as usize, val);
                }
            }
        });
        Ok(())
    }
}

/// 8-bucket SIMD prefix sum over per-task radix histograms.
struct RadixPrefixSumTask<'a> {
    offsets: &'a mut [u32],
    bucket_starts: &'a mut [u32],
    buckets: usize,
    tasks: usize,
}

impl SimdTask for RadixPrefixSumTask<'_> {
    type Output = u32;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> u32 {
        let Self { offsets, bucket_starts, buckets, tasks } = self;
        let mut cursor = 0u32;
        let mut b = 0usize;
        while b + 8 <= buckets {
            let mut total = Simd::<u32, 8>::splat(0);
            for t in 0..tasks {
                total += Simd::<u32, 8>::from_slice(&offsets[t * buckets + b..t * buckets + b + 8]);
            }
            let mut base = (after(total, 0) - total) + Simd::splat(cursor);
            cursor += total.reduce_sum();
            bucket_starts[b..b + 8].copy_from_slice(&base.to_array());
            for t in 0..tasks {
                let slice = &mut offsets[t * buckets + b..t * buckets + b + 8];
                let cnt = Simd::<u32, 8>::from_slice(slice);
                slice.copy_from_slice(&base.to_array());
                base += cnt;
            }
            b += 8;
        }
        while b < buckets {
            bucket_starts[b] = cursor;
            for t in 0..tasks {
                let slot = &mut offsets[t * buckets + b];
                let count = *slot;
                *slot = cursor;
                cursor += count;
            }
            b += 1;
        }
        cursor
    }
}

#[cfg(test)]
pub(crate) fn radix_prefix_sum_with_tier(
    tier: Tier,
    offsets: &mut [u32],
    bucket_starts: &mut [u32],
    buckets: usize,
    tasks: usize,
) -> u32 {
    dispatch(
        tier,
        RadixPrefixSumTask { offsets, bucket_starts, buckets, tasks },
    )
}

/// The rows of a group that is small in any window: a round has one task for them, but for the
/// sort. Splitting that for 30,000 or 60,000 rows gains nothing on 4 threads, as the rounds
/// cost what it saves, while 130,000 rows take 2.8 ms in place of 4.0.
const FEWEST_SMALL: usize = TASK;
/// The rows of a group that is small in some window: a query that is cancelled waits for no
/// more.
const MOST_SMALL: usize = 16 * TASK;
/// Minimum groups per worker to keep uniform multi-group work well-balanced without forcing
/// normal hash buckets into expensive multi-round `Numbering::link` paths as `W` grows.
const SMALL_PER_THREAD: usize = 2;

/// The rows up to which one thread takes a group of a window of `rows` rows, split across
/// `groups` groups and `workers` threads, through all of its rounds. It numbers the partitions
/// once, and waits for no other thread between two rounds.
///
/// When `groups >= SMALL_PER_THREAD * workers`, hash partitioning already provides full
/// cross-group parallelism, so the threshold stays at least `2 * (rows / groups)` (clamped to
/// `[FEWEST_SMALL, MOST_SMALL]`). This prevents higher `workers` from inverting the threshold and
/// forcing uniform hash buckets through multi-round `Numbering::link`, while genuine heavy-hitter
/// skew (`> 2x` average) and unpartitioned (`groups == 1`) windows still split across workers.
pub(super) fn small_rows(rows: usize, workers: usize, groups: usize) -> usize {
    if workers <= 1 {
        return MOST_SMALL;
    }
    let per_worker = rows / (SMALL_PER_THREAD * workers);
    let balanced = if groups >= SMALL_PER_THREAD * workers {
        (rows / groups).saturating_mul(2)
    } else {
        0
    };
    per_worker.max(balanced).clamp(FEWEST_SMALL, MOST_SMALL)
}

/// How an order of a window is obtained for a group.
pub(super) enum OrderPlan {
    /// Already in order (presorted or empty keys, with rising tokens).
    Identity,
    /// Shares the permutation of its strictly longer host order (`T213(c)`).
    Shared {
        /// Slot in host's `Sorted::alike` holding exact peers for this guest order, if any.
        peer_slot: Option<usize>,
    },
    /// Full reverse of input order (`delivered_keys == -keys.len()`), tie-preserving (`T213(a)`).
    Reverse { is_exact: bool },
    /// Leading `prefix_len` keys delivered (`+n` or `-n`), sort only equal-prefix runs (`T213(b)`).
    Prefix {
        prefix_len: usize,
        is_reverse: bool,
        is_exact: bool,
        fast_suffix: Option<FastSuffix>,
        suffix: Sorting,
    },
    /// Full sort via [`Sorted`].
    Sort(Sorting),
}

/// What a thread needs for its calls.
pub(super) struct WindowWorker {
    /// Which of the threads it is.
    pub id: usize,
    /// The keys that a sort takes.
    pub keys: RowBatch,
    numberer: Option<Numberer>,
    /// The partitions of the last small group, whose memory the next one takes.
    numbering: Option<Numbering>,
    /// By order: the sort of the last small group, likewise.
    sorts: AcVec<Option<Sorted>>,
    /// Scratch buffers for sorting suffix runs (`T213(b)`).
    prefix: PrefixScratch,
}

// SAFETY: the pointers of the batch and the sorts lead to memory of their own.
unsafe impl Send for WindowWorker {}

impl WindowWorker {
    pub fn new(id: usize, spec: &WindowSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut sorts = AcVec::with_capacity_in(spec.orders.len(), allocator.clone())?;
        for _ in 0..spec.orders.len() {
            sorts.push(None)?;
        }
        Ok(Self {
            id,
            keys: RowBatch::new(allocator),
            numberer: None,
            numbering: None,
            sorts,
            prefix: PrefixScratch::new(allocator),
        })
    }

    fn numberer(&mut self, context: Context) -> KernelResult<&mut Numberer> {
        if self.numberer.is_none() {
            self.numberer = Some(new_numberer(context, self.sorts.allocator())?);
        }
        self.numberer.as_mut().ok_or_else(no_keys)
    }
}

/// The rounds of a group. The calls of one round may overlap.
#[derive(Copy, Clone, PartialEq, Eq)]
enum Round {
    Begin,
    /// Number the partition of each row.
    Number,
    /// `Numbering::link` ran in a parallel round; ready to launch `Place`.
    Linked,
    /// Bring the rows of each partition together.
    Place,
    /// Before the first round of an order.
    Start,
    Sort,
    /// Mark exact sort-key tie/prefix run boundaries (`T213(a)` / `T213(b)`).
    MarkPrefix,
    /// Reverse runs or sort small/medium suffix runs in parallel (`T213(a)` / `T213(b)`).
    Reorder,
    /// Sort a giant equal-prefix run in parallel across all workers (`T213(b)`).
    LargeSort,
    Mark,
    Prepare,
    Evaluate,
    /// Go on with partitions that one thread takes from their first row to their last.
    GoOn,
    /// Count destination radix buckets for `Order::Narrow` staged outputs.
    RadixCount,
    /// Partition staged result column into L2-sized radix buckets.
    RadixBucket,
    /// Scatter each radix bucket into its final L2-resident output slice.
    RadixScatter,
}

/// The functions over an order, each with the index of its call.
type Functions = AcVec<(usize, Box<dyn Function>)>;

/// The row permutation of an order while the order and any shared guests execute.
enum OrderPerm {
    Sorted(Sorted),
    Narrow(Shared<u32>, usize),
    Wide(Shared<u64>, usize),
}

impl OrderPerm {
    fn order(&self) -> Order<'_> {
        match self {
            Self::Sorted(sort) => sort.order(),
            // SAFETY: the permutation was written for `0..*len` before publication.
            Self::Narrow(rows, len) => Order::Narrow(unsafe { rows.first(*len) }),
            // SAFETY: as above.
            Self::Wide(rows, len) => Order::Wide(unsafe { rows.first(*len) }),
        }
    }

    fn sorted(&self) -> Option<&Sorted> {
        match self {
            Self::Sorted(sort) => Some(sort),
            _ => None,
        }
    }

    fn sorted_mut(&mut self) -> Option<&mut Sorted> {
        match self {
            Self::Sorted(sort) => Some(sort),
            _ => None,
        }
    }
}

impl From<PermOut> for OrderPerm {
    fn from(perm: PermOut) -> Self {
        match perm {
            PermOut::Narrow(buf, len) => Self::Narrow(buf, len),
            PermOut::Wide(buf, len) => Self::Wide(buf, len),
        }
    }
}

pub(super) struct Group {
    sources: Sources,
    /// The memory of rows that are not in columns.
    _buffers: AcVec<RowBuffer>,
    round: Round,
    /// `None` without a PARTITION BY.
    numbering: Option<Numbering>,
    /// Where partitions start, which is the same in all orders.
    partitions: Option<Marks>,
    /// Position in [`WindowSpec::order_runs`].
    run_index: usize,
    /// Current order index (`spec.order_runs[run_index]`).
    order: usize,
    /// Active permutation of the current host order (and its shared guests), or `None` when the
    /// base order (`Order::Same` or `numbering.placed()`) is already in order.
    perm: Option<OrderPerm>,
    /// Exact sort-key borders for `T213(a)` / `T213(b)`.
    prefix_borders: Option<Marks>,
    /// Output permutation buffer while `Round::Reorder` / `Round::LargeSort` are filling it.
    perm_out: Option<PermOut>,
    /// Giant equal-prefix runs (`> LARGE_RUN`) deferred to parallel multi-worker sort.
    large_runs: Mutex<AcVec<LargeRun>>,
    /// Active parallel sort for the current giant run.
    large_sort: Option<LargeRunSort>,
    peers: Option<Marks>,
    functions: Functions,
    /// By function: the calls of a [`Round::GoOn`] up to and with its own.
    rests: AcVec<usize>,
    /// Those of earlier orders whose results or errors point into memory of theirs.
    kept: AcVec<Functions>,
    /// Active radix scatter state when results of `self.order` are staged sequentially.
    radix: Option<RadixScatter>,
    pub failed: FailedCells,
}

// SAFETY: the pointers lead to memory that the operator keeps as long as the group.
unsafe impl Send for Group {}
// SAFETY: as above.
unsafe impl Sync for Group {}

/// What the calls for all groups have in common.
#[derive(Copy, Clone)]
pub(super) struct Context<'a> {
    pub spec: &'a WindowSpec,
    pub storage: Storage<'a>,
    /// Whether the tokens of the rows of a group rise, in each buffer of a driver.
    pub is_rising: bool,
    /// By field: the address of its symbol dictionary, or 0.
    pub symbols: &'a [u64],
    /// By order: how its permutation is obtained.
    pub plans: &'a [OrderPlan],
    /// The arguments that failed, see [`Rows::failed`].
    pub failed: &'a FailedCells,
    pub tier: Tier,
}

impl Context<'_> {
    /// Whether any order reads rows grouped by partition in input order (`numbering.placed()`).
    fn has_placed(&self) -> bool {
        self.plans.iter().any(|plan| {
            matches!(
                plan,
                OrderPlan::Identity | OrderPlan::Reverse { .. } | OrderPlan::Prefix { .. }
            )
        })
    }
}

impl Group {
    pub fn new(sources: Sources, buffers: AcVec<RowBuffer>, allocator: &QdbAllocator) -> Self {
        Self {
            sources,
            _buffers: buffers,
            round: Round::Begin,
            numbering: None,
            partitions: None,
            run_index: 0,
            order: 0,
            perm: None,
            prefix_borders: None,
            perm_out: None,
            large_runs: Mutex::new(AcVec::new_in(allocator.clone())),
            large_sort: None,
            peers: None,
            functions: AcVec::new_in(allocator.clone()),
            rests: AcVec::new_in(allocator.clone()),
            kept: AcVec::new_in(allocator.clone()),
            radix: None,
            failed: FailedCells::new(allocator),
        }
    }

    /// Creates a group whose partitions are already grouped contiguously in a columnar `Table`
    /// (`Order::Same`), skipping numbering and placement rounds.
    pub fn with_partitions(sources: Sources, partitions: Marks, allocator: &QdbAllocator) -> Self {
        let mut group = Self::new(sources, AcVec::new_in(allocator.clone()), allocator);
        group.partitions = Some(partitions);
        group
    }

    pub fn len(&self) -> usize {
        self.sources.len()
    }

    /// Whether this group completed `Round::Number` and is ready to run `Numbering::link`.
    pub fn needs_link(&self) -> bool {
        matches!(self.round, Round::Number)
    }

    /// Runs `Numbering::link` using `worker`'s reusable [`Numberer`] so multiple large groups can
    /// link concurrently across worker threads.
    ///
    /// # Safety
    /// All `Round::Number` tasks for this group finished and no other thread accesses this group.
    pub unsafe fn link_with_worker(
        &mut self,
        context: Context,
        worker: &mut WindowWorker,
    ) -> KernelResult<()> {
        let numbering = self.numbering.as_mut().ok_or_else(no_keys)?;
        let partitions = if numbering.calls() > 1 {
            let numberer = worker.numberer(context)?;
            // SAFETY: forwarded to the caller.
            unsafe { numbering.link_with(Some(numberer)) }
        } else {
            // SAFETY: forwarded to the caller.
            unsafe { numbering.link_with(None) }
        };
        self.partitions = Some(partitions?);
        self.round = Round::Linked;
        Ok(())
    }

    /// Total bulk bytes held by this partition group's row buffers.
    pub fn allocated_bytes(&self) -> usize {
        self._buffers.iter().map(RowBuffer::allocated_bytes).sum()
    }

    /// Releases all row buffers and retained function state held by this group.
    pub fn free(&mut self) {
        let allocator = self.allocator().clone();
        self._buffers = AcVec::new_in(allocator.clone());
        self.sources = Sources::new(0, &allocator);
        self.numbering = None;
        self.partitions = None;
        self.perm = None;
        self.prefix_borders = None;
        self.perm_out = None;
        self.radix = None;
        *self
            .large_runs
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner) = AcVec::new_in(allocator.clone());
        self.large_sort = None;
        self.peers = None;
        self.functions = AcVec::new_in(allocator.clone());
        self.rests = AcVec::new_in(allocator.clone());
        self.kept = AcVec::new_in(allocator.clone());
        self.failed = FailedCells::new(&allocator);
    }

    fn allocator(&self) -> &QdbAllocator {
        self.functions.allocator()
    }

    /// The input-ordered rows grouped by partition (if partitioned), before any ORDER BY reorder.
    ///
    /// # Safety
    /// If partitioned, `numbering.place()` has finished.
    unsafe fn base_order(&self) -> Order<'_> {
        match &self.numbering {
            // SAFETY: forwarded to the caller.
            Some(numbering) => Order::Wide(unsafe { numbering.placed() }),
            None => Order::Same(self.sources.len()),
        }
    }

    /// The rows in the order whose rounds are running.
    ///
    /// # Safety
    /// They are placed or sorted.
    unsafe fn rows<'a>(&'a self, context: Context<'a>) -> KernelResult<Rows<'a>> {
        let order = match &self.perm {
            Some(perm) => perm.order(),
            // SAFETY: forwarded to the caller.
            None => unsafe { self.base_order() },
        };
        let partitions = self.partitions.as_ref();
        Ok(Rows {
            order,
            partitions: partitions.ok_or_else(|| KernelError::invalid("no partitions"))?,
            peers: self.peers.as_ref(),
            times: context
                .spec
                .times(|field| context.storage.cells(context.spec, field))?,
            is_time_descending: context.spec.is_time_descending(self.order),
            range: context.spec.range_column(self.order, |field| {
                context.storage.cells(context.spec, field)
            })?,
            failed: Some(context.failed).filter(|failed| !failed.is_empty()),
            is_output_staged: self.radix.is_some(),
        })
    }

    /// Ends a round, and returns the calls of the next one for `workers` threads, or 0 once
    /// the group is done. `worker` is the only one of a small group.
    ///
    /// # Safety
    /// The rows are written, and their texts readable.
    pub unsafe fn advance(
        &mut self,
        context: Context,
        workers: usize,
        mut worker: Option<&mut WindowWorker>,
    ) -> KernelResult<usize> {
        let (spec, tasks) = (context.spec, tasks_of(self.sources.len()));
        loop {
            match self.round {
                Round::Begin if tasks == 0 => return Ok(0),
                Round::Begin if self.partitions.is_some() => self.round = Round::Start,
                Round::Begin if self.sources.len() == 1 => {
                    let first = std::iter::once(0);
                    self.partitions = Some(Marks::of(1, first, self.allocator())?);
                    self.round = Round::Start;
                }
                Round::Begin if !spec.sorted_keys.is_empty() => self.round = Round::Start,
                Round::Begin if spec.keys.is_none() => {
                    let first = std::iter::once(0);
                    self.partitions = Some(Marks::of(self.sources.len(), first, self.allocator())?);
                    self.round = Round::Start;
                }
                Round::Begin => {
                    if let Some(token) = spec.token().filter(|_| context.is_rising) {
                        let token = spec.layout.field(token)?.offset;
                        // SAFETY: the rows are written.
                        unsafe { self.sources.merge(token) }?;
                    }
                    let own = worker.as_mut().and_then(|worker| worker.numbering.take());
                    let mut numbering = own.map_or_else(|| Numbering::new(self.allocator()), Ok)?;
                    let calls = if worker.is_some() {
                        1
                    } else {
                        let min_calls = self.sources.len().div_ceil(MOST_SMALL).max(1);
                        workers.max(min_calls).min(tasks).max(1)
                    };
                    numbering.begin(self.sources.len(), calls, context.has_placed())?;
                    self.numbering = Some(numbering);
                    self.round = Round::Number;
                    return Ok(calls);
                }
                Round::Number => {
                    let allocator = self.functions.allocator();
                    let numbering = self.numbering.as_mut().ok_or_else(no_keys)?;
                    // SAFETY: forwarded to the caller.
                    let partitions = unsafe { numbering.link(|| new_numberer(context, allocator)) };
                    self.partitions = Some(partitions?);
                    self.round = Round::Place;
                    return Ok(numbering.calls());
                }
                Round::Linked => {
                    let numbering = self.numbering.as_ref().ok_or_else(no_keys)?;
                    self.round = Round::Place;
                    return Ok(numbering.calls());
                }
                Round::Place => self.round = Round::Start,
                Round::Start => {
                    if self.run_index == spec.order_runs.len() {
                        if let (Some(worker), Some(own)) = (worker.as_mut(), self.numbering.take())
                        {
                            worker.numbering = Some(own);
                        }
                        self.numbering = None;
                        self.partitions = None;
                        self.sources = Sources::new(0, self.allocator());
                        self.rests = AcVec::new_in(self.allocator().clone());
                        *self
                            .large_runs
                            .get_mut()
                            .unwrap_or_else(PoisonError::into_inner) =
                            AcVec::new_in(self.allocator().clone());
                        return Ok(0);
                    }
                    self.order = spec.order_runs[self.run_index];
                    if self.sources.len() == 1 {
                        if matches!(context.storage, Storage::Rows) && self.perm.is_none() {
                            if let Some(addr) = self.sources.first_row() {
                                let buf = Shared::<u64>::new(1, self.allocator())?;
                                // SAFETY: `buf` has room for 1 element and no other thread reads it.
                                unsafe { buf.put(0, addr) };
                                self.perm = Some(OrderPerm::Wide(buf, 1));
                            }
                        }
                        if spec.has_peers(self.order) {
                            self.peers = Some(Marks::of(1, std::iter::once(0), self.allocator())?);
                        }
                        self.round = Round::Mark;
                        continue;
                    }
                    match &context.plans[self.order] {
                        OrderPlan::Identity => {
                            self.perm = None;
                            self.round = Round::Mark;
                            if self.begin_peers(spec)? {
                                return Ok(tasks);
                            }
                        }
                        OrderPlan::Shared { .. } => {
                            // `self.perm` already holds the host order's permutation.
                            self.round = Round::Mark;
                            if self.begin_peers(spec)? {
                                return Ok(tasks);
                            }
                        }
                        OrderPlan::Reverse { .. } | OrderPlan::Prefix { .. } => {
                            self.perm = None;
                            self.prefix_borders =
                                Some(Marks::new(self.sources.len(), self.allocator())?);
                            self.round = Round::MarkPrefix;
                            return Ok(tasks);
                        }
                        OrderPlan::Sort(sorting) => {
                            let own = worker
                                .as_mut()
                                .and_then(|worker| worker.sorts[self.order].take());
                            let new = || Sorted::new(sorting, workers, self.allocator());
                            let mut sort = own.map_or_else(new, Ok)?;
                            sort.begin(sorting, self.sources.len())?;
                            self.perm = Some(OrderPerm::Sorted(sort));
                            self.round = Round::Sort;
                            return Ok(tasks);
                        }
                    }
                }
                Round::Sort => {
                    let sort = self.perm.as_mut().and_then(OrderPerm::sorted_mut);
                    let sorting = match &context.plans[self.order] {
                        OrderPlan::Sort(sorting) => Some(sorting),
                        _ => None,
                    };
                    let calls = sort
                        .zip(sorting)
                        .map_or(Ok(0), |(sort, sorting)| sort.advance(sorting, workers))?;
                    if calls > 0 {
                        return Ok(calls);
                    }
                    self.round = Round::Mark;
                    let finds_partitions = !spec.sorted_keys.is_empty();
                    if finds_partitions {
                        self.partitions = Some(Marks::new(self.sources.len(), self.allocator())?);
                    }
                    if self.begin_peers(spec)? || finds_partitions {
                        return Ok(tasks);
                    }
                }
                Round::MarkPrefix => {
                    let borders = self
                        .prefix_borders
                        .as_mut()
                        .ok_or_else(|| KernelError::invalid("no prefix borders"))?;
                    borders.link();
                    let all_unique = borders.count_before(self.sources.len()) == self.sources.len();
                    match &context.plans[self.order] {
                        OrderPlan::Prefix { is_reverse: false, .. } if all_unique => {
                            // Every prefix key is unique and already in ascending order.
                            self.perm = None;
                            self.round = Round::Mark;
                            if self.begin_peers(spec)? {
                                return Ok(tasks);
                            }
                        }
                        OrderPlan::Reverse { .. } | OrderPlan::Prefix { .. } => {
                            let is_narrow =
                                self.numbering.is_none() && self.sources.len() <= u32::MAX as usize;
                            self.perm_out = Some(PermOut::new(
                                is_narrow,
                                self.sources.len(),
                                self.allocator(),
                            )?);
                            self.large_runs
                                .get_mut()
                                .unwrap_or_else(PoisonError::into_inner)
                                .clear();
                            self.round = Round::Reorder;
                            return Ok(tasks);
                        }
                        _ => return Err(KernelError::invalid("unexpected MarkPrefix round")),
                    }
                }
                Round::Reorder => {
                    if let Some(run) = self.pop_large_run() {
                        let OrderPlan::Prefix { suffix, .. } = &context.plans[self.order] else {
                            return Err(KernelError::invalid("large run without prefix plan"));
                        };
                        let ls = LargeRunSort::new(run, suffix, workers, self.allocator())?;
                        let calls = ls.push_tasks();
                        self.large_sort = Some(ls);
                        self.round = Round::LargeSort;
                        return Ok(calls);
                    }
                    self.perm = self.perm_out.take().map(OrderPerm::from);
                    self.round = Round::Mark;
                    if self.begin_peers(spec)? {
                        return Ok(tasks);
                    }
                }
                Round::LargeSort => {
                    let OrderPlan::Prefix { suffix, .. } = &context.plans[self.order] else {
                        return Err(KernelError::invalid("LargeSort without prefix plan"));
                    };
                    let calls = self
                        .large_sort
                        .as_mut()
                        .map_or(Ok(0), |ls| ls.advance(suffix, workers))?;
                    if calls > 0 {
                        return Ok(calls);
                    }
                    if let Some(run) = self.pop_large_run() {
                        let ls = LargeRunSort::new(run, suffix, workers, self.allocator())?;
                        let calls = ls.push_tasks();
                        self.large_sort = Some(ls);
                        return Ok(calls);
                    }
                    self.large_sort = None;
                    self.perm = self.perm_out.take().map(OrderPerm::from);
                    self.round = Round::Mark;
                    if self.begin_peers(spec)? {
                        return Ok(tasks);
                    }
                }
                Round::Mark => {
                    self.peers.iter_mut().for_each(Marks::link);
                    if !spec.sorted_keys.is_empty()
                        && matches!(context.plans[self.order], OrderPlan::Sort(_))
                    {
                        self.partitions.iter_mut().for_each(Marks::link);
                    }
                    self.radix = RadixScatter::try_new(
                        spec,
                        self.order,
                        context.storage,
                        self.perm.as_ref(),
                        self.allocator(),
                    )?;
                    // SAFETY: forwarded to the caller. The rows are in the order.
                    unsafe { self.create(context, workers) }?;
                    self.round = Round::Prepare;
                    if self
                        .functions
                        .iter()
                        .any(|(_, function)| function.is_prepared())
                    {
                        return Ok(tasks);
                    }
                }
                Round::Prepare => {
                    let none = AcVec::new_in(self.allocator().clone());
                    let mut functions = std::mem::replace(&mut self.functions, none);
                    // SAFETY: the rows are in the order.
                    let rows = unsafe { self.rows(context) }?;
                    for (_, function) in functions
                        .iter_mut()
                        .filter(|(_, function)| function.is_prepared())
                    {
                        function.link(&rows)?;
                    }
                    self.functions = functions;
                    self.round = Round::Evaluate;
                    return Ok(tasks);
                }
                Round::Evaluate | Round::GoOn => {
                    self.round = Round::GoOn;
                    self.rests.clear();
                    let mut calls = 0;
                    for (_, function) in self.functions.iter_mut() {
                        calls += function.rest()?;
                        self.rests.push(calls)?;
                    }
                    if calls > 0 {
                        return Ok(calls);
                    }
                    if self.radix.is_some() {
                        self.round = Round::RadixCount;
                        return Ok(tasks);
                    }
                    self.finish_order(spec, &mut worker)?;
                }
                Round::RadixCount => {
                    let radix = self
                        .radix
                        .as_mut()
                        .ok_or_else(|| KernelError::invalid("missing radix scatter"))?;
                    // SAFETY: all `RadixCount` tasks finished before `advance`.
                    unsafe { radix.prefix_sum(context.tier) }?;
                    radix.col_index = 0;
                    self.round = Round::RadixBucket;
                    return Ok(radix.tasks);
                }
                Round::RadixBucket => {
                    let buckets = self
                        .radix
                        .as_ref()
                        .ok_or_else(|| KernelError::invalid("missing radix scatter"))?
                        .buckets;
                    self.round = Round::RadixScatter;
                    return Ok(buckets);
                }
                Round::RadixScatter => {
                    let next_tasks = {
                        let radix = self
                            .radix
                            .as_mut()
                            .ok_or_else(|| KernelError::invalid("missing radix scatter"))?;
                        radix.col_index += 1;
                        (radix.col_index < radix.columns.len()).then_some(radix.tasks)
                    };
                    if let Some(next_tasks) = next_tasks {
                        self.round = Round::RadixBucket;
                        return Ok(next_tasks);
                    }
                    self.radix = None;
                    self.finish_order(spec, &mut worker)?;
                }
            }
        }
    }

    fn finish_order(
        &mut self,
        spec: &WindowSpec,
        worker: &mut Option<&mut WindowWorker>,
    ) -> KernelResult<()> {
        self.end_order(spec)?;
        let host = spec.orders[self.order].shared_with.unwrap_or(self.order);
        let next_shares_host = spec
            .order_runs
            .get(self.run_index + 1)
            .is_some_and(|&next| spec.orders[next].shared_with == Some(host));
        self.peers = None;
        if !next_shares_host {
            if let (Some(worker), Some(OrderPerm::Sorted(sort))) =
                (worker.as_mut(), self.perm.take())
            {
                worker.sorts[host] = Some(sort);
            }
            self.perm = None;
            self.prefix_borders = None;
        }
        self.run_index += 1;
        self.round = Round::Start;
        Ok(())
    }

    fn pop_large_run(&mut self) -> Option<LargeRun> {
        let runs = self
            .large_runs
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        let len = runs.len();
        if len == 0 {
            return None;
        }
        let run = runs[len - 1];
        runs.truncate(len - 1);
        Some(run)
    }

    /// Makes room for the marks of peers, and returns whether a call over the order asks for
    /// them.
    fn begin_peers(&mut self, spec: &WindowSpec) -> KernelResult<bool> {
        let has_peers = spec.has_peers(self.order);
        let new = || Marks::new(self.sources.len(), self.allocator());
        self.peers = has_peers.then(new).transpose()?;
        Ok(has_peers)
    }

    /// # Safety
    /// The rows are in the order, and their texts readable.
    unsafe fn create(&mut self, context: Context, workers: usize) -> KernelResult<()> {
        let Context { spec, storage, .. } = context;
        let mut functions = AcVec::new_in(self.allocator().clone());
        // SAFETY: forwarded to the caller.
        let rows = unsafe { self.rows(context) }?;
        let mut handled = AcVec::new_in(self.allocator().clone());
        handled.resize(spec.calls.len(), false)?;
        let mut shared_members = AcVec::new_in(self.allocator().clone());
        for index in 0..spec.calls.len() {
            if spec.calls[index].order != self.order || handled[index] {
                continue;
            }
            let call = spec.call(index);
            let results = storage.cells(spec, spec.field_of_result(index))?;
            if let Some(state) = spec.states().nth(index).filter(|_| spec.is_total) {
                let total = create_total(call, context.tier, self.allocator())?;
                // SAFETY: the rows are entries, which have a state for each call.
                let merged = unsafe { MergedStates::new(total, state, results, self.allocator()) };
                functions.push((index, Box::new(merged) as Box<dyn Function>))?;
                continue;
            }
            if let Some(op) = DoubleOp::from_call(&call) {
                let arg_col = spec.calls[index].args[0];
                shared_members.clear();
                shared_members.push(SharedMember { op, results })?;
                for other in index + 1..spec.calls.len() {
                    if spec.calls[other].order != self.order || handled[other] {
                        continue;
                    }
                    let other_call = spec.call(other);
                    if other_call.frame != call.frame
                        || spec.calls[other].args.first() != Some(&arg_col)
                    {
                        continue;
                    }
                    if let Some(other_op) = DoubleOp::from_call(&other_call) {
                        let other_res = storage.cells(spec, spec.field_of_result(other))?;
                        shared_members.push(SharedMember { op: other_op, results: other_res })?;
                    }
                }
                if shared_members.len() >= 2 {
                    handled[index] = true;
                    for other in index + 1..spec.calls.len() {
                        if spec.calls[other].order != self.order || handled[other] {
                            continue;
                        }
                        let other_call = spec.call(other);
                        if other_call.frame == call.frame
                            && spec.calls[other].args.first() == Some(&arg_col)
                            && DoubleOp::from_call(&other_call).is_some()
                        {
                            handled[other] = true;
                        }
                    }
                    let arg_cells = storage.cells(spec, spec.field_of_kept(arg_col as usize)?)?;
                    // SAFETY: the rows have readable DOUBLE values and writable result cells.
                    let shared = unsafe {
                        SharedSlidingDoubles::new(
                            call.frame,
                            arg_cells,
                            &shared_members,
                            &rows,
                            context.tier,
                            self.allocator(),
                        )
                    }?;
                    functions.push((index, Box::new(shared) as Box<dyn Function>))?;
                    continue;
                }
            }
            let arg_count = spec.calls[index].args.len();
            let mut stack_args = [Cells::NONE; 4];
            let mut heap_args;
            let arguments: &[Cells] = if arg_count <= stack_args.len() {
                for (dst, argument) in stack_args
                    .iter_mut()
                    .zip(spec.arguments(index, |field| storage.cells(spec, field)))
                {
                    *dst = argument?;
                }
                &stack_args[..arg_count]
            } else {
                heap_args = AcVec::with_capacity_in(arg_count, self.allocator().clone())?;
                for argument in spec.arguments(index, |field| storage.cells(spec, field)) {
                    heap_args.push(argument?)?;
                }
                &heap_args
            };
            // SAFETY: the rows have a field for each argument and for the result.
            let function = unsafe {
                create_for_workers(
                    call,
                    arguments,
                    results,
                    &rows,
                    context.tier,
                    workers,
                    self.allocator(),
                )
            }?;
            functions.push((index, function))?;
        }
        self.functions = functions;
        Ok(())
    }

    /// Takes what the functions over an order leave.
    fn end_order(&mut self, spec: &WindowSpec) -> KernelResult<()> {
        let mut is_kept = false;
        for (index, function) in self.functions.iter_mut() {
            let field = spec.field_of_result(*index);
            is_kept |= spec.layout.field(field)?.ty.is_variable();
            if let Some(failures) = function.failures() {
                is_kept |= failures.move_to(field as u32, &mut self.failed)?;
            }
        }
        let none = AcVec::new_in(self.allocator().clone());
        let functions = std::mem::replace(&mut self.functions, none);
        if is_kept {
            self.kept.push(functions)?;
        }
        Ok(())
    }

    /// Runs call `at` of a round.
    ///
    /// # Safety
    /// No other call has the worker, the driver of the sort or the number of this one. The
    /// rest as for [`Group::advance`].
    pub unsafe fn run(
        &self,
        context: Context,
        driver: usize,
        worker: &mut WindowWorker,
        at: usize,
    ) -> KernelResult<()> {
        let numbering = || self.numbering.as_ref().ok_or_else(no_keys);
        match self.round {
            Round::Begin | Round::Linked | Round::Start => {
                Err(KernelError::invalid("a call outside of a round"))
            }
            Round::Number => {
                let numberer = worker.numberer(context)?;
                // SAFETY: forwarded to the caller, in all calls.
                unsafe { numbering()?.number(numberer, &self.sources, at) }
            }
            Round::Place => {
                let numbering = numbering()?;
                if context.has_placed() {
                    unsafe { numbering.place(&self.sources, at) }?;
                }
                unsafe { numbering.translate(at, context.tier) }
            }
            Round::Sort => {
                let sort = self.perm.as_ref().and_then(OrderPerm::sorted);
                let sorting = match &context.plans[self.order] {
                    OrderPlan::Sort(sorting) => Some(sorting),
                    _ => None,
                };
                let (sort, sorting) = sort
                    .zip(sorting)
                    .ok_or_else(|| KernelError::invalid("no sort"))?;
                let Context { spec, storage, .. } = context;
                let numbers = self.numbering.as_ref();
                let numbers = numbers.map_or(&[][..], |own| unsafe { own.numbers() });
                let unsorted = Unsorted { spec, storage, sources: &self.sources, numbers };
                unsafe { sort.run(sorting, unsorted, driver, &mut worker.keys, at) }
            }
            Round::MarkPrefix => {
                let Context { spec, storage, symbols, tier, .. } = context;
                let count = match &context.plans[self.order] {
                    OrderPlan::Reverse { .. } => spec.orders[self.order].keys.len(),
                    OrderPlan::Prefix { prefix_len, .. } => *prefix_len,
                    _ => return Err(KernelError::invalid("no prefix plan")),
                };
                let partitions = self
                    .partitions
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("no partitions"))?;
                let borders = self
                    .prefix_borders
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("no prefix borders"))?;
                let mut keys = AcVec::with_capacity_in(count, self.allocator().clone())?;
                for key in unsafe {
                    spec.sort_keys(self.order, count, symbols, |f| storage.cells(spec, f))
                } {
                    keys.push(key?)?;
                }
                let base_order = unsafe { self.base_order() };
                unsafe { mark_sort_borders(tier, base_order, partitions, &keys, borders, at) }
            }
            Round::Reorder => {
                let partitions = self
                    .partitions
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("no partitions"))?;
                let borders = self
                    .prefix_borders
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("no prefix borders"))?;
                let perm_out = self
                    .perm_out
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("no output permutation"))?;
                let base_order = unsafe { self.base_order() };
                match &context.plans[self.order] {
                    OrderPlan::Reverse { .. } => unsafe {
                        reverse_runs_task(base_order, partitions, borders, perm_out, at)
                    },
                    OrderPlan::Prefix { is_reverse, fast_suffix, suffix, .. } => {
                        if *is_reverse
                            && borders.count_before(self.sources.len()) == self.sources.len()
                        {
                            unsafe {
                                reverse_runs_task(base_order, partitions, borders, perm_out, at)
                            }
                        } else {
                            unsafe {
                                reorder_prefix_task(
                                    context.spec,
                                    context.storage,
                                    self.order,
                                    base_order,
                                    partitions,
                                    borders,
                                    *is_reverse,
                                    *fast_suffix,
                                    suffix,
                                    perm_out,
                                    &self.large_runs,
                                    &mut worker.prefix,
                                    &mut worker.keys,
                                    at,
                                )
                            }
                        }
                    }
                    _ => Err(KernelError::invalid("unexpected Reorder round")),
                }
            }
            Round::LargeSort => {
                let OrderPlan::Prefix { suffix, .. } = &context.plans[self.order] else {
                    return Err(KernelError::invalid("no suffix plan for LargeSort"));
                };
                let ls = self
                    .large_sort
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("no active LargeRunSort"))?;
                let perm_out = self
                    .perm_out
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("no output permutation"))?;
                let base_order = unsafe { self.base_order() };
                unsafe {
                    ls.run(
                        context.spec,
                        context.storage,
                        base_order,
                        suffix,
                        perm_out,
                        driver,
                        &mut worker.keys,
                        at,
                    )
                }
            }
            Round::Mark => unsafe { self.mark(context, at) },
            Round::Prepare => {
                let rows = unsafe { self.rows(context) }?;
                let mut functions = self.functions.iter().map(|(_, function)| function);
                functions.try_for_each(|function| match function.is_prepared() {
                    true => function.prepare(&rows, at),
                    false => Ok(()),
                })
            }
            Round::Evaluate => {
                let rows = unsafe { self.rows(context) }?;
                let functions = self.functions.iter().map(|(_, function)| function.as_ref());
                evaluate(functions, &rows, at, context.tier, self.allocator())
            }
            Round::GoOn => {
                let rows = unsafe { self.rows(context) }?;
                let index = self.rests.partition_point(|&end| end <= at);
                let before = index.checked_sub(1).map_or(0, |last| self.rests[last]);
                self.functions[index].1.go_on(&rows, at - before)
            }
            Round::RadixCount => {
                let radix = self
                    .radix
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("missing radix scatter"))?;
                let Some(Order::Narrow(perm)) = self.perm.as_ref().map(OrderPerm::order) else {
                    return Err(KernelError::invalid("radix scatter without narrow order"));
                };
                // SAFETY: tasks own disjoint offset slices.
                unsafe { radix.count_task(perm, at) }
            }
            Round::RadixBucket => {
                let radix = self
                    .radix
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("missing radix scatter"))?;
                let Some(Order::Narrow(perm)) = self.perm.as_ref().map(OrderPerm::order) else {
                    return Err(KernelError::invalid("radix scatter without narrow order"));
                };
                // SAFETY: tasks write disjoint bucket sub-ranges.
                unsafe { radix.bucket_task(perm, at) }
            }
            Round::RadixScatter => {
                let radix = self
                    .radix
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("missing radix scatter"))?;
                // SAFETY: buckets write strictly disjoint target slices.
                unsafe { radix.scatter_bucket(at) }
            }
        }
    }

    /// Marks where partitions, if the sort finds them, and groups of peers begin among the
    /// positions of `task`.
    ///
    /// The sort tells which rows have the ORDER BY in common with the row before them. Only the
    /// values tell the peers of a presorted input and those of floating point numbers.
    ///
    /// # Safety
    /// As for [`Group::run`].
    unsafe fn mark(&self, context: Context, task: usize) -> KernelResult<()> {
        // SAFETY: the rows are in the order.
        let Rows { order, partitions, peers, .. } = unsafe { self.rows(context) }?;
        let sorted = self.perm.as_ref().and_then(OrderPerm::sorted);
        let alike_parts = match &context.plans[self.order] {
            OrderPlan::Sort(_) => sorted.and_then(Sorted::partitions),
            _ => None,
        };
        if let Some(alike) = alike_parts {
            // SAFETY: nothing else has the task.
            unsafe { partitions.mark(task, |positions| !alike[positions.start / 64]) }?;
        }
        let Some(peers) = peers else {
            return Ok(());
        };
        match &context.plans[self.order] {
            OrderPlan::Sort(sorting) => {
                if let Some(alike) = sorting
                    .peer_slot(self.order)
                    .and_then(|slot| sorted.and_then(|s| s.alike(slot)))
                {
                    // SAFETY: nothing else has the task.
                    return unsafe { peers.mark(task, |positions| !alike[positions.start / 64]) };
                }
            }
            OrderPlan::Shared { peer_slot } => {
                if let Some(alike) = peer_slot.and_then(|slot| sorted.and_then(|s| s.alike(slot))) {
                    // SAFETY: nothing else has the task.
                    return unsafe { peers.mark(task, |positions| !alike[positions.start / 64]) };
                }
            }
            OrderPlan::Reverse { is_exact: true } => {
                if let Some(borders) = &self.prefix_borders {
                    // SAFETY: nothing else has the task, borders and partitions are linked.
                    return unsafe { mark_reversed_peers(partitions, borders, peers, task) };
                }
            }
            OrderPlan::Prefix { is_reverse: false, is_exact: true, .. } if self.perm.is_none() => {
                // Every prefix key is unique, so every row is its own peer.
                // SAFETY: nothing else has the task.
                return unsafe { peers.mark(task, |_| u64::MAX) };
            }
            _ => {}
        }
        let Context { spec, storage, .. } = context;
        let mut keys = AcVec::new_in(self.allocator().clone());
        for key in spec.peer_keys(self.order, |field| storage.cells(spec, field)) {
            keys.push(key?)?;
        }
        let mark = Loop(
            #[inline(always)]
            || {
                // SAFETY: nothing else has the task, and the caller says that the rows are
                // readable.
                unsafe {
                    peers.mark(
                        task,
                        #[inline(always)]
                        |positions| {
                            // the first row of all has no row before it
                            let skipped = (positions.start == 0) as usize;
                            let rows = positions.start + skipped..positions.end;
                            let word = positions.start / 64;
                            let mut marks = alike_parts
                                .map_or_else(|| partitions.word(word), |alike| !alike[word]);
                            for key in keys.iter().filter(|_| !rows.is_empty()) {
                                marks |= key.borders(order, rows.clone()) << skipped;
                            }
                            marks
                        },
                    )
                }
            },
        );
        dispatch(context.tier, mark)
    }
}

fn new_numberer(context: Context, allocator: &QdbAllocator) -> KernelResult<Numberer> {
    let keys = context.spec.keys.as_ref().ok_or_else(no_keys)?;
    Numberer::new(&keys.shape, context.tier, allocator)
}

#[cold]
fn no_keys() -> KernelError {
    KernelError::invalid("no PARTITION BY to number")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_rows_avoids_worker_inversion_while_splitting_skew_and_unpartitioned() {
        // Scale input relative to `FEWEST_SMALL`/`MOST_SMALL` (which shrink in `cfg(test)`).
        let avg_group = 4 * FEWEST_SMALL;
        let groups = 64usize;
        let rows = groups * avg_group;
        let expected_floor = (2 * avg_group).min(MOST_SMALL);

        // Single-worker always keeps MOST_SMALL to avoid multi-round Numbering::link overhead.
        assert_eq!(small_rows(rows, 1, 1), MOST_SMALL);
        assert_eq!(small_rows(rows, 1, groups), MOST_SMALL);

        // Multi-group (64 hash buckets): never inverts below 2 * avg as W grows up to 32.
        for workers in [4, 8, 12, 16, 32] {
            let threshold = small_rows(rows, workers, groups);
            assert!(
                threshold >= expected_floor,
                "workers={workers} inverted threshold={threshold} < {expected_floor}"
            );
            // A skewed heavy-hitter group (3x avg) still exceeds `small_rows` at high W.
            if workers >= 16 {
                assert!(
                    3 * avg_group > threshold,
                    "skewed group should exceed threshold={threshold} at W={workers}"
                );
            }
        }

        // Unpartitioned single group (groups == 1) splits across workers cleanly.
        assert!(small_rows(rows, 8, 1) < rows);
        let two_tasks = 2 * FEWEST_SMALL;
        assert_eq!(small_rows(two_tasks, 4, 1), FEWEST_SMALL);
        assert!(two_tasks > small_rows(two_tasks, 4, 1));

        // Edge cases: zero rows and zero groups never divide by zero.
        assert_eq!(small_rows(0, 8, 0), FEWEST_SMALL);
        assert_eq!(small_rows(0, 8, groups), FEWEST_SMALL);
    }
}
