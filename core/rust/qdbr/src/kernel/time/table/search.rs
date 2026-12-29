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

//! The search of one driver in a table: for each row of a left batch the last right row of
//! its key that is not after a time, or one such row for each of many times, those of the
//! offsets of a HORIZON JOIN.
//!
//! The search takes these targets from the last time to the first, and reads the table
//! backwards from the place of each. A right row ends the wait of all targets of its key that
//! wait there, so targets that lie close together share the rows that they read. When none
//! waits, the search jumps to the place of the next one, which a binary search in the times
//! finds: it never reads the rows of a gap. [`Track`] tells where a search may stop because an
//! earlier one read the rest.
//!
//! The rows of a table have no copy, and a frame may be gone when the search opens the next
//! one, so the driver copies the rows that it finds, each once ([`HeldRows`]).
//!
//! Without a key and a filter the last row before a place is the row next to it.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::key_columns::KeyPart;
use crate::kernel::key_map::NO_NUMBER;
use crate::kernel::lists::{copied, renew_all, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::simd::{dispatch, RowList, Simd, SimdTask, Tier, WORD};
use crate::kernel::sort::entry::Fixed;
use crate::kernel::sort::run::{sort_run, KeyOrder, Loop, Scratch};
use crate::kernel::time::clocks::{Clocks, NULL_TIME};
use crate::kernel::time::kept::{dense_fixed_src, KeptRows, NO_ROW};
use crate::kernel::time::lookup::RowCheck;
use crate::kernel::time::search::{
    count_all, count_all_in_place, count_through_tiered, is_ascending,
};
use crate::kernel::time::table::frames::{
    Frame, FrameRows, Passing, Place, SegmentSummary, Table, SHARED_SEG_ROWS,
};
use crate::kernel::time::table::held::HeldRows;
use crate::kernel::time::table::keys::{
    dense_i32_slice, dense_i64_slice, dense_symbol_slice, DirectFixedInfo, DirectSymbolInfo,
    RawSearchKey, SearchKeys, TableKeySpec, NULL_SYMBOL_CODE, READ_ROWS,
};
use crate::kernel::time::table::track::Track;
use crate::kernel::time::table::waiting::Waiting;
use crate::kernel::time::SIGN;
use alloc_checked::claim::Claim;
use std::hint::select_unpredictable;
use std::ops::Range;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{i64x8, u32x16, u32x8, u64x8, Mask};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::{mem, slice};

/// Monotonic per-driver ID source for detecting multi-driver searches on a shared [`Table`].
static NEXT_DRIVER_ID: AtomicU64 = AtomicU64::new(1);

/// Maximum right-rows-per-target ratio for the dense forward sweep.
const SWEEP_MAX_RATIO: usize = 16;

/// Maximum span (right rows) for the high-cardinality direct-symbol forward sweep.
const SWEEP_HIGH_CARD_MAX_SPAN: usize = if cfg!(test) { 1 << 14 } else { 1 << 19 };

/// Minimum targets in the open frame before triggering the high-cardinality forward sweep.
const SWEEP_HIGH_CARD_MIN_TARGETS: usize = 64;

/// Maximum keys learned into `KeyMap` during a general (non-direct) forward sweep.
const MAX_SWEEP_LEARN_KEYS: usize = if cfg!(test) { 512 } else { 1 << 21 };

/// Maximum keys learned into `DirectFixed` during a direct fixed-key forward sweep.
const MAX_DIRECT_FIXED_SWEEP_KEYS: usize = if cfg!(test) { 1 << 16 } else { 1 << 21 };

/// Maximum counting-sort bucket span for HORIZON JOIN place ordering.
const HORIZON_CSORT_MAX_RANGE: usize = if cfg!(test) { 1 << 14 } else { 1 << 19 };

/// Maximum counting-sort buckets per active HORIZON target.
const HORIZON_CSORT_MAX_RATIO: usize = 8;

/// Maximum symbol key count using the direct per-key deduplication table on non-direct sweeps.
const MAX_DIRECT_KEY_PLACE: usize = 16_384;

/// Maximum backward SIMD scan depth for sparse single-`SYMBOL` lookups with <= 4,096 symbols.
const SPARSE_SCAN_SMALL_KEYS: usize = 4_096;

/// Maximum backward SIMD scan depth for sparse single-`SYMBOL` lookups with > 4,096 symbols.
const SPARSE_SCAN_LARGE_KEYS: usize = 512;

/// The rows that a search reads at once after a jump. It doubles them up to [`READ_ROWS`]. With 10
/// keys and a left row per 100 right ones a left row takes 400 ns when it begins with 16 rows,
/// 255 ns with 64, 285 ns with 256 and 430 ns with a batch.
pub(super) const FIRST_BLOCK: usize = 64;

/// The rows before its first left row that a search reads before it learns, see [`Track`], unless
/// the one before it learned.
pub(super) const LEARN_AFTER: u64 = if cfg!(test) {
    100
} else {
    2 * READ_ROWS as u64
};

/// What makes a [`TableSpec`].
pub struct TableParts<'a> {
    /// The columns of a frame that the join returns, and their types.
    pub output: &'a [(u32, SqlType)],
    /// The column of the times in a frame, and its type.
    pub time: (u32, SqlType),
    pub keys: &'a [KeyPart],
    /// The columns of the keys in a left batch and in a frame.
    pub left_keys: &'a [u32],
    pub right_keys: &'a [u32],
    /// A BOOLEAN column of the left side without which a row has no match.
    pub check: Option<u32>,
    /// Whether the caller tells which right rows count, see [`Progress::Evaluate`].
    pub is_filtered: bool,
}

/// The search in a table as its plan knows it, which every execution shares.
pub struct TableSpec {
    output: AcVec<(u32, SqlType)>,
    time: (u32, SqlType),
    keys: TableKeySpec,
    /// The key columns of a frame.
    right_keys: AcVec<u32>,
    check: Option<u32>,
    is_filtered: bool,
}

impl TableSpec {
    pub fn new(parts: TableParts, allocator: &QdbAllocator) -> KernelResult<Self> {
        let count = parts.keys.len();
        if parts.left_keys.len() != count || parts.right_keys.len() != count {
            return Err(KernelError::invalid("a key without its column"));
        }
        Ok(Self {
            output: copied(parts.output, allocator)?,
            time: parts.time,
            keys: TableKeySpec::new(parts.keys, parts.left_keys, allocator)?,
            right_keys: copied(parts.right_keys, allocator)?,
            check: parts.check,
            is_filtered: parts.is_filtered,
        })
    }

    pub fn time_type(&self) -> SqlType {
        self.time.1
    }

    /// The key, for the [`SearchKeys`] of a driver.
    pub fn keys(&self) -> &TableKeySpec {
        &self.keys
    }

    fn is_keyed(&self) -> bool {
        !self.keys.parts().is_empty()
    }
}

/// The time of a target, and behind it its key and its row.
type TimeEntry = Fixed<1>;

/// Sentinel loser-tree key strictly greater than every possible active timestamp key.
const DONE_KEY: u128 = u128::MAX;

/// A single active monotone run in a HORIZON JOIN grid (either one offset lane across ascending
/// valid left rows, or one valid left row across ascending offsets).
#[derive(Copy, Clone, Default)]
struct RunSpan {
    /// Lane index (in lane mode) or compacted valid-row index (in row mode).
    run: u32,
    /// First index within the run whose target timestamp is `>= first_time`.
    start: u32,
    /// Minimum target timestamp in this run (`at start`).
    lo: i64,
    /// Maximum target timestamp in this run (`at end - 1`).
    hi: i64,
}

impl Claim for RunSpan {}

/// Reusable merge buffers inside [`HorizonScratch`], split from compacted valid-row buffers
/// so borrows remain disjoint.
struct MergeScratch {
    runs: AcVec<RunSpan>,
    suffix_min: AcVec<i64>,
    tree: AcVec<u32>,
    winners: AcVec<u32>,
    node_keys: AcVec<u128>,
    cursors: AcVec<u32>,
}

impl Renew for MergeScratch {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            runs,
            suffix_min,
            tree,
            winners,
            node_keys,
            cursors,
        } = self;
        renew_all(
            &mut [runs, suffix_min, tree, winners, node_keys, cursors],
            excess,
        );
    }
}

impl MergeScratch {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            runs: AcVec::new_in(allocator.clone()),
            suffix_min: AcVec::new_in(allocator.clone()),
            tree: AcVec::new_in(allocator.clone()),
            winners: AcVec::new_in(allocator.clone()),
            node_keys: AcVec::new_in(allocator.clone()),
            cursors: AcVec::new_in(allocator.clone()),
        }
    }
}

/// Deferred HORIZON JOIN group inputs and reusable counting-sort buffers.
///
/// Stores the compact `(V, K)` grid instead of materializing an `O(V * K log K)` loser-tree
/// merge upfront. When the open frame holds all active targets with a dense place span,
/// `TableSearch::try_horizon_csort` computes places offset-by-offset via `count_all`, orders
/// targets in `O(V * K + range)` with counting sort, and sweeps forward once.
struct PendingHorizon {
    is_active: bool,
    v_times: AcVec<i64>,
    v_keys: AcVec<u32>,
    /// Empty when every input left row is valid with no skipped leading NULLs.
    v_orig_rows: AcVec<u32>,
    offsets: AcVec<i64>,
    clocks: Clocks,
    base: usize,
    first_time: i64,
    next_first: i64,
    min_ts: i64,
    max_ts: i64,
    // Counting-sort scratch buffers (reused across groups).
    lane_times: AcVec<i64>,
    lane_u64: AcVec<u64>,
    lane_places: AcVec<u32>,
    lane_starts: AcVec<u32>,
    counts: AcVec<u32>,
    ord_pairs: AcVec<u64>,
    unresolved_pairs: AcVec<u64>,
}

impl Renew for PendingHorizon {
    fn renew(&mut self, excess: &mut Excess) {
        self.is_active = false;
        let Self {
            v_times,
            v_keys,
            v_orig_rows,
            offsets,
            lane_times,
            lane_u64,
            lane_places,
            lane_starts,
            counts,
            ord_pairs,
            unresolved_pairs,
            ..
        } = self;
        renew_all(
            &mut [
                v_times,
                v_keys,
                v_orig_rows,
                offsets,
                lane_times,
                lane_u64,
                lane_places,
                lane_starts,
                counts,
                ord_pairs,
                unresolved_pairs,
            ],
            excess,
        );
    }
}

impl PendingHorizon {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            is_active: false,
            v_times: AcVec::new_in(allocator.clone()),
            v_keys: AcVec::new_in(allocator.clone()),
            v_orig_rows: AcVec::new_in(allocator.clone()),
            offsets: AcVec::new_in(allocator.clone()),
            clocks: Clocks::SAME,
            base: 0,
            first_time: i64::MIN,
            next_first: i64::MIN,
            min_ts: i64::MIN,
            max_ts: i64::MIN,
            lane_times: AcVec::new_in(allocator.clone()),
            lane_u64: AcVec::new_in(allocator.clone()),
            lane_places: AcVec::new_in(allocator.clone()),
            lane_starts: AcVec::new_in(allocator.clone()),
            counts: AcVec::new_in(allocator.clone()),
            ord_pairs: AcVec::new_in(allocator.clone()),
            unresolved_pairs: AcVec::new_in(allocator.clone()),
        }
    }
}

/// Reusable scratch buffers for monotone HORIZON JOIN target generation and K-way merging.
/// Lazily boxed inside [`Targets`] so non-horizon callers pay zero heap allocations.
struct HorizonScratch {
    valid_times: AcVec<i64>,
    valid_keys: AcVec<u32>,
    valid_rows: AcVec<u32>,
    merge: MergeScratch,
    pending: PendingHorizon,
}

impl Renew for HorizonScratch {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            valid_times,
            valid_keys,
            valid_rows,
            merge,
            pending,
        } = self;
        renew_all(
            &mut [valid_times, valid_keys, valid_rows, merge, pending],
            excess,
        );
    }
}

impl HorizonScratch {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            valid_times: AcVec::new_in(allocator.clone()),
            valid_keys: AcVec::new_in(allocator.clone()),
            valid_rows: AcVec::new_in(allocator.clone()),
            merge: MergeScratch::new(allocator),
            pending: PendingHorizon::new(allocator),
        }
    }
}

/// Reusable state for the dense forward sweep on an open unfiltered frame.
///
/// Tracks `latest[key] = frame_row` (or [`NO_ROW`]) for every right row in `[origin, pos)` of
/// `frame`. Subsequent batches in the same frame resume at `pos` without re-reading earlier rows
/// or copying intermediate rows into [`HeldRows`]. On a forward transition to a later frame,
/// `TableSearch::flush_sweep_to_track` copies surviving `latest[key]` rows into [`HeldRows`] and
/// records them in [`Track`].
struct Sweep {
    /// Open frame number that `latest` refers to, or `None` when inactive.
    frame: Option<usize>,
    /// First row in `frame` from which `latest` has been populated (frame-local).
    origin: usize,
    /// One past the last row in `frame` folded into `latest` (frame-local).
    pos: usize,
    /// Timestamp of row `pos - 1` when `pos > origin`, else `i64::MIN`.
    last_time: i64,
    /// `latest[key]` holds the latest frame-local row in `[origin, pos)` for `key`, or [`NO_ROW`].
    /// Includes one trailing dummy sink slot so updates stay bounds-safe and branchless.
    latest: AcVec<u32>,
    /// Snapshot of `latest` at `r_next_first` for carrying HORIZON state across overlapping groups.
    snap_latest: AcVec<u32>,
    /// True when every right key in `[origin, pos)` was mapped (not capped/dropped).
    is_complete: bool,
    /// Direct-symbol metadata when `latest` is indexed directly by `DirectSymbol`.
    direct: Option<DirectSymbolInfo>,
    /// True when the active forward sweep stores latest rows inside [`DirectFixed`].
    uses_direct_fixed: bool,
    /// Next segment start row in `frame` eligible for shared publication on multi-driver tables.
    published_up_to: usize,
    /// Scratch: chunk of right-frame key numbers for the general `KeyMap` forward sweep.
    chunk_keys: AcVec<u32>,
    /// Scratch: target indices (or `(target, lo)` pairs) unresolved after the forward or sparse pass.
    unresolved: AcVec<u32>,
    /// Scratch: per-unresolved lowered bound (`lo` in frame) for sparse scan handoff.
    unresolved_lo: AcVec<u32>,
    /// Scratch: packed `(frame_row << 32) | out_row` pairs for deduplicated `HeldRows` copies.
    pairs: AcVec<u64>,
    /// Scratch: per-key `(frame_row << 32) | held_place` deduplication cache for `!can_direct_frame`.
    key_place: AcVec<u64>,
    /// Scratch: sparse scan matched frame rows (`NO_ROW` when missed or out of tolerance).
    sparse_matched: AcVec<u32>,
    /// Scratch: L1-resident bitset of wanted symbol codes for high-cardinality sparse backward scans.
    wanted_bits: AcVec<u64>,
    /// Scratch: symbol keys whose bits were set in `wanted_bits`, for O(targets) cleanup.
    bitset_keys: AcVec<u32>,
}

impl Renew for Sweep {
    fn renew(&mut self, excess: &mut Excess) {
        self.clear();
        let Self {
            latest,
            snap_latest,
            chunk_keys,
            unresolved,
            unresolved_lo,
            pairs,
            key_place,
            sparse_matched,
            wanted_bits,
            bitset_keys,
            ..
        } = self;
        renew_all(
            &mut [
                latest,
                snap_latest,
                chunk_keys,
                unresolved,
                unresolved_lo,
                pairs,
                key_place,
                sparse_matched,
                wanted_bits,
                bitset_keys,
            ],
            excess,
        );
    }
}

impl Sweep {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            frame: None,
            origin: 0,
            pos: 0,
            last_time: i64::MIN,
            latest: AcVec::new_in(allocator.clone()),
            snap_latest: AcVec::new_in(allocator.clone()),
            is_complete: false,
            direct: None,
            uses_direct_fixed: false,
            published_up_to: 0,
            chunk_keys: AcVec::new_in(allocator.clone()),
            unresolved: AcVec::new_in(allocator.clone()),
            unresolved_lo: AcVec::new_in(allocator.clone()),
            pairs: AcVec::new_in(allocator.clone()),
            key_place: AcVec::new_in(allocator.clone()),
            sparse_matched: AcVec::new_in(allocator.clone()),
            wanted_bits: AcVec::new_in(allocator.clone()),
            bitset_keys: AcVec::new_in(allocator.clone()),
        }
    }

    #[inline(always)]
    fn clear(&mut self) {
        self.frame = None;
        self.origin = 0;
        self.pos = 0;
        self.last_time = i64::MIN;
        self.is_complete = false;
        self.direct = None;
        self.uses_direct_fixed = false;
        self.published_up_to = 0;
    }

    /// Ensures `latest` has at least `key_count + 1` slots (the last slot is the dummy sink),
    /// clearing the previous dummy sink before growing so newly assigned keys never read stale data.
    #[inline(always)]
    fn ensure_latest_len(&mut self, key_count: usize) -> KernelResult<()> {
        let needed = key_count + 1;
        if self.latest.len() < needed {
            if let Some(last) = self.latest.last_mut() {
                *last = NO_ROW;
            }
            self.latest.resize(needed, NO_ROW)?;
        }
        Ok(())
    }
}

/// Evaluates `clocks.through(clocks.fine(time + offset))`, keeping [`NULL_TIME`] as `NULL_TIME`.
/// Caller guarantees non-NULL sums neither overflow `i64` nor wrap to `NULL_TIME`.
#[inline(always)]
fn eval_horizon_bound(time: i64, offset: i64, clocks: Clocks) -> i64 {
    if time == NULL_TIME {
        NULL_TIME
    } else if clocks.is_same() {
        time.wrapping_add(offset)
    } else {
        clocks.through(clocks.fine(time.wrapping_add(offset)))
    }
}

/// Packs `(time, run_idx)` into a monotone `u128` key strictly less than [`DONE_KEY`].
#[inline(always)]
fn loser_key(time: i64, run_idx: usize) -> u128 {
    (((time as u64 ^ SIGN) as u128) << 32) | (run_idx as u32 as u128)
}

/// Builds the initial loser tree over `size` leaves (`size` is a power of two >= 2) using
/// `node_keys[0..size]`, storing internal losers in `tree[1..size]` and returning the winning
/// leaf index.
fn init_loser_tree(size: usize, node_keys: &[u128], tree: &mut [u32], winners: &mut [u32]) -> u32 {
    debug_assert!(size >= 2 && size.is_power_of_two());
    let half = size / 2;
    for i in 0..half {
        let l = (2 * i) as u32;
        let r = l + 1;
        let p = half + i;
        if node_keys[l as usize] <= node_keys[r as usize] {
            winners[p] = l;
            tree[p] = r;
        } else {
            winners[p] = r;
            tree[p] = l;
        }
    }
    for p in (1..half).rev() {
        let l = winners[2 * p];
        let r = winners[2 * p + 1];
        if node_keys[l as usize] <= node_keys[r as usize] {
            winners[p] = l;
            tree[p] = r;
        } else {
            winners[p] = r;
            tree[p] = l;
        }
    }
    winners[1]
}

/// Replays leaf `winner` up the loser tree to the root after `node_keys[winner]` changed,
/// returning the new overall winner.
#[inline(always)]
fn replay_loser_tree(mut winner: u32, size: usize, node_keys: &[u128], tree: &mut [u32]) -> u32 {
    let mut win_key = node_keys[winner as usize];
    let mut node = (size + winner as usize) >> 1;
    while node > 0 {
        let challenger = tree[node];
        let chal_key = node_keys[challenger as usize];
        if chal_key < win_key {
            tree[node] = winner;
            winner = challenger;
            win_key = chal_key;
        }
        node >>= 1;
    }
    winner
}

/// What a search looks for: times of left rows with a key, in their order.
pub(super) struct Targets {
    /// Their places in the output, see [`TableSearch::found`].
    pub(super) rows: AcVec<u32>,
    pub(super) keys: AcVec<u32>,
    /// The last time of a match, and from `placed` on the *place*: how many right rows are not
    /// after that time.
    through: AcVec<i64>,
    /// With a TOLERANCE the time that a match is after.
    after: AcVec<i64>,
    /// The targets before this one have no place yet: they lie in lower frames.
    pub(super) placed: usize,
    /// The targets before this one do not wait yet.
    pub(super) left: usize,
    /// The latest time of a first lane: when the left rows rise, no later search looks for a
    /// time before it. The first targets, so many, are not after it.
    next_first: i64,
    first_lanes: usize,
    /// Whether the times of the last search rose from row to row.
    is_rising: bool,
    entries: AcVec<TimeEntry>,
    sort: Scratch<TimeEntry>,
    horizon: Option<Box<HorizonScratch, QdbAllocator>>,
}

/// [`Targets::begin`] and [`Targets::finish`] forget the rest.
impl Renew for Targets {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            rows, keys, through, after, entries, sort, horizon, ..
        } = self;
        renew_all(&mut [rows, keys, through, after, entries, sort], excess);
        if let Some(scratch) = horizon {
            scratch.renew(excess);
            if excess.takes(mem::size_of::<HorizonScratch>()) {
                *horizon = None;
            }
        }
    }
}

impl Targets {
    fn new(tier: Tier, allocator: &QdbAllocator) -> Self {
        Self {
            rows: AcVec::new_in(allocator.clone()),
            keys: AcVec::new_in(allocator.clone()),
            through: AcVec::new_in(allocator.clone()),
            after: AcVec::new_in(allocator.clone()),
            placed: 0,
            left: 0,
            next_first: i64::MIN,
            first_lanes: 0,
            is_rising: true,
            entries: AcVec::new_in(allocator.clone()),
            sort: Scratch::new(allocator.clone(), tier),
            horizon: None,
        }
    }

    /// Makes the rows with a key in `keys` that pass `check`, if there is one, the targets, whose
    /// bounds are there: `lanes` for each row, of which those before `first_time` have no match.
    /// The output has the first one at `base`.
    fn begin(
        &mut self,
        tier: Tier,
        keys: &[u32],
        lanes: usize,
        base: usize,
        check: Option<&[u8]>,
        first_time: i64,
    ) -> KernelResult<()> {
        self.rows.clear();
        self.keys.clear();
        if check.is_none() && dispatch(tier, AllCount { keys, through: &self.through, first_time })
        {
            return self.take_all(tier, keys, lanes, base);
        }
        self.rows.resize(self.through.len(), 0)?;
        self.keys.resize(self.through.len(), 0)?;
        self.next_first = i64::MIN;
        let mut count = 0;
        for (row, &key) in keys.iter().enumerate() {
            let is_in = key != NO_NUMBER && check.is_none_or(|check| check[row] != 0);
            if is_in {
                self.next_first = self.next_first.max(self.through[row * lanes]);
            }
            for at in row * lanes..(row + 1) * lanes {
                let time = self.through[at];
                (self.rows[count], self.keys[count]) = ((base + at) as u32, key);
                self.through[count] = time;
                count += (is_in && time >= first_time) as usize;
            }
        }
        self.rows.truncate(count);
        self.keys.truncate(count);
        self.through.truncate(count);
        Ok(())
    }

    /// [`Targets::begin`] when all bounds count, as they do in most searches.
    fn take_all(
        &mut self,
        tier: Tier,
        keys: &[u32],
        lanes: usize,
        base: usize,
    ) -> KernelResult<()> {
        let count = self.through.len();
        self.rows.resize(count, 0)?;
        dispatch(
            tier,
            FillIotaU32 { start: base as u32, out: &mut self.rows },
        );
        if lanes == 1 {
            self.keys.extend_from_slice(keys)?;
        } else {
            self.keys.reserve(count)?;
            for &key in keys {
                self.keys.extend_with(lanes, key)?;
            }
        }
        self.next_first = dispatch(tier, MaxI64Stride { values: &self.through, step: lanes });
        Ok(())
    }

    /// Ends the list of targets, which get the order of their times (and lower tolerance bounds
    /// ascending on equal upper bounds).
    fn finish(&mut self, tier: Tier, base: usize) -> KernelResult<()> {
        let count = self.rows.len();
        self.is_rising = is_ascending(tier, &self.through);
        if self.is_rising && !self.after.is_empty() {
            self.is_rising = (1..count).all(|i| {
                self.through[i - 1] < self.through[i]
                    || self.after[self.rows[i - 1] as usize - base]
                        <= self.after[self.rows[i] as usize - base]
            });
        }
        if !self.is_rising {
            self.sort(base)?;
        } else if !self.after.is_empty() {
            // a target is not behind its row
            for target in 0..count {
                self.after[target] = self.after[self.rows[target] as usize - base];
            }
        }
        self.after.truncate(count);
        (self.placed, self.left) = (count, count);
        let next_first = self.next_first;
        self.first_lanes = self.through.partition_point(|&time| time <= next_first);
        Ok(())
    }

    /// Puts the targets in the order of their times, breaking equal-time ties by `after` ascending
    /// when a tolerance is active.
    fn sort(&mut self, base: usize) -> KernelResult<()> {
        let targets = self
            .rows
            .iter()
            .zip(self.keys.iter())
            .zip(self.through.iter());
        let entry = |((&row, &key), &time): ((&u32, &u32), &i64)| TimeEntry {
            words: [time as u64 ^ SIGN],
            row: (key as u64) << 32 | row as u64,
        };
        self.entries.clear();
        self.entries.extend(targets.map(entry))?;
        sort_run(&mut self.entries, &mut self.sort, true, KeyOrder::Unknown);
        if !self.after.is_empty() {
            let mut start = 0;
            while start < self.entries.len() {
                let word = self.entries[start].words[0];
                let mut end = start + 1;
                while end < self.entries.len() && self.entries[end].words[0] == word {
                    end += 1;
                }
                if end - start > 1 {
                    let after = &self.after;
                    self.entries[start..end]
                        .sort_unstable_by_key(|entry| after[(entry.row as u32) as usize - base]);
                }
                start = end;
            }
        }
        let targets = self
            .rows
            .iter_mut()
            .zip(self.keys.iter_mut())
            .zip(self.through.iter_mut());
        for (entry, ((row, key), time)) in self.entries.iter_mut().zip(targets) {
            (*row, *key) = (entry.row as u32, (entry.row >> 32) as u32);
            *time = (entry.words[0] ^ SIGN) as i64;
            // from here on it has the other bound
            let after = self.after.get(*row as usize - base);
            entry.words[0] = after.map_or(0, |&after| after as u64);
        }
        for (after, entry) in self.after.iter_mut().zip(self.entries.iter()) {
            *after = entry.words[0] as i64;
        }
        Ok(())
    }

    /// Populates and orders HORIZON JOIN targets directly from `(times, offsets, clocks)` without
    /// materializing an unsorted row-major buffer or running an `O(G log G)` sort whenever the
    /// active left timestamps and offsets ascend.
    ///
    /// - Single-run and disjoint wide-span intervals emit directly in `O(G)` with zero merging.
    /// - Partially disjoint intervals partition into independent clusters and merge only
    ///   overlapping runs (specialized 2-way merge for 2 runs, loser tree for `C > 2`).
    /// - Exploits row/lane transpose symmetry (`min(V, K)` runs) when `V < K`.
    /// - Falls back cleanly to [`Targets::begin`] + [`Targets::finish`] (`sort_run`) when
    ///   timestamps are unsorted.
    #[allow(clippy::too_many_arguments)]
    fn begin_horizon(
        &mut self,
        tier: Tier,
        keys: &[u32],
        times: &[i64],
        offsets: &[i64],
        clocks: Clocks,
        base: usize,
        check: Option<&[u8]>,
        first_time: i64,
    ) -> KernelResult<()> {
        let lanes = offsets.len();
        self.after.clear();
        if times.is_empty() || lanes == 0 {
            self.rows.clear();
            self.keys.clear();
            self.through.clear();
            self.next_first = i64::MIN;
            (self.placed, self.left, self.first_lanes) = (0, 0, 0);
            self.is_rising = true;
            return Ok(());
        }

        let is_all_valid = check.is_none() && dispatch(tier, AllValidKeys { keys });
        let allocator = self.rows.allocator().clone();
        let scratch = match &mut self.horizon {
            Some(scratch) => scratch,
            none => none.insert(Box::try_new_in(
                HorizonScratch::new(&allocator),
                allocator.clone(),
            )?),
        };
        if !is_all_valid {
            scratch.valid_times.clear();
            scratch.valid_keys.clear();
            scratch.valid_rows.clear();
            for (row, (&key, &time)) in keys.iter().zip(times).enumerate() {
                if key != NO_NUMBER && check.is_none_or(|check| check[row] != 0) {
                    scratch.valid_times.push(time)?;
                    scratch.valid_keys.push(key)?;
                    scratch.valid_rows.push(row as u32)?;
                }
            }
            if scratch.valid_times.is_empty() {
                self.rows.clear();
                self.keys.clear();
                self.through.clear();
                self.next_first = i64::MIN;
                (self.placed, self.left, self.first_lanes) = (0, 0, 0);
                self.is_rising = true;
                return Ok(());
            }
        }

        let HorizonScratch { valid_times, valid_keys, valid_rows, merge, .. } = &mut **scratch;
        let v_times: &[i64] = if is_all_valid { times } else { valid_times };
        if !is_ascending(tier, offsets) || !is_ascending(tier, v_times) {
            // Safe fallback for unsorted left timestamps: fill row-major bounds and sort generically.
            let total_bounds = times.len() * lanes;
            self.through.resize(total_bounds, 0)?;
            let fill = #[inline(always)]
            || {
                for (values, &time) in self.through.chunks_mut(lanes).zip(times) {
                    if time == NULL_TIME {
                        values.fill(NULL_TIME);
                    } else if clocks.is_same() {
                        for (value, &offset) in values.iter_mut().zip(offsets) {
                            *value = time.wrapping_add(offset);
                        }
                    } else {
                        for (value, &offset) in values.iter_mut().zip(offsets) {
                            *value = clocks.through(clocks.fine(time.wrapping_add(offset)));
                        }
                    }
                }
            };
            dispatch(tier, Loop(fill));
            self.begin(tier, keys, lanes, base, check, first_time)?;
            return self.finish(tier, base);
        }

        let v = v_times.len();
        let v_keys: &[u32] = if is_all_valid { keys } else { valid_keys };
        let v_rows: Option<&[u32]> = if is_all_valid { None } else { Some(valid_rows) };
        self.next_first = eval_horizon_bound(v_times[v - 1], offsets[0], clocks);

        // Choose lane-oriented vs row-oriented monotone runs.
        let is_by_lanes = is_horizon_by_lanes(v_times, offsets, clocks);

        let result = if is_by_lanes {
            build_horizon_by_lanes(
                v_times,
                v_keys,
                v_rows,
                offsets,
                clocks,
                base,
                first_time,
                merge,
                &mut self.rows,
                &mut self.keys,
                &mut self.through,
            )
        } else {
            build_horizon_by_rows(
                v_times,
                v_keys,
                v_rows,
                offsets,
                clocks,
                base,
                first_time,
                merge,
                &mut self.rows,
                &mut self.keys,
                &mut self.through,
            )
        };
        if let Err(err) = result {
            self.rows.clear();
            self.keys.clear();
            self.through.clear();
            (self.placed, self.left, self.first_lanes) = (0, 0, 0);
            return Err(err);
        }

        let count = self.rows.len();
        debug_assert_eq!(self.keys.len(), count);
        debug_assert_eq!(self.through.len(), count);
        debug_assert!(is_ascending(tier, &self.through));
        self.is_rising = true;
        (self.placed, self.left) = (count, count);
        let next_first = self.next_first;
        self.first_lanes = self.through.partition_point(|&time| time <= next_first);
        Ok(())
    }

    /// The place of a target from `placed` on.
    #[inline(always)]
    pub(super) fn place(&self, target: usize) -> u64 {
        debug_assert!(target >= self.placed);
        self.through[target] as u64
    }

    /// Gives the targets that lie in a frame their places, given its times and the place of its
    /// first row. The cursor of the search is `near` rows behind that.
    fn place_in(&mut self, tier: Tier, times: &[i64], start: u64, near: usize) {
        let through = &mut self.through[..self.placed];
        let first_time = times.first().copied().unwrap_or(i64::MAX);
        if through.last().is_none_or(|&time| time < first_time) {
            return;
        }
        let first = through.partition_point(|&time| time < first_time);
        count_all_in_place(tier, times, start, near, &mut through[first..]);
        self.placed = first;
    }

    fn has_after(&self) -> bool {
        !self.after.is_empty()
    }

    /// Whether a right row with the time `time` is near enough to match. `HAS_AFTER`: see
    /// [`Targets::has_after`].
    #[inline(always)]
    fn is_near<const HAS_AFTER: bool>(&self, target: usize, time: i64) -> bool {
        !HAS_AFTER || time > self.after[target]
    }

    /// Lets the targets wait whose place is `place` or higher.
    #[inline(always)]
    fn wait_from(&mut self, place: u64, waiting: &mut Waiting) {
        let places = self.through[self.placed..self.left].iter();
        let count = places.rev().take_while(|&&own| own as u64 >= place).count();
        if count > 0 {
            let first = self.left - count;
            waiting.push(&self.keys[first..self.left], first);
            self.left = first;
        }
    }

    /// Gives the kept row `row`, whose time is `time`, to the targets of its key for which it is
    /// near enough, of which `last` came last.
    #[inline(always)]
    fn match_all<const HAS_AFTER: bool>(
        &self,
        waiting: &Waiting,
        last: u32,
        (row, time): (u32, i64),
        found: &mut [u32],
    ) {
        let mut next = Some(last);
        while let Some(target) = next {
            if self.is_near::<HAS_AFTER>(target as usize, time) {
                found[self.rows[target as usize] as usize] = row;
            }
            next = waiting.before(target);
        }
    }
}

/// Checks whether every key in `keys` is valid (`!= NO_NUMBER`) using explicit `u32x16` SIMD.
struct AllValidKeys<'a> {
    keys: &'a [u32],
}

#[inline(always)]
fn has_all_valid_keys_simd(keys: &[u32]) -> bool {
    let no_v = u32x16::splat(NO_NUMBER);
    let mut bad = Mask::<i32, 16>::splat(false);
    let (chunks, tail) = keys.as_chunks::<16>();
    for c in chunks {
        bad |= u32x16::from_array(*c).simd_eq(no_v);
    }
    !bad.any() && tail.iter().fold(true, |all, &k| all & (k != NO_NUMBER))
}

impl SimdTask for AllValidKeys<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        has_all_valid_keys_simd(self.keys)
    }
}

/// Checks whether every left row has a valid key and every bound is `>= first_time` using
/// explicit `u32x16` and `i64x8` SIMD masks.
struct AllCount<'a> {
    keys: &'a [u32],
    through: &'a [i64],
    first_time: i64,
}

impl SimdTask for AllCount<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        if !has_all_valid_keys_simd(self.keys) {
            return false;
        }
        let first_v = i64x8::splat(self.first_time);
        let mut early = Mask::<i64, 8>::splat(false);
        let (chunks, tail) = self.through.as_chunks::<8>();
        for c in chunks {
            early |= i64x8::from_array(*c).simd_lt(first_v);
        }
        !early.any()
            && tail
                .iter()
                .fold(true, |all, &t| all & (t >= self.first_time))
    }
}

/// Fills `out` with `start, start + 1, ...` using explicit `u32x16` SIMD stores.
struct FillIotaU32<'a> {
    start: u32,
    out: &'a mut [u32],
}

impl SimdTask for FillIotaU32<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let mut cur = u32x16::from_array([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15])
            + u32x16::splat(self.start);
        let step = u32x16::splat(16);
        let (chunks, tail) = self.out.as_chunks_mut::<16>();
        let base = self.start.wrapping_add((chunks.len() * 16) as u32);
        for dst in chunks {
            *dst = cur.to_array();
            cur += step;
        }
        for (i, dst) in tail.iter_mut().enumerate() {
            *dst = base.wrapping_add(i as u32);
        }
    }
}

/// Computes the maximum `i64` in `values` stepping by `step` (`>= 1`), using explicit `i64x8` SIMD
/// when `step == 1`.
struct MaxI64Stride<'a> {
    values: &'a [i64],
    step: usize,
}

impl SimdTask for MaxI64Stride<'_> {
    type Output = i64;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> i64 {
        if self.step == 1 {
            let mut acc = i64x8::splat(i64::MIN);
            let (chunks, tail) = self.values.as_chunks::<8>();
            for c in chunks {
                acc = acc.simd_max(i64x8::from_array(*c));
            }
            let mut latest = acc.reduce_max();
            for &time in tail {
                latest = latest.max(time);
            }
            latest
        } else {
            self.values
                .iter()
                .step_by(self.step)
                .fold(i64::MIN, |latest, &time| latest.max(time))
        }
    }
}

/// Scans `data` backward for the last occurrence of `needle`, probing 16 elements first for
/// short-distance hits and then striding backward 64 elements at a time with full-width SIMD.
#[inline(always)]
fn find_last_u32_simd(data: &[u32], needle: u32) -> Option<usize> {
    let len = data.len();
    let base = data.as_ptr();
    let needle_v = u32x16::splat(needle);
    let mut end = len;

    // Probe the final 16 elements first so low-cardinality hits (e.g., 10 keys) touch 1 cache line.
    if end >= 16 {
        end -= 16;
        // SAFETY: `end + 16 <= len`.
        let v = unsafe { base.add(end).cast::<u32x16>().read_unaligned() };
        let m = v.simd_eq(needle_v);
        if m.any() {
            let b = m.to_bitmask();
            return Some(end + (63 - b.leading_zeros() as usize));
        }
    }

    // 64-at-a-time backward stride: combine 4 masks before branching so misses do 1 horizontal check.
    while end >= 64 {
        end -= 64;
        // SAFETY: `end + 64 <= len`.
        let (m0, m1, m2, m3) = unsafe {
            let p = base.add(end);
            let v0 = p.cast::<u32x16>().read_unaligned();
            let v1 = p.add(16).cast::<u32x16>().read_unaligned();
            let v2 = p.add(32).cast::<u32x16>().read_unaligned();
            let v3 = p.add(48).cast::<u32x16>().read_unaligned();
            (
                v0.simd_eq(needle_v),
                v1.simd_eq(needle_v),
                v2.simd_eq(needle_v),
                v3.simd_eq(needle_v),
            )
        };
        if (m0 | m1 | m2 | m3).any() {
            let b3 = m3.to_bitmask();
            if b3 != 0 {
                return Some(end + 48 + (63 - b3.leading_zeros() as usize));
            }
            let b2 = m2.to_bitmask();
            if b2 != 0 {
                return Some(end + 32 + (63 - b2.leading_zeros() as usize));
            }
            let b1 = m1.to_bitmask();
            if b1 != 0 {
                return Some(end + 16 + (63 - b1.leading_zeros() as usize));
            }
            let b0 = m0.to_bitmask();
            if b0 != 0 {
                return Some(end + (63 - b0.leading_zeros() as usize));
            }
        }
    }

    while end >= 16 {
        end -= 16;
        // SAFETY: `end + 16 <= len`.
        let v = unsafe { base.add(end).cast::<u32x16>().read_unaligned() };
        let m = v.simd_eq(needle_v);
        if m.any() {
            let b = m.to_bitmask();
            return Some(end + (63 - b.leading_zeros() as usize));
        }
    }

    while end > 0 {
        end -= 1;
        // SAFETY: `end < len`.
        if unsafe { *base.add(end) } == needle {
            return Some(end);
        }
    }
    None
}

/// Scans a whole batch of sparse single-`SYMBOL` targets backward against `raw_right` inside a
/// single [`SimdTask`] dispatch so AVX2/AVX-512 codegen compiles straight-line across all targets.
struct SparseSymbolScan<'a, const HAS_AFTER: bool> {
    raw_right: &'a [u32],
    times: &'a [i64],
    frame_start: u64,
    info: DirectSymbolInfo,
    places: &'a [i64],
    keys: &'a [u32],
    after: &'a [i64],
    max_scan: usize,
    /// Output matched frame-local row, or [`NO_ROW`] if missed/proven-none.
    matched: &'a mut [u32],
    /// Output lowered frame-local `lo` bound for unresolved targets, or `u32::MAX` when resolved.
    unresolved_lo: &'a mut [u32],
}

impl<const HAS_AFTER: bool> SimdTask for SparseSymbolScan<'_, HAS_AFTER> {
    /// `(rows_scanned, unresolved_count)`.
    type Output = (u64, usize);

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> (u64, usize) {
        let frame_rows = self.raw_right.len();
        let mut scanned = 0u64;
        let mut unresolved = 0usize;
        for i in 0..self.places.len() {
            let place = self.places[i] as u64;
            let hi = (place.saturating_sub(self.frame_start) as usize).min(frame_rows);
            if hi == 0 {
                self.matched[i] = NO_ROW;
                if self.frame_start == 0 {
                    self.unresolved_lo[i] = u32::MAX;
                } else {
                    self.unresolved_lo[i] = 0;
                    unresolved += 1;
                }
                continue;
            }
            let mut lo = hi.saturating_sub(self.max_scan);
            let mut is_tolerance_bound = false;
            if HAS_AFTER {
                let after = self.after[i];
                if self.times[hi - 1] <= after {
                    self.matched[i] = NO_ROW;
                    self.unresolved_lo[i] = u32::MAX;
                    continue;
                }
                if self.times[lo] <= after {
                    lo += self.times[lo..hi].partition_point(|&t| t <= after);
                    is_tolerance_bound = true;
                }
            }
            let needle = self.info.key_to_raw(self.keys[i]);
            match find_last_u32_simd(&self.raw_right[lo..hi], needle) {
                Some(rel) => {
                    let row = lo + rel;
                    scanned += (hi - row) as u64;
                    self.matched[i] = row as u32;
                    self.unresolved_lo[i] = u32::MAX;
                }
                None => {
                    scanned += (hi - lo) as u64;
                    self.matched[i] = NO_ROW;
                    if is_tolerance_bound || (lo == 0 && self.frame_start == 0) {
                        self.unresolved_lo[i] = u32::MAX;
                    } else {
                        self.unresolved_lo[i] = lo as u32;
                        unresolved += 1;
                    }
                }
            }
        }
        (scanned, unresolved)
    }
}

/// Evaluates `lane_times[j] = v_times[j].wrapping_add(offset)` using explicit `i64x8` SIMD.
struct AddOffsetI64<'a> {
    src: &'a [i64],
    offset: i64,
    dst: &'a mut [i64],
}

impl SimdTask for AddOffsetI64<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let off = self.offset;
        let off_v = i64x8::splat(off);
        let (src_chunks, src_tail) = self.src.as_chunks::<8>();
        let (dst_chunks, dst_tail) = self.dst.as_chunks_mut::<8>();
        for (d, s) in dst_chunks.iter_mut().zip(src_chunks) {
            *d = (i64x8::from_array(*s) + off_v).to_array();
        }
        for (d, &s) in dst_tail.iter_mut().zip(src_tail) {
            *d = s.wrapping_add(off);
        }
    }
}

/// Computes `dst[i] = (src[i] - lo) as u32` using explicit `u64x8 -> u32x8` SIMD narrowing.
struct SubLoNarrowU32<'a> {
    src: &'a [u64],
    lo: u64,
    dst: &'a mut [u32],
}

impl SimdTask for SubLoNarrowU32<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let lo_v = u64x8::splat(self.lo);
        let (src_chunks, src_tail) = self.src.as_chunks::<8>();
        let (dst_chunks, dst_tail) = self.dst.as_chunks_mut::<8>();
        for (d, s) in dst_chunks.iter_mut().zip(src_chunks) {
            *d = (u64x8::from_array(*s) - lo_v).cast::<u32>().to_array();
        }
        for (d, &s) in dst_tail.iter_mut().zip(src_tail) {
            *d = (s - self.lo) as u32;
        }
    }
}

/// Chooses lane-oriented (`true`) vs row-oriented (`false`) monotone runs for HORIZON merge:
/// - Single lane or disjoint lanes (wide-span offsets) emit in `O(G)` by lanes.
/// - Single row or disjoint rows (sparse timestamps) emit in `O(G)` by rows.
/// - Otherwise picks the smaller run count `min(K, V)` so merge height is `log(min(K, V))`.
fn is_horizon_by_lanes(v_times: &[i64], offsets: &[i64], clocks: Clocks) -> bool {
    let v = v_times.len();
    let lanes = offsets.len();
    if lanes == 1 {
        return true;
    }
    if v == 1 {
        return false;
    }
    let is_lanes_disjoint = (0..lanes - 1).all(|lane| {
        eval_horizon_bound(v_times[v - 1], offsets[lane], clocks)
            <= eval_horizon_bound(v_times[0], offsets[lane + 1], clocks)
    });
    if is_lanes_disjoint {
        return true;
    }
    let is_rows_disjoint = (0..v - 1).all(|row| {
        eval_horizon_bound(v_times[row], offsets[lanes - 1], clocks)
            <= eval_horizon_bound(v_times[row + 1], offsets[0], clocks)
    });
    !is_rows_disjoint && lanes <= v
}

/// Emits ordered HORIZON JOIN targets by partitioning ascending offset lanes into disjoint
/// intervals and merging only overlapping clusters (`O(G)` when disjoint, `O(G log C)` per
/// overlapping cluster of `C` lanes).
#[allow(clippy::too_many_arguments)]
fn build_horizon_by_lanes(
    v_times: &[i64],
    v_keys: &[u32],
    v_rows: Option<&[u32]>,
    offsets: &[i64],
    clocks: Clocks,
    base: usize,
    first_time: i64,
    scratch: &mut MergeScratch,
    out_rows: &mut AcVec<u32>,
    out_keys: &mut AcVec<u32>,
    out_through: &mut AcVec<i64>,
) -> KernelResult<()> {
    let v = v_times.len();
    let lanes = offsets.len();
    scratch.runs.clear();
    let mut total = 0usize;
    let mut prev_start = v;
    for (lane, &offset) in offsets.iter().enumerate() {
        let hi = eval_horizon_bound(v_times[v - 1], offset, clocks);
        if hi < first_time {
            continue;
        }
        let start =
            if prev_start == 0 || eval_horizon_bound(v_times[0], offset, clocks) >= first_time {
                0
            } else {
                v_times[..prev_start]
                    .partition_point(|&time| eval_horizon_bound(time, offset, clocks) < first_time)
            };
        prev_start = start;
        let lo = eval_horizon_bound(v_times[start], offset, clocks);
        scratch
            .runs
            .push(RunSpan { run: lane as u32, start: start as u32, lo, hi })?;
        total += v - start;
    }
    if total == 0 {
        out_rows.clear();
        out_keys.clear();
        out_through.clear();
        return Ok(());
    }

    let run_count = scratch.runs.len();
    scratch.suffix_min.resize(run_count, i64::MAX)?;
    let mut cur_min = i64::MAX;
    for i in (0..run_count).rev() {
        cur_min = cur_min.min(scratch.runs[i].lo);
        scratch.suffix_min[i] = cur_min;
    }

    out_rows.resize(total, 0)?;
    out_keys.resize(total, 0)?;
    out_through.resize(total, 0)?;
    let rows_dst: &mut [u32] = out_rows;
    let keys_dst: &mut [u32] = out_keys;
    let through_dst: &mut [i64] = out_through;

    let mut out_at = 0usize;
    let mut gs = 0usize;
    while gs < run_count {
        let mut ge = gs + 1;
        while ge < run_count && scratch.runs[ge - 1].hi > scratch.suffix_min[ge] {
            ge += 1;
        }
        let cluster_len = ge - gs;
        match cluster_len {
            1 => {
                let span = scratch.runs[gs];
                let lane = span.run as usize;
                let start = span.start as usize;
                let len = v - start;
                let offset = offsets[lane];
                keys_dst[out_at..out_at + len].copy_from_slice(&v_keys[start..v]);
                if clocks.is_same() && v_times[start] != NULL_TIME {
                    for (dst, &time) in through_dst[out_at..out_at + len]
                        .iter_mut()
                        .zip(&v_times[start..v])
                    {
                        *dst = time.wrapping_add(offset);
                    }
                } else {
                    for (dst, &time) in through_dst[out_at..out_at + len]
                        .iter_mut()
                        .zip(&v_times[start..v])
                    {
                        *dst = eval_horizon_bound(time, offset, clocks);
                    }
                }
                if let Some(orig_rows) = v_rows {
                    for (dst, &row) in rows_dst[out_at..out_at + len]
                        .iter_mut()
                        .zip(&orig_rows[start..v])
                    {
                        *dst = (base + row as usize * lanes + lane) as u32;
                    }
                } else {
                    let mut row_idx = (base + start * lanes + lane) as u32;
                    let step = lanes as u32;
                    for dst in &mut rows_dst[out_at..out_at + len] {
                        *dst = row_idx;
                        row_idx += step;
                    }
                }
                out_at += len;
            }
            2 => {
                let a = scratch.runs[gs];
                let b = scratch.runs[gs + 1];
                let (lane_a, lane_b) = (a.run as usize, b.run as usize);
                let (off_a, off_b) = (offsets[lane_a], offsets[lane_b]);
                let (mut ia, mut ib) = (a.start as usize, b.start as usize);
                let (mut ta, mut tb) = (a.lo, b.lo);
                while ia < v && ib < v {
                    if ta <= tb {
                        let orig = v_rows.map_or(ia, |rows| rows[ia] as usize);
                        rows_dst[out_at] = (base + orig * lanes + lane_a) as u32;
                        keys_dst[out_at] = v_keys[ia];
                        through_dst[out_at] = ta;
                        out_at += 1;
                        ia += 1;
                        if ia < v {
                            ta = eval_horizon_bound(v_times[ia], off_a, clocks);
                        }
                    } else {
                        let orig = v_rows.map_or(ib, |rows| rows[ib] as usize);
                        rows_dst[out_at] = (base + orig * lanes + lane_b) as u32;
                        keys_dst[out_at] = v_keys[ib];
                        through_dst[out_at] = tb;
                        out_at += 1;
                        ib += 1;
                        if ib < v {
                            tb = eval_horizon_bound(v_times[ib], off_b, clocks);
                        }
                    }
                }
                while ia < v {
                    let orig = v_rows.map_or(ia, |rows| rows[ia] as usize);
                    rows_dst[out_at] = (base + orig * lanes + lane_a) as u32;
                    keys_dst[out_at] = v_keys[ia];
                    through_dst[out_at] = eval_horizon_bound(v_times[ia], off_a, clocks);
                    out_at += 1;
                    ia += 1;
                }
                while ib < v {
                    let orig = v_rows.map_or(ib, |rows| rows[ib] as usize);
                    rows_dst[out_at] = (base + orig * lanes + lane_b) as u32;
                    keys_dst[out_at] = v_keys[ib];
                    through_dst[out_at] = eval_horizon_bound(v_times[ib], off_b, clocks);
                    out_at += 1;
                    ib += 1;
                }
            }
            _ => {
                let size = cluster_len.next_power_of_two();
                scratch.tree.resize(size, 0)?;
                scratch.winners.resize(size, 0)?;
                scratch.node_keys.resize(size, DONE_KEY)?;
                scratch.cursors.resize(cluster_len, 0)?;
                let cluster = &scratch.runs[gs..ge];
                let mut cluster_total = 0usize;
                for (r, span) in cluster.iter().enumerate() {
                    scratch.cursors[r] = span.start;
                    scratch.node_keys[r] = loser_key(span.lo, r);
                    cluster_total += v - span.start as usize;
                }
                for key in &mut scratch.node_keys[cluster_len..size] {
                    *key = DONE_KEY;
                }
                let mut winner = init_loser_tree(
                    size,
                    &scratch.node_keys,
                    &mut scratch.tree,
                    &mut scratch.winners,
                );
                for _ in 0..cluster_total {
                    let r = winner as usize;
                    let pos = scratch.cursors[r] as usize;
                    let lane = cluster[r].run as usize;
                    let time = ((scratch.node_keys[r] >> 32) as u64 ^ SIGN) as i64;
                    let orig = v_rows.map_or(pos, |rows| rows[pos] as usize);
                    rows_dst[out_at] = (base + orig * lanes + lane) as u32;
                    keys_dst[out_at] = v_keys[pos];
                    through_dst[out_at] = time;
                    out_at += 1;
                    let next_pos = pos + 1;
                    scratch.cursors[r] = next_pos as u32;
                    scratch.node_keys[r] = if next_pos < v {
                        loser_key(
                            eval_horizon_bound(v_times[next_pos], offsets[lane], clocks),
                            r,
                        )
                    } else {
                        DONE_KEY
                    };
                    winner = replay_loser_tree(winner, size, &scratch.node_keys, &mut scratch.tree);
                }
            }
        }
        gs = ge;
    }
    debug_assert_eq!(out_at, total);
    Ok(())
}

/// Transpose dual of [`build_horizon_by_lanes`]: partitions ascending left rows into disjoint
/// intervals and merges only overlapping rows (`O(G)` when disjoint or single-row, `O(G log C)`
/// with `C <= V < K` when `V < K`).
#[allow(clippy::too_many_arguments)]
fn build_horizon_by_rows(
    v_times: &[i64],
    v_keys: &[u32],
    v_rows: Option<&[u32]>,
    offsets: &[i64],
    clocks: Clocks,
    base: usize,
    first_time: i64,
    scratch: &mut MergeScratch,
    out_rows: &mut AcVec<u32>,
    out_keys: &mut AcVec<u32>,
    out_through: &mut AcVec<i64>,
) -> KernelResult<()> {
    let lanes = offsets.len();
    let last_offset = offsets[lanes - 1];
    let first_offset = offsets[0];
    scratch.runs.clear();
    let mut total = 0usize;
    let mut prev_start = lanes;
    for (j, &time) in v_times.iter().enumerate() {
        let hi = eval_horizon_bound(time, last_offset, clocks);
        if hi < first_time {
            continue;
        }
        let start = if prev_start == 0
            || eval_horizon_bound(time, first_offset, clocks) >= first_time
        {
            0
        } else {
            offsets[..prev_start]
                .partition_point(|&offset| eval_horizon_bound(time, offset, clocks) < first_time)
        };
        prev_start = start;
        let lo = eval_horizon_bound(time, offsets[start], clocks);
        scratch
            .runs
            .push(RunSpan { run: j as u32, start: start as u32, lo, hi })?;
        total += lanes - start;
    }
    if total == 0 {
        out_rows.clear();
        out_keys.clear();
        out_through.clear();
        return Ok(());
    }

    let run_count = scratch.runs.len();
    scratch.suffix_min.resize(run_count, i64::MAX)?;
    let mut cur_min = i64::MAX;
    for i in (0..run_count).rev() {
        cur_min = cur_min.min(scratch.runs[i].lo);
        scratch.suffix_min[i] = cur_min;
    }

    out_rows.resize(total, 0)?;
    out_keys.resize(total, 0)?;
    out_through.resize(total, 0)?;
    let rows_dst: &mut [u32] = out_rows;
    let keys_dst: &mut [u32] = out_keys;
    let through_dst: &mut [i64] = out_through;

    let mut out_at = 0usize;
    let mut gs = 0usize;
    while gs < run_count {
        let mut ge = gs + 1;
        while ge < run_count && scratch.runs[ge - 1].hi > scratch.suffix_min[ge] {
            ge += 1;
        }
        let cluster_len = ge - gs;
        match cluster_len {
            1 => {
                let span = scratch.runs[gs];
                let j = span.run as usize;
                let start = span.start as usize;
                let len = lanes - start;
                let time = v_times[j];
                let key = v_keys[j];
                let orig = v_rows.map_or(j, |rows| rows[j] as usize);
                let row_base = (base + orig * lanes + start) as u32;
                keys_dst[out_at..out_at + len].fill(key);
                for (i, dst) in rows_dst[out_at..out_at + len].iter_mut().enumerate() {
                    *dst = row_base + i as u32;
                }
                if time == NULL_TIME {
                    through_dst[out_at..out_at + len].fill(NULL_TIME);
                } else if clocks.is_same() {
                    for (dst, &offset) in through_dst[out_at..out_at + len]
                        .iter_mut()
                        .zip(&offsets[start..lanes])
                    {
                        *dst = time.wrapping_add(offset);
                    }
                } else {
                    for (dst, &offset) in through_dst[out_at..out_at + len]
                        .iter_mut()
                        .zip(&offsets[start..lanes])
                    {
                        *dst = clocks.through(clocks.fine(time.wrapping_add(offset)));
                    }
                }
                out_at += len;
            }
            2 => {
                let a = scratch.runs[gs];
                let b = scratch.runs[gs + 1];
                let (ja, jb) = (a.run as usize, b.run as usize);
                let (time_a, time_b) = (v_times[ja], v_times[jb]);
                let (key_a, key_b) = (v_keys[ja], v_keys[jb]);
                let base_a = (base + v_rows.map_or(ja, |rows| rows[ja] as usize) * lanes) as u32;
                let base_b = (base + v_rows.map_or(jb, |rows| rows[jb] as usize) * lanes) as u32;
                let (mut ka, mut kb) = (a.start as usize, b.start as usize);
                let (mut ta, mut tb) = (a.lo, b.lo);
                while ka < lanes && kb < lanes {
                    if ta <= tb {
                        rows_dst[out_at] = base_a + ka as u32;
                        keys_dst[out_at] = key_a;
                        through_dst[out_at] = ta;
                        out_at += 1;
                        ka += 1;
                        if ka < lanes {
                            ta = eval_horizon_bound(time_a, offsets[ka], clocks);
                        }
                    } else {
                        rows_dst[out_at] = base_b + kb as u32;
                        keys_dst[out_at] = key_b;
                        through_dst[out_at] = tb;
                        out_at += 1;
                        kb += 1;
                        if kb < lanes {
                            tb = eval_horizon_bound(time_b, offsets[kb], clocks);
                        }
                    }
                }
                while ka < lanes {
                    rows_dst[out_at] = base_a + ka as u32;
                    keys_dst[out_at] = key_a;
                    through_dst[out_at] = eval_horizon_bound(time_a, offsets[ka], clocks);
                    out_at += 1;
                    ka += 1;
                }
                while kb < lanes {
                    rows_dst[out_at] = base_b + kb as u32;
                    keys_dst[out_at] = key_b;
                    through_dst[out_at] = eval_horizon_bound(time_b, offsets[kb], clocks);
                    out_at += 1;
                    kb += 1;
                }
            }
            _ => {
                let size = cluster_len.next_power_of_two();
                scratch.tree.resize(size, 0)?;
                scratch.winners.resize(size, 0)?;
                scratch.node_keys.resize(size, DONE_KEY)?;
                scratch.cursors.resize(cluster_len, 0)?;
                let cluster = &scratch.runs[gs..ge];
                let mut cluster_total = 0usize;
                for (r, span) in cluster.iter().enumerate() {
                    scratch.cursors[r] = span.start;
                    scratch.node_keys[r] = loser_key(span.lo, r);
                    cluster_total += lanes - span.start as usize;
                }
                for key in &mut scratch.node_keys[cluster_len..size] {
                    *key = DONE_KEY;
                }
                let mut winner = init_loser_tree(
                    size,
                    &scratch.node_keys,
                    &mut scratch.tree,
                    &mut scratch.winners,
                );
                for _ in 0..cluster_total {
                    let r = winner as usize;
                    let lane = scratch.cursors[r] as usize;
                    let j = cluster[r].run as usize;
                    let time = ((scratch.node_keys[r] >> 32) as u64 ^ SIGN) as i64;
                    let orig = v_rows.map_or(j, |rows| rows[j] as usize);
                    rows_dst[out_at] = (base + orig * lanes + lane) as u32;
                    keys_dst[out_at] = v_keys[j];
                    through_dst[out_at] = time;
                    out_at += 1;
                    let next_lane = lane + 1;
                    scratch.cursors[r] = next_lane as u32;
                    scratch.node_keys[r] = if next_lane < lanes {
                        loser_key(
                            eval_horizon_bound(v_times[j], offsets[next_lane], clocks),
                            r,
                        )
                    } else {
                        DONE_KEY
                    };
                    winner = replay_loser_tree(winner, size, &scratch.node_keys, &mut scratch.tree);
                }
            }
        }
        gs = ge;
    }
    debug_assert_eq!(out_at, total);
    Ok(())
}

/// The right rows that a search reads at once.
pub(super) struct Block {
    /// The first one, as a row of the frame.
    pub(super) first: usize,
    /// The numbers of their keys.
    pub(super) keys: AcVec<u32>,
    /// Those that may end a wait, or that the search learns, as rows of the frame, the last
    /// one first.
    pub(super) rows: AcVec<u32>,
    /// How many of `rows` the search is done with.
    done: usize,
}

/// Lists the rows of a block that count and pass the filter in `rows`. `keys` are the keys of the
/// block, whose first row is the row `first` of the frame, and `counts` tells for eight keys, given
/// the place of the first one among them, which of their rows count.
pub fn list_rows(
    tier: Tier,
    keys: &[u32],
    first: usize,
    passing: Passing,
    rows: &mut AcVec<u32>,
    counts: impl Fn(u32x8, usize) -> u64,
) -> KernelResult<()> {
    rows.clear();
    let list = RowList::behind(rows, keys.len())?;
    let count = dispatch(tier, ListRows { keys, first, passing, rows: list, counts });
    // SAFETY: the list holds the rows, behind none.
    unsafe { rows.set_len(count) };
    Ok(())
}

/// The loop of [`list_rows`], which lists the rows as they come, and returns their number.
struct ListRows<'a, F> {
    keys: &'a [u32],
    first: usize,
    passing: Passing<'a>,
    rows: RowList<'a>,
    counts: F,
}

impl<F: Fn(u32x8, usize) -> u64> SimdTask for ListRows<'_, F> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(mut self, simd: S) -> usize {
        for (at, keys) in self.keys.chunks(WORD).enumerate() {
            let start = at * WORD;
            let passing = self.passing.word(self.first + start);
            if passing == 0 {
                continue;
            }
            let mut word = 0;
            for (at, keys) in keys.chunks(8).enumerate() {
                let keys = u32x8::load_or(keys, u32x8::splat(NO_NUMBER));
                word |= (self.counts)(keys, start + 8 * at) << (8 * at);
            }
            self.rows.put(simd, word & passing, self.first + start);
        }
        self.rows.count()
    }
}

/// A match resolved from a shared [`Table`] segment summary waiting to have its payload row
/// materialized into [`HeldRows`] once all targets settle.
#[derive(Copy, Clone)]
struct PendingSegMatch {
    frame: u32,
    row: u32,
    target: u32,
}

impl Claim for PendingSegMatch {}

/// The state of one driver, but for the [`SearchKeys`], which it may share among several
/// searches: then a call of one of them gets the keys, and no other one runs before it ends.
pub struct TableSearch {
    spec: Arc<TableSpec, QdbAllocator>,
    driver_id: u64,
    tier: Tier,
    check: Option<Box<RowCheck, QdbAllocator>>,
    filter: Option<Box<RowCheck, QdbAllocator>>,
    track: Track,
    pub(super) held: HeldRows,
    pub(super) frame: Frame,
    /// The place of its first row.
    pub(super) frame_start: u64,
    wanted: usize,
    key_descs: AcVec<ColumnDesc>,
    pub(super) targets: Targets,
    pub(super) waiting: Waiting,
    /// The place that the search read the table back to, and a time that no row before it is
    /// after.
    cursor: u64,
    bound: i64,
    /// The place before which the driver knows the rows of all keys that wait.
    floor: u64,
    block_rows: usize,
    pub(super) block: Block,
    is_filtering: bool,
    /// The place before which the search learns, once it does.
    learns_before: Option<u64>,
    /// Whether the last search learned: its neighbour is likely to read as far.
    has_learned: bool,
    /// Not after a value of the filter that failed.
    may_learn: bool,
    /// The rows that the search read since all targets wait or waited, and those of the
    /// searches before it since the driver last forgot its keys.
    read_below: u64,
    read_back: u64,
    pub(super) found: AcVec<u32>,
    /// Reusable forward-sweep and sparse-scan state for unfiltered keyed searches.
    sweep: Sweep,
    /// True once the current search has already attempted or declined the forward/sparse fast paths.
    has_tried_fast: bool,
    /// True when `next_neighbours` or a fast path stored direct frame row indices in `found`.
    is_direct_frame: bool,
    /// True when `end` deferred copying `Use::Notes` so the caller can gather directly from `frame`.
    is_direct_taken: bool,
    /// True once any match of the current search came from `HeldRows` (prior batch or flushed frame).
    from_other_frame: bool,
    /// Deferred matches resolved from shared [`Table`] segments, materialized in grouped frame passes.
    pending_seg_matches: AcVec<PendingSegMatch>,
    /// True while resuming frame-by-frame materialization of `pending_seg_matches`.
    is_materializing_seg_matches: bool,
    /// Active unpublished segment `(frame, seg_idx, start_row, end_row)` being walked backward.
    backward_seg: Option<(usize, usize, usize, usize)>,
    failure: CellErrors,
    pub(super) rows_read: u64,
}

/// [`TableSearch::begin`] forgets the rest.
impl Renew for TableSearch {
    fn renew(&mut self, excess: &mut Excess) {
        self.forget();
        (self.block_rows, self.rows_read, self.has_learned) = (FIRST_BLOCK, 0, false);
        (
            self.has_tried_fast,
            self.is_direct_frame,
            self.is_direct_taken,
            self.from_other_frame,
            self.is_materializing_seg_matches,
        ) = (false, false, false, false, false);
        self.backward_seg = None;
        self.targets.is_rising = true;
        let Self { check, filter, track, held, frame, key_descs, .. } = self;
        renew_all(&mut [check, filter, track, held, frame, key_descs], excess);
        let Self {
            targets,
            waiting,
            block,
            found,
            sweep,
            pending_seg_matches,
            failure,
            ..
        } = self;
        let Block { keys, rows, .. } = block;
        renew_all(
            &mut [
                targets,
                waiting,
                keys,
                rows,
                found,
                sweep,
                pending_seg_matches,
                failure,
            ],
            excess,
        );
    }
}

impl TableSearch {
    /// The rows that it keeps have the columns `hidden`, too, for a filter of the caller, and
    /// their times when `has_times`: for a TOLERANCE and for such a filter.
    pub fn new(
        spec: Arc<TableSpec, QdbAllocator>,
        hidden: &[(u32, SqlType)],
        has_times: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let tier = Tier::detect();
        let check = spec
            .check
            .map(|column| {
                let own = RowCheck::new(column, allocator)?;
                Ok::<_, KernelError>(Box::try_new_in(own, allocator.clone())?)
            })
            .transpose()?;
        let filter = spec
            .is_filtered
            .then(|| {
                let own = RowCheck::new(0, allocator)?;
                Ok::<_, KernelError>(Box::try_new_in(own, allocator.clone())?)
            })
            .transpose()?;
        Ok(Self {
            driver_id: NEXT_DRIVER_ID.fetch_add(1, Ordering::Relaxed),
            tier,
            check,
            filter,
            track: Track::new(allocator),
            held: HeldRows::new(&spec.output, hidden, has_times, allocator)?,
            frame: Frame::new(allocator),
            frame_start: 0,
            wanted: 0,
            key_descs: AcVec::new_in(allocator.clone()),
            targets: Targets::new(tier, allocator),
            waiting: Waiting::new(allocator),
            cursor: 0,
            bound: i64::MAX,
            floor: 0,
            block_rows: FIRST_BLOCK,
            block: Block {
                first: 0,
                keys: AcVec::new_in(allocator.clone()),
                rows: AcVec::new_in(allocator.clone()),
                done: 0,
            },
            is_filtering: false,
            learns_before: None,
            has_learned: false,
            may_learn: true,
            read_below: 0,
            read_back: 0,
            found: AcVec::new_in(allocator.clone()),
            sweep: Sweep::new(allocator),
            has_tried_fast: false,
            is_direct_frame: false,
            is_direct_taken: false,
            from_other_frame: false,
            pending_seg_matches: AcVec::new_in(allocator.clone()),
            is_materializing_seg_matches: false,
            backward_seg: None,
            failure: CellErrors::new(allocator.clone()),
            rows_read: 0,
            spec,
        })
    }

    /// Reads the check of a left batch, and returns the error of its first row whose check
    /// failed.
    ///
    /// # Safety
    /// As for [`RowCheck::read`].
    pub unsafe fn read_check(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<Option<CellError>> {
        let check = self.check.as_mut();
        // SAFETY: forwarded to the caller.
        check.map_or(Ok(None), |check| unsafe { check.read(columns, rows) })
    }

    /// Whether the times that the last search looked for rose from row to row.
    pub fn is_rising(&self) -> bool {
        self.targets.is_rising
    }

    pub fn is_filtered(&self) -> bool {
        self.spec.is_filtered
    }

    /// The rows that the search would read again if it forgot what it knows.
    pub fn rows_again(&self) -> u64 {
        self.read_back + self.read_below
    }

    /// Forgets what the search knows of all keys, as the driver [did](SearchKeys::forget).
    pub fn forget(&mut self) {
        self.track.forget();
        self.sweep.clear();
        (self.read_back, self.read_below) = (0, 0);
    }

    pub(super) fn is_keyed(&self) -> bool {
        self.spec.is_keyed()
    }

    /// The lists for the bounds of the next search, see [`TableSearch::begin`]: the last time of
    /// a match, and the time that it is after, or nothing.
    pub fn bounds(&mut self) -> (&mut AcVec<i64>, &mut AcVec<i64>) {
        (&mut self.targets.through, &mut self.targets.after)
    }

    /// Begins a search for the left rows from `first` on. It takes their
    /// [bounds](TableSearch::bounds). Each row looks for `lanes` times one after the other, which
    /// rise from lane to lane. The search forgets what those before it found, unless its rows
    /// `go_on` with the output of the last one. The driver reads the least of the table when the
    /// times of the first lane rise from row to row and from search to search.
    pub fn begin(
        &mut self,
        keys: &SearchKeys,
        table: &Table,
        first: usize,
        lanes: usize,
        go_on: bool,
    ) -> KernelResult<()> {
        let base = self.begin_reset(go_on);
        let bounds = self.targets.through.len();
        let left_keys = keys.left().get(first..first + bounds / lanes);
        let left_keys = left_keys.ok_or_else(|| KernelError::invalid("rows past a left batch"))?;
        let check = self.check.as_deref().map(RowCheck::values).transpose()?;
        let check = check.map(|check| &check[first..]);
        self.targets
            .begin(self.tier, left_keys, lanes, base, check, table.first_time())?;
        self.targets.finish(self.tier, base)?;
        self.begin_finalize(keys, base + bounds, go_on)
    }

    /// Begins a HORIZON JOIN search directly from ascending or unsorted left-batch timestamps
    /// `times` and ascending `offsets`, avoiding generic sorting whenever `times` ascend.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn begin_horizon(
        &mut self,
        keys: &SearchKeys,
        table: &Table,
        first: usize,
        times: &[i64],
        offsets: &[i64],
        clocks: Clocks,
        go_on: bool,
    ) -> KernelResult<()> {
        let lanes = offsets.len();
        if lanes == 0 {
            return Err(KernelError::invalid("offsets that do not ascend"));
        }
        let end = first
            .checked_add(times.len())
            .ok_or_else(|| KernelError::invalid("rows past a left batch"))?;
        let bounds = times
            .len()
            .checked_mul(lanes)
            .ok_or_else(|| KernelError::invalid("horizon targets overflow"))?;
        let base = if go_on { self.found.len() } else { 0 };
        let total_found = base
            .checked_add(bounds)
            .filter(|&total| total <= u32::MAX as usize)
            .ok_or_else(|| KernelError::invalid("horizon targets overflow"))?;
        if keys.left().get(first..end).is_none() {
            return Err(KernelError::invalid("rows past a left batch"));
        }
        if let Some(check) = self.check.as_deref() {
            if check.values()?.get(first..end).is_none() {
                return Err(KernelError::invalid("rows past a left batch"));
            }
        }
        let actual_base = self.begin_reset(go_on);
        debug_assert_eq!(actual_base, base);
        let left_keys = &keys.left()[first..end];
        let first_time = table.first_time();
        // Defer target merging for unfiltered keyed HORIZON groups when ascending offsets and
        // timestamps qualify for offset-by-offset place counting sort + forward sweep.
        if self.spec.is_keyed()
            && !self.spec.is_filtered
            && !go_on
            && lanes >= 2
            && times.len() >= 2
            && is_ascending(self.tier, offsets)
        {
            if let Some(deferred) = self.try_defer_horizon(
                left_keys,
                times,
                offsets,
                clocks,
                base,
                first..end,
                first_time,
            )? {
                let Some((min_ts, next_first)) = deferred else {
                    self.targets.rows.clear();
                    self.targets.keys.clear();
                    self.targets.through.clear();
                    self.targets.after.clear();
                    (
                        self.targets.placed,
                        self.targets.left,
                        self.targets.first_lanes,
                    ) = (0, 0, 0);
                    self.targets.is_rising = true;
                    return self.begin_finalize(keys, total_found, go_on);
                };
                let first_active = min_ts.max(first_time);
                self.track.begin(first_active, next_first.max(first_active));
                if first_active < self.sweep.last_time {
                    self.sweep.clear();
                }
                if self.track.is_empty() {
                    self.held.clear()?;
                } else {
                    self.held.begin()?;
                }
                self.targets.rows.clear();
                self.targets.keys.clear();
                self.targets.through.clear();
                self.targets.after.clear();
                (
                    self.targets.placed,
                    self.targets.left,
                    self.targets.first_lanes,
                ) = (0, 0, 0);
                self.targets.is_rising = true;
                self.make_room(keys)?;
                self.read_back += self.read_below;
                self.read_below = 0;
                self.learns_before = None;
                self.may_learn = true;
                self.is_filtering = false;
                self.has_tried_fast = false;
                return Ok(self.found.resize(total_found, NO_ROW)?);
            }
        }
        let check = match self.check.as_deref() {
            Some(check) => Some(&check.values()?[first..end]),
            None => None,
        };
        self.targets.begin_horizon(
            self.tier, left_keys, times, offsets, clocks, base, check, first_time,
        )?;
        self.begin_finalize(keys, total_found, go_on)
    }

    /// Populates `PendingHorizon` when `times` ascend and leading NULLs can be skipped safely.
    /// Returns `Ok(None)` to fall back to `Targets::begin_horizon`, `Ok(Some(None))` when all
    /// rows are filtered out, or `Ok(Some(Some((min_ts, next_first))))` when `pending` is active.
    #[allow(clippy::too_many_arguments)]
    fn try_defer_horizon(
        &mut self,
        keys: &[u32],
        times: &[i64],
        offsets: &[i64],
        clocks: Clocks,
        base: usize,
        check_range: Range<usize>,
        first_time: i64,
    ) -> KernelResult<Option<Option<(i64, i64)>>> {
        let check = match self.check.as_deref() {
            Some(check) => Some(&check.values()?[check_range]),
            None => None,
        };
        let is_all_valid = check.is_none() && dispatch(self.tier, AllValidKeys { keys });
        if is_all_valid && !is_ascending(self.tier, times) {
            return Ok(None);
        }
        let allocator = self.found.allocator().clone();
        let scratch = match &mut self.targets.horizon {
            Some(scratch) => scratch,
            none => none.insert(Box::try_new_in(
                HorizonScratch::new(&allocator),
                allocator.clone(),
            )?),
        };
        let pending = &mut scratch.pending;
        pending.v_times.clear();
        pending.v_keys.clear();
        pending.v_orig_rows.clear();
        if is_all_valid {
            let valid_start = if times[0] == NULL_TIME {
                times.partition_point(|&t| t == NULL_TIME)
            } else {
                0
            };
            if valid_start == times.len() {
                return Ok(Some(None));
            }
            let len = times.len() - valid_start;
            pending.v_times.extend_from_slice(&times[valid_start..])?;
            pending.v_keys.extend_from_slice(&keys[valid_start..])?;
            if valid_start > 0 {
                pending.v_orig_rows.resize(len, 0)?;
                dispatch(
                    self.tier,
                    FillIotaU32 {
                        start: valid_start as u32,
                        out: &mut pending.v_orig_rows,
                    },
                );
            }
        } else {
            for (row, (&key, &time)) in keys.iter().zip(times).enumerate() {
                if key != NO_NUMBER && check.is_none_or(|c| c[row] != 0) {
                    if time == NULL_TIME {
                        continue;
                    }
                    pending.v_times.push(time)?;
                    pending.v_keys.push(key)?;
                    pending.v_orig_rows.push(row as u32)?;
                }
            }
            if pending.v_times.is_empty() {
                return Ok(Some(None));
            }
            if !is_ascending(self.tier, &pending.v_times) {
                return Ok(None);
            }
        }
        let v = pending.v_times.len();
        let lanes = offsets.len();
        let max_ts = eval_horizon_bound(pending.v_times[v - 1], offsets[lanes - 1], clocks);
        if max_ts < first_time {
            return Ok(Some(None));
        }
        let min_ts = eval_horizon_bound(pending.v_times[0], offsets[0], clocks);
        let next_first = eval_horizon_bound(pending.v_times[v - 1], offsets[0], clocks);
        pending.offsets.clear();
        pending.offsets.extend_from_slice(offsets)?;
        pending.clocks = clocks;
        pending.base = base;
        pending.first_time = first_time;
        pending.next_first = next_first;
        pending.min_ts = min_ts;
        pending.max_ts = max_ts;
        pending.is_active = true;
        Ok(Some(Some((min_ts, next_first))))
    }

    /// Resets per-search output state before populating targets and returns the output base row.
    fn begin_reset(&mut self, go_on: bool) -> usize {
        if let Some(scratch) = self.targets.horizon.as_deref_mut() {
            scratch.pending.is_active = false;
        }
        self.pending_seg_matches.clear();
        self.is_materializing_seg_matches = false;
        self.backward_seg = None;
        if !go_on {
            self.found.clear();
            self.failure.clear();
            self.is_direct_frame = false;
            self.is_direct_taken = false;
            self.from_other_frame = false;
        } else {
            self.is_direct_frame = false;
            self.is_direct_taken = false;
            self.from_other_frame = true;
        }
        self.found.len()
    }

    /// Completes search initialization after [`Targets`] have been populated and ordered.
    fn begin_finalize(
        &mut self,
        keys: &SearchKeys,
        total_found: usize,
        go_on: bool,
    ) -> KernelResult<()> {
        let count = self.targets.rows.len();
        if let Some(&first) = self.targets.through.first() {
            // it may learn rows up to its first target, which is a later lane when those of the
            // first one lie before the table
            self.track.begin(first, self.targets.next_first.max(first));
            if first < self.sweep.last_time {
                self.sweep.clear();
            }
        }
        match (go_on, self.track.is_empty()) {
            (false, true) => self.held.clear()?,
            (false, false) => self.held.begin()?,
            (true, true) => self.held.forget_notes(&self.found)?,
            (true, _) => {}
        }
        self.waiting.begin(count)?;
        self.make_room(keys)?;
        self.read_back += self.read_below;
        self.read_below = 0;
        self.learns_before = None;
        self.may_learn = true;
        self.is_filtering = false;
        self.has_tried_fast = false;
        Ok(self.found.resize(total_found, NO_ROW)?)
    }

    /// Makes room for the keys that have a number.
    fn make_room(&mut self, keys: &SearchKeys) -> KernelResult<()> {
        self.track.grow(keys.count())?;
        self.waiting.grow(keys.count())
    }

    /// Takes the matches of the left rows `rows` away, which look for others up to the time of
    /// theirs, see [`PairFilter`](super::pairs::PairFilter).
    pub(super) fn look_earlier(
        &mut self,
        keys: &SearchKeys,
        rows: impl Iterator<Item = u32>,
    ) -> KernelResult<()> {
        if let Some(scratch) = self.targets.horizon.as_deref_mut() {
            scratch.pending.is_active = false;
        }
        self.sweep.clear();
        self.has_tried_fast = false;
        self.learns_before = None;
        let targets = &mut self.targets;
        targets.rows.clear();
        targets.keys.clear();
        targets.through.clear();
        targets.after.clear();
        for row in rows {
            let number = mem::replace(&mut self.found[row as usize], NO_ROW);
            targets.rows.push(row)?;
            targets.keys.push(keys.left()[row as usize])?;
            targets.through.push(self.held.time_of(number))?;
        }
        self.targets.finish(self.tier, 0)
    }

    /// Goes on with the search. It returns [`Progress::NeedsInput`] when it needs the frame
    /// [`TableSearch::wanted`], [`Progress::Evaluate`] when the caller has to filter rows, for
    /// [`TableSearch::resolve`], and [`Progress::HasOutput`] at the end. It leaves `batch`
    /// empty, but for the rows to filter, with the columns of the frame.
    ///
    /// # Safety
    /// The memory of the open frame is still readable.
    pub unsafe fn next(
        &mut self,
        keys: &mut SearchKeys,
        table: &Table,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        // SAFETY: forwarded to the caller.
        unsafe { self.next_inner(keys, table, batch, false) }
    }

    /// As [`TableSearch::next`], but when `allow_direct` is true and every match lies in the still
    /// open frame with direct fixed-width columns, leaves output gathering from the frame to the
    /// caller before calling [`TableSearch::share_direct`].
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    pub(crate) unsafe fn next_direct(
        &mut self,
        keys: &mut SearchKeys,
        table: &Table,
        batch: &mut RowBatch,
        allow_direct: bool,
    ) -> KernelResult<Progress> {
        // SAFETY: forwarded to the caller.
        unsafe { self.next_inner(keys, table, batch, allow_direct) }
    }

    /// Restores consistent invariants after any error in `next_inner` or `resolve` so subsequent
    /// `close_frame()`, `open_frame()`, or driver reuse never sees uncopied `HeldRows` or torn state.
    fn abort_error_state(&mut self) {
        self.is_direct_frame = false;
        self.is_direct_taken = false;
        self.pending_seg_matches.clear();
        self.is_materializing_seg_matches = false;
        self.backward_seg = None;
        if !self.held.is_copied() {
            self.held.discard_taken();
        }
        self.track.forget();
        self.sweep.clear();
        if let Some(h) = self.targets.horizon.as_deref_mut() {
            h.pending.is_active = false;
        }
    }

    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn next_inner(
        &mut self,
        keys: &mut SearchKeys,
        table: &Table,
        batch: &mut RowBatch,
        allow_direct: bool,
    ) -> KernelResult<Progress> {
        // SAFETY: forwarded to the caller.
        let result = unsafe { self.next_inner_body(keys, table, batch, allow_direct) };
        if result.is_err() {
            self.abort_error_state();
        }
        result
    }

    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn next_inner_body(
        &mut self,
        keys: &mut SearchKeys,
        table: &Table,
        batch: &mut RowBatch,
        allow_direct: bool,
    ) -> KernelResult<Progress> {
        batch.clear();
        table.register_driver(self.driver_id);
        if self.is_materializing_seg_matches {
            // SAFETY: forwarded to the caller.
            return match self.targets.has_after() {
                true => unsafe { self.materialize_pending_seg_matches::<true>(allow_direct) },
                false => unsafe { self.materialize_pending_seg_matches::<false>(allow_direct) },
            };
        }
        if !self.spec.is_keyed() && !self.spec.is_filtered {
            // SAFETY: forwarded to the caller, here and below.
            return match self.targets.has_after() {
                true => unsafe { self.next_neighbours::<true>(table, allow_direct) },
                false => unsafe { self.next_neighbours::<false>(table, allow_direct) },
            };
        }
        if self
            .targets
            .horizon
            .as_deref()
            .is_some_and(|h| h.pending.is_active)
        {
            // SAFETY: forwarded to the caller.
            if let Some(progress) = unsafe { self.next_pending_horizon(keys, table, allow_direct) }?
            {
                return Ok(progress);
            }
        }
        if !self.has_tried_fast && self.spec.is_keyed() && !self.spec.is_filtered {
            if let Some(last) = self.targets.left.checked_sub(1) {
                // SAFETY: forwarded to the caller.
                if !unsafe { self.reach_target_with_keys(table, keys, last) }? {
                    return Ok(Progress::NeedsInput);
                }
                self.has_tried_fast = true;
                if self.targets.left > self.targets.placed {
                    let fast = match self.targets.has_after() {
                        true => unsafe { self.try_keyed_fast::<true>(keys, table, allow_direct) }?,
                        false => {
                            unsafe { self.try_keyed_fast::<false>(keys, table, allow_direct) }?
                        }
                    };
                    if let Some(progress) = fast {
                        return Ok(progress);
                    }
                }
            } else {
                self.has_tried_fast = true;
            }
        }
        loop {
            if self.is_filtering {
                unsafe { self.select_candidates(batch) }?;
                return Ok(Progress::Evaluate);
            }
            self.targets.wait_from(self.cursor, &mut self.waiting);
            let oldest = match self.targets.has_after() {
                true => self.settle::<true>(),
                false => self.settle::<false>(),
            };
            let Some(oldest) = oldest else {
                let Some(last) = self.targets.left.checked_sub(1) else {
                    if !self.pending_seg_matches.is_empty() {
                        // SAFETY: forwarded to the caller.
                        return match self.targets.has_after() {
                            true => unsafe {
                                self.materialize_pending_seg_matches::<true>(allow_direct)
                            },
                            false => unsafe {
                                self.materialize_pending_seg_matches::<false>(allow_direct)
                            },
                        };
                    }
                    unsafe { self.end(allow_direct) }?;
                    return Ok(Progress::HasOutput);
                };
                if !unsafe { self.reach_target_with_keys(table, keys, last) }? {
                    return Ok(Progress::NeedsInput);
                }
                if last >= self.targets.left || last < self.targets.placed {
                    continue;
                }
                let place = self.targets.place(last);
                if self.cursor != place {
                    self.block_rows = FIRST_BLOCK;
                    self.backward_seg = None;
                }
                self.cursor = place;
                self.bound = i64::MAX;
                continue;
            };
            if let Some(learned) = self.track.pass(self.cursor) {
                if self.may_learn {
                    // the rows before them make one range with these
                    self.learns_before.get_or_insert(learned.end);
                }
                self.cursor = learned.start;
                self.backward_seg = None;
                continue;
            }
            if !self.spec.is_filtered && self.try_consume_published_segment(table, keys)? {
                continue;
            }
            if !unsafe { self.reach_with_keys(table, keys, table.frame_of(self.cursor - 1)) }? {
                return Ok(Progress::NeedsInput);
            }
            let end = self.frame_start + unsafe { self.frame.times() }.len() as u64;
            if self.cursor > end {
                // the frame has fewer rows than places
                self.cursor = end;
                self.backward_seg = None;
                continue;
            }
            unsafe { self.read_block(table, keys, oldest as usize) }?;
            let has_values = !self.spec.is_filtered || self.frame.is_decided();
            if !has_values && !self.block.rows.is_empty() {
                self.is_filtering = true;
            } else {
                unsafe { self.walk(0..self.block.rows.len()) }?;
                if !self.spec.is_filtered {
                    // SAFETY: `self.frame` is open and readable.
                    unsafe { self.maybe_publish_backward_segment(table, keys) };
                }
            }
        }
    }

    /// [`TableSearch::next`] without a key and a filter.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn next_neighbours<const HAS_AFTER: bool>(
        &mut self,
        table: &Table,
        allow_direct: bool,
    ) -> KernelResult<Progress> {
        while let Some(last) = self.targets.left.checked_sub(1) {
            // SAFETY: forwarded to the caller, here and below.
            if !unsafe { self.reach_target(table, last) }? {
                return Ok(Progress::NeedsInput);
            }
            if allow_direct
                && !self.from_other_frame
                && self.targets.placed == 0
                && self.held.is_copied()
                && self.held.rows().is_empty()
                && self.frame_can_gather_direct()
            {
                let times = unsafe { self.frame.times() };
                for target in (0..self.targets.left).rev() {
                    let place = self.targets.place(target);
                    let row = (place - self.frame_start - 1) as usize;
                    if self.targets.is_near::<HAS_AFTER>(target, times[row]) {
                        self.found[self.targets.rows[target] as usize] = row as u32;
                    }
                }
                self.targets.left = 0;
                self.is_direct_frame = true;
                return Ok(Progress::HasOutput);
            }
            let (mut place, mut number, mut time) = (0, NO_ROW, 0);
            for target in (self.targets.placed..self.targets.left).rev() {
                if self.targets.place(target) != place {
                    place = self.targets.place(target);
                    let row = (place - self.frame_start - 1) as usize;
                    time = unsafe { self.frame.times() }[row];
                    self.from_other_frame |= self.held.is_full();
                    number = unsafe { self.held.take(&self.frame, row) }?;
                }
                if self.targets.is_near::<HAS_AFTER>(target, time) {
                    self.found[self.targets.rows[target] as usize] = number;
                }
            }
            self.targets.left = self.targets.placed;
        }
        unsafe { self.held.copy_taken(&self.frame) }?;
        Ok(Progress::HasOutput)
    }

    /// The frame that [`Progress::NeedsInput`] asks for.
    pub fn wanted(&self) -> usize {
        self.wanted
    }

    /// Opens the frame [`TableSearch::wanted`].
    ///
    /// # Safety
    /// As for [`Frame::open`], until the search wants another frame or the caller closes it.
    pub unsafe fn open_frame(&mut self, table: &Table, frame: FrameRows) -> KernelResult<()> {
        debug_assert!(self.held.is_copied());
        let time = self.spec.time.0;
        // SAFETY: forwarded to the caller.
        unsafe { self.frame.open(table, self.wanted, time, frame) }?;
        self.frame_start = table.start(self.wanted);
        Ok(())
    }

    /// Closes the open frame, which the caller may do when a search ended.
    pub fn close_frame(&mut self) {
        debug_assert!(self.held.is_copied());
        self.frame.close();
        self.sweep.clear();
    }

    /// Takes the value of the filter for each row of [`Progress::Evaluate`], a BOOLEAN column.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`](crate::kernel::row_store::ColumnReader::read), and the memory of the open frame is still readable.
    pub unsafe fn resolve(&mut self, column: &ColumnDesc) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        let result = unsafe { self.resolve_body(column) };
        if result.is_err() {
            self.abort_error_state();
        }
        result
    }

    /// # Safety
    /// As for [`TableSearch::resolve`].
    unsafe fn resolve_body(&mut self, column: &ColumnDesc) -> KernelResult<()> {
        let first = self.block.done;
        let rows = self.block.rows.len() - first;
        let filter = self.filter.as_mut();
        let filter = filter.ok_or_else(|| KernelError::invalid("a search without a filter"))?;
        // SAFETY: forwarded to the caller, here and below.
        let failure = unsafe { filter.read(slice::from_ref(column), rows) }?;
        let read = failure.map_or(rows, |error| error.row as usize);
        let failed = self.block.rows.get(first + read).copied();
        let mut end = first;
        for (at, &passes) in filter.values()?.iter().enumerate().take(read) {
            self.block.rows[end] = self.block.rows[first + at];
            end += (passes != 0) as usize;
        }
        self.block.done = first + read;
        self.is_filtering = false;
        unsafe { self.walk(first..end) }?;
        if let (Some(error), Some(row)) = (failure, failed) {
            unsafe { self.fail(row as usize, error) }?;
            // the rows behind it may still have a match for a left row before this one
            self.block.done += 1;
            self.is_filtering = self.block.done < self.block.rows.len();
        }
        Ok(())
    }

    /// The row of the output for which the filter failed, and why: the lowest one. No row before
    /// it needs the failed value.
    pub fn failure(&self) -> Option<&CellError> {
        self.failure.records().first()
    }

    /// The match of each row of the output, as a number of [`TableSearch::kept`], or [`NO_ROW`].
    pub fn found(&self) -> &[u32] {
        &self.found
    }

    pub fn kept(&self) -> &KeptRows {
        self.held.rows()
    }

    /// The rows whose keys the driver read so far.
    pub fn rows_read(&self) -> u64 {
        self.rows_read
    }

    /// Ends the wait of the targets whose match is known, or none, at the cursor. Returns the
    /// first target that still waits, which is the one with the earliest times.
    fn settle<const HAS_AFTER: bool>(&mut self) -> Option<u32> {
        let Self {
            targets,
            track,
            held,
            found,
            floor,
            from_other_frame,
            ..
        } = self;
        let (cursor, bound) = (self.cursor, self.bound);
        *floor = cursor;
        self.waiting.settle(|waiting, key, last| {
            match track.latest(key, cursor) {
                Ok(NO_ROW) => true,
                Ok(row) => {
                    *from_other_frame = true;
                    let time = if HAS_AFTER { held.time_of(row) } else { 0 };
                    targets.match_all::<HAS_AFTER>(waiting, last, (row, time), found);
                    true
                }
                // the target that came last allows the oldest match
                Err(_) if !targets.is_near::<HAS_AFTER>(last as usize, bound) => true,
                Err(known) => {
                    *floor = known.min(*floor);
                    false
                }
            }
        })
    }

    /// [`TableSearch::reach`] for the frame of a target, or for one that tells which it is.
    /// The search is done with the target, and with those before it, when no right row is
    /// that early.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    pub(super) unsafe fn reach_target(
        &mut self,
        table: &Table,
        target: usize,
    ) -> KernelResult<bool> {
        if target >= self.targets.placed {
            // it lies in the open frame
            return Ok(true);
        }
        match table.find(self.targets.through[target]) {
            // SAFETY: forwarded to the caller.
            Place::Frame(frame) | Place::Ask(frame) => unsafe { self.reach(frame) },
            Place::Nowhere => {
                self.targets.through[..=target].fill(0);
                (self.targets.placed, self.targets.left) = (0, 0);
                Ok(true)
            }
        }
    }

    /// As [`TableSearch::reach_target`], passing `keys` and `table` so direct-fixed sweeps and
    /// tail shared segments flush cleanly before switching frames.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn reach_target_with_keys(
        &mut self,
        table: &Table,
        keys: &SearchKeys,
        target: usize,
    ) -> KernelResult<bool> {
        if target >= self.targets.placed {
            return Ok(true);
        }
        match table.find(self.targets.through[target]) {
            // SAFETY: forwarded to the caller.
            Place::Frame(frame) | Place::Ask(frame) => unsafe {
                self.reach_with_keys(table, keys, frame)
            },
            Place::Nowhere => {
                self.targets.through[..=target].fill(0);
                (self.targets.placed, self.targets.left) = (0, 0);
                Ok(true)
            }
        }
    }

    /// Tells whether `frame` is open, and finds the places of the targets in it. If not, the
    /// search is done with the open one and wants this frame.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    pub(super) unsafe fn reach(&mut self, frame: usize) -> KernelResult<bool> {
        // SAFETY: forwarded to the caller.
        unsafe { self.reach_inner(None, None, frame) }
    }

    /// As [`TableSearch::reach`], passing `table` and `keys` for direct-fixed sweep flushes and
    /// multi-driver segment publication.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn reach_with_keys(
        &mut self,
        table: &Table,
        keys: &SearchKeys,
        frame: usize,
    ) -> KernelResult<bool> {
        // SAFETY: forwarded to the caller.
        unsafe { self.reach_inner(Some(table), Some(keys), frame) }
    }

    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn reach_inner(
        &mut self,
        table: Option<&Table>,
        keys: Option<&SearchKeys>,
        frame: usize,
    ) -> KernelResult<bool> {
        if self.frame.number() != Some(frame) {
            if let Some(old_frame) = self.sweep.frame {
                if self.frame.number() == Some(old_frame) {
                    // Publish any swept tail segment of `old_frame` before closing it.
                    if let (Some(table), Some(keys)) = (table, keys) {
                        if !self.spec.is_filtered
                            && table.is_multi_driver()
                            && self.sweep.pos == self.frame.row_count()
                            && self.sweep.published_up_to < self.sweep.pos
                            && self.sweep.published_up_to >= self.sweep.origin
                        {
                            // SAFETY: `self.frame` is still open and readable.
                            unsafe {
                                self.publish_open_frame_segment(
                                    table,
                                    keys,
                                    old_frame,
                                    self.sweep.published_up_to,
                                    self.sweep.pos,
                                );
                            }
                            self.sweep.published_up_to = self.sweep.pos;
                        }
                    }
                    let owns_direct_fixed = !self.sweep.uses_direct_fixed
                        || keys
                            .and_then(SearchKeys::direct_fixed)
                            .is_some_and(|df| df.sweep_owner() == Some(self.driver_id));
                    if old_frame < frame
                        && owns_direct_fixed
                        && self.held.is_copied()
                        && self.sweep.pos > self.sweep.origin
                        && self.sweep.is_complete
                        && self.sweep.last_time <= self.track.next_first()
                        && self.track.is_at_end()
                        && self.targets.left == self.targets.rows.len()
                    {
                        // Flushing the forward sweep into `Track` is a pure optimization; roll back
                        // cleanly on OOM, and propagate all non-OOM errors.
                        // SAFETY: `self.frame` is still open and readable before `close()`.
                        if let Err(err) = unsafe { self.flush_sweep_to_track(keys) } {
                            if !err.is_out_of_memory() {
                                self.sweep.clear();
                                return Err(err);
                            }
                            self.held.discard_taken_and_notes();
                            self.track.reset_entries();
                        }
                    }
                }
                self.sweep.clear();
            }
            if !self.held.is_copied() {
                self.from_other_frame = true;
                // SAFETY: forwarded to the caller, here and below.
                unsafe { self.held.copy_taken(&self.frame) }?;
            }
            self.frame.close();
            self.backward_seg = None;
            self.wanted = frame;
            return Ok(false);
        }
        // SAFETY: as above.
        let times = unsafe { self.frame.times() };
        let near = self.cursor.saturating_sub(self.frame_start) as usize;
        self.targets
            .place_in(self.tier, times, self.frame_start, near);
        Ok(true)
    }

    /// Flushes surviving sweep entries into [`Track`] and [`HeldRows`] before moving forward
    /// from the current open frame to a later frame.
    ///
    /// # Safety
    /// The open frame memory is still readable.
    unsafe fn flush_sweep_to_track(&mut self, keys: Option<&SearchKeys>) -> KernelResult<()> {
        let end_place = self.frame_start + self.sweep.pos as u64;
        let origin_place = self.frame_start + self.sweep.origin as u64;
        let last_place = end_place.saturating_sub(1);

        if self.sweep.uses_direct_fixed {
            let Some(df) = keys
                .and_then(SearchKeys::direct_fixed)
                .filter(|df| df.sweep_owner() == Some(self.driver_id))
            else {
                return Ok(());
            };
            let key_count = df.count();
            if key_count == 0 {
                return Ok(());
            }
            if let Some(limit) = self.found.allocator().query_limit() {
                let active = df.active_sweep_count();
                let est = key_count
                    .saturating_mul(16)
                    .saturating_add(active.saturating_mul(64));
                if !self
                    .found
                    .allocator()
                    .has_room(est.saturating_add(limit / 4))
                {
                    return Ok(());
                }
            }
            self.track.grow(key_count)?;
            let track = &mut self.track;
            let held = &mut self.held;
            let frame = &self.frame;
            df.for_each_swept(|key, row| {
                if track.is_known(key, last_place) {
                    return Ok(());
                }
                // SAFETY: forwarded to the caller.
                let place = unsafe { held.take(frame, row as usize) }?;
                if let Some(old) = track.note(key, end_place, place) {
                    held.note(old, place)?;
                }
                Ok(())
            })?;
            // SAFETY: forwarded to the caller.
            unsafe { self.held.copy_taken(&self.frame) }?;
            let learn_start = origin_place.max(self.track.next_learned());
            if learn_start < end_place {
                self.track.learn(learn_start..end_place)?;
                self.track.sync_ahead();
            }
            return Ok(());
        }

        let key_count = self.sweep.latest.len().saturating_sub(1);
        if key_count == 0 {
            return Ok(());
        }
        if let Some(limit) = self.found.allocator().query_limit() {
            let active = self.sweep.latest[..key_count]
                .iter()
                .filter(|&&r| r != NO_ROW)
                .count();
            let est = key_count
                .saturating_mul(16)
                .saturating_add(active.saturating_mul(64));
            if !self
                .found
                .allocator()
                .has_room(est.saturating_add(limit / 4))
            {
                return Ok(());
            }
        }
        self.track.grow(key_count)?;
        for key in 0..key_count {
            let row = self.sweep.latest[key];
            if row == NO_ROW || self.track.is_known(key as u32, last_place) {
                continue;
            }
            // SAFETY: forwarded to the caller.
            let place = unsafe { self.held.take(&self.frame, row as usize) }?;
            if let Some(old) = self.track.note(key as u32, end_place, place) {
                self.held.note(old, place)?;
            }
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.held.copy_taken(&self.frame) }?;
        let learn_start = origin_place.max(self.track.next_learned());
        if learn_start < end_place {
            self.track.learn(learn_start..end_place)?;
            self.track.sync_ahead();
        }
        Ok(())
    }

    /// Publishes one contiguous `[seg_start..seg_end)` segment of the currently open frame onto
    /// `table` for other drivers to consume lock-free without re-reading right-table keys.
    ///
    /// # Safety
    /// The open frame memory is readable and `seg_start < seg_end <= self.frame.row_count()`.
    unsafe fn publish_open_frame_segment(
        &self,
        table: &Table,
        keys: &SearchKeys,
        frame_num: usize,
        seg_start: usize,
        seg_end: usize,
    ) {
        if self.spec.is_filtered
            || self.frame.number() != Some(frame_num)
            || seg_start >= seg_end
            || seg_end > self.frame.row_count()
        {
            return;
        }
        let (Some(&key_col), Some(key_kind)) =
            (self.spec.right_keys.first(), keys.shared_segment_kind())
        else {
            return;
        };
        let seg_idx = seg_start / SHARED_SEG_ROWS;
        if !table.needs_segment(frame_num, seg_idx, key_col, key_kind) {
            return;
        }
        let Some(desc) = self.frame.columns().get(key_col as usize) else {
            return;
        };
        // SAFETY: forwarded to the caller.
        let times = unsafe { self.frame.times() };
        let first_time = times[seg_start];
        let frame_rows = self.frame.row_count();
        let alloc = table.allocator();
        let summary = if keys.direct_symbol().is_some() {
            let Some(raw) = dense_symbol_slice(desc, frame_rows) else {
                return;
            };
            SegmentSummary::build_u32(
                frame_num,
                seg_start as u32,
                &raw[seg_start..seg_end],
                NULL_SYMBOL_CODE,
                first_time,
                alloc,
            )
        } else if let Some(info) = keys.direct_fixed_info() {
            if info.is_64 {
                let Some(raw) = dense_i64_slice(desc, info.ty, frame_rows) else {
                    return;
                };
                SegmentSummary::build_i64(
                    frame_num,
                    seg_start as u32,
                    &raw[seg_start..seg_end],
                    i64::MIN,
                    first_time,
                    alloc,
                )
            } else {
                let Some(raw) = dense_i32_slice(desc, info.ty, frame_rows) else {
                    return;
                };
                let slice_i32 = &raw[seg_start..seg_end];
                // SAFETY: `i32` and `u32` have identical layout and alignment.
                let slice_u32 = unsafe {
                    slice::from_raw_parts(slice_i32.as_ptr() as *const u32, slice_i32.len())
                };
                SegmentSummary::build_u32(
                    frame_num,
                    seg_start as u32,
                    slice_u32,
                    i32::MIN as u32,
                    first_time,
                    alloc,
                )
            }
        } else {
            return;
        };
        if let Ok(summary) = summary {
            table.publish_segment(frame_num, seg_idx, key_col, key_kind, summary);
        }
    }

    /// Consumes a published [`SegmentSummary`] ending at `self.cursor`, resolving matching
    /// waiting keys with zero right-table key reads and advancing `self.cursor` across the segment.
    fn try_consume_published_segment(
        &mut self,
        table: &Table,
        keys: &SearchKeys,
    ) -> KernelResult<bool> {
        if !table.is_multi_driver() {
            return Ok(false);
        }
        let (Some(&key_col), Some(key_kind)) =
            (self.spec.right_keys.first(), keys.shared_segment_kind())
        else {
            return Ok(false);
        };
        let has_unplaced = self.targets.left > 0 && self.targets.left == self.targets.placed;
        let next_target = if self.targets.left > self.targets.placed {
            self.targets.place(self.targets.left - 1)
        } else {
            0
        };
        let min_start = next_target.max(self.track.next_learned());
        let Some((snapped, seg)) =
            table.published_segment_ending_at(self.cursor, min_start, key_col, key_kind)
        else {
            return Ok(false);
        };
        if has_unplaced && self.targets.through[self.targets.left - 1] >= seg.first_time {
            return Ok(false);
        }
        // Finish any in-progress `Track` learning range before jumping over the segment so
        // `Track` never claims the skipped segment's keys were learned locally.
        self.end_learning()?;
        self.cursor = snapped;
        let seg_frame = seg.frame;
        let seg_start = table.start(seg_frame) + seg.start_row as u64;
        let seg_first_time = seg.first_time;
        let pending = &mut self.pending_seg_matches;
        let mut push_err: Option<KernelError> = None;
        self.waiting.settle(|waiting, key, last| {
            if push_err.is_some() {
                return false;
            }
            let row = match keys.raw_key_of(key) {
                Some(RawSearchKey::U32(k)) => seg.find_u32(k),
                Some(RawSearchKey::I64(k)) => seg.find_i64(k),
                Some(RawSearchKey::Null) => seg.find_null(),
                None => NO_ROW,
            };
            if row == NO_ROW {
                return false;
            }
            let mut next = Some(last);
            while let Some(target) = next {
                if let Err(err) =
                    pending.push(PendingSegMatch { frame: seg_frame as u32, row, target })
                {
                    push_err = Some(err.into());
                    return false;
                }
                next = waiting.before(target);
            }
            true
        });
        if let Some(err) = push_err {
            return Err(err);
        }
        self.cursor = seg_start;
        self.bound = seg_first_time;
        self.backward_seg = None;
        Ok(true)
    }

    /// Publishes an unpublished segment once a backward scan finishes walking from its end to its start.
    ///
    /// # Safety
    /// `self.frame` is open and readable.
    unsafe fn maybe_publish_backward_segment(&mut self, table: &Table, keys: &SearchKeys) {
        let Some((seg_frame, _seg_idx, seg_start, seg_end)) = self.backward_seg else {
            return;
        };
        if self.frame.number() != Some(seg_frame) {
            self.backward_seg = None;
            return;
        }
        let target_place = self.frame_start + seg_start as u64;
        if self.cursor <= target_place {
            self.backward_seg = None;
            if table.is_multi_driver() {
                // SAFETY: forwarded to the caller.
                unsafe {
                    self.publish_open_frame_segment(table, keys, seg_frame, seg_start, seg_end);
                }
            }
        }
    }

    /// Materializes deferred matches resolved from shared [`Table`] segments, opening each
    /// referenced frame at most once and copying only the matched payload rows (0 key reads).
    ///
    /// # Safety
    /// The currently open frame (if any) is readable.
    unsafe fn materialize_pending_seg_matches<const HAS_AFTER: bool>(
        &mut self,
        allow_direct: bool,
    ) -> KernelResult<Progress> {
        if !self.is_materializing_seg_matches {
            let open_frame = self.frame.number().map(|f| f as u32);
            // Sort so entries matching the currently open frame sit at the tail (popped first with
            // zero frame switch), and remaining frames pop in ascending frame order.
            self.pending_seg_matches.sort_unstable_by(|a, b| {
                let a_open = open_frame == Some(a.frame);
                let b_open = open_frame == Some(b.frame);
                a_open
                    .cmp(&b_open)
                    .then_with(|| b.frame.cmp(&a.frame))
                    .then_with(|| a.row.cmp(&b.row))
            });
            self.is_materializing_seg_matches = true;
        }
        while let Some(last) = self.pending_seg_matches.last().copied() {
            let target_frame = last.frame as usize;
            if self.frame.number() != Some(target_frame) {
                self.sweep.clear();
                if !self.held.is_copied() {
                    self.from_other_frame = true;
                    // SAFETY: forwarded to the caller.
                    unsafe { self.held.copy_taken(&self.frame) }?;
                }
                self.frame.close();
                self.backward_seg = None;
                self.wanted = target_frame;
                return Ok(Progress::NeedsInput);
            }
            // Frame is open: drain all consecutive entries for `target_frame`, deduplicating `row`.
            // SAFETY: frame is open and readable.
            let times = unsafe { self.frame.times() };
            let mut prev_row = u32::MAX;
            let mut prev_held = NO_ROW;
            while let Some(entry) = self.pending_seg_matches.last().copied() {
                if entry.frame as usize != target_frame {
                    break;
                }
                let new_len = self.pending_seg_matches.len() - 1;
                self.pending_seg_matches.truncate(new_len);
                let target_idx = entry.target as usize;
                let row_time = times[entry.row as usize];
                if !self.targets.is_near::<HAS_AFTER>(target_idx, row_time) {
                    continue;
                }
                if entry.row != prev_row {
                    self.from_other_frame |= self.held.is_full();
                    // SAFETY: frame is open and readable.
                    prev_held = unsafe { self.held.take(&self.frame, entry.row as usize) }?;
                    prev_row = entry.row;
                }
                self.found[self.targets.rows[target_idx] as usize] = prev_held;
            }
            self.from_other_frame = true;
        }
        self.is_materializing_seg_matches = false;
        // SAFETY: forwarded to the caller.
        unsafe { self.end(allow_direct) }?;
        Ok(Progress::HasOutput)
    }

    /// Drives a deferred HORIZON JOIN group via offset-by-offset `count_all` + counting sort by
    /// place + forward sweep, falling back cleanly to `Targets::begin_horizon` if targets straddle
    /// frames or span too wide a right-row range.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn next_pending_horizon(
        &mut self,
        keys: &mut SearchKeys,
        table: &Table,
        allow_direct: bool,
    ) -> KernelResult<Option<Progress>> {
        let max_ts = self
            .targets
            .horizon
            .as_deref()
            .map_or(i64::MIN, |h| h.pending.max_ts);
        let frame_num = loop {
            match table.find(max_ts) {
                Place::Frame(f) => {
                    // SAFETY: forwarded to the caller.
                    if !unsafe { self.reach(f) }? {
                        return Ok(Some(Progress::NeedsInput));
                    }
                    break f;
                }
                Place::Ask(f) => {
                    // SAFETY: forwarded to the caller.
                    if !unsafe { self.reach(f) }? {
                        return Ok(Some(Progress::NeedsInput));
                    }
                }
                Place::Nowhere => {
                    if let Some(h) = self.targets.horizon.as_deref_mut() {
                        h.pending.is_active = false;
                    }
                    self.has_tried_fast = true;
                    return Ok(Some(Progress::HasOutput));
                }
            }
        };

        // SAFETY: frame `frame_num` is open and readable.
        let times = unsafe { self.frame.times() };
        let frame_rows = times.len();
        let (min_ts, next_first, v, lanes) = {
            let Some(h) = self.targets.horizon.as_deref() else {
                return Ok(None);
            };
            (
                h.pending.min_ts,
                h.pending.next_first,
                h.pending.v_times.len(),
                h.pending.offsets.len(),
            )
        };
        if frame_rows == 0 || (frame_num > 0 && min_ts < times[0]) {
            self.materialize_pending_horizon(keys)?;
            return Ok(None);
        }

        let near = self.cursor.saturating_sub(self.frame_start) as usize;
        let lo_end = if min_ts < times[0] {
            0
        } else {
            count_through_tiered(self.tier, times, min_ts, near)
        };
        let hi_end = count_through_tiered(self.tier, times, max_ts, lo_end);
        let range = hi_end.saturating_sub(lo_end);
        let direct_info = keys.direct_symbol();
        let raw_right = direct_info.and_then(|_| {
            self.spec
                .right_keys
                .first()
                .and_then(|&c| self.frame.columns().get(c as usize))
                .and_then(|desc| dense_symbol_slice(desc, frame_rows))
        });
        let is_warm = self.sweep.frame == Some(frame_num)
            && self.sweep.is_complete
            && !self.sweep.uses_direct_fixed
            && self.sweep.pos <= lo_end
            && self.sweep.direct == direct_info;
        let active_upper = v.saturating_mul(lanes);
        let start_pos = if is_warm {
            self.sweep.pos
        } else if self.track.is_empty() && lo_end <= active_upper.saturating_mul(2).max(64) {
            0
        } else {
            lo_end
        };
        let sweep_span = hi_end.saturating_sub(start_pos);
        let is_dense = if let (Some(info), Some(_)) = (direct_info, raw_right) {
            sweep_span <= active_upper.saturating_mul(SWEEP_MAX_RATIO)
                || (active_upper >= SWEEP_HIGH_CARD_MIN_TARGETS
                    && sweep_span.saturating_mul(SWEEP_MAX_RATIO)
                        <= active_upper.saturating_mul(info.key_count())
                    && sweep_span <= SWEEP_HIGH_CARD_MAX_SPAN)
        } else {
            sweep_span <= active_upper.saturating_mul(SWEEP_MAX_RATIO)
        };
        let is_csort_ok = range <= HORIZON_CSORT_MAX_RANGE
            && range <= active_upper.saturating_mul(HORIZON_CSORT_MAX_RATIO)
            && is_dense;
        let has_mem_room = if is_csort_ok {
            self.found.allocator().query_limit().is_none_or(|limit| {
                let need = (range + 2)
                    .saturating_mul(4)
                    .saturating_add(active_upper.saturating_mul(12))
                    .saturating_add(keys.count().saturating_mul(8));
                self.found
                    .allocator()
                    .has_room(need.saturating_add(limit / 4))
            })
        } else {
            false
        };
        if !is_csort_ok || !has_mem_room {
            self.materialize_pending_horizon(keys)?;
            return Ok(None);
        }

        // SAFETY: `frame_num` is open and readable.
        let progress = unsafe {
            self.run_horizon_csort(
                keys,
                frame_num,
                lo_end,
                hi_end,
                start_pos,
                is_warm,
                next_first,
                allow_direct,
            )
        }?;
        Ok(progress)
    }

    /// Materializes `PendingHorizon` into `self.targets` using `Targets::begin_horizon`.
    fn materialize_pending_horizon(&mut self, keys: &SearchKeys) -> KernelResult<()> {
        let Some(scratch) = self.targets.horizon.as_deref_mut() else {
            return Ok(());
        };
        scratch.pending.is_active = false;
        let PendingHorizon {
            v_times,
            v_keys,
            v_orig_rows,
            offsets,
            clocks,
            base,
            first_time,
            next_first,
            ..
        } = &mut scratch.pending;
        let v_rows: Option<&[u32]> = (!v_orig_rows.is_empty()).then_some(&v_orig_rows[..]);
        let is_by_lanes = is_horizon_by_lanes(v_times, offsets, *clocks);
        let result = if is_by_lanes {
            build_horizon_by_lanes(
                v_times,
                v_keys,
                v_rows,
                offsets,
                *clocks,
                *base,
                *first_time,
                &mut scratch.merge,
                &mut self.targets.rows,
                &mut self.targets.keys,
                &mut self.targets.through,
            )
        } else {
            build_horizon_by_rows(
                v_times,
                v_keys,
                v_rows,
                offsets,
                *clocks,
                *base,
                *first_time,
                &mut scratch.merge,
                &mut self.targets.rows,
                &mut self.targets.keys,
                &mut self.targets.through,
            )
        };
        if let Err(err) = result {
            self.targets.rows.clear();
            self.targets.keys.clear();
            self.targets.through.clear();
            (
                self.targets.placed,
                self.targets.left,
                self.targets.first_lanes,
            ) = (0, 0, 0);
            return Err(err);
        }
        let count = self.targets.rows.len();
        let nf = *next_first;
        // When earlier offset lanes fell below `first_time`, `self.targets.through[0]` can exceed
        // `self.track.next_first()`. Advance `track.next_first` so backward learning up to `first`
        // cannot serve future rows to a subsequent group with an intermediate timestamp.
        if let Some(&first) = self.targets.through.first() {
            if first > self.track.next_first() {
                self.track.begin(first, nf.max(first));
            }
            if first < self.sweep.last_time {
                self.sweep.clear();
            }
        }
        self.targets.next_first = nf;
        self.targets.is_rising = true;
        (self.targets.placed, self.targets.left) = (count, count);
        self.targets.first_lanes = self.targets.through.partition_point(|&time| time <= nf);
        self.waiting.begin(count)?;
        self.make_room(keys)?;
        Ok(())
    }

    /// Executes offset-by-offset `count_all`, counting sort by place, and forward sweep with
    /// `next_first` snapshot carry-over for a deferred HORIZON group.
    ///
    /// # Safety
    /// Frame `frame_num` is open and readable.
    #[allow(clippy::too_many_arguments)]
    unsafe fn run_horizon_csort(
        &mut self,
        keys: &mut SearchKeys,
        frame_num: usize,
        lo_end: usize,
        hi_end: usize,
        start_pos: usize,
        is_warm: bool,
        next_first: i64,
        allow_direct: bool,
    ) -> KernelResult<Option<Progress>> {
        // SAFETY: forwarded to the caller.
        let times = unsafe { self.frame.times() };
        let frame_rows = times.len();
        let range = hi_end - lo_end;
        let tier = self.tier;

        // Pass 1-3: offset-by-offset `count_all`, prefix sum, scatter packed `(key, out_row)`.
        {
            let Some(scratch) = self.targets.horizon.as_deref_mut() else {
                return Ok(None);
            };
            let p = &mut scratch.pending;
            let v = p.v_times.len();
            let lanes = p.offsets.len();
            p.lane_times.resize(v, 0)?;
            p.lane_u64.resize(v, 0)?;
            p.lane_places.resize(v * lanes, 0)?;
            p.lane_starts.resize(lanes, 0)?;
            p.counts.clear();
            p.counts.resize(range + 1, 0)?;

            let first_frame_time = times[0];
            let mut near = lo_end;
            let mut active = 0usize;
            for lane in 0..lanes {
                let off = p.offsets[lane];
                if p.clocks.is_same() {
                    dispatch(
                        tier,
                        AddOffsetI64 {
                            src: &p.v_times,
                            offset: off,
                            dst: &mut p.lane_times,
                        },
                    );
                } else {
                    for (dst, &t) in p.lane_times.iter_mut().zip(p.v_times.iter()) {
                        *dst = eval_horizon_bound(t, off, p.clocks);
                    }
                }
                let start_j = if p.lane_times[0] >= first_frame_time {
                    0
                } else {
                    p.lane_times.partition_point(|&t| t < first_frame_time)
                };
                p.lane_starts[lane] = start_j as u32;
                if start_j == v {
                    continue;
                }
                let t_slice = &p.lane_times[start_j..v];
                let u_slice = &mut p.lane_u64[start_j..v];
                count_all(tier, times, t_slice, near, u_slice);
                near = u_slice[0] as usize;
                let dst_places = &mut p.lane_places[lane * v + start_j..(lane + 1) * v];
                dispatch(
                    tier,
                    SubLoNarrowU32 { src: u_slice, lo: lo_end as u64, dst: dst_places },
                );
                for &rel in dst_places.iter() {
                    p.counts[rel as usize] += 1;
                }
                active += v - start_j;
            }
            if active == 0 {
                p.is_active = false;
                self.has_tried_fast = true;
                return Ok(Some(Progress::HasOutput));
            }

            // Single-pass exclusive prefix sum over `counts[0..=range]`: each slot holds the
            // bucket start before Pass 3 and advances to the exact bucket end during scatter.
            let mut sum = 0u32;
            for c in &mut p.counts[..=range] {
                let n = *c;
                *c = sum;
                sum += n;
            }

            p.ord_pairs.resize(active, 0)?;
            let ord_ptr = p.ord_pairs.as_mut_ptr();
            let base = p.base;
            for lane in 0..lanes {
                let start_j = p.lane_starts[lane] as usize;
                if start_j == v {
                    continue;
                }
                let rels = &p.lane_places[lane * v + start_j..(lane + 1) * v];
                if p.v_orig_rows.is_empty() {
                    let mut out_row = (base + start_j * lanes + lane) as u64;
                    let step = lanes as u64;
                    for (&rel, &key) in rels.iter().zip(&p.v_keys[start_j..v]) {
                        let c = &mut p.counts[rel as usize];
                        let dst = *c as usize;
                        *c = (dst + 1) as u32;
                        // SAFETY: prefix sum ensures `dst < active == p.ord_pairs.len()`.
                        unsafe { *ord_ptr.add(dst) = ((key as u64) << 32) | out_row };
                        out_row += step;
                    }
                } else {
                    for ((&rel, &key), &orig) in rels
                        .iter()
                        .zip(&p.v_keys[start_j..v])
                        .zip(&p.v_orig_rows[start_j..v])
                    {
                        let out_row = (base + orig as usize * lanes + lane) as u64;
                        let c = &mut p.counts[rel as usize];
                        let dst = *c as usize;
                        *c = (dst + 1) as u32;
                        // SAFETY: prefix sum ensures `dst < active == p.ord_pairs.len()`.
                        unsafe { *ord_ptr.add(dst) = ((key as u64) << 32) | out_row };
                    }
                }
            }
            p.unresolved_pairs.clear();
        }

        // Prepare Sweep state.
        let direct_info = keys.direct_symbol();
        let raw_right = direct_info.and_then(|_| {
            self.spec
                .right_keys
                .first()
                .and_then(|&c| self.frame.columns().get(c as usize))
                .and_then(|desc| dense_symbol_slice(desc, frame_rows))
        });
        if !is_warm {
            self.sweep.frame = Some(frame_num);
            self.sweep.origin = start_pos;
            self.sweep.pos = start_pos;
            self.sweep.last_time = i64::MIN;
            self.sweep.direct = direct_info;
            self.sweep.uses_direct_fixed = false;
            self.sweep.published_up_to = start_pos.div_ceil(SHARED_SEG_ROWS) * SHARED_SEG_ROWS;
            self.sweep.is_complete = true;
            self.sweep.latest.clear();
            self.sweep.latest.resize(keys.count() + 1, NO_ROW)?;
        } else {
            self.sweep.ensure_latest_len(keys.count())?;
        }

        let r_next_first =
            count_through_tiered(tier, times, next_first, lo_end).clamp(start_pos, hi_end);
        let is_snap_needed = r_next_first < hi_end;
        let is_direct_eligible = allow_direct
            && !self.from_other_frame
            && self.held.is_copied()
            && self.frame_can_gather_direct();
        let key_count = keys.count();
        let is_using_key_place = !is_direct_eligible && key_count <= MAX_DIRECT_KEY_PLACE;
        if is_using_key_place {
            self.sweep.key_place.resize(key_count, u64::MAX)?;
            self.sweep.key_place.fill(u64::MAX);
        }
        self.sweep.pairs.clear();

        let origin_place = self.frame_start + self.sweep.origin as u64;
        let is_proven_from_start = self.sweep.origin == 0 && self.frame_start == 0;
        let mut pos = self.sweep.pos;
        let mut chunk_start = 0usize;
        let mut chunk_end = 0usize;
        let mut has_snap = false;
        let mut bucket_start = 0usize;

        // Pass 4: forward sweep over counting-sort buckets `0..=range`.
        for rel in 0..=range {
            let bucket_end = self
                .targets
                .horizon
                .as_deref()
                .map_or(0, |h| h.pending.counts[rel] as usize);
            let target_end = lo_end + rel;
            if is_snap_needed && !has_snap && target_end >= r_next_first {
                // Advance to exact `r_next_first` and snapshot `latest` for the next HORIZON group.
                if pos < r_next_first {
                    // SAFETY: frame is open and readable.
                    unsafe {
                        self.advance_sweep_to(
                            keys,
                            direct_info,
                            raw_right,
                            hi_end,
                            &mut pos,
                            r_next_first,
                            &mut chunk_start,
                            &mut chunk_end,
                        )
                    }?;
                }
                if self.sweep.is_complete {
                    self.sweep.snap_latest.clear();
                    self.sweep
                        .snap_latest
                        .extend_from_slice(&self.sweep.latest)?;
                }
                has_snap = true;
            }
            if bucket_start == bucket_end {
                continue;
            }
            if pos < target_end {
                // SAFETY: frame is open and readable.
                unsafe {
                    self.advance_sweep_to(
                        keys,
                        direct_info,
                        raw_right,
                        hi_end,
                        &mut pos,
                        target_end,
                        &mut chunk_start,
                        &mut chunk_end,
                    )
                }?;
            }
            if is_using_key_place && self.sweep.key_place.len() < self.sweep.latest.len() - 1 {
                self.sweep
                    .key_place
                    .resize(self.sweep.latest.len() - 1, u64::MAX)?;
            }
            let Some(scratch) = self.targets.horizon.as_deref_mut() else {
                break;
            };
            let pairs_slice = &scratch.pending.ord_pairs[bucket_start..bucket_end];
            let latest = &self.sweep.latest[..];
            if is_direct_eligible {
                for &pair in pairs_slice {
                    let key = (pair >> 32) as usize;
                    let out_row = pair as u32 as usize;
                    // SAFETY: `key < latest.len() - 1`.
                    let row = unsafe { *latest.get_unchecked(key) };
                    if row != NO_ROW {
                        // SAFETY: `out_row < self.found.len()`.
                        unsafe { *self.found.get_unchecked_mut(out_row) = row };
                    } else if !is_proven_from_start {
                        scratch.pending.unresolved_pairs.push(pair)?;
                    }
                }
            } else if is_using_key_place && self.sweep.key_place.len() >= latest.len() - 1 {
                for &pair in pairs_slice {
                    let key = (pair >> 32) as usize;
                    let out_row = pair as u32 as usize;
                    // SAFETY: `key < latest.len() - 1`.
                    let row = unsafe { *latest.get_unchecked(key) };
                    if row != NO_ROW {
                        let cached = self.sweep.key_place[key];
                        let place = if (cached >> 32) as u32 == row {
                            cached as u32
                        } else {
                            self.from_other_frame |= self.held.is_full();
                            // SAFETY: frame is open and readable.
                            let p = unsafe { self.held.take(&self.frame, row as usize) }?;
                            self.sweep.key_place[key] = ((row as u64) << 32) | (p as u64);
                            p
                        };
                        // SAFETY: `out_row < self.found.len()`.
                        unsafe { *self.found.get_unchecked_mut(out_row) = place };
                    } else if !is_proven_from_start {
                        scratch.pending.unresolved_pairs.push(pair)?;
                    }
                }
            } else {
                for &pair in pairs_slice {
                    let key = (pair >> 32) as usize;
                    let out_row = pair as u32;
                    // SAFETY: `key < latest.len() - 1`.
                    let row = unsafe { *latest.get_unchecked(key) };
                    if row != NO_ROW {
                        self.sweep
                            .pairs
                            .push(((row as u64) << 32) | (out_row as u64))?;
                    } else if !is_proven_from_start {
                        scratch.pending.unresolved_pairs.push(pair)?;
                    }
                }
            }
            bucket_start = bucket_end;
        }

        // Restore snapshot at `r_next_first` so the next overlapping HORIZON group starts warm.
        if self.sweep.is_complete {
            if is_snap_needed && has_snap {
                mem::swap(&mut self.sweep.latest, &mut self.sweep.snap_latest);
                self.sweep.pos = r_next_first;
            } else {
                self.sweep.pos = pos;
            }
            self.sweep.last_time = if self.sweep.pos > self.sweep.origin {
                // SAFETY: frame is open and readable.
                let times = unsafe { self.frame.times() };
                times[self.sweep.pos - 1]
            } else {
                i64::MIN
            };
            self.cursor = self.frame_start + self.sweep.pos as u64;
        } else {
            self.sweep.clear();
        }

        let has_unresolved = self
            .targets
            .horizon
            .as_deref()
            .is_some_and(|h| !h.pending.unresolved_pairs.is_empty());

        if is_direct_eligible && !has_unresolved {
            if let Some(h) = self.targets.horizon.as_deref_mut() {
                h.pending.is_active = false;
            }
            self.has_tried_fast = true;
            self.is_direct_frame = true;
            return Ok(Some(Progress::HasOutput));
        }

        // If `is_direct_eligible` wrote raw frame rows into `self.found` and now has unresolved keys,
        // move those frame rows into `self.sweep.pairs` and clear `self.found` before materializing.
        if is_direct_eligible && has_unresolved {
            for (out_row, slot) in self.found.iter_mut().enumerate() {
                let row = *slot;
                if row != NO_ROW {
                    *slot = NO_ROW;
                    self.sweep
                        .pairs
                        .push(((row as u64) << 32) | (out_row as u64))?;
                }
            }
        }
        // SAFETY: frame is open and readable.
        unsafe { self.materialize_frame_pairs() }?;

        // Settle unresolved keys against `Track`; collect remaining keys for backward search.
        let mut remaining = 0usize;
        if has_unresolved {
            self.make_room(keys)?;
            if let Some(scratch) = self.targets.horizon.as_deref_mut() {
                let pairs = &mut scratch.pending.unresolved_pairs;
                for i in 0..pairs.len() {
                    let pair = pairs[i];
                    let key = (pair >> 32) as u32;
                    let out_row = pair as u32;
                    match self.track.latest(key, origin_place) {
                        Ok(NO_ROW) => {}
                        Ok(held_row) => {
                            self.from_other_frame = true;
                            self.found[out_row as usize] = held_row;
                        }
                        Err(_) => {
                            pairs[remaining] = pair;
                            remaining += 1;
                        }
                    }
                }
                pairs.truncate(remaining);
            }
        }

        if let Some(h) = self.targets.horizon.as_deref_mut() {
            h.pending.is_active = false;
        }
        self.has_tried_fast = true;

        if remaining == 0 {
            if self.sweep.frame.is_some() {
                // SAFETY: frame is open and readable.
                unsafe { self.held.copy_taken(&self.frame) }?;
                return Ok(Some(Progress::HasOutput));
            }
            // SAFETY: frame is open and readable.
            unsafe { self.end(allow_direct) }?;
            return Ok(Some(Progress::HasOutput));
        }

        // Hand off only the remaining unresolved targets at `origin_place` to backward search.
        self.targets.rows.clear();
        self.targets.keys.clear();
        self.targets.through.clear();
        self.targets.after.clear();
        self.targets.rows.reserve(remaining)?;
        self.targets.keys.reserve(remaining)?;
        self.targets.through.reserve(remaining)?;
        if let Some(scratch) = self.targets.horizon.as_deref() {
            for &pair in scratch.pending.unresolved_pairs.iter() {
                self.targets.keys.push((pair >> 32) as u32)?;
                self.targets.rows.push(pair as u32)?;
                self.targets.through.push(origin_place as i64)?;
            }
            self.targets.next_first = scratch.pending.next_first;
        }
        self.targets.placed = 0;
        self.targets.first_lanes = remaining;
        self.waiting.begin(remaining)?;
        self.make_room(keys)?;
        if origin_place == self.frame_start && self.frame_start > 0 {
            self.waiting.push(&self.targets.keys[0..remaining], 0);
            self.targets.left = 0;
            self.cursor = self.frame_start;
        } else {
            self.targets.left = remaining;
            self.cursor = origin_place;
        }
        self.bound = i64::MAX;
        self.block_rows = FIRST_BLOCK;
        Ok(None)
    }

    /// Advances the forward sweep from `*pos` up to `target_end` on the open frame.
    ///
    /// # Safety
    /// The open frame memory is still readable and `target_end <= max_end <= self.frame.row_count()`.
    #[allow(clippy::too_many_arguments)]
    #[inline(always)]
    unsafe fn advance_sweep_to(
        &mut self,
        keys: &mut SearchKeys,
        direct_info: Option<DirectSymbolInfo>,
        raw_right: Option<&[u32]>,
        max_end: usize,
        pos: &mut usize,
        target_end: usize,
        chunk_start: &mut usize,
        chunk_end: &mut usize,
    ) -> KernelResult<()> {
        if let (Some(info), Some(raw)) = (direct_info, raw_right) {
            let start = *pos;
            let count = target_end - start;
            let sym_count = info.sym_count;
            let latest = &mut self.sweep.latest[..];
            if !info.is_null_equal {
                for (r, &code) in raw[start..target_end].iter().enumerate() {
                    // SAFETY: `code.min(sym_count) <= sym_count < latest.len()`.
                    unsafe {
                        *latest.get_unchecked_mut(code.min(sym_count) as usize) = (start + r) as u32
                    };
                }
            } else {
                let sink = sym_count + 1;
                for (r, &code) in raw[start..target_end].iter().enumerate() {
                    let fallback = select_unpredictable(code == NULL_SYMBOL_CODE, sym_count, sink);
                    let slot = select_unpredictable(code < sym_count, code, fallback) as usize;
                    // SAFETY: `slot <= sink < latest.len()`.
                    unsafe { *latest.get_unchecked_mut(slot) = (start + r) as u32 };
                }
            }
            self.rows_read += count as u64;
            *pos = target_end;
            return Ok(());
        }

        let max_learn = self
            .found
            .allocator()
            .query_limit()
            .map_or(MAX_SWEEP_LEARN_KEYS, |limit| {
                (limit / 1024).clamp(512, MAX_SWEEP_LEARN_KEYS)
            });
        // General `KeyMap` (or non-dense `SYMBOL`): read frame keys in full `READ_ROWS` chunks.
        while *pos < target_end {
            if *pos >= *chunk_end {
                let read_len = (max_end - *pos).min(READ_ROWS);
                let is_learning =
                    self.sweep.is_complete && keys.count() < max_learn && !keys.is_full();
                if !is_learning {
                    self.sweep.is_complete = false;
                }
                self.key_descs.clear();
                for &column in self.spec.right_keys.iter() {
                    self.key_descs.push(self.frame.column_from(column, *pos)?)?;
                }
                self.sweep.chunk_keys.resize(read_len, 0)?;
                // SAFETY: forwarded to the caller.
                unsafe {
                    keys.read_frame(
                        &self.spec.keys,
                        &self.key_descs,
                        is_learning,
                        &mut self.sweep.chunk_keys,
                    )
                }?;
                self.rows_read += read_len as u64;
                self.sweep.ensure_latest_len(keys.count())?;
                *chunk_start = *pos;
                *chunk_end = *pos + read_len;
            }
            let step_end = target_end.min(*chunk_end);
            let start = *pos;
            let latest = &mut self.sweep.latest[..];
            let sink = (latest.len() - 1) as u32;
            let keys_slice = &self.sweep.chunk_keys[start - *chunk_start..step_end - *chunk_start];
            for (r, &k) in keys_slice.iter().enumerate() {
                // SAFETY: `k.min(sink) <= sink == latest.len() - 1`.
                unsafe { *latest.get_unchecked_mut(k.min(sink) as usize) = (start + r) as u32 };
            }
            *pos = step_end;
        }
        Ok(())
    }

    /// Dispatches a keyed unfiltered search on the open frame to either the dense forward sweep
    /// (direct `SYMBOL`, direct fixed-width `INT`/`LONG`/`DATE`/`TIMESTAMP`, or general `KeyMap`)
    /// or the sparse single-`SYMBOL` SIMD/bitset backward scan.
    /// Returns `Ok(Some(Progress::HasOutput))` when every target is resolved, or `Ok(None)` when
    /// the standard backward search should finish remaining/declined targets.
    ///
    /// # Safety
    /// The open frame memory is still readable and `self.targets.placed < self.targets.left`.
    unsafe fn try_keyed_fast<const HAS_AFTER: bool>(
        &mut self,
        keys: &mut SearchKeys,
        table: &Table,
        allow_direct: bool,
    ) -> KernelResult<Option<Progress>> {
        let Some(frame_num) = self.frame.number() else {
            return Ok(None);
        };
        // SAFETY: forwarded to the caller.
        let times = unsafe { self.frame.times() };
        let frame_rows = times.len();
        if frame_rows == 0 {
            self.cursor = self.targets.place(self.targets.left - 1);
            self.bound = i64::MAX;
            self.block_rows = FIRST_BLOCK;
            return Ok(None);
        }

        let placed = self.targets.placed;
        let total = self.targets.left;
        // Let standard backward search handle frame-straddling batches (rare: at most once per
        // partition) so `Track` notes cover all frames cleanly and no forward sweep is discarded.
        if placed > 0 {
            self.sweep.clear();
            self.cursor = self.targets.place(total - 1);
            self.bound = i64::MAX;
            self.block_rows = FIRST_BLOCK;
            return Ok(None);
        }
        let in_frame = total - placed;
        let first_end = ((self.targets.place(placed) - self.frame_start) as usize).min(frame_rows);
        let last_end =
            ((self.targets.place(total - 1) - self.frame_start) as usize).min(frame_rows);

        let direct_info = keys.direct_symbol();
        let raw_right = direct_info.and_then(|_| {
            self.spec
                .right_keys
                .first()
                .and_then(|&c| self.frame.columns().get(c as usize))
                .and_then(|desc| dense_symbol_slice(desc, frame_rows))
        });

        let fixed_info = keys.direct_fixed_info();
        let (raw_i32, raw_i64) = match fixed_info {
            Some(info) => {
                let col_desc = self
                    .spec
                    .right_keys
                    .first()
                    .and_then(|&c| self.frame.columns().get(c as usize));
                if info.is_64 {
                    (
                        None,
                        col_desc.and_then(|d| dense_i64_slice(d, info.ty, frame_rows)),
                    )
                } else {
                    (
                        col_desc.and_then(|d| dense_i32_slice(d, info.ty, frame_rows)),
                        None,
                    )
                }
            }
            None => (None, None),
        };
        let use_direct_fixed = raw_i32.is_some() || raw_i64.is_some();

        // Avoid redundant multi-hundred-thousand-row warmup sweeps on multi-driver tables once
        // earlier drivers have already published shared segments before `first_end`.
        let has_prior_shared = table.is_multi_driver()
            && self
                .spec
                .right_keys
                .first()
                .zip(keys.shared_segment_kind())
                .is_some_and(|(&col, kind)| {
                    table.has_published_before(frame_num, first_end, col, kind)
                });
        let direct_warmup = if let (Some(info), Some(_)) = (direct_info, raw_right) {
            if in_frame >= SWEEP_HIGH_CARD_MIN_TARGETS && !has_prior_shared {
                info.key_count()
                    .saturating_mul(6)
                    .min(SWEEP_HIGH_CARD_MAX_SPAN)
            } else {
                0
            }
        } else {
            0
        };
        let is_warm = self.sweep.frame == Some(frame_num)
            && self.sweep.is_complete
            && self.sweep.pos <= first_end
            && self.sweep.direct == direct_info
            && self.sweep.uses_direct_fixed == use_direct_fixed
            && (!use_direct_fixed
                || keys
                    .direct_fixed()
                    .is_some_and(|df| df.sweep_owner() == Some(self.driver_id)))
            && (direct_warmup == 0
                || first_end - self.sweep.pos <= direct_warmup.max(in_frame.saturating_mul(4)));
        let start_pos = if is_warm {
            self.sweep.pos
        } else if direct_warmup > 0
            && (self.track.is_empty() || self.sweep.frame == Some(frame_num))
        {
            first_end.saturating_sub(direct_warmup.max(in_frame.saturating_mul(2)))
        } else if self.track.is_empty()
            && !has_prior_shared
            && first_end <= in_frame.saturating_mul(2).max(64)
        {
            0
        } else {
            first_end
        };
        let span = last_end.saturating_sub(start_pos);
        let is_dense = if let (Some(info), Some(_)) = (direct_info, raw_right) {
            span <= in_frame.saturating_mul(SWEEP_MAX_RATIO)
                || (in_frame >= SWEEP_HIGH_CARD_MIN_TARGETS
                    && span.saturating_mul(SWEEP_MAX_RATIO)
                        <= in_frame.saturating_mul(info.key_count())
                    && span <= SWEEP_HIGH_CARD_MAX_SPAN)
        } else if use_direct_fixed {
            span <= in_frame.saturating_mul(SWEEP_MAX_RATIO)
                || (in_frame >= SWEEP_HIGH_CARD_MIN_TARGETS
                    && span.saturating_mul(SWEEP_MAX_RATIO)
                        <= in_frame.saturating_mul(keys.count().max(64))
                    && span <= SWEEP_HIGH_CARD_MAX_SPAN)
        } else {
            span <= in_frame.saturating_mul(SWEEP_MAX_RATIO)
        };

        if is_dense {
            let has_mem_room = is_warm
                || use_direct_fixed
                || self.found.allocator().query_limit().is_none_or(|limit| {
                    let need = (keys.count() + 1).saturating_mul(4);
                    need <= self.sweep.latest.capacity().saturating_mul(4)
                        || self
                            .found
                            .allocator()
                            .has_room(need.saturating_add(limit / 8))
                });
            if has_mem_room {
                // SAFETY: forwarded to the caller.
                return unsafe {
                    self.run_forward_sweep::<HAS_AFTER>(
                        keys,
                        table,
                        frame_num,
                        direct_info,
                        raw_right,
                        fixed_info,
                        raw_i32,
                        raw_i64,
                        start_pos,
                        last_end,
                        is_warm,
                        allow_direct,
                    )
                };
            }
        }

        // Sparse range: clear any stale sweep and try the SIMD/bitset symbol scan.
        self.sweep.clear();
        if let (Some(info), Some(raw)) = (direct_info, raw_right) {
            // SAFETY: forwarded to the caller.
            return unsafe {
                self.run_sparse_symbol_scan::<HAS_AFTER>(keys, info, raw, allow_direct)
            };
        }

        // Fall back to standard backward search starting from the highest placed target.
        self.cursor = self.targets.place(total - 1);
        self.bound = i64::MAX;
        self.block_rows = FIRST_BLOCK;
        Ok(None)
    }

    /// Runs the dense forward sweep over `self.targets[placed..total]` on open frame `frame_num`.
    ///
    /// # Safety
    /// Frame `frame_num` is open and readable.
    #[allow(clippy::too_many_arguments)]
    unsafe fn run_forward_sweep<const HAS_AFTER: bool>(
        &mut self,
        keys: &mut SearchKeys,
        table: &Table,
        frame_num: usize,
        direct_info: Option<DirectSymbolInfo>,
        raw_right: Option<&[u32]>,
        fixed_info: Option<DirectFixedInfo>,
        raw_i32: Option<&[i32]>,
        raw_i64: Option<&[i64]>,
        start_pos: usize,
        last_end: usize,
        is_warm: bool,
        allow_direct: bool,
    ) -> KernelResult<Option<Progress>> {
        let frame_rows = self.frame.row_count();
        let placed = self.targets.placed;
        let total = self.targets.left;
        let use_direct_fixed = fixed_info.is_some() && (raw_i32.is_some() || raw_i64.is_some());

        if !is_warm {
            self.sweep.frame = Some(frame_num);
            self.sweep.origin = start_pos;
            self.sweep.pos = start_pos;
            self.sweep.last_time = i64::MIN;
            self.sweep.direct = direct_info;
            self.sweep.uses_direct_fixed = use_direct_fixed;
            self.sweep.published_up_to = start_pos.div_ceil(SHARED_SEG_ROWS) * SHARED_SEG_ROWS;
            self.sweep.is_complete = true;
            if use_direct_fixed {
                if let Some(df) = keys.direct_fixed_mut() {
                    df.reset_sweep(self.driver_id);
                }
            } else {
                self.sweep.latest.clear();
                self.sweep.latest.resize(keys.count() + 1, NO_ROW)?;
            }
        } else if !use_direct_fixed {
            self.sweep.ensure_latest_len(keys.count())?;
        }

        let is_direct_eligible = allow_direct
            && !self.from_other_frame
            && placed == 0
            && self.held.is_copied()
            && self.frame_can_gather_direct();
        let key_count = keys.count();
        let is_using_key_place =
            !is_direct_eligible && !use_direct_fixed && key_count <= MAX_DIRECT_KEY_PLACE;
        if is_using_key_place {
            self.sweep.key_place.resize(key_count, u64::MAX)?;
            self.sweep.key_place.fill(u64::MAX);
        }
        self.sweep.unresolved.clear();
        self.sweep.pairs.clear();

        let max_fixed_learn = self
            .found
            .allocator()
            .query_limit()
            .map_or(MAX_DIRECT_FIXED_SWEEP_KEYS, |limit| {
                (limit / 512).clamp(512, MAX_DIRECT_FIXED_SWEEP_KEYS)
            });
        let origin_place = self.frame_start + self.sweep.origin as u64;
        let is_proven_from_start = self.sweep.origin == 0 && self.frame_start == 0;
        let mut pos = self.sweep.pos;
        let mut chunk_start = 0usize;
        let mut chunk_end = 0usize;

        for target in placed..total {
            let target_end =
                ((self.targets.place(target) - self.frame_start) as usize).min(frame_rows);
            if pos < target_end {
                if use_direct_fixed {
                    if let Some(df) = keys.direct_fixed_mut() {
                        let can_learn = self.sweep.is_complete && df.count() < max_fixed_learn;
                        let complete = if let Some(raw) = raw_i32 {
                            df.sweep_right_i32(
                                &raw[pos..target_end],
                                pos,
                                can_learn,
                                max_fixed_learn,
                            )
                        } else if let Some(raw) = raw_i64 {
                            df.sweep_right_i64(
                                &raw[pos..target_end],
                                pos,
                                can_learn,
                                max_fixed_learn,
                            )
                        } else {
                            false
                        };
                        if !complete {
                            self.sweep.is_complete = false;
                        }
                    }
                    self.rows_read += (target_end - pos) as u64;
                    pos = target_end;
                } else {
                    // SAFETY: forwarded to the caller.
                    unsafe {
                        self.advance_sweep_to(
                            keys,
                            direct_info,
                            raw_right,
                            last_end,
                            &mut pos,
                            target_end,
                            &mut chunk_start,
                            &mut chunk_end,
                        )
                    }?;
                    if is_using_key_place
                        && self.sweep.key_place.len() < self.sweep.latest.len() - 1
                    {
                        self.sweep
                            .key_place
                            .resize(self.sweep.latest.len() - 1, u64::MAX)?;
                    }
                }
            }
            let key = self.targets.keys[target] as usize;
            let out_row = self.targets.rows[target];
            let row = if use_direct_fixed {
                keys.direct_fixed()
                    .map_or(NO_ROW, |df| df.sweep_row_of(key as u32))
            } else {
                // SAFETY: `key < self.sweep.latest.len() - 1`.
                unsafe { *self.sweep.latest.get_unchecked(key) }
            };
            if row != NO_ROW {
                let row_time = if HAS_AFTER {
                    // SAFETY: forwarded to the caller.
                    let times = unsafe { self.frame.times() };
                    times[row as usize]
                } else {
                    0
                };
                if !HAS_AFTER || self.targets.is_near::<HAS_AFTER>(target, row_time) {
                    if is_direct_eligible {
                        self.found[out_row as usize] = row;
                    } else if is_using_key_place
                        && self.sweep.key_place.len() >= self.sweep.latest.len() - 1
                    {
                        let cached = self.sweep.key_place[key];
                        let place = if (cached >> 32) as u32 == row {
                            cached as u32
                        } else {
                            self.from_other_frame |= self.held.is_full();
                            // SAFETY: forwarded to the caller.
                            let p = unsafe { self.held.take(&self.frame, row as usize) }?;
                            self.sweep.key_place[key] = ((row as u64) << 32) | (p as u64);
                            p
                        };
                        self.found[out_row as usize] = place;
                    } else {
                        self.sweep
                            .pairs
                            .push(((row as u64) << 32) | (out_row as u64))?;
                    }
                }
            } else if !is_proven_from_start {
                self.sweep.unresolved.push(target as u32)?;
            }
        }

        // Publish any completed shared segments covered by `[self.sweep.origin..pos)` so other
        // drivers never re-scan these right-table rows.
        if table.is_multi_driver() && !self.spec.is_filtered {
            while self.sweep.published_up_to + SHARED_SEG_ROWS <= pos {
                let seg_start = self.sweep.published_up_to;
                let seg_end = seg_start + SHARED_SEG_ROWS;
                if seg_start >= self.sweep.origin {
                    // SAFETY: frame `frame_num` is open and readable.
                    unsafe {
                        self.publish_open_frame_segment(table, keys, frame_num, seg_start, seg_end);
                    }
                }
                self.sweep.published_up_to = seg_end;
            }
            if pos == frame_rows
                && self.sweep.published_up_to < frame_rows
                && self.sweep.published_up_to >= self.sweep.origin
            {
                // SAFETY: frame `frame_num` is open and readable.
                unsafe {
                    self.publish_open_frame_segment(
                        table,
                        keys,
                        frame_num,
                        self.sweep.published_up_to,
                        frame_rows,
                    );
                }
                self.sweep.published_up_to = frame_rows;
            }
        }

        if self.sweep.is_complete {
            self.sweep.pos = pos;
            self.sweep.last_time = if pos > self.sweep.origin {
                // SAFETY: forwarded to the caller.
                let times = unsafe { self.frame.times() };
                times[pos - 1]
            } else {
                i64::MIN
            };
            self.cursor = self.frame_start + pos as u64;
        } else {
            self.sweep.clear();
        }

        // Ultra-fast zero-copy exit when every target resolved directly on the open frame.
        if is_direct_eligible && self.sweep.unresolved.is_empty() {
            self.targets.left = 0;
            self.is_direct_frame = true;
            return Ok(Some(Progress::HasOutput));
        }

        // If `is_direct_eligible` wrote raw frame rows into `self.found` and hit unresolved targets,
        // transfer them to `self.sweep.pairs` and clear `self.found` before taking into `HeldRows`.
        if is_direct_eligible && !self.sweep.unresolved.is_empty() {
            for target in placed..total {
                let out_row = self.targets.rows[target];
                let row = self.found[out_row as usize];
                if row != NO_ROW {
                    self.found[out_row as usize] = NO_ROW;
                    self.sweep
                        .pairs
                        .push(((row as u64) << 32) | (out_row as u64))?;
                }
            }
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.materialize_frame_pairs() }?;

        // Settle unresolved targets against `Track` at `origin_place`.
        let mut remaining = 0usize;
        if !self.sweep.unresolved.is_empty() {
            self.make_room(keys)?;
            for i in 0..self.sweep.unresolved.len() {
                let target = self.sweep.unresolved[i] as usize;
                let key = self.targets.keys[target];
                match self.track.latest(key, origin_place) {
                    Ok(NO_ROW) => {}
                    Ok(held_row) => {
                        self.from_other_frame = true;
                        let time = if HAS_AFTER {
                            self.held.time_of(held_row)
                        } else {
                            0
                        };
                        if self.targets.is_near::<HAS_AFTER>(target, time) {
                            self.found[self.targets.rows[target] as usize] = held_row;
                        }
                    }
                    Err(_) => {
                        self.sweep.unresolved[remaining] = target as u32;
                        remaining += 1;
                    }
                }
            }
            self.sweep.unresolved.truncate(remaining);
        }

        if remaining == 0 && placed == 0 {
            self.targets.left = 0;
            if self.sweep.frame.is_some() {
                // SAFETY: forwarded to the caller.
                unsafe { self.held.copy_taken(&self.frame) }?;
                return Ok(Some(Progress::HasOutput));
            }
            // SAFETY: forwarded to the caller.
            unsafe { self.end(allow_direct) }?;
            return Ok(Some(Progress::HasOutput));
        }

        // Compact `self.targets` in strictly ascending `src` order first so `src >= dst` always
        // holds and `src < old_first_lanes` entries stay in the prefix `placed..new_first_lanes`.
        let old_first_lanes = self.targets.first_lanes;
        let mut new_first_lanes = placed.min(old_first_lanes);
        let mut dst = placed;
        for i in 0..remaining {
            let src = self.sweep.unresolved[i] as usize;
            debug_assert!(src >= dst);
            if src < old_first_lanes {
                new_first_lanes += 1;
            }
            self.targets.rows[dst] = self.targets.rows[src];
            self.targets.keys[dst] = self.targets.keys[src];
            self.targets.through[dst] = origin_place as i64;
            if HAS_AFTER {
                self.targets.after[dst] = self.targets.after[src];
            }
            dst += 1;
        }
        self.targets.rows.truncate(dst);
        self.targets.keys.truncate(dst);
        self.targets.through.truncate(dst);
        if HAS_AFTER {
            self.targets.after.truncate(dst);
            // All unresolved targets share `origin_place`; reorder out-of-place via `entries`
            // only when `after` does not already ascend across `placed..dst`.
            if remaining > 1 && !is_ascending(self.tier, &self.targets.after[placed..dst]) {
                self.targets.entries.clear();
                self.targets.entries.reserve(remaining)?;
                for idx in placed..dst {
                    self.targets.entries.push(TimeEntry {
                        words: [self.targets.after[idx] as u64 ^ SIGN],
                        row: ((self.targets.keys[idx] as u64) << 32)
                            | (self.targets.rows[idx] as u64),
                    })?;
                }
                sort_run(
                    &mut self.targets.entries,
                    &mut self.targets.sort,
                    true,
                    KeyOrder::Unknown,
                );
                for (idx, entry) in (placed..dst).zip(self.targets.entries.iter()) {
                    self.targets.rows[idx] = entry.row as u32;
                    self.targets.keys[idx] = (entry.row >> 32) as u32;
                    self.targets.after[idx] = (entry.words[0] ^ SIGN) as i64;
                }
                if new_first_lanes < dst {
                    new_first_lanes = placed.min(old_first_lanes);
                }
            }
        }
        self.targets.first_lanes = new_first_lanes;
        self.waiting.begin(dst)?;
        self.make_room(keys)?;
        if remaining > 0 && origin_place == self.frame_start && self.frame_start > 0 {
            self.waiting.push(&self.targets.keys[placed..dst], placed);
            self.targets.left = placed;
            self.cursor = self.frame_start;
        } else if dst > placed {
            self.targets.left = dst;
            self.cursor = origin_place;
        } else {
            // Only unplaced `0..placed` remain in earlier frames.
            self.targets.left = placed;
            self.cursor = self.frame_start;
        }
        self.bound = i64::MAX;
        self.block_rows = FIRST_BLOCK;
        Ok(None)
    }

    /// Runs the sparse single-`SYMBOL` 64-at-a-time SIMD backward scan over `targets[placed..total]`.
    ///
    /// # Safety
    /// The open frame memory is still readable and `raw_right.len() == self.frame.row_count()`.
    unsafe fn run_sparse_symbol_scan<const HAS_AFTER: bool>(
        &mut self,
        keys: &SearchKeys,
        info: DirectSymbolInfo,
        raw_right: &[u32],
        allow_direct: bool,
    ) -> KernelResult<Option<Progress>> {
        // SAFETY: forwarded to the caller.
        let times = unsafe { self.frame.times() };
        let placed = self.targets.placed;
        let total = self.targets.left;
        let in_frame = total - placed;
        // High-cardinality sparse single-SYMBOL (> 4,096 symbols): one L1-resident bitset
        // backward pass resolves every target in `O(frame_rows)` without per-target 512-row
        // restarts or 100K-key `Track::learn` copies into `HeldRows`.
        if info.key_count() > SPARSE_SCAN_SMALL_KEYS && in_frame > 0 {
            let words = info.key_count().div_ceil(64);
            if self.sweep.wanted_bits.len() < words
                && self.sweep.wanted_bits.resize(words, 0).is_err()
            {
                let _ = crate::allocator::take_last_alloc_error();
            }
            if self.sweep.wanted_bits.len() >= words {
                // SAFETY: forwarded to the caller.
                return unsafe {
                    self.run_sparse_symbol_bitset_scan::<HAS_AFTER>(
                        keys,
                        info,
                        raw_right,
                        allow_direct,
                    )
                };
            }
        }

        let max_scan = if info.key_count() <= SPARSE_SCAN_SMALL_KEYS {
            SPARSE_SCAN_SMALL_KEYS
        } else {
            SPARSE_SCAN_LARGE_KEYS
        };

        self.sweep.sparse_matched.resize(in_frame, NO_ROW)?;
        self.sweep.unresolved_lo.resize(in_frame, u32::MAX)?;
        let after_slice: &[i64] = if HAS_AFTER {
            &self.targets.after[placed..total]
        } else {
            &[]
        };
        let (scanned, unresolved_count) = dispatch(
            self.tier,
            SparseSymbolScan::<HAS_AFTER> {
                raw_right,
                times,
                frame_start: self.frame_start,
                info,
                places: &self.targets.through[placed..total],
                keys: &self.targets.keys[placed..total],
                after: after_slice,
                max_scan,
                matched: &mut self.sweep.sparse_matched[..in_frame],
                unresolved_lo: &mut self.sweep.unresolved_lo[..in_frame],
            },
        );
        self.rows_read += scanned;
        self.cursor = self.targets.place(total - 1);

        let is_direct_eligible = allow_direct
            && !self.from_other_frame
            && placed == 0
            && self.held.is_copied()
            && self.frame_can_gather_direct();
        if is_direct_eligible && unresolved_count == 0 {
            for i in 0..in_frame {
                let row = self.sweep.sparse_matched[i];
                if row != NO_ROW {
                    self.found[self.targets.rows[placed + i] as usize] = row;
                }
            }
            self.targets.left = 0;
            self.is_direct_frame = true;
            return Ok(Some(Progress::HasOutput));
        }

        // Materialize matched rows into `HeldRows` (deduplicated via sorted pairs).
        self.sweep.pairs.clear();
        self.sweep.unresolved.clear();
        let mut has_resolved_from_track = false;
        for i in 0..in_frame {
            let target = placed + i;
            let row = self.sweep.sparse_matched[i];
            if row != NO_ROW {
                let out_row = self.targets.rows[target];
                self.sweep
                    .pairs
                    .push(((row as u64) << 32) | (out_row as u64))?;
            } else {
                let lo = self.sweep.unresolved_lo[i];
                if lo != u32::MAX {
                    let lo_place = self.frame_start + lo as u64;
                    let key = self.targets.keys[target];
                    match self.track.latest(key, lo_place) {
                        Ok(NO_ROW) => {}
                        Ok(held_row) => {
                            has_resolved_from_track = true;
                            let time = if HAS_AFTER {
                                self.held.time_of(held_row)
                            } else {
                                0
                            };
                            if self.targets.is_near::<HAS_AFTER>(target, time) {
                                self.found[self.targets.rows[target] as usize] = held_row;
                            }
                        }
                        Err(_) => {
                            self.sweep.unresolved.push(i as u32)?;
                        }
                    }
                }
            }
        }
        if has_resolved_from_track {
            self.from_other_frame = true;
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.materialize_frame_pairs() }?;

        let remaining = self.sweep.unresolved.len();
        if remaining == 0 && placed == 0 {
            self.targets.left = 0;
            // SAFETY: forwarded to the caller.
            unsafe { self.end(allow_direct) }?;
            return Ok(Some(Progress::HasOutput));
        }

        // Compact unresolved targets into `self.targets[placed..dst]`, keeping places ascending.
        let old_first_lanes = self.targets.first_lanes;
        let mut new_first_lanes = placed.min(old_first_lanes);
        let mut dst = placed;
        let mut is_all_at_frame_start = remaining > 0 && self.frame_start > 0;
        for idx in 0..remaining {
            let i = self.sweep.unresolved[idx] as usize;
            if self.sweep.unresolved_lo[i] != 0 {
                is_all_at_frame_start = false;
                break;
            }
        }
        let mut prev_place = self.frame_start;
        for idx in 0..remaining {
            let i = self.sweep.unresolved[idx] as usize;
            let src = placed + i;
            if src < old_first_lanes {
                new_first_lanes += 1;
            }
            let lo = self.sweep.unresolved_lo[i] as u64;
            let new_place = if is_all_at_frame_start {
                self.frame_start
            } else {
                // Keep every placed target strictly `> self.frame_start` so `read_block` never underflows.
                let candidate = self.frame_start + lo.max(1);
                let orig = self.targets.place(src);
                if candidate >= prev_place && candidate <= orig {
                    candidate
                } else {
                    orig
                }
            };
            prev_place = new_place;
            self.targets.rows[dst] = self.targets.rows[src];
            self.targets.keys[dst] = self.targets.keys[src];
            self.targets.through[dst] = new_place as i64;
            if HAS_AFTER {
                self.targets.after[dst] = self.targets.after[src];
            }
            dst += 1;
        }
        self.targets.rows.truncate(dst);
        self.targets.keys.truncate(dst);
        self.targets.through.truncate(dst);
        if HAS_AFTER {
            self.targets.after.truncate(dst);
        }
        self.targets.first_lanes = new_first_lanes;
        self.waiting.begin(dst)?;
        self.make_room(keys)?;
        if is_all_at_frame_start {
            self.waiting.push(&self.targets.keys[placed..dst], placed);
            self.targets.left = placed;
            self.cursor = self.frame_start;
        } else if dst > placed {
            self.targets.left = dst;
            self.cursor = self.targets.place(dst - 1);
        } else {
            self.targets.left = placed;
            self.cursor = self.frame_start;
        }
        self.bound = i64::MAX;
        self.block_rows = FIRST_BLOCK;
        Ok(None)
    }

    /// Single-pass backward scan using an L1-resident bitset of wanted symbol codes for sparse
    /// queries over high-cardinality `SYMBOL` dictionaries (> 4,096 symbols).
    ///
    /// # Safety
    /// The open frame memory is still readable, `raw_right.len() == self.frame.row_count()`, and
    /// `self.sweep.wanted_bits.len() >= info.key_count().div_ceil(64)`.
    unsafe fn run_sparse_symbol_bitset_scan<const HAS_AFTER: bool>(
        &mut self,
        keys: &SearchKeys,
        info: DirectSymbolInfo,
        raw_right: &[u32],
        allow_direct: bool,
    ) -> KernelResult<Option<Progress>> {
        let placed = self.targets.placed;
        let total = self.targets.left;
        let in_frame = total - placed;
        let sym_count = info.sym_count;

        self.sweep.sparse_matched.clear();
        self.sweep.sparse_matched.resize(in_frame, NO_ROW)?;
        self.sweep.unresolved_lo.clear();
        self.sweep.unresolved_lo.resize(in_frame, u32::MAX)?;
        self.sweep.bitset_keys.clear();
        self.sweep.bitset_keys.reserve(in_frame)?;

        self.waiting.begin(total)?;
        self.make_room(keys)?;
        // SAFETY: forwarded to the caller.
        let times = unsafe { self.frame.times() };

        let wanted_bits = &mut self.sweep.wanted_bits[..];
        let mut next_target = total;
        let mut active_keys = 0usize;
        let mut scanned = 0u64;
        let mut pos =
            ((self.targets.place(total - 1) - self.frame_start) as usize).min(raw_right.len());

        while next_target > placed || active_keys > 0 {
            if active_keys == 0 {
                let target_end = ((self.targets.place(next_target - 1) - self.frame_start)
                    as usize)
                    .min(raw_right.len());
                pos = pos.min(target_end);
            }
            while next_target > placed {
                let t = next_target - 1;
                let t_end =
                    ((self.targets.place(t) - self.frame_start) as usize).min(raw_right.len());
                if t_end < pos {
                    break;
                }
                next_target = t;
                let key = self.targets.keys[t];
                let w = (key >> 6) as usize;
                let mask = 1u64 << (key & 63);
                if (wanted_bits[w] & mask) == 0 {
                    wanted_bits[w] |= mask;
                    let _ = self.sweep.bitset_keys.push(key);
                    active_keys += 1;
                }
                self.waiting.push(&self.targets.keys[t..t + 1], t);
            }
            if active_keys == 0 {
                continue;
            }
            if pos == 0 {
                break;
            }
            let stop = if next_target > placed {
                ((self.targets.place(next_target - 1) - self.frame_start) as usize).min(pos)
            } else {
                0
            };
            let mut r = pos;
            while r > stop && active_keys > 0 {
                r -= 1;
                scanned += 1;
                // SAFETY: `r < pos <= raw_right.len()`.
                let code = unsafe { *raw_right.get_unchecked(r) };
                let key = if code < sym_count {
                    code
                } else if info.is_null_equal && code == NULL_SYMBOL_CODE {
                    sym_count
                } else {
                    continue;
                };
                let w = (key >> 6) as usize;
                let mask = 1u64 << (key & 63);
                // SAFETY: `key < info.key_count()` and `wanted_bits.len() >= key_count.div_ceil(64)`.
                let word = unsafe { *wanted_bits.get_unchecked(w) };
                if (word & mask) != 0 {
                    // SAFETY: as above.
                    unsafe { *wanted_bits.get_unchecked_mut(w) = word & !mask };
                    active_keys -= 1;
                    let row_time = if HAS_AFTER { times[r] } else { 0 };
                    let mut next = self.waiting.take(key);
                    while let Some(t) = next {
                        if !HAS_AFTER || self.targets.is_near::<HAS_AFTER>(t as usize, row_time) {
                            self.sweep.sparse_matched[t as usize - placed] = r as u32;
                        }
                        next = self.waiting.before(t);
                    }
                }
            }
            pos = r;
            if HAS_AFTER && active_keys > 0 && pos > 0 {
                let bound = times[pos - 1];
                self.waiting.settle(|_, key, last| {
                    if !self.targets.is_near::<true>(last as usize, bound) {
                        let w = (key >> 6) as usize;
                        let mask = 1u64 << (key & 63);
                        if (wanted_bits[w] & mask) != 0 {
                            wanted_bits[w] &= !mask;
                            active_keys -= 1;
                        }
                        true
                    } else {
                        false
                    }
                });
            }
        }

        for &key in self.sweep.bitset_keys.iter() {
            let w = (key >> 6) as usize;
            if let Some(word) = wanted_bits.get_mut(w) {
                *word &= !(1u64 << (key & 63));
            }
        }
        self.sweep.bitset_keys.clear();

        let mut unresolved_count = 0usize;
        if active_keys > 0 && self.frame_start > 0 {
            self.waiting.settle(|waiting, _key, last| {
                let mut next = Some(last);
                while let Some(t) = next {
                    self.sweep.unresolved_lo[t as usize - placed] = 0;
                    unresolved_count += 1;
                    next = waiting.before(t);
                }
                true
            });
        }
        self.rows_read += scanned;
        self.cursor = self.targets.place(total - 1);

        let is_direct_eligible = allow_direct
            && !self.from_other_frame
            && placed == 0
            && self.held.is_copied()
            && self.frame_can_gather_direct();
        if is_direct_eligible && unresolved_count == 0 {
            for i in 0..in_frame {
                let row = self.sweep.sparse_matched[i];
                if row != NO_ROW {
                    self.found[self.targets.rows[placed + i] as usize] = row;
                }
            }
            self.targets.left = 0;
            self.is_direct_frame = true;
            return Ok(Some(Progress::HasOutput));
        }

        self.sweep.pairs.clear();
        self.sweep.unresolved.clear();
        let mut has_resolved_from_track = false;
        for i in 0..in_frame {
            let target = placed + i;
            let row = self.sweep.sparse_matched[i];
            if row != NO_ROW {
                let out_row = self.targets.rows[target];
                self.sweep
                    .pairs
                    .push(((row as u64) << 32) | (out_row as u64))?;
            } else if self.sweep.unresolved_lo[i] != u32::MAX {
                let key = self.targets.keys[target];
                match self.track.latest(key, self.frame_start) {
                    Ok(NO_ROW) => {}
                    Ok(held_row) => {
                        has_resolved_from_track = true;
                        let time = if HAS_AFTER {
                            self.held.time_of(held_row)
                        } else {
                            0
                        };
                        if self.targets.is_near::<HAS_AFTER>(target, time) {
                            self.found[self.targets.rows[target] as usize] = held_row;
                        }
                    }
                    Err(_) => {
                        self.sweep.unresolved.push(i as u32)?;
                    }
                }
            }
        }
        if has_resolved_from_track {
            self.from_other_frame = true;
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.materialize_frame_pairs() }?;

        let remaining = self.sweep.unresolved.len();
        if remaining == 0 && placed == 0 {
            self.targets.left = 0;
            // SAFETY: forwarded to the caller.
            unsafe { self.end(allow_direct) }?;
            return Ok(Some(Progress::HasOutput));
        }

        let old_first_lanes = self.targets.first_lanes;
        let mut new_first_lanes = placed.min(old_first_lanes);
        let mut dst = placed;
        for idx in 0..remaining {
            let i = self.sweep.unresolved[idx] as usize;
            let src = placed + i;
            if src < old_first_lanes {
                new_first_lanes += 1;
            }
            self.targets.rows[dst] = self.targets.rows[src];
            self.targets.keys[dst] = self.targets.keys[src];
            self.targets.through[dst] = self.frame_start as i64;
            if HAS_AFTER {
                self.targets.after[dst] = self.targets.after[src];
            }
            dst += 1;
        }
        self.targets.rows.truncate(dst);
        self.targets.keys.truncate(dst);
        self.targets.through.truncate(dst);
        if HAS_AFTER {
            self.targets.after.truncate(dst);
        }
        self.targets.first_lanes = new_first_lanes;
        self.waiting.begin(dst)?;
        self.make_room(keys)?;
        self.waiting.push(&self.targets.keys[placed..dst], placed);
        self.targets.left = placed;
        self.cursor = self.frame_start;
        self.bound = i64::MAX;
        self.block_rows = FIRST_BLOCK;
        Ok(None)
    }

    /// Materializes packed `(frame_row << 32) | out_row` pairs from the open frame into
    /// [`HeldRows`], deduplicating identical `frame_row` values.
    ///
    /// # Safety
    /// The open frame is readable and every `frame_row` is `< self.frame.row_count()`.
    unsafe fn materialize_frame_pairs(&mut self) -> KernelResult<()> {
        if self.sweep.pairs.is_empty() {
            return Ok(());
        }
        self.sweep.pairs.sort_unstable();
        let mut prev_row = u32::MAX;
        let mut prev_place = NO_ROW;
        for i in 0..self.sweep.pairs.len() {
            let pair = self.sweep.pairs[i];
            let frame_row = (pair >> 32) as u32;
            let out_row = pair as u32;
            if frame_row != prev_row {
                self.from_other_frame |= self.held.is_full();
                // SAFETY: forwarded to the caller.
                prev_place = unsafe { self.held.take(&self.frame, frame_row as usize) }?;
                prev_row = frame_row;
            }
            self.found[out_row as usize] = prev_place;
        }
        self.sweep.pairs.clear();
        Ok(())
    }

    /// Reads the keys of the rows before the cursor, and lists those that count. `oldest` is the
    /// first target that waits: with a TOLERANCE the rows end where neither it nor a target that
    /// begins to wait among them allows a match.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn read_block(
        &mut self,
        table: &Table,
        keys: &mut SearchKeys,
        oldest: usize,
    ) -> KernelResult<()> {
        let mut low = self.cursor.saturating_sub(self.block_rows as u64);
        low = low.max(self.frame_start).max(self.floor);
        low = low.max(self.track.next_learned());
        if !self.spec.is_filtered && table.is_multi_driver() {
            if let (Some(&key_col), Some(key_kind)) =
                (self.spec.right_keys.first(), keys.shared_segment_kind())
            {
                let next_target = if self.targets.left > self.targets.placed {
                    self.targets.place(self.targets.left - 1)
                } else {
                    self.frame_start
                };
                let min_start = next_target
                    .max(self.frame_start)
                    .max(self.track.next_learned());
                if let Some(prev_end) =
                    table.nearest_published_end_below(self.cursor, min_start, key_col, key_kind)
                {
                    low = low.max(prev_end);
                }
                if let Some(frame_num) = self.frame.number() {
                    let rel_end = (self.cursor - self.frame_start) as usize;
                    let frame_rows = self.frame.row_count();
                    let is_seg_top = rel_end > 0
                        && (rel_end.is_multiple_of(SHARED_SEG_ROWS) || rel_end == frame_rows);
                    if is_seg_top && self.backward_seg.is_none() {
                        let seg_idx = (rel_end - 1) / SHARED_SEG_ROWS;
                        let seg_start = seg_idx * SHARED_SEG_ROWS;
                        if table.needs_segment(frame_num, seg_idx, key_col, key_kind) {
                            self.backward_seg = Some((frame_num, seg_idx, seg_start, rel_end));
                        }
                    }
                    if let Some((bf, _, bs, _)) = self.backward_seg {
                        if bf == frame_num {
                            let bs_place = self.frame_start + bs as u64;
                            if bs_place < self.cursor {
                                low = low.max(bs_place);
                            }
                        } else {
                            self.backward_seg = None;
                        }
                    }
                }
            }
        }
        // SAFETY: forwarded to the caller, here and below.
        let times = unsafe { self.frame.times() };
        let mut after = self.targets.after.get(oldest).copied();
        for target in (self.targets.placed..self.targets.left).rev() {
            let place = self.targets.place(target);
            // the last row that may match it
            let time = times[(place - self.frame_start) as usize - 1];
            if place < low || after.is_some_and(|after| time <= after) {
                break;
            }
            self.waiting.announce(self.targets.keys[target]);
            if let Some(&target_after) = self.targets.after.get(target) {
                after = Some(after.map_or(target_after, |current| current.min(target_after)));
            }
        }
        if let Some(after) = after {
            let near = (low - self.frame_start) as usize..(self.cursor - self.frame_start) as usize;
            low += times[near].partition_point(|&time| time <= after) as u64;
        }
        let rows = (self.cursor - low) as usize;
        let first = (low - self.frame_start) as usize;
        self.bound = times[first.saturating_sub(1)];
        if self.targets.left == 0 {
            if keys.is_full() {
                // the table has more keys than the query has memory for
                self.end_learning()?;
                self.may_learn = false;
            }
            let reads_far = self.has_learned || self.read_below >= LEARN_AFTER;
            if reads_far && self.may_learn && self.learns_before.is_none() {
                self.learns_before = Some(self.cursor);
            }
            self.read_below += rows as u64;
        }
        unsafe { self.list_block(keys, first, rows) }?;
        self.block.done = 0;
        self.block_rows = (self.block_rows * 2).min(READ_ROWS);
        self.cursor = low;
        Ok(())
    }

    /// Makes `rows` rows of the frame from `first` on the block, and lists those that a left
    /// row waits for, or that a search which learns does not know. The others, and those that do
    /// not pass the filter as far as the caller knows, do not count.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    pub(super) unsafe fn list_block(
        &mut self,
        keys: &mut SearchKeys,
        first: usize,
        rows: usize,
    ) -> KernelResult<()> {
        self.block.first = first;
        self.block.rows.clear();
        // SAFETY: forwarded to the caller, here and below.
        if !unsafe { self.frame.passing() }.has_any(first..first + rows) {
            return Ok(());
        }
        unsafe { self.read_keys(keys, first, rows) }?;
        let Self { block, frame, waiting, track, tier, .. } = self;
        let (Block { keys, rows, .. }, passing) = (block, unsafe { frame.passing() });
        match self.learns_before {
            // no row waits for a key that a search knows
            Some(_) => {
                let place = self.frame_start + first as u64;
                let counts = |keys, at| track.unknown(keys, place + at as u64);
                list_rows(*tier, keys, first, passing, rows, counts)
            }
            None => list_rows(*tier, keys, first, passing, rows, |keys, _| {
                waiting.have(keys)
            }),
        }?;
        // the search goes back
        self.block.rows.reverse();
        Ok(())
    }

    /// Reads the keys of `rows` rows of the frame from `first` on as those of the block.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn read_keys(
        &mut self,
        keys: &mut SearchKeys,
        first: usize,
        rows: usize,
    ) -> KernelResult<()> {
        self.rows_read += rows as u64;
        self.block.keys.clear();
        self.block.keys.resize(rows, 0)?;
        self.key_descs.clear();
        for &column in self.spec.right_keys.iter() {
            self.key_descs
                .push(self.frame.column_from(column, first)?)?;
        }
        let (spec, is_learning) = (&self.spec.keys, self.learns_before.is_some());
        let numbers = &mut self.block.keys;
        // SAFETY: forwarded to the caller.
        unsafe { keys.read_frame(spec, &self.key_descs, is_learning, numbers) }?;
        if is_learning {
            self.make_room(keys)?;
        }
        Ok(())
    }

    /// Ends the wait of the targets for the rows `rows` of the block.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn walk(&mut self, rows: Range<usize>) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, in both arms.
        match self.targets.has_after() {
            true => unsafe { self.walk_rows::<true>(rows) },
            false => unsafe { self.walk_rows::<false>(rows) },
        }
    }

    /// See [`TableSearch::walk`].
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn walk_rows<const HAS_AFTER: bool>(&mut self, rows: Range<usize>) -> KernelResult<()> {
        for at in rows {
            let row = self.block.rows[at] as usize;
            let key = self.block.keys[row - self.block.first];
            let place = self.frame_start + row as u64;
            self.targets.wait_from(place + 1, &mut self.waiting);
            let track = &self.track;
            let learns_before = self.learns_before.filter(|_| !track.is_known(key, place));
            let last = self.waiting.take(key);
            if last.is_none() && learns_before.is_none() {
                continue;
            }
            // SAFETY: forwarded to the caller, here and below.
            self.from_other_frame |= self.held.is_full();
            let number = unsafe { self.held.take(&self.frame, row) }?;
            if let Some(old) = learns_before.and_then(|before| self.track.note(key, before, number))
            {
                self.held.note(old, number)?;
            }
            if let Some(last) = last {
                let time = unsafe { self.frame.times() }[row];
                let (targets, found) = (&self.targets, &mut self.found);
                targets.match_all::<HAS_AFTER>(&self.waiting, last, (number, time), found);
            }
        }
        Ok(())
    }

    /// Ends the wait of the targets that need the value of the filter for a row of the frame,
    /// which failed. The search learns nothing about the keys of this batch.
    ///
    /// # Safety
    /// The data of the error is readable, and so is the frame.
    unsafe fn fail(&mut self, row: usize, error: CellError) -> KernelResult<()> {
        self.targets
            .wait_from(self.frame_start + row as u64 + 1, &mut self.waiting);
        (self.may_learn, self.learns_before) = (false, None);
        // SAFETY: forwarded to the caller.
        let time = unsafe { self.frame.times() }[row];
        let mut next = self.waiting.take(self.block.keys[row - self.block.first]);
        while let Some(target) = next {
            let row = self.targets.rows[target as usize];
            let is_first = self.failure().is_none_or(|known| row < known.row);
            let after = self.targets.after.get(target as usize);
            if is_first && after.is_none_or(|&after| time > after) {
                self.failure.clear();
                // SAFETY: forwarded to the caller.
                unsafe { self.failure.push(CellError { row, ..error }) }?;
            }
            next = self.waiting.before(target);
        }
        Ok(())
    }

    /// Writes the rows that the caller has to filter to `batch`.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn select_candidates(&mut self, batch: &mut RowBatch) -> KernelResult<()> {
        let rows = &self.block.rows[self.block.done..];
        // SAFETY: the rows are those of the frame, and stay until the search goes on.
        unsafe {
            batch.borrow_rows(rows);
            for desc in self.frame.columns() {
                batch.select(desc)?;
            }
        }
        batch.end(rows.len(), None)
    }

    /// Ends the search: notes what it found for the next one.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn end(&mut self, allow_direct: bool) -> KernelResult<()> {
        let track = &mut self.track;
        if !self.failure.records().is_empty() {
            track.forget();
            // SAFETY: forwarded to the caller.
            unsafe { self.held.copy_taken(&self.frame) }?;
            return Ok(());
        }
        // a key has one of the first lanes, unless that is before the table
        let has_after = self.targets.has_after();
        let Targets { rows, keys, through: places, first_lanes, .. } = &self.targets;
        let targets = keys.iter().zip(places.iter()).zip(rows.iter());
        for ((&key, &place), &row) in targets.take(*first_lanes) {
            let row = self.found[row as usize];
            // Under a TOLERANCE (`has_after`), `NO_ROW` only proves no match within this row's
            // tolerance window, not that no passing row exists before `place` for another row
            // sharing `place` with a wider lower bound (e.g. mixed NANO/MICRO precision).
            if has_after && row == NO_ROW {
                continue;
            }
            if let Some(old) = track.note(key, place as u64, row) {
                self.held.note(old, row)?;
            }
        }
        self.has_learned = self.learns_before.is_some();
        self.end_learning()?;
        if allow_direct
            && !self.from_other_frame
            && !self.held.is_copied()
            && self.frame_can_gather_direct()
        {
            self.is_direct_taken = true;
            return Ok(());
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.held.copy_taken(&self.frame) }
    }

    /// Whether the caller can gather the search output directly from the open frame.
    pub(crate) fn is_direct(&self) -> bool {
        self.is_direct_frame || self.is_direct_taken
    }

    /// Discards deferred direct-gather state after an error between [`TableSearch::next_direct`]
    /// and the completion of [`TableSearch::share_direct`].
    pub(crate) fn abort_direct(&mut self) {
        if self.is_direct_frame || self.is_direct_taken {
            self.is_direct_frame = false;
            self.is_direct_taken = false;
            self.held.discard_taken();
            self.track.forget();
            self.sweep.clear();
        }
    }

    /// Whether every output column of the open frame is dense fixed-width with zero errors.
    fn frame_can_gather_direct(&self) -> bool {
        let rows = self.frame.row_count();
        if self.frame.number().is_none() || rows == 0 {
            return false;
        }
        let max_row = rows - 1;
        let cols = self.frame.columns();
        self.spec.output.iter().all(|&(col, ty)| {
            let Some(width) = ty.vector_width() else {
                return false;
            };
            cols.get(col as usize)
                .is_some_and(|desc| dense_fixed_src(desc, ty, width, max_row).is_some())
        })
    }

    /// Gathers the first `count` rows of `found[first..first + count]` directly from the open
    /// frame into `batch`, then copies only `Use::Notes` rows into `HeldRows` (if any).
    ///
    /// # Safety
    /// The open frame memory is still readable and [`TableSearch::is_direct`] is true.
    pub(crate) unsafe fn share_direct(
        &mut self,
        first: usize,
        count: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let is_direct_frame = self.is_direct_frame;
        let is_direct_taken = self.is_direct_taken;
        self.is_direct_frame = false;
        self.is_direct_taken = false;
        debug_assert!(is_direct_frame || is_direct_taken);
        let result = (|| -> KernelResult<()> {
            let frame_rows = self.frame.row_count();
            let max_row = frame_rows.saturating_sub(1);
            let cols = self.frame.columns();
            let layout = self.held.rows().layout();
            let null_row = self.held.rows().null_row();
            let found = self.found.get(first..first + count).unwrap_or_default();
            for (at, &(col, ty)) in self.spec.output.iter().enumerate() {
                let desc = &cols[col as usize];
                let field = layout.field(at)?;
                let width = field.width;
                let symbols = if ty == SqlType::SYMBOL {
                    desc.symbols
                } else {
                    0
                };
                let (src, step_bytes) = dense_fixed_src(desc, ty, width, max_row)
                    .ok_or_else(|| KernelError::invalid("frame column is not dense fixed-width"))?;
                // SAFETY: `null_row` has `layout.stride()` initialized bytes covering `field`.
                let null_ptr = unsafe { null_row.add(field.offset) };
                batch.compute(ty, symbols, |values, _| {
                    // SAFETY: `dense_fixed_src` validated bounds and alignment for all frame rows
                    // `0..frame_rows`, and every non-`NO_ROW` index comes from this open frame.
                    unsafe {
                        gather_fixed_from_frame(
                            self.tier,
                            src,
                            step_bytes,
                            frame_rows,
                            width,
                            null_ptr,
                            found,
                            is_direct_frame,
                            &self.held,
                            values,
                        )
                    }
                })?;
            }
            Ok(())
        })();
        if is_direct_taken {
            let copy = result.and_then(|()| {
                // SAFETY: forwarded to the caller.
                unsafe { self.held.copy_noted_only(&self.frame) }
            });
            if copy.is_err() {
                self.held.discard_taken();
                self.track.forget();
                self.sweep.clear();
            }
            return copy;
        }
        if result.is_err() {
            self.sweep.clear();
        }
        result
    }

    /// Notes the rows that the search learned, from the cursor on, if it does learn.
    fn end_learning(&mut self) -> KernelResult<()> {
        match self.learns_before.take() {
            Some(before) => self.track.learn(self.cursor..before),
            None => Ok(()),
        }
    }
}

/// Gathers fixed-width values directly from an open frame column when `found` stores raw frame rows.
struct GatherDirectFrame<'a, T: Copy> {
    src: *const u8,
    step_bytes: usize,
    null: T,
    found: &'a [u32],
    dst: &'a mut [T],
}

impl<T: Copy> SimdTask for GatherDirectFrame<'_, T> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { src, step_bytes, null, found, dst } = self;
        for (out, &entry) in dst.iter_mut().zip(found) {
            let is_null = entry == NO_ROW;
            let row = select_unpredictable(is_null, 0, entry as usize);
            // SAFETY: caller guarantees `frame_rows > 0` and every non-`NO_ROW` entry `< frame_rows`.
            let val = unsafe { (src.add(row * step_bytes) as *const T).read_unaligned() };
            *out = select_unpredictable(is_null, null, val);
        }
    }
}

/// Gathers fixed-width values directly from an open frame column via `HeldRows::frame_row_of`.
struct GatherHeldFrame<'a, T: Copy> {
    src: *const u8,
    step_bytes: usize,
    null: T,
    found: &'a [u32],
    held: &'a HeldRows,
    dst: &'a mut [T],
}

impl<T: Copy> SimdTask for GatherHeldFrame<'_, T> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { src, step_bytes, null, found, held, dst } = self;
        for (out, &entry) in dst.iter_mut().zip(found) {
            *out = if entry == NO_ROW {
                null
            } else {
                let row = held.frame_row_of(entry) as usize;
                // SAFETY: caller guarantees every non-`NO_ROW` held place maps into `0..frame_rows`.
                unsafe { (src.add(row * step_bytes) as *const T).read_unaligned() }
            };
        }
    }
}

/// Gathers fixed-width values directly from an open frame column into `values`, substituting
/// `null_ptr` for [`NO_ROW`] without data-dependent branches on the direct-frame path.
///
/// # Safety
/// `src` is readable for all row indices in `0..frame_rows` (including all non-`NO_ROW` row
/// indices mapped from `found`), and `null_ptr` points to `width` initialized bytes.
#[allow(clippy::too_many_arguments)]
unsafe fn gather_fixed_from_frame(
    tier: Tier,
    src: *const u8,
    step_bytes: usize,
    frame_rows: usize,
    width: usize,
    null_ptr: *const u8,
    found: &[u32],
    is_direct_frame: bool,
    held: &HeldRows,
    values: &mut crate::kernel::expr::vector::OwnedVector,
) -> KernelResult<()> {
    let count = found.len();
    macro_rules! gather_width {
        ($T:ty) => {{
            // SAFETY: forwarded to the caller; `values.dense` allocates `count` elements of `$T`.
            let null = unsafe { (null_ptr as *const $T).read_unaligned() };
            let dst = values.dense::<$T>(count)?;
            if frame_rows == 0 {
                dst.fill(null);
            } else if is_direct_frame {
                dispatch(
                    tier,
                    GatherDirectFrame { src, step_bytes, null, found, dst },
                );
            } else {
                dispatch(
                    tier,
                    GatherHeldFrame { src, step_bytes, null, found, held, dst },
                );
            }
        }};
    }
    match width {
        1 => gather_width!(u8),
        2 => gather_width!(u16),
        4 => gather_width!(u32),
        8 => gather_width!(u64),
        16 => gather_width!([u64; 2]),
        32 => gather_width!([u64; 4]),
        _ => return Err(KernelError::invalid("unsupported fixed width")),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    /// Reference oracle using the generic row-major `Targets::begin` + `Targets::finish`
    /// (`sort_run`) path.
    #[allow(clippy::too_many_arguments)]
    fn assert_begin_horizon_matches_oracle(
        keys: &[u32],
        times: &[i64],
        offsets: &[i64],
        clocks: Clocks,
        base: usize,
        check: Option<&[u8]>,
        first_time: i64,
        label: &str,
    ) {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let tier = Tier::detect();

        // Oracle: row-major fill + `Targets::begin` + `Targets::finish` (`sort_run`).
        let mut oracle = Targets::new(tier, alloc);
        oracle
            .through
            .resize(times.len() * offsets.len(), 0)
            .unwrap();
        for (chunk, &t) in oracle.through.chunks_mut(offsets.len()).zip(times) {
            for (dst, &off) in chunk.iter_mut().zip(offsets) {
                *dst = eval_horizon_bound(t, off, clocks);
            }
        }
        oracle
            .begin(tier, keys, offsets.len(), base, check, first_time)
            .unwrap();
        oracle.finish(tier, base).unwrap();

        // Actual: `Targets::begin_horizon`.
        let mut actual = Targets::new(tier, alloc);
        actual
            .begin_horizon(tier, keys, times, offsets, clocks, base, check, first_time)
            .unwrap();

        assert_eq!(actual.through.len(), oracle.through.len(), "{label}: len");
        assert_eq!(actual.rows.len(), actual.through.len(), "{label}: rows len");
        assert_eq!(actual.keys.len(), actual.through.len(), "{label}: keys len");
        assert_eq!(actual.placed, oracle.placed, "{label}: placed");
        assert_eq!(actual.left, oracle.left, "{label}: left");
        assert_eq!(actual.next_first, oracle.next_first, "{label}: next_first");
        assert_eq!(
            actual.first_lanes, oracle.first_lanes,
            "{label}: first_lanes"
        );
        assert!(
            is_ascending(tier, &actual.through),
            "{label}: actual.through not ascending"
        );
        assert_eq!(
            &actual.through[..],
            &oracle.through[..],
            "{label}: sorted timestamps differ"
        );

        let mut actual_triples: Vec<(i64, u32, u32)> = actual
            .through
            .iter()
            .zip(actual.rows.iter())
            .zip(actual.keys.iter())
            .map(|((&t, &r), &k)| (t, r, k))
            .collect();
        let mut oracle_triples: Vec<(i64, u32, u32)> = oracle
            .through
            .iter()
            .zip(oracle.rows.iter())
            .zip(oracle.keys.iter())
            .map(|((&t, &r), &k)| (t, r, k))
            .collect();
        actual_triples.sort_unstable();
        oracle_triples.sort_unstable();
        assert_eq!(actual_triples, oracle_triples, "{label}: target multiset");

        let mut excess = Excess::new(usize::MAX);
        actual.renew(&mut excess);
        oracle.renew(&mut excess);
        drop((actual, oracle));
        assert_eq!(tas.rss_mem_used(), 0, "{label}: leak");
    }

    #[test]
    fn begin_horizon_matches_sort_run_oracle_across_all_shapes() {
        let same_micro = Clocks::new(SqlType::TIMESTAMP_MICRO, SqlType::TIMESTAMP_MICRO).unwrap();
        let micro_nano = Clocks::new(SqlType::TIMESTAMP_MICRO, SqlType::TIMESTAMP_NANO).unwrap();
        let nano_micro = Clocks::new(SqlType::TIMESTAMP_NANO, SqlType::TIMESTAMP_MICRO).unwrap();
        let same_nano = Clocks::new(SqlType::TIMESTAMP_NANO, SqlType::TIMESTAMP_NANO).unwrap();

        // 1. Exact `first_time` partial-prefix counterexample where lane 0's filtered `lo` (1000)
        //    <= lane 1's filtered `lo` (1010), yet lane 2's filtered `lo` (105) < lane 0's `hi` (1000)!
        assert_begin_horizon_matches_oracle(
            &[1, 2],
            &[10, 1_000],
            &[0, 10, 95],
            same_micro,
            0,
            None,
            100,
            "first_time_partial_prefix_counterexample",
        );

        // 2. Empty, single-row, single-lane, all filtered out, all NO_NUMBER / check=0.
        assert_begin_horizon_matches_oracle(&[], &[], &[0, 10], same_micro, 0, None, 0, "empty");
        assert_begin_horizon_matches_oracle(
            &[NO_NUMBER, NO_NUMBER],
            &[100, 200],
            &[-5, 0, 5],
            same_micro,
            0,
            None,
            0,
            "all_no_key",
        );
        assert_begin_horizon_matches_oracle(
            &[1, 2],
            &[100, 200],
            &[-5, 0, 5],
            same_micro,
            7,
            Some(&[0, 0]),
            0,
            "all_check_false",
        );
        assert_begin_horizon_matches_oracle(
            &[1, 2, 3],
            &[10, 20, 30],
            &[-5, 0, 5],
            same_micro,
            0,
            None,
            1_000,
            "all_before_first_time",
        );
        assert_begin_horizon_matches_oracle(
            &[5],
            &[1_000],
            &(0..64).map(|i| i * 3 - 50).collect::<Vec<_>>(),
            same_micro,
            13,
            None,
            980,
            "single_row_64_offsets",
        );
        assert_begin_horizon_matches_oracle(
            &(0..64).collect::<Vec<_>>(),
            &(0..64).map(|i| 100 + i * 5).collect::<Vec<_>>(),
            &[42],
            same_micro,
            5,
            None,
            200,
            "64_rows_single_offset",
        );

        // 3. Disjoint wide-span offsets (Fast Path 1 by lanes), disjoint sparse rows (by rows),
        //    2-way overlapping, mixed disjoint + 2-way + K-way clusters, duplicate offsets,
        //    and transpose (V < K).
        let dense_times: Vec<i64> = (0..128).map(|i| 10_000 + i * 2).collect();
        let dense_keys: Vec<u32> = (0..128).map(|i| (i % 7) as u32).collect();
        assert_begin_horizon_matches_oracle(
            &dense_keys,
            &dense_times,
            &[-50_000, -10_000, 0, 10_000, 30_000, 60_000],
            same_micro,
            0,
            None,
            i64::MIN,
            "wide_span_disjoint_lanes",
        );
        assert_begin_horizon_matches_oracle(
            &dense_keys,
            &dense_times,
            &[-50_000, 0, 5, 10, 10, 10_000, 10_005, 60_000],
            same_micro,
            0,
            None,
            -49_900,
            "mixed_disjoint_2way_kway_duplicates",
        );
        let sparse_times: Vec<i64> = (0..32).map(|i| i * 100_000).collect();
        let sparse_keys: Vec<u32> = (0..32).map(|i| (i % 5) as u32).collect();
        assert_begin_horizon_matches_oracle(
            &sparse_keys,
            &sparse_times,
            &[-100, -50, 0, 0, 50, 100],
            same_micro,
            0,
            None,
            50_000,
            "sparse_disjoint_rows",
        );
        // Transpose `V = 5 < K = 64` overlapping
        let small_times = [100i64, 102, 105, 110, 112];
        let small_keys = [0u32, 1, 2, 3, 4];
        let offsets_64: Vec<i64> = (0..64).map(|i| (i / 2) * 3 - 20).collect();
        assert_begin_horizon_matches_oracle(
            &small_keys,
            &small_times,
            &offsets_64,
            same_micro,
            0,
            None,
            95,
            "transpose_5_rows_64_offsets",
        );
        // Transpose `V = 2 < K = 16` overlapping (2-way by rows)
        assert_begin_horizon_matches_oracle(
            &[0, 1],
            &[100, 103],
            &(0..16).map(|i| i * 2).collect::<Vec<_>>(),
            same_micro,
            0,
            None,
            104,
            "transpose_2_rows_16_offsets",
        );

        // 4. NULL_TIME, i64::MIN + 1, i64::MAX, and clamping/rounding across all 4 Clocks.
        let extreme_times = [
            NULL_TIME,
            NULL_TIME,
            i64::MIN + 100,
            -10_000,
            -1,
            0,
            1,
            10_000,
            i64::MAX - 100,
        ];
        let extreme_keys: Vec<u32> = (0..extreme_times.len() as u32).collect();
        let extreme_offsets = [-99, -50, 0, 0, 50, 100];
        for (name, clocks) in [
            ("same_micro", same_micro),
            ("micro_nano", micro_nano),
            ("nano_micro", nano_micro),
            ("same_nano", same_nano),
        ] {
            for first_time in [i64::MIN, i64::MIN + 1, -50, 0, i64::MAX] {
                assert_begin_horizon_matches_oracle(
                    &extreme_keys,
                    &extreme_times,
                    &extreme_offsets,
                    clocks,
                    0,
                    None,
                    first_time,
                    &format!("extremes_{name}_{first_time}"),
                );
            }
        }

        // 5. Unsorted fallback & partial check/NO_NUMBER filtering across K = 1, 2, 3, 16, 64.
        let mut rng = StdRng::seed_from_u64(0x0072_2026);
        for k in [1usize, 2, 3, 4, 7, 16, 64] {
            for v in [1usize, 2, 3, 5, 17, 128] {
                for sorted in [true, false] {
                    let mut times: Vec<i64> = (0..v)
                        .map(|_| {
                            if rng.random_range(0..12) == 0 {
                                NULL_TIME
                            } else {
                                rng.random_range(-500..500)
                            }
                        })
                        .collect();
                    if sorted {
                        times.sort_unstable();
                    }
                    let mut offsets: Vec<i64> =
                        (0..k).map(|_| rng.random_range(-300..300)).collect();
                    offsets.sort_unstable();
                    let keys: Vec<u32> = (0..v)
                        .map(|_| {
                            if rng.random_range(0..8) == 0 {
                                NO_NUMBER
                            } else {
                                rng.random_range(0..10)
                            }
                        })
                        .collect();
                    let check_buf: Vec<u8> = (0..v)
                        .map(|_| u8::from(rng.random_range(0..4) != 0))
                        .collect();
                    let check = if rng.random() {
                        Some(check_buf.as_slice())
                    } else {
                        None
                    };
                    let first_time = [i64::MIN, -400, 0, 200][rng.random_range(0..4)];
                    let clocks = [same_micro, micro_nano, nano_micro][rng.random_range(0..3)];
                    assert_begin_horizon_matches_oracle(
                        &keys,
                        &times,
                        &offsets,
                        clocks,
                        rng.random_range(0..20),
                        check,
                        first_time,
                        &format!("rand_k{k}_v{v}_sorted{sorted}"),
                    );
                }
            }
        }
    }

    struct FindLastTask<'a> {
        data: &'a [u32],
        needle: u32,
    }

    impl SimdTask for FindLastTask<'_> {
        type Output = Option<usize>;

        #[inline(always)]
        fn run<S: Simd>(self, _simd: S) -> Option<usize> {
            find_last_u32_simd(self.data, self.needle)
        }
    }

    #[test]
    fn find_last_u32_simd_matches_oracle_across_all_tiers_and_distances() {
        use crate::kernel::simd::Isa;

        let tiers: Vec<Tier> = Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect();
        assert!(!tiers.is_empty());

        // 1. Empty and every length from 1..=135 with single and multiple hits.
        for &tier in &tiers {
            assert_eq!(dispatch(tier, FindLastTask { data: &[], needle: 7 }), None);
            for len in 1..=135 {
                let mut data = vec![99u32; len];
                // Not found.
                assert_eq!(
                    dispatch(tier, FindLastTask { data: &data, needle: 7 }),
                    None,
                    "tier={} len={len} absent",
                    tier.isa().name()
                );
                // Test boundary positions inside every slice length.
                for pos in [
                    0,
                    1,
                    len / 2,
                    len.saturating_sub(17),
                    len.saturating_sub(16),
                    len - 1,
                ]
                .into_iter()
                .filter(|&p| p < len)
                {
                    data.fill(99);
                    data[pos] = 7;
                    assert_eq!(
                        dispatch(tier, FindLastTask { data: &data, needle: 7 }),
                        Some(pos),
                        "tier={} len={len} pos={pos}",
                        tier.isa().name()
                    );
                }
                // Multiple hits in the same 16-block and 64-block: must return the highest index.
                data.fill(99);
                data[0] = 7;
                if len > 10 {
                    data[len - 10] = 7;
                }
                if len > 3 {
                    data[len - 3] = 7;
                }
                let expected = data.iter().rposition(|&v| v == 7);
                assert_eq!(
                    dispatch(tier, FindLastTask { data: &data, needle: 7 }),
                    expected,
                    "tier={} len={len} multi",
                    tier.isa().name()
                );
            }
        }

        // 2. Exact sparse scan distances including > SPARSE_SCAN_SMALL_KEYS (4096) and special values.
        let total = 4_200usize;
        for needle in [0u32, 1, 42, NULL_SYMBOL_CODE, u32::MAX] {
            let fill = if needle == 123 { 456 } else { 123 };
            let mut data = vec![fill; total];
            for dist in [
                0usize, 1, 2, 15, 16, 17, 63, 64, 65, 127, 128, 129, 1_000, 4_095, 4_096, 4_097,
            ] {
                let idx = total - 1 - dist;
                data.fill(fill);
                data[idx] = needle;
                // Place an earlier duplicate as well to verify highest index wins.
                if idx > 5 {
                    data[idx - 5] = needle;
                }
                for &tier in &tiers {
                    assert_eq!(
                        dispatch(tier, FindLastTask { data: &data, needle }),
                        Some(idx),
                        "tier={} needle={needle} dist={dist}",
                        tier.isa().name()
                    );
                }
            }
        }
    }

    #[test]
    fn simd_helper_tasks_match_oracle_across_all_tiers() {
        use crate::kernel::simd::Isa;

        let tiers: Vec<Tier> = Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect();
        assert!(!tiers.is_empty());

        for &tier in &tiers {
            for len in [0usize, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 65] {
                // 1. AllValidKeys & AllCount
                let mut keys: Vec<u32> = (0..len as u32).collect();
                let mut through: Vec<i64> = (0..len as i64).map(|i| 100 + i).collect();
                assert!(dispatch(tier, AllValidKeys { keys: &keys }));
                assert!(dispatch(
                    tier,
                    AllCount { keys: &keys, through: &through, first_time: 100 }
                ));
                if len > 0 {
                    for bad_pos in [0, len / 2, len - 1] {
                        keys[bad_pos] = NO_NUMBER;
                        assert!(!dispatch(tier, AllValidKeys { keys: &keys }));
                        assert!(!dispatch(
                            tier,
                            AllCount { keys: &keys, through: &through, first_time: 100 }
                        ));
                        keys[bad_pos] = bad_pos as u32;

                        through[bad_pos] = 99;
                        assert!(!dispatch(
                            tier,
                            AllCount { keys: &keys, through: &through, first_time: 100 }
                        ));
                        through[bad_pos] = 100 + bad_pos as i64;
                    }
                }

                // 2. FillIotaU32 (including wrapping past u32::MAX)
                for start in [0u32, 7, u32::MAX - 5] {
                    let mut out = vec![0xDEAD_BEEFu32; len];
                    dispatch(tier, FillIotaU32 { start, out: &mut out });
                    let expected: Vec<u32> =
                        (0..len as u32).map(|i| start.wrapping_add(i)).collect();
                    assert_eq!(
                        out,
                        expected,
                        "FillIotaU32 tier={} len={len}",
                        tier.isa().name()
                    );
                }

                // 3. MaxI64Stride (step = 1 SIMD path + step = 3, 7)
                let vals: Vec<i64> = (0..len as i64)
                    .map(|i| match i % 5 {
                        0 => i64::MIN,
                        1 => -1_000 + i * 17,
                        2 => i64::MAX - (len as i64 - i),
                        _ => i * 13,
                    })
                    .collect();
                for step in [1usize, 3, 7] {
                    let actual = dispatch(tier, MaxI64Stride { values: &vals, step });
                    let expected = vals.iter().step_by(step).copied().fold(i64::MIN, i64::max);
                    assert_eq!(
                        actual,
                        expected,
                        "MaxI64Stride tier={} len={len} step={step}",
                        tier.isa().name()
                    );
                }

                // 4. AddOffsetI64
                for offset in [-1_000i64, 0, 50_000] {
                    let mut dst = vec![0i64; len];
                    dispatch(tier, AddOffsetI64 { src: &vals, offset, dst: &mut dst });
                    let expected: Vec<i64> = vals.iter().map(|&v| v.wrapping_add(offset)).collect();
                    assert_eq!(
                        dst,
                        expected,
                        "AddOffsetI64 tier={} len={len}",
                        tier.isa().name()
                    );
                }

                // 5. SubLoNarrowU32
                let lo = 10_000u64;
                let places: Vec<u64> = (0..len as u64).map(|i| lo + i * 3).collect();
                let mut rels = vec![u32::MAX; len];
                dispatch(tier, SubLoNarrowU32 { src: &places, lo, dst: &mut rels });
                let expected: Vec<u32> = places.iter().map(|&p| (p - lo) as u32).collect();
                assert_eq!(
                    rels,
                    expected,
                    "SubLoNarrowU32 tier={} len={len}",
                    tier.isa().name()
                );
            }
        }
    }
}
