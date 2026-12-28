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
use crate::kernel::time::search::{count_all, is_ascending};
use crate::kernel::time::table::frames::{Frame, FrameRows, Passing, Place, Table};
use crate::kernel::time::table::held::HeldRows;
use crate::kernel::time::table::keys::{SearchKeys, TableKeySpec, READ_ROWS};
use crate::kernel::time::table::track::Track;
use crate::kernel::time::table::waiting::Waiting;
use crate::kernel::time::SIGN;
use alloc_checked::claim::Claim;
use std::ops::Range;
use std::simd::u32x8;
use std::sync::Arc;
use std::{mem, slice};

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

/// Reusable scratch buffers for monotone HORIZON JOIN target generation and K-way merging.
/// Lazily boxed inside [`Targets`] so non-horizon callers pay zero heap allocations.
struct HorizonScratch {
    valid_times: AcVec<i64>,
    valid_keys: AcVec<u32>,
    valid_rows: AcVec<u32>,
    merge: MergeScratch,
}

impl Renew for HorizonScratch {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { valid_times, valid_keys, valid_rows, merge } = self;
        renew_all(&mut [valid_times, valid_keys, valid_rows, merge], excess);
    }
}

impl HorizonScratch {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            valid_times: AcVec::new_in(allocator.clone()),
            valid_keys: AcVec::new_in(allocator.clone()),
            valid_rows: AcVec::new_in(allocator.clone()),
            merge: MergeScratch::new(allocator),
        }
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
        if check.is_none()
            && dispatch(
                tier,
                Loop(
                    #[inline(always)]
                    || all_count(keys, &self.through, first_time),
                ),
            )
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
        self.rows
            .extend(base as u32..(base + self.through.len()) as u32)?;
        if lanes == 1 {
            self.keys.extend_from_slice(keys)?;
        } else {
            for &key in keys {
                self.keys.extend_with(lanes, key)?;
            }
        }
        let through = &self.through[..];
        let latest = #[inline(always)]
        || {
            let mut latest = i64::MIN;
            let mut at = 0;
            while at < through.len() {
                latest = latest.max(through[at]);
                at += lanes;
            }
            latest
        };
        self.next_first = dispatch(tier, Loop(latest));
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

        let all_valid = check.is_none() && keys.iter().all(|&key| key != NO_NUMBER);
        let allocator = self.rows.allocator().clone();
        let scratch = match &mut self.horizon {
            Some(scratch) => scratch,
            none => none.insert(Box::try_new_in(
                HorizonScratch::new(&allocator),
                allocator.clone(),
            )?),
        };
        if !all_valid {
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

        let HorizonScratch { valid_times, valid_keys, valid_rows, merge } = &mut **scratch;
        let v_times: &[i64] = if all_valid { times } else { valid_times };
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
        let v_keys: &[u32] = if all_valid { keys } else { valid_keys };
        let v_rows: Option<&[u32]> = if all_valid { None } else { Some(valid_rows) };
        self.next_first = eval_horizon_bound(v_times[v - 1], offsets[0], clocks);

        // Choose lane-oriented vs row-oriented monotone runs:
        // - Single row or single lane emits directly in O(G).
        // - Disjoint lanes (wide-span offsets) or disjoint rows (sparse timestamps) emit in O(G).
        // - Otherwise choose the smaller run count `min(K, V)` so merge height is `log(min(K, V))`.
        let by_lanes = if lanes == 1 {
            true
        } else if v == 1 {
            false
        } else {
            let lanes_disjoint = (0..lanes - 1).all(|lane| {
                eval_horizon_bound(v_times[v - 1], offsets[lane], clocks)
                    <= eval_horizon_bound(v_times[0], offsets[lane + 1], clocks)
            });
            if lanes_disjoint {
                true
            } else {
                let rows_disjoint = (0..v - 1).all(|row| {
                    eval_horizon_bound(v_times[row], offsets[lanes - 1], clocks)
                        <= eval_horizon_bound(v_times[row + 1], offsets[0], clocks)
                });
                !rows_disjoint && lanes <= v
            }
        };

        let result = if by_lanes {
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
        const PART: usize = 64;
        let through = &mut self.through[..self.placed];
        let first_time = times.first().copied().unwrap_or(i64::MAX);
        if through.last().is_none_or(|&time| time < first_time) {
            return;
        }
        let first = through.partition_point(|&time| time < first_time);
        let mut near = near.min(times.len());
        let mut places = [0; PART];
        for own in through[first..].chunks_mut(PART) {
            let places = &mut places[..own.len()];
            near = count_all(tier, times, own, near, places);
            for (own, place) in own.iter_mut().zip(places) {
                *own = (start + *place) as i64;
            }
        }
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

/// Whether each row has a key, and no bound lies before `first_time`.
#[inline(always)]
fn all_count(keys: &[u32], through: &[i64], first_time: i64) -> bool {
    let mut have_keys = true;
    for &key in keys {
        have_keys &= key != NO_NUMBER;
    }
    let mut are_late = true;
    for &time in through {
        are_late &= time >= first_time;
    }
    have_keys & are_late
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

/// The state of one driver, but for the [`SearchKeys`], which it may share among several
/// searches: then a call of one of them gets the keys, and no other one runs before it ends.
pub struct TableSearch {
    spec: Arc<TableSpec, QdbAllocator>,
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
    /// True when `next_neighbours` stored direct frame row indices in `found` (skipping `HeldRows`).
    is_direct_frame: bool,
    /// True when `end` deferred copying `Use::Notes` so the caller can gather directly from `frame`.
    is_direct_taken: bool,
    /// True once any match of the current search came from `HeldRows` (prior batch or flushed frame).
    from_other_frame: bool,
    failure: CellErrors,
    pub(super) rows_read: u64,
}

/// [`TableSearch::begin`] forgets the rest.
impl Renew for TableSearch {
    fn renew(&mut self, excess: &mut Excess) {
        self.forget();
        (self.block_rows, self.rows_read, self.has_learned) = (FIRST_BLOCK, 0, false);
        (
            self.is_direct_frame,
            self.is_direct_taken,
            self.from_other_frame,
        ) = (false, false, false);
        self.targets.is_rising = true;
        let Self { check, filter, track, held, frame, key_descs, .. } = self;
        renew_all(&mut [check, filter, track, held, frame, key_descs], excess);
        let Self { targets, waiting, block, found, failure, .. } = self;
        let Block { keys, rows, .. } = block;
        renew_all(&mut [targets, waiting, keys, rows, found, failure], excess);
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
            is_direct_frame: false,
            is_direct_taken: false,
            from_other_frame: false,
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
        let check = match self.check.as_deref() {
            Some(check) => Some(&check.values()?[first..end]),
            None => None,
        };
        self.targets.begin_horizon(
            self.tier,
            left_keys,
            times,
            offsets,
            clocks,
            base,
            check,
            table.first_time(),
        )?;
        self.begin_finalize(keys, total_found, go_on)
    }

    /// Resets per-search output state before populating targets and returns the output base row.
    fn begin_reset(&mut self, go_on: bool) -> usize {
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

    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn next_inner(
        &mut self,
        keys: &mut SearchKeys,
        table: &Table,
        batch: &mut RowBatch,
        allow_direct: bool,
    ) -> KernelResult<Progress> {
        batch.clear();
        if !self.spec.is_keyed() && !self.spec.is_filtered {
            // SAFETY: forwarded to the caller, here and below.
            return match self.targets.has_after() {
                true => unsafe { self.next_neighbours::<true>(table, allow_direct) },
                false => unsafe { self.next_neighbours::<false>(table, allow_direct) },
            };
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
                    unsafe { self.end(allow_direct) }?;
                    return Ok(Progress::HasOutput);
                };
                if !unsafe { self.reach_target(table, last) }? {
                    return Ok(Progress::NeedsInput);
                }
                let place = self.targets.place(last);
                if self.cursor != place {
                    self.block_rows = FIRST_BLOCK;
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
                continue;
            }
            if !unsafe { self.reach(table.frame_of(self.cursor - 1)) }? {
                return Ok(Progress::NeedsInput);
            }
            let end = self.frame_start + unsafe { self.frame.times() }.len() as u64;
            if self.cursor > end {
                // the frame has fewer rows than places
                self.cursor = end;
                continue;
            }
            unsafe { self.read_block(keys, oldest as usize) }?;
            let has_values = !self.spec.is_filtered || self.frame.is_decided();
            if !has_values && !self.block.rows.is_empty() {
                self.is_filtering = true;
            } else {
                unsafe { self.walk(0..self.block.rows.len()) }?;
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
    }

    /// Takes the value of the filter for each row of [`Progress::Evaluate`], a BOOLEAN column.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`](crate::kernel::row_store::ColumnReader::read), and the memory of the open frame is still readable.
    pub unsafe fn resolve(&mut self, column: &ColumnDesc) -> KernelResult<()> {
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

    /// Tells whether `frame` is open, and finds the places of the targets in it. If not, the
    /// search is done with the open one and wants this frame.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    pub(super) unsafe fn reach(&mut self, frame: usize) -> KernelResult<bool> {
        if self.frame.number() != Some(frame) {
            if !self.held.is_copied() {
                self.from_other_frame = true;
                // SAFETY: forwarded to the caller, here and below.
                unsafe { self.held.copy_taken(&self.frame) }?;
            }
            self.frame.close();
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

    /// Reads the keys of the rows before the cursor, and lists those that count. `oldest` is the
    /// first target that waits: with a TOLERANCE the rows end where neither it nor a target that
    /// begins to wait among them allows a match.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn read_block(&mut self, keys: &mut SearchKeys, oldest: usize) -> KernelResult<()> {
        let mut low = self.cursor.saturating_sub(self.block_rows as u64);
        low = low.max(self.frame_start).max(self.floor);
        low = low.max(self.track.next_learned());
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
            }
            return copy;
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
                    Loop(
                        #[inline(always)]
                        || {
                            for (out, &entry) in dst.iter_mut().zip(found) {
                                let is_null = entry == NO_ROW;
                                let row =
                                    std::hint::select_unpredictable(is_null, 0, entry as usize);
                                // SAFETY: `frame_rows > 0` so row 0 is valid, and every non-`NO_ROW`
                                // entry is `< frame_rows`.
                                let val = unsafe {
                                    (src.add(row * step_bytes) as *const $T).read_unaligned()
                                };
                                *out = std::hint::select_unpredictable(is_null, null, val);
                            }
                        },
                    ),
                );
            } else {
                dispatch(
                    tier,
                    Loop(
                        #[inline(always)]
                        || {
                            for (out, &entry) in dst.iter_mut().zip(found) {
                                *out = if entry == NO_ROW {
                                    null
                                } else {
                                    let row = held.frame_row_of(entry) as usize;
                                    // SAFETY: every non-`NO_ROW` held place maps into `0..frame_rows`.
                                    unsafe {
                                        (src.add(row * step_bytes) as *const $T).read_unaligned()
                                    }
                                };
                            }
                        },
                    ),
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
}
