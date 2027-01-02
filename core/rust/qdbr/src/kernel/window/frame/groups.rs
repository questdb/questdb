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

//! SQL:2011 `GROUPS` framing and peer-group bound tables.
//!
//! - [`fill_peer_lo`] and [`fill_peer_hi`] compute `[peer_lo[i], peer_hi[i])` for every row of a
//!   run using an 8-lane byte lookup table (zero closures, ~1 instruction/row).
//! - [`GroupsEdges`] computes `GROUPS` frames (and peer-only `RANGE` frames without value offsets)
//!   in O(N) amortized time with zero per-piece allocations:
//!   - O(1) unique-partition bypass directly into [`super::count_rows`] when every row in the
//!     partition is its own peer group;
//!   - 8-lane LUT direct path when neither bound uses a group offset (`CURRENT ROW` / `UNBOUNDED`);
//!   - SIMD [`IsaSimd::write_rows`] peer-start extraction + O(1) amortized [`GroupCursor`] stepping
//!     for arbitrary `PRECEDING`/`FOLLOWING` group counts.

use super::{count_rows, Bound, BoundKind, Frame};
use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::simd::Simd as IsaSimd;
use crate::kernel::window::marks::{every, Marks, NONE};
use crate::kernel::window::Run;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::SimdUint;
use std::simd::{Select, Simd};

type Eight = Simd<u64, 8>;

/// Lookup tables for 8-row peer mark bytes (lowest bit = first of the 8 rows).
struct PeerTables {
    /// 1-based offset of the last set bit at or before lane `r`, or `0` if none.
    lasts: [[u8; 8]; 256],
    /// 0-based offset of the first set bit strictly after lane `r`, or `0` if none.
    nexts: [[u8; 8]; 256],
}

static PEER_TABLES: PeerTables = PeerTables::new();

impl PeerTables {
    const fn new() -> Self {
        let mut tables = Self { lasts: [[0; 8]; 256], nexts: [[0; 8]; 256] };
        let mut marks = 0;
        while marks < 256 {
            let mut row = 0;
            while row < 8 {
                let up_to = marks as u8 & (u8::MAX >> (7 - row));
                let after = marks as u8 & !(u8::MAX >> (7 - row));
                tables.lasts[marks][row] = 8 - up_to.leading_zeros() as u8;
                if after != 0 {
                    tables.nexts[marks][row] = after.trailing_zeros() as u8;
                }
                row += 1;
            }
            marks += 1;
        }
        tables
    }
}

#[inline(always)]
fn wide_u8(numbers: [u8; 8]) -> Eight {
    Simd::from_array(numbers).cast()
}

/// Writes `peer_lo[i]` (start position of the peer group containing row `run.lo + i`) for every
/// row in `run`.
#[inline(always)]
pub(crate) fn fill_peer_lo(peers: Option<&Marks>, run: Run, out: &mut [usize]) {
    let Some(peers) = peers else {
        out.fill(run.start);
        return;
    };
    let len = out.len();
    if len == 0 {
        return;
    }
    let mut cur_lo = if run.lo == run.start {
        run.start
    } else {
        let prev = peers.last_before(run.lo + 1);
        if prev == NONE || prev < run.start {
            run.start
        } else {
            prev
        }
    } as u64;

    let mut first = 0;
    while first < len {
        let chunk_len = (len - first).min(64);
        let mut word = peers.word_from(run.lo + first) & every(chunk_len);
        if first == 0 && run.lo == run.start {
            word |= 1;
        }
        let mut at = 0;
        while at < chunk_len {
            let m = (word >> at) as u8;
            let pos = (run.lo + first + at) as u64;
            let lasts = wide_u8(PEER_TABLES.lasts[m as usize]);
            let is_earlier = lasts.simd_eq(Eight::splat(0));
            let vals = is_earlier.select(
                Eight::splat(cur_lo),
                Eight::splat(pos.wrapping_sub(1)) + lasts,
            );
            if m != 0 {
                cur_lo = pos + (7 - m.leading_zeros() as u64);
            }
            let arr = vals.cast::<usize>().to_array();
            let dst = &mut out[first + at..];
            if let Some(chunk) = dst.first_chunk_mut::<8>() {
                *chunk = arr;
            } else {
                let take = dst.len();
                dst.copy_from_slice(&arr[..take]);
            }
            at += 8;
        }
        first += 64;
    }
}

/// Writes `peer_hi[i]` (exclusive end position of the peer group containing row `run.lo + i`) for
/// every row in `run`.
#[inline(always)]
pub(crate) fn fill_peer_hi(peers: Option<&Marks>, run: Run, out: &mut [usize]) {
    let Some(peers) = peers else {
        out.fill(run.end);
        return;
    };
    let len = out.len();
    if len == 0 {
        return;
    }
    let mut cur_hi = peers.next(run.hi).min(run.end) as u64;
    let words = len.div_ceil(64);
    let mut w_idx = words;
    while w_idx > 0 {
        w_idx -= 1;
        let first = w_idx * 64;
        let chunk_len = (len - first).min(64);
        let mut word = peers.word_from(run.lo + first) & every(chunk_len);
        if first == 0 && run.lo == run.start {
            word |= 1;
        }
        let eights = chunk_len.div_ceil(8);
        let mut e_idx = eights;
        while e_idx > 0 {
            e_idx -= 1;
            let at = e_idx * 8;
            let m = (word >> at) as u8;
            let pos = (run.lo + first + at) as u64;
            let nexts = wide_u8(PEER_TABLES.nexts[m as usize]);
            let is_later = nexts.simd_eq(Eight::splat(0));
            let vals = is_later.select(Eight::splat(cur_hi), Eight::splat(pos) + nexts);
            if m != 0 {
                cur_hi = pos + m.trailing_zeros() as u64;
            }
            let arr = vals.cast::<usize>().to_array();
            let dst = &mut out[first + at..];
            if let Some(chunk) = dst.first_chunk_mut::<8>() {
                *chunk = arr;
            } else {
                let take = dst.len();
                dst.copy_from_slice(&arr[..take]);
            }
            if at == 0 {
                break;
            }
        }
    }
}

/// Monotone cursor over peer-group start positions within a single partition.
#[derive(Copy, Clone)]
struct GroupCursor {
    part_start: usize,
    /// 0-based group index inside the partition (`0..group_count`).
    group: usize,
    /// Start position of `group` (`run.start..run.end`).
    pos: usize,
}

impl GroupCursor {
    const EMPTY: Self = Self { part_start: NONE, group: 0, pos: 0 };

    /// Advances or seeks the cursor to `target_group` (`0..group_count`) inside `run`.
    /// `base_marks` equals `peers.count_before(run.start + 1)`.
    #[inline(always)]
    fn seek(&mut self, peers: &Marks, run: Run, base_marks: usize, target_group: usize) -> usize {
        if target_group == 0 {
            self.part_start = run.start;
            self.group = 0;
            self.pos = run.start;
            return run.start;
        }
        if self.part_start == run.start && self.group <= target_group {
            let diff = target_group - self.group;
            if diff == 0 {
                return self.pos;
            }
            if diff <= 8 {
                let mut pos = self.pos;
                for _ in 0..diff {
                    pos = peers.next(pos + 1);
                }
                self.group = target_group;
                self.pos = pos;
                return pos;
            }
        }
        let pos = peers.position_of(base_marks + target_group - 1);
        self.part_start = run.start;
        self.group = target_group;
        self.pos = pos;
        pos
    }

    /// Advances the cursor by exactly 1 peer group using a word-cached bit scan with O(1)
    /// hierarchical jumps over zero words.
    #[inline(always)]
    fn step_one(&mut self, peers: &Marks) -> usize {
        let next_pos = self.pos + 1;
        let w = next_pos / 64;
        let bit = next_pos % 64;
        let rem = peers.word(w) >> bit;
        let pos = if rem != 0 {
            next_pos + rem.trailing_zeros() as usize
        } else {
            peers.next((w + 1) * 64)
        };
        self.group += 1;
        self.pos = pos;
        pos
    }
}

/// Reusable state for `GROUPS` framing (and peer-only `RANGE` frames without value offsets).
pub(crate) struct GroupsEdges {
    /// Cached partition metadata to avoid recomputing `count_before` across pieces of the same
    /// partition.
    cached_part_start: usize,
    cached_base_marks: usize,
    cached_group_count: usize,
    cached_is_unique: bool,
    lo_cursor: GroupCursor,
    hi_cursor: GroupCursor,
    /// Scratch buffer of peer-start offsets (relative to `run.lo`) extracted via `Simd::write_rows`.
    starts_buf: AcVec<u32>,
}

impl GroupsEdges {
    pub(crate) fn new(allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            cached_part_start: NONE,
            cached_base_marks: 0,
            cached_group_count: 0,
            cached_is_unique: false,
            lo_cursor: GroupCursor::EMPTY,
            hi_cursor: GroupCursor::EMPTY,
            starts_buf: AcVec::new_in(allocator.clone()),
        })
    }

    /// Fills `from` and `to` for `run` under `frame` (`FrameMode::Groups` or peer-only
    /// `FrameMode::Range`).
    #[inline(always)]
    pub(crate) fn fill<S: IsaSimd>(
        &mut self,
        simd: S,
        frame: Frame,
        peers: Option<&Marks>,
        run: Run,
        from: &mut [usize],
        to: &mut [usize],
    ) -> KernelResult<()> {
        if from.is_empty() {
            return Ok(());
        }
        if frame.is_base_statically_empty() {
            from.fill(run.start);
            to.fill(run.start);
            return Ok(());
        }
        let Some(peers) = peers else {
            // No ORDER BY: the entire partition is one single peer group `[run.start, run.end)`.
            let f = match frame.lo.kind {
                BoundKind::UnboundedPreceding | BoundKind::Preceding | BoundKind::CurrentRow => {
                    run.start
                }
                BoundKind::Following | BoundKind::UnboundedFollowing => run.end,
            };
            let t = match frame.hi.kind {
                BoundKind::UnboundedFollowing | BoundKind::Following | BoundKind::CurrentRow => {
                    run.end
                }
                BoundKind::Preceding | BoundKind::UnboundedPreceding => run.start,
            };
            from.fill(f);
            to.fill(t.max(f));
            return Ok(());
        };

        // Fast path for peer-only frames with no numeric group offsets (`CURRENT ROW`/`UNBOUNDED`):
        // direct 8-lane LUT without touching `count_before` or cursors.
        if !frame.lo.is_bounded() && !frame.hi.is_bounded() {
            match frame.lo.kind {
                BoundKind::UnboundedPreceding => from.fill(run.start),
                BoundKind::CurrentRow => fill_peer_lo(Some(peers), run, from),
                _ => from.fill(run.end),
            }
            match frame.hi.kind {
                BoundKind::UnboundedFollowing => to.fill(run.end),
                BoundKind::CurrentRow => fill_peer_hi(Some(peers), run, to),
                _ => to.fill(run.start),
            }
            return Ok(());
        }

        // Refresh per-partition metadata once per partition.
        if self.cached_part_start != run.start {
            let base_marks = peers.count_before(run.start + 1);
            let end_marks = peers.count_before(run.end);
            let group_count = (end_marks - base_marks) + 1;
            self.cached_part_start = run.start;
            self.cached_base_marks = base_marks;
            self.cached_group_count = group_count;
            self.cached_is_unique = group_count == (run.end - run.start);
        }

        // O(1) unique-partition bypass: when every row is its own peer group, `GROUPS` == `ROWS`.
        if self.cached_is_unique {
            count_rows(frame, run, from, to);
            return Ok(());
        }

        let base_marks = self.cached_base_marks;
        let group_count = self.cached_group_count;

        // Extract relative peer-group start offsets in `(run.lo, run.hi)` using `Simd::write_rows`,
        // bracketed by `0` and `run_len`.
        let run_len = run.hi - run.lo;
        // Reserve `run_len + 66` so `write_rows` always has 64 writable trailing `u32` slots plus
        // the leading `0` and trailing `run_len` sentinels.
        let need = run_len + 66;
        if self.starts_buf.len() < need {
            self.starts_buf.resize(need, 0)?;
        }
        let buf = &mut self.starts_buf[..];
        buf[0] = 0;
        let mut count = 1usize;
        let mut off = 0usize;
        while off < run_len {
            let take = (run_len - off).min(64);
            let mut word = peers.word_from(run.lo + off) & every(take);
            if off == 0 {
                // Position `run.lo` is already recorded at `buf[0] = 0`.
                word &= !1u64;
            }
            if word != 0 {
                // SAFETY: `count + 64 <= run_len + 65 < need`, so 64 `u32` slots are writable.
                let written =
                    unsafe { simd.write_rows(word, off as u32, buf.as_mut_ptr().add(count)) };
                count += written;
            }
            off += 64;
        }
        buf[count] = run_len as u32;
        let sub_groups = count;
        let g0 = peers.count_before(run.lo + 1).saturating_sub(base_marks);

        // Fill `from` for each sub-group in the piece.
        fill_bound_from(
            frame.lo,
            peers,
            run,
            base_marks,
            group_count,
            g0,
            &buf[..=sub_groups],
            &mut self.lo_cursor,
            from,
        );

        // Fill `to` for each sub-group in the piece.
        fill_bound_to(
            frame.hi,
            peers,
            run,
            base_marks,
            group_count,
            g0,
            &buf[..=sub_groups],
            &mut self.hi_cursor,
            to,
        );

        Ok(())
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn fill_bound_from(
    bound: Bound,
    peers: &Marks,
    run: Run,
    base_marks: usize,
    group_count: usize,
    g0: usize,
    starts: &[u32],
    cursor: &mut GroupCursor,
    out: &mut [usize],
) {
    let sub_groups = starts.len() - 1;
    match bound.kind {
        BoundKind::UnboundedPreceding => out.fill(run.start),
        BoundKind::CurrentRow => {
            fill_peer_lo(Some(peers), run, out);
        }
        BoundKind::Preceding => {
            let d = bound.offset.as_u64();
            let mut has_pos = false;
            for s in 0..sub_groups {
                let g = (g0 + s) as u64;
                let val = if g <= d {
                    run.start
                } else {
                    let target = (g - d) as usize;
                    if !has_pos {
                        has_pos = true;
                        cursor.seek(peers, run, base_marks, target)
                    } else {
                        cursor.step_one(peers)
                    }
                };
                out[starts[s] as usize..starts[s + 1] as usize].fill(val);
            }
        }
        BoundKind::Following => {
            let d = bound.offset.as_u64();
            let mut has_pos = false;
            for s in 0..sub_groups {
                let target = ((g0 + s) as u64).saturating_add(d);
                if target >= group_count as u64 {
                    out[starts[s] as usize..].fill(run.end);
                    break;
                }
                let val = if !has_pos {
                    has_pos = true;
                    cursor.seek(peers, run, base_marks, target as usize)
                } else {
                    cursor.step_one(peers)
                };
                out[starts[s] as usize..starts[s + 1] as usize].fill(val);
            }
        }
        BoundKind::UnboundedFollowing => out.fill(run.end),
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn fill_bound_to(
    bound: Bound,
    peers: &Marks,
    run: Run,
    base_marks: usize,
    group_count: usize,
    g0: usize,
    starts: &[u32],
    cursor: &mut GroupCursor,
    out: &mut [usize],
) {
    let sub_groups = starts.len() - 1;
    match bound.kind {
        BoundKind::UnboundedFollowing => out.fill(run.end),
        BoundKind::CurrentRow => {
            fill_peer_hi(Some(peers), run, out);
        }
        BoundKind::Preceding => {
            let d = bound.offset.as_u64();
            let mut has_pos = false;
            for s in 0..sub_groups {
                let g = (g0 + s) as u64;
                let val = if g < d {
                    run.start
                } else {
                    let target = (g - d + 1) as usize;
                    if target >= group_count {
                        run.end
                    } else if !has_pos {
                        has_pos = true;
                        cursor.seek(peers, run, base_marks, target)
                    } else {
                        cursor.step_one(peers)
                    }
                };
                out[starts[s] as usize..starts[s + 1] as usize].fill(val);
            }
        }
        BoundKind::Following => {
            let d = bound.offset.as_u64();
            let mut has_pos = false;
            for s in 0..sub_groups {
                let target = ((g0 + s) as u64).saturating_add(d).saturating_add(1);
                if target >= group_count as u64 {
                    out[starts[s] as usize..].fill(run.end);
                    break;
                }
                let val = if !has_pos {
                    has_pos = true;
                    cursor.seek(peers, run, base_marks, target as usize)
                } else {
                    cursor.step_one(peers)
                };
                out[starts[s] as usize..starts[s + 1] as usize].fill(val);
            }
        }
        BoundKind::UnboundedPreceding => out.fill(run.start),
    }
}
