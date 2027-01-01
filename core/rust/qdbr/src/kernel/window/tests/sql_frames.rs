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

//! Exhaustive tests for SQL:2011 window frames (Tier 1a `ROWS`, Tier 1b `GROUPS`, Tier 1c
//! `EXCLUDE` clauses, and Tier 2 generic single-expression `RANGE` across all 14 numeric and
//! temporal types, all `Isa` SIMD tiers, and the locked 120-byte FFI `CallDesc` ABI).
//!
//! Every expected value is computed by an independent brute-force SQL:2011 reference oracle
//! using exact 320-bit signed arithmetic and plain IEEE-754 arithmetic.

use super::{run, Kind, Layout, KINDS};
use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::agg::types::{Decimal128, Decimal256};
use crate::kernel::boundary::failure_message;
use crate::kernel::expr::ops::decimal::wide::{I256, U256};
use crate::kernel::expr::types::SqlType;
use crate::kernel::fixtures::calls::*;
use crate::kernel::fixtures::*;
use crate::kernel::held::{qdb_batch_create, qdb_batch_destroy, Held, TypedColumn};
use crate::kernel::row_store::RowBatch;
use crate::kernel::simd::{Isa, Tier};
use crate::kernel::sort::keys::{flags, KeyDesc};
use crate::kernel::window::create::{create, Call, Family};
use crate::kernel::window::ffi::*;
use crate::kernel::window::frame::{
    Bound, BoundKind, BoundOffset, Exclusion, Frame, FrameMode, Frames,
};
use crate::kernel::window::operator::{CallOver, Kept, Order as SpecOrder, WindowSpec};
use crate::kernel::window::values::{Missing, Pick, Values};
use crate::kernel::window::{
    evaluate, pieces, task_positions, tasks_of, Function, RangeColumn, Rows, PIECE, TASK,
};
use rand::rngs::StdRng;
use rand::SeedableRng;
use std::cmp::Ordering;
use std::mem::{align_of, offset_of, size_of};
use std::ptr::null;

const HAS_OUTPUT: i64 = 1;

// ============================================================================
//  Exact 320-bit signed integer for overflow-free independent RANGE oracle
// ============================================================================

/// Exact signed 320-bit integer (sign + 5 little-endian `u64` limbs).
/// Holds any `I256 ± U256` without overflow.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
struct WideInt {
    neg: bool,
    mag: [u64; 5],
}

impl WideInt {
    const ZERO: Self = Self { neg: false, mag: [0; 5] };

    fn from_i128(v: i128) -> Self {
        let neg = v < 0;
        let abs = v.unsigned_abs();
        Self {
            neg,
            mag: [abs as u64, (abs >> 64) as u64, 0, 0, 0],
        }
    }

    fn from_u256_words(w: [u64; 4]) -> Self {
        Self { neg: false, mag: [w[0], w[1], w[2], w[3], 0] }
    }

    fn from_i256(v: I256) -> Self {
        let neg = v.hi < 0;
        let (lo, hi) = if !neg {
            (v.lo, v.hi as u128)
        } else {
            // Two's complement magnitude of negative 256-bit integer: `!v + 1`.
            let (lo, carry) = (!v.lo).overflowing_add(1);
            let hi = (!(v.hi as u128)).wrapping_add(carry as u128);
            (lo, hi)
        };
        Self {
            neg,
            mag: [
                lo as u64,
                (lo >> 64) as u64,
                hi as u64,
                (hi >> 64) as u64,
                0,
            ],
        }
    }

    fn to_i128(self) -> i128 {
        assert_eq!(self.mag[2] | self.mag[3] | self.mag[4], 0);
        let u = (self.mag[0] as u128) | ((self.mag[1] as u128) << 64);
        if self.neg {
            (0u128.wrapping_sub(u)) as i128
        } else {
            u as i128
        }
    }

    fn to_i256(self) -> I256 {
        assert_eq!(self.mag[4], 0);
        let lo = (self.mag[0] as u128) | ((self.mag[1] as u128) << 64);
        let hi = (self.mag[2] as u128) | ((self.mag[3] as u128) << 64);
        if !self.neg {
            I256 { hi: hi as i128, lo }
        } else {
            let (t_lo, carry) = (!lo).overflowing_add(1);
            let t_hi = (!hi).wrapping_add(carry as u128);
            I256 { hi: t_hi as i128, lo: t_lo }
        }
    }

    fn cmp_mag(a: &[u64; 5], b: &[u64; 5]) -> Ordering {
        for i in (0..5).rev() {
            match a[i].cmp(&b[i]) {
                Ordering::Equal => continue,
                ord => return ord,
            }
        }
        Ordering::Equal
    }

    fn add_mag(a: &[u64; 5], b: &[u64; 5]) -> [u64; 5] {
        let mut out = [0u64; 5];
        let mut carry = 0u128;
        for i in 0..5 {
            let sum = (a[i] as u128) + (b[i] as u128) + carry;
            out[i] = sum as u64;
            carry = sum >> 64;
        }
        out
    }

    fn sub_mag(a: &[u64; 5], b: &[u64; 5]) -> [u64; 5] {
        // Precondition: a >= b.
        let mut out = [0u64; 5];
        let mut borrow = 0i128;
        for i in 0..5 {
            let diff = (a[i] as i128) - (b[i] as i128) - borrow;
            if diff < 0 {
                out[i] = (diff + (1i128 << 64)) as u64;
                borrow = 1;
            } else {
                out[i] = diff as u64;
                borrow = 0;
            }
        }
        out
    }

    fn neg(mut self) -> Self {
        if self.mag != [0; 5] {
            self.neg = !self.neg;
        }
        self
    }

    fn add(self, rhs: Self) -> Self {
        if self.neg == rhs.neg {
            let mag = Self::add_mag(&self.mag, &rhs.mag);
            Self { neg: self.neg && mag != [0; 5], mag }
        } else {
            match Self::cmp_mag(&self.mag, &rhs.mag) {
                Ordering::Equal => Self::ZERO,
                Ordering::Greater => Self {
                    neg: self.neg,
                    mag: Self::sub_mag(&self.mag, &rhs.mag),
                },
                Ordering::Less => Self {
                    neg: rhs.neg,
                    mag: Self::sub_mag(&rhs.mag, &self.mag),
                },
            }
        }
    }

    fn sub(self, rhs: Self) -> Self {
        self.add(rhs.neg())
    }
}

impl Ord for WideInt {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self.neg, other.neg) {
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (false, false) => Self::cmp_mag(&self.mag, &other.mag),
            (true, true) => Self::cmp_mag(&other.mag, &self.mag),
        }
    }
}

impl PartialOrd for WideInt {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn rows_f(lo: Bound, hi: Bound) -> Frame {
    Frame::rows(lo, hi, Exclusion::NoOthers).unwrap()
}

fn groups_f(lo: Bound, hi: Bound) -> Frame {
    Frame::groups(lo, hi, Exclusion::NoOthers).unwrap()
}

fn range_f(lo: Bound, hi: Bound) -> Frame {
    Frame::range(lo, hi, Exclusion::NoOthers).unwrap()
}

// ============================================================================
//  Independent SQL:2011 brute-force reference oracle
// ============================================================================

fn all_tiers() -> Vec<Tier> {
    Isa::ALL
        .iter()
        .filter_map(|&isa| Tier::new(isa).ok())
        .collect()
}

/// Returns `(peer_lo, peer_hi)` for `pos` inside partition `[part_start, part_end)`.
fn ref_peer_bounds(
    part_start: usize,
    part_end: usize,
    peer_starts: Option<&[usize]>,
    pos: usize,
) -> (usize, usize) {
    let Some(starts) = peer_starts else {
        return (part_start, part_end);
    };
    let idx = starts.partition_point(|&s| s <= pos);
    let lo = starts[idx - 1].max(part_start);
    let hi = starts.get(idx).copied().unwrap_or(part_end).min(part_end);
    (lo, hi)
}

/// Independent SQL:2011 `ROWS` bound oracle returning `(from, to)` clamped to `[s, e]`.
fn ref_rows_bounds(s: usize, e: usize, pos: usize, frame: Frame) -> (usize, usize) {
    let p = pos as i128;
    let s128 = s as i128;
    let e128 = e as i128;
    let lo = match frame.lo.kind {
        BoundKind::UnboundedPreceding => s128,
        BoundKind::Preceding => p - frame.lo.offset.as_u64() as i128,
        BoundKind::CurrentRow => p,
        BoundKind::Following => p + frame.lo.offset.as_u64() as i128,
        BoundKind::UnboundedFollowing => e128,
    }
    .clamp(s128, e128) as usize;
    let hi = match frame.hi.kind {
        BoundKind::UnboundedPreceding => s128,
        BoundKind::Preceding => p - frame.hi.offset.as_u64() as i128 + 1,
        BoundKind::CurrentRow => p + 1,
        BoundKind::Following => p + frame.hi.offset.as_u64() as i128 + 1,
        BoundKind::UnboundedFollowing => e128,
    }
    .clamp(s128, e128) as usize;
    if lo >= hi {
        (lo, lo)
    } else {
        (lo, hi)
    }
}

/// Independent SQL:2011 `GROUPS` bound oracle returning `(from, to)`.
fn ref_groups_bounds(
    s: usize,
    e: usize,
    peer_starts: Option<&[usize]>,
    pos: usize,
    frame: Frame,
) -> (usize, usize) {
    let groups: Vec<(usize, usize)> = match peer_starts {
        None => vec![(s, e)],
        Some(starts) => {
            let i0 = starts.partition_point(|&x| x < s);
            let i1 = starts.partition_point(|&x| x < e);
            let mut gs = Vec::new();
            let mut cur = s;
            for &st in &starts[i0..i1] {
                if st > cur {
                    gs.push((cur, st));
                    cur = st;
                }
            }
            if cur < e {
                gs.push((cur, e));
            }
            gs
        }
    };
    let g_count = groups.len() as i128;
    let g = groups
        .iter()
        .position(|&(gs, ge)| pos >= gs && pos < ge)
        .unwrap() as i128;
    let lo_g = match frame.lo.kind {
        BoundKind::UnboundedPreceding => 0,
        BoundKind::Preceding => (g - frame.lo.offset.as_u64() as i128).max(0),
        BoundKind::CurrentRow => g,
        BoundKind::Following => (g + frame.lo.offset.as_u64() as i128).min(g_count),
        BoundKind::UnboundedFollowing => g_count,
    };
    let hi_g = match frame.hi.kind {
        BoundKind::UnboundedPreceding => 0,
        BoundKind::Preceding => (g - frame.hi.offset.as_u64() as i128 + 1).clamp(0, g_count),
        BoundKind::CurrentRow => g + 1,
        BoundKind::Following => (g + frame.hi.offset.as_u64() as i128 + 1).clamp(0, g_count),
        BoundKind::UnboundedFollowing => g_count,
    };
    let from = if lo_g >= g_count {
        e
    } else {
        groups[lo_g as usize].0
    };
    let to = if hi_g <= 0 {
        s
    } else if hi_g >= g_count {
        e
    } else {
        groups[hi_g as usize].0
    };
    if from >= to {
        (from, from)
    } else {
        (from, to)
    }
}

/// Applies SQL:2011 `EXCLUDE` clause to raw frame `[from, to)` for row `pos`.
fn ref_apply_exclusion(
    s: usize,
    e: usize,
    peer_starts: Option<&[usize]>,
    pos: usize,
    from: usize,
    to: usize,
    exclusion: Exclusion,
) -> Vec<usize> {
    let (p_lo, p_hi) = ref_peer_bounds(s, e, peer_starts, pos);
    match exclusion {
        Exclusion::NoOthers => (from..to).collect(),
        Exclusion::CurrentRow => (from..to).filter(|&r| r != pos).collect(),
        Exclusion::Group => (from..to).filter(|&r| !(r >= p_lo && r < p_hi)).collect(),
        Exclusion::Ties => (from..to)
            .filter(|&r| r == pos || !(r >= p_lo && r < p_hi))
            .collect(),
    }
}

/// Independent SQL:2011 `RANGE` oracle using exact 320-bit signed arithmetic (`None` = NULL).
fn ref_range_wide(
    s: usize,
    e: usize,
    vals: &[Option<WideInt>],
    is_desc: bool,
    pos: usize,
    frame: Frame,
) -> (usize, usize) {
    // Locate contiguous NULL block in [s, e) (if any).
    let (n_start, n_end) = {
        let first = (s..e).find(|&i| vals[i].is_none());
        match first {
            None => (s, s),
            Some(f) => {
                let mut l = f;
                while l < e && vals[l].is_none() {
                    l += 1;
                }
                (f, l)
            }
        }
    };

    if vals[pos].is_none() {
        let from = match frame.lo.kind {
            BoundKind::UnboundedPreceding => s,
            BoundKind::UnboundedFollowing => e,
            _ => n_start,
        };
        let to = match frame.hi.kind {
            BoundKind::UnboundedPreceding => s,
            BoundKind::UnboundedFollowing => e,
            _ => n_end,
        };
        return if from >= to { (from, from) } else { (from, to) };
    }

    let now = vals[pos].unwrap();
    let in_lo = |v: WideInt| -> bool {
        match frame.lo.kind {
            BoundKind::UnboundedPreceding => true,
            BoundKind::Preceding => {
                let d = WideInt::from_u256_words(frame.lo.offset.words);
                if !is_desc {
                    v >= now.sub(d)
                } else {
                    v <= now.add(d)
                }
            }
            BoundKind::CurrentRow => {
                if !is_desc {
                    v >= now
                } else {
                    v <= now
                }
            }
            BoundKind::Following => {
                let d = WideInt::from_u256_words(frame.lo.offset.words);
                if !is_desc {
                    v >= now.add(d)
                } else {
                    v <= now.sub(d)
                }
            }
            BoundKind::UnboundedFollowing => false,
        }
    };
    let in_hi = |v: WideInt| -> bool {
        match frame.hi.kind {
            BoundKind::UnboundedPreceding => false,
            BoundKind::Preceding => {
                let d = WideInt::from_u256_words(frame.hi.offset.words);
                if !is_desc {
                    v <= now.sub(d)
                } else {
                    v >= now.add(d)
                }
            }
            BoundKind::CurrentRow => {
                if !is_desc {
                    v <= now
                } else {
                    v >= now
                }
            }
            BoundKind::Following => {
                let d = WideInt::from_u256_words(frame.hi.offset.words);
                if !is_desc {
                    v <= now.add(d)
                } else {
                    v >= now.sub(d)
                }
            }
            BoundKind::UnboundedFollowing => true,
        }
    };

    let from = if frame.lo.is_unbounded_preceding() {
        s
    } else {
        let mut p = s;
        while p < e {
            if let Some(v) = vals[p] {
                if in_lo(v) {
                    break;
                }
            } else if n_start > s {
                break;
            }
            p += 1;
        }
        p
    };
    let to = if frame.hi.is_unbounded_following() {
        e
    } else {
        let mut p = s;
        while p < e {
            if let Some(v) = vals[p] {
                if !in_hi(v) {
                    break;
                }
            } else if n_start > s {
                break;
            }
            p += 1;
        }
        p
    };
    if from >= to {
        (from, from)
    } else {
        (from, to)
    }
}

/// Independent SQL:2011 `RANGE` oracle for `f32`/`f64` (non-finite values are QuestDB NULLs).
fn ref_range_f64(
    s: usize,
    e: usize,
    vals: &[f64],
    is_desc: bool,
    pos: usize,
    frame: Frame,
) -> (usize, usize) {
    let is_null = |v: f64| !v.is_finite();
    let (n_start, n_end) = {
        let first = (s..e).find(|&i| is_null(vals[i]));
        match first {
            None => (s, s),
            Some(f) => {
                let mut l = f;
                while l < e && is_null(vals[l]) {
                    l += 1;
                }
                (f, l)
            }
        }
    };
    if is_null(vals[pos]) {
        let from = match frame.lo.kind {
            BoundKind::UnboundedPreceding => s,
            BoundKind::UnboundedFollowing => e,
            _ => n_start,
        };
        let to = match frame.hi.kind {
            BoundKind::UnboundedPreceding => s,
            BoundKind::UnboundedFollowing => e,
            _ => n_end,
        };
        return if from >= to { (from, from) } else { (from, to) };
    }

    let now = vals[pos];
    let limit_for = |b: Bound| -> Option<f64> {
        let d = b.offset.as_f64();
        match b.kind {
            BoundKind::UnboundedPreceding | BoundKind::UnboundedFollowing => None,
            BoundKind::CurrentRow => Some(now),
            BoundKind::Preceding => Some(if !is_desc { now - d } else { now + d }),
            BoundKind::Following => Some(if !is_desc { now + d } else { now - d }),
        }
    };

    let from = if frame.lo.is_unbounded_preceding() {
        s
    } else {
        let lim = limit_for(frame.lo).unwrap();
        let mut p = s;
        while p < e {
            if !is_null(vals[p]) {
                let ok = if !is_desc {
                    vals[p] >= lim
                } else {
                    vals[p] <= lim
                };
                if ok {
                    break;
                }
            } else if n_start > s {
                break;
            }
            p += 1;
        }
        p
    };
    let to = if frame.hi.is_unbounded_following() {
        e
    } else {
        let lim = limit_for(frame.hi).unwrap();
        let mut p = s;
        while p < e {
            if !is_null(vals[p]) {
                let ok = if !is_desc {
                    vals[p] <= lim
                } else {
                    vals[p] >= lim
                };
                if !ok {
                    break;
                }
            } else if n_start > s {
                break;
            }
            p += 1;
        }
        p
    };
    if from >= to {
        (from, from)
    } else {
        (from, to)
    }
}

/// Encodes signed `i128` into QuestDB big-endian `Decimal128([hi, lo])`.
fn enc_dec128(v: i128) -> Decimal128 {
    let u = v as u128;
    Decimal128([(u >> 64) as u64, u as u64])
}

/// Encodes signed `I256` into QuestDB big-endian `Decimal256([w3, w2, w1, w0])`.
fn enc_dec256(v: I256) -> Decimal256 {
    Decimal256(v.words())
}

/// Evaluates `Frames::of` across every task and piece for a given `tier`.
fn eval_frames(
    rows: &Rows,
    frame: Frame,
    tier: Tier,
    allocator: &QdbAllocator,
) -> (Vec<usize>, Vec<usize>) {
    let len = rows.len();
    let mut got_from = vec![0usize; len];
    let mut got_to = vec![0usize; len];
    for task in 0..tasks_of(len) {
        let mut frames = Frames::new(rows, tier, allocator);
        for piece in pieces(task_positions(task, len)) {
            // SAFETY: caller ensures `rows` columns cover `0..len`.
            let (f, t) = unsafe { frames.of(frame, &piece) }.unwrap();
            got_from[piece.clone()].copy_from_slice(f);
            got_to[piece].copy_from_slice(t);
        }
    }
    (got_from, got_to)
}

fn assert_f64_close(actual: f64, expected: f64, tol: f64, ctx: &str) {
    if expected.is_nan() {
        assert!(actual.is_nan(), "{ctx}: expected NaN, got {actual}");
    } else {
        assert!(
            actual.is_finite() && (actual - expected).abs() <= tol.max(expected.abs() * 1e-9),
            "{ctx}: actual={actual} expected={expected}"
        );
    }
}

// ============================================================================
//  1. Tier 1a: `ROWS` all bounds (`lo > 0`, `UNBOUNDED FOLLOWING`, empty, overflow, `Values`)
// ============================================================================

#[test]
fn tier1a_rows_all_bounds_and_values() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(0x51A1_0001);

    let part_lens = [1usize, 2, 7, PIECE - 1, PIECE, PIECE + 1, 2 * TASK + 19];
    let len: usize = part_lens.iter().sum();

    let vals_i64: Vec<i64> = (0..len)
        .map(|i| {
            if i % 5 == 0 {
                i64::MIN // NULL
            } else {
                ((i as i64) * 37 % 211) - 100
            }
        })
        .collect();
    let vals_f64: Vec<f64> = (0..len)
        .map(|i| {
            if i % 6 == 0 {
                f64::NAN
            } else {
                (i as f64) * 0.5 - 25.0
            }
        })
        .collect();

    let frames = [
        // Positive `lo` (`FOLLOWING .. FOLLOWING` and `FOLLOWING .. UNBOUNDED FOLLOWING`)
        rows_f(Bound::following(1), Bound::following(3)),
        rows_f(Bound::following(2), Bound::following(2)),
        rows_f(Bound::following(5), Bound::UNBOUNDED_FOLLOWING),
        rows_f(Bound::following(0), Bound::following(0)),
        rows_f(Bound::following(100), Bound::following(200)),
        // Bounded `lo .. UNBOUNDED FOLLOWING` and `UNBOUNDED PRECEDING .. bounded hi`
        rows_f(Bound::preceding(3), Bound::UNBOUNDED_FOLLOWING),
        rows_f(Bound::CURRENT_ROW, Bound::UNBOUNDED_FOLLOWING),
        rows_f(Bound::UNBOUNDED_PRECEDING, Bound::preceding(3)),
        rows_f(Bound::UNBOUNDED_PRECEDING, Bound::following(5)),
        rows_f(Bound::preceding(4), Bound::following(6)),
        rows_f(Bound::preceding(100), Bound::following(100)),
        // Inverted / statically empty frames (exercises `to[0] == 0`!)
        rows_f(Bound::preceding(5), Bound::preceding(10)),
        rows_f(Bound::following(5), Bound::following(2)),
        rows_f(Bound::following(2), Bound::preceding(1)),
        rows_f(Bound::following(1), Bound::CURRENT_ROW),
        rows_f(Bound::CURRENT_ROW, Bound::preceding(1)),
        // Overflow / extreme offsets
        rows_f(
            Bound::preceding(i64::MAX as u64),
            Bound::following(i64::MAX as u64),
        ),
        rows_f(Bound::preceding(u64::MAX), Bound::following(u64::MAX)),
        rows_f(Bound::following(u64::MAX), Bound::following(u64::MAX)),
        rows_f(Bound::following(1_000_000), Bound::UNBOUNDED_FOLLOWING),
    ];

    for kind in KINDS {
        let mut layout = Layout::new(kind, &part_lens, &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let c_i64 = layout.store(0, &vals_i64);
        let c_f64 = layout.store(1, &vals_f64);
        let rows = Rows {
            order: layout.order(),
            partitions: &partitions,
            peers: None,
            times: None,
            is_time_descending: None,
            range: None,
            failed: None,
            is_output_staged: false,
        };

        for &frame in &frames {
            // 1) Verify `Frames::of` across every ISA tier against `ref_rows_bounds`.
            let mut exp_from = vec![0usize; len];
            let mut exp_to = vec![0usize; len];
            for pos in 0..len {
                let (s, e) = layout.partition(pos);
                let (f, t) = ref_rows_bounds(s, e, pos, frame);
                exp_from[pos] = f;
                exp_to[pos] = t;
            }
            for tier in all_tiers() {
                let (got_f, got_t) = eval_frames(&rows, frame, tier, &allocator);
                for pos in 0..len {
                    let (s, e) = layout.partition(pos);
                    assert!(
                        got_f[pos] >= s && got_f[pos] <= got_t[pos] && got_t[pos] <= e,
                        "bounds invariant failed for {frame:?} at {pos}: {}..{} not in {s}..{e}",
                        got_f[pos],
                        got_t[pos]
                    );
                    if exp_from[pos] == exp_to[pos] {
                        assert_eq!(got_f[pos], got_t[pos], "{frame:?} tier={tier:?} pos={pos}");
                    } else {
                        assert_eq!(
                            (got_f[pos], got_t[pos]),
                            (exp_from[pos], exp_to[pos]),
                            "{frame:?} tier={tier:?} pos={pos}"
                        );
                    }
                }
            }

            // 2) Verify aggregates (`Count`, `Sum`, `Avg`, `Min`, `Max`, `VarPop`) on `Kind::Same`.
            if kind == Kind::Same {
                let tier = Tier::detect();
                for (family, arg_ty, res_ty, arg_cell) in [
                    (Family::Count, None, SqlType::LONG, c_i64),
                    (Family::Min, Some(SqlType::LONG), SqlType::LONG, c_i64),
                    (Family::Max, Some(SqlType::LONG), SqlType::LONG, c_i64),
                    (Family::Sum, Some(SqlType::DOUBLE), SqlType::DOUBLE, c_f64),
                    (Family::Avg, Some(SqlType::DOUBLE), SqlType::DOUBLE, c_f64),
                    (
                        Family::VarPop,
                        Some(SqlType::DOUBLE),
                        SqlType::DOUBLE,
                        c_f64,
                    ),
                ] {
                    let args_slice: &[SqlType] = match arg_ty {
                        Some(ref t) => std::slice::from_ref(t),
                        None => &[],
                    };
                    let cells_slice: &[crate::kernel::window::memory::Cells] = match arg_ty {
                        Some(_) => std::slice::from_ref(&arg_cell),
                        None => &[],
                    };
                    let call = Call {
                        family,
                        args: args_slice,
                        result: res_ty,
                        frame,
                        is_partitioned: true,
                        is_ignoring_nulls: false,
                        params: &[],
                        position: 0,
                    };
                    let out_cells = if res_ty == SqlType::LONG {
                        layout.cells::<i64>(2)
                    } else {
                        layout.cells::<f64>(2)
                    };
                    // SAFETY: layout holds all argument and output cells.
                    let mut func =
                        unsafe { create(call, cells_slice, out_cells, &rows, tier, &allocator) }
                            .unwrap();
                    run(func.as_mut(), &rows, &mut rng);

                    if res_ty == SqlType::LONG {
                        let got = layout.load::<i64>(2);
                        for pos in 0..len {
                            let (f, t) = (exp_from[pos], exp_to[pos]);
                            let expected = match family {
                                Family::Count => (t - f) as i64,
                                Family::Sum => {
                                    let mut s_val = 0i64;
                                    let mut any = false;
                                    for &v in &vals_i64[f..t] {
                                        if v != i64::MIN {
                                            s_val += v;
                                            any = true;
                                        }
                                    }
                                    if any {
                                        s_val
                                    } else {
                                        i64::MIN
                                    }
                                }
                                Family::Min => vals_i64[f..t]
                                    .iter()
                                    .copied()
                                    .filter(|&v| v != i64::MIN)
                                    .min()
                                    .unwrap_or(i64::MIN),
                                Family::Max => vals_i64[f..t]
                                    .iter()
                                    .copied()
                                    .filter(|&v| v != i64::MIN)
                                    .max()
                                    .unwrap_or(i64::MIN),
                                _ => unreachable!(),
                            };
                            assert_eq!(got[pos], expected, "{family:?} {frame:?} pos={pos}");
                        }
                    } else {
                        let got = layout.load::<f64>(2);
                        for pos in 0..len {
                            let (f, t) = (exp_from[pos], exp_to[pos]);
                            let fin: Vec<f64> = vals_f64[f..t]
                                .iter()
                                .copied()
                                .filter(|v| v.is_finite())
                                .collect();
                            let expected = match family {
                                Family::Sum => {
                                    if fin.is_empty() {
                                        f64::NAN
                                    } else {
                                        fin.iter().sum::<f64>()
                                    }
                                }
                                Family::Avg => {
                                    if fin.is_empty() {
                                        f64::NAN
                                    } else {
                                        fin.iter().sum::<f64>() / fin.len() as f64
                                    }
                                }
                                Family::VarPop => {
                                    if fin.is_empty() {
                                        f64::NAN
                                    } else {
                                        let m = fin.iter().sum::<f64>() / fin.len() as f64;
                                        fin.iter().map(|v| (v - m) * (v - m)).sum::<f64>()
                                            / fin.len() as f64
                                    }
                                }
                                _ => unreachable!(),
                            };
                            assert_f64_close(
                                got[pos],
                                expected,
                                1e-8,
                                &format!("{family:?} {frame:?} pos={pos}"),
                            );
                        }
                    }
                }
            }

            // 3) Verify `Values`: `first_value`, `last_value`, `nth_value` (with & without IGNORE NULLS).
            for &is_ignoring_nulls in &[false, true] {
                for &pick in &[
                    Pick::Nth(0, frame),
                    Pick::Nth(1, frame),
                    Pick::Nth(3, frame),
                    Pick::Last(frame),
                ] {
                    let out_cells = layout.cells::<i64>(3);
                    // SAFETY: layout holds column 0 and column 3.
                    let mut func = unsafe {
                        Values::new(
                            pick,
                            is_ignoring_nulls,
                            Missing::Null,
                            SqlType::LONG,
                            c_i64,
                            out_cells,
                            &rows,
                            Tier::detect(),
                            &allocator,
                        )
                    }
                    .unwrap();
                    run(&mut func, &rows, &mut rng);
                    let got = layout.load::<i64>(3);
                    for pos in 0..len {
                        let (f, t) = (exp_from[pos], exp_to[pos]);
                        let expected = match pick {
                            Pick::Nth(k, _) => {
                                if is_ignoring_nulls {
                                    vals_i64[f..t]
                                        .iter()
                                        .copied()
                                        .filter(|&v| v != i64::MIN)
                                        .nth(k)
                                        .unwrap_or(i64::MIN)
                                } else {
                                    vals_i64[f..t].get(k).copied().unwrap_or(i64::MIN)
                                }
                            }
                            Pick::Last(_) => {
                                if is_ignoring_nulls {
                                    vals_i64[f..t]
                                        .iter()
                                        .copied()
                                        .rev()
                                        .find(|&v| v != i64::MIN)
                                        .unwrap_or(i64::MIN)
                                } else {
                                    vals_i64[f..t].last().copied().unwrap_or(i64::MIN)
                                }
                            }
                            _ => unreachable!(),
                        };
                        assert_eq!(
                            got[pos], expected,
                            "Values {pick:?} ignore_nulls={is_ignoring_nulls} kind={kind:?} pos={pos}"
                        );
                    }
                }
            }
        }
    }
    assert_eq!(state.tagged_used(), 0);
}

// ============================================================================
//  2. Tier 1b: `GROUPS` framing mode (unique bypass, mixed ties, single group, no ORDER BY)
// ============================================================================

#[test]
fn tier1b_groups_all_bounds_and_peers() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(0x51B2_0002);

    // 5 partitions covering every peer topology:
    // P0 (len 1): singleton
    // P1 (len 90): all unique (triggers O(1) unique-partition bypass!)
    // P2 (len 80): single peer group (all rows tied!)
    // P3 (len 2*TASK + 37): mixed peer groups (sizes 1, 2, 3, 7, 8, 9, 64, 65, PIECE+5)
    // P4 (len 45): alternating ties and singletons
    let part_lens = [1usize, 90, 80, 2 * TASK + 37, 45];
    let len: usize = part_lens.iter().sum();

    let mut peer_starts = Vec::new();
    let mut off = 0usize;
    peer_starts.push(off);
    off += part_lens[0];
    for i in 0..part_lens[1] {
        peer_starts.push(off + i);
    }
    off += part_lens[1];
    peer_starts.push(off);
    off += part_lens[2];
    let group_sizes = [1usize, 2, 3, 7, 8, 9, 1, 64, 65, PIECE + 5, 4, 1, 13, 2];
    let mut p3_cur = 0usize;
    let mut gi = 0usize;
    while p3_cur < part_lens[3] {
        peer_starts.push(off + p3_cur);
        p3_cur += group_sizes[gi % group_sizes.len()];
        gi += 1;
    }
    off += part_lens[3];
    let mut p4_cur = 0usize;
    let mut step = 1usize;
    while p4_cur < part_lens[4] {
        peer_starts.push(off + p4_cur);
        p4_cur += step;
        step = if step == 1 { 3 } else { 1 };
    }

    let frames = [
        groups_f(Bound::UNBOUNDED_PRECEDING, Bound::CURRENT_ROW),
        groups_f(Bound::UNBOUNDED_PRECEDING, Bound::preceding(2)),
        groups_f(Bound::UNBOUNDED_PRECEDING, Bound::following(2)),
        groups_f(Bound::preceding(2), Bound::CURRENT_ROW),
        groups_f(Bound::preceding(3), Bound::preceding(1)),
        groups_f(Bound::preceding(2), Bound::following(3)),
        groups_f(Bound::CURRENT_ROW, Bound::CURRENT_ROW),
        groups_f(Bound::CURRENT_ROW, Bound::following(2)),
        groups_f(Bound::CURRENT_ROW, Bound::UNBOUNDED_FOLLOWING),
        groups_f(Bound::following(1), Bound::following(3)),
        groups_f(Bound::following(2), Bound::UNBOUNDED_FOLLOWING),
        // Inverted / empty
        groups_f(Bound::preceding(1), Bound::preceding(3)),
        groups_f(Bound::following(3), Bound::following(1)),
        // Huge offsets
        groups_f(Bound::preceding(u64::MAX), Bound::following(u64::MAX)),
        groups_f(Bound::following(u64::MAX), Bound::following(u64::MAX)),
        // Peer-only RANGE frames (no value offset) route through GroupsEdges too!
        range_f(Bound::UNBOUNDED_PRECEDING, Bound::CURRENT_ROW),
        range_f(Bound::CURRENT_ROW, Bound::CURRENT_ROW),
        range_f(Bound::CURRENT_ROW, Bound::UNBOUNDED_FOLLOWING),
    ];

    for kind in KINDS {
        let layout = Layout::new(kind, &part_lens, &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let peers_marks = layout.marks(&peer_starts);

        for has_peers in [true, false] {
            let rows = Rows {
                order: layout.order(),
                partitions: &partitions,
                peers: has_peers.then_some(&peers_marks),
                times: None,
                is_time_descending: None,
                range: None,
                failed: None,
                is_output_staged: false,
            };
            let peer_slice = has_peers.then_some(peer_starts.as_slice());

            for &frame in &frames {
                for tier in all_tiers() {
                    let (got_f, got_t) = eval_frames(&rows, frame, tier, &allocator);
                    for pos in 0..len {
                        let (s, e) = layout.partition(pos);
                        let (ef, et) = ref_groups_bounds(s, e, peer_slice, pos, frame);
                        if ef == et {
                            assert_eq!(
                                got_f[pos], got_t[pos],
                                "GROUPS empty mismatch {frame:?} peers={has_peers} tier={tier:?} pos={pos}"
                            );
                        } else {
                            assert_eq!(
                                (got_f[pos], got_t[pos]),
                                (ef, et),
                                "GROUPS mismatch {frame:?} peers={has_peers} tier={tier:?} pos={pos}"
                            );
                        }
                    }
                }
            }
        }
    }
    assert_eq!(state.tagged_used(), 0);
}

// ============================================================================
//  3. Tier 1c: All 4 `EXCLUDE` modes across ALL aggregate & value families
// ============================================================================

#[test]
fn tier1c_exclusions_all_modes_aggregates_and_values() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(0x51C3_0003);

    let part_lens = [1usize, 2, 17, PIECE + 23, 2 * TASK + 15];
    let len: usize = part_lens.iter().sum();

    let mut peer_starts = Vec::new();
    let mut range_i32 = vec![0i32; len];
    let mut off = 0usize;
    for (p_idx, &plen) in part_lens.iter().enumerate() {
        let mut cur = 0usize;
        let mut g_val = 0i32;
        while cur < plen {
            peer_starts.push(off + cur);
            let g_sz = match p_idx {
                0 => 1,
                1 => 2,
                2 => {
                    if cur == 0 {
                        1
                    } else {
                        3
                    }
                }
                3 => {
                    if cur == PIECE - 5 {
                        12
                    } else {
                        (cur % 4) + 1
                    }
                }
                _ => (cur % 5) + 1,
            };
            let end = (cur + g_sz).min(plen);
            for slot in &mut range_i32[off + cur..off + end] {
                *slot = g_val;
            }
            g_val += 10;
            cur = end;
        }
        off += plen;
    }

    let vals_i64: Vec<i64> = (0..len)
        .map(|i| {
            if i % 9 == 0 {
                i64::MIN
            } else {
                ((i as i64 * 17) % 97) - 48
            }
        })
        .collect();
    let vals_f64: Vec<f64> = (0..len)
        .map(|i| {
            if i % 8 == 0 {
                f64::NAN
            } else {
                ((i % 29) as f64) * 1.25 - 15.0
            }
        })
        .collect();
    // Near-equal values (within 1e-10 tolerance) specifically to test `Least` (`min(DOUBLE)`).
    let vals_least: Vec<f64> = (0..len)
        .map(|i| {
            if i % 7 == 0 {
                f64::NAN
            } else if i % 3 == 0 {
                10.0 + (i as f64) * 1e-12
            } else {
                10.0 - (i as f64) * 1e-12
            }
        })
        .collect();
    let vals_y: Vec<f64> = (0..len)
        .map(|i| {
            if i % 11 == 0 {
                f64::NAN
            } else {
                ((i % 19) as f64) * 0.75 - 5.0
            }
        })
        .collect();
    let vals_dec64: Vec<i64> = vals_i64
        .iter()
        .map(|&v| if v == i64::MIN { i64::MIN } else { v * 100 })
        .collect();
    let vals_dec128: Vec<Decimal128> = vals_i64
        .iter()
        .map(|&v| {
            if v == i64::MIN {
                enc_dec128(i128::MIN)
            } else {
                enc_dec128((v as i128) * 1_000_000_000_000i128)
            }
        })
        .collect();

    let mut layout = Layout::new(Kind::Narrow, &part_lens, &mut rng, allocator.clone());
    let partitions = layout.marks(&layout.starts);
    let peers_marks = layout.marks(&peer_starts);
    let c_i64 = layout.store(0, &vals_i64);
    let c_f64 = layout.store(1, &vals_f64);
    let c_y = layout.store(2, &vals_y);
    let c_range = layout.store(3, &range_i32);

    let rows = Rows {
        order: layout.order(),
        partitions: &partitions,
        peers: Some(&peers_marks),
        times: None,
        is_time_descending: None,
        range: Some(RangeColumn {
            cells: c_range,
            ty: SqlType::INT,
            is_desc: false,
            is_nulls_first: true,
        }),
        failed: None,
        is_output_staged: false,
    };

    let base_frames = [
        (
            FrameMode::Rows,
            Bound::UNBOUNDED_PRECEDING,
            Bound::UNBOUNDED_FOLLOWING,
        ),
        (
            FrameMode::Rows,
            Bound::UNBOUNDED_PRECEDING,
            Bound::CURRENT_ROW,
        ),
        (FrameMode::Rows, Bound::preceding(3), Bound::following(3)),
        (
            FrameMode::Rows,
            Bound::CURRENT_ROW,
            Bound::UNBOUNDED_FOLLOWING,
        ),
        (FrameMode::Rows, Bound::CURRENT_ROW, Bound::CURRENT_ROW),
        (FrameMode::Groups, Bound::preceding(2), Bound::following(2)),
        (FrameMode::Groups, Bound::CURRENT_ROW, Bound::CURRENT_ROW),
        (FrameMode::Range, Bound::preceding(20), Bound::following(15)),
    ];

    let exclusions = [
        Exclusion::NoOthers,
        Exclusion::CurrentRow,
        Exclusion::Group,
        Exclusion::Ties,
    ];

    let range_wide: Vec<Option<WideInt>> = range_i32
        .iter()
        .map(|&v| (v != i32::MIN).then(|| WideInt::from_i128(v as i128)))
        .collect();

    let compute_selected = |frame: Frame, pos: usize| -> Vec<usize> {
        let (s, e) = layout.partition(pos);
        let (f, t) = match frame.mode {
            FrameMode::Rows => ref_rows_bounds(s, e, pos, frame),
            FrameMode::Groups => ref_groups_bounds(s, e, Some(&peer_starts), pos, frame),
            FrameMode::Range => ref_range_wide(s, e, &range_wide, false, pos, frame),
            FrameMode::LegacyTimeRange => unreachable!(),
        };
        ref_apply_exclusion(s, e, Some(&peer_starts), pos, f, t, frame.exclusion)
    };

    let tier = Tier::detect();

    for &(mode, lo, hi) in &base_frames {
        for &excl in &exclusions {
            let frame = Frame::new(mode, lo, hi, excl).unwrap();
            let selected_all: Vec<Vec<usize>> =
                (0..len).map(|pos| compute_selected(frame, pos)).collect();

            let agg_cases: &[(Family, &[SqlType], SqlType)] = &[
                (Family::Count, &[], SqlType::LONG),
                (Family::Count, &[SqlType::LONG], SqlType::LONG),
                (Family::Sum, &[SqlType::DOUBLE], SqlType::DOUBLE),
                (Family::Avg, &[SqlType::DOUBLE], SqlType::DOUBLE),
                (Family::Ksum, &[SqlType::DOUBLE], SqlType::DOUBLE),
                (Family::Min, &[SqlType::LONG], SqlType::LONG),
                (Family::Max, &[SqlType::LONG], SqlType::LONG),
                (Family::Min, &[SqlType::DOUBLE], SqlType::DOUBLE),
                (Family::Max, &[SqlType::DOUBLE], SqlType::DOUBLE),
                (Family::VarPop, &[SqlType::DOUBLE], SqlType::DOUBLE),
                (Family::VarSamp, &[SqlType::DOUBLE], SqlType::DOUBLE),
                (Family::StddevPop, &[SqlType::DOUBLE], SqlType::DOUBLE),
                (Family::StddevSamp, &[SqlType::DOUBLE], SqlType::DOUBLE),
                (
                    Family::CovarPop,
                    &[SqlType::DOUBLE, SqlType::DOUBLE],
                    SqlType::DOUBLE,
                ),
                (
                    Family::CovarSamp,
                    &[SqlType::DOUBLE, SqlType::DOUBLE],
                    SqlType::DOUBLE,
                ),
                (
                    Family::Corr,
                    &[SqlType::DOUBLE, SqlType::DOUBLE],
                    SqlType::DOUBLE,
                ),
            ];

            for &(family, arg_tys, res_ty) in agg_cases {
                let arg_cells: Vec<_> = match arg_tys.len() {
                    0 => vec![],
                    1 if arg_tys[0] == SqlType::LONG => vec![c_i64],
                    1 => vec![c_f64],
                    2 => vec![c_y, c_f64],
                    _ => unreachable!(),
                };
                let call = Call {
                    family,
                    args: arg_tys,
                    result: res_ty,
                    frame,
                    is_partitioned: true,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                };
                let out_cells = if res_ty == SqlType::LONG {
                    layout.cells::<i64>(4)
                } else {
                    layout.cells::<f64>(4)
                };
                // SAFETY: all cells belong to `layout`.
                let mut func =
                    unsafe { create(call, &arg_cells, out_cells, &rows, tier, &allocator) }
                        .unwrap();
                run(func.as_mut(), &rows, &mut rng);

                if res_ty == SqlType::LONG {
                    let got = layout.load::<i64>(4);
                    for (pos, sel) in selected_all.iter().enumerate() {
                        let expected = match family {
                            Family::Count if arg_tys.is_empty() => sel.len() as i64,
                            Family::Count => {
                                sel.iter().filter(|&&r| vals_i64[r] != i64::MIN).count() as i64
                            }
                            Family::Sum => {
                                let mut acc = 0i64;
                                let mut any = false;
                                for &r in sel {
                                    if vals_i64[r] != i64::MIN {
                                        acc += vals_i64[r];
                                        any = true;
                                    }
                                }
                                if any {
                                    acc
                                } else {
                                    i64::MIN
                                }
                            }
                            Family::Min => sel
                                .iter()
                                .map(|&r| vals_i64[r])
                                .filter(|&v| v != i64::MIN)
                                .min()
                                .unwrap_or(i64::MIN),
                            Family::Max => sel
                                .iter()
                                .map(|&r| vals_i64[r])
                                .filter(|&v| v != i64::MIN)
                                .max()
                                .unwrap_or(i64::MIN),
                            _ => unreachable!(),
                        };
                        assert_eq!(
                            got[pos], expected,
                            "EXCLUDE {family:?}({arg_tys:?}) {frame:?} pos={pos}"
                        );
                    }
                } else {
                    let got = layout.load::<f64>(4);
                    for (pos, sel) in selected_all.iter().enumerate() {
                        let ctx = format!("EXCLUDE {family:?}({arg_tys:?}) {frame:?} pos={pos}");
                        if family == Family::Min && arg_tys == [SqlType::DOUBLE] {
                            let fin_min = sel
                                .iter()
                                .map(|&r| vals_f64[r])
                                .filter(|v| v.is_finite())
                                .reduce(f64::min);
                            match fin_min {
                                None => assert!(got[pos].is_nan(), "{ctx}: got {}", got[pos]),
                                Some(m) => {
                                    assert!(
                                        got[pos].is_finite() && (got[pos] - m).abs() <= 1e-9,
                                        "{ctx}: actual={} min={m}",
                                        got[pos]
                                    );
                                }
                            }
                            continue;
                        }
                        let expected = match family {
                            Family::Avg if arg_tys == [SqlType::LONG] => {
                                let ns: Vec<f64> = sel
                                    .iter()
                                    .map(|&r| vals_i64[r])
                                    .filter(|&v| v != i64::MIN)
                                    .map(|v| v as f64)
                                    .collect();
                                if ns.is_empty() {
                                    f64::NAN
                                } else {
                                    ns.iter().sum::<f64>() / ns.len() as f64
                                }
                            }
                            Family::Sum | Family::Ksum => {
                                let ns: Vec<f64> = sel
                                    .iter()
                                    .map(|&r| vals_f64[r])
                                    .filter(|v| v.is_finite())
                                    .collect();
                                if ns.is_empty() {
                                    f64::NAN
                                } else {
                                    ns.iter().sum::<f64>()
                                }
                            }
                            Family::Avg => {
                                let ns: Vec<f64> = sel
                                    .iter()
                                    .map(|&r| vals_f64[r])
                                    .filter(|v| v.is_finite())
                                    .collect();
                                if ns.is_empty() {
                                    f64::NAN
                                } else {
                                    ns.iter().sum::<f64>() / ns.len() as f64
                                }
                            }
                            Family::Max => sel
                                .iter()
                                .map(|&r| vals_f64[r])
                                .filter(|v| v.is_finite())
                                .reduce(f64::max)
                                .unwrap_or(f64::NAN),
                            Family::VarPop
                            | Family::VarSamp
                            | Family::StddevPop
                            | Family::StddevSamp => {
                                let ns: Vec<f64> = sel
                                    .iter()
                                    .map(|&r| vals_f64[r])
                                    .filter(|v| v.is_finite())
                                    .collect();
                                let is_samp =
                                    matches!(family, Family::VarSamp | Family::StddevSamp);
                                let min_n = if is_samp { 2 } else { 1 };
                                if ns.len() < min_n {
                                    f64::NAN
                                } else {
                                    let mean = ns.iter().sum::<f64>() / ns.len() as f64;
                                    let ss: f64 = ns.iter().map(|v| (v - mean) * (v - mean)).sum();
                                    let denom = if is_samp {
                                        (ns.len() - 1) as f64
                                    } else {
                                        ns.len() as f64
                                    };
                                    let var = (ss / denom).max(0.0);
                                    if matches!(family, Family::StddevPop | Family::StddevSamp) {
                                        var.sqrt()
                                    } else {
                                        var
                                    }
                                }
                            }
                            Family::CovarPop | Family::CovarSamp | Family::Corr => {
                                let pairs: Vec<(f64, f64)> = sel
                                    .iter()
                                    .map(|&r| (vals_y[r], vals_f64[r]))
                                    .filter(|(y, x)| y.is_finite() && x.is_finite())
                                    .collect();
                                let min_n = if family == Family::CovarPop { 1 } else { 2 };
                                if pairs.len() < min_n {
                                    f64::NAN
                                } else {
                                    let n = pairs.len() as f64;
                                    let my = pairs.iter().map(|p| p.0).sum::<f64>() / n;
                                    let mx = pairs.iter().map(|p| p.1).sum::<f64>() / n;
                                    let sxy: f64 =
                                        pairs.iter().map(|(y, x)| (y - my) * (x - mx)).sum();
                                    match family {
                                        Family::CovarPop => sxy / n,
                                        Family::CovarSamp => sxy / (n - 1.0),
                                        Family::Corr => {
                                            let sxx: f64 = pairs
                                                .iter()
                                                .map(|(_, x)| (x - mx) * (x - mx))
                                                .sum();
                                            let syy: f64 = pairs
                                                .iter()
                                                .map(|(y, _)| (y - my) * (y - my))
                                                .sum();
                                            let d = (sxx * syy).sqrt();
                                            if d == 0.0 {
                                                f64::NAN
                                            } else {
                                                sxy / d
                                            }
                                        }
                                        _ => unreachable!(),
                                    }
                                }
                            }
                            _ => unreachable!(),
                        };
                        assert_f64_close(got[pos], expected, 1e-8, &ctx);
                    }
                }
            }

            // 2) `Values`: `first_value`, `last_value`, `nth_value` with & without `IGNORE NULLS`
            for &is_ignoring_nulls in &[false, true] {
                for &pick in &[
                    Pick::Nth(0, frame),
                    Pick::Nth(1, frame),
                    Pick::Nth(2, frame),
                    Pick::Last(frame),
                ] {
                    let out_cells = layout.cells::<i64>(4);
                    // SAFETY: layout holds column 0 and column 4.
                    let mut func = unsafe {
                        Values::new(
                            pick,
                            is_ignoring_nulls,
                            Missing::Null,
                            SqlType::LONG,
                            c_i64,
                            out_cells,
                            &rows,
                            tier,
                            &allocator,
                        )
                    }
                    .unwrap();
                    run(&mut func, &rows, &mut rng);
                    let got = layout.load::<i64>(4);
                    for (pos, sel) in selected_all.iter().enumerate() {
                        let expected = match pick {
                            Pick::Nth(k, _) => {
                                if is_ignoring_nulls {
                                    sel.iter()
                                        .map(|&r| vals_i64[r])
                                        .filter(|&v| v != i64::MIN)
                                        .nth(k)
                                        .unwrap_or(i64::MIN)
                                } else {
                                    sel.get(k).map(|&r| vals_i64[r]).unwrap_or(i64::MIN)
                                }
                            }
                            Pick::Last(_) => {
                                if is_ignoring_nulls {
                                    sel.iter()
                                        .rev()
                                        .map(|&r| vals_i64[r])
                                        .find(|&v| v != i64::MIN)
                                        .unwrap_or(i64::MIN)
                                } else {
                                    sel.last().map(|&r| vals_i64[r]).unwrap_or(i64::MIN)
                                }
                            }
                            _ => unreachable!(),
                        };
                        assert_eq!(
                            got[pos], expected,
                            "EXCLUDE Values {pick:?} ignore_nulls={is_ignoring_nulls} pos={pos}"
                        );
                    }
                }
            }
        }
    }

    // 2b) Dedicated `Least` (`min(DOUBLE)`) tolerance check under all 4 exclusions & frame modes.
    {
        let mut llayout = Layout::new(Kind::Same, &part_lens, &mut rng, allocator.clone());
        let lparts = llayout.marks(&llayout.starts);
        let lpeers = llayout.marks(&peer_starts);
        let c_least = llayout.store(0, &vals_least);
        let c_lrange = llayout.store(1, &range_i32);
        let lrows = Rows {
            order: llayout.order(),
            partitions: &lparts,
            peers: Some(&lpeers),
            times: None,
            is_time_descending: None,
            range: Some(RangeColumn {
                cells: c_lrange,
                ty: SqlType::INT,
                is_desc: false,
                is_nulls_first: true,
            }),
            failed: None,
            is_output_staged: false,
        };
        for &(mode, lo, hi) in &base_frames {
            for &excl in &exclusions {
                let frame = Frame::new(mode, lo, hi, excl).unwrap();
                let call = Call {
                    family: Family::Min,
                    args: &[SqlType::DOUBLE],
                    result: SqlType::DOUBLE,
                    frame,
                    is_partitioned: true,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                };
                // SAFETY: layout holds column 0 and column 2.
                let mut func = unsafe {
                    create(
                        call,
                        &[c_least],
                        llayout.cells::<f64>(2),
                        &lrows,
                        tier,
                        &allocator,
                    )
                }
                .unwrap();
                run(func.as_mut(), &lrows, &mut rng);
                let got = llayout.load::<f64>(2);
                for (pos, &val) in got.iter().enumerate().take(len) {
                    let sel = compute_selected(frame, pos);
                    let fin_min = sel
                        .iter()
                        .map(|&r| vals_least[r])
                        .filter(|v| v.is_finite())
                        .reduce(f64::min);
                    match fin_min {
                        None => assert!(val.is_nan(), "Least {frame:?} pos={pos}: got {val}"),
                        Some(m) => {
                            assert!(
                                val.is_finite() && (val - m).abs() <= 1e-9,
                                "Least {frame:?} pos={pos}: actual={val} min={m}"
                            );
                        }
                    }
                }
            }
        }
    }

    // 3) Decimal `SUM` and `AVG` (`DECIMAL64` & `DECIMAL128`) under all 4 exclusions
    {
        let mut dlayout = Layout::new(Kind::Same, &part_lens, &mut rng, allocator.clone());
        let dparts = dlayout.marks(&dlayout.starts);
        let dpeers = dlayout.marks(&peer_starts);
        let c_d64 = dlayout.store(0, &vals_dec64);
        let c_d128 = dlayout.store(1, &vals_dec128);
        let drows = Rows {
            order: dlayout.order(),
            partitions: &dparts,
            peers: Some(&dpeers),
            times: None,
            is_time_descending: None,
            range: None,
            failed: None,
            is_output_staged: false,
        };
        let dec64_ty = SqlType::decimal(18, 2);
        let dec128_res_ty = SqlType::decimal(38, 2);
        let dec128_ty = SqlType::decimal(38, 6);
        let dec256_res_ty = SqlType::decimal(76, 6);
        for &(mode, lo, hi) in &[
            (
                FrameMode::Rows,
                Bound::UNBOUNDED_PRECEDING,
                Bound::UNBOUNDED_FOLLOWING,
            ),
            (FrameMode::Rows, Bound::preceding(4), Bound::following(4)),
            (FrameMode::Groups, Bound::preceding(2), Bound::following(1)),
        ] {
            for &excl in &exclusions {
                let frame = Frame::new(mode, lo, hi, excl).unwrap();
                let selected_all: Vec<Vec<usize>> = (0..len)
                    .map(|pos| {
                        let (s, e) = dlayout.partition(pos);
                        let (f, t) = match frame.mode {
                            FrameMode::Rows => ref_rows_bounds(s, e, pos, frame),
                            FrameMode::Groups => {
                                ref_groups_bounds(s, e, Some(&peer_starts), pos, frame)
                            }
                            _ => unreachable!(),
                        };
                        ref_apply_exclusion(s, e, Some(&peer_starts), pos, f, t, excl)
                    })
                    .collect();

                // DECIMAL64 SUM -> DECIMAL128
                let call = Call {
                    family: Family::Sum,
                    args: &[dec64_ty],
                    result: dec128_res_ty,
                    frame,
                    is_partitioned: true,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                };
                // SAFETY: layout holds column 0 and column 2.
                let mut func = unsafe {
                    create(
                        call,
                        &[c_d64],
                        dlayout.cells::<Decimal128>(2),
                        &drows,
                        tier,
                        &allocator,
                    )
                }
                .unwrap();
                run(func.as_mut(), &drows, &mut rng);
                let got = dlayout.load::<Decimal128>(2);
                for (pos, sel) in selected_all.iter().enumerate() {
                    let mut sum = 0i128;
                    let mut any = false;
                    for &r in sel {
                        if vals_dec64[r] != i64::MIN {
                            sum += vals_dec64[r] as i128;
                            any = true;
                        }
                    }
                    let exp = if any {
                        enc_dec128(sum)
                    } else {
                        enc_dec128(i128::MIN)
                    };
                    assert_eq!(got[pos].0, exp.0, "DECIMAL64 SUM {frame:?} pos={pos}");
                }

                // DECIMAL128 SUM -> DECIMAL256
                let call_sum = Call {
                    family: Family::Sum,
                    args: &[dec128_ty],
                    result: dec256_res_ty,
                    frame,
                    is_partitioned: true,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                };
                // SAFETY: layout holds column 1 and column 3.
                let mut func = unsafe {
                    create(
                        call_sum,
                        &[c_d128],
                        dlayout.cells::<Decimal256>(3),
                        &drows,
                        tier,
                        &allocator,
                    )
                }
                .unwrap();
                run(func.as_mut(), &drows, &mut rng);
                let got = dlayout.load::<Decimal256>(3);
                for (pos, sel) in selected_all.iter().enumerate() {
                    let mut sum = 0i128;
                    let mut any = false;
                    for &r in sel {
                        let raw = vals_dec128[r];
                        let v = ((raw.0[0] as u128) << 64 | raw.0[1] as u128) as i128;
                        if v != i128::MIN {
                            sum += v;
                            any = true;
                        }
                    }
                    let exp = if any {
                        enc_dec256(WideInt::from_i128(sum).to_i256())
                    } else {
                        enc_dec256(I256 { hi: i128::MIN, lo: 0 })
                    };
                    assert_eq!(got[pos].0, exp.0, "DECIMAL128 SUM {frame:?} pos={pos}");
                }

                // DECIMAL128 AVG -> DECIMAL128
                let call_avg = Call {
                    family: Family::Avg,
                    args: &[dec128_ty],
                    result: dec128_ty,
                    frame,
                    is_partitioned: true,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                };
                // SAFETY: layout holds column 1 and column 4.
                let mut func = unsafe {
                    create(
                        call_avg,
                        &[c_d128],
                        dlayout.cells::<Decimal128>(4),
                        &drows,
                        tier,
                        &allocator,
                    )
                }
                .unwrap();
                run(func.as_mut(), &drows, &mut rng);
                let got = dlayout.load::<Decimal128>(4);
                for (pos, sel) in selected_all.iter().enumerate() {
                    let mut sum = 0i128;
                    let mut count = 0i128;
                    for &r in sel {
                        let raw = vals_dec128[r];
                        let v = ((raw.0[0] as u128) << 64 | raw.0[1] as u128) as i128;
                        if v != i128::MIN {
                            sum += v;
                            count += 1;
                        }
                    }
                    if count == 0 {
                        assert_eq!(got[pos].0, enc_dec128(i128::MIN).0);
                    } else {
                        let q = sum / count;
                        let got_v = ((got[pos].0[0] as u128) << 64 | got[pos].0[1] as u128) as i128;
                        assert!(
                            (got_v - q).abs() <= 1,
                            "DECIMAL128 AVG {frame:?} pos={pos}: got={got_v} approx={q}"
                        );
                    }
                }
            }
        }
    }

    drop(peers_marks);
    drop(partitions);
    drop(layout);
    assert_eq!(state.tagged_used(), 0);
}

// ============================================================================
//  4. Tier 2: Generic Single-Expression `RANGE` across ALL 14 types & ALL SIMD tiers
// ============================================================================

#[allow(clippy::too_many_arguments)]
fn check_wide_range_type<T: crate::kernel::expr::vector::Value>(
    ty: SqlType,
    name: &str,
    part_samples: &[Vec<Option<WideInt>>],
    encode: fn(Option<WideInt>) -> T,
    frames: &[Frame],
    kinds: &[Kind],
    allocator: &QdbAllocator,
) {
    let mut rng = StdRng::seed_from_u64(0x52D0_0000 ^ ty.code() as u64);
    let tiers = all_tiers();
    let part_lens: Vec<usize> = part_samples.iter().map(|p| p.len()).collect();
    let len: usize = part_lens.iter().sum();

    for &is_desc in &[false, true] {
        for &is_nulls_first in &[true, false] {
            let mut sorted: Vec<Option<WideInt>> = Vec::with_capacity(len);
            for part in part_samples {
                let mut nulls: Vec<Option<WideInt>> =
                    part.iter().copied().filter(|v| v.is_none()).collect();
                let mut non_nulls: Vec<WideInt> = part.iter().copied().flatten().collect();
                non_nulls.sort();
                if is_desc {
                    non_nulls.reverse();
                }
                if is_nulls_first {
                    sorted.append(&mut nulls);
                    sorted.extend(non_nulls.into_iter().map(Some));
                } else {
                    sorted.extend(non_nulls.into_iter().map(Some));
                    sorted.append(&mut nulls);
                }
            }
            let encoded: Vec<T> = sorted.iter().copied().map(encode).collect();
            // Build peer starts matching `Group::rows` (each distinct value/NULL block starts a peer group).
            let mut peer_starts = Vec::new();
            let mut p_off = 0usize;
            for &plen in &part_lens {
                if plen > 0 {
                    peer_starts.push(p_off);
                    for i in 1..plen {
                        if sorted[p_off + i] != sorted[p_off + i - 1] {
                            peer_starts.push(p_off + i);
                        }
                    }
                }
                p_off += plen;
            }

            for &kind in kinds {
                let mut layout = Layout::new(kind, &part_lens, &mut rng, allocator.clone());
                let partitions = layout.marks(&layout.starts);
                let peers_marks = layout.marks(&peer_starts);
                let c_range = layout.store(0, &encoded);
                let rows = Rows {
                    order: layout.order(),
                    partitions: &partitions,
                    peers: Some(&peers_marks),
                    times: None,
                    is_time_descending: None,
                    range: Some(RangeColumn { cells: c_range, ty, is_desc, is_nulls_first }),
                    failed: None,
                    is_output_staged: false,
                };

                for &frame in frames {
                    let mut exp_f = vec![0usize; len];
                    let mut exp_t = vec![0usize; len];
                    for pos in 0..len {
                        let (s, e) = layout.partition(pos);
                        let (f, t) = ref_range_wide(s, e, &sorted, is_desc, pos, frame);
                        exp_f[pos] = f;
                        exp_t[pos] = t;
                    }
                    for &tier in &tiers {
                        let (got_f, got_t) = eval_frames(&rows, frame, tier, allocator);
                        for pos in 0..len {
                            let (s, e) = layout.partition(pos);
                            assert!(
                                got_f[pos] >= s && got_f[pos] <= got_t[pos] && got_t[pos] <= e,
                                "{name} invariant fail desc={is_desc} nf={is_nulls_first} {frame:?} tier={tier:?} pos={pos}"
                            );
                            if exp_f[pos] == exp_t[pos] {
                                assert_eq!(
                                    got_f[pos], got_t[pos],
                                    "{name} empty mismatch desc={is_desc} nf={is_nulls_first} kind={kind:?} {frame:?} tier={tier:?} pos={pos}: got {}..{}",
                                    got_f[pos], got_t[pos]
                                );
                            } else {
                                assert_eq!(
                                    (got_f[pos], got_t[pos]),
                                    (exp_f[pos], exp_t[pos]),
                                    "{name} mismatch desc={is_desc} nf={is_nulls_first} kind={kind:?} {frame:?} tier={tier:?} pos={pos}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn tier2_sql_range_all_14_types_and_simd_parity() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();

    let u64_frames = |small: u64, med: u64, big: u64| -> Vec<Frame> {
        vec![
            range_f(Bound::UNBOUNDED_PRECEDING, Bound::CURRENT_ROW),
            range_f(Bound::UNBOUNDED_PRECEDING, Bound::preceding(small)),
            range_f(Bound::UNBOUNDED_PRECEDING, Bound::following(small)),
            range_f(Bound::preceding(small), Bound::CURRENT_ROW),
            range_f(Bound::preceding(med), Bound::preceding(small)),
            range_f(Bound::preceding(small), Bound::following(med)),
            range_f(Bound::CURRENT_ROW, Bound::CURRENT_ROW),
            range_f(Bound::CURRENT_ROW, Bound::following(small)),
            range_f(Bound::CURRENT_ROW, Bound::UNBOUNDED_FOLLOWING),
            range_f(Bound::following(small), Bound::following(med)),
            range_f(Bound::following(small), Bound::UNBOUNDED_FOLLOWING),
            // Inverted bounds: non-NULL gets empty; NULL STILL matches `[n_start, n_end)`!
            range_f(Bound::preceding(small), Bound::preceding(med)),
            range_f(Bound::following(med), Bound::following(small)),
            // Huge / overflow-triggering offset
            range_f(Bound::preceding(big), Bound::following(big)),
        ]
    };

    // 1) BYTE (`i8`, NO NULL sentinel: `-128` is a REAL value!)
    {
        let mut p_large = Vec::new();
        for v in -128i8..=127i8 {
            p_large.push(Some(WideInt::from_i128(v as i128)));
            if v % 25 == 0 {
                for _ in 0..9 {
                    p_large.push(Some(WideInt::from_i128(v as i128)));
                }
            }
        }
        let parts = vec![
            vec![Some(WideInt::from_i128(-128))],
            vec![
                Some(WideInt::from_i128(-128)),
                Some(WideInt::from_i128(127)),
            ],
            p_large,
        ];
        check_wide_range_type::<i8>(
            SqlType::BYTE,
            "BYTE",
            &parts,
            |v| v.unwrap().to_i128() as i8,
            &u64_frames(5, 20, 300),
            &KINDS,
            &allocator,
        );
    }

    // 2) SHORT (`i16`, NO NULL sentinel: `-32768` is a REAL value!)
    {
        let mut p_large = Vec::new();
        for i in 0..220i32 {
            let v = match i {
                0..=9 => i16::MIN,
                10..=19 => i16::MIN + 1,
                200..=209 => i16::MAX - 1,
                210..=219 => i16::MAX,
                _ => ((i - 110) * 17) as i16,
            };
            p_large.push(Some(WideInt::from_i128(v as i128)));
        }
        let parts = vec![vec![Some(WideInt::from_i128(i16::MIN as i128))], p_large];
        check_wide_range_type::<i16>(
            SqlType::SHORT,
            "SHORT",
            &parts,
            |v| v.unwrap().to_i128() as i16,
            &u64_frames(25, 100, 70_000),
            &[Kind::Same, Kind::Narrow],
            &allocator,
        );
    }

    // 3) DECIMAL8 (`i8`, NULL = `i8::MIN = -128`!)
    {
        let mut p_large = vec![None; 12];
        for v in -127i8..=127i8 {
            p_large.push(Some(WideInt::from_i128(v as i128)));
        }
        let parts = vec![
            vec![None, None, None],
            vec![
                Some(WideInt::from_i128(-127)),
                None,
                Some(WideInt::from_i128(127)),
            ],
            p_large,
        ];
        check_wide_range_type::<i8>(
            SqlType::decimal(2, 0),
            "DECIMAL8",
            &parts,
            |v| match v {
                None => i8::MIN,
                Some(b) => b.to_i128() as i8,
            },
            &u64_frames(4, 15, 250),
            &[Kind::Same, Kind::Narrow],
            &allocator,
        );
    }

    // 4) DECIMAL16 (`i16`, NULL = `i16::MIN = -32768`!)
    {
        let mut p_large = vec![None; 10];
        for i in 0..180i32 {
            let v = match i {
                0..=8 => i16::MIN + 1,
                170..=179 => i16::MAX,
                _ => ((i - 90) * 30) as i16,
            };
            p_large.push(Some(WideInt::from_i128(v as i128)));
        }
        let parts = vec![vec![None; 5], p_large];
        check_wide_range_type::<i16>(
            SqlType::decimal(4, 0),
            "DECIMAL16",
            &parts,
            |v| match v {
                None => i16::MIN,
                Some(b) => b.to_i128() as i16,
            },
            &u64_frames(30, 120, 60_000),
            &[Kind::Same, Kind::Wide],
            &allocator,
        );
    }

    // 5) INT & DECIMAL32 (`i32`, NULL = `i32::MIN`, exercises 16-lane `i32x16` + overflow splits!)
    {
        let mut p_large = vec![None; 18];
        for i in 0..(2 * TASK + 40) as i32 {
            let v = match i {
                0..=9 => i32::MIN + 1,
                10..=19 => i32::MIN + 50,
                20..=34 => -100,
                k if k >= (2 * TASK + 30) as i32 => i32::MAX,
                k if k >= (2 * TASK + 20) as i32 => i32::MAX - 40,
                k => (k - 100) * 7,
            };
            p_large.push(Some(WideInt::from_i128(v as i128)));
        }
        let parts = vec![vec![None], vec![Some(WideInt::from_i128(0))], p_large];
        for (ty, name) in [(SqlType::INT, "INT"), (SqlType::decimal(9, 2), "DECIMAL32")] {
            check_wide_range_type::<i32>(
                ty,
                name,
                &parts,
                |v| match v {
                    None => i32::MIN,
                    Some(b) => b.to_i128() as i32,
                },
                &u64_frames(20, 100, (i32::MAX as u64) + 500),
                &[Kind::Same, Kind::Narrow],
                &allocator,
            );
        }
    }

    // 6) LONG, DATE, TIMESTAMP_MICRO, TIMESTAMP_NANO, DECIMAL64 (`i64x8` + `u64 > i64::MAX` bias!)
    {
        let mut p_large = vec![None; 14];
        for i in 0..(2 * TASK + 30) as i64 {
            let v = match i {
                0..=8 => i64::MIN + 1,
                9..=16 => i64::MIN + 1_000,
                17..=28 => 0,
                k if k >= (2 * TASK + 22) as i64 => i64::MAX,
                k if k >= (2 * TASK + 14) as i64 => i64::MAX - 500,
                k => (k - 100) * 100,
            };
            p_large.push(Some(WideInt::from_i128(v as i128)));
        }
        let parts = vec![
            vec![None; 4],
            vec![
                Some(WideInt::from_i128((i64::MIN + 1) as i128)),
                Some(WideInt::from_i128(i64::MAX as i128)),
            ],
            p_large,
        ];
        let mut frames = u64_frames(150, 500, (i64::MAX as u64) + 10_000);
        frames.push(range_f(
            Bound::preceding(u64::MAX),
            Bound::following(u64::MAX),
        ));
        for (ty, name, kinds) in [
            (SqlType::LONG, "LONG", KINDS.as_slice()),
            (SqlType::DATE, "DATE", &[Kind::Same][..]),
            (
                SqlType::TIMESTAMP_MICRO,
                "TIMESTAMP_MICRO",
                &[Kind::Same][..],
            ),
            (
                SqlType::TIMESTAMP_NANO,
                "TIMESTAMP_NANO",
                &[Kind::Narrow][..],
            ),
            (SqlType::decimal(18, 4), "DECIMAL64", &[Kind::Wide][..]),
        ] {
            check_wide_range_type::<i64>(
                ty,
                name,
                &parts,
                |v| match v {
                    None => i64::MIN,
                    Some(b) => b.to_i128() as i64,
                },
                &frames,
                kinds,
                &allocator,
            );
        }
    }

    // 7) DECIMAL128: BOTH narrow partition (O(1) narrow-to-`i64x8` SIMD fast path!)
    //    AND wide partition (> i64::MAX, triggers 128-bit Path A/0/Gallop)!
    {
        let mut p_narrow = vec![None; 6];
        for i in 0..160i64 {
            p_narrow.push(Some(WideInt::from_i128(((i - 80) * 50) as i128)));
        }
        let huge = 1i128 << 100;
        let mut p_wide = vec![None; 8];
        p_wide.push(Some(WideInt::from_i128(i128::MIN + 1)));
        p_wide.push(Some(WideInt::from_i128(i128::MIN + 500)));
        for i in 0..140i128 {
            p_wide.push(Some(WideInt::from_i128(huge + (i / 3) * 100)));
        }
        p_wide.push(Some(WideInt::from_i128(i128::MAX - 200)));
        p_wide.push(Some(WideInt::from_i128(i128::MAX)));

        let mut frames = u64_frames(150, 400, 1_000_000);
        let off_big = BoundOffset::u128(1u128 << 101);
        frames.push(range_f(
            Bound::preceding_offset(off_big),
            Bound::following_offset(off_big),
        ));
        check_wide_range_type::<Decimal128>(
            SqlType::decimal(38, 0),
            "DECIMAL128",
            &[p_narrow, p_wide],
            |v| match v {
                None => enc_dec128(i128::MIN),
                Some(b) => enc_dec128(b.to_i128()),
            },
            &frames,
            &[Kind::Same, Kind::Narrow],
            &allocator,
        );
    }

    // 8) DECIMAL256: BOTH narrow partition (O(1) narrow-to-`i64x8` SIMD fast path!)
    //    AND wide partition (> i128::MAX, triggers 256-bit Path A/0/Gallop)!
    {
        let mut p_narrow = vec![None; 5];
        for i in 0..130i64 {
            p_narrow.push(Some(WideInt::from_i128(((i - 65) * 40) as i128)));
        }
        let giant = WideInt::from_i256(I256 { hi: 1i128 << 72, lo: 0 });
        let i256_max = WideInt::from_i256(I256 { hi: i128::MAX, lo: u128::MAX });
        let i256_min_plus_1 = WideInt::from_i256(I256 { hi: i128::MIN, lo: 1 });
        let mut p_wide = vec![None; 6];
        p_wide.push(Some(i256_min_plus_1));
        p_wide.push(Some(i256_min_plus_1.add(WideInt::from_i128(300))));
        for i in 0..130i128 {
            p_wide.push(Some(giant.add(WideInt::from_i128((i / 4) * 100))));
        }
        p_wide.push(Some(i256_max.sub(WideInt::from_i128(100))));
        p_wide.push(Some(i256_max));

        let mut frames = u64_frames(120, 350, 1_000_000);
        let off_256 = BoundOffset::u256(U256 { hi: 1u128 << 80, lo: 0 });
        frames.push(range_f(
            Bound::preceding_offset(off_256),
            Bound::following_offset(off_256),
        ));
        check_wide_range_type::<Decimal256>(
            SqlType::decimal(76, 0),
            "DECIMAL256",
            &[p_narrow, p_wide],
            |v| match v {
                None => enc_dec256(I256 { hi: i128::MIN, lo: 0 }),
                Some(b) => enc_dec256(b.to_i256()),
            },
            &frames,
            &[Kind::Same, Kind::Wide],
            &allocator,
        );
    }

    // 9) FLOAT (widened losslessly to `f64` with 64-bit `f64` offsets) & DOUBLE (`f64x8`):
    //    `NaN`, `+Inf`, `-Inf` (all NULL), `-0.0` == `+0.0`, subnormals, `0.1f64` precision
    //    (distinguishing `f64` vs truncated `f32`), `1e50f64` (> `f32::MAX`) offsets, `+Inf`
    //    offset, inverted bounds with NULLs!
    {
        let mut rng = StdRng::seed_from_u64(0x52F0_0004);
        let tiers = all_tiers();

        let mut p_main: Vec<f64> = vec![
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            -1e30,
            -100.0,
            -10.5,
            -0.0,
            -0.0,
            0.0,
            0.0,
            -0.0,
            0.0,
            0.0,
            -0.0,
            0.0,
            1e-30,
            0.1f32 as f64,
            0.2f32 as f64,
            0.5,
            1.0,
            1.1f32 as f64,
            1.2f32 as f64,
            2.5,
            10.0,
            100.0,
            1e30,
        ];
        for i in 0..200 {
            p_main.push(((i / 3) as f64) * 1.5 - 30.0);
        }
        let part_samples = [
            vec![f64::NAN, f64::INFINITY, f64::NEG_INFINITY],
            vec![-0.0, 0.0],
            p_main,
        ];
        let part_lens: Vec<usize> = part_samples.iter().map(|p| p.len()).collect();
        let len: usize = part_lens.iter().sum();

        for is_f32 in [true, false] {
            let ty = if is_f32 {
                SqlType::FLOAT
            } else {
                SqlType::DOUBLE
            };
            let off = BoundOffset::f64;
            let frames = [
                range_f(Bound::UNBOUNDED_PRECEDING, Bound::CURRENT_ROW),
                range_f(
                    Bound::UNBOUNDED_PRECEDING,
                    Bound::preceding_offset(off(2.0)),
                ),
                range_f(Bound::preceding_offset(off(3.0)), Bound::CURRENT_ROW),
                range_f(
                    Bound::preceding_offset(off(5.0)),
                    Bound::preceding_offset(off(1.0)),
                ),
                range_f(
                    Bound::preceding_offset(off(2.5)),
                    Bound::following_offset(off(4.5)),
                ),
                // Exact 64-bit `f64` offset `0.1`: `1.0f32 + 0.1f64 < 1.1f32 as f64`!
                range_f(Bound::CURRENT_ROW, Bound::following_offset(off(0.1))),
                range_f(
                    Bound::preceding_offset(off(0.1)),
                    Bound::following_offset(off(0.1)),
                ),
                // Offset `1e50f64` exceeds `f32::MAX` (~3.4e38) yet stays finite in `f64`.
                range_f(
                    Bound::preceding_offset(off(1e50)),
                    Bound::following_offset(off(1e50)),
                ),
                range_f(
                    Bound::preceding_offset(off(1e50)),
                    Bound::preceding_offset(off(1e40)),
                ),
                range_f(Bound::CURRENT_ROW, Bound::CURRENT_ROW),
                range_f(Bound::CURRENT_ROW, Bound::following_offset(off(3.0))),
                range_f(Bound::CURRENT_ROW, Bound::UNBOUNDED_FOLLOWING),
                range_f(
                    Bound::following_offset(off(1.0)),
                    Bound::following_offset(off(6.0)),
                ),
                range_f(
                    Bound::following_offset(off(2.0)),
                    Bound::UNBOUNDED_FOLLOWING,
                ),
                range_f(
                    Bound::preceding_offset(off(1.0)),
                    Bound::preceding_offset(off(5.0)),
                ),
                range_f(
                    Bound::preceding_offset(off(f64::INFINITY)),
                    Bound::following_offset(off(f64::INFINITY)),
                ),
                range_f(
                    Bound::preceding_offset(off(1e305)),
                    Bound::following_offset(off(1e305)),
                ),
            ];

            for &is_desc in &[false, true] {
                for &is_nulls_first in &[true, false] {
                    let mut sorted_f64: Vec<f64> = Vec::with_capacity(len);
                    for part in &part_samples {
                        let mut nulls: Vec<f64> =
                            part.iter().copied().filter(|v| !v.is_finite()).collect();
                        let mut fins: Vec<f64> = part
                            .iter()
                            .copied()
                            .filter(|v| v.is_finite())
                            .map(|v| if is_f32 { (v as f32) as f64 } else { v })
                            .collect();
                        fins.sort_by(|a, b| a.total_cmp(b));
                        if is_desc {
                            fins.reverse();
                        }
                        if is_nulls_first {
                            sorted_f64.append(&mut nulls);
                            sorted_f64.append(&mut fins);
                        } else {
                            sorted_f64.append(&mut fins);
                            sorted_f64.append(&mut nulls);
                        }
                    }
                    let mut peer_starts = Vec::new();
                    let mut p_off = 0usize;
                    for &plen in &part_lens {
                        if plen > 0 {
                            peer_starts.push(p_off);
                            for i in 1..plen {
                                let (a, b) = (sorted_f64[p_off + i - 1], sorted_f64[p_off + i]);
                                let same = (!a.is_finite() && !b.is_finite()) || a == b;
                                if !same {
                                    peer_starts.push(p_off + i);
                                }
                            }
                        }
                        p_off += plen;
                    }

                    for &kind in &[Kind::Same, Kind::Narrow] {
                        let mut layout = Layout::new(kind, &part_lens, &mut rng, allocator.clone());
                        let partitions = layout.marks(&layout.starts);
                        let peers_marks = layout.marks(&peer_starts);
                        let c_range = if is_f32 {
                            let f32s: Vec<f32> = sorted_f64.iter().map(|&v| v as f32).collect();
                            layout.store(0, &f32s)
                        } else {
                            layout.store(0, &sorted_f64)
                        };
                        let rows = Rows {
                            order: layout.order(),
                            partitions: &partitions,
                            peers: Some(&peers_marks),
                            times: None,
                            is_time_descending: None,
                            range: Some(RangeColumn {
                                cells: c_range,
                                ty,
                                is_desc,
                                is_nulls_first,
                            }),
                            failed: None,
                            is_output_staged: false,
                        };
                        for &frame in &frames {
                            for &tier in &tiers {
                                let (got_f, got_t) = eval_frames(&rows, frame, tier, &allocator);
                                for pos in 0..len {
                                    let (s, e) = layout.partition(pos);
                                    let (ef, et) =
                                        ref_range_f64(s, e, &sorted_f64, is_desc, pos, frame);
                                    if ef == et {
                                        assert_eq!(
                                            got_f[pos], got_t[pos],
                                            "float(f32={is_f32}) empty mismatch desc={is_desc} nf={is_nulls_first} {frame:?} tier={tier:?} pos={pos}"
                                        );
                                    } else {
                                        assert_eq!(
                                            (got_f[pos], got_t[pos]),
                                            (ef, et),
                                            "float(f32={is_f32}) mismatch desc={is_desc} nf={is_nulls_first} {frame:?} tier={tier:?} pos={pos}"
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    assert_eq!(state.tagged_used(), 0);
}

// ============================================================================
//  5. Locked FFI 120B `CallDesc` ABI, validation, and end-to-end operator execution
// ============================================================================

#[test]
fn tier2_operator_and_ffi_end_to_end() {
    assert_eq!(size_of::<CallDesc>(), 120);
    assert_eq!(align_of::<CallDesc>(), 8);
    assert_eq!(offset_of!(CallDesc, family), 0);
    assert_eq!(offset_of!(CallDesc, result), 4);
    assert_eq!(offset_of!(CallDesc, args), 8);
    assert_eq!(offset_of!(CallDesc, arg_count), 16);
    assert_eq!(offset_of!(CallDesc, params), 24);
    assert_eq!(offset_of!(CallDesc, param_count), 32);
    assert_eq!(offset_of!(CallDesc, lo), 40);
    assert_eq!(offset_of!(CallDesc, hi), 72);
    assert_eq!(offset_of!(CallDesc, frame_mode), 104);
    assert_eq!(offset_of!(CallDesc, lo_kind), 105);
    assert_eq!(offset_of!(CallDesc, hi_kind), 106);
    assert_eq!(offset_of!(CallDesc, exclusion), 107);
    assert_eq!(offset_of!(CallDesc, is_ignoring_nulls), 108);
    assert_eq!(offset_of!(CallDesc, order), 112);
    assert_eq!(offset_of!(CallDesc, position), 116);
    assert_eq!(size_of::<SpecDesc>(), 72);
    assert_eq!(size_of::<OrderDesc>(), 24);

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let alloc_ptr: *const QdbAllocator = &allocator;

    let kept = [
        KeptDesc { column: 0, ty: SqlType::INT.code(), is_output: 1 },
        KeptDesc {
            column: 1,
            ty: SqlType::DOUBLE.code(),
            is_output: 1,
        },
        KeptDesc {
            column: 2,
            ty: SqlType::VARCHAR.code(),
            is_output: 0,
        },
        KeptDesc { column: 3, ty: SqlType::FLOAT.code(), is_output: 0 },
    ];
    let key_int = [KeyDesc {
        column: 0,
        ty: SqlType::INT.code(),
        ..KeyDesc::default()
    }];
    let key_double = [KeyDesc {
        column: 1,
        ty: SqlType::DOUBLE.code(),
        ..KeyDesc::default()
    }];
    let key_two = [
        KeyDesc {
            column: 0,
            ty: SqlType::INT.code(),
            ..KeyDesc::default()
        },
        KeyDesc {
            column: 1,
            ty: SqlType::DOUBLE.code(),
            ..KeyDesc::default()
        },
    ];
    let key_varchar = [KeyDesc {
        column: 2,
        ty: SqlType::VARCHAR.code(),
        ..KeyDesc::default()
    }];
    let key_float = [KeyDesc {
        column: 3,
        ty: SqlType::FLOAT.code(),
        ..KeyDesc::default()
    }];
    let orders = [
        OrderDesc {
            keys: key_int.as_ptr(),
            key_count: 1,
            delivered_keys: 0,
            has_exact_peers: 1,
        },
        OrderDesc {
            keys: key_double.as_ptr(),
            key_count: 1,
            delivered_keys: 0,
            has_exact_peers: 1,
        },
        OrderDesc {
            keys: key_two.as_ptr(),
            key_count: 2,
            delivered_keys: 0,
            has_exact_peers: 1,
        },
        OrderDesc {
            keys: null(),
            key_count: 0,
            delivered_keys: 0,
            has_exact_peers: 0,
        },
        OrderDesc {
            keys: key_varchar.as_ptr(),
            key_count: 1,
            delivered_keys: 0,
            has_exact_peers: 1,
        },
        OrderDesc {
            keys: key_float.as_ptr(),
            key_count: 1,
            delivered_keys: 0,
            has_exact_peers: 1,
        },
    ];
    let arg1 = [1u32];
    let sum_fam = qdb_window_family(b"SUM".as_ptr(), 3) as i32;
    let base_call = CallDesc {
        family: sum_fam,
        result: SqlType::DOUBLE.code(),
        args: arg1.as_ptr(),
        arg_count: 1,
        params: null(),
        param_count: 0,
        lo: [0; 4],
        hi: [0; 4],
        frame_mode: 1,
        lo_kind: 0,
        hi_kind: 2,
        exclusion: 0,
        is_ignoring_nulls: 0,
        order: 0,
        position: 0,
    };

    let try_call = |call: CallDesc| -> i64 {
        let spec_desc = SpecDesc {
            keys: null(),
            key_count: 0,
            kept: kept.as_ptr(),
            kept_count: kept.len() as i64,
            orders: orders.as_ptr(),
            order_count: orders.len() as i64,
            calls: &call,
            call_count: 1,
            time: -1,
        };
        let handle = qdb_window_create_spec(&spec_desc, alloc_ptr);
        if handle != FAILED_CALL {
            qdb_window_destroy_spec(address(handle));
        }
        handle
    };

    // Invalid discriminants
    assert_eq!(
        try_call(CallDesc { frame_mode: 4, ..base_call }),
        FAILED_CALL
    );
    assert_eq!(try_call(CallDesc { lo_kind: 5, ..base_call }), FAILED_CALL);
    assert_eq!(try_call(CallDesc { hi_kind: 5, ..base_call }), FAILED_CALL);
    assert_eq!(
        try_call(CallDesc { exclusion: 4, ..base_call }),
        FAILED_CALL
    );
    // Non-zero offset on CURRENT ROW / UNBOUNDED
    assert_eq!(
        try_call(CallDesc { lo: [1, 0, 0, 0], lo_kind: 0, ..base_call }),
        FAILED_CALL
    );
    assert_eq!(
        try_call(CallDesc { hi: [1, 0, 0, 0], hi_kind: 2, ..base_call }),
        FAILED_CALL
    );
    // Upper non-zero words
    assert_eq!(
        try_call(CallDesc {
            frame_mode: 0,
            lo_kind: 1,
            lo: [5, 1, 0, 0],
            ..base_call
        }),
        FAILED_CALL
    );
    assert_eq!(
        try_call(CallDesc {
            frame_mode: 2,
            lo_kind: 1,
            lo: [5, 0, 1, 0],
            ..base_call
        }),
        FAILED_CALL
    );
    assert_eq!(
        try_call(CallDesc {
            frame_mode: 1,
            lo_kind: 1,
            lo: [5, 1, 0, 0],
            order: 0,
            ..base_call
        }),
        FAILED_CALL
    );
    // Invalid float offsets: NaN, -Inf, negative finite on BOTH DOUBLE (order 1) and FLOAT (order 5).
    for ord in [1, 5] {
        for bad_f in [f64::NAN, f64::NEG_INFINITY, -1.5f64] {
            assert_eq!(
                try_call(CallDesc {
                    frame_mode: 1,
                    lo_kind: 1,
                    lo: [bad_f.to_bits(), 0, 0, 0],
                    order: ord,
                    ..base_call
                }),
                FAILED_CALL
            );
        }
        // Upper unused words must be zero for both DOUBLE and FLOAT 64-bit f64 offsets.
        assert_eq!(
            try_call(CallDesc {
                frame_mode: 1,
                lo_kind: 1,
                lo: [1.0f64.to_bits(), 1, 0, 0],
                order: ord,
                ..base_call
            }),
            FAILED_CALL
        );
        // `-0.0` canonicalizes to `+0.0` (`CURRENT ROW`); `0.1`, `1e50`, `+Inf` all accepted!
        for ok_f in [-0.0f64, 0.1f64, 1e50f64, f64::INFINITY] {
            assert_ne!(
                try_call(CallDesc {
                    frame_mode: 1,
                    lo_kind: 1,
                    lo: [ok_f.to_bits(), 0, 0, 0],
                    order: ord,
                    ..base_call
                }),
                FAILED_CALL,
                "order {ord} offset {ok_f} should succeed: {}",
                failure_message()
            );
        }
    }
    // RANGE with value offset requires 1 numeric/temporal ORDER BY key
    assert_eq!(
        try_call(CallDesc {
            frame_mode: 1,
            lo_kind: 1,
            lo: [5, 0, 0, 0],
            order: 2,
            ..base_call
        }),
        FAILED_CALL
    );
    assert_eq!(
        try_call(CallDesc {
            frame_mode: 1,
            lo_kind: 1,
            lo: [5, 0, 0, 0],
            order: 3,
            ..base_call
        }),
        FAILED_CALL
    );
    assert_eq!(
        try_call(CallDesc {
            frame_mode: 1,
            lo_kind: 1,
            lo: [5, 0, 0, 0],
            order: 4,
            ..base_call
        }),
        FAILED_CALL
    );
    // Peer-only RANGE ACCEPTED on 0 keys, 2 keys, VARCHAR keys
    for valid_ord in [2, 3, 4] {
        assert_ne!(
            try_call(CallDesc {
                frame_mode: 1,
                lo_kind: 0,
                hi_kind: 2,
                order: valid_ord,
                ..base_call
            }),
            FAILED_CALL,
            "peer-only RANGE should succeed on order {valid_ord}: {}",
            failure_message()
        );
    }

    // End-to-end FFI execution with GROUPS + EXCLUDE TIES, Tier 2 RANGE on DOUBLE (DESC NULLS LAST)
    // with `-0.0`/`+0.0`/`NaN`/`+Inf`, and ROWS FOLLOWING + EXCLUDE CURRENT ROW!
    let mut rng = StdRng::seed_from_u64(0x52FF_0005);
    let n = 120usize;
    let part_keys: Vec<i32> = (0..n).map(|i| (i % 3) as i32).collect();
    let dbl_keys: Vec<f64> = (0..n)
        .map(|i| match i % 10 {
            0 => f64::NAN,
            1 => f64::INFINITY,
            2 => -0.0,
            3 => 0.0,
            k => (k as f64) * 2.0,
        })
        .collect();
    let payloads: Vec<f64> = (0..n).map(|i| (i + 1) as f64).collect();

    let rel_rows: Vec<Row> = (0..n)
        .map(|i| {
            vec![
                Some(part_keys[i].to_le_bytes().to_vec()),
                Some(dbl_keys[i].to_le_bytes().to_vec()),
                Some(payloads[i].to_le_bytes().to_vec()),
            ]
        })
        .collect();
    let relation = Relation::new(
        vec![SqlType::INT, SqlType::DOUBLE, SqlType::DOUBLE],
        rel_rows,
        1,
        &mut rng,
    );

    let pkey_desc = TypedColumn { column: 0, ty: SqlType::INT.code() };
    let kept_e2e = [
        KeptDesc { column: 0, ty: SqlType::INT.code(), is_output: 1 },
        KeptDesc {
            column: 1,
            ty: SqlType::DOUBLE.code(),
            is_output: 1,
        },
        KeptDesc {
            column: 2,
            ty: SqlType::DOUBLE.code(),
            is_output: 1,
        },
    ];
    let order_key_desc = KeyDesc {
        column: 1,
        ty: SqlType::DOUBLE.code(),
        flags: flags::DESC | flags::HAS_NULL_ORDER,
        symbol_count: 0,
    };
    let order_desc = OrderDesc {
        keys: &order_key_desc,
        key_count: 1,
        delivered_keys: 0,
        has_exact_peers: 1,
    };
    let payload_arg = [2u32];
    let e2e_calls = [
        CallDesc {
            family: sum_fam,
            result: SqlType::DOUBLE.code(),
            args: payload_arg.as_ptr(),
            arg_count: 1,
            params: null(),
            param_count: 0,
            lo: [1, 0, 0, 0],
            hi: [1, 0, 0, 0],
            frame_mode: 2,
            lo_kind: 1,
            hi_kind: 3,
            exclusion: 3,
            is_ignoring_nulls: 0,
            order: 0,
            position: 0,
        },
        CallDesc {
            family: sum_fam,
            result: SqlType::DOUBLE.code(),
            args: payload_arg.as_ptr(),
            arg_count: 1,
            params: null(),
            param_count: 0,
            lo: [2.5f64.to_bits(), 0, 0, 0],
            hi: [2.5f64.to_bits(), 0, 0, 0],
            frame_mode: 1,
            lo_kind: 1,
            hi_kind: 3,
            exclusion: 2,
            is_ignoring_nulls: 0,
            order: 0,
            position: 1,
        },
        CallDesc {
            family: qdb_window_family(b"FIRST_VALUE".as_ptr(), 11) as i32,
            result: SqlType::DOUBLE.code(),
            args: payload_arg.as_ptr(),
            arg_count: 1,
            params: null(),
            param_count: 0,
            lo: [1, 0, 0, 0],
            hi: [3, 0, 0, 0],
            frame_mode: 0,
            lo_kind: 3,
            hi_kind: 3,
            exclusion: 1,
            is_ignoring_nulls: 1,
            order: 0,
            position: 2,
        },
    ];
    let spec_desc = SpecDesc {
        keys: &pkey_desc,
        key_count: 1,
        kept: kept_e2e.as_ptr(),
        kept_count: 3,
        orders: &order_desc,
        order_count: 1,
        calls: e2e_calls.as_ptr(),
        call_count: 3,
        time: -1,
    };

    let spec = address(qdb_window_create_spec(&spec_desc, alloc_ptr));
    assert_eq!(qdb_window_is_stream(spec), 0);
    let execution = address(qdb_window_create(spec, alloc_ptr, n as i64, 0));
    let driver = address(qdb_window_create_driver(spec, alloc_ptr));
    let batch = relation.batch(&relation.rows, &mut rng);
    let input_desc = InputDesc {
        columns: batch.descs.as_ptr(),
        column_count: 3,
        rows: n as i64,
        first_token: 0,
        lasting: null(),
        owners: null(),
    };
    assert_eq!(qdb_window_push(execution, driver, &input_desc), NEEDS_INPUT);
    batch.end();
    assert_eq!(qdb_window_finish(execution, driver), 0);
    let syms = [0u64; 3];
    loop {
        let calls = qdb_window_next_round(execution, syms.as_ptr(), 3);
        assert_ne!(calls, FAILED_CALL, "{}", failure_message());
        if calls == 0 {
            break;
        }
        for c in 0..calls {
            assert_eq!(
                qdb_window_run(execution, driver, c),
                0,
                "{}",
                failure_message()
            );
        }
    }
    qdb_window_destroy_driver(driver);
    let outputs = [0u32, 1, 2, 3, 4, 5];
    let reader = address(qdb_window_create_reader(
        spec,
        alloc_ptr,
        outputs.as_ptr(),
        6,
    ));
    let output: *mut Held<RowBatch> = address(qdb_batch_create(alloc_ptr));
    let mut got_rows = vec![];
    for part in 0..qdb_window_parts(execution) {
        assert_eq!(qdb_window_reader_begin(reader, execution, part), 0);
        while qdb_window_reader_next(reader, execution, output) == HAS_OUTPUT {
            got_rows.extend(rows_of(output));
        }
        got_rows.extend(rows_of(output));
    }
    assert_eq!(got_rows.len(), n);

    let read_f64 = |c: &Cell| f64::from_le_bytes(c.as_deref().unwrap().try_into().unwrap());
    let mut got_by_payload = std::collections::HashMap::new();
    for r in &got_rows {
        let pay = read_f64(&r[2]) as i64;
        got_by_payload.insert(pay, (read_f64(&r[3]), read_f64(&r[4]), read_f64(&r[5])));
    }

    for pk in 0..3i32 {
        let mut idx: Vec<usize> = (0..n).filter(|&i| part_keys[i] == pk).collect();
        idx.sort_by(|&a, &b| {
            let (va, vb) = (dbl_keys[a], dbl_keys[b]);
            match (va.is_finite(), vb.is_finite()) {
                (false, false) => Ordering::Equal,
                (false, true) => Ordering::Greater,
                (true, false) => Ordering::Less,
                (true, true) => {
                    let ca = if va == 0.0 { 0.0 } else { va };
                    let cb = if vb == 0.0 { 0.0 } else { vb };
                    cb.total_cmp(&ca)
                }
            }
        });
        let pvals: Vec<f64> = idx.iter().map(|&i| dbl_keys[i]).collect();
        let ppay: Vec<f64> = idx.iter().map(|&i| payloads[i]).collect();
        let mut pstarts = vec![0usize];
        for j in 1..idx.len() {
            let (a, b) = (pvals[j - 1], pvals[j]);
            let same = (!a.is_finite() && !b.is_finite()) || a == b;
            if !same {
                pstarts.push(j);
            }
        }
        let f_groups = Frame::new(
            FrameMode::Groups,
            Bound::preceding(1),
            Bound::following(1),
            Exclusion::Ties,
        )
        .unwrap();
        let f_range = Frame::new(
            FrameMode::Range,
            Bound::preceding_offset(BoundOffset::f64(2.5)),
            Bound::following_offset(BoundOffset::f64(2.5)),
            Exclusion::Group,
        )
        .unwrap();

        for j in 0..idx.len() {
            let (got_g, got_r, got_fv) = got_by_payload[&(ppay[j] as i64)];

            let (gf, gt) = ref_groups_bounds(0, idx.len(), Some(&pstarts), j, f_groups);
            let sel_g =
                ref_apply_exclusion(0, idx.len(), Some(&pstarts), j, gf, gt, Exclusion::Ties);
            let exp_g = if sel_g.is_empty() {
                f64::NAN
            } else {
                sel_g.iter().map(|&k| ppay[k]).sum()
            };
            assert_f64_close(
                got_g,
                exp_g,
                1e-9,
                &format!("FFI GROUPS EXCLUDE TIES pk={pk} j={j}"),
            );

            let (rf, rt) = ref_range_f64(0, idx.len(), &pvals, true, j, f_range);
            let sel_r =
                ref_apply_exclusion(0, idx.len(), Some(&pstarts), j, rf, rt, Exclusion::Group);
            let exp_r = if sel_r.is_empty() {
                f64::NAN
            } else {
                sel_r.iter().map(|&k| ppay[k]).sum()
            };
            assert_f64_close(
                got_r,
                exp_r,
                1e-9,
                &format!("FFI RANGE EXCLUDE GROUP pk={pk} j={j}"),
            );

            let (lo_r, hi_r) = ref_rows_bounds(
                0,
                idx.len(),
                j,
                rows_f(Bound::following(1), Bound::following(3)),
            );
            if lo_r == hi_r {
                assert!(got_fv.is_nan(), "FFI ROWS FOLLOWING empty pk={pk} j={j}");
            } else {
                let (p_lo, p_hi) = ref_peer_bounds(0, idx.len(), Some(&pstarts), lo_r);
                assert!(
                    ppay[p_lo..p_hi].contains(&got_fv),
                    "FFI ROWS FOLLOWING pk={pk} j={j}: got {got_fv} not in peer group {:?}",
                    &ppay[p_lo..p_hi]
                );
            }
        }
    }

    qdb_batch_destroy(output);
    qdb_window_destroy_reader(reader);
    qdb_window_destroy(execution);
    qdb_window_destroy_spec(spec);

    // Check `WindowSpec::has_peers` and `is_stream` predicates directly.
    {
        let kept_s = [
            Kept { column: 0, ty: SqlType::INT, is_output: true },
            Kept { column: 1, ty: SqlType::DOUBLE, is_output: true },
        ];
        let k = [KeyDesc {
            column: 0,
            ty: SqlType::INT.code(),
            ..KeyDesc::default()
        }];
        let ord = [SpecOrder { keys: &k, delivered_keys: 1, has_exact_peers: true }];
        let calls_groups = [CallOver {
            family: Family::Sum,
            args: &[1],
            result: SqlType::DOUBLE,
            frame: groups_f(Bound::preceding(1), Bound::CURRENT_ROW),
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        }];
        let spec_g = WindowSpec::new(&[], &kept_s, &ord, &calls_groups, None, &allocator).unwrap();
        assert!(spec_g.has_peers(0));
        assert!(!spec_g.is_stream());
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

// ============================================================================
//  6. `NTH_VALUE(expr, n) IGNORE NULLS` (n >= 2) & `parallel_percentile` Guard
// ============================================================================

#[test]
fn tier1c_nth_value_ignore_nulls_and_percentile_guard() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(0x521C_0006);
    let tiers = all_tiers();

    // Partitions cover: single NULL, single non-NULL, all-NULL, sparse non-NULLs,
    // dense ties, and a multi-task partition (> 2 * TASK).
    let part_lens = [1, 1, 7, 19, 2 * TASK + 43];
    let len: usize = part_lens.iter().sum();

    // Sorted FLOAT keys per partition (widened to f64 for exact oracle) so we also
    // exercise RANGE with 64-bit `0.1f64` and `1e50f64` offsets alongside ROWS and GROUPS.
    let mut float_keys = Vec::with_capacity(len);
    let mut peer_starts = Vec::new();
    let mut off = 0usize;
    for (p_idx, &plen) in part_lens.iter().enumerate() {
        let mut pvals = Vec::with_capacity(plen);
        for i in 0..plen {
            let v: f32 = match (p_idx, i % 11) {
                (0, _) => f32::NAN,
                (1, _) => 1.0f32,
                (2, _) => f32::NAN,
                (_, 0) => f32::NAN,
                (_, 1 | 2) => 1.0f32,
                (_, 3 | 4) => 1.1f32,
                (_, k) => ((i / 3) as f32) * 0.5 + (k as f32) * 0.25,
            };
            pvals.push(v);
        }
        let mut nulls: Vec<f32> = pvals.iter().copied().filter(|v| !v.is_finite()).collect();
        let mut fins: Vec<f32> = pvals.iter().copied().filter(|v| v.is_finite()).collect();
        fins.sort_by(|a, b| a.total_cmp(b));
        let mut sorted = Vec::with_capacity(plen);
        sorted.append(&mut nulls);
        sorted.append(&mut fins);
        if plen > 0 {
            peer_starts.push(off);
            for i in 1..plen {
                let (a, b) = (sorted[i - 1], sorted[i]);
                let same = (!a.is_finite() && !b.is_finite()) || a == b;
                if !same {
                    peer_starts.push(off + i);
                }
            }
        }
        float_keys.extend(sorted);
        off += plen;
    }
    let f64_keys: Vec<f64> = float_keys.iter().map(|&v| v as f64).collect();

    // Values with heavy NULL density (including all-NULL partition #2 and single NULL #0).
    let mut vals_i64 = Vec::with_capacity(len);
    let mut vals_f64 = Vec::with_capacity(len);
    let mut vals_f32 = Vec::with_capacity(len);
    let mut vals_dec64 = Vec::with_capacity(len);
    for pos in 0..len {
        let in_all_null = pos == 0 || (2..9).contains(&pos);
        let is_null = in_all_null || pos % 3 == 0 || pos % 7 == 1;
        if is_null {
            vals_i64.push(i64::MIN);
            vals_f64.push(f64::NAN);
            vals_f32.push(f32::NAN);
            vals_dec64.push(i64::MIN);
        } else {
            let v = (pos as i64) * 17 - 1_000;
            vals_i64.push(v);
            vals_f64.push(v as f64 + 0.25);
            vals_f32.push(v as f32 + 0.5);
            vals_dec64.push(v);
        }
    }

    let base_frames = [
        Frame::WHOLE,
        Frame::RUNNING,
        rows_f(Bound::preceding(4), Bound::following(4)),
        rows_f(Bound::following(1), Bound::following(6)),
        rows_f(Bound::following(2), Bound::UNBOUNDED_FOLLOWING),
        rows_f(Bound::preceding(6), Bound::preceding(2)),
        // Statically inverted empty ROWS frame.
        rows_f(Bound::preceding(1), Bound::preceding(5)),
        groups_f(Bound::UNBOUNDED_PRECEDING, Bound::CURRENT_ROW),
        groups_f(Bound::preceding(2), Bound::following(2)),
        groups_f(Bound::following(1), Bound::following(3)),
        range_f(Bound::UNBOUNDED_PRECEDING, Bound::CURRENT_ROW),
        range_f(
            Bound::CURRENT_ROW,
            Bound::following_offset(BoundOffset::f64(0.1)),
        ),
        range_f(
            Bound::preceding_offset(BoundOffset::f64(2.5)),
            Bound::following_offset(BoundOffset::f64(2.5)),
        ),
        range_f(
            Bound::preceding_offset(BoundOffset::f64(1e50)),
            Bound::following_offset(BoundOffset::f64(1e50)),
        ),
    ];

    for &kind in &KINDS {
        let mut layout = Layout::new(kind, &part_lens, &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let peers_marks = layout.marks(&peer_starts);
        let c_key = layout.store(0, &float_keys);
        let c_i64 = layout.store(1, &vals_i64);
        let c_f64 = layout.store(2, &vals_f64);
        let c_f32 = layout.store(3, &vals_f32);
        let rows = Rows {
            order: layout.order(),
            partitions: &partitions,
            peers: Some(&peers_marks),
            times: None,
            is_time_descending: None,
            range: Some(RangeColumn {
                cells: c_key,
                ty: SqlType::FLOAT,
                is_desc: false,
                is_nulls_first: true,
            }),
            failed: None,
            is_output_staged: false,
        };

        for &base in &base_frames {
            for &excl in &[
                Exclusion::NoOthers,
                Exclusion::CurrentRow,
                Exclusion::Group,
                Exclusion::Ties,
            ] {
                let frame = Frame::new(base.mode, base.lo, base.hi, excl).unwrap();
                let selected_all: Vec<Vec<usize>> = (0..len)
                    .map(|pos| {
                        let (s, e) = layout.partition(pos);
                        let (f, t) = match frame.mode {
                            FrameMode::Rows => ref_rows_bounds(s, e, pos, frame),
                            FrameMode::Groups => {
                                ref_groups_bounds(s, e, Some(&peer_starts), pos, frame)
                            }
                            FrameMode::Range => ref_range_f64(s, e, &f64_keys, false, pos, frame),
                            FrameMode::LegacyTimeRange => unreachable!(),
                        };
                        ref_apply_exclusion(s, e, Some(&peer_starts), pos, f, t, excl)
                    })
                    .collect();

                for &k in &[0usize, 1, 2, 4, 99, usize::MAX - 1] {
                    let tier = tiers[k.wrapping_add(excl as usize) % tiers.len()];
                    let out_cells = layout.cells::<i64>(4);
                    // SAFETY: layout holds columns 1 and 4.
                    let mut func = unsafe {
                        Values::new(
                            Pick::Nth(k, frame),
                            true,
                            Missing::Null,
                            SqlType::LONG,
                            c_i64,
                            out_cells,
                            &rows,
                            tier,
                            &allocator,
                        )
                    }
                    .unwrap();
                    run(&mut func, &rows, &mut rng);
                    let got = layout.load::<i64>(4);
                    for (pos, sel) in selected_all.iter().enumerate() {
                        let expected = sel
                            .iter()
                            .map(|&r| vals_i64[r])
                            .filter(|&v| v != i64::MIN)
                            .nth(k)
                            .unwrap_or(i64::MIN);
                        assert_eq!(
                            got[pos], expected,
                            "NTH_VALUE(LONG, {}) IGNORE NULLS {frame:?} kind={kind:?} tier={tier:?} pos={pos}",
                            k.saturating_add(1)
                        );
                    }
                }
            }
        }

        // Verify `create()` for `Family::NthValue` IGNORE NULLS on DOUBLE, FLOAT, DECIMAL64
        // and verify `n = 0` / `n = -1` are rejected cleanly.
        let frame_ex = Frame::new(
            FrameMode::Groups,
            Bound::preceding(1),
            Bound::following(1),
            Exclusion::Ties,
        )
        .unwrap();
        let selected_ex: Vec<Vec<usize>> = (0..len)
            .map(|pos| {
                let (s, e) = layout.partition(pos);
                let (f, t) = ref_groups_bounds(s, e, Some(&peer_starts), pos, frame_ex);
                ref_apply_exclusion(s, e, Some(&peer_starts), pos, f, t, Exclusion::Ties)
            })
            .collect();

        // DOUBLE via `create()` with n = 2 and n = 100
        for &n in &[2i64, 100] {
            let call = Call {
                family: Family::NthValue,
                args: &[SqlType::DOUBLE],
                result: SqlType::DOUBLE,
                frame: frame_ex,
                is_partitioned: true,
                is_ignoring_nulls: true,
                params: &[n],
                position: 0,
            };
            // SAFETY: layout holds columns 2 and 4.
            let mut func = unsafe {
                create(
                    call,
                    &[c_f64],
                    layout.cells::<f64>(4),
                    &rows,
                    Tier::detect(),
                    &allocator,
                )
            }
            .unwrap();
            run(func.as_mut(), &rows, &mut rng);
            let got = layout.load::<f64>(4);
            for (pos, sel) in selected_ex.iter().enumerate() {
                let expected = sel
                    .iter()
                    .map(|&r| vals_f64[r])
                    .filter(|v| !v.is_nan())
                    .nth((n - 1) as usize)
                    .unwrap_or(f64::NAN);
                assert_f64_close(
                    got[pos],
                    expected,
                    0.0,
                    &format!("create NTH_VALUE(DOUBLE, {n}) IGNORE NULLS pos={pos}"),
                );
            }
        }

        // FLOAT via `create()` with n = 2 (exercises newly added `tag::FLOAT` in `Values::mark`)
        {
            let call = Call {
                family: Family::NthValue,
                args: &[SqlType::FLOAT],
                result: SqlType::FLOAT,
                frame: frame_ex,
                is_partitioned: true,
                is_ignoring_nulls: true,
                params: &[2],
                position: 0,
            };
            // SAFETY: layout holds columns 3 and 4.
            let mut func = unsafe {
                create(
                    call,
                    &[c_f32],
                    layout.cells::<f32>(4),
                    &rows,
                    Tier::detect(),
                    &allocator,
                )
            }
            .unwrap();
            run(func.as_mut(), &rows, &mut rng);
            let got = layout.load::<f32>(4);
            for (pos, sel) in selected_ex.iter().enumerate() {
                let expected = sel
                    .iter()
                    .map(|&r| vals_f32[r])
                    .filter(|v| !v.is_nan())
                    .nth(1)
                    .unwrap_or(f32::NAN);
                if expected.is_nan() {
                    assert!(got[pos].is_nan(), "FLOAT NTH_VALUE pos={pos}");
                } else {
                    assert_eq!(got[pos], expected, "FLOAT NTH_VALUE pos={pos}");
                }
            }
        }

        // DECIMAL64 via `create()` with n = 3
        {
            let dec64 = SqlType::decimal(18, 2);
            let call = Call {
                family: Family::NthValue,
                args: &[dec64],
                result: dec64,
                frame: frame_ex,
                is_partitioned: true,
                is_ignoring_nulls: true,
                params: &[3],
                position: 0,
            };
            // SAFETY: layout holds columns 1 and 4 (`vals_i64` == `vals_dec64`).
            let mut func = unsafe {
                create(
                    call,
                    &[c_i64],
                    layout.cells::<i64>(4),
                    &rows,
                    Tier::detect(),
                    &allocator,
                )
            }
            .unwrap();
            run(func.as_mut(), &rows, &mut rng);
            let got = layout.load::<i64>(4);
            for (pos, sel) in selected_ex.iter().enumerate() {
                let expected = sel
                    .iter()
                    .map(|&r| vals_dec64[r])
                    .filter(|&v| v != i64::MIN)
                    .nth(2)
                    .unwrap_or(i64::MIN);
                assert_eq!(got[pos], expected, "DECIMAL64 NTH_VALUE pos={pos}");
            }
        }

        // Reject `n <= 0` for `NTH_VALUE` IGNORE NULLS.
        for &bad_n in &[0i64, -1, i64::MIN] {
            let call = Call {
                family: Family::NthValue,
                args: &[SqlType::LONG],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_partitioned: true,
                is_ignoring_nulls: true,
                params: &[bad_n],
                position: 0,
            };
            // SAFETY: layout holds columns 1 and 4.
            let res = unsafe {
                create(
                    call,
                    &[c_i64],
                    layout.cells::<i64>(4),
                    &rows,
                    Tier::detect(),
                    &allocator,
                )
            };
            assert!(
                res.is_err(),
                "NTH_VALUE(LONG, {bad_n}) IGNORE NULLS must fail"
            );
        }

        // HIGH #3 defense-in-depth: `parallel_percentile` MUST reject every non-whole frame
        // and accept `Frame::WHOLE` (unexcluded).
        if kind == Kind::Same {
            let half = 0.5f64.to_bits() as i64;
            let single_params = [0i64, 0, half];
            let multi_params = [0i64, 1, half, half];
            let bad_frames = [
                Frame::RUNNING,
                Frame::new(
                    FrameMode::Rows,
                    Bound::UNBOUNDED_PRECEDING,
                    Bound::UNBOUNDED_FOLLOWING,
                    Exclusion::CurrentRow,
                )
                .unwrap(),
                Frame::new(
                    FrameMode::Rows,
                    Bound::UNBOUNDED_PRECEDING,
                    Bound::UNBOUNDED_FOLLOWING,
                    Exclusion::Group,
                )
                .unwrap(),
                Frame::new(
                    FrameMode::Rows,
                    Bound::UNBOUNDED_PRECEDING,
                    Bound::UNBOUNDED_FOLLOWING,
                    Exclusion::Ties,
                )
                .unwrap(),
                rows_f(Bound::preceding(2), Bound::following(2)),
                groups_f(Bound::preceding(1), Bound::following(1)),
                range_f(
                    Bound::preceding_offset(BoundOffset::f64(1.0)),
                    Bound::following_offset(BoundOffset::f64(1.0)),
                ),
            ];
            let cases: &[(
                Family,
                SqlType,
                SqlType,
                &[i64],
                crate::kernel::window::memory::Cells,
            )] = &[
                (
                    Family::PercentileCont,
                    SqlType::DOUBLE,
                    SqlType::DOUBLE,
                    &single_params,
                    c_f64,
                ),
                (
                    Family::MultiPercentileCont,
                    SqlType::DOUBLE,
                    SqlType::double_array(1),
                    &multi_params,
                    c_f64,
                ),
                (
                    Family::PercentileDisc,
                    SqlType::DOUBLE,
                    SqlType::DOUBLE,
                    &single_params,
                    c_f64,
                ),
                (
                    Family::PercentileDisc,
                    SqlType::LONG,
                    SqlType::LONG,
                    &single_params,
                    c_i64,
                ),
                (
                    Family::MultiPercentileDisc,
                    SqlType::DOUBLE,
                    SqlType::double_array(1),
                    &multi_params,
                    c_f64,
                ),
            ];
            for &(family, arg_ty, res_ty, params, arg_cells) in cases {
                for &bad_frame in &bad_frames {
                    let call = Call {
                        family,
                        args: &[arg_ty],
                        result: res_ty,
                        frame: bad_frame,
                        is_partitioned: true,
                        is_ignoring_nulls: false,
                        params,
                        position: 0,
                    };
                    // SAFETY: layout holds column 4 with enough room for scalar/view cells.
                    let res = unsafe {
                        create(
                            call,
                            &[arg_cells],
                            layout.cells::<i64>(4),
                            &rows,
                            Tier::detect(),
                            &allocator,
                        )
                    };
                    let err = res
                        .err()
                        .unwrap_or_else(|| panic!("{family:?} must reject {bad_frame:?}"));
                    assert!(
                        err.to_string().contains(
                            "percentile window functions only support whole partition frames"
                        ),
                        "{family:?} {bad_frame:?} unexpected error: {err}"
                    );
                }
                // Whole unexcluded frame must still succeed.
                if res_ty != SqlType::double_array(1) {
                    let ok_call = Call {
                        family,
                        args: &[arg_ty],
                        result: res_ty,
                        frame: Frame::WHOLE,
                        is_partitioned: true,
                        is_ignoring_nulls: false,
                        params,
                        position: 0,
                    };
                    // SAFETY: layout holds scalar output cells in column 4.
                    let ok_res = unsafe {
                        create(
                            ok_call,
                            &[arg_cells],
                            layout.cells::<i64>(4),
                            &rows,
                            Tier::detect(),
                            &allocator,
                        )
                    };
                    assert!(
                        ok_res.is_ok(),
                        "{family:?} on Frame::WHOLE should succeed: {:?}",
                        ok_res.err()
                    );
                }
            }
        }
    }

    assert_eq!(state.tagged_used(), 0);
}

// ============================================================================
//  7. Medium #10: Deterministic OOM, Mid-Execution Cancellation, & 5,200-Row Scale
// ============================================================================

#[test]
fn medium10_oom_cancellation_and_large_scale() {
    // ------------------------------------------------------------------------
    // Part A: Deterministic `QdbAllocator` OOM exhaustion across every new
    //         structure (`GroupsEdges`, `PeerCache`, `ArgCache`, `SqlRange`,
    //         `HoleState`, `Slide`, `Values`, and full FFI operator).
    // ------------------------------------------------------------------------
    {
        let base_state = TestAllocatorState::new();
        let base_alloc = base_state.allocator();
        let mut rng = StdRng::seed_from_u64(0x5210_000A);
        let part_lens = [37, 2 * TASK + 19];
        let len: usize = part_lens.iter().sum();

        let mut peer_starts = Vec::new();
        let mut vals_i32 = Vec::with_capacity(len);
        let mut vals_f32 = Vec::with_capacity(len);
        let mut vals_f64 = Vec::with_capacity(len);
        let mut vals_d128 = Vec::with_capacity(len);
        let mut vals_d256 = Vec::with_capacity(len);
        let mut off = 0usize;
        for &plen in &part_lens {
            peer_starts.push(off);
            for i in 0..plen {
                let g = (i / 3) as i64;
                if i > 0 && g != ((i - 1) / 3) as i64 {
                    peer_starts.push(off + i);
                }
                vals_i32.push((g * 10) as i32);
                vals_f32.push((g as f32) * 1.5);
                vals_f64.push((g as f64) * 1.5 + 0.5);
                let huge128 = (1i128 << 100) + (g as i128) * 100;
                vals_d128.push(enc_dec128(huge128));
                let huge256 = WideInt::from_i256(I256 { hi: 1i128 << 72, lo: 0 })
                    .add(WideInt::from_i128((g as i128) * 100));
                vals_d256.push(enc_dec256(huge256.to_i256()));
            }
            off += plen;
        }
        let mut layout = Layout::new(Kind::Narrow, &part_lens, &mut rng, base_alloc.clone());
        let partitions = layout.marks(&layout.starts);
        let peers_marks = layout.marks(&peer_starts);
        let c_i32 = layout.store(0, &vals_i32);
        let c_f32 = layout.store(1, &vals_f32);
        let c_f64 = layout.store(2, &vals_f64);
        let c_d128 = layout.store(3, &vals_d128);
        let mut layout256 = Layout::new(Kind::Narrow, &part_lens, &mut rng, base_alloc.clone());
        let c_d256 = layout256.store(0, &vals_d256);
        let parts256 = layout256.marks(&layout256.starts);
        let peers256 = layout256.marks(&peer_starts);

        // Helper that runs `op` under progressively increasing tracker limits until it succeeds,
        // verifying that at least one OOM occurred, every error is `OutOfMemory`, and zero bytes
        // leak after every failed or succeeded attempt.
        type OomOp<'a> =
            Box<dyn FnMut(&QdbAllocator) -> crate::kernel::error::KernelResult<()> + 'a>;
        let exhaust_oom = |label: &str, mut op: OomOp<'_>| {
            let tas = TestAllocatorState::new().with_memory_tracker();
            let alloc = tas.allocator();
            let mut hit_oom = false;
            let mut succeeded = false;
            let mut limit = 1usize;
            while limit <= 1 << 22 {
                tas.set_tracker_limit(limit);
                let res = op(&alloc);
                tas.set_tracker_limit(0);
                assert_eq!(
                    tas.tagged_used(),
                    0,
                    "OOM leak in {label} at limit={limit}: tagged_used={}",
                    tas.tagged_used()
                );
                assert_eq!(
                    tas.rss_mem_used(),
                    0,
                    "OOM RSS leak in {label} at limit={limit}: rss={}",
                    tas.rss_mem_used()
                );
                match res {
                    Ok(()) => {
                        succeeded = true;
                        break;
                    }
                    Err(e) => {
                        assert!(
                            e.is_out_of_memory(),
                            "non-OOM error in {label} at limit={limit}: {e}"
                        );
                        hit_oom = true;
                    }
                }
                limit = if limit == 1 {
                    64
                } else if limit < 512 {
                    limit + 64
                } else if limit < 8192 {
                    limit + 512
                } else {
                    limit * 2
                };
            }
            assert!(hit_oom, "expected OOM to trigger in {label}");
            assert!(
                succeeded,
                "expected {label} to succeed with sufficient memory"
            );
        };

        let rows_f32 = Rows {
            order: layout.order(),
            partitions: &partitions,
            peers: Some(&peers_marks),
            times: None,
            is_time_descending: None,
            range: Some(RangeColumn {
                cells: c_f32,
                ty: SqlType::FLOAT,
                is_desc: false,
                is_nulls_first: true,
            }),
            failed: None,
            is_output_staged: false,
        };
        let rows_i32 = Rows {
            range: Some(RangeColumn {
                cells: c_i32,
                ty: SqlType::INT,
                is_desc: false,
                is_nulls_first: true,
            }),
            ..rows_f32
        };
        let rows_f64 = Rows {
            range: Some(RangeColumn {
                cells: c_f64,
                ty: SqlType::DOUBLE,
                is_desc: false,
                is_nulls_first: true,
            }),
            ..rows_f32
        };
        let rows_d128 = Rows {
            range: Some(RangeColumn {
                cells: c_d128,
                ty: SqlType::decimal(38, 0),
                is_desc: false,
                is_nulls_first: true,
            }),
            ..rows_f32
        };
        let rows_d256 = Rows {
            order: layout256.order(),
            partitions: &parts256,
            peers: Some(&peers256),
            times: None,
            is_time_descending: None,
            range: Some(RangeColumn {
                cells: c_d256,
                ty: SqlType::decimal(76, 0),
                is_desc: false,
                is_nulls_first: true,
            }),
            failed: None,
            is_output_staged: false,
        };

        // 1) `GroupsEdges` + `PeerCache`
        exhaust_oom(
            "GroupsEdges+PeerCache",
            Box::new(|alloc| {
                let mut frames = Frames::new(&rows_f64, Tier::detect(), alloc);
                let f = Frame::new(
                    FrameMode::Groups,
                    Bound::preceding(2),
                    Bound::following(2),
                    Exclusion::Group,
                )
                .unwrap();
                for task in 0..tasks_of(len) {
                    for piece in pieces(task_positions(task, len)) {
                        // SAFETY: `piece` lies in `rows_f64` and `rows_f64` holds valid columns.
                        let _ = unsafe { frames.of_full(Some(f), true, &piece) }?;
                    }
                }
                Ok(())
            }),
        );

        // 2) `SqlRangeEdges` across INT, FLOAT (f64 widened), DOUBLE, wide DECIMAL128, wide DECIMAL256
        for (name, r, f) in [
            (
                "SqlRange(INT)",
                rows_i32,
                range_f(Bound::preceding(20), Bound::following(20)),
            ),
            (
                "SqlRange(FLOAT)",
                rows_f32,
                range_f(
                    Bound::preceding_offset(BoundOffset::f64(0.1)),
                    Bound::following_offset(BoundOffset::f64(1e50)),
                ),
            ),
            (
                "SqlRange(DOUBLE)",
                rows_f64,
                range_f(
                    Bound::preceding_offset(BoundOffset::f64(3.0)),
                    Bound::following_offset(BoundOffset::f64(3.0)),
                ),
            ),
            (
                "SqlRange(DECIMAL128)",
                rows_d128,
                range_f(Bound::preceding(200), Bound::following(200)),
            ),
            (
                "SqlRange(DECIMAL256)",
                rows_d256,
                range_f(Bound::preceding(200), Bound::following(200)),
            ),
        ] {
            exhaust_oom(
                name,
                Box::new(move |alloc| {
                    let mut frames = Frames::new(&r, Tier::detect(), alloc);
                    for task in 0..tasks_of(len) {
                        for piece in pieces(task_positions(task, len)) {
                            // SAFETY: `piece` lies in `r` and `r.range` holds valid range cells.
                            let _ = unsafe { frames.of(f, &piece) }?;
                        }
                    }
                    Ok(())
                }),
            );
        }

        // 3) `Aggregate` (`SlidingUndoExcluded` Count, `SlidingExcluded` VarPop + `ArgCache`,
        //    `Excluding` on WHOLE, `Slide` + `Tree` on wide ROWS)
        let out_f64 = layout.cells::<f64>(4);
        let out_i64 = layout.cells::<i64>(4);
        let agg_cases: &[(
            &str,
            Family,
            SqlType,
            SqlType,
            Frame,
            crate::kernel::window::memory::Cells,
            crate::kernel::window::memory::Cells,
        )] = &[
            (
                "SlidingUndoExcluded(Count)",
                Family::Count,
                SqlType::DOUBLE,
                SqlType::LONG,
                Frame::new(
                    FrameMode::Groups,
                    Bound::preceding(2),
                    Bound::following(2),
                    Exclusion::Ties,
                )
                .unwrap(),
                c_f64,
                out_i64,
            ),
            (
                "SlidingExcluded(VarPop)+ArgCache",
                Family::VarPop,
                SqlType::DOUBLE,
                SqlType::DOUBLE,
                Frame::new(
                    FrameMode::Range,
                    Bound::preceding_offset(BoundOffset::f64(3.0)),
                    Bound::following_offset(BoundOffset::f64(3.0)),
                    Exclusion::Group,
                )
                .unwrap(),
                c_f64,
                out_f64,
            ),
            (
                "Excluding(WHOLE,Ties)",
                Family::Sum,
                SqlType::DOUBLE,
                SqlType::DOUBLE,
                Frame::new(
                    FrameMode::Rows,
                    Bound::UNBOUNDED_PRECEDING,
                    Bound::UNBOUNDED_FOLLOWING,
                    Exclusion::Ties,
                )
                .unwrap(),
                c_f64,
                out_f64,
            ),
            (
                "Slide+Tree(ROWS -10..10)",
                Family::Min,
                SqlType::DOUBLE,
                SqlType::DOUBLE,
                rows_f(Bound::preceding(10), Bound::following(10)),
                c_f64,
                out_f64,
            ),
        ];
        for &(label, family, arg_ty, res_ty, frame, arg_cells, res_cells) in agg_cases {
            exhaust_oom(
                label,
                Box::new(move |alloc| {
                    let call = Call {
                        family,
                        args: &[arg_ty],
                        result: res_ty,
                        frame,
                        is_partitioned: true,
                        is_ignoring_nulls: false,
                        params: &[],
                        position: 0,
                    };
                    // SAFETY: layout holds column 2 and column 4.
                    let mut func = unsafe {
                        create(
                            call,
                            &[arg_cells],
                            res_cells,
                            &rows_f64,
                            Tier::detect(),
                            alloc,
                        )
                    }?;
                    if func.is_prepared() {
                        for t in 0..tasks_of(len) {
                            func.prepare(&rows_f64, t)?;
                        }
                    }
                    func.link(&rows_f64)?;
                    for t in 0..tasks_of(len) {
                        evaluate(
                            [func.as_ref()].into_iter(),
                            &rows_f64,
                            t,
                            Tier::detect(),
                            alloc,
                        )?;
                    }
                    Ok(())
                }),
            );
        }

        // 4) `Values` (`NTH_VALUE(v, 2) IGNORE NULLS` with `EXCLUDE TIES` -> `Marks` + `PeerCache` + `ArgCache`)
        exhaust_oom(
            "Values(NthValue(2) IGNORE NULLS EXCLUDE TIES)",
            Box::new(|alloc| {
                let frame = Frame::new(
                    FrameMode::Groups,
                    Bound::preceding(2),
                    Bound::following(2),
                    Exclusion::Ties,
                )
                .unwrap();
                // SAFETY: layout holds column 2 and column 4.
                let mut func = unsafe {
                    Values::new(
                        Pick::Nth(1, frame),
                        true,
                        Missing::Null,
                        SqlType::DOUBLE,
                        c_f64,
                        out_f64,
                        &rows_f64,
                        Tier::detect(),
                        alloc,
                    )
                }?;
                for t in 0..tasks_of(len) {
                    func.prepare(&rows_f64, t)?;
                }
                func.link(&rows_f64)?;
                for t in 0..tasks_of(len) {
                    evaluate(
                        [&func as &dyn Function].into_iter(),
                        &rows_f64,
                        t,
                        Tier::detect(),
                        alloc,
                    )?;
                }
                Ok(())
            }),
        );

        // 5) Full FFI `Window` OOM across GROUPS + FLOAT RANGE + NTH_VALUE IGNORE NULLS
        {
            let mut rng_ffi = StdRng::seed_from_u64(0x5210_00F1);
            let n = 140usize;
            let rel_rows: Vec<Row> = (0..n)
                .map(|i| {
                    let pk = (i % 2) as i32;
                    let fk = ((i / 3) as f32) * 0.5;
                    let pay = if i % 4 == 0 { f64::NAN } else { (i + 1) as f64 };
                    vec![
                        Some(pk.to_le_bytes().to_vec()),
                        Some(fk.to_le_bytes().to_vec()),
                        Some(pay.to_le_bytes().to_vec()),
                    ]
                })
                .collect();
            let relation = Relation::new(
                vec![SqlType::INT, SqlType::FLOAT, SqlType::DOUBLE],
                rel_rows,
                1,
                &mut rng_ffi,
            );
            let pkey_desc = TypedColumn { column: 0, ty: SqlType::INT.code() };
            let kept = [
                KeptDesc { column: 0, ty: SqlType::INT.code(), is_output: 1 },
                KeptDesc { column: 1, ty: SqlType::FLOAT.code(), is_output: 1 },
                KeptDesc {
                    column: 2,
                    ty: SqlType::DOUBLE.code(),
                    is_output: 1,
                },
            ];
            let order_key = KeyDesc {
                column: 1,
                ty: SqlType::FLOAT.code(),
                ..KeyDesc::default()
            };
            let order_desc = OrderDesc {
                keys: &order_key,
                key_count: 1,
                delivered_keys: 0,
                has_exact_peers: 1,
            };
            let pay_arg = [2u32];
            let nth_param = [2i64];
            let calls = [
                CallDesc {
                    family: qdb_window_family(b"SUM".as_ptr(), 3) as i32,
                    result: SqlType::DOUBLE.code(),
                    args: pay_arg.as_ptr(),
                    arg_count: 1,
                    params: null(),
                    param_count: 0,
                    lo: [0.1f64.to_bits(), 0, 0, 0],
                    hi: [1.5f64.to_bits(), 0, 0, 0],
                    frame_mode: 1,
                    lo_kind: 1,
                    hi_kind: 3,
                    exclusion: 2,
                    is_ignoring_nulls: 0,
                    order: 0,
                    position: 0,
                },
                CallDesc {
                    family: qdb_window_family(b"NTH_VALUE".as_ptr(), 9) as i32,
                    result: SqlType::DOUBLE.code(),
                    args: pay_arg.as_ptr(),
                    arg_count: 1,
                    params: nth_param.as_ptr(),
                    param_count: 1,
                    lo: [1, 0, 0, 0],
                    hi: [2, 0, 0, 0],
                    frame_mode: 2,
                    lo_kind: 1,
                    hi_kind: 3,
                    exclusion: 3,
                    is_ignoring_nulls: 1,
                    order: 0,
                    position: 1,
                },
            ];
            let spec_desc = SpecDesc {
                keys: &pkey_desc,
                key_count: 1,
                kept: kept.as_ptr(),
                kept_count: 3,
                orders: &order_desc,
                order_count: 1,
                calls: calls.as_ptr(),
                call_count: 2,
                time: -1,
            };

            let tas = TestAllocatorState::new().with_memory_tracker();
            let alloc = tas.allocator();
            let alloc_ptr: *const QdbAllocator = &alloc;
            let mut hit_ffi_oom = false;
            let mut ffi_succeeded = false;
            let mut limit = 256usize;
            while limit <= 1 << 23 {
                tas.set_tracker_limit(limit);
                let mut ok = true;
                let spec_h = qdb_window_create_spec(&spec_desc, alloc_ptr);
                if spec_h == FAILED_CALL {
                    ok = false;
                } else {
                    let spec = address(spec_h);
                    let exec_h = qdb_window_create(spec, alloc_ptr, n as i64, 0);
                    if exec_h == FAILED_CALL {
                        ok = false;
                    } else {
                        let execution = address(exec_h);
                        let drv_h = qdb_window_create_driver(spec, alloc_ptr);
                        if drv_h == FAILED_CALL {
                            ok = false;
                        } else {
                            let driver = address(drv_h);
                            let batch = relation.batch(&relation.rows, &mut rng_ffi);
                            let input_desc = InputDesc {
                                columns: batch.descs.as_ptr(),
                                column_count: 3,
                                rows: n as i64,
                                first_token: 0,
                                lasting: null(),
                                owners: null(),
                            };
                            let pushed = qdb_window_push(execution, driver, &input_desc);
                            batch.end();
                            if pushed == FAILED_CALL
                                || qdb_window_finish(execution, driver) == FAILED_CALL
                            {
                                ok = false;
                            } else {
                                let syms = [0u64; 3];
                                loop {
                                    let rc = qdb_window_next_round(execution, syms.as_ptr(), 3);
                                    if rc == FAILED_CALL {
                                        ok = false;
                                        break;
                                    }
                                    if rc == 0 {
                                        break;
                                    }
                                    for c in 0..rc {
                                        if qdb_window_run(execution, driver, c) == FAILED_CALL {
                                            ok = false;
                                            break;
                                        }
                                    }
                                    if !ok {
                                        break;
                                    }
                                }
                            }
                            qdb_window_destroy_driver(driver);
                        }
                        qdb_window_destroy(execution);
                    }
                    qdb_window_destroy_spec(spec);
                }
                tas.set_tracker_limit(0);
                assert_eq!(
                    tas.rss_mem_used(),
                    0,
                    "FFI OOM RSS leak at limit={limit}: {}",
                    tas.rss_mem_used()
                );
                if ok {
                    ffi_succeeded = true;
                    break;
                } else {
                    hit_ffi_oom = true;
                }
                limit = if limit < 8192 {
                    limit + 1024
                } else {
                    limit * 2
                };
            }
            assert!(hit_ffi_oom, "expected FFI OOM to trigger");
            assert!(
                ffi_succeeded,
                "expected FFI execution to succeed with enough memory"
            );
        }

        drop(peers256);
        drop(parts256);
        drop(layout256);
        drop(peers_marks);
        drop(partitions);
        drop(layout);
        assert_eq!(base_state.tagged_used(), 0);
    }

    // ------------------------------------------------------------------------
    // Part B: Mid-execution cancellation across multi-piece GROUPS, RANGE,
    //         EXCLUDE, and FFI stages (zero memory leaks on early drop).
    // ------------------------------------------------------------------------
    {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();
        let mut rng = StdRng::seed_from_u64(0x5210_000B);
        let part_lens = [3 * TASK + 17];
        let len: usize = part_lens.iter().sum();
        let vals_f64: Vec<f64> = (0..len)
            .map(|i| {
                if i % 5 == 0 {
                    f64::NAN
                } else {
                    (i / 4) as f64 * 1.25
                }
            })
            .collect();
        let mut sorted_f64 = vals_f64.clone();
        let mut nulls: Vec<f64> = sorted_f64
            .iter()
            .copied()
            .filter(|v| !v.is_finite())
            .collect();
        let mut fins: Vec<f64> = sorted_f64
            .iter()
            .copied()
            .filter(|v| v.is_finite())
            .collect();
        fins.sort_by(|a, b| a.total_cmp(b));
        sorted_f64.clear();
        sorted_f64.append(&mut nulls);
        sorted_f64.append(&mut fins);
        let mut peer_starts = vec![0usize];
        for i in 1..len {
            let (a, b) = (sorted_f64[i - 1], sorted_f64[i]);
            if !((!a.is_finite() && !b.is_finite()) || a == b) {
                peer_starts.push(i);
            }
        }

        let mut layout = Layout::new(Kind::Narrow, &part_lens, &mut rng, alloc.clone());
        let partitions = layout.marks(&layout.starts);
        let peers_marks = layout.marks(&peer_starts);
        let c_val = layout.store(0, &sorted_f64);
        let out_f64 = layout.cells::<f64>(1);
        let out_i64 = layout.cells::<i64>(2);
        let rows = Rows {
            order: layout.order(),
            partitions: &partitions,
            peers: Some(&peers_marks),
            times: None,
            is_time_descending: None,
            range: Some(RangeColumn {
                cells: c_val,
                ty: SqlType::DOUBLE,
                is_desc: false,
                is_nulls_first: true,
            }),
            failed: None,
            is_output_staged: false,
        };

        let cancel_calls: &[(Call, crate::kernel::window::memory::Cells)] = &[
            (
                Call {
                    family: Family::VarPop,
                    args: &[SqlType::DOUBLE],
                    result: SqlType::DOUBLE,
                    frame: Frame::new(
                        FrameMode::Groups,
                        Bound::preceding(3),
                        Bound::following(3),
                        Exclusion::Ties,
                    )
                    .unwrap(),
                    is_partitioned: true,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                },
                out_f64,
            ),
            (
                Call {
                    family: Family::Count,
                    args: &[SqlType::DOUBLE],
                    result: SqlType::LONG,
                    frame: Frame::new(
                        FrameMode::Range,
                        Bound::preceding_offset(BoundOffset::f64(2.5)),
                        Bound::following_offset(BoundOffset::f64(2.5)),
                        Exclusion::Group,
                    )
                    .unwrap(),
                    is_partitioned: true,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                },
                out_i64,
            ),
            (
                Call {
                    family: Family::NthValue,
                    args: &[SqlType::DOUBLE],
                    result: SqlType::DOUBLE,
                    frame: Frame::new(
                        FrameMode::Range,
                        Bound::preceding_offset(BoundOffset::f64(2.5)),
                        Bound::following_offset(BoundOffset::f64(2.5)),
                        Exclusion::CurrentRow,
                    )
                    .unwrap(),
                    is_partitioned: true,
                    is_ignoring_nulls: true,
                    params: &[2],
                    position: 0,
                },
                out_f64,
            ),
        ];

        for &(call, res_cells) in cancel_calls {
            for stop_stage in 0..4usize {
                let c_state = TestAllocatorState::new();
                let c_alloc = c_state.allocator();
                // SAFETY: layout holds columns 0, 1, 2.
                let mut func =
                    unsafe { create(call, &[c_val], res_cells, &rows, Tier::detect(), &c_alloc) }
                        .unwrap();
                if stop_stage >= 1 && func.is_prepared() {
                    // Cancel after preparing only the first task.
                    func.prepare(&rows, 0).unwrap();
                }
                if stop_stage >= 2 {
                    if func.is_prepared() {
                        for t in 1..tasks_of(len) {
                            func.prepare(&rows, t).unwrap();
                        }
                    }
                    func.link(&rows).unwrap();
                }
                if stop_stage >= 3 {
                    // Run only 1 piece of task 0 and 2 pieces of task 1, then cancel!
                    for (t, take_pieces) in [(0usize, 1usize), (1usize, 2usize)] {
                        if let Some(mut pass) = func.evaluate(&rows, t).unwrap() {
                            let mut frames = Frames::new(&rows, Tier::detect(), &c_alloc);
                            for piece in pieces(task_positions(t, len)).take(take_pieces) {
                                pass(&piece, &mut frames).unwrap();
                            }
                        }
                    }
                }
                drop(func);
                assert_eq!(
                    c_state.tagged_used(),
                    0,
                    "kernel cancel leak for {:?} at stage {stop_stage}",
                    call.family
                );
            }
        }

        // FFI multi-stage cancellation across `push`, `finish`, mid-round `run`, between rounds, mid-reader.
        let n_ffi = 2 * TASK + 30;
        let rel_rows: Vec<Row> = (0..n_ffi)
            .map(|i| {
                let pk = (i % 2) as i32;
                let rk = ((i / 3) as f64) * 1.5;
                let pay = (i + 1) as f64;
                vec![
                    Some(pk.to_le_bytes().to_vec()),
                    Some(rk.to_le_bytes().to_vec()),
                    Some(pay.to_le_bytes().to_vec()),
                ]
            })
            .collect();
        let relation = Relation::new(
            vec![SqlType::INT, SqlType::DOUBLE, SqlType::DOUBLE],
            rel_rows,
            1,
            &mut rng,
        );
        let pkey_desc = TypedColumn { column: 0, ty: SqlType::INT.code() };
        let kept = [
            KeptDesc { column: 0, ty: SqlType::INT.code(), is_output: 1 },
            KeptDesc {
                column: 1,
                ty: SqlType::DOUBLE.code(),
                is_output: 1,
            },
            KeptDesc {
                column: 2,
                ty: SqlType::DOUBLE.code(),
                is_output: 1,
            },
        ];
        let order_key = KeyDesc {
            column: 1,
            ty: SqlType::DOUBLE.code(),
            ..KeyDesc::default()
        };
        let order_desc = OrderDesc {
            keys: &order_key,
            key_count: 1,
            delivered_keys: 0,
            has_exact_peers: 1,
        };
        let pay_arg = [2u32];
        let ffi_calls = [
            CallDesc {
                family: qdb_window_family(b"SUM".as_ptr(), 3) as i32,
                result: SqlType::DOUBLE.code(),
                args: pay_arg.as_ptr(),
                arg_count: 1,
                params: null(),
                param_count: 0,
                lo: [2, 0, 0, 0],
                hi: [2, 0, 0, 0],
                frame_mode: 2,
                lo_kind: 1,
                hi_kind: 3,
                exclusion: 3,
                is_ignoring_nulls: 0,
                order: 0,
                position: 0,
            },
            CallDesc {
                family: qdb_window_family(b"SUM".as_ptr(), 3) as i32,
                result: SqlType::DOUBLE.code(),
                args: pay_arg.as_ptr(),
                arg_count: 1,
                params: null(),
                param_count: 0,
                lo: [3.0f64.to_bits(), 0, 0, 0],
                hi: [3.0f64.to_bits(), 0, 0, 0],
                frame_mode: 1,
                lo_kind: 1,
                hi_kind: 3,
                exclusion: 2,
                is_ignoring_nulls: 0,
                order: 0,
                position: 1,
            },
        ];
        let spec_desc = SpecDesc {
            keys: &pkey_desc,
            key_count: 1,
            kept: kept.as_ptr(),
            kept_count: 3,
            orders: &order_desc,
            order_count: 1,
            calls: ffi_calls.as_ptr(),
            call_count: 2,
            time: -1,
        };

        for cancel_stage in 0..5usize {
            let tas = TestAllocatorState::new();
            let a = tas.allocator();
            let ap: *const QdbAllocator = &a;
            let spec = address(qdb_window_create_spec(&spec_desc, ap));
            let execution = address(qdb_window_create(spec, ap, n_ffi as i64, 0));
            let driver = address(qdb_window_create_driver(spec, ap));
            let batch = relation.batch(&relation.rows, &mut rng);
            let input_desc = InputDesc {
                columns: batch.descs.as_ptr(),
                column_count: 3,
                rows: n_ffi as i64,
                first_token: 0,
                lasting: null(),
                owners: null(),
            };
            assert_eq!(qdb_window_push(execution, driver, &input_desc), NEEDS_INPUT);
            batch.end();
            if cancel_stage >= 1 {
                assert_eq!(qdb_window_finish(execution, driver), 0);
            }
            let syms = [0u64; 3];
            if cancel_stage == 2 {
                // Cancel mid-round after running only 1 task of round 0.
                let rc = qdb_window_next_round(execution, syms.as_ptr(), 3);
                assert!(rc > 0);
                assert_eq!(qdb_window_run(execution, driver, 0), 0);
            } else if cancel_stage == 3 {
                // Cancel after completing round 0 before subsequent rounds.
                let rc = qdb_window_next_round(execution, syms.as_ptr(), 3);
                assert!(rc > 0);
                for c in 0..rc {
                    assert_eq!(qdb_window_run(execution, driver, c), 0);
                }
            } else if cancel_stage == 4 {
                // Finish execution, then cancel mid-reader after 1 output batch.
                loop {
                    let rc = qdb_window_next_round(execution, syms.as_ptr(), 3);
                    assert_ne!(rc, FAILED_CALL);
                    if rc == 0 {
                        break;
                    }
                    for c in 0..rc {
                        assert_eq!(qdb_window_run(execution, driver, c), 0);
                    }
                }
                let outputs = [0u32, 1, 2, 3, 4];
                let reader = address(qdb_window_create_reader(spec, ap, outputs.as_ptr(), 5));
                let output: *mut Held<RowBatch> = address(qdb_batch_create(ap));
                assert_eq!(qdb_window_reader_begin(reader, execution, 0), 0);
                let _ = qdb_window_reader_next(reader, execution, output);
                qdb_batch_destroy(output);
                qdb_window_destroy_reader(reader);
            }
            qdb_window_destroy_driver(driver);
            qdb_window_destroy(execution);
            qdb_window_destroy_spec(spec);
            assert_eq!(
                tas.rss_mem_used(),
                0,
                "FFI cancel leak at stage {cancel_stage}: rss={}",
                tas.rss_mem_used()
            );
        }

        drop(peers_marks);
        drop(partitions);
        drop(layout);
        assert_eq!(state.tagged_used(), 0);
    }

    // ------------------------------------------------------------------------
    // Part C: Large multi-piece scale (`5_200` rows, `> 80 * PIECE` in tests
    //         and `> 2 * 2048` production pieces) exercising `Slide` rollover,
    //         `TwoStack` compaction, `Tree`, `SqlRangeEdges` `SPAN` rollover,
    //         and multi-threaded parallel partitions.
    // ------------------------------------------------------------------------
    {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();
        let mut rng = StdRng::seed_from_u64(0x5210_000C);
        let part_lens = [1usize, 1_500, 3_699];
        let len: usize = part_lens.iter().sum();
        assert!(len >= 5_000);
        assert!(len > 4 * PIECE);

        let mut peer_starts = Vec::new();
        let mut keys_i32 = Vec::with_capacity(len);
        let mut keys_f32 = Vec::with_capacity(len);
        let mut vals_f64 = Vec::with_capacity(len);
        let mut off = 0usize;
        for &plen in &part_lens {
            peer_starts.push(off);
            let mut g_val = 0i32;
            for i in 0..plen {
                // Groups of sizes 1..7 so peer boundaries cross piece & task borders cleanly.
                if i > 0 && i % ((i % 6) + 1) == 0 {
                    g_val += 1;
                    peer_starts.push(off + i);
                }
                keys_i32.push(g_val * 5);
                keys_f32.push((g_val as f32) * 0.1f32);
                let v = if i % 9 == 0 {
                    f64::NAN
                } else {
                    ((i as i64 % 31) - 15) as f64 + 0.5
                };
                vals_f64.push(v);
            }
            off += plen;
        }
        let keys_f32_as_f64: Vec<f64> = keys_f32.iter().map(|&v| v as f64).collect();

        let mut layout = Layout::new(Kind::Narrow, &part_lens, &mut rng, alloc.clone());
        let partitions = layout.marks(&layout.starts);
        let peers_marks = layout.marks(&peer_starts);
        let c_i32 = layout.store(0, &keys_i32);
        let c_f32 = layout.store(1, &keys_f32);
        let c_val = layout.store(2, &vals_f64);

        let rows_i32 = Rows {
            order: layout.order(),
            partitions: &partitions,
            peers: Some(&peers_marks),
            times: None,
            is_time_descending: None,
            range: Some(RangeColumn {
                cells: c_i32,
                ty: SqlType::INT,
                is_desc: false,
                is_nulls_first: true,
            }),
            failed: None,
            is_output_staged: false,
        };
        let rows_f32 = Rows {
            range: Some(RangeColumn {
                cells: c_f32,
                ty: SqlType::FLOAT,
                is_desc: false,
                is_nulls_first: true,
            }),
            ..rows_i32
        };

        // Independent O(N) two-pointer bounds helpers for 5,200 rows (zero production code shared).
        let fast_groups_bounds = |frame: Frame| -> Vec<(usize, usize)> {
            let mut res = vec![(0usize, 0usize); len];
            for &s in &layout.starts {
                let e = layout.partition(s).1;
                let g0 = peer_starts.partition_point(|&p| p < s);
                let g1 = peer_starts.partition_point(|&p| p < e);
                let ng = g1 - g0;
                for gi in 0..ng {
                    let p_lo = peer_starts[g0 + gi];
                    let p_hi = if gi + 1 < ng {
                        peer_starts[g0 + gi + 1]
                    } else {
                        e
                    };
                    let f = match frame.lo.kind {
                        BoundKind::UnboundedPreceding => s,
                        BoundKind::Preceding => {
                            let idx = gi.saturating_sub(frame.lo.offset.as_u64() as usize);
                            peer_starts[g0 + idx]
                        }
                        BoundKind::CurrentRow => p_lo,
                        BoundKind::Following => {
                            let idx = gi.saturating_add(frame.lo.offset.as_u64() as usize);
                            if idx >= ng {
                                e
                            } else {
                                peer_starts[g0 + idx]
                            }
                        }
                        BoundKind::UnboundedFollowing => e,
                    };
                    let t = match frame.hi.kind {
                        BoundKind::UnboundedPreceding => s,
                        BoundKind::Preceding => {
                            let d = frame.hi.offset.as_u64() as usize;
                            if gi < d {
                                s
                            } else {
                                let idx = gi - d;
                                if idx + 1 < ng {
                                    peer_starts[g0 + idx + 1]
                                } else {
                                    e
                                }
                            }
                        }
                        BoundKind::CurrentRow => p_hi,
                        BoundKind::Following => {
                            let idx = gi.saturating_add(frame.hi.offset.as_u64() as usize);
                            if idx + 1 >= ng {
                                e
                            } else {
                                peer_starts[g0 + idx + 1]
                            }
                        }
                        BoundKind::UnboundedFollowing => e,
                    };
                    let bounds = if f >= t { (f, f) } else { (f, t) };
                    for slot in &mut res[p_lo..p_hi] {
                        *slot = bounds;
                    }
                }
            }
            res
        };

        let fast_range_i32_bounds = |lo_d: i64, hi_d: i64| -> Vec<(usize, usize)> {
            let mut res = vec![(0usize, 0usize); len];
            for &s in &layout.starts {
                let e = layout.partition(s).1;
                let mut l = s;
                let mut r = s;
                for pos in s..e {
                    let now = keys_i32[pos] as i64;
                    while l < e && (keys_i32[l] as i64) < now - lo_d {
                        l += 1;
                    }
                    while r < e && (keys_i32[r] as i64) <= now + hi_d {
                        r += 1;
                    }
                    res[pos] = if l >= r { (l, l) } else { (l, r) };
                }
            }
            res
        };

        let fast_range_f32_bounds = |lo_d: f64, hi_d: f64| -> Vec<(usize, usize)> {
            let mut res = vec![(0usize, 0usize); len];
            for &s in &layout.starts {
                let e = layout.partition(s).1;
                let mut l = s;
                let mut r = s;
                for pos in s..e {
                    let now = keys_f32_as_f64[pos];
                    while l < e && keys_f32_as_f64[l] < now - lo_d {
                        l += 1;
                    }
                    while r < e && keys_f32_as_f64[r] <= now + hi_d {
                        r += 1;
                    }
                    res[pos] = if l >= r { (l, l) } else { (l, r) };
                }
            }
            res
        };

        // Scale Case 1: Wide ROWS `-150..150` (Slide rollover + TwoStack compaction + Tree)
        //               for `Min` & `VarPop`, and `ROWS -300..100 EXCLUDE TIES` for `Sum` & `Count`.
        for (frame, family, res_ty) in [
            (
                rows_f(Bound::preceding(150), Bound::following(150)),
                Family::Min,
                SqlType::DOUBLE,
            ),
            (
                rows_f(Bound::preceding(150), Bound::following(150)),
                Family::VarPop,
                SqlType::DOUBLE,
            ),
            (
                Frame::new(
                    FrameMode::Rows,
                    Bound::preceding(300),
                    Bound::following(100),
                    Exclusion::Ties,
                )
                .unwrap(),
                Family::Sum,
                SqlType::DOUBLE,
            ),
            (
                Frame::new(
                    FrameMode::Rows,
                    Bound::preceding(300),
                    Bound::following(100),
                    Exclusion::Ties,
                )
                .unwrap(),
                Family::Count,
                SqlType::LONG,
            ),
        ] {
            let call = Call {
                family,
                args: &[SqlType::DOUBLE],
                result: res_ty,
                frame,
                is_partitioned: true,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
            };
            let out_cells = if res_ty == SqlType::LONG {
                layout.cells::<i64>(3)
            } else {
                layout.cells::<f64>(3)
            };
            // SAFETY: layout holds columns 2 and 3.
            let mut func =
                unsafe { create(call, &[c_val], out_cells, &rows_i32, Tier::detect(), &alloc) }
                    .unwrap();
            run(func.as_mut(), &rows_i32, &mut rng);
            if res_ty == SqlType::LONG {
                let got = layout.load::<i64>(3);
                for (pos, &got_v) in got.iter().enumerate() {
                    let (s, e) = layout.partition(pos);
                    let (f, t) = ref_rows_bounds(s, e, pos, frame);
                    let sel =
                        ref_apply_exclusion(s, e, Some(&peer_starts), pos, f, t, frame.exclusion);
                    let exp = sel.iter().filter(|&&r| !vals_f64[r].is_nan()).count() as i64;
                    assert_eq!(got_v, exp, "scale {family:?} {frame:?} pos={pos}");
                }
            } else {
                let got = layout.load::<f64>(3);
                for (pos, &got_v) in got.iter().enumerate() {
                    let (s, e) = layout.partition(pos);
                    let (f, t) = ref_rows_bounds(s, e, pos, frame);
                    let sel =
                        ref_apply_exclusion(s, e, Some(&peer_starts), pos, f, t, frame.exclusion);
                    let fin: Vec<f64> = sel
                        .iter()
                        .map(|&r| vals_f64[r])
                        .filter(|v| !v.is_nan())
                        .collect();
                    let exp = match family {
                        Family::Sum => {
                            if fin.is_empty() {
                                f64::NAN
                            } else {
                                fin.iter().sum()
                            }
                        }
                        Family::Min => fin
                            .iter()
                            .copied()
                            .reduce(|a, b| if a < b { a } else { b })
                            .unwrap_or(f64::NAN),
                        Family::VarPop => {
                            if fin.is_empty() {
                                f64::NAN
                            } else {
                                let m = fin.iter().sum::<f64>() / fin.len() as f64;
                                fin.iter().map(|v| (v - m) * (v - m)).sum::<f64>()
                                    / fin.len() as f64
                            }
                        }
                        _ => unreachable!(),
                    };
                    assert_f64_close(
                        got_v,
                        exp,
                        1e-7,
                        &format!("scale {family:?} {frame:?} pos={pos}"),
                    );
                }
            }
        }

        // Scale Case 2: `GROUPS -5..5 EXCLUDE GROUP` (`Sum` and `NTH_VALUE(v, 3) IGNORE NULLS`)
        {
            let f_grp = Frame::new(
                FrameMode::Groups,
                Bound::preceding(5),
                Bound::following(5),
                Exclusion::Group,
            )
            .unwrap();
            let bounds = fast_groups_bounds(f_grp);

            // Sum
            let call_sum = Call {
                family: Family::Sum,
                args: &[SqlType::DOUBLE],
                result: SqlType::DOUBLE,
                frame: f_grp,
                is_partitioned: true,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
            };
            // SAFETY: layout holds columns 2 and 3.
            let mut func = unsafe {
                create(
                    call_sum,
                    &[c_val],
                    layout.cells::<f64>(3),
                    &rows_i32,
                    Tier::detect(),
                    &alloc,
                )
            }
            .unwrap();
            run(func.as_mut(), &rows_i32, &mut rng);
            let got = layout.load::<f64>(3);
            for (pos, &(f, t)) in bounds.iter().enumerate() {
                let (s, e) = layout.partition(pos);
                let sel =
                    ref_apply_exclusion(s, e, Some(&peer_starts), pos, f, t, Exclusion::Group);
                let mut sum = 0.0;
                let mut any = false;
                for &r in &sel {
                    if !vals_f64[r].is_nan() {
                        sum += vals_f64[r];
                        any = true;
                    }
                }
                let exp = if any { sum } else { f64::NAN };
                assert_f64_close(got[pos], exp, 1e-8, &format!("scale GROUPS Sum pos={pos}"));
            }

            // NTH_VALUE(v, 3) IGNORE NULLS
            let call_nth = Call {
                family: Family::NthValue,
                args: &[SqlType::DOUBLE],
                result: SqlType::DOUBLE,
                frame: f_grp,
                is_partitioned: true,
                is_ignoring_nulls: true,
                params: &[3],
                position: 0,
            };
            // SAFETY: layout holds columns 2 and 4.
            let mut func = unsafe {
                create(
                    call_nth,
                    &[c_val],
                    layout.cells::<f64>(4),
                    &rows_i32,
                    Tier::detect(),
                    &alloc,
                )
            }
            .unwrap();
            run(func.as_mut(), &rows_i32, &mut rng);
            let got = layout.load::<f64>(4);
            for (pos, &(f, t)) in bounds.iter().enumerate() {
                let (s, e) = layout.partition(pos);
                let sel =
                    ref_apply_exclusion(s, e, Some(&peer_starts), pos, f, t, Exclusion::Group);
                let exp = sel
                    .iter()
                    .map(|&r| vals_f64[r])
                    .filter(|v| !v.is_nan())
                    .nth(2)
                    .unwrap_or(f64::NAN);
                assert_f64_close(
                    got[pos],
                    exp,
                    0.0,
                    &format!("scale GROUPS NTH_VALUE(3) IGNORE NULLS pos={pos}"),
                );
            }
        }

        // Scale Case 3: `SqlRangeEdges` `SPAN` rollover on 5,200 rows for `INT` and `FLOAT` (`0.1f64`).
        {
            let f_int = range_f(Bound::preceding(15), Bound::following(20));
            let exp_int = fast_range_i32_bounds(15, 20);
            let (got_f, got_t) = eval_frames(&rows_i32, f_int, Tier::detect(), &alloc);
            for pos in 0..len {
                assert_eq!(
                    (got_f[pos], got_t[pos]),
                    exp_int[pos],
                    "scale SqlRange(INT) pos={pos}"
                );
            }

            let f_flt = range_f(
                Bound::preceding_offset(BoundOffset::f64(0.1)),
                Bound::following_offset(BoundOffset::f64(0.35)),
            );
            let exp_flt = fast_range_f32_bounds(0.1, 0.35);
            let (got_f, got_t) = eval_frames(&rows_f32, f_flt, Tier::detect(), &alloc);
            for pos in 0..len {
                assert_eq!(
                    (got_f[pos], got_t[pos]),
                    exp_flt[pos],
                    "scale SqlRange(FLOAT 0.1f64) pos={pos}"
                );
            }
        }

        drop(peers_marks);
        drop(partitions);
        drop(layout);
        assert_eq!(state.tagged_used(), 0);
    }
}

#[test]
fn shared_bounds_ignore_exclusion_when_checking_static_emptiness() {
    let state = TestAllocatorState::new();
    let alloc = state.allocator();
    let mut rng = StdRng::seed_from_u64(0x51C3_00F7);

    // Two partitions with peer groups of sizes [2, 3, 1] and [4, 2].
    let part_lens = [6usize, 6];
    let len: usize = part_lens.iter().sum();
    let peer_starts = [0usize, 2, 5, 6, 10];
    let expected_peer_sizes = [2i64, 2, 3, 3, 3, 1, 4, 4, 4, 4, 2, 2];
    let vals_i64: Vec<i64> = (1..=len as i64).collect();

    let mut layout = Layout::new(Kind::Narrow, &part_lens, &mut rng, alloc.clone());
    let partitions = layout.marks(&layout.starts);
    let peers_marks = layout.marks(&peer_starts);
    let c_val = layout.store(0, &vals_i64);

    let rows = Rows {
        order: layout.order(),
        partitions: &partitions,
        peers: Some(&peers_marks),
        times: None,
        is_time_descending: None,
        range: None,
        failed: None,
        is_output_staged: false,
    };

    for mode in [FrameMode::Range, FrameMode::Groups, FrameMode::Rows] {
        let f_excl = Frame::new(
            mode,
            Bound::CURRENT_ROW,
            Bound::CURRENT_ROW,
            Exclusion::Group,
        )
        .unwrap();
        let f_plain = Frame::new(
            mode,
            Bound::CURRENT_ROW,
            Bound::CURRENT_ROW,
            Exclusion::NoOthers,
        )
        .unwrap();
        assert!(f_excl.is_statically_empty());
        assert!(!f_plain.is_statically_empty());
        // For `Range` and `Rows`, `Frame::new` keeps `lo == hi == CURRENT ROW` with
        // `Exclusion::Group`, so `f_excl` and `f_plain` share one `Bounds` entry. For `Groups`,
        // `Frame::new` canonicalizes `hi` to `1 PRECEDING`, so we also exercise the raw
        // uncanonicalized `Groups` frame against `Frames::of` to pin `GroupsEdges::fill`.
        let f_shared_excl = if matches!(mode, FrameMode::Groups) {
            assert!(f_excl.is_base_statically_empty());
            Frame {
                mode,
                lo: Bound::CURRENT_ROW,
                hi: Bound::CURRENT_ROW,
                exclusion: Exclusion::Group,
            }
        } else {
            f_excl
        };
        assert!(f_shared_excl.is_statically_empty());
        assert!(!f_shared_excl.is_base_statically_empty());

        for tier in all_tiers() {
            // 1) Shared `Frames` queried with EXCLUDE GROUP first must still populate
            //    non-empty base bounds for a subsequent EXCLUDE NO OTHERS sibling.
            let mut frames = Frames::new(&rows, tier, &alloc);
            let piece = 0..len;
            let (ef, et) = unsafe { frames.of(f_shared_excl, &piece) }.unwrap();
            let ef_owned = ef.to_vec();
            let et_owned = et.to_vec();
            let (pf, pt) = unsafe { frames.of(f_plain, &piece) }.unwrap();
            assert_eq!(
                pf,
                ef_owned.as_slice(),
                "shared bounds mismatch {mode:?} {tier:?}"
            );
            assert_eq!(
                pt,
                et_owned.as_slice(),
                "shared bounds mismatch {mode:?} {tier:?}"
            );
            for pos in 0..len {
                let expected_width = if matches!(mode, FrameMode::Rows) {
                    1
                } else {
                    expected_peer_sizes[pos] as usize
                };
                assert_eq!(
                    pt[pos] - pf[pos],
                    expected_width,
                    "base frame width poisoned by EXCLUDE GROUP {mode:?} {tier:?} pos={pos}"
                );
            }

            // 2) Execute two sibling window calls sharing one `Frames` via `evaluate()` in both orders.
            for (first_frame, second_frame, first_is_excl) in
                [(f_excl, f_plain, true), (f_plain, f_excl, false)]
            {
                let call_a = Call {
                    family: Family::Count,
                    args: &[],
                    result: SqlType::LONG,
                    frame: first_frame,
                    is_partitioned: true,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                };
                let call_b = Call {
                    family: Family::Count,
                    args: &[],
                    result: SqlType::LONG,
                    frame: second_frame,
                    is_partitioned: true,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 1,
                };
                let mut fn_a =
                    unsafe { create(call_a, &[], layout.cells::<i64>(1), &rows, tier, &alloc) }
                        .unwrap();
                let mut fn_b =
                    unsafe { create(call_b, &[], layout.cells::<i64>(2), &rows, tier, &alloc) }
                        .unwrap();
                for task in 0..tasks_of(len) {
                    fn_a.prepare(&rows, task).unwrap();
                    fn_b.prepare(&rows, task).unwrap();
                }
                fn_a.link(&rows).unwrap();
                fn_b.link(&rows).unwrap();
                for task in 0..tasks_of(len) {
                    let fns: [&dyn Function; 2] = [fn_a.as_ref(), fn_b.as_ref()];
                    evaluate(fns.into_iter(), &rows, task, tier, &alloc).unwrap();
                }
                let got_a = layout.load::<i64>(1);
                let got_b = layout.load::<i64>(2);
                let (got_excl, got_plain) = if first_is_excl {
                    (got_a, got_b)
                } else {
                    (got_b, got_a)
                };
                let exp_plain: Vec<i64> = if matches!(mode, FrameMode::Rows) {
                    vec![1; len]
                } else {
                    expected_peer_sizes.to_vec()
                };
                assert_eq!(
                    got_excl,
                    vec![0i64; len],
                    "EXCLUDE GROUP must be 0 {mode:?} {tier:?} first_excl={first_is_excl}"
                );
                assert_eq!(
                    got_plain, exp_plain,
                    "sibling CURRENT ROW count wrong {mode:?} {tier:?} first_excl={first_is_excl}"
                );
            }
        }
    }
    let _ = c_val;
    drop(peers_marks);
    drop(partitions);
    drop(layout);
    assert_eq!(state.tagged_used(), 0);
}
