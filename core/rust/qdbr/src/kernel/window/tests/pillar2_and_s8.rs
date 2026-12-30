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

//! Deterministic unit tests for Pillar 2 (3-level O(1) [`Marks`], SIMD `RANGE` [`Frames`],
//! SIMD + Byte-LUT `IGNORE NULLS` [`Values`]) and S8 baseline fixes (`C1`, `C2`, `C7`, `H6`,
//! `M6`, `L2`, `L4`).

use super::*;
use crate::kernel::agg::types::{Char, Decimal128, Decimal256};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::types::SqlType;
use crate::kernel::row_store::FailedCells;
use crate::kernel::simd::{Isa, Tier};
use crate::kernel::sort::keys::{flags, KeyDesc};
use crate::kernel::window::create::{
    create, create_for_workers, create_step, create_total, Call, Family,
};
use crate::kernel::window::frame::{Frame, Frames, UNBOUNDED_FOLLOWING, UNBOUNDED_PRECEDING};
use crate::kernel::window::marks::{last_before_in_hierarchy, next_in_hierarchy, Marks, NONE};
use crate::kernel::window::memory::Buffer;
use crate::kernel::window::moving::{Alpha, MovingAverage, MovingStep};
use crate::kernel::window::operator::{
    CallOver, Kept, Order as SpecOrder, WindowSpec, WindowStream,
};
use crate::kernel::window::stream::{Batch, States, Step};
use crate::kernel::window::subsample::ordinals::{Ordinals, Rule};
use crate::kernel::window::subsample::Limit;
use crate::kernel::window::values::{Missing, Pick, Values};
use crate::kernel::window::{pieces, task_positions, tasks_of, TASK};
use std::sync::Arc;

/// Naive reference oracle for `RANGE` frame `[from, to)` handling `NULL_TIME == i64::MIN` and
/// exact `i128` distance arithmetic without overflow/underflow.
fn ref_range_bounds(
    times: &[i64],
    part_start: usize,
    part_end: usize,
    frame: Frame,
    is_desc: bool,
) -> (Vec<usize>, Vec<usize>) {
    let n = part_end - part_start;
    let mut from = vec![0usize; n];
    let mut to = vec![0usize; n];
    let edge_left = |time: i64, now: i64, d: i64| -> bool {
        if time == i64::MIN {
            return now != i64::MIN;
        }
        if now == i64::MIN {
            return true;
        }
        let delta = if is_desc {
            time as i128 - now as i128
        } else {
            now as i128 - time as i128
        };
        delta > d as i128
    };
    for i in 0..n {
        let pos = part_start + i;
        let now = times[pos];
        from[i] = if frame.lo.is_unbounded_preceding() {
            part_start
        } else {
            let d = frame.lo.offset.as_u64() as i64;
            let mut p = part_start;
            while p <= pos && edge_left(times[p], now, d) {
                p += 1;
            }
            p
        };
        to[i] = if frame.hi.is_current_row() {
            pos + 1
        } else {
            let d = (frame.hi.offset.as_u64() as i64) - 1;
            let mut p = part_start;
            while p <= pos && edge_left(times[p], now, d) {
                p += 1;
            }
            p
        };
    }
    (from, to)
}

#[test]
fn marks_hierarchical_boundaries_and_byte_at() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());

    let cases: Vec<(usize, Vec<usize>)> = vec![
        (0, vec![]),
        (1, vec![]),
        (1, vec![0]),
        (64, vec![0, 63]),
        (65, vec![63, 64]),
        (TASK, vec![]),
        (TASK, vec![0, TASK - 1]),
        (TASK + 1, vec![TASK]),
        (3 * TASK + 17, vec![]),
        (3 * TASK + 17, vec![3 * TASK + 16]),
        (3 * TASK + 17, (0..3 * TASK + 17).collect()),
        (
            4 * TASK + 5,
            vec![0, 63, 64, TASK - 1, TASK, 2 * TASK + 63, 4 * TASK + 4],
        ),
        (
            20 * TASK + 3,
            (0..20 * TASK + 3)
                .filter(|_| rng.random_bool(0.01))
                .collect(),
        ),
    ];

    for (len, positions) in cases {
        let m_of = Marks::of(len, positions.iter().copied(), &allocator).unwrap();
        let m_mark = marks(len, &positions, &allocator);
        let mut set = vec![false; len];
        for &p in &positions {
            set[p] = true;
        }
        for m in [&m_of, &m_mark] {
            for pos in 0..=len {
                let expected_next = (pos..len).find(|&i| set[i]).unwrap_or(NONE);
                assert_eq!(m.next(pos), expected_next, "next({pos}) for len={len}");
                let expected_last = (0..pos).rev().find(|&i| set[i]).unwrap_or(NONE);
                assert_eq!(
                    m.last_before(pos),
                    expected_last,
                    "last_before({pos}) for len={len}"
                );
                if pos < len {
                    let mut expected_byte = 0u8;
                    for k in 0..8 {
                        if pos + k < len && set[pos + k] {
                            expected_byte |= 1 << k;
                        }
                    }
                    assert_eq!(m.byte_at(pos), expected_byte, "byte_at({pos}) len={len}");
                }
            }
            if len > 0 {
                for &(a, b) in &[(0, 0), (0, 1), (0, len), (len / 2, len), (len - 1, len)] {
                    let expected = (a..b).rev().find(|&i| set[i]);
                    assert_eq!(m.last_in(a..b), expected);
                }
            }
        }
    }
    assert_eq!(state.tagged_used(), 0);
}

#[test]
fn range_frame_simd_and_c7_direction_nulls_and_extremes() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());

    let cases: Vec<(&str, Vec<i64>, bool, Frame)> = vec![
        // S8 [C7]: DESC NULLS FIRST
        (
            "desc_nulls_first",
            vec![i64::MIN, i64::MIN, 300, 200, 100, 100, 50, 0],
            true,
            Frame::from_legacy(true, -100, 0, false).unwrap(),
        ),
        (
            "desc_nulls_first_hi_neg",
            vec![i64::MIN, i64::MIN, 300, 250, 200, 100],
            true,
            Frame::from_legacy(true, -100, -50, false).unwrap(),
        ),
        // S8 [C7]: ASC NULLS LAST
        (
            "asc_nulls_last",
            vec![100, 200, 250, 300, i64::MIN, i64::MIN],
            false,
            Frame::from_legacy(true, -100, 0, false).unwrap(),
        ),
        (
            "asc_nulls_last_hi_neg",
            vec![100, 150, 200, 300, i64::MIN, i64::MIN],
            false,
            Frame::from_legacy(true, -100, -50, false).unwrap(),
        ),
        // S8 [C7]: ASC NULLS FIRST near i64::MIN + 1 (underflow + exact i64::MIN boundary!)
        (
            "asc_nulls_first_min_boundary",
            vec![
                i64::MIN,
                i64::MIN,
                i64::MIN + 1,
                i64::MIN + 5,
                i64::MIN + 6,
                i64::MIN + 20,
                -10,
                0,
                10,
                i64::MAX,
            ],
            false,
            Frame::from_legacy(true, -5, 0, false).unwrap(),
        ),
        (
            "asc_nulls_first_max_distance",
            vec![i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX],
            false,
            Frame::from_legacy(true, -(i64::MAX), 0, false).unwrap(),
        ),
        // S8 [C7]: DESC NULLS LAST near i64::MAX (overflow + max distance!)
        (
            "desc_nulls_last_max_boundary",
            vec![
                i64::MAX,
                i64::MAX - 2,
                i64::MAX - 10,
                1,
                0,
                -1,
                i64::MIN + 1,
                i64::MIN,
                i64::MIN,
            ],
            true,
            Frame::from_legacy(true, -5, 0, false).unwrap(),
        ),
        (
            "desc_nulls_last_max_distance",
            vec![i64::MAX, 1, 0, -1, i64::MIN + 1, i64::MIN],
            true,
            Frame::from_legacy(true, -(i64::MAX), 0, false).unwrap(),
        ),
        // Pillar 2 SIMD paths: regular starting at next==0, bursts of 4, 16, 200, huge jumps > 1000.
        (
            "regular_asc_long",
            (0..600i64).map(|i| i * 10).collect(),
            false,
            Frame::from_legacy(true, -60, 0, false).unwrap(),
        ),
        (
            "regular_desc_long",
            (0..600i64).rev().map(|i| i * 10).collect(),
            true,
            Frame::from_legacy(true, -60, 0, false).unwrap(),
        ),
        (
            "ties4_asc",
            (0..600i64).map(|i| (i / 4) * 10).collect(),
            false,
            Frame::from_legacy(true, -25, 0, false).unwrap(),
        ),
        (
            "ties16_desc",
            (0..600i64).rev().map(|i| (i / 16) * 10).collect(),
            true,
            Frame::from_legacy(true, -25, 0, false).unwrap(),
        ),
        (
            "ties200_asc",
            (0..600i64).map(|i| (i / 200) * 100).collect(),
            false,
            Frame::from_legacy(true, -50, 0, false).unwrap(),
        ),
        (
            "noisy_and_huge_jumps",
            (0..600i64)
                .map(|i| {
                    if i < 200 {
                        i * 10 + (i % 3)
                    } else if i < 400 {
                        100_000 + (i - 200) * 2
                    } else {
                        10_000_000 + (i - 400) * 50
                    }
                })
                .collect(),
            false,
            Frame::from_legacy(true, -60, -10, false).unwrap(),
        ),
    ];

    let tiers = [Tier::detect(), Tier::new(Isa::Scalar).unwrap()];
    for (name, times, is_desc, frame) in cases {
        let len = times.len();
        let (exp_from, exp_to) = ref_range_bounds(&times, 0, len, frame, is_desc);
        for kind in [Kind::Same, Kind::Narrow] {
            for explicit_dir in [Some(is_desc), None] {
                let mut layout = Layout::new(kind, &[len], &mut rng, allocator.clone());
                let cells = layout.store(0, &times);
                let partitions = Marks::of(len, std::iter::once(0), &allocator).unwrap();
                let rows = Rows {
                    order: layout.order(),
                    partitions: &partitions,
                    peers: None,
                    times: Some(cells),
                    is_time_descending: explicit_dir,
                    range: None,
                    failed: None,
                    is_output_staged: false,
                };
                for tier in tiers {
                    let mut got_from = vec![0usize; len];
                    let mut got_to = vec![0usize; len];
                    for task in 0..tasks_of(len) {
                        let mut frames = Frames::new(&rows, tier, &allocator);
                        for piece in pieces(task_positions(task, len)) {
                            // SAFETY: layout holds column 0 timestamps.
                            let (f, t) = unsafe { frames.of(frame, &piece) }.unwrap();
                            got_from[piece.clone()].copy_from_slice(f);
                            got_to[piece].copy_from_slice(t);
                        }
                    }
                    assert_eq!(
                        got_from, exp_from,
                        "{name} from mismatch (kind={kind:?}, dir={explicit_dir:?}, tier={tier:?})"
                    );
                    assert_eq!(
                        got_to, exp_to,
                        "{name} to mismatch (kind={kind:?}, dir={explicit_dir:?}, tier={tier:?})"
                    );
                }
            }
        }
    }
    assert_eq!(state.tagged_used(), 0);
}

#[test]
fn values_ignore_nulls_whole_and_sliding_byte_lut() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());

    let lengths = [600usize, 1, 2, 10, 300];
    let len: usize = lengths.iter().sum();
    // Mix of sparse NULLs, 1-in-8 NULLs, all-NULL partition (len=10), 1 non-null partition (len=2).
    let mut f64_vals = vec![f64::NAN; len];
    for (i, slot) in f64_vals.iter_mut().enumerate().take(600) {
        if i % 7 == 0 || i == 599 {
            *slot = if i == 0 { -0.0 } else { (i as f64) * 1.5 };
        } else if i % 11 == 0 {
            *slot = f64::INFINITY;
        }
    }
    f64_vals[600] = 42.0; // len=1 partition
    f64_vals[602] = 99.0; // len=2 partition: [NaN, 99.0]
                          // 603..613: all-NULL partition (len=10)
    for (i, slot) in f64_vals.iter_mut().enumerate().take(len).skip(613) {
        if (i - 613) % 50 == 0 {
            *slot = -(i as f64);
        }
    }
    // Bursty timestamps for irregular RANGE frames.
    let times: Vec<i64> = (0..len as i64).map(|i| (i / 16) * 10).collect();

    let frames = [
        Frame::WHOLE,
        Frame::from_legacy(false, UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING, true).unwrap(),
        Frame::RUNNING,
        Frame::from_legacy(false, -100, 0, false).unwrap(),
        Frame::from_legacy(false, -100, -5, false).unwrap(),
        Frame::from_legacy(true, -30, 0, false).unwrap(),
        Frame::from_legacy(true, -30, -10, false).unwrap(),
    ];

    for kind in [Kind::Same, Kind::Narrow] {
        let mut layout = Layout::new(kind, &lengths, &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let cells = layout.store(0, &f64_vals);
        let time_cells = layout.store(1, &times);
        let rows = Rows {
            order: layout.order(),
            partitions: &partitions,
            peers: None,
            times: Some(time_cells),
            is_time_descending: Some(false),
            range: None,
            failed: None,
            is_output_staged: false,
        };
        for frame in frames {
            for pick in [Pick::Nth(0, frame), Pick::Last(frame)] {
                let mut func = unsafe {
                    Values::new(
                        pick,
                        true,
                        Missing::Null,
                        SqlType::DOUBLE,
                        cells,
                        layout.cells::<f64>(2),
                        &rows,
                        Tier::detect(),
                        &allocator,
                    )
                }
                .unwrap();
                run(&mut func, &rows, &mut rng);
                let out = layout.load::<f64>(2);
                for (pos, &actual) in out.iter().enumerate().take(len) {
                    let candidates = frame_rows(&layout, &times, frame, pos);
                    let src = match pick {
                        Pick::Nth(0, _) => {
                            candidates.into_iter().find(|&p| f64_vals[p].is_finite())
                        }
                        Pick::Last(_) => candidates.into_iter().rfind(|&p| f64_vals[p].is_finite()),
                        _ => unreachable!(),
                    };
                    let expected = src.map_or(f64::NAN, |p| f64_vals[p]);
                    if expected.is_nan() {
                        assert!(actual.is_nan(), "{pick:?} at {pos}: got {actual}");
                    } else {
                        assert_eq!(
                            actual.to_bits(),
                            expected.to_bits(),
                            "{pick:?} at {pos}: got {actual} expected {expected}"
                        );
                    }
                }
            }
        }
    }
    assert_eq!(state.tagged_used(), 0);
}

#[test]
fn s8_fixes_c1_c2_h6_m6_l2_l4() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());

    // [C1] MovingAverage / MovingStep type, finite alpha, and time: None validation.
    {
        let layout = Layout::new(Kind::Same, &[8], &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let cells = layout.cells::<f64>(0);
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
        let bad_arg = Call {
            family: Family::Ema,
            args: &[SqlType::LONG],
            result: SqlType::DOUBLE,
            frame: Frame::RUNNING,
            is_partitioned: false,
            is_ignoring_nulls: false,
            params: &[0.5f64.to_bits() as i64, 0],
            position: 0,
        };
        assert!(
            unsafe { create(bad_arg, &[cells], cells, &rows, Tier::detect(), &allocator) }.is_err()
        );

        let bad_vol = Call {
            family: Family::Vwema,
            args: &[SqlType::DOUBLE, SqlType::INT],
            result: SqlType::DOUBLE,
            frame: Frame::RUNNING,
            is_partitioned: false,
            is_ignoring_nulls: false,
            params: &[0.5f64.to_bits() as i64, 0],
            position: 0,
        };
        assert!(unsafe {
            create(
                bad_vol,
                &[cells, cells],
                cells,
                &rows,
                Tier::detect(),
                &allocator,
            )
        }
        .is_err());

        let nan_alpha = Call {
            family: Family::Ema,
            args: &[SqlType::DOUBLE],
            result: SqlType::DOUBLE,
            frame: Frame::RUNNING,
            is_partitioned: false,
            is_ignoring_nulls: false,
            params: &[f64::NAN.to_bits() as i64, 0],
            position: 0,
        };
        assert!(unsafe {
            create(
                nan_alpha,
                &[cells],
                cells,
                &rows,
                Tier::detect(),
                &allocator,
            )
        }
        .is_err());

        // Decaying MovingStep with batch.times == None fails cleanly instead of reading null ptr.
        let mut step =
            MovingStep::new(Alpha::Decaying(10.0), false, Buffer::new(allocator.clone()));
        let mut state_buf = [0u8; 64];
        unsafe { step.begin(state_buf.as_mut_ptr()) };
        let batch = Batch {
            rows: 1,
            arguments: &[cells],
            results: layout.cells::<f64>(1),
            states: States::One(state_buf.as_mut_ptr() as usize),
            times: None,
            is_first_peer: &[],
            failed: None,
        };
        assert!(unsafe { step.run(&batch) }.is_err());

        // WindowSpec::is_stream rejects decaying EMA when time is None.
        let kept = [Kept { column: 0, ty: SqlType::DOUBLE, is_output: true }];
        let order = SpecOrder {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let decaying_call = CallOver {
            family: Family::Ema,
            args: &[0],
            result: SqlType::DOUBLE,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[0, 100],
            position: 0,
            order: 0,
        };
        let spec =
            WindowSpec::new(&[], &kept, &[order], &[decaying_call], None, &allocator).unwrap();
        assert!(!spec.is_stream());
    }

    // [C2] WindowSpec::new rejects non-8-byte timestamp/date/long time column.
    {
        let order = SpecOrder {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let call = CallOver {
            family: Family::Count,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        };
        for bad_ty in [SqlType::INT, SqlType::DOUBLE, SqlType::VARCHAR] {
            let kept = [Kept { column: 0, ty: bad_ty, is_output: true }];
            assert!(
                WindowSpec::new(&[], &kept, &[order], &[call], Some(0), &allocator).is_err(),
                "expected error for time column type {bad_ty}"
            );
        }
        for ok_ty in [SqlType::TIMESTAMP_MICRO, SqlType::DATE, SqlType::LONG] {
            let kept = [Kept { column: 0, ty: ok_ty, is_output: true }];
            assert!(
                WindowSpec::new(&[], &kept, &[order], &[call], Some(0), &allocator).is_ok(),
                "expected ok for time column type {ok_ty}"
            );
        }
    }

    // [H6] Cadence usize overflow safety.
    {
        let len = 32usize;
        let layout = Layout::new(Kind::Same, &[len], &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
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
        let mut ord = unsafe {
            Ordinals::new(
                Rule::Cadence { stride: 10, offset: usize::MAX - 5 },
                Limit { rows: usize::MAX, position: 0 },
                layout.cells::<u8>(0),
            )
        };
        run(&mut ord, &rows, &mut rng);
        let flags_out = layout.load::<u8>(0);
        assert_eq!(flags_out[0], 1);
        assert_eq!(flags_out[len - 1], 1);
        assert!(flags_out[1..len - 1].iter().all(|&f| f == 0));
    }

    // [M6] (a) MovingAverage >292y delta overflow; (b) parallel 0.0 * Inf = NaN; (c) Sdt deviation.
    {
        let n = 2 * TASK + 10;
        let mut layout = Layout::new(Kind::Same, &[n], &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        // Huge >292y jump between negative and positive i64 timestamps (would wrap negative in i64!).
        let mut times = vec![i64::MIN / 2; n];
        for t in times.iter_mut().skip(1) {
            *t = i64::MAX / 2;
        }
        let prices: Vec<f64> = (0..n).map(|i| if i == 0 { 10.0 } else { 20.0 }).collect();
        let price_cells = layout.store(0, &prices);
        let time_cells = layout.store(1, &times);
        let rows = Rows {
            order: layout.order(),
            partitions: &partitions,
            peers: None,
            times: Some(time_cells),
            is_time_descending: Some(false),
            range: None,
            failed: None,
            is_output_staged: false,
        };
        let mut ma = unsafe {
            MovingAverage::new(
                price_cells,
                None,
                Alpha::Decaying(1e20),
                layout.cells::<f64>(2),
                &rows,
                &allocator,
            )
        }
        .unwrap();
        run(&mut ma, &rows, &mut rng);
        let out = layout.load::<f64>(2);
        let delta = (i64::MAX / 2).abs_diff(i64::MIN / 2) as f64;
        let expected_alpha = 1.0 - (-delta / 1e20).exp();
        let expected_row1 = expected_alpha * 20.0 + (1.0 - expected_alpha) * 10.0;
        assert!((out[1] - expected_row1).abs() < 1e-9);

        // (b1) Parallel VWEMA scale-underflow 0.0 * Inf = NaN fix:
        // Task 0 overflows `price * volume` to +Inf, then 1_200 rows with alpha = 0.5 make
        // `(1 - alpha)^1200` underflow to 0.0 across tasks. Serial VWEMA keeps +Inf at every row
        // (`0.5 * +Inf = +Inf`), so parallel MovingAverage must also emit +Inf (NOT NaN)!
        let n_long = 7 * TASK; // 7 * 256 = 1792 rows -> scale underflows to 0.0 inside tasks
        let mut layout_w = Layout::new(Kind::Same, &[n_long], &mut rng, allocator.clone());
        let partitions_w = layout_w.marks(&layout_w.starts);
        let mut pw = vec![1.0f64; n_long];
        let mut vw = vec![1.0f64; n_long];
        pw[0] = 1e308;
        vw[0] = 1e10; // price * volume = +Inf
        let pw_cells = layout_w.store(0, &pw);
        let vw_cells = layout_w.store(1, &vw);
        let rows_w = Rows {
            order: layout_w.order(),
            partitions: &partitions_w,
            peers: None,
            times: None,
            is_time_descending: None,
            range: None,
            failed: None,
            is_output_staged: false,
        };
        let mut maw = unsafe {
            MovingAverage::new(
                pw_cells,
                Some(vw_cells),
                Alpha::Fixed(0.5),
                layout_w.cells::<f64>(2),
                &rows_w,
                &allocator,
            )
        }
        .unwrap();
        run(&mut maw, &rows_w, &mut rng);
        let out_w = layout_w.load::<f64>(2);
        assert!(
            out_w[n_long - 1].is_infinite() && out_w[n_long - 1].is_sign_positive(),
            "parallel VWEMA turned +Inf into {}",
            out_w[n_long - 1]
        );

        // (b2) Parallel unweighted EMA non-finite reset matches serial Average::moved:
        // Row TASK - 1 overflows unweighted EMA to +Inf (`2.0 * f64::MAX`), then Task 1 resets on
        // the next finite value to 1.0 instead of propagating +Inf or NaN!
        let mut layout2 = Layout::new(Kind::Same, &[n], &mut rng, allocator.clone());
        let partitions2 = layout2.marks(&layout2.starts);
        let mut p2 = vec![1.0f64; n];
        p2[TASK - 1] = f64::MAX;
        let p_cells = layout2.store(0, &p2);
        let v_cells = layout2.store(1, &vec![1.0f64; n]);
        let rows2 = Rows {
            order: layout2.order(),
            partitions: &partitions2,
            peers: None,
            times: None,
            is_time_descending: None,
            range: None,
            failed: None,
            is_output_staged: false,
        };
        let mut ma2 = unsafe {
            MovingAverage::new(
                p_cells,
                None,
                Alpha::Fixed(2.0),
                layout2.cells::<f64>(2),
                &rows2,
                &allocator,
            )
        }
        .unwrap();
        run(&mut ma2, &rows2, &mut rng);
        let out2 = layout2.load::<f64>(2);
        let mut serial_ema = f64::NAN;
        let mut has_ema = false;
        for (idx, &price) in p2.iter().enumerate() {
            if has_ema && serial_ema.is_finite() {
                serial_ema = 2.0 * price + (1.0 - 2.0) * serial_ema;
            } else {
                serial_ema = price;
                has_ema = true;
            }
            assert_eq!(
                out2[idx].to_bits(),
                serial_ema.to_bits(),
                "parallel EMA diverged from serial at row {idx}: got {}, expected {}",
                out2[idx],
                serial_ema
            );
        }
        assert!(out2[TASK - 1].is_infinite());
        assert_eq!(out2[TASK], 1.0);
        assert_eq!(out2[n - 1], 1.0);

        // Sdt negative / NaN / Inf deviation rejected.
        for bad_dev in [-0.1f64, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let call = Call {
                family: Family::Sdt,
                args: &[SqlType::TIMESTAMP_MICRO, SqlType::DOUBLE],
                result: SqlType::BOOLEAN,
                frame: Frame::WHOLE,
                is_partitioned: false,
                is_ignoring_nulls: false,
                params: &[bad_dev.to_bits() as i64, 0],
                position: 0,
            };
            assert!(
                unsafe {
                    create(
                        call,
                        &[p_cells, v_cells],
                        layout2.cells::<u8>(2),
                        &rows2,
                        Tier::detect(),
                        &allocator,
                    )
                }
                .is_err(),
                "expected Sdt error for deviation {bad_dev}"
            );
        }
    }

    // [L2] WindowStream::new validates drivers in 1..=MAX_DRIVERS.
    {
        let kept = [Kept { column: 0, ty: SqlType::LONG, is_output: true }];
        let order = SpecOrder {
            keys: &[KeyDesc {
                column: 0,
                ty: SqlType::LONG.code(),
                flags: flags::DESC,
                ..KeyDesc::default()
            }],
            delivered_keys: 1,
            has_exact_peers: false,
        };
        let call = CallOver {
            family: Family::Count,
            args: &[],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        };
        let spec = Arc::new_in(
            WindowSpec::new(&[], &kept, &[order], &[call], None, &allocator).unwrap(),
            allocator.clone(),
        );
        assert!(WindowStream::new(spec.clone(), 0, 1024, &allocator).is_err());
        assert!(WindowStream::new(spec.clone(), (1 << 14) + 1, 1024, &allocator).is_err());
        assert!(WindowStream::new(spec, 1, 1024, &allocator).is_ok());
    }

    // Verify MovingStep stream creation still works with valid DOUBLE args.
    {
        let call = Call {
            family: Family::Ema,
            args: &[SqlType::DOUBLE],
            result: SqlType::DOUBLE,
            frame: Frame::RUNNING,
            is_partitioned: false,
            is_ignoring_nulls: false,
            params: &[0.25f64.to_bits() as i64, 0],
            position: 0,
        };
        assert!(create_step(call, false, Tier::detect(), &allocator).is_ok());
    }

    assert_eq!(state.tagged_used(), 0);
}

#[test]
fn review_a_h1_percentile_type_validation_and_a_h2_moving_alpha_gt_1() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());

    // [A-H1] Exact arg(0) and result SqlType validation for all percentile families in both
    // `create` (workers=1) and `create_for_workers(..., 4, ...)`.
    {
        let layout = Layout::new(Kind::Same, &[16], &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let arg_cells = layout.cells::<f64>(0);
        let res_cells = layout.cells::<f64>(1);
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
        let scalar_p = [0i64, 0, 0.5f64.to_bits() as i64];
        let list_p = [0i64, 1, 0.5f64.to_bits() as i64];
        let dec64 = SqlType::decimal(18, 2);
        let bad_cases = [
            // Wrong arg(0) types (all 8-byte non-DOUBLE rejected for CONT/Multi; non-LONG/DOUBLE for DISC).
            (
                Family::PercentileCont,
                SqlType::LONG,
                SqlType::DOUBLE,
                &scalar_p[..],
            ),
            (
                Family::PercentileCont,
                SqlType::TIMESTAMP_MICRO,
                SqlType::DOUBLE,
                &scalar_p[..],
            ),
            (
                Family::PercentileCont,
                SqlType::DATE,
                SqlType::DOUBLE,
                &scalar_p[..],
            ),
            (
                Family::PercentileCont,
                dec64,
                SqlType::DOUBLE,
                &scalar_p[..],
            ),
            (
                Family::MultiPercentileCont,
                SqlType::LONG,
                SqlType::double_array(1),
                &list_p[..],
            ),
            (
                Family::MultiPercentileCont,
                dec64,
                SqlType::double_array(1),
                &list_p[..],
            ),
            (
                Family::PercentileDisc,
                SqlType::TIMESTAMP_MICRO,
                SqlType::LONG,
                &scalar_p[..],
            ),
            (
                Family::PercentileDisc,
                SqlType::DATE,
                SqlType::LONG,
                &scalar_p[..],
            ),
            (Family::PercentileDisc, dec64, SqlType::LONG, &scalar_p[..]),
            (
                Family::MultiPercentileDisc,
                SqlType::LONG,
                SqlType::double_array(1),
                &list_p[..],
            ),
            // Wrong result types.
            (
                Family::PercentileCont,
                SqlType::DOUBLE,
                SqlType::LONG,
                &scalar_p[..],
            ),
            (
                Family::PercentileCont,
                SqlType::DOUBLE,
                SqlType::double_array(1),
                &scalar_p[..],
            ),
            (
                Family::PercentileDisc,
                SqlType::LONG,
                SqlType::DOUBLE,
                &scalar_p[..],
            ),
            (
                Family::PercentileDisc,
                SqlType::DOUBLE,
                SqlType::LONG,
                &scalar_p[..],
            ),
            (
                Family::MultiPercentileCont,
                SqlType::DOUBLE,
                SqlType::DOUBLE,
                &list_p[..],
            ),
            (
                Family::MultiPercentileCont,
                SqlType::DOUBLE,
                SqlType::double_array(2),
                &list_p[..],
            ),
            (
                Family::MultiPercentileDisc,
                SqlType::DOUBLE,
                SqlType::DOUBLE,
                &list_p[..],
            ),
            // Family vs percentiles.list mismatch.
            (
                Family::PercentileCont,
                SqlType::DOUBLE,
                SqlType::double_array(1),
                &list_p[..],
            ),
            (
                Family::PercentileDisc,
                SqlType::DOUBLE,
                SqlType::double_array(1),
                &list_p[..],
            ),
            (
                Family::MultiPercentileCont,
                SqlType::DOUBLE,
                SqlType::DOUBLE,
                &scalar_p[..],
            ),
            (
                Family::MultiPercentileDisc,
                SqlType::DOUBLE,
                SqlType::DOUBLE,
                &scalar_p[..],
            ),
        ];
        for (family, arg_ty, res_ty, params) in bad_cases {
            let call = Call {
                family,
                args: &[arg_ty],
                result: res_ty,
                frame: Frame::WHOLE,
                is_partitioned: false,
                is_ignoring_nulls: false,
                params,
                position: 0,
            };
            assert!(
                unsafe {
                    create(
                        call,
                        &[arg_cells],
                        res_cells,
                        &rows,
                        Tier::detect(),
                        &allocator,
                    )
                }
                .is_err(),
                "expected create Err for {family:?}({arg_ty}) -> {res_ty}"
            );
            assert!(
                unsafe {
                    create_for_workers(
                        call,
                        &[arg_cells],
                        res_cells,
                        &rows,
                        Tier::detect(),
                        4,
                        &allocator,
                    )
                }
                .is_err(),
                "expected create_for_workers Err for {family:?}({arg_ty}) -> {res_ty}"
            );
        }
    }

    // [A-H2.1] Unweighted parallel EMA with 1 < alpha <= 2 where p[TASK] = f64::MAX triggers
    // `has_reset` inside Task 1 (both with finite `before` and with non-finite `before = +Inf`).
    for (label, overflow_before) in [("finite_before", false), ("inf_before", true)] {
        let n = 3 * TASK + 10;
        let alpha = 1.5f64;
        let mut p = vec![2.0f64; n];
        if overflow_before {
            p[TASK - 1] = f64::MAX; // Task 0 ends with +Inf -> Task 1 sees !before.prices.is_finite()
        }
        p[TASK] = f64::MAX; // Task 1 row 0 overflows 1.5 * f64::MAX -> +Inf when finite_before!
        p[TASK + 1] = 3.0;
        p[TASK + 2] = 5.0;
        p[2 * TASK] = 7.0;

        let mut layout = Layout::new(Kind::Same, &[n], &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let p_cells = layout.store(0, &p);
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
        let mut ma = unsafe {
            MovingAverage::new(
                p_cells,
                None,
                Alpha::Fixed(alpha),
                layout.cells::<f64>(1),
                &rows,
                &allocator,
            )
        }
        .unwrap();
        run(&mut ma, &rows, &mut rng);
        let got = layout.load::<f64>(1);

        let mut serial = f64::NAN;
        let mut is_set = false;
        for (i, &price) in p.iter().enumerate() {
            if is_set && serial.is_finite() {
                serial = alpha * price + (1.0 - alpha) * serial;
            } else {
                serial = price;
                is_set = true;
            }
            assert_eq!(
                got[i].to_bits(),
                serial.to_bits(),
                "[{label}] EMA diverged at row {i}: got={}, serial={serial}",
                got[i]
            );
        }
    }

    // [A-H2.2] Weighted VWEMA with single-task scale underflow to BOTH -0.0 (alpha = 1.05,
    // 255 counted rows in Task 1 -> (-0.05)^255 == -0.0) and +0.0 (alpha = 0.95, 256 counted
    // rows -> 0.05^256 == +0.0), genuinely executing moving.rs `if self.scale == 0.0` + `copysign`!
    {
        // Prove at runtime that Task 1's per-task scale genuinely underflows to -0.0 / +0.0.
        let neg_scale = (1.0 - 1.05_f64).powi((TASK - 1) as i32);
        assert!(
            neg_scale == 0.0 && neg_scale.is_sign_negative(),
            "expected (-0.05)^255 to underflow to -0.0, got {neg_scale:?}"
        );
        let pos_scale = (1.0 - 0.95_f64).powi(TASK as i32);
        assert!(
            pos_scale == 0.0 && !pos_scale.is_sign_negative(),
            "expected (+0.05)^256 to underflow to +0.0, got {pos_scale:?}"
        );

        let n = 3 * TASK; // 768 rows across 3 tasks
        for &(label, alpha, nan_at_task1) in &[
            ("vwema_neg_zero_scale_flip", 1.05_f64, true),
            ("vwema_pos_zero_scale_keep", 0.95_f64, false),
        ] {
            let mut p = vec![1.0f64; n];
            let mut v = vec![1.0f64; n];
            p[0] = 1e308;
            v[0] = 1e10; // price * vol = +Inf on row 0
            if nan_at_task1 {
                // Skipping row TASK leaves exactly TASK - 1 = 255 (odd!) finite rows in Task 1,
                // so Task 1's Change::scale == (-0.05)^255 == -0.0!
                p[TASK] = f64::NAN;
            }
            let mut layout = Layout::new(Kind::Same, &[n], &mut rng, allocator.clone());
            let partitions = layout.marks(&layout.starts);
            let p_cells = layout.store(0, &p);
            let v_cells = layout.store(1, &v);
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
            let mut ma = unsafe {
                MovingAverage::new(
                    p_cells,
                    Some(v_cells),
                    Alpha::Fixed(alpha),
                    layout.cells::<f64>(2),
                    &rows,
                    &allocator,
                )
            }
            .unwrap();
            run(&mut ma, &rows, &mut rng);
            let got = layout.load::<f64>(2);

            let mut sp = 0.0f64;
            let mut sv = 0.0f64;
            let mut is_set = false;
            for i in 0..n {
                if p[i].is_finite() && v[i].is_finite() {
                    if is_set {
                        sp = alpha * p[i] * v[i] + (1.0 - alpha) * sp;
                        sv = alpha * v[i] + (1.0 - alpha) * sv;
                    } else {
                        sp = p[i] * v[i];
                        sv = v[i];
                        is_set = true;
                    }
                }
                let expected = if is_set { sp / sv } else { f64::NAN };
                assert_eq!(
                    got[i].is_infinite(),
                    expected.is_infinite(),
                    "[{label}] infinity mismatch at row {i}: got={}, expected={expected}",
                    got[i]
                );
                assert_eq!(
                    got[i].is_sign_negative(),
                    expected.is_sign_negative(),
                    "[{label}] sign mismatch at row {i}: got={}, expected={expected}",
                    got[i]
                );
            }
            // Specifically verify Task 2 start (row 2 * TASK) flipped sign under -0.0 scale:
            // Task 0 has 255 finite updates after row 0 -> -Inf; Task 1 has 255 -> +Inf;
            // row 2 * TASK applies 1 more (-0.05) -> -Inf!
            if nan_at_task1 {
                assert!(got[2 * TASK].is_infinite() && got[2 * TASK].is_sign_negative());
                assert!(got[2 * TASK + 1].is_infinite() && !got[2 * TASK + 1].is_sign_negative());
            } else {
                assert!(got[2 * TASK].is_infinite() && !got[2 * TASK].is_sign_negative());
            }
        }
    }

    // [C1] Additional negative checks: Alpha::Fixed(±Inf), MovingStep missing volume,
    // MovingAverage::new Decaying with times: None.
    {
        let layout = Layout::new(Kind::Same, &[8], &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let cells = layout.cells::<f64>(0);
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
        for bad_alpha in [f64::INFINITY, f64::NEG_INFINITY] {
            let call = Call {
                family: Family::Ema,
                args: &[SqlType::DOUBLE],
                result: SqlType::DOUBLE,
                frame: Frame::RUNNING,
                is_partitioned: false,
                is_ignoring_nulls: false,
                params: &[bad_alpha.to_bits() as i64, 0],
                position: 0,
            };
            assert!(
                unsafe { create(call, &[cells], cells, &rows, Tier::detect(), &allocator) }
                    .is_err()
            );
            assert!(create_step(call, false, Tier::detect(), &allocator).is_err());
        }
        // MovingStep weighted with missing volume argument returns Err.
        let mut wstep = MovingStep::new(Alpha::Fixed(0.5), true, Buffer::new(allocator.clone()));
        let mut state_buf = [0u8; 64];
        unsafe { wstep.begin(state_buf.as_mut_ptr()) };
        let batch = Batch {
            rows: 1,
            arguments: &[cells], // only 1 arg, missing volume!
            results: layout.cells::<f64>(1),
            states: States::One(state_buf.as_mut_ptr() as usize),
            times: None,
            is_first_peer: &[],
            failed: None,
        };
        assert!(unsafe { wstep.run(&batch) }.is_err());

        // MovingAverage::new Decaying with times: None returns Err.
        assert!(unsafe {
            MovingAverage::new(
                cells,
                None,
                Alpha::Decaying(10.0),
                layout.cells::<f64>(1),
                &rows,
                &allocator,
            )
        }
        .is_err());
    }

    assert_eq!(state.tagged_used(), 0);
}

#[test]
fn review_b_level2_marks_frame_edges_and_values_types() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());

    // 1. [B-M4] Level-2 Marks hierarchy with production-shaped SUMMARY_WORDS = 16 (TASK_WORDS = 1024,
    // 65,536 rows per task, 3 tasks = 196,608 rows, including an all-zero middle task & >4096 gaps).
    {
        const TW: usize = 1024;
        const SW: usize = 16;
        const TASKS: usize = 3;
        const LEN: usize = TASKS * TW * 64; // 196_608
        let set_bits = [
            0usize,
            63,
            64,
            4_095,
            4_096,
            8_191,
            8_192,
            65_535,
            // Entire Task 1 (65_536..131_072) left ALL ZERO to exercise Level-2 task skip!
            131_072,
            131_072 + 4_096 * 7 + 33,
            LEN - 1,
        ];
        let mut words = vec![0u64; TASKS * TW];
        let mut summaries = vec![0u64; TASKS * SW];
        let mut task_masks = vec![0u16; TASKS];
        for &bit in &set_bits {
            let w = bit / 64;
            words[w] |= 1u64 << (bit % 64);
            let t = w / TW;
            let local_w = w % TW;
            let s = local_w / 64;
            summaries[t * SW + s] |= 1u64 << (local_w % 64);
            task_masks[t] |= 1u16 << s;
        }
        let mut next_by_task = vec![NONE; TASKS + 1];
        for t in (0..TASKS).rev() {
            next_by_task[t] = if task_masks[t] != 0 {
                let g = task_masks[t].trailing_zeros() as usize;
                let w = t * TW + g * 64 + summaries[t * SW + g].trailing_zeros() as usize;
                w * 64 + words[w].trailing_zeros() as usize
            } else {
                next_by_task[t + 1]
            };
        }
        let mut last_by_task = vec![NONE; TASKS + 1];
        for t in 0..TASKS {
            last_by_task[t + 1] = if task_masks[t] != 0 {
                let g = (u16::BITS - 1 - task_masks[t].leading_zeros()) as usize;
                let w = t * TW + g * 64 + (63 - summaries[t * SW + g].leading_zeros() as usize);
                w * 64 + (63 - words[w].leading_zeros() as usize)
            } else {
                last_by_task[t]
            };
        }
        let probes = [
            0usize,
            1,
            62,
            63,
            64,
            65,
            2_000,
            4_095,
            4_096,
            4_097,
            8_191,
            8_192,
            30_000,
            65_535,
            65_536,
            90_000,
            131_071,
            131_072,
            131_073,
            131_072 + 4_096 * 7 + 32,
            131_072 + 4_096 * 7 + 33,
            131_072 + 4_096 * 7 + 34,
            LEN - 1,
            LEN,
        ];
        for &pos in &probes {
            let exp_next = set_bits.iter().copied().find(|&b| b >= pos).unwrap_or(NONE);
            let got_next = next_in_hierarchy::<TW, SW>(
                LEN,
                &words,
                &summaries,
                &task_masks,
                &next_by_task,
                pos,
            );
            assert_eq!(got_next, exp_next, "Level-2 next({pos})");

            let exp_last = set_bits
                .iter()
                .copied()
                .rev()
                .find(|&b| b < pos)
                .unwrap_or(NONE);
            let got_last = last_before_in_hierarchy::<TW, SW>(
                LEN,
                &words,
                &summaries,
                &task_masks,
                &last_by_task,
                pos,
            );
            assert_eq!(got_last, exp_last, "Level-2 last_before({pos})");
        }
    }

    // 2. [Part B frame.rs gaps] Multi-partition Path B2 across NULL_TIME, SIMD-length
    // distance=i64::MAX & distance=0, boundary sizes 0,1,7,8,9,15,16,17,63,64,65, >64-row
    // ASC NULLS LAST & DESC NULLS FIRST, and RANGE EXCLUDE CURRENT ROW + empty frames.
    {
        let tiers = [Tier::detect(), Tier::new(Isa::Scalar).unwrap()];

        // 2a. Multi-partition across NULL_TIME boundary (each partition >= 32 rows to hit SIMD).
        let p0: Vec<i64> = (0..32).map(|i| i * 10).chain([i64::MIN; 8]).collect();
        let p1: Vec<i64> = [i64::MIN; 8]
            .into_iter()
            .chain((0..32).map(|i| 1_000 + i * 5))
            .collect();
        let p2: Vec<i64> = vec![i64::MIN; 24];
        let lengths = [p0.len(), p1.len(), p2.len()];
        let times: Vec<i64> = p0.into_iter().chain(p1).chain(p2).collect();
        let frame = Frame::from_legacy(true, -25, 0, false).unwrap();
        let mut layout = Layout::new(Kind::Same, &lengths, &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let time_cells = layout.store(0, &times);
        let rows = Rows {
            order: layout.order(),
            partitions: &partitions,
            peers: None,
            times: Some(time_cells),
            is_time_descending: Some(false),
            range: None,
            failed: None,
            is_output_staged: false,
        };
        let mut exp_from = vec![0usize; times.len()];
        let mut exp_to = vec![0usize; times.len()];
        let mut off = 0;
        for &l in &lengths {
            let (ef, et) = ref_range_bounds(&times, off, off + l, frame, false);
            exp_from[off..off + l].copy_from_slice(&ef);
            exp_to[off..off + l].copy_from_slice(&et);
            off += l;
        }
        for tier in tiers {
            let mut got_from = vec![0usize; times.len()];
            let mut got_to = vec![0usize; times.len()];
            let mut frames = Frames::new(&rows, tier, &allocator);
            for piece in pieces(0..times.len()) {
                let (f, t) = unsafe { frames.of(frame, &piece) }.unwrap();
                got_from[piece.clone()].copy_from_slice(f);
                got_to[piece].copy_from_slice(t);
            }
            assert_eq!(
                got_from, exp_from,
                "multi-part NULL_TIME from tier={tier:?}"
            );
            assert_eq!(got_to, exp_to, "multi-part NULL_TIME to tier={tier:?}");
        }

        // 2b. Boundary sizes 0,1,7,8,9,15,16,17,63,64,65 with distance = 0, -25, and -i64::MAX
        // plus >64-row ASC NULLS LAST and DESC NULLS FIRST.
        for &sz in &[0usize, 1, 7, 8, 9, 15, 16, 17, 63, 64, 65, 100] {
            for is_desc in [false, true] {
                let ts: Vec<i64> = if sz == 100 {
                    if is_desc {
                        [i64::MIN; 20]
                            .into_iter()
                            .chain((0..80i64).rev().map(|i| i * 10 - 500))
                            .collect()
                    } else {
                        (0..80i64)
                            .map(|i| i * 10 - 500)
                            .chain([i64::MIN; 20])
                            .collect()
                    }
                } else if is_desc {
                    (0..sz as i64).rev().map(|i| (i / 2) * 10).collect()
                } else {
                    (0..sz as i64).map(|i| (i / 2) * 10).collect()
                };
                assert!(Frame::from_legacy(true, -5, -10, false)
                    .unwrap()
                    .is_statically_empty());
                for f in [
                    Frame::from_legacy(true, 0, 0, false).unwrap(),
                    Frame::from_legacy(true, -1, -1, false).unwrap(), // empty on stride-10 ts (RANGE 1 PRECEDING EXCLUDE CURRENT ROW)
                    Frame::from_legacy(true, -25, 0, false).unwrap(),
                    Frame::from_legacy(true, -i64::MAX, 0, false).unwrap(),
                    Frame::from_legacy(true, -15, -12, false).unwrap(), // empty frames (from == to) on stride-10 ts
                    Frame::from_legacy(true, -25, -1, false).unwrap(), // RANGE 25 PRECEDING EXCLUDE CURRENT ROW
                ] {
                    let lens = if sz == 0 { vec![] } else { vec![sz] };
                    let mut layout = Layout::new(Kind::Same, &lens, &mut rng, allocator.clone());
                    let partitions = layout.marks(&layout.starts);
                    let tc = layout.store(0, &ts);
                    let rows = Rows {
                        order: layout.order(),
                        partitions: &partitions,
                        peers: None,
                        times: Some(tc),
                        is_time_descending: Some(is_desc),
                        range: None,
                        failed: None,
                        is_output_staged: false,
                    };
                    let mut scalar_from = vec![0usize; sz];
                    let mut scalar_to = vec![0usize; sz];
                    let mut simd_from = vec![0usize; sz];
                    let mut simd_to = vec![0usize; sz];
                    for (tier, dst_f, dst_t) in [
                        (
                            Tier::new(Isa::Scalar).unwrap(),
                            &mut scalar_from,
                            &mut scalar_to,
                        ),
                        (Tier::detect(), &mut simd_from, &mut simd_to),
                    ] {
                        let mut frames = Frames::new(&rows, tier, &allocator);
                        for piece in pieces(0..sz) {
                            let (fl, tl) = unsafe { frames.of(f, &piece) }.unwrap();
                            dst_f[piece.clone()].copy_from_slice(fl);
                            dst_t[piece].copy_from_slice(tl);
                        }
                    }
                    assert_eq!(
                        simd_from, scalar_from,
                        "sz={sz} desc={is_desc} f={f:?} from"
                    );
                    assert_eq!(simd_to, scalar_to, "sz={sz} desc={is_desc} f={f:?} to");
                }
            }
        }
    }

    // 3. [Part B values.rs gaps] All IGNORE NULLS types (INT/SYMBOL/DECIMAL32, LONG/TIMESTAMP/
    // DATE/DECIMAL64, DECIMAL8/16/128/256), FailedCells propagation, Missing::Own/OwnAfterFirst,
    // and frame.hi > 0 (FOLLOWING).
    {
        let n = 150usize;
        // 3a. i32-backed types: INT, SYMBOL, DECIMAL32.
        let i32_vals: Vec<i32> = (0..n)
            .map(|i| if i % 5 == 0 { i32::MIN } else { i as i32 - 50 })
            .collect();
        for ty in [SqlType::INT, SqlType::SYMBOL, SqlType::decimal(9, 2)] {
            for kind in [Kind::Same, Kind::Narrow] {
                let mut layout = Layout::new(kind, &[n], &mut rng, allocator.clone());
                let partitions = layout.marks(&layout.starts);
                let cells = layout.store(0, &i32_vals);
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
                // Test BOTH PRECEDING and FOLLOWING (hi > 0)!
                let f = Frame::from_legacy(false, -3, 5, false).unwrap();
                let mut func = unsafe {
                    Values::new(
                        Pick::Last(f),
                        true,
                        Missing::Null,
                        ty,
                        cells,
                        layout.cells::<i32>(1),
                        &rows,
                        Tier::detect(),
                        &allocator,
                    )
                }
                .unwrap();
                run(&mut func, &rows, &mut rng);
                let out = layout.load::<i32>(1);
                for (pos, &actual) in out.iter().enumerate() {
                    let lo = pos.saturating_sub(3);
                    let hi = (pos + 6).min(n);
                    let expected = (lo..hi)
                        .rev()
                        .find(|&p| i32_vals[p] != i32::MIN)
                        .map_or(i32::MIN, |p| i32_vals[p]);
                    assert_eq!(actual, expected, "{ty} kind={kind:?} pos={pos}");
                }
            }
        }

        // 3b. i64-backed types: LONG, TIMESTAMP_MICRO, DATE, DECIMAL64.
        let i64_vals: Vec<i64> = (0..n)
            .map(|i| {
                if i % 4 == 0 {
                    i64::MIN
                } else {
                    (i as i64) * 100 - 5_000
                }
            })
            .collect();
        for ty in [
            SqlType::LONG,
            SqlType::TIMESTAMP_MICRO,
            SqlType::DATE,
            SqlType::decimal(18, 4),
        ] {
            for kind in [Kind::Same, Kind::Narrow] {
                let mut layout = Layout::new(kind, &[n], &mut rng, allocator.clone());
                let partitions = layout.marks(&layout.starts);
                let cells = layout.store(0, &i64_vals);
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
                let f = Frame::from_legacy(false, 0, 7, false).unwrap();
                let mut func = unsafe {
                    Values::new(
                        Pick::Nth(0, f),
                        true,
                        Missing::Null,
                        ty,
                        cells,
                        layout.cells::<i64>(1),
                        &rows,
                        Tier::detect(),
                        &allocator,
                    )
                }
                .unwrap();
                run(&mut func, &rows, &mut rng);
                let out = layout.load::<i64>(1);
                for (pos, &actual) in out.iter().enumerate() {
                    let hi = (pos + 8).min(n);
                    let expected = (pos..hi)
                        .find(|&p| i64_vals[p] != i64::MIN)
                        .map_or(i64::MIN, |p| i64_vals[p]);
                    assert_eq!(actual, expected, "{ty} kind={kind:?} pos={pos}");
                }
            }
        }

        // 3c. Decimal8, Decimal16, Decimal128, Decimal256 IGNORE NULLS.
        {
            let d8: Vec<i8> = (0..80)
                .map(|i| if i % 3 == 0 { i8::MIN } else { i as i8 })
                .collect();
            let mut layout = Layout::new(Kind::Same, &[80], &mut rng, allocator.clone());
            let partitions = layout.marks(&layout.starts);
            let cells = layout.store(0, &d8);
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
            let mut f8 = unsafe {
                Values::new(
                    Pick::Nth(0, Frame::RUNNING),
                    true,
                    Missing::Null,
                    SqlType::decimal(2, 0),
                    cells,
                    layout.cells::<i8>(1),
                    &rows,
                    Tier::detect(),
                    &allocator,
                )
            }
            .unwrap();
            run(&mut f8, &rows, &mut rng);
            let o8 = layout.load::<i8>(1);
            assert_eq!(o8[0], i8::MIN);
            assert_eq!(o8[1], 1);
            assert_eq!(o8[79], 1);

            let d16: Vec<i16> = (0..80)
                .map(|i| if i % 3 == 0 { i16::MIN } else { i as i16 })
                .collect();
            let mut layout = Layout::new(Kind::Same, &[80], &mut rng, allocator.clone());
            let partitions = layout.marks(&layout.starts);
            let cells = layout.store(0, &d16);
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
            let mut f16 = unsafe {
                Values::new(
                    Pick::Last(Frame::RUNNING),
                    true,
                    Missing::Null,
                    SqlType::decimal(4, 1),
                    cells,
                    layout.cells::<i16>(1),
                    &rows,
                    Tier::detect(),
                    &allocator,
                )
            }
            .unwrap();
            run(&mut f16, &rows, &mut rng);
            let o16 = layout.load::<i16>(1);
            assert_eq!(o16[0], i16::MIN);
            assert_eq!(o16[79], 79);

            let null128 = Decimal128([i64::MIN as u64, 0]);
            let d128: Vec<Decimal128> = (0..80)
                .map(|i| {
                    if i % 4 == 0 {
                        null128
                    } else {
                        Decimal128([0, i as u64])
                    }
                })
                .collect();
            let mut layout = Layout::new(Kind::Same, &[80], &mut rng, allocator.clone());
            let partitions = layout.marks(&layout.starts);
            let cells = layout.store(0, &d128);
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
            let mut f128 = unsafe {
                Values::new(
                    Pick::Last(Frame::WHOLE),
                    true,
                    Missing::Null,
                    SqlType::decimal(30, 2),
                    cells,
                    layout.cells::<Decimal128>(1),
                    &rows,
                    Tier::detect(),
                    &allocator,
                )
            }
            .unwrap();
            run(&mut f128, &rows, &mut rng);
            let o128 = layout.load::<Decimal128>(1);
            assert_eq!(o128[0].0[1], 79);

            let null256 = Decimal256([i64::MIN as u64, 0, 0, 0]);
            let d256: Vec<Decimal256> = (0..80)
                .map(|i| {
                    if i % 4 == 0 {
                        null256
                    } else {
                        Decimal256([0, 0, 0, i as u64])
                    }
                })
                .collect();
            let mut layout = Layout::new(Kind::Same, &[80], &mut rng, allocator.clone());
            let partitions = layout.marks(&layout.starts);
            let cells = layout.store(0, &d256);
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
            let mut f256 = unsafe {
                Values::new(
                    Pick::Nth(0, Frame::WHOLE),
                    true,
                    Missing::Null,
                    SqlType::decimal(50, 2),
                    cells,
                    layout.cells::<Decimal256>(1),
                    &rows,
                    Tier::detect(),
                    &allocator,
                )
            }
            .unwrap();
            run(&mut f256, &rows, &mut rng);
            let o256 = layout.load::<Decimal256>(1);
            assert_eq!(o256[0].0[3], 1);
        }

        // 3d. FailedCells propagation + Missing::Own / Missing::OwnAfterFirst (all-±Inf partition).
        {
            let inf_vals: Vec<f64> = (0..80)
                .map(|i| {
                    if i % 2 == 0 {
                        f64::INFINITY
                    } else {
                        f64::NEG_INFINITY
                    }
                })
                .collect();
            let mut layout = Layout::new(Kind::Same, &[80], &mut rng, allocator.clone());
            let partitions = layout.marks(&layout.starts);
            let cells = layout.store(0, &inf_vals);
            let err_msg = *b"boom";
            let cell_err = CellError {
                kind: crate::kernel::expr::errors::ErrorKind::Message as u16,
                position: 12,
                data: err_msg.as_ptr() as u64,
                data_size: err_msg.len() as u32,
                ..CellError::default()
            };
            let mut failed = FailedCells::new(&allocator);
            failed
                .push(cells.failed(layout.order().row(5), cell_err))
                .unwrap();
            failed.sort();
            let rows_with_err = Rows {
                order: layout.order(),
                partitions: &partitions,
                peers: None,
                times: None,
                is_time_descending: None,
                range: None,
                failed: Some(&failed),
                is_output_staged: false,
            };
            // Failed cell at pos 5 must be marked non-null in Marks and propagate to rows 5..80!
            let mut f_err = unsafe {
                Values::new(
                    Pick::Last(Frame::RUNNING),
                    true,
                    Missing::Null,
                    SqlType::DOUBLE,
                    cells,
                    layout.cells::<f64>(1),
                    &rows_with_err,
                    Tier::detect(),
                    &allocator,
                )
            }
            .unwrap();
            run(&mut f_err, &rows_with_err, &mut rng);
            let mut out_err = FailedCells::new(&allocator);
            f_err.failures().unwrap().move_to(0, &mut out_err).unwrap();
            out_err.sort();
            for pos in 0..5 {
                assert!(out_err
                    .find(rows_with_err.order.row(pos) as u64, 0)
                    .is_none());
            }
            for pos in 5..80 {
                assert!(out_err
                    .find(rows_with_err.order.row(pos) as u64, 0)
                    .is_some());
            }

            // Missing::Own and Missing::OwnAfterFirst over all-±Inf values (no failed cells).
            let rows_plain = Rows {
                order: layout.order(),
                partitions: &partitions,
                peers: None,
                times: None,
                is_time_descending: None,
                range: None,
                failed: None,
                is_output_staged: false,
            };
            for missing in [Missing::Own, Missing::OwnAfterFirst] {
                let mut fm = unsafe {
                    Values::new(
                        Pick::Last(Frame::RUNNING),
                        true,
                        missing,
                        SqlType::DOUBLE,
                        cells,
                        layout.cells::<f64>(1),
                        &rows_plain,
                        Tier::detect(),
                        &allocator,
                    )
                }
                .unwrap();
                run(&mut fm, &rows_plain, &mut rng);
                let out = layout.load::<f64>(1);
                for (pos, &actual) in out.iter().enumerate() {
                    if matches!(missing, Missing::OwnAfterFirst) && pos == 0 {
                        assert!(actual.is_nan(), "OwnAfterFirst row 0 should be NaN");
                    } else {
                        assert_eq!(
                            actual.to_bits(),
                            inf_vals[pos].to_bits(),
                            "{missing:?} pos {pos}"
                        );
                    }
                }
            }
        }
    }

    assert_eq!(state.tagged_used(), 0);
}

/// [C1] StoredWindow (`create`) vs WindowStream (`create_step`) bit-exact parity for RANGE frames
/// under both NULLS FIRST & NULLS LAST, ASC & DESC, with `NULL_TIME` (`i64::MIN`), `i64::MIN + 5`,
/// `i64::MAX`, `RANGE BETWEEN 10 PRECEDING AND CURRENT ROW`,
/// `RANGE BETWEEN UNBOUNDED PRECEDING AND 5 PRECEDING`, `RANGE BETWEEN 10 PRECEDING AND 5 PRECEDING`,
/// and max-distance `RANGE`, across aggregates (`SUM`, `COUNT`) and value functions
/// (`FIRST_VALUE`, `LAST_VALUE` with and without `IGNORE NULLS`).
#[test]
fn c1_window_stream_vs_stored_range_null_time_parity() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(0xC1_0001);

    // Carefully crafted timestamp sequences covering NULLS FIRST, NULLS LAST, ASC, DESC, and
    // i64 boundary values (`i64::MIN + 1`, `i64::MIN + 5`, `0`, `i64::MAX - 5`, `i64::MAX`).
    let sequences: [(&str, bool, Vec<i64>); 4] = [
        (
            "asc_nulls_first",
            false,
            vec![
                i64::MIN,
                i64::MIN,
                i64::MIN + 1,
                i64::MIN + 5,
                i64::MIN + 8,
                i64::MIN + 15,
                -5,
                0,
                5,
                10,
                15,
                25,
                i64::MAX - 8,
                i64::MAX - 5,
                i64::MAX,
            ],
        ),
        (
            "asc_nulls_last",
            false,
            vec![
                i64::MIN + 1,
                i64::MIN + 5,
                i64::MIN + 12,
                -10,
                -5,
                0,
                5,
                10,
                10,
                20,
                i64::MAX - 5,
                i64::MAX,
                i64::MIN,
                i64::MIN,
                i64::MIN,
            ],
        ),
        (
            "desc_nulls_first",
            true,
            vec![
                i64::MIN,
                i64::MIN,
                i64::MAX,
                i64::MAX - 5,
                i64::MAX - 12,
                20,
                15,
                10,
                5,
                0,
                -5,
                i64::MIN + 15,
                i64::MIN + 8,
                i64::MIN + 5,
                i64::MIN + 1,
            ],
        ),
        (
            "desc_nulls_last",
            true,
            vec![
                i64::MAX,
                i64::MAX - 5,
                20,
                10,
                10,
                5,
                0,
                -5,
                i64::MIN + 12,
                i64::MIN + 5,
                i64::MIN + 1,
                i64::MIN,
                i64::MIN,
            ],
        ),
    ];

    let frames = [
        (
            "10_to_curr",
            Frame::from_legacy(true, -10, 0, false).unwrap(),
        ),
        (
            "unbounded_to_5_pre",
            Frame::from_legacy(true, UNBOUNDED_PRECEDING, -5, false).unwrap(),
        ),
        (
            "10_to_5_pre",
            Frame::from_legacy(true, -10, -5, false).unwrap(),
        ),
        (
            "max_dist_to_curr",
            Frame::from_legacy(true, i64::MIN + 1, 0, false).unwrap(),
        ),
        (
            "unbounded_to_max_pre",
            Frame::from_legacy(true, UNBOUNDED_PRECEDING, i64::MIN + 1, false).unwrap(),
        ),
    ];

    let specs = [
        (
            "sum_f64",
            Family::Sum,
            SqlType::DOUBLE,
            SqlType::DOUBLE,
            false,
        ),
        (
            "count_f64",
            Family::Count,
            SqlType::DOUBLE,
            SqlType::LONG,
            false,
        ),
        (
            "first_val",
            Family::FirstValue,
            SqlType::DOUBLE,
            SqlType::DOUBLE,
            false,
        ),
        (
            "last_val",
            Family::LastValue,
            SqlType::DOUBLE,
            SqlType::DOUBLE,
            false,
        ),
        (
            "first_ign",
            Family::FirstValue,
            SqlType::DOUBLE,
            SqlType::DOUBLE,
            true,
        ),
        (
            "last_ign",
            Family::LastValue,
            SqlType::DOUBLE,
            SqlType::DOUBLE,
            true,
        ),
    ];

    for (seq_name, is_desc, times) in &sequences {
        let n = times.len();
        // Mix finite values and NaNs so IGNORE NULLS and COUNT/SUM are all exercised.
        let vals: Vec<f64> = (0..n)
            .map(|i| {
                if i % 4 == 1 {
                    f64::NAN
                } else {
                    (i as f64 + 1.0) * 10.0
                }
            })
            .collect();

        for (frame_name, frame) in &frames {
            for &(call_name, family, arg_ty, res_ty, is_ignoring_nulls) in &specs {
                let call = Call {
                    family,
                    args: &[arg_ty],
                    result: res_ty,
                    frame: *frame,
                    is_partitioned: false,
                    is_ignoring_nulls,
                    params: &[],
                    position: 0,
                };

                // 1) StoredWindow evaluation (`create`)
                let mut stored_layout = Layout::new(Kind::Same, &[n], &mut rng, allocator.clone());
                let partitions = stored_layout.marks(&stored_layout.starts);
                let arg_cells = stored_layout.store(0, &vals);
                let time_cells = stored_layout.store(2, times);
                let res_cells = stored_layout.cells::<u64>(1);
                let rows = Rows {
                    order: stored_layout.order(),
                    partitions: &partitions,
                    peers: None,
                    times: Some(time_cells),
                    is_time_descending: Some(*is_desc),
                    range: None,
                    failed: None,
                    is_output_staged: false,
                };
                let mut func = unsafe {
                    create(
                        call,
                        &[arg_cells],
                        res_cells,
                        &rows,
                        Tier::detect(),
                        &allocator,
                    )
                }
                .unwrap();
                run(&mut *func, &rows, &mut rng);
                let stored_out = stored_layout.load::<u64>(1);

                // 2) WindowStream evaluation (`create_step`) in 2 batches to test cross-batch state
                let mut step = create_step(call, true, Tier::detect(), &allocator).unwrap();
                let state_words = step.state_size().div_ceil(8).max(1);
                let mut step_state = vec![0u64; state_words];
                unsafe { step.begin(step_state.as_mut_ptr().cast()) };

                let mut stream_out = vec![0u64; n];
                let split = n / 2;
                for chunk in [0..split, split..n] {
                    if chunk.is_empty() {
                        continue;
                    }
                    let batch_args = [Cells::column(
                        vals[chunk.clone()].as_ptr() as u64,
                        size_of::<f64>(),
                    )];
                    let batch = Batch {
                        rows: chunk.len(),
                        states: States::One(step_state.as_mut_ptr() as usize),
                        is_first_peer: &[],
                        times: Some(Cells::column(
                            times[chunk.clone()].as_ptr() as u64,
                            size_of::<i64>(),
                        )),
                        arguments: &batch_args,
                        results: Cells::column(
                            stream_out[chunk.clone()].as_mut_ptr() as u64,
                            size_of::<u64>(),
                        ),
                        failed: None,
                    };
                    unsafe { step.run(&batch) }.unwrap();
                }

                for i in 0..n {
                    let match_ok = if res_ty == SqlType::DOUBLE {
                        let a = f64::from_bits(stored_out[i]);
                        let b = f64::from_bits(stream_out[i]);
                        (a.is_nan() && b.is_nan()) || a.to_bits() == b.to_bits()
                    } else {
                        stored_out[i] == stream_out[i]
                    };
                    assert!(
                        match_ok,
                        "C1 parity mismatch seq={seq_name} frame={frame_name} call={call_name} row={i} (ts={}): stored={:#x} stream={:#x}",
                        times[i],
                        stored_out[i],
                        stream_out[i]
                    );
                }
            }
        }
    }
    assert_eq!(state.tagged_used(), 0);
}

/// [M2] `count(CHAR)` must NOT count `'\0'` (`Char(0)`) NULLs in StoredWindow, WindowStream, or Total.
#[test]
fn m2_count_char_excludes_zero_nulls_everywhere() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(0xC2_0002);

    let chars = [
        Char(0),
        Char(b'A' as u16),
        Char(0),
        Char(b'Z' as u16),
        Char(1),
        Char(0),
        Char(u16::MAX),
    ];
    let n = chars.len();
    let expected_running = [0i64, 1, 1, 2, 3, 3, 4];
    let expected_whole = [4i64; 7];

    // 1) StoredWindow running + whole
    for (frame, expected) in [
        (Frame::RUNNING, &expected_running[..]),
        (Frame::WHOLE, &expected_whole[..]),
    ] {
        let mut layout = Layout::new(Kind::Same, &[n], &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let arg_cells = layout.store(0, &chars);
        let res_cells = layout.cells::<i64>(1);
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
        let call = Call {
            family: Family::Count,
            args: &[SqlType::CHAR],
            result: SqlType::LONG,
            frame,
            is_partitioned: false,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
        };
        let mut func = unsafe {
            create(
                call,
                &[arg_cells],
                res_cells,
                &rows,
                Tier::detect(),
                &allocator,
            )
        }
        .unwrap();
        run(&mut *func, &rows, &mut rng);
        assert_eq!(layout.load::<i64>(1), expected);
    }

    // 2) WindowStream running
    {
        let call = Call {
            family: Family::Count,
            args: &[SqlType::CHAR],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_partitioned: false,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
        };
        let mut step = create_step(call, false, Tier::detect(), &allocator).unwrap();
        let mut step_state = vec![0u64; step.state_size().div_ceil(8).max(1)];
        unsafe { step.begin(step_state.as_mut_ptr().cast()) };
        let mut out = vec![0i64; n];
        let batch_args = [Cells::column(chars.as_ptr() as u64, size_of::<Char>())];
        let batch = Batch {
            rows: n,
            states: States::One(step_state.as_mut_ptr() as usize),
            is_first_peer: &[],
            times: None,
            arguments: &batch_args,
            results: Cells::column(out.as_mut_ptr() as u64, size_of::<i64>()),
            failed: None,
        };
        unsafe { step.run(&batch) }.unwrap();
        assert_eq!(out, expected_running);
    }

    // 3) Total (`create_total` for partitioned whole-frame)
    {
        let call = Call {
            family: Family::Count,
            args: &[SqlType::CHAR],
            result: SqlType::LONG,
            frame: Frame::WHOLE,
            is_partitioned: true,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
        };
        let total = create_total(call, Tier::detect(), &allocator).unwrap();
        let agg = total.aggregate();
        let mut st = vec![0u64; agg.state_size().div_ceil(8).max(1)];
        let st_ptr = st.as_mut_ptr() as u64;
        let single_state = [st_ptr];
        let state_ptrs = [st_ptr; 7];
        let mut heap = crate::kernel::agg::heap::Heap::new(allocator.clone());
        let mut arg_vec = crate::kernel::expr::vector::Vector::new(size_of::<Char>());
        let mut out_vec =
            crate::kernel::expr::vector::OwnedVector::new(size_of::<i64>(), allocator.clone());
        let mut errors = crate::kernel::expr::errors::CellErrors::new(allocator.clone());
        unsafe {
            agg.init(crate::kernel::agg::States::new(&single_state, 0));
            arg_vec.borrow(chars.as_ptr().cast(), n, false);
            agg.update(
                &[arg_vec],
                crate::kernel::expr::vector::Sel::All(n),
                crate::kernel::agg::States::new(&state_ptrs, 0),
                &mut heap,
            )
            .unwrap();
            agg.finish(
                crate::kernel::agg::States::new(&single_state, 0),
                &mut out_vec,
                &mut heap,
                &mut errors,
            )
            .unwrap();
        }
        assert_eq!(out_vec.values::<i64>().unwrap(), &[4]);
    }
    assert_eq!(state.tagged_used(), 0);
}

/// [M3] & [M4] Hostile frame/values/spec validation and explicit `Tier` threading.
#[test]
fn m3_m4_hostile_input_validation_and_explicit_tier_threading() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(0xC3_0003);

    // [M3a] Frame::new rejects hi == UNBOUNDED_PRECEDING and lo == UNBOUNDED_FOLLOWING.
    assert!(Frame::from_legacy(false, UNBOUNDED_PRECEDING, UNBOUNDED_PRECEDING, false).is_err());
    assert!(Frame::from_legacy(true, UNBOUNDED_PRECEDING, UNBOUNDED_PRECEDING, false).is_err());
    assert!(Frame::from_legacy(false, UNBOUNDED_FOLLOWING, UNBOUNDED_FOLLOWING, false).is_err());
    assert!(Frame::from_legacy(true, UNBOUNDED_FOLLOWING, UNBOUNDED_FOLLOWING, false).is_err());
    // Valid boundary frames still succeed.
    assert!(Frame::from_legacy(false, UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING, false).is_ok());
    assert!(Frame::from_legacy(true, UNBOUNDED_PRECEDING, -1, false).is_ok());
    assert!(Frame::from_legacy(true, i64::MIN + 1, i64::MIN + 1, false).is_ok());

    // [M3b] Values::new supports Pick::Nth(n > 0, _) with is_ignoring_nulls == true.
    let vals = [1i64, i64::MIN, 3, 4];
    let mut layout = Layout::new(Kind::Same, &[vals.len()], &mut rng, allocator.clone());
    let partitions = layout.marks(&layout.starts);
    let cells = layout.store(0, &vals);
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
    {
        let mut nth_fn = unsafe {
            Values::new(
                Pick::Nth(1, Frame::RUNNING),
                true,
                Missing::Null,
                SqlType::LONG,
                cells,
                layout.cells::<i64>(1),
                &rows,
                Tier::detect(),
                &allocator,
            )
        }
        .unwrap();
        run(&mut nth_fn, &rows, &mut rng);
        assert_eq!(layout.load::<i64>(1), vec![i64::MIN, i64::MIN, 3, 3]);
    }
    {
        let mut whole_nth = unsafe {
            Values::new(
                Pick::Nth(2, Frame::WHOLE),
                true,
                Missing::Null,
                SqlType::LONG,
                cells,
                layout.cells::<i64>(1),
                &rows,
                Tier::detect(),
                &allocator,
            )
        }
        .unwrap();
        run(&mut whole_nth, &rows, &mut rng);
        assert_eq!(layout.load::<i64>(1), vec![4, 4, 4, 4]);
    }
    // Pick::Nth(0, _) with IGNORE NULLS and Pick::Nth(1, _) without IGNORE NULLS still succeed.
    assert!(unsafe {
        Values::new(
            Pick::Nth(0, Frame::RUNNING),
            true,
            Missing::Null,
            SqlType::LONG,
            cells,
            layout.cells::<i64>(1),
            &rows,
            Tier::detect(),
            &allocator,
        )
    }
    .is_ok());
    assert!(unsafe {
        Values::new(
            Pick::Nth(1, Frame::RUNNING),
            false,
            Missing::Null,
            SqlType::LONG,
            cells,
            layout.cells::<i64>(1),
            &rows,
            Tier::detect(),
            &allocator,
        )
    }
    .is_ok());
    drop((partitions, layout));

    // [M3c] WindowSpec with empty calls has is_total == false (does not enter vacuously-total path).
    let kept = [Kept { column: 0, ty: SqlType::LONG, is_output: true }];
    let order = SpecOrder {
        keys: &[],
        delivered_keys: 0,
        has_exact_peers: false,
    };
    let empty_spec = WindowSpec::new(
        &[(0, SqlType::LONG)],
        &kept,
        &[order],
        &[],
        None,
        &allocator,
    )
    .unwrap();
    assert!(!empty_spec.is_total());

    // [M4] Explicit Scalar tier threads through Call::is_total and WindowSpec::with_tier.
    let scalar = Tier::new(Isa::Scalar).unwrap();
    let count_call = CallOver {
        family: Family::Count,
        args: &[0],
        result: SqlType::LONG,
        frame: Frame::WHOLE,
        is_ignoring_nulls: false,
        params: &[],
        position: 0,
        order: 0,
    };
    let scalar_spec = WindowSpec::with_tier(
        &[(0, SqlType::LONG)],
        &kept,
        &[order],
        &[count_call],
        None,
        scalar,
        &allocator,
    )
    .unwrap();
    assert!(scalar_spec.is_total());

    // Also verify Family::Group with explicit Scalar tier (`SUM` group aggregate code).
    let sum_code = crate::kernel::agg::create::Function::Sum as i64;
    let group_call = Call {
        family: Family::Group,
        args: &[SqlType::LONG],
        result: SqlType::LONG,
        frame: Frame::WHOLE,
        is_partitioned: true,
        is_ignoring_nulls: false,
        params: &[sum_code],
        position: 0,
    };
    assert!(group_call.is_total(scalar, &allocator).unwrap());
    let group_total = create_total(group_call, scalar, &allocator).unwrap();
    assert!(group_total.aggregate().state_size() > 0);

    drop((group_total, scalar_spec, empty_spec));
    assert_eq!(state.tagged_used(), 0);
}

/// [L3] End-to-end `IGNORE NULLS` on `DECIMAL8` (`i8`) and `DECIMAL16` (`i16`) using SIMD `Pack64`.
#[test]
fn l3_decimal8_and_decimal16_ignore_nulls_end_to_end() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(0x13_0013);
    let n = 150usize;

    let d8_vals: Vec<i8> = (0..n)
        .map(|i| {
            if i % 4 == 0 || i == 63 || i == 64 {
                i8::MIN
            } else {
                ((i % 100) as i8) - 50
            }
        })
        .collect();
    let d16_vals: Vec<i16> = (0..n)
        .map(|i| {
            if i % 3 == 0 || i == 63 || i == 64 {
                i16::MIN
            } else {
                ((i * 17) as i16) - 1000
            }
        })
        .collect();

    for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
        // DECIMAL8: last_value IGNORE NULLS over ROWS BETWEEN 5 PRECEDING AND CURRENT ROW
        let frame = Frame::from_legacy(false, -5, 0, false).unwrap();
        let mut layout = Layout::new(Kind::Same, &[n], &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let cells = layout.store(0, &d8_vals);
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
        let mut func = unsafe {
            Values::new(
                Pick::Last(frame),
                true,
                Missing::Null,
                SqlType::decimal(2, 0),
                cells,
                layout.cells::<i8>(1),
                &rows,
                tier,
                &allocator,
            )
        }
        .unwrap();
        run(&mut func, &rows, &mut rng);
        let got = layout.load::<i8>(1);
        for i in 0..n {
            let lo = i.saturating_sub(5);
            let expected = d8_vals[lo..=i]
                .iter()
                .rev()
                .copied()
                .find(|&v| v != i8::MIN)
                .unwrap_or(i8::MIN);
            assert_eq!(got[i], expected, "DECIMAL8 {} row {i}", tier.isa().name());
        }
        drop((func, partitions, layout));

        // DECIMAL16: first_value IGNORE NULLS over ROWS BETWEEN 7 PRECEDING AND CURRENT ROW
        let frame16 = Frame::from_legacy(false, -7, 0, false).unwrap();
        let mut layout = Layout::new(Kind::Same, &[n], &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let cells = layout.store(0, &d16_vals);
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
        let mut func = unsafe {
            Values::new(
                Pick::Nth(0, frame16),
                true,
                Missing::Null,
                SqlType::decimal(4, 0),
                cells,
                layout.cells::<i16>(1),
                &rows,
                tier,
                &allocator,
            )
        }
        .unwrap();
        run(&mut func, &rows, &mut rng);
        let got = layout.load::<i16>(1);
        for i in 0..n {
            let lo = i.saturating_sub(7);
            let expected = d16_vals[lo..=i]
                .iter()
                .copied()
                .find(|&v| v != i16::MIN)
                .unwrap_or(i16::MIN);
            assert_eq!(got[i], expected, "DECIMAL16 {} row {i}", tier.isa().name());
        }
        drop((func, partitions, layout));
    }
    assert_eq!(state.tagged_used(), 0);
}
