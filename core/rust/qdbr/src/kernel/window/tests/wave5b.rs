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

//! Exhaustive tests for Wave 5B window kernel upgrades:
//! F1 counting sort, F3 vectorized `min(DOUBLE)`, F4 shared arguments and `PowerSums` state,
//! F5 vectorized sliding statistics, F6 sliding `avg(DOUBLE)` FMA reciprocal refinement,
//! F8 `Order::Narrow` radix pre-scatter, F9 vectorized undo loops (`count` and `DECIMAL`),
//! and F10 adaptive `Single`/`Slid` for unpartitioned `RANGE` streams.

use super::*;
use crate::allocator::{AcVec, QdbAllocator, TestAllocatorState};
use crate::kernel::agg::count::{Count, CountRows};
use crate::kernel::agg::create::Function as AggFunction;
use crate::kernel::agg::decimal::{Decimal, StoredTotal};
use crate::kernel::agg::extreme::{Max, Min};
use crate::kernel::agg::fail_cell;
use crate::kernel::agg::fold::Fold;
use crate::kernel::agg::statistics::Doubles;
use crate::kernel::agg::types::{
    Char, Decimal128, Decimal256, GeoByte, GeoInt, GeoLong, GeoShort, Ipv4, Nullable,
};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::ops::decimal::wide::{pow10, U256};
use crate::kernel::expr::tests::layouts::utf16;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::Value;
use crate::kernel::fixtures::{long, read, Relation};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::simd::{dispatch, Isa, Simd, SimdTask, Tier};
use crate::kernel::sort::keys::KeyDesc;
use crate::kernel::window::aggregate::{Aggregate, FrontStates, Plain};
use crate::kernel::window::arguments::{Argument, Loaded};
use crate::kernel::window::create::{create, create_step, Call, Family};
use crate::kernel::window::decimal::{DecimalSum, DecimalUndo, Sum as DecSum};
use crate::kernel::window::folds::{
    Corr, CountLanes, CovarPop, CovarSamp, OfAll, OfPairs, OfSquares, Powers, StddevPop,
    StddevSamp, VarPop, VarSamp,
};
use crate::kernel::window::frame::{
    ArgCache, Frame, NULL_TIME, UNBOUNDED_FOLLOWING, UNBOUNDED_PRECEDING,
};
use crate::kernel::window::least::{Least, LeastFront, TOLERANCE};
use crate::kernel::window::memory::{Cells, Order};
use crate::kernel::window::operator::{
    prefix_sum_with_tier, radix_prefix_sum_with_tier, CallOver, Kept, Order as SpecOrder,
    WindowDriver, WindowExecution, WindowInput, WindowReader, WindowSpec, WindowStream,
};
use crate::kernel::window::stream::{Batch, States};
use crate::kernel::window::sums::finish_finite_sums;
use crate::kernel::window::values::{Missing, Pick, Values};
use crate::kernel::window::{Rows, PIECE};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

/// Evaluates `execution` across all rounds using `drivers` in parallel.
fn run_execution(
    execution: &WindowExecution,
    drivers: &mut [WindowDriver],
    symbols: &[u64],
) -> KernelResult<()> {
    loop {
        // SAFETY: test columns and dictionaries stay live for the duration of `run_execution`.
        let calls = unsafe { execution.next_round(symbols) }?;
        if calls == 0 {
            return Ok(());
        }
        let next = AtomicUsize::new(0);
        let first_err = std::sync::Mutex::new(None);
        std::thread::scope(|scope| {
            for driver in drivers.iter_mut() {
                scope.spawn(|| loop {
                    let at = next.fetch_add(1, Ordering::Relaxed);
                    if at >= calls {
                        break;
                    }
                    // SAFETY: each `driver` is exclusively owned by its thread, and each `at` is unique.
                    if let Err(err) = unsafe { execution.run(driver, at) } {
                        let mut guard = first_err.lock().unwrap();
                        if guard.is_none() {
                            *guard = Some(err);
                        }
                        break;
                    }
                });
            }
        });
        if let Some(err) = first_err.into_inner().unwrap() {
            return Err(err);
        }
    }
}

/// Reads all output rows as `Vec<Vec<Option<Vec<u8>>>>` from `execution` via `WindowReader`.
fn collect_output(
    spec: Arc<WindowSpec, QdbAllocator>,
    execution: &WindowExecution,
    outputs: &[u32],
    allocator: &QdbAllocator,
) -> Vec<Vec<crate::kernel::fixtures::Cell>> {
    let mut reader = WindowReader::new(spec, outputs, allocator).unwrap();
    let mut batch = RowBatch::new(allocator);
    let mut all = Vec::new();
    for part in 0..execution.parts().unwrap() {
        reader.begin(execution, part).unwrap();
        loop {
            let progress = reader.next(execution, &mut batch).unwrap();
            all.extend(read(batch.columns(), batch.rows()));
            if progress != Progress::HasOutput {
                break;
            }
        }
    }
    all
}

fn fixed_desc<T>(slice: &[T], ty: SqlType, symbols: u64) -> ColumnDesc {
    ColumnDesc {
        layout: layout::FIXED,
        ty: ty.code(),
        data: slice.as_ptr() as u64,
        data_size: std::mem::size_of_val(slice) as u64,
        identity_step: 1,
        symbols,
        ..ColumnDesc::default()
    }
}

fn decode_f64(cell: &crate::kernel::fixtures::Cell) -> f64 {
    let bytes = cell.as_ref().expect("f64 cell present");
    f64::from_le_bytes(bytes.as_slice().try_into().unwrap())
}

fn decode_i64(cell: &crate::kernel::fixtures::Cell) -> i64 {
    let bytes = cell.as_ref().expect("i64 cell present");
    i64::from_le_bytes(bytes.as_slice().try_into().unwrap())
}

fn assert_bits_eq(actual: f64, expected: f64, ctx: &str) {
    if actual.is_nan() && expected.is_nan() {
        // Canonical NaN check: both NaN, and verify no non-canonical f64::NONE (!0) leaked.
        assert_ne!(
            actual.to_bits(),
            !0u64,
            "{ctx}: non-canonical NONE NaN leaked"
        );
        return;
    }
    assert_eq!(
        actual.to_bits(),
        expected.to_bits(),
        "{ctx}: actual={actual:?} (0x{:016x}) != expected={expected:?} (0x{:016x})",
        actual.to_bits(),
        expected.to_bits()
    );
}

// ---------------------------------------------------------------------------
// F6: Sliding avg(DOUBLE) FMA reciprocal refinement
// ---------------------------------------------------------------------------

struct FmaFinishTask<'a> {
    sums: &'a [f64],
    from: &'a [usize],
    to: &'a [usize],
    partition_start: usize,
    is_constant_count: bool,
    start_zero: f64,
    later_zero: f64,
    out: &'a mut [f64],
}

impl SimdTask for FmaFinishTask<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        finish_finite_sums::<S, true>(
            simd,
            self.sums,
            self.partition_start,
            (self.from, self.to),
            self.is_constant_count,
            self.start_zero,
            self.later_zero,
            self.out,
        );
    }
}

#[test]
fn f6_fma_reciprocal_exact_rounding_all_tiers() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);

    let special_sums: [f64; 24] = [
        0.0,
        -0.0,
        1.0,
        -1.0,
        3.0,
        -3.0,
        f64::MIN_POSITIVE,
        f64::MIN_POSITIVE / 16.0,
        -f64::MIN_POSITIVE / 16.0,
        f64::from_bits(0x0AD0_0000_0000_0000), // 2^-850 boundary
        f64::from_bits(0x0AC0_0000_0000_0000), // 2^-851 below boundary
        f64::from_bits(0x7E70_0000_0000_0000), // 2^1000 boundary
        f64::from_bits(0x7E80_0000_0000_0000), // 2^1001 above boundary
        f64::MAX,
        -f64::MAX,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::NAN,
        1e-300,
        -1e-300,
        1e300,
        -1e300,
        1.0 + f64::EPSILON,
        -1.0 - f64::EPSILON,
    ];
    let counts: [usize; 17] = [
        0,
        1,
        2,
        3,
        5,
        7,
        8,
        10,
        16,
        99,
        100,
        101,
        1_000,
        1_000_003,
        (1usize << 40) - 1,
        1usize << 40,
        (1usize << 40) + 1,
    ];

    for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
        for &start_zero in &[0.0f64, -0.0f64] {
            for &count in &counts {
                let mut sums = Vec::with_capacity(special_sums.len() + 256);
                sums.extend_from_slice(&special_sums);
                // Midpoint-stress values around odd/even quotients.
                if count > 0 && count <= 1_000_003 {
                    let c = count as f64;
                    for k in 1..=64 {
                        let base = (k as f64) * c;
                        sums.push(base + 0.5 * c);
                        sums.push(f64::from_bits((base + 0.5 * c).to_bits().wrapping_add(1)));
                        sums.push(f64::from_bits((base + 0.5 * c).to_bits().wrapping_sub(1)));
                        sums.push(-(base + 0.5 * c));
                    }
                }
                for _ in 0..128 {
                    let exp: i32 = rng.random_range(-900..=1010);
                    let mant: u64 = rng.random_range(0..(1u64 << 52));
                    let sign: u64 = (rng.random::<bool>() as u64) << 63;
                    let bits = sign | (((exp + 1023) as u64) << 52) | mant;
                    sums.push(f64::from_bits(bits));
                }
                let n = sums.len();
                let from: Vec<usize> = (0..n).collect();
                let to: Vec<usize> = (0..n).map(|i| i + count).collect();
                let mut out = vec![0.0f64; n];
                for &is_const in &[true, false] {
                    dispatch(
                        tier,
                        FmaFinishTask {
                            sums: &sums,
                            from: &from,
                            to: &to,
                            partition_start: 0,
                            is_constant_count: is_const,
                            start_zero,
                            later_zero: 0.0,
                            out: &mut out,
                        },
                    );
                    for i in 0..n {
                        let z = if from[i] == 0 { start_zero } else { 0.0 };
                        let expected = if count == 0 {
                            f64::NAN
                        } else {
                            sums[i] / (count as f64) + z
                        };
                        assert_bits_eq(
                            out[i],
                            expected,
                            &format!(
                                "seed={seed} tier={tier:?} count={count} const={is_const} i={i} sum={:?}",
                                sums[i]
                            ),
                        );
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// F3: Vectorized running & sliding min(DOUBLE)
// ---------------------------------------------------------------------------

fn scalar_least_running(values: &[f64]) -> Vec<f64> {
    let fold = Least::<false>;
    let mut state = fold.empty();
    let mut out = Vec::with_capacity(values.len());
    for &v in values {
        state = fold.add(state, v);
        out.push(fold.finish(state));
    }
    out
}

fn scalar_least_sliding(values: &[f64], width: usize) -> Vec<f64> {
    let fold = Least::<true>;
    let mut out = Vec::with_capacity(values.len());
    for i in 0..values.len() {
        let lo = i.saturating_sub(width - 1);
        let mut state = fold.empty();
        for &v in &values[lo..=i] {
            state = fold.add(state, v);
        }
        out.push(fold.finish(state));
    }
    out
}

#[test]
fn f3_least_double_bit_exact_all_tiers() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    let lengths = [0usize, 1, 7, 8, 9, 15, 16, 17, 63, 64, 65, 257];
    let patterns = [0usize, 1, 2, 3, 4];

    for &len in &lengths {
        for &pattern in &patterns {
            let mut values = Vec::with_capacity(len);
            for i in 0..len {
                let v = match pattern {
                    // Constant + tolerance edge values (inside 1e-10 and just outside 1e-10).
                    0 => match i % 7 {
                        0 => 10.0,
                        1 => 10.0 + TOLERANCE * 0.5,
                        2 => 10.0 + TOLERANCE * 2.0,
                        3 => 10.0 - TOLERANCE * 0.5,
                        4 => 10.0 - TOLERANCE * 2.0,
                        5 => f64::NAN,
                        _ => 10.0,
                    },
                    // Strictly falling (worst case for running skip-block).
                    1 => 1000.0 - (i as f64) * 0.25,
                    // Signed zeros, infinities, extremes, NaN payloads.
                    2 => match i % 9 {
                        0 => f64::NAN,
                        1 => f64::from_bits(0x7ff8_0000_0000_0042),
                        2 => f64::INFINITY,
                        3 => f64::NEG_INFINITY,
                        4 => 0.0,
                        5 => -0.0,
                        6 => -f64::MIN_POSITIVE,
                        7 => f64::MIN,
                        _ => f64::MAX,
                    },
                    // Mostly rising with occasional dips within tolerance.
                    3 => {
                        if i % 11 == 5 {
                            1.0 + TOLERANCE * 0.25
                        } else if i % 11 == 0 {
                            1.0
                        } else {
                            1.0 + (i as f64)
                        }
                    }
                    // Random values + occasional NaN/tolerance clusters.
                    _ => match rng.random_range(0..10) {
                        0 => f64::NAN,
                        1 => -0.0,
                        2 => 0.0,
                        3 => 5.0 + TOLERANCE * rng.random_range(0.0..2.0),
                        _ => rng.random_range(-50.0..50.0),
                    },
                };
                values.push(v);
            }

            let exp_run = scalar_least_running(&values);
            let exp_slide_10 = scalar_least_sliding(&values, 10);
            let exp_slide_65 = scalar_least_sliding(&values, 65);

            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                let mut out_run = vec![0.0f64; len];
                let mut out_s10 = vec![0.0f64; len];
                let mut out_s65 = vec![0.0f64; len];
                let partitions = marks(len, if len > 0 { &[0] } else { &[] }, &allocator);
                let rows = Rows {
                    order: Order::Same(len),
                    partitions: &partitions,
                    peers: None,
                    times: None,
                    is_time_descending: None,
                    range: None,
                    failed: None,
                    is_output_staged: false,
                };
                let make_args = || {
                    let mut args = AcVec::new_in(allocator.clone());
                    args.push(Argument {
                        cells: Cells::column(values.as_ptr() as u64, 8),
                        width: 8,
                    })
                    .unwrap();
                    args
                };

                let mut f_run = unsafe {
                    Aggregate::new(
                        Least::<false>,
                        Frame::RUNNING,
                        make_args(),
                        Cells::column(out_run.as_mut_ptr() as u64, 8),
                        Plain,
                        &rows,
                        tier,
                    )
                }
                .unwrap();
                let mut f_s10 = unsafe {
                    Aggregate::new(
                        Least::<true>,
                        Frame::from_legacy(false, -9, 0, false).unwrap(),
                        make_args(),
                        Cells::column(out_s10.as_mut_ptr() as u64, 8),
                        Plain,
                        &rows,
                        tier,
                    )
                }
                .unwrap();
                let mut f_s65 = unsafe {
                    Aggregate::new(
                        Least::<true>,
                        Frame::from_legacy(false, -64, 0, false).unwrap(),
                        make_args(),
                        Cells::column(out_s65.as_mut_ptr() as u64, 8),
                        Plain,
                        &rows,
                        tier,
                    )
                }
                .unwrap();

                run(&mut f_run, &rows, &mut rng);
                run(&mut f_s10, &rows, &mut rng);
                run(&mut f_s65, &rows, &mut rng);

                for i in 0..len {
                    assert_bits_eq(
                        out_run[i],
                        exp_run[i],
                        &format!("F3 running len={len} pat={pattern} tier={tier:?} i={i}"),
                    );
                    assert_bits_eq(
                        out_s10[i],
                        exp_slide_10[i],
                        &format!("F3 slide10 len={len} pat={pattern} tier={tier:?} i={i}"),
                    );
                    assert_bits_eq(
                        out_s65[i],
                        exp_slide_65[i],
                        &format!("F3 slide65 len={len} pat={pattern} tier={tier:?} i={i}"),
                    );
                }
                drop((f_run, f_s10, f_s65, partitions));
            }
        }
    }

    // LeastFront partial OOM rollback: room for `leasts` but not `lasts`.
    let oom_tas = TestAllocatorState::new();
    oom_tas.set_mem_rss_limit(24 * 1024);
    let oom_alloc = oom_tas.allocator();
    let mut front = LeastFront::new_in(oom_alloc.clone());
    front.resize_to(16, Least::<true>.empty()).unwrap();
    let err = front.resize_to(2048, Least::<true>.empty());
    assert!(err.is_err(), "expected OOM on second array");
    // Length remained consistent at 16 and can still be read safely.
    let _ = front.get(15);
    drop((front, oom_alloc));
    assert_eq!(oom_tas.rss_mem_used(), 0);

    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// F5: Vectorized sliding statistics (var/stddev/covar/corr) across all tiers
// ---------------------------------------------------------------------------

#[test]
fn f5_vectorized_sliding_statistics_all_tiers() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    let n = 300usize;
    let mut xs = Vec::with_capacity(n);
    let mut ys = Vec::with_capacity(n);
    for i in 0..n {
        let (x, y) = match i {
            0..=20 => (5.0, 5.0),       // constant -> 0 variance, NaN corr
            21..=40 => (f64::NAN, 1.0), // all-NULL x
            41..=50 => (f64::INFINITY, f64::NEG_INFINITY), // infinities skipped
            51..=60 => (1e200, -1e200), // huge squares -> overflow handling
            _ => {
                if i % 13 == 0 {
                    (f64::NAN, rng.random_range(-10.0..10.0))
                } else {
                    let a = rng.random_range(-20.0..20.0);
                    let b = 0.7 * a + rng.random_range(-2.0..2.0);
                    (a, b)
                }
            }
        };
        xs.push(x);
        ys.push(y);
    }
    let times: Vec<i64> = (0..n).map(|i| (i as i64) * 10 + (i as i64 % 3)).collect();
    let frames = [
        Frame::from_legacy(false, -15, 0, false).unwrap(),
        Frame::from_legacy(false, -1, 0, false).unwrap(),
        Frame::from_legacy(false, -2, -2, false).unwrap(),
        Frame::from_legacy(true, -50, 0, false).unwrap(),
    ];

    let partitions = marks(n, &[0, 75, 150, 225], &allocator);
    let rows = Rows {
        order: Order::Same(n),
        partitions: &partitions,
        peers: None,
        times: Some(Cells::column(times.as_ptr() as u64, 8)),
        is_time_descending: Some(false),
        range: None,
        failed: None,
        is_output_staged: false,
    };

    for &frame in &frames {
        let scalar_tier = Tier::new(Isa::Scalar).unwrap();
        let mut eval_one = |family: Family, tier: Tier, two_args: bool| -> Vec<f64> {
            let mut out = vec![0.0f64; n];
            let args_ty = if two_args {
                &[SqlType::DOUBLE, SqlType::DOUBLE][..]
            } else {
                &[SqlType::DOUBLE][..]
            };
            let arg_cells = if two_args {
                vec![
                    Cells::column(ys.as_ptr() as u64, 8),
                    Cells::column(xs.as_ptr() as u64, 8),
                ]
            } else {
                vec![Cells::column(xs.as_ptr() as u64, 8)]
            };
            let call = Call {
                family,
                args: args_ty,
                result: SqlType::DOUBLE,
                frame,
                is_partitioned: true,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
            };
            let mut func = unsafe {
                create(
                    call,
                    &arg_cells,
                    Cells::column(out.as_mut_ptr() as u64, 8),
                    &rows,
                    tier,
                    &allocator,
                )
            }
            .unwrap();
            run(func.as_mut(), &rows, &mut rng);
            out
        };

        for (family, two_args) in [
            (Family::VarPop, false),
            (Family::VarSamp, false),
            (Family::StddevPop, false),
            (Family::StddevSamp, false),
            (Family::CovarPop, true),
            (Family::CovarSamp, true),
            (Family::Corr, true),
        ] {
            let expected = eval_one(family, scalar_tier, two_args);
            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                let actual = eval_one(family, tier, two_args);
                for i in 0..n {
                    assert_bits_eq(
                        actual[i],
                        expected[i],
                        &format!("F5 {family:?} frame={frame:?} tier={tier:?} i={i}"),
                    );
                }
            }
        }
    }

    // Independent scalar-division oracle for non-power-of-2 constant frames where raw `1.0 / c`
    // rounds down (`c = 10, 49, 98, 103`), verifying all 7 statistics across all ISA tiers and
    // ensuring SIMD chunks match both the independent oracle and the scalar tail bit-for-bit.
    {
        let cn = 180usize;
        let c_parts = marks(cn, &[0], &allocator);
        let c_rows = Rows {
            order: Order::Same(cn),
            partitions: &c_parts,
            peers: None,
            times: None,
            is_time_descending: None,
            range: None,
            failed: None,
            is_output_staged: false,
        };
        let datasets: [(&str, Vec<f64>, Vec<f64>); 5] = [
            ("const_one", vec![1.0; cn], vec![1.0; cn]),
            ("const_1e6", vec![1e6; cn], vec![1e6; cn]),
            (
                "linear_x_const_y",
                (0..cn).map(|i| 100.0 + i as f64).collect(),
                vec![1.0; cn],
            ),
            (
                "const_x_linear_y",
                vec![1.0; cn],
                (0..cn).map(|i| 100.0 + i as f64).collect(),
            ),
            (
                "mixed_signed",
                (0..cn).map(|i| (i as f64) * 0.25 - 12.5).collect(),
                (0..cn).map(|i| ((i % 17) as f64) * 1.5 - 8.0).collect(),
            ),
        ];
        // Frame counts 10, 49, 98, 103 (includes 49/98/103 where `1.0 / c` rounds down).
        let const_frames = [
            Frame::from_legacy(false, -9, 0, false).unwrap(),
            Frame::from_legacy(false, -48, 0, false).unwrap(),
            Frame::from_legacy(false, -97, 0, false).unwrap(),
            Frame::from_legacy(false, -102, 0, false).unwrap(),
        ];

        for &(ds_name, ref ds_x, ref ds_y) in &datasets {
            for &frame in &const_frames {
                let width = frame.lo.offset.as_u64() as usize;
                let steady_start = width;
                for (family, two_args) in [
                    (Family::VarPop, false),
                    (Family::VarSamp, false),
                    (Family::StddevPop, false),
                    (Family::StddevSamp, false),
                    (Family::CovarPop, true),
                    (Family::CovarSamp, true),
                    (Family::Corr, true),
                ] {
                    // Independent plain-f64 reference using IEEE-754 `/` (never calling `of_lanes_const`).
                    let mut ref_out = vec![f64::NAN; cn];
                    for (i, slot) in ref_out.iter_mut().enumerate() {
                        let lo = i.saturating_sub(width);
                        let c = (i - lo + 1) as f64;
                        let mut sx = 0.0f64;
                        let mut sxx = 0.0f64;
                        let mut sy = 0.0f64;
                        let mut syy = 0.0f64;
                        let mut sxy = 0.0f64;
                        for j in lo..=i {
                            let x = ds_x[j];
                            let y = ds_y[j];
                            sx += x;
                            sxx += x * x;
                            sy += y;
                            syy += y * y;
                            sxy += y * x;
                        }
                        let qx = (sxx - sx * sx / c).max(0.0);
                        let qy = (syy - sy * sy / c).max(0.0);
                        let qxy = sxy - sy * sx / c;
                        *slot = match family {
                            Family::VarPop => qx / c,
                            Family::VarSamp => {
                                if c > 1.0 {
                                    qx / (c - 1.0)
                                } else {
                                    f64::NAN
                                }
                            }
                            Family::StddevPop => (qx / c).sqrt(),
                            Family::StddevSamp => {
                                if c > 1.0 {
                                    (qx / (c - 1.0)).sqrt()
                                } else {
                                    f64::NAN
                                }
                            }
                            Family::CovarPop => qxy / c,
                            Family::CovarSamp => {
                                if c > 1.0 {
                                    qxy / (c - 1.0)
                                } else {
                                    f64::NAN
                                }
                            }
                            Family::Corr => {
                                if c <= 1.0 {
                                    f64::NAN
                                } else {
                                    let prod = qy * qx;
                                    let div = if !prod.is_finite()
                                        || (prod == 0.0 && qy != 0.0 && qx != 0.0)
                                    {
                                        qy.sqrt() * qx.sqrt()
                                    } else {
                                        prod.sqrt()
                                    };
                                    if div == 0.0 {
                                        f64::NAN
                                    } else {
                                        (qxy / div).clamp(-1.0, 1.0)
                                    }
                                }
                            }
                            _ => unreachable!(),
                        };
                    }

                    let args_ty = if two_args {
                        &[SqlType::DOUBLE, SqlType::DOUBLE][..]
                    } else {
                        &[SqlType::DOUBLE][..]
                    };
                    let arg_cells = if two_args {
                        vec![
                            Cells::column(ds_y.as_ptr() as u64, 8),
                            Cells::column(ds_x.as_ptr() as u64, 8),
                        ]
                    } else {
                        vec![Cells::column(ds_x.as_ptr() as u64, 8)]
                    };
                    let call = Call {
                        family,
                        args: args_ty,
                        result: SqlType::DOUBLE,
                        frame,
                        is_partitioned: true,
                        is_ignoring_nulls: false,
                        params: &[],
                        position: 0,
                    };

                    for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                        let mut out = vec![0.0f64; cn];
                        let mut func = unsafe {
                            create(
                                call,
                                &arg_cells,
                                Cells::column(out.as_mut_ptr() as u64, 8),
                                &c_rows,
                                tier,
                                &allocator,
                            )
                        }
                        .unwrap();
                        run(func.as_mut(), &c_rows, &mut rng);

                        for i in 0..cn {
                            if ds_name != "mixed_signed" {
                                // Exact integers/constants have exact sums regardless of tree/front
                                // association order, so results must match the oracle bit-for-bit.
                                assert_bits_eq(
                                    out[i],
                                    ref_out[i],
                                    &format!(
                                        "F5 const {ds_name} {family:?} w={width} tier={tier:?} i={i}"
                                    ),
                                );
                            } else if out[i].is_nan() || ref_out[i].is_nan() {
                                assert!(
                                    out[i].is_nan() && ref_out[i].is_nan(),
                                    "F5 const {ds_name} {family:?} w={width} tier={tier:?} i={i}: got={} ref={}",
                                    out[i],
                                    ref_out[i]
                                );
                            } else {
                                let tol = 1e-10 * ref_out[i].abs().max(1.0);
                                assert!(
                                    (out[i] - ref_out[i]).abs() <= tol,
                                    "F5 const {ds_name} {family:?} w={width} tier={tier:?} i={i}: got={} ref={}",
                                    out[i],
                                    ref_out[i]
                                );
                            }
                        }

                        // Pin the exact steady-state identities that raw `* (1.0 / c)` broke:
                        if ds_name == "const_one" && family == Family::Corr {
                            for (i, &val) in out.iter().enumerate().skip(steady_start) {
                                assert!(
                                    val.is_nan(),
                                    "corr(1,1) must be NaN at w={width} tier={tier:?} i={i}, got {val}",
                                );
                            }
                        }
                        if (ds_name == "linear_x_const_y" || ds_name == "const_x_linear_y")
                            && family == Family::Corr
                        {
                            for (i, &val) in out.iter().enumerate().skip(steady_start) {
                                assert!(
                                    val.is_nan(),
                                    "corr with constant arg must be NaN at w={width} tier={tier:?} i={i}, got {val}",
                                );
                            }
                        }
                        if ds_name == "const_1e6"
                            && matches!(
                                family,
                                Family::VarPop
                                    | Family::VarSamp
                                    | Family::StddevPop
                                    | Family::StddevSamp
                                    | Family::CovarPop
                                    | Family::CovarSamp
                            )
                        {
                            for (i, &val) in out.iter().enumerate().skip(steady_start) {
                                assert_eq!(
                                    val.to_bits(),
                                    0.0f64.to_bits(),
                                    "{family:?}(1e6) must be +0.0 at w={width} tier={tier:?} i={i}, got {val}",
                                );
                            }
                        }
                    }
                }
            }
        }
        drop(c_parts);
    }

    // Directly exercise Powers::new with vectorized ZSTs on single-row & empty states.
    let vp = Powers::new(OfSquares, VarPop);
    let vs = Powers::new(OfSquares, VarSamp);
    let sp = Powers::new(OfSquares, StddevPop);
    let ss = Powers::new(OfSquares, StddevSamp);
    let cp = Powers::new(OfPairs, CovarPop);
    let cs = Powers::new(OfPairs, CovarSamp);
    let cr = Powers::new(OfAll, Corr);
    assert!(vp.finish(vp.empty()).is_nan());
    assert_eq!(vp.finish(vp.add(vp.empty(), Doubles([4.0]))), 0.0);
    assert!(vs.finish(vs.add(vs.empty(), Doubles([4.0]))).is_nan());
    assert_eq!(sp.finish(sp.add(sp.empty(), Doubles([4.0]))), 0.0);
    assert!(ss.finish(ss.add(ss.empty(), Doubles([4.0]))).is_nan());
    assert_eq!(cp.finish(cp.add(cp.empty(), Doubles([4.0, 5.0]))), 0.0);
    assert!(cs.finish(cs.add(cs.empty(), Doubles([4.0, 5.0]))).is_nan());
    assert!(cr.finish(cr.add(cr.empty(), Doubles([4.0, 5.0]))).is_nan());

    drop((partitions, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// F9: Vectorized undo loops for sliding count(x) and DECIMAL64 / narrow decimals
// ---------------------------------------------------------------------------

#[test]
fn f9_vectorized_undo_count_and_decimal_all_tiers() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    let n = 500usize;
    let frame = Frame::from_legacy(false, -31, 0, false).unwrap();
    let partitions = marks(n, &[0, 100, 101, 250], &allocator);
    let rows = Rows {
        order: Order::Same(n),
        partitions: &partitions,
        peers: None,
        times: None,
        is_time_descending: None,
        range: None,
        failed: None,
        is_output_staged: false,
    };

    fn check_count<T: Value + Nullable + CountLanes + Send + Sync>(
        values: &[T],
        frame: Frame,
        rows: &Rows,
        allocator: &QdbAllocator,
        rng: &mut StdRng,
    ) {
        let n = values.len();
        let expected: Vec<i64> = (0..n)
            .map(|i| {
                let p_start = rows.partitions.last_before(i + 1);
                let lo = i.saturating_sub(31).max(p_start);
                values[lo..=i].iter().filter(|v| !v.is_null()).count() as i64
            })
            .collect();
        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            let mut out = vec![0i64; n];
            let mut args = AcVec::new_in(allocator.clone());
            args.push(Argument {
                cells: Cells::column(values.as_ptr() as u64, size_of::<T>()),
                width: size_of::<T>(),
            })
            .unwrap();
            let mut func = unsafe {
                Aggregate::new(
                    Count::<T>::default(),
                    frame,
                    args,
                    Cells::column(out.as_mut_ptr() as u64, 8),
                    Plain,
                    rows,
                    tier,
                )
            }
            .unwrap();
            run(&mut func, rows, rng);
            assert_eq!(
                out,
                expected,
                "Count<{}> tier={tier:?}",
                std::any::type_name::<T>()
            );
        }
    }

    let v_f64: Vec<f64> = (0..n)
        .map(|i| match i % 11 {
            0 => f64::NAN,
            1 => f64::INFINITY, // count(DOUBLE) skips +/-Inf because QuestDB treats !is_finite() as NULL
            2 => f64::NEG_INFINITY,
            _ => i as f64,
        })
        .collect();
    let v_f32: Vec<f32> = (0..n)
        .map(|i| if i % 9 == 0 { f32::NAN } else { i as f32 })
        .collect();
    let v_i8: Vec<i8> = (0..n)
        .map(|i| if i % 7 == 0 { i8::MIN } else { (i % 100) as i8 })
        .collect();
    let v_i16: Vec<i16> = (0..n)
        .map(|i| if i % 7 == 1 { i16::MIN } else { i as i16 })
        .collect();
    let v_i32: Vec<i32> = (0..n)
        .map(|i| if i % 7 == 2 { i32::MIN } else { i as i32 })
        .collect();
    let v_i64: Vec<i64> = (0..n)
        .map(|i| if i % 7 == 3 { i64::MIN } else { i as i64 })
        .collect();
    let v_char: Vec<Char> = (0..n)
        .map(|i| Char(if i % 7 == 4 { 0 } else { (65 + i % 26) as u16 }))
        .collect();
    let v_ipv4: Vec<Ipv4> = (0..n)
        .map(|i| Ipv4(if i % 7 == 5 { 0 } else { (i + 1) as u32 }))
        .collect();
    let v_gb: Vec<GeoByte> = (0..n)
        .map(|i| GeoByte(if i % 7 == 6 { -1 } else { (i % 50) as i8 }))
        .collect();
    let v_gs: Vec<GeoShort> = (0..n)
        .map(|i| GeoShort(if i % 8 == 0 { -1 } else { i as i16 }))
        .collect();
    let v_gi: Vec<GeoInt> = (0..n)
        .map(|i| GeoInt(if i % 8 == 1 { -1 } else { i as i32 }))
        .collect();
    let v_gl: Vec<GeoLong> = (0..n)
        .map(|i| GeoLong(if i % 8 == 2 { -1 } else { i as i64 }))
        .collect();

    check_count(&v_f64, frame, &rows, &allocator, &mut rng);
    check_count(&v_f32, frame, &rows, &allocator, &mut rng);
    check_count(&v_i8, frame, &rows, &allocator, &mut rng);
    check_count(&v_i16, frame, &rows, &allocator, &mut rng);
    check_count(&v_i32, frame, &rows, &allocator, &mut rng);
    check_count(&v_i64, frame, &rows, &allocator, &mut rng);
    check_count(&v_char, frame, &rows, &allocator, &mut rng);
    check_count(&v_ipv4, frame, &rows, &allocator, &mut rng);
    check_count(&v_gb, frame, &rows, &allocator, &mut rng);
    check_count(&v_gs, frame, &rows, &allocator, &mut rng);
    check_count(&v_gi, frame, &rows, &allocator, &mut rng);
    check_count(&v_gl, frame, &rows, &allocator, &mut rng);

    // CountRows steady undo + running
    for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
        let mut out = vec![0i64; n];
        let args = AcVec::new_in(allocator.clone());
        let mut func = unsafe {
            Aggregate::new(
                CountRows,
                frame,
                args,
                Cells::column(out.as_mut_ptr() as u64, 8),
                Plain,
                &rows,
                tier,
            )
        }
        .unwrap();
        run(&mut func, &rows, &mut rng);
        for (i, &got) in out.iter().enumerate() {
            let p_start = rows.partitions.last_before(i + 1);
            let lo = i.saturating_sub(31).max(p_start);
            assert_eq!(got, (i - lo + 1) as i64, "CountRows tier={tier:?} i={i}");
        }
    }

    // DECIMAL64 sliding undo: mix normal values, NULLs, near-2^58 boundary, i64::MAX / i64::MIN+1
    // pushing running i128 sum past +/- 2^62 and recovering back into SIMD fast path.
    let mut dec64 = Vec::with_capacity(n);
    for i in 0..n {
        let val = match i {
            0..=40 => (i as i64) * 1_000,
            41..=70 => i64::MIN, // all NULL window
            71..=120 => (1i64 << 58) - 1,
            121..=160 => i64::MAX, // crosses 2^62 in i128!
            161..=200 => i64::MIN + 1,
            201..=260 => -(1i64 << 58),
            _ => {
                if i % 9 == 0 {
                    i64::MIN
                } else {
                    rng.random_range(-10_000..=10_000)
                }
            }
        };
        dec64.push(val);
    }

    fn check_dec_sum<D>(
        values: &[D],
        frame: Frame,
        rows: &Rows,
        allocator: &QdbAllocator,
        rng: &mut StdRng,
    ) where
        D: Decimal + DecimalUndo + Into<i128>,
        D::Total: StoredTotal,
        <D::Total as StoredTotal>::Out: std::fmt::Debug + PartialEq,
        i128: TryInto<D::Total>,
    {
        let n = values.len();
        let expected: Vec<<D::Total as StoredTotal>::Out> = (0..n)
            .map(|i| {
                let p_start = rows.partitions.last_before(i + 1);
                let lo = i.saturating_sub(31).max(p_start);
                let mut sum = 0i128;
                let mut cnt = 0usize;
                for &v in &values[lo..=i] {
                    if !v.is_null() {
                        sum += v.into();
                        cnt += 1;
                    }
                }
                if cnt == 0 {
                    <D::Total as StoredTotal>::NULL.store()
                } else {
                    sum.try_into().ok().unwrap().store()
                }
            })
            .collect();
        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            let mut out = vec![<D::Total as StoredTotal>::NULL.store(); n];
            let mut args = AcVec::new_in(allocator.clone());
            args.push(Argument {
                cells: Cells::column(values.as_ptr() as u64, size_of::<D>()),
                width: size_of::<D>(),
            })
            .unwrap();
            let mut func = unsafe {
                Aggregate::new(
                    DecimalSum::<D, DecSum>::default(),
                    frame,
                    args,
                    Cells::column(
                        out.as_mut_ptr() as u64,
                        size_of::<<D::Total as StoredTotal>::Out>(),
                    ),
                    Plain,
                    rows,
                    tier,
                )
            }
            .unwrap();
            run(&mut func, rows, rng);
            assert_eq!(
                out,
                expected,
                "DecimalSum<{}> tier={tier:?}",
                std::any::type_name::<D>()
            );
        }
    }

    check_dec_sum(&dec64, frame, &rows, &allocator, &mut rng);
    check_dec_sum(&v_i8, frame, &rows, &allocator, &mut rng);
    check_dec_sum(&v_i16, frame, &rows, &allocator, &mut rng);
    check_dec_sum(&v_i32, frame, &rows, &allocator, &mut rng);

    drop((partitions, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// F10: Adaptive Single vs Slid for unpartitioned RANGE streams
// ---------------------------------------------------------------------------

#[test]
fn f10_adaptive_range_stream_handoff_and_edge_cases() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    // Test scenarios:
    // 0: short RANGE frames (~3 rows) -> triggers Single -> Slid handoff after 256 slid rows
    // 1: long RANGE frames (~40 rows) -> stays in Single
    // 2: huge RANGE frames (> 2*PIECE, n > 2*PIECE + 512) -> triggers Single -> Slid for !HAS_UNDO
    // 3: descending timestamps with NULLS LAST
    // 4: ascending timestamps with leading NULLS FIRST
    // 5: all-equal timestamps for first 120 rows, then diverging descending
    // 6: RANGE with hi < 0 and NaN/Inf transitions in avg(DOUBLE)
    let n = 600usize;
    let huge_n = (2 * PIECE + 512).max(1_600);
    let scenarios: Vec<(&str, Vec<i64>, Frame, Option<bool>)> = vec![
        (
            "short_handoff",
            (0..n).map(|i| (i as i64) * 10).collect(),
            Frame::from_legacy(true, -20, 0, false).unwrap(),
            Some(false),
        ),
        (
            "long_single",
            (0..n).map(|i| (i as i64) * 10).collect(),
            Frame::from_legacy(true, -400, 0, false).unwrap(),
            Some(false),
        ),
        (
            "huge_handoff",
            (0..huge_n).map(|i| i as i64).collect(),
            Frame::from_legacy(true, -(4 * PIECE as i64), 0, false).unwrap(),
            Some(false),
        ),
        (
            "desc_nulls_last",
            (0..n)
                .map(|i| {
                    if i >= n - 25 {
                        NULL_TIME
                    } else {
                        ((n - i) as i64) * 5
                    }
                })
                .collect(),
            Frame::from_legacy(true, -15, 0, false).unwrap(),
            Some(true),
        ),
        (
            "asc_nulls_first",
            (0..n)
                .map(|i| if i < 25 { NULL_TIME } else { (i as i64) * 5 })
                .collect(),
            Frame::from_legacy(true, -15, 0, false).unwrap(),
            Some(false),
        ),
        (
            "equal_then_desc",
            (0..n)
                .map(|i| {
                    if i < 120 {
                        5000
                    } else {
                        5000 - ((i - 119) as i64) * 3
                    }
                })
                .collect(),
            Frame::from_legacy(true, -10, 0, false).unwrap(),
            Some(true),
        ),
        (
            "hi_neg_nan_inf",
            (0..n).map(|i| (i as i64) * 10).collect(),
            Frame::from_legacy(true, -30, -10, false).unwrap(),
            Some(false),
        ),
    ];

    let max_n = huge_n.max(n);
    let values: Vec<f64> = (0..max_n)
        .map(|i| match i % 37 {
            0 => f64::NAN,
            1 => f64::INFINITY,
            2 => -0.0,
            _ => ((i % 23) as f64) * 0.5 - 4.0,
        })
        .collect();
    let dec_vals: Vec<i64> = (0..max_n)
        .map(|i| {
            if i % 19 == 0 {
                i64::MIN
            } else {
                (i as i64) * 7 - 500
            }
        })
        .collect();

    let chunk_sizes = [1usize, 31, 64, 100, 128, 77, 199];
    for (name, times, frame, is_desc) in &scenarios {
        let len = times.len();
        let partitions = marks(len, &[0], &allocator);
        let rows = Rows {
            order: Order::Same(len),
            partitions: &partitions,
            peers: None,
            times: Some(Cells::column(times.as_ptr() as u64, 8)),
            is_time_descending: *is_desc,
            range: None,
            failed: None,
            is_output_staged: false,
        };

        for family in [
            Family::Avg,
            Family::Sum,
            Family::Min,
            Family::Max,
            Family::Count,
        ] {
            let result_ty = if family == Family::Count {
                SqlType::LONG
            } else {
                SqlType::DOUBLE
            };
            let call = Call {
                family,
                args: &[SqlType::DOUBLE],
                result: result_ty,
                frame: *frame,
                is_partitioned: false,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
            };

            // Oracle: StoredWindow `create`
            let mut exp_bits = vec![0u64; len];
            let mut stored = unsafe {
                create(
                    call,
                    &[Cells::column(values.as_ptr() as u64, 8)],
                    Cells::column(exp_bits.as_mut_ptr() as u64, 8),
                    &rows,
                    Tier::detect(),
                    &allocator,
                )
            }
            .unwrap();
            run(stored.as_mut(), &rows, &mut rng);

            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                // Stream: `create_step` (AdaptiveRange!) run twice with `clear()` between passes
                let mut step = create_step(call, true, tier, &allocator).unwrap();
                let mut state_buf = vec![0u64; step.state_size().div_ceil(8).max(1)];
                for pass in 0..2 {
                    if pass == 1 {
                        step.clear();
                    }
                    state_buf.fill(0);
                    unsafe { step.begin(state_buf.as_mut_ptr().cast()) };
                    let states = States::One(state_buf.as_mut_ptr() as usize);
                    let mut got_bits = vec![0u64; len];
                    let mut pos = 0usize;
                    let mut step_idx = 0usize;
                    while pos < len {
                        let chunk = chunk_sizes[step_idx % chunk_sizes.len()];
                        step_idx += 1;
                        let take = chunk.min(len - pos);
                        let batch = Batch {
                            rows: take,
                            states,
                            is_first_peer: &[],
                            times: Some(Cells::column(times[pos..].as_ptr() as u64, 8)),
                            arguments: &[Cells::column(values[pos..].as_ptr() as u64, 8)],
                            results: Cells::column(got_bits[pos..].as_mut_ptr() as u64, 8),
                            failed: None,
                        };
                        unsafe { step.run(&batch) }.unwrap();
                        pos += take;
                    }
                    assert_eq!(pos, len);
                    for i in 0..len {
                        if family == Family::Count {
                            assert_eq!(
                                got_bits[i], exp_bits[i],
                                "F10 {name} {family:?} tier={tier:?} pass={pass} row={i}"
                            );
                        } else {
                            let a = f64::from_bits(got_bits[i]);
                            let e = f64::from_bits(exp_bits[i]);
                            if a.is_nan() && e.is_nan() {
                                continue;
                            }
                            if matches!(family, Family::Avg | Family::Sum) {
                                let tol = 1e-10 * e.abs().max(1.0);
                                assert!(
                                    (a - e).abs() <= tol,
                                    "F10 {name} {family:?} tier={tier:?} pass={pass} row={i}: got={a:?} exp={e:?}"
                                );
                            } else {
                                assert_bits_eq(
                                    a,
                                    e,
                                    &format!(
                                        "F10 {name} {family:?} tier={tier:?} pass={pass} row={i}"
                                    ),
                                );
                            }
                        }
                    }
                }
            }
            drop(stored);
        }

        // Also test HAS_UNDO Decimal64 sum over adaptive RANGE across all tiers.
        let dec_ty = SqlType::decimal(18, 2);
        let res_ty = SqlType::decimal(38, 2);
        let call = Call {
            family: Family::Sum,
            args: &[dec_ty],
            result: res_ty,
            frame: *frame,
            is_partitioned: false,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
        };
        let mut exp_dec = vec![Decimal128::NULL; len];
        let mut stored = unsafe {
            create(
                call,
                &[Cells::column(dec_vals.as_ptr() as u64, 8)],
                Cells::column(exp_dec.as_mut_ptr() as u64, 16),
                &rows,
                Tier::detect(),
                &allocator,
            )
        }
        .unwrap();
        run(stored.as_mut(), &rows, &mut rng);

        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            let mut step = create_step(call, true, tier, &allocator).unwrap();
            let mut state_buf = vec![0u64; step.state_size().div_ceil(8).max(1)];
            unsafe { step.begin(state_buf.as_mut_ptr().cast()) };
            let states = States::One(state_buf.as_mut_ptr() as usize);
            let mut got_dec = vec![Decimal128::NULL; len];
            for start in (0..len).step_by(80) {
                let take = 80.min(len - start);
                let batch = Batch {
                    rows: take,
                    states,
                    is_first_peer: &[],
                    times: Some(Cells::column(times[start..].as_ptr() as u64, 8)),
                    arguments: &[Cells::column(dec_vals[start..].as_ptr() as u64, 8)],
                    results: Cells::column(got_dec[start..].as_mut_ptr() as u64, 16),
                    failed: None,
                };
                unsafe { step.run(&batch) }.unwrap();
            }
            assert_eq!(got_dec, exp_dec, "F10 {name} Decimal64 sum tier={tier:?}");
        }
        drop((stored, partitions));
    }

    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// F4: Shared loaded arguments & shared PowerSums/FiniteSum state (stored & stream)
// ---------------------------------------------------------------------------

#[test]
fn f4_shared_sliding_and_single_doubles_exact_parity() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    let n = 450usize;
    let keys_col: Vec<i32> = (0..n).map(|i| (i % 5) as i32).collect();
    let ts_col: Vec<i64> = (0..n).map(|i| (i as i64) * 10).collect();
    let x_col: Vec<f64> = (0..n)
        .map(|i| match i {
            0..=30 => -0.0,           // -0.0 sign preservation check!
            31..=50 => f64::NAN,      // all-NULL frames
            51..=60 => f64::INFINITY, // +Inf: skipped by sum/avg/var/stddev and count(DOUBLE), because QuestDB treats !is_finite() as NULL
            _ => {
                if i % 29 == 0 {
                    f64::NAN
                } else {
                    rng.random_range(-100.0..100.0)
                }
            }
        })
        .collect();
    let sort_col: Vec<i64> = (0..n).map(|i| ((i * 73) % n) as i64).collect();

    let families = [
        Family::Sum,
        Family::Avg,
        Family::VarPop,
        Family::VarSamp,
        Family::StddevPop,
        Family::StddevSamp,
        Family::Min,
        Family::Max,
        Family::Count,
    ];

    // 1) Stored window: test both delivered (Order::Same) and sorted (Order::Narrow -> ArgCache!)
    //    and both ROWS (30 rows & > BLOCK rows for Tree) and RANGE frames!
    let frames = [
        Frame::from_legacy(false, -29, 0, false).unwrap(),
        Frame::from_legacy(false, -150, 0, false).unwrap(),
        Frame::from_legacy(true, -120, 0, false).unwrap(),
    ];
    for &frame in &frames {
        for &is_partitioned in &[false, true] {
            for &is_sorted_order in &[false, true] {
                if frame.mode == crate::kernel::window::frame::FrameMode::LegacyTimeRange
                    && is_sorted_order
                {
                    continue; // RANGE requires timestamp order
                }
                let kept = [
                    Kept { column: 0, ty: SqlType::INT, is_output: false },
                    Kept {
                        column: 1,
                        ty: SqlType::TIMESTAMP_MICRO,
                        is_output: false,
                    },
                    Kept { column: 2, ty: SqlType::DOUBLE, is_output: false },
                    Kept { column: 3, ty: SqlType::LONG, is_output: false },
                ];
                let order_keys = if is_sorted_order {
                    vec![KeyDesc {
                        column: 3,
                        ty: SqlType::LONG.code(),
                        ..KeyDesc::default()
                    }]
                } else {
                    vec![KeyDesc {
                        column: 1,
                        ty: SqlType::TIMESTAMP_MICRO.code(),
                        ..KeyDesc::default()
                    }]
                };
                let order = SpecOrder {
                    keys: &order_keys,
                    delivered_keys: if is_sorted_order { 0 } else { 1 },
                    has_exact_peers: false,
                };
                let pkeys: &[(u32, SqlType)] = if is_partitioned {
                    &[(0, SqlType::INT)]
                } else {
                    &[]
                };
                let time_col = (frame.mode
                    == crate::kernel::window::frame::FrameMode::LegacyTimeRange)
                    .then_some(1u32);

                // Combined execution (triggers SharedSlidingDoubles + ArgCache!)
                let calls: Vec<CallOver> = families
                    .iter()
                    .map(|&family| CallOver {
                        family,
                        args: &[2],
                        result: if family == Family::Count {
                            SqlType::LONG
                        } else {
                            SqlType::DOUBLE
                        },
                        frame,
                        is_ignoring_nulls: false,
                        params: &[],
                        position: 0,
                        order: 0,
                    })
                    .collect();
                let spec_all = Arc::new_in(
                    WindowSpec::new(pkeys, &kept, &[order], &calls, time_col, &allocator).unwrap(),
                    allocator.clone(),
                );
                let exec_all =
                    WindowExecution::new(Arc::clone(&spec_all), 0, 0, &allocator).unwrap();
                let mut drv_all = WindowDriver::new(Arc::clone(&spec_all), &allocator).unwrap();
                let descs = [
                    fixed_desc(&keys_col, SqlType::INT, 0),
                    fixed_desc(&ts_col, SqlType::TIMESTAMP_MICRO, 0),
                    fixed_desc(&x_col, SqlType::DOUBLE, 0),
                    fixed_desc(&sort_col, SqlType::LONG, 0),
                ];
                let input = WindowInput {
                    columns: &descs,
                    rows: n,
                    first_token: 0,
                    lasting: &[1; 4],
                    owners: &[],
                };
                unsafe { drv_all.push(&exec_all, &input) }.unwrap();
                exec_all.finish(&mut drv_all).unwrap();
                run_execution(&exec_all, &mut [drv_all], &[0; 4]).unwrap();
                let outputs: Vec<u32> = (4..4 + families.len() as u32).collect();
                let got_all =
                    collect_output(Arc::clone(&spec_all), &exec_all, &outputs, &allocator);

                // Compare each member individually (no sharing!)
                for (m_idx, &family) in families.iter().enumerate() {
                    let single_call = [calls[m_idx]];
                    let spec_one = Arc::new_in(
                        WindowSpec::new(pkeys, &kept, &[order], &single_call, time_col, &allocator)
                            .unwrap(),
                        allocator.clone(),
                    );
                    let exec_one =
                        WindowExecution::new(Arc::clone(&spec_one), 0, 0, &allocator).unwrap();
                    let mut drv_one = WindowDriver::new(Arc::clone(&spec_one), &allocator).unwrap();
                    unsafe { drv_one.push(&exec_one, &input) }.unwrap();
                    exec_one.finish(&mut drv_one).unwrap();
                    run_execution(&exec_one, &mut [drv_one], &[0; 4]).unwrap();
                    let exp_one =
                        collect_output(Arc::clone(&spec_one), &exec_one, &[4], &allocator);
                    for r in 0..n {
                        if family == Family::Count {
                            assert_eq!(
                                decode_i64(&got_all[r][m_idx]),
                                decode_i64(&exp_one[r][0]),
                                "F4 stored count mismatch row={r}"
                            );
                        } else {
                            assert_bits_eq(
                                decode_f64(&got_all[r][m_idx]),
                                decode_f64(&exp_one[r][0]),
                                &format!(
                                    "F4 stored {family:?} frame={frame:?} part={is_partitioned} sort={is_sorted_order} row={r}"
                                ),
                            );
                        }
                    }
                }
            }
        }
    }

    // 2) Unpartitioned stream: bol4 (avg + stddev_samp + min + max) + sum + count(x) on ROWS 29 PRECEDING
    //    (exercises SharedSingleDoubles in Lane::new and Lane::run + clear!)
    let stream_frame = Frame::from_legacy(false, -29, 0, false).unwrap();
    let stream_kept = [Kept { column: 0, ty: SqlType::DOUBLE, is_output: false }];
    let stream_order = SpecOrder {
        keys: &[],
        delivered_keys: 0,
        has_exact_peers: false,
    };
    let stream_families = [
        Family::Sum,
        Family::Avg,
        Family::StddevSamp,
        Family::VarPop,
        Family::Min,
        Family::Max,
        Family::Count,
    ];
    let stream_calls: Vec<CallOver> = stream_families
        .iter()
        .map(|&family| CallOver {
            family,
            args: &[0],
            result: if family == Family::Count {
                SqlType::LONG
            } else {
                SqlType::DOUBLE
            },
            frame: stream_frame,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        })
        .collect();
    let s_spec = Arc::new_in(
        WindowSpec::new(
            &[],
            &stream_kept,
            &[stream_order],
            &stream_calls,
            None,
            &allocator,
        )
        .unwrap(),
        allocator.clone(),
    );
    assert!(s_spec.is_stream());
    let stream = WindowStream::new(Arc::clone(&s_spec), 1, 1 << 20, &allocator).unwrap();

    // Oracle: run each call individually through `WindowStream` with identical batch boundaries
    // so stack turn points match identically (proving 100% bit-exact parity of SharedSingleDoubles).
    let mut exp_stream: Vec<Vec<Vec<Option<Vec<u8>>>>> = Vec::new();
    for &family in &stream_families {
        let single_call = [CallOver {
            family,
            args: &[0],
            result: if family == Family::Count {
                SqlType::LONG
            } else {
                SqlType::DOUBLE
            },
            frame: stream_frame,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        }];
        let ref_spec = Arc::new_in(
            WindowSpec::new(
                &[],
                &stream_kept,
                &[stream_order],
                &single_call,
                None,
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        );
        let ref_stream = WindowStream::new(Arc::clone(&ref_spec), 1, 1 << 20, &allocator).unwrap();
        let mut ref_batch = RowBatch::new(&allocator);
        let mut col_rows = Vec::new();
        unsafe { ref_stream.begin(0, 0) }.unwrap();
        for start in (0..n).step_by(67) {
            let take = 67.min(n - start);
            let d = [fixed_desc(&x_col[start..start + take], SqlType::DOUBLE, 0)];
            unsafe {
                ref_stream.push(
                    0,
                    &WindowInput {
                        columns: &d,
                        rows: take,
                        first_token: start as u64,
                        lasting: &[0],
                        owners: &[],
                    },
                    &mut ref_batch,
                )
            }
            .unwrap();
            for row in read(ref_batch.columns(), ref_batch.rows()) {
                col_rows.push(row[1..].to_vec());
            }
        }
        unsafe { ref_stream.end(0) }.unwrap();
        exp_stream.push(col_rows);
    }

    let mut out_batch = RowBatch::new(&allocator);
    let mut got_stream = Vec::new();
    unsafe { stream.begin(0, 0) }.unwrap();
    for start in (0..n).step_by(67) {
        let take = 67.min(n - start);
        let d = [fixed_desc(&x_col[start..start + take], SqlType::DOUBLE, 0)];
        let p = unsafe {
            stream.push(
                0,
                &WindowInput {
                    columns: &d,
                    rows: take,
                    first_token: start as u64,
                    lasting: &[0],
                    owners: &[],
                },
                &mut out_batch,
            )
        }
        .unwrap();
        assert!(matches!(p, Progress::NeedsInput | Progress::HasOutput));
        let rows_out = read(out_batch.columns(), out_batch.rows());
        for row in rows_out {
            got_stream.push(row[1..].to_vec());
        }
    }
    unsafe { stream.end(0) }.unwrap();
    assert_eq!(got_stream.len(), n);
    for r in 0..n {
        for (m, &family) in stream_families.iter().enumerate() {
            if family == Family::Count {
                assert_eq!(
                    decode_i64(&got_stream[r][m]),
                    decode_i64(&exp_stream[m][r][0]),
                    "F4 stream count row={r}"
                );
            } else {
                assert_bits_eq(
                    decode_f64(&got_stream[r][m]),
                    decode_f64(&exp_stream[m][r][0]),
                    &format!("F4 stream {family:?} row={r}"),
                );
            }
        }
    }

    drop((stream, out_batch, s_spec, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// F8: Order::Narrow radix pre-scatter (below & above RADIX_SCATTER_ROWS)
// ---------------------------------------------------------------------------

#[test]
fn f8_narrow_radix_scatter_below_and_above_threshold() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    // Test both below threshold (1000 < 2048) and above threshold (5000 >= 2048 in test).
    // Include multiple output widths (1, 4, 8, 16, 32 bytes) and partitioned `finds_partitions`.
    for &n in &[1_000usize, 5_000usize] {
        let pkey: Vec<i32> = (0..n).map(|i| ((i * 17) % 13) as i32).collect();
        let okey: Vec<i64> = (0..n).map(|_| rng.random_range(0..10_000i64)).collect();
        let v_i8: Vec<i8> = (0..n).map(|i| (i % 120) as i8).collect();
        let v_i32: Vec<i32> = (0..n).map(|i| i as i32).collect();
        let v_f64: Vec<f64> = (0..n).map(|i| (i as f64) * 1.25).collect();
        let v_dec128: Vec<Decimal128> = (0..n).map(|i| ((i as i128) * 3).store()).collect();

        let kept = [
            Kept { column: 0, ty: SqlType::INT, is_output: false },
            Kept { column: 1, ty: SqlType::LONG, is_output: false },
            Kept { column: 2, ty: SqlType::BYTE, is_output: false },
            Kept { column: 3, ty: SqlType::INT, is_output: false },
            Kept { column: 4, ty: SqlType::DOUBLE, is_output: false },
            Kept {
                column: 5,
                ty: SqlType::decimal(38, 2),
                is_output: false,
            },
        ];
        let odesc = [KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            ..KeyDesc::default()
        }];
        let order = SpecOrder {
            keys: &odesc,
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let frame = Frame::from_legacy(false, -7, 0, false).unwrap();
        let calls = [
            CallOver {
                family: Family::FirstValue,
                args: &[2],
                result: SqlType::BYTE,
                frame,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Lag,
                args: &[3],
                result: SqlType::INT,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[2],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Avg,
                args: &[4],
                result: SqlType::DOUBLE,
                frame,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Sum,
                args: &[5],
                result: SqlType::decimal(76, 2),
                frame,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
        ];

        // Unpartitioned sorted (Order::Narrow on Table -> triggers RadixScatter at n=5000!)
        let spec = Arc::new_in(
            WindowSpec::new(&[], &kept, &[order], &calls, None, &allocator).unwrap(),
            allocator.clone(),
        );
        let exec = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
        let mut drivers = [
            WindowDriver::new(Arc::clone(&spec), &allocator).unwrap(),
            WindowDriver::new(Arc::clone(&spec), &allocator).unwrap(),
        ];
        let mid = n / 2;
        for (d_idx, range) in [0..mid, mid..n].into_iter().enumerate() {
            let mut offset = range.start;
            while offset < range.end {
                let end = range.end.min(offset + 1024);
                let chunk = offset..end;
                let descs = [
                    fixed_desc(&pkey[chunk.clone()], SqlType::INT, 0),
                    fixed_desc(&okey[chunk.clone()], SqlType::LONG, 0),
                    fixed_desc(&v_i8[chunk.clone()], SqlType::BYTE, 0),
                    fixed_desc(&v_i32[chunk.clone()], SqlType::INT, 0),
                    fixed_desc(&v_f64[chunk.clone()], SqlType::DOUBLE, 0),
                    fixed_desc(&v_dec128[chunk.clone()], SqlType::decimal(38, 2), 0),
                ];
                unsafe {
                    drivers[d_idx].push(
                        &exec,
                        &WindowInput {
                            columns: &descs,
                            rows: chunk.len(),
                            first_token: offset as u64,
                            lasting: &[0; 6],
                            owners: &[],
                        },
                    )
                }
                .unwrap();
                offset = end;
            }
            exec.finish(&mut drivers[d_idx]).unwrap();
        }
        run_execution(&exec, &mut drivers, &[0; 6]).unwrap();
        let got = collect_output(Arc::clone(&spec), &exec, &[6, 7, 8, 9], &allocator);
        assert_eq!(got.len(), n);

        // Naive reference sorted stably by `(okey[r], r)`
        let mut perm: Vec<usize> = (0..n).collect();
        perm.sort_by_key(|&r| (okey[r], r));
        for (pos, &row) in perm.iter().enumerate() {
            let lo = pos.saturating_sub(7);
            let exp_fv = v_i8[perm[lo]];
            let exp_lag = if pos >= 2 {
                v_i32[perm[pos - 2]]
            } else {
                i32::MIN
            };
            let exp_avg: f64 =
                perm[lo..=pos].iter().map(|&r| v_f64[r]).sum::<f64>() / (pos - lo + 1) as f64;
            let exp_dec: i128 = perm[lo..=pos].iter().map(|&r| (r as i128) * 3).sum();

            assert_eq!(
                got[row][0].as_ref().unwrap()[0] as i8,
                exp_fv,
                "F8 n={n} fv row={row}"
            );
            assert_eq!(
                i32::from_le_bytes(got[row][1].as_ref().unwrap().as_slice().try_into().unwrap()),
                exp_lag,
                "F8 n={n} lag row={row}"
            );
            let got_avg = decode_f64(&got[row][2]);
            assert!(
                (got_avg - exp_avg).abs() <= 1e-9 * exp_avg.abs().max(1.0),
                "F8 n={n} avg row={row}: got={got_avg} exp={exp_avg}"
            );
            let chunks: &[[u8; 8]] = got[row][3].as_ref().unwrap().as_chunks::<8>().0;
            let got_d256 = Decimal256([
                u64::from_le_bytes(chunks[0]),
                u64::from_le_bytes(chunks[1]),
                u64::from_le_bytes(chunks[2]),
                u64::from_le_bytes(chunks[3]),
            ]);
            let exp_d256 = Decimal256(U256::of(exp_dec.unsigned_abs()).signed(exp_dec < 0).words());
            assert_eq!(got_d256, exp_d256, "F8 n={n} dec256 row={row}");
        }
    }

    // F8 failure-row accuracy when Decimal256 sum overflows under RadixScatter (`n = 3000 >= 2048`)
    let n = 3_000usize;
    let dec256_ty = SqlType::decimal(76, 0);
    let huge = Decimal256(pow10(76).wrapping_sub(U256::ONE).signed(false).words());
    let zero = Decimal256([0; 4]);
    let okey: Vec<i64> = (0..n).map(|i| (n - i) as i64).collect(); // reversed order!
    let mut dvals = vec![zero; n];
    // Original rows 2999 and 2998 land at sorted positions 0 and 1 -> overflow at sorted pos 1 (orig row 2998)!
    dvals[2999] = huge;
    dvals[2998] = huge;
    let kept = [
        Kept { column: 0, ty: SqlType::LONG, is_output: false },
        Kept { column: 1, ty: dec256_ty, is_output: false },
    ];
    let odesc = [KeyDesc {
        column: 0,
        ty: SqlType::LONG.code(),
        ..KeyDesc::default()
    }];
    let order = SpecOrder {
        keys: &odesc,
        delivered_keys: 0,
        has_exact_peers: false,
    };
    let call = [CallOver {
        family: Family::Sum,
        args: &[1],
        result: dec256_ty,
        frame: Frame::from_legacy(false, -1, 0, false).unwrap(),
        is_ignoring_nulls: false,
        params: &[],
        position: 17,
        order: 0,
    }];
    let spec = Arc::new_in(
        WindowSpec::new(&[], &kept, &[order], &call, None, &allocator).unwrap(),
        allocator.clone(),
    );
    let exec = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
    let mut drv = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
    for start in (0..n).step_by(1024) {
        let end = n.min(start + 1024);
        let descs = [
            fixed_desc(&okey[start..end], SqlType::LONG, 0),
            fixed_desc(&dvals[start..end], dec256_ty, 0),
        ];
        unsafe {
            drv.push(
                &exec,
                &WindowInput {
                    columns: &descs,
                    rows: end - start,
                    first_token: start as u64,
                    lasting: &[1, 1],
                    owners: &[],
                },
            )
        }
        .unwrap();
    }
    exec.finish(&mut drv).unwrap();
    run_execution(&exec, &mut [drv], &[0, 0]).unwrap();

    // Verify failure landed ONLY on original row 2998 (not sorted position 1)!
    let mut reader = WindowReader::new(Arc::clone(&spec), &[2], &allocator).unwrap();
    let mut batch = RowBatch::new(&allocator);
    let mut failed_rows = Vec::new();
    let mut global_row = 0usize;
    for part in 0..exec.parts().unwrap() {
        reader.begin(&exec, part).unwrap();
        loop {
            let p = reader.next(&exec, &mut batch).unwrap();
            let desc = &batch.columns()[0];
            if desc.error_count > 0 {
                let errs = unsafe {
                    std::slice::from_raw_parts(
                        desc.errors as *const crate::kernel::expr::errors::CellError,
                        desc.error_count as usize,
                    )
                };
                for e in errs {
                    failed_rows.push(global_row + e.row as usize);
                }
            }
            global_row += batch.rows();
            if p != Progress::HasOutput {
                break;
            }
        }
    }
    assert_eq!(
        failed_rows,
        vec![2998],
        "F8 failure must map to original row 2998"
    );

    drop((reader, batch, exec, spec, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// F1: Counting sort for Stored Windows in delivered order
// ---------------------------------------------------------------------------

#[test]
fn f1_counted_sort_partition_counts_skew_and_spills() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    // Helper: runs delivered-order partitioned window with `lead(x, 1)` + `avg(x) ROWS 5 PRECEDING`
    // + `ntile(3)` + `cume_dist()` (forcing StoredWindow, NOT stream) and checks against naive oracle.
    let check_int_keys =
        |keys: &[i32], num_drivers: usize, reverse_driver_tokens: bool, label: &str| {
            let n = keys.len();
            let vals: Vec<f64> = (0..n).map(|i| (i as f64) * 1.5 - 10.0).collect();
            let ts: Vec<i64> = (0..n).map(|i| (i as i64) * 10).collect();
            let kept = [
                Kept { column: 0, ty: SqlType::INT, is_output: true },
                Kept {
                    column: 1,
                    ty: SqlType::TIMESTAMP_MICRO,
                    is_output: false,
                },
                Kept { column: 2, ty: SqlType::DOUBLE, is_output: false },
            ];
            let odesc = [KeyDesc {
                column: 1,
                ty: SqlType::TIMESTAMP_MICRO.code(),
                ..KeyDesc::default()
            }];
            let order = SpecOrder {
                keys: &odesc,
                delivered_keys: 1,
                has_exact_peers: false,
            };
            let frame = Frame::from_legacy(false, -5, 0, false).unwrap();
            let calls = [
                CallOver {
                    family: Family::Avg,
                    args: &[2],
                    result: SqlType::DOUBLE,
                    frame,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                    order: 0,
                },
                CallOver {
                    family: Family::Lead,
                    args: &[2],
                    result: SqlType::DOUBLE,
                    frame: Frame::RUNNING,
                    is_ignoring_nulls: false,
                    params: &[1],
                    position: 0,
                    order: 0,
                },
                CallOver {
                    family: Family::Ntile,
                    args: &[],
                    result: SqlType::LONG,
                    frame: Frame::RUNNING,
                    is_ignoring_nulls: false,
                    params: &[3],
                    position: 0,
                    order: 0,
                },
                CallOver {
                    family: Family::CumeDist,
                    args: &[],
                    result: SqlType::DOUBLE,
                    frame: Frame::RUNNING,
                    is_ignoring_nulls: false,
                    params: &[],
                    position: 0,
                    order: 0,
                },
            ];
            let spec = Arc::new_in(
                WindowSpec::new(
                    &[(0, SqlType::INT)],
                    &kept,
                    &[order],
                    &calls,
                    Some(1),
                    &allocator,
                )
                .unwrap(),
                allocator.clone(),
            );
            let exec = WindowExecution::new(Arc::clone(&spec), n as u64, 0, &allocator).unwrap();
            let mut drivers: Vec<WindowDriver> = (0..num_drivers)
                .map(|_| WindowDriver::new(Arc::clone(&spec), &allocator).unwrap())
                .collect();
            let batch_size = 1024usize;
            let mut ranges: Vec<(usize, Range<usize>)> = Vec::new();
            for (idx, start) in (0..n).step_by(batch_size).enumerate() {
                ranges.push((idx % num_drivers, start..n.min(start + batch_size)));
            }
            if reverse_driver_tokens {
                ranges.reverse();
            }
            for (d_idx, range) in ranges {
                let descs = [
                    fixed_desc(&keys[range.clone()], SqlType::INT, 0),
                    fixed_desc(&ts[range.clone()], SqlType::TIMESTAMP_MICRO, 0),
                    fixed_desc(&vals[range.clone()], SqlType::DOUBLE, 0),
                ];
                unsafe {
                    drivers[d_idx].push(
                        &exec,
                        &WindowInput {
                            columns: &descs,
                            rows: range.len(),
                            first_token: range.start as u64,
                            lasting: &[0; 3],
                            owners: &[],
                        },
                    )
                }
                .unwrap();
            }
            for d in drivers.iter_mut() {
                exec.finish(d).unwrap();
            }
            run_execution(&exec, &mut drivers, &[0; 3]).unwrap();
            let got = collect_output(Arc::clone(&spec), &exec, &[0, 3, 4, 5, 6], &allocator);
            assert_eq!(got.len(), n, "{label}: row count");

            // Oracle by partition preserving exact input order
            let mut by_key: HashMap<i32, Vec<usize>> = HashMap::new();
            for (r, &k) in keys.iter().enumerate() {
                by_key.entry(k).or_default().push(r);
            }
            for part in by_key.values() {
                let m = part.len();
                for (pos, &row) in part.iter().enumerate() {
                    let lo = pos.saturating_sub(5);
                    let exp_avg = part[lo..=pos].iter().map(|&r| vals[r]).sum::<f64>()
                        / (pos - lo + 1) as f64;
                    let exp_lead = part.get(pos + 1).map_or(f64::NAN, |&r| vals[r]);
                    let big = m % 3;
                    let q = m / 3;
                    let exp_ntile = if pos < big * (q + 1) {
                        (pos / (q + 1)) as i64 + 1
                    } else {
                        (big + (pos - big * (q + 1)) / q.max(1)) as i64 + 1
                    };
                    let exp_cume = (pos + 1) as f64 / m as f64;

                    let got_avg = decode_f64(&got[row][1]);
                    assert!(
                        (got_avg - exp_avg).abs() <= 1e-9 * exp_avg.abs().max(1.0),
                        "{label} avg row={row}: got={got_avg} exp={exp_avg}"
                    );
                    assert_bits_eq(
                        decode_f64(&got[row][2]),
                        exp_lead,
                        &format!("{label} lead row={row}"),
                    );
                    assert_eq!(
                        decode_i64(&got[row][3]),
                        exp_ntile,
                        "{label} ntile row={row}"
                    );
                    assert!(
                        (decode_f64(&got[row][4]) - exp_cume).abs() <= 1e-12,
                        "{label} cume_dist row={row}"
                    );
                }
            }
        };

    // 0 rows, 1 row, 1 partition, 4, 64 (4-way hist), 200 (2-way hist), 1_000 (general hist),
    // NULL keys, out-of-order token batches across 3 drivers, extreme skew!
    check_int_keys(&[], 2, false, "empty");
    check_int_keys(&[42], 2, false, "one_row");
    check_int_keys(&vec![7; 3000], 3, true, "single_partition_ooo");
    check_int_keys(
        &(0..3000)
            .map(|i| if i % 5 == 0 { i32::MIN } else { i % 4 })
            .collect::<Vec<_>>(),
        3,
        true,
        "4_parts_with_null_ooo",
    );
    check_int_keys(
        &(0..4000).map(|i| i % 64).collect::<Vec<_>>(),
        4,
        false,
        "64_parts",
    );
    check_int_keys(
        &(0..4000).map(|i| i % 200).collect::<Vec<_>>(),
        4,
        true,
        "200_parts_ooo",
    );
    check_int_keys(
        &(0..5000)
            .map(|_| rng.random_range(0..1_000))
            .collect::<Vec<_>>(),
        4,
        false,
        "1000_parts",
    );
    // Extreme skew: 95% in key 0 + 500 singletons
    let mut skewed = vec![0i32; 9500];
    for i in 1..=500 {
        skewed.push(i);
    }
    check_int_keys(&skewed, 3, false, "skewed");

    // Exact boundary: 100_000 distinct keys (stays in Counted!)
    let keys_100k: Vec<i32> = (0..100_000).collect();
    check_int_keys(&keys_100k, 2, false, "exact_100k");

    // Mid-Push spill: 1 driver with 100_005 distinct keys (> MAX_COUNTED_KEYS -> spills mid-Push!)
    let keys_100k_plus: Vec<i32> = (0..100_005).collect();
    check_int_keys(&keys_100k_plus, 1, false, "mid_push_spill_100k_plus");

    // Combined multi-driver spill: 2 drivers each with 60_000 disjoint keys -> 120_000 > 100_000
    // (both stay counted during Push, then Counted::plan triggers parallel Spreading spill!)
    let keys_120k: Vec<i32> = (0..120_000).collect();
    check_int_keys(&keys_120k, 2, false, "combined_driver_spill_120k");

    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn f1_counted_sort_key_types_range_and_variable_args() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    // Multi-column (VARCHAR, SYMBOL) partition key + TIMESTAMP RANGE frame + VARCHAR lag + percentile_cont!
    let types = vec![
        SqlType::VARCHAR,
        SqlType::SYMBOL,
        SqlType::TIMESTAMP_MICRO,
        SqlType::DOUBLE,
        SqlType::VARCHAR,
    ];
    let n = 600usize;
    let sym_names = ["sym_a", "sym_b", "sym_c"];
    let rows_data: Vec<Vec<Option<Vec<u8>>>> = (0..n)
        .map(|i| {
            let k0 = match i % 4 {
                0 => None,
                1 => Some(b"".to_vec()),
                2 => Some("alpha_\u{1F600}".as_bytes().to_vec()),
                _ => Some(format!("key_long_string_{}", i % 3).into_bytes()),
            };
            let k1 = if i % 5 == 0 {
                None
            } else {
                Some(utf16(sym_names[i % sym_names.len()]))
            };
            let ts = long((i as i64) * 100);
            let x = if i % 11 == 0 {
                Some(f64::NAN.to_le_bytes().to_vec())
            } else {
                Some(((i as f64) * 0.5).to_le_bytes().to_vec())
            };
            let v = if i % 7 == 0 {
                None
            } else {
                Some(format!("val_{i}").into_bytes())
            };
            vec![k0, k1, ts, x, v]
        })
        .collect();
    let relation = Relation::new(types, rows_data, 1, &mut rng);

    for &is_lasting in &[false, true] {
        let kept = [
            Kept { column: 0, ty: SqlType::VARCHAR, is_output: true },
            Kept { column: 1, ty: SqlType::SYMBOL, is_output: true },
            Kept {
                column: 2,
                ty: SqlType::TIMESTAMP_MICRO,
                is_output: false,
            },
            Kept { column: 3, ty: SqlType::DOUBLE, is_output: false },
            Kept { column: 4, ty: SqlType::VARCHAR, is_output: true },
        ];
        let odesc = [KeyDesc {
            column: 2,
            ty: SqlType::TIMESTAMP_MICRO.code(),
            ..KeyDesc::default()
        }];
        let order = SpecOrder {
            keys: &odesc,
            delivered_keys: 1,
            has_exact_peers: false,
        };
        let range_frame = Frame::from_legacy(true, -500, 0, false).unwrap();
        let calls = [
            CallOver {
                family: Family::Avg,
                args: &[3],
                result: SqlType::DOUBLE,
                frame: range_frame,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Lead,
                args: &[1],
                result: SqlType::SYMBOL,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[1],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::PercentileCont,
                args: &[3],
                result: SqlType::DOUBLE,
                frame: Frame::WHOLE,
                is_ignoring_nulls: false,
                params: &[0, 0, f64::to_bits(0.5) as i64],
                position: 0,
                order: 0,
            },
        ];

        // Counted execution (`delivered_keys = 1`)
        let spec_counted = Arc::new_in(
            WindowSpec::new(
                &[(0, SqlType::VARCHAR), (1, SqlType::SYMBOL)],
                &kept,
                &[order],
                &calls,
                Some(2),
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        );
        // RowStore oracle (`delivered_keys = 0`, identical logical order since timestamps are strict ascending)
        let order_unsorted = SpecOrder {
            keys: &odesc,
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let spec_oracle = Arc::new_in(
            WindowSpec::new(
                &[(0, SqlType::VARCHAR), (1, SqlType::SYMBOL)],
                &kept,
                &[order_unsorted],
                &calls,
                Some(2),
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        );

        let mut run_spec = |spec: Arc<WindowSpec, QdbAllocator>| {
            let exec = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
            let mut drivers = [
                WindowDriver::new(Arc::clone(&spec), &allocator).unwrap(),
                WindowDriver::new(Arc::clone(&spec), &allocator).unwrap(),
            ];
            let mut held_batches = Vec::new();
            for (idx, start) in (0..n).step_by(150).enumerate() {
                let end = n.min(start + 150);
                let batch = relation.batch(&relation.rows[start..end], &mut rng);
                unsafe {
                    drivers[idx % 2].push(
                        &exec,
                        &WindowInput {
                            columns: &batch.descs,
                            rows: end - start,
                            first_token: start as u64,
                            lasting: &[is_lasting as u8; 5],
                            owners: &[],
                        },
                    )
                }
                .unwrap();
                if is_lasting {
                    held_batches.push(batch);
                } else {
                    batch.end();
                }
            }
            for d in drivers.iter_mut() {
                exec.finish(d).unwrap();
            }
            run_execution(&exec, &mut drivers, &relation.symbols()).unwrap();
            let out = collect_output(Arc::clone(&spec), &exec, &[0, 1, 4, 5, 6, 7], &allocator);
            for b in held_batches {
                b.end();
            }
            out
        };

        let got = run_spec(spec_counted);
        let exp = run_spec(spec_oracle);
        assert_eq!(got.len(), exp.len());
        for r in 0..n {
            assert_eq!(
                got[r][0], exp[r][0],
                "F1 varchar key lasting={is_lasting} row={r}"
            );
            assert_eq!(
                got[r][1], exp[r][1],
                "F1 symbol key lasting={is_lasting} row={r}"
            );
            assert_eq!(
                got[r][2], exp[r][2],
                "F1 varchar output lasting={is_lasting} row={r}"
            );
            assert_bits_eq(
                decode_f64(&got[r][3]),
                decode_f64(&exp[r][3]),
                &format!("F1 range avg lasting={is_lasting} row={r}"),
            );
            assert_eq!(
                got[r][4], exp[r][4],
                "F1 lead(symbol) lasting={is_lasting} row={r}"
            );
            assert_bits_eq(
                decode_f64(&got[r][5]),
                decode_f64(&exp[r][5]),
                &format!("F1 percentile_cont lasting={is_lasting} row={r}"),
            );
        }
    }

    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn f1_counted_sort_errors_and_oom_zero_leaks() {
    // 1) Result failure (Decimal256 overflow) mapped through `places` to exact original row.
    {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let dec256_ty = SqlType::decimal(76, 0);
        let huge = Decimal256(pow10(76).wrapping_sub(U256::ONE).signed(false).words());
        let one = Decimal256(U256::ONE.signed(false).words());
        let n = 40usize;
        let keys: Vec<i32> = (0..n).map(|i| (i % 4) as i32).collect();
        let mut vals = vec![one; n];
        // Partition 1 rows are input indices 1, 5, 9, ... -> put `huge` at 5 and 9 so input row 9 overflows!
        vals[5] = huge;
        vals[9] = huge;
        let kept = [
            Kept { column: 0, ty: SqlType::INT, is_output: false },
            Kept { column: 1, ty: dec256_ty, is_output: false },
        ];
        let order = SpecOrder {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let call = [CallOver {
            family: Family::Sum,
            args: &[1],
            result: dec256_ty,
            frame: Frame::from_legacy(false, -1, 0, false).unwrap(),
            is_ignoring_nulls: false,
            params: &[],
            position: 9,
            order: 0,
        }];
        let spec = Arc::new_in(
            WindowSpec::new(
                &[(0, SqlType::INT)],
                &kept,
                &[order],
                &call,
                None,
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        );
        let exec = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
        let mut drv = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let descs = [
            fixed_desc(&keys, SqlType::INT, 0),
            fixed_desc(&vals, dec256_ty, 0),
        ];
        unsafe {
            drv.push(
                &exec,
                &WindowInput {
                    columns: &descs,
                    rows: n,
                    first_token: 0,
                    lasting: &[1, 1],
                    owners: &[],
                },
            )
        }
        .unwrap();
        exec.finish(&mut drv).unwrap();
        run_execution(&exec, &mut [drv], &[0, 0]).unwrap();

        let mut reader = WindowReader::new(Arc::clone(&spec), &[2], &allocator).unwrap();
        let mut batch = RowBatch::new(&allocator);
        let mut failed_rows = Vec::new();
        let mut global_row = 0usize;
        for part in 0..exec.parts().unwrap() {
            reader.begin(&exec, part).unwrap();
            loop {
                let p = reader.next(&exec, &mut batch).unwrap();
                let desc = &batch.columns()[0];
                if desc.error_count > 0 {
                    let errs = unsafe {
                        std::slice::from_raw_parts(
                            desc.errors as *const crate::kernel::expr::errors::CellError,
                            desc.error_count as usize,
                        )
                    };
                    for e in errs {
                        failed_rows.push(global_row + e.row as usize);
                    }
                }
                global_row += batch.rows();
                if p != Progress::HasOutput {
                    break;
                }
            }
        }
        assert_eq!(
            failed_rows,
            vec![5, 9, 13],
            "F1 result failures (1+huge, huge+huge, huge+1) must map back to original rows 5, 9, 13"
        );
        drop((reader, batch, exec, spec, allocator));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 2) Tight query_limit / OOM sweep across Counted stages: every attempt either succeeds or
    //    fails cleanly with 0 leaked bytes.
    let n = 4096usize;
    let keys: Vec<i32> = (0..n).map(|i| (i % 128) as i32).collect();
    let vals: Vec<f64> = (0..n).map(|i| i as f64).collect();
    for limit in [8 * 1024usize, 32 * 1024, 96 * 1024, 256 * 1024, 1024 * 1024] {
        let tas = TestAllocatorState::new();
        tas.set_mem_rss_limit(limit);
        let allocator = tas.allocator();
        let attempt = (|| -> KernelResult<()> {
            let kept = [
                Kept { column: 0, ty: SqlType::INT, is_output: false },
                Kept { column: 1, ty: SqlType::DOUBLE, is_output: false },
            ];
            let order = SpecOrder {
                keys: &[],
                delivered_keys: 0,
                has_exact_peers: false,
            };
            let call = [CallOver {
                family: Family::Avg,
                args: &[1],
                result: SqlType::DOUBLE,
                frame: Frame::from_legacy(false, -15, 0, false).unwrap(),
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            }];
            let spec = Arc::new_in(
                WindowSpec::new(
                    &[(0, SqlType::INT)],
                    &kept,
                    &[order],
                    &call,
                    None,
                    &allocator,
                )?,
                allocator.clone(),
            );
            let exec = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator)?;
            let mut drv = WindowDriver::new(Arc::clone(&spec), &allocator)?;
            for start in (0..n).step_by(1024) {
                let end = n.min(start + 1024);
                let descs = [
                    fixed_desc(&keys[start..end], SqlType::INT, 0),
                    fixed_desc(&vals[start..end], SqlType::DOUBLE, 0),
                ];
                unsafe {
                    drv.push(
                        &exec,
                        &WindowInput {
                            columns: &descs,
                            rows: end - start,
                            first_token: start as u64,
                            lasting: &[1, 1],
                            owners: &[],
                        },
                    )?;
                }
            }
            exec.finish(&mut drv)?;
            run_execution(&exec, &mut [drv], &[0, 0])?;
            Ok(())
        })();
        let _ = attempt;
        drop(allocator);
        assert_eq!(tas.rss_mem_used(), 0, "F1 OOM leak at limit={limit}");
    }

    // 3) F1 argument error mapping (`Read::Taken` via `lead`) through `places`.
    {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let n = 20usize;
        let keys: Vec<i32> = (0..n).map(|i| (i % 2) as i32).collect();
        let vals: Vec<i64> = (0..n).map(|i| i as i64 * 10).collect();
        let mut errors = CellErrors::new(allocator.clone());
        // Partition 0 has input rows 0, 2, 4, 6, ...; error on input row 4 means `lead(vals, 1)`
        // at input row 2 reads row 4 and must report the failure on input row 2.
        fail_cell(&mut errors, 4, 7, "bad value").unwrap();

        let kept = [
            Kept { column: 0, ty: SqlType::INT, is_output: false },
            Kept { column: 1, ty: SqlType::LONG, is_output: false },
        ];
        let order = SpecOrder {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let call = [CallOver {
            family: Family::Lead,
            args: &[1],
            result: SqlType::LONG,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[1],
            position: 0,
            order: 0,
        }];
        let spec = Arc::new_in(
            WindowSpec::new(
                &[(0, SqlType::INT)],
                &kept,
                &[order],
                &call,
                None,
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        );
        let exec = WindowExecution::new(Arc::clone(&spec), 0, 0, &allocator).unwrap();
        let mut drv = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let mut d1 = fixed_desc(&vals, SqlType::LONG, 0);
        d1.errors = errors.records().as_ptr() as u64;
        d1.error_count = errors.records().len() as u64;
        let descs = [fixed_desc(&keys, SqlType::INT, 0), d1];
        unsafe {
            drv.push(
                &exec,
                &WindowInput {
                    columns: &descs,
                    rows: n,
                    first_token: 0,
                    lasting: &[1, 1],
                    owners: &[],
                },
            )
        }
        .unwrap();
        exec.finish(&mut drv).unwrap();
        run_execution(&exec, &mut [drv], &[0, 0]).unwrap();

        let mut reader = WindowReader::new(Arc::clone(&spec), &[2], &allocator).unwrap();
        let mut batch = RowBatch::new(&allocator);
        let mut failed_rows = Vec::new();
        let mut global_row = 0usize;
        for part in 0..exec.parts().unwrap() {
            reader.begin(&exec, part).unwrap();
            loop {
                let p = reader.next(&exec, &mut batch).unwrap();
                let desc = &batch.columns()[0];
                if desc.error_count > 0 {
                    let errs = unsafe {
                        std::slice::from_raw_parts(
                            desc.errors as *const CellError,
                            desc.error_count as usize,
                        )
                    };
                    for e in errs {
                        failed_rows.push(global_row + e.row as usize);
                    }
                }
                global_row += batch.rows();
                if p != Progress::HasOutput {
                    break;
                }
            }
        }
        assert_eq!(
            failed_rows,
            vec![2],
            "F1 lead error must map through places to input row 2"
        );
        drop((reader, batch, exec, spec, errors, allocator));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

// ---------------------------------------------------------------------------
// Extra SIMD tests: narrow min/max (i8/i16/i32) & steady ROWS Values copies
// ---------------------------------------------------------------------------

#[test]
fn simd_narrow_extremes_and_steady_rows_values() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    let n = 275usize;
    let partitions = Marks::of(n, [0, 1, 2, 10, 35, 110, 200].into_iter(), &allocator).unwrap();
    let rows = Rows {
        order: Order::Same(n),
        partitions: &partitions,
        peers: None,
        times: None,
        is_time_descending: None,
        range: None,
        failed: None,
        is_output_staged: false,
    };
    let frame = Frame::from_legacy(false, -17, 0, false).unwrap();

    macro_rules! check_narrow {
        ($ty:ty, $vals:expr) => {{
            let vals: Vec<$ty> = $vals;
            let exp_run_min: Vec<$ty> = (0..n)
                .map(|i| {
                    let s = partitions.last_before(i + 1);
                    vals[s..=i]
                        .iter()
                        .copied()
                        .filter(|v| !v.is_null())
                        .min()
                        .unwrap_or(<$ty>::NULL)
                })
                .collect();
            let exp_run_max: Vec<$ty> = (0..n)
                .map(|i| {
                    let s = partitions.last_before(i + 1);
                    vals[s..=i]
                        .iter()
                        .copied()
                        .filter(|v| !v.is_null())
                        .max()
                        .unwrap_or(<$ty>::NULL)
                })
                .collect();
            let exp_slide_min: Vec<$ty> = (0..n)
                .map(|i| {
                    let s = partitions.last_before(i + 1);
                    let lo = i.saturating_sub(17).max(s);
                    vals[lo..=i]
                        .iter()
                        .copied()
                        .filter(|v| !v.is_null())
                        .min()
                        .unwrap_or(<$ty>::NULL)
                })
                .collect();
            let exp_slide_max: Vec<$ty> = (0..n)
                .map(|i| {
                    let s = partitions.last_before(i + 1);
                    let lo = i.saturating_sub(17).max(s);
                    vals[lo..=i]
                        .iter()
                        .copied()
                        .filter(|v| !v.is_null())
                        .max()
                        .unwrap_or(<$ty>::NULL)
                })
                .collect();
            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                let make_args = || {
                    let mut a = AcVec::new_in(allocator.clone());
                    a.push(Argument {
                        cells: Cells::column(vals.as_ptr() as u64, size_of::<$ty>()),
                        width: size_of::<$ty>(),
                    })
                    .unwrap();
                    a
                };
                let mut o1 = vec![<$ty>::NULL; n];
                let mut o2 = vec![<$ty>::NULL; n];
                let mut o3 = vec![<$ty>::NULL; n];
                let mut o4 = vec![<$ty>::NULL; n];
                let mut f1 = unsafe {
                    Aggregate::new(
                        Min::<$ty>::default(),
                        Frame::RUNNING,
                        make_args(),
                        Cells::column(o1.as_mut_ptr() as u64, size_of::<$ty>()),
                        Plain,
                        &rows,
                        tier,
                    )
                }
                .unwrap();
                let mut f2 = unsafe {
                    Aggregate::new(
                        Max::<$ty>::default(),
                        Frame::RUNNING,
                        make_args(),
                        Cells::column(o2.as_mut_ptr() as u64, size_of::<$ty>()),
                        Plain,
                        &rows,
                        tier,
                    )
                }
                .unwrap();
                let mut f3 = unsafe {
                    Aggregate::new(
                        Min::<$ty>::default(),
                        frame,
                        make_args(),
                        Cells::column(o3.as_mut_ptr() as u64, size_of::<$ty>()),
                        Plain,
                        &rows,
                        tier,
                    )
                }
                .unwrap();
                let mut f4 = unsafe {
                    Aggregate::new(
                        Max::<$ty>::default(),
                        frame,
                        make_args(),
                        Cells::column(o4.as_mut_ptr() as u64, size_of::<$ty>()),
                        Plain,
                        &rows,
                        tier,
                    )
                }
                .unwrap();
                run(&mut f1, &rows, &mut rng);
                run(&mut f2, &rows, &mut rng);
                run(&mut f3, &rows, &mut rng);
                run(&mut f4, &rows, &mut rng);
                assert_eq!(o1, exp_run_min);
                assert_eq!(o2, exp_run_max);
                assert_eq!(o3, exp_slide_min);
                assert_eq!(o4, exp_slide_max);
            }
        }};
    }

    check_narrow!(
        i8,
        (0..n)
            .map(|i| match i % 11 {
                0 | 1 => i8::MIN,
                2 => i8::MIN + 1,
                3 => i8::MAX,
                _ => rng.random_range(i8::MIN + 1..=i8::MAX),
            })
            .collect()
    );
    check_narrow!(
        i16,
        (0..n)
            .map(|i| match i % 11 {
                0 | 1 => i16::MIN,
                2 => i16::MIN + 1,
                3 => i16::MAX,
                _ => rng.random_range(i16::MIN + 1..=i16::MAX),
            })
            .collect()
    );
    check_narrow!(
        i32,
        (0..n)
            .map(|i| match i % 11 {
                0 | 1 => i32::MIN,
                2 => i32::MIN + 1,
                3 => i32::MAX,
                _ => rng.random_range(i32::MIN + 1..=i32::MAX),
            })
            .collect()
    );

    let vals: Vec<i64> = (0..n).map(|i| (i as i64) * 100 + 7).collect();
    let picks = [
        Pick::Nth(0, Frame::from_legacy(false, -9, 0, false).unwrap()),
        Pick::Nth(0, Frame::from_legacy(false, -5, 4, false).unwrap()),
        Pick::Nth(3, Frame::from_legacy(false, -10, 2, false).unwrap()),
        Pick::Nth(7, Frame::from_legacy(false, -3, 10, false).unwrap()),
        Pick::Nth(20, Frame::from_legacy(false, -3, 5, false).unwrap()),
        Pick::Last(Frame::from_legacy(false, -5, 6, false).unwrap()),
        Pick::Last(Frame::from_legacy(false, 0, 5, false).unwrap()),
    ];
    for &pick in &picks {
        let expected: Vec<i64> = (0..n)
            .map(|p| {
                let s = partitions.last_before(p + 1);
                let e = partitions.next(p + 1).min(n);
                let (frame, idx) = match pick {
                    Pick::Nth(k, f) => (f, Some(k)),
                    Pick::Last(f) => (f, None),
                    _ => unreachable!(),
                };
                let signed_off = |b: crate::kernel::window::frame::Bound| match b.kind {
                    crate::kernel::window::frame::BoundKind::Preceding => {
                        -(b.offset.as_u64() as i64)
                    }
                    crate::kernel::window::frame::BoundKind::CurrentRow => 0,
                    crate::kernel::window::frame::BoundKind::Following => b.offset.as_u64() as i64,
                    _ => unreachable!(),
                };
                let lo = (p as i64 + signed_off(frame.lo)).clamp(s as i64, e as i64) as usize;
                let hi = (p as i64 + signed_off(frame.hi) + 1).clamp(s as i64, e as i64) as usize;
                match idx {
                    Some(k) => {
                        let pos = lo.saturating_add(k);
                        if pos < hi {
                            vals[pos]
                        } else {
                            i64::MIN
                        }
                    }
                    None => {
                        if hi > lo {
                            vals[hi - 1]
                        } else {
                            i64::MIN
                        }
                    }
                }
            })
            .collect();
        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            let mut out = vec![0i64; n];
            let mut func = unsafe {
                Values::new(
                    pick,
                    false,
                    Missing::Null,
                    SqlType::LONG,
                    Cells::column(vals.as_ptr() as u64, 8),
                    Cells::column(out.as_mut_ptr() as u64, 8),
                    &rows,
                    tier,
                    &allocator,
                )
            }
            .unwrap();
            run(&mut func, &rows, &mut rng);
            assert_eq!(out, expected, "steady ROWS pick={pick:?} tier={tier:?}");
        }
    }

    drop((partitions, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// Level-3 remediation tests: H2 Loaded::detach, M1/M2/M3/L3 edge cases
// ---------------------------------------------------------------------------

#[test]
fn f4_loaded_detach_clears_vectors_and_parts() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    let n = 64usize;
    let col0: Vec<f64> = (0..n).map(|i| (i as f64) * 2.0 + 1.0).collect();
    let col1: Vec<f64> = (0..n).map(|i| (i as f64) * -0.5).collect();
    let perm: Vec<u32> = (0..n).rev().map(|i| i as u32).collect();

    let args = [
        Argument {
            cells: Cells::column(col0.as_ptr() as u64, 8),
            width: 8,
        },
        Argument {
            cells: Cells::column(col1.as_ptr() as u64, 8),
            width: 8,
        },
    ];
    let mut loaded = Loaded::new(&args, &allocator).unwrap();
    let mut cache = ArgCache::new(&allocator);

    unsafe {
        loaded
            .load_cached(Order::Narrow(&perm), 0..32, &mut cache)
            .unwrap();
    }
    assert!(loaded.has(&(4..12)));
    {
        let cols = loaded.part::<Doubles<2>>(&(4..12)).unwrap();
        assert_eq!(cols[0].dense().unwrap().len(), 8);
        assert_eq!(cols[0].dense().unwrap()[0], col0[perm[4] as usize]);
        assert_eq!(cols[1].dense().unwrap()[0], col1[perm[4] as usize]);
    }

    // Detach and immediately drop + churn the ArgCache allocation.
    loaded.detach();
    drop(cache);
    let _churn = vec![0xAAu8; 64 * 1024];

    assert!(loaded.has(&(0..0)));
    assert!(!loaded.has(&(0..1)));
    {
        let cols = loaded.columns::<Doubles<2>>().unwrap();
        assert!(cols[0].dense().unwrap().is_empty());
        assert!(cols[1].dense().unwrap().is_empty());
    }
    {
        let vecs = loaded.slice(&(0..0)).unwrap();
        assert_eq!(vecs.len(), 2);
        for v in vecs {
            assert!(v.bytes().is_empty());
            assert!(v.values::<f64>().unwrap().is_empty());
        }
    }
    {
        let cols = loaded.part::<Doubles<2>>(&(0..0)).unwrap();
        assert!(cols[0].dense().unwrap().is_empty());
        assert!(cols[1].dense().unwrap().is_empty());
    }

    drop((loaded, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn f1_counted_sort_spill_edge_cases_and_prefix_sum_tiers() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    // 1) PrefixSumTask across all ISA tiers (including empty keys inside SIMD lanes & tails).
    for &g in &[1usize, 7, 8, 9, 15, 16, 17, 33] {
        for &p in &[1usize, 2, 4, 7] {
            let mut input = vec![0u32; p * g];
            for c in 0..p {
                for k in 0..g {
                    // Make every 3rd key completely empty across all chunks to test zero-skipping.
                    input[c * g + k] = if k % 3 == 1 && g > 1 {
                        0
                    } else {
                        ((c * 7 + k * 5 + 1) % 19) as u32
                    };
                }
            }
            // Scalar reference
            let mut ref_hists = input.clone();
            let mut ref_starts = Vec::new();
            let mut ref_cursor = 0u32;
            for k in 0..g {
                let start = ref_cursor as usize;
                for c in 0..p {
                    let v = ref_hists[c * g + k];
                    ref_hists[c * g + k] = ref_cursor;
                    ref_cursor += v;
                }
                if ref_cursor as usize > start {
                    ref_starts.push(start);
                }
            }
            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                let mut got_hists = input.clone();
                let mut got_starts = AcVec::new_in(allocator.clone());
                let got_cursor =
                    prefix_sum_with_tier(tier, &mut got_hists, g, p, &mut got_starts).unwrap();
                assert_eq!(
                    got_cursor, ref_cursor,
                    "PrefixSumTask cursor g={g} p={p} tier={tier:?}"
                );
                assert_eq!(
                    got_hists, ref_hists,
                    "PrefixSumTask hists g={g} p={p} tier={tier:?}"
                );
                assert_eq!(
                    got_starts.as_slice(),
                    ref_starts.as_slice(),
                    "PrefixSumTask starts g={g} p={p} tier={tier:?}"
                );
            }
        }
    }

    // 2) Mixed-driver spill: driver 0 exceeds MAX_COUNTED_KEYS mid-push and spills to OwnRows
    //    while driver 1 stays counted until Spreading spills driver 1.
    {
        let n0 = 100_005usize;
        let n1 = 500usize;
        let n = n0 + n1;
        let mut keys = Vec::with_capacity(n);
        for i in 0..n0 {
            keys.push(i as i32);
        }
        for i in 0..n1 {
            // Mix overlapping keys (0..250) and fresh keys (200_000..200_250).
            keys.push(if i < 250 {
                i as i32
            } else {
                (200_000 + i) as i32
            });
        }
        let vals: Vec<f64> = (0..n).map(|i| (i as f64) * 0.5).collect();
        let ts: Vec<i64> = (0..n).map(|i| (i as i64) * 10).collect();
        let kept = [
            Kept { column: 0, ty: SqlType::INT, is_output: false },
            Kept {
                column: 1,
                ty: SqlType::TIMESTAMP_MICRO,
                is_output: false,
            },
            Kept { column: 2, ty: SqlType::DOUBLE, is_output: false },
        ];
        let odesc = [KeyDesc {
            column: 1,
            ty: SqlType::TIMESTAMP_MICRO.code(),
            ..KeyDesc::default()
        }];
        let order = SpecOrder {
            keys: &odesc,
            delivered_keys: 1,
            has_exact_peers: false,
        };
        let call = [CallOver {
            family: Family::Lead,
            args: &[2],
            result: SqlType::DOUBLE,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[1],
            position: 0,
            order: 0,
        }];
        let spec = Arc::new_in(
            WindowSpec::new(
                &[(0, SqlType::INT)],
                &kept,
                &[order],
                &call,
                Some(1),
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        );
        let exec = WindowExecution::new(Arc::clone(&spec), n as u64, 0, &allocator).unwrap();
        let mut drivers = [
            WindowDriver::new(Arc::clone(&spec), &allocator).unwrap(),
            WindowDriver::new(Arc::clone(&spec), &allocator).unwrap(),
        ];
        // Feed driver 0 (`0..n0`) and driver 1 (`n0..n`)
        for (d_idx, range) in [0..n0, n0..n].into_iter().enumerate() {
            let mut offset = range.start;
            while offset < range.end {
                let end = range.end.min(offset + 2048);
                let descs = [
                    fixed_desc(&keys[offset..end], SqlType::INT, 0),
                    fixed_desc(&ts[offset..end], SqlType::TIMESTAMP_MICRO, 0),
                    fixed_desc(&vals[offset..end], SqlType::DOUBLE, 0),
                ];
                unsafe {
                    drivers[d_idx].push(
                        &exec,
                        &WindowInput {
                            columns: &descs,
                            rows: end - offset,
                            first_token: offset as u64,
                            lasting: &[1; 3],
                            owners: &[],
                        },
                    )
                }
                .unwrap();
                offset = end;
            }
            exec.finish(&mut drivers[d_idx]).unwrap();
        }
        run_execution(&exec, &mut drivers, &[0; 3]).unwrap();
        let got = collect_output(Arc::clone(&spec), &exec, &[3], &allocator);
        assert_eq!(got.len(), n);
        // Overlapping keys `0..250`: row `i` leads to row `n0 + i`; all others lead to NaN.
        for i in 0..250 {
            assert_bits_eq(
                decode_f64(&got[i][0]),
                vals[n0 + i],
                &format!("mixed-driver spill overlap row={i}"),
            );
        }
        for (i, row) in got.iter().enumerate().take(n0).skip(250) {
            assert!(
                decode_f64(&row[0]).is_nan(),
                "mixed-driver spill singleton row={i}"
            );
        }
        for (i, row) in got.iter().enumerate().skip(n0) {
            assert!(
                decode_f64(&row[0]).is_nan(),
                "mixed-driver spill tail row={i}"
            );
        }
    }

    // 3) Histogram-budget spill (`chunks == 0` under tight `free_share(8)`):
    //    16_000 distinct keys => 64 KiB per histogram chunk; set memory limit so `free_share(8) < 64 KiB`
    //    while `OwnRows` spill still fits cleanly and produces exact results with 0 leaks.
    {
        let hb_tas = TestAllocatorState::new();
        hb_tas.set_mem_rss_limit(1_500 * 1024);
        let hb_alloc = hb_tas.allocator();
        let n = 16_000usize;
        let keys: Vec<i32> = (0..n).map(|i| (i % 8_000) as i32).collect();
        let vals: Vec<f64> = (0..n).map(|i| i as f64).collect();
        let kept = [
            Kept { column: 0, ty: SqlType::INT, is_output: false },
            Kept { column: 1, ty: SqlType::DOUBLE, is_output: false },
        ];
        let order = SpecOrder {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let call = [CallOver {
            family: Family::Lead,
            args: &[1],
            result: SqlType::DOUBLE,
            frame: Frame::RUNNING,
            is_ignoring_nulls: false,
            params: &[1],
            position: 0,
            order: 0,
        }];
        let spec = Arc::new_in(
            WindowSpec::new(
                &[(0, SqlType::INT)],
                &kept,
                &[order],
                &call,
                None,
                &hb_alloc,
            )
            .unwrap(),
            hb_alloc.clone(),
        );
        let exec = WindowExecution::new(Arc::clone(&spec), n as u64, 0, &hb_alloc).unwrap();
        let mut drv = WindowDriver::new(Arc::clone(&spec), &hb_alloc).unwrap();
        for start in (0..n).step_by(2048) {
            let end = n.min(start + 2048);
            let descs = [
                fixed_desc(&keys[start..end], SqlType::INT, 0),
                fixed_desc(&vals[start..end], SqlType::DOUBLE, 0),
            ];
            unsafe {
                drv.push(
                    &exec,
                    &WindowInput {
                        columns: &descs,
                        rows: end - start,
                        first_token: start as u64,
                        lasting: &[1, 1],
                        owners: &[],
                    },
                )
            }
            .unwrap();
        }
        exec.finish(&mut drv).unwrap();
        // Verify free_share(8) < 8_000 * 4 = 32_000 is triggered at tighter limit as well;
        // run with exact limit where `chunks == 0` -> Spill succeeds cleanly.
        run_execution(&exec, &mut [drv], &[0, 0]).unwrap();
        let got = collect_output(Arc::clone(&spec), &exec, &[2], &hb_alloc);
        assert_eq!(got.len(), n);
        for i in 0..8_000 {
            assert_bits_eq(
                decode_f64(&got[i][0]),
                vals[i + 8_000],
                &format!("hist-budget spill row={i}"),
            );
            assert!(decode_f64(&got[i + 8_000][0]).is_nan());
        }
        drop((exec, spec, hb_alloc));
        assert_eq!(hb_tas.rss_mem_used(), 0);
    }

    // 4) [M1] Variable-width key lasting flags (`0` transient, `1` lasting, `2` mapping-only
    //    lasting) and single-copy arena memory verification.
    {
        let distinct = 200usize;
        let repeats = 4usize;
        let n = distinct * repeats;
        let str_len = 256usize;
        let types = vec![SqlType::VARCHAR, SqlType::DOUBLE];
        let rows_data: Vec<Vec<Option<Vec<u8>>>> = (0..n)
            .map(|i| {
                let k = format!("k{:04}_{}", i % distinct, "x".repeat(str_len - 6)).into_bytes();
                let v = (i as f64).to_le_bytes().to_vec();
                vec![Some(k), Some(v)]
            })
            .collect();
        let relation = Relation::new(types, rows_data, 1, &mut rng);

        let mut rss_by_flag = [0usize; 3];
        for (slot, &lasting_flag) in [0u8, 1u8, 2u8].iter().enumerate() {
            let m1_tas = TestAllocatorState::new();
            let m1_alloc = m1_tas.allocator();
            let kept = [
                Kept { column: 0, ty: SqlType::VARCHAR, is_output: false },
                Kept { column: 1, ty: SqlType::DOUBLE, is_output: false },
            ];
            let order = SpecOrder {
                keys: &[],
                delivered_keys: 0,
                has_exact_peers: false,
            };
            let call = [CallOver {
                family: Family::Lead,
                args: &[1],
                result: SqlType::DOUBLE,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[1],
                position: 0,
                order: 0,
            }];
            let spec = Arc::new_in(
                WindowSpec::new(
                    &[(0, SqlType::VARCHAR)],
                    &kept,
                    &[order],
                    &call,
                    None,
                    &m1_alloc,
                )
                .unwrap(),
                m1_alloc.clone(),
            );
            let exec = WindowExecution::new(Arc::clone(&spec), n as u64, 0, &m1_alloc).unwrap();
            let mut drv = WindowDriver::new(Arc::clone(&spec), &m1_alloc).unwrap();
            let mut held = Vec::new();
            for start in (0..n).step_by(200) {
                let end = n.min(start + 200);
                let batch = relation.batch(&relation.rows[start..end], &mut rng);
                unsafe {
                    drv.push(
                        &exec,
                        &WindowInput {
                            columns: &batch.descs,
                            rows: end - start,
                            first_token: start as u64,
                            lasting: &[lasting_flag, lasting_flag],
                            owners: &[],
                        },
                    )
                }
                .unwrap();
                if lasting_flag & 1 != 0 {
                    held.push(batch);
                } else {
                    // Immediately free transient input (including `lasting_flag == 2`, where only
                    // bit 1 is set and value buffers are transient!).
                    batch.end();
                }
            }
            rss_by_flag[slot] = m1_tas.rss_mem_used();
            exec.finish(&mut drv).unwrap();
            run_execution(&exec, &mut [drv], &relation.symbols()).unwrap();
            let got = collect_output(Arc::clone(&spec), &exec, &[2], &m1_alloc);
            assert_eq!(got.len(), n);
            for (i, row) in got.iter().enumerate() {
                let expected = if i + distinct < n {
                    (i + distinct) as f64
                } else {
                    f64::NAN
                };
                assert_bits_eq(
                    decode_f64(&row[0]),
                    expected,
                    &format!("M1 lasting_flag={lasting_flag} row={i}"),
                );
            }
            for b in held {
                b.end();
            }
            drop((exec, spec, m1_alloc));
            assert_eq!(m1_tas.rss_mem_used(), 0);
        }
        // `lasting = 1` skips copying 200 * 256 = 51.2 KiB of key texts; `lasting = 0` copies ONCE
        // (not twice, so overhead vs `lasting = 1` stays well below 2x payload).
        let payload = distinct * str_len;
        let copied_bytes = rss_by_flag[0].saturating_sub(rss_by_flag[1]);
        assert!(
            copied_bytes < payload + 32 * 1024,
            "M1 transient key texts should be copied once (~{payload}B), diff was {copied_bytes}B (transient={} lasting={})",
            rss_by_flag[0],
            rss_by_flag[1]
        );
    }

    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn f8_narrow_radix_scatter_all_consumers_and_tiers() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    // 1) RadixPrefixSumTask across all ISA tiers (including empty buckets & SIMD tails).
    for &buckets in &[2usize, 7, 8, 9, 16, 17, 64, 129, 256] {
        for &tasks in &[1usize, 2, 5, 11] {
            let mut input = vec![0u32; tasks * buckets];
            for t in 0..tasks {
                for b in 0..buckets {
                    input[t * buckets + b] = if b % 5 == 2 {
                        0
                    } else {
                        ((t * 13 + b * 3 + 1) % 23) as u32
                    };
                }
            }
            let mut ref_offsets = input.clone();
            let mut ref_starts = vec![0u32; buckets + 1];
            let mut ref_cursor = 0u32;
            for b in 0..buckets {
                ref_starts[b] = ref_cursor;
                for t in 0..tasks {
                    let v = ref_offsets[t * buckets + b];
                    ref_offsets[t * buckets + b] = ref_cursor;
                    ref_cursor += v;
                }
            }
            ref_starts[buckets] = ref_cursor;

            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                let mut got_offsets = input.clone();
                let mut got_starts = vec![0u32; buckets + 1];
                let got_cursor = radix_prefix_sum_with_tier(
                    tier,
                    &mut got_offsets,
                    &mut got_starts,
                    buckets,
                    tasks,
                );
                got_starts[buckets] = got_cursor;
                assert_eq!(
                    got_cursor, ref_cursor,
                    "RadixPrefixSumTask b={buckets} t={tasks} {tier:?}"
                );
                assert_eq!(
                    got_offsets, ref_offsets,
                    "RadixPrefixSumTask offsets b={buckets} t={tasks} {tier:?}"
                );
                assert_eq!(
                    got_starts, ref_starts,
                    "RadixPrefixSumTask starts b={buckets} t={tasks} {tier:?}"
                );
            }
        }
    }

    // 2) Tight `query_limit` degradation of `RadixScatter` (pinning [M2] `free_share(4)`).
    {
        let n = 3_000usize;
        let okey: Vec<i64> = (0..n).map(|i| ((i * 97) % n) as i64).collect();
        let vals: Vec<f64> = (0..n).map(|i| (i as f64) * 1.25).collect();
        let mut perm: Vec<usize> = (0..n).collect();
        perm.sort_by_key(|&r| (okey[r], r));

        // 220 KiB total limit: holds input + sort + output (~140 KiB), leaving ~80 KiB free so
        // `free_share(4) ~= 20 KiB < extra_bytes (~38 KiB)`, forcing RadixScatter to degrade to
        // direct scatter cleanly instead of starving evaluation!
        let m2_tas = TestAllocatorState::new();
        m2_tas.set_mem_rss_limit(220 * 1024);
        let m2_alloc = m2_tas.allocator();
        let kept = [
            Kept { column: 0, ty: SqlType::LONG, is_output: false },
            Kept { column: 1, ty: SqlType::DOUBLE, is_output: false },
        ];
        let odesc = [KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            ..KeyDesc::default()
        }];
        let order = SpecOrder {
            keys: &odesc,
            delivered_keys: 0,
            has_exact_peers: false,
        };
        let call = [CallOver {
            family: Family::Avg,
            args: &[1],
            result: SqlType::DOUBLE,
            frame: Frame::from_legacy(false, -7, 0, false).unwrap(),
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
            order: 0,
        }];
        let spec = Arc::new_in(
            WindowSpec::new(&[], &kept, &[order], &call, None, &m2_alloc).unwrap(),
            m2_alloc.clone(),
        );
        let exec = WindowExecution::new(Arc::clone(&spec), n as u64, 0, &m2_alloc).unwrap();
        let mut drv = WindowDriver::new(Arc::clone(&spec), &m2_alloc).unwrap();
        for start in (0..n).step_by(1024) {
            let end = n.min(start + 1024);
            let descs = [
                fixed_desc(&okey[start..end], SqlType::LONG, 0),
                fixed_desc(&vals[start..end], SqlType::DOUBLE, 0),
            ];
            unsafe {
                drv.push(
                    &exec,
                    &WindowInput {
                        columns: &descs,
                        rows: end - start,
                        first_token: start as u64,
                        lasting: &[1, 1],
                        owners: &[],
                    },
                )
            }
            .unwrap();
        }
        exec.finish(&mut drv).unwrap();
        run_execution(&exec, &mut [drv], &[0, 0]).unwrap();
        let got = collect_output(Arc::clone(&spec), &exec, &[2], &m2_alloc);
        assert_eq!(got.len(), n);
        for (pos, &row) in perm.iter().enumerate() {
            let lo = pos.saturating_sub(7);
            let exp: f64 =
                perm[lo..=pos].iter().map(|&r| vals[r]).sum::<f64>() / (pos - lo + 1) as f64;
            let got_v = decode_f64(&got[row][0]);
            assert!((got_v - exp).abs() <= 1e-9 * exp.abs().max(1.0));
        }
        drop((exec, spec, m2_alloc));
        assert_eq!(m2_tas.rss_mem_used(), 0);
    }

    // 3) Staged-output (`Order::Narrow` + `RadixScatter`, n = 2_500 >= 2_048) coverage for every
    //    remaining `output_order()` consumer:
    //    - Ranking (`RowNumber`, `Rank`, `DenseRank`, `Ntile`, `PercentRank`, `CumeDist`)
    //    - MovingAverage (`Ema`, `Vwema`)
    //    - WholePartition (`Family::Group` `Sum`)
    //    - ParallelPercentile + MultiPercentile (`View` 1D DOUBLE[] array)
    //    - LeastOfOthers (`Min(DOUBLE)` with `is_excluding_current = true`)
    //    - SharedSlidingDoubles (`Sum`, `Avg`, `StddevSamp`, `Min`, `Max`)
    //    - Subsample (`Uniform`, `M4`, `Lttb`, `Sdt`)
    //    Compare scrambled `delivered_keys = 0` (triggers RadixScatter!) against pre-sorted
    //    `delivered_keys = 1` (Order::Same, zero staging!).
    {
        let n = 2_500usize;
        // Generate scrambled timestamps (strictly distinct once sorted) and a tie-bearing key
        // order for Ranking peer groups.
        let mut perm: Vec<usize> = (0..n).collect();
        for i in (1..n).rev() {
            let j = rng.random_range(0..=i);
            perm.swap(i, j);
        }
        let mut ts = vec![0i64; n];
        let mut peer_key = vec![0i64; n];
        let mut val_x = vec![0.0f64; n];
        let mut val_w = vec![0.0f64; n];
        for (pos, &orig_row) in perm.iter().enumerate() {
            ts[orig_row] = (pos as i64) * 1_000;
            peer_key[orig_row] = (pos / 5) as i64; // 5-row peer groups in sorted order
            val_x[orig_row] = ((pos as f64) * 0.13).sin() * 50.0 + (pos % 19) as f64;
            val_w[orig_row] = ((pos % 11) + 1) as f64;
        }
        let ts_sorted: Vec<i64> = perm.iter().map(|&r| ts[r]).collect();
        let peer_sorted: Vec<i64> = perm.iter().map(|&r| peer_key[r]).collect();
        let x_sorted: Vec<f64> = perm.iter().map(|&r| val_x[r]).collect();
        let w_sorted: Vec<f64> = perm.iter().map(|&r| val_w[r]).collect();

        let kept = [
            Kept {
                column: 0,
                ty: SqlType::TIMESTAMP_MICRO,
                is_output: false,
            },
            Kept { column: 1, ty: SqlType::LONG, is_output: false },
            Kept { column: 2, ty: SqlType::DOUBLE, is_output: false },
            Kept { column: 3, ty: SqlType::DOUBLE, is_output: false },
        ];
        let ts_desc = [KeyDesc {
            column: 0,
            ty: SqlType::TIMESTAMP_MICRO.code(),
            ..KeyDesc::default()
        }];
        let peer_desc = [KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            ..KeyDesc::default()
        }];

        let ema_params = [f64::to_bits(0.25) as i64, 0];
        let group_sum_params = [AggFunction::Sum as i64];
        let p50_params = [0i64, 0, f64::to_bits(0.5) as i64];
        let multi_p_params = [
            0i64,
            1,
            f64::to_bits(0.25) as i64,
            f64::to_bits(0.75) as i64,
        ];
        let sliding_frame = Frame::from_legacy(false, -15, 0, false).unwrap();
        let excl_frame =
            Frame::from_legacy(false, UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING, true).unwrap();
        let uniform_params = [50i64, 100_000];
        let bucket_params = [20i64, 100_000, 0];
        let sdt_params = [f64::to_bits(2.5) as i64];

        let calls = [
            // Order 1 (peer_key): Ranking consumers
            CallOver {
                family: Family::RowNumber,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 1,
            },
            CallOver {
                family: Family::Rank,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 1,
            },
            CallOver {
                family: Family::DenseRank,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 1,
            },
            CallOver {
                family: Family::Ntile,
                args: &[],
                result: SqlType::LONG,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[5],
                position: 0,
                order: 1,
            },
            CallOver {
                family: Family::PercentRank,
                args: &[],
                result: SqlType::DOUBLE,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 1,
            },
            CallOver {
                family: Family::CumeDist,
                args: &[],
                result: SqlType::DOUBLE,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 1,
            },
            // Order 0 (ts): MovingAverage (`Ema`, `Vwema`)
            CallOver {
                family: Family::Ema,
                args: &[2],
                result: SqlType::DOUBLE,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &ema_params,
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Vwema,
                args: &[2, 3],
                result: SqlType::DOUBLE,
                frame: Frame::RUNNING,
                is_ignoring_nulls: false,
                params: &ema_params,
                position: 0,
                order: 0,
            },
            // WholePartition (`Family::Group` `Sum`)
            CallOver {
                family: Family::Group,
                args: &[2],
                result: SqlType::DOUBLE,
                frame: Frame::WHOLE,
                is_ignoring_nulls: false,
                params: &group_sum_params,
                position: 0,
                order: 0,
            },
            // ParallelPercentile + MultiPercentile (`View` 16-byte array)
            CallOver {
                family: Family::PercentileCont,
                args: &[2],
                result: SqlType::DOUBLE,
                frame: Frame::WHOLE,
                is_ignoring_nulls: false,
                params: &p50_params,
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::MultiPercentileCont,
                args: &[2],
                result: SqlType::double_array(1),
                frame: Frame::WHOLE,
                is_ignoring_nulls: false,
                params: &multi_p_params,
                position: 0,
                order: 0,
            },
            // LeastOfOthers
            CallOver {
                family: Family::Min,
                args: &[2],
                result: SqlType::DOUBLE,
                frame: excl_frame,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            // SharedSlidingDoubles (Sum + Avg + StddevSamp + Min + Max)
            CallOver {
                family: Family::Sum,
                args: &[2],
                result: SqlType::DOUBLE,
                frame: sliding_frame,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Avg,
                args: &[2],
                result: SqlType::DOUBLE,
                frame: sliding_frame,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::StddevSamp,
                args: &[2],
                result: SqlType::DOUBLE,
                frame: sliding_frame,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Min,
                args: &[2],
                result: SqlType::DOUBLE,
                frame: sliding_frame,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Max,
                args: &[2],
                result: SqlType::DOUBLE,
                frame: sliding_frame,
                is_ignoring_nulls: false,
                params: &[],
                position: 0,
                order: 0,
            },
            // Subsample (`Uniform`, `M4`, `Lttb`, `Sdt`)
            CallOver {
                family: Family::Uniform,
                args: &[],
                result: SqlType::BOOLEAN,
                frame: Frame::WHOLE,
                is_ignoring_nulls: false,
                params: &uniform_params,
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::M4,
                args: &[0, 2],
                result: SqlType::BOOLEAN,
                frame: Frame::WHOLE,
                is_ignoring_nulls: false,
                params: &bucket_params,
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Lttb,
                args: &[0, 2],
                result: SqlType::BOOLEAN,
                frame: Frame::WHOLE,
                is_ignoring_nulls: false,
                params: &bucket_params,
                position: 0,
                order: 0,
            },
            CallOver {
                family: Family::Sdt,
                args: &[0, 2],
                result: SqlType::BOOLEAN,
                frame: Frame::WHOLE,
                is_ignoring_nulls: false,
                params: &sdt_params,
                position: 0,
                order: 0,
            },
        ];

        let run_case = |t: &[i64], p: &[i64], x: &[f64], w: &[f64], delivered: i32| {
            let orders = [
                SpecOrder {
                    keys: &ts_desc,
                    delivered_keys: delivered,
                    has_exact_peers: false,
                },
                SpecOrder {
                    keys: &peer_desc,
                    delivered_keys: delivered,
                    has_exact_peers: false,
                },
            ];
            let spec = Arc::new_in(
                WindowSpec::new(&[], &kept, &orders, &calls, Some(0), &allocator).unwrap(),
                allocator.clone(),
            );
            let exec = WindowExecution::new(Arc::clone(&spec), n as u64, 0, &allocator).unwrap();
            let mut drivers = [
                WindowDriver::new(Arc::clone(&spec), &allocator).unwrap(),
                WindowDriver::new(Arc::clone(&spec), &allocator).unwrap(),
            ];
            let mid = n / 2;
            for (d_idx, range) in [0..mid, mid..n].into_iter().enumerate() {
                let mut offset = range.start;
                while offset < range.end {
                    let end = range.end.min(offset + 1024);
                    let descs = [
                        fixed_desc(&t[offset..end], SqlType::TIMESTAMP_MICRO, 0),
                        fixed_desc(&p[offset..end], SqlType::LONG, 0),
                        fixed_desc(&x[offset..end], SqlType::DOUBLE, 0),
                        fixed_desc(&w[offset..end], SqlType::DOUBLE, 0),
                    ];
                    unsafe {
                        drivers[d_idx].push(
                            &exec,
                            &WindowInput {
                                columns: &descs,
                                rows: end - offset,
                                first_token: offset as u64,
                                lasting: &[1; 4],
                                owners: &[],
                            },
                        )
                    }
                    .unwrap();
                    offset = end;
                }
                exec.finish(&mut drivers[d_idx]).unwrap();
            }
            run_execution(&exec, &mut drivers, &[0; 4]).unwrap();
            let out_cols: Vec<u32> = (4..4 + calls.len() as u32).collect();
            collect_output(Arc::clone(&spec), &exec, &out_cols, &allocator)
        };

        // Staged (`delivered_keys = 0` on scrambled input -> Order::Narrow + RadixScatter!)
        let got_staged = run_case(&ts, &peer_key, &val_x, &val_w, 0);
        // Oracle (`delivered_keys = 1` on pre-sorted input -> Order::Same, no staging!)
        let exp_sorted = run_case(&ts_sorted, &peer_sorted, &x_sorted, &w_sorted, 1);

        // Order 0 (`ts`) has unique keys => exact permutation `perm`.
        // Order 1 (`peer_key`) has 5-row peer ties broken stably by input row => `peer_perm`.
        let mut peer_perm: Vec<usize> = (0..n).collect();
        peer_perm.sort_by_key(|&r| (peer_key[r], r));

        assert_eq!(got_staged.len(), n);
        assert_eq!(exp_sorted.len(), n);
        for pos in 0..n {
            for (col, call) in calls.iter().enumerate().take(6) {
                let orig_row = peer_perm[pos];
                assert_eq!(
                    got_staged[orig_row][col], exp_sorted[pos][col],
                    "F8 staged ranking consumer col={col} ({:?}) pos={pos} orig_row={orig_row}",
                    call.family
                );
            }
            let orig_row = perm[pos];
            for (col, call) in calls.iter().enumerate().skip(6) {
                assert_eq!(
                    got_staged[orig_row][col], exp_sorted[pos][col],
                    "F8 staged consumer col={col} ({:?}) pos={pos} orig_row={orig_row}",
                    call.family
                );
            }
        }
    }

    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}
