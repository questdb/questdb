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

//! Exhaustive unit tests for Pillar 1: [`ParallelPercentile`] (single-thread zero-tax fast path
//! and multi-thread adaptive radix-histogram selection) and parallel spanning [`WholePartition`]
//! (including deferred [`crate::kernel::agg::union::Waiting`] hash-set merges and OOM safety).

use super::*;
use crate::allocator::AcVec;
use crate::kernel::agg::distinct::Distinct;
use crate::kernel::agg::histogram::ApproxPercentile;
use crate::kernel::agg::percentile::{discrete_index, interpolate, Percentiles};
use crate::kernel::expr::array::Array;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::view::View;
use crate::kernel::fixtures::breach_everywhere;
use crate::kernel::window::arguments::Argument;
use crate::kernel::window::percentile::{ParallelPercentile, RadixKey};
use crate::kernel::window::whole::WholePartition;
use crate::kernel::window::TASK;
use std::collections::HashSet;

const POS: i64 = 17;

/// Runs every round of `function`, executing `prepare`, `evaluate`, and `go_on` concurrently
/// across up to 4 threads so concurrent refine/gather/union/write paths are always stressed.
fn run_parallel(
    function: &mut dyn Function,
    rows: &Rows,
    allocator: &QdbAllocator,
    rng: &mut StdRng,
) -> KernelResult<()> {
    let tasks = tasks_of(rows.len());
    let run_items = |count: usize,
                     rng: &mut StdRng,
                     body: &(dyn Fn(usize) -> KernelResult<()> + Sync)|
     -> KernelResult<()> {
        if count == 0 {
            return Ok(());
        }
        let mut order: Vec<usize> = (0..count).collect();
        order.shuffle(rng);
        let next = AtomicUsize::new(0);
        let first_err: std::sync::Mutex<Option<crate::kernel::error::KernelError>> =
            std::sync::Mutex::new(None);
        std::thread::scope(|scope| {
            for _ in 0..4.min(count) {
                scope.spawn(|| {
                    while let Some(&item) = order.get(next.fetch_add(1, Ordering::Relaxed)) {
                        if let Err(err) = body(item) {
                            let mut guard = first_err.lock().unwrap();
                            if guard.is_none() {
                                *guard = Some(err);
                            }
                            break;
                        }
                    }
                });
            }
        });
        if let Some(err) = first_err.into_inner().unwrap() {
            return Err(err);
        }
        Ok(())
    };

    if function.is_prepared() {
        let f: &dyn Function = &*function;
        run_items(tasks, rng, &|task| f.prepare(rows, task))?;
    }
    function.link(rows)?;
    {
        let f: &dyn Function = &*function;
        run_items(tasks, rng, &|task| {
            evaluate([f].into_iter(), rows, task, Tier::detect(), allocator)
        })?;
    }
    loop {
        let calls = function.rest()?;
        if calls == 0 {
            break;
        }
        let f: &dyn Function = &*function;
        run_items(calls, rng, &|call| f.go_on(rows, call))?;
    }
    Ok(())
}

fn ref_cont_f64(sorted: &[f64], p: f64) -> f64 {
    let place = p * (sorted.len() - 1) as f64;
    let lo_idx = place.floor() as usize;
    let frac = place - lo_idx as f64;
    if frac > 0.0 {
        interpolate(sorted[lo_idx], sorted[lo_idx + 1], frac)
    } else {
        sorted[lo_idx]
    }
}

fn ref_disc<T: Copy>(sorted: &[T], p: f64) -> T {
    sorted[discrete_index(p, sorted.len())]
}

fn check_parallel_percentile_f64<const IS_CONT: bool>(
    kind: Kind,
    lengths: &[usize],
    values: &[f64],
    params: &[i64],
    is_list: bool,
    workers: usize,
    rng: &mut StdRng,
) {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut layout = Layout::new(kind, lengths, rng, allocator.clone());
    let partitions = layout.marks(&layout.starts);
    let cells = layout.store(0, values);
    let list_ty = SqlType::double_array(1);
    let out_ty = if is_list { list_ty } else { SqlType::DOUBLE };
    let results = if is_list {
        layout.cells::<View>(1)
    } else {
        layout.cells::<f64>(1)
    };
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
    let percentiles = Percentiles::new(params, out_ty, &allocator).unwrap();
    let is_bad = percentiles.has_failure();
    let fractions: Vec<f64> = percentiles.fractions.iter().copied().collect();

    // SAFETY: layout holds values in column 0 and result cells in column 1.
    let mut func = unsafe {
        ParallelPercentile::<f64, IS_CONT>::new(
            percentiles,
            cells,
            results,
            &rows,
            workers,
            &allocator,
        )
    }
    .unwrap();
    run_parallel(&mut func, &rows, &allocator, rng).unwrap();

    let mut failed = FailedCells::new(&allocator);
    func.failures().unwrap().move_to(0, &mut failed).unwrap();
    failed.sort();

    let singles = if is_list {
        vec![]
    } else {
        layout.load::<f64>(1)
    };
    let views = if is_list {
        layout.load::<View>(1)
    } else {
        vec![]
    };

    for pos in 0..values.len() {
        let (start, end) = layout.partition(pos);
        let mut valid: Vec<f64> = values[start..end]
            .iter()
            .copied()
            .filter(|v| v.is_finite())
            .collect();
        valid.sort_by(f64::total_cmp);
        let row_failed = failed.find(rows.order.row(pos) as u64, 0).is_some();
        assert_eq!(
            row_failed,
            is_bad && !valid.is_empty(),
            "failure mismatch at pos {pos}, workers={workers}"
        );

        if is_list {
            // SAFETY: views stay valid while `func` is alive.
            let arr = unsafe { Array::read(views[pos], list_ty) }.unwrap();
            if valid.is_empty() || is_bad {
                assert!(arr.is_none(), "expected NULL array at pos {pos}");
            } else {
                let arr = arr.expect("expected non-null array");
                let mut got = vec![0.0f64; fractions.len()];
                arr.copy_to(&mut got).unwrap();
                for (i, &p) in fractions.iter().enumerate() {
                    let expected = if IS_CONT {
                        ref_cont_f64(&valid, p)
                    } else {
                        ref_disc(&valid, p)
                    };
                    assert_eq!(
                        got[i].to_bits(),
                        expected.to_bits(),
                        "array elem {i} (p={p}) at pos {pos}, workers={workers}: got={}, expected={}",
                        got[i],
                        expected
                    );
                }
            }
        } else if valid.is_empty() || is_bad {
            assert!(
                singles[pos].is_nan(),
                "expected NaN at pos {pos}, got {}",
                singles[pos]
            );
        } else {
            let p = fractions[0];
            let expected = if IS_CONT {
                ref_cont_f64(&valid, p)
            } else {
                ref_disc(&valid, p)
            };
            assert_eq!(
                singles[pos].to_bits(),
                expected.to_bits(),
                "scalar (p={p}) at pos {pos}, workers={workers}: got={}, expected={}",
                singles[pos],
                expected
            );
        }
    }
    drop(failed);
    drop(func);
    drop(partitions);
    drop(layout);
    assert_eq!(state.tagged_used(), 0);
}

fn check_parallel_percentile_i64(
    kind: Kind,
    lengths: &[usize],
    values: &[i64],
    params: &[i64],
    is_list: bool,
    workers: usize,
    rng: &mut StdRng,
) {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut layout = Layout::new(kind, lengths, rng, allocator.clone());
    let partitions = layout.marks(&layout.starts);
    let cells = layout.store(0, values);
    let list_ty = SqlType::double_array(1);
    let out_ty = if is_list { list_ty } else { SqlType::LONG };
    let results = if is_list {
        layout.cells::<View>(1)
    } else {
        layout.cells::<i64>(1)
    };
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
    let percentiles = Percentiles::new(params, out_ty, &allocator).unwrap();
    let is_bad = percentiles.has_failure();
    let fractions: Vec<f64> = percentiles.fractions.iter().copied().collect();

    // SAFETY: layout holds values in column 0 and result cells in column 1.
    let mut func = unsafe {
        ParallelPercentile::<i64, false>::new(
            percentiles,
            cells,
            results,
            &rows,
            workers,
            &allocator,
        )
    }
    .unwrap();
    run_parallel(&mut func, &rows, &allocator, rng).unwrap();

    let mut failed = FailedCells::new(&allocator);
    func.failures().unwrap().move_to(0, &mut failed).unwrap();
    failed.sort();

    let singles = if is_list {
        vec![]
    } else {
        layout.load::<i64>(1)
    };
    let views = if is_list {
        layout.load::<View>(1)
    } else {
        vec![]
    };

    for pos in 0..values.len() {
        let (start, end) = layout.partition(pos);
        let mut valid: Vec<i64> = values[start..end]
            .iter()
            .copied()
            .filter(|&v| v != i64::MIN)
            .collect();
        valid.sort_unstable();
        let row_failed = failed.find(rows.order.row(pos) as u64, 0).is_some();
        assert_eq!(row_failed, is_bad && !valid.is_empty());

        if is_list {
            // SAFETY: views stay valid while `func` is alive.
            let arr = unsafe { Array::read(views[pos], list_ty) }.unwrap();
            if valid.is_empty() || is_bad {
                assert!(arr.is_none());
            } else {
                let arr = arr.unwrap();
                let mut got = vec![0.0f64; fractions.len()];
                arr.copy_to(&mut got).unwrap();
                for (i, &p) in fractions.iter().enumerate() {
                    let expected = ref_disc(&valid, p) as f64;
                    assert_eq!(got[i].to_bits(), expected.to_bits());
                }
            }
        } else if valid.is_empty() || is_bad {
            assert_eq!(singles[pos], i64::MIN);
        } else {
            let expected = ref_disc(&valid, fractions[0]);
            assert_eq!(singles[pos], expected);
        }
    }
    drop(failed);
    drop(func);
    drop(partitions);
    drop(layout);
    assert_eq!(state.tagged_used(), 0);
}

#[test]
fn radix_key_round_trip_and_order() {
    let f64_samples = [
        f64::MIN,
        -1e100,
        -1.0,
        -f64::MIN_POSITIVE,
        -f64::from_bits(1),
        -0.0,
        0.0,
        f64::from_bits(1),
        f64::MIN_POSITIVE,
        1.0,
        150.0,
        150.001,
        1e100,
        f64::MAX,
    ];
    for w in f64_samples.windows(2) {
        let (v0, k0) = w[0].to_radix_key();
        let (v1, k1) = w[1].to_radix_key();
        assert!(v0 && v1);
        assert!(k0 < k1, "radix order failed for {:?} vs {:?}", w[0], w[1]);
        assert_eq!(f64::from_radix_key(k0).to_bits(), w[0].to_bits());
        assert_eq!(f64::from_radix_key(k1).to_bits(), w[1].to_bits());
    }
    for non_finite in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -f64::NAN] {
        assert!(!non_finite.to_radix_key().0);
    }

    let i64_samples = [i64::MIN + 1, -1_000_000, -1, 0, 1, 1_000_000, i64::MAX];
    for w in i64_samples.windows(2) {
        let (v0, k0) = w[0].to_radix_key();
        let (v1, k1) = w[1].to_radix_key();
        assert!(v0 && v1);
        assert!(k0 < k1);
        assert_eq!(i64::from_radix_key(k0), w[0]);
        assert_eq!(i64::from_radix_key(k1), w[1]);
    }
    assert!(!i64::MIN.to_radix_key().0);
}

#[test]
fn parallel_percentile_matches_oracle_across_sizes_and_workers() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for workers in [1usize, 4] {
        // Boundary sizes around TASK (256 in test) and LOCAL_RADIX_MIN (64 in test).
        for &(kind, len) in &[
            (Kind::Same, 0usize),
            (Kind::Same, 1),
            (Kind::Narrow, 63),
            (Kind::Wide, 64),
            (Kind::Same, 256),
            (Kind::Narrow, 257),
            (Kind::Wide, 600),
            (Kind::Same, 1_200),
        ] {
            let lengths = if len == 0 { vec![] } else { vec![len] };
            let f64_vals: Vec<f64> = (0..len)
                .map(|i| {
                    if i % 13 == 0 {
                        f64::NAN
                    } else if i % 29 == 0 {
                        f64::INFINITY
                    } else if i % 31 == 0 {
                        f64::NEG_INFINITY
                    } else {
                        rng.random_range(-1_000.0..1_000.0)
                    }
                })
                .collect();
            let i64_vals: Vec<i64> = (0..len)
                .map(|i| {
                    if i % 11 == 0 {
                        i64::MIN
                    } else {
                        rng.random_range(-1_000_000..=1_000_000)
                    }
                })
                .collect();

            // Scalar CONT and DISC.
            for p in [0.0f64, 0.25, 0.5, 0.99, 1.0] {
                let params = [POS, 0, p.to_bits() as i64];
                check_parallel_percentile_f64::<true>(
                    kind, &lengths, &f64_vals, &params, false, workers, &mut rng,
                );
                check_parallel_percentile_f64::<false>(
                    kind, &lengths, &f64_vals, &params, false, workers, &mut rng,
                );
                check_parallel_percentile_i64(
                    kind, &lengths, &i64_vals, &params, false, workers, &mut rng,
                );
            }

            // Empty ARRAY[], NULL_LIST, NESTED_LIST, invalid p, and 12 unsorted+duplicate p
            // (exceeding MAX_CONCURRENT_REFINE = 8).
            let empty_arr = [POS, 1];
            check_parallel_percentile_f64::<true>(
                kind, &lengths, &f64_vals, &empty_arr, true, workers, &mut rng,
            );
            let null_list = [POS, 2];
            check_parallel_percentile_f64::<true>(
                kind, &lengths, &f64_vals, &null_list, true, workers, &mut rng,
            );
            let nested_list = [POS, 3];
            check_parallel_percentile_f64::<false>(
                kind,
                &lengths,
                &f64_vals,
                &nested_list,
                true,
                workers,
                &mut rng,
            );
            let bad_scalar = [POS, 0, 1.5f64.to_bits() as i64];
            check_parallel_percentile_f64::<true>(
                kind,
                &lengths,
                &f64_vals,
                &bad_scalar,
                false,
                workers,
                &mut rng,
            );

            let many = [
                0.95f64, 0.0, 0.5, 0.5, 1.0, 0.01, 0.1, 0.2, 0.3, 0.4, 0.6, 0.7, 0.8, 0.9,
            ];
            let mut many_params = vec![POS, 1];
            many_params.extend(many.iter().map(|p| p.to_bits() as i64));
            check_parallel_percentile_f64::<true>(
                kind,
                &lengths,
                &f64_vals,
                &many_params,
                true,
                workers,
                &mut rng,
            );
            check_parallel_percentile_i64(
                kind,
                &lengths,
                &i64_vals,
                &many_params,
                true,
                workers,
                &mut rng,
            );
        }

        // Skewed mix: giant spanning partition + tiny local partitions + another spanning partition.
        let skewed = [650usize, 1, 3, 256, 400, 2, 70, 5];
        let total: usize = skewed.iter().sum();
        let vals: Vec<f64> = (0..total)
            .map(|i| {
                // Make partition 1 (len 1) and partition 5 (len 2) all-NULL.
                if i == 650 || (1310..1312).contains(&i) {
                    f64::NAN
                } else {
                    150.0 + (i as f64) * 1e-6
                }
            })
            .collect();
        let params = [
            POS,
            1,
            0.0f64.to_bits() as i64,
            0.5f64.to_bits() as i64,
            0.99f64.to_bits() as i64,
            1.0f64.to_bits() as i64,
        ];
        check_parallel_percentile_f64::<true>(
            Kind::Narrow,
            &skewed,
            &vals,
            &params,
            true,
            workers,
            &mut rng,
        );
    }
}

#[test]
fn parallel_percentile_edge_values_and_distributions() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let n = 800usize;
    let lengths = [n];
    let list_params = [
        POS,
        1,
        0.0f64.to_bits() as i64,
        0.25f64.to_bits() as i64,
        0.5f64.to_bits() as i64,
        0.75f64.to_bits() as i64,
        1.0f64.to_bits() as i64,
    ];

    for workers in [1usize, 4] {
        // 1. All NULL (mix of NaN, +Inf, -Inf) with both valid and invalid p.
        let all_null: Vec<f64> = (0..n)
            .map(|i| match i % 3 {
                0 => f64::NAN,
                1 => f64::INFINITY,
                _ => f64::NEG_INFINITY,
            })
            .collect();
        check_parallel_percentile_f64::<true>(
            Kind::Same,
            &lengths,
            &all_null,
            &list_params,
            true,
            workers,
            &mut rng,
        );
        let invalid_p = [POS, 0, (-0.1f64).to_bits() as i64];
        check_parallel_percentile_f64::<true>(
            Kind::Same,
            &lengths,
            &all_null,
            &invalid_p,
            false,
            workers,
            &mut rng,
        );

        // 2. Mixed -0.0 and +0.0 (must preserve exact -0.0 sign bit!).
        let zeros: Vec<f64> = (0..n)
            .map(|i| if i % 2 == 0 { -0.0 } else { 0.0 })
            .collect();
        check_parallel_percentile_f64::<true>(
            Kind::Same,
            &lengths,
            &zeros,
            &list_params,
            true,
            workers,
            &mut rng,
        );
        check_parallel_percentile_f64::<false>(
            Kind::Same,
            &lengths,
            &zeros,
            &list_params,
            true,
            workers,
            &mut rng,
        );

        // 3. f64::MIN / f64::MAX interpolation overflow safety.
        let extremes: Vec<f64> = (0..n)
            .map(|i| if i < n / 2 { f64::MIN } else { f64::MAX })
            .collect();
        check_parallel_percentile_f64::<true>(
            Kind::Same,
            &lengths,
            &extremes,
            &list_params,
            true,
            workers,
            &mut rng,
        );

        // 4. All identical (1-pass O(1) min == max resolution).
        let constant = vec![42.5f64; n];
        check_parallel_percentile_f64::<true>(
            Kind::Same,
            &lengths,
            &constant,
            &list_params,
            true,
            workers,
            &mut rng,
        );

        // 5. Narrow financial range [150.0, 150.001] (triggers adaptive bit-jump Refine).
        let narrow: Vec<f64> = (0..n)
            .map(|i| 150.0 + ((i * 7919) % n) as f64 * (0.001 / n as f64))
            .collect();
        check_parallel_percentile_f64::<true>(
            Kind::Same,
            &lengths,
            &narrow,
            &list_params,
            true,
            workers,
            &mut rng,
        );

        // 6. Narrow financial range WITH a single outlier 0.0 (exercises is_sole_bin=false -> true!).
        let mut narrow_outlier = narrow.clone();
        narrow_outlier[n / 2] = 0.0;
        check_parallel_percentile_f64::<true>(
            Kind::Same,
            &lengths,
            &narrow_outlier,
            &list_params,
            true,
            workers,
            &mut rng,
        );

        // 7. Bimodal straddling lo/hi across separated Pass-1 buckets (even N, p = 0.5).
        let bimodal: Vec<f64> = (0..n)
            .map(|i| if i % 2 == 0 { 1.0 } else { 1e12 })
            .collect();
        check_parallel_percentile_f64::<true>(
            Kind::Same,
            &lengths,
            &bimodal,
            &list_params,
            true,
            workers,
            &mut rng,
        );

        // 8. Ties > GATHER_THRESHOLD (64 in test) reaching shift == 0!
        let heavy_ties: Vec<f64> = (0..n)
            .map(|i| match i % 5 {
                0..=2 => 100.0,
                3 => 100.0 + f64::from_bits(0x3FF0_0000_0000_0001) - 1.0,
                _ => 200.0,
            })
            .collect();
        check_parallel_percentile_f64::<true>(
            Kind::Same,
            &lengths,
            &heavy_ties,
            &list_params,
            true,
            workers,
            &mut rng,
        );

        // 9. i64 edge values: i64::MIN (NULL), i64::MIN + 1, -1, 0, 1, i64::MAX.
        let i64_edges: Vec<i64> = (0..n)
            .map(|i| match i % 6 {
                0 => i64::MIN,
                1 => i64::MIN + 1,
                2 => -1,
                3 => 0,
                4 => 1,
                _ => i64::MAX,
            })
            .collect();
        check_parallel_percentile_i64(
            Kind::Same,
            &lengths,
            &i64_edges,
            &list_params,
            true,
            workers,
            &mut rng,
        );
    }
}

#[test]
fn parallel_whole_partition_spanning_direct_and_deferred_union() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    // 1. Direct merge (< 4096 distinct) AND deferred parallel agg::union::Waiting (> 5000 distinct).
    for &(total_rows, cardinality, workers) in &[
        (900usize, 100i64, 1usize),
        (900, 100, 4),
        (12_000, 10_000, 1),
        (12_000, 10_000, 4),
    ] {
        let state = TestAllocatorState::new();
        let allocator = state.allocator();
        let lengths = [total_rows, 5, 300, 1];
        let full_len: usize = lengths.iter().sum();
        let mut layout = Layout::new(Kind::Same, &lengths, &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let values: Vec<i64> = (0..full_len)
            .map(|i| {
                if i % 97 == 0 {
                    i64::MIN
                } else {
                    (i as i64) % cardinality
                }
            })
            .collect();
        let arg = Argument { cells: layout.store(0, &values), width: 8 };
        let mut args = AcVec::new_in(allocator.clone());
        args.push(arg).unwrap();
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
        let agg = Box::new(Distinct::<i64>::new(Tier::detect()));
        // SAFETY: layout holds column 0 (i64) and result column 1 (i64).
        let mut func = unsafe {
            WholePartition::new(
                agg,
                args,
                SqlType::LONG,
                layout.cells::<i64>(1),
                &rows,
                Tier::detect(),
                workers,
                &allocator,
            )
        }
        .unwrap();
        run_parallel(&mut func, &rows, &allocator, &mut rng).unwrap();
        let out = layout.load::<i64>(1);
        let mut offset = 0usize;
        for &part_len in &lengths {
            let expected = values[offset..offset + part_len]
                .iter()
                .copied()
                .filter(|&v| v != i64::MIN)
                .collect::<HashSet<i64>>()
                .len() as i64;
            for (pos, &actual) in out.iter().enumerate().skip(offset).take(part_len) {
                assert_eq!(
                    actual, expected,
                    "count_distinct mismatch at pos {pos} (card={cardinality}, workers={workers})"
                );
            }
            offset += part_len;
        }
        drop(func);
        drop(partitions);
        drop(layout);
        assert_eq!(state.tagged_used(), 0);
    }

    // 1b. [TG2] Force genuine `agg::union::Waiting` 2-round `Marking -> Counting` AND
    // `WholePartition::Stage::Union -> Stage::Write` under `cfg!(test)` (`TASK = 256 < LARGE = 4096`),
    // asserting `rest() > 0` across all 3 deferred rounds AND zero-leak OOM via `breach_everywhere`.
    {
        use crate::kernel::agg::heap::Heap;
        use crate::kernel::agg::{Aggregate, Finish, SharedStates, State, States};
        use crate::kernel::expr::errors::CellErrors;
        use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};

        /// Test wrapper over `Distinct<i64>` that expands each encoded input row `(base, count)`
        /// (`v = (base << 10) | count`) into `count` consecutive distinct `i64` keys, so a single
        /// `TASK = 256` task builds either a dense `>= LARGE_BYTES (65_536)` byte set or a
        /// `>= LARGE (4_096)` hash table, genuinely driving `Stage::Union` (`Marking -> Counting`)
        /// and `Stage::Write`.
        struct ExpandDistinct {
            inner: Distinct<i64>,
            allocator: QdbAllocator,
        }

        impl Finish for ExpandDistinct {
            fn finish(
                &self,
                states: States,
                out: &mut OwnedVector,
                heap: &mut Heap,
                errors: &mut CellErrors,
            ) -> KernelResult<()> {
                self.inner.finish(states, out, heap, errors)
            }
        }

        impl Aggregate for ExpandDistinct {
            fn state_size(&self) -> usize {
                self.inner.state_size()
            }

            fn grows(&self) -> bool {
                self.inner.grows()
            }

            fn init(&self, states: States) {
                self.inner.init(states);
            }

            fn update(
                &self,
                args: &[Vector],
                sel: Sel,
                states: States,
                heap: &mut Heap,
            ) -> KernelResult<()> {
                self.inner.update(args, sel, states, heap)
            }

            fn update_all(
                &self,
                args: &[Vector],
                sel: Sel,
                state: State,
                heap: &mut Heap,
            ) -> KernelResult<()> {
                let encoded = args[0].values::<i64>()?;
                let mut buf = [0i64; 320];
                let mut vec = OwnedVector::new(8, self.allocator.clone());
                for i in 0..sel.len() {
                    let idx = sel.row(i);
                    let v = encoded[idx];
                    if v == i64::MIN {
                        continue;
                    }
                    let count = (v & 0x3FF) as usize;
                    let base = v >> 10;
                    debug_assert!(count <= buf.len());
                    for (k, slot) in buf.iter_mut().take(count).enumerate() {
                        *slot = base + k as i64;
                    }
                    // SAFETY: `buf` stays live for the duration of `update_all`.
                    unsafe {
                        vec.vector_mut()
                            .borrow(buf.as_ptr() as *const u8, count, false);
                    }
                    self.inner.update_all(
                        std::slice::from_ref(&*vec.vector_mut()),
                        Sel::All(count),
                        state,
                        heap,
                    )?;
                }
                Ok(())
            }

            fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
                self.inner.merge(into, from, heap)
            }
        }

        // Partition of 2 * TASK = 512 rows:
        // - Task 0 (rows 0..256): inserts dense `0..71_680` (256 * 280 = 71_680 >= LARGE_BYTES = 65_536),
        //   forcing a dense byte set in `Distinct<i64>`.
        // - Task 1 (rows 256..512): inserts 256 * 20 = 5_120 (>= LARGE = 4_096) keys: half overlap
        //   with Task 0 (`0..2_560`) and half are wide `(1 << 30) + k` (`2_560` new keys) so Task 1
        //   stays a hash table. Merging Task 0 (dense bytes) + Task 1 (large hash table) MUST run
        //   `Union` `Stage::Marking`, then `Stage::Counting`, then `WholePartition::Stage::Write`!
        let n = 2 * TASK;
        let mut encoded = Vec::with_capacity(n);
        let mut expected_set = HashSet::new();
        for i in 0..TASK {
            let base = (i as i64) * 280;
            let count = 280i64;
            encoded.push((base << 10) | count);
            for k in 0..count {
                expected_set.insert(base + k);
            }
        }
        for i in 0..TASK {
            let (base, count) = if i < TASK / 2 {
                ((i as i64) * 20, 20i64) // overlaps Task 0's dense byte set!
            } else {
                ((1i64 << 30) + ((i - TASK / 2) as i64) * 20, 20i64) // wide keys outside byte set!
            };
            encoded.push((base << 10) | count);
            for k in 0..count {
                expected_set.insert(base + k);
            }
        }
        let expected_count = expected_set.len() as i64;
        assert_eq!(expected_count, 71_680 + 2_560);

        // (i) Deterministic correctness + explicit assertion of 3 deferred rounds (Marking, Counting, Write).
        {
            let state = TestAllocatorState::new();
            let allocator = state.allocator();
            let mut layout = Layout::new(Kind::Same, &[n], &mut rng, allocator.clone());
            let partitions = layout.marks(&layout.starts);
            let arg = Argument { cells: layout.store(0, &encoded), width: 8 };
            let mut args = AcVec::new_in(allocator.clone());
            args.push(arg).unwrap();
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
            let agg = Box::new(ExpandDistinct {
                inner: Distinct::<i64>::new(Tier::detect()),
                allocator: allocator.clone(),
            });
            // SAFETY: layout holds column 0 (i64) and result column 1 (i64).
            let mut func = unsafe {
                WholePartition::new(
                    agg,
                    args,
                    SqlType::LONG,
                    layout.cells::<i64>(1),
                    &rows,
                    Tier::detect(),
                    4,
                    &allocator,
                )
            }
            .unwrap();
            let tasks = tasks_of(rows.len());
            for task in 0..tasks {
                func.prepare(&rows, task).unwrap();
            }
            func.link(&rows).unwrap();
            // Deferred Stage::Union means evaluate() returns None!
            assert!(func.evaluate(&rows, 0).unwrap().is_none());
            let mut deferred_rounds = 0usize;
            loop {
                let count = func.rest().unwrap();
                if count == 0 {
                    break;
                }
                deferred_rounds += 1;
                for call in 0..count {
                    func.go_on(&rows, call).unwrap();
                }
            }
            // Must execute at least 3 deferred rounds: Union::Marking, Union::Counting, and Stage::Write!
            assert!(
                deferred_rounds >= 3,
                "expected >= 3 deferred rounds (Marking -> Counting -> Write), got {deferred_rounds}"
            );
            let out = layout.load::<i64>(1);
            for (pos, &actual) in out.iter().enumerate() {
                assert_eq!(
                    actual, expected_count,
                    "ExpandDistinct mismatch at pos {pos}"
                );
            }
            drop(func);
            drop(partitions);
            drop(layout);
            assert_eq!(state.tagged_used(), 0);
        }

        // (ii) OOM fault injection across Stage::Union (Marking -> Counting) and Stage::Write: 0 leaked bytes!
        {
            let layout_state = TestAllocatorState::new();
            let layout_alloc = layout_state.allocator();
            let mut layout = Layout::new(Kind::Same, &[n], &mut rng, layout_alloc.clone());
            let partitions = layout.marks(&layout.starts);
            let arg_cells = layout.store(0, &encoded);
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
            breach_everywhere(|state| {
                let alloc = state.allocator();
                let mut args = AcVec::new_in(alloc.clone());
                args.push(Argument { cells: arg_cells, width: 8 })?;
                let agg = Box::new(ExpandDistinct {
                    inner: Distinct::<i64>::new(Tier::detect()),
                    allocator: alloc.clone(),
                });
                // SAFETY: layout holds column 0 and result column 1.
                let mut func = unsafe {
                    WholePartition::new(
                        agg,
                        args,
                        SqlType::LONG,
                        res_cells,
                        &rows,
                        Tier::detect(),
                        4,
                        &alloc,
                    )
                }?;
                run_parallel(&mut func, &rows, &alloc, &mut rng)
            });
            drop(partitions);
            drop(layout);
            assert_eq!(layout_state.tagged_used(), 0);
        }
    }

    // 2. approx_percentile spanning partition across 4 workers matches 1 worker.
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let n = 1_500usize;
    let values: Vec<f64> = (0..n).map(|i| (i as f64) * 0.5 + 1.0).collect();
    let mut outputs = Vec::new();
    for workers in [1usize, 4] {
        let mut layout = Layout::new(Kind::Same, &[n], &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let arg = Argument { cells: layout.store(0, &values), width: 8 };
        let mut args = AcVec::new_in(allocator.clone());
        args.push(arg).unwrap();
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
        let pct_params = [POS, 0, 0.5f64.to_bits() as i64];
        let pct = Percentiles::new(&pct_params, SqlType::DOUBLE, &allocator).unwrap();
        let agg = Box::new(ApproxPercentile::<f64>::new(3, pct, Tier::detect()).unwrap());
        // SAFETY: layout holds column 0 (f64) and result column 1 (f64).
        let mut func = unsafe {
            WholePartition::new(
                agg,
                args,
                SqlType::DOUBLE,
                layout.cells::<f64>(1),
                &rows,
                Tier::detect(),
                workers,
                &allocator,
            )
        }
        .unwrap();
        run_parallel(&mut func, &rows, &allocator, &mut rng).unwrap();
        let out = layout.load::<f64>(1);
        outputs.push(out[0]);
        for &v in &out {
            assert_eq!(v.to_bits(), out[0].to_bits());
        }
    }
    assert!(
        (outputs[0] - outputs[1]).abs() <= 1.0,
        "1w {} vs 4w {}",
        outputs[0],
        outputs[1]
    );
    assert_eq!(state.tagged_used(), 0);
}

#[test]
fn parallel_percentile_and_whole_partition_oom_zero_leaks() {
    let n = 600usize;
    let narrow: Vec<f64> = (0..n)
        .map(|i| 150.0 + ((i * 37) % n) as f64 * 1e-6)
        .collect();
    let list_params = [
        POS,
        1,
        0.25f64.to_bits() as i64,
        0.5f64.to_bits() as i64,
        0.75f64.to_bits() as i64,
    ];

    // 1. OOM at every allocation point in ParallelPercentile (both workers=1 and workers=4).
    for workers in [1usize, 4] {
        breach_everywhere(|tas| {
            let allocator = tas.allocator();
            let mut rng = StdRng::seed_from_u64(7);
            let mut layout = Layout::new(Kind::Same, &[n], &mut rng, allocator.clone());
            let partitions = Marks::of(n, std::iter::once(0), &allocator)?;
            let cells = layout.store(0, &narrow);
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
            let percentiles = Percentiles::new(&list_params, SqlType::double_array(1), &allocator)?;
            // SAFETY: layout holds column 0 (f64) and result column 1 (View).
            let mut func = unsafe {
                ParallelPercentile::<f64, true>::new(
                    percentiles,
                    cells,
                    layout.cells::<View>(1),
                    &rows,
                    workers,
                    &allocator,
                )
            }?;
            run_parallel(&mut func, &rows, &allocator, &mut rng)?;
            Ok(())
        });
    }

    // 2. OOM at every allocation point in spanning WholePartition (Distinct<i64>, workers=4).
    let distinct_vals: Vec<i64> = (0..n).map(|i| i as i64).collect();
    breach_everywhere(|tas| {
        let allocator = tas.allocator();
        let mut rng = StdRng::seed_from_u64(11);
        let mut layout = Layout::new(Kind::Same, &[n], &mut rng, allocator.clone());
        let partitions = Marks::of(n, std::iter::once(0), &allocator)?;
        let arg = Argument { cells: layout.store(0, &distinct_vals), width: 8 };
        let mut args = AcVec::new_in(allocator.clone());
        args.push(arg)?;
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
        let agg = Box::new(Distinct::<i64>::new(Tier::detect()));
        // SAFETY: layout holds column 0 (i64) and result column 1 (i64).
        let mut func = unsafe {
            WholePartition::new(
                agg,
                args,
                SqlType::LONG,
                layout.cells::<i64>(1),
                &rows,
                Tier::detect(),
                4,
                &allocator,
            )
        }?;
        run_parallel(&mut func, &rows, &allocator, &mut rng)?;
        Ok(())
    });
}

#[test]
fn parallel_percentile_subnormals_special_p_all_null_task_and_boundaries() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for workers in [1usize, 4] {
        // 1. Subnormals + tiny normals + signed zeros.
        let n = 4 * TASK;
        let subnormals: Vec<f64> = (0..n)
            .map(|i| match i % 10 {
                0 => -f64::MIN_POSITIVE,
                1 => -f64::MIN_POSITIVE / 16.0,
                2 => -f64::from_bits(1),
                3 => -0.0,
                4 => 0.0,
                5 => f64::from_bits(1),
                6 => f64::MIN_POSITIVE / 16.0,
                7 => f64::MIN_POSITIVE,
                8 => f64::NAN,
                _ => f64::from_bits(1 + (i as u64 % 64)),
            })
            .collect();
        let p_near_one = 1.0 - f64::EPSILON / 2.0; // 0x3FEF_FFFF_FFFF_FFFF
        let special_valid_list = [
            POS,
            1,
            (-0.0f64).to_bits() as i64,
            0.0f64.to_bits() as i64,
            0.5f64.to_bits() as i64,
            p_near_one.to_bits() as i64,
            1.0f64.to_bits() as i64,
        ];
        check_parallel_percentile_f64::<true>(
            Kind::Same,
            &[n],
            &subnormals,
            &special_valid_list,
            true,
            workers,
            &mut rng,
        );
        check_parallel_percentile_f64::<false>(
            Kind::Same,
            &[n],
            &subnormals,
            &special_valid_list,
            true,
            workers,
            &mut rng,
        );

        // 2. Special scalar p values: -0.0, 1 - eps/2, NaN, +Inf, -Inf.
        for p in [
            -0.0f64,
            p_near_one,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ] {
            let params = [POS, 0, p.to_bits() as i64];
            check_parallel_percentile_f64::<true>(
                Kind::Narrow,
                &[n],
                &subnormals,
                &params,
                false,
                workers,
                &mut rng,
            );
            check_parallel_percentile_f64::<false>(
                Kind::Narrow,
                &[n],
                &subnormals,
                &params,
                false,
                workers,
                &mut rng,
            );
        }

        // 3. All-NULL tasks inside a spanning partition (middle tasks 1 & 2 completely NULL).
        let mut sparse_f64 = vec![f64::NAN; n];
        let mut sparse_i64 = vec![i64::MIN; n];
        for i in 0..TASK {
            sparse_f64[i] = 10.0 + (i as f64) * 0.1;
            sparse_i64[i] = (i as i64) - 100;
        }
        for i in (3 * TASK)..n {
            sparse_f64[i] = 500.0 + (i as f64) * 0.25;
            sparse_i64[i] = 10_000 + i as i64;
        }
        check_parallel_percentile_f64::<true>(
            Kind::Same,
            &[n],
            &sparse_f64,
            &special_valid_list,
            true,
            workers,
            &mut rng,
        );
        check_parallel_percentile_i64(
            Kind::Same,
            &[n],
            &sparse_i64,
            &special_valid_list,
            true,
            workers,
            &mut rng,
        );

        // 4. Exact k * TASK boundaries with SPAN_THRESHOLD + 1 (= TASK + 1 in test).
        for boundary_lens in [
            vec![TASK, TASK + 1, TASK],
            vec![TASK + 1, TASK, TASK + 1],
            vec![2 * TASK, TASK + 1, 2 * TASK],
        ] {
            let total: usize = boundary_lens.iter().sum();
            let vals: Vec<f64> = (0..total)
                .map(|i| 100.0 + ((i * 257) % 1009) as f64 * 1e-4)
                .collect();
            check_parallel_percentile_f64::<true>(
                Kind::Narrow,
                &boundary_lens,
                &vals,
                &special_valid_list,
                true,
                workers,
                &mut rng,
            );
        }

        // 5. Mixed Pass-1 + refined gather buckets (tests O(1) Pass-1 LUT + separate refined scan).
        // 4 sparse Pass-1 bins (<= 30 rows each) + 2 dense narrow clusters (> 64 rows each).
        let mut mixed = Vec::new();
        for i in 0..20 {
            mixed.push(-1e6 + i as f64);
        }
        for i in 0..20 {
            mixed.push(-10.0 + i as f64 * 0.01);
        }
        for i in 0..200 {
            mixed.push(150.0 + i as f64 * 1e-6);
        }
        for i in 0..20 {
            mixed.push(500.0 + i as f64);
        }
        for i in 0..200 {
            mixed.push(1_000.0 + i as f64 * 1e-6);
        }
        for i in 0..20 {
            mixed.push(1e9 + i as f64);
        }
        let mixed_p = [
            POS,
            1,
            0.01f64.to_bits() as i64,
            0.06f64.to_bits() as i64,
            0.25f64.to_bits() as i64,
            0.52f64.to_bits() as i64,
            0.75f64.to_bits() as i64,
            0.99f64.to_bits() as i64,
        ];
        check_parallel_percentile_f64::<true>(
            Kind::Same,
            &[mixed.len()],
            &mixed,
            &mixed_p,
            true,
            workers,
            &mut rng,
        );
    }
}

#[test]
fn parallel_percentile_multi_round_refine_and_union_oom_and_errors() {
    let mut rng = StdRng::seed_from_u64(test_seed());

    // 1. Multi-round Stage::Refine (> MAX_CONCURRENT_REFINE = 8):
    // 12 distinct Pass-1 bins each with 80 distinct values (> GATHER_THRESHOLD = 64 in test)
    // and 12 target percentiles hitting every bin -> forces 2 full Stage::Refine rounds!
    let mut multi_refine_vals = Vec::with_capacity(12 * 80);
    for bin in 0..12usize {
        let base = f64::from_bits(((0x400 + bin as u64) << 53) | 0x0001_0000_0000_0000);
        for j in 0..80usize {
            multi_refine_vals.push(f64::from_bits(base.to_bits() + (j as u64) * 17));
        }
    }
    multi_refine_vals.shuffle(&mut rng);
    let mut multi_params = vec![POS, 1];
    for bin in 0..12usize {
        let p = (bin as f64 + 0.5) / 12.0;
        multi_params.push(p.to_bits() as i64);
    }
    check_parallel_percentile_f64::<true>(
        Kind::Same,
        &[multi_refine_vals.len()],
        &multi_refine_vals,
        &multi_params,
        true,
        4,
        &mut rng,
    );
    breach_everywhere(|tas| {
        let allocator = tas.allocator();
        let mut r = StdRng::seed_from_u64(19);
        let n = multi_refine_vals.len();
        let mut layout = Layout::new(Kind::Same, &[n], &mut r, allocator.clone());
        let partitions = Marks::of(n, std::iter::once(0), &allocator)?;
        let cells = layout.store(0, &multi_refine_vals);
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
        let percentiles = Percentiles::new(&multi_params, SqlType::double_array(1), &allocator)?;
        // SAFETY: layout holds column 0 (f64) and result column 1 (View).
        let mut func = unsafe {
            ParallelPercentile::<f64, true>::new(
                percentiles,
                cells,
                layout.cells::<View>(1),
                &rows,
                4,
                &allocator,
            )
        }?;
        run_parallel(&mut func, &rows, &allocator, &mut r)?;
        Ok(())
    });

    // 2. WholePartition Stage::Union (Marking -> Counting) with > 4096 distinct keys under OOM!
    let union_n = 5_000usize;
    let union_vals: Vec<i64> = (0..union_n).map(|i| i as i64).collect();
    breach_everywhere(|tas| {
        let allocator = tas.allocator();
        let mut r = StdRng::seed_from_u64(23);
        let mut layout = Layout::new(Kind::Same, &[union_n], &mut r, allocator.clone());
        let partitions = Marks::of(union_n, std::iter::once(0), &allocator)?;
        let arg = Argument { cells: layout.store(0, &union_vals), width: 8 };
        let mut args = AcVec::new_in(allocator.clone());
        args.push(arg)?;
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
        let agg = Box::new(Distinct::<i64>::new(Tier::detect()));
        // SAFETY: layout holds column 0 (i64) and result column 1 (i64).
        let mut func = unsafe {
            WholePartition::new(
                agg,
                args,
                SqlType::LONG,
                layout.cells::<i64>(1),
                &rows,
                Tier::detect(),
                4,
                &allocator,
            )
        }?;
        run_parallel(&mut func, &rows, &allocator, &mut r)?;
        Ok(())
    });

    // 3. WholePartition spanning variable-width View output (DOUBLE[]) AND cell error propagation.
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let span_len = 3 * TASK + 17;
    let vals: Vec<f64> = (0..span_len).map(|i| (i as f64) + 1.0).collect();
    for workers in [1usize, 4] {
        // 3a. Valid variable-width DOUBLE[] output over spanning partition.
        let mut layout = Layout::new(Kind::Same, &[span_len], &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let arg = Argument { cells: layout.store(0, &vals), width: 8 };
        let mut args = AcVec::new_in(allocator.clone());
        args.push(arg).unwrap();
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
        let list_ty = SqlType::double_array(1);
        let ok_params = [
            POS,
            1,
            0.25f64.to_bits() as i64,
            0.5f64.to_bits() as i64,
            0.75f64.to_bits() as i64,
        ];
        let pct = Percentiles::new(&ok_params, list_ty, &allocator).unwrap();
        let agg = Box::new(ApproxPercentile::<f64>::new(3, pct, Tier::detect()).unwrap());
        let mut func = unsafe {
            WholePartition::new(
                agg,
                args,
                list_ty,
                layout.cells::<View>(1),
                &rows,
                Tier::detect(),
                workers,
                &allocator,
            )
        }
        .unwrap();
        run_parallel(&mut func, &rows, &allocator, &mut rng).unwrap();
        let views = layout.load::<View>(1);
        let mut first = [0.0f64; 3];
        unsafe { Array::read(views[0], list_ty) }
            .unwrap()
            .unwrap()
            .copy_to(&mut first)
            .unwrap();
        assert!(first[0] < first[1] && first[1] < first[2]);
        for &v in &views {
            let mut got = [0.0f64; 3];
            unsafe { Array::read(v, list_ty) }
                .unwrap()
                .unwrap()
                .copy_to(&mut got)
                .unwrap();
            assert_eq!(got, first);
        }
        drop(func);
        drop(partitions);
        drop(layout);

        // 3b. Failing cell error propagation across spanning partition (invalid p = 1.5).
        let mut layout = Layout::new(Kind::Same, &[span_len], &mut rng, allocator.clone());
        let partitions = layout.marks(&layout.starts);
        let arg = Argument { cells: layout.store(0, &vals), width: 8 };
        let mut args = AcVec::new_in(allocator.clone());
        args.push(arg).unwrap();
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
        let bad_params = [POS, 0, 1.5f64.to_bits() as i64];
        let pct = Percentiles::new(&bad_params, SqlType::DOUBLE, &allocator).unwrap();
        let agg = Box::new(ApproxPercentile::<f64>::new(3, pct, Tier::detect()).unwrap());
        let mut func = unsafe {
            WholePartition::new(
                agg,
                args,
                SqlType::DOUBLE,
                layout.cells::<f64>(1),
                &rows,
                Tier::detect(),
                workers,
                &allocator,
            )
        }
        .unwrap();
        run_parallel(&mut func, &rows, &allocator, &mut rng).unwrap();
        let mut failed = FailedCells::new(&allocator);
        func.failures().unwrap().move_to(0, &mut failed).unwrap();
        failed.sort();
        for pos in 0..span_len {
            assert!(
                failed.find(rows.order.row(pos) as u64, 0).is_some(),
                "expected failure at pos {pos}, workers={workers}"
            );
        }
        drop(failed);
        drop(func);
        drop(partitions);
        drop(layout);
    }
    assert_eq!(state.tagged_used(), 0);
}

#[test]
fn narrow_range_and_multi_level_multi_percentile_refined_gathers() {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let mut rng = StdRng::seed_from_u64(0x9E37_79B9_7F4A_7C15);

    // 1) Narrow-range single-level refined gathers: all values share the same top 11 bits
    //    (1.0..1.0001), forcing Pass-1 into a single bin and depth-2 refinement into many small
    //    refined buckets (exercising RefinedLookup::SingleLevel O(1) LUT in both local & parallel).
    let n = 4 * TASK + 137;
    let narrow: Vec<f64> = (0..n)
        .map(|i| {
            // 128 narrow bins inside [1.0, 1.0002) with <= 64 elements per refined bin.
            let step = (i.wrapping_mul(2654435761) % n) as f64 / (n as f64);
            1.0 + step * 1e-4
        })
        .collect();

    // 2) Multi-level mixed gathers: combine wide Pass-1 bins, depth-2 refined bins, and dense
    //    clusters needing depth-3 refinement (exercising Pass-1 LUT + RefinedLookup::MultiLevel).
    let mut mixed = Vec::with_capacity(n);
    for i in 0..n {
        let v = match i % 5 {
            0 => (i as f64) * 1e3,                      // wide Pass-1 spread
            1 | 2 => 100.0 + ((i % 200) as f64) * 1e-3, // depth-2 refined cluster
            _ => 1_000.0 + ((i % 250) as f64) * 1e-9,   // depth-3+ ultra-narrow cluster
        };
        mixed.push(v);
    }

    // 64 percentiles spanning [0.0, 1.0] so many distinct buckets trigger gather simultaneously.
    let ps: Vec<f64> = (0..64).map(|k| (k as f64) / 63.0).collect();

    for (label, data) in [
        ("narrow_single_level", &narrow),
        ("mixed_multi_level", &mixed),
    ] {
        let mut sorted: Vec<f64> = data.iter().copied().filter(|v| v.is_finite()).collect();
        sorted.sort_by(f64::total_cmp);
        let expected_cont: Vec<f64> = ps.iter().map(|&p| ref_cont_f64(&sorted, p)).collect();
        let expected_disc: Vec<f64> = ps.iter().map(|&p| ref_disc(&sorted, p)).collect();

        for workers in [1usize, 4] {
            for is_cont in [true, false] {
                let mut layout = Layout::new(Kind::Same, &[n], &mut rng, allocator.clone());
                let partitions = layout.marks(&layout.starts);
                let cells = layout.store(0, data);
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
                let list_ty = SqlType::double_array(1);
                let mut params = Vec::with_capacity(2 + ps.len());
                params.push(POS);
                params.push(1); // PERCENTILE_LIST
                for &p in &ps {
                    params.push(p.to_bits() as i64);
                }
                let percentiles = Percentiles::new(&params, list_ty, &allocator).unwrap();
                let mut func: Box<dyn Function> = if is_cont {
                    Box::new(
                        unsafe {
                            ParallelPercentile::<f64, true>::new(
                                percentiles,
                                cells,
                                layout.cells::<View>(1),
                                &rows,
                                workers,
                                &allocator,
                            )
                        }
                        .unwrap(),
                    )
                } else {
                    Box::new(
                        unsafe {
                            ParallelPercentile::<f64, false>::new(
                                percentiles,
                                cells,
                                layout.cells::<View>(1),
                                &rows,
                                workers,
                                &allocator,
                            )
                        }
                        .unwrap(),
                    )
                };
                run_parallel(&mut *func, &rows, &allocator, &mut rng).unwrap();
                let views = layout.load::<View>(1);
                let expected = if is_cont {
                    &expected_cont
                } else {
                    &expected_disc
                };
                let mut got = vec![0.0f64; ps.len()];
                unsafe { Array::read(views[0], list_ty) }
                    .unwrap()
                    .unwrap()
                    .copy_to(&mut got)
                    .unwrap();
                for (k, (&g, &e)) in got.iter().zip(expected.iter()).enumerate() {
                    assert_eq!(
                        g.to_bits(),
                        e.to_bits(),
                        "{label} workers={workers} is_cont={is_cont} p[{}]={}: got={g} exp={e}",
                        k,
                        ps[k]
                    );
                }
                // Spot-check last row also received identical broadcast array.
                let mut got_last = vec![0.0f64; ps.len()];
                unsafe { Array::read(views[n - 1], list_ty) }
                    .unwrap()
                    .unwrap()
                    .copy_to(&mut got_last)
                    .unwrap();
                assert_eq!(got_last, got);
            }
        }
    }
    assert_eq!(state.tagged_used(), 0);
}
