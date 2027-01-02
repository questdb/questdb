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

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::expr::ops::time::buckets::Clock;
use crate::kernel::fixtures::{failed, long, null_of, Cell, Relation};
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::SeedableRng;

const MICRO: SqlType = SqlType::TIMESTAMP_MICRO;
const NANO: SqlType = SqlType::TIMESTAMP_NANO;
const NULL: i64 = nulls::LONG;

/// Buckets of ten from 3 on.
fn tens(is_nano: bool) -> GridSpec<'static> {
    GridSpec {
        is_nano,
        unit: b'U',
        stride: 10,
        clock: Clock::Ahead(0),
        origin: 3,
        first: 3,
        end: 3,
    }
}

/// Runs `run` with the column of `cells`, in one of its forms.
fn with_column_typed<T>(
    ty: SqlType,
    cells: &[Cell],
    rng: &mut StdRng,
    run: impl FnOnce(&ColumnDesc) -> T,
) -> T {
    let rows = cells.iter().map(|cell| vec![cell.clone()]).collect();
    let relation = Relation::new(vec![ty], rows, 1, rng);
    let batch = relation.batch(&relation.rows, rng);
    let result = run(&batch.descs[0]);
    batch.end();
    result
}

/// Runs `run` with the column of `cells`, in one of its forms.
fn with_column<T>(cells: &[Cell], rng: &mut StdRng, run: impl FnOnce(&ColumnDesc) -> T) -> T {
    with_column_typed(MICRO, cells, rng, run)
}

fn cells_typed(ty: SqlType, instants: &[i64]) -> Vec<Cell> {
    let cell = |&at: &i64| if at == NULL { null_of(ty) } else { long(at) };
    instants.iter().map(cell).collect()
}

fn cells(instants: &[i64]) -> Vec<Cell> {
    cells_typed(MICRO, instants)
}

fn push(sampler: &mut Sampler, instants: &[i64], rng: &mut StdRng) -> KernelResult<Vec<i64>> {
    with_column(&cells(instants), rng, |column| {
        let mut buckets = vec![0; instants.len()];
        // SAFETY: the column is there for the call.
        let failed = unsafe { sampler.push(column, &mut buckets) }?;
        assert!(failed.is_none());
        Ok(buckets)
    })
}

#[test]
fn rows_fall_into_the_last_bucket_when_their_own_lies_before() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let mut sampler = Sampler::new(MICRO, false, false, &tas.allocator()).unwrap();
    // no row has a timestamp yet
    assert_eq!(
        push(&mut sampler, &[NULL, NULL], &mut rng).unwrap(),
        [NULL, NULL]
    );
    let first = with_column(&cells(&[NULL, 7, 4]), &mut rng, |column| unsafe {
        sampler.first_instant(column, 3)
    });
    assert_eq!(first.unwrap(), Some(7));
    let first = with_column(&cells(&[NULL, NULL]), &mut rng, |column| unsafe {
        sampler.first_instant(column, 2)
    });
    assert_eq!(first.unwrap(), None);
    let error = push(&mut sampler, &[NULL, 7], &mut rng).err().unwrap();
    assert_eq!(error.message(), "a timestamp without a grid");
    sampler.lay(&tens(false)).unwrap();
    let buckets = push(&mut sampler, &[NULL, 7, 13, 12, 14, NULL, 40, 39], &mut rng);
    assert_eq!(buckets.unwrap(), [NULL, 3, 13, 13, 13, 13, 33, 33]);
    // the next batch goes on with the last bucket
    let buckets = push(&mut sampler, &[5, 33, 43, 43], &mut rng);
    assert_eq!(buckets.unwrap(), [33, 33, 43, 43]);
    assert!(push(&mut sampler, &[], &mut rng).unwrap().is_empty());
}

#[test]
fn rows_before_the_first_bucket_fall_into_it() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    for (first, expected) in [(3, [3, 3, 3, 13]), (NULL, [-7, -7, 3, 13])] {
        let mut sampler = Sampler::new(MICRO, false, false, &tas.allocator()).unwrap();
        sampler.lay(&GridSpec { first, ..tens(false) }).unwrap();
        let buckets = push(&mut sampler, &[-7, 2, 3, 13], &mut rng);
        assert_eq!(buckets.unwrap(), expected);
    }
}

#[test]
fn a_strict_sampler_refuses_an_earlier_bucket() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    for (first, next) in [
        (&[4, 25, 24][..], &[13][..]),
        (&[4], &[25, 13]),
        (&[4], &[NULL]),
    ] {
        let mut sampler = Sampler::new(MICRO, true, false, &tas.allocator()).unwrap();
        sampler.lay(&tens(false)).unwrap();
        // an earlier timestamp of the same bucket is none
        push(&mut sampler, first, &mut rng).unwrap();
        let error = push(&mut sampler, next, &mut rng).err().unwrap();
        assert!(error.is_query());
        assert_eq!(
            error.message(),
            "SAMPLE BY FILL(LINEAR) requires ascending designated timestamp order"
        );
    }
}

#[test]
fn a_failed_timestamp_has_no_bucket() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let mut sampler = Sampler::new(MICRO, false, false, &tas.allocator()).unwrap();
    sampler.lay(&tens(false)).unwrap();
    let cells = [long(3), failed(17), long(5), failed(18)];
    with_column(&cells, &mut rng, |column| {
        let mut buckets = [0; 4];
        // SAFETY: the column is there for the call.
        let failed = unsafe { sampler.push(column, &mut buckets) }.unwrap();
        assert_eq!(
            failed.map(|error| (error.row, error.position)),
            Some((1, 17))
        );
    });
}

#[test]
fn refuses_a_bucket_of_another_type() {
    let tas = TestAllocatorState::new();
    let error = Sampler::new(SqlType::LONG, false, false, &tas.allocator()).err();
    assert_eq!(error.unwrap().message(), "no bucket of a LONG");
}

/// The errors of a batch are the only memory that a sampler takes.
#[test]
fn a_sampler_survives_a_failed_allocation() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new().with_memory_tracker();
    let mut run = |limit| {
        tas.set_tracker_limit(limit);
        let mut sampler = Sampler::new(MICRO, false, false, &tas.allocator())?;
        sampler.lay(&tens(false))?;
        push(&mut sampler, &[4, 13], &mut rng)
    };
    assert!(run(1).unwrap_err().is_out_of_memory());
    assert_eq!(tas.rss_mem_used(), 0);
    assert_eq!(run(1 << 10).unwrap(), [3, 13]);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn a_filled_sampler_distinguishes_null_from_bucket_below_range() {
    const NULL_ERR: &str = "SAMPLE BY designated timestamp cannot be NULL";
    const BELOW_ERR: &str = "SAMPLE BY FILL bucket starts below the smallest timestamp";
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    for (ty, is_nano, later) in [
        (MICRO, false, 0i64),
        (NANO, true, 60 * 86_400_000_000_000i64),
    ] {
        let month_grid = GridSpec {
            is_nano,
            unit: b'M',
            stride: 1,
            clock: Clock::Ahead(0),
            origin: 0,
            first: NULL,
            end: NULL,
        };
        let min_ts = i64::MIN + 1;
        // 1. Unfilled sampler groups below-range timestamps into NULL without failing.
        let mut unfilled = Sampler::new(ty, false, false, &tas.allocator()).unwrap();
        unfilled.lay(&month_grid).unwrap();
        with_column_typed(ty, &cells_typed(ty, &[min_ts, later]), &mut rng, |column| {
            // SAFETY: the column holds 2 rows for the duration of the call.
            let (buckets, errors) = unsafe { unfilled.read(column, 2) }.unwrap();
            assert!(errors.is_empty());
            assert_eq!(buckets[0], NULL);
            assert_ne!(buckets[1], NULL);
        });

        // 2. Filled sampler (strict and non-strict, read_ordered / push) reports
        //    bucket-below-range for non-NULL timestamps flooring below i64::MIN + 1 and
        //    null-timestamp for leading NULLs (including [NULL, min_ts] and no-grid NULLs).
        for is_strict in [false, true] {
            for (input, expected_err) in [
                (&[min_ts, later][..], BELOW_ERR),
                (&[NULL, min_ts][..], NULL_ERR),
                (&[NULL, later][..], NULL_ERR),
            ] {
                let mut s_read = Sampler::new(ty, is_strict, true, &tas.allocator()).unwrap();
                s_read.lay(&month_grid).unwrap();
                with_column_typed(ty, &cells_typed(ty, input), &mut rng, |column| {
                    // SAFETY: the column holds `input.len()` rows for the duration of the call.
                    let err = unsafe { s_read.read_ordered(column, input.len()) }.unwrap_err();
                    assert!(err.is_query());
                    assert_eq!(err.message(), expected_err);
                });

                let mut s_push = Sampler::new(ty, is_strict, true, &tas.allocator()).unwrap();
                s_push.lay(&month_grid).unwrap();
                with_column_typed(ty, &cells_typed(ty, input), &mut rng, |column| {
                    let mut out = vec![0; input.len()];
                    // SAFETY: the column holds `input.len()` rows for the duration of the call.
                    let err = unsafe { s_push.push(column, &mut out) }.unwrap_err();
                    assert!(err.is_query());
                    assert_eq!(err.message(), expected_err);
                });
            }

            // All-NULL batch with no grid laid yet reports NULL timestamp.
            let mut no_grid = Sampler::new(ty, is_strict, true, &tas.allocator()).unwrap();
            with_column_typed(ty, &cells_typed(ty, &[NULL, NULL]), &mut rng, |column| {
                // SAFETY: the column holds 2 rows for the duration of the call.
                let err = unsafe { no_grid.read_ordered(column, 2) }.unwrap_err();
                assert!(err.is_query());
                assert_eq!(err.message(), NULL_ERR);
            });

            // A FROM-anchored grid clamps non-NULL below-range timestamps up to `first`,
            // while still rejecting a raw NULL timestamp.
            let anchored = GridSpec { first: 0, ..month_grid };
            let mut s_anchor = Sampler::new(ty, is_strict, true, &tas.allocator()).unwrap();
            s_anchor.lay(&anchored).unwrap();
            with_column_typed(ty, &cells_typed(ty, &[min_ts, later]), &mut rng, |column| {
                // SAFETY: the column holds 2 rows for the duration of the call.
                let (buckets, errors) = unsafe { s_anchor.read_ordered(column, 2) }.unwrap();
                assert!(errors.is_empty());
                assert_eq!(buckets[0], 0);
            });
            let mut s_anchor_null = Sampler::new(ty, is_strict, true, &tas.allocator()).unwrap();
            s_anchor_null.lay(&anchored).unwrap();
            with_column_typed(ty, &cells_typed(ty, &[NULL, later]), &mut rng, |column| {
                // SAFETY: the column holds 2 rows for the duration of the call.
                let err = unsafe { s_anchor_null.read_ordered(column, 2) }.unwrap_err();
                assert!(err.is_query());
                assert_eq!(err.message(), NULL_ERR);
            });
        }

        // 3. Trailing below-range or NULL timestamp after a valid bucket in the same batch:
        //    both non-strict and strict filled samplers must reject every row whose bucket is NULL.
        for is_strict in [false, true] {
            for (pair, expected_err) in [([later, min_ts], BELOW_ERR), ([later, NULL], NULL_ERR)] {
                let mut s_push = Sampler::new(ty, is_strict, true, &tas.allocator()).unwrap();
                s_push.lay(&month_grid).unwrap();
                with_column_typed(ty, &cells_typed(ty, &pair), &mut rng, |column| {
                    let mut out = [0; 2];
                    // SAFETY: the column holds 2 rows for the duration of the call.
                    let err = unsafe { s_push.push(column, &mut out) }.unwrap_err();
                    assert!(err.is_query());
                    assert_eq!(err.message(), expected_err);
                });

                let mut s_read = Sampler::new(ty, is_strict, true, &tas.allocator()).unwrap();
                s_read.lay(&month_grid).unwrap();
                with_column_typed(ty, &cells_typed(ty, &pair), &mut rng, |column| {
                    // SAFETY: the column holds 2 rows for the duration of the call.
                    let err = unsafe { s_read.read_ordered(column, 2) }.unwrap_err();
                    assert!(err.is_query());
                    assert_eq!(err.message(), expected_err);
                });
            }
        }

        // 4. Multi-batch filled read_ordered and push still reject NULL / below-range timestamps
        //    arriving in a subsequent batch after an earlier valid batch.
        for is_strict in [false, true] {
            for (bad, expected_err) in [(min_ts, BELOW_ERR), (NULL, NULL_ERR)] {
                let mut multi_read = Sampler::new(ty, is_strict, true, &tas.allocator()).unwrap();
                multi_read.lay(&month_grid).unwrap();
                with_column_typed(ty, &cells_typed(ty, &[later]), &mut rng, |column| {
                    // SAFETY: the column holds 1 row for the duration of the call.
                    let (buckets, errors) = unsafe { multi_read.read_ordered(column, 1) }.unwrap();
                    assert!(errors.is_empty());
                    assert_ne!(buckets[0], NULL);
                });
                with_column_typed(ty, &cells_typed(ty, &[bad]), &mut rng, |column| {
                    // SAFETY: the column holds 1 row for the duration of the call.
                    let err = unsafe { multi_read.read_ordered(column, 1) }.unwrap_err();
                    assert!(err.is_query());
                    assert_eq!(err.message(), expected_err);
                });
            }
        }

        // 5. Cell errors on row > 0 do not suppress row 0's NULL or bucket-below-range query error,
        //    while a cell error on row 0 itself still wins.
        for (input, expected_err) in [
            ([long(min_ts), failed(17)], BELOW_ERR),
            ([null_of(ty), failed(17)], NULL_ERR),
        ] {
            let mut s_read = Sampler::new(ty, false, true, &tas.allocator()).unwrap();
            s_read.lay(&month_grid).unwrap();
            with_column_typed(ty, &input, &mut rng, |column| {
                // SAFETY: the column holds 2 rows for the duration of the call.
                let err = unsafe { s_read.read_ordered(column, 2) }.unwrap_err();
                assert!(err.is_query());
                assert_eq!(err.message(), expected_err);
            });

            let mut s_push = Sampler::new(ty, false, true, &tas.allocator()).unwrap();
            s_push.lay(&month_grid).unwrap();
            with_column_typed(ty, &input, &mut rng, |column| {
                let mut out = [0; 2];
                // SAFETY: the column holds 2 rows for the duration of the call.
                let err = unsafe { s_push.push(column, &mut out) }.unwrap_err();
                assert!(err.is_query());
                assert_eq!(err.message(), expected_err);
            });
        }
        let mut s_row0_err = Sampler::new(ty, false, true, &tas.allocator()).unwrap();
        s_row0_err.lay(&month_grid).unwrap();
        with_column_typed(ty, &[failed(17), long(min_ts)], &mut rng, |column| {
            // SAFETY: the column holds 2 rows for the duration of the call.
            let (_, errors) = unsafe { s_row0_err.read_ordered(column, 2) }.unwrap();
            assert_eq!(errors.len(), 1);
            assert_eq!((errors[0].row, errors[0].position), (0, 17));
        });
        let mut s_row0_push = Sampler::new(ty, false, true, &tas.allocator()).unwrap();
        s_row0_push.lay(&month_grid).unwrap();
        with_column_typed(ty, &[failed(17), long(min_ts)], &mut rng, |column| {
            let mut out = [0; 2];
            // SAFETY: the column holds 2 rows for the duration of the call.
            let cell_err = unsafe { s_row0_push.push(column, &mut out) }.unwrap();
            assert_eq!(cell_err.map(|e| (e.row, e.position)), Some((0, 17)));
        });
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// The entry points as Java calls them.
#[cfg(feature = "jni-exports")]
mod calls {
    use super::*;
    use crate::kernel::boundary::failure_message;
    use crate::kernel::expr::errors::CellError;
    use crate::kernel::fixtures::calls::{address, FAILED_CALL};
    use crate::kernel::sample_by::ffi::*;
    use std::ptr::{null, null_mut};

    #[test]
    fn a_sampler_runs_through_the_entry_points() {
        let mut rng = StdRng::seed_from_u64(1);
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let grid = GridDesc {
            zone: null(),
            zone_size: 0,
            ahead: 0,
            origin: 3,
            first: 3,
            end: 3,
            stride: 10,
            unit: b'U' as i32,
            is_nano: 0,
        };
        let sampler = address(qdb_sample_by_create(MICRO.code(), 0, 0, &allocator));
        with_column(&cells(&[NULL, 7, 24]), &mut rng, |column| {
            let (mut first, mut buckets) = (0, [0; 3]);
            assert_eq!(
                qdb_sample_by_first_instant(sampler, column, 1, &mut first),
                0
            );
            assert_eq!(first, 0);
            assert_eq!(
                qdb_sample_by_first_instant(sampler, column, 3, &mut first),
                1
            );
            assert_eq!(first, 7);
            assert_eq!(qdb_sample_by_lay_grid(sampler, &grid), 0);
            assert_eq!(
                qdb_sample_by_push(sampler, column, 3, buckets.as_mut_ptr()),
                0
            );
            assert_eq!(buckets, [NULL, 3, 23]);
            let refused = |result, message| {
                assert_eq!(result, FAILED_CALL);
                assert_eq!(failure_message(), format!("native SAMPLE BY: {message}"));
            };
            refused(
                qdb_sample_by_first_instant(sampler, column, 3, null_mut()),
                "instant pointer is null",
            );
            refused(
                qdb_sample_by_push(sampler, null(), 3, buckets.as_mut_ptr()),
                "column pointer is null",
            );
            refused(
                qdb_sample_by_push(sampler, column, -1, buckets.as_mut_ptr()),
                "row count must not be negative [value=-1]",
            );
            refused(
                qdb_sample_by_lay_grid(sampler, null()),
                "grid pointer is null",
            );
            for bad_unit in [-1, 256, 256 + b'U' as i32, i32::MIN, i32::MAX] {
                let bad_grid = GridDesc { unit: bad_unit, ..grid };
                assert_eq!(qdb_sample_by_lay_grid(sampler, &bad_grid), FAILED_CALL);
                assert!(
                    failure_message().contains("invalid grid unit"),
                    "bad_unit={bad_unit}: {}",
                    failure_message()
                );
            }
        });
        with_column(&[long(3), failed(17)], &mut rng, |column| {
            let failed = qdb_sample_by_push(sampler, column, 2, [0; 2].as_mut_ptr());
            // SAFETY: the address of an error that the sampler holds.
            let failed = unsafe { &*(failed as *const CellError) };
            assert_eq!((failed.row, failed.position), (1, 17));
        });
        qdb_sample_by_destroy(sampler);

        // Filled sampler distinguishes NULL from bucket-below-range across the C ABI.
        let month_grid = GridDesc {
            zone: null(),
            zone_size: 0,
            ahead: 0,
            origin: 0,
            first: NULL,
            end: NULL,
            stride: 1,
            unit: b'M' as i32,
            is_nano: 0,
        };
        for (input, expected) in [
            (
                [i64::MIN + 1, 0],
                "SAMPLE BY FILL bucket starts below the smallest timestamp",
            ),
            ([NULL, 0], "SAMPLE BY designated timestamp cannot be NULL"),
        ] {
            let filled = address(qdb_sample_by_create(MICRO.code(), 0, 1, &allocator));
            assert_eq!(qdb_sample_by_lay_grid(filled, &month_grid), 0);
            with_column(&cells(&input), &mut rng, |column| {
                let mut out = [0; 2];
                assert_eq!(
                    qdb_sample_by_push(filled, column, 2, out.as_mut_ptr()),
                    FAILED_CALL
                );
                assert_eq!(failure_message(), expected);
            });
            qdb_sample_by_destroy(filled);
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn is_ascending_i64_all_tiers_and_boundaries() {
    use crate::kernel::simd::{Isa, Tier};
    for &isa in Isa::ALL {
        if !isa.is_supported() {
            continue;
        }
        let tier = Tier::new(isa).unwrap();
        for len in [0, 1, 2, 7, 8, 9, 15, 16, 17, 255, 256, 257, 520] {
            let asc: Vec<i64> = (0..len as i64).map(|i| i * 10).collect();
            assert!(is_ascending_i64(tier, &asc), "tier={tier:?} len={len}");

            let eq = vec![42i64; len];
            assert!(is_ascending_i64(tier, &eq), "tier={tier:?} eq len={len}");

            if len >= 2 {
                let extremes: Vec<i64> = (0..len)
                    .map(|i| match i {
                        0 => i64::MIN,
                        j if j + 1 == len => i64::MAX,
                        j => j as i64 - (len as i64 / 2),
                    })
                    .collect();
                assert!(
                    is_ascending_i64(tier, &extremes),
                    "tier={tier:?} extremes len={len}"
                );

                let mut positions = vec![0, len - 2];
                for p in [1, 7, 8, 9, 15, 16, 254, 255, 256, 257] {
                    if p + 1 < len {
                        positions.push(p);
                    }
                }
                for pos in positions {
                    let mut dipped = asc.clone();
                    dipped[pos + 1] = dipped[pos] - 1;
                    assert!(
                        !is_ascending_i64(tier, &dipped),
                        "tier={tier:?} len={len} dip at {pos}"
                    );
                }

                // Unaligned pointer check via byte-shifted backing buffer.
                let mut bytes = vec![0u8; len * size_of::<i64>() + 3];
                let unaligned = unsafe { bytes.as_mut_ptr().add(3) };
                for (i, &v) in asc.iter().enumerate() {
                    unsafe { (unaligned as *mut i64).add(i).write_unaligned(v) };
                }
                assert!(
                    unsafe { is_ascending_ptr(tier, unaligned as *const i64, len) },
                    "tier={tier:?} unaligned asc len={len}"
                );
                unsafe {
                    (unaligned as *mut i64)
                        .add(len - 1)
                        .write_unaligned(asc[len - 2] - 1);
                }
                assert!(
                    !unsafe { is_ascending_ptr(tier, unaligned as *const i64, len) },
                    "tier={tier:?} unaligned dip len={len}"
                );
            }
        }
    }
}

#[test]
fn sampler_renew_resets_state_and_frees_excess() {
    use crate::kernel::lists::{Excess, Renew};

    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut sampler = Sampler::new(MICRO, false, false, allocator).unwrap();
    sampler.lay(&tens(false)).unwrap();
    assert_eq!(
        push(&mut sampler, &[4, 13, 25], &mut rng).unwrap(),
        [3, 13, 23]
    );
    assert_eq!(sampler.last(), 23);

    // Renew with 0 excess resets grid and last bucket while retaining buffers.
    sampler.renew(&mut Excess::new(0));
    assert_eq!(sampler.last(), NULL);
    let err = push(&mut sampler, &[4], &mut rng).unwrap_err();
    assert_eq!(err.message(), "a timestamp without a grid");

    // Re-laying and pushing after renew works identically and allocates nothing once warm.
    sampler.lay(&tens(false)).unwrap();
    assert_eq!(
        push(&mut sampler, &[4, 13, 25], &mut rng).unwrap(),
        [3, 13, 23]
    );
    sampler.renew(&mut Excess::new(0));
    let before = tas.malloc_count() + tas.realloc_count();
    sampler.lay(&tens(false)).unwrap();
    assert_eq!(
        push(&mut sampler, &[4, 13, 25], &mut rng).unwrap(),
        [3, 13, 23]
    );
    assert_eq!(tas.malloc_count() + tas.realloc_count(), before);

    // Renew with huge excess frees internal scratch buffers cleanly.
    let used_warm = tas.rss_mem_used();
    sampler.renew(&mut Excess::new(usize::MAX));
    assert!(tas.rss_mem_used() <= used_warm);
    assert_eq!(sampler.last(), NULL);
    drop(sampler);
    assert_eq!(tas.rss_mem_used(), 0);

    #[cfg(feature = "jni-exports")]
    {
        use crate::kernel::fixtures::calls::address;
        use crate::kernel::sample_by::ffi::{
            qdb_sample_by_create, qdb_sample_by_destroy, qdb_sample_by_lay_grid,
            qdb_sample_by_push, qdb_sample_by_renew, GridDesc,
        };
        use std::ptr::null;

        let handle = address(qdb_sample_by_create(MICRO.code(), 0, 0, allocator));
        let grid = GridDesc {
            zone: null(),
            zone_size: 0,
            ahead: 0,
            origin: 3,
            first: 3,
            end: 3,
            stride: 10,
            unit: b'U' as i32,
            is_nano: 0,
        };
        assert_eq!(qdb_sample_by_lay_grid(handle, &grid), 0);
        with_column(&cells(&[4, 13]), &mut rng, |column| {
            let mut out = [0i64; 2];
            assert_eq!(qdb_sample_by_push(handle, column, 2, out.as_mut_ptr()), 0);
            assert_eq!(out, [3, 13]);
        });
        assert_eq!(qdb_sample_by_renew(handle, 0), 0);
        assert_eq!(qdb_sample_by_lay_grid(handle, &grid), 0);
        with_column(&cells(&[4, 13]), &mut rng, |column| {
            let mut out = [0i64; 2];
            assert_eq!(qdb_sample_by_push(handle, column, 2, out.as_mut_ptr()), 0);
            assert_eq!(out, [3, 13]);
        });
        assert_eq!(qdb_sample_by_renew(handle, i64::MAX), 0);
        qdb_sample_by_destroy(handle);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// F5: `Sampler::push` uses SIMD ascending checks across scalar, contiguous, clamping, and strict
/// rejection paths on every SIMD tier.
#[test]
fn sampler_push_simd_ascending_and_fallbacks_all_tiers() {
    use crate::kernel::simd::{Isa, Tier};

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut rng = StdRng::seed_from_u64(42);
    let grid = tens(false);

    for &isa in Isa::ALL {
        if !isa.is_supported() {
            continue;
        }
        let tier = Tier::new(isa).unwrap();

        // 1. Strict ascending across multiple batches (exact fast path) + empty batch.
        let mut s = Sampler::new(MICRO, true, false, allocator).unwrap();
        s.tier = tier;
        s.lay(&grid).unwrap();
        let asc1: Vec<i64> = (0..67).map(|i| 3 + i * 10 + (i % 3)).collect();
        let out1 = push(&mut s, &asc1, &mut rng).unwrap();
        let exp1: Vec<i64> = asc1.iter().map(|&v| 3 + ((v - 3) / 10) * 10).collect();
        assert_eq!(out1, exp1, "tier={isa:?}");
        assert_eq!(push(&mut s, &[], &mut rng).unwrap(), Vec::<i64>::new());
        // Second batch starts at previous last bucket and continues ascending.
        let asc2: Vec<i64> = (66..140).map(|i| 3 + i * 10).collect();
        let out2 = push(&mut s, &asc2, &mut rng).unwrap();
        assert_eq!(out2, asc2, "tier={isa:?}");

        // 2. Scalar constant column (`identity_step = 0`) ascending vs descending.
        let mut s_const = Sampler::new(MICRO, true, false, allocator).unwrap();
        s_const.tier = tier;
        s_const.lay(&grid).unwrap();
        let c_val = [105i64];
        let c_desc = ColumnDesc {
            layout: crate::kernel::expr::input::layout::FIXED,
            ty: MICRO.code(),
            data: c_val.as_ptr() as u64,
            data_size: 8,
            identity_step: 0,
            ..ColumnDesc::default()
        };
        let mut buf = [0i64; 19];
        // SAFETY: `c_val` stays alive for the call.
        assert!(unsafe { s_const.push(&c_desc, &mut buf) }
            .unwrap()
            .is_none());
        assert_eq!(buf, [103; 19]);
        let lower_val = [95i64];
        let lower_desc = ColumnDesc { data: lower_val.as_ptr() as u64, ..c_desc };
        // SAFETY: `lower_val` stays alive for the call.
        let err = unsafe { s_const.push(&lower_desc, &mut buf) }.unwrap_err();
        assert!(err.is_query());
        assert!(err.message().contains("ascending"));

        // 3. Non-strict dip mid-batch clamps buckets to running maximum, while strict rejects.
        let mut dip: Vec<i64> = (0..40).map(|i| 3 + i * 10).collect();
        dip[25] = 3 + 10 * 10;
        let mut s_nonstrict = Sampler::new(MICRO, false, false, allocator).unwrap();
        s_nonstrict.tier = tier;
        s_nonstrict.lay(&grid).unwrap();
        let clamped = push(&mut s_nonstrict, &dip, &mut rng).unwrap();
        assert_eq!(clamped[24], 3 + 24 * 10);
        assert_eq!(clamped[25], 3 + 24 * 10);
        assert_eq!(clamped[26], 3 + 26 * 10);

        let mut s_strict = Sampler::new(MICRO, true, false, allocator).unwrap();
        s_strict.tier = tier;
        s_strict.lay(&grid).unwrap();
        let err = push(&mut s_strict, &dip, &mut rng).unwrap_err();
        assert!(err.is_query());
        assert!(err.message().contains("ascending"));
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn find_null_i64_and_filled_batch_validation_across_all_tiers() {
    use crate::kernel::simd::Isa;

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(0xF11D_0001);
    let month_grid = GridSpec {
        is_nano: false,
        unit: b'M',
        stride: 1,
        clock: Clock::Ahead(0),
        origin: NULL,
        first: NULL,
        end: i64::MAX,
    };

    for &isa in Isa::ALL {
        let Ok(tier) = Tier::new(isa) else {
            continue;
        };

        // 1. Direct `find_null_i64` boundary coverage across 64-lane chunks, 8-lane vectors, and tail.
        for &len in &[0usize, 1, 7, 8, 9, 63, 64, 65, 71, 72, 73, 135] {
            let mut vals: Vec<i64> = (0..len as i64).map(|i| i * 10 + 1).collect();
            assert_eq!(find_null_i64(tier, &vals), None, "isa={isa:?} len={len}");
            for &pos in &[0usize, len / 2, len.saturating_sub(1)] {
                if pos < len {
                    vals[pos] = NULL;
                    assert_eq!(
                        find_null_i64(tier, &vals),
                        Some(pos),
                        "isa={isa:?} len={len} pos={pos}"
                    );
                    vals[pos] = pos as i64 * 10 + 1;
                }
            }
        }

        // 2. Filled sampler detects NULL and underflow at mid/tail rows (> 64) on batch 2.
        for &(bad_pos, bad_val, expected_msg) in &[
            (
                63usize,
                NULL,
                "SAMPLE BY designated timestamp cannot be NULL",
            ),
            (
                64usize,
                NULL,
                "SAMPLE BY designated timestamp cannot be NULL",
            ),
            (
                71usize,
                i64::MIN + 1,
                "SAMPLE BY FILL bucket starts below the smallest timestamp",
            ),
            (
                133usize,
                i64::MIN + 1,
                "SAMPLE BY FILL bucket starts below the smallest timestamp",
            ),
        ] {
            let mut sampler = Sampler::new(MICRO, false, true, &allocator).unwrap();
            sampler.tier = tier;
            sampler.lay(&month_grid).unwrap();

            // Batch 1: valid rows spanning multiple months (non-constant so not collapsed to 1).
            let ok_batch: [i64; 16] =
                std::array::from_fn(|i| 1_000_000_000_000_000 + (i as i64) * 3_000_000_000_000);
            with_column_typed(MICRO, &cells_typed(MICRO, &ok_batch), &mut rng, |col| {
                // SAFETY: `col` holds 16 readable rows.
                let (buckets, errors) =
                    unsafe { sampler.read_ordered(col, ok_batch.len()) }.unwrap();
                assert!(errors.is_empty());
                assert_eq!(buckets.len(), ok_batch.len());
            });

            // Batch 2: valid rows except `bad_pos`.
            let mut batch2 = vec![1_000_000_000_000_000i64; 135];
            batch2[bad_pos] = bad_val;
            with_column_typed(MICRO, &cells_typed(MICRO, &batch2), &mut rng, |col| {
                // SAFETY: `col` holds 135 readable rows.
                let err = unsafe { sampler.read_ordered(col, batch2.len()) }.unwrap_err();
                assert!(err.is_query(), "isa={isa:?} bad_pos={bad_pos}");
                assert_eq!(err.message(), expected_msg, "isa={isa:?} bad_pos={bad_pos}");
            });
        }
    }
    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}
