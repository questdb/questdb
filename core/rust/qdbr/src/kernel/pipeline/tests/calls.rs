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

//! The entry points as Java calls them.

use super::*;
use crate::kernel::boundary::{failure_message, free_handle};
use crate::kernel::fixtures::calls::*;
use crate::kernel::held::{make, qdb_batch_create, qdb_batch_destroy, Held};
use crate::kernel::pipeline::ffi::*;
use std::ptr::{null, null_mut};

const HAS_OUTPUT: i64 = 1;
const FAILED_ROW: i64 = 4;
const NO_STEP: StepDesc = StepDesc {
    kind: 0,
    state: null_mut(),
    share: 0,
    columns: null(),
    column_count: 0,
    probe: null_mut(),
    build: null(),
};

fn held<T>(value: T, allocator: &QdbAllocator) -> *mut Held<T> {
    // SAFETY: the allocator outlives the object.
    unsafe { make(allocator, allocator, |_, _| Ok(value)) }.unwrap()
}

#[test]
fn a_filter_and_a_projection_run_through_the_entry_points() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let input = relation(1_000, 50, 5, 1, &mut rng);
    let batch = input.batch(&input.rows, &mut rng);
    let picks = vec![Pick::Text(1), Pick::Column(2), Pick::Sum(0, 4)];
    let plan = [Plan::Filter(0, 1), Plan::Project(picks.clone())];
    let mut expected = vec![];
    let mut rows = input.rows.iter();
    let is_done = rows.all(|row| Plan::run_all(&plan, row, &[], &mut expected));

    assert_eq!(qdb_pipeline_step_size(), 56);
    let states = TestAllocatorState::new();
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut filter = less(0, 1, false, &states);
    let Part::Project(Some(mut state), columns) = project(&picks, false, &states) else {
        unreachable!();
    };
    let steps = [
        StepDesc { state: &mut filter, ..NO_STEP },
        StepDesc {
            kind: 1,
            state: &mut state,
            share: 64,
            columns: columns.as_ptr(),
            column_count: 3,
            ..NO_STEP
        },
    ];
    for is_kept in [0, 1] {
        let pipeline: *mut Held<Pipeline> = address(qdb_pipeline_create(&allocator));
        let output: *mut Held<RowBatch> = address(qdb_batch_create(&allocator));
        let descs = batch.descs.as_ptr();
        assert_eq!(qdb_pipeline_begin(pipeline, descs, 5, 1_000, 2, 0, 1), 0);
        let mut returned = vec![];
        let progress = loop {
            let progress =
                qdb_pipeline_next(pipeline, steps.as_ptr(), 2, is_kept, i64::MAX, output);
            assert_ne!(progress, FAILED_CALL, "{}", failure_message());
            returned.extend(rows_of(output));
            if progress != HAS_OUTPUT {
                break progress;
            }
        };
        assert_eq!(progress, if is_done { NEEDS_INPUT } else { FAILED_ROW });
        assert!(returned == expected);
        qdb_pipeline_destroy(pipeline);
        qdb_batch_destroy(output);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn a_filter_and_a_join_run_through_the_entry_points() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let sides = [side(50, 20, false, 1, &mut rng)];
    let input = relation(100, 20, 0, 2, &mut rng);
    let batch = input.batch(&input.rows, &mut rng);
    let join = Join {
        kind: LEFT,
        key: 0,
        less: Some(1),
        build: 0,
        columns: vec![0, 7, 10, -1],
    };
    let mut expected = vec![];
    let plan = [Plan::Filter(0, 1), Plan::Probe(join.clone())];
    for row in &input.rows {
        assert!(Plan::run_all(&plan, row, &sides, &mut expected));
    }
    assert!(!expected.is_empty());
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let prober = probe(&join, &sides, false, &allocator, &tas).unwrap();
    let Prober { probe, build, residual, columns } = prober;
    let mut residual = residual.unwrap();
    let (probe, build) = (held(probe, &allocator), held(build, &allocator));
    let mut filter = less(0, 1, false, &tas);
    let steps = [
        StepDesc { state: &mut filter, ..NO_STEP },
        StepDesc {
            kind: 2,
            state: &mut residual,
            columns: columns.as_ptr(),
            column_count: 4,
            probe,
            build,
            ..NO_STEP
        },
    ];
    let pipeline: *mut Held<Pipeline> = address(qdb_pipeline_create(&allocator));
    let output: *mut Held<RowBatch> = address(qdb_batch_create(&allocator));
    let descs = batch.descs.as_ptr();
    assert_eq!(qdb_pipeline_begin(pipeline, descs, 5, 100, 2, 0, 1), 0);
    let mut returned = vec![];
    loop {
        let progress = qdb_pipeline_next(pipeline, steps.as_ptr(), 2, 0, i64::MAX, output);
        assert_ne!(progress, FAILED_CALL, "{}", failure_message());
        returned.extend(rows_of(output));
        if progress == NEEDS_INPUT {
            break;
        }
    }
    returned.sort();
    expected.sort();
    assert!(returned == expected);
    qdb_pipeline_destroy(pipeline);
    qdb_batch_destroy(output);
    // SAFETY: the test made both, and no one uses them any more.
    unsafe {
        free_handle(probe);
        free_handle(build);
    }
}

#[test]
fn calls_with_steps_that_are_none_are_errors() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let pipeline: *mut Held<Pipeline> = address(qdb_pipeline_create(&allocator));
    let output: *mut Held<RowBatch> = address(qdb_batch_create(&allocator));
    let failure = |steps: &[StepDesc]| {
        assert_eq!(qdb_pipeline_begin(pipeline, null(), 0, 1, 1, 0, 1), 0);
        let count = steps.len() as i64;
        let result = qdb_pipeline_next(pipeline, steps.as_ptr(), count, 0, 1, output);
        assert_eq!(result, FAILED_CALL);
        failure_message()
    };
    for (step, expected) in [
        (NO_STEP, "state"),
        (StepDesc { kind: 2, ..NO_STEP }, "probe driver"),
        (StepDesc { kind: 3, ..NO_STEP }, "runtime filter"),
        (StepDesc { kind: 4, ..NO_STEP }, "state"),
        (StepDesc { kind: 5, ..NO_STEP }, "grouping"),
        (StepDesc { kind: 6, ..NO_STEP }, "no step 6"),
        (StepDesc { share: -1, ..NO_STEP }, "share"),
        (StepDesc { column_count: -1, ..NO_STEP }, "column"),
    ] {
        let message = failure(&[step]);
        assert!(message.contains(expected), "{message}");
    }
    let message = failure(&[]);
    assert!(message.contains("a pipeline without the step"), "{message}");
    for (columns, rows, steps, bytes) in
        [(-1, 0, 0, 0), (0, -1, 0, 0), (0, 0, -1, 0), (0, 0, 0, -1)]
    {
        let result = qdb_pipeline_begin(pipeline, null(), columns, rows, steps, bytes, 1);
        assert_eq!(result, FAILED_CALL);
    }
    qdb_pipeline_destroy(pipeline);
    qdb_batch_destroy(output);
    assert_eq!(tas.rss_mem_used(), 0);
}
