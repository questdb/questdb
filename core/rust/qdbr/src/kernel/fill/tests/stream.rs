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

//! The FILL without a key, batch by batch.

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::fill::FillStream;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::{test_seed, BATCH_ROWS};
use rand::SeedableRng;

impl Case {
    /// Streams the rows, ordered by bucket, in batches of at most `most` rows, or returns
    /// `None` after a bucket failed.
    pub(super) fn stream(
        &mut self,
        most: usize,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<Option<Vec<Row>>> {
        let allocator = &tas.allocator();
        let constants = self
            .relation
            .batch(std::slice::from_ref(&self.constants), rng);
        let (spec, symbols) = (self.spec(allocator)?, self.relation.symbols());
        // SAFETY: the constants are there for the call.
        let mut stream = unsafe { FillStream::new(spec, &constants.descs, &symbols, allocator) }?;
        constants.end();
        let mut outputs = Outputs::new(allocator);
        let mut output = vec![];
        let mut is_done = false;
        let mut has_grid = false;
        for range in cut(self.relation.rows.len(), most, rng) {
            let rows = &self.relation.rows[range];
            let batch = self.relation.batch(rows, rng);
            // SAFETY: the batch stays until the next one.
            let mut push = |outputs: &mut Outputs| unsafe {
                stream.push(&batch.descs, rows.len(), outputs.batch())
            };
            let mut progress = push(&mut outputs)?;
            if progress == Progress::Evaluate {
                assert!(!has_grid);
                has_grid = true;
                assert_eq!(stream.first_bucket()?, as_long(&rows[0][0]));
                stream.lay_grid(&self.grid())?;
                // SAFETY: as above.
                progress = unsafe { stream.push(&batch.descs, rows.len(), outputs.batch()) }?;
            }
            loop {
                assert_eq!(progress == Progress::Failed, stream.failure().is_some());
                if progress == Progress::Failed {
                    return Ok(None);
                }
                output.extend(outputs.take());
                if progress != Progress::HasOutput {
                    break;
                }
                progress = stream.next(outputs.batch())?;
            }
            outputs.end();
            batch.end();
            if progress == Progress::DoneEarly {
                is_done = true;
                break;
            }
            assert_eq!(progress, Progress::NeedsInput);
        }
        if is_done {
            return Ok(Some(output));
        }
        if !has_grid {
            stream.lay_grid(&self.grid())?;
        }
        stream.finish();
        loop {
            let progress = stream.next(outputs.batch())?;
            output.extend(outputs.take());
            if progress != Progress::HasOutput {
                break;
            }
        }
        outputs.end();
        Ok(Some(output))
    }

    fn sort_by_bucket(&mut self) {
        self.relation.rows.sort_by_key(|row| as_long(&row[0]));
    }

    fn check_stream(&mut self, most: usize, rng: &mut StdRng) {
        self.sort_by_bucket();
        if self.relation.rows.is_empty() && self.lines.is_none() {
            self.lines = Some(0);
        }
        let tas = TestAllocatorState::new();
        let actual = self.stream(most, rng, &tas).unwrap().unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
        let expected = self.expected().into_iter().flatten().collect();
        let (actual, expected) = (self.plain(actual), self.plain(expected));
        assert_eq!(actual.len(), expected.len());
        for (line, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
            assert_eq!(actual, expected, "line {line}, {:?}", self.fills);
        }
    }
}

#[test]
fn every_bucket_has_a_row() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for density in [0, 1, 30, 90, 99, 100] {
        for most in [1, 7, BATCH_ROWS] {
            for lines in [1, 100, 5_000] {
                let columns = random_columns(1, rng);
                let mut case = Case::new(&columns, 0, 1, lines, density, rng);
                case.check_stream(most, rng);
            }
        }
    }
}

#[test]
fn a_bucket_is_as_long_as_the_calendar_says() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for step in CALENDARS {
        for density in [5, 60] {
            for most in [1, 7, BATCH_ROWS] {
                let columns = random_columns(1, rng);
                let case = Case::new(&columns, 0, 1, 120, density, rng);
                case.on(step).check_stream(most, rng);
            }
        }
    }
}

#[test]
fn the_buckets_behind_a_value_that_failed_fail() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::LONG, Fill::Linear),
        (SqlType::LONG, Fill::Previous(2)),
    ];
    for most in [1, 3] {
        let mut case = Case::new(&columns, 0, 1, 3, 100, rng);
        case.sort_by_bucket();
        case.relation.rows[2][1..].fill(failed(7));
        case.lines = Some(5);
        case.check_stream(most, rng);
    }
}

#[test]
fn a_batch_that_leaves_no_bucket_out_passes_through() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [(SqlType::LONG, Fill::Previous(1))];
    let mut case = Case::new(&columns, 0, 1, 1_000, 100, rng);
    case.sort_by_bucket();
    case.lines = None;
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let constants = case
        .relation
        .batch(std::slice::from_ref(&case.constants), rng);
    let mut outputs = Outputs::new(allocator);
    let mut output = vec![];
    // SAFETY: the batches are there for all calls.
    let mut stream = unsafe {
        FillStream::new(
            case.spec(allocator).unwrap(),
            &constants.descs,
            &[0; 2],
            allocator,
        )
    }
    .unwrap();
    stream.lay_grid(&case.grid()).unwrap();
    let (first, rest) = case.relation.rows.split_at(500);
    // the second batch leaves a bucket out
    for (rows, passes) in [(first, true), (&rest[1..], false)] {
        let batch = case.relation.batch(rows, rng);
        // SAFETY: as above.
        unsafe { stream.push(&batch.descs, rows.len(), outputs.batch()) }.unwrap();
        let is_same = outputs.batch().columns()[1].data == batch.descs[1].data;
        assert_eq!(is_same, passes);
        output.extend(outputs.take());
        outputs.end();
    }
    let mut expected = case.relation.rows.clone();
    expected[500][1] = expected[499][1].clone();
    assert_eq!(output, expected);
}

#[test]
fn a_bucket_that_fails_ends_the_stream() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let mut case = Case::new(&[(SqlType::LONG, Fill::Linear)], 0, 1, 10, 100, rng);
    case.sort_by_bucket();
    case.relation.rows[0][0] = failed(5);
    let tas = TestAllocatorState::new();
    assert_eq!(case.stream(5, rng, &tas).unwrap(), None);
}

#[test]
fn a_row_between_two_buckets_is_an_error() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for (line, most) in [(0, 10), (3, 1), (3, 10), (9, 10)] {
        let columns = [(SqlType::LONG, Fill::Linear)];
        let mut case = Case::new(&columns, 0, 1, 10, 100, rng);
        case.lines = Some(12);
        case.sort_by_bucket();
        case.relation.rows[line][0] = long(bucket(line) + 1);
        let tas = TestAllocatorState::new();
        let error = case.stream(most, rng, &tas).unwrap_err();
        let (from, to) = (bucket(line) + 1, bucket(line + 1));
        assert_eq!(
            error.message(),
            format!("sample by fill: data row timestamp {from} precedes next bucket {to}")
        );
    }
}

#[test]
fn a_stream_keeps_to_its_memory_limit() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::STRING, Fill::Previous(1)),
        (SqlType::DOUBLE, Fill::Linear),
    ];
    let mut case = Case::new(&columns, 0, 1, 3_000, 50, rng);
    case.sort_by_bucket();
    breach_everywhere(|tas| case.stream(100, rng, tas).map(|_| ()));
}

/// A kept stream leaves nothing of the execution before in the next one, including updated
/// constants and failed-cell token columns.
#[test]
fn a_stream_runs_many_executions() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::VARCHAR, Fill::Previous(1)),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::VARCHAR, Fill::Constant),
    ];
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let first = Case::new(&columns, 0, 1, 1, 100, rng);
    let spec = first.spec(allocator).unwrap();
    let mut stream = FillStream::empty(Arc::clone(&spec), &[], allocator).unwrap();
    let mut outputs = Outputs::new(allocator);
    for _ in 0..12 {
        let lines = rng.random_range(1..80);
        let density = rng.random_range(0..=100);
        let mut case = Case::new(&columns, 0, 1, lines, density, rng);
        case.sort_by_bucket();
        if case.relation.rows.is_empty() && case.lines.is_none() {
            case.lines = Some(0);
        }
        if !case.relation.rows.is_empty() && rng.random_ratio(1, 5) {
            let at = rng.random_range(0..case.relation.rows.len());
            case.relation.rows[at][1] = failed(9);
        }
        let constants = case
            .relation
            .batch(std::slice::from_ref(&case.constants), rng);
        // SAFETY: the constants are there for the call.
        unsafe { stream.set_constants(&constants.descs) }.unwrap();
        constants.end();
        let mut actual = vec![];
        let mut has_grid = false;
        let mut is_done = false;
        for range in cut(case.relation.rows.len(), 20, rng) {
            let rows = &case.relation.rows[range];
            let batch = case.relation.batch(rows, rng);
            // SAFETY: the batch stays until the next one.
            let mut progress =
                unsafe { stream.push(&batch.descs, rows.len(), outputs.batch()) }.unwrap();
            if progress == Progress::Evaluate {
                has_grid = true;
                stream.lay_grid(&case.grid()).unwrap();
                progress =
                    unsafe { stream.push(&batch.descs, rows.len(), outputs.batch()) }.unwrap();
            }
            loop {
                actual.extend(outputs.take());
                if progress != Progress::HasOutput {
                    break;
                }
                progress = stream.next(outputs.batch()).unwrap();
            }
            outputs.end();
            batch.end();
            if progress == Progress::DoneEarly {
                is_done = true;
                break;
            }
        }
        if !is_done {
            if !has_grid {
                stream.lay_grid(&case.grid()).unwrap();
            }
            stream.finish();
            loop {
                let progress = stream.next(outputs.batch()).unwrap();
                actual.extend(outputs.take());
                if progress != Progress::HasOutput {
                    break;
                }
            }
            outputs.end();
        }
        let expected: Vec<Row> = case.expected().into_iter().flatten().collect();
        assert_eq!(case.plain(actual), case.plain(expected));
        stream.renew(&mut Excess::new(random_excess(rng)));
    }
    drop((stream, outputs, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// A kept stream allocates nothing once warm (including Fill::Constant) and frees its excess on renew.
#[test]
fn a_stream_that_stays_allocates_little() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::VARCHAR, Fill::Previous(1)),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::VARCHAR, Fill::Constant),
        (SqlType::LONG, Fill::Constant),
    ];
    let mut case = Case::new(&columns, 0, 1, 50, 60, rng);
    case.lines = Some(50);
    case.constants[3] = Some(b"const_fill_val".to_vec());
    case.constants[4] = long(42);
    for row in &mut case.relation.rows {
        for (cell, &ty) in row.iter_mut().zip(case.relation.types.iter()) {
            if is_failed(cell) {
                *cell = null_of(ty);
            }
        }
    }
    case.sort_by_bucket();
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let spec = case.spec(allocator).unwrap();
    let mut stream = FillStream::empty(Arc::clone(&spec), &[], allocator).unwrap();
    let mut outputs = Outputs::new(allocator);
    let expected: Vec<Row> = case.expected().into_iter().flatten().collect();
    let mut counts = vec![];
    for _ in 0..4 {
        let batch_rng = &mut StdRng::seed_from_u64(1);
        let constants = case
            .relation
            .batch(std::slice::from_ref(&case.constants), batch_rng);
        let batch = case.relation.batch(&case.relation.rows, batch_rng);
        let before = tas.malloc_count() + tas.realloc_count();
        // SAFETY: the constants and batch stay for the calls.
        unsafe { stream.set_constants(&constants.descs) }.unwrap();
        let rows = case.relation.rows.len();
        let mut progress = unsafe { stream.push(&batch.descs, rows, outputs.batch()) }.unwrap();
        if progress == Progress::Evaluate {
            stream.lay_grid(&case.grid()).unwrap();
            progress = unsafe { stream.push(&batch.descs, rows, outputs.batch()) }.unwrap();
        }
        let mut actual = vec![];
        loop {
            actual.extend(outputs.take());
            if progress != Progress::HasOutput {
                break;
            }
            progress = stream.next(outputs.batch()).unwrap();
        }
        stream.finish();
        loop {
            let progress = stream.next(outputs.batch()).unwrap();
            actual.extend(outputs.take());
            if progress != Progress::HasOutput {
                break;
            }
        }
        assert_eq!(case.plain(actual), case.plain(expected.clone()));
        outputs.end();
        counts.push(tas.malloc_count() + tas.realloc_count() - before);
        constants.end();
        batch.end();
        stream.renew(&mut Excess::new(0));
    }
    assert_eq!(counts[2..], [0, 0], "{counts:?}");
    assert_frees_the_excess(&tas, |excess| {
        stream.renew(&mut Excess::new(excess));
    });
    drop((stream, outputs, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Renewing a stream while a previous `RowBatch` still holds `HeldTexts` detaches the stream's
/// arenas so the held batch remains intact and the next execution never carries prior texts.
#[test]
fn a_stream_renew_detaches_held_texts() {
    let rng = &mut StdRng::seed_from_u64(13);
    let columns = [(SqlType::VARCHAR, Fill::Previous(1))];
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut c1 = Case::new(&columns, 0, 1, 10, 0, rng);
    c1.lines = Some(10);
    c1.relation.rows = vec![
        vec![
            long(bucket(0)),
            Some("exec1_first_text_payload".as_bytes().to_vec()),
        ],
        vec![
            long(bucket(5)),
            Some("exec1_second_text_payload".as_bytes().to_vec()),
        ],
    ];
    let spec = c1.spec(allocator).unwrap();
    let mut stream = FillStream::empty(Arc::clone(&spec), &[], allocator).unwrap();
    let mut held_batch = crate::kernel::row_store::RowBatch::new(allocator);
    let b1 = c1.relation.batch(&c1.relation.rows, rng);
    stream.lay_grid(&c1.grid()).unwrap();
    // SAFETY: `b1` stays live for the push.
    let p = unsafe { stream.push(&b1.descs, 2, &mut held_batch) }.unwrap();
    assert_eq!(p, Progress::NeedsInput);
    b1.end();
    // Do NOT clear `held_batch` yet — simulate Phase 1 of ExecutionMemory#end running before Phase 3.
    let before_renew = read(held_batch.columns(), held_batch.rows());
    stream.renew(&mut Excess::new(usize::MAX));
    // Execution 2 runs into a separate batch while `held_batch` from Execution 1 is STILL pinned.
    let mut c2 = Case::new(&columns, 0, 1, 6, 0, rng);
    c2.lines = Some(6);
    c2.relation.rows = vec![vec![
        long(bucket(0)),
        Some("exec2_brand_new_text".as_bytes().to_vec()),
    ]];
    let b2 = c2.relation.batch(&c2.relation.rows, rng);
    let mut out2 = Outputs::new(allocator);
    stream.lay_grid(&c2.grid()).unwrap();
    // SAFETY: `b2` stays live for the push.
    let _ = unsafe { stream.push(&b2.descs, 1, out2.batch()) }.unwrap();
    let mut actual2 = out2.take();
    stream.finish();
    loop {
        let p = stream.next(out2.batch()).unwrap();
        actual2.extend(out2.take());
        if p != Progress::HasOutput {
            break;
        }
    }
    b2.end();
    out2.end();
    // Execution 1's still-held batch must be byte-for-byte unchanged, and Execution 2 matches its oracle.
    assert_eq!(read(held_batch.columns(), held_batch.rows()), before_renew);
    let expected2: Vec<Row> = c2.expected().into_iter().flatten().collect();
    assert_eq!(c2.plain(actual2), c2.plain(expected2));
    drop((held_batch, out2, stream, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn fill_stream_emits_valid_i64_max_rows() {
    let rng = &mut StdRng::seed_from_u64(0x57EA_7FFF);
    for is_nano in [false, true] {
        let ts_ty = if is_nano {
            SqlType::TIMESTAMP_NANO
        } else {
            SqlType::TIMESTAMP_MICRO
        };
        let unit = if is_nano { b'n' } else { b'U' };

        // 1. Single row at `i64::MAX` (`ALIGN TO FIRST OBSERVATION`).
        {
            let tas = TestAllocatorState::new();
            let allocator = &tas.allocator();
            let mut case = Case::new(&[(SqlType::LONG, Fill::Previous(1))], 0, 1, 1, 0, rng);
            case.relation.types[0] = ts_ty;
            case.relation.rows = vec![vec![long(i64::MAX), long(42)]];
            let spec = case.spec(allocator).unwrap();
            let mut stream = FillStream::empty(Arc::clone(&spec), &[], allocator).unwrap();
            let mut outputs = Outputs::new(allocator);
            let grid = GridSpec {
                is_nano,
                unit,
                stride: 1,
                clock: Clock::Ahead(0),
                origin: i64::MIN,
                first: i64::MAX,
                end: i64::MAX,
            };
            stream.lay_grid(&grid).unwrap();
            let batch = case.relation.batch(&case.relation.rows, rng);
            // SAFETY: `batch` lives for the call.
            let _ = unsafe { stream.push(&batch.descs, 1, outputs.batch()) }.unwrap();
            let mut actual = outputs.take();
            stream.finish();
            loop {
                let p = stream.next(outputs.batch()).unwrap();
                actual.extend(outputs.take());
                if p != Progress::HasOutput {
                    break;
                }
            }
            batch.end();
            outputs.end();
            assert_eq!(actual.len(), 1, "is_nano={is_nano}");
            assert_eq!(actual[0][0], long(i64::MAX));
            assert_eq!(actual[0][1], long(42));
            drop((outputs, stream, spec));
            assert_eq!(tas.rss_mem_used(), 0);
        }

        // 2. Multi-row range with a gap ending at `i64::MAX`.
        {
            let tas = TestAllocatorState::new();
            let allocator = &tas.allocator();
            let mut case = Case::new(&[(SqlType::LONG, Fill::Previous(1))], 0, 1, 3, 0, rng);
            case.relation.types[0] = ts_ty;
            case.relation.rows = vec![
                vec![long(i64::MAX - 2), long(10)],
                vec![long(i64::MAX), long(30)],
            ];
            let spec = case.spec(allocator).unwrap();
            let mut stream = FillStream::empty(Arc::clone(&spec), &[], allocator).unwrap();
            let mut outputs = Outputs::new(allocator);
            let grid = GridSpec {
                is_nano,
                unit,
                stride: 1,
                clock: Clock::Ahead(0),
                origin: i64::MIN,
                first: i64::MAX - 2,
                end: i64::MAX,
            };
            stream.lay_grid(&grid).unwrap();
            let batch = case.relation.batch(&case.relation.rows, rng);
            // SAFETY: `batch` lives for the call.
            let _ = unsafe { stream.push(&batch.descs, 2, outputs.batch()) }.unwrap();
            let mut actual = outputs.take();
            stream.finish();
            loop {
                let p = stream.next(outputs.batch()).unwrap();
                actual.extend(outputs.take());
                if p != Progress::HasOutput {
                    break;
                }
            }
            batch.end();
            outputs.end();
            assert_eq!(actual.len(), 3, "is_nano={is_nano}");
            assert_eq!(actual[0], vec![long(i64::MAX - 2), long(10)]);
            assert_eq!(actual[1], vec![long(i64::MAX - 1), long(10)]);
            assert_eq!(actual[2], vec![long(i64::MAX), long(30)]);
            drop((outputs, stream, spec));
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }
}
