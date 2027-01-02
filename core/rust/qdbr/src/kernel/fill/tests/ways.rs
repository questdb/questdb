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

//! The ways between the points of a `haversine_dist_deg()`, whose parts fill the gaps.

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::test_seed;
use rand::SeedableRng;

/// A point: its latitude, its longitude and its instant.
type Point = (f64, f64, i64);

fn distance(from: Point, to: Point) -> f64 {
    let (from_latitude, to_latitude) = (from.0.to_radians(), to.0.to_radians());
    let latitude = ((to_latitude - from_latitude) / 2.0).sin();
    let longitude = ((to.1 - from.1).to_radians() / 2.0).sin();
    let a = latitude * latitude + from_latitude.cos() * to_latitude.cos() * longitude * longitude;
    6371.088 * 2.0 * a.sqrt().atan2((1.0 - a).sqrt())
}

/// The state of the aggregate for a way from `first` to `last` of the length `length`.
fn state(first: Point, last: Point, length: f64) -> Cell {
    let mut bytes = vec![];
    for (latitude, longitude, instant) in [first, last] {
        bytes.extend(latitude.to_le_bytes());
        bytes.extend(longitude.to_le_bytes());
        bytes.extend(instant.to_le_bytes());
    }
    bytes.extend(length.to_le_bytes());
    bytes.extend(last.0.to_radians().cos().to_le_bytes());
    Some(bytes)
}

/// The points of a key in a bucket.
#[derive(Copy, Clone)]
pub(super) struct Ride {
    line: usize,
    first: Point,
    last: Point,
    length: f64,
}

impl Ride {
    pub(super) fn new_for_test(line: usize, first: Point, last: Point, length: f64) -> Self {
        Self { line, first, last, length }
    }
}

/// The length of the way in the bucket `line`, for a key with the rides `rides`.
fn expected(rides: &[Ride], line: usize, has_key: bool) -> f64 {
    let next = rides.iter().position(|ride| ride.line > line);
    let next = next.unwrap_or(rides.len());
    // the ways of a key that starts behind the first bucket stay apart
    let is_joined = rides[0].line == 0;
    let gap = |from: &Ride, to: &Ride| {
        let time = (to.first.2 - from.last.2) as f64;
        distance(from.last, to.first) / time
    };
    if next > 0 && rides[next - 1].line == line {
        let own = &rides[next - 1];
        let mut length = own.length;
        if is_joined && next > 1 {
            let part = (own.first.2 - bucket(line)) as f64;
            length += part * gap(&rides[next - 2], own);
        }
        if is_joined && next < rides.len() {
            let part = (bucket(line + 1) - own.last.2) as f64;
            length += part * gap(own, &rides[next]);
        }
        return length;
    }
    let (from, to) = match next {
        _ if (1..rides.len()).contains(&next) => (&rides[next - 1], &rides[next]),
        _ if !has_key || rides.len() < 2 => return 0.0,
        0 => (&rides[0], &rides[1]),
        _ => (&rides[next - 2], &rides[next - 1]),
    };
    HOUR as f64 * gap(from, to)
}

impl Case {
    /// Compares the length in each of `rows`, which lie anywhere in the output.
    pub(super) fn check_ways(&self, rows: &[Row]) {
        for row in rows {
            let group = match self.keys {
                0 => 0,
                _ => i32::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap()),
            };
            let actual = as_double(SqlType::DOUBLE, &row[1 + self.keys]);
            let expected = expected(&self.rides[group as usize], line_of(row), self.keys > 0);
            assert!((actual - expected).abs() < 1e-6, "{actual}, not {expected}");
        }
    }
}

/// Rides of keys, each of which has some in so many of 1,000 buckets as `densities` says.
fn case_of(keys: usize, densities: &[u32], lines: usize, rng: &mut StdRng) -> Case {
    let point = |rng: &mut StdRng, line: usize| {
        let near = |rng: &mut StdRng| rng.random_range(-20.0..20.0);
        (
            near(rng),
            near(rng),
            bucket(line) + rng.random_range(0..HOUR),
        )
    };
    let mut columns = vec![(SqlType::INT, Fill::Key); keys];
    columns.push((SqlType::BINARY, Fill::Way));
    let mut case = Case::new(&columns, keys, 5, 0, 0, rng);
    case.rides = vec![vec![]; densities.len()];
    for line in 0..lines {
        for ((group, rides), &density) in case.rides.iter_mut().enumerate().zip(densities) {
            if rng.random_range(0..1_000) >= density {
                continue;
            }
            let (first, last) = (point(rng, line), point(rng, line));
            let ride = Ride {
                line,
                first,
                last,
                length: rng.random_range(0.0..9.0),
            };
            rides.push(ride);
            let mut row = vec![long(bucket(line))];
            row.extend((0..keys).map(|_| Some((group as i32).to_le_bytes().to_vec())));
            row.push(state(ride.first, ride.last, ride.length));
            case.relation.rows.push(row);
        }
    }
    case.lines = Some(lines + 5);
    case
}

/// Fills the gaps between such rides, and compares every length.
fn check_case(keys: usize, densities: &[u32], lines: usize, drivers: usize, rng: &mut StdRng) {
    let mut case = case_of(keys, densities, lines, rng);
    if case.relation.rows.is_empty() {
        return;
    }
    let tas = TestAllocatorState::new();
    let output = if keys == 0 {
        case.stream(9, rng, &tas)
    } else {
        case.fill(drivers, drivers > 1, rng, &tas)
    };
    assert_eq!(tas.rss_mem_used(), 0);
    let output = output.unwrap().unwrap();
    let groups = case.rides.iter().filter(|rides| !rides.is_empty()).count();
    assert_eq!(output.len(), (lines + 5) * groups);
    case.check_ways(&output);
}

#[test]
fn a_gap_has_its_part_of_the_way() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for density in [100, 500, 1_000] {
        check_case(0, &[density], 40, 1, rng);
        check_case(1, &[density; 5], 40, 2, rng);
    }
}

#[test]
fn a_way_goes_on_in_the_next_rows() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    // the rows take several ranges, of which some keys have one row or none in the last
    let mut densities = [1_000; 50];
    densities[20..].fill(5);
    for drivers in [1, 3] {
        check_case(1, &densities, 1_000, drivers, rng);
    }
    case_of(1, &densities, 1_000, rng).breach_each_step(rng);
}

/// Their first rows have so many bytes that a chain makes room for others as soon as it leaves
/// them.
#[test]
fn many_keys_go_on_from_their_first_rows() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for drivers in [1, 3] {
        check_case(1, &[1_000; 600], 200, drivers, rng);
    }
}

/// If a reader runs out of memory halfway through advancing a chain (e.g. inside `State::keep`'s
/// text copy after `set_each` mutated `state`), another reader entering that chain after memory
/// recovers must receive the error instead of reading corrupted `Way` values.
#[test]
fn a_broken_chain_never_gives_corrupt_ways_to_another_reader() {
    use crate::kernel::fill::{FillDriver, FillReader, Filling};
    use crate::kernel::progress::Progress;
    use crate::kernel::BATCH_ROWS;

    let rng = &mut StdRng::seed_from_u64(7);
    let case = case_of(1, &[500; 300], 600, rng);
    let mut hit_oom_in_pass = false;
    // Prime part 0, then jump to `parts - 1` across headroom budgets covering multiple Arena chunk
    // sizes so OOM hits mid-`pass(k)` (after `set_each` mutated `state`, inside `move_to`). After
    // lifting the limit, reader 2 enters skipped parts `1..parts - 1` and must either receive the
    // chain error or produce valid `Way` rows verified by `check_part` (Row 173: `check_ways`).
    for headroom in (0..=163_840).step_by(2_048) {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = &tas.allocator();
        let spec = case.spec(allocator).unwrap();
        let constants = case
            .relation
            .batch(std::slice::from_ref(&case.constants), rng);
        // SAFETY: constants live for the duration of the call.
        let filling =
            unsafe { Filling::new(Arc::clone(&spec), &constants.descs, 1, allocator) }.unwrap();
        constants.end();
        let mut driver = FillDriver::new(Arc::clone(&spec), allocator).unwrap();
        for chunk in case.relation.rows.chunks(BATCH_ROWS) {
            let batch = case.relation.batch(chunk, rng);
            // SAFETY: batch lives for the duration of the call.
            unsafe { driver.push(&filling, &batch.descs, chunk.len(), 0) }.unwrap();
            batch.end();
        }
        filling.finish(&mut driver).unwrap();
        filling.lay_grid(&case.grid()).unwrap();
        loop {
            let tasks = filling.next_round(Some(&mut driver)).unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                filling.merge(&mut driver, task).unwrap();
            }
        }
        let parts = filling.parts().unwrap();
        assert!(parts >= 4, "expected >= 4 parts, got {parts}");
        let mut r1 = FillReader::new(&spec, &[], allocator).unwrap();
        let mut r2 = FillReader::new(&spec, &[], allocator).unwrap();
        let mut outputs = Outputs::new(allocator);
        // Jump straight to `parts - 1` with tight headroom so OOM hits mid-`pass(0)` (after
        // `own_texts()` + `set_each` mutated `state`, inside `move_to`, leaving `*next == 0`).
        r1.begin(&filling, parts - 1).unwrap();
        tas.set_tracker_limit(tas.tracker_used() + headroom);
        let err = r1.next(&filling, outputs.batch());
        tas.set_tracker_limit(usize::MAX);
        if let Err(e) = err {
            assert!(e.is_out_of_memory(), "{}", e.message());
            hit_oom_in_pass = true;
            // Reader 2 enters part 0 (where `step == *next == 0`) and skipped parts after memory
            // is restored: either it gets the chain error, or every row passes `check_part`
            // (Row 173: `check_ways`).
            let mut rows = vec![];
            for p in 0..parts - 1 {
                if r2.begin(&filling, p).is_ok() {
                    loop {
                        match r2.next(&filling, outputs.batch()) {
                            Ok(Progress::HasOutput) => rows.extend(outputs.take()),
                            Ok(Progress::NeedsInput) => {
                                rows.extend(outputs.take());
                                break;
                            }
                            Ok(other) => panic!("{other:?}"),
                            Err(e) => {
                                assert!(e.is_out_of_memory(), "{}", e.message());
                                break;
                            }
                        }
                    }
                }
            }
            case.check_part(rows);
        }
        outputs.end();
        drop((r1, r2, outputs, driver, filling, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }
    assert!(hit_oom_in_pass);
}

/// `Fill::Way` state compaction starting from NULL rows across multiple parts, read out of order.
#[test]
fn way_state_compacts_from_null_start_across_parts() {
    use crate::kernel::fill::{FillDriver, FillReader, Filling};
    use crate::kernel::progress::Progress;
    use crate::kernel::BATCH_ROWS;

    let rng = &mut StdRng::seed_from_u64(47);
    let groups = 200usize;
    let lines = 900usize;
    let mut case = case_of(1, &[0; 200], 0, rng);
    case.lines = Some(lines);
    case.rides = vec![vec![]; groups];
    // Anchor line 0 with an explicit NULL row for group 0 so `first_bucket` is `bucket(0)` and
    // part 0 initializes `State::own_texts()` with `taken() == 0`; groups 1..200 have no rows in
    // 0..150 and rides on even lines 150..900 so their compaction starts from NULL state.
    case.relation.rows.push(vec![
        long(bucket(0)),
        Some(0i32.to_le_bytes().to_vec()),
        None,
    ]);
    for line in (150..lines).step_by(2) {
        for group in 1..groups {
            let lat = (group % 20) as f64 - 10.0;
            let lon = ((line / 10) % 20) as f64 - 10.0;
            let p0 = (lat, lon, bucket(line) + 1_000);
            let p1 = (lat + 0.01, lon + 0.01, bucket(line) + HOUR - 1_000);
            let ride = Ride { line, first: p0, last: p1, length: 1.5 };
            case.rides[group].push(ride);
            case.relation.rows.push(vec![
                long(bucket(line)),
                Some((group as i32).to_le_bytes().to_vec()),
                state(p0, p1, 1.5),
            ]);
        }
    }
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    let spec = case.spec(alloc).unwrap();
    let consts = case
        .relation
        .batch(std::slice::from_ref(&case.constants), rng);
    // SAFETY: `consts` lives for the call.
    let filling = unsafe { Filling::new(Arc::clone(&spec), &consts.descs, 1, alloc) }.unwrap();
    consts.end();
    let mut driver = FillDriver::new(Arc::clone(&spec), alloc).unwrap();
    for (idx, chunk) in case.relation.rows.chunks(BATCH_ROWS).enumerate() {
        let batch = case.relation.batch(chunk, rng);
        // SAFETY: `batch` lives for the call.
        unsafe {
            driver.push(
                &filling,
                &batch.descs,
                chunk.len(),
                (idx * BATCH_ROWS) as u64,
            )
        }
        .unwrap();
        batch.end();
    }
    filling.finish(&mut driver).unwrap();
    filling.lay_grid(&case.grid()).unwrap();
    loop {
        let tasks = filling.next_round(Some(&mut driver)).unwrap();
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            filling.merge(&mut driver, task).unwrap();
        }
    }
    let parts = filling.parts().unwrap();
    assert!(parts >= 4, "expected >= 4 parts, got {parts}");
    let mut reader = FillReader::new(&spec, &[], alloc).unwrap();
    let mut outputs = Outputs::new(alloc);
    let mut order = vec![0, parts - 1];
    order.extend(1..parts - 1);
    let mut all_rows = vec![];
    for part in order {
        reader.begin(&filling, part).unwrap();
        loop {
            let p = reader.next(&filling, outputs.batch()).unwrap();
            all_rows.extend(outputs.take());
            if p != Progress::HasOutput {
                break;
            }
        }
    }
    outputs.end();
    assert_eq!(all_rows.len(), groups * lines);
    let (null_group, ride_groups): (Vec<Row>, Vec<Row>) = all_rows
        .into_iter()
        .partition(|row| i32::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap()) == 0);
    assert_eq!(null_group.len(), lines);
    for row in &null_group {
        assert_eq!(as_double(SqlType::DOUBLE, &row[2]), 0.0);
    }
    case.check_ways(&ride_groups);
    drop((reader, outputs, driver, filling, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}
