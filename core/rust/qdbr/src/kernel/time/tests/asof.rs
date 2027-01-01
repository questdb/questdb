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

//! ASOF and LT JOIN over a collected right side.

use super::*;
use crate::kernel::time::asof::{AsofDriver, AsofParts, Nearest};
use crate::kernel::time::reach::Reach;
use crate::kernel::BATCH_ROWS;

/// The columns of the left side behind its keys: the time, the check and a LONG that tells
/// the row.
pub struct AsofCase {
    pub left: Relation,
    pub right: RightCase,
    pub nearest: Nearest,
    pub tolerance: Option<i64>,
    pub has_check: bool,
}

/// What a join returned: a row of the left side with the output of the right one.
#[derive(Default)]
struct Returned {
    rows: Vec<Row>,
    is_failed: bool,
}

/// The number of rows of each side, and of the keys they have.
#[derive(Copy, Clone, Debug)]
pub struct Size {
    pub left: usize,
    pub right: usize,
    pub keys: u64,
}

impl AsofCase {
    /// A join of random rows by keys of the types `keys`.
    pub fn new(keys: &[SqlType], units: (SqlType, SqlType), size: Size, rng: &mut StdRng) -> Self {
        let any_shape = |rng: &mut StdRng| {
            [Shape::Ascending, Shape::Late, Shape::Random][rng.random_range(0..3)]
        };
        let gap = |ty: SqlType, rng: &mut StdRng| {
            let unit = if ty == NANO && units != (NANO, NANO) {
                1_000
            } else {
                1
            };
            unit * [1, 3, 40][rng.random_range(0..3)]
        };
        let is_sparse = rng.random();
        let row_of = |time: i64, rng: &mut StdRng| -> Row {
            let mut row: Row = keys
                .iter()
                .map(|&ty| value(ty, rng.random_range(0..size.keys), is_sparse))
                .collect();
            row.push(long(time));
            row
        };
        let mut left = vec![];
        let (own, shape) = (gap(units.0, rng), any_shape(rng));
        for (at, time) in times(size.left, own, shape, rng).into_iter().enumerate() {
            let mut row = row_of(time, rng);
            row.push(Some(vec![(rng.random_range(0..5) > 0) as u8]));
            row.push(long(at as i64));
            left.push(row);
        }
        let mut right = vec![];
        let (own, shape) = (gap(units.1, rng), any_shape(rng));
        for (at, time) in times(size.right, own, shape, rng).into_iter().enumerate() {
            let mut row = row_of(time, rng);
            row.push(long(at as i64));
            row.push(value(SqlType::VARCHAR, rng.random_range(0..40), false));
            row.push(value(SqlType::SYMBOL, rng.random_range(0..9), false));
            right.push(row);
        }
        let with = |own: &[SqlType]| [keys, own].concat();
        let (long, text, symbol) = (SqlType::LONG, SqlType::VARCHAR, SqlType::SYMBOL);
        let time = keys.len() as u32;
        let key = |(at, &ty): (usize, &SqlType)| KeyColumn {
            ty,
            build: at as u32,
            probe: at as u32,
            is_null_equal: rng.random_range(0..4) > 0,
        };
        let keys_of: Vec<_> = keys.iter().enumerate().map(key).collect();
        Self {
            left: Relation::new(with(&[units.0, SqlType::BOOLEAN, long]), left, 1, rng),
            right: RightCase {
                relation: Relation::new(with(&[units.1, long, text, symbol]), right, 2, rng),
                keys: keys_of,
                time,
                // the key and the time are columns like the others
                output: (0..time + 4).rev().collect(),
                dense: vec![],
            },
            nearest: [Nearest::NotAfter, Nearest::Before][rng.random_range(0..2)],
            tolerance: [None, Some(0), Some(7), Some(20_000)][rng.random_range(0..4)],
            has_check: rng.random_range(0..3) == 0,
        }
    }

    /// The column of the time of the left side, before those of the check and the row.
    pub fn time(&self) -> usize {
        self.right.time as usize
    }

    /// The rows of the join, in the order of the left side, but for left rows that fail.
    pub fn expected(&self) -> Vec<Row> {
        self.expected_where(|_, _| true)
    }

    /// The same, where a left row matches the right rows alone for which `passes` holds.
    pub fn expected_where(&self, passes: impl Fn(&Row, &Row) -> bool) -> Vec<Row> {
        let time = self.time();
        let right = &self.right.relation;
        let units = (self.left.types[time], right.types[time]);
        let passing = self.left.rows.iter().filter(|left| !self.fails_at(left));
        let rows = passing.map(|left| {
            let own = time_of(&left[time]);
            let bound = fine_exact(units.0, units.1, own);
            let oldest = bound.and_then(|bound| self.tolerance.map(|most| bound - most as i128));
            let may_match = bound.is_some() && !(self.has_check && left[time + 1] == Some(vec![0]));
            let candidates = right.rows.iter().enumerate().filter(|(_, row)| {
                let Some(row_time) = fine_exact(units.1, units.0, time_of(&row[time])) else {
                    return false;
                };
                let Some(bound) = bound else {
                    return false;
                };
                let is_before = match self.nearest {
                    Nearest::NotAfter => row_time <= bound,
                    Nearest::Before => row_time < bound,
                };
                may_match
                    && is_before
                    && oldest.is_none_or(|oldest| row_time >= oldest)
                    && has_same_key(&self.right.keys, (&self.left, left), (right, row))
                    && passes(left, row)
            });
            // the last row read among those of the latest time
            let found = candidates.max_by_key(|&(at, row)| (time_of(&row[time]), at));
            let mut result = left.clone();
            result.extend(self.right.output.iter().map(|&column| match found {
                Some((_, row)) => row[column as usize].clone(),
                None => null_of(right.types[column as usize]),
            }));
            result
        });
        rows.collect()
    }

    /// Whether the join cannot read what it needs of a left row.
    pub fn fails_at(&self, left: &Row) -> bool {
        let time = self.time() as u32;
        is_failed_row(left, (0..=time).chain(self.has_check.then_some(time + 1)))
    }

    /// The join of some of the rows.
    pub fn part(&self, rng: &mut StdRng) -> Self {
        Self {
            left: self.left.part(3, rng),
            right: self.right.part(4, rng),
            nearest: self.nearest,
            tolerance: self.tolerance,
            has_check: self.has_check,
        }
    }

    fn run(&self, way: Way, rng: &mut StdRng, tas: &TestAllocatorState) -> KernelResult<Returned> {
        let allocator = &tas.allocator();
        self.join(&mut self.drivers(way, allocator)?, way, rng, allocator)
    }

    fn drivers(&self, way: Way, allocator: &QdbAllocator) -> KernelResult<Vec<AsofDriver>> {
        let time = self.time();
        let right_spec = self.right.spec(allocator)?;
        let parts = AsofParts {
            nearest: self.nearest,
            time: (time as u32, self.left.types[time]),
            before: Reach::Constant(0),
            tolerance: self.tolerance,
            check: self.has_check.then_some(time as u32 + 1),
        };
        (0..way.drivers)
            .map(|_| AsofDriver::new(&right_spec, &parts, allocator))
            .collect()
    }

    fn join(
        &self,
        drivers: &mut [AsofDriver],
        way: Way,
        rng: &mut StdRng,
        allocator: &QdbAllocator,
    ) -> KernelResult<Returned> {
        let (time, mut returned) = (self.time(), Returned::default());
        let right_spec = self.right.spec(allocator)?;
        let Some(right) = self.right.collect(&right_spec, way, rng, allocator)? else {
            returned.is_failed = true;
            return Ok(returned);
        };
        assert!(!right.has_null_time());
        let mut batches: Vec<Vec<(Batch, usize)>> = drivers.iter().map(|_| vec![]).collect();
        for range in cut(self.left.rows.len(), BATCH_ROWS, rng) {
            let batch = self.left.batch(&self.left.rows[range.clone()], rng);
            batches[rng.random_range(0..way.drivers)].push((batch, range.len()));
        }
        let returned = Mutex::new(returned);
        let inputs = drivers.iter_mut().zip(batches).collect();
        for_each_driver(inputs, way.has_threads, |_, (driver, batches)| {
            let mut outputs = Outputs::new(allocator);
            for (batch, rows) in &batches {
                // SAFETY: the batches outlive the call and the reading of their output.
                unsafe { driver.join(&right, &batch.descs, *rows, outputs.batch()) }?;
                let has_failed = outputs.batch().failure().is_some();
                let left = read(&batch.descs, *rows);
                let joined = outputs.take();
                assert_eq!(joined.len() < *rows, has_failed);
                if has_failed {
                    let failed = &left[joined.len()];
                    let is_read = |at: usize| at <= time || (self.has_check && at == time + 1);
                    let mut cells = failed.iter().enumerate();
                    assert!(cells.any(|(at, cell)| is_read(at) && is_failed(cell)));
                }
                let mut returned = returned.lock().unwrap();
                returned.is_failed |= has_failed;
                returned.rows.extend(joined);
            }
            Ok(())
        })?;
        Ok(returned.into_inner().unwrap())
    }

    /// Runs the join and compares it with the nested loop.
    fn check(&self, rng: &mut StdRng) {
        let way = Way::any(rng);
        let (types, rows) = (&self.right.relation.types, self.right.relation.rows.len());
        let what = format!(
            "{:?} of {types:?}, {} and {rows} rows, tolerance {:?}, {way:?}",
            self.nearest,
            self.left.rows.len(),
            self.tolerance
        );
        println!("{what}");
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut drivers = self.drivers(way, &allocator).unwrap();
        if rng.random() {
            let former = self.part(rng);
            let own = TestAllocatorState::new();
            let run = former.join(&mut drivers, way, rng, &own.allocator());
            run.unwrap();
            drivers.iter_mut().for_each(|driver| renew(driver, rng));
            assert_eq!(
                own.rss_mem_used(),
                0,
                "{what}: memory of the last execution kept"
            );
        }
        let returned = self.join(&mut drivers, way, rng, &allocator).unwrap();
        drop(drivers);
        assert_eq!(tas.rss_mem_used(), 0, "{what}: memory left behind");
        if self.right.fails() {
            assert!(returned.is_failed && returned.rows.is_empty(), "{what}");
            return;
        }
        let must_fail = self.left.rows.iter().any(|left| self.fails_at(left));
        assert_eq!(returned.is_failed, must_fail, "{what}: failure");
        let left_cols = self.left.types.len();
        let canonical_key_outs: Vec<(usize, SqlType)> = self
            .right
            .output
            .iter()
            .enumerate()
            .filter_map(|(at, &col)| {
                let ty = self.right.relation.types[col as usize];
                let is_key = self.right.keys.iter().any(|k| k.build == col);
                (is_key && matches!(ty, SqlType::FLOAT | SqlType::DOUBLE))
                    .then_some((left_cols + at, ty))
            })
            .collect();
        let canonicalize = |rows: &mut [Row]| {
            for row in rows {
                for &(at, ty) in &canonical_key_outs {
                    if let Some(bytes) = &mut row[at] {
                        match ty {
                            SqlType::FLOAT => {
                                let v = f32::from_le_bytes(bytes[..].try_into().unwrap());
                                let canon = if v.is_nan() {
                                    f32::NAN
                                } else if v == 0.0 {
                                    0.0
                                } else {
                                    v
                                };
                                *bytes = canon.to_le_bytes().to_vec();
                            }
                            SqlType::DOUBLE => {
                                let v = f64::from_le_bytes(bytes[..].try_into().unwrap());
                                let canon = if v.is_nan() {
                                    f64::NAN
                                } else if v == 0.0 {
                                    0.0
                                } else {
                                    v
                                };
                                *bytes = canon.to_le_bytes().to_vec();
                            }
                            _ => {}
                        }
                    }
                }
            }
        };
        let (mut actual, mut expected) = (returned.rows, self.expected());
        if !canonical_key_outs.is_empty() {
            canonicalize(&mut expected);
        }
        actual.sort();
        expected.sort();
        if returned.is_failed {
            // the rows before one that failed are right
            assert!(
                actual.iter().all(|row| expected.binary_search(row).is_ok()),
                "{what}"
            );
            return;
        }
        assert_eq!(actual.len(), expected.len(), "{what}");
        for (actual, expected) in actual.iter().zip(&expected) {
            assert_eq!(actual, expected, "{what}");
        }
    }
}

#[test]
fn every_key_type_joins() {
    let rng = &mut rng();
    for ty in KEY_TYPES {
        for keys in [2, 12, 200] {
            let size = Size { left: 700, right: 600, keys };
            AsofCase::new(&[ty], SAME_UNIT, size, rng).check(rng);
        }
    }
}

#[test]
fn keys_of_two_precisions_join() {
    let rng = &mut rng();
    for keys in KEYS_OF_MICROS {
        for nanos in [0, 1] {
            let size = Size { left: 700, right: 900, keys: 2 };
            let mut case = AsofCase::new(keys, SAME_UNIT, size, rng);
            let sides = [&mut case.left, &mut case.right.relation];
            mix_key_precisions(sides, nanos, 6, rng);
            case.check(rng);
        }
    }
}

#[test]
fn composite_keys_join() {
    let rng = &mut rng();
    let (int, short, long) = (SqlType::INT, SqlType::SHORT, SqlType::LONG);
    let (symbol, text, byte) = (SqlType::SYMBOL, SqlType::VARCHAR, SqlType::BYTE);
    let lists: [&[SqlType]; 6] = [
        &[symbol, symbol],
        &[int, short, byte],
        &[symbol, long],
        &[text, symbol],
        &[SqlType::STRING, text, int],
        &[SqlType::UUID, SqlType::DOUBLE],
    ];
    for keys in lists {
        for values in [2, 5, 30] {
            let size = Size { left: 700, right: 900, keys: values };
            AsofCase::new(keys, SAME_UNIT, size, rng).check(rng);
        }
    }
}

#[test]
fn rows_join_by_time_alone() {
    let rng = &mut rng();
    // the last ones are more than the threads leave to one task
    for (left, right) in [
        (0, 0),
        (5, 0),
        (0, 5),
        (1, 1),
        (900, 7),
        (7, 900),
        (1_500, 6_000),
    ] {
        for _ in 0..6 {
            let size = Size { left, right, keys: 1 };
            AsofCase::new(&[], SAME_UNIT, size, rng).check(rng);
        }
    }
}

#[test]
fn a_key_with_very_many_rows_joins() {
    let rng = &mut rng();
    for ty in [SqlType::SYMBOL, SqlType::VARCHAR, SqlType::LONG] {
        for keys in [1, 2, 3] {
            let size = Size { left: 600, right: 9_000, keys };
            AsofCase::new(&[ty], SAME_UNIT, size, rng).check(rng);
        }
    }
}

#[test]
fn very_many_keys_with_few_rows_join() {
    let rng = &mut rng();
    for ty in [
        SqlType::SYMBOL,
        SqlType::STRING,
        SqlType::INT,
        SqlType::LONG256,
    ] {
        let size = Size { left: 3_000, right: 4_000, keys: 3_000 };
        AsofCase::new(&[ty], SAME_UNIT, size, rng).check(rng);
    }
}

#[test]
fn sides_of_two_precisions_join() {
    let rng = &mut rng();
    for units in [(MICRO, NANO), (NANO, MICRO), (NANO, NANO)] {
        for keys in [
            &[][..],
            &[SqlType::INT],
            &[SqlType::SYMBOL, SqlType::VARCHAR],
        ] {
            for _ in 0..4 {
                let size = Size { left: 700, right: 700, keys: 6 };
                AsofCase::new(keys, units, size, rng).check(rng);
            }
        }
    }
}

#[test]
fn the_smallest_and_largest_times_join() {
    let rng = &mut rng();
    let edges = [i64::MIN + 1, i64::MIN + 2, -1, 0, 1, i64::MAX - 1, i64::MAX];
    for units in [(MICRO, MICRO), (MICRO, NANO), (NANO, MICRO)] {
        for tolerance in [None, Some(0), Some(1), Some(i64::MAX)] {
            for nearest in [Nearest::NotAfter, Nearest::Before] {
                let size = Size { left: 60, right: 30, keys: 2 };
                let mut case = AsofCase::new(&[SqlType::INT], units, size, rng);
                (case.tolerance, case.nearest) = (tolerance, nearest);
                let pick = |rng: &mut StdRng| long(edges[rng.random_range(0..edges.len())]);
                case.right
                    .relation
                    .rows
                    .iter_mut()
                    .for_each(|row| row[1] = pick(rng));
                case.left.rows.iter_mut().for_each(|row| row[1] = pick(rng));
                // a left row without a time has no match
                case.left.rows[7][1] = long(i64::MIN);
                case.check(rng);
            }
        }
    }
}

#[test]
fn rows_of_one_time_join_with_the_last_one() {
    let rng = &mut rng();
    for keys in [&[][..], &[SqlType::INT]] {
        for right in [3, 9, 60, 5_000] {
            for times in [1, 1, 2] {
                let size = Size { left: 50, right, keys: 2 };
                let mut case = AsofCase::new(keys, SAME_UNIT, size, rng);
                for row in case.right.relation.rows.iter_mut() {
                    row[keys.len()] = long(5 + rng.random_range(0..times));
                }
                for (at, row) in case.left.rows.iter_mut().enumerate() {
                    row[keys.len()] = long(3 + at as i64 % 5);
                }
                case.check(rng);
            }
        }
    }
}

#[test]
fn keys_with_the_same_hash_stay_apart() {
    let rng = &mut rng();
    let uuid = |first: u64| {
        let words = [first, colliding(1, 1, first)];
        Some(words.map(u64::to_le_bytes).concat())
    };
    let keys: Vec<_> = (0..12).map(uuid).collect();
    for (right, own) in [(3, 0..2), (200, 3..12), (9_000, 3..5)] {
        for _ in 0..4 {
            let size = Size { left: 200, right, keys: 1 };
            let mut case = AsofCase::new(&[SqlType::UUID], SAME_UNIT, size, rng);
            for row in case.right.relation.rows.iter_mut() {
                row[0] = keys[rng.random_range(own.clone())].clone();
            }
            for row in case.left.rows.iter_mut() {
                row[0] = keys[rng.random_range(0..9)].clone();
            }
            case.check(rng);
        }
    }
}

#[test]
fn a_cell_that_fails_ends_only_a_join_that_reads_it() {
    let rng = &mut rng();
    for keys in [
        &[][..],
        &[SqlType::INT],
        &[SqlType::SYMBOL],
        &[SqlType::VARCHAR, SqlType::INT],
    ] {
        for _ in 0..12 {
            let size = Size { left: 300, right: 300, keys: 5 };
            // in the output of the right side the error goes to the rows that take it
            let mut case = AsofCase::new(keys, SAME_UNIT, size, rng);
            let columns = case.right.relation.types.len();
            for _ in 0..30 {
                let row = rng.random_range(0..size.right);
                let column = rng.random_range(keys.len() + 1..columns - 1);
                case.right.relation.rows[row][column] = failed(row as i32);
            }
            case.check(rng);
            let column = rng.random_range(0..keys.len() + 3);
            if rng.random() {
                let row = rng.random_range(0..size.left);
                case.left.rows[row][column] = failed(row as i32);
            } else {
                let row = rng.random_range(0..size.right);
                case.right.relation.rows[row][column.min(keys.len())] = failed(row as i32);
            }
            case.check(rng);
        }
    }
}

#[test]
fn a_right_row_without_a_time_is_reported() {
    let rng = &mut rng();
    let size = Size { left: 1, right: 3_000, keys: 5 };
    let mut case = AsofCase::new(&[SqlType::INT], SAME_UNIT, size, rng);
    case.right.relation.rows[2_345][1] = long(i64::MIN);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let spec = case.right.spec(allocator).unwrap();
    let way = Way { drivers: 3, has_threads: false, expected_rows: 0 };
    let right = case.right.collect(&spec, way, rng, allocator).unwrap();
    assert!(right.unwrap().has_null_time());
}

#[test]
fn a_breach_of_the_memory_limit_leaves_nothing_behind() {
    let seed = crate::kernel::test_seed();
    for (keys, right) in [
        (&[][..], 5_000),
        (&[SqlType::SYMBOL, SqlType::VARCHAR], 1_200),
    ] {
        let size = Size { left: 300, right, keys: 6 };
        let mut case = AsofCase::new(keys, SAME_UNIT, size, &mut StdRng::seed_from_u64(seed));
        case.tolerance = Some(20);
        breach_everywhere(|tas| {
            // every run does the same
            let rng = &mut StdRng::seed_from_u64(seed + 1);
            let way = Way { drivers: 2, has_threads: false, expected_rows: 0 };
            case.run(way, rng, tas).map(|_| ())
        });
    }
}

#[test]
fn mixed_precision_extremes_do_not_corrupt_or_drop_matches() {
    let rng = &mut StdRng::seed_from_u64(1);
    let pre_1677_us: i64 = -10_000_000_000_000_000;
    let year_2603_us: i64 = 19_975_555_200_000_000;

    // 1) Left MICRO x Right NANO across pre-1677, year 2603, i64::MAX, NULL_TIME.
    for nearest in [Nearest::NotAfter, Nearest::Before] {
        for tolerance in [None, Some(0), Some(1_000_000_000), Some(i64::MAX)] {
            let left_times = [i64::MIN, pre_1677_us, 0, year_2603_us, i64::MAX];
            let right_times = [i64::MIN + 1, 0, i64::MAX];
            let size = Size {
                left: left_times.len(),
                right: right_times.len(),
                keys: 1,
            };
            let mut case = AsofCase::new(&[], (MICRO, NANO), size, rng);
            (case.nearest, case.tolerance, case.has_check) = (nearest, tolerance, false);
            for (row, &ts) in case.left.rows.iter_mut().zip(&left_times) {
                row[0] = long(ts);
            }
            for (row, &ts) in case.right.relation.rows.iter_mut().zip(&right_times) {
                row[0] = long(ts);
            }
            case.check(rng);
        }
    }

    // 2) Left NANO x Right MICRO across pre-1677, sub-microsecond tolerance boundaries, and > 2262.
    for nearest in [Nearest::NotAfter, Nearest::Before] {
        for tolerance in [None, Some(499), Some(500), Some(1_000)] {
            let left_times = [i64::MIN, i64::MIN + 1, -1_500, 1_500, 2_500, i64::MAX];
            let right_times = [pre_1677_us, -2, 1, 2, year_2603_us];
            let size = Size {
                left: left_times.len(),
                right: right_times.len(),
                keys: 1,
            };
            let mut case = AsofCase::new(&[], (NANO, MICRO), size, rng);
            (case.nearest, case.tolerance, case.has_check) = (nearest, tolerance, false);
            for (row, &ts) in case.left.rows.iter_mut().zip(&left_times) {
                row[0] = long(ts);
            }
            for (row, &ts) in case.right.relation.rows.iter_mut().zip(&right_times) {
                row[0] = long(ts);
            }
            case.check(rng);
        }
    }
}

#[test]
fn bounds_and_asof_preserve_null_time_under_negative_and_null_reach() {
    use crate::allocator::AcVec;
    use crate::kernel::time::asof::Bounds;
    use crate::kernel::time::clocks::NULL_TIME;
    use crate::kernel::time::dense;
    use crate::kernel::time::reach::{Reach, Unit};

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // Direct Bounds::read tests: NULL_TIME must never turn into a valid timestamp.
    let base_times = [NULL_TIME, 100, i64::MAX, i64::MIN + 1];
    let time_col = dense(MICRO, &base_times);
    let mut through = AcVec::new_in(allocator.clone());
    let mut after = AcVec::new_in(allocator.clone());

    // Negative constant reach.
    let neg_parts = AsofParts {
        nearest: Nearest::NotAfter,
        time: (0, MICRO),
        before: Reach::Constant(-10),
        tolerance: None,
        check: None,
    };
    let mut bounds = Bounds::new(&neg_parts, MICRO, allocator).unwrap();
    // SAFETY: time_col points to live base_times.
    assert!(
        unsafe { bounds.read(&[time_col], base_times.len(), &mut through, &mut after) }
            .unwrap()
            .is_none()
    );
    assert_eq!(&through[..], &[NULL_TIME, 110, i64::MAX, i64::MIN + 11]);

    // NULL constant reach turns every row into NULL_TIME.
    let null_parts = AsofParts {
        nearest: Nearest::NotAfter,
        time: (0, MICRO),
        before: Reach::Constant(NULL_TIME),
        tolerance: None,
        check: None,
    };
    let mut bounds = Bounds::new(&null_parts, MICRO, allocator).unwrap();
    // SAFETY: time_col points to live base_times.
    unsafe { bounds.read(&[time_col], base_times.len(), &mut through, &mut after) }.unwrap();
    assert_eq!(&through[..], &[NULL_TIME; 4]);

    // Variable column reach with negative length (unit.length = -1), tolerance, and NULL count.
    let counts = [10i64, 5, NULL_TIME, 0];
    let count_col = dense(SqlType::LONG, &counts);
    let col_parts = AsofParts {
        nearest: Nearest::NotAfter,
        time: (0, MICRO),
        before: Reach::Column(1, Unit { length: -1, per: 1 }),
        tolerance: Some(10),
        check: None,
    };
    let mut bounds = Bounds::new(&col_parts, MICRO, allocator).unwrap();
    let cols = [time_col, count_col];
    // SAFETY: cols point to live arrays.
    unsafe { bounds.read(&cols, base_times.len(), &mut through, &mut after) }.unwrap();
    assert_eq!(&through[..], &[NULL_TIME, 105, NULL_TIME, i64::MIN + 1]);
    assert_eq!(&after[..], &[NULL_TIME, 94, NULL_TIME, NULL_TIME]);

    // End-to-end AsofDriver with negative constant and column `before`: NULL left timestamp
    // never matches right rows (even when right has rows near i64::MIN + 1).
    let rng = &mut StdRng::seed_from_u64(2);
    let mut case = AsofCase::new(&[], SAME_UNIT, Size { left: 3, right: 3, keys: 1 }, rng);
    case.has_check = false;
    let right_vals = [i64::MIN + 1, 50, i64::MAX];
    for (row, &ts) in case.right.relation.rows.iter_mut().zip(&right_vals) {
        row[0] = long(ts);
    }
    let right_spec = case.right.spec(allocator).unwrap();
    let way = Way { drivers: 1, has_threads: false, expected_rows: 0 };
    let right = case
        .right
        .collect(&right_spec, way, rng, allocator)
        .unwrap()
        .unwrap();

    for before in [
        Reach::Constant(-10),
        Reach::Column(1, Unit { length: -1, per: 1 }),
    ] {
        let parts = AsofParts {
            nearest: Nearest::Before,
            time: (0, MICRO),
            before,
            tolerance: None,
            check: None,
        };
        let mut driver = AsofDriver::new(&right_spec, &parts, allocator).unwrap();
        let left_ts = [NULL_TIME, 45, i64::MAX];
        let left_counts = [10i64, 10, 5];
        let left_descs = [dense(MICRO, &left_ts), dense(SqlType::LONG, &left_counts)];
        let mut outputs = Outputs::new(allocator);
        // SAFETY: left_descs and right are live for the call.
        unsafe { driver.join(&right, &left_descs, left_ts.len(), outputs.batch()) }.unwrap();
        let rows = outputs.take();
        assert_eq!(rows.len(), 3);
        // Row 0 (NULL_TIME): must NOT match any right row.
        assert_eq!(rows[0][rows[0].len() - 1], null_of(MICRO));
        // Row 1 (45 - (-10) = 55 > 50): matches right row at 50.
        assert_eq!(rows[1][rows[1].len() - 1], long(50));
        // Row 2 (i64::MAX - (-k) > i64::MAX in i128): LT matches right row at i64::MAX.
        assert_eq!(rows[2][rows[2].len() - 1], long(i64::MAX));
    }
    drop((through, after, bounds, right, right_spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn side_and_driver_renew_reuse_across_executions_without_leaks() {
    use crate::kernel::lists::{Excess, Renew};
    use crate::kernel::time::side::{Side, SideDriver};

    let rng = &mut StdRng::seed_from_u64(123);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    let case1 = AsofCase::new(
        &[SqlType::SYMBOL],
        SAME_UNIT,
        Size { left: 40, right: 60, keys: 5 },
        rng,
    );
    let mut case2 = case1.part(rng);
    case2.right.output = case1.right.output.clone();

    let spec = case1.right.spec(allocator).unwrap();
    let parts = AsofParts {
        nearest: case1.nearest,
        time: (case1.time() as u32, case1.left.types[case1.time()]),
        before: Reach::Constant(0),
        tolerance: case1.tolerance,
        check: case1.has_check.then_some(case1.time() as u32 + 1),
    };
    let mut side = Side::new(&spec, None, 60, 1, allocator).unwrap();
    let mut side_driver = SideDriver::new(&spec, None, 0, allocator).unwrap();
    let mut probe = AsofDriver::new(&spec, &parts, allocator).unwrap();
    let mut outputs = Outputs::new(allocator);

    for case in [&case1, &case2] {
        let rb = case.right.relation.batch(&case.right.relation.rows, rng);
        let lasting = vec![0u8; rb.descs.len()];
        // SAFETY: rb lives across push.
        unsafe {
            assert!(side_driver
                .right
                .push(
                    &side.right,
                    &rb.descs,
                    case.right.relation.rows.len(),
                    Tokens::From(0),
                    &lasting,
                )
                .unwrap());
        }
        rb.end();
        side.right.finish(&mut side_driver.right).unwrap();
        let syms = case.right.relation.symbols();
        // SAFETY: dictionaries live across next_round and probe.
        while let tasks @ 1.. = unsafe { side.next_round(&syms) }.unwrap() {
            for task in 0..tasks {
                side.merge(&mut side_driver, task).unwrap();
            }
        }
        let lb = case.left.batch(&case.left.rows, rng);
        // SAFETY: lb and side live across join.
        unsafe {
            probe
                .join(
                    &side.right,
                    &lb.descs,
                    case.left.rows.len(),
                    outputs.batch(),
                )
                .unwrap();
        }
        assert_eq!(outputs.take(), case.expected());
        outputs.end();
        lb.end();

        // Renew side, driver, and probe keeping memory (excess = 0) between executions.
        let mut excess = Excess::new(0);
        side.renew(60, 1, &mut excess).unwrap();
        side_driver.renew(&mut side, &mut excess);
        probe.renew(&mut excess);
    }

    // Final renew with max excess drops all retained buffers.
    let mut excess = Excess::new(usize::MAX);
    side.renew(0, 1, &mut excess).unwrap();
    side_driver.renew(&mut side, &mut excess);
    probe.renew(&mut excess);
    drop((outputs, probe, side_driver, side, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn rejects_positions_and_window_when_right_spec_lacks_all_times() {
    use crate::kernel::agg::create::Function;
    use crate::kernel::time::reach::Reach;
    use crate::kernel::time::right::{RightParts, RightSpec};
    use crate::kernel::time::side::{Side, SideDriver};
    use crate::kernel::time::window::frames::{FrameParts, Prevailing};
    use crate::kernel::time::window::{Source, WindowCall, WindowSpec};

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // ASOF-style RightSpec: non-empty `output`, empty `dense` -> `has_all_times() == false`.
    let asof_spec = Arc::try_new_in(
        RightSpec::new(
            RightParts {
                keys: &[],
                columns: 2,
                time: (0, MICRO),
                output: &[(1, SqlType::LONG)],
                dense: &[],
            },
            allocator,
        )
        .unwrap(),
        allocator.clone(),
    )
    .unwrap();
    assert!(!asof_spec.has_all_times());

    // Build a short-key right side and verify `Rows::positions()` returns Err instead of reading
    // uninitialized `arrays.times`.
    let side = Side::new(&asof_spec, None, 4, 1, allocator).unwrap();
    let mut drv = SideDriver::new(&asof_spec, None, 0, allocator).unwrap();
    let times = [10i64, 20];
    let vals = [1i64, 2];
    let cols = [
        crate::kernel::time::dense(MICRO, &times),
        crate::kernel::time::dense(SqlType::LONG, &vals),
    ];
    // SAFETY: cols point to live stack arrays.
    unsafe {
        assert!(drv
            .right
            .push(&side.right, &cols, 2, Tokens::From(0), &[0, 0])
            .unwrap());
    }
    side.right.finish(&mut drv.right).unwrap();
    while let tasks @ 1.. = unsafe { side.next_round(&[]) }.unwrap() {
        for task in 0..tasks {
            side.merge(&mut drv, task).unwrap();
        }
    }
    assert!(side.rows().unwrap().positions().is_err());

    // Passing `asof_spec` into `WindowSpec::new` or pairing it with a `WindowSpec` in
    // `Side::new` / `SideDriver::new` must be rejected cleanly.
    let frame_parts = FrameParts {
        time: (0, MICRO),
        before: Reach::Constant(10),
        after: Reach::Constant(10),
        prevailing: Prevailing::Nowhere,
    };
    let count_calls = [WindowCall {
        function: Function::Count,
        args: &[0],
        condition: None,
        result: SqlType::LONG,
        params: &[],
        position: 0,
    }];
    assert!(WindowSpec::new(
        Source::Collected(Arc::clone(&asof_spec)),
        frame_parts,
        None,
        None,
        &count_calls,
        allocator,
    )
    .is_err());

    // Valid window spec (output empty -> has_all_times() == true) combined with asof_spec must fail.
    let win_right = Arc::try_new_in(
        RightSpec::new(
            RightParts {
                keys: &[],
                columns: 2,
                time: (0, MICRO),
                output: &[],
                dense: &[(1, SqlType::LONG)],
            },
            allocator,
        )
        .unwrap(),
        allocator.clone(),
    )
    .unwrap();
    assert!(win_right.has_all_times());
    let win_spec = Arc::try_new_in(
        WindowSpec::new(
            Source::Collected(Arc::clone(&win_right)),
            frame_parts,
            None,
            None,
            &count_calls,
            allocator,
        )
        .unwrap(),
        allocator.clone(),
    )
    .unwrap();
    assert!(Side::new(&asof_spec, Some(&win_spec), 4, 1, allocator).is_err());
    assert!(SideDriver::new(&asof_spec, Some(&win_spec), 0, allocator).is_err());

    drop((drv, side, win_spec, win_right, asof_spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn checked_overflow_and_underflow_on_right_spec_and_tokens() {
    use crate::kernel::boundary::FAILED;
    use crate::kernel::held::{Held, Shared};
    use crate::kernel::time::ffi::joins::{
        qdb_time_create_right, qdb_time_create_right_driver, qdb_time_create_right_spec,
        qdb_time_destroy_right, qdb_time_destroy_right_driver, qdb_time_destroy_right_spec,
        qdb_time_push_right,
    };
    use crate::kernel::time::ffi::RightDesc;
    use crate::kernel::time::right::{RightParts, RightSpec};
    use crate::kernel::time::side::{Side, SideDriver};
    use std::ptr::null;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // H4: RightSpec::new must reject columns == u32::MAX (token/no_key overflow).
    assert!(RightSpec::new(
        RightParts {
            keys: &[],
            columns: u32::MAX,
            time: (0, MICRO),
            output: &[],
            dense: &[],
        },
        allocator,
    )
    .is_err());

    // H4: RightDriver::push must reject Tokens::From overflow and Tokens::Down underflow.
    let spec = Arc::try_new_in(
        RightSpec::new(
            RightParts {
                keys: &[],
                columns: 1,
                time: (0, MICRO),
                output: &[(0, MICRO)],
                dense: &[],
            },
            allocator,
        )
        .unwrap(),
        allocator.clone(),
    )
    .unwrap();
    let side = Side::new(&spec, None, 4, 1, allocator).unwrap();
    let mut drv = SideDriver::new(&spec, None, 0, allocator).unwrap();
    let times = [10i64, 20];
    let cols = [crate::kernel::time::dense(MICRO, &times)];
    unsafe {
        assert!(drv
            .right
            .push(&side.right, &cols, 2, Tokens::From(u64::MAX), &[0])
            .is_err());
        assert!(drv
            .right
            .push(&side.right, &cols, 2, Tokens::Down(0), &[0])
            .is_err());
        // Exact boundary where 1 row still fits succeeds.
        assert!(drv
            .right
            .push(&side.right, &cols, 1, Tokens::From(u64::MAX), &[0])
            .unwrap());
        assert!(drv
            .right
            .push(&side.right, &cols, 1, Tokens::Down(0), &[0])
            .unwrap());
    }
    drop((drv, side, spec));

    // H4: FFI tokens_at rejects negative first_token.
    let alloc_ptr = allocator as *const QdbAllocator;
    let desc = RightDesc {
        keys: null(),
        key_count: 0,
        output: null(),
        output_count: 0,
        dense: null(),
        dense_count: 0,
        time: crate::kernel::held::TypedColumn { column: 0, ty: MICRO.code() },
        columns: 1,
    };
    let spec_h = qdb_time_create_right_spec(&desc, alloc_ptr);
    assert_ne!(spec_h, FAILED);
    let spec_ptr = spec_h as *mut Shared<RightSpec>;
    let right_h = qdb_time_create_right(spec_ptr, null(), alloc_ptr, 4, 1);
    assert_ne!(right_h, FAILED);
    let right_ptr = right_h as *mut Held<Side>;
    let drv_h = qdb_time_create_right_driver(spec_ptr, null(), alloc_ptr, 0);
    assert_ne!(drv_h, FAILED);
    let drv_ptr = drv_h as *mut Held<SideDriver>;
    assert_eq!(
        qdb_time_push_right(
            right_ptr,
            drv_ptr,
            cols.as_ptr(),
            1,
            [0u8].as_ptr(),
            2,
            null(),
            -1
        ),
        FAILED
    );
    qdb_time_destroy_right_driver(drv_ptr);
    qdb_time_destroy_right(right_ptr);
    qdb_time_destroy_right_spec(spec_ptr);
    assert_eq!(tas.rss_mem_used(), 0);
}
