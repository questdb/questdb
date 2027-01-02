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

//! The table of the hash join: its shape, its large builds, and the keys whose hashes
//! are equal.

use super::hash::{HashCase, Way};
use super::*;
use crate::kernel::hash::hash_word;
use crate::kernel::join::{
    Build, BuildDriver, BuildReader, Deferred, Extension, JoinSpec, KeyColumn, ProbeDriver,
    ResidualReads, SpecParts,
};
use rand::SeedableRng;
use std::sync::Arc;

fn rng() -> StdRng {
    StdRng::seed_from_u64(crate::kernel::test_seed())
}

fn key(ty: SqlType) -> KeyColumn {
    KeyColumn { ty, build: 0, probe: 0, is_null_equal: true }
}

/// The join of two relations of a key and a LONG.
pub(super) fn join_of(kind: JoinKind, ty: SqlType, probe: Vec<Row>, build: Vec<Row>) -> HashCase {
    let mut rng = StdRng::seed_from_u64(1);
    let types = vec![ty, SqlType::LONG];
    let is_filter = matches!(kind, JoinKind::Semi | JoinKind::Anti);
    HashCase {
        kind,
        keys: vec![key(ty)],
        probe: Relation::new(types.clone(), probe, 1, &mut rng),
        build: Relation::new(types, build, 2, &mut rng),
        stored: vec![0, 1],
        output: if is_filter { vec![] } else { vec![0, 1] },
        deferred: None,
        numbers_near_keys: true,
        residual: None,
        extension: Extension::ByKeys,
        is_counting: false,
        has_extremes: false,
    }
}

/// UUIDs of which all have the same hash, NULL the first of them.
fn colliding_uuids(count: u64) -> Vec<Cell> {
    let null = i64::MIN as u64;
    let uuid = |n: u64| {
        let first = null ^ n;
        Some(
            [
                first.to_le_bytes(),
                colliding(null, null, first).to_le_bytes(),
            ]
            .concat(),
        )
    };
    (0..count).map(uuid).collect()
}

#[test]
fn keys_with_the_same_hash_stay_apart() {
    let mut rng = rng();
    let keys = colliding_uuids(12);
    assert_eq!(keys[0], null_of(SqlType::UUID));
    for kind in super::hash::KINDS {
        for (has_residual, is_counting, is_by_residual, first_build, build_end) in [
            (false, false, false, 3, 12),
            (true, false, false, 3, 12),
            (false, true, false, 3, 12),
            (true, false, true, 0, 12),
            // the table has one key, and no way to know that there are others
            (false, false, false, 0, 1),
            (true, false, true, 5, 6),
        ] {
            let is_pairs = matches!(kind, JoinKind::Pairs { .. });
            if (is_counting || is_by_residual) && !is_pairs {
                continue;
            }
            let mut rows = |count: usize, from: usize, to: usize| -> Vec<Row> {
                (0..count)
                    .map(|_| {
                        let key = keys[rng.random_range(from..to)].clone();
                        vec![key, long(rng.random_range(-50..50))]
                    })
                    .collect()
            };
            let (probe, build) = (rows(200, 0, 9), rows(120, first_build, build_end));
            let mut case = join_of(kind, SqlType::UUID, probe, build);
            if has_residual {
                let (probe, build) = (Some(1), Some(1));
                case.residual = Some(Residual::new(probe, build, 0));
            }
            if is_by_residual {
                case.extension = Extension::ByResidual(ResidualReads::Both);
            }
            let is_filter = matches!(kind, JoinKind::Semi | JoinKind::Anti);
            if is_counting || is_filter {
                case.output.clear();
            }
            case.is_counting = is_counting;
            for has_extremes in [false, is_filter && has_residual] {
                case.has_extremes = has_extremes;
                case.check(Way { drivers: 2, ..Way::SERIAL }, &mut rng);
            }
        }
    }
}

/// A time that no microsecond equals reads as NULL, which is a key of the build too. The table
/// has keys with the same hash, so that the driver compares the keys of the pairs.
#[test]
fn a_time_between_two_microseconds_equals_no_null() {
    let mut rng = rng();
    let uuids = colliding_uuids(4);
    for kind in super::hash::KINDS {
        for has_residual in [false, true] {
            let mut rows = |unit: i64, parts: i64| -> Vec<Row> {
                (0..200)
                    .map(|_| {
                        let time = match rng.random_range(0..3) {
                            0 => i64::MIN,
                            time => time * unit + rng.random_range(0..parts),
                        };
                        let uuid = uuids[rng.random_range(0..4)].clone();
                        vec![uuid, long(time), long(rng.random_range(-50..50))]
                    })
                    .collect()
            };
            let (probe, build) = (rows(1_000, 2), rows(1, 1));
            let types = |time| vec![SqlType::UUID, time, SqlType::LONG];
            let mut case = join_of(kind, SqlType::UUID, vec![], vec![]);
            case.probe = Relation::new(types(SqlType::TIMESTAMP_NANO), probe, 1, &mut rng);
            case.build = Relation::new(types(SqlType::TIMESTAMP_MICRO), build, 2, &mut rng);
            let time = KeyColumn {
                build: 1,
                probe: 1,
                ..key(SqlType::TIMESTAMP_MICRO)
            };
            case.keys.push(time);
            case.stored.push(2);
            if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
                case.output.clear();
            }
            case.residual = has_residual.then(|| Residual::new(Some(2), Some(2), 0));
            case.check(Way { drivers: 2, ..Way::SERIAL }, &mut rng);
        }
    }
}

/// Rows of a key and their number.
pub(super) fn numbered(ty: SqlType, keys: impl Iterator<Item = i64>) -> Vec<Row> {
    let key = |key: i64| match ty.tag() {
        tag::VARCHAR => Some(format!("the key {key}").into_bytes()),
        tag::INT => Some((key as i32).to_le_bytes().to_vec()),
        _ => long(key),
    };
    keys.enumerate()
        .map(|(at, value)| vec![key(value), long(at as i64)])
        .collect()
}

pub(super) const OUTER: JoinKind = JoinKind::Pairs { keeps_probe: true, keeps_build: true };

#[test]
fn a_large_build_is_split_among_threads() {
    let mut rng = rng();
    let rows = 90_000;
    for (ty, spread) in [
        (SqlType::INT, 1),
        // a sparse INT, a LONG and a text have no array of rows by key
        (SqlType::INT, 20_011),
        (SqlType::LONG, 1_000_003),
        (SqlType::VARCHAR, 1),
    ] {
        for kind in [OUTER, JoinKind::BuildAnti] {
            for expected_rows in [0, rows as u64, 100 * rows as u64] {
                let mut key = |_| rng.random_range(-30_000..30_000) * spread;
                let build = numbered(ty, (0..rows).map(&mut key));
                let probe = numbered(ty, (0..5_000).map(&mut key));
                let case = join_of(kind, ty, probe, build);
                // of many drivers, some have few rows
                let drivers = if expected_rows == 0 { 4 } else { 40 };
                let way = Way {
                    drivers,
                    has_threads: true,
                    expected_rows,
                    ..Way::SERIAL
                };
                case.check(way, &mut rng);
            }
        }
    }
}

#[test]
fn a_key_of_most_rows_is_split_among_threads() {
    let mut rng = rng();
    let rows = 400_000;
    for (ty, heavy, spread, is_counting) in [
        (SqlType::LONG, 42, 1_000_003, false),
        (SqlType::LONG, -7, 1_000_003, false),
        (SqlType::INT, 42, 20_011, false),
        (SqlType::INT, -7, 20_011, false),
        // an array of rows by key
        (SqlType::INT, 42, 1, false),
        (SqlType::VARCHAR, 42, 1, false),
        (SqlType::LONG, 42, 1_000_003, true),
        (SqlType::INT, 42, 1, true),
        (SqlType::VARCHAR, 42, 1, true),
    ] {
        let mut key = |_| match rng.random_range(0..10) {
            0..7 => heavy,
            _ => rng.random_range(0..100_000) * spread,
        };
        let mut build = numbered(ty, (0..rows).map(&mut key));
        // cells that fail, among the rows of any key
        for at in (0..build.len()).step_by(97).filter(|_| !is_counting) {
            build[at][1] = failed(at as i32);
        }
        // the heavy key once, others often
        let probe = (0..5_000).map(&mut key).filter(|&key| key != heavy);
        let probe = numbered(ty, probe.chain([heavy]));
        let mut case = join_of(OUTER, ty, probe, build);
        case.is_counting = is_counting;
        if is_counting {
            case.output.clear();
        }
        case.check(
            Way { drivers: 4, has_threads: true, ..Way::SERIAL },
            &mut rng,
        );
    }
}

/// Keys that have most of the rows of one partition: `42` and another one share a slot with
/// three that have few rows, and a third one lies elsewhere in the partition.
#[test]
fn heavy_keys_share_a_partition_and_a_slot() {
    let mut rng = rng();
    let rows = 450_000;
    // 2^19 slots, of which the first 7 bits are the partition
    let bits = |key: i64, count: u32| hash_word(key as u64) >> (64 - count);
    let in_slot = (43..).filter(|&key| bits(key, 19) == bits(42, 19));
    let in_slot: Vec<i64> = in_slot.take(4).collect();
    let is_near = |&key: &i64| bits(key, 7) == bits(42, 7) && bits(key, 19) != bits(42, 19);
    let near = (43..).find(is_near).unwrap();
    let others = [in_slot[0], in_slot[1], in_slot[3]];
    let heavy = [42, in_slot[2], near];
    let mut key = |_| match rng.random_range(0..100) {
        at @ 0..90 => heavy[at / 30],
        90 => others[rng.random_range(0..3)],
        _ => rng.random_range(0..1 << 40),
    };
    let build = numbered(SqlType::LONG, (0..rows).map(&mut key));
    let probe = (0..2_000).map(&mut key).filter(|key| !heavy.contains(key));
    let probe: Vec<i64> = probe.chain(heavy).chain(others).collect();
    let way = Way { drivers: 4, has_threads: true, ..Way::SERIAL };
    for (kind, is_counting) in [(OUTER, false), (OUTER, true), (JoinKind::Semi, false)] {
        let mut build = build.clone();
        let probe = numbered(SqlType::LONG, probe.iter().copied());
        for at in (0..build.len())
            .step_by(997)
            .filter(|_| kind == OUTER && !is_counting)
        {
            build[at][1] = failed(at as i32);
        }
        let mut case = join_of(kind, SqlType::LONG, probe, build);
        case.is_counting = is_counting;
        if is_counting || kind == JoinKind::Semi {
            case.output.clear();
        }
        case.check(way, &mut rng);
        let (rounds, kept) = case.build_alone(way, &mut rng);
        // the heavy partition is sifted beside the others that are laid out, then the thread
        // that plans lays it out, and it is filled, unless the rows were folded
        let is_folded = is_counting || kind == JoinKind::Semi;
        assert_eq!(rounds.len(), if is_folded { 1 } else { 2 }, "{rounds:?}");
        assert!(rounds[0] > 128, "{rounds:?}");
        assert_eq!(kept == rows as usize, !is_folded);
    }
}

#[test]
fn a_build_takes_the_rounds_that_its_rows_need() {
    let mut rng = rng();
    let mut rounds = |rows: i64, drivers| {
        let build = numbered(SqlType::LONG, (0..rows).map(|at| at * 1_000_003));
        let case = join_of(JoinKind::INNER, SqlType::LONG, vec![], build);
        case.check(Way { drivers, ..Way::SERIAL }, &mut rng);
        case.build_alone(Way { drivers, ..Way::SERIAL }, &mut rng).0
    };
    // the thread that plans does what is one task
    for (rows, drivers) in [(0, 3), (1, 3), (16_383, 3), (65_535, 1)] {
        assert_eq!(rounds(rows, drivers), [0; 0]);
    }
    // a driver of its own spread its rows before they were all, to 256 parts. A task takes several
    // of them, for 2,048 rows or more
    assert_eq!(rounds(70_000, 1), [32]);
    assert_eq!(rounds(200_000, 2), [64]);
    // these had too few to do so
    for (rows, drivers, parts) in [(16_384, 3, 8), (57_000, 14, 16), (70_000, 20, 32)] {
        let rounds = rounds(rows, drivers);
        assert!((2..=drivers).contains(&rounds[0]), "{rounds:?}");
        assert_eq!(rounds[1..], [parts]);
    }
}

/// Several drivers spread few rows by place, to lay them out at once. One lays them out as they
/// are, as that touches each row once, until there are too many for its caches.
#[test]
fn drivers_that_lay_out_rows_at_once_spread_them_by_place() {
    let mut rng = rng();
    let ways = [
        (3, 16_383, None),
        (3, 16_384, Some(8)),
        (3, 150_000, Some(64)),
        (1, 262_143, None),
        (1, 262_144, Some(128)),
    ];
    // as many keys as places, and one of 8 places
    for spread in [1, 8] {
        for (drivers, rows, parts) in ways {
            let build = numbered(SqlType::INT, (0..rows).map(|at| at * 7 % rows * spread));
            let probe = numbered(SqlType::INT, (0..500).map(|at| at * 541));
            let case = join_of(JoinKind::INNER, SqlType::INT, probe, build);
            let way = Way { drivers, ..Way::SERIAL };
            case.check(way, &mut rng);
            let (rounds, kept) = case.build_alone(way, &mut rng);
            assert_eq!(kept as i64, rows);
            match parts {
                None => assert_eq!(rounds, [0; 0]),
                Some(parts) => {
                    // more than half of the places that the bits of a partition can tell are there
                    let own = *rounds.last().unwrap();
                    assert!((parts / 2..=parts).contains(&own), "{rows}: {rounds:?}");
                    assert_eq!(rounds.len(), if drivers == 1 { 1 } else { 2 }, "{rounds:?}");
                }
            }
        }
    }
}

#[test]
fn threads_index_the_texts_of_many_symbols() {
    let mut rng = rng();
    let text = |n: i64| Some(utf16(&format!("symbol {n}")));
    let row = |n: i64| vec![text(n), long(n)];
    // more than the keys of one task
    let build: Vec<Row> = (0..150_000).map(|n| row(2 * n)).collect();
    let probe = (0..5_000).map(|_| row(rng.random_range(0..320_000)));
    let probe = probe.chain([vec![None, long(-1)]]).collect();
    let case = join_of(OUTER, SqlType::SYMBOL, probe, build);
    let way = Way { drivers: 3, has_threads: true, ..Way::SERIAL };
    case.check(way, &mut rng);
    let (rounds, _) = case.build_alone(way, &mut rng);
    // a task for 65,536 symbols, beside those that lay out the rows of 4,096 symbols each. The
    // dictionary has the symbols of the probing side too
    let indexed = 150_000usize.div_ceil(1 << 16);
    let laid = 150_000usize.div_ceil(1 << 12)..=155_001usize.div_ceil(1 << 12);
    assert!(rounds.len() == 2 && rounds[0] == 3, "{rounds:?}");
    assert!(laid.contains(&(rounds[1] - indexed)), "{rounds:?}");
}

/// SEMI, ANTI and mark joins ask no more of a row than its first pair that passes: what
/// fails behind it fails no query, and what fails before it does.
#[test]
fn a_pair_that_fails_behind_one_that_passes_fails_nothing() {
    let mut rng = rng();
    let build = |values: [Cell; 3]| -> Vec<Row> {
        let rows = values.into_iter().map(|value| vec![long(1), value]);
        rows.chain([vec![long(2), long(9)]]).collect()
    };
    let probe = vec![vec![long(1), long(5)], vec![long(2), long(5)]];
    for (kind, found) in [(JoinKind::Semi, probe.clone()), (JoinKind::Anti, vec![])] {
        for (values, is_failed) in [
            ([long(8), failed(3), failed(4)], false),
            ([long(4), long(8), failed(4)], false),
            ([long(4), failed(3), long(8)], true),
            ([failed(3), long(8), long(8)], true),
        ] {
            let mut case = join_of(kind, SqlType::LONG, probe.clone(), build(values));
            case.output.clear();
            case.residual = Some(Residual::new(Some(1), Some(1), 0));
            for has_state in [false, true] {
                let way = Way { has_state, ..Way::SERIAL };
                let tas = TestAllocatorState::new();
                let returned = case.run(way, &mut rng, &tas).unwrap();
                assert_eq!(returned.is_failed, is_failed, "{kind:?}");
                if !is_failed {
                    assert_eq!(returned.rows, found, "{kind:?}");
                }
            }
        }
    }
}

/// A LIMIT may end the query with the other pairs of the test in which one fails, and with the
/// rows that have no match. A row is not one of these because its only pair fails.
#[test]
fn the_pairs_beside_one_that_fails_come_out() {
    let mut rng = rng();
    let kinds = [(false, false), (true, false), (false, true), (true, true)];
    for (keeps_probe, keeps_build) in kinds {
        let kind = JoinKind::Pairs { keeps_probe, keeps_build };
        for (key_rows, fails_at) in [(2, 0), (2, 1), (300, 270), (5_000, 0), (5_000, 4_500)] {
            let value = |at: usize| if at == fails_at { failed(3) } else { long(8) };
            let build = (0..key_rows).map(|at| vec![long(1), value(at)]);
            let build = build.chain([vec![long(2), failed(4)]]).collect();
            let probe = [1, 1, 2, 3].map(|key| vec![long(key), long(5)]).to_vec();
            let mut case = join_of(kind, SqlType::LONG, probe, build);
            case.output = vec![0];
            case.residual = Some(Residual::new(Some(1), Some(1), 0));
            // the pairs of the rows with the keys 1, 1 and 2
            let pairs = 2 * key_rows + 1;
            let tested = (fails_at + 1).next_multiple_of(BATCH_ROWS).min(pairs);
            let failing = [fails_at, key_rows + fails_at, pairs - 1];
            let passing = tested - failing.iter().filter(|&&at| at < tested).count();
            let mut expected = vec![vec![long(1), long(5), long(1)]; passing];
            if keeps_probe && tested == pairs {
                expected.push(vec![long(3), long(5), null_of(SqlType::LONG)]);
            }
            for has_state in [false, true] {
                let way = Way { has_state, is_cut: false, ..Way::SERIAL };
                let tas = TestAllocatorState::new();
                let returned = case.run(way, &mut rng, &tas).unwrap();
                assert!(returned.is_failed, "{kind:?}");
                assert_eq!(
                    returned.rows, expected,
                    "{kind:?}, {fails_at} of {key_rows}"
                );
            }
        }
    }
}

#[test]
fn a_table_keeps_the_rows_of_a_key_that_can_decide() {
    let mut rng = rng();
    let (keys, rows) = (3_000, 60_000);
    for (ty, spread) in [
        (SqlType::INT, 1),
        (SqlType::LONG, 1_000_003),
        (SqlType::VARCHAR, 1),
    ] {
        // the values of a key differ, but for those of the key 0
        let build = numbered(ty, (0..rows).map(|at| at % keys * spread));
        let mut case = join_of(JoinKind::Semi, ty, vec![], build);
        for row in case.build.rows.iter_mut().step_by(keys as usize) {
            row[1] = long(7);
        }
        case.output.clear();
        let way = Way { drivers: 3, ..Way::SERIAL };
        // integers near each other need no row
        let kept = if ty == SqlType::INT { 0 } else { keys };
        assert_eq!(case.kept_rows(way, &mut rng), kept as usize);
        case.residual = Some(Residual::new(Some(1), Some(1), 0));
        assert_eq!(case.kept_rows(way, &mut rng), rows as usize);
        case.has_extremes = true;
        assert_eq!(case.kept_rows(way, &mut rng), 2 * keys as usize - 1);
        case.build.rows[keys as usize + 1][1] = null_of(SqlType::LONG);
        assert_eq!(case.kept_rows(way, &mut rng), 2 * keys as usize);
        // a value that failed has no order
        case.build.rows[5][1] = failed(3);
        assert_eq!(case.kept_rows(way, &mut rng), rows as usize);
    }
}

#[test]
fn a_key_of_most_rows_keeps_those_that_can_decide() {
    let mut rng = rng();
    for (ty, spread) in [
        (SqlType::LONG, 1_000_003),
        (SqlType::INT, 1),
        (SqlType::VARCHAR, 1),
    ] {
        for (kind, has_extremes) in [(JoinKind::Semi, true), (JoinKind::Anti, true)] {
            let mut key = |_| match rng.random_range(0..10) {
                0..7 => 42,
                _ => rng.random_range(0..100_000) * spread,
            };
            let build = numbered(ty, (0..400_000).map(&mut key));
            let probe = (0..5_000).map(&mut key).filter(|&key| key != 42);
            let mut probe = numbered(ty, probe.chain([42, 42]));
            // below the largest value of the heavy key, and at it
            let of_heavy = build
                .iter()
                .rfind(|row| row[0] == probe[probe.len() - 1][0]);
            let largest = as_long(&of_heavy.unwrap()[1]).unwrap();
            let count = probe.len();
            probe[count - 1][1] = long(largest);
            probe[count - 2][1] = long(largest - 1);
            let mut case = join_of(kind, ty, probe, build);
            case.output.clear();
            if has_extremes {
                case.residual = Some(Residual::new(Some(1), Some(1), 0));
            }
            case.has_extremes = has_extremes;
            let way = Way { drivers: 4, has_threads: true, ..Way::SERIAL };
            case.check(way, &mut rng);
        }
    }
}

#[test]
fn keys_with_the_hash_of_a_key_of_most_rows_stay_apart() {
    let mut rng = rng();
    let keys = colliding_uuids(4);
    for is_counting in [false, true] {
        let build = (0..300_000).map(|at| {
            let key = if rng.random_range(0..1_000) == 0 {
                1 + at as usize % 3
            } else {
                0
            };
            vec![keys[key].clone(), long(at)]
        });
        let build = build.collect();
        let probe = [1, 3, 0]
            .map(|key: usize| vec![keys[key].clone(), long(0)])
            .to_vec();
        let mut case = join_of(OUTER, SqlType::UUID, probe, build);
        case.is_counting = is_counting;
        if is_counting {
            case.output.clear();
        }
        case.check(
            Way { drivers: 4, has_threads: true, ..Way::SERIAL },
            &mut rng,
        );
    }
}

#[test]
fn both_sides_may_share_a_dictionary() {
    let mut rng = rng();
    let text = |n: i64| (n > 0).then(|| utf16(&format!("symbol {n}")));
    let mut rows = |count| -> Vec<Row> {
        let mut key = || rng.random_range(0..40);
        (0..count).map(|at| vec![text(key()), long(at)]).collect()
    };
    let (probe, build) = (rows(3_000), rows(100));
    let mut case = join_of(OUTER, SqlType::SYMBOL, probe, build);
    let shared = |id| Dictionary::new((1..40).filter_map(text).collect(), id);
    for (probe, build) in [(5, 5), (5, 6)] {
        case.probe.dictionaries[0] = Some(shared(probe));
        case.build.dictionaries[0] = Some(shared(build));
        case.check(Way::SERIAL, &mut StdRng::seed_from_u64(1));
    }
}

/// The keys of a table that needs no hash.
#[derive(Copy, Clone, Debug)]
enum Near {
    /// Every integer of a range once.
    Whole,
    /// One of so many integers, once, but for the last of a range.
    OneOf(i64),
    /// Any of the integers below a number.
    Below(i64),
    /// One of a hundred, but for a few far away.
    Few,
}

impl Near {
    fn keys(self, rows: i64, rng: &mut StdRng) -> Vec<i64> {
        let mut keys: Vec<i64> = match self {
            Near::Whole => (0..rows).collect(),
            Near::OneOf(of) => (0..rows).map(|at| at * of + at % of).collect(),
            Near::Below(end) => (0..rows).map(|_| rng.random_range(0..end)).collect(),
            Near::Few => (0..rows)
                .map(|at| if at % 1_000 == 7 { at } else { 100 })
                .collect(),
        };
        for at in (1..keys.len()).rev() {
            keys.swap(at, rng.random_range(0..=at));
        }
        keys
    }
}

/// Keys that are integers near each other have a table in their order, or none when they alone
/// serve the join.
#[test]
fn integers_near_each_other_need_no_hash() {
    let mut rng = rng();
    let kinds = super::hash::KINDS.into_iter().flat_map(|kind| {
        let is_pairs = matches!(kind, JoinKind::Pairs { .. });
        [(kind, false), (kind, true)]
            .into_iter()
            .take(1 + is_pairs as usize)
    });
    for (kind, is_counting) in kinds {
        for (rows, near) in [
            (0, Near::Whole),
            (1, Near::Whole),
            (300, Near::Whole),
            (300, Near::OneOf(1_000)),
            (300, Near::Below(200)),
            (20_000, Near::Below(300_000)),
            (70_000, Near::Whole),
            (70_000, Near::OneOf(3)),
            (70_000, Near::OneOf(40)),
            (70_000, Near::Below(50)),
            (70_000, Near::Below(100_000)),
            (70_000, Near::Below(1_000_000)),
            (300_000, Near::Below(400_000)),
            (300_000, Near::OneOf(3)),
            (300_000, Near::Few),
        ] {
            // a run picks some of the slow cases
            if rows > 1_000 && rng.random_range(0..8) > 0 {
                continue;
            }
            let ty = if rng.random() {
                SqlType::INT
            } else {
                SqlType::LONG
            };
            let first = rng.random_range(-1_000_000..1_000_000);
            let keys = near.keys(rows, &mut rng);
            let last = keys.iter().max().map_or(10, |last| last + 10);
            let mut build = numbered(ty, keys.iter().map(|key| first + key));
            let mut distinct = keys;
            distinct.sort_unstable();
            distinct.dedup();
            // fewer where each has many pairs
            let probes = match rows as usize > 10 * distinct.len() {
                true => 60,
                false => 3_000,
            };
            let probe = (0..probes).map(|_| match rng.random_range(0..10) {
                0..6 if rows > 0 => first + distinct[rng.random_range(0..distinct.len())],
                0..9 => first + rng.random_range(-10..last),
                _ => rng.random_range(-2_000_000_000..2_000_000_000),
            });
            let mut probe = numbered(ty, probe);
            let has_nulls: [bool; 2] = [rng.random(), rng.random()];
            for (rows, _) in [&mut probe, &mut build]
                .into_iter()
                .zip(has_nulls)
                .filter(|own| own.1)
            {
                for row in rows.iter_mut().skip(3).step_by(501) {
                    row[0] = null_of(ty);
                }
            }
            let reads_rows = kind.marks_build() || rng.random();
            let is_filter = matches!(kind, JoinKind::Semi | JoinKind::Anti);
            let mut case = join_of(kind, ty, probe, build);
            case.keys[0].is_null_equal = rng.random();
            case.is_counting = is_counting;
            if is_filter || is_counting || !reads_rows {
                case.output.clear();
                case.stored.clear();
            }
            let way = Way {
                drivers: rng.random_range(1..5),
                has_threads: true,
                ..Way::SERIAL
            };
            case.check(way, &mut rng);

            let (_, kept) = case.build_alone(way, &mut rng);
            let is_unique = matches!(near, Near::Whole | Near::OneOf(_));
            // but for the rows with a NULL
            let has_repeats = !is_unique || (has_nulls[1] && rows > 600);
            let has_rows = if matches!(near, Near::OneOf(1_000)) {
                // more bits than a small index and a hash table with its rows have
                true
            } else if is_filter {
                false
            } else {
                !case.output.is_empty() || kind.marks_build() || has_repeats
            };
            if !has_repeats || is_filter {
                assert_eq!(
                    kept > 0,
                    has_rows && rows > 0,
                    "{kind:?} {is_counting} {rows} {near:?}"
                );
            }
        }
    }
}

/// Few rows find their keys by rank as long as the bits of all places take 80 bytes for each row,
/// 8 KB for the fewest and 64 KB at most, and need the hash beyond. So a build of 5 rows among
/// 200,000 places makes no bits for them, and one of 750 does.
#[test]
fn a_few_keys_far_apart_need_no_hash() {
    let mut rng = rng();
    for (rows, bytes) in [
        (2, 8 << 10),
        (5, 8 << 10),
        (102, 8 << 10),
        (200, 16_000),
        (750, 60_000),
        (819, 65_520),
        (820, 64 << 10),
        (1_500, 64 << 10),
    ] {
        // 16 bytes for 64 places, of which NULL and the words of no key have one each
        let places = bytes / 16 * 64 - 2;
        for (last, has_ranks) in [(places - 1, true), (places, false)] {
            let keys = (0..rows).map(|at| last * at / (rows - 1));
            let build = numbered(SqlType::LONG, keys);
            let probe = numbered(SqlType::LONG, (0..3_000).map(|at| at * 100 % (last + 1)));
            let case = join_of(JoinKind::INNER, SqlType::LONG, probe, build);
            let (_, is_near, _) = case.row_numbers(Way::SERIAL, &mut rng);
            assert_eq!(is_near, has_ranks, "{rows} {last}");
            case.check(Way::SERIAL, &mut rng);
        }
    }
}

/// A search that met few keys tests the bits of the next rows before it ranks them, and one that
/// met many does both at once: both find the same, whichever share of the rows has a key.
#[test]
fn rows_with_and_without_a_key_may_come_in_any_order() {
    let mut rng = rng();
    // of a table in the caches, and of one that is larger
    for (rows, spread) in [(5_000, 9), (120_000, 20)] {
        for per_key in [1, 2] {
            let keys = rows / per_key;
            let build: Vec<_> = (0..rows).map(|at| (at * 7 % keys) * spread).collect();
            let mut probe = vec![];
            for share in [0, 128, 128, 5, 0, 64, 1, 127, 3, 63, 65, 0] {
                let first = rng.random_range(0..keys - 128);
                probe.extend((0..128).map(|at| {
                    let key = (first + at) * spread;
                    key + (at * 37 % 128 >= share) as i64
                }));
            }
            for kind in super::hash::KINDS {
                let build = numbered(SqlType::LONG, build.iter().copied());
                let mut probe = numbered(SqlType::LONG, probe.iter().copied());
                probe[700][0] = null_of(SqlType::LONG);
                let mut case = join_of(kind, SqlType::LONG, probe, build);
                // a join that keeps the rows of either side reads them, too
                case.residual = matches!(kind, JoinKind::Semi | JoinKind::Anti)
                    .then(|| Residual::new(None, Some(1), 0));
                let way = Way { is_cut: false, ..Way::SERIAL };
                let (_, is_near, is_unique) = case.row_numbers(way, &mut rng);
                assert!(is_near, "{rows} {per_key} {kind:?}");
                assert_eq!(is_unique, per_key == 1);
                case.check(way, &mut rng);
            }
        }
    }
}

/// A time that no microsecond equals has the word of NULL, so it meets the key of NULL in a
/// table of keys alone, whose rows no one may read.
#[test]
fn a_time_that_equals_no_microsecond_is_not_counted() {
    let mut rng = rng();
    for kind in super::hash::KINDS {
        for has_null in [false, true] {
            let (micro, nano) = (SqlType::TIMESTAMP_MICRO, SqlType::TIMESTAMP_NANO);
            let mut build = numbered(micro, -10..10);
            let mut probe = numbered(
                nano,
                [-10_000, -9_999, 1, 0, 9_000, 9_500, 10_000].into_iter(),
            );
            probe.push(vec![null_of(nano), long(7)]);
            if has_null {
                build.push(vec![null_of(micro), long(20)]);
            }
            let mut case = join_of(kind, micro, probe, build);
            case.probe.types[0] = nano;
            case.is_counting = matches!(kind, JoinKind::Pairs { .. });
            case.output.clear();
            case.stored.clear();
            case.check(Way::SERIAL, &mut rng);
            if !kind.marks_build() {
                assert_eq!(case.build_alone(Way::SERIAL, &mut rng).1, 0);
            }
        }
    }
}

/// The number of a build row tells its values when each key has one row, which the drivers may
/// have spread over partitions, and when the NULL row is not taken for one of them.
#[test]
fn a_build_row_has_a_number_when_it_has_values_of_its_own() {
    let mut rng = rng();
    let pairs = |keeps_probe, keeps_build| JoinKind::Pairs { keeps_probe, keeps_build };
    for (keeps_probe, keeps_build) in [(false, false), (false, true), (true, false), (true, true)] {
        for (ty, spread) in [
            (SqlType::INT, 1),
            (SqlType::INT, 50),
            (SqlType::LONG, 1_000_003),
            (SqlType::VARCHAR, 1),
        ] {
            for rows in [0, 1, 300, 70_000] {
                let has_null = rows > 0 && rng.random();
                let has_repeat = rows > 1 && rng.random_range(0..4) == 0;
                let mut build = numbered(ty, (0..rows).map(|at| (at * 11 % rows.max(1)) * spread));
                let keys =
                    (0..2_000).map(|_| rng.random_range(-10..rows + rows / 10 + 10) * spread);
                let mut probe = numbered(ty, keys);
                probe[17][0] = null_of(ty);
                if has_null {
                    build[rows as usize / 2][0] = null_of(ty);
                }
                if has_repeat {
                    build[0][0] = build[rows as usize - 1][0].clone();
                }
                let mut case = join_of(pairs(keeps_probe, keeps_build), ty, probe, build);
                case.output = vec![1, 0, 1];
                case.deferred = Some(rng.random_range(0..=3));
                let way = Way {
                    drivers: rng.random_range(1..5),
                    has_threads: true,
                    ..Way::SERIAL
                };
                case.numbers_near_keys = rng.random();
                let (numbers, is_near, is_unique) = case.row_numbers(way, &mut rng);
                assert_eq!(is_unique, !has_repeat, "{ty:?} {spread} {rows}");
                if rows > 1 {
                    assert!(
                        is_near || spread > 1 || ty == SqlType::VARCHAR,
                        "{ty:?} {rows}"
                    );
                    assert!(
                        !is_near || spread < 1_000 && ty != SqlType::VARCHAR,
                        "{ty:?} {rows}"
                    );
                }
                let is_own = !has_repeat
                    && !(keeps_probe && has_null)
                    && (case.numbers_near_keys || !is_near);
                assert_eq!(numbers.is_some(), is_own, "{ty:?} {spread} {rows}");
                assert!(numbers.is_none_or(|count| count as i64 > rows));
                case.check(way, &mut rng);
            }
        }
    }
}

/// Keys that lie near each other tell a reader of the key alone as much as the numbers of the
/// rows, so the table keeps no row for these.
#[test]
fn numbers_that_nobody_needs_keep_no_rows() {
    let mut rng = rng();
    for keeps_probe in [false, true] {
        let kind = JoinKind::Pairs { keeps_probe, keeps_build: false };
        for (spread, numbers_near_keys) in
            [(1, false), (1, true), (1_000_003, false), (1_000_003, true)]
        {
            for rows in [300, 70_000] {
                let build = numbered(SqlType::LONG, (0..rows).map(|at| at * 11 % rows * spread));
                let keys = (0..2_000).map(|_| rng.random_range(-10..rows + 10) * spread);
                let mut case = join_of(kind, SqlType::LONG, numbered(SqlType::LONG, keys), build);
                (case.output, case.deferred) = (vec![], Some(0));
                case.numbers_near_keys = numbers_near_keys;
                let way = Way { drivers: 3, has_threads: true, ..Way::SERIAL };
                let has_rows = spread > 1 || numbers_near_keys;
                let (_, kept) = case.build_alone(way, &mut rng);
                assert_eq!(kept > 0, has_rows, "{spread} {numbers_near_keys} {rows}");
                let (numbers, ..) = case.row_numbers(way, &mut rng);
                assert_eq!(
                    numbers.is_some(),
                    has_rows,
                    "{spread} {numbers_near_keys} {rows}"
                );
                case.check(way, &mut rng);
            }
        }
    }
}

/// Many keys of four rows, of which the build keeps the two that can decide, so there are gaps
/// between those of the partitions.
#[test]
fn a_table_that_folds_finds_the_keys_of_every_partition() {
    let mut rng = rng();
    for (keys, spread) in [(163_840, 1), (163_840, 8), (81_920, 1_000_003)] {
        let build = numbered(SqlType::LONG, (0..4 * keys).map(|at| at % keys * spread));
        let probe = numbered(SqlType::LONG, (-1..=keys).map(|at| at * spread));
        let mut case = join_of(JoinKind::Semi, SqlType::LONG, probe, build);
        case.output.clear();
        case.residual = Some(Residual::new(Some(1), Some(1), 0));
        case.has_extremes = true;
        let way = Way { drivers: 2, ..Way::SERIAL };
        case.check(way, &mut rng);
        let (rounds, kept) = case.build_alone(way, &mut rng);
        let tasks = rounds.last().copied().unwrap_or(0);
        assert!(tasks > 100, "{rounds:?}");
        assert_eq!(kept, 2 * keys as usize);
    }
}

#[test]
fn rows_without_a_match_fill_the_batch_of_the_pairs() {
    let mut rng = rng();
    let probe = numbered(SqlType::LONG, 0..BATCH_ROWS as i64);
    // the first 600 rows match twice, by a number above theirs
    let build = (0..1_200)
        .map(|at| vec![long(at % 600), long(5_000)])
        .collect();
    let mut case = join_of(OUTER, SqlType::LONG, probe, build);
    case.residual = Some(Residual::new(Some(1), Some(1), 0));
    for has_state in [false, true] {
        case.check(Way { has_state, ..Way::SERIAL }, &mut rng);
    }
}

#[test]
fn build_rows_that_no_probe_met_come_in_batches() {
    let mut rng = rng();
    let build = numbered(SqlType::LONG, 0..10_000);
    let case = join_of(OUTER, SqlType::LONG, vec![], build);
    case.check(Way::SERIAL, &mut rng);
}

fn deferred(columns: &[u32]) -> Deferred<'_> {
    Deferred { columns, numbers_near_keys: false }
}

fn parts(kind: JoinKind) -> SpecParts<'static> {
    const KEYS: [KeyColumn; 1] = [KeyColumn {
        ty: SqlType::LONG,
        build: 0,
        probe: 0,
        is_null_equal: true,
    }];
    SpecParts {
        kind,
        keys: &KEYS,
        stored: &[(1, SqlType::LONG)],
        output: &[0],
        residual: None,
        extension: Extension::ByKeys,
        is_counting: false,
        extremes: None,
        deferred: None,
    }
}

#[test]
fn a_specification_that_makes_no_join_is_an_error() {
    let tas = TestAllocatorState::new();
    let by_residual = Extension::ByResidual(ResidualReads::Both);
    let unequal = [KeyColumn { is_null_equal: false, ..key(SqlType::LONG) }];
    let good = parts(JoinKind::INNER);
    for (parts, message) in [
        (SpecParts { keys: &[], ..good }, "a key without a column"),
        (
            SpecParts { is_counting: true, ..good },
            "a join that counts its rows reads none",
        ),
        (
            SpecParts {
                is_counting: true,
                output: &[],
                ..parts(JoinKind::Semi)
            },
            "a join that counts its rows returns pairs",
        ),
        (
            SpecParts { extension: by_residual, ..good },
            "a join without a residual extends its rows by keys",
        ),
        (
            SpecParts {
                extension: by_residual,
                residual: Some(&[]),
                keys: &unequal,
                ..good
            },
            "a join that extends its rows by the residual pairs NULL keys",
        ),
        (
            SpecParts { deferred: Some(deferred(&[1])), ..good },
            "a join stores no build column 1",
        ),
        (
            SpecParts {
                deferred: Some(deferred(&[0])),
                ..parts(JoinKind::Semi)
            },
            "a join whose output has build rows by number returns pairs",
        ),
        (
            SpecParts { output: &[1], ..good },
            "a join stores no build column 1",
        ),
        (
            SpecParts {
                extremes: Some(1),
                residual: Some(&[]),
                ..parts(JoinKind::Semi)
            },
            "a join stores no build column 1",
        ),
        (
            SpecParts { extremes: Some(0), ..parts(JoinKind::Semi) },
            "a join by the extremes of a column tests pairs and returns none",
        ),
        (
            SpecParts { extremes: Some(0), residual: Some(&[]), ..good },
            "a join by the extremes of a column tests pairs and returns none",
        ),
        (
            parts(JoinKind::Semi),
            "a join that filters its rows returns no build columns",
        ),
    ] {
        let Err(error) = JoinSpec::new(parts, &tas.allocator()) else {
            panic!("no error: {message}");
        };
        assert_eq!(error.message(), message);
    }
}

#[test]
fn calls_out_of_order_are_errors() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let spec = JoinSpec::new(parts(JoinKind::INNER), allocator).unwrap();
    let spec = Arc::new_in(spec, allocator.clone());
    fn message<T>(result: KernelResult<T>) -> String {
        result.map(|_| ()).unwrap_err().message().to_string()
    }
    let new_build = |bits| Build::new(Arc::clone(&spec), 0, bits, allocator);
    assert_eq!(message(new_build(17)), "an input in 2^17 parts");
    let by_residual = SpecParts {
        extension: Extension::ByResidual(ResidualReads::Both),
        residual: Some(&[]),
        ..parts(JoinKind::INNER)
    };
    let by_residual = JoinSpec::new(by_residual, allocator).unwrap();
    assert_eq!(
        message(Build::new(
            Arc::new_in(by_residual, allocator.clone()),
            0,
            1,
            allocator
        )),
        "a partitioned join extends rows by its keys alone"
    );
    assert_eq!(
        message(BuildReader::new(Arc::clone(&spec), allocator)),
        "a join that marks no build rows"
    );

    let build = new_build(0).unwrap();
    let mut driver = BuildDriver::new(Arc::clone(&spec), allocator).unwrap();
    let mut probe = ProbeDriver::new(Arc::clone(&spec), allocator).unwrap();
    let mut rng = rng();
    let types = vec![SqlType::LONG, SqlType::LONG];
    let rows = numbered(SqlType::LONG, 0..100);
    let relation = Relation::new(types.clone(), rows, 1, &mut rng);
    let batch = relation.batch(&relation.rows, &mut rng);
    let columns = &batch.descs[..];
    // a build of so many keys that are far from each other has a task for each partition
    let others = numbered(SqlType::LONG, (100..70_000).map(|at| at * 1_000_003));
    let others = Relation::new(types, others, 1, &mut rng);
    let others = others.batch(&others.rows, &mut rng);
    // SAFETY: the batches are there to the end of the test, in this block.
    unsafe {
        assert_eq!(
            message(probe.begin(&build, columns, 100)),
            "a result that is read before it is ready"
        );
        assert_eq!(message(build.merge(&mut driver, 0)), "a task of no round");
        assert_eq!(
            message(driver.push(build.partitioning(), &columns[..1], 100, &[0, 0])),
            "a batch lacks a column of the join"
        );
        assert_eq!(
            message(driver.push(build.partitioning(), columns, 100, &[0, 0])),
            "a driver of a build goes on after it failed"
        );
        let mut driver = BuildDriver::new(Arc::clone(&spec), allocator).unwrap();
        for (columns, rows) in [(columns, 100), (&others.descs[..], 69_900)] {
            let partitioning = build.partitioning();
            assert!(driver.push(partitioning, columns, rows, &[0, 0]).unwrap());
        }
        assert_eq!(driver.rows(), 70_000);
        build.finish(&mut driver).unwrap();
        let tasks = build.next_round(&[0, 0], 1).unwrap();
        // of 2,048 rows or more
        assert_eq!(tasks, 32);
        // one without rows has nothing to add
        build.finish(&mut driver).unwrap();
        let pushed = driver.push(build.partitioning(), columns, 100, &[0, 0]);
        assert!(pushed.unwrap());
        assert_eq!(
            message(build.finish(&mut driver)),
            "a driver ends after the first round"
        );
        build.merge(&mut driver, 0).unwrap();
        for task in [0, tasks] {
            let error = message(build.merge(&mut driver, task));
            assert!(error.starts_with("no task"), "{error}");
        }
        for task in 1..tasks {
            build.merge(&mut driver, task).unwrap();
        }
        assert_eq!(build.next_round(&[0, 0], 1).unwrap(), 0);
        assert_eq!(build.next_round(&[0, 0], 1).unwrap(), 0);
        assert_eq!(
            (build.rows().unwrap(), build.is_done_early().unwrap()),
            (70_000, false)
        );

        let mut output = RowBatch::new(allocator);
        let progress = probe.next(&build, None, usize::MAX, &mut output).unwrap();
        assert_eq!((progress, output.rows()), (Progress::NeedsInput, 0));
        assert_eq!(
            message(probe.begin(&build, columns, BATCH_ROWS + 1)),
            "a probe with a batch of 2049 rows"
        );
        probe.begin(&build, columns, 100).unwrap();
        let other = new_build(0).unwrap();
        // a table without rows has nothing to merge
        assert_eq!(other.next_round(&[0, 0], 1).unwrap(), 0);
        assert!(other.is_done_early().unwrap());
        assert_eq!(
            message(probe.next(&other, None, usize::MAX, &mut output)),
            "a probe that changes its table"
        );
        assert_eq!(
            message(probe.resolve(&build, &[], &[])),
            "a test of other pairs"
        );
        let progress = probe.next(&build, None, usize::MAX, &mut output).unwrap();
        assert_eq!((progress, output.rows()), (Progress::NeedsInput, 100));
        assert!(output.failure().is_none());
    }
}

/// A build side without rows ends a join that returns only rows with a match.
#[test]
fn an_empty_table_ends_the_joins_that_need_a_match() {
    for (kind, ends) in super::hash::KINDS
        .into_iter()
        .zip([true, false, true, false, true, false, true, true])
    {
        assert_eq!(kind.ends_without_build(), ends, "{kind:?}");
    }
}

#[test]
fn a_dictionary_with_a_text_twice_is_no_key() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let keys = [key(SqlType::SYMBOL)];
    let spec = SpecParts {
        keys: &keys,
        stored: &[],
        output: &[],
        ..parts(JoinKind::INNER)
    };
    let spec = Arc::new_in(JoinSpec::new(spec, allocator).unwrap(), allocator.clone());
    let mut dictionary = Dictionary::new(vec![utf16("a"), utf16("b")], 1);
    dictionary.desc.flags = 0;
    let build = Build::new(spec, 0, 0, allocator).unwrap();
    // SAFETY: the dictionary is there.
    let planned = unsafe { build.next_round(&[dictionary.address()], 1) };
    let error = planned.unwrap_err();
    assert_eq!(
        error.message(),
        "a SYMBOL key whose dictionary holds a text twice"
    );
}

/// Multi-partition `Ordered` + `Fold` join where Partition 0 has a duplicated
/// key and an absent trailing key: `fold_ordered` must mark `needs_entries` when `to < self.end`
/// so `Ordered::end` never drops `entries` and switches to `AtPlace` (S6-C2).
#[test]
fn ordered_fold_retains_entries_when_partition_has_duplicate_and_absent_trailing_key() {
    let mut rng = rng();
    // 20_000 rows of 2 drivers force multi-partition `Ordered` with `Numbers::Places`
    // (`places.keys <= rows`).
    let total = 20_000i64;
    // Try several partition-boundary gaps (`total / 256`, `total / 128`, `total / 64`, etc.)
    // plus every power-of-two boundary near partition 0's end by omitting one key at the end of
    // partition 0 and duplicating its predecessor so partition 0 has exact input row count = part size.
    for absent in [77i64, 78, 79, 155, 156, 311, 312, 624, 625] {
        let build_keys = (0..total).map(|k| if k == absent { absent - 1 } else { k });
        let build = numbered(SqlType::INT, build_keys);
        // Probe the absent key, its duplicated neighbor, and the very last key (total - 1)
        let probe = numbered(
            SqlType::INT,
            [0, absent - 1, absent, absent + 1, total - 2, total - 1].into_iter(),
        );
        for kind in [JoinKind::Semi, JoinKind::Anti] {
            let mut case = join_of(kind, SqlType::INT, probe.clone(), build.clone());
            case.output.clear();
            case.check(
                Way { drivers: 2, has_threads: true, ..Way::SERIAL },
                &mut rng,
            );
        }
    }
}

/// Pre-sorted `Ordered` join builds skip `Step::Spread` across multi-driver, duplicate, heavy-key,
/// negative, NULL, failed-cell, and multi-type cases (`join.md` F2), matching unsorted builds.
#[test]
fn wave4a_presorted_ordered_join_skips_spread_and_matches_unsorted() {
    let mut rng = rng();

    // 1. Verify pre-sorted Ordered build skips Spread (`rounds.len() == 1`) while unsorted keeps it (`2`).
    for ty in [
        SqlType::INT,
        SqlType::LONG,
        SqlType::TIMESTAMP_MICRO,
        SqlType::DATE,
    ] {
        let rows = 60_000i64;
        // Include negative keys and duplicates straddling driver/chunk/partition boundaries.
        let sorted_keys: Vec<i64> = (0..rows).map(|i| (i / 2) - 10_000).collect();
        let probe_keys: Vec<i64> = (-10_005..20_005).step_by(37).collect();
        let build = numbered(ty, sorted_keys.iter().copied());
        let probe = numbered(ty, probe_keys.iter().copied());
        let case = join_of(OUTER, ty, probe, build);
        let way = Way {
            drivers: 4,
            has_threads: true,
            is_renewed: true,
            ..Way::SERIAL
        };
        case.check(way, &mut rng);
        let (rounds, kept) = case.build_alone(way, &mut rng);
        assert_eq!(kept, rows as usize, "ty={ty}");
        assert_eq!(
            rounds.len(),
            1,
            "expected Spread skipped for sorted {ty}, got {rounds:?}"
        );
        assert!(
            rounds[0] >= 4,
            "expected multi-partition Lay for {ty}, got {rounds:?}"
        );
    }

    // 2. Heavy keys in a pre-sorted Ordered build: triggers `Sift` -> `LayHeavy` -> `Fill` with
    //    `HeavyRows::Borrowed` (zero Spread round), plus failed payload cells!
    {
        let mut keys = Vec::with_capacity(320_000);
        for k in 0..10_000i64 {
            keys.push(k);
        }
        // Heavy key 10_000 repeated 300_000 times (> HEAVY_ROWS = 262_144 and > 2 * average)
        keys.resize(310_000, 10_000i64);
        for k in 10_001..20_001i64 {
            keys.push(k);
        }
        let mut build = numbered(SqlType::INT, keys.iter().copied());
        for at in (0..build.len()).step_by(20_003) {
            build[at][1] = failed(at as i32);
        }
        let probe = numbered(
            SqlType::INT,
            [0, 9_999, 10_000, 10_001, 20_000, 99_999].into_iter(),
        );
        for (kind, is_counting) in [
            (JoinKind::INNER, false),
            (OUTER, true),
            (JoinKind::Semi, false),
        ] {
            let mut case = join_of(kind, SqlType::INT, probe.clone(), build.clone());
            case.is_counting = is_counting;
            if is_counting || kind == JoinKind::Semi {
                case.output.clear();
            }
            let way = Way { drivers: 4, has_threads: true, ..Way::SERIAL };
            case.check(way, &mut rng);
            let (rounds, kept) = case.build_alone(way, &mut rng);
            let is_folded = is_counting || kind == JoinKind::Semi;
            // Sift+Lay in round 0, Fill in round 1 when not folded (no Spread round!)
            assert_eq!(
                rounds.len(),
                if is_folded { 1 } else { 2 },
                "heavy {kind:?}: {rounds:?}"
            );
            if !is_folded {
                assert_eq!(kept, keys.len());
            }
        }
    }

    // 3. NULL keys: trailing NULLs take sorted fast path; leading NULLs fall back to Spread cleanly.
    for is_leading_null in [false, true] {
        let mut build: Vec<Row> = Vec::with_capacity(40_100);
        if is_leading_null {
            for i in 0..100 {
                build.push(vec![null_of(SqlType::INT), long(i)]);
            }
        }
        for i in 0..40_000i64 {
            build.push(vec![Some((i as i32).to_le_bytes().to_vec()), long(i)]);
        }
        if !is_leading_null {
            for i in 0..100 {
                build.push(vec![null_of(SqlType::INT), long(40_000 + i)]);
            }
        }
        let mut probe: Vec<Row> = (0..400)
            .map(|i| vec![Some(((i * 100) as i32).to_le_bytes().to_vec()), long(i)])
            .collect();
        probe.push(vec![null_of(SqlType::INT), long(-1)]);
        let mut case = join_of(OUTER, SqlType::INT, probe, build);
        case.keys[0].is_null_equal = true;
        let way = Way { drivers: 4, has_threads: true, ..Way::SERIAL };
        case.check(way, &mut rng);
        let (rounds, _) = case.build_alone(way, &mut rng);
        if is_leading_null {
            assert_eq!(
                rounds.len(),
                2,
                "leading NULL must fall back to Spread: {rounds:?}"
            );
        } else {
            assert_eq!(
                rounds.len(),
                1,
                "trailing NULL should skip Spread: {rounds:?}"
            );
        }
    }

    // 4. Single-row, 1-key, and empty builds on pre-sorted Ordered path.
    for keys in [vec![], vec![42i64], vec![7i64; 20_000]] {
        let build = numbered(SqlType::INT, keys.into_iter());
        let probe = numbered(SqlType::INT, [0, 7, 42, 100].into_iter());
        let case = join_of(OUTER, SqlType::INT, probe, build);
        case.check(
            Way { drivers: 4, has_threads: true, ..Way::SERIAL },
            &mut rng,
        );
    }
}

/// Verifies F4 count-packed `Ordered` `walk` / `deepen` / `mark_keys` across:
/// - BOTH `Numbers::Places` (dense keys with gaps & trailing key) and `Numbers::Ranks`
///   (sparse multi-partition keys with empty partitions & repeated keys),
/// - ALL join kinds (`INNER`, `LEFT`, `RIGHT`, `FULL`, `SEMI`, `ANTI`),
/// - 1..=10 matches per key, single-match keys, NULL keys, non-matching probes, empty builds,
/// - and `> 65_535` heavy key saturation fallback (`head_count == 0` -> `following`).
#[test]
fn ordered_packed_counts_cover_all_join_kinds_partitions_and_heavy_saturation() {
    let mut rng = rng();

    // 1. Dense (`Numbers::Places`) with 1..=10 matches per key, gaps, NULLs, and non-matching probes.
    let mut dense_keys = Vec::new();
    for k in 0..40i64 {
        if k % 5 == 2 {
            continue; // gap
        }
        let mult = (k % 10) + 1;
        for _ in 0..mult {
            dense_keys.push(k);
        }
    }
    dense_keys.extend_from_slice(&[i32::MIN as i64; 5]); // NULL keys
    let dense_build = numbered(SqlType::INT, dense_keys.into_iter());
    let dense_probe = numbered(
        SqlType::INT,
        (-5..45i64).chain([i32::MIN as i64, 39, 0, 2, 7, 100]),
    );
    let left = JoinKind::Pairs { keeps_probe: true, keeps_build: false };
    let right = JoinKind::Pairs { keeps_probe: false, keeps_build: true };
    let full = JoinKind::Pairs { keeps_probe: true, keeps_build: true };
    let all_kinds = [
        JoinKind::INNER,
        left,
        right,
        full,
        JoinKind::Semi,
        JoinKind::Anti,
        JoinKind::BuildSemi,
        JoinKind::BuildAnti,
    ];
    for kind in all_kinds {
        for is_null_equal in [false, true] {
            let mut case = join_of(kind, SqlType::INT, dense_probe.clone(), dense_build.clone());
            case.keys[0].is_null_equal = is_null_equal;
            if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
                case.output.clear();
            }
            case.check(
                Way { drivers: 2, has_threads: true, ..Way::SERIAL },
                &mut rng,
            );
        }
    }

    // 2. Sparse multi-partition (`Numbers::Ranks`, `places.keys > rows`) with empty partitions,
    //    unique-only partitions, repeated partitions, and trailing key.
    let mut sparse_keys = Vec::new();
    for part in [0i64, 1, 3, 7] {
        let base = part * 100_000;
        for off in 0..12i64 {
            let mult = if part == 1 { 1 } else { (off % 6) + 1 };
            for _ in 0..mult {
                sparse_keys.push(base + off * 17);
            }
        }
    }
    let sparse_build = numbered(SqlType::INT, sparse_keys.into_iter());
    let sparse_probe = numbered(
        SqlType::INT,
        [
            0, 17, 100_000, 100_017, 200_000, 300_000, 300_187, 700_000, 700_187, 700_999, -1,
        ]
        .into_iter(),
    );
    for kind in [
        JoinKind::INNER,
        left,
        full,
        JoinKind::Semi,
        JoinKind::Anti,
        JoinKind::BuildSemi,
        JoinKind::BuildAnti,
    ] {
        let mut case = join_of(
            kind,
            SqlType::INT,
            sparse_probe.clone(),
            sparse_build.clone(),
        );
        if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
            case.output.clear();
        }
        case.check(
            Way { drivers: 2, has_threads: true, ..Way::SERIAL },
            &mut rng,
        );
    }

    // 3. Empty build table across INNER, LEFT, RIGHT, FULL, SEMI, ANTI.
    let empty_build = numbered(SqlType::INT, std::iter::empty());
    let small_probe = numbered(SqlType::INT, [1, 2, 3, i32::MIN as i64].into_iter());
    for kind in all_kinds {
        let mut case = join_of(kind, SqlType::INT, small_probe.clone(), empty_build.clone());
        if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
            case.output.clear();
        }
        case.check(Way::SERIAL, &mut rng);
    }

    // 4. Heavy key > 65_535 rows (`MAX_PACKED_COUNT` saturation -> count=0 fallback to `following`).
    let heavy_count = 66_000usize;
    let mut heavy_keys = Vec::with_capacity(heavy_count + 10);
    heavy_keys.extend(std::iter::repeat_n(42i64, heavy_count));
    heavy_keys.extend_from_slice(&[1, 1, 1, 41, 43, 43, 100]);
    let heavy_build = numbered(SqlType::INT, heavy_keys.into_iter());
    let heavy_probe = numbered(SqlType::INT, [0, 1, 41, 42, 43, 99, 100].into_iter());
    // 4a. Materialized output verifying every matched row pair for > 65_535 rows.
    let heavy_case = join_of(
        JoinKind::INNER,
        SqlType::INT,
        heavy_probe.clone(),
        heavy_build.clone(),
    );
    heavy_case.check(
        Way { drivers: 2, has_threads: true, ..Way::SERIAL },
        &mut rng,
    );
    // 4b. Counting join verifying count-only path with saturation fallback.
    let mut heavy_count_case = join_of(JoinKind::INNER, SqlType::INT, heavy_probe, heavy_build);
    heavy_count_case.is_counting = true;
    heavy_count_case.output.clear();
    heavy_count_case.check(
        Way { drivers: 2, has_threads: true, ..Way::SERIAL },
        &mut rng,
    );
}

#[test]
fn match_null_key_probe_only_residual_verifies_actual_null_build_row_on_hash_collision() {
    let keys = colliding_uuids(4);
    assert_eq!(keys[0], null_of(SqlType::UUID));
    const RIGHT: JoinKind = JoinKind::Pairs { keeps_probe: false, keeps_build: true };
    const FULL: JoinKind = JoinKind::Pairs { keeps_probe: true, keeps_build: true };

    for kind in [RIGHT, FULL] {
        for is_limited in [false, true] {
            // 1. Build side has ONLY non-NULL UUIDs (`keys[1]`, `keys[2]`) whose hash collides
            //    with NULL UUID (`keys[0]`). Probe has a non-NULL UUID (`keys[3]`) that would
            //    trigger a residual failure if `Stage::MatchNullKey` spuriously called the
            //    probe-only residual.
            let mut case = join_of(
                kind,
                SqlType::UUID,
                vec![vec![keys[3].clone(), long(10)]],
                vec![
                    vec![keys[1].clone(), long(100)],
                    vec![keys[2].clone(), long(200)],
                ],
            );
            case.keys[0].is_null_equal = true;
            case.residual = Some(Residual::new(Some(1), None, 0));
            case.extension = Extension::ByResidual(ResidualReads::Probe);
            case.with_build(Way::SERIAL, &mut rng(), |_, build| {
                let tas = TestAllocatorState::new();
                let spec = case.spec(&tas.allocator()).unwrap();
                let mut driver = ProbeDriver::new(spec.clone(), &tas.allocator()).unwrap();
                if is_limited {
                    driver.limit_tests();
                }
                let mut batch = RowBatch::new(&tas.allocator());
                let input = case.probe.batch(&case.probe.rows, &mut rng());
                // SAFETY: `input.descs` live for the probe.
                unsafe { driver.begin(build, &input.descs, case.probe.rows.len()) }.unwrap();
                let mut evals = 0usize;
                loop {
                    // SAFETY: `build` and `input.descs` live for the probe.
                    match unsafe { driver.next(build, None, usize::MAX, &mut batch) }.unwrap() {
                        Progress::NeedsInput | Progress::DoneEarly => break,
                        Progress::HasOutput | Progress::NotDone => {}
                        Progress::Evaluate => {
                            evals += 1;
                            unsafe { driver.resolve(build, &[], &[]) }.unwrap();
                        }
                        Progress::Failed => panic!("unexpected failure"),
                    }
                }
                input.end();
                assert_eq!(
                    evals, 0,
                    "probe-only residual must not run when colliding chain has no NULL key \
                     (kind={kind:?}, limited={is_limited})"
                );
            });

            // 2. Build side has colliding non-NULL UUIDs AND an actual NULL UUID (`keys[0]`):
            //    `Stage::MatchNullKey` must find `keys[0]`, evaluate the probe-only residual once,
            //    and mark NULL-key build rows matched when it passes (or leave `keys[0]` unmatched
            //    when it rejects).
            for residual_passes in [true, false] {
                let mut case2 = join_of(
                    kind,
                    SqlType::UUID,
                    vec![vec![keys[3].clone(), long(10)]],
                    vec![
                        vec![keys[1].clone(), long(100)],
                        vec![keys[2].clone(), long(200)],
                        vec![keys[0].clone(), long(300)],
                    ],
                );
                case2.keys[0].is_null_equal = true;
                case2.residual = Some(Residual::new(Some(1), None, 0));
                case2.extension = Extension::ByResidual(ResidualReads::Probe);
                case2.with_build(Way::SERIAL, &mut rng(), |_, build| {
                    let tas = TestAllocatorState::new();
                    let spec = case2.spec(&tas.allocator()).unwrap();
                    let mut driver = ProbeDriver::new(spec.clone(), &tas.allocator()).unwrap();
                    if is_limited {
                        driver.limit_tests();
                    }
                    let mut batch = RowBatch::new(&tas.allocator());
                    let input = case2.probe.batch(&case2.probe.rows, &mut rng());
                    // SAFETY: `input.descs` live for the probe.
                    unsafe { driver.begin(build, &input.descs, case2.probe.rows.len()) }.unwrap();
                    let mut evals = 0usize;
                    loop {
                        // SAFETY: `build` and `input.descs` live for the probe.
                        match unsafe { driver.next(build, None, usize::MAX, &mut batch) }.unwrap() {
                            Progress::NeedsInput | Progress::DoneEarly => break,
                            Progress::HasOutput | Progress::NotDone => {}
                            Progress::Evaluate => {
                                evals += 1;
                                let passing: &[u32] = if residual_passes { &[0] } else { &[] };
                                unsafe { driver.resolve(build, passing, &[]) }.unwrap();
                            }
                            Progress::Failed => panic!("unexpected failure"),
                        }
                    }
                    input.end();
                    assert_eq!(evals, 1);

                    let mut reader = BuildReader::new(spec, &tas.allocator()).unwrap();
                    let mut unmatched_nulls = 0usize;
                    for unit in 0..build.units().unwrap() {
                        reader.begin(build, unit).unwrap();
                        loop {
                            // SAFETY: probes ended.
                            let p = unsafe { reader.next(build, &mut batch) }.unwrap();
                            unmatched_nulls += batch.rows();
                            if p == Progress::NeedsInput {
                                break;
                            }
                        }
                    }
                    assert_eq!(unmatched_nulls, usize::from(!residual_passes));
                });
            }
        }
    }
}
