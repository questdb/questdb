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

//! The calls of SUBSAMPLE through the operator. A large partition takes them several rounds, which
//! the drivers run next to one another.

use super::*;
use crate::kernel::window::tests::subsample::{corridor_of, triangles_of, Point, NO_LIMIT};

const DEVIATION: i128 = 3;

/// `len` rows with a key, the time that they come in, and a small value, or NULL. One key has half
/// of the rows.
fn series(len: usize, rng: &mut StdRng) -> Relation {
    let types = vec![SqlType::INT, SqlType::TIMESTAMP_NANO, SqlType::DOUBLE];
    let mut time = 0;
    let mut rows = vec![];
    for _ in 0..len {
        time += rng.random_range(0..4);
        let key = match rng.random() {
            true => 1,
            false => rng.random_range(1..40),
        };
        let height = match rng.random_range(0..10) {
            0 => null_of(SqlType::DOUBLE),
            _ => Some((rng.random_range(-9..=9) as f64).to_le_bytes().to_vec()),
        };
        rows.push(vec![value(SqlType::INT, key, false), long(time), height]);
    }
    Relation::new(types, rows, 1, rng)
}

/// By row: whether `lttb` and `sdt` keep it, and its number in the partition between the two.
fn expected(relation: &Relation, keys: &[u32], target: usize) -> Vec<Row> {
    let mut partitions: HashMap<Vec<&Cell>, Vec<usize>> = HashMap::new();
    for (at, row) in relation.rows.iter().enumerate() {
        let key = keys.iter().map(|&column| &row[column as usize]).collect();
        partitions.entry(key).or_default().push(at);
    }
    let bits = |cell: &Cell| u64::from_le_bytes(cell.as_ref().unwrap()[..].try_into().unwrap());
    let flag = |is_kept: bool| Some(vec![is_kept as u8]);
    let mut results = vec![vec![]; relation.rows.len()];
    for rows in partitions.values() {
        let points: Vec<Option<Point>> = rows
            .iter()
            .map(|&row| &relation.rows[row])
            .map(|row| {
                let (time, height) = (bits(&row[1]) as i64, f64::from_bits(bits(&row[2])));
                height.is_finite().then_some((time, height))
            })
            .collect();
        let all: Vec<Point> = points.iter().copied().flatten().collect();
        let triangles = triangles_of(&all, target);
        let corridor = corridor_of(&points, DEVIATION, false);
        let mut number = 0;
        for (at, (&row, point)) in rows.iter().zip(&points).enumerate() {
            let has_triangle = point.is_some() && triangles.contains(&number);
            number += point.is_some() as usize;
            results[row] = vec![flag(has_triangle), long(at as i64 + 1), flag(corridor[at])];
        }
    }
    results
}

#[test]
fn large_partitions_take_several_rounds() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for keys in [&[][..], &[0]] {
        for len in [0, 90, 1500, 20_000] {
            // targets that take all points of a large partition, each one, and the extremes of bins
            for target in [40, 3000, 30_000] {
                let case = Case {
                    relation: series(len, &mut rng),
                    hidden: vec![],
                    drops_keys: false,
                    keys: keys.to_vec(),
                    orders: vec![],
                    value: 2,
                    default: None,
                    calls: vec![],
                    frame: Frame::WHOLE,
                };
                for threads in [1, 4] {
                    check_kept(&case, target, threads, &mut rng);
                }
            }
        }
    }
}

fn check_kept(case: &Case, target: usize, threads: usize, rng: &mut StdRng) {
    let types = &case.relation.types;
    let keys: Vec<_> = case
        .keys
        .iter()
        .map(|&key| (key, types[key as usize]))
        .collect();
    let kept: Vec<_> = types
        .iter()
        .zip(0..)
        .map(|(&ty, column)| Kept { column, ty, is_output: true })
        .collect();
    let time = KeyDesc {
        column: 1,
        ty: types[1].code(),
        ..KeyDesc::default()
    };
    let order = Order {
        keys: &[time],
        delivered_keys: 1,
        has_exact_peers: false,
    };
    let call = |family, args, result, params| CallOver {
        family,
        args,
        result,
        frame: Frame::WHOLE,
        is_ignoring_nulls: false,
        params,
        position: 0,
        order: 0,
    };
    let triangles = [target as i64, NO_LIMIT, 0];
    let corridor = [(DEVIATION as f64).to_bits() as i64];
    let calls = [
        call(Family::Lttb, &[1, 2][..], SqlType::BOOLEAN, &triangles[..]),
        call(Family::RowNumber, &[], SqlType::LONG, &[]),
        call(Family::Sdt, &[1, 2], SqlType::BOOLEAN, &corridor),
    ];
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let spec = WindowSpec::new(&keys, &kept, &[order], &calls, None, &allocator).unwrap();
    let spec = Arc::new_in(spec, allocator.clone());
    let len = case.relation.rows.len();
    let batches = cut(len, BATCH_ROWS, rng);
    let seed = rng.random();
    let rows = run(case, &spec, len as u64, threads, &batches, seed, &allocator);
    assert_eq!(rows.len(), len);
    let expected = expected(&case.relation, &case.keys, target);
    for (at, (row, expected)) in rows.iter().zip(&expected).enumerate() {
        let input = &case.relation.rows[at];
        assert_eq!(row[..3], input[..], "row {at}");
        assert_eq!(
            row[3..],
            expected[..],
            "row {at} of {len}, target {target}: {input:?}"
        );
    }
    drop((spec, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}
