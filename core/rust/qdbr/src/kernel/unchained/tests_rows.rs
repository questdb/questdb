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

//! Tests of KEYROWS sets. Expected pairs come from a `HashMap` model of the
//! build rows, never from the code under test.

use super::tests::{int_keys, isas, random_key, u64_keys, Batch, TEST_BATCH_ROWS};
use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::HashMap;
use std::sync::Barrier;

fn rows_set(
    tas: &TestAllocatorState,
    shape: KeyShape,
    kind: KeyKind,
    partition_bits: u32,
    isa: Isa,
) -> KeySet {
    KeySet::with_partition_bits(
        tas.allocator(),
        Content::Rows,
        shape,
        kind,
        partition_bits,
        isa,
    )
    .unwrap()
}

/// One lane's build rows.
struct LaneRows {
    keys: Vec<Vec<u8>>,
    refs: Vec<u64>,
}

/// `keys`, with references `lane << 32 | i`.
fn lane_rows(lane: u64, keys: Vec<Vec<u8>>) -> LaneRows {
    let refs = (0..keys.len() as u64).map(|i| lane << 32 | i).collect();
    LaneRows { keys, refs }
}

fn ref_bytes(refs: &[u64]) -> Vec<u8> {
    refs.iter().flat_map(|r| r.to_le_bytes()).collect()
}

fn collect_rows(lane: &mut Lane, shape: KeyShape, rows: &LaneRows) {
    for (keys, refs) in rows
        .keys
        .chunks(TEST_BATCH_ROWS)
        .zip(rows.refs.chunks(TEST_BATCH_ROWS))
    {
        let batch = Batch::of(shape, keys);
        let keys = batch.keys();
        let payload = ref_bytes(refs);
        lane.collect_payload(&keys, &keys.column(&payload, 8).unwrap())
            .unwrap();
    }
}

fn build_rows(set: &KeySet, per_lane: &[LaneRows]) {
    let mut lanes = Vec::new();
    for rows in per_lane {
        let mut lane = set.new_lane().unwrap();
        collect_rows(&mut lane, set.shape(), rows);
        lanes.push(lane);
    }
    let refs: Vec<&Lane> = lanes.iter().collect();
    for partition in 0..set.partition_count() {
        set.finalize_partition(partition, &refs).unwrap();
    }
    assert!(set.is_finalized());
}

/// Every pair of the batch, by calls of `capacity`, and what each call
/// returned. Checks that a call stops early only at a full output.
fn probe_all(
    set: &KeySet,
    keys: &Keys<'_>,
    capacity: usize,
    done: Option<&[u64]>,
) -> (Vec<(i32, u64)>, Vec<usize>) {
    let mut cursor = RowCursor::default();
    let mut rows = vec![-1; capacity];
    let mut refs = vec![0; capacity];
    let mut pairs = Vec::new();
    let mut calls = Vec::new();
    loop {
        let n = set
            .probe_rows(keys, &mut cursor, done, &mut rows, &mut refs)
            .unwrap();
        pairs.extend(rows[..n].iter().copied().zip(refs[..n].iter().copied()));
        calls.push(n);
        if cursor.row as usize == keys.count() {
            assert_eq!(cursor.position, 0);
            return (pairs, calls);
        }
        assert_eq!(n, capacity, "a call stopped early without finishing");
    }
}

/// Each key's references.
type Model = HashMap<Vec<u8>, Vec<u64>>;

fn model_of(per_lane: &[LaneRows]) -> Model {
    let mut model = Model::new();
    for rows in per_lane {
        for (key, &reference) in rows.keys.iter().zip(&rows.refs) {
            model.entry(key.clone()).or_default().push(reference);
        }
    }
    model
}

/// The expected pairs of probe rows reading `probe_keys` (through
/// `mapping`, when given): per row with candidates, in row order, the
/// key's references in the order the lanes collected them.
fn expected_pairs(
    model: &Model,
    probe_keys: &[Vec<u8>],
    mapping: Option<&[i32]>,
) -> Vec<(i32, Vec<u64>)> {
    let rows = mapping.map_or(probe_keys.len(), <[i32]>::len);
    (0..rows)
        .filter_map(|row| {
            let key = &probe_keys[mapping.map_or(row, |m| m[row] as usize)];
            model.get(key).map(|refs| (row as i32, refs.clone()))
        })
        .collect()
}

/// The pairs grouped per row, references as the calls wrote them. Rows must
/// ascend.
fn grouped(pairs: &[(i32, u64)]) -> Vec<(i32, Vec<u64>)> {
    let mut groups: Vec<(i32, Vec<u64>)> = Vec::new();
    for &(row, reference) in pairs {
        match groups.last_mut() {
            Some((last, refs)) if *last == row => refs.push(reference),
            Some((last, _)) => {
                assert!(*last < row, "rows out of order: {last} then {row}");
                groups.push((row, vec![reference]));
            }
            None => groups.push((row, vec![reference])),
        }
    }
    groups
}

fn bit(done: &[u64], row: usize) -> bool {
    done[row / 64] >> (row % 64) & 1 != 0
}

fn set_bit(done: &mut [u64], row: usize) {
    done[row / 64] |= 1 << (row % 64);
}

// ---------------------------------------------------------------------------
// Results
// ---------------------------------------------------------------------------

#[test]
fn rows_match_the_model() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let shapes = [1, 2, 4, 8, 16, 32, 3, 0].map(|w| KeyShape::from_width(w).unwrap());
    for isa in isas() {
        for shape in shapes {
            for bits in [0, 3] {
                let mut kinds = vec![KeyKind::Bytes];
                if matches!(shape, KeyShape::Fixed(1 | 2 | 4 | 8)) {
                    kinds.push(KeyKind::Integer);
                }
                for kind in kinds {
                    // A small alphabet: many duplicates, within and across
                    // lanes.
                    let per_lane: Vec<LaneRows> = (0..2u64)
                        .map(|lane| {
                            let n = rng.random_range(0..1_500);
                            lane_rows(
                                lane,
                                (0..n).map(|_| random_key(&mut rng, shape, 6)).collect(),
                            )
                        })
                        .collect();
                    let set = rows_set(&tas, shape, kind, bits, isa);
                    build_rows(&set, &per_lane);
                    let model = model_of(&per_lane);
                    let rows: usize = per_lane.iter().map(|rows| rows.keys.len()).sum();
                    assert_eq!(set.distinct_count(), rows as u64);

                    let probe_keys: Vec<Vec<u8>> =
                        (0..700).map(|_| random_key(&mut rng, shape, 7)).collect();
                    let batch = Batch::of(shape, &probe_keys);
                    let what = format!("{} {shape:?} {kind:?} bits={bits}", isa.name());
                    let (pairs, _) = probe_all(&set, &batch.keys(), 1 << 20, None);
                    assert_eq!(
                        grouped(&pairs),
                        expected_pairs(&model, &probe_keys, None),
                        "{what}"
                    );
                    // Through a row mapping, with a capacity that splits
                    // rows.
                    let mapping: Vec<i32> = (0..300)
                        .map(|_| rng.random_range(0..probe_keys.len() as i32))
                        .collect();
                    let keys = batch.keys().with_rows(&mapping).unwrap();
                    let (pairs, _) = probe_all(&set, &keys, 7, None);
                    assert_eq!(
                        grouped(&pairs),
                        expected_pairs(&model, &probe_keys, Some(&mapping)),
                        "{what} mapped"
                    );
                }
            }
        }
    }
}

/// The build rows of the resumption tests: key 7 has 40 rows across both
/// lanes, keys 1 to 5 have 1 to 5 rows, NULL has 3, and probes also read
/// keys the build lacks.
fn split_build() -> (Vec<LaneRows>, Vec<Vec<u8>>) {
    let null = i64::MIN;
    let mut first: Vec<i64> = vec![7; 25];
    for key in 1..=5 {
        first.extend(std::iter::repeat_n(key, key as usize));
    }
    let mut second: Vec<i64> = vec![7; 15];
    second.extend([null; 3]);
    let per_lane = vec![
        lane_rows(0, int_keys(8, first)),
        lane_rows(1, int_keys(8, second)),
    ];
    let probes = int_keys(8, [7, 100, 1, 7, null, 2, 5, 3, 101, 4, 7, -1]);
    (per_lane, probes)
}

#[test]
fn resumption_at_every_split_point() {
    let tas = TestAllocatorState::new();
    let (per_lane, probe_keys) = split_build();
    let model = model_of(&per_lane);
    let expected = expected_pairs(&model, &probe_keys, None);
    for isa in isas() {
        for (kind, representation) in [
            (KeyKind::Bytes, Representation::Unchained),
            (KeyKind::Integer, Representation::Dense),
        ] {
            let set = rows_set(&tas, KeyShape::Fixed(8), kind, 1, isa);
            build_rows(&set, &per_lane);
            assert_eq!(set.representation(), Some(representation));
            let batch = Batch::of(set.shape(), &probe_keys);
            let keys = batch.keys();
            let (full, calls) = probe_all(&set, &keys, 1 << 10, None);
            assert_eq!(calls, [full.len()]);
            assert_eq!(grouped(&full), expected);
            assert_eq!(full.len(), 40 * 3 + 3 + 1 + 2 + 5 + 3 + 4);
            let what = format!("{} {representation:?}", isa.name());
            for capacity in 1..=full.len() + 1 {
                let (pairs, calls) = probe_all(&set, &keys, capacity, None);
                assert_eq!(pairs, full, "{what} capacity={capacity}");
                // No call is wasted: a full output that ends the batch also
                // finishes it.
                assert_eq!(
                    calls.len(),
                    full.len().div_ceil(capacity),
                    "{what} capacity={capacity}"
                );
            }
            // Split after any pair, then continue with another capacity.
            let mut rows = vec![0i32; full.len() + 1];
            let mut refs = vec![0u64; full.len() + 1];
            for split in 1..full.len() {
                let mut cursor = RowCursor::default();
                let n = set
                    .probe_rows(
                        &keys,
                        &mut cursor,
                        None,
                        &mut rows[..split],
                        &mut refs[..split],
                    )
                    .unwrap();
                assert_eq!(n, split);
                assert!((cursor.row as usize) < keys.count(), "{what} split={split}");
                let mut pairs: Vec<(i32, u64)> = rows[..n]
                    .iter()
                    .copied()
                    .zip(refs[..n].iter().copied())
                    .collect();
                let n = set
                    .probe_rows(&keys, &mut cursor, None, &mut rows, &mut refs)
                    .unwrap();
                assert_eq!(cursor.row as usize, keys.count());
                pairs.extend(rows[..n].iter().copied().zip(refs[..n].iter().copied()));
                assert_eq!(pairs, full, "{what} split={split}");
            }
        }
    }
}

#[test]
fn done_rows_skip_their_remaining_candidates() {
    let tas = TestAllocatorState::new();
    let (per_lane, probe_keys) = split_build();
    let model = model_of(&per_lane);
    // The residual Java would evaluate: every third reference passes.
    let passes = |reference: u64| reference.is_multiple_of(3);
    for isa in isas() {
        for kind in [KeyKind::Bytes, KeyKind::Integer] {
            let set = rows_set(&tas, KeyShape::Fixed(8), kind, 0, isa);
            build_rows(&set, &per_lane);
            let batch = Batch::of(set.shape(), &probe_keys);
            let keys = batch.keys();
            let count = keys.count();
            let (full, _) = probe_all(&set, &keys, 1 << 10, None);
            for capacity in [1, 2, 5, 1 << 10] {
                let mut done = vec![0u64; count.div_ceil(64)];
                let mut cursor = RowCursor::default();
                let mut rows = vec![0i32; capacity];
                let mut refs = vec![0u64; capacity];
                let mut emitted = 0;
                while (cursor.row as usize) < count {
                    let before = done.clone();
                    let n = set
                        .probe_rows(&keys, &mut cursor, Some(&done), &mut rows, &mut refs)
                        .unwrap();
                    for (&row, &reference) in rows[..n].iter().zip(&refs[..n]) {
                        assert!(
                            !bit(&before, row as usize),
                            "row {row} emitted after it was done, capacity={capacity}"
                        );
                        if passes(reference) {
                            set_bit(&mut done, row as usize);
                        }
                    }
                    emitted += n;
                }
                // The bitmap is the SEMI result: rows with a passing
                // candidate.
                for (row, key) in probe_keys.iter().enumerate() {
                    let expected = model
                        .get(key)
                        .is_some_and(|refs| refs.iter().any(|&r| passes(r)));
                    assert_eq!(bit(&done, row), expected, "row {row} capacity={capacity}");
                }
                if capacity == 1 {
                    // Key 7's rows stop at their first passing candidate.
                    assert!(emitted < full.len(), "{emitted} of {}", full.len());
                }
            }
            // Rows decided before the first call never appear.
            let mut done = vec![0u64; count.div_ceil(64)];
            set_bit(&mut done, 0);
            set_bit(&mut done, 4);
            let (pairs, _) = probe_all(&set, &keys, 3, Some(&done));
            let expected: Vec<(i32, u64)> = full
                .iter()
                .copied()
                .filter(|&(row, _)| row != 0 && row != 4)
                .collect();
            assert_eq!(pairs, expected);
        }
    }
}

#[test]
fn done_bitmap_spans_words() {
    // 300 probe rows: the chunk of 256 rows starts mid-word on resumption.
    let tas = TestAllocatorState::new();
    let set = rows_set(&tas, KeyShape::Fixed(8), KeyKind::Bytes, 0, Isa::detect());
    let build_keys = u64_keys((0..300).map(|v| v % 10));
    build_rows(&set, &[lane_rows(0, build_keys)]);
    let probe_keys = u64_keys((0..300).map(|v| v % 20));
    let batch = Batch::of(set.shape(), &probe_keys);
    let mut done = vec![0u64; 5];
    for row in (0..300).filter(|row| row % 7 == 3) {
        set_bit(&mut done, row);
    }
    let (full, _) = probe_all(&set, &batch.keys(), 1 << 12, None);
    for capacity in [1, 13, 64, 100, 1 << 12] {
        let (pairs, _) = probe_all(&set, &batch.keys(), capacity, Some(&done));
        let expected: Vec<(i32, u64)> = full
            .iter()
            .copied()
            .filter(|&(row, _)| row % 7 != 3)
            .collect();
        assert_eq!(pairs, expected, "capacity={capacity}");
    }
}

#[test]
fn null_keys_match_null_keys() {
    let tas = TestAllocatorState::new();
    for isa in isas() {
        for width in [1usize, 2, 4, 8] {
            let null = i64::MIN >> (64 - 8 * width);
            // A far key makes the integer set UNCHAINED; without it, DENSE.
            for (kind, far) in [
                (KeyKind::Bytes, None),
                (KeyKind::Integer, None),
                (KeyKind::Integer, Some(null + 1)),
            ] {
                let mut keys = vec![null, 0, null, 5, null];
                keys.extend(far);
                let rows = lane_rows(0, int_keys(width, keys));
                let model = model_of(std::slice::from_ref(&rows));
                let shape = KeyShape::Fixed(width as u32);
                let set = rows_set(&tas, shape, kind, 0, isa);
                build_rows(&set, &[rows]);
                let probe_keys = int_keys(width, [null, 0, 1, 5, null + 1, -1]);
                let batch = Batch::of(shape, &probe_keys);
                let (pairs, _) = probe_all(&set, &batch.keys(), 2, None);
                let what = format!("{} width={width} {kind:?} {far:?}", isa.name());
                assert_eq!(
                    grouped(&pairs),
                    expected_pairs(&model, &probe_keys, None),
                    "{what}"
                );
                assert_eq!(grouped(&pairs)[0], (0, vec![0, 2, 4]), "{what}");
            }
        }
    }
}

#[test]
fn null_only_build_is_dense() {
    // An all-NULL key column: the DENSE range is empty, the NULL key has
    // its own entry.
    let tas = TestAllocatorState::new();
    for isa in isas() {
        for width in [1usize, 2, 4, 8] {
            let null = i64::MIN >> (64 - 8 * width);
            let shape = KeyShape::Fixed(width as u32);
            let set = rows_set(&tas, shape, KeyKind::Integer, 1, isa);
            let rows = lane_rows(0, int_keys(width, [null; 3]));
            let model = model_of(std::slice::from_ref(&rows));
            build_rows(&set, &[rows]);
            assert_eq!(set.representation(), Some(Representation::Dense));
            let probe_keys = int_keys(width, [0, null, -1, null + 1, null]);
            let batch = Batch::of(shape, &probe_keys);
            let (pairs, _) = probe_all(&set, &batch.keys(), 2, None);
            assert_eq!(
                grouped(&pairs),
                [(1, vec![0, 1, 2]), (4, vec![0, 1, 2])],
                "{} width={width}",
                isa.name()
            );
            assert_eq!(grouped(&pairs), expected_pairs(&model, &probe_keys, None));
        }
    }
}

#[test]
fn large_sets_match_the_model() {
    // Past the prefetch thresholds: 2^15 tuples for UNCHAINED, 256 KiB of
    // row ranges for DENSE.
    let tas = TestAllocatorState::new();
    let keys = u64_keys((0..80_000).map(|v| v % 40_000));
    let per_lane = vec![
        lane_rows(0, keys[..40_000].to_vec()),
        lane_rows(1, keys[40_000..].to_vec()),
    ];
    let model = model_of(&per_lane);
    let probe_keys = u64_keys((0..30_000).map(|v| v * 3 % 50_000));
    for isa in isas() {
        for (kind, representation) in [
            (KeyKind::Bytes, Representation::Unchained),
            (KeyKind::Integer, Representation::Dense),
        ] {
            let set = rows_set(&tas, KeyShape::Fixed(8), kind, 2, isa);
            build_rows(&set, &per_lane);
            assert_eq!(set.representation(), Some(representation));
            let batch = Batch::of(set.shape(), &probe_keys);
            let (pairs, _) = probe_all(&set, &batch.keys(), 1_000, None);
            assert_eq!(
                grouped(&pairs),
                expected_pairs(&model, &probe_keys, None),
                "{} {representation:?}",
                isa.name()
            );
        }
    }
}

/// The partition a lane of `set` puts the 8-byte integer key `key` in.
fn partition_of_key(set: &KeySet, key: i64) -> usize {
    let mut lane = set.new_lane().unwrap();
    collect_rows(&mut lane, set.shape(), &lane_rows(0, int_keys(8, [key])));
    (0..set.partition_count())
        .find(|&partition| lane.partitions[partition].get_mut().len() == 1)
        .unwrap()
}

#[test]
fn dense_finalize_rejects_lanes_split_otherwise() {
    // Two lanes with the same row count and key range, but one key in
    // another partition: the first finalize call sizes each partition's
    // share of the reference array from the first lane.
    let tas = TestAllocatorState::new();
    let set = rows_set(&tas, KeyShape::Fixed(8), KeyKind::Integer, 1, Isa::detect());
    let a = 1i64;
    let pa = partition_of_key(&set, a);
    let b = (2..20).find(|&k| partition_of_key(&set, k) != pa).unwrap();
    let pb = partition_of_key(&set, b);
    let lane_keys = |middle: i64| {
        let mut keys = vec![0i64; 10];
        keys.push(middle);
        keys.extend([20; 10]);
        lane_rows(0, int_keys(8, keys))
    };
    let mut first = set.new_lane().unwrap();
    collect_rows(&mut first, set.shape(), &lane_keys(a));
    let mut second = set.new_lane().unwrap();
    collect_rows(&mut second, set.shape(), &lane_keys(b));
    set.finalize_partition(pa, &[&first]).unwrap();
    assert_eq!(set.representation(), Some(Representation::Dense));
    assert_eq!(
        set.finalize_partition(pb, &[&second])
            .unwrap_err()
            .message(),
        format!("finalize got other lanes than the dense key set was sized for [partition={pb}]")
    );
}

#[test]
fn empty_build_and_empty_batch() {
    let tas = TestAllocatorState::new();
    for kind in [KeyKind::Bytes, KeyKind::Integer] {
        let set = rows_set(&tas, KeyShape::Fixed(4), kind, 2, Isa::detect());
        build_rows(&set, &[]);
        assert_eq!(set.representation(), Some(Representation::Unchained));
        let batch = Batch::of(set.shape(), &int_keys(4, [0, 1, i32::MIN as i64]));
        assert_eq!(probe_all(&set, &batch.keys(), 1, None), (vec![], vec![0]));
        let empty = Batch::of(set.shape(), &[]);
        let mut cursor = RowCursor::default();
        let (mut rows, mut refs) = ([0i32; 1], [0u64; 1]);
        assert_eq!(
            set.probe_rows(&empty.keys(), &mut cursor, None, &mut rows, &mut refs)
                .unwrap(),
            0
        );
        assert_eq!(cursor, RowCursor::default());
    }
}

#[test]
fn stale_cursor_position_skips_only_its_row() {
    let tas = TestAllocatorState::new();
    let (per_lane, probe_keys) = split_build();
    for kind in [KeyKind::Bytes, KeyKind::Integer] {
        let set = rows_set(&tas, KeyShape::Fixed(8), kind, 0, Isa::detect());
        build_rows(&set, &per_lane);
        let batch = Batch::of(set.shape(), &probe_keys);
        let keys = batch.keys();
        let (full, _) = probe_all(&set, &keys, 1 << 10, None);
        // A position past every candidate of row 0 (key 7) emits none of
        // them; the later rows start at their own first candidate.
        let mut cursor = RowCursor { row: 0, reserved: 0, position: u64::MAX };
        let (mut rows, mut refs) = (vec![0i32; 1 << 10], vec![0u64; 1 << 10]);
        let n = set
            .probe_rows(&keys, &mut cursor, None, &mut rows, &mut refs)
            .unwrap();
        let pairs: Vec<(i32, u64)> = rows[..n]
            .iter()
            .copied()
            .zip(refs[..n].iter().copied())
            .collect();
        let expected: Vec<(i32, u64)> = full.into_iter().filter(|&(row, _)| row != 0).collect();
        assert_eq!(pairs, expected, "{kind:?}");
    }
}

// ---------------------------------------------------------------------------
// Representation
// ---------------------------------------------------------------------------

#[test]
fn dense_rows_rule() {
    use super::tests::basis;
    let rows = |b: &Basis, w: usize| dense::dense_entries(b, w, Content::Rows);
    assert_eq!(rows(&basis(0, 0, 0, false), 8), None);
    // One row of one key: 8 * 3 > 17.
    assert_eq!(rows(&basis(1, 0, 0, false), 8), None);
    assert_eq!(rows(&basis(2, 0, 0, false), 8), Some(3));
    // Only sentinels: the sentinel's and the empty entry.
    assert_eq!(rows(&basis(3, i64::MAX, i64::MIN, true), 8), Some(2));
    // 100 rows of 8-byte keys: 8 * (span + 2) <= 1700, so span <= 210.
    assert_eq!(rows(&basis(100, 0, 209, false), 8), Some(212));
    assert_eq!(rows(&basis(100, 0, 210, false), 8), None);
    // 4-byte keys: 8 * (span + 2) <= 1300, so span <= 160.
    assert_eq!(rows(&basis(100, -80, 79, true), 4), Some(162));
    assert_eq!(rows(&basis(100, -80, 80, true), 4), None);
    // Row ranges are 32-bit.
    let max = u32::MAX as u64;
    assert_eq!(rows(&basis(max, 0, 0, false), 8), Some(3));
    assert_eq!(rows(&basis(max + 1, 0, 0, false), 8), None);
    // The full 64-bit range never overflows.
    assert_eq!(
        rows(&basis(u64::MAX, i64::MIN + 1, i64::MAX, true), 8),
        None
    );
}

#[test]
fn dense_rows_at_the_boundary_match_unchained() {
    let tas = TestAllocatorState::new();
    // 100 rows over keys 0..=209 or 0..=210: just DENSE, just UNCHAINED.
    for (max, representation) in [
        (209i64, Representation::Dense),
        (210, Representation::Unchained),
    ] {
        let mut keys: Vec<i64> = (0..98).map(|v| v * 2 % (max + 1)).collect();
        keys.extend([0, max]);
        let per_lane = vec![lane_rows(3, int_keys(8, keys))];
        let model = model_of(&per_lane);
        for isa in isas() {
            let set = rows_set(&tas, KeyShape::Fixed(8), KeyKind::Integer, 2, isa);
            build_rows(&set, &per_lane);
            assert_eq!(set.representation(), Some(representation));
            let probe_keys = int_keys(8, -2..max + 3);
            let batch = Batch::of(set.shape(), &probe_keys);
            let (pairs, _) = probe_all(&set, &batch.keys(), 3, None);
            assert_eq!(grouped(&pairs), expected_pairs(&model, &probe_keys, None));
        }
    }
}

#[test]
fn tiers_match_the_scalar_oracle() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    for shape in [4, 8, 16, 0].map(|w| KeyShape::from_width(w).unwrap()) {
        let per_lane = vec![lane_rows(
            0,
            (0..3_000).map(|_| random_key(&mut rng, shape, 9)).collect(),
        )];
        let probe_keys: Vec<Vec<u8>> = (0..2_000).map(|_| random_key(&mut rng, shape, 9)).collect();
        let batch = Batch::of(shape, &probe_keys);
        let run = |isa| {
            let set = rows_set(&tas, shape, KeyKind::Bytes, 2, isa);
            build_rows(&set, &per_lane);
            probe_all(&set, &batch.keys(), 5, None).0
        };
        let oracle = run(Isa::Scalar);
        for isa in isas() {
            assert_eq!(run(isa), oracle, "{} {shape:?}", isa.name());
        }
    }
}

// ---------------------------------------------------------------------------
// Misuse, memory, concurrency
// ---------------------------------------------------------------------------

#[test]
fn misuse_is_an_error() {
    let tas = TestAllocatorState::new();
    let message = |error: KernelError| error.message().to_string();
    let set = rows_set(&tas, KeyShape::Fixed(8), KeyKind::Bytes, 0, Isa::detect());
    let keys_set = KeySet::new(
        tas.allocator(),
        Content::Keys,
        8,
        KeyKind::Bytes,
        0,
        1,
        Isa::detect(),
    )
    .unwrap();
    let batch = Batch::of(set.shape(), &u64_keys([1, 2, 3]));
    let keys = batch.keys();
    let refs = ref_bytes(&[10, 20, 30]);
    let payload = keys.column(&refs, 8).unwrap();
    let mut cursor = RowCursor::default();
    let (mut rows, mut out) = (vec![0i32; 4], vec![0u64; 4]);

    let mut lane = set.new_lane().unwrap();
    assert_eq!(
        message(lane.collect(&keys).unwrap_err()),
        "a key set with row references or summaries collects keys with their payload"
    );
    let narrow = keys.column(&refs[..12], 4).unwrap();
    assert_eq!(
        message(lane.collect_payload(&keys, &narrow).unwrap_err()),
        "payload column does not match the key set and batch [width=4, expectedWidth=8, rows=3, batchRows=3]"
    );
    let mut keys_lane = keys_set.new_lane().unwrap();
    assert_eq!(
        message(keys_lane.collect_payload(&keys, &payload).unwrap_err()),
        "a key set of keys alone collects no payload"
    );
    let short = keys.column(&refs[..16], 8).unwrap();
    assert_eq!(
        message(lane.collect_payload(&keys, &short).unwrap_err()),
        "payload column does not match the key set and batch [width=8, expectedWidth=8, rows=2, batchRows=3]"
    );
    lane.collect_payload(&keys, &payload).unwrap();

    assert_eq!(
        message(
            set.probe_rows(&keys, &mut cursor, None, &mut rows, &mut out)
                .unwrap_err()
        ),
        "key set is probed before all its partitions are finalized"
    );
    set.finalize_partition(0, &[&lane]).unwrap();
    keys_set.finalize_partition(0, &[]).unwrap();

    assert_eq!(
        message(
            keys_set
                .probe_rows(&keys, &mut cursor, None, &mut rows, &mut out)
                .unwrap_err()
        ),
        "the call needs a key set of row references"
    );
    let mut selection = vec![0i32; 3];
    assert_eq!(
        message(
            set.probe(&keys, ProbeMode::Semi, &mut selection)
                .unwrap_err()
        ),
        "the call needs a key set of keys"
    );
    assert_eq!(
        message(
            set.probe_summary(&keys, &payload, ProbeMode::Semi, &mut selection)
                .unwrap_err()
        ),
        "the call needs a key set of summaries"
    );
    let wide = Batch::of(KeyShape::Fixed(4), &int_keys(4, [1]));
    assert_eq!(
        message(
            set.probe_rows(&wide.keys(), &mut cursor, None, &mut rows, &mut out)
                .unwrap_err()
        ),
        "key batch width does not match the key set [expected=8, actual=4]"
    );
    let mut past = RowCursor { row: 4, reserved: 0, position: 0 };
    assert_eq!(
        message(
            set.probe_rows(&keys, &mut past, None, &mut rows, &mut out)
                .unwrap_err()
        ),
        "probe cursor is past the batch [row=4, count=3]"
    );
    assert_eq!(
        message(
            set.probe_rows(&keys, &mut cursor, None, &mut rows[..0], &mut out[..0])
                .unwrap_err()
        ),
        "probe outputs must have the same, positive capacity [rows=0, refs=0]"
    );
    assert_eq!(
        message(
            set.probe_rows(&keys, &mut cursor, None, &mut rows[..2], &mut out)
                .unwrap_err()
        ),
        "probe outputs must have the same, positive capacity [rows=2, refs=4]"
    );
    let long = Batch::of(set.shape(), &u64_keys(0..65));
    assert_eq!(
        message(
            set.probe_rows(&long.keys(), &mut cursor, Some(&[0]), &mut rows, &mut out)
                .unwrap_err()
        ),
        "done bitmap is shorter than the batch [words=1, rows=65]"
    );
    // The set still works after every error, and the cursor is untouched.
    assert_eq!(cursor, RowCursor::default());
    let n = set
        .probe_rows(&keys, &mut cursor, None, &mut rows, &mut out)
        .unwrap();
    assert_eq!(
        (&rows[..n], &out[..n]),
        (&[0, 1, 2][..], &[10u64, 20, 30][..])
    );
}

#[test]
fn memory_accounting_is_exact_and_released() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    for kind in [KeyKind::Bytes, KeyKind::Integer] {
        {
            let set = rows_set(&tas, KeyShape::Fixed(8), kind, 3, Isa::detect());
            let base = set.memory_used();
            assert_eq!(base, tas.tracker_used());
            let mut lane = set.new_lane().unwrap();
            collect_rows(
                &mut lane,
                set.shape(),
                &lane_rows(0, u64_keys((0..5_000).map(|v| v / 3))),
            );
            assert_eq!(base + lane.memory_used(), tas.tracker_used());
            set.finalize_partition(0, &[&lane]).unwrap();
            let used = tas.tracker_used() - lane.memory_used();
            for partition in 1..set.partition_count() {
                set.finalize_partition(partition, &[&lane]).unwrap();
            }
            drop(lane);
            assert!(set.memory_used() > base);
            assert_eq!(set.memory_used(), tas.tracker_used());
            if kind == KeyKind::Integer {
                // DENSE allocates its arrays on the first finalize call.
                assert_eq!(set.representation(), Some(Representation::Dense));
                assert_eq!(used, set.memory_used() - unchained_tables(&set));
            }
            let mut cursor = RowCursor::default();
            let (mut rows, mut refs) = (vec![0i32; 64], vec![0u64; 64]);
            let batch = Batch::of(set.shape(), &u64_keys(0..2_000));
            let (mallocs, reallocs) = (tas.malloc_count(), tas.realloc_count());
            while (cursor.row as usize) < 2_000 {
                set.probe_rows(&batch.keys(), &mut cursor, None, &mut rows, &mut refs)
                    .unwrap();
            }
            // A probe allocates nothing.
            assert_eq!(
                (tas.malloc_count(), tas.realloc_count()),
                (mallocs, reallocs)
            );
        }
        assert_eq!(tas.tracker_used(), 0);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// Bytes the sub-tables hold: none for a DENSE set.
fn unchained_tables(set: &KeySet) -> usize {
    set.tables
        .iter()
        // SAFETY: the set is finalized, so no cell is written any more.
        .map(|table| unsafe { &*table.get() }.memory_used())
        .sum()
}

#[test]
fn memory_limit_during_finalize_leaves_partition_retryable() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    for kind in [KeyKind::Bytes, KeyKind::Integer] {
        {
            let set = rows_set(&tas, KeyShape::Fixed(8), kind, 0, Isa::detect());
            let mut lane = set.new_lane().unwrap();
            let rows = lane_rows(0, u64_keys((0..50_000).map(|v| v / 2)));
            collect_rows(&mut lane, set.shape(), &rows);
            let before = tas.tracker_used();
            tas.set_tracker_limit(before + 4096);
            let err = set.finalize_partition(0, &[&lane]).unwrap_err();
            assert!(err.is_out_of_memory(), "{kind:?}");
            assert!(!set.is_finalized());
            assert_eq!(tas.tracker_used(), before);
            assert_eq!(
                set.representation(),
                (kind == KeyKind::Bytes).then_some(Representation::Unchained)
            );

            tas.set_tracker_limit(0);
            set.finalize_partition(0, &[&lane]).unwrap();
            drop(lane);
            let model = model_of(std::slice::from_ref(&rows));
            let probe_keys = u64_keys(24_990..25_010);
            let batch = Batch::of(set.shape(), &probe_keys);
            let (pairs, _) = probe_all(&set, &batch.keys(), 4, None);
            assert_eq!(grouped(&pairs), expected_pairs(&model, &probe_keys, None));
        }
        assert_eq!(tas.tracker_used(), 0);
    }
}

#[test]
fn concurrent_probes() {
    const THREADS: usize = 8;
    let tas = TestAllocatorState::new();
    for kind in [KeyKind::Bytes, KeyKind::Integer] {
        let set = rows_set(&tas, KeyShape::Fixed(8), kind, 4, Isa::detect());
        let per_lane: Vec<LaneRows> = (0..3u64)
            .map(|lane| lane_rows(lane, u64_keys((0..20_000u64).map(|v| v * 3 % 7_000 + lane))))
            .collect();
        build_rows(&set, &per_lane);
        let model = model_of(&per_lane);
        let barrier = Barrier::new(THREADS);
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let (set, model, barrier) = (&set, &model, &barrier);
                scope.spawn(move || {
                    let probe_keys = u64_keys(thread as u64 * 500..thread as u64 * 500 + 3_000);
                    let expected = expected_pairs(model, &probe_keys, None);
                    let batch = Batch::of(set.shape(), &probe_keys);
                    barrier.wait();
                    for capacity in [1 + thread * 7, 4_096] {
                        let (pairs, _) = probe_all(set, &batch.keys(), capacity, None);
                        assert_eq!(grouped(&pairs), expected);
                    }
                });
            }
        });
    }
}
