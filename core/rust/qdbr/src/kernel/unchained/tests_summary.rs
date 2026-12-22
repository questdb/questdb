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

//! Tests of SUMMARY sets. A brute-force oracle compares every probe value
//! with every build value of its key through QuestDB's comparison rules,
//! never through the code under test.

use super::tests::{basis, int_keys, isas, random_key, u64_keys, Batch, TEST_BATCH_ROWS};
use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::HashMap;
use std::sync::Barrier;

const OPS: [CompareOp; 5] = [
    CompareOp::Ne,
    CompareOp::Lt,
    CompareOp::Le,
    CompareOp::Gt,
    CompareOp::Ge,
];

fn summary_set(
    tas: &TestAllocatorState,
    shape: KeyShape,
    kind: KeyKind,
    partition_bits: u32,
    spec: SummarySpec,
    isa: Isa,
) -> KeySet {
    KeySet::with_partition_bits(
        tas.allocator(),
        Content::Summary(spec),
        shape,
        kind,
        partition_bits,
        isa,
    )
    .unwrap()
}

/// The type's smallest value at `width` bytes: NULL when the type has one.
fn type_min(width: usize) -> i64 {
    i64::MIN >> (64 - 8 * width)
}

fn type_max(width: usize) -> i64 {
    i64::MAX >> (64 - 8 * width)
}

/// `Numbers.lessThan(a, b, negated)`: `a < b`, or `a >= b` when negated.
/// Equal values compare as equal even when NULL; otherwise a NULL side
/// makes the comparison false.
fn less_than(a: i64, b: i64, negated: bool, null: Option<i64>) -> bool {
    let eq = a == b;
    let is_neither_null = null.is_none_or(|null| a != null && b != null);
    (eq || is_neither_null) && if negated { eq || a > b } else { !eq && a < b }
}

/// Whether `build OP probe` holds.
fn passes(op: CompareOp, build: i64, probe: i64, null: Option<i64>) -> bool {
    match op {
        // `<>` compares NULL as an ordinary value.
        CompareOp::Ne => build != probe,
        CompareOp::Lt => less_than(build, probe, false, null),
        CompareOp::Gt => less_than(probe, build, false, null),
        CompareOp::Le => less_than(probe, build, true, null),
        CompareOp::Ge => less_than(build, probe, true, null),
    }
}

/// Each key's build values.
type Model = HashMap<Vec<u8>, Vec<i64>>;

/// The rows SEMI keeps: those with a build value of their key that passes.
fn expected_semi(
    model: &Model,
    spec: &SummarySpec,
    keys: &[Vec<u8>],
    values: &[i64],
    mapping: Option<&[i32]>,
) -> Vec<i32> {
    let null = spec
        .value_has_null()
        .then(|| type_min(spec.value_width() as usize));
    let rows = mapping.map_or(keys.len(), <[i32]>::len);
    (0..rows)
        .filter(|&row| {
            let index = mapping.map_or(row, |m| m[row] as usize);
            model.get(&keys[index]).is_some_and(|build| {
                build
                    .iter()
                    .any(|&b| passes(spec.op(), b, values[index], null))
            })
        })
        .map(|row| row as i32)
        .collect()
}

/// The rows not in `semi`, of `rows` rows.
fn complement(semi: &[i32], rows: usize) -> Vec<i32> {
    (0..rows as i32)
        .filter(|row| semi.binary_search(row).is_err())
        .collect()
}

fn value_bytes(width: usize, values: &[i64]) -> Vec<u8> {
    values
        .iter()
        .flat_map(|v| v.to_le_bytes()[..width].to_vec())
        .collect()
}

fn collect_values(
    lane: &mut Lane,
    shape: KeyShape,
    width: usize,
    keys: &[Vec<u8>],
    values: &[i64],
) {
    for (keys, values) in keys
        .chunks(TEST_BATCH_ROWS)
        .zip(values.chunks(TEST_BATCH_ROWS))
    {
        let batch = Batch::of(shape, keys);
        let keys = batch.keys();
        let bytes = value_bytes(width, values);
        lane.collect_payload(&keys, &keys.column(&bytes, width as u32).unwrap())
            .unwrap();
    }
}

/// Builds `set` from one lane per `(keys, values)` pair and returns the
/// model.
fn build_summary(set: &KeySet, per_lane: &[(Vec<Vec<u8>>, Vec<i64>)]) -> Model {
    let Content::Summary(spec) = set.content() else {
        unreachable!("a summary set");
    };
    let width = spec.value_width() as usize;
    let mut model = Model::new();
    let mut lanes = Vec::new();
    for (keys, values) in per_lane {
        let mut lane = set.new_lane().unwrap();
        collect_values(&mut lane, set.shape(), width, keys, values);
        lanes.push(lane);
        for (key, &value) in keys.iter().zip(values) {
            model.entry(key.clone()).or_default().push(value);
        }
    }
    let refs: Vec<&Lane> = lanes.iter().collect();
    for partition in 0..set.partition_count() {
        set.finalize_partition(partition, &refs).unwrap();
    }
    assert!(set.is_finalized());
    model
}

fn probe(set: &KeySet, keys: &Keys<'_>, values: &[i64], mode: ProbeMode) -> Vec<i32> {
    let Content::Summary(spec) = set.content() else {
        unreachable!("a summary set");
    };
    let width = spec.value_width();
    let bytes = value_bytes(width as usize, values);
    let column = keys.column(&bytes, width).unwrap();
    let mut out = vec![-1; keys.count()];
    let n = set.probe_summary(keys, &column, mode, &mut out).unwrap();
    out.truncate(n);
    out
}

// ---------------------------------------------------------------------------
// Semantics
// ---------------------------------------------------------------------------

#[test]
fn oracle_follows_numbers_less_than() {
    let null = Some(i32::MIN as i64);
    let n = i32::MIN as i64;
    // Equal NULLs compare equal: `<=` and `>=` hold, `<` and `>` do not.
    assert!(passes(CompareOp::Le, n, n, null));
    assert!(passes(CompareOp::Ge, n, n, null));
    assert!(!passes(CompareOp::Lt, n, n, null));
    assert!(!passes(CompareOp::Gt, n, n, null));
    assert!(!passes(CompareOp::Ne, n, n, null));
    // A NULL on one side fails every ordering, but not `<>`.
    for op in [CompareOp::Lt, CompareOp::Le, CompareOp::Gt, CompareOp::Ge] {
        assert!(!passes(op, n, 0, null), "{op:?}");
        assert!(!passes(op, 0, n, null), "{op:?}");
    }
    assert!(passes(CompareOp::Ne, n, 0, null));
    // Without NULL, the smallest value is ordinary.
    assert!(passes(CompareOp::Lt, n, 0, None));
    assert!(passes(CompareOp::Ge, 0, n, None));
    assert!(passes(CompareOp::Le, 1, 1, null) && !passes(CompareOp::Le, 2, 1, null));
    assert!(passes(CompareOp::Ge, 2, 1, null) && !passes(CompareOp::Ge, 1, 2, null));
}

/// Every subset of the interesting values of a width, as the build values
/// of one key each, probed with every one of those values: all NULL cases
/// of every operator, width and NULL convention, in both representations.
#[test]
fn every_value_class_matches_the_oracle() {
    let tas = TestAllocatorState::new();
    for isa in isas() {
        for width in [1usize, 2, 4, 8] {
            let (min, max) = (type_min(width), type_max(width));
            let classes = [min, min + 1, -1, 0, 1, max - 1, max];
            let mut build_keys = Vec::new();
            let mut build_values = Vec::new();
            for subset in 1u32..1 << classes.len() {
                for (i, &value) in classes.iter().enumerate() {
                    if subset >> i & 1 != 0 {
                        build_keys.push(subset as i64);
                        build_values.push(value);
                    }
                }
            }
            let build_keys = int_keys(8, build_keys);
            // Every key with every value, then keys the set lacks: key 0
            // (inside a DENSE range) and a far key (outside it).
            let mut probe_keys = Vec::new();
            let mut probe_values = Vec::new();
            for key in (0i64..1 << classes.len()).chain([1 << 40]) {
                for &value in &classes {
                    probe_keys.push(key);
                    probe_values.push(value);
                }
            }
            let probe_keys = int_keys(8, probe_keys);
            for has_null in [false, true] {
                for op in OPS {
                    let spec = SummarySpec::new(op, width as u32, has_null).unwrap();
                    for (kind, representation) in [
                        (KeyKind::Bytes, Representation::Unchained),
                        (KeyKind::Integer, Representation::Dense),
                    ] {
                        let set = summary_set(&tas, KeyShape::Fixed(8), kind, 1, spec, isa);
                        let model =
                            build_summary(&set, &[(build_keys.clone(), build_values.clone())]);
                        assert_eq!(set.representation(), Some(representation));
                        let batch = Batch::of(set.shape(), &probe_keys);
                        let semi = expected_semi(&model, &spec, &probe_keys, &probe_values, None);
                        let what = format!(
                            "{} width={width} hasNull={has_null} {op:?} {representation:?}",
                            isa.name()
                        );
                        assert_eq!(
                            probe(&set, &batch.keys(), &probe_values, ProbeMode::Semi),
                            semi,
                            "{what}"
                        );
                        assert_eq!(
                            probe(&set, &batch.keys(), &probe_values, ProbeMode::Anti),
                            complement(&semi, probe_keys.len()),
                            "{what}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn values_match_the_model() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let shapes = [1, 4, 8, 16, 3, 0].map(|w| KeyShape::from_width(w).unwrap());
    for isa in isas() {
        for shape in shapes {
            let mut kinds = vec![KeyKind::Bytes];
            if matches!(shape, KeyShape::Fixed(1 | 4 | 8)) {
                kinds.push(KeyKind::Integer);
            }
            for kind in kinds {
                let width = [1usize, 2, 4, 8][rng.random_range(0..4)];
                let has_null = rng.random_bool(0.5);
                let op = OPS[rng.random_range(0..OPS.len())];
                let spec = SummarySpec::new(op, width as u32, has_null).unwrap();
                let (min, max) = (type_min(width), type_max(width));
                // Few distinct values: many ties, NULLs and extremes.
                let value = |rng: &mut StdRng| match rng.random_range(0..10) {
                    0 => min,
                    1 => max,
                    _ => rng.random_range(-4..4),
                };
                let per_lane: Vec<(Vec<Vec<u8>>, Vec<i64>)> = (0..3)
                    .map(|_| {
                        let n = rng.random_range(0..1_200);
                        let keys = (0..n).map(|_| random_key(&mut rng, shape, 6)).collect();
                        let values = (0..n).map(|_| value(&mut rng)).collect();
                        (keys, values)
                    })
                    .collect();
                let set = summary_set(&tas, shape, kind, 2, spec, isa);
                let model = build_summary(&set, &per_lane);
                assert_eq!(set.distinct_count(), model.len() as u64);

                let probe_keys: Vec<Vec<u8>> =
                    (0..900).map(|_| random_key(&mut rng, shape, 7)).collect();
                let probe_values: Vec<i64> = (0..900).map(|_| value(&mut rng)).collect();
                let batch = Batch::of(shape, &probe_keys);
                let what = format!(
                    "{} {shape:?} {kind:?} width={width} hasNull={has_null} {op:?}",
                    isa.name()
                );
                let semi = expected_semi(&model, &spec, &probe_keys, &probe_values, None);
                assert_eq!(
                    probe(&set, &batch.keys(), &probe_values, ProbeMode::Semi),
                    semi,
                    "{what}"
                );
                assert_eq!(
                    probe(&set, &batch.keys(), &probe_values, ProbeMode::Anti),
                    complement(&semi, probe_keys.len()),
                    "{what}"
                );
                // Through a row mapping: the values follow the keys' rows.
                let mapping: Vec<i32> = (0..400)
                    .map(|_| rng.random_range(0..probe_keys.len() as i32))
                    .collect();
                let keys = batch.keys().with_rows(&mapping).unwrap();
                let semi = expected_semi(&model, &spec, &probe_keys, &probe_values, Some(&mapping));
                assert_eq!(
                    probe(&set, &keys, &probe_values, ProbeMode::Semi),
                    semi,
                    "{what} mapped"
                );
                assert_eq!(
                    probe(&set, &keys, &probe_values, ProbeMode::Anti),
                    complement(&semi, mapping.len()),
                    "{what} mapped"
                );
            }
        }
    }
}

#[test]
fn ne_needs_a_different_value() {
    // q21's `l2.l_suppkey <> l1.l_suppkey`: an order passes when another
    // supplier shares it.
    let tas = TestAllocatorState::new();
    let spec = SummarySpec::new(CompareOp::Ne, 4, true).unwrap();
    for kind in [KeyKind::Bytes, KeyKind::Integer] {
        let set = summary_set(&tas, KeyShape::Fixed(8), kind, 0, spec, Isa::detect());
        let null = type_min(4);
        build_summary(
            &set,
            &[
                (int_keys(8, [1, 1, 2, 3, 3, 4]), vec![7, 7, 7, 7, 8, null]),
                (int_keys(8, [2, 5]), vec![7, null]),
            ],
        );
        let probe_keys = int_keys(8, [1, 1, 2, 3, 3, 4, 4, 5, 5, 6]);
        let probe_values = [7, 8, 7, 7, 9, null, 0, null, null, 0];
        let batch = Batch::of(set.shape(), &probe_keys);
        assert_eq!(
            probe(&set, &batch.keys(), &probe_values, ProbeMode::Semi),
            [1, 3, 4, 6],
            "{kind:?}"
        );
        assert_eq!(
            probe(&set, &batch.keys(), &probe_values, ProbeMode::Anti),
            [0, 2, 5, 7, 8, 9],
            "{kind:?}"
        );
    }
}

#[test]
fn missing_keys_never_read_a_neighbour_summary() {
    // Every build key passes `<> 1`; no probe key is in the build. Probe
    // keys whose bloom test passes by chance find no tuple, and must not
    // read the summary after their slot's last tuple.
    let tas = TestAllocatorState::new();
    let spec = SummarySpec::new(CompareOp::Ne, 8, false).unwrap();
    for isa in isas() {
        for bits in [0, 2] {
            let set = summary_set(&tas, KeyShape::Fixed(8), KeyKind::Bytes, bits, spec, isa);
            build_summary(&set, &[(u64_keys(0..20_000), vec![0; 20_000])]);
            let batch = Batch::of(set.shape(), &u64_keys(1 << 40..(1 << 40) + 20_000));
            let values = vec![1; 20_000];
            assert!(
                probe(&set, &batch.keys(), &values, ProbeMode::Semi).is_empty(),
                "{} bits={bits}",
                isa.name()
            );
        }
    }
}

#[test]
fn null_build_keys_summarize_like_any_key() {
    let tas = TestAllocatorState::new();
    for width in [1usize, 2, 4, 8] {
        let null_key = type_min(width);
        let spec = SummarySpec::new(CompareOp::Lt, 8, true).unwrap();
        for kind in [KeyKind::Bytes, KeyKind::Integer] {
            let shape = KeyShape::Fixed(width as u32);
            let set = summary_set(&tas, shape, kind, 0, spec, Isa::detect());
            build_summary(
                &set,
                &[(int_keys(width, [null_key, null_key, 3]), vec![10, 5, 1])],
            );
            let probe_keys = int_keys(width, [null_key, null_key, 3, 4]);
            let batch = Batch::of(shape, &probe_keys);
            assert_eq!(
                probe(&set, &batch.keys(), &[6, 5, 2, 100], ProbeMode::Semi),
                [0, 2],
                "width={width} {kind:?}"
            );
        }
    }
}

#[test]
fn null_only_build_is_dense() {
    // An all-NULL key column: the DENSE range is empty, the NULL key has
    // its own summary.
    let tas = TestAllocatorState::new();
    let spec = SummarySpec::new(CompareOp::Gt, 4, true).unwrap();
    for isa in isas() {
        for width in [1usize, 2, 4, 8] {
            let null = type_min(width);
            let shape = KeyShape::Fixed(width as u32);
            let set = summary_set(&tas, shape, KeyKind::Integer, 1, spec, isa);
            let model = build_summary(&set, &[(int_keys(width, [null; 3]), vec![1, 7, 3])]);
            assert_eq!(set.representation(), Some(Representation::Dense));
            let probe_keys = int_keys(width, [null, null, 0, null + 1]);
            let probe_values = [6, 7, 0, 0];
            let batch = Batch::of(shape, &probe_keys);
            let semi = probe(&set, &batch.keys(), &probe_values, ProbeMode::Semi);
            assert_eq!(semi, [0], "{} width={width}", isa.name());
            assert_eq!(
                semi,
                expected_semi(&model, &spec, &probe_keys, &probe_values, None)
            );
        }
    }
}

#[test]
fn large_sets_match_the_model() {
    // Past the prefetch thresholds: 2^15 keys for UNCHAINED, 256 KiB of
    // summaries for DENSE.
    let tas = TestAllocatorState::new();
    let keys = u64_keys((0..80_000).map(|v| v % 40_000));
    let values: Vec<i64> = (0..80_000).map(|v| v % 13 - 6).collect();
    let probe_keys = u64_keys((0..30_000).map(|v| v * 3 % 50_000));
    let probe_values: Vec<i64> = (0..30_000).map(|v| v % 15 - 7).collect();
    for op in [CompareOp::Ne, CompareOp::Ge] {
        let spec = SummarySpec::new(op, 8, true).unwrap();
        for isa in isas() {
            for (kind, representation) in [
                (KeyKind::Bytes, Representation::Unchained),
                (KeyKind::Integer, Representation::Dense),
            ] {
                let set = summary_set(&tas, KeyShape::Fixed(8), kind, 2, spec, isa);
                let model = build_summary(
                    &set,
                    &[
                        (keys[..40_000].to_vec(), values[..40_000].to_vec()),
                        (keys[40_000..].to_vec(), values[40_000..].to_vec()),
                    ],
                );
                assert_eq!(set.representation(), Some(representation));
                let batch = Batch::of(set.shape(), &probe_keys);
                let semi = expected_semi(&model, &spec, &probe_keys, &probe_values, None);
                assert_eq!(
                    probe(&set, &batch.keys(), &probe_values, ProbeMode::Semi),
                    semi,
                    "{} {op:?} {representation:?}",
                    isa.name()
                );
            }
        }
    }
}

#[test]
fn empty_build_passes_nothing() {
    let tas = TestAllocatorState::new();
    for op in OPS {
        let spec = SummarySpec::new(op, 8, false).unwrap();
        for kind in [KeyKind::Bytes, KeyKind::Integer] {
            let set = summary_set(&tas, KeyShape::Fixed(8), kind, 1, spec, Isa::detect());
            build_summary(&set, &[]);
            let batch = Batch::of(set.shape(), &u64_keys([0, 1]));
            let values = [0, i64::MIN];
            assert!(probe(&set, &batch.keys(), &values, ProbeMode::Semi).is_empty());
            assert_eq!(probe(&set, &batch.keys(), &values, ProbeMode::Anti), [0, 1]);
            let empty = Batch::of(set.shape(), &[]);
            assert!(probe(&set, &empty.keys(), &[], ProbeMode::Anti).is_empty());
        }
    }
}

// ---------------------------------------------------------------------------
// Representation
// ---------------------------------------------------------------------------

#[test]
fn dense_summary_rule() {
    let spec = SummarySpec::new(CompareOp::Lt, 4, true).unwrap();
    let entries = |b: &Basis, w: usize| dense::dense_entries(b, w, Content::Summary(spec));
    assert_eq!(entries(&basis(0, 0, 0, false), 8), None);
    // One row: 16 * 3 <= 33.
    assert_eq!(entries(&basis(1, 0, 0, false), 8), None);
    assert_eq!(entries(&basis(2, 0, 0, false), 8), Some(3));
    assert_eq!(entries(&basis(1, i64::MAX, i64::MIN, true), 8), Some(2));
    // 100 rows of 8-byte keys: 16 * (span + 2) <= 3300, so span <= 204.
    assert_eq!(entries(&basis(100, 0, 203, false), 8), Some(206));
    assert_eq!(entries(&basis(100, 0, 204, false), 8), None);
    // 1-byte keys: 16 * (span + 2) <= 2600, so span <= 160.
    assert_eq!(entries(&basis(100, -80, 79, true), 1), Some(162));
    assert_eq!(entries(&basis(100, -80, 80, true), 1), None);
    assert_eq!(
        entries(&basis(u64::MAX, i64::MIN + 1, i64::MAX, true), 8),
        None
    );
}

#[test]
fn dense_summaries_at_the_boundary_match_unchained() {
    let tas = TestAllocatorState::new();
    // 100 rows over keys 0..=203 or 0..=204: just DENSE, just UNCHAINED.
    for (max, representation) in [
        (203i64, Representation::Dense),
        (204, Representation::Unchained),
    ] {
        let mut keys: Vec<i64> = (0..98).map(|v| v * 2).collect();
        keys.extend([0, max]);
        let values: Vec<i64> = (0..100).map(|v| v % 9 - 4).collect();
        let keys = int_keys(8, keys);
        for op in OPS {
            let spec = SummarySpec::new(op, 8, true).unwrap();
            for isa in isas() {
                let set = summary_set(&tas, KeyShape::Fixed(8), KeyKind::Integer, 2, spec, isa);
                let model = build_summary(&set, &[(keys.clone(), values.clone())]);
                assert_eq!(set.representation(), Some(representation));
                let probe_keys = int_keys(8, (-2..max + 3).flat_map(|k| [k, k]));
                let probe_values: Vec<i64> =
                    (0..probe_keys.len() as i64).map(|v| v % 7 - 3).collect();
                let batch = Batch::of(set.shape(), &probe_keys);
                let semi = expected_semi(&model, &spec, &probe_keys, &probe_values, None);
                assert_eq!(
                    probe(&set, &batch.keys(), &probe_values, ProbeMode::Semi),
                    semi,
                    "{} {op:?} max={max}",
                    isa.name()
                );
            }
        }
    }
}

#[test]
fn tiers_match_the_scalar_oracle() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    for shape in [4, 8, 16, 0].map(|w| KeyShape::from_width(w).unwrap()) {
        let build_keys: Vec<Vec<u8>> = (0..3_000).map(|_| random_key(&mut rng, shape, 9)).collect();
        let build_values: Vec<i64> = (0..3_000).map(|_| rng.random_range(-50..50)).collect();
        let probe_keys: Vec<Vec<u8>> = (0..2_000).map(|_| random_key(&mut rng, shape, 9)).collect();
        let probe_values: Vec<i64> = (0..2_000).map(|_| rng.random_range(-60..60)).collect();
        let batch = Batch::of(shape, &probe_keys);
        for op in OPS {
            let spec = SummarySpec::new(op, 2, false).unwrap();
            let run = |isa| {
                let set = summary_set(&tas, shape, KeyKind::Bytes, 2, spec, isa);
                build_summary(&set, &[(build_keys.clone(), build_values.clone())]);
                probe(&set, &batch.keys(), &probe_values, ProbeMode::Semi)
            };
            let oracle = run(Isa::Scalar);
            for isa in isas() {
                assert_eq!(run(isa), oracle, "{} {shape:?} {op:?}", isa.name());
            }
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
    assert_eq!(
        message(CompareOp::from_i32(5).unwrap_err()),
        "invalid comparison operator [op=5]"
    );
    assert_eq!(
        message(CompareOp::from_i32(-1).unwrap_err()),
        "invalid comparison operator [op=-1]"
    );
    for (code, op) in OPS.into_iter().enumerate() {
        assert_eq!(CompareOp::from_i32(code as i32).unwrap(), op);
        assert_eq!(op as i32, code as i32);
    }
    for width in [0, 3, 16] {
        assert_eq!(
            message(SummarySpec::new(CompareOp::Lt, width, true).unwrap_err()),
            format!("summary values must be 1, 2, 4 or 8 bytes wide [width={width}]")
        );
    }
    let spec = SummarySpec::new(CompareOp::Lt, 4, true).unwrap();
    let set = summary_set(
        &tas,
        KeyShape::Fixed(8),
        KeyKind::Bytes,
        0,
        spec,
        Isa::detect(),
    );
    let batch = Batch::of(set.shape(), &u64_keys([1, 2, 3]));
    let keys = batch.keys();
    let values = value_bytes(4, &[5, 6, 7]);
    let column = keys.column(&values, 4).unwrap();
    let mut out = vec![0i32; 3];

    let mut lane = set.new_lane().unwrap();
    let wide = value_bytes(8, &[5, 6, 7]);
    assert_eq!(
        message(lane.collect_payload(&keys, &keys.column(&wide, 8).unwrap()).unwrap_err()),
        "payload column does not match the key set and batch [width=8, expectedWidth=4, rows=3, batchRows=3]"
    );
    lane.collect_payload(&keys, &column).unwrap();
    assert_eq!(
        message(
            set.probe_summary(&keys, &column, ProbeMode::Semi, &mut out)
                .unwrap_err()
        ),
        "key set is probed before all its partitions are finalized"
    );
    set.finalize_partition(0, &[&lane]).unwrap();

    assert_eq!(
        message(set.probe(&keys, ProbeMode::Semi, &mut out).unwrap_err()),
        "the call needs a key set of keys"
    );
    let mut cursor = RowCursor::default();
    let (mut rows, mut refs) = ([0i32; 2], [0u64; 2]);
    assert_eq!(
        message(
            set.probe_rows(&keys, &mut cursor, None, &mut rows, &mut refs)
                .unwrap_err()
        ),
        "the call needs a key set of row references"
    );
    assert_eq!(
        message(
            set.probe_summary(&keys, &keys.column(&wide, 8).unwrap(), ProbeMode::Semi, &mut out)
                .unwrap_err()
        ),
        "probe value column does not match the key set and batch [width=8, expectedWidth=4, rows=3, batchRows=3]"
    );
    let other = Batch::of(set.shape(), &u64_keys([1, 2]));
    let short = value_bytes(4, &[5, 6]);
    assert_eq!(
        message(
            set.probe_summary(&keys, &other.keys().column(&short, 4).unwrap(), ProbeMode::Semi, &mut out)
                .unwrap_err()
        ),
        "probe value column does not match the key set and batch [width=4, expectedWidth=4, rows=2, batchRows=3]"
    );
    assert_eq!(
        message(
            set.probe_summary(&keys, &column, ProbeMode::Semi, &mut out[..2])
                .unwrap_err()
        ),
        "probe output is shorter than the batch [rows=3, capacity=2]"
    );
    let narrow = Batch::of(KeyShape::Fixed(4), &int_keys(4, [1]));
    let one = value_bytes(4, &[1]);
    assert_eq!(
        message(
            set.probe_summary(
                &narrow.keys(),
                &narrow.keys().column(&one, 4).unwrap(),
                ProbeMode::Semi,
                &mut out
            )
            .unwrap_err()
        ),
        "key batch width does not match the key set [expected=8, actual=4]"
    );
    // The set still works: build values 5, 6, 7 under keys 1, 2, 3.
    let n = set
        .probe_summary(
            &keys,
            &keys.column(&value_bytes(4, &[6, 6, 7]), 4).unwrap(),
            ProbeMode::Semi,
            &mut out,
        )
        .unwrap();
    assert_eq!(&out[..n], [0]);
}

#[test]
fn memory_accounting_is_exact_and_released() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    let spec = SummarySpec::new(CompareOp::Gt, 8, true).unwrap();
    for (kind, representation) in [
        (KeyKind::Bytes, Representation::Unchained),
        (KeyKind::Integer, Representation::Dense),
    ] {
        {
            let set = summary_set(&tas, KeyShape::Fixed(8), kind, 3, spec, Isa::detect());
            let base = set.memory_used();
            assert_eq!(base, tas.tracker_used());
            let mut lane = set.new_lane().unwrap();
            let keys = u64_keys((0..6_000).map(|v| v / 3));
            let values: Vec<i64> = (0..6_000).collect();
            collect_values(&mut lane, set.shape(), 8, &keys, &values);
            assert_eq!(base + lane.memory_used(), tas.tracker_used());
            let refs = [&lane];
            for partition in 0..set.partition_count() {
                set.finalize_partition(partition, &refs).unwrap();
            }
            drop(lane);
            assert_eq!(set.representation(), Some(representation));
            assert_eq!(set.distinct_count(), 2_000);
            assert!(set.memory_used() > base);
            assert_eq!(set.memory_used(), tas.tracker_used());
            let batch = Batch::of(set.shape(), &u64_keys(0..3_000));
            let probe_values = value_bytes(8, &(0..3_000).map(|v| v * 3).collect::<Vec<_>>());
            let column = batch.keys().column(&probe_values, 8).unwrap();
            let mut out = vec![0i32; 3_000];
            let (mallocs, reallocs) = (tas.malloc_count(), tas.realloc_count());
            let n = set
                .probe_summary(&batch.keys(), &column, ProbeMode::Semi, &mut out)
                .unwrap();
            // A probe allocates nothing.
            assert_eq!(
                (tas.malloc_count(), tas.realloc_count()),
                (mallocs, reallocs)
            );
            // Key k holds 3k..3k+2, so max 3k + 2 > 3k for every k < 2000.
            assert_eq!(&out[..n], (0..2_000).collect::<Vec<i32>>());
        }
        assert_eq!(tas.tracker_used(), 0);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn memory_limit_during_finalize_leaves_partition_retryable() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    let spec = SummarySpec::new(CompareOp::Le, 8, true).unwrap();
    for kind in [KeyKind::Bytes, KeyKind::Integer] {
        {
            let set = summary_set(&tas, KeyShape::Fixed(8), kind, 0, spec, Isa::detect());
            let mut lane = set.new_lane().unwrap();
            let keys = u64_keys((0..50_000).map(|v| v / 2));
            let values: Vec<i64> = (0..50_000).map(|v| v % 11).collect();
            collect_values(&mut lane, set.shape(), 8, &keys, &values);
            let before = tas.tracker_used();
            tas.set_tracker_limit(before + 4096);
            let err = set.finalize_partition(0, &[&lane]).unwrap_err();
            assert!(err.is_out_of_memory(), "{kind:?}");
            assert!(!set.is_finalized());
            assert_eq!(tas.tracker_used(), before);

            tas.set_tracker_limit(0);
            set.finalize_partition(0, &[&lane]).unwrap();
            drop(lane);
            let mut model = Model::new();
            for (key, &value) in keys.iter().zip(&values) {
                model.entry(key.clone()).or_default().push(value);
            }
            let probe_keys = u64_keys(24_990..25_010);
            let probe_values: Vec<i64> = (0..20).map(|v| v % 12).collect();
            let batch = Batch::of(set.shape(), &probe_keys);
            assert_eq!(
                probe(&set, &batch.keys(), &probe_values, ProbeMode::Semi),
                expected_semi(&model, &spec, &probe_keys, &probe_values, None)
            );
        }
        assert_eq!(tas.tracker_used(), 0);
    }
}

#[test]
fn concurrent_probes() {
    const THREADS: usize = 8;
    let tas = TestAllocatorState::new();
    let spec = SummarySpec::new(CompareOp::Ne, 4, true).unwrap();
    for kind in [KeyKind::Bytes, KeyKind::Integer] {
        let set = summary_set(&tas, KeyShape::Fixed(8), kind, 4, spec, Isa::detect());
        let per_lane: Vec<(Vec<Vec<u8>>, Vec<i64>)> = (0..3u64)
            .map(|lane| {
                let keys = u64_keys((0..20_000u64).map(|v| v * 3 % 7_000 + lane));
                let values = (0..20_000i64).map(|v| v % 3 * (lane as i64)).collect();
                (keys, values)
            })
            .collect();
        let model = build_summary(&set, &per_lane);
        let barrier = Barrier::new(THREADS);
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let (set, model, barrier) = (&set, &model, &barrier);
                scope.spawn(move || {
                    let probe_keys = u64_keys(thread as u64 * 500..thread as u64 * 500 + 3_000);
                    let probe_values: Vec<i64> = (0..3_000).map(|v| v % 4).collect();
                    let semi = expected_semi(model, &spec, &probe_keys, &probe_values, None);
                    let anti = complement(&semi, probe_keys.len());
                    let batch = Batch::of(set.shape(), &probe_keys);
                    barrier.wait();
                    for _ in 0..5 {
                        assert_eq!(
                            probe(set, &batch.keys(), &probe_values, ProbeMode::Semi),
                            semi
                        );
                        assert_eq!(
                            probe(set, &batch.keys(), &probe_values, ProbeMode::Anti),
                            anti
                        );
                    }
                });
            }
        });
    }
}
