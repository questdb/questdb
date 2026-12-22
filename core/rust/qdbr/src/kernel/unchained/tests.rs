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

//! Tests of the SEMI/ANTI key set. Expected results come from a
//! `std::collections::HashSet` model of the build keys, never from the code
//! under test.

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::error::KernelErrorKind;
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::HashSet;
use std::sync::atomic::AtomicUsize;
use std::sync::Barrier;

/// Rows per collect call in tests: not a multiple of [`CHUNK`], so batches
/// end mid-chunk.
pub(super) const TEST_BATCH_ROWS: usize = 1000;

/// One batch's memory, in the layout [`Keys`] borrows.
pub(super) enum Batch {
    Fixed { data: Vec<u8>, width: u32 },
    Var { data: Vec<u8>, offsets: Vec<u32> },
}

impl Batch {
    pub(super) fn of(shape: KeyShape, keys: &[Vec<u8>]) -> Self {
        match shape {
            KeyShape::Fixed(width) => {
                assert!(keys.iter().all(|key| key.len() == width as usize));
                Batch::Fixed { data: keys.concat(), width }
            }
            KeyShape::Var => {
                let mut offsets = vec![0u32];
                let mut data = Vec::new();
                for key in keys {
                    data.extend_from_slice(key);
                    offsets.push(data.len() as u32);
                }
                Batch::Var { data, offsets }
            }
        }
    }

    pub(super) fn keys(&self) -> Keys<'_> {
        match self {
            Batch::Fixed { data, width } => Keys::fixed(data, *width).unwrap(),
            Batch::Var { data, offsets } => Keys::var(data, offsets).unwrap(),
        }
    }
}

pub(super) fn u64_keys(values: impl IntoIterator<Item = u64>) -> Vec<Vec<u8>> {
    values
        .into_iter()
        .map(|v| v.to_le_bytes().to_vec())
        .collect()
}

fn collect_all(lane: &mut Lane, shape: KeyShape, keys: &[Vec<u8>]) {
    for chunk in keys.chunks(TEST_BATCH_ROWS) {
        let batch = Batch::of(shape, chunk);
        lane.collect(&batch.keys()).unwrap();
    }
}

fn finalize_all(set: &KeySet, lanes: &[Lane]) {
    let refs: Vec<&Lane> = lanes.iter().collect();
    for partition in 0..set.partition_count() {
        set.finalize_partition(partition, &refs).unwrap();
    }
    assert!(set.is_finalized());
}

/// Builds a set from one key list per lane, serially.
fn build(set: &KeySet, per_lane: &[Vec<Vec<u8>>]) {
    let mut lanes = Vec::new();
    for keys in per_lane {
        let mut lane = set.new_lane().unwrap();
        collect_all(&mut lane, set.shape(), keys);
        lanes.push(lane);
    }
    finalize_all(set, &lanes);
}

/// A set of byte keys, so UNCHAINED, on this CPU's best tier.
fn new_set(tas: &TestAllocatorState, shape: KeyShape, partition_bits: u32) -> KeySet {
    new_set_on(tas, shape, KeyKind::Bytes, partition_bits, Isa::detect())
}

fn new_set_on(
    tas: &TestAllocatorState,
    shape: KeyShape,
    kind: KeyKind,
    partition_bits: u32,
    isa: Isa,
) -> KeySet {
    let set = KeySet::with_partition_bits(
        tas.allocator(),
        Content::Keys,
        shape,
        kind,
        partition_bits,
        isa,
    )
    .unwrap();
    assert_eq!(set.isa(), isa);
    set
}

/// Every tier this CPU runs, the scalar oracle included.
pub(super) fn isas() -> Vec<Isa> {
    Isa::ALL
        .iter()
        .copied()
        .filter(|isa| isa.is_supported())
        .collect()
}

fn probe_rows(set: &KeySet, keys: &Keys<'_>, mode: ProbeMode) -> Vec<i32> {
    let mut out = vec![-7; keys.count()];
    let rows = set.probe(keys, mode, &mut out).unwrap();
    out.truncate(rows);
    out
}

fn probe(set: &KeySet, keys: &[Vec<u8>], mode: ProbeMode) -> Vec<i32> {
    let batch = Batch::of(set.shape(), keys);
    probe_rows(set, &batch.keys(), mode)
}

fn expected(model: &HashSet<Vec<u8>>, keys: &[Vec<u8>], mode: ProbeMode) -> Vec<i32> {
    keys.iter()
        .enumerate()
        .filter(|(_, key)| model.contains(*key) == (mode == ProbeMode::Semi))
        .map(|(row, _)| row as i32)
        .collect()
}

fn assert_probes(set: &KeySet, model: &HashSet<Vec<u8>>, keys: &[Vec<u8>]) {
    for mode in [ProbeMode::Semi, ProbeMode::Anti] {
        assert_eq!(
            probe(set, keys, mode),
            expected(model, keys, mode),
            "{mode:?}"
        );
    }
}

/// Every pair of `a` and `b`.
pub(super) fn pairs<A: Copy, B: Copy>(a: &[A], b: &[B]) -> Vec<(A, B)> {
    a.iter()
        .flat_map(|&x| b.iter().map(move |&y| (x, y)))
        .collect()
}

/// Every triple of `a`, `b` and `c`.
pub(super) fn triples<A: Copy, B: Copy, C: Copy>(a: &[A], b: &[B], c: &[C]) -> Vec<(A, B, C)> {
    pairs(a, b)
        .into_iter()
        .flat_map(|(x, y)| c.iter().map(move |&z| (x, y, z)))
        .collect()
}

pub(super) fn random_key(rng: &mut StdRng, shape: KeyShape, alphabet: u8) -> Vec<u8> {
    let len = match shape {
        KeyShape::Fixed(width) => width as usize,
        KeyShape::Var => rng.random_range(0..24),
    };
    (0..len).map(|_| rng.random_range(0..alphabet)).collect()
}

// ---------------------------------------------------------------------------
// Shapes and sizes
// ---------------------------------------------------------------------------

#[test]
fn empty_build_matches_nothing() {
    let tas = TestAllocatorState::new();
    for (isa, (shape, bits), kind) in triples(
        &isas(),
        &[
            (KeyShape::Fixed(8), 0),
            (KeyShape::Fixed(8), 3),
            (KeyShape::Var, 2),
        ],
        &[KeyKind::Bytes, KeyKind::Integer],
    ) {
        if kind == KeyKind::Integer && shape == KeyShape::Var {
            continue;
        }
        let set = new_set_on(&tas, shape, kind, bits, isa);
        // One lane that collected nothing, and no lane at all, are both
        // empty builds.
        if bits == 0 {
            build(&set, &[vec![]]);
        } else {
            build(&set, &[]);
        }
        assert_eq!(set.distinct_count(), 0);
        // An empty build stays UNCHAINED: there is no range to cover.
        assert_eq!(set.representation(), Some(Representation::Unchained));
        let keys = match shape {
            KeyShape::Fixed(_) => u64_keys([0, 1, u64::MAX]),
            KeyShape::Var => vec![b"".to_vec(), b"a".to_vec(), vec![0]],
        };
        assert_eq!(probe(&set, &keys, ProbeMode::Semi), Vec::<i32>::new());
        assert_eq!(probe(&set, &keys, ProbeMode::Anti), vec![0, 1, 2]);
        // An empty probe batch.
        assert_eq!(probe(&set, &[], ProbeMode::Anti), Vec::<i32>::new());
    }
}

#[test]
fn single_key() {
    let tas = TestAllocatorState::new();
    for isa in isas() {
        for (kind, representation) in [
            (KeyKind::Bytes, Representation::Unchained),
            (KeyKind::Integer, Representation::Dense),
        ] {
            let set = new_set_on(&tas, KeyShape::Fixed(8), kind, 0, isa);
            build(&set, &[u64_keys([42])]);
            assert_eq!(set.distinct_count(), 1);
            assert_eq!(set.representation(), Some(representation));
            let keys = u64_keys([41, 42, 43, 42, 42 + 64, 42u64.wrapping_sub(64)]);
            assert_eq!(probe(&set, &keys, ProbeMode::Semi), vec![1, 3], "{isa:?}");
            assert_eq!(
                probe(&set, &keys, ProbeMode::Anti),
                vec![0, 2, 4, 5],
                "{isa:?}"
            );
        }
    }
}

#[test]
fn duplicates_across_lanes_and_partitions() {
    let tas = TestAllocatorState::new();
    for (isa, bits) in pairs(&isas(), &[0, 4]) {
        let set = new_set_on(&tas, KeyShape::Fixed(8), KeyKind::Bytes, bits, isa);
        // Four lanes over overlapping ranges, each key repeated in its lane.
        let per_lane: Vec<Vec<Vec<u8>>> = (0..4u64)
            .map(|lane| {
                let range = lane * 500..lane * 500 + 1000;
                u64_keys(range.clone().chain(range.rev()))
            })
            .collect();
        build(&set, &per_lane);
        assert_eq!(set.distinct_count(), 2500);
        let model: HashSet<Vec<u8>> = per_lane.iter().flatten().cloned().collect();
        assert_probes(&set, &model, &u64_keys(0..3000));
    }
}

#[test]
fn fixed_widths_and_partition_counts() {
    let tas = TestAllocatorState::new();
    let mut rng = StdRng::seed_from_u64(7);
    for width in [1u32, 2, 3, 4, 7, 8, 9, 13, 16, 24, 31, 32, 33, 63, 64] {
        for (isa, bits) in pairs(&isas(), &[0, 3]) {
            let shape = KeyShape::Fixed(width);
            let set = new_set_on(&tas, shape, KeyKind::Bytes, bits, isa);
            // A small alphabet makes duplicates and keys that differ in one
            // byte frequent.
            let build_keys: Vec<Vec<u8>> =
                (0..3000).map(|_| random_key(&mut rng, shape, 4)).collect();
            let model: HashSet<Vec<u8>> = build_keys.iter().cloned().collect();
            build(
                &set,
                &[build_keys[..1500].to_vec(), build_keys[1500..].to_vec()],
            );
            assert_eq!(set.distinct_count(), model.len() as u64, "width {width}");
            let probe_keys: Vec<Vec<u8>> =
                (0..3000).map(|_| random_key(&mut rng, shape, 4)).collect();
            assert_probes(&set, &model, &probe_keys);
            assert_probes(&set, &model, &build_keys);
        }
    }
}

#[test]
fn keys_differing_only_in_last_byte() {
    let tas = TestAllocatorState::new();
    for shape in [
        KeyShape::Fixed(4),
        KeyShape::Fixed(8),
        KeyShape::Fixed(13),
        KeyShape::Fixed(16),
        KeyShape::Fixed(32),
        KeyShape::Fixed(64),
        KeyShape::Var,
    ] {
        let width = match shape {
            KeyShape::Fixed(width) => width as usize,
            KeyShape::Var => 40,
        };
        let key_with_last = |last: u8| {
            let mut key = vec![0xAB; width];
            key[width - 1] = last;
            key
        };
        for isa in isas() {
            let set = new_set_on(&tas, shape, KeyKind::Bytes, 2, isa);
            let build_keys: Vec<Vec<u8>> = (0..=255u8).step_by(2).map(key_with_last).collect();
            build(&set, std::slice::from_ref(&build_keys));
            assert_eq!(set.distinct_count(), 128);
            let probe_keys: Vec<Vec<u8>> = (0..=255u8).map(key_with_last).collect();
            let even: Vec<i32> = (0..256).step_by(2).collect();
            let odd: Vec<i32> = (1..256).step_by(2).collect();
            assert_eq!(
                probe(&set, &probe_keys, ProbeMode::Semi),
                even,
                "{shape:?} {isa:?}"
            );
            assert_eq!(
                probe(&set, &probe_keys, ProbeMode::Anti),
                odd,
                "{shape:?} {isa:?}"
            );
        }
    }
}

#[test]
fn null_sentinels_are_ordinary_keys() {
    // INT NULL and LONG NULL match themselves: the batch engine's join-key
    // semantics are byte equality.
    let tas = TestAllocatorState::new();
    for (isa, kind) in pairs(&isas(), &[KeyKind::Bytes, KeyKind::Integer]) {
        let set = new_set_on(&tas, KeyShape::Fixed(8), kind, 0, isa);
        build(&set, &[u64_keys([i64::MIN as u64, 0])]);
        let keys = u64_keys([i64::MIN as u64, i64::MIN as u64 + 1, 0, u64::MAX]);
        assert_eq!(probe(&set, &keys, ProbeMode::Semi), vec![0, 2]);
        assert_eq!(set.distinct_count(), 2);

        let set = new_set_on(&tas, KeyShape::Fixed(4), kind, 0, isa);
        build(&set, &[vec![i32::MIN.to_le_bytes().to_vec()]]);
        let keys = vec![
            i32::MIN.to_le_bytes().to_vec(),
            (i32::MIN + 1).to_le_bytes().to_vec(),
            0i32.to_le_bytes().to_vec(),
        ];
        assert_eq!(probe(&set, &keys, ProbeMode::Semi), vec![0]);
        assert_eq!(probe(&set, &keys, ProbeMode::Anti), vec![1, 2]);
        assert_eq!(set.distinct_count(), 1);
    }
}

#[test]
fn var_keys_empty_vs_absent() {
    let tas = TestAllocatorState::new();
    let probe_keys = vec![
        b"".to_vec(),
        b"a".to_vec(),
        b"b".to_vec(),
        vec![0],
        vec![0, 0],
    ];

    let set = new_set(&tas, KeyShape::Var, 0);
    build(&set, &[vec![b"".to_vec(), b"a".to_vec(), b"".to_vec()]]);
    assert_eq!(set.distinct_count(), 2);
    assert_eq!(probe(&set, &probe_keys, ProbeMode::Semi), vec![0, 1]);
    assert_eq!(probe(&set, &probe_keys, ProbeMode::Anti), vec![2, 3, 4]);

    // Without the empty key in the build, the empty key does not match.
    let set = new_set(&tas, KeyShape::Var, 0);
    build(&set, &[vec![vec![0], b"a".to_vec()]]);
    assert_eq!(probe(&set, &probe_keys, ProbeMode::Semi), vec![1, 3]);
    assert_eq!(probe(&set, &probe_keys, ProbeMode::Anti), vec![0, 2, 4]);
}

#[test]
fn var_keys_long_and_multi_byte() {
    let tas = TestAllocatorState::new();
    let long_a = vec![b'x'; 100_000];
    let mut long_b = long_a.clone();
    long_b[99_999] = b'y';
    let utf8 = "\u{1F600} questdb \u{00E9}".as_bytes().to_vec();
    let set = new_set(&tas, KeyShape::Var, 1);
    build(&set, &[vec![long_a.clone(), utf8.clone()]]);
    let probe_keys = vec![
        long_b,
        long_a,
        utf8.clone(),
        utf8[..utf8.len() - 1].to_vec(),
    ];
    assert_eq!(probe(&set, &probe_keys, ProbeMode::Semi), vec![1, 2]);
    assert_eq!(probe(&set, &probe_keys, ProbeMode::Anti), vec![0, 3]);
}

#[test]
fn row_mapping_in_collect_and_probe() {
    let tas = TestAllocatorState::new();
    for (isa, (shape, kind)) in pairs(
        &isas(),
        &[
            (KeyShape::Fixed(8), KeyKind::Bytes),
            (KeyShape::Fixed(8), KeyKind::Integer),
            (KeyShape::Fixed(16), KeyKind::Bytes),
            (KeyShape::Var, KeyKind::Bytes),
        ],
    ) {
        let all: Vec<Vec<u8>> = match shape {
            KeyShape::Fixed(8) => u64_keys(100..110),
            KeyShape::Fixed(_) => (100..110u128).map(|v| v.to_le_bytes().to_vec()).collect(),
            KeyShape::Var => (100..110)
                .map(|v: u32| v.to_string().into_bytes())
                .collect(),
        };
        let batch = Batch::of(shape, &all);
        let set = new_set_on(&tas, shape, kind, 1, isa);
        let mut lane = set.new_lane().unwrap();
        // Build only keys 1, 3 and 9 of the vector, with a repeat.
        let build_rows = [9, 1, 3, 9];
        lane.collect(&batch.keys().with_rows(&build_rows).unwrap())
            .unwrap();
        assert_eq!(lane.row_count(), 4);
        finalize_all(&set, &[lane]);
        assert_eq!(set.distinct_count(), 3);

        // Probe rows read keys 3, 4, 9, 0, 1, 1: output is row indexes.
        let probe_rows_map = [3, 4, 9, 0, 1, 1];
        let keys = batch.keys().with_rows(&probe_rows_map).unwrap();
        assert_eq!(probe_rows(&set, &keys, ProbeMode::Semi), vec![0, 2, 4, 5]);
        assert_eq!(probe_rows(&set, &keys, ProbeMode::Anti), vec![1, 3]);
    }
}

#[test]
fn bad_row_mapping_is_an_error() {
    let tas = TestAllocatorState::new();
    let set = new_set(&tas, KeyShape::Fixed(8), 0);
    let batch = Batch::of(set.shape(), &u64_keys(0..4));
    let mut lane = set.new_lane().unwrap();
    for (rows, message) in [
        ([0, -1], "[row=1, key=-1, keyCount=4]"),
        ([0, 4], "[row=1, key=4, keyCount=4]"),
        ([i32::MIN, 0], "[row=0, key=-2147483648, keyCount=4]"),
    ] {
        let keys = batch.keys().with_rows(&rows).unwrap();
        let err = lane.collect(&keys).unwrap_err();
        assert!(matches!(err.kind(), KernelErrorKind::InvalidArgument));
        assert_eq!(
            err.message(),
            format!("row mapping points outside the key batch {message}")
        );
    }
    // Collect reads a whole chunk before appending any of it, so the lane
    // holds none of the bad batches' rows, and stays usable.
    assert_eq!(lane.row_count(), 0);
    lane.collect(&batch.keys()).unwrap();
    finalize_all(&set, &[lane]);
    let keys = batch.keys().with_rows(&[1, 7]).unwrap();
    let mut out = [0; 2];
    let err = set.probe(&keys, ProbeMode::Semi, &mut out).unwrap_err();
    assert_eq!(
        err.message(),
        "row mapping points outside the key batch [row=1, key=7, keyCount=4]"
    );
}

#[test]
fn bad_var_spans_are_an_error() {
    let tas = TestAllocatorState::new();
    let set = new_set(&tas, KeyShape::Var, 0);
    let data = b"abcdef";
    let offsets = [0u32, 3, 2, 6];
    let keys = Keys::var(data, &offsets).unwrap();
    let mut lane = set.new_lane().unwrap();
    let err = lane.collect(&keys).unwrap_err();
    assert_eq!(
        err.message(),
        "key bytes outside the key batch [key=1, start=3, end=2, size=6]"
    );
    finalize_all(&set, &[lane]);
    let offsets = [0u32, 3, 9];
    let keys = Keys::var(data, &offsets).unwrap();
    let mut out = [0; 2];
    assert!(set.probe(&keys, ProbeMode::Anti, &mut out).is_err());
}

#[test]
fn many_distinct_keys_grow_the_scratch_set_and_prefetch() {
    // One partition with more distinct keys than the scratch set's initial
    // capacity holds at half load, and enough keys to switch on prefetching.
    let tas = TestAllocatorState::new();
    for (isa, shape) in pairs(
        &isas(),
        &[KeyShape::Fixed(8), KeyShape::Fixed(4), KeyShape::Var],
    ) {
        let set = new_set_on(&tas, shape, KeyKind::Bytes, 0, isa);
        let encode = |v: u64| match shape {
            KeyShape::Fixed(4) => (v as u32).to_le_bytes().to_vec(),
            KeyShape::Fixed(_) => v.to_le_bytes().to_vec(),
            KeyShape::Var => v.to_string().into_bytes(),
        };
        let build_keys: Vec<Vec<u8>> = (0..100_000u64).map(|v| encode(v * 3)).collect();
        build(&set, &[build_keys.clone(), build_keys[..50_000].to_vec()]);
        assert_eq!(set.distinct_count(), 100_000);
        assert!(set.distinct_count() >= PREFETCH_MIN_KEYS);
        let model: HashSet<Vec<u8>> = build_keys.into_iter().collect();
        let probe_keys: Vec<Vec<u8>> = (0..30_000u64).map(encode).collect();
        assert_probes(&set, &model, &probe_keys);
    }
}

#[test]
fn randomized_against_hash_set() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    for round in 0..40 {
        let shape = match rng.random_range(0..6) {
            0 => KeyShape::Var,
            1 => KeyShape::Fixed(4),
            2 => KeyShape::Fixed(8),
            3 => KeyShape::Fixed(16),
            4 => KeyShape::Fixed(32),
            _ => KeyShape::Fixed(rng.random_range(1..=MAX_KEY_WIDTH)),
        };
        let bits = rng.random_range(0..=5);
        let lane_count = rng.random_range(1..=4);
        let alphabet = rng.random_range(2..=255);
        let isa = isas()[rng.random_range(0..isas().len())];
        let set = new_set_on(&tas, shape, KeyKind::Bytes, bits, isa);
        let mut model = HashSet::new();
        let mut per_lane = Vec::new();
        for _ in 0..lane_count {
            let rows = rng.random_range(0..2_000);
            let keys: Vec<Vec<u8>> = (0..rows)
                .map(|_| random_key(&mut rng, shape, alphabet))
                .collect();
            model.extend(keys.iter().cloned());
            per_lane.push(keys);
        }
        build(&set, &per_lane);
        assert_eq!(set.distinct_count(), model.len() as u64, "round {round}");

        // Probe rows drawn half from the build keys, half random, through a
        // random row mapping.
        let mut pool: Vec<Vec<u8>> = (0..1_500)
            .map(|_| random_key(&mut rng, shape, alphabet))
            .collect();
        pool.extend(model.iter().take(1_500).cloned());
        let batch = Batch::of(shape, &pool);
        let rows: Vec<i32> = (0..rng.random_range(0..3_000))
            .map(|_| rng.random_range(0..pool.len() as i32))
            .collect();
        let keys = batch.keys().with_rows(&rows).unwrap();
        let mapped: Vec<Vec<u8>> = rows.iter().map(|&r| pool[r as usize].clone()).collect();
        for mode in [ProbeMode::Semi, ProbeMode::Anti] {
            assert_eq!(
                probe_rows(&set, &keys, mode),
                expected(&model, &mapped, mode),
                "round {round}, {shape:?}, bits {bits}, {isa:?}, {mode:?}"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Contract violations
// ---------------------------------------------------------------------------

#[test]
fn misuse_is_an_error() {
    let tas = TestAllocatorState::new();
    assert_eq!(
        KeySet::new(
            tas.allocator(),
            Content::Keys,
            65,
            KeyKind::Bytes,
            0,
            1,
            Isa::detect()
        )
        .err()
        .unwrap()
        .message(),
        "invalid key width [width=65, max=64]"
    );
    assert_eq!(
        KeySet::with_partition_bits(
            tas.allocator(),
            Content::Keys,
            KeyShape::Fixed(8),
            KeyKind::Bytes,
            11,
            Isa::detect()
        )
        .err()
        .unwrap()
        .message(),
        "too many partitions [bits=11, max=10]"
    );
    for width in [0, 3, 5, 16, 64] {
        assert_eq!(
            KeySet::new(
                tas.allocator(),
                Content::Keys,
                width,
                KeyKind::Integer,
                0,
                1,
                Isa::detect()
            )
            .err()
            .unwrap()
            .message(),
            format!("integer keys must be 1, 2, 4 or 8 bytes wide [width={width}]")
        );
    }
    for &isa in Isa::ALL {
        let result = KeySet::new(tas.allocator(), Content::Keys, 8, KeyKind::Bytes, 0, 1, isa);
        match result {
            Ok(set) => assert!(isa.is_supported() && set.isa() == isa),
            Err(error) => assert_eq!(
                error.message(),
                format!(
                    "the CPU does not support the instruction set [isa={}]",
                    isa.name()
                )
            ),
        }
    }
    assert_eq!(
        KeyKind::from_i32(2).unwrap_err().message(),
        "invalid key kind [kind=2]"
    );
    assert_eq!(KeyKind::from_i32(0).unwrap(), KeyKind::Bytes);
    assert_eq!(KeyKind::from_i32(1).unwrap(), KeyKind::Integer);
    assert_eq!(
        KeySet::new(
            tas.allocator(),
            Content::Keys,
            8,
            KeyKind::Bytes,
            0,
            1,
            Isa::detect()
        )
        .unwrap()
        .isa(),
        Isa::detect()
    );
    assert_eq!(
        ProbeMode::from_i32(2).unwrap_err().message(),
        "invalid probe mode [mode=2]"
    );
    assert_eq!(ProbeMode::from_i32(0).unwrap(), ProbeMode::Semi);
    assert_eq!(ProbeMode::from_i32(1).unwrap(), ProbeMode::Anti);

    let set = new_set(&tas, KeyShape::Fixed(8), 1);
    let other = new_set(&tas, KeyShape::Fixed(8), 1);
    let batch8 = Batch::of(KeyShape::Fixed(8), &u64_keys([1, 2, 3]));
    let batch4 = Batch::of(KeyShape::Fixed(4), &[vec![1, 2, 3, 4]]);
    let mut lane = set.new_lane().unwrap();
    let foreign = other.new_lane().unwrap();

    // Width mismatch on collect.
    assert_eq!(
        lane.collect(&batch4.keys()).unwrap_err().message(),
        "key batch width does not match the key set [expected=8, actual=4]"
    );
    lane.collect(&batch8.keys()).unwrap();

    // Probe before finalize.
    let mut out = [0; 3];
    assert_eq!(
        set.probe(&batch8.keys(), ProbeMode::Semi, &mut out)
            .unwrap_err()
            .message(),
        "key set is probed before all its partitions are finalized"
    );
    // Partition out of range, foreign lane.
    assert_eq!(
        set.finalize_partition(2, &[&lane]).unwrap_err().message(),
        "partition out of range [partition=2, partitionCount=2]"
    );
    assert_eq!(
        set.finalize_partition(0, &[&lane, &foreign])
            .unwrap_err()
            .message(),
        "lane belongs to another key set"
    );
    // Too many lanes for the scratch set's lane index.
    let crowd = vec![&lane; MAX_LANES + 1];
    assert_eq!(
        set.finalize_partition(0, &crowd).unwrap_err().message(),
        "too many lanes [lanes=65537, max=65536]"
    );
    // Finalize twice.
    set.finalize_partition(0, &[&lane]).unwrap();
    assert_eq!(
        set.finalize_partition(0, &[&lane]).unwrap_err().message(),
        "partition is already finalized [partition=0]"
    );
    // Still not probe-able with one partition left.
    assert!(!set.is_finalized());
    assert!(set
        .probe(&batch8.keys(), ProbeMode::Semi, &mut out)
        .is_err());
    set.finalize_partition(1, &[&lane]).unwrap();
    assert!(set.is_finalized());

    // Output too short, width mismatch on probe.
    let mut short = [0; 2];
    assert_eq!(
        set.probe(&batch8.keys(), ProbeMode::Semi, &mut short)
            .unwrap_err()
            .message(),
        "probe output is shorter than the batch [rows=3, capacity=2]"
    );
    assert!(set
        .probe(&batch4.keys(), ProbeMode::Semi, &mut out)
        .is_err());
    assert_eq!(
        set.probe(&batch8.keys(), ProbeMode::Semi, &mut out)
            .unwrap(),
        3
    );
    assert_eq!(out, [0, 1, 2]);
}

// ---------------------------------------------------------------------------
// Memory
// ---------------------------------------------------------------------------

#[test]
fn memory_accounting_is_exact_and_released() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    {
        let set = new_set(&tas, KeyShape::Var, 3);
        let base = set.memory_used();
        assert_eq!(base, tas.rss_mem_used());
        let mut lane = set.new_lane().unwrap();
        let keys: Vec<Vec<u8>> = (0..5_000u32).map(|v| v.to_string().into_bytes()).collect();
        collect_all(&mut lane, KeyShape::Var, &keys);
        assert_eq!(base + lane.memory_used(), tas.rss_mem_used());
        finalize_all(&set, &[lane]);
        // The lane is gone; the set holds exactly what the allocator counts.
        assert!(set.memory_used() > base);
        assert_eq!(set.memory_used(), tas.rss_mem_used());
        assert_eq!(set.memory_used(), tas.tracker_used());
    }
    assert_eq!(tas.rss_mem_used(), 0);
    assert_eq!(tas.tracker_used(), 0);
}

/// Each build runs under a memory limit of its bound, its lanes and then its
/// finalize calls on threads of their own.
#[test]
fn a_build_stays_within_its_memory_bound() {
    let summary = Content::Summary(SummarySpec::new(CompareOp::Lt, 8, true).unwrap());
    let builds = [
        (0u64, 1usize),
        (1, 1),
        (1_000, 4),
        (70_000, 1),
        (150_000, 4),
    ];
    // Every key once, sparse and, for integer keys, dense; or 8 rows a key.
    let shapes = [
        (8u32, KeyKind::Integer, 1u64, 1u64),
        (8, KeyKind::Integer, 1_000_003, 1),
        (8, KeyKind::Integer, 1_000_003, 8),
        (64, KeyKind::Bytes, 1, 1),
    ];
    for content in [Content::Keys, Content::Rows, summary] {
        for (width, kind, step, duplicates) in shapes {
            for (rows, lane_count) in builds {
                let bound = max_build_bytes(content, width, rows, lane_count as u32);
                let tas = TestAllocatorState::new().with_memory_tracker();
                // Neither the set nor a lane is boxed here.
                let handles = size_of::<KeySet>() + lane_count * size_of::<Lane>();
                tas.set_tracker_limit(bound as usize - handles);
                let set = KeySet::new(
                    tas.allocator(),
                    content,
                    width,
                    kind,
                    rows,
                    lane_count as u32,
                    Isa::detect(),
                )
                .unwrap();
                let collect = |lane_index: usize| {
                    let mut lane = set.new_lane().unwrap();
                    let own: Vec<u64> = (0..rows)
                        .filter(|row| *row as usize % lane_count == lane_index)
                        .collect();
                    for chunk in own.chunks(TEST_BATCH_ROWS) {
                        let mut keys = vec![0u8; chunk.len() * width as usize];
                        for (key, row) in keys.chunks_mut(width as usize).zip(chunk) {
                            key[..8].copy_from_slice(&(row / duplicates * step).to_le_bytes());
                        }
                        let keys = Keys::fixed(&keys, width).unwrap();
                        let payload: Vec<u8> =
                            chunk.iter().flat_map(|row| row.to_le_bytes()).collect();
                        match content {
                            Content::Keys => lane.collect(&keys),
                            _ => lane.collect_payload(&keys, &Keys::fixed(&payload, 8).unwrap()),
                        }
                        .unwrap();
                    }
                    lane
                };
                let mut lanes: Vec<Lane> = std::thread::scope(|scope| {
                    let drivers: Vec<_> = (0..lane_count)
                        .map(|lane| scope.spawn(move || collect(lane)))
                        .collect();
                    drivers.into_iter().map(|d| d.join().unwrap()).collect()
                });
                let collected: usize = lanes.iter_mut().map(Lane::memory_used).sum();
                let refs: Vec<&Lane> = lanes.iter().collect();
                let next = AtomicUsize::new(0);
                std::thread::scope(|scope| {
                    for _ in 0..lane_count {
                        scope.spawn(|| loop {
                            let partition = next.fetch_add(1, Ordering::Relaxed);
                            if partition >= set.partition_count() {
                                break;
                            }
                            set.finalize_partition(partition, &refs).unwrap();
                        });
                    }
                });
                assert!(set.is_finalized());
                // Each finalize call freed the rows it built its partition of.
                let empty = set.partition_count() * size_of::<LanePartition>();
                assert!(lanes.iter_mut().all(|lane| lane.memory_used() == empty));
                // Nor is the bound far off: an UNCHAINED set of distinct keys
                // holds a fifth of it once finalize freed its scratch sets.
                let held = set.memory_used() + collected;
                let is_unchained = set.representation() == Some(Representation::Unchained);
                if is_unchained && duplicates == 1 && rows >= 1_000 {
                    assert!(
                        held as u64 * 5 >= bound,
                        "{content:?} width={width} rows={rows}: held={held}, bound={bound}"
                    );
                }
            }
        }
    }
}

#[test]
fn probe_allocates_nothing() {
    let tas = TestAllocatorState::new();
    let set = new_set(&tas, KeyShape::Fixed(16), 2);
    let keys: Vec<Vec<u8>> = (0..10_000u128).map(|v| v.to_le_bytes().to_vec()).collect();
    build(&set, std::slice::from_ref(&keys));
    let batch = Batch::of(set.shape(), &keys);
    let mut out = vec![0; keys.len()];
    let (mallocs, reallocs) = (tas.malloc_count(), tas.realloc_count());
    for mode in [ProbeMode::Semi, ProbeMode::Anti] {
        set.probe(&batch.keys(), mode, &mut out).unwrap();
    }
    assert_eq!(
        (tas.malloc_count(), tas.realloc_count()),
        (mallocs, reallocs)
    );
}

#[test]
fn memory_limit_during_collect_is_an_error() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(256 << 10);
    {
        let set = new_set(&tas, KeyShape::Fixed(8), 2);
        let mut lane = set.new_lane().unwrap();
        let batch = Batch::of(set.shape(), &u64_keys(0..100_000));
        let err = lane.collect(&batch.keys()).unwrap_err();
        assert!(err.is_out_of_memory());
        assert!(
            err.message()
                .starts_with("query memory limit exceeded when allocating"),
            "{}",
            err.message()
        );
        // The lane holds a consistent prefix of the batch.
        assert!(lane.row_count() > 0 && lane.row_count() < 100_000);
        assert_eq!(set.memory_used() + lane.memory_used(), tas.tracker_used());
    }
    assert_eq!(tas.tracker_used(), 0);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn memory_limit_during_finalize_leaves_partition_retryable() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    {
        let set = new_set(&tas, KeyShape::Fixed(8), 0);
        let mut lane = set.new_lane().unwrap();
        let keys = u64_keys(0..50_000);
        collect_all(&mut lane, set.shape(), &keys);
        let before = tas.tracker_used();
        tas.set_tracker_limit(before + 4096);
        let err = set.finalize_partition(0, &[&lane]).unwrap_err();
        assert!(err.is_out_of_memory());
        assert!(!set.is_finalized());
        // Nothing of the failed attempt stays allocated.
        assert_eq!(tas.tracker_used(), before);

        tas.set_tracker_limit(0);
        set.finalize_partition(0, &[&lane]).unwrap();
        drop(lane);
        assert_eq!(set.distinct_count(), 50_000);
        let model: HashSet<Vec<u8>> = keys.into_iter().collect();
        assert_probes(&set, &model, &u64_keys(49_000..51_000));
    }
    assert_eq!(tas.tracker_used(), 0);
}

#[test]
fn memory_limit_on_create_is_an_error() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(1024);
    let err = KeySet::with_partition_bits(
        tas.allocator(),
        Content::Keys,
        KeyShape::Fixed(8),
        KeyKind::Bytes,
        10,
        Isa::detect(),
    )
    .err()
    .unwrap();
    assert!(err.is_out_of_memory());
    assert_eq!(tas.tracker_used(), 0);

    tas.set_tracker_limit(0);
    let set = new_set(&tas, KeyShape::Fixed(8), 10);
    tas.set_tracker_limit(tas.tracker_used() + 1024);
    assert!(set.new_lane().err().unwrap().is_out_of_memory());
}

// ---------------------------------------------------------------------------
// Sizing
// ---------------------------------------------------------------------------

#[test]
fn partition_count_follows_the_estimate() {
    let fixed8 = KeyShape::Fixed(8);
    assert_eq!(partition_bits_for(fixed8, Content::Keys, 0, 16), 0);
    assert_eq!(partition_bits_for(fixed8, Content::Keys, 65_535, 16), 0);
    // 65,536 keys * 24 bytes = 1.5 MiB: 6 partitions, rounded up to 8.
    assert_eq!(partition_bits_for(fixed8, Content::Keys, 65_536, 1), 3);
    // Two partitions per lane at least.
    assert_eq!(partition_bits_for(fixed8, Content::Keys, 65_536, 16), 5);
    // 1M keys * 24 bytes / 256 KiB = 91.5: 128 partitions.
    assert_eq!(partition_bits_for(fixed8, Content::Keys, 1_000_000, 4), 7);
    // Capped at 1024, also for absurd estimates and lane counts.
    assert_eq!(partition_bits_for(fixed8, Content::Keys, u64::MAX, 4), 10);
    assert_eq!(
        partition_bits_for(fixed8, Content::Keys, 100_000, u32::MAX),
        10
    );
    // Variable keys count their tuple and an assumed key length.
    assert_eq!(
        partition_bits_for(KeyShape::Var, Content::Keys, 1_000_000, 1),
        8
    );

    let tas = TestAllocatorState::new();
    let set = KeySet::new(
        tas.allocator(),
        Content::Keys,
        8,
        KeyKind::Integer,
        1_000_000,
        4,
        Isa::detect(),
    )
    .unwrap();
    assert_eq!(set.partition_count(), 128);
    assert_eq!(set.shape(), fixed8);
    assert_eq!(set.kind(), KeyKind::Integer);
    assert_eq!(set.representation(), None);
    let set = KeySet::new(
        tas.allocator(),
        Content::Keys,
        0,
        KeyKind::Bytes,
        10,
        4,
        Isa::detect(),
    )
    .unwrap();
    assert_eq!(set.representation(), Some(Representation::Unchained));
    assert_eq!(set.partition_count(), 1);
    assert_eq!(set.shape(), KeyShape::Var);
}

// ---------------------------------------------------------------------------
// Concurrency
// ---------------------------------------------------------------------------

#[test]
fn concurrent_collect_and_finalize() {
    const THREADS: usize = 8;
    let tas = TestAllocatorState::new().with_memory_tracker();
    for shape in [KeyShape::Fixed(8), KeyShape::Var] {
        let set = new_set(&tas, shape, 6);
        let encode = |v: u64| match shape {
            KeyShape::Fixed(_) => v.to_le_bytes().to_vec(),
            KeyShape::Var => format!("key-{v}").into_bytes(),
        };
        let per_lane: Vec<Vec<Vec<u8>>> = (0..4u64)
            .map(|lane| {
                (lane * 10_000..lane * 10_000 + 20_000)
                    .map(encode)
                    .collect()
            })
            .collect();

        // Each lane collects on its own thread.
        let mut lanes: Vec<Lane> = (0..4).map(|_| set.new_lane().unwrap()).collect();
        std::thread::scope(|scope| {
            for (lane, keys) in lanes.iter_mut().zip(&per_lane) {
                scope.spawn(move || collect_all(lane, shape, keys));
            }
        });

        // Workers claim partitions from a shared counter, all starting
        // together.
        let refs: Vec<&Lane> = lanes.iter().collect();
        let next = AtomicUsize::new(0);
        let barrier = Barrier::new(THREADS);
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(|| {
                    barrier.wait();
                    loop {
                        let partition = next.fetch_add(1, Ordering::Relaxed);
                        if partition >= set.partition_count() {
                            break;
                        }
                        set.finalize_partition(partition, &refs).unwrap();
                    }
                });
            }
        });
        drop(refs);
        drop(lanes);
        assert!(set.is_finalized());
        assert_eq!(set.distinct_count(), 50_000);
        let model: HashSet<Vec<u8>> = per_lane.into_iter().flatten().collect();
        assert_probes(
            &set,
            &model,
            &(45_000..55_000).map(encode).collect::<Vec<_>>(),
        );
    }
    assert_eq!(tas.tracker_used(), 0);
}

#[test]
fn concurrent_finalize_of_one_partition_admits_one_call() {
    let tas = TestAllocatorState::new();
    for _ in 0..20 {
        let set = new_set(&tas, KeyShape::Fixed(8), 0);
        let mut lane = set.new_lane().unwrap();
        collect_all(&mut lane, set.shape(), &u64_keys(0..5_000));
        let barrier = Barrier::new(2);
        let results: Vec<KernelResult<()>> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..2)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        set.finalize_partition(0, &[&lane])
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        let err = results.into_iter().find_map(Result::err).unwrap();
        assert_eq!(
            err.message(),
            "partition is already finalized [partition=0]"
        );
        assert_eq!(set.distinct_count(), 5_000);
    }
}

#[test]
fn concurrent_probes() {
    const THREADS: usize = 8;
    let tas = TestAllocatorState::new();
    let set = new_set(&tas, KeyShape::Fixed(8), 4);
    let build_keys = u64_keys((0..60_000u64).map(|v| v * 2));
    build(&set, std::slice::from_ref(&build_keys));
    let model: HashSet<Vec<u8>> = build_keys.into_iter().collect();
    let barrier = Barrier::new(THREADS);
    std::thread::scope(|scope| {
        for thread in 0..THREADS as u64 {
            let (set, model, barrier) = (&set, &model, &barrier);
            scope.spawn(move || {
                let keys = u64_keys(thread * 10_000..thread * 10_000 + 30_000);
                let semi = expected(model, &keys, ProbeMode::Semi);
                let anti = expected(model, &keys, ProbeMode::Anti);
                barrier.wait();
                for _ in 0..5 {
                    assert_eq!(probe(set, &keys, ProbeMode::Semi), semi);
                    assert_eq!(probe(set, &keys, ProbeMode::Anti), anti);
                }
            });
        }
    });
}

// ---------------------------------------------------------------------------
// SIMD tiers
// ---------------------------------------------------------------------------

/// Every tier builds the same table as the scalar oracle (same hashes, so
/// the same partitions, slots and memory) and emits the same rows.
#[test]
fn tiers_match_the_scalar_oracle() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    for shape in [1, 2, 4, 8, 13, 16, 32, 0].map(|width| KeyShape::from_width(width).unwrap()) {
        let kinds: &[KeyKind] = match shape {
            KeyShape::Fixed(1 | 2 | 4 | 8) => &[KeyKind::Bytes, KeyKind::Integer],
            _ => &[KeyKind::Bytes],
        };
        for &kind in kinds {
            let per_lane: Vec<Vec<Vec<u8>>> = (0..3)
                .map(|_| {
                    (0..rng.random_range(0..5_000))
                        .map(|_| random_key(&mut rng, shape, 255))
                        .collect()
                })
                .collect();
            let model: HashSet<Vec<u8>> = per_lane.iter().flatten().cloned().collect();
            let mut probe_keys: Vec<Vec<u8>> = (0..3_000)
                .map(|_| random_key(&mut rng, shape, 255))
                .collect();
            probe_keys.extend(model.iter().take(3_000).cloned());
            let oracle = new_set_on(&tas, shape, kind, 3, Isa::Scalar);
            build(&oracle, &per_lane);
            for isa in isas() {
                let set = new_set_on(&tas, shape, kind, 3, isa);
                build(&set, &per_lane);
                assert_eq!(
                    set.distinct_count(),
                    oracle.distinct_count(),
                    "{shape:?} {isa:?}"
                );
                assert_eq!(set.distinct_count(), model.len() as u64);
                assert_eq!(set.representation(), oracle.representation());
                assert_eq!(set.memory_used(), oracle.memory_used(), "{shape:?} {isa:?}");
                for mode in [ProbeMode::Semi, ProbeMode::Anti] {
                    let rows = probe(&set, &probe_keys, mode);
                    assert_eq!(rows, probe(&oracle, &probe_keys, mode), "{shape:?} {isa:?}");
                    assert_eq!(rows, expected(&model, &probe_keys, mode));
                }
            }
        }
    }
}

/// Partitions and slots of the word hash are equally full for sequential,
/// strided and high-bit keys: the longest slot stays short.
#[test]
fn word_keys_spread_over_partitions() {
    let tas = TestAllocatorState::new();
    type Pattern = fn(u64) -> u64;
    let patterns: [(&str, Pattern); 4] = [
        ("sequential", |i| i),
        ("stride 4096", |i| i * 4096),
        ("high bits", |i| i << 40),
        ("negative", |i| (i as i64).wrapping_neg() as u64),
    ];
    for (name, pattern) in patterns {
        let set = new_set_on(&tas, KeyShape::Fixed(8), KeyKind::Bytes, 4, Isa::detect());
        let keys = u64_keys((0..65_536).map(pattern));
        build(&set, std::slice::from_ref(&keys));
        let mut longest = 0;
        for (partition, table) in set.tables.iter().enumerate() {
            // SAFETY: the set is finalized; nothing writes the cells.
            let table = unsafe { &*table.get() };
            // 65,536 keys over 16 partitions: 4,096 expected, sd 62.
            assert!(
                (3_700..4_500).contains(&table.tuples),
                "{name}: partition {partition} holds {}",
                table.tuples
            );
            for pair in table.dir.windows(2) {
                longest = longest.max((pair[1] >> DIR_SHIFT) - (pair[0] >> DIR_SHIFT));
            }
        }
        // Poisson(0.5) slots: the longest of 128k slots is about 8 keys.
        assert!(longest <= 12, "{name}: a slot holds {longest} keys");
    }
}

// ---------------------------------------------------------------------------
// DENSE
// ---------------------------------------------------------------------------

/// The bitmap words of a DENSE KEYSET of `basis`'s keys, or `None`.
fn dense_words(basis: &Basis, width: usize) -> Option<usize> {
    dense::dense_entries(basis, width, Content::Keys)
}

pub(super) fn int_keys(width: usize, values: impl IntoIterator<Item = i64>) -> Vec<Vec<u8>> {
    values
        .into_iter()
        .map(|v| v.to_le_bytes()[..width].to_vec())
        .collect()
}

pub(super) fn basis(rows: u64, min: i64, max: i64, has_sentinel: bool) -> Basis {
    Basis {
        lanes: 1,
        rows,
        range: KeyRange { min, max, has_sentinel },
    }
}

#[test]
fn dense_rule() {
    // DENSE when 8 * ceil(span / 64) <= rows * (width + 9).
    assert_eq!(dense_words(&basis(0, 0, 0, false), 8), None);
    assert_eq!(dense_words(&basis(0, i64::MAX, i64::MIN, false), 8), None);
    // Only sentinels: one word.
    assert_eq!(dense_words(&basis(3, i64::MAX, i64::MIN, true), 8), Some(1));
    // One row: 17 bytes allow 2 words, a span of 128.
    assert_eq!(dense_words(&basis(1, 0, 0, false), 8), Some(1));
    assert_eq!(dense_words(&basis(1, -64, 63, false), 8), Some(2));
    assert_eq!(dense_words(&basis(1, -64, 64, false), 8), None);
    // Keys 0 and 1000: 16 words, 128 bytes, need 8 rows of 17 bytes.
    assert_eq!(dense_words(&basis(7, 0, 1000, false), 8), None);
    assert_eq!(dense_words(&basis(8, 0, 1000, false), 8), Some(16));
    // Narrower keys cost less in UNCHAINED: 4-byte keys need 10 rows.
    assert_eq!(dense_words(&basis(9, 0, 1000, false), 4), None);
    assert_eq!(dense_words(&basis(10, 0, 1000, false), 4), Some(16));
    // max - min overflows i64; the span is 2^64 - 1.
    assert_eq!(
        dense_words(&basis(1 << 40, i64::MIN + 1, i64::MAX, false), 8),
        None
    );
    assert_eq!(dense_words(&basis(1 << 40, -1, i64::MAX, false), 8), None);
    // The whole range of a SHORT takes 1024 words, 8192 bytes: 745 rows
    // of 11 bytes.
    assert_eq!(
        dense_words(&basis(745, i16::MIN as i64 + 1, i16::MAX as i64, true), 2),
        Some(1024)
    );
    assert_eq!(
        dense_words(&basis(744, i16::MIN as i64 + 1, i16::MAX as i64, true), 2),
        None
    );
}

/// Builds `keys` as integers of `width` bytes on every tier, checks the
/// representation and distinct count, and probes `probes` against a model.
fn assert_integer_set(
    tas: &TestAllocatorState,
    width: usize,
    keys: &[i64],
    probes: &[i64],
    representation: Representation,
) {
    let shape = KeyShape::Fixed(width as u32);
    let build_keys = int_keys(width, keys.iter().copied());
    let model: HashSet<Vec<u8>> = build_keys.iter().cloned().collect();
    let probe_keys = int_keys(width, probes.iter().copied());
    for (isa, bits) in pairs(&isas(), &[0, 2]) {
        let set = new_set_on(tas, shape, KeyKind::Integer, bits, isa);
        // Two lanes, splitting the keys unevenly.
        let split = build_keys.len() / 3;
        build(
            &set,
            &[build_keys[..split].to_vec(), build_keys[split..].to_vec()],
        );
        assert_eq!(
            set.representation(),
            Some(representation),
            "width {width}, {isa:?}"
        );
        assert_eq!(
            set.distinct_count(),
            model.len() as u64,
            "width {width}, {isa:?}"
        );
        for mode in [ProbeMode::Semi, ProbeMode::Anti] {
            assert_eq!(
                probe(&set, &probe_keys, mode),
                expected(&model, &probe_keys, mode),
                "width {width}, {isa:?}, {mode:?}"
            );
        }
    }
}

/// The probes every boundary test runs: the type's extremes, the sentinel,
/// both neighbours of the build range, values one word apart, and keys
/// whose offset from the range's start wraps around.
fn boundary_probes(width: usize, keys: &[i64]) -> Vec<i64> {
    let shift = 64 - 8 * width as u32;
    let wrap = |v: i64| (v << shift) >> shift;
    let (type_min, type_max) = (
        wrap(1 << (8 * width as u32 - 1)),
        wrap(-1i64 as u64 as i64 >> 1),
    );
    let mut probes = vec![
        type_min,
        type_min + 1,
        type_min + 2,
        type_max,
        type_max - 1,
        0,
        -1,
        1,
    ];
    for &k in keys {
        for delta in [-65, -64, -63, -1, 0, 1, 63, 64, 65] {
            probes.push(wrap(k.wrapping_add(delta)));
        }
    }
    probes
}

#[test]
fn dense_boundaries() {
    let tas = TestAllocatorState::new();
    for width in [1usize, 2, 4, 8] {
        let shift = 64 - 8 * width as u32;
        let type_min = i64::MIN >> shift;
        let type_max = i64::MAX >> shift;
        let dense = Representation::Dense;
        let cases: Vec<(&str, Vec<i64>)> = vec![
            ("single key", vec![42]),
            ("all keys equal", vec![-7; 100]),
            ("negative keys", (-1000..0).collect()),
            ("around zero", (-200..200).step_by(3).collect()),
            (
                "smallest real value",
                (type_min + 1..type_min + 300).collect(),
            ),
            ("largest value", (type_max - 299..=type_max).collect()),
            (
                "sentinel and keys",
                [type_min, 5, 6, type_min, 7].repeat(10),
            ),
            ("sentinel only", vec![type_min; 3]),
        ];
        for (name, keys) in cases {
            println!("width {width}: {name}");
            let probes = boundary_probes(width, &keys);
            assert_integer_set(&tas, width, &keys, &probes, dense);
        }
        // The smallest real value and the largest: a span of the whole type.
        // 1- and 2-byte keys still fit a bitmap once there are rows enough.
        let extremes: Vec<i64> = [type_min + 1, type_max].repeat(500);
        let representation = if width <= 2 {
            dense
        } else {
            Representation::Unchained
        };
        let probes = boundary_probes(width, &extremes[..2]);
        assert_integer_set(&tas, width, &extremes, &probes, representation);
    }
    // max - min overflows i64.
    let keys = [i64::MIN + 1, i64::MAX, 0, i64::MIN];
    assert_integer_set(
        &tas,
        8,
        &keys,
        &boundary_probes(8, &keys),
        Representation::Unchained,
    );
}

#[test]
fn dense_choice_counts_duplicates() {
    // Keys 0 and 1000 take 16 words, 128 bytes: 7 rows of 17 bytes are too
    // few, 8 rows enough.
    let tas = TestAllocatorState::new();
    let probes = boundary_probes(8, &[0, 1000]);
    assert_integer_set(
        &tas,
        8,
        &[0, 1000, 0, 1000, 0, 1000, 0],
        &probes,
        Representation::Unchained,
    );
    assert_integer_set(
        &tas,
        8,
        &[0, 1000, 0, 1000, 0, 1000, 0, 1000],
        &probes,
        Representation::Dense,
    );
}

/// DENSE and UNCHAINED sets of the same random keys agree on every probe.
#[test]
fn dense_matches_unchained() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    for round in 0..30 {
        let width = [1usize, 2, 4, 8][rng.random_range(0..4)];
        let shape = KeyShape::Fixed(width as u32);
        let shift = 64 - 8 * width as u32;
        let wrap = |v: i64| (v << shift) >> shift;
        let start = wrap(rng.random());
        let span = rng.random_range(1..20_000i64);
        let rows = rng.random_range(1..10_000);
        let with_sentinel = rng.random_bool(0.3);
        let sentinel = i64::MIN >> shift;
        let draw = |rng: &mut StdRng| {
            if with_sentinel && rng.random_bool(0.05) {
                sentinel
            } else {
                wrap(start.wrapping_add(rng.random_range(0..span)))
            }
        };
        let keys: Vec<i64> = (0..rows).map(|_| draw(&mut rng)).collect();
        let probes: Vec<i64> = (0..5_000)
            .map(|_| match rng.random_range(0..4) {
                0 => wrap(rng.random()),
                1 => sentinel,
                _ => wrap(draw(&mut rng).wrapping_add(rng.random_range(-70..70))),
            })
            .collect();
        let build_keys = int_keys(width, keys.iter().copied());
        let probe_keys = int_keys(width, probes.iter().copied());
        let bits = rng.random_range(0..=4);
        let isa = isas()[rng.random_range(0..isas().len())];
        let unchained = new_set_on(&tas, shape, KeyKind::Bytes, bits, isa);
        build(&unchained, std::slice::from_ref(&build_keys));
        let integer = new_set_on(&tas, shape, KeyKind::Integer, bits, isa);
        build(&integer, std::slice::from_ref(&build_keys));
        let context = format!("round {round}, width {width}, span {span}, rows {rows}, {isa:?}");
        assert_eq!(
            integer.distinct_count(),
            unchained.distinct_count(),
            "{context}"
        );
        for mode in [ProbeMode::Semi, ProbeMode::Anti] {
            assert_eq!(
                probe(&integer, &probe_keys, mode),
                probe(&unchained, &probe_keys, mode),
                "{context}, {:?}, {mode:?}",
                integer.representation()
            );
        }
    }
}

#[test]
fn dense_probe_with_row_mapping_and_errors() {
    let tas = TestAllocatorState::new();
    let set = new_set_on(&tas, KeyShape::Fixed(4), KeyKind::Integer, 1, Isa::detect());
    let all = int_keys(4, 100..110);
    build(
        &set,
        &[vec![all[9].clone(), all[1].clone(), all[3].clone()]],
    );
    assert_eq!(set.representation(), Some(Representation::Dense));
    let batch = Batch::of(set.shape(), &all);
    let keys = batch.keys().with_rows(&[3, 4, 9, 0, 1, 1]).unwrap();
    assert_eq!(probe_rows(&set, &keys, ProbeMode::Semi), vec![0, 2, 4, 5]);
    assert_eq!(probe_rows(&set, &keys, ProbeMode::Anti), vec![1, 3]);
    let keys = batch.keys().with_rows(&[1, 10]).unwrap();
    let mut out = [0; 2];
    assert_eq!(
        set.probe(&keys, ProbeMode::Semi, &mut out)
            .unwrap_err()
            .message(),
        "row mapping points outside the key batch [row=1, key=10, keyCount=10]"
    );
    let wide = Batch::of(KeyShape::Fixed(8), &u64_keys([1]));
    assert_eq!(
        set.probe(&wide.keys(), ProbeMode::Semi, &mut out)
            .unwrap_err()
            .message(),
        "key batch width does not match the key set [expected=4, actual=8]"
    );
}

#[test]
fn integer_finalize_needs_the_same_lanes() {
    let tas = TestAllocatorState::new();
    let set = new_set_on(&tas, KeyShape::Fixed(8), KeyKind::Integer, 1, Isa::detect());
    let mut lane = set.new_lane().unwrap();
    collect_all(&mut lane, set.shape(), &u64_keys(0..100));
    let mut other = set.new_lane().unwrap();
    collect_all(&mut other, set.shape(), &u64_keys(0..100));
    assert_eq!(set.representation(), None);
    set.finalize_partition(0, &[&lane]).unwrap();
    assert_eq!(set.representation(), Some(Representation::Dense));
    for lanes in [vec![], vec![&lane, &other]] {
        assert_eq!(
            set.finalize_partition(1, &lanes).unwrap_err().message(),
            format!(
                "finalize got other lanes than the first finalize call of the key set [lanes={}, rows={}]",
                lanes.len(),
                lanes.len() * 100
            )
        );
    }
    assert!(!set.is_finalized());
    // An identical lane list of the same rows passes.
    set.finalize_partition(1, &[&lane]).unwrap();
    assert!(set.is_finalized());
    assert_eq!(set.distinct_count(), 100);
    drop(lane);
    assert_probes(
        &set,
        &u64_keys(0..100).into_iter().collect(),
        &u64_keys(90..110),
    );
}

#[test]
fn dense_memory_is_counted_and_limited() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    {
        let set = new_set_on(&tas, KeyShape::Fixed(8), KeyKind::Integer, 2, Isa::detect());
        let mut lane = set.new_lane().unwrap();
        // 64k rows over a span of 2^20: 16k words, 128 KiB. And a NULL, which
        // takes no bit.
        let keys = u64_keys((0..65_536u64).map(|v| v * 16).chain([1 << 63]));
        let set_bytes = tas.tracker_used() - lane.memory_used();
        collect_all(&mut lane, set.shape(), &keys);
        let before = tas.tracker_used();
        tas.set_tracker_limit(before + 64 * 1024);
        let err = set.finalize_partition(0, &[&lane]).unwrap_err();
        assert!(err.is_out_of_memory());
        assert_eq!(set.representation(), None);
        assert_eq!(tas.tracker_used(), before);

        tas.set_tracker_limit(0);
        let refs = [&lane];
        for partition in 0..set.partition_count() {
            set.finalize_partition(partition, &refs).unwrap();
        }
        assert_eq!(set.representation(), Some(Representation::Dense));
        // The bitmap replaces the rows the lane held.
        let lane_bytes = lane.memory_used();
        assert_eq!(tas.tracker_used(), set_bytes + lane_bytes + 16_384 * 8);
        assert_eq!(lane_bytes, set.new_lane().unwrap().memory_used());
        drop(lane);
        assert_eq!(set.memory_used(), tas.tracker_used());
        // The finalize call that ran out of memory counted no NULL.
        assert_eq!(set.distinct_count(), 65_537);

        // Probing allocates nothing.
        let batch = Batch::of(set.shape(), &keys);
        let mut out = vec![0; keys.len()];
        let (mallocs, reallocs) = (tas.malloc_count(), tas.realloc_count());
        for mode in [ProbeMode::Semi, ProbeMode::Anti] {
            set.probe(&batch.keys(), mode, &mut out).unwrap();
        }
        assert_eq!(
            (tas.malloc_count(), tas.realloc_count()),
            (mallocs, reallocs)
        );
    }
    assert_eq!(tas.tracker_used(), 0);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn concurrent_dense_finalize_and_probes() {
    const THREADS: usize = 8;
    let tas = TestAllocatorState::new().with_memory_tracker();
    for isa in isas() {
        let set = new_set_on(&tas, KeyShape::Fixed(8), KeyKind::Integer, 6, isa);
        // Overlapping lanes: every bitmap word gets bits from many
        // partitions, so concurrent finalize calls share words.
        let per_lane: Vec<Vec<Vec<u8>>> = (0..4i64)
            .map(|lane| int_keys(8, (lane * 10_000..lane * 10_000 + 20_000).chain([i64::MIN])))
            .collect();
        let mut lanes: Vec<Lane> = (0..4).map(|_| set.new_lane().unwrap()).collect();
        std::thread::scope(|scope| {
            for (lane, keys) in lanes.iter_mut().zip(&per_lane) {
                scope.spawn(move || collect_all(lane, KeyShape::Fixed(8), keys));
            }
        });
        // All workers start together, so several race to make the
        // decision; one makes it and all use it.
        let refs: Vec<&Lane> = lanes.iter().collect();
        let next = AtomicUsize::new(0);
        let barrier = Barrier::new(THREADS);
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(|| {
                    barrier.wait();
                    loop {
                        let partition = next.fetch_add(1, Ordering::Relaxed);
                        if partition >= set.partition_count() {
                            break;
                        }
                        set.finalize_partition(partition, &refs).unwrap();
                    }
                });
            }
        });
        drop(refs);
        drop(lanes);
        assert!(set.is_finalized());
        assert_eq!(set.representation(), Some(Representation::Dense));
        assert_eq!(set.distinct_count(), 50_001);
        let model: HashSet<Vec<u8>> = per_lane.into_iter().flatten().collect();
        let barrier = Barrier::new(THREADS);
        std::thread::scope(|scope| {
            for thread in 0..THREADS as i64 {
                let (set, model, barrier) = (&set, &model, &barrier);
                scope.spawn(move || {
                    let keys = int_keys(
                        8,
                        (thread * 8_000 - 1_000..thread * 8_000 + 9_000).chain([i64::MIN]),
                    );
                    let semi = expected(model, &keys, ProbeMode::Semi);
                    let anti = expected(model, &keys, ProbeMode::Anti);
                    barrier.wait();
                    for _ in 0..5 {
                        assert_eq!(probe(set, &keys, ProbeMode::Semi), semi);
                        assert_eq!(probe(set, &keys, ProbeMode::Anti), anti);
                    }
                });
            }
        });
    }
    assert_eq!(tas.tracker_used(), 0);
}
