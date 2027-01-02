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

//! Exhaustive tests for the High-Cardinality GROUP BY Engine Upgrade:
//! - G-1: In-place partition merge (state buffers + lazy-state arg buffers, `toTop()`, `fetch`,
//!   `FusedTopN` DirectCountTopK singleton skip, `FusedOuterAgg`, `count_only`, dead-row
//!   compaction, `Resplit`, growing aggregates & `FailedCells` safety).
//! - G-3: Compact narrow-key and hashless `<= 16B` (or power-of-2 shrinking) fixed-pair layout
//!   (always preserving 8B stored hash on variable-width `VARCHAR`/`STRING`/`BINARY` keys and
//!   already power-of-2 32B hashed rows), bit-for-bit `CompactPairHash` equivalence across all
//!   SIMD tiers.
//! - Adaptive G-4: All 4 zero-seesaw guards (per-partition residency `bits in 8..=11`, fixed 8 KiB
//!   chunks for `bits >= 10` without touching Join defaults, 64B-aligned SWWC for `{8, 16, 32, 64}`
//!   gated on `bits >= 10`, and per-driver `< 8 MiB` cached vs `>= 8 MiB` NT streaming store
//!   threshold).

use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::agg::create::Function;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::types::SqlType;
use crate::kernel::fixtures::{long, read, Relation, Row};
use crate::kernel::group::hash::{fixed_chunk_for, merge_l2_bytes, min_ratio_for, Limits};
use crate::kernel::group::inplace::{
    count_distinct_inplace, merge_arg_buffers_inplace, merge_state_buffers_inplace, InPlaceScratch,
};
use crate::kernel::group::swwc::{SwwcBuffer, HAS_FULL_LINE_64_NT, NT_STORE_THRESHOLD_BYTES};
use crate::kernel::group::{
    AggregateCall, GroupDriver, GroupInput, GroupReader, GroupSpec, Grouping, RoundStep,
};
use crate::kernel::held::TypedColumn;
use crate::kernel::key_columns::{CompactPairHash, KeyPart, KeyReader, KeyShape, Keys, SymbolKeys};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::order_by;
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBuffer;
use crate::kernel::row_store::{RowBatch, RowFetch};
use crate::kernel::simd::{Isa, Tier};
use crate::kernel::sort::driver::Limit;
use crate::kernel::sort::keys::{flags as key_flags, KeyDesc};
use crate::kernel::tokens::Tokens;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::HashMap;
use std::sync::Arc;

fn shared_spec(spec: GroupSpec, alloc: &QdbAllocator) -> Arc<GroupSpec, QdbAllocator> {
    Arc::try_new_in(spec, alloc.clone()).unwrap()
}

fn agg<'a>(
    function: Function,
    args: &'a [(u32, SqlType)],
    result: SqlType,
    condition: Option<u32>,
) -> AggregateCall<'a> {
    AggregateCall {
        function,
        args,
        result,
        params: &[],
        condition,
        position: 0,
    }
}

fn fixed_col<T>(slice: &[T], ty: SqlType) -> ColumnDesc {
    ColumnDesc {
        layout: layout::FIXED,
        ty: ty.code(),
        data: slice.as_ptr() as u64,
        data_size: std::mem::size_of_val(slice) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    }
}

fn run_rounds(
    grouping: &Grouping,
    spec: &Arc<GroupSpec, QdbAllocator>,
    alloc: &QdbAllocator,
    workers: usize,
) {
    loop {
        match grouping.next_round_step().unwrap() {
            RoundStep::NotDone => {}
            RoundStep::Tasks(0) => break,
            RoundStep::Tasks(tasks) => {
                let count = workers.max(1);
                std::thread::scope(|scope| {
                    let per = tasks.div_ceil(count);
                    for w in 0..count {
                        let lo = w * per;
                        let hi = ((w + 1) * per).min(tasks);
                        if lo >= hi {
                            continue;
                        }
                        let spec = Arc::clone(spec);
                        let alloc = alloc.clone();
                        scope.spawn(move || {
                            let mut driver = GroupDriver::new(spec, &alloc).unwrap();
                            for t in lo..hi {
                                assert!(grouping.merge_worker(&mut driver, t, w).unwrap());
                            }
                        });
                    }
                });
            }
            RoundStep::CellFailed => panic!("unexpected cell error in high_card test"),
        }
    }
}

fn read_all_rows(
    grouping: &Grouping,
    spec: &Arc<GroupSpec, QdbAllocator>,
    alloc: &QdbAllocator,
) -> Vec<Row> {
    let mut reader = GroupReader::new(Arc::clone(spec), None, alloc).unwrap();
    let mut batch = RowBatch::new(alloc);
    let mut out = Vec::new();
    for p in 0..grouping.parts().unwrap() {
        reader.begin(p);
        loop {
            // SAFETY: `grouping` is finished and stays live across reads.
            let progress = unsafe { reader.next(grouping, &mut batch) }.unwrap();
            if batch.rows() > 0 {
                out.extend(read(batch.columns(), batch.rows()));
            }
            if progress == Progress::NeedsInput {
                break;
            }
        }
    }
    out
}

#[test]
fn g3_compact_row_sizes_narrow_keys_and_varchar_preserves_hash() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // (LONG, INT) + COUNT(*), SUM(SHORT), AVG(SHORT) -> 16B hashless compact pair (was 32B)
    let spec_q32 = GroupSpec::new(
        &[(0, SqlType::LONG), (1, SqlType::INT)],
        &[
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &[(2, SqlType::SHORT)], SqlType::LONG, None),
            agg(Function::Avg, &[(3, SqlType::SHORT)], SqlType::DOUBLE, None),
        ],
        &alloc,
    )
    .unwrap();
    let ar_q32 = spec_q32.arg_row.as_ref().expect("expected compact arg_row");
    assert!(ar_q32.is_hashless_pair);
    assert_eq!(ar_q32.key_end, 12);
    assert_eq!(ar_q32.row_size, 16);

    // (LONG, IPV4) + COUNT(*), BOOL_OR(BOOLEAN), AVG(SHORT) -> 12 + 1 + 2 = 15 -> 16B hashless pair
    let spec_ip = GroupSpec::new(
        &[(0, SqlType::LONG), (1, SqlType::IPV4)],
        &[
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(
                Function::BoolOr,
                &[(2, SqlType::BOOLEAN)],
                SqlType::BOOLEAN,
                None,
            ),
            agg(Function::Avg, &[(3, SqlType::SHORT)], SqlType::DOUBLE, None),
        ],
        &alloc,
    )
    .unwrap();
    let ar_ip = spec_ip.arg_row.as_ref().unwrap();
    assert!(ar_ip.is_hashless_pair);
    assert_eq!(ar_ip.key_end, 12);
    assert_eq!(ar_ip.row_size, 16);

    // (LONG, INT) DISTINCT (0 aggs) -> 16B hashless compact pair (shrinks 32B -> 16B)
    let spec_dist = GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::INT)], &[], &alloc).unwrap();
    let ar_dist = spec_dist.arg_row.as_ref().unwrap();
    assert!(ar_dist.is_hashless_pair);
    assert_eq!(ar_dist.row_size, 16);

    // Narrow Word32 key (INT) + SUM(SHORT) + COUNT(*) -> packs SHORT into bytes 4..6 -> 8B total!
    let spec_w32 = GroupSpec::new(
        &[(0, SqlType::INT)],
        &[
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &[(1, SqlType::SHORT)], SqlType::LONG, None),
        ],
        &alloc,
    )
    .unwrap();
    let ar_w32 = spec_w32.arg_row.as_ref().unwrap();
    assert!(!ar_w32.is_hashless_pair);
    assert_eq!(ar_w32.key_end, 4);
    assert_eq!(ar_w32.row_size, 8);

    // Variable-width VARCHAR key MUST ALWAYS preserve 8-byte stored hash (`key_size == 32`)!
    let spec_vc = GroupSpec::new(
        &[(0, SqlType::VARCHAR)],
        &[
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &[(1, SqlType::SHORT)], SqlType::LONG, None),
            agg(Function::Avg, &[(2, SqlType::SHORT)], SqlType::DOUBLE, None),
        ],
        &alloc,
    )
    .unwrap();
    let ar_vc = spec_vc.arg_row.as_ref().unwrap();
    assert!(!ar_vc.is_hashless_pair);
    assert!(ar_vc.pair_hash.is_none());
    assert_eq!(ar_vc.key_end, spec_vc.key_size());
    assert_eq!(ar_vc.key_end, 32);
    assert_eq!(ar_vc.row_size, 40);

    // (LONG, VARCHAR) MUST preserve 8-byte stored hash!
    let spec_lv = GroupSpec::new(
        &[(0, SqlType::LONG), (1, SqlType::VARCHAR)],
        &[
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &[(2, SqlType::SHORT)], SqlType::LONG, None),
            agg(Function::Avg, &[(3, SqlType::SHORT)], SqlType::DOUBLE, None),
        ],
        &alloc,
    )
    .unwrap();
    let ar_lv = spec_lv.arg_row.as_ref().unwrap();
    assert!(!ar_lv.is_hashless_pair);
    assert!(ar_lv.pair_hash.is_none());
    assert_eq!(ar_lv.key_end, spec_lv.key_size());

    // (LONG, LONG) + SUM(LONG): hashed arg row is already power-of-2 32B vs awkward 24B hashless,
    // so Fix C1 keeps 32B hashed instead of turning a clean 32B row into non-power-of-2 24B!
    let spec_ll = GroupSpec::new(
        &[(0, SqlType::LONG), (1, SqlType::LONG)],
        &[agg(
            Function::Sum,
            &[(2, SqlType::LONG)],
            SqlType::LONG,
            None,
        )],
        &alloc,
    )
    .unwrap();
    let ar_ll = spec_ll.arg_row.as_ref().unwrap();
    assert!(!ar_ll.is_hashless_pair);
    assert!(ar_ll.pair_hash.is_none());
    assert_eq!(ar_ll.row_size, 32);

    drop((
        spec_q32, spec_ip, spec_dist, spec_w32, spec_vc, spec_lv, spec_ll, alloc,
    ));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn g3_compact_pair_hash_matches_key_reader_bit_for_bit_across_all_tiers() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let n = 512usize;
    let mut rng = StdRng::seed_from_u64(0x63_0001);

    let mut longs: Vec<i64> = (0..n).map(|_| rng.random::<i64>()).collect();
    longs[0] = i64::MIN;
    longs[1] = i64::MIN + 1;
    longs[2] = i64::MAX;
    longs[3] = 0;
    longs[4] = -1;

    let mut ints: Vec<i32> = (0..n).map(|_| rng.random::<i32>()).collect();
    ints[0] = i32::MIN;
    ints[1] = i32::MIN + 1;
    ints[2] = i32::MAX;
    ints[3] = 0;
    ints[4] = -1;

    let mut shorts: Vec<i16> = (0..n).map(|_| rng.random::<i16>()).collect();
    shorts[0] = i16::MIN;
    shorts[1] = i16::MAX;
    shorts[2] = 0;

    let mut bytes: Vec<i8> = (0..n).map(|_| rng.random::<i8>()).collect();
    bytes[0] = i8::MIN;
    bytes[1] = i8::MAX;
    bytes[2] = 0;

    let mut doubles: Vec<f64> = (0..n).map(|i| (i as f64) * 1.25 - 100.0).collect();
    doubles[0] = f64::NAN;
    doubles[1] = -0.0;
    doubles[2] = 0.0;
    doubles[3] = f64::INFINITY;
    doubles[4] = f64::NEG_INFINITY;

    let mut floats: Vec<f32> = (0..n).map(|i| (i as f32) * 0.5 - 50.0).collect();
    floats[0] = f32::NAN;
    floats[1] = -0.0;
    floats[2] = f32::INFINITY;

    let cols = [
        fixed_col(&longs, SqlType::LONG),
        fixed_col(&ints, SqlType::INT),
        fixed_col(&shorts, SqlType::SHORT),
        fixed_col(&bytes, SqlType::BYTE),
        fixed_col(&doubles, SqlType::DOUBLE),
        fixed_col(&floats, SqlType::FLOAT),
    ];

    let combos: &[&[(u32, SqlType)]] = &[
        &[(0, SqlType::LONG), (1, SqlType::INT)],
        &[(1, SqlType::INT), (0, SqlType::LONG)],
        &[(0, SqlType::LONG), (0, SqlType::LONG)],
        &[(1, SqlType::INT), (1, SqlType::INT), (1, SqlType::INT)],
        &[(0, SqlType::LONG), (2, SqlType::SHORT)],
        &[(3, SqlType::BYTE), (0, SqlType::LONG), (2, SqlType::SHORT)],
        &[(4, SqlType::DOUBLE), (5, SqlType::FLOAT)],
    ];

    for &combo in combos {
        let parts: Vec<KeyPart> = combo
            .iter()
            .map(|&(_, ty)| KeyPart { ty, is_null_equal: true })
            .collect();
        let col_ids: Vec<u32> = combo.iter().map(|&(c, _)| c).collect();
        let shape = KeyShape::new(&parts, &alloc).unwrap();
        let layout = shape.layout(&alloc).unwrap();
        let desc = CompactPairHash::from_pair_layout(&layout);
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            let mut reader = KeyReader::new(&shape, &alloc).unwrap();
            // SAFETY: `cols` holds `n` valid rows.
            unsafe {
                assert!(reader
                    .read_columns(&shape, &cols, &col_ids, n, tier)
                    .unwrap()
                    .is_none());
            }
            reader.fill_words(n, SymbolKeys::Own, tier).unwrap();
            reader.read_pairs(&layout, tier).unwrap();
            let expected_hashes = reader.words();
            let pairs = reader.pairs();
            for i in 0..n {
                // Inject non-zero garbage into any unused tail bytes to prove `mask_pair` clears them.
                let dirty = [
                    pairs[i][0] | !desc.pair_mask[0],
                    pairs[i][1] | !desc.pair_mask[1],
                ];
                let masked = desc.mask_pair(dirty);
                assert_eq!(
                    masked, pairs[i],
                    "mask mismatch for combo={combo:?} row={i}"
                );
                let h = desc.hash_pair(masked);
                assert_eq!(
                    h, expected_hashes[i],
                    "hash mismatch for combo={combo:?} tier={tier:?} row={i}"
                );
            }
        }
    }
    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn g1_inplace_arg_and_state_exact_parity_to_top_fetch_and_free() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let calls = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Sum, &[(2, SqlType::SHORT)], SqlType::LONG, None),
        agg(Function::Avg, &[(3, SqlType::SHORT)], SqlType::DOUBLE, None),
        agg(
            Function::Sum,
            &[(2, SqlType::SHORT)],
            SqlType::LONG,
            Some(4),
        ),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::INT)], &calls, &alloc).unwrap(),
        &alloc,
    );
    // (LONG, INT) + 2x SHORT + 1x BOOLEAN cond -> hashed 32B vs non-power-of-2 24B hashless;
    // Fix C1 keeps clean power-of-2 32B hashed row (vs 64B full state row).
    assert_eq!(spec.arg_row.as_ref().unwrap().row_size, 32);
    assert!(!spec.arg_row.as_ref().unwrap().is_hashless_pair);

    let mut grouping = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
    grouping.partitioning = Partitioning { prior_bits: 0, bits: 4 };
    grouping.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 64,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };

    // 4 drivers, 8,000 rows each: mix of singletons, multi-row duplicates, NULL keys, extremes.
    let mut rng = StdRng::seed_from_u64(0x61_0001);
    let total_rows = 32_000usize;
    let mut k0 = Vec::with_capacity(total_rows);
    let mut k1 = Vec::with_capacity(total_rows);
    let mut v0 = Vec::with_capacity(total_rows);
    let mut v1 = Vec::with_capacity(total_rows);
    let mut cond = Vec::with_capacity(total_rows);
    type OracleVal = (i64, i64, i64, i64, Option<i64>);
    let mut oracle: HashMap<(i64, i32), OracleVal> = HashMap::new();

    for i in 0..total_rows {
        let (a, b) = if i % 50 == 0 {
            (i64::MIN, i32::MIN)
        } else if i % 5 == 0 {
            let hot = (i / 5) % 400;
            (hot as i64 - 200, (hot % 37) as i32 - 18)
        } else {
            (10_000_000 + i as i64, (i as i32).wrapping_mul(31))
        };
        let s0 = (rng.random_range(-500..500)) as i16;
        let s1 = (rng.random_range(-1000..1000)) as i16;
        let c = (i % 3 != 0) as u8;
        k0.push(a);
        k1.push(b);
        v0.push(s0);
        v1.push(s1);
        cond.push(c);
        let e = oracle.entry((a, b)).or_insert((0, 0, 0, 0, None));
        e.0 += 1;
        e.1 += s0 as i64;
        e.2 += s1 as i64;
        e.3 += 1;
        if c != 0 {
            e.4 = Some(e.4.unwrap_or(0) + s0 as i64);
        }
    }

    let per = total_rows / 4;
    for d in 0..4 {
        let lo = d * per;
        let hi = lo + per;
        let cols = [
            fixed_col(&k0[lo..hi], SqlType::LONG),
            fixed_col(&k1[lo..hi], SqlType::INT),
            fixed_col(&v0[lo..hi], SqlType::SHORT),
            fixed_col(&v1[lo..hi], SqlType::SHORT),
            fixed_col(&cond[lo..hi], SqlType::BOOLEAN),
        ];
        let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let input = GroupInput {
            columns: &cols,
            rows: hi - lo,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        // SAFETY: `cols` stays alive for `push`.
        unsafe { driver.push(&grouping, &input) }.unwrap();
        grouping.finish(&mut driver).unwrap();
    }

    run_rounds(&grouping, &spec, &alloc, 4);
    assert_eq!(grouping.count().unwrap(), oracle.len());

    // Read twice (verifies `toTop()` re-read stability on G-1 in-place partitions!).
    let pass1 = read_all_rows(&grouping, &spec, &alloc);
    let pass2 = read_all_rows(&grouping, &spec, &alloc);
    assert_eq!(pass1, pass2, "toTop re-read must match pass 1 identically");
    assert_eq!(pass1.len(), oracle.len());

    for row in &pass1 {
        let a = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
        let b = i32::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
        let cnt = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
        let sum0 = i64::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
        let avg1 = f64::from_le_bytes(row[4].as_ref().unwrap()[..].try_into().unwrap());
        let fsum = i64::from_le_bytes(row[5].as_ref().unwrap()[..].try_into().unwrap());
        let &(ecnt, esum0, esum1, ecnt1, efsum) = oracle.get(&(a, b)).expect("missing oracle key");
        assert_eq!(cnt, ecnt);
        assert_eq!(sum0, esum0);
        assert!((avg1 - (esum1 as f64 / ecnt1 as f64)).abs() < 1e-9);
        assert_eq!(fsum, efsum.unwrap_or(i64::MIN));
    }

    // Random `GroupReader::fetch` across mixed state_buffers + dup arg rows + singleton arg rows!
    let mut all_ids = Vec::new();
    for p in 0..grouping.parts().unwrap() {
        let g = grouping.part(p).unwrap().groups;
        for row in 0..g {
            all_ids.push(((p as u64) << 44) | (row as u64));
        }
    }
    assert_eq!(all_ids.len(), oracle.len());
    // Sample 1,500 random IDs across all partitions.
    let mut picked_ids = Vec::with_capacity(1_500);
    for _ in 0..1_500 {
        picked_ids.push(all_ids[rng.random_range(0..all_ids.len())]);
    }
    let id_col = ColumnDesc {
        layout: layout::ROW_ID,
        data: picked_ids.as_ptr() as u64,
        data_size: std::mem::size_of_val(picked_ids.as_slice()) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let mut fetch = RowFetch::new(false, None, &alloc);
    // SAFETY: `id_col` holds valid group IDs.
    unsafe { fetch.add(&id_col, picked_ids.len()) }.unwrap();
    let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
    let mut out_batch = RowBatch::new(&alloc);
    // SAFETY: `grouping` is finished and `fetch` has valid IDs.
    unsafe { reader.fetch(&grouping, &mut fetch, &mut out_batch) }.unwrap();
    let fetched = read(out_batch.columns(), out_batch.rows());
    assert_eq!(fetched.len(), picked_ids.len());
    for row in &fetched {
        let a = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
        let b = i32::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
        let cnt = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
        let sum0 = i64::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
        let &(ecnt, esum0, _, _, _) = oracle.get(&(a, b)).expect("missing fetched key");
        assert_eq!(cnt, ecnt);
        assert_eq!(sum0, esum0);
    }

    // `part_bytes()` > 0 before freeing and == 0 after freeing every part.
    assert!(grouping.part_bytes().unwrap() > 0);
    for p in 0..grouping.parts().unwrap() {
        // SAFETY: no concurrent reader active.
        unsafe { grouping.free_part(p) }.unwrap();
        assert_eq!(grouping.part(p).unwrap().groups, 0);
    }
    assert_eq!(grouping.part_bytes().unwrap(), 0);

    drop((fetch, out_batch, reader, grouping, spec, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn g1_inplace_fused_topn_direct_count_desc_asc_and_outer_agg_and_count_only() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let calls = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Sum, &[(2, SqlType::SHORT)], SqlType::LONG, None),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::INT)], &calls, &alloc).unwrap(),
        &alloc,
    );

    // 40,000 rows: 95% singletons + 12 heavy keys with distinct counts 5..=16.
    let mut k0 = Vec::with_capacity(40_000);
    let mut k1 = Vec::with_capacity(40_000);
    let mut v0 = Vec::with_capacity(40_000);
    let mut oracle: HashMap<(i64, i32), (i64, i64)> = HashMap::new();
    for h in 0..12i64 {
        let reps = (h + 5) as usize;
        for r in 0..reps {
            k0.push(h + 1);
            k1.push((h * 10 + 3) as i32);
            let val = (r as i16) + 1;
            v0.push(val);
            let e = oracle.entry((h + 1, (h * 10 + 3) as i32)).or_insert((0, 0));
            e.0 += 1;
            e.1 += val as i64;
        }
    }
    for i in 0..38_000usize {
        let a = 1_000_000 + i as i64;
        let b = (i as i32).wrapping_mul(7);
        let val = (i % 100) as i16;
        k0.push(a);
        k1.push(b);
        v0.push(val);
        oracle.insert((a, b), (1, val as i64));
    }

    for &is_desc in &[true, false] {
        let sort_keys = [KeyDesc {
            column: 2, // COUNT(*)
            ty: SqlType::LONG.code(),
            flags: if is_desc { key_flags::DESC } else { 0 },
            symbol_count: 0,
        }];
        let out_cols = [
            TypedColumn { column: 0, ty: SqlType::LONG.code() },
            TypedColumn { column: 1, ty: SqlType::INT.code() },
            TypedColumn { column: 2, ty: SqlType::LONG.code() },
            TypedColumn { column: 3, ty: SqlType::LONG.code() },
        ];
        let order_spec = order_by::Spec {
            keys: &sort_keys,
            dictionaries: &[0],
            columns: &out_cols,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit { rows: 10, is_first: true, is_presorted: false },
            skip_first: 0,
            skip_last: 0,
            drivers: 4,
            expected_rows: 0,
        };
        // SAFETY: no dictionaries.
        let mut grouping =
            unsafe { Grouping::new_topn(Arc::clone(&spec), &order_spec, &[], 4, 0, 0, &alloc) }
                .unwrap();
        grouping.partitioning = Partitioning { prior_bits: 0, bits: 4 };
        grouping.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 64,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let per = k0.len() / 4;
        for d in 0..4 {
            let lo = d * per;
            let hi = if d == 3 { k0.len() } else { lo + per };
            let cols = [
                fixed_col(&k0[lo..hi], SqlType::LONG),
                fixed_col(&k1[lo..hi], SqlType::INT),
                fixed_col(&v0[lo..hi], SqlType::SHORT),
            ];
            let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let input = GroupInput {
                columns: &cols,
                rows: hi - lo,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { driver.push(&grouping, &input) }.unwrap();
            grouping.finish(&mut driver).unwrap();
        }
        run_rounds(&grouping, &spec, &alloc, 4);
        assert_eq!(grouping.count().unwrap(), oracle.len());
        assert_eq!(grouping.topn_rows().unwrap(), 10);
        let mut out_batch = RowBatch::new(&alloc);
        grouping.topn_read(0, 10, &mut out_batch).unwrap();
        let got = read(out_batch.columns(), out_batch.rows());
        assert_eq!(got.len(), 10);
        if is_desc {
            // Top 10 counts must be 16, 15, 14, ..., 7 with exact keys and sums.
            for (rank, row) in got.iter().enumerate() {
                let expected_cnt = 16 - rank as i64;
                let a = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
                let b = i32::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                let cnt = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
                let sum = i64::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
                assert_eq!(cnt, expected_cnt);
                assert_eq!(oracle.get(&(a, b)), Some(&(cnt, sum)));
            }
        } else {
            // Bottom 10 counts must all be singletons (count == 1) with exact sums!
            for row in &got {
                let a = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
                let b = i32::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                let cnt = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
                let sum = i64::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
                assert_eq!(cnt, 1);
                assert_eq!(oracle.get(&(a, b)), Some(&(1, sum)));
            }
        }
    }

    // FusedOuterAgg over G-1 in-place arg merge.
    let outer_calls = [
        agg(Function::Sum, &[(2, SqlType::LONG)], SqlType::LONG, None),
        agg(Function::Sum, &[(3, SqlType::LONG)], SqlType::LONG, None),
        agg(Function::Max, &[(2, SqlType::LONG)], SqlType::LONG, None),
    ];
    let outer_spec = shared_spec(GroupSpec::new(&[], &outer_calls, &alloc).unwrap(), &alloc);
    // SAFETY: no dictionaries.
    let mut outer_grouping = unsafe {
        Grouping::new_outer_agg(
            Arc::clone(&spec),
            Arc::clone(&outer_spec),
            &[],
            &[],
            4,
            0,
            0,
            &alloc,
        )
    }
    .unwrap();
    outer_grouping.partitioning = Partitioning { prior_bits: 0, bits: 4 };
    outer_grouping.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 64,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let per = k0.len() / 4;
    for d in 0..4 {
        let lo = d * per;
        let hi = if d == 3 { k0.len() } else { lo + per };
        let cols = [
            fixed_col(&k0[lo..hi], SqlType::LONG),
            fixed_col(&k1[lo..hi], SqlType::INT),
            fixed_col(&v0[lo..hi], SqlType::SHORT),
        ];
        let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let input = GroupInput {
            columns: &cols,
            rows: hi - lo,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { driver.push(&outer_grouping, &input) }.unwrap();
        outer_grouping.finish(&mut driver).unwrap();
    }
    run_rounds(&outer_grouping, &spec, &alloc, 4);
    let mut ob = RowBatch::new(&alloc);
    outer_grouping.outer_read(&mut ob).unwrap();
    let orows = read(ob.columns(), ob.rows());
    assert_eq!(orows.len(), 1);
    let tot_rows: i64 = oracle.values().map(|v| v.0).sum();
    let tot_sum: i64 = oracle.values().map(|v| v.1).sum();
    assert_eq!(
        i64::from_le_bytes(orows[0][0].as_ref().unwrap()[..].try_into().unwrap()),
        tot_rows
    );
    assert_eq!(
        i64::from_le_bytes(orows[0][1].as_ref().unwrap()[..].try_into().unwrap()),
        tot_sum
    );
    assert_eq!(
        i64::from_le_bytes(orows[0][2].as_ref().unwrap()[..].try_into().unwrap()),
        16
    );

    // CountOnly (`SELECT COUNT(DISTINCT k0, k1)`) over G-1 in-place count_distinct_inplace.
    let count_spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::INT)], &[], &alloc).unwrap(),
        &alloc,
    );
    let mut count_grouping =
        Grouping::new_count_only(Arc::clone(&count_spec), 4, 0, 0, &alloc).unwrap();
    count_grouping.partitioning = Partitioning { prior_bits: 0, bits: 4 };
    count_grouping.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 64,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    for d in 0..4 {
        let lo = d * per;
        let hi = if d == 3 { k0.len() } else { lo + per };
        let cols = [
            fixed_col(&k0[lo..hi], SqlType::LONG),
            fixed_col(&k1[lo..hi], SqlType::INT),
        ];
        let mut driver = GroupDriver::new(Arc::clone(&count_spec), &alloc).unwrap();
        let input = GroupInput {
            columns: &cols,
            rows: hi - lo,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { driver.push(&count_grouping, &input) }.unwrap();
        count_grouping.finish(&mut driver).unwrap();
    }
    run_rounds(&count_grouping, &count_spec, &alloc, 4);
    assert_eq!(count_grouping.count().unwrap(), oracle.len());

    drop((
        ob,
        outer_grouping,
        outer_spec,
        count_grouping,
        count_spec,
        spec,
        alloc,
    ));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn g1_inplace_dead_row_compaction_and_resplit_exact_parity() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let calls = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
        &alloc,
    );

    // 1) Low-cardinality mostly-dead partition (>75% dead, >64 KiB) triggers `compact_to_stored`.
    let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc).unwrap();
    grouping.partitioning = Partitioning { prior_bits: 0, bits: 1 };
    grouping.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 64,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let n = 40_000usize;
    let mut keys = Vec::with_capacity(n);
    let mut vals = Vec::with_capacity(n);
    let mut oracle: HashMap<i64, (i64, i64)> = HashMap::new();
    for i in 0..n {
        // First 1,000 unique to trigger Pass::Skip, then 39,000 rows over only 50 keys (>95% dead!).
        let k = if i < 1_000 {
            100_000 + i as i64
        } else {
            (i % 50) as i64
        };
        let v = (i % 13) as i64 - 6;
        keys.push(k);
        vals.push(v);
        let e = oracle.entry(k).or_insert((0, 0));
        e.0 += 1;
        e.1 += v;
    }
    for d in 0..2 {
        let lo = d * (n / 2);
        let hi = lo + (n / 2);
        let cols = [
            fixed_col(&keys[lo..hi], SqlType::LONG),
            fixed_col(&vals[lo..hi], SqlType::LONG),
        ];
        let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let input = GroupInput {
            columns: &cols,
            rows: hi - lo,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { driver.push(&grouping, &input) }.unwrap();
        grouping.finish(&mut driver).unwrap();
    }
    run_rounds(&grouping, &spec, &alloc, 2);
    assert_eq!(grouping.count().unwrap(), oracle.len());
    let rows = read_all_rows(&grouping, &spec, &alloc);
    assert_eq!(rows.len(), oracle.len());
    for r in &rows {
        let k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
        let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
        let s = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
        assert_eq!(oracle.get(&k), Some(&(c, s)));
    }

    // 2) Resplit with `bits = 1` and >120,000 unique keys (>RESPLIT_MAX_GROUPS per partition).
    let mut g2 = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc).unwrap();
    g2.partitioning = Partitioning { prior_bits: 0, bits: 1 };
    g2.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 64,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let n2 = 150_000usize;
    let keys2: Vec<i64> = (0..n2 as i64).map(|i| i % 140_000).collect();
    let vals2: Vec<i64> = (0..n2 as i64).map(|i| i & 31).collect();
    let mut oracle2: HashMap<i64, (i64, i64)> = HashMap::new();
    for i in 0..n2 {
        let e = oracle2.entry(keys2[i]).or_insert((0, 0));
        e.0 += 1;
        e.1 += vals2[i];
    }
    for d in 0..2 {
        let lo = d * (n2 / 2);
        let hi = lo + (n2 / 2);
        let cols = [
            fixed_col(&keys2[lo..hi], SqlType::LONG),
            fixed_col(&vals2[lo..hi], SqlType::LONG),
        ];
        let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let input = GroupInput {
            columns: &cols,
            rows: hi - lo,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { driver.push(&g2, &input) }.unwrap();
        g2.finish(&mut driver).unwrap();
    }
    run_rounds(&g2, &spec, &alloc, 2);
    assert!(
        g2.parts().unwrap() > 2,
        "expected Resplit to split into >2 sub-partitions"
    );
    assert_eq!(g2.count().unwrap(), oracle2.len());
    let rows2 = read_all_rows(&g2, &spec, &alloc);
    assert_eq!(rows2.len(), oracle2.len());
    for r in &rows2 {
        let k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
        let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
        let s = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
        assert_eq!(oracle2.get(&k), Some(&(c, s)));
    }

    drop((grouping, g2, spec, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn g4_guard1_adaptive_partition_bits_all_rules() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let calls = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Sum, &[(2, SqlType::SHORT)], SqlType::LONG, None),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::INT)], &calls, &alloc).unwrap(),
        &alloc,
    );
    // `arg_row.row_size == 16` -> `target_per_part = 65_536` (`256 * target = 16.77M`, `1024 * target = 67.1M`).
    let mut g = Grouping::new(Arc::clone(&spec), 8, 0, 0, &alloc).unwrap();
    // Small and 8M queries stay at base bits = 8 (256 parts) -- zero seesaw!
    g.set_expected_rows_filtered(100_000, false);
    assert_eq!(g.effective_partitioning().bits, 8);
    g.set_expected_rows_filtered(8_000_000, false);
    assert_eq!(g.effective_partitioning().bits, 8);

    // Unfiltered > 256 * target (24M) scales to bits = 10 (1,024 parts); > 1024 * target (70M) -> bits = 11 (2,048 parts).
    g.set_expected_rows_filtered(24_000_000, false);
    assert_eq!(g.effective_partitioning().bits, 10);
    g.set_expected_rows_filtered(70_000_000, false);
    assert_eq!(g.effective_partitioning().bits, 11);

    // Known small key cardinality bound suppresses scale-up back to bits = 8.
    g.set_key_cardinality_bound(50_000);
    assert_eq!(g.effective_partitioning().bits, 8);
    g.set_key_cardinality_bound(0);
    assert_eq!(g.effective_partitioning().bits, 11);

    // Filtered < 20_000_000 stays at bits = 8; >= 20_000_000 scales to bits = 10 (1,024 parts).
    g.set_expected_rows_filtered(19_999_999, true);
    assert_eq!(g.effective_partitioning().bits, 8);
    g.set_expected_rows_filtered(20_000_000, true);
    assert_eq!(g.effective_partitioning().bits, 10);

    // Renew resets adaptive bits back to base.
    g.renew(8, &mut Excess::new(0));
    assert_eq!(g.effective_partitioning().bits, 8);

    // Tight query memory limit strictly bounds `drivers * (1 << bits) * 8 KiB <= query_limit / 4`.
    let tas_lim = TestAllocatorState::new().with_memory_tracker();
    tas_lim.set_tracker_limit(256 << 20); // limit/4 = 64 MiB
    let alloc_lim = tas_lim.allocator();
    let spec_lim = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::INT)], &calls, &alloc_lim).unwrap(),
        &alloc_lim,
    );
    // 16 drivers * 2048 * 8 KiB = 256 MiB > 64 MiB -> capped down to bits = 9 (16*512*8 KiB = 64 MiB)!
    let g_lim = Grouping::new(Arc::clone(&spec_lim), 16, 0, 0, &alloc_lim).unwrap();
    g_lim.set_expected_rows_filtered(100_000_000, false);
    let b = g_lim.effective_partitioning().bits;
    assert_eq!(b, 9);
    assert!(16usize * (1usize << b) * (8 << 10) <= (256 << 20) / 4);

    drop((g, spec, alloc, g_lim, spec_lim, alloc_lim));
    assert_eq!(tas.rss_mem_used(), 0);
    assert_eq!(tas_lim.rss_mem_used(), 0);
}

#[test]
fn g4_guard2_guard3_guard4_swwc_and_adaptive_nt_threshold_all_tiers() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Guard 2: fixed 8 KiB chunk cap on `bits = 10`, while Join default (`of_partitions`) stays 0.
    let part10 = Partitioning { prior_bits: 0, bits: 10 };
    let mut spread_default = Spread::of_partitions(part10, &alloc).unwrap();
    let mut spread_fixed = Spread::of_partitions_fixed_chunk(part10, 8 << 10, &alloc).unwrap();
    // Write 40 KiB into partition 0 of fixed spread via `add_line_64_raw_unchecked` -> all 64B aligned!
    for _ in 0..640 {
        let p = unsafe { spread_fixed.add_line_64_raw_unchecked(0) }.unwrap();
        assert_eq!(
            (p as usize) % 64,
            0,
            "fresh SWWC line destination must be 64-byte aligned"
        );
    }
    spread_fixed.add_rows(640 * 4);
    // MEDIUM-3: mixing unaligned `place` writes (e.g. 16B) before `add_line_64_raw_unchecked`
    // reuses the current 8 KiB chunk instead of abandoning it!
    let mut unaligned_spread = Spread::of_partitions_fixed_chunk(part10, 8 << 10, &alloc).unwrap();
    let mut one_dst = [0u64; 1];
    unaligned_spread
        .place(part10, &[0u64], 16, &mut one_dst)
        .unwrap();
    let line_after_unaligned = unsafe { unaligned_spread.add_line_64_raw_unchecked(0) }.unwrap();
    assert_eq!(
        line_after_unaligned as u64,
        one_dst[0] + 16,
        "add_line_64 must reuse remaining space in current chunk instead of abandoning it"
    );
    unaligned_spread.add_rows(4);
    drop(unaligned_spread);
    let mut bufs_fixed = crate::allocator::AcVec::new_in(alloc.clone());
    spread_fixed.take(part10, 0, 16, &mut bufs_fixed).unwrap();
    assert_eq!(bufs_fixed.len(), 1);
    assert_eq!(bufs_fixed[0].fixed_chunk(), 8 << 10);
    // Default spread (used by Join) must leave `fixed_chunk == 0`.
    let mut t = [0u64; 1];
    spread_default.place(part10, &[0u64], 16, &mut t).unwrap();
    let mut bufs_def = crate::allocator::AcVec::new_in(alloc.clone());
    spread_default.take(part10, 0, 16, &mut bufs_def).unwrap();
    assert_eq!(bufs_def[0].fixed_chunk(), 0);
    drop((bufs_fixed, bufs_def, spread_default, spread_fixed));

    // Guards 3 & 4: SWWC across all strides {8, 16, 32, 64} and all SIMD tiers (including Scalar).
    let part = Partitioning { prior_bits: 0, bits: 5 }; // 32 partitions
    for &isa in Isa::ALL {
        let Ok(tier) = Tier::new(isa) else {
            continue;
        };
        for &stride in &[8usize, 16, 32, 64] {
            let mut spread = Spread::of_partitions_fixed_chunk(part, 8 << 10, &alloc).unwrap();
            let mut swwc = SwwcBuffer::try_new(part, stride, &alloc)
                .unwrap()
                .expect("expected SWWC for power-of-2 stride");

            // Below 8 MiB threshold -> MUST stay cached (`has_nt_stores() == false`)!
            let mut spilled_bytes = 0usize;
            let small_rows = 200usize;
            let mut staged = vec![0u8; small_rows * stride];
            let mut hashes = vec![0u64; small_rows];
            for i in 0..small_rows {
                hashes[i] = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
                staged[i * stride..i * stride + 8].copy_from_slice(&(i as u64).to_le_bytes());
            }
            // SAFETY: `staged` holds `small_rows * stride` readable bytes.
            unsafe {
                swwc.scatter_staged(
                    tier,
                    part,
                    &hashes,
                    staged.as_ptr(),
                    small_rows,
                    &mut spread,
                    &mut spilled_bytes,
                )
                .unwrap();
            }
            assert!(
                !swwc.has_nt_stores() && !swwc.has_crossed_nt_threshold(),
                "spilled_bytes < 8 MiB must NOT cross NT threshold (tier={tier:?} stride={stride})"
            );

            // Push past 8 MiB threshold -> MUST cross NT threshold (and emit NT on 64B-line targets)!
            spilled_bytes = NT_STORE_THRESHOLD_BYTES;
            let nt_rows = 300usize;
            let mut nt_staged = vec![0u8; nt_rows * stride];
            let mut nt_hashes = vec![0u64; nt_rows];
            for i in 0..nt_rows {
                let id = (small_rows + i) as u64;
                nt_hashes[i] = id.wrapping_mul(0xBF58_476D_1CE4_E5B9);
                nt_staged[i * stride..i * stride + 8].copy_from_slice(&id.to_le_bytes());
            }
            // SAFETY: `nt_staged` holds `nt_rows * stride` readable bytes.
            unsafe {
                swwc.scatter_staged(
                    tier,
                    part,
                    &nt_hashes,
                    nt_staged.as_ptr(),
                    nt_rows,
                    &mut spread,
                    &mut spilled_bytes,
                )
                .unwrap();
            }
            assert!(
                swwc.has_crossed_nt_threshold(),
                "spilled_bytes >= 8 MiB must cross NT threshold (tier={tier:?} stride={stride})"
            );
            assert_eq!(
                swwc.has_nt_stores(),
                HAS_FULL_LINE_64_NT,
                "NT store activation must match target full-line NT capability (tier={tier:?} stride={stride})"
            );
            swwc.flush_all(tier, &mut spread, &mut spilled_bytes)
                .unwrap();
            assert_eq!(swwc.pending_rows(), 0);
            assert!(
                !swwc.has_nt_stores() && !swwc.has_crossed_nt_threshold(),
                "flush_all must issue fence and clear flags"
            );

            // Verify every single scattered row (both cached + NT + partial tail) arrived intact!
            let mut seen_ids = Vec::with_capacity(small_rows + nt_rows);
            let mut bufs = crate::allocator::AcVec::new_in(alloc.clone());
            let mut runs = crate::allocator::AcVec::new_in(alloc.clone());
            for p in 0..part.count() {
                bufs.clear();
                spread.take(part, p, stride, &mut bufs).unwrap();
                for buf in bufs.iter_mut() {
                    runs.clear();
                    buf.runs(stride, &mut runs).unwrap();
                    for run in runs.iter() {
                        for r in 0..run.rows {
                            let addr = run.start as u64 + (r * stride) as u64;
                            // SAFETY: `addr` holds valid scattered row.
                            let id = unsafe { (addr as *const u64).read_unaligned() };
                            seen_ids.push(id);
                        }
                    }
                }
            }
            seen_ids.sort_unstable();
            let expected: Vec<u64> = (0..(small_rows + nt_rows) as u64).collect();
            assert_eq!(seen_ids, expected, "tier={tier:?} stride={stride}");
        }
    }
    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn high_card_oom_sweep_zero_leaks_across_g1_g2_g3_g4() {
    let calls = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Sum, &[(2, SqlType::SHORT)], SqlType::LONG, None),
    ];
    let n = 8_000usize;
    let k0: Vec<i64> = (0..n as i64)
        .map(|i| if i % 4 == 0 { i % 30 } else { i })
        .collect();
    let k1: Vec<i32> = (0..n as i32).collect();
    let v0: Vec<i16> = (0..n).map(|i| (i % 50) as i16).collect();

    for &limit in &[32 << 10, 128 << 10, 512 << 10, 2 << 20] {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let alloc = tas.allocator();
        if let Ok(spec_raw) =
            GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::INT)], &calls, &alloc)
        {
            if let Ok(spec) = Arc::try_new_in(spec_raw, alloc.clone()) {
                if let Ok(mut g) = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc) {
                    g.set_expected_rows_filtered(100_000_000, false);
                    g.limits = Limits {
                        run_groups: 32,
                        watched_groups: 64,
                        max_groups: 64,
                        watched_rows: 128,
                        skipped_rows: 1 << 20,
                        compacted_rows: 2_048,
                    };
                    let mut ok = true;
                    for d in 0..4 {
                        let lo = d * (n / 4);
                        let hi = lo + (n / 4);
                        let cols = [
                            fixed_col(&k0[lo..hi], SqlType::LONG),
                            fixed_col(&k1[lo..hi], SqlType::INT),
                            fixed_col(&v0[lo..hi], SqlType::SHORT),
                        ];
                        if let Ok(mut driver) = GroupDriver::new(Arc::clone(&spec), &alloc) {
                            let input = GroupInput {
                                columns: &cols,
                                rows: hi - lo,
                                tokens: Tokens::From(0),
                                lasting: &[],
                            };
                            if unsafe { driver.push(&g, &input) }.is_err()
                                || g.finish(&mut driver).is_err()
                            {
                                ok = false;
                                break;
                            }
                        } else {
                            ok = false;
                            break;
                        }
                    }
                    if ok {
                        while let Ok(RoundStep::Tasks(tasks)) = g.next_round_step() {
                            if tasks == 0 {
                                break;
                            }
                            if let Ok(mut d) = GroupDriver::new(Arc::clone(&spec), &alloc) {
                                for t in 0..tasks {
                                    if g.merge(&mut d, t).is_err() {
                                        break;
                                    }
                                }
                            } else {
                                break;
                            }
                        }
                    }
                }
            }
        }
        drop(alloc);
        assert_eq!(
            tas.rss_mem_used(),
            0,
            "memory leak detected under query_limit={limit}"
        );
    }
}

#[test]
fn m6_1_hashless_pair_stored_groups_fallback_rebuild_compact_and_resplit() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    // (LONG, INT) + SUM(SHORT) -> 16B hashless compact pair (`is_hashless_pair == true`).
    let calls = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Sum, &[(2, SqlType::SHORT)], SqlType::LONG, None),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::INT)], &calls, &alloc).unwrap(),
        &alloc,
    );
    let ar = spec.arg_row.as_ref().expect("expected compact arg_row");
    assert!(ar.is_hashless_pair);
    assert_eq!(ar.row_size, 16);

    // Part A: High dup (>50% duplicates, >=4 parts, >64 groups/part) so partition 0 measures
    // live < 75% (`prefers_inplace_arg() == false`) and partitions 1..15 fall back to
    // `StoredGroups::merge_arg_chunk` + `Lines::rebuild`, AND `compacted_rows = 4_096` triggers
    // driver-side `compact_step` over hashless compact pairs!
    let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
    g.partitioning = Partitioning { prior_bits: 0, bits: 4 };
    g.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 64,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 4_096,
    };
    let n = 60_000usize;
    let mut k0 = Vec::with_capacity(n);
    let mut k1 = Vec::with_capacity(n);
    let mut v0 = Vec::with_capacity(n);
    let mut oracle: HashMap<(i64, i32), (i64, i64)> = HashMap::new();
    for i in 0..n {
        // 8,000 distinct keys repeated ~7.5x each (~500 groups/part, >85% duplicates!).
        // First 1,500 rows are unique so drivers quickly enter `Pass::Skip` before repeating.
        let key_id = if i < 1_500 {
            100_000 + i as i64
        } else {
            (i % 8_000) as i64
        };
        let a = key_id;
        let b = (key_id as i32).wrapping_mul(17) ^ 0x5A5A;
        let v = ((i % 251) as i16) - 125;
        k0.push(a);
        k1.push(b);
        v0.push(v);
        let e = oracle.entry((a, b)).or_insert((0, 0));
        e.0 += 1;
        e.1 += v as i64;
    }
    let per = n / 4;
    for d in 0..4 {
        let lo = d * per;
        let hi = lo + per;
        let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        for off in (lo..hi).step_by(1_024) {
            let end = (off + 1_024).min(hi);
            let cols = [
                fixed_col(&k0[off..end], SqlType::LONG),
                fixed_col(&k1[off..end], SqlType::INT),
                fixed_col(&v0[off..end], SqlType::SHORT),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { driver.push(&g, &input) }.unwrap();
        }
        g.finish(&mut driver).unwrap();
    }
    run_rounds(&g, &spec, &alloc, 4);
    assert_eq!(g.count().unwrap(), oracle.len());
    let rows = read_all_rows(&g, &spec, &alloc);
    assert_eq!(rows.len(), oracle.len());
    for r in &rows {
        let a = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
        let b = i32::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
        let c = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
        let s = i64::from_le_bytes(r[3].as_ref().unwrap()[..].try_into().unwrap());
        assert_eq!(oracle.get(&(a, b)), Some(&(c, s)));
    }

    // Part B: Hashless compact pairs hitting `sample_distinct` + `Resplit` (`bits = 1`, >140k keys).
    let mut g2 = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc).unwrap();
    g2.partitioning = Partitioning { prior_bits: 0, bits: 1 };
    g2.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 64,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let n2 = 160_000usize;
    let mut k0_2 = Vec::with_capacity(n2);
    let mut k1_2 = Vec::with_capacity(n2);
    let mut v0_2 = Vec::with_capacity(n2);
    let mut oracle2: HashMap<(i64, i32), (i64, i64)> = HashMap::new();
    for i in 0..n2 {
        let id = (i % 150_000) as i64;
        let a = id;
        let b = (id as i32).wrapping_mul(31);
        let v = (i % 19) as i16 - 9;
        k0_2.push(a);
        k1_2.push(b);
        v0_2.push(v);
        let e = oracle2.entry((a, b)).or_insert((0, 0));
        e.0 += 1;
        e.1 += v as i64;
    }
    for d in 0..2 {
        let lo = d * (n2 / 2);
        let hi = lo + (n2 / 2);
        let cols = [
            fixed_col(&k0_2[lo..hi], SqlType::LONG),
            fixed_col(&k1_2[lo..hi], SqlType::INT),
            fixed_col(&v0_2[lo..hi], SqlType::SHORT),
        ];
        let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let input = GroupInput {
            columns: &cols,
            rows: hi - lo,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { driver.push(&g2, &input) }.unwrap();
        g2.finish(&mut driver).unwrap();
    }
    run_rounds(&g2, &spec, &alloc, 2);
    assert!(
        g2.parts().unwrap() > 2,
        "expected Resplit on hashless compact pair partitions"
    );
    assert_eq!(g2.count().unwrap(), oracle2.len());
    let rows2 = read_all_rows(&g2, &spec, &alloc);
    assert_eq!(rows2.len(), oracle2.len());
    for r in &rows2 {
        let a = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
        let b = i32::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
        let c = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
        let s = i64::from_le_bytes(r[3].as_ref().unwrap()[..].try_into().unwrap());
        assert_eq!(oracle2.get(&(a, b)), Some(&(c, s)));
    }

    drop((g, g2, spec, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m6_4_group_reader_fetch_inplace_arg_word32_packed4_and_hashed_varchar() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let mut rng = StdRng::seed_from_u64(0x66_0004);

    // (a) `Word32` packed4 (`row_size == 8`): INT key + COUNT(*) + SUM(SHORT).
    {
        let calls = [
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &[(1, SqlType::SHORT)], SqlType::LONG, None),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc).unwrap(),
            &alloc,
        );
        assert_eq!(spec.arg_row.as_ref().unwrap().row_size, 8);
        let mut g = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc).unwrap();
        g.partitioning = Partitioning { prior_bits: 0, bits: 4 };
        g.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 64,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let n = 20_000usize;
        let mut ks = Vec::with_capacity(n);
        let mut vs = Vec::with_capacity(n);
        let mut oracle: HashMap<i32, (i64, i64)> = HashMap::new();
        for i in 0..n {
            let k = if i % 10 == 0 {
                (i / 10 % 100) as i32
            } else {
                100_000 + i as i32
            };
            let v = (i % 50) as i16 - 25;
            ks.push(k);
            vs.push(v);
            let e = oracle.entry(k).or_insert((0, 0));
            e.0 += 1;
            e.1 += v as i64;
        }
        for d in 0..2 {
            let lo = d * (n / 2);
            let hi = lo + (n / 2);
            let cols = [
                fixed_col(&ks[lo..hi], SqlType::INT),
                fixed_col(&vs[lo..hi], SqlType::SHORT),
            ];
            let mut dr = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let input = GroupInput {
                columns: &cols,
                rows: hi - lo,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { dr.push(&g, &input) }.unwrap();
            g.finish(&mut dr).unwrap();
        }
        run_rounds(&g, &spec, &alloc, 2);
        assert_eq!(g.count().unwrap(), oracle.len());
        // Direct zero-state singleton sequential read.
        let seq = read_all_rows(&g, &spec, &alloc);
        assert_eq!(seq.len(), oracle.len());
        for r in &seq {
            let k = i32::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
            let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            let s = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(oracle.get(&k), Some(&(c, s)));
        }
        // Random `GroupReader::fetch` over all partitions.
        let mut ids = Vec::new();
        for p in 0..g.parts().unwrap() {
            for r in 0..g.part(p).unwrap().groups {
                ids.push(((p as u64) << 44) | (r as u64));
            }
        }
        let picked: Vec<u64> = (0..1_000)
            .map(|_| ids[rng.random_range(0..ids.len())])
            .collect();
        let id_col = ColumnDesc {
            layout: layout::ROW_ID,
            data: picked.as_ptr() as u64,
            data_size: std::mem::size_of_val(picked.as_slice()) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let mut fetch = RowFetch::new(false, None, &alloc);
        unsafe { fetch.add(&id_col, picked.len()) }.unwrap();
        let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
        let mut out_batch = RowBatch::new(&alloc);
        unsafe { reader.fetch(&g, &mut fetch, &mut out_batch) }.unwrap();
        let fetched = read(out_batch.columns(), out_batch.rows());
        assert_eq!(fetched.len(), picked.len());
        for r in &fetched {
            let k = i32::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
            let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            let s = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(oracle.get(&k), Some(&(c, s)));
        }
    }

    // (b) `HashedGeneric` VARCHAR (inline, external >12B, empty, NULL) with `set_keep_texts(true)`
    //     + `GroupReader::fetch` surviving `Grouping::renew`!
    {
        let calls = [
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &[(1, SqlType::SHORT)], SqlType::LONG, None),
            agg(Function::Avg, &[(2, SqlType::SHORT)], SqlType::DOUBLE, None),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, &alloc).unwrap(),
            &alloc,
        );
        let ar = spec.arg_row.as_ref().expect("expected VARCHAR arg_row");
        assert!(!ar.is_hashless_pair);
        let mut g = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc).unwrap();
        g.partitioning = Partitioning { prior_bits: 0, bits: 4 };
        g.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 64,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let n = 12_000usize;
        let mut rows_in: Vec<Row> = Vec::with_capacity(n);
        let mut oracle: HashMap<Option<Vec<u8>>, (i64, i64, i64)> = HashMap::new();
        for i in 0..n {
            let txt = match i % 20 {
                0 => None,
                1 => Some(Vec::new()),
                2 => Some(format!("dup_in_{}", i / 20 % 30).into_bytes()),
                3 => Some(format!("dup_external_varchar_payload_{:04}", i / 20 % 30).into_bytes()),
                _ if i % 2 == 0 => Some(format!("s_{i}").into_bytes()),
                _ => Some(format!("singleton_external_varchar_{i:08}_utf8").into_bytes()),
            };
            let v0 = (i % 40) as i16 - 20;
            let v1 = (i % 80) as i16 - 40;
            rows_in.push(vec![
                txt.clone(),
                Some(v0.to_le_bytes().to_vec()),
                Some(v1.to_le_bytes().to_vec()),
            ]);
            let e = oracle.entry(txt).or_insert((0, 0, 0));
            e.0 += 1;
            e.1 += v0 as i64;
            e.2 += v1 as i64;
        }
        let rel = Relation::new(
            vec![SqlType::VARCHAR, SqlType::SHORT, SqlType::SHORT],
            rows_in,
            1,
            &mut rng,
        );
        for d in 0..2 {
            let lo = d * (n / 2);
            let hi = lo + (n / 2);
            let b = rel.batch(&rel.rows[lo..hi], &mut rng);
            let mut dr = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let input = GroupInput {
                columns: &b.descs,
                rows: hi - lo,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { dr.push(&g, &input) }.unwrap();
            g.finish(&mut dr).unwrap();
        }
        run_rounds(&g, &spec, &alloc, 2);
        assert_eq!(g.count().unwrap(), oracle.len());

        let mut ids = Vec::new();
        for p in 0..g.parts().unwrap() {
            for r in 0..g.part(p).unwrap().groups {
                ids.push(((p as u64) << 44) | (r as u64));
            }
        }
        let picked: Vec<u64> = (0..1_000)
            .map(|_| ids[rng.random_range(0..ids.len())])
            .collect();
        let id_col = ColumnDesc {
            layout: layout::ROW_ID,
            data: picked.as_ptr() as u64,
            data_size: std::mem::size_of_val(picked.as_slice()) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let mut fetch = RowFetch::new(false, None, &alloc);
        unsafe { fetch.add(&id_col, picked.len()) }.unwrap();
        let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
        reader.set_keep_texts(true);
        let mut out_batch = RowBatch::new(&alloc);
        unsafe { reader.fetch(&g, &mut fetch, &mut out_batch) }.unwrap();
        assert!(out_batch.owns_all_varchar_texts());
        // Renew grouping BEFORE reading `out_batch` to prove `keeps_texts` copied every external text!
        g.renew(2, &mut Excess::new(usize::MAX));
        let fetched = read(out_batch.columns(), out_batch.rows());
        assert_eq!(fetched.len(), picked.len());
        for r in &fetched {
            let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            let s0 = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
            let a1 = f64::from_le_bytes(r[3].as_ref().unwrap()[..].try_into().unwrap());
            let &(ec, es0, es1) = oracle.get(&r[0]).expect("missing fetched VARCHAR key");
            assert_eq!(c, ec);
            assert_eq!(s0, es0);
            assert!((a1 - (es1 as f64 / ec as f64)).abs() < 1e-9);
        }
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m6_5_fused_topn_inplace_arg_secondary_sort_skip_first_nullable_count_and_two_stage() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Dataset: 24,000 rows over `(LONG, INT)` with `INT` (nullable), `DOUBLE` (with NaN & +/-Inf),
    // `SHORT` columns: 20 multi-row ties + 23,000 singletons!
    let calls = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Count, &[(2, SqlType::INT)], SqlType::LONG, None),
        agg(
            Function::Count,
            &[(3, SqlType::DOUBLE)],
            SqlType::LONG,
            None,
        ),
        agg(Function::Sum, &[(4, SqlType::SHORT)], SqlType::LONG, None),
        agg(
            Function::Min,
            &[(3, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
        ),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::INT)], &calls, &alloc).unwrap(),
        &alloc,
    );
    let mut k0 = Vec::with_capacity(24_000);
    let mut k1 = Vec::with_capacity(24_000);
    let mut v_i32 = Vec::with_capacity(24_000);
    let mut v_f64 = Vec::with_capacity(24_000);
    let mut v_i16 = Vec::with_capacity(24_000);
    // oracle: (count_star, count_i32, count_f64, sum_i16, min_f64)
    type OracleVal = (i64, i64, i64, i64, Option<f64>);
    let mut oracle: HashMap<(i64, i32), OracleVal> = HashMap::new();
    for g_id in 0..20i64 {
        // Groups 0..10 have count 6, groups 10..20 have count 6 (ties broken by k0 ASC!).
        for r in 0..6usize {
            let a = 100 - g_id; // Descending insertion order to stress tie-breaking by k0 ASC!
            let b = g_id as i32;
            let iv = if r == 0 { i32::MIN } else { (r as i32) * 3 };
            let fv = match r {
                0 => f64::NAN,
                1 => f64::INFINITY,
                2 => f64::NEG_INFINITY,
                _ => (r as f64) * 2.5 - 5.0,
            };
            let sv = (r as i16) + 1;
            k0.push(a);
            k1.push(b);
            v_i32.push(iv);
            v_f64.push(fv);
            v_i16.push(sv);
            let e = oracle.entry((a, b)).or_insert((0, 0, 0, 0, None));
            e.0 += 1;
            e.1 += i64::from(iv != i32::MIN);
            e.2 += i64::from(fv.is_finite());
            e.3 += sv as i64;
            if fv.is_finite() {
                e.4 = Some(e.4.map_or(fv, |m| m.min(fv)));
            }
        }
    }
    for i in 0..23_500usize {
        let a = 1_000 + i as i64;
        let b = (i as i32).wrapping_mul(11);
        let iv = if i % 7 == 0 { i32::MIN } else { i as i32 };
        let fv = match i % 11 {
            0 => f64::NAN,
            1 => f64::INFINITY,
            2 => f64::NEG_INFINITY,
            3 => -0.0,
            _ => (i % 100) as f64 - 50.0,
        };
        let sv = (i % 40) as i16 - 20;
        k0.push(a);
        k1.push(b);
        v_i32.push(iv);
        v_f64.push(fv);
        v_i16.push(sv);
        let e = oracle.entry((a, b)).or_insert((0, 0, 0, 0, None));
        e.0 += 1;
        e.1 += i64::from(iv != i32::MIN);
        e.2 += i64::from(fv.is_finite());
        e.3 += sv as i64;
        if fv.is_finite() {
            e.4 = Some(e.4.map_or(fv, |m| m.min(fv)));
        }
    }

    let push_all = |g: &mut Grouping| {
        g.partitioning = Partitioning { prior_bits: 0, bits: 4 };
        g.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 64,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let per = k0.len() / 4;
        for d in 0..4 {
            let lo = d * per;
            let hi = if d == 3 { k0.len() } else { lo + per };
            let cols = [
                fixed_col(&k0[lo..hi], SqlType::LONG),
                fixed_col(&k1[lo..hi], SqlType::INT),
                fixed_col(&v_i32[lo..hi], SqlType::INT),
                fixed_col(&v_f64[lo..hi], SqlType::DOUBLE),
                fixed_col(&v_i16[lo..hi], SqlType::SHORT),
            ];
            let mut dr = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let input = GroupInput {
                columns: &cols,
                rows: hi - lo,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { dr.push(g, &input) }.unwrap();
            g.finish(&mut dr).unwrap();
        }
        run_rounds(g, &spec, &alloc, 4);
    };

    let out_cols = [
        TypedColumn { column: 0, ty: SqlType::LONG.code() },
        TypedColumn { column: 1, ty: SqlType::INT.code() },
        TypedColumn { column: 2, ty: SqlType::LONG.code() },
        TypedColumn { column: 3, ty: SqlType::LONG.code() },
        TypedColumn { column: 4, ty: SqlType::LONG.code() },
        TypedColumn { column: 5, ty: SqlType::LONG.code() },
        TypedColumn { column: 6, ty: SqlType::DOUBLE.code() },
    ];

    // (a) Secondary sort key `ORDER BY COUNT(*) DESC, k0 ASC LIMIT 5, 10` (`skip_first = 5`!).
    {
        let sort_keys = [
            KeyDesc {
                column: 2, // COUNT(*)
                ty: SqlType::LONG.code(),
                flags: key_flags::DESC,
                symbol_count: 0,
            },
            KeyDesc {
                column: 0, // k0 ASC
                ty: SqlType::LONG.code(),
                flags: 0,
                symbol_count: 0,
            },
        ];
        let order_spec = order_by::Spec {
            keys: &sort_keys,
            dictionaries: &[0, 0],
            columns: &out_cols,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit { rows: 15, is_first: true, is_presorted: false },
            skip_first: 5,
            skip_last: 0,
            drivers: 4,
            expected_rows: 0,
        };
        let mut g =
            unsafe { Grouping::new_topn(Arc::clone(&spec), &order_spec, &[], 4, 0, 0, &alloc) }
                .unwrap();
        push_all(&mut g);
        assert_eq!(g.topn_rows().unwrap(), 10);
        let mut ob = RowBatch::new(&alloc);
        g.topn_read(0, 10, &mut ob).unwrap();
        let got = read(ob.columns(), ob.rows());
        assert_eq!(got.len(), 10);
        // Ranks 5..15 of k0 in 81..=100 (all with count == 6) must be k0 = 86..=95!
        for (i, r) in got.iter().enumerate() {
            let a = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
            let b = i32::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            let c0 = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
            let c1 = i64::from_le_bytes(r[3].as_ref().unwrap()[..].try_into().unwrap());
            let c2 = i64::from_le_bytes(r[4].as_ref().unwrap()[..].try_into().unwrap());
            let s = i64::from_le_bytes(r[5].as_ref().unwrap()[..].try_into().unwrap());
            let mn = f64::from_le_bytes(r[6].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(a, 86 + i as i64);
            let &(ec0, ec1, ec2, es, emn) = oracle.get(&(a, b)).unwrap();
            assert_eq!((c0, c1, c2, s), (ec0, ec1, ec2, es));
            assert_eq!(mn.to_bits(), emn.unwrap_or(f64::NAN).to_bits());
        }
    }

    // (b) Two-stage `should_two_stage` (`ORDER BY k0 ASC LIMIT 10` with 5 extra projected columns!).
    {
        let sort_keys = [KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        }];
        let order_spec = order_by::Spec {
            keys: &sort_keys,
            dictionaries: &[0],
            columns: &out_cols,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit { rows: 10, is_first: true, is_presorted: false },
            skip_first: 0,
            skip_last: 0,
            drivers: 4,
            expected_rows: 0,
        };
        let mut g =
            unsafe { Grouping::new_topn(Arc::clone(&spec), &order_spec, &[], 4, 0, 0, &alloc) }
                .unwrap();
        push_all(&mut g);
        assert_eq!(g.topn_rows().unwrap(), 10);
        let mut ob = RowBatch::new(&alloc);
        g.topn_read(0, 10, &mut ob).unwrap();
        let got = read(ob.columns(), ob.rows());
        assert_eq!(got.len(), 10);
        // Smallest 10 k0 values are 81..=90 (all multi-row groups) with exact aggregates!
        for (i, r) in got.iter().enumerate() {
            let a = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
            let b = i32::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            let c0 = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
            let c1 = i64::from_le_bytes(r[3].as_ref().unwrap()[..].try_into().unwrap());
            let c2 = i64::from_le_bytes(r[4].as_ref().unwrap()[..].try_into().unwrap());
            let s = i64::from_le_bytes(r[5].as_ref().unwrap()[..].try_into().unwrap());
            let mn = f64::from_le_bytes(r[6].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(a, 81 + i as i64);
            let &(ec0, ec1, ec2, es, emn) = oracle.get(&(a, b)).unwrap();
            assert_eq!((c0, c1, c2, s), (ec0, ec1, ec2, es));
            assert_eq!(mn.to_bits(), emn.unwrap_or(f64::NAN).to_bits());
        }
    }

    // (c) Direct zero-state singleton read of nullable `COUNT(INT)`, `COUNT(DOUBLE)` (NaN & +/-Inf!),
    //     `MIN(DOUBLE)` (NaN & +/-Inf!) on all 23,520 groups via `GroupReader::next`.
    {
        let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        push_all(&mut g);
        let rows = read_all_rows(&g, &spec, &alloc);
        assert_eq!(rows.len(), oracle.len());
        for r in &rows {
            let a = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
            let b = i32::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            let c0 = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
            let c1 = i64::from_le_bytes(r[3].as_ref().unwrap()[..].try_into().unwrap());
            let c2 = i64::from_le_bytes(r[4].as_ref().unwrap()[..].try_into().unwrap());
            let s = i64::from_le_bytes(r[5].as_ref().unwrap()[..].try_into().unwrap());
            let mn = f64::from_le_bytes(r[6].as_ref().unwrap()[..].try_into().unwrap());
            let &(ec0, ec1, ec2, es, emn) = oracle.get(&(a, b)).unwrap();
            assert_eq!((c0, c1, c2, s), (ec0, ec1, ec2, es));
            match emn {
                None => assert!(mn.is_nan(), "expected NaN for ({a}, {b}), got {mn}"),
                Some(v) => assert_eq!(mn.to_bits(), v.to_bits()),
            }
        }
    }

    drop((spec, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m6_6_compact_pair_hash_all_fixed_types_and_simd_8_lane() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let n = 128usize;
    let mut rng = StdRng::seed_from_u64(0x66_0006);

    let uuids: Vec<[u64; 2]> = (0..n)
        .map(|i| {
            if i == 0 {
                [u64::MAX, u64::MAX]
            } else {
                [rng.random::<u64>(), rng.random::<u64>()]
            }
        })
        .collect();
    let d8: Vec<i8> = (0..n)
        .map(|i| {
            if i == 0 {
                i8::MIN
            } else {
                (i as i8).wrapping_mul(3)
            }
        })
        .collect();
    let d16: Vec<i16> = (0..n)
        .map(|i| {
            if i == 0 {
                i16::MIN
            } else {
                (i as i16).wrapping_mul(7)
            }
        })
        .collect();
    let d32: Vec<i32> = (0..n)
        .map(|i| {
            if i == 0 {
                i32::MIN
            } else {
                (i as i32).wrapping_mul(11)
            }
        })
        .collect();
    let d64: Vec<i64> = (0..n)
        .map(|i| {
            if i == 0 {
                i64::MIN
            } else {
                (i as i64).wrapping_mul(19)
            }
        })
        .collect();
    let d128: Vec<[u64; 2]> = (0..n)
        .map(|i| {
            if i == 0 {
                [0, i64::MIN as u64]
            } else {
                [rng.random::<u64>(), rng.random::<u64>()]
            }
        })
        .collect();
    let chars: Vec<u16> = (0..n)
        .map(|i| if i == 0 { 0 } else { (i as u16) + 65 })
        .collect();
    let bools: Vec<u8> = (0..n).map(|i| (i & 1) as u8).collect();
    let geob: Vec<i8> = (0..n)
        .map(|i| if i == 0 { -1 } else { (i % 31) as i8 })
        .collect();
    let geos: Vec<i16> = (0..n)
        .map(|i| if i == 0 { -1 } else { (i as i16) * 5 })
        .collect();
    let geoi: Vec<i32> = (0..n)
        .map(|i| if i == 0 { -1 } else { (i as i32) * 13 })
        .collect();
    let geol: Vec<i64> = (0..n)
        .map(|i| if i == 0 { -1 } else { (i as i64) * 29 })
        .collect();
    let syms: Vec<i32> = (0..n)
        .map(|i| if i == 0 { i32::MIN } else { (i % 20) as i32 })
        .collect();
    let ipv4: Vec<u32> = (0..n)
        .map(|i| if i == 0 { 0 } else { 0x0A00_0000 | (i as u32) })
        .collect();

    let ty_d8 = SqlType::decimal(2, 0);
    let ty_d16 = SqlType::decimal(4, 1);
    let ty_d32 = SqlType::decimal(9, 2);
    let ty_d64 = SqlType::decimal(18, 4);
    let ty_d128 = SqlType::decimal(38, 6);
    let ty_gb = SqlType::geohash(5);
    let ty_gs = SqlType::geohash(15);
    let ty_gi = SqlType::geohash(30);
    let ty_gl = SqlType::geohash(60);

    let cols = [
        fixed_col(&uuids, SqlType::UUID),
        fixed_col(&d8, ty_d8),
        fixed_col(&d16, ty_d16),
        fixed_col(&d32, ty_d32),
        fixed_col(&d64, ty_d64),
        fixed_col(&d128, ty_d128),
        fixed_col(&chars, SqlType::CHAR),
        fixed_col(&bools, SqlType::BOOLEAN),
        fixed_col(&geob, ty_gb),
        fixed_col(&geos, ty_gs),
        fixed_col(&geoi, ty_gi),
        fixed_col(&geol, ty_gl),
        fixed_col(&syms, SqlType::SYMBOL),
        fixed_col(&ipv4, SqlType::IPV4),
    ];

    // Every combination sums to `9..=16` bytes (`KeyForm::Hash` with `is_pair(&layout) == true`).
    let combos: &[&[(u32, SqlType)]] = &[
        &[(0, SqlType::UUID)],
        &[(5, ty_d128)],
        &[(4, ty_d64), (3, ty_d32)],
        &[
            (4, ty_d64),
            (1, ty_d8),
            (2, ty_d16),
            (6, SqlType::CHAR),
            (7, SqlType::BOOLEAN),
        ],
        &[(11, ty_gl), (8, ty_gb), (9, ty_gs), (10, ty_gi)],
        &[(11, ty_gl), (12, SqlType::SYMBOL)],
        &[(11, ty_gl), (12, SqlType::SYMBOL), (13, SqlType::IPV4)],
    ];

    for &combo in combos {
        let parts: Vec<KeyPart> = combo
            .iter()
            .map(|&(_, ty)| KeyPart { ty, is_null_equal: true })
            .collect();
        let col_ids: Vec<u32> = combo.iter().map(|&(c, _)| c).collect();
        let shape = KeyShape::new(&parts, &alloc).unwrap();
        let layout = shape.layout(&alloc).unwrap();
        let desc = CompactPairHash::from_pair_layout(&layout);
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            let mut reader = KeyReader::new(&shape, &alloc).unwrap();
            unsafe {
                assert!(reader
                    .read_columns(&shape, &cols, &col_ids, n, tier)
                    .unwrap()
                    .is_none());
            }
            reader.fill_words(n, SymbolKeys::Own, tier).unwrap();
            reader.read_pairs(&layout, tier).unwrap();
            let expected = reader.words();
            let pairs = reader.pairs();
            for chunk_start in (0..n).step_by(8) {
                let mut batch = [[0u64; 2]; 8];
                for (k, slot) in batch.iter_mut().enumerate() {
                    let i = chunk_start + k;
                    let dirty = [
                        pairs[i][0] | !desc.pair_mask[0],
                        pairs[i][1] | !desc.pair_mask[1],
                    ];
                    *slot = desc.mask_pair(dirty);
                    assert_eq!(*slot, pairs[i]);
                    assert_eq!(desc.hash_pair(*slot), expected[i]);
                }
                let hashed8 = desc.hash_pairs_8(&batch);
                for k in 0..8 {
                    assert_eq!(
                        hashed8[k],
                        expected[chunk_start + k],
                        "8-lane SIMD hash mismatch combo={combo:?} tier={tier:?}"
                    );
                }
            }
        }
    }
    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m6_7_grouping_and_driver_renew_across_bits_swwc_evict_and_budget_change() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    let alloc = tas.allocator();
    let calls = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Sum, &[(2, SqlType::SHORT)], SqlType::LONG, None),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::INT)], &calls, &alloc).unwrap(),
        &alloc,
    );

    // Execution 1: unlimited budget, `drivers = 4`, `expected_rows = 80_000_000` -> `bits = 11` +
    // SWWC + `EvictingTable` + `InPlaceArgGroups`.
    let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
    g.set_expected_rows_filtered(80_000_000, false);
    assert_eq!(g.effective_partitioning().bits, 11);
    g.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 128,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
    let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
    let mut batch = RowBatch::new(&alloc);

    let mut k0 = Vec::with_capacity(6_000);
    let mut k1 = Vec::with_capacity(6_000);
    let mut v0 = Vec::with_capacity(6_000);
    let mut oracle1: HashMap<(i64, i32), (i64, i64)> = HashMap::new();
    for i in 0..6_000usize {
        let (a, b) = if i % 5 < 3 {
            ((i % 40) as i64, (i % 40) as i32)
        } else {
            (10_000 + i as i64, i as i32)
        };
        let v = (i % 30) as i16 - 15;
        k0.push(a);
        k1.push(b);
        v0.push(v);
        let e = oracle1.entry((a, b)).or_insert((0, 0));
        e.0 += 1;
        e.1 += v as i64;
    }
    for off in (0..6_000).step_by(512) {
        let end = (off + 512).min(6_000);
        let cols = [
            fixed_col(&k0[off..end], SqlType::LONG),
            fixed_col(&k1[off..end], SqlType::INT),
            fixed_col(&v0[off..end], SqlType::SHORT),
        ];
        let input = GroupInput {
            columns: &cols,
            rows: end - off,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { driver.push(&g, &input) }.unwrap();
    }
    g.finish(&mut driver).unwrap();
    run_rounds(&g, &spec, &alloc, 4);
    assert_eq!(g.count().unwrap(), oracle1.len());
    for p in 0..g.parts().unwrap() {
        reader.begin(p);
        while unsafe { reader.next(&g, &mut batch) }.unwrap() == Progress::HasOutput {}
    }

    // Execution 2: tighten `query_limit` to 4 MiB, change `drivers = 16`, `expected_rows = 1_000`!
    // `Grouping::renew` drops base bits to `5` under tight `<= 32 MiB` `query_limit`, and
    // `GroupReader::renew` MUST reset `inplace_cursor`!
    tas.set_tracker_limit(4 << 20);
    let mut excess = Excess::new(0);
    g.renew(16, &mut excess);
    driver.renew(&mut g, &mut excess);
    reader.renew(&mut excess);
    assert_eq!(g.effective_partitioning().bits, 5);
    g.set_expected_rows_filtered(1_000, false);
    assert_eq!(g.effective_partitioning().bits, 5);
    g.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 128,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };

    for off in (0..6_000).step_by(512) {
        let end = (off + 512).min(6_000);
        let cols = [
            fixed_col(&k0[off..end], SqlType::LONG),
            fixed_col(&k1[off..end], SqlType::INT),
            fixed_col(&v0[off..end], SqlType::SHORT),
        ];
        let input = GroupInput {
            columns: &cols,
            rows: end - off,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { driver.push(&g, &input) }.unwrap();
    }
    g.finish(&mut driver).unwrap();
    run_rounds(&g, &spec, &alloc, 4);
    assert_eq!(g.count().unwrap(), oracle1.len());
    let mut got2 = Vec::new();
    for p in 0..g.parts().unwrap() {
        reader.begin(p);
        loop {
            let prog = unsafe { reader.next(&g, &mut batch) }.unwrap();
            if batch.rows() > 0 {
                got2.extend(read(batch.columns(), batch.rows()));
            }
            if prog == Progress::NeedsInput {
                break;
            }
        }
    }
    assert_eq!(got2.len(), oracle1.len());
    for r in &got2 {
        let a = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
        let b = i32::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
        let c = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
        let s = i64::from_le_bytes(r[3].as_ref().unwrap()[..].try_into().unwrap());
        assert_eq!(oracle1.get(&(a, b)), Some(&(c, s)));
    }

    drop((batch, reader, driver, g, spec, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m6_8_zero_seesaw_guard_invariants_8m_vs_24m_vs_80m() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1a) `(LONG, INT)` (`KeyForm::Hash` 16B hashless compact pair) with `COUNT(*)` or `SUM(INT)`:
    //     - At `8M` rows: MUST stay at `bits == 8` (256 parts, SWWC inactive -> zero 8M seesaw!).
    //     - At `24M` rows: scales to `bits == 10` (1,024 parts, SWWC active!).
    //     - At `80M` rows: scales to `bits == 11` (2,048 parts, SWWC active!).
    for calls in [
        vec![agg(Function::CountStar, &[], SqlType::LONG, None)],
        vec![agg(
            Function::Sum,
            &[(2, SqlType::INT)],
            SqlType::LONG,
            None,
        )],
    ] {
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::INT)], &calls, &alloc).unwrap(),
            &alloc,
        );
        let ar = spec.arg_row.as_ref().expect("expected 16B compact arg_row");
        assert!(ar.is_hashless_pair);
        assert_eq!(ar.row_size, 16);
        let g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g.set_expected_rows_filtered(8_000_000, false);
        assert_eq!(g.effective_partitioning().bits, 8);
        g.set_expected_rows_filtered(24_000_000, false);
        assert_eq!(g.effective_partitioning().bits, 10);
        g.set_expected_rows_filtered(80_000_000, false);
        assert_eq!(g.effective_partitioning().bits, 11);
    }

    // 1b) `(INT, INT)` (`KeyForm::Word64` 8B key): `COUNT(*)` (8B arg row) and `SUM(LONG)` (16B):
    //     same zero-seesaw guard thresholds (`8` at 8M, `10` at 24M, `11` at 80M).
    for (calls, expected_size) in [
        (
            vec![agg(Function::CountStar, &[], SqlType::LONG, None)],
            8usize,
        ),
        (
            vec![agg(
                Function::Sum,
                &[(2, SqlType::LONG)],
                SqlType::LONG,
                None,
            )],
            16usize,
        ),
    ] {
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::INT), (1, SqlType::INT)], &calls, &alloc).unwrap(),
            &alloc,
        );
        let ar = spec
            .arg_row
            .as_ref()
            .expect("expected compact Word64 arg_row");
        assert!(!ar.is_hashless_pair);
        assert_eq!(ar.row_size, expected_size);
        let g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g.set_expected_rows_filtered(8_000_000, false);
        assert_eq!(g.effective_partitioning().bits, 8);
        g.set_expected_rows_filtered(24_000_000, false);
        assert_eq!(g.effective_partitioning().bits, 10);
        g.set_expected_rows_filtered(80_000_000, false);
        assert_eq!(g.effective_partitioning().bits, 11);
    }

    // 2) `(LONG, LONG) + SUM(LONG)`: Fix C1 keeps power-of-2 32B hashed arg row (NOT 24B hashless!),
    //    and stays at `bits == 8` at 8M rows!
    let spec_ll = shared_spec(
        GroupSpec::new(
            &[(0, SqlType::LONG), (1, SqlType::LONG)],
            &[agg(
                Function::Sum,
                &[(2, SqlType::LONG)],
                SqlType::LONG,
                None,
            )],
            &alloc,
        )
        .unwrap(),
        &alloc,
    );
    let ar_ll = spec_ll.arg_row.as_ref().unwrap();
    assert!(!ar_ll.is_hashless_pair);
    assert_eq!(ar_ll.row_size, 32);
    let g_ll = Grouping::new(Arc::clone(&spec_ll), 4, 0, 0, &alloc).unwrap();
    g_ll.set_expected_rows_filtered(8_000_000, false);
    assert_eq!(g_ll.effective_partitioning().bits, 8);
    g_ll.set_expected_rows_filtered(24_000_000, false);
    assert_eq!(g_ll.effective_partitioning().bits, 10);

    // 3) `(LONG, VARCHAR) + COUNT(*)` (`40B` non-SWWC row): stays at `bits == 8` at 12M rows!
    let spec_vc = shared_spec(
        GroupSpec::new(
            &[(0, SqlType::LONG), (1, SqlType::VARCHAR)],
            &[agg(Function::CountStar, &[], SqlType::LONG, None)],
            &alloc,
        )
        .unwrap(),
        &alloc,
    );
    let g_vc = Grouping::new(Arc::clone(&spec_vc), 4, 0, 0, &alloc).unwrap();
    g_vc.set_expected_rows_filtered(12_000_000, false);
    assert_eq!(g_vc.effective_partitioning().bits, 8);

    drop((g_ll, spec_ll, g_vc, spec_vc, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn r2_binary_keys_all_lengths_high_card_parity() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let mut rng = StdRng::seed_from_u64(0xB1_0001);

    // End-to-end high-cardinality `KeyMap` + bypass parity with `SqlType::BINARY` keys covering
    // NULL, empty `b""`, `1..=4B`, `5..=12B`, and `> 12B` non-lasting payloads.
    {
        let calls = [
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::BINARY)], &calls, &alloc).unwrap(),
            &alloc,
        );
        let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g.partitioning = Partitioning { prior_bits: 0, bits: 4 };
        g.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 128,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut rows_in: Vec<Row> = Vec::with_capacity(12_000);
        let mut oracle: HashMap<Option<Vec<u8>>, (i64, i64)> = HashMap::new();
        for i in 0..12_000usize {
            let key: Option<Vec<u8>> = if i % 5 < 3 {
                // 60% hot keys spanning NULL, empty, 1B, 2B, 3B, 4B, 8B, and 24B payloads.
                let h = i % 32;
                match h {
                    0 => None,
                    1 => Some(vec![]),
                    2..=7 => Some(vec![b'a' + (h as u8)]), // 1B
                    8..=13 => Some(vec![b'b', h as u8]),   // 2B
                    14..=19 => Some(vec![b'c', 0, h as u8]), // 3B
                    20..=25 => Some((h as u32).to_le_bytes().to_vec()), // 4B
                    26..=28 => Some(format!("mid_{h:04}").into_bytes()), // 8B
                    _ => Some(format!("hot_binary_payload_{h:04}_tail").into_bytes()), // >12B
                }
            } else {
                // 40% cold unique keys spanning 2B, 3B, 4B, 8B, and >12B non-lasting payloads.
                let c = i as u32;
                match i % 5 {
                    0 => Some(vec![(c & 0xFF) as u8, ((c >> 8) & 0xFF) as u8]), // 2B
                    1 => Some(vec![
                        (c & 0xFF) as u8,
                        ((c >> 8) & 0xFF) as u8,
                        ((c >> 16) & 0xFF) as u8,
                    ]), // 3B
                    2 => Some(c.to_le_bytes().to_vec()),                        // 4B
                    3 => Some(format!("c_{c:06}").into_bytes()),                // 8B
                    _ => Some(format!("cold_binary_payload_{c:08}_ext").into_bytes()), // >12B
                }
            };
            let v = (i % 19) as i64 - 9;
            rows_in.push(vec![key.clone(), long(v)]);
            let e = oracle.entry(key).or_insert((0, 0));
            e.0 += 1;
            e.1 += v;
        }
        let rel = Relation::new(vec![SqlType::BINARY, SqlType::LONG], rows_in, 1, &mut rng);
        let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        for chunk in rel.rows.chunks(512) {
            let batch = rel.batch(chunk, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: chunk.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: `batch` holds `chunk.len()` valid BINARY + LONG rows.
            unsafe { driver.push(&g, &input) }.unwrap();
        }
        g.finish(&mut driver).unwrap();
        run_rounds(&g, &spec, &alloc, 4);
        assert_eq!(g.count().unwrap(), oracle.len());
        let got = read_all_rows(&g, &spec, &alloc);
        assert_eq!(got.len(), oracle.len());
        for r in &got {
            let cnt = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            let sum = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(oracle.get(&r[0]), Some(&(cnt, sum)));
        }
        drop((driver, g, spec, rel));
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t3_inplace_three_pass_string_prefetch_u32_varchar_and_simd_parity() {
    use crate::kernel::expr::arena::Arena;
    use crate::kernel::row_store::copy_row;

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Test all 4 string-prefetched KeyModes:
    // - HashedVarchar1: `(VARCHAR)`
    // - HashedU64Varchar: `(LONG, VARCHAR)` and `(VARCHAR, LONG)`
    // - HashedU32Varchar: `(INT, VARCHAR)` and `(VARCHAR, INT)` (Q34!)
    // - HashedGeneric: `(LONG, INT, VARCHAR)` (Q18!) and `(STRING)`
    let key_configs: &[(&str, Vec<SqlType>)] = &[
        ("HashedVarchar1", vec![SqlType::VARCHAR]),
        ("HashedU64Varchar_0", vec![SqlType::LONG, SqlType::VARCHAR]),
        ("HashedU64Varchar_1", vec![SqlType::VARCHAR, SqlType::LONG]),
        ("HashedU32Varchar_0", vec![SqlType::INT, SqlType::VARCHAR]),
        ("HashedU32Varchar_1", vec![SqlType::VARCHAR, SqlType::INT]),
        (
            "HashedGeneric_Q18",
            vec![SqlType::LONG, SqlType::INT, SqlType::VARCHAR],
        ),
        ("HashedGeneric_STRING", vec![SqlType::STRING]),
    ];

    // Rich string vocabulary covering NULL, empty, <=4B, 5..=12B inline, 13..=31B, 32B, 33..=64B,
    // >64B multi-cache-line URLs, multi-byte & 4-byte UTF-8, and near-identical tails at offset 80.
    let base_prefix =
        "https://clickbench.questdb.io/long/url/path/with/identical/prefix/0123456789/tail_";
    let utf8_long = format!("🚀🔥日本語テスト/{}/{}", "αβγδ".repeat(16), "🎉");
    let strings: Vec<Option<Vec<u8>>> = vec![
        None,
        Some(Vec::new()),
        Some(b"a".to_vec()),
        Some(b"abcd".to_vec()),
        Some(b"abcde".to_vec()),
        Some(b"0123456789ab".to_vec()),    // 12B inline boundary
        Some(b"0123456789abc".to_vec()),   // 13B out-of-line boundary
        Some("x".repeat(31).into_bytes()), // 31B
        Some("x".repeat(32).into_bytes()), // 32B exact AVX2 vector
        Some("x".repeat(33).into_bytes()), // 33B
        Some("y".repeat(64).into_bytes()), // 64B exact cache line
        Some("y".repeat(65).into_bytes()), // 65B second cache line
        Some(format!("{base_prefix}A_end_001").into_bytes()), // >80B variant A
        Some(format!("{base_prefix}B_end_001").into_bytes()), // >80B variant B (differs at byte 82!)
        Some(utf8_long.into_bytes()),
    ];
    let i32_edges = [0i32, 1, -1, i32::MIN, i32::MAX, 42];
    let i64_edges = [0i64, 1, -1, i64::MIN, i64::MAX, 9_999];

    for (name, key_tys) in key_configs {
        let val_col = key_tys.len() as u32;
        let key_cols: Vec<(u32, SqlType)> = key_tys
            .iter()
            .enumerate()
            .map(|(i, &ty)| (i as u32, ty))
            .collect();
        let val_args = [(val_col, SqlType::LONG)];
        let my_calls = [
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &val_args, SqlType::LONG, None),
        ];
        let spec = shared_spec(
            GroupSpec::new(&key_cols, &my_calls, &alloc).unwrap(),
            &alloc,
        );
        let count_spec = shared_spec(GroupSpec::new(&key_cols, &[], &alloc).unwrap(), &alloc);
        let mut all_tys = key_tys.clone();
        all_tys.push(SqlType::LONG);

        // Build rows with earlier-chunk hits AND within-chunk duplicates!
        let mut rows_in: Vec<Row> = Vec::with_capacity(900);
        let mut oracle: HashMap<Row, (i64, i64)> = HashMap::new();
        for i in 0..900usize {
            let seed_idx = if i % 16 == 15 { i - 1 } else { i };
            let mut key_row: Row = Vec::with_capacity(key_tys.len());
            for &ty in key_tys {
                let cell = match ty {
                    SqlType::INT => {
                        let v = i32_edges[seed_idx % i32_edges.len()];
                        Some(v.to_le_bytes().to_vec())
                    }
                    SqlType::LONG => {
                        let v = i64_edges[(seed_idx / 3) % i64_edges.len()];
                        Some(v.to_le_bytes().to_vec())
                    }
                    SqlType::VARCHAR => strings[seed_idx % strings.len()].clone(),
                    SqlType::STRING => strings[seed_idx % strings.len()].as_ref().map(|bytes| {
                        String::from_utf8_lossy(bytes)
                            .encode_utf16()
                            .flat_map(u16::to_le_bytes)
                            .collect()
                    }),
                    _ => unreachable!(),
                };
                key_row.push(cell);
            }
            let v = (i as i64 % 31) - 15;
            let mut full_row = key_row.clone();
            full_row.push(long(v));
            rows_in.push(full_row);
            let e = oracle.entry(key_row).or_insert((0, 0));
            e.0 += 1;
            e.1 += v;
        }

        let mut rng = StdRng::seed_from_u64(0x73_0007);
        let rel = Relation::new(all_tys, rows_in, 1, &mut rng);

        for &isa in Isa::ALL {
            if !isa.is_supported() {
                continue;
            }
            let tier = Tier::new(isa).unwrap();

            let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
            g.partitioning = Partitioning { prior_bits: 0, bits: 2 };
            g.limits = Limits {
                run_groups: 4,
                watched_groups: 8,
                max_groups: 8,
                watched_rows: 16,
                skipped_rows: 1 << 20,
                compacted_rows: 1 << 20,
            };
            let mut d = GroupDriver::new_with_tier(Arc::clone(&spec), tier, &alloc).unwrap();
            for chunk in rel.rows.chunks(128) {
                let b = rel.batch(chunk, &mut rng);
                let input = GroupInput {
                    columns: &b.descs,
                    rows: chunk.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { d.push(&g, &input) }.unwrap();
            }
            g.finish(&mut d).unwrap();
            run_rounds(&g, &spec, &alloc, 4);
            assert_eq!(g.count().unwrap(), oracle.len(), "{name}/{isa:?} count");
            for r in read_all_rows(&g, &spec, &alloc) {
                let k = r[..key_tys.len()].to_vec();
                let cnt =
                    i64::from_le_bytes(r[key_tys.len()].as_ref().unwrap()[..].try_into().unwrap());
                let sum = i64::from_le_bytes(
                    r[key_tys.len() + 1].as_ref().unwrap()[..]
                        .try_into()
                        .unwrap(),
                );
                assert_eq!(oracle.get(&k), Some(&(cnt, sum)), "{name}/{isa:?} mismatch");
            }

            let mut gc =
                Grouping::new_count_only(Arc::clone(&count_spec), 4, 0, 0, &alloc).unwrap();
            gc.partitioning = Partitioning { prior_bits: 0, bits: 2 };
            gc.limits = g.limits;
            let mut dc = GroupDriver::new_with_tier(Arc::clone(&count_spec), tier, &alloc).unwrap();
            for chunk in rel.rows.chunks(128) {
                let b = rel.batch(chunk, &mut rng);
                let input = GroupInput {
                    columns: &b.descs[..key_tys.len()],
                    rows: chunk.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { dc.push(&gc, &input) }.unwrap();
            }
            gc.finish(&mut dc).unwrap();
            run_rounds(&gc, &count_spec, &alloc, 4);
            assert_eq!(
                gc.count().unwrap(),
                oracle.len(),
                "{name}/{isa:?} count_only"
            );
        }
    }

    // Deliberate 64-bit hash & 32-bit tag collision test directly on `merge_state_buffers_inplace`,
    // `merge_arg_buffers_inplace`, and `count_distinct_inplace` for `HashedU32Varchar`!
    {
        let u32_calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];
        let spec = shared_spec(
            GroupSpec::new(
                &[(0, SqlType::INT), (1, SqlType::VARCHAR)],
                &u32_calls,
                &alloc,
            )
            .unwrap(),
            &alloc,
        );
        let arg_row = spec
            .arg_row
            .as_ref()
            .expect("U32Varchar must have 32B arg_row");
        assert_eq!(arg_row.row_size, 32);
        let key = spec.key().unwrap();
        let url_a = format!("{base_prefix}COLLIDE_A_0001").into_bytes();
        let url_b = format!("{base_prefix}COLLIDE_B_0001").into_bytes();
        assert_eq!(url_a.len(), url_b.len());
        assert!(url_a.len() > 80);

        let rows_data: Vec<Row> = vec![
            vec![Some(7i32.to_le_bytes().to_vec()), Some(url_a.clone())],
            vec![Some(7i32.to_le_bytes().to_vec()), Some(url_b.clone())],
            vec![Some(7i32.to_le_bytes().to_vec()), Some(url_b.clone())],
            vec![Some(7i32.to_le_bytes().to_vec()), Some(url_a.clone())],
            vec![Some(9i32.to_le_bytes().to_vec()), Some(url_a.clone())],
        ];
        let mut rng = StdRng::seed_from_u64(0x73_C011);
        let rel = Relation::new(vec![SqlType::INT, SqlType::VARCHAR], rows_data, 1, &mut rng);
        let batch = rel.batch(&rel.rows, &mut rng);
        let mut reader = KeyReader::new(&key.shape, &alloc).unwrap();
        let tier = Tier::detect();
        unsafe {
            assert!(reader
                .read_columns(&key.shape, &batch.descs, &[0, 1], 5, tier)
                .unwrap()
                .is_none());
        }
        reader.fill_words(5, SymbolKeys::Own, tier).unwrap();
        reader.hash(tier).unwrap();

        let forced_hash = 0xDEAD_BEEF_CAFE_BABEu64;
        for &isa in Isa::ALL {
            if !isa.is_supported() {
                continue;
            }
            let t = Tier::new(isa).unwrap();
            let mut arena = Arena::new(alloc.clone());
            let mut sbuf = RowBuffer::new(&alloc);
            let mut dsts = [0u64; 5];
            sbuf.add_each(spec.row_size(), &mut dsts).unwrap();
            unsafe {
                reader
                    .store(&key.layout, &[0, 1, 2, 3, 4], &dsts, Some(&mut arena))
                    .unwrap();
                for &dst in &dsts {
                    (dst as *mut u64).write_unaligned(forced_hash);
                    ((dst + spec.key_size() as u64) as *mut i64).write_unaligned(1);
                }
            }
            let mut bufs = crate::allocator::AcVec::new_in(alloc.clone());
            bufs.push(sbuf).unwrap();
            let mut scratch = InPlaceScratch::new(&spec, &alloc).unwrap();
            let merged = unsafe {
                merge_state_buffers_inplace(&spec, t, bufs, 8, &mut scratch, &alloc).unwrap()
            };
            assert_eq!(
                merged.len(),
                3,
                "3 distinct keys despite identical 64-bit hashes ({isa:?})"
            );

            let mut sb = RowBuffer::new(&alloc);
            let mut sd = [0u64; 1];
            sb.add_each(spec.row_size(), &mut sd).unwrap();
            let mut ab = RowBuffer::new(&alloc);
            let mut ad = [0u64; 4];
            ab.add_each(arg_row.row_size, &mut ad).unwrap();
            unsafe {
                reader
                    .store(&key.layout, &[0], &sd, Some(&mut arena))
                    .unwrap();
                (sd[0] as *mut u64).write_unaligned(forced_hash);
                ((sd[0] + spec.key_size() as u64) as *mut i64).write_unaligned(1);
                reader
                    .store(&key.layout, &[1, 2, 3, 4], &ad, Some(&mut arena))
                    .unwrap();
                for &d in &ad {
                    (d as *mut u64).write_unaligned(forced_hash);
                }
            }
            let mut sbs = crate::allocator::AcVec::new_in(alloc.clone());
            sbs.push(sb).unwrap();
            let mut abs = crate::allocator::AcVec::new_in(alloc.clone());
            abs.push(ab).unwrap();
            let merged_arg = unsafe {
                merge_arg_buffers_inplace(&spec, arg_row, t, sbs, abs, 8, &mut scratch, &alloc)
                    .unwrap()
            };
            assert_eq!(merged_arg.len(), 3, "arg merge collision parity ({isa:?})");

            let mut cb = RowBuffer::new(&alloc);
            let mut cd = [0u64; 5];
            cb.add_each(spec.row_size(), &mut cd).unwrap();
            unsafe {
                reader
                    .store(&key.layout, &[0, 1, 2, 3, 4], &cd, Some(&mut arena))
                    .unwrap();
                for &d in &cd {
                    (d as *mut u64).write_unaligned(forced_hash);
                    copy_row(
                        spec.empty.as_ptr() as u64,
                        d + spec.key_size() as u64,
                        spec.state_size,
                    );
                }
            }
            let mut cbs = crate::allocator::AcVec::new_in(alloc.clone());
            cbs.push(cb).unwrap();
            let empty_args = crate::allocator::AcVec::new_in(alloc.clone());
            let unique = unsafe {
                count_distinct_inplace(&spec, t, cbs, empty_args, 8, &mut scratch, &alloc).unwrap()
            };
            assert_eq!(unique, 3, "count_distinct collision parity ({isa:?})");
        }
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t3_chunk_sizing_and_merger_renew_streaming_recycle_no_leak() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. Verify `fixed_chunk_for` scaling rules.
    let p8 = Partitioning { prior_bits: 0, bits: 8 };
    let p10 = Partitioning { prior_bits: 0, bits: 10 };
    let p11 = Partitioning { prior_bits: 0, bits: 11 };
    assert_eq!(fixed_chunk_for(p8, 8, None), 0);
    assert_eq!(fixed_chunk_for(p8, 32, Some(64 << 20)), 0);
    assert_eq!(fixed_chunk_for(p10, 8, None), 16 << 10);
    assert_eq!(fixed_chunk_for(p10, 16, None), 16 << 10);
    assert_eq!(fixed_chunk_for(p10, 24, None), 32 << 10);
    assert_eq!(fixed_chunk_for(p11, 32, None), 32 << 10);
    assert_eq!(fixed_chunk_for(p11, 40, None), 32 << 10);
    for &stride in &[8usize, 16, 24, 32, 40] {
        assert_eq!(fixed_chunk_for(p10, stride, Some(256 << 20)), 8 << 10);
        assert_eq!(fixed_chunk_for(p11, stride, Some(256 << 20)), 8 << 10);
    }

    // Verify RowBuffer initial 4 KiB + subsequent 32 KiB chunks when unlimited (`fixed_chunk = 32 KiB`).
    {
        let mut rb = RowBuffer::new_fixed_chunk(32 << 10, &alloc);
        let p = rb.add_line_64().unwrap();
        assert_eq!((p as usize) % 64, 0);
        assert!(rb.allocated_bytes() >= (4 << 10));
        assert!(rb.allocated_bytes() < (8 << 10));
        for _ in 0..64 {
            let _ = rb.add_line_64().unwrap();
        }
        assert!(rb.allocated_bytes() >= (36 << 10));
    }
    // Under query_limit, 8 KiB fixed chunk keeps 1 KiB initial + 8 KiB subsequent chunks.
    {
        let tas_lim = TestAllocatorState::new().with_memory_tracker();
        tas_lim.set_tracker_limit(64 << 20);
        let alloc_lim = tas_lim.allocator();
        let mut rb = RowBuffer::new_fixed_chunk(8 << 10, &alloc_lim);
        let _ = rb.add_line_64().unwrap();
        assert!(rb.allocated_bytes() < (2 << 10));
        drop(rb);
        drop(alloc_lim);
        assert_eq!(tas_lim.rss_mem_used(), 0);
    }

    // 2. Verify `GroupDriver::renew` retains `Merger` on `Excess::new(0)` and releases it on
    //    `Excess::new(usize::MAX)` with zero RSS leaks, including streaming `FusedTopN` recycle!
    let calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
        &alloc,
    );
    let out_cols = [
        TypedColumn { column: 0, ty: SqlType::LONG.code() },
        TypedColumn { column: 1, ty: SqlType::LONG.code() },
    ];
    let key_desc = [KeyDesc {
        column: 1,
        ty: SqlType::LONG.code(),
        flags: key_flags::DESC,
        symbol_count: 0,
    }];
    let order_spec = order_by::Spec {
        keys: &key_desc,
        dictionaries: &[0],
        columns: &out_cols,
        locator: None,
        has_ids: false,
        tie_mask: 0,
        is_reversed: false,
        limit: Limit { rows: 5, is_first: true, is_presorted: false },
        skip_first: 0,
        skip_last: 0,
        drivers: 2,
        expected_rows: 0,
    };
    // SAFETY: no dictionaries.
    let mut g = unsafe { Grouping::new_topn(Arc::clone(&spec), &order_spec, &[], 2, 0, 0, &alloc) }
        .unwrap();
    g.partitioning = Partitioning { prior_bits: 0, bits: 4 };
    g.limits = Limits {
        run_groups: 16,
        watched_groups: 32,
        max_groups: 32,
        watched_rows: 64,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
    let mut ks: Vec<i64> = Vec::with_capacity(5_000);
    // Deterministic distinct top-5 hot keys: (0->400, 1->350, 2->300, 3->250, 4->200)
    // interleaved with 3,500 unique cold keys so Top-5 ordering is 100% unique.
    let mut rem = [400usize, 350, 300, 250, 200];
    let mut cold = 10_000i64;
    for step in 0..5_000usize {
        let hot_k = step % 5;
        if step % 3 == 0 && rem[hot_k] > 0 {
            ks.push(hot_k as i64);
            rem[hot_k] -= 1;
        } else {
            ks.push(cold);
            cold += 1;
        }
    }
    for (k, &left) in rem.iter().enumerate() {
        for _ in 0..left {
            ks.push(k as i64);
        }
    }
    let expected_top5: [(i64, i64); 5] = [(0, 400), (1, 350), (2, 300), (3, 250), (4, 200)];
    let run_once = |g: &Grouping, d: &mut GroupDriver| {
        for off in (0..ks.len()).step_by(256) {
            let end = (off + 256).min(ks.len());
            let cols = [fixed_col(&ks[off..end], SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d.push(g, &input) }.unwrap();
        }
        g.finish(d).unwrap();
        loop {
            let tasks = g.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for t in 0..tasks {
                g.merge(d, t).unwrap();
            }
        }
        assert_eq!(g.topn_rows().unwrap(), 5);
        let mut ob = RowBatch::new(&alloc);
        g.topn_read(0, 5, &mut ob).unwrap();
        let top_rows = read(ob.columns(), ob.rows());
        assert_eq!(top_rows.len(), 5);
        for (rank, (&(exp_k, exp_c), r)) in expected_top5.iter().zip(top_rows.iter()).enumerate() {
            let got_k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
            let got_c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(
                (got_k, got_c),
                (exp_k, exp_c),
                "topn rank {rank} mismatch across Merger::renew"
            );
        }
    };

    run_once(&g, &mut d);
    assert!(d.has_merger(), "merge must allocate worker Merger");

    // Hot renew (`Excess::new(0)`): MUST retain `Merger`!
    let mut zero_excess = Excess::new(0);
    unsafe { g.renew_topn(2, &mut zero_excess, &order_spec, &[]) }.unwrap();
    d.renew(&mut g, &mut zero_excess);
    assert!(
        d.has_merger(),
        "hot renew (Excess::new(0)) must reuse Merger instead of dropping it"
    );
    g.partitioning = Partitioning { prior_bits: 0, bits: 4 };
    g.limits = Limits {
        run_groups: 16,
        watched_groups: 32,
        max_groups: 32,
        watched_rows: 64,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    run_once(&g, &mut d);

    // Cold renew (`Excess::new(usize::MAX)`): MUST release `Merger` completely!
    let mut max_excess = Excess::new(usize::MAX);
    unsafe { g.renew_topn(2, &mut max_excess, &order_spec, &[]) }.unwrap();
    d.renew(&mut g, &mut max_excess);
    assert!(
        !d.has_merger(),
        "cold renew (Excess::new(usize::MAX)) must release Merger"
    );

    drop((d, g, spec, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// P1-64: sole `COUNT(*)` in-place arg merge accumulates branchlessly into a flat `u32` count
/// array across unique keys, 1.5x-10x repeats, NULL keys, high cardinality, mixed early state +
/// arg buffers, random `GroupReader::fetch`, and fused `DirectCountTopK` (ASC & DESC).
#[test]
fn sole_count_star_inplace_flat_counts_and_topk_across_repeat_ratios() {
    use crate::kernel::group::read::GroupReader;
    use crate::kernel::row_store::{RowBatch, RowFetch};

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
        &alloc,
    );
    assert!(spec.is_sole_count_star);

    // 1. Unique, 1.5x, 2.3x, and 10x repeat ratios with NULL keys (`i64::MIN`) and mixed state+arg
    //    buffers across 2 drivers, verifying both sequential reads and random `GroupReader::fetch`.
    for (label, total_rows, distinct_keys, force_early_state) in [
        ("unique", 12_000usize, 12_000usize, false),
        ("repeat_1_5x", 15_000, 10_000, false),
        ("repeat_2_3x_mixed_state", 18_400, 8_000, true),
        ("repeat_10x", 20_000, 2_000, false),
    ] {
        let mut ks = Vec::with_capacity(total_rows);
        let mut oracle: HashMap<i64, i64> = HashMap::new();
        for i in 0..total_rows {
            let k = if i % 97 == 0 {
                i64::MIN
            } else {
                ((i.wrapping_mul(2654435761)) % distinct_keys) as i64 - 500
            };
            ks.push(k);
            *oracle.entry(k).or_insert(0) += 1;
        }

        let mut g = Grouping::new(Arc::clone(&spec), 2, total_rows as u64, 0, &alloc).unwrap();
        g.partitioning = Partitioning { prior_bits: 0, bits: 4 };
        g.limits = Limits {
            run_groups: if force_early_state { 128 } else { 16 },
            watched_groups: if force_early_state { 256 } else { 32 },
            max_groups: if force_early_state { 512 } else { 64 },
            watched_rows: if force_early_state { 512 } else { 64 },
            skipped_rows: 1 << 24,
            compacted_rows: 1 << 24,
        };
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mid = total_rows / 2;
        for (drv, slice) in [(&mut d0, &ks[..mid]), (&mut d1, &ks[mid..])] {
            for chunk in slice.chunks(512) {
                let cols = [fixed_col(chunk, SqlType::LONG)];
                let input = GroupInput {
                    columns: &cols,
                    rows: chunk.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { drv.push(&g, &input) }.unwrap();
            }
        }
        g.finish(&mut d0).unwrap();
        g.finish(&mut d1).unwrap();
        run_rounds(&g, &spec, &alloc, 2);

        // Sequential read verification
        let mut got: HashMap<i64, i64> = HashMap::new();
        let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
        let mut batch = RowBatch::new(&alloc);
        let mut all_ids = Vec::new();
        for p in 0..g.parts().unwrap() {
            reader.begin(p);
            let mut rank = 0usize;
            loop {
                let prog = unsafe { reader.next(&g, &mut batch) }.unwrap();
                let n = batch.rows();
                if n > 0 {
                    let cols = batch.columns();
                    let out_k =
                        unsafe { std::slice::from_raw_parts(cols[0].data as *const i64, n) };
                    let out_c =
                        unsafe { std::slice::from_raw_parts(cols[1].data as *const i64, n) };
                    for i in 0..n {
                        assert!(
                            got.insert(out_k[i], out_c[i]).is_none(),
                            "{label}: duplicate group key {}",
                            out_k[i]
                        );
                        const GROUP_ROW_BITS: u32 = 44;
                        all_ids.push(((p as u64) << GROUP_ROW_BITS) | (rank as u64));
                        rank += 1;
                    }
                }
                if prog == Progress::NeedsInput {
                    break;
                }
            }
        }
        assert_eq!(got, oracle, "{label}: sequential counts mismatch");

        // Random `GroupReader::fetch` verification across singletons + duplicates + early states
        let mut fetch_ids: Vec<u64> = all_ids.iter().copied().step_by(7).collect();
        fetch_ids.reverse();
        let mut fetch = RowFetch::new(false, None, &alloc);
        let mut fetched_got: HashMap<i64, i64> = HashMap::new();
        for id_chunk in fetch_ids.chunks(256) {
            let id_col = ColumnDesc {
                layout: layout::ROW_ID,
                data: id_chunk.as_ptr() as u64,
                data_size: std::mem::size_of_val(id_chunk) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            unsafe { fetch.add(&id_col, id_chunk.len()) }.unwrap();
            loop {
                let prog = unsafe { reader.fetch_step(&g, &mut fetch, &mut batch) }.unwrap();
                match prog {
                    Progress::NotDone => continue,
                    Progress::HasOutput => {
                        let n = batch.rows();
                        if n > 0 {
                            let cols = batch.columns();
                            let out_k = unsafe {
                                std::slice::from_raw_parts(cols[0].data as *const i64, n)
                            };
                            let out_c = unsafe {
                                std::slice::from_raw_parts(cols[1].data as *const i64, n)
                            };
                            for i in 0..n {
                                fetched_got.insert(out_k[i], out_c[i]);
                            }
                        }
                        break;
                    }
                    other => panic!("{label}: unexpected fetch_step progress {other:?}"),
                }
            }
        }
        assert_eq!(fetched_got.len(), fetch_ids.len(), "{label}: fetch count");
        for (k, c) in fetched_got {
            assert_eq!(
                oracle.get(&k),
                Some(&c),
                "{label}: fetch mismatch for key {k}"
            );
        }

        // 2. Fused `DirectCountTopK` (both DESC and ASC) over the exact same data
        for is_desc in [true, false] {
            let sort_keys = [
                KeyDesc {
                    column: 1,
                    ty: SqlType::LONG.code(),
                    flags: if is_desc { key_flags::DESC } else { 0 },
                    symbol_count: 0,
                },
                KeyDesc {
                    column: 0,
                    ty: SqlType::LONG.code(),
                    flags: 0,
                    symbol_count: 0,
                },
            ];
            let out_cols = [
                TypedColumn { column: 0, ty: SqlType::LONG.code() },
                TypedColumn { column: 1, ty: SqlType::LONG.code() },
            ];
            let order_spec = order_by::Spec {
                keys: &sort_keys,
                dictionaries: &[0],
                columns: &out_cols,
                locator: None,
                has_ids: false,
                tie_mask: 0,
                is_reversed: false,
                limit: Limit { rows: 25, is_first: true, is_presorted: false },
                skip_first: 0,
                skip_last: 0,
                drivers: 2,
                expected_rows: 25,
            };
            let mut gt = unsafe {
                Grouping::new_topn(
                    Arc::clone(&spec),
                    &order_spec,
                    &[],
                    2,
                    total_rows as u64,
                    0,
                    &alloc,
                )
            }
            .unwrap();
            gt.partitioning = Partitioning { prior_bits: 0, bits: 4 };
            gt.limits = g.limits;
            let mut dt0 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut dt1 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            for (drv, slice) in [(&mut dt0, &ks[..mid]), (&mut dt1, &ks[mid..])] {
                for chunk in slice.chunks(512) {
                    let cols = [fixed_col(chunk, SqlType::LONG)];
                    let input = GroupInput {
                        columns: &cols,
                        rows: chunk.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    };
                    unsafe { drv.push(&gt, &input) }.unwrap();
                }
            }
            gt.finish(&mut dt0).unwrap();
            gt.finish(&mut dt1).unwrap();
            run_rounds(&gt, &spec, &alloc, 2);

            let topn_n = gt.topn_rows().unwrap();
            let mut topn_batch = RowBatch::new(&alloc);
            gt.topn_read(0, topn_n, &mut topn_batch).unwrap();
            let tcols = topn_batch.columns();
            let tk = unsafe { std::slice::from_raw_parts(tcols[0].data as *const i64, topn_n) };
            let tc = unsafe { std::slice::from_raw_parts(tcols[1].data as *const i64, topn_n) };
            let mut expected_sorted: Vec<(i64, i64)> =
                oracle.iter().map(|(&k, &c)| (k, c)).collect();
            expected_sorted.sort_by(|a, b| {
                let ord = if is_desc {
                    b.1.cmp(&a.1)
                } else {
                    a.1.cmp(&b.1)
                };
                ord.then_with(|| {
                    let ak = if a.0 == i64::MIN { i64::MAX } else { a.0 };
                    let bk = if b.0 == i64::MIN { i64::MAX } else { b.0 };
                    ak.cmp(&bk)
                })
            });
            expected_sorted.truncate(25);
            let actual: Vec<(i64, i64)> = tk.iter().copied().zip(tc.iter().copied()).collect();
            assert_eq!(
                actual, expected_sorted,
                "{label}: DirectCountTopK mismatch is_desc={is_desc}"
            );
        }
    }

    drop(spec);
    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// P1-106: keyed `count_distinct` under a tight query memory limit must judge compaction's
/// duplicate ratio on newly added rows in partition 0 (not previously compacted unique pairs),
/// so all partitions compact and the query succeeds within the limit.
#[test]
fn part_distinct_compacts_under_tight_memory_limit_across_partitions() {
    use crate::kernel::group::read::GroupReader;
    use crate::kernel::row_store::RowBatch;

    let tas = TestAllocatorState::new().with_memory_tracker();
    // 16 MiB query limit: without the P1-106 fix, repeated partition-0 probes recount previously
    // compacted unique pairs as unique again, skipping partitions 1..255 until memory explodes.
    tas.set_tracker_limit(16 << 20);
    let alloc = tas.allocator();

    let calls = [
        agg(
            Function::CountDistinct,
            &[(1, SqlType::LONG)],
            SqlType::LONG,
            None,
        ),
        agg(Function::Sum, &[(2, SqlType::LONG)], SqlType::LONG, None),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc).unwrap(),
        &alloc,
    );
    assert!(spec.part_distinct.is_some());

    let total_rows = 1_000_000usize;
    let g = Grouping::new(Arc::clone(&spec), 2, total_rows as u64, 0, &alloc).unwrap();
    let mut d0 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
    let mut d1 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();

    // 10 keys x ~10_007 distinct values (~100_070 unique pairs across 1,000,000 rows -> ~10x repeat).
    let chunk_size = 4_096usize;
    let mut keys_buf = Vec::with_capacity(chunk_size);
    let mut vals_buf = Vec::with_capacity(chunk_size);
    let mut sums_buf = Vec::with_capacity(chunk_size);
    let mut oracle_sets: HashMap<i32, std::collections::HashSet<i64>> = HashMap::new();
    let mut oracle_sums: HashMap<i32, i64> = HashMap::new();

    for (batch_idx, start) in (0..total_rows).step_by(chunk_size).enumerate() {
        let end = (start + chunk_size).min(total_rows);
        keys_buf.clear();
        vals_buf.clear();
        sums_buf.clear();
        for x in start..end {
            let x64 = (x + 1) as i64;
            let k = (x64 % 10) as i32;
            let v = (x64.wrapping_mul(7919)) % 10_007;
            keys_buf.push(k);
            vals_buf.push(v);
            sums_buf.push(x64);
            oracle_sets.entry(k).or_default().insert(v);
            *oracle_sums.entry(k).or_insert(0) += x64;
        }
        let cols = [
            fixed_col(&keys_buf, SqlType::INT),
            fixed_col(&vals_buf, SqlType::LONG),
            fixed_col(&sums_buf, SqlType::LONG),
        ];
        let input = GroupInput {
            columns: &cols,
            rows: end - start,
            tokens: Tokens::From(start as u64),
            lasting: &[],
        };
        let drv = if batch_idx % 2 == 0 { &mut d0 } else { &mut d1 };
        unsafe { drv.push(&g, &input) }.unwrap();
    }
    g.finish(&mut d0).unwrap();
    g.finish(&mut d1).unwrap();
    run_rounds(&g, &spec, &alloc, 2);

    let mut got: HashMap<i32, (i64, i64)> = HashMap::new();
    let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
    let mut batch = RowBatch::new(&alloc);
    for p in 0..g.parts().unwrap() {
        reader.begin(p);
        loop {
            let prog = unsafe { reader.next(&g, &mut batch) }.unwrap();
            let n = batch.rows();
            if n > 0 {
                let cols = batch.columns();
                let out_k = unsafe { std::slice::from_raw_parts(cols[0].data as *const i32, n) };
                let out_u = unsafe { std::slice::from_raw_parts(cols[1].data as *const i64, n) };
                let out_s = unsafe { std::slice::from_raw_parts(cols[2].data as *const i64, n) };
                for i in 0..n {
                    got.insert(out_k[i], (out_u[i], out_s[i]));
                }
            }
            if prog == Progress::NeedsInput {
                break;
            }
        }
    }
    assert_eq!(got.len(), oracle_sets.len());
    for (k, set) in &oracle_sets {
        assert_eq!(
            got.get(k),
            Some(&(set.len() as i64, oracle_sums[k])),
            "mismatch for key {k}"
        );
    }

    drop((batch, reader, d0, d1, g, spec, alloc));
    assert_eq!(tas.tracker_used(), 0);
}

/// Blocker 4 regression: unkeyed `COUNT(DISTINCT)` where Driver 0 calls `begin(0)` + `finish`
/// with 0 pushed rows while Drivers 1 & 2 push overlapping values must sync Driver 0's empty
/// destination heaps to `grouping.distinct_seed` before `merge_morsels_step` merges into them.
#[test]
fn unkeyed_count_distinct_empty_morsel_zero_matches_seed() {
    use crate::kernel::group::read::GroupReader;
    use crate::kernel::row_store::RowBatch;

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    let calls = [agg(
        Function::CountDistinct,
        &[(0, SqlType::LONG)],
        SqlType::LONG,
        None,
    )];
    let spec = shared_spec(GroupSpec::new(&[], &calls, &alloc).unwrap(), &alloc);

    // Run both small (`Set::merge`, `< LARGE_STATE_BYTES`) and large (`Union::of` / cooperative
    // merge, `>= LARGE_STATE_BYTES`) cardinalities.
    for (per_driver, overlap) in [(200usize, 100usize), (40_000usize, 15_000usize)] {
        let g = Grouping::new(Arc::clone(&spec), 3, 0, 0, &alloc).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut d2 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();

        // Driver 0 opens morsel 0 (`begin(0)`) and finishes with ZERO rows pushed.
        d0.begin(0).unwrap();
        g.finish(&mut d0).unwrap();

        let v1: Vec<i64> = (0..per_driver as i64).collect();
        let v2: Vec<i64> =
            ((per_driver - overlap) as i64..(2 * per_driver - overlap) as i64).collect();
        let expected_distinct = (2 * per_driver - overlap) as i64;

        d1.begin(1).unwrap();
        for chunk in v1.chunks(4_096) {
            let cols = [fixed_col(chunk, SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: chunk.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d1.push(&g, &input) }.unwrap();
        }
        g.finish(&mut d1).unwrap();

        d2.begin(2).unwrap();
        for chunk in v2.chunks(4_096) {
            let cols = [fixed_col(chunk, SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: chunk.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d2.push(&g, &input) }.unwrap();
        }
        g.finish(&mut d2).unwrap();

        run_rounds(&g, &spec, &alloc, 3);
        assert_eq!(g.count().unwrap(), 1);

        let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
        let mut batch = RowBatch::new(&alloc);
        let mut got = Vec::new();
        for p in 0..g.parts().unwrap() {
            reader.begin(p);
            loop {
                let prog = unsafe { reader.next(&g, &mut batch) }.unwrap();
                let n = batch.rows();
                if n > 0 {
                    let cols = batch.columns();
                    let vals = unsafe { std::slice::from_raw_parts(cols[0].data as *const i64, n) };
                    got.extend_from_slice(vals);
                }
                if prog == Progress::NeedsInput {
                    break;
                }
            }
        }
        assert_eq!(
            got,
            vec![expected_distinct],
            "unkeyed COUNT(DISTINCT) empty morsel 0 mismatch for per_driver={per_driver}"
        );
        drop((batch, reader, d0, d1, d2, g));
    }

    drop((spec, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Blocker 7 regression: single-key (`order_spec.keys.len() == 1`) `DirectCountTopK` over sole
/// `COUNT(*)` (`InPlaceArgGroups::has_arg_counts()`) for both DESC and ASC, including ties and
/// all-duplicate ASC inputs.
#[test]
fn sole_count_star_direct_count_topn_single_key_asc_and_desc_with_ties() {
    use crate::kernel::row_store::RowBatch;

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
        &alloc,
    );
    assert!(spec.is_sole_count_star);

    // Case A: mix of tied heavy duplicates (count 12 x4, count 8 x4, count 3 x4) + 4,000 singletons.
    let mut mixed_ks = Vec::new();
    for k in 0..4i64 {
        for _ in 0..12 {
            mixed_ks.push(k);
        }
    }
    for k in 10..14i64 {
        for _ in 0..8 {
            mixed_ks.push(k);
        }
    }
    for k in 20..24i64 {
        for _ in 0..3 {
            mixed_ks.push(k);
        }
    }
    for k in 10_000..14_000i64 {
        mixed_ks.push(k);
    }

    // Case B: all-duplicate keys (counts 2, 3, 5, 9 — zero singletons) so ASC exercises the
    // `arg_counts` duplicate loop (`cnt >= 2 && cnt <= max_allowed`) with ties!
    let mut dup_only_ks = Vec::new();
    for k in 0..6i64 {
        for _ in 0..2 {
            dup_only_ks.push(k);
        }
    }
    for k in 100..106i64 {
        for _ in 0..3 {
            dup_only_ks.push(k);
        }
    }
    for k in 200..600i64 {
        for _ in 0..5 {
            dup_only_ks.push(k);
        }
    }
    for k in 1_000..1_006i64 {
        for _ in 0..9 {
            dup_only_ks.push(k);
        }
    }

    for (label, ks, limit_rows) in [
        ("mixed_with_ties", mixed_ks.as_slice(), 10usize),
        ("dup_only_with_ties", dup_only_ks.as_slice(), 10usize),
    ] {
        let mut oracle: HashMap<i64, i64> = HashMap::new();
        for &k in ks {
            *oracle.entry(k).or_insert(0) += 1;
        }
        let mut expected_desc: Vec<i64> = oracle.values().copied().collect();
        expected_desc.sort_unstable_by(|a, b| b.cmp(a));
        expected_desc.truncate(limit_rows);
        let mut expected_asc: Vec<i64> = oracle.values().copied().collect();
        expected_asc.sort_unstable();
        expected_asc.truncate(limit_rows);

        for is_desc in [true, false] {
            // Single sort key (`keys.len() == 1`) -> enters `DirectCountTopK` (`has_direct_count_topn`).
            let sort_keys = [KeyDesc {
                column: 1,
                ty: SqlType::LONG.code(),
                flags: if is_desc { key_flags::DESC } else { 0 },
                symbol_count: 0,
            }];
            let out_cols = [
                TypedColumn { column: 0, ty: SqlType::LONG.code() },
                TypedColumn { column: 1, ty: SqlType::LONG.code() },
            ];
            let order_spec = order_by::Spec {
                keys: &sort_keys,
                dictionaries: &[0],
                columns: &out_cols,
                locator: None,
                has_ids: false,
                tie_mask: 0,
                is_reversed: false,
                limit: Limit {
                    rows: limit_rows as u64,
                    is_first: true,
                    is_presorted: false,
                },
                skip_first: 0,
                skip_last: 0,
                drivers: 2,
                expected_rows: limit_rows as u64,
            };
            let mut gt = unsafe {
                Grouping::new_topn(
                    Arc::clone(&spec),
                    &order_spec,
                    &[],
                    2,
                    ks.len() as u64,
                    0,
                    &alloc,
                )
            }
            .unwrap();
            assert!(
                gt.has_direct_count_topn(),
                "{label}: single-key COUNT(*) Top-N must activate DirectCountTopK"
            );
            gt.partitioning = Partitioning { prior_bits: 0, bits: 4 };
            gt.limits = Limits {
                run_groups: 32,
                watched_groups: 64,
                max_groups: 64,
                watched_rows: 128,
                skipped_rows: 1 << 20,
                compacted_rows: 1 << 20,
            };
            let mid = ks.len() / 2;
            let mut d0 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut d1 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            for (drv, slice) in [(&mut d0, &ks[..mid]), (&mut d1, &ks[mid..])] {
                for chunk in slice.chunks(256) {
                    let cols = [fixed_col(chunk, SqlType::LONG)];
                    let input = GroupInput {
                        columns: &cols,
                        rows: chunk.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    };
                    unsafe { drv.push(&gt, &input) }.unwrap();
                }
            }
            gt.finish(&mut d0).unwrap();
            gt.finish(&mut d1).unwrap();
            run_rounds(&gt, &spec, &alloc, 2);

            let topn_n = gt.topn_rows().unwrap();
            assert_eq!(topn_n, limit_rows, "{label}: is_desc={is_desc}");
            let mut topn_batch = RowBatch::new(&alloc);
            gt.topn_read(0, topn_n, &mut topn_batch).unwrap();
            let tcols = topn_batch.columns();
            let tk = unsafe { std::slice::from_raw_parts(tcols[0].data as *const i64, topn_n) };
            let tc = unsafe { std::slice::from_raw_parts(tcols[1].data as *const i64, topn_n) };

            let mut seen_keys = std::collections::HashSet::new();
            for i in 0..topn_n {
                assert!(
                    seen_keys.insert(tk[i]),
                    "{label}: duplicate key {} in DirectCountTopK is_desc={is_desc}",
                    tk[i]
                );
                assert_eq!(
                    oracle.get(&tk[i]),
                    Some(&tc[i]),
                    "{label}: wrong count for key {} is_desc={is_desc}",
                    tk[i]
                );
            }
            let expected_counts = if is_desc {
                &expected_desc
            } else {
                &expected_asc
            };
            assert_eq!(
                tc,
                expected_counts.as_slice(),
                "{label}: DirectCountTopK counts mismatch is_desc={is_desc}"
            );
        }
    }

    drop((spec, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn w2_swwc_multiline_24_40_48_unaligned_prefix_nt_and_oom_all_tiers() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let part = Partitioning { prior_bits: 0, bits: 4 }; // 16 partitions

    for &stride in &[24usize, 40, 48] {
        assert!(SwwcBuffer::supports_stride(stride));
        assert!(!SwwcBuffer::is_single_line_stride(stride));
        for &isa in Isa::ALL {
            if !isa.is_supported() {
                continue;
            }
            let tier = Tier::new(isa).unwrap();
            let mut spread = Spread::of_partitions_fixed_chunk(part, 8 << 10, &alloc).unwrap();
            let mut swwc = SwwcBuffer::try_new(part, stride, &alloc)
                .unwrap()
                .expect("expected multiline SWWC allocation");
            let mut spilled_bytes = 0usize;

            // Prefix 1 single row into partition 0 via `Spread::place` so subsequent bursts in
            // partition 0 land on a non-64B-aligned address (verifies lazy activation alignment
            // guard before NT stores).
            let mut expected: Vec<Vec<u8>> = vec![Vec::new(); part.count()];
            let prefix_hash = 0u64;
            let mut prefix_dst = [0u64; 1];
            spread
                .place(part, &[prefix_hash], stride, &mut prefix_dst)
                .unwrap();
            let prefix_row: Vec<u8> = (0..stride).map(|b| (0xA0 + b) as u8).collect();
            unsafe {
                std::ptr::copy_nonoverlapping(
                    prefix_row.as_ptr(),
                    prefix_dst[0] as *mut u8,
                    stride,
                );
            }
            expected[0].extend_from_slice(&prefix_row);
            spilled_bytes += stride;

            // Phase 1 (below NT threshold): 3,000 rows covering full bursts + chunk growth.
            let n1 = 3_000usize;
            let mut hashes1 = Vec::with_capacity(n1);
            let mut staged1 = vec![0u8; n1 * stride];
            let shift = u64::BITS - part.bits;
            for i in 0..n1 {
                let p = (i * 7 + 3) % part.count();
                let h = ((p as u64) << shift)
                    | ((i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> part.bits);
                hashes1.push(h);
                let row = &mut staged1[i * stride..(i + 1) * stride];
                for (b, slot) in row.iter_mut().enumerate() {
                    *slot = ((i.wrapping_mul(13) ^ b.wrapping_mul(29)) & 0xFF) as u8;
                }
                expected[p].extend_from_slice(row);
            }
            unsafe {
                swwc.scatter_staged(
                    tier,
                    part,
                    &hashes1,
                    staged1.as_ptr(),
                    n1,
                    &mut spread,
                    &mut spilled_bytes,
                )
            }
            .unwrap();
            assert!(!swwc.has_nt_stores() && !swwc.has_crossed_nt_threshold());

            // Phase 2 (above NT threshold): verify NT flag & alignment-safe multi-line stream.
            spilled_bytes = NT_STORE_THRESHOLD_BYTES;
            let n2 = 1_000usize;
            let mut hashes2 = Vec::with_capacity(n2);
            let mut staged2 = vec![0u8; n2 * stride];
            for i in 0..n2 {
                let p = i % part.count();
                let h = ((p as u64) << shift)
                    | ((i as u64).wrapping_mul(0x517C_C1B7_2722_0A95) >> part.bits);
                hashes2.push(h);
                let row = &mut staged2[i * stride..(i + 1) * stride];
                for (b, slot) in row.iter_mut().enumerate() {
                    *slot = ((i.wrapping_mul(17) ^ b.wrapping_mul(31) ^ 0x5A) & 0xFF) as u8;
                }
                expected[p].extend_from_slice(row);
            }
            unsafe {
                swwc.scatter_staged(
                    tier,
                    part,
                    &hashes2,
                    staged2.as_ptr(),
                    n2,
                    &mut spread,
                    &mut spilled_bytes,
                )
            }
            .unwrap();
            assert!(
                swwc.has_crossed_nt_threshold(),
                "stride={stride} isa={isa:?}"
            );
            assert_eq!(
                swwc.has_nt_stores(),
                HAS_FULL_LINE_64_NT,
                "stride={stride} isa={isa:?}"
            );

            swwc.flush_all(tier, &mut spread, &mut spilled_bytes)
                .unwrap();
            assert_eq!(swwc.pending_rows(), 0);
            assert!(!swwc.has_nt_stores() && !swwc.has_crossed_nt_threshold());
            assert_eq!(spread.rows(), 1 + n1 + n2);

            let mut bufs = crate::allocator::AcVec::new_in(alloc.clone());
            let mut runs = crate::allocator::AcVec::new_in(alloc.clone());
            for (p_idx, exp_bytes) in expected.iter().enumerate() {
                bufs.clear();
                spread.take(part, p_idx, stride, &mut bufs).unwrap();
                assert_eq!(bufs.len(), 1);
                // ~250 rows/partition (~6-12 KiB) must pack into <= 3 grown 8 KiB chunks
                // via `RowBuffer::add_burst`, NOT 31-62 per-burst 192B/320B chunks.
                assert!(
                    bufs[0].chunk_count() <= 3,
                    "stride={stride} isa={isa:?} part={p_idx} chunk_count={} (expected <= 3)",
                    bufs[0].chunk_count()
                );
                let mut got = Vec::new();
                for buf in bufs.iter_mut() {
                    runs.clear();
                    buf.runs(stride, &mut runs).unwrap();
                    for run in runs.iter() {
                        let slice =
                            unsafe { std::slice::from_raw_parts(run.start, run.rows * stride) };
                        got.extend_from_slice(slice);
                    }
                }
                assert_eq!(
                    got, *exp_bytes,
                    "mismatch stride={stride} isa={isa:?} part={p_idx}"
                );
            }
        }
    }

    // `RowBuffer::add_burst` OOM halving fallback: when an 8 KiB burst chunk exceeds the memory
    // limit, `grow_burst` falls back to 1/4 size or single `burst_bytes` cleanly with zero leak.
    {
        let tas_lim = TestAllocatorState::new().with_memory_tracker();
        tas_lim.set_tracker_limit(3 << 10);
        let lim_alloc = tas_lim.allocator();
        for &burst in &[192usize, 320] {
            let mut buf = RowBuffer::new_fixed_chunk(8 << 10, &lim_alloc);
            let p0 = buf.add_burst(burst).expect("1/4 OOM fallback must succeed");
            assert_eq!((p0 as usize) & 63, 0, "burst chunk must be 64B-aligned");
            let p1 = buf
                .add_burst(burst)
                .expect("second burst must fit inside fallback chunk");
            assert_eq!(p1 as usize, p0 as usize + burst);
            assert_eq!(buf.chunk_count(), 1);
            drop(buf);
        }
        tas_lim.set_tracker_limit(640);
        {
            let mut buf = RowBuffer::new_fixed_chunk(8 << 10, &lim_alloc);
            let p0 = buf
                .add_burst(320)
                .expect("exact single-burst OOM fallback must succeed");
            assert_eq!((p0 as usize) & 63, 0);
            assert_eq!(buf.chunk_count(), 1);
        }
        tas_lim.set_tracker_limit(64);
        {
            let mut buf = RowBuffer::new_fixed_chunk(8 << 10, &lim_alloc);
            let err = buf.add_burst(320).unwrap_err();
            assert!(err.is_out_of_memory());
        }
        drop(lim_alloc);
        assert_eq!(tas_lim.rss_mem_used(), 0);
    }

    // End-to-end 24B `apart` `Pass::Skip` SWWC paths (`scatter_word64_2x8` and
    // `scatter_compact_pair_24`) at `bits = 10` (1024 partitions).
    {
        let calls_2x8 = [
            agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
            agg(Function::Sum, &[(2, SqlType::LONG)], SqlType::LONG, None),
        ];
        let spec_2x8 = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls_2x8, &alloc).unwrap(),
            &alloc,
        );
        let mut g = Grouping::new(Arc::clone(&spec_2x8), 4, 0, 0, &alloc).unwrap();
        g.partitioning = Partitioning { prior_bits: 0, bits: 10 };
        g.set_expected_rows(4_000_000);
        g.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 64,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut d = GroupDriver::new(Arc::clone(&spec_2x8), &alloc).unwrap();
        let n = 16_384usize;
        let ks: Vec<i64> = (0..n as i64).map(|i| i % 12_000).collect();
        let v1: Vec<i64> = (0..n as i64).map(|i| (i * 3) % 97 - 40).collect();
        let v2: Vec<i64> = (0..n as i64).map(|i| (i * 5) % 113 - 50).collect();
        let mut oracle: HashMap<i64, (i64, i64)> = HashMap::new();
        for i in 0..n {
            let e = oracle.entry(ks[i]).or_insert((0, 0));
            e.0 += v1[i];
            e.1 += v2[i];
        }
        for off in (0..n).step_by(1_024) {
            let end = (off + 1_024).min(n);
            let cols = [
                fixed_col(&ks[off..end], SqlType::LONG),
                fixed_col(&v1[off..end], SqlType::LONG),
                fixed_col(&v2[off..end], SqlType::LONG),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d.push(&g, &input) }.unwrap();
        }
        assert!(d.is_skipping(), "24B Word64+2x8 must enter Pass::Skip");
        g.finish(&mut d).unwrap();
        run_rounds(&g, &spec_2x8, &alloc, 4);
        let got = read_all_rows(&g, &spec_2x8, &alloc);
        assert_eq!(got.len(), oracle.len());
        for row in &got {
            let k = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
            let s1 = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
            let s2 = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!((s1, s2), oracle[&k], "24B Word64+2x8 key={k}");
        }

        let calls_pair = [agg(
            Function::Sum,
            &[(2, SqlType::LONG)],
            SqlType::LONG,
            None,
        )];
        let spec_pair = shared_spec(
            GroupSpec::new(
                &[(0, SqlType::LONG), (1, SqlType::LONG)],
                &calls_pair,
                &alloc,
            )
            .unwrap(),
            &alloc,
        );
        let mut gp = Grouping::new(Arc::clone(&spec_pair), 4, 0, 0, &alloc).unwrap();
        gp.partitioning = Partitioning { prior_bits: 0, bits: 10 };
        gp.set_expected_rows(4_000_000);
        gp.limits = g.limits;
        let mut dp = GroupDriver::new(Arc::clone(&spec_pair), &alloc).unwrap();
        let k0: Vec<i64> = (0..n as i64).map(|i| i % 12_000).collect();
        let k1: Vec<i64> = (0..n as i64).map(|i| (i % 12_000) * 7 + 1).collect();
        let mut pair_oracle: HashMap<(i64, i64), i64> = HashMap::new();
        for i in 0..n {
            *pair_oracle.entry((k0[i], k1[i])).or_insert(0) += v1[i];
        }
        for off in (0..n).step_by(1_024) {
            let end = (off + 1_024).min(n);
            let cols = [
                fixed_col(&k0[off..end], SqlType::LONG),
                fixed_col(&k1[off..end], SqlType::LONG),
                fixed_col(&v1[off..end], SqlType::LONG),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { dp.push(&gp, &input) }.unwrap();
        }
        assert!(dp.is_skipping(), "24B compact pair must enter Pass::Skip");
        gp.finish(&mut dp).unwrap();
        run_rounds(&gp, &spec_pair, &alloc, 4);
        let got_pair = read_all_rows(&gp, &spec_pair, &alloc);
        assert_eq!(got_pair.len(), pair_oracle.len());
        for row in &got_pair {
            let a = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
            let b = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
            let s = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(s, pair_oracle[&(a, b)], "24B compact pair key=({a},{b})");
        }
    }

    // Tight memory OOM during multiline SWWC allocation falls back cleanly to Ok(None), zero leak.
    {
        let tas_lim = TestAllocatorState::new().with_memory_tracker();
        tas_lim.set_tracker_limit(16 << 10);
        let lim_alloc = tas_lim.allocator();
        let p10 = Partitioning { prior_bits: 0, bits: 10 };
        assert!(SwwcBuffer::try_new(p10, 40, &lim_alloc).unwrap().is_none());
        drop(lim_alloc);
        assert_eq!(tas_lim.rss_mem_used(), 0);
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn w2_hash_state_width_min_ratio_cross_driver_skip_and_no_solo_lead() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. CPU-aware L2 clamp and state-width-dependent `min_ratio_for`.
    let l2 = merge_l2_bytes();
    assert!((1 << 20..=4 << 20).contains(&l2));

    let c_star = [agg(Function::CountStar, &[], SqlType::LONG, None)];
    let c_sum = [agg(
        Function::Sum,
        &[(1, SqlType::LONG)],
        SqlType::LONG,
        None,
    )];
    let c_two = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
    ];
    let c_four = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
        agg(Function::Avg, &[(1, SqlType::LONG)], SqlType::DOUBLE, None),
        agg(Function::Min, &[(1, SqlType::LONG)], SqlType::LONG, None),
    ];
    let c_distinct = [agg(
        Function::CountDistinct,
        &[(1, SqlType::LONG)],
        SqlType::LONG,
        None,
    )];
    let spec_int_cnt = GroupSpec::new(&[(0, SqlType::INT)], &c_star, &alloc).unwrap();
    let spec_int_sum = GroupSpec::new(&[(0, SqlType::INT)], &c_sum, &alloc).unwrap();
    let spec_int_two = GroupSpec::new(&[(0, SqlType::INT)], &c_two, &alloc).unwrap();
    let spec_int_four = GroupSpec::new(&[(0, SqlType::INT)], &c_four, &alloc).unwrap();
    let spec_int_dist = GroupSpec::new(&[(0, SqlType::INT)], &c_distinct, &alloc).unwrap();
    // Dense Array: 2 for growing or <= 32B states, 4 for wider fixed states.
    assert_eq!(min_ratio_for(&spec_int_cnt, true), 2);
    assert_eq!(min_ratio_for(&spec_int_sum, true), 2);
    assert_eq!(min_ratio_for(&spec_int_two, true), 2);
    assert_eq!(min_ratio_for(&spec_int_four, true), 4);
    assert_eq!(min_ratio_for(&spec_int_dist, true), 2);

    let spec_long_cnt = GroupSpec::new(&[(0, SqlType::LONG)], &c_star, &alloc).unwrap();
    let spec_long_sum = GroupSpec::new(&[(0, SqlType::LONG)], &c_sum, &alloc).unwrap();
    let spec_long_two = GroupSpec::new(&[(0, SqlType::LONG)], &c_two, &alloc).unwrap();
    let spec_long_four = GroupSpec::new(&[(0, SqlType::LONG)], &c_four, &alloc).unwrap();
    let spec_3col_cnt = GroupSpec::new(
        &[(0, SqlType::INT), (1, SqlType::INT), (2, SqlType::LONG)],
        &c_star,
        &alloc,
    )
    .unwrap();
    let spec_long_dist = GroupSpec::new(&[(0, SqlType::LONG)], &c_distinct, &alloc).unwrap();
    // Single-column arg_row Lines scale from 5..=17; multi-column & growing stay at 5.
    assert_eq!(min_ratio_for(&spec_long_cnt, false), 5);
    assert_eq!(min_ratio_for(&spec_long_sum, false), 10);
    assert_eq!(min_ratio_for(&spec_long_two, false), 12);
    assert!(min_ratio_for(&spec_long_four, false) >= 15);
    assert_eq!(min_ratio_for(&spec_3col_cnt, false), 5);
    assert_eq!(min_ratio_for(&spec_long_dist, false), 5);

    // 2. Cross-driver immediate `Pass::Skip`: once Driver 0 bypasses on high-cardinality input,
    //    newly pushing Driver 1 enters `Pass::Skip` on batch 0 (100% bypassed, zero Stage-1 table).
    {
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &c_star, &alloc).unwrap(),
            &alloc,
        );
        let g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g.set_expected_rows(4_000_000);
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut oracle: HashMap<i64, i64> = HashMap::new();

        let k0: Vec<i64> = (0..32_768i64).collect();
        for &k in &k0 {
            *oracle.entry(k).or_insert(0) += 1;
        }
        for chunk in k0.chunks(2_048) {
            let cols = [fixed_col(chunk, SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: chunk.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d0.push(&g, &input) }.unwrap();
        }
        assert!(d0.is_skipping(), "driver 0 must enter Pass::Skip");

        let k1: Vec<i64> = (100_000..108_192i64).collect();
        for &k in &k1 {
            *oracle.entry(k).or_insert(0) += 1;
        }
        for chunk in k1.chunks(2_048) {
            let cols = [fixed_col(chunk, SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: chunk.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d1.push(&g, &input) }.unwrap();
        }
        assert!(d1.is_skipping());
        assert_eq!(
            d1.bypassed_rows(),
            k1.len(),
            "late sibling driver must bypass 100% of rows from batch 0"
        );
        g.finish(&mut d0).unwrap();
        g.finish(&mut d1).unwrap();
        run_rounds(&g, &spec, &alloc, 4);
        assert_eq!(g.count().unwrap(), oracle.len());
    }

    // 3. P1-122 regression: high-cardinality shared GROUP BY on 300K expected rows MUST enter
    //    `Pass::Skip` immediately instead of solo-locking on 1 thread, and `bypassed_rows()`
    //    reports exact finished bypassed rows (0 before finish, > 0 after finish).
    {
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &c_sum, &alloc).unwrap(),
            &alloc,
        );
        let g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g.set_expected_rows(300_000);
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let ks: Vec<i64> = (0..40_000i64).collect();
        let vs: Vec<i64> = (0..40_000i64).map(|x| x * 3 + 1).collect();
        for off in (0..ks.len()).step_by(2_048) {
            let end = (off + 2_048).min(ks.len());
            let cols = [
                fixed_col(&ks[off..end], SqlType::LONG),
                fixed_col(&vs[off..end], SqlType::LONG),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d0.push(&g, &input) }.unwrap();
        }
        assert!(
            d0.is_skipping(),
            "high-card multi-driver lead must enter Pass::Skip instead of solo-locking"
        );
        assert_eq!(
            g.bypassed_rows(),
            0,
            "bypassed_rows() must report 0 before any driver finishes"
        );
        g.finish(&mut d0).unwrap();
        assert!(
            g.bypassed_rows() > 0,
            "bypassed_rows() must report bypassed rows after finish"
        );
        run_rounds(&g, &spec, &alloc, 4);
        assert_eq!(g.count().unwrap(), ks.len());
    }

    // 4. M2 regression: unlimited driver near the end of `expected_rows` skips redundant
    //    mid-scan compaction (`merged_rows() == 0`), whereas a query memory limit still compacts.
    {
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &c_sum, &alloc).unwrap(),
            &alloc,
        );
        let mut g_unlim = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g_unlim.set_expected_rows(16_000); // driver_rows = 4,000
        g_unlim.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 64,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 2_048,
        };
        let mut d_unlim = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let ks: Vec<i64> = (0..4_000i64).map(|i| (i % 512) * 100_000).collect();
        let vs: Vec<i64> = vec![1; ks.len()];
        for off in (0..ks.len()).step_by(512) {
            let end = (off + 512).min(ks.len());
            let cols = [
                fixed_col(&ks[off..end], SqlType::LONG),
                fixed_col(&vs[off..end], SqlType::LONG),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d_unlim.push(&g_unlim, &input) }.unwrap();
        }
        assert_eq!(
            d_unlim.merged_rows(),
            0,
            "unlimited driver near end of expected_rows must skip redundant mid-scan compaction"
        );
        g_unlim.finish(&mut d_unlim).unwrap();
        run_rounds(&g_unlim, &spec, &alloc, 4);
        assert_eq!(g_unlim.count().unwrap(), 512);

        // Under a query_limit, compaction MUST still run at `compacted_rows`.
        let tas_lim = TestAllocatorState::new().with_memory_tracker();
        tas_lim.set_tracker_limit(64 << 20);
        let alloc_lim = tas_lim.allocator();
        let spec_lim = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &c_sum, &alloc_lim).unwrap(),
            &alloc_lim,
        );
        let mut g_lim = Grouping::new(Arc::clone(&spec_lim), 4, 0, 0, &alloc_lim).unwrap();
        g_lim.set_expected_rows(16_000);
        g_lim.limits = g_unlim.limits;
        let mut d_lim = GroupDriver::new(Arc::clone(&spec_lim), &alloc_lim).unwrap();
        for off in (0..ks.len()).step_by(512) {
            let end = (off + 512).min(ks.len());
            let cols = [
                fixed_col(&ks[off..end], SqlType::LONG),
                fixed_col(&vs[off..end], SqlType::LONG),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d_lim.push(&g_lim, &input) }.unwrap();
        }
        assert!(
            d_lim.merged_rows() > 0,
            "memory-limited driver must still compact spilled rows at threshold"
        );
        g_lim.finish(&mut d_lim).unwrap();
        run_rounds(&g_lim, &spec_lim, &alloc_lim, 4);
        assert_eq!(g_lim.count().unwrap(), 512);
        drop((d_lim, g_lim, spec_lim, alloc_lim));
        assert_eq!(tas_lim.rss_mem_used(), 0);
    }

    // 5. M3 regression: `prefers_inplace_arg` enforces the 75% live-ratio rule for streaming
    //    fused consumers on non-trivial aggregates (`SUM`), while keeping sole `COUNT(*)` in-place.
    {
        let mut scratch = InPlaceScratch::new(&spec_long_sum, &alloc).unwrap();
        assert!(scratch.prefers_inplace_arg(&spec_long_sum, true));
        scratch.last_ratio = Some((1_000, 250)); // 4 rows/key -> 25% live < 75%
        assert!(
            !scratch.prefers_inplace_arg(&spec_long_sum, true),
            "streaming SUM with 4 rows/key must drop out of lazy in-place arg mode"
        );
        assert!(
            scratch.prefers_inplace_arg(&spec_long_cnt, true),
            "streaming sole COUNT(*) stays in-place for flat arg_counts"
        );
        scratch.last_ratio = Some((1_000, 800)); // 80% live >= 75%
        assert!(scratch.prefers_inplace_arg(&spec_long_sum, true));
    }

    drop((
        spec_int_cnt,
        spec_int_sum,
        spec_int_two,
        spec_int_four,
        spec_int_dist,
        spec_long_cnt,
        spec_long_sum,
        spec_long_two,
        spec_long_four,
        spec_3col_cnt,
        spec_long_dist,
        alloc,
    ));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn swwc_wide_strides_56_80_96_112_128_all_tiers() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let part = Partitioning { prior_bits: 0, bits: 4 }; // 16 partitions

    for &stride in &[56usize, 80, 96, 112, 128] {
        assert!(SwwcBuffer::supports_stride(stride), "stride={stride}");
        assert!(
            !SwwcBuffer::is_single_line_stride(stride),
            "stride={stride}"
        );
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            let mut spread = Spread::of_partitions_fixed_chunk(part, 8 << 10, &alloc).unwrap();
            let mut swwc = SwwcBuffer::try_new(part, stride, &alloc)
                .unwrap()
                .expect("expected SWWC allocation for wide stride");
            let mut spilled_bytes = 0usize;

            let mut expected: Vec<Vec<u8>> = vec![Vec::new(); part.count()];
            let shift = u64::BITS - part.bits;

            // Unaligned 1-row prefix into partition 0 via `Spread::place` so bursts exercise
            // the non-64B-aligned fallback even when above the NT threshold.
            let mut prefix_dst = [0u64; 1];
            spread
                .place(part, &[0u64], stride, &mut prefix_dst)
                .unwrap();
            let prefix_row: Vec<u8> = (0..stride).map(|b| (0xC0 + b) as u8).collect();
            // SAFETY: `prefix_dst[0]` holds `stride` writable bytes.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    prefix_row.as_ptr(),
                    prefix_dst[0] as *mut u8,
                    stride,
                );
            }
            expected[0].extend_from_slice(&prefix_row);
            spilled_bytes += stride;

            // Phase 1: below NT threshold.
            let n1 = 512usize;
            let mut hashes1 = Vec::with_capacity(n1);
            let mut staged1 = vec![0u8; n1 * stride];
            for i in 0..n1 {
                let p = (i * 5 + 1) % part.count();
                let h = ((p as u64) << shift)
                    | ((i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> part.bits);
                hashes1.push(h);
                let row = &mut staged1[i * stride..(i + 1) * stride];
                for (b, slot) in row.iter_mut().enumerate() {
                    *slot = ((i.wrapping_mul(11) ^ b.wrapping_mul(23)) & 0xFF) as u8;
                }
                expected[p].extend_from_slice(row);
            }
            // SAFETY: `staged1` holds `n1 * stride` readable bytes.
            unsafe {
                swwc.scatter_staged(
                    tier,
                    part,
                    &hashes1,
                    staged1.as_ptr(),
                    n1,
                    &mut spread,
                    &mut spilled_bytes,
                )
            }
            .unwrap();
            assert!(!swwc.has_nt_stores() && !swwc.has_crossed_nt_threshold());

            // Phase 2: above NT threshold (exercises direct 128B multi-line NT & staged NT).
            spilled_bytes = NT_STORE_THRESHOLD_BYTES;
            let n2 = 259usize; // not divisible by 16 -> leaves partial bursts in `flush_all`
            let mut hashes2 = Vec::with_capacity(n2);
            let mut staged2 = vec![0u8; n2 * stride];
            for i in 0..n2 {
                let p = i % part.count();
                let h = ((p as u64) << shift)
                    | ((i as u64).wrapping_mul(0x517C_C1B7_2722_0A95) >> part.bits);
                hashes2.push(h);
                let row = &mut staged2[i * stride..(i + 1) * stride];
                for (b, slot) in row.iter_mut().enumerate() {
                    *slot = ((i.wrapping_mul(19) ^ b.wrapping_mul(37) ^ 0x3C) & 0xFF) as u8;
                }
                expected[p].extend_from_slice(row);
            }
            // SAFETY: `staged2` holds `n2 * stride` readable bytes.
            unsafe {
                swwc.scatter_staged(
                    tier,
                    part,
                    &hashes2,
                    staged2.as_ptr(),
                    n2,
                    &mut spread,
                    &mut spilled_bytes,
                )
            }
            .unwrap();
            assert!(
                swwc.has_crossed_nt_threshold(),
                "stride={stride} isa={isa:?}"
            );
            assert_eq!(
                swwc.has_nt_stores(),
                HAS_FULL_LINE_64_NT,
                "stride={stride} isa={isa:?}"
            );

            swwc.flush_all(tier, &mut spread, &mut spilled_bytes)
                .unwrap();
            assert_eq!(swwc.pending_rows(), 0);
            assert!(!swwc.has_nt_stores());

            for (p, exp_bytes) in expected.iter().enumerate() {
                let mut bufs = crate::allocator::AcVec::new_in(alloc.clone());
                spread.take(part, p, stride, &mut bufs).unwrap();
                let mut actual = Vec::new();
                let mut runs = crate::allocator::AcVec::new_in(alloc.clone());
                for buf in bufs.iter_mut() {
                    buf.runs(stride, &mut runs).unwrap();
                }
                for run in runs.iter() {
                    let slice = unsafe { std::slice::from_raw_parts(run.start, run.rows * stride) };
                    actual.extend_from_slice(slice);
                }
                assert_eq!(
                    actual, *exp_bytes,
                    "mismatch stride={stride} isa={isa:?} part={p}"
                );
            }
        }
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}
