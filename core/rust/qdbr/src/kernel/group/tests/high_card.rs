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
//! - G-2: Fixed-size 4-way set-associative evicting group table with Second-Chance CLOCK
//!   eviction, same-batch dirty-slot eviction, adaptive `< 25%` hit-rate exit to `Pass::Skip`,
//!   non-lasting text-arena growth bounding, `keys.unequal()` safety, and zero activation on
//!   near-unique streams.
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
use crate::kernel::expr::errors::{CellError, ErrorKind};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::types::SqlType;
use crate::kernel::fixtures::{long, read, Outputs, Relation, Row};
use crate::kernel::group::evict::{min_hit_pct, HeavyHitterTable};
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
use crate::kernel::prefetch::l2_cache_bytes;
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
fn g2_evicting_activates_on_skewed_varchar_and_fixed_streams_with_exact_parity() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let mut rng = StdRng::seed_from_u64(0x62_0001);

    // Skewed (LONG, VARCHAR) stream with inline <=12B, external >12B UTF-8, empty, and NULL texts,
    // plus multi-agg + FILTER!
    let calls = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Sum, &[(2, SqlType::LONG)], SqlType::LONG, None),
        agg(Function::Sum, &[(2, SqlType::LONG)], SqlType::LONG, Some(3)),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::VARCHAR)], &calls, &alloc).unwrap(),
        &alloc,
    );

    let mut grouping = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
    grouping.partitioning = Partitioning { prior_bits: 0, bits: 4 };
    grouping.limits = Limits {
        run_groups: 64,
        watched_groups: 128,
        max_groups: 256,
        watched_rows: 256,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };

    // Build 30,000 rows: 60% hit 100 hot keys, 40% are distinct cold keys (> cap so G-2 activates!).
    let n = 30_000usize;
    let mut all_rows: Vec<Row> = Vec::with_capacity(n);
    type OracleKey = (i64, Option<Vec<u8>>);
    let mut oracle: HashMap<OracleKey, (i64, i64, Option<i64>)> = HashMap::new();
    for i in 0..n {
        let (uid, phrase) = if i % 5 < 3 {
            let h = (i % 100) as i64;
            let s = match h % 4 {
                0 => None,
                1 => Some(Vec::new()),
                2 => Some(format!("hot_{h}").into_bytes()), // inline <= 12B
                _ => Some(format!("hot_external_phrase_{h:04}_🦀_utf8").into_bytes()), // > 12B UTF-8
            };
            (h, s)
        } else {
            let c = 10_000 + i as i64;
            let s = if i % 2 == 0 {
                Some(format!("c_{c}").into_bytes())
            } else {
                Some(format!("cold_long_search_query_{c:08}_payload").into_bytes())
            };
            (c, s)
        };
        let v = (i as i64 % 97) - 48;
        let cond = (i % 2 == 0) as u8;
        all_rows.push(vec![long(uid), phrase.clone(), long(v), Some(vec![cond])]);
        let e = oracle.entry((uid, phrase)).or_insert((0, 0, None));
        e.0 += 1;
        e.1 += v;
        if cond != 0 {
            e.2 = Some(e.2.unwrap_or(0) + v);
        }
    }

    let rel = Relation::new(
        vec![
            SqlType::LONG,
            SqlType::VARCHAR,
            SqlType::LONG,
            SqlType::BOOLEAN,
        ],
        all_rows,
        1,
        &mut rng,
    );
    let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
    let mut saw_caching = false;
    for chunk in rel.rows.chunks(1_024) {
        let batch = rel.batch(chunk, &mut rng);
        let input = GroupInput {
            columns: &batch.descs,
            rows: chunk.len(),
            tokens: Tokens::From(0),
            lasting: &[], // non-lasting: forces text copying into arena!
        };
        unsafe { driver.push(&grouping, &input) }.unwrap();
        if driver.is_evicting() {
            saw_caching = true;
        }
    }
    assert!(
        saw_caching,
        "expected skewed stream to activate G-2 Pass::Evict"
    );
    let (cap, hits, misses, _evictions) = driver.evicting_stats().expect("expected EvictingTable");
    assert!(cap >= 1_024);
    assert!(
        hits > 1_000,
        "expected hot keys to hit inside EvictingTable, got hits={hits}"
    );
    assert!(misses > 0);
    grouping.finish(&mut driver).unwrap();

    run_rounds(&grouping, &spec, &alloc, 4);
    assert_eq!(grouping.count().unwrap(), oracle.len());
    let got = read_all_rows(&grouping, &spec, &alloc);
    assert_eq!(got.len(), oracle.len());
    for row in &got {
        let uid = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
        let phrase = row[1].clone();
        let cnt = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
        let sum = i64::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
        let fsum = i64::from_le_bytes(row[4].as_ref().unwrap()[..].try_into().unwrap());
        let &(ec, es, ef) = oracle.get(&(uid, phrase)).expect("missing oracle key");
        assert_eq!(cnt, ec);
        assert_eq!(sum, es);
        assert_eq!(fsum, ef.unwrap_or(i64::MIN));
    }

    drop((driver, grouping, spec, rel, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn g2_evicting_adaptive_exit_to_skip_and_bypass_on_unique_stream() {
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

    // Part A: Pure unique stream MUST bypass EvictingTable and go straight to Pass::Skip!
    let mut g_unique = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
    g_unique.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 128,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let mut d_unique = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
    let u_keys: Vec<i64> = (0..10_000i64).collect();
    let u_vals: Vec<i64> = vec![1i64; 10_000];
    for off in (0..10_000).step_by(512) {
        let end = (off + 512).min(10_000);
        let cols = [
            fixed_col(&u_keys[off..end], SqlType::LONG),
            fixed_col(&u_vals[off..end], SqlType::LONG),
        ];
        let input = GroupInput {
            columns: &cols,
            rows: end - off,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { d_unique.push(&g_unique, &input) }.unwrap();
        assert!(
            !d_unique.is_evicting(),
            "unique stream must never enter Pass::Evict"
        );
    }
    assert!(
        d_unique.is_skipping(),
        "unique stream must enter Pass::Skip"
    );
    assert!(
        d_unique.evicting_stats().is_none(),
        "unique stream must not allocate EvictingTable"
    );
    g_unique.finish(&mut d_unique).unwrap();
    run_rounds(&g_unique, &spec, &alloc, 4);
    assert_eq!(g_unique.count().unwrap(), 10_000);

    // Part B: Skewed stream enters Pass::Evict, then shifts to 100% unique -> exits cleanly to Pass::Skip!
    let mut g_shift = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
    g_shift.partitioning = Partitioning { prior_bits: 0, bits: 4 };
    g_shift.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 128,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let mut d_shift = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
    let mut oracle: HashMap<i64, (i64, i64)> = HashMap::new();
    // Phase 1: 4,000 skewed rows (60% hot over 40 keys, 40% cold) -> enters Pass::Evict.
    let mut p1_k = Vec::with_capacity(4_000);
    let mut p1_v = Vec::with_capacity(4_000);
    for i in 0..4_000i64 {
        let k = if i % 5 < 3 { i % 40 } else { 10_000 + i };
        let v = (i % 7) + 1;
        p1_k.push(k);
        p1_v.push(v);
        let e = oracle.entry(k).or_insert((0, 0));
        e.0 += 1;
        e.1 += v;
    }
    let mut entered_cache = false;
    for off in (0..4_000).step_by(256) {
        let end = (off + 256).min(4_000);
        let cols = [
            fixed_col(&p1_k[off..end], SqlType::LONG),
            fixed_col(&p1_v[off..end], SqlType::LONG),
        ];
        let input = GroupInput {
            columns: &cols,
            rows: end - off,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { d_shift.push(&g_shift, &input) }.unwrap();
        if d_shift.is_evicting() {
            entered_cache = true;
        }
    }
    assert!(
        entered_cache,
        "Phase 1 skewed stream must enter Pass::Evict"
    );

    // Phase 2: 24,000 purely unique rows (> EVAL_WINDOW_ROWS = 16,384) -> < 25% hit rate -> exits to Pass::Skip!
    let p2_k: Vec<i64> = (1_000_000..1_024_000i64).collect();
    let p2_v: Vec<i64> = vec![3i64; 24_000];
    for &k in &p2_k {
        oracle.insert(k, (1, 3));
    }
    for off in (0..24_000).step_by(1_024) {
        let end = (off + 1_024).min(24_000);
        let cols = [
            fixed_col(&p2_k[off..end], SqlType::LONG),
            fixed_col(&p2_v[off..end], SqlType::LONG),
        ];
        let input = GroupInput {
            columns: &cols,
            rows: end - off,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { d_shift.push(&g_shift, &input) }.unwrap();
    }
    assert!(
        d_shift.is_skipping(),
        "Pass::Evict must adaptively exit to Pass::Skip when hit rate drops < 25%"
    );
    assert!(!d_shift.is_evicting());

    g_shift.finish(&mut d_shift).unwrap();
    run_rounds(&g_shift, &spec, &alloc, 4);
    assert_eq!(g_shift.count().unwrap(), oracle.len());
    let rows = read_all_rows(&g_shift, &spec, &alloc);
    assert_eq!(rows.len(), oracle.len());
    for r in &rows {
        let k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
        let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
        let s = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
        assert_eq!(oracle.get(&k), Some(&(c, s)));
    }

    // Part C: Failed cell while in Pass::Evict returns exact CellError and renews cleanly.
    let mut excess = Excess::new(usize::MAX);
    g_shift.renew(4, &mut excess);
    d_shift.renew(&mut g_shift, &mut excess);
    g_shift.partitioning = Partitioning { prior_bits: 0, bits: 4 };
    g_shift.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 128,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    for off in (0..4_000).step_by(256) {
        let end = (off + 256).min(4_000);
        let cols = [
            fixed_col(&p1_k[off..end], SqlType::LONG),
            fixed_col(&p1_v[off..end], SqlType::LONG),
        ];
        let input = GroupInput {
            columns: &cols,
            rows: end - off,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { d_shift.push(&g_shift, &input) }.unwrap();
    }
    assert!(d_shift.is_evicting());
    let err_rec = [CellError {
        row: 7,
        root: 0,
        kind: ErrorKind::DivisionByZero as u16,
        position: 42,
        data: 0,
        data_size: 0,
        a: 0,
        b: 0,
        c: 0,
        d: 0,
        e: 0,
    }];
    let mut bad_val_col = fixed_col(&p1_v[..32], SqlType::LONG);
    bad_val_col.errors = err_rec.as_ptr() as u64;
    bad_val_col.error_count = 1;
    let bad_cols = [fixed_col(&p1_k[..32], SqlType::LONG), bad_val_col];
    let bad_input = GroupInput {
        columns: &bad_cols,
        rows: 32,
        tokens: Tokens::From(0),
        lasting: &[],
    };
    let prog = unsafe { d_shift.push(&g_shift, &bad_input) }.unwrap();
    assert_eq!(prog, Progress::Failed);
    assert_eq!(d_shift.failure().unwrap().position, 42);

    drop((d_unique, g_unique, d_shift, g_shift, spec, alloc));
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
                let _ = HeavyHitterTable::try_new(&spec, 4, &alloc);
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
fn g2_evicting_dirty_slot_same_batch_eviction_and_growing_agg_safety() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1) Force same-batch dirty-slot evictions inside `EvictingTable`:
    //    `EvictingTable` has up to 65,536 slots (with 4-way sets); feeding 4,096-row batches
    //    across >100,000 distinct keys + repeating keys forces >10 keys to hit the same 4-way set
    //    inside a single batch while dirty (multi-agg + FILTER)!
    let calls = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
        agg(
            Function::Avg,
            &[(1, SqlType::LONG)],
            SqlType::DOUBLE,
            Some(2),
        ),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc).unwrap(),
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
    let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
    let mut oracle: HashMap<i32, (i64, i64, i64, i64)> = HashMap::new();
    let total = 180_000usize;
    let mut ks = Vec::with_capacity(total);
    let mut vs = Vec::with_capacity(total);
    let mut cs = Vec::with_capacity(total);
    for i in 0..total {
        // 40% hot over 64 keys, 60% cold distinct keys -> forces heavy same-batch evictions while
        // maintaining ~40% hit rate so driver stays in Pass::Evict across all batches!
        let k = if i % 5 < 2 {
            (i % 64) as i32
        } else {
            100_000 + (i as i32)
        };
        let v = ((i % 200) as i64) - 100;
        let c = (i % 3 != 0) as u8;
        ks.push(k);
        vs.push(v);
        cs.push(c);
        let e = oracle.entry(k).or_insert((0, 0, 0, 0));
        e.0 += 1;
        e.1 += v;
        if c != 0 {
            e.2 += v;
            e.3 += 1;
        }
    }
    for off in (0..total).step_by(4_096) {
        let end = (off + 4_096).min(total);
        let cols = [
            fixed_col(&ks[off..end], SqlType::INT),
            fixed_col(&vs[off..end], SqlType::LONG),
            fixed_col(&cs[off..end], SqlType::BOOLEAN),
        ];
        let input = GroupInput {
            columns: &cols,
            rows: end - off,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { driver.push(&g, &input) }.unwrap();
    }
    assert!(driver.is_evicting());
    let (_, hits, _, bypasses) = driver.evicting_stats().unwrap();
    assert!(hits > 40_000, "expected high hot-key hit count, got {hits}");
    assert!(
        bypasses > 20_000,
        "expected heavy cold-miss bypasses, got {bypasses}"
    );
    g.finish(&mut driver).unwrap();
    run_rounds(&g, &spec, &alloc, 4);
    assert_eq!(g.count().unwrap(), oracle.len());
    let rows = read_all_rows(&g, &spec, &alloc);
    assert_eq!(rows.len(), oracle.len());
    for r in &rows {
        let k = i32::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
        let cnt = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
        let sum = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
        let avg = f64::from_le_bytes(r[3].as_ref().unwrap()[..].try_into().unwrap());
        let &(ec, es, ef_sum, ef_cnt) = oracle.get(&k).expect("missing key");
        assert_eq!(cnt, ec);
        assert_eq!(sum, es);
        if ef_cnt == 0 {
            assert!(avg.is_nan());
        } else {
            assert!((avg - (ef_sum as f64 / ef_cnt as f64)).abs() < 1e-9);
        }
    }

    // 2) Growing aggregates (`mode`, `count_distinct`, `string_agg`) stay safely off G-1 / G-2.
    let mode_params = [f64::to_bits(0.5) as i64];
    let growing_calls = [
        AggregateCall {
            function: Function::Mode,
            args: &[(1, SqlType::LONG)],
            result: SqlType::LONG,
            params: &mode_params,
            condition: None,
            position: 0,
        },
        agg(
            Function::CountDistinct,
            &[(1, SqlType::LONG)],
            SqlType::LONG,
            None,
        ),
    ];
    let gspec = shared_spec(
        GroupSpec::new(&[(0, SqlType::INT)], &growing_calls, &alloc).unwrap(),
        &alloc,
    );
    assert!(HeavyHitterTable::try_new(&gspec, 4, &alloc)
        .unwrap()
        .is_none());
    let mut gg = Grouping::new(Arc::clone(&gspec), 2, 0, 0, &alloc).unwrap();
    gg.partitioning = Partitioning { prior_bits: 0, bits: 2 };
    gg.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 64,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let gk: Vec<i32> = (0..1_000).map(|i| i % 200).collect();
    let gv: Vec<i64> = (0..1_000).map(|i| (i / 200) as i64).collect();
    for d in 0..2 {
        let lo = d * 500;
        let hi = lo + 500;
        let cols = [
            fixed_col(&gk[lo..hi], SqlType::INT),
            fixed_col(&gv[lo..hi], SqlType::LONG),
        ];
        let mut gd = GroupDriver::new(Arc::clone(&gspec), &alloc).unwrap();
        let input = GroupInput {
            columns: &cols,
            rows: hi - lo,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { gd.push(&gg, &input) }.unwrap();
        assert!(!gd.is_evicting());
        gg.finish(&mut gd).unwrap();
    }
    run_rounds(&gg, &gspec, &alloc, 2);
    assert_eq!(gg.count().unwrap(), 200);

    drop((driver, g, spec, gg, gspec, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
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
fn m6_2_evict_with_unequal_timestamp_nano_keys_compact_and_finish() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let mut rng = StdRng::seed_from_u64(0x66_0002);

    // Key is `(TIMESTAMP [micros], VARCHAR)` + `COUNT(*)`, `SUM(LONG)`.
    let calls = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Sum, &[(2, SqlType::LONG)], SqlType::LONG, None),
    ];
    let spec = shared_spec(
        GroupSpec::new(
            &[(0, SqlType::TIMESTAMP_MICRO), (1, SqlType::VARCHAR)],
            &calls,
            &alloc,
        )
        .unwrap(),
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
        compacted_rows: 2_048,
    };

    // Phase 1: Push skewed microsecond batches to enter `Pass::Evict`.
    let mut p1_rows: Vec<Row> = Vec::with_capacity(6_000);
    type OracleKey = (i64, Option<Vec<u8>>);
    let mut oracle: HashMap<OracleKey, (i64, i64)> = HashMap::new();
    for i in 0..6_000usize {
        let (ts, text) = if i % 5 < 3 {
            let h = (i % 50) as i64;
            (
                h * 10,
                Some(format!("hot_external_ts_key_{h:04}_payload").into_bytes()),
            )
        } else {
            let c = 10_000 + i as i64;
            (
                c,
                Some(format!("cold_external_ts_key_{c:08}_payload").into_bytes()),
            )
        };
        let v = (i % 17) as i64 + 1;
        p1_rows.push(vec![long(ts), text.clone(), long(v)]);
        let e = oracle.entry((ts, text)).or_insert((0, 0));
        e.0 += 1;
        e.1 += v;
    }
    let rel1 = Relation::new(
        vec![SqlType::TIMESTAMP_MICRO, SqlType::VARCHAR, SqlType::LONG],
        p1_rows,
        1,
        &mut rng,
    );
    let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
    for chunk in rel1.rows.chunks(512) {
        let batch = rel1.batch(chunk, &mut rng);
        let input = GroupInput {
            columns: &batch.descs,
            rows: chunk.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { driver.push(&g, &input) }.unwrap();
    }
    assert!(
        driver.is_evicting(),
        "Phase 1 must enter Pass::Evict before unequal TIMESTAMP_NANO batch"
    );

    // Phase 2: Push a TIMESTAMP_NANO batch containing sub-microsecond timestamps (`ts_ns % 1000 != 0`),
    // triggering `keys.unequal().is_some()` while `Pass::Evict` is active (HIGH-1)!
    let mut p2_rows: Vec<Row> = Vec::with_capacity(1_024);
    for i in 0..1_024usize {
        // Sub-microsecond nanoseconds trigger `ToMicros` (`is_unequal = true`), which converts
        // inexact timestamps to `i64::MIN` (`NULL`) and exact multiples of 1,000 ns to `us`.
        let us = (i % 40) as i64 * 10;
        let is_exact = i % 2 != 0;
        let ns = us * 1_000 + if is_exact { 0 } else { 123 };
        let text = Some(format!("unequal_external_nano_key_{:04}_payload", i % 40).into_bytes());
        let v = 5i64;
        p2_rows.push(vec![long(ns), text.clone(), long(v)]);
        let expected_us = if is_exact { us } else { i64::MIN };
        let e = oracle.entry((expected_us, text)).or_insert((0, 0));
        e.0 += 1;
        e.1 += v;
    }
    let rel2 = Relation::new(
        vec![SqlType::TIMESTAMP_NANO, SqlType::VARCHAR, SqlType::LONG],
        p2_rows,
        1,
        &mut rng,
    );
    let batch2 = rel2.batch(&rel2.rows, &mut rng);
    let input2 = GroupInput {
        columns: &batch2.descs,
        rows: rel2.rows.len(),
        tokens: Tokens::From(0),
        lasting: &[],
    };
    // Must flush `evicting` and route via `apart.add` WITHOUT re-allocating `groups`!
    unsafe { driver.push(&g, &input2) }.unwrap();
    // Phase 3: Push more normal skewed rows so `compact_step` (`table.clear_texts()`) runs and
    // verifies zero dangling pointers, then `finish()`.
    for chunk in rel1.rows.chunks(512).take(6) {
        for r in chunk {
            let ts = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
            let v = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
            let e = oracle.entry((ts, r[1].clone())).or_insert((0, 0));
            e.0 += 1;
            e.1 += v;
        }
        let batch = rel1.batch(chunk, &mut rng);
        let input = GroupInput {
            columns: &batch.descs,
            rows: chunk.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { driver.push(&g, &input) }.unwrap();
    }
    g.finish(&mut driver).unwrap();
    run_rounds(&g, &spec, &alloc, 4);
    assert_eq!(g.count().unwrap(), oracle.len());
    let got = read_all_rows(&g, &spec, &alloc);
    assert_eq!(got.len(), oracle.len());
    for r in &got {
        let ts = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
        let txt = r[1].clone();
        let cnt = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
        let sum = i64::from_le_bytes(r[3].as_ref().unwrap()[..].try_into().unwrap());
        assert_eq!(oracle.get(&(ts, txt)), Some(&(cnt, sum)));
    }

    drop((driver, g, spec, rel1, rel2, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m6_3_evict_text_arena_bounding_oom_types_and_same_batch_cycle() {
    // (a) Sustained non-lasting >12B VARCHAR churn under tight `query_limit`:
    //     `has_evict_text_pressure` MUST compact/exit so arena never grows unbounded (HIGH-2)!
    {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(32 << 20);
        let alloc = tas.allocator();
        let mut rng = StdRng::seed_from_u64(0x66_0003);
        let calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, &alloc).unwrap(),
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
            compacted_rows: 1 << 20, // Deliberately high so ONLY text-arena pressure fires compact!
        };
        let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut oracle: HashMap<Option<Vec<u8>>, i64> = HashMap::new();
        // 16,000 rows of 256-byte strings (50% hot over 40 keys, 50% cold unique -> ~2 MiB texts
        // exceeding `(32 MiB / 8 / 4) = 1 MiB` text cap!).
        let pad = "x".repeat(220);
        let mut rows_vec: Vec<Row> = Vec::with_capacity(16_000);
        for i in 0..16_000usize {
            let s = if i % 2 == 0 {
                format!("hot_{:03}_{pad}", i % 40).into_bytes()
            } else {
                format!("cold_{:06}_{pad}", i).into_bytes()
            };
            rows_vec.push(vec![Some(s.clone())]);
            *oracle.entry(Some(s)).or_insert(0) += 1;
        }
        let rel = Relation::new(vec![SqlType::VARCHAR], rows_vec, 1, &mut rng);
        for chunk in rel.rows.chunks(512) {
            let batch = rel.batch(chunk, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: chunk.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { driver.push(&g, &input) }.unwrap();
        }
        // Memory stays bounded well below the 32 MiB tracker limit.
        assert!(tas.rss_mem_used() < 16 << 20);
        g.finish(&mut driver).unwrap();
        run_rounds(&g, &spec, &alloc, 4);
        assert_eq!(g.count().unwrap(), oracle.len());
        let got = read_all_rows(&g, &spec, &alloc);
        for r in &got {
            let cnt = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(oracle.get(&r[0]), Some(&cnt));
        }
        drop((driver, g, spec, rel, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // (b) OOM inside `EvictingTable::push_batch` (`store_one` right after `evict_slot`, MEDIUM-1):
    //     sweep tight memory limits with long non-lasting VARCHAR keys so `texts` allocation fails
    //     mid-miss-install, proving zero leaks and clean error return.
    {
        let mut rng = StdRng::seed_from_u64(0x66_003B);
        let pad = "z".repeat(400);
        let mut rows_vec: Vec<Row> = Vec::with_capacity(4_000);
        for i in 0..4_000usize {
            let s = if i % 5 < 3 {
                format!("h_{:02}_{pad}", i % 32).into_bytes()
            } else {
                format!("c_{:05}_{pad}", i).into_bytes()
            };
            rows_vec.push(vec![Some(s)]);
        }
        let rel = Relation::new(vec![SqlType::VARCHAR], rows_vec, 1, &mut rng);
        for &lim in &[512 << 10, 768 << 10, 1 << 20, 1536 << 10] {
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(lim);
            let alloc = tas.allocator();
            if let Ok(sr) = GroupSpec::new(
                &[(0, SqlType::VARCHAR)],
                &[agg(Function::CountStar, &[], SqlType::LONG, None)],
                &alloc,
            ) {
                if let Ok(spec) = Arc::try_new_in(sr, alloc.clone()) {
                    if let Ok(mut g) = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc) {
                        g.partitioning = Partitioning { prior_bits: 0, bits: 4 };
                        g.limits = Limits {
                            run_groups: 32,
                            watched_groups: 64,
                            max_groups: 64,
                            watched_rows: 128,
                            skipped_rows: 1 << 20,
                            compacted_rows: 1 << 20,
                        };
                        if let Ok(mut driver) = GroupDriver::new(Arc::clone(&spec), &alloc) {
                            for chunk in rel.rows.chunks(256) {
                                let batch = rel.batch(chunk, &mut rng);
                                let input = GroupInput {
                                    columns: &batch.descs,
                                    rows: chunk.len(),
                                    tokens: Tokens::From(0),
                                    lasting: &[],
                                };
                                if unsafe { driver.push(&g, &input) }.is_err() {
                                    break;
                                }
                            }
                            let _ = g.finish(&mut driver);
                        }
                    }
                }
            }
            drop(alloc);
            assert_eq!(tas.rss_mem_used(), 0, "OOM leak under limit={lim}");
        }
    }

    // (c) `EvictingTable` across `Pair`, `Word64` (`DOUBLE` with `-0.0`, `+0.0`, `NaN`, `+/-Inf`),
    //     `SYMBOL`, `UUID`, `DECIMAL32`, `DECIMAL128`, AND same-batch `hit -> update -> evict ->
    //     re-insert -> update`!
    {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let calls = [
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
        ];

        // DOUBLE key with `-0.0`, `+0.0`, canonical `NaN`, non-canonical `NaN`, `+Inf`, `-Inf`.
        // `KeyReader` canonicalizes `-0.0` to `+0.0` and all `NaN` bit patterns to canonical
        // quiet `NaN`; verify exact parity against both canonical oracle AND a non-evicting
        // reference `Grouping`.
        let spec_f64 = shared_spec(
            GroupSpec::new(&[(0, SqlType::DOUBLE)], &calls, &alloc).unwrap(),
            &alloc,
        );
        let mut g_f64 = Grouping::new(Arc::clone(&spec_f64), 4, 0, 0, &alloc).unwrap();
        g_f64.partitioning = Partitioning { prior_bits: 0, bits: 4 };
        g_f64.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 128,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut d_f64 = GroupDriver::new(Arc::clone(&spec_f64), &alloc).unwrap();
        let mut g_ref = Grouping::new(Arc::clone(&spec_f64), 1, 0, 0, &alloc).unwrap();
        g_ref.limits = Limits {
            run_groups: 1 << 20,
            watched_groups: 1 << 20,
            max_groups: 1 << 20,
            watched_rows: 1 << 20,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut d_ref = GroupDriver::new(Arc::clone(&spec_f64), &alloc).unwrap();
        let n = 10_000usize;
        let mut ks = Vec::with_capacity(n);
        let mut vs = Vec::with_capacity(n);
        let mut oracle_f64: HashMap<u64, (i64, i64)> = HashMap::new();
        for i in 0..n {
            let f = match i % 10 {
                0 => -0.0f64,
                1 => 0.0f64,
                2 => f64::NAN,
                3 => f64::from_bits(0x7FF8_0000_0000_1234), // non-canonical NaN
                4 => f64::INFINITY,
                5 => f64::NEG_INFINITY,
                _ => (i as f64) * 1.5,
            };
            let bits = if f.is_nan() {
                f64::NAN.to_bits()
            } else {
                (f + 0.0).to_bits()
            };
            let v = (i % 13) as i64 - 6;
            ks.push(f);
            vs.push(v);
            let e = oracle_f64.entry(bits).or_insert((0, 0));
            e.0 += 1;
            e.1 += v;
        }
        for off in (0..n).step_by(512) {
            let end = (off + 512).min(n);
            let cols = [
                fixed_col(&ks[off..end], SqlType::DOUBLE),
                fixed_col(&vs[off..end], SqlType::LONG),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d_f64.push(&g_f64, &input) }.unwrap();
            unsafe { d_ref.push(&g_ref, &input) }.unwrap();
        }
        assert!(d_f64.is_evicting());
        g_f64.finish(&mut d_f64).unwrap();
        g_ref.finish(&mut d_ref).unwrap();
        run_rounds(&g_f64, &spec_f64, &alloc, 4);
        run_rounds(&g_ref, &spec_f64, &alloc, 1);
        assert_eq!(g_f64.count().unwrap(), oracle_f64.len());
        assert_eq!(g_f64.count().unwrap(), g_ref.count().unwrap());
        let rows = read_all_rows(&g_f64, &spec_f64, &alloc);
        for r in &rows {
            let bits = u64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
            let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            let s = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(oracle_f64.get(&bits), Some(&(c, s)));
        }
        drop((d_ref, g_ref));

        // Pair `(LONG, INT)`, `SYMBOL`, `UUID`, `DECIMAL32`, `DECIMAL128` through `Pass::Evict`.
        let mut rng = StdRng::seed_from_u64(0x66_003C);
        for key_tys in [
            vec![SqlType::LONG, SqlType::INT],
            vec![SqlType::SYMBOL],
            vec![SqlType::UUID],
            vec![SqlType::decimal(9, 2)],
            vec![SqlType::decimal(38, 6)],
        ] {
            let val_col = key_tys.len() as u32;
            let key_cols: Vec<(u32, SqlType)> = key_tys
                .iter()
                .enumerate()
                .map(|(i, &ty)| (i as u32, ty))
                .collect();
            let val_args = [(val_col, SqlType::LONG)];
            let c = [
                agg(Function::CountStar, &[], SqlType::LONG, None),
                agg(Function::Sum, &val_args, SqlType::LONG, None),
            ];
            let sp = shared_spec(GroupSpec::new(&key_cols, &c, &alloc).unwrap(), &alloc);
            let mut gr = Grouping::new(Arc::clone(&sp), 4, 0, 0, &alloc).unwrap();
            gr.partitioning = Partitioning { prior_bits: 0, bits: 4 };
            gr.limits = Limits {
                run_groups: 32,
                watched_groups: 64,
                max_groups: 128,
                watched_rows: 128,
                skipped_rows: 1 << 20,
                compacted_rows: 1 << 20,
            };
            let mut all_tys = key_tys.clone();
            all_tys.push(SqlType::LONG);
            let mut rows_in: Vec<Row> = Vec::with_capacity(6_000);
            let mut or: HashMap<Vec<Option<Vec<u8>>>, (i64, i64)> = HashMap::new();
            for i in 0..6_000usize {
                let id = if i % 5 < 3 {
                    (i % 40) as i64
                } else {
                    10_000 + i as i64
                };
                let mut row: Row = Vec::with_capacity(all_tys.len());
                for &ty in &key_tys {
                    let cell = if ty == SqlType::SYMBOL {
                        let text: Vec<u8> = format!("sym_{id:05}")
                            .encode_utf16()
                            .flat_map(u16::to_le_bytes)
                            .collect();
                        Some(text)
                    } else {
                        match ty.vector_width().unwrap() {
                            4 => Some((id as i32).to_le_bytes().to_vec()),
                            8 => Some(id.to_le_bytes().to_vec()),
                            16 => Some((id as i128).to_le_bytes().to_vec()),
                            _ => unreachable!(),
                        }
                    };
                    row.push(cell);
                }
                let v = (i % 11) as i64 - 5;
                let key_part = row.clone();
                row.push(long(v));
                rows_in.push(row);
                let e = or.entry(key_part).or_insert((0, 0));
                e.0 += 1;
                e.1 += v;
            }
            let rel = Relation::new(all_tys, rows_in, 1, &mut rng);
            let mut dr = GroupDriver::new(Arc::clone(&sp), &alloc).unwrap();
            for chunk in rel.rows.chunks(512) {
                let b = rel.batch(chunk, &mut rng);
                let input = GroupInput {
                    columns: &b.descs,
                    rows: chunk.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { dr.push(&gr, &input) }.unwrap();
            }
            assert!(dr.is_evicting(), "expected Pass::Evict for {key_tys:?}");
            gr.finish(&mut dr).unwrap();
            run_rounds(&gr, &sp, &alloc, 4);
            assert_eq!(
                gr.count().unwrap(),
                or.len(),
                "count mismatch for {key_tys:?}"
            );
            let mut sym_addrs = rel.symbols();
            sym_addrs.truncate(key_tys.len());
            sym_addrs.extend([0, 0]);
            let mut outputs = Outputs::with_symbols(sym_addrs, &alloc);
            let mut rd = GroupReader::new(Arc::clone(&sp), None, &alloc).unwrap();
            let mut out = Vec::new();
            for p in 0..gr.parts().unwrap() {
                rd.begin(p);
                loop {
                    let prog = unsafe { rd.next(&gr, outputs.batch()) }.unwrap();
                    out.extend(outputs.take());
                    if prog == Progress::NeedsInput {
                        break;
                    }
                }
            }
            outputs.end();
            assert_eq!(out.len(), or.len(), "row count mismatch for {key_tys:?}");
            for r in &out {
                let k = r[..key_tys.len()].to_vec();
                let cnt =
                    i64::from_le_bytes(r[key_tys.len()].as_ref().unwrap()[..].try_into().unwrap());
                let sum = i64::from_le_bytes(
                    r[key_tys.len() + 1].as_ref().unwrap()[..]
                        .try_into()
                        .unwrap(),
                );
                assert_eq!(
                    or.get(&k),
                    Some(&(cnt, sum)),
                    "value mismatch for {key_tys:?}"
                );
            }
        }

        // Explicit same-batch `hit -> update -> evict -> re-insert -> update` under tiny `query_limit`
        // (`MIN_SETS = 256` sets = 1,024 slots so a single 4,096-row batch collides >16x per set!).
        let tas_sm = TestAllocatorState::new().with_memory_tracker();
        tas_sm.set_tracker_limit(3 << 20); // Forces `EvictingTable` to `MIN_SETS = 256` (1,024 slots)!
        let alloc_sm = tas_sm.allocator();
        let sp_sm = shared_spec(
            GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc_sm).unwrap(),
            &alloc_sm,
        );
        let mut g_sm = Grouping::new(Arc::clone(&sp_sm), 4, 0, 0, &alloc_sm).unwrap();
        g_sm.partitioning = Partitioning { prior_bits: 0, bits: 4 };
        g_sm.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 64,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut d_sm = GroupDriver::new(Arc::clone(&sp_sm), &alloc_sm).unwrap();
        let mut or_sm: HashMap<i32, (i64, i64)> = HashMap::new();
        // Warmup to enter `Pass::Evict`.
        let mut w_k = Vec::with_capacity(2_048);
        let mut w_v = Vec::with_capacity(2_048);
        for i in 0..2_048i32 {
            let k = if i % 2 == 0 { i % 30 } else { 50_000 + i };
            w_k.push(k);
            w_v.push(1i64);
            let e = or_sm.entry(k).or_insert((0, 0));
            e.0 += 1;
            e.1 += 1;
        }
        for off in (0..2_048).step_by(256) {
            let cols = [
                fixed_col(&w_k[off..off + 256], SqlType::INT),
                fixed_col(&w_v[off..off + 256], SqlType::LONG),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: 256,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d_sm.push(&g_sm, &input) }.unwrap();
        }
        assert!(d_sm.is_evicting());
        assert_eq!(d_sm.evicting_stats().unwrap().0, 1_024);
        // Single 4,096-row batch: hit key 0..30 -> flood 3,500 distinct keys (evicting 0..30) ->
        // re-insert 0..30 -> update 0..30 again, ALL inside one `push` call!
        let mut b_k = Vec::with_capacity(4_096);
        let mut b_v = Vec::with_capacity(4_096);
        for i in 0..256i32 {
            b_k.push(i % 30);
            b_v.push(10);
        }
        for i in 0..3_584i32 {
            b_k.push(200_000 + i);
            b_v.push(3);
        }
        for i in 0..256i32 {
            b_k.push(i % 30);
            b_v.push(20);
        }
        for (&k, &v) in b_k.iter().zip(b_v.iter()) {
            let e = or_sm.entry(k).or_insert((0, 0));
            e.0 += 1;
            e.1 += v;
        }
        let b_cols = [
            fixed_col(&b_k, SqlType::INT),
            fixed_col(&b_v, SqlType::LONG),
        ];
        let b_input = GroupInput {
            columns: &b_cols,
            rows: b_k.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { d_sm.push(&g_sm, &b_input) }.unwrap();
        g_sm.finish(&mut d_sm).unwrap();
        run_rounds(&g_sm, &sp_sm, &alloc_sm, 4);
        assert_eq!(g_sm.count().unwrap(), or_sm.len());
        let out_sm = read_all_rows(&g_sm, &sp_sm, &alloc_sm);
        for r in &out_sm {
            let k = i32::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
            let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            let s = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(or_sm.get(&k), Some(&(c, s)));
        }

        drop((d_f64, g_f64, spec_f64, d_sm, g_sm, sp_sm, alloc, alloc_sm));
        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(tas_sm.rss_mem_used(), 0);
    }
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
    assert!(driver.is_evicting());
    let cap1 = driver.evicting_stats().unwrap().0;
    g.finish(&mut driver).unwrap();
    run_rounds(&g, &spec, &alloc, 4);
    assert_eq!(g.count().unwrap(), oracle1.len());
    for p in 0..g.parts().unwrap() {
        reader.begin(p);
        while unsafe { reader.next(&g, &mut batch) }.unwrap() == Progress::HasOutput {}
    }

    // Execution 2: tighten `query_limit` to 4 MiB, change `drivers = 16`, `expected_rows = 1_000`!
    // `GroupDriver::renew` MUST drop the over-budget `EvictingTable` (`matches_budget == false`),
    // `Grouping::renew` drops base bits to `5` under tight `<= 32 MiB` `query_limit`, and
    // `GroupReader::renew` MUST reset `inplace_cursor`!
    tas.set_tracker_limit(4 << 20);
    let mut excess = Excess::new(0);
    g.renew(16, &mut excess);
    driver.renew(&mut g, &mut excess);
    reader.renew(&mut excess);
    assert_eq!(g.effective_partitioning().bits, 5);
    assert!(
        driver.evicting_stats().is_none(),
        "over-budget EvictingTable must be released on renew when drivers/query_limit changes"
    );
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
    if let Some((cap2, _, _, _)) = driver.evicting_stats() {
        assert!(
            cap2 < cap1,
            "tightened budget must allocate a smaller EvictingTable (cap2={cap2} vs cap1={cap1})"
        );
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
fn r2_direct_key_cols_and_evict_binary_keys_all_lengths() {
    use crate::kernel::expr::arena::Arena;

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let mut rng = StdRng::seed_from_u64(0xB1_0001);

    // Part 1: Direct unit test of `DirectKeyCols::compare_one` on distinct `1..=4`-byte `BINARY`
    // payloads of equal length (plus empty `b""` and NULL). Because `BINARY` `View::head` stores
    // only `NULL_FLAG` and length (no 4-byte inline prefix), `compare_one` MUST compare bytes
    // whenever `size > 0`, even when hashes collide.
    {
        let parts = [KeyPart { ty: SqlType::BINARY, is_null_equal: true }];
        let shape = KeyShape::new(&parts, &alloc).unwrap();
        let layout = shape.layout(&alloc).unwrap();
        let samples: Vec<Row> = vec![
            vec![None],                               // 0: NULL
            vec![Some(vec![])],                       // 1: empty (0B)
            vec![Some(b"a".to_vec())],                // 2: 1B "a"
            vec![Some(b"z".to_vec())],                // 3: 1B "z"
            vec![Some(b"ab".to_vec())],               // 4: 2B "ab"
            vec![Some(b"xy".to_vec())],               // 5: 2B "xy"
            vec![Some(b"abc".to_vec())],              // 6: 3B "abc"
            vec![Some(b"xyz".to_vec())],              // 7: 3B "xyz"
            vec![Some(b"abcd".to_vec())],             // 8: 4B "abcd"
            vec![Some(b"wxyz".to_vec())],             // 9: 4B "wxyz"
            vec![Some(b"12345".to_vec())],            // 10: 5B "12345"
            vec![Some(b"12346".to_vec())],            // 11: 5B "12346"
            vec![Some(b"0123456789abcdef".to_vec())], // 12: 16B
            vec![Some(b"0123456789abcdeg".to_vec())], // 13: 16B (last byte differs)
        ];
        let rel = Relation::new(vec![SqlType::BINARY], samples.clone(), 1, &mut rng);
        let batch = rel.batch(&rel.rows, &mut rng);
        let mut reader = KeyReader::new(&shape, &alloc).unwrap();
        let tier = Tier::detect();
        // SAFETY: `batch` holds `samples.len()` valid BINARY rows.
        unsafe {
            assert!(reader
                .read_columns(&shape, &batch.descs, &[0], samples.len(), tier)
                .unwrap()
                .is_none());
        }
        reader
            .fill_words(samples.len(), SymbolKeys::Own, tier)
            .unwrap();
        let dc = reader
            .prepare_direct_cols(&layout, samples.len())
            .unwrap()
            .expect("BINARY key must prepare DirectKeyCols");
        let mut arena = Arena::new(alloc.clone());
        let mut stored_row = vec![0u8; layout.stride()];
        let stored_addr = stored_row.as_mut_ptr() as u64;
        for i in 0..samples.len() {
            // Store row `i` with a forced constant hash to prove equality never relies on hash.
            // SAFETY: `stored_addr` has `layout.stride()` writable bytes.
            unsafe { dc.store_one(i, 0xDEAD_BEEF, stored_addr, Some(&mut arena)) }.unwrap();
            // SAFETY: `stored_addr` holds an initialized BINARY key row.
            unsafe { dc.prefetch_stored_texts(stored_addr) };
            for j in 0..samples.len() {
                // SAFETY: `j < samples.len()` and `stored_addr` holds row `i`.
                let is_eq = unsafe { dc.compare_one(j, stored_addr) };
                assert_eq!(
                    is_eq,
                    i == j,
                    "BINARY compare_one mismatch for row i={i} ({:?}) vs j={j} ({:?})",
                    samples[i][0],
                    samples[j][0]
                );
            }
        }
        drop((arena, reader, batch, rel, shape, layout));
    }

    // Part 2: End-to-end `Pass::Evict` parity with `SqlType::BINARY` keys covering NULL, empty
    // `b""`, `1..=4B`, `5..=12B`, and `> 12B` non-lasting payloads.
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
        assert!(driver.is_evicting(), "BINARY stream must enter Pass::Evict");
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
fn t3_heavy_hitter_cross_cpu_l1_l2_sizing_and_budget() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. Cross-CPU L1d (`tags <= 16 KiB`) & L2 (`total <= clamp(l2 / 4, 64 KiB, 256 KiB)`) sizing.
    for &l2 in &[256usize << 10, 512 << 10, 1 << 20, 2 << 20, 16 << 20] {
        let expected_budget = (l2 / 4).clamp(64 << 10, 256 << 10);
        for &row_size in &[8usize, 16, 24, 32, 40, 48, 64, 128, 256] {
            let sets = HeavyHitterTable::target_sets_for_l2(row_size, 16, None, l2);
            let tags_bytes = sets * 4 * size_of::<u16>();
            let total_bytes = sets * (4 * row_size + 8);
            assert!(
                tags_bytes <= 16 << 10,
                "tags must fit 16 KiB L1d (l2={l2}, row_size={row_size}, tags={tags_bytes})"
            );
            assert!(
                total_bytes <= expected_budget,
                "total must fit L2/4 budget (l2={l2}, row_size={row_size}, total={total_bytes}, budget={expected_budget})"
            );
            assert!(sets == 0 || (sets.is_power_of_two() && (256..=2_048).contains(&sets)));
        }
    }
    // Exact Zen-5 (1 MiB L2 -> 256 KiB budget) set counts.
    assert_eq!(
        HeavyHitterTable::target_sets_for_l2(8, 16, None, 1 << 20),
        2_048
    );
    assert_eq!(
        HeavyHitterTable::target_sets_for_l2(16, 16, None, 1 << 20),
        2_048
    );
    assert_eq!(
        HeavyHitterTable::target_sets_for_l2(24, 16, None, 1 << 20),
        2_048
    );
    assert_eq!(
        HeavyHitterTable::target_sets_for_l2(32, 16, None, 1 << 20),
        1_024
    );
    assert_eq!(
        HeavyHitterTable::target_sets_for_l2(40, 16, None, 1 << 20),
        1_024
    );
    assert_eq!(
        HeavyHitterTable::target_sets_for_l2(48, 16, None, 1 << 20),
        1_024
    );
    assert_eq!(
        HeavyHitterTable::target_sets_for_l2(64, 16, None, 1 << 20),
        512
    );
    assert_eq!(
        HeavyHitterTable::target_sets_for_l2(128, 16, None, 1 << 20),
        256
    );
    assert_eq!(
        HeavyHitterTable::target_sets_for_l2(256, 16, None, 1 << 20),
        0
    );
    assert_eq!(
        HeavyHitterTable::target_sets_for_l2(0, 16, None, 1 << 20),
        0
    );

    // Runtime L2 query matches helper and scales cleanly under tight `query_limit`.
    let runtime_l2 = l2_cache_bytes();
    for &row_size in &[8usize, 16, 32, 40, 48, 64, 128, 256] {
        assert_eq!(
            HeavyHitterTable::target_sets(row_size, 8, None),
            HeavyHitterTable::target_sets_for_l2(row_size, 8, None, runtime_l2)
        );
    }
    let tight = HeavyHitterTable::target_sets(32, 4, Some(3 << 20));
    assert_eq!(tight, 256);
    assert_eq!(HeavyHitterTable::target_sets(40, 16, Some(4 << 20)), 0);

    // 2. Principled physical cost-model `min_hit_pct` matrix across all physical shapes.
    let count_star = [agg(Function::CountStar, &[], SqlType::LONG, None)];
    let sum_long = [agg(
        Function::Sum,
        &[(2, SqlType::LONG)],
        SqlType::LONG,
        None,
    )];
    let avg_filter = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(
            Function::Avg,
            &[(1, SqlType::LONG)],
            SqlType::DOUBLE,
            Some(2),
        ),
    ];
    let spec_q04 = GroupSpec::new(&[(0, SqlType::LONG)], &[], &alloc).unwrap();
    assert_eq!(min_hit_pct(&spec_q04), 50);
    let spec_q15 = GroupSpec::new(&[(0, SqlType::LONG)], &count_star, &alloc).unwrap();
    assert_eq!(min_hit_pct(&spec_q15), 50);
    let spec_q35 = GroupSpec::new(
        &[(0, SqlType::LONG), (1, SqlType::INT)],
        &count_star,
        &alloc,
    )
    .unwrap();
    assert_eq!(min_hit_pct(&spec_q35), 45);
    let spec_pair32 =
        GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::LONG)], &sum_long, &alloc).unwrap();
    assert_eq!(min_hit_pct(&spec_pair32), 38);
    let spec_avg_f = GroupSpec::new(&[(0, SqlType::INT)], &avg_filter, &alloc).unwrap();
    assert_eq!(min_hit_pct(&spec_avg_f), 35);
    let spec_q33 = GroupSpec::new(&[(0, SqlType::VARCHAR)], &count_star, &alloc).unwrap();
    assert_eq!(min_hit_pct(&spec_q33), 32);
    let spec_q16 = GroupSpec::new(
        &[(0, SqlType::LONG), (1, SqlType::VARCHAR)],
        &count_star,
        &alloc,
    )
    .unwrap();
    assert_eq!(min_hit_pct(&spec_q16), 32);
    let spec_q34 = GroupSpec::new(
        &[(0, SqlType::INT), (1, SqlType::VARCHAR)],
        &count_star,
        &alloc,
    )
    .unwrap();
    assert_eq!(min_hit_pct(&spec_q34), 32);
    let spec_q18 = GroupSpec::new(
        &[(0, SqlType::LONG), (1, SqlType::INT), (2, SqlType::VARCHAR)],
        &count_star,
        &alloc,
    )
    .unwrap();
    assert_eq!(min_hit_pct(&spec_q18), 30);

    drop((
        spec_q04,
        spec_q15,
        spec_q35,
        spec_pair32,
        spec_avg_f,
        spec_q33,
        spec_q16,
        spec_q34,
        spec_q18,
        alloc,
    ));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t3_heavy_hitter_cold_miss_arg_row_swwc_and_direct_count_topk_all_tiers() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];

    let shapes: &[(&str, Vec<SqlType>, usize)] = &[
        ("Word64", vec![SqlType::LONG], 8),
        ("CompactPair", vec![SqlType::LONG, SqlType::INT], 16),
        ("Varchar1", vec![SqlType::VARCHAR], 32),
        ("U64Varchar", vec![SqlType::LONG, SqlType::VARCHAR], 32),
        ("U32Varchar", vec![SqlType::INT, SqlType::VARCHAR], 32),
    ];

    for (name, key_tys, expected_arg_size) in shapes {
        let key_cols: Vec<(u32, SqlType)> = key_tys
            .iter()
            .enumerate()
            .map(|(i, &ty)| (i as u32, ty))
            .collect();
        let spec = shared_spec(GroupSpec::new(&key_cols, &calls, &alloc).unwrap(), &alloc);
        let ar = spec.arg_row.as_ref().expect("expected compact arg_row");
        assert_eq!(ar.row_size, *expected_arg_size, "arg_row size for {name}");

        let mut rng = StdRng::seed_from_u64(0x73_0001 ^ (*expected_arg_size as u64));
        let total_rows = 12_000usize;
        let mut rows_in: Vec<Row> = Vec::with_capacity(total_rows);
        let mut oracle: HashMap<Row, i64> = HashMap::new();
        for i in 0..total_rows {
            // 65% hot across 25 keys (including NULL + empty + >64B strings) + 35% unique cold keys.
            let is_hot = i % 20 < 13;
            let k = if is_hot { i % 25 } else { 100_000 + i };
            let mut row: Row = Vec::with_capacity(key_tys.len());
            for &ty in key_tys {
                let cell = match ty {
                    SqlType::LONG => {
                        if is_hot && k == 0 {
                            Some(i64::MIN.to_le_bytes().to_vec())
                        } else {
                            Some((k as i64).to_le_bytes().to_vec())
                        }
                    }
                    SqlType::INT => {
                        if is_hot && k == 0 {
                            Some(i32::MIN.to_le_bytes().to_vec())
                        } else if is_hot && k == 1 {
                            Some((-1i32).to_le_bytes().to_vec())
                        } else {
                            Some((k as i32).to_le_bytes().to_vec())
                        }
                    }
                    SqlType::VARCHAR => {
                        if is_hot && k == 0 {
                            None
                        } else if is_hot && k == 1 {
                            Some(Vec::new())
                        } else if is_hot && k < 10 {
                            Some(format!("s{k}").into_bytes())
                        } else if is_hot {
                            Some(
                                format!(
                                    "https://example.org/hot/url/segment/{k:04}/{}",
                                    "a".repeat(64)
                                )
                                .into_bytes(),
                            )
                        } else {
                            Some(
                                format!(
                                    "https://example.org/cold/url/segment/{k:07}/{}",
                                    "z".repeat(48)
                                )
                                .into_bytes(),
                            )
                        }
                    }
                    _ => unreachable!(),
                };
                row.push(cell);
            }
            *oracle.entry(row.clone()).or_insert(0) += 1;
            rows_in.push(row);
        }
        let rel = Relation::new(key_tys.clone(), rows_in, 1, &mut rng);

        for &isa in Isa::ALL {
            if !isa.is_supported() {
                continue;
            }
            let tier = Tier::new(isa).unwrap();

            // A) Standard GroupReader at bits = 11 -> verify arg_rows + SWWC active + Frozen!
            let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
            g.set_expected_rows_filtered(80_000_000, false);
            assert_eq!(
                g.effective_partitioning().bits,
                11,
                "{name} must scale to bits=11"
            );
            g.limits = Limits {
                run_groups: 32,
                watched_groups: 64,
                max_groups: 128,
                watched_rows: 128,
                skipped_rows: 1 << 20,
                compacted_rows: 1 << 20,
            };
            let mut driver = GroupDriver::new_with_tier(Arc::clone(&spec), tier, &alloc).unwrap();
            for chunk in rel.rows.chunks(512) {
                let batch = rel.batch(chunk, &mut rng);
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: chunk.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                // SAFETY: `batch` holds `chunk.len()` valid rows.
                unsafe { driver.push(&g, &input) }.unwrap();
            }
            assert!(
                driver.is_evicting(),
                "{name}/{isa:?} must stay in HeavyHitterTable"
            );
            assert_eq!(
                driver.evicting_is_frozen(),
                Some(true),
                "{name}/{isa:?} must reach Frozen phase"
            );
            let (spilled_arg_rows, is_arg_swwc) = driver.spilled_arg_info();
            assert!(
                spilled_arg_rows > 1_000,
                "{name}/{isa:?} cold misses must route to spilled.arg_rows, got {spilled_arg_rows}"
            );
            assert!(
                is_arg_swwc,
                "{name}/{isa:?} cold misses must keep arg_swwc active at bits=11!"
            );
            g.finish(&mut driver).unwrap();
            run_rounds(&g, &spec, &alloc, 4);
            assert_eq!(
                g.count().unwrap(),
                oracle.len(),
                "{name}/{isa:?} group count"
            );
            let got = read_all_rows(&g, &spec, &alloc);
            assert_eq!(got.len(), oracle.len());
            for row in &got {
                let k = row[..key_tys.len()].to_vec();
                let cnt = i64::from_le_bytes(
                    row[key_tys.len()].as_ref().unwrap()[..].try_into().unwrap(),
                );
                assert_eq!(
                    oracle.get(&k),
                    Some(&cnt),
                    "{name}/{isa:?} mismatch for {k:?}"
                );
            }

            // B) FusedTopN (`ORDER BY COUNT(*) DESC LIMIT 10`, DirectCountTopK singleton skip!).
            let cnt_col = key_tys.len() as u32;
            let mut out_cols: Vec<TypedColumn> = key_tys
                .iter()
                .enumerate()
                .map(|(idx, &ty)| TypedColumn { column: idx as i32, ty: ty.code() })
                .collect();
            out_cols.push(TypedColumn { column: cnt_col as i32, ty: SqlType::LONG.code() });
            let key_desc = [KeyDesc {
                column: cnt_col as i32,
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
                limit: Limit { rows: 10, is_first: true, is_presorted: false },
                skip_first: 0,
                skip_last: 0,
                drivers: 4,
                expected_rows: 0,
            };
            // SAFETY: no dictionaries.
            let mut g_top =
                unsafe { Grouping::new_topn(Arc::clone(&spec), &order_spec, &[], 4, 0, 0, &alloc) }
                    .unwrap();
            g_top.set_expected_rows_filtered(80_000_000, false);
            g_top.limits = g.limits;
            let mut d_top = GroupDriver::new_with_tier(Arc::clone(&spec), tier, &alloc).unwrap();
            for chunk in rel.rows.chunks(512) {
                let batch = rel.batch(chunk, &mut rng);
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: chunk.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { d_top.push(&g_top, &input) }.unwrap();
            }
            assert!(
                d_top.spilled_arg_info().1,
                "{name}/{isa:?} TopN arg_swwc active"
            );
            g_top.finish(&mut d_top).unwrap();
            run_rounds(&g_top, &spec, &alloc, 4);
            assert_eq!(g_top.count().unwrap(), oracle.len());
            assert_eq!(g_top.topn_rows().unwrap(), 10);
            let mut ob = RowBatch::new(&alloc);
            g_top.topn_read(0, 10, &mut ob).unwrap();
            let top_rows = read(ob.columns(), ob.rows());
            assert_eq!(top_rows.len(), 10);
            let mut expected_counts: Vec<i64> = oracle.values().copied().collect();
            expected_counts.sort_unstable_by(|a, b| b.cmp(a));
            for (rank, r) in top_rows.iter().enumerate() {
                let k = r[..key_tys.len()].to_vec();
                let cnt =
                    i64::from_le_bytes(r[key_tys.len()].as_ref().unwrap()[..].try_into().unwrap());
                assert_eq!(
                    cnt, expected_counts[rank],
                    "{name}/{isa:?} TopN rank {rank}"
                );
                assert_eq!(oracle.get(&k), Some(&cnt));
            }

            // C) FusedOuterAgg (`SUM(cnt)`, `MAX(cnt)`).
            let cnt_arg = [(cnt_col, SqlType::LONG)];
            let outer_calls = [
                agg(Function::Sum, &cnt_arg, SqlType::LONG, None),
                agg(Function::Max, &cnt_arg, SqlType::LONG, None),
            ];
            let outer_spec =
                shared_spec(GroupSpec::new(&[], &outer_calls, &alloc).unwrap(), &alloc);
            // SAFETY: no dictionaries.
            let mut g_out = unsafe {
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
            g_out.set_expected_rows_filtered(80_000_000, false);
            g_out.limits = g.limits;
            let mut d_out = GroupDriver::new_with_tier(Arc::clone(&spec), tier, &alloc).unwrap();
            for chunk in rel.rows.chunks(512) {
                let batch = rel.batch(chunk, &mut rng);
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: chunk.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { d_out.push(&g_out, &input) }.unwrap();
            }
            g_out.finish(&mut d_out).unwrap();
            run_rounds(&g_out, &spec, &alloc, 4);
            let mut oob = RowBatch::new(&alloc);
            g_out.outer_read(&mut oob).unwrap();
            let orows = read(oob.columns(), oob.rows());
            assert_eq!(orows.len(), 1);
            assert_eq!(
                i64::from_le_bytes(orows[0][0].as_ref().unwrap()[..].try_into().unwrap()),
                total_rows as i64
            );
            assert_eq!(
                i64::from_le_bytes(orows[0][1].as_ref().unwrap()[..].try_into().unwrap()),
                expected_counts[0]
            );
        }
    }

    // D) Empty input & all-NULL keys through HeavyHitterTable.
    {
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, &alloc).unwrap(),
            &alloc,
        );
        let g_empty = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        let mut d_empty = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        g_empty.finish(&mut d_empty).unwrap();
        run_rounds(&g_empty, &spec, &alloc, 4);
        assert_eq!(g_empty.count().unwrap(), 0);

        let mut rng = StdRng::seed_from_u64(0x73_0002);
        let mut rows_null: Vec<Row> = Vec::with_capacity(6_000);
        // Enter HeavyHitterTable first (1,500 skewed rows), then 4,500 all-NULL rows!
        for i in 0..1_500usize {
            if i.is_multiple_of(2) {
                rows_null.push(vec![None]);
            } else {
                rows_null.push(vec![Some(format!("k_{i}").into_bytes())]);
            }
        }
        for _ in 0..4_500 {
            rows_null.push(vec![None]);
        }
        let rel = Relation::new(vec![SqlType::VARCHAR], rows_null, 1, &mut rng);
        let mut g_null = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g_null.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 128,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut d_null = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        for chunk in rel.rows.chunks(256) {
            let batch = rel.batch(chunk, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: chunk.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d_null.push(&g_null, &input) }.unwrap();
        }
        assert!(d_null.is_evicting());
        g_null.finish(&mut d_null).unwrap();
        run_rounds(&g_null, &spec, &alloc, 4);
        assert_eq!(g_null.count().unwrap(), 751);
        let got = read_all_rows(&g_null, &spec, &alloc);
        let null_cnt = got
            .iter()
            .find(|r| r[0].is_none())
            .map(|r| i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap()));
        assert_eq!(null_cnt, Some(5_250));
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t3_heavy_hitter_cost_model_exit_threshold_matrix() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 128,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };

    // Helper: push 2,000 skewed warmup-trigger rows (60% hot over 60 keys) so Pass::Evict activates,
    // then 28,000 evaluation rows at `hot_pct`% hit rate spread evenly across 60 keys (0.5%/key max,
    // well below straggler threshold).
    let run_word64 = |is_count_only: bool, hot_pct: usize| -> (bool, bool) {
        let calls_buf = [agg(Function::CountStar, &[], SqlType::LONG, None)];
        let calls = if is_count_only {
            &calls_buf[..0]
        } else {
            &calls_buf[..]
        };
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], calls, &alloc).unwrap(),
            &alloc,
        );
        let mut g = if is_count_only {
            Grouping::new_count_only(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap()
        } else {
            Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap()
        };
        g.set_expected_rows_filtered(80_000_000, false);
        g.limits = limits;
        let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut oracle: HashMap<i64, i64> = HashMap::new();
        let mut ks = Vec::with_capacity(30_000);
        for i in 0..2_000usize {
            let k = if i % 5 < 3 {
                (i % 60) as i64
            } else {
                100_000 + i as i64
            };
            ks.push(k);
            *oracle.entry(k).or_insert(0) += 1;
        }
        for i in 0..28_000usize {
            let k = if i % 100 < hot_pct {
                (i % 60) as i64
            } else {
                200_000 + i as i64
            };
            ks.push(k);
            *oracle.entry(k).or_insert(0) += 1;
        }
        let mut saw_evict = false;
        for off in (0..ks.len()).step_by(512) {
            let end = (off + 512).min(ks.len());
            let cols = [fixed_col(&ks[off..end], SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d.push(&g, &input) }.unwrap();
            if d.is_evicting() {
                saw_evict = true;
            }
        }
        assert!(saw_evict, "must enter HeavyHitterTable first");
        let ended_evicting = d.is_evicting();
        let ended_skipping = d.is_skipping();
        g.finish(&mut d).unwrap();
        run_rounds(&g, &spec, &alloc, 4);
        assert_eq!(g.count().unwrap(), oracle.len());
        if !is_count_only {
            for r in read_all_rows(&g, &spec, &alloc) {
                let k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
                let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
                assert_eq!(oracle.get(&k), Some(&c));
            }
        }
        (ended_evicting, ended_skipping)
    };

    // Word64 0-agg (Q04, threshold 45%): 30% exits to Pass::Skip; 65% stays active!
    assert_eq!(run_word64(true, 30), (false, true));
    assert_eq!(run_word64(true, 65), (true, false));

    // Word64 8B arg_row + SWWC (Q15, threshold 45%): 30% exits to Pass::Skip; 65% stays active!
    assert_eq!(run_word64(false, 30), (false, true));
    assert_eq!(run_word64(false, 65), (true, false));

    // Varchar1 32B arg_row + SWWC (Q33, threshold 25%): 35% stays active; 10% exits to Pass::Skip!
    let run_varchar = |hot_pct: usize| -> (bool, bool) {
        let calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, &alloc).unwrap(),
            &alloc,
        );
        let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g.set_expected_rows_filtered(80_000_000, false);
        g.limits = limits;
        let mut rng = StdRng::seed_from_u64(0x73_0003 ^ hot_pct as u64);
        let mut rows_in: Vec<Row> = Vec::with_capacity(30_000);
        let mut oracle: HashMap<Option<Vec<u8>>, i64> = HashMap::new();
        for i in 0..2_000usize {
            let s = if i % 5 < 3 {
                format!("https://hot.site/item/{:03}/payload_bytes", i % 60).into_bytes()
            } else {
                format!("https://cold.site/item/{i:07}/payload_bytes").into_bytes()
            };
            *oracle.entry(Some(s.clone())).or_insert(0) += 1;
            rows_in.push(vec![Some(s)]);
        }
        for i in 0..28_000usize {
            let s = if i % 100 < hot_pct {
                format!("https://hot.site/item/{:03}/payload_bytes", i % 60).into_bytes()
            } else {
                format!("https://cold2.site/item/{i:07}/payload_bytes").into_bytes()
            };
            *oracle.entry(Some(s.clone())).or_insert(0) += 1;
            rows_in.push(vec![Some(s)]);
        }
        let rel = Relation::new(vec![SqlType::VARCHAR], rows_in, 1, &mut rng);
        let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        for chunk in rel.rows.chunks(512) {
            let batch = rel.batch(chunk, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: chunk.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d.push(&g, &input) }.unwrap();
        }
        let ended = (d.is_evicting(), d.is_skipping());
        g.finish(&mut d).unwrap();
        run_rounds(&g, &spec, &alloc, 4);
        assert_eq!(g.count().unwrap(), oracle.len());
        for r in read_all_rows(&g, &spec, &alloc) {
            let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(oracle.get(&r[0]), Some(&c));
        }
        ended
    };
    assert_eq!(run_varchar(35), (true, false));
    assert_eq!(run_varchar(10), (false, true));

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t3_heavy_hitter_straggler_skew_guard_prevents_exit() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
        &alloc,
    );
    // 16 drivers, Word64 8B SWWC (`min_hit_pct = 45%`): 1 single key has 15% of rows + 85% unique!
    let mut g = Grouping::new(Arc::clone(&spec), 16, 0, 0, &alloc).unwrap();
    g.set_expected_rows_filtered(80_000_000, false);
    g.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 128,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
    let mut oracle: HashMap<i64, i64> = HashMap::new();
    // Push initial skewed batches until Pass::Evict activates (under `expected_rows = 80M`,
    // `Pass::Watch` first grows and detects divergence across two spills before activating G-2).
    let mut init_base = 0usize;
    while !d.is_evicting() {
        let mut init_ks = Vec::with_capacity(512);
        for i in 0..512usize {
            let idx = init_base + i;
            let k = if idx.is_multiple_of(2) {
                (idx % 32) as i64
            } else {
                10_000 + idx as i64
            };
            init_ks.push(k);
            *oracle.entry(k).or_insert(0) += 1;
        }
        init_base += 512;
        assert!(
            init_base <= 64_000,
            "skewed stream must activate HeavyHitterTable"
        );
        let cols = [fixed_col(&init_ks, SqlType::LONG)];
        let input = GroupInput {
            columns: &cols,
            rows: 512,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { d.push(&g, &input) }.unwrap();
    }
    // Now stream 48,000 rows: 15% single mega-hot key (`42`) + 85% unique cold keys
    // (`15% < 45%` CPU break-even on Word64 8B SWWC!).
    let mut ks = Vec::with_capacity(48_000);
    for i in 0..48_000usize {
        let k = if i % 20 < 3 {
            42i64
        } else {
            1_000_000 + i as i64
        };
        ks.push(k);
        *oracle.entry(k).or_insert(0) += 1;
    }
    for off in (0..ks.len()).step_by(512) {
        let end = (off + 512).min(ks.len());
        let cols = [fixed_col(&ks[off..end], SqlType::LONG)];
        let input = GroupInput {
            columns: &cols,
            rows: end - off,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { d.push(&g, &input) }.unwrap();
    }
    assert!(
        d.is_evicting(),
        "Straggler Guard must keep HeavyHitterTable active on 15% single-key skew"
    );
    assert_eq!(d.evicting_is_frozen(), Some(true));
    assert!(!d.is_skipping());
    assert!(
        d.spilled_arg_info().1,
        "85% cold tail must stream through 8B SWWC"
    );
    g.finish(&mut d).unwrap();
    run_rounds(&g, &spec, &alloc, 4);
    assert_eq!(g.count().unwrap(), oracle.len());
    for r in read_all_rows(&g, &spec, &alloc) {
        let k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
        let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
        assert_eq!(oracle.get(&k), Some(&c));
    }
    drop((d, g, spec, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t3_heavy_hitter_drift_reseed_and_anti_thrash_unique_exit() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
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
    let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
    let mut oracle: HashMap<i64, i64> = HashMap::new();

    let push_slice = |d: &mut GroupDriver, g: &Grouping, ks: &[i64]| {
        for off in (0..ks.len()).step_by(512) {
            let end = (off + 512).min(ks.len());
            let cols = [fixed_col(&ks[off..end], SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d.push(g, &input) }.unwrap();
        }
    };

    // Phase 1: 42,000 rows skewed 70% on keys `0..50` -> `>= 2` productive Frozen windows!
    let mut p1 = Vec::with_capacity(42_000);
    for i in 0..42_000usize {
        let k = if i % 10 < 7 {
            (i % 50) as i64
        } else {
            100_000 + i as i64
        };
        p1.push(k);
        *oracle.entry(k).or_insert(0) += 1;
    }
    push_slice(&mut d, &g, &p1);
    assert!(d.is_evicting());
    assert_eq!(d.evicting_is_frozen(), Some(true));
    assert_eq!(d.evicting_reseed_count(), Some(0));
    let hits_after_p1 = d.evicting_stats().unwrap().1;

    // Phase 2: 42,000 rows skewed 70% on brand-new keys `1_000_000..1_000_050` -> drift re-seed!
    let mut p2 = Vec::with_capacity(42_000);
    for i in 0..42_000usize {
        let k = if i % 10 < 7 {
            1_000_000 + (i % 50) as i64
        } else {
            2_000_000 + i as i64
        };
        p2.push(k);
        *oracle.entry(k).or_insert(0) += 1;
    }
    push_slice(&mut d, &g, &p2);
    assert!(
        d.is_evicting(),
        "bounded drift re-seed must capture Phase-2 heavy hitters and stay active"
    );
    assert!(
        d.evicting_reseed_count().unwrap_or(0) >= 1,
        "expected drift re-seed to fire on distribution shift"
    );
    let hits_after_p2 = d.evicting_stats().unwrap().1;
    assert!(
        hits_after_p2 - hits_after_p1 > 10_000,
        "Phase-2 heavy hitters must accumulate high hits after re-seed, got {}",
        hits_after_p2 - hits_after_p1
    );

    // Phase 3: 30,000 purely unique rows -> must abort/exit cleanly to Pass::Skip without thrashing!
    let mut p3 = Vec::with_capacity(30_000);
    for i in 0..30_000usize {
        let k = 10_000_000 + i as i64;
        p3.push(k);
        *oracle.entry(k).or_insert(0) += 1;
    }
    push_slice(&mut d, &g, &p3);
    assert!(
        d.is_skipping(),
        "100% unique Phase-3 shift must exit cleanly to Pass::Skip"
    );
    assert!(!d.is_evicting());

    g.finish(&mut d).unwrap();
    run_rounds(&g, &spec, &alloc, 4);
    assert_eq!(g.count().unwrap(), oracle.len());
    for r in read_all_rows(&g, &spec, &alloc) {
        let k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
        let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
        assert_eq!(oracle.get(&k), Some(&c));
    }
    drop((d, g, spec, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t3_heavy_hitter_doorkeeper_admission_full_set_bypass_and_deferred_oom() {
    // 1) Verify 2-hit doorkeeper admission: 1st occurrence bypasses (occupied == 0), 2nd admits
    //    into empty way only, and full 4-way sets / max_admit bypass with zero evictions.
    {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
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
        let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut oracle: HashMap<i64, i64> = HashMap::new();
        // Enter Pass::Evict cleanly right on a batch boundary.
        let mut base = 0i64;
        while !d.is_evicting() {
            let mut ks = Vec::with_capacity(256);
            for i in 0..256i64 {
                let k = if i % 2 == 0 {
                    i % 30
                } else {
                    50_000 + base + i
                };
                ks.push(k);
                *oracle.entry(k).or_insert(0) += 1;
            }
            base += 256;
            let cols = [fixed_col(&ks, SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: 256,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d.push(&g, &input) }.unwrap();
        }
        assert_eq!(d.evicting_occupied(), Some(0));
        // Push 128 brand-new unique keys (1st occurrence) -> doorkeeper MUST admit 0 (128 keys in
        // 131,072 bits has P(FP) < 4e-6).
        let unique1: Vec<i64> = (900_000..900_128i64).collect();
        for &k in &unique1 {
            *oracle.entry(k).or_insert(0) += 1;
        }
        let cols1 = [fixed_col(&unique1, SqlType::LONG)];
        unsafe {
            d.push(
                &g,
                &GroupInput {
                    columns: &cols1,
                    rows: unique1.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        assert_eq!(
            d.evicting_occupied(),
            Some(0),
            "1st occurrence of unique keys must bypass via 2-hit doorkeeper without occupying slots"
        );
        // Push the SAME 128 keys a 2nd time -> doorkeeper admits them into empty ways!
        for &k in &unique1 {
            *oracle.entry(k).or_insert(0) += 1;
        }
        unsafe {
            d.push(
                &g,
                &GroupInput {
                    columns: &cols1,
                    rows: unique1.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        let occ = d.evicting_occupied().unwrap();
        assert!(
            occ >= 120,
            "2nd occurrence must be admitted into HeavyHitterTable, got occupied={occ}"
        );
        g.finish(&mut d).unwrap();
        run_rounds(&g, &spec, &alloc, 4);
        assert_eq!(g.count().unwrap(), oracle.len());
        for r in read_all_rows(&g, &spec, &alloc) {
            let k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
            let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(oracle.get(&k), Some(&c));
        }
        drop((d, g, spec, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 2) Non-inline `AVG + FILTER` mixing all-false filter batches (`StateDeferred` bypass!) and
    //    active filter batches (`arg_rows` bypass!) inside Warmup + Frozen.
    {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let calls = [
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(
                Function::Avg,
                &[(1, SqlType::LONG)],
                SqlType::DOUBLE,
                Some(2),
            ),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc).unwrap(),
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
        let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut oracle: HashMap<i32, (i64, i64, i64)> = HashMap::new();
        for batch_idx in 0..32usize {
            let all_false = batch_idx % 3 == 1;
            let mut ks = Vec::with_capacity(512);
            let mut vs = Vec::with_capacity(512);
            let mut cs = Vec::with_capacity(512);
            for i in 0..512usize {
                let row_id = batch_idx * 512 + i;
                let k = if row_id.is_multiple_of(2) {
                    (row_id % 40) as i32
                } else {
                    100_000 + row_id as i32
                };
                let v = ((row_id % 50) as i64) - 25;
                let c = if all_false {
                    0u8
                } else {
                    row_id.is_multiple_of(2) as u8
                };
                ks.push(k);
                vs.push(v);
                cs.push(c);
                let e = oracle.entry(k).or_insert((0, 0, 0));
                e.0 += 1;
                if c != 0 {
                    e.1 += v;
                    e.2 += 1;
                }
            }
            let cols = [
                fixed_col(&ks, SqlType::INT),
                fixed_col(&vs, SqlType::LONG),
                fixed_col(&cs, SqlType::BOOLEAN),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: 512,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d.push(&g, &input) }.unwrap();
        }
        assert!(d.is_evicting());
        g.finish(&mut d).unwrap();
        run_rounds(&g, &spec, &alloc, 4);
        assert_eq!(g.count().unwrap(), oracle.len());
        for r in read_all_rows(&g, &spec, &alloc) {
            let k = i32::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
            let cnt = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
            let avg = f64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
            let &(ec, es, efc) = oracle.get(&k).unwrap();
            assert_eq!(cnt, ec);
            if efc == 0 {
                assert!(avg.is_nan());
            } else {
                assert!((avg - (es as f64 / efc as f64)).abs() < 1e-9);
            }
        }
        drop((d, g, spec, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 3) OOM during warmup + non-inline `AVG + FILTER` leaves zero leaks (`rss_mem_used() == 0`).
    for &lim in &[256usize << 10, 512 << 10, 768 << 10, 1 << 20] {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(lim);
        let alloc = tas.allocator();
        let calls = [
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(
                Function::Avg,
                &[(1, SqlType::LONG)],
                SqlType::DOUBLE,
                Some(2),
            ),
        ];
        if let Ok(sr) = GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, &alloc) {
            if let Ok(spec) = Arc::try_new_in(sr, alloc.clone()) {
                if let Ok(mut g) = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc) {
                    g.partitioning = Partitioning { prior_bits: 0, bits: 4 };
                    g.limits = Limits {
                        run_groups: 32,
                        watched_groups: 64,
                        max_groups: 64,
                        watched_rows: 128,
                        skipped_rows: 1 << 20,
                        compacted_rows: 1 << 20,
                    };
                    let mut rng = StdRng::seed_from_u64(0x73_0006);
                    let pad = "p".repeat(300);
                    let mut rows_in = Vec::with_capacity(4_000);
                    for i in 0..4_000usize {
                        let s = if i.is_multiple_of(2) {
                            format!("h_{:02}_{pad}", i % 30).into_bytes()
                        } else {
                            format!("c_{i:05}_{pad}").into_bytes()
                        };
                        rows_in.push(vec![Some(s), long(i as i64), Some(vec![(i % 2) as u8])]);
                    }
                    let rel = Relation::new(
                        vec![SqlType::VARCHAR, SqlType::LONG, SqlType::BOOLEAN],
                        rows_in,
                        1,
                        &mut rng,
                    );
                    if let Ok(mut d) = GroupDriver::new(Arc::clone(&spec), &alloc) {
                        for chunk in rel.rows.chunks(256) {
                            let batch = rel.batch(chunk, &mut rng);
                            let input = GroupInput {
                                columns: &batch.descs,
                                rows: chunk.len(),
                                tokens: Tokens::From(0),
                                lasting: &[],
                            };
                            if unsafe { d.push(&g, &input) }.is_err() {
                                break;
                            }
                        }
                        let _ = g.finish(&mut d);
                    }
                }
            }
        }
        drop(alloc);
        assert_eq!(tas.rss_mem_used(), 0, "OOM leak under limit={lim}");
    }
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

#[test]
fn t3_heavy_hitter_doorkeeper_oom_after_frozen_drops_zero_rows() {
    // Regression test for BLOCKING #1: when `HeavyHitterTable` transitions `Frozen` (which frees
    // the 16 KiB doorkeeper) -> `Warmup` via mid-execution compaction or hot `renew`, and the
    // memory tracker leaves `< 20 KiB` headroom so `ensure_doorkeeper` returns `Ok(false)`,
    // `push_batch` MUST still process every row of the batch through the Frozen bypass path
    // before exiting to `Pass::Skip` — dropping ZERO rows on both `arg_row` and `StateDeferred`.
    for &(label, is_state_deferred) in &[("arg_row", false), ("state_deferred", true)] {
        // (a) `Frozen -> mid-execution compaction -> Warmup` under `< 20 KiB` headroom.
        {
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(32 << 20);
            let alloc = tas.allocator();
            let calls: Vec<_> = if is_state_deferred {
                vec![
                    agg(Function::CountStar, &[], SqlType::LONG, None),
                    agg(Function::First, &[(1, SqlType::LONG)], SqlType::LONG, None),
                    agg(Function::Last, &[(1, SqlType::LONG)], SqlType::LONG, None),
                ]
            } else {
                vec![
                    agg(Function::CountStar, &[], SqlType::LONG, None),
                    agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
                ]
            };
            let spec = shared_spec(
                GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
                &alloc,
            );
            assert_eq!(spec.arg_row.is_none(), is_state_deferred);
            let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
            g.partitioning = Partitioning { prior_bits: 0, bits: 4 };
            g.limits = Limits {
                run_groups: 32,
                watched_groups: 64,
                max_groups: 64,
                watched_rows: 128,
                skipped_rows: 1 << 20,
                compacted_rows: 1 << 20,
            };
            let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut oracle_cnt: HashMap<i64, i64> = HashMap::new();
            let mut oracle_sum: HashMap<i64, i64> = HashMap::new();
            let mut oracle_first: HashMap<i64, i64> = HashMap::new();
            let mut oracle_last: HashMap<i64, i64> = HashMap::new();
            let mut next_cold = 100_000i64;
            let mut token = 0u64;

            let push_batch = |g: &Grouping,
                              d: &mut GroupDriver,
                              ks: &[i64],
                              vs: &[i64],
                              tok: u64|
             -> crate::kernel::error::KernelResult<()> {
                let cols = [fixed_col(ks, SqlType::LONG), fixed_col(vs, SqlType::LONG)];
                let input = GroupInput {
                    columns: &cols,
                    rows: ks.len(),
                    tokens: Tokens::From(tok),
                    lasting: &[],
                };
                unsafe { d.push(g, &input) }.map(|_| ())
            };

            // 1. Drive into `Pass::Evict` and `TablePhase::Frozen` (frees 16 KiB doorkeeper).
            for b in 0..80 {
                let mut ks = Vec::with_capacity(256);
                let mut vs = Vec::with_capacity(256);
                for j in 0..256usize {
                    let k = if j % 5 != 0 {
                        (j % 20) as i64
                    } else {
                        let c = next_cold;
                        next_cold += 1;
                        c
                    };
                    let v = (b * 1_000 + j) as i64;
                    ks.push(k);
                    vs.push(v);
                }
                push_batch(&g, &mut d, &ks, &vs, token).unwrap();
                for (&k, &v) in ks.iter().zip(vs.iter()) {
                    *oracle_cnt.entry(k).or_insert(0) += 1;
                    *oracle_sum.entry(k).or_insert(0) += v;
                    oracle_first.entry(k).or_insert(v);
                    oracle_last.insert(k, v);
                }
                token += ks.len() as u64;
                if d.is_evicting() && d.evicting_is_frozen() == Some(true) {
                    break;
                }
            }
            assert!(d.is_evicting(), "{label}: must enter Pass::Evict");
            assert_eq!(
                d.evicting_is_frozen(),
                Some(true),
                "{label}: must reach Frozen"
            );

            // 2. Lower `compacted_rows` and push cold misses until mid-execution compaction
            //    flushes `HeavyHitterTable` and resets `phase` back to `Warmup` (while
            //    `doorkeeper` remains freed!).
            g.limits.compacted_rows = 1_500;
            let mut saw_rewarm = false;
            for b in 0..200 {
                let mut ks = Vec::with_capacity(256);
                let mut vs = Vec::with_capacity(256);
                for j in 0..256usize {
                    let k = if j % 5 < 3 {
                        (j % 20) as i64
                    } else {
                        let c = next_cold;
                        next_cold += 1;
                        c
                    };
                    let v = (200_000 + b * 1_000 + j) as i64;
                    ks.push(k);
                    vs.push(v);
                }
                push_batch(&g, &mut d, &ks, &vs, token).unwrap();
                for (&k, &v) in ks.iter().zip(vs.iter()) {
                    *oracle_cnt.entry(k).or_insert(0) += 1;
                    *oracle_sum.entry(k).or_insert(0) += v;
                    oracle_first.entry(k).or_insert(v);
                    oracle_last.insert(k, v);
                }
                token += ks.len() as u64;
                if d.is_evicting() && d.evicting_is_frozen() == Some(false) {
                    saw_rewarm = true;
                    break;
                }
            }
            assert!(
                saw_rewarm,
                "{label}: compaction must reset Frozen HeavyHitterTable back to Warmup"
            );

            // 3. Tighten tracker limit to `used + 12 KiB` (< 20 KiB doorkeeper headroom check!).
            //    `ensure_doorkeeper` returns `Ok(false)` while `spilled` still has enough headroom
            //    for a small sentinel batch; every single sentinel row MUST be preserved!
            let used_now = tas.rss_mem_used();
            tas.set_tracker_limit(used_now + (12 << 10));
            let sent_ks: Vec<i64> = (0..32i64)
                .map(|i| if i < 16 { i } else { 9_000_000 + i })
                .collect();
            let sent_vs: Vec<i64> = (0..32i64).map(|i| 777_000 + i).collect();
            push_batch(&g, &mut d, &sent_ks, &sent_vs, token).unwrap();
            for (&k, &v) in sent_ks.iter().zip(sent_vs.iter()) {
                *oracle_cnt.entry(k).or_insert(0) += 1;
                *oracle_sum.entry(k).or_insert(0) += v;
                oracle_first.entry(k).or_insert(v);
                oracle_last.insert(k, v);
            }
            assert!(
                !d.is_evicting(),
                "{label}: doorkeeper OOM must cleanly exit Pass::Evict after ingesting the batch"
            );

            // 4. Restore budget for Stage-2 merge and verify 100% exact row preservation.
            tas.set_tracker_limit(32 << 20);
            g.finish(&mut d).unwrap();
            run_rounds(&g, &spec, &alloc, 4);
            assert_eq!(
                g.count().unwrap(),
                oracle_cnt.len(),
                "{label}: group count mismatch"
            );
            let got = read_all_rows(&g, &spec, &alloc);
            assert_eq!(got.len(), oracle_cnt.len());
            for row in &got {
                let k = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
                let c = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                assert_eq!(c, oracle_cnt[&k], "{label}: dropped rows for key {k}");
                if is_state_deferred {
                    let f = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
                    let l = i64::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
                    assert_eq!(f, oracle_first[&k], "{label}: FIRST mismatch for key {k}");
                    assert_eq!(l, oracle_last[&k], "{label}: LAST mismatch for key {k}");
                } else {
                    let s = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
                    assert_eq!(s, oracle_sum[&k], "{label}: SUM mismatch for key {k}");
                }
            }
            drop((d, g, spec, alloc));
            assert_eq!(tas.rss_mem_used(), 0);
        }

        // (b) `Frozen -> hot renew (retaining HeavyHitterTable with doorkeeper freed) -> Warmup`
        //     under `< 20 KiB` headroom.
        {
            let tas = TestAllocatorState::new().with_memory_tracker();
            // Leave tracker unlimited during Run 1 + renew + re-entry so `finish` & `renew`
            // retain `self.evicting` (`doorkeeper` freed upon Freeze, `phase` reset to `Warmup`).
            tas.set_tracker_limit(0);
            let alloc = tas.allocator();
            let calls: Vec<_> = if is_state_deferred {
                vec![
                    agg(Function::CountStar, &[], SqlType::LONG, None),
                    agg(Function::First, &[(1, SqlType::LONG)], SqlType::LONG, None),
                    agg(Function::Last, &[(1, SqlType::LONG)], SqlType::LONG, None),
                ]
            } else {
                vec![
                    agg(Function::CountStar, &[], SqlType::LONG, None),
                    agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
                ]
            };
            let spec = shared_spec(
                GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
                &alloc,
            );
            let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
            let reset_limits = |g: &mut Grouping| {
                g.partitioning = Partitioning { prior_bits: 0, bits: 3 };
                g.limits = Limits {
                    run_groups: 32,
                    watched_groups: 64,
                    max_groups: 64,
                    watched_rows: 128,
                    skipped_rows: 1 << 20,
                    compacted_rows: 1 << 20,
                };
            };
            reset_limits(&mut g);
            let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut cold = 50_000i64;
            for b in 0..80 {
                let mut ks = Vec::with_capacity(256);
                let mut vs = Vec::with_capacity(256);
                for j in 0..256usize {
                    let k = if j % 5 != 0 {
                        (j % 20) as i64
                    } else {
                        let c = cold;
                        cold += 1;
                        c
                    };
                    ks.push(k);
                    vs.push((b * 256 + j) as i64);
                }
                let cols = [fixed_col(&ks, SqlType::LONG), fixed_col(&vs, SqlType::LONG)];
                let input = GroupInput {
                    columns: &cols,
                    rows: ks.len(),
                    tokens: Tokens::From((b * 256) as u64),
                    lasting: &[],
                };
                unsafe { d.push(&g, &input) }.unwrap();
                if d.is_evicting() && d.evicting_is_frozen() == Some(true) {
                    break;
                }
            }
            assert!(d.is_evicting() && d.evicting_is_frozen() == Some(true));
            g.finish(&mut d).unwrap();
            run_rounds(&g, &spec, &alloc, 4);

            // Hot renew keeps `HeavyHitterTable` (`doorkeeper` freed, `phase = Warmup`)!
            let mut zero_excess = Excess::new(0);
            g.renew(4, &mut zero_excess);
            d.renew(&mut g, &mut zero_excess);
            reset_limits(&mut g);

            // Re-enter `Pass::Evict` cleanly on run 2.
            let mut oracle_cnt: HashMap<i64, i64> = HashMap::new();
            let mut oracle_sum: HashMap<i64, i64> = HashMap::new();
            let mut oracle_first: HashMap<i64, i64> = HashMap::new();
            let mut oracle_last: HashMap<i64, i64> = HashMap::new();
            let mut token = 0u64;
            for b in 0..40 {
                let mut ks = Vec::with_capacity(128);
                let mut vs = Vec::with_capacity(128);
                for j in 0..128usize {
                    let k = if j % 5 != 0 {
                        (j % 20) as i64
                    } else {
                        let c = cold;
                        cold += 1;
                        c
                    };
                    let v = (500_000 + b * 128 + j) as i64;
                    ks.push(k);
                    vs.push(v);
                }
                let cols = [fixed_col(&ks, SqlType::LONG), fixed_col(&vs, SqlType::LONG)];
                let input = GroupInput {
                    columns: &cols,
                    rows: ks.len(),
                    tokens: Tokens::From(token),
                    lasting: &[],
                };
                unsafe { d.push(&g, &input) }.unwrap();
                for (&k, &v) in ks.iter().zip(vs.iter()) {
                    *oracle_cnt.entry(k).or_insert(0) += 1;
                    *oracle_sum.entry(k).or_insert(0) += v;
                    oracle_first.entry(k).or_insert(v);
                    oracle_last.insert(k, v);
                }
                token += ks.len() as u64;
                if d.is_evicting() {
                    break;
                }
            }
            assert!(
                d.is_evicting() && d.evicting_is_frozen() == Some(false),
                "{label}/renew: must re-enter Pass::Evict in Warmup"
            );

            // Tighten tracker limit to `used + 16 KiB` (< 20 KiB doorkeeper headroom check!)
            // before the first `Pass::Evict` push so `ensure_doorkeeper` returns `Ok(false)` while
            // 8 partitions (`bits = 3`) fit their initial chunks and drop ZERO sentinel rows.
            let used_now = tas.rss_mem_used();
            tas.set_tracker_limit(used_now + (16 << 10));
            let sent_ks: Vec<i64> = (0..32i64)
                .map(|i| if i < 16 { i } else { 8_000_000 + i })
                .collect();
            let sent_vs: Vec<i64> = (0..32i64).map(|i| 888_000 + i).collect();
            let cols = [
                fixed_col(&sent_ks, SqlType::LONG),
                fixed_col(&sent_vs, SqlType::LONG),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: sent_ks.len(),
                tokens: Tokens::From(token),
                lasting: &[],
            };
            unsafe { d.push(&g, &input) }.unwrap();
            for (&k, &v) in sent_ks.iter().zip(sent_vs.iter()) {
                *oracle_cnt.entry(k).or_insert(0) += 1;
                *oracle_sum.entry(k).or_insert(0) += v;
                oracle_first.entry(k).or_insert(v);
                oracle_last.insert(k, v);
            }
            assert!(
                !d.is_evicting(),
                "{label}/renew: must exit Pass::Evict cleanly"
            );

            tas.set_tracker_limit(32 << 20);
            g.finish(&mut d).unwrap();
            run_rounds(&g, &spec, &alloc, 4);
            assert_eq!(g.count().unwrap(), oracle_cnt.len());
            let got = read_all_rows(&g, &spec, &alloc);
            for row in &got {
                let k = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
                let c = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                assert_eq!(c, oracle_cnt[&k], "{label}/renew: dropped rows for key {k}");
                if is_state_deferred {
                    let f = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
                    let l = i64::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
                    assert_eq!(f, oracle_first[&k]);
                    assert_eq!(l, oracle_last[&k]);
                } else {
                    let s = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
                    assert_eq!(s, oracle_sum[&k]);
                }
            }
            drop((d, g, spec, alloc));
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }
}

#[test]
fn t3_heavy_hitter_token_ordered_aggs_state_deferred_flush_and_reseed() {
    // Verifies all fixed-width token-ordered and key-ordered aggregates (`FIRST`, `LAST`,
    // `FIRST_NOT_NULL`, `LAST_NOT_NULL`, `ARG_MAX`, `ARG_MIN`) through `HeavyHitterTable`
    // (`BypassPlan::StateDeferred`, `flush_resident_rows` on drift re-seed, and `flush_all`),
    // including NULL values and NULL ordering keys across Phase-1 -> Phase-2 distribution drift.
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let calls = [
        agg(Function::First, &[(1, SqlType::LONG)], SqlType::LONG, None),
        agg(Function::Last, &[(1, SqlType::LONG)], SqlType::LONG, None),
        agg(
            Function::FirstNotNull,
            &[(1, SqlType::LONG)],
            SqlType::LONG,
            None,
        ),
        agg(
            Function::LastNotNull,
            &[(1, SqlType::LONG)],
            SqlType::LONG,
            None,
        ),
        agg(
            Function::ArgMax,
            &[(1, SqlType::LONG), (2, SqlType::LONG)],
            SqlType::LONG,
            None,
        ),
        agg(
            Function::ArgMin,
            &[(1, SqlType::LONG), (2, SqlType::LONG)],
            SqlType::LONG,
            None,
        ),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
        &alloc,
    );
    assert!(super::super::evict::is_evicting_eligible(&spec));
    assert!(spec.arg_row.is_none());

    let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
    g.partitioning = Partitioning { prior_bits: 0, bits: 6 };
    g.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 64,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();

    #[derive(Default)]
    struct Oracle {
        first: Option<i64>,
        last: i64,
        first_nn: Option<i64>,
        last_nn: Option<i64>,
        arg_max: Option<(i64, i64)>, // (key, val)
        arg_min: Option<(i64, i64)>, // (key, val)
    }
    let mut oracle: HashMap<i64, Oracle> = HashMap::new();
    let mut update_oracle = |k: i64, v: i64, w: i64| {
        let e = oracle.entry(k).or_insert_with(|| Oracle {
            first: Some(v),
            last: v,
            first_nn: None,
            last_nn: None,
            arg_max: None,
            arg_min: None,
        });
        e.last = v;
        if v != i64::MIN {
            if e.first_nn.is_none() {
                e.first_nn = Some(v);
            }
            e.last_nn = Some(v);
        }
        if w != i64::MIN {
            match e.arg_max {
                None => e.arg_max = Some((w, v)),
                Some((best_w, _)) if w > best_w => e.arg_max = Some((w, v)),
                _ => {}
            }
            match e.arg_min {
                None => e.arg_min = Some((w, v)),
                Some((best_w, _)) if w < best_w => e.arg_min = Some((w, v)),
                _ => {}
            }
        }
    };

    let mut ks_all = Vec::with_capacity(84_000);
    let mut vs_all = Vec::with_capacity(84_000);
    let mut ws_all = Vec::with_capacity(84_000);
    // Phase 1 (42,000 rows): 75% hot on 0..40, 25% unique cold keys -> reaches Frozen + >= 2 windows.
    for i in 0..42_000i64 {
        let k = if i % 4 != 0 { i % 40 } else { 100_000 + i };
        let v = if i % 7 == 0 {
            i64::MIN
        } else {
            (i * 13) ^ 0x55AA
        };
        let w = if i % 11 == 0 {
            i64::MIN
        } else {
            ((i.wrapping_mul(1_000_003)) % 99_991) - 50_000
        };
        ks_all.push(k);
        vs_all.push(v);
        ws_all.push(w);
        update_oracle(k, v, w);
    }
    // Phase 2 (42,000 rows): 75% hot on brand-new keys 1_000_000..1_000_040 -> drift re-seed!
    for i in 0..42_000i64 {
        let k = if i % 4 != 0 {
            1_000_000 + (i % 40)
        } else {
            2_000_000 + i
        };
        let v = if i % 5 == 0 {
            i64::MIN
        } else {
            -((i * 17) + 9)
        };
        let w = if i % 9 == 0 {
            i64::MIN
        } else {
            ((i.wrapping_mul(2_000_003)) % 120_007) - 60_000
        };
        ks_all.push(k);
        vs_all.push(v);
        ws_all.push(w);
        update_oracle(k, v, w);
    }

    for off in (0..ks_all.len()).step_by(512) {
        let end = (off + 512).min(ks_all.len());
        let cols = [
            fixed_col(&ks_all[off..end], SqlType::LONG),
            fixed_col(&vs_all[off..end], SqlType::LONG),
            fixed_col(&ws_all[off..end], SqlType::LONG),
        ];
        let input = GroupInput {
            columns: &cols,
            rows: end - off,
            tokens: Tokens::From(off as u64),
            lasting: &[],
        };
        unsafe { d.push(&g, &input) }.unwrap();
    }
    assert!(
        d.is_evicting(),
        "expected HeavyHitterTable active across Phase 1->2"
    );
    assert!(
        d.evicting_reseed_count().unwrap_or(0) >= 1,
        "expected drift re-seed on StateDeferred token-ordered aggs"
    );

    g.finish(&mut d).unwrap();
    run_rounds(&g, &spec, &alloc, 4);
    assert_eq!(g.count().unwrap(), oracle.len());
    let got = read_all_rows(&g, &spec, &alloc);
    assert_eq!(got.len(), oracle.len());
    for row in &got {
        let k = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
        let f = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
        let l = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
        let fnn = i64::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
        let lnn = i64::from_le_bytes(row[4].as_ref().unwrap()[..].try_into().unwrap());
        let amax = i64::from_le_bytes(row[5].as_ref().unwrap()[..].try_into().unwrap());
        let amin = i64::from_le_bytes(row[6].as_ref().unwrap()[..].try_into().unwrap());
        let exp = &oracle[&k];
        assert_eq!(
            f,
            exp.first.unwrap_or(i64::MIN),
            "FIRST mismatch for key {k}"
        );
        assert_eq!(l, exp.last, "LAST mismatch for key {k}");
        assert_eq!(
            fnn,
            exp.first_nn.unwrap_or(i64::MIN),
            "FIRST_NOT_NULL mismatch for key {k}"
        );
        assert_eq!(
            lnn,
            exp.last_nn.unwrap_or(i64::MIN),
            "LAST_NOT_NULL mismatch for key {k}"
        );
        assert_eq!(
            amax,
            exp.arg_max.map_or(i64::MIN, |(_, v)| v),
            "ARG_MAX mismatch for key {k}"
        );
        assert_eq!(
            amin,
            exp.arg_min.map_or(i64::MIN, |(_, v)| v),
            "ARG_MIN mismatch for key {k}"
        );
    }

    drop((d, g, spec, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn t3_heavy_hitter_bypass_plan_variants_and_u32_varchar_ipv4_symbol() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let total = 14_000usize;

    // Part A: Exercise remaining `BypassPlan` variants through `Pass::Evict` -> `Frozen` with
    // `bits = 10` SWWC active, verifying exact oracle parity on every group!
    // 1. `BypassPlan::StateInline`: `Word64` key + sole `MIN(v_long)` (`arg_row` is `None`,
    //    `inline_evict` is `Some`).
    {
        let calls = [agg(
            Function::Min,
            &[(1, SqlType::LONG)],
            SqlType::LONG,
            None,
        )];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
            &alloc,
        );
        assert!(spec.arg_row.is_none());
        let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g.partitioning = Partitioning { prior_bits: 0, bits: 10 };
        g.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 64,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut oracle: HashMap<i64, Option<i64>> = HashMap::new();
        let mut ks = Vec::with_capacity(total);
        let mut vs = Vec::with_capacity(total);
        for i in 0..total as i64 {
            let k = if i % 5 < 3 { i % 32 } else { 100_000 + i };
            let v = if i % 13 == 0 {
                i64::MIN
            } else {
                (i * 37) % 10_000 - 5_000
            };
            ks.push(k);
            vs.push(v);
            let e = oracle.entry(k).or_insert(None);
            if v != i64::MIN {
                *e = Some(e.map_or(v, |cur| cur.min(v)));
            }
        }
        for off in (0..total).step_by(512) {
            let end = (off + 512).min(total);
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
            unsafe { d.push(&g, &input) }.unwrap();
        }
        assert!(d.is_evicting() && d.evicting_is_frozen() == Some(true));
        g.finish(&mut d).unwrap();
        run_rounds(&g, &spec, &alloc, 4);
        let got = read_all_rows(&g, &spec, &alloc);
        assert_eq!(got.len(), oracle.len());
        for row in &got {
            let k = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
            let mn = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(mn, oracle[&k].unwrap_or(i64::MIN));
        }
    }

    // 2. `BypassPlan::ArgWord32Packed4`: `Word32` (`INT`) + `COUNT(*)` + `SUM(v_i32)` (`arg_row = 8B`).
    {
        let calls = [
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &[(1, SqlType::INT)], SqlType::LONG, None),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc).unwrap(),
            &alloc,
        );
        assert_eq!(spec.arg_row.as_ref().map(|a| a.row_size), Some(8));
        let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g.partitioning = Partitioning { prior_bits: 0, bits: 10 };
        g.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 64,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut oracle: HashMap<i32, (i64, Option<i64>)> = HashMap::new();
        let mut ks = Vec::with_capacity(total);
        let mut vs = Vec::with_capacity(total);
        for i in 0..total as i32 {
            let k = if i % 5 < 3 { i % 32 } else { 100_000 + i };
            let v = if i % 9 == 0 {
                i32::MIN
            } else {
                (i % 500) - 250
            };
            ks.push(k);
            vs.push(v);
            let e = oracle.entry(k).or_insert((0, None));
            e.0 += 1;
            if v != i32::MIN {
                e.1 = Some(e.1.unwrap_or(0) + i64::from(v));
            }
        }
        for off in (0..total).step_by(512) {
            let end = (off + 512).min(total);
            let cols = [
                fixed_col(&ks[off..end], SqlType::INT),
                fixed_col(&vs[off..end], SqlType::INT),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d.push(&g, &input) }.unwrap();
        }
        assert!(d.is_evicting() && d.evicting_is_frozen() == Some(true));
        assert!(d.spilled_arg_info().1, "ArgWord32Packed4 must use arg_swwc");
        g.finish(&mut d).unwrap();
        run_rounds(&g, &spec, &alloc, 4);
        let got = read_all_rows(&g, &spec, &alloc);
        assert_eq!(got.len(), oracle.len());
        for row in &got {
            let k = i32::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
            let c = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
            let s = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
            let &(ec, es) = &oracle[&k];
            assert_eq!((c, s), (ec, es.unwrap_or(i64::MIN)));
        }
    }

    // 3. `BypassPlan::ArgWord64One8` (`arg_row = 16B`), `ArgWord64Packed8` (`arg_row = 16B`),
    //    `ArgWord64Two8` (`arg_row = 24B`), and `ArgHashedPair32` (`arg_row = 32B`).
    {
        // ArgWord64Packed8: `Word64` + `COUNT(*)` + `SUM(v_i32)` + `MIN(v_i16)` -> 16B SWWC.
        let calls = [
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &[(1, SqlType::INT)], SqlType::LONG, None),
            agg(Function::Min, &[(2, SqlType::SHORT)], SqlType::INT, None),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
            &alloc,
        );
        assert_eq!(spec.arg_row.as_ref().map(|a| a.row_size), Some(16));
        let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g.partitioning = Partitioning { prior_bits: 0, bits: 10 };
        g.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 64,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut oracle: HashMap<i64, (i64, Option<i64>, i16)> = HashMap::new();
        let mut ks = Vec::with_capacity(total);
        let mut v1 = Vec::with_capacity(total);
        let mut v2 = Vec::with_capacity(total);
        for i in 0..total as i64 {
            let k = if i % 5 < 3 { i % 32 } else { 100_000 + i };
            let a = if i % 11 == 0 {
                i32::MIN
            } else {
                (i % 700) as i32 - 350
            };
            let b = ((i % 400) - 200) as i16;
            ks.push(k);
            v1.push(a);
            v2.push(b);
            let e = oracle.entry(k).or_insert((0, None, i16::MAX));
            e.0 += 1;
            if a != i32::MIN {
                e.1 = Some(e.1.unwrap_or(0) + i64::from(a));
            }
            e.2 = e.2.min(b);
        }
        for off in (0..total).step_by(512) {
            let end = (off + 512).min(total);
            let cols = [
                fixed_col(&ks[off..end], SqlType::LONG),
                fixed_col(&v1[off..end], SqlType::INT),
                fixed_col(&v2[off..end], SqlType::SHORT),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d.push(&g, &input) }.unwrap();
        }
        assert!(d.is_evicting() && d.evicting_is_frozen() == Some(true));
        assert!(d.spilled_arg_info().1, "ArgWord64Packed8 must use arg_swwc");
        g.finish(&mut d).unwrap();
        run_rounds(&g, &spec, &alloc, 4);
        let got = read_all_rows(&g, &spec, &alloc);
        assert_eq!(got.len(), oracle.len());
        for row in &got {
            let k = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
            let c = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
            let s = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
            let m = i32::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
            let &(ec, es, em) = &oracle[&k];
            assert_eq!((c, s, m), (ec, es.unwrap_or(i64::MIN), i32::from(em)));
        }

        // ArgWord64One8 (`arg_row = 16B`) & ArgWord64Two8 (`arg_row = 24B`).
        for &two_vals in &[false, true] {
            let calls: Vec<_> = if two_vals {
                vec![
                    agg(Function::CountStar, &[], SqlType::LONG, None),
                    agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
                    agg(Function::Sum, &[(2, SqlType::LONG)], SqlType::LONG, None),
                ]
            } else {
                vec![
                    agg(Function::CountStar, &[], SqlType::LONG, None),
                    agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
                ]
            };
            let spec = shared_spec(
                GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
                &alloc,
            );
            assert_eq!(
                spec.arg_row.as_ref().map(|a| a.row_size),
                Some(if two_vals { 24 } else { 16 })
            );
            let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
            g.partitioning = Partitioning { prior_bits: 0, bits: 10 };
            g.limits = Limits {
                run_groups: 32,
                watched_groups: 64,
                max_groups: 64,
                watched_rows: 128,
                skipped_rows: 1 << 20,
                compacted_rows: 1 << 20,
            };
            let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut oracle: HashMap<i64, (i64, i64, i64)> = HashMap::new();
            let mut w1 = Vec::with_capacity(total);
            let mut w2 = Vec::with_capacity(total);
            for i in 0..total as i64 {
                let k = ks[i as usize];
                let a = (i % 1_000) - 500;
                let b = (i % 333) - 100;
                w1.push(a);
                w2.push(b);
                let e = oracle.entry(k).or_insert((0, 0, 0));
                e.0 += 1;
                e.1 += a;
                e.2 += b;
            }
            for off in (0..total).step_by(512) {
                let end = (off + 512).min(total);
                let cols_one = [
                    fixed_col(&ks[off..end], SqlType::LONG),
                    fixed_col(&w1[off..end], SqlType::LONG),
                ];
                let cols_two = [
                    fixed_col(&ks[off..end], SqlType::LONG),
                    fixed_col(&w1[off..end], SqlType::LONG),
                    fixed_col(&w2[off..end], SqlType::LONG),
                ];
                let cols: &[ColumnDesc] = if two_vals { &cols_two } else { &cols_one };
                let input = GroupInput {
                    columns: cols,
                    rows: end - off,
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { d.push(&g, &input) }.unwrap();
            }
            assert!(d.is_evicting() && d.evicting_is_frozen() == Some(true));
            assert!(
                d.spilled_arg_info().1,
                "ArgWord64One8 (16B) and ArgWord64Two8 (24B) must both use arg_swwc"
            );
            g.finish(&mut d).unwrap();
            run_rounds(&g, &spec, &alloc, 4);
            let got = read_all_rows(&g, &spec, &alloc);
            assert_eq!(got.len(), oracle.len());
            for row in &got {
                let k = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
                let c = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                let s1 = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
                let &(ec, es1, es2) = &oracle[&k];
                assert_eq!((c, s1), (ec, es1));
                if two_vals {
                    let s2 = i64::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
                    assert_eq!(s2, es2);
                }
            }
        }

        // ArgHashedPair32: `(LONG, LONG)` pair key + `COUNT(*)` + `SUM(v_long)` -> 32B SWWC.
        let calls = [
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &[(2, SqlType::LONG)], SqlType::LONG, None),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::LONG)], &calls, &alloc).unwrap(),
            &alloc,
        );
        let ar = spec
            .arg_row
            .as_ref()
            .expect("expected 32B hashed pair arg_row");
        assert!(!ar.is_hashless_pair && ar.row_size == 32);
        let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g.partitioning = Partitioning { prior_bits: 0, bits: 10 };
        g.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 64,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut oracle: HashMap<(i64, i64), (i64, i64)> = HashMap::new();
        let mut ka = Vec::with_capacity(total);
        let mut kb = Vec::with_capacity(total);
        let mut vv = Vec::with_capacity(total);
        for i in 0..total as i64 {
            let (a, b) = if i % 5 < 3 {
                (i % 16, (i % 32) * 3)
            } else {
                (100_000 + i, 200_000 + i)
            };
            let v = (i % 500) - 200;
            ka.push(a);
            kb.push(b);
            vv.push(v);
            let e = oracle.entry((a, b)).or_insert((0, 0));
            e.0 += 1;
            e.1 += v;
        }
        for off in (0..total).step_by(512) {
            let end = (off + 512).min(total);
            let cols = [
                fixed_col(&ka[off..end], SqlType::LONG),
                fixed_col(&kb[off..end], SqlType::LONG),
                fixed_col(&vv[off..end], SqlType::LONG),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d.push(&g, &input) }.unwrap();
        }
        assert!(d.is_evicting() && d.evicting_is_frozen() == Some(true));
        assert!(
            d.spilled_arg_info().1,
            "ArgHashedPair32 must use 32B arg_swwc"
        );
        g.finish(&mut d).unwrap();
        run_rounds(&g, &spec, &alloc, 4);
        let got = read_all_rows(&g, &spec, &alloc);
        assert_eq!(got.len(), oracle.len());
        for row in &got {
            let a = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
            let b = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
            let c = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
            let s = i64::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!((c, s), oracle[&(a, b)]);
        }
    }

    // Part B: `KeyMode::HashedU32Varchar` with `(IPV4, VARCHAR)` and `(SYMBOL, VARCHAR)` keys
    // across scalar and detected SIMD tiers (inline, >12B, >64B, NULL, empty, multi-byte UTF-8).
    for &(label, u32_ty) in &[
        ("ipv4_varchar", SqlType::IPV4),
        ("symbol_varchar", SqlType::SYMBOL),
    ] {
        let mut rng = StdRng::seed_from_u64(0x73_000B);
        let calls = [
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &[(2, SqlType::LONG)], SqlType::LONG, None),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, u32_ty), (1, SqlType::VARCHAR)], &calls, &alloc).unwrap(),
            &alloc,
        );
        type PairBytesKey = (Option<Vec<u8>>, Option<Vec<u8>>);
        let mut oracle: HashMap<PairBytesKey, (i64, i64)> = HashMap::new();
        let mut rows_vec: Vec<Vec<Option<Vec<u8>>>> = Vec::with_capacity(4_000);
        for i in 0..4_000i32 {
            let g_idx = i % 320;
            let k0: Option<Vec<u8>> = if u32_ty == SqlType::SYMBOL {
                match g_idx % 8 {
                    0 => None, // NULL SYMBOL (-1)
                    _ => Some(
                        format!("sym_{g_idx:04}")
                            .encode_utf16()
                            .flat_map(u16::to_le_bytes)
                            .collect(),
                    ),
                }
            } else {
                match g_idx % 8 {
                    0 => Some(0u32.to_le_bytes().to_vec()), // NULL IPV4 (0.0.0.0)
                    1 => Some(1u32.to_le_bytes().to_vec()),
                    2 => Some(u32::MAX.to_le_bytes().to_vec()),
                    _ => Some(((g_idx as u32) * 7 + 11).to_le_bytes().to_vec()),
                }
            };
            let k1: Option<Vec<u8>> = match g_idx % 6 {
                0 => None,
                1 => Some(Vec::new()),
                2 => Some(format!("s{g_idx}").into_bytes()),
                3 => Some(format!("mid_u32_varchar_{g_idx:04}").into_bytes()),
                4 => Some(
                    format!(
                        "https://example.org/u32_varchar/long_path_crossing_64_bytes_cacheline/id={g_idx:05}/end"
                    )
                    .into_bytes(),
                ),
                _ => Some(format!("utf8_🚀_αβγ_{g_idx:04}_padded_for_simd_u8x32_check").into_bytes()),
            };
            let v = i64::from((i % 200) - 100);
            let e = oracle.entry((k0.clone(), k1.clone())).or_insert((0, 0));
            e.0 += 1;
            e.1 += v;
            rows_vec.push(vec![k0, k1, Some(v.to_le_bytes().to_vec())]);
        }
        let rel = Relation::new(
            vec![u32_ty, SqlType::VARCHAR, SqlType::LONG],
            rows_vec,
            1,
            &mut rng,
        );
        for &isa in Isa::ALL {
            if !isa.is_supported() {
                continue;
            }
            let tier = Tier::new(isa).unwrap();
            let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
            g.partitioning = Partitioning { prior_bits: 0, bits: 4 };
            g.limits = Limits {
                run_groups: 16,
                watched_groups: 32,
                max_groups: 32,
                watched_rows: 64,
                skipped_rows: 1 << 20,
                compacted_rows: 1 << 20,
            };
            let mut d = GroupDriver::new_with_tier(Arc::clone(&spec), tier, &alloc).unwrap();
            for chunk in rel.rows.chunks(256) {
                let batch = rel.batch(chunk, &mut rng);
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: chunk.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { d.push(&g, &input) }.unwrap();
            }
            g.finish(&mut d).unwrap();
            run_rounds(&g, &spec, &alloc, 4);
            assert_eq!(g.count().unwrap(), oracle.len(), "{label}/{tier:?}");
            let mut sym_addrs = rel.symbols();
            sym_addrs.truncate(2);
            sym_addrs.extend([0, 0]);
            let mut outputs = Outputs::with_symbols(sym_addrs, &alloc);
            let mut rd = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
            let mut got = Vec::new();
            for p in 0..g.parts().unwrap() {
                rd.begin(p);
                loop {
                    let prog = unsafe { rd.next(&g, outputs.batch()) }.unwrap();
                    got.extend(outputs.take());
                    if prog == Progress::NeedsInput {
                        break;
                    }
                }
            }
            assert_eq!(got.len(), oracle.len(), "{label}/{tier:?}");
            for row in &got {
                let c = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
                let s = i64::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
                assert_eq!(
                    (c, s),
                    oracle[&(row[0].clone(), row[1].clone())],
                    "{label}/{tier:?} mismatch"
                );
            }
        }
    }

    // Part C: Hardened `SwwcBuffer::scatter_*_indexed` rejects stride, partition-count, and
    // row-index mismatches with `Err`, and `StragglerSampler` avoids lockstep on `chunk_len = 61`.
    {
        let p4 = Partitioning { prior_bits: 0, bits: 4 };
        let p5 = Partitioning { prior_bits: 0, bits: 5 };
        let mut swwc = SwwcBuffer::try_new(p4, 8, &alloc).unwrap().unwrap();
        let mut spread = Spread::of_partitions(p4, &alloc).unwrap();
        let mut spilled_bytes = 0usize;
        let hashes = [1u64, 2, 3, 4];
        let words = [10u64, 20, 30, 40];
        let v0 = [100u64, 200, 300, 400];
        // Mismatched stride (16B call on 8B SwwcBuffer) -> Err.
        assert!(swwc
            .scatter_word64_1x8_indexed(
                Tier::detect(),
                p4,
                &hashes,
                &words,
                &v0,
                &[0, 1],
                &mut spread,
                &mut spilled_bytes,
            )
            .is_err());
        // Mismatched partitioning.count() (32 vs 16) -> Err.
        assert!(swwc
            .scatter_word64_0_indexed(
                Tier::detect(),
                p5,
                &hashes,
                &words,
                &[0, 1],
                &mut spread,
                &mut spilled_bytes,
            )
            .is_err());
        // Out-of-bounds row index -> Err.
        assert!(swwc
            .scatter_word64_0_indexed(
                Tier::detect(),
                p4,
                &hashes,
                &words,
                &[0, 4],
                &mut spread,
                &mut spilled_bytes,
            )
            .is_err());
        assert_eq!(spilled_bytes, 0);

        // Straggler guard with `chunk_len = 61` (exact multiple of `SAMPLE_STRIDE = 61`)!
        let calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
            &alloc,
        );
        let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g.partitioning = Partitioning { prior_bits: 0, bits: 10 };
        g.limits = Limits {
            run_groups: 32,
            watched_groups: 64,
            max_groups: 64,
            watched_rows: 128,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut d = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut cold = 500_000i64;
        for _ in 0..40 {
            let mut ks = Vec::with_capacity(61);
            for j in 0..61usize {
                if j % 2 == 0 {
                    ks.push(42);
                } else {
                    ks.push(cold);
                    cold += 1;
                }
            }
            let cols = [fixed_col(&ks, SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: ks.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d.push(&g, &input) }.unwrap();
            if d.is_evicting() {
                break;
            }
        }
        assert!(d.is_evicting());
        // Now push 61-row batches where key 42 sits at 15% (`9 / 61`) of positions, well below the
        // 45% cost-model exit threshold -> straggler guard MUST keep `Pass::Evict` active!
        for _ in 0..700 {
            let mut ks = Vec::with_capacity(61);
            for j in 0..61usize {
                if j % 7 == 0 {
                    ks.push(42);
                } else {
                    ks.push(cold);
                    cold += 1;
                }
            }
            let cols = [fixed_col(&ks, SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: ks.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d.push(&g, &input) }.unwrap();
        }
        assert!(
            d.is_evicting(),
            "StragglerSampler must avoid lockstep on chunk_len=61 and keep Pass::Evict active"
        );
        g.finish(&mut d).unwrap();
        run_rounds(&g, &spec, &alloc, 4);
    }

    drop(alloc);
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
fn w2_evict_branchless_multi_way_tag_collision_and_session_rewarm() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. Fixed-key branchless probe parity with 100% miss burst, 100% hit burst, and ChunkStates
    //    (MIN/MAX alongside COUNT(*)/SUM).
    let calls_sum_min = [
        agg(Function::CountStar, &[], SqlType::LONG, None),
        agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
        agg(Function::Min, &[(1, SqlType::LONG)], SqlType::LONG, None),
    ];
    let spec_chunk = shared_spec(
        GroupSpec::new(&[(0, SqlType::INT)], &calls_sum_min, &alloc).unwrap(),
        &alloc,
    );
    let mut g = Grouping::new(Arc::clone(&spec_chunk), 4, 0, 0, &alloc).unwrap();
    g.partitioning = Partitioning { prior_bits: 0, bits: 6 };
    g.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 64,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let mut d = GroupDriver::new(Arc::clone(&spec_chunk), &alloc).unwrap();
    let mut oracle: HashMap<i32, (i64, i64, i64)> = HashMap::new();
    let total = 24_000usize;
    let mut ks = Vec::with_capacity(total);
    let mut vs = Vec::with_capacity(total);
    for i in 0..total as i32 {
        let k = if (12_000..13_000).contains(&i) {
            5_000_000 + i
        } else if (13_000..14_000).contains(&i) || i % 100 < 65 {
            i % 32
        } else {
            100_000 + i
        };
        let v = i64::from((i % 997) - 498);
        ks.push(k);
        vs.push(v);
        let e = oracle.entry(k).or_insert((0, 0, i64::MAX));
        e.0 += 1;
        e.1 += v;
        e.2 = e.2.min(v);
    }
    for off in (0..total).step_by(512) {
        let end = (off + 512).min(total);
        let cols = [
            fixed_col(&ks[off..end], SqlType::INT),
            fixed_col(&vs[off..end], SqlType::LONG),
        ];
        let input = GroupInput {
            columns: &cols,
            rows: end - off,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { d.push(&g, &input) }.unwrap();
    }
    assert!(d.is_evicting() && d.evicting_is_frozen() == Some(true));
    g.finish(&mut d).unwrap();
    run_rounds(&g, &spec_chunk, &alloc, 4);
    let got = read_all_rows(&g, &spec_chunk, &alloc);
    assert_eq!(got.len(), oracle.len());
    for row in &got {
        let k = i32::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
        let c = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
        let s = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
        let m = i64::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
        assert_eq!((c, s, m), oracle[&k], "key={k}");
    }

    // 2. Session drift re-warm activates after ONLY 1 productive Frozen window (24K rows = 4K
    //    warmup + 20K frozen = 1 full 16K window), instead of staying frozen across phase shifts.
    let count_calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];
    let spec_sess = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG)], &count_calls, &alloc).unwrap(),
        &alloc,
    );
    let mut gs = Grouping::new(Arc::clone(&spec_sess), 4, 0, 0, &alloc).unwrap();
    gs.set_expected_rows_filtered(80_000_000, false);
    gs.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 128,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let mut ds = GroupDriver::new(Arc::clone(&spec_sess), &alloc).unwrap();
    let mut sess_oracle: HashMap<i64, i64> = HashMap::new();
    let push_keys = |drv: &mut GroupDriver, grp: &Grouping, data: &[i64]| {
        for chunk in data.chunks(512) {
            let cols = [fixed_col(chunk, SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: chunk.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { drv.push(grp, &input) }.unwrap();
        }
    };
    let mut s1 = Vec::with_capacity(24_000);
    for i in 0..24_000i64 {
        let k = if i % 10 < 7 { i % 40 } else { 100_000 + i };
        s1.push(k);
        *sess_oracle.entry(k).or_insert(0) += 1;
    }
    push_keys(&mut ds, &gs, &s1);
    assert!(ds.is_evicting() && ds.evicting_is_frozen() == Some(true));
    assert_eq!(ds.evicting_reseed_count(), Some(0));

    let mut s2 = Vec::with_capacity(28_000);
    for i in 0..28_000i64 {
        let k = if i % 10 < 7 {
            2_000_000 + (i % 40)
        } else {
            3_000_000 + i
        };
        s2.push(k);
        *sess_oracle.entry(k).or_insert(0) += 1;
    }
    push_keys(&mut ds, &gs, &s2);
    assert!(ds.is_evicting());
    assert!(
        ds.evicting_reseed_count().unwrap_or(0) >= 1,
        "expected session drift re-warm after 1 productive Frozen window"
    );
    gs.finish(&mut ds).unwrap();
    run_rounds(&gs, &spec_sess, &alloc, 4);
    for row in read_all_rows(&gs, &spec_sess, &alloc) {
        let k = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
        let c = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
        assert_eq!(sess_oracle.get(&k), Some(&c));
    }

    // 3. Deterministic 3-way `(set, evict_tag)` collision on fixed-key `LONG` (`Word64Probe`,
    //    `P::IS_BRANCHLESS_FIXED == true`): `k0` and `k1` occupy two ways of the same set with the
    //    exact same 15-bit tag while `k2` shares that exact `(set, tag)` and is NOT resident,
    //    directly exercising the multi-way collision loop `(match_bits & (match_bits - 1)) != 0`.
    {
        let tag_of = |h: u64| ((h >> 16) as u16) | 1;
        let [k0, k1, k2] = [63_598i64, 155_860i64, 214_933i64];
        let h0 = crate::kernel::hash::hash_word(k0 as u64);
        let h1 = crate::kernel::hash::hash_word(k1 as u64);
        let h2 = crate::kernel::hash::hash_word(k2 as u64);
        let target_set = (h0 as usize) & 2_047;
        assert_eq!((h1 as usize) & 2_047, target_set);
        assert_eq!((h2 as usize) & 2_047, target_set);
        assert_eq!(tag_of(h0), tag_of(h1));
        assert_eq!(tag_of(h0), tag_of(h2));

        let spec_fc = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls_sum_min, &alloc).unwrap(),
            &alloc,
        );
        let mut gfc = Grouping::new(Arc::clone(&spec_fc), 4, 0, 0, &alloc).unwrap();
        gfc.partitioning = Partitioning { prior_bits: 0, bits: 6 };
        gfc.set_expected_rows_filtered(80_000_000, false);
        gfc.limits = g.limits;
        let mut dfc = GroupDriver::new(Arc::clone(&spec_fc), &alloc).unwrap();

        // Pick non-colliding hot and cold filler keys so `target_set` holds ONLY `{k0, k1}`.
        let mut hot_fillers = Vec::with_capacity(32);
        let mut cand = 1i64;
        while hot_fillers.len() < 32 {
            if ((crate::kernel::hash::hash_word(cand as u64) as usize) & 2_047) != target_set
                && cand != k0
                && cand != k1
                && cand != k2
            {
                hot_fillers.push(cand);
            }
            cand += 1;
        }
        let next_cold = |state: &mut i64| -> i64 {
            loop {
                *state += 1;
                let v = *state;
                if ((crate::kernel::hash::hash_word(v as u64) as usize) & 2_047) != target_set
                    && v != k0
                    && v != k1
                    && v != k2
                {
                    return v;
                }
            }
        };

        let mut fc_oracle: HashMap<i64, (i64, i64, i64)> = HashMap::new();
        let mut ks = Vec::with_capacity(512);
        let mut vs = Vec::with_capacity(512);
        let mut cold_cur = 1_000_000i64;
        let mut row_seq = 0usize;

        // Ramp Stage-1 through `EVICT_MIN_SPILLS` with a 70% hot / 30% cold skewed mix
        // (`are_all_new == false` and `is_kept == false`) using non-colliding fillers so `dfc`
        // enters `Pass::Evict` Warmup cleanly before `{k0, k1}`.
        for _ in 0..32 {
            if dfc.is_evicting() {
                break;
            }
            ks.clear();
            vs.clear();
            for _ in 0..512 {
                let k = if row_seq % 10 >= 7 {
                    next_cold(&mut cold_cur)
                } else {
                    hot_fillers[row_seq % hot_fillers.len()]
                };
                let v = ((row_seq as i64) % 401) - 200;
                ks.push(k);
                vs.push(v);
                let e = fc_oracle.entry(k).or_insert((0, 0, i64::MAX));
                e.0 += 1;
                e.1 += v;
                e.2 = e.2.min(v);
                row_seq += 1;
            }
            let cols = [fixed_col(&ks, SqlType::LONG), fixed_col(&vs, SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: ks.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { dfc.push(&gfc, &input) }.unwrap();
        }
        assert!(
            dfc.is_evicting(),
            "fixed-key collision driver must enter Pass::Evict"
        );

        // Warmup (`WARMUP_ROWS = 4096`): admit `k0` and `k1` repeatedly (never `k2`!) plus hot fillers.
        for _ in 0..10 {
            ks.clear();
            vs.clear();
            for _ in 0..512 {
                let k = match row_seq % 16 {
                    0 => k0,
                    1 => k1,
                    2..=13 => hot_fillers[row_seq % hot_fillers.len()],
                    _ => next_cold(&mut cold_cur),
                };
                let v = ((row_seq as i64) % 401) - 200;
                ks.push(k);
                vs.push(v);
                let e = fc_oracle.entry(k).or_insert((0, 0, i64::MAX));
                e.0 += 1;
                e.1 += v;
                e.2 = e.2.min(v);
                row_seq += 1;
            }
            let cols = [fixed_col(&ks, SqlType::LONG), fixed_col(&vs, SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: ks.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { dfc.push(&gfc, &input) }.unwrap();
        }
        assert!(
            dfc.is_evicting() && dfc.evicting_is_frozen() == Some(true),
            "fixed-key collision table must freeze after warmup"
        );

        // Frozen phase: hammer `k0` (way 0 hit), `k1` (way 1 hit via multi-way loop), and
        // `k2` (same set & tag, non-resident miss via multi-way loop).
        ks.clear();
        vs.clear();
        for i in 0..4_096usize {
            let k = match i % 10 {
                0 | 1 => k0,
                2 | 3 => k1,
                4 => k2,
                _ => hot_fillers[i % hot_fillers.len()],
            };
            let v = ((i as i64) % 701) - 350;
            ks.push(k);
            vs.push(v);
            let e = fc_oracle.entry(k).or_insert((0, 0, i64::MAX));
            e.0 += 1;
            e.1 += v;
            e.2 = e.2.min(v);
        }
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
            unsafe { dfc.push(&gfc, &input) }.unwrap();
        }
        assert!(
            dfc.is_evicting() && dfc.evicting_is_frozen() == Some(true),
            "fixed-key collision table must stay frozen during collision probes"
        );
        gfc.finish(&mut dfc).unwrap();
        run_rounds(&gfc, &spec_fc, &alloc, 4);
        let got_fc = read_all_rows(&gfc, &spec_fc, &alloc);
        assert_eq!(got_fc.len(), fc_oracle.len());
        let mut saw = [false; 3];
        for row in &got_fc {
            let k = i64::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
            let c = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
            let s = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
            let m = i64::from_le_bytes(row[3].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!((c, s, m), fc_oracle[&k], "fixed collision key={k}");
            if k == k0 {
                saw[0] = true;
            } else if k == k1 {
                saw[1] = true;
            } else if k == k2 {
                saw[2] = true;
            }
        }
        assert_eq!(saw, [true, true, true]);
    }

    // 4. Deterministic 3-way `(set, evict_tag)` collision on out-of-line `VARCHAR` (`TextProbe`,
    //    `P::IS_BRANCHLESS_FIXED == false`, exercising `CAND_MULTI_BIT` in Pass 2).
    {
        let tag_of = |h: u64| ((h >> 16) as u16) | 1;
        let format_20 = |buf: &mut [u8; 20], mut id: u32| {
            buf[..13].copy_from_slice(b"coll_payload_");
            for pos in (13..20).rev() {
                buf[pos] = b'0' + (id % 10) as u8;
                id /= 10;
            }
        };
        let mut seen: HashMap<u32, (u32, u32)> = HashMap::with_capacity(262_144);
        let mut buf = [0u8; 20];
        let mut triple_ids = None;
        for id in 0u32..5_000_000 {
            format_20(&mut buf, id);
            let h = crate::kernel::key_columns::hash_utf8(&buf);
            let bucket = ((h as u32) & 2_047) | ((tag_of(h) as u32) << 11);
            match seen.entry(bucket) {
                std::collections::hash_map::Entry::Vacant(v) => {
                    v.insert((id, u32::MAX));
                }
                std::collections::hash_map::Entry::Occupied(mut o) => {
                    let (a, b) = *o.get();
                    if b == u32::MAX {
                        o.insert((a, id));
                    } else {
                        triple_ids = Some([a, b, id]);
                        break;
                    }
                }
            }
        }
        let [id0, id1, id2] = triple_ids.expect("must find 3-way VARCHAR (set, tag) collision");
        let make_bytes = |id: u32| -> Vec<u8> {
            let mut b = [0u8; 20];
            format_20(&mut b, id);
            b.to_vec()
        };
        let [s0, s1, s2] = [make_bytes(id0), make_bytes(id1), make_bytes(id2)];
        let hv0 = crate::kernel::key_columns::hash_utf8(&s0);
        let hv1 = crate::kernel::key_columns::hash_utf8(&s1);
        let hv2 = crate::kernel::key_columns::hash_utf8(&s2);
        let target_set = (hv0 as usize) & 2_047;
        assert_eq!((hv1 as usize) & 2_047, target_set);
        assert_eq!((hv2 as usize) & 2_047, target_set);
        assert_eq!(tag_of(hv0), tag_of(hv1));
        assert_eq!(tag_of(hv0), tag_of(hv2));

        let vc_calls = [
            agg(Function::CountStar, &[], SqlType::LONG, None),
            agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
        ];
        let spec_vc = shared_spec(
            GroupSpec::new(&[(0, SqlType::VARCHAR)], &vc_calls, &alloc).unwrap(),
            &alloc,
        );
        let mut gvc = Grouping::new(Arc::clone(&spec_vc), 4, 0, 0, &alloc).unwrap();
        gvc.partitioning = Partitioning { prior_bits: 0, bits: 6 };
        gvc.set_expected_rows_filtered(80_000_000, false);
        gvc.limits = g.limits;
        let mut dvc = GroupDriver::new(Arc::clone(&spec_vc), &alloc).unwrap();

        let mut hot_vc: Vec<Vec<u8>> = Vec::with_capacity(32);
        let mut fid = 0u32;
        while hot_vc.len() < 32 {
            let s = format!("hot_filler_str_{fid:05}").into_bytes();
            fid += 1;
            if ((crate::kernel::key_columns::hash_utf8(&s) as usize) & 2_047) != target_set {
                hot_vc.push(s);
            }
        }
        let mut cold_fid = 0u32;
        let mut next_cold_vc = || -> Vec<u8> {
            loop {
                let s = format!("cold_filler_str_{cold_fid:06}").into_bytes();
                cold_fid += 1;
                if ((crate::kernel::key_columns::hash_utf8(&s) as usize) & 2_047) != target_set {
                    return s;
                }
            }
        };

        let mut vc_oracle: HashMap<Option<Vec<u8>>, (i64, i64)> = HashMap::new();
        let mut rng = StdRng::seed_from_u64(0xC011_1510);
        let mut vc_seq = 0usize;
        for _ in 0..32 {
            if dvc.is_evicting() {
                break;
            }
            let mut batch_rows: Vec<Row> = Vec::with_capacity(512);
            for _ in 0..512 {
                let s = if vc_seq % 10 >= 7 {
                    next_cold_vc()
                } else {
                    hot_vc[vc_seq % hot_vc.len()].clone()
                };
                let v = ((vc_seq as i64) % 199) - 99;
                let e = vc_oracle.entry(Some(s.clone())).or_insert((0, 0));
                e.0 += 1;
                e.1 += v;
                batch_rows.push(vec![Some(s), Some(v.to_le_bytes().to_vec())]);
                vc_seq += 1;
            }
            let rel = Relation::new(
                vec![SqlType::VARCHAR, SqlType::LONG],
                batch_rows,
                1,
                &mut rng,
            );
            let batch = rel.batch(&rel.rows, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: rel.rows.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { dvc.push(&gvc, &input) }.unwrap();
        }
        assert!(
            dvc.is_evicting(),
            "VARCHAR collision driver must enter Pass::Evict"
        );

        let mut warm_rows: Vec<Row> = Vec::with_capacity(5_120);
        for _ in 0..5_120usize {
            let s = match vc_seq % 16 {
                0 => s0.clone(),
                1 => s1.clone(),
                2..=13 => hot_vc[vc_seq % hot_vc.len()].clone(),
                _ => next_cold_vc(),
            };
            let v = ((vc_seq as i64) % 199) - 99;
            let e = vc_oracle.entry(Some(s.clone())).or_insert((0, 0));
            e.0 += 1;
            e.1 += v;
            warm_rows.push(vec![Some(s), Some(v.to_le_bytes().to_vec())]);
            vc_seq += 1;
        }
        let rel_warm = Relation::new(
            vec![SqlType::VARCHAR, SqlType::LONG],
            warm_rows,
            1,
            &mut rng,
        );
        for chunk in rel_warm.rows.chunks(512) {
            let batch = rel_warm.batch(chunk, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: chunk.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { dvc.push(&gvc, &input) }.unwrap();
        }
        assert!(
            dvc.is_evicting() && dvc.evicting_is_frozen() == Some(true),
            "VARCHAR collision table must freeze after warmup"
        );

        let mut probe_rows: Vec<Row> = Vec::with_capacity(4_096);
        for i in 0..4_096usize {
            let s = match i % 10 {
                0 | 1 => s0.clone(),
                2 | 3 => s1.clone(),
                4 => s2.clone(),
                _ => hot_vc[i % hot_vc.len()].clone(),
            };
            let v = ((i as i64) % 307) - 150;
            let e = vc_oracle.entry(Some(s.clone())).or_insert((0, 0));
            e.0 += 1;
            e.1 += v;
            probe_rows.push(vec![Some(s), Some(v.to_le_bytes().to_vec())]);
        }
        let rel_probe = Relation::new(
            vec![SqlType::VARCHAR, SqlType::LONG],
            probe_rows,
            1,
            &mut rng,
        );
        for chunk in rel_probe.rows.chunks(512) {
            let batch = rel_probe.batch(chunk, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: chunk.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { dvc.push(&gvc, &input) }.unwrap();
        }
        assert!(
            dvc.is_evicting() && dvc.evicting_is_frozen() == Some(true),
            "VARCHAR collision table must stay frozen during collision probes"
        );
        gvc.finish(&mut dvc).unwrap();
        run_rounds(&gvc, &spec_vc, &alloc, 4);
        let got_vc = read_all_rows(&gvc, &spec_vc, &alloc);
        assert_eq!(got_vc.len(), vc_oracle.len());
        let mut saw_vc = [false; 3];
        for row in &got_vc {
            let c = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
            let s = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(vc_oracle.get(&row[0]), Some(&(c, s)));
            if row[0].as_deref() == Some(s0.as_slice()) {
                saw_vc[0] = true;
            } else if row[0].as_deref() == Some(s1.as_slice()) {
                saw_vc[1] = true;
            } else if row[0].as_deref() == Some(s2.as_slice()) {
                saw_vc[2] = true;
            }
        }
        assert_eq!(saw_vc, [true, true, true]);
    }

    drop((d, g, ds, gs, spec_chunk, spec_sess, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn w2_hash_state_width_min_ratio_cross_driver_skip_and_solo_lead() {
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
    let spec_int_cnt = GroupSpec::new(&[(0, SqlType::INT)], &c_star, &alloc).unwrap();
    let spec_int_sum = GroupSpec::new(&[(0, SqlType::INT)], &c_sum, &alloc).unwrap();
    let spec_int_two = GroupSpec::new(&[(0, SqlType::INT)], &c_two, &alloc).unwrap();
    let spec_int_four = GroupSpec::new(&[(0, SqlType::INT)], &c_four, &alloc).unwrap();
    assert_eq!(min_ratio_for(&spec_int_cnt, true), 2);
    assert_eq!(min_ratio_for(&spec_int_sum, true), 2);
    assert_eq!(min_ratio_for(&spec_int_two, true), 6);
    assert_eq!(min_ratio_for(&spec_int_four, true), 8);

    let spec_long_cnt = GroupSpec::new(&[(0, SqlType::LONG)], &c_star, &alloc).unwrap();
    let spec_long_sum = GroupSpec::new(&[(0, SqlType::LONG)], &c_sum, &alloc).unwrap();
    let spec_long_two = GroupSpec::new(&[(0, SqlType::LONG)], &c_two, &alloc).unwrap();
    let spec_long_four = GroupSpec::new(&[(0, SqlType::LONG)], &c_four, &alloc).unwrap();
    assert_eq!(min_ratio_for(&spec_long_cnt, false), 5);
    assert_eq!(min_ratio_for(&spec_long_sum, false), 10);
    assert_eq!(min_ratio_for(&spec_long_two, false), 12);
    assert!(min_ratio_for(&spec_long_four, false) >= 15);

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

    // 3. Solo-lead high-card deferral (`<= 1.5M`, native fixed key, plain GROUP BY) and
    //    automatic spill-on-fanout when a 2nd driver joins.
    {
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::INT)], &c_sum, &alloc).unwrap(),
            &alloc,
        );
        let g_solo = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g_solo.set_expected_rows(300_000);
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let ks: Vec<i32> = (0..40_000i32).collect();
        let vs: Vec<i64> = (0..40_000i64).map(|x| x * 3 + 1).collect();
        for off in (0..ks.len()).step_by(2_048) {
            let end = (off + 2_048).min(ks.len());
            let cols = [
                fixed_col(&ks[off..end], SqlType::INT),
                fixed_col(&vs[off..end], SqlType::LONG),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: end - off,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d0.push(&g_solo, &input) }.unwrap();
        }
        assert!(
            !d0.is_skipping(),
            "solo lead driver must stay in local table"
        );
        assert_eq!(
            g_solo.bypassed_rows(),
            1,
            "solo lead must signal high cardinality to DriverSegment before finish"
        );
        g_solo.finish(&mut d0).unwrap();
        assert_eq!(
            g_solo.bypassed_rows(),
            0,
            "post-finish bypassed_rows must report exact bypassed count (0)"
        );
        run_rounds(&g_solo, &spec, &alloc, 4);
        assert_eq!(g_solo.count().unwrap(), ks.len());

        // If Driver 1 joins after Driver 0 deferred, Driver 0 spills into Pass::Skip on its next
        // batch and Driver 1 bypasses immediately from batch 0.
        let g_fan = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        g_fan.set_expected_rows(300_000);
        let mut f0 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        let mut f1 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
        for off in (0..32_768usize).step_by(2_048) {
            let end = off + 2_048;
            let cols = [
                fixed_col(&ks[off..end], SqlType::INT),
                fixed_col(&vs[off..end], SqlType::LONG),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: 2_048,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { f0.push(&g_fan, &input) }.unwrap();
        }
        assert!(!f0.is_skipping());
        let k1: Vec<i32> = (100_000..104_096i32).collect();
        let v1: Vec<i64> = vec![7; k1.len()];
        let cols1 = [fixed_col(&k1, SqlType::INT), fixed_col(&v1, SqlType::LONG)];
        unsafe {
            f1.push(
                &g_fan,
                &GroupInput {
                    columns: &cols1,
                    rows: k1.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        assert!(f1.is_skipping());
        assert_eq!(f1.bypassed_rows(), k1.len());
        let cols0_tail = [
            fixed_col(&ks[32_768..34_816], SqlType::INT),
            fixed_col(&vs[32_768..34_816], SqlType::LONG),
        ];
        unsafe {
            f0.push(
                &g_fan,
                &GroupInput {
                    columns: &cols0_tail,
                    rows: 2_048,
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        assert!(f0.is_skipping());
        g_fan.finish(&mut f0).unwrap();
        g_fan.finish(&mut f1).unwrap();
        run_rounds(&g_fan, &spec, &alloc, 4);
        assert_eq!(g_fan.count().unwrap(), 34_816 + k1.len());
    }

    drop((
        spec_int_cnt,
        spec_int_sum,
        spec_int_two,
        spec_int_four,
        spec_long_cnt,
        spec_long_sum,
        spec_long_two,
        spec_long_four,
        alloc,
    ));
    assert_eq!(tas.rss_mem_used(), 0);
}
