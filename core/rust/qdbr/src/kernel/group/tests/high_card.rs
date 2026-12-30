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
use crate::kernel::group::evict::EvictingTable;
use crate::kernel::group::hash::Limits;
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
                let _ = EvictingTable::try_new(&spec, 4, &alloc);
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
    let (_, hits, _, evictions) = driver.evicting_stats().unwrap();
    assert!(hits > 40_000, "expected high hot-key hit count, got {hits}");
    assert!(
        evictions > 20_000,
        "expected heavy per-slot evictions, got {evictions}"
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
    assert!(EvictingTable::try_new(&gspec, 4, &alloc).unwrap().is_none());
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
        // QuestDB GROUP BY keys compare floating-point bits directly (`-0.0` distinct from `+0.0`,
        // matching legacy record sinks); verify exact parity against both bitwise oracle AND a
        // non-evicting reference `Grouping`.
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
            let bits = f.to_bits();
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
