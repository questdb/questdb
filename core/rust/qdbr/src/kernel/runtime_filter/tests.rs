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

use super::bloom::{
    ExactBitset, WordBloom, MAX_BLOOM_KEYS, PREFETCH_THRESHOLD_BYTES, SMALL_BITSET_DISTANCE,
};
use super::minmax::{
    i128_to_decimal128, micro_to_exact_nano, nano_to_exact_micro, utf16_bytes_to_canonical_utf8,
    ExactValues, MinMax, MinMaxKind, MAX_EXACT_VALUES, MAX_MICRO_FOR_NANO, MIN_MICRO_FOR_NANO,
};
use super::probe::{self, ProbeScratch};
use super::symbol::{self, ProbeSymbolCache, TIER1_MAX_SYMBOLS};
use super::{
    are_key_types_compatible, compute_distinct_keys, FilterData, FilterPartial, FilterState,
    JoinBuildPlan, RuntimeFilter, RuntimeFilterKeySpec, RuntimeFilterSpec, BUILD_HINT_HAS_PRUNING,
    BUILD_HINT_MINMAX_ONLY,
};
use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator, TestAllocatorState};
use crate::kernel::dictionary::{Dictionary as SharedDictionary, Interner};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{CellError, ErrorKind};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::output::Lifetime;
use crate::kernel::expr::symbols::{Symbols, SymbolsDesc, FLAG_UNIQUE, NO_GENERATION};
use crate::kernel::expr::tests::layouts::{utf16, Column};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::fixtures::{breach_everywhere, Dictionary};
use crate::kernel::hash::hash_word;
use crate::kernel::held::shared;
use crate::kernel::join::{
    Build, BuildDriver, EitherBuild, EitherBuildDriver, EitherProbe, EitherSpec, Extension,
    JoinKind, KeyColumn, SpecParts,
};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::pipeline::{Pipeline, Sizing, Step, Use};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{Field, RowBatch, RowRun};
use crate::kernel::simd::{Isa, KeyRange, Tier, Words, CHUNK};
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::HashSet;
use std::sync::Arc;
use std::thread;

// =============================================================================
// Helpers
// =============================================================================

fn single_spec(ty: SqlType, is_null_equal: bool, alloc: &QdbAllocator) -> RuntimeFilterSpec {
    RuntimeFilterSpec::new(&[RuntimeFilterKeySpec { ty, is_null_equal }], alloc).unwrap()
}

fn fixed_desc<T>(ty: SqlType, slice: &[T]) -> ColumnDesc {
    ColumnDesc {
        layout: layout::FIXED,
        ty: ty.code(),
        data: slice.as_ptr() as u64,
        data_size: std::mem::size_of_val(slice) as u64,
        identity_start: 0,
        identity_step: 1,
        ..ColumnDesc::default()
    }
}

fn probe_single_desc(
    rf: &RuntimeFilter,
    desc: ColumnDesc,
    rows: usize,
    input_sel: Option<&[u32]>,
    alloc: &QdbAllocator,
) -> KernelResult<Vec<u32>> {
    let cap = input_sel.map_or(rows, |s| s.len());
    let mut out = vec![0u32; cap];
    let mut scratch = ProbeScratch::new(alloc);
    let n = unsafe { rf.probe_batch(&[desc], &[0], rows, input_sel, &mut out, &mut scratch) }?;
    out.truncate(n);
    Ok(out)
}

/// Builds a single-key `JoinBuild` with an attached `RuntimeFilter` from one or more build
/// columns (key column 0 + optional extra columns) and runs the full merge loop!
#[allow(clippy::too_many_arguments)]
fn run_join_build_with_filters(
    kind: JoinKind,
    keys: &[KeyColumn],
    build_descs: &[ColumnDesc],
    build_rows: usize,
    build_symbols: &[u64],
    filters: &[(Arc<RuntimeFilter, QdbAllocator>, Vec<usize>)],
    drivers: usize,
    alloc: &QdbAllocator,
) -> KernelResult<(Arc<JoinSpecAlias, QdbAllocator>, Build)> {
    let spec = shared(
        crate::kernel::join::JoinSpec::new(
            SpecParts {
                kind,
                keys,
                stored: &[],
                output: &[],
                deferred: None,
                residual: None,
                extension: Extension::ByKeys,
                is_counting: false,
                extremes: None,
            },
            alloc,
        )?,
        alloc,
    )?;
    let build = Build::new(Arc::clone(&spec), build_rows as u64, 0, alloc)?;
    for (rf, indices) in filters {
        build.attach_runtime_filter(Arc::clone(rf), indices)?;
    }
    let mut driver = BuildDriver::new(Arc::clone(&spec), alloc)?;
    let lasting = vec![0u8; build_descs.len()];
    if build_rows > 0 {
        let ok = unsafe { driver.push(build.partitioning(), build_descs, build_rows, &lasting) }?;
        assert!(ok, "build driver failed unexpectedly");
    }
    build.finish(&mut driver)?;

    loop {
        let tasks = unsafe { build.next_round(build_symbols, drivers) }?;
        if tasks == 0 {
            break;
        }
        if drivers <= 1 || tasks == 1 {
            for t in 0..tasks {
                build.merge(&mut driver, t)?;
            }
        } else {
            // Run merge tasks concurrently across threads to exercise atomic paths!
            let build_ref = &build;
            let spec_ref = &spec;
            thread::scope(|s| -> KernelResult<()> {
                let mut handles = Vec::new();
                for t in 0..tasks {
                    let a = alloc.clone();
                    handles.push(s.spawn(move || -> KernelResult<()> {
                        let mut d = BuildDriver::new(Arc::clone(spec_ref), &a)?;
                        build_ref.merge(&mut d, t)
                    }));
                }
                for h in handles {
                    h.join().unwrap()?;
                }
                Ok(())
            })?;
        }
    }
    Ok((spec, build))
}

type JoinSpecAlias = crate::kernel::join::JoinSpec;

// =============================================================================
// 1. The Bloom probe, and SIMD bit-for-bit parity tests (NEON / AVX2 / SSE2 / AVX-512 vs Scalar)
// =============================================================================

/// A probe finds a key exactly when the word of the key has all its bits. What these are tells a
/// filter that holds the key alone.
#[test]
fn a_bloom_probe_tells_whether_the_word_of_a_key_has_its_bits() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    // of 4 words, of some, and so many that a probe prefetches them
    for key_count in [0usize, 10, 1_000, 300_000] {
        let mut bloom = WordBloom::try_new(key_count, &alloc).unwrap();
        assert_eq!(
            bloom.needs_prefetch(),
            bloom.bytes() > PREFETCH_THRESHOLD_BYTES
        );
        assert_eq!(bloom.needs_prefetch(), key_count == 300_000);
        assert_eq!(bloom.words().as_ptr() as usize % 64, 0);
        // the first keys share the lower or the upper half of their hashes with others, and the
        // last patterns lie at the end of the list
        let mut hashes: Vec<u64> = (0..300).map(|_| rng.random()).collect();
        for at in 0..40 {
            hashes[at] = hashes[at + 40] & 0xFFFF_FFFF | hashes[at] & !0xFFFF_FFFF;
            hashes[at + 80] = hashes[at + 40] & !0xFFFF_FFFF | (0xFFFu64 - at as u64);
        }
        let own_bits = |hash: u64| {
            let mut alone = WordBloom::try_new(key_count, &alloc).unwrap();
            alone.insert_hash(hash);
            let at = (hash >> 32) as usize % alone.words().len();
            let bits = alone.words()[at];
            assert_eq!(bits.count_ones(), 6, "{hash:#x}");
            assert_eq!(
                alone.words().iter().filter(|&&word| word != 0).count(),
                1,
                "{hash:#x}"
            );
            (at, bits)
        };
        let bits: Vec<(usize, u64)> = hashes.iter().map(|&hash| own_bits(hash)).collect();
        let inserted: Vec<u64> = hashes.iter().copied().step_by(3).collect();
        bloom.insert_hashes(&inserted);
        // and bits of no key, all but one of them in some words
        for at in 0..bloom.words().len().min(64) {
            let noise = rng.random::<u64>() | rng.random::<u64>();
            // SAFETY: the word is there.
            unsafe { *(bloom.words().as_ptr() as *mut u64).add(at) |= noise };
        }
        let is_hit: Vec<bool> = bits
            .iter()
            .map(|&(at, bits)| bloom.words()[at] & bits == bits)
            .collect();
        assert!(is_hit.iter().step_by(3).all(|&is_hit| is_hit));
        assert!(key_count < 1_000 || is_hit.iter().any(|&is_hit| !is_hit));
        for (&hash, &is_hit) in hashes.iter().zip(&is_hit) {
            assert_eq!(bloom.probe_hash(hash), is_hit, "{hash:#x}");
        }
        // with no hashes behind the word, some, and enough for all prefetches
        for behind in [0, 1, 15, 16, 17, 100] {
            for len in 0..=64 {
                let from = rng.random_range(0..100);
                let mut expected = 0;
                for (row, &is_hit) in is_hit[from..from + len].iter().enumerate() {
                    expected |= (is_hit as u64) << row;
                }
                let hits = bloom.probe_word(&hashes[from..from + len + behind], len);
                assert_eq!(
                    hits, expected,
                    "{key_count} keys, {len} and {behind} hashes"
                );
            }
        }
        // a word ends with the hashes
        assert_eq!(bloom.probe_word(&hashes[3..4], 64), is_hit[3] as u64);
    }
    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn simd_full_probe_batch_matches_scalar_across_all_tiers() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Wide sparse LONG values to force WordBloom (>65,536 range).
    let mut build_vals: Vec<i64> = (0..5_000).map(|i| i * 1_000_003 - 500_000_000).collect();
    build_vals.push(nulls::LONG);

    let mut probe_vals = Vec::with_capacity(2_500);
    for i in 0..2_500 {
        probe_vals.push(match i % 5 {
            0 => build_vals[i % build_vals.len()],
            1 => nulls::LONG,
            2 => build_vals[0] - 100, // below min
            3 => {
                *build_vals
                    .iter()
                    .filter(|&&v| v != nulls::LONG)
                    .max()
                    .unwrap()
                    + 100
            } // above max
            _ => rng.random_range(-500_000_000..5_000_000_000),
        });
    }

    let scalar = Tier::new(Isa::Scalar).unwrap();
    let rf_scalar =
        RuntimeFilter::with_tier(single_spec(SqlType::LONG, true, &alloc), scalar, &alloc);
    rf_scalar.build_from_i64_values(&build_vals).unwrap();
    assert_eq!(rf_scalar.state(), FilterState::Ready);
    assert!(rf_scalar.stats().bloom_bytes > 0);
    let expected = probe_single_desc(
        &rf_scalar,
        fixed_desc(SqlType::LONG, &probe_vals),
        probe_vals.len(),
        None,
        &alloc,
    )
    .unwrap();

    for &isa in Isa::ALL {
        if !isa.is_supported() {
            continue;
        }
        let tier = Tier::new(isa).unwrap();
        let rf = RuntimeFilter::with_tier(single_spec(SqlType::LONG, true, &alloc), tier, &alloc);
        rf.build_from_i64_values(&build_vals).unwrap();
        let got = probe_single_desc(
            &rf,
            fixed_desc(SqlType::LONG, &probe_vals),
            probe_vals.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(got, expected, "probe_batch mismatch on tier {:?}", isa);
    }
}

// =============================================================================
// 2. Bloom FPP, ExactBitset, ExactValues, Atomic insert & OR-merge boundaries
// =============================================================================

#[test]
fn bloom_fpp_alignment_max_keys_and_merge_parity() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    assert!(WordBloom::words_for_keys(MAX_BLOOM_KEYS).is_some());
    assert!(WordBloom::words_for_keys(MAX_BLOOM_KEYS + 1).is_none());

    // Verify FPP at 13 bits/key is around 1% (well under 2%) over 50k misses, 0 false negatives.
    let n = 10_000u64;
    let mut bloom = WordBloom::try_new(n as usize, &alloc).unwrap();
    for k in 0..n {
        bloom.insert_hash(hash_word(k));
    }
    // 0 false negatives
    for k in 0..n {
        let m = bloom.probe_word(&[hash_word(k)], 1);
        assert_eq!(m, 1, "false negative for key {k}");
    }
    // Count false positives over 50,000 disjoint keys
    let mut fp = 0usize;
    let misses = 50_000u64;
    for k in n..(n + misses) {
        let m = bloom.probe_word(&[hash_word(k)], 1);
        if m == 1 {
            fp += 1;
        }
    }
    let fpp = fp as f64 / misses as f64;
    assert!(
        fpp < 0.02,
        "unexpectedly high FPP: {fpp:.4} ({fp}/{misses})"
    );

    // Atomic insertion & OR-merge produce bit-identical blocks to single-threaded insertion.
    let bloom_atomic = WordBloom::try_new(n as usize, &alloc).unwrap();
    let mut bloom_a = WordBloom::try_new(n as usize, &alloc).unwrap();
    let mut bloom_b = WordBloom::try_new(n as usize, &alloc).unwrap();
    for k in 0..n {
        let h = hash_word(k);
        bloom_atomic.insert_hash_atomic(h);
        if k % 2 == 0 {
            bloom_a.insert_hash(h);
        } else {
            bloom_b.insert_hash(h);
        }
    }
    assert!(bloom_a.merge_from(&bloom_b));
    assert_eq!(bloom_atomic.words(), bloom.words());
    assert_eq!(bloom_a.words(), bloom.words());

    // Check prefetch threshold triggers for >256 KiB.
    let big = WordBloom::try_new(200_000, &alloc).unwrap();
    assert!(big.bytes() > PREFETCH_THRESHOLD_BYTES);
    assert!(big.needs_prefetch());
    drop(big);
    drop(bloom);
    drop(bloom_atomic);
    drop(bloom_a);
    drop(bloom_b);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// An exact bitset serves the keys that lie close to each other for their number: it takes at
/// most eight times the bytes of their Bloom filter, and never more than the largest of these.
#[test]
fn an_exact_bitset_takes_at_most_eight_times_the_bytes_of_a_bloom_filter() {
    let large = ExactBitset::large_bitset_bytes();
    let cap_for = |bloom_bytes: usize| (bloom_bytes * 8).min(large).max(bloom_bytes) as u64 * 8;
    for (rows, bits) in [
        (2, 65_537u64), // always
        (100_000, cap_for(32_768 * 8)),
        (1_000_000, cap_for(2 * 1024 * 1024)),
        (4_000_000, cap_for(8 * 1024 * 1024)),
        (MAX_BLOOM_KEYS, 16 * 1024 * 1024 * 8),
        (MAX_BLOOM_KEYS + 1, 16 * 1024 * 1024 * 8),
    ] {
        assert!(ExactBitset::is_dense(bits - 1, rows), "{rows} rows");
        assert!(!ExactBitset::is_dense(bits, rows), "{rows} rows");
    }

    // a build of one key in 119: 8_329_882 bits, and a Bloom filter would have 16_384 words
    let tas = TestAllocatorState::new().with_memory_tracker();
    let alloc = tas.allocator();
    let build: Vec<i64> = (0..70_000i64).map(|i| i * 119 - 1_000_000).collect();
    let probe: Vec<i64> = build
        .iter()
        .flat_map(|&key| [key - 1, key, key + 1])
        .collect();
    let hits: Vec<u32> = (0..70_000).map(|i| 3 * i + 1).collect();
    let keys = [KeyColumn {
        ty: SqlType::LONG,
        build: 0,
        probe: 0,
        is_null_equal: false,
    }];
    // without the memory for the bitset, a filter still gets the smaller Bloom filter
    let budgets = [(usize::MAX, 130_155 * 8, 0), (200_000, 0, 16_384 * 8)];
    for (drivers, (budget, bitset_bytes, bloom_bytes)) in [1usize, 4]
        .into_iter()
        .flat_map(|n| budgets.map(|b| (n, b)))
    {
        let limited = TestAllocatorState::new().with_memory_tracker();
        limited.set_tracker_limit(budget);
        let spec = single_spec(SqlType::LONG, false, &alloc);
        let rf = shared(RuntimeFilter::new(spec, &limited.allocator()), &alloc).unwrap();
        run_join_build_with_filters(
            JoinKind::INNER,
            &keys,
            &[fixed_desc(SqlType::LONG, &build)],
            build.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            drivers,
            &alloc,
        )
        .unwrap();
        let stats = rf.stats();
        assert_eq!(stats.state, FilterState::Ready as i32);
        assert_eq!(
            (stats.bitset_bytes, stats.bloom_bytes),
            (bitset_bytes, bloom_bytes)
        );
        assert_eq!(stats.distinct_keys, 70_000);
        assert!(take_last_alloc_error().is_none());
        let desc = fixed_desc(SqlType::LONG, &probe);
        let kept = probe_single_desc(&rf, desc, probe.len(), None, &alloc).unwrap();
        if bitset_bytes > 0 {
            assert_eq!(kept, hits);
        } else {
            assert!(hits.iter().all(|row| kept.binary_search(row).is_ok()));
            assert!(kept.len() < 80_000, "{} rows of 70_000 kept", kept.len());
        }
        drop(rf);
        assert_eq!(limited.rss_mem_used(), 0);
    }
}

#[test]
fn exact_bitset_and_exact_values_boundaries() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Distance == 65_536 -> ExactBitset (0% FPP, bloom_bytes == 0).
    let rf_exact = RuntimeFilter::new(single_spec(SqlType::INT, true, &alloc), &alloc);
    rf_exact
        .build_from_i64_values(&[100, 100 + SMALL_BITSET_DISTANCE as i64])
        .unwrap();
    let st = rf_exact.stats();
    assert_eq!(st.state, FilterState::Ready as i32);
    assert!(st.bitset_bytes > 0);
    assert_eq!(st.bloom_bytes, 0);
    assert_eq!(st.exact_value_count, 2);
    // Probe every integer in [99, 100 + 65_536 + 1] -> exact 0% FPP!
    let probe: Vec<i32> = (99..=(101 + SMALL_BITSET_DISTANCE as i32)).collect();
    let got = probe_single_desc(
        &rf_exact,
        fixed_desc(SqlType::INT, &probe),
        probe.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert_eq!(got, vec![1, 1 + SMALL_BITSET_DISTANCE as u32]);

    // Distance == 65_537 -> WordBloom for two keys (bitset_bytes == 0, bloom_bytes > 0).
    let rf_bloom = RuntimeFilter::new(single_spec(SqlType::INT, true, &alloc), &alloc);
    rf_bloom
        .build_from_i64_values(&[100, 100 + SMALL_BITSET_DISTANCE as i64 + 1])
        .unwrap();
    let st2 = rf_bloom.stats();
    assert_eq!(st2.state, FilterState::Ready as i32);
    assert_eq!(st2.bitset_bytes, 0);
    assert!(st2.bloom_bytes > 0);

    // ExactValues boundary: 64 distinct stays valid, 65th overflows and frees buffer.
    let mut ev = ExactValues::new(8, &alloc);
    for i in 0..MAX_EXACT_VALUES as i64 {
        ev.insert_fixed(&i.to_le_bytes());
    }
    assert!(ev.is_valid());
    assert_eq!(ev.count(), MAX_EXACT_VALUES);
    // Re-inserting an existing value does NOT overflow!
    ev.insert_fixed(&0i64.to_le_bytes());
    assert!(ev.is_valid());
    assert_eq!(ev.count(), MAX_EXACT_VALUES);
    // 65th distinct value overflows and drops buffer cleanly.
    ev.insert_fixed(&(MAX_EXACT_VALUES as i64).to_le_bytes());
    assert!(!ev.is_valid());
    assert_eq!(ev.count(), 0);
    assert!(ev.data().is_empty());

    drop(ev);
    drop(rf_exact);
    drop(rf_bloom);
    assert_eq!(tas.rss_mem_used(), 0);
}

// =============================================================================
// 3. Exhaustive type coverage (ALL QuestDB types + NULLs + cross-type probes)
// =============================================================================

#[test]
fn all_numeric_special_and_non_nullable_types_zero_false_negatives() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // --- BOOLEAN (non-nullable) ---
    {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::BOOLEAN, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_col = vec![1u8, 1u8];
        let key = [KeyColumn {
            ty: SqlType::BOOLEAN,
            build: 0,
            probe: 0,
            is_null_equal: true,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(SqlType::BOOLEAN, &build_col)],
            build_col.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let probe = vec![0u8, 1u8, 0u8, 1u8];
        let out = probe_single_desc(
            &rf,
            fixed_desc(SqlType::BOOLEAN, &probe),
            probe.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(out, vec![1, 3]);
    }

    // --- BYTE (non-nullable: i8::MIN == -128 MUST match, NOT treated as NULL!) ---
    {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::BYTE, false, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_col = vec![i8::MIN, 0i8, i8::MAX];
        let key = [KeyColumn {
            ty: SqlType::BYTE,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(SqlType::BYTE, &build_col)],
            build_col.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.stats().has_null, 0);
        let probe = vec![i8::MIN, i8::MIN + 1, -1, 0, 1, i8::MAX];
        let out = probe_single_desc(
            &rf,
            fixed_desc(SqlType::BYTE, &probe),
            probe.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(out, vec![0, 3, 5]);
    }

    // --- SHORT (non-nullable: i16::MIN == -32768 MUST match!) ---
    {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::SHORT, false, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_col = vec![i16::MIN, -1i16, i16::MAX];
        let key = [KeyColumn {
            ty: SqlType::SHORT,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(SqlType::SHORT, &build_col)],
            build_col.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.stats().has_null, 0);
        let probe = vec![i16::MIN, i16::MIN + 1, -1, 0, i16::MAX];
        let out = probe_single_desc(
            &rf,
            fixed_desc(SqlType::SHORT, &probe),
            probe.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(out, vec![0, 2, 4]);
    }

    // --- CHAR (0 = NULL, unsigned 1..=65535) ---
    for is_null_equal in [true, false] {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::CHAR, is_null_equal, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_col = vec![0u16, 1u16, b'Z' as u16, 0xFFFFu16];
        let key = [KeyColumn {
            ty: SqlType::CHAR,
            build: 0,
            probe: 0,
            is_null_equal,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(SqlType::CHAR, &build_col)],
            build_col.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(
            rf.minmax().unwrap().1,
            &MinMax::Unsigned32 { min: 1, max: 0xFFFF }
        );
        let probe = vec![0u16, 1u16, 2u16, b'Z' as u16, 0xFFFEu16, 0xFFFFu16];
        let out = probe_single_desc(
            &rf,
            fixed_desc(SqlType::CHAR, &probe),
            probe.len(),
            None,
            &alloc,
        )
        .unwrap();
        if is_null_equal {
            assert_eq!(out, vec![0, 1, 3, 5]);
        } else {
            assert_eq!(out, vec![1, 3, 5]);
        }
    }

    // --- IPV4 (0 = NULL, unsigned bounds > i32::MAX!) ---
    {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::IPV4, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_col = vec![0u32, 0x0A00_0001u32, 0xC0A8_0101u32, 0xFFFF_FFFFu32];
        let key = [KeyColumn {
            ty: SqlType::IPV4,
            build: 0,
            probe: 0,
            is_null_equal: true,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(SqlType::IPV4, &build_col)],
            build_col.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(
            rf.minmax().unwrap(),
            (
                true,
                &MinMax::Unsigned32 { min: 0x0A00_0001, max: 0xFFFF_FFFF }
            )
        );
        let probe = vec![
            0u32,
            1u32,
            0x0A00_0001,
            0x8000_0000,
            0xC0A8_0101,
            0xFFFF_FFFF,
        ];
        let out = probe_single_desc(
            &rf,
            fixed_desc(SqlType::IPV4, &probe),
            probe.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert!(
            out.contains(&0),
            "NULL IPv4 must pass when is_null_equal && has_null"
        );
        assert!(
            !out.contains(&1),
            "1 < min must be pruned by unsigned MinMax"
        );
        assert!(out.contains(&2));
        assert!(out.contains(&4));
        assert!(out.contains(&5));
    }

    // --- FLOAT & DOUBLE (NaN = NULL, +/-Inf, -0.0 vs +0.0 bitwise distinct) ---
    {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::DOUBLE, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_col = vec![-0.0f64, 42.5f64, f64::INFINITY, f64::NAN];
        let key = [KeyColumn {
            ty: SqlType::DOUBLE,
            build: 0,
            probe: 0,
            is_null_equal: true,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(SqlType::DOUBLE, &build_col)],
            build_col.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(
            rf.minmax().unwrap(),
            (
                true,
                &MinMax::Float64 {
                    min: -0.0,
                    max: 42.5,
                    has_finite: true,
                    has_neg_inf: false,
                    has_pos_inf: true,
                }
            )
        );
        let probe = vec![
            -0.0f64,
            0.0f64,
            42.5f64,
            100.0f64,
            f64::NEG_INFINITY,
            f64::INFINITY,
            f64::NAN,
            f64::MIN_POSITIVE,
        ];
        let out = probe_single_desc(
            &rf,
            fixed_desc(SqlType::DOUBLE, &probe),
            probe.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert!(out.contains(&0), "-0.0 must pass");
        assert!(out.contains(&2), "42.5 must pass");
        assert!(!out.contains(&3), "100.0 > max must be pruned");
        assert!(
            !out.contains(&4),
            "-Inf must be pruned when has_neg_inf == false"
        );
        assert!(out.contains(&5), "+Inf must pass when has_pos_inf == true");
        assert!(
            out.contains(&6),
            "NaN must pass when is_null_equal && has_null"
        );
    }
    {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::FLOAT, false, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_col = vec![f32::NEG_INFINITY, -1.5f32, 3.25f32, f32::NAN];
        let key = [KeyColumn {
            ty: SqlType::FLOAT,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(SqlType::FLOAT, &build_col)],
            build_col.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let probe = vec![
            f32::NEG_INFINITY,
            -1.5f32,
            3.25f32,
            f32::INFINITY,
            f32::NAN,
            9.0f32,
        ];
        let out = probe_single_desc(
            &rf,
            fixed_desc(SqlType::FLOAT, &probe),
            probe.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(out, vec![0, 1, 2]);
    }

    // --- DECIMAL8 / 16 / 32 / 64 / 128 (incl. COMPACT!) / 256 (incl. COMPACT!) ---
    {
        let d8 = SqlType::decimal_in(crate::kernel::expr::types::tag::DECIMAL8, 2, 1);
        let rf = shared(
            RuntimeFilter::new(single_spec(d8, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_col = vec![i8::MIN, -120i8, 120i8];
        let key = [KeyColumn { ty: d8, build: 0, probe: 0, is_null_equal: true }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(d8, &build_col)],
            build_col.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(
            rf.minmax().unwrap(),
            (true, &MinMax::Signed64 { min: -120, max: 120 })
        );
        let probe = vec![i8::MIN, -125, -120, 0, 120, 125];
        let out =
            probe_single_desc(&rf, fixed_desc(d8, &probe), probe.len(), None, &alloc).unwrap();
        assert!(out.contains(&0) && out.contains(&2) && out.contains(&4));
        assert!(!out.contains(&1) && !out.contains(&5));
    }
    {
        let d16 = SqlType::decimal_in(crate::kernel::expr::types::tag::DECIMAL16, 4, 2);
        let rf = shared(
            RuntimeFilter::new(single_spec(d16, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_col = vec![i16::MIN, -500i16, 500i16];
        let key = [KeyColumn { ty: d16, build: 0, probe: 0, is_null_equal: true }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(d16, &build_col)],
            build_col.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(
            rf.minmax().unwrap(),
            (true, &MinMax::Signed64 { min: -500, max: 500 })
        );
        let probe = vec![i16::MIN, -501, -500, 500, 501];
        let out =
            probe_single_desc(&rf, fixed_desc(d16, &probe), probe.len(), None, &alloc).unwrap();
        assert!(out.contains(&0) && out.contains(&2) && out.contains(&3));
        assert!(!out.contains(&1) && !out.contains(&4));
    }
    {
        let d32 = SqlType::decimal_in(crate::kernel::expr::types::tag::DECIMAL32, 9, 2);
        let rf = shared(
            RuntimeFilter::new(single_spec(d32, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_col = vec![i32::MIN, -100_000i32, 100_000i32];
        let key = [KeyColumn { ty: d32, build: 0, probe: 0, is_null_equal: true }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(d32, &build_col)],
            build_col.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(
            rf.minmax().unwrap(),
            (true, &MinMax::Signed64 { min: -100_000, max: 100_000 })
        );
        let probe = vec![i32::MIN, -100_001, -100_000, 100_000, 100_001];
        let out =
            probe_single_desc(&rf, fixed_desc(d32, &probe), probe.len(), None, &alloc).unwrap();
        assert!(out.contains(&0) && out.contains(&2) && out.contains(&3));
        assert!(!out.contains(&1) && !out.contains(&4));
    }
    {
        let d128 = SqlType::decimal_in(crate::kernel::expr::types::tag::DECIMAL128, 30, 6);
        let rf = shared(
            RuntimeFilter::new(single_spec(d128, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_vals: Vec<[u64; 2]> = vec![
            i128_to_decimal128(i128::MIN),
            i128_to_decimal128(-500),
            i128_to_decimal128(1_000_000_000_000_000_000_000i128),
        ];
        let key = [KeyColumn { ty: d128, build: 0, probe: 0, is_null_equal: true }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(d128, &build_vals)],
            build_vals.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(
            rf.minmax().unwrap(),
            (
                true,
                &MinMax::Signed128 { min: -500, max: 1_000_000_000_000_000_000_000i128 }
            )
        );
        // Probe with full layout::FIXED
        let probe_fixed = vec![
            i128_to_decimal128(i128::MIN),
            i128_to_decimal128(-501),
            i128_to_decimal128(-500),
            i128_to_decimal128(1_000_000_000_000_000_000_000i128),
            i128_to_decimal128(1_000_000_000_000_000_000_001i128),
        ];
        let out = probe_single_desc(
            &rf,
            fixed_desc(d128, &probe_fixed),
            probe_fixed.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(out, vec![0, 2, 3]);
        // Probe with layout::COMPACT (64-bit i64 storage!)
        let compact_vals = vec![i64::MIN, -501i64, -500i64, 42i64];
        let compact_desc = ColumnDesc {
            layout: layout::COMPACT,
            ty: d128.code(),
            data: compact_vals.as_ptr() as u64,
            data_size: std::mem::size_of_val(compact_vals.as_slice()) as u64,
            identity_start: 0,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let out_c = probe_single_desc(&rf, compact_desc, compact_vals.len(), None, &alloc).unwrap();
        assert!(out_c.contains(&0) && !out_c.contains(&1) && out_c.contains(&2));
    }
    {
        let d256 = SqlType::decimal_in(crate::kernel::expr::types::tag::DECIMAL256, 50, 6);
        let rf = shared(
            RuntimeFilter::new(single_spec(d256, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let null_256 = [i64::MIN as u64, 0, 0, 0];
        let neg_256 = [u64::MAX, u64::MAX, u64::MAX, (-50i64) as u64]; // -50
        let pos_256 = [0u64, 0, 1, 7]; // huge positive
        let build_vals = vec![null_256, neg_256, pos_256];
        let key = [KeyColumn { ty: d256, build: 0, probe: 0, is_null_equal: true }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(d256, &build_vals)],
            build_vals.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(
            rf.minmax().unwrap(),
            (true, &MinMax::Signed256 { min: neg_256, max: pos_256 })
        );
        let below = [u64::MAX, u64::MAX, u64::MAX, (-51i64) as u64];
        let above = [0u64, 0, 1, 8];
        let probe = vec![null_256, below, neg_256, pos_256, above];
        let out =
            probe_single_desc(&rf, fixed_desc(d256, &probe), probe.len(), None, &alloc).unwrap();
        assert_eq!(out, vec![0, 2, 3]);
    }

    // --- UUID / LONG128 / LONG256 / GEOHASH ---
    {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::UUID, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let null_uuid = [i64::MIN as u64, i64::MIN as u64];
        let u1 = [10u64, 1u64]; // (hi=1, lo=10)
        let u2 = [5u64, 99u64]; // (hi=99, lo=5)
        let build_vals = vec![null_uuid, u1, u2];
        let key = [KeyColumn {
            ty: SqlType::UUID,
            build: 0,
            probe: 0,
            is_null_equal: true,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(SqlType::UUID, &build_vals)],
            build_vals.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(
            rf.minmax().unwrap(),
            (
                true,
                &MinMax::Unsigned128 { min_hi: 1, min_lo: 10, max_hi: 99, max_lo: 5 }
            )
        );
        let probe = vec![null_uuid, [9, 1], u1, u2, [6, 99]];
        let out = probe_single_desc(
            &rf,
            fixed_desc(SqlType::UUID, &probe),
            probe.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(out, vec![0, 2, 3]);
    }
    {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::LONG256, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let null_256 = [i64::MIN as u64; 4];
        let v1 = [1u64, 2, 3, 4];
        let v2 = [9u64, 8, 7, 6];
        let build_vals = vec![null_256, v1, v2];
        let key = [KeyColumn {
            ty: SqlType::LONG256,
            build: 0,
            probe: 0,
            is_null_equal: true,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(SqlType::LONG256, &build_vals)],
            build_vals.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.minmax().unwrap().1, &MinMax::None);
        let probe = vec![null_256, v1, v2, [42, 42, 42, 42]];
        let out = probe_single_desc(
            &rf,
            fixed_desc(SqlType::LONG256, &probe),
            probe.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert!(out.contains(&0) && out.contains(&1) && out.contains(&2));
    }
    for (geo_ty, null_v, v1) in [
        (SqlType::geohash(5), -1i64, 17i64),
        (SqlType::geohash(12), -1i64, 2000i64),
        (SqlType::geohash(25), -1i64, 1_000_000i64),
        (SqlType::geohash(50), -1i64, 1_000_000_000_000i64),
    ] {
        let rf = shared(
            RuntimeFilter::new(single_spec(geo_ty, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let key = [KeyColumn {
            ty: geo_ty,
            build: 0,
            probe: 0,
            is_null_equal: true,
        }];
        let w = geo_ty.fixed_width().unwrap();
        let build_bytes: Vec<Option<Vec<u8>>> = [null_v, v1]
            .iter()
            .map(|v| Some(v.to_le_bytes()[..w].to_vec()))
            .collect();
        let build_col = Column::fixed(geo_ty, &build_bytes);
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[build_col.desc()],
            2,
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let probe_bytes: Vec<Option<Vec<u8>>> = [null_v, v1, 99999i64]
            .iter()
            .map(|v| Some(v.to_le_bytes()[..w].to_vec()))
            .collect();
        let probe_col = Column::fixed(geo_ty, &probe_bytes);
        let out = probe_single_desc(&rf, probe_col.desc(), 3, None, &alloc).unwrap();
        assert!(
            out.contains(&0) && out.contains(&1),
            "geo {geo_ty} missed valid key"
        );
    }

    // --- BINARY & ARRAY ---
    {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::BINARY, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let bcol = Column::binary(&[None, Some(b"".to_vec()), Some(b"\x01\x02\xFF".to_vec())]);
        let key = [KeyColumn {
            ty: SqlType::BINARY,
            build: 0,
            probe: 0,
            is_null_equal: true,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[bcol.desc()],
            3,
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let pcol = Column::binary(&[
            None,
            Some(b"".to_vec()),
            Some(b"\x01\x02\xFF".to_vec()),
            Some(b"nope".to_vec()),
        ]);
        let out = probe_single_desc(&rf, pcol.desc(), 4, None, &alloc).unwrap();
        assert!(out.contains(&0) && out.contains(&1) && out.contains(&2));
    }
    {
        let arr_ty = SqlType::double_array(1);
        let rf = shared(
            RuntimeFilter::new(single_spec(arr_ty, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let bcol = Column::arrays(&[None, Some(vec![1.0, 2.5]), Some(vec![])], arr_ty);
        let key = [KeyColumn {
            ty: arr_ty,
            build: 0,
            probe: 0,
            is_null_equal: true,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[bcol.desc()],
            3,
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let pcol = Column::arrays(
            &[None, Some(vec![1.0, 2.5]), Some(vec![]), Some(vec![9.0])],
            arr_ty,
        );
        let out = probe_single_desc(&rf, pcol.desc(), 4, None, &alloc).unwrap();
        assert!(out.contains(&0) && out.contains(&1) && out.contains(&2));
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn cross_precision_timestamp_and_widened_signed_int_probes() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. TIMESTAMP_MICRO filter probed by TIMESTAMP_NANO column.
    let rf_micro = RuntimeFilter::new(single_spec(SqlType::TIMESTAMP_MICRO, true, &alloc), &alloc);
    let micros = vec![
        nulls::LONG,
        -1_000_000i64,
        0,
        5_000,
        MAX_MICRO_FOR_NANO + 50,
    ];
    rf_micro.build_from_i64_values(&micros).unwrap();
    assert_eq!(
        rf_micro.minmax().unwrap().1,
        &MinMax::Signed64 { min: -1_000_000, max: MAX_MICRO_FOR_NANO + 50 }
    );

    let probe_nanos = vec![
        nulls::LONG,       // 0: NULL -> pass
        -1_000_000_000i64, // 1: exact -1_000_000 us -> pass
        -1_000_000_001i64, // 2: non-exact ns -> MUST fail!
        0,                 // 3: exact 0 us -> pass
        1,                 // 4: 1 ns (not multiple of 1000) -> MUST fail!
        5_000_000,         // 5: exact 5_000 us -> pass
        5_000_500,         // 6: non-exact -> MUST fail!
        7_000_000,         // 7: exact 7_000 us (not in build) -> fail (bitset/bloom)
    ];
    let out = probe_single_desc(
        &rf_micro,
        fixed_desc(SqlType::TIMESTAMP_NANO, &probe_nanos),
        probe_nanos.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert!(out.contains(&0) && out.contains(&1) && out.contains(&3) && out.contains(&5));
    assert!(!out.contains(&2) && !out.contains(&4) && !out.contains(&6));

    // Verify exact conversion helpers directly across boundaries.
    assert_eq!(nano_to_exact_micro(nulls::LONG), None);
    assert_eq!(nano_to_exact_micro(1_000), Some(1));
    assert_eq!(nano_to_exact_micro(-1_000), Some(-1));
    assert_eq!(nano_to_exact_micro(-999), None);
    assert_eq!(micro_to_exact_nano(nulls::LONG), None);
    assert_eq!(micro_to_exact_nano(MAX_MICRO_FOR_NANO + 1), None);
    assert_eq!(micro_to_exact_nano(MIN_MICRO_FOR_NANO - 1), None);
    assert_eq!(
        micro_to_exact_nano(MAX_MICRO_FOR_NANO),
        Some(MAX_MICRO_FOR_NANO * 1_000)
    );

    // 2. TIMESTAMP_NANO filter probed by TIMESTAMP_MICRO column.
    let rf_nano = RuntimeFilter::new(single_spec(SqlType::TIMESTAMP_NANO, false, &alloc), &alloc);
    rf_nano
        .build_from_i64_values(&[-2_000_000, 0, 12_345_000, 12_345_678])
        .unwrap();
    let probe_micros = vec![
        nulls::LONG,            // 0: NULL (is_null_equal=false) -> fail
        -2_000,                 // 1: exact -> pass
        0,                      // 2: exact -> pass
        12_345,                 // 3: exact -> pass
        MAX_MICRO_FOR_NANO + 1, // 4: overflows nano -> MUST fail!
        MIN_MICRO_FOR_NANO - 1, // 5: underflows nano -> MUST fail!
    ];
    let out2 = probe_single_desc(
        &rf_nano,
        fixed_desc(SqlType::TIMESTAMP_MICRO, &probe_micros),
        probe_micros.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert_eq!(out2, vec![1, 2, 3]);

    // 3. Widened signed-int probes: BYTE / SHORT / INT probing LONG filter!
    let rf_long = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_long
        .build_from_i64_values(&[nulls::LONG, -128, 42, 30_000, 10_000_000_000])
        .unwrap();
    // INT probe (INT_NULL maps to LONG_NULL!)
    let probe_i32 = vec![nulls::INT, -128, 0, 42, 30_000, i32::MAX];
    let out_i32 = probe_single_desc(
        &rf_long,
        fixed_desc(SqlType::INT, &probe_i32),
        probe_i32.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert!(
        out_i32.contains(&0)
            && out_i32.contains(&1)
            && out_i32.contains(&3)
            && out_i32.contains(&4)
    );
    // BYTE probe (-128 is NOT NULL, must match -128!)
    let probe_i8 = vec![i8::MIN, 0, 42, i8::MAX];
    let out_i8 = probe_single_desc(
        &rf_long,
        fixed_desc(SqlType::BYTE, &probe_i8),
        probe_i8.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert!(out_i8.contains(&0) && out_i8.contains(&2));
    // Disjoint LONG range [10^10, 10^11] probed by INT (only INT_NULL passes when has_null && is_null_equal!)
    let rf_huge = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_huge
        .build_from_i64_values(&[nulls::LONG, 10_000_000_000, 20_000_000_000])
        .unwrap();
    assert_eq!(
        rf_huge.minmax().unwrap().1,
        &MinMax::Signed64 { min: 10_000_000_000, max: 20_000_000_000 }
    );
    let out_disjoint = probe_single_desc(
        &rf_huge,
        fixed_desc(SqlType::INT, &probe_i32),
        probe_i32.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert_eq!(out_disjoint, vec![0]);

    drop(rf_micro);
    drop(rf_nano);
    drop(rf_long);
    drop(rf_huge);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn text_types_utf8_prefix_truncation_surrogates_and_cross_text_probes() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Verify >64-byte string prefix truncation soundness (zero false negatives!).
    let long_a = format!("{}A", "x".repeat(64));
    let long_b = format!("{}Z", "x".repeat(64));
    let long_mid = format!("{}M", "x".repeat(64));
    let exact_64 = "x".repeat(64);
    let emoji = "\u{1F600}\u{4E2D}\u{00E9}".to_string();

    // Build on VARCHAR with >64 distinct keys to exercise TextPrefix + WordBloom (not only ExactValues).
    let mut build_texts: Vec<Option<Vec<u8>>> = vec![
        None,
        Some(Vec::new()), // empty string "" != NULL!
        Some(emoji.as_bytes().to_vec()),
        Some(long_a.as_bytes().to_vec()),
        Some(long_b.as_bytes().to_vec()),
    ];
    for i in 0..80 {
        build_texts.push(Some(format!("k_{i:03}").into_bytes()));
    }
    let bcol = Column::varchar(&build_texts);
    let rf = shared(
        RuntimeFilter::new(single_spec(SqlType::VARCHAR, true, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    let key = [KeyColumn {
        ty: SqlType::VARCHAR,
        build: 0,
        probe: 0,
        is_null_equal: true,
    }];
    run_join_build_with_filters(
        JoinKind::INNER,
        &key,
        &[bcol.desc()],
        build_texts.len(),
        &[0],
        &[(Arc::clone(&rf), vec![0])],
        1,
        &alloc,
    )
    .unwrap();
    assert_eq!(
        rf.stats().exact_value_count,
        0,
        ">64 distinct texts overflows ExactValues"
    );
    assert!(rf.stats().bloom_bytes > 0);
    assert_eq!(rf.minmax().unwrap().1.kind(), MinMaxKind::TextPrefix);

    // Probe with VARCHAR, VARCHAR_SLICE, AND STRING (cross-text UTF-16 -> canonical UTF-8!).
    let probe_items: Vec<Option<&str>> = vec![
        None,
        Some(""),
        Some(&emoji),
        Some(&long_a),
        Some(&long_b),
        Some(&exact_64),
        Some(&long_mid),
        Some("k_042"),
        Some("zzzz_above_max"),
    ];
    let p_varchar = Column::varchar(
        &probe_items
            .iter()
            .map(|s| s.map(|t| t.as_bytes().to_vec()))
            .collect::<Vec<_>>(),
    );
    let p_slice = Column::slices(
        &probe_items
            .iter()
            .map(|s| s.map(|t| t.as_bytes().to_vec()))
            .collect::<Vec<_>>(),
    );
    let p_string = Column::strings(&probe_items.iter().map(|s| s.map(utf16)).collect::<Vec<_>>());

    let out_v = probe_single_desc(&rf, p_varchar.desc(), probe_items.len(), None, &alloc).unwrap();
    let out_sl = probe_single_desc(&rf, p_slice.desc(), probe_items.len(), None, &alloc).unwrap();
    let out_st = probe_single_desc(&rf, p_string.desc(), probe_items.len(), None, &alloc).unwrap();
    assert_eq!(
        out_v, out_sl,
        "VARCHAR and VARCHAR_SLICE must agree bit-for-bit"
    );
    assert_eq!(out_v, out_st, "VARCHAR and STRING must agree bit-for-bit");
    for must_pass in [0u32, 1, 2, 3, 4, 7] {
        assert!(out_v.contains(&must_pass), "missing row {must_pass}");
    }
    assert!(
        !out_v.contains(&8),
        "above-max string must be pruned by TextPrefix"
    );

    // Unpaired UTF-16 surrogate round-trip stability check.
    let unpaired_hi: [u8; 4] = [0x00, 0xD8, b'a', 0x00]; // 0xD800 followed by 'a'
    let mut buf1 = AcVec::new_in(alloc.clone());
    let mut buf2 = AcVec::new_in(alloc.clone());
    utf16_bytes_to_canonical_utf8(&unpaired_hi, &mut buf1).unwrap();
    utf16_bytes_to_canonical_utf8(&unpaired_hi, &mut buf2).unwrap();
    assert_eq!(&buf1[..], &buf2[..]);
    assert_eq!(buf1.len(), 4);
    drop((buf1, buf2));

    drop(rf);
    assert_eq!(tas.rss_mem_used(), 0);
}

// =============================================================================
// 4. Two-tier SYMBOL acceleration (same dict, Tier 1, Tier 2, unstable, Mapped)
// =============================================================================

#[test]
fn symbol_same_dict_tier1_tier2_unstable_and_mapped() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    let build_dict = Dictionary::new(
        vec![
            utf16("alpha"),
            utf16("beta"),
            utf16("gamma"),
            utf16("delta"),
        ],
        101,
    );
    // Build contains only "alpha" (0), "gamma" (2), and NULL!
    let build_keys = vec![0i32, 2i32, nulls::INT, 0i32];
    let build_desc = ColumnDesc {
        symbols: build_dict.address(),
        ..fixed_desc(SqlType::SYMBOL, &build_keys)
    };
    let rf = shared(
        RuntimeFilter::new(single_spec(SqlType::SYMBOL, true, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    let key = [KeyColumn {
        ty: SqlType::SYMBOL,
        build: 0,
        probe: 0,
        is_null_equal: true,
    }];
    run_join_build_with_filters(
        JoinKind::INNER,
        &key,
        &[build_desc],
        build_keys.len(),
        &[build_dict.address()],
        &[(Arc::clone(&rf), vec![0])],
        1,
        &alloc,
    )
    .unwrap();
    assert_eq!(rf.state(), FilterState::Ready);
    assert_eq!(rf.stats().exact_value_count, 2);

    // 1. Same dictionary fast path (including grown probe dictionary with a new sym_id = 4!).
    let grown_dict = Dictionary::new(
        vec![
            utf16("alpha"),
            utf16("beta"),
            utf16("gamma"),
            utf16("delta"),
            utf16("epsilon"),
        ],
        101,
    );
    let probe_same = vec![0i32, 1, 2, 3, 4, 99, nulls::INT];
    let p_desc_same = ColumnDesc {
        symbols: grown_dict.address(),
        ..fixed_desc(SqlType::SYMBOL, &probe_same)
    };
    let out_same = probe_single_desc(&rf, p_desc_same, probe_same.len(), None, &alloc).unwrap();
    // 0 ("alpha") -> hit, 1 ("beta") -> miss, 2 ("gamma") -> hit, 3 ("delta") -> miss,
    // 4 (newly appended in probe, not in build!) -> miss, 99 (>= probe_count -> NULL) -> hit, NULL -> hit!
    assert_eq!(out_same, vec![0, 2, 5, 6]);

    // 2. Tier 1 different probe dictionary (matching subset).
    let probe_dict_1 = Dictionary::new(vec![utf16("omega"), utf16("gamma"), utf16("alpha")], 202);
    let probe_1 = vec![0i32, 1, 2, nulls::INT];
    let p_desc_1 = ColumnDesc {
        symbols: probe_dict_1.address(),
        ..fixed_desc(SqlType::SYMBOL, &probe_1)
    };
    let out_1 = probe_single_desc(&rf, p_desc_1, probe_1.len(), None, &alloc).unwrap();
    assert_eq!(out_1, vec![1, 2, 3]);

    // 3. Tier 1 completely disjoint probe dictionary -> `all_miss` O(1) short-circuit!
    let rf_no_null = shared(
        RuntimeFilter::new(single_spec(SqlType::SYMBOL, false, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    let key_nn = [KeyColumn {
        ty: SqlType::SYMBOL,
        build: 0,
        probe: 0,
        is_null_equal: false,
    }];
    run_join_build_with_filters(
        JoinKind::INNER,
        &key_nn,
        &[build_desc],
        build_keys.len(),
        &[build_dict.address()],
        &[(Arc::clone(&rf_no_null), vec![0])],
        1,
        &alloc,
    )
    .unwrap();
    let disjoint_dict = Dictionary::new(vec![utf16("foo"), utf16("bar")], 303);
    let p_disjoint = vec![0i32, 1, nulls::INT, 0, 1];
    let out_disjoint = probe_single_desc(
        &rf_no_null,
        ColumnDesc {
            symbols: disjoint_dict.address(),
            ..fixed_desc(SqlType::SYMBOL, &p_disjoint)
        },
        p_disjoint.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert!(out_disjoint.is_empty());

    // 4. Unstable dictionary (`generation == NO_GENERATION`) direct UTF-8 fallback!
    let mut unstable_desc = *probe_dict_1.desc;
    unstable_desc.generation = NO_GENERATION;
    let out_unstable = probe_single_desc(
        &rf,
        ColumnDesc {
            symbols: &raw const unstable_desc as u64,
            ..fixed_desc(SqlType::SYMBOL, &probe_1)
        },
        probe_1.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert_eq!(out_unstable, vec![1, 2, 3]);

    // 5. Tier 2 lazy atomic cache (`> 65_536` probe symbols, tested concurrently!).
    let huge_n = TIER1_MAX_SYMBOLS + 100;
    let mut huge_texts = Vec::with_capacity(huge_n);
    for i in 0..huge_n {
        if i == 10 {
            huge_texts.push(utf16("alpha"));
        } else if i == huge_n - 5 {
            huge_texts.push(utf16("gamma"));
        } else {
            huge_texts.push(utf16(&format!("sym_{i}")));
        }
    }
    let huge_dict = Dictionary::new(huge_texts, 404);
    let p_huge = vec![0i32, 10, 500, (huge_n - 5) as i32, nulls::INT, 10];
    let p_huge_desc = ColumnDesc {
        symbols: huge_dict.address(),
        ..fixed_desc(SqlType::SYMBOL, &p_huge)
    };
    let p_huge_len = p_huge.len();
    thread::scope(|s| {
        let mut hs = Vec::new();
        for _ in 0..4 {
            let rf_ref = &rf;
            let a = alloc.clone();
            hs.push(s.spawn(move || {
                let out = probe_single_desc(rf_ref, p_huge_desc, p_huge_len, None, &a).unwrap();
                assert_eq!(out, vec![1, 3, 4, 5]);
            }));
        }
        for h in hs {
            h.join().unwrap();
        }
    });

    // 6. JoinBuild with `BuildSymbols::Mapped` (> 4,096 distinct build symbols + SymbolMapDesc).
    let mapped_n = 5_000usize;
    let mapped_texts: Vec<Vec<u8>> = (0..mapped_n).map(|i| utf16(&format!("m_{i:05}"))).collect();
    let mapped_dict = Dictionary::new(mapped_texts, 505);
    let mapped_keys: Vec<i32> = (0..mapped_n as i32).collect();
    let mapped_desc = ColumnDesc {
        symbols: mapped_dict.address(),
        ..fixed_desc(SqlType::SYMBOL, &mapped_keys)
    };
    let rf_mapped = shared(
        RuntimeFilter::new(single_spec(SqlType::SYMBOL, true, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    let spec_m = shared(
        crate::kernel::join::JoinSpec::new(
            SpecParts {
                kind: JoinKind::INNER,
                keys: &[KeyColumn {
                    ty: SqlType::SYMBOL,
                    build: 0,
                    probe: 0,
                    is_null_equal: true,
                }],
                stored: &[],
                output: &[],
                deferred: None,
                residual: None,
                extension: Extension::ByKeys,
                is_counting: false,
                extremes: None,
            },
            &alloc,
        )
        .unwrap(),
        &alloc,
    )
    .unwrap();
    let build_m = Build::new(Arc::clone(&spec_m), mapped_n as u64, 0, &alloc).unwrap();
    build_m
        .attach_runtime_filter(Arc::clone(&rf_mapped), &[0])
        .unwrap();
    let mut drv_m = BuildDriver::new(Arc::clone(&spec_m), &alloc).unwrap();
    assert!(unsafe { drv_m.push(build_m.partitioning(), &[mapped_desc], mapped_n, &[0]) }.unwrap());
    build_m.finish(&mut drv_m).unwrap();
    let sym_map = [mapped_dict.map()];
    loop {
        let tasks =
            unsafe { build_m.next_round_with_maps(&[mapped_dict.address()], &sym_map, 1) }.unwrap();
        if tasks == 0 {
            break;
        }
        for t in 0..tasks {
            build_m.merge(&mut drv_m, t).unwrap();
        }
    }
    assert_eq!(rf_mapped.state(), FilterState::Ready);
    assert_eq!(rf_mapped.stats().distinct_keys, mapped_n as u64);
    let probe_m = vec![0i32, 2500, 4999];
    let out_m = probe_single_desc(
        &rf_mapped,
        ColumnDesc {
            symbols: mapped_dict.address(),
            ..fixed_desc(SqlType::SYMBOL, &probe_m)
        },
        probe_m.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert_eq!(out_m, vec![0, 1, 2]);

    drop(build_m);
    drop(drv_m);
    drop(spec_m);
    drop(rf_mapped);
    drop(rf_no_null);
    drop(rf);
    assert_eq!(tas.rss_mem_used(), 0);
}

// =============================================================================
// 5. Composite keys (2-key & 3-key), states, mappings, chaining, cell errors
// =============================================================================

#[test]
fn composite_keys_2_and_3_columns_with_nulls_and_different_symbol_dicts() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    let build_dict = Dictionary::new(vec![utf16("us"), utf16("eu"), utf16("apac")], 11);
    let probe_dict = Dictionary::new(vec![utf16("apac"), utf16("us"), utf16("latam")], 22);

    // 3-key composite join: (INT, SYMBOL, DOUBLE)
    let b_int = vec![10i32, 20, nulls::INT, 30];
    let b_sym = vec![0i32, 2, 1, nulls::INT]; // "us", "apac", "eu", NULL
    let b_dbl = vec![1.5f64, -0.0, 3.0, f64::NAN];
    let b_descs = [
        fixed_desc(SqlType::INT, &b_int),
        ColumnDesc {
            symbols: build_dict.address(),
            ..fixed_desc(SqlType::SYMBOL, &b_sym)
        },
        fixed_desc(SqlType::DOUBLE, &b_dbl),
    ];

    for is_null_equal in [true, false] {
        let keys = [
            KeyColumn {
                ty: SqlType::INT,
                build: 0,
                probe: 0,
                is_null_equal,
            },
            KeyColumn {
                ty: SqlType::SYMBOL,
                build: 1,
                probe: 1,
                is_null_equal,
            },
            KeyColumn {
                ty: SqlType::DOUBLE,
                build: 2,
                probe: 2,
                is_null_equal,
            },
        ];
        let rf_comp = shared(
            RuntimeFilter::new(
                RuntimeFilterSpec::new(
                    &[
                        RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal },
                        RuntimeFilterKeySpec { ty: SqlType::SYMBOL, is_null_equal },
                        RuntimeFilterKeySpec { ty: SqlType::DOUBLE, is_null_equal },
                    ],
                    &alloc,
                )
                .unwrap(),
                &alloc,
            ),
            &alloc,
        )
        .unwrap();
        let rf_single = shared(
            RuntimeFilter::new(single_spec(SqlType::INT, is_null_equal, &alloc), &alloc),
            &alloc,
        )
        .unwrap();

        run_join_build_with_filters(
            JoinKind::INNER,
            &keys,
            &b_descs,
            4,
            &[0, build_dict.address(), 0],
            &[
                (Arc::clone(&rf_comp), vec![0, 1, 2]),
                (Arc::clone(&rf_single), vec![0]),
            ],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf_comp.state(), FilterState::Ready);
        assert_eq!(rf_single.state(), FilterState::Ready);

        // Probe rows:
        // 0: (10, "us", 1.5) -> MATCH
        // 1: (20, "apac", -0.0) -> MATCH
        // 2: (10, "apac", 1.5) -> mismatch (cross-pair not in build)
        // 3: (30, NULL, NaN) -> MATCH iff is_null_equal
        // 4: (20, "latam", -0.0) -> mismatch
        let p_int = vec![10i32, 20, 10, 30, 20];
        let p_sym = vec![1i32, 0, 0, nulls::INT, 2]; // "us", "apac", "apac", NULL, "latam"
        let p_dbl = vec![1.5f64, -0.0, 1.5, f64::NAN, -0.0];
        let p_descs = [
            fixed_desc(SqlType::INT, &p_int),
            ColumnDesc {
                symbols: probe_dict.address(),
                ..fixed_desc(SqlType::SYMBOL, &p_sym)
            },
            fixed_desc(SqlType::DOUBLE, &p_dbl),
        ];
        let mut out = vec![0u32; 5];
        let mut scratch = ProbeScratch::new(&alloc);
        let n =
            unsafe { rf_comp.probe_batch(&p_descs, &[0, 1, 2], 5, None, &mut out, &mut scratch) }
                .unwrap();
        out.truncate(n);
        assert!(
            out.contains(&0) && out.contains(&1),
            "composite missed valid match"
        );
        assert!(
            !out.contains(&2),
            "composite failed to prune cross-pair mismatch"
        );
        assert!(
            !out.contains(&4),
            "composite failed to prune unknown symbol"
        );
        assert_eq!(out.contains(&3), is_null_equal);
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn mappings_selection_chaining_cell_errors_states_and_renew() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Unbuilt filter returns error.
    let rf = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    let data = vec![10i64, 20, 30, 40, 50];
    assert!(probe_single_desc(&rf, fixed_desc(SqlType::LONG, &data), 5, None, &alloc).is_err());

    // Empty filter returns 0, EXCEPT preserves rows with cell errors!
    rf.set_empty().unwrap();
    assert_eq!(rf.state(), FilterState::Empty);
    assert!(
        probe_single_desc(&rf, fixed_desc(SqlType::LONG, &data), 5, None, &alloc)
            .unwrap()
            .is_empty()
    );
    let errs = [CellError {
        row: 2,
        kind: ErrorKind::InconvertibleChar as u16,
        position: 1,
        ..CellError::default()
    }];
    let err_desc = ColumnDesc {
        errors: errs.as_ptr() as u64,
        error_count: 1,
        ..fixed_desc(SqlType::LONG, &data)
    };
    assert_eq!(
        probe_single_desc(&rf, err_desc, 5, None, &alloc).unwrap(),
        vec![2],
        "Empty filter must preserve errored row for error-order fidelity"
    );

    // Bypassed filter passes all rows (with and without input_selection).
    rf.set_bypassed();
    assert_eq!(rf.state(), FilterState::Bypassed);
    assert_eq!(
        probe_single_desc(&rf, fixed_desc(SqlType::LONG, &data), 5, None, &alloc).unwrap(),
        vec![0, 1, 2, 3, 4]
    );
    assert_eq!(
        probe_single_desc(
            &rf,
            fixed_desc(SqlType::LONG, &data),
            5,
            Some(&[1, 3]),
            &alloc
        )
        .unwrap(),
        vec![1, 3]
    );

    // Renew + build with {20, 40}.
    rf.renew_in_place(&mut Excess::new(0));
    assert_eq!(rf.state(), FilterState::Unbuilt);
    rf.build_from_i64_values(&[20, 40]).unwrap();
    assert_eq!(rf.state(), FilterState::Ready);

    // Every ColumnDesc mapping:
    // 1. Reverse stride (`identity_start = 4, identity_step = -1`): logical rows see [50, 40, 30, 20, 10]
    let rev_desc = ColumnDesc {
        identity_start: 4,
        identity_step: -1,
        ..fixed_desc(SqlType::LONG, &data)
    };
    assert_eq!(
        probe_single_desc(&rf, rev_desc, 5, None, &alloc).unwrap(),
        vec![1, 3]
    );

    // 2. Constant (`identity_step = 0, identity_start = 1` -> all 20; `identity_start = 0` -> all 10)
    let const_hit = ColumnDesc {
        identity_start: 1,
        identity_step: 0,
        ..fixed_desc(SqlType::LONG, &data)
    };
    let const_miss = ColumnDesc {
        identity_start: 0,
        identity_step: 0,
        ..fixed_desc(SqlType::LONG, &data)
    };
    assert_eq!(
        probe_single_desc(&rf, const_hit, 4, None, &alloc).unwrap(),
        vec![0, 1, 2, 3]
    );
    assert_eq!(
        probe_single_desc(&rf, const_miss, 4, None, &alloc).unwrap(),
        Vec::<u32>::new()
    );

    // 3. Indexed (`index = [4, 3, 1, 0]` -> sees [50, 40, 20, 10])
    let idx = [4i32, 3, 1, 0];
    let idx_desc = ColumnDesc {
        index: idx.as_ptr() as u64,
        identity_start: 0,
        identity_step: 0,
        ..fixed_desc(SqlType::LONG, &data)
    };
    assert_eq!(
        probe_single_desc(&rf, idx_desc, 4, None, &alloc).unwrap(),
        vec![1, 2]
    );

    // 4. `layout::ABSENT` (nullable LONG -> NULL -> miss; non-nullable BYTE with 0 in filter -> hit!)
    let absent_long = ColumnDesc {
        layout: layout::ABSENT,
        ty: SqlType::LONG.code(),
        ..ColumnDesc::default()
    };
    assert!(probe_single_desc(&rf, absent_long, 4, None, &alloc)
        .unwrap()
        .is_empty());
    let rf_byte = RuntimeFilter::new(single_spec(SqlType::BYTE, false, &alloc), &alloc);
    rf_byte.build_from_i64_values(&[0, 5]).unwrap();
    let absent_byte = ColumnDesc {
        layout: layout::ABSENT,
        ty: SqlType::BYTE.code(),
        ..ColumnDesc::default()
    };
    assert_eq!(
        probe_single_desc(&rf_byte, absent_byte, 3, None, &alloc).unwrap(),
        vec![0, 1, 2]
    );

    // 5. `layout::ROW_ID` (`aux = 20`, no data -> rows see [20, 21, 22, ..., 40])
    let row_id_desc = ColumnDesc {
        layout: layout::ROW_ID,
        ty: SqlType::LONG.code(),
        aux: 20,
        identity_start: 0,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    assert_eq!(
        probe_single_desc(&rf, row_id_desc, 25, None, &alloc).unwrap(),
        vec![0, 20]
    );

    // 6. Chained selection (`input_selection`): Filter 1 keeps {1, 2, 3}, Filter 2 keeps {3} (40).
    let rf2 = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf2.build_from_i64_values(&[30, 40, 50]).unwrap();
    let sel1 = probe_single_desc(&rf, fixed_desc(SqlType::LONG, &data), 5, None, &alloc).unwrap();
    assert_eq!(sel1, vec![1, 3]);
    let sel2 = probe_single_desc(
        &rf2,
        fixed_desc(SqlType::LONG, &data),
        5,
        Some(&sel1),
        &alloc,
    )
    .unwrap();
    assert_eq!(sel2, vec![3]);

    // 7. Cell error preserved on Ready filter even when key value misses!
    assert_eq!(
        probe_single_desc(&rf, err_desc, 5, None, &alloc).unwrap(),
        vec![1, 2, 3],
        "Row 2 carries a CellError so it must survive filtering alongside hits 1 and 3"
    );

    // 8. Null-only build: `is_null_equal = true` -> Ready (only NULL passes); `false` -> Empty!
    let rf_null_eq = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_null_eq
        .build_from_i64_values(&[nulls::LONG, nulls::LONG])
        .unwrap();
    assert_eq!(rf_null_eq.state(), FilterState::Ready);
    assert_eq!(
        probe_single_desc(
            &rf_null_eq,
            fixed_desc(SqlType::LONG, &[1i64, nulls::LONG, 2]),
            3,
            None,
            &alloc
        )
        .unwrap(),
        vec![1]
    );
    let rf_null_ne = RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc);
    rf_null_ne.build_from_i64_values(&[nulls::LONG]).unwrap();
    assert_eq!(rf_null_ne.state(), FilterState::Empty);

    // 9. Renew with Excess::new(usize::MAX) releases all native memory.
    rf.renew_in_place(&mut Excess::new(usize::MAX));
    rf2.renew_in_place(&mut Excess::new(usize::MAX));
    rf_byte.renew_in_place(&mut Excess::new(usize::MAX));
    rf_null_eq.renew_in_place(&mut Excess::new(usize::MAX));
    rf_null_ne.renew_in_place(&mut Excess::new(usize::MAX));
    drop((rf, rf2, rf_byte, rf_null_eq, rf_null_ne));
    assert_eq!(tas.rss_mem_used(), 0);
}

// =============================================================================
// 6. Parquet DictionaryFilter slice helpers (Phase 4 bridge)
// =============================================================================

#[test]
fn parquet_dictionary_slice_helpers() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    let rf_i64 = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_i64
        .build_from_i64_values(&[nulls::LONG, 10, 500_000, 999_999])
        .unwrap();
    let dict_i64 = [nulls::LONG, 5, 10, 42, 500_000, 999_999, 1_000_000];
    let mut bits = [0u64; 1];
    let n = rf_i64
        .probe_i64_slice(SqlType::LONG, &dict_i64, &mut bits)
        .unwrap();
    assert!(n >= 4);
    assert_ne!(bits[0] & (1 << 0), 0);
    assert_eq!(bits[0] & (1 << 1), 0);
    assert_ne!(bits[0] & (1 << 2), 0);
    assert_ne!(bits[0] & (1 << 4), 0);
    assert_ne!(bits[0] & (1 << 5), 0);
    assert_eq!(bits[0] & (1 << 6), 0);

    // Widened INT dictionary against LONG filter
    let dict_i32 = [nulls::INT, 10, 500_000, -5];
    let mut bits32 = [0u64; 1];
    let n32 = rf_i64
        .probe_i32_slice(SqlType::INT, &dict_i32, &mut bits32)
        .unwrap();
    assert_eq!(n32, 3);
    assert_eq!(bits32[0], 0b0111);

    // UTF-8 dictionary
    let rf_str = shared(
        RuntimeFilter::new(single_spec(SqlType::VARCHAR, false, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    let bcol = Column::varchar(&[Some(b"apple".to_vec()), Some(b"cherry".to_vec())]);
    let key = [KeyColumn {
        ty: SqlType::VARCHAR,
        build: 0,
        probe: 0,
        is_null_equal: false,
    }];
    run_join_build_with_filters(
        JoinKind::INNER,
        &key,
        &[bcol.desc()],
        2,
        &[0],
        &[(Arc::clone(&rf_str), vec![0])],
        1,
        &alloc,
    )
    .unwrap();
    let dict_utf8: [Option<&[u8]>; 4] = [None, Some(b"apple"), Some(b"banana"), Some(b"cherry")];
    let mut bits_u = [0u64; 1];
    assert_eq!(
        rf_str.probe_utf8_slices(&dict_utf8, &mut bits_u).unwrap(),
        2
    );
    assert_eq!(bits_u[0], 0b1010);

    // Fixed bytes dictionary (UUID)
    let rf_uuid = shared(
        RuntimeFilter::new(single_spec(SqlType::UUID, true, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    let u1 = [1u64, 2u64];
    let u2 = [3u64, 4u64];
    let b_u = [u1, u2];
    let key_u = [KeyColumn {
        ty: SqlType::UUID,
        build: 0,
        probe: 0,
        is_null_equal: true,
    }];
    run_join_build_with_filters(
        JoinKind::INNER,
        &key_u,
        &[fixed_desc(SqlType::UUID, &b_u)],
        2,
        &[0],
        &[(Arc::clone(&rf_uuid), vec![0])],
        1,
        &alloc,
    )
    .unwrap();
    let mut raw = Vec::new();
    for w in [[0u64, 0], u1, u2, [99, 99]] {
        raw.extend_from_slice(&w[0].to_le_bytes());
        raw.extend_from_slice(&w[1].to_le_bytes());
    }
    let mut bits_f = [0u64; 1];
    assert_eq!(
        rf_uuid
            .probe_fixed_bytes_slice(SqlType::UUID, 16, &raw, &mut bits_f)
            .unwrap(),
        2
    );
    assert_eq!(bits_f[0], 0b0110);

    // FLOAT & DOUBLE dictionary slices
    let rf_f64 = shared(
        RuntimeFilter::new(single_spec(SqlType::DOUBLE, true, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    let b_f64 = [1.25f64, 9.5f64];
    let key_f = [KeyColumn {
        ty: SqlType::DOUBLE,
        build: 0,
        probe: 0,
        is_null_equal: true,
    }];
    run_join_build_with_filters(
        JoinKind::INNER,
        &key_f,
        &[fixed_desc(SqlType::DOUBLE, &b_f64)],
        2,
        &[0],
        &[(Arc::clone(&rf_f64), vec![0])],
        1,
        &alloc,
    )
    .unwrap();
    let mut bits_d = [0u64; 1];
    assert_eq!(
        rf_f64
            .probe_f64_slice(&[f64::NAN, 1.25, 9.5, 99.0], &mut bits_d)
            .unwrap(),
        2
    );
    assert_eq!(bits_d[0], 0b0110);

    // Rejects mismatched types, too-small out_bits, and Unbuilt.
    let rf_unbuilt = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    assert!(rf_unbuilt
        .probe_i64_slice(SqlType::LONG, &[1], &mut bits)
        .is_err());
    assert!(rf_i64
        .probe_i64_slice(SqlType::LONG, &[1; 65], &mut bits)
        .is_err());
    assert!(rf_i64.probe_f32_slice(&[1.0], &mut bits).is_err());

    drop((rf_i64, rf_str, rf_uuid, rf_f64, rf_unbuilt));
    assert_eq!(tas.rss_mem_used(), 0);
}

// =============================================================================
// 7. JoinBuild merge hook: SEMI Index::Set, parallel >65,536 rows, Renew, errors
// =============================================================================

#[test]
fn join_build_semi_set_parallel_merge_and_renew() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. SEMI join on dense small-range integer (triggers `Index::Set`, which drops `source.rows`
    //    in `Step::Spread` — proving `Step::RuntimeFilters` runs BEFORE `Step::Spread`!).
    let rf_semi = shared(
        RuntimeFilter::new(single_spec(SqlType::INT, true, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    let semi_keys: Vec<i32> = (0..500).map(|i| i * 3).collect();
    let key_i = [KeyColumn {
        ty: SqlType::INT,
        build: 0,
        probe: 0,
        is_null_equal: true,
    }];
    run_join_build_with_filters(
        JoinKind::Semi,
        &key_i,
        &[fixed_desc(SqlType::INT, &semi_keys)],
        semi_keys.len(),
        &[0],
        &[(Arc::clone(&rf_semi), vec![0])],
        2,
        &alloc,
    )
    .unwrap();
    assert_eq!(rf_semi.state(), FilterState::Ready);
    assert_eq!(rf_semi.stats().distinct_keys, 500);
    let probe_semi: Vec<i32> = (0..1500).collect();
    let out_semi = probe_single_desc(
        &rf_semi,
        fixed_desc(SqlType::INT, &probe_semi),
        probe_semi.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert_eq!(out_semi.len(), 500, "ExactBitset on SEMI join has 0% FPP");

    // 2. Multi-threaded parallel merge (> 65,536 rows across 4 workers) on sparse LONG + VARCHAR!
    let n = 80_000usize;
    let par_longs: Vec<i64> = (0..n)
        .map(|i| (i as i64) * 100_003 - 4_000_000_000)
        .collect();
    let rf_par = shared(
        RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    let key_l = [KeyColumn {
        ty: SqlType::LONG,
        build: 0,
        probe: 0,
        is_null_equal: true,
    }];
    let (spec_p, mut build_p) = run_join_build_with_filters(
        JoinKind::INNER,
        &key_l,
        &[fixed_desc(SqlType::LONG, &par_longs)],
        n,
        &[0],
        &[(Arc::clone(&rf_par), vec![0])],
        4,
        &alloc,
    )
    .unwrap();
    assert_eq!(rf_par.state(), FilterState::Ready);
    assert_eq!(rf_par.stats().build_rows, n as u64);
    assert_eq!(
        rf_par.minmax().unwrap(),
        (
            false,
            &MinMax::Signed64 { min: par_longs[0], max: par_longs[n - 1] }
        )
    );
    // Verify 0 false negatives across ALL 80,000 build keys!
    let passed_all = probe_single_desc(
        &rf_par,
        fixed_desc(SqlType::LONG, &par_longs),
        n,
        None,
        &alloc,
    )
    .unwrap();
    assert_eq!(passed_all.len(), n);

    // Attaching after merge started MUST error!
    let rf_late = shared(
        RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    assert!(build_p.attach_runtime_filter(rf_late, &[0]).is_err());

    // 3. Renew both `Build` and `RuntimeFilter` and run an empty execution -> `Empty`!
    build_p.renew(0, &mut Excess::new(usize::MAX)).unwrap();
    rf_par.renew_in_place(&mut Excess::new(usize::MAX));
    assert_eq!(rf_par.state(), FilterState::Unbuilt);
    build_p
        .attach_runtime_filter(Arc::clone(&rf_par), &[0])
        .unwrap();
    let mut drv = BuildDriver::new(Arc::clone(&spec_p), &alloc).unwrap();
    build_p.finish(&mut drv).unwrap();
    assert_eq!(unsafe { build_p.next_round(&[0], 1) }.unwrap(), 0);
    assert_eq!(rf_par.state(), FilterState::Empty);

    // 4. Rejects incompatible key type, wrong null_equal, out-of-bounds index, Block join.
    let rf_wrong_ty = shared(
        RuntimeFilter::new(single_spec(SqlType::INT, true, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    let rf_wrong_ne = shared(
        RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    build_p.renew(0, &mut Excess::new(0)).unwrap();
    assert!(build_p.attach_runtime_filter(rf_wrong_ty, &[0]).is_err());
    assert!(build_p.attach_runtime_filter(rf_wrong_ne, &[0]).is_err());
    assert!(build_p
        .attach_runtime_filter(Arc::clone(&rf_par), &[1])
        .is_err());

    let block_spec = EitherSpec::new(
        SpecParts {
            kind: JoinKind::INNER,
            keys: &[],
            stored: &[],
            output: &[],
            deferred: None,
            residual: None,
            extension: Extension::ByKeys,
            is_counting: false,
            extremes: None,
        },
        None,
        true,
        &alloc,
    )
    .unwrap();
    let block_build = EitherBuild::new(&block_spec, 0, 0, &alloc).unwrap();
    assert!(block_build
        .attach_runtime_filter(Arc::clone(&rf_par), &[0])
        .is_err());

    drop((
        block_build,
        block_spec,
        drv,
        build_p,
        spec_p,
        rf_par,
        rf_semi,
    ));
    assert_eq!(tas.rss_mem_used(), 0);
}

// =============================================================================
// 8. Pipeline Step::DynamicFilter fusion (Rust API + FFI StepDesc kind = 3)
// =============================================================================

#[test]
fn pipeline_dynamic_filter_fusion_with_join_probe_and_project() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Build side: keys [100, 200, 300] with payload [10, 20, 30].
    let b_keys = vec![100i64, 200, 300];
    let b_vals = vec![10i64, 20, 30];
    let stored = [(1u32, SqlType::LONG)];
    let key_cols = [KeyColumn {
        ty: SqlType::LONG,
        build: 0,
        probe: 0,
        is_null_equal: true,
    }];
    let either_spec = EitherSpec::new(
        SpecParts {
            kind: JoinKind::INNER,
            keys: &key_cols,
            stored: &stored,
            output: &[0],
            deferred: None,
            residual: None,
            extension: Extension::ByKeys,
            is_counting: false,
            extremes: None,
        },
        None,
        true,
        &alloc,
    )
    .unwrap();
    let build = EitherBuild::new(&either_spec, 3, 0, &alloc).unwrap();
    let rf = shared(
        RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    build.attach_runtime_filter(Arc::clone(&rf), &[0]).unwrap();
    let mut b_drv = EitherBuildDriver::new(&either_spec, &alloc).unwrap();
    let b_descs = [
        fixed_desc(SqlType::LONG, &b_keys),
        fixed_desc(SqlType::LONG, &b_vals),
    ];
    assert!(unsafe { b_drv.push(&build, &b_descs, 3, &[0, 0]) }.unwrap());
    build.finish(&mut b_drv).unwrap();
    loop {
        let t = unsafe { build.next_round(&[0, 0], 1) }.unwrap();
        if t == 0 {
            break;
        }
        for i in 0..t {
            build.merge(&mut b_drv, i).unwrap();
        }
    }
    assert_eq!(rf.state(), FilterState::Ready);

    // Probe side: 5,000 rows where only ~1% match {100, 200, 300} (triggers FewRows coalescing!).
    let p_rows = 5_000usize;
    let p_keys: Vec<i64> = (0..p_rows)
        .map(|i| match i % 100 {
            0 => 100,
            33 => 200,
            66 => 300,
            _ => 10_000 + i as i64,
        })
        .collect();
    let p_id: Vec<i64> = (0..p_rows as i64).collect();
    let p_descs = [
        fixed_desc(SqlType::LONG, &p_keys),
        fixed_desc(SqlType::LONG, &p_id),
    ];
    let mut expected: Vec<(i64, i64)> = p_keys
        .iter()
        .zip(&p_id)
        .filter_map(|(&k, &id)| match k {
            100 => Some((id, 10)),
            200 => Some((id, 20)),
            300 => Some((id, 30)),
            _ => None,
        })
        .collect();
    expected.sort();

    // Run fused pipeline: [DynamicFilter -> Probe -> Project] for Lifetime::Batch & Lifetime::Values
    for lifetime in [Lifetime::Batch, Lifetime::Values] {
        let mut pipe = Pipeline::new(&alloc);
        let mut probe = EitherProbe::new(&either_spec, &alloc).unwrap();
        let mut out = RowBatch::new(&alloc);
        unsafe {
            pipe.begin(&p_descs, p_rows, 3, Sizing { bytes: 0, is_first: true })
                .unwrap();
        }
        let mut actual = Vec::new();
        let probe_ptr: *mut EitherProbe = &mut probe;
        loop {
            let progress = unsafe {
                pipe.next(
                    &mut |at| match at {
                        0 => Ok(Step::DynamicFilter { filter: &rf, key_columns: &[0] }),
                        1 => Ok(Step::Probe {
                            // SAFETY: `Pipeline::next` requests step 1 at most once per turn.
                            probe: &mut *probe_ptr,
                            build: &build,
                            residual: None,
                            columns: &[1, 2],
                        }),
                        2 => Ok(Step::Project { state: None, share: 0, columns: &[0, 1] }),
                        _ => unreachable!(),
                    },
                    Use { lifetime, rows: usize::MAX },
                    &mut out,
                )
            }
            .unwrap();
            if out.rows() > 0 {
                let rows = crate::kernel::fixtures::read(out.columns(), out.rows());
                for r in rows {
                    let a = i64::from_le_bytes(r[0].as_ref().unwrap()[..8].try_into().unwrap());
                    let b = i64::from_le_bytes(r[1].as_ref().unwrap()[..8].try_into().unwrap());
                    actual.push((a, b));
                }
            }
            if progress == Progress::NeedsInput {
                break;
            }
        }
        actual.sort();
        assert_eq!(actual, expected, "fused pipeline mismatch for {lifetime:?}");
        pipe.renew(&mut Excess::new(usize::MAX));
        probe.renew(&mut Excess::new(usize::MAX));
        out.renew(&mut Excess::new(usize::MAX));
    }

    // Test Empty and Bypassed inside Pipeline directly!
    let rf_empty = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_empty.set_empty().unwrap();
    let rf_bypass = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_bypass.set_bypassed();
    let mut pipe = Pipeline::new(&alloc);
    let mut out = RowBatch::new(&alloc);
    unsafe {
        pipe.begin(&p_descs, p_rows, 1, Sizing { bytes: 0, is_first: true })
            .unwrap()
    };
    let prog = unsafe {
        pipe.next(
            &mut |_| Ok(Step::DynamicFilter { filter: &rf_empty, key_columns: &[0] }),
            Use { lifetime: Lifetime::Batch, rows: usize::MAX },
            &mut out,
        )
    }
    .unwrap();
    assert_eq!(prog, Progress::NeedsInput);
    assert_eq!(out.rows(), 0);

    unsafe {
        pipe.begin(&p_descs, 100, 1, Sizing { bytes: 0, is_first: true })
            .unwrap()
    };
    let mut bypass_rows = 0;
    loop {
        let p = unsafe {
            pipe.next(
                &mut |_| Ok(Step::DynamicFilter { filter: &rf_bypass, key_columns: &[0] }),
                Use { lifetime: Lifetime::Batch, rows: usize::MAX },
                &mut out,
            )
        }
        .unwrap();
        bypass_rows += out.rows();
        if p == Progress::NeedsInput {
            break;
        }
    }
    assert_eq!(bypass_rows, 100);

    drop((
        pipe,
        out,
        rf_empty,
        rf_bypass,
        b_drv,
        build,
        either_spec,
        rf,
    ));
    assert_eq!(tas.rss_mem_used(), 0);
}

// =============================================================================
// 9. FFI boundary & hostile-input tests
// =============================================================================

#[cfg(feature = "jni-exports")]
#[test]
fn ffi_lifecycle_pipeline_step3_and_hostile_inputs() {
    use super::ffi::*;
    use crate::kernel::boundary::FAILED;
    use crate::kernel::fixtures::calls::address;
    use crate::kernel::held::{qdb_batch_create, qdb_batch_destroy, Held, Shared};
    use crate::kernel::join::ffi::*;
    use crate::kernel::pipeline::ffi::*;
    use std::ptr::{null, null_mut};

    assert_eq!(std::mem::size_of::<RfKeyDesc>(), 8);
    assert_eq!(std::mem::size_of::<RfStatsDesc>(), 56);
    assert_eq!(std::mem::size_of::<RfMinMaxDesc>(), 216);
    assert_eq!(std::mem::size_of::<RfExactValuesDesc>(), 40);
    assert_eq!(qdb_pipeline_step_size(), 56);

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Hostile create / state / stats / probe calls MUST return FAILED, never panic!
    assert_eq!(qdb_rf_create(null(), 1, &alloc), FAILED);
    assert_eq!(qdb_rf_create(null(), 0, &alloc), FAILED);
    assert_eq!(qdb_rf_create(null(), -1, &alloc), FAILED);
    let bad_type_undef = [RfKeyDesc { ty: SqlType::UNDEFINED.code(), is_null_equal: 1 }];
    assert_eq!(qdb_rf_create(bad_type_undef.as_ptr(), 1, &alloc), FAILED);
    let bad_type_rec = [RfKeyDesc { ty: tag::RECORD as i32, is_null_equal: 1 }];
    assert_eq!(qdb_rf_create(bad_type_rec.as_ptr(), 1, &alloc), FAILED);
    assert_eq!(qdb_rf_state(null()), FAILED);
    assert_eq!(qdb_rf_stats(null(), null_mut()), FAILED);
    assert_eq!(qdb_rf_minmax(null(), null_mut()), FAILED);
    assert_eq!(qdb_rf_exact_values(null(), null_mut()), FAILED);
    assert_eq!(qdb_rf_set_bypassed(null()), FAILED);
    assert_eq!(qdb_rf_set_empty(null()), FAILED);
    assert_eq!(qdb_rf_renew(null_mut(), 0), FAILED);

    // Create valid LONG runtime filter + attach to FFI JoinBuild + populate!
    let key_desc = [RfKeyDesc { ty: SqlType::LONG.code(), is_null_equal: 1 }];
    let rf: *mut Shared<RuntimeFilter> = address(qdb_rf_create(key_desc.as_ptr(), 1, &alloc));
    assert_eq!(qdb_rf_state(rf), FilterState::Unbuilt as i64);

    let scratch: *mut Held<ProbeScratch> = address(qdb_rf_create_probe_scratch(&alloc));
    let vals = vec![10i64, 20, 30, 40];
    let col = [fixed_desc(SqlType::LONG, &vals)];
    let key_col = [0u32];
    let mut out_sel = [0u32; 4];

    // Probing unbuilt filter -> FAILED
    assert_eq!(
        qdb_rf_probe(
            rf,
            col.as_ptr(),
            1,
            key_col.as_ptr(),
            1,
            4,
            null(),
            -1,
            out_sel.as_mut_ptr(),
            4,
            scratch
        ),
        FAILED
    );

    // Build a join via FFI and attach `rf`!
    let join_keys = [crate::kernel::held::KeyDesc {
        ty: SqlType::LONG.code(),
        build: 0,
        probe: 0,
        is_null_equal: 1,
    }];
    let spec_desc = SpecDesc {
        kind: 0,
        extension: 0,
        is_counting: 0,
        keys: join_keys.as_ptr(),
        key_count: 1,
        stored: null(),
        stored_count: 0,
        output: null(),
        output_count: 0,
        residual: null(),
        residual_count: -1,
        paired: -1,
        extremes: -1,
        is_ordered: 0,
        deferred: null(),
        deferred_count: -1,
        numbers_near_keys: 0,
    };
    let jspec: *mut Held<EitherSpec> = address(qdb_join_create_spec(&spec_desc, &alloc));
    let jbuild: *mut Held<EitherBuild> = address(qdb_join_create_build(jspec, &alloc, 2, 0));
    let jdrv: *mut Held<EitherBuildDriver> = address(qdb_join_create_build_driver(jspec, &alloc));
    let attach_idx = [0i32];
    assert_eq!(qdb_rf_attach_to_join(jbuild, rf, attach_idx.as_ptr(), 1), 0);
    // Hostile attach calls: duplicate filter, null/empty, negative index, duplicate key_indices.
    assert_eq!(
        qdb_rf_attach_to_join(jbuild, rf, attach_idx.as_ptr(), 1),
        FAILED
    );
    assert_eq!(qdb_rf_attach_to_join(jbuild, rf, null(), 0), FAILED);
    assert_eq!(
        qdb_rf_attach_to_join(jbuild, rf, [-1i32].as_ptr(), 1),
        FAILED
    );
    let comp_desc = [
        RfKeyDesc { ty: SqlType::LONG.code(), is_null_equal: 1 },
        RfKeyDesc { ty: SqlType::LONG.code(), is_null_equal: 1 },
    ];
    let rf_dup_keys: *mut Shared<RuntimeFilter> =
        address(qdb_rf_create(comp_desc.as_ptr(), 2, &alloc));
    assert_eq!(
        qdb_rf_attach_to_join(jbuild, rf_dup_keys, [0i32, 0].as_ptr(), 2),
        FAILED
    );
    qdb_rf_free(rf_dup_keys);

    let b_vals = vec![20i64, 40];
    let b_col = [fixed_desc(SqlType::LONG, &b_vals)];
    assert_eq!(
        qdb_join_push(jbuild, jdrv, b_col.as_ptr(), 1, 2, [0u8].as_ptr()),
        1
    );
    assert_eq!(qdb_join_finish(jbuild, jdrv), 0);
    loop {
        let tasks = qdb_join_next_round_step(jbuild, [0u64].as_ptr(), 1, null(), 0, 1);
        if tasks != -1 {
            assert_eq!(tasks, 0);
            break;
        }
    }

    // Inspect state, stats, minmax, exact_values via FFI!
    assert_eq!(qdb_rf_state(rf), FilterState::Ready as i64);
    // Mutating to Empty after Ready MUST fail!
    assert_eq!(qdb_rf_set_empty(rf), FAILED);
    // Attaching an already-Ready filter to another build MUST fail!
    let jbuild2: *mut Held<EitherBuild> = address(qdb_join_create_build(jspec, &alloc, 2, 0));
    assert_eq!(
        qdb_rf_attach_to_join(jbuild2, rf, attach_idx.as_ptr(), 1),
        FAILED
    );
    qdb_join_destroy_build(jbuild2);
    let mut stats = RfStatsDesc::default();
    assert_eq!(qdb_rf_stats(rf, &mut stats), 0);
    assert_eq!(stats.state, FilterState::Ready as i32);
    assert_eq!(stats.build_rows, 2);
    assert_eq!(stats.distinct_keys, 2);
    assert_eq!(stats.exact_value_count, 2);

    let mut mm = RfMinMaxDesc::default();
    assert_eq!(qdb_rf_minmax(rf, &mut mm), 1);
    assert_eq!(mm.kind, MinMaxKind::Signed64 as i32);
    assert_eq!(mm.min_words[0] as i64, 20);
    assert_eq!(mm.max_words[0] as i64, 40);

    let mut ev = RfExactValuesDesc::default();
    assert_eq!(qdb_rf_exact_values(rf, &mut ev), 2);
    assert_eq!(ev.count, 2);
    assert_eq!(ev.value_width, 8);
    assert_eq!(ev.data_len, 16);

    // Probe via FFI!
    let passed = qdb_rf_probe(
        rf,
        col.as_ptr(),
        1,
        key_col.as_ptr(),
        1,
        4,
        null(),
        -1,
        out_sel.as_mut_ptr(),
        4,
        scratch,
    );
    assert_eq!(passed, 2);
    assert_eq!(&out_sel[..2], &[1, 3]);

    // Hostile probe calls: invalid input_selection_count, out-of-bounds row, data_size > isize::MAX
    assert_eq!(
        qdb_rf_probe(
            rf,
            col.as_ptr(),
            1,
            key_col.as_ptr(),
            1,
            4,
            null(),
            -2,
            out_sel.as_mut_ptr(),
            4,
            scratch
        ),
        FAILED
    );
    assert_eq!(
        qdb_rf_probe(
            rf,
            col.as_ptr(),
            1,
            key_col.as_ptr(),
            1,
            4,
            [99u32].as_ptr(),
            1,
            out_sel.as_mut_ptr(),
            4,
            scratch
        ),
        FAILED
    );
    let bad_col = [ColumnDesc { data_size: (isize::MAX as u64) + 1, ..col[0] }];
    assert_eq!(
        qdb_rf_probe(
            rf,
            bad_col.as_ptr(),
            1,
            key_col.as_ptr(),
            1,
            4,
            null(),
            -1,
            out_sel.as_mut_ptr(),
            4,
            scratch
        ),
        FAILED
    );
    assert_eq!(
        qdb_rf_probe(
            rf,
            col.as_ptr(),
            1,
            key_col.as_ptr(),
            1,
            4,
            null(),
            -1,
            out_sel.as_mut_ptr(),
            1,
            scratch
        ),
        FAILED
    );
    // Hostile overlapping input_selection and out_selection MUST fail (no aliasing UB!).
    let mut alias_buf = [0u32, 1, 2, 3, 0, 0];
    assert_eq!(
        qdb_rf_probe(
            rf,
            col.as_ptr(),
            1,
            key_col.as_ptr(),
            1,
            4,
            alias_buf.as_ptr(),
            4,
            alias_buf.as_mut_ptr(),
            4,
            scratch
        ),
        FAILED
    );
    assert_eq!(
        qdb_rf_probe(
            rf,
            col.as_ptr(),
            1,
            key_col.as_ptr(),
            1,
            4,
            alias_buf.as_ptr(),
            3,
            unsafe { alias_buf.as_mut_ptr().add(2) },
            3,
            scratch
        ),
        FAILED
    );
    // Adjacent non-overlapping sub-slices in the same buffer MUST succeed!
    let adj_hits = qdb_rf_probe(
        rf,
        col.as_ptr(),
        1,
        key_col.as_ptr(),
        1,
        4,
        alias_buf.as_ptr(),
        2,
        unsafe { alias_buf.as_mut_ptr().add(2) },
        2,
        scratch,
    );
    assert_eq!(adj_hits, 1);
    assert_eq!(alias_buf[2], 1);

    // FFI Pipeline StepDesc kind == 3 (`Step::DynamicFilter`)!
    let pipeline: *mut Held<Pipeline> = address(qdb_pipeline_create(&alloc));
    let batch: *mut Held<RowBatch> = address(qdb_batch_create(&alloc));
    assert_eq!(qdb_pipeline_begin(pipeline, col.as_ptr(), 1, 4, 1, 0, 1), 0);
    let step_cols = [0i32];
    let step = StepDesc {
        kind: 3,
        state: null_mut(),
        share: 0,
        columns: step_cols.as_ptr(),
        column_count: 1,
        probe: null_mut(),
        build: rf.cast(),
    };
    let prog = qdb_pipeline_next(pipeline, &step, 1, 0, i64::MAX, batch);
    assert_eq!(prog, 0); // NEEDS_INPUT
    let rows = crate::kernel::fixtures::calls::rows_of(batch);
    assert_eq!(rows.len(), 2);

    // Negative key column in StepDesc kind == 3 -> FAILED!
    assert_eq!(qdb_pipeline_begin(pipeline, col.as_ptr(), 1, 4, 1, 0, 1), 0);
    let bad_step_cols = [-1i32];
    let bad_step = StepDesc { columns: bad_step_cols.as_ptr(), ..step };
    assert_eq!(
        qdb_pipeline_next(pipeline, &bad_step, 1, 0, i64::MAX, batch),
        FAILED
    );

    assert_eq!(qdb_rf_renew_probe_scratch(scratch, i64::MAX), 0);
    assert_eq!(qdb_rf_renew(rf, i64::MAX), 0);
    assert_eq!(qdb_rf_state(rf), FilterState::Unbuilt as i64);

    qdb_pipeline_destroy(pipeline);
    qdb_batch_destroy(batch);
    qdb_join_destroy_build_driver(jdrv);
    qdb_join_destroy_build(jbuild);
    qdb_join_destroy_spec(jspec);
    qdb_rf_destroy_probe_scratch(scratch);
    qdb_rf_free(rf);
    assert_eq!(tas.rss_mem_used(), 0);
}

// =============================================================================
// 10. OOM graceful degradation & `breach_everywhere` (0 leaked bytes!)
// =============================================================================

#[test]
fn oom_degrades_gracefully_never_fails_and_leaks_zero_bytes() {
    // Sweep memory limits from 0 bytes up through full Bloom size across:
    // (a) ExactBitset + Bloom LONG filter, (b) LONG256 (no MinMax -> Bypassed),
    // (c) SYMBOL Tier 1 & Tier 2 cache OOM fallback!
    let long_vals: Vec<i64> = (0..2_000).map(|i| i * 100_003 - 10_000_000).collect();
    let probe_longs: Vec<i64> = (0..200).map(|i| long_vals[i * 10]).collect();

    for limit in [0usize, 1, 16, 64, 256, 1024, 4096, 8192, 16384, 65536] {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let alloc = tas.allocator();

        // 1. Direct WordBloom / ExactBitset OOM must return None / false and clear alloc error.
        let _ = WordBloom::try_new(50_000, &alloc);
        assert!(
            take_last_alloc_error().is_none(),
            "leaked thread-local alloc error at limit={limit}"
        );
        let mut bs = ExactBitset::empty(&alloc);
        let _ = bs.prepare(0, 65_536);
        assert!(take_last_alloc_error().is_none());
        drop(bs);

        // 2. RuntimeFilter::build_from_i64_values degrades cleanly to MinMaxOnly (never fails!)
        let rf_alloc_base = TestAllocatorState::new();
        let rf_spec_ok = RuntimeFilterSpec::new(
            &[RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: true }],
            &rf_alloc_base.allocator(),
        )
        .unwrap();
        // Use the limited allocator for RuntimeFilter's Bloom/ExactBitset/ExactValues!
        let rf = RuntimeFilter::new(rf_spec_ok, &alloc);
        rf.build_from_i64_values(&long_vals).unwrap();
        assert!(
            matches!(rf.state(), FilterState::Ready | FilterState::MinMaxOnly),
            "unexpected state {:?} at limit={limit}",
            rf.state()
        );
        assert!(take_last_alloc_error().is_none());

        // Probe with an unlimited scratch allocator -> MUST have 0 false negatives!
        let out = probe_single_desc(
            &rf,
            fixed_desc(SqlType::LONG, &probe_longs),
            probe_longs.len(),
            None,
            &rf_alloc_base.allocator(),
        )
        .unwrap();
        assert_eq!(
            out.len(),
            probe_longs.len(),
            "false negative after OOM degradation at limit={limit}"
        );

        // 3. LONG256 (no MinMax) with OOM on Bloom degrades cleanly to Bypassed!
        let spec_256 = RuntimeFilterSpec::new(
            &[RuntimeFilterKeySpec { ty: SqlType::LONG256, is_null_equal: true }],
            &rf_alloc_base.allocator(),
        )
        .unwrap();
        let rf256 = RuntimeFilter::new(spec_256, &alloc);
        let plan = rf256.begin_join_build(50_000, None);
        if plan == super::JoinBuildPlan::ScanRows {
            let row_data = [1u64, 2, 3, 4];
            let run = RowRun { start: row_data.as_ptr() as *const u8, rows: 1 };
            unsafe {
                rf256
                    .ingest_join_run(
                        run,
                        32,
                        &[Field { offset: 0, width: 32, ty: SqlType::LONG256 }],
                        &[None],
                    )
                    .unwrap();
            }
            rf256.finish_join_build();
        }
        assert!(matches!(
            rf256.state(),
            FilterState::Ready | FilterState::Bypassed
        ));
        assert!(take_last_alloc_error().is_none());

        // 4. SYMBOL Tier 1 cache OOM falls back to direct UTF-8 probing with 0 false negatives!
        let dict_b = Dictionary::new(vec![utf16("k1"), utf16("k2")], 701);
        let dict_p = Dictionary::new(vec![utf16("k2"), utf16("k1"), utf16("k3")], 702);
        let spec_sym = RuntimeFilterSpec::new(
            &[RuntimeFilterKeySpec { ty: SqlType::SYMBOL, is_null_equal: true }],
            &rf_alloc_base.allocator(),
        )
        .unwrap();
        let rf_sym = RuntimeFilter::new(spec_sym, &alloc);
        let sym_b = unsafe { Symbols::at(dict_b.address()) }.unwrap();
        unsafe { rf_sym.populate_from_seen_symbols(2, false, sym_b.as_ref(), &[0b11u64]) }.unwrap();
        assert!(take_last_alloc_error().is_none());
        let out_sym = probe_single_desc(
            &rf_sym,
            ColumnDesc {
                symbols: dict_p.address(),
                ..fixed_desc(SqlType::SYMBOL, &[0i32, 1, 2])
            },
            3,
            None,
            &rf_alloc_base.allocator(),
        )
        .unwrap();
        assert!(out_sym.contains(&0) && out_sym.contains(&1));
        assert!(take_last_alloc_error().is_none());

        drop((rf, rf256, rf_sym, alloc));
        assert_eq!(tas.rss_mem_used(), 0, "leaked bytes at OOM limit={limit}");
        assert_eq!(rf_alloc_base.rss_mem_used(), 0);
    }
}

#[test]
fn breach_everywhere_join_build_runtime_filter_and_pipeline() {
    let b_keys: Vec<i64> = (0..500).map(|i| i * 97 - 10_000).collect();
    let p_keys: Vec<i64> = (0..1_000)
        .map(|i| {
            if i % 5 == 0 {
                b_keys[(i / 5) % 500]
            } else {
                i as i64 * 1_000_000 + 7
            }
        })
        .collect();
    let expected_hits: HashSet<i64> = b_keys.iter().copied().collect();

    breach_everywhere(|tas| {
        let alloc = tas.allocator();
        let key_cols = [KeyColumn {
            ty: SqlType::LONG,
            build: 0,
            probe: 0,
            is_null_equal: true,
        }];
        let spec = EitherSpec::new(
            SpecParts {
                kind: JoinKind::INNER,
                keys: &key_cols,
                stored: &[],
                output: &[],
                deferred: None,
                residual: None,
                extension: Extension::ByKeys,
                is_counting: false,
                extremes: None,
            },
            None,
            true,
            &alloc,
        )?;
        let build = EitherBuild::new(&spec, b_keys.len() as u64, 0, &alloc)?;
        let rf_spec = RuntimeFilterSpec::new(
            &[RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: true }],
            &alloc,
        )?;
        let rf = shared(RuntimeFilter::new(rf_spec, &alloc), &alloc)?;
        build.attach_runtime_filter(Arc::clone(&rf), &[0])?;

        let mut drv = EitherBuildDriver::new(&spec, &alloc)?;
        let b_descs = [fixed_desc(SqlType::LONG, &b_keys)];
        assert!(unsafe { drv.push(&build, &b_descs, b_keys.len(), &[0]) }?);
        build.finish(&mut drv)?;
        loop {
            let tasks = unsafe { build.next_round(&[0], 1) }?;
            if tasks == 0 {
                break;
            }
            for t in 0..tasks {
                build.merge(&mut drv, t)?;
            }
        }
        assert!(matches!(
            rf.state(),
            FilterState::Ready | FilterState::MinMaxOnly | FilterState::Bypassed
        ));

        let mut pipe = Pipeline::new(&alloc);
        let mut out = RowBatch::new(&alloc);
        let p_descs = [fixed_desc(SqlType::LONG, &p_keys)];
        unsafe {
            pipe.begin(
                &p_descs,
                p_keys.len(),
                1,
                Sizing { bytes: 0, is_first: true },
            )
        }?;
        let mut passed_vals = Vec::new();
        loop {
            let prog = unsafe {
                pipe.next(
                    &mut |_| Ok(Step::DynamicFilter { filter: &rf, key_columns: &[0] }),
                    Use { lifetime: Lifetime::Batch, rows: usize::MAX },
                    &mut out,
                )
            }?;
            if out.rows() > 0 {
                let rows = crate::kernel::fixtures::read(out.columns(), out.rows());
                for r in rows {
                    passed_vals.push(i64::from_le_bytes(
                        r[0].as_ref().unwrap()[..8].try_into().unwrap(),
                    ));
                }
            }
            if prog == Progress::NeedsInput {
                break;
            }
        }
        // Every matching probe key MUST pass (0 false negatives even under OOM degradation)!
        let must_pass_count = p_keys.iter().filter(|k| expected_hits.contains(k)).count();
        assert!(passed_vals.len() >= must_pass_count);
        Ok(())
    });
}

// =============================================================================
// 11. Adversarial L3 coverage: SYMBOL edge cases, composite, timestamps,
//     TextPrefix, ExactBitset extremes, Parquet dicts, Pipeline & concurrency
// =============================================================================

#[test]
fn symbol_flag_shared_newly_interned_and_unassigned_slots() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    let build_dict = Dictionary::new(vec![utf16("alpha"), utf16("gamma"), utf16("delta")], 601);
    let build_keys = vec![0i32, 1, 2, nulls::INT];
    let build_desc = ColumnDesc {
        symbols: build_dict.address(),
        ..fixed_desc(SqlType::SYMBOL, &build_keys)
    };

    for is_null_equal in [true, false] {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::SYMBOL, is_null_equal, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let key = [KeyColumn {
            ty: SqlType::SYMBOL,
            build: 0,
            probe: 0,
            is_null_equal,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[build_desc],
            build_keys.len(),
            &[build_dict.address()],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.state(), FilterState::Ready);

        // Shared dictionary (FLAG_SHARED): keys arrive asynchronously in 64-key blocks.
        let shared_dict = SharedDictionary::new(&alloc).unwrap();
        let mut interner = Interner::new(Arc::clone(&shared_dict));
        let k_other = interner.intern(&utf16("other")).unwrap();
        assert_eq!(k_other, 0);
        // Taking 1 key allocates a 64-key block -> keys 1 and 2 exist below count() without text yet!
        let sym_desc = SymbolsDesc::of(&shared_dict);
        let probe_1 = [0i32, 1, 2, nulls::INT];
        let out_1 = probe_single_desc(
            &rf,
            ColumnDesc {
                symbols: &raw const sym_desc as u64,
                ..fixed_desc(SqlType::SYMBOL, &probe_1)
            },
            probe_1.len(),
            None,
            &alloc,
        )
        .unwrap();
        // Key 0 ("other") always misses; unassigned keys 1, 2 and NULL follow `is_null_equal`
        // without caching a miss/hit into slots 1 or 2!
        if is_null_equal {
            assert_eq!(out_1, vec![1, 2, 3]);
        } else {
            assert!(out_1.is_empty());
        }

        // Now intern matching keys "alpha" (1) and "gamma" (2) AFTER the initial probe!
        let k_alpha = interner.intern(&utf16("alpha")).unwrap();
        let k_gamma = interner.intern(&utf16("gamma")).unwrap();
        assert_eq!((k_alpha, k_gamma), (1, 2));
        let out_2 = probe_single_desc(
            &rf,
            ColumnDesc {
                symbols: &raw const sym_desc as u64,
                ..fixed_desc(SqlType::SYMBOL, &probe_1)
            },
            probe_1.len(),
            None,
            &alloc,
        )
        .unwrap();
        if is_null_equal {
            assert_eq!(out_2, vec![1, 2, 3]);
        } else {
            assert_eq!(out_2, vec![1, 2]);
        }

        // Grow the shared dictionary past its first 64-key block, intern "delta" at key >= 64!
        for i in 0..70 {
            let _ = interner.intern(&utf16(&format!("pad_{i}"))).unwrap();
        }
        let k_delta = interner.intern(&utf16("delta")).unwrap();
        assert!(k_delta >= 64);
        let probe_3 = [k_other, k_alpha, k_gamma, k_delta, nulls::INT];
        let out_3 = probe_single_desc(
            &rf,
            ColumnDesc {
                symbols: &raw const sym_desc as u64,
                ..fixed_desc(SqlType::SYMBOL, &probe_3)
            },
            probe_3.len(),
            None,
            &alloc,
        )
        .unwrap();
        if is_null_equal {
            assert_eq!(out_3, vec![1, 2, 3, 4]);
        } else {
            assert_eq!(out_3, vec![1, 2, 3]);
        }

        drop((interner, shared_dict, rf));
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn symbol_non_unique_duplicate_text_keys() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Dictionary with duplicate text "aa" at both key 0 and key 1, and FLAG_UNIQUE cleared!
    let dict = Dictionary::new(vec![utf16("aa"), utf16("aa"), utf16("bb")], 610);
    let mut non_unique_desc = *dict.desc;
    non_unique_desc.flags &= !FLAG_UNIQUE;
    let non_unique_addr = &raw const non_unique_desc as u64;

    // Build contains ONLY key 0 ("aa"), NEVER key 1!
    // Populate directly via `populate_from_seen_symbols` (JoinBuild itself rejects !FLAG_UNIQUE,
    // while RuntimeFilter must still refuse same-dict capture for !FLAG_UNIQUE dictionaries).
    let non_unique_syms = unsafe { Symbols::at(non_unique_addr) }.unwrap().unwrap();
    let rf = RuntimeFilter::new(single_spec(SqlType::SYMBOL, false, &alloc), &alloc);
    unsafe { rf.populate_from_seen_symbols(2, false, Some(&non_unique_syms), &[1u64]) }.unwrap();
    assert_eq!(rf.state(), FilterState::Ready);

    // Probe with the SAME non-unique dictionary on keys [0, 1, 2, NULL]:
    // key 1 ALSO has text "aa" and MUST NOT be falsely pruned by same-dict bitset!
    let probe_keys = [0i32, 1, 2, nulls::INT];
    let out = probe_single_desc(
        &rf,
        ColumnDesc {
            symbols: non_unique_addr,
            ..fixed_desc(SqlType::SYMBOL, &probe_keys)
        },
        probe_keys.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert_eq!(out, vec![0, 1]);

    // Also verify a build with FLAG_UNIQUE refuses same_dict_bitset if probe clears FLAG_UNIQUE.
    let build_keys = vec![0i32, 0];
    let key = [KeyColumn {
        ty: SqlType::SYMBOL,
        build: 0,
        probe: 0,
        is_null_equal: false,
    }];
    let rf_u = shared(
        RuntimeFilter::new(single_spec(SqlType::SYMBOL, false, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    run_join_build_with_filters(
        JoinKind::INNER,
        &key,
        &[ColumnDesc {
            symbols: dict.address(),
            ..fixed_desc(SqlType::SYMBOL, &build_keys)
        }],
        build_keys.len(),
        &[dict.address()],
        &[(Arc::clone(&rf_u), vec![0])],
        1,
        &alloc,
    )
    .unwrap();
    let out_u = probe_single_desc(
        &rf_u,
        ColumnDesc {
            symbols: non_unique_addr,
            ..fixed_desc(SqlType::SYMBOL, &probe_keys)
        },
        probe_keys.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert_eq!(out_u, vec![0, 1]);

    drop((rf, rf_u));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn symbol_tier2_lazy_shrinking_probe_count() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    let build_dict = Dictionary::new(vec![utf16("alpha"), utf16("beta")], 620);
    let build_keys = vec![0i32, nulls::INT];
    let build_desc = ColumnDesc {
        symbols: build_dict.address(),
        ..fixed_desc(SqlType::SYMBOL, &build_keys)
    };

    let full_n = 70_000usize;
    let mut probe_texts = Vec::with_capacity(full_n);
    for i in 0..full_n {
        if i == 67_000 {
            probe_texts.push(utf16("alpha"));
        } else {
            probe_texts.push(utf16(&format!("sym_{i}")));
        }
    }
    let probe_dict = Dictionary::new(probe_texts, 621);

    for is_null_equal in [false, true] {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::SYMBOL, is_null_equal, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let key = [KeyColumn {
            ty: SqlType::SYMBOL,
            build: 0,
            probe: 0,
            is_null_equal,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[build_desc],
            build_keys.len(),
            &[build_dict.address()],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();

        // 1. Initial probe at count = 70_000 populates Tier 2 Lazy cache (`67_000` -> HIT).
        let p_full = [0i32, 67_000, 67_001];
        let out_1 = probe_single_desc(
            &rf,
            ColumnDesc {
                symbols: probe_dict.address(),
                ..fixed_desc(SqlType::SYMBOL, &p_full)
            },
            p_full.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(out_1, vec![1]);

        // 2. Shrink probe.count() to 66_000: 67_000 and 67_001 MUST read as NULL without
        //    overwriting or poisoning cache entries at [67_000] or [67_001]!
        let mut shrunk_desc = *probe_dict.desc;
        shrunk_desc.count = 66_000;
        let p_hi = [67_000i32, 67_001];
        let out_shrunk = probe_single_desc(
            &rf,
            ColumnDesc {
                symbols: &raw const shrunk_desc as u64,
                ..fixed_desc(SqlType::SYMBOL, &p_hi)
            },
            p_hi.len(),
            None,
            &alloc,
        )
        .unwrap();
        if is_null_equal {
            assert_eq!(out_shrunk, vec![0, 1]);
        } else {
            assert!(out_shrunk.is_empty());
        }

        // 3. Restore probe.count() to 70_000: 67_000 MUST still hit and 67_001 MUST still miss!
        let out_restored = probe_single_desc(
            &rf,
            ColumnDesc {
                symbols: probe_dict.address(),
                ..fixed_desc(SqlType::SYMBOL, &p_hi)
            },
            p_hi.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(out_restored, vec![0]);

        drop(rf);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn symbol_absent_dictionary_and_out_of_range_ids_single_and_composite() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    let dict = Dictionary::new(vec![utf16("x"), utf16("y")], 630);

    // 1. Direct `populate_from_seen_symbols` with `build_symbols == None` and non-empty build.
    for is_null_equal in [true, false] {
        let rf = RuntimeFilter::new(single_spec(SqlType::SYMBOL, is_null_equal, &alloc), &alloc);
        unsafe { rf.populate_from_seen_symbols(3, false, None, &[]) }.unwrap();
        if is_null_equal {
            assert_eq!(rf.state(), FilterState::Ready);
            assert_eq!(rf.stats().distinct_keys, 1);
            let out = probe_single_desc(
                &rf,
                ColumnDesc {
                    symbols: dict.address(),
                    ..fixed_desc(SqlType::SYMBOL, &[0i32, 1, 99, -1, nulls::INT])
                },
                5,
                None,
                &alloc,
            )
            .unwrap();
            assert_eq!(out, vec![2, 3, 4]);
        } else {
            assert_eq!(rf.state(), FilterState::Empty);
        }
    }

    // 2. Direct `populate_from_seen_symbols` where ALL seen bits are >= sym_count (all OOB -> NULL).
    let syms = unsafe { Symbols::at(dict.address()) }.unwrap().unwrap();
    for is_null_equal in [true, false] {
        let rf = RuntimeFilter::new(single_spec(SqlType::SYMBOL, is_null_equal, &alloc), &alloc);
        // Bit 10 is >= sym_count (2), so non_null_seen == 0 and has_null becomes true!
        unsafe { rf.populate_from_seen_symbols(2, false, Some(&syms), &[1u64 << 10]) }.unwrap();
        if is_null_equal {
            assert_eq!(rf.state(), FilterState::Ready);
            assert_eq!(rf.stats().bloom_bytes, 0);
            assert_eq!(rf.stats().distinct_keys, 1);
            let out = probe_single_desc(
                &rf,
                ColumnDesc {
                    symbols: dict.address(),
                    ..fixed_desc(SqlType::SYMBOL, &[0i32, 1, nulls::INT, 50])
                },
                4,
                None,
                &alloc,
            )
            .unwrap();
            assert_eq!(out, vec![2, 3]);
        } else {
            assert_eq!(rf.state(), FilterState::Empty);
        }
    }

    // 3. JoinBuild single-key SYMBOL with absent dictionary (symbols == 0) and non-empty rows.
    for is_null_equal in [true, false] {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::SYMBOL, is_null_equal, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let key = [KeyColumn {
            ty: SqlType::SYMBOL,
            build: 0,
            probe: 0,
            is_null_equal,
        }];
        let b_keys = [0i32, 1, 2];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(SqlType::SYMBOL, &b_keys)],
            b_keys.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        if is_null_equal {
            assert_eq!(rf.state(), FilterState::Ready);
            let out = probe_single_desc(
                &rf,
                ColumnDesc {
                    symbols: dict.address(),
                    ..fixed_desc(SqlType::SYMBOL, &[0i32, nulls::INT])
                },
                2,
                None,
                &alloc,
            )
            .unwrap();
            assert_eq!(out, vec![1]);
        } else {
            assert_eq!(rf.state(), FilterState::Empty);
        }
    }

    // 4. JoinBuild single-key SYMBOL with OOB IDs (`10 >= count(2)` and `-1`), both mixed & all-OOB.
    for (b_keys, expect_valid_0) in [(&[0i32, 10, -1][..], true), (&[10i32, 99, -1][..], false)] {
        for is_null_equal in [true, false] {
            let rf = shared(
                RuntimeFilter::new(single_spec(SqlType::SYMBOL, is_null_equal, &alloc), &alloc),
                &alloc,
            )
            .unwrap();
            let key = [KeyColumn {
                ty: SqlType::SYMBOL,
                build: 0,
                probe: 0,
                is_null_equal,
            }];
            run_join_build_with_filters(
                JoinKind::INNER,
                &key,
                &[ColumnDesc {
                    symbols: dict.address(),
                    ..fixed_desc(SqlType::SYMBOL, b_keys)
                }],
                b_keys.len(),
                &[dict.address()],
                &[(Arc::clone(&rf), vec![0])],
                1,
                &alloc,
            )
            .unwrap();
            if !expect_valid_0 && !is_null_equal {
                assert_eq!(rf.state(), FilterState::Empty);
                continue;
            }
            assert_eq!(rf.state(), FilterState::Ready);
            let out = probe_single_desc(
                &rf,
                ColumnDesc {
                    symbols: dict.address(),
                    ..fixed_desc(SqlType::SYMBOL, &[0i32, 1, nulls::INT, 77, -1])
                },
                5,
                None,
                &alloc,
            )
            .unwrap();
            let mut expected = Vec::new();
            if expect_valid_0 {
                expected.push(0);
            }
            if is_null_equal {
                expected.extend_from_slice(&[2, 3, 4]);
            }
            assert_eq!(out, expected);
        }
    }

    // 5. Composite-key `(INT, SYMBOL)` with OOB IDs `(1, 10)`, `(2, -1)`, `(3, 0)`!
    let b_int = [1i32, 2, 3];
    let b_sym = [10i32, -1, 0];
    for is_null_equal in [true, false] {
        let rf = shared(
            RuntimeFilter::new(
                RuntimeFilterSpec::new(
                    &[
                        RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal },
                        RuntimeFilterKeySpec { ty: SqlType::SYMBOL, is_null_equal },
                    ],
                    &alloc,
                )
                .unwrap(),
                &alloc,
            ),
            &alloc,
        )
        .unwrap();
        let keys = [
            KeyColumn {
                ty: SqlType::INT,
                build: 0,
                probe: 0,
                is_null_equal,
            },
            KeyColumn {
                ty: SqlType::SYMBOL,
                build: 1,
                probe: 1,
                is_null_equal,
            },
        ];
        let b_descs = [
            fixed_desc(SqlType::INT, &b_int),
            ColumnDesc {
                symbols: dict.address(),
                ..fixed_desc(SqlType::SYMBOL, &b_sym)
            },
        ];
        run_join_build_with_filters(
            JoinKind::INNER,
            &keys,
            &b_descs,
            3,
            &[0, dict.address()],
            &[(Arc::clone(&rf), vec![0, 1])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.state(), FilterState::Ready);

        let p_int = [1i32, 2, 3, 3];
        let p_sym = [nulls::INT, 50, 0, 1];
        let p_descs = [
            fixed_desc(SqlType::INT, &p_int),
            ColumnDesc {
                symbols: dict.address(),
                ..fixed_desc(SqlType::SYMBOL, &p_sym)
            },
        ];
        let mut out = vec![0u32; 4];
        let mut scratch = ProbeScratch::new(&alloc);
        let n =
            unsafe { rf.probe_batch(&p_descs, &[0, 1], 4, None, &mut out, &mut scratch) }.unwrap();
        out.truncate(n);
        if is_null_equal {
            assert!(out.contains(&0) && out.contains(&1) && out.contains(&2));
        } else {
            assert!(!out.contains(&0) && !out.contains(&1));
            assert!(out.contains(&2));
        }
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn composite_absent_non_nullable_partial_nulls_and_parallel_large_join() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. Composite `(INT, LONG)` probed with `layout::ABSENT` non-nullable BYTE/SHORT/BOOLEAN
    //    vs nullable LONG vs incompatible VARCHAR vs unspecified `ty = 0`.
    let b_k0 = [10i32, 20];
    let b_k1 = [0i64, 5];
    let rf = shared(
        RuntimeFilter::new(
            RuntimeFilterSpec::new(
                &[
                    RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal: false },
                    RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: false },
                ],
                &alloc,
            )
            .unwrap(),
            &alloc,
        ),
        &alloc,
    )
    .unwrap();
    let keys = [
        KeyColumn {
            ty: SqlType::INT,
            build: 0,
            probe: 0,
            is_null_equal: false,
        },
        KeyColumn {
            ty: SqlType::LONG,
            build: 1,
            probe: 1,
            is_null_equal: false,
        },
    ];
    run_join_build_with_filters(
        JoinKind::INNER,
        &keys,
        &[
            fixed_desc(SqlType::INT, &b_k0),
            fixed_desc(SqlType::LONG, &b_k1),
        ],
        2,
        &[0, 0],
        &[(Arc::clone(&rf), vec![0, 1])],
        1,
        &alloc,
    )
    .unwrap();
    assert_eq!(rf.state(), FilterState::Ready);

    let p_k0 = [10i32, 20, 30];
    let mut scratch = ProbeScratch::new(&alloc);
    let mut out = vec![0u32; 3];
    // Non-nullable BYTE/SHORT/BOOLEAN ABSENT reads as 0 -> row 0 (10, 0) MUST PASS!
    for absent_ty in [SqlType::BYTE, SqlType::SHORT] {
        let p_descs = [
            fixed_desc(SqlType::INT, &p_k0),
            ColumnDesc {
                layout: layout::ABSENT,
                ty: absent_ty.code(),
                ..ColumnDesc::default()
            },
        ];
        let n =
            unsafe { rf.probe_batch(&p_descs, &[0, 1], 3, None, &mut out, &mut scratch) }.unwrap();
        assert!(
            out[..n].contains(&0),
            "ABSENT {absent_ty:?} must read as 0 and match (10, 0)"
        );
    }
    // Nullable LONG ABSENT reads as NULL -> rejects with is_null_equal=false!
    let p_absent_long = [
        fixed_desc(SqlType::INT, &p_k0),
        ColumnDesc {
            layout: layout::ABSENT,
            ty: SqlType::LONG.code(),
            ..ColumnDesc::default()
        },
    ];
    let n = unsafe { rf.probe_batch(&p_absent_long, &[0, 1], 3, None, &mut out, &mut scratch) }
        .unwrap();
    assert_eq!(n, 0);
    // Unspecified ABSENT (`ty == 0`) defaults to key_spec.ty (LONG -> NULL) and succeeds cleanly.
    let p_absent_zero = [
        fixed_desc(SqlType::INT, &p_k0),
        ColumnDesc {
            layout: layout::ABSENT,
            ty: 0,
            ..ColumnDesc::default()
        },
    ];
    let n = unsafe { rf.probe_batch(&p_absent_zero, &[0, 1], 3, None, &mut out, &mut scratch) }
        .unwrap();
    assert_eq!(n, 0);
    // Incompatible ABSENT (`ty == VARCHAR`) MUST return Err!
    let p_absent_bad = [
        fixed_desc(SqlType::INT, &p_k0),
        ColumnDesc {
            layout: layout::ABSENT,
            ty: SqlType::VARCHAR.code(),
            ..ColumnDesc::default()
        },
    ];
    assert!(
        unsafe { rf.probe_batch(&p_absent_bad, &[0, 1], 3, None, &mut out, &mut scratch) }.is_err()
    );

    // Also test composite `(INT, BOOLEAN)` with ABSENT BOOLEAN -> reads as false (0)!
    let rf_bool = shared(
        RuntimeFilter::new(
            RuntimeFilterSpec::new(
                &[
                    RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal: false },
                    RuntimeFilterKeySpec { ty: SqlType::BOOLEAN, is_null_equal: false },
                ],
                &alloc,
            )
            .unwrap(),
            &alloc,
        ),
        &alloc,
    )
    .unwrap();
    let b_bool = [0u8, 1];
    run_join_build_with_filters(
        JoinKind::INNER,
        &[
            KeyColumn {
                ty: SqlType::INT,
                build: 0,
                probe: 0,
                is_null_equal: false,
            },
            KeyColumn {
                ty: SqlType::BOOLEAN,
                build: 1,
                probe: 1,
                is_null_equal: false,
            },
        ],
        &[
            fixed_desc(SqlType::INT, &b_k0),
            fixed_desc(SqlType::BOOLEAN, &b_bool),
        ],
        2,
        &[0, 0],
        &[(Arc::clone(&rf_bool), vec![0, 1])],
        1,
        &alloc,
    )
    .unwrap();
    let p_absent_bool = [
        fixed_desc(SqlType::INT, &p_k0),
        ColumnDesc {
            layout: layout::ABSENT,
            ty: SqlType::BOOLEAN.code(),
            ..ColumnDesc::default()
        },
    ];
    let n =
        unsafe { rf_bool.probe_batch(&p_absent_bool, &[0, 1], 3, None, &mut out, &mut scratch) }
            .unwrap();
    assert!(out[..n].contains(&0));

    // 2. Partial-NULL tuples `(1, NULL), (NULL, 1), (NULL, NULL), (1, 2)` under mixed is_null_equal.
    let t_k0 = [1i32, nulls::INT, nulls::INT, 1];
    let t_k1 = [nulls::LONG, 1i64, nulls::LONG, 2];
    for (eq0, eq1) in [(true, true), (true, false), (false, true), (false, false)] {
        let rf_p = shared(
            RuntimeFilter::new(
                RuntimeFilterSpec::new(
                    &[
                        RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal: eq0 },
                        RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: eq1 },
                    ],
                    &alloc,
                )
                .unwrap(),
                &alloc,
            ),
            &alloc,
        )
        .unwrap();
        let ks = [
            KeyColumn {
                ty: SqlType::INT,
                build: 0,
                probe: 0,
                is_null_equal: eq0,
            },
            KeyColumn {
                ty: SqlType::LONG,
                build: 1,
                probe: 1,
                is_null_equal: eq1,
            },
        ];
        let ds = [
            fixed_desc(SqlType::INT, &t_k0),
            fixed_desc(SqlType::LONG, &t_k1),
        ];
        run_join_build_with_filters(
            JoinKind::INNER,
            &ks,
            &ds,
            4,
            &[0, 0],
            &[(Arc::clone(&rf_p), vec![0, 1])],
            1,
            &alloc,
        )
        .unwrap();
        let mut p_out = vec![0u32; 4];
        let n =
            unsafe { rf_p.probe_batch(&ds, &[0, 1], 4, None, &mut p_out, &mut scratch) }.unwrap();
        p_out.truncate(n);
        // Row 3: (1, 2) always passes.
        assert!(p_out.contains(&3));
        // Row 0: (1, NULL) passes iff eq1.
        assert_eq!(p_out.contains(&0), eq1, "eq=({eq0},{eq1}) row 0");
        // Row 1: (NULL, 1) passes iff eq0.
        assert_eq!(p_out.contains(&1), eq0, "eq=({eq0},{eq1}) row 1");
        // Row 2: (NULL, NULL) passes iff eq0 && eq1.
        assert_eq!(p_out.contains(&2), eq0 && eq1, "eq=({eq0},{eq1}) row 2");
    }

    // 3. Parallel `> 65_536`-row (`70_000` rows, `4` drivers!) composite `(LONG, DOUBLE)` JoinBuild!
    let n_rows = 70_000usize;
    let big_k0: Vec<i64> = (0..n_rows as i64).map(|i| i * 3 - 50_000).collect();
    let big_k1: Vec<f64> = (0..n_rows).map(|i| (i as f64) * 0.5).collect();
    let rf_big = shared(
        RuntimeFilter::new(
            RuntimeFilterSpec::new(
                &[
                    RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: true },
                    RuntimeFilterKeySpec { ty: SqlType::DOUBLE, is_null_equal: true },
                ],
                &alloc,
            )
            .unwrap(),
            &alloc,
        ),
        &alloc,
    )
    .unwrap();
    let ks_big = [
        KeyColumn {
            ty: SqlType::LONG,
            build: 0,
            probe: 0,
            is_null_equal: true,
        },
        KeyColumn {
            ty: SqlType::DOUBLE,
            build: 1,
            probe: 1,
            is_null_equal: true,
        },
    ];
    run_join_build_with_filters(
        JoinKind::INNER,
        &ks_big,
        &[
            fixed_desc(SqlType::LONG, &big_k0),
            fixed_desc(SqlType::DOUBLE, &big_k1),
        ],
        n_rows,
        &[0, 0],
        &[(Arc::clone(&rf_big), vec![0, 1])],
        4,
        &alloc,
    )
    .unwrap();
    assert_eq!(rf_big.state(), FilterState::Ready);
    assert!(rf_big.stats().bloom_bytes > 0);
    // Probe 512 rows (256 matching + 256 non-matching) to exercise SIMD composite fold + 256-row chunks!
    let mut p0 = Vec::with_capacity(512);
    let mut p1 = Vec::with_capacity(512);
    for i in 0..256 {
        let idx = i * 250;
        p0.push(big_k0[idx]);
        p1.push(big_k1[idx]);
    }
    for i in 0..256 {
        p0.push(999_999_000 + i as i64);
        p1.push(999_999.25 + i as f64);
    }
    let mut out_big = vec![0u32; 512];
    let n_hit = unsafe {
        rf_big.probe_batch(
            &[
                fixed_desc(SqlType::LONG, &p0),
                fixed_desc(SqlType::DOUBLE, &p1),
            ],
            &[0, 1],
            512,
            None,
            &mut out_big,
            &mut scratch,
        )
    }
    .unwrap();
    out_big.truncate(n_hit);
    for i in 0..256u32 {
        assert!(
            out_big.contains(&i),
            "parallel composite false negative at {i}"
        );
    }
    assert!(
        out_big.len() < 270,
        "expected low FPP, got {}",
        out_big.len()
    );

    drop((scratch, rf, rf_bool, rf_big));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn negative_pre1970_timestamp_cross_precision_exact_bloom_and_dict() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. TIMESTAMP_MICRO filters (BOTH ExactBitset AND WordBloom) probed by >= 130 TIMESTAMP_NANO rows!
    let narrow_micros = [-2i64, -1, 0, 1];
    let wide_micros = [
        MIN_MICRO_FOR_NANO,
        -1_000_000,
        -2,
        -1,
        0,
        500_000,
        MAX_MICRO_FOR_NANO,
    ];
    for (is_exact, build_vals) in [(true, &narrow_micros[..]), (false, &wide_micros[..])] {
        let rf = RuntimeFilter::new(single_spec(SqlType::TIMESTAMP_MICRO, false, &alloc), &alloc);
        rf.build_from_i64_values(build_vals).unwrap();
        assert_eq!(rf.stats().bitset_bytes > 0, is_exact);
        assert_eq!(rf.stats().bloom_bytes > 0, !is_exact);

        let mut probe_nanos = vec![
            -2_000i64,                      // 0: exact -2 us -> hit
            -1_008,                         // 1: non-multiple (div by 8, not 125!) -> MUST miss
            -1_001,                         // 2: non-multiple -> MUST miss
            -1_000,                         // 3: exact -1 us -> hit
            -999,                           // 4: non-multiple -> MUST miss
            -1,                             // 5: non-multiple -> MUST miss
            0,                              // 6: exact 0 us -> hit
            1,                              // 7: non-multiple -> MUST miss
            1_000,                          // 8: exact +1 us -> hit in narrow, miss in wide
            MIN_MICRO_FOR_NANO * 1_000,     // 9: exact min nano -> hit in wide, miss in narrow
            MIN_MICRO_FOR_NANO * 1_000 - 1, // 10: non-multiple -> MUST miss
            MIN_MICRO_FOR_NANO * 1_000 + 1, // 11: non-multiple -> MUST miss
            MAX_MICRO_FOR_NANO * 1_000,     // 12: exact max nano -> hit in wide, miss in narrow
            i64::MIN + 1, // 13: smallest non-null i64 (not multiple of 1000) -> miss
            nulls::LONG,  // 14: NULL (is_null_equal=false) -> miss
        ];
        // Pad to 135 rows so BOTH the 64-row i64x8 SIMD loop AND tail run!
        while probe_nanos.len() < 135 {
            let idx = probe_nanos.len() as i64;
            probe_nanos.push(if idx % 3 == 0 {
                -1_000
            } else if idx % 3 == 1 {
                -1_008
            } else {
                -1_001
            });
        }
        let out = probe_single_desc(
            &rf,
            fixed_desc(SqlType::TIMESTAMP_NANO, &probe_nanos),
            probe_nanos.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert!(out.contains(&0) && out.contains(&3) && out.contains(&6));
        for must_miss in [1u32, 2, 4, 5, 7, 10, 11, 13, 14] {
            assert!(
                !out.contains(&must_miss),
                "is_exact={is_exact}: non-exact/null row {must_miss} must be rejected"
            );
        }
        if is_exact {
            assert!(out.contains(&8));
            assert!(!out.contains(&9) && !out.contains(&12));
        } else {
            assert!(out.contains(&9) && out.contains(&12));
        }
        for i in 15..135usize {
            if i % 3 == 0 {
                assert!(out.contains(&(i as u32)), "SIMD loop false negative at {i}");
            } else {
                assert!(
                    !out.contains(&(i as u32)),
                    "SIMD loop false positive at {i}"
                );
            }
        }

        // Also test Parquet `probe_i64_slice` for cross-precision TIMESTAMP_NANO on TIMESTAMP_MICRO!
        let mut bits = vec![0u64; probe_nanos.len().div_ceil(64)];
        let n = rf
            .probe_i64_slice(SqlType::TIMESTAMP_NANO, &probe_nanos, &mut bits)
            .unwrap();
        assert!(n >= 40);
        for must_hit in [0usize, 3, 6] {
            assert_ne!(bits[must_hit >> 6] & (1u64 << (must_hit & 63)), 0);
        }
        for must_miss in [1usize, 2, 4, 5, 7, 10, 11, 13, 14] {
            assert_eq!(bits[must_miss >> 6] & (1u64 << (must_miss & 63)), 0);
        }
    }

    // 2. Reverse direction: TIMESTAMP_NANO filters (BOTH ExactBitset AND WordBloom) probed by TIMESTAMP_MICRO!
    let narrow_nanos = [-2_000i64, -1_001, -1_000, 0];
    let wide_nanos = [
        MIN_MICRO_FOR_NANO * 1_000,
        -2_000,
        -1_001,
        -1_000,
        0,
        MAX_MICRO_FOR_NANO * 1_000,
    ];
    for (is_exact, build_vals) in [(true, &narrow_nanos[..]), (false, &wide_nanos[..])] {
        let rf = RuntimeFilter::new(single_spec(SqlType::TIMESTAMP_NANO, false, &alloc), &alloc);
        rf.build_from_i64_values(build_vals).unwrap();
        assert_eq!(rf.stats().bitset_bytes > 0, is_exact);

        let mut probe_micros = vec![
            MIN_MICRO_FOR_NANO - 1, // 0: underflows nano -> MUST miss
            MIN_MICRO_FOR_NANO,     // 1: hit in wide
            -2,                     // 2: hit
            -1,                     // 3: hit
            0,                      // 4: hit
            MAX_MICRO_FOR_NANO,     // 5: hit in wide
            MAX_MICRO_FOR_NANO + 1, // 6: overflows nano -> MUST miss
            nulls::LONG,            // 7: NULL -> MUST miss
        ];
        while probe_micros.len() < 130 {
            probe_micros.push(if probe_micros.len() % 2 == 0 {
                -1
            } else {
                MAX_MICRO_FOR_NANO + 5
            });
        }
        let out = probe_single_desc(
            &rf,
            fixed_desc(SqlType::TIMESTAMP_MICRO, &probe_micros),
            probe_micros.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert!(out.contains(&2) && out.contains(&3) && out.contains(&4));
        assert!(!out.contains(&0) && !out.contains(&6) && !out.contains(&7));
        if !is_exact {
            assert!(out.contains(&1) && out.contains(&5));
        }

        let mut bits = vec![0u64; probe_micros.len().div_ceil(64)];
        rf.probe_i64_slice(SqlType::TIMESTAMP_MICRO, &probe_micros, &mut bits)
            .unwrap();
        assert_eq!(bits[0] & (1 << 0), 0);
        assert_ne!(bits[0] & (1 << 2), 0);
        assert_ne!(bits[0] & (1 << 3), 0);
        assert_ne!(bits[0] & (1 << 4), 0);
        assert_eq!(bits[0] & (1 << 6), 0);
        assert_eq!(bits[0] & (1 << 7), 0);
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn text_prefix_over_64_bytes_minmax_only_and_parallel_merge() {
    let tas_base = TestAllocatorState::new();
    let alloc_base = tas_base.allocator();

    // Force `MinMaxOnly` on VARCHAR via 1-byte limit allocator (0 means unlimited in MemTracking!).
    let tas_oom = TestAllocatorState::new().with_memory_tracker();
    tas_oom.set_tracker_limit(1);
    let alloc_oom = tas_oom.allocator();

    let exact_min = "a".repeat(64);
    let trunc_min = format!("{}z", "a".repeat(64));
    let trunc_max = "z".repeat(70);
    let mut rows: Vec<Option<Vec<u8>>> = vec![
        Some(exact_min.as_bytes().to_vec()),
        Some(trunc_min.as_bytes().to_vec()),
        Some(trunc_max.as_bytes().to_vec()),
    ];
    for i in 0..70 {
        rows.push(Some(format!("m_{i:03}").into_bytes()));
    }
    let col = Column::varchar(&rows);
    let spec = RuntimeFilterSpec::new(
        &[RuntimeFilterKeySpec { ty: SqlType::VARCHAR, is_null_equal: false }],
        &alloc_base,
    )
    .unwrap();
    let rf = RuntimeFilter::new(spec, &alloc_oom);
    let plan = rf.begin_join_build(rows.len(), None);
    assert_eq!(plan, super::JoinBuildPlan::ScanRows);
    // Feed VARCHAR Views directly as a packed RowRun!
    let mut views: Vec<crate::kernel::expr::view::View> = Vec::with_capacity(rows.len());
    for r in &rows {
        let b = r.as_ref().unwrap();
        views.push(
            crate::kernel::expr::view::View::text::<crate::kernel::expr::view::Utf8>(b, false)
                .unwrap(),
        );
    }
    let run = RowRun {
        start: views.as_ptr() as *const u8,
        rows: views.len(),
    };
    unsafe {
        rf.ingest_join_run(
            run,
            std::mem::size_of::<crate::kernel::expr::view::View>(),
            &[Field {
                offset: 0,
                width: std::mem::size_of::<crate::kernel::expr::view::View>(),
                ty: SqlType::VARCHAR,
            }],
            &[None],
        )
        .unwrap();
    }
    rf.finish_join_build();
    assert_eq!(rf.state(), FilterState::MinMaxOnly);
    assert!(take_last_alloc_error().is_none());

    // Probe >64B strings against MinMaxOnly TextPrefix (max was truncated at 64B!):
    let below_min = "a".repeat(63);
    let same_prefix_as_trunc_max = format!("{}!", "z".repeat(64));
    let strictly_above_max = format!("{{{}", "a".repeat(63));
    let p_rows = vec![
        Some(below_min.as_bytes().to_vec()), // 0: < "a"*64 -> pruned!
        Some(exact_min.as_bytes().to_vec()), // 1: == min -> pass!
        Some(trunc_min.as_bytes().to_vec()), // 2: > "a"*64 -> pass!
        Some(trunc_max.as_bytes().to_vec()), // 3: == max -> pass!
        Some(same_prefix_as_trunc_max.as_bytes().to_vec()), // 4: same 64B prefix as truncated max -> MUST pass!
        Some(strictly_above_max.as_bytes().to_vec()),       // 5: > max -> pruned!
    ];
    let p_col = Column::varchar(&p_rows);
    let out = probe_single_desc(&rf, p_col.desc(), p_rows.len(), None, &alloc_base).unwrap();
    assert_eq!(out, vec![1, 2, 3, 4]);

    // Test exact 64B max (not truncated): `"z"*64 + "a"` MUST be pruned!
    let mut mm_exact = MinMax::None;
    mm_exact.update_utf8("a".repeat(64).as_bytes());
    mm_exact.update_utf8("z".repeat(64).as_bytes());
    assert!(mm_exact.contains_utf8("z".repeat(64).as_bytes()));
    assert!(!mm_exact.contains_utf8(format!("{}a", "z".repeat(64)).as_bytes()));

    // Test parallel `MinMax::merge_from` across all MinMaxKinds!
    let mut s_a = MinMax::None;
    let mut s_b = MinMax::None;
    s_a.update_signed64(10);
    s_b.update_signed64(-5);
    s_b.update_signed64(100);
    s_a.merge_from(&s_b);
    assert_eq!(s_a, MinMax::Signed64 { min: -5, max: 100 });

    let mut u_a = MinMax::None;
    let mut u_b = MinMax::None;
    u_a.update_unsigned32(50);
    u_b.update_unsigned32(u32::MAX);
    u_b.update_unsigned32(1);
    u_a.merge_from(&u_b);
    assert_eq!(u_a, MinMax::Unsigned32 { min: 1, max: u32::MAX });

    let mut f_a = MinMax::None;
    let mut f_b = MinMax::None;
    f_a.update_float64(1.0);
    f_a.update_float64(f64::NEG_INFINITY);
    f_b.update_float64(-2.5);
    f_b.update_float64(f64::INFINITY);
    f_a.merge_from(&f_b);
    assert!(f_a.contains_float64(f64::NEG_INFINITY));
    assert!(f_a.contains_float64(f64::INFINITY));
    assert!(f_a.contains_float64(-2.5));
    assert!(f_a.contains_float64(1.0));
    assert!(!f_a.contains_float64(-3.0));

    let mut d128_a = MinMax::None;
    let mut d128_b = MinMax::None;
    d128_a.update_signed128(10);
    d128_b.update_signed128(-999);
    d128_b.update_signed128(999);
    d128_a.merge_from(&d128_b);
    assert_eq!(d128_a, MinMax::Signed128 { min: -999, max: 999 });

    let mut d256_a = MinMax::None;
    let mut d256_b = MinMax::None;
    d256_a.update_signed256([0, 0, 0, 5]);
    d256_b.update_signed256([u64::MAX, u64::MAX, u64::MAX, u64::MAX]); // -1
    d256_b.update_signed256([0, 0, 0, 100]);
    d256_a.merge_from(&d256_b);
    assert_eq!(
        d256_a,
        MinMax::Signed256 {
            min: [u64::MAX, u64::MAX, u64::MAX, u64::MAX],
            max: [0, 0, 0, 100],
        }
    );

    // TextPrefix merge: exact 64B max merged with truncated 65B max with SAME 64B prefix
    // MUST mark `max_truncated = true`!
    let mut tp_a = MinMax::None;
    let mut tp_b = MinMax::None;
    tp_a.update_utf8("z".repeat(64).as_bytes());
    tp_b.update_utf8(format!("{}a", "z".repeat(64)).as_bytes());
    tp_a.merge_from(&tp_b);
    assert!(tp_a.contains_utf8(format!("{}b", "z".repeat(64)).as_bytes()));

    drop((rf, col, p_col, alloc_oom));
    assert_eq!(tas_oom.rss_mem_used(), 0);
    assert_eq!(tas_base.rss_mem_used(), 0);
}

#[test]
fn short_min_widened_probe_and_exact_bitset_extreme_64bit_bounds() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. SHORT i16::MIN (-32_768) non-nullable widened probe against INT and LONG in BOTH
    //    ExactBitset and WordBloom modes (>= 130 probe rows to exercise i16x32 SIMD)!
    let mut probe_shorts = vec![i16::MIN, -32_767, -1, 0, 100, i16::MAX];
    while probe_shorts.len() < 135 {
        probe_shorts.push(if probe_shorts.len() % 4 == 0 {
            i16::MIN
        } else {
            42
        });
    }
    for build_ty in [SqlType::INT, SqlType::LONG] {
        for (is_exact, build_vals) in [
            (true, &[-32_768i64, 100][..]),
            (false, &[-32_768i64, 100, 100_000][..]),
        ] {
            let rf = RuntimeFilter::new(single_spec(build_ty, false, &alloc), &alloc);
            rf.build_from_i64_values(build_vals).unwrap();
            assert_eq!(rf.stats().bitset_bytes > 0, is_exact);
            let out = probe_single_desc(
                &rf,
                fixed_desc(SqlType::SHORT, &probe_shorts),
                probe_shorts.len(),
                None,
                &alloc,
            )
            .unwrap();
            assert!(
                out.contains(&0) && out.contains(&4),
                "{build_ty:?} exact={is_exact}: SHORT i16::MIN (-32768) must match!"
            );
            for i in (6..probe_shorts.len()).filter(|i| i % 4 == 0) {
                assert!(
                    out.contains(&(i as u32)),
                    "{build_ty:?} exact={is_exact}: SIMD i16x32 i16::MIN false negative at {i}"
                );
            }
        }
    }

    // 2. ExactBitset extreme 64-bit bounds!
    let lo_max = i64::MIN + 1 + SMALL_BITSET_DISTANCE as i64;
    let rf_lo = RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc);
    rf_lo
        .build_from_i64_values(&[i64::MIN + 1, lo_max])
        .unwrap();
    assert!(rf_lo.stats().bitset_bytes > 0);
    assert_eq!(rf_lo.stats().bloom_bytes, 0);
    let mut p_lo = vec![
        i64::MIN,
        i64::MIN + 1,
        i64::MIN + 2,
        lo_max,
        lo_max + 1,
        i64::MAX,
    ];
    while p_lo.len() < 70 {
        p_lo.push(if p_lo.len() % 5 == 0 { i64::MIN + 1 } else { 0 });
    }
    let out_lo = probe_single_desc(
        &rf_lo,
        fixed_desc(SqlType::LONG, &p_lo),
        p_lo.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert!(!out_lo.contains(&0)); // LONG_NULL
    assert!(out_lo.contains(&1));
    assert!(!out_lo.contains(&2));
    assert!(out_lo.contains(&3));
    assert!(!out_lo.contains(&4) && !out_lo.contains(&5));

    let hi_min = i64::MAX - SMALL_BITSET_DISTANCE as i64;
    let rf_hi = RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc);
    rf_hi.build_from_i64_values(&[hi_min, i64::MAX]).unwrap();
    assert!(rf_hi.stats().bitset_bytes > 0);
    assert_eq!(rf_hi.stats().bloom_bytes, 0);
    let mut p_hi = vec![
        hi_min - 1,
        hi_min,
        i64::MAX - 1,
        i64::MAX,
        i64::MIN,
        i64::MIN + 1,
    ];
    while p_hi.len() < 70 {
        p_hi.push(if p_hi.len() % 5 == 0 { i64::MAX } else { 0 });
    }
    let out_hi = probe_single_desc(
        &rf_hi,
        fixed_desc(SqlType::LONG, &p_hi),
        p_hi.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert!(!out_hi.contains(&0));
    assert!(out_hi.contains(&1));
    assert!(!out_hi.contains(&2));
    assert!(out_hi.contains(&3));
    assert!(!out_hi.contains(&4) && !out_hi.contains(&5));

    // Full signed 64-bit span [i64::MIN + 1, i64::MAX] -> distance > 65_536 -> WordBloom (no overflow!)
    let rf_span = RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc);
    rf_span
        .build_from_i64_values(&[i64::MIN + 1, i64::MAX])
        .unwrap();
    assert_eq!(rf_span.stats().bitset_bytes, 0);
    assert!(rf_span.stats().bloom_bytes > 0);
    let out_span = probe_single_desc(
        &rf_span,
        fixed_desc(SqlType::LONG, &[i64::MIN, i64::MIN + 1, 0, i64::MAX]),
        4,
        None,
        &alloc,
    )
    .unwrap();
    assert!(!out_span.contains(&0));
    assert!(out_span.contains(&1) && out_span.contains(&3));

    drop((rf_lo, rf_hi, rf_span));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn parquet_dict_slice_helpers_all_types_states_and_rejections() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. Unbuilt rejection on ALL 6 slice helpers!
    let rf_unbuilt = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    let mut b1 = [0u64; 1];
    assert!(rf_unbuilt
        .probe_i64_slice(SqlType::LONG, &[1], &mut b1)
        .is_err());
    assert!(rf_unbuilt
        .probe_i32_slice(SqlType::INT, &[1], &mut b1)
        .is_err());
    assert!(rf_unbuilt.probe_f32_slice(&[1.0], &mut b1).is_err());
    assert!(rf_unbuilt.probe_f64_slice(&[1.0], &mut b1).is_err());
    assert!(rf_unbuilt
        .probe_fixed_bytes_slice(SqlType::UUID, 16, &[0u8; 16], &mut b1)
        .is_err());
    assert!(rf_unbuilt
        .probe_utf8_slices(&[Some(b"a")], &mut b1)
        .is_err());

    // 2. Empty and Bypassed states on all slice helpers!
    let rf_empty = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_empty.set_empty().unwrap();
    b1[0] = u64::MAX;
    assert_eq!(
        rf_empty
            .probe_i64_slice(SqlType::LONG, &[1, 2], &mut b1)
            .unwrap(),
        0
    );
    assert_eq!(b1[0], 0);
    assert_eq!(
        rf_empty
            .probe_i32_slice(SqlType::INT, &[1, 2], &mut b1)
            .unwrap(),
        0
    );

    let rf_bypass = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_bypass.set_bypassed();
    assert_eq!(
        rf_bypass
            .probe_i64_slice(SqlType::LONG, &[1, 2, 3], &mut b1)
            .unwrap(),
        3
    );
    assert_eq!(b1[0], 0b111);
    assert_eq!(
        rf_bypass
            .probe_i32_slice(SqlType::INT, &[1, 2, 3], &mut b1)
            .unwrap(),
        3
    );
    assert_eq!(b1[0], 0b111);

    // 3. Element-type rejections!
    let rf_l = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_l.build_from_i64_values(&[10, 20]).unwrap();
    assert!(rf_l.probe_i32_slice(SqlType::LONG, &[10], &mut b1).is_err());
    assert!(rf_l
        .probe_i32_slice(SqlType::DOUBLE, &[10], &mut b1)
        .is_err());
    assert!(rf_l
        .probe_i32_slice(SqlType::VARCHAR, &[10], &mut b1)
        .is_err());
    assert!(rf_l.probe_i64_slice(SqlType::INT, &[10], &mut b1).is_err());
    assert!(rf_l
        .probe_i64_slice(SqlType::FLOAT, &[10], &mut b1)
        .is_err());
    assert!(rf_l
        .probe_i64_slice(SqlType::VARCHAR, &[10], &mut b1)
        .is_err());
    assert!(rf_l
        .probe_fixed_bytes_slice(SqlType::LONG, 8, &[0u8; 8], &mut b1)
        .is_err());

    // 4. `probe_i32_slice` across ALL supported narrow/32-bit types (>= 70 entries each)!
    // BOOLEAN
    {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::BOOLEAN, false, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let b = [1u8];
        run_join_build_with_filters(
            JoinKind::INNER,
            &[KeyColumn {
                ty: SqlType::BOOLEAN,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }],
            &[fixed_desc(SqlType::BOOLEAN, &b)],
            1,
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let vals: Vec<i32> = (0..70).map(|i| if i % 2 == 0 { 0 } else { 5 }).collect();
        let mut bits = [0u64; 2];
        let n = rf
            .probe_i32_slice(SqlType::BOOLEAN, &vals, &mut bits)
            .unwrap();
        assert_eq!(n, 35);
    }
    // BYTE (-128 non-nullable) & SHORT (-32768 non-nullable)
    for (ty, hit_val) in [
        (SqlType::BYTE, i8::MIN as i32),
        (SqlType::SHORT, i16::MIN as i32),
    ] {
        let rf = RuntimeFilter::new(single_spec(ty, false, &alloc), &alloc);
        rf.build_from_i64_values(&[hit_val as i64]).unwrap();
        let mut vals = vec![0i32; 70];
        vals[0] = hit_val;
        vals[65] = hit_val;
        let mut bits = [0u64; 2];
        let n = rf.probe_i32_slice(ty, &vals, &mut bits).unwrap();
        assert_eq!(n, 2, "probe_i32_slice {ty:?} non-nullable MIN");
        assert_eq!(bits[0], 1);
        assert_eq!(bits[1], 1 << 1);
    }
    // CHAR (0 = NULL), IPV4 (0 = NULL, unsigned > i32::MAX), DECIMAL8/16/32, GEOBYTE/SHORT/INT
    {
        // IPV4 unsigned > i32::MAX (0xF000_0001u32 as i32 is negative!)
        let ip_hi = 0xF000_0001u32;
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::IPV4, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let b = [0u32, ip_hi];
        run_join_build_with_filters(
            JoinKind::INNER,
            &[KeyColumn {
                ty: SqlType::IPV4,
                build: 0,
                probe: 0,
                is_null_equal: true,
            }],
            &[fixed_desc(SqlType::IPV4, &b)],
            2,
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let mut vals = vec![1i32; 70];
        vals[0] = 0; // NULL
        vals[1] = ip_hi as i32;
        let mut bits = [0u64; 2];
        rf.probe_i32_slice(SqlType::IPV4, &vals, &mut bits).unwrap();
        assert_ne!(bits[0] & 1, 0);
        assert_ne!(bits[0] & 2, 0);
        assert_eq!(bits[0] & 4, 0);
    }
    {
        // CHAR
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::CHAR, false, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let b = [b'Z' as u16];
        run_join_build_with_filters(
            JoinKind::INNER,
            &[KeyColumn {
                ty: SqlType::CHAR,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }],
            &[fixed_desc(SqlType::CHAR, &b)],
            1,
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let mut vals = vec![b'A' as i32; 70];
        vals[0] = 0; // NULL
        vals[2] = b'Z' as i32;
        let mut bits = [0u64; 2];
        let n = rf.probe_i32_slice(SqlType::CHAR, &vals, &mut bits).unwrap();
        assert_eq!(n, 1);
        assert_eq!(bits[0], 1 << 2);
    }
    let d8 = SqlType::decimal_in(tag::DECIMAL8, 2, 0);
    let d16 = SqlType::decimal_in(tag::DECIMAL16, 4, 0);
    let d32 = SqlType::decimal_in(tag::DECIMAL32, 9, 0);
    let d64 = SqlType::decimal_in(tag::DECIMAL64, 18, 0);
    let d128 = SqlType::decimal_in(tag::DECIMAL128, 30, 0);
    let d256 = SqlType::decimal_in(tag::DECIMAL256, 50, 0);
    let geo8 = SqlType::geohash(5);
    let geo16 = SqlType::geohash(12);
    let geo32 = SqlType::geohash(25);
    let geo64 = SqlType::geohash(50);
    let interval_ty = SqlType::of(tag::INTERVAL as i32);

    for (ty, null_i32) in [
        (d8, i8::MIN as i32),
        (d16, i16::MIN as i32),
        (d32, i32::MIN),
        (geo8, -1i32),
        (geo16, -1i32),
        (geo32, -1i32),
    ] {
        let rf = RuntimeFilter::new(single_spec(ty, true, &alloc), &alloc);
        rf.build_from_i64_values(&[null_i32 as i64, 7, 42]).unwrap();
        let mut vals = vec![10i32; 70];
        vals[0] = null_i32;
        vals[1] = 7;
        vals[66] = 42;
        let mut bits = [0u64; 2];
        rf.probe_i32_slice(ty, &vals, &mut bits).unwrap();
        assert_ne!(bits[0] & 1, 0, "{ty:?} NULL must match");
        assert_ne!(bits[0] & 2, 0, "{ty:?} 7 must match");
        assert_ne!(bits[1] & (1 << 2), 0, "{ty:?} 42 must match");
    }

    // 5. `probe_i64_slice` on DATE, DECIMAL64, GEOLONG (`-1` = NULL)!
    for (ty, null_i64) in [
        (SqlType::DATE, nulls::LONG),
        (d64, nulls::LONG),
        (geo64, -1i64),
    ] {
        let rf = RuntimeFilter::new(single_spec(ty, true, &alloc), &alloc);
        rf.build_from_i64_values(&[null_i64, 100, 100_000]).unwrap();
        let mut vals = vec![50i64; 70];
        vals[0] = null_i64;
        vals[1] = 100;
        vals[65] = 100_000;
        let mut bits = [0u64; 2];
        rf.probe_i64_slice(ty, &vals, &mut bits).unwrap();
        assert_ne!(bits[0] & 1, 0, "{ty:?} NULL must match");
        assert_ne!(bits[0] & 2, 0, "{ty:?} 100 must match");
        assert_ne!(bits[1] & 2, 0, "{ty:?} 100_000 must match");
    }

    // 6. `probe_f32_slice` & `probe_f64_slice` with -0.0, +0.0, +/-Inf, NaN (>= 70 entries)!
    {
        let rf32 = shared(
            RuntimeFilter::new(single_spec(SqlType::FLOAT, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let b32 = [-0.0f32, f32::NEG_INFINITY, f32::INFINITY, f32::NAN, 3.25];
        run_join_build_with_filters(
            JoinKind::INNER,
            &[KeyColumn {
                ty: SqlType::FLOAT,
                build: 0,
                probe: 0,
                is_null_equal: true,
            }],
            &[fixed_desc(SqlType::FLOAT, &b32)],
            b32.len(),
            &[0],
            &[(Arc::clone(&rf32), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let mut v32 = vec![99.0f32; 70];
        v32[0] = -0.0;
        v32[1] = 0.0; // +0.0 != -0.0 bitwise in QuestDB!
        v32[2] = f32::NEG_INFINITY;
        v32[3] = f32::INFINITY;
        v32[4] = f32::NAN;
        v32[66] = 3.25;
        let mut bits = [0u64; 2];
        rf32.probe_f32_slice(&v32, &mut bits).unwrap();
        assert_ne!(bits[0] & (1 << 0), 0, "f32 -0.0");
        assert_ne!(bits[0] & (1 << 2), 0, "f32 -Inf");
        assert_ne!(bits[0] & (1 << 3), 0, "f32 +Inf");
        assert_ne!(bits[0] & (1 << 4), 0, "f32 NaN");
        assert_ne!(bits[1] & (1 << 2), 0, "f32 3.25");
        assert_eq!(bits[0] & (1 << 5), 0, "f32 99.0 out of range");

        let rf64 = shared(
            RuntimeFilter::new(single_spec(SqlType::DOUBLE, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let b64 = [-0.0f64, f64::NEG_INFINITY, f64::INFINITY, f64::NAN, 7.5];
        run_join_build_with_filters(
            JoinKind::INNER,
            &[KeyColumn {
                ty: SqlType::DOUBLE,
                build: 0,
                probe: 0,
                is_null_equal: true,
            }],
            &[fixed_desc(SqlType::DOUBLE, &b64)],
            b64.len(),
            &[0],
            &[(Arc::clone(&rf64), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let mut v64 = vec![99.0f64; 70];
        v64[0] = -0.0;
        v64[2] = f64::NEG_INFINITY;
        v64[3] = f64::INFINITY;
        v64[4] = f64::NAN;
        v64[66] = 7.5;
        let mut bits64 = [0u64; 2];
        rf64.probe_f64_slice(&v64, &mut bits64).unwrap();
        assert_ne!(bits64[0] & (1 << 0), 0);
        assert_ne!(bits64[0] & (1 << 2), 0);
        assert_ne!(bits64[0] & (1 << 3), 0);
        assert_ne!(bits64[0] & (1 << 4), 0);
        assert_ne!(bits64[1] & (1 << 2), 0);
        assert_eq!(bits64[0] & (1 << 5), 0);
    }

    // 7. `probe_fixed_bytes_slice` on INTERVAL, DECIMAL128, UUID, LONG128, DECIMAL256, LONG256!
    {
        // INTERVAL (16B: [lo_i64, hi_i64], NULL = [i64::MIN, i64::MIN])
        let rf_iv = shared(
            RuntimeFilter::new(single_spec(interval_ty, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let b_iv = [[10i64, 20i64], [nulls::LONG, nulls::LONG]];
        run_join_build_with_filters(
            JoinKind::INNER,
            &[KeyColumn {
                ty: interval_ty,
                build: 0,
                probe: 0,
                is_null_equal: true,
            }],
            &[fixed_desc(interval_ty, &b_iv)],
            2,
            &[0],
            &[(Arc::clone(&rf_iv), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let mut p_iv = vec![[1i64, 2i64]; 70];
        p_iv[0] = [10, 20];
        p_iv[1] = [nulls::LONG, nulls::LONG];
        p_iv[66] = [10, 20];
        let p_bytes =
            unsafe { std::slice::from_raw_parts(p_iv.as_ptr() as *const u8, p_iv.len() * 16) };
        let mut bits = [0u64; 2];
        rf_iv
            .probe_fixed_bytes_slice(interval_ty, 16, p_bytes, &mut bits)
            .unwrap();
        assert_ne!(bits[0] & 1, 0, "INTERVAL [10, 20] must hit");
        assert_ne!(bits[0] & 2, 0, "INTERVAL NULL must hit");
        assert_ne!(bits[1] & (1 << 2), 0, "INTERVAL row 66 must hit");
        assert_eq!(bits[0] & 4, 0, "INTERVAL [1, 2] must miss");
        // Wrong width (32 instead of 16) rejected!
        assert!(rf_iv
            .probe_fixed_bytes_slice(interval_ty, 32, &p_bytes[..32], &mut bits)
            .is_err());
    }
    for ty in [d128, SqlType::UUID, SqlType::LONG128] {
        let rf = shared(
            RuntimeFilter::new(single_spec(ty, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let v_hit = if ty == d128 {
            i128_to_decimal128(12345)
        } else {
            [11u64, 22u64]
        };
        let v_null = if ty == d128 {
            [i64::MIN as u64, 0u64]
        } else {
            [nulls::LONG as u64, nulls::LONG as u64]
        };
        let b = [v_hit, v_null];
        run_join_build_with_filters(
            JoinKind::INNER,
            &[KeyColumn { ty, build: 0, probe: 0, is_null_equal: true }],
            &[fixed_desc(ty, &b)],
            2,
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let mut p = vec![[99u64, 99u64]; 70];
        p[0] = v_hit;
        p[1] = v_null;
        let bytes = unsafe { std::slice::from_raw_parts(p.as_ptr() as *const u8, p.len() * 16) };
        let mut bits = [0u64; 2];
        rf.probe_fixed_bytes_slice(ty, 16, bytes, &mut bits)
            .unwrap();
        assert_ne!(bits[0] & 1, 0, "{ty:?} hit");
        assert_ne!(bits[0] & 2, 0, "{ty:?} null");
    }
    for ty in [d256, SqlType::LONG256] {
        let rf = shared(
            RuntimeFilter::new(single_spec(ty, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let v_hit = [1u64, 2, 3, 4];
        let v_null = if ty == d256 {
            [i64::MIN as u64, 0, 0, 0]
        } else {
            [nulls::LONG as u64; 4]
        };
        let b = [v_hit, v_null];
        run_join_build_with_filters(
            JoinKind::INNER,
            &[KeyColumn { ty, build: 0, probe: 0, is_null_equal: true }],
            &[fixed_desc(ty, &b)],
            2,
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let mut p = vec![[7u64, 8, 9, 10]; 70];
        p[0] = v_hit;
        p[1] = v_null;
        let bytes = unsafe { std::slice::from_raw_parts(p.as_ptr() as *const u8, p.len() * 32) };
        let mut bits = [0u64; 2];
        rf.probe_fixed_bytes_slice(ty, 32, bytes, &mut bits)
            .unwrap();
        assert_ne!(bits[0] & 1, 0, "{ty:?} hit");
        assert_ne!(bits[0] & 2, 0, "{ty:?} null");
    }

    drop((rf_unbuilt, rf_empty, rf_bypass, rf_l));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn pipeline_dynamic_filter_edge_cases() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    let vals: Vec<i64> = (0..5_000).collect();
    let descs = [fixed_desc(SqlType::LONG, &vals)];
    let mut pipe = Pipeline::new(&alloc);
    let mut out = RowBatch::new(&alloc);

    // 1. Unbuilt returns Err!
    let rf_unbuilt = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    unsafe {
        pipe.begin(&descs, 10, 1, Sizing { bytes: 0, is_first: true })
            .unwrap()
    };
    assert!(unsafe {
        pipe.next(
            &mut |_| Ok(Step::DynamicFilter { filter: &rf_unbuilt, key_columns: &[0] }),
            Use { lifetime: Lifetime::Batch, rows: usize::MAX },
            &mut out,
        )
    }
    .is_err());

    // 2. Empty & Bypassed STILL validate `key_columns` and column type compatibility!
    let rf_empty = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_empty.set_empty().unwrap();
    let rf_bypass = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_bypass.set_bypassed();
    let vcol_rows = vec![Some(b"abc".to_vec()); 4];
    let vcol = Column::varchar(&vcol_rows);
    let bad_descs = [vcol.desc()];
    for rf_check in [&rf_empty, &rf_bypass] {
        // Empty key_columns (`column_count = 0`) -> Err!
        unsafe {
            pipe.begin(&descs, 4, 1, Sizing { bytes: 0, is_first: true })
                .unwrap()
        };
        assert!(unsafe {
            pipe.next(
                &mut |_| Ok(Step::DynamicFilter { filter: rf_check, key_columns: &[] }),
                Use { lifetime: Lifetime::Batch, rows: usize::MAX },
                &mut out,
            )
        }
        .is_err());
        // Incompatible VARCHAR column against LONG filter -> Err!
        unsafe {
            pipe.begin(&bad_descs, 4, 1, Sizing { bytes: 0, is_first: true })
                .unwrap()
        };
        assert!(unsafe {
            pipe.next(
                &mut |_| Ok(Step::DynamicFilter { filter: rf_check, key_columns: &[0] }),
                Use { lifetime: Lifetime::Batch, rows: usize::MAX },
                &mut out,
            )
        }
        .is_err());
    }

    // 3. Empty & Ready preserve CellError rows in Pipeline!
    let errs = [CellError {
        row: 3,
        kind: ErrorKind::InconvertibleChar as u16,
        position: 1,
        ..CellError::default()
    }];
    let err_descs = [ColumnDesc {
        errors: errs.as_ptr() as u64,
        error_count: 1,
        ..fixed_desc(SqlType::LONG, &vals[..10])
    }];
    unsafe {
        pipe.begin(&err_descs, 10, 1, Sizing { bytes: 0, is_first: true })
            .unwrap()
    };
    let mut err_rows = 0;
    loop {
        let p = unsafe {
            pipe.next(
                &mut |_| Ok(Step::DynamicFilter { filter: &rf_empty, key_columns: &[0] }),
                Use { lifetime: Lifetime::Batch, rows: usize::MAX },
                &mut out,
            )
        }
        .unwrap();
        err_rows += out.rows();
        if p == Progress::NeedsInput {
            break;
        }
    }
    assert_eq!(
        err_rows, 1,
        "Empty filter in Pipeline must preserve errored row 3"
    );

    let rf_ready = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_ready.build_from_i64_values(&[1, 5]).unwrap();
    unsafe {
        pipe.begin(&err_descs, 10, 1, Sizing { bytes: 0, is_first: true })
            .unwrap()
    };
    let mut ready_rows = 0;
    loop {
        let p = unsafe {
            pipe.next(
                &mut |_| Ok(Step::DynamicFilter { filter: &rf_ready, key_columns: &[0] }),
                Use { lifetime: Lifetime::Batch, rows: usize::MAX },
                &mut out,
            )
        }
        .unwrap();
        ready_rows += out.rows();
        if p == Progress::NeedsInput {
            break;
        }
    }
    assert_eq!(
        ready_rows, 3,
        "Ready filter keeps hits {{1, 5}} + errored row 3"
    );

    // 4. Bypassed with 5_000 rows (> BATCH_ROWS = 2048!) spans multiple next() calls cleanly!
    unsafe {
        pipe.begin(&descs, 5_000, 1, Sizing { bytes: 0, is_first: true })
            .unwrap()
    };
    let mut total_bypass = 0;
    let mut turns = 0;
    loop {
        let p = unsafe {
            pipe.next(
                &mut |_| Ok(Step::DynamicFilter { filter: &rf_bypass, key_columns: &[0] }),
                Use { lifetime: Lifetime::Batch, rows: usize::MAX },
                &mut out,
            )
        }
        .unwrap();
        total_bypass += out.rows();
        turns += 1;
        if p == Progress::NeedsInput {
            break;
        }
    }
    assert_eq!(total_bypass, 5_000);
    assert!(
        turns >= 2,
        "5_000 rows should span multiple BATCH_ROWS turns"
    );

    // 5. MinMaxOnly inside Pipeline filters properly!
    let tas_oom = TestAllocatorState::new().with_memory_tracker();
    tas_oom.set_tracker_limit(1);
    let rf_mm = RuntimeFilter::new(
        RuntimeFilterSpec::new(
            &[RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: false }],
            &alloc,
        )
        .unwrap(),
        &tas_oom.allocator(),
    );
    rf_mm.build_from_i64_values(&[100, 200]).unwrap();
    assert_eq!(rf_mm.state(), FilterState::MinMaxOnly);
    unsafe {
        pipe.begin(&descs, 500, 1, Sizing { bytes: 0, is_first: true })
            .unwrap()
    };
    let mut mm_rows = 0;
    loop {
        let p = unsafe {
            pipe.next(
                &mut |_| Ok(Step::DynamicFilter { filter: &rf_mm, key_columns: &[0] }),
                Use { lifetime: Lifetime::Batch, rows: usize::MAX },
                &mut out,
            )
        }
        .unwrap();
        mm_rows += out.rows();
        if p == Progress::NeedsInput {
            break;
        }
    }
    assert_eq!(mm_rows, 101); // [100..=200]

    // 6. Multi-filter chain `[DynamicFilter(rf1) -> DynamicFilter(rf2)]`!
    let rf_c1 = RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc);
    rf_c1.build_from_i64_values(&[10, 20, 30, 40]).unwrap();
    let rf_c2 = RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc);
    rf_c2.build_from_i64_values(&[20, 40, 60]).unwrap();
    unsafe {
        pipe.begin(&descs, 100, 2, Sizing { bytes: 0, is_first: true })
            .unwrap()
    };
    let mut chain_vals = Vec::new();
    loop {
        let p = unsafe {
            pipe.next(
                &mut |at| match at {
                    0 => Ok(Step::DynamicFilter { filter: &rf_c1, key_columns: &[0] }),
                    1 => Ok(Step::DynamicFilter { filter: &rf_c2, key_columns: &[0] }),
                    _ => unreachable!(),
                },
                Use { lifetime: Lifetime::Batch, rows: usize::MAX },
                &mut out,
            )
        }
        .unwrap();
        if out.rows() > 0 {
            for r in crate::kernel::fixtures::read(out.columns(), out.rows()) {
                chain_vals.push(i64::from_le_bytes(
                    r[0].as_ref().unwrap()[..8].try_into().unwrap(),
                ));
            }
        }
        if p == Progress::NeedsInput {
            break;
        }
    }
    assert_eq!(chain_vals, vec![20, 40]);

    drop((
        pipe, out, rf_unbuilt, rf_empty, rf_bypass, rf_ready, rf_mm, rf_c1, rf_c2, vcol,
    ));
    assert_eq!(tas_oom.rss_mem_used(), 0);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn concurrency_lifecycle_join_kinds_oom_merge_and_inactive_safe_apis() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. Safe-API calls on inactive ExactBitset & WordBloom must never panic or UB!
    let empty_bs = ExactBitset::empty(&alloc);
    assert!(!empty_bs.contains_raw(0));
    assert_eq!(
        empty_bs.probe_i64_word(&[0, 1, nulls::LONG], Some(nulls::LONG), false),
        0
    );
    assert_eq!(
        empty_bs.probe_i32_word(&[0, 1, nulls::INT], Some(nulls::INT), false),
        0
    );
    assert_eq!(empty_bs.probe_i16_word(&[0, i16::MIN], None, false), 0);
    assert_eq!(empty_bs.probe_i8_word(&[0, i8::MIN], None, false), 0);
    assert_eq!(empty_bs.probe_u32_word(&[0, 1], false), 0);
    assert_eq!(empty_bs.probe_u16_word(&[0, 1], false), 0);
    let mut empty_bl = WordBloom::empty(&alloc);
    empty_bl.insert_hash(0x1234_5678_9abc_def0);
    empty_bl.insert_hash_atomic(0x1234_5678_9abc_def0);
    assert!(!empty_bl.is_active());
    drop((empty_bs, empty_bl));

    // 2. Hostile Rust API calls: invalid SqlType, post-Ready set_empty / build_from_i64_values,
    //    duplicate key_indices, duplicate Arc attach, attaching non-Unbuilt filter.
    assert!(RuntimeFilterSpec::new(
        &[RuntimeFilterKeySpec { ty: SqlType::UNDEFINED, is_null_equal: true }],
        &alloc
    )
    .is_err());
    assert!(RuntimeFilterSpec::new(
        &[RuntimeFilterKeySpec {
            ty: SqlType::of(tag::RECORD as i32),
            is_null_equal: true
        }],
        &alloc
    )
    .is_err());
    let rf_once = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_once.build_from_i64_values(&[1, 2]).unwrap();
    assert!(rf_once.set_empty().is_err());
    assert!(rf_once.build_from_i64_values(&[3, 4]).is_err());
    drop(rf_once);

    // 3. Parallel > 65_536-row JoinBuild (large prefetching Bloom!) + 4 concurrent probe threads
    //    exercising BOTH dense and sparse (<= 8 candidates) 256-row chunks!
    // Stride 200 gives a range of 36M, more bits than an exact bitset may have beside a
    // WordBloom of 512 KiB for 180_000 distinct keys -> needs_prefetch() == true!
    let big_keys: Vec<i64> = (0..180_000i64).map(|i| i * 200 - 1_000_000).collect();
    let rf_par = shared(
        RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    let key = [KeyColumn {
        ty: SqlType::LONG,
        build: 0,
        probe: 0,
        is_null_equal: false,
    }];
    let (_spec_p, _build_p) = run_join_build_with_filters(
        JoinKind::INNER,
        &key,
        &[fixed_desc(SqlType::LONG, &big_keys)],
        big_keys.len(),
        &[0],
        &[(Arc::clone(&rf_par), vec![0])],
        4,
        &alloc,
    )
    .unwrap();
    assert_eq!(rf_par.state(), FilterState::Ready);
    assert!(
        rf_par.stats().bloom_bytes > PREFETCH_THRESHOLD_BYTES as u64,
        "expected prefetching Bloom (>256 KiB), got {}",
        rf_par.stats().bloom_bytes
    );

    // Dense 512-row batch + sparse 512-row batch (only 2 in-range rows per 256-row chunk -> hits sparse bypass!)
    let mut dense_probe: Vec<i64> = (0..256).map(|i| big_keys[i * 500]).collect();
    dense_probe.extend((0..256).map(|i| 40_000_000 + i as i64));
    let mut sparse_probe = vec![99_999_999i64; 512];
    sparse_probe[10] = big_keys[0];
    sparse_probe[300] = big_keys[100_000];
    thread::scope(|s| {
        let mut hs = Vec::new();
        for _ in 0..4 {
            let rf_c = Arc::clone(&rf_par);
            let a = alloc.clone();
            let dp = &dense_probe;
            let sp = &sparse_probe;
            hs.push(s.spawn(move || {
                let od =
                    probe_single_desc(&rf_c, fixed_desc(SqlType::LONG, dp), dp.len(), None, &a)
                        .unwrap();
                for i in 0..256u32 {
                    assert!(od.contains(&i));
                }
                let os =
                    probe_single_desc(&rf_c, fixed_desc(SqlType::LONG, sp), sp.len(), None, &a)
                        .unwrap();
                assert_eq!(os, vec![10, 300]);
            }));
        }
        for h in hs {
            h.join().unwrap();
        }
    });
    drop((_spec_p, _build_p, rf_par));

    // 4. Build::renew + RuntimeFilter::renew_in_place in BOTH orders!
    let spec_r = shared(
        crate::kernel::join::JoinSpec::new(
            SpecParts {
                kind: JoinKind::INNER,
                keys: &key,
                stored: &[],
                output: &[],
                deferred: None,
                residual: None,
                extension: Extension::ByKeys,
                is_counting: false,
                extremes: None,
            },
            &alloc,
        )
        .unwrap(),
        &alloc,
    )
    .unwrap();
    let mut build_r = Build::new(Arc::clone(&spec_r), 8, 0, &alloc).unwrap();
    let mut drv_r = BuildDriver::new(Arc::clone(&spec_r), &alloc).unwrap();
    let rf_r = shared(
        RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    for round in 0..3 {
        let vals = [100i64 * (round + 1), 200 * (round + 1)];
        build_r
            .attach_runtime_filter(Arc::clone(&rf_r), &[0])
            .unwrap();
        assert!(unsafe {
            drv_r.push(
                build_r.partitioning(),
                &[fixed_desc(SqlType::LONG, &vals)],
                2,
                &[0],
            )
        }
        .unwrap());
        build_r.finish(&mut drv_r).unwrap();
        loop {
            let t = unsafe { build_r.next_round(&[0], 1) }.unwrap();
            if t == 0 {
                break;
            }
            for i in 0..t {
                build_r.merge(&mut drv_r, i).unwrap();
            }
        }
        assert_eq!(rf_r.state(), FilterState::Ready);
        let out =
            probe_single_desc(&rf_r, fixed_desc(SqlType::LONG, &vals), 2, None, &alloc).unwrap();
        assert_eq!(out, vec![0, 1]);
        if round == 0 {
            // Order A: Build::renew first, RuntimeFilter::renew_in_place second.
            build_r.renew(8, &mut Excess::new(0)).unwrap();
            rf_r.renew_in_place(&mut Excess::new(0));
        } else {
            // Order B: RuntimeFilter::renew_in_place first, Build::renew second.
            rf_r.renew_in_place(&mut Excess::new(usize::MAX));
            build_r.renew(8, &mut Excess::new(usize::MAX)).unwrap();
        }
        assert_eq!(rf_r.state(), FilterState::Unbuilt);
    }
    drop((build_r, drv_r, rf_r, spec_r));

    // 5. Mid-push failure (CellError on key column -> push returns Ok(false)) leaves filter Unbuilt!
    {
        let spec_e = shared(
            crate::kernel::join::JoinSpec::new(
                SpecParts {
                    kind: JoinKind::INNER,
                    keys: &key,
                    stored: &[],
                    output: &[],
                    deferred: None,
                    residual: None,
                    extension: Extension::ByKeys,
                    is_counting: false,
                    extremes: None,
                },
                &alloc,
            )
            .unwrap(),
            &alloc,
        )
        .unwrap();
        let build_e = Build::new(Arc::clone(&spec_e), 4, 0, &alloc).unwrap();
        let mut drv_e = BuildDriver::new(Arc::clone(&spec_e), &alloc).unwrap();
        let rf_e = shared(
            RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        build_e
            .attach_runtime_filter(Arc::clone(&rf_e), &[0])
            .unwrap();
        let errs = [CellError {
            row: 1,
            kind: ErrorKind::InconvertibleChar as u16,
            position: 0,
            ..CellError::default()
        }];
        let bad_b = [1i64, 2, 3, 4];
        let bad_desc = ColumnDesc {
            errors: errs.as_ptr() as u64,
            error_count: 1,
            ..fixed_desc(SqlType::LONG, &bad_b)
        };
        let pushed = unsafe { drv_e.push(build_e.partitioning(), &[bad_desc], 4, &[0]) }.unwrap();
        assert!(!pushed, "CellError in key column aborts push");
        assert_eq!(rf_e.state(), FilterState::Unbuilt);
        drop((drv_e, build_e, spec_e, rf_e));
    }

    // 6. RIGHT, LEFT, Anti, BuildSemi, BuildAnti JoinKinds with attached RuntimeFilter!
    for kind in [
        JoinKind::Pairs { keeps_probe: false, keeps_build: true }, // RIGHT
        JoinKind::Pairs { keeps_probe: true, keeps_build: false }, // LEFT
        JoinKind::Anti,
        JoinKind::BuildSemi,
        JoinKind::BuildAnti,
    ] {
        let rf_k = shared(
            RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let b_vals = [10i64, 20, 30];
        run_join_build_with_filters(
            kind,
            &key,
            &[fixed_desc(SqlType::LONG, &b_vals)],
            b_vals.len(),
            &[0],
            &[(Arc::clone(&rf_k), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf_k.state(), FilterState::Ready, "JoinKind {kind:?}");
        let out = probe_single_desc(
            &rf_k,
            fixed_desc(SqlType::LONG, &[5i64, 10, 25, 30]),
            4,
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(out, vec![1, 3], "JoinKind {kind:?} probe");
    }

    // 7. Deterministic OOM specifically inside (a) `plan_runtime_filters` AND
    //    (b) parallel `Task::PopulateFilters`: BOTH must degrade without failing the join and
    //    with 0 leaked bytes (asserting real degradation, never vacuous Ready)!
    {
        // (a) `plan_runtime_filters` OOM on a `140_000`-row `(LONG, VARCHAR)` `drivers = 4` build
        //     with TWO attached filters on the SAME `QdbAllocator`:
        //       - `rf_v` (single-key VARCHAR, Bloom = 262_144 bytes -> degrades to `MinMaxOnly`
        //         on Bloom OOM or `Bypassed` on `plan_runtime_filters_inner` AcVec OOM), and
        //       - `rf_c` (composite `(LONG, VARCHAR)`, Bloom = 262_144 bytes -> `Bypassed` on OOM).
        //     Step `limit = used + size` from the exact `MemoryLimitExceeded` error (same pattern
        //     as `breach_everywhere`, zero unshared-byte drift!) until Round 0 `next_round` first
        //     succeeds `Ok(tasks_0)`. At `first_ok_limit`, `plan_runtime_filters` hits OOM cleanly
        //     without failing the join; at `first_ok_limit + 32_768` (still far below the 262_144B
        //     Blooms), `rf_v` degrades to `MinMaxOnly` while `rf_c` degrades to `Bypassed`!
        let oom_n = 140_000usize;
        let oom_longs: Vec<i64> = (0..oom_n as i64).map(|i| i * 1_000).collect();
        let oom_varchars: Vec<Option<Vec<u8>>> = (0..oom_n)
            .map(|i| Some(format!("v_{i:06}").into_bytes()))
            .collect();
        let oom_vcol = Column::varchar(&oom_varchars);
        let oom_keys = [
            KeyColumn {
                ty: SqlType::LONG,
                build: 0,
                probe: 0,
                is_null_equal: false,
            },
            KeyColumn {
                ty: SqlType::VARCHAR,
                build: 1,
                probe: 1,
                is_null_equal: false,
            },
        ];
        let oom_descs = [fixed_desc(SqlType::LONG, &oom_longs), oom_vcol.desc()];
        let q_v = Column::varchar(&[
            Some(b"v_000000".to_vec()),
            Some(b"v_070000".to_vec()),
            Some(b"v_139999".to_vec()),
            Some(b"zzzzzz".to_vec()),
        ]);
        let q_l = [0i64, 70_000_000, ((oom_n - 1) as i64) * 1_000, 999_999_999];

        let run_round0_at_limit = |limit: usize| -> Result<(FilterState, FilterState), usize> {
            let tas_m = TestAllocatorState::new().with_memory_tracker();
            tas_m.set_tracker_limit(usize::MAX);
            let a_m = tas_m.allocator();
            let spec_m = shared(
                crate::kernel::join::JoinSpec::new(
                    SpecParts {
                        kind: JoinKind::INNER,
                        keys: &oom_keys,
                        stored: &[],
                        output: &[],
                        deferred: None,
                        residual: None,
                        extension: Extension::ByKeys,
                        is_counting: false,
                        extremes: None,
                    },
                    &a_m,
                )
                .unwrap(),
                &a_m,
            )
            .unwrap();
            let build_m = Build::new(Arc::clone(&spec_m), oom_n as u64, 0, &a_m).unwrap();
            let mut drv_m = BuildDriver::new(Arc::clone(&spec_m), &a_m).unwrap();
            let rf_v = shared(
                RuntimeFilter::new(single_spec(SqlType::VARCHAR, false, &a_m), &a_m),
                &a_m,
            )
            .unwrap();
            let rf_c = shared(
                RuntimeFilter::new(
                    RuntimeFilterSpec::new(
                        &[
                            RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: false },
                            RuntimeFilterKeySpec { ty: SqlType::VARCHAR, is_null_equal: false },
                        ],
                        &a_m,
                    )
                    .unwrap(),
                    &a_m,
                ),
                &a_m,
            )
            .unwrap();
            build_m
                .attach_runtime_filter(Arc::clone(&rf_v), &[1])
                .unwrap();
            build_m
                .attach_runtime_filter(Arc::clone(&rf_c), &[0, 1])
                .unwrap();
            assert!(
                unsafe { drv_m.push(build_m.partitioning(), &oom_descs, oom_n, &[0, 0]) }.unwrap()
            );
            build_m.finish(&mut drv_m).unwrap();

            tas_m.set_tracker_limit(limit.max(1));
            let res = unsafe { build_m.next_round(&[0, 0], 4) };
            tas_m.set_tracker_limit(usize::MAX);
            match res {
                Err(err) => {
                    assert!(err.is_out_of_memory(), "unexpected error: {err}");
                    let _ = take_last_alloc_error();
                    let num_after = |tag: &str| -> usize {
                        let rest = err.message().split(tag).nth(1).unwrap();
                        rest.chars()
                            .take_while(|c| c.is_ascii_digit())
                            .collect::<String>()
                            .parse()
                            .unwrap()
                    };
                    let needed = num_after("used=") + num_after("size=");
                    drop((drv_m, build_m, spec_m, rf_v, rf_c, a_m));
                    assert_eq!(tas_m.rss_mem_used(), 0);
                    Err(needed)
                }
                Ok(tasks_0) => {
                    assert!(tasks_0 > 1);
                    for t in 0..tasks_0 {
                        build_m.merge(&mut drv_m, t).unwrap();
                    }
                    loop {
                        let tasks = unsafe { build_m.next_round(&[0, 0], 4) }.unwrap();
                        if tasks == 0 {
                            break;
                        }
                        for t in 0..tasks {
                            build_m.merge(&mut drv_m, t).unwrap();
                        }
                    }
                    assert!(take_last_alloc_error().is_none());
                    let st_v = rf_v.state();
                    let st_c = rf_c.state();
                    // Verify 0 false negatives on BOTH filters!
                    let out_v = probe_single_desc(&rf_v, q_v.desc(), 4, None, &alloc).unwrap();
                    assert!(out_v.contains(&0) && out_v.contains(&1) && out_v.contains(&2));
                    if st_v == FilterState::MinMaxOnly {
                        assert_eq!(out_v, vec![0, 1, 2]);
                    }
                    let mut out_c = vec![0u32; 4];
                    let mut scratch = ProbeScratch::new(&alloc);
                    let n_c = unsafe {
                        rf_c.probe_batch(
                            &[fixed_desc(SqlType::LONG, &q_l), q_v.desc()],
                            &[0, 1],
                            4,
                            None,
                            &mut out_c,
                            &mut scratch,
                        )
                    }
                    .unwrap();
                    assert!(
                        out_c[..n_c].contains(&0)
                            && out_c[..n_c].contains(&1)
                            && out_c[..n_c].contains(&2)
                    );
                    drop((scratch, drv_m, build_m, spec_m, rf_v, rf_c, a_m));
                    assert_eq!(tas_m.rss_mem_used(), 0);
                    Ok((st_v, st_c))
                }
            }
        };

        let mut limit = 1usize;
        let (st_v_first, st_c_first) = loop {
            match run_round0_at_limit(limit) {
                Ok(states) => break states,
                Err(needed) => {
                    assert!(needed > limit, "limit must advance monotonically");
                    limit = needed;
                }
            }
        };
        // At `first_ok_limit`, BOTH filters MUST genuinely degrade via `plan_runtime_filters`
        // (never vacuous Ready), while `Build` completes `Ok(())` with 0 leaked bytes!
        assert!(
            matches!(st_v_first, FilterState::MinMaxOnly | FilterState::Bypassed),
            "plan_runtime_filters OOM must degrade VARCHAR filter, got {st_v_first:?}"
        );
        assert_eq!(
            st_c_first,
            FilterState::Bypassed,
            "plan_runtime_filters OOM must degrade composite filter to Bypassed"
        );
        drop((q_v, oom_vcol));

        // Also deterministically verify `plan_runtime_filters` degrades a single-key wide `LONG`
        // filter to `FilterState::MinMaxOnly` (precomputed `known_range`, Bloom OOM -> `MinMaxOnly`)
        // while `Build` completes `Ok(())` with 0 leaked bytes!
        {
            let mm_longs: Vec<i64> = (0..1_000i64).map(|i| i * 1_000).collect();
            let tas_rf = TestAllocatorState::new().with_memory_tracker();
            tas_rf.set_tracker_limit(1);
            let rf_l = shared(
                RuntimeFilter::new(
                    single_spec(SqlType::LONG, false, &alloc),
                    &tas_rf.allocator(),
                ),
                &alloc,
            )
            .unwrap();
            let (_spec_l, _build_l) = run_join_build_with_filters(
                JoinKind::INNER,
                &key,
                &[fixed_desc(SqlType::LONG, &mm_longs)],
                mm_longs.len(),
                &[0],
                &[(Arc::clone(&rf_l), vec![0])],
                1,
                &alloc,
            )
            .unwrap();
            assert_eq!(
                rf_l.state(),
                FilterState::MinMaxOnly,
                "single-key LONG Bloom OOM inside plan_runtime_filters must degrade to MinMaxOnly"
            );
            assert!(take_last_alloc_error().is_none());
            let out = probe_single_desc(
                &rf_l,
                fixed_desc(SqlType::LONG, &[0i64, 500_000, 999_000, -1, 1_000_000]),
                5,
                None,
                &alloc,
            )
            .unwrap();
            assert_eq!(out, vec![0, 1, 2]);
            drop((_build_l, _spec_l, rf_l));
            assert_eq!(tas_rf.rss_mem_used(), 0);
        }

        // (b) Parallel `Task::PopulateFilters` OOM (`70_000` rows, `drivers = 4`, composite
        //     `(LONG, STRING)`): clamp limit to `rss_mem_used()` BEFORE `build_m.merge(&mut drv, t)`
        //     for the `PopulateFilters` round, then restore `usize::MAX` for subsequent rounds!
        {
            let par_n = 70_000usize;
            let p_longs: Vec<i64> = (0..par_n as i64).collect();
            let p_strs: Vec<Option<Vec<u8>>> = (0..par_n)
                .map(|i| Some(utf16(&format!("row_{i:06}"))))
                .collect();
            let p_str_col = Column::strings(&p_strs);
            let tas_t = TestAllocatorState::new().with_memory_tracker();
            tas_t.set_tracker_limit(usize::MAX);
            let a_t = tas_t.allocator();
            let par_keys = [
                KeyColumn {
                    ty: SqlType::LONG,
                    build: 0,
                    probe: 0,
                    is_null_equal: false,
                },
                KeyColumn {
                    ty: SqlType::STRING,
                    build: 1,
                    probe: 1,
                    is_null_equal: false,
                },
            ];
            let spec_t = shared(
                crate::kernel::join::JoinSpec::new(
                    SpecParts {
                        kind: JoinKind::INNER,
                        keys: &par_keys,
                        stored: &[],
                        output: &[],
                        deferred: None,
                        residual: None,
                        extension: Extension::ByKeys,
                        is_counting: false,
                        extremes: None,
                    },
                    &a_t,
                )
                .unwrap(),
                &a_t,
            )
            .unwrap();
            let build_t = Build::new(Arc::clone(&spec_t), par_n as u64, 0, &a_t).unwrap();
            let mut drv_t = BuildDriver::new(Arc::clone(&spec_t), &a_t).unwrap();
            let rf_t = shared(
                RuntimeFilter::new(
                    RuntimeFilterSpec::new(
                        &[
                            RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: false },
                            RuntimeFilterKeySpec { ty: SqlType::STRING, is_null_equal: false },
                        ],
                        &a_t,
                    )
                    .unwrap(),
                    &a_t,
                ),
                &a_t,
            )
            .unwrap();
            build_t
                .attach_runtime_filter(Arc::clone(&rf_t), &[0, 1])
                .unwrap();
            let b_descs = [fixed_desc(SqlType::LONG, &p_longs), p_str_col.desc()];
            assert!(
                unsafe { drv_t.push(build_t.partitioning(), &b_descs, par_n, &[0, 0]) }.unwrap()
            );
            build_t.finish(&mut drv_t).unwrap();

            // Round 0 plans `Step::RuntimeFilters` -> `Task::PopulateFilters` with `tasks > 1`!
            let tasks_0 = unsafe { build_t.next_round(&[0, 0], 4) }.unwrap();
            assert!(
                tasks_0 > 1,
                "70_000-row build with 4 drivers must plan parallel PopulateFilters tasks, got {tasks_0}"
            );
            // Clamp limit to 1 byte right BEFORE `PopulateFilters` tasks run so EVERY allocation
            // inside `Task::PopulateFilters` hits OOM immediately (zero unshared-byte drift!).
            tas_t.set_tracker_limit(1);
            for t in 0..tasks_0 {
                build_t
                    .merge(&mut drv_t, t)
                    .expect("Task::PopulateFilters OOM must never fail merge");
            }
            // Restore memory limit so remaining hash-table build rounds complete cleanly.
            tas_t.set_tracker_limit(usize::MAX);
            loop {
                let tasks = unsafe { build_t.next_round(&[0, 0], 4) }.unwrap();
                if tasks == 0 {
                    break;
                }
                for t in 0..tasks {
                    build_t.merge(&mut drv_t, t).unwrap();
                }
            }
            assert_eq!(
                rf_t.state(),
                FilterState::Bypassed,
                "parallel PopulateFilters OOM must degrade filter to Bypassed"
            );
            assert!(take_last_alloc_error().is_none());

            // Probe must have 0 false negatives!
            let q_longs = [0i64, 35_000, 69_999];
            let q_strs = vec![
                Some(utf16("row_000000")),
                Some(utf16("row_035000")),
                Some(utf16("row_069999")),
            ];
            let q_str_col = Column::strings(&q_strs);
            let mut out = vec![0u32; 3];
            let mut scratch = ProbeScratch::new(&alloc);
            let n = unsafe {
                rf_t.probe_batch(
                    &[fixed_desc(SqlType::LONG, &q_longs), q_str_col.desc()],
                    &[0, 1],
                    3,
                    None,
                    &mut out,
                    &mut scratch,
                )
            }
            .unwrap();
            assert_eq!(&out[..n], &[0, 1, 2]);
            drop((
                scratch, drv_t, build_t, spec_t, rf_t, a_t, p_str_col, q_str_col,
            ));
            assert_eq!(tas_t.rss_mem_used(), 0);
        }
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn safe_api_bounds_and_same_dict_null_entry_and_shared_regressions() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. ExactBitset::probe_u32_word & probe_u16_word with min > u32::MAX / min > u16::MAX (no OOB!)
    for min in [70_000u64, (u32::MAX as u64) + 1, u64::MAX - 5] {
        let mut bs = ExactBitset::empty(&alloc);
        assert!(bs.prepare(min, 4));
        bs.insert_raw(min);
        bs.insert_raw(min.wrapping_add(3));

        // probe_u16_word: `min > u16::MAX` for all 3 cases -> only NULL (0) passes when pass_null!
        let u16_short = [0u16, 1, 65_535];
        assert_eq!(bs.probe_u16_word(&u16_short, false), 0);
        assert_eq!(bs.probe_u16_word(&u16_short, true), 0b001);
        let mut u16_full = [65_535u16; 64];
        u16_full[0] = 0;
        u16_full[63] = 0;
        assert_eq!(bs.probe_u16_word(&u16_full, false), 0);
        assert_eq!(bs.probe_u16_word(&u16_full, true), 1u64 | (1u64 << 63));

        // probe_u32_word: for min == 70_000 it matches 70_000 & 70_003; for min > u32::MAX only NULL!
        let u32_short = [0u32, 70_000, 70_003, u32::MAX];
        let mut u32_full = [u32::MAX; 64];
        u32_full[0] = 0;
        u32_full[1] = 70_000;
        u32_full[2] = 70_003;
        if min > u32::MAX as u64 {
            assert_eq!(bs.probe_u32_word(&u32_short, false), 0);
            assert_eq!(bs.probe_u32_word(&u32_short, true), 0b0001);
            assert_eq!(bs.probe_u32_word(&u32_full, false), 0);
            assert_eq!(bs.probe_u32_word(&u32_full, true), 1u64);
        } else {
            assert_eq!(bs.probe_u32_word(&u32_short, false), 0b0110);
            assert_eq!(bs.probe_u32_word(&u32_short, true), 0b0111);
            assert_eq!(bs.probe_u32_word(&u32_full, false), 0b0110);
            assert_eq!(bs.probe_u32_word(&u32_full, true), 0b0111);
        }
        drop(bs);
    }

    // 2. ProbeSymbolCache::probe_dense_word with bitset_count/probe_count exceeding words.len()*64
    //    (both short and 64-lane SIMD paths, including probe_count == u32::MAX with i32::MIN!)
    assert_eq!(
        ProbeSymbolCache::probe_dense_word(&[0u64; 1], 1000, 1000, &[500, i32::MIN], true),
        0b10
    );
    assert_eq!(
        ProbeSymbolCache::probe_dense_word(&[1u64], 1000, 1000, &[0, 500, i32::MIN], true),
        0b101
    );
    let mut keys64 = [500i32; 64];
    keys64[0] = 0;
    keys64[1] = i32::MIN;
    keys64[63] = i32::MIN;
    assert_eq!(
        ProbeSymbolCache::probe_dense_word(&[1u64], u32::MAX, u32::MAX, &keys64, true),
        1u64 | (1u64 << 1) | (1u64 << 63)
    );
    assert_eq!(
        ProbeSymbolCache::probe_dense_word(&[1u64], u32::MAX, u32::MAX, &keys64, false),
        1u64
    );

    // 3(a). Same FLAG_UNIQUE dictionary containing an in-range `len < 0` (`View::NULL`) entry:
    //       build has `[0, i32::MIN]` with `is_null_equal = true` -> probing `[1]` (in-range NULL!)
    //       MUST pass (never falsely pruned by `same_dict_bitset`)!
    {
        let mut values = Vec::new();
        let hi_utf16 = utf16("hi");
        let off0 = values.len() as i64;
        values.extend_from_slice(&((hi_utf16.len() / 2) as i32).to_le_bytes());
        values.extend_from_slice(&hi_utf16);
        let off1 = values.len() as i64;
        values.extend_from_slice(&(-1i32).to_le_bytes()); // len < 0 -> View::NULL!
        let offsets = [off0, off1];
        let desc = SymbolsDesc {
            offsets: offsets.as_ptr() as u64,
            values: values.as_ptr() as u64,
            values_size: values.len() as u64,
            id: 640,
            generation: 0,
            count: 2,
            flags: FLAG_UNIQUE,
            ..SymbolsDesc::default()
        };
        let desc_addr = &raw const desc as u64;
        let build_keys = [0i32, nulls::INT];
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::SYMBOL, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let key = [KeyColumn {
            ty: SqlType::SYMBOL,
            build: 0,
            probe: 0,
            is_null_equal: true,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[ColumnDesc {
                symbols: desc_addr,
                ..fixed_desc(SqlType::SYMBOL, &build_keys)
            }],
            build_keys.len(),
            &[desc_addr],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.state(), FilterState::Ready);

        // Probe `[0, 1, nulls::INT]`: key 1 is in-range with `len < 0` (`View::NULL`) -> MUST PASS!
        let probe_keys = [0i32, 1, nulls::INT];
        let out = probe_single_desc(
            &rf,
            ColumnDesc {
                symbols: desc_addr,
                ..fixed_desc(SqlType::SYMBOL, &probe_keys)
            },
            probe_keys.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(
            out,
            vec![0, 1, 2],
            "in-range len < 0 (View::NULL) symbol must pass when is_null_equal && has_null"
        );
        drop(rf);
    }

    // 3(b). Same `FLAG_SHARED | FLAG_UNIQUE` dictionary with unassigned slot (`!has_text`) when
    //       `is_null_equal = true`: must NOT use `same_dict_bitset`, must pass unassigned slot as
    //       NULL without poisoning cache, and must miss after a non-matching text fills that slot!
    {
        let shared_dict = SharedDictionary::new(&alloc).unwrap();
        let mut interner = Interner::new(Arc::clone(&shared_dict));
        let k_alpha = interner.intern(&utf16("alpha")).unwrap();
        assert_eq!(k_alpha, 0);
        let sym_desc = SymbolsDesc::of(&shared_dict);
        let sym_addr = &raw const sym_desc as u64;

        let build_keys = [k_alpha, nulls::INT];
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::SYMBOL, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let key = [KeyColumn {
            ty: SqlType::SYMBOL,
            build: 0,
            probe: 0,
            is_null_equal: true,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[ColumnDesc {
                symbols: sym_addr,
                ..fixed_desc(SqlType::SYMBOL, &build_keys)
            }],
            build_keys.len(),
            &[sym_addr],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.state(), FilterState::Ready);

        // Slot 1 is currently unassigned (`!has_text(1)`): must pass as NULL (`pass_null = true`)!
        let probe_keys = [0i32, 1, nulls::INT];
        let out_unassigned = probe_single_desc(
            &rf,
            ColumnDesc {
                symbols: sym_addr,
                ..fixed_desc(SqlType::SYMBOL, &probe_keys)
            },
            probe_keys.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(
            out_unassigned,
            vec![0, 1, 2],
            "unassigned slot in same FLAG_SHARED dict must pass as NULL when is_null_equal=true"
        );

        // Now intern a non-matching text `"beta"` into slot 1: slot 1 MUST now miss!
        let k_beta = interner.intern(&utf16("beta")).unwrap();
        assert_eq!(k_beta, 1);
        let out_assigned = probe_single_desc(
            &rf,
            ColumnDesc {
                symbols: sym_addr,
                ..fixed_desc(SqlType::SYMBOL, &probe_keys)
            },
            probe_keys.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(
            out_assigned,
            vec![0, 2],
            "newly assigned non-matching text in slot 1 must not be poisoned by prior NULL pass"
        );
        drop((interner, shared_dict, rf));
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn runtime_filter_composite_rejects_hostile_symbol_dict_and_probes_valid_dict() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    let dict = Dictionary::new(vec![utf16("alpha"), utf16("beta")], 631);
    let sym_addr = dict.address();
    let rf = shared(
        RuntimeFilter::new(
            RuntimeFilterSpec::new(
                &[
                    RuntimeFilterKeySpec { ty: SqlType::SYMBOL, is_null_equal: false },
                    RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: false },
                ],
                &alloc,
            )
            .unwrap(),
            &alloc,
        ),
        &alloc,
    )
    .unwrap();
    let keys = [
        KeyColumn {
            ty: SqlType::SYMBOL,
            build: 0,
            probe: 0,
            is_null_equal: false,
        },
        KeyColumn {
            ty: SqlType::LONG,
            build: 1,
            probe: 1,
            is_null_equal: false,
        },
    ];
    let build_k0 = [0i32, 1];
    let build_k1 = [100i64, 200];
    let d0 = ColumnDesc {
        symbols: sym_addr,
        ..fixed_desc(SqlType::SYMBOL, &build_k0)
    };
    let d1 = fixed_desc(SqlType::LONG, &build_k1);
    run_join_build_with_filters(
        JoinKind::INNER,
        &keys,
        &[d0, d1],
        2,
        &[sym_addr, 0],
        &[(Arc::clone(&rf), vec![0, 1])],
        1,
        &alloc,
    )
    .unwrap();
    assert_eq!(rf.state(), FilterState::Ready);

    // Hostile `(SYMBOL, layout::DICT)` must fail cleanly without dereferencing `symbols`.
    let sym_codes = [0i32, 1];
    let sym_aux = [0i32, 1];
    let hostile = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::SYMBOL.code(),
        data: sym_codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&sym_codes) as u64,
        aux: sym_aux.as_ptr() as u64,
        aux_size: std::mem::size_of_val(&sym_aux) as u64,
        identity_step: 1,
        symbols: 0xDEAD_BEEF,
        ..ColumnDesc::default()
    };
    let mut scratch = ProbeScratch::new(&alloc);
    let mut out = [0u32; 4];
    assert!(
        unsafe { rf.probe_batch(&[hostile, d1], &[0, 1], 2, None, &mut out, &mut scratch) }
            .is_err()
    );

    // Valid `layout::DICT` LONG in composite probe must match accurately.
    let dict_vals = [100i64, 999];
    let dict_codes = [0i32, 1];
    let dict_long = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::LONG.code(),
        data: dict_codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&dict_codes) as u64,
        aux: dict_vals.as_ptr() as u64,
        aux_size: std::mem::size_of_val(&dict_vals) as u64,
        identity_step: 1,
        symbols: 0xCAFE_5678,
        ..ColumnDesc::default()
    };
    let kept =
        unsafe { rf.probe_batch(&[d0, dict_long], &[0, 1], 2, None, &mut out, &mut scratch) }
            .unwrap();
    assert_eq!(&out[..kept], &[0]);

    drop((scratch, rf, dict, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn runtime_filter_single_key_dict_hostile_nulls_selection_and_zero_id() {
    use crate::kernel::expr::input::VARCHAR_ASCII;

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. Single-key `(SYMBOL, layout::DICT)` hostile rejection (`probe.rs:1417-1425`).
    {
        let dict = Dictionary::new(vec![utf16("alpha"), utf16("beta")], 632);
        let sym_addr = dict.address();
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::SYMBOL, false, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_k = [0i32, 1];
        let d0 = ColumnDesc {
            symbols: sym_addr,
            ..fixed_desc(SqlType::SYMBOL, &build_k)
        };
        let keys = [KeyColumn {
            ty: SqlType::SYMBOL,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &keys,
            &[d0],
            2,
            &[sym_addr],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.state(), FilterState::Ready);

        let sym_codes = [0i32, 1];
        let sym_aux = [0i32, 1];
        let hostile = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::SYMBOL.code(),
            data: sym_codes.as_ptr() as u64,
            data_size: std::mem::size_of_val(&sym_codes) as u64,
            aux: sym_aux.as_ptr() as u64,
            aux_size: std::mem::size_of_val(&sym_aux) as u64,
            identity_step: 1,
            symbols: 0xDEAD_BEEF,
            ..ColumnDesc::default()
        };
        let mut scratch = ProbeScratch::new(&alloc);
        let mut out = [0u32; 4];
        assert!(
            unsafe { rf.probe_batch(&[hostile], &[0], 2, None, &mut out, &mut scratch) }.is_err()
        );
        drop((scratch, rf, dict));
    }

    // 2. Single-key `VARCHAR` `layout::DICT` with NULLs (`is_null_equal = true/false`),
    //    `input_selection` composed onto `layout::DICT`, and `dict_id == 0` rejection.
    let probe_strings = ["alpha", "missing", "gamma_long_value"];
    let probe_aux: Vec<[u64; 2]> = probe_strings
        .iter()
        .map(|s| {
            [
                ((s.len() as u64) << 4) | VARCHAR_ASCII | 1,
                s.as_ptr() as u64,
            ]
        })
        .collect();
    // Row 0: "alpha" (hit), Row 1: NULL (hit iff is_null_equal), Row 2: "missing" (miss),
    // Row 3: "gamma_long_value" (hit), Row 4: NULL (hit iff is_null_equal)
    let probe_codes = [0i32, -1, 1, 2, -1];
    let probe_dict = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::VARCHAR.code(),
        data: probe_codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&probe_codes) as u64,
        aux: probe_aux.as_ptr() as u64,
        aux_size: std::mem::size_of_val(probe_aux.as_slice()) as u64,
        identity_step: 1,
        symbols: 0xCAFE_9001,
        ..ColumnDesc::default()
    };

    for is_null_equal in [true, false] {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::VARCHAR, is_null_equal, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_strings = ["alpha", "gamma_long_value"];
        let build_aux: Vec<[u64; 2]> = build_strings
            .iter()
            .map(|s| {
                [
                    ((s.len() as u64) << 4) | VARCHAR_ASCII | 1,
                    s.as_ptr() as u64,
                ]
            })
            .collect();
        let build_codes = [0i32, -1, 1];
        let build_dict = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: build_codes.as_ptr() as u64,
            data_size: std::mem::size_of_val(&build_codes) as u64,
            aux: build_aux.as_ptr() as u64,
            aux_size: std::mem::size_of_val(build_aux.as_slice()) as u64,
            identity_step: 1,
            symbols: 0xCAFE_9000,
            ..ColumnDesc::default()
        };
        let keys = [KeyColumn {
            ty: SqlType::VARCHAR,
            build: 0,
            probe: 0,
            is_null_equal,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &keys,
            &[build_dict],
            3,
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.state(), FilterState::Ready);

        let mut scratch = ProbeScratch::new(&alloc);
        let mut out = [0u32; 8];
        let kept = unsafe { rf.probe_batch(&[probe_dict], &[0], 5, None, &mut out, &mut scratch) }
            .unwrap();
        let expected_full: &[u32] = if is_null_equal {
            &[0, 1, 3, 4]
        } else {
            &[0, 3]
        };
        assert_eq!(&out[..kept], expected_full, "is_null_equal={is_null_equal}");

        // `input_selection` composed onto `layout::DICT`: select rows [1 (NULL), 2 ("missing"), 3 ("gamma_long_value")].
        let sel = [1u32, 2, 3];
        let kept_sel =
            unsafe { rf.probe_batch(&[probe_dict], &[0], 5, Some(&sel), &mut out, &mut scratch) }
                .unwrap();
        let expected_sel: &[u32] = if is_null_equal { &[1, 3] } else { &[3] };
        assert_eq!(
            &out[..kept_sel],
            expected_sel,
            "selection is_null_equal={is_null_equal}"
        );

        // `dict_id == 0` must be rejected cleanly through `probe_batch`.
        let zero_id = ColumnDesc { symbols: 0, ..probe_dict };
        assert!(
            unsafe { rf.probe_batch(&[zero_id], &[0], 5, None, &mut out, &mut scratch) }.is_err()
        );
        drop((scratch, rf));
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

// =============================================================================
// 11. M9 L3 Audit Regression Tests (H1, H2, M1, M3, M4, M8-H2, M8-M4)
// =============================================================================

#[test]
fn m9_h1_batched_rf_build_atomic_vs_serial_known_range_and_l3_prefetch() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. Large L3 Bloom (> 256 KiB, activating prefetching in both
    //    `WordBloom::insert_hashes` and `insert_hashes_atomic`) across serial (1) & parallel (4).
    let n_keys = 200_000usize;
    let build_keys: Vec<i64> = (0..n_keys)
        .map(|i| (i as i64) * 100_003 - 500_000_000)
        .collect();
    let probe_keys: Vec<i64> = (0..600)
        .map(|i| {
            if i % 3 == 0 {
                build_keys[(i * 19) % n_keys]
            } else {
                (i as i64) * 1_000_000_007 + 13
            }
        })
        .collect();
    let expected_hits: Vec<u32> = (0..600u32).filter(|i| i % 3 == 0).collect();

    for drivers in [1usize, 4] {
        let rf = shared(
            RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let keys = [KeyColumn {
            ty: SqlType::LONG,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }];
        run_join_build_with_filters(
            JoinKind::INNER,
            &keys,
            &[fixed_desc(SqlType::LONG, &build_keys)],
            build_keys.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            drivers,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.state(), FilterState::Ready, "drivers={drivers}");
        assert!(
            rf.stats().bloom_bytes > PREFETCH_THRESHOLD_BYTES as u64,
            "expected L3 Bloom > {} bytes, got {}",
            PREFETCH_THRESHOLD_BYTES,
            rf.stats().bloom_bytes
        );
        let kept = probe_single_desc(
            &rf,
            fixed_desc(SqlType::LONG, &probe_keys),
            probe_keys.len(),
            None,
            &alloc,
        )
        .unwrap();
        for &h in &expected_hits {
            assert!(
                kept.contains(&h),
                "false negative at row {h} (drivers={drivers})"
            );
        }
        assert!(
            kept.len() < expected_hits.len() + 40,
            "excessive FP rate: kept={} expected={}",
            kept.len(),
            expected_hits.len()
        );
        drop(rf);
    }

    // 2. Explicit `known_range` exact bounds: preserves exact MinMax while skipping redundant
    //    per-chunk min/max recomputation across > 256 rows (both ExclusiveSink and AtomicSink).
    let range_vals: Vec<i64> = (0..320).map(|i| (i as i64) * 10_000 - 1_000_000).collect();
    let expected_min = *range_vals.iter().min().unwrap();
    let expected_max = *range_vals.iter().max().unwrap();
    for is_atomic in [false, true] {
        let rf = RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc);
        let plan = rf.begin_join_build(
            range_vals.len(),
            Some(crate::kernel::simd::KeyRange {
                min: expected_min,
                max: expected_max,
                has_sentinel: false,
            }),
        );
        assert_eq!(plan, super::JoinBuildPlan::ScanRows);
        let run = RowRun {
            start: range_vals.as_ptr() as *const u8,
            rows: range_vals.len(),
        };
        let fields = [Field { offset: 0, width: 8, ty: SqlType::LONG }];
        if is_atomic {
            let mut partial = super::FilterPartial::new(rf.spec(), &alloc);
            let mut utf8_buf = AcVec::new_in(alloc.clone());
            unsafe {
                rf.ingest_join_run_atomic_with_buf(
                    run,
                    8,
                    &fields,
                    &[None],
                    &mut partial,
                    &mut utf8_buf,
                )
                .unwrap();
            }
            rf.merge_partial(&partial);
        } else {
            unsafe { rf.ingest_join_run(run, 8, &fields, &[None]).unwrap() };
        }
        rf.finish_join_build();
        assert_eq!(rf.state(), FilterState::Ready);
        let (has_null, mm) = rf.minmax().unwrap();
        assert!(!has_null);
        assert_eq!(
            *mm,
            MinMax::Signed64 { min: expected_min, max: expected_max }
        );
        let kept = probe_single_desc(
            &rf,
            fixed_desc(SqlType::LONG, &range_vals),
            range_vals.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(kept.len(), range_vals.len());
        drop(rf);
    }

    // 3. Composite `(LONG, INT)` and `(VARCHAR, LONG)` across > 256 rows under serial & parallel.
    let comp_k0: Vec<i64> = (0..320).map(|i| i as i64 * 17).collect();
    let comp_k1: Vec<i32> = (0..320).map(|i| i * 3 - 500).collect();
    for drivers in [1usize, 4] {
        let rf = shared(
            RuntimeFilter::new(
                RuntimeFilterSpec::new(
                    &[
                        RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: false },
                        RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal: false },
                    ],
                    &alloc,
                )
                .unwrap(),
                &alloc,
            ),
            &alloc,
        )
        .unwrap();
        let keys = [
            KeyColumn {
                ty: SqlType::LONG,
                build: 0,
                probe: 0,
                is_null_equal: false,
            },
            KeyColumn {
                ty: SqlType::INT,
                build: 1,
                probe: 1,
                is_null_equal: false,
            },
        ];
        let d0 = fixed_desc(SqlType::LONG, &comp_k0);
        let d1 = fixed_desc(SqlType::INT, &comp_k1);
        run_join_build_with_filters(
            JoinKind::INNER,
            &keys,
            &[d0, d1],
            comp_k0.len(),
            &[0, 0],
            &[(Arc::clone(&rf), vec![0, 1])],
            drivers,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.state(), FilterState::Ready);
        let mut scratch = ProbeScratch::new(&alloc);
        let mut out = vec![0u32; comp_k0.len()];
        let kept = unsafe {
            rf.probe_batch(
                &[d0, d1],
                &[0, 1],
                comp_k0.len(),
                None,
                &mut out,
                &mut scratch,
            )
        }
        .unwrap();
        assert_eq!(kept, comp_k0.len(), "drivers={drivers}");
        drop((scratch, rf));
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m9_h2_sub_microsecond_timestamp_nano_does_not_poison_null_or_empty() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    let key = [KeyColumn {
        ty: SqlType::TIMESTAMP_MICRO,
        build: 0,
        probe: 0,
        is_null_equal: true, // IS NOT DISTINCT FROM!
    }];
    let probe_micros = [1_000_000i64, nulls::LONG, 2_000_000, 9_000_000];

    for drivers in [1usize, 2] {
        // Case A: ALL build rows are sub-microsecond -> MUST publish FilterState::Empty!
        let all_sub_ns = [
            1_000_000_001i64,
            1_000_000_500,
            1_000_000_999,
            2_000_000_001,
        ];
        let rf_empty = shared(
            RuntimeFilter::new(single_spec(SqlType::TIMESTAMP_MICRO, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(SqlType::TIMESTAMP_NANO, &all_sub_ns)],
            all_sub_ns.len(),
            &[0],
            &[(Arc::clone(&rf_empty), vec![0])],
            drivers,
            &alloc,
        )
        .unwrap();
        assert_eq!(
            rf_empty.state(),
            FilterState::Empty,
            "all-sub-microsecond build must publish Empty, not Ready+has_null (drivers={drivers})"
        );
        assert!(!rf_empty.passes_null());
        let kept_empty = probe_single_desc(
            &rf_empty,
            fixed_desc(SqlType::TIMESTAMP_MICRO, &probe_micros),
            probe_micros.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert!(kept_empty.is_empty());

        // Case B: Mixed sub-microsecond + exact microsecond, NO SQL NULL -> Ready, has_null = false!
        let mixed_no_null = [
            1_000_000_000i64,
            1_000_000_500,
            2_000_000_000,
            2_000_000_777,
        ];
        let rf_no_null = shared(
            RuntimeFilter::new(single_spec(SqlType::TIMESTAMP_MICRO, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(SqlType::TIMESTAMP_NANO, &mixed_no_null)],
            mixed_no_null.len(),
            &[0],
            &[(Arc::clone(&rf_no_null), vec![0])],
            drivers,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf_no_null.state(), FilterState::Ready);
        assert!(
            !rf_no_null.passes_null(),
            "sub-microsecond rows must not poison has_null (drivers={drivers})"
        );
        let kept_no_null = probe_single_desc(
            &rf_no_null,
            fixed_desc(SqlType::TIMESTAMP_MICRO, &probe_micros),
            probe_micros.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(kept_no_null, vec![0, 2]);

        // Case C: Real SQL NULL + sub-microsecond + exact microsecond -> Ready, has_null = true!
        let with_real_null = [nulls::LONG, 1_000_000_500, 1_000_000_000];
        let rf_with_null = shared(
            RuntimeFilter::new(single_spec(SqlType::TIMESTAMP_MICRO, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        run_join_build_with_filters(
            JoinKind::INNER,
            &key,
            &[fixed_desc(SqlType::TIMESTAMP_NANO, &with_real_null)],
            with_real_null.len(),
            &[0],
            &[(Arc::clone(&rf_with_null), vec![0])],
            drivers,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf_with_null.state(), FilterState::Ready);
        assert!(rf_with_null.passes_null());
        let kept_with_null = probe_single_desc(
            &rf_with_null,
            fixed_desc(SqlType::TIMESTAMP_MICRO, &probe_micros),
            probe_micros.len(),
            None,
            &alloc,
        )
        .unwrap();
        assert_eq!(kept_with_null, vec![0, 1]);

        drop((rf_empty, rf_no_null, rf_with_null));
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m8_h2_dict_layout_cached_passing_bitset_and_invalidation() {
    use crate::kernel::expr::input::VARCHAR_ASCII;

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. Multi-batch cache hit, `renew_in_place` generation invalidation, two filters sharing one
    //    `ProbeScratch`, `input_selection`, backward run (`step = -1`), and `Mapping::Shared`.
    let dict_vals: Vec<i64> = (0..100).map(|i| i * 10).collect();
    let codes: Vec<i32> = (0..600)
        .map(|i| if i % 17 == 0 { -1 } else { i % 100 })
        .collect();
    let dict_desc = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::LONG.code(),
        data: codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(codes.as_slice()) as u64,
        aux: dict_vals.as_ptr() as u64,
        aux_size: std::mem::size_of_val(dict_vals.as_slice()) as u64,
        identity_step: 1,
        symbols: 0xDEAD_1001,
        ..ColumnDesc::default()
    };

    let rf1 = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf1.build_from_i64_values(&[20, 70, nulls::LONG]).unwrap();
    let rf2 = RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc);
    rf2.build_from_i64_values(&[30, 80]).unwrap();

    let mut scratch = ProbeScratch::new(&alloc);
    let mut out = vec![0u32; 600];

    let expected_rf1: Vec<u32> = (0..600u32)
        .filter(|&i| {
            let c = codes[i as usize];
            c == -1 || dict_vals[c as usize] == 20 || dict_vals[c as usize] == 70
        })
        .collect();
    let expected_rf2: Vec<u32> = (0..600u32)
        .filter(|&i| {
            let c = codes[i as usize];
            c >= 0 && (dict_vals[c as usize] == 30 || dict_vals[c as usize] == 80)
        })
        .collect();

    // First call populates dict cache; second call hits cache on same `ProbeScratch`.
    for _ in 0..2 {
        let k1 = unsafe { rf1.probe_batch(&[dict_desc], &[0], 600, None, &mut out, &mut scratch) }
            .unwrap();
        assert_eq!(&out[..k1], expected_rf1.as_slice());
        let k2 = unsafe { rf2.probe_batch(&[dict_desc], &[0], 600, None, &mut out, &mut scratch) }
            .unwrap();
        assert_eq!(&out[..k2], expected_rf2.as_slice());
    }

    // `renew_in_place` bumps generation -> same `dict_id` on same `ProbeScratch` MUST NOT return stale hits!
    let mut excess = Excess::new(usize::MAX);
    rf1.renew_in_place(&mut excess);
    rf1.build_from_i64_values(&[50]).unwrap(); // no NULL, only 50!
    let expected_rf1_new: Vec<u32> = (0..600u32)
        .filter(|&i| {
            let c = codes[i as usize];
            c >= 0 && dict_vals[c as usize] == 50
        })
        .collect();
    let k1_new =
        unsafe { rf1.probe_batch(&[dict_desc], &[0], 600, None, &mut out, &mut scratch) }.unwrap();
    assert_eq!(&out[..k1_new], expected_rf1_new.as_slice());

    // Backward run (`identity_start = 19, identity_step = -1`) and `Mapping::Shared` (`index` array).
    let bwd_desc = ColumnDesc { identity_start: 19, identity_step: -1, ..dict_desc };
    let k_bwd =
        unsafe { rf1.probe_batch(&[bwd_desc], &[0], 20, None, &mut out, &mut scratch) }.unwrap();
    let expected_bwd: Vec<u32> = (0..20u32)
        .filter(|&r| {
            let idx = (19 - r) as usize;
            codes[idx] >= 0 && dict_vals[codes[idx] as usize] == 50
        })
        .collect();
    assert_eq!(&out[..k_bwd], expected_bwd.as_slice());

    let shared_idx = [5u32, 10, 15, 50, 105, 205];
    let shared_desc = ColumnDesc { index: shared_idx.as_ptr() as u64, ..dict_desc };
    let k_shared = unsafe {
        rf1.probe_batch(
            &[shared_desc],
            &[0],
            shared_idx.len(),
            Some(&[0, 1, 4, 5]),
            &mut out,
            &mut scratch,
        )
    }
    .unwrap();
    let expected_shared: Vec<u32> = [0u32, 1, 4, 5]
        .into_iter()
        .filter(|&r| {
            let idx = shared_idx[r as usize] as usize;
            codes[idx] >= 0 && dict_vals[codes[idx] as usize] == 50
        })
        .collect();
    assert_eq!(&out[..k_shared], expected_shared.as_slice());

    // 2. Non-nullable BOOLEAN / BYTE / SHORT `layout::DICT` with `code == -1` (materializes as 0/false):
    //    `code == -1` MUST pass iff `rf` contains 0/false, even when `is_null_equal = false`!
    {
        let byte_dict_vals: [i8; 3] = [1, 2, 3];
        let byte_codes = [0i32, -1, 1, -1, 2];
        let byte_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::BYTE.code(),
            data: byte_codes.as_ptr() as u64,
            data_size: std::mem::size_of_val(&byte_codes) as u64,
            aux: byte_dict_vals.as_ptr() as u64,
            aux_size: std::mem::size_of_val(&byte_dict_vals) as u64,
            identity_step: 1,
            symbols: 0xDEAD_2002,
            ..ColumnDesc::default()
        };
        let rf_b0 = RuntimeFilter::new(single_spec(SqlType::BYTE, false, &alloc), &alloc);
        let b0_rows = [0i8, 2i8];
        let _ = rf_b0.begin_join_build(2, None);
        unsafe {
            rf_b0
                .ingest_join_run(
                    RowRun { start: b0_rows.as_ptr() as *const u8, rows: 2 },
                    1,
                    &[Field { offset: 0, width: 1, ty: SqlType::BYTE }],
                    &[None],
                )
                .unwrap();
        }
        rf_b0.finish_join_build();
        let kb0 = unsafe { rf_b0.probe_batch(&[byte_desc], &[0], 5, None, &mut out, &mut scratch) }
            .unwrap();
        assert_eq!(&out[..kb0], &[1, 2, 3], "BYTE code -1 must match 0");

        let rf_bno0 = RuntimeFilter::new(single_spec(SqlType::BYTE, true, &alloc), &alloc);
        let bno0_rows = [2i8];
        let _ = rf_bno0.begin_join_build(1, None);
        unsafe {
            rf_bno0
                .ingest_join_run(
                    RowRun { start: bno0_rows.as_ptr() as *const u8, rows: 1 },
                    1,
                    &[Field { offset: 0, width: 1, ty: SqlType::BYTE }],
                    &[None],
                )
                .unwrap();
        }
        rf_bno0.finish_join_build();
        let kbno0 =
            unsafe { rf_bno0.probe_batch(&[byte_desc], &[0], 5, None, &mut out, &mut scratch) }
                .unwrap();
        assert_eq!(&out[..kbno0], &[2], "BYTE code -1 must drop when 0 absent");
        drop((rf_b0, rf_bno0));
    }

    // 3. Empty dict (`dict_len == 0`) with all `-1` codes succeeds; code `0` or `-2` or `dict_len` fails!
    let all_neg1 = [-1i32; 4];
    let empty_dict_ok = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::LONG.code(),
        data: all_neg1.as_ptr() as u64,
        data_size: std::mem::size_of_val(&all_neg1) as u64,
        aux: dict_vals.as_ptr() as u64,
        aux_size: 0,
        identity_step: 1,
        symbols: 0xDEAD_3003,
        ..ColumnDesc::default()
    };
    let k_empty_ok =
        unsafe { rf1.probe_batch(&[empty_dict_ok], &[0], 4, None, &mut out, &mut scratch) }
            .unwrap();
    assert_eq!(k_empty_ok, 0);

    for bad_codes in [[0i32, -1], [-2i32, 0], [100i32, 0]] {
        let bad_desc = ColumnDesc {
            data: bad_codes.as_ptr() as u64,
            data_size: std::mem::size_of_val(&bad_codes) as u64,
            aux_size: if bad_codes[0] == 0 {
                0
            } else {
                std::mem::size_of_val(dict_vals.as_slice()) as u64
            },
            ..dict_desc
        };
        assert!(
            unsafe { rf1.probe_batch(&[bad_desc], &[0], 2, None, &mut out, &mut scratch) }.is_err(),
            "bad_codes={bad_codes:?} must fail"
        );
    }

    // 4. Malformed unreferenced VARCHAR entry at code 1 while rows only reference code 0:
    //    dict cache build bails out cleanly and falls back to `ColumnReader` -> exact match!
    {
        let good = "alpha";
        let malformed_aux: [[u64; 2]; 2] = [
            [
                ((good.len() as u64) << 4) | VARCHAR_ASCII | 1,
                good.as_ptr() as u64,
            ],
            // Non-inline length 100 with NULL data pointer -> malformed if read!
            [(100u64 << 4) | VARCHAR_ASCII | 1, 0u64],
        ];
        let only_code0 = [0i32, 0, -1];
        let vc_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: only_code0.as_ptr() as u64,
            data_size: std::mem::size_of_val(&only_code0) as u64,
            aux: malformed_aux.as_ptr() as u64,
            aux_size: std::mem::size_of_val(&malformed_aux) as u64,
            identity_step: 1,
            symbols: 0xDEAD_4004,
            ..ColumnDesc::default()
        };
        let rf_vc = shared(
            RuntimeFilter::new(single_spec(SqlType::VARCHAR, false, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_vc = Column::varchar(&[Some(b"alpha".to_vec())]);
        run_join_build_with_filters(
            JoinKind::INNER,
            &[KeyColumn {
                ty: SqlType::VARCHAR,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }],
            &[build_vc.desc()],
            1,
            &[0],
            &[(Arc::clone(&rf_vc), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let k_vc = unsafe { rf_vc.probe_batch(&[vc_desc], &[0], 3, None, &mut out, &mut scratch) }
            .unwrap();
        assert_eq!(&out[..k_vc], &[0, 1]);
        drop(rf_vc);
    }

    // 5. OOM during dict cache allocation (large dict bitset > limit, while ColumnReader fits)
    //    gracefully falls back to ColumnReader with 0 false negatives, cleared TLS, and 0 leaks.
    {
        let big_dict_vals: Vec<i64> = (0..32_768).map(|i| i * 10).collect(); // bitset = 4096 bytes
        let big_codes: Vec<i32> = (0..64)
            .map(|i| if i % 8 == 0 { 5 } else { i + 100 })
            .collect();
        let big_dict_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::LONG.code(),
            data: big_codes.as_ptr() as u64,
            data_size: std::mem::size_of_val(big_codes.as_slice()) as u64,
            aux: big_dict_vals.as_ptr() as u64,
            aux_size: std::mem::size_of_val(big_dict_vals.as_slice()) as u64,
            identity_step: 1,
            symbols: 0xDEAD_5005,
            ..ColumnDesc::default()
        };
        let oom_tas = TestAllocatorState::new().with_memory_tracker();
        oom_tas.set_tracker_limit(3_072); // < 4096-byte dict bitset, > ColumnReader (~1664 bytes)
        let oom_alloc = oom_tas.allocator();
        let mut oom_scratch = ProbeScratch::new(&oom_alloc);
        let k_oom = unsafe {
            rf1.probe_batch(&[big_dict_desc], &[0], 64, None, &mut out, &mut oom_scratch)
        }
        .unwrap();
        let expected_big: Vec<u32> = (0..64u32).filter(|i| i % 8 == 0).collect();
        assert_eq!(&out[..k_oom], expected_big.as_slice());
        assert!(take_last_alloc_error().is_none());
        drop((oom_scratch, oom_alloc));
        assert_eq!(oom_tas.rss_mem_used(), 0);
    }

    drop((scratch, rf1, rf2, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m8_m4_and_m9_m3_shifted_range_sparse_bloom_direct_hash_wide_and_composite_simd() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. ExactBitset extreme signed/unsigned boundaries:
    //    - full i8 domain [-128..=127] and i16 domain [-32768..=32767]
    //    - i64 extreme bounds [i64::MIN+1, i64::MAX] and LONG filter with min == i32::MIN probed by INT
    //    - u16/u32 0 NULL sentinel and MAX
    {
        let mut bs8 = ExactBitset::empty(&alloc);
        assert!(bs8.prepare(i8::MIN as i64 as u64, 255));
        bs8.insert_raw(i8::MIN as i64 as u64);
        bs8.insert_raw(0);
        bs8.insert_raw(i8::MAX as i64 as u64);
        let v8 = [i8::MIN, -1, 0, 1, i8::MAX];
        assert_eq!(bs8.probe_i8_word(&v8, None, false), 0b10101);
        drop(bs8);

        let mut bs16 = ExactBitset::empty(&alloc);
        assert!(bs16.prepare(i16::MIN as i64 as u64, 65_535));
        bs16.insert_raw(i16::MIN as i64 as u64);
        bs16.insert_raw(i16::MAX as i64 as u64);
        let v16 = [i16::MIN, 0, i16::MAX];
        assert_eq!(bs16.probe_i16_word(&v16, None, false), 0b101);
        drop(bs16);

        let mut bs_i32_min = ExactBitset::empty(&alloc);
        assert!(bs_i32_min.prepare(i32::MIN as i64 as u64, 10));
        bs_i32_min.insert_raw(i32::MIN as i64 as u64);
        bs_i32_min.insert_raw((i32::MIN as i64 + 1) as u64);
        let v32 = [i32::MIN, i32::MIN + 1, i32::MIN + 2, 0];
        // i32::MIN is INT_NULL -> must NOT match when pass_null = false!
        assert_eq!(
            bs_i32_min.probe_i32_word(&v32, Some(i32::MIN), false),
            0b0010
        );
        assert_eq!(
            bs_i32_min.probe_i32_word(&v32, Some(i32::MIN), true),
            0b0011
        );
        drop(bs_i32_min);

        let mut bsu32 = ExactBitset::empty(&alloc);
        assert!(bsu32.prepare(0, 16));
        bsu32.insert_raw(0);
        bsu32.insert_raw(5);
        let vu32 = [0u32, 5, 16, u32::MAX];
        // 0 is IPV4 NULL -> must NOT match when pass_null = false!
        assert_eq!(bsu32.probe_u32_word(&vu32, false), 0b0010);
        assert_eq!(bsu32.probe_u32_word(&vu32, true), 0b0011);
        drop(bsu32);
    }

    // 2. Direct 64-bit hash & sparse L1/L2 Bloom bypass parity across tail lengths 0..=513.
    {
        let build: Vec<i64> = (0..500)
            .map(|i| (i as i64) * 5_000_003 - 1_000_000_000)
            .collect();
        let rf = RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc);
        rf.build_from_i64_values(&build).unwrap();
        let rf_f64 = shared(
            RuntimeFilter::new(single_spec(SqlType::DOUBLE, false, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_f64: Vec<f64> = (0..200).map(|i| (i as f64) * 1.375 - 50.0).collect();
        run_join_build_with_filters(
            JoinKind::INNER,
            &[KeyColumn {
                ty: SqlType::DOUBLE,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }],
            &[fixed_desc(SqlType::DOUBLE, &build_f64)],
            build_f64.len(),
            &[0],
            &[(Arc::clone(&rf_f64), vec![0])],
            1,
            &alloc,
        )
        .unwrap();

        for len in [0usize, 1, 7, 8, 9, 63, 64, 65, 255, 256, 300, 513] {
            // Sparse: only 2 in-range hits per 256 rows (exercises L1/L2 sparse Bloom bypass!)
            let mut probe = vec![i64::MAX - 7; len];
            let mut expected = Vec::new();
            for (idx, slot) in probe.iter_mut().enumerate() {
                if idx % 128 == 5 {
                    *slot = build[idx % build.len()];
                    expected.push(idx as u32);
                }
            }
            let got = probe_single_desc(&rf, fixed_desc(SqlType::LONG, &probe), len, None, &alloc)
                .unwrap();
            assert_eq!(got, expected, "LONG sparse len={len}");

            let mut probe_f = vec![1e9f64; len];
            let mut expected_f = Vec::new();
            for (idx, slot) in probe_f.iter_mut().enumerate() {
                if idx % 128 == 3 {
                    *slot = build_f64[idx % build_f64.len()];
                    expected_f.push(idx as u32);
                }
            }
            let got_f = probe_single_desc(
                &rf_f64,
                fixed_desc(SqlType::DOUBLE, &probe_f),
                len,
                None,
                &alloc,
            )
            .unwrap();
            assert_eq!(got_f, expected_f, "DOUBLE sparse len={len}");
        }
        drop((rf, rf_f64));
    }

    // 3. 256-row cross-timestamp probes (TIMESTAMP <-> TIMESTAMP_NS, 600 rows including pre-1970,
    //    sub-microsecond, out-of-range, and nulls::LONG).
    {
        let build_us: Vec<i64> = (-100..200).map(|i| i * 50_000).collect(); // > 64 distinct -> Bloom/ExactBitset
        let rf_us =
            RuntimeFilter::new(single_spec(SqlType::TIMESTAMP_MICRO, false, &alloc), &alloc);
        rf_us.build_from_i64_values(&build_us).unwrap();
        let probe_ns: Vec<i64> = (0..600)
            .map(|i| match i % 6 {
                0 => build_us[i % build_us.len()] * 1_000, // exact hit
                1 => build_us[i % build_us.len()] * 1_000 + 500, // sub-microsecond miss
                2 => nulls::LONG,                          // NULL miss
                3 => i64::MAX - 1_000,                     // out of range miss
                _ => (i as i64 + 10_000) * 1_000_000_000,  // out of range miss
            })
            .collect();
        let kept_ns = probe_single_desc(
            &rf_us,
            fixed_desc(SqlType::TIMESTAMP_NANO, &probe_ns),
            probe_ns.len(),
            None,
            &alloc,
        )
        .unwrap();
        let expected_ns: Vec<u32> = (0..600u32).filter(|i| i % 6 == 0).collect();
        assert_eq!(kept_ns, expected_ns);
        drop(rf_us);

        // Reverse: TIMESTAMP_NS build probed by TIMESTAMP (including out-of-nano-range micros!).
        let build_ns: Vec<i64> = (-50..150).map(|i| i * 1_000_000_000).collect();
        let rf_ns = RuntimeFilter::new(single_spec(SqlType::TIMESTAMP_NANO, false, &alloc), &alloc);
        rf_ns.build_from_i64_values(&build_ns).unwrap();
        let probe_us: Vec<i64> = (0..600)
            .map(|i| match i % 5 {
                0 => build_ns[i % build_ns.len()] / 1_000, // exact hit
                1 => MAX_MICRO_FOR_NANO + 10,              // out of nano range -> miss
                2 => MIN_MICRO_FOR_NANO - 10,              // out of nano range -> miss
                3 => nulls::LONG,                          // NULL -> miss
                _ => 999_999_999,                          // miss
            })
            .collect();
        let kept_us = probe_single_desc(
            &rf_ns,
            fixed_desc(SqlType::TIMESTAMP_MICRO, &probe_us),
            probe_us.len(),
            None,
            &alloc,
        )
        .unwrap();
        let expected_us: Vec<u32> = (0..600u32).filter(|i| i % 5 == 0).collect();
        assert_eq!(kept_us, expected_us);
        drop(rf_ns);
    }

    // 4. 256-row wide dense probe (`UUID` and `VARCHAR`, > 64 distinct keys -> WordBloom, 600 rows).
    {
        let build_uuids: Vec<[u64; 2]> = (0..120u64).map(|i| [i + 1, i * 17 + 3]).collect();
        let rf_uuid = shared(
            RuntimeFilter::new(single_spec(SqlType::UUID, false, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        run_join_build_with_filters(
            JoinKind::INNER,
            &[KeyColumn {
                ty: SqlType::UUID,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }],
            &[fixed_desc(SqlType::UUID, &build_uuids)],
            build_uuids.len(),
            &[0],
            &[(Arc::clone(&rf_uuid), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        let probe_uuids: Vec<[u64; 2]> = (0..600u64)
            .map(|i| {
                if i % 4 == 0 {
                    build_uuids[(i as usize) % build_uuids.len()]
                } else if i % 4 == 1 {
                    [i64::MIN as u64, i64::MIN as u64] // UUID NULL
                } else {
                    [900_000 + i, 900_000 + i]
                }
            })
            .collect();
        let kept_u = probe_single_desc(
            &rf_uuid,
            fixed_desc(SqlType::UUID, &probe_uuids),
            probe_uuids.len(),
            None,
            &alloc,
        )
        .unwrap();
        for i in (0..600u32).step_by(4) {
            assert!(kept_u.contains(&i), "UUID false negative at row {i}");
        }
        assert!(kept_u.len() < 170);
        drop(rf_uuid);
    }

    // 5. Composite SIMD widening (`fold_composite_vector_word`) across fixed-width types +
    //    short-circuit when col 0 is all-NULL (`!is_null_equal`) while preserving col 1 CellError!
    {
        let b_bool: Vec<u8> = (0..300).map(|i| (i % 2) as u8).collect();
        let b_byte: Vec<i8> = (0..300).map(|i| ((i % 40) - 20) as i8).collect();
        let b_short: Vec<i16> = (0..300).map(|i| ((i % 100) - 50) as i16).collect();
        let b_char: Vec<u16> = (0..300).map(|i| (b'A' + (i % 26) as u8) as u16).collect();
        let b_ipv4: Vec<u32> = (0..300).map(|i| (i as u32) + 1).collect();
        let b_f32: Vec<f32> = (0..300).map(|i| (i as f32) * 0.5).collect();
        let b_f64: Vec<f64> = (0..300).map(|i| (i as f64) * 0.25).collect();
        let b_int: Vec<i32> = (0..300).collect();

        let rf_comp = shared(
            RuntimeFilter::new(
                RuntimeFilterSpec::new(
                    &[
                        RuntimeFilterKeySpec { ty: SqlType::BOOLEAN, is_null_equal: false },
                        RuntimeFilterKeySpec { ty: SqlType::BYTE, is_null_equal: false },
                        RuntimeFilterKeySpec { ty: SqlType::SHORT, is_null_equal: false },
                        RuntimeFilterKeySpec { ty: SqlType::CHAR, is_null_equal: false },
                        RuntimeFilterKeySpec { ty: SqlType::IPV4, is_null_equal: false },
                        RuntimeFilterKeySpec { ty: SqlType::FLOAT, is_null_equal: false },
                        RuntimeFilterKeySpec { ty: SqlType::DOUBLE, is_null_equal: false },
                        RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal: false },
                    ],
                    &alloc,
                )
                .unwrap(),
                &alloc,
            ),
            &alloc,
        )
        .unwrap();
        let keys: Vec<KeyColumn> = [
            SqlType::BOOLEAN,
            SqlType::BYTE,
            SqlType::SHORT,
            SqlType::CHAR,
            SqlType::IPV4,
            SqlType::FLOAT,
            SqlType::DOUBLE,
            SqlType::INT,
        ]
        .into_iter()
        .enumerate()
        .map(|(i, ty)| KeyColumn {
            ty,
            build: i as u32,
            probe: i as u32,
            is_null_equal: false,
        })
        .collect();
        let descs = [
            fixed_desc(SqlType::BOOLEAN, &b_bool),
            fixed_desc(SqlType::BYTE, &b_byte),
            fixed_desc(SqlType::SHORT, &b_short),
            fixed_desc(SqlType::CHAR, &b_char),
            fixed_desc(SqlType::IPV4, &b_ipv4),
            fixed_desc(SqlType::FLOAT, &b_f32),
            fixed_desc(SqlType::DOUBLE, &b_f64),
            fixed_desc(SqlType::INT, &b_int),
        ];
        run_join_build_with_filters(
            JoinKind::INNER,
            &keys,
            &descs,
            300,
            &[0; 8],
            &[(Arc::clone(&rf_comp), (0..8).collect())],
            1,
            &alloc,
        )
        .unwrap();
        let mut scratch = ProbeScratch::new(&alloc);
        let mut out = vec![0u32; 300];
        let kept = unsafe {
            rf_comp.probe_batch(
                &descs,
                &[0, 1, 2, 3, 4, 5, 6, 7],
                300,
                None,
                &mut out,
                &mut scratch,
            )
        }
        .unwrap();
        assert_eq!(kept, 300);

        // Short-circuit test: col 0 (INT) all NULL with `!is_null_equal`, col 1 (INT) has CellError
        // -> error on col 1 MUST still surface!
        let rf_err = shared(
            RuntimeFilter::new(
                RuntimeFilterSpec::new(
                    &[
                        RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal: false },
                        RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal: false },
                    ],
                    &alloc,
                )
                .unwrap(),
                &alloc,
            ),
            &alloc,
        )
        .unwrap();
        let err_keys = [
            KeyColumn {
                ty: SqlType::INT,
                build: 0,
                probe: 0,
                is_null_equal: false,
            },
            KeyColumn {
                ty: SqlType::INT,
                build: 1,
                probe: 1,
                is_null_equal: false,
            },
        ];
        run_join_build_with_filters(
            JoinKind::INNER,
            &err_keys,
            &[
                fixed_desc(SqlType::INT, &[1i32, 2]),
                fixed_desc(SqlType::INT, &[10i32, 20]),
            ],
            2,
            &[0, 0],
            &[(Arc::clone(&rf_err), vec![0, 1])],
            1,
            &alloc,
        )
        .unwrap();

        let all_null_int = [nulls::INT; 4];
        let ok_int = [10i32, 20, 30, 40];
        let cell_err = [CellError {
            row: 2,
            kind: ErrorKind::InconvertibleChar as u16,
            ..CellError::default()
        }];
        let err_col1 = ColumnDesc {
            errors: cell_err.as_ptr() as u64,
            error_count: 1,
            ..fixed_desc(SqlType::INT, &ok_int)
        };
        let k_err = unsafe {
            rf_err.probe_batch(
                &[fixed_desc(SqlType::INT, &all_null_int), err_col1],
                &[0, 1],
                4,
                None,
                &mut out,
                &mut scratch,
            )
        }
        .unwrap();
        assert_eq!(
            &out[..k_err],
            &[2],
            "CellError on col 1 must not be hidden by col 0 short-circuit"
        );
        // Without errors on col 1, all-NULL col 0 short-circuits cleanly to 0 rows.
        let k_zero = unsafe {
            rf_err.probe_batch(
                &[
                    fixed_desc(SqlType::INT, &all_null_int),
                    fixed_desc(SqlType::INT, &ok_int),
                ],
                &[0, 1],
                4,
                None,
                &mut out,
                &mut scratch,
            )
        }
        .unwrap();
        assert_eq!(k_zero, 0);
        drop((scratch, rf_comp, rf_err));
    }

    // 6. `contains_utf8` with NULL-only `ExactValues` (`count == 0`): must return `false`.
    {
        let rf_null_vc = shared(
            RuntimeFilter::new(single_spec(SqlType::VARCHAR, true, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let build_null_vc = Column::varchar(&[None, None]);
        run_join_build_with_filters(
            JoinKind::INNER,
            &[KeyColumn {
                ty: SqlType::VARCHAR,
                build: 0,
                probe: 0,
                is_null_equal: true,
            }],
            &[build_null_vc.desc()],
            2,
            &[0],
            &[(Arc::clone(&rf_null_vc), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf_null_vc.state(), FilterState::Ready);
        assert!(rf_null_vc.passes_null());
        assert!(!rf_null_vc.contains_utf8(b"anything"));
        drop(rf_null_vc);
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn exact_bitset_register_simd_matches_scalar_across_all_boundaries_and_types() {
    use crate::kernel::simd::{dispatch, Isa, Simd, SimdTask, Tier};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    struct ProbeAll<'a> {
        bs: &'a ExactBitset,
        v64: &'a [i64],
        v32: &'a [i32],
        v16: &'a [i16],
        v8: &'a [i8],
        vu32: &'a [u32],
        vu16: &'a [u16],
        pass_null: bool,
    }

    impl SimdTask for ProbeAll<'_> {
        type Output = (u64, u64, u64, u64, u64, u64);

        #[inline(always)]
        fn run<S: Simd>(self, simd: S) -> Self::Output {
            let reg = self.bs.reg_bitset::<S>();
            let m64 = self.bs.probe_i64_word_simd(
                simd,
                reg.as_ref(),
                self.v64,
                Some(i64::MIN),
                self.pass_null,
            );
            let m32 = self.bs.probe_i32_word_simd(
                simd,
                reg.as_ref(),
                self.v32,
                Some(i32::MIN),
                self.pass_null,
            );
            let m16 =
                self.bs
                    .probe_i16_word_simd(simd, reg.as_ref(), self.v16, None, self.pass_null);
            let m8 = self
                .bs
                .probe_i8_word_simd(simd, reg.as_ref(), self.v8, None, self.pass_null);
            let mu32 = self
                .bs
                .probe_u32_word_simd(simd, reg.as_ref(), self.vu32, self.pass_null);
            let mu16 = self
                .bs
                .probe_u16_word_simd(simd, reg.as_ref(), self.vu16, self.pass_null);
            (m64, m32, m16, m8, mu32, mu16)
        }
    }

    let tas = TestAllocatorState::new().with_memory_tracker();
    let alloc = tas.allocator();
    let mut rng = StdRng::seed_from_u64(0xF6_1024);

    // Every boundary place count: 1, 63, 64, 128, 255, 256, 257, 512, 1023, 1024, 1025
    // plus negative bases, cross-type delta > 0 (`min = -200` probed by `i8`), and i64 extremes.
    let cases: &[(i64, u64)] = &[
        (0, 0),
        (-10, 62),
        (-10, 63),
        (5, 127),
        (-200, 254),
        (-200, 255),
        (-200, 256),
        (-200, 300),
        (0, 511),
        (-500, 1022),
        (-500, 1023),
        (-500, 1024),
        (i64::MIN + 1, 63),
        (i64::MAX - 63, 63),
        (1, 255),
        (1, 511),
        (1, 1023),
        (70_000, 255),
    ];

    for &(min_signed, span) in cases {
        let mut bs = ExactBitset::empty(&alloc);
        assert!(bs.prepare(min_signed as u64, span));
        for off in 0..=span {
            if off == 0 || off == span || (off % 7 == 0) || rng.random_bool(0.3) {
                bs.insert_raw((min_signed as u64).wrapping_add(off));
            }
        }
        let mut v64 = [0i64; 64];
        let mut v32 = [0i32; 64];
        let mut v16 = [0i16; 64];
        let mut v8 = [0i8; 64];
        let mut vu32 = [0u32; 64];
        let mut vu16 = [0u16; 64];
        for i in 0..64 {
            let pick = match i % 8 {
                0 => i64::MIN,
                1 => min_signed.wrapping_sub(1),
                2 => min_signed.wrapping_add(span as i64).wrapping_add(1),
                3 => min_signed,
                4 => min_signed.wrapping_add(span as i64),
                5 => 0,
                6 => i64::MAX,
                _ => min_signed.wrapping_add(rng.random_range(0..=span) as i64),
            };
            v64[i] = pick;
            v32[i] = if i % 9 == 0 { i32::MIN } else { pick as i32 };
            v16[i] = pick as i16;
            v8[i] = pick as i8;
            vu32[i] = if i % 9 == 0 { 0 } else { pick as u32 };
            vu16[i] = if i % 9 == 0 { 0 } else { pick as u16 };
        }

        for pass_null in [false, true] {
            let exp64 = bs.probe_i64_word(&v64, Some(i64::MIN), pass_null);
            let exp32 = bs.probe_i32_word(&v32, Some(i32::MIN), pass_null);
            let exp16 = bs.probe_i16_word(&v16, None, pass_null);
            let exp8 = bs.probe_i8_word(&v8, None, pass_null);
            let expu32 = bs.probe_u32_word(&vu32, pass_null);
            let expu16 = bs.probe_u16_word(&vu16, pass_null);

            for &isa in Isa::ALL {
                if !isa.is_supported() {
                    continue;
                }
                let tier = Tier::new(isa).unwrap();
                let (g64, g32, g16, g8, gu32, gu16) = dispatch(
                    tier,
                    ProbeAll {
                        bs: &bs,
                        v64: &v64,
                        v32: &v32,
                        v16: &v16,
                        v8: &v8,
                        vu32: &vu32,
                        vu16: &vu16,
                        pass_null,
                    },
                );
                assert_eq!(
                    g64,
                    exp64,
                    "i64 isa={} min={min_signed} span={span}",
                    isa.name()
                );
                assert_eq!(
                    g32,
                    exp32,
                    "i32 isa={} min={min_signed} span={span}",
                    isa.name()
                );
                assert_eq!(
                    g16,
                    exp16,
                    "i16 isa={} min={min_signed} span={span}",
                    isa.name()
                );
                assert_eq!(
                    g8,
                    exp8,
                    "i8 isa={} min={min_signed} span={span}",
                    isa.name()
                );
                assert_eq!(
                    gu32,
                    expu32,
                    "u32 isa={} min={min_signed} span={span}",
                    isa.name()
                );
                assert_eq!(
                    gu16,
                    expu16,
                    "u16 isa={} min={min_signed} span={span}",
                    isa.name()
                );
            }
        }
        drop(bs);
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

// =============================================================================
// M4-Part2B: Vectorized text, composite stored-word build, 128-bit & OOM tests
// =============================================================================

#[test]
fn m4_part2b_varchar_and_string_vectorized_key_reader_hash_parity() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Cover every length class: empty, <=4B, 5..=12B, 13..=64B, >64B, multibyte UTF-8, and NULL.
    let mut build_texts: Vec<Option<Vec<u8>>> = vec![
        Some(b"".to_vec()),
        Some(b"a".to_vec()),
        Some(b"abcd".to_vec()),
        Some(b"hello_12byte".to_vec()),
        Some(b"thirteenbytes".to_vec()),
        Some("multi_utf8_\u{00e9}\u{1f680}".as_bytes().to_vec()),
        Some(vec![b'q'; 97]),
        None,
    ];
    for i in 0..320u32 {
        build_texts.push(Some(
            format!("key_{i:04}_payload_{:x}", i * 31).into_bytes(),
        ));
    }
    let build_set: HashSet<Vec<u8>> = build_texts.iter().flatten().cloned().collect();

    let mut probe_texts: Vec<Option<Vec<u8>>> = build_texts.clone();
    for i in 0..700u32 {
        probe_texts.push(Some(format!("miss_{i:04}_noise_{:x}", i * 17).into_bytes()));
    }
    probe_texts.push(None);
    let p_vc = Column::varchar(&probe_texts);
    let p_str_vals: Vec<Option<Vec<u8>>> = probe_texts
        .iter()
        .map(|opt| {
            opt.as_deref()
                .map(|b| utf16(std::str::from_utf8(b).unwrap()))
        })
        .collect();
    let p_str = Column::strings(&p_str_vals);
    let sel: Vec<u32> = (0..probe_texts.len() as u32)
        .filter(|i| i % 3 != 1)
        .collect();

    for is_null_equal in [false, true] {
        // Build via JoinBuild so the stored-hash path is exercised for single VARCHAR key too.
        let b_vc = Column::varchar(&build_texts);
        let rf_spec = single_spec(SqlType::VARCHAR, is_null_equal, &alloc);
        let rf = shared(RuntimeFilter::new(rf_spec, &alloc), &alloc).unwrap();
        let keys = [KeyColumn {
            ty: SqlType::VARCHAR,
            build: 0,
            probe: 0,
            is_null_equal,
        }];
        let (_js, _jb) = run_join_build_with_filters(
            JoinKind::INNER,
            &keys,
            &[b_vc.desc()],
            build_texts.len(),
            &[0],
            &[(Arc::clone(&rf), vec![0])],
            2,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.state(), FilterState::Ready);

        // Probe both VARCHAR (vectorized ProbeVarcharTask) and STRING (UTF-16 -> UTF-8 hash).
        for desc in [p_vc.desc(), p_str.desc()] {
            for input_sel in [None, Some(sel.as_slice())] {
                let got =
                    probe_single_desc(&rf, desc, probe_texts.len(), input_sel, &alloc).unwrap();
                let got_set: HashSet<u32> = got.iter().copied().collect();
                let rows: Vec<u32> = match input_sel {
                    None => (0..probe_texts.len() as u32).collect(),
                    Some(s) => s.to_vec(),
                };
                let mut fp = 0usize;
                let mut neg = 0usize;
                for &r in &rows {
                    match &probe_texts[r as usize] {
                        None => assert_eq!(
                            got_set.contains(&r),
                            is_null_equal,
                            "null row {r} is_null_equal={is_null_equal}"
                        ),
                        Some(b) if build_set.contains(b) => {
                            assert!(got_set.contains(&r), "false negative at row {r}");
                        }
                        Some(_) => {
                            neg += 1;
                            if got_set.contains(&r) {
                                fp += 1;
                            }
                        }
                    }
                }
                assert!(fp * 20 <= neg.max(1), "excessive FPR {fp}/{neg}");
            }
        }
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m4_part2b_composite_stored_word_builds_key_reader_probe_and_aba() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. Composite (LONG, INT) and (INT, VARCHAR) built via JoinBuild stored-word path,
    //    probed through the cached KeyReader composite path, across 1 and 4 merge drivers.
    let b_len = 600usize;
    let b_long: Vec<i64> = (0..b_len)
        .map(|i| {
            if i == 5 {
                nulls::LONG
            } else {
                (i as i64) * 13 - 500
            }
        })
        .collect();
    let b_int: Vec<i32> = (0..b_len)
        .map(|i| {
            if i == 9 {
                nulls::INT
            } else {
                (i as i32) * 7 + 3
            }
        })
        .collect();
    let b_vc_data: Vec<Option<Vec<u8>>> = (0..b_len)
        .map(|i| {
            if i == 11 {
                None
            } else {
                Some(format!("tok_{i:04}_abc").into_bytes())
            }
        })
        .collect();
    let b_vc = Column::varchar(&b_vc_data);

    let p_len = 1_100usize;
    let p_long: Vec<i64> = (0..p_len)
        .map(|i| {
            if i < b_len {
                b_long[i]
            } else if i == b_len {
                nulls::LONG
            } else {
                (i as i64) * 999 + 1
            }
        })
        .collect();
    let p_int: Vec<i32> = (0..p_len)
        .map(|i| {
            if i < b_len {
                b_int[i]
            } else if i == b_len {
                b_int[5]
            } else {
                (i as i32) * 53 + 11
            }
        })
        .collect();
    let p_vc_data: Vec<Option<Vec<u8>>> = (0..p_len)
        .map(|i| {
            if i < b_len {
                b_vc_data[i].clone()
            } else {
                Some(format!("miss_{i:04}_xyz").into_bytes())
            }
        })
        .collect();
    let p_vc = Column::varchar(&p_vc_data);

    // Reuse one ProbeScratch across back-to-back filters with flipped is_null_equal to
    // guard against ABA cache collisions on recycled heap allocations.
    let mut scratch = ProbeScratch::new(&alloc);
    let mut out = vec![0u32; p_len];

    for (drivers, is_null_equal) in [(1, false), (4, true), (2, false)] {
        // (a) (LONG, INT)
        let rf_spec = RuntimeFilterSpec::new(
            &[
                RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal },
                RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal },
            ],
            &alloc,
        )
        .unwrap();
        let rf = shared(RuntimeFilter::new(rf_spec, &alloc), &alloc).unwrap();
        let keys = [
            KeyColumn {
                ty: SqlType::LONG,
                build: 0,
                probe: 0,
                is_null_equal,
            },
            KeyColumn {
                ty: SqlType::INT,
                build: 1,
                probe: 1,
                is_null_equal,
            },
        ];
        let (_js, _jb) = run_join_build_with_filters(
            JoinKind::INNER,
            &keys,
            &[
                fixed_desc(SqlType::LONG, &b_long),
                fixed_desc(SqlType::INT, &b_int),
            ],
            b_len,
            &[0, 0],
            &[(Arc::clone(&rf), vec![0, 1])],
            drivers,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.state(), FilterState::Ready);

        let p_descs = [
            fixed_desc(SqlType::LONG, &p_long),
            fixed_desc(SqlType::INT, &p_int),
        ];
        let n = unsafe { rf.probe_batch(&p_descs, &[0, 1], p_len, None, &mut out, &mut scratch) }
            .unwrap();
        let hits: HashSet<u32> = out[..n].iter().copied().collect();
        for r in 0..b_len {
            let has_null = b_long[r] == nulls::LONG || b_int[r] == nulls::INT;
            if has_null {
                assert_eq!(
                    hits.contains(&(r as u32)),
                    is_null_equal,
                    "composite (LONG,INT) null row {r} drivers={drivers} ne={is_null_equal}"
                );
            } else {
                assert!(
                    hits.contains(&(r as u32)),
                    "composite (LONG,INT) false negative row {r}"
                );
            }
        }
        // Row b_len matches the partial-null key at index 5: (NULL, b_int[5]).
        assert_eq!(
            hits.contains(&(b_len as u32)),
            is_null_equal,
            "ABA / partial-null row {b_len} ne={is_null_equal}"
        );
        drop(rf);

        // (b) (INT, VARCHAR)
        let rf_spec2 = RuntimeFilterSpec::new(
            &[
                RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal },
                RuntimeFilterKeySpec { ty: SqlType::VARCHAR, is_null_equal },
            ],
            &alloc,
        )
        .unwrap();
        let rf2 = shared(RuntimeFilter::new(rf_spec2, &alloc), &alloc).unwrap();
        let keys2 = [
            KeyColumn {
                ty: SqlType::INT,
                build: 0,
                probe: 0,
                is_null_equal,
            },
            KeyColumn {
                ty: SqlType::VARCHAR,
                build: 1,
                probe: 1,
                is_null_equal,
            },
        ];
        let (_js2, _jb2) = run_join_build_with_filters(
            JoinKind::INNER,
            &keys2,
            &[fixed_desc(SqlType::INT, &b_int), b_vc.desc()],
            b_len,
            &[0, 0],
            &[(Arc::clone(&rf2), vec![0, 1])],
            drivers,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf2.state(), FilterState::Ready);

        let p_descs2 = [fixed_desc(SqlType::INT, &p_int), p_vc.desc()];
        let n2 =
            unsafe { rf2.probe_batch(&p_descs2, &[0, 1], p_len, None, &mut out, &mut scratch) }
                .unwrap();
        let hits2: HashSet<u32> = out[..n2].iter().copied().collect();
        for r in 0..b_len {
            let has_null = b_int[r] == nulls::INT || b_vc_data[r].is_none();
            if has_null {
                assert_eq!(
                    hits2.contains(&(r as u32)),
                    is_null_equal,
                    "composite (INT,VARCHAR) null row {r} ne={is_null_equal}"
                );
            } else {
                assert!(
                    hits2.contains(&(r as u32)),
                    "composite (INT,VARCHAR) false negative row {r}"
                );
            }
        }
    }

    drop(scratch);
    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m4_part2b_vectorized_128bit_uuid_and_decimal128_probes() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Exercise ProbePair128Task (> 256 rows -> full chunks + remainder) for both UUID and
    // DECIMAL128, with NULLs, extremes, selection vectors, and is_null_equal toggled.
    let d128 = SqlType::decimal_in(tag::DECIMAL128, 38, 6);
    let mut b_uuid: Vec<[u64; 2]> = vec![[nulls::LONG as u64, nulls::LONG as u64]];
    let mut b_dec: Vec<[u64; 2]> = vec![
        i128_to_decimal128(i128::MIN),
        i128_to_decimal128(i128::MIN + 1),
        i128_to_decimal128(-1),
        i128_to_decimal128(0),
        i128_to_decimal128(1),
        i128_to_decimal128(i128::MAX),
    ];
    for i in 1..400u64 {
        b_uuid.push([i.wrapping_mul(0x9e37_79b9_7f4a_7c15), i ^ 0x55aa_55aa]);
        b_dec.push(i128_to_decimal128((i as i128) * 1_000_003 - 200_000_000));
    }

    let mut p_uuid = b_uuid.clone();
    let mut p_dec = b_dec.clone();
    for i in 1..600u64 {
        p_uuid.push([
            i.wrapping_mul(0xbf58_476d_1ce4_e5b9) ^ 1,
            i.wrapping_add(99_999),
        ]);
        p_dec.push(i128_to_decimal128((i as i128) * 7_919 + 900_000_000_000));
    }
    let sel_u: Vec<u32> = (0..p_uuid.len() as u32).filter(|i| i % 2 == 0).collect();
    let sel_d: Vec<u32> = (0..p_dec.len() as u32).filter(|i| i % 3 != 0).collect();

    for is_null_equal in [false, true] {
        // UUID
        let rf_u = shared(
            RuntimeFilter::new(single_spec(SqlType::UUID, is_null_equal, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let keys_u = [KeyColumn {
            ty: SqlType::UUID,
            build: 0,
            probe: 0,
            is_null_equal,
        }];
        let _ = run_join_build_with_filters(
            JoinKind::INNER,
            &keys_u,
            &[fixed_desc(SqlType::UUID, &b_uuid)],
            b_uuid.len(),
            &[0],
            &[(Arc::clone(&rf_u), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf_u.state(), FilterState::Ready);
        for input_sel in [None, Some(sel_u.as_slice())] {
            let got = probe_single_desc(
                &rf_u,
                fixed_desc(SqlType::UUID, &p_uuid),
                p_uuid.len(),
                input_sel,
                &alloc,
            )
            .unwrap();
            let got_set: HashSet<u32> = got.iter().copied().collect();
            let rows: Vec<u32> =
                input_sel.map_or_else(|| (0..p_uuid.len() as u32).collect(), |s| s.to_vec());
            for &r in &rows {
                if r == 0 {
                    assert_eq!(got_set.contains(&0), is_null_equal);
                } else if (r as usize) < b_uuid.len() {
                    assert!(got_set.contains(&r), "UUID false negative row {r}");
                }
            }
        }

        // DECIMAL128
        let rf_d = shared(
            RuntimeFilter::new(single_spec(d128, is_null_equal, &alloc), &alloc),
            &alloc,
        )
        .unwrap();
        let keys_d = [KeyColumn { ty: d128, build: 0, probe: 0, is_null_equal }];
        let _ = run_join_build_with_filters(
            JoinKind::INNER,
            &keys_d,
            &[fixed_desc(d128, &b_dec)],
            b_dec.len(),
            &[0],
            &[(Arc::clone(&rf_d), vec![0])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf_d.state(), FilterState::Ready);
        for input_sel in [None, Some(sel_d.as_slice())] {
            let got = probe_single_desc(
                &rf_d,
                fixed_desc(d128, &p_dec),
                p_dec.len(),
                input_sel,
                &alloc,
            )
            .unwrap();
            let got_set: HashSet<u32> = got.iter().copied().collect();
            let rows: Vec<u32> =
                input_sel.map_or_else(|| (0..p_dec.len() as u32).collect(), |s| s.to_vec());
            for &r in &rows {
                if r == 0 {
                    assert_eq!(got_set.contains(&0), is_null_equal);
                } else if (r as usize) < b_dec.len() {
                    assert!(got_set.contains(&r), "DECIMAL128 false negative row {r}");
                }
            }
        }
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m4_part2b_tight_memory_oom_key_reader_and_stored_word_build() {
    let b_int: Vec<i32> = (0..180).map(|i| i * 11 - 500).collect();
    let b_vc_data: Vec<Option<Vec<u8>>> = (0..180)
        .map(|i| Some(format!("oom_key_{i:03}_val").into_bytes()))
        .collect();
    let b_vc = Column::varchar(&b_vc_data);
    let p_int: Vec<i32> = (0..320)
        .map(|i| if i < 180 { b_int[i] } else { i as i32 * 997 })
        .collect();
    let p_vc_data: Vec<Option<Vec<u8>>> = (0..320)
        .map(|i| {
            if i < 180 {
                b_vc_data[i].clone()
            } else {
                Some(format!("oom_miss_{i:03}").into_bytes())
            }
        })
        .collect();
    let p_vc = Column::varchar(&p_vc_data);

    breach_everywhere(|tas| {
        let alloc = tas.allocator();
        let key_cols = [
            KeyColumn {
                ty: SqlType::INT,
                build: 0,
                probe: 0,
                is_null_equal: false,
            },
            KeyColumn {
                ty: SqlType::VARCHAR,
                build: 1,
                probe: 1,
                is_null_equal: false,
            },
        ];
        let spec = EitherSpec::new(
            SpecParts {
                kind: JoinKind::INNER,
                keys: &key_cols,
                stored: &[],
                output: &[],
                deferred: None,
                residual: None,
                extension: Extension::ByKeys,
                is_counting: false,
                extremes: None,
            },
            None,
            true,
            &alloc,
        )?;
        let build = EitherBuild::new(&spec, b_int.len() as u64, 0, &alloc)?;
        let rf_spec = RuntimeFilterSpec::new(
            &[
                RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal: false },
                RuntimeFilterKeySpec { ty: SqlType::VARCHAR, is_null_equal: false },
            ],
            &alloc,
        )?;
        let rf = shared(RuntimeFilter::new(rf_spec, &alloc), &alloc)?;
        build.attach_runtime_filter(Arc::clone(&rf), &[0, 1])?;

        let mut drv = EitherBuildDriver::new(&spec, &alloc)?;
        let b_descs = [fixed_desc(SqlType::INT, &b_int), b_vc.desc()];
        assert!(unsafe { drv.push(&build, &b_descs, b_int.len(), &[0, 0]) }?);
        build.finish(&mut drv)?;
        loop {
            let tasks = unsafe { build.next_round(&[0, 0], 1) }?;
            if tasks == 0 {
                break;
            }
            for t in 0..tasks {
                build.merge(&mut drv, t)?;
            }
        }
        assert!(matches!(
            rf.state(),
            FilterState::Ready | FilterState::Bypassed
        ));

        let p_descs = [fixed_desc(SqlType::INT, &p_int), p_vc.desc()];
        let mut out = vec![0u32; p_int.len()];
        let mut scratch = ProbeScratch::new(&alloc);
        let n = unsafe {
            rf.probe_batch(&p_descs, &[0, 1], p_int.len(), None, &mut out, &mut scratch)
        }?;
        let hits: HashSet<u32> = out[..n].iter().copied().collect();
        for r in 0..b_int.len() as u32 {
            assert!(hits.contains(&r), "OOM recovery false negative at row {r}");
        }
        Ok(())
    });
}

#[test]
fn m4_part2b_composite_nan_boolean_null_key_parity_all_paths() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let mut scratch = ProbeScratch::new(&alloc);

    // 1. Composite (DOUBLE, INT) and (FLOAT, INT) with non-canonical NaNs (-NaN, payload NaN)
    //    under is_null_equal = true across both JoinBuild and probe paths (with/without input_sel).
    let neg_nan_f64 = f64::from_bits(0xFFF8_0000_0000_0001);
    let pos_nan_f64 = f64::NAN;
    let payload_nan_f64 = f64::from_bits(0x7FF8_0000_0000_0042);
    let b_f64 = [neg_nan_f64, 1.5, -0.0, 42.0];
    let b_i32 = [1i32, 2, 3, 4];
    let p_f64 = [pos_nan_f64, payload_nan_f64, 1.5, -0.0, 99.0];
    let p_i32 = [1i32, 1, 2, 3, 99];
    let sel5 = [0u32, 1, 2, 3, 4];

    for is_null_equal in [true, false] {
        let rf_spec = RuntimeFilterSpec::new(
            &[
                RuntimeFilterKeySpec { ty: SqlType::DOUBLE, is_null_equal },
                RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal },
            ],
            &alloc,
        )
        .unwrap();
        let rf = shared(RuntimeFilter::new(rf_spec, &alloc), &alloc).unwrap();
        let keys = [
            KeyColumn {
                ty: SqlType::DOUBLE,
                build: 0,
                probe: 0,
                is_null_equal,
            },
            KeyColumn {
                ty: SqlType::INT,
                build: 1,
                probe: 1,
                is_null_equal,
            },
        ];
        let _ = run_join_build_with_filters(
            JoinKind::INNER,
            &keys,
            &[
                fixed_desc(SqlType::DOUBLE, &b_f64),
                fixed_desc(SqlType::INT, &b_i32),
            ],
            b_f64.len(),
            &[0, 0],
            &[(Arc::clone(&rf), vec![0, 1])],
            1,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.state(), FilterState::Ready);

        let p_descs = [
            fixed_desc(SqlType::DOUBLE, &p_f64),
            fixed_desc(SqlType::INT, &p_i32),
        ];
        for input_sel in [None, Some(sel5.as_slice())] {
            let mut out = vec![0u32; p_f64.len()];
            let n = unsafe {
                rf.probe_batch(
                    &p_descs,
                    &[0, 1],
                    p_f64.len(),
                    input_sel,
                    &mut out,
                    &mut scratch,
                )
            }
            .unwrap();
            let hits: HashSet<u32> = out[..n].iter().copied().collect();
            assert_eq!(
                hits.contains(&0),
                is_null_equal,
                "f64 +NaN vs -NaN ne={is_null_equal} sel={input_sel:?}"
            );
            assert_eq!(
                hits.contains(&1),
                is_null_equal,
                "f64 payload NaN vs -NaN ne={is_null_equal} sel={input_sel:?}"
            );
            assert!(hits.contains(&2), "f64 1.5 false negative");
            assert!(hits.contains(&3), "f64 -0.0 false negative");
        }
    }

    // Also test FLOAT (-NaN vs +NaN) under is_null_equal = true.
    let b_f32 = [f32::from_bits(0xFFC0_0001), 3.25f32];
    let b_i32_2 = [10i32, 20];
    let p_f32 = [f32::NAN, 3.25f32];
    let p_i32_2 = [10i32, 20];
    let sel2 = [0u32, 1];
    let rf_f32 = shared(
        RuntimeFilter::new(
            RuntimeFilterSpec::new(
                &[
                    RuntimeFilterKeySpec { ty: SqlType::FLOAT, is_null_equal: true },
                    RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal: true },
                ],
                &alloc,
            )
            .unwrap(),
            &alloc,
        ),
        &alloc,
    )
    .unwrap();
    let _ = run_join_build_with_filters(
        JoinKind::INNER,
        &[
            KeyColumn {
                ty: SqlType::FLOAT,
                build: 0,
                probe: 0,
                is_null_equal: true,
            },
            KeyColumn {
                ty: SqlType::INT,
                build: 1,
                probe: 1,
                is_null_equal: true,
            },
        ],
        &[
            fixed_desc(SqlType::FLOAT, &b_f32),
            fixed_desc(SqlType::INT, &b_i32_2),
        ],
        b_f32.len(),
        &[0, 0],
        &[(Arc::clone(&rf_f32), vec![0, 1])],
        1,
        &alloc,
    )
    .unwrap();
    for input_sel in [None, Some(sel2.as_slice())] {
        let mut out = vec![0u32; 2];
        let n = unsafe {
            rf_f32.probe_batch(
                &[
                    fixed_desc(SqlType::FLOAT, &p_f32),
                    fixed_desc(SqlType::INT, &p_i32_2),
                ],
                &[0, 1],
                2,
                input_sel,
                &mut out,
                &mut scratch,
            )
        }
        .unwrap();
        let hits: HashSet<u32> = out[..n].iter().copied().collect();
        assert!(hits.contains(&0), "f32 +NaN vs -NaN false negative");
        assert!(hits.contains(&1), "f32 3.25 false negative");
    }

    // 2. Composite (BOOLEAN, INT) with non-0/1 truthy bytes (2u8, 0xFFu8 vs 1u8).
    let b_bool = [2u8, 0u8];
    let p_bool = [1u8, 0xFFu8, 0u8];
    let p_bool_i32 = [10i32, 10, 20];
    let sel3 = [0u32, 1, 2];
    let rf_bool = shared(
        RuntimeFilter::new(
            RuntimeFilterSpec::new(
                &[
                    RuntimeFilterKeySpec { ty: SqlType::BOOLEAN, is_null_equal: false },
                    RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal: false },
                ],
                &alloc,
            )
            .unwrap(),
            &alloc,
        ),
        &alloc,
    )
    .unwrap();
    let _ = run_join_build_with_filters(
        JoinKind::INNER,
        &[
            KeyColumn {
                ty: SqlType::BOOLEAN,
                build: 0,
                probe: 0,
                is_null_equal: false,
            },
            KeyColumn {
                ty: SqlType::INT,
                build: 1,
                probe: 1,
                is_null_equal: false,
            },
        ],
        &[
            fixed_desc(SqlType::BOOLEAN, &b_bool),
            fixed_desc(SqlType::INT, &b_i32_2),
        ],
        b_bool.len(),
        &[0, 0],
        &[(Arc::clone(&rf_bool), vec![0, 1])],
        1,
        &alloc,
    )
    .unwrap();
    for input_sel in [None, Some(sel3.as_slice())] {
        let mut out = vec![0u32; 3];
        let n = unsafe {
            rf_bool.probe_batch(
                &[
                    fixed_desc(SqlType::BOOLEAN, &p_bool),
                    fixed_desc(SqlType::INT, &p_bool_i32),
                ],
                &[0, 1],
                3,
                input_sel,
                &mut out,
                &mut scratch,
            )
        }
        .unwrap();
        let hits: HashSet<u32> = out[..n].iter().copied().collect();
        assert!(hits.contains(&0), "BOOLEAN 1u8 vs 2u8 false negative");
        assert!(hits.contains(&1), "BOOLEAN 0xFFu8 vs 2u8 false negative");
        assert!(hits.contains(&2), "BOOLEAN 0u8 vs 0u8 false negative");
    }

    // 3. Composite (NULL, INT) with non-zero dummy bytes in the NULL column.
    let b_null_dummy = [0xAAu8, 0xBBu8];
    let p_null_dummy = [0x11u8, 0x22u8];
    for is_null_equal in [true, false] {
        let rf_null = shared(
            RuntimeFilter::new(
                RuntimeFilterSpec::new(
                    &[
                        RuntimeFilterKeySpec { ty: SqlType::NULL, is_null_equal },
                        RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal },
                    ],
                    &alloc,
                )
                .unwrap(),
                &alloc,
            ),
            &alloc,
        )
        .unwrap();
        let _ = run_join_build_with_filters(
            JoinKind::INNER,
            &[
                KeyColumn {
                    ty: SqlType::NULL,
                    build: 0,
                    probe: 0,
                    is_null_equal,
                },
                KeyColumn {
                    ty: SqlType::INT,
                    build: 1,
                    probe: 1,
                    is_null_equal,
                },
            ],
            &[
                fixed_desc(SqlType::NULL, &b_null_dummy),
                fixed_desc(SqlType::INT, &b_i32_2),
            ],
            2,
            &[0, 0],
            &[(Arc::clone(&rf_null), vec![0, 1])],
            1,
            &alloc,
        )
        .unwrap();
        if is_null_equal {
            assert_eq!(rf_null.state(), FilterState::Ready);
            assert_eq!(rf_null.stats().has_null, 1);
            assert!(rf_null.passes_null());
            for input_sel in [None, Some(sel2.as_slice())] {
                let mut out = vec![0u32; 2];
                let n = unsafe {
                    rf_null.probe_batch(
                        &[
                            fixed_desc(SqlType::NULL, &p_null_dummy),
                            fixed_desc(SqlType::INT, &p_i32_2),
                        ],
                        &[0, 1],
                        2,
                        input_sel,
                        &mut out,
                        &mut scratch,
                    )
                }
                .unwrap();
                let hits: HashSet<u32> = out[..n].iter().copied().collect();
                assert!(hits.contains(&0), "NULL dummy byte mismatch row 0");
                assert!(hits.contains(&1), "NULL dummy byte mismatch row 1");
            }
        } else {
            assert_eq!(rf_null.state(), FilterState::Empty);
            assert!(!rf_null.passes_null());
        }
    }

    drop(rf_bool);
    drop(rf_f32);
    drop(scratch);
    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m4_part2b_composite_has_null_and_passes_null_stats() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    let b_long = [nulls::LONG, nulls::LONG, 10i64, 20];
    let b_int = [nulls::INT, 7i32, nulls::INT, 30];

    for is_null_equal in [true, false] {
        let rf = shared(
            RuntimeFilter::new(
                RuntimeFilterSpec::new(
                    &[
                        RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal },
                        RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal },
                    ],
                    &alloc,
                )
                .unwrap(),
                &alloc,
            ),
            &alloc,
        )
        .unwrap();
        let _ = run_join_build_with_filters(
            JoinKind::INNER,
            &[
                KeyColumn {
                    ty: SqlType::LONG,
                    build: 0,
                    probe: 0,
                    is_null_equal,
                },
                KeyColumn {
                    ty: SqlType::INT,
                    build: 1,
                    probe: 1,
                    is_null_equal,
                },
            ],
            &[
                fixed_desc(SqlType::LONG, &b_long),
                fixed_desc(SqlType::INT, &b_int),
            ],
            b_long.len(),
            &[0, 0],
            &[(Arc::clone(&rf), vec![0, 1])],
            2,
            &alloc,
        )
        .unwrap();
        assert_eq!(rf.state(), FilterState::Ready);
        if is_null_equal {
            assert_eq!(rf.stats().has_null, 1, "composite has_null must be 1");
            assert!(rf.passes_null(), "composite passes_null must be true");
        } else {
            assert_eq!(rf.stats().has_null, 0, "stored-word equi-join drops nulls");
            assert!(!rf.passes_null(), "is_null_equal=false must not pass null");
        }
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m4_part2b_cross_type_composite_null_vs_non_nullable_filter() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let mut scratch = ProbeScratch::new(&alloc);

    // Build composite (SHORT, INT) containing (0i16, 42i32) with is_null_equal = true.
    let b_short = [0i16, 5i16];
    let b_int = [42i32, 99i32];
    let rf = shared(
        RuntimeFilter::new(
            RuntimeFilterSpec::new(
                &[
                    RuntimeFilterKeySpec { ty: SqlType::SHORT, is_null_equal: true },
                    RuntimeFilterKeySpec { ty: SqlType::INT, is_null_equal: true },
                ],
                &alloc,
            )
            .unwrap(),
            &alloc,
        ),
        &alloc,
    )
    .unwrap();
    let _ = run_join_build_with_filters(
        JoinKind::INNER,
        &[
            KeyColumn {
                ty: SqlType::SHORT,
                build: 0,
                probe: 0,
                is_null_equal: true,
            },
            KeyColumn {
                ty: SqlType::INT,
                build: 1,
                probe: 1,
                is_null_equal: true,
            },
        ],
        &[
            fixed_desc(SqlType::SHORT, &b_short),
            fixed_desc(SqlType::INT, &b_int),
        ],
        b_short.len(),
        &[0, 0],
        &[(Arc::clone(&rf), vec![0, 1])],
        1,
        &alloc,
    )
    .unwrap();
    assert_eq!(rf.state(), FilterState::Ready);

    // 1. Cross-type INT(NULL) against non-nullable SHORT(0) must NOT match!
    let p_int_k0 = [nulls::INT, 0i32, 5i32];
    let p_int_k1 = [42i32, 42i32, 99i32];
    let mut out = vec![0u32; 3];
    let n = unsafe {
        rf.probe_batch(
            &[
                fixed_desc(SqlType::INT, &p_int_k0),
                fixed_desc(SqlType::INT, &p_int_k1),
            ],
            &[0, 1],
            3,
            None,
            &mut out,
            &mut scratch,
        )
    }
    .unwrap();
    assert_eq!(&out[..n], &[1, 2], "INT(NULL) must not match SHORT(0)");

    // 2. ABSENT nullable INT column against non-nullable SHORT(0) must NOT match!
    let absent_int = ColumnDesc {
        layout: layout::ABSENT,
        ty: SqlType::INT.code(),
        ..ColumnDesc::default()
    };
    let n_abs = unsafe {
        rf.probe_batch(
            &[absent_int, fixed_desc(SqlType::INT, &p_int_k1)],
            &[0, 1],
            3,
            None,
            &mut out,
            &mut scratch,
        )
    }
    .unwrap();
    assert_eq!(n_abs, 0, "ABSENT nullable INT must not match SHORT(0)");

    drop(rf);
    drop(scratch);
    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m4_part2b_exact_values_overflow_and_float_full_word_tail_parity() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. ExactValues capacity overflow on fixed and utf8 without OOM.
    let mut ev_i32 = ExactValues::new(4, &alloc);
    for i in 0..=(MAX_EXACT_VALUES as i32) {
        ev_i32.insert_fixed(&i.to_le_bytes());
    }
    assert!(!ev_i32.is_valid());
    assert!(take_last_alloc_error().is_none());

    let mut ev_txt = ExactValues::new(0, &alloc);
    let big = vec![b'x'; 5_000];
    ev_txt.insert_utf8(&big);
    assert!(!ev_txt.is_valid());
    assert!(take_last_alloc_error().is_none());

    // 2. FLOAT/DOUBLE filter probed across full 64-row SIMD word + scalar tail (70 rows).
    let b_f64 = [
        f64::NEG_INFINITY,
        -10.5,
        0.0,
        42.25,
        f64::INFINITY,
        f64::NAN,
    ];
    let mut p_f64 = Vec::with_capacity(70);
    for i in 0..70 {
        p_f64.push(b_f64[i % b_f64.len()]);
    }
    let rf = shared(
        RuntimeFilter::new(single_spec(SqlType::DOUBLE, true, &alloc), &alloc),
        &alloc,
    )
    .unwrap();
    let _ = run_join_build_with_filters(
        JoinKind::INNER,
        &[KeyColumn {
            ty: SqlType::DOUBLE,
            build: 0,
            probe: 0,
            is_null_equal: true,
        }],
        &[fixed_desc(SqlType::DOUBLE, &b_f64)],
        b_f64.len(),
        &[0],
        &[(Arc::clone(&rf), vec![0])],
        1,
        &alloc,
    )
    .unwrap();
    let got = probe_single_desc(
        &rf,
        fixed_desc(SqlType::DOUBLE, &p_f64),
        p_f64.len(),
        None,
        &alloc,
    )
    .unwrap();
    assert_eq!(got.len(), 70);

    drop(ev_i32);
    drop(ev_txt);
    drop(rf);
    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m4_part2b_c1_concurrent_set_bypassed_and_populate_filters_no_uaf() {
    use super::{FilterPartial, JoinBuildPlan};
    use crate::kernel::simd::KeyRange;
    use std::sync::Barrier;

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Test both large Bloom (200k keys -> >256 KiB) and dense ExactBitset (60k span) racing
    // 4 parallel PopulateFilters writer threads against a concurrent set_bypassed() call
    // (simulating JoinBuild.stop() from an empty sibling join or query cancel).
    let rows_per_worker = 16_384usize;
    let total_rows = rows_per_worker * 4;
    let dense_vals: Vec<i64> = (0..total_rows).map(|i| (i % 60_000) as i64).collect();
    let sparse_vals: Vec<i64> = (0..total_rows)
        .map(|i| (i as i64).wrapping_mul(1_000_003))
        .collect();

    for (vals, known_range, build_rows) in [
        (
            &sparse_vals,
            Some(KeyRange { min: 0, max: 200_000_000_000, has_sentinel: false }),
            200_000usize,
        ),
        (
            &dense_vals,
            Some(KeyRange { min: 0, max: 59_999, has_sentinel: false }),
            total_rows,
        ),
    ] {
        for iter in 0..8 {
            let rf = shared(
                RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc),
                &alloc,
            )
            .unwrap();
            assert_eq!(
                rf.begin_join_build(build_rows, known_range),
                JoinBuildPlan::ScanRows
            );
            let barrier = Arc::new(Barrier::new(5));
            let field = Field { offset: 0, width: 8, ty: SqlType::LONG };
            thread::scope(|s| {
                for w in 0..4 {
                    let rf_w = Arc::clone(&rf);
                    let bar = Arc::clone(&barrier);
                    let chunk = &vals[w * rows_per_worker..(w + 1) * rows_per_worker];
                    let alloc_w = alloc.clone();
                    s.spawn(move || {
                        let mut partial = FilterPartial::new(rf_w.spec(), &alloc_w);
                        let run = RowRun {
                            start: chunk.as_ptr() as *const u8,
                            rows: chunk.len(),
                        };
                        bar.wait();
                        for _ in 0..4 {
                            unsafe {
                                rf_w.ingest_join_run_atomic(
                                    run,
                                    std::mem::size_of::<i64>(),
                                    &[field],
                                    &[None],
                                    &mut partial,
                                )
                            }
                            .unwrap();
                        }
                    });
                }
                let rf_stop = Arc::clone(&rf);
                let bar = Arc::clone(&barrier);
                s.spawn(move || {
                    bar.wait();
                    rf_stop.set_bypassed();
                    let st = rf_stop.stats();
                    assert_eq!(st.state, FilterState::Bypassed as i32);
                });
            });
            assert_eq!(rf.state(), FilterState::Bypassed);
            // finish_join_build must preserve Bypassed and never overwrite it with Ready.
            rf.finish_join_build();
            assert_eq!(rf.state(), FilterState::Bypassed);
            // Buffers are released cleanly on renew_in_place(MAX) once workers have stopped.
            let rss_before_renew = tas.rss_mem_used();
            if iter % 2 == 0 {
                rf.renew_in_place(&mut Excess::new(0));
                assert_eq!(rf.state(), FilterState::Unbuilt);
            }
            rf.renew_in_place(&mut Excess::new(usize::MAX));
            assert_eq!(rf.state(), FilterState::Unbuilt);
            assert!(
                tas.rss_mem_used() < rss_before_renew,
                "renew_in_place(MAX) must release filter buffers"
            );
            drop(rf);
        }

        // Also race single-threaded `ingest_join_run` against concurrent `set_bypassed` + `stats`.
        for _iter in 0..8 {
            let rf = shared(
                RuntimeFilter::new(single_spec(SqlType::LONG, false, &alloc), &alloc),
                &alloc,
            )
            .unwrap();
            assert_eq!(
                rf.begin_join_build(build_rows, known_range),
                JoinBuildPlan::ScanRows
            );
            let barrier = Arc::new(Barrier::new(2));
            let field = Field { offset: 0, width: 8, ty: SqlType::LONG };
            thread::scope(|s| {
                let rf_w = Arc::clone(&rf);
                let bar_w = Arc::clone(&barrier);
                s.spawn(move || {
                    let run = RowRun {
                        start: vals.as_ptr() as *const u8,
                        rows: rows_per_worker,
                    };
                    bar_w.wait();
                    for _ in 0..4 {
                        unsafe {
                            rf_w.ingest_join_run(run, std::mem::size_of::<i64>(), &[field], &[None])
                        }
                        .unwrap();
                    }
                });
                let rf_stop = Arc::clone(&rf);
                let bar_s = Arc::clone(&barrier);
                s.spawn(move || {
                    bar_s.wait();
                    rf_stop.set_bypassed();
                    let st = rf_stop.stats();
                    assert_eq!(st.state, FilterState::Bypassed as i32);
                });
            });
            assert_eq!(rf.state(), FilterState::Bypassed);
            let rss_before_renew = tas.rss_mem_used();
            rf.renew_in_place(&mut Excess::new(usize::MAX));
            assert!(tas.rss_mem_used() < rss_before_renew);
            drop(rf);
        }
    }

    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn m4_part2b_l2_join_probe_dict_cache_oom_falls_back_cleanly() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // Build a small INNER join on LONG.
    let b_keys = [10i64, 20, 30, 40];
    let key_cols = [KeyColumn {
        ty: SqlType::LONG,
        build: 0,
        probe: 0,
        is_null_equal: false,
    }];
    let spec = EitherSpec::new(
        SpecParts {
            kind: JoinKind::INNER,
            keys: &key_cols,
            stored: &[],
            output: &[],
            deferred: None,
            residual: None,
            extension: Extension::ByKeys,
            is_counting: false,
            extremes: None,
        },
        None,
        true,
        &alloc,
    )
    .unwrap();
    let build = EitherBuild::new(&spec, b_keys.len() as u64, 0, &alloc).unwrap();
    let mut drv = EitherBuildDriver::new(&spec, &alloc).unwrap();
    assert!(unsafe {
        drv.push(
            &build,
            &[fixed_desc(SqlType::LONG, &b_keys)],
            b_keys.len(),
            &[0],
        )
    }
    .unwrap());
    build.finish(&mut drv).unwrap();
    loop {
        let tasks = unsafe { build.next_round(&[0], 1) }.unwrap();
        if tasks == 0 {
            break;
        }
        for t in 0..tasks {
            build.merge(&mut drv, t).unwrap();
        }
    }

    // Prepare a 65,536-entry layout::DICT probe batch (512 KiB Address-mode cache) with 8 rows.
    let dict_vals: Vec<i64> = (0..65_536i64).collect();
    let codes = [10i32, 999, 20, -1, 30, 500, 40, 10];
    let dict_desc = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::LONG.code(),
        data: codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&codes) as u64,
        aux: dict_vals.as_ptr() as u64,
        aux_size: std::mem::size_of_val(dict_vals.as_slice()) as u64,
        symbols: 777,
        identity_start: 0,
        identity_step: 1,
        ..ColumnDesc::default()
    };

    let mut probe = EitherProbe::new(&spec, &alloc).unwrap();
    let mut out = RowBatch::new(&alloc);
    // Set memory limit tight enough that the 512 KiB optional DictJoinProbeCache OOMs, while
    // standard KeyReader probing for 8 rows easily fits!
    let used_before = tas.rss_mem_used();
    tas.set_mem_rss_limit(used_before + 128 * 1024);

    unsafe { probe.begin(&build, &[dict_desc], codes.len()) }.unwrap();
    let mut matched_rows = 0usize;
    loop {
        let prog = unsafe { probe.next(&build, None, usize::MAX, &mut out) }.unwrap();
        matched_rows += out.rows();
        if prog == Progress::NeedsInput {
            break;
        }
    }
    assert_eq!(matched_rows, 5, "fallback probe must produce all 5 matches");
    assert!(take_last_alloc_error().is_none());

    tas.set_mem_rss_limit(usize::MAX);
    drop(out);
    drop(probe);
    drop(drv);
    drop(build);
    drop(spec);
    drop(alloc);
    assert_eq!(tas.rss_mem_used(), 0);
}

// =============================================================================
// Test-only helper methods (moved out of production files)
// =============================================================================

const fn signed64_null_sentinel(ty: SqlType) -> Option<i64> {
    match ty.tag() {
        tag::BOOLEAN | tag::BYTE | tag::SHORT => None,
        tag::DECIMAL8 => Some(i8::MIN as i64),
        tag::DECIMAL16 => Some(i16::MIN as i64),
        tag::INT | tag::SYMBOL | tag::DECIMAL32 => Some(i32::MIN as i64),
        tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => Some(i64::MIN),
        tag::GEOBYTE | tag::GEOSHORT | tag::GEOINT | tag::GEOLONG => Some(-1),
        _ => None,
    }
}

impl WordBloom {
    pub fn try_new(n: usize, a: &QdbAllocator) -> Option<Self> {
        let mut b = Self::empty(a);
        b.prepare_with_budget(n, a, usize::MAX).then_some(b)
    }

    pub fn prepare(&mut self, n: usize, a: &QdbAllocator) -> bool {
        self.prepare_with_budget(n, a, usize::MAX)
    }

    pub fn words(&self) -> &[u64] {
        if self.active_words == 0 {
            &[]
        } else {
            // SAFETY: `prepare_with_budget` zeroed `active_words` words.
            unsafe { std::slice::from_raw_parts(self.words.ptr() as *const u64, self.active_words) }
        }
    }

    pub fn insert_hash(&mut self, h: u64) {
        self.insert_hashes(&[h]);
    }

    pub fn insert_hash_atomic(&self, h: u64) {
        self.insert_hashes_atomic(&[h]);
    }

    pub fn merge_from(&mut self, other: &Self) -> bool {
        if self.active_words == 0 || self.active_words != other.active_words {
            return false;
        }
        let dst = self.words.ptr() as *mut u64;
        for (at, &bits) in other.words().iter().enumerate() {
            // SAFETY: both filters hold `active_words` words.
            unsafe { *dst.add(at) |= bits };
        }
        true
    }
}

impl ExactBitset {
    pub fn prepare(&mut self, min: u64, span: u64) -> bool {
        self.prepare_with_budget(min, span, usize::MAX)
    }

    pub fn insert_raw(&mut self, value: u64) {
        self.insert_raw_batch(&[value]);
    }
}

macro_rules! impl_exact_probe_test {
    (signed, $pub_test:ident, $pub_simd:ident, $signed:ty) => {
        impl ExactBitset {
            pub fn $pub_test(
                &self,
                values: &[$signed],
                null_sentinel: Option<$signed>,
                pass_null: bool,
            ) -> u64 {
                struct T<'a>(&'a ExactBitset, &'a [$signed], Option<$signed>, bool);
                impl crate::kernel::simd::SimdTask for T<'_> {
                    type Output = u64;
                    fn run<S: crate::kernel::simd::Simd>(self, simd: S) -> u64 {
                        self.0.$pub_simd(simd, None, self.1, self.2, self.3)
                    }
                }
                crate::kernel::simd::dispatch(
                    Tier::detect(),
                    T(self, values, null_sentinel, pass_null),
                )
            }
        }
    };
    (unsigned, $pub_test:ident, $pub_simd:ident, $unsigned:ty) => {
        impl ExactBitset {
            pub fn $pub_test(&self, values: &[$unsigned], pass_null: bool) -> u64 {
                struct T<'a>(&'a ExactBitset, &'a [$unsigned], bool);
                impl crate::kernel::simd::SimdTask for T<'_> {
                    type Output = u64;
                    fn run<S: crate::kernel::simd::Simd>(self, simd: S) -> u64 {
                        self.0.$pub_simd(simd, None, self.1, self.2)
                    }
                }
                crate::kernel::simd::dispatch(Tier::detect(), T(self, values, pass_null))
            }
        }
    };
}

impl_exact_probe_test!(signed, probe_i64_word, probe_i64_word_simd, i64);
impl_exact_probe_test!(signed, probe_i32_word, probe_i32_word_simd, i32);
impl_exact_probe_test!(signed, probe_i16_word, probe_i16_word_simd, i16);
impl_exact_probe_test!(signed, probe_i8_word, probe_i8_word_simd, i8);
impl_exact_probe_test!(unsigned, probe_u32_word, probe_u32_word_simd, u32);
impl_exact_probe_test!(unsigned, probe_u16_word, probe_u16_word_simd, u16);

impl RuntimeFilter {
    /// # Safety
    /// Same as [`Self::populate_from_seen_symbols_with_budget`].
    pub unsafe fn populate_from_seen_symbols(
        &self,
        build_rows: usize,
        has_null: bool,
        build_symbols: Option<&Symbols>,
        seen: &[u64],
    ) -> KernelResult<()> {
        // SAFETY: forwarded to caller.
        unsafe {
            self.populate_from_seen_symbols_with_budget(
                build_rows,
                has_null,
                build_symbols,
                seen,
                usize::MAX,
            )
        }
    }

    pub fn begin_join_build(
        &self,
        build_rows: usize,
        known_range: Option<KeyRange>,
    ) -> JoinBuildPlan {
        self.begin_join_build_with_budget(build_rows, known_range, usize::MAX)
    }

    /// # Safety
    /// Same as [`Self::ingest_join_run_with_stored_word`].
    pub unsafe fn ingest_join_run(
        &self,
        run: RowRun,
        stride: usize,
        fields: &[Field],
        key_symbols: &[Option<Symbols>],
    ) -> KernelResult<()> {
        let mut buf = AcVec::new_in(self.allocator.clone());
        // SAFETY: forwarded to caller.
        unsafe {
            self.ingest_join_run_with_stored_word(run, stride, fields, key_symbols, None, &mut buf)
        }
    }

    /// # Safety
    /// Same as [`Self::ingest_join_run_atomic_with_stored_word`].
    pub unsafe fn ingest_join_run_atomic(
        &self,
        run: RowRun,
        stride: usize,
        fields: &[Field],
        key_symbols: &[Option<Symbols>],
        partial: &mut FilterPartial,
    ) -> KernelResult<()> {
        let mut buf = AcVec::new_in(self.allocator.clone());
        // SAFETY: forwarded to caller.
        unsafe {
            self.ingest_join_run_atomic_with_stored_word(
                run,
                stride,
                fields,
                key_symbols,
                None,
                partial,
                &mut buf,
            )
        }
    }

    pub(crate) unsafe fn ingest_join_run_atomic_with_buf(
        &self,
        run: RowRun,
        stride: usize,
        fields: &[Field],
        key_symbols: &[Option<Symbols>],
        partial: &mut FilterPartial,
        utf8_buf: &mut AcVec<u8>,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to caller.
        unsafe {
            self.ingest_join_run_atomic_with_stored_word(
                run,
                stride,
                fields,
                key_symbols,
                None,
                partial,
                utf8_buf,
            )
        }
    }

    pub fn build_from_i64_values(&self, values: &[i64]) -> KernelResult<()> {
        let g = self.lock();
        if self.state.load(std::sync::atomic::Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return Err(crate::kernel::error::KernelError::invalid(
                "cannot build an already published runtime filter",
            ));
        }
        let Some(_) = self.start_build_locked(&g, values.len()) else {
            return Ok(());
        };
        // SAFETY: `write_lock` held while `Unbuilt`.
        let d = unsafe { &mut *self.data.get() };
        let sentinel = signed64_null_sentinel(self.spec.primary_type());
        let mut range = KeyRange::EMPTY;
        for &v in values {
            if sentinel == Some(v) {
                range.has_sentinel = true;
            } else {
                (range.min, range.max) = (range.min.min(v), range.max.max(v));
            }
        }
        d.has_null = range.has_sentinel;
        if range.is_empty() {
            let st = if d.has_null && self.spec.primary_is_null_equal() {
                d.distinct_keys = 1;
                FilterState::Ready
            } else {
                FilterState::Empty
            };
            self.publish_state(st);
            return Ok(());
        }
        (d.has_non_null, d.minmax) = (true, MinMax::Signed64 { min: range.min, max: range.max });
        let dist = range.distance();
        let use_bs = ExactBitset::is_dense(dist, values.len())
            && d.exact_bitset.prepare(range.min as u64, dist);
        let use_bl = !use_bs
            && values.len() <= MAX_BLOOM_KEYS
            && d.bloom.prepare(values.len(), &self.allocator);
        let w = d.exact_values.value_width();
        for &v in values {
            if sentinel == Some(v) {
                continue;
            }
            if w > 0 && w <= 8 {
                d.exact_values.insert_fixed(&v.to_le_bytes()[..w]);
            }
            if use_bs {
                d.exact_bitset.insert_raw(v as u64);
            } else if use_bl {
                d.bloom.insert_hash(hash_word(v as u64));
            }
        }
        d.distinct_keys = compute_distinct_keys(d, self.tier);
        self.publish_state(if use_bs || use_bl {
            FilterState::Ready
        } else {
            FilterState::MinMaxOnly
        });
        Ok(())
    }

    fn begin_dict_probe(
        &self,
        probe_ty: SqlType,
        count: usize,
        out_bits: &mut [u64],
    ) -> KernelResult<Result<&FilterData, usize>> {
        if !self.spec.is_single_key() {
            return Err(crate::kernel::error::KernelError::invalid(
                "dictionary slice probe requires a single-key runtime filter",
            ));
        }
        if !are_key_types_compatible(self.spec.primary_type(), probe_ty) {
            return Err(crate::kernel::error::KernelError::invalid(format!(
                "incompatible dictionary probe type {probe_ty} for filter key type {}",
                self.spec.primary_type()
            )));
        }
        let words_needed = count.div_ceil(64);
        if out_bits.len() < words_needed {
            return Err(crate::kernel::error::KernelError::invalid(format!(
                "output bitmask ({} words) smaller than required ({words_needed})",
                out_bits.len()
            )));
        }
        match self.state() {
            FilterState::Unbuilt => Err(crate::kernel::error::KernelError::invalid(
                "probing an unbuilt runtime filter",
            )),
            FilterState::Empty => {
                out_bits[..words_needed].fill(0);
                Ok(Err(0))
            }
            FilterState::Bypassed => {
                out_bits[..count / 64].fill(u64::MAX);
                if !count.is_multiple_of(64) {
                    out_bits[count / 64] = crate::kernel::simd::first_rows(count % 64);
                }
                Ok(Err(count))
            }
            // SAFETY: `state` Acquire load observed publication.
            FilterState::Ready | FilterState::MinMaxOnly => {
                Ok(Ok(unsafe { self.published_data() }))
            }
        }
    }

    unsafe fn probe_raw_bits(
        &self,
        probe_ty: SqlType,
        ptr: *const u8,
        count: usize,
        out_bits: &mut [u64],
    ) -> KernelResult<usize> {
        let data = match self.begin_dict_probe(probe_ty, count, out_bits)? {
            Ok(d) => d,
            Err(n) => return Ok(n),
        };
        let (mut words, mut hashes, mut sink) = (
            Words::new(),
            [0u64; CHUNK],
            probe::BitSink { out_bits, passed: 0 },
        );
        let ctx = probe::ProbeCtx {
            data,
            pass_null: self.spec.primary_is_null_equal() && data.has_null,
            sink: &mut sink,
            words: &mut words,
            hashes: &mut hashes,
        };
        // SAFETY: forwarded to caller.
        unsafe {
            probe::probe_typed_raw_slice(
                self.tier,
                ctx,
                self.spec.primary_type(),
                probe_ty,
                ptr,
                count,
            )
        };
        Ok(sink.passed)
    }

    pub fn probe_i32_slice(
        &self,
        probe_ty: SqlType,
        values: &[i32],
        out_bits: &mut [u64],
    ) -> KernelResult<usize> {
        if !matches!(
            probe_ty.tag(),
            tag::BOOLEAN
                | tag::BYTE
                | tag::SHORT
                | tag::CHAR
                | tag::INT
                | tag::IPV4
                | tag::DECIMAL8
                | tag::DECIMAL16
                | tag::DECIMAL32
                | tag::GEOBYTE
                | tag::GEOSHORT
                | tag::GEOINT
        ) {
            return Err(crate::kernel::error::KernelError::invalid(format!(
                "probe_i32_slice does not accept type {probe_ty}"
            )));
        }
        let data = match self.begin_dict_probe(probe_ty, values.len(), out_bits)? {
            Ok(d) => d,
            Err(n) => return Ok(n),
        };
        let (mut words, mut hashes, mut sink) = (
            Words::new(),
            [0u64; CHUNK],
            probe::BitSink { out_bits, passed: 0 },
        );
        let ctx = probe::ProbeCtx {
            data,
            pass_null: self.spec.primary_is_null_equal() && data.has_null,
            sink: &mut sink,
            words: &mut words,
            hashes: &mut hashes,
        };
        match probe_ty.tag() {
            tag::BOOLEAN => {
                let (pf, pt) = (
                    probe::probe_single_i64_scalar(data, 0),
                    probe::probe_single_i64_scalar(data, 1),
                );
                for (w, ch) in values.chunks(crate::kernel::simd::WORD).enumerate() {
                    let m = ch.iter().enumerate().fold(0u64, |acc, (i, &v)| {
                        acc | ((if v != 0 { pt } else { pf } as u64) << i)
                    });
                    sink.out_bits[w] = m;
                    sink.passed += m.count_ones() as usize;
                }
            }
            tag::CHAR | tag::IPV4 => crate::kernel::simd::dispatch(
                self.tier,
                probe::SliceTaskU32(ctx, unsafe {
                    std::slice::from_raw_parts(values.as_ptr() as *const u32, values.len())
                }),
            ),
            t => {
                let (null_s, pn) = match t {
                    tag::BYTE | tag::SHORT => (None, false),
                    tag::DECIMAL8 => (Some(i8::MIN as i32), ctx.pass_null),
                    tag::DECIMAL16 => (Some(i16::MIN as i32), ctx.pass_null),
                    tag::INT | tag::DECIMAL32 => (Some(nulls::INT), ctx.pass_null),
                    _ => (Some(-1), ctx.pass_null),
                };
                crate::kernel::simd::dispatch(
                    self.tier,
                    probe::SliceTaskI32(probe::ProbeCtx { pass_null: pn, ..ctx }, values, null_s),
                );
            }
        }
        Ok(sink.passed)
    }

    pub fn probe_i64_slice(
        &self,
        probe_ty: SqlType,
        values: &[i64],
        out_bits: &mut [u64],
    ) -> KernelResult<usize> {
        if !matches!(
            probe_ty.tag(),
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 | tag::GEOLONG
        ) {
            return Err(crate::kernel::error::KernelError::invalid(format!(
                "probe_i64_slice does not accept type {probe_ty}"
            )));
        }
        unsafe {
            self.probe_raw_bits(
                probe_ty,
                values.as_ptr() as *const u8,
                values.len(),
                out_bits,
            )
        }
    }

    pub fn probe_f32_slice(&self, values: &[f32], out_bits: &mut [u64]) -> KernelResult<usize> {
        unsafe {
            self.probe_raw_bits(
                SqlType::FLOAT,
                values.as_ptr() as *const u8,
                values.len(),
                out_bits,
            )
        }
    }

    pub fn probe_f64_slice(&self, values: &[f64], out_bits: &mut [u64]) -> KernelResult<usize> {
        unsafe {
            self.probe_raw_bits(
                SqlType::DOUBLE,
                values.as_ptr() as *const u8,
                values.len(),
                out_bits,
            )
        }
    }

    pub fn probe_utf8_slices(
        &self,
        values: &[Option<&[u8]>],
        out_bits: &mut [u64],
    ) -> KernelResult<usize> {
        let data = match self.begin_dict_probe(SqlType::VARCHAR, values.len(), out_bits)? {
            Ok(d) => d,
            Err(n) => return Ok(n),
        };
        let (pass_null, bloom, mut passed) = (
            self.spec.primary_is_null_equal() && data.has_null,
            data.bloom.is_active().then_some(&data.bloom),
            0,
        );
        for (w, ch) in values.chunks(crate::kernel::simd::WORD).enumerate() {
            let m = ch.iter().enumerate().fold(0u64, |acc, (i, item)| {
                let hit = match item {
                    None => pass_null,
                    Some(b) if data.has_non_null => {
                        symbol::match_utf8_bytes(b, &data.minmax, &data.exact_values, bloom)
                    }
                    Some(_) => false,
                };
                acc | ((hit as u64) << i)
            });
            out_bits[w] = m;
            passed += m.count_ones() as usize;
        }
        Ok(passed)
    }

    pub fn probe_fixed_bytes_slice(
        &self,
        probe_ty: SqlType,
        elem_width: usize,
        bytes: &[u8],
        out_bits: &mut [u64],
    ) -> KernelResult<usize> {
        if !matches!(
            probe_ty.tag(),
            tag::DECIMAL128
                | tag::UUID
                | tag::LONG128
                | tag::INTERVAL
                | tag::DECIMAL256
                | tag::LONG256
        ) || elem_width == 0
            || !bytes.len().is_multiple_of(elem_width)
            || probe_ty.fixed_width() != Some(elem_width)
        {
            return Err(crate::kernel::error::KernelError::invalid(format!(
                "invalid fixed-width slice for type {probe_ty} width {elem_width}"
            )));
        }
        unsafe { self.probe_raw_bits(probe_ty, bytes.as_ptr(), bytes.len() / elem_width, out_bits) }
    }
}

#[test]
fn parquet_minmax_preserved_on_cost_bypass_and_pruning_only() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. Cost-bypassed DOUBLE RF with BUILD_HINT_HAS_PRUNING (known_range == None):
    //    must preserve MinMaxOnly with zero Bloom/bitset allocation!
    let rf_dbl = RuntimeFilter::new(single_spec(SqlType::DOUBLE, true, &alloc), &alloc);
    rf_dbl.set_build_hints(10, BUILD_HINT_HAS_PRUNING);
    assert_eq!(rf_dbl.begin_join_build(100, None), JoinBuildPlan::ScanRows);
    let vals: Vec<f64> = (0..100).map(|i| 10.0 + i as f64).collect();
    let run = RowRun {
        start: vals.as_ptr() as *const u8,
        rows: vals.len(),
    };
    unsafe {
        rf_dbl
            .ingest_join_run(
                run,
                std::mem::size_of::<f64>(),
                &[Field { offset: 0, width: 8, ty: SqlType::DOUBLE }],
                &[None],
            )
            .unwrap();
    }
    rf_dbl.finish_join_build();
    assert_eq!(rf_dbl.state(), FilterState::MinMaxOnly);
    let st = rf_dbl.stats();
    assert_eq!(st.bloom_bytes, 0);
    assert_eq!(st.bitset_bytes, 0);
    assert_eq!(st.has_minmax, 1);
    assert_eq!(
        rf_dbl.minmax().unwrap().1,
        &MinMax::Float64 {
            min: 10.0,
            max: 109.0,
            has_finite: true,
            has_neg_inf: false,
            has_pos_inf: false,
        }
    );

    // 2. Cost-bypassed SYMBOL RF with BUILD_HINT_HAS_PRUNING:
    //    must preserve UTF-8 prefix MinMax with zero Bloom allocation!
    let rf_sym = RuntimeFilter::new(single_spec(SqlType::SYMBOL, true, &alloc), &alloc);
    rf_sym.set_build_hints(10, BUILD_HINT_HAS_PRUNING);
    let texts: Vec<Vec<u8>> = (0..80)
        .map(|i| {
            format!("sym_{i:03}")
                .encode_utf16()
                .flat_map(|u| u.to_le_bytes())
                .collect()
        })
        .collect();
    let dict = Dictionary::new(texts, 1);
    let sym = unsafe { Symbols::at(&*dict.desc as *const _ as u64) }
        .unwrap()
        .unwrap();
    let seen = [u64::MAX, (1u64 << 16) - 1];
    unsafe {
        rf_sym
            .populate_from_seen_symbols(100, false, Some(&sym), &seen)
            .unwrap();
    }
    assert_eq!(rf_sym.state(), FilterState::MinMaxOnly);
    assert_eq!(rf_sym.stats().bloom_bytes, 0);
    let mm = rf_sym.minmax().unwrap().1;
    assert!(mm.contains_utf8(b"sym_000"));
    assert!(mm.contains_utf8(b"sym_079"));
    assert!(!mm.contains_utf8(b"aaa_000"));
    assert!(!mm.contains_utf8(b"zzz_999"));

    // 2b. MEDIUM-4: Cost-bypassed SYMBOL RF with ONLY `BUILD_HINT_MINMAX_ONLY` (without
    //     `BUILD_HINT_HAS_PRUNING`) must still build `MinMaxOnly` with 0 Bloom bytes.
    let rf_sym_mm = RuntimeFilter::new(single_spec(SqlType::SYMBOL, true, &alloc), &alloc);
    rf_sym_mm.set_build_hints(10, BUILD_HINT_MINMAX_ONLY);
    unsafe {
        rf_sym_mm
            .populate_from_seen_symbols(100, false, Some(&sym), &seen)
            .unwrap();
    }
    assert_eq!(rf_sym_mm.state(), FilterState::MinMaxOnly);
    assert_eq!(rf_sym_mm.stats().bloom_bytes, 0);
    assert!(rf_sym_mm.minmax().unwrap().1.contains_utf8(b"sym_042"));

    // 3. Pruning-only RF (`BUILD_HINT_MINMAX_ONLY`) with known_range skips scan & allocates 0 bytes!
    let rf_po = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_po.set_build_hints(1_000_000, BUILD_HINT_HAS_PRUNING | BUILD_HINT_MINMAX_ONLY);
    let range = KeyRange { min: 100, max: 200, has_sentinel: false };
    assert_eq!(rf_po.begin_join_build(50, Some(range)), JoinBuildPlan::Done);
    assert_eq!(rf_po.state(), FilterState::MinMaxOnly);
    assert_eq!(rf_po.stats().bloom_bytes, 0);
    assert_eq!(rf_po.stats().bitset_bytes, 0);
    assert_eq!(
        rf_po.minmax().unwrap().1,
        &MinMax::Signed64 { min: 100, max: 200 }
    );

    // 4. Pruning-only RF without known_range (composite-join member on Parquet) scans rows for
    //    MinMax + ExactValues (<= 64) with zero Bloom/bitset allocation!
    let rf_po2 = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    rf_po2.set_build_hints(1_000_000, BUILD_HINT_HAS_PRUNING | BUILD_HINT_MINMAX_ONLY);
    assert_eq!(rf_po2.begin_join_build(3, None), JoinBuildPlan::ScanRows);
    let small = [500i64, 510, 520];
    let run2 = RowRun {
        start: small.as_ptr() as *const u8,
        rows: small.len(),
    };
    unsafe {
        rf_po2
            .ingest_join_run(
                run2,
                std::mem::size_of::<i64>(),
                &[Field { offset: 0, width: 8, ty: SqlType::LONG }],
                &[None],
            )
            .unwrap();
    }
    rf_po2.finish_join_build();
    assert_eq!(rf_po2.state(), FilterState::Ready);
    assert_eq!(rf_po2.stats().bloom_bytes, 0);
    assert_eq!(rf_po2.stats().bitset_bytes, 0);
    assert_eq!(rf_po2.exact_values().unwrap().count(), 3);
    assert_eq!(
        rf_po2.minmax().unwrap().1,
        &MinMax::Signed64 { min: 500, max: 520 }
    );

    drop((rf_dbl, rf_sym, rf_sym_mm, rf_po, rf_po2, dict, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn minmax_only_fallback_populates_distinct_keys() {
    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    let rf = RuntimeFilter::new(single_spec(SqlType::LONG, true, &alloc), &alloc);
    // Zero byte budget forces ExactBitset and WordBloom preparation to fail, falling back to MinMaxOnly.
    let range = KeyRange { min: 10, max: 1_000_000, has_sentinel: false };
    assert_eq!(
        rf.begin_join_build_with_budget(1_234, Some(range), 0),
        JoinBuildPlan::Done
    );
    assert_eq!(rf.state(), FilterState::MinMaxOnly);
    assert_eq!(rf.stats().distinct_keys, 1_234);
    assert_eq!(rf.stats().bloom_bytes, 0);
    assert_eq!(rf.stats().bitset_bytes, 0);
    drop((rf, alloc));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn same_dict_bitset_supports_pass_null_simd_and_in_range_nulls() {
    let tas = TestAllocatorState::new();
    {
        let alloc = tas.allocator();
        // 1. Same-dictionary self-join with NULLs (`is_null_equal = true`, `has_null = true`):
        //    must stay on `same_dict_bitset` SIMD path (no Tier-1/2 fallback) and pass NULL codes
        //    (`i32::MIN`, `-1`, out-of-range) alongside seen symbol codes.
        let n_syms = 256usize;
        let texts: Vec<Vec<u8>> = (0..n_syms).map(|i| utf16(&format!("sym_{i:04}"))).collect();
        let dict = Dictionary::new(texts, 8801);
        let syms = Symbols::new(*dict.desc).unwrap();
        let mut seen = vec![0u64; n_syms.div_ceil(64)];
        for i in (0..n_syms).step_by(7) {
            seen[i / 64] |= 1u64 << (i % 64);
        }
        let rf = RuntimeFilter::new(single_spec(SqlType::SYMBOL, true, &alloc), &alloc);
        // SAFETY: `syms` lives through populate.
        unsafe {
            rf.populate_from_seen_symbols_with_budget(
                n_syms.div_ceil(7) + 1,
                true,
                Some(&syms),
                &seen,
                usize::MAX,
            )
            .unwrap();
        }
        assert_eq!(rf.state(), FilterState::Ready);
        // SAFETY: filter is published and immutable.
        let data = unsafe { rf.published_data() };
        assert!(
            data.symbol_cache.same_dict_bitset(&syms, true).is_some(),
            "same-dictionary SYMBOL filter with pass_null=true must use same_dict_bitset"
        );

        let mut probe_keys = Vec::with_capacity(n_syms + 16);
        for i in 0..n_syms as i32 {
            probe_keys.push(i);
        }
        probe_keys.extend_from_slice(&[nulls::INT, -1, -42, n_syms as i32, n_syms as i32 + 10]);
        let mut scratch = ProbeScratch::new(&alloc);
        let mut out = vec![0u32; probe_keys.len()];
        let desc = ColumnDesc {
            symbols: dict.address(),
            ..fixed_desc(SqlType::SYMBOL, &probe_keys)
        };
        // SAFETY: `desc` and `dict` stay live through `probe_batch`.
        let n = unsafe {
            rf.probe_batch(
                &[desc],
                &[0],
                probe_keys.len(),
                None,
                &mut out,
                &mut scratch,
            )
            .unwrap()
        };
        let expected: Vec<u32> = probe_keys
            .iter()
            .enumerate()
            .filter_map(|(idx, &k)| {
                let pass = if k < 0 || (k as usize) >= n_syms {
                    true
                } else {
                    (k as usize).is_multiple_of(7)
                };
                pass.then_some(idx as u32)
            })
            .collect();
        assert_eq!(&out[..n], expected.as_slice());

        // 2. Verify same-dict with in-range `len < 0` (`View::NULL`) slot also stays on
        //    `same_dict_bitset` and marks the in-range NULL slot as passing.
        let mut values = Vec::new();
        let hi_utf16 = utf16("hi");
        let off0 = values.len() as i64;
        values.extend_from_slice(&((hi_utf16.len() / 2) as i32).to_le_bytes());
        values.extend_from_slice(&hi_utf16);
        let off1 = values.len() as i64;
        values.extend_from_slice(&(-1i32).to_le_bytes());
        let offsets = [off0, off1];
        let raw_desc = SymbolsDesc {
            offsets: offsets.as_ptr() as u64,
            values: values.as_ptr() as u64,
            values_size: values.len() as u64,
            id: 8802,
            generation: 0,
            count: 2,
            flags: FLAG_UNIQUE,
            ..SymbolsDesc::default()
        };
        let syms_null = Symbols::new(raw_desc).unwrap();
        let rf_null = RuntimeFilter::new(single_spec(SqlType::SYMBOL, true, &alloc), &alloc);
        // SAFETY: `syms_null` lives through populate.
        unsafe {
            rf_null
                .populate_from_seen_symbols_with_budget(
                    2,
                    true,
                    Some(&syms_null),
                    &[1u64],
                    usize::MAX,
                )
                .unwrap();
        }
        // SAFETY: filter is published and immutable.
        let null_data = unsafe { rf_null.published_data() };
        assert!(null_data
            .symbol_cache
            .same_dict_bitset(&syms_null, true)
            .is_some());
        let pkeys = [0i32, 1, nulls::INT, -1, 2];
        let mut pout = vec![0u32; pkeys.len()];
        let pdesc = ColumnDesc {
            symbols: &raw const raw_desc as u64,
            ..fixed_desc(SqlType::SYMBOL, &pkeys)
        };
        // SAFETY: `pdesc` and `raw_desc` live through `probe_batch`.
        let pn = unsafe {
            rf_null
                .probe_batch(&[pdesc], &[0], pkeys.len(), None, &mut pout, &mut scratch)
                .unwrap()
        };
        assert_eq!(&pout[..pn], &[0, 1, 2, 3, 4]);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn word_bloom_probe_word_simd_matches_probe_hash_all_tiers_and_lengths() {
    use crate::kernel::simd::{dispatch, Simd, SimdTask};

    struct ProbeTask<'a> {
        bloom: &'a WordBloom,
        hashes: &'a [u64],
        len: usize,
    }
    impl SimdTask for ProbeTask<'_> {
        type Output = u64;
        #[inline(always)]
        fn run<S: Simd>(self, simd: S) -> u64 {
            self.bloom.probe_word_simd(simd, self.hashes, self.len)
        }
    }

    let tas = TestAllocatorState::new();
    {
        let alloc = tas.allocator();
        let mut rng = StdRng::seed_from_u64(0xB100_0051);
        // Test both small (no prefetch) and large (> PREFETCH_THRESHOLD_BYTES, with prefetch).
        for n_keys in [64usize, 260_000usize] {
            let mut bloom = WordBloom::empty(&alloc);
            assert!(bloom.prepare_with_budget(n_keys, &alloc, usize::MAX));
            let mut inserted = Vec::with_capacity(n_keys.min(4_096));
            for i in 0..n_keys.min(4_096) {
                inserted.push(hash_word((i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)));
            }
            bloom.insert_hashes(&inserted);
            let mut probe = Vec::with_capacity(128);
            for i in 0..128usize {
                if i.is_multiple_of(3) {
                    probe.push(inserted[i % inserted.len()]);
                } else {
                    probe.push(rng.random::<u64>());
                }
            }
            for &isa in Isa::ALL {
                let Ok(tier) = Tier::new(isa) else { continue };
                for len in [0usize, 1, 3, 7, 8, 9, 15, 16, 17, 31, 32, 47, 63, 64] {
                    for start in [0usize, 7, 64] {
                        let slice = &probe[start..];
                        let got = dispatch(tier, ProbeTask { bloom: &bloom, hashes: slice, len });
                        let expected_len = len.min(64).min(slice.len());
                        let mut expected = 0u64;
                        for (j, &h) in slice[..expected_len].iter().enumerate() {
                            if bloom.probe_hash(h) {
                                expected |= 1u64 << j;
                            }
                        }
                        assert_eq!(
                            got, expected,
                            "isa={:?} n_keys={n_keys} len={len} start={start}",
                            isa
                        );
                    }
                }
            }
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}
