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

//! The join by a SYMBOL whose sides have a dictionary each, see [`by_symbol`](super::super::by_symbol).

use super::hash::{HashCase, Way};
use super::table::join_of;
use super::*;
use crate::kernel::expr::symbols::{Symbols, NO_GENERATION};
use crate::kernel::join::{Build, ProbeDriver};
use rand::SeedableRng;
use std::sync::atomic::Ordering;
use std::sync::Arc;

const NULL: usize = 0;

fn text(n: usize) -> Cell {
    (n > 0).then(|| utf16(&format!("symbol {n}")))
}

/// Rows of the texts `keys`, 0 for NULL, each with its place.
fn rows(keys: &[usize]) -> Vec<Row> {
    let rows = (0..).zip(keys);
    rows.map(|(at, &key)| vec![text(key), long(at)]).collect()
}

/// An INNER join whose dictionaries have the texts 1 to 9, in another order on either side. The
/// build side has two rows of the text 3, and one of 1, 5 and NULL.
fn case(probe: &[usize]) -> HashCase {
    let mut case = join_of(
        JoinKind::INNER,
        SqlType::SYMBOL,
        rows(probe),
        rows(&[3, 1, NULL, 5, 3]),
    );
    let texts = |keys: [usize; 9]| keys.into_iter().filter_map(text).collect();
    case.probe.dictionaries[0] = Some(Dictionary::new(texts([1, 2, 3, 4, 5, 6, 7, 8, 9]), 1));
    case.build.dictionaries[0] = Some(Dictionary::new(texts([9, 8, 7, 6, 5, 4, 3, 2, 1]), 2));
    case
}

/// The rows that `probe` returns for all rows of the probing side, in ascending order.
fn probe(case: &HashCase, build: &Build, probe: &mut ProbeDriver) -> Vec<Row> {
    let mut rng = StdRng::seed_from_u64(1);
    let batch = case.probe.batch(&case.probe.rows, &mut rng);
    let mut output = RowBatch::new(build.table().unwrap().units.allocator());
    let mut found = vec![];
    // SAFETY: the batch and the dictionaries are there.
    unsafe {
        probe
            .begin(build, &batch.descs, case.probe.rows.len())
            .unwrap();
        loop {
            let progress = probe.next(build, None, usize::MAX, &mut output).unwrap();
            found.extend(read(output.columns(), output.rows()));
            if progress == Progress::NeedsInput {
                found.sort();
                return found;
            }
        }
    }
}

/// The symbols of the probing dictionary that some row looked up, or `None` when the join has no
/// entry for each of them.
fn known(case: &HashCase, build: &Build) -> Option<Vec<usize>> {
    let address = case.probe.symbols()[0];
    // SAFETY: the dictionary is there.
    let symbols = unsafe { Symbols::at(address) }.unwrap().unwrap();
    let table = build.table().unwrap();
    let rows = table.by_symbol.of(&symbols).unwrap()?;
    let entries = rows.entries().iter().enumerate();
    let known = entries.filter(|(_, entry)| entry.load(Ordering::Relaxed) != 0);
    Some(known.map(|(at, _)| at).collect())
}

fn found(rows: &[(usize, i64, i64)]) -> Vec<Row> {
    let row = |&(key, probe, build): &(usize, i64, i64)| {
        vec![text(key), long(probe), text(key), long(build)]
    };
    let mut rows: Vec<_> = rows.iter().map(row).collect();
    rows.sort();
    rows
}

/// Each symbol is looked up when a row brings it for the first time, whichever driver has the row,
/// and those that no row has never are.
#[test]
fn a_symbol_is_looked_up_with_its_first_row() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let first = case(&[4, 3, 3, 4]);
    let second = case(&[NULL, 1, 3]);
    let tas = TestAllocatorState::new();
    let spec = first.spec(&tas.allocator()).unwrap();
    let run = |_, build: &Build| {
        let new_probe = || ProbeDriver::new(Arc::clone(&spec), &tas.allocator()).unwrap();
        let mut drivers = [new_probe(), new_probe()];
        assert!(known(&first, build).unwrap().is_empty());
        let rows = probe(&first, build, &mut drivers[0]);
        assert_eq!(rows, found(&[(3, 1, 0), (3, 1, 4), (3, 2, 0), (3, 2, 4)]));
        assert_eq!(known(&first, build).unwrap(), [3, 4]);
        // the dictionaries of both cases have the same identity
        let rows = probe(&second, build, &mut drivers[1]);
        assert_eq!(
            rows,
            found(&[(NULL, 0, 2), (1, 1, 1), (3, 2, 0), (3, 2, 4)])
        );
        assert_eq!(known(&first, build).unwrap(), [NULL, 1, 3, 4]);
    };
    first.try_build(Way::SERIAL, &mut rng, &tas, run).unwrap();
}

/// A dictionary may get texts between two batches: what the rows looked up stays, and the new
/// symbols have entries too.
#[test]
fn a_dictionary_may_grow_between_batches() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let mut case = case(&[3, 2]);
    let count = |case: &mut HashCase, count| {
        case.probe.dictionaries[0].as_mut().unwrap().desc.count = count;
    };
    count(&mut case, 4);
    let tas = TestAllocatorState::new();
    let spec = case.spec(&tas.allocator()).unwrap();
    let mut grown = self::case(&[5, 9, 3]);
    let run = |_, build: &Build| {
        let mut driver = ProbeDriver::new(Arc::clone(&spec), &tas.allocator()).unwrap();
        let rows = probe(&case, build, &mut driver);
        assert_eq!(rows, found(&[(3, 0, 0), (3, 0, 4)]));
        assert_eq!(known(&case, build).unwrap(), [2, 3]);
        assert_eq!(known(&grown, build).unwrap(), [2, 3]);
        let rows = probe(&grown, build, &mut driver);
        assert_eq!(rows, found(&[(3, 2, 0), (3, 2, 4), (5, 0, 3)]));
        assert_eq!(known(&grown, build).unwrap(), [2, 3, 5, 9]);
        // the texts of the next batch may be others, so nothing stays
        grown.probe.dictionaries[0]
            .as_mut()
            .unwrap()
            .desc
            .generation = NO_GENERATION;
        assert_eq!(known(&grown, build), None);
        let rows = probe(&grown, build, &mut driver);
        assert_eq!(rows, found(&[(3, 2, 0), (3, 2, 4), (5, 0, 3)]));
    };
    case.try_build(Way::SERIAL, &mut rng, &tas, run).unwrap();
}

/// A query with little memory translates the symbols of a large dictionary, by a table smaller
/// than the dictionary.
#[test]
fn little_memory_has_no_entry_for_each_symbol() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let keys = |rng: &mut StdRng, count| -> Vec<usize> {
        (0..count).map(|_| rng.random_range(0..3_000)).collect()
    };
    let (probing, building) = (keys(&mut rng, 5_000), keys(&mut rng, 1_000));
    let case = join_of(
        super::table::OUTER,
        SqlType::SYMBOL,
        rows(&probing),
        rows(&building),
    );
    for (limit, has_entries) in [(1 << 20, false), (1 << 22, true)] {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        case.try_build(Way::SERIAL, &mut rng, &tas, |_, build| {
            assert_eq!(known(&case, build).is_some(), has_entries);
        })
        .unwrap();
        case.check_in(&tas, Way::SERIAL, &mut rng);
    }
}

/// When remaining memory headroom cannot fit a per-symbol table (or `count` sits between `most`
/// and `most.next_power_of_two()`), `BySymbol::of` falls back to `Ok(None)` instead of failing OOM.
#[test]
fn oom_in_by_symbol_falls_back_instead_of_failing() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let keys = |rng: &mut StdRng, count| -> Vec<usize> {
        (0..count).map(|_| rng.random_range(0..3_000)).collect()
    };
    let (probing, building) = (keys(&mut rng, 4_000), keys(&mut rng, 500));
    let case = join_of(
        JoinKind::INNER,
        SqlType::SYMBOL,
        rows(&probing),
        rows(&building),
    );
    // 1_050_000 / 64 / 8 = 2_050 < 3_000 < 4_096 (next power of two)
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(1_050_000);
    case.try_build(Way::SERIAL, &mut rng, &tas, |_, build| {
        assert_eq!(known(&case, build), None);
    })
    .unwrap();
    // High tracker limit so has_place_for_each passes, then low RSS limit forces Block::zeroed OOM
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(1 << 24);
    case.try_build(Way::SERIAL, &mut rng, &tas, |_, build| {
        let used = tas.rss_mem_used();
        tas.set_mem_rss_limit(used + 1024);
        assert_eq!(known(&case, build), None);
        tas.set_mem_rss_limit(0);
    })
    .unwrap();
}

/// A build with more than `MAPPED_SYMBOLS_MIN` distinct symbols and a backing `SymbolMapDesc` uses
/// the pre-built map directly without building an upfront `SymbolIndex`, matching every row, NULL,
/// and missing key identically.
#[test]
fn a_join_with_mapped_symbols_skips_index_and_matches_correctly() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let distinct = 4_500usize;
    let build_keys: Vec<usize> = (1..=distinct).chain([NULL, 42]).collect();
    let probe_keys: Vec<usize> = vec![
        1,
        42,
        distinct,
        NULL,
        distinct + 1,
        distinct + 2,
        42,
        1_234,
        2_345,
        NULL,
    ];
    let mut case = join_of(
        JoinKind::Pairs { keeps_probe: true, keeps_build: false },
        SqlType::SYMBOL,
        rows(&probe_keys),
        rows(&build_keys),
    );
    let probe_texts: Vec<Vec<u8>> = (1..=distinct + 2).filter_map(text).collect();
    let build_texts: Vec<Vec<u8>> = (1..=distinct).rev().filter_map(text).collect();
    case.probe.dictionaries[0] = Some(Dictionary::new(probe_texts, 1));
    let build_dict = Dictionary::new(build_texts, 2);
    let map_desc = build_dict.map();
    case.build.dictionaries[0] = Some(build_dict);

    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let spec = Arc::try_new_in(case.spec(&allocator).unwrap(), allocator.clone()).unwrap();
    let build = Build::new(Arc::clone(&spec), build_keys.len() as u64, 0, &allocator).unwrap();
    let mut driver = crate::kernel::join::BuildDriver::new(Arc::clone(&spec), &allocator).unwrap();
    let build_batch = case.build.batch(&case.build.rows, &mut rng);
    let lasting = vec![0u8; build_batch.descs.len()];
    // SAFETY: batch lives for the push.
    assert!(unsafe {
        driver.push(
            build.partitioning(),
            &build_batch.descs,
            build_keys.len(),
            &lasting,
        )
    }
    .unwrap());
    build.finish(&mut driver).unwrap();
    let symbols = case.build.symbols();
    loop {
        // SAFETY: dictionaries and map_desc outlive the build.
        let tasks = unsafe { build.next_round_with_maps(&symbols, &[map_desc], 1) }.unwrap();
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            build.merge(&mut driver, task).unwrap();
        }
    }
    // Verify the build chose the mapped SymbolMap rather than building a SymbolIndex.
    let key_symbols = build.table().unwrap().key_symbols[0].as_ref().unwrap();
    assert!(key_symbols.index().is_none());

    let mut probe_driver = ProbeDriver::new(Arc::clone(&spec), &allocator).unwrap();
    let actual = probe(&case, &build, &mut probe_driver);
    let expected: Vec<Row> = vec![
        vec![text(1), long(0), text(1), long(0)],
        vec![text(42), long(1), text(42), long(41)],
        vec![text(42), long(1), text(42), long(distinct as i64 + 1)],
        vec![
            text(distinct),
            long(2),
            text(distinct),
            long(distinct as i64 - 1),
        ],
        vec![None, long(3), None, long(distinct as i64)],
        vec![text(distinct + 1), long(4), None, null_of(SqlType::LONG)],
        vec![text(distinct + 2), long(5), None, null_of(SqlType::LONG)],
        vec![text(42), long(6), text(42), long(41)],
        vec![text(42), long(6), text(42), long(distinct as i64 + 1)],
        vec![text(1_234), long(7), text(1_234), long(1_233)],
        vec![text(2_345), long(8), text(2_345), long(2_344)],
        vec![None, long(9), None, long(distinct as i64)],
    ];
    let mut actual_sorted = actual;
    let mut expected_sorted = expected;
    actual_sorted.sort();
    expected_sorted.sort();
    assert_eq!(actual_sorted, expected_sorted);
    drop(probe_driver);
    drop(driver);
    drop(build);
    drop(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Exercises `BuildSymbols::Mapped` across:
/// - `RIGHT`, `FULL`, `Semi`, and `Anti` join kinds (including `BuildReader` unmatched rows);
/// - multi-key joins (`SYMBOL` + `LONG` and `SYMBOL` + `SYMBOL`);
/// - parallel `drivers > 1`;
/// - `Renew` reuse (`is_renewed: true`);
/// - `BySymbol` OOM fallback while mapped;
/// - UTF-16 empty `""`, 4-byte surrogates, unmatched symbols, and NULL.
#[test]
fn mapped_symbols_across_kinds_multi_key_parallel_renew_oom_and_utf16_edges() {
    use crate::kernel::join::{BuildDriver, BuildReader, KeyColumn, SpecParts};
    use crate::kernel::lists::{Excess, Renew};
    use std::collections::HashSet;

    let distinct = 4_500usize;
    let special = |i: usize| -> Vec<u8> {
        match i {
            0 => utf16(""),
            1 => utf16("\u{1F680}"),
            2 => utf16("\u{10400}mix"),
            _ => utf16(&format!("sym_{i}")),
        }
    };

    // 1. RIGHT, FULL, Semi, Anti with drivers=2, UTF-16 edges, renew, and BySymbol OOM fallback
    for kind in [
        JoinKind::Pairs { keeps_probe: false, keeps_build: true },
        JoinKind::Pairs { keeps_probe: true, keeps_build: true },
        JoinKind::Semi,
        JoinKind::Anti,
    ] {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(1 << 28);
        let allocator = tas.allocator();
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());

        let build_texts: Vec<Vec<u8>> = (0..distinct).map(special).collect();
        let mut probe_texts: Vec<Vec<u8>> = (0..distinct).rev().map(special).collect();
        probe_texts.push(utf16("unmatched_only"));
        probe_texts.push(utf16("\u{1F600}_unmatched"));

        let build_rows: Vec<Row> = (0..distinct)
            .map(|i| vec![Some(build_texts[i].clone()), long(i as i64)])
            .chain([vec![None, long(distinct as i64)]])
            .collect();
        let probe_indices = [0usize, 1, 2, 100, 2_000, distinct - 1];
        let mut probe_rows: Vec<Row> = probe_indices
            .iter()
            .enumerate()
            .map(|(p, &idx)| vec![Some(build_texts[idx].clone()), long(p as i64)])
            .collect();
        probe_rows.push(vec![Some(utf16("unmatched_only")), long(100)]);
        probe_rows.push(vec![Some(utf16("\u{1F600}_unmatched")), long(101)]);
        probe_rows.push(vec![None, long(102)]);

        let mut build_rel = Relation::new(
            vec![SqlType::SYMBOL, SqlType::LONG],
            build_rows,
            1,
            &mut rng,
        );
        let build_dict = Dictionary::new(build_texts, 1);
        let map_desc = build_dict.map();
        build_rel.dictionaries[0] = Some(build_dict);

        let mut probe_rel = Relation::new(
            vec![SqlType::SYMBOL, SqlType::LONG],
            probe_rows,
            2,
            &mut rng,
        );
        probe_rel.dictionaries[0] = Some(Dictionary::new(probe_texts, 2));

        let output = if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
            vec![]
        } else {
            vec![0, 1]
        };
        let case = HashCase {
            kind,
            keys: vec![KeyColumn {
                ty: SqlType::SYMBOL,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }],
            probe: probe_rel,
            build: build_rel,
            stored: vec![0, 1],
            output,
            deferred: None,
            numbers_near_keys: false,
            residual: None,
            extension: crate::kernel::join::Extension::ByKeys,
            is_marked: false,
            is_counting: false,
            has_extremes: false,
        };
        let spec = case.spec(&allocator).unwrap();
        let mut build =
            Build::new(Arc::clone(&spec), (distinct + 1) as u64, 0, &allocator).unwrap();
        let mut drivers = [
            BuildDriver::new(Arc::clone(&spec), &allocator).unwrap(),
            BuildDriver::new(Arc::clone(&spec), &allocator).unwrap(),
        ];
        let mut probe_driver = ProbeDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let mut reader = kind
            .marks_build()
            .then(|| BuildReader::new(Arc::clone(&spec), &allocator).unwrap());

        // Run twice: round 0 normal, round 1 after full Renew + BySymbol OOM fallback
        for round in 0..2 {
            let mid = case.build.rows.len() / 2;
            for (d, slice) in [&case.build.rows[..mid], &case.build.rows[mid..]]
                .into_iter()
                .enumerate()
            {
                let batch = case.build.batch(slice, &mut rng);
                let lasting = vec![0u8; batch.descs.len()];
                // SAFETY: `batch` lives through `push`.
                assert!(unsafe {
                    drivers[d].push(build.partitioning(), &batch.descs, slice.len(), &lasting)
                }
                .unwrap());
                build.finish(&mut drivers[d]).unwrap();
                batch.end();
            }
            let syms = case.build.symbols();
            loop {
                // SAFETY: `syms` and `map_desc` outlive `build`.
                let tasks = unsafe { build.next_round_with_maps(&syms, &[map_desc], 2) }.unwrap();
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    build.merge(&mut drivers[task % 2], task).unwrap();
                }
            }
            assert!(
                build.table().unwrap().key_symbols[0]
                    .as_ref()
                    .unwrap()
                    .index()
                    .is_none(),
                "{kind:?} round={round}"
            );

            // On round 1, cap RSS tightly during probe so `BySymbol::of` falls back to `Ok(None)`
            // and the probe still translates via `SymbolMap::find_all` directly.
            let probe_batch = case.probe.batch(&case.probe.rows, &mut rng);
            let mut out = RowBatch::new(&allocator);
            let mut got_probe = Vec::new();
            if round == 1 {
                let used = tas.rss_mem_used();
                // Allow probe output buffers, disallow allocating `BySymbol` array (`distinct * 8` > 32 KiB)
                tas.set_tracker_limit(used + 16_384);
            }
            // SAFETY: `probe_batch` and dictionaries outlive the probe.
            unsafe {
                probe_driver
                    .begin(&build, &probe_batch.descs, case.probe.rows.len())
                    .unwrap();
                loop {
                    let p = probe_driver
                        .next(&build, None, usize::MAX, &mut out)
                        .unwrap();
                    got_probe.extend(read(out.columns(), out.rows()));
                    if p == Progress::NeedsInput {
                        break;
                    }
                }
            }
            tas.set_tracker_limit(1 << 28);
            probe_batch.end();

            match kind {
                JoinKind::Semi => {
                    assert_eq!(got_probe.len(), probe_indices.len());
                }
                JoinKind::Anti => {
                    // 2 unmatched symbols + 1 NULL (is_null_equal = false)
                    assert_eq!(got_probe.len(), 3);
                }
                JoinKind::Pairs { keeps_probe, keeps_build } => {
                    let expected_probe_rows = if keeps_probe {
                        probe_indices.len() + 3
                    } else {
                        probe_indices.len()
                    };
                    assert_eq!(
                        got_probe.len(),
                        expected_probe_rows,
                        "{kind:?} round={round}"
                    );
                    if keeps_build {
                        let reader = reader.as_mut().unwrap();
                        let mut unmatched_count = 0usize;
                        for unit in 0..build.units().unwrap() {
                            reader.begin(&build, unit).unwrap();
                            loop {
                                // SAFETY: build outlives reader output.
                                let p = unsafe { reader.next(&build, &mut out) }.unwrap();
                                unmatched_count += out.rows();
                                if p == Progress::NeedsInput {
                                    break;
                                }
                            }
                        }
                        // All build rows except the matched `probe_indices` (including NULL build row)
                        assert_eq!(
                            unmatched_count,
                            distinct + 1 - probe_indices.len(),
                            "{kind:?} round={round}"
                        );
                    }
                }
                _ => unreachable!(),
            }

            // Renew everything for round 1
            if round == 0 {
                let mut excess = Excess::new(0);
                if let Some(reader) = &mut reader {
                    reader.renew(&mut excess);
                }
                probe_driver.renew(&mut excess);
                build.renew((distinct + 1) as u64, &mut excess).unwrap();
                for driver in &mut drivers {
                    driver.renew(&mut build, &mut excess);
                }
            }
        }
        drop(reader);
        drop(probe_driver);
        drop(drivers);
        drop(build);
        drop(spec);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 2. Multi-key `BuildSymbols::Mapped`: (`SYMBOL`, `SYMBOL`, `LONG`)
    {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let build_texts_a: Vec<Vec<u8>> = (0..distinct).map(special).collect();
        let build_texts_b: Vec<Vec<u8>> = (0..distinct).map(|i| utf16(&format!("b_{i}"))).collect();
        let probe_texts_a: Vec<Vec<u8>> = (0..distinct).rev().map(special).collect();
        let probe_texts_b: Vec<Vec<u8>> = (0..distinct)
            .rev()
            .map(|i| utf16(&format!("b_{i}")))
            .collect();

        let build_rows: Vec<Row> = (0..distinct)
            .map(|i| {
                vec![
                    Some(build_texts_a[i].clone()),
                    Some(build_texts_b[i].clone()),
                    long((i % 7) as i64),
                    long(i as i64),
                ]
            })
            .collect();
        let matched_ids = [0usize, 1, 2, 333, 4_499];
        let mut probe_rows: Vec<Row> = matched_ids
            .iter()
            .map(|&i| {
                vec![
                    Some(build_texts_a[i].clone()),
                    Some(build_texts_b[i].clone()),
                    long((i % 7) as i64),
                ]
            })
            .collect();
        // Mismatch on second SYMBOL key, and mismatch on LONG key
        probe_rows.push(vec![
            Some(build_texts_a[10].clone()),
            Some(build_texts_b[11].clone()),
            long(10 % 7),
        ]);
        probe_rows.push(vec![
            Some(build_texts_a[10].clone()),
            Some(build_texts_b[10].clone()),
            long(99),
        ]);

        let build_types = vec![
            SqlType::SYMBOL,
            SqlType::SYMBOL,
            SqlType::LONG,
            SqlType::LONG,
        ];
        let probe_types = vec![SqlType::SYMBOL, SqlType::SYMBOL, SqlType::LONG];
        let mut build_rel = Relation::new(build_types.clone(), build_rows, 1, &mut rng);
        let dict_a = Dictionary::new(build_texts_a, 1);
        let dict_b = Dictionary::new(build_texts_b, 2);
        let maps = [dict_a.map(), dict_b.map(), Default::default()];
        build_rel.dictionaries[0] = Some(dict_a);
        build_rel.dictionaries[1] = Some(dict_b);

        let mut probe_rel = Relation::new(probe_types, probe_rows, 2, &mut rng);
        probe_rel.dictionaries[0] = Some(Dictionary::new(probe_texts_a, 3));
        probe_rel.dictionaries[1] = Some(Dictionary::new(probe_texts_b, 4));

        let keys = [
            KeyColumn {
                ty: SqlType::SYMBOL,
                build: 0,
                probe: 0,
                is_null_equal: false,
            },
            KeyColumn {
                ty: SqlType::SYMBOL,
                build: 1,
                probe: 1,
                is_null_equal: false,
            },
            KeyColumn {
                ty: SqlType::LONG,
                build: 2,
                probe: 2,
                is_null_equal: false,
            },
        ];
        let stored: Vec<(u32, SqlType)> = (0..4).map(|c| (c, build_types[c as usize])).collect();
        let parts = SpecParts {
            kind: JoinKind::INNER,
            extension: crate::kernel::join::Extension::ByKeys,
            is_marked: false,
            is_counting: false,
            keys: &keys,
            stored: &stored,
            output: &[3],
            residual: None,
            extremes: None,
            deferred: None,
        };
        let spec = Arc::try_new_in(
            crate::kernel::join::JoinSpec::new(parts, &allocator).unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let build = Build::new(Arc::clone(&spec), distinct as u64, 0, &allocator).unwrap();
        let mut driver = BuildDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let batch = build_rel.batch(&build_rel.rows, &mut rng);
        let lasting = vec![0u8; 4];
        // SAFETY: `batch` lives through `push`.
        assert!(
            unsafe { driver.push(build.partitioning(), &batch.descs, distinct, &lasting) }.unwrap()
        );
        build.finish(&mut driver).unwrap();
        let syms = build_rel.symbols();
        loop {
            // SAFETY: `syms` and `maps` outlive `build`.
            let tasks = unsafe { build.next_round_with_maps(&syms, &maps, 2) }.unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                build.merge(&mut driver, task).unwrap();
            }
        }
        let table = build.table().unwrap();
        assert!(table.key_symbols[0].as_ref().unwrap().index().is_none());
        assert!(table.key_symbols[1].as_ref().unwrap().index().is_none());

        let mut probe_driver = ProbeDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let probe_batch = probe_rel.batch(&probe_rel.rows, &mut rng);
        let mut out = RowBatch::new(&allocator);
        let mut got_ids = HashSet::new();
        // SAFETY: `probe_batch` and dictionaries outlive `probe_driver`.
        unsafe {
            probe_driver
                .begin(&build, &probe_batch.descs, probe_rel.rows.len())
                .unwrap();
            loop {
                let p = probe_driver
                    .next(&build, None, usize::MAX, &mut out)
                    .unwrap();
                for row in read(out.columns(), out.rows()) {
                    let bytes = row[3].as_ref().unwrap();
                    let id = i64::from_le_bytes(bytes[..8].try_into().unwrap());
                    got_ids.insert(id as usize);
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        let expected: HashSet<usize> = matched_ids.into_iter().collect();
        assert_eq!(got_ids, expected);
        drop(out);
        drop(probe_driver);
        drop(driver);
        drop(build);
        drop(spec);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn dict_layout_symbol_probe_key_does_not_dereference_dict_id() {
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::join::{Build, BuildDriver, JoinKind, KeyColumn, ProbeDriver, SpecParts};

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(42);

    let rows: Vec<Row> = (0..4i64)
        .map(|i| {
            vec![
                Some(utf16(&format!("s{i}"))),
                Some(i.to_le_bytes().to_vec()),
            ]
        })
        .collect();
    let build_rel = Relation::new(vec![SqlType::SYMBOL, SqlType::LONG], rows, 1, &mut rng);
    let keys = [KeyColumn {
        ty: SqlType::SYMBOL,
        build: 0,
        probe: 0,
        is_null_equal: false,
    }];
    let stored = [(0, SqlType::SYMBOL), (1, SqlType::LONG)];
    let parts = SpecParts {
        kind: JoinKind::INNER,
        extension: crate::kernel::join::Extension::ByKeys,
        is_marked: false,
        is_counting: false,
        keys: &keys,
        stored: &stored,
        output: &[1],
        residual: None,
        extremes: None,
        deferred: None,
    };
    let spec = Arc::try_new_in(
        crate::kernel::join::JoinSpec::new(parts, &allocator).unwrap(),
        allocator.clone(),
    )
    .unwrap();
    let build = Build::new(Arc::clone(&spec), 4, 0, &allocator).unwrap();
    let mut driver = BuildDriver::new(Arc::clone(&spec), &allocator).unwrap();
    let batch = build_rel.batch(&build_rel.rows, &mut rng);
    let lasting = [0u8; 2];
    assert!(unsafe {
        driver.push(
            build.partitioning(),
            &batch.descs,
            build_rel.rows.len(),
            &lasting,
        )
    }
    .unwrap());
    build.finish(&mut driver).unwrap();
    let syms = build_rel.symbols();
    loop {
        let tasks = unsafe { build.next_round(&syms, 1) }.unwrap();
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            build.merge(&mut driver, task).unwrap();
        }
    }
    assert!(build.table().unwrap().key_symbols[0].is_some());

    // Hostile `layout::DICT` probe key with `ty == SYMBOL` and non-pointer `dict_id` in `symbols`.
    let mut probe_driver = ProbeDriver::new(Arc::clone(&spec), &allocator).unwrap();
    let codes = [0i32, 0, -1];
    let aux = [0i32];
    let hostile = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::SYMBOL.code(),
        data: codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&codes) as u64,
        aux: aux.as_ptr() as u64,
        aux_size: std::mem::size_of_val(&aux) as u64,
        identity_step: 1,
        symbols: 0xDEAD_BEEF,
        ..ColumnDesc::default()
    };
    // SAFETY: `codes` and `aux` are live; `symbols` must NOT be dereferenced by `find_symbols`.
    let err = unsafe { probe_driver.begin(&build, &[hostile], 3) }.unwrap_err();
    assert!(
        err.to_string().contains("layout"),
        "expected layout rejection error, got: {err}"
    );
    drop((probe_driver, driver, build, spec, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// P1-7 / P1-8 / C3 / H5: verifies power-of-two `BySymbol` growth on growing dictionaries AND
/// reverse `SymbolMap` lookup (`CompactRows`) with concurrent probe threads, NULL keys, unseen
/// symbols, and symbols appended after reverse initialization.
#[test]
fn round2_symbol_join_pow2_growth_and_reverse_symbol_map_lookup() {
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::symbols::SymbolsDesc;
    use crate::kernel::join::{Build, BuildDriver, JoinKind, KeyColumn, ProbeDriver, SpecParts};
    use std::collections::HashSet;

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut rng = StdRng::seed_from_u64(0x52_1718);

    // 1. Small build (32 symbols + NULL) vs large probe dictionary (5,000 symbols) exposing a
    //    backing `SymbolMap`: triggers `ReverseState::Compact` across 4 concurrent probe drivers.
    const BUILD_SYMS: usize = 32;
    const PROBE_INITIAL: usize = 5_000;
    const PROBE_GROWN: usize = 5_010;

    let mut build_texts: Vec<Vec<u8>> = (0..BUILD_SYMS)
        .map(|i| utf16(&format!("sym_{:05}", i * 100)))
        .collect();
    // Include one build symbol absent from initial probe dict but added when probe grows to 5,010.
    build_texts.push(utf16("sym_late_5005"));

    let mut build_rows: Vec<Row> = build_texts
        .iter()
        .enumerate()
        .map(|(i, text)| vec![Some(text.clone()), long(i as i64)])
        .collect();
    build_rows.push(vec![None, long(9_999)]);

    let mut build_rel = Relation::new(
        vec![SqlType::SYMBOL, SqlType::LONG],
        build_rows,
        1,
        &mut rng,
    );
    build_rel.dictionaries[0] = Some(Dictionary::new(build_texts, 1));

    let probe_texts_full: Vec<Vec<u8>> = (0..PROBE_GROWN)
        .map(|i| {
            if i == 5_005 {
                utf16("sym_late_5005")
            } else {
                utf16(&format!("sym_{i:05}"))
            }
        })
        .collect();
    let probe_dict_full = Dictionary::new(probe_texts_full.clone(), 2);
    let probe_map_desc = probe_dict_full.map();
    let probe_base_desc = *probe_dict_full.desc;

    // Two probe `SymbolsDesc` snapshots sharing the same identity/generation:
    // - initial: `count = PROBE_INITIAL` (5,000) with backing `symbol_map`
    // - grown: `count = PROBE_GROWN` (5,010, still within pow2 covered=8,191!) with backing `symbol_map`
    let probe_sym_initial = SymbolsDesc {
        count: PROBE_INITIAL as i32,
        symbol_map: &raw const probe_map_desc as u64,
        ..probe_base_desc
    };
    let probe_sym_grown = SymbolsDesc {
        count: PROBE_GROWN as i32,
        symbol_map: &raw const probe_map_desc as u64,
        ..probe_base_desc
    };

    let keys = [KeyColumn {
        ty: SqlType::SYMBOL,
        build: 0,
        probe: 0,
        is_null_equal: true,
    }];
    let stored = [(0, SqlType::SYMBOL), (1, SqlType::LONG)];
    let parts = SpecParts {
        kind: JoinKind::INNER,
        extension: crate::kernel::join::Extension::ByKeys,
        is_marked: false,
        is_counting: false,
        keys: &keys,
        stored: &stored,
        output: &[1],
        residual: None,
        extremes: None,
        deferred: None,
    };
    let spec = Arc::try_new_in(
        crate::kernel::join::JoinSpec::new(parts, &allocator).unwrap(),
        allocator.clone(),
    )
    .unwrap();
    let build = Arc::new(Build::new(Arc::clone(&spec), 64, 0, &allocator).unwrap());
    let mut build_driver = BuildDriver::new(Arc::clone(&spec), &allocator).unwrap();
    let build_batch = build_rel.batch(&build_rel.rows, &mut rng);
    let lasting = [0u8; 2];
    assert!(unsafe {
        build_driver.push(
            build.partitioning(),
            &build_batch.descs,
            build_rel.rows.len(),
            &lasting,
        )
    }
    .unwrap());
    build.finish(&mut build_driver).unwrap();
    let syms = build_rel.symbols();
    loop {
        let tasks = unsafe { build.next_round(&syms, 1) }.unwrap();
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            build.merge(&mut build_driver, task).unwrap();
        }
    }
    build_batch.end();

    // Probe across 4 concurrent threads against `probe_sym_initial` to exercise single-builder
    // `reverse_init` gate (H5) + `CompactRows` zeroed `Block` (C3) + NULL key matching.
    let probe_keys_initial: Vec<i32> = (0..PROBE_INITIAL as i32)
        .chain(std::iter::once(i32::MIN))
        .collect();
    let barrier = Arc::new(std::sync::Barrier::new(4));
    let expected_initial: HashSet<i64> = (0..BUILD_SYMS as i64).chain([9_999]).collect();
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let build = Arc::clone(&build);
            let spec = Arc::clone(&spec);
            let alloc = allocator.clone();
            let barrier = Arc::clone(&barrier);
            let expected = &expected_initial;
            let keys_slice = probe_keys_initial.as_slice();
            let sym_ptr = &raw const probe_sym_initial as u64;
            scope.spawn(move || {
                let mut probe_driver = ProbeDriver::new(spec, &alloc).unwrap();
                let mut out = RowBatch::new(&alloc);
                let mut got = HashSet::new();
                barrier.wait();
                for chunk in keys_slice.chunks(BATCH_ROWS) {
                    let col = ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::SYMBOL.code(),
                        data: chunk.as_ptr() as u64,
                        data_size: (chunk.len() * 4) as u64,
                        identity_step: 1,
                        symbols: sym_ptr,
                        ..ColumnDesc::default()
                    };
                    // SAFETY: `chunk`, `probe_sym_initial`, and `probe_dict_full` outlive scope.
                    unsafe {
                        probe_driver.begin(&build, &[col], chunk.len()).unwrap();
                    }
                    loop {
                        // SAFETY: as above.
                        let p = unsafe { probe_driver.next(&build, None, usize::MAX, &mut out) }
                            .unwrap();
                        for row in read(out.columns(), out.rows()) {
                            let id = i64::from_le_bytes(
                                row[1].as_ref().unwrap()[..8].try_into().unwrap(),
                            );
                            got.insert(id);
                        }
                        if p == Progress::NeedsInput {
                            break;
                        }
                    }
                }
                assert_eq!(&got, expected);
            });
        }
    });

    // Now probe with `probe_sym_grown` containing newly appended key `5005` (`sym_late_5005`)
    // above `up_to = 5000` (still within power-of-two `covered = 8191`, H5).
    let probe_keys_grown: Vec<i32> = vec![0, 100, 5_005, 5_006, i32::MIN];
    let probe_col_grown = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::SYMBOL.code(),
        data: probe_keys_grown.as_ptr() as u64,
        data_size: (probe_keys_grown.len() * 4) as u64,
        identity_step: 1,
        symbols: &raw const probe_sym_grown as u64,
        ..ColumnDesc::default()
    };
    let mut probe_driver = ProbeDriver::new(Arc::clone(&spec), &allocator).unwrap();
    let mut out = RowBatch::new(&allocator);
    let mut got_grown = HashSet::new();
    // SAFETY: `probe_col_grown` and backing dictionary outlive probe.
    unsafe {
        probe_driver
            .begin(&build, &[probe_col_grown], probe_keys_grown.len())
            .unwrap();
        loop {
            let p = probe_driver
                .next(&build, None, usize::MAX, &mut out)
                .unwrap();
            for row in read(out.columns(), out.rows()) {
                let id = i64::from_le_bytes(row[1].as_ref().unwrap()[..8].try_into().unwrap());
                got_grown.insert(id);
            }
            if p == Progress::NeedsInput {
                break;
            }
        }
    }
    let expected_grown: HashSet<i64> = [0, 1, BUILD_SYMS as i64, 9_999].into_iter().collect();
    assert_eq!(got_grown, expected_grown);

    drop((out, probe_driver, build_driver, build, spec, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}
