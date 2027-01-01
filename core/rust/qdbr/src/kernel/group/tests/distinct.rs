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

//! DISTINCT that selects rows of its input.

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::group::Distinct;
use crate::kernel::{test_seed, BATCH_ROWS};
use rand::SeedableRng;
use std::mem::MaybeUninit;

/// Runs a DISTINCT over `keys` of `types` and returns the numbers of the rows that it selects.
fn distinct(
    types: &[SqlType],
    keys: &[Row],
    limit: usize,
    rng: &mut StdRng,
    tas: &TestAllocatorState,
) -> KernelResult<Vec<usize>> {
    let columns: Vec<_> = (0..).zip(types.iter().copied()).collect();
    let mut distinct = Distinct::new(&columns, limit, &tas.allocator())?;
    let relation = Relation::new(types.to_vec(), keys.to_vec(), 1, rng);
    let mut result = vec![];
    for range in cut(keys.len(), 3 * BATCH_ROWS, rng) {
        let batch = relation.batch(&keys[range.clone()], rng);
        let mut selected = vec![MaybeUninit::uninit(); range.len()];
        // SAFETY: the batch is there.
        let count = unsafe { distinct.push(&batch.descs, &mut selected) }?;
        assert!(distinct.failure().is_none());
        // SAFETY: the call wrote so many rows.
        let selected = selected[..count]
            .iter()
            .map(|row| unsafe { row.assume_init() });
        result.extend(selected.map(|row| range.start + row as usize));
        batch.end();
    }
    Ok(result)
}

#[test]
fn the_first_rows_of_the_keys_are_selected_up_to_the_limit() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let all = types();
    for run in 0..80 {
        let mut types = vec![all[run % all.len()]];
        if run >= all.len() {
            types.push(all[rng.random_range(0..all.len())]);
        }
        let values = [3, 90, 5_000][run % 3];
        let keys = random_keys(&types, 9_000, values, rng.random(), &mut rng);
        let mut seen = HashSet::new();
        let first: Vec<usize> = (0..keys.len())
            .filter(|&row| {
                let canonical: Row = types
                    .iter()
                    .zip(&keys[row])
                    .map(|(&ty, cell)| canonical_float_cell(ty, cell))
                    .collect();
                seen.insert(canonical)
            })
            .collect();
        for limit in [0, 1, 5, first.len(), first.len() + 1] {
            println!("{types:?} of {values} values, LIMIT {limit}");
            let tas = TestAllocatorState::new();
            let rows = distinct(&types, &keys, limit, &mut rng, &tas).unwrap();
            assert_eq!(tas.rss_mem_used(), 0);
            assert_eq!(rows, first[..limit.min(first.len())]);
        }
    }
}

#[test]
fn a_distinct_fails_with_its_input() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    // a row of the second batch that a push is cut into
    let bad = BATCH_ROWS + 1;
    let mut rows: Vec<Row> = (0..2 * BATCH_ROWS as i64)
        .map(|row| vec![long(row)])
        .collect();
    rows[bad] = vec![failed(7)];
    let relation = Relation::new(vec![SqlType::LONG], rows, 1, &mut rng);
    let batch = relation.batch(&relation.rows, &mut rng);
    let mut selected = vec![MaybeUninit::uninit(); relation.rows.len()];
    // a result that is complete before the failed row does not need it
    for limit in [bad - 1, bad, bad + 1] {
        let mut distinct = Distinct::new(&[(0, SqlType::LONG)], limit, allocator).unwrap();
        // SAFETY: the batch is there, in both calls.
        let count = unsafe { distinct.push(&batch.descs, &mut selected) }.unwrap();
        assert_eq!(count, limit.min(bad));
        let error = distinct.failure().map(|error| error.position);
        assert_eq!(error, (limit > bad).then_some(7));
        // an empty batch does not fail
        assert_eq!(unsafe { distinct.push(&batch.descs, &mut []) }.unwrap(), 0);
        assert!(distinct.failure().is_none());
    }
    batch.end();

    let keys = random_keys(&[SqlType::VARCHAR], 3_000, 2_000, false, &mut rng);
    let seed = rng.random();
    breach_everywhere(|tas| {
        let mut rng = StdRng::seed_from_u64(seed);
        distinct(&[SqlType::VARCHAR], &keys, 1_500, &mut rng, tas).map(|_| ())
    });
}

/// Owned `VARCHAR` dictionary-encoded batch for `SELECT DISTINCT` tests.
struct VarcharDictBatch {
    _storage: Vec<String>,
    aux: Vec<[u64; 2]>,
    codes: Vec<i32>,
    dict_id: u64,
}

impl VarcharDictBatch {
    fn new(dict_strings: Vec<Option<String>>, codes: Vec<i32>, dict_id: u64) -> Self {
        use crate::kernel::expr::input::{VARCHAR_ASCII, VARCHAR_NULL};
        let storage: Vec<String> = dict_strings
            .iter()
            .map(|opt| opt.clone().unwrap_or_default())
            .collect();
        let aux: Vec<[u64; 2]> = dict_strings
            .iter()
            .zip(&storage)
            .map(|(opt, s)| match opt {
                None => [VARCHAR_NULL, 0],
                Some(_) => {
                    let len = s.len() as u64;
                    let flags = if s.is_ascii() || len == 0 {
                        VARCHAR_ASCII | 1
                    } else {
                        1
                    };
                    [
                        (len << 4) | flags,
                        if len == 0 { 0 } else { s.as_ptr() as u64 },
                    ]
                }
            })
            .collect();
        Self { _storage: storage, aux, codes, dict_id }
    }

    fn desc(&self) -> crate::kernel::expr::input::ColumnDesc {
        use crate::kernel::expr::input::{layout, ColumnDesc};
        ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: if self.codes.is_empty() {
                0
            } else {
                self.codes.as_ptr() as u64
            },
            data_size: (self.codes.len() * 4) as u64,
            aux: if self.aux.is_empty() {
                0
            } else {
                self.aux.as_ptr() as u64
            },
            aux_size: (self.aux.len() * 16) as u64,
            identity_step: 1,
            symbols: self.dict_id,
            ..ColumnDesc::default()
        }
    }
}

#[test]
fn distinct_dict_rotation_limit_mixed_mappings_hostile_and_oom() {
    use crate::kernel::expr::input::{layout, ColumnDesc, VARCHAR_ASCII};
    use crate::kernel::group::dict_cache::MAX_DICT_CACHE_ENTRIES;

    // RG 0: code 0 = "alpha", code 1 = "🔥🚀", code 2 = "", code 3 = long>64B, code 4 = "alpha" (dup!)
    // RG 1: colliding local codes! code 0 = "beta", code 1 = "alpha", code 2 = "gamma"
    // RG 2: plain `VARCHAR_SLICE` containing "beta" (seen), "delta" (new), NULL (seen), "🔥🚀" (seen)
    let long_s = "L".repeat(72);
    let rg0 = VarcharDictBatch::new(
        vec![
            Some("alpha".to_string()),
            Some("🔥🚀".to_string()),
            Some(String::new()),
            Some(long_s.clone()),
            Some("alpha".to_string()),
        ],
        vec![0, 4, -1, 1, 0, 2, -1, 3, 1, 4],
        101,
    );
    let rg1 = VarcharDictBatch::new(
        vec![
            Some("beta".to_string()),
            Some("alpha".to_string()),
            Some("gamma".to_string()),
        ],
        vec![1, 0, 2, 0, -1, 2, 1],
        202,
    );
    let plain_strings = [
        "beta".to_string(),
        "delta".to_string(),
        String::new(),
        "🔥🚀".to_string(),
    ];
    let plain_aux: Vec<[u64; 2]> = vec![
        [
            ((plain_strings[0].len() as u64) << 4) | VARCHAR_ASCII | 1,
            plain_strings[0].as_ptr() as u64,
        ],
        [
            ((plain_strings[1].len() as u64) << 4) | VARCHAR_ASCII | 1,
            plain_strings[1].as_ptr() as u64,
        ],
        [crate::kernel::expr::input::VARCHAR_NULL, 0],
        [
            ((plain_strings[3].len() as u64) << 4) | 1,
            plain_strings[3].as_ptr() as u64,
        ],
    ];
    let rg2_desc = ColumnDesc {
        layout: layout::VARCHAR_SLICE,
        ty: SqlType::VARCHAR.code(),
        aux: plain_aux.as_ptr() as u64,
        aux_size: (plain_aux.len() * 16) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };

    // Logical stream across RG 0 (10 rows), RG 1 (7 rows), RG 2 (4 rows):
    // First occurrences:
    //  0: "alpha" (RG0[0])
    //  2: NULL (RG0[2])
    //  3: "🔥🚀" (RG0[3])
    //  5: "" (RG0[5])
    //  7: long_s (RG0[7])
    // 11: "beta" (RG1[1])
    // 12: "gamma" (RG1[2])
    // 18: "delta" (RG2[1])
    let expected_all = [0usize, 2, 3, 5, 7, 11, 12, 18];

    for limit in [0usize, 1, 3, 5, 7, 8, 20] {
        let tas = TestAllocatorState::new();
        let mut d = Distinct::new(&[(0, SqlType::VARCHAR)], limit, &tas.allocator()).unwrap();
        let mut got = Vec::new();
        let batches: [(ColumnDesc, usize); 3] = [(rg0.desc(), 10), (rg1.desc(), 7), (rg2_desc, 4)];
        let mut base = 0usize;
        for (desc, rows) in batches {
            let mut out = vec![MaybeUninit::uninit(); rows];
            let n = unsafe { d.push(&[desc], &mut out) }.unwrap();
            for slot in &out[..n] {
                got.push(base + unsafe { slot.assume_init() } as usize);
            }
            base += rows;
        }
        assert_eq!(
            got,
            expected_all[..limit.min(expected_all.len())],
            "limit={limit}"
        );
        drop(d);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // Mapping::Shared (constant non-null & constant NULL), Mapping::Index, reverse Mapping::Run, empty dict
    {
        let tas = TestAllocatorState::new();
        let mut d = Distinct::new(&[(0, SqlType::VARCHAR)], 100, &tas.allocator()).unwrap();
        // Constant non-null (row 0 = "alpha") repeated 5 times -> only row 0 emitted
        let shared_desc = ColumnDesc { identity_start: 0, identity_step: 0, ..rg0.desc() };
        let mut out = vec![MaybeUninit::uninit(); 5];
        let n = unsafe { d.push(&[shared_desc], &mut out) }.unwrap();
        assert_eq!(n, 1);
        assert_eq!(unsafe { out[0].assume_init() }, 0);
        // Same constant again -> 0 emitted
        assert_eq!(unsafe { d.push(&[shared_desc], &mut out) }.unwrap(), 0);

        // Constant NULL (`Mapping::Shared` pointing at a `-1` row) -> emits row 0 once, then 0!
        let shared_null_desc = ColumnDesc { identity_start: 2, identity_step: 0, ..rg0.desc() };
        let n = unsafe { d.push(&[shared_null_desc], &mut out) }.unwrap();
        assert_eq!(n, 1);
        assert_eq!(unsafe { out[0].assume_init() }, 0);
        assert_eq!(unsafe { d.push(&[shared_null_desc], &mut out) }.unwrap(), 0);

        // Empty dict (`dict_len == 0`) with all `-1` NULL codes -> NULL already seen above -> 0
        let empty_dict = VarcharDictBatch::new(vec![], vec![-1, -1, -1], 303);
        let mut out3 = vec![MaybeUninit::uninit(); 3];
        assert_eq!(
            unsafe { d.push(&[empty_dict.desc()], &mut out3) }.unwrap(),
            0
        );
        // Fresh `Distinct` on empty dict emits row 0 once
        {
            let mut d_empty =
                Distinct::new(&[(0, SqlType::VARCHAR)], 100, &tas.allocator()).unwrap();
            let n = unsafe { d_empty.push(&[empty_dict.desc()], &mut out3) }.unwrap();
            assert_eq!(n, 1);
            assert_eq!(unsafe { out3[0].assume_init() }, 0);
            assert_eq!(
                unsafe { d_empty.push(&[empty_dict.desc()], &mut out3) }.unwrap(),
                0
            );
        }

        // Reverse `Mapping::Run` (`identity_step: -1`) over RG 0 rows [8("🔥🚀"), 7(long_s), 6("alpha"), 5(""), 4("alpha")]
        // "alpha" was seen above; "🔥🚀" (row 0), long_s (row 1), "" (row 3) are new!
        let rev_desc = ColumnDesc { identity_start: 8, identity_step: -1, ..rg0.desc() };
        let mut out5 = vec![MaybeUninit::uninit(); 5];
        let n = unsafe { d.push(&[rev_desc], &mut out5) }.unwrap();
        let emitted: Vec<u32> = out5[..n]
            .iter()
            .map(|s| unsafe { s.assume_init() })
            .collect();
        assert_eq!(emitted, vec![0, 1, 3]);

        // Mapping::Index over RG 1 -> selects first unseen "beta" (idx 1) and "gamma" (idx 2)
        let idx = [0i32, 1, 2, 1, 4]; // rg1 codes: [1("alpha"), 0("beta"), 2("gamma"), 0("beta"), -1(NULL)]
        let idx_desc = ColumnDesc { index: idx.as_ptr() as u64, ..rg1.desc() };
        let n = unsafe { d.push(&[idx_desc], &mut out5) }.unwrap();
        let emitted: Vec<u32> = out5[..n]
            .iter()
            .map(|s| unsafe { s.assume_init() })
            .collect();
        assert_eq!(emitted, vec![1, 2]);
        drop(d);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // Hostile code rollback: error mid-batch must roll back `DictSeenBits` so a subsequent valid
    // batch with those same codes still emits them!
    {
        let tas = TestAllocatorState::new();
        let mut d = Distinct::new(&[(0, SqlType::VARCHAR)], 100, &tas.allocator()).unwrap();
        let bad = VarcharDictBatch::new(
            vec![Some("a".to_string()), Some("b".to_string())],
            vec![0, 1, 99],
            404,
        );
        let mut out = vec![MaybeUninit::uninit(); 3];
        assert!(unsafe { d.push(&[bad.desc()], &mut out) }.is_err());

        // Retry with valid codes on the same dict_id: codes 0 and 1 must NOT have been lost!
        let good = VarcharDictBatch::new(
            vec![Some("a".to_string()), Some("b".to_string())],
            vec![0, 1, 0],
            404,
        );
        let n = unsafe { d.push(&[good.desc()], &mut out) }.unwrap();
        let emitted: Vec<u32> = out[..n]
            .iter()
            .map(|s| unsafe { s.assume_init() })
            .collect();
        assert_eq!(emitted, vec![0, 1]);

        // dict_id == 0 rejected
        let zero_id = ColumnDesc { symbols: 0, ..good.desc() };
        assert!(unsafe { d.push(&[zero_id], &mut out) }.is_err());

        drop(d);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // Oversized dict (`dict_len == MAX_DICT_CACHE_ENTRIES + 1`) transparently falls back
    {
        let tas = TestAllocatorState::new();
        let mut d = Distinct::new(&[(0, SqlType::VARCHAR)], 100, &tas.allocator()).unwrap();
        let s0 = "big0";
        let s1 = "big1";
        let big_len = MAX_DICT_CACHE_ENTRIES as usize + 1;
        let mut aux = vec![
            [
                ((s0.len() as u64) << 4) | VARCHAR_ASCII | 1,
                s0.as_ptr() as u64
            ];
            big_len
        ];
        aux[big_len - 1] = [
            ((s1.len() as u64) << 4) | VARCHAR_ASCII | 1,
            s1.as_ptr() as u64,
        ];
        let codes = [0i32, (big_len - 1) as i32, -1, 0, (big_len - 1) as i32];
        let desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: codes.as_ptr() as u64,
            data_size: (codes.len() * 4) as u64,
            aux: aux.as_ptr() as u64,
            aux_size: (aux.len() * 16) as u64,
            identity_step: 1,
            symbols: 505,
            ..ColumnDesc::default()
        };
        let mut out = vec![MaybeUninit::uninit(); codes.len()];
        let n = unsafe { d.push(&[desc], &mut out) }.unwrap();
        let emitted: Vec<u32> = out[..n]
            .iter()
            .map(|s| unsafe { s.assume_init() })
            .collect();
        assert_eq!(emitted, vec![0, 1, 2]);
        drop(d);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // OOM fault injection (`breach_everywhere`) across multi-batch RG rotation with 0 leaks
    {
        let rg_a = VarcharDictBatch::new(
            (0..300).map(|i| Some(format!("val_a_{i:04}"))).collect(),
            (0..3_000)
                .map(|i| if i % 17 == 0 { -1 } else { (i * 7) % 300 })
                .collect(),
            601,
        );
        let rg_b = VarcharDictBatch::new(
            (0..250).map(|i| Some(format!("val_b_{i:04}"))).collect(),
            (0..2_500).map(|i| (i * 11) % 250).collect(),
            602,
        );
        breach_everywhere(|tas| {
            let mut d = Distinct::new(&[(0, SqlType::VARCHAR)], 400, &tas.allocator())?;
            let mut out_a = vec![MaybeUninit::uninit(); rg_a.codes.len()];
            unsafe { d.push(&[rg_a.desc()], &mut out_a) }?;
            let mut out_b = vec![MaybeUninit::uninit(); rg_b.codes.len()];
            unsafe { d.push(&[rg_b.desc()], &mut out_b) }?;
            Ok(())
        });
    }
}
