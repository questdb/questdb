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

//! Exhaustive tests for `DictJoinProbeCache` on single-key `layout::DICT` hash join probes.

use super::*;
use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::expr::errors::ErrorKind;
use crate::kernel::expr::input::{layout, ColumnDesc, VARCHAR_ASCII, VARCHAR_NULL};
use crate::kernel::group::dict_cache::MAX_DICT_CACHE_ENTRIES;
use crate::kernel::join::index::Index;
use crate::kernel::join::{
    Build, BuildDriver, BuildReader, Deferred, Extension, JoinKind, JoinSpec, KeyColumn,
    NumberedReader, PairColumn, ProbeDriver, ResidualReads, SpecParts,
};
use crate::kernel::lists::{Excess, Renew};
use rand::SeedableRng;
use std::sync::Arc;

const ALL_KINDS: [JoinKind; 8] = [
    JoinKind::INNER,
    JoinKind::Pairs { keeps_probe: true, keeps_build: false },
    JoinKind::Pairs { keeps_probe: false, keeps_build: true },
    JoinKind::Pairs { keeps_probe: true, keeps_build: true },
    JoinKind::Semi,
    JoinKind::Anti,
    JoinKind::BuildSemi,
    JoinKind::BuildAnti,
];

/// Owned `VARCHAR` `layout::DICT` test column backing both `aux` (`[u64; 2]` slices) and `data`
/// (`i32` codes). `None` in `entries` creates a `VARCHAR_NULL` entry inside `aux`.
struct DictVarcharCol {
    _strings: Vec<Option<String>>,
    aux: Vec<[u64; 2]>,
    codes: Vec<i32>,
    dict_id: u64,
}

impl DictVarcharCol {
    fn new(entries: Vec<Option<String>>, codes: Vec<i32>, dict_id: u64) -> Self {
        let aux: Vec<[u64; 2]> = entries
            .iter()
            .map(|opt| match opt {
                Some(s) => {
                    let len = s.len() as u64;
                    let flags = if s.is_ascii() || len == 0 {
                        VARCHAR_ASCII | 1
                    } else {
                        1
                    };
                    [(len << 4) | flags, s.as_ptr() as u64]
                }
                None => [VARCHAR_NULL, 0],
            })
            .collect();
        Self { _strings: entries, aux, codes, dict_id }
    }

    fn desc(&self) -> ColumnDesc {
        ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: if self.codes.is_empty() {
                0
            } else {
                self.codes.as_ptr() as u64
            },
            data_size: (self.codes.len() * size_of::<i32>()) as u64,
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

    fn cell_at(&self, physical: usize) -> Cell {
        let code = self.codes[physical];
        if code < 0 {
            None
        } else {
            self._strings[code as usize]
                .as_ref()
                .map(|s| s.as_bytes().to_vec())
        }
    }
}

/// Owned fixed-width `layout::DICT` test column (`INT`, `LONG`, `DOUBLE`, `UUID`).
struct DictFixedCol<T: Copy> {
    ty: SqlType,
    aux: Vec<T>,
    codes: Vec<i32>,
    dict_id: u64,
}

impl<T: Copy> DictFixedCol<T> {
    fn new(ty: SqlType, aux: Vec<T>, codes: Vec<i32>, dict_id: u64) -> Self {
        Self { ty, aux, codes, dict_id }
    }

    fn desc(&self) -> ColumnDesc {
        ColumnDesc {
            layout: layout::DICT,
            ty: self.ty.code(),
            data: if self.codes.is_empty() {
                0
            } else {
                self.codes.as_ptr() as u64
            },
            data_size: (self.codes.len() * size_of::<i32>()) as u64,
            aux: if self.aux.is_empty() {
                0
            } else {
                self.aux.as_ptr() as u64
            },
            aux_size: (self.aux.len() * size_of::<T>()) as u64,
            identity_step: 1,
            symbols: self.dict_id,
            ..ColumnDesc::default()
        }
    }
}

fn dense_long_desc(vals: &[i64]) -> ColumnDesc {
    ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::LONG.code(),
        data: if vals.is_empty() {
            0
        } else {
            vals.as_ptr() as u64
        },
        data_size: size_of_val(vals) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    }
}

/// Builds a `Build` table from `build_rel` for `spec`.
fn build_table(
    spec: &Arc<JoinSpec, QdbAllocator>,
    build_rel: &Relation,
    allocator: &QdbAllocator,
    rng: &mut StdRng,
) -> KernelResult<Build> {
    let build = Build::new(Arc::clone(spec), build_rel.rows.len() as u64, 0, allocator)?;
    let mut bd = BuildDriver::new(Arc::clone(spec), allocator)?;
    let lasting = vec![0u8; build_rel.types.len()];
    for range in cut(build_rel.rows.len(), BATCH_ROWS, rng) {
        let batch = build_rel.batch(&build_rel.rows[range.clone()], rng);
        // SAFETY: `batch` lives through `push`.
        let ok = unsafe { bd.push(build.partitioning(), &batch.descs, range.len(), &lasting)? };
        assert!(ok);
        batch.end();
    }
    build.finish(&mut bd)?;
    let syms = build_rel.symbols();
    loop {
        // SAFETY: `syms` lives through `next_round`.
        let tasks = unsafe { build.next_round(&syms, 1)? };
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            build.merge(&mut bd, task)?;
        }
    }
    Ok(build)
}

/// Drives `driver` over one batch `(descs, rows)` against `build`, returning emitted rows.
#[allow(clippy::too_many_arguments)]
fn probe_one_batch(
    driver: &mut ProbeDriver,
    build: &Build,
    descs: &[ColumnDesc],
    rows: usize,
    residual: Option<Residual>,
    mut state: Option<&mut State>,
    wanted: usize,
    allocator: &QdbAllocator,
) -> KernelResult<Vec<Row>> {
    let mut out = RowBatch::new(allocator);
    let mut result = vec![];
    // SAFETY: caller ensures `descs` and `build` outlive probing.
    unsafe {
        driver.begin(build, descs, rows)?;
        loop {
            match driver.next(build, state.as_deref_mut(), wanted, &mut out)? {
                Progress::HasOutput => {
                    result.extend(read(out.columns(), out.rows()));
                }
                Progress::Evaluate => {
                    let (passing, errors) = residual.unwrap().evaluate(driver.pairs());
                    driver.resolve(build, &passing, &errors)?;
                }
                Progress::NotDone => {}
                Progress::NeedsInput => {
                    if out.rows() > 0 {
                        result.extend(read(out.columns(), out.rows()));
                    }
                    break;
                }
                Progress::Failed | Progress::DoneEarly => {
                    panic!("unexpected progress in dict join test")
                }
            }
        }
    }
    Ok(result)
}

/// Reads unmatched / semi / anti build rows from `build` using `BuildReader`.
fn drain_build_reader(
    spec: &Arc<JoinSpec, QdbAllocator>,
    build: &Build,
    probe_types: &[SqlType],
    is_marked: bool,
    allocator: &QdbAllocator,
) -> KernelResult<Vec<Row>> {
    let mut reader = BuildReader::new(Arc::clone(spec), allocator)?;
    let mut out = RowBatch::new(allocator);
    let mut rows = vec![];
    let units = build.units()?;
    let null_probe: Row = probe_types.iter().map(|&ty| null_of(ty)).collect();
    for unit in 0..units {
        reader.begin(build, unit)?;
        loop {
            // SAFETY: `build` outlives `next`.
            let progress = unsafe { reader.next(build, &mut out)? };
            if out.rows() > 0 {
                for build_row in read(out.columns(), out.rows()) {
                    let mut full = null_probe.clone();
                    full.extend(build_row);
                    if is_marked {
                        full.push(Some(vec![1]));
                    }
                    rows.push(full);
                }
            }
            if progress == Progress::NeedsInput {
                break;
            }
        }
    }
    Ok(rows)
}

/// Runs a multi-batch `layout::DICT` probe and compares its sorted result bit-for-bit against an
/// identical materialized `layout::VARCHAR` / `FIXED` probe oracle!
#[allow(clippy::too_many_arguments)]
fn check_dict_vs_materialized(
    kind: JoinKind,
    key_ty: SqlType,
    is_null_equal: bool,
    with_residual: bool,
    is_marked: bool,
    is_counting: bool,
    limit_tests: bool,
    probe_batches: &[(Vec<ColumnDesc>, Vec<Row>, usize)],
    build_rel: &Relation,
    probe_key_col: u32,
    probe_val_col: u32,
    rng: &mut StdRng,
) {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    let is_filter = matches!(kind, JoinKind::Semi | JoinKind::Anti);
    let is_pairs = matches!(kind, JoinKind::Pairs { .. });
    let keys = [KeyColumn {
        ty: key_ty,
        build: 0,
        probe: probe_key_col,
        is_null_equal,
    }];
    let stored = [(0u32, key_ty), (1u32, SqlType::LONG)];
    let output: &[u32] = if is_filter || is_counting {
        &[]
    } else if is_marked && !kind.marks_build() && !with_residual && rng.random() {
        // Exercise MARK join with zero build output columns (also reaches Index::Set on INT/LONG).
        &[]
    } else {
        &[0, 1]
    };
    let residual_cols = [PairColumn::Probe(probe_val_col), PairColumn::Build(1)];
    let residual = with_residual.then(|| Residual::new(Some(probe_val_col as usize), Some(1), 0));
    let is_marked_spec = is_marked && is_pairs && !is_counting;
    let is_counting_spec = is_counting && is_pairs && !with_residual && !is_marked;
    let spec = Arc::new_in(
        JoinSpec::new(
            SpecParts {
                kind,
                keys: &keys,
                stored: &stored,
                output,
                deferred: None,
                residual: with_residual.then_some(&residual_cols),
                extension: Extension::ByKeys,
                is_marked: is_marked_spec,
                is_counting: is_counting_spec,
                extremes: None,
            },
            alloc,
        )
        .unwrap(),
        alloc.clone(),
    );

    // 1. Run DICT probe against Build #1.
    let build_dict = build_table(&spec, build_rel, alloc, rng).unwrap();
    let mut driver_dict = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
    if limit_tests {
        driver_dict.limit_tests();
    }
    let mut state_dict = if !limit_tests {
        residual.and_then(|r| r.state(&tas))
    } else {
        None
    };
    let mut dict_rows = vec![];
    let mut dict_count = 0u64;
    let wanted = if limit_tests { 3 } else { usize::MAX };
    for (descs, _, rows) in probe_batches {
        let emitted = probe_one_batch(
            &mut driver_dict,
            &build_dict,
            descs,
            *rows,
            residual,
            state_dict.as_mut(),
            wanted,
            alloc,
        )
        .unwrap();
        dict_rows.extend(emitted);
        dict_count += driver_dict.take_count();
    }
    let probe_types: Vec<SqlType> = probe_batches[0]
        .0
        .iter()
        .map(|d| SqlType::of(d.ty))
        .collect();
    if kind.marks_build() {
        dict_rows.extend(
            drain_build_reader(&spec, &build_dict, &probe_types, is_marked_spec, alloc).unwrap(),
        );
    }

    // 2. Run materialized oracle probe against Build #2 (fresh marks!).
    let build_mat = build_table(&spec, build_rel, alloc, rng).unwrap();
    let mut driver_mat = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
    let mut state_mat = residual.and_then(|r| r.state(&tas));
    let mut mat_rows = vec![];
    let mut mat_count = 0u64;
    for (_, mat_data, rows) in probe_batches {
        let rel = Relation::new(probe_types.clone(), mat_data.clone(), 99, rng);
        let batch = rel.batch(&rel.rows, rng);
        let emitted = probe_one_batch(
            &mut driver_mat,
            &build_mat,
            &batch.descs,
            *rows,
            residual,
            state_mat.as_mut(),
            usize::MAX,
            alloc,
        )
        .unwrap();
        mat_rows.extend(emitted);
        mat_count += driver_mat.take_count();
        batch.end();
    }
    if kind.marks_build() {
        mat_rows.extend(
            drain_build_reader(&spec, &build_mat, &probe_types, is_marked_spec, alloc).unwrap(),
        );
    }

    let label = format!(
        "{kind:?} ty={key_ty} null_eq={is_null_equal} res={with_residual} mark={is_marked} \
         cnt={is_counting} lim={limit_tests} build_rows={}",
        build_rel.rows.len()
    );
    if spec.is_counting() {
        assert_eq!(dict_count, mat_count, "{label}: count");
    } else {
        dict_rows.sort();
        mat_rows.sort();
        assert_eq!(dict_rows, mat_rows, "{label}: rows");
    }

    drop((
        state_dict,
        state_mat,
        driver_dict,
        driver_mat,
        build_dict,
        build_mat,
        spec,
    ));
    assert_eq!(tas.rss_mem_used(), 0, "{label}: leak");
}

#[test]
fn dict_join_varchar_all_kinds_residuals_mappings_rg_rotation_and_nulls() {
    let mut rng = StdRng::seed_from_u64(0xD1C7_0001);

    // Build tables: empty, unique keys, and multi-match duplicate keys (including empty string,
    // multi-byte UTF-8, and SQL NULL).
    let make_build = |mode: usize, rng: &mut StdRng| -> Relation {
        let mut rows: Vec<Row> = vec![];
        match mode {
            0 => {} // empty build table
            1 => {
                // unique keys
                for (i, s) in [
                    Some("alpha"),
                    Some("beta"),
                    Some(""),
                    Some("🔥utf8"),
                    Some("only_build"),
                    None,
                ]
                .into_iter()
                .enumerate()
                {
                    rows.push(vec![s.map(|s| s.as_bytes().to_vec()), long(i as i64 * 10)]);
                }
            }
            _ => {
                // multi-match duplicate keys (3 rows per key)
                for (i, s) in [
                    Some("alpha"),
                    Some("alpha"),
                    Some("alpha"),
                    Some("beta"),
                    Some("beta"),
                    Some(""),
                    Some(""),
                    Some("🔥utf8"),
                    Some("🔥utf8"),
                    Some("only_build"),
                    None,
                    None,
                ]
                .into_iter()
                .enumerate()
                {
                    rows.push(vec![
                        s.map(|s| s.as_bytes().to_vec()),
                        long((i as i64 % 5) * 10 - 15),
                    ]);
                }
            }
        }
        Relation::new(vec![SqlType::VARCHAR, SqlType::LONG], rows, 10, rng)
    };

    // Row group 1 (dict_id = 1001): includes ASCII, UTF-8, empty string, an in-aux VARCHAR_NULL
    // entry (code 4), and SQL NULL (-1).
    let rg1 = DictVarcharCol::new(
        vec![
            Some("alpha".to_string()),
            Some("missing1".to_string()),
            Some("".to_string()),
            Some("🔥utf8".to_string()),
            None, // VARCHAR_NULL inside aux!
        ],
        vec![0, 1, -1, 0, 2, 3, 4, 0, 1, -1, 3, 2],
        1001,
    );
    let rg1_vals: Vec<i64> = (0..12).map(|i| i * 5 - 10).collect();

    // Row group 1 warm batch (same dict_id = 1001, Mapping::Run { start: 2, step: 1 } -> 100% hit!).
    let rg1_warm_desc = ColumnDesc { identity_start: 2, identity_step: 1, ..rg1.desc() };
    let rg1_warm_vals: Vec<i64> = (0..8).map(|i| i * 7 - 20).collect();

    // Row group 1 filtered batch (`Mapping::Index`).
    let idx: Vec<i32> = vec![11, 0, 6, 2, 5, 0, 1];
    let rg1_idx_desc = ColumnDesc { index: idx.as_ptr() as u64, ..rg1.desc() };
    let rg1_idx_vals: Vec<i64> = vec![-5, 0, 5, 10, 15, 20, 25];

    // Row group 1 constant batch (`Mapping::Shared`, step = 0).
    let rg1_shared_desc = ColumnDesc { identity_start: 0, identity_step: 0, ..rg1.desc() };
    let rg1_shared_vals: Vec<i64> = vec![-2, 3, 8, 13];

    // Row group 1 reverse stride (`Mapping::Run { start: 10, step: -2 }`).
    let rg1_rev_desc = ColumnDesc {
        identity_start: 10,
        identity_step: -2,
        ..rg1.desc()
    };
    let rg1_rev_vals: Vec<i64> = vec![1, 2, 3, 4, 5];

    // Row group 2 (dict_id = 2002): rotated dictionary where code 0 is now "beta" instead of "alpha"!
    let rg2 = DictVarcharCol::new(
        vec![Some("beta".to_string()), Some("missing2".to_string())],
        vec![0, 1, 0, -1, 1, 0],
        2002,
    );
    let rg2_vals: Vec<i64> = vec![-10, 0, 10, 20, 30, 40];

    // Row group 3: `dict_len == 0`, all NULL (`-1`).
    let rg_empty_dict = DictVarcharCol::new(vec![], vec![-1, -1, -1], 3003);
    let rg_empty_vals: Vec<i64> = vec![5, 15, 25];

    // Non-zero probe_key_col = 1 (col 0 is LONG payload/residual, col 1 is DICT key!).
    let make_mat_rows = |col: &DictVarcharCol, phys: &[usize], vals: &[i64]| -> Vec<Row> {
        phys.iter()
            .zip(vals)
            .map(|(&p, &v)| vec![long(v), col.cell_at(p)])
            .collect()
    };

    let probe_batches: Vec<(Vec<ColumnDesc>, Vec<Row>, usize)> = vec![
        // Empty 0-row batch (`Mapping::Empty`)
        (vec![dense_long_desc(&[]), rg1.desc()], vec![], 0),
        // RG1 cold batch (Pass 1 -> Pass 2 -> Pass 3)
        (
            vec![dense_long_desc(&rg1_vals), rg1.desc()],
            make_mat_rows(&rg1, &(0..12).collect::<Vec<_>>(), &rg1_vals),
            12,
        ),
        // RG1 warm batch (100% cache hit in Pass 1!)
        (
            vec![dense_long_desc(&rg1_warm_vals), rg1_warm_desc],
            make_mat_rows(&rg1, &(2..10).collect::<Vec<_>>(), &rg1_warm_vals),
            8,
        ),
        // RG1 `Mapping::Index`
        (
            vec![dense_long_desc(&rg1_idx_vals), rg1_idx_desc],
            make_mat_rows(&rg1, &[11, 0, 6, 2, 5, 0, 1], &rg1_idx_vals),
            7,
        ),
        // RG1 `Mapping::Shared`
        (
            vec![dense_long_desc(&rg1_shared_vals), rg1_shared_desc],
            make_mat_rows(&rg1, &[0, 0, 0, 0], &rg1_shared_vals),
            4,
        ),
        // RG1 negative stride `Mapping::Run { start: 10, step: -2 }`
        (
            vec![dense_long_desc(&rg1_rev_vals), rg1_rev_desc],
            make_mat_rows(&rg1, &[10, 8, 6, 4, 2], &rg1_rev_vals),
            5,
        ),
        // RG2 rotated `dict_id`
        (
            vec![dense_long_desc(&rg2_vals), rg2.desc()],
            make_mat_rows(&rg2, &(0..6).collect::<Vec<_>>(), &rg2_vals),
            6,
        ),
        // RG3 `dict_len == 0` all-NULL batch
        (
            vec![dense_long_desc(&rg_empty_vals), rg_empty_dict.desc()],
            make_mat_rows(&rg_empty_dict, &[0, 1, 2], &rg_empty_vals),
            3,
        ),
    ];

    for build_mode in [0usize, 1, 2] {
        let build_rel = make_build(build_mode, &mut rng);
        for kind in ALL_KINDS {
            for is_null_equal in [false, true] {
                for with_residual in [false, true] {
                    check_dict_vs_materialized(
                        kind,
                        SqlType::VARCHAR,
                        is_null_equal,
                        with_residual,
                        false,
                        false,
                        false,
                        &probe_batches,
                        &build_rel,
                        1,
                        0,
                        &mut rng,
                    );
                }
                if matches!(kind, JoinKind::Pairs { .. }) {
                    // Counting join on VARCHAR (Index::Hashed)
                    check_dict_vs_materialized(
                        kind,
                        SqlType::VARCHAR,
                        is_null_equal,
                        false,
                        false,
                        true,
                        false,
                        &probe_batches,
                        &build_rel,
                        1,
                        0,
                        &mut rng,
                    );
                }
                if matches!(
                    kind,
                    JoinKind::Pairs { keeps_probe: true, keeps_build: false }
                ) {
                    // MARK join with & without residual
                    for with_residual in [false, true] {
                        check_dict_vs_materialized(
                            kind,
                            SqlType::VARCHAR,
                            is_null_equal,
                            with_residual,
                            true,
                            false,
                            false,
                            &probe_batches,
                            &build_rel,
                            1,
                            0,
                            &mut rng,
                        );
                    }
                }
                // `limit_tests()` with residual (exercises caller `Progress::Evaluate` + `resolve`)
                if matches!(
                    kind,
                    JoinKind::INNER
                        | JoinKind::Pairs { keeps_probe: true, keeps_build: false }
                        | JoinKind::Semi
                        | JoinKind::Anti
                ) {
                    check_dict_vs_materialized(
                        kind,
                        SqlType::VARCHAR,
                        is_null_equal,
                        true,
                        false,
                        false,
                        true,
                        &probe_batches,
                        &build_rel,
                        1,
                        0,
                        &mut rng,
                    );
                }
            }
        }
    }
}

#[test]
fn dict_join_fixed_width_int_set_ordered_hashed_and_double() {
    let mut rng = StdRng::seed_from_u64(0xD1C7_0002);

    // 1. Dense INT keys -> exercises `Index::Set` (for SEMI/ANTI/COUNT/RowUse::Repeated) AND
    //    `Index::Ordered` (for INNER/LEFT/RIGHT/FULL with output)!
    let dense_build = Relation::new(
        vec![SqlType::INT, SqlType::LONG],
        vec![
            vec![Some(10i32.to_le_bytes().to_vec()), long(100)],
            vec![Some(12i32.to_le_bytes().to_vec()), long(200)],
            vec![Some(15i32.to_le_bytes().to_vec()), long(300)],
            vec![Some(i32::MIN.to_le_bytes().to_vec()), long(400)], // SQL NULL
        ],
        1,
        &mut rng,
    );
    // Sparse INT keys -> exercises `Index::Hashed` for Word32!
    let sparse_build = Relation::new(
        vec![SqlType::INT, SqlType::LONG],
        vec![
            vec![Some(10i32.to_le_bytes().to_vec()), long(100)],
            vec![Some(10i32.to_le_bytes().to_vec()), long(150)],
            vec![Some(1_000_000_012i32.to_le_bytes().to_vec()), long(200)],
            vec![Some((-1_000_000_015i32).to_le_bytes().to_vec()), long(300)],
            vec![Some(i32::MIN.to_le_bytes().to_vec()), long(400)],
        ],
        2,
        &mut rng,
    );

    let int_dict = DictFixedCol::new(
        SqlType::INT,
        vec![10i32, 11, 12, 1_000_000_012, -1_000_000_015, i32::MIN],
        vec![0, 1, 2, -1, 0, 3, 4, 5, 2, 1, 0],
        4001,
    );
    let int_vals: Vec<i64> = (0..11).map(|i| i * 35).collect();
    let int_mat: Vec<Row> = int_dict
        .codes
        .iter()
        .zip(&int_vals)
        .map(|(&c, &v)| {
            let cell = if c < 0 {
                null_of(SqlType::INT)
            } else {
                Some(int_dict.aux[c as usize].to_le_bytes().to_vec())
            };
            vec![cell, long(v)]
        })
        .collect();
    let int_batches = vec![
        (
            vec![int_dict.desc(), dense_long_desc(&int_vals)],
            int_mat.clone(),
            11,
        ),
        // Second batch hits 100% cache!
        (
            vec![int_dict.desc(), dense_long_desc(&int_vals)],
            int_mat,
            11,
        ),
    ];

    for (idx_check, build_rel) in [(true, &dense_build), (false, &sparse_build)] {
        if idx_check {
            // Confirm `dense_build` actually creates `Index::Set` for SEMI!
            let tas = TestAllocatorState::new();
            let alloc = &tas.allocator();
            let keys = [KeyColumn {
                ty: SqlType::INT,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }];
            let spec = Arc::new_in(
                JoinSpec::new(
                    SpecParts {
                        kind: JoinKind::Semi,
                        keys: &keys,
                        stored: &[(0, SqlType::INT)],
                        output: &[],
                        deferred: None,
                        residual: None,
                        extension: Extension::ByKeys,
                        is_marked: false,
                        is_counting: false,
                        extremes: None,
                    },
                    alloc,
                )
                .unwrap(),
                alloc.clone(),
            );
            let b = build_table(&spec, build_rel, alloc, &mut rng).unwrap();
            assert!(matches!(b.table().unwrap().index, Index::Set(_)));
            drop((b, spec));
            assert_eq!(tas.rss_mem_used(), 0);
        }

        for kind in ALL_KINDS {
            for is_null_equal in [false, true] {
                for with_residual in [false, true] {
                    check_dict_vs_materialized(
                        kind,
                        SqlType::INT,
                        is_null_equal,
                        with_residual,
                        false,
                        false,
                        false,
                        &int_batches,
                        build_rel,
                        0,
                        1,
                        &mut rng,
                    );
                }
                if matches!(kind, JoinKind::Pairs { .. }) {
                    check_dict_vs_materialized(
                        kind,
                        SqlType::INT,
                        is_null_equal,
                        false,
                        false,
                        true,
                        false,
                        &int_batches,
                        build_rel,
                        0,
                        1,
                        &mut rng,
                    );
                }
                if matches!(
                    kind,
                    JoinKind::Pairs { keeps_probe: true, keeps_build: false }
                ) {
                    check_dict_vs_materialized(
                        kind,
                        SqlType::INT,
                        is_null_equal,
                        false,
                        true,
                        false,
                        false,
                        &int_batches,
                        build_rel,
                        0,
                        1,
                        &mut rng,
                    );
                }
            }
        }
    }

    // 2. DOUBLE DICT with +0.0 vs -0.0 and NaN (SQL NULL).
    let dbl_build = Relation::new(
        vec![SqlType::DOUBLE, SqlType::LONG],
        vec![
            vec![Some(0.0f64.to_le_bytes().to_vec()), long(1)],
            vec![Some((-0.0f64).to_le_bytes().to_vec()), long(2)],
            vec![Some(3.5f64.to_le_bytes().to_vec()), long(3)],
            vec![Some(f64::NAN.to_le_bytes().to_vec()), long(4)],
        ],
        3,
        &mut rng,
    );
    let dbl_dict = DictFixedCol::new(
        SqlType::DOUBLE,
        vec![0.0f64, -0.0f64, 3.5f64, 9.25f64, f64::NAN],
        vec![0, 1, 2, 3, 4, -1, 0, 1],
        4002,
    );
    let dbl_vals: Vec<i64> = vec![0, 1, 2, 3, 4, 5, 6, 7];
    let dbl_mat: Vec<Row> = dbl_dict
        .codes
        .iter()
        .zip(&dbl_vals)
        .map(|(&c, &v)| {
            let cell = if c < 0 {
                null_of(SqlType::DOUBLE)
            } else {
                Some(dbl_dict.aux[c as usize].to_le_bytes().to_vec())
            };
            vec![cell, long(v)]
        })
        .collect();
    let dbl_batches = vec![(
        vec![dbl_dict.desc(), dense_long_desc(&dbl_vals)],
        dbl_mat,
        8,
    )];
    for kind in [
        JoinKind::INNER,
        JoinKind::Pairs { keeps_probe: true, keeps_build: false },
        JoinKind::Semi,
        JoinKind::Anti,
    ] {
        for is_null_equal in [false, true] {
            check_dict_vs_materialized(
                kind,
                SqlType::DOUBLE,
                is_null_equal,
                false,
                false,
                false,
                false,
                &dbl_batches,
                &dbl_build,
                0,
                1,
                &mut rng,
            );
        }
    }
}

/// Constructs `count` distinct 128-bit UUIDs that ALL hash to the EXACT same 64-bit hash word!
fn colliding_uuid_words(count: u64) -> Vec<[u64; 2]> {
    let null = i64::MIN as u64;
    (0..count)
        .map(|n| {
            let first = null ^ n;
            [first, colliding(null, null, first)]
        })
        .collect()
}

#[test]
fn dict_join_forced_hash_collisions_probe_vs_build_and_build_side() {
    let mut rng = StdRng::seed_from_u64(0xD1C7_0003);
    let uuids = colliding_uuid_words(6);
    // uuids[0] is UUID NULL ([i64::MIN, i64::MIN]); uuids[1..6] are distinct non-NULL UUIDs with
    // the EXACT same 64-bit hash!
    let as_cell = |u: [u64; 2]| -> Cell { Some([u[0].to_le_bytes(), u[1].to_le_bytes()].concat()) };
    assert_eq!(as_cell(uuids[0]), null_of(SqlType::UUID));

    let probe_dict = DictFixedCol::new(
        SqlType::UUID,
        vec![uuids[1], uuids[2], uuids[3], uuids[4], uuids[5]],
        vec![0, 1, 2, 3, 4, -1, 0, 1, 2, 3],
        5001,
    );
    let probe_vals: Vec<i64> = (0..10).map(|i| i * 5).collect();
    let probe_mat: Vec<Row> = probe_dict
        .codes
        .iter()
        .zip(&probe_vals)
        .map(|(&c, &v)| {
            let cell = if c < 0 {
                null_of(SqlType::UUID)
            } else {
                as_cell(probe_dict.aux[c as usize])
            };
            vec![cell, long(v)]
        })
        .collect();
    let probe_batches = vec![
        (
            vec![probe_dict.desc(), dense_long_desc(&probe_vals)],
            probe_mat.clone(),
            10,
        ),
        // Second batch hits warmed cache!
        (
            vec![probe_dict.desc(), dense_long_desc(&probe_vals)],
            probe_mat,
            10,
        ),
    ];

    // Case A: Probe-vs-build collision (`table.has_collisions == false`):
    // Build table has ONLY `uuids[2]` (twice), while probe DICT has `uuids[1..=5]` and NULL, ALL
    // sharing the EXACT same 64-bit hash! Pass 2 `keys.compare` MUST reject `uuids[1, 3, 4, 5]`
    // and NULL and cache them as NO_MATCH / NOT_FOUND!
    let build_single_key = Relation::new(
        vec![SqlType::UUID, SqlType::LONG],
        vec![
            vec![as_cell(uuids[2]), long(10)],
            vec![as_cell(uuids[2]), long(30)],
        ],
        1,
        &mut rng,
    );

    // Case B: Build-side collision (`table.has_collisions == true`):
    // Build table has BOTH `uuids[2]` AND `uuids[4]` (and NULL `uuids[0]`), so `has_collisions`
    // is true and `ProbeDriver` MUST cleanly bypass the cache and compare every candidate pair!
    let build_colliding = Relation::new(
        vec![SqlType::UUID, SqlType::LONG],
        vec![
            vec![as_cell(uuids[0]), long(5)],
            vec![as_cell(uuids[2]), long(10)],
            vec![as_cell(uuids[2]), long(30)],
            vec![as_cell(uuids[4]), long(20)],
        ],
        2,
        &mut rng,
    );

    for (expect_collisions, build_rel) in [(false, &build_single_key), (true, &build_colliding)] {
        // Verify `table.has_collisions` matches our test expectation!
        {
            let tas = TestAllocatorState::new();
            let alloc = &tas.allocator();
            let keys = [KeyColumn {
                ty: SqlType::UUID,
                build: 0,
                probe: 0,
                is_null_equal: true,
            }];
            let spec = Arc::new_in(
                JoinSpec::new(
                    SpecParts {
                        kind: JoinKind::INNER,
                        keys: &keys,
                        stored: &[(0, SqlType::UUID), (1, SqlType::LONG)],
                        output: &[0, 1],
                        deferred: None,
                        residual: None,
                        extension: Extension::ByKeys,
                        is_marked: false,
                        is_counting: false,
                        extremes: None,
                    },
                    alloc,
                )
                .unwrap(),
                alloc.clone(),
            );
            let b = build_table(&spec, build_rel, alloc, &mut rng).unwrap();
            assert_eq!(b.table().unwrap().has_collisions, expect_collisions);
            drop((b, spec));
            assert_eq!(tas.rss_mem_used(), 0);
        }

        for kind in ALL_KINDS {
            for is_null_equal in [false, true] {
                for with_residual in [false, true] {
                    check_dict_vs_materialized(
                        kind,
                        SqlType::UUID,
                        is_null_equal,
                        with_residual,
                        false,
                        false,
                        false,
                        &probe_batches,
                        build_rel,
                        0,
                        1,
                        &mut rng,
                    );
                }
            }
        }
    }
}

#[test]
fn dict_join_build_replacement_renew_oversized_and_hostile_inputs() {
    let mut rng = StdRng::seed_from_u64(0xD1C7_0004);
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    let keys = [KeyColumn {
        ty: SqlType::VARCHAR,
        build: 0,
        probe: 0,
        is_null_equal: false,
    }];
    let spec = Arc::new_in(
        JoinSpec::new(
            SpecParts {
                kind: JoinKind::Pairs { keeps_probe: true, keeps_build: false },
                keys: &keys,
                stored: &[(0, SqlType::VARCHAR), (1, SqlType::LONG)],
                output: &[1],
                deferred: None,
                residual: None,
                extension: Extension::ByKeys,
                is_marked: true,
                is_counting: false,
                extremes: None,
            },
            alloc,
        )
        .unwrap(),
        alloc.clone(),
    );

    let rg = DictVarcharCol::new(
        vec![Some("k0".to_string()), Some("k1".to_string())],
        vec![0, 1, 0, -1],
        6001,
    );
    let p_vals = [10i64, 20, 30, 40];
    let descs = [rg.desc(), dense_long_desc(&p_vals)];

    // 1. Same `ProbeDriver` and SAME `dict_id = 6001` probed against Build #1, then Build #2
    //    (distinct table), then renewed Build #2, then after `ProbeDriver::renew`!
    let b1_rel = Relation::new(
        vec![SqlType::VARCHAR, SqlType::LONG],
        vec![vec![Some(b"k0".to_vec()), long(111)]],
        1,
        &mut rng,
    );
    let b2_rel = Relation::new(
        vec![SqlType::VARCHAR, SqlType::LONG],
        vec![
            vec![Some(b"k0".to_vec()), long(222)],
            vec![Some(b"k1".to_vec()), long(333)],
        ],
        2,
        &mut rng,
    );
    let mut b1 = build_table(&spec, &b1_rel, alloc, &mut rng).unwrap();
    let b2 = build_table(&spec, &b2_rel, alloc, &mut rng).unwrap();
    let mut driver = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();

    // Probe Build #1 (k0 -> 111, k1 -> NULL).
    let r1 = probe_one_batch(&mut driver, &b1, &descs, 4, None, None, usize::MAX, alloc).unwrap();
    assert_eq!(
        r1.iter()
            .map(|r| (r[2].clone(), r[3].clone()))
            .collect::<Vec<_>>(),
        vec![
            (long(111), Some(vec![1])),
            (long(i64::MIN), Some(vec![0])),
            (long(111), Some(vec![1])),
            (long(i64::MIN), Some(vec![0])),
        ]
    );

    // Probe Build #2 with SAME driver and SAME `dict_id = 6001` -> MUST invalidate old addresses!
    let r2 = probe_one_batch(&mut driver, &b2, &descs, 4, None, None, usize::MAX, alloc).unwrap();
    assert_eq!(
        r2.iter()
            .map(|r| (r[2].clone(), r[3].clone()))
            .collect::<Vec<_>>(),
        vec![
            (long(222), Some(vec![1])),
            (long(333), Some(vec![1])),
            (long(222), Some(vec![1])),
            (long(i64::MIN), Some(vec![0])),
        ]
    );

    // Renew Build #1 with different data (`k1 -> 444`), drop `b2`, probe renewed `b1` with SAME
    // `dict_id = 6001`!
    drop(b2);
    let mut excess = Excess::new(usize::MAX);
    b1.renew(0, &mut excess).unwrap();
    let mut bd = BuildDriver::new(Arc::clone(&spec), alloc).unwrap();
    let b3_rel = Relation::new(
        vec![SqlType::VARCHAR, SqlType::LONG],
        vec![vec![Some(b"k1".to_vec()), long(444)]],
        3,
        &mut rng,
    );
    let b3_batch = b3_rel.batch(&b3_rel.rows, &mut rng);
    unsafe {
        assert!(bd
            .push(b1.partitioning(), &b3_batch.descs, 1, &[0, 0])
            .unwrap());
        b1.finish(&mut bd).unwrap();
        assert_eq!(b1.next_round(&[0, 0], 1).unwrap(), 0);
    }
    b3_batch.end();
    let r3 = probe_one_batch(&mut driver, &b1, &descs, 4, None, None, usize::MAX, alloc).unwrap();
    assert_eq!(
        r3.iter()
            .map(|r| (r[2].clone(), r[3].clone()))
            .collect::<Vec<_>>(),
        vec![
            (long(i64::MIN), Some(vec![0])),
            (long(444), Some(vec![1])),
            (long(i64::MIN), Some(vec![0])),
            (long(i64::MIN), Some(vec![0])),
        ]
    );

    // 2. Oversized dictionary (`MAX_DICT_CACHE_ENTRIES + 1`) cleanly falls back!
    let big_len = MAX_DICT_CACHE_ENTRIES as usize + 1;
    let s0 = "k1";
    let s1 = "nope";
    let mut big_aux = vec![
        [
            ((s1.len() as u64) << 4) | VARCHAR_ASCII | 1,
            s1.as_ptr() as u64
        ];
        big_len
    ];
    big_aux[big_len - 1] = [
        ((s0.len() as u64) << 4) | VARCHAR_ASCII | 1,
        s0.as_ptr() as u64,
    ];
    let big_codes = [0i32, (big_len - 1) as i32, -1];
    let big_desc = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::VARCHAR.code(),
        data: big_codes.as_ptr() as u64,
        data_size: (big_codes.len() * 4) as u64,
        aux: big_aux.as_ptr() as u64,
        aux_size: (big_aux.len() * 16) as u64,
        identity_step: 1,
        symbols: 6002,
        ..ColumnDesc::default()
    };
    let big_vals = [1i64, 2, 3];
    let r_big = probe_one_batch(
        &mut driver,
        &b1,
        &[big_desc, dense_long_desc(&big_vals)],
        3,
        None,
        None,
        usize::MAX,
        alloc,
    )
    .unwrap();
    assert_eq!(
        r_big
            .iter()
            .map(|r| (r[2].clone(), r[3].clone()))
            .collect::<Vec<_>>(),
        vec![
            (long(i64::MIN), Some(vec![0])),
            (long(444), Some(vec![1])),
            (long(i64::MIN), Some(vec![0])),
        ]
    );

    // 3. Hostile inputs: out-of-range codes (`dict_len`, `-2`, `i32::MIN`, `i32::MAX`),
    //    `dict_id == 0`, misaligned `aux_size`, null `aux`, and malformed `VarcharSlice` entry.
    //    Every single one must return `Err` without panic or leak, leave `driver` at
    //    `Stage::Idle`, roll back `PENDING` slots cleanly, and recover immediately on a valid
    //    batch with the EXACT SAME `dict_id`!
    let mut idle_out = RowBatch::new(alloc);
    // Renewed `b1` contains only `k1 -> 444`. Put `"k1"` at `code 0` so `[0, bad_code, 1]` marks
    // `code 0` PENDING before failing; same-`dict_id` recovery then MUST match `code 0 -> 444`.
    let good_7001 = DictVarcharCol::new(
        vec![Some("k1".to_string()), Some("k0".to_string())],
        vec![0, 1, 0],
        7001,
    );
    for bad_code in [2i32, -2, i32::MIN, i32::MAX] {
        let bad_rg = DictVarcharCol::new(
            vec![Some("k1".to_string()), Some("k0".to_string())],
            vec![0, bad_code, 1],
            7001,
        );
        let v3 = [1i64, 2, 3];
        let err = unsafe { driver.begin(&b1, &[bad_rg.desc(), dense_long_desc(&v3)], 3) };
        assert!(err.is_err(), "expected Err for bad_code={bad_code}");
        // Failed `begin` must leave `driver` in `Stage::Idle`.
        assert_eq!(
            unsafe { driver.next(&b1, None, usize::MAX, &mut idle_out) }.unwrap(),
            Progress::NeedsInput
        );
        // Immediately probe a valid batch with the EXACT SAME `dict_id = 7001` (and same
        // `dict_len` / `aux_size`) so `code 0` MUST have been rolled back from `A_PENDING`!
        let recovered = probe_one_batch(
            &mut driver,
            &b1,
            &[good_7001.desc(), dense_long_desc(&v3)],
            3,
            None,
            None,
            usize::MAX,
            alloc,
        )
        .unwrap();
        assert_eq!(
            recovered
                .iter()
                .map(|r| (r[2].clone(), r[3].clone()))
                .collect::<Vec<_>>(),
            vec![
                (long(444), Some(vec![1])),
                (long(i64::MIN), Some(vec![0])),
                (long(444), Some(vec![1])),
            ]
        );
    }
    // `dict_id == 0`
    {
        let zero_id = ColumnDesc { symbols: 0, ..rg.desc() };
        assert!(unsafe { driver.begin(&b1, &[zero_id, dense_long_desc(&p_vals)], 4) }.is_err());
        assert_eq!(
            unsafe { driver.next(&b1, None, usize::MAX, &mut idle_out) }.unwrap(),
            Progress::NeedsInput
        );
    }
    // Misaligned `aux_size` (not multiple of 16)
    {
        let bad_aux = ColumnDesc { aux_size: 17, ..rg.desc() };
        assert!(unsafe { driver.begin(&b1, &[bad_aux, dense_long_desc(&p_vals)], 4) }.is_err());
        assert_eq!(
            unsafe { driver.next(&b1, None, usize::MAX, &mut idle_out) }.unwrap(),
            Progress::NeedsInput
        );
    }
    // Null `aux` with `dict_len > 0`
    {
        let null_aux = ColumnDesc { aux: 0, ..rg.desc() };
        assert!(unsafe { driver.begin(&b1, &[null_aux, dense_long_desc(&p_vals)], 4) }.is_err());
        assert_eq!(
            unsafe { driver.next(&b1, None, usize::MAX, &mut idle_out) }.unwrap(),
            Progress::NeedsInput
        );
    }
    // Malformed `VarcharSlice` entry in `aux` (non-zero length with null data ptr) on `dict_id = 7002`
    {
        let bad_aux: [[u64; 2]; 2] = [
            [((2u64) << 4) | VARCHAR_ASCII | 1, b"k1".as_ptr() as u64],
            [((5u64) << 4) | VARCHAR_ASCII | 1, 0], // invalid: len=5, ptr=0!
        ];
        let bad_codes = [0i32, 1];
        let bad_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: bad_codes.as_ptr() as u64,
            data_size: 8,
            aux: bad_aux.as_ptr() as u64,
            aux_size: 32,
            identity_step: 1,
            symbols: 7002,
            ..ColumnDesc::default()
        };
        let v2 = [1i64, 2];
        assert!(unsafe { driver.begin(&b1, &[bad_desc, dense_long_desc(&v2)], 2) }.is_err());
        assert_eq!(
            unsafe { driver.next(&b1, None, usize::MAX, &mut idle_out) }.unwrap(),
            Progress::NeedsInput
        );
        // Immediately probe a valid batch with the EXACT SAME `dict_id = 7002` and `aux_size = 32`:
        // Pass 2 error rollback must have restored both `code 0` and `code 1` from `PENDING`.
        let good_7002 = DictVarcharCol::new(
            vec![Some("k1".to_string()), Some("k0".to_string())],
            vec![0, 1],
            7002,
        );
        let recovered = probe_one_batch(
            &mut driver,
            &b1,
            &[good_7002.desc(), dense_long_desc(&v2)],
            2,
            None,
            None,
            usize::MAX,
            alloc,
        )
        .unwrap();
        assert_eq!(
            recovered
                .iter()
                .map(|r| (r[2].clone(), r[3].clone()))
                .collect::<Vec<_>>(),
            vec![(long(444), Some(vec![1])), (long(i64::MIN), Some(vec![0])),]
        );
    }

    // Driver MUST still work cleanly on valid batches after hostile errors and after `renew`!
    let r_after =
        probe_one_batch(&mut driver, &b1, &descs, 4, None, None, usize::MAX, alloc).unwrap();
    assert_eq!(r_after, r3);
    driver.renew(&mut Excess::new(usize::MAX));
    let r_renewed =
        probe_one_batch(&mut driver, &b1, &descs, 4, None, None, usize::MAX, alloc).unwrap();
    assert_eq!(r_renewed, r3);

    drop((idle_out, driver, bd, b1, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn dict_join_wide_linked_deferred_and_oom_breach_everywhere() {
    let mut rng = StdRng::seed_from_u64(0xD1C7_0005);

    // 1. Wide linked build rows (`spec.is_linked()`) + deferred `NumberedReader` with DICT probe.
    {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let mut build_types = vec![SqlType::VARCHAR];
        for _ in 0..18 {
            build_types.push(SqlType::LONG);
        }
        let build_rows: Vec<Row> = (0..10)
            .map(|i| {
                let mut row = Vec::with_capacity(19);
                row.push(Some(format!("key_{i}").into_bytes()));
                for c in 1..19 {
                    row.push(long((i * 100 + c) as i64));
                }
                row
            })
            .collect();
        let build_rel = Relation::new(build_types.clone(), build_rows, 1, &mut rng);
        let keys = [KeyColumn {
            ty: SqlType::VARCHAR,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }];
        let stored: Vec<(u32, SqlType)> = build_types
            .iter()
            .enumerate()
            .map(|(i, &ty)| (i as u32, ty))
            .collect();
        let spec = Arc::new_in(
            JoinSpec::new(
                SpecParts {
                    kind: JoinKind::Pairs { keeps_probe: true, keeps_build: false },
                    keys: &keys,
                    stored: &stored,
                    output: &[1, 2],
                    deferred: Some(Deferred { columns: &[17, 18], numbers_near_keys: true }),
                    residual: None,
                    extension: Extension::ByKeys,
                    is_marked: false,
                    is_counting: false,
                    extremes: None,
                },
                alloc,
            )
            .unwrap(),
            alloc.clone(),
        );
        assert!(spec.is_linked());
        let build = build_table(&spec, &build_rel, alloc, &mut rng).unwrap();
        assert!(build.row_numbers().unwrap().is_some());
        let rg = DictVarcharCol::new(
            vec![
                Some("key_0".to_string()),
                Some("key_7".to_string()),
                Some("absent".to_string()),
            ],
            vec![0, 2, 1, 0, -1],
            8001,
        );
        let p_vals = [1i64, 2, 3, 4, 5];
        let mut driver = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
        let mut out = RowBatch::new(alloc);
        let mut reader = NumberedReader::new(Arc::clone(&spec), &[1, 2, 17, 18], alloc).unwrap();
        unsafe {
            driver
                .begin(&build, &[rg.desc(), dense_long_desc(&p_vals)], 5)
                .unwrap();
            let p = driver.next(&build, None, usize::MAX, &mut out).unwrap();
            assert_eq!(p, Progress::NeedsInput);
            assert_eq!(out.rows(), 5);
            // Deferred row number column is at index 2 (probe) + 2 (output) + 2 (deferred) = 6.
            reader.read(&build, &mut out, 6).unwrap();
        }
        let rows = read(out.columns(), out.rows());
        // Last 4 columns are `reader.read` outputs `[col1, col2, col17, col18]`.
        let n = rows[0].len();
        assert_eq!(rows[0][n - 1], long(18)); // key_0 -> 0*100 + 18
        assert_eq!(rows[1][n - 1], long(i64::MIN)); // absent -> NULL
        assert_eq!(rows[2][n - 1], long(718)); // key_7 -> 7*100 + 18
        assert_eq!(rows[3][n - 1], long(18)); // key_0 -> 18
        assert_eq!(rows[4][n - 1], long(i64::MIN)); // NULL -> NULL

        drop((reader, out, driver, build, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 2. `breach_everywhere` OOM injection across Presence (`Semi`/`Anti`/`Count`) and Address
    //    (`INNER`/`LEFT`/`FULL` with & without residual, multi-RG rotation), asserting 0 leaks!
    let build_rel = Relation::new(
        vec![SqlType::VARCHAR, SqlType::LONG],
        vec![
            vec![Some(b"a".to_vec()), long(10)],
            vec![Some(b"a".to_vec()), long(20)],
            vec![Some(b"b".to_vec()), long(30)],
            vec![None, long(40)],
        ],
        10,
        &mut rng,
    );
    let rg1 = DictVarcharCol::new(
        vec![
            Some("a".to_string()),
            Some("b".to_string()),
            Some("c".to_string()),
        ],
        vec![0, 2, 1, -1, 0, 1, 2],
        9001,
    );
    let rg2 = DictVarcharCol::new(
        vec![Some("b".to_string()), Some("d".to_string())],
        vec![0, 1, -1, 0],
        9002,
    );
    let v1 = [15i64, 5, 25, 35, 12, 22, 32];
    let v2 = [25i64, 15, 35, 5];

    for (kind, with_residual, is_null_equal) in [
        (JoinKind::Semi, false, false),
        (JoinKind::Anti, false, true),
        (JoinKind::INNER, false, false),
        (
            JoinKind::Pairs { keeps_probe: true, keeps_build: true },
            false,
            true,
        ),
        (
            JoinKind::Pairs { keeps_probe: true, keeps_build: false },
            true,
            false,
        ),
    ] {
        breach_everywhere(|tas| {
            let alloc = &tas.allocator();
            let mut r = StdRng::seed_from_u64(0xD1C7_0006);
            let is_filter = matches!(kind, JoinKind::Semi | JoinKind::Anti);
            let keys = [KeyColumn {
                ty: SqlType::VARCHAR,
                build: 0,
                probe: 0,
                is_null_equal,
            }];
            let stored = [(0u32, SqlType::VARCHAR), (1u32, SqlType::LONG)];
            let output: &[u32] = if is_filter { &[] } else { &[0, 1] };
            let res_cols = [PairColumn::Probe(1), PairColumn::Build(1)];
            let residual = with_residual.then(|| Residual::new(Some(1), Some(1), 0));
            let spec = Arc::try_new_in(
                JoinSpec::new(
                    SpecParts {
                        kind,
                        keys: &keys,
                        stored: &stored,
                        output,
                        deferred: None,
                        residual: with_residual.then_some(&res_cols),
                        extension: Extension::ByKeys,
                        is_marked: false,
                        is_counting: false,
                        extremes: None,
                    },
                    alloc,
                )?,
                alloc.clone(),
            )?;
            let build = build_table(&spec, &build_rel, alloc, &mut r)?;
            let mut driver = ProbeDriver::new(Arc::clone(&spec), alloc)?;
            // RG1 cold, RG1 warm, RG2 rotated!
            probe_one_batch(
                &mut driver,
                &build,
                &[rg1.desc(), dense_long_desc(&v1)],
                7,
                residual,
                None,
                usize::MAX,
                alloc,
            )?;
            probe_one_batch(
                &mut driver,
                &build,
                &[rg1.desc(), dense_long_desc(&v1)],
                7,
                residual,
                None,
                usize::MAX,
                alloc,
            )?;
            probe_one_batch(
                &mut driver,
                &build,
                &[rg2.desc(), dense_long_desc(&v2)],
                4,
                residual,
                None,
                usize::MAX,
                alloc,
            )?;
            if kind.marks_build() {
                drain_build_reader(
                    &spec,
                    &build,
                    &[SqlType::VARCHAR, SqlType::LONG],
                    false,
                    alloc,
                )?;
            }
            driver.renew(&mut Excess::new(usize::MAX));
            Ok(())
        });
    }
}

#[test]
fn dict_join_cold_mappings_pass3_and_pending_rollback() {
    let mut rng = StdRng::seed_from_u64(0xD1C7_0007);

    // 1. Cold misses (fresh `dict_id` per mapping!) -> Pass 2 -> Pass 3 gather for
    //    `Mapping::Shared` (matching non-null, absent non-null, and `-1`), `Mapping::Index`,
    //    and `Mapping::Run { step: -2 }` across BOTH `CacheMode::Presence` (SEMI/ANTI,
    //    COUNT over `Index::Set`, `RowUse::Repeated` heads over `Index::Set`) and
    //    `CacheMode::Address` (INNER/LEFT/RIGHT/FULL).
    let v_build = Relation::new(
        vec![SqlType::VARCHAR, SqlType::LONG],
        vec![
            vec![Some(b"hit".to_vec()), long(10)],
            vec![Some(b"hit".to_vec()), long(20)],
            vec![Some(b"two".to_vec()), long(30)],
            vec![None, long(40)],
        ],
        10,
        &mut rng,
    );
    let make_v_rg = |id: u64| {
        DictVarcharCol::new(
            vec![
                Some("hit".to_string()),
                Some("miss".to_string()),
                Some("two".to_string()),
            ],
            // physical: 0->hit, 1->miss, 2->-1, 3->two, 4->hit, 5->miss, 6->-1, 7->two, 8->hit
            vec![0, 1, -1, 2, 0, 1, -1, 2, 0],
            id,
        )
    };
    let v_rg_s_hit = make_v_rg(11_001);
    let v_rg_s_miss = make_v_rg(11_002);
    let v_rg_s_null = make_v_rg(11_003);
    let v_rg_idx = make_v_rg(11_004);
    let v_rg_rev = make_v_rg(11_005);

    let vals4 = [1i64, 2, 3, 4];
    let vals5 = [5i64, 6, 7, 8, 9];
    let vals6 = [10i64, 11, 12, 13, 14, 15];
    let idx6: [i32; 6] = [3, 2, 0, 1, 3, 2];

    let v_mat = |col: &DictVarcharCol, phys: &[usize], vals: &[i64]| -> Vec<Row> {
        phys.iter()
            .zip(vals)
            .map(|(&p, &v)| vec![col.cell_at(p), long(v)])
            .collect()
    };

    let cold_v_batches: Vec<(Vec<ColumnDesc>, Vec<Row>, usize)> = vec![
        // Cold `Mapping::Shared` non-null hit (fresh dict_id 11_001)
        (
            vec![
                ColumnDesc {
                    identity_start: 0,
                    identity_step: 0,
                    ..v_rg_s_hit.desc()
                },
                dense_long_desc(&vals4),
            ],
            v_mat(&v_rg_s_hit, &[0, 0, 0, 0], &vals4),
            4,
        ),
        // Cold `Mapping::Shared` non-null miss (fresh dict_id 11_002)
        (
            vec![
                ColumnDesc {
                    identity_start: 1,
                    identity_step: 0,
                    ..v_rg_s_miss.desc()
                },
                dense_long_desc(&vals4),
            ],
            v_mat(&v_rg_s_miss, &[1, 1, 1, 1], &vals4),
            4,
        ),
        // Cold `Mapping::Shared` NULL `-1` (fresh dict_id 11_003)
        (
            vec![
                ColumnDesc {
                    identity_start: 2,
                    identity_step: 0,
                    ..v_rg_s_null.desc()
                },
                dense_long_desc(&vals4),
            ],
            v_mat(&v_rg_s_null, &[2, 2, 2, 2], &vals4),
            4,
        ),
        // Cold `Mapping::Index` (fresh dict_id 11_004)
        (
            vec![
                ColumnDesc { index: idx6.as_ptr() as u64, ..v_rg_idx.desc() },
                dense_long_desc(&vals6),
            ],
            v_mat(&v_rg_idx, &[3, 2, 0, 1, 3, 2], &vals6),
            6,
        ),
        // Cold `Mapping::Run { start: 8, step: -2 }` (fresh dict_id 11_005)
        (
            vec![
                ColumnDesc {
                    identity_start: 8,
                    identity_step: -2,
                    ..v_rg_rev.desc()
                },
                dense_long_desc(&vals5),
            ],
            v_mat(&v_rg_rev, &[8, 6, 4, 2, 0], &vals5),
            5,
        ),
    ];

    for kind in [
        JoinKind::INNER,
        JoinKind::Pairs { keeps_probe: true, keeps_build: false },
        JoinKind::Semi,
        JoinKind::Anti,
    ] {
        for is_null_equal in [false, true] {
            check_dict_vs_materialized(
                kind,
                SqlType::VARCHAR,
                is_null_equal,
                false,
                false,
                false,
                false,
                &cold_v_batches,
                &v_build,
                0,
                1,
                &mut rng,
            );
        }
    }

    // Also cover `CacheMode::Presence` over `Index::Set` (COUNT + `RowUse::Repeated` heads!)
    // for all 5 cold mappings!
    let set_build = Relation::new(
        vec![SqlType::INT],
        vec![
            vec![Some(10i32.to_le_bytes().to_vec())],
            vec![Some(12i32.to_le_bytes().to_vec())],
            vec![Some(i32::MIN.to_le_bytes().to_vec())],
        ],
        1,
        &mut rng,
    );
    let make_i_rg = |id: u64| {
        DictFixedCol::new(
            SqlType::INT,
            vec![10i32, 11, 12],
            vec![0, 1, -1, 2, 0, 1, -1, 2, 0],
            id,
        )
    };
    let i_rg_s_hit = make_i_rg(12_001);
    let i_rg_s_miss = make_i_rg(12_002);
    let i_rg_s_null = make_i_rg(12_003);
    let i_rg_idx = make_i_rg(12_004);
    let i_rg_rev = make_i_rg(12_005);
    let i_mat = |col: &DictFixedCol<i32>, phys: &[usize]| -> Vec<Row> {
        phys.iter()
            .map(|&p| {
                let c = col.codes[p];
                let cell = if c < 0 {
                    null_of(SqlType::INT)
                } else {
                    Some(col.aux[c as usize].to_le_bytes().to_vec())
                };
                vec![cell]
            })
            .collect()
    };
    let cold_i_batches: Vec<(Vec<ColumnDesc>, Vec<Row>, usize)> = vec![
        (
            vec![ColumnDesc {
                identity_start: 0,
                identity_step: 0,
                ..i_rg_s_hit.desc()
            }],
            i_mat(&i_rg_s_hit, &[0, 0, 0, 0]),
            4,
        ),
        (
            vec![ColumnDesc {
                identity_start: 1,
                identity_step: 0,
                ..i_rg_s_miss.desc()
            }],
            i_mat(&i_rg_s_miss, &[1, 1, 1, 1]),
            4,
        ),
        (
            vec![ColumnDesc {
                identity_start: 2,
                identity_step: 0,
                ..i_rg_s_null.desc()
            }],
            i_mat(&i_rg_s_null, &[2, 2, 2, 2]),
            4,
        ),
        (
            vec![ColumnDesc { index: idx6.as_ptr() as u64, ..i_rg_idx.desc() }],
            i_mat(&i_rg_idx, &[3, 2, 0, 1, 3, 2]),
            6,
        ),
        (
            vec![ColumnDesc {
                identity_start: 8,
                identity_step: -2,
                ..i_rg_rev.desc()
            }],
            i_mat(&i_rg_rev, &[8, 6, 4, 2, 0]),
            5,
        ),
    ];
    for (kind, is_counting, is_marked) in [
        (JoinKind::INNER, true, false),
        (
            JoinKind::Pairs { keeps_probe: true, keeps_build: false },
            true,
            false,
        ),
        (JoinKind::INNER, false, false),
        (
            JoinKind::Pairs { keeps_probe: true, keeps_build: false },
            false,
            false,
        ),
        (
            JoinKind::Pairs { keeps_probe: true, keeps_build: false },
            false,
            true,
        ),
    ] {
        for is_null_equal in [false, true] {
            let tas = TestAllocatorState::new();
            let alloc = &tas.allocator();
            let keys = [KeyColumn {
                ty: SqlType::INT,
                build: 0,
                probe: 0,
                is_null_equal,
            }];
            let spec = Arc::new_in(
                JoinSpec::new(
                    SpecParts {
                        kind,
                        keys: &keys,
                        stored: &[(0, SqlType::INT)],
                        output: &[],
                        deferred: None,
                        residual: None,
                        extension: Extension::ByKeys,
                        is_marked,
                        is_counting,
                        extremes: None,
                    },
                    alloc,
                )
                .unwrap(),
                alloc.clone(),
            );
            let build = build_table(&spec, &set_build, alloc, &mut rng).unwrap();
            assert!(matches!(build.table().unwrap().index, Index::Set(_)));
            let mut d_dict = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
            let mut d_mat = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
            let mut c_dict = 0u64;
            let mut c_mat = 0u64;
            let mut r_dict = vec![];
            let mut r_mat = vec![];
            let probe_rel = Relation::new(vec![SqlType::INT], vec![], 1, &mut rng);
            for (descs, mat_rows, n) in &cold_i_batches {
                r_dict.extend(
                    probe_one_batch(
                        &mut d_dict,
                        &build,
                        descs,
                        *n,
                        None,
                        None,
                        usize::MAX,
                        alloc,
                    )
                    .unwrap(),
                );
                if is_counting {
                    c_dict += d_dict.take_count();
                }
                let mat = probe_rel.batch(mat_rows, &mut rng);
                r_mat.extend(
                    probe_one_batch(
                        &mut d_mat,
                        &build,
                        &mat.descs,
                        *n,
                        None,
                        None,
                        usize::MAX,
                        alloc,
                    )
                    .unwrap(),
                );
                if is_counting {
                    c_mat += d_mat.take_count();
                }
                mat.end();
            }
            assert_eq!(r_dict, r_mat);
            assert_eq!(c_dict, c_mat);
            drop((d_dict, d_mat, build, spec));
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }

    // 2. Invalid-code `PENDING` rollback + `Stage::Idle` + same-`dict_id` immediate recovery
    //    for `Mapping::Shared`, `Mapping::Index`, and `Mapping::Run { step: -2 }` under BOTH
    //    `CacheMode::Presence` (`Semi`) and `CacheMode::Address` (`INNER`).
    for kind in [JoinKind::Semi, JoinKind::INNER] {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let keys = [KeyColumn {
            ty: SqlType::VARCHAR,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }];
        let output: &[u32] = if kind == JoinKind::Semi { &[] } else { &[1] };
        let spec = Arc::new_in(
            JoinSpec::new(
                SpecParts {
                    kind,
                    keys: &keys,
                    stored: &[(0, SqlType::VARCHAR), (1, SqlType::LONG)],
                    output,
                    deferred: None,
                    residual: None,
                    extension: Extension::ByKeys,
                    is_marked: false,
                    is_counting: false,
                    extremes: None,
                },
                alloc,
            )
            .unwrap(),
            alloc.clone(),
        );
        let build = build_table(&spec, &v_build, alloc, &mut rng).unwrap();
        let mut driver = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
        let mut idle_out = RowBatch::new(alloc);

        // (a) `Mapping::Shared` bad code -> same dict_id recovery
        {
            let bad = DictVarcharCol::new(
                vec![Some("hit".to_string()), Some("two".to_string())],
                vec![9],
                13_001,
            );
            let bad_desc = ColumnDesc { identity_start: 0, identity_step: 0, ..bad.desc() };
            let v3 = [1i64, 2, 3];
            assert!(unsafe { driver.begin(&build, &[bad_desc, dense_long_desc(&v3)], 3) }.is_err());
            assert_eq!(
                unsafe { driver.next(&build, None, usize::MAX, &mut idle_out) }.unwrap(),
                Progress::NeedsInput
            );
            let good = DictVarcharCol::new(
                vec![Some("hit".to_string()), Some("two".to_string())],
                vec![0],
                13_001,
            );
            let good_desc = ColumnDesc { identity_start: 0, identity_step: 0, ..good.desc() };
            let rows = probe_one_batch(
                &mut driver,
                &build,
                &[good_desc, dense_long_desc(&v3)],
                3,
                None,
                None,
                usize::MAX,
                alloc,
            )
            .unwrap();
            assert_eq!(rows.len(), if kind == JoinKind::Semi { 3 } else { 6 });
        }

        // (b) `Mapping::Index` marks code 0 PENDING then hits bad code 7 -> same dict_id recovery
        {
            let bad = DictVarcharCol::new(
                vec![Some("hit".to_string()), Some("two".to_string())],
                vec![0, 7, 1],
                13_002,
            );
            let idx = [0i32, 1, 2];
            let bad_desc = ColumnDesc { index: idx.as_ptr() as u64, ..bad.desc() };
            let v3 = [1i64, 2, 3];
            assert!(unsafe { driver.begin(&build, &[bad_desc, dense_long_desc(&v3)], 3) }.is_err());
            assert_eq!(
                unsafe { driver.next(&build, None, usize::MAX, &mut idle_out) }.unwrap(),
                Progress::NeedsInput
            );
            let good = DictVarcharCol::new(
                vec![Some("hit".to_string()), Some("two".to_string())],
                vec![0, 1, 0],
                13_002,
            );
            let good_desc = ColumnDesc { index: idx.as_ptr() as u64, ..good.desc() };
            let rows = probe_one_batch(
                &mut driver,
                &build,
                &[good_desc, dense_long_desc(&v3)],
                3,
                None,
                None,
                usize::MAX,
                alloc,
            )
            .unwrap();
            // hit (2 build rows), two (1), hit (2) -> 5 rows for INNER; 3 for SEMI
            assert_eq!(rows.len(), if kind == JoinKind::Semi { 3 } else { 5 });
        }

        // (c) `Mapping::Run { start: 4, step: -2 }` marks code 0 PENDING at phys=4, then hits -5 at phys=2
        {
            let bad = DictVarcharCol::new(
                vec![Some("hit".to_string()), Some("two".to_string())],
                vec![1, 0, -5, 0, 0],
                13_003,
            );
            let bad_desc = ColumnDesc { identity_start: 4, identity_step: -2, ..bad.desc() };
            let v3 = [1i64, 2, 3];
            assert!(unsafe { driver.begin(&build, &[bad_desc, dense_long_desc(&v3)], 3) }.is_err());
            assert_eq!(
                unsafe { driver.next(&build, None, usize::MAX, &mut idle_out) }.unwrap(),
                Progress::NeedsInput
            );
            let good = DictVarcharCol::new(
                vec![Some("hit".to_string()), Some("two".to_string())],
                vec![1, 0, 1, 0, 0],
                13_003,
            );
            let good_desc = ColumnDesc {
                identity_start: 4,
                identity_step: -2,
                ..good.desc()
            };
            let rows = probe_one_batch(
                &mut driver,
                &build,
                &[good_desc, dense_long_desc(&v3)],
                3,
                None,
                None,
                usize::MAX,
                alloc,
            )
            .unwrap();
            // phys 4 -> hit (2), phys 2 -> two (1), phys 0 -> two (1) -> 4 for INNER; 3 for SEMI
            assert_eq!(rows.len(), if kind == JoinKind::Semi { 3 } else { 4 });
        }

        drop((idle_out, driver, build, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn dict_join_non_nullable_types_code_minus_one_matches_zero() {
    let mut rng = StdRng::seed_from_u64(0xD1C7_0008);

    // BOOLEAN, BYTE, and SHORT have no SQL NULL: `code == -1` decodes to zero (`false`/`0i8`/`0i16`)
    // and MUST match build key `0` even when `is_null_equal == false`!
    macro_rules! check_non_nullable {
        ($ty:expr, $zero:expr, $build_keys:expr, $aux:expr, $codes:expr, $dict_id:expr) => {{
            let build_rows: Vec<Row> = $build_keys
                .iter()
                .enumerate()
                .map(|(i, &k)| vec![Some(k.to_le_bytes().to_vec()), long((i as i64 + 1) * 10)])
                .collect();
            let build_rel = Relation::new(vec![$ty, SqlType::LONG], build_rows, 2, &mut rng);
            let dict = DictFixedCol::new($ty, $aux, $codes, $dict_id);
            let vals: Vec<i64> = (0..dict.codes.len()).map(|i| i as i64 * 5).collect();
            let mat: Vec<Row> = dict
                .codes
                .iter()
                .zip(&vals)
                .map(|(&c, &v)| {
                    let val = if c < 0 { $zero } else { dict.aux[c as usize] };
                    vec![Some(val.to_le_bytes().to_vec()), long(v)]
                })
                .collect();
            // Fresh `dict_id + 1` for cold `Mapping::Shared` pointing directly to `code == -1`!
            let shared_null = DictFixedCol::new($ty, dict.aux.clone(), vec![-1], $dict_id + 1);
            let shared_vals = [100i64, 200, 300];
            let shared_mat: Vec<Row> = shared_vals
                .iter()
                .map(|&v| vec![Some($zero.to_le_bytes().to_vec()), long(v)])
                .collect();
            let batches = vec![
                // Cold batch with `-1` and normal codes
                (
                    vec![dict.desc(), dense_long_desc(&vals)],
                    mat.clone(),
                    dict.codes.len(),
                ),
                // Warm batch (100% cache hit in Pass 1!)
                (
                    vec![dict.desc(), dense_long_desc(&vals)],
                    mat,
                    dict.codes.len(),
                ),
                // Cold `Mapping::Shared` with `-1`
                (
                    vec![
                        ColumnDesc {
                            identity_start: 0,
                            identity_step: 0,
                            ..shared_null.desc()
                        },
                        dense_long_desc(&shared_vals),
                    ],
                    shared_mat,
                    3,
                ),
            ];
            for kind in ALL_KINDS {
                for is_null_equal in [false, true] {
                    check_dict_vs_materialized(
                        kind,
                        $ty,
                        is_null_equal,
                        false,
                        false,
                        false,
                        false,
                        &batches,
                        &build_rel,
                        0,
                        1,
                        &mut rng,
                    );
                    if matches!(kind, JoinKind::Pairs { .. }) {
                        check_dict_vs_materialized(
                            kind,
                            $ty,
                            is_null_equal,
                            false,
                            false,
                            true,
                            false,
                            &batches,
                            &build_rel,
                            0,
                            1,
                            &mut rng,
                        );
                    }
                    if matches!(
                        kind,
                        JoinKind::Pairs { keeps_probe: true, keeps_build: false }
                    ) {
                        check_dict_vs_materialized(
                            kind,
                            $ty,
                            is_null_equal,
                            false,
                            true,
                            false,
                            false,
                            &batches,
                            &build_rel,
                            0,
                            1,
                            &mut rng,
                        );
                    }
                }
            }
        }};
    }

    check_non_nullable!(
        SqlType::BOOLEAN,
        0u8,
        [0u8, 0u8, 1u8],
        vec![1u8, 0u8],
        vec![-1, 0, 1, -1, 0],
        14_001
    );
    check_non_nullable!(
        SqlType::BYTE,
        0i8,
        [0i8, 0i8, 5i8, -7i8],
        vec![5i8, 99i8, 0i8],
        vec![-1, 0, 1, 2, -1, 0],
        14_011
    );
    check_non_nullable!(
        SqlType::SHORT,
        0i16,
        [0i16, 42i16, 42i16, -100i16],
        vec![42i16, 777i16, -100i16, 0i16],
        vec![-1, 0, 1, 2, 3, -1],
        14_021
    );
}

#[test]
fn dict_join_bypasses_and_interleaved_batches() {
    let mut rng = StdRng::seed_from_u64(0xD1C7_0009);

    // 1. `desc.error_count > 0` bypass + exact `CellError` propagation.
    {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let build_rel = Relation::new(
            vec![SqlType::VARCHAR, SqlType::LONG],
            vec![
                vec![Some(b"a".to_vec()), long(10)],
                vec![Some(b"b".to_vec()), long(20)],
            ],
            1,
            &mut rng,
        );
        let keys = [KeyColumn {
            ty: SqlType::VARCHAR,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }];
        for kind in [
            JoinKind::INNER,
            JoinKind::Pairs { keeps_probe: true, keeps_build: false },
        ] {
            let spec = Arc::new_in(
                JoinSpec::new(
                    SpecParts {
                        kind,
                        keys: &keys,
                        stored: &[(0, SqlType::VARCHAR), (1, SqlType::LONG)],
                        output: &[1],
                        deferred: None,
                        residual: None,
                        extension: Extension::ByKeys,
                        is_marked: false,
                        is_counting: false,
                        extremes: None,
                    },
                    alloc,
                )
                .unwrap(),
                alloc.clone(),
            );
            let build = build_table(&spec, &build_rel, alloc, &mut rng).unwrap();
            let rg = DictVarcharCol::new(
                vec![Some("a".to_string()), Some("b".to_string())],
                vec![0, 1, 0],
                15_001,
            );
            let err = CellError {
                row: 1,
                root: 0,
                kind: ErrorKind::DivisionByZero as u16,
                position: 17,
                ..CellError::default()
            };
            let err_desc = ColumnDesc {
                errors: &raw const err as u64,
                error_count: 1,
                ..rg.desc()
            };
            let p_vals = [1i64, 2, 3];

            let mut d_dict = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
            let mut out_dict = RowBatch::new(alloc);
            let mut rows_dict = vec![];
            let fail_dict = unsafe {
                d_dict
                    .begin(&build, &[err_desc, dense_long_desc(&p_vals)], 3)
                    .unwrap();
                loop {
                    match d_dict
                        .next(&build, None, usize::MAX, &mut out_dict)
                        .unwrap()
                    {
                        Progress::HasOutput => {
                            rows_dict.extend(read(out_dict.columns(), out_dict.rows()));
                        }
                        Progress::Failed => {
                            if out_dict.rows() > 0 {
                                rows_dict.extend(read(out_dict.columns(), out_dict.rows()));
                            }
                            break out_dict.failure().copied();
                        }
                        other => panic!("expected Failed on error_count > 0, got {other:?}"),
                    }
                }
            };

            // Compare against a dense materialized batch carrying the identical `CellError` at row 1.
            let mat_slices: [[u64; 2]; 3] = [
                [((1u64) << 4) | VARCHAR_ASCII | 1, b"a".as_ptr() as u64],
                [((1u64) << 4) | VARCHAR_ASCII | 1, b"b".as_ptr() as u64],
                [((1u64) << 4) | VARCHAR_ASCII | 1, b"a".as_ptr() as u64],
            ];
            let mat_key_desc = ColumnDesc {
                layout: layout::VARCHAR_SLICE,
                ty: SqlType::VARCHAR.code(),
                aux: mat_slices.as_ptr() as u64,
                aux_size: size_of_val(&mat_slices) as u64,
                identity_step: 1,
                errors: &raw const err as u64,
                error_count: 1,
                ..ColumnDesc::default()
            };
            let mat_descs = [mat_key_desc, dense_long_desc(&p_vals)];
            let mut d_mat = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
            let mut out_mat = RowBatch::new(alloc);
            let mut rows_mat = vec![];
            let fail_mat = unsafe {
                d_mat.begin(&build, &mat_descs, 3).unwrap();
                loop {
                    match d_mat.next(&build, None, usize::MAX, &mut out_mat).unwrap() {
                        Progress::HasOutput => {
                            rows_mat.extend(read(out_mat.columns(), out_mat.rows()));
                        }
                        Progress::Failed => {
                            if out_mat.rows() > 0 {
                                rows_mat.extend(read(out_mat.columns(), out_mat.rows()));
                            }
                            break out_mat.failure().copied();
                        }
                        other => panic!("expected Failed on materialized oracle, got {other:?}"),
                    }
                }
            };
            assert_eq!(rows_dict, rows_mat);
            assert_eq!(fail_dict, fail_mat);
            assert_eq!(fail_dict.unwrap().position, 17);
            drop((out_dict, out_mat, d_dict, d_mat, build, spec));
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 2. `Extension::ByResidual` bypass (`LEFT`, `RIGHT`, `FULL`) with `layout::DICT` probe.
    {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let build_rel = Relation::new(
            vec![SqlType::VARCHAR, SqlType::LONG],
            vec![
                vec![Some(b"a".to_vec()), long(10)],
                vec![Some(b"b".to_vec()), long(30)],
                vec![None, long(5)],
                vec![None, long(25)],
            ],
            2,
            &mut rng,
        );
        let rg = DictVarcharCol::new(
            vec![Some("a".to_string()), Some("c".to_string())],
            vec![0, -1, 1, 0, -1],
            15_002,
        );
        let p_vals = [15i64, 20, 25, 5, 3];
        let mat_rows: Vec<Row> = (0..5)
            .map(|i| vec![rg.cell_at(i), long(p_vals[i])])
            .collect();
        let probe_rel = Relation::new(vec![SqlType::VARCHAR, SqlType::LONG], vec![], 1, &mut rng);
        for kind in [
            JoinKind::Pairs { keeps_probe: true, keeps_build: false },
            JoinKind::Pairs { keeps_probe: false, keeps_build: true },
            JoinKind::Pairs { keeps_probe: true, keeps_build: true },
        ] {
            let keys = [KeyColumn {
                ty: SqlType::VARCHAR,
                build: 0,
                probe: 0,
                is_null_equal: true,
            }];
            let res_cols = [PairColumn::Probe(1), PairColumn::Build(1)];
            let residual = Residual::new(Some(1), Some(1), 0);
            let spec = Arc::new_in(
                JoinSpec::new(
                    SpecParts {
                        kind,
                        keys: &keys,
                        stored: &[(0, SqlType::VARCHAR), (1, SqlType::LONG)],
                        output: &[0, 1],
                        deferred: None,
                        residual: Some(&res_cols),
                        extension: Extension::ByResidual(ResidualReads::Both),
                        is_marked: false,
                        is_counting: false,
                        extremes: None,
                    },
                    alloc,
                )
                .unwrap(),
                alloc.clone(),
            );
            let b_dict = build_table(&spec, &build_rel, alloc, &mut rng).unwrap();
            let b_mat = build_table(&spec, &build_rel, alloc, &mut rng).unwrap();
            let mut d_dict = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
            let mut d_mat = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
            let mut r_dict = probe_one_batch(
                &mut d_dict,
                &b_dict,
                &[rg.desc(), dense_long_desc(&p_vals)],
                5,
                Some(residual),
                None,
                usize::MAX,
                alloc,
            )
            .unwrap();
            let mat = probe_rel.batch(&mat_rows, &mut rng);
            let mut r_mat = probe_one_batch(
                &mut d_mat,
                &b_mat,
                &mat.descs,
                5,
                Some(residual),
                None,
                usize::MAX,
                alloc,
            )
            .unwrap();
            mat.end();
            if kind.marks_build() {
                r_dict.extend(
                    drain_build_reader(
                        &spec,
                        &b_dict,
                        &[SqlType::VARCHAR, SqlType::LONG],
                        false,
                        alloc,
                    )
                    .unwrap(),
                );
                r_mat.extend(
                    drain_build_reader(
                        &spec,
                        &b_mat,
                        &[SqlType::VARCHAR, SqlType::LONG],
                        false,
                        alloc,
                    )
                    .unwrap(),
                );
            }
            r_dict.sort();
            r_mat.sort();
            assert_eq!(r_dict, r_mat);
            drop((d_dict, d_mat, b_dict, b_mat, spec));
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 3. `Fold::Extremes` (`extremes: Some(1)` with `Semi` + residual) over `layout::DICT`.
    {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let build_rel = Relation::new(
            vec![SqlType::VARCHAR, SqlType::LONG],
            vec![
                vec![Some(b"a".to_vec()), long(10)],
                vec![Some(b"a".to_vec()), long(50)],
                vec![Some(b"a".to_vec()), long(100)],
                vec![Some(b"b".to_vec()), long(20)],
                vec![Some(b"b".to_vec()), long(30)],
            ],
            2,
            &mut rng,
        );
        let keys = [KeyColumn {
            ty: SqlType::VARCHAR,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }];
        let res_cols = [PairColumn::Probe(1), PairColumn::Build(1)];
        let residual = Residual::new(Some(1), Some(1), 0);
        let spec = Arc::new_in(
            JoinSpec::new(
                SpecParts {
                    kind: JoinKind::Semi,
                    keys: &keys,
                    stored: &[(0, SqlType::VARCHAR), (1, SqlType::LONG)],
                    output: &[],
                    deferred: None,
                    residual: Some(&res_cols),
                    extension: Extension::ByKeys,
                    is_marked: false,
                    is_counting: false,
                    extremes: Some(1),
                },
                alloc,
            )
            .unwrap(),
            alloc.clone(),
        );
        let build = build_table(&spec, &build_rel, alloc, &mut rng).unwrap();
        let rg = DictVarcharCol::new(
            vec![
                Some("a".to_string()),
                Some("b".to_string()),
                Some("c".to_string()),
            ],
            vec![0, 0, 1, 1, 2, -1, 0],
            15_003,
        );
        let p_vals = [5i64, 60, 25, 35, 100, 100, 120];
        let mat_rows: Vec<Row> = (0..7)
            .map(|i| vec![rg.cell_at(i), long(p_vals[i])])
            .collect();
        let probe_rel = Relation::new(vec![SqlType::VARCHAR, SqlType::LONG], vec![], 1, &mut rng);
        let mut d_dict = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
        let mut d_mat = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
        for _ in 0..2 {
            // Pass 1 cold, then Pass 1 warm!
            let r_dict = probe_one_batch(
                &mut d_dict,
                &build,
                &[rg.desc(), dense_long_desc(&p_vals)],
                7,
                Some(residual),
                None,
                usize::MAX,
                alloc,
            )
            .unwrap();
            let mat = probe_rel.batch(&mat_rows, &mut rng);
            let r_mat = probe_one_batch(
                &mut d_mat,
                &build,
                &mat.descs,
                7,
                Some(residual),
                None,
                usize::MAX,
                alloc,
            )
            .unwrap();
            mat.end();
            assert_eq!(r_dict, r_mat);
        }
        drop((d_dict, d_mat, build, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 4. Multi-key (`keys.len() > 1`) bypass with `layout::DICT` probe keys.
    {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let build_rel = Relation::new(
            vec![SqlType::VARCHAR, SqlType::INT, SqlType::LONG],
            vec![
                vec![
                    Some(b"a".to_vec()),
                    Some(1i32.to_le_bytes().to_vec()),
                    long(10),
                ],
                vec![
                    Some(b"a".to_vec()),
                    Some(2i32.to_le_bytes().to_vec()),
                    long(20),
                ],
                vec![
                    Some(b"b".to_vec()),
                    Some(1i32.to_le_bytes().to_vec()),
                    long(30),
                ],
            ],
            1,
            &mut rng,
        );
        let v_dict = DictVarcharCol::new(
            vec![
                Some("a".to_string()),
                Some("b".to_string()),
                Some("c".to_string()),
            ],
            vec![0, 0, 1, 2, -1],
            15_004,
        );
        let i_dict = DictFixedCol::new(SqlType::INT, vec![1i32, 2, 3], vec![0, 1, 0, 0, 0], 15_005);
        let mat_rows: Vec<Row> = (0..5)
            .map(|i| {
                let ic = i_dict.codes[i];
                let icell = if ic < 0 {
                    null_of(SqlType::INT)
                } else {
                    Some(i_dict.aux[ic as usize].to_le_bytes().to_vec())
                };
                vec![v_dict.cell_at(i), icell]
            })
            .collect();
        let probe_rel = Relation::new(vec![SqlType::VARCHAR, SqlType::INT], vec![], 1, &mut rng);
        let keys = [
            KeyColumn {
                ty: SqlType::VARCHAR,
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
        for kind in [
            JoinKind::INNER,
            JoinKind::Pairs { keeps_probe: true, keeps_build: false },
            JoinKind::Semi,
            JoinKind::Anti,
        ] {
            let output: &[u32] = if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
                &[]
            } else {
                &[2]
            };
            let spec = Arc::new_in(
                JoinSpec::new(
                    SpecParts {
                        kind,
                        keys: &keys,
                        stored: &[(0, SqlType::VARCHAR), (1, SqlType::INT), (2, SqlType::LONG)],
                        output,
                        deferred: None,
                        residual: None,
                        extension: Extension::ByKeys,
                        is_marked: false,
                        is_counting: false,
                        extremes: None,
                    },
                    alloc,
                )
                .unwrap(),
                alloc.clone(),
            );
            let build = build_table(&spec, &build_rel, alloc, &mut rng).unwrap();
            let mut d_dict = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
            let mut d_mat = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
            let r_dict = probe_one_batch(
                &mut d_dict,
                &build,
                &[v_dict.desc(), i_dict.desc()],
                5,
                None,
                None,
                usize::MAX,
                alloc,
            )
            .unwrap();
            let mat = probe_rel.batch(&mat_rows, &mut rng);
            let r_mat = probe_one_batch(
                &mut d_mat,
                &build,
                &mat.descs,
                5,
                None,
                None,
                usize::MAX,
                alloc,
            )
            .unwrap();
            mat.end();
            assert_eq!(r_dict, r_mat);
            drop((d_dict, d_mat, build, spec));
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 5. `TIMESTAMP_MICRO` join key with `TIMESTAMP_NANO` `layout::DICT` probe bypass.
    {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let build_rel = Relation::new(
            vec![SqlType::TIMESTAMP_MICRO, SqlType::LONG],
            vec![
                vec![long(1_000), long(10)],
                vec![long(2_000), long(20)],
                vec![long(i64::MIN), long(30)],
            ],
            1,
            &mut rng,
        );
        // Probe column is TIMESTAMP_NANO DICT:
        // 1_000_000 ns == 1_000 us (match), 1_000_500 ns != any microsecond (no match!),
        // 2_000_000 ns == 2_000 us (match), -1 == NULL.
        let nano_dict = DictFixedCol::new(
            SqlType::TIMESTAMP_NANO,
            vec![1_000_000i64, 1_000_500, 2_000_000, i64::MIN],
            vec![0, 1, 2, -1, 3, 0],
            15_006,
        );
        let p_vals = [1i64, 2, 3, 4, 5, 6];
        let nano_mat_vals = [
            1_000_000i64,
            1_000_500,
            2_000_000,
            i64::MIN,
            i64::MIN,
            1_000_000,
        ];
        let nano_mat_desc = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::TIMESTAMP_NANO.code(),
            data: nano_mat_vals.as_ptr() as u64,
            data_size: size_of_val(&nano_mat_vals) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        for is_null_equal in [false, true] {
            let keys = [KeyColumn {
                ty: SqlType::TIMESTAMP_MICRO,
                build: 0,
                probe: 0,
                is_null_equal,
            }];
            let spec = Arc::new_in(
                JoinSpec::new(
                    SpecParts {
                        kind: JoinKind::Pairs { keeps_probe: true, keeps_build: false },
                        keys: &keys,
                        stored: &[(0, SqlType::TIMESTAMP_MICRO), (1, SqlType::LONG)],
                        output: &[1],
                        deferred: None,
                        residual: None,
                        extension: Extension::ByKeys,
                        is_marked: false,
                        is_counting: false,
                        extremes: None,
                    },
                    alloc,
                )
                .unwrap(),
                alloc.clone(),
            );
            let build = build_table(&spec, &build_rel, alloc, &mut rng).unwrap();
            let mut d_dict = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
            let mut d_mat = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
            let r_dict = probe_one_batch(
                &mut d_dict,
                &build,
                &[nano_dict.desc(), dense_long_desc(&p_vals)],
                6,
                None,
                None,
                usize::MAX,
                alloc,
            )
            .unwrap();
            let r_mat = probe_one_batch(
                &mut d_mat,
                &build,
                &[nano_mat_desc, dense_long_desc(&p_vals)],
                6,
                None,
                None,
                usize::MAX,
                alloc,
            )
            .unwrap();
            assert_eq!(r_dict, r_mat);
            drop((d_dict, d_mat, build, spec));
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 6. Interleaved `DICT` -> materialized -> `DICT` (same `dict_id`, then rotated) on the same
    //    `Build` and `ProbeDriver`.
    {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let build_rel = Relation::new(
            vec![SqlType::VARCHAR, SqlType::LONG],
            vec![
                vec![Some(b"a".to_vec()), long(10)],
                vec![Some(b"a".to_vec()), long(20)],
                vec![Some(b"b".to_vec()), long(30)],
                vec![None, long(40)],
            ],
            2,
            &mut rng,
        );
        let rg1 = DictVarcharCol::new(
            vec![
                Some("a".to_string()),
                Some("b".to_string()),
                Some("z".to_string()),
            ],
            vec![0, 2, 1, -1, 0],
            16_001,
        );
        let rg2 = DictVarcharCol::new(
            vec![Some("b".to_string()), Some("a".to_string())],
            vec![0, 1, -1, 0],
            16_002,
        );
        let v5 = [5i64, 15, 25, 35, 45];
        let v4 = [10i64, 20, 30, 40];
        let mid_rows = vec![
            vec![Some(b"b".to_vec()), long(12)],
            vec![Some(b"c".to_vec()), long(22)],
            vec![None, long(32)],
            vec![Some(b"a".to_vec()), long(42)],
        ];
        let rg1_mat: Vec<Row> = (0..5).map(|i| vec![rg1.cell_at(i), long(v5[i])]).collect();
        let rg2_mat: Vec<Row> = (0..4).map(|i| vec![rg2.cell_at(i), long(v4[i])]).collect();
        let probe_rel = Relation::new(vec![SqlType::VARCHAR, SqlType::LONG], vec![], 1, &mut rng);

        for kind in [
            JoinKind::INNER,
            JoinKind::Pairs { keeps_probe: true, keeps_build: false },
            JoinKind::Pairs { keeps_probe: true, keeps_build: true },
            JoinKind::Semi,
            JoinKind::Anti,
        ] {
            for with_residual in [false, true] {
                let is_filter = matches!(kind, JoinKind::Semi | JoinKind::Anti);
                let keys = [KeyColumn {
                    ty: SqlType::VARCHAR,
                    build: 0,
                    probe: 0,
                    is_null_equal: true,
                }];
                let res_cols = [PairColumn::Probe(1), PairColumn::Build(1)];
                let residual = with_residual.then(|| Residual::new(Some(1), Some(1), 0));
                let spec = Arc::new_in(
                    JoinSpec::new(
                        SpecParts {
                            kind,
                            keys: &keys,
                            stored: &[(0, SqlType::VARCHAR), (1, SqlType::LONG)],
                            output: if is_filter { &[] } else { &[0, 1] },
                            deferred: None,
                            residual: with_residual.then_some(&res_cols),
                            extension: Extension::ByKeys,
                            is_marked: false,
                            is_counting: false,
                            extremes: None,
                        },
                        alloc,
                    )
                    .unwrap(),
                    alloc.clone(),
                );
                let b_mix = build_table(&spec, &build_rel, alloc, &mut rng).unwrap();
                let b_mat = build_table(&spec, &build_rel, alloc, &mut rng).unwrap();
                let mut d_mix = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();
                let mut d_mat = ProbeDriver::new(Arc::clone(&spec), alloc).unwrap();

                let mid_batch = probe_rel.batch(&mid_rows, &mut rng);
                let rg1_mat_b = probe_rel.batch(&rg1_mat, &mut rng);
                let rg2_mat_b = probe_rel.batch(&rg2_mat, &mut rng);

                // Interleaved sequence: DICT(16001 cold) -> MAT -> DICT(16001 warm) -> MAT -> DICT(16002 rotated)
                let mix_seq: [(&[ColumnDesc], usize); 5] = [
                    (&[rg1.desc(), dense_long_desc(&v5)], 5),
                    (&mid_batch.descs, 4),
                    (&[rg1.desc(), dense_long_desc(&v5)], 5),
                    (&mid_batch.descs, 4),
                    (&[rg2.desc(), dense_long_desc(&v4)], 4),
                ];
                let mat_seq: [(&[ColumnDesc], usize); 5] = [
                    (&rg1_mat_b.descs, 5),
                    (&mid_batch.descs, 4),
                    (&rg1_mat_b.descs, 5),
                    (&mid_batch.descs, 4),
                    (&rg2_mat_b.descs, 4),
                ];

                let mut r_mix = vec![];
                let mut r_mat = vec![];
                for ((dm, nm), (do_, no)) in mix_seq.into_iter().zip(mat_seq) {
                    r_mix.extend(
                        probe_one_batch(
                            &mut d_mix,
                            &b_mix,
                            dm,
                            nm,
                            residual,
                            None,
                            usize::MAX,
                            alloc,
                        )
                        .unwrap(),
                    );
                    r_mat.extend(
                        probe_one_batch(
                            &mut d_mat,
                            &b_mat,
                            do_,
                            no,
                            residual,
                            None,
                            usize::MAX,
                            alloc,
                        )
                        .unwrap(),
                    );
                }
                if kind.marks_build() {
                    r_mix.extend(
                        drain_build_reader(
                            &spec,
                            &b_mix,
                            &[SqlType::VARCHAR, SqlType::LONG],
                            false,
                            alloc,
                        )
                        .unwrap(),
                    );
                    r_mat.extend(
                        drain_build_reader(
                            &spec,
                            &b_mat,
                            &[SqlType::VARCHAR, SqlType::LONG],
                            false,
                            alloc,
                        )
                        .unwrap(),
                    );
                }
                mid_batch.end();
                rg1_mat_b.end();
                rg2_mat_b.end();
                r_mix.sort();
                r_mat.sort();
                assert_eq!(r_mix, r_mat);
                drop((d_mix, d_mat, b_mix, b_mat, spec));
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
