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

//! Runtime filter microbenchmarks:
//! - (a) INT / LONG ExactBitset 64b..1024b (+ 8192b, 0%/10%/50% pass)
//! - (b) INT / LONG WordBloom 1%/10%/50%/100% pass (L1/L2 & L3)
//! - (c) VARCHAR text-key filter probe 1%/10%/50% pass (native VARCHAR)
//! - (d) Composite-key JoinBuild filter population + probe
//! - (e) UUID & DECIMAL128 128-bit filter probe
//!
//! Reports median ns/row and retired instructions/row (macOS rusage_info_v4) over `RUNS`.

#![feature(allocator_api)]

use questdbr::allocator::{Accounts, MemTracking, QdbAllocator};
use questdbr::kernel::expr::input::{layout, ColumnDesc};
use questdbr::kernel::expr::types::{tag, SqlType};
use questdbr::kernel::join::{
    Build, BuildDriver, Extension, JoinKind, JoinSpec, KeyColumn, SpecParts,
};
use questdbr::kernel::runtime_filter::{
    ProbeScratch, RuntimeFilter, RuntimeFilterKeySpec, RuntimeFilterSpec,
};
use questdbr::kernel::BATCH_ROWS;
use std::hint::black_box;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::time::Instant;

const RUNS: usize = 5;
const PROBE_ROWS: usize = 1 << 21; // 2,097,152 rows (1024 batches of 2048)

static MEM_TRACKING: MemTracking = MemTracking::new();
static TAGGED_USED: AtomicUsize = AtomicUsize::new(0);
static ACCOUNTS: Accounts = Accounts::new(&MEM_TRACKING, std::ptr::null(), &TAGGED_USED, 0);

fn allocator() -> QdbAllocator {
    ACCOUNTS.allocator()
}

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[cfg(target_os = "macos")]
fn instructions() -> u64 {
    let mut usage = std::mem::MaybeUninit::<libc::rusage_info_v4>::zeroed();
    // SAFETY: `rusage_info_v4` is plain integers.
    unsafe {
        libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V4,
            usage.as_mut_ptr().cast(),
        );
        usage.assume_init().ri_instructions
    }
}

#[cfg(not(target_os = "macos"))]
fn instructions() -> u64 {
    0
}

fn fixed_desc<T>(ty: SqlType, slice: &[T]) -> ColumnDesc {
    ColumnDesc {
        layout: layout::FIXED,
        ty: ty.code(),
        data: slice.as_ptr() as u64,
        data_size: std::mem::size_of_val(slice) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    }
}

struct VarcharCol {
    data: Vec<u8>,
    aux: Vec<u64>,
    len: usize,
}

impl VarcharCol {
    fn from_slices(values: &[&[u8]]) -> Self {
        let mut data = Vec::new();
        let mut aux = Vec::with_capacity(values.len() * 2);
        for &text in values {
            let mut entry = [0u8; 16];
            let offset = data.len() as u64;
            if text.len() <= 9 {
                entry[0] = (text.len() as u8) << 4 | (text.is_ascii() as u8) << 1 | 1;
                entry[1..=text.len()].copy_from_slice(text);
            } else {
                let head = (text.len() as u32) << 4 | (text.is_ascii() as u32) << 1;
                entry[..4].copy_from_slice(&head.to_le_bytes());
                entry[4..10].copy_from_slice(&text[..6]);
                data.extend_from_slice(text);
            }
            entry[10..].copy_from_slice(&offset.to_le_bytes()[..6]);
            let words = u128::from_le_bytes(entry);
            aux.push(words as u64);
            aux.push((words >> 64) as u64);
        }
        Self {
            data,
            aux,
            len: values.len(),
        }
    }

    fn desc_slice(&self, first: usize, _rows: usize) -> ColumnDesc {
        ColumnDesc {
            layout: layout::VARCHAR,
            ty: SqlType::VARCHAR.code(),
            data: self.data.as_ptr() as u64,
            data_size: self.data.len() as u64,
            aux: self.aux.as_ptr() as u64,
            aux_size: (self.len * 16) as u64,
            identity_start: first as i32,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }
}

fn build_rf_via_join(
    keys: &[KeyColumn],
    descs: &[ColumnDesc],
    rows: usize,
    rf_specs: &[RuntimeFilterKeySpec],
    key_indices: &[usize],
) -> (Arc<RuntimeFilter, QdbAllocator>, f64, f64) {
    let alloc = allocator();
    let spec = Arc::try_new_in(
        JoinSpec::new(
            SpecParts {
                kind: JoinKind::INNER,
                keys,
                stored: &[],
                output: &[],
                deferred: None,
                residual: None,
                extension: Extension::ByKeys,
                is_marked: false,
                is_counting: false,
                extremes: None,
            },
            &alloc,
        )
        .unwrap(),
        alloc.clone(),
    )
    .unwrap();
    let rf = Arc::try_new_in(
        RuntimeFilter::new(RuntimeFilterSpec::new(rf_specs, &alloc).unwrap(), &alloc),
        alloc.clone(),
    )
    .unwrap();
    let build = Build::new(Arc::clone(&spec), rows as u64, 0, &alloc).unwrap();
    build
        .attach_runtime_filter(Arc::clone(&rf), key_indices)
        .unwrap();
    let mut driver = BuildDriver::new(Arc::clone(&spec), &alloc).unwrap();
    // SAFETY: descriptors remain valid for `push`.
    unsafe { driver.push(build.partitioning(), descs, rows, &[]) }.unwrap();
    build.finish(&mut driver).unwrap();

    let syms = vec![0u64; descs.len()];
    let ins0 = instructions();
    let t0 = Instant::now();
    loop {
        // SAFETY: no symbol dictionaries.
        let tasks = unsafe { build.next_round(&syms, 1) }.unwrap();
        if tasks == 0 {
            break;
        }
        for t in 0..tasks {
            build.merge(&mut driver, t).unwrap();
        }
    }
    let elapsed_ns = t0.elapsed().as_nanos() as f64;
    let ins = instructions().saturating_sub(ins0) as f64;
    (rf, elapsed_ns / rows as f64, ins / rows as f64)
}

fn measure_probe(
    label: &str,
    rf: &RuntimeFilter,
    key_cols: &[u32],
    rows: usize,
    make_descs: impl Fn(usize, usize) -> Vec<ColumnDesc>,
) {
    let alloc = allocator();
    let mut scratch = ProbeScratch::new(&alloc);
    let mut out = vec![0u32; BATCH_ROWS];

    // Warmup
    {
        let mut total_kept = 0usize;
        for first in (0..rows).step_by(BATCH_ROWS) {
            let len = BATCH_ROWS.min(rows - first);
            let cols = make_descs(first, len);
            // SAFETY: descriptors valid for call.
            let n = unsafe { rf.probe_batch(&cols, key_cols, len, None, &mut out, &mut scratch) }
                .unwrap();
            total_kept += n;
        }
        black_box(total_kept);
    }

    let mut ns_runs = Vec::with_capacity(RUNS);
    let mut ins_runs = Vec::with_capacity(RUNS);
    let mut kept_last = 0usize;
    for _ in 0..RUNS {
        let mut total_kept = 0usize;
        let ins0 = instructions();
        let t0 = Instant::now();
        for first in (0..rows).step_by(BATCH_ROWS) {
            let len = BATCH_ROWS.min(rows - first);
            let cols = make_descs(first, len);
            // SAFETY: descriptors valid for call.
            let n = unsafe { rf.probe_batch(&cols, key_cols, len, None, &mut out, &mut scratch) }
                .unwrap();
            total_kept += n;
        }
        let elapsed_ns = t0.elapsed().as_nanos() as f64;
        let ins = instructions().saturating_sub(ins0) as f64;
        kept_last = total_kept;
        ns_runs.push(elapsed_ns / rows as f64);
        ins_runs.push(ins / rows as f64);
    }
    ns_runs.sort_by(|a, b| a.total_cmp(b));
    ins_runs.sort_by(|a, b| a.total_cmp(b));
    let med_ns = ns_runs[RUNS / 2];
    let med_ins = ins_runs[RUNS / 2];
    let pass_pct = 100.0 * (kept_last as f64) / (rows as f64);
    println!("{label:<46} {med_ns:7.3} ns/row  {med_ins:7.2} ins/row  (pass {pass_pct:5.1}%)");
}

fn main() {
    let filter_arg = std::env::args().skip(1).find(|a| !a.starts_with('-'));
    let want = |name: &str| filter_arg.as_deref().is_none_or(|f| name.contains(f));

    println!("=== (a) INT / LONG ExactBitset ===");
    for bits in [64u64, 256, 512, 1024, 8192] {
        let span = bits - 1;
        // INT ExactBitset: ~50% of range set
        let b_i32: Vec<i32> = (0..=span as i32)
            .filter(|&v| v == 0 || v == span as i32 || v % 2 == 0)
            .collect();
        let (rf_i32, _, _) = build_rf_via_join(
            &[KeyColumn {
                ty: SqlType::INT,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }],
            &[fixed_desc(SqlType::INT, &b_i32)],
            b_i32.len(),
            &[RuntimeFilterKeySpec {
                ty: SqlType::INT,
                is_null_equal: false,
            }],
            &[0],
        );
        assert!(rf_i32.stats().bitset_bytes > 0);
        // Probe ~50% pass (all in range)
        let p_i32_50: Vec<i32> = (0..PROBE_ROWS as u64)
            .map(|i| (mix(i) % bits) as i32)
            .collect();
        // Probe ~10% in-range
        let p_i32_10: Vec<i32> = (0..PROBE_ROWS as u64)
            .map(|i| (mix(i) % (bits * 10)) as i32)
            .collect();
        // Probe 0% in-range
        let p_i32_0: Vec<i32> = (0..PROBE_ROWS as u64)
            .map(|i| (bits + 100 + (mix(i) % 100_000)) as i32)
            .collect();
        for (tag, p) in [
            ("50%", &p_i32_50),
            ("10%rng", &p_i32_10),
            ("0%rng", &p_i32_0),
        ] {
            let name = format!("exact_bitset_i32_{bits}b_{tag}");
            if want(&name) {
                measure_probe(&name, &rf_i32, &[0], PROBE_ROWS, |f, l| {
                    vec![fixed_desc(SqlType::INT, &p[f..f + l])]
                });
            }
        }

        // LONG ExactBitset
        let b_i64: Vec<i64> = b_i32.iter().map(|&v| v as i64).collect();
        let (rf_i64, _, _) = build_rf_via_join(
            &[KeyColumn {
                ty: SqlType::LONG,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }],
            &[fixed_desc(SqlType::LONG, &b_i64)],
            b_i64.len(),
            &[RuntimeFilterKeySpec {
                ty: SqlType::LONG,
                is_null_equal: false,
            }],
            &[0],
        );
        assert!(rf_i64.stats().bitset_bytes > 0);
        let p_i64_50: Vec<i64> = p_i32_50.iter().map(|&v| v as i64).collect();
        let p_i64_10: Vec<i64> = p_i32_10.iter().map(|&v| v as i64).collect();
        let p_i64_0: Vec<i64> = p_i32_0.iter().map(|&v| v as i64).collect();
        for (tag, p) in [
            ("50%", &p_i64_50),
            ("10%rng", &p_i64_10),
            ("0%rng", &p_i64_0),
        ] {
            let name = format!("exact_bitset_i64_{bits}b_{tag}");
            if want(&name) {
                measure_probe(&name, &rf_i64, &[0], PROBE_ROWS, |f, l| {
                    vec![fixed_desc(SqlType::LONG, &p[f..f + l])]
                });
            }
        }
    }

    println!("\n=== (b) INT / LONG WordBloom (sparse 100k keys) ===");
    // 100,000 sparse keys spread across 10^9 so ExactBitset is not used -> WordBloom (256 KiB).
    let b_bloom_i32: Vec<i32> = (0..100_000i32).map(|i| i * 10_000).collect();
    let (rf_bl_i32, _, _) = build_rf_via_join(
        &[KeyColumn {
            ty: SqlType::INT,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }],
        &[fixed_desc(SqlType::INT, &b_bloom_i32)],
        b_bloom_i32.len(),
        &[RuntimeFilterKeySpec {
            ty: SqlType::INT,
            is_null_equal: false,
        }],
        &[0],
    );
    assert!(rf_bl_i32.stats().bloom_bytes > 0);
    let b_bloom_i64: Vec<i64> = b_bloom_i32.iter().map(|&v| v as i64).collect();
    let (rf_bl_i64, _, _) = build_rf_via_join(
        &[KeyColumn {
            ty: SqlType::LONG,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }],
        &[fixed_desc(SqlType::LONG, &b_bloom_i64)],
        b_bloom_i64.len(),
        &[RuntimeFilterKeySpec {
            ty: SqlType::LONG,
            is_null_equal: false,
        }],
        &[0],
    );
    assert!(rf_bl_i64.stats().bloom_bytes > 0);
    for pct in [1u64, 10, 50, 100] {
        let p_i32: Vec<i32> = (0..PROBE_ROWS as u64)
            .map(|i| {
                let h = mix(i);
                if h % 100 < pct {
                    ((h / 100) % 100_000) as i32 * 10_000
                } else {
                    (((h / 100) % 100_000) as i32 * 10_000) + 1
                }
            })
            .collect();
        let name32 = format!("bloom_i32_100k_{pct}pct");
        if want(&name32) {
            measure_probe(&name32, &rf_bl_i32, &[0], PROBE_ROWS, |f, l| {
                vec![fixed_desc(SqlType::INT, &p_i32[f..f + l])]
            });
        }
        let p_i64: Vec<i64> = p_i32.iter().map(|&v| v as i64).collect();
        let name64 = format!("bloom_i64_100k_{pct}pct");
        if want(&name64) {
            measure_probe(&name64, &rf_bl_i64, &[0], PROBE_ROWS, |f, l| {
                vec![fixed_desc(SqlType::LONG, &p_i64[f..f + l])]
            });
        }
    }

    println!("\n=== (c) VARCHAR Text-Key Filter Probe ===");
    // Build with 2,000 keys (Bloom active) AND 50 keys (<= 64 exact values!)
    for (build_n, len_tag, fmt_width) in [
        (2_000usize, "12B", 10usize),
        (50usize, "12B_small", 10),
        (2_000, "20B", 18),
    ] {
        let build_strs: Vec<String> = (0..build_n).map(|i| format!("k_{i:0fmt_width$}")).collect();
        let build_slices: Vec<&[u8]> = build_strs.iter().map(|s| s.as_bytes()).collect();
        let b_vc = VarcharCol::from_slices(&build_slices);
        let (rf_vc, _, _) = build_rf_via_join(
            &[KeyColumn {
                ty: SqlType::VARCHAR,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }],
            &[b_vc.desc_slice(0, build_n)],
            build_n,
            &[RuntimeFilterKeySpec {
                ty: SqlType::VARCHAR,
                is_null_equal: false,
            }],
            &[0],
        );
        // Generate pool of hit and miss strings
        let miss_strs: Vec<String> = (0..4_096)
            .map(|i| format!("k_{:0fmt_width$}", 1_000_000 + i))
            .collect();
        for pct in [1u64, 10, 50] {
            let name = format!("varchar_{len_tag}_{build_n}_{pct}pct");
            if !want(&name) {
                continue;
            }
            let probe_slices: Vec<&[u8]> = (0..PROBE_ROWS as u64)
                .map(|i| {
                    let h = mix(i);
                    if h % 100 < pct {
                        build_strs[(h as usize / 100) % build_n].as_bytes()
                    } else {
                        miss_strs[(h as usize / 100) % miss_strs.len()].as_bytes()
                    }
                })
                .collect();
            let p_vc = VarcharCol::from_slices(&probe_slices);
            measure_probe(&name, &rf_vc, &[0], PROBE_ROWS, |f, l| {
                vec![p_vc.desc_slice(f, l)]
            });
        }
    }

    println!("\n=== (d) Composite-Key Build & Probe ===");
    let comp_build_rows = 200_000usize;
    let cb_k0: Vec<i64> = (0..comp_build_rows as u64)
        .map(|i| (mix(i) & 0xFFFF_FFFF) as i64)
        .collect();
    let cb_k1: Vec<i32> = (0..comp_build_rows as u64)
        .map(|i| (mix(i ^ 7) & 0xFFFF) as i32)
        .collect();
    if want("composite_build_long_int") {
        let mut ns_runs = Vec::with_capacity(RUNS);
        let mut ins_runs = Vec::with_capacity(RUNS);
        for _ in 0..RUNS {
            let (_, ns, ins) = build_rf_via_join(
                &[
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
                ],
                &[
                    fixed_desc(SqlType::LONG, &cb_k0),
                    fixed_desc(SqlType::INT, &cb_k1),
                ],
                comp_build_rows,
                &[
                    RuntimeFilterKeySpec {
                        ty: SqlType::LONG,
                        is_null_equal: false,
                    },
                    RuntimeFilterKeySpec {
                        ty: SqlType::INT,
                        is_null_equal: false,
                    },
                ],
                &[0, 1],
            );
            ns_runs.push(ns);
            ins_runs.push(ins);
        }
        ns_runs.sort_by(|a, b| a.total_cmp(b));
        ins_runs.sort_by(|a, b| a.total_cmp(b));
        println!(
            "{:<46} {:7.3} ns/row  {:7.2} ins/row  (merge+rf 200k)",
            "composite_build_long_int_200k",
            ns_runs[RUNS / 2],
            ins_runs[RUNS / 2]
        );
    }
    let cb_vc_strs: Vec<String> = (0..comp_build_rows)
        .map(|i| format!("ord_{i:08}"))
        .collect();
    let cb_vc_slices: Vec<&[u8]> = cb_vc_strs.iter().map(|s| s.as_bytes()).collect();
    let cb_vc = VarcharCol::from_slices(&cb_vc_slices);
    if want("composite_build_int_varchar") {
        let mut ns_runs = Vec::with_capacity(RUNS);
        let mut ins_runs = Vec::with_capacity(RUNS);
        for _ in 0..RUNS {
            let (_, ns, ins) = build_rf_via_join(
                &[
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
                ],
                &[
                    fixed_desc(SqlType::INT, &cb_k1),
                    cb_vc.desc_slice(0, comp_build_rows),
                ],
                comp_build_rows,
                &[
                    RuntimeFilterKeySpec {
                        ty: SqlType::INT,
                        is_null_equal: false,
                    },
                    RuntimeFilterKeySpec {
                        ty: SqlType::VARCHAR,
                        is_null_equal: false,
                    },
                ],
                &[0, 1],
            );
            ns_runs.push(ns);
            ins_runs.push(ins);
        }
        ns_runs.sort_by(|a, b| a.total_cmp(b));
        ins_runs.sort_by(|a, b| a.total_cmp(b));
        println!(
            "{:<46} {:7.3} ns/row  {:7.2} ins/row  (merge+rf 200k)",
            "composite_build_int_varchar_200k",
            ns_runs[RUNS / 2],
            ins_runs[RUNS / 2]
        );
    }
    if want("composite_probe_long_int") {
        let (rf_comp, _, _) = build_rf_via_join(
            &[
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
            ],
            &[
                fixed_desc(SqlType::LONG, &cb_k0),
                fixed_desc(SqlType::INT, &cb_k1),
            ],
            comp_build_rows,
            &[
                RuntimeFilterKeySpec {
                    ty: SqlType::LONG,
                    is_null_equal: false,
                },
                RuntimeFilterKeySpec {
                    ty: SqlType::INT,
                    is_null_equal: false,
                },
            ],
            &[0, 1],
        );
        let p_c0: Vec<i64> = (0..PROBE_ROWS as u64)
            .map(|i| {
                let h = mix(i);
                if h.is_multiple_of(10) {
                    cb_k0[(h as usize / 10) % comp_build_rows]
                } else {
                    (mix(i ^ 0x5555) & 0xFFFF_FFFF) as i64
                }
            })
            .collect();
        let p_c1: Vec<i32> = (0..PROBE_ROWS as u64)
            .map(|i| {
                let h = mix(i);
                if h.is_multiple_of(10) {
                    cb_k1[(h as usize / 10) % comp_build_rows]
                } else {
                    (mix(i ^ 0xAAAA) & 0xFFFF) as i32
                }
            })
            .collect();
        measure_probe(
            "composite_probe_long_int_10pct",
            &rf_comp,
            &[0, 1],
            PROBE_ROWS,
            |f, l| {
                vec![
                    fixed_desc(SqlType::LONG, &p_c0[f..f + l]),
                    fixed_desc(SqlType::INT, &p_c1[f..f + l]),
                ]
            },
        );
    }

    println!("\n=== (e) UUID / DECIMAL128 128-bit Filter Probe ===");
    let b_uuid: Vec<[u64; 2]> = (0..50_000u64)
        .map(|i| [mix(i * 2 + 1), mix(i * 2 + 2) & 0x7FFF_FFFF_FFFF_FFFF])
        .collect();
    let (rf_uuid, _, _) = build_rf_via_join(
        &[KeyColumn {
            ty: SqlType::UUID,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }],
        &[fixed_desc(SqlType::UUID, &b_uuid)],
        b_uuid.len(),
        &[RuntimeFilterKeySpec {
            ty: SqlType::UUID,
            is_null_equal: false,
        }],
        &[0],
    );
    let p_uuid_10: Vec<[u64; 2]> = (0..PROBE_ROWS as u64)
        .map(|i| {
            let h = mix(i);
            if h.is_multiple_of(10) {
                b_uuid[(h as usize / 10) % b_uuid.len()]
            } else {
                [mix(i + 999_999), mix(i + 888_888) & 0x7FFF_FFFF_FFFF_FFFF]
            }
        })
        .collect();
    if want("uuid_50k_10pct") {
        measure_probe("uuid_50k_10pct", &rf_uuid, &[0], PROBE_ROWS, |f, l| {
            vec![fixed_desc(SqlType::UUID, &p_uuid_10[f..f + l])]
        });
    }
    let d128 = SqlType::decimal_in(tag::DECIMAL128, 38, 6);
    let b_dec: Vec<[u64; 2]> = (0..50_000u64)
        .map(|i| {
            let v = (mix(i * 3 + 7) & 0x0FFF_FFFF_FFFF_FFFF) as i128;
            [(v >> 64) as u64, v as u64]
        })
        .collect();
    let (rf_dec, _, _) = build_rf_via_join(
        &[KeyColumn {
            ty: d128,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }],
        &[fixed_desc(d128, &b_dec)],
        b_dec.len(),
        &[RuntimeFilterKeySpec {
            ty: d128,
            is_null_equal: false,
        }],
        &[0],
    );
    let p_dec_10: Vec<[u64; 2]> = (0..PROBE_ROWS as u64)
        .map(|i| {
            let h = mix(i);
            if h.is_multiple_of(10) {
                b_dec[(h as usize / 10) % b_dec.len()]
            } else {
                let v = (mix(i + 777_777) & 0x0FFF_FFFF_FFFF_FFFF) as i128;
                [(v >> 64) as u64, v as u64]
            }
        })
        .collect();
    if want("decimal128_50k_10pct") {
        measure_probe("decimal128_50k_10pct", &rf_dec, &[0], PROBE_ROWS, |f, l| {
            vec![fixed_desc(d128, &p_dec_10[f..f + l])]
        });
    }
}
