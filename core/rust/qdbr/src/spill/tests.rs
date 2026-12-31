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

use std::cmp::Ordering as CmpOrdering;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use qdb_core::col_type::nulls;
use rayon::prelude::*;

use crate::allocator::{AcVec, TestAllocatorState};
use crate::parquet_write::varchar::{HEADER_FLAG_ASCII, VARCHAR_MAX_BYTES_FULLY_INLINED};
use crate::spill::{
    CompositeKeySpec, FixedBytesKey, GroupedPicks, I64AscKey, KeyColType, KeyColumn,
    MergeColScratch, NullOrder, SortDirection, SpillColKind, SpillColSlice, SpillError,
    SpillMergeCursor, SpillRunMeta, SpillRunReader, SpillWriter, U64Key, VarBytesKey,
    SPILL_MAX_BLOCK_RAW_BYTES, SPILL_MIN_BLOCK_RAW_BYTES, VARCHAR_HEADER_FLAGS_WIDTH,
    VARCHAR_HEADER_FLAG_INLINED, VARCHAR_HEADER_FLAG_NULL,
};

fn push_varchar(aux: &mut Vec<u8>, data: &mut Vec<u8>, val: Option<&[u8]>) {
    let off = data.len() as u64;
    let mut entry = [0u8; 16];
    match val {
        None => {
            entry[0] = VARCHAR_HEADER_FLAG_NULL;
        }
        Some(bytes) => {
            let is_ascii = bytes.is_ascii();
            if bytes.len() <= VARCHAR_MAX_BYTES_FULLY_INLINED {
                let mut flags = VARCHAR_HEADER_FLAG_INLINED;
                if is_ascii {
                    flags |= HEADER_FLAG_ASCII;
                }
                entry[0] = ((bytes.len() as u8) << VARCHAR_HEADER_FLAGS_WIDTH) | flags;
                entry[1..1 + bytes.len()].copy_from_slice(bytes);
            } else {
                let mut flags = 0u32;
                if is_ascii {
                    flags |= HEADER_FLAG_ASCII as u32;
                }
                let hdr = ((bytes.len() as u32) << VARCHAR_HEADER_FLAGS_WIDTH) | flags;
                entry[0..4].copy_from_slice(&hdr.to_le_bytes());
                entry[4..10].copy_from_slice(&bytes[..6]);
                data.extend_from_slice(bytes);
            }
        }
    }
    entry[10..16].copy_from_slice(&off.to_le_bytes()[0..6]);
    aux.extend_from_slice(&entry);
}

fn read_varchar<'a>(aux: &'a [u8], data: &'a [u8], row: usize) -> Option<&'a [u8]> {
    let e = &aux[row * 16..(row + 1) * 16];
    if (e[0] & VARCHAR_HEADER_FLAG_NULL) != 0 {
        return None;
    }
    if (e[0] & VARCHAR_HEADER_FLAG_INLINED) != 0 {
        let len = (e[0] >> VARCHAR_HEADER_FLAGS_WIDTH) as usize;
        return Some(&e[1..1 + len]);
    }
    let hdr = u32::from_le_bytes(e[0..4].try_into().unwrap());
    let len = (hdr >> VARCHAR_HEADER_FLAGS_WIDTH) as usize;
    let off = (u64::from_le_bytes(e[8..16].try_into().unwrap()) >> 16) as usize;
    Some(&data[off..off + len])
}

fn push_string(aux: &mut Vec<i64>, data: &mut Vec<u8>, val: Option<&str>) {
    match val {
        None => data.extend_from_slice(&(-1i32).to_le_bytes()),
        Some(s) => {
            let u16s: Vec<u16> = s.encode_utf16().collect();
            data.extend_from_slice(&(u16s.len() as i32).to_le_bytes());
            for ch in u16s {
                data.extend_from_slice(&ch.to_le_bytes());
            }
        }
    }
    aux.push(data.len() as i64);
}

fn read_string(aux: &[i64], data: &[u8], row: usize) -> Option<String> {
    let s = aux[row] as usize;
    let e = aux[row + 1] as usize;
    let char_len = i32::from_le_bytes(data[s..s + 4].try_into().unwrap());
    if char_len < 0 {
        return None;
    }
    let u16_slice: Vec<u16> = data[s + 4..e]
        .as_chunks::<2>()
        .0
        .iter()
        .map(|b| u16::from_le_bytes(*b))
        .collect();
    assert_eq!(u16_slice.len(), char_len as usize);
    Some(String::from_utf16(&u16_slice).unwrap())
}

fn push_binary(aux: &mut Vec<i64>, data: &mut Vec<u8>, val: Option<&[u8]>) {
    match val {
        None => data.extend_from_slice(&(-1i64).to_le_bytes()),
        Some(bytes) => {
            data.extend_from_slice(&(bytes.len() as i64).to_le_bytes());
            data.extend_from_slice(bytes);
        }
    }
    aux.push(data.len() as i64);
}

fn read_binary<'a>(aux: &[i64], data: &'a [u8], row: usize) -> Option<&'a [u8]> {
    let s = aux[row] as usize;
    let e = aux[row + 1] as usize;
    let byte_len = i64::from_le_bytes(data[s..s + 8].try_into().unwrap());
    if byte_len < 0 {
        return None;
    }
    assert_eq!(e - s - 8, byte_len as usize);
    Some(&data[s + 8..e])
}

/// Pushes an 8-byte-aligned 1D `DOUBLE[]` payload matching `ArrayTypeDriver` layout.
fn push_array_1d_f64(aux: &mut Vec<u8>, data: &mut Vec<u8>, vals: Option<&[f64]>) {
    let off = data.len() as u64;
    let mut entry = [0u8; 16];
    entry[0..6].copy_from_slice(&off.to_le_bytes()[0..6]);
    if let Some(elems) = vals {
        // 4B dim0 + 4B padding + elems.len() * 8B => strictly 8B-multiple entry size.
        let start = data.len();
        data.extend_from_slice(&(elems.len() as u32).to_le_bytes());
        data.extend_from_slice(&0u32.to_le_bytes());
        for &v in elems {
            data.extend_from_slice(&v.to_le_bytes());
        }
        let size = (data.len() - start) as u32;
        entry[8..12].copy_from_slice(&size.to_le_bytes());
    }
    aux.extend_from_slice(&entry);
}

fn read_array_1d_f64(aux: &[u8], data: &[u8], row: usize) -> Option<Vec<f64>> {
    let e = &aux[row * 16..(row + 1) * 16];
    let size = u32::from_le_bytes(e[8..12].try_into().unwrap()) as usize;
    let off = (u64::from_le_bytes(e[0..8].try_into().unwrap()) & ((1u64 << 48) - 1)) as usize;
    if size == 0 {
        return None;
    }
    assert_eq!(off % 8, 0, "array payload must remain 8-byte aligned");
    let slice = &data[off..off + size];
    let dim = u32::from_le_bytes(slice[0..4].try_into().unwrap()) as usize;
    assert_eq!(size, 8 + dim * 8);
    let mut out = Vec::with_capacity(dim);
    for i in 0..dim {
        let base = 8 + i * 8;
        out.push(f64::from_le_bytes(
            slice[base..base + 8].try_into().unwrap(),
        ));
    }
    Some(out)
}

#[test]
fn test_spill_kway_merge_stability_symbols_varchar_string_and_cleanup() {
    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    let mut handles = Vec::new();
    let mut all_runs = Vec::new();
    type ExpectedRow = (i64, u32, u32, i32, Option<Vec<u8>>, Option<String>);
    let mut expected: Vec<ExpectedRow> = Vec::new();

    for w in 0u32..3 {
        let mut writer =
            SpillWriter::create(tmp.path(), w, SPILL_MAX_BLOCK_RAW_BYTES, alloc.clone()).unwrap();
        for r_seq in 0u32..2 {
            let n = 20_000usize; // > SPILL_BLOCK_ROWS (16_384) to span multiple blocks per run.
            let mut ts = Vec::with_capacity(n);
            let mut syms = Vec::with_capacity(n * 4);
            let mut vc_aux = Vec::new();
            let mut vc_data = Vec::new();
            let mut str_aux = vec![0i64];
            let mut str_data = Vec::new();

            for i in 0..n {
                let t = ((i as i64) * 3) + (r_seq as i64);
                ts.push(t);
                let local_sym = if i % 7 == 0 { -1i32 } else { (i as i32) % 5 };
                syms.extend_from_slice(&local_sym.to_le_bytes());
                let vc_val: Option<Vec<u8>> = match i % 4 {
                    0 => None,
                    1 => Some(format!("s{w}_{i}").into_bytes()),
                    2 => Some(format!("long_varchar_w{w}_r{r_seq}_row_{i}_🦀").into_bytes()),
                    _ => Some(Vec::new()),
                };
                push_varchar(&mut vc_aux, &mut vc_data, vc_val.as_deref());
                let str_val: Option<String> = match i % 3 {
                    0 => None,
                    1 => Some(String::new()),
                    _ => Some(format!("str_{w}_{r_seq}_{i}_€")),
                };
                push_string(&mut str_aux, &mut str_data, str_val.as_deref());

                let global_sym = if local_sym < 0 {
                    -1
                } else {
                    (w as i32) * 10 + local_sym
                };
                expected.push((t, w, r_seq, global_sym, vc_val, str_val));
            }

            let cols = [
                SpillColSlice::from_i64(&ts),
                SpillColSlice::Fixed { data: &syms, elem_size: 4 },
                SpillColSlice::Varchar { aux: &vc_aux, data: &vc_data },
                SpillColSlice::String { aux: &str_aux, data: &str_data },
            ];
            writer.spill_run(1_000_000, n, &cols, None, None).unwrap();
        }
        let (handle, runs) = writer.finish().unwrap();
        let f_idx = handles.len();
        handles.push(handle);
        for run in runs {
            all_runs.push((f_idx, run));
        }
    }

    expected.sort_by_key(|e| (e.0, e.1, e.2));

    let mut sym_remaps: Vec<Option<AcVec<i32>>> = Vec::new();
    for w in 0..3 {
        let mut m = AcVec::new_in(alloc.clone());
        for k in 0..5 {
            m.push(w * 10 + k).unwrap();
        }
        sym_remaps.push(Some(m));
    }

    let spill_paths: Vec<_> = handles
        .iter()
        .map(|h| h.path().expect("disk spill file expected").to_path_buf())
        .collect();
    for p in &spill_paths {
        assert!(p.exists(), "spill file must exist before drop");
    }

    let handles = Arc::new(handles);
    {
        let mut cursor = SpillMergeCursor::new(
            Arc::clone(&handles),
            4,
            I64AscKey { col_idx: 0 },
            all_runs,
            alloc.clone(),
        )
        .unwrap();
        let mut out_ts = AcVec::new_in(alloc.clone());
        let mut picks = Vec::new();
        let mut active_slices = Vec::new();
        let mut grouped = GroupedPicks::new();
        let mut scratch = MergeColScratch::new(alloc.clone());
        let mut out_data = AcVec::new_in(alloc.clone());
        let mut out_aux = AcVec::new_in(alloc.clone());
        let mut out_aux_i64 = AcVec::new_in(alloc.clone());
        let mut dummy_aux = AcVec::new_in(alloc.clone());
        let mut dummy_aux_i64 = AcVec::new_in(alloc.clone());

        let mut cursor_row = 0usize;
        loop {
            out_ts.clear();
            let got = cursor
                .next_chunk_with(17_500, &mut picks, &mut active_slices, None, |b, r| {
                    out_ts
                        .push(b[r])
                        .map_err(|_| crate::spill::SpillError::out_of_memory())
                })
                .unwrap();
            if got == 0 {
                break;
            }
            grouped.build(&picks, &active_slices).unwrap();

            // Column 1: remapped SYMBOL.
            cursor
                .materialize_column(
                    1,
                    SpillColKind::Fixed { elem_size: 4 },
                    &grouped,
                    &active_slices,
                    Some(&sym_remaps),
                    &mut out_data,
                    &mut dummy_aux,
                    &mut dummy_aux_i64,
                    &mut scratch,
                    None,
                )
                .unwrap();
            let got_syms: Vec<i32> = out_data
                .as_chunks::<4>()
                .0
                .iter()
                .map(|b| i32::from_le_bytes(*b))
                .collect();

            // Column 2: VARCHAR.
            cursor
                .materialize_column(
                    2,
                    SpillColKind::Varchar,
                    &grouped,
                    &active_slices,
                    None,
                    &mut out_data,
                    &mut out_aux,
                    &mut dummy_aux_i64,
                    &mut scratch,
                    None,
                )
                .unwrap();
            let got_vc: Vec<Option<Vec<u8>>> = (0..got)
                .map(|i| read_varchar(&out_aux, &out_data, i).map(|s| s.to_vec()))
                .collect();

            // Column 3: STRING.
            cursor
                .materialize_column(
                    3,
                    SpillColKind::String,
                    &grouped,
                    &active_slices,
                    None,
                    &mut out_data,
                    &mut dummy_aux,
                    &mut out_aux_i64,
                    &mut scratch,
                    None,
                )
                .unwrap();
            let got_str: Vec<Option<String>> = (0..got)
                .map(|i| read_string(&out_aux_i64, &out_data, i))
                .collect();

            for i in 0..got {
                let exp = &expected[cursor_row + i];
                assert_eq!(out_ts[i], exp.0, "ts mismatch at row {}", cursor_row + i);
                assert_eq!(got_syms[i], exp.3, "sym mismatch at row {}", cursor_row + i);
                assert_eq!(
                    got_vc[i],
                    exp.4,
                    "varchar mismatch at row {}",
                    cursor_row + i
                );
                assert_eq!(
                    got_str[i],
                    exp.5,
                    "string mismatch at row {}",
                    cursor_row + i
                );
            }
            cursor_row += got;
        }
        assert_eq!(cursor_row, expected.len());
    }

    drop(sym_remaps);
    drop(handles);
    for p in &spill_paths {
        assert!(!p.exists(), "spill file must be unlinked on Drop");
    }
    assert_eq!(
        alloc_state.rss_mem_used(),
        0,
        "spill leaked allocator memory"
    );
}

#[test]
fn test_spill_unsorted_zero_permute_order_and_64_run_o1_merge() {
    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    let mut handles = Vec::new();
    let mut all_runs = Vec::new();
    type UnsortedRow = (i64, u32, i32, Option<Vec<u8>>, Option<String>);
    let mut expected: Vec<UnsortedRow> = Vec::new();

    for w in 0u32..64 {
        let mut writer =
            SpillWriter::create(tmp.path(), w, SPILL_MIN_BLOCK_RAW_BYTES, alloc.clone()).unwrap();
        let n = 128usize;
        let mut ts = Vec::with_capacity(n);
        let mut vals = Vec::with_capacity(n * 4);
        let mut vc_aux = Vec::new();
        let mut vc_data = Vec::new();
        let mut str_aux = vec![0i64];
        let mut str_data = Vec::new();

        for i in 0..n {
            // Unsorted (reversed) timestamps in the source buffers.
            let t = ((n - 1 - i) as i64) * 64 + (w as i64);
            ts.push(t);
            let v = (w as i32) * 1_000 + (i as i32);
            vals.extend_from_slice(&v.to_le_bytes());
            let vc = if i % 5 == 0 {
                None
            } else if i % 2 == 0 {
                Some(format!("v{w}_{i}").into_bytes())
            } else {
                Some(format!("wide_payload_worker_{w}_idx_{i}_{}", "x".repeat(48)).into_bytes())
            };
            push_varchar(&mut vc_aux, &mut vc_data, vc.as_deref());
            let st = if i % 3 == 0 {
                None
            } else {
                Some(format!("s_{w}_{i}"))
            };
            push_string(&mut str_aux, &mut str_data, st.as_deref());
            expected.push((t, w, v, vc, st));
        }

        let order: Vec<u32> = (0..n as u32).rev().collect();
        let cols = [
            SpillColSlice::from_i64(&ts),
            SpillColSlice::Fixed { data: &vals, elem_size: 4 },
            SpillColSlice::Varchar { aux: &vc_aux, data: &vc_data },
            SpillColSlice::String { aux: &str_aux, data: &str_data },
        ];
        writer.spill_run(0, n, &cols, Some(&order), None).unwrap();
        let (handle, runs) = writer.finish().unwrap();
        let f_idx = handles.len();
        handles.push(handle);
        for run in runs {
            all_runs.push((f_idx, run));
        }
    }

    expected.sort_by_key(|e| (e.0, e.1));

    let handles = Arc::new(handles);
    {
        let mut cursor = SpillMergeCursor::new(
            Arc::clone(&handles),
            4,
            I64AscKey { col_idx: 0 },
            all_runs,
            alloc.clone(),
        )
        .unwrap();
        let mut out_ts = AcVec::new_in(alloc.clone());
        let mut picks = Vec::new();
        let mut active_slices = Vec::new();
        let mut grouped = GroupedPicks::new();
        let mut scratch = MergeColScratch::new(alloc.clone());
        let mut out_data = AcVec::new_in(alloc.clone());
        let mut out_aux = AcVec::new_in(alloc.clone());
        let mut out_aux_i64 = AcVec::new_in(alloc.clone());
        let mut dummy_aux = AcVec::new_in(alloc.clone());
        let mut dummy_aux_i64 = AcVec::new_in(alloc.clone());

        let mut offset = 0usize;
        loop {
            out_ts.clear();
            let got = cursor
                .next_chunk_with(1_000, &mut picks, &mut active_slices, None, |b, r| {
                    out_ts
                        .push(b[r])
                        .map_err(|_| crate::spill::SpillError::out_of_memory())
                })
                .unwrap();
            if got == 0 {
                break;
            }
            grouped.build(&picks, &active_slices).unwrap();
            cursor
                .materialize_column(
                    1,
                    SpillColKind::Fixed { elem_size: 4 },
                    &grouped,
                    &active_slices,
                    None,
                    &mut out_data,
                    &mut dummy_aux,
                    &mut dummy_aux_i64,
                    &mut scratch,
                    None,
                )
                .unwrap();
            let got_vals: Vec<i32> = out_data
                .as_chunks::<4>()
                .0
                .iter()
                .map(|b| i32::from_le_bytes(*b))
                .collect();

            cursor
                .materialize_column(
                    2,
                    SpillColKind::Varchar,
                    &grouped,
                    &active_slices,
                    None,
                    &mut out_data,
                    &mut out_aux,
                    &mut dummy_aux_i64,
                    &mut scratch,
                    None,
                )
                .unwrap();
            let got_vc: Vec<Option<Vec<u8>>> = (0..got)
                .map(|i| read_varchar(&out_aux, &out_data, i).map(|s| s.to_vec()))
                .collect();

            cursor
                .materialize_column(
                    3,
                    SpillColKind::String,
                    &grouped,
                    &active_slices,
                    None,
                    &mut out_data,
                    &mut dummy_aux,
                    &mut out_aux_i64,
                    &mut scratch,
                    None,
                )
                .unwrap();
            let got_str: Vec<Option<String>> = (0..got)
                .map(|i| read_string(&out_aux_i64, &out_data, i))
                .collect();

            for i in 0..got {
                let exp = &expected[offset + i];
                assert_eq!(out_ts[i], exp.0);
                assert_eq!(got_vals[i], exp.2);
                assert_eq!(got_vc[i], exp.3);
                assert_eq!(got_str[i], exp.4);
            }
            offset += got;
        }
        assert_eq!(offset, expected.len());
    }

    drop(handles);
    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_spill_cancellation_aborts_cleanly_and_unlinks() {
    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    let mut writer = SpillWriter::create(tmp.path(), 0, SPILL_MAX_BLOCK_RAW_BYTES, alloc).unwrap();
    let spill_path = writer.path.clone();
    assert!(spill_path.exists());
    let flag = AtomicBool::new(true);
    let ts = [1i64, 2, 3];
    let cols = [SpillColSlice::from_i64(&ts)];
    let err = writer
        .spill_run(0, 3, &cols, None, Some(&flag))
        .unwrap_err();
    assert!(err.is_cancelled());
    drop(writer);
    assert!(!spill_path.exists());
    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_ram_first_spill_zero_disk_files_and_exact_capacity() {
    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();
    let lazy_dir = tmp.path().join("never_created_spill_dir");
    let ram_budget = Arc::new(AtomicUsize::new(64 * 1024 * 1024));

    let mut writer = SpillWriter::create_with_ram_budget(
        &lazy_dir,
        0,
        SPILL_MAX_BLOCK_RAW_BYTES,
        Some(Arc::clone(&ram_budget)),
        alloc.clone(),
    )
    .unwrap();

    let n = 4_096usize;
    let ts: Vec<i64> = (0..n as i64).map(|i| i * 10).collect();
    let mut vals = Vec::with_capacity(n * 4);
    let mut vc_aux = Vec::new();
    let mut vc_data = Vec::new();
    for i in 0..n {
        vals.extend_from_slice(&(i as i32).to_le_bytes());
        let s = format!("ram_first_payload_{i:06}_value");
        push_varchar(&mut vc_aux, &mut vc_data, Some(s.as_bytes()));
    }
    let cols = [
        SpillColSlice::from_i64(&ts),
        SpillColSlice::Fixed { data: &vals, elem_size: 4 },
        SpillColSlice::Varchar { aux: &vc_aux, data: &vc_data },
    ];
    writer.spill_run(0, n, &cols, None, None).unwrap();

    let (handle, runs) = writer.finish().unwrap();
    assert!(
        handle.path().is_none(),
        "pure-RAM spill must not create a disk file"
    );
    assert!(
        !lazy_dir.exists(),
        "pure-RAM spill must not even create spill dir"
    );
    assert!(handle.ram_block_count() > 0);
    assert!(handle.ram_end_offset() > 0);

    let handles = Arc::new(vec![handle]);
    let run_inputs: Vec<(usize, SpillRunMeta)> = runs.into_iter().map(|r| (0, r)).collect();
    {
        let mut cursor = SpillMergeCursor::new(
            Arc::clone(&handles),
            3,
            I64AscKey { col_idx: 0 },
            run_inputs,
            alloc.clone(),
        )
        .unwrap();
        let mut out_ts = AcVec::new_in(alloc.clone());
        let mut picks = Vec::new();
        let mut active_slices = Vec::new();
        let mut grouped = GroupedPicks::new();
        let mut scratch = MergeColScratch::new(alloc.clone());
        let mut out_data = AcVec::new_in(alloc.clone());
        let mut out_aux = AcVec::new_in(alloc.clone());
        let mut dummy_aux_i64 = AcVec::new_in(alloc.clone());

        let got = cursor
            .next_chunk_with(n, &mut picks, &mut active_slices, None, |b, r| {
                out_ts
                    .push(b[r])
                    .map_err(|_| crate::spill::SpillError::out_of_memory())
            })
            .unwrap();
        assert_eq!(got, n);
        grouped.build(&picks, &active_slices).unwrap();
        cursor
            .materialize_column(
                1,
                SpillColKind::Fixed { elem_size: 4 },
                &grouped,
                &active_slices,
                None,
                &mut out_data,
                &mut out_aux,
                &mut dummy_aux_i64,
                &mut scratch,
                None,
            )
            .unwrap();
        for i in 0..n {
            assert_eq!(out_ts[i], (i as i64) * 10);
            let got_v = i32::from_le_bytes(out_data[i * 4..i * 4 + 4].try_into().unwrap());
            assert_eq!(got_v, i as i32);
        }
    }
    drop(handles);
    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_ram_first_hybrid_split_and_oom_fallback() {
    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    // RAM budget fits at least the first run's block (~22 KiB compressed) then overflows to disk.
    let ram_budget = Arc::new(AtomicUsize::new(48 * 1024));
    let mut writer = SpillWriter::create_with_ram_budget(
        tmp.path(),
        0,
        SPILL_MIN_BLOCK_RAW_BYTES,
        Some(Arc::clone(&ram_budget)),
        alloc.clone(),
    )
    .unwrap();

    let mut expected = Vec::new();
    for run_id in 0..4i64 {
        let n = 4_000usize;
        let ts: Vec<i64> = (0..n as i64).map(|i| i * 4 + run_id).collect();
        let mut vals = Vec::with_capacity(n * 4);
        for (i, &t) in ts.iter().enumerate() {
            let v = (run_id as i32) * 100_000 + (i as i32);
            vals.extend_from_slice(&v.to_le_bytes());
            expected.push((t, v));
        }
        let cols = [
            SpillColSlice::from_i64(&ts),
            SpillColSlice::Fixed { data: &vals, elem_size: 4 },
        ];
        writer.spill_run(0, n, &cols, None, None).unwrap();
    }
    expected.sort_by_key(|e| e.0);

    let (handle, runs) = writer.finish().unwrap();
    let disk_path = handle
        .path()
        .expect("hybrid spill must create disk file after RAM budget exhausted")
        .to_path_buf();
    assert!(handle.ram_block_count() >= 1);
    assert!(handle.ram_end_offset() > 0);
    assert!(disk_path.exists());

    let handles = Arc::new(vec![handle]);
    let run_inputs: Vec<(usize, SpillRunMeta)> = runs.into_iter().map(|r| (0, r)).collect();
    {
        let mut cursor = SpillMergeCursor::new(
            Arc::clone(&handles),
            2,
            I64AscKey { col_idx: 0 },
            run_inputs,
            alloc.clone(),
        )
        .unwrap();
        let mut out_ts = AcVec::new_in(alloc.clone());
        let mut picks = Vec::new();
        let mut active_slices = Vec::new();
        let mut grouped = GroupedPicks::new();
        let mut scratch = MergeColScratch::new(alloc.clone());
        let mut out_data = AcVec::new_in(alloc.clone());
        let mut dummy_aux = AcVec::new_in(alloc.clone());
        let mut dummy_aux_i64 = AcVec::new_in(alloc.clone());

        let mut pos = 0usize;
        loop {
            out_ts.clear();
            let got = cursor
                .next_chunk_with(2_048, &mut picks, &mut active_slices, None, |b, r| {
                    out_ts
                        .push(b[r])
                        .map_err(|_| crate::spill::SpillError::out_of_memory())
                })
                .unwrap();
            if got == 0 {
                break;
            }
            grouped.build(&picks, &active_slices).unwrap();
            cursor
                .materialize_column(
                    1,
                    SpillColKind::Fixed { elem_size: 4 },
                    &grouped,
                    &active_slices,
                    None,
                    &mut out_data,
                    &mut dummy_aux,
                    &mut dummy_aux_i64,
                    &mut scratch,
                    None,
                )
                .unwrap();
            for i in 0..got {
                let got_v = i32::from_le_bytes(out_data[i * 4..i * 4 + 4].try_into().unwrap());
                assert_eq!((out_ts[i], got_v), expected[pos + i]);
            }
            pos += got;
        }
        assert_eq!(pos, expected.len());
    }
    drop(handles);
    assert!(
        !disk_path.exists(),
        "drop must unlink lazily created spill file"
    );
    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_u64_fixed_bytes_and_var_bytes_keys_asc_and_desc() {
    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    // Test odd run counts (1, 3, 5, 7) for loser tree + single-run fast path correctness.
    for &num_runs in &[1usize, 3, 5, 7] {
        for &dir in &[SortDirection::Asc, SortDirection::Desc] {
            // 1. U64Key (exact inline single-word normalized key).
            {
                let mut handles = Vec::new();
                let mut run_inputs = Vec::new();
                let mut expected: Vec<(u64, u32, i32)> = Vec::new();
                for w in 0..num_runs as u32 {
                    let mut writer = SpillWriter::create_with_ram_budget(
                        tmp.path(),
                        w,
                        SPILL_MIN_BLOCK_RAW_BYTES,
                        Some(Arc::new(AtomicUsize::new(16 * 1024 * 1024))),
                        alloc.clone(),
                    )
                    .unwrap();
                    let mut rows: Vec<(u64, i32)> = (0..120u64)
                        .map(|i| {
                            let k = match i % 5 {
                                0 => 0,
                                1 => u64::MAX,
                                _ => (i * 17 + (w as u64) * 3) ^ 0x5555_0000_0000_0000,
                            };
                            (k, (w as i32) * 1000 + i as i32)
                        })
                        .collect();
                    rows.sort_by(|a, b| match dir {
                        SortDirection::Asc => a.0.cmp(&b.0),
                        SortDirection::Desc => b.0.cmp(&a.0),
                    });
                    let keys: Vec<u64> = rows.iter().map(|r| r.0).collect();
                    let mut vals = Vec::with_capacity(rows.len() * 4);
                    for &(k, v) in &rows {
                        vals.extend_from_slice(&v.to_le_bytes());
                        expected.push((k, w, v));
                    }
                    let cols = [
                        SpillColSlice::from_u64(&keys),
                        SpillColSlice::Fixed { data: &vals, elem_size: 4 },
                    ];
                    writer.spill_run(0, rows.len(), &cols, None, None).unwrap();
                    let (h, rs) = writer.finish().unwrap();
                    let f = handles.len();
                    handles.push(h);
                    for r in rs {
                        run_inputs.push((f, r));
                    }
                }
                expected.sort_by(|a, b| {
                    let ord = match dir {
                        SortDirection::Asc => a.0.cmp(&b.0),
                        SortDirection::Desc => b.0.cmp(&a.0),
                    };
                    ord.then_with(|| a.1.cmp(&b.1))
                });

                let mut cursor = SpillMergeCursor::new(
                    Arc::new(handles),
                    2,
                    U64Key { col_idx: 0, direction: dir },
                    run_inputs,
                    alloc.clone(),
                )
                .unwrap();
                let mut picks = Vec::new();
                let mut slices = Vec::new();
                let mut grouped = GroupedPicks::new();
                let mut scratch = MergeColScratch::new(alloc.clone());
                let mut out_k = AcVec::new_in(alloc.clone());
                let mut out_v = AcVec::new_in(alloc.clone());
                let mut da = AcVec::new_in(alloc.clone());
                let mut di = AcVec::new_in(alloc.clone());
                let mut pos = 0usize;
                loop {
                    let got = cursor
                        .next_chunk(97, &mut picks, &mut slices, None)
                        .unwrap();
                    if got == 0 {
                        break;
                    }
                    grouped.build(&picks, &slices).unwrap();
                    cursor
                        .materialize_column(
                            0,
                            SpillColKind::Fixed { elem_size: 8 },
                            &grouped,
                            &slices,
                            None,
                            &mut out_k,
                            &mut da,
                            &mut di,
                            &mut scratch,
                            None,
                        )
                        .unwrap();
                    cursor
                        .materialize_column(
                            1,
                            SpillColKind::Fixed { elem_size: 4 },
                            &grouped,
                            &slices,
                            None,
                            &mut out_v,
                            &mut da,
                            &mut di,
                            &mut scratch,
                            None,
                        )
                        .unwrap();
                    for i in 0..got {
                        let k = u64::from_le_bytes(out_k[i * 8..i * 8 + 8].try_into().unwrap());
                        let v = i32::from_le_bytes(out_v[i * 4..i * 4 + 4].try_into().unwrap());
                        assert_eq!((k, v), (expected[pos + i].0, expected[pos + i].2));
                    }
                    pos += got;
                }
                assert_eq!(pos, expected.len());
            }

            // 2. FixedBytesKey (16-byte keys with deliberate 8-byte prefix ties).
            {
                let mut handles = Vec::new();
                let mut run_inputs = Vec::new();
                let mut expected: Vec<([u8; 16], u32, i32)> = Vec::new();
                for w in 0..num_runs as u32 {
                    let mut writer = SpillWriter::create_with_ram_budget(
                        tmp.path(),
                        w,
                        SPILL_MIN_BLOCK_RAW_BYTES,
                        Some(Arc::new(AtomicUsize::new(16 * 1024 * 1024))),
                        alloc.clone(),
                    )
                    .unwrap();
                    let mut rows: Vec<([u8; 16], i32)> = (0..80usize)
                        .map(|i| {
                            let mut k = [0u8; 16];
                            // Share identical 8-byte prefix across groups to force suffix compare!
                            k[0..8].copy_from_slice(&((i / 4) as u64).to_be_bytes());
                            k[8..16].copy_from_slice(
                                &(((i % 4) * 10 + w as usize) as u64).to_be_bytes(),
                            );
                            (k, (w as i32) * 100 + i as i32)
                        })
                        .collect();
                    rows.sort_by(|a, b| match dir {
                        SortDirection::Asc => a.0.cmp(&b.0),
                        SortDirection::Desc => b.0.cmp(&a.0),
                    });
                    let mut k_bytes = Vec::with_capacity(rows.len() * 16);
                    let mut vals = Vec::with_capacity(rows.len() * 4);
                    for &(k, v) in &rows {
                        k_bytes.extend_from_slice(&k);
                        vals.extend_from_slice(&v.to_le_bytes());
                        expected.push((k, w, v));
                    }
                    let cols = [
                        SpillColSlice::Fixed { data: &k_bytes, elem_size: 16 },
                        SpillColSlice::Fixed { data: &vals, elem_size: 4 },
                    ];
                    writer.spill_run(0, rows.len(), &cols, None, None).unwrap();
                    let (h, rs) = writer.finish().unwrap();
                    let f = handles.len();
                    handles.push(h);
                    for r in rs {
                        run_inputs.push((f, r));
                    }
                }
                expected.sort_by(|a, b| {
                    let ord = match dir {
                        SortDirection::Asc => a.0.cmp(&b.0),
                        SortDirection::Desc => b.0.cmp(&a.0),
                    };
                    ord.then_with(|| a.1.cmp(&b.1))
                });

                let mut cursor = SpillMergeCursor::new(
                    Arc::new(handles),
                    2,
                    FixedBytesKey { col_idx: 0, key_len: 16, direction: dir },
                    run_inputs,
                    alloc.clone(),
                )
                .unwrap();
                let mut picks = Vec::new();
                let mut slices = Vec::new();
                let mut grouped = GroupedPicks::new();
                let mut scratch = MergeColScratch::new(alloc.clone());
                let mut out_k = AcVec::new_in(alloc.clone());
                let mut da = AcVec::new_in(alloc.clone());
                let mut di = AcVec::new_in(alloc.clone());
                let mut pos = 0usize;
                loop {
                    let got = cursor
                        .next_chunk(64, &mut picks, &mut slices, None)
                        .unwrap();
                    if got == 0 {
                        break;
                    }
                    grouped.build(&picks, &slices).unwrap();
                    cursor
                        .materialize_column(
                            0,
                            SpillColKind::Fixed { elem_size: 16 },
                            &grouped,
                            &slices,
                            None,
                            &mut out_k,
                            &mut da,
                            &mut di,
                            &mut scratch,
                            None,
                        )
                        .unwrap();
                    for i in 0..got {
                        assert_eq!(&out_k[i * 16..i * 16 + 16], &expected[pos + i].0);
                    }
                    pos += got;
                }
                assert_eq!(pos, expected.len());
            }

            // 3. VarBytesKey (variable-length keys with empty, trailing 0x00, and >8B prefix ties).
            {
                let mut handles = Vec::new();
                let mut run_inputs = Vec::new();
                let mut expected: Vec<(Vec<u8>, u32)> = Vec::new();
                for w in 0..num_runs as u32 {
                    let mut writer = SpillWriter::create_with_ram_budget(
                        tmp.path(),
                        w,
                        SPILL_MIN_BLOCK_RAW_BYTES,
                        Some(Arc::new(AtomicUsize::new(16 * 1024 * 1024))),
                        alloc.clone(),
                    )
                    .unwrap();
                    let mut keys: Vec<Vec<u8>> = vec![
                        vec![],
                        vec![0],
                        vec![0, 0],
                        b"a".to_vec(),
                        b"a\0".to_vec(),
                        b"a\x01".to_vec(),
                        format!("same_8bp_suffix_{w}_a").into_bytes(),
                        format!("same_8bp_suffix_{w}_b").into_bytes(),
                        vec![0xFF; 10],
                    ];
                    keys.sort_by(|a, b| match dir {
                        SortDirection::Asc => a.cmp(b),
                        SortDirection::Desc => b.cmp(a),
                    });
                    let mut aux = vec![0i64];
                    let mut data = Vec::new();
                    for k in &keys {
                        data.extend_from_slice(k);
                        aux.push(data.len() as i64);
                        expected.push((k.clone(), w));
                    }
                    let cols = [SpillColSlice::Binary { aux: &aux, data: &data }];
                    writer.spill_run(0, keys.len(), &cols, None, None).unwrap();
                    let (h, rs) = writer.finish().unwrap();
                    let f = handles.len();
                    handles.push(h);
                    for r in rs {
                        run_inputs.push((f, r));
                    }
                }
                expected.sort_by(|a, b| {
                    let ord = match dir {
                        SortDirection::Asc => a.0.cmp(&b.0),
                        SortDirection::Desc => b.0.cmp(&a.0),
                    };
                    ord.then_with(|| a.1.cmp(&b.1))
                });

                let mut cursor = SpillMergeCursor::new(
                    Arc::new(handles),
                    1,
                    VarBytesKey { col_idx: 0, direction: dir },
                    run_inputs,
                    alloc.clone(),
                )
                .unwrap();
                let mut picks = Vec::new();
                let mut slices = Vec::new();
                let mut got_keys = Vec::new();
                loop {
                    let got = cursor
                        .next_chunk_with(13, &mut picks, &mut slices, None, |blk, r| {
                            got_keys.push(blk.slice(r).to_vec());
                            Ok(())
                        })
                        .unwrap();
                    if got == 0 {
                        break;
                    }
                }
                let exp_keys: Vec<Vec<u8>> = expected.into_iter().map(|e| e.0).collect();
                assert_eq!(got_keys, exp_keys);
            }
        }
    }

    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_composite_key_multi_column_nulls_and_array_payload() {
    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    // Multi-column key: (col 0: I32 DESC NULLS LAST, col 1: VARCHAR ASC NULLS FIRST, col 2: F64 ASC NULLS LAST)
    // Plus payload columns: col 3: ARRAY(DOUBLE[]), col 4: BINARY.
    let spec = CompositeKeySpec::new(vec![
        KeyColumn {
            col_idx: 0,
            col_type: KeyColType::I32,
            direction: SortDirection::Desc,
            null_order: NullOrder::NullsLast,
        },
        KeyColumn {
            col_idx: 1,
            col_type: KeyColType::Varchar,
            direction: SortDirection::Asc,
            null_order: NullOrder::NullsFirst,
        },
        KeyColumn {
            col_idx: 2,
            col_type: KeyColType::F64,
            direction: SortDirection::Asc,
            null_order: NullOrder::NullsLast,
        },
    ]);

    #[derive(Clone, Debug)]
    struct Row {
        k0: Option<i32>,
        k1: Option<Vec<u8>>,
        k2: Option<f64>,
        arr: Option<Vec<f64>>,
        bin: Option<Vec<u8>>,
        worker: u32,
    }

    fn cmp_row(a: &Row, b: &Row) -> CmpOrdering {
        let c0 = match (a.k0, b.k0) {
            (None, None) => CmpOrdering::Equal,
            (None, Some(_)) => CmpOrdering::Greater, // NULLS LAST
            (Some(_), None) => CmpOrdering::Less,
            (Some(x), Some(y)) => y.cmp(&x), // DESC
        };
        if c0 != CmpOrdering::Equal {
            return c0;
        }
        let c1 = match (&a.k1, &b.k1) {
            (None, None) => CmpOrdering::Equal,
            (None, Some(_)) => CmpOrdering::Less, // NULLS FIRST
            (Some(_), None) => CmpOrdering::Greater,
            (Some(x), Some(y)) => x.cmp(y), // ASC
        };
        if c1 != CmpOrdering::Equal {
            return c1;
        }
        let norm = |f: f64| if f == 0.0 { 0.0f64 } else { f };
        let c2 = match (
            a.k2.filter(|f| f.is_finite()),
            b.k2.filter(|f| f.is_finite()),
        ) {
            (None, None) => CmpOrdering::Equal,
            (None, Some(_)) => CmpOrdering::Greater, // NULLS LAST (+/-Inf & NaN are NULL in QuestDB SQL)
            (Some(_), None) => CmpOrdering::Less,
            (Some(x), Some(y)) => norm(x).total_cmp(&norm(y)), // ASC
        };
        c2.then_with(|| a.worker.cmp(&b.worker))
    }

    let k0_vals = [Some(100), Some(10), Some(-5), Some(i32::MIN + 1), None];
    let k1_vals: [Option<&[u8]>; 6] = [
        None,
        Some(b""),
        Some(b"a"),
        Some(b"a\0"),
        Some(b"long_prefix_12345_alpha"),
        Some(b"long_prefix_12345_beta_\xF0\x9F\xA6\x80"),
    ];
    let k2_vals = [
        Some(f64::NEG_INFINITY),
        Some(-1.5),
        Some(-0.0),
        Some(0.0),
        Some(42.25),
        Some(f64::INFINITY),
        None,
    ];

    let mut handles = Vec::new();
    let mut run_inputs = Vec::new();
    let mut all_expected = Vec::new();

    for w in 0u32..5 {
        let mut rows = Vec::new();
        for (i, &k0) in k0_vals.iter().enumerate() {
            for (j, &k1) in k1_vals.iter().enumerate() {
                let k2 = k2_vals[(i + j + w as usize) % k2_vals.len()];
                let arr = match (i + j + w as usize) % 3 {
                    0 => None,
                    1 => Some(vec![]),
                    _ => Some(vec![w as f64, i as f64, j as f64 + 0.5]),
                };
                let bin = match (i + j) % 3 {
                    0 => None,
                    1 => Some(vec![]),
                    _ => Some(vec![w as u8, i as u8, j as u8, 0xAB]),
                };
                rows.push(Row {
                    k0,
                    k1: k1.map(|s| s.to_vec()),
                    k2,
                    arr,
                    bin,
                    worker: w,
                });
            }
        }
        // Sort via permutation to also test zero-permute Array + Composite spilling!
        let mut order: Vec<u32> = (0..rows.len() as u32).collect();
        order.sort_by(|&a, &b| cmp_row(&rows[a as usize], &rows[b as usize]));

        let mut c0 = Vec::with_capacity(rows.len() * 4);
        let mut c1_aux = Vec::new();
        let mut c1_data = Vec::new();
        let mut c2 = Vec::with_capacity(rows.len() * 8);
        let mut c3_aux = Vec::new();
        let mut c3_data = Vec::new();
        let mut c4_aux = vec![0i64];
        let mut c4_data = Vec::new();

        for r in &rows {
            c0.extend_from_slice(&r.k0.unwrap_or(nulls::INT).to_le_bytes());
            push_varchar(&mut c1_aux, &mut c1_data, r.k1.as_deref());
            c2.extend_from_slice(&r.k2.unwrap_or(f64::NAN).to_le_bytes());
            push_array_1d_f64(&mut c3_aux, &mut c3_data, r.arr.as_deref());
            push_binary(&mut c4_aux, &mut c4_data, r.bin.as_deref());
        }
        for &idx in &order {
            all_expected.push(rows[idx as usize].clone());
        }

        let mut writer = SpillWriter::create_with_ram_budget(
            tmp.path(),
            w,
            SPILL_MIN_BLOCK_RAW_BYTES,
            Some(Arc::new(AtomicUsize::new(8 * 1024 * 1024))),
            alloc.clone(),
        )
        .unwrap();
        let cols = [
            SpillColSlice::Fixed { data: &c0, elem_size: 4 },
            SpillColSlice::Varchar { aux: &c1_aux, data: &c1_data },
            SpillColSlice::Fixed { data: &c2, elem_size: 8 },
            SpillColSlice::Array { aux: &c3_aux, data: &c3_data },
            SpillColSlice::Binary { aux: &c4_aux, data: &c4_data },
        ];
        writer
            .spill_run(0, rows.len(), &cols, Some(&order), None)
            .unwrap();
        let (h, rs) = writer.finish().unwrap();
        let f = handles.len();
        handles.push(h);
        for r in rs {
            run_inputs.push((f, r));
        }
    }

    all_expected.sort_by(cmp_row);

    let handles = Arc::new(handles);
    {
        let mut cursor =
            SpillMergeCursor::new(Arc::clone(&handles), 5, spec, run_inputs, alloc.clone())
                .unwrap();
        let mut picks = Vec::new();
        let mut slices = Vec::new();
        let mut grouped = GroupedPicks::new();

        let mut pos = 0usize;
        loop {
            let got = cursor
                .next_chunk(53, &mut picks, &mut slices, None)
                .unwrap();
            if got == 0 {
                break;
            }
            grouped.build(&picks, &slices).unwrap();

            // Materialize all 5 columns in parallel across Rayon threads to test thread safety!
            let kinds = [
                SpillColKind::Fixed { elem_size: 4 },
                SpillColKind::Varchar,
                SpillColKind::Fixed { elem_size: 8 },
                SpillColKind::Array,
                SpillColKind::Binary,
            ];
            let results: Vec<(AcVec<u8>, AcVec<u8>, AcVec<i64>)> = (0..5usize)
                .into_par_iter()
                .map(|c| {
                    let mut sc = MergeColScratch::new(alloc.clone());
                    let mut od = AcVec::new_in(alloc.clone());
                    let mut oa = AcVec::new_in(alloc.clone());
                    let mut oi = AcVec::new_in(alloc.clone());
                    cursor
                        .materialize_column(
                            c, kinds[c], &grouped, &slices, None, &mut od, &mut oa, &mut oi,
                            &mut sc, None,
                        )
                        .unwrap();
                    (od, oa, oi)
                })
                .collect();

            for i in 0..got {
                let exp = &all_expected[pos + i];
                let got_k0 = i32::from_le_bytes(results[0].0[i * 4..i * 4 + 4].try_into().unwrap());
                assert_eq!(got_k0, exp.k0.unwrap_or(nulls::INT));
                let got_k1 = read_varchar(&results[1].1, &results[1].0, i).map(|s| s.to_vec());
                assert_eq!(got_k1, exp.k1);
                let got_k2 = f64::from_le_bytes(results[2].0[i * 8..i * 8 + 8].try_into().unwrap());
                match exp.k2 {
                    None => assert!(got_k2.is_nan()),
                    Some(ef) => {
                        if ef == 0.0 {
                            assert_eq!(got_k2, 0.0);
                        } else {
                            assert_eq!(got_k2.to_bits(), ef.to_bits());
                        }
                    }
                }
                let got_arr = read_array_1d_f64(&results[3].1, &results[3].0, i);
                assert_eq!(got_arr, exp.arr);
                let got_bin = read_binary(&results[4].2, &results[4].0, i).map(|s| s.to_vec());
                assert_eq!(got_bin, exp.bin);
            }
            pos += got;
        }
        assert_eq!(pos, all_expected.len());
    }

    drop(handles);
    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_composite_key_wide_types_uuid_decimal_ipv4_string_binary() {
    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    // Test UUID, IPv4 (U32), Decimal128, String (UTF-16), Binary (with NULLs) across 3 runs.
    let spec = CompositeKeySpec::new(vec![
        KeyColumn {
            col_idx: 0,
            col_type: KeyColType::Uuid,
            direction: SortDirection::Asc,
            null_order: NullOrder::NullsFirst,
        },
        KeyColumn {
            col_idx: 1,
            col_type: KeyColType::Decimal128,
            direction: SortDirection::Desc,
            null_order: NullOrder::NullsLast,
        },
        KeyColumn {
            col_idx: 2,
            col_type: KeyColType::U32,
            direction: SortDirection::Asc,
            null_order: NullOrder::NullsFirst,
        },
        KeyColumn {
            col_idx: 3,
            col_type: KeyColType::String,
            direction: SortDirection::Asc,
            null_order: NullOrder::NullsLast,
        },
        KeyColumn {
            col_idx: 4,
            col_type: KeyColType::Binary,
            direction: SortDirection::Desc,
            null_order: NullOrder::NullsFirst,
        },
    ]);

    #[derive(Clone, Debug)]
    struct WideRow {
        uuid: Option<(u64, u64)>, // (hi, lo)
        dec128: Option<(i64, u64)>,
        ipv4: Option<u32>,
        str_val: Option<String>,
        bin_val: Option<Vec<u8>>,
    }

    fn cmp_wide(a: &WideRow, b: &WideRow) -> CmpOrdering {
        let c0 = match (a.uuid, b.uuid) {
            (None, None) => CmpOrdering::Equal,
            (None, Some(_)) => CmpOrdering::Less,
            (Some(_), None) => CmpOrdering::Greater,
            (Some(x), Some(y)) => x.cmp(&y),
        };
        if c0 != CmpOrdering::Equal {
            return c0;
        }
        let c1 = match (a.dec128, b.dec128) {
            (None, None) => CmpOrdering::Equal,
            (None, Some(_)) => CmpOrdering::Greater,
            (Some(_), None) => CmpOrdering::Less,
            (Some(x), Some(y)) => y.cmp(&x),
        };
        if c1 != CmpOrdering::Equal {
            return c1;
        }
        let c2 = match (a.ipv4, b.ipv4) {
            (None, None) => CmpOrdering::Equal,
            (None, Some(_)) => CmpOrdering::Less,
            (Some(_), None) => CmpOrdering::Greater,
            (Some(x), Some(y)) => x.cmp(&y),
        };
        if c2 != CmpOrdering::Equal {
            return c2;
        }
        let c3 = match (&a.str_val, &b.str_val) {
            (None, None) => CmpOrdering::Equal,
            (None, Some(_)) => CmpOrdering::Greater,
            (Some(_), None) => CmpOrdering::Less,
            (Some(x), Some(y)) => x.encode_utf16().cmp(y.encode_utf16()),
        };
        if c3 != CmpOrdering::Equal {
            return c3;
        }
        match (&a.bin_val, &b.bin_val) {
            (None, None) => CmpOrdering::Equal,
            (None, Some(_)) => CmpOrdering::Less,
            (Some(_), None) => CmpOrdering::Greater,
            (Some(x), Some(y)) => y.cmp(x),
        }
    }

    let sample_rows = [
        WideRow {
            uuid: None,
            dec128: Some((-1, u64::MAX)),
            ipv4: None,
            str_val: None,
            bin_val: None,
        },
        WideRow {
            uuid: Some((0, 1)),
            dec128: Some((-5, 10)),
            ipv4: Some(0x8000_0001), // > i32::MAX (tests unsigned IPv4!)
            str_val: Some("alpha_€".into()),
            bin_val: Some(vec![1, 2, 3]),
        },
        WideRow {
            uuid: Some((0, 1)),
            dec128: Some((5, 0)),
            ipv4: Some(1),
            str_val: Some("alpha_a".into()),
            bin_val: Some(vec![1, 2]),
        },
        WideRow {
            uuid: Some((0, 1)),
            dec128: None,
            ipv4: Some(u32::MAX),
            str_val: Some("".into()),
            bin_val: Some(vec![]),
        },
        WideRow {
            uuid: Some((u64::MAX, 0)),
            dec128: Some((i64::MAX, u64::MAX)),
            ipv4: Some(10),
            str_val: None,
            bin_val: None,
        },
    ];

    let mut handles = Vec::new();
    let mut run_inputs = Vec::new();
    let mut expected = Vec::new();

    for w in 0u32..3 {
        let mut rows: Vec<WideRow> = sample_rows
            .iter()
            .enumerate()
            .filter(|(idx, _)| (idx + w as usize).is_multiple_of(2) || *idx == 0)
            .map(|(_, r)| r.clone())
            .collect();
        rows.sort_by(cmp_wide);
        expected.extend(rows.iter().cloned());

        let mut c0 = Vec::new();
        let mut c1 = Vec::new();
        let mut c2 = Vec::new();
        let mut c3_aux = vec![0i64];
        let mut c3_data = Vec::new();
        let mut c4_aux = vec![0i64];
        let mut c4_data = Vec::new();
        for r in &rows {
            match r.uuid {
                None => {
                    c0.extend_from_slice(&(i64::MIN as u64).to_le_bytes());
                    c0.extend_from_slice(&(i64::MIN as u64).to_le_bytes());
                }
                Some((hi, lo)) => {
                    c0.extend_from_slice(&lo.to_le_bytes());
                    c0.extend_from_slice(&hi.to_le_bytes());
                }
            }
            match r.dec128 {
                None => {
                    c1.extend_from_slice(&i64::MIN.to_le_bytes());
                    c1.extend_from_slice(&0u64.to_le_bytes());
                }
                Some((hi, lo)) => {
                    c1.extend_from_slice(&hi.to_le_bytes());
                    c1.extend_from_slice(&lo.to_le_bytes());
                }
            }
            c2.extend_from_slice(&r.ipv4.unwrap_or(0).to_le_bytes());
            push_string(&mut c3_aux, &mut c3_data, r.str_val.as_deref());
            push_binary(&mut c4_aux, &mut c4_data, r.bin_val.as_deref());
        }

        let mut writer =
            SpillWriter::create(tmp.path(), w, SPILL_MIN_BLOCK_RAW_BYTES, alloc.clone()).unwrap();
        let cols = [
            SpillColSlice::Fixed { data: &c0, elem_size: 16 },
            SpillColSlice::Fixed { data: &c1, elem_size: 16 },
            SpillColSlice::Fixed { data: &c2, elem_size: 4 },
            SpillColSlice::String { aux: &c3_aux, data: &c3_data },
            SpillColSlice::Binary { aux: &c4_aux, data: &c4_data },
        ];
        writer.spill_run(0, rows.len(), &cols, None, None).unwrap();
        let (h, rs) = writer.finish().unwrap();
        let f = handles.len();
        handles.push(h);
        for r in rs {
            run_inputs.push((f, r));
        }
    }

    expected.sort_by(cmp_wide);

    let handles = Arc::new(handles);
    {
        let mut cursor =
            SpillMergeCursor::new(Arc::clone(&handles), 5, spec, run_inputs, alloc.clone())
                .unwrap();
        let mut picks = Vec::new();
        let mut slices = Vec::new();
        let mut grouped = GroupedPicks::new();
        let mut scratch = MergeColScratch::new(alloc.clone());
        let mut od0 = AcVec::new_in(alloc.clone());
        let mut od1 = AcVec::new_in(alloc.clone());
        let mut od2 = AcVec::new_in(alloc.clone());
        let mut od3 = AcVec::new_in(alloc.clone());
        let mut oi3 = AcVec::new_in(alloc.clone());
        let mut od4 = AcVec::new_in(alloc.clone());
        let mut oi4 = AcVec::new_in(alloc.clone());
        let mut da = AcVec::new_in(alloc.clone());
        let mut di = AcVec::new_in(alloc.clone());

        let got = cursor
            .next_chunk(100, &mut picks, &mut slices, None)
            .unwrap();
        assert_eq!(got, expected.len());
        grouped.build(&picks, &slices).unwrap();
        cursor
            .materialize_column(
                0,
                SpillColKind::Fixed { elem_size: 16 },
                &grouped,
                &slices,
                None,
                &mut od0,
                &mut da,
                &mut di,
                &mut scratch,
                None,
            )
            .unwrap();
        cursor
            .materialize_column(
                1,
                SpillColKind::Fixed { elem_size: 16 },
                &grouped,
                &slices,
                None,
                &mut od1,
                &mut da,
                &mut di,
                &mut scratch,
                None,
            )
            .unwrap();
        cursor
            .materialize_column(
                2,
                SpillColKind::Fixed { elem_size: 4 },
                &grouped,
                &slices,
                None,
                &mut od2,
                &mut da,
                &mut di,
                &mut scratch,
                None,
            )
            .unwrap();
        cursor
            .materialize_column(
                3,
                SpillColKind::String,
                &grouped,
                &slices,
                None,
                &mut od3,
                &mut da,
                &mut oi3,
                &mut scratch,
                None,
            )
            .unwrap();
        cursor
            .materialize_column(
                4,
                SpillColKind::Binary,
                &grouped,
                &slices,
                None,
                &mut od4,
                &mut da,
                &mut oi4,
                &mut scratch,
                None,
            )
            .unwrap();

        for i in 0..got {
            let lo = u64::from_le_bytes(od0[i * 16..i * 16 + 8].try_into().unwrap());
            let hi = u64::from_le_bytes(od0[i * 16 + 8..i * 16 + 16].try_into().unwrap());
            let got_uuid = (!(lo == i64::MIN as u64 && hi == i64::MIN as u64)).then_some((hi, lo));
            assert_eq!(got_uuid, expected[i].uuid);

            let d_hi = i64::from_le_bytes(od1[i * 16..i * 16 + 8].try_into().unwrap());
            let d_lo = u64::from_le_bytes(od1[i * 16 + 8..i * 16 + 16].try_into().unwrap());
            let got_dec = (!(d_hi == i64::MIN && d_lo == 0)).then_some((d_hi, d_lo));
            assert_eq!(got_dec, expected[i].dec128);

            let ip = u32::from_le_bytes(od2[i * 4..i * 4 + 4].try_into().unwrap());
            let got_ip = (ip != 0).then_some(ip);
            assert_eq!(got_ip, expected[i].ipv4);

            assert_eq!(read_string(&oi3, &od3, i), expected[i].str_val);
            assert_eq!(
                read_binary(&oi4, &od4, i).map(|b| b.to_vec()),
                expected[i].bin_val
            );
        }
    }

    drop(handles);
    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_spill_run_reader_unsorted_hash_buckets_ram_and_disk() {
    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    // Write unsorted rows tagged by hash bucket `group_key = 0 | 1`, mixing RAM and disk blocks.
    let ram_budget = Arc::new(AtomicUsize::new(8 * 1024));
    let mut writer = SpillWriter::create_with_ram_budget(
        tmp.path(),
        0,
        SPILL_MIN_BLOCK_RAW_BYTES,
        Some(ram_budget),
        alloc.clone(),
    )
    .unwrap();

    let mut expected_b0 = Vec::new();
    let mut expected_b1 = Vec::new();
    for batch in 0..4usize {
        for bucket in 0..2i64 {
            let n = 600usize;
            let mut ids = Vec::with_capacity(n * 4);
            let mut arr_aux = Vec::new();
            let mut arr_data = Vec::new();
            let mut vc_aux = Vec::new();
            let mut vc_data = Vec::new();
            for i in 0..n {
                let id = ((batch * 10_000 + i) as i32) * (if bucket == 0 { 1 } else { -1 });
                ids.extend_from_slice(&id.to_le_bytes());
                let vc = format!("bucket{bucket}_b{batch}_r{i}");
                push_varchar(&mut vc_aux, &mut vc_data, Some(vc.as_bytes()));
                let arr = if i % 2 == 0 {
                    Some(vec![id as f64, i as f64])
                } else {
                    None
                };
                push_array_1d_f64(&mut arr_aux, &mut arr_data, arr.as_deref());
                if bucket == 0 {
                    expected_b0.push((id, vc, arr));
                } else {
                    expected_b1.push((id, vc, arr));
                }
            }
            let cols = [
                SpillColSlice::Fixed { data: &ids, elem_size: 4 },
                SpillColSlice::Varchar { aux: &vc_aux, data: &vc_data },
                SpillColSlice::Array { aux: &arr_aux, data: &arr_data },
            ];
            writer.spill_run(bucket, n, &cols, None, None).unwrap();
        }
    }

    let (handle, runs) = writer.finish().unwrap();
    let handles = [handle];

    for (bucket, expected) in [(0i64, expected_b0), (1i64, expected_b1)] {
        let bucket_runs: Vec<(usize, SpillRunMeta)> = runs
            .iter()
            .filter(|r| r.group_key == bucket)
            .cloned()
            .map(|r| (0, r))
            .collect();
        let mut reader = SpillRunReader::new(&handles, 3, bucket_runs, alloc.clone()).unwrap();
        let mut od0 = AcVec::new_in(alloc.clone());
        let mut od1 = AcVec::new_in(alloc.clone());
        let mut oa1 = AcVec::new_in(alloc.clone());
        let mut od2 = AcVec::new_in(alloc.clone());
        let mut oa2 = AcVec::new_in(alloc.clone());
        let mut da = AcVec::new_in(alloc.clone());
        let mut di = AcVec::new_in(alloc.clone());

        let mut got_rows = Vec::new();
        while let Some(view) = reader.next_block(None).unwrap() {
            assert_eq!(view.group_key, bucket);
            reader
                .read_column(
                    0,
                    SpillColKind::Fixed { elem_size: 4 },
                    &mut od0,
                    &mut da,
                    &mut di,
                )
                .unwrap();
            reader
                .read_column(1, SpillColKind::Varchar, &mut od1, &mut oa1, &mut di)
                .unwrap();
            reader
                .read_column(2, SpillColKind::Array, &mut od2, &mut oa2, &mut di)
                .unwrap();
            for i in 0..view.row_count {
                let id = i32::from_le_bytes(od0[i * 4..i * 4 + 4].try_into().unwrap());
                let vc = String::from_utf8(read_varchar(&oa1, &od1, i).unwrap().to_vec()).unwrap();
                let arr = read_array_1d_f64(&oa2, &od2, i);
                got_rows.push((id, vc, arr));
            }
        }
        assert_eq!(got_rows, expected);
    }

    drop(handles);
    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_grouped_picks_validation_reuse_and_parallel_materialize_all_kinds() {
    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    // Build 3 runs with Fixed(8), Fixed(4) symbol-remap, Varchar, String, Binary, and Array.
    let mut handles = Vec::new();
    let mut run_inputs = Vec::new();
    let mut expected = Vec::new();

    for w in 0u32..3 {
        let mut ts = Vec::new();
        let mut sym = Vec::new();
        let mut vc_aux = Vec::new();
        let mut vc_data = Vec::new();
        let mut s_aux = vec![0i64];
        let mut s_data = Vec::new();
        let mut b_aux = vec![0i64];
        let mut b_data = Vec::new();
        let mut a_aux = Vec::new();
        let mut a_data = Vec::new();

        for i in 0..400usize {
            let t = (i as i64) * 3 + (w as i64);
            let k = if i % 5 == 0 { -1i32 } else { (i % 7) as i32 };
            let vc = if i % 4 == 0 {
                None
            } else {
                Some(format!("w{w}_vc_payload_long_{i}"))
            };
            let st = if i % 6 == 0 {
                None
            } else {
                Some(format!("s_{w}_{i}"))
            };
            let bin = if i % 7 == 0 {
                None
            } else {
                Some(vec![w as u8, (i & 0xFF) as u8, 0xFE])
            };
            let arr = if i % 3 == 0 {
                None
            } else {
                Some(vec![t as f64, w as f64])
            };
            ts.push(t);
            sym.extend_from_slice(&k.to_le_bytes());
            push_varchar(&mut vc_aux, &mut vc_data, vc.as_deref().map(str::as_bytes));
            push_string(&mut s_aux, &mut s_data, st.as_deref());
            push_binary(&mut b_aux, &mut b_data, bin.as_deref());
            push_array_1d_f64(&mut a_aux, &mut a_data, arr.as_deref());

            let mapped_k = if k >= 0 { k + (w as i32) * 100 } else { -1 };
            expected.push((t, mapped_k, vc, st, bin, arr));
        }

        let mut writer =
            SpillWriter::create(tmp.path(), w, SPILL_MIN_BLOCK_RAW_BYTES, alloc.clone()).unwrap();
        let cols = [
            SpillColSlice::from_i64(&ts),
            SpillColSlice::Fixed { data: &sym, elem_size: 4 },
            SpillColSlice::Varchar { aux: &vc_aux, data: &vc_data },
            SpillColSlice::String { aux: &s_aux, data: &s_data },
            SpillColSlice::Binary { aux: &b_aux, data: &b_data },
            SpillColSlice::Array { aux: &a_aux, data: &a_data },
        ];
        writer.spill_run(0, ts.len(), &cols, None, None).unwrap();
        let (h, rs) = writer.finish().unwrap();
        let f = handles.len();
        handles.push(h);
        for r in rs {
            run_inputs.push((f, r));
        }
    }
    expected.sort_by_key(|r| r.0);

    let remaps: Vec<Option<AcVec<i32>>> = (0..3i32)
        .map(|w| {
            let mut v = AcVec::new_in(alloc.clone());
            for k in 0..7 {
                v.push(k + w * 100).unwrap();
            }
            Some(v)
        })
        .collect();

    let handles = Arc::new(handles);
    {
        let mut cursor = SpillMergeCursor::new(
            Arc::clone(&handles),
            6,
            I64AscKey { col_idx: 0 },
            run_inputs,
            alloc.clone(),
        )
        .unwrap();
        let mut picks = Vec::new();
        let mut active_slices = Vec::new();
        let mut grouped = GroupedPicks::new();

        // Bounds validation on `GroupedPicks::build` and `materialize_column`.
        let got = cursor
            .next_chunk(128, &mut picks, &mut active_slices, None)
            .unwrap();
        assert_eq!(got, 128);

        // Out-of-bounds slice_idx in picks.
        let mut bad_picks = picks.clone();
        bad_picks[0].slice_idx = active_slices.len() as u32;
        assert!(grouped.build(&bad_picks, &active_slices).is_err());

        // Out-of-bounds row_in_block in picks.
        let mut bad_picks2 = picks.clone();
        let s0 = bad_picks2[0].slice_idx as usize;
        bad_picks2[0].row_in_block = active_slices[s0].row_count as u32;
        assert!(grouped.build(&bad_picks2, &active_slices).is_err());

        // Valid build, then shrunk `active_slices[0].row_count`, bad `file_idx`, and bad `col_idx`
        // must all return `Err(InvalidLayout)` rather than panicking or causing UB.
        grouped.build(&picks, &active_slices).unwrap();
        let mut scratch = MergeColScratch::new(alloc.clone());
        let mut od = AcVec::new_in(alloc.clone());
        let mut oa = AcVec::new_in(alloc.clone());
        let mut oi = AcVec::new_in(alloc.clone());

        let mut shrunk_slices = active_slices.clone();
        shrunk_slices[0].row_count = 0;
        assert!(cursor
            .materialize_column(
                1,
                SpillColKind::Fixed { elem_size: 4 },
                &grouped,
                &shrunk_slices,
                None,
                &mut od,
                &mut oa,
                &mut oi,
                &mut scratch,
                None,
            )
            .is_err());

        let mut bad_file_slices = active_slices.clone();
        bad_file_slices[0].file_idx = handles.len();
        assert!(cursor
            .materialize_column(
                2,
                SpillColKind::Varchar,
                &grouped,
                &bad_file_slices,
                None,
                &mut od,
                &mut oa,
                &mut oi,
                &mut scratch,
                None,
            )
            .is_err());

        let mut bad_dir_slices = active_slices.clone();
        bad_dir_slices[0].col_dir.truncate(2);
        assert!(cursor
            .materialize_column(
                5,
                SpillColKind::Array,
                &grouped,
                &bad_dir_slices,
                None,
                &mut od,
                &mut oa,
                &mut oi,
                &mut scratch,
                None,
            )
            .is_err());

        // Now verify chunk 0 + all remaining chunks reusing the same `GroupedPicks` with Rayon!
        let kinds = [
            SpillColKind::Fixed { elem_size: 8 },
            SpillColKind::Fixed { elem_size: 4 },
            SpillColKind::Varchar,
            SpillColKind::String,
            SpillColKind::Binary,
            SpillColKind::Array,
        ];
        let mut pos = 0usize;
        let mut cur_got = got;
        loop {
            grouped.build(&picks, &active_slices).unwrap();
            let results: Vec<_> = (0..6usize)
                .into_par_iter()
                .map(|c| {
                    let mut sc = MergeColScratch::new(alloc.clone());
                    let mut d = AcVec::new_in(alloc.clone());
                    let mut a = AcVec::new_in(alloc.clone());
                    let mut ai = AcVec::new_in(alloc.clone());
                    cursor
                        .materialize_column(
                            c,
                            kinds[c],
                            &grouped,
                            &active_slices,
                            if c == 1 { Some(&remaps) } else { None },
                            &mut d,
                            &mut a,
                            &mut ai,
                            &mut sc,
                            None,
                        )
                        .unwrap();
                    (d, a, ai)
                })
                .collect();

            for i in 0..cur_got {
                let exp = &expected[pos + i];
                let t = i64::from_le_bytes(results[0].0[i * 8..i * 8 + 8].try_into().unwrap());
                let k = i32::from_le_bytes(results[1].0[i * 4..i * 4 + 4].try_into().unwrap());
                let vc = read_varchar(&results[2].1, &results[2].0, i)
                    .map(|b| String::from_utf8(b.to_vec()).unwrap());
                let st = read_string(&results[3].2, &results[3].0, i);
                let bin = read_binary(&results[4].2, &results[4].0, i).map(|b| b.to_vec());
                let arr = read_array_1d_f64(&results[5].1, &results[5].0, i);
                assert_eq!((t, k, vc, st, bin, arr), *exp);
            }
            pos += cur_got;
            cur_got = cursor
                .next_chunk(211, &mut picks, &mut active_slices, None)
                .unwrap();
            if cur_got == 0 {
                break;
            }
        }
        assert_eq!(pos, expected.len());
    }

    drop(remaps);
    drop(handles);
    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_materialize_column_cancellation_parallel() {
    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    let n = 1_024usize;
    let ts: Vec<i64> = (0..n as i64).collect();
    let mut vals = Vec::with_capacity(n * 4);
    let mut vc_aux = Vec::new();
    let mut vc_data = Vec::new();
    let mut s_aux = vec![0i64];
    let mut s_data = Vec::new();
    let mut a_aux = Vec::new();
    let mut a_data = Vec::new();
    for i in 0..n {
        vals.extend_from_slice(&(i as i32).to_le_bytes());
        let s = format!("cancel_payload_{i:06}");
        push_varchar(&mut vc_aux, &mut vc_data, Some(s.as_bytes()));
        push_string(&mut s_aux, &mut s_data, Some(&s));
        push_array_1d_f64(&mut a_aux, &mut a_data, Some(&[i as f64]));
    }
    let mut writer =
        SpillWriter::create(tmp.path(), 0, SPILL_MIN_BLOCK_RAW_BYTES, alloc.clone()).unwrap();
    let cols = [
        SpillColSlice::from_i64(&ts),
        SpillColSlice::Fixed { data: &vals, elem_size: 4 },
        SpillColSlice::Varchar { aux: &vc_aux, data: &vc_data },
        SpillColSlice::String { aux: &s_aux, data: &s_data },
        SpillColSlice::Array { aux: &a_aux, data: &a_data },
    ];
    writer.spill_run(0, n, &cols, None, None).unwrap();
    let (handle, runs) = writer.finish().unwrap();
    let handles = Arc::new(vec![handle]);
    let run_inputs: Vec<(usize, SpillRunMeta)> = runs.into_iter().map(|r| (0, r)).collect();

    {
        let mut cursor = SpillMergeCursor::new(
            Arc::clone(&handles),
            5,
            I64AscKey { col_idx: 0 },
            run_inputs,
            alloc.clone(),
        )
        .unwrap();
        let mut picks = Vec::new();
        let mut slices = Vec::new();
        let mut grouped = GroupedPicks::new();
        assert_eq!(
            cursor.next_chunk(n, &mut picks, &mut slices, None).unwrap(),
            n
        );
        grouped.build(&picks, &slices).unwrap();

        let cancel = AtomicBool::new(true);
        let kinds = [
            SpillColKind::Fixed { elem_size: 4 },
            SpillColKind::Varchar,
            SpillColKind::String,
            SpillColKind::Array,
        ];
        let results: Vec<_> = (0..4usize)
            .into_par_iter()
            .map(|i| {
                let mut sc = MergeColScratch::new(alloc.clone());
                let mut d = AcVec::new_in(alloc.clone());
                let mut a = AcVec::new_in(alloc.clone());
                let mut ai = AcVec::new_in(alloc.clone());
                cursor.materialize_column(
                    i + 1,
                    kinds[i],
                    &grouped,
                    &slices,
                    None,
                    &mut d,
                    &mut a,
                    &mut ai,
                    &mut sc,
                    Some(&cancel),
                )
            })
            .collect();
        for res in results {
            assert!(res.unwrap_err().is_cancelled());
        }
    }
    drop(handles);
    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_ram_first_real_allocator_oom_fallback() {
    let tmp = tempfile::tempdir().unwrap();
    let initial_budget = 16 * 1024 * 1024usize;

    let n = 4_000usize;
    let ts0: Vec<i64> = (0..n as i64).map(|i| i * 2).collect();
    let ts1: Vec<i64> = (0..n as i64).map(|i| i * 2 + 1).collect();
    let vals0: Vec<u8> = (0..n as u32)
        .flat_map(|i| i.wrapping_mul(2654435761).to_le_bytes())
        .collect();
    let vals1: Vec<u8> = (0..n as u32)
        .flat_map(|i| i.wrapping_mul(2246822519).to_le_bytes())
        .collect();

    // Measure compressed block size of run 1 on a clean probe writer.
    let probe_state = TestAllocatorState::new();
    let probe_alloc = probe_state.allocator();
    let mut probe_writer = SpillWriter::create_with_ram_budget(
        tmp.path(),
        99,
        SPILL_MIN_BLOCK_RAW_BYTES,
        Some(Arc::new(AtomicUsize::new(initial_budget))),
        probe_alloc,
    )
    .unwrap();
    probe_writer
        .spill_run(
            0,
            n,
            &[
                SpillColSlice::from_i64(&ts1),
                SpillColSlice::Fixed { data: &vals1, elem_size: 4 },
            ],
            None,
            None,
        )
        .unwrap();
    let (probe_handle, _) = probe_writer.finish().unwrap();
    let block1_len = probe_handle.ram_end_offset() as usize;
    drop(probe_handle);
    assert_eq!(probe_state.rss_mem_used(), 0);

    // Find an RSS limit where staging succeeds and `AcVec::with_capacity_in` inside `write_block`
    // hits `QdbAllocator` OOM, triggering TLS error clearing, budget refund, and disk fallback.
    let mut hit_oom_fallback = false;
    for headroom in [
        block1_len / 2,
        block1_len,
        block1_len + 32 * 1024,
        block1_len + 48 * 1024,
        block1_len + 64 * 1024,
        block1_len + 80 * 1024,
        block1_len + 96 * 1024,
    ] {
        let st = TestAllocatorState::new();
        let al = st.allocator();
        let rb = Arc::new(AtomicUsize::new(initial_budget));
        let mut w = SpillWriter::create_with_ram_budget(
            tmp.path(),
            1,
            SPILL_MIN_BLOCK_RAW_BYTES,
            Some(Arc::clone(&rb)),
            al.clone(),
        )
        .unwrap();
        w.spill_run(
            0,
            n,
            &[
                SpillColSlice::from_i64(&ts0),
                SpillColSlice::Fixed { data: &vals0, elem_size: 4 },
            ],
            None,
            None,
        )
        .unwrap();
        let base_rss = st.rss_mem_used();
        st.set_mem_rss_limit(base_rss + headroom);
        let res = w.spill_run(
            0,
            n,
            &[
                SpillColSlice::from_i64(&ts1),
                SpillColSlice::Fixed { data: &vals1, elem_size: 4 },
            ],
            None,
            None,
        );
        st.set_mem_rss_limit(0);
        if res.is_ok() {
            let (h, runs) = w.finish().unwrap();
            if h.path().is_some() && h.ram_block_count() == 1 {
                assert!(crate::allocator::take_last_alloc_error().is_none());
                assert_eq!(
                    rb.load(Ordering::Relaxed),
                    initial_budget - h.ram_end_offset() as usize
                );
                let handles = Arc::new(vec![h]);
                let run_inputs: Vec<(usize, SpillRunMeta)> =
                    runs.into_iter().map(|r| (0, r)).collect();
                let mut cursor = SpillMergeCursor::new(
                    Arc::clone(&handles),
                    2,
                    I64AscKey { col_idx: 0 },
                    run_inputs,
                    al.clone(),
                )
                .unwrap();
                let mut out_ts = AcVec::new_in(al.clone());
                let mut picks = Vec::new();
                let mut slices = Vec::new();
                let got = cursor
                    .next_chunk_with(2 * n, &mut picks, &mut slices, None, |b, r| {
                        out_ts
                            .push(b[r])
                            .map_err(|_| crate::spill::SpillError::out_of_memory())
                    })
                    .unwrap();
                assert_eq!(got, 2 * n);
                for (i, &t) in out_ts.iter().enumerate() {
                    assert_eq!(t, i as i64);
                }
                drop(slices);
                drop(cursor);
                drop(out_ts);
                drop(handles);
                assert_eq!(st.rss_mem_used(), 0);
                hit_oom_fallback = true;
                break;
            }
            drop(h);
        } else {
            let _ = crate::allocator::take_last_alloc_error();
            drop(w);
        }
        assert_eq!(st.rss_mem_used(), 0);
    }
    assert!(
        hit_oom_fallback,
        "must deterministically exercise QdbAllocator OOM fallback inside write_block"
    );
}

#[test]
fn test_varlen_malformed_and_non_monotonic_offsets_and_corrupt_lz4() {
    use std::io::{Seek, SeekFrom, Write};

    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    // 1. Overflow-prone `aux = [-1, i64::MAX]` in `choose_block_end` must return Err, never panic.
    {
        let mut writer =
            SpillWriter::create(tmp.path(), 0, SPILL_MIN_BLOCK_RAW_BYTES, alloc.clone()).unwrap();
        let bad_aux = [-1i64, i64::MAX, i64::MAX];
        let cols = [SpillColSlice::Binary { aux: &bad_aux, data: b"abcd" }];
        assert!(writer.spill_run(0, 2, &cols, None, None).is_err());
    }

    // 2. Non-monotonic offsets inside [base..end] (e.g. [0, 10, 5, 20]) rejected on write (`order=None`).
    {
        let mut writer =
            SpillWriter::create(tmp.path(), 1, SPILL_MIN_BLOCK_RAW_BYTES, alloc.clone()).unwrap();
        let bad_aux = [0i64, 10, 5, 20];
        let data = vec![0u8; 20];
        let cols = [SpillColSlice::Binary { aux: &bad_aux, data: &data }];
        assert!(writer.spill_run(0, 3, &cols, None, None).is_err());
    }

    // 3. Corrupt LZ4 header (`is_lz4 = true`, `comp_len >= raw_len`) rejected before allocating `io_scratch`.
    {
        let mut writer =
            SpillWriter::create(tmp.path(), 2, SPILL_MIN_BLOCK_RAW_BYTES, alloc.clone()).unwrap();
        let mut b_aux = vec![0i64];
        let mut b_data = Vec::new();
        for _ in 0..32 {
            push_binary(&mut b_aux, &mut b_data, Some(b"aaaaaaaaaaaaaaaa"));
        }
        writer
            .spill_run(
                0,
                32,
                &[SpillColSlice::Binary { aux: &b_aux, data: &b_data }],
                None,
                None,
            )
            .unwrap();
        let (handle, runs) = writer.finish().unwrap();
        let path = handle.path().unwrap().to_path_buf();

        // Block header = 12B (`magic(4) + row_count(4) + num_cols(4)`), col 0 dir = [12..36):
        // `data_rel_off` @ 12..16, `data_comp_tagged` @ 16..20, `data_raw_len` @ 20..24.
        // Patch `data_comp_tagged` (offset 16) to `COMP_FLAG_LZ4 | 0x7FFF_FFFF` (~2 GiB bogus
        // compressed len for a small raw_len) and verify `comp_len` is rejected before allocation.
        {
            let mut f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            f.seek(SeekFrom::Start(16)).unwrap();
            f.write_all(&0xFFFF_FFFFu32.to_le_bytes()).unwrap();
            f.flush().unwrap();
        }
        let handles = [handle];
        let runs_clone = runs.clone();
        let mut reader = SpillRunReader::new(
            &handles,
            1,
            runs.into_iter().map(|r| (0, r)).collect(),
            alloc.clone(),
        )
        .unwrap();
        assert!(reader.next_block(None).unwrap().is_some());
        let mut od = AcVec::new_in(alloc.clone());
        let mut oa = AcVec::new_in(alloc.clone());
        let mut oi = AcVec::new_in(alloc.clone());
        let err = reader
            .read_column(0, SpillColKind::Binary, &mut od, &mut oa, &mut oi)
            .unwrap_err();
        assert!(
            err.to_string().contains("comp_len 2147483647"),
            "expected comp_len validation error, got: {err}"
        );
        // Also test `comp_len == 0` (`COMP_FLAG_LZ4 | 0`) with a fresh reader reading the updated header.
        {
            let mut f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            f.seek(SeekFrom::Start(16)).unwrap();
            f.write_all(&0x8000_0000u32.to_le_bytes()).unwrap();
            f.flush().unwrap();
        }
        let mut reader0 = SpillRunReader::new(
            &handles,
            1,
            runs_clone.into_iter().map(|r| (0, r)).collect(),
            alloc.clone(),
        )
        .unwrap();
        assert!(reader0.next_block(None).unwrap().is_some());
        let err0 = reader0
            .read_column(0, SpillColKind::Binary, &mut od, &mut oa, &mut oi)
            .unwrap_err();
        assert!(
            err0.to_string().contains("comp_len 0"),
            "expected comp_len 0 validation error, got: {err0}"
        );
    }

    // 4. Non-monotonic uncompressed varlen aux on disk rejected by `SpillRunReader::read_column`.
    {
        let mut writer =
            SpillWriter::create(tmp.path(), 3, SPILL_MIN_BLOCK_RAW_BYTES, alloc.clone()).unwrap();
        let mut b_aux = vec![0i64];
        let mut b_data = Vec::new();
        push_binary(&mut b_aux, &mut b_data, Some(b"ab"));
        push_binary(&mut b_aux, &mut b_data, Some(b"cd"));
        writer
            .spill_run(
                0,
                2,
                &[SpillColSlice::Binary { aux: &b_aux, data: &b_data }],
                None,
                None,
            )
            .unwrap();
        let (handle, runs) = writer.finish().unwrap();
        let path = handle.path().unwrap().to_path_buf();
        // Block header = 12B + 24B col_dir = 36B; uncompressed data = 2*(8+2)=20B -> aux starts
        // at offset 56 (`aux[0]` @ 56, `aux[1]` @ 64, `aux[2]` @ 72).
        // Overwrite `aux[1]` with 18 and `aux[2]` with 10 (in-range but non-monotonic).
        {
            let mut f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            f.seek(SeekFrom::Start(64)).unwrap();
            f.write_all(&18i64.to_le_bytes()).unwrap();
            f.write_all(&10i64.to_le_bytes()).unwrap();
            f.flush().unwrap();
        }
        let handles = [handle];
        let mut reader = SpillRunReader::new(
            &handles,
            1,
            runs.into_iter().map(|r| (0, r)).collect(),
            alloc.clone(),
        )
        .unwrap();
        assert!(reader.next_block(None).unwrap().is_some());
        let mut od = AcVec::new_in(alloc.clone());
        let mut oa = AcVec::new_in(alloc.clone());
        let mut oi = AcVec::new_in(alloc.clone());
        let err = reader
            .read_column(0, SpillColKind::Binary, &mut od, &mut oa, &mut oi)
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("corrupt spill varlen offset 10 at index 2 (prev 18, data len 20)"),
            "expected non-monotonic varlen offset error, got: {err}"
        );
    }

    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_merge_cursor_poisoned_after_reload_error() {
    use std::io::{Seek, SeekFrom, Write};

    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    // Test BOTH single-run fast path (`num_runs == 1`) and multi-run loser tree (`num_runs == 2`).
    for num_runs in [1usize, 2] {
        let mut handles = Vec::new();
        let mut run_inputs = Vec::new();
        let mut corrupt_target: Option<(std::path::PathBuf, u64)> = None;

        for r in 0..num_runs {
            // `SPILL_MIN_BLOCK_RAW_BYTES = 64 KiB`; 20_000 i64 rows (160 KiB) produces >= 2 blocks.
            let n = 20_000usize;
            let ts: Vec<i64> = (0..n as i64).map(|i| i * 2 + (r as i64)).collect();
            let mut writer = SpillWriter::create(
                tmp.path(),
                r as u32,
                SPILL_MIN_BLOCK_RAW_BYTES,
                alloc.clone(),
            )
            .unwrap();
            writer
                .spill_run(0, n, &[SpillColSlice::from_i64(&ts)], None, None)
                .unwrap();
            let (h, runs) = writer.finish().unwrap();
            assert!(runs[0].blocks.len() >= 2);
            if r == 0 {
                corrupt_target = Some((
                    h.path().unwrap().to_path_buf(),
                    runs[0].blocks[1].file_offset,
                ));
            }
            let f = handles.len();
            handles.push(h);
            for run in runs {
                run_inputs.push((f, run));
            }
        }

        let mut cursor = SpillMergeCursor::new(
            Arc::new(handles),
            1,
            I64AscKey { col_idx: 0 },
            run_inputs,
            alloc.clone(),
        )
        .unwrap();

        // Corrupt block 1's magic header on disk after cursor has already loaded block 0.
        let (path, block1_off) = corrupt_target.unwrap();
        {
            let mut f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            f.seek(SeekFrom::Start(block1_off)).unwrap();
            f.write_all(b"XXXX").unwrap();
            f.flush().unwrap();
        }

        let mut picks = Vec::new();
        let mut slices = Vec::new();
        let first_err = cursor.next_chunk(40_000, &mut picks, &mut slices, None);
        assert!(first_err.is_err(), "corrupt block 1 must return Err");

        // Subsequent poll must cleanly return Err (poisoned) and NEVER panic.
        let second_err = cursor.next_chunk(16, &mut picks, &mut slices, None);
        assert!(second_err.is_err(), "poisoned cursor must return Err");
    }

    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_composite_key_all_types_as_primary_all_orders() {
    use crate::spill::key::MergeKeySpec;

    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    // Verify all 20 fixed-width `KeyColType`s as `keys[0]` across all 4 `(Asc/Desc) x (NullsFirst/NullsLast)`
    // orders, asserting both exact sorted merge output and strict inline-prefix monotonicity.
    let verify_fixed_type = |col_type: KeyColType,
                             elem_size: usize,
                             non_null_asc: &[Vec<u8>],
                             null_encodings: &[Vec<u8>]| {
        for direction in [SortDirection::Asc, SortDirection::Desc] {
            for null_order in [NullOrder::NullsFirst, NullOrder::NullsLast] {
                let spec = CompositeKeySpec::new(vec![KeyColumn {
                    col_idx: 0,
                    col_type,
                    direction,
                    null_order,
                }]);

                let mut items: Vec<(Vec<u8>, usize)> = Vec::new();
                let m = non_null_asc.len();
                for (idx, bytes) in non_null_asc.iter().enumerate() {
                    let val_rank = match direction {
                        SortDirection::Asc => idx,
                        SortDirection::Desc => m - 1 - idx,
                    };
                    let rank = match null_order {
                        NullOrder::NullsFirst => val_rank + 1,
                        NullOrder::NullsLast => val_rank,
                    };
                    items.push((bytes.clone(), rank));
                }
                let null_rank = match null_order {
                    NullOrder::NullsFirst => 0,
                    NullOrder::NullsLast => m,
                };
                for bytes in null_encodings {
                    items.push((bytes.clone(), null_rank));
                }

                let mut handles = Vec::new();
                let mut run_inputs = Vec::new();
                let mut all_expected: Vec<(usize, u32, Vec<u8>)> = Vec::new();

                for r in 0u32..3 {
                    let mut run_rows: Vec<(usize, usize, Vec<u8>)> = items
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| (i + r as usize).is_multiple_of(2) || *i < 3)
                        .map(|(i, (b, rank))| (*rank, i, b.clone()))
                        .collect();
                    run_rows.sort_by_key(|(rank, i, _)| (*rank, *i));

                    let mut col_bytes = Vec::with_capacity(run_rows.len() * elem_size);
                    let mut row_ids = Vec::with_capacity(run_rows.len() * 4);
                    for (rank, i, b) in &run_rows {
                        col_bytes.extend_from_slice(b);
                        row_ids.extend_from_slice(&((*i as u32) | (r << 16)).to_le_bytes());
                        all_expected.push((*rank, r, b.clone()));
                    }
                    let mut writer = SpillWriter::create_with_ram_budget(
                        tmp.path(),
                        r,
                        SPILL_MIN_BLOCK_RAW_BYTES,
                        Some(Arc::new(AtomicUsize::new(1024 * 1024))),
                        alloc.clone(),
                    )
                    .unwrap();
                    writer
                        .spill_run(
                            0,
                            run_rows.len(),
                            &[
                                SpillColSlice::Fixed { data: &col_bytes, elem_size },
                                SpillColSlice::Fixed { data: &row_ids, elem_size: 4 },
                            ],
                            None,
                            None,
                        )
                        .unwrap();
                    let (h, rs) = writer.finish().unwrap();
                    let f = handles.len();
                    handles.push(h);
                    for run in rs {
                        run_inputs.push((f, run));
                    }
                }
                all_expected.sort_by_key(|(rank, r, _)| (*rank, *r));

                let mut cursor = SpillMergeCursor::new(
                    Arc::new(handles),
                    2,
                    spec.clone(),
                    run_inputs,
                    alloc.clone(),
                )
                .unwrap();
                let mut picks = Vec::new();
                let mut slices = Vec::new();
                let mut grouped = GroupedPicks::new();
                let mut scratch = MergeColScratch::new(alloc.clone());
                let mut od = AcVec::new_in(alloc.clone());
                let mut oa = AcVec::new_in(alloc.clone());
                let mut oi = AcVec::new_in(alloc.clone());

                let mut inline_seq = Vec::new();
                let got = cursor
                    .next_chunk_with(
                        all_expected.len() + 10,
                        &mut picks,
                        &mut slices,
                        None,
                        |blk, row| {
                            inline_seq.push(spec.inline_key(blk, row));
                            Ok(())
                        },
                    )
                    .unwrap();
                assert_eq!(got, all_expected.len(), "type={col_type:?}");
                for w in inline_seq.windows(2) {
                    assert!(
                        w[0] <= w[1],
                        "non-monotonic inline prefix for {col_type:?} {direction:?} {null_order:?}: {} > {}",
                        w[0],
                        w[1]
                    );
                }
                grouped.build(&picks, &slices).unwrap();
                cursor
                    .materialize_column(
                        0,
                        SpillColKind::Fixed { elem_size },
                        &grouped,
                        &slices,
                        None,
                        &mut od,
                        &mut oa,
                        &mut oi,
                        &mut scratch,
                        None,
                    )
                    .unwrap();
                for (i, (_, _, exp_bytes)) in all_expected.iter().enumerate() {
                    let got_bytes = &od[i * elem_size..(i + 1) * elem_size];
                    assert_eq!(
                        got_bytes,
                        exp_bytes.as_slice(),
                        "mismatch at row {i} for {col_type:?} {direction:?} {null_order:?}"
                    );
                }
            }
        }
    };

    // 1. Bool (non-nullable)
    verify_fixed_type(KeyColType::Bool, 1, &[vec![0], vec![1]], &[]);
    // 2. I8 (non-nullable)
    verify_fixed_type(
        KeyColType::I8,
        1,
        &[
            vec![i8::MIN as u8],
            vec![-1i8 as u8],
            vec![0],
            vec![i8::MAX as u8],
        ],
        &[],
    );
    // 3. I16 (non-nullable)
    verify_fixed_type(
        KeyColType::I16,
        2,
        &[
            i16::MIN.to_le_bytes().to_vec(),
            (-1i16).to_le_bytes().to_vec(),
            0i16.to_le_bytes().to_vec(),
            i16::MAX.to_le_bytes().to_vec(),
        ],
        &[],
    );
    // 4. Decimal8 (NULL = i8::MIN)
    verify_fixed_type(
        KeyColType::Decimal8,
        1,
        &[vec![(i8::MIN + 1) as u8], vec![0], vec![i8::MAX as u8]],
        &[vec![i8::MIN as u8]],
    );
    // 5. Decimal16 (NULL = i16::MIN)
    verify_fixed_type(
        KeyColType::Decimal16,
        2,
        &[
            (i16::MIN + 1).to_le_bytes().to_vec(),
            0i16.to_le_bytes().to_vec(),
            i16::MAX.to_le_bytes().to_vec(),
        ],
        &[i16::MIN.to_le_bytes().to_vec()],
    );
    // 6. Char (NULL = 0u16)
    verify_fixed_type(
        KeyColType::Char,
        2,
        &[
            1u16.to_le_bytes().to_vec(),
            (b'A' as u16).to_le_bytes().to_vec(),
            0x7FFFu16.to_le_bytes().to_vec(),
            u16::MAX.to_le_bytes().to_vec(),
        ],
        &[0u16.to_le_bytes().to_vec()],
    );
    // 7. I32 (NULL = i32::MIN)
    verify_fixed_type(
        KeyColType::I32,
        4,
        &[
            (i32::MIN + 1).to_le_bytes().to_vec(),
            (-1i32).to_le_bytes().to_vec(),
            0i32.to_le_bytes().to_vec(),
            i32::MAX.to_le_bytes().to_vec(),
        ],
        &[i32::MIN.to_le_bytes().to_vec()],
    );
    // 8. I64 (NULL = i64::MIN)
    verify_fixed_type(
        KeyColType::I64,
        8,
        &[
            (i64::MIN + 1).to_le_bytes().to_vec(),
            (-1i64).to_le_bytes().to_vec(),
            0i64.to_le_bytes().to_vec(),
            i64::MAX.to_le_bytes().to_vec(),
        ],
        &[i64::MIN.to_le_bytes().to_vec()],
    );
    // 9. U32 / IPv4 (NULL = 0u32)
    verify_fixed_type(
        KeyColType::U32,
        4,
        &[
            1u32.to_le_bytes().to_vec(),
            0x7F00_0001u32.to_le_bytes().to_vec(),
            u32::MAX.to_le_bytes().to_vec(),
        ],
        &[0u32.to_le_bytes().to_vec()],
    );
    // 10. F32 (NULL = !is_finite(): NaN, -Inf, +Inf)
    verify_fixed_type(
        KeyColType::F32,
        4,
        &[
            f32::MIN.to_le_bytes().to_vec(),
            (-1.0f32).to_le_bytes().to_vec(),
            0.0f32.to_le_bytes().to_vec(),
            f32::MIN_POSITIVE.to_le_bytes().to_vec(),
            f32::MAX.to_le_bytes().to_vec(),
        ],
        &[
            f32::NEG_INFINITY.to_le_bytes().to_vec(),
            f32::INFINITY.to_le_bytes().to_vec(),
            f32::NAN.to_le_bytes().to_vec(),
        ],
    );
    // 11. F64 (NULL = !is_finite(): NaN, -Inf, +Inf)
    verify_fixed_type(
        KeyColType::F64,
        8,
        &[
            f64::MIN.to_le_bytes().to_vec(),
            (-1.0f64).to_le_bytes().to_vec(),
            0.0f64.to_le_bytes().to_vec(),
            f64::MIN_POSITIVE.to_le_bytes().to_vec(),
            f64::MAX.to_le_bytes().to_vec(),
        ],
        &[
            f64::NEG_INFINITY.to_le_bytes().to_vec(),
            f64::INFINITY.to_le_bytes().to_vec(),
            f64::NAN.to_le_bytes().to_vec(),
        ],
    );
    // 12-15. GeoByte / GeoShort / GeoInt / GeoLong (NULL = -1)
    verify_fixed_type(
        KeyColType::GeoByte,
        1,
        &[vec![0], vec![15], vec![i8::MAX as u8]],
        &[vec![nulls::GEOHASH_BYTE as u8]],
    );
    verify_fixed_type(
        KeyColType::GeoShort,
        2,
        &[
            0i16.to_le_bytes().to_vec(),
            1024i16.to_le_bytes().to_vec(),
            i16::MAX.to_le_bytes().to_vec(),
        ],
        &[nulls::GEOHASH_SHORT.to_le_bytes().to_vec()],
    );
    verify_fixed_type(
        KeyColType::GeoInt,
        4,
        &[
            0i32.to_le_bytes().to_vec(),
            100_000i32.to_le_bytes().to_vec(),
            i32::MAX.to_le_bytes().to_vec(),
        ],
        &[nulls::GEOHASH_INT.to_le_bytes().to_vec()],
    );
    verify_fixed_type(
        KeyColType::GeoLong,
        8,
        &[
            0i64.to_le_bytes().to_vec(),
            1i64.to_le_bytes().to_vec(),
            (i64::MAX - 1).to_le_bytes().to_vec(),
            i64::MAX.to_le_bytes().to_vec(),
        ],
        &[nulls::GEOHASH_LONG.to_le_bytes().to_vec()],
    );
    // 16. Uuid (`[lo, hi]`, unsigned `(hi, lo)`, NULL = `[i64::MIN, i64::MIN]`)
    let mk16 = |a: u64, b: u64| {
        let mut v = Vec::with_capacity(16);
        v.extend_from_slice(&a.to_le_bytes());
        v.extend_from_slice(&b.to_le_bytes());
        v
    };
    let sign = i64::MIN as u64;
    verify_fixed_type(
        KeyColType::Uuid,
        16,
        &[
            mk16(0, 0),
            mk16(u64::MAX, 0),
            mk16(0, 1),
            mk16(sign - 1, sign),
            mk16(sign + 1, sign),
            mk16(u64::MAX, u64::MAX),
        ],
        &[mk16(sign, sign)],
    );
    // 17. Long128 (`[lo, hi]`, signed `hi`, unsigned `lo`, NULL = `[i64::MIN, i64::MIN]`)
    verify_fixed_type(
        KeyColType::Long128,
        16,
        &[
            mk16(0, i64::MIN as u64),
            mk16(sign - 1, i64::MIN as u64),
            mk16(sign + 1, i64::MIN as u64),
            mk16(0, (-1i64) as u64),
            mk16(0, 0),
            mk16(u64::MAX, i64::MAX as u64),
        ],
        &[mk16(sign, sign)],
    );
    // 18. Long256 (`[w0, w1, w2, w3]` LE, unsigned `(w3, w2, w1, w0)`, NULL = `[i64::MIN; 4]`)
    let mk32 = |w0: u64, w1: u64, w2: u64, w3: u64| {
        let mut v = Vec::with_capacity(32);
        v.extend_from_slice(&w0.to_le_bytes());
        v.extend_from_slice(&w1.to_le_bytes());
        v.extend_from_slice(&w2.to_le_bytes());
        v.extend_from_slice(&w3.to_le_bytes());
        v
    };
    verify_fixed_type(
        KeyColType::Long256,
        32,
        &[
            mk32(0, 0, 0, 0),
            mk32(1, 0, 0, 0),
            mk32(0, 1, 0, 0),
            mk32(sign - 1, sign, sign, sign),
            mk32(u64::MAX, u64::MAX, u64::MAX, u64::MAX),
        ],
        &[mk32(sign, sign, sign, sign)],
    );
    // 19. Decimal128 (`[hi: i64, lo: u64]` LE, NULL = `(i64::MIN, 0)`)
    verify_fixed_type(
        KeyColType::Decimal128,
        16,
        &[
            mk16(i64::MIN as u64, 1),
            mk16((-1i64) as u64, u64::MAX),
            mk16(0, 0),
            mk16(0, 1),
            mk16(i64::MAX as u64, u64::MAX),
        ],
        &[mk16(i64::MIN as u64, 0)],
    );
    // 20. Decimal256 (`[hh: i64, hi: u64, lo: u64, ll: u64]` LE, NULL = `(i64::MIN, 0, 0, 0)`)
    verify_fixed_type(
        KeyColType::Decimal256,
        32,
        &[
            mk32(i64::MIN as u64, 0, 0, 1),
            mk32((-1i64) as u64, u64::MAX, u64::MAX, u64::MAX),
            mk32(0, 0, 0, 0),
            mk32(0, 0, 0, 1),
            mk32(i64::MAX as u64, u64::MAX, u64::MAX, u64::MAX),
        ],
        &[mk32(i64::MIN as u64, 0, 0, 0)],
    );

    // 21-23. Varchar, String, Binary as primary key (`keys[0]`) across all 4 orders.
    for direction in [SortDirection::Asc, SortDirection::Desc] {
        for null_order in [NullOrder::NullsFirst, NullOrder::NullsLast] {
            let vc_vals: [Option<&[u8]>; 6] = [
                None,
                Some(b""),
                Some(b"\x00"),
                Some(b"a"),
                Some(b"abcdefgh_1"),
                Some(b"abcdefgh_2"),
            ];
            let str_vals: [Option<&str>; 6] = [
                None,
                Some(""),
                Some("\0"),
                Some("a"),
                Some("abcd_1"),
                Some("abcd_2"),
            ];
            let bin_vals: [Option<&[u8]>; 6] = [
                None,
                Some(b""),
                Some(b"\x00"),
                Some(b"\x00\x00"),
                Some(b"\x01\xFF\x00\x01\x02\x03\x04\x05\x06"),
                Some(b"\xFF"),
            ];

            for (col_type, kind) in [
                (KeyColType::Varchar, SpillColKind::Varchar),
                (KeyColType::String, SpillColKind::String),
                (KeyColType::Binary, SpillColKind::Binary),
            ] {
                let spec = CompositeKeySpec::new(vec![KeyColumn {
                    col_idx: 0,
                    col_type,
                    direction,
                    null_order,
                }]);
                let mut indices: Vec<usize> = (0..6).collect();
                indices.sort_by(|&a, &b| {
                    let an = a == 0;
                    let bn = b == 0;
                    match (an, bn) {
                        (true, true) => CmpOrdering::Equal,
                        (true, false) => match null_order {
                            NullOrder::NullsFirst => CmpOrdering::Less,
                            NullOrder::NullsLast => CmpOrdering::Greater,
                        },
                        (false, true) => match null_order {
                            NullOrder::NullsFirst => CmpOrdering::Greater,
                            NullOrder::NullsLast => CmpOrdering::Less,
                        },
                        (false, false) => match direction {
                            SortDirection::Asc => a.cmp(&b),
                            SortDirection::Desc => b.cmp(&a),
                        },
                    }
                });

                let mut handles = Vec::new();
                let mut run_inputs = Vec::new();
                let mut expected_ranks = Vec::new();
                for r in 0u32..3 {
                    let sub: Vec<usize> = indices
                        .iter()
                        .copied()
                        .enumerate()
                        .filter(|(pos, _)| (pos + r as usize).is_multiple_of(2))
                        .map(|(_, idx)| idx)
                        .collect();
                    let mut aux = Vec::new();
                    let mut aux_i64 = vec![0i64];
                    let mut data = Vec::new();
                    for &idx in &sub {
                        match col_type {
                            KeyColType::Varchar => push_varchar(&mut aux, &mut data, vc_vals[idx]),
                            KeyColType::String => {
                                push_string(&mut aux_i64, &mut data, str_vals[idx])
                            }
                            KeyColType::Binary => {
                                push_binary(&mut aux_i64, &mut data, bin_vals[idx])
                            }
                            _ => unreachable!(),
                        }
                        let rank = indices.iter().position(|&x| x == idx).unwrap();
                        expected_ranks.push((rank, idx));
                    }
                    let mut writer = SpillWriter::create_with_ram_budget(
                        tmp.path(),
                        r,
                        SPILL_MIN_BLOCK_RAW_BYTES,
                        Some(Arc::new(AtomicUsize::new(1024 * 1024))),
                        alloc.clone(),
                    )
                    .unwrap();
                    let slice = match col_type {
                        KeyColType::Varchar => SpillColSlice::Varchar { aux: &aux, data: &data },
                        KeyColType::String => SpillColSlice::String { aux: &aux_i64, data: &data },
                        KeyColType::Binary => SpillColSlice::Binary { aux: &aux_i64, data: &data },
                        _ => unreachable!(),
                    };
                    writer
                        .spill_run(0, sub.len(), &[slice], None, None)
                        .unwrap();
                    let (h, rs) = writer.finish().unwrap();
                    let f = handles.len();
                    handles.push(h);
                    for run in rs {
                        run_inputs.push((f, run));
                    }
                }
                expected_ranks.sort_by_key(|&(rank, _)| rank);

                let mut cursor = SpillMergeCursor::new(
                    Arc::new(handles),
                    1,
                    spec.clone(),
                    run_inputs,
                    alloc.clone(),
                )
                .unwrap();
                let mut picks = Vec::new();
                let mut slices = Vec::new();
                let mut grouped = GroupedPicks::new();
                let mut scratch = MergeColScratch::new(alloc.clone());
                let mut od = AcVec::new_in(alloc.clone());
                let mut oa = AcVec::new_in(alloc.clone());
                let mut oi = AcVec::new_in(alloc.clone());
                let mut inline_seq = Vec::new();
                let got = cursor
                    .next_chunk_with(64, &mut picks, &mut slices, None, |blk, row| {
                        inline_seq.push(spec.inline_key(blk, row));
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(got, expected_ranks.len());
                for w in inline_seq.windows(2) {
                    assert!(
                        w[0] <= w[1],
                        "non-monotonic prefix for {col_type:?} {direction:?} {null_order:?}"
                    );
                }
                grouped.build(&picks, &slices).unwrap();
                cursor
                    .materialize_column(
                        0,
                        kind,
                        &grouped,
                        &slices,
                        None,
                        &mut od,
                        &mut oa,
                        &mut oi,
                        &mut scratch,
                        None,
                    )
                    .unwrap();
                for (i, &(_, idx)) in expected_ranks.iter().enumerate() {
                    match col_type {
                        KeyColType::Varchar => {
                            assert_eq!(read_varchar(&oa, &od, i), vc_vals[idx])
                        }
                        KeyColType::String => {
                            assert_eq!(read_string(&oi, &od, i).as_deref(), str_vals[idx])
                        }
                        KeyColType::Binary => {
                            assert_eq!(read_binary(&oi, &od, i), bin_vals[idx])
                        }
                        _ => unreachable!(),
                    }
                }
            }
        }
    }

    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_consume_once_ram_blocks_monotonic_rss_drop_multi_chunk_and_hybrid() {
    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    // 1. Single-run AND 2-run consuming merges over multi-block RAM runs where each block
    //    straddles 3 chunks, verifying monotonic live_ram_block_count + RSS drop and exact output.
    for num_runs in [1usize, 2usize] {
        let mut handles = Vec::new();
        let mut run_inputs = Vec::new();
        let mut expected: Vec<(i64, i32, String, String, Vec<u8>)> = Vec::new();

        for w in 0..num_runs {
            let mut writer = SpillWriter::create_with_ram_budget(
                tmp.path(),
                w as u32,
                SPILL_MIN_BLOCK_RAW_BYTES,
                Some(Arc::new(AtomicUsize::new(64 * 1024 * 1024))),
                alloc.clone(),
            )
            .unwrap();
            // 12_000 rows * (~90 bytes/row) > 1 MiB raw => >= 4 RAM blocks at 256 KiB cap.
            let n = 12_000usize;
            let mut ts = Vec::with_capacity(n);
            let mut vals = Vec::with_capacity(n * 4);
            let mut vc_aux = Vec::new();
            let mut vc_data = Vec::new();
            let mut s_aux = vec![0i64];
            let mut s_data = Vec::new();
            let mut b_aux = vec![0i64];
            let mut b_data = Vec::new();
            for i in 0..n {
                let t = (i as i64) * (num_runs as i64) + (w as i64);
                let v = (i as i32).wrapping_mul(31).wrapping_add(w as i32);
                let vc = format!("ram_consume_w{w}_row_{i:06}_payload_padding_abcdefghij");
                let st = format!("str_{w}_{i:05}");
                let bin = vec![(w as u8) ^ 0x5A, (i & 0xFF) as u8, ((i >> 8) & 0xFF) as u8];
                ts.push(t);
                vals.extend_from_slice(&v.to_le_bytes());
                push_varchar(&mut vc_aux, &mut vc_data, Some(vc.as_bytes()));
                push_string(&mut s_aux, &mut s_data, Some(&st));
                push_binary(&mut b_aux, &mut b_data, Some(&bin));
                expected.push((t, v, vc, st, bin));
            }
            let cols = [
                SpillColSlice::from_i64(&ts),
                SpillColSlice::Fixed { data: &vals, elem_size: 4 },
                SpillColSlice::Varchar { aux: &vc_aux, data: &vc_data },
                SpillColSlice::String { aux: &s_aux, data: &s_data },
                SpillColSlice::Binary { aux: &b_aux, data: &b_data },
            ];
            writer.spill_run(0, n, &cols, None, None).unwrap();
            let (h, runs) = writer.finish().unwrap();
            assert!(h.path().is_none(), "expected pure RAM spill");
            assert!(
                h.ram_block_count() >= 4,
                "expected >= 4 RAM blocks, got {}",
                h.ram_block_count()
            );
            assert_eq!(h.live_ram_block_count(), h.ram_block_count());
            let f = handles.len();
            handles.push(h);
            for r in runs {
                run_inputs.push((f, r));
            }
        }
        expected.sort_by_key(|r| r.0);

        let handles = Arc::new(handles);
        let initial_blocks: usize = handles.iter().map(|h| h.ram_block_count()).sum();
        let initial_rss = alloc_state.rss_mem_used();
        assert!(initial_rss > 0);

        {
            // Chunk size = 900 rows (< ~3000 rows per block => each block straddles ~3 chunks!).
            let mut cursor = SpillMergeCursor::new_consuming(
                Arc::clone(&handles),
                5,
                I64AscKey { col_idx: 0 },
                run_inputs.clone(),
                alloc.clone(),
            )
            .unwrap();
            // Opening a second consuming cursor over already-consumed block 0 must fail!
            let dup = SpillMergeCursor::new_consuming(
                Arc::clone(&handles),
                5,
                I64AscKey { col_idx: 0 },
                run_inputs,
                alloc.clone(),
            );
            assert!(
                matches!(dup, Err(SpillError::InvalidLayout(_))),
                "double-consume must return InvalidLayout"
            );
            // Reading consumed block 0 via read_exact_at must also return InvalidLayout.
            let mut probe = [0u8; 4];
            assert!(matches!(
                handles[0].read_exact_at(&mut probe, 0),
                Err(SpillError::InvalidLayout(_))
            ));

            let mut picks = Vec::new();
            let mut slices = Vec::new();
            let mut grouped = GroupedPicks::new();
            let mut scratch = MergeColScratch::new(alloc.clone());
            let mut out_ts = AcVec::new_in(alloc.clone());
            let mut d1 = AcVec::new_in(alloc.clone());
            let mut d2 = AcVec::new_in(alloc.clone());
            let mut a2 = AcVec::new_in(alloc.clone());
            let mut d3 = AcVec::new_in(alloc.clone());
            let mut i3 = AcVec::new_in(alloc.clone());
            let mut d4 = AcVec::new_in(alloc.clone());
            let mut i4 = AcVec::new_in(alloc.clone());
            let mut da = AcVec::new_in(alloc.clone());
            let mut di = AcVec::new_in(alloc.clone());

            let mut prev_live: usize = handles.iter().map(|h| h.live_ram_block_count()).sum();
            assert_eq!(prev_live, initial_blocks - num_runs);
            let mut prev_rss_after_release = usize::MAX;
            let mut saw_rss_drop = false;
            let mut pos = 0usize;

            loop {
                out_ts.clear();
                let got = cursor
                    .next_chunk_with(900, &mut picks, &mut slices, None, |blk, r| {
                        out_ts.push(blk[r]).map_err(|_| SpillError::out_of_memory())
                    })
                    .unwrap();
                if got == 0 {
                    break;
                }
                grouped.build(&picks, &slices).unwrap();
                cursor
                    .materialize_column(
                        1,
                        SpillColKind::Fixed { elem_size: 4 },
                        &grouped,
                        &slices,
                        None,
                        &mut d1,
                        &mut da,
                        &mut di,
                        &mut scratch,
                        None,
                    )
                    .unwrap();
                cursor
                    .materialize_column(
                        2,
                        SpillColKind::Varchar,
                        &grouped,
                        &slices,
                        None,
                        &mut d2,
                        &mut a2,
                        &mut di,
                        &mut scratch,
                        None,
                    )
                    .unwrap();
                cursor
                    .materialize_column(
                        3,
                        SpillColKind::String,
                        &grouped,
                        &slices,
                        None,
                        &mut d3,
                        &mut da,
                        &mut i3,
                        &mut scratch,
                        None,
                    )
                    .unwrap();
                cursor
                    .materialize_column(
                        4,
                        SpillColKind::Binary,
                        &grouped,
                        &slices,
                        None,
                        &mut d4,
                        &mut da,
                        &mut i4,
                        &mut scratch,
                        None,
                    )
                    .unwrap();

                // Releasing active_slices drops finished RAM blocks immediately.
                slices.clear();

                let cur_live: usize = handles.iter().map(|h| h.live_ram_block_count()).sum();
                assert!(
                    cur_live <= prev_live,
                    "live RAM block count must drop monotonically: {cur_live} > {prev_live}"
                );
                if cur_live < prev_live {
                    let cur_rss = alloc_state.rss_mem_used();
                    if prev_rss_after_release != usize::MAX && cur_rss < prev_rss_after_release {
                        saw_rss_drop = true;
                    }
                    prev_rss_after_release = cur_rss;
                    prev_live = cur_live;
                }

                for i in 0..got {
                    let exp = &expected[pos + i];
                    assert_eq!(out_ts[i], exp.0);
                    let got_v = i32::from_le_bytes(d1[i * 4..i * 4 + 4].try_into().unwrap());
                    assert_eq!(got_v, exp.1);
                    let got_vc =
                        String::from_utf8(read_varchar(&a2, &d2, i).unwrap().to_vec()).unwrap();
                    assert_eq!(got_vc, exp.2);
                    assert_eq!(read_string(&i3, &d3, i).as_deref(), Some(exp.3.as_str()));
                    assert_eq!(read_binary(&i4, &d4, i), Some(exp.4.as_slice()));
                }
                pos += got;
            }
            assert_eq!(pos, expected.len());
            assert!(
                saw_rss_drop,
                "expected RSS to drop monotonically as RAM blocks are consumed (num_runs={num_runs})"
            );
            for h in handles.iter() {
                assert_eq!(h.live_ram_block_count(), 0);
                // ram_block_count() stays unchanged for metadata inspection.
                assert!(h.ram_block_count() >= 4);
            }
        }
        // After cursor is dropped, handles still exist but hold 0 live RAM blocks -> 0 RSS!
        assert_eq!(
            alloc_state.rss_mem_used(),
            0,
            "consumed SpillFileHandle must hold 0 RSS even before Drop"
        );
        drop(handles);
    }

    // 2. Hybrid RAM + disk run with consuming merge AND mid-merge cancellation zero-leak test.
    {
        let mut expected_ts = Vec::new();
        let mut writer = SpillWriter::create_with_ram_budget(
            tmp.path(),
            7,
            SPILL_MIN_BLOCK_RAW_BYTES,
            Some(Arc::new(AtomicUsize::new(120 * 1024))), // ~1-2 blocks in RAM, rest on disk
            alloc.clone(),
        )
        .unwrap();
        let n = 16_000usize;
        let ts: Vec<i64> = (0..n as i64).collect();
        let mut vc_aux = Vec::new();
        let mut vc_data = Vec::new();
        for (i, &t) in ts.iter().enumerate() {
            let s = format!(
                "hybrid_block_val_{i:06}_{:016x}",
                i.wrapping_mul(2654435761)
            );
            push_varchar(&mut vc_aux, &mut vc_data, Some(s.as_bytes()));
            expected_ts.push(t);
        }
        writer
            .spill_run(
                0,
                n,
                &[
                    SpillColSlice::from_i64(&ts),
                    SpillColSlice::Varchar { aux: &vc_aux, data: &vc_data },
                ],
                None,
                None,
            )
            .unwrap();
        let (h, runs) = writer.finish().unwrap();
        assert!(h.ram_block_count() >= 1);
        assert!(h.path().is_some(), "expected hybrid RAM+disk spill");
        let handles = Arc::new(vec![h]);
        let run_inputs: Vec<(usize, SpillRunMeta)> = runs.into_iter().map(|r| (0, r)).collect();

        let mut cursor = SpillMergeCursor::new_consuming(
            Arc::clone(&handles),
            2,
            I64AscKey { col_idx: 0 },
            run_inputs,
            alloc.clone(),
        )
        .unwrap();
        let mut picks = Vec::new();
        let mut slices = Vec::new();
        let mut grouped = GroupedPicks::new();
        let mut scratch = MergeColScratch::new(alloc.clone());
        let mut d1 = AcVec::new_in(alloc.clone());
        let mut a1 = AcVec::new_in(alloc.clone());
        let mut di = AcVec::new_in(alloc.clone());
        let mut got_ts = Vec::new();
        loop {
            let got = cursor
                .next_chunk_with(1_000, &mut picks, &mut slices, None, |blk, r| {
                    got_ts.push(blk[r]);
                    Ok(())
                })
                .unwrap();
            if got == 0 {
                break;
            }
            grouped.build(&picks, &slices).unwrap();
            cursor
                .materialize_column(
                    1,
                    SpillColKind::Varchar,
                    &grouped,
                    &slices,
                    None,
                    &mut d1,
                    &mut a1,
                    &mut di,
                    &mut scratch,
                    None,
                )
                .unwrap();
            slices.clear();
        }
        assert_eq!(got_ts, expected_ts);
        assert_eq!(handles[0].live_ram_block_count(), 0);
        drop(cursor);
        drop((d1, a1, di, scratch));
        assert_eq!(alloc_state.rss_mem_used(), 0);
    }

    // 3. Mid-merge cancellation on consuming cursor must leave 0 leaked bytes.
    {
        let mut writer = SpillWriter::create_with_ram_budget(
            tmp.path(),
            9,
            SPILL_MIN_BLOCK_RAW_BYTES,
            Some(Arc::new(AtomicUsize::new(32 * 1024 * 1024))),
            alloc.clone(),
        )
        .unwrap();
        let n = 10_000usize;
        let ts: Vec<i64> = (0..n as i64).collect();
        let vals: Vec<u8> = (0..n as u32).flat_map(|i| i.to_le_bytes()).collect();
        writer
            .spill_run(
                0,
                n,
                &[
                    SpillColSlice::from_i64(&ts),
                    SpillColSlice::Fixed { data: &vals, elem_size: 4 },
                ],
                None,
                None,
            )
            .unwrap();
        let (h, runs) = writer.finish().unwrap();
        let handles = Arc::new(vec![h]);
        let run_inputs: Vec<(usize, SpillRunMeta)> = runs.into_iter().map(|r| (0, r)).collect();
        let mut cursor = SpillMergeCursor::new_consuming(
            Arc::clone(&handles),
            2,
            I64AscKey { col_idx: 0 },
            run_inputs,
            alloc.clone(),
        )
        .unwrap();
        let mut picks = Vec::new();
        let mut slices = Vec::new();
        let got = cursor
            .next_chunk(500, &mut picks, &mut slices, None)
            .unwrap();
        assert_eq!(got, 500);
        let cancel = AtomicBool::new(true);
        let err = cursor
            .next_chunk(500, &mut picks, &mut slices, Some(&cancel))
            .unwrap_err();
        assert!(err.is_cancelled());
    }
    assert_eq!(alloc_state.rss_mem_used(), 0);
}

#[test]
fn test_spill_writer_staging_retention_low_reallocs_and_oversized_spike_release() {
    let alloc_state = TestAllocatorState::new();
    let alloc = alloc_state.allocator();
    let tmp = tempfile::tempdir().unwrap();

    // Pure disk-backed writer so RSS reflects ONLY staging buffers!
    let mut writer =
        SpillWriter::create(tmp.path(), 0, SPILL_MIN_BLOCK_RAW_BYTES, alloc.clone()).unwrap();

    let n = 1_500usize;
    let ts: Vec<i64> = (0..n as i64).rev().collect();
    let order: Vec<u32> = (0..n as u32).rev().collect();
    let mut vc_aux = Vec::new();
    let mut vc_data = Vec::new();
    let mut s_aux = vec![0i64];
    let mut s_data = Vec::new();
    for i in 0..n {
        let s = format!("steady_state_row_{i:05}_value");
        push_varchar(&mut vc_aux, &mut vc_data, Some(s.as_bytes()));
        push_string(&mut s_aux, &mut s_data, Some(&s));
    }
    let cols = [
        SpillColSlice::from_i64(&ts),
        SpillColSlice::Varchar { aux: &vc_aux, data: &vc_data },
        SpillColSlice::String { aux: &s_aux, data: &s_data },
    ];

    // Warm up staging buffers over 2 runs.
    for _ in 0..2 {
        writer.spill_run(0, n, &cols, Some(&order), None).unwrap();
    }
    let warm_rss = alloc_state.rss_mem_used();
    assert!(
        warm_rss > 0 && warm_rss <= 6 * SPILL_MIN_BLOCK_RAW_BYTES,
        "expected warm bounded staging RSS, got {warm_rss}"
    );

    // Next 48 runs must reuse warm staging buffers with ZERO reallocs and ZERO mallocs!
    let reallocs_before = alloc_state.realloc_count();
    let mallocs_before = alloc_state.malloc_count();
    for _ in 0..48 {
        writer.spill_run(0, n, &cols, Some(&order), None).unwrap();
    }
    let steady_reallocs = alloc_state.realloc_count() - reallocs_before;
    let steady_mallocs = alloc_state.malloc_count() - mallocs_before;
    assert_eq!(
        steady_reallocs, 0,
        "warm SpillWriter::spill_run must do 0 reallocs over 48 runs, got {steady_reallocs}"
    );
    assert_eq!(
        steady_mallocs, 0,
        "warm SpillWriter::spill_run must do 0 QdbAllocator mallocs over 48 runs, got {steady_mallocs}"
    );

    // Spill one oversized 1 MiB single-row spike (> 2 * SPILL_MIN_BLOCK_RAW_BYTES = 512 KiB)
    // and verify staging buffers exceeding their cap are released immediately after spill_run!
    let big_ts = [42i64];
    let big_payload = vec![b'X'; 1024 * 1024];
    let mut big_vc_aux = Vec::new();
    let mut big_vc_data = Vec::new();
    push_varchar(&mut big_vc_aux, &mut big_vc_data, Some(&big_payload));
    let mut big_s_aux = vec![0i64];
    let mut big_s_data = Vec::new();
    push_string(&mut big_s_aux, &mut big_s_data, Some("ok"));
    writer
        .spill_run(
            0,
            1,
            &[
                SpillColSlice::from_i64(&big_ts),
                SpillColSlice::Varchar { aux: &big_vc_aux, data: &big_vc_data },
                SpillColSlice::String { aux: &big_s_aux, data: &big_s_data },
            ],
            None,
            None,
        )
        .unwrap();
    let post_spike_rss = alloc_state.rss_mem_used();
    assert!(
        post_spike_rss <= 6 * SPILL_MIN_BLOCK_RAW_BYTES,
        "oversized spike must not stay retained in SpillWriter staging buffers (rss={post_spike_rss})"
    );

    // Explicit release_staging_buffers must drop disk writer RSS to 0 immediately.
    writer.release_staging_buffers();
    assert_eq!(
        alloc_state.rss_mem_used(),
        0,
        "release_staging_buffers must free all tracked staging memory"
    );

    let (handle, runs) = writer.finish().unwrap();
    assert_eq!(runs.len(), 51);
    drop(handle);
    assert_eq!(alloc_state.rss_mem_used(), 0);
}
