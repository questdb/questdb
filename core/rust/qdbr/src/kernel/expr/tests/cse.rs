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

//! Exhaustive tests for compile-time and runtime Common Subexpression Elimination
//! ([`crate::kernel::expr::cse`]): plan deduplication, runtime skip/alias proofs,
//! register footprint, all SQL types and layouts, filters with adaptive reordering,
//! control-flow / short-circuit safety, volatility / impurity / interning exclusions,
//! exact error-position preservation, multi-piece / OOM / renew lifecycle, and
//! randomized differential fuzzing against a row-by-row oracle.

use super::decimal::Paper;
use super::layouts::{read, read_arrays, utf16, Bytes, Column};
use super::symbols::Dictionary;
use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::error::KernelErrorKind;
use crate::kernel::expr::errors::ErrorKind;
use crate::kernel::expr::eval::{Batch, Evaluator, Memory};
use crate::kernel::expr::filter::{Candidates, Outcome};
use crate::kernel::expr::input::{layout, ColumnDesc, VARCHAR_ASCII, VARCHAR_NULL};
use crate::kernel::expr::output::{Lifetime, Values};
use crate::kernel::expr::pieces::column_from;
use crate::kernel::expr::program::{flags, Program};
use crate::kernel::expr::random::Rnd;
use crate::kernel::expr::services::Services;
use crate::kernel::expr::slots::Slots;
use crate::kernel::expr::state::{Filtered, Known, Options};
use crate::kernel::expr::types::{null_bytes, SqlType};
use crate::kernel::lists::Excess;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

fn decimal_type(precision: u8, scale: u8) -> SqlType {
    SqlType::decimal(precision as u32, scale as u32)
}

fn decimal_const(w: &mut Writer, ty: SqlType, val: i128) -> u16 {
    let width = ty.vector_width().unwrap();
    match width {
        8 => w.constant(ty, &(val as i64).to_le_bytes()),
        16 => {
            let words: [u64; 2] = Paper::of(val).words();
            let mut bytes = [0u8; 16];
            bytes[..8].copy_from_slice(&words[0].to_le_bytes());
            bytes[8..].copy_from_slice(&words[1].to_le_bytes());
            w.constant(ty, &bytes)
        }
        32 => {
            let words: [u64; 4] = Paper::of(val).words();
            let mut bytes = [0u8; 32];
            for (i, word) in words.iter().enumerate() {
                bytes[i * 8..(i + 1) * 8].copy_from_slice(&word.to_le_bytes());
            }
            w.constant(ty, &bytes)
        }
        _ => panic!("unsupported decimal width {width}"),
    }
}

fn read_decimal_i128(output: &OutputDesc, rows: usize) -> Vec<Option<i128>> {
    if output.layout == layout::COMPACT {
        let held = output.rows as usize;
        // SAFETY: output holds `held` compact i64 decimal values.
        let vals = unsafe { std::slice::from_raw_parts(output.data as *const i64, held) };
        return (0..rows)
            .map(|r| {
                let v = vals[r % held];
                (v != i64::MIN).then_some(v as i128)
            })
            .collect();
    }
    assert_eq!(output.layout, layout::FIXED);
    let held = output.rows as usize;
    let width = output.data_size as usize / held.max(1);
    match width {
        16 => {
            // SAFETY: output holds `held` 16-byte decimal values.
            let vals = unsafe { std::slice::from_raw_parts(output.data as *const [u64; 2], held) };
            let null_raw = null_bytes(decimal_type(25, 4)).unwrap();
            let null_w = [
                u64::from_le_bytes(null_raw[..8].try_into().unwrap()),
                u64::from_le_bytes(null_raw[8..16].try_into().unwrap()),
            ];
            (0..rows)
                .map(|r| {
                    let w = vals[r % held];
                    if w == null_w {
                        None
                    } else {
                        Some(((w[0] as i64 as i128) << 64) | (w[1] as u128 as i128))
                    }
                })
                .collect()
        }
        32 => {
            // SAFETY: output holds `held` 32-byte decimal values.
            let vals = unsafe { std::slice::from_raw_parts(output.data as *const [u64; 4], held) };
            let null_raw = null_bytes(decimal_type(40, 4)).unwrap();
            let null_w: [u64; 4] = std::array::from_fn(|i| {
                u64::from_le_bytes(null_raw[i * 8..(i + 1) * 8].try_into().unwrap())
            });
            (0..rows)
                .map(|r| {
                    let w = vals[r % held];
                    if w == null_w {
                        None
                    } else {
                        Some(((w[2] as i64 as i128) << 64) | (w[3] as u128 as i128))
                    }
                })
                .collect()
        }
        _ => panic!("unexpected decimal width {width}"),
    }
}

fn dict_varchar_aux(entries: &[Option<&str>]) -> Vec<[u64; 2]> {
    entries
        .iter()
        .map(|entry| match entry {
            None => [VARCHAR_NULL, 0],
            Some(s) => {
                let bytes = s.as_bytes();
                let ascii = if bytes.is_ascii() { VARCHAR_ASCII } else { 0 };
                [((bytes.len() as u64) << 4) | ascii, bytes.as_ptr() as u64]
            }
        })
        .collect()
}

fn dict_varchar_desc(codes: &[i32], aux: &[[u64; 2]], dict_id: u64) -> ColumnDesc {
    ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::VARCHAR.code(),
        data: codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(codes) as u64,
        aux: aux.as_ptr() as u64,
        aux_size: std::mem::size_of_val(aux) as u64,
        identity_step: 1,
        symbols: dict_id,
        ..ColumnDesc::default()
    }
}

/// Evaluates `program` directly via [`Evaluator`] and [`Memory`] over all roots,
/// returning `(memory, out_bufs)` so tests can inspect vector pointers and unexecuted subtrees.
fn eval_raw(
    program: &Program,
    columns: &[ColumnDesc],
    rows: usize,
    tas: &TestAllocatorState,
) -> (Memory, Vec<Vec<u8>>) {
    let mut memory = Memory::new(program, &tas.allocator()).unwrap();
    let mut evaluator = Evaluator::new(tas.allocator(), Tier::detect());
    memory.begin(program, rows).unwrap();
    // Lend output buffers to fixed-width `is_output` root vectors just as `State` does.
    let mut out_bufs: Vec<Vec<u8>> = program
        .outputs()
        .iter()
        .map(|root| vec![0u8; rows.max(1) * root.ty.vector_width().unwrap_or(1)])
        .collect();
    for (idx, root) in program.outputs().iter().enumerate() {
        if root.has_room(program).unwrap() {
            for at in root.writers(program) {
                // SAFETY: `out_bufs` is returned alongside `memory` and kept alive by the caller.
                unsafe {
                    memory
                        .registers
                        .vector_mut(at)
                        .unwrap()
                        .lend(out_bufs[idx].as_mut_ptr(), rows.max(1));
                }
            }
        }
    }
    let batch = Batch {
        program,
        slots: Slots::NONE,
        columns,
        rows,
        fallible: None,
        keyed: None,
        dict_keyed: None,
        services: Services::NONE,
        is_drawn: false,
    };
    for (index, &root) in program.roots().iter().enumerate() {
        memory.failures.begin_root(index as u16).unwrap();
        // SAFETY: `columns` and `out_bufs` live across the loop.
        unsafe { evaluator.evaluate(root, &batch, &mut memory) }.unwrap();
    }
    (memory, out_bufs)
}

// ---------------------------------------------------------------------------
// 1. TPC-H Q01: DOUBLE + DECIMAL (compact, non-compact, DECIMAL256 fallible)
// ---------------------------------------------------------------------------

#[test]
fn tpch_q01_double_deduplicates_and_skips_inner_subexpression_at_runtime() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();

    // Root 0: l_extendedprice * (1.0 - l_discount)
    let ep0 = w.column(0, SqlType::DOUBLE);
    let one0 = w.constant(SqlType::DOUBLE, &1.0f64.to_le_bytes());
    let disc0 = w.column(1, SqlType::DOUBLE);
    let one_minus_disc0 = w.call("SUB_DOUBLE", SqlType::DOUBLE, &[one0, disc0]);
    let root0 = w.call("MUL_DOUBLE", SqlType::DOUBLE, &[ep0, one_minus_disc0]);
    w.root(root0);

    // Root 1: l_extendedprice * (1.0 - l_discount) * (1.0 + l_tax)
    let ep1 = w.column(0, SqlType::DOUBLE);
    let one1 = w.constant(SqlType::DOUBLE, &1.0f64.to_le_bytes());
    let disc1 = w.column(1, SqlType::DOUBLE);
    let one_minus_disc1 = w.call("SUB_DOUBLE", SqlType::DOUBLE, &[one1, disc1]);
    let inner_mul1 = w.call("MUL_DOUBLE", SqlType::DOUBLE, &[ep1, one_minus_disc1]);
    let one2 = w.constant(SqlType::DOUBLE, &1.0f64.to_le_bytes());
    let tax1 = w.column(2, SqlType::DOUBLE);
    let one_plus_tax1 = w.call("ADD_DOUBLE", SqlType::DOUBLE, &[one2, tax1]);
    let root1 = w.call("MUL_DOUBLE", SqlType::DOUBLE, &[inner_mul1, one_plus_tax1]);
    w.root(root1);

    let program = parse(&w, &tas).unwrap();
    // Exact compile-time deduplication assertions:
    // - Only `l_extendedprice * (1.0 - l_discount)` gets a slot; inner `1.0 - l_discount`
    //   inside Root 1 is pruned because Root 1 hits `inner_mul1` pre-order.
    assert_eq!(program.cse().slot_count(), 1);
    assert_eq!(program.cse().eliminated_count(), 1);
    let slot = program
        .cse()
        .slot_of(root0)
        .expect("root0 must own CSE slot");
    assert_eq!(program.cse().producer(slot), root0);
    assert_eq!(program.cse().slot_of(inner_mul1), Some(slot));
    assert_eq!(program.cse().slot_of(one_minus_disc0), None);
    assert_eq!(program.cse().slot_of(one_minus_disc1), None);
    // Root 0 is `is_output` (`Room::None`), so keeping it alive adds ZERO register bytes
    // beyond what Root 1's fallback already needs.
    assert!(program.instr(root0 as usize).unwrap().is_output);

    let ep = [100.0f64, 0.0, -42.5, f64::NAN, 1e12, f64::INFINITY, -0.0];
    let disc = [0.05f64, 0.10, 0.0, 0.02, 0.07, 0.01, 0.5];
    let tax = [0.08f64, 0.0, 0.04, 0.05, f64::NAN, 0.02, 0.1];
    let cols = [
        fixed(SqlType::DOUBLE, &ep),
        fixed(SqlType::DOUBLE, &disc),
        fixed(SqlType::DOUBLE, &tax),
    ];

    // Runtime execution proof: `one_minus_disc1` NEVER executes (rows == 0) and
    // `inner_mul1` zero-copy aliases `root0`'s buffer!
    let (memory, _out_bufs) = eval_raw(&program, &cols, ep.len(), &tas);
    assert_eq!(
        memory.vector(one_minus_disc1).unwrap().rows(),
        0,
        "Root 1 inner `1.0 - l_discount` should be skipped by CSE at runtime"
    );
    assert_eq!(
        memory.vector(inner_mul1).unwrap().bytes().as_ptr(),
        memory.vector(root0).unwrap().bytes().as_ptr(),
        "Root 1 `inner_mul1` must alias Root 0's output vector directly"
    );

    // Numerical verification across every SIMD tier and single/multi-piece mode.
    for tier in tiers() {
        for share in [0, 1, 16] {
            let mut s = state_on(&w, tier, &tas);
            s.open().unwrap();
            let mut values = Values::new(&tas.allocator());
            let opts = Options { share, ..Options::default() };
            // SAFETY: `cols` outlives evaluation.
            let done = unsafe { s.evaluate_into(&mut values, &cols, ep.len(), opts) }.unwrap();
            assert_eq!(done, ep.len());
            let out0 = super::values::<f64>(&values.outputs()[0], ep.len());
            let out1 = super::values::<f64>(&values.outputs()[1], ep.len());
            for i in 0..ep.len() {
                let exp0 = ep[i] * (1.0 - disc[i]);
                let exp1 = exp0 * (1.0 + tax[i]);
                assert_eq!(
                    out0[i].to_bits(),
                    exp0.to_bits(),
                    "root0 row {i} tier {} share {share}",
                    tier.isa().name()
                );
                assert_eq!(
                    out1[i].to_bits(),
                    exp1.to_bits(),
                    "root1 row {i} tier {} share {share}",
                    tier.isa().name()
                );
            }
        }
    }
    drop(memory);
    drop(program);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn tpch_q01_decimal_compact_non_compact_and_multi_piece_cse() {
    let tas = TestAllocatorState::new();
    let d12_2 = decimal_type(12, 2); // DECIMAL64
    let d13_2 = decimal_type(13, 2); // DECIMAL64
    let d76_4 = decimal_type(76, 4); // Java's declared MUL_DECIMAL type (narrowed to DECIMAL128(25,4) internally!)
    let d76_6 = decimal_type(76, 6); // Java's declared MUL_DECIMAL type

    // Test both `flags::COMPACT` on Root 0 (exact real Java GroupSpec lowering!)
    // and without `COMPACT`.
    for (root0_flags, root1_flags) in [
        (flags::COMPACT, flags::COMPACT),
        (flags::COMPACT, 0),
        (0, flags::COMPACT),
        (0, 0),
    ] {
        let mut w = Writer::default();
        // Root 0: l_extendedprice * (1.00 - l_discount)
        let ep0 = w.column(0, d12_2);
        let one0 = decimal_const(&mut w, d12_2, 100);
        let disc0 = w.column(1, d12_2);
        let sub0 = w.call("SUB_DECIMAL", d13_2, &[one0, disc0]);
        let root0 = w.call_flags("MUL_DECIMAL", root0_flags, d76_4, &[ep0, sub0]);
        w.root(root0);

        // Root 1: l_extendedprice * (1.00 - l_discount) * (1.00 + l_tax)
        let ep1 = w.column(0, d12_2);
        let one1 = decimal_const(&mut w, d12_2, 100);
        let disc1 = w.column(1, d12_2);
        let sub1 = w.call("SUB_DECIMAL", d13_2, &[one1, disc1]);
        let inner_mul1 = w.call("MUL_DECIMAL", d76_4, &[ep1, sub1]);
        let one2 = decimal_const(&mut w, d12_2, 100);
        let tax1 = w.column(2, d12_2);
        let add1 = w.call("ADD_DECIMAL", d13_2, &[one2, tax1]);
        let root1 = w.call_flags("MUL_DECIMAL", root1_flags, d76_6, &[inner_mul1, add1]);
        w.root(root1);

        let program = parse(&w, &tas).unwrap();
        // When Root 0 has `flags::COMPACT` (real Java GroupSpec TPC-H Q01 lowering!),
        // Root 0 (widened to DECIMAL256(76,4) by `read_as`) and `inner_mul1` (narrowed to
        // DECIMAL128(25,4)) STILL merge into ONE compact CSE slot, pruning `1.00 - disc`!
        let root0_compact = root0_flags & flags::COMPACT != 0;
        if root0_compact {
            assert_eq!(
                program.cse().slot_count(),
                1,
                "flags ({root0_flags}, {root1_flags})"
            );
            assert_eq!(program.cse().eliminated_count(), 1);
            let slot = program.cse().slot_of(root0).unwrap();
            assert_eq!(program.cse().slot_of(inner_mul1), Some(slot));
            assert_eq!(program.cse().slot_of(sub1), None);
            assert!(program.instr(root0 as usize).unwrap().is_compactable);
            assert!(program.instr(inner_mul1 as usize).unwrap().is_compactable);
        } else {
            // Non-compact Root 0 (32B DECIMAL256) cannot alias 16B DECIMAL128 `inner_mul1`,
            // while `1.00 - disc` (both DECIMAL64) STILL merges cleanly!
            assert_eq!(program.cse().slot_count(), 1);
            let slot = program.cse().slot_of(sub0).unwrap();
            assert_eq!(program.cse().slot_of(sub1), Some(slot));
        }

        // Batch 1: values fitting in compact 64-bit; Batch 2: huge value forcing wide fallback.
        let batches: &[(&[i64], &[i64], &[i64])] = &[
            (
                &[10_000, i64::MIN, 0, -50_000, 123_456],
                &[5, 10, 0, 2, 7],
                &[8, 0, 4, 5, i64::MIN],
            ),
            (
                &[999_999_999_999, 100_000_000_000, -999_999_999_999, i64::MIN],
                &[-900_000_000_000, 0, 50, 10],
                &[800_000_000_000, 5, 100, 0],
            ),
        ];

        // Runtime skip proof on compact Batch 1 when `root0` has `flags::COMPACT`!
        if root0_compact {
            let (ep, disc, tax) = batches[0];
            let cols = [fixed(d12_2, ep), fixed(d12_2, disc), fixed(d12_2, tax)];
            let (memory, _out_bufs) = eval_raw(&program, &cols, ep.len(), &tas);
            assert_eq!(
                memory.vector(sub1).unwrap().rows(),
                0,
                "Root 1 inner `1.00 - disc` must be skipped by CSE on compact DECIMAL"
            );
            assert_eq!(
                memory.vector(inner_mul1).unwrap().bytes().as_ptr(),
                memory.vector(root0).unwrap().bytes().as_ptr(),
                "Root 1 `inner_mul1` must alias Root 0's compact DECIMAL buffer directly"
            );
        }

        for tier in tiers() {
            for share in [0, 1, 32] {
                let mut s = state_on(&w, tier, &tas);
                s.open().unwrap();
                for &(ep, disc, tax) in batches {
                    let cols = [fixed(d12_2, ep), fixed(d12_2, disc), fixed(d12_2, tax)];
                    let mut values = Values::new(&tas.allocator());
                    let opts = Options { share, ..Options::default() };
                    // SAFETY: `cols` outlives evaluation.
                    let done =
                        unsafe { s.evaluate_into(&mut values, &cols, ep.len(), opts) }.unwrap();
                    assert_eq!(done, ep.len());
                    assert!(values.errors().is_empty());
                    let out0 = read_decimal_i128(&values.outputs()[0], ep.len());
                    let out1 = read_decimal_i128(&values.outputs()[1], ep.len());
                    for i in 0..ep.len() {
                        let exp0 = if ep[i] == i64::MIN || disc[i] == i64::MIN {
                            None
                        } else {
                            Some(ep[i] as i128 * (100 - disc[i] as i128))
                        };
                        let exp1 = match (exp0, tax[i]) {
                            (Some(v), t) if t != i64::MIN => Some(v * (100 + t as i128)),
                            _ => None,
                        };
                        assert_eq!(out0[i], exp0, "root0 row {i} share {share}");
                        assert_eq!(out1[i], exp1, "root1 row {i} share {share}");
                    }
                }
            }
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// 2. Multi-root, interior producers, nested CSE, Op::Reversed, LET/REF
// ---------------------------------------------------------------------------

#[test]
fn multi_root_nested_reversed_and_let_ref_cse() {
    let tas = TestAllocatorState::new();

    // A. Interior producer shared across 4 roots (`SELECT (x+y)*2, (x+y)*3, (x+y)-z, x+y`):
    {
        let mut w = Writer::default();
        let make_xy = |w: &mut Writer| {
            let x = w.column(0, SqlType::LONG);
            let y = w.column(1, SqlType::LONG);
            w.call("ADD_LONG", SqlType::LONG, &[x, y])
        };
        let xy0 = make_xy(&mut w);
        let two = w.long(2);
        let r0 = w.call("MUL_LONG", SqlType::LONG, &[xy0, two]);
        w.root(r0);

        let xy1 = make_xy(&mut w);
        let three = w.long(3);
        let r1 = w.call("MUL_LONG", SqlType::LONG, &[xy1, three]);
        w.root(r1);

        let xy2 = make_xy(&mut w);
        let z = w.column(2, SqlType::LONG);
        let r2 = w.call("SUB_LONG", SqlType::LONG, &[xy2, z]);
        w.root(r2);

        let xy3 = make_xy(&mut w);
        w.root(xy3);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 1);
        assert_eq!(program.cse().eliminated_count(), 3);
        let slot = program.cse().slot_of(xy0).unwrap();
        assert_eq!(program.cse().producer(slot), xy0);
        assert_eq!(program.cse().slot_of(xy1), Some(slot));
        assert_eq!(program.cse().slot_of(xy2), Some(slot));
        assert_eq!(program.cse().slot_of(xy3), Some(slot));

        let x = [10i64, LONG_NULL, -7, 0, i64::MAX / 8];
        let y = [5i64, 1, 3, LONG_NULL, 100];
        let z = [2i64, 9, -4, 1, 50];
        let cols = [
            fixed(SqlType::LONG, &x),
            fixed(SqlType::LONG, &y),
            fixed(SqlType::LONG, &z),
        ];

        for share in [0, 1, 16] {
            let mut s = state(&w, &tas);
            s.open().unwrap();
            let mut values = Values::new(&tas.allocator());
            let opts = Options { share, ..Options::default() };
            // SAFETY: `cols` outlives evaluation.
            unsafe { s.evaluate_into(&mut values, &cols, x.len(), opts) }.unwrap();
            let outs: Vec<Vec<i64>> = (0..4)
                .map(|k| super::values::<i64>(&values.outputs()[k], x.len()))
                .collect();
            for i in 0..x.len() {
                let xy = if x[i] == LONG_NULL || y[i] == LONG_NULL {
                    LONG_NULL
                } else {
                    x[i] + y[i]
                };
                assert_eq!(outs[0][i], if xy == LONG_NULL { LONG_NULL } else { xy * 2 });
                assert_eq!(outs[1][i], if xy == LONG_NULL { LONG_NULL } else { xy * 3 });
                assert_eq!(
                    outs[2][i],
                    if xy == LONG_NULL || z[i] == LONG_NULL {
                        LONG_NULL
                    } else {
                        xy - z[i]
                    }
                );
                assert_eq!(outs[3][i], xy);
            }
        }
    }

    // B. `Op::Reversed` (`REM_LONG` evaluates right operand BEFORE left operand -> `src > dst`!):
    {
        let mut w = Writer::default();
        let a0 = w.column(0, SqlType::LONG);
        let b0 = w.column(1, SqlType::LONG);
        let left_sum = w.call("ADD_LONG", SqlType::LONG, &[a0, b0]);
        let a1 = w.column(0, SqlType::LONG);
        let b1 = w.column(1, SqlType::LONG);
        let right_sum = w.call("ADD_LONG", SqlType::LONG, &[a1, b1]);
        // `REM_LONG` is `Op::Guarded { first: 1 }` / `Op::Reversed`: right evaluates BEFORE left!
        let rem = w.call("REM_LONG", SqlType::LONG, &[left_sum, right_sum]);
        w.root(rem);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 1);
        let slot = program.cse().slot_of(right_sum).unwrap();
        // Right operand evaluates first, so `right_sum` (higher index!) is the producer!
        assert_eq!(program.cse().producer(slot), right_sum);
        assert_eq!(program.cse().slot_of(left_sum), Some(slot));

        let a = [10i64, 0, -5, LONG_NULL, 7];
        let b = [5i64, 0, 5, 3, -2];
        let cols = [fixed(SqlType::LONG, &a), fixed(SqlType::LONG, &b)];
        let mut s = state(&w, &tas);
        let out = evaluate::<i64>(&mut s, &cols, a.len());
        // (a+b) % (a+b) == 0 whenever a+b != 0 and non-NULL, else LONG_NULL.
        assert_eq!(out, vec![vec![0, LONG_NULL, LONG_NULL, LONG_NULL, 0]]);
    }

    // C. `LET` / `REF`: `REF(v)` resolves to `v`'s canonical value number so `REF(v) * 2`
    //    matches `(a + b) * 2` in Root 1!
    {
        let mut w = Writer::default();
        let a0 = w.column(0, SqlType::LONG);
        let b0 = w.column(1, SqlType::LONG);
        let val = w.call("ADD_LONG", SqlType::LONG, &[a0, b0]);
        let r_val = w.instr("REF", 0, SqlType::LONG, &[val], &[]);
        let two0 = w.long(2);
        let mul0 = w.call("MUL_LONG", SqlType::LONG, &[r_val, two0]);
        let let0 = w.instr("LET", 0, SqlType::LONG, &[val, mul0], &[]);
        w.root(let0);

        let a1 = w.column(0, SqlType::LONG);
        let b1 = w.column(1, SqlType::LONG);
        let add1 = w.call("ADD_LONG", SqlType::LONG, &[a1, b1]);
        let two1 = w.long(2);
        let mul1 = w.call("MUL_LONG", SqlType::LONG, &[add1, two1]);
        let five = w.long(5);
        let root1 = w.call("ADD_LONG", SqlType::LONG, &[mul1, five]);
        w.root(root1);

        let program = parse(&w, &tas).unwrap();
        // `mul0` (`REF(val) * 2`) and `mul1` (`(a + b) * 2`) share ONE CSE slot!
        assert_eq!(program.cse().slot_count(), 1);
        let slot = program.cse().slot_of(mul0).unwrap();
        assert_eq!(program.cse().slot_of(mul1), Some(slot));

        let a = [1i64, 2, LONG_NULL, -4];
        let b = [3i64, 4, 5, 10];
        let cols = [fixed(SqlType::LONG, &a), fixed(SqlType::LONG, &b)];
        let mut s = state(&w, &tas);
        let out = evaluate::<i64>(&mut s, &cols, a.len());
        assert_eq!(
            out,
            vec![vec![8, 12, LONG_NULL, 12], vec![13, 17, LONG_NULL, 17],]
        );
    }

    // D. `LET` over impure `RND_NUMBER`: two `REF`s to the SAME `LET` MAY CSE,
    //    while two separate `LET`s over `RND_NUMBER` MUST NOT CSE!
    {
        let mut w = Writer::default();
        let rnd0 = w.call("RND_NUMBER", SqlType::LONG, &[]);
        let r0a = w.instr("REF", 0, SqlType::LONG, &[rnd0], &[]);
        let c1a = w.long(1);
        let p0a = w.call("ADD_LONG", SqlType::LONG, &[r0a, c1a]);
        let r0b = w.instr("REF", 0, SqlType::LONG, &[rnd0], &[]);
        let c1b = w.long(1);
        let p0b = w.call("ADD_LONG", SqlType::LONG, &[r0b, c1b]);
        let body0 = w.call("ADD_LONG", SqlType::LONG, &[p0a, p0b]);
        let let0 = w.instr("LET", 0, SqlType::LONG, &[rnd0, body0], &[]);
        w.root(let0);

        let rnd1 = w.call("RND_NUMBER", SqlType::LONG, &[]);
        let r1 = w.instr("REF", 0, SqlType::LONG, &[rnd1], &[]);
        let c1c = w.long(1);
        let p1 = w.call("ADD_LONG", SqlType::LONG, &[r1, c1c]);
        let let1 = w.instr("LET", 0, SqlType::LONG, &[rnd1, p1], &[]);
        w.root(let1);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 1);
        assert_eq!(program.cse().slot_of(p0a), program.cse().slot_of(p0b));
        assert_eq!(program.cse().slot_of(p1), None);
        assert_eq!(program.cse().slot_of(rnd0), None);
        assert_eq!(program.cse().slot_of(rnd1), None);

        let mut s = state(&w, &tas);
        s.set_random(Rnd::new(7, 13));
        s.open().unwrap();
        let out = evaluate::<i64>(&mut s, &[], 8);
        // Root 0 is 2 * (rnd0 + 1) (even for non-null), Root 1 is (rnd1 + 1) from a DIFFERENT draw!
        assert_ne!(
            out[0],
            out[1].iter().map(|v| v.wrapping_mul(2)).collect::<Vec<_>>()
        );
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// 3. Variable-width (VARCHAR arenas, STRING, ARRAY), Prepared, SYMBOL, DICT
// ---------------------------------------------------------------------------

#[test]
fn variable_width_varchar_arenas_string_array_prepared_symbol_and_dict_cse() {
    let tas = TestAllocatorState::new();

    // A. VARCHAR: arena-allocating output producer (`QUOTE_IDENT`, in `OUTPUTS+0`) reused
    //    by scratch consumers (`LENGTH_VARCHAR`, `STRPOS`, and `TRIM(QUOTE_IDENT(s))` in a
    //    second VARCHAR output root!) under both `Lifetime::Batch` and `Lifetime::Values`,
    //    multi-piece, `share_column`, and reading outputs AFTER `State` is renewed & dropped!
    {
        let mut w = Writer::default();
        let s0 = w.column(0, SqlType::VARCHAR);
        let q0 = w.call("QUOTE_IDENT", SqlType::VARCHAR, &[s0]);
        w.root(q0);

        let s1 = w.column(0, SqlType::VARCHAR);
        let q1 = w.call("QUOTE_IDENT", SqlType::VARCHAR, &[s1]);
        let len1 = w.call("LENGTH_VARCHAR", SqlType::INT, &[q1]);
        w.root(len1);

        let s2 = w.column(0, SqlType::VARCHAR);
        let q2 = w.call("QUOTE_IDENT", SqlType::VARCHAR, &[s2]);
        let needle = w.constant(SqlType::VARCHAR, b"a");
        let pos2 = w.call("STRPOS", SqlType::INT, &[q2, needle]);
        w.root(pos2);

        // Second VARCHAR root taking a zero-copy `TRIM` of `QUOTE_IDENT(s)` (inner `q3` is
        // in `SCRATCH` so it DOES reuse `q0`, while `Values::complete` copies into Root 3's
        // own independent output arena!).
        let s3 = w.column(0, SqlType::VARCHAR);
        let q3 = w.call("QUOTE_IDENT", SqlType::VARCHAR, &[s3]);
        let trim3 = w.call("TRIM", SqlType::VARCHAR, &[q3]);
        w.root(trim3);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 1);
        assert_eq!(program.cse().eliminated_count(), 3);
        let slot = program.cse().slot_of(q0).unwrap();
        assert_eq!(program.cse().slot_of(q1), Some(slot));
        assert_eq!(program.cse().slot_of(q2), Some(slot));
        assert_eq!(program.cse().slot_of(q3), Some(slot));

        let raw: Vec<Bytes> = vec![
            Some(b"alpha 1".to_vec()),
            None,
            Some(b"".to_vec()),
            Some(b"a\"b".to_vec()),
            Some("caf\u{e9} a".as_bytes().to_vec()),
            Some(b"a much longer ascii text for arena test".to_vec()),
        ];
        let col = Column::varchar(&raw);
        for lifetime in [Lifetime::Batch, Lifetime::Values] {
            for share in [0, 1, 64] {
                let mut kept = Values::new(&tas.allocator());
                {
                    let mut s = state(&w, &tas);
                    s.open().unwrap();
                    let opts = Options { share, lifetime, first: 0 };
                    // SAFETY: `col` outlives evaluation.
                    let done =
                        unsafe { s.evaluate_into(&mut kept, &[col.desc()], raw.len(), opts) }
                            .unwrap();
                    assert_eq!(done, raw.len());
                    s.renew(&mut Excess::new(usize::MAX));
                }
                // `State` is now dropped; `kept` must still hold every slice safely!
                let expected_q: Vec<Bytes> = vec![
                    Some(b"\"alpha 1\"".to_vec()),
                    None,
                    Some(b"".to_vec()),
                    Some(b"\"a\"\"b\"".to_vec()),
                    Some("\"caf\u{e9} a\"".as_bytes().to_vec()),
                    Some(b"\"a much longer ascii text for arena test\"".to_vec()),
                ];
                let out0 = read(&kept.outputs()[0], raw.len());
                let out1 = super::values::<i32>(&kept.outputs()[1], raw.len());
                let out2 = super::values::<i32>(&kept.outputs()[2], raw.len());
                let out3 = read(&kept.outputs()[3], raw.len());
                assert_eq!(out0, expected_q);
                assert_eq!(out1, vec![9, -1, 0, 6, 8, 41]);
                assert_eq!(out2, vec![2, INT_NULL, 0, 2, 3, 2]);
                assert_eq!(out3, expected_q);
            }
        }
        // Verify both VARCHAR outputs own independent arenas via `share_column` using enough
        // live bytes to exceed the 50% arena fill threshold!
        let large_raw: Vec<Bytes> = (0..128)
            .map(|i| Some(format!("long quoted payload row {i:04} with spaces").into_bytes()))
            .collect();
        let large_col = Column::varchar(&large_raw);
        let mut kept = Values::new(&tas.allocator());
        let mut s = state(&w, &tas);
        s.open().unwrap();
        let opts = Options { lifetime: Lifetime::Values, ..Options::default() };
        // SAFETY: `large_col` outlives evaluation.
        let done =
            unsafe { s.evaluate_into(&mut kept, &[large_col.desc()], large_raw.len(), opts) }
                .unwrap();
        assert_eq!(done, large_raw.len());
        let desc0 = kept.outputs()[0].column(SqlType::VARCHAR);
        let desc3 = kept.outputs()[3].column(SqlType::VARCHAR);
        // SAFETY: `desc0` and `desc3` come from `kept`.
        let h0 = unsafe { kept.share_column(&desc0, large_raw.len(), SqlType::VARCHAR) }.unwrap();
        let h3 = unsafe { kept.share_column(&desc3, large_raw.len(), SqlType::VARCHAR) }.unwrap();
        assert!(
            h0.is_some(),
            "Root 0 must validate and detach its own arena"
        );
        assert!(
            h3.is_some(),
            "Root 3 must validate and detach its own independent arena"
        );
        drop(kept);
        drop(s);
        // Both detached arenas stay alive independently until dropped.
        drop(h0);
        drop(h3);
    }

    // B. Two distinct direct VARCHAR output roots (`SELECT quote_ident(s), quote_ident(s)`)
    //    MUST NOT share an output arena so each OutputBuffer keeps an independent arena!
    {
        let mut w = Writer::default();
        let s0 = w.column(0, SqlType::VARCHAR);
        let q0 = w.call("QUOTE_IDENT", SqlType::VARCHAR, &[s0]);
        w.root(q0);
        let s1 = w.column(0, SqlType::VARCHAR);
        let q1 = w.call("QUOTE_IDENT", SqlType::VARCHAR, &[s1]);
        w.root(q1);

        let program = parse(&w, &tas).unwrap();
        assert!(
            program.cse().is_empty(),
            "two distinct VARCHAR output arenas must not alias"
        );
    }

    // C. STRING + ARRAY CSE across multiple roots and multi-piece!
    {
        let mut w = Writer::default();
        let s0 = w.column(0, SqlType::STRING);
        let u0 = w.call("UPPER", SqlType::STRING, &[s0]);
        w.root(u0);
        let s1 = w.column(0, SqlType::STRING);
        let u1 = w.call("UPPER", SqlType::STRING, &[s1]);
        let l1 = w.call("LENGTH_STR", SqlType::INT, &[u1]);
        w.root(l1);

        let arr_ty = SqlType::double_array(1);
        let arr_add_imms = [
            arr_ty.code() as i64,
            SqlType::DOUBLE.code() as i64,
            0,
            1 << 20,
        ];
        let a0 = w.column(1, arr_ty);
        let k0 = w.constant(SqlType::DOUBLE, &1.5f64.to_le_bytes());
        let add0 = w.instr("ARRAY_ADD", 0, arr_ty, &[a0, k0], &arr_add_imms);
        w.root(add0);

        let a1 = w.column(1, arr_ty);
        let k1 = w.constant(SqlType::DOUBLE, &1.5f64.to_le_bytes());
        let add1 = w.instr("ARRAY_ADD", 0, arr_ty, &[a1, k1], &arr_add_imms);
        let sum1 = w.call("ARRAY_SUM", SqlType::DOUBLE, &[add1]);
        w.root(sum1);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 2);
        assert_eq!(program.cse().slot_of(u0), program.cse().slot_of(u1));
        assert_eq!(program.cse().slot_of(add0), program.cse().slot_of(add1));

        let strs = [
            Some(utf16("ab")),
            None,
            Some(utf16("")),
            Some(utf16("x\u{1f600}")),
        ];
        let arrs = vec![
            Some(vec![1.0, 2.0]),
            None,
            Some(vec![]),
            Some(vec![-1.5, 3.5, 0.5]),
        ];
        let str_col = Column::strings(&strs);
        let arr_col = Column::arrays(&arrs, arr_ty);
        let cols = [str_col.desc(), arr_col.desc()];
        for share in [0, 1] {
            let mut s = state(&w, &tas);
            s.open().unwrap();
            let mut values = Values::new(&tas.allocator());
            let opts = Options { share, ..Options::default() };
            // SAFETY: `cols` outlives evaluation.
            unsafe { s.evaluate_into(&mut values, &cols, strs.len(), opts) }.unwrap();
            assert_eq!(
                read(&values.outputs()[0], strs.len()),
                vec![
                    Some(utf16("AB")),
                    None,
                    Some(utf16("")),
                    Some(utf16("X\u{1f600}")),
                ]
            );
            assert_eq!(
                super::values::<i32>(&values.outputs()[1], strs.len()),
                vec![2, -1, 0, 3]
            );
            let out_arr = read_arrays(&values.outputs()[2], strs.len(), 1);
            assert_eq!(out_arr[0], Some((vec![2], vec![2.5, 3.5])));
            assert_eq!(out_arr[1], None);
            assert_eq!(out_arr[2], Some((vec![0], vec![])));
            assert_eq!(out_arr[3], Some((vec![3], vec![0.0, 5.0, 2.0])));
            let out_sum = super::values::<f64>(&values.outputs()[3], strs.len());
            assert_eq!(out_sum[0], 6.0);
            assert!(out_sum[1].is_nan());
            assert!(out_sum[2].is_nan());
            assert_eq!(out_sum[3], 7.0);
        }
    }

    // D. Prepared ops (`LIKE` and `IN_LONG` with `ConstantList`): identical merged,
    //    different pattern / different column / different list NOT merged!
    {
        let mut w = Writer::default();
        let c0a = w.column(0, SqlType::VARCHAR);
        let p0a = w.constant(SqlType::STRING, &utf16("%foo%"));
        let l0 = w.call("LIKE", SqlType::BOOLEAN, &[c0a, p0a]);
        w.root(l0);

        let c0b = w.column(0, SqlType::VARCHAR);
        let p0b = w.constant(SqlType::STRING, &utf16("%foo%"));
        let l1 = w.call("LIKE", SqlType::BOOLEAN, &[c0b, p0b]);
        w.root(l1);

        let c0c = w.column(0, SqlType::VARCHAR);
        let p0c = w.constant(SqlType::STRING, &utf16("%bar%"));
        let l2 = w.call("LIKE", SqlType::BOOLEAN, &[c0c, p0c]);
        w.root(l2);

        let c1a = w.column(1, SqlType::VARCHAR);
        let p1a = w.constant(SqlType::STRING, &utf16("%foo%"));
        let l3 = w.call("LIKE", SqlType::BOOLEAN, &[c1a, p1a]);
        w.root(l3);

        let k0 = w.column(2, SqlType::LONG);
        let list0 = w.constant_list(
            SqlType::LONG,
            &[10i64.to_le_bytes(), 20i64.to_le_bytes()].concat(),
            2,
        );
        let in0 = w.call("IN_LONG", SqlType::BOOLEAN, &[k0, list0]);
        w.root(in0);

        let k1 = w.column(2, SqlType::LONG);
        let list1 = w.constant_list(
            SqlType::LONG,
            &[10i64.to_le_bytes(), 20i64.to_le_bytes()].concat(),
            2,
        );
        let in1 = w.call("IN_LONG", SqlType::BOOLEAN, &[k1, list1]);
        w.root(in1);

        let k2 = w.column(2, SqlType::LONG);
        let list2 = w.constant_list(
            SqlType::LONG,
            &[10i64.to_le_bytes(), 30i64.to_le_bytes()].concat(),
            2,
        );
        let in2 = w.call("IN_LONG", SqlType::BOOLEAN, &[k2, list2]);
        w.root(in2);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 2);
        assert_eq!(program.cse().slot_of(l0), program.cse().slot_of(l1));
        assert_eq!(program.cse().slot_of(l2), None);
        assert_eq!(program.cse().slot_of(l3), None);
        assert_eq!(program.cse().slot_of(in0), program.cse().slot_of(in1));
        assert_eq!(program.cse().slot_of(in2), None);

        let v0 = Column::varchar(&[Some(b"xfooy".to_vec()), Some(b"bar".to_vec()), None]);
        let v1 = Column::varchar(&[Some(b"nope".to_vec()), Some(b"foo".to_vec()), None]);
        let nums = [10i64, 20, 30];
        let cols = [v0.desc(), v1.desc(), fixed(SqlType::LONG, &nums)];
        let mut s = state(&w, &tas);
        let out = evaluate::<u8>(&mut s, &cols, 3);
        assert_eq!(out[0], vec![1, 0, 0]);
        assert_eq!(out[1], vec![1, 0, 0]);
        assert_eq!(out[2], vec![0, 1, 0]);
        assert_eq!(out[3], vec![0, 1, 0]);
        assert_eq!(out[4], vec![1, 1, 0]);
        assert_eq!(out[5], vec![1, 1, 0]);
        assert_eq!(out[6], vec![1, 0, 1]);
    }

    // E. SYMBOL `Site` (`KeyTable`) and `layout::DICT` (`DictKeyTable`) CSE!
    {
        let mut w = Writer::default();
        let sym0 = w.column(0, SqlType::SYMBOL);
        let len0 = w.call("LENGTH_SYMBOL", SqlType::INT, &[sym0]);
        w.root(len0);
        let sym1 = w.column(0, SqlType::SYMBOL);
        let len1 = w.call("LENGTH_SYMBOL", SqlType::INT, &[sym1]);
        let two = w.int(2);
        let doubled = w.call("MUL_INT", SqlType::INT, &[len1, two]);
        w.root(doubled);

        let d0 = w.column(1, SqlType::VARCHAR);
        let dlen0 = w.call("LENGTH_VARCHAR", SqlType::INT, &[d0]);
        w.root(dlen0);
        let d1 = w.column(1, SqlType::VARCHAR);
        let dlen1 = w.call("LENGTH_VARCHAR", SqlType::INT, &[d1]);
        let ten = w.int(10);
        let dadd = w.call("ADD_INT", SqlType::INT, &[dlen1, ten]);
        w.root(dadd);

        let program = parse(&w, &tas).unwrap();
        // `LENGTH_SYMBOL` inserts an implicit conversion instruction, so resolve final
        // instruction indexes via `program.roots()` rather than raw wire indexes.
        let final_len0 = program.roots()[0];
        let final_len1 = program.args(program.instr(program.roots()[1] as usize).unwrap())[0];
        let final_dlen0 = program.roots()[2];
        let final_dlen1 = program.args(program.instr(program.roots()[3] as usize).unwrap())[0];
        assert_eq!(program.cse().slot_count(), 2);
        assert!(program.cse().slot_of(final_len0).is_some());
        assert_eq!(
            program.cse().slot_of(final_len0),
            program.cse().slot_of(final_len1)
        );
        assert!(program.cse().slot_of(final_dlen0).is_some());
        assert_eq!(
            program.cse().slot_of(final_dlen0),
            program.cse().slot_of(final_dlen1)
        );

        let sym_texts = vec!["hi".to_string(), "world".to_string(), String::new()];
        let dict = Dictionary::new(&sym_texts, 77);
        let sym_keys = [0i32, 1, INT_NULL, 2, 1];
        let v_entries = [Some("abc"), Some("z"), None];
        let v_aux = dict_varchar_aux(&v_entries);
        let v_codes = [0i32, 1, 2, 0, 1];
        let cols = [
            dict.column(&sym_keys),
            dict_varchar_desc(&v_codes, &v_aux, 901),
        ];
        let mut s = state(&w, &tas);
        s.open().unwrap();
        // Run twice so `KeyTable` & `DictKeyTable` populate on batch 0 and hit cached tables on batch 1!
        for _ in 0..2 {
            let out = evaluate::<i32>(&mut s, &cols, sym_keys.len());
            assert_eq!(out[0], vec![2, 5, -1, 0, 5]);
            assert_eq!(out[1], vec![4, 10, -2, 0, 10]);
            assert_eq!(out[2], vec![3, 1, -1, 3, 1]);
            assert_eq!(out[3], vec![13, 11, 9, 13, 11]);
        }
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// 4. Filter cross-conjunct + intra-conjunct CSE & adaptive reordering
// ---------------------------------------------------------------------------

#[test]
fn filter_cross_conjunct_and_intra_conjunct_cse() {
    let tas = TestAllocatorState::new();

    // A. `WHERE c > 0 AND (a + b) > 10 AND (a + b) < 20`: cross-conjunct CSE slot!
    {
        let mut w = Writer::default();
        let c = w.column(2, SqlType::LONG);
        let zero = w.long(0);
        let c_pos = w.call("LT_LONG", SqlType::BOOLEAN, &[zero, c]);

        let a0 = w.column(0, SqlType::LONG);
        let b0 = w.column(1, SqlType::LONG);
        let sum0 = w.call("ADD_LONG", SqlType::LONG, &[a0, b0]);
        let ten = w.long(10);
        let gt10 = w.call("LT_LONG", SqlType::BOOLEAN, &[ten, sum0]);

        let a1 = w.column(0, SqlType::LONG);
        let b1 = w.column(1, SqlType::LONG);
        let sum1 = w.call("ADD_LONG", SqlType::LONG, &[a1, b1]);
        let twenty = w.long(20);
        let lt20 = w.call("LT_LONG", SqlType::BOOLEAN, &[sum1, twenty]);

        let and1 = w.call("AND", SqlType::BOOLEAN, &[c_pos, gt10]);
        let root = w.call("AND", SqlType::BOOLEAN, &[and1, lt20]);
        w.root(root);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.conjuncts().len(), 3);
        assert_eq!(program.cse().slot_count(), 1);
        let slot = program.cse().slot_of(sum0).unwrap();
        assert_eq!(program.cse().slot_of(sum1), Some(slot));
        assert!(program.cse().is_cross_conjunct(slot));

        let rows = 130;
        let a: Vec<i64> = (0..rows as i64).map(|i| (i * 3) % 25).collect();
        let b: Vec<i64> = (0..rows as i64)
            .map(|i| if i % 11 == 0 { LONG_NULL } else { i % 7 })
            .collect();
        let c_vals: Vec<i64> = (0..rows as i64)
            .map(|i| if i % 3 == 0 { 0 } else { 1 })
            .collect();
        let cols = [
            fixed(SqlType::LONG, &a),
            fixed(SqlType::LONG, &b),
            fixed(SqlType::LONG, &c_vals),
        ];

        let bits = [0xAAAA_5555_FFFF_0F0Fu64, 0x0F0F_FFFF_5555_AAAAu64, 0xFFu64];
        let expected_for = |use_cand: bool, proven: u64| -> Vec<u32> {
            (0..rows)
                .filter(|&r| {
                    if use_cand && (bits[r / 64] >> (r % 64)) & 1 == 0 {
                        return false;
                    }
                    let ok_c = (proven & 1 != 0) || c_vals[r] > 0;
                    let sum = if b[r] == LONG_NULL {
                        LONG_NULL
                    } else {
                        a[r] + b[r]
                    };
                    let ok_gt = (proven & 2 != 0) || (sum != LONG_NULL && sum > 10);
                    let ok_lt = (proven & 4 != 0) || (sum != LONG_NULL && sum < 20);
                    ok_c && ok_gt && ok_lt
                })
                .map(|r| r as u32)
                .collect()
        };

        let mut s = state(&w, &tas);
        s.open().unwrap();
        // Run many batches so adaptive conjunct reordering actively swaps conjunct order!
        for iter in 0..20 {
            for share in [0, 1] {
                let use_cand = iter % 2 == 1;
                let proven = if iter % 5 == 0 { 1 } else { 0 };
                let candidates = use_cand.then(|| Candidates::new(&bits, 0, false));
                let mut target = vec![0u32; rows];
                let known = Known { proven, candidates, first: 0 };
                let mut done = Filtered::default();
                while done.tested < rows {
                    // SAFETY: `cols` outlives evaluation.
                    done = unsafe {
                        s.filter_next::<false>(&cols, rows, share, known, done, &mut target)
                    }
                    .unwrap();
                }
                assert_eq!(
                    target[..done.passed],
                    expected_for(use_cand, proven),
                    "iter {iter} share {share}"
                );
            }
        }
        // Verify `filter_from_tail` and `test_conjunct` too.
        let mut target = vec![0u32; rows];
        // SAFETY: `cols` outlives evaluation.
        let kept = unsafe { s.filter_from_tail(&cols, rows, 0, 0, None, &mut target) }.unwrap();
        assert_eq!(target[..kept], expected_for(false, 0));

        let mut outcomes = vec![Outcome::Drops; rows];
        // SAFETY: `cols` outlives evaluation.
        assert!(unsafe { s.test_conjunct(1, &cols, rows, 0, &mut outcomes) }.unwrap());
        for r in 0..rows {
            let expected = if b[r] != LONG_NULL && a[r] + b[r] > 10 {
                Outcome::Holds
            } else {
                Outcome::Drops
            };
            assert_eq!(outcomes[r], expected);
        }
    }

    // B. Pruning vs partial overlap across filter conjuncts + intra-conjunct CSE:
    //    `WHERE a*(1-b) > 10 AND a*(1-b) < 20` -> ONLY 1 slot (`1-b` pruned).
    //    `WHERE a*(1-b) > 10 AND a*(1-b) < 20 AND (1-b) > 0.5` -> 2 slots (both kept!).
    {
        let build = |with_third: bool| {
            let mut w = Writer::default();
            let make_prod = |w: &mut Writer| {
                let a = w.column(0, SqlType::DOUBLE);
                let one = w.constant(SqlType::DOUBLE, &1.0f64.to_le_bytes());
                let b = w.column(1, SqlType::DOUBLE);
                let sub = w.call("SUB_DOUBLE", SqlType::DOUBLE, &[one, b]);
                (sub, w.call("MUL_DOUBLE", SqlType::DOUBLE, &[a, sub]))
            };
            let (_, p0) = make_prod(&mut w);
            let ten = w.constant(SqlType::DOUBLE, &10.0f64.to_le_bytes());
            let c0 = w.call("LT_DOUBLE", SqlType::BOOLEAN, &[ten, p0]);
            let (_, p1) = make_prod(&mut w);
            let twenty = w.constant(SqlType::DOUBLE, &20.0f64.to_le_bytes());
            let c1 = w.call("LT_DOUBLE", SqlType::BOOLEAN, &[p1, twenty]);
            let mut root = w.call("AND", SqlType::BOOLEAN, &[c0, c1]);
            if with_third {
                let one = w.constant(SqlType::DOUBLE, &1.0f64.to_le_bytes());
                let b = w.column(1, SqlType::DOUBLE);
                let sub2 = w.call("SUB_DOUBLE", SqlType::DOUBLE, &[one, b]);
                let half = w.constant(SqlType::DOUBLE, &0.5f64.to_le_bytes());
                let c2 = w.call("LT_DOUBLE", SqlType::BOOLEAN, &[half, sub2]);
                root = w.call("AND", SqlType::BOOLEAN, &[root, c2]);
            }
            w.root(root);
            parse(&w, &tas).unwrap()
        };
        assert_eq!(build(false).cse().slot_count(), 1);
        assert_eq!(build(true).cse().slot_count(), 2);
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// 5. Safety negative tests: volatile, random, stateful, symbol interning
// ---------------------------------------------------------------------------

#[test]
fn safety_volatile_random_stateful_and_intern_never_merge() {
    let tas = TestAllocatorState::new();

    // A. `RND_NUMBER`, `RND_FLOATING`, `RND_RANGE`, `RND_TEXT` MUST NOT merge.
    {
        let mut w = Writer::default();
        let r0 = w.call("RND_NUMBER", SqlType::LONG, &[]);
        let r1 = w.call("RND_NUMBER", SqlType::LONG, &[]);
        w.root(r0);
        w.root(r1);
        let f0 = w.call("RND_FLOATING", SqlType::DOUBLE, &[]);
        let f1 = w.call("RND_FLOATING", SqlType::DOUBLE, &[]);
        w.root(f0);
        w.root(f1);
        let lo0 = w.long(1);
        let hi0 = w.long(1_000_000);
        let rg0 = w.call("RND_RANGE", SqlType::LONG, &[lo0, hi0]);
        let lo1 = w.long(1);
        let hi1 = w.long(1_000_000);
        let rg1 = w.call("RND_RANGE", SqlType::LONG, &[lo1, hi1]);
        w.root(rg0);
        w.root(rg1);
        let program = parse(&w, &tas).unwrap();
        assert!(program.cse().is_empty());

        let mut s = state(&w, &tas);
        s.set_random(Rnd::new(42, 99));
        s.open().unwrap();
        // SAFETY: no columns read.
        unsafe { s.evaluate(&[], 16) }.unwrap();
        let out_r0 = super::values::<i64>(&s.outputs()[0], 16);
        let out_r1 = super::values::<i64>(&s.outputs()[1], 16);
        let out_f0 = super::values::<f64>(&s.outputs()[2], 16);
        let out_f1 = super::values::<f64>(&s.outputs()[3], 16);
        let out_rg0 = super::values::<i64>(&s.outputs()[4], 16);
        let out_rg1 = super::values::<i64>(&s.outputs()[5], 16);
        assert_ne!(out_r0, out_r1);
        assert_ne!(out_f0, out_f1);
        assert_ne!(out_rg0, out_rg1);
    }

    // B. Stateful ops (`TIMESTAMP_SEQUENCE`, `LIST`, `PROBE`, `SYSTEM_CLOCK`) even with
    //    `flags = 0` MUST NOT merge!
    {
        let mut w = Writer::default();
        let st0 = w.long(100);
        let step0 = w.long(5);
        let seq0 = w.call(
            "TIMESTAMP_SEQUENCE",
            SqlType::TIMESTAMP_MICRO,
            &[st0, step0],
        );
        w.root(seq0);
        let st1 = w.long(100);
        let step1 = w.long(5);
        let seq1 = w.call(
            "TIMESTAMP_SEQUENCE",
            SqlType::TIMESTAMP_MICRO,
            &[st1, step1],
        );
        w.root(seq1);

        let c0 = w.column(0, SqlType::INT);
        let d0 = w.int(1);
        let p0 = w.call("PROBE", SqlType::INT, &[c0, d0]);
        w.root(p0);
        let c1 = w.column(0, SqlType::INT);
        let d1 = w.int(1);
        let p1 = w.call("PROBE", SqlType::INT, &[c1, d1]);
        w.root(p1);

        let la0 = w.constant(SqlType::STRING, &utf16("a"));
        let lb0 = w.constant(SqlType::STRING, &utf16("b"));
        let list0 = w.call("LIST", SqlType::SYMBOL, &[la0, lb0]);
        w.root(list0);
        let la1 = w.constant(SqlType::STRING, &utf16("a"));
        let lb1 = w.constant(SqlType::STRING, &utf16("b"));
        let list1 = w.call("LIST", SqlType::SYMBOL, &[la1, lb1]);
        w.root(list1);

        let null0 = w.long(LONG_NULL);
        let clk0 = w.instr(
            "SYSTEM_CLOCK",
            0,
            SqlType::TIMESTAMP_MICRO,
            &[null0],
            &[SqlType::LONG.code() as i64, 1000],
        );
        w.root(clk0);
        let null1 = w.long(LONG_NULL);
        let clk1 = w.instr(
            "SYSTEM_CLOCK",
            0,
            SqlType::TIMESTAMP_MICRO,
            &[null1],
            &[SqlType::LONG.code() as i64, 1000],
        );
        w.root(clk1);

        let program = parse(&w, &tas).unwrap();
        assert!(
            program.cse().is_empty(),
            "stateful ops must never enter CSE even without volatility flags"
        );
    }

    // C. `CAST(... AS SYMBOL)` (`Intern`): the `Intern` ops MUST NOT merge across roots
    //    (each root has its own dictionary!), while their pure inner `UPPER(col)` CAN merge!
    {
        let mut w = Writer::default();
        let s0 = w.column(0, SqlType::VARCHAR);
        let u0 = w.call("UPPER", SqlType::STRING, &[s0]);
        let sym0 = w.call("CAST", SqlType::SYMBOL, &[u0]);
        w.root(sym0);

        let s1 = w.column(0, SqlType::VARCHAR);
        let u1 = w.call("UPPER", SqlType::STRING, &[s1]);
        let sym1 = w.call("CAST", SqlType::SYMBOL, &[u1]);
        w.root(sym1);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 1);
        assert_eq!(program.cse().slot_of(u0), program.cse().slot_of(u1));
        assert_eq!(program.cse().slot_of(sym0), None);
        assert_eq!(program.cse().slot_of(sym1), None);

        let col = Column::varchar(&[Some(b"a".to_vec()), Some(b"b".to_vec()), None]);
        let mut s = state(&w, &tas);
        s.open().unwrap();
        // SAFETY: `col` outlives evaluation.
        unsafe { s.evaluate(&[col.desc()], 3) }.unwrap();
        assert_eq!(
            super::values::<i32>(&s.outputs()[0], 3),
            vec![0, 1, INT_NULL]
        );
        assert_eq!(
            super::values::<i32>(&s.outputs()[1], 3),
            vec![0, 1, INT_NULL]
        );
        // Two independent dictionaries (different addresses in OutputBuffer).
        assert_ne!(s.outputs()[0].symbols, s.outputs()[1].symbols);
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// 6. Control flow, short-circuit, and branch-scoped dominance
// ---------------------------------------------------------------------------

#[test]
fn safety_control_flow_short_circuit_and_dominator_scoping() {
    let tas = TestAllocatorState::new();

    // A. `CASE WHEN x != 0 THEN CAST(c AS LONG) ELSE 0 END` alongside a second root
    //    `CASE WHEN x = 0 THEN 1 ELSE CAST(c AS LONG) END`: MUST NOT hoist `CAST(c AS LONG)`
    //    out of either guard, and invalid `c = '!'` on `x == 0` MUST NOT fail!
    {
        let mut w = Writer::default();
        let x0 = w.column(0, SqlType::LONG);
        let z0 = w.long(0);
        let ne0 = w.call_flags("EQ_LONG", flags::NEGATED, SqlType::BOOLEAN, &[x0, z0]);
        let c0 = w.column(1, SqlType::CHAR);
        let cast0 = w.call("CAST", SqlType::LONG, &[c0]);
        let else0 = w.long(0);
        let case0 = w.call("CASE", SqlType::LONG, &[ne0, cast0, else0]);
        w.root(case0);

        let x1 = w.column(0, SqlType::LONG);
        let z1 = w.long(0);
        let eq1 = w.call("EQ_LONG", SqlType::BOOLEAN, &[x1, z1]);
        let one1 = w.long(1);
        let c1 = w.column(1, SqlType::CHAR);
        let cast1 = w.call("CAST", SqlType::LONG, &[c1]);
        let case1 = w.call("CASE", SqlType::LONG, &[eq1, one1, cast1]);
        w.root(case1);

        let program = parse(&w, &tas).unwrap();
        assert!(
            program.cse().is_empty(),
            "expressions inside distinct CASE branches must never merge"
        );

        let xs = [0i64, 1, 0, 2];
        let chars: [u16; 4] = [b'!' as u16, b'5' as u16, b'?' as u16, b'9' as u16];
        let cols = [fixed(SqlType::LONG, &xs), fixed(SqlType::CHAR, &chars)];
        let mut s = state(&w, &tas);
        let out = evaluate::<i64>(&mut s, &cols, 4);
        assert!(s.errors().is_empty(), "guarded bad chars must not fail");
        assert_eq!(out, vec![vec![0, 5, 0, 9], vec![1, 5, 1, 9]]);
    }

    // B. Same-branch CSE (`CASE WHEN c THEN CAST(ch AS LONG) + CAST(ch AS LONG) ELSE 0 END`):
    //    merges INSIDE the `THEN` branch, NEVER evaluates on `c == false` rows!
    {
        let mut w = Writer::default();
        let cond = w.column(0, SqlType::BOOLEAN);
        let ch0 = w.column(1, SqlType::CHAR);
        let cast0 = w.call("CAST", SqlType::LONG, &[ch0]);
        let ch1 = w.column(1, SqlType::CHAR);
        let cast1 = w.call("CAST", SqlType::LONG, &[ch1]);
        let sum = w.call("ADD_LONG", SqlType::LONG, &[cast0, cast1]);
        let zero = w.long(0);
        let case = w.call("CASE", SqlType::LONG, &[cond, sum, zero]);
        w.root(case);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 1);
        assert_eq!(program.cse().slot_of(cast0), program.cse().slot_of(cast1));

        let conds = [0u8, 1, 0, 1];
        let chars: [u16; 4] = [b'!' as u16, b'4' as u16, b'?' as u16, b'7' as u16];
        let cols = [
            fixed(SqlType::BOOLEAN, &conds),
            fixed(SqlType::CHAR, &chars),
        ];
        let mut s = state(&w, &tas);
        let out = evaluate::<i64>(&mut s, &cols, 4);
        assert!(s.errors().is_empty());
        assert_eq!(out, vec![vec![0, 8, 0, 14]]);
    }

    // C. Nested CASE dominance + non-leak into outer ELSE:
    //    `CASE WHEN c1 THEN (a+b) + (CASE WHEN c2 THEN (a+b)*2 ELSE 0 END) ELSE (a+b)*3 END`
    //    Outer THEN's `a+b` dominates inner THEN's `a+b`, but MUST NOT dominate outer ELSE's `a+b`!
    {
        let mut w = Writer::default();
        let c1 = w.column(0, SqlType::BOOLEAN);
        let a0 = w.column(2, SqlType::LONG);
        let b0 = w.column(3, SqlType::LONG);
        let ab_then = w.call("ADD_LONG", SqlType::LONG, &[a0, b0]);

        let c2 = w.column(1, SqlType::BOOLEAN);
        let a1 = w.column(2, SqlType::LONG);
        let b1 = w.column(3, SqlType::LONG);
        let ab_inner = w.call("ADD_LONG", SqlType::LONG, &[a1, b1]);
        let two = w.long(2);
        let inner_mul = w.call("MUL_LONG", SqlType::LONG, &[ab_inner, two]);
        let zero = w.long(0);
        let inner_case = w.call("CASE", SqlType::LONG, &[c2, inner_mul, zero]);
        let then_val = w.call("ADD_LONG", SqlType::LONG, &[ab_then, inner_case]);

        let a2 = w.column(2, SqlType::LONG);
        let b2 = w.column(3, SqlType::LONG);
        let ab_else = w.call("ADD_LONG", SqlType::LONG, &[a2, b2]);
        let three = w.long(3);
        let else_val = w.call("MUL_LONG", SqlType::LONG, &[ab_else, three]);
        let root = w.call("CASE", SqlType::LONG, &[c1, then_val, else_val]);
        w.root(root);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 1);
        assert_eq!(
            program.cse().slot_of(ab_then),
            program.cse().slot_of(ab_inner)
        );
        assert_eq!(program.cse().slot_of(ab_else), None);

        let c1s = [1u8, 1, 0, 0];
        let c2s = [1u8, 0, 1, 0];
        let a = [10i64, 20, 30, 40];
        let b = [1i64, 2, 3, 4];
        let cols = [
            fixed(SqlType::BOOLEAN, &c1s),
            fixed(SqlType::BOOLEAN, &c2s),
            fixed(SqlType::LONG, &a),
            fixed(SqlType::LONG, &b),
        ];
        let mut s = state(&w, &tas);
        let out = evaluate::<i64>(&mut s, &cols, 4);
        assert_eq!(out, vec![vec![33, 22, 99, 132]]);
    }

    // D. Unconditional root AFTER conditional root:
    //    `SELECT CASE WHEN c1 THEN a+b ELSE 0 END, a+b, (a+b)*2`
    //    Root 0's conditional `a+b` is NOT a producer; Root 1's unconditional `a+b` serves Root 2!
    //    And `SELECT a+b, CASE WHEN c1 THEN (a+b)*2 ELSE (a+b)*3 END`:
    //    Root 0's unconditional `a+b` serves BOTH THEN and ELSE!
    {
        let mut w = Writer::default();
        let c1 = w.column(0, SqlType::BOOLEAN);
        let a0 = w.column(1, SqlType::LONG);
        let b0 = w.column(2, SqlType::LONG);
        let ab_cond = w.call("ADD_LONG", SqlType::LONG, &[a0, b0]);
        let zero = w.long(0);
        let r0 = w.call("CASE", SqlType::LONG, &[c1, ab_cond, zero]);
        w.root(r0);

        let a1 = w.column(1, SqlType::LONG);
        let b1 = w.column(2, SqlType::LONG);
        let ab_uncond = w.call("ADD_LONG", SqlType::LONG, &[a1, b1]);
        w.root(ab_uncond);

        let c2 = w.column(0, SqlType::BOOLEAN);
        let a2 = w.column(1, SqlType::LONG);
        let b2 = w.column(2, SqlType::LONG);
        let ab_then = w.call("ADD_LONG", SqlType::LONG, &[a2, b2]);
        let two = w.long(2);
        let mul2 = w.call("MUL_LONG", SqlType::LONG, &[ab_then, two]);
        let a3 = w.column(1, SqlType::LONG);
        let b3 = w.column(2, SqlType::LONG);
        let ab_else = w.call("ADD_LONG", SqlType::LONG, &[a3, b3]);
        let three = w.long(3);
        let mul3 = w.call("MUL_LONG", SqlType::LONG, &[ab_else, three]);
        let r2 = w.call("CASE", SqlType::LONG, &[c2, mul2, mul3]);
        w.root(r2);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 1);
        assert_eq!(program.cse().eliminated_count(), 2);
        assert_eq!(program.cse().slot_of(ab_cond), None);
        let slot = program.cse().slot_of(ab_uncond).unwrap();
        assert_eq!(program.cse().producer(slot), ab_uncond);
        assert_eq!(program.cse().slot_of(ab_then), Some(slot));
        assert_eq!(program.cse().slot_of(ab_else), Some(slot));

        let c1s = [0u8, 1, 0, 1];
        let a = [1i64, 2, 3, LONG_NULL];
        let b = [10i64, 20, 30, 40];
        let cols = [
            fixed(SqlType::BOOLEAN, &c1s),
            fixed(SqlType::LONG, &a),
            fixed(SqlType::LONG, &b),
        ];
        let mut s = state(&w, &tas);
        let out = evaluate::<i64>(&mut s, &cols, 4);
        assert_eq!(
            out,
            vec![
                vec![0, 22, 0, LONG_NULL],
                vec![11, 22, 33, LONG_NULL],
                vec![33, 44, 99, LONG_NULL],
            ]
        );
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// 7. Error semantics: exact failing row, kind, message, and SQL position
// ---------------------------------------------------------------------------

#[test]
fn safety_error_semantics_preserve_exact_row_kind_and_sql_position() {
    let tas = TestAllocatorState::new();

    // A. Fallible `CAST(char AS LONG)` at DIFFERENT SQL positions (pos 10 vs pos 55)
    //    across two roots:
    //    - Clean batch -> CSE hits!
    //    - Failing batch -> CSE falls back -> BOTH roots report their EXACT own SQL position!
    {
        let mut w = Writer { position: 10, ..Default::default() };
        let c0 = w.column(0, SqlType::CHAR);
        let cast0 = w.call("CAST", SqlType::LONG, &[c0]);
        w.root(cast0);

        w.position = 55;
        let c1 = w.column(0, SqlType::CHAR);
        let cast1 = w.call("CAST", SqlType::LONG, &[c1]);
        w.position = 60;
        let ten = w.long(10);
        let r1 = w.call("ADD_LONG", SqlType::LONG, &[cast1, ten]);
        w.root(r1);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 1);
        assert_eq!(program.cse().slot_of(cast0), program.cse().slot_of(cast1));

        // Clean batch: prove CSE hits!
        let clean: [u16; 3] = [b'1' as u16, b'2' as u16, b'3' as u16];
        let (mem_clean, _out_bufs) = eval_raw(&program, &[fixed(SqlType::CHAR, &clean)], 3, &tas);
        assert_eq!(
            mem_clean.vector(cast1).unwrap().bytes().as_ptr(),
            mem_clean.vector(cast0).unwrap().bytes().as_ptr()
        );
        drop(mem_clean);

        // Failing batch: row 1 and row 3 fail -> exact per-root positions 10 and 55!
        let bad: [u16; 4] = [b'4' as u16, b'x' as u16, b'7' as u16, b'z' as u16];
        let mut s = state(&w, &tas);
        let out = evaluate::<i64>(&mut s, &[fixed(SqlType::CHAR, &bad)], 4);
        assert_eq!(
            out,
            vec![
                vec![4, LONG_NULL, 7, LONG_NULL],
                vec![14, LONG_NULL, 17, LONG_NULL],
            ]
        );
        let errs: Vec<_> = s
            .errors()
            .iter()
            .map(|e| (e.root, e.row, e.kind, e.position, e.a))
            .collect();
        assert_eq!(
            errs,
            vec![
                (0, 1, ErrorKind::InconvertibleChar as u16, 10, b'x' as i64),
                (0, 3, ErrorKind::InconvertibleChar as u16, 10, b'z' as i64),
                (1, 1, ErrorKind::InconvertibleChar as u16, 55, b'x' as i64),
                (1, 3, ErrorKind::InconvertibleChar as u16, 55, b'z' as i64),
            ]
        );

        // Clean batch again after failing batch: works cleanly with zero errors!
        let out_clean = evaluate::<i64>(&mut s, &[fixed(SqlType::CHAR, &clean)], 3);
        assert!(s.errors().is_empty());
        assert_eq!(out_clean, vec![vec![1, 2, 3], vec![11, 12, 13]]);
    }

    // B. Fallible `DECIMAL256` overflow & `DIV_DECIMAL` division-by-zero across two roots
    //    with distinct SQL positions!
    {
        let d40_0 = decimal_type(40, 0); // DECIMAL256
        let d76_0 = decimal_type(76, 0); // DECIMAL256 result of DIV_DECIMAL
        let mut w = Writer { position: 100, ..Default::default() };
        let a0 = w.column(0, d40_0);
        let b0 = w.column(1, d40_0);
        let div0 = w.call("DIV_DECIMAL", d76_0, &[a0, b0]);
        w.root(div0);

        w.position = 200;
        let a1 = w.column(0, d40_0);
        let b1 = w.column(1, d40_0);
        let div1 = w.call("DIV_DECIMAL", d76_0, &[a1, b1]);
        w.position = 210;
        let one = decimal_const(&mut w, d76_0, 1);
        let add1 = w.call("ADD_DECIMAL", d76_0, &[div1, one]);
        w.root(add1);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 1);
        assert_eq!(program.cse().slot_of(div0), program.cse().slot_of(div1));

        let a_vals: Vec<[u64; 4]> = [10i128, 20, 30]
            .iter()
            .map(|&v| Paper::of(v).words())
            .collect();
        let b_clean: Vec<[u64; 4]> = [2i128, 5, 3]
            .iter()
            .map(|&v| Paper::of(v).words())
            .collect();
        let b_zero: Vec<[u64; 4]> = [2i128, 0, 3]
            .iter()
            .map(|&v| Paper::of(v).words())
            .collect();

        let mut s = state(&w, &tas);
        // Clean batch:
        // SAFETY: columns outlive evaluation.
        unsafe { s.evaluate(&[fixed(d40_0, &a_vals), fixed(d40_0, &b_clean)], 3) }.unwrap();
        assert!(s.errors().is_empty());
        assert_eq!(
            read_decimal_i128(&s.outputs()[0], 3),
            vec![Some(5), Some(4), Some(10)]
        );
        assert_eq!(
            read_decimal_i128(&s.outputs()[1], 3),
            vec![Some(6), Some(5), Some(11)]
        );

        // Div-by-zero batch: row 1 fails on BOTH roots with exact positions 100 and 200!
        // SAFETY: columns outlive evaluation.
        unsafe { s.evaluate(&[fixed(d40_0, &a_vals), fixed(d40_0, &b_zero)], 3) }.unwrap();
        assert_eq!(
            read_decimal_i128(&s.outputs()[0], 3),
            vec![Some(5), None, Some(10)]
        );
        assert_eq!(
            read_decimal_i128(&s.outputs()[1], 3),
            vec![Some(6), None, Some(11)]
        );
        let errs: Vec<_> = s
            .errors()
            .iter()
            .map(|e| (e.root, e.row, e.kind, e.position))
            .collect();
        assert_eq!(
            errs,
            vec![
                (0, 1, ErrorKind::DecimalOperation as u16, 100),
                (1, 1, ErrorKind::DecimalOperation as u16, 200),
            ]
        );
    }

    // C. Input column with `ColumnDesc.error_count > 0` (`batch.has_input_errors()`):
    //    CSE disables cleanly on error batches so BOTH roots propagate input cell errors!
    {
        let mut w = Writer::default();
        let a0 = w.column(0, SqlType::LONG);
        let b0 = w.column(1, SqlType::LONG);
        let sum0 = w.call("ADD_LONG", SqlType::LONG, &[a0, b0]);
        w.root(sum0);

        let a1 = w.column(0, SqlType::LONG);
        let b1 = w.column(1, SqlType::LONG);
        let sum1 = w.call("ADD_LONG", SqlType::LONG, &[a1, b1]);
        let two = w.long(2);
        let r1 = w.call("MUL_LONG", SqlType::LONG, &[sum1, two]);
        w.root(r1);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 1);

        let a = [1i64, 2, 3, 4];
        let b = [10i64, 20, 30, 40];
        let in_errs = cell_errors(&[1, 3]);
        let col_a_ok = fixed(SqlType::LONG, &a);
        let col_a_err = ColumnDesc {
            errors: in_errs.as_ptr() as u64,
            error_count: in_errs.len() as u64,
            ..col_a_ok
        };
        let col_b = fixed(SqlType::LONG, &b);

        let mut s = state(&w, &tas);
        for &col_a in &[col_a_ok, col_a_err, col_a_ok] {
            let out = evaluate::<i64>(&mut s, &[col_a, col_b], 4);
            if col_a.error_count == 0 {
                assert!(s.errors().is_empty());
                assert_eq!(out, vec![vec![11, 22, 33, 44], vec![22, 44, 66, 88]]);
            } else {
                assert_eq!(
                    out,
                    vec![
                        vec![11, LONG_NULL, 33, LONG_NULL],
                        vec![22, LONG_NULL, 66, LONG_NULL],
                    ]
                );
                let errs: Vec<_> = s.errors().iter().map(|e| (e.root, e.row)).collect();
                assert_eq!(errs, vec![(0, 1), (0, 3), (1, 1), (1, 3)]);
            }
        }
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// 8. Float -0.0 vs +0.0, NaN bit patterns, constants, and bind variables
// ---------------------------------------------------------------------------

#[test]
fn safety_float_signed_zero_nan_constants_and_bind_variables() {
    let tas = TestAllocatorState::new();

    // A. `-0.0` vs `+0.0` and distinct `NaN` bit patterns MUST NOT conflate!
    {
        let mut w = Writer::default();
        let x0 = w.column(0, SqlType::DOUBLE);
        let pos_zero = w.constant(SqlType::DOUBLE, &0.0f64.to_le_bytes());
        let r0 = w.call("DIV_DOUBLE", SqlType::DOUBLE, &[x0, pos_zero]);
        w.root(r0);

        let x1 = w.column(0, SqlType::DOUBLE);
        let neg_zero = w.constant(SqlType::DOUBLE, &(-0.0f64).to_le_bytes());
        let r1 = w.call("DIV_DOUBLE", SqlType::DOUBLE, &[x1, neg_zero]);
        w.root(r1);

        let x2 = w.column(0, SqlType::DOUBLE);
        let nan1 = w.constant(SqlType::DOUBLE, &0x7ff8_0000_0000_0001u64.to_le_bytes());
        let r2 = w.call("ADD_DOUBLE", SqlType::DOUBLE, &[x2, nan1]);
        w.root(r2);

        let x3 = w.column(0, SqlType::DOUBLE);
        let nan2 = w.constant(SqlType::DOUBLE, &0x7ff8_0000_0000_0002u64.to_le_bytes());
        let r3 = w.call("ADD_DOUBLE", SqlType::DOUBLE, &[x3, nan2]);
        w.root(r3);

        // Also test `FLOAT` -0.0 vs +0.0!
        let f0 = w.column(1, SqlType::FLOAT);
        let f_pos = w.constant(SqlType::FLOAT, &0.0f32.to_le_bytes());
        let r4 = w.call("ADD_FLOAT", SqlType::FLOAT, &[f0, f_pos]);
        w.root(r4);

        let f1 = w.column(1, SqlType::FLOAT);
        let f_neg = w.constant(SqlType::FLOAT, &(-0.0f32).to_le_bytes());
        let r5 = w.call("ADD_FLOAT", SqlType::FLOAT, &[f1, f_neg]);
        w.root(r5);

        let program = parse(&w, &tas).unwrap();
        assert!(
            program.cse().is_empty(),
            "-0.0 vs +0.0 and distinct NaN payloads must never merge"
        );

        let xs = [-0.0f64, 1.0];
        let fs = [-0.0f32, 1.0];
        let cols = [fixed(SqlType::DOUBLE, &xs), fixed(SqlType::FLOAT, &fs)];
        let mut s = state(&w, &tas);
        // SAFETY: `cols` outlives evaluation.
        unsafe { s.evaluate(&cols, 2) }.unwrap();
        let o4 = super::values::<f32>(&s.outputs()[4], 2);
        let o5 = super::values::<f32>(&s.outputs()[5], 2);
        // -0.0f32 + +0.0f32 == +0.0f32; -0.0f32 + -0.0f32 == -0.0f32!
        assert_eq!(o4[0].to_bits(), 0.0f32.to_bits());
        assert_eq!(o5[0].to_bits(), (-0.0f32).to_bits());
    }

    // B. Variable-width constant comparison: identical strings at different pool offsets merge,
    //    empty vs NULL and different strings DO NOT merge!
    {
        let mut w = Writer::default();
        let c0 = w.column(0, SqlType::VARCHAR);
        let s_a0 = w.constant(SqlType::VARCHAR, b"hello");
        let eq0 = w.call("EQ_VARCHAR", SqlType::BOOLEAN, &[c0, s_a0]);
        w.root(eq0);

        let c1 = w.column(0, SqlType::VARCHAR);
        let s_a1 = w.constant(SqlType::VARCHAR, b"hello");
        let eq1 = w.call("EQ_VARCHAR", SqlType::BOOLEAN, &[c1, s_a1]);
        w.root(eq1);

        let c2 = w.column(0, SqlType::VARCHAR);
        let s_empty = w.constant(SqlType::VARCHAR, b"");
        let eq2 = w.call("EQ_VARCHAR", SqlType::BOOLEAN, &[c2, s_empty]);
        w.root(eq2);

        let c3 = w.column(0, SqlType::VARCHAR);
        let s_null = w.null(SqlType::VARCHAR);
        let eq3 = w.call("EQ_VARCHAR", SqlType::BOOLEAN, &[c3, s_null]);
        w.root(eq3);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 1);
        assert_eq!(program.cse().slot_of(eq0), program.cse().slot_of(eq1));
        assert_eq!(program.cse().slot_of(eq2), None);
        assert_eq!(program.cse().slot_of(eq3), None);
    }

    // C. Bind variables: different slots ($0 vs $1) MUST NOT merge; same slot ($0 and $0)
    //    DOES merge and updates properly when rebound across executions!
    {
        let mut w = Writer::default();
        let c0 = w.column(0, SqlType::LONG);
        let b0a = w.bind(0, SqlType::LONG);
        let add0a = w.call("ADD_LONG", SqlType::LONG, &[c0, b0a]);
        w.root(add0a);

        let c1 = w.column(0, SqlType::LONG);
        let b0b = w.bind(0, SqlType::LONG);
        let add0b = w.call("ADD_LONG", SqlType::LONG, &[c1, b0b]);
        let two = w.long(2);
        let mul0b = w.call("MUL_LONG", SqlType::LONG, &[add0b, two]);
        w.root(mul0b);

        let c2 = w.column(0, SqlType::LONG);
        let b1 = w.bind(1, SqlType::LONG);
        let add1 = w.call("ADD_LONG", SqlType::LONG, &[c2, b1]);
        w.root(add1);

        let program = parse(&w, &tas).unwrap();
        assert_eq!(program.cse().slot_count(), 1);
        assert_eq!(program.cse().slot_of(add0a), program.cse().slot_of(add0b));
        assert_eq!(program.cse().slot_of(add1), None);

        let mut s = slotted(&w, &tas);
        let col = [1i64, 2, LONG_NULL, -5];
        for (v0, v1) in [(10i64, 100i64), (-3, 7), (LONG_NULL, 5)] {
            s.bind_value(0, Some(&v0.to_le_bytes()));
            s.bind_value(1, Some(&v1.to_le_bytes()));
            s.open().unwrap();
            let out = evaluate::<i64>(&mut s, &[fixed(SqlType::LONG, &col)], col.len());
            for i in 0..col.len() {
                let e0 = if col[i] == LONG_NULL || v0 == LONG_NULL {
                    LONG_NULL
                } else {
                    col[i] + v0
                };
                let e1 = if e0 == LONG_NULL { LONG_NULL } else { e0 * 2 };
                let e2 = if col[i] == LONG_NULL {
                    LONG_NULL
                } else {
                    col[i] + v1
                };
                assert_eq!(out[0][i], e0);
                assert_eq!(out[1][i], e1);
                assert_eq!(out[2][i], e2);
            }
        }
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// 9. OOM / MemoryTracker, large (>64 instrs) CSE, renew, and cut/rewind
// ---------------------------------------------------------------------------

#[test]
fn oom_memory_tracker_large_cse_renew_and_cut_rewind() {
    // A. Large program (> 64 instructions -> exercises heap-allocated value numbering table)
    //    under sweeping `MemoryTracker` OOM limits during parse, State::new, and evaluate!
    let mut w = Writer::default();
    let mut expr = w.column(0, SqlType::LONG);
    for step in 1..=35i64 {
        let k = w.long(step);
        expr = w.call("ADD_LONG", SqlType::LONG, &[expr, k]);
    }
    w.root(expr);
    let mut expr2 = w.column(0, SqlType::LONG);
    for step in 1..=35i64 {
        let k = w.long(step);
        expr2 = w.call("ADD_LONG", SqlType::LONG, &[expr2, k]);
    }
    let two = w.long(2);
    let root2 = w.call("MUL_LONG", SqlType::LONG, &[expr2, two]);
    w.root(root2);
    let bytes = w.bytes();

    // First verify normal parse & CSE plan (> 64 instructions, single CSE slot for `expr`).
    {
        let tas = TestAllocatorState::new();
        let prog = Program::parse(&bytes, tas.allocator()).unwrap();
        assert!(prog.instrs().len() > 64);
        assert_eq!(prog.cse().slot_count(), 1);
        assert_eq!(prog.cse().slot_of(expr), program_slot(&prog, expr2));
        drop(prog);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // Sweep tight OOM limits across parse, State::new, and evaluation -> zero leaks!
    let cols_data: Vec<i64> = (0..128).collect();
    let cols = [fixed(SqlType::LONG, &cols_data)];
    let mut saw_oom = false;
    let mut saw_ok = false;
    for limit in (0..40_000).step_by(384) {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let res = (|| -> crate::kernel::error::KernelResult<()> {
            let prog = Program::parse(&bytes, tas.allocator())?;
            let prog = Arc::try_new_in(prog, tas.allocator())?;
            let mut s = State::new(prog, Tier::detect(), tas.allocator())?;
            s.open()?;
            // SAFETY: `cols` outlives evaluation.
            unsafe { s.evaluate(&cols, cols_data.len()) }?;
            let out0 = super::values::<i64>(&s.outputs()[0], cols_data.len());
            let out1 = super::values::<i64>(&s.outputs()[1], cols_data.len());
            let bias: i64 = (1..=35).sum();
            for (i, &v) in cols_data.iter().enumerate() {
                assert_eq!(out0[i], v + bias);
                assert_eq!(out1[i], (v + bias) * 2);
            }
            s.renew(&mut Excess::new(usize::MAX));
            Ok(())
        })();
        match res {
            Ok(()) => saw_ok = true,
            Err(err) if matches!(err.kind(), KernelErrorKind::OutOfMemory(_)) => saw_oom = true,
            Err(other) => panic!("unexpected non-OOM error at limit {limit}: {other}"),
        }
        assert_eq!(tas.rss_mem_used(), 0, "memory leak at limit {limit}");
    }
    assert!(saw_oom && saw_ok);

    // B. Effort `cut()` + rewind with CSE (repeated `slow_truth` across 2 roots):
    {
        let tas = TestAllocatorState::new();
        let mut w = Writer::default();
        let c0 = w.column(0, SqlType::LONG);
        let st0 = slow_truth(&mut w, c0);
        w.root(st0);
        let c1 = w.column(0, SqlType::LONG);
        let st1 = slow_truth(&mut w, c1);
        let not1 = w.call("NOT", SqlType::BOOLEAN, &[st1]);
        w.root(not1);

        let prog = parse(&w, &tas).unwrap();
        assert_eq!(prog.cse().slot_count(), 1);
        assert_eq!(prog.cse().slot_of(st0), prog.cse().slot_of(st1));

        let rows = 40;
        let data: Vec<i64> = (0..rows as i64).collect();
        let cols = [fixed(SqlType::LONG, &data)];
        let mut s = state(&w, &tas);
        s.open().unwrap();
        let mut values = Values::new(&tas.allocator());
        let mut opts = Options::default();
        while opts.first < rows {
            // SAFETY: `cols` outlives evaluation.
            let next = unsafe { s.evaluate_into(&mut values, &cols, rows, opts) }.unwrap();
            assert!(next > opts.first);
            opts.first = next;
        }
        assert_eq!(
            super::values::<u8>(&values.outputs()[0], rows),
            vec![1; rows]
        );
        assert_eq!(
            super::values::<u8>(&values.outputs()[1], rows),
            vec![0; rows]
        );
        // Also test shrinking/growing batches + 0-row batch + renew.
        s.renew(&mut Excess::new(usize::MAX));
        s.open().unwrap();
        for batch_rows in [0, 1, 7, 3, 15] {
            let mut opts = Options::default();
            while opts.first < batch_rows {
                // SAFETY: `cols` has 40 rows >= `batch_rows`.
                opts.first =
                    unsafe { s.evaluate_into(&mut values, &cols, batch_rows, opts) }.unwrap();
            }
            if batch_rows > 0 {
                assert_eq!(
                    super::values::<u8>(&values.outputs()[0], batch_rows),
                    vec![1; batch_rows]
                );
                assert_eq!(
                    super::values::<u8>(&values.outputs()[1], batch_rows),
                    vec![0; batch_rows]
                );
            }
        }
        drop(values);
        drop(s);
        drop(prog);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

fn program_slot(prog: &Program, instr: u16) -> Option<u16> {
    prog.cse().slot_of(instr)
}

// ---------------------------------------------------------------------------
// 10. Randomized differential test: CSE-heavy multi-root DAGs vs 1-row oracle
// ---------------------------------------------------------------------------

#[derive(Clone)]
enum Expr {
    Col(u32),
    Const(i64),
    Add(Box<Expr>, Box<Expr>),
    Sub(Box<Expr>, Box<Expr>),
    Mul(Box<Expr>, Box<Expr>),
    Rem(Box<Expr>, Box<Expr>),
    Coalesce(Box<Expr>, Box<Expr>),
    Case(u32, Box<Expr>, Box<Expr>),
    CastChar(u32, i32),
    Let(Box<Expr>, Box<Expr>),
    Ref,
}

fn emit_expr(w: &mut Writer, expr: &Expr, let_val: Option<u16>) -> u16 {
    match expr {
        Expr::Col(c) => w.column(*c, SqlType::LONG),
        Expr::Const(v) => w.long(*v),
        Expr::Add(a, b) => {
            let a = emit_expr(w, a, let_val);
            let b = emit_expr(w, b, let_val);
            w.call("ADD_LONG", SqlType::LONG, &[a, b])
        }
        Expr::Sub(a, b) => {
            let a = emit_expr(w, a, let_val);
            let b = emit_expr(w, b, let_val);
            w.call("SUB_LONG", SqlType::LONG, &[a, b])
        }
        Expr::Mul(a, b) => {
            let a = emit_expr(w, a, let_val);
            let b = emit_expr(w, b, let_val);
            w.call("MUL_LONG", SqlType::LONG, &[a, b])
        }
        Expr::Rem(a, b) => {
            let a = emit_expr(w, a, let_val);
            let b = emit_expr(w, b, let_val);
            w.call("REM_LONG", SqlType::LONG, &[a, b])
        }
        Expr::Coalesce(a, b) => {
            let a = emit_expr(w, a, let_val);
            let b = emit_expr(w, b, let_val);
            w.call("COALESCE", SqlType::LONG, &[a, b])
        }
        Expr::Case(flag_col, t, f) => {
            let cond = w.column(*flag_col, SqlType::BOOLEAN);
            let t = emit_expr(w, t, let_val);
            let f = emit_expr(w, f, let_val);
            w.call("CASE", SqlType::LONG, &[cond, t, f])
        }
        Expr::CastChar(char_col, pos) => {
            w.position = *pos;
            let c = w.column(*char_col, SqlType::CHAR);
            w.call("CAST", SqlType::LONG, &[c])
        }
        Expr::Let(val, body) => {
            let v = emit_expr(w, val, let_val);
            let b = emit_expr(w, body, Some(v));
            w.instr("LET", 0, SqlType::LONG, &[v, b], &[])
        }
        Expr::Ref => w.instr("REF", 0, SqlType::LONG, &[let_val.unwrap()], &[]),
    }
}

fn gen_expr(rng: &mut StdRng, pool: &[Expr], depth: usize, has_let: bool) -> Expr {
    // High probability of reusing an expression from `pool` to stress CSE heavily!
    if !pool.is_empty() && !has_let && rng.random_range(0..100) < 40 {
        return pool[rng.random_range(0..pool.len())].clone();
    }
    if depth == 0 {
        if has_let && rng.random_range(0..3) == 0 {
            return Expr::Ref;
        }
        return match rng.random_range(0..5) {
            0..=2 => Expr::Col(rng.random_range(0..3)),
            3 => Expr::Const(rng.random_range(-5..=5)),
            _ => Expr::CastChar(5, rng.random_range(1..1000)),
        };
    }
    match rng.random_range(0..9) {
        0 => Expr::Add(
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
        ),
        1 => Expr::Sub(
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
        ),
        2 => Expr::Mul(
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
        ),
        3 => Expr::Rem(
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
        ),
        4 => Expr::Coalesce(
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
        ),
        5..=6 => Expr::Case(
            rng.random_range(3..5),
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
        ),
        7 if !has_let => Expr::Let(
            Box::new(gen_expr(rng, pool, depth - 1, false)),
            Box::new(gen_expr(rng, pool, depth - 1, true)),
        ),
        _ => Expr::Add(
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
            Box::new(gen_expr(rng, pool, depth - 1, has_let)),
        ),
    }
}

#[test]
fn randomized_cse_dags_match_single_root_row_by_row_oracle() {
    let seed = 0x0C5E_2026_0001u64;
    let mut rng = StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();

    const ROWS: usize = 33;
    let c0: Vec<i64> = (0..ROWS)
        .map(|i| {
            if i % 7 == 0 {
                LONG_NULL
            } else {
                (i as i64) - 10
            }
        })
        .collect();
    let c1: Vec<i64> = (0..ROWS)
        .map(|i| {
            if i % 5 == 0 {
                0
            } else if i % 9 == 0 {
                LONG_NULL
            } else {
                (i as i64) % 6 - 2
            }
        })
        .collect();
    let c2: Vec<i64> = (0..ROWS)
        .map(|i| {
            if i % 11 == 0 {
                LONG_NULL
            } else {
                (i as i64) * 3 - 20
            }
        })
        .collect();
    let b0: Vec<u8> = (0..ROWS).map(|i| ((i * 5 + 1) % 2) as u8).collect();
    let b1: Vec<u8> = (0..ROWS).map(|i| ((i / 3) % 2) as u8).collect();
    let chars_clean: Vec<u16> = (0..ROWS).map(|i| b'0' as u16 + (i % 10) as u16).collect();
    let chars_dirty: Vec<u16> = (0..ROWS)
        .map(|i| {
            if i % 8 == 3 {
                b'!' as u16
            } else {
                b'0' as u16 + (i % 10) as u16
            }
        })
        .collect();

    let mut total_cse_slots = 0usize;
    for case in 0..100 {
        let mut pool = Vec::new();
        for _ in 0..4 {
            let e = gen_expr(&mut rng, &pool, 2, false);
            pool.push(e);
        }
        let root_count = rng.random_range(2..=5);
        let roots: Vec<Expr> = (0..root_count)
            .map(|_| gen_expr(&mut rng, &pool, 3, false))
            .collect();

        let mut w = Writer::default();
        for expr in &roots {
            let r = emit_expr(&mut w, expr, None);
            w.root(r);
        }
        let prog = parse(&w, &tas).unwrap();
        total_cse_slots += prog.cse().slot_count();

        for (is_dirty, chars) in [(false, &chars_clean), (true, &chars_dirty)] {
            let cols = [
                fixed(SqlType::LONG, &c0),
                fixed(SqlType::LONG, &c1),
                fixed(SqlType::LONG, &c2),
                fixed(SqlType::BOOLEAN, &b0),
                fixed(SqlType::BOOLEAN, &b1),
                fixed(SqlType::CHAR, chars),
            ];

            // Oracle: evaluate each root independently, one row at a time!
            let mut expected_vals = vec![vec![0i64; ROWS]; root_count];
            let mut expected_errs = Vec::new();
            for (ridx, expr) in roots.iter().enumerate() {
                let mut rw = Writer::default();
                let rr = emit_expr(&mut rw, expr, None);
                rw.root(rr);
                let mut rs = state(&rw, &tas);
                rs.open().unwrap();
                for (row, expected_cell) in expected_vals[ridx].iter_mut().enumerate() {
                    let row_cols = cols.map(|c| column_from(&c, row).unwrap());
                    // SAFETY: `row_cols` outlives evaluation.
                    unsafe { rs.evaluate(&row_cols, 1) }.unwrap();
                    *expected_cell = super::values::<i64>(&rs.outputs()[0], 1)[0];
                    for e in rs.errors() {
                        expected_errs.push((ridx as u16, row as u32, e.kind, e.position));
                    }
                }
            }

            // Actual: multi-root batch evaluation across full batch and multi-piece (`share = 1`).
            for share in [0, 1] {
                let mut s = state(&w, &tas);
                s.open().unwrap();
                let mut values = Values::new(&tas.allocator());
                let opts = Options { share, ..Options::default() };
                // SAFETY: `cols` outlives evaluation.
                let done = unsafe { s.evaluate_into(&mut values, &cols, ROWS, opts) }.unwrap();
                assert_eq!(done, ROWS);
                for (ridx, expected_root) in expected_vals.iter().enumerate() {
                    let actual = super::values::<i64>(&values.outputs()[ridx], ROWS);
                    assert_eq!(
                        actual, *expected_root,
                        "seed={seed:#x} case={case} root={ridx} dirty={is_dirty} share={share}"
                    );
                }
                let actual_errs: Vec<_> = values
                    .errors()
                    .iter()
                    .map(|e| (e.root, e.row, e.kind, e.position))
                    .collect();
                assert_eq!(
                    actual_errs, expected_errs,
                    "error mismatch seed={seed:#x} case={case} dirty={is_dirty} share={share}"
                );
            }
        }
        drop(prog);
    }
    assert!(
        total_cse_slots > 50,
        "differential test must exercise many CSE slots (got {total_cse_slots})"
    );
    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// 11. State reuse after OOM inside Selections::push_meta
// ---------------------------------------------------------------------------

#[test]
fn state_reuse_after_oom_in_selections_push_meta() {
    // Build a deeply nested CASE (10 levels, each guarded by a fallible `CAST(CHAR -> LONG)`
    // so `CASE` never blends and always pushes selection buffers + metadata via `push_meta`),
    // combined with a CSE'd expression `(a + b)` reused across levels.
    const LEVELS: usize = 10;
    let mut w = Writer::default();
    let a0 = w.column(0, SqlType::LONG);
    let b0 = w.column(1, SqlType::LONG);
    let sum0 = w.call("ADD_LONG", SqlType::LONG, &[a0, b0]);
    w.root(sum0);

    let a1 = w.column(0, SqlType::LONG);
    let b1 = w.column(1, SqlType::LONG);
    let sum1 = w.call("ADD_LONG", SqlType::LONG, &[a1, b1]);
    let ch = w.column(2, SqlType::CHAR);
    let parsed = w.call("CAST", SqlType::LONG, &[ch]);
    let mut expr = w.call("ADD_LONG", SqlType::LONG, &[sum1, parsed]);
    for lvl in (0..LEVELS).rev() {
        let cond = w.column((3 + lvl) as u32, SqlType::BOOLEAN);
        let fallback = w.long(lvl as i64);
        expr = w.call("CASE", SqlType::LONG, &[cond, expr, fallback]);
    }
    w.root(expr);

    let bytes = w.bytes();

    const ROWS: usize = 16;
    let a: Vec<i64> = (0..ROWS as i64).map(|i| i * 10).collect();
    let b: Vec<i64> = (0..ROWS as i64).map(|i| i + 3).collect();
    let chars: Vec<u16> = (0..ROWS).map(|i| b'0' as u16 + (i % 10) as u16).collect();
    // Row 0..8 take every THEN arm (reaching full selection depth 20); row 8..16 stop at various levels.
    let flags_data: Vec<Vec<u8>> = (0..LEVELS)
        .map(|lvl| {
            (0..ROWS)
                .map(|r| u8::from(r < 8 || (r % (lvl + 2)) != 0))
                .collect()
        })
        .collect();
    let mut cols = Vec::with_capacity(3 + LEVELS);
    cols.push(fixed(SqlType::LONG, &a));
    cols.push(fixed(SqlType::LONG, &b));
    cols.push(fixed(SqlType::CHAR, &chars));
    for f in &flags_data {
        cols.push(fixed(SqlType::BOOLEAN, f));
    }

    let expected_sum: Vec<i64> = (0..ROWS).map(|r| a[r] + b[r]).collect();
    let expected_nested: Vec<i64> = (0..ROWS)
        .map(|r| {
            for (lvl, f) in flags_data.iter().enumerate() {
                if f[r] == 0 {
                    return lvl as i64;
                }
            }
            a[r] + b[r] + (r % 10) as i64
        })
        .collect();

    // Two-phase fine-grained OOM sweep around `Selections::push_meta`:
    // Phase A: warmed-up State (registers/outputs already allocated on a 1-row shallow batch
    //   where `f0 == 0`) so subsequent allocations are strictly `Selections::buffers` and
    //   `Selections::metas` growth (capacity 4 -> 8 -> 16 -> 32).
    // Phase B: cold State after `s.open()`, sweeping across the initial `Selections` growth
    //   (capacity 0 -> 4) as well as deeper reallocations.
    let shallow_a = [1i64];
    let shallow_b = [2i64];
    let shallow_ch = [b'0' as u16];
    let shallow_false = [0u8];
    let mut shallow_cols = Vec::with_capacity(3 + LEVELS);
    shallow_cols.push(fixed(SqlType::LONG, &shallow_a));
    shallow_cols.push(fixed(SqlType::LONG, &shallow_b));
    shallow_cols.push(fixed(SqlType::CHAR, &shallow_ch));
    for _ in 0..LEVELS {
        shallow_cols.push(fixed(SqlType::BOOLEAN, &shallow_false));
    }

    for warmed in [true, false] {
        // Measure exact steady-state memory delta needed for the deep batch.
        let need_delta = {
            let tas = TestAllocatorState::new().with_memory_tracker();
            let prog = Arc::try_new_in(
                Program::parse(&bytes, tas.allocator()).unwrap(),
                tas.allocator(),
            )
            .unwrap();
            assert_eq!(prog.cse().slot_count(), 1);
            let mut s = State::new(prog, Tier::detect(), tas.allocator()).unwrap();
            s.open().unwrap();
            if warmed {
                // SAFETY: `shallow_cols` outlives evaluation.
                unsafe { s.evaluate(&shallow_cols, 1) }.unwrap();
            }
            let base = tas.rss_mem_used();
            // SAFETY: `cols` outlives evaluation.
            unsafe { s.evaluate(&cols, ROWS) }.unwrap();
            let after = tas.rss_mem_used();
            drop(s);
            assert_eq!(tas.rss_mem_used(), 0);
            after.saturating_sub(base)
        };
        assert!(
            need_delta > 0,
            "deep CASE evaluation must allocate selection state"
        );

        let step = if warmed { 8 } else { 32 };
        let start = if warmed {
            0
        } else {
            need_delta.saturating_sub(4_096)
        };
        let end = need_delta + 512;
        let mut saw_oom = false;
        let mut saw_ok = false;

        for delta in (start..=end).step_by(step) {
            let tas = TestAllocatorState::new().with_memory_tracker();
            let prog = Arc::try_new_in(
                Program::parse(&bytes, tas.allocator()).unwrap(),
                tas.allocator(),
            )
            .unwrap();
            let mut s = State::new(prog, Tier::detect(), tas.allocator()).unwrap();
            s.open().unwrap();
            if warmed {
                // SAFETY: `shallow_cols` outlives evaluation.
                unsafe { s.evaluate(&shallow_cols, 1) }.unwrap();
            }
            let base = tas.rss_mem_used();
            tas.set_tracker_limit(base + delta);

            // SAFETY: `cols` outlives evaluation.
            let res = unsafe { s.evaluate(&cols, ROWS) };
            match res {
                Ok(()) => {
                    saw_ok = true;
                    assert_eq!(super::values::<i64>(&s.outputs()[0], ROWS), expected_sum);
                    assert_eq!(super::values::<i64>(&s.outputs()[1], ROWS), expected_nested);
                }
                Err(err) if matches!(err.kind(), KernelErrorKind::OutOfMemory(_)) => {
                    saw_oom = true;
                    // Lift limit and immediately reuse the SAME `State` BOTH directly
                    // (without `renew()`) AND after `renew()` + `open()`.
                    tas.set_tracker_limit(usize::MAX);
                    // SAFETY: `cols` outlives evaluation.
                    unsafe { s.evaluate(&cols, ROWS) }.unwrap();
                    assert_eq!(
                        super::values::<i64>(&s.outputs()[0], ROWS),
                        expected_sum,
                        "direct reuse after OOM warmed={warmed} delta={delta}"
                    );
                    assert_eq!(
                        super::values::<i64>(&s.outputs()[1], ROWS),
                        expected_nested,
                        "direct reuse after OOM warmed={warmed} delta={delta}"
                    );

                    s.renew(&mut Excess::new(usize::MAX));
                    s.open().unwrap();
                    // SAFETY: `cols` outlives evaluation.
                    unsafe { s.evaluate(&cols, ROWS) }.unwrap();
                    assert_eq!(
                        super::values::<i64>(&s.outputs()[0], ROWS),
                        expected_sum,
                        "post-renew reuse after OOM warmed={warmed} delta={delta}"
                    );
                    assert_eq!(
                        super::values::<i64>(&s.outputs()[1], ROWS),
                        expected_nested,
                        "post-renew reuse after OOM warmed={warmed} delta={delta}"
                    );
                }
                Err(other) => {
                    panic!("unexpected non-OOM error warmed={warmed} delta={delta}: {other}")
                }
            }
            drop(s);
            assert_eq!(
                tas.rss_mem_used(),
                0,
                "memory leak warmed={warmed} delta={delta}"
            );
        }
        assert!(
            saw_oom && saw_ok,
            "warmed={warmed}: expected both OOM and success (saw_oom={saw_oom}, saw_ok={saw_ok}, need_delta={need_delta})"
        );
    }
}

// ---------------------------------------------------------------------------
// 12. Large multi-conjunct filter (1,000+ conjuncts) & cross-conjunct scoping
// ---------------------------------------------------------------------------

#[test]
fn large_multi_conjunct_filter_linear_compile_and_cross_conjunct_scoping() {
    let tas = TestAllocatorState::new();

    // A. Cross-conjunct node scoping (Pass 4 must NOT leak children of an already-assigned
    //    cross-conjunct node into outer siblings in the same conjunct, while preserving
    //    intra-node CSE when a subexpression repeats inside that cross-conjunct node).
    {
        // Conjunct 0: `((a + b) * c) + CASE WHEN f THEN (a + b) ELSE 0 END > 0`
        // Conjunct 1: `((a + b) * c) < 100`
        // `((a + b) * c)` is cross-conjunct; `a + b` inside it MUST NOT escape to the CASE arm!
        let mut w = Writer::default();
        let a0 = w.column(0, SqlType::LONG);
        let b0 = w.column(1, SqlType::LONG);
        let ab0 = w.call("ADD_LONG", SqlType::LONG, &[a0, b0]);
        let c0 = w.column(2, SqlType::LONG);
        let mul0 = w.call("MUL_LONG", SqlType::LONG, &[ab0, c0]);

        let f0 = w.column(3, SqlType::BOOLEAN);
        let a_case = w.column(0, SqlType::LONG);
        let b_case = w.column(1, SqlType::LONG);
        let ab_case = w.call("ADD_LONG", SqlType::LONG, &[a_case, b_case]);
        let z0 = w.long(0);
        let case0 = w.call("CASE", SqlType::LONG, &[f0, ab_case, z0]);
        let sum0 = w.call("ADD_LONG", SqlType::LONG, &[mul0, case0]);
        let z1 = w.long(0);
        let conj0 = w.call("LT_LONG", SqlType::BOOLEAN, &[z1, sum0]);

        let a1 = w.column(0, SqlType::LONG);
        let b1 = w.column(1, SqlType::LONG);
        let ab1 = w.call("ADD_LONG", SqlType::LONG, &[a1, b1]);
        let c1 = w.column(2, SqlType::LONG);
        let mul1 = w.call("MUL_LONG", SqlType::LONG, &[ab1, c1]);
        let hundred = w.long(100);
        let conj1 = w.call("LT_LONG", SqlType::BOOLEAN, &[mul1, hundred]);

        let root = w.call("AND", SqlType::BOOLEAN, &[conj0, conj1]);
        w.root(root);

        let prog = parse(&w, &tas).unwrap();
        assert_eq!(prog.conjuncts().len(), 2);
        assert_eq!(
            prog.cse().slot_count(),
            1,
            "child of cross-conjunct node must not leak into outer CASE sibling"
        );
        assert_eq!(prog.cse().slot_of(mul0), prog.cse().slot_of(mul1));
        assert_eq!(prog.cse().slot_of(ab0), None);
        assert_eq!(prog.cse().slot_of(ab_case), None);

        let a = [2i64, -5, 10, 4, 20];
        let b = [3i64, 1, 5, 6, 30];
        let c = [2i64, 2, 1, 10, 3];
        let f = [1u8, 0, 1, 0, 1];
        let cols = [
            fixed(SqlType::LONG, &a),
            fixed(SqlType::LONG, &b),
            fixed(SqlType::LONG, &c),
            fixed(SqlType::BOOLEAN, &f),
        ];
        let mut s = state(&w, &tas);
        s.open().unwrap();
        let mut target = vec![0u32; a.len()];
        for _ in 0..8 {
            // SAFETY: `cols` outlives evaluation.
            let done = unsafe {
                s.filter_next::<false>(
                    &cols,
                    a.len(),
                    0,
                    Known { proven: 0, candidates: None, first: 0 },
                    Filtered::default(),
                    &mut target,
                )
            }
            .unwrap();
            assert_eq!(target[..done.passed], [0, 2]);
        }
    }

    // B. 1,024 conjuncts: verifies strict O(N) compile-time Pass 4 and bounded memory,
    //    combining cross-conjunct CSE (`a + b`), 16 per-conjunct intra-conjunct CSE slots
    //    (`(c + j) + (c + j)`), and simple conjuncts.
    {
        const CONJUNCTS: usize = 1_024;
        const INTRA_SLOTS: usize = 16;
        let mut w = Writer::default();
        let mut leaves = Vec::with_capacity(CONJUNCTS);
        for idx in 0..CONJUNCTS {
            let pred = if idx < 512 {
                // Cross-conjunct shared `(a + b) > -(512 - idx)` -> all 512 share slot 0!
                let a = w.column(0, SqlType::LONG);
                let b = w.column(1, SqlType::LONG);
                let sum = w.call("ADD_LONG", SqlType::LONG, &[a, b]);
                let bound = w.long(-(512 - idx as i64));
                w.call("LT_LONG", SqlType::BOOLEAN, &[bound, sum])
            } else if idx < 512 + INTRA_SLOTS {
                // Unique intra-conjunct CSE: `((c + j) + (c + j)) > -100`
                let j = (idx - 512 + 1) as i64;
                let c0 = w.column(2, SqlType::LONG);
                let k0 = w.long(j);
                let t0 = w.call("ADD_LONG", SqlType::LONG, &[c0, k0]);
                let c1 = w.column(2, SqlType::LONG);
                let k1 = w.long(j);
                let t1 = w.call("ADD_LONG", SqlType::LONG, &[c1, k1]);
                let dbl = w.call("ADD_LONG", SqlType::LONG, &[t0, t1]);
                let bound = w.long(-100);
                w.call("LT_LONG", SqlType::BOOLEAN, &[bound, dbl])
            } else {
                // Simple range conjunct: `a > -10_000 + idx`
                let a = w.column(0, SqlType::LONG);
                let bound = w.long(-10_000 + idx as i64);
                w.call("LT_LONG", SqlType::BOOLEAN, &[bound, a])
            };
            leaves.push(pred);
        }
        // Combine into a balanced binary tree of ANDs (depth 10, 1,024 flat conjuncts).
        let mut level = leaves;
        while level.len() > 1 {
            let mut next = Vec::with_capacity(level.len().div_ceil(2));
            let mut i = 0;
            while i < level.len() {
                if i + 1 < level.len() {
                    next.push(w.call("AND", SqlType::BOOLEAN, &[level[i], level[i + 1]]));
                } else {
                    next.push(level[i]);
                }
                i += 2;
            }
            level = next;
        }
        w.root(level[0]);

        let bytes = w.bytes();
        let mem_before = tas.rss_mem_used();
        let prog = Arc::try_new_in(
            Program::parse(&bytes, tas.allocator()).unwrap(),
            tas.allocator(),
        )
        .unwrap();
        let parse_mem = tas.rss_mem_used() - mem_before;
        assert_eq!(prog.conjuncts().len(), CONJUNCTS);
        assert_eq!(prog.cse().slot_count(), 1 + INTRA_SLOTS);
        assert!(
            parse_mem < 8 * 1024 * 1024,
            "1,024-conjunct Program memory should stay bounded, got {parse_mem} bytes"
        );

        let a = [-20i64, -1, 0, 5, 10, LONG_NULL];
        let b = [10i64, 0, 1, 2, -20, 5];
        let c = [0i64, 0, -60, 10, 10, 10];
        let cols = [
            fixed(SqlType::LONG, &a),
            fixed(SqlType::LONG, &b),
            fixed(SqlType::LONG, &c),
        ];
        // Tightest cross bound is `(a + b) > -1`; tightest intra bound is `2*(c + 1) > -100`
        // (`c >= -50`); tightest simple bound is `a > -10_000 + 1023 = -8977`.
        // Row 0: a+b = -10 (fail). Row 1: a+b = -1 (fail). Row 2: c=-60 -> 2*(-59)=-118 (fail).
        // Row 3: a+b=7, c=10 (pass). Row 4: a+b=-10 (fail). Row 5: NULL (fail).
        let mut s = State::new(prog, Tier::detect(), tas.allocator()).unwrap();
        s.open().unwrap();
        let mut target = vec![0u32; a.len()];
        // SAFETY: `cols` outlives evaluation.
        let done = unsafe {
            s.filter_next::<false>(
                &cols,
                a.len(),
                0,
                Known { proven: 0, candidates: None, first: 0 },
                Filtered::default(),
                &mut target,
            )
        }
        .unwrap();
        assert_eq!(target[..done.passed], [3]);
        drop(s);
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// 13. Multi-piece DECIMAL CSE: compactable interior vs non-compactable root
// ---------------------------------------------------------------------------

#[test]
fn decimal_multipiece_compactable_interior_and_noncompactable_root_cse() {
    let tas = TestAllocatorState::new();

    // Part A: Same-width DECIMAL128 (`ADD_DECIMAL` -> DECIMAL128(25, 4), 16 bytes) so both
    // the interior node and the root share the exact same `room_width() == 16` and CSE slot,
    // while `state.rs` dynamically disables `is_compactable` ONLY on root outputs during
    // multi-piece (`share > 0`, `!piece.is_whole()`) execution!
    // Tests both orderings:
    //  - interior compactable producer -> non-compactable root consumer (hits runtime
    //    `src.is_compact() && !dst.is_compactable()` fallback on small values and aliases on wide)
    //  - non-compactable root producer -> compactable interior consumer (aliases wide vector)
    {
        let d24 = decimal_type(24, 4); // DECIMAL128 (16 bytes)
        let d25 = decimal_type(25, 4); // DECIMAL128 (16 bytes, exact sum of d24 + d24)
        let d26 = decimal_type(26, 4); // DECIMAL128 (16 bytes, exact sum of d25 + d24)
        const ROWS: usize = 160;

        let to_d128_words = |vals: &[Option<i128>]| -> Vec<[u64; 2]> {
            let null_raw = null_bytes(d24).unwrap();
            let null_w = [
                u64::from_le_bytes(null_raw[..8].try_into().unwrap()),
                u64::from_le_bytes(null_raw[8..16].try_into().unwrap()),
            ];
            vals.iter()
                .map(|v| match v {
                    Some(x) => Paper::of(*x).words(),
                    None => null_w,
                })
                .collect()
        };

        // Dataset 1: mixed small (compact i64-fitting), huge (requiring wide i128), negative, NULL.
        let a_mixed: Vec<Option<i128>> = (0..ROWS)
            .map(|i| match i % 7 {
                0 => Some(10_000),
                1 => Some(10_000_000_000_000_000_000i128), // > i64::MAX -> forces wide i128
                2 => Some(-10_000_000_000_000_000_000i128),
                3 => None,
                4 => Some(0),
                5 => Some(-25_000),
                _ => Some(123_456),
            })
            .collect();
        let b_mixed: Vec<Option<i128>> = (0..ROWS)
            .map(|i| match i % 5 {
                0 => Some(500),
                1 => Some(2_000_000_000_000_000_000i128),
                2 => Some(-1_000),
                3 => None,
                _ => Some(77),
            })
            .collect();
        let c_mixed: Vec<Option<i128>> = (0..ROWS).map(|i| Some((i as i128) * 10 - 50)).collect();

        // Dataset 2: ALL small values -> interior producer ALWAYS emits `layout::COMPACT`
        // (`src.is_compact() == true`), guaranteeing we hit the `src.is_compact() && !dst.is_compactable()`
        // runtime guard in multi-piece mode!
        let a_small: Vec<Option<i128>> = (0..ROWS).map(|i| Some((i as i128) * 100)).collect();
        let b_small: Vec<Option<i128>> = (0..ROWS)
            .map(|i| (i % 13 != 0).then_some((i as i128) - 20))
            .collect();
        let c_small: Vec<Option<i128>> = (0..ROWS).map(|i| Some((i as i128) + 7)).collect();

        for interior_first in [true, false] {
            let mut w = Writer::default();
            let make_sum_plus_c = |w: &mut Writer| {
                let a = w.column(0, d24);
                let b = w.column(1, d24);
                let ab = w.call("ADD_DECIMAL", d25, &[a, b]);
                let c = w.column(2, d24);
                let abc = w.call("ADD_DECIMAL", d26, &[ab, c]);
                (ab, abc)
            };
            let make_ab_root = |w: &mut Writer| {
                let a = w.column(0, d24);
                let b = w.column(1, d24);
                w.call_flags("ADD_DECIMAL", flags::COMPACT, d25, &[a, b])
            };

            let (ab_a, ab_b, abc_root_idx, ab_root_idx) = if interior_first {
                let (ab0, abc0) = make_sum_plus_c(&mut w);
                w.root(abc0);
                let ab1 = make_ab_root(&mut w);
                w.root(ab1);
                (ab0, ab1, 0, 1)
            } else {
                let ab0 = make_ab_root(&mut w);
                w.root(ab0);
                let (ab1, abc1) = make_sum_plus_c(&mut w);
                w.root(abc1);
                (ab0, ab1, 1, 0)
            };

            let prog = parse(&w, &tas).unwrap();
            assert_eq!(
                prog.cse().slot_count(),
                1,
                "interior_first={interior_first}: same-width DECIMAL128 must share 1 CSE slot"
            );
            assert_eq!(prog.cse().slot_of(ab_a), prog.cse().slot_of(ab_b));
            drop(prog);

            for (ds_name, a_vals, b_vals, c_vals) in [
                ("mixed", &a_mixed, &b_mixed, &c_mixed),
                ("small_compact", &a_small, &b_small, &c_small),
            ] {
                let expected_ab: Vec<Option<i128>> = (0..ROWS)
                    .map(|i| match (a_vals[i], b_vals[i]) {
                        (Some(x), Some(y)) => Some(x + y),
                        _ => None,
                    })
                    .collect();
                let expected_abc: Vec<Option<i128>> = (0..ROWS)
                    .map(|i| match (expected_ab[i], c_vals[i]) {
                        (Some(xy), Some(z)) => Some(xy + z),
                        _ => None,
                    })
                    .collect();

                let a_raw = to_d128_words(a_vals);
                let b_raw = to_d128_words(b_vals);
                let c_raw = to_d128_words(c_vals);
                let cols = [fixed(d24, &a_raw), fixed(d24, &b_raw), fixed(d24, &c_raw)];

                // Reuse the SAME State toggling multi-piece (`share = 1`) -> whole-batch
                // (`share = 0`) -> multi-piece (`share = 1`) to exercise `has_disabled_compact`!
                let mut s = state(&w, &tas);
                s.open().unwrap();
                let mut values = Values::new(&tas.allocator());
                for (step, share) in [1usize, 0, 1, 16, 0].into_iter().enumerate() {
                    let mut opts = Options { share, ..Options::default() };
                    while opts.first < ROWS {
                        // SAFETY: `cols` outlives evaluation.
                        opts.first =
                            unsafe { s.evaluate_into(&mut values, &cols, ROWS, opts) }.unwrap();
                    }
                    if share == 1 {
                        assert_eq!(
                            values.outputs()[ab_root_idx].layout,
                            layout::FIXED,
                            "multi-piece DECIMAL128 root must stay layout::FIXED ({ds_name})"
                        );
                    }
                    assert_eq!(
                        read_decimal_i128(&values.outputs()[ab_root_idx], ROWS),
                        expected_ab,
                        "ds={ds_name} interior_first={interior_first} step={step} share={share}"
                    );
                    assert_eq!(
                        read_decimal_i128(&values.outputs()[abc_root_idx], ROWS),
                        expected_abc,
                        "ds={ds_name} interior_first={interior_first} step={step} share={share}"
                    );
                }
            }
        }
    }

    // Part B: Cross-width `MUL_DECIMAL` (`d76_4` narrowed to DECIMAL128(25,4) internally vs
    // widened DECIMAL256(76,4) root) in BOTH root orderings and multi-piece mode!
    {
        let d12 = decimal_type(12, 2);
        let d13 = decimal_type(13, 2);
        let d76_4 = decimal_type(76, 4);
        let d76_6 = decimal_type(76, 6);
        const ROWS: usize = 160;

        let ep: Vec<i64> = (0..ROWS)
            .map(|i| match i % 6 {
                0 => 10_000,
                1 => 2_000_000_000_000,
                2 => -500_000_000_000,
                3 => i64::MIN,
                4 => 0,
                _ => 123_456,
            })
            .collect();
        let disc: Vec<i64> = (0..ROWS)
            .map(|i| {
                if i % 5 == 3 {
                    i64::MIN
                } else {
                    (i % 10) as i64
                }
            })
            .collect();
        let tax: Vec<i64> = (0..ROWS).map(|i| (i % 8) as i64).collect();
        let cols = [fixed(d12, &ep), fixed(d12, &disc), fixed(d12, &tax)];

        let expected_dp: Vec<Option<i128>> = (0..ROWS)
            .map(|i| {
                if ep[i] == i64::MIN || disc[i] == i64::MIN {
                    None
                } else {
                    Some((ep[i] as i128) * (100 - disc[i] as i128))
                }
            })
            .collect();
        let expected_charge: Vec<Option<i128>> = (0..ROWS)
            .map(|i| expected_dp[i].map(|dp| dp * (100 + tax[i] as i128)))
            .collect();

        for interior_first in [true, false] {
            let mut w = Writer::default();
            let make_charge = |w: &mut Writer| {
                let e = w.column(0, d12);
                let one = decimal_const(w, d12, 100);
                let d = w.column(1, d12);
                let omd = w.call("SUB_DECIMAL", d13, &[one, d]);
                let dp = w.call("MUL_DECIMAL", d76_4, &[e, omd]);
                let one2 = decimal_const(w, d12, 100);
                let t = w.column(2, d12);
                let opt = w.call("ADD_DECIMAL", d13, &[one2, t]);
                let ch = w.call("MUL_DECIMAL", d76_6, &[dp, opt]);
                (dp, ch)
            };
            let make_dp_root = |w: &mut Writer| {
                let e = w.column(0, d12);
                let one = decimal_const(w, d12, 100);
                let d = w.column(1, d12);
                let omd = w.call("SUB_DECIMAL", d13, &[one, d]);
                w.call_flags("MUL_DECIMAL", flags::COMPACT, d76_4, &[e, omd])
            };

            let (dp_a, dp_b, ch_idx, dp_idx) = if interior_first {
                let (dp0, ch0) = make_charge(&mut w);
                w.root(ch0);
                let dp1 = make_dp_root(&mut w);
                w.root(dp1);
                (dp0, dp1, 0, 1)
            } else {
                let dp0 = make_dp_root(&mut w);
                w.root(dp0);
                let (dp1, ch1) = make_charge(&mut w);
                w.root(ch1);
                (dp0, dp1, 1, 0)
            };

            let prog = parse(&w, &tas).unwrap();
            assert_eq!(prog.cse().slot_count(), 1);
            assert_eq!(prog.cse().slot_of(dp_a), prog.cse().slot_of(dp_b));
            drop(prog);

            let mut s = state(&w, &tas);
            s.open().unwrap();
            let mut values = Values::new(&tas.allocator());
            for share in [1usize, 0, 1] {
                let mut opts = Options { share, ..Options::default() };
                while opts.first < ROWS {
                    // SAFETY: `cols` outlives evaluation.
                    opts.first =
                        unsafe { s.evaluate_into(&mut values, &cols, ROWS, opts) }.unwrap();
                }
                assert_eq!(
                    read_decimal_i128(&values.outputs()[dp_idx], ROWS),
                    expected_dp,
                    "MUL interior_first={interior_first} share={share}"
                );
                assert_eq!(
                    read_decimal_i128(&values.outputs()[ch_idx], ROWS),
                    expected_charge,
                    "MUL interior_first={interior_first} share={share}"
                );
            }
        }
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// 14. VARCHAR share_column + Lifetime::Values & compact_fixed_in_place on
//     identical fixed-width CSE roots (`SELECT a + b, a + b`)
// ---------------------------------------------------------------------------

#[test]
fn varchar_share_column_lifetime_values_and_compact_fixed_in_place_dup_roots() {
    let tas = TestAllocatorState::new();

    // A. `CAST(UPPER(s) AS VARCHAR)` as Root 0 + `TRIM(CAST(UPPER(s) AS VARCHAR))` as Root 1
    //    under `Lifetime::Values` + `Values::share_column`: detach BOTH arenas, drop `Values`,
    //    `State`, and input `Column`, then read BOTH detached outputs to prove full isolation!
    {
        let mut w = Writer::default();
        let s0 = w.column(0, SqlType::VARCHAR);
        let u0 = w.call("UPPER", SqlType::STRING, &[s0]);
        let v0 = w.call("CAST", SqlType::VARCHAR, &[u0]);
        w.root(v0);

        let s1 = w.column(0, SqlType::VARCHAR);
        let u1 = w.call("UPPER", SqlType::STRING, &[s1]);
        let v1 = w.call("CAST", SqlType::VARCHAR, &[u1]);
        let t1 = w.call("TRIM", SqlType::VARCHAR, &[v1]);
        w.root(t1);

        let prog = parse(&w, &tas).unwrap();
        assert_eq!(prog.cse().slot_count(), 1);
        assert_eq!(prog.cse().slot_of(v0), prog.cse().slot_of(v1));

        const ROWS: usize = 128;
        let raw: Vec<Bytes> = (0..ROWS)
            .map(|i| {
                if i % 17 == 0 {
                    None
                } else {
                    Some(format!("  mixed case payload row {i:04}  ").into_bytes())
                }
            })
            .collect();
        let expected_upper: Vec<Bytes> = (0..ROWS)
            .map(|i| {
                if i % 17 == 0 {
                    None
                } else {
                    Some(format!("  MIXED CASE PAYLOAD ROW {i:04}  ").into_bytes())
                }
            })
            .collect();
        let expected_trim: Vec<Bytes> = (0..ROWS)
            .map(|i| {
                if i % 17 == 0 {
                    None
                } else {
                    Some(format!("MIXED CASE PAYLOAD ROW {i:04}").into_bytes())
                }
            })
            .collect();

        let (out0_desc, out1_desc, h0, h1) = {
            let col = Column::varchar(&raw);
            let mut kept = Values::new(&tas.allocator());
            let mut s = state(&w, &tas);
            s.open().unwrap();
            let opts = Options { lifetime: Lifetime::Values, ..Options::default() };
            // SAFETY: `col` outlives evaluation.
            let done = unsafe { s.evaluate_into(&mut kept, &[col.desc()], ROWS, opts) }.unwrap();
            assert_eq!(done, ROWS);

            let out0_desc = kept.outputs()[0];
            let out1_desc = kept.outputs()[1];
            let desc0 = out0_desc.column(SqlType::VARCHAR);
            let desc1 = out1_desc.column(SqlType::VARCHAR);
            // SAFETY: `desc0` and `desc1` belong to `kept`.
            let h0 = unsafe { kept.share_column(&desc0, ROWS, SqlType::VARCHAR) }
                .unwrap()
                .expect("Root 0 VARCHAR arena must detach cleanly");
            // SAFETY: as above.
            let h1 = unsafe { kept.share_column(&desc1, ROWS, SqlType::VARCHAR) }
                .unwrap()
                .expect("Root 1 VARCHAR arena must detach cleanly");
            (out0_desc, out1_desc, h0, h1)
        };
        // `Values`, `State`, and input `Column` are all dropped; ONLY `h0` and `h1` remain alive!
        assert_eq!(read(&out0_desc, ROWS), expected_upper);
        assert_eq!(read(&out1_desc, ROWS), expected_trim);
        // Drop `h0` first and verify `h1` is still 100% intact (independent arena!).
        drop(h0);
        assert_eq!(read(&out1_desc, ROWS), expected_trim);
        drop(h1);
    }

    // B. `compact_fixed_in_place` on two identical fixed-width roots (`SELECT a + b, a + b`):
    //    both roots MUST own independent buffers so compacting them in-place with different
    //    bitmasks never aliases or clobbers the other root!
    {
        let mut w = Writer::default();
        let a0 = w.column(0, SqlType::LONG);
        let b0 = w.column(1, SqlType::LONG);
        let sum0 = w.call("ADD_LONG", SqlType::LONG, &[a0, b0]);
        w.root(sum0);

        let a1 = w.column(0, SqlType::LONG);
        let b1 = w.column(1, SqlType::LONG);
        let sum1 = w.call("ADD_LONG", SqlType::LONG, &[a1, b1]);
        w.root(sum1);

        let prog = parse(&w, &tas).unwrap();
        assert_eq!(prog.cse().slot_count(), 1);
        assert_eq!(prog.cse().slot_of(sum0), prog.cse().slot_of(sum1));

        const ROWS: usize = 128;
        let a: Vec<i64> = (0..ROWS as i64).map(|i| i * 100).collect();
        let b: Vec<i64> = (0..ROWS as i64)
            .map(|i| if i % 9 == 0 { LONG_NULL } else { i - 50 })
            .collect();
        let cols = [fixed(SqlType::LONG, &a), fixed(SqlType::LONG, &b)];

        let mut s = state(&w, &tas);
        s.open().unwrap();
        let mut values = Values::new(&tas.allocator());
        let opts = Options { lifetime: Lifetime::Values, ..Options::default() };
        // SAFETY: `cols` outlives evaluation.
        let done = unsafe { s.evaluate_into(&mut values, &cols, ROWS, opts) }.unwrap();
        assert_eq!(done, ROWS);
        assert_ne!(
            values.outputs()[0].data,
            values.outputs()[1].data,
            "duplicate fixed-width roots must own independent output buffers"
        );

        let expected_full: Vec<i64> = (0..ROWS)
            .map(|i| {
                if b[i] == LONG_NULL {
                    LONG_NULL
                } else {
                    a[i] + b[i]
                }
            })
            .collect();

        // Compact Root 0 with even rows, Root 1 with every 3rd row!
        let mut mask0 = [0u64; 2];
        let mut mask1 = [0u64; 2];
        let mut exp0 = Vec::new();
        let mut exp1 = Vec::new();
        for r in 0..ROWS {
            if r % 2 == 0 {
                mask0[r / 64] |= 1u64 << (r % 64);
                exp0.push(expected_full[r]);
            }
            if r % 3 == 0 {
                mask1[r / 64] |= 1u64 << (r % 64);
                exp1.push(expected_full[r]);
            }
        }
        assert!(values.compact_fixed_in_place(0, 8, &mask0, ROWS, exp0.len(), Tier::detect()));
        assert!(values.compact_fixed_in_place(1, 8, &mask1, ROWS, exp1.len(), Tier::detect()));

        assert_eq!(values.outputs()[0].rows as usize, exp0.len());
        assert_eq!(values.outputs()[1].rows as usize, exp1.len());
        assert_eq!(super::values::<i64>(&values.outputs()[0], exp0.len()), exp0);
        assert_eq!(super::values::<i64>(&values.outputs()[1], exp1.len()), exp1);
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

// ---------------------------------------------------------------------------
// 15. Selection nesting depth > MAX_SEL_PARENTS (8+ deep CASE)
// ---------------------------------------------------------------------------

#[test]
fn selection_nesting_beyond_max_sel_parents_misses_conservatively() {
    let tas = TestAllocatorState::new();

    // `MAX_SEL_PARENTS` is 6. Nest 9 levels of non-blended `CASE` (each level guards a
    // fallible `CAST(CHAR -> LONG)` so `CASE` always pushes a selection):
    // - Producer `E_shallow` (`a + b`) at depth 1 (`f0`): still in `parents[0]` at depth 9 -> hits!
    // - Producer `E_deep` (`a * 3`) at depth 7 (`f6`): beyond `MAX_SEL_PARENTS = 6` at depth 9 ->
    //   `SelMeta::covers` misses conservatively and recomputes cleanly!
    // - Sibling branch at depth 8 (`ELSE` of `f7`) executes `CAST(ch_else AS LONG)` where
    //   `ch_else` is `'!'` on `THEN` rows and `'5'` on `ELSE` rows, while `THEN` executes
    //   `CAST(ch_then AS LONG)` where `ch_then` is `'!'` on `ELSE` rows and `'7'` on `THEN` rows:
    //   verifies zero false positives across sibling branches beyond `MAX_SEL_PARENTS`!
    const LEVELS: usize = 9;
    let mut w = Writer::default();

    // Build inner depth-9 expression: `(a + b) + (a * 3) + CAST(ch_then AS LONG)`
    let a_d9 = w.column(0, SqlType::LONG);
    let b_d9 = w.column(1, SqlType::LONG);
    let sum_d9 = w.call("ADD_LONG", SqlType::LONG, &[a_d9, b_d9]);
    let a_mul_d9 = w.column(0, SqlType::LONG);
    let three_d9 = w.long(3);
    let mul_d9 = w.call("MUL_LONG", SqlType::LONG, &[a_mul_d9, three_d9]);
    let ch_then = w.column(2, SqlType::CHAR);
    let cast_then = w.call("CAST", SqlType::LONG, &[ch_then]);
    let p_d9 = w.call("ADD_LONG", SqlType::LONG, &[sum_d9, mul_d9]);
    let mut expr = w.call("ADD_LONG", SqlType::LONG, &[p_d9, cast_then]);

    // Level 8 (`f8`): `CASE WHEN f8 THEN expr ELSE CAST(ch_then AS LONG) END`
    let f8 = w.column((4 + 8) as u32, SqlType::BOOLEAN);
    let ch_t8 = w.column(2, SqlType::CHAR);
    let cast_t8 = w.call("CAST", SqlType::LONG, &[ch_t8]);
    expr = w.call("CASE", SqlType::LONG, &[f8, expr, cast_t8]);

    // Level 7 (`f7`): `CASE WHEN f7 THEN expr ELSE CAST(ch_else AS LONG) + (a * 3) END`
    let f7 = w.column((4 + 7) as u32, SqlType::BOOLEAN);
    let ch_else = w.column(3, SqlType::CHAR);
    let cast_else = w.call("CAST", SqlType::LONG, &[ch_else]);
    let a_e7 = w.column(0, SqlType::LONG);
    let three_e7 = w.long(3);
    let mul_e7 = w.call("MUL_LONG", SqlType::LONG, &[a_e7, three_e7]);
    let else7 = w.call("ADD_LONG", SqlType::LONG, &[cast_else, mul_e7]);
    expr = w.call("CASE", SqlType::LONG, &[f7, expr, else7]);

    // Level 6 (`f6`, depth 7): compute `a * 3` BEFORE nesting into `f7` so `mul_d7` lexically
    // dominates `mul_d9` (depth 9) and `mul_e7` (depth 8), forming a CSE slot whose producer
    // sits at depth 7 (`> MAX_SEL_PARENTS` when queried at depth 9!).
    let a_d7 = w.column(0, SqlType::LONG);
    let three_d7 = w.long(3);
    let mul_d7 = w.call("MUL_LONG", SqlType::LONG, &[a_d7, three_d7]);
    expr = w.call("ADD_LONG", SqlType::LONG, &[mul_d7, expr]);

    // Wrap levels 6 down to 1 (`f6..f1`), keeping each CASE non-blended because `expr` is fallible.
    for lvl in (1..=6).rev() {
        let f = w.column((4 + lvl) as u32, SqlType::BOOLEAN);
        let fallback = w.long((lvl * 100) as i64);
        expr = w.call("CASE", SqlType::LONG, &[f, expr, fallback]);
    }

    // Level 0 (`f0`, depth 1): compute `a + b` BEFORE nesting into `f1..f8` so `sum_d1`
    // dominates `sum_d9` (depth 9) while staying inside `parents[0]`.
    let a_d1 = w.column(0, SqlType::LONG);
    let b_d1 = w.column(1, SqlType::LONG);
    let sum_d1 = w.call("ADD_LONG", SqlType::LONG, &[a_d1, b_d1]);
    expr = w.call("ADD_LONG", SqlType::LONG, &[sum_d1, expr]);
    let f0 = w.column(4, SqlType::BOOLEAN);
    let z = w.long(-1);
    expr = w.call("CASE", SqlType::LONG, &[f0, expr, z]);
    w.root(expr);

    let prog = parse(&w, &tas).unwrap();
    // Both `a + b` (depth 1 -> depth 9) and `a * 3` (depth 7 -> depth 8 & depth 9) get CSE slots!
    assert_eq!(prog.cse().slot_count(), 2);
    assert_eq!(prog.cse().slot_of(sum_d1), prog.cse().slot_of(sum_d9));
    assert_eq!(prog.cse().slot_of(mul_d7), prog.cse().slot_of(mul_d9));
    assert_eq!(prog.cse().slot_of(mul_d7), prog.cse().slot_of(mul_e7));

    // Cover all 2^9 = 512 flag combinations so every depth, sibling branch, and
    // conservative miss past `MAX_SEL_PARENTS` is exercised!
    const ROWS: usize = 1 << LEVELS;
    let a: Vec<i64> = (0..ROWS as i64).map(|i| i - 100).collect();
    let b: Vec<i64> = (0..ROWS as i64)
        .map(|i| if i % 29 == 0 { LONG_NULL } else { i % 13 })
        .collect();
    let flag_cols: Vec<Vec<u8>> = (0..LEVELS)
        .map(|lvl| (0..ROWS).map(|r| ((r >> lvl) & 1) as u8).collect())
        .collect();
    // `ch_then` is valid ('7') ONLY when `f0..f7` are ALL true; invalid ('!') everywhere else!
    // `ch_else` is valid ('5') ONLY when `f0..f6` are true and `f7` is false; invalid ('!') elsewhere!
    let ch_then_data: Vec<u16> = (0..ROWS)
        .map(|r| {
            if (r & 0xFF) == 0xFF {
                b'7' as u16
            } else {
                b'!' as u16
            }
        })
        .collect();
    let ch_else_data: Vec<u16> = (0..ROWS)
        .map(|r| {
            if (r & 0xFF) == 0x7F {
                b'5' as u16
            } else {
                b'!' as u16
            }
        })
        .collect();

    let mut cols = Vec::with_capacity(4 + LEVELS);
    cols.push(fixed(SqlType::LONG, &a));
    cols.push(fixed(SqlType::LONG, &b));
    cols.push(fixed(SqlType::CHAR, &ch_then_data));
    cols.push(fixed(SqlType::CHAR, &ch_else_data));
    for f in &flag_cols {
        cols.push(fixed(SqlType::BOOLEAN, f));
    }

    let expected: Vec<i64> = (0..ROWS)
        .map(|r| {
            let add_l = |x: i64, y: i64| {
                if x == LONG_NULL || y == LONG_NULL {
                    LONG_NULL
                } else {
                    x + y
                }
            };
            if (r & 1) == 0 {
                return -1;
            }
            let sum = add_l(a[r], b[r]);
            for lvl in 1..=6 {
                if ((r >> lvl) & 1) == 0 {
                    return add_l(sum, (lvl * 100) as i64);
                }
            }
            let mul = a[r] * 3;
            let inner = if ((r >> 7) & 1) == 0 {
                add_l(5, mul)
            } else if ((r >> 8) & 1) == 0 {
                7
            } else {
                add_l(add_l(sum, mul), 7)
            };
            add_l(sum, add_l(mul, inner))
        })
        .collect();

    for share in [0, 1] {
        let mut s = state(&w, &tas);
        s.open().unwrap();
        let mut values = Values::new(&tas.allocator());
        let mut opts = Options { share, ..Options::default() };
        while opts.first < ROWS {
            // SAFETY: `cols` outlives evaluation.
            opts.first = unsafe { s.evaluate_into(&mut values, &cols, ROWS, opts) }.unwrap();
        }
        assert!(
            values.errors().is_empty(),
            "guarded sibling casts must never error at share={share}: {:?}",
            values.errors()
        );
        assert_eq!(
            super::values::<i64>(&values.outputs()[0], ROWS),
            expected,
            "mismatch at share={share}"
        );
    }

    drop(prog);
    assert_eq!(tas.rss_mem_used(), 0);
}
