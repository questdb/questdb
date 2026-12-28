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

//! CASE, CHOOSE and COALESCE over operands that all hold a value at every row:
//! each arm, from the last to the first, replaces the values at the rows it takes,
//! by mask. Where the operands compute with light kernels alone, that costs
//! less than to list the rows of each arm, to compute its operands there and
//! to write them back row by row, which the evaluator does otherwise.

use std::marker::PhantomData;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::{SimdFloat, SimdInt};
use std::simd::{Mask, MaskElement, Select, Simd};

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::blocks::{equal, padded, Cell, Words};
use crate::kernel::expr::ops::kernels::{is_true, splat, Lane, LANES, V};
use crate::kernel::expr::registry::{Args, Cx};
use crate::kernel::expr::rows::{
    is_compact_decimal_source, null_value, nullify_infinite, try_compact_decimal_scalar,
    widen_compact_128, widen_compact_256,
};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Sel, Vector};
#[cfg(target_arch = "x86_64")]
use crate::kernel::simd::Isa;
use crate::kernel::simd::{dispatch, Simd as SimdIsa, SimdTask};

/// The value of the first arm whose condition holds, else the last argument
/// when `has_else`, else NULL.
pub fn case(cx: &mut Cx, args: &Args, out: &mut Vector, has_else: bool) -> KernelResult<()> {
    if matches!(cx.ty.tag(), tag::DECIMAL128 | tag::DECIMAL256) {
        return case_decimal(cx, args, out, has_else);
    }
    // Match each ISA's SIMD width while keeping at least 8 lanes for u32/u64 and filling full
    // registers (AVX-512 64B: 64/32/16/8, AVX2 32B: 32/16/8/8, NEON: 16/16/8/8).
    match (out.width(), cx.tier.isa()) {
        #[cfg(target_arch = "x86_64")]
        (1, Isa::Avx512) => case_lanes::<u8, 64>(cx, args, out, has_else),
        #[cfg(target_arch = "x86_64")]
        (1, Isa::Avx2) => case_lanes::<u8, 32>(cx, args, out, has_else),
        (1, _) => case_lanes::<u8, 16>(cx, args, out, has_else),
        #[cfg(target_arch = "x86_64")]
        (2, Isa::Avx512) => case_lanes::<u16, 32>(cx, args, out, has_else),
        (2, _) => case_lanes::<u16, 16>(cx, args, out, has_else),
        #[cfg(target_arch = "x86_64")]
        (4, Isa::Avx512) => case_lanes::<u32, 16>(cx, args, out, has_else),
        (4, _) => case_lanes::<u32, 8>(cx, args, out, has_else),
        (8, _) => case_lanes::<u64, 8>(cx, args, out, has_else),
        (16, _) => case_of::<[u64; 2]>(cx, args, out, has_else),
        (32, _) => case_of::<[u64; 4]>(cx, args, out, has_else),
        (width, _) => Err(KernelError::invalid(format!(
            "no value is {width} bytes wide"
        ))),
    }
}

/// Full-width SIMD `CASE` for primitive lane types (`u8` x64, `u16` x32, `u32` x16, `u64` x8).
fn case_lanes<A: Lane, const W: usize>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    has_else: bool,
) -> KernelResult<()> {
    let arms = (args.len() - has_else as usize) / 2;
    let mut same_rest = [A::default(); W];
    let mut rest = Some(if has_else {
        LaneBlocks::<A, W>::of(args.get(2 * arms)?, cx.rows, &mut same_rest)?
    } else {
        LaneBlocks::shared(null_value::<A>(cx.ty)?, &mut same_rest)
    });
    let values = out.dense::<A>(cx.rows)?;
    let mut remaining = arms;
    while remaining > 0 {
        let take = remaining.min(4);
        let start = remaining - take;
        let rest = rest.take();
        macro_rules! run_chunk {
            ($n:literal) => {{
                let mut same_keys = [[0u8; W]; $n];
                let mut same_vals = [[A::default(); W]; $n];
                let mut keys = [LaneBlocks::at(std::ptr::null(), 0); $n];
                let mut vals = [LaneBlocks::at(std::ptr::null(), 0); $n];
                for (i, ((k_slot, same_k), (v_slot, same_v))) in keys
                    .iter_mut()
                    .zip(same_keys.iter_mut())
                    .zip(vals.iter_mut().zip(same_vals.iter_mut()))
                    .enumerate()
                {
                    let arm = start + ($n - 1 - i);
                    *k_slot = LaneBlocks::<u8, W>::of(args.get(2 * arm)?, cx.rows, same_k)?;
                    *v_slot = LaneBlocks::<A, W>::of(args.get(2 * arm + 1)?, cx.rows, same_v)?;
                }
                dispatch(
                    cx.tier,
                    ReplaceManyLanes::<A, $n, W> { values, rest, keys, values_in: vals },
                );
            }};
        }
        match take {
            1 => run_chunk!(1),
            2 => run_chunk!(2),
            3 => run_chunk!(3),
            _ => run_chunk!(4),
        }
        remaining = start;
    }
    Ok(())
}

/// Compact/mixed-width decimal `CASE`: stays in 8-byte compact `i64` lanes when `out` is
/// compactable and every arm is compact or a compact-fitting scalar (such as `ELSE 0`);
/// otherwise refuses compact and widens any compact arm on the fly into 16/32-byte wide output.
fn case_decimal(cx: &mut Cx, args: &Args, out: &mut Vector, has_else: bool) -> KernelResult<()> {
    let arms = (args.len() - has_else as usize) / 2;
    let mut is_all_compact = out.is_compactable();
    let mut has_compact = false;
    for arm in 0..arms {
        let v = args.get(2 * arm + 1)?;
        has_compact |= v.is_compact();
        if is_all_compact {
            is_all_compact &= is_compact_decimal_source(v, cx.ty)?;
        }
    }
    if has_else {
        let v = args.get(2 * arms)?;
        has_compact |= v.is_compact();
        if is_all_compact {
            is_all_compact &= is_compact_decimal_source(v, cx.ty)?;
        }
    }
    if is_all_compact {
        out.force_compact();
        return case_compact_decimal(cx, args, out, has_else);
    }
    if !has_compact {
        return match out.width() {
            16 => case_of::<[u64; 2]>(cx, args, out, has_else),
            32 => case_of::<[u64; 4]>(cx, args, out, has_else),
            width => Err(KernelError::invalid(format!(
                "no wide decimal is {width} bytes wide"
            ))),
        };
    }
    match out.width() {
        16 => case_wide_decimal::<2>(cx, args, out, has_else),
        32 => case_wide_decimal::<4>(cx, args, out, has_else),
        width => Err(KernelError::invalid(format!(
            "no wide decimal is {width} bytes wide"
        ))),
    }
}

fn case_compact_decimal(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    has_else: bool,
) -> KernelResult<()> {
    let arms = (args.len() - has_else as usize) / 2;
    let mut same_rest = [0u64; LANES];
    let mut rest = Some(if has_else {
        compact_decimal_blocks(args.get(2 * arms)?, cx.ty, cx.rows, &mut same_rest)?
    } else {
        LaneBlocks::shared(i64::MIN as u64, &mut same_rest)
    });
    let values = out.dense::<u64>(cx.rows)?;
    let mut remaining = arms;
    while remaining > 0 {
        let take = remaining.min(4);
        let start = remaining - take;
        let rest = rest.take();
        macro_rules! run_chunk {
            ($n:literal) => {{
                let mut same_keys = [[0u8; LANES]; $n];
                let mut same_vals = [[0u64; LANES]; $n];
                let mut keys = [LaneBlocks::at(std::ptr::null(), 0); $n];
                let mut vals = [LaneBlocks::at(std::ptr::null(), 0); $n];
                for (i, ((k_slot, same_k), (v_slot, same_v))) in keys
                    .iter_mut()
                    .zip(same_keys.iter_mut())
                    .zip(vals.iter_mut().zip(same_vals.iter_mut()))
                    .enumerate()
                {
                    let arm = start + ($n - 1 - i);
                    *k_slot = LaneBlocks::<u8, LANES>::of(args.get(2 * arm)?, cx.rows, same_k)?;
                    *v_slot =
                        compact_decimal_blocks(args.get(2 * arm + 1)?, cx.ty, cx.rows, same_v)?;
                }
                dispatch(
                    cx.tier,
                    ReplaceManyLanes::<u64, $n, LANES> { values, rest, keys, values_in: vals },
                );
            }};
        }
        match take {
            1 => run_chunk!(1),
            2 => run_chunk!(2),
            3 => run_chunk!(3),
            _ => run_chunk!(4),
        }
        remaining = start;
    }
    Ok(())
}

fn case_wide_decimal<const WORDS: usize>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    has_else: bool,
) -> KernelResult<()>
where
    [u64; WORDS]: WideDecimalCell<WORDS>,
{
    let arms = (args.len() - has_else as usize) / 2;
    let mut same_rest = [[0u64; WORDS]; LANES];
    let mut rest = Some(if has_else {
        DecimalBlocks::<WORDS>::of(args.get(2 * arms)?, cx.rows, &mut same_rest)?
    } else {
        DecimalBlocks::shared(null_value::<[u64; WORDS]>(cx.ty)?, &mut same_rest)
    });
    let values = out.dense::<[u64; WORDS]>(cx.rows)?;
    let mut remaining = arms;
    while remaining > 0 {
        let take = remaining.min(4);
        let start = remaining - take;
        let rest = rest.take();
        macro_rules! run_chunk {
            ($n:literal) => {{
                let mut same_keys = [[0u8; LANES]; $n];
                let mut same_vals = [[[0u64; WORDS]; LANES]; $n];
                let mut keys = [Blocks::at(std::ptr::null(), 0); $n];
                let mut vals = [DecimalBlocks::<WORDS>::empty(); $n];
                for (i, ((k_slot, same_k), (v_slot, same_v))) in keys
                    .iter_mut()
                    .zip(same_keys.iter_mut())
                    .zip(vals.iter_mut().zip(same_vals.iter_mut()))
                    .enumerate()
                {
                    let arm = start + ($n - 1 - i);
                    *k_slot = Blocks::<u8>::of(args.get(2 * arm)?, cx.rows, same_k)?;
                    *v_slot = DecimalBlocks::<WORDS>::of(args.get(2 * arm + 1)?, cx.rows, same_v)?;
                }
                dispatch(
                    cx.tier,
                    ReplaceManyDecimal::<WORDS, $n> { values, rest, keys, values_in: vals },
                );
            }};
        }
        match take {
            1 => run_chunk!(1),
            2 => run_chunk!(2),
            3 => run_chunk!(3),
            _ => run_chunk!(4),
        }
        remaining = start;
    }
    Ok(())
}

fn case_of<A: Cell>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    has_else: bool,
) -> KernelResult<()> {
    let arms = (args.len() - has_else as usize) / 2;
    let mut same_rest = Default::default();
    let mut rest = Some(if has_else {
        Blocks::of(args.get(2 * arms)?, cx.rows, &mut same_rest)?
    } else {
        Blocks::shared(null_value::<A>(cx.ty)?, &mut same_rest)
    });
    let values = out.dense::<A>(cx.rows)?;
    // Process arms from last (lowest priority) to first (highest priority) in fused register-
    // resident chunks of up to 4 arms per pass over `values`.
    let mut remaining = arms;
    while remaining > 0 {
        let take = remaining.min(4);
        let start = remaining - take;
        let rest = rest.take();
        macro_rules! run_chunk {
            ($n:literal) => {{
                let mut same_keys = [[0u8; LANES]; $n];
                let mut same_vals = [[A::default(); LANES]; $n];
                let mut keys = [Blocks::at(std::ptr::null(), 0); $n];
                let mut vals = [Blocks::at(std::ptr::null(), 0); $n];
                for (i, ((k_slot, same_k), (v_slot, same_v))) in keys
                    .iter_mut()
                    .zip(same_keys.iter_mut())
                    .zip(vals.iter_mut().zip(same_vals.iter_mut()))
                    .enumerate()
                {
                    // Index 0 is lowest priority in this chunk (largest arm index), index $n-1
                    // is highest priority, so iterating 0..$n overwrites in first-match-wins order.
                    let arm = start + ($n - 1 - i);
                    *k_slot = Blocks::<u8>::of(args.get(2 * arm)?, cx.rows, same_k)?;
                    *v_slot = Blocks::of(args.get(2 * arm + 1)?, cx.rows, same_v)?;
                }
                dispatch(
                    cx.tier,
                    ReplaceMany::<u8, A, _, $n> {
                        values,
                        rest,
                        keys,
                        is_taken: is_true,
                        values_in: vals,
                    },
                );
            }};
        }
        match take {
            1 => run_chunk!(1),
            2 => run_chunk!(2),
            3 => run_chunk!(3),
            _ => run_chunk!(4),
        }
        remaining = start;
    }
    Ok(())
}

/// The arm whose number the first argument holds, else the last argument when
/// `has_else`, else NULL.
pub fn choose(cx: &mut Cx, args: &Args, out: &mut Vector, has_else: bool) -> KernelResult<()> {
    if matches!(cx.ty.tag(), tag::DECIMAL128 | tag::DECIMAL256) {
        return choose_decimal(cx, args, out, has_else);
    }
    // `CHOOSE` compares `i32` keys: 16 lanes fill AVX-512 ZMM (and a 16B NEON register for `u8`),
    // while 8 lanes fill AVX2 YMM (32B) and 2x NEON registers for `u16`/`u32`.
    match (out.width(), cx.tier.isa()) {
        (1, _) => choose_lanes::<u8, 16>(cx, args, out, has_else),
        #[cfg(target_arch = "x86_64")]
        (2, Isa::Avx512) => choose_lanes::<u16, 16>(cx, args, out, has_else),
        (2, _) => choose_lanes::<u16, 8>(cx, args, out, has_else),
        #[cfg(target_arch = "x86_64")]
        (4, Isa::Avx512) => choose_lanes::<u32, 16>(cx, args, out, has_else),
        (4, _) => choose_lanes::<u32, 8>(cx, args, out, has_else),
        (8, _) => choose_lanes::<u64, 8>(cx, args, out, has_else),
        (16, _) => choose_of::<[u64; 2]>(cx, args, out, has_else),
        (32, _) => choose_of::<[u64; 4]>(cx, args, out, has_else),
        (width, _) => Err(KernelError::invalid(format!(
            "no value is {width} bytes wide"
        ))),
    }
}

fn choose_lanes<A: Lane, const W: usize>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    has_else: bool,
) -> KernelResult<()> {
    let arms = args.len() - 1 - has_else as usize;
    let (mut same_key, mut same_rest) = ([0i32; W], [A::default(); W]);
    let key = LaneBlocks::<i32, W>::of(args.get(0)?, cx.rows, &mut same_key)?;
    let mut rest = Some(if has_else {
        LaneBlocks::<A, W>::of(args.get(arms + 1)?, cx.rows, &mut same_rest)?
    } else {
        LaneBlocks::shared(null_value::<A>(cx.ty)?, &mut same_rest)
    });
    let values = out.dense::<A>(cx.rows)?;
    let mut start = 0;
    while start < arms {
        let take = (arms - start).min(4);
        let rest = rest.take();
        macro_rules! run_chunk {
            ($n:literal) => {{
                let mut same_vals = [[A::default(); W]; $n];
                let mut vals = [LaneBlocks::at(std::ptr::null(), 0); $n];
                for (i, (v_slot, same_v)) in vals.iter_mut().zip(same_vals.iter_mut()).enumerate() {
                    *v_slot = LaneBlocks::<A, W>::of(args.get(start + i + 1)?, cx.rows, same_v)?;
                }
                dispatch(
                    cx.tier,
                    ChooseManyLanes::<A, $n, W> {
                        values,
                        rest,
                        key,
                        first_arm: start as i32,
                        values_in: vals,
                    },
                );
            }};
        }
        match take {
            1 => run_chunk!(1),
            2 => run_chunk!(2),
            3 => run_chunk!(3),
            _ => run_chunk!(4),
        }
        start += take;
    }
    Ok(())
}

fn choose_decimal(cx: &mut Cx, args: &Args, out: &mut Vector, has_else: bool) -> KernelResult<()> {
    let arms = args.len() - 1 - has_else as usize;
    let mut is_all_compact = out.is_compactable();
    let mut has_compact = false;
    for arm in 0..arms {
        let v = args.get(arm + 1)?;
        has_compact |= v.is_compact();
        if is_all_compact {
            is_all_compact &= is_compact_decimal_source(v, cx.ty)?;
        }
    }
    if has_else {
        let v = args.get(arms + 1)?;
        has_compact |= v.is_compact();
        if is_all_compact {
            is_all_compact &= is_compact_decimal_source(v, cx.ty)?;
        }
    }
    if is_all_compact {
        out.force_compact();
        let (mut same_key, mut same_rest) = ([0i32; LANES], [0u64; LANES]);
        let key = LaneBlocks::<i32, LANES>::of(args.get(0)?, cx.rows, &mut same_key)?;
        let mut rest = Some(if has_else {
            compact_decimal_blocks(args.get(arms + 1)?, cx.ty, cx.rows, &mut same_rest)?
        } else {
            LaneBlocks::shared(i64::MIN as u64, &mut same_rest)
        });
        let values = out.dense::<u64>(cx.rows)?;
        let mut start = 0;
        while start < arms {
            let take = (arms - start).min(4);
            let rest = rest.take();
            macro_rules! run_chunk {
                ($n:literal) => {{
                    let mut same_vals = [[0u64; LANES]; $n];
                    let mut vals = [LaneBlocks::at(std::ptr::null(), 0); $n];
                    for (i, (v_slot, same_v)) in
                        vals.iter_mut().zip(same_vals.iter_mut()).enumerate()
                    {
                        *v_slot = compact_decimal_blocks(
                            args.get(start + i + 1)?,
                            cx.ty,
                            cx.rows,
                            same_v,
                        )?;
                    }
                    dispatch(
                        cx.tier,
                        ChooseManyLanes::<u64, $n, LANES> {
                            values,
                            rest,
                            key,
                            first_arm: start as i32,
                            values_in: vals,
                        },
                    );
                }};
            }
            match take {
                1 => run_chunk!(1),
                2 => run_chunk!(2),
                3 => run_chunk!(3),
                _ => run_chunk!(4),
            }
            start += take;
        }
        return Ok(());
    }
    if !has_compact {
        return match out.width() {
            16 => choose_of::<[u64; 2]>(cx, args, out, has_else),
            32 => choose_of::<[u64; 4]>(cx, args, out, has_else),
            width => Err(KernelError::invalid(format!(
                "no wide decimal is {width} bytes wide"
            ))),
        };
    }
    match out.width() {
        16 => choose_wide_decimal::<2>(cx, args, out, has_else),
        32 => choose_wide_decimal::<4>(cx, args, out, has_else),
        width => Err(KernelError::invalid(format!(
            "no wide decimal is {width} bytes wide"
        ))),
    }
}

fn choose_wide_decimal<const WORDS: usize>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    has_else: bool,
) -> KernelResult<()>
where
    [u64; WORDS]: WideDecimalCell<WORDS>,
{
    let arms = args.len() - 1 - has_else as usize;
    let (mut same_key, mut same_rest) = ([0i32; LANES], [[0u64; WORDS]; LANES]);
    let key = Blocks::<i32>::of(args.get(0)?, cx.rows, &mut same_key)?;
    let mut rest = Some(if has_else {
        DecimalBlocks::<WORDS>::of(args.get(arms + 1)?, cx.rows, &mut same_rest)?
    } else {
        DecimalBlocks::shared(null_value::<[u64; WORDS]>(cx.ty)?, &mut same_rest)
    });
    let values = out.dense::<[u64; WORDS]>(cx.rows)?;
    let mut start = 0;
    while start < arms {
        let take = (arms - start).min(4);
        let rest = rest.take();
        macro_rules! run_chunk {
            ($n:literal) => {{
                let mut same_vals = [[[0u64; WORDS]; LANES]; $n];
                let mut vals = [DecimalBlocks::<WORDS>::empty(); $n];
                for (i, (v_slot, same_v)) in vals.iter_mut().zip(same_vals.iter_mut()).enumerate() {
                    *v_slot =
                        DecimalBlocks::<WORDS>::of(args.get(start + i + 1)?, cx.rows, same_v)?;
                }
                dispatch(
                    cx.tier,
                    ChooseManyDecimal::<WORDS, $n> {
                        values,
                        rest,
                        key,
                        first_arm: start as i32,
                        values_in: vals,
                    },
                );
            }};
        }
        match take {
            1 => run_chunk!(1),
            2 => run_chunk!(2),
            3 => run_chunk!(3),
            _ => run_chunk!(4),
        }
        start += take;
    }
    Ok(())
}

fn choose_of<A: Cell>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    has_else: bool,
) -> KernelResult<()> {
    let arms = args.len() - 1 - has_else as usize;
    let (mut same_key, mut same_rest) = Default::default();
    let key = Blocks::<i32>::of(args.get(0)?, cx.rows, &mut same_key)?;
    let mut rest = Some(if has_else {
        Blocks::of(args.get(arms + 1)?, cx.rows, &mut same_rest)?
    } else {
        Blocks::shared(null_value::<A>(cx.ty)?, &mut same_rest)
    });
    let values = out.dense::<A>(cx.rows)?;
    let mut start = 0;
    while start < arms {
        let take = (arms - start).min(4);
        let rest = rest.take();
        macro_rules! run_chunk {
            ($n:literal) => {{
                let mut same_vals = [[A::default(); LANES]; $n];
                let mut vals = [Blocks::at(std::ptr::null(), 0); $n];
                for (i, (v_slot, same_v)) in vals.iter_mut().zip(same_vals.iter_mut()).enumerate() {
                    *v_slot = Blocks::of(args.get(start + i + 1)?, cx.rows, same_v)?;
                }
                dispatch(
                    cx.tier,
                    ChooseMany::<A, $n> {
                        values,
                        rest,
                        key,
                        first_arm: start as i32,
                        values_in: vals,
                    },
                );
            }};
        }
        match take {
            1 => run_chunk!(1),
            2 => run_chunk!(2),
            3 => run_chunk!(3),
            _ => run_chunk!(4),
        }
        start += take;
    }
    Ok(())
}

/// The first value that is present, as
/// [`split_present`](crate::kernel::expr::rows::split_present) tests it, else
/// the last. Past two values, a FLOAT or DOUBLE that is not finite reads as
/// NULL in the last too.
pub fn coalesce(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    if matches!(cx.ty.tag(), tag::DECIMAL128 | tag::DECIMAL256) {
        return coalesce_decimal(cx, args, out);
    }
    macro_rules! by_null_lanes {
        ($t:ty, $w:literal) => {{
            let null = Simd::<$t, $w>::splat(null_value::<$t>(cx.ty)?);
            coalesce_lanes::<$t, _, $w>(
                cx,
                args,
                out,
                #[inline(always)]
                move |x: Simd<$t, $w>| x.simd_ne(null),
            )
        }};
    }
    match cx.ty.tag() {
        tag::FLOAT => {
            match cx.tier.isa() {
                #[cfg(target_arch = "x86_64")]
                Isa::Avx512 => coalesce_lanes::<f32, _, 16>(
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    |x: Simd<f32, 16>| x.is_finite(),
                )?,
                _ => coalesce_lanes::<f32, _, 8>(
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    |x: Simd<f32, 8>| x.is_finite(),
                )?,
            }
            if args.len() > 2 {
                nullify_infinite(cx.tier, out, Sel::All(cx.rows), f32::NAN)?;
            }
            Ok(())
        }
        tag::DOUBLE => {
            coalesce_lanes::<f64, _, 8>(
                cx,
                args,
                out,
                #[inline(always)]
                |x: Simd<f64, 8>| x.is_finite(),
            )?;
            if args.len() > 2 {
                nullify_infinite(cx.tier, out, Sel::All(cx.rows), f64::NAN)?;
            }
            Ok(())
        }
        tag::INTERVAL => coalesce_of::<[u64; 2], _>(
            cx,
            args,
            out,
            #[inline(always)]
            |[start, _]| start.simd_ne(splat(nulls::LONG as u64)),
        ),
        _ => match (out.width(), cx.tier.isa()) {
            #[cfg(target_arch = "x86_64")]
            (1, Isa::Avx512) => by_null_lanes!(u8, 64),
            #[cfg(target_arch = "x86_64")]
            (1, Isa::Avx2) => by_null_lanes!(u8, 32),
            (1, _) => by_null_lanes!(u8, 16),
            #[cfg(target_arch = "x86_64")]
            (2, Isa::Avx512) => by_null_lanes!(u16, 32),
            (2, _) => by_null_lanes!(u16, 16),
            #[cfg(target_arch = "x86_64")]
            (4, Isa::Avx512) => by_null_lanes!(u32, 16),
            (4, _) => by_null_lanes!(u32, 8),
            (8, _) => by_null_lanes!(u64, 8),
            (16, _) => {
                let null = null_value::<[u64; 2]>(cx.ty)?.map(splat);
                coalesce_of::<[u64; 2], _>(
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |words| !equal(words, null),
                )
            }
            (32, _) => {
                let null = null_value::<[u64; 4]>(cx.ty)?.map(splat);
                coalesce_of::<[u64; 4], _>(
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |words| !equal(words, null),
                )
            }
            (width, _) => Err(KernelError::invalid(format!(
                "no value is {width} bytes wide"
            ))),
        },
    }
}

fn coalesce_lanes<A: Lane, M: MaskElement, const W: usize>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    is_present: impl Fn(Simd<A, W>) -> Mask<M, W> + Copy,
) -> KernelResult<()> {
    let last = args.len() - 1;
    let mut same_rest = [A::default(); W];
    let mut rest = Some(LaneBlocks::<A, W>::of(
        args.get(last)?,
        cx.rows,
        &mut same_rest,
    )?);
    let values = out.dense::<A>(cx.rows)?;
    let mut remaining = last;
    while remaining > 0 {
        let take = remaining.min(4);
        let start = remaining - take;
        let rest = rest.take();
        macro_rules! run_chunk {
            ($n:literal) => {{
                let mut same_vals = [[A::default(); W]; $n];
                let mut vals = [LaneBlocks::at(std::ptr::null(), 0); $n];
                for (i, (v_slot, same_v)) in vals.iter_mut().zip(same_vals.iter_mut()).enumerate() {
                    let arg = start + ($n - 1 - i);
                    *v_slot = LaneBlocks::<A, W>::of(args.get(arg)?, cx.rows, same_v)?;
                }
                dispatch(
                    cx.tier,
                    CoalesceManyLanes::<A, _, $n, W> { values, rest, values_in: vals, is_present },
                );
            }};
        }
        match take {
            1 => run_chunk!(1),
            2 => run_chunk!(2),
            3 => run_chunk!(3),
            _ => run_chunk!(4),
        }
        remaining = start;
    }
    Ok(())
}

fn coalesce_decimal(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let mut is_all_compact = out.is_compactable();
    let mut has_compact = false;
    for i in 0..args.len() {
        let v = args.get(i)?;
        has_compact |= v.is_compact();
        if is_all_compact {
            is_all_compact &= is_compact_decimal_source(v, cx.ty)?;
        }
    }
    if is_all_compact {
        out.force_compact();
        #[inline(always)]
        fn is_compact_decimal_present(x: Simd<u64, LANES>) -> Mask<i64, LANES> {
            x.simd_ne(Simd::splat(i64::MIN as u64))
        }

        let last = args.len() - 1;
        let mut same_rest = [0u64; LANES];
        let mut rest = Some(compact_decimal_blocks(
            args.get(last)?,
            cx.ty,
            cx.rows,
            &mut same_rest,
        )?);
        let values = out.dense::<u64>(cx.rows)?;
        let mut remaining = last;
        while remaining > 0 {
            let take = remaining.min(4);
            let start = remaining - take;
            let rest = rest.take();
            macro_rules! run_chunk {
                ($n:literal) => {{
                    let mut same_vals = [[0u64; LANES]; $n];
                    let mut vals = [LaneBlocks::at(std::ptr::null(), 0); $n];
                    for (i, (v_slot, same_v)) in
                        vals.iter_mut().zip(same_vals.iter_mut()).enumerate()
                    {
                        let arg = start + ($n - 1 - i);
                        *v_slot = compact_decimal_blocks(args.get(arg)?, cx.ty, cx.rows, same_v)?;
                    }
                    dispatch(
                        cx.tier,
                        CoalesceManyLanes::<u64, _, $n, LANES> {
                            values,
                            rest,
                            values_in: vals,
                            is_present: is_compact_decimal_present,
                        },
                    );
                }};
            }
            match take {
                1 => run_chunk!(1),
                2 => run_chunk!(2),
                3 => run_chunk!(3),
                _ => run_chunk!(4),
            }
            remaining = start;
        }
        return Ok(());
    }
    if !has_compact {
        return match out.width() {
            16 => {
                let null = null_value::<[u64; 2]>(cx.ty)?.map(splat);
                coalesce_of::<[u64; 2], _>(
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |words| !equal(words, null),
                )
            }
            32 => {
                let null = null_value::<[u64; 4]>(cx.ty)?.map(splat);
                coalesce_of::<[u64; 4], _>(
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |words| !equal(words, null),
                )
            }
            width => Err(KernelError::invalid(format!(
                "no wide decimal is {width} bytes wide"
            ))),
        };
    }
    match out.width() {
        16 => coalesce_wide_decimal::<2>(cx, args, out),
        32 => coalesce_wide_decimal::<4>(cx, args, out),
        width => Err(KernelError::invalid(format!(
            "no wide decimal is {width} bytes wide"
        ))),
    }
}

fn coalesce_wide_decimal<const WORDS: usize>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()>
where
    [u64; WORDS]: WideDecimalCell<WORDS>,
{
    let last = args.len() - 1;
    let mut same_rest = [[0u64; WORDS]; LANES];
    let mut rest = Some(DecimalBlocks::<WORDS>::of(
        args.get(last)?,
        cx.rows,
        &mut same_rest,
    )?);
    let values = out.dense::<[u64; WORDS]>(cx.rows)?;
    let null = null_value::<[u64; WORDS]>(cx.ty)?.map(splat);
    let mut remaining = last;
    while remaining > 0 {
        let take = remaining.min(4);
        let start = remaining - take;
        let rest = rest.take();
        macro_rules! run_chunk {
            ($n:literal) => {{
                let mut same_vals = [[[0u64; WORDS]; LANES]; $n];
                let mut vals = [DecimalBlocks::<WORDS>::empty(); $n];
                for (i, (v_slot, same_v)) in vals.iter_mut().zip(same_vals.iter_mut()).enumerate() {
                    let arg = start + ($n - 1 - i);
                    *v_slot = DecimalBlocks::<WORDS>::of(args.get(arg)?, cx.rows, same_v)?;
                }
                dispatch(
                    cx.tier,
                    CoalesceManyDecimal::<WORDS, $n> { values, rest, values_in: vals, null },
                );
            }};
        }
        match take {
            1 => run_chunk!(1),
            2 => run_chunk!(2),
            3 => run_chunk!(3),
            _ => run_chunk!(4),
        }
        remaining = start;
    }
    Ok(())
}

fn coalesce_of<A: Cell, M: MaskElement>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    is_present: impl Fn(A::Lanes) -> Mask<M, LANES> + Copy,
) -> KernelResult<()> {
    let last = args.len() - 1;
    let mut same_rest = Default::default();
    let mut rest = Some(Blocks::of(args.get(last)?, cx.rows, &mut same_rest)?);
    let values = out.dense::<A>(cx.rows)?;
    let mut remaining = last;
    while remaining > 0 {
        let take = remaining.min(4);
        let start = remaining - take;
        let rest = rest.take();
        macro_rules! run_chunk {
            ($n:literal) => {{
                let mut same_vals = [[A::default(); LANES]; $n];
                let mut vals = [Blocks::at(std::ptr::null(), 0); $n];
                for (i, (v_slot, same_v)) in vals.iter_mut().zip(same_vals.iter_mut()).enumerate() {
                    let arg = start + ($n - 1 - i);
                    *v_slot = Blocks::<A>::of(args.get(arg)?, cx.rows, same_v)?;
                }
                dispatch(
                    cx.tier,
                    CoalesceMany::<A, _, $n> { values, rest, values_in: vals, is_present },
                );
            }};
        }
        match take {
            1 => run_chunk!(1),
            2 => run_chunk!(2),
            3 => run_chunk!(3),
            _ => run_chunk!(4),
        }
        remaining = start;
    }
    Ok(())
}

/// Reads the values of an operand block by block. A value that all rows share has one
/// block, which the loop reads again and again: a test of what an operand is would take
/// a branch for each of them and each block.
#[derive(Copy, Clone)]
struct Blocks<'a, A> {
    next: *const A,
    /// The rows from a block to the next one: 0 for a shared value.
    step: usize,
    values: PhantomData<&'a [A]>,
}

impl<'a, A: Cell> Blocks<'a, A> {
    /// The operand `vector` of a batch of `rows` rows; `same` holds the block of a
    /// shared value.
    fn of(vector: &'a Vector, rows: usize, same: &'a mut [A; LANES]) -> KernelResult<Self> {
        Ok(match vector.per_row::<A>(rows)? {
            PerRow::Shared(value) => Self::shared(value, same),
            PerRow::Each(values) => Self::at(values.as_ptr(), LANES),
        })
    }

    /// The operand that holds `value` at every row.
    fn shared(value: A, same: &'a mut [A; LANES]) -> Self {
        *same = [value; LANES];
        Self::at(same.as_ptr(), 0)
    }

    #[inline(always)]
    fn at(next: *const A, step: usize) -> Self {
        Self { next, step, values: PhantomData }
    }

    /// The next [`LANES`] values.
    ///
    /// # Safety
    /// The operand has a value for each of these rows, and its memory still lives.
    #[inline(always)]
    unsafe fn load(&mut self) -> A::Lanes {
        // SAFETY: the values start at the pointer, and the next address is at most
        // their end.
        unsafe {
            let block = self.next.cast::<[A; LANES]>().read();
            self.next = self.next.add(self.step);
            A::load(&block)
        }
    }

    /// The next `rows` values, fewer than [`LANES`], and zeros.
    ///
    /// # Safety
    /// As for [`Self::load`].
    #[inline(always)]
    unsafe fn load_tail(&self, rows: usize) -> A::Lanes {
        // SAFETY: the values start at the pointer.
        A::load(&padded(unsafe {
            std::slice::from_raw_parts(self.next, rows)
        }))
    }
}

/// Fused multi-arm blend for `CASE`: evaluates `N` (1..=4) condition/value pairs in registers per
/// vector block with a single write to `values`.
struct ReplaceMany<'a, K, A, F, const N: usize> {
    values: &'a mut [A],
    rest: Option<Blocks<'a, A>>,
    keys: [Blocks<'a, K>; N],
    is_taken: F,
    values_in: [Blocks<'a, A>; N],
}

impl<K, A, M, F, const N: usize> SimdTask for ReplaceMany<'_, K, A, F, N>
where
    K: Cell,
    A: Cell,
    M: MaskElement,
    F: Fn(K::Lanes) -> Mask<M, LANES>,
{
    type Output = ();

    #[inline(always)]
    fn run<S: SimdIsa>(self, _: S) {
        let Self { values, rest, mut keys, is_taken, mut values_in } = self;
        let (blocks, tail) = (values.len() / LANES, values.len() % LANES);
        let mut slot = values.as_mut_ptr();
        let mut rest = rest.unwrap_or(Blocks::at(slot, LANES));
        for _ in 0..blocks {
            // SAFETY: the operands have the rows of `values`, whose blocks `slot`
            // visits while no reference to them is in use.
            unsafe {
                let mut acc = rest.load();
                for i in 0..N {
                    let key = keys[i].load();
                    let val = values_in[i].load();
                    acc = A::select(is_taken(key), val, acc);
                }
                slot.cast::<[A; LANES]>().write(A::store(acc));
                slot = slot.add(LANES);
            }
        }
        if tail > 0 {
            // SAFETY: as above, for the rows after the last block.
            unsafe {
                let mut acc = rest.load_tail(tail);
                for i in 0..N {
                    let key = keys[i].load_tail(tail);
                    let val = values_in[i].load_tail(tail);
                    acc = A::select(is_taken(key), val, acc);
                }
                let last = A::store(acc);
                slot.copy_from_nonoverlapping(last.as_ptr(), tail);
            }
        }
    }
}

/// Fused multi-arm blend for `CHOOSE`: loads `key` once per block and blends `N` arms in registers.
struct ChooseMany<'a, A, const N: usize> {
    values: &'a mut [A],
    rest: Option<Blocks<'a, A>>,
    key: Blocks<'a, i32>,
    first_arm: i32,
    values_in: [Blocks<'a, A>; N],
}

impl<A: Cell, const N: usize> SimdTask for ChooseMany<'_, A, N> {
    type Output = ();

    #[inline(always)]
    fn run<S: SimdIsa>(self, _: S) {
        let Self { values, rest, mut key, first_arm, mut values_in } = self;
        let (blocks, tail) = (values.len() / LANES, values.len() % LANES);
        let mut slot = values.as_mut_ptr();
        let mut rest = rest.unwrap_or(Blocks::at(slot, LANES));
        for _ in 0..blocks {
            // SAFETY: the operands have the rows of `values`, whose blocks `slot`
            // visits while no reference to them is in use.
            unsafe {
                let mut acc = rest.load();
                let k = key.load();
                for (i, values_in) in values_in.iter_mut().enumerate() {
                    let val = values_in.load();
                    acc = A::select(k.simd_eq(splat(first_arm + i as i32)), val, acc);
                }
                slot.cast::<[A; LANES]>().write(A::store(acc));
                slot = slot.add(LANES);
            }
        }
        if tail > 0 {
            // SAFETY: as above, for the rows after the last block.
            unsafe {
                let mut acc = rest.load_tail(tail);
                let k = key.load_tail(tail);
                for (i, values_in) in values_in.iter().enumerate() {
                    let val = values_in.load_tail(tail);
                    acc = A::select(k.simd_eq(splat(first_arm + i as i32)), val, acc);
                }
                let last = A::store(acc);
                slot.copy_from_nonoverlapping(last.as_ptr(), tail);
            }
        }
    }
}

/// Fused multi-arm blend for `COALESCE`: loads each arm once per block and blends `N` arms in
/// registers with a single write to `values`.
struct CoalesceMany<'a, A, F, const N: usize> {
    values: &'a mut [A],
    rest: Option<Blocks<'a, A>>,
    values_in: [Blocks<'a, A>; N],
    is_present: F,
}

impl<A, M, F, const N: usize> SimdTask for CoalesceMany<'_, A, F, N>
where
    A: Cell,
    M: MaskElement,
    F: Fn(A::Lanes) -> Mask<M, LANES>,
{
    type Output = ();

    #[inline(always)]
    fn run<S: SimdIsa>(self, _: S) {
        let Self { values, rest, mut values_in, is_present } = self;
        let (blocks, tail) = (values.len() / LANES, values.len() % LANES);
        let mut slot = values.as_mut_ptr();
        let mut rest = rest.unwrap_or(Blocks::at(slot, LANES));
        for _ in 0..blocks {
            // SAFETY: the operands have the rows of `values`, whose blocks `slot`
            // visits while no reference to them is in use.
            unsafe {
                let mut acc = rest.load();
                for values_in in &mut values_in {
                    let val = values_in.load();
                    acc = A::select(is_present(val), val, acc);
                }
                slot.cast::<[A; LANES]>().write(A::store(acc));
                slot = slot.add(LANES);
            }
        }
        if tail > 0 {
            // SAFETY: as above, for the rows after the last block.
            unsafe {
                let mut acc = rest.load_tail(tail);
                for values_in in &values_in {
                    let val = values_in.load_tail(tail);
                    acc = A::select(is_present(val), val, acc);
                }
                let last = A::store(acc);
                slot.copy_from_nonoverlapping(last.as_ptr(), tail);
            }
        }
    }
}

/// Builds compact `u64` blocks from either a compact decimal vector or a compact-fitting wide
/// decimal scalar (such as `ELSE 0`).
fn compact_decimal_blocks<'a>(
    vector: &'a Vector,
    ty: SqlType,
    rows: usize,
    same: &'a mut [u64; LANES],
) -> KernelResult<LaneBlocks<'a, u64, LANES>> {
    if vector.is_compact() {
        return LaneBlocks::<u64, LANES>::of(vector, rows, same);
    }
    let Some(val) = try_compact_decimal_scalar(vector, ty)? else {
        return Err(KernelError::invalid(
            "expected compact or compact-fitting scalar decimal",
        ));
    };
    Ok(LaneBlocks::shared(val as u64, same))
}

/// Full-width primitive lane block reader (`W` lanes per SIMD register).
#[derive(Copy, Clone)]
struct LaneBlocks<'a, A, const W: usize> {
    next: *const A,
    step: usize,
    values: PhantomData<&'a [A]>,
}

impl<'a, A: Lane, const W: usize> LaneBlocks<'a, A, W> {
    fn of(vector: &'a Vector, rows: usize, same: &'a mut [A; W]) -> KernelResult<Self> {
        Ok(match vector.per_row::<A>(rows)? {
            PerRow::Shared(value) => Self::shared(value, same),
            PerRow::Each(values) => Self::at(values.as_ptr(), W),
        })
    }

    fn shared(value: A, same: &'a mut [A; W]) -> Self {
        *same = [value; W];
        Self::at(same.as_ptr(), 0)
    }

    #[inline(always)]
    fn at(next: *const A, step: usize) -> Self {
        Self { next, step, values: PhantomData }
    }

    #[inline(always)]
    unsafe fn load(&mut self) -> Simd<A, W> {
        // SAFETY: the operand holds at least `W` values from `self.next`.
        unsafe {
            let block = self.next.cast::<[A; W]>().read();
            self.next = self.next.add(self.step);
            Simd::from_array(block)
        }
    }

    #[inline(always)]
    unsafe fn load_tail(&self, rows: usize) -> Simd<A, W> {
        let mut block = [A::default(); W];
        // SAFETY: `self.next` holds at least `rows` readable values.
        let src = unsafe { std::slice::from_raw_parts(self.next, rows) };
        block[..rows].copy_from_slice(src);
        Simd::from_array(block)
    }
}

/// Fused multi-arm blend for primitive `CASE` at full SIMD width `W` (64x u8, 32x u16, 16x u32,
/// 8x u64).
struct ReplaceManyLanes<'a, A, const N: usize, const W: usize> {
    values: &'a mut [A],
    rest: Option<LaneBlocks<'a, A, W>>,
    keys: [LaneBlocks<'a, u8, W>; N],
    values_in: [LaneBlocks<'a, A, W>; N],
}

impl<A: Lane, const N: usize, const W: usize> SimdTask for ReplaceManyLanes<'_, A, N, W> {
    type Output = ();

    #[inline(always)]
    fn run<S: SimdIsa>(self, _: S) {
        let Self { values, rest, mut keys, mut values_in } = self;
        let (blocks, tail) = (values.len() / W, values.len() % W);
        let mut slot = values.as_mut_ptr();
        let mut rest = rest.unwrap_or(LaneBlocks::at(slot, W));
        let one = Simd::<u8, W>::splat(1);
        for _ in 0..blocks {
            // SAFETY: operands cover `values`, and `slot` visits disjoint blocks.
            unsafe {
                let mut acc = rest.load();
                for i in 0..N {
                    let mask = keys[i].load().simd_eq(one).cast::<A::Mask>();
                    let val = values_in[i].load();
                    acc = mask.select(val, acc);
                }
                slot.cast::<[A; W]>().write(acc.to_array());
                slot = slot.add(W);
            }
        }
        if tail > 0 {
            // SAFETY: trailing `tail < W` elements are readable and writable.
            unsafe {
                let mut acc = rest.load_tail(tail);
                for i in 0..N {
                    let mask = keys[i].load_tail(tail).simd_eq(one).cast::<A::Mask>();
                    let val = values_in[i].load_tail(tail);
                    acc = mask.select(val, acc);
                }
                let last = acc.to_array();
                slot.copy_from_nonoverlapping(last.as_ptr(), tail);
            }
        }
    }
}

/// Fused multi-arm blend for primitive `CHOOSE` at width `W` (16x u8/u16/u32, 8x u64).
struct ChooseManyLanes<'a, A, const N: usize, const W: usize> {
    values: &'a mut [A],
    rest: Option<LaneBlocks<'a, A, W>>,
    key: LaneBlocks<'a, i32, W>,
    first_arm: i32,
    values_in: [LaneBlocks<'a, A, W>; N],
}

impl<A: Lane, const N: usize, const W: usize> SimdTask for ChooseManyLanes<'_, A, N, W> {
    type Output = ();

    #[inline(always)]
    fn run<S: SimdIsa>(self, _: S) {
        let Self { values, rest, mut key, first_arm, mut values_in } = self;
        let (blocks, tail) = (values.len() / W, values.len() % W);
        let mut slot = values.as_mut_ptr();
        let mut rest = rest.unwrap_or(LaneBlocks::at(slot, W));
        for _ in 0..blocks {
            // SAFETY: operands cover `values`, and `slot` visits disjoint blocks.
            unsafe {
                let mut acc = rest.load();
                let k = key.load();
                for (i, values_in) in values_in.iter_mut().enumerate() {
                    let mask = k
                        .simd_eq(Simd::<i32, W>::splat(first_arm + i as i32))
                        .cast::<A::Mask>();
                    let val = values_in.load();
                    acc = mask.select(val, acc);
                }
                slot.cast::<[A; W]>().write(acc.to_array());
                slot = slot.add(W);
            }
        }
        if tail > 0 {
            // SAFETY: trailing `tail < W` elements are readable and writable.
            unsafe {
                let mut acc = rest.load_tail(tail);
                let k = key.load_tail(tail);
                for (i, values_in) in values_in.iter_mut().enumerate() {
                    let mask = k
                        .simd_eq(Simd::<i32, W>::splat(first_arm + i as i32))
                        .cast::<A::Mask>();
                    let val = values_in.load_tail(tail);
                    acc = mask.select(val, acc);
                }
                let last = acc.to_array();
                slot.copy_from_nonoverlapping(last.as_ptr(), tail);
            }
        }
    }
}

/// Fused multi-arm blend for primitive `COALESCE` at full SIMD width `W`.
struct CoalesceManyLanes<'a, A, F, const N: usize, const W: usize> {
    values: &'a mut [A],
    rest: Option<LaneBlocks<'a, A, W>>,
    values_in: [LaneBlocks<'a, A, W>; N],
    is_present: F,
}

impl<A, M, F, const N: usize, const W: usize> SimdTask for CoalesceManyLanes<'_, A, F, N, W>
where
    A: Lane,
    M: MaskElement,
    F: Fn(Simd<A, W>) -> Mask<M, W>,
{
    type Output = ();

    #[inline(always)]
    fn run<S: SimdIsa>(self, _: S) {
        let Self { values, rest, mut values_in, is_present } = self;
        let (blocks, tail) = (values.len() / W, values.len() % W);
        let mut slot = values.as_mut_ptr();
        let mut rest = rest.unwrap_or(LaneBlocks::at(slot, W));
        for _ in 0..blocks {
            // SAFETY: operands cover `values`, and `slot` visits disjoint blocks.
            unsafe {
                let mut acc = rest.load();
                for values_in in &mut values_in {
                    let val = values_in.load();
                    acc = is_present(val).cast::<A::Mask>().select(val, acc);
                }
                slot.cast::<[A; W]>().write(acc.to_array());
                slot = slot.add(W);
            }
        }
        if tail > 0 {
            // SAFETY: trailing `tail < W` elements are readable and writable.
            unsafe {
                let mut acc = rest.load_tail(tail);
                for values_in in &values_in {
                    let val = values_in.load_tail(tail);
                    acc = is_present(val).cast::<A::Mask>().select(val, acc);
                }
                let last = acc.to_array();
                slot.copy_from_nonoverlapping(last.as_ptr(), tail);
            }
        }
    }
}

/// Wide decimal cell (`[u64; 2]` for `DECIMAL128`, `[u64; 4]` for `DECIMAL256`) supporting
/// on-the-fly widening from compact 64-bit decimal lanes without temporary buffers.
trait WideDecimalCell<const WORDS: usize>: Cell<Lanes = Words<WORDS>> {
    fn widen_scalar(value: i64) -> Self;
    fn widen_lanes(compact: V<i64>) -> Words<WORDS>;
}

impl WideDecimalCell<2> for [u64; 2] {
    #[inline(always)]
    fn widen_scalar(value: i64) -> Self {
        widen_compact_128(value)
    }

    #[inline(always)]
    fn widen_lanes(compact: V<i64>) -> Words<2> {
        let is_null = compact.simd_eq(splat(i64::MIN));
        let sign = (compact >> splat(63)).cast::<u64>();
        let hi = is_null.select(splat(i64::MIN as u64), sign);
        let lo = is_null.select(splat(0u64), compact.cast::<u64>());
        [hi, lo]
    }
}

impl WideDecimalCell<4> for [u64; 4] {
    #[inline(always)]
    fn widen_scalar(value: i64) -> Self {
        widen_compact_256(value)
    }

    #[inline(always)]
    fn widen_lanes(compact: V<i64>) -> Words<4> {
        let is_null = compact.simd_eq(splat(i64::MIN));
        let sign = (compact >> splat(63)).cast::<u64>();
        let hi = is_null.select(splat(i64::MIN as u64), sign);
        let mid = is_null.select(splat(0u64), sign);
        let lo = is_null.select(splat(0u64), compact.cast::<u64>());
        [hi, mid, mid, lo]
    }
}

/// Block reader for a wide decimal operand that may be stored either wide (`[u64; WORDS]`) or
/// compact (`i64`, widened on the fly into `Words<WORDS>`).
#[derive(Copy, Clone)]
enum DecimalBlocks<'a, const WORDS: usize> {
    Wide(Blocks<'a, [u64; WORDS]>),
    Compact(Blocks<'a, i64>),
}

impl<'a, const WORDS: usize> DecimalBlocks<'a, WORDS>
where
    [u64; WORDS]: WideDecimalCell<WORDS>,
{
    fn empty() -> Self {
        Self::Wide(Blocks::at(std::ptr::null(), 0))
    }

    fn shared(value: [u64; WORDS], same: &'a mut [[u64; WORDS]; LANES]) -> Self {
        Self::Wide(Blocks::shared(value, same))
    }

    fn of(
        vector: &'a Vector,
        rows: usize,
        same: &'a mut [[u64; WORDS]; LANES],
    ) -> KernelResult<Self> {
        if vector.is_compact() {
            match vector.per_row::<i64>(rows)? {
                PerRow::Shared(v) => Ok(Self::Wide(Blocks::shared(
                    <[u64; WORDS]>::widen_scalar(v),
                    same,
                ))),
                PerRow::Each(values) => Ok(Self::Compact(Blocks::at(values.as_ptr(), LANES))),
            }
        } else {
            Ok(Self::Wide(Blocks::of(vector, rows, same)?))
        }
    }

    #[inline(always)]
    unsafe fn load(&mut self) -> Words<WORDS> {
        match self {
            // SAFETY: forwarded to caller.
            Self::Wide(b) => unsafe { b.load() },
            // SAFETY: forwarded to caller.
            Self::Compact(b) => <[u64; WORDS]>::widen_lanes(unsafe { b.load() }),
        }
    }

    #[inline(always)]
    unsafe fn load_tail(&self, rows: usize) -> Words<WORDS> {
        match self {
            // SAFETY: forwarded to caller.
            Self::Wide(b) => unsafe { b.load_tail(rows) },
            // SAFETY: forwarded to caller.
            Self::Compact(b) => <[u64; WORDS]>::widen_lanes(unsafe { b.load_tail(rows) }),
        }
    }
}

struct ReplaceManyDecimal<'a, const WORDS: usize, const N: usize> {
    values: &'a mut [[u64; WORDS]],
    rest: Option<DecimalBlocks<'a, WORDS>>,
    keys: [Blocks<'a, u8>; N],
    values_in: [DecimalBlocks<'a, WORDS>; N],
}

impl<const WORDS: usize, const N: usize> SimdTask for ReplaceManyDecimal<'_, WORDS, N>
where
    [u64; WORDS]: WideDecimalCell<WORDS>,
{
    type Output = ();

    #[inline(always)]
    fn run<S: SimdIsa>(self, _: S) {
        let Self { values, rest, mut keys, mut values_in } = self;
        let (blocks, tail) = (values.len() / LANES, values.len() % LANES);
        let mut slot = values.as_mut_ptr();
        let mut rest = rest.unwrap_or(DecimalBlocks::Wide(Blocks::at(slot, LANES)));
        for _ in 0..blocks {
            // SAFETY: operands cover `values`, and `slot` visits disjoint blocks.
            unsafe {
                let mut acc = rest.load();
                for i in 0..N {
                    let key = keys[i].load();
                    let val = values_in[i].load();
                    acc = <[u64; WORDS]>::select(is_true(key), val, acc);
                }
                slot.cast::<[[u64; WORDS]; LANES]>()
                    .write(<[u64; WORDS]>::store(acc));
                slot = slot.add(LANES);
            }
        }
        if tail > 0 {
            // SAFETY: trailing `tail < LANES` elements are readable and writable.
            unsafe {
                let mut acc = rest.load_tail(tail);
                for i in 0..N {
                    let key = keys[i].load_tail(tail);
                    let val = values_in[i].load_tail(tail);
                    acc = <[u64; WORDS]>::select(is_true(key), val, acc);
                }
                let last = <[u64; WORDS]>::store(acc);
                slot.copy_from_nonoverlapping(last.as_ptr(), tail);
            }
        }
    }
}

struct ChooseManyDecimal<'a, const WORDS: usize, const N: usize> {
    values: &'a mut [[u64; WORDS]],
    rest: Option<DecimalBlocks<'a, WORDS>>,
    key: Blocks<'a, i32>,
    first_arm: i32,
    values_in: [DecimalBlocks<'a, WORDS>; N],
}

impl<const WORDS: usize, const N: usize> SimdTask for ChooseManyDecimal<'_, WORDS, N>
where
    [u64; WORDS]: WideDecimalCell<WORDS>,
{
    type Output = ();

    #[inline(always)]
    fn run<S: SimdIsa>(self, _: S) {
        let Self { values, rest, mut key, first_arm, mut values_in } = self;
        let (blocks, tail) = (values.len() / LANES, values.len() % LANES);
        let mut slot = values.as_mut_ptr();
        let mut rest = rest.unwrap_or(DecimalBlocks::Wide(Blocks::at(slot, LANES)));
        for _ in 0..blocks {
            // SAFETY: operands cover `values`, and `slot` visits disjoint blocks.
            unsafe {
                let mut acc = rest.load();
                let k = key.load();
                for (i, values_in) in values_in.iter_mut().enumerate() {
                    let val = values_in.load();
                    acc = <[u64; WORDS]>::select(k.simd_eq(splat(first_arm + i as i32)), val, acc);
                }
                slot.cast::<[[u64; WORDS]; LANES]>()
                    .write(<[u64; WORDS]>::store(acc));
                slot = slot.add(LANES);
            }
        }
        if tail > 0 {
            // SAFETY: trailing `tail < LANES` elements are readable and writable.
            unsafe {
                let mut acc = rest.load_tail(tail);
                let k = key.load_tail(tail);
                for (i, values_in) in values_in.iter_mut().enumerate() {
                    let val = values_in.load_tail(tail);
                    acc = <[u64; WORDS]>::select(k.simd_eq(splat(first_arm + i as i32)), val, acc);
                }
                let last = <[u64; WORDS]>::store(acc);
                slot.copy_from_nonoverlapping(last.as_ptr(), tail);
            }
        }
    }
}

struct CoalesceManyDecimal<'a, const WORDS: usize, const N: usize> {
    values: &'a mut [[u64; WORDS]],
    rest: Option<DecimalBlocks<'a, WORDS>>,
    values_in: [DecimalBlocks<'a, WORDS>; N],
    null: Words<WORDS>,
}

impl<const WORDS: usize, const N: usize> SimdTask for CoalesceManyDecimal<'_, WORDS, N>
where
    [u64; WORDS]: WideDecimalCell<WORDS>,
{
    type Output = ();

    #[inline(always)]
    fn run<S: SimdIsa>(self, _: S) {
        let Self { values, rest, mut values_in, null } = self;
        let (blocks, tail) = (values.len() / LANES, values.len() % LANES);
        let mut slot = values.as_mut_ptr();
        let mut rest = rest.unwrap_or(DecimalBlocks::Wide(Blocks::at(slot, LANES)));
        for _ in 0..blocks {
            // SAFETY: operands cover `values`, and `slot` visits disjoint blocks.
            unsafe {
                let mut acc = rest.load();
                for values_in in &mut values_in {
                    let val = values_in.load();
                    acc = <[u64; WORDS]>::select(!equal(val, null), val, acc);
                }
                slot.cast::<[[u64; WORDS]; LANES]>()
                    .write(<[u64; WORDS]>::store(acc));
                slot = slot.add(LANES);
            }
        }
        if tail > 0 {
            // SAFETY: trailing `tail < LANES` elements are readable and writable.
            unsafe {
                let mut acc = rest.load_tail(tail);
                for values_in in &values_in {
                    let val = values_in.load_tail(tail);
                    acc = <[u64; WORDS]>::select(!equal(val, null), val, acc);
                }
                let last = <[u64; WORDS]>::store(acc);
                slot.copy_from_nonoverlapping(last.as_ptr(), tail);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::tests::{fixed, state_on, tiers, values, Writer};
    use crate::kernel::expr::types::{nulls, SqlType};

    #[test]
    fn fused_blend_case_choose_coalesce_1_to_6_arms() {
        let tas = TestAllocatorState::new();
        let rows = 37usize; // intentionally non-multiple of SIMD LANES
        let keys: Vec<i32> = (0..rows).map(|r| (r as i32) % 8 - 1).collect();
        let conds: Vec<Vec<u8>> = (0..6)
            .map(|arm| {
                (0..rows)
                    .map(|r| ((r % 7 == arm) || (arm == 5 && r % 13 == 0)) as u8)
                    .collect()
            })
            .collect();
        let arm_vals: Vec<Vec<i64>> = (0..7)
            .map(|arm| {
                (0..rows)
                    .map(|r| {
                        if (r + arm) % 5 == 0 {
                            nulls::LONG
                        } else {
                            (arm as i64 + 1) * 1000 + r as i64
                        }
                    })
                    .collect()
            })
            .collect();

        // 1. CASE with 1..=6 arms (with and without ELSE)
        for arms in 1..=6 {
            for has_else in [false, true] {
                let mut w = Writer::default();
                let mut args = Vec::new();
                let mut descs = Vec::new();
                for arm in 0..arms {
                    let c = w.column(descs.len() as u32, SqlType::BOOLEAN);
                    descs.push(fixed(SqlType::BOOLEAN, &conds[arm]));
                    let v = w.column(descs.len() as u32, SqlType::LONG);
                    descs.push(fixed(SqlType::LONG, &arm_vals[arm]));
                    args.push(c);
                    args.push(v);
                }
                if has_else {
                    let e = w.column(descs.len() as u32, SqlType::LONG);
                    descs.push(fixed(SqlType::LONG, &arm_vals[6]));
                    args.push(e);
                }
                let root = w.call("CASE", SqlType::LONG, &args);
                w.root(root);
                for tier in tiers() {
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    unsafe { st.evaluate(&descs, rows) }.unwrap();
                    let out = values::<i64>(&st.outputs()[0], rows);
                    for row in 0..rows {
                        let mut exp = if has_else {
                            arm_vals[6][row]
                        } else {
                            nulls::LONG
                        };
                        for arm in 0..arms {
                            if conds[arm][row] != 0 {
                                exp = arm_vals[arm][row];
                                break;
                            }
                        }
                        assert_eq!(
                            out[row], exp,
                            "CASE arms={arms} else={has_else} row={row} tier={tier:?}"
                        );
                    }
                }
            }
        }

        // 2. CHOOSE with 1..=6 arms (with and without ELSE)
        for arms in 1..=6 {
            for has_else in [false, true] {
                let mut w = Writer::default();
                let mut descs = vec![fixed(SqlType::INT, &keys)];
                let mut args = vec![w.column(0, SqlType::INT)];
                for vals in arm_vals.iter().take(arms) {
                    let v = w.column(descs.len() as u32, SqlType::LONG);
                    descs.push(fixed(SqlType::LONG, vals));
                    args.push(v);
                }
                if has_else {
                    let e = w.column(descs.len() as u32, SqlType::LONG);
                    descs.push(fixed(SqlType::LONG, &arm_vals[6]));
                    args.push(e);
                }
                let root = w.instr("CHOOSE", 0, SqlType::LONG, &args, &[has_else as i64]);
                w.root(root);
                for tier in tiers() {
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    unsafe { st.evaluate(&descs, rows) }.unwrap();
                    let out = values::<i64>(&st.outputs()[0], rows);
                    for row in 0..rows {
                        let k = keys[row];
                        let exp = if k >= 0 && (k as usize) < arms {
                            arm_vals[k as usize][row]
                        } else if has_else {
                            arm_vals[6][row]
                        } else {
                            nulls::LONG
                        };
                        assert_eq!(
                            out[row], exp,
                            "CHOOSE arms={arms} else={has_else} row={row} tier={tier:?}"
                        );
                    }
                }
            }
        }

        // 3. COALESCE with 2..=7 args
        for count in 2..=7 {
            let mut w = Writer::default();
            let mut descs = Vec::new();
            let mut args = Vec::new();
            for vals in arm_vals.iter().take(count) {
                let v = w.column(descs.len() as u32, SqlType::LONG);
                descs.push(fixed(SqlType::LONG, vals));
                args.push(v);
            }
            let root = w.call("COALESCE", SqlType::LONG, &args);
            w.root(root);
            for tier in tiers() {
                let mut st = state_on(&w, tier, &tas);
                st.open().unwrap();
                unsafe { st.evaluate(&descs, rows) }.unwrap();
                let out = values::<i64>(&st.outputs()[0], rows);
                for row in 0..rows {
                    let mut exp = arm_vals[count - 1][row];
                    for vals in arm_vals.iter().take(count - 1) {
                        if vals[row] != nulls::LONG {
                            exp = vals[row];
                            break;
                        }
                    }
                    assert_eq!(
                        out[row], exp,
                        "COALESCE count={count} row={row} tier={tier:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn full_width_case_choose_coalesce_1_2_4_byte() {
        let tas = TestAllocatorState::new();
        let row_counts = [0usize, 1, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 131];

        for &rows in &row_counts {
            let conds: Vec<Vec<u8>> = (0..5)
                .map(|arm| (0..rows).map(|r| ((r + arm) % 6 == 0) as u8).collect())
                .collect();
            let keys: Vec<i32> = (0..rows).map(|r| (r as i32) % 7 - 1).collect();

            // 1-byte (BYTE / BOOLEAN), 2-byte (SHORT), 4-byte (INT) CASE & CHOOSE
            let b_arms: Vec<Vec<i8>> = (0..6)
                .map(|a| (0..rows).map(|r| (r * 3 + a * 17) as i8).collect())
                .collect();
            let s_arms: Vec<Vec<i16>> = (0..6)
                .map(|a| {
                    (0..rows)
                        .map(|r| (r as i32 * 7 + a * 100 - 300) as i16)
                        .collect()
                })
                .collect();
            let i_arms: Vec<Vec<i32>> = (0..6)
                .map(|a| {
                    (0..rows)
                        .map(|r| {
                            if (r + a) % 5 == 0 {
                                nulls::INT
                            } else {
                                (a as i32 + 1) * 10_000 + r as i32
                            }
                        })
                        .collect()
                })
                .collect();

            for tier in tiers() {
                // CASE on BYTE (W=64)
                {
                    let mut w = Writer::default();
                    let mut descs = Vec::new();
                    let mut args = Vec::new();
                    for a in 0..5 {
                        let c = w.column(descs.len() as u32, SqlType::BOOLEAN);
                        descs.push(fixed(SqlType::BOOLEAN, &conds[a]));
                        let v = w.column(descs.len() as u32, SqlType::BYTE);
                        descs.push(fixed(SqlType::BYTE, &b_arms[a]));
                        args.push(c);
                        args.push(v);
                    }
                    let e = w.column(descs.len() as u32, SqlType::BYTE);
                    descs.push(fixed(SqlType::BYTE, &b_arms[5]));
                    args.push(e);
                    let root = w.call("CASE", SqlType::BYTE, &args);
                    w.root(root);
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    unsafe { st.evaluate(&descs, rows) }.unwrap();
                    let out = values::<i8>(&st.outputs()[0], rows);
                    for r in 0..rows {
                        let mut exp = b_arms[5][r];
                        for a in 0..5 {
                            if conds[a][r] == 1 {
                                exp = b_arms[a][r];
                                break;
                            }
                        }
                        assert_eq!(out[r], exp, "BYTE CASE rows={rows} r={r} tier={tier:?}");
                    }
                }

                // CASE on SHORT (W=32)
                {
                    let mut w = Writer::default();
                    let mut descs = Vec::new();
                    let mut args = Vec::new();
                    for a in 0..5 {
                        let c = w.column(descs.len() as u32, SqlType::BOOLEAN);
                        descs.push(fixed(SqlType::BOOLEAN, &conds[a]));
                        let v = w.column(descs.len() as u32, SqlType::SHORT);
                        descs.push(fixed(SqlType::SHORT, &s_arms[a]));
                        args.push(c);
                        args.push(v);
                    }
                    let e = w.column(descs.len() as u32, SqlType::SHORT);
                    descs.push(fixed(SqlType::SHORT, &s_arms[5]));
                    args.push(e);
                    let root = w.call("CASE", SqlType::SHORT, &args);
                    w.root(root);
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    unsafe { st.evaluate(&descs, rows) }.unwrap();
                    let out = values::<i16>(&st.outputs()[0], rows);
                    for r in 0..rows {
                        let mut exp = s_arms[5][r];
                        for a in 0..5 {
                            if conds[a][r] == 1 {
                                exp = s_arms[a][r];
                                break;
                            }
                        }
                        assert_eq!(out[r], exp, "SHORT CASE rows={rows} r={r} tier={tier:?}");
                    }
                }

                // CASE + CHOOSE + COALESCE on INT (W=16)
                {
                    let mut w = Writer::default();
                    let mut descs = vec![fixed(SqlType::INT, &keys)];
                    let mut c_args = vec![w.column(0, SqlType::INT)];
                    let mut co_args = Vec::new();
                    for vals in i_arms.iter().take(5) {
                        let col_idx = descs.len() as u32;
                        descs.push(fixed(SqlType::INT, vals));
                        c_args.push(w.column(col_idx, SqlType::INT));
                        co_args.push(w.column(col_idx, SqlType::INT));
                    }
                    let choose = w.instr("CHOOSE", 0, SqlType::INT, &c_args, &[0]);
                    let coal = w.call("COALESCE", SqlType::INT, &co_args);
                    w.root(choose);
                    w.root(coal);
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    unsafe { st.evaluate(&descs, rows) }.unwrap();
                    let out_ch = values::<i32>(&st.outputs()[0], rows);
                    let out_co = values::<i32>(&st.outputs()[1], rows);
                    for r in 0..rows {
                        let k = keys[r];
                        let exp_ch = if (0..5).contains(&k) {
                            i_arms[k as usize][r]
                        } else {
                            nulls::INT
                        };
                        assert_eq!(out_ch[r], exp_ch, "INT CHOOSE rows={rows} r={r}");
                        let mut exp_co = i_arms[4][r];
                        for vals in i_arms.iter().take(4) {
                            if vals[r] != nulls::INT {
                                exp_co = vals[r];
                                break;
                            }
                        }
                        assert_eq!(out_co[r], exp_co, "INT COALESCE rows={rows} r={r}");
                    }
                }

                // CHOOSE on BYTE (W=64) and SHORT (W=32)
                for has_else in [false, true] {
                    let mut w = Writer::default();
                    let mut descs = vec![fixed(SqlType::INT, &keys)];
                    let mut b_c_args = vec![w.column(0, SqlType::INT)];
                    let mut s_c_args = vec![w.column(0, SqlType::INT)];
                    let arm_count = if has_else { 6 } else { 5 };
                    for a in 0..arm_count {
                        let bi = descs.len() as u32;
                        descs.push(fixed(SqlType::BYTE, &b_arms[a]));
                        b_c_args.push(w.column(bi, SqlType::BYTE));
                        let si = descs.len() as u32;
                        descs.push(fixed(SqlType::SHORT, &s_arms[a]));
                        s_c_args.push(w.column(si, SqlType::SHORT));
                    }
                    let ch_b = w.instr("CHOOSE", 0, SqlType::BYTE, &b_c_args, &[has_else as i64]);
                    let ch_s = w.instr("CHOOSE", 0, SqlType::SHORT, &s_c_args, &[has_else as i64]);
                    w.root(ch_b);
                    w.root(ch_s);
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    unsafe { st.evaluate(&descs, rows) }.unwrap();
                    let out_b = values::<i8>(&st.outputs()[0], rows);
                    let out_s = values::<i16>(&st.outputs()[1], rows);
                    for r in 0..rows {
                        let k = keys[r];
                        let exp_b = if (0..5).contains(&k) {
                            b_arms[k as usize][r]
                        } else if has_else {
                            b_arms[5][r]
                        } else {
                            0
                        };
                        let exp_s = if (0..5).contains(&k) {
                            s_arms[k as usize][r]
                        } else if has_else {
                            s_arms[5][r]
                        } else {
                            0
                        };
                        assert_eq!(
                            out_b[r], exp_b,
                            "BYTE CHOOSE rows={rows} r={r} tier={tier:?}"
                        );
                        assert_eq!(
                            out_s[r], exp_s,
                            "SHORT CHOOSE rows={rows} r={r} tier={tier:?}"
                        );
                    }
                }

                // COALESCE on DECIMAL8 (W=64) and DECIMAL16 (W=32)
                {
                    let d8_ty = SqlType::decimal(2, 1);
                    let d16_ty = SqlType::decimal(4, 2);
                    let d8_arms: Vec<Vec<i8>> = (0..4)
                        .map(|a| {
                            (0..rows)
                                .map(|r| {
                                    if (r + a) % 3 == 0 {
                                        i8::MIN
                                    } else {
                                        (a as i8 + 1) * 10 + (r % 9) as i8
                                    }
                                })
                                .collect()
                        })
                        .collect();
                    let d16_arms: Vec<Vec<i16>> = (0..4)
                        .map(|a| {
                            (0..rows)
                                .map(|r| {
                                    if (r + a) % 3 == 0 {
                                        i16::MIN
                                    } else {
                                        (a as i16 + 1) * 100 + (r % 90) as i16
                                    }
                                })
                                .collect()
                        })
                        .collect();
                    let mut w = Writer::default();
                    let mut descs = Vec::new();
                    let mut d8_args = Vec::new();
                    let mut d16_args = Vec::new();
                    for a in 0..4 {
                        let i8_idx = descs.len() as u32;
                        descs.push(fixed(d8_ty, &d8_arms[a]));
                        d8_args.push(w.column(i8_idx, d8_ty));
                        let i16_idx = descs.len() as u32;
                        descs.push(fixed(d16_ty, &d16_arms[a]));
                        d16_args.push(w.column(i16_idx, d16_ty));
                    }
                    let c8 = w.call("COALESCE", d8_ty, &d8_args);
                    let c16 = w.call("COALESCE", d16_ty, &d16_args);
                    w.root(c8);
                    w.root(c16);
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    unsafe { st.evaluate(&descs, rows) }.unwrap();
                    let out8 = values::<i8>(&st.outputs()[0], rows);
                    let out16 = values::<i16>(&st.outputs()[1], rows);
                    for r in 0..rows {
                        let mut exp8 = d8_arms[3][r];
                        for arm in d8_arms.iter().take(3) {
                            if arm[r] != i8::MIN {
                                exp8 = arm[r];
                                break;
                            }
                        }
                        let mut exp16 = d16_arms[3][r];
                        for arm in d16_arms.iter().take(3) {
                            if arm[r] != i16::MIN {
                                exp16 = arm[r];
                                break;
                            }
                        }
                        assert_eq!(out8[r], exp8, "DECIMAL8 COALESCE rows={rows} r={r}");
                        assert_eq!(out16[r], exp16, "DECIMAL16 COALESCE rows={rows} r={r}");
                    }
                }

                // COALESCE on FLOAT (W=16) and DOUBLE (W=8) with NaN / +/-Inf / -0.0 (2-arg & 3-arg)
                {
                    let f_vals = [
                        f32::NAN,
                        f32::INFINITY,
                        f32::NEG_INFINITY,
                        -0.0f32,
                        0.0,
                        1.5,
                        f32::from_bits(0x7FC0_0123),
                    ];
                    let d_vals = [
                        f64::NAN,
                        f64::INFINITY,
                        f64::NEG_INFINITY,
                        -0.0f64,
                        0.0,
                        2.5,
                        f64::from_bits(0x7FF8_0000_0000_0123),
                    ];
                    let f_arms: Vec<Vec<f32>> = (0..3)
                        .map(|a| {
                            (0..rows)
                                .map(|r| f_vals[(r + a * 2) % f_vals.len()])
                                .collect()
                        })
                        .collect();
                    let d_arms: Vec<Vec<f64>> = (0..3)
                        .map(|a| {
                            (0..rows)
                                .map(|r| d_vals[(r + a * 2) % d_vals.len()])
                                .collect()
                        })
                        .collect();
                    for count in [2usize, 3] {
                        let mut w = Writer::default();
                        let mut descs = Vec::new();
                        let mut f_args = Vec::new();
                        let mut d_args = Vec::new();
                        for a in 0..count {
                            let fi = descs.len() as u32;
                            descs.push(fixed(SqlType::FLOAT, &f_arms[a]));
                            f_args.push(w.column(fi, SqlType::FLOAT));
                            let di = descs.len() as u32;
                            descs.push(fixed(SqlType::DOUBLE, &d_arms[a]));
                            d_args.push(w.column(di, SqlType::DOUBLE));
                        }
                        let cf = w.call("COALESCE", SqlType::FLOAT, &f_args);
                        let cd = w.call("COALESCE", SqlType::DOUBLE, &d_args);
                        w.root(cf);
                        w.root(cd);
                        let mut st = state_on(&w, tier, &tas);
                        st.open().unwrap();
                        unsafe { st.evaluate(&descs, rows) }.unwrap();
                        let out_f = values::<f32>(&st.outputs()[0], rows);
                        let out_d = values::<f64>(&st.outputs()[1], rows);
                        for r in 0..rows {
                            let mut exp_f = f_arms[count - 1][r];
                            for arm in f_arms.iter().take(count - 1) {
                                if arm[r].is_finite() {
                                    exp_f = arm[r];
                                    break;
                                }
                            }
                            if count > 2 && !exp_f.is_finite() {
                                exp_f = f32::NAN;
                            }
                            if exp_f.is_nan() {
                                assert!(out_f[r].is_nan(), "FLOAT COALESCE count={count} r={r}");
                            } else {
                                assert_eq!(
                                    out_f[r].to_bits(),
                                    exp_f.to_bits(),
                                    "FLOAT COALESCE count={count} r={r} tier={tier:?}"
                                );
                            }
                            let mut exp_d = d_arms[count - 1][r];
                            for arm in d_arms.iter().take(count - 1) {
                                if arm[r].is_finite() {
                                    exp_d = arm[r];
                                    break;
                                }
                            }
                            if count > 2 && !exp_d.is_finite() {
                                exp_d = f64::NAN;
                            }
                            if exp_d.is_nan() {
                                assert!(out_d[r].is_nan(), "DOUBLE COALESCE count={count} r={r}");
                            } else {
                                assert_eq!(
                                    out_d[r].to_bits(),
                                    exp_d.to_bits(),
                                    "DOUBLE COALESCE count={count} r={r} tier={tier:?}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}
