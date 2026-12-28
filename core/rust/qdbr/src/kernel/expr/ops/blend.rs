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
use std::simd::num::SimdFloat;
use std::simd::{Mask, MaskElement};

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::blocks::{equal, padded, Cell};
use crate::kernel::expr::ops::kernels::{is_true, splat, LANES, V};
use crate::kernel::expr::registry::{Args, Cx};
use crate::kernel::expr::rows::{null_value, nullify_infinite};
use crate::kernel::expr::types::{nulls, tag};
use crate::kernel::expr::vector::{PerRow, Sel, Vector};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};

/// The value of the first arm whose condition holds, else the last argument
/// when `has_else`, else NULL.
pub fn case(cx: &mut Cx, args: &Args, out: &mut Vector, has_else: bool) -> KernelResult<()> {
    match out.width() {
        1 => case_of::<u8>(cx, args, out, has_else),
        2 => case_of::<u16>(cx, args, out, has_else),
        4 => case_of::<u32>(cx, args, out, has_else),
        8 => case_of::<u64>(cx, args, out, has_else),
        16 => case_of::<[u64; 2]>(cx, args, out, has_else),
        32 => case_of::<[u64; 4]>(cx, args, out, has_else),
        width => Err(KernelError::invalid(format!(
            "no value is {width} bytes wide"
        ))),
    }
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
    match out.width() {
        1 => choose_of::<u8>(cx, args, out, has_else),
        2 => choose_of::<u16>(cx, args, out, has_else),
        4 => choose_of::<u32>(cx, args, out, has_else),
        8 => choose_of::<u64>(cx, args, out, has_else),
        16 => choose_of::<[u64; 2]>(cx, args, out, has_else),
        32 => choose_of::<[u64; 4]>(cx, args, out, has_else),
        width => Err(KernelError::invalid(format!(
            "no value is {width} bytes wide"
        ))),
    }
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
    macro_rules! by_null {
        ($t:ty) => {{
            let null = splat(null_value::<$t>(cx.ty)?);
            coalesce_of::<$t, _>(
                cx,
                args,
                out,
                #[inline(always)]
                move |x: V<$t>| x.simd_ne(null),
            )
        }};
    }
    match cx.ty.tag() {
        tag::FLOAT => {
            coalesce_of::<f32, _>(
                cx,
                args,
                out,
                #[inline(always)]
                |x: V<f32>| x.is_finite(),
            )?;
            if args.len() > 2 {
                nullify_infinite(cx.tier, out, Sel::All(cx.rows), f32::NAN)?;
            }
            Ok(())
        }
        tag::DOUBLE => {
            coalesce_of::<f64, _>(
                cx,
                args,
                out,
                #[inline(always)]
                |x: V<f64>| x.is_finite(),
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
        _ => match out.width() {
            1 => by_null!(u8),
            2 => by_null!(u16),
            4 => by_null!(u32),
            8 => by_null!(u64),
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
                "no value is {width} bytes wide"
            ))),
        },
    }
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
    fn run<S: Isa>(self, _: S) {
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
    fn run<S: Isa>(self, _: S) {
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
    fn run<S: Isa>(self, _: S) {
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
}
