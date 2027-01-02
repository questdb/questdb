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
use crate::kernel::expr::ops::kernels::{splat, Lane, LANES, V};
use crate::kernel::expr::registry::{Args, Cx};
use crate::kernel::expr::rows::{
    is_compact_decimal_source, null_value, nullify_infinite, try_compact_decimal_scalar,
    widen_compact_128, widen_compact_256,
};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Sel, Value, Vector};
#[cfg(target_arch = "x86_64")]
use crate::kernel::simd::Isa;
use crate::kernel::simd::{dispatch, Simd as SimdIsa, SimdTask};

/// Dispatches `1..=4` arms in a single register-resident SIMD pass.
macro_rules! dispatch_arm_chunk {
    ($take:expr, $body:ident) => {
        match $take {
            1 => $body!(1),
            2 => $body!(2),
            3 => $body!(3),
            _ => $body!(4),
        }
    };
}

/// Evaluates whether a wide decimal blend stays compact (`Compact`), runs purely wide (`Wide`),
/// or widens compact arms on the fly (`Mixed`).
#[derive(Copy, Clone, PartialEq, Eq)]
enum DecimalMode {
    Compact,
    Wide,
    Mixed,
}

fn decimal_mode(
    cx: &Cx,
    args: &Args,
    out: &Vector,
    indices: impl Iterator<Item = usize>,
) -> KernelResult<DecimalMode> {
    let mut is_all_compact = out.is_compactable();
    let mut has_compact = false;
    for idx in indices {
        let v = args.get(idx)?;
        has_compact |= v.is_compact();
        if is_all_compact {
            is_all_compact &= is_compact_decimal_source(v, cx.ty)?;
        }
    }
    Ok(if is_all_compact {
        DecimalMode::Compact
    } else if has_compact {
        DecimalMode::Mixed
    } else {
        DecimalMode::Wide
    })
}

/// The value of the first arm whose condition holds, else the last argument
/// when `has_else`, else NULL.
pub fn case(cx: &mut Cx, args: &Args, out: &mut Vector, has_else: bool) -> KernelResult<()> {
    if matches!(cx.ty.tag(), tag::DECIMAL128 | tag::DECIMAL256) {
        let arms = (args.len() - has_else as usize) / 2;
        let mode = decimal_mode(
            cx,
            args,
            out,
            (0..arms)
                .map(|arm| 2 * arm + 1)
                .chain(has_else.then_some(2 * arms)),
        )?;
        return match (mode, out.width()) {
            (DecimalMode::Compact, _) => {
                out.force_compact();
                run_case::<_, LANES>(CompactDecimalSource(cx.ty), cx, args, out, has_else)
            }
            (DecimalMode::Wide, 16) => {
                run_case::<_, LANES>(WideSource::<2>, cx, args, out, has_else)
            }
            (DecimalMode::Wide, 32) => {
                run_case::<_, LANES>(WideSource::<4>, cx, args, out, has_else)
            }
            (DecimalMode::Mixed, 16) => {
                run_case::<_, LANES>(DecimalSource::<2>, cx, args, out, has_else)
            }
            (DecimalMode::Mixed, 32) => {
                run_case::<_, LANES>(DecimalSource::<4>, cx, args, out, has_else)
            }
            (_, width) => Err(KernelError::invalid(format!(
                "no wide decimal is {width} bytes wide"
            ))),
        };
    }
    // Match each ISA's SIMD width while keeping at least 8 lanes for u32/u64 and filling full
    // registers (AVX-512 64B: 64/32/16/8, AVX2 32B: 32/16/8/8, NEON: 16/16/8/8).
    match (out.width(), cx.tier.isa()) {
        #[cfg(target_arch = "x86_64")]
        (1, Isa::Avx512) => run_case::<_, 64>(LaneSource::<u8, 64>::NEW, cx, args, out, has_else),
        #[cfg(target_arch = "x86_64")]
        (1, Isa::Avx2) => run_case::<_, 32>(LaneSource::<u8, 32>::NEW, cx, args, out, has_else),
        (1, _) => run_case::<_, 16>(LaneSource::<u8, 16>::NEW, cx, args, out, has_else),
        #[cfg(target_arch = "x86_64")]
        (2, Isa::Avx512) => run_case::<_, 32>(LaneSource::<u16, 32>::NEW, cx, args, out, has_else),
        (2, _) => run_case::<_, 16>(LaneSource::<u16, 16>::NEW, cx, args, out, has_else),
        #[cfg(target_arch = "x86_64")]
        (4, Isa::Avx512) => run_case::<_, 16>(LaneSource::<u32, 16>::NEW, cx, args, out, has_else),
        (4, _) => run_case::<_, 8>(LaneSource::<u32, 8>::NEW, cx, args, out, has_else),
        (8, _) => run_case::<_, 8>(LaneSource::<u64, 8>::NEW, cx, args, out, has_else),
        (16, _) => run_case::<_, LANES>(WideSource::<2>, cx, args, out, has_else),
        (32, _) => run_case::<_, LANES>(WideSource::<4>, cx, args, out, has_else),
        (width, _) => Err(KernelError::invalid(format!(
            "no value is {width} bytes wide"
        ))),
    }
}

/// The arm whose number the first argument holds, else the last argument when
/// `has_else`, else NULL.
pub fn choose(cx: &mut Cx, args: &Args, out: &mut Vector, has_else: bool) -> KernelResult<()> {
    if matches!(cx.ty.tag(), tag::DECIMAL128 | tag::DECIMAL256) {
        let mode = decimal_mode(cx, args, out, 1..args.len())?;
        return match (mode, out.width()) {
            (DecimalMode::Compact, _) => {
                out.force_compact();
                run_choose::<_, LANES>(CompactDecimalSource(cx.ty), cx, args, out, has_else)
            }
            (DecimalMode::Wide, 16) => {
                run_choose::<_, LANES>(WideSource::<2>, cx, args, out, has_else)
            }
            (DecimalMode::Wide, 32) => {
                run_choose::<_, LANES>(WideSource::<4>, cx, args, out, has_else)
            }
            (DecimalMode::Mixed, 16) => {
                run_choose::<_, LANES>(DecimalSource::<2>, cx, args, out, has_else)
            }
            (DecimalMode::Mixed, 32) => {
                run_choose::<_, LANES>(DecimalSource::<4>, cx, args, out, has_else)
            }
            (_, width) => Err(KernelError::invalid(format!(
                "no wide decimal is {width} bytes wide"
            ))),
        };
    }
    // `CHOOSE` compares `i32` keys: 16 lanes fill AVX-512 ZMM (and a 16B NEON register for `u8`),
    // while 8 lanes fill AVX2 YMM (32B) and 2x NEON registers for `u16`/`u32`.
    match (out.width(), cx.tier.isa()) {
        (1, _) => run_choose::<_, 16>(LaneSource::<u8, 16>::NEW, cx, args, out, has_else),
        #[cfg(target_arch = "x86_64")]
        (2, Isa::Avx512) => {
            run_choose::<_, 16>(LaneSource::<u16, 16>::NEW, cx, args, out, has_else)
        }
        (2, _) => run_choose::<_, 8>(LaneSource::<u16, 8>::NEW, cx, args, out, has_else),
        #[cfg(target_arch = "x86_64")]
        (4, Isa::Avx512) => {
            run_choose::<_, 16>(LaneSource::<u32, 16>::NEW, cx, args, out, has_else)
        }
        (4, _) => run_choose::<_, 8>(LaneSource::<u32, 8>::NEW, cx, args, out, has_else),
        (8, _) => run_choose::<_, 8>(LaneSource::<u64, 8>::NEW, cx, args, out, has_else),
        (16, _) => run_choose::<_, LANES>(WideSource::<2>, cx, args, out, has_else),
        (32, _) => run_choose::<_, LANES>(WideSource::<4>, cx, args, out, has_else),
        (width, _) => Err(KernelError::invalid(format!(
            "no value is {width} bytes wide"
        ))),
    }
}

/// The first value that is present, as
/// [`split_present`](crate::kernel::expr::rows::split_present) tests it, else
/// the last. Past two values, a FLOAT or DOUBLE that is not finite reads as
/// NULL in the last too.
pub fn coalesce(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    if matches!(cx.ty.tag(), tag::DECIMAL128 | tag::DECIMAL256) {
        let mode = decimal_mode(cx, args, out, 0..args.len())?;
        return match (mode, out.width()) {
            (DecimalMode::Compact, _) => {
                out.force_compact();
                run_coalesce::<_, _, LANES>(
                    CompactDecimalSource(cx.ty),
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    |x: Simd<u64, LANES>| x.simd_ne(Simd::splat(i64::MIN as u64)),
                )
            }
            (DecimalMode::Wide, 16) => {
                let null = null_value::<[u64; 2]>(cx.ty)?.map(splat);
                run_coalesce::<_, _, LANES>(
                    WideSource::<2>,
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |words| !equal(words, null),
                )
            }
            (DecimalMode::Wide, 32) => {
                let null = null_value::<[u64; 4]>(cx.ty)?.map(splat);
                run_coalesce::<_, _, LANES>(
                    WideSource::<4>,
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |words| !equal(words, null),
                )
            }
            (DecimalMode::Mixed, 16) => {
                let null = null_value::<[u64; 2]>(cx.ty)?.map(splat);
                run_coalesce::<_, _, LANES>(
                    DecimalSource::<2>,
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |words| !equal(words, null),
                )
            }
            (DecimalMode::Mixed, 32) => {
                let null = null_value::<[u64; 4]>(cx.ty)?.map(splat);
                run_coalesce::<_, _, LANES>(
                    DecimalSource::<4>,
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |words| !equal(words, null),
                )
            }
            (_, width) => Err(KernelError::invalid(format!(
                "no wide decimal is {width} bytes wide"
            ))),
        };
    }
    macro_rules! by_null_lanes {
        ($t:ty, $w:literal) => {{
            let null = Simd::<$t, $w>::splat(null_value::<$t>(cx.ty)?);
            run_coalesce::<_, _, $w>(
                LaneSource::<$t, $w>::NEW,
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
                Isa::Avx512 => run_coalesce::<_, _, 16>(
                    LaneSource::<f32, 16>::NEW,
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    |x: Simd<f32, 16>| x.is_finite(),
                )?,
                _ => run_coalesce::<_, _, 8>(
                    LaneSource::<f32, 8>::NEW,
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
            run_coalesce::<_, _, 8>(
                LaneSource::<f64, 8>::NEW,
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
        tag::INTERVAL => run_coalesce::<_, _, LANES>(
            WideSource::<2>,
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
                run_coalesce::<_, _, LANES>(
                    WideSource::<2>,
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |words| !equal(words, null),
                )
            }
            (32, _) => {
                let null = null_value::<[u64; 4]>(cx.ty)?.map(splat);
                run_coalesce::<_, _, LANES>(
                    WideSource::<4>,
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

/// Processes `CASE` arms from last (lowest priority) to first (highest priority) in fused
/// register-resident chunks of up to 4 arms per pass over `values`.
fn run_case<Src: ValueSource<W>, const W: usize>(
    src: Src,
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    has_else: bool,
) -> KernelResult<()> {
    let arms = (args.len() - has_else as usize) / 2;
    let mut same_rest = Src::empty_same();
    let mut rest = Some(if has_else {
        src.read(args.get(2 * arms)?, cx.rows, &mut same_rest)?
    } else {
        src.null(cx.ty, &mut same_rest)?
    });
    let values = out.dense::<Src::Cell>(cx.rows)?;
    let mut remaining = arms;
    while remaining > 0 {
        let take = remaining.min(4);
        let start = remaining - take;
        let rest = rest.take();
        macro_rules! run_chunk {
            ($n:literal) => {{
                let mut same_keys = [[0u8; W]; $n];
                let mut same_vals = [Src::empty_same(); $n];
                let mut keys = [LaneBlocks::at(std::ptr::null(), 0); $n];
                let mut vals = [Src::empty_reader(); $n];
                for (i, ((k_slot, same_k), (v_slot, same_v))) in keys
                    .iter_mut()
                    .zip(same_keys.iter_mut())
                    .zip(vals.iter_mut().zip(same_vals.iter_mut()))
                    .enumerate()
                {
                    let arm = start + ($n - 1 - i);
                    *k_slot = LaneBlocks::<u8, W>::of(args.get(2 * arm)?, cx.rows, same_k)?;
                    *v_slot = src.read(args.get(2 * arm + 1)?, cx.rows, same_v)?;
                }
                dispatch(
                    cx.tier,
                    ReplaceMany::<Src::Cell, Src::Reader<'_>, Src::Reader<'_>, $n, W> {
                        values,
                        rest,
                        keys,
                        values_in: vals,
                    },
                );
            }};
        }
        dispatch_arm_chunk!(take, run_chunk);
        remaining = start;
    }
    Ok(())
}

/// Processes `CHOOSE` arms in fused register-resident chunks of up to 4 arms per pass.
fn run_choose<Src: ValueSource<W>, const W: usize>(
    src: Src,
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    has_else: bool,
) -> KernelResult<()> {
    let arms = args.len() - 1 - has_else as usize;
    let mut same_key = [0i32; W];
    let mut same_rest = Src::empty_same();
    let key = LaneBlocks::<i32, W>::of(args.get(0)?, cx.rows, &mut same_key)?;
    let mut rest = Some(if has_else {
        src.read(args.get(arms + 1)?, cx.rows, &mut same_rest)?
    } else {
        src.null(cx.ty, &mut same_rest)?
    });
    let values = out.dense::<Src::Cell>(cx.rows)?;
    let mut start = 0;
    while start < arms {
        let take = (arms - start).min(4);
        let rest = rest.take();
        macro_rules! run_chunk {
            ($n:literal) => {{
                let mut same_vals = [Src::empty_same(); $n];
                let mut vals = [Src::empty_reader(); $n];
                for (i, (v_slot, same_v)) in vals.iter_mut().zip(same_vals.iter_mut()).enumerate() {
                    *v_slot = src.read(args.get(start + i + 1)?, cx.rows, same_v)?;
                }
                dispatch(
                    cx.tier,
                    ChooseMany::<Src::Cell, Src::Reader<'_>, Src::Reader<'_>, $n, W> {
                        values,
                        rest,
                        key,
                        first_arm: start as i32,
                        values_in: vals,
                    },
                );
            }};
        }
        dispatch_arm_chunk!(take, run_chunk);
        start += take;
    }
    Ok(())
}

/// Processes `COALESCE` arms from right to left in fused register-resident chunks of up to 4 arms.
fn run_coalesce<Src: ValueSource<W>, M: MaskElement, const W: usize>(
    src: Src,
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    is_present: impl Fn(<Src::Cell as BlendCell<W>>::Lanes) -> Mask<M, W> + Copy,
) -> KernelResult<()> {
    let last = args.len() - 1;
    let mut same_rest = Src::empty_same();
    let mut rest = Some(src.read(args.get(last)?, cx.rows, &mut same_rest)?);
    let values = out.dense::<Src::Cell>(cx.rows)?;
    let mut remaining = last;
    while remaining > 0 {
        let take = remaining.min(4);
        let start = remaining - take;
        let rest = rest.take();
        macro_rules! run_chunk {
            ($n:literal) => {{
                let mut same_vals = [Src::empty_same(); $n];
                let mut vals = [Src::empty_reader(); $n];
                for (i, (v_slot, same_v)) in vals.iter_mut().zip(same_vals.iter_mut()).enumerate() {
                    let arg = start + ($n - 1 - i);
                    *v_slot = src.read(args.get(arg)?, cx.rows, same_v)?;
                }
                dispatch(
                    cx.tier,
                    CoalesceMany::<Src::Cell, Src::Reader<'_>, Src::Reader<'_>, _, $n, W> {
                        values,
                        rest,
                        values_in: vals,
                        is_present,
                    },
                );
            }};
        }
        dispatch_arm_chunk!(take, run_chunk);
        remaining = start;
    }
    Ok(())
}

/// Output cell supporting register-wide masked selection and contiguous block stores over `W` lanes.
trait BlendCell<const W: usize>: Copy + Default + Value {
    type Lanes: Copy;

    fn select<M: MaskElement>(mask: Mask<M, W>, a: Self::Lanes, b: Self::Lanes) -> Self::Lanes;
    fn store(lanes: Self::Lanes) -> [Self; W];
}

impl<A: Lane, const W: usize> BlendCell<W> for A {
    type Lanes = Simd<A, W>;

    #[inline(always)]
    fn select<M: MaskElement>(mask: Mask<M, W>, a: Simd<A, W>, b: Simd<A, W>) -> Simd<A, W> {
        mask.cast::<A::Mask>().select(a, b)
    }

    #[inline(always)]
    fn store(lanes: Simd<A, W>) -> [Self; W] {
        lanes.to_array()
    }
}

macro_rules! impl_wide_blend_cell {
    ($words:literal) => {
        impl BlendCell<LANES> for [u64; $words] {
            type Lanes = Words<$words>;

            #[inline(always)]
            fn select<M: MaskElement>(
                mask: Mask<M, LANES>,
                a: Words<$words>,
                b: Words<$words>,
            ) -> Words<$words> {
                <[u64; $words] as Cell>::select(mask, a, b)
            }

            #[inline(always)]
            fn store(lanes: Words<$words>) -> [[u64; $words]; LANES] {
                <[u64; $words] as Cell>::store(lanes)
            }
        }
    };
}

impl_wide_blend_cell!(2);
impl_wide_blend_cell!(4);

/// Block-by-block SIMD reader yielding `W` lanes of `T::Lanes` at a time.
trait ValueReader<T: BlendCell<W>, const W: usize>: Copy {
    fn from_slice(ptr: *const T) -> Self;

    /// # Safety
    /// The underlying operand holds at least `W` readable elements at the current position.
    unsafe fn load(&mut self) -> T::Lanes;

    /// # Safety
    /// The underlying operand holds at least `rows` (`< W`) readable elements at the current position.
    unsafe fn load_tail(&self, rows: usize) -> T::Lanes;
}

/// Strategy constructing typed [`ValueReader`]s for primitive, compact-decimal, wide, and mixed
/// wide/compact-decimal operands.
trait ValueSource<const W: usize>: Copy {
    type Cell: BlendCell<W>;
    type Same: Copy;
    type Reader<'a>: ValueReader<Self::Cell, W> + 'a;

    fn empty_same() -> Self::Same;
    fn empty_reader<'a>() -> Self::Reader<'a>;
    fn read<'a>(
        self,
        vector: &'a Vector,
        rows: usize,
        same: &'a mut Self::Same,
    ) -> KernelResult<Self::Reader<'a>>;
    fn null<'a>(self, ty: SqlType, same: &'a mut Self::Same) -> KernelResult<Self::Reader<'a>>;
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
    unsafe fn load_vec(&mut self) -> Simd<A, W> {
        // SAFETY: the operand holds at least `W` values from `self.next`.
        unsafe {
            let block = self.next.cast::<[A; W]>().read();
            self.next = self.next.add(self.step);
            Simd::from_array(block)
        }
    }

    #[inline(always)]
    unsafe fn load_tail_vec(&self, rows: usize) -> Simd<A, W> {
        let mut block = [A::default(); W];
        // SAFETY: `self.next` holds at least `rows` readable values.
        let src = unsafe { std::slice::from_raw_parts(self.next, rows) };
        block[..rows].copy_from_slice(src);
        Simd::from_array(block)
    }
}

impl<A: Lane, const W: usize> ValueReader<A, W> for LaneBlocks<'_, A, W> {
    #[inline(always)]
    fn from_slice(ptr: *const A) -> Self {
        Self::at(ptr, W)
    }

    #[inline(always)]
    unsafe fn load(&mut self) -> Simd<A, W> {
        // SAFETY: forwarded to caller.
        unsafe { self.load_vec() }
    }

    #[inline(always)]
    unsafe fn load_tail(&self, rows: usize) -> Simd<A, W> {
        // SAFETY: forwarded to caller.
        unsafe { self.load_tail_vec(rows) }
    }
}

struct LaneSource<A, const W: usize>(PhantomData<A>);
impl<A, const W: usize> Copy for LaneSource<A, W> {}
impl<A, const W: usize> Clone for LaneSource<A, W> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<A, const W: usize> LaneSource<A, W> {
    const NEW: Self = Self(PhantomData);
}

impl<A: Lane, const W: usize> ValueSource<W> for LaneSource<A, W> {
    type Cell = A;
    type Same = [A; W];
    type Reader<'a> = LaneBlocks<'a, A, W>;

    fn empty_same() -> [A; W] {
        [A::default(); W]
    }

    fn empty_reader<'a>() -> LaneBlocks<'a, A, W> {
        LaneBlocks::at(std::ptr::null(), 0)
    }

    fn read<'a>(
        self,
        vector: &'a Vector,
        rows: usize,
        same: &'a mut [A; W],
    ) -> KernelResult<LaneBlocks<'a, A, W>> {
        LaneBlocks::of(vector, rows, same)
    }

    fn null<'a>(self, ty: SqlType, same: &'a mut [A; W]) -> KernelResult<LaneBlocks<'a, A, W>> {
        Ok(LaneBlocks::shared(null_value::<A>(ty)?, same))
    }
}

/// Source for compact 64-bit decimal vectors and compact-fitting wide decimal scalars.
#[derive(Copy, Clone)]
struct CompactDecimalSource(SqlType);

impl ValueSource<LANES> for CompactDecimalSource {
    type Cell = u64;
    type Same = [u64; LANES];
    type Reader<'a> = LaneBlocks<'a, u64, LANES>;

    fn empty_same() -> [u64; LANES] {
        [0u64; LANES]
    }

    fn empty_reader<'a>() -> LaneBlocks<'a, u64, LANES> {
        LaneBlocks::at(std::ptr::null(), 0)
    }

    fn read<'a>(
        self,
        vector: &'a Vector,
        rows: usize,
        same: &'a mut [u64; LANES],
    ) -> KernelResult<LaneBlocks<'a, u64, LANES>> {
        if vector.is_compact() {
            return LaneBlocks::<u64, LANES>::of(vector, rows, same);
        }
        let Some(val) = try_compact_decimal_scalar(vector, self.0)? else {
            return Err(KernelError::invalid(
                "expected compact or compact-fitting scalar decimal",
            ));
        };
        Ok(LaneBlocks::shared(val as u64, same))
    }

    fn null<'a>(
        self,
        _: SqlType,
        same: &'a mut [u64; LANES],
    ) -> KernelResult<LaneBlocks<'a, u64, LANES>> {
        Ok(LaneBlocks::shared(i64::MIN as u64, same))
    }
}

/// Block reader for 16-byte (`[u64; 2]`) and 32-byte (`[u64; 4]`) wide values.
#[derive(Copy, Clone)]
struct WideBlocks<'a, const WORDS: usize> {
    next: *const [u64; WORDS],
    step: usize,
    values: PhantomData<&'a [[u64; WORDS]]>,
}

impl<'a, const WORDS: usize> WideBlocks<'a, WORDS>
where
    [u64; WORDS]: Cell<Lanes = Words<WORDS>>,
{
    fn of(
        vector: &'a Vector,
        rows: usize,
        same: &'a mut [[u64; WORDS]; LANES],
    ) -> KernelResult<Self> {
        Ok(match vector.per_row::<[u64; WORDS]>(rows)? {
            PerRow::Shared(value) => Self::shared(value, same),
            PerRow::Each(values) => Self::at(values.as_ptr(), LANES),
        })
    }

    fn shared(value: [u64; WORDS], same: &'a mut [[u64; WORDS]; LANES]) -> Self {
        *same = [value; LANES];
        Self::at(same.as_ptr(), 0)
    }

    #[inline(always)]
    fn at(next: *const [u64; WORDS], step: usize) -> Self {
        Self { next, step, values: PhantomData }
    }
}

impl<const WORDS: usize> ValueReader<[u64; WORDS], LANES> for WideBlocks<'_, WORDS>
where
    [u64; WORDS]: BlendCell<LANES, Lanes = Words<WORDS>> + Cell<Lanes = Words<WORDS>>,
{
    #[inline(always)]
    fn from_slice(ptr: *const [u64; WORDS]) -> Self {
        Self::at(ptr, LANES)
    }

    #[inline(always)]
    unsafe fn load(&mut self) -> Words<WORDS> {
        // SAFETY: forwarded to caller.
        unsafe {
            let block = self.next.cast::<[[u64; WORDS]; LANES]>().read();
            self.next = self.next.add(self.step);
            <[u64; WORDS] as Cell>::load(&block)
        }
    }

    #[inline(always)]
    unsafe fn load_tail(&self, rows: usize) -> Words<WORDS> {
        // SAFETY: forwarded to caller.
        <[u64; WORDS] as Cell>::load(&padded(unsafe {
            std::slice::from_raw_parts(self.next, rows)
        }))
    }
}

#[derive(Copy, Clone)]
struct WideSource<const WORDS: usize>;

impl<const WORDS: usize> ValueSource<LANES> for WideSource<WORDS>
where
    [u64; WORDS]: BlendCell<LANES, Lanes = Words<WORDS>> + Cell<Lanes = Words<WORDS>>,
{
    type Cell = [u64; WORDS];
    type Same = [[u64; WORDS]; LANES];
    type Reader<'a> = WideBlocks<'a, WORDS>;

    fn empty_same() -> [[u64; WORDS]; LANES] {
        [[0u64; WORDS]; LANES]
    }

    fn empty_reader<'a>() -> WideBlocks<'a, WORDS> {
        WideBlocks::at(std::ptr::null(), 0)
    }

    fn read<'a>(
        self,
        vector: &'a Vector,
        rows: usize,
        same: &'a mut [[u64; WORDS]; LANES],
    ) -> KernelResult<WideBlocks<'a, WORDS>> {
        WideBlocks::of(vector, rows, same)
    }

    fn null<'a>(
        self,
        ty: SqlType,
        same: &'a mut [[u64; WORDS]; LANES],
    ) -> KernelResult<WideBlocks<'a, WORDS>> {
        Ok(WideBlocks::shared(null_value::<[u64; WORDS]>(ty)?, same))
    }
}

/// Wide decimal cell (`[u64; 2]` for `DECIMAL128`, `[u64; 4]` for `DECIMAL256`) supporting
/// on-the-fly widening from compact 64-bit decimal lanes without temporary buffers.
trait WideDecimalCell<const WORDS: usize>:
    BlendCell<LANES, Lanes = Words<WORDS>> + Cell<Lanes = Words<WORDS>>
{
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
    Wide(WideBlocks<'a, WORDS>),
    Compact(LaneBlocks<'a, i64, LANES>),
}

impl<const WORDS: usize> ValueReader<[u64; WORDS], LANES> for DecimalBlocks<'_, WORDS>
where
    [u64; WORDS]: WideDecimalCell<WORDS>,
{
    #[inline(always)]
    fn from_slice(ptr: *const [u64; WORDS]) -> Self {
        Self::Wide(WideBlocks::at(ptr, LANES))
    }

    #[inline(always)]
    unsafe fn load(&mut self) -> Words<WORDS> {
        match self {
            // SAFETY: forwarded to caller.
            Self::Wide(b) => unsafe { b.load() },
            // SAFETY: forwarded to caller.
            Self::Compact(b) => <[u64; WORDS]>::widen_lanes(unsafe { b.load_vec() }),
        }
    }

    #[inline(always)]
    unsafe fn load_tail(&self, rows: usize) -> Words<WORDS> {
        match self {
            // SAFETY: forwarded to caller.
            Self::Wide(b) => unsafe { b.load_tail(rows) },
            // SAFETY: forwarded to caller.
            Self::Compact(b) => <[u64; WORDS]>::widen_lanes(unsafe { b.load_tail_vec(rows) }),
        }
    }
}

#[derive(Copy, Clone)]
struct DecimalSource<const WORDS: usize>;

impl<const WORDS: usize> ValueSource<LANES> for DecimalSource<WORDS>
where
    [u64; WORDS]: WideDecimalCell<WORDS>,
{
    type Cell = [u64; WORDS];
    type Same = [[u64; WORDS]; LANES];
    type Reader<'a> = DecimalBlocks<'a, WORDS>;

    fn empty_same() -> [[u64; WORDS]; LANES] {
        [[0u64; WORDS]; LANES]
    }

    fn empty_reader<'a>() -> DecimalBlocks<'a, WORDS> {
        DecimalBlocks::Wide(WideBlocks::at(std::ptr::null(), 0))
    }

    fn read<'a>(
        self,
        vector: &'a Vector,
        rows: usize,
        same: &'a mut [[u64; WORDS]; LANES],
    ) -> KernelResult<DecimalBlocks<'a, WORDS>> {
        if vector.is_compact() {
            match vector.per_row::<i64>(rows)? {
                PerRow::Shared(v) => Ok(DecimalBlocks::Wide(WideBlocks::shared(
                    <[u64; WORDS]>::widen_scalar(v),
                    same,
                ))),
                PerRow::Each(values) => Ok(DecimalBlocks::Compact(LaneBlocks::at(
                    values.as_ptr(),
                    LANES,
                ))),
            }
        } else {
            Ok(DecimalBlocks::Wide(WideBlocks::of(vector, rows, same)?))
        }
    }

    fn null<'a>(
        self,
        ty: SqlType,
        same: &'a mut [[u64; WORDS]; LANES],
    ) -> KernelResult<DecimalBlocks<'a, WORDS>> {
        Ok(DecimalBlocks::Wide(WideBlocks::shared(
            null_value::<[u64; WORDS]>(ty)?,
            same,
        )))
    }
}

/// Fused multi-arm blend for `CASE`: evaluates `N` (1..=4) condition/value pairs in registers per
/// vector block with a single write to `values`.
struct ReplaceMany<'a, T, Rest, Arm, const N: usize, const W: usize> {
    values: &'a mut [T],
    rest: Option<Rest>,
    keys: [LaneBlocks<'a, u8, W>; N],
    values_in: [Arm; N],
}

impl<T, Rest, Arm, const N: usize, const W: usize> SimdTask for ReplaceMany<'_, T, Rest, Arm, N, W>
where
    T: BlendCell<W>,
    Rest: ValueReader<T, W>,
    Arm: ValueReader<T, W>,
{
    type Output = ();

    #[inline(always)]
    fn run<S: SimdIsa>(self, _: S) {
        let Self { values, rest, mut keys, mut values_in } = self;
        let (blocks, tail) = (values.len() / W, values.len() % W);
        let mut slot = values.as_mut_ptr();
        let mut rest = match rest {
            Some(r) => r,
            None => Rest::from_slice(slot),
        };
        let one = Simd::<u8, W>::splat(1);
        for _ in 0..blocks {
            // SAFETY: operands cover `values`, and `slot` visits disjoint blocks.
            unsafe {
                let mut acc = rest.load();
                for i in 0..N {
                    let mask = keys[i].load_vec().simd_eq(one);
                    let val = values_in[i].load();
                    acc = T::select(mask, val, acc);
                }
                slot.cast::<[T; W]>().write(T::store(acc));
                slot = slot.add(W);
            }
        }
        if tail > 0 {
            // SAFETY: trailing `tail < W` elements are readable and writable.
            unsafe {
                let mut acc = rest.load_tail(tail);
                for i in 0..N {
                    let mask = keys[i].load_tail_vec(tail).simd_eq(one);
                    let val = values_in[i].load_tail(tail);
                    acc = T::select(mask, val, acc);
                }
                let last = T::store(acc);
                slot.copy_from_nonoverlapping(last.as_ptr(), tail);
            }
        }
    }
}

/// Fused multi-arm blend for `CHOOSE`: loads `key` once per block and blends `N` arms in registers.
struct ChooseMany<'a, T, Rest, Arm, const N: usize, const W: usize> {
    values: &'a mut [T],
    rest: Option<Rest>,
    key: LaneBlocks<'a, i32, W>,
    first_arm: i32,
    values_in: [Arm; N],
}

impl<T, Rest, Arm, const N: usize, const W: usize> SimdTask for ChooseMany<'_, T, Rest, Arm, N, W>
where
    T: BlendCell<W>,
    Rest: ValueReader<T, W>,
    Arm: ValueReader<T, W>,
{
    type Output = ();

    #[inline(always)]
    fn run<S: SimdIsa>(self, _: S) {
        let Self { values, rest, mut key, first_arm, mut values_in } = self;
        let (blocks, tail) = (values.len() / W, values.len() % W);
        let mut slot = values.as_mut_ptr();
        let mut rest = match rest {
            Some(r) => r,
            None => Rest::from_slice(slot),
        };
        for _ in 0..blocks {
            // SAFETY: operands cover `values`, and `slot` visits disjoint blocks.
            unsafe {
                let mut acc = rest.load();
                let k = key.load_vec();
                for (i, values_in) in values_in.iter_mut().enumerate() {
                    let mask = k.simd_eq(Simd::<i32, W>::splat(first_arm + i as i32));
                    let val = values_in.load();
                    acc = T::select(mask, val, acc);
                }
                slot.cast::<[T; W]>().write(T::store(acc));
                slot = slot.add(W);
            }
        }
        if tail > 0 {
            // SAFETY: trailing `tail < W` elements are readable and writable.
            unsafe {
                let mut acc = rest.load_tail(tail);
                let k = key.load_tail_vec(tail);
                for (i, values_in) in values_in.iter_mut().enumerate() {
                    let mask = k.simd_eq(Simd::<i32, W>::splat(first_arm + i as i32));
                    let val = values_in.load_tail(tail);
                    acc = T::select(mask, val, acc);
                }
                let last = T::store(acc);
                slot.copy_from_nonoverlapping(last.as_ptr(), tail);
            }
        }
    }
}

/// Fused multi-arm blend for `COALESCE`: loads each arm once per block and blends `N` arms in
/// registers with a single write to `values`.
struct CoalesceMany<'a, T, Rest, Arm, F, const N: usize, const W: usize> {
    values: &'a mut [T],
    rest: Option<Rest>,
    values_in: [Arm; N],
    is_present: F,
}

impl<T, Rest, Arm, M, F, const N: usize, const W: usize> SimdTask
    for CoalesceMany<'_, T, Rest, Arm, F, N, W>
where
    T: BlendCell<W>,
    Rest: ValueReader<T, W>,
    Arm: ValueReader<T, W>,
    M: MaskElement,
    F: Fn(T::Lanes) -> Mask<M, W>,
{
    type Output = ();

    #[inline(always)]
    fn run<S: SimdIsa>(self, _: S) {
        let Self { values, rest, mut values_in, is_present } = self;
        let (blocks, tail) = (values.len() / W, values.len() % W);
        let mut slot = values.as_mut_ptr();
        let mut rest = match rest {
            Some(r) => r,
            None => Rest::from_slice(slot),
        };
        for _ in 0..blocks {
            // SAFETY: operands cover `values`, and `slot` visits disjoint blocks.
            unsafe {
                let mut acc = rest.load();
                for values_in in &mut values_in {
                    let val = values_in.load();
                    acc = T::select(is_present(val), val, acc);
                }
                slot.cast::<[T; W]>().write(T::store(acc));
                slot = slot.add(W);
            }
        }
        if tail > 0 {
            // SAFETY: trailing `tail < W` elements are readable and writable.
            unsafe {
                let mut acc = rest.load_tail(tail);
                for values_in in &values_in {
                    let val = values_in.load_tail(tail);
                    acc = T::select(is_present(val), val, acc);
                }
                let last = T::store(acc);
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
