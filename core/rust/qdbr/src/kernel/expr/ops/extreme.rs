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

//! GREATEST and LEAST over numbers, DATE and TIMESTAMP, and the loop that those
//! of decimals share (`ops/decimal`).
//!
//! The arguments read as the widest type among them, which is that of the
//! call: a BYTE and a SHORT as an INT, a FLOAT beside another type as a DOUBLE.
//! NULL arguments do not count. When all are NULL the result is NULL, a DOUBLE one
//! as the infinity the comparison starts from.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::blocks::{padded, Cell};
use crate::kernel::expr::ops::kernels::{dense_values, splat, LANES, V};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};
use std::convert::identity;
use std::marker::PhantomData;
use std::simd::cmp::{SimdOrd, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt};
use std::simd::Select;

pub(super) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let is_greatest = match raw.name {
        "GREATEST" => true,
        "LEAST" => false,
        _ => return Ok(None),
    };
    fn run<A: Extreme, R: Narrowed<A>>(is_greatest: bool) -> KernelFn {
        if is_greatest {
            fold::<true, A, R>
        } else {
            fold::<false, A, R>
        }
    }
    if raw.args.is_empty() {
        return Ok(None);
    }
    let mut has_only_floats = true;
    let mut has_only_ints = true;
    for index in 0..raw.args.len() {
        let from = cx.arg_type(raw, index)?.tag();
        has_only_floats &= matches!(from, tag::FLOAT | tag::NULL);
        has_only_ints &= matches!(from, tag::BYTE | tag::SHORT | tag::INT | tag::NULL);
    }
    let (kernel, read) = match raw.ty.tag() {
        tag::BYTE if has_only_ints => (run::<i32, i8>(is_greatest), SqlType::INT),
        tag::SHORT if has_only_ints => (run::<i32, i16>(is_greatest), SqlType::INT),
        tag::INT if has_only_ints => (run::<i32, i32>(is_greatest), SqlType::INT),
        tag::LONG | tag::DATE | tag::TIMESTAMP => (run::<i64, i64>(is_greatest), SqlType::LONG),
        tag::FLOAT if has_only_floats => (run::<f32, f32>(is_greatest), SqlType::FLOAT),
        tag::FLOAT => (run::<f64, f32>(is_greatest), SqlType::DOUBLE),
        tag::DOUBLE => (run::<f64, f64>(is_greatest), SqlType::DOUBLE),
        _ => return Ok(None),
    };
    for index in 0..raw.args.len() {
        let from = cx.arg_type(raw, index)?;
        let (target, mode) = if read == SqlType::DOUBLE && from.is_decimal() {
            (read, Mode::Cast)
        } else if raw.ty.is_timestamp() && (from == SqlType::DATE || from.is_timestamp()) {
            // A timestamp compares in the precision of the result. Java reads a
            // DATE as microseconds first, which wrap for one far from 1970: the
            // row then has an instant of no argument. Here it fails.
            (raw.ty, Mode::Compare)
        } else {
            (read, Mode::Implicit)
        };
        convert_arg(raw, cx, index, target, mode, conversions)?;
    }
    Ok(Some(Op::Kernel(Kernel::new(kernel, false))))
}

/// The type the arguments read as. A value enters the comparison as a rank, of
/// which the greatest, or the least, wins; that of NULL loses against any other.
pub(super) trait Extreme: Cell {
    /// The rank of NULL.
    fn start<const IS_GREATEST: bool>() -> Self::Lanes;
    fn rank<const IS_GREATEST: bool>(value: Self::Lanes) -> Self::Lanes;
    fn better<const IS_GREATEST: bool>(a: Self::Lanes, b: Self::Lanes) -> Self::Lanes;
    /// The value whose rank won.
    fn value<const IS_GREATEST: bool>(rank: Self::Lanes) -> Self::Lanes;
}

macro_rules! integers {
    ($($t:ty),*) => {$(
        impl Extreme for $t {
            #[inline(always)]
            fn start<const IS_GREATEST: bool>() -> V<$t> {
                splat(if IS_GREATEST { <$t>::MIN } else { <$t>::MAX })
            }

            #[inline(always)]
            fn rank<const IS_GREATEST: bool>(value: V<$t>) -> V<$t> {
                // NULL is the smallest value, and one below it wraps to the largest
                if IS_GREATEST {
                    value
                } else {
                    value - splat(1)
                }
            }

            #[inline(always)]
            fn better<const IS_GREATEST: bool>(a: V<$t>, b: V<$t>) -> V<$t> {
                if IS_GREATEST {
                    a.simd_max(b)
                } else {
                    a.simd_min(b)
                }
            }

            #[inline(always)]
            fn value<const IS_GREATEST: bool>(rank: V<$t>) -> V<$t> {
                if IS_GREATEST {
                    rank
                } else {
                    rank + splat(1)
                }
            }
        }
    )*};
}

integers!(i8, i16, i32, i64);

macro_rules! floats {
    ($($t:ty: $value:expr),*) => {$(
        impl Extreme for $t {
            #[inline(always)]
            fn start<const IS_GREATEST: bool>() -> V<$t> {
                splat(if IS_GREATEST {
                    <$t>::NEG_INFINITY
                } else {
                    <$t>::INFINITY
                })
            }

            /// No infinity counts, as NULL does not.
            #[inline(always)]
            fn rank<const IS_GREATEST: bool>(value: V<$t>) -> V<$t> {
                let is_finite = value.abs().simd_lt(splat(<$t>::INFINITY));
                is_finite.select(value, Self::start::<IS_GREATEST>())
            }

            /// `Math.max` and `Math.min`, for which 0.0 is greater than -0.0.
            #[inline(always)]
            fn better<const IS_GREATEST: bool>(a: V<$t>, b: V<$t>) -> V<$t> {
                if cfg!(target_arch = "aarch64") {
                    // its instructions order the zeros
                    return if IS_GREATEST { a.simd_max(b) } else { a.simd_min(b) };
                }
                // The instructions of x86 return the second of two equal
                // numbers. Both orders of the two differ in the sign of a zero.
                let (first, second) = if IS_GREATEST {
                    (a.simd_gt(b).select(a, b), b.simd_gt(a).select(b, a))
                } else {
                    (a.simd_lt(b).select(a, b), b.simd_lt(a).select(b, a))
                };
                let (first, second) = (first.to_bits(), second.to_bits());
                V::<$t>::from_bits(if IS_GREATEST {
                    first & second
                } else {
                    first | second
                })
            }

            #[inline(always)]
            fn value<const IS_GREATEST: bool>(rank: V<$t>) -> V<$t> {
                $value(rank)
            }
        }
    )*};
}

floats!(f32: finite, f64: identity);

/// NULL for the rank of NULL, which a FLOAT result does not keep.
#[inline(always)]
fn finite(rank: V<f32>) -> V<f32> {
    let is_finite = rank.abs().simd_lt(splat(f32::INFINITY));
    is_finite.select(rank, splat(f32::NAN))
}

/// The type of the result, to which the extreme narrows as a cast does.
pub(super) trait Narrowed<A: Cell>: Cell {
    fn narrow(value: A::Lanes) -> Self::Lanes;
}

impl<A: Cell> Narrowed<A> for A {
    #[inline(always)]
    fn narrow(value: A::Lanes) -> A::Lanes {
        value
    }
}

impl Narrowed<i32> for i8 {
    #[inline(always)]
    fn narrow(value: V<i32>) -> V<i8> {
        value.cast()
    }
}

impl Narrowed<i32> for i16 {
    #[inline(always)]
    fn narrow(value: V<i32>) -> V<i16> {
        value.cast()
    }
}

impl Narrowed<f64> for f32 {
    /// A value past the range of a FLOAT is NULL.
    #[inline(always)]
    fn narrow(value: V<f64>) -> V<f32> {
        value
            .abs()
            .simd_le(splat(f32::MAX as f64))
            .select(value, splat(f64::NAN))
            .cast()
    }
}

/// The greatest or the least argument of each row.
pub(super) fn fold<const IS_GREATEST: bool, A: Extreme, R: Narrowed<A>>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    // the arguments that hold one value for every row are one of them
    let mut shared = None;
    let mut columns = [[].as_slice(); 2];
    let mut count = 0;
    for index in 0..args.len() {
        let vector = args.get(index)?;
        if vector.is_scalar() {
            let rank = A::rank::<IS_GREATEST>(A::load(&[vector.first::<A>()?; LANES]));
            shared = Some(match shared {
                Some(shared) => A::better::<IS_GREATEST>(shared, rank),
                None => rank,
            });
            continue;
        }
        let values = dense_values::<A>(cx, vector)?;
        if let Some(column) = columns.get_mut(count) {
            *column = values;
        }
        count += 1;
    }
    if count == 0 {
        let rank = shared.unwrap_or(A::start::<IS_GREATEST>());
        let [value, ..] = R::store(R::narrow(A::value::<IS_GREATEST>(rank)));
        return out.set_scalar(value);
    }
    let out = out.dense::<R>(cx.rows)?;
    let tier = cx.tier;
    // most calls have a loop of their own, which takes no turn per argument
    match (count, shared) {
        (1, Some(_)) => {
            let shared = move || shared;
            dispatch(
                tier,
                Fold::<IS_GREATEST, A, R, _, _>::of([columns[0]], shared, out),
            );
        }
        (2, None) => {
            dispatch(
                tier,
                Fold::<IS_GREATEST, A, R, _, _>::of(columns, || None, out),
            );
        }
        _ => {
            let shared = shared.unwrap_or(A::start::<IS_GREATEST>());
            let shared = move || Some(shared);
            dispatch(tier, Fold::<IS_GREATEST, A, R, _, _>::of(args, shared, out));
        }
    }
    Ok(())
}

/// The columns a call folds, each with a value for every row of the batch, which
/// [`fold`] checked.
trait Columns<A: Cell>: Copy {
    fn each(self, f: impl FnMut(&[A]));
}

impl<A: Cell> Columns<A> for [&[A]; 1] {
    #[inline(always)]
    fn each(self, mut f: impl FnMut(&[A])) {
        f(self[0]);
    }
}

impl<A: Cell> Columns<A> for [&[A]; 2] {
    #[inline(always)]
    fn each(self, mut f: impl FnMut(&[A])) {
        f(self[0]);
        f(self[1]);
    }
}

/// The arguments that are no value every row shares.
impl<A: Cell> Columns<A> for &Args<'_> {
    #[inline(always)]
    fn each(self, mut f: impl FnMut(&[A])) {
        for index in 0..self.len() {
            if let Ok(vector) = self.get(index) {
                if let (false, Ok(values)) = (vector.is_scalar(), vector.values::<A>()) {
                    f(values);
                }
            }
        }
    }
}

struct Fold<'a, const IS_GREATEST: bool, A, R, C, S> {
    columns: C,
    /// The rank of the values that every row shares.
    shared: S,
    out: &'a mut [R],
    read: PhantomData<A>,
}

impl<'a, const IS_GREATEST: bool, A, R, C, S> Fold<'a, IS_GREATEST, A, R, C, S> {
    fn of(columns: C, shared: S, out: &'a mut [R]) -> Self {
        Self { columns, shared, out, read: PhantomData }
    }
}

impl<const IS_GREATEST: bool, A, R, C, S> SimdTask for Fold<'_, IS_GREATEST, A, R, C, S>
where
    A: Extreme,
    R: Narrowed<A>,
    C: Columns<A>,
    S: Fn() -> Option<A::Lanes>,
{
    type Output = ();

    #[inline(always)]
    fn run<I: Isa>(self, _: I) {
        let Self { columns, shared, out, .. } = self;
        let shared = shared();
        let (blocks, tail) = out.as_chunks_mut::<LANES>();
        let extreme = {
            #[inline(always)]
            |block: usize, is_whole: bool| {
                let mut winner = shared;
                columns.each(
                    #[inline(always)]
                    |values| {
                        let (blocks, tail) = values.as_chunks::<LANES>();
                        let value = if is_whole {
                            // SAFETY: a column has as many rows as `out`, all of
                            // whose blocks are below the first one that is not whole.
                            A::load(unsafe { blocks.get_unchecked(block) })
                        } else {
                            A::load(&padded(tail))
                        };
                        let rank = A::rank::<IS_GREATEST>(value);
                        winner = Some(match winner {
                            Some(winner) => A::better::<IS_GREATEST>(winner, rank),
                            None => rank,
                        });
                    },
                );
                let winner = winner.unwrap_or(A::start::<IS_GREATEST>());
                R::store(R::narrow(A::value::<IS_GREATEST>(winner)))
            }
        };
        let count = blocks.len();
        for (block, out) in blocks.iter_mut().enumerate() {
            *out = extreme(block, true);
        }
        if !tail.is_empty() {
            tail.copy_from_slice(&extreme(count, false)[..tail.len()]);
        }
    }
}
