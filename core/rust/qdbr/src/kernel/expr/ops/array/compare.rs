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

//! ARRAY_EQ: Java's `ArrayView.arrayEquals`.
//!
//! Two arrays are equal when they have the same type and shape, and their
//! elements are equal as numbers are: within the tolerance of each other, or
//! both NULL. NULL equals NULL.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::array::{walk, Array, Run};
use crate::kernel::expr::ops::arith::v_double_equals;
use crate::kernel::expr::ops::array::array_arg;
use crate::kernel::expr::ops::array::kernels::{
    all_lanes, all_lanes_elems, compute_values, is_shared, Arrays,
};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Op};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Vector, MAX_WIDTH};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.name != "ARRAY_EQ" || raw.args.len() != 2 {
        return Ok(None);
    }
    let is_negated = raw.flags & flags::NEGATED != 0;
    let (left, right) = (cx.arg_type(raw, 0)?, cx.arg_type(raw, 1)?);
    if !array_arg(raw, cx, 0, conversions)? || !array_arg(raw, cx, 1, conversions)? {
        return Ok(None);
    }
    if let (Some(left), Some(right)) = (known_dims(left), known_dims(right)) {
        if left != right {
            // Java evaluates neither operand
            conversions.clear();
            let mut value = [0; MAX_WIDTH];
            value[0] = is_negated as u8;
            return Ok(Some(cx.fixed(value)?));
        }
    }
    let run: KernelFn = if is_negated {
        equals::<true>
    } else {
        equals::<false>
    };
    Ok(Some(Op::Kernel(Kernel::new(run, false))))
}

/// The dimensions of the values of an operand of type `ty`, when it tells.
fn known_dims(ty: SqlType) -> Option<usize> {
    (ty.tag() == tag::ARRAY && !ty.has_weak_dims()).then(|| ty.array_dims())
}

fn equals<const IS_NEGATED: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (left, right) = (Arrays::of(args, 0, cx.rows)?, Arrays::of(args, 1, cx.rows)?);
    if left.is_1d_double() && right.is_1d_double() {
        return compute_values(
            cx,
            is_shared(args)?,
            out,
            #[inline(always)]
            |row, _| {
                let is_equal = match (left.at_1d(row), right.at_1d(row)) {
                    (Some(Some(xs)), Some(Some(ys))) => {
                        xs.len() == ys.len() && all_lanes_elems(xs, ys, v_double_equals)
                    }
                    (Some(None), Some(None)) => true,
                    (Some(None), Some(Some(_))) | (Some(Some(_)), Some(None)) => false,
                    _ => match (left.at(row)?, right.at(row)?) {
                        (Some(a), Some(b)) => is_same(&a, &b)?,
                        (None, None) => true,
                        _ => false,
                    },
                };
                Ok((is_equal != IS_NEGATED) as u8)
            },
        );
    }
    compute_values(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, _| {
            let is_equal = match (left.at(row)?, right.at(row)?) {
                (Some(a), Some(b)) => is_same(&a, &b)?,
                (None, None) => true,
                _ => false,
            };
            Ok((is_equal != IS_NEGATED) as u8)
        },
    )
}

#[inline(always)]
fn is_same(a: &Array, b: &Array) -> KernelResult<bool> {
    if a.ty() != b.ty() || a.shape() != b.shape() {
        return Ok(false);
    }
    if let (Some(xs), Some(ys)) = (a.contiguous(), b.contiguous()) {
        let len = xs.len();
        return Ok(all_lanes(
            Run { elements: xs, stride: 1, len },
            Run { elements: ys, stride: 1, len },
            v_double_equals,
        ));
    }
    let dims = a.dims();
    let (a_strides, b_strides) = (a.broadcast_strides(dims), b.broadcast_strides(dims));
    let inner = dims.saturating_sub(1);
    let len = a.length(inner);
    let mut is_equal = true;
    walk(
        a.shape(),
        [&a_strides, &b_strides],
        #[inline(always)]
        |[at_a, at_b]| -> KernelResult<()> {
            if is_equal {
                let x = a.run(at_a, a_strides[inner], len)?;
                let y = b.run(at_b, b_strides[inner], len)?;
                is_equal = all_lanes(x, y, v_double_equals);
            }
            Ok(())
        },
    )?;
    Ok(is_equal)
}
