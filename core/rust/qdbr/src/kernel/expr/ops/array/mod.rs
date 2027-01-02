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

//! The operations over arrays of DOUBLE: Java's functions of
//! `griffin/engine/functions/array`.
//!
//! An operation that rearranges an array writes the header of a derived one,
//! see [`crate::kernel::expr::array`]; one that computes elements writes a
//! data entry into its arena. The loops over elements are in [`kernels`].
//!
//! Java's functions show the positions of their operands in their errors, and
//! limit the size of the arrays they compute. Neither is in the program's
//! types, so a call carries them as immediates after the declared types of its
//! arguments:
//!
//! | operations | immediates |
//! | --- | --- |
//! | `ARRAY_ADD`, `ARRAY_SUB`, `ARRAY_MUL`, `ARRAY_DIV` | position of the left operand, limit |
//! | `ARRAY_NEG`, `ARRAY_ROUND`, `ARRAY_CUM_SUM`, `ARRAY_REVERSE`, `ARRAY_SHIFT`, `ARRAY_SORT` | limit |
//! | `ARRAY_MATMUL` | positions of the operands, limit |
//! | `ARRAY_BUILD` | positions of the size and of the call |
//! | `ARRAY_LITERAL` | length of each dimension of the result |
//! | `ARRAY_STACK` | position of each array |
//! | `ARRAY_ELEMENTWISE` | the function, see [`elementwise::Function`], position of the call, limit |
//! | `ARRAY_SUBSCRIPT` | position of each subscript |
//! | `ARRAY_DIM_LENGTH` | position of the dimension |
//! | `ARRAY_DOT_PRODUCT`, `ARRAY_POSITION`, `ARRAY_INSERTION_POINT` | position of the first operand |
//! | `L2PRICE_ARRAY` | positions of the sizes and of the prices |
//! | `CAST` of an array to an array of another type | position of the operand |
//! | `STRING_ARRAY_SUBSCRIPT` | whether every index reads the first item |
//!
//! `ARRAY_BUILD` and `ARRAY_STACK` compute the shape of their results from a
//! variable number of arguments and take the limit as their first argument, a
//! LONG. The other arguments of an `ARRAY_BUILD` are the size and the fillers;
//! those of an `ARRAY_STACK` the arrays that the result holds, as a literal of
//! arrays does. An `ARRAY_LITERAL` is one of numbers: its arguments are the
//! elements of the nested literals in row-major order. The arguments of a
//! `STRING_ARRAY_SUBSCRIPT` after the index are the items of the text array,
//! which only a constant holds.
//!
//! Every submodule is a family of its own, but the kernels.

pub(super) mod arith;
pub(super) mod build;
pub(super) mod compare;
pub(super) mod convert;
pub(super) mod elementwise;
pub(super) mod reduce;
pub(super) mod search;
pub(super) mod subscript;
pub(super) mod transform;

pub(super) mod kernels;
pub(super) mod number;

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::convert_arg;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{declared_type, Conversion, Cx, Mode};
use crate::kernel::expr::types::{tag, SqlType};

/// Whether an operand of `ty` reads as an array.
fn reads_as_array(ty: SqlType) -> bool {
    matches!(ty.tag(), tag::ARRAY | tag::NULL)
}

/// Whether the overload of `raw` declares argument `index` an array.
fn is_declared_array(raw: &RawInstr, index: usize) -> KernelResult<bool> {
    Ok(declared_type(raw, index)?.tag() == tag::ARRAY)
}

/// Reads argument `index` as an array. Returns `false` when it is none.
fn array_arg(
    raw: &RawInstr,
    cx: &Context,
    index: usize,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<bool> {
    let ty = cx.arg_type(raw, index)?;
    if !reads_as_array(ty) {
        return Ok(false);
    }
    let target = if ty.tag() == tag::ARRAY {
        ty
    } else {
        SqlType::ARRAY
    };
    convert_arg(raw, cx, index, target, Mode::Implicit, conversions)?;
    Ok(true)
}

/// Checks the number of arguments of `raw` and of the immediates after their
/// declared types.
fn check_call(raw: &RawInstr, args: usize, extra: usize) -> KernelResult<()> {
    if raw.args.len() != args || raw.imms.len() != args + extra {
        return Err(KernelError::invalid(format!(
            "{} of {} arguments and {} immediates",
            raw.name,
            raw.args.len(),
            raw.imms.len()
        )));
    }
    Ok(())
}

/// Immediate `index` past the declared types of the `args` arguments of a
/// kernel.
fn extra(cx: &Cx, args: usize, index: usize) -> KernelResult<i64> {
    cx.imms
        .get(args + index)
        .copied()
        .ok_or_else(|| KernelError::invalid(format!("no immediate {index} past the arguments")))
}
