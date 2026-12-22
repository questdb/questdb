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

//! The operations over text: VARCHAR, whose texts are UTF-8, and STRING, whose
//! texts are UTF-16.
//!
//! Java's functions read a text in the encoding of the operation, whatever the
//! type of the operand; here a conversion does ([`convert`]), so a kernel sees
//! one encoding. Kernels generic over [`Encoding`] serve both.
//!
//! Most rows need no text: the kernels work on the heads of
//! [`LANES`](crate::kernel::expr::ops::kernels::LANES) views at once
//! ([`kernels`]) and follow the address only where the head decides nothing.
//! What they compute on the text itself is in [`utf`], as functions over
//! slices that take any bytes, valid UTF-8 or not.
//!
//! Every submodule is a family of its own.

pub(super) mod compare;
pub(super) mod concat;
pub(super) mod convert;
pub(super) mod length;
pub(super) mod number;
pub(super) mod pad;
pub(super) mod render;
pub(super) mod replace;
pub(super) mod search;
pub(super) mod slice;
pub(super) mod split;
pub(super) mod transform;

pub(super) mod format;
pub(super) mod kernels;
pub(super) mod parse;
pub(super) mod units;
pub(super) mod utf;

mod find;
mod unicode;

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::convert_arg;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Conversion, Mode, Op};
use crate::kernel::expr::types::{null_bytes, tag, SqlType};
use crate::kernel::expr::view::View;

/// Whether an operand of `ty` reads as text: the text types, a CHAR and the
/// bare NULL.
pub(super) fn reads_as_text(ty: SqlType) -> bool {
    ty.is_text() || matches!(ty.tag(), tag::CHAR | tag::NULL)
}

/// Reads argument `index` as text of the type `target`. Returns `false` when
/// it is no text.
pub(super) fn text_arg(
    raw: &RawInstr,
    cx: &Context,
    index: usize,
    target: SqlType,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<bool> {
    if !reads_as_text(cx.arg_type(raw, index)?) {
        return Ok(false);
    }
    convert_arg(raw, cx, index, target, Mode::Implicit, conversions)?;
    Ok(true)
}

/// Whether argument `index` is a constant that reads as a NULL text: the bare
/// NULL, a NULL text, or the CHAR 0.
pub(super) fn is_null_constant(raw: &RawInstr, cx: &Context, index: usize) -> KernelResult<bool> {
    let arg = cx.arg(raw, index)?;
    if arg.ty.tag() == tag::NULL {
        return is_constant(raw, cx, index);
    }
    let Some(null) = null_bytes(arg.ty) else {
        return Ok(false);
    };
    Ok(match arg.op {
        Op::Constant { offset } => {
            let width = arg.ty.vector_width().unwrap_or(0);
            let at = offset as usize;
            cx.pool().get(at..at + width) == null.get(..width)
        }
        Op::Fixed { value } => is_constant(raw, cx, index)? && value == null,
        _ => false,
    })
}

/// Whether argument `index` is a constant of the program, Java's
/// `ConstantExpression`.
pub(super) fn is_constant(raw: &RawInstr, cx: &Context, index: usize) -> KernelResult<bool> {
    let arg = cx.arg(raw, index)?;
    Ok(match arg.op {
        Op::Constant { .. } => true,
        // a call may compute a fixed value too
        Op::Fixed { .. } => arg.is_leaf(),
        _ => false,
    })
}

/// The units of argument `index` when it is a constant text.
fn constant_length(raw: &RawInstr, cx: &Context, index: usize) -> KernelResult<Option<usize>> {
    let arg = cx.arg(raw, index)?;
    Ok(match arg.op {
        // the text of a CHAR, which is not NULL
        Op::Constant { .. } if arg.ty.tag() == tag::CHAR && !is_null_constant(raw, cx, index)? => {
            Some(1)
        }
        Op::Fixed { value } if arg.is_leaf() && arg.ty.is_text() => {
            let text = View::of_value_bytes(&value);
            (!text.is_null()).then_some(text.len())
        }
        _ => None,
    })
}

/// The functions whose result has a limit, by the number Java knows the
/// signature of each by, `NativeExpressions.LIMITED_*`.
#[repr(i64)]
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
enum LimitedFunction {
    Lpad = 0,
    LpadFill = 1,
    LpadVarchar = 2,
    LpadVarcharFill = 3,
    Rpad = 4,
    RpadFill = 5,
    RpadVarchar = 6,
    RpadVarcharFill = 7,
    Replace = 8,
    ReplaceVarchar = 9,
}

impl LimitedFunction {
    /// The failure of a row whose result takes `required` units, more than
    /// `limit`.
    #[cold]
    fn breach(self, limit: i32, required: i32) -> Fault {
        RowError::new(
            ErrorKind::TextLimit,
            [self as i64, limit as i64, required as i64],
        )
        .into()
    }
}

/// `CairoConfiguration.getStrFunctionMaxBufferLength`, the first immediate of
/// an operation after the types its overload declares for its `args`.
fn limit_of(name: &str, imms: &[i64], args: usize) -> KernelResult<i32> {
    imms.get(args)
        .and_then(|&limit| i32::try_from(limit).ok())
        .ok_or_else(|| KernelError::invalid(format!("{name} has no limit on its result")))
}
