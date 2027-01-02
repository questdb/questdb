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
//! The operations over decimals of any width.
//!
//! A kernel takes each operand in the storage of the operand's type, BYTE to
//! LONG included, and at its own scale: no instruction converts an operand to
//! a common type first. The types of the operands and of the result tell the
//! most digits a row can need, which picks the integer the kernel computes
//! in, see [`operand`], and whether a row can fail at all, and [`digits`] gives
//! the results of a program the types of the digits they need. The formula of
//! a kernel runs in the loops of [`strips`], which convert the storages.
//!
//! Every submodule with a `FAMILY` is a family of its own; [`operand`],
//! [`strips`], [`vectors`], [`wide`] and [`float`] hold what they share.

pub(super) mod arith;
pub(super) mod cast;
pub(super) mod choice;
pub(super) mod compare;
pub(crate) mod digits;
pub(super) mod round;
pub(super) mod text;

mod float;
pub(super) mod operand;
mod strips;
mod vectors;
pub(crate) mod wide;

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::convert_arg;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Conversion, GuardFn, Kernel, Mode, Op};
use crate::kernel::expr::rows::keep_present;
use crate::kernel::expr::types::{tag, SqlType};

/// The type a bare NULL becomes.
const BARE_NULL: SqlType = SqlType::decimal(1, 0);

/// The digits and the scale of argument `index`, which a kernel reads as a
/// decimal, see [`operand::digits_of`], or `None` when it does not. A bare
/// NULL becomes a decimal first.
fn decimal_arg(
    raw: &RawInstr,
    cx: &Context,
    index: usize,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<(u32, u32)>> {
    let ty = cx.arg_type(raw, index)?;
    if ty.tag() == tag::NULL {
        convert_arg(raw, cx, index, BARE_NULL, Mode::Cast, conversions)?;
        return Ok(Some((0, 0)));
    }
    Ok(operand::digits_of(ty))
}

/// `kernel` with its work: where it cannot fail and the widest of its operands and its
/// result has 64 bits, it is light, and one of 128 bits takes four times as long.
fn weighed(kernel: Kernel, widest: Option<usize>) -> Kernel {
    match widest {
        Some(..=8) if !kernel.can_fail => kernel.light(),
        Some(16) if !kernel.can_fail => kernel.of_work(4),
        _ => kernel,
    }
}

/// The bytes of the widest of the operands and the result of `raw`.
fn widest(raw: &RawInstr, cx: &Context) -> KernelResult<Option<usize>> {
    let mut widest = raw.ty.fixed_width();
    for index in 0..raw.args.len() {
        widest = widest.max(cx.arg(raw, index)?.ty.fixed_width());
    }
    Ok(widest)
}

/// The operation of `kernel`, which is NULL, or false, where its first operand
/// of type `ty` is NULL. The other operands of such a row stay unread, as Java
/// leaves them but for the bounds of a BETWEEN: it reads those, and fails where
/// one does.
fn guarded(kernel: Kernel, ty: SqlType) -> KernelResult<Op> {
    let guard: GuardFn = match (ty.tag(), ty.fixed_width()) {
        // these have no NULL
        (tag::BYTE | tag::SHORT, _) => return Ok(Op::Kernel(kernel)),
        // `decimal_arg` makes it a decimal
        (tag::NULL, _) => keep_present::<{ BARE_NULL.code() }>,
        // an INT and a LONG have the NULL of the decimals of their widths
        (_, Some(1)) => keep_present::<{ tag::DECIMAL8 as i32 }>,
        (_, Some(2)) => keep_present::<{ tag::DECIMAL16 as i32 }>,
        (_, Some(4)) => keep_present::<{ tag::DECIMAL32 as i32 }>,
        (_, Some(8)) => keep_present::<{ tag::DECIMAL64 as i32 }>,
        (_, Some(16)) => keep_present::<{ tag::DECIMAL128 as i32 }>,
        (_, Some(32)) => keep_present::<{ tag::DECIMAL256 as i32 }>,
        _ => return Err(KernelError::invalid(format!("{ty} is no decimal operand"))),
    };
    Ok(Op::Guarded { kernel, first: 0, guard })
}
