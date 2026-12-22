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
//! A kernel reads each operand in the storage of the operand's type, BYTE to
//! LONG included, and rescales it itself: no conversion copies an operand to
//! a common type first. The types of the operands and of the result tell the
//! most digits a row can need, which picks the integer the kernel computes
//! in, see [`operand`], and whether a row can fail at all.
//!
//! Every submodule with a `FAMILY` is a family of its own; [`operand`],
//! [`vectors`], [`wide`] and [`float`] hold what they share.

pub(super) mod arith;
pub(super) mod cast;
pub(super) mod choice;
pub(super) mod compare;
pub(super) mod round;
pub(super) mod text;

mod float;
mod operand;
mod vectors;
mod wide;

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

/// The operation of `kernel`, which is NULL, or false, where its first operand
/// of type `ty` is NULL: Java leaves the other operands of such a row unread.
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
