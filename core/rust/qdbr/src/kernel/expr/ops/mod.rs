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

//! The operations, by family. Each family ports the Java class of the batch
//! engine that `BatchScalarCompiler.operation` routes the family's
//! operations to, and names it in its documentation.

pub(crate) mod fdlibm;
pub(crate) mod kernels;
pub(crate) mod vmath;

mod arith;
mod cast;
mod compare;
mod conditional;
mod round;

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Conversion, Mode, Op};
use crate::kernel::expr::types::SqlType;

/// Resolves the operation `raw` names, or returns `None` when no family
/// implements it for the instruction's types.
pub fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if let Some(op) = arith::resolve(raw, cx, conversions)? {
        return Ok(Some(op));
    }
    if let Some(op) = cast::resolve(raw, cx, conversions)? {
        return Ok(Some(op));
    }
    if let Some(op) = compare::resolve(raw, cx, conversions)? {
        return Ok(Some(op));
    }
    if let Some(op) = round::resolve(raw, cx, conversions)? {
        return Ok(Some(op));
    }
    conditional::resolve(raw, cx, conversions)
}

/// The operation that converts a value of `source` as `conversion` asks.
pub fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    cast::conversion(source, conversion)
}

/// Appends the conversion of argument `index` of `raw` to `target` in
/// `mode`, or none when the argument already has that type.
pub(crate) fn convert_arg(
    raw: &RawInstr,
    cx: &Context,
    index: usize,
    target: SqlType,
    mode: Mode,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<()> {
    let source = cx.arg_type(raw, index)?;
    let conversion = (source != target).then_some(Conversion { target, mode });
    while conversions.len() < index {
        conversions.push(None)?;
    }
    if conversions.len() == index {
        conversions.push(conversion)?;
    } else if let Some(slot) = conversions.get_mut(index) {
        *slot = conversion;
    }
    Ok(())
}
