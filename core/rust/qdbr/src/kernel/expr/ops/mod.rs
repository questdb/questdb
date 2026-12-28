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

//! The operations, by family.
//!
//! A family ports one Java class of the batch engine, or a few that share
//! their code, and names them in its documentation. It is a file, or a
//! directory, with a [`Family`]: the function that resolves its operations,
//! and the one that resolves its conversions when it has some. [`FAMILIES`]
//! lists every family, and nothing else in the engine names one, so a new
//! family is its own file and one line of the list. At most one family
//! answers for an operation over given types, or for a conversion.

pub(crate) mod blend;
pub(crate) mod blocks;
pub(crate) mod digits;
pub(crate) mod division;
pub(crate) mod fdlibm;
pub(crate) mod kernels;
pub(crate) mod vmath;

mod arith;
mod array;
pub(in crate::kernel) mod cast;
mod compare;
mod conditional;
pub(crate) mod decimal;
mod encoding;
mod execution;
mod extreme;
pub(crate) mod json;
pub(crate) mod membership;
mod mixed;
pub(in crate::kernel::expr) mod pattern;
#[cfg(test)]
mod probe;
mod random;
pub(in crate::kernel::expr) mod ranges;
pub(crate) mod regex;
mod round;
pub(crate) mod sets;
mod switch;
mod symbol;
pub(crate) mod text;
pub(in crate::kernel) mod time;
mod wide;

pub(crate) use arith::negates;
pub(crate) use symbol::interns;
pub(crate) use text::kernels::settle;
pub(crate) use text::utf::equal_bytes;

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Conversion, Mode, Op};
use crate::kernel::expr::types::SqlType;

/// Every family, in the order [`resolve`] asks them.
const FAMILIES: &[Family] = &[
    arith::FAMILY,
    array::arith::FAMILY,
    array::build::FAMILY,
    array::compare::FAMILY,
    array::convert::FAMILY,
    array::elementwise::FAMILY,
    array::reduce::FAMILY,
    array::search::FAMILY,
    array::subscript::FAMILY,
    array::transform::FAMILY,
    cast::FAMILY,
    compare::FAMILY,
    conditional::FAMILY,
    decimal::arith::FAMILY,
    decimal::cast::FAMILY,
    decimal::choice::FAMILY,
    decimal::compare::FAMILY,
    decimal::round::FAMILY,
    decimal::text::FAMILY,
    encoding::base64::FAMILY,
    encoding::digest::FAMILY,
    json::FAMILY,
    membership::FAMILY,
    pattern::like::FAMILY,
    #[cfg(test)]
    probe::FAMILY,
    random::FAMILY,
    switch::FAMILY,
    execution::FAMILY,
    extreme::FAMILY,
    regex::predicate::FAMILY,
    regex::replace::FAMILY,
    round::FAMILY,
    symbol::FAMILY,
    text::compare::FAMILY,
    text::concat::FAMILY,
    text::convert::FAMILY,
    text::length::FAMILY,
    text::number::FAMILY,
    text::pad::FAMILY,
    text::render::FAMILY,
    text::replace::FAMILY,
    text::search::FAMILY,
    text::slice::FAMILY,
    text::split::FAMILY,
    text::transform::FAMILY,
    time::arith::FAMILY,
    time::formats::FAMILY,
    time::intervals::FAMILY,
    time::parts::FAMILY,
    time::texts::FAMILY,
    time::ticks::FAMILY,
    time::truncate::FAMILY,
    time::zones::FAMILY,
    wide::cast::FAMILY,
    wide::finance::FAMILY,
    wide::geohash::FAMILY,
    wide::network::FAMILY,
    wide::place::FAMILY,
    wide::words::FAMILY,
];

/// Resolves the operation an instruction names and appends the conversions
/// of its arguments, or returns `None` when the family has no such operation
/// for the instruction's types.
type ResolveFn =
    fn(&RawInstr, &Context, &mut AcVec<Option<Conversion>>) -> KernelResult<Option<Op>>;

/// The operation that converts a value of a type as asked, or `None` when
/// the family has no such conversion.
type ConversionFn = fn(SqlType, Conversion) -> Option<Op>;

/// What the registry knows of a family.
#[derive(Copy, Clone)]
pub(crate) struct Family {
    resolve: Option<ResolveFn>,
    conversion: Option<ConversionFn>,
}

impl Family {
    /// A family of operations.
    const fn new(resolve: ResolveFn) -> Self {
        Self { resolve: Some(resolve), conversion: None }
    }

    /// A family of conversions alone, to which CAST resolves.
    const fn of_conversions(conversion: ConversionFn) -> Self {
        Self { resolve: None, conversion: Some(conversion) }
    }

    /// The family with the conversions `conversion` resolves.
    const fn with_conversions(self, conversion: ConversionFn) -> Self {
        Self { conversion: Some(conversion), ..self }
    }
}

/// Resolves the operation `raw` names, or returns `None` when no family
/// implements it for the instruction's types.
pub fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    for resolve in FAMILIES.iter().filter_map(|family| family.resolve) {
        if let Some(op) = resolve(raw, cx, conversions)? {
            return Ok(Some(op));
        }
        // a family that declined leaves no conversion to the next one
        conversions.clear();
    }
    Ok(None)
}

/// The operation that converts a value of `source` as `conversion` asks.
pub fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    FAMILIES
        .iter()
        .filter_map(|family| family.conversion)
        .find_map(|resolve| resolve(source, conversion))
}

/// Appends the conversion of argument `index` of `raw` to `target` in
/// `mode`, or none when its values are those of that type as they are.
pub(crate) fn convert_arg(
    raw: &RawInstr,
    cx: &Context,
    index: usize,
    target: SqlType,
    mode: Mode,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<()> {
    let source = cx.arg_type(raw, index)?;
    let conversion = (!source.is_stored_as(target)).then_some(Conversion { target, mode });
    set_conversion(index, conversion, conversions)
}

/// Makes `conversion` that of argument `index`.
fn set_conversion(
    index: usize,
    conversion: Option<Conversion>,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<()> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::types::tag;

    /// The type codes conversions distinguish: every tag, nanosecond
    /// timestamps, and a decimal of each width.
    fn types() -> impl Iterator<Item = SqlType> {
        (tag::BOOLEAN..=tag::NULL)
            .map(|tag| SqlType::of(tag as i32))
            .chain([SqlType::TIMESTAMP_NANO])
            .chain(
                [(2, 1), (4, 0), (9, 9), (18, 3), (38, 10), (76, 76)]
                    .map(|(precision, scale)| SqlType::decimal(precision, scale)),
            )
    }

    #[test]
    fn no_two_families_answer_for_a_conversion() {
        for source in types() {
            for target in types() {
                for mode in [
                    Mode::Implicit,
                    Mode::Cast,
                    Mode::Compare,
                    Mode::Candidate,
                    Mode::CompareOnce,
                ] {
                    let answers = FAMILIES
                        .iter()
                        .filter_map(|family| family.conversion)
                        .filter(|resolve| resolve(source, Conversion { target, mode }).is_some())
                        .count();
                    assert!(
                        answers <= 1,
                        "{answers} families convert {source} to {target} in {mode:?}"
                    );
                }
            }
        }
    }
}
