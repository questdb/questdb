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

//! Values of an execution that change from row to row or from batch to batch,
//! and two functions the planner writes: a snap of a pivot's key to its IN
//! values, and the limit of a lateral sub-query.
//!
//! A value the whole execution shares, such as `now()`, is no operation: the
//! host sets it in a slot when the execution opens.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::host::Services;
use crate::kernel::expr::ops::kernels::{map1, map2, splat, V};
use crate::kernel::expr::ops::sets::DoubleSet;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op, Scope};
use crate::kernel::expr::rows::keep_null_long;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Vector};
use std::simd::cmp::SimdPartialEq;
use std::simd::num::SimdFloat;
use std::simd::Select;
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let count = raw.args.len();
    let ty = raw.ty.tag();
    let (target, op) = match raw.name {
        // a clock never fails, but only its readers' rows make it tick
        "SYSTEM_CLOCK" if count == 1 && matches!(ty, tag::LONG | tag::DATE | tag::TIMESTAMP) => {
            let clock = Kernel::new("SYSTEM_CLOCK", system_clock, false);
            (SqlType::LONG, Op::Kernel(clock))
        }
        "LATERAL_LIMIT" if count == 2 && ty == tag::LONG => (
            SqlType::LONG,
            Op::Guarded {
                kernel: Kernel::new("LATERAL_LIMIT", lateral_limit, true),
                first: 0,
                guard: keep_null_long,
            },
        ),
        "TIMESTAMP_SEQUENCE" if count == 2 && ty == tag::TIMESTAMP => (
            SqlType::LONG,
            Op::Prepared(Preparer {
                name: "TIMESTAMP_SEQUENCE",
                prepare: |cx, _| Ok(Prepared::new(Sequence, cx.allocator)?),
                setup: SetupArgs::NONE,
                can_fail: true,
            }),
        ),
        "PIVOT_SNAP" if count > 0 && matches!(ty, tag::DOUBLE | tag::FLOAT) => {
            for index in 1..count {
                if cx.arg(raw, index)?.scope == Scope::Row {
                    return Ok(None);
                }
            }
            (
                SqlType::DOUBLE,
                Op::Prepared(Preparer {
                    name: "PIVOT_SNAP",
                    prepare: prepare_snap,
                    setup: SetupArgs::from(1),
                    can_fail: false,
                }),
            )
        }
        _ => return Ok(None),
    };
    for index in 0..count {
        convert_arg(raw, cx, index, target, Mode::Implicit, conversions)?;
    }
    Ok(Some(op))
}

/// `sysdate()` and `systimestamp()`: the time of the system, read once per
/// batch, in the unit immediate 0 names, nanoseconds. The operand is the time
/// to return instead, or NULL: a server that runs on a clock of its own reads
/// it when the execution opens.
fn system_clock(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let fixed = args.get(0)?.first::<i64>()?;
    if fixed != nulls::LONG {
        return out.set_scalar(fixed);
    }
    let unit = cx.imms.last().map_or(1, |&unit| unit.max(1));
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| time.as_nanos() as i64);
    out.set_scalar(nanos / unit)
}

/// `LateralLimitFunctionFactory`: the limit, or the default where it is NULL,
/// which is read on those rows alone. A negative limit fails.
fn lateral_limit(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (limit, otherwise) = (args.get(0)?, args.get(1)?);
    map2(
        cx,
        limit,
        otherwise,
        out,
        #[inline(always)]
        |limit: V<i64>, otherwise: V<i64>| {
            limit.simd_eq(splat(nulls::LONG)).select(otherwise, limit)
        },
    )?;
    let is_negative = |limit: i64| limit < 0 && limit != nulls::LONG;
    let limits = limit.values::<i64>()?;
    if !limits
        .iter()
        .fold(false, |found, &limit| found | is_negative(limit))
    {
        return Ok(());
    }
    // a row that fails holds NULL at the root
    out.materialize(cx.rows)?;
    let limits: PerRow<i64> = limit.per_row(cx.rows)?;
    let failures = &mut *cx.failures;
    cx.sel.try_for_each(|row| {
        let limit = limits.at(row);
        if is_negative(limit) {
            failures.fail(row, RowError::new(ErrorKind::NegativeLimit, [limit]))?;
        }
        Ok(())
    })
}

/// `timestamp_sequence(start, step)`: the start of the row and the sum of the
/// steps of the rows before it.
struct Sequence;

impl PreparedKernel for Sequence {
    /// The sum of the steps so far.
    type Scratch = i64;

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<i64> {
        Ok(0)
    }

    fn open(&self, sum: &mut i64, _services: &Services) -> KernelResult<()> {
        *sum = 0;
        Ok(())
    }

    fn to_top(&self, sum: &mut i64) -> KernelResult<()> {
        *sum = 0;
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, sum: &mut i64, out: &mut Vector) -> KernelResult<()> {
        let start: PerRow<i64> = args.get(0)?.per_row(cx.rows)?;
        let step: PerRow<i64> = args.get(1)?.per_row(cx.rows)?;
        let out = out.dense::<i64>(cx.rows)?;
        cx.sel.for_each(|row| {
            if let Some(out) = out.get_mut(row) {
                *out = sum.wrapping_add(start.at(row));
                // as in Java, a NULL step adds the number that stands for NULL
                *sum = sum.wrapping_add(step.at(row));
            }
        });
        Ok(())
    }
}

/// `PivotSnapFunctionFactory`: a key that equals an IN value of the pivot
/// becomes that value, so that the keys of a group have one value. The host
/// checked that no key equals two of them.
struct Snap {
    values: DoubleSet,
    is_float: bool,
}

fn prepare_snap(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let mut values = AcVec::new_in(cx.allocator.clone());
    for index in 1..args.len() {
        values.extend_from_slice(args.get(index)?.values::<f64>()?)?;
    }
    let kernel = Snap {
        values: DoubleSet::new(values),
        is_float: cx.ty == SqlType::FLOAT,
    };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

impl PreparedKernel for Snap {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let keys = args.get(0)?;
        if self.is_float {
            // a FLOAT widens and narrows to itself
            return map1(
                cx,
                keys,
                out,
                #[inline(always)]
                |keys: V<f64>| self.values.find(keys).1.cast::<f32>(),
            );
        }
        map1(
            cx,
            keys,
            out,
            #[inline(always)]
            |keys: V<f64>| {
                let (found, values) = self.values.find(keys);
                found.select(values, keys)
            },
        )
    }
}
