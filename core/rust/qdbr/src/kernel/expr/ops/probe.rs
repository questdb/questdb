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

//! Tests only: an operation whose kernel shows what the engine does with a
//! prepared kernel. `PROBE(value, divisor)` over INT prepares the divisor,
//! which must not be 0, and returns `value / divisor * 1000` plus the number of
//! times this state ran the kernel, which its scratch counts.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::kernels::{map1, per_lane1, V};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Op};
use crate::kernel::expr::vector::Vector;

pub(super) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    _cx: &Context,
    _conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    Ok((raw.name == "PROBE").then_some(Op::Prepared(Preparer {
        name: "PROBE",
        prepare,
        setup: SetupArgs::at(1),
        can_fail: false,
    })))
}

fn prepare(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let divisor = args.get(1)?.first::<i32>()?;
    if divisor == 0 {
        return Err(RowError::new(ErrorKind::InconvertibleLong, [0, 1, 2]).into());
    }
    Ok(Prepared::new(Probe { divisor }, cx.allocator)?)
}

struct Probe {
    divisor: i32,
}

impl PreparedKernel for Probe {
    type Scratch = i32;

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<i32> {
        Ok(0)
    }

    fn run(&self, cx: &mut Cx, args: &Args, runs: &mut i32, out: &mut Vector) -> KernelResult<()> {
        *runs += 1;
        let runs = *runs;
        map1(cx, args.get(0)?, out, |values: V<i32>| {
            per_lane1(values, |value| value / self.divisor * 1_000 + runs)
        })
    }
}
