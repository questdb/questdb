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

//! `HOST`: a call of a function of the server, see
//! [`crate::kernel::expr::host`].

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, Failures, Fault, RowError};
use crate::kernel::expr::host::HostCall;
use crate::kernel::expr::input::{self, ColumnDesc};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::output::{OutputBuffer, OutputDesc};
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{declared_type, Args, Conversion, Cx, Mode, Op};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::expr::view::View;

pub(super) const FAMILY: Family = Family::new(resolve);

/// Whether the host reads or computes values of `ty`: any but the keys of a
/// dictionary, which cross as their texts.
fn crosses(ty: SqlType) -> bool {
    ty.vector_width().is_some() && ty.tag() != tag::SYMBOL
}

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.name != "HOST" || !crosses(raw.ty) || raw.imms.len() != raw.args.len() + 1 {
        return Ok(None);
    }
    for index in 0..raw.args.len() {
        let ty = declared_type(raw, index)?;
        if !crosses(ty) {
            return Ok(None);
        }
        convert_arg(raw, cx, index, ty, Mode::Implicit, conversions)?;
    }
    Ok(Some(Op::Ordered(Preparer {
        name: "HOST",
        prepare,
        setup: SetupArgs::NONE,
        can_fail: true,
    })))
}

fn prepare(cx: &SetupCx, _args: &Args) -> Result<Prepared, Fault> {
    let function = cx
        .imms
        .last()
        .and_then(|&function| i32::try_from(function).ok())
        .ok_or_else(|| KernelError::invalid("a call of the host without its function"))?;
    let width = cx
        .ty
        .vector_width()
        .ok_or_else(|| KernelError::invalid(format!("no value is a {}", cx.ty)))?;
    Ok(Prepared::new(
        HostFunction { function, width },
        cx.allocator,
    )?)
}

struct HostFunction {
    function: i32,
    /// The bytes a result takes in a vector.
    width: usize,
}

/// What a [`HostCall`] points at.
struct Columns {
    allocator: QdbAllocator,
    /// The rows of the call.
    rows: AcVec<u32>,
    operands: AcVec<Operand>,
    descs: AcVec<OutputDesc>,
    /// The values of the results, which point at the memory of the host.
    results: Vector,
    /// Receives the errors of the results, which have none.
    failures: Failures,
}

/// The column of an operand.
struct Operand {
    /// The values of the rows of the call, when it is not every row's.
    values: Vector,
    buffer: OutputBuffer,
}

impl PreparedKernel for HostFunction {
    type Scratch = Columns;

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<Columns> {
        Ok(Columns {
            allocator: allocator.clone(),
            rows: AcVec::new_in(allocator.clone()),
            operands: AcVec::new_in(allocator.clone()),
            descs: AcVec::new_in(allocator.clone()),
            results: Vector::new(self.width, allocator.clone()),
            failures: Failures::new(allocator.clone()),
        })
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        columns: &mut Columns,
        out: &mut Vector,
    ) -> KernelResult<()> {
        columns.collect_rows(cx)?;
        let count = columns.rows.len();
        if count == 0 {
            // a value no row reads
            out.dense_bytes(cx.rows)?;
            return Ok(());
        }
        columns.describe(cx, args)?;
        // the host reads the rows of its batch, of which these may be a piece
        let first_row = cx.services.first_row as u32;
        columns.rows.iter_mut().for_each(|row| *row += first_row);
        let mut desc = ColumnDesc::default();
        let mut call = HostCall {
            function: self.function,
            count: count as i32,
            rows: columns.rows.as_ptr() as u64,
            args: columns.descs.as_ptr() as u64,
            results: &raw mut desc as u64,
            computed: 0,
            error: 0,
        };
        cx.services
            .host
            .ok_or_else(|| KernelError::invalid("a call of the host outside a server"))?
            .call(&mut call)?;
        columns.rows.iter_mut().for_each(|row| *row -= first_row);
        let computed = usize::try_from(call.computed)
            .ok()
            .filter(|&computed| computed <= count)
            .ok_or_else(|| {
                KernelError::invalid(format!("the host computed {} of {count}", call.computed))
            })?;
        // the host computes nothing past the row that threw, which ends the
        // query
        for &row in &columns.rows[computed..] {
            let error = RowError::new(ErrorKind::Host, [call.error]);
            cx.failures.fail(row as usize, error)?;
        }
        if computed == 0 {
            out.dense_bytes(cx.rows)?;
            return Ok(());
        }
        // SAFETY: the host described a column of `computed` rows, whose memory
        // stays as it is until the next call.
        unsafe { columns.write(cx, &desc, computed, out) }
    }
}

impl Columns {
    /// Collects the rows of the call: those a reader needs that hold no error.
    fn collect_rows(&mut self, cx: &Cx) -> KernelResult<()> {
        let rows = &mut self.rows;
        rows.clear();
        cx.sel.try_for_each(|row| {
            if !cx.failures.is_failed(row) {
                rows.push(row as u32)?;
            }
            Ok(())
        })
    }

    /// Describes the values the operands have at the rows of the call.
    fn describe(&mut self, cx: &Cx, args: &Args) -> KernelResult<()> {
        self.descs.clear();
        for index in 0..args.len() {
            let ty = args.ty(index)?;
            let vector = args.get(index)?;
            if index == self.operands.len() {
                self.operands.push(Operand {
                    values: Vector::new(vector.width(), self.allocator.clone()),
                    buffer: OutputBuffer::new(self.allocator.clone()),
                })?;
            }
            let Operand { values, buffer } = &mut self.operands[index];
            let vector = if vector.is_scalar() || self.rows.len() == cx.rows {
                vector
            } else {
                gather(vector, &self.rows, values)?;
                values
            };
            self.descs
                .push(buffer.describe(vector, ty, self.rows.len())?)?;
        }
        Ok(())
    }

    /// Writes the results of the first `computed` rows of the call, which
    /// `desc` describes, to `out`.
    ///
    /// # Safety
    /// As for [`input::load`], until the call returns.
    unsafe fn write(
        &mut self,
        cx: &mut Cx,
        desc: &ColumnDesc,
        computed: usize,
        out: &mut Vector,
    ) -> KernelResult<()> {
        if desc.error_count > 0 {
            return Err(KernelError::invalid("a result of the host is an error"));
        }
        let Self { rows, results, failures, .. } = self;
        let mut results_cx = Cx {
            tier: cx.tier,
            rows: computed,
            sel: Sel::All(computed),
            failures,
            ty: cx.ty,
            imms: &[],
            services: cx.services,
        };
        // SAFETY: forwarded to the caller.
        unsafe { input::load(desc, 0, &mut results_cx, results) }?;
        let ty = cx.ty;
        if ty.is_variable() {
            let views = results.per_row::<View>(computed)?;
            let mut next = 0;
            // the rows left are those of the results, in their order
            return compute(cx, false, out, |_, arena| {
                let view = views.at(next);
                next += 1;
                // SAFETY: `load` made the view of memory of the host.
                Ok(unsafe { view.copy_to(ty, arena) }?)
            });
        }
        let width = out.width();
        let target = out.dense_bytes(cx.rows)?;
        for (index, &row) in rows[..computed].iter().enumerate() {
            let index = if results.is_scalar() { 0 } else { index };
            copy_value(results.bytes(), index, target, row as usize, width)?;
        }
        Ok(())
    }
}

/// Copies the values of `vector` at `rows` one after another to `out`.
fn gather(vector: &Vector, rows: &[u32], out: &mut Vector) -> KernelResult<()> {
    let width = vector.width();
    let target = out.dense_bytes(rows.len())?;
    for (index, &row) in rows.iter().enumerate() {
        copy_value(vector.bytes(), row as usize, target, index, width)?;
    }
    Ok(())
}

/// Copies the value `from` of `source` to value `to` of `target`, each of
/// `width` bytes.
fn copy_value(
    source: &[u8],
    from: usize,
    target: &mut [u8],
    to: usize,
    width: usize,
) -> KernelResult<()> {
    source
        .get(from * width..(from + 1) * width)
        .zip(target.get_mut(to * width..(to + 1) * width))
        .map(|(source, target)| target.copy_from_slice(source))
        .ok_or_else(|| KernelError::invalid("a value of a host call past the batch"))
}
