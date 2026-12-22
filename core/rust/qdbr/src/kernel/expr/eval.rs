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

//! The evaluator: walks the tree of a root with an explicit stack and runs
//! each instruction over the rows its readers need.
//!
//! An instruction runs in stages. Stage 0 schedules the operands the
//! instruction reads first, each on its selection; a later stage, which runs
//! once those operands finished, either schedules the next operands on the
//! selections their values decide, or computes the instruction. The stack
//! holds the stages still to run, so the evaluation of one operand, however
//! deep, always completes before the next stage of its reader.
//!
//! The selections that operations such as CASE derive live on a stack of
//! their own, [`Selections`]: an operation pushes them when it derives them
//! and pops them when it completes, after every operand evaluated.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::Failures;
use crate::kernel::expr::input::{self, ColumnDesc};
use crate::kernel::expr::program::{Instr, Program};
use crate::kernel::expr::registry::{Args, Cx, Kernel, Op};
use crate::kernel::expr::rows;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::simd::Tier;

/// The rows an instruction evaluates: all rows of the batch, or a selection
/// of the [`Selections`] stack.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum SelId {
    All,
    Pool(u32),
}

/// The last stage of an operation that evaluated its second operand on a
/// selection it derived, which it pops.
const NARROWED: u16 = 2;
/// The last stage of an operation that evaluated its second operand on its
/// own selection.
const WHOLE: u16 = 3;

/// A stage of an instruction still to run.
#[derive(Copy, Clone)]
struct Frame {
    instr: u16,
    stage: u16,
    sel: SelId,
    /// The depth of the selections stack when the instruction started, for
    /// an operation that derives selections.
    mark: u32,
}

/// A stack of row selections that operations derive and the evaluation of
/// their operands reads. The buffers stay allocated from batch to batch.
pub struct Selections {
    buffers: AcVec<AcVec<u32>>,
    depth: usize,
    allocator: QdbAllocator,
}

impl Selections {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            buffers: AcVec::new_in(allocator.clone()),
            depth: 0,
            allocator,
        }
    }

    fn push(&mut self) -> KernelResult<u32> {
        if self.depth == self.buffers.len() {
            self.buffers.push(AcVec::new_in(self.allocator.clone()))?;
        }
        let id = self.depth;
        if let Some(buffer) = self.buffers.get_mut(id) {
            buffer.clear();
        }
        self.depth += 1;
        Ok(id as u32)
    }

    fn get(&self, id: u32) -> KernelResult<&[u32]> {
        self.buffers
            .get(id as usize)
            .filter(|_| (id as usize) < self.depth)
            .map(|buffer| buffer.as_slice())
            .ok_or_else(|| KernelError::invalid(format!("no selection {id}")))
    }

    fn truncate(&mut self, depth: u32) {
        self.depth = self.depth.min(depth as usize);
    }

    fn depth(&self) -> u32 {
        self.depth as u32
    }

    /// Splits the rows of `from` into two new selections, pushed in order:
    /// the rows whose BOOLEAN value in `condition` is true, then the others.
    /// Returns their ids.
    fn split(
        &mut self,
        tier: Tier,
        from: SelId,
        rows: usize,
        condition: &Vector,
    ) -> KernelResult<(u32, u32)> {
        let hit = self.push()?;
        let miss = self.push()?;
        let (hit_buffer, miss_buffer, sel) = self.split_borrow(hit, miss, from, rows)?;
        rows::split::<u8, _>(
            tier,
            condition,
            sel,
            rows::holds,
            hit_buffer,
            Some(miss_buffer),
        )?;
        Ok((hit, miss))
    }

    /// Splits the rows of `from` into the rows where `value`, of type `ty`,
    /// is present, as COALESCE reads it, then the others, see
    /// [`rows::split_present`].
    fn split_present(
        &mut self,
        tier: Tier,
        from: SelId,
        rows: usize,
        value: &Vector,
        ty: SqlType,
        null: &[u8; 32],
    ) -> KernelResult<(u32, u32)> {
        let hit = self.push()?;
        let miss = self.push()?;
        let (hit_buffer, miss_buffer, sel) = self.split_borrow(hit, miss, from, rows)?;
        rows::split_present(tier, value, ty, null, sel, hit_buffer, miss_buffer)?;
        Ok((hit, miss))
    }

    /// The two buffers `a` and `b`, which are the top two of the stack, and
    /// the rows of `from`, which lies below them.
    fn split_borrow(
        &mut self,
        a: u32,
        b: u32,
        from: SelId,
        rows: usize,
    ) -> KernelResult<(&mut AcVec<u32>, &mut AcVec<u32>, Sel<'_>)> {
        let below = match from {
            SelId::All => 0,
            SelId::Pool(id) => id as usize + 1,
        };
        if a as usize + 1 != b as usize || (a as usize) < below {
            return Err(KernelError::invalid("selections out of order"));
        }
        let (lower, upper) = self.buffers.split_at_mut(a as usize);
        let (first, rest) = upper
            .split_first_mut()
            .ok_or_else(|| KernelError::invalid("no selection to split into"))?;
        let second = rest
            .first_mut()
            .ok_or_else(|| KernelError::invalid("no selection to split into"))?;
        let source = match from {
            SelId::All => Sel::All(rows),
            SelId::Pool(id) => Sel::Rows(
                lower
                    .get(id as usize)
                    .map(|buffer| buffer.as_slice())
                    .ok_or_else(|| KernelError::invalid(format!("no selection {id}")))?,
            ),
        };
        Ok((first, second, source))
    }
}

/// The working memory of an evaluation, which the state keeps from batch
/// to batch.
pub struct Evaluator {
    stack: AcVec<Frame>,
    selections: Selections,
    /// The instruction set the kernels compute with.
    tier: Tier,
}

impl Evaluator {
    pub fn new(allocator: QdbAllocator, tier: Tier) -> Self {
        Self {
            stack: AcVec::new_in(allocator.clone()),
            selections: Selections::new(allocator),
            tier,
        }
    }

    /// Evaluates the tree of `root` over the `rows` rows of the batch.
    /// `fallible` tells for each instruction whether evaluating it can fail
    /// on a row of the batch: an operation whose other operand decides some
    /// rows then leaves those out.
    ///
    /// # Safety
    /// The columns describe memory that stays valid and unchanged for the
    /// evaluation, see [`input::load`].
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn evaluate_root(
        &mut self,
        program: &Program,
        root: u16,
        rows: usize,
        columns: &[ColumnDesc],
        binds: &[[u8; 32]],
        fallible: &[bool],
        vectors: &mut [Vector],
        failures: &mut Failures,
    ) -> KernelResult<()> {
        let is_fallible = |instr: u16| fallible.get(instr as usize).copied().unwrap_or(true);
        self.stack.clear();
        self.selections.truncate(0);
        self.stack
            .push(Frame { instr: root, stage: 0, sel: SelId::All, mark: 0 })?;
        while let Some(&frame) = self.stack.as_slice().last() {
            self.stack.truncate(self.stack.len() - 1);
            let instr = program.instr(frame.instr as usize)?;
            let args = program.args(instr);
            match instr.op {
                Op::Column { index } => {
                    let desc = columns.get(index as usize).ok_or_else(|| {
                        KernelError::invalid(format!("the batch has no column {index}"))
                    })?;
                    let sel = self.sel(frame.sel, rows)?;
                    let out = vector_mut(vectors, frame.instr)?;
                    // SAFETY: forwarded to the caller.
                    unsafe { input::load(desc, index, instr.ty, rows, sel, out, failures) }?;
                }
                Op::Constant { offset } => {
                    let width = out_width(vectors, frame.instr)?;
                    let start = offset as usize;
                    let value = program
                        .pool()
                        .get(start..start + width)
                        .ok_or_else(|| KernelError::invalid("constant out of the pool"))?;
                    vector_mut(vectors, frame.instr)?.set_scalar_bytes(value)?;
                }
                Op::Bind { slot } => {
                    let width = out_width(vectors, frame.instr)?;
                    let value = binds
                        .get(slot as usize)
                        .ok_or_else(|| KernelError::invalid(format!("no bind slot {slot}")))?;
                    vector_mut(vectors, frame.instr)?.set_scalar_bytes(&value[..width])?;
                }
                Op::Kernel(kernel) => {
                    if frame.stage == 0 {
                        self.then(frame, 1)?;
                        // the stack pops the first operand first
                        for &arg in args.iter().rev() {
                            self.operand(arg, frame.sel)?;
                        }
                    } else {
                        self.run(kernel, frame, instr, program, rows, vectors, failures)?;
                    }
                }
                Op::Reversed(kernel) => {
                    if frame.stage == 0 {
                        self.then(frame, 1)?;
                        for &arg in args.iter() {
                            self.operand(arg, frame.sel)?;
                        }
                    } else {
                        self.run(kernel, frame, instr, program, rows, vectors, failures)?;
                    }
                }
                Op::Fixed { value } => {
                    let width = out_width(vectors, frame.instr)?;
                    vector_mut(vectors, frame.instr)?.set_scalar_bytes(&value[..width])?;
                }
                Op::Guarded { kernel, first, guard } => {
                    let first = first as usize;
                    let first_arg = arg_at(args, first)?;
                    let second_arg = arg_at(args, 1 - first.min(1))?;
                    match frame.stage {
                        0 => {
                            self.then(frame, 1)?;
                            self.operand(first_arg, frame.sel)?;
                        }
                        1 => {
                            if is_fallible(second_arg) {
                                let mark = self.selections.depth();
                                let id = self.selections.push()?;
                                let tier = self.tier;
                                let (sel_rows, buffer) = self.sel_and_top(frame.sel, rows, id)?;
                                guard(tier, vector(vectors, first_arg)?, sel_rows, buffer)?;
                                self.stack.push(Frame { stage: NARROWED, mark, ..frame })?;
                                self.operand(second_arg, SelId::Pool(id))?;
                            } else {
                                self.then(frame, WHOLE)?;
                                self.operand(second_arg, frame.sel)?;
                            }
                        }
                        _ => {
                            self.run(kernel, frame, instr, program, rows, vectors, failures)?;
                            if frame.stage == NARROWED {
                                self.selections.truncate(frame.mark);
                            }
                        }
                    }
                }
                Op::And | Op::Or => {
                    let is_and = matches!(instr.op, Op::And);
                    let left = arg_at(args, 0)?;
                    let right = arg_at(args, 1)?;
                    match frame.stage {
                        0 => {
                            self.then(frame, 1)?;
                            self.operand(left, frame.sel)?;
                        }
                        1 => {
                            if is_fallible(right) {
                                let mark = self.selections.depth();
                                let (hit, miss) = self.selections.split(
                                    self.tier,
                                    frame.sel,
                                    rows,
                                    vector(vectors, left)?,
                                )?;
                                self.stack.push(Frame { stage: NARROWED, mark, ..frame })?;
                                // AND reads its right operand where its left is
                                // true, OR where its left is not.
                                self.operand(right, SelId::Pool(if is_and { hit } else { miss }))?;
                            } else {
                                self.then(frame, WHOLE)?;
                                self.operand(right, frame.sel)?;
                            }
                        }
                        _ => {
                            logic(self.tier, is_and, rows, vectors, frame.instr, left, right)?;
                            if frame.stage == NARROWED {
                                self.selections.truncate(frame.mark);
                            }
                        }
                    }
                }
                Op::Case { has_else, null } => {
                    self.case(frame, args, has_else, &null, rows, vectors)?;
                }
                Op::Coalesce { null } => {
                    self.coalesce(frame, args, instr.ty, &null, rows, vectors)?;
                }
                Op::Forward => {
                    return Err(KernelError::invalid(format!(
                        "instruction {} forwards its argument, which the builder resolves",
                        frame.instr
                    )));
                }
            }
        }
        Ok(())
    }

    /// The stages of a CASE: after the condition of arm `k`, split its rows;
    /// after the value of arm `k`, schedule the next condition or the else
    /// value; after the last, merge.
    #[allow(clippy::too_many_arguments)]
    fn case(
        &mut self,
        frame: Frame,
        args: &[u16],
        has_else: bool,
        null: &[u8; 32],
        rows: usize,
        vectors: &mut [Vector],
    ) -> KernelResult<()> {
        let arms = (args.len() - has_else as usize) / 2;
        let stage = frame.stage as usize;
        // the rows no earlier condition kept, which condition `k` reads
        let remaining = |k: usize| -> SelId {
            if k == 0 {
                frame.sel
            } else {
                SelId::Pool(frame.mark + 2 * (k as u32 - 1) + 1)
            }
        };
        if stage == 0 {
            let mark = self.selections.depth();
            self.stack.push(Frame { stage: 1, mark, ..frame })?;
            if arms == 0 {
                return Ok(());
            }
            return self.operand(arg_at(args, 0)?, frame.sel);
        }
        let k = (stage - 1) / 2;
        if stage % 2 == 1 && k < arms {
            // condition k evaluated: split its rows
            let condition = arg_at(args, 2 * k)?;
            if self.selections.depth() != frame.mark + 2 * k as u32 {
                return Err(KernelError::invalid("CASE selections out of order"));
            }
            let (hit, _) = self.selections.split(
                self.tier,
                remaining(k),
                rows,
                vector(vectors, condition)?,
            )?;
            self.then(frame, (2 * k + 2) as u16)?;
            return self.operand(arg_at(args, 2 * k + 1)?, SelId::Pool(hit));
        }
        if stage.is_multiple_of(2) && k < arms {
            // value k evaluated
            let next = k + 1;
            if next < arms {
                self.then(frame, (2 * next + 1) as u16)?;
                return self.operand(arg_at(args, 2 * next)?, remaining(next));
            }
            if has_else {
                self.then(frame, (2 * arms + 1) as u16)?;
                return self.operand(arg_at(args, 2 * arms)?, remaining(arms));
            }
        }
        // merge: the else value or NULL where no condition held, then each arm
        let width = out_width(vectors, frame.instr)?;
        let rest = remaining(arms);
        let (before, after) = vectors.split_at_mut(frame.instr as usize);
        let out = after
            .first_mut()
            .ok_or_else(|| KernelError::invalid("no CASE vector"))?;
        out.dense_bytes(rows)?;
        let rest_rows = self.sel(rest, rows)?;
        if has_else {
            let value = before
                .get(arg_at(args, 2 * arms)? as usize)
                .ok_or_else(|| KernelError::invalid("no CASE else value"))?;
            rows::scatter(self.tier, out, width, value, rest_rows)?;
        } else {
            rows::fill(self.tier, out, width, &null[..width], rest_rows)?;
        }
        for k in 0..arms {
            let hit = self.sel(SelId::Pool(frame.mark + 2 * k as u32), rows)?;
            let value = before
                .get(arg_at(args, 2 * k + 1)? as usize)
                .ok_or_else(|| KernelError::invalid("no CASE value"))?;
            rows::scatter(self.tier, out, width, value, hit)?;
        }
        self.selections.truncate(frame.mark);
        Ok(())
    }

    /// The stages of a COALESCE: after value `k`, split its rows into those
    /// where it is present and the others, which value `k + 1` reads; after
    /// the last, merge. As Java's batch kernel, the last value counts where
    /// no other is present, except that past two values a FLOAT or DOUBLE
    /// that is not finite reads as NULL.
    fn coalesce(
        &mut self,
        frame: Frame,
        args: &[u16],
        ty: SqlType,
        null: &[u8; 32],
        rows: usize,
        vectors: &mut [Vector],
    ) -> KernelResult<()> {
        let n = args.len();
        let stage = frame.stage as usize;
        // the rows where no earlier value is present, which value `k` reads
        let remaining = |k: usize| -> SelId {
            if k == 0 {
                frame.sel
            } else {
                SelId::Pool(frame.mark + 2 * (k as u32 - 1) + 1)
            }
        };
        if n == 0 {
            return Err(KernelError::invalid("COALESCE of no values"));
        }
        if stage == 0 {
            let mark = self.selections.depth();
            self.stack.push(Frame { stage: 1, mark, ..frame })?;
            return self.operand(arg_at(args, 0)?, frame.sel);
        }
        let k = stage - 1;
        if k + 1 < n {
            // value k evaluated: split its rows
            if self.selections.depth() != frame.mark + 2 * k as u32 {
                return Err(KernelError::invalid("COALESCE selections out of order"));
            }
            let value = vector(vectors, arg_at(args, k)?)?;
            let (_, absent) =
                self.selections
                    .split_present(self.tier, remaining(k), rows, value, ty, null)?;
            self.then(frame, (stage + 1) as u16)?;
            return self.operand(arg_at(args, k + 1)?, SelId::Pool(absent));
        }
        // merge: the last value where no other is present, then each other
        let width = out_width(vectors, frame.instr)?;
        let (before, after) = vectors.split_at_mut(frame.instr as usize);
        let out = after
            .first_mut()
            .ok_or_else(|| KernelError::invalid("no COALESCE vector"))?;
        out.dense_bytes(rows)?;
        let last = before
            .get(arg_at(args, n - 1)? as usize)
            .ok_or_else(|| KernelError::invalid("no COALESCE value"))?;
        let rest = self.sel(remaining(n - 1), rows)?;
        rows::scatter(self.tier, out, width, last, rest)?;
        if n > 2 {
            match ty.tag() {
                tag::FLOAT => rows::nullify_infinite::<f32>(self.tier, out, rest, f32::NAN)?,
                tag::DOUBLE => rows::nullify_infinite::<f64>(self.tier, out, rest, f64::NAN)?,
                _ => {}
            }
        }
        for k in 0..n - 1 {
            let present = self.sel(SelId::Pool(frame.mark + 2 * k as u32), rows)?;
            let value = before
                .get(arg_at(args, k)? as usize)
                .ok_or_else(|| KernelError::invalid("no COALESCE value"))?;
            rows::scatter(self.tier, out, width, value, present)?;
        }
        self.selections.truncate(frame.mark);
        Ok(())
    }

    fn then(&mut self, frame: Frame, stage: u16) -> KernelResult<()> {
        self.stack.push(Frame { stage, ..frame })?;
        Ok(())
    }

    fn operand(&mut self, instr: u16, sel: SelId) -> KernelResult<()> {
        self.stack.push(Frame { instr, stage: 0, sel, mark: 0 })?;
        Ok(())
    }

    fn sel(&self, id: SelId, rows: usize) -> KernelResult<Sel<'_>> {
        Ok(match id {
            SelId::All => Sel::All(rows),
            SelId::Pool(id) => Sel::Rows(self.selections.get(id)?),
        })
    }

    /// The rows of `sel` and the buffer of selection `top`, the top of the
    /// stack, which lies above `sel`.
    fn sel_and_top(
        &mut self,
        sel: SelId,
        rows: usize,
        top: u32,
    ) -> KernelResult<(Sel<'_>, &mut AcVec<u32>)> {
        let (lower, upper) = self.selections.buffers.split_at_mut(top as usize);
        let buffer = upper
            .first_mut()
            .ok_or_else(|| KernelError::invalid("no selection to fill"))?;
        let sel = match sel {
            SelId::All => Sel::All(rows),
            SelId::Pool(id) => Sel::Rows(
                lower
                    .get(id as usize)
                    .map(|buffer| buffer.as_slice())
                    .ok_or_else(|| KernelError::invalid(format!("no selection {id}")))?,
            ),
        };
        Ok((sel, buffer))
    }

    #[allow(clippy::too_many_arguments)]
    fn run(
        &self,
        kernel: Kernel,
        frame: Frame,
        instr: &Instr,
        program: &Program,
        rows: usize,
        vectors: &mut [Vector],
        failures: &mut Failures,
    ) -> KernelResult<()> {
        let sel = self.sel(frame.sel, rows)?;
        let (before, after) = vectors.split_at_mut(frame.instr as usize);
        let out = after.first_mut().ok_or_else(|| {
            KernelError::invalid(format!("no vector for instruction {}", frame.instr))
        })?;
        let mut cx = Cx {
            tier: self.tier,
            rows,
            sel,
            failures,
            ty: instr.ty,
            imms: program.imms(instr),
        };
        let args = Args { vectors: before, indexes: program.args(instr) };
        (kernel.run)(&mut cx, &args, out)
    }
}

fn arg_at(args: &[u16], index: usize) -> KernelResult<u16> {
    args.get(index)
        .copied()
        .ok_or_else(|| KernelError::invalid(format!("no argument {index}")))
}

fn vector(vectors: &[Vector], instr: u16) -> KernelResult<&Vector> {
    vectors
        .get(instr as usize)
        .ok_or_else(|| KernelError::invalid(format!("no vector for instruction {instr}")))
}

fn vector_mut(vectors: &mut [Vector], instr: u16) -> KernelResult<&mut Vector> {
    vectors
        .get_mut(instr as usize)
        .ok_or_else(|| KernelError::invalid(format!("no vector for instruction {instr}")))
}

fn out_width(vectors: &[Vector], instr: u16) -> KernelResult<usize> {
    Ok(vector(vectors, instr)?.width())
}

/// Writes BOOLEAN AND or OR of two operands. The right operand holds no
/// value at a row whose left operand decides the result, so the result reads
/// it only where the left does not.
fn logic(
    tier: Tier,
    is_and: bool,
    rows: usize,
    vectors: &mut [Vector],
    out: u16,
    left: u16,
    right: u16,
) -> KernelResult<()> {
    let (before, after) = vectors.split_at_mut(out as usize);
    let out = after
        .first_mut()
        .ok_or_else(|| KernelError::invalid("no logic vector"))?;
    let left = before
        .get(left as usize)
        .ok_or_else(|| KernelError::invalid("no left operand"))?;
    let right = before
        .get(right as usize)
        .ok_or_else(|| KernelError::invalid("no right operand"))?;
    rows::logic(tier, is_and, rows, left, right, out)
}
