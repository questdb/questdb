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
use crate::kernel::expr::keyed::KeyTables;
use crate::kernel::expr::ops::blend;
use crate::kernel::expr::ops::kernels::sparse;
use crate::kernel::expr::prepared::DriverKernel;
use crate::kernel::expr::program::{Instr, Program, HEAVY};
use crate::kernel::expr::registry::{Args, Cx, Op};
use crate::kernel::expr::rows;
use crate::kernel::expr::services::Services;
use crate::kernel::expr::slots::Slots;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::simd::Tier;

/// What an evaluation reads.
#[derive(Copy, Clone)]
pub struct Batch<'a> {
    pub program: &'a Program,
    pub slots: &'a Slots,
    pub columns: &'a [ColumnDesc],
    pub rows: usize,
    /// For each instruction, whether evaluating it can fail on a row of the
    /// batch: an operation whose other operand decides some rows then leaves
    /// those out.
    pub fallible: &'a [bool],
    /// Whether a column holds errors.
    pub has_input_errors: bool,
    /// The values that depend on a symbol alone, by key, unless the batch is
    /// that of the keys.
    pub keyed: Option<&'a KeyTables>,
    pub services: Services<'a>,
    /// Whether the calls of the program's order ran, see [`Evaluator::draw`].
    pub is_drawn: bool,
}

impl Batch<'_> {
    /// Whether every instruction in the tree of `instr` evaluates on the rows of
    /// `instr`, see [`Instr::levels`].
    fn is_straight(&self, instr: &Instr) -> bool {
        instr.levels > 0 && (instr.levels == 1 || !self.has_input_errors)
    }
}

/// What an evaluation writes, and its driver keeps from batch to batch.
pub struct Memory {
    /// The values of each instruction.
    pub vectors: AcVec<Vector>,
    /// The driver's part of each kernel the program prepares.
    pub kernels: AcVec<DriverKernel>,
    pub failures: Failures,
}

/// A vector for each instruction of `program`, none of which holds a value,
/// that takes the memory of its values from `allocator`.
fn vectors(program: &Program, allocator: &QdbAllocator) -> KernelResult<AcVec<Vector>> {
    let instrs = program.instrs();
    let mut vectors = AcVec::with_capacity_in(instrs.len(), program.allocator().clone())?;
    for instr in instrs {
        let width = instr
            .ty
            .vector_width()
            .ok_or_else(|| KernelError::invalid(format!("{} has no values", instr.ty)))?;
        vectors.push(Vector::new(width, allocator.clone()))?;
    }
    Ok(vectors)
}

impl Memory {
    /// The memory of the evaluations of `program`, which takes that of their
    /// values from `allocator`.
    pub fn new(program: &Program, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut kernels = AcVec::new_in(program.allocator().clone());
        kernels.resize_with(program.preparations().len(), DriverKernel::default)?;
        Ok(Self {
            vectors: vectors(program, allocator)?,
            kernels,
            failures: Failures::new(allocator.clone()),
        })
    }

    /// Frees the values, and takes the memory of the next ones from `allocator`.
    pub fn renew(&mut self, allocator: &QdbAllocator) {
        for vector in self.vectors.iter_mut() {
            *vector = Vector::new(vector.width(), allocator.clone());
        }
        self.kernels.fill_with(DriverKernel::default);
        self.failures = Failures::new(allocator.clone());
    }

    /// Starts an evaluation, which ends every value and every error of the
    /// last one.
    pub fn begin(&mut self) {
        self.vectors.iter_mut().for_each(Vector::begin);
        self.failures.clear();
    }
}

/// The rows an instruction evaluates: all rows of the batch, or a selection
/// of the [`Selections`] stack.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum SelId {
    All,
    Pool(u32),
}

/// The last stage of an operation that evaluated its later operands on a
/// selection it derived, which it pops.
const NARROWED: u16 = 2;
/// The last stage of an operation that evaluated its later operands on its
/// own selection.
const WHOLE: u16 = 3;
/// The last stage of a CASE, a CHOOSE or a COALESCE that evaluated all its
/// operands on its own selection.
const BLENDED: u16 = u16::MAX - 1;
/// How many light kernels compute the operands that a CASE, a CHOOSE or a
/// COALESCE evaluates at the rows of other arms too, and the right operand of an AND or
/// an OR at rows its left one decides, for less than it costs to leave those
/// rows out.
const BLENDED_WORK: u16 = 8;
/// The work of finding the rows of the arms among `args`: a CHOOSE compares its
/// first argument with the number of each, and the conditions of a CASE are
/// arguments themselves.
fn arms_to_find(op: &Op, args: &[u16]) -> u16 {
    match op {
        Op::Choose { .. } => args.len() as u16,
        _ => 0,
    }
}

/// The last stage of an instruction whose value a table holds by key.
const KEYED: u16 = u16::MAX;

/// A stage of an instruction still to run.
#[derive(Copy, Clone)]
struct Frame {
    instr: u16,
    stage: u16,
    sel: SelId,
    /// The depth of the selections stack when the instruction started, for
    /// an operation that derives selections.
    mark: u32,
    /// The first stage of a [`Op::Staged`] that has not dropped its rows.
    tested: u16,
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
        rows::split_present(tier, value, ty, null, sel, hit_buffer, Some(miss_buffer))?;
        Ok((hit, miss))
    }

    /// Splits the rows of `from` into new selections, pushed in order: those of
    /// each index below `count` in `index`, an INT, then the others.
    fn split_by_index(
        &mut self,
        from: SelId,
        rows: usize,
        index: &Vector,
        count: usize,
    ) -> KernelResult<()> {
        let mark = self.depth();
        for _ in 0..=count {
            self.push()?;
        }
        let (lower, upper) = self.buffers.split_at_mut(mark as usize);
        let sel = match from {
            SelId::All => Sel::All(rows),
            SelId::Pool(id) => Sel::Rows(
                lower
                    .get(id as usize)
                    .map(|buffer| buffer.as_slice())
                    .ok_or_else(|| KernelError::invalid(format!("no selection {id}")))?,
            ),
        };
        let index = index.per_row::<i32>(rows)?;
        // a negative index is past them all
        let arm = |row: usize| (index.at(row) as u32 as usize).min(count);
        sel.try_for_each(|row| match upper.get_mut(arm(row)) {
            Some(buffer) => Ok(buffer.push(row as u32)?),
            None => Err(KernelError::invalid("no selection to split into")),
        })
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
    allocator: QdbAllocator,
}

impl Evaluator {
    pub fn tier(&self) -> Tier {
        self.tier
    }

    pub fn new(allocator: QdbAllocator, tier: Tier) -> Self {
        Self {
            stack: AcVec::new_in(allocator.clone()),
            selections: Selections::new(allocator.clone()),
            tier,
            allocator,
        }
    }

    /// Evaluates the tree of `root` over the rows of `batch`.
    ///
    /// # Safety
    /// The columns describe memory that stays valid and unchanged for the
    /// evaluation, see [`input::load`].
    pub unsafe fn evaluate(
        &mut self,
        root: u16,
        batch: &Batch,
        memory: &mut Memory,
    ) -> KernelResult<()> {
        let instr = batch.program.instr(root as usize)?;
        if batch.is_straight(instr) {
            let Memory { vectors, failures, .. } = memory;
            let sel = Sel::All(batch.rows);
            // SAFETY: forwarded to the caller.
            return unsafe { straight(self.tier, root, instr, sel, batch, vectors, failures) };
        }
        self.selections.truncate(0);
        // SAFETY: forwarded to the caller.
        unsafe { self.walk(root, SelId::All, batch, memory) }
    }

    /// Evaluates the tree of `root` for the row `row` alone. The vectors keep
    /// the values of the rows that evaluated before in the same evaluation.
    ///
    /// # Safety
    /// As for [`Evaluator::evaluate`].
    unsafe fn evaluate_row(
        &mut self,
        root: u16,
        row: u32,
        batch: &Batch,
        memory: &mut Memory,
    ) -> KernelResult<()> {
        self.selections.truncate(0);
        let id = self.selections.push()?;
        if let Some(buffer) = self.selections.buffers.get_mut(id as usize) {
            buffer.push(row)?;
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.walk(root, SelId::Pool(id), batch, memory) }
    }

    /// Evaluates the roots that hold the calls of the program's order for one
    /// row after another. Their failures are those of each row in turn.
    ///
    /// # Safety
    /// As for [`Evaluator::evaluate`].
    pub unsafe fn evaluate_by_row(
        &mut self,
        batch: &Batch,
        memory: &mut Memory,
    ) -> KernelResult<()> {
        let program = batch.program;
        for row in 0..batch.rows as u32 {
            for root in program.order().roots() {
                memory.failures.begin_root(root)?;
                let instr = arg_at(program.roots(), root as usize)?;
                // SAFETY: forwarded to the caller.
                unsafe { self.evaluate_row(instr, row, batch, memory) }?;
            }
        }
        Ok(())
    }

    /// Runs the calls of the program's order for one row after another, so
    /// that a batch with [`Batch::is_drawn`] reads their values. The failures
    /// among them wait for their roots.
    pub fn draw(&mut self, batch: &Batch, memory: &mut Memory) -> KernelResult<()> {
        let program = batch.program;
        let Memory { vectors, kernels, failures } = memory;
        for row in 0..batch.rows as u32 {
            let mut root = None;
            for call in program.order().calls() {
                if root != Some(call.root) {
                    root = Some(call.root);
                    failures.begin_root(call.root)?;
                }
                let instr = program.instr(call.instr as usize)?;
                self.run_prepared(
                    call.instr,
                    instr,
                    Sel::Rows(&[row]),
                    batch,
                    vectors,
                    kernels,
                    failures,
                )?;
            }
        }
        failures.hold();
        Ok(())
    }

    unsafe fn walk(
        &mut self,
        root: u16,
        sel: SelId,
        batch: &Batch,
        memory: &mut Memory,
    ) -> KernelResult<()> {
        let &Batch {
            program, rows, fallible, keyed, services, is_drawn, ..
        } = batch;
        let Memory { vectors, kernels, failures } = memory;
        let is_fallible = |instr: u16| fallible.get(instr as usize).copied().unwrap_or(true);
        let work_of = |instr: u16| {
            program
                .instrs()
                .get(instr as usize)
                .map_or(HEAVY, |i| i.work)
        };
        self.stack.clear();
        self.operand(root, sel)?;
        while let Some(&frame) = self.stack.as_slice().last() {
            self.stack.truncate(self.stack.len() - 1);
            let instr = program.instr(frame.instr as usize)?;
            if batch.is_straight(instr) {
                let sel = self.sel(frame.sel, rows)?;
                // SAFETY: forwarded to the caller.
                unsafe { straight(self.tier, frame.instr, instr, sel, batch, vectors, failures) }?;
                continue;
            }
            let args = program.args(instr);
            if let (Some(site), Some(keyed)) = (instr.site, keyed) {
                if let Some(table) = keyed.ready(site) {
                    let keys = program.site(site)?.keys;
                    if frame.stage == 0 {
                        self.then(frame, KEYED)?;
                        self.operand(keys, frame.sel)?;
                    } else {
                        let (before, after) = vectors.split_at_mut(frame.instr as usize);
                        let keys = vector(before, keys)?;
                        let out = vector_mut(after, 0)?;
                        let sel = self.sel(frame.sel, rows)?;
                        let mut cx = Cx {
                            tier: self.tier,
                            rows,
                            sel,
                            failures,
                            ty: instr.ty,
                            imms: &[],
                            services,
                        };
                        table.read(&mut cx, keys, out)?;
                    }
                    continue;
                }
            }
            match instr.op {
                Op::Kernel(kernel) => {
                    if frame.stage == 0 {
                        self.then(frame, 1)?;
                        // the stack pops the first operand first
                        for &arg in args.iter().rev() {
                            self.operand(arg, frame.sel)?;
                        }
                    } else {
                        self.run(frame, instr, batch, vectors, failures, kernel.run)?;
                    }
                }
                Op::Reversed(kernel) => {
                    if frame.stage == 0 {
                        self.then(frame, 1)?;
                        for &arg in args.iter() {
                            self.operand(arg, frame.sel)?;
                        }
                    } else {
                        self.run(frame, instr, batch, vectors, failures, kernel.run)?;
                    }
                }
                Op::Ordered(_) if is_drawn => {}
                Op::Prepared(preparer) | Op::Ordered(preparer) => {
                    if frame.stage == 0 && reads_operands(program, kernels, frame.instr)? {
                        self.then(frame, 1)?;
                        for (index, &arg) in args.iter().enumerate().rev() {
                            if !preparer.setup.contains(index) {
                                self.operand(arg, frame.sel)?;
                            }
                        }
                    } else {
                        let sel = self.sel(frame.sel, rows)?;
                        self.run_prepared(
                            frame.instr,
                            instr,
                            sel,
                            batch,
                            vectors,
                            kernels,
                            failures,
                        )?;
                    }
                }
                Op::Guarded { kernel, first, guard } => {
                    let first_arg = arg_at(args, first as usize)?;
                    // the stack pops the first of them first
                    let others = args
                        .iter()
                        .enumerate()
                        .rev()
                        .filter(|(index, _)| *index != first as usize)
                        .map(|(_, &arg)| arg);
                    match frame.stage {
                        0 => {
                            self.then(frame, 1)?;
                            self.operand(first_arg, frame.sel)?;
                        }
                        1 => {
                            let sel = if others.clone().any(is_fallible) {
                                let mark = self.selections.depth();
                                let id = self.selections.push()?;
                                let tier = self.tier;
                                let (sel_rows, buffer) = self.sel_and_top(frame.sel, rows, id)?;
                                guard(tier, vector(vectors, first_arg)?, sel_rows, buffer)?;
                                self.stack.push(Frame { stage: NARROWED, mark, ..frame })?;
                                SelId::Pool(id)
                            } else {
                                self.then(frame, WHOLE)?;
                                frame.sel
                            };
                            for other in others {
                                self.operand(other, sel)?;
                            }
                        }
                        _ => {
                            self.run(frame, instr, batch, vectors, failures, kernel.run)?;
                            if frame.stage == NARROWED {
                                self.selections.truncate(frame.mark);
                            }
                        }
                    }
                }
                Op::Staged { kernel, staging } => {
                    let stage = frame.stage as usize;
                    let mark = if stage == 0 {
                        self.selections.depth()
                    } else {
                        frame.mark
                    };
                    let operand = |at| {
                        (staging.operand)(stage, at).and_then(|index| args.get(index).copied())
                    };
                    let count = (0..).map_while(operand).count();
                    if count == 0 {
                        self.run(frame, instr, batch, vectors, failures, kernel.run)?;
                        self.selections.truncate(mark);
                        continue;
                    }
                    // the rows the stages before left open
                    let mut sel = match self.selections.depth() {
                        depth if depth > mark => SelId::Pool(depth - 1),
                        _ => frame.sel,
                    };
                    let mut tested = frame.tested;
                    if stage > 0 && (0..count).filter_map(operand).any(is_fallible) {
                        let id = self.selections.push()?;
                        let tier = self.tier;
                        let (open, buffer) = self.sel_and_top(sel, rows, id)?;
                        let args = Args::of(program, instr, vectors);
                        let stages = tested as usize..stage;
                        (staging.keep)(tier, &args, stages, rows, open, buffer)?;
                        sel = SelId::Pool(id);
                        tested = frame.stage;
                    }
                    self.stack
                        .push(Frame { stage: frame.stage + 1, mark, tested, ..frame })?;
                    // the stack pops the first operand first
                    for arg in (0..count).rev().filter_map(operand) {
                        self.operand(arg, sel)?;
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
                            if is_fallible(right) || work_of(right) > BLENDED_WORK {
                                let mark = self.selections.depth();
                                let id = self.selections.push()?;
                                let tier = self.tier;
                                let (sel_rows, buffer) = self.sel_and_top(frame.sel, rows, id)?;
                                // AND reads its right operand where its left is
                                // true, OR where its left is not.
                                let decided = if is_and { 0 } else { u64::MAX };
                                let condition = vector(vectors, left)?;
                                rows::split::<u8, _>(
                                    tier,
                                    condition,
                                    sel_rows,
                                    #[inline(always)]
                                    |value| rows::holds(value) ^ decided,
                                    buffer,
                                    None,
                                )?;
                                self.stack.push(Frame { stage: NARROWED, mark, ..frame })?;
                                self.operand(right, SelId::Pool(id))?;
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
                Op::Case { .. } | Op::Choose { .. } | Op::Coalesce { .. }
                    if frame.stage == BLENDED =>
                {
                    self.run(
                        frame,
                        instr,
                        batch,
                        vectors,
                        failures,
                        |cx, args, out| match instr.op {
                            Op::Case { has_else, null } => {
                                blend::case(cx, args, out, has_else, &null)
                            }
                            Op::Choose { has_else, null } => {
                                blend::choose(cx, args, out, has_else, &null)
                            }
                            Op::Coalesce { null } => blend::coalesce(cx, args, out, &null),
                            _ => Err(KernelError::invalid("no values to choose from")),
                        },
                    )?;
                }
                Op::Case { .. } | Op::Choose { .. } | Op::Coalesce { .. }
                    if frame.stage == 0
                        && args
                            .iter()
                            .skip(1)
                            .fold(arms_to_find(&instr.op, args), |work, &arg| {
                                work.saturating_add(work_of(arg))
                            })
                            <= BLENDED_WORK
                        && !args.iter().skip(1).any(|&arg| is_fallible(arg))
                        && sparse(self.sel(frame.sel, rows)?, rows).is_none() =>
                {
                    self.then(frame, BLENDED)?;
                    for &arg in args.iter().rev() {
                        self.operand(arg, frame.sel)?;
                    }
                }
                Op::Case { has_else, null } => {
                    self.case(frame, args, has_else, &null, rows, vectors)?;
                }
                Op::Coalesce { null } => {
                    self.coalesce(frame, args, instr.ty, &null, rows, vectors)?;
                }
                Op::Choose { has_else, null } => {
                    self.choose(frame, args, has_else, &null, rows, vectors)?;
                }
                Op::Let => match frame.stage {
                    0 => {
                        self.then(frame, 1)?;
                        self.operand(arg_at(args, 0)?, frame.sel)?;
                    }
                    1 => {
                        self.then(frame, 2)?;
                        self.operand(arg_at(args, 1)?, frame.sel)?;
                    }
                    _ => alias(vectors, frame.instr, arg_at(args, 1)?)?,
                },
                // the builder resolves the last two, and leaves are straight
                Op::Column { .. }
                | Op::Constant { .. }
                | Op::ConstantList { .. }
                | Op::Bind { .. }
                | Op::BindList { .. }
                | Op::Fixed { .. }
                | Op::Ref
                | Op::Forward
                | Op::Through(_) => {
                    return Err(KernelError::invalid(format!(
                        "instruction {} evaluates no operand",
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
        let rest = if has_else {
            Some(arg_at(args, 2 * arms)?)
        } else {
            None
        };
        let hits = (0..arms).map(|k| {
            let hit = SelId::Pool(frame.mark + 2 * k as u32);
            (arg_at(args, 2 * k + 1), hit)
        });
        self.merge(frame, (rest, remaining(arms)), hits, null, rows, vectors)?;
        self.selections.truncate(frame.mark);
        Ok(())
    }

    /// The stages of a CHOOSE: after the index, split its rows by arm and
    /// schedule each arm that has any; then merge.
    fn choose(
        &mut self,
        frame: Frame,
        args: &[u16],
        has_else: bool,
        null: &[u8; 32],
        rows: usize,
        vectors: &mut [Vector],
    ) -> KernelResult<()> {
        let arms = args.len().saturating_sub(1 + has_else as usize);
        // the rows of arm `k`, and past the arms those that choose none
        let chosen = |k: usize| SelId::Pool(frame.mark + k as u32);
        match frame.stage {
            0 => {
                let mark = self.selections.depth();
                self.stack.push(Frame { stage: 1, mark, ..frame })?;
                self.operand(arg_at(args, 0)?, frame.sel)
            }
            1 => {
                let index = vector(vectors, arg_at(args, 0)?)?;
                self.selections
                    .split_by_index(frame.sel, rows, index, arms)?;
                self.then(frame, 2)?;
                for k in 0..arms + has_else as usize {
                    if !self.sel(chosen(k), rows)?.is_empty() {
                        self.operand(arg_at(args, k + 1)?, chosen(k))?;
                    }
                }
                Ok(())
            }
            _ => {
                let rest = if has_else {
                    Some(arg_at(args, arms + 1)?)
                } else {
                    None
                };
                let hits = (0..arms).map(|k| (arg_at(args, k + 1), chosen(k)));
                self.merge(frame, (rest, chosen(arms)), hits, null, rows, vectors)?;
                self.selections.truncate(frame.mark);
                Ok(())
            }
        }
    }

    /// Writes the vector of `frame`, a choice between values: at the rows of
    /// `rest` its value, or NULL when it has none, and at the rows of each hit
    /// its value. A value no row chose has none.
    fn merge(
        &self,
        frame: Frame,
        rest: (Option<u16>, SelId),
        hits: impl Iterator<Item = (KernelResult<u16>, SelId)>,
        null: &[u8; 32],
        rows: usize,
        vectors: &mut [Vector],
    ) -> KernelResult<()> {
        let width = out_width(vectors, frame.instr)?;
        let (before, after) = vectors.split_at_mut(frame.instr as usize);
        let out = vector_mut(after, 0)?;
        out.dense_bytes(rows)?;
        let (value, sel) = rest;
        let sel = self.sel(sel, rows)?;
        match value {
            _ if sel.is_empty() => {}
            Some(value) => rows::scatter(self.tier, out, width, vector(before, value)?, sel)?,
            None => rows::fill(self.tier, out, width, &null[..width], sel)?,
        }
        for (value, sel) in hits {
            let sel = self.sel(sel, rows)?;
            if !sel.is_empty() {
                rows::scatter(self.tier, out, width, vector(before, value?)?, sel)?;
            }
        }
        Ok(())
    }

    /// The stages of a COALESCE: after value `k`, split its rows into those
    /// where it is present and the others, which value `k + 1` reads; after
    /// the last, merge. As in Java, the last value counts where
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
        self.stack
            .push(Frame { instr, stage: 0, sel, mark: 0, tested: 0 })?;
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

    /// Computes the vector of `instr` with `compute`, its kernel.
    fn run(
        &self,
        frame: Frame,
        instr: &Instr,
        batch: &Batch,
        vectors: &mut [Vector],
        failures: &mut Failures,
        compute: impl FnOnce(&mut Cx, &Args, &mut Vector) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let sel = self.sel(frame.sel, batch.rows)?;
        let mut cx = context(self.tier, sel, batch, failures);
        run_in(&mut cx, frame.instr, instr, batch, vectors, compute)
    }

    /// Computes the rows `sel` of the vector of instruction `at`, `instr`, with
    /// the kernel the program prepares for it.
    #[allow(clippy::too_many_arguments)]
    fn run_prepared(
        &self,
        at: u16,
        instr: &Instr,
        sel: Sel,
        batch: &Batch,
        vectors: &mut [Vector],
        kernels: &mut [DriverKernel],
        failures: &mut Failures,
    ) -> KernelResult<()> {
        let program = batch.program;
        let (index, preparation) = program.preparation(at)?;
        let kernel = kernels.get_mut(index).ok_or_else(|| no_kernel(index))?;
        let (before, after) = vectors.split_at_mut(at as usize);
        failures.locate(instr.position);
        let mut cx = Cx {
            tier: self.tier,
            rows: batch.rows,
            sel,
            failures,
            ty: instr.ty,
            imms: program.imms(instr),
            services: batch.services,
        };
        let args = Args::of(program, instr, before);
        kernel.run(
            preparation,
            &mut cx,
            &args,
            &self.allocator,
            vector_mut(after, 0)?,
        )
    }
}

/// What the kernels of a tree receive that evaluates the rows `sel` of `batch`,
/// but for what [`run_in`] sets for each.
fn context<'a>(tier: Tier, sel: Sel<'a>, batch: &Batch<'a>, failures: &'a mut Failures) -> Cx<'a> {
    Cx {
        tier,
        rows: batch.rows,
        sel,
        failures,
        ty: SqlType::NULL,
        imms: &[],
        services: batch.services,
    }
}

/// Computes the vector of instruction `at`, `instr`, with `compute`, its kernel.
fn run_in<'a>(
    cx: &mut Cx<'a>,
    at: u16,
    instr: &Instr,
    batch: &Batch<'a>,
    vectors: &mut [Vector],
    compute: impl FnOnce(&mut Cx, &Args, &mut Vector) -> KernelResult<()>,
) -> KernelResult<()> {
    let program = batch.program;
    let (before, after) = vectors.split_at_mut(at as usize);
    let out = after
        .first_mut()
        .ok_or_else(|| KernelError::invalid(format!("no vector for instruction {at}")))?;
    cx.failures.locate(instr.position);
    cx.ty = instr.ty;
    cx.imms = program.imms(instr);
    compute(cx, &Args::of(program, instr, before), out)
}

/// Evaluates the tree of instruction `at`, `instr`, which is straight, see
/// [`Instr::levels`], for the rows `sel`.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
unsafe fn straight(
    tier: Tier,
    at: u16,
    instr: &Instr,
    sel: Sel,
    batch: &Batch,
    vectors: &mut [Vector],
    failures: &mut Failures,
) -> KernelResult<()> {
    let mut cx = context(tier, sel, batch, failures);
    // SAFETY: forwarded to the caller.
    unsafe { straight_in(&mut cx, at, instr, batch, vectors) }
}

/// The tree of an instruction in [`straight`]. The levels of a straight tree
/// bound the recursion. What a batch asks of most instructions, a column to lend
/// or a constant that is there already, takes no call.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
#[inline(always)]
unsafe fn straight_in<'a>(
    cx: &mut Cx<'a>,
    at: u16,
    instr: &Instr,
    batch: &Batch<'a>,
    vectors: &mut [Vector],
) -> KernelResult<()> {
    let out = vector_mut(vectors, at)?;
    if instr.is_lasting && out.holds_scalar() {
        return Ok(());
    }
    if let Op::Column { index } = instr.op {
        let desc = batch
            .columns
            .get(index as usize)
            .ok_or_else(|| KernelError::invalid(format!("the batch has no column {index}")))?;
        cx.failures.locate(instr.position);
        cx.ty = instr.ty;
        // SAFETY: forwarded to the caller.
        return unsafe { input::load(desc, index, cx, out) };
    }
    // SAFETY: forwarded to the caller.
    unsafe { compute_in(cx, at, instr, batch, vectors) }
}

/// Computes an instruction in [`straight_in`] that is no column.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
unsafe fn compute_in<'a>(
    cx: &mut Cx<'a>,
    at: u16,
    instr: &Instr,
    batch: &Batch<'a>,
    vectors: &mut [Vector],
) -> KernelResult<()> {
    let program = batch.program;
    let args = program.args(instr);
    let mut operand = |arg: u16| {
        let instr = program.instr(arg as usize)?;
        // SAFETY: forwarded to the caller.
        unsafe { straight_in(cx, arg, instr, batch, vectors) }
    };
    match instr.op {
        Op::Kernel(kernel) | Op::Guarded { kernel, .. } => {
            args.iter().try_for_each(|&arg| operand(arg))?;
            run_in(cx, at, instr, batch, vectors, kernel.run)
        }
        Op::Reversed(kernel) => {
            args.iter().rev().try_for_each(|&arg| operand(arg))?;
            run_in(cx, at, instr, batch, vectors, kernel.run)
        }
        _ => set_leaf(at, instr, batch, vectors),
    }
}

/// Sets the vector of instruction `at`, `instr`, which is straight and neither a
/// kernel nor a column.
#[inline(never)]
fn set_leaf(at: u16, instr: &Instr, batch: &Batch, vectors: &mut [Vector]) -> KernelResult<()> {
    let program = batch.program;
    let args = program.args(instr);
    match instr.op {
        Op::Constant { offset } => {
            let out = vector_mut(vectors, at)?;
            let start = offset as usize;
            let value = program
                .pool()
                .get(start..start + out.width())
                .ok_or_else(|| KernelError::invalid("constant out of the pool"))?;
            out.set_scalar_bytes(value)
        }
        Op::Fixed { value } => {
            let out = vector_mut(vectors, at)?;
            out.set_scalar_bytes(&value[..out.width()])
        }
        Op::ConstantList { offset, length, count } => {
            let start = offset as usize;
            let values = program
                .pool()
                .get(start..start + length as usize)
                .ok_or_else(|| KernelError::invalid("constants out of the pool"))?;
            input::load_constants(instr.ty, values, count as usize, vector_mut(vectors, at)?)
        }
        Op::Bind { slot } | Op::BindList { slot } => {
            let value = batch.slots.get(slot)?;
            let out = vector_mut(vectors, at)?;
            // SAFETY: the slots stay unchanged for the evaluation, and the
            // program declared the slot with the type of the instruction.
            unsafe { out.borrow(value.bytes().as_ptr(), value.rows(), value.is_scalar()) };
            Ok(())
        }
        Op::Ref => alias(vectors, at, arg_at(args, 0)?),
        _ => Err(KernelError::invalid(format!(
            "instruction {at} is not straight"
        ))),
    }
}

/// Whether the prepared kernel of instruction `instr` reads its operands.
fn reads_operands(program: &Program, kernels: &[DriverKernel], instr: u16) -> KernelResult<bool> {
    let (index, preparation) = program.preparation(instr)?;
    let kernel = kernels.get(index).ok_or_else(|| no_kernel(index))?;
    kernel.reads_operands(preparation)
}

#[cold]
fn no_kernel(index: usize) -> KernelError {
    KernelError::invalid(format!("no memory for prepared kernel {index}"))
}

/// Makes the vector of instruction `instr` read the values of that of `value`,
/// an earlier one, until the evaluation ends.
fn alias(vectors: &mut [Vector], instr: u16, value: u16) -> KernelResult<()> {
    let (before, after) = vectors.split_at_mut(instr as usize);
    let value = vector(before, value)?;
    let out = vector_mut(after, 0)?;
    // SAFETY: a value evaluates once in an evaluation, or once per row over
    // the same storage, before what names it, and its vector writes to that
    // storage at no other time.
    unsafe { out.borrow(value.bytes().as_ptr(), value.rows(), value.is_scalar()) };
    out.set_symbols(value.symbols().copied());
    Ok(())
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
