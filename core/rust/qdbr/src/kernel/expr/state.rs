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

//! The state of one program in one driver: the vectors, the runtime values
//! of the execution, and the outputs of the last batch.
//!
//! A state evaluates one batch at a time; drivers that run concurrently each
//! hold a state of their own, and share the program, which no evaluation
//! changes.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, Failures};
use crate::kernel::expr::eval::Evaluator;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::output::{self, OutputDesc};
use crate::kernel::expr::program::Program;
use crate::kernel::expr::registry::Op;
use crate::kernel::expr::vector::Vector;
use crate::kernel::simd::Tier;
use std::sync::Arc;

pub struct State {
    program: Arc<Program, QdbAllocator>,
    vectors: AcVec<Vector>,
    binds: AcVec<[u8; 32]>,
    /// Per instruction, whether it or an instruction of its subtree can fail
    /// on a row of the batch.
    fallible: AcVec<bool>,
    /// Whether `fallible` counts the errors of the last batch's columns.
    has_input_errors: bool,
    evaluator: Evaluator,
    failures: Failures,
    outputs: AcVec<OutputDesc>,
}

impl State {
    /// The state of `program`, whose kernels compute with the instructions of
    /// `tier`.
    pub fn new(
        program: Arc<Program, QdbAllocator>,
        tier: Tier,
        allocator: QdbAllocator,
    ) -> KernelResult<Self> {
        let mut vectors = AcVec::with_capacity_in(program.instrs().len(), allocator.clone())?;
        for instr in program.instrs() {
            let width = instr
                .ty
                .fixed_width()
                .ok_or_else(|| KernelError::invalid(format!("{} has no fixed width", instr.ty)))?;
            vectors.push(Vector::new(width, allocator.clone()))?;
        }
        let mut fallible = AcVec::with_capacity_in(program.instrs().len(), allocator.clone())?;
        for instr in program.instrs() {
            fallible.push(instr.can_fail)?;
        }
        let mut binds = AcVec::with_capacity_in(program.bind_count() as usize, allocator.clone())?;
        binds.resize(program.bind_count() as usize, [0u8; 32])?;
        let mut outputs = AcVec::with_capacity_in(program.roots().len(), allocator.clone())?;
        outputs.resize_with(program.roots().len(), OutputDesc::default)?;
        Ok(Self {
            program,
            vectors,
            binds,
            fallible,
            has_input_errors: false,
            evaluator: Evaluator::new(allocator.clone(), tier),
            failures: Failures::new(allocator),
            outputs,
        })
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.binds.allocator()
    }

    pub fn program(&self) -> &Program {
        &self.program
    }

    /// Sets the value of bind slot `slot`, the bytes of its type.
    pub fn set_bind(&mut self, slot: u32, value: &[u8]) -> KernelResult<()> {
        let bind = self
            .binds
            .get_mut(slot as usize)
            .ok_or_else(|| KernelError::invalid(format!("no bind slot {slot}")))?;
        let target = bind.get_mut(..value.len()).ok_or_else(|| {
            KernelError::invalid(format!("a bind value of {} bytes is too wide", value.len()))
        })?;
        target.copy_from_slice(value);
        Ok(())
    }

    /// Evaluates every root over the `rows` rows of a batch whose columns
    /// `columns` describes. The outputs and the errors stay valid until the
    /// next evaluation.
    ///
    /// # Safety
    /// The columns describe memory that stays valid and unchanged for the
    /// evaluation, see [`crate::kernel::expr::input::load`].
    pub unsafe fn evaluate(&mut self, columns: &[ColumnDesc], rows: usize) -> KernelResult<()> {
        if (columns.len() as u64) < self.program.column_count() as u64 {
            return Err(KernelError::invalid(format!(
                "the program reads {} columns, the batch has {}",
                self.program.column_count(),
                columns.len()
            )));
        }
        self.failures.clear();
        self.mark_fallible(columns);
        let program = &self.program;
        for (index, &root) in program.roots().iter().enumerate() {
            self.failures.begin_root(index as u16, rows)?;
            // SAFETY: forwarded to the caller.
            unsafe {
                self.evaluator.evaluate_root(
                    program,
                    root,
                    rows,
                    columns,
                    &self.binds,
                    &self.fallible,
                    &mut self.vectors,
                    &mut self.failures,
                )
            }?;
            let instr = program.instr(root as usize)?;
            let vector = self
                .vectors
                .get_mut(root as usize)
                .ok_or_else(|| KernelError::invalid(format!("no vector for root {root}")))?;
            let desc = output::complete(vector, instr.ty, rows, &mut self.failures)?;
            if let Some(slot) = self.outputs.get_mut(index) {
                *slot = desc;
            }
        }
        Ok(())
    }

    /// Marks the instructions that can fail on a row of the batch of
    /// `columns`: those whose operation can, those that read a column that
    /// holds errors, and their readers, which follow them in the program.
    fn mark_fallible(&mut self, columns: &[ColumnDesc]) {
        let has_input_errors = columns.iter().any(|column| column.error_count > 0);
        if !has_input_errors && !self.has_input_errors {
            return;
        }
        self.has_input_errors = has_input_errors;
        for (index, instr) in self.program.instrs().iter().enumerate() {
            let (before, rest) = self.fallible.split_at_mut(index);
            let reads_error = match instr.op {
                Op::Column { index } => columns
                    .get(index as usize)
                    .is_some_and(|column| column.error_count > 0),
                _ => self
                    .program
                    .args(instr)
                    .iter()
                    .any(|&arg| before.get(arg as usize).copied().unwrap_or(false)),
            };
            if let Some(is_fallible) = rest.first_mut() {
                *is_fallible = instr.can_fail || reads_error;
            }
        }
    }

    /// Forgets the memory the vectors borrowed from the last batch.
    pub fn release(&mut self) {
        self.vectors.iter_mut().for_each(Vector::release);
    }

    pub fn outputs(&self) -> &[OutputDesc] {
        &self.outputs
    }

    pub fn errors(&self) -> &[CellError] {
        self.failures.records()
    }
}
