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

//! The state of one program in one driver: the vectors, the values of the
//! execution, and the errors of the last batch.
//!
//! An execution gives the state the value of each slot, opens it, which
//! prepares the kernels that depend on those values, and evaluates batches.
//! It may set slots again and open the state again.
//!
//! A plan keeps its small states from one execution to the next, which spares a
//! query of few rows the making of one. What depends on the program alone, an entry
//! for each instruction, stays in the memory of the program. The values belong to
//! the execution, whose query answers for their memory: [`State::renew`] frees
//! them.
//!
//! A state evaluates one batch at a time; drivers that run concurrently each
//! hold a state of their own, and share the program, which no evaluation
//! changes.
//!
//! The outputs of an evaluation go into [`Values`], which a driver whose reader
//! keeps a batch keeps with it, and gives the state others for the next batch. A
//! driver whose readers keep none, such as one that filters, passes none and
//! reads those of the state. What outlives an evaluation, the prepared kernels,
//! the random sequence, the dictionaries of computed symbols and the values by
//! key, stays in the state.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::eval::{Batch, Evaluator, Memory};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::keyed::KeyTables;
use crate::kernel::expr::ops::regex::matcher::code_points;
use crate::kernel::expr::ops::regex::syntax::Names;
use crate::kernel::expr::output::{self, Execution, Lifetime, OutputDesc, Root, Values};
use crate::kernel::expr::pieces::{columns_from, Piece, Pieces};
use crate::kernel::expr::prepared::prepare;
use crate::kernel::expr::program::Program;
use crate::kernel::expr::random::Rnd;
use crate::kernel::expr::registry::Op;
use crate::kernel::expr::rows;
use crate::kernel::expr::services::Services;
use crate::kernel::expr::slots::Slots;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::Vector;
use crate::kernel::simd::Tier;
use std::cell::Cell;
use std::mem::size_of;
use std::sync::Arc;

/// How a driver evaluates a batch.
#[derive(Copy, Clone, Default)]
pub struct Options {
    /// The bytes the values between the columns and the outputs may take, or 0
    /// without a memory limit, see [`crate::kernel::expr::pieces`].
    pub share: usize,
    pub lifetime: Lifetime,
}

pub struct State {
    program: Arc<Program, QdbAllocator>,
    /// Takes the memory of the values.
    allocator: QdbAllocator,
    slots: Slots,
    /// Whether every kernel is prepared, from the current values of the
    /// slots.
    is_open: bool,
    /// Changes with the values of the slots.
    execution: Execution,
    /// Per instruction, whether it or an instruction of its subtree can fail
    /// on a row of the batch.
    fallible: AcVec<bool>,
    /// Whether `fallible` counts the errors of the last batch's columns.
    has_input_errors: bool,
    evaluator: Evaluator,
    memory: Memory,
    /// The values that depend on a symbol alone.
    keyed: KeyTables,
    /// The random sequence of the execution, which Java hands over around
    /// every call that may draw from it.
    random: Cell<Rnd>,
    /// The characters that patterns name, see [`State::name_character`].
    names: Names,
    roots: AcVec<Root>,
    pieces: Pieces,
    /// The columns from the first row of a piece on.
    columns: AcVec<ColumnDesc>,
    /// The outputs of a driver that passes no values, and the error of an open.
    own: Values,
}

impl State {
    /// The state of `program`, whose kernels compute with the instructions of
    /// `tier`, and whose first execution takes its memory from `allocator`.
    pub fn new(
        program: Arc<Program, QdbAllocator>,
        tier: Tier,
        allocator: QdbAllocator,
    ) -> KernelResult<Self> {
        let kept = program.allocator();
        let mut fallible = AcVec::with_capacity_in(program.instrs().len(), kept.clone())?;
        for instr in program.instrs() {
            fallible.push(instr.can_fail)?;
        }
        let roots = output::roots(&program, kept)?;
        let is_open = program
            .preparations()
            .iter()
            .all(|preparation| preparation.kernel.is_some());
        Ok(Self {
            slots: Slots::new(&program, tier, &allocator)?,
            is_open,
            execution: Execution::next(),
            fallible,
            has_input_errors: false,
            memory: Memory::new(&program, &allocator)?,
            keyed: KeyTables::new(&program, &allocator)?,
            pieces: Pieces::new(&program, &roots, kept)?,
            roots,
            columns: AcVec::new_in(allocator.clone()),
            own: Values::new(&allocator),
            evaluator: Evaluator::new(allocator.clone(), tier),
            allocator,
            program,
            random: Cell::new(Rnd::default()),
            names: Names::new(),
        })
    }

    /// About the bytes that a state of `program` takes between two executions: a
    /// vector for each instruction and slot, without values.
    pub fn idle_size(program: &Program) -> usize {
        let vectors = program.instrs().len() + program.slots().len();
        size_of::<Self>() + vectors * size_of::<Vector>()
    }

    /// Ends the execution: frees the values, those of the slots among them, and
    /// takes the memory of the next execution from `allocator`.
    pub fn renew(&mut self, allocator: QdbAllocator) {
        self.close();
        self.keyed.renew(&allocator);
        self.slots.renew(&allocator);
        self.memory.renew(&allocator);
        self.evaluator = Evaluator::new(allocator.clone(), self.evaluator.tier());
        self.pieces.renew();
        self.roots.iter_mut().for_each(Root::renew);
        self.columns = AcVec::new_in(allocator.clone());
        self.own = Values::new(&allocator);
        self.allocator = allocator;
    }

    /// The address of the random sequence, which the owner of the state may
    /// read and write between two calls.
    pub fn random_ptr(&self) -> *const Rnd {
        self.random.as_ptr()
    }

    /// Continues the random sequence from `random`.
    pub fn set_random(&mut self, random: Rnd) {
        self.random.set(random);
    }

    pub fn program(&self) -> &Program {
        &self.program
    }

    /// Sets the value of `slot`, see [`Slots::set`]. The state needs to open
    /// again when it prepares kernels from the values of its execution.
    pub fn set_bind(&mut self, slot: u32, value: Option<&[u8]>) -> KernelResult<()> {
        self.close();
        self.slots.set(slot, value)
    }

    /// Sets the values of the list in `slot`, see [`Slots::set_list`], and as
    /// [`State::set_bind`].
    ///
    /// # Safety
    /// As for [`Slots::set_list`].
    pub unsafe fn set_bind_list(
        &mut self,
        slot: u32,
        values: &ColumnDesc,
        count: usize,
    ) -> KernelResult<()> {
        self.close();
        // SAFETY: forwarded to the caller.
        unsafe { self.slots.set_list(slot, values, count) }
    }

    /// Tells the state the character with the name `name`, UTF-16, or `None` when
    /// there is none. The JVM has the names: a pattern with a name the state
    /// has not heard of leaves it closed with an [`ErrorKind::RegexName`], and
    /// Java opens it again once it told the character.
    pub fn name_character(&mut self, name: &[[u8; 2]], character: Option<u32>) {
        self.names.insert(code_points(name), character);
    }

    /// Forgets the kernels that depend on the values of the slots.
    fn close(&mut self) {
        self.execution = Execution::next();
        self.keyed.end_execution(&self.program);
        for kernel in self.memory.kernels.iter_mut() {
            if kernel.is_prepared() {
                kernel.set(None);
            }
        }
        self.is_open = self
            .program
            .preparations()
            .iter()
            .all(|preparation| preparation.kernel.is_some());
    }

    /// Starts an execution: prepares the kernels that depend on the values of
    /// the slots, which the execution has set, and opens every kernel. A value
    /// no kernel can be prepared from, such as a malformed pattern, leaves the
    /// state closed and an error in [`State::errors`], of row 0 and root 0.
    pub fn open(&mut self) -> KernelResult<()> {
        self.own.clear_errors();
        self.memory.failures.clear();
        self.execution = Execution::next();
        self.keyed.end_execution(&self.program);
        let services = Services {
            random: Some(&self.random),
            names: Some(&self.names),
        };
        let batch = Batch {
            program: &self.program,
            slots: &self.slots,
            columns: &[],
            rows: 1,
            fallible: &self.fallible,
            has_input_errors: self.has_input_errors,
            keyed: None,
            services,
            is_drawn: false,
        };
        let allocator = self.allocator.clone();
        for (at, preparation) in self.program.preparations().iter().enumerate() {
            if !self.is_open && preparation.kernel.is_none() {
                self.memory.begin();
                let kernel = prepare(
                    preparation.instr,
                    &batch,
                    &mut self.evaluator,
                    &mut self.memory,
                    &allocator,
                )?;
                if kernel.is_none() {
                    self.own.add_errors(&self.memory.failures, 0)?;
                    self.own.describe_errors();
                    return Ok(());
                }
                if let Some(target) = self.memory.kernels.get_mut(at) {
                    target.set(kernel);
                }
            }
            if let Some(kernel) = self.memory.kernels.get_mut(at) {
                kernel.open(preparation, &services, &allocator)?;
            }
        }
        self.is_open = true;
        Ok(())
    }

    /// Goes back to the first row of the execution: a call that counts its
    /// rows starts over, and the random sequence goes on.
    pub fn to_top(&mut self) -> KernelResult<()> {
        let preparations = self.program.preparations();
        for (kernel, preparation) in self.memory.kernels.iter_mut().zip(preparations) {
            kernel.to_top(preparation)?;
        }
        Ok(())
    }

    /// Evaluates every root over the `rows` rows of a batch whose columns
    /// `columns` describes, into the values of the state and without a memory
    /// limit.
    ///
    /// # Safety
    /// As for [`State::evaluate_into`].
    pub unsafe fn evaluate(&mut self, columns: &[ColumnDesc], rows: usize) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.evaluate_own(columns, rows, Options::default()) }
    }

    /// As [`State::evaluate_into`], into the values of the state, whose outputs
    /// stay valid until the next evaluation into them.
    ///
    /// # Safety
    /// As for [`State::evaluate_into`].
    pub unsafe fn evaluate_own(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        options: Options,
    ) -> KernelResult<()> {
        let empty = Values::new(&self.allocator);
        let mut values = std::mem::replace(&mut self.own, empty);
        // SAFETY: forwarded to the caller.
        let result = unsafe { self.evaluate_into(&mut values, columns, rows, options) };
        self.own = values;
        result
    }

    /// Evaluates every root over the `rows` rows of a batch whose columns
    /// `columns` describes, into `values`, whose outputs stay valid until another
    /// evaluation writes them, as do their errors.
    ///
    /// # Safety
    /// The columns describe memory that stays valid and unchanged for the
    /// evaluation, see [`crate::kernel::expr::input::load`], and with
    /// [`Lifetime::Batch`] as long as Java reads the outputs.
    pub unsafe fn evaluate_into(
        &mut self,
        values: &mut Values,
        columns: &[ColumnDesc],
        rows: usize,
        options: Options,
    ) -> KernelResult<()> {
        if (columns.len() as u64) < self.program.column_count() as u64 {
            return Err(KernelError::invalid(format!(
                "the program reads {} columns, the batch has {}",
                self.program.column_count(),
                columns.len()
            )));
        }
        let share = options.share;
        if values.is_complete(self.execution) {
            return Ok(());
        }
        self.mark_fallible(columns);
        values.begin(&self.program, self.execution)?;
        values.expect(&self.roots, rows);
        if !self.program.sites().is_empty() {
            let batch = Batch {
                program: &self.program,
                slots: &self.slots,
                columns,
                rows,
                fallible: &self.fallible,
                has_input_errors: self.has_input_errors,
                keyed: None,
                services: Services { random: Some(&self.random), names: None },
                is_drawn: false,
            };
            self.keyed
                .refresh(&batch, share, &mut self.evaluator, &mut self.memory)?;
        }
        self.memory.begin();
        let mut piece = self.pieces.first(share, rows);
        loop {
            // SAFETY: forwarded to the caller.
            unsafe { self.evaluate_piece(values, columns, &piece, options) }?;
            values.add_errors(&self.memory.failures, piece.first)?;
            self.pieces.measure(piece.rows, &self.memory.vectors);
            if piece.is_last() {
                break;
            }
            self.pieces.clear(&mut self.memory.vectors);
            self.memory.failures.clear();
            piece = self.pieces.next(share, &piece);
        }
        values.finish(&mut self.roots, rows);
        Ok(())
    }

    /// Evaluates every root over the rows of `piece` of a batch, and adds their
    /// values to the outputs in `values`.
    ///
    /// # Safety
    /// As for [`State::evaluate_into`].
    unsafe fn evaluate_piece(
        &mut self,
        values: &mut Values,
        columns: &[ColumnDesc],
        piece: &Piece,
        options: Options,
    ) -> KernelResult<()> {
        let Self {
            program,
            slots,
            fallible,
            has_input_errors,
            evaluator,
            memory,
            keyed,
            random,
            roots,
            columns: moved,
            ..
        } = self;
        let columns = if piece.first == 0 {
            columns
        } else {
            columns_from(columns, piece.first, moved)?
        };
        let rows = piece.rows;
        let order = program.order();
        let is_by_row = order.is_by_row() && rows > 0;
        let batch = Batch {
            program,
            slots,
            columns,
            rows,
            fallible,
            has_input_errors: *has_input_errors,
            keyed: Some(keyed),
            services: Services { random: Some(random), names: None },
            is_drawn: order.is_prologue() && rows > 0,
        };
        values.exchange(roots, &mut memory.vectors, piece.is_whole());
        let mut run = || -> KernelResult<()> {
            let complete = |values: &mut Values, index: usize, root: &Root, memory: &mut Memory| {
                let Memory { vectors, failures, .. } = memory;
                let vector = vectors
                    .get_mut(root.instr as usize)
                    .ok_or_else(|| KernelError::invalid(format!("no vector for root {index}")))?;
                values.complete(index, root, piece, vector, failures, options.lifetime)
            };
            if batch.is_drawn {
                evaluator.draw(&batch, memory)?;
            }
            if is_by_row {
                // SAFETY: forwarded to the caller.
                unsafe { evaluator.evaluate_by_row(&batch, memory) }?;
                memory.failures.sort();
                // while no other root follows their sorted failures
                for (index, root) in roots.iter().enumerate() {
                    if order.has_root(index as u16) {
                        memory.failures.reenter_root(index as u16);
                        complete(values, index, root, memory)?;
                    }
                }
            }
            for (index, root) in roots.iter().enumerate() {
                if values.is_lasting(index) || is_by_row && order.has_root(index as u16) {
                    continue;
                }
                memory.failures.begin_root(index as u16)?;
                // SAFETY: forwarded to the caller.
                unsafe { evaluator.evaluate(root.instr, &batch, memory) }?;
                complete(values, index, root, memory)?;
            }
            if is_by_row {
                memory.failures.sort();
            }
            Ok(())
        };
        let result = run();
        values.exchange(roots, &mut memory.vectors, piece.is_whole());
        result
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
                    .enumerate()
                    .filter(|(at, _)| !instr.op.is_setup(*at))
                    .any(|(_, &arg)| before.get(arg as usize).copied().unwrap_or(false)),
            };
            if let Some(is_fallible) = rest.first_mut() {
                *is_fallible = instr.can_fail || reads_error;
            }
        }
    }

    /// The bytes that the values of varying sizes of the last evaluation into the
    /// values of the state take, and the memory of those between the columns and
    /// the outputs.
    pub fn variable_bytes(&self) -> usize {
        self.own.variable_bytes(&self.roots) + self.pieces.allocated(&self.memory.vectors)
    }

    /// Writes the rows of the last batch where the BOOLEAN root `root` is true
    /// to the start of `target`, a slot for each row of the batch, and returns
    /// how many there are. A row that failed is not true.
    pub fn select(&self, root: usize, target: &mut [u32]) -> KernelResult<usize> {
        let (Some(output), Some(ty)) = (
            self.outputs().get(root),
            self.roots.get(root).map(|root| root.ty),
        ) else {
            return Err(KernelError::invalid(format!(
                "the program has no root {root}"
            )));
        };
        if ty != SqlType::BOOLEAN {
            return Err(KernelError::invalid(format!(
                "root {root} is a {ty}, not a BOOLEAN"
            )));
        }
        let mut values = Vector::new(1, self.allocator.clone());
        // SAFETY: the output holds a byte for each of its rows until the next
        // evaluation.
        unsafe {
            values.borrow(
                output.data as *const u8,
                output.rows as usize,
                output.rows == 1,
            )
        };
        rows::select(self.evaluator.tier(), &values, target)
    }

    /// The outputs and the errors of the last evaluation that took no values.
    pub fn values(&self) -> &Values {
        &self.own
    }

    /// The outputs of the last evaluation into the values of the state.
    pub fn outputs(&self) -> &[OutputDesc] {
        self.own.outputs()
    }

    pub fn errors(&self) -> &[CellError] {
        self.own.errors()
    }
}
