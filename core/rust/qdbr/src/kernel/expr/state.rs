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
//! An execution gives the state its slots, whose values stay where Java holds them,
//! opens it, which prepares the kernels that depend on those values, and evaluates
//! batches. It may give the state other slots and open it again.
//!
//! An execution may leave its state to the next one, which spares a query of few rows
//! the making of one: [`Renew::renew`] ends the execution, and keeps what little memory
//! its caller has no better use for.
//!
//! A state evaluates one batch at a time; drivers that run concurrently each
//! hold a state of their own, and share the program, which no evaluation
//! changes.
//!
//! The outputs of an evaluation go into [`Values`], which a driver whose reader
//! keeps a batch keeps with it, and gives the state others for the next batch. A
//! driver whose readers keep none, such as one that filters, passes none and
//! reads those of the state. What outlives an evaluation, the prepared kernels,
//! the random sequence and the values by key, stays in the state. The
//! dictionaries of computed symbols belong to the states of an execution
//! together, see [`State::share`].

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::adaptive::Adaptive;
use crate::kernel::expr::draws::Draws;
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::eval::{Batch, Evaluator, Memory};
use crate::kernel::expr::filter::{self, Candidates, Outcome};
use crate::kernel::expr::input::{self, ColumnDesc};
use crate::kernel::expr::keyed::KeyTables;
use crate::kernel::expr::ops::regex::matcher::code_points;
use crate::kernel::expr::ops::regex::syntax::Names;
use crate::kernel::expr::ops::time::buckets::FixedBuckets;
use crate::kernel::expr::order::Condition;
use crate::kernel::expr::output::{Execution, Lifetime, OutputDesc, Root, Values};
use crate::kernel::expr::pieces::{columns_from, Piece, Pieces, MAX_EFFORT};
use crate::kernel::expr::prepared::prepare;
use crate::kernel::expr::program::Program;
use crate::kernel::expr::random::Rnd;
use crate::kernel::expr::registers::vector_mut;
use crate::kernel::expr::registry::Op;
use crate::kernel::expr::rows;
use crate::kernel::expr::services::Services;
use crate::kernel::expr::slots::{SlotDesc, Slots};
use crate::kernel::expr::symbols::Dictionaries;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::simd::Tier;
use std::cell::Cell;
use std::sync::Arc;

/// How a driver evaluates a batch.
#[derive(Copy, Clone, Default)]
pub struct Options {
    /// The bytes the values between the columns and the outputs may take, or 0
    /// without a memory limit, see [`crate::kernel::expr::pieces`].
    pub share: usize,
    pub lifetime: Lifetime,
    /// The first row to evaluate: 0 for a batch that starts, and for one that goes on what the
    /// call before returned.
    pub first: usize,
}

/// What the caller of [`State::filter_next`] knows of the rows of a batch.
#[derive(Copy, Clone, Default)]
pub struct Known<'a> {
    /// The conjuncts that hold for every candidate, see [`filter::select`].
    pub proven: u64,
    /// The only rows that can pass, or `None` where all can.
    pub candidates: Option<Candidates<'a>>,
    /// The number that the caller gives the first row, from which on the rows that pass count.
    pub first: u32,
}

/// How far a filter is with a batch.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct Filtered {
    /// The rows it is done with, the first ones of the batch, or all where one failed.
    pub tested: usize,
    /// How many of them passed.
    pub passed: usize,
}

pub struct State {
    program: Arc<Program, QdbAllocator>,
    allocator: QdbAllocator,
    slots: Slots,
    /// Whether every kernel is prepared, from the current values of the
    /// slots.
    is_open: bool,
    /// Changes with the values of the slots.
    execution: Execution,
    /// Which of the values that hold for an execution are there.
    held: Held,
    /// Per instruction, whether it or an instruction of its subtree can fail
    /// on a row of the batch, once a batch had a column with errors.
    fallible: AcVec<bool>,
    /// Whether the last batch had one.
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
    /// See [`State::share`].
    dictionaries: Option<Arc<Dictionaries, QdbAllocator>>,
    /// The bytes that a row of each VARCHAR output took in the last batch, once one was
    /// evaluated.
    text_bytes: AcVec<usize>,
    /// The order of the conjuncts, once the state filtered. Few states do, so the others go
    /// without its room.
    adaptive: Option<Box<Adaptive, QdbAllocator>>,
    pieces: Pieces,
    /// The steps that the kernels of the piece took so far, see [`MAX_EFFORT`].
    effort: Cell<u64>,
    /// Those of the pieces before it that the call evaluated.
    spent: u64,
    /// Whether a kernel may cut a piece, see [`KernelError::cut`].
    may_cut: bool,
    /// The random sequence before the piece, where a kernel may cut it.
    marked: Rnd,
    draws: Draws,
    /// Whether the calls that draw run before each evaluation of the batch.
    is_drawn: bool,
    /// Whether an earlier multi-piece evaluation turned off compact vectors on this state.
    has_disabled_compact: bool,
    /// The columns from the first row of a piece on.
    columns: AcVec<ColumnDesc>,
    /// The outputs of a driver that passes no values, and the error of an open.
    own: Values,
}

/// How far a state is with the values that hold for its execution, each of which needs those
/// before it.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Held {
    Nothing,
    /// The values of the slots.
    Slots,
    /// Those that depend on them alone, which may take prepared kernels.
    All,
}

impl Renew for State {
    fn renew(&mut self, excess: &mut Excess) {
        self.close();
        self.dictionaries = None;
        self.slots = Slots::NONE;
        self.keyed.renew(excess);
        self.memory.renew(&self.program, excess);
        self.evaluator.renew(excess);
        self.pieces.renew();
        self.draws.renew(excess);
        self.fallible.renew(excess);
        self.text_bytes.renew(excess);
        self.columns.renew(excess);
        self.own.renew(excess);
    }
}

impl State {
    /// The state of `program`, whose kernels compute with the instructions of
    /// `tier`.
    pub fn new(
        program: Arc<Program, QdbAllocator>,
        tier: Tier,
        allocator: QdbAllocator,
    ) -> KernelResult<Self> {
        let is_open = program
            .preparations()
            .iter()
            .all(|preparation| preparation.kernel.is_some());
        Ok(Self {
            slots: Slots::NONE,
            is_open,
            execution: Execution::next(),
            held: Held::Nothing,
            fallible: AcVec::new_in(allocator.clone()),
            has_input_errors: false,
            memory: Memory::new(&program, &allocator)?,
            keyed: KeyTables::new(&program, &allocator)?,
            pieces: Pieces::new(*program.scratch()),
            effort: Cell::new(0),
            spent: 0,
            may_cut: program.may_cut(),
            marked: Rnd::default(),
            draws: Draws::new(&allocator),
            is_drawn: false,
            has_disabled_compact: false,
            adaptive: None,
            text_bytes: AcVec::new_in(allocator.clone()),
            columns: AcVec::new_in(allocator.clone()),
            own: Values::new(&allocator),
            evaluator: Evaluator::new(allocator.clone(), tier),
            allocator,
            program,
            random: Cell::new(Rnd::default()),
            names: Names::new(),
            dictionaries: None,
        })
    }

    /// The address of the random sequence, which the owner of the state may
    /// read and write between two calls.
    pub fn random_ptr(&self) -> *const Rnd {
        self.random.as_ptr()
    }

    /// Continues the random sequence from `random`.
    #[cfg(test)]
    pub fn set_random(&mut self, random: Rnd) {
        self.random.set(random);
    }

    pub fn program(&self) -> &Program {
        &self.program
    }

    /// The type of the values of the root `index` of the program.
    pub fn root_type(&self, index: usize) -> Option<SqlType> {
        self.program.root_types().get(index).copied()
    }

    /// Gives the state the slots of the execution. The state needs to open again when
    /// it prepares kernels from their values.
    ///
    /// # Safety
    /// As for [`Slots::new`], until the state receives other slots or is renewed, or
    /// evaluates for the last time.
    pub unsafe fn bind(&mut self, slots: &[SlotDesc]) {
        self.close();
        // SAFETY: forwarded to the caller.
        self.slots = unsafe { Slots::new(slots) };
    }

    /// Tells the state the character with the name `name`, UTF-16, or `None` when
    /// there is none. The JVM has the names: a pattern with a name the state
    /// has not heard of leaves it closed with an [`ErrorKind::RegexName`], and
    /// Java opens it again once it told the character.
    pub fn name_character(&mut self, name: &[[u8; 2]], character: Option<u32>) {
        self.names.insert(code_points(name), character);
    }

    /// Has the casts to SYMBOL of the executions that open from now on, until the
    /// state is renewed, take their keys from `dictionaries`, which the states of
    /// one execution share. A state without them makes its own.
    pub fn share(&mut self, dictionaries: Arc<Dictionaries, QdbAllocator>) {
        self.dictionaries = Some(dictionaries);
    }

    /// Forgets what depends on the values of the slots.
    fn close(&mut self) {
        self.execution = Execution::next();
        self.held = Held::Nothing;
        self.memory.texts.end_execution();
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
        self.hold(Held::Slots)?;
        if !self.is_open {
            self.memory.registers.begin_ahead(&self.program)?;
        }
        let services = Services {
            random: Some(&self.random),
            names: Some(&self.names),
            ..Services::NONE
        };
        let batch = Batch {
            program: &self.program,
            slots: self.slots,
            columns: &[],
            rows: 1,
            fallible: None,
            keyed: None,
            dict_keyed: None,
            services,
            is_drawn: false,
        };
        let allocator = self.allocator.clone();
        for (at, preparation) in self.program.preparations().iter().enumerate() {
            if !self.is_open && preparation.kernel.is_none() {
                self.memory.clear(&self.program);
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
                let dictionaries = self.dictionaries.as_ref();
                let dictionary = dictionaries.and_then(|all| all.of_cast(preparation.instr));
                kernel.open(
                    preparation,
                    &Services { dictionary, ..services },
                    &allocator,
                )?;
            }
        }
        self.draws.end();
        self.is_open = true;
        Ok(())
    }

    /// Finds out whether the calls that draw in the order of the rows run before each
    /// evaluation of the batch, or its rows evaluate one by one.
    fn open_draws(&mut self) -> KernelResult<()> {
        if !self.draws.is_open() {
            self.draws.open(&self.program, &self.memory)?;
        }
        let order = self.program.order();
        // a condition that runs ahead sees rows that no reader needs, whose cells may fail
        let can_fail = |condition: &Condition| {
            self.has_input_errors && self.fallible.get(condition.instr as usize) != Some(&false)
        };
        self.is_drawn = self.draws.runs_ahead()
            && !order
                .walk()
                .is_some_and(|walk| walk.conditions().iter().any(can_fail));
        self.pieces
            .limit(if self.is_by_row() { 1 } else { usize::MAX });
        Ok(())
    }

    /// Whether the rows of the last batch evaluated one after another, as conditions decide
    /// which random calls a row makes that no walk through them tells ahead.
    pub fn is_by_row(&self) -> bool {
        self.program.order().calls().len() > 1 && !self.is_drawn
    }

    /// Computes the values that hold for the execution up to `held`, unless they are there.
    #[inline]
    fn hold(&mut self, held: Held) -> KernelResult<()> {
        if self.held >= held {
            return Ok(());
        }
        if held == Held::All && !self.is_open {
            return Err(KernelError::invalid("the state is not open"));
        }
        if !self.program.layout().held().is_empty() {
            self.compute_held(held)?;
        }
        self.held = held;
        Ok(())
    }

    fn compute_held(&mut self, held: Held) -> KernelResult<()> {
        let Self { program, evaluator, memory, .. } = self;
        let batch = Batch {
            program,
            slots: self.slots,
            columns: &[],
            rows: 1,
            fallible: None,
            keyed: None,
            dict_keyed: None,
            services: Services { random: Some(&self.random), ..Services::NONE },
            is_drawn: false,
        };
        if self.held == Held::Nothing {
            evaluator.read_slots(&batch, memory)?;
        }
        if held == Held::All {
            memory.registers.begin_ahead(program)?;
            evaluator.hold(&batch, memory)?;
        }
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
        let mut options = Options::default();
        loop {
            // SAFETY: forwarded to the caller.
            options.first = unsafe { self.evaluate_own(columns, rows, options) }?;
            if options.first >= rows {
                return Ok(());
            }
        }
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
    ) -> KernelResult<usize> {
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
    /// Rows that take long may end the call before all of them are done, see [`MAX_EFFORT`]. It
    /// returns the first row that another call with the same `values`, `columns` and `rows` goes
    /// on with, see [`Options::first`], or `rows` once there is none or an error
    /// [ended the batch](CellError::ends_batch). The outputs hold the rows before it.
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
    ) -> KernelResult<usize> {
        let Options { share, first, .. } = options;
        if first > rows {
            return Err(KernelError::invalid(format!(
                "first row {first} is past the batch [rows={rows}]"
            )));
        }
        if values.is_complete(self.execution) {
            return Ok(rows);
        }
        let is_ready = self.begin(columns, rows, share)?;
        if first == 0 {
            values.begin(&self.program, self.execution)?;
            values.expect(&self.text_bytes, rows);
            if self.text_bytes.is_empty() && self.program.text_outputs() > 0 {
                self.text_bytes.resize(self.program.roots().len(), 0)?;
            }
        }
        if !is_ready {
            return Ok(first);
        }
        let mut next = Some(self.pieces.from(first, share, rows));
        let mut end = first;
        while let Some(piece) = next {
            self.mark()?;
            values.mark_arenas();
            // SAFETY: forwarded to the caller.
            let result = unsafe { self.evaluate_piece(values, columns, &piece, options) };
            if let Err(error) = result {
                if self.may_cut {
                    values.rewind_arenas();
                }
                next = Some(self.cut(&piece, error)?);
                continue;
            }
            values.add_errors(&self.memory.failures, piece.first)?;
            end = piece.end();
            if values.failure().is_some() {
                break;
            }
            let taken = self.memory.texts.scratch_bytes();
            next = self.piece_after(&piece, share, taken);
        }
        values.finish(self.program.outputs(), &mut self.text_bytes, end);
        Ok(if values.failure().is_some() {
            rows
        } else {
            end
        })
    }

    /// Notes where the random sequence and the kernels that count their rows stand before a
    /// piece, if a kernel may cut it.
    #[inline]
    fn mark(&mut self) -> KernelResult<()> {
        if self.may_cut {
            self.marked = self.random.get();
            let preparations = self.program.preparations();
            for (kernel, preparation) in self.memory.kernels.iter_mut().zip(preparations) {
                kernel.mark(preparation)?;
            }
        }
        Ok(())
    }

    /// The piece that evaluates in the place of `piece`, which ended with `error`, unless that
    /// is a failure. The state is that before the piece.
    #[cold]
    fn cut(&mut self, piece: &Piece, error: KernelError) -> KernelResult<Piece> {
        let Some(rows) = error.cuts(piece.rows) else {
            return Err(error);
        };
        self.random.set(self.marked);
        let preparations = self.program.preparations();
        for (kernel, preparation) in self.memory.kernels.iter_mut().zip(preparations) {
            kernel.rewind(preparation)?;
        }
        self.effort.set(0);
        self.memory.clear(&self.program);
        Ok(Piece { rows, ..*piece })
    }

    /// The piece after `piece`, whose texts took `taken` bytes, or `None` at the end of the
    /// batch or of what a call is to take.
    fn piece_after(&mut self, piece: &Piece, share: usize, taken: usize) -> Option<Piece> {
        let effort = self.effort.take();
        self.spent += effort;
        self.pieces.measure(piece.rows, taken, effort);
        if piece.is_last() || self.spent >= MAX_EFFORT {
            return None;
        }
        self.memory.clear(&self.program);
        Some(self.pieces.from(piece.end(), share, piece.batch_rows))
    }

    /// Starts a call for a batch of `rows` rows, whose keys evaluate within `share` bytes, see
    /// [`Options::share`]. Returns whether the keys are done, so that the rows can evaluate.
    fn begin(&mut self, columns: &[ColumnDesc], rows: usize, share: usize) -> KernelResult<bool> {
        self.check(columns)?;
        self.keyed.deactivate_dict_tables();
        self.hold(Held::All)?;
        self.effort.set(0);
        self.spent = 0;
        self.is_drawn = false;
        let has_dict = columns.iter().any(|c| c.layout == input::layout::DICT);
        let has_dict_sites = has_dict && !self.program.dict_sites()?.is_empty();
        if !self.program.sites().is_empty() || has_dict_sites {
            let batch = Batch {
                program: &self.program,
                slots: self.slots,
                columns,
                rows,
                fallible: self.has_input_errors.then_some(&self.fallible),
                keyed: None,
                dict_keyed: None,
                services: Services {
                    random: Some(&self.random),
                    effort: Some(&self.effort),
                    ..Services::NONE
                },
                is_drawn: false,
            };
            let is_ready =
                self.keyed
                    .refresh(&batch, share, &mut self.evaluator, &mut self.memory)?;
            self.spent = self.effort.take();
            if !is_ready {
                return Ok(false);
            }
        }
        self.open_draws()?;
        let most = self.pieces.most(share, rows).max(self.draws.least_rows());
        self.memory.begin(&self.program, most)?;
        Ok(true)
    }

    /// Checks that the program finds its columns in `columns`, and marks what can
    /// fail on them.
    fn check(&mut self, columns: &[ColumnDesc]) -> KernelResult<()> {
        if (columns.len() as u64) < self.program.column_count() as u64 {
            return Err(KernelError::invalid(format!(
                "the program reads {} columns, the batch has {}",
                self.program.column_count(),
                columns.len()
            )));
        }
        self.mark_fallible(columns)
    }

    /// Changes with the values that the conjuncts read besides the columns.
    pub fn execution(&self) -> Execution {
        self.execution
    }

    /// Writes what conjunct `at` of [`Program::conjuncts`], which reads one column and
    /// no random number, is for each of the `rows` rows of `columns` to `target`.
    /// Its errors are those of no evaluation. The values take no more than `share`
    /// bytes, see [`Options::share`]. Rows that take long may end the call before all are
    /// tested, see [`MAX_EFFORT`]: the others may fail then, for all it knows. Returns whether
    /// it tested them all.
    ///
    /// # Safety
    /// As for [`State::evaluate_into`], for the call, of the column of the conjunct.
    /// The others do not matter.
    pub unsafe fn test_conjunct(
        &mut self,
        at: usize,
        columns: &[ColumnDesc],
        rows: usize,
        share: usize,
        target: &mut [Outcome],
    ) -> KernelResult<bool> {
        self.check(columns)?;
        self.keyed.deactivate_dict_tables();
        self.hold(Held::All)?;
        self.effort.set(0);
        self.spent = 0;
        self.is_drawn = false;
        let most = self.pieces.most(share, rows);
        self.memory.begin(&self.program, most)?;
        let mut next = Some(self.pieces.from(0, share, rows));
        let mut end = 0;
        while let Some(piece) = next {
            self.mark()?;
            let target = target.get_mut(piece.first..).unwrap_or_default();
            // SAFETY: forwarded to the caller.
            let result = unsafe {
                self.on_piece(columns, &piece, |_, evaluator, batch, memory| {
                    filter::test(at, evaluator, batch, memory, target)
                })
            };
            if let Err(error) = result {
                next = Some(self.cut(&piece, error)?);
                continue;
            }
            end = piece.end();
            next = self.piece_after(&piece, share, self.memory.texts.taken());
        }
        target
            .get_mut(end..rows)
            .unwrap_or_default()
            .fill(Outcome::Fails);
        Ok(end == rows)
    }

    /// [`State::filter_next`] to the end of a batch. Returns how many rows pass.
    ///
    /// # Safety
    /// As for [`State::filter_next`].
    #[cfg(test)]
    pub unsafe fn filter(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        share: usize,
        proven: u64,
        candidates: Option<Candidates>,
        target: &mut [u32],
    ) -> KernelResult<usize> {
        // SAFETY: forwarded to the caller.
        unsafe { self.filter_all::<false>(columns, rows, share, proven, candidates, target) }
    }

    /// As [`State::filter`], for a reader of the last rows.
    ///
    /// # Safety
    /// As for [`State::filter_next`].
    #[cfg(test)]
    pub unsafe fn filter_from_tail(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        share: usize,
        proven: u64,
        candidates: Option<Candidates>,
        target: &mut [u32],
    ) -> KernelResult<usize> {
        // SAFETY: forwarded to the caller.
        unsafe { self.filter_all::<true>(columns, rows, share, proven, candidates, target) }
    }

    #[cfg(test)]
    unsafe fn filter_all<const IS_FROM_TAIL: bool>(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        share: usize,
        proven: u64,
        candidates: Option<Candidates>,
        target: &mut [u32],
    ) -> KernelResult<usize> {
        let known = Known { proven, candidates, first: 0 };
        let mut done = Filtered::default();
        loop {
            // SAFETY: forwarded to the caller.
            done = unsafe {
                self.filter_next::<IS_FROM_TAIL>(columns, rows, share, known, done, target)
            }?;
            if done.tested >= rows {
                return Ok(done.passed);
            }
        }
    }

    /// Writes the rows of a batch of `rows` rows for which the BOOLEAN root of the
    /// program, its only one, holds to the start of `target`, a slot for each row. The rows
    /// end before the first that fails, whose error is then the only one of [`State::errors`].
    /// With `IS_FROM_TAIL`, for a reader of the last rows who drops those before a row that
    /// fails, the error is that of the last one, and there are no rows when any fails.
    ///
    /// Rows that take long may end the call before all of them are tested, see [`MAX_EFFORT`].
    /// It returns how far it is, and another call with the same arguments goes on from there:
    /// `done` is what the call before returned, or nothing for a batch that starts.
    ///
    /// # Safety
    /// As for [`State::evaluate_into`], for the call.
    pub unsafe fn filter_next<const IS_FROM_TAIL: bool>(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        share: usize,
        known: Known,
        done: Filtered,
        target: &mut [u32],
    ) -> KernelResult<Filtered> {
        if done.passed > done.tested || done.tested > rows {
            return Err(KernelError::invalid(format!(
                "invalid filter progress [tested={}, passed={}, rows={rows}]",
                done.tested, done.passed
            )));
        }
        if known
            .candidates
            .is_some_and(|candidates| !candidates.is_valid_for(rows))
        {
            return Err(KernelError::invalid(format!(
                "first candidate is before a backward batch [rows={rows}]"
            )));
        }
        // one test for all rows, as a test of each keeps the compiler from adding several at once
        if rows > u32::MAX as usize - known.first as usize {
            return Err(KernelError::invalid(format!(
                "too many rows in a batch [first={}, rows={rows}]",
                known.first
            )));
        }
        let is_ready = self.begin(columns, rows, share)?;
        if done.tested == 0 {
            self.own.clear_errors();
        }
        if !is_ready {
            return Ok(done);
        }
        let Filtered { tested: mut end, passed: mut count } = done;
        let mut next = Some(self.pieces.from(end, share, rows));
        while let Some(piece) = next {
            self.mark()?;
            let target = target.get_mut(count..).unwrap_or_default();
            let known = Known {
                candidates: known.candidates.map(|c| c.starting_at(piece.first)),
                first: known.first + piece.first as u32,
                ..known
            };
            // SAFETY: forwarded to the caller.
            let result = unsafe {
                self.on_piece(columns, &piece, |adaptive, evaluator, batch, memory| {
                    filter::select(adaptive, known, evaluator, batch, memory, target)
                })
            };
            let mut kept = match result {
                Ok(kept) => kept,
                Err(error) => {
                    next = Some(self.cut(&piece, error)?);
                    continue;
                }
            };
            let failures = self.memory.failures.records().iter();
            let failed = if IS_FROM_TAIL {
                failures.max_by_key(|error| error.row)
            } else {
                failures.min_by_key(|error| error.row)
            };
            let target = target.get_mut(..kept).unwrap_or_default();
            if let Some(error) = failed {
                kept = target.partition_point(|&row| row - known.first < error.row);
                self.own.set_error(error, piece.first)?;
            }
            count += kept;
            if failed.is_some() && !IS_FROM_TAIL {
                return Ok(Filtered { tested: rows, passed: count });
            }
            end = piece.end();
            next = self.piece_after(&piece, share, self.memory.texts.taken());
        }
        let has_failed = IS_FROM_TAIL && !self.errors().is_empty();
        Ok(Filtered {
            tested: end,
            passed: if has_failed { 0 } else { count },
        })
    }

    /// Runs `evaluate` with the order of the conjuncts for the rows of `piece`, which
    /// it counts from the first.
    ///
    /// # Safety
    /// As for [`State::evaluate_into`], of the columns that `evaluate` reads.
    unsafe fn on_piece<T>(
        &mut self,
        columns: &[ColumnDesc],
        piece: &Piece,
        evaluate: impl FnOnce(&mut Adaptive, &mut Evaluator, &Batch, &mut Memory) -> KernelResult<T>,
    ) -> KernelResult<T> {
        let is_drawn = self.is_drawn && piece.rows > 0;
        let adaptive = match &mut self.adaptive {
            Some(adaptive) => adaptive,
            None => {
                let conjuncts = self.program.conjuncts();
                if conjuncts.is_empty() {
                    return Err(KernelError::invalid("the program is not that of a filter"));
                }
                let traits = conjuncts.iter().map(|conjunct| conjunct.traits);
                let adaptive = Adaptive::new(traits, &self.allocator)?;
                self.adaptive
                    .insert(Box::try_new_in(adaptive, self.allocator.clone())?)
            }
        };
        let columns = if piece.first == 0 {
            columns
        } else {
            columns_from(columns, piece.first, &mut self.columns)?
        };
        let batch = Batch {
            program: &self.program,
            slots: self.slots,
            columns,
            rows: piece.rows,
            fallible: self.has_input_errors.then_some(&self.fallible),
            keyed: Some(&self.keyed),
            dict_keyed: self.keyed.active_dict_tables(),
            services: Services {
                random: Some(&self.random),
                effort: Some(&self.effort),
                ..Services::NONE
            },
            is_drawn,
        };
        let memory = &mut self.memory;
        if batch.is_drawn {
            self.draws.draw(&mut self.evaluator, &batch, memory)?;
        }
        memory.failures.begin_root(0)?;
        evaluate(adaptive, &mut self.evaluator, &batch, memory)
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
        let is_drawn = self.is_drawn && piece.rows > 0;
        let Self {
            program,
            slots,
            fallible,
            has_input_errors,
            evaluator,
            memory,
            keyed,
            random,
            effort,
            draws,
            has_disabled_compact,
            columns: moved,
            ..
        } = self;
        let (rows, batch_rows) = (piece.rows, piece.batch_rows);
        if !piece.is_whole() {
            if !*has_disabled_compact {
                // Disable compact on root outputs (and any Let/Ref targets aliased by a root) so
                // multi-piece writes stay in uniform `layout::FIXED`, while internal decimal
                // subexpressions remain compact.
                for root in program.outputs() {
                    let mut cur = root.instr as usize;
                    while let Ok(instr) = program.instr(cur) {
                        if let Some(vector) = memory.registers.vectors.get_mut(cur) {
                            vector.set_compactable(false);
                        }
                        match instr.op {
                            Op::Ref => cur = program.args(instr)[0] as usize,
                            Op::Let => cur = program.args(instr)[1] as usize,
                            _ => break,
                        }
                    }
                }
                *has_disabled_compact = true;
            }
        } else if *has_disabled_compact {
            for (vector, instr) in memory
                .registers
                .vectors
                .iter_mut()
                .zip(program.instrs().iter())
            {
                vector.set_compactable(instr.is_compactable);
            }
            *has_disabled_compact = false;
        }
        // whether the output of a root points at its column, whose memory lasts as long
        let is_borrowed = |root: &Root| {
            let desc = root.column.and_then(|column| columns.get(column as usize));
            options.lifetime == Lifetime::Batch
                && desc.is_some_and(|desc| {
                    let width = root.ty.vector_width().unwrap_or_default();
                    let is_compactable = piece.is_whole()
                        && program
                            .instr(root.instr as usize)
                            .is_ok_and(|instr| instr.is_compactable);
                    desc.error_count == 0
                        && input::is_lent_for(desc, root.ty, width, batch_rows, is_compactable)
                })
        };
        let batch = Batch {
            program,
            slots: *slots,
            columns: if piece.first == 0 {
                columns
            } else {
                columns_from(columns, piece.first, moved)?
            },
            rows,
            fallible: has_input_errors.then_some(fallible),
            keyed: Some(keyed),
            dict_keyed: keyed.active_dict_tables(),
            services: Services {
                random: Some(random),
                effort: Some(effort),
                ..Services::NONE
            },
            is_drawn,
        };
        let has_dict_varchar = keyed.has_active_varchar_dict_tables();
        let roots = program.outputs();
        values.exchange(roots, &mut memory.texts)?;
        let mut run = || -> KernelResult<()> {
            for (index, root) in roots.iter().enumerate() {
                if !values.is_lasting(index) && !is_borrowed(root) {
                    values.lend(index, root, piece, program, &mut memory.registers)?;
                }
            }
            if batch.is_drawn {
                draws.draw(evaluator, &batch, memory)?;
            }
            for (index, root) in roots.iter().enumerate() {
                if values.is_lasting(index) {
                    continue;
                }
                memory.failures.begin_root(index as u16)?;
                // SAFETY: forwarded to the caller.
                unsafe { evaluator.evaluate(root.instr, &batch, memory) }?;
                let Memory { registers, texts, failures, .. } = memory;
                let vector = vector_mut(&mut registers.vectors, root.instr)?;
                values.complete(
                    index,
                    root,
                    piece,
                    vector,
                    texts,
                    failures,
                    options.lifetime,
                    is_borrowed(root),
                    has_dict_varchar,
                )?;
            }
            Ok(())
        };
        let result = run();
        for root in roots {
            memory.registers.restore(program, root)?;
        }
        values.exchange(roots, &mut memory.texts)?;
        result
    }

    /// Marks the instructions that can fail on a row of the batch of
    /// `columns`: those whose operation can, those that read a column that
    /// holds errors, and their readers, which follow them in the program.
    fn mark_fallible(&mut self, columns: &[ColumnDesc]) -> KernelResult<()> {
        self.has_input_errors = columns.iter().any(|column| column.error_count > 0);
        if !self.has_input_errors {
            return Ok(());
        }
        self.fallible.resize(self.program.instrs().len(), true)?;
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
        Ok(())
    }

    /// The bytes that the values of varying sizes of the last evaluation into the
    /// values of the state take, and the memory of those between the columns and
    /// the outputs. The registers, whose size depends on the rows alone, are not among them.
    pub fn variable_bytes(&self) -> usize {
        self.own.variable_bytes(self.program.outputs()) + self.memory.texts.allocated()
    }

    /// Writes the rows of the last batch where the BOOLEAN root `root` is true to the
    /// start of `target`, a slot for each row of the batch, and returns how many there
    /// are. A row that failed is not true. Unlike [`State::filter`], it goes on behind a
    /// row that failed, for a caller that may not read that one.
    pub fn select(&self, root: usize, target: &mut [u32]) -> KernelResult<usize> {
        let (Some(output), Some(ty)) = (self.outputs().get(root), self.root_type(root)) else {
            return Err(KernelError::invalid(format!(
                "the program has no root {root}"
            )));
        };
        if ty != SqlType::BOOLEAN {
            return Err(KernelError::invalid(format!(
                "root {root} is a {ty}, not a BOOLEAN"
            )));
        }
        let mut values = Vector::new(1);
        // SAFETY: the output holds a byte for each of its rows until the next
        // evaluation.
        unsafe {
            values.borrow(
                output.data as *const u8,
                output.rows as usize,
                output.rows == 1,
            )
        };
        rows::select(
            self.evaluator.tier(),
            &values,
            Sel::All(target.len()),
            target,
        )
    }

    /// The values of instruction `instr` in the last evaluation.
    #[cfg(test)]
    pub fn vector(&self, instr: u16) -> &Vector {
        &self.memory.registers.vectors[instr as usize]
    }

    /// The outputs and the errors of the last evaluation that took no values.
    pub fn values(&self) -> &Values {
        &self.own
    }

    /// The outputs of the last evaluation into the values of the state.
    pub fn outputs(&self) -> &[OutputDesc] {
        self.own.outputs()
    }

    /// The buckets of the timestamps `first` and `last` of `column`, if the open state computes
    /// nothing but the bucket of that column, and knows that all between the two have the same
    /// width, see [`PreparedKernel::fixed_buckets`](crate::kernel::expr::prepared::PreparedKernel::fixed_buckets).
    pub fn fixed_buckets(&self, column: u32, first: i64, last: i64) -> Option<FixedBuckets> {
        if !self.is_open {
            return None;
        }
        let &[root] = self.program.roots() else {
            return None;
        };
        let instr = self.program.instr(root as usize).ok()?;
        let Op::Prepared(preparer) = instr.op else {
            return None;
        };
        let mut reads_column = false;
        for (at, &arg) in self.program.args(instr).iter().enumerate() {
            if preparer.setup.contains(at) {
                continue;
            }
            let arg_instr = self.program.instr(arg as usize).ok()?;
            match arg_instr.op {
                Op::Column { index } if index == column && arg_instr.ty == instr.ty => {
                    reads_column = true;
                }
                _ => return None,
            }
        }
        reads_column
            .then(|| self.memory.fixed_buckets(&self.program, root, first, last))
            .flatten()
    }

    pub fn errors(&self) -> &[CellError] {
        self.own.errors()
    }

    #[cfg(test)]
    pub fn adaptive_is_measuring(&self) -> bool {
        self.adaptive
            .as_ref()
            .is_some_and(|adaptive| adaptive.is_measuring())
    }
}
