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
use crate::kernel::expr::arena::Texts;
use crate::kernel::expr::draws::{Numbers, Places};
use crate::kernel::expr::errors::Failures;
use crate::kernel::expr::input::{self, ColumnDesc};
use crate::kernel::expr::keyed::{self, DictKeyTable, DictSite, KeyTable};
use crate::kernel::expr::ops::blend;
use crate::kernel::expr::ops::kernels::sparse;
use crate::kernel::expr::ops::time::buckets::FixedBuckets;
use crate::kernel::expr::prepared::{DriverKernel, Preparer};
use crate::kernel::expr::program::{Instr, Program, HEAVY};
use crate::kernel::expr::registers::{split_at, vector, vector_mut, Registers};
use crate::kernel::expr::registry::{Args, Cx, Op};
use crate::kernel::expr::rows;
use crate::kernel::expr::services::Services;
use crate::kernel::expr::slots::Slots;
use crate::kernel::expr::types::{null_of, tag, SqlType};
use crate::kernel::expr::vector::{OwnedVector, PerRow, Sel, Vector};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::simd::Tier;
use alloc_checked::claim::Claim;

/// What an evaluation reads.
#[derive(Copy, Clone)]
pub struct Batch<'a> {
    pub program: &'a Program,
    pub slots: Slots,
    pub columns: &'a [ColumnDesc],
    pub rows: usize,
    /// For each instruction, whether evaluating it can fail on a row of the
    /// batch, if a column holds errors. In any other batch the instruction tells itself.
    pub fallible: Option<&'a [bool]>,
    /// The values that depend on a symbol alone, by key, for each
    /// [site](Program::sites) of the program, or for the first ones.
    pub keyed: Option<&'a [KeyTable]>,
    /// The values that depend on a single `layout::DICT` column, by code, for each
    /// [dict site](Program::dict_sites).
    pub dict_keyed: Option<&'a [DictKeyTable]>,
    pub services: Services<'a>,
    /// Whether the calls of the program's order ran, see [`crate::kernel::expr::draws`].
    pub is_drawn: bool,
}

impl<'a> Batch<'a> {
    /// Input column `index`.
    fn column(&self, index: u32) -> KernelResult<&ColumnDesc> {
        let column = self.columns.get(index as usize);
        column.ok_or_else(|| KernelError::invalid(format!("the batch has no column {index}")))
    }

    /// Whether a column holds errors.
    pub fn has_input_errors(&self) -> bool {
        self.fallible.is_some()
    }

    /// Whether evaluating instruction `at` can fail on a row of the batch: an operation
    /// whose other operand decides some rows then leaves those out.
    pub fn is_fallible(&self, at: u16) -> bool {
        match self.fallible {
            Some(fallible) => fallible.get(at as usize) != Some(&false),
            None => {
                let instr = self.program.instrs().get(at as usize);
                instr.is_none_or(|instr| instr.can_fail)
            }
        }
    }

    /// Whether every instruction in the tree of `instr` evaluates on the rows of
    /// `instr`, see [`Instr::levels`].
    fn is_straight(&self, instr: &Instr) -> bool {
        instr.levels > 0 && (instr.levels == 1 || !self.has_input_errors())
    }

    /// Returns the ready [`DictSite`] and [`DictKeyTable`] for instruction `at`, if the
    /// current batch has a matching cached dictionary table for it.
    #[inline(always)]
    fn ready_dict_table(&self, at: u16) -> Option<(&'a DictSite, &'a DictKeyTable)> {
        let tables = self.dict_keyed?;
        let (index, site_info) = self.program.found_dict_sites()?.of_instr(at)?;
        let desc = self.columns.get(site_info.column as usize)?;
        let table = keyed::dict_ready(tables, index)?;
        table.matches_desc(desc).then_some((site_info, table))
    }

    #[inline(always)]
    pub(super) fn has_ready_dict_table(&self, at: u16) -> bool {
        self.ready_dict_table(at).is_some()
    }
}

/// Runtime CSE entry for one deduplicated slot within the current piece/batch.
#[derive(Copy, Clone, Default)]
struct CseEntry {
    /// Generation of the selection on which `owner` was evaluated:
    /// `0` = not yet populated, `1` = `SelId::All` (covers every selection),
    /// `>= 2` = specific pooled selection generation.
    stamp: u64,
    /// Instruction index holding the computed vector for this slot.
    owner: u16,
}

impl CseEntry {
    const EMPTY: Self = Self { stamp: 0, owner: 0 };
}

impl Claim for CseEntry {}

/// What an evaluation writes, and its driver keeps from batch to batch.
pub struct Memory {
    pub registers: Registers,
    pub texts: Texts,
    /// The driver's part of each kernel the program prepares.
    pub kernels: AcVec<DriverKernel>,
    pub failures: Failures,
    /// Per-CSE-slot runtime stamp and owning instruction, cleared on each evaluation.
    /// Empty when `program.cse().is_empty()`.
    cse: AcVec<CseEntry>,
}

impl Memory {
    /// The memory of the evaluations of `program`.
    pub fn new(program: &Program, allocator: &QdbAllocator) -> KernelResult<Self> {
        let count = program.preparations().len();
        let mut kernels = AcVec::with_capacity_in(count, allocator.clone())?;
        kernels.resize_with(count, DriverKernel::default)?;
        let cse_slots = program.cse().slot_count();
        let mut cse = AcVec::with_capacity_in(cse_slots, allocator.clone())?;
        cse.resize(cse_slots, CseEntry::EMPTY)?;
        Ok(Self {
            registers: Registers::new(program, allocator)?,
            texts: Texts::new(program.text_outputs(), allocator)?,
            kernels,
            failures: Failures::new(allocator.clone()),
            cse,
        })
    }

    /// As [`Renew::renew`], for `program`, whose values these are.
    pub fn renew(&mut self, program: &Program, excess: &mut Excess) {
        self.registers.renew(program, excess);
        self.texts.renew(excess);
        for (kernel, preparation) in self.kernels.iter_mut().zip(program.preparations()) {
            kernel.renew(preparation, excess);
        }
        self.failures.renew(excess);
        self.clear_cse();
    }

    /// Clears all per-evaluation CSE slot stamps.
    #[inline(always)]
    pub(super) fn clear_cse(&mut self) {
        if !self.cse.is_empty() {
            self.cse.fill(CseEntry::EMPTY);
        }
    }

    /// The values of instruction `instr`.
    pub fn vector(&self, instr: u16) -> KernelResult<&Vector> {
        vector(&self.registers.vectors, instr)
    }

    /// How many numbers of the random sequence each value of the call `at` takes, see
    /// [`PreparedKernel::numbers`](crate::kernel::expr::prepared::PreparedKernel::numbers).
    pub fn numbers(&self, program: &Program, at: u16) -> KernelResult<Option<u16>> {
        let (index, preparation) = program.preparation(at)?;
        let kernel = self.kernels.get(index).ok_or_else(|| no_kernel(index))?;
        kernel.numbers(preparation)
    }

    /// See [`PreparedKernel::fixed_buckets`](crate::kernel::expr::prepared::PreparedKernel::fixed_buckets).
    pub fn fixed_buckets(
        &self,
        program: &Program,
        at: u16,
        first: i64,
        last: i64,
    ) -> Option<FixedBuckets> {
        let (index, preparation) = program.preparation(at).ok()?;
        self.kernels
            .get(index)?
            .fixed_buckets(preparation, first, last)
    }

    /// Whether the prepared kernel of instruction `at` evaluates its operands in this execution.
    pub fn reads_operands(&self, program: &Program, at: u16) -> KernelResult<bool> {
        reads_operands(program, &self.kernels, at)
    }

    /// Starts the evaluations of a batch, none of which has more than `rows` rows, and
    /// ends the values and the errors of the last one.
    pub fn begin(&mut self, program: &Program, rows: usize) -> KernelResult<()> {
        self.registers.reserve(program, rows)?;
        self.clear(program);
        Ok(())
    }

    /// Ends the values and the errors of the last evaluation, but for the values that hold
    /// for the execution.
    pub fn clear(&mut self, program: &Program) {
        if cfg!(debug_assertions) {
            self.registers.forget(program);
        }
        self.texts.clear();
        self.failures.clear();
        self.clear_cse();
    }
}

/// The rows an instruction evaluates: all rows of the batch, or a selection
/// of the [`Selections`] stack.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum SelId {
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
pub(super) const BLENDED_WORK: u16 = 8;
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

/// Generation stamp reserved for `SelId::All` (covers every row of the batch).
const ALL_SEL_GEN: u64 = 1;

/// Maximum number of ancestor selection generations tracked inline per pooled selection.
const MAX_SEL_PARENTS: usize = 6;

/// Provenance metadata for one pooled selection buffer in [`Selections`].
#[derive(Copy, Clone, Default)]
struct SelMeta {
    gen: u64,
    parents: [u64; MAX_SEL_PARENTS],
    parent_len: u8,
}

impl SelMeta {
    #[inline(always)]
    fn fresh(gen: u64) -> Self {
        Self { gen, parents: [0; MAX_SEL_PARENTS], parent_len: 0 }
    }

    #[inline(always)]
    fn child_of(gen: u64, parent: Self) -> Self {
        let mut parents = parent.parents;
        let mut parent_len = parent.parent_len as usize;
        if parent_len < MAX_SEL_PARENTS {
            parents[parent_len] = parent.gen;
            parent_len += 1;
        }
        Self { gen, parents, parent_len: parent_len as u8 }
    }

    #[inline(always)]
    fn covers(&self, stamp: u64) -> bool {
        if self.gen == stamp {
            return true;
        }
        let len = self.parent_len as usize;
        self.parents[..len].contains(&stamp)
    }
}

impl Claim for SelMeta {}

/// A stack of row selections that operations derive and the evaluation of
/// their operands reads. The buffers stay allocated from batch to batch.
pub struct Selections {
    buffers: AcVec<AcVec<u32>>,
    metas: AcVec<SelMeta>,
    depth: usize,
    next_gen: u64,
    allocator: QdbAllocator,
}

impl Selections {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            buffers: AcVec::new_in(allocator.clone()),
            metas: AcVec::new_in(allocator.clone()),
            depth: 0,
            next_gen: ALL_SEL_GEN + 1,
            allocator,
        }
    }

    #[inline(always)]
    fn alloc_gen(&mut self) -> u64 {
        let gen = self.next_gen;
        self.next_gen = gen.wrapping_add(1).max(ALL_SEL_GEN + 1);
        gen
    }

    fn push_meta(&mut self, meta: SelMeta) -> KernelResult<u32> {
        if self.depth == self.buffers.len() {
            self.buffers.reserve(1)?;
            self.metas.reserve(1)?;
            self.buffers.push(AcVec::new_in(self.allocator.clone()))?;
            self.metas.push(meta)?;
        } else {
            self.metas[self.depth] = meta;
        }
        debug_assert_eq!(self.buffers.len(), self.metas.len());
        let id = self.depth;
        if let Some(buffer) = self.buffers.get_mut(id) {
            buffer.clear();
        }
        self.depth += 1;
        Ok(id as u32)
    }

    fn push(&mut self) -> KernelResult<u32> {
        let gen = self.alloc_gen();
        self.push_meta(SelMeta::fresh(gen))
    }

    fn push_derived(&mut self, from: SelId) -> KernelResult<u32> {
        let gen = self.alloc_gen();
        let meta = match from {
            SelId::All => SelMeta::fresh(gen),
            SelId::Pool(id) => {
                let parent = *self
                    .metas
                    .get(id as usize)
                    .filter(|_| (id as usize) < self.depth)
                    .ok_or_else(|| KernelError::invalid(format!("no selection {id}")))?;
                SelMeta::child_of(gen, parent)
            }
        };
        self.push_meta(meta)
    }

    #[inline(always)]
    fn gen_of(&self, sel: SelId) -> u64 {
        match sel {
            SelId::All => ALL_SEL_GEN,
            SelId::Pool(id) => self.metas.get(id as usize).map_or(0, |meta| meta.gen),
        }
    }

    /// Whether a value computed on selection `stamp` covers every row of `sel`.
    #[inline(always)]
    fn covers(&self, stamp: u64, sel: SelId) -> bool {
        if stamp == ALL_SEL_GEN {
            return true;
        }
        if stamp == 0 {
            return false;
        }
        match sel {
            SelId::All => false,
            SelId::Pool(id) => self
                .metas
                .get(id as usize)
                .is_some_and(|meta| meta.covers(stamp)),
        }
    }

    fn get(&self, id: u32) -> KernelResult<&[u32]> {
        self.buffers
            .get(id as usize)
            .filter(|_| (id as usize) < self.depth)
            .map(|buffer| buffer.as_slice())
            .ok_or_else(|| KernelError::invalid(format!("no selection {id}")))
    }

    fn get_mut(&mut self, id: u32) -> KernelResult<&mut AcVec<u32>> {
        let depth = self.depth;
        if (id as usize) >= depth || (id as usize) >= self.buffers.len() {
            return Err(KernelError::invalid(format!("no selection {id}")));
        }
        // In-place compaction narrows the buffer to a subset of its previous rows,
        // so bump its generation while retaining the pre-compaction generation as a parent.
        let gen = self.alloc_gen();
        let prev = self.metas[id as usize];
        self.metas[id as usize] = SelMeta::child_of(gen, prev);
        Ok(&mut self.buffers[id as usize])
    }

    fn truncate(&mut self, depth: u32) {
        self.depth = self.depth.min(depth as usize);
    }

    /// Moves selection `id` to slot `0` and drops any earlier buffers above it so repeated
    /// top-level filter narrowings reuse at most two selection buffers.
    fn compact_top(&mut self, id: u32) -> KernelResult<u32> {
        let idx = id as usize;
        if idx >= self.depth || idx >= self.buffers.len() {
            return Err(KernelError::invalid(format!("no selection {id}")));
        }
        if idx != 0 {
            self.buffers.swap(0, idx);
            self.metas.swap(0, idx);
        }
        self.depth = 1;
        Ok(0)
    }

    fn renew(&mut self, excess: &mut Excess) {
        self.depth = 0;
        self.next_gen = ALL_SEL_GEN + 1;
        self.buffers
            .iter_mut()
            .for_each(|buffer| buffer.renew(excess));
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
        let hit = self.push_derived(from)?;
        let miss = self.push_derived(from)?;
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
    ) -> KernelResult<(u32, u32)> {
        let hit = self.push_derived(from)?;
        let miss = self.push_derived(from)?;
        let (hit_buffer, miss_buffer, sel) = self.split_borrow(hit, miss, from, rows)?;
        rows::split_present(tier, value, ty, sel, hit_buffer, Some(miss_buffer))?;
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
            self.push_derived(from)?;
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

    /// Borrows an earlier selection `from` immutably alongside top selection `dst` mutably.
    fn split_single(&mut self, from: u32, dst: u32) -> KernelResult<(&[u32], &mut AcVec<u32>)> {
        if (from as usize) >= dst as usize || (dst as usize) >= self.depth {
            return Err(KernelError::invalid("selections out of order"));
        }
        let (lower, upper) = self.buffers.split_at_mut(dst as usize);
        let src = lower
            .get(from as usize)
            .map(AcVec::as_slice)
            .ok_or_else(|| KernelError::invalid(format!("no selection {from}")))?;
        let target = upper
            .first_mut()
            .ok_or_else(|| KernelError::invalid("no selection to split into"))?;
        Ok((src, target))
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

    pub fn renew(&mut self, excess: &mut Excess) {
        self.stack.renew(excess);
        self.selections.renew(excess);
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
        self.selections.truncate(0);
        // SAFETY: forwarded to the caller.
        unsafe { self.evaluate_on(root, SelId::All, batch, memory) }
    }

    /// Evaluates a setup operand `root` over a one-row setup batch, computing any
    /// non-constant/non-bind [`Instr::is_held`] dependency of `root` first since kernel
    /// preparation runs before [`Evaluator::hold`].
    pub(super) fn evaluate_setup(
        &mut self,
        root: u16,
        batch: &Batch,
        memory: &mut Memory,
    ) -> KernelResult<()> {
        memory.clear_cse();
        let result = self.evaluate_setup_inner(root, batch, memory);
        memory.clear_cse();
        result
    }

    fn evaluate_setup_inner(
        &mut self,
        root: u16,
        batch: &Batch,
        memory: &mut Memory,
    ) -> KernelResult<()> {
        let program = batch.program;
        if program.layout().held().is_empty() {
            // SAFETY: a setup operand reads no columns.
            return unsafe { self.evaluate(root, batch, memory) };
        }
        let root_instr = program.instr(root as usize)?;
        if matches!(root_instr.op, Op::Constant { .. } | Op::Bind { .. }) {
            return Ok(());
        }
        let count = root as usize + 1;
        let words = count.div_ceil(64);
        let mut seen = AcVec::new_in(self.allocator.clone());
        seen.resize(words, 0u64)?;
        let mut work = AcVec::new_in(self.allocator.clone());
        let mut held_deps = AcVec::new_in(self.allocator.clone());
        work.push(root)?;
        seen[root as usize / 64] |= 1u64 << (root as usize % 64);
        while let Some(&at) = work.as_slice().last() {
            work.truncate(work.len() - 1);
            let instr = program.instr(at as usize)?;
            if matches!(instr.op, Op::Constant { .. } | Op::Bind { .. }) {
                continue;
            }
            if instr.is_held {
                held_deps.push(at)?;
            }
            let args = program.args(instr);
            for index in instr.op.operands(args.len()) {
                let Some(&arg) = args.get(index) else {
                    continue;
                };
                if (arg as usize) < count {
                    let word = arg as usize / 64;
                    let bit = 1u64 << (arg as usize % 64);
                    if seen[word] & bit == 0 {
                        seen[word] |= bit;
                        work.push(arg)?;
                    }
                }
            }
        }
        held_deps.sort_unstable();
        for &at in held_deps.as_slice() {
            self.selections.truncate(0);
            // SAFETY: a setup dependency reads no columns.
            unsafe { self.walk(at, SelId::All, batch, memory, true) }?;
            if memory.failures.has_root_failures() {
                return Ok(());
            }
            let value = vector_mut(&mut memory.registers.vectors, at)?;
            if !value.is_scalar() {
                value.share_first()?;
            }
        }
        if !root_instr.is_held {
            // SAFETY: a setup operand reads no columns.
            unsafe { self.evaluate(root, batch, memory) }?;
        }
        Ok(())
    }

    /// Reads the slots of the execution of `batch`, a batch of one row.
    pub fn read_slots(&mut self, batch: &Batch, memory: &mut Memory) -> KernelResult<()> {
        let Memory { registers, texts, failures, .. } = memory;
        for &at in batch.program.layout().held() {
            let instr = batch.program.instr(at as usize)?;
            if let Op::Bind { slot } = instr.op {
                let mut cx = context(self.tier, Sel::All(1), batch, failures, texts);
                cx.ty = instr.ty;
                let out = vector_mut(&mut registers.vectors, at)?;
                batch.slots.load_value(slot, &mut cx, out)?;
            }
        }
        Ok(())
    }

    /// Computes the values that hold for the execution of `batch`, a batch of one row,
    /// whose slots and kernels are there.
    pub fn hold(&mut self, batch: &Batch, memory: &mut Memory) -> KernelResult<()> {
        memory.clear_cse();
        self.selections.truncate(0);
        for &at in batch.program.layout().held() {
            let instr = batch.program.instr(at as usize)?;
            if !matches!(instr.op, Op::Bind { .. }) {
                // SAFETY: a value that holds for an execution reads no column.
                unsafe { self.walk(at, SelId::All, batch, memory, true) }?;
                let value = vector_mut(&mut memory.registers.vectors, at)?;
                if !value.is_scalar() {
                    value.share_first()?;
                }
            }
        }
        memory.clear_cse();
        Ok(())
    }

    /// Has the vector of instruction `at`, a list of values, read them from the result.
    pub(super) fn read_list(
        &mut self,
        at: u16,
        batch: &Batch,
        memory: &mut Memory,
    ) -> KernelResult<OwnedVector> {
        let Memory { registers, texts, failures, .. } = memory;
        let program = batch.program;
        let instr = program.instr(at as usize)?;
        let out = vector_mut(&mut registers.vectors, at)?;
        let mut values = OwnedVector::new(out.width(), self.allocator.clone());
        match instr.op {
            Op::ConstantList { offset, length, count } => {
                let start = offset as usize;
                let bytes = program
                    .pool()
                    .get(start..start + length as usize)
                    .ok_or_else(|| KernelError::invalid("constants out of the pool"))?;
                input::load_constants(instr.ty, bytes, count as usize, &mut values)?;
            }
            Op::BindList { slot } => {
                let mut cx = context(self.tier, Sel::All(1), batch, failures, texts);
                cx.ty = instr.ty;
                batch.slots.load_list(slot, &mut cx, &mut values)?;
            }
            _ => {
                return Err(KernelError::invalid(format!(
                    "instruction {at} is no list of values"
                )))
            }
        }
        // SAFETY: the caller keeps the values for as long as anything reads the vector.
        unsafe { out.alias(&values) };
        Ok(values)
    }

    /// Forgets every selection.
    pub(super) fn clear_selections(&mut self) {
        self.selections.truncate(0);
    }

    /// Evaluates the tree of `instr` for the rows `sel`. The selections stay as
    /// they are.
    ///
    /// # Safety
    /// As for [`Evaluator::evaluate`].
    pub(super) unsafe fn evaluate_on(
        &mut self,
        instr: u16,
        sel: SelId,
        batch: &Batch,
        memory: &mut Memory,
    ) -> KernelResult<()> {
        let _index_cache = input::enter_index_cache();
        let cse = batch.program.cse();
        if !cse.is_empty() && try_cse_hit(instr, sel, &self.selections, batch, memory)? {
            return Ok(());
        }
        let root = batch.program.instr(instr as usize)?;
        if let Some((site_info, table)) = batch.ready_dict_table(instr) {
            let desc = batch.column(site_info.column)?;
            let Memory { registers, texts, failures, cse: cse_entries, .. } = memory;
            let mut cx = context(
                self.tier,
                self.sel(sel, batch.rows)?,
                batch,
                failures,
                texts,
            );
            let vectors = &mut registers.vectors;
            run_in(&mut cx, instr, root, batch, vectors, |cx, _, out| {
                // SAFETY: forwarded to the caller.
                unsafe { table.read_dict(cx, desc, site_info.column, site_info.col_ty, out) }
            })?;
            if !cse.is_empty() {
                record_cse_entry(
                    instr,
                    self.selections.gen_of(sel),
                    batch,
                    cx.failures,
                    cse_entries,
                );
            }
            return Ok(());
        }
        if batch.is_straight(root) {
            let Memory { registers, texts, failures, cse: cse_entries, .. } = memory;
            let mut cx = context(
                self.tier,
                self.sel(sel, batch.rows)?,
                batch,
                failures,
                texts,
            );
            if cse.is_empty() {
                // SAFETY: forwarded to the caller.
                return unsafe { straight(&mut cx, instr, root, batch, registers) };
            }
            // SAFETY: forwarded to the caller.
            return unsafe {
                straight_cse(
                    &mut cx,
                    instr,
                    root,
                    sel,
                    &self.selections,
                    batch,
                    registers,
                    cse_entries,
                )
            };
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.walk(instr, sel, batch, memory, false) }
    }

    /// Selects the rows of `sel` whose BOOLEAN value in `condition` is true.
    pub(super) fn narrow(
        &mut self,
        sel: SelId,
        rows: usize,
        condition: &Vector,
    ) -> KernelResult<SelId> {
        let id = self.selections.push_derived(sel)?;
        let tier = self.tier;
        let (sel, buffer) = self.sel_and_top(sel, rows, id)?;
        rows::split::<u8, _>(tier, condition, sel, rows::holds, buffer, None)?;
        Ok(SelId::Pool(id))
    }

    /// Moves a top-level pooled selection into slot `0` and discards older filter selections.
    pub(super) fn compact_selection(&mut self, sel: SelId) -> KernelResult<SelId> {
        match sel {
            SelId::All => Ok(SelId::All),
            SelId::Pool(id) => Ok(SelId::Pool(self.selections.compact_top(id)?)),
        }
    }

    /// Pushes a new selection buffer filled directly by `fill`.
    pub(super) fn narrow_with(
        &mut self,
        fill: impl FnOnce(Tier, &mut AcVec<u32>) -> KernelResult<()>,
    ) -> KernelResult<SelId> {
        let id = self.selections.push()?;
        let tier = self.tier;
        let buffer = self
            .selections
            .buffers
            .get_mut(id as usize)
            .ok_or_else(|| KernelError::invalid(format!("no selection {id}")))?;
        buffer.clear();
        fill(tier, buffer)?;
        Ok(SelId::Pool(id))
    }

    /// Returns a mutable reference to the pooled selection buffer `id` for in-place compaction.
    pub(super) fn sel_mut(&mut self, id: u32) -> KernelResult<&mut AcVec<u32>> {
        self.selections.get_mut(id)
    }

    /// Pushes a new selection buffer filled from an existing pooled selection `from` without
    /// mutating `from` (preserving `before_sel` when an unreached conjunct may need probing).
    pub(super) fn narrow_from_pool(
        &mut self,
        from: u32,
        fill: impl FnOnce(&[u32], &mut AcVec<u32>) -> KernelResult<()>,
    ) -> KernelResult<SelId> {
        let id = self.selections.push_derived(SelId::Pool(from))?;
        let (src, dst) = self.selections.split_single(from, id)?;
        dst.clear();
        fill(src, dst)?;
        Ok(SelId::Pool(id))
    }

    /// The number of rows that [`Evaluator::narrow`] selects.
    pub(super) fn count(&self, sel: SelId, rows: usize, condition: &Vector) -> KernelResult<usize> {
        rows::count(self.tier, condition, self.sel(sel, rows)?)
    }

    /// Selects the first `count` rows of `sel`.
    pub(super) fn head(&mut self, sel: SelId, rows: usize, count: usize) -> KernelResult<SelId> {
        let id = self.selections.push_derived(sel)?;
        let (sel, buffer) = self.sel_and_top(sel, rows, id)?;
        for at in 0..count.min(sel.len()) {
            buffer.push(sel.row(at) as u32)?;
        }
        Ok(SelId::Pool(id))
    }

    /// Runs the calls of the program's order for one row after another, so
    /// that a batch with [`Batch::is_drawn`] reads their values. The failures
    /// among them wait for their roots.
    pub fn draw_by_row(&mut self, batch: &Batch, memory: &mut Memory) -> KernelResult<()> {
        let program = batch.program;
        for row in 0..batch.rows as u32 {
            let mut root = None;
            for call in program.order().calls() {
                if root != Some(call.root) {
                    root = Some(call.root);
                    memory.failures.begin_root(call.root)?;
                }
                let instr = program.instr(call.instr as usize)?;
                self.run_prepared(call.instr, instr, Sel::Rows(&[row]), batch, memory)?;
            }
        }
        memory.failures.hold();
        Ok(())
    }

    /// Computes the rows `sel` of the vector of the random call `at` from those of
    /// `numbers` at `places`, whose kernel takes as many for each value.
    pub(super) fn draw(
        &self,
        at: u16,
        sel: Sel,
        numbers: &Numbers,
        places: Places,
        batch: &Batch,
        memory: &mut Memory,
    ) -> KernelResult<()> {
        let Memory { registers, texts, kernels, failures, .. } = memory;
        let instr = batch.program.instr(at as usize)?;
        let (index, preparation) = batch.program.preparation(at)?;
        let kernel = kernels.get(index).ok_or_else(|| no_kernel(index))?;
        let mut cx = context(self.tier, sel, batch, failures, texts);
        let vectors = &mut registers.vectors;
        run_in(&mut cx, at, instr, batch, vectors, |cx, _, out| {
            kernel.draw(preparation, cx, numbers, places, out)
        })
    }

    /// Writes whether the condition `instr` holds, 1 or 0, for each row of `batch` to the
    /// start of `target`.
    ///
    /// # Safety
    /// As for [`Evaluator::evaluate`].
    pub(super) unsafe fn test(
        &mut self,
        instr: u16,
        batch: &Batch,
        memory: &mut Memory,
        target: &mut [u8],
    ) -> KernelResult<()> {
        memory.clear_cse();
        self.clear_selections();
        // SAFETY: forwarded to the caller.
        let eval_res = unsafe { self.evaluate_on(instr, SelId::All, batch, memory) };
        memory.clear_cse();
        eval_res?;
        let target = target
            .get_mut(..batch.rows)
            .ok_or_else(|| KernelError::invalid("no room for a condition"))?;
        match memory.vector(instr)?.per_row::<u8>(batch.rows)? {
            PerRow::Shared(value) => target.fill(value),
            PerRow::Each(values) => target.copy_from_slice(values),
        }
        Ok(())
    }

    /// Evaluates the tree of `root` for the rows `sel`. A value that holds for the execution
    /// is there already, but for that of `root` with `is_held`.
    ///
    /// # Safety
    /// As for [`Evaluator::evaluate`].
    unsafe fn walk(
        &mut self,
        root: u16,
        sel: SelId,
        batch: &Batch,
        memory: &mut Memory,
        is_held: bool,
    ) -> KernelResult<()> {
        let &Batch { program, rows, keyed, is_drawn, .. } = batch;
        let has_cse = !is_held && !program.cse().is_empty();
        let is_fallible = |instr: u16| batch.is_fallible(instr);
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
            if has_cse
                && frame.stage == 0
                && try_cse_hit(frame.instr, frame.sel, &self.selections, batch, memory)?
            {
                continue;
            }
            let instr = program.instr(frame.instr as usize)?;
            let is_root = is_held && frame.instr == root;
            if !is_root {
                if let Some((site_info, table)) = batch.ready_dict_table(frame.instr) {
                    let desc = batch.column(site_info.column)?;
                    self.run(frame, instr, batch, memory, |cx, _, out| {
                        // SAFETY: forwarded to the caller.
                        unsafe {
                            table.read_dict(cx, desc, site_info.column, site_info.col_ty, out)
                        }
                    })?;
                    if has_cse {
                        self.record_cse(frame.instr, frame.sel, batch, memory);
                    }
                    continue;
                }
            }
            if batch.is_straight(instr) && !is_root {
                let Memory { registers, texts, failures, cse: cse_entries, .. } = memory;
                let sel = self.sel(frame.sel, rows)?;
                let mut cx = context(self.tier, sel, batch, failures, texts);
                if !has_cse {
                    // SAFETY: forwarded to the caller.
                    unsafe { straight(&mut cx, frame.instr, instr, batch, registers) }?;
                } else {
                    // SAFETY: forwarded to the caller.
                    unsafe {
                        straight_cse(
                            &mut cx,
                            frame.instr,
                            instr,
                            frame.sel,
                            &self.selections,
                            batch,
                            registers,
                            cse_entries,
                        )
                    }?;
                }
                continue;
            }
            let args = program.args(instr);
            if let (Some(site), Some(keyed)) = (instr.site, keyed) {
                if let Some(table) = keyed::ready(keyed, site) {
                    let keys = program.site(site)?.keys;
                    if frame.stage == 0 {
                        self.then(frame, KEYED)?;
                        self.operand(keys, frame.sel)?;
                    } else {
                        self.run(frame, instr, batch, memory, |cx, vectors, out| {
                            table.read(cx, vector(vectors, keys)?, out)
                        })?;
                        if has_cse {
                            self.record_cse(frame.instr, frame.sel, batch, memory);
                        }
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
                        self.run_kernel(frame, instr, batch, memory, kernel.run)?;
                        if has_cse {
                            self.record_cse(frame.instr, frame.sel, batch, memory);
                        }
                    }
                }
                Op::Reversed(kernel) => {
                    if frame.stage == 0 {
                        self.then(frame, 1)?;
                        for &arg in args.iter() {
                            self.operand(arg, frame.sel)?;
                        }
                    } else {
                        self.run_kernel(frame, instr, batch, memory, kernel.run)?;
                        if has_cse {
                            self.record_cse(frame.instr, frame.sel, batch, memory);
                        }
                    }
                }
                Op::Ordered(_) if is_drawn => {}
                Op::Prepared(Preparer { column: Some(column), .. }) => {
                    let column = arg_at(args, column as usize)?;
                    let sel = self.sel(frame.sel, rows)?;
                    // SAFETY: forwarded to the caller.
                    unsafe { self.run_on_column(frame.instr, column, sel, batch, memory) }?;
                    if has_cse {
                        self.record_cse(frame.instr, frame.sel, batch, memory);
                    }
                }
                Op::Prepared(preparer) | Op::Ordered(preparer) => {
                    if frame.stage == 0 && reads_operands(program, &memory.kernels, frame.instr)? {
                        self.then(frame, 1)?;
                        for (index, &arg) in args.iter().enumerate().rev() {
                            if !preparer.setup.contains(index) {
                                self.operand(arg, frame.sel)?;
                            }
                        }
                    } else {
                        let sel = self.sel(frame.sel, rows)?;
                        self.run_prepared(frame.instr, instr, sel, batch, memory)?;
                        if has_cse {
                            self.record_cse(frame.instr, frame.sel, batch, memory);
                        }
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
                                let id = self.selections.push_derived(frame.sel)?;
                                let tier = self.tier;
                                let (sel_rows, buffer) = self.sel_and_top(frame.sel, rows, id)?;
                                guard(tier, memory.vector(first_arg)?, sel_rows, buffer)?;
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
                            self.run_kernel(frame, instr, batch, memory, kernel.run)?;
                            if frame.stage == NARROWED {
                                self.selections.truncate(frame.mark);
                            }
                            if has_cse {
                                self.record_cse(frame.instr, frame.sel, batch, memory);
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
                        self.run_kernel(frame, instr, batch, memory, kernel.run)?;
                        self.selections.truncate(mark);
                        if has_cse {
                            self.record_cse(frame.instr, frame.sel, batch, memory);
                        }
                        continue;
                    }
                    // the rows the stages before left open
                    let mut sel = match self.selections.depth() {
                        depth if depth > mark => SelId::Pool(depth - 1),
                        _ => frame.sel,
                    };
                    let mut tested = frame.tested;
                    if stage > 0 && (0..count).filter_map(operand).any(is_fallible) {
                        let id = self.selections.push_derived(sel)?;
                        let tier = self.tier;
                        let (open, buffer) = self.sel_and_top(sel, rows, id)?;
                        let args = Args::of(program, instr, &memory.registers.vectors);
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
                                let id = self.selections.push_derived(frame.sel)?;
                                let tier = self.tier;
                                let (sel_rows, buffer) = self.sel_and_top(frame.sel, rows, id)?;
                                // AND reads its right operand where its left is
                                // true, OR where its left is not.
                                let decided = if is_and { 0 } else { u64::MAX };
                                let condition = memory.vector(left)?;
                                rows::split::<u8, _>(
                                    tier,
                                    condition,
                                    sel_rows,
                                    #[inline(always)]
                                    |values| rows::holds(values) ^ decided,
                                    buffer,
                                    None,
                                )?;
                                if buffer.is_empty() {
                                    self.selections.truncate(mark);
                                    self.run(frame, instr, batch, memory, |_, _, out| {
                                        out.set_scalar((!is_and) as u8)
                                    })?;
                                    if has_cse {
                                        self.record_cse(frame.instr, frame.sel, batch, memory);
                                    }
                                } else {
                                    self.stack.push(Frame { stage: NARROWED, mark, ..frame })?;
                                    self.operand(right, SelId::Pool(id))?;
                                }
                            } else {
                                self.then(frame, WHOLE)?;
                                self.operand(right, frame.sel)?;
                            }
                        }
                        _ => {
                            self.run(frame, instr, batch, memory, |cx, vectors, out| {
                                let left = vector(vectors, left)?;
                                let right = vector(vectors, right)?;
                                rows::logic(cx.tier, is_and, cx.rows, left, right, out)
                            })?;
                            if frame.stage == NARROWED {
                                self.selections.truncate(frame.mark);
                            }
                            if has_cse {
                                self.record_cse(frame.instr, frame.sel, batch, memory);
                            }
                        }
                    }
                }
                Op::Case { .. } | Op::Choose { .. } | Op::Coalesce if frame.stage == BLENDED => {
                    self.run_kernel(frame, instr, batch, memory, |cx, args, out| {
                        match instr.op {
                            Op::Case { has_else } => blend::case(cx, args, out, has_else),
                            Op::Choose { has_else } => blend::choose(cx, args, out, has_else),
                            Op::Coalesce => blend::coalesce(cx, args, out),
                            _ => Err(KernelError::invalid("no values to choose from")),
                        }
                    })?;
                    if has_cse {
                        self.record_cse(frame.instr, frame.sel, batch, memory);
                    }
                }
                Op::Case { .. } | Op::Choose { .. } | Op::Coalesce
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
                Op::Case { has_else } => {
                    if self.case(frame, args, has_else, instr.ty, rows, memory)? && has_cse {
                        self.record_cse(frame.instr, frame.sel, batch, memory);
                    }
                }
                Op::Coalesce => {
                    if self.coalesce(frame, args, instr.ty, rows, memory)? && has_cse {
                        self.record_cse(frame.instr, frame.sel, batch, memory);
                    }
                }
                Op::Choose { has_else } => {
                    if self.choose(frame, args, has_else, instr.ty, rows, memory)? && has_cse {
                        self.record_cse(frame.instr, frame.sel, batch, memory);
                    }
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
                    _ => alias(&mut memory.registers.vectors, frame.instr, arg_at(args, 1)?)?,
                },
                Op::Ref => alias(&mut memory.registers.vectors, frame.instr, arg_at(args, 0)?)?,
                // the builder resolves the last two, and leaves are straight
                Op::Column { .. }
                | Op::Constant { .. }
                | Op::ConstantList { .. }
                | Op::Bind { .. }
                | Op::BindList { .. }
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
        ty: SqlType,
        rows: usize,
        memory: &mut Memory,
    ) -> KernelResult<bool> {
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
            if self.sel(frame.sel, rows)?.is_empty() {
                self.merge(
                    frame,
                    (None, frame.sel),
                    std::iter::empty(),
                    ty,
                    rows,
                    memory,
                )?;
                return Ok(true);
            }
            self.stack.push(Frame { stage: 1, mark, ..frame })?;
            if arms == 0 {
                return Ok(false);
            }
            self.operand(arg_at(args, 0)?, frame.sel)?;
            return Ok(false);
        }
        let k = (stage - 1) / 2;
        if stage % 2 == 1 && k < arms {
            // condition k evaluated: split its rows
            let condition = arg_at(args, 2 * k)?;
            if self.selections.depth() != frame.mark + 2 * k as u32 {
                return Err(KernelError::invalid("CASE selections out of order"));
            }
            let (hit, _) =
                self.selections
                    .split(self.tier, remaining(k), rows, memory.vector(condition)?)?;
            self.then(frame, (2 * k + 2) as u16)?;
            if !self.sel(SelId::Pool(hit), rows)?.is_empty() {
                self.operand(arg_at(args, 2 * k + 1)?, SelId::Pool(hit))?;
            }
            return Ok(false);
        }
        if stage.is_multiple_of(2) && k < arms {
            // value k evaluated
            let next = k + 1;
            let rem = remaining(next);
            if !self.sel(rem, rows)?.is_empty() {
                if next < arms {
                    self.then(frame, (2 * next + 1) as u16)?;
                    self.operand(arg_at(args, 2 * next)?, rem)?;
                    return Ok(false);
                }
                if has_else {
                    self.then(frame, (2 * arms + 1) as u16)?;
                    self.operand(arg_at(args, 2 * arms)?, rem)?;
                    return Ok(false);
                }
            }
        }
        let evaluated_arms = ((self.selections.depth() - frame.mark) / 2) as usize;
        let rest = if has_else && evaluated_arms == arms {
            Some(arg_at(args, 2 * arms)?)
        } else {
            None
        };
        let hits = (0..evaluated_arms).map(|k| {
            let hit = SelId::Pool(frame.mark + 2 * k as u32);
            (arg_at(args, 2 * k + 1), hit)
        });
        self.merge(
            frame,
            (rest, remaining(evaluated_arms)),
            hits,
            ty,
            rows,
            memory,
        )?;
        self.selections.truncate(frame.mark);
        Ok(true)
    }

    /// The stages of a CHOOSE: after the index, split its rows by arm and
    /// schedule each arm that has any; then merge.
    fn choose(
        &mut self,
        frame: Frame,
        args: &[u16],
        has_else: bool,
        ty: SqlType,
        rows: usize,
        memory: &mut Memory,
    ) -> KernelResult<bool> {
        let arms = args.len().saturating_sub(1 + has_else as usize);
        // the rows of arm `k`, and past the arms those that choose none
        let chosen = |k: usize| SelId::Pool(frame.mark + k as u32);
        match frame.stage {
            0 => {
                let mark = self.selections.depth();
                self.stack.push(Frame { stage: 1, mark, ..frame })?;
                self.operand(arg_at(args, 0)?, frame.sel)?;
                Ok(false)
            }
            1 => {
                let index = memory.vector(arg_at(args, 0)?)?;
                self.selections
                    .split_by_index(frame.sel, rows, index, arms)?;
                self.then(frame, 2)?;
                // the stack pops the first arm first
                for k in (0..arms + has_else as usize).rev() {
                    if !self.sel(chosen(k), rows)?.is_empty() {
                        self.operand(arg_at(args, k + 1)?, chosen(k))?;
                    }
                }
                Ok(false)
            }
            _ => {
                let rest = if has_else {
                    Some(arg_at(args, arms + 1)?)
                } else {
                    None
                };
                let hits = (0..arms).map(|k| (arg_at(args, k + 1), chosen(k)));
                self.merge(frame, (rest, chosen(arms)), hits, ty, rows, memory)?;
                self.selections.truncate(frame.mark);
                Ok(true)
            }
        }
    }

    /// Writes the vector of `frame`, a choice between values of `ty`: at the rows of
    /// `rest` its value, or NULL when it has none, and at the rows of each hit
    /// its value. A value no row chose has none.
    fn merge(
        &self,
        frame: Frame,
        rest: (Option<u16>, SelId),
        hits: impl Iterator<Item = (KernelResult<u16>, SelId)> + Clone,
        ty: SqlType,
        rows: usize,
        memory: &mut Memory,
    ) -> KernelResult<()> {
        let (before, out) = split_at(&mut memory.registers.vectors, frame.instr)?;
        let (value, rest_sel_id) = rest;
        let rest_sel = self.sel(rest_sel_id, rows)?;
        if matches!(ty.tag(), tag::DECIMAL128 | tag::DECIMAL256) {
            out.clear_compact();
            let mut is_all_compact = out.is_compactable();
            if is_all_compact && !rest_sel.is_empty() {
                if let Some(v) = value {
                    is_all_compact &= rows::is_compact_decimal_source(vector(before, v)?, ty)?;
                }
            }
            if is_all_compact {
                for (v, sel_id) in hits.clone() {
                    let sel = self.sel(sel_id, rows)?;
                    if !sel.is_empty() {
                        is_all_compact &= rows::is_compact_decimal_source(vector(before, v?)?, ty)?;
                        if !is_all_compact {
                            break;
                        }
                    }
                }
            }
            if is_all_compact {
                out.force_compact();
                out.dense_bytes(rows)?;
                match value {
                    _ if rest_sel.is_empty() => {}
                    Some(v) => {
                        rows::scatter_decimal(self.tier, out, ty, vector(before, v)?, rest_sel)?
                    }
                    None => rows::fill(
                        self.tier,
                        out,
                        size_of::<i64>(),
                        &i64::MIN.to_ne_bytes(),
                        rest_sel,
                    )?,
                }
                for (v, sel_id) in hits {
                    let sel = self.sel(sel_id, rows)?;
                    if !sel.is_empty() {
                        rows::scatter_decimal(self.tier, out, ty, vector(before, v?)?, sel)?;
                    }
                }
                return Ok(());
            }
            let width = out.width();
            out.dense_bytes(rows)?;
            match value {
                _ if rest_sel.is_empty() => {}
                Some(v) => rows::scatter_decimal(self.tier, out, ty, vector(before, v)?, rest_sel)?,
                None => rows::fill(self.tier, out, width, &null_of(ty)?[..width], rest_sel)?,
            }
            for (v, sel_id) in hits {
                let sel = self.sel(sel_id, rows)?;
                if !sel.is_empty() {
                    rows::scatter_decimal(self.tier, out, ty, vector(before, v?)?, sel)?;
                }
            }
            return Ok(());
        }
        let width = out.width();
        out.dense_bytes(rows)?;
        match value {
            _ if rest_sel.is_empty() => {}
            Some(value) => rows::scatter(self.tier, out, width, vector(before, value)?, rest_sel)?,
            None => rows::fill(self.tier, out, width, &null_of(ty)?[..width], rest_sel)?,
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
        rows: usize,
        memory: &mut Memory,
    ) -> KernelResult<bool> {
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
            if !self.sel(frame.sel, rows)?.is_empty() {
                self.stack.push(Frame { stage: 1, mark, ..frame })?;
                self.operand(arg_at(args, 0)?, frame.sel)?;
                return Ok(false);
            }
            let (_, out) = split_at(&mut memory.registers.vectors, frame.instr)?;
            if matches!(ty.tag(), tag::DECIMAL128 | tag::DECIMAL256) {
                out.clear_compact();
                if out.is_compactable() {
                    out.force_compact();
                }
            }
            out.dense_bytes(rows)?;
            return Ok(true);
        }
        let k = stage - 1;
        if k + 1 < n {
            // value k evaluated: split its rows
            if self.selections.depth() != frame.mark + 2 * k as u32 {
                return Err(KernelError::invalid("COALESCE selections out of order"));
            }
            let value = memory.vector(arg_at(args, k)?)?;
            let (_, absent) =
                self.selections
                    .split_present(self.tier, remaining(k), rows, value, ty)?;
            if !self.sel(SelId::Pool(absent), rows)?.is_empty() {
                self.then(frame, (stage + 1) as u16)?;
                self.operand(arg_at(args, k + 1)?, SelId::Pool(absent))?;
                return Ok(false);
            }
        }
        // merge: the last value where no other is present, then each other
        let splits = ((self.selections.depth() - frame.mark) / 2) as usize;
        let (before, out) = split_at(&mut memory.registers.vectors, frame.instr)?;
        let rest = self.sel(remaining(splits), rows)?;
        if matches!(ty.tag(), tag::DECIMAL128 | tag::DECIMAL256) {
            out.clear_compact();
            let mut is_all_compact = out.is_compactable();
            if is_all_compact && !rest.is_empty() {
                let last = vector(before, arg_at(args, n - 1)?)?;
                is_all_compact &= rows::is_compact_decimal_source(last, ty)?;
            }
            if is_all_compact {
                for k in 0..splits {
                    let present = self.sel(SelId::Pool(frame.mark + 2 * k as u32), rows)?;
                    if !present.is_empty() {
                        let v = vector(before, arg_at(args, k)?)?;
                        is_all_compact &= rows::is_compact_decimal_source(v, ty)?;
                        if !is_all_compact {
                            break;
                        }
                    }
                }
            }
            if is_all_compact {
                out.force_compact();
            }
            out.dense_bytes(rows)?;
            if !rest.is_empty() {
                let last = vector(before, arg_at(args, n - 1)?)?;
                rows::scatter_decimal(self.tier, out, ty, last, rest)?;
            }
            for k in 0..splits {
                let present = self.sel(SelId::Pool(frame.mark + 2 * k as u32), rows)?;
                if !present.is_empty() {
                    let value = vector(before, arg_at(args, k)?)?;
                    rows::scatter_decimal(self.tier, out, ty, value, present)?;
                }
            }
            self.selections.truncate(frame.mark);
            return Ok(true);
        }
        let width = out.width();
        out.dense_bytes(rows)?;
        if !rest.is_empty() {
            let last = vector(before, arg_at(args, n - 1)?)?;
            rows::scatter(self.tier, out, width, last, rest)?;
            if n > 2 {
                match ty.tag() {
                    tag::FLOAT => rows::nullify_infinite::<f32>(self.tier, out, rest, f32::NAN)?,
                    tag::DOUBLE => rows::nullify_infinite::<f64>(self.tier, out, rest, f64::NAN)?,
                    _ => {}
                }
            }
        }
        for k in 0..splits {
            let present = self.sel(SelId::Pool(frame.mark + 2 * k as u32), rows)?;
            if !present.is_empty() {
                let value = vector(before, arg_at(args, k)?)?;
                rows::scatter(self.tier, out, width, value, present)?;
            }
        }
        self.selections.truncate(frame.mark);
        Ok(true)
    }

    #[inline(always)]
    fn record_cse(&self, instr: u16, sel: SelId, batch: &Batch, memory: &mut Memory) {
        record_cse_entry(
            instr,
            self.selections.gen_of(sel),
            batch,
            &memory.failures,
            &mut memory.cse,
        );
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

    pub(super) fn sel(&self, id: SelId, rows: usize) -> KernelResult<Sel<'_>> {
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
    fn run_kernel(
        &self,
        frame: Frame,
        instr: &Instr,
        batch: &Batch,
        memory: &mut Memory,
        compute: impl FnOnce(&mut Cx, &Args, &mut Vector) -> KernelResult<()>,
    ) -> KernelResult<()> {
        self.run(frame, instr, batch, memory, |cx, vectors, out| {
            compute(cx, &Args::of(batch.program, instr, vectors), out)
        })
    }

    /// Computes the vector of `instr` with `compute`, from those of the instructions before.
    fn run(
        &self,
        frame: Frame,
        instr: &Instr,
        batch: &Batch,
        memory: &mut Memory,
        compute: impl FnOnce(&mut Cx, &[Vector], &mut Vector) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let Memory { registers, texts, failures, .. } = memory;
        let sel = self.sel(frame.sel, batch.rows)?;
        let mut cx = context(self.tier, sel, batch, failures, texts);
        run_in(
            &mut cx,
            frame.instr,
            instr,
            batch,
            &mut registers.vectors,
            compute,
        )
    }

    /// Computes the rows `sel` of the vector of instruction `at`, `instr`, with
    /// the kernel the program prepares for it.
    fn run_prepared(
        &self,
        at: u16,
        instr: &Instr,
        sel: Sel,
        batch: &Batch,
        memory: &mut Memory,
    ) -> KernelResult<()> {
        let Memory { registers, texts, kernels, failures, .. } = memory;
        let (index, preparation) = batch.program.preparation(at)?;
        let kernel = kernels.get_mut(index).ok_or_else(|| no_kernel(index))?;
        let mut cx = context(self.tier, sel, batch, failures, texts);
        let vectors = &mut registers.vectors;
        run_in(&mut cx, at, instr, batch, vectors, |cx, vectors, out| {
            let args = Args::of(batch.program, instr, vectors);
            kernel.run(preparation, cx, &args, &self.allocator, out)
        })
    }

    /// Computes the rows `sel` of the vector of instruction `at` with the kernel the
    /// program prepares for it, which reads the column of instruction `source` itself.
    ///
    /// # Safety
    /// As for [`Evaluator::evaluate`].
    unsafe fn run_on_column(
        &self,
        at: u16,
        source: u16,
        sel: Sel,
        batch: &Batch,
        memory: &mut Memory,
    ) -> KernelResult<()> {
        let Memory { registers, texts, kernels, failures, .. } = memory;
        let program = batch.program;
        let (index, preparation) = program.preparation(at)?;
        let kernel = kernels.get_mut(index).ok_or_else(|| no_kernel(index))?;
        let source = program.instr(source as usize)?;
        let Op::Column { index: column } = source.op else {
            return Err(KernelError::invalid(format!(
                "instruction {at} reads no column"
            )));
        };
        let desc = batch.column(column)?;
        let instr = program.instr(at as usize)?;
        let mut cx = context(self.tier, sel, batch, failures, texts);
        let vectors = &mut registers.vectors;
        run_in(&mut cx, at, instr, batch, vectors, |cx, _, out| {
            // `run_in` locates `instr.position` for any kernel-emitted error (such as regex
            // step limits), while column cell errors repeat their own recorded positions.
            // SAFETY: forwarded to the caller.
            unsafe { kernel.run_on(preparation, desc, column, cx, program.allocator(), out) }
        })
    }
}

/// What the kernels of a tree receive that evaluates the rows `sel` of `batch`,
/// but for what [`run_in`] sets for each.
fn context<'a>(
    tier: Tier,
    sel: Sel<'a>,
    batch: &Batch<'a>,
    failures: &'a mut Failures,
    texts: &'a mut Texts,
) -> Cx<'a> {
    Cx {
        tier,
        rows: batch.rows,
        sel,
        failures,
        ty: SqlType::NULL,
        imms: &[],
        services: batch.services,
        texts: Some(texts),
    }
}

/// Computes the vector of instruction `at`, `instr`, with `compute`, from those of the
/// instructions before.
fn run_in<'a>(
    cx: &mut Cx<'a>,
    at: u16,
    instr: &Instr,
    batch: &Batch<'a>,
    vectors: &mut [Vector],
    compute: impl FnOnce(&mut Cx, &[Vector], &mut Vector) -> KernelResult<()>,
) -> KernelResult<()> {
    let (before, out) = split_at(vectors, at)?;
    cx.failures.locate(instr.position);
    cx.ty = instr.ty;
    cx.imms = batch.program.imms(instr);
    if let Some(texts) = &mut cx.texts {
        texts.select(instr.arena);
    }
    // a call of the program's order computes one row after the other
    if !(batch.is_drawn && matches!(instr.op, Op::Ordered(_))) {
        out.begin_write();
    }
    compute(cx, before, out)
}

/// Evaluates the tree of instruction `at`, `instr`, which is straight, see
/// [`Instr::levels`], for the rows of `cx`. The levels of a straight tree
/// bound the recursion. What a batch asks of most instructions, a column to lend
/// or a value that is there already, takes no call.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
#[inline(always)]
unsafe fn straight<'a>(
    cx: &mut Cx<'a>,
    at: u16,
    instr: &Instr,
    batch: &Batch<'a>,
    registers: &mut Registers,
) -> KernelResult<()> {
    if instr.is_held {
        return Ok(());
    }
    if let Some((site_info, table)) = batch.ready_dict_table(at) {
        let desc = batch.column(site_info.column)?;
        let vectors = &mut registers.vectors;
        return run_in(cx, at, instr, batch, vectors, |cx, _, out| {
            // SAFETY: forwarded to the caller.
            unsafe { table.read_dict(cx, desc, site_info.column, site_info.col_ty, out) }
        });
    }
    if let Op::Column { index } = instr.op {
        let desc = batch.column(index)?;
        cx.failures.locate(instr.position);
        cx.ty = instr.ty;
        // SAFETY: forwarded to the caller, in both calls.
        return unsafe {
            if input::lend(desc, index, cx, vector_mut(&mut registers.vectors, at)?)? {
                return Ok(());
            }
            read_column(cx, desc, index, at, batch, registers)
        };
    }
    // SAFETY: forwarded to the caller.
    unsafe { compute(cx, at, instr, batch, registers) }
}

/// Reads a column that does not lend its values.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
#[inline(never)]
unsafe fn read_column(
    cx: &mut Cx,
    desc: &ColumnDesc,
    index: u32,
    at: u16,
    batch: &Batch,
    registers: &mut Registers,
) -> KernelResult<()> {
    let rows = cx.rows.max(1);
    if !vector(&registers.vectors, at)?.has_room(rows) {
        registers.open_columns(batch.program, rows)?;
    }
    let out = vector_mut(&mut registers.vectors, at)?;
    // SAFETY: forwarded to the caller.
    unsafe { input::read(desc, index, cx, out) }
}

/// Computes an instruction in [`straight`] that reads others.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
unsafe fn compute<'a>(
    cx: &mut Cx<'a>,
    at: u16,
    instr: &Instr,
    batch: &Batch<'a>,
    registers: &mut Registers,
) -> KernelResult<()> {
    let program = batch.program;
    let args = program.args(instr);
    let mut operand = |arg: u16| {
        let instr = program.instr(arg as usize)?;
        // SAFETY: forwarded to the caller.
        unsafe { straight(cx, arg, instr, batch, registers) }
    };
    let kernel = match instr.op {
        Op::Kernel(kernel) => {
            args.iter().try_for_each(|&arg| operand(arg))?;
            kernel
        }
        Op::Reversed(kernel) => {
            args.iter().rev().try_for_each(|&arg| operand(arg))?;
            kernel
        }
        Op::Guarded { kernel, first, .. } => {
            operand(arg_at(args, first as usize)?)?;
            for (index, &arg) in args.iter().enumerate() {
                if index != first as usize {
                    operand(arg)?;
                }
            }
            kernel
        }
        Op::Ref => return alias(&mut registers.vectors, at, arg_at(args, 0)?),
        _ => {
            return Err(KernelError::invalid(format!(
                "instruction {at} is not straight"
            )))
        }
    };
    let vectors = &mut registers.vectors;
    run_in(cx, at, instr, batch, vectors, |cx, vectors, out| {
        (kernel.run)(cx, &Args::of(program, instr, vectors), out)
    })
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

/// Checks whether `instr` can reuse an already-evaluated CSE vector for `sel`,
/// aliasing `vectors[instr]` to the producer if so.
#[inline(always)]
fn try_cse_hit(
    instr: u16,
    sel: SelId,
    selections: &Selections,
    batch: &Batch,
    memory: &mut Memory,
) -> KernelResult<bool> {
    try_cse_hit_vectors(
        instr,
        sel,
        selections,
        batch,
        &mut memory.registers.vectors,
        &memory.cse,
    )
}

#[inline(always)]
fn try_cse_hit_vectors(
    instr: u16,
    sel: SelId,
    selections: &Selections,
    batch: &Batch,
    vectors: &mut [Vector],
    cse_entries: &[CseEntry],
) -> KernelResult<bool> {
    if batch.has_input_errors() {
        return Ok(false);
    }
    let Some(slot) = batch.program.cse().slot_of(instr) else {
        return Ok(false);
    };
    let entry = cse_entries[slot as usize];
    if !selections.covers(entry.stamp, sel) {
        return Ok(false);
    }
    let src = vector(vectors, entry.owner)?;
    let dst = vector(vectors, instr)?;
    if src.is_compact() {
        if !dst.is_compactable() {
            return Ok(false);
        }
    } else if src.room_width() != dst.room_width() {
        return Ok(false);
    }
    alias_any(vectors, instr, entry.owner)?;
    Ok(true)
}

/// Stamps `cse_entries[slot]` after `instr` finishes cleanly without input or root errors.
#[inline(always)]
fn record_cse_entry(
    instr: u16,
    sel_gen: u64,
    batch: &Batch,
    failures: &Failures,
    cse_entries: &mut [CseEntry],
) {
    if batch.has_input_errors() || failures.has_root_failures() {
        return;
    }
    let cse = batch.program.cse();
    if let Some(slot) = cse.slot_of(instr) {
        if cse.can_populate(instr, slot) {
            cse_entries[slot as usize] = CseEntry { stamp: sel_gen, owner: instr };
        }
    }
}

/// CSE-aware variant of [`straight`], entered only when `!program.cse().is_empty()`.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
#[allow(clippy::too_many_arguments)]
unsafe fn straight_cse<'a>(
    cx: &mut Cx<'a>,
    at: u16,
    instr: &Instr,
    sel: SelId,
    selections: &Selections,
    batch: &Batch<'a>,
    registers: &mut Registers,
    cse_entries: &mut [CseEntry],
) -> KernelResult<()> {
    if instr.is_held {
        return Ok(());
    }
    if try_cse_hit_vectors(
        at,
        sel,
        selections,
        batch,
        &mut registers.vectors,
        cse_entries,
    )? {
        return Ok(());
    }
    if let Some((site_info, table)) = batch.ready_dict_table(at) {
        let desc = batch.column(site_info.column)?;
        let vectors = &mut registers.vectors;
        run_in(cx, at, instr, batch, vectors, |cx, _, out| {
            // SAFETY: forwarded to the caller.
            unsafe { table.read_dict(cx, desc, site_info.column, site_info.col_ty, out) }
        })?;
        record_cse_entry(at, selections.gen_of(sel), batch, cx.failures, cse_entries);
        return Ok(());
    }
    if let Op::Column { index } = instr.op {
        let desc = batch.column(index)?;
        cx.failures.locate(instr.position);
        cx.ty = instr.ty;
        // SAFETY: forwarded to the caller, in both calls.
        return unsafe {
            if input::lend(desc, index, cx, vector_mut(&mut registers.vectors, at)?)? {
                return Ok(());
            }
            read_column(cx, desc, index, at, batch, registers)
        };
    }
    // SAFETY: forwarded to the caller.
    unsafe {
        compute_cse(
            cx,
            at,
            instr,
            sel,
            selections,
            batch,
            registers,
            cse_entries,
        )
    }?;
    record_cse_entry(at, selections.gen_of(sel), batch, cx.failures, cse_entries);
    Ok(())
}

/// Computes an instruction in [`straight_cse`] that reads others.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
#[allow(clippy::too_many_arguments)]
unsafe fn compute_cse<'a>(
    cx: &mut Cx<'a>,
    at: u16,
    instr: &Instr,
    sel: SelId,
    selections: &Selections,
    batch: &Batch<'a>,
    registers: &mut Registers,
    cse_entries: &mut [CseEntry],
) -> KernelResult<()> {
    let program = batch.program;
    let args = program.args(instr);
    let mut operand = |arg: u16| {
        let instr = program.instr(arg as usize)?;
        // SAFETY: forwarded to the caller.
        unsafe {
            straight_cse(
                cx,
                arg,
                instr,
                sel,
                selections,
                batch,
                registers,
                cse_entries,
            )
        }
    };
    let kernel = match instr.op {
        Op::Kernel(kernel) => {
            args.iter().try_for_each(|&arg| operand(arg))?;
            kernel
        }
        Op::Reversed(kernel) => {
            args.iter().rev().try_for_each(|&arg| operand(arg))?;
            kernel
        }
        Op::Guarded { kernel, first, .. } => {
            operand(arg_at(args, first as usize)?)?;
            for (index, &arg) in args.iter().enumerate() {
                if index != first as usize {
                    operand(arg)?;
                }
            }
            kernel
        }
        Op::Ref => return alias(&mut registers.vectors, at, arg_at(args, 0)?),
        _ => {
            return Err(KernelError::invalid(format!(
                "instruction {at} is not straight"
            )))
        }
    };
    let vectors = &mut registers.vectors;
    run_in(cx, at, instr, batch, vectors, |cx, vectors, out| {
        (kernel.run)(cx, &Args::of(program, instr, vectors), out)
    })
}

/// Makes the vector of instruction `instr` read the values of that of `value`,
/// an earlier one, until the evaluation ends.
fn alias(vectors: &mut [Vector], instr: u16, value: u16) -> KernelResult<()> {
    let (before, out) = split_at(vectors, instr)?;
    // SAFETY: a value evaluates once in an evaluation, or once per row over
    // the same memory, before what names it, and that memory belongs to it for as long as
    // the vector has readers.
    unsafe { out.alias(vector(before, value)?) };
    Ok(())
}

/// Makes the vector of instruction `dst` read the values of `src`, which may precede
/// or follow `dst` in the program (e.g. under `Op::Reversed` or adaptive filter order).
fn alias_any(vectors: &mut [Vector], dst: u16, src: u16) -> KernelResult<()> {
    let (dst_idx, src_idx) = (dst as usize, src as usize);
    if dst_idx == src_idx {
        return Ok(());
    }
    if dst_idx >= vectors.len() {
        return Err(KernelError::invalid(format!(
            "no vector for instruction {dst}"
        )));
    }
    if src_idx >= vectors.len() {
        return Err(KernelError::invalid(format!(
            "no vector for instruction {src}"
        )));
    }
    if src_idx < dst_idx {
        let (before, after) = vectors.split_at_mut(dst_idx);
        // SAFETY: `src` already evaluated and CSE lifetime tracking in `registers.rs`
        // keeps `src`'s backing memory valid and unoverwritten until `dst` finishes.
        unsafe { after[0].alias(&before[src_idx]) };
    } else {
        let (before, after) = vectors.split_at_mut(src_idx);
        // SAFETY: as above.
        unsafe { before[dst_idx].alias(&after[0]) };
    }
    Ok(())
}

pub(super) fn arg_at(args: &[u16], index: usize) -> KernelResult<u16> {
    args.get(index)
        .copied()
        .ok_or_else(|| KernelError::invalid(format!("no argument {index}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::tests::{fixed, state_on, values, Writer};

    #[test]
    fn coalesce_skips_empty_scalar_intern_arm_without_crashing() {
        use crate::kernel::expr::tests::layouts::{utf16, Column};

        let tas = TestAllocatorState::new();
        let mut w = Writer::default();
        let a = w.column(0, SqlType::STRING);
        let a_sym = w.call("CAST", SqlType::SYMBOL, &[a]);
        let fallback_str = w.constant(SqlType::STRING, &utf16("z"));
        let fallback_sym = w.call("CAST", SqlType::SYMBOL, &[fallback_str]);
        let coal = w.call("COALESCE", SqlType::SYMBOL, &[a_sym, fallback_sym]);
        w.root(coal);

        let mut s = state_on(&w, Tier::detect(), &tas);
        s.open().unwrap();
        // All rows present in `a` -> fallback scalar INTERN arm receives 0 rows.
        let col = Column::strings(&[
            Some(utf16("alpha")),
            Some(utf16("beta")),
            Some(utf16("alpha")),
        ]);
        // SAFETY: `col` outlives `evaluate`.
        unsafe { s.evaluate(&[col.desc()], 3) }.unwrap();
        assert!(s.errors().is_empty());
        let keys = values::<i32>(&s.outputs()[0], 3);
        assert_eq!(keys[0], keys[2]);
        assert_ne!(keys[0], keys[1]);
        assert!(keys[0] >= 0 && keys[1] >= 0);
    }

    #[test]
    fn case_and_coalesce_skip_empty_branch_evaluation() {
        let tas = TestAllocatorState::new();
        // CASE WHEN cond THEN x ELSE CAST(bad_char AS LONG) END, where cond is all true.
        let mut w = Writer::default();
        let cond = w.column(0, SqlType::BOOLEAN);
        let x = w.column(1, SqlType::LONG);
        let bad = w.column(2, SqlType::CHAR);
        let bad_long = w.call("CAST", SqlType::LONG, &[bad]);
        let case = w.call("CASE", SqlType::LONG, &[cond, x, bad_long]);
        w.root(case);

        let mut s = state_on(&w, Tier::detect(), &tas);
        s.open().unwrap();
        let conds = [1u8, 1, 1, 1];
        let xs = [10i64, 20, 30, 40];
        let bad_chars = [b'!' as u16; 4];
        // SAFETY: column arrays outlive `evaluate`.
        unsafe {
            s.evaluate(
                &[
                    fixed(SqlType::BOOLEAN, &conds),
                    fixed(SqlType::LONG, &xs),
                    fixed(SqlType::CHAR, &bad_chars),
                ],
                4,
            )
        }
        .unwrap();
        assert!(s.errors().is_empty());
        assert_eq!(values::<i64>(&s.outputs()[0], 4), vec![10, 20, 30, 40]);

        // Also test CASE when arm 0 has 0 hits and arm 1 catches all rows -> ELSE skipped.
        let mut w2 = Writer::default();
        let c0 = w2.column(0, SqlType::BOOLEAN);
        let c1 = w2.column(1, SqlType::BOOLEAN);
        let bad_a = w2.column(2, SqlType::CHAR);
        let bad_long_a = w2.call("CAST", SqlType::LONG, &[bad_a]);
        let bad_b = w2.column(2, SqlType::CHAR);
        let bad_long_b = w2.call("CAST", SqlType::LONG, &[bad_b]);
        let v1 = w2.long(99);
        let case2 = w2.call("CASE", SqlType::LONG, &[c0, bad_long_a, c1, v1, bad_long_b]);
        w2.root(case2);
        let mut s2 = state_on(&w2, Tier::detect(), &tas);
        s2.open().unwrap();
        let falses = [0u8; 4];
        let trues = [1u8; 4];
        // SAFETY: column arrays outlive `evaluate`.
        unsafe {
            s2.evaluate(
                &[
                    fixed(SqlType::BOOLEAN, &falses),
                    fixed(SqlType::BOOLEAN, &trues),
                    fixed(SqlType::CHAR, &bad_chars),
                ],
                4,
            )
        }
        .unwrap();
        assert!(s2.errors().is_empty());
        assert_eq!(values::<i64>(&s2.outputs()[0], 4), vec![99, 99, 99, 99]);

        // Also test COALESCE when arm 0 has no NULLs -> arm 1 skipped.
        let mut w3 = Writer::default();
        let x3 = w3.column(0, SqlType::LONG);
        let bad3 = w3.column(1, SqlType::CHAR);
        let bad_long3 = w3.call("CAST", SqlType::LONG, &[bad3]);
        let coal = w3.call("COALESCE", SqlType::LONG, &[x3, bad_long3]);
        w3.root(coal);
        let mut s3 = state_on(&w3, Tier::detect(), &tas);
        s3.open().unwrap();
        // SAFETY: column arrays outlive `evaluate`.
        unsafe {
            s3.evaluate(
                &[fixed(SqlType::LONG, &xs), fixed(SqlType::CHAR, &bad_chars)],
                4,
            )
        }
        .unwrap();
        assert!(s3.errors().is_empty());
        assert_eq!(values::<i64>(&s3.outputs()[0], 4), vec![10, 20, 30, 40]);
    }
}
