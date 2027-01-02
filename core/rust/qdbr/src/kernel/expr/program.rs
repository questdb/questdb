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

//! The program format Java writes, and the validated program Rust runs.
//!
//! # Wire format
//!
//! All numbers are little-endian.
//!
//! ```text
//! header : magic u32 "QXP1", version u16, name count u16,
//!          instruction count u16, root count u16, pool size u32
//! names  : name count x (length u8, ASCII bytes), the operations the
//!          instructions name
//! instrs : instruction count x
//!            name u16      index of the instruction's operation in names
//!            flags u16     the expression's function flags, and NEGATED
//!            type i32      the type code of the result
//!            position i32  where the expression starts in the statement
//!            arg count u16, immediate count u16
//!            args u16[]    indexes of earlier instructions
//!            imms i64[]    the operation's parameters
//! roots  : root count x u16, the instructions whose values are the outputs
//! pool   : pool size bytes, the values of the constants
//! ```
//!
//! The operations are those of Java's `ScalarLowering.Operation`, by name,
//! and the structural ones of [`crate::kernel::expr::registry`]: COLUMN,
//! CONSTANT, CONSTANT_LIST, BIND, BIND_LIST, LET, REF and CHOOSE. A call
//! carries the types its overload declares for its arguments as its first
//! immediates; the operation reads each argument as the getter of its declared
//! type does, which [`crate::kernel::expr::registry`] makes explicit with
//! conversion instructions while it validates the program.
//!
//! The instructions form one tree per root: an instruction reads only
//! earlier ones, and every instruction but a root has exactly one reader. A
//! REF does not count as a reader: it names a value that the LET around it
//! reads. The body of a LET is the run of instructions between its value and
//! itself, so that whatever evaluates a REF evaluated the value before.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Texts;
use crate::kernel::expr::cse::{self, Cse};
use crate::kernel::expr::errors::Failures;
use crate::kernel::expr::eval::{Batch, Evaluator, Memory};
use crate::kernel::expr::filter::{self, Conjunct};
use crate::kernel::expr::keyed::{self, DictSites, Site};
use crate::kernel::expr::ops;
use crate::kernel::expr::ops::decimal::digits;
use crate::kernel::expr::order::Order;
use crate::kernel::expr::output::{self, Root};
use crate::kernel::expr::pieces::Scratch;
use crate::kernel::expr::prepared::{prepare, Preparation};
use crate::kernel::expr::registers::{self, Layout, Room};
use crate::kernel::expr::registry::{self, Args, Conversion, Cx, Mode, Op, Role, Scope};
use crate::kernel::expr::services::Services;
use crate::kernel::expr::slots::Slots;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector, MAX_WIDTH};
use crate::kernel::simd::Tier;
use alloc_checked::claim::Claim;
use std::cell::RefCell;
use std::mem::size_of;
use std::sync::OnceLock;

pub const MAGIC: u32 = u32::from_le_bytes(*b"QXP1");
pub const VERSION: u16 = 1;

/// The flags of an instruction: the function flags of Java's
/// `BoundExpression` in the low byte, and the engine's own above.
pub mod flags {
    pub const CONSTANT: u16 = 1;
    pub const RUNTIME_CONSTANT: u16 = 2;
    pub const NON_DETERMINISTIC: u16 = 4;
    pub const STABLE_WITHIN_EXECUTION: u16 = 8;
    pub const RANDOM: u16 = 16;
    /// The overload is the negation of its operation, as `!=` is of `=`.
    pub const NEGATED: u16 = 1 << 8;
    /// Java looks the keys up for which a BOOLEAN of one SYMBOL column holds, those
    /// for which it does not with [`NEGATED`]. The last immediate names the lookup,
    /// see [`Symbols::looked_up`](crate::kernel::expr::symbols::Symbols::looked_up).
    pub const LOOKED_UP: u16 = 1 << 9;
    /// Every reader of this root takes compact 64-bit decimals, see [`layout::COMPACT`](crate::kernel::expr::input::layout::COMPACT).
    pub const COMPACT: u16 = 1 << 10;
    /// Internal compile-time tag: instruction is a non-failing `col = NULL` / `col IS NULL` check on a direct column.
    pub const IS_NULL_CHECK: u16 = 1 << 11;
    /// Internal compile-time tag: instruction is a non-failing `col != NULL` / `col IS NOT NULL` check on a direct column.
    pub const IS_NOT_NULL_CHECK: u16 = 1 << 12;
}

/// The most instructions a program holds, so that an index fits in a u16.
pub const MAX_INSTRUCTIONS: usize = u16::MAX as usize;

/// The most levels of a tree that evaluates by recursion.
const MAX_LEVELS: u8 = 16;

/// The work of an instruction that takes more than light kernels.
pub const HEAVY: u16 = u16::MAX;

/// A validated instruction.
#[derive(Clone)]
pub struct Instr {
    pub op: Op,
    /// The type of the values, a decimal in the digits they need, see
    /// [`crate::kernel::expr::ops::decimal::digits`].
    pub ty: SqlType,
    /// The type SQL gives the expression, which errors show.
    pub declared: SqlType,
    pub flags: u16,
    /// Where the query has the expression, which some errors show.
    pub position: i32,
    /// Where its arguments and its immediates start among those of the program, and how
    /// many it has.
    first_arg: u32,
    first_imm: u32,
    arg_count: u16,
    imm_count: u16,
    /// Whether this instruction or any instruction of its subtree can fail
    /// on a row, so that evaluating it on a row no reader needs could raise
    /// an error the row should not raise. A column that holds errors makes
    /// its readers fail too, in the batches where it does: see
    /// `State::mark_fallible`. What only a preparation evaluates does not
    /// count.
    pub can_fail: bool,
    /// How many light kernels take as long as the value of a row does, [`HEAVY`]
    /// when none tells, and 0 for a value that holds for the execution. Where that is
    /// little, an operation that chooses between values computes them at every row
    /// rather than choose the rows first.
    pub work: u16,
    /// How long the value holds.
    pub scope: Scope,
    /// The index of the site the instruction is the root of, see
    /// [`Program::sites`].
    pub site: Option<u16>,
    /// The levels of the instruction's tree when it is straight, or 0: every
    /// instruction in it evaluates on the rows of this one, unless a column
    /// holds errors, and none is a site or prepares a kernel. A tree of more
    /// than [`MAX_LEVELS`] is not straight.
    pub levels: u8,
    /// Whether an execution computes the value once, before its first batch, see
    /// [`registers::held`].
    pub is_held: bool,
    /// Whether the instruction writes the memory of an output of a fixed width, and no other.
    pub is_output: bool,
    /// Whether the values are decimals of more than 64 bits that every reader takes compact,
    /// see [`Vector::try_compact`].
    pub is_compactable: bool,
    /// The arena of the texts it computes, see [`Texts`].
    pub arena: u16,
    pub room: Room,
}

impl Instr {
    /// Whether the instruction reads no other.
    pub fn is_leaf(&self) -> bool {
        self.arg_count == 0
    }
}

impl Claim for Instr {}

// a factory holds the instructions of its programs from the plan on
const _: () = assert!(size_of::<Instr>() <= 80 && size_of::<Op>() <= 32);

/// The memory that a list of a program may have to spare. Less is not worth a copy.
const SPARE_BYTES: usize = 512;

/// The values of `values` in about the memory they take: a query's factory holds its
/// programs from the plan on.
fn fitted<T: Claim>(values: AcVec<T>) -> KernelResult<AcVec<T>> {
    if (values.capacity() - values.len()) * size_of::<T>() <= SPARE_BYTES {
        return Ok(values);
    }
    let mut fitted = AcVec::with_capacity_in(values.len(), values.allocator().clone())?;
    fitted.extend_from_slice(&values)?;
    Ok(fitted)
}

/// A validated program: its instructions in evaluation order, each with its
/// operation resolved to a kernel, and its roots.
pub struct Program {
    instrs: AcVec<Instr>,
    args: AcVec<u16>,
    imms: AcVec<i64>,
    roots: AcVec<u16>,
    /// The type Java gave each root. A decimal the instruction computes can have fewer digits.
    root_types: AcVec<SqlType>,
    /// The texts of the constants, which views point into: nothing moves or
    /// changes them.
    pool: AcVec<u8>,
    /// The values of the constants, which the vectors of every state read in place.
    constants: AcVec<Constant>,
    column_count: u32,
    /// The prepared kernels, in the order of their instructions.
    preparations: AcVec<Preparation>,
    sites: AcVec<Site>,
    /// There once a batch has a column with a dictionary, see [`Program::dict_sites`].
    dict_sites: OnceLock<DictSites>,
    order: Order,
    outputs: AcVec<Root>,
    /// The conjuncts of the root of a filter, none for any other program.
    conjuncts: AcVec<Conjunct>,
    layout: Layout,
    scratch: Scratch,
    cse: Cse,
    /// Whether a row of a root can fail on a value, excluding pure symbol
    /// dictionary interning.
    can_fail_row: bool,
}

/// A value of up to [`MAX_WIDTH`] bytes, aligned for any type.
pub type Constant = [u64; MAX_WIDTH / size_of::<u64>()];

// The drivers of a query share its program, prepared kernels included.
const _: fn() = || {
    fn is_shared<T: Send + Sync>() {}
    is_shared::<Program>();
};

impl Program {
    /// Parses and validates the bytes Java wrote, and prepares the kernels
    /// whose setup is constant.
    pub fn parse(bytes: &[u8], allocator: QdbAllocator) -> KernelResult<Self> {
        let mut program = Builder::new(allocator).parse(bytes)?;
        program.prepare()?;
        Ok(program)
    }

    /// Finds out how the instructions evaluate best: which of them values by symbol key,
    /// which once for an execution, in which order, and where each writes its values. Each
    /// step reads what the ones before it found.
    fn plan(&mut self, builder_flags: &[u8], allocator: &QdbAllocator) -> KernelResult<()> {
        self.sites = keyed::sites(self, allocator)?;
        for (site, &Site { instr, .. }) in self.sites.iter().enumerate() {
            self.instrs[instr as usize].site = Some(site as u16);
        }
        registers::mark_held(&mut self.instrs, &self.args, allocator)?;
        for at in 0..self.instrs.len() {
            self.instrs[at].levels = self.levels(&self.instrs[at]);
        }
        self.mark_compactable();
        self.order = Order::of(self, allocator)?;
        self.conjuncts = filter::conjuncts(self, allocator)?;
        self.outputs = output::roots(self, allocator)?;
        self.assign_arenas(allocator)?;
        self.cse = cse::analyze(self, builder_flags, allocator)?;
        self.propagate_cse_compactable(allocator)?;
        output::mark_writers(self)?;
        let (layout, rooms) = registers::assign(self, allocator)?;
        self.layout = layout;
        for (instr, &room) in self.instrs.iter_mut().zip(rooms.iter()) {
            instr.room = room;
        }
        self.scratch = Scratch::of(self);
        Ok(())
    }

    /// Finds the decimals of 128 and 256 bits all of whose readers take compact values.
    fn mark_compactable(&mut self) {
        let Self { instrs, args, roots, .. } = self;
        for instr in instrs.iter_mut() {
            let is_wide = matches!(instr.ty.tag(), tag::DECIMAL128 | tag::DECIMAL256);
            instr.is_compactable = is_wide && !instr.is_held && instr.site.is_none();
        }
        for &root in roots.iter() {
            if instrs[root as usize].flags & flags::COMPACT == 0 {
                instrs[root as usize].is_compactable = false;
            }
        }
        propagate_compactable_down(instrs, args);
    }

    /// Intersects `is_compactable` across same-width CSE slot members so a compact
    /// producer never feeds a statically non-compactable consumer of the same type.
    fn propagate_cse_compactable(&mut self, allocator: &QdbAllocator) -> KernelResult<()> {
        let Self { instrs, args, cse, .. } = self;
        if cse.is_empty() {
            return Ok(());
        }
        let mut slot_compact = AcVec::with_capacity_in(cse.slot_count(), allocator.clone())?;
        slot_compact.resize(cse.slot_count(), true)?;
        let mut slot_same_width = AcVec::with_capacity_in(cse.slot_count(), allocator.clone())?;
        slot_same_width.resize(cse.slot_count(), true)?;
        for (at, instr) in instrs.iter().enumerate() {
            if let Some(slot) = cse.slot_of(at as u16) {
                let producer_ty = instrs[cse.producer(slot) as usize].ty;
                if instr.ty != producer_ty {
                    slot_same_width[slot as usize] = false;
                }
            }
        }
        loop {
            slot_compact.fill(true);
            for (at, instr) in instrs.iter().enumerate() {
                if let Some(slot) = cse.slot_of(at as u16) {
                    if slot_same_width[slot as usize] {
                        slot_compact[slot as usize] &= instr.is_compactable;
                    }
                }
            }
            let mut changed = false;
            for (at, instr) in instrs.iter_mut().enumerate() {
                if let Some(slot) = cse.slot_of(at as u16) {
                    if slot_same_width[slot as usize]
                        && instr.is_compactable
                        && !slot_compact[slot as usize]
                    {
                        instr.is_compactable = false;
                        changed = true;
                    }
                }
            }
            if !changed {
                break;
            }
            propagate_compactable_down(instrs, args);
        }
        Ok(())
    }

    /// Gives the texts that hold for an execution, and those of each VARCHAR output, an
    /// arena of their own.
    fn assign_arenas(&mut self, allocator: &QdbAllocator) -> KernelResult<()> {
        let Self { instrs, args, outputs, .. } = self;
        if !instrs.iter().any(|instr| instr.ty.is_variable()) {
            return Ok(());
        }
        let mut open = AcVec::new_in(allocator.clone());
        for (at, instr) in instrs.iter().enumerate() {
            if instr.is_held {
                open.push((at as u16, Texts::HELD))?;
            }
        }
        for root in outputs.iter().filter(|root| root.ty == SqlType::VARCHAR) {
            open.push((root.instr, root.arena))?;
        }
        while let Some(&(at, arena)) = open.as_slice().last() {
            open.truncate(open.len() - 1);
            let instr = &mut instrs[at as usize];
            if instr.arena == arena
                || instr.arena == Texts::HELD
                || (instr.is_held && arena != Texts::HELD)
            {
                continue;
            }
            instr.arena = arena;
            let args = args_of(args, instr);
            for (index, &arg) in args.iter().enumerate() {
                // the text of an output is one that a kernel computed, or that of the
                // operand which it chooses
                if arena == Texts::HELD || instr.op.is_choice(index, args.len()) {
                    open.push((arg, arena))?;
                }
            }
        }
        Ok(())
    }

    /// Prepares the kernels whose setup is constant. One whose setup has an
    /// invalid value stays unprepared, with those that follow it, which may
    /// depend on it: the states report the error when they open.
    fn prepare(&mut self) -> KernelResult<()> {
        if !self
            .preparations
            .iter()
            .any(|preparation| preparation.scope == Scope::Program)
        {
            return Ok(());
        }
        let allocator = self.allocator().clone();
        let tier = Tier::detect();
        let mut memory = Memory::new(self, &allocator)?;
        memory.registers.begin_ahead(self)?;
        let mut evaluator = Evaluator::new(allocator.clone(), tier);
        for at in 0..self.preparations.len() {
            let Preparation { instr, scope, .. } = self.preparations[at];
            if scope != Scope::Program {
                continue;
            }
            let batch = Batch {
                program: self,
                slots: Slots::NONE,
                columns: &[],
                rows: 1,
                fallible: None,
                keyed: None,
                dict_keyed: None,
                services: Services::NONE,
                is_drawn: false,
            };
            memory.clear(self);
            let kernel = prepare(instr, &batch, &mut evaluator, &mut memory, &allocator)?;
            if kernel.is_none() {
                break;
            }
            self.preparations[at].kernel = kernel;
        }
        Ok(())
    }

    pub fn instrs(&self) -> &[Instr] {
        &self.instrs
    }

    pub fn instr_mut(&mut self, index: usize) -> KernelResult<&mut Instr> {
        self.instrs
            .get_mut(index)
            .ok_or_else(|| KernelError::invalid(format!("no instruction {index}")))
    }

    pub fn instr(&self, index: usize) -> KernelResult<&Instr> {
        self.instrs
            .get(index)
            .ok_or_else(|| KernelError::invalid(format!("no instruction {index}")))
    }

    /// The [`Instr::levels`] of `instr`, whose operands know theirs.
    fn levels(&self, instr: &Instr) -> u8 {
        match instr.op {
            _ if instr.is_held => 1,
            _ if instr.site.is_some() => 0,
            Op::Column { .. } | Op::Ref => 1,
            Op::Kernel(_) | Op::Reversed(_) | Op::Guarded { .. } => {
                let mut below = self.args(instr).iter().enumerate().map(|(at, &arg)| {
                    let arg = self.instrs.get(arg as usize)?;
                    let is_straight = (1..MAX_LEVELS).contains(&arg.levels)
                        && match instr.op {
                            // the guard spares an operand its failures alone
                            Op::Guarded { first, .. } => at == first as usize || !arg.can_fail,
                            _ => true,
                        };
                    is_straight.then_some(arg.levels)
                });
                below
                    .try_fold(0, |all: u8, levels| Some(all.max(levels?)))
                    .map_or(0, |below| below + 1)
            }
            _ => 0,
        }
    }

    pub fn args(&self, instr: &Instr) -> &[u16] {
        args_of(&self.args, instr)
    }

    pub fn imms(&self, instr: &Instr) -> &[i64] {
        range_of(&self.imms, instr.first_imm, instr.imm_count)
    }

    pub fn roots(&self) -> &[u16] {
        &self.roots
    }

    /// The type of the values of each root for its reader.
    pub fn root_types(&self) -> &[SqlType] {
        &self.root_types
    }

    /// How many roots are a VARCHAR.
    pub fn text_outputs(&self) -> usize {
        let is_text = |ty: &&SqlType| **ty == SqlType::VARCHAR;
        self.root_types.iter().filter(is_text).count()
    }

    /// Whether a kernel may [cut](crate::kernel::error::KernelError::cut) a piece.
    pub fn may_cut(&self) -> bool {
        self.instrs
            .iter()
            .any(|instr| matches!(instr.op, Op::Prepared(preparer) if preparer.may_cut))
    }

    /// The output of each root.
    pub fn outputs(&self) -> &[Root] {
        &self.outputs
    }

    /// The conjuncts of a filter, in the order of the query, or none when the program
    /// computes anything else.
    pub fn conjuncts(&self) -> &[Conjunct] {
        &self.conjuncts
    }

    pub fn layout(&self) -> &Layout {
        &self.layout
    }

    /// What the values between the columns and the outputs take.
    pub fn scratch(&self) -> &Scratch {
        &self.scratch
    }

    /// Compile-time Common Subexpression Elimination plan for this program.
    #[inline(always)]
    pub fn cse(&self) -> &Cse {
        &self.cse
    }

    /// Whether a row of a root can fail, see [`Instr::can_fail`]. A constant
    /// root reads no row.
    pub fn can_fail(&self) -> bool {
        self.roots
            .iter()
            .filter_map(|&root| self.instrs.get(root as usize))
            .any(|root| root.can_fail && root.scope != Scope::Program)
    }

    /// Whether a row of a root can fail on a value, excluding pure symbol
    /// dictionary interning. A constant root reads no row.
    pub fn can_fail_row(&self) -> bool {
        self.can_fail_row
    }

    pub fn pool(&self) -> &[u8] {
        &self.pool
    }

    /// The value of an [`Op::Constant`].
    pub fn constant(&self, at: u32) -> KernelResult<&Constant> {
        self.constants
            .get(at as usize)
            .ok_or_else(|| KernelError::invalid(format!("no constant {at}")))
    }

    /// The allocator of the program, and of what a state keeps for as long as it
    /// holds the program.
    pub fn allocator(&self) -> &QdbAllocator {
        self.pool.allocator()
    }

    /// One more than the highest input column a COLUMN instruction reads.
    pub fn column_count(&self) -> u32 {
        self.column_count
    }

    /// The instructions that depend on one SYMBOL column alone, see
    /// [`crate::kernel::expr::keyed`].
    pub fn sites(&self) -> &[Site] {
        &self.sites
    }

    pub fn site(&self, index: u16) -> KernelResult<&Site> {
        self.sites
            .get(index as usize)
            .ok_or_else(|| KernelError::invalid(format!("no site {index}")))
    }

    /// The instructions that depend on one `layout::DICT`-eligible column alone. The first call,
    /// for a batch with such a column, finds them.
    pub fn dict_sites(&self) -> KernelResult<&DictSites> {
        match self.dict_sites.get() {
            Some(sites) => Ok(sites),
            None => {
                // the one of a driver that was faster stays
                let sites = DictSites::of(self, self.allocator())?;
                Ok(self.dict_sites.get_or_init(|| sites))
            }
        }
    }

    /// The [sites](Program::dict_sites) that a batch before found, if any did.
    #[inline(always)]
    pub fn found_dict_sites(&self) -> Option<&DictSites> {
        self.dict_sites.get()
    }

    /// The calls whose rows evaluate in an order of their own.
    pub fn order(&self) -> &Order {
        &self.order
    }

    pub fn preparations(&self) -> &[Preparation] {
        &self.preparations
    }

    /// The preparation of the kernel of instruction `instr`, and its index.
    pub fn preparation(&self, instr: u16) -> KernelResult<(usize, &Preparation)> {
        self.preparations
            .binary_search_by_key(&instr, |preparation| preparation.instr)
            .ok()
            .and_then(|at| Some((at, self.preparations.get(at)?)))
            .ok_or_else(|| KernelError::invalid(format!("instruction {instr} prepares no kernel")))
    }
}

/// Propagates `is_compactable` downward from every reader to its operands.
fn propagate_compactable_down(instrs: &mut [Instr], args: &[u16]) {
    // the readers of a value come after it
    for at in (0..instrs.len()).rev() {
        let (op, is_compactable) = (instrs[at].op, instrs[at].is_compactable);
        let instr_args = args_of(args, &instrs[at]);
        let arg_count = instr_args.len();
        for (index, &arg) in instr_args.iter().enumerate() {
            instrs[arg as usize].is_compactable &= match op {
                Op::Kernel(kernel) | Op::Guarded { kernel, .. } => kernel.takes_compact,
                // its value is that of the argument
                Op::Ref => is_compactable,
                // the first argument is the value that every REF names
                Op::Let => index == 0 || is_compactable,
                // CASE, CHOOSE and COALESCE accept compact and wide decimal arms alike:
                // they write compact when compactable and every active arm fits in 64 bits,
                // and widen compact arms on the fly otherwise.
                Op::Case { has_else } => index % 2 == 1 || (has_else && index + 1 == arg_count),
                Op::Choose { .. } => index >= 1,
                Op::Coalesce => true,
                _ => false,
            };
        }
    }
}

/// The text whose symbol instruction `at` computes, if it does.
fn interned(instrs: &[Instr], args: &[u16], at: u16) -> Option<u16> {
    let instr = instrs.get(at as usize)?;
    let text = args_of(args, instr).first().copied();
    text.filter(|_| ops::interns(&instr.op))
}

/// The VARCHAR whose STRING or SYMBOL instruction `at` computes, if it does.
fn decoded(instrs: &[Instr], args: &[u16], at: u16) -> Option<u16> {
    let instr = instrs.get(interned(instrs, args, at).unwrap_or(at) as usize)?;
    let is_decoding = matches!(instr.op, Op::Kernel(kernel) if kernel.role == Role::Decoding);
    let text = args_of(args, instr).first().copied();
    text.filter(|_| is_decoding)
}

pub(super) fn args_of<'a>(args: &'a [u16], instr: &Instr) -> &'a [u16] {
    range_of(args, instr.first_arg, instr.arg_count)
}

fn range_of<T>(values: &[T], first: u32, count: u16) -> &[T] {
    let first = first as usize;
    values
        .get(first..first + count as usize)
        .unwrap_or_default()
}

/// An instruction as Java wrote it, before its operation resolves.
pub struct RawInstr<'a> {
    pub name: &'a str,
    pub flags: u16,
    /// The type of the values, see [`Instr::ty`].
    pub ty: SqlType,
    /// The type SQL gives the expression.
    pub declared: SqlType,
    pub position: i32,
    /// The final indexes of the arguments, after the conversions the
    /// arguments' own resolutions inserted.
    pub args: &'a [u16],
    /// The SQL source positions of the raw arguments as Java wrote them, before `Op::Forward`
    /// collapses a no-op cast onto its operand.
    pub arg_positions: &'a [i32],
    pub imms: &'a [i64],
}

/// What a resolution sees of the program built so far: the types, the flags
/// and the scopes of the arguments, and the constant pool.
pub struct Context<'a> {
    pub(crate) instrs: &'a [Instr],
    pub(crate) args: &'a [u16],
    pub(crate) pool: &'a [u8],
    pub(crate) constants: &'a RefCell<AcVec<Constant>>,
}

impl Context<'_> {
    pub fn arg_type(&self, raw: &RawInstr, index: usize) -> KernelResult<SqlType> {
        Ok(self.arg(raw, index)?.ty)
    }

    pub fn arg(&self, raw: &RawInstr, index: usize) -> KernelResult<&Instr> {
        let arg = *raw
            .args
            .get(index)
            .ok_or_else(|| KernelError::invalid(format!("{} has no argument {index}", raw.name)))?;
        self.instrs
            .get(arg as usize)
            .ok_or_else(|| KernelError::invalid(format!("no instruction {arg}")))
    }

    pub fn pool(&self) -> &[u8] {
        self.pool
    }

    /// Whether argument `index` is a STRING or a SYMBOL that decodes a VARCHAR, see
    /// [`Mode::Encoded`].
    pub fn is_decoded(&self, raw: &RawInstr, index: usize) -> bool {
        let arg = raw.args.get(index);
        arg.is_some_and(|&arg| decoded(self.instrs, self.args, arg).is_some())
    }

    /// The bytes of argument `index` when it is a constant of the query, a
    /// [`View`](crate::kernel::expr::view::View) for one whose size varies.
    pub fn constant(&self, raw: &RawInstr, index: usize) -> KernelResult<Option<[u8; MAX_WIDTH]>> {
        let arg = self.arg(raw, index)?;
        let Op::Constant { at } = arg.op else {
            return Ok(None);
        };
        // an operation with arguments may have a fixed value too
        let constant = self.constants.borrow().get(at as usize).copied();
        Ok(constant.filter(|_| arg.is_leaf()).map(|constant| {
            let mut bytes = [0; MAX_WIDTH];
            for (bytes, word) in bytes.as_chunks_mut().0.iter_mut().zip(constant) {
                *bytes = word.to_le_bytes();
            }
            bytes
        }))
    }

    /// The operation whose value is `value` at every row.
    pub fn fixed(&self, value: [u8; MAX_WIDTH]) -> KernelResult<Op> {
        add_constant(self.constants, value)
    }
}

/// Adds `value` to `constants`, and returns the operation that has it.
fn add_constant(constants: &RefCell<AcVec<Constant>>, value: [u8; MAX_WIDTH]) -> KernelResult<Op> {
    let mut constant = Constant::default();
    for (word, &bytes) in constant.iter_mut().zip(value.as_chunks().0) {
        *word = u64::from_le_bytes(bytes);
    }
    let mut constants = constants.borrow_mut();
    constants.push(constant)?;
    Ok(Op::Constant { at: constants.len() as u32 - 1 })
}

/// What a parse keeps of an instruction as Java wrote it.
#[derive(Copy, Clone)]
struct Written {
    /// Its final index.
    at: u16,
    position: i32,
    ty: SqlType,
    is_root: bool,
    /// Whether an instruction read it.
    is_read: bool,
    /// The first instruction of its tree, and the size of the tree.
    tree: (usize, usize),
    /// The last REF that names it, or 0.
    last_ref: usize,
}

impl Written {
    /// One that the parse has not reached.
    const NEW: Self = Self {
        at: 0,
        position: 0,
        ty: SqlType::UNDEFINED,
        is_root: false,
        is_read: false,
        tree: (0, 0),
        last_ref: 0,
    };
}

impl Claim for Written {}

/// Transient per-instruction flags held by [`Builder`] while parsing so [`Instr`] keeps its
/// compact 80-byte size.
pub(crate) const BUILD_CAN_FAIL_ROW: u8 = 1;
pub(crate) const BUILD_IMPURE: u8 = 2;
const BUILD_SCOPE_SHIFT: u8 = 2;
const BUILD_SCOPE_MASK: u8 = 0b11 << BUILD_SCOPE_SHIFT;

#[inline]
fn encode_scope(scope: Scope) -> u8 {
    match scope {
        Scope::Program => 0,
        Scope::Execution => 1 << BUILD_SCOPE_SHIFT,
        Scope::Row => 2 << BUILD_SCOPE_SHIFT,
    }
}

#[inline]
fn decode_scope(bits: u8) -> Scope {
    match (bits & BUILD_SCOPE_MASK) >> BUILD_SCOPE_SHIFT {
        0 => Scope::Program,
        1 => Scope::Execution,
        _ => Scope::Row,
    }
}

struct Builder {
    allocator: QdbAllocator,
    /// The conversions the resolution of the current instruction asks for,
    /// by argument.
    conversions: AcVec<Option<Conversion>>,
    /// The final indexes of the current instruction's arguments.
    converted: AcVec<u16>,
    instrs: AcVec<Instr>,
    /// Per-instruction transient flags ([`BUILD_CAN_FAIL_ROW`], [`BUILD_IMPURE`], and
    /// true [`Scope`] ignoring open `Op::Ref`s), parallel to `instrs`.
    builder_flags: AcVec<u8>,
    /// Minimum unresolved `Op::Ref` target instruction index reachable from each
    /// instruction, or `u16::MAX` when closed. Allocated lazily on the first `Op::Ref`.
    min_open_ref: AcVec<u16>,
    args: AcVec<u16>,
    imms: AcVec<i64>,
    constants: RefCell<AcVec<Constant>>,
    column_count: u32,
    preparations: AcVec<Preparation>,
}

impl Builder {
    fn new(allocator: QdbAllocator) -> Self {
        Self {
            conversions: AcVec::new_in(allocator.clone()),
            converted: AcVec::new_in(allocator.clone()),
            instrs: AcVec::new_in(allocator.clone()),
            builder_flags: AcVec::new_in(allocator.clone()),
            min_open_ref: AcVec::new_in(allocator.clone()),
            args: AcVec::new_in(allocator.clone()),
            imms: AcVec::new_in(allocator.clone()),
            constants: RefCell::new(AcVec::new_in(allocator.clone())),
            column_count: 0,
            preparations: AcVec::new_in(allocator.clone()),
            allocator,
        }
    }

    #[inline]
    fn true_scope_of(&self, index: u16) -> Scope {
        decode_scope(self.builder_flags[index as usize])
    }

    #[inline]
    fn min_open_ref_of(&self, index: u16) -> u16 {
        self.min_open_ref
            .get(index as usize)
            .copied()
            .unwrap_or(u16::MAX)
    }

    fn parse(mut self, bytes: &[u8]) -> KernelResult<Program> {
        let mut reader = Reader { bytes, at: 0 };
        let magic = reader.u32()?;
        if magic != MAGIC {
            return Err(KernelError::invalid(format!(
                "not an expression program [magic={magic:#x}]"
            )));
        }
        let version = reader.u16()?;
        if version != VERSION {
            return Err(KernelError::invalid(format!(
                "unsupported expression program version [version={version}, expected={VERSION}]"
            )));
        }
        let name_count = reader.u16()? as usize;
        let instr_count = reader.u16()? as usize;
        let root_count = reader.u16()? as usize;
        let pool_size = reader.u32()? as usize;

        let mut names = AcVec::with_capacity_in(name_count, self.allocator.clone())?;
        for _ in 0..name_count {
            let length = reader.u8()? as usize;
            let name = std::str::from_utf8(reader.bytes(length)?)
                .map_err(|_| KernelError::invalid("an operation name is not ASCII"))?;
            names.push(name)?;
        }

        // The pool sits after the instructions; read the instructions twice
        // to find it: once to skip, then to build, so a constant's resolution
        // can read its value.
        let instructions_at = reader.at;
        let (mut args, mut most_args, mut imms, mut most_imms) = (0, 0, 0, 0);
        for _ in 0..instr_count {
            reader.skip(12)?;
            let arg_count = reader.u16()? as usize;
            let imm_count = reader.u16()? as usize;
            reader.skip(arg_count * 2 + imm_count * 8)?;
            (args, most_args) = (args + arg_count, most_args.max(arg_count));
            (imms, most_imms) = (imms + imm_count, most_imms.max(imm_count));
        }
        let mut written = AcVec::with_capacity_in(instr_count, self.allocator.clone())?;
        written.resize(instr_count, Written::NEW)?;
        let roots_at = reader.at;
        for _ in 0..root_count {
            if let Some(root) = written.get_mut(reader.u16()? as usize) {
                root.is_root = true;
            }
        }
        let mut pool = AcVec::with_capacity_in(pool_size, self.allocator.clone())?;
        pool.extend_from_slice(reader.bytes(pool_size)?)?;
        if reader.at != bytes.len() {
            return Err(KernelError::invalid(format!(
                "expression program has {} trailing bytes",
                bytes.len() - reader.at
            )));
        }

        // the conversions of arguments come on top
        self.instrs = AcVec::with_capacity_in(instr_count, self.allocator.clone())?;
        self.builder_flags = AcVec::with_capacity_in(instr_count, self.allocator.clone())?;
        self.args = AcVec::with_capacity_in(args, self.allocator.clone())?;
        self.imms = AcVec::with_capacity_in(imms, self.allocator.clone())?;
        self.conversions = AcVec::with_capacity_in(most_args, self.allocator.clone())?;
        self.converted = AcVec::with_capacity_in(most_args, self.allocator.clone())?;
        let mut raw_args = AcVec::with_capacity_in(most_args, self.allocator.clone())?;
        let mut raw_arg_positions = AcVec::with_capacity_in(most_args, self.allocator.clone())?;
        let mut raw_imms = AcVec::with_capacity_in(most_imms, self.allocator.clone())?;
        reader.at = instructions_at;
        for index in 0..instr_count {
            let name = reader.u16()? as usize;
            let flags = reader.u16()?;
            let ty = SqlType::of(reader.i32()?);
            let position = reader.i32()?;
            let arg_count = reader.u16()? as usize;
            let imm_count = reader.u16()? as usize;
            let name = *names.get(name).ok_or_else(|| {
                KernelError::invalid(format!(
                    "instruction {index} names no operation [name={name}]"
                ))
            })?;
            let (mut first, mut size, mut previous) = (index, 1, 0);
            raw_args.clear();
            raw_arg_positions.clear();
            for at in 0..arg_count {
                let arg = reader.u16()? as usize;
                if arg >= index {
                    return Err(KernelError::invalid(format!(
                        "instruction {index} reads instruction {arg}, which does not precede it"
                    )));
                }
                let read: &mut Written = &mut written[arg];
                if read.is_read {
                    return Err(KernelError::invalid(format!(
                        "instruction {arg} has more than one reader"
                    )));
                }
                raw_args.push(read.at)?;
                raw_arg_positions.push(read.position)?;
                if name == "REF" {
                    read.last_ref = index;
                    continue;
                }
                read.is_read = true;
                if read.last_ref > 0 && !(name == "LET" && at == 0) {
                    return Err(KernelError::invalid(format!(
                        "instruction {} names instruction {arg} outside of a LET of its value",
                        read.last_ref
                    )));
                }
                let (tree, count) = read.tree;
                if name == "LET"
                    && at == 1
                    && ((tree, count + previous) != (previous + 1, arg)
                        || written[previous].last_ref > arg)
                {
                    return Err(KernelError::invalid(format!(
                        "the body of LET {index} does not follow its value"
                    )));
                }
                first = first.min(tree);
                size += count;
                previous = arg;
            }
            raw_imms.clear();
            for _ in 0..imm_count {
                raw_imms.push(reader.i64()?)?;
            }
            let raw = RawInstr {
                name,
                flags,
                ty,
                declared: ty,
                position,
                args: &raw_args,
                arg_positions: &raw_arg_positions,
                imms: &raw_imms,
            };
            let mut at = self.add(raw, &pool)?;
            let is_root = written[index].is_root;
            if is_root {
                at = self.read_as(at, ty, position)?;
                if flags & flags::COMPACT != 0 {
                    self.instrs[at as usize].flags |= flags::COMPACT;
                }
            }
            let tree = (first, size);
            written[index] = Written { at, position, ty, is_root, tree, ..Written::NEW };
        }
        let mut roots = AcVec::with_capacity_in(root_count, self.allocator.clone())?;
        let mut root_types = AcVec::with_capacity_in(root_count, self.allocator.clone())?;
        reader.at = roots_at;
        for _ in 0..root_count {
            let root = reader.u16()? as usize;
            let Some(instr) = written.get_mut(root) else {
                return Err(KernelError::invalid(format!(
                    "root {root} is no instruction"
                )));
            };
            if instr.is_read {
                return Err(KernelError::invalid(format!(
                    "root {root} is also the argument of an instruction"
                )));
            }
            if instr.last_ref > 0 {
                return Err(KernelError::invalid(format!(
                    "instruction {} names root {root}",
                    instr.last_ref
                )));
            }
            instr.is_read = true;
            roots.push(instr.at)?;
            root_types.push(instr.ty)?;
        }
        if let Some(unread) = written.iter().position(|instr| !instr.is_read) {
            return Err(KernelError::invalid(format!(
                "instruction {unread} is neither a root nor read by an instruction"
            )));
        }
        let can_fail_row = roots.iter().any(|&root| {
            let at = root as usize;
            self.builder_flags
                .get(at)
                .is_some_and(|&f| f & BUILD_CAN_FAIL_ROW != 0)
                && self
                    .instrs
                    .get(at)
                    .is_some_and(|instr| instr.scope != Scope::Program)
        });
        let mut program = Program {
            instrs: fitted(self.instrs)?,
            args: fitted(self.args)?,
            imms: fitted(self.imms)?,
            roots,
            root_types,
            pool,
            constants: fitted(self.constants.into_inner())?,
            column_count: self.column_count,
            preparations: self.preparations,
            sites: AcVec::new_in(self.allocator.clone()),
            dict_sites: OnceLock::new(),
            order: Order::new(self.allocator.clone()),
            outputs: AcVec::new_in(self.allocator.clone()),
            conjuncts: AcVec::new_in(self.allocator.clone()),
            layout: Layout::new(self.allocator.clone()),
            scratch: Scratch::default(),
            cse: Cse::empty(self.allocator.clone()),
            can_fail_row,
        };
        program.plan(&self.builder_flags, &self.allocator)?;
        // Prune unreachable fused-away preparations (e.g. intermediate LIKE / MultiContains /
        // STRPOS / LOWER nodes) before `Program::prepare()` compiles them or drivers allocate
        // per-kernel scratch structs for them. Seed reachability from both `program.roots` and
        // `program.layout.held()` (since `Evaluator::hold` evaluates every held instruction),
        // and preserve `ops::interns` entries because text readers bypass them at build time
        // while existing callers/tests inspect them.
        if !program.preparations.is_empty() {
            let mut reachable =
                AcVec::with_capacity_in(program.instrs.len(), self.allocator.clone())?;
            reachable.resize(program.instrs.len(), false)?;
            for &root in program.roots.iter() {
                if let Some(flag) = reachable.get_mut(root as usize) {
                    *flag = true;
                }
            }
            for &held in program.layout.held() {
                if let Some(flag) = reachable.get_mut(held as usize) {
                    *flag = true;
                }
            }
            for at in (0..program.instrs.len()).rev() {
                if reachable[at] {
                    for &arg in args_of(&program.args, &program.instrs[at]) {
                        if let Some(flag) = reachable.get_mut(arg as usize) {
                            *flag = true;
                        }
                    }
                }
            }
            let mut kept = 0usize;
            for at in 0..program.preparations.len() {
                let instr = program.preparations[at].instr as usize;
                if reachable[instr] || ops::interns(&program.instrs[instr].op) {
                    if kept != at {
                        program.preparations.swap(kept, at);
                    }
                    kept += 1;
                }
            }
            program.preparations.truncate(kept);
        }
        Ok(program)
    }

    /// Resolves an instruction, inserts the conversions of its arguments its
    /// operation asks for, and appends it. Returns its final index.
    fn add(&mut self, mut raw: RawInstr, pool: &[u8]) -> KernelResult<u16> {
        for (index, &arg) in raw.args.iter().enumerate() {
            let cx = Context {
                instrs: &self.instrs,
                args: &self.args,
                pool,
                constants: &self.constants,
            };
            if let Some(ty) = digits::constant_type(&raw, &cx, index)? {
                // this instruction is the only reader of the constant
                self.instrs[arg as usize].ty = ty;
            }
        }
        let cx = Context {
            instrs: &self.instrs,
            args: &self.args,
            pool,
            constants: &self.constants,
        };
        raw.ty = digits::computed_type(&raw, &cx)?;
        let raw = &raw;
        self.conversions.clear();
        let mut op = registry::resolve(raw, &cx, &mut self.conversions)?;
        self.converted.clear();
        for (index, &arg) in raw.args.iter().enumerate() {
            let final_arg = match self.conversions.get(index).copied().flatten() {
                Some(conversion) => {
                    // a cast fails where the query has the cast, and any other
                    // conversion where it has the operand
                    let position = if raw.name == "CAST" {
                        raw.position
                    } else {
                        raw.arg_positions
                            .get(index)
                            .copied()
                            .unwrap_or(self.source(arg)?.position)
                    };
                    self.convert(arg, conversion, position)?
                }
                None => arg,
            };
            self.converted.push(final_arg)?;
        }
        if matches!(op, Op::Or) && self.converted.len() == 2 {
            if let Some((col_arg, pats, pat_count)) =
                fuse_like_or(&self.instrs, &self.args, &self.constants, &self.converted)
            {
                op = Op::Prepared(
                    crate::kernel::expr::prepared::Preparer::new(
                        crate::kernel::expr::ops::pattern::like::prepare_multi_contains,
                        crate::kernel::expr::prepared::SetupArgs::from(1),
                    )
                    .on_column(0),
                );
                self.converted.clear();
                self.converted.push(col_arg)?;
                for &pat in &pats[..pat_count] {
                    self.converted.push(pat)?;
                }
            }
        }
        if raw.name == "LT_INT" && self.converted.len() == 2 {
            if let Some((col_arg, needle_arg, prepare)) = fuse_strpos_positive(
                raw.flags & flags::NEGATED != 0,
                &self.instrs,
                &self.args,
                &self.constants,
                &self.converted,
            ) {
                op = Op::Prepared(
                    crate::kernel::expr::prepared::Preparer::new(
                        prepare,
                        crate::kernel::expr::prepared::SetupArgs::at(1),
                    )
                    .on_column(0),
                );
                self.converted.clear();
                self.converted.push(col_arg)?;
                self.converted.push(needle_arg)?;
            }
        }
        if matches!(raw.name, "EQ_STR" | "EQ_VARCHAR_STR")
            && raw.flags & flags::NEGATED == 0
            && self.converted.len() == 2
        {
            if let Some((col_arg, const_arg, prepare)) =
                fuse_lower_eq_ascii(&self.instrs, &self.args, &self.constants, &self.converted)
            {
                op = Op::Prepared(
                    crate::kernel::expr::prepared::Preparer::new(
                        prepare,
                        crate::kernel::expr::prepared::SetupArgs::at(1),
                    )
                    .on_column(0),
                );
                self.converted.clear();
                self.converted.push(col_arg)?;
                self.converted.push(const_arg)?;
            }
        }
        if let Op::Prepared(preparer) = &mut op {
            // any other argument than a column evaluates
            preparer.column = preparer.column.filter(|&index| {
                let arg = self.converted.get(index as usize);
                let arg = arg.and_then(|&arg| self.instrs.get(arg as usize));
                arg.is_some_and(|arg| matches!(arg.op, Op::Column { .. }))
            });
        }
        if matches!(op, Op::Forward) {
            let arg = self.converted.first().copied();
            let value = arg.and_then(|arg| self.instrs.get_mut(arg as usize));
            return match (arg, value) {
                (Some(arg), Some(value)) if value.ty.is_stored_as(raw.ty) => {
                    value.declared = raw.declared;
                    Ok(arg)
                }
                _ => Err(KernelError::invalid(format!(
                    "{} forwards no argument of its type {}",
                    raw.name, raw.ty
                ))),
            };
        }
        if matches!(op, Op::Constant { .. }) {
            // an operation of a fixed value reads none of its arguments
            self.converted.clear();
        }
        let first_arg = self.args.len() as u32;
        self.args.extend_from_slice(&self.converted)?;
        let imms = if op.reads_imms() { raw.imms } else { &[] };
        let first_imm = self.add_imms(imms)?;
        if let Op::Column { index } = op {
            self.column_count = self.column_count.max(index + 1);
        }
        let mut can_fail = op.can_fail();
        let mut can_fail_row = op.can_fail_row();
        let mut work = op.work(self.converted.len());
        let mut true_scope = match op {
            Op::Constant { .. } | Op::Ref => Scope::Program,
            Op::Column { .. } | Op::Ordered(_) => Scope::Row,
            Op::Bind { .. } | Op::BindList { .. } => Scope::Execution,
            _ => volatility(raw.flags),
        };
        let mut min_open_ref = u16::MAX;
        let mut setup_scope = Scope::Program;
        for (index, &arg_index) in self.converted.iter().enumerate() {
            let arg = self
                .instrs
                .get(arg_index as usize)
                .ok_or_else(|| KernelError::invalid(format!("no instruction {arg_index}")))?;
            true_scope = true_scope.max(self.true_scope_of(arg_index));
            if matches!(op, Op::Ref) {
                min_open_ref = min_open_ref
                    .min(arg_index)
                    .min(self.min_open_ref_of(arg_index));
            } else {
                min_open_ref = min_open_ref.min(self.min_open_ref_of(arg_index));
            }
            if op.is_setup(index) {
                setup_scope = setup_scope.max(arg.scope);
            } else if !matches!(op, Op::Ref) {
                can_fail |= arg.can_fail;
                can_fail_row |= self.builder_flags[arg_index as usize] & BUILD_CAN_FAIL_ROW != 0;
                work = work.saturating_add(arg.work);
                if arg.op.is_list() {
                    return Err(KernelError::invalid(format!(
                        "{} reads a list of values as its argument {index}",
                        raw.name
                    )));
                }
            }
        }
        if matches!(op, Op::Let) {
            if let Some(&value) = self.converted.first() {
                if min_open_ref == value {
                    min_open_ref = u16::MAX;
                }
            }
        }
        let scope = if min_open_ref != u16::MAX {
            // an open REF holds only inside its enclosing LET, where no kernel prepares
            Scope::Row
        } else {
            true_scope
        };
        if scope < Scope::Row {
            work = 0;
        } else if raw.flags & flags::LOOKED_UP != 0 {
            // a comparison of keys
            work = 1;
        }
        let null_check_flag = self.null_check_flag(raw, &self.converted, can_fail);
        let is_impure = matches!(
            raw.name,
            "SYSTEM_CLOCK" | "TIMESTAMP_SEQUENCE" | "LIST" | "PROBE"
        );
        let instr = self.push(
            Instr {
                op,
                ty: raw.ty,
                declared: raw.declared,
                flags: raw.flags | null_check_flag,
                position: raw.position,
                first_arg,
                first_imm,
                arg_count: self.converted.len() as u16,
                imm_count: imms.len() as u16,
                can_fail,
                work,
                scope,
                site: None,
                levels: 0,
                is_held: false,
                is_output: false,
                is_compactable: false,
                arena: Texts::SCRATCH,
                room: Room::None,
            },
            can_fail_row,
            is_impure,
            true_scope,
            min_open_ref,
        )?;
        self.prepare(op, instr, setup_scope, raw.name)?;
        Ok(instr)
    }

    /// Returns [`flags::IS_NULL_CHECK`] or [`flags::IS_NOT_NULL_CHECK`] when `raw` is a
    /// non-failing direct-column equality check against a compile-time NULL constant, or `0`.
    fn null_check_flag(&self, raw: &RawInstr, converted: &[u16], can_fail: bool) -> u16 {
        if can_fail || raw.ty.tag() != tag::BOOLEAN {
            return 0;
        }
        if raw.name == "NOT" && converted.len() == 1 {
            if let Some(arg) = self.instrs.get(converted[0] as usize) {
                if arg.flags & flags::IS_NULL_CHECK != 0 {
                    return flags::IS_NOT_NULL_CHECK;
                }
                if arg.flags & flags::IS_NOT_NULL_CHECK != 0 {
                    return flags::IS_NULL_CHECK;
                }
            }
            return 0;
        }
        if converted.len() != 2 {
            return 0;
        }
        if !matches!(
            raw.name,
            "EQ_VARCHAR"
                | "EQ_STR"
                | "EQ_VARCHAR_STR"
                | "EQ_BINARY"
                | "EQ_INT"
                | "EQ_LONG"
                | "EQ_DATE"
                | "EQ_TIMESTAMP"
                | "EQ_IPV4"
                | "EQ_FLOAT"
                | "EQ_DOUBLE"
                | "EQ_UUID"
                | "EQ_LONG128"
                | "EQ_LONG256"
                | "EQ_GEOHASH"
                | "EQ_DECIMAL"
        ) {
            return 0;
        }
        for (col_at, null_at) in [(0, 1), (1, 0)] {
            let Some(col_instr) = self.instrs.get(converted[col_at] as usize) else {
                continue;
            };
            if !matches!(col_instr.op, Op::Column { .. }) {
                continue;
            }
            if self.is_constant_null_instr(converted[null_at])
                || raw
                    .args
                    .get(null_at)
                    .is_some_and(|&arg| self.is_constant_null_instr(arg))
            {
                return if raw.flags & flags::NEGATED != 0 {
                    flags::IS_NOT_NULL_CHECK
                } else {
                    flags::IS_NULL_CHECK
                };
            }
        }
        0
    }

    fn is_constant_null_instr(&self, index: u16) -> bool {
        let Some(instr) = self.instrs.get(index as usize) else {
            return false;
        };
        let Op::Constant { at } = instr.op else {
            return false;
        };
        if !instr.is_leaf() {
            return false;
        }
        match instr.ty.tag() {
            tag::NULL => return true,
            tag::BOOLEAN | tag::BYTE | tag::SHORT | tag::CHAR => return false,
            _ => {}
        }
        let Some(width) = instr.ty.vector_width() else {
            return false;
        };
        let Some(constant) = self.constants.borrow().get(at as usize).copied() else {
            return false;
        };
        let mut bytes = [0u8; MAX_WIDTH];
        for (dst, word) in bytes.as_chunks_mut().0.iter_mut().zip(constant) {
            *dst = word.to_le_bytes();
        }
        match instr.ty.tag() {
            tag::FLOAT => f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]).is_nan(),
            tag::DOUBLE => f64::from_le_bytes(bytes[..8].try_into().unwrap()).is_nan(),
            _ => crate::kernel::expr::types::null_bytes(instr.ty)
                .is_some_and(|null| bytes.get(..width) == null.get(..width)),
        }
    }

    /// Records the kernel that instruction `instr`, a call of `name`, prepares, if it does,
    /// from values of `scope`.
    fn prepare(&mut self, op: Op, instr: u16, scope: Scope, name: &str) -> KernelResult<()> {
        if op.preparer().is_none() {
            return Ok(());
        }
        if scope == Scope::Row {
            return Err(KernelError::invalid(format!(
                "{} prepares from a value that changes from row to row",
                name
            )));
        }
        self.preparations
            .push(Preparation { instr, scope, kernel: None })?;
        Ok(())
    }

    /// Appends the conversion of instruction `arg`, step by step, whose errors
    /// are at `position`, and returns the index of the last instruction.
    fn convert(&mut self, arg: u16, conversion: Conversion, position: i32) -> KernelResult<u16> {
        let source = self.source(arg)?.declared;
        let mut arg = arg;
        if self.stores(arg, conversion.target)? {
            return Ok(arg);
        }
        if conversion.mode == Mode::Encoded {
            return decoded(&self.instrs, &self.args, arg)
                .ok_or_else(|| KernelError::invalid("a text of no VARCHAR"));
        }
        if conversion.target != SqlType::SYMBOL {
            // the text of a computed symbol is the text it interns
            if let Some(text) = interned(&self.instrs, &self.args, arg) {
                arg = text;
                if self.source(arg)?.ty == conversion.target {
                    return Ok(arg);
                }
            }
        }
        loop {
            let from = self.source(arg)?;
            if from.op.is_list() {
                return Err(KernelError::invalid(format!(
                    "a list of {} converts to no {}",
                    from.ty, conversion.target
                )));
            }
            let mut step = conversion;
            let mut op = registry::conversion(from.ty, step)?;
            while let Op::Through(inner) = op {
                step = inner;
                op = registry::conversion(from.ty, step)?;
            }
            // the last step names the type the value has, not its text's
            let named = if step == conversion { source } else { from.ty };
            arg = self.append_conversion(arg, named, step, op, position)?;
            if step == conversion {
                return Ok(arg);
            }
        }
    }

    /// The instruction whose value is that of `arg`, stored as the reader of a
    /// root reads the type `ty`: the narrower type of a decimal converts.
    fn read_as(&mut self, arg: u16, ty: SqlType, position: i32) -> KernelResult<u16> {
        let source = self.source(arg)?;
        if source.ty.is_stored_as(ty) {
            return Ok(arg);
        }
        self.convert(
            arg,
            Conversion { target: ty, mode: Mode::Implicit },
            position,
        )
    }

    /// Whether `arg` computes values that are those of `target` as they are, or
    /// that its kernel stores so just as well. It has that type from now on.
    fn stores(&mut self, arg: u16, target: SqlType) -> KernelResult<bool> {
        let source = self.source(arg)?;
        let is_stored = match source.op {
            // the caller of the program checks the types of its inputs
            Op::Column { .. } | Op::Bind { .. } | Op::BindList { .. } => false,
            Op::Kernel(kernel) | Op::Guarded { kernel, .. } if kernel.role == Role::AnyStorage => {
                target.is_decimal()
                    && target.decimal_scale() == source.ty.decimal_scale()
                    && target.decimal_precision() >= source.ty.decimal_precision()
            }
            _ => source.ty.is_stored_as(target),
        };
        if is_stored {
            self.instrs[arg as usize].ty = target;
        }
        Ok(is_stored)
    }

    fn source(&self, arg: u16) -> KernelResult<&Instr> {
        self.instrs
            .get(arg as usize)
            .ok_or_else(|| KernelError::invalid(format!("no instruction {arg}")))
    }

    /// Appends `op`, which converts instruction `arg`, a value of `source`, as
    /// `conversion` asks.
    fn append_conversion(
        &mut self,
        arg: u16,
        source: SqlType,
        conversion: Conversion,
        op: Op,
        position: i32,
    ) -> KernelResult<u16> {
        // a conversion reads the type it converts from and its mode
        let imms = [source.code() as i64, conversion.mode as i64];
        let op = self.folded(arg, conversion.target, &imms, op)?;
        let from = self.source(arg)?;
        let from_can_fail_row = self.builder_flags[arg as usize] & BUILD_CAN_FAIL_ROW != 0;
        let from_flags = from.flags;
        let (
            first_arg,
            first_imm,
            arg_count,
            imm_count,
            can_fail,
            can_fail_row,
            work,
            scope,
            true_scope,
            min_open_ref,
            flags,
        ) = if matches!(op, Op::Constant { .. }) {
            (
                self.args.len() as u32,
                self.imms.len() as u32,
                0,
                0,
                false,
                false,
                0,
                Scope::Program,
                Scope::Program,
                u16::MAX,
                from_flags & (flags::CONSTANT | flags::RUNTIME_CONSTANT),
            )
        } else {
            let can_fail = op.can_fail() || from.can_fail && !op.is_setup(0);
            let can_fail_row = op.can_fail_row() || from_can_fail_row && !op.is_setup(0);
            let scope = from.scope;
            let true_scope = self.true_scope_of(arg);
            let min_open_ref = self.min_open_ref_of(arg);
            let work = if scope < Scope::Row {
                0
            } else {
                op.work(1).saturating_add(from.work)
            };
            let first_arg = self.args.len() as u32;
            self.args.push(arg)?;
            let first_imm = self.add_imms(&imms)?;
            (
                first_arg,
                first_imm,
                1,
                imms.len() as u16,
                can_fail,
                can_fail_row,
                work,
                scope,
                true_scope,
                min_open_ref,
                from_flags
                    & (flags::CONSTANT
                        | flags::RUNTIME_CONSTANT
                        | flags::NON_DETERMINISTIC
                        | flags::STABLE_WITHIN_EXECUTION
                        | flags::RANDOM),
            )
        };
        let instr = self.push(
            Instr {
                op,
                ty: conversion.target,
                declared: conversion.target,
                flags,
                position,
                first_arg,
                first_imm,
                arg_count,
                imm_count,
                can_fail,
                work,
                scope,
                site: None,
                levels: 0,
                is_held: false,
                is_output: false,
                is_compactable: false,
                arena: Texts::SCRATCH,
                room: Room::None,
            },
            can_fail_row,
            false,
            true_scope,
            min_open_ref,
        )?;
        // a conversion prepares from its argument, or from its type and mode alone
        let setup_scope = if op.is_setup(0) {
            scope
        } else {
            Scope::Program
        };
        self.prepare(op, instr, setup_scope, "a conversion")?;
        Ok(instr)
    }

    /// The constant that `op`, which converts instruction `arg` to `ty`, computes of another
    /// one, or `op` where a row may fail or a value is a text.
    fn folded(&mut self, arg: u16, ty: SqlType, imms: &[i64], op: Op) -> KernelResult<Op> {
        let from = self.source(arg)?;
        let (Op::Constant { at }, Op::Kernel(kernel)) = (from.op, op) else {
            return Ok(op);
        };
        if !from.is_leaf() {
            return Ok(op);
        }
        let widths = (from.ty.vector_width(), ty.vector_width());
        let (Some(from_width), Some(width)) = widths else {
            return Ok(op);
        };
        if kernel.can_fail
            || from.ty.is_variable()
            || ty.is_variable()
            || from.ty == SqlType::SYMBOL
            || ty == SqlType::SYMBOL
        {
            return Ok(op);
        }
        let source = self.constants.borrow().get(at as usize).copied();
        let source = source.ok_or_else(|| KernelError::invalid(format!("no constant {at}")))?;
        let mut arg = Vector::new(from_width);
        let mut room = Constant::default();
        let mut out = Vector::new(width);
        // SAFETY: both constants stay where they are until the vectors are gone.
        unsafe {
            arg.borrow(source.as_ptr() as *const u8, 1, true);
            out.lend(room.as_mut_ptr() as *mut u8, 1);
        }
        let mut cx = Cx {
            tier: Tier::detect(),
            rows: 1,
            sel: Sel::All(1),
            failures: &mut Failures::new(self.allocator.clone()),
            ty,
            imms,
            services: Services::NONE,
            texts: None,
        };
        (kernel.run)(&mut cx, &Args::one(&arg, from), &mut out)?;
        let mut value = [0; MAX_WIDTH];
        value
            .iter_mut()
            .zip(out.bytes())
            .for_each(|(to, &from)| *to = from);
        add_constant(&self.constants, value)
    }

    /// Adds the immediates of an instruction, unless they are the last ones already, as for
    /// a chain of one operation, and returns where they start.
    fn add_imms(&mut self, imms: &[i64]) -> KernelResult<u32> {
        if !self.imms.ends_with(imms) {
            self.imms.extend_from_slice(imms)?;
        }
        Ok((self.imms.len() - imms.len()) as u32)
    }

    fn push(
        &mut self,
        instr: Instr,
        can_fail_row: bool,
        is_impure: bool,
        true_scope: Scope,
        min_open_ref: u16,
    ) -> KernelResult<u16> {
        let index = self.instrs.len();
        if index >= MAX_INSTRUCTIONS {
            return Err(KernelError::invalid(format!(
                "expression program exceeds {MAX_INSTRUCTIONS} instructions"
            )));
        }
        let bits = (if can_fail_row { BUILD_CAN_FAIL_ROW } else { 0 })
            | (if is_impure { BUILD_IMPURE } else { 0 })
            | encode_scope(true_scope);
        self.builder_flags.push(bits)?;
        if min_open_ref != u16::MAX || !self.min_open_ref.is_empty() {
            if self.min_open_ref.is_empty() {
                self.min_open_ref.resize(index, u16::MAX)?;
            }
            self.min_open_ref.push(min_open_ref)?;
        }
        self.instrs.push(instr)?;
        Ok(index as u16)
    }
}

/// How long the value of a call with `function_flags` holds, whatever its
/// arguments: `BoundExpression.isVolatile` and the values an execution
/// computes once.
pub(crate) fn volatility(function_flags: u16) -> Scope {
    let is_set = |flag: u16| function_flags & flag != 0;
    if is_set(flags::RANDOM)
        || is_set(flags::NON_DETERMINISTIC) && !is_set(flags::STABLE_WITHIN_EXECUTION)
    {
        Scope::Row
    } else if is_set(flags::NON_DETERMINISTIC) {
        Scope::Execution
    } else {
        Scope::Program
    }
}

const MAX_FUSED_LIKE_NEEDLES: usize = 64;

/// Fuses `col LIKE '%a%' OR col LIKE '%b%' ...` on one `VARCHAR` column into a single
/// multi-needle `Prepared` instruction backed by a Teddy prefilter.
fn fuse_like_or(
    instrs: &[Instr],
    args: &[u16],
    constants: &RefCell<AcVec<Constant>>,
    converted: &[u16],
) -> Option<(u16, [u16; MAX_FUSED_LIKE_NEEDLES], usize)> {
    let extract = |idx: u16| -> Option<(u32, u16, &[u16])> {
        let instr = instrs.get(idx as usize)?;
        let Op::Prepared(preparer) = instr.op else {
            return None;
        };
        if preparer.column != Some(0) || instr.arg_count < 2 {
            return None;
        }
        let instr_args = args_of(args, instr);
        let col_arg = *instr_args.first()?;
        let col_instr = instrs.get(col_arg as usize)?;
        let Op::Column { index: col_index } = col_instr.op else {
            return None;
        };
        if col_instr.ty != SqlType::VARCHAR {
            return None;
        }
        if ops::pattern::like::is_multi_contains_like(preparer.prepare) {
            return Some((col_index, col_arg, &instr_args[1..]));
        }
        if !ops::pattern::like::is_utf8_literal_like(preparer.prepare) || instr_args.len() != 2 {
            return None;
        }
        let pat_arg = instr_args[1];
        let pat_instr = instrs.get(pat_arg as usize)?;
        if pat_instr.ty != SqlType::STRING || !pat_instr.is_leaf() {
            return None;
        }
        let Op::Constant { at } = pat_instr.op else {
            return None;
        };
        let constant = constants.borrow().get(at as usize).copied()?;
        let mut raw = [0u8; MAX_WIDTH];
        for (chunk, word) in raw.as_chunks_mut().0.iter_mut().zip(constant) {
            *chunk = word.to_le_bytes();
        }
        let view = crate::kernel::expr::view::View::of_value_bytes(&raw);
        if view.is_null() {
            return None;
        }
        // SAFETY: `constant` holds a `SqlType::STRING` `View` pointing into `pool`.
        let pat_bytes = unsafe { view.bytes(SqlType::STRING) };
        ops::pattern::like::is_pure_contains_utf16(pat_bytes).then_some((
            col_index,
            col_arg,
            &instr_args[1..2],
        ))
    };
    let (col_l, col_arg_l, pats_l) = extract(*converted.first()?)?;
    let (col_r, _col_arg_r, pats_r) = extract(*converted.get(1)?)?;
    let total = pats_l.len() + pats_r.len();
    if col_l != col_r || total > MAX_FUSED_LIKE_NEEDLES {
        return None;
    }
    let mut pats = [0u16; MAX_FUSED_LIKE_NEEDLES];
    pats[..pats_l.len()].copy_from_slice(pats_l);
    pats[pats_l.len()..total].copy_from_slice(pats_r);
    Some((col_arg_l, pats, total))
}

/// Fuses `STRPOS(col, shared) > 0` (`LT_INT(0, pos)`) and `STRPOS(col, shared) >= 1`
/// (`GE_INT(pos, 1)`) on a `VARCHAR` or `STRING` column into a prepared SIMD buffer-scan kernel.
fn fuse_strpos_positive(
    is_negated: bool,
    instrs: &[Instr],
    args: &[u16],
    constants: &RefCell<AcVec<Constant>>,
    converted: &[u16],
) -> Option<(u16, u16, crate::kernel::expr::prepared::PrepareFn)> {
    let const_i32 = |idx: u16| -> Option<i32> {
        let instr = instrs.get(idx as usize)?;
        if instr.ty.tag() != tag::INT || !instr.is_leaf() {
            return None;
        }
        let Op::Constant { at } = instr.op else {
            return None;
        };
        let words = constants.borrow().get(at as usize).copied()?;
        Some(words[0] as i32)
    };
    let pos_idx = if !is_negated {
        // `0 < strpos(col, needle)` -> `strpos(col, needle) > 0`
        if const_i32(converted[0]) != Some(0) {
            return None;
        }
        converted[1]
    } else {
        // `strpos(col, needle) >= 1`
        if const_i32(converted[1]) != Some(1) {
            return None;
        }
        converted[0]
    };
    let pos_instr = instrs.get(pos_idx as usize)?;
    let Op::Guarded { kernel, .. } = pos_instr.op else {
        return None;
    };
    let (is_utf8, as_string) = ops::text::search::is_position_kernel(kernel.run)?;
    if pos_instr.arg_count != 2 {
        return None;
    }
    let pos_args = args_of(args, pos_instr);
    let (col_arg, needle_arg) = (pos_args[0], pos_args[1]);
    let col_instr = instrs.get(col_arg as usize)?;
    if !matches!(col_instr.op, Op::Column { .. }) {
        return None;
    }
    let needle_instr = instrs.get(needle_arg as usize)?;
    if needle_instr.scope >= Scope::Row || needle_instr.can_fail {
        return None;
    }
    let prepare: crate::kernel::expr::prepared::PrepareFn = match (is_utf8, as_string) {
        (true, false) => {
            ops::text::search::prepare_strpos_positive::<crate::kernel::expr::view::Utf8, false>
        }
        (true, true) => {
            ops::text::search::prepare_strpos_positive::<crate::kernel::expr::view::Utf8, true>
        }
        (false, false) => {
            ops::text::search::prepare_strpos_positive::<crate::kernel::expr::view::Utf16, false>
        }
        (false, true) => return None,
    };
    Some((col_arg, needle_arg, prepare))
}

/// Fuses `LOWER(col) = 'ascii_lower'` (and `'ascii_lower' = LOWER(col)`) on a `VARCHAR` or
/// `STRING` column into a prepared direct case-insensitive column-equality kernel.
fn fuse_lower_eq_ascii(
    instrs: &[Instr],
    args: &[u16],
    constants: &RefCell<AcVec<Constant>>,
    converted: &[u16],
) -> Option<(u16, u16, crate::kernel::expr::prepared::PrepareFn)> {
    let check_pair = |lower_idx: u16, const_idx: u16| {
        let lower_instr = instrs.get(lower_idx as usize)?;
        let Op::Kernel(kernel) = lower_instr.op else {
            return None;
        };
        let reads_utf8 = ops::text::transform::is_lower_kernel(kernel.run)?;
        if lower_instr.arg_count != 1 {
            return None;
        }
        let col_arg = *args_of(args, lower_instr).first()?;
        let col_instr = instrs.get(col_arg as usize)?;
        if !matches!(col_instr.op, Op::Column { .. }) {
            return None;
        }
        let expected_ty = if reads_utf8 {
            SqlType::VARCHAR
        } else {
            SqlType::STRING
        };
        if col_instr.ty != expected_ty {
            return None;
        }
        let const_instr = instrs.get(const_idx as usize)?;
        if !const_instr.is_leaf() || !matches!(const_instr.ty.tag(), tag::STRING | tag::VARCHAR) {
            return None;
        }
        let Op::Constant { at } = const_instr.op else {
            return None;
        };
        let constant = constants.borrow().get(at as usize).copied()?;
        let mut raw = [0u8; MAX_WIDTH];
        for (chunk, word) in raw.as_chunks_mut().0.iter_mut().zip(constant) {
            *chunk = word.to_le_bytes();
        }
        let view = crate::kernel::expr::view::View::of_value_bytes(&raw);
        if view.is_null() {
            return None;
        }
        // SAFETY: `constant` holds a text `View` pointing into the program's pool.
        let bytes = unsafe { view.bytes(const_instr.ty) };
        if !ops::text::compare::is_lowercase_ascii_constant(const_instr.ty, bytes) {
            return None;
        }
        let prepare: crate::kernel::expr::prepared::PrepareFn = if reads_utf8 {
            ops::text::compare::prepare_lower_eq_ascii::<crate::kernel::expr::view::Utf8>
        } else {
            ops::text::compare::prepare_lower_eq_ascii::<crate::kernel::expr::view::Utf16>
        };
        Some((col_arg, const_idx, prepare))
    };
    check_pair(converted[0], converted[1]).or_else(|| check_pair(converted[1], converted[0]))
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn bytes(&mut self, count: usize) -> KernelResult<&'a [u8]> {
        let end = self
            .at
            .checked_add(count)
            .filter(|&end| end <= self.bytes.len())
            .ok_or_else(|| {
                KernelError::invalid(format!(
                    "expression program ends early [at={}, needs={count}, size={}]",
                    self.at,
                    self.bytes.len()
                ))
            })?;
        let slice = &self.bytes[self.at..end];
        self.at = end;
        Ok(slice)
    }

    fn skip(&mut self, count: usize) -> KernelResult<()> {
        self.bytes(count).map(|_| ())
    }

    fn array<const N: usize>(&mut self) -> KernelResult<[u8; N]> {
        let mut out = [0u8; N];
        out.copy_from_slice(self.bytes(N)?);
        Ok(out)
    }

    fn u8(&mut self) -> KernelResult<u8> {
        Ok(self.array::<1>()?[0])
    }

    fn u16(&mut self) -> KernelResult<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }

    fn u32(&mut self) -> KernelResult<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    fn i32(&mut self) -> KernelResult<i32> {
        Ok(i32::from_le_bytes(self.array()?))
    }

    fn i64(&mut self) -> KernelResult<i64> {
        Ok(i64::from_le_bytes(self.array()?))
    }
}

#[cfg(test)]
mod preparation_pruning_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::tests::layouts::{utf16, Column};
    use crate::kernel::expr::tests::{fixed, state_on, values, Writer};

    #[test]
    fn fused_like_or_prunes_unreachable_preparations() {
        let tas = TestAllocatorState::new();
        let mut w = Writer::default();
        let mut acc = None;
        for pat in ["%alpha%", "%beta%", "%gamma%", "%delta%", "%epsilon%"] {
            let col = w.column(0, SqlType::VARCHAR);
            let p = w.constant(SqlType::STRING, &utf16(pat));
            let like = w.call("LIKE", SqlType::BOOLEAN, &[col, p]);
            acc = Some(match acc {
                None => like,
                Some(prev) => w.call("OR", SqlType::BOOLEAN, &[prev, like]),
            });
        }
        w.root(acc.unwrap());
        let program = Program::parse(&w.bytes(), tas.allocator()).unwrap();
        assert_eq!(
            program.preparations().len(),
            1,
            "fused 5-arm LIKE OR must keep only the single fused MultiContains preparation"
        );
        let mut s = state_on(&w, Tier::detect(), &tas);
        s.open().unwrap();
        let col = Column::varchar(&[
            Some(b"xxalphayy".to_vec()),
            Some(b"xxepsilonyy".to_vec()),
            Some(b"nope".to_vec()),
        ]);
        // SAFETY: `col` outlives `evaluate`.
        unsafe { s.evaluate(&[col.desc()], 3) }.unwrap();
        assert_eq!(values::<u8>(&s.outputs()[0], 3), vec![1, 1, 0]);
    }

    #[test]
    fn unreachable_held_prepared_op_is_not_pruned() {
        // Test both a direct held `Op::Prepared` (`COALESCE(col_bool, col_int > 0 AND ('hello' LIKE '%ell%'))`)
        // and an `Op::Prepared` nested beneath a held node (`... AND NOT('hello' LIKE '%ell%')`).
        for wrap_not in [false, true] {
            let tas = TestAllocatorState::new();
            let mut w = Writer::default();
            let col_bool = w.column(0, SqlType::BOOLEAN);
            let col_int = w.column(1, SqlType::INT);
            let zero = w.constant(SqlType::INT, &0i32.to_le_bytes());
            let gt = w.call("LT_INT", SqlType::BOOLEAN, &[zero, col_int]);
            let hello = w.constant(SqlType::STRING, &utf16("hello"));
            let pat = w.constant(SqlType::STRING, &utf16("%ell%"));
            let like = w.call("LIKE", SqlType::BOOLEAN, &[hello, pat]);
            let rhs = if wrap_not {
                w.call("NOT", SqlType::BOOLEAN, &[like])
            } else {
                like
            };
            let and = w.call("AND", SqlType::BOOLEAN, &[gt, rhs]);
            // `BOOLEAN` is non-nullable, so `COALESCE` forwards `col_bool` and leaves `and`
            // unreachable from `program.roots`, while `rhs` stays in `program.layout.held()`.
            let coal = w.call("COALESCE", SqlType::BOOLEAN, &[col_bool, and]);
            w.root(coal);

            let program = Program::parse(&w.bytes(), tas.allocator()).unwrap();
            assert!(
                !program.layout().held().is_empty(),
                "expected held instruction (wrap_not={wrap_not})"
            );
            assert_eq!(
                program.preparations().len(),
                1,
                "preparation reachable from layout.held() must not be pruned (wrap_not={wrap_not})"
            );

            let mut s = state_on(&w, Tier::detect(), &tas);
            s.open().unwrap();
            let bools = [0u8, 1, 0, 1];
            let ints = [-1i32, 0, 5, 10];
            let cols = [fixed(SqlType::BOOLEAN, &bools), fixed(SqlType::INT, &ints)];
            // SAFETY: `bools` and `ints` outlive `evaluate`.
            unsafe { s.evaluate(&cols, 4) }.unwrap();
            assert_eq!(values::<u8>(&s.outputs()[0], 4), vec![0, 1, 0, 1]);
            drop((s, program));
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }
}
