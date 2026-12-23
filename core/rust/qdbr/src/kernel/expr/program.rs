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
use crate::kernel::expr::eval::{Batch, Evaluator, Memory};
use crate::kernel::expr::keyed::{self, Site};
use crate::kernel::expr::ops;
use crate::kernel::expr::order::Order;
use crate::kernel::expr::prepared::{prepare, Preparation};
use crate::kernel::expr::registry::{self, Conversion, Op, Scope};
use crate::kernel::expr::services::Services;
use crate::kernel::expr::slots::{SlotType, Slots};
use crate::kernel::expr::types::SqlType;
use crate::kernel::simd::Tier;
use alloc_checked::claim::Claim;
use std::ops::Range;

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
    pub ty: SqlType,
    pub flags: u16,
    /// Where the query has the expression, which some errors show.
    pub position: i32,
    args: Range<u32>,
    imms: Range<u32>,
    /// Whether this instruction or any instruction of its subtree can fail
    /// on a row, so that evaluating it on a row no reader needs could raise
    /// an error the row should not raise. A column that holds errors makes
    /// its readers fail too, in the batches where it does: see
    /// `State::mark_fallible`. What only a preparation evaluates does not
    /// count.
    pub can_fail: bool,
    /// How many light kernels compute the value, [`HEAVY`] when another
    /// operation does too. Where that is little, an operation that chooses
    /// between values computes them at every row rather than choose the rows
    /// first.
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
    /// Whether the value depends on constants alone, cannot fail and points at
    /// nothing a batch writes, so that a vector that holds it keeps it.
    pub is_lasting: bool,
}

impl Instr {
    /// Whether the instruction reads no other.
    pub fn is_leaf(&self) -> bool {
        self.args.is_empty()
    }
}

impl Claim for Instr {}

/// The values of `values` in the memory they take: a query's factory holds its
/// programs from the plan on.
fn fitted<T: Claim>(values: &AcVec<T>) -> KernelResult<AcVec<T>> {
    let mut fitted = AcVec::with_capacity_in(values.len(), values.allocator().clone())?;
    fitted.extend_from_slice(values)?;
    Ok(fitted)
}

/// A validated program: its instructions in evaluation order, each with its
/// operation resolved to a kernel, and its roots.
pub struct Program {
    instrs: AcVec<Instr>,
    args: AcVec<u16>,
    imms: AcVec<i64>,
    roots: AcVec<u16>,
    /// The values of the constants, which views point into: nothing moves or
    /// changes them.
    pool: AcVec<u8>,
    column_count: u32,
    slots: AcVec<Option<SlotType>>,
    /// The prepared kernels, in the order of their instructions.
    preparations: AcVec<Preparation>,
    sites: AcVec<Site>,
    order: Order,
}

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
        let slots = Slots::new(self, tier, &allocator)?;
        let mut memory = Memory::new(self, &allocator)?;
        let mut evaluator = Evaluator::new(allocator.clone(), tier);
        for at in 0..self.preparations.len() {
            let Preparation { instr, scope, .. } = self.preparations[at];
            if scope != Scope::Program {
                continue;
            }
            let batch = Batch {
                program: self,
                slots: &slots,
                columns: &[],
                rows: 1,
                fallible: &[],
                has_input_errors: false,
                keyed: None,
                services: Services::NONE,
                is_drawn: false,
            };
            memory.begin();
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

    pub fn instr(&self, index: usize) -> KernelResult<&Instr> {
        self.instrs
            .get(index)
            .ok_or_else(|| KernelError::invalid(format!("no instruction {index}")))
    }

    /// The [`Instr::levels`] of `instr`, whose operands know theirs.
    fn levels(&self, instr: &Instr) -> u8 {
        match instr.op {
            _ if instr.site.is_some() => 0,
            Op::Column { .. }
            | Op::Constant { .. }
            | Op::ConstantList { .. }
            | Op::Bind { .. }
            | Op::BindList { .. }
            | Op::Fixed { .. }
            | Op::Ref => 1,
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
        self.args
            .get(instr.args.start as usize..instr.args.end as usize)
            .unwrap_or(&[])
    }

    pub fn imms(&self, instr: &Instr) -> &[i64] {
        self.imms
            .get(instr.imms.start as usize..instr.imms.end as usize)
            .unwrap_or(&[])
    }

    pub fn roots(&self) -> &[u16] {
        &self.roots
    }

    /// Whether a row of a root can fail, see [`Instr::can_fail`]. A constant
    /// root reads no row.
    pub fn can_fail(&self) -> bool {
        self.roots
            .iter()
            .filter_map(|&root| self.instrs.get(root as usize))
            .any(|root| root.can_fail && root.scope != Scope::Program)
    }

    pub fn pool(&self) -> &[u8] {
        &self.pool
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

    /// What the instructions expect in each slot, or `None` for a slot that
    /// none reads.
    pub fn slots(&self) -> &[Option<SlotType>] {
        &self.slots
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

/// An instruction as Java wrote it, before its operation resolves.
pub struct RawInstr<'a> {
    pub name: &'a str,
    pub flags: u16,
    pub ty: SqlType,
    pub position: i32,
    /// The final indexes of the arguments, after the conversions the
    /// arguments' own resolutions inserted.
    pub args: &'a [u16],
    pub imms: &'a [i64],
}

/// What a resolution sees of the program built so far: the types, the flags
/// and the scopes of the arguments, and the constant pool.
pub struct Context<'a> {
    pub(crate) instrs: &'a [Instr],
    pub(crate) pool: &'a [u8],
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
}

struct Builder {
    allocator: QdbAllocator,
    /// The conversions the resolution of the current instruction asks for,
    /// by argument.
    conversions: AcVec<Option<Conversion>>,
    /// The final indexes of the current instruction's arguments.
    converted: AcVec<u16>,
    instrs: AcVec<Instr>,
    args: AcVec<u16>,
    imms: AcVec<i64>,
    column_count: u32,
    slots: AcVec<Option<SlotType>>,
    preparations: AcVec<Preparation>,
}

impl Builder {
    fn new(allocator: QdbAllocator) -> Self {
        Self {
            conversions: AcVec::new_in(allocator.clone()),
            converted: AcVec::new_in(allocator.clone()),
            instrs: AcVec::new_in(allocator.clone()),
            args: AcVec::new_in(allocator.clone()),
            imms: AcVec::new_in(allocator.clone()),
            column_count: 0,
            slots: AcVec::new_in(allocator.clone()),
            preparations: AcVec::new_in(allocator.clone()),
            allocator,
        }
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
        for _ in 0..instr_count {
            reader.skip(12)?;
            let arg_count = reader.u16()? as usize;
            let imm_count = reader.u16()? as usize;
            reader.skip(arg_count * 2 + imm_count * 8)?;
        }
        let mut raw_roots = AcVec::with_capacity_in(root_count, self.allocator.clone())?;
        for _ in 0..root_count {
            raw_roots.push(reader.u16()?)?;
        }
        let mut pool = AcVec::with_capacity_in(pool_size, self.allocator.clone())?;
        pool.extend_from_slice(reader.bytes(pool_size)?)?;
        if reader.at != bytes.len() {
            return Err(KernelError::invalid(format!(
                "expression program has {} trailing bytes",
                bytes.len() - reader.at
            )));
        }

        // The final index of each instruction Java wrote, and whether a
        // reader read it.
        let mut final_index = AcVec::with_capacity_in(instr_count, self.allocator.clone())?;
        let mut is_read = AcVec::with_capacity_in(instr_count, self.allocator.clone())?;
        // The first instruction of the tree of each, and the size of the tree.
        let mut trees = AcVec::with_capacity_in(instr_count, self.allocator.clone())?;
        // The last REF that names each, or 0.
        let mut last_ref = AcVec::with_capacity_in(instr_count, self.allocator.clone())?;
        let mut raw_args = AcVec::new_in(self.allocator.clone());
        let mut raw_imms = AcVec::new_in(self.allocator.clone());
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
            for at in 0..arg_count {
                let arg = reader.u16()? as usize;
                if arg >= index {
                    return Err(KernelError::invalid(format!(
                        "instruction {index} reads instruction {arg}, which does not precede it"
                    )));
                }
                let read: &mut bool = &mut is_read[arg];
                if *read {
                    return Err(KernelError::invalid(format!(
                        "instruction {arg} has more than one reader"
                    )));
                }
                raw_args.push(final_index[arg])?;
                if name == "REF" {
                    last_ref[arg] = index;
                    continue;
                }
                *read = true;
                if last_ref[arg] > 0 && !(name == "LET" && at == 0) {
                    return Err(KernelError::invalid(format!(
                        "instruction {} names instruction {arg} outside of a LET of its value",
                        last_ref[arg]
                    )));
                }
                let (tree, count): (usize, usize) = trees[arg];
                if name == "LET"
                    && at == 1
                    && ((tree, count + previous) != (previous + 1, arg) || last_ref[previous] > arg)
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
                position,
                args: &raw_args,
                imms: &raw_imms,
            };
            let at = self.add(&raw, &pool)?;
            final_index.push(at)?;
            is_read.push(false)?;
            trees.push((first, size))?;
            last_ref.push(0)?;
        }
        let mut roots = AcVec::with_capacity_in(root_count, self.allocator.clone())?;
        for &root in raw_roots.iter() {
            let root = root as usize;
            if root >= instr_count {
                return Err(KernelError::invalid(format!(
                    "root {root} is no instruction"
                )));
            }
            if is_read[root] {
                return Err(KernelError::invalid(format!(
                    "root {root} is also the argument of an instruction"
                )));
            }
            if last_ref[root] > 0 {
                return Err(KernelError::invalid(format!(
                    "instruction {} names root {root}",
                    last_ref[root]
                )));
            }
            is_read[root] = true;
            roots.push(final_index[root])?;
        }
        if let Some(unread) = is_read.iter().position(|&read| !read) {
            return Err(KernelError::invalid(format!(
                "instruction {unread} is neither a root nor read by an instruction"
            )));
        }
        let mut program = Program {
            instrs: fitted(&self.instrs)?,
            args: fitted(&self.args)?,
            imms: fitted(&self.imms)?,
            roots,
            pool,
            column_count: self.column_count,
            slots: self.slots,
            preparations: self.preparations,
            sites: AcVec::new_in(self.allocator.clone()),
            order: Order::new(self.allocator.clone()),
        };
        program.sites = keyed::sites(&program, &self.allocator)?;
        program.order = Order::of(&program, &self.allocator)?;
        for (site, &Site { instr, .. }) in program.sites.iter().enumerate() {
            program.instrs[instr as usize].site = Some(site as u16);
        }
        for at in 0..program.instrs.len() {
            let levels = program.levels(&program.instrs[at]);
            let instr = &mut program.instrs[at];
            instr.levels = levels;
            // the texts a kernel makes lie in an arena, which the next batch clears
            instr.is_lasting = instr.scope == Scope::Program
                && !instr.can_fail
                && (instr.is_leaf() || !instr.ty.is_variable());
        }
        Ok(program)
    }

    /// Resolves an instruction, inserts the conversions of its arguments its
    /// operation asks for, and appends it. Returns its final index.
    fn add(&mut self, raw: &RawInstr, pool: &[u8]) -> KernelResult<u16> {
        self.conversions.clear();
        let op = registry::resolve(
            raw,
            &Context { instrs: &self.instrs, pool },
            &mut self.conversions,
        )?;
        self.converted.clear();
        for (index, &arg) in raw.args.iter().enumerate() {
            let final_arg = match self.conversions.get(index).copied().flatten() {
                Some(conversion) => {
                    // a cast fails where the query has the cast, and any other
                    // conversion where it has the operand
                    let position = if raw.name == "CAST" {
                        raw.position
                    } else {
                        self.source(arg)?.position
                    };
                    self.convert(arg, conversion, position)?
                }
                None => arg,
            };
            self.converted.push(final_arg)?;
        }
        if matches!(op, Op::Forward) {
            return match self.converted.first() {
                Some(&arg)
                    if self
                        .instrs
                        .get(arg as usize)
                        .is_some_and(|a| a.ty == raw.ty) =>
                {
                    Ok(arg)
                }
                _ => Err(KernelError::invalid(format!(
                    "{} forwards no argument of its type {}",
                    raw.name, raw.ty
                ))),
            };
        }
        let args_start = self.args.len();
        self.args.extend_from_slice(&self.converted)?;
        let imms_start = self.imms.len();
        self.imms.extend_from_slice(raw.imms)?;
        match op {
            Op::Column { index } => self.column_count = self.column_count.max(index + 1),
            Op::Bind { slot } => self.declare(slot, SlotType { ty: raw.ty, is_list: false })?,
            Op::BindList { slot } => self.declare(slot, SlotType { ty: raw.ty, is_list: true })?,
            _ => {}
        }
        let mut can_fail = op.can_fail();
        let mut work = op.work(self.converted.len());
        let mut scope = match op {
            Op::Column { .. } | Op::Ordered(_) => Scope::Row,
            Op::Bind { .. } | Op::BindList { .. } => Scope::Execution,
            // the value holds in the LET that reads it, where no kernel prepares
            Op::Ref => Scope::Row,
            _ => volatility(raw.flags),
        };
        let mut setup_scope = Scope::Program;
        for (index, &arg) in self.converted.iter().enumerate() {
            let arg = self
                .instrs
                .get(arg as usize)
                .ok_or_else(|| KernelError::invalid(format!("no instruction {arg}")))?;
            scope = scope.max(arg.scope);
            if op.is_setup(index) {
                setup_scope = setup_scope.max(arg.scope);
            } else if !matches!(op, Op::Ref) {
                can_fail |= arg.can_fail;
                work = work.saturating_add(arg.work);
                if arg.op.is_list() {
                    return Err(KernelError::invalid(format!(
                        "{} reads a list of values as its argument {index}",
                        raw.name
                    )));
                }
            }
        }
        let instr = self.push(Instr {
            op,
            ty: raw.ty,
            flags: raw.flags,
            position: raw.position,
            args: args_start as u32..self.args.len() as u32,
            imms: imms_start as u32..self.imms.len() as u32,
            can_fail,
            work,
            scope,
            site: None,
            levels: 0,
            is_lasting: false,
        })?;
        self.prepare(op, instr, setup_scope)?;
        Ok(instr)
    }

    /// Records the kernel that instruction `instr` prepares, if it does, from
    /// values of `scope`.
    fn prepare(&mut self, op: Op, instr: u16, scope: Scope) -> KernelResult<()> {
        let Some(preparer) = op.preparer() else {
            return Ok(());
        };
        if scope == Scope::Row {
            return Err(KernelError::invalid(format!(
                "{} prepares from a value that changes from row to row",
                preparer.name
            )));
        }
        self.preparations
            .push(Preparation { instr, scope, kernel: None })?;
        Ok(())
    }

    /// Records what an instruction expects in `slot`.
    fn declare(&mut self, slot: u32, declared: SlotType) -> KernelResult<()> {
        let at = slot as usize;
        if self.slots.len() <= at {
            self.slots.resize_with(at + 1, || None)?;
        }
        match self.slots[at].replace(declared) {
            Some(other) if other != declared => Err(KernelError::invalid(format!(
                "slot {slot} holds both a {}{} and a {}{}",
                other.ty,
                if other.is_list { " list" } else { "" },
                declared.ty,
                if declared.is_list { " list" } else { "" },
            ))),
            _ => Ok(()),
        }
    }

    /// Appends the conversion of instruction `arg`, step by step, whose errors
    /// are at `position`, and returns the index of the last instruction.
    fn convert(&mut self, arg: u16, conversion: Conversion, position: i32) -> KernelResult<u16> {
        let source = self.source(arg)?.ty;
        let mut arg = arg;
        if conversion.target != SqlType::SYMBOL && ops::interns(&self.source(arg)?.op) {
            // the text of a computed symbol is the text it interns
            arg = self
                .args
                .get(self.source(arg)?.args.start as usize)
                .copied()
                .ok_or_else(|| KernelError::invalid("a symbol of no text"))?;
            if self.source(arg)?.ty == conversion.target {
                return Ok(arg);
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
        let from = self.source(arg)?;
        let can_fail = op.can_fail() || from.can_fail && !op.is_setup(0);
        let work = op.work(1).saturating_add(from.work);
        let flags = from.flags & (flags::CONSTANT | flags::RUNTIME_CONSTANT);
        let scope = from.scope;
        let args_start = self.args.len();
        self.args.push(arg)?;
        // a conversion reads the type it converts from and its mode
        let imms_start = self.imms.len();
        self.imms.push(source.code() as i64)?;
        self.imms.push(conversion.mode as i64)?;
        let instr = self.push(Instr {
            op,
            ty: conversion.target,
            flags,
            position,
            args: args_start as u32..self.args.len() as u32,
            imms: imms_start as u32..self.imms.len() as u32,
            can_fail,
            work,
            scope,
            site: None,
            levels: 0,
            is_lasting: false,
        })?;
        // a conversion prepares from its argument, or from its type and mode alone
        let setup_scope = if op.is_setup(0) {
            scope
        } else {
            Scope::Program
        };
        self.prepare(op, instr, setup_scope)?;
        Ok(instr)
    }

    fn push(&mut self, instr: Instr) -> KernelResult<u16> {
        let index = self.instrs.len();
        if index >= MAX_INSTRUCTIONS {
            return Err(KernelError::invalid(format!(
                "expression program exceeds {MAX_INSTRUCTIONS} instructions"
            )));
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
