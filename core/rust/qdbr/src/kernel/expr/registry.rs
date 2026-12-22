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

//! The operations a program names, resolved to what evaluates them.
//!
//! [`resolve`] reads an instruction as Java wrote it: the operation's name,
//! the types of its arguments, the types its overload declares for them, and
//! its flags. It returns the [`Op`] that evaluates the instruction and, for
//! each argument, the [`Conversion`] the operation reads it through, as
//! Java's function reads the argument through the getter of a type. The program inserts each conversion as an instruction of its own.
//!
//! The structural operations are:
//! - `COLUMN`: the input column of immediate 0, in the instruction's type;
//! - `CONSTANT`: the value at pool offset immediate 0, immediate 1 bytes
//!   long; a length of -1 is the NULL of a type whose values vary in size;
//! - `BIND`: the value of slot immediate 0, which the state receives when the
//!   execution opens, see [`crate::kernel::expr::slots`];
//! - `BIND_LIST`: the values of slot immediate 0, in the instruction's type,
//!   which only the setup of a prepared kernel reads, see
//!   [`crate::kernel::expr::prepared`];
//! - `CONSTANT_LIST`: immediate 2 constants, one after another, at pool offset
//!   immediate 0, together immediate 1 bytes long, which only a setup reads
//!   too: values of the type's width, or texts, each its length, an int, -1
//!   for NULL, and its units.
//!
//! - `LET`: the value of its second argument, the body, in which every `REF`
//!   to the first reads the value of the first, evaluated once;
//! - `REF`: the value of an earlier instruction, which the `LET` around it
//!   evaluated. The instruction it names keeps the `LET` as its one reader;
//! - `CHOOSE`: the value of the argument that follows the first, the INT index
//!   of an arm, by that index, or of the last argument when immediate 0 is 1
//!   and the index names no arm, else NULL. Only the chosen argument of a row
//!   evaluates on it.
//!
//! Every other name is an operation of Java's `ScalarLowering.Operation`, and
//! its call carries the types its overload declares for its arguments as its
//! first immediates, one per argument. An operation whose errors name the
//! position of an argument has those positions after them, see
//! [`argument_position`].

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::Failures;
use crate::kernel::expr::host::Services;
use crate::kernel::expr::ops;
use crate::kernel::expr::prepared::Preparer;
use crate::kernel::expr::program::{Context, Instr, Program, RawInstr, HEAVY};
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{Sel, Vector, MAX_WIDTH};
use crate::kernel::expr::view::View;
use crate::kernel::simd::Tier;
use std::ops::Range;

/// The most slots a program reads: as many as it holds instructions, so that
/// a slot number sizes no table a program could not fill.
pub const MAX_SLOTS: usize = u16::MAX as usize;

/// What a kernel evaluates against: the rows of the batch, the rows its
/// readers need, the failures of the current root, and its instruction's
/// result type and immediates.
pub struct Cx<'a> {
    /// The instruction set the kernel computes with.
    pub tier: crate::kernel::simd::Tier,
    /// The rows of the batch.
    pub rows: usize,
    /// The rows whose values a reader needs. A kernel that cannot fail
    /// computes all `rows`; one that can fail computes only these, and skips
    /// those that already failed.
    pub sel: Sel<'a>,
    pub failures: &'a mut Failures,
    pub ty: SqlType,
    pub imms: &'a [i64],
    pub services: Services<'a>,
}

impl Cx<'_> {
    /// The type of the value a conversion converts, which it names in its
    /// errors: SYMBOL for the text of a symbol.
    pub fn source_type(&self) -> KernelResult<SqlType> {
        source_type(self.imms)
    }
}

/// The type a conversion with the immediates `imms` converts from, see
/// [`Mode`].
pub fn source_type(imms: &[i64]) -> KernelResult<SqlType> {
    imms.first()
        .map(|&code| SqlType::of(code as i32))
        .ok_or_else(|| KernelError::invalid("a conversion without its source type"))
}

/// The argument vectors of an instruction, in operation order.
pub struct Args<'a> {
    vectors: &'a [Vector],
    instrs: &'a [Instr],
    indexes: &'a [u16],
}

impl<'a> Args<'a> {
    /// The arguments of `instr`, an instruction of `program`, among the
    /// `vectors` of the instructions before it.
    pub fn of(program: &'a Program, instr: &Instr, vectors: &'a [Vector]) -> Self {
        Self {
            vectors,
            instrs: program.instrs(),
            indexes: program.args(instr),
        }
    }

    pub fn len(&self) -> usize {
        self.indexes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.indexes.is_empty()
    }

    pub fn get(&self, index: usize) -> KernelResult<&'a Vector> {
        let vector = self
            .indexes
            .get(index)
            .and_then(|&at| self.vectors.get(at as usize));
        vector.ok_or_else(|| KernelError::invalid(format!("no argument {index}")))
    }

    /// The type of the values of argument `index`, after its conversion.
    pub fn ty(&self, index: usize) -> KernelResult<SqlType> {
        self.indexes
            .get(index)
            .and_then(|&at| self.instrs.get(at as usize))
            .map(|instr| instr.ty)
            .ok_or_else(|| KernelError::invalid(format!("no argument {index}")))
    }
}

/// The position in the query of argument `index` of a call of `count`
/// arguments. The immediates `imms` of an operation whose errors point at an
/// argument hold them after the declared types, one per argument.
pub fn argument_position(imms: &[i64], count: usize, index: usize) -> i64 {
    imms.get(count + index).copied().unwrap_or_default()
}

pub type KernelFn = fn(&mut Cx<'_>, &Args<'_>, &mut Vector) -> KernelResult<()>;

/// A kernel: computes an instruction's vector from its arguments' vectors.
#[derive(Copy, Clone)]
pub struct Kernel {
    pub name: &'static str,
    pub run: KernelFn,
    /// Whether a row can fail, so that the kernel must compute only the
    /// rows of its selection.
    pub can_fail: bool,
    /// Whether a value takes a few vector instructions, less than choosing
    /// the rows to compute, see [`Instr::work`](super::program::Instr::work).
    pub is_light: bool,
}

impl Kernel {
    pub const fn new(name: &'static str, run: KernelFn, can_fail: bool) -> Self {
        Self { name, run, can_fail, is_light: false }
    }

    /// The kernel, whose values take a few vector instructions each.
    pub const fn light(self) -> Self {
        Self { is_light: true, ..self }
    }
}

/// Which rows of its selection an operation evaluates its other operands
/// on, given the values of its first.
pub type GuardFn = fn(
    tier: crate::kernel::simd::Tier,
    first: &Vector,
    sel: Sel<'_>,
    rows: &mut AcVec<u32>,
) -> KernelResult<()>;

/// The stages an operation evaluates its operands in, for a kernel of Java
/// that reads them in an order of its own, or some of them only for the rows
/// that others leave open. The kernel computes the result of a row a stage
/// drops from the operands of the stages before.
#[derive(Copy, Clone)]
pub struct Staging {
    /// The argument that a stage evaluates in place `at`, or `None` past its
    /// last one. The stages end with the first that has no argument of the
    /// call.
    pub operand: fn(stage: usize, at: usize) -> Option<usize>,
    pub keep: KeepFn,
}

/// The stages of an operation that reads its operands in order, each on the
/// rows the ones before leave open.
pub fn one_by_one(stage: usize, at: usize) -> Option<usize> {
    (at == 0).then_some(stage)
}

/// The rows of a selection that none of `stages` drops, given the values of
/// their operands and of those of the stages before, in a batch of `rows` rows.
/// The stages before dropped their rows from the selection.
pub type KeepFn = fn(
    tier: Tier,
    args: &Args<'_>,
    stages: Range<usize>,
    rows: usize,
    sel: Sel<'_>,
    kept: &mut AcVec<u32>,
) -> KernelResult<()>;

/// What evaluates an instruction.
#[derive(Copy, Clone)]
pub enum Op {
    /// An input column of the batch.
    Column { index: u32 },
    /// A fixed-width constant of the program's pool. A constant whose size
    /// varies is [`Op::Fixed`], a view into the pool.
    Constant { offset: u32 },
    /// Many constants of the program's pool, one after another, which only the
    /// setup of a prepared kernel reads.
    ConstantList {
        offset: u32,
        length: u32,
        count: u32,
    },
    /// A value the execution sets when it opens.
    Bind { slot: u32 },
    /// The values of a list the execution sets when it opens, which only the
    /// setup of a prepared kernel reads.
    BindList { slot: u32 },
    /// A kernel over operands that every selected row reads, in order.
    Kernel(Kernel),
    /// A kernel with compiled state, over the operands its setup does not
    /// read, which every selected row reads, in order.
    Prepared(Preparer),
    /// A prepared kernel whose rows act on something other calls act on too: it
    /// draws from the random sequence of the execution, or calls the host. It
    /// computes the rows of its selection, in order, and no other, and the
    /// engine keeps the order among such calls, see
    /// [`crate::kernel::expr::order`].
    Ordered(Preparer),
    /// A kernel that reads its `first` operand on every selected row and the
    /// others, in order, only on the rows `guard` keeps, as Java's
    /// function reads them; the kernel computes the result of a row the
    /// guard drops from the first operand alone.
    Guarded {
        kernel: Kernel,
        first: u8,
        guard: GuardFn,
    },
    /// BOOLEAN AND: the right operand evaluates on the rows the left keeps.
    And,
    /// BOOLEAN OR: the right operand evaluates on the rows the left drops.
    Or,
    /// CASE WHEN c THEN v ... ELSE e END: each condition evaluates on the
    /// rows no earlier condition kept, each value on the rows its condition
    /// kept, and the else value, or NULL, on the rest.
    Case {
        has_else: bool,
        null: [u8; MAX_WIDTH],
    },
    /// The value of the argument the first one, an INT, names, see `CHOOSE`.
    Choose {
        has_else: bool,
        null: [u8; MAX_WIDTH],
    },
    /// The value of the second argument, once the first has one, see `LET`.
    Let,
    /// The value of its argument, which the [`Op::Let`] around it evaluated.
    Ref,
    /// The instruction is its first argument after the argument's
    /// conversion: a CAST, or a COALESCE that reads only its first
    /// value in Java. The builder appends no instruction for it.
    Forward,
    /// A conversion of two steps: the value converts as the inner conversion
    /// says first, and what results as the outer one asks. The builder appends
    /// both.
    Through(Conversion),
    /// The first value present at a row, see [`crate::kernel::expr::eval`].
    Coalesce { null: [u8; MAX_WIDTH] },
    /// A kernel whose operands evaluate last to first, as Java's
    /// function reads them; the kernel receives them in order.
    Reversed(Kernel),
    /// A kernel whose operands evaluate in stages, each on the rows the
    /// stages before leave open.
    Staged { kernel: Kernel, staging: Staging },
    /// A value of the instruction's type that reads no operand: a constant
    /// whose size varies, or an operation that evaluates none of its
    /// arguments in Java.
    Fixed { value: [u8; MAX_WIDTH] },
}

impl Op {
    /// Whether evaluating the instruction itself can fail on a row.
    pub fn can_fail(&self) -> bool {
        match self {
            Op::Kernel(kernel)
            | Op::Reversed(kernel)
            | Op::Guarded { kernel, .. }
            | Op::Staged { kernel, .. } => kernel.can_fail,
            Op::Prepared(preparer) => preparer.can_fail,
            // what it does to a row no reader needs shows
            Op::Ordered(_) => true,
            Op::Column { .. }
            | Op::Constant { .. }
            | Op::ConstantList { .. }
            | Op::Bind { .. }
            | Op::BindList { .. }
            | Op::And
            | Op::Or
            | Op::Case { .. }
            | Op::Coalesce { .. }
            | Op::Choose { .. }
            | Op::Let
            | Op::Ref
            | Op::Forward
            | Op::Through(_)
            | Op::Fixed { .. } => false,
        }
    }

    /// The work of the instruction over `count` operands, besides that of the
    /// operands, see [`Instr::work`](super::program::Instr::work).
    pub fn work(&self, count: usize) -> u16 {
        match self {
            Op::Column { .. } | Op::Constant { .. } | Op::Bind { .. } | Op::Fixed { .. } => 0,
            Op::Kernel(kernel) if kernel.is_light => 1,
            Op::And | Op::Or => 1,
            Op::Case { .. } | Op::Coalesce { .. } => count as u16,
            _ => HEAVY,
        }
    }

    /// Whether the instruction is a list of values, not one for each row.
    pub fn is_list(&self) -> bool {
        matches!(self, Op::BindList { .. } | Op::ConstantList { .. })
    }

    /// How to prepare the kernel, for an operation with one.
    pub fn preparer(&self) -> Option<&Preparer> {
        match self {
            Op::Prepared(preparer) | Op::Ordered(preparer) => Some(preparer),
            _ => None,
        }
    }

    /// Whether only the preparation of the kernel reads argument `index`, so
    /// that no batch evaluates it.
    pub fn is_setup(&self, index: usize) -> bool {
        self.preparer()
            .is_some_and(|preparer| preparer.setup.contains(index))
    }
}

/// How long the value of an instruction holds.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Scope {
    /// For every execution of the program: the value depends on constants.
    Program,
    /// For one execution, or until the state receives another value for a
    /// slot: it depends on bind variables too.
    Execution,
    /// For one row.
    Row,
}

/// How an operation reads an argument of another type. A conversion instruction carries
/// the type it converts from and its mode as its immediates.
#[repr(i64)]
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum Mode {
    /// The getter of the overload's declared type reads the argument.
    Implicit,
    /// An explicit cast.
    Cast,
    /// An operand an operation reads in the type it shares with its other
    /// operands, such as a comparison's.
    Compare,
    /// A decimal argument of GREATEST or LEAST, which casts as an explicit
    /// cast does, but whose failure shows the value without its sign, for Java
    /// rescales the magnitude in place, and an instant by its own type.
    Candidate,
    /// A side of an equality of instants that no row changes. It converts as a
    /// comparison's operand does, but once, as the expression opens, so that a
    /// value the other precision cannot hold fails the query.
    CompareOnce,
}

impl Mode {
    pub fn of(code: i64) -> Option<Self> {
        match code {
            0 => Some(Mode::Implicit),
            1 => Some(Mode::Cast),
            2 => Some(Mode::Compare),
            3 => Some(Mode::Candidate),
            4 => Some(Mode::CompareOnce),
            _ => None,
        }
    }
}

/// The conversion of an argument to the type an operation reads it in.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub struct Conversion {
    pub target: SqlType,
    pub mode: Mode,
}

/// Resolves the operation of an instruction and the conversions of its
/// arguments, which it appends to `conversions`, one per argument.
pub fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Op> {
    match raw.name {
        "COLUMN" => {
            no_args(raw)?;
            vector_width(raw)?;
            Ok(Op::Column { index: imm_u32(raw, 0, "column index")? })
        }
        "CONSTANT" => constant(raw, cx),
        "CONSTANT_LIST" => constant_list(raw, cx),
        "BIND" => {
            no_args(raw)?;
            vector_width(raw)?;
            Ok(Op::Bind { slot: slot(raw)? })
        }
        "BIND_LIST" => {
            no_args(raw)?;
            vector_width(raw)?;
            Ok(Op::BindList { slot: slot(raw)? })
        }
        "LET" => match raw.args.len() {
            2 if cx.arg_type(raw, 1)? == raw.ty => Ok(Op::Let),
            _ => Err(KernelError::invalid("LET takes a value and its result")),
        },
        "REF" => match raw.args.len() {
            1 if cx.arg_type(raw, 0)? == raw.ty => Ok(Op::Ref),
            _ => Err(KernelError::invalid("REF names one value of its type")),
        },
        name => match ops::resolve(raw, cx, conversions)? {
            Some(op) => Ok(op),
            None => Err(unsupported(raw, cx, name)),
        },
    }
}

fn constant(raw: &RawInstr, cx: &Context) -> KernelResult<Op> {
    no_args(raw)?;
    let is_variable = raw.ty.is_variable();
    if is_variable && raw.imms.get(1) == Some(&-1) {
        return Ok(Op::Fixed { value: View::NULL.to_value_bytes() });
    }
    let offset = imm_u32(raw, 0, "constant offset")?;
    let length = imm_u32(raw, 1, "constant length")? as usize;
    let width = vector_width(raw)?;
    if !is_variable && length != width {
        return Err(KernelError::invalid(format!(
            "a constant of {} is {width} bytes long, not {length}",
            raw.ty
        )));
    }
    let value = (offset as usize)
        .checked_add(length)
        .and_then(|end| cx.pool().get(offset as usize..end))
        .ok_or_else(|| {
            KernelError::invalid(format!(
                "constant out of the pool [offset={offset}, length={length}, pool={}]",
                cx.pool().len()
            ))
        })?;
    Ok(if is_variable {
        // the pool lives as long as the program, which never moves it
        Op::Fixed {
            value: View::of_bytes(raw.ty, value)?.to_value_bytes(),
        }
    } else {
        Op::Constant { offset }
    })
}

fn constant_list(raw: &RawInstr, cx: &Context) -> KernelResult<Op> {
    no_args(raw)?;
    vector_width(raw)?;
    let offset = imm_u32(raw, 0, "list offset")?;
    let length = imm_u32(raw, 1, "list length")?;
    let count = imm_u32(raw, 2, "list count")?;
    let end = offset as usize + length as usize;
    if end > cx.pool().len() {
        return Err(KernelError::invalid(format!(
            "constants out of the pool [offset={offset}, length={length}, pool={}]",
            cx.pool().len()
        )));
    }
    Ok(Op::ConstantList { offset, length, count })
}

/// The slot a `BIND` or a `BIND_LIST` reads.
fn slot(raw: &RawInstr) -> KernelResult<u32> {
    let slot = imm_u32(raw, 0, "slot")?;
    if slot as usize >= MAX_SLOTS {
        return Err(KernelError::invalid(format!(
            "slot {slot} exceeds the {MAX_SLOTS} slots of a program"
        )));
    }
    Ok(slot)
}

/// The instruction that converts a value of `source` as `conversion` asks.
pub fn conversion(source: SqlType, conversion: Conversion) -> KernelResult<Op> {
    ops::conversion(source, conversion).ok_or_else(|| {
        KernelError::invalid(format!(
            "unsupported conversion [from={source}, to={}, mode={:?}]",
            conversion.target, conversion.mode
        ))
    })
}

/// The type the overload of a call declares for its argument `index`.
pub fn declared_type(raw: &RawInstr, index: usize) -> KernelResult<SqlType> {
    raw.imms
        .get(index)
        .map(|&code| SqlType::of(code as i32))
        .ok_or_else(|| {
            KernelError::invalid(format!(
                "{} declares no type for argument {index}",
                raw.name
            ))
        })
}

fn unsupported(raw: &RawInstr, cx: &Context, name: &str) -> KernelError {
    let mut message = format!("unsupported operation [name={name}, type={}, args=", raw.ty);
    for index in 0..raw.args.len() {
        if index > 0 {
            message.push(',');
        }
        match cx.arg_type(raw, index) {
            Ok(ty) => message.push_str(&ty.to_string()),
            Err(_) => message.push('?'),
        }
    }
    message.push(']');
    KernelError::invalid(message)
}

fn no_args(raw: &RawInstr) -> KernelResult<()> {
    if raw.args.is_empty() {
        Ok(())
    } else {
        Err(KernelError::invalid(format!(
            "{} takes no arguments",
            raw.name
        )))
    }
}

fn vector_width(raw: &RawInstr) -> KernelResult<usize> {
    raw.ty
        .vector_width()
        .ok_or_else(|| KernelError::invalid(format!("{} of {} has no values", raw.name, raw.ty)))
}

fn imm_u32(raw: &RawInstr, index: usize, what: &str) -> KernelResult<u32> {
    let value = raw
        .imms
        .get(index)
        .copied()
        .ok_or_else(|| KernelError::invalid(format!("{} has no {what}", raw.name)))?;
    u32::try_from(value).map_err(|_| {
        KernelError::invalid(format!(
            "{} has an invalid {what} [value={value}]",
            raw.name
        ))
    })
}
