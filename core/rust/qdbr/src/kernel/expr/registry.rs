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
//! each argument, the [`Conversion`] the operation reads it through, as the
//! Java kernel of the operation reads the argument through the getter of a
//! type. The program inserts each conversion as an instruction of its own.
//!
//! The structural operations are:
//! - `COLUMN`: the input column of immediate 0, in the instruction's type;
//! - `CONSTANT`: the value at pool offset immediate 0, immediate 1 bytes long;
//! - `BIND`: the value of bind slot immediate 0, which the state receives
//!   when the execution opens.
//!
//! Every other name is an operation of Java's `ScalarLowering.Operation`, and
//! its call carries the types its overload declares for its arguments as its
//! first immediates, one per argument.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::Failures;
use crate::kernel::expr::ops;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{Sel, Vector};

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
}

/// The argument vectors of an instruction, in operation order.
pub struct Args<'a> {
    pub(crate) vectors: &'a [Vector],
    pub(crate) indexes: &'a [u16],
}

impl<'a> Args<'a> {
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
}

/// Which rows of its selection an operation evaluates its second operand
/// on, given the values of its first.
pub type GuardFn = fn(
    tier: crate::kernel::simd::Tier,
    first: &Vector,
    sel: Sel<'_>,
    rows: &mut AcVec<u32>,
) -> KernelResult<()>;

/// What evaluates an instruction.
#[derive(Copy, Clone)]
pub enum Op {
    /// An input column of the batch.
    Column { index: u32 },
    /// A constant of the program's pool.
    Constant { offset: u32 },
    /// A bind variable, which the execution sets when it opens.
    Bind { slot: u32 },
    /// A kernel over operands that every selected row reads, in order.
    Kernel(Kernel),
    /// A kernel over two operands that reads the `first` one on every
    /// selected row and the other only on the rows `guard` keeps, as Java's
    /// kernel of the operation reads them; the kernel computes the result of
    /// a row the guard drops from the first operand alone.
    Guarded {
        kernel: Kernel,
        first: u8,
        guard: GuardFn,
    },
    /// BOOLEAN AND: the right operand evaluates on the rows the left keeps.
    And,
    /// BOOLEAN OR: the right operand evaluates on the rows the left drops.
    Or,
    /// CASE WHEN c THEN v ... ELSE e END over fixed-width values: each
    /// condition evaluates on the rows no earlier condition kept, each value
    /// on the rows its condition kept, and the else value, or NULL, on the
    /// rest.
    Case { has_else: bool, null: [u8; 32] },
    /// The instruction is its first argument after the argument's
    /// conversion: a CAST, or a COALESCE whose Java kernel reads only its
    /// first value. The builder appends no instruction for it.
    Forward,
    /// The first value present at a row, see [`crate::kernel::expr::eval`].
    Coalesce { null: [u8; 32] },
    /// A kernel whose operands evaluate last to first, as Java's kernel of
    /// the operation reads them; the kernel receives them in order.
    Reversed(Kernel),
    /// A value of the instruction's type that reads no operand: Java's
    /// kernel of the operation evaluates none of its arguments.
    Fixed { value: [u8; 32] },
}

impl Op {
    /// Whether evaluating the instruction itself can fail on a row.
    pub fn can_fail(&self) -> bool {
        match self {
            Op::Kernel(kernel) | Op::Reversed(kernel) | Op::Guarded { kernel, .. } => {
                kernel.can_fail
            }
            Op::Column { .. } | Op::Constant { .. } | Op::Bind { .. } => false,
            Op::And
            | Op::Or
            | Op::Case { .. }
            | Op::Coalesce { .. }
            | Op::Forward
            | Op::Fixed { .. } => false,
        }
    }
}

/// How an operation reads an argument of another type, as Java's
/// `BatchConversions.Mode` names the ways. A conversion instruction carries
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
}

impl Mode {
    pub fn of(code: i64) -> Option<Self> {
        match code {
            0 => Some(Mode::Implicit),
            1 => Some(Mode::Cast),
            2 => Some(Mode::Compare),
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
            let index = imm_u32(raw, 0, "column index")?;
            fixed_width(raw)?;
            Ok(Op::Column { index })
        }
        "CONSTANT" => {
            no_args(raw)?;
            let offset = imm_u32(raw, 0, "constant offset")?;
            let length = imm_u32(raw, 1, "constant length")? as usize;
            let width = fixed_width(raw)?;
            if length != width {
                return Err(KernelError::invalid(format!(
                    "a constant of {} is {width} bytes long, not {length}",
                    raw.ty
                )));
            }
            let end = (offset as usize)
                .checked_add(length)
                .filter(|&end| end <= cx.pool().len());
            if end.is_none() {
                return Err(KernelError::invalid(format!(
                    "constant out of the pool [offset={offset}, length={length}, pool={}]",
                    cx.pool().len()
                )));
            }
            Ok(Op::Constant { offset })
        }
        "BIND" => {
            no_args(raw)?;
            let slot = imm_u32(raw, 0, "bind slot")?;
            fixed_width(raw)?;
            Ok(Op::Bind { slot })
        }
        name => match ops::resolve(raw, cx, conversions)? {
            Some(op) => Ok(op),
            None => Err(unsupported(raw, cx, name)),
        },
    }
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

fn fixed_width(raw: &RawInstr) -> KernelResult<usize> {
    raw.ty.fixed_width().ok_or_else(|| {
        KernelError::invalid(format!(
            "{} of {} is not a fixed-width value",
            raw.name, raw.ty
        ))
    })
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
