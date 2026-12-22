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
//! CONSTANT and BIND. A call carries the types its overload declares for its
//! arguments as its first immediates; the operation reads each argument as
//! the getter of its declared type does, which [`crate::kernel::expr::registry`]
//! makes explicit with conversion instructions while it validates the
//! program.
//!
//! The instructions form one tree per root: an instruction reads only
//! earlier ones, and every instruction but a root has exactly one reader.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::registry::{self, Conversion, Op};
use crate::kernel::expr::types::SqlType;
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

/// A validated instruction.
pub struct Instr {
    pub op: Op,
    pub ty: SqlType,
    pub flags: u16,
    args: Range<u32>,
    imms: Range<u32>,
    /// Whether this instruction or any instruction of its subtree can fail
    /// on a row, so that evaluating it on a row no reader needs could raise
    /// an error the row should not raise. A column that holds errors makes
    /// its readers fail too, in the batches where it does: see
    /// `State::mark_fallible`.
    pub can_fail: bool,
}

/// A validated program: its instructions in evaluation order, each with its
/// operation resolved to a kernel, and its roots.
pub struct Program {
    instrs: AcVec<Instr>,
    args: AcVec<u16>,
    imms: AcVec<i64>,
    roots: AcVec<u16>,
    pool: AcVec<u8>,
    column_count: u32,
    bind_count: u32,
}

impl Program {
    /// Parses and validates the bytes Java wrote.
    pub fn parse(bytes: &[u8], allocator: QdbAllocator) -> KernelResult<Self> {
        Builder::new(allocator).parse(bytes)
    }

    pub fn instrs(&self) -> &[Instr] {
        &self.instrs
    }

    pub fn instr(&self, index: usize) -> KernelResult<&Instr> {
        self.instrs
            .get(index)
            .ok_or_else(|| KernelError::invalid(format!("no instruction {index}")))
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

    pub fn pool(&self) -> &[u8] {
        &self.pool
    }

    /// One more than the highest input column a COLUMN instruction reads.
    pub fn column_count(&self) -> u32 {
        self.column_count
    }

    /// One more than the highest bind slot a BIND instruction reads.
    pub fn bind_count(&self) -> u32 {
        self.bind_count
    }
}

/// An instruction as Java wrote it, before its operation resolves.
pub struct RawInstr<'a> {
    pub name: &'a str,
    pub flags: u16,
    pub ty: SqlType,
    /// The final indexes of the arguments, after the conversions the
    /// arguments' own resolutions inserted.
    pub args: &'a [u16],
    pub imms: &'a [i64],
}

/// What a resolution sees of the program built so far: the types and flags
/// of the arguments, and the constant pool.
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
    bind_count: u32,
}

impl Builder {
    fn new(allocator: QdbAllocator) -> Self {
        Self {
            conversions: AcVec::new_in(allocator.clone()),
            converted: AcVec::new_in(allocator.clone()),
            instrs: AcVec::new_in(allocator.clone()),
            args: AcVec::new_in(allocator.clone()),
            imms: AcVec::new_in(allocator.clone()),
            allocator,
            column_count: 0,
            bind_count: 0,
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
            reader.skip(8)?;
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
        let mut raw_args = AcVec::new_in(self.allocator.clone());
        let mut raw_imms = AcVec::new_in(self.allocator.clone());
        reader.at = instructions_at;
        for index in 0..instr_count {
            let name = reader.u16()? as usize;
            let flags = reader.u16()?;
            let ty = SqlType::of(reader.i32()?);
            let arg_count = reader.u16()? as usize;
            let imm_count = reader.u16()? as usize;
            raw_args.clear();
            for _ in 0..arg_count {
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
                *read = true;
                raw_args.push(final_index[arg])?;
            }
            raw_imms.clear();
            for _ in 0..imm_count {
                raw_imms.push(reader.i64()?)?;
            }
            let name = *names.get(name).ok_or_else(|| {
                KernelError::invalid(format!(
                    "instruction {index} names no operation [name={name}]"
                ))
            })?;
            let raw = RawInstr { name, flags, ty, args: &raw_args, imms: &raw_imms };
            let at = self.add(&raw, &pool)?;
            final_index.push(at)?;
            is_read.push(false)?;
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
            is_read[root] = true;
            roots.push(final_index[root])?;
        }
        if let Some(unread) = is_read.iter().position(|&read| !read) {
            return Err(KernelError::invalid(format!(
                "instruction {unread} is neither a root nor read by an instruction"
            )));
        }
        Ok(Program {
            instrs: self.instrs,
            args: self.args,
            imms: self.imms,
            roots,
            pool,
            column_count: self.column_count,
            bind_count: self.bind_count,
        })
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
                Some(conversion) => self.convert(arg, conversion)?,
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
            Op::Bind { slot } => self.bind_count = self.bind_count.max(slot + 1),
            _ => {}
        }
        let can_fail = op.can_fail()
            || self
                .converted
                .iter()
                .any(|&arg| self.instrs.get(arg as usize).is_some_and(|a| a.can_fail));
        self.push(Instr {
            op,
            ty: raw.ty,
            flags: raw.flags,
            args: args_start as u32..self.args.len() as u32,
            imms: imms_start as u32..self.imms.len() as u32,
            can_fail,
        })
    }

    /// Appends the conversion of instruction `arg` and returns its index.
    fn convert(&mut self, arg: u16, conversion: Conversion) -> KernelResult<u16> {
        let source = self
            .instrs
            .get(arg as usize)
            .ok_or_else(|| KernelError::invalid(format!("no instruction {arg}")))?;
        let op = registry::conversion(source.ty, conversion)?;
        let can_fail = op.can_fail() || source.can_fail;
        let flags = source.flags & (flags::CONSTANT | flags::RUNTIME_CONSTANT);
        let source_type = source.ty;
        let args_start = self.args.len();
        self.args.push(arg)?;
        // a conversion reads the type it converts from and its mode
        let imms_start = self.imms.len();
        self.imms.push(source_type.code() as i64)?;
        self.imms.push(conversion.mode as i64)?;
        self.push(Instr {
            op,
            ty: conversion.target,
            flags,
            args: args_start as u32..self.args.len() as u32,
            imms: imms_start as u32..self.imms.len() as u32,
            can_fail,
        })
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
