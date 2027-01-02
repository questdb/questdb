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

//! Where the instructions of a program write their values.
//!
//! The values of a batch between its columns and its outputs go to registers, which one
//! block of memory holds. A register is free again once the only reader of its values
//! computed its own, and the next instruction takes it: a long expression computes in a
//! few registers that stay in the first caches, whatever the number of its instructions.
//! The program assigns them once, in the order in which a batch evaluates, see
//! [`Op::operands`]. A state allocates the block when the first batch comes, for the rows
//! of that batch, and another only for a batch of more rows.
//!
//! Other values are not in registers:
//!
//! - most columns lend their values, so the registers of those that cannot are a
//!   [block](Registers::open_columns) of their own, which few states ever allocate;
//! - a root of a fixed width writes the memory of its output, see
//!   [`crate::kernel::expr::output`];
//! - a constant stays in the program, and what holds for an execution, such as a bind
//!   variable or what depends on it alone, is computed once for each and has a place that
//!   no batch writes;
//! - what a kernel is prepared from is computed as the state opens, in a
//!   [block](Registers::begin_ahead) that only such programs allocate.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::output::Root;
use crate::kernel::expr::program::{args_of, Constant, Instr, Program};
use crate::kernel::expr::registry::{Op, Operands, Scope};
use crate::kernel::expr::vector::{Vector, POISON};
use crate::kernel::lists::Excess;
use alloc_checked::claim::Claim;

/// Where an instruction writes its values, if it writes any, see [`Layout`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Default)]
pub enum Room {
    /// Nowhere: its value is that of another instruction, a constant or an output.
    #[default]
    None,
    /// To the register that starts with this byte of each row.
    Register(u32),
    /// Likewise, among the registers of the columns.
    Column(u32),
    /// Likewise, among those that no batch writes.
    Ahead(u32),
    /// To this place among the values that hold for an execution.
    Held(u32),
}

impl Claim for Room {}

/// The rooms of the instructions of a program.
pub struct Layout {
    /// The bytes a row takes in the registers.
    pub row_bytes: usize,
    /// The bytes a row takes in the registers of the columns.
    column_bytes: usize,
    /// The bytes of the registers that a state needs as it opens.
    ahead_bytes: usize,
    /// The instructions with a [`Room::Held`], by its place.
    held: AcVec<u16>,
    /// The two registers a filter merges the results of its conjuncts in.
    merged: Option<u32>,
}

impl Layout {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            row_bytes: 0,
            column_bytes: 0,
            ahead_bytes: 0,
            held: AcVec::new_in(allocator),
            merged: None,
        }
    }

    /// The instructions whose values hold for an execution, but for constants.
    pub fn held(&self) -> &[u16] {
        &self.held
    }
}

/// Marks the instructions whose values an execution computes once: constants,
/// bind variables, and what depends on them alone, cannot fail, and has a reader that a
/// batch evaluates. A root of such a value evaluates once anyway. The value of a LET is
/// that of its body, which holds with its bound value.
pub fn mark_held(instrs: &mut [Instr], args: &[u16], allocator: &QdbAllocator) -> KernelResult<()> {
    let mut work = AcVec::new_in(allocator.clone());
    for at in 0..instrs.len() {
        let instr = &mut instrs[at];
        if matches!(instr.op, Op::Constant { .. } | Op::Bind { .. }) {
            instr.is_held = true;
        }
        if instr.scope != Scope::Row {
            continue;
        }
        let (op, operands) = (instr.op, args_of(args, instr));
        for index in op.operands(operands.len()) {
            let Some(&operand) = operands.get(index) else {
                continue;
            };
            let Some(op_instr) = instrs.get_mut(operand as usize) else {
                continue;
            };
            if op_instr.is_held || op_instr.scope >= Scope::Row || op_instr.can_fail {
                continue;
            }
            op_instr.is_held = true;
            if matches!(op_instr.op, Op::Let) {
                let let_args = args_of(args, op_instr);
                if let Some(&value) = let_args.first() {
                    work.push(value)?;
                }
                if let Some(&body) = let_args.get(1) {
                    work.push(body)?;
                }
            }
        }
        while let Some(&at) = work.as_slice().last() {
            work.truncate(work.len() - 1);
            let Some(instr) = instrs.get_mut(at as usize) else {
                continue;
            };
            if instr.is_held {
                continue;
            }
            instr.is_held = true;
            if matches!(instr.op, Op::Let) {
                let let_args = args_of(args, instr);
                if let Some(&value) = let_args.first() {
                    work.push(value)?;
                }
                if let Some(&body) = let_args.get(1) {
                    work.push(body)?;
                }
            }
        }
    }
    Ok(())
}

/// Assigns the rooms of `program`, whose instructions know whether their values are
/// [held](Instr::is_held).
pub fn assign(program: &Program, allocator: &QdbAllocator) -> KernelResult<(Layout, AcVec<Room>)> {
    let mut planner = Planner::new(program, allocator)?;
    planner.hold()?;
    planner.plan_ahead()?;
    planner.plan_batch()?;
    let Planner { rooms, layout, .. } = planner;
    Ok((layout, rooms))
}

struct Planner<'a> {
    program: &'a Program,
    layout: Layout,
    rooms: AcVec<Room>,
    /// The instructions whose register no other shares, as they do not evaluate in the
    /// order of the tree. Empty while there is none.
    is_pinned: AcVec<bool>,
    /// Remaining live CSE consumers for each non-cross-conjunct CSE producer instruction.
    /// Empty when the program has no such CSE slots.
    cse_refs: AcVec<u16>,
    /// Whether a CSE producer's own tree reader already released it while consumers remained.
    cse_deferred: AcVec<bool>,
    /// True while planning batch registers (`plan_batch`), false during `plan_ahead`.
    is_batch: bool,
    registers: Bytes,
    columns: Bytes,
    /// Makes the room of an instruction from its bytes in `registers`.
    room: fn(u32) -> Room,
    /// The instructions that evaluate, each with its operands still to come.
    open: AcVec<(u16, Operands)>,
}

impl Claim for Operands {}

impl<'a> Planner<'a> {
    fn new(program: &'a Program, allocator: &QdbAllocator) -> KernelResult<Self> {
        let count = program.instrs().len();
        let mut rooms = AcVec::with_capacity_in(count, allocator.clone())?;
        rooms.resize(count, Room::None)?;
        Ok(Self {
            program,
            layout: Layout::new(allocator.clone()),
            rooms,
            is_pinned: AcVec::new_in(allocator.clone()),
            cse_refs: AcVec::new_in(allocator.clone()),
            cse_deferred: AcVec::new_in(allocator.clone()),
            is_batch: false,
            registers: Bytes::new(allocator),
            columns: Bytes::new(allocator),
            room: Room::Register,
            open: AcVec::new_in(allocator.clone()),
        })
    }

    /// Gives each value that holds for an execution its place.
    fn hold(&mut self) -> KernelResult<()> {
        for (at, instr) in (0..).zip(self.program.instrs()) {
            if instr.is_held && !matches!(instr.op, Op::Constant { .. }) {
                self.rooms[at as usize] = Room::Held(self.layout.held.len() as u32);
                self.layout.held.push(at)?;
            }
        }
        Ok(())
    }

    /// Assigns the registers of what evaluates before any batch: the values that hold
    /// for an execution, and those that kernels are prepared from.
    fn plan_ahead(&mut self) -> KernelResult<()> {
        self.room = Room::Ahead;
        for (at, instr) in (0..).zip(self.program.instrs()) {
            self.registers.clear();
            if instr.is_held {
                self.plan_operands(at)?;
            }
            for (index, &arg) in self.program.args(instr).iter().enumerate() {
                if instr.op.is_setup(index) {
                    self.plan(arg)?;
                }
            }
            self.layout.ahead_bytes = self.layout.ahead_bytes.max(self.registers.end as usize);
        }
        self.room = Room::Register;
        self.registers.clear();
        Ok(())
    }

    /// Assigns the registers of the batches.
    fn plan_batch(&mut self) -> KernelResult<()> {
        let program = self.program;
        for conjunct in program.conjuncts() {
            self.pin(conjunct.instr)?;
        }
        if !program.conjuncts().is_empty() {
            self.layout.merged = Some(self.registers.take(2)?);
        }
        if program.order().runs_ahead() {
            for call in program.order().calls() {
                self.pin(call.instr)?;
            }
        }
        let cse = program.cse();
        if !cse.is_empty() {
            for at in 0..program.instrs().len() as u16 {
                let Some(slot) = cse.slot_of(at) else {
                    continue;
                };
                if cse.is_cross_conjunct(slot) {
                    // Cross-conjunct filter slots may populate/read in any adaptive order.
                    self.pin(at)?;
                } else {
                    let producer = cse.producer(slot);
                    if at != producer {
                        if self.cse_refs.is_empty() {
                            self.cse_refs.resize(self.rooms.len(), 0)?;
                            self.cse_deferred.resize(self.rooms.len(), false)?;
                        }
                        self.cse_refs[producer as usize] += 1;
                    }
                }
            }
        }
        self.is_batch = true;
        for &root in program.roots() {
            self.plan(root)?;
            let instr = program.instr(root as usize)?;
            if matches!(instr.op, Op::Let)
                && instr.ty.is_variable()
                && matches!(self.rooms[root as usize], Room::None)
            {
                // the output of the root reads the NULLs of failed rows there
                let width = instr.ty.vector_width().unwrap_or_default();
                self.rooms[root as usize] = Room::Register(self.registers.take(width as u32)?);
            }
            self.release(root)?;
        }
        self.is_batch = false;
        self.layout.row_bytes = self.registers.end as usize;
        self.layout.column_bytes = self.columns.end as usize;
        Ok(())
    }

    fn is_pinned(&self, at: u16) -> bool {
        self.is_pinned.get(at as usize) == Some(&true)
    }

    /// Gives the values of `at` a register that no other instruction shares.
    fn pin(&mut self, at: u16) -> KernelResult<()> {
        for at in [Some(at), self.owner(at)?].into_iter().flatten() {
            if !self.is_pinned(at) {
                self.is_pinned.resize(self.rooms.len(), false)?;
                self.is_pinned[at as usize] = true;
                self.take(at)?;
            }
        }
        Ok(())
    }

    /// Assigns the registers of the tree of `root`, whose own stays taken.
    fn plan(&mut self, root: u16) -> KernelResult<()> {
        self.open(root)?;
        while let Some((at, operands)) = self.open.last_mut() {
            let at = *at;
            if let Some(index) = operands.next() {
                let instr = self.program.instr(at as usize)?;
                self.open(arg_at(self.program, instr, index)?)?;
            } else {
                self.open.truncate(self.open.len() - 1);
                self.finish(at)?;
            }
        }
        Ok(())
    }

    /// Assigns the registers of the operands of `at`, but none to itself.
    fn plan_operands(&mut self, at: u16) -> KernelResult<()> {
        let instr = self.program.instr(at as usize)?;
        for index in instr.op.operands(self.program.args(instr).len()) {
            self.plan(arg_at(self.program, instr, index)?)?;
        }
        Ok(())
    }

    fn open(&mut self, at: u16) -> KernelResult<()> {
        let instr = self.program.instr(at as usize)?;
        if !instr.is_held {
            let count = self.program.args(instr).len();
            self.open.push((at, instr.op.operands(count)))?;
        }
        Ok(())
    }

    /// Takes the register of `at`, whose operands have theirs, and then frees those: a
    /// kernel writes to no memory that it reads.
    fn finish(&mut self, at: u16) -> KernelResult<()> {
        let program = self.program;
        let instr = program.instr(at as usize)?;
        if !self.is_pinned(at) {
            self.take(at)?;
        }
        let args = program.args(instr);
        if let (Op::Let, &[value, _]) = (instr.op, args) {
            // the body, whose value is that of the LET, may be the value itself
            let owner = self.owner(value)?;
            if owner.is_some() && owner != self.owner(at)? {
                self.release(value)?;
            }
            return Ok(());
        }
        for index in instr.op.operands(args.len()) {
            self.release(arg_at(program, instr, index)?)?;
        }
        Ok(())
    }

    fn take(&mut self, at: u16) -> KernelResult<()> {
        let instr = self.program.instr(at as usize)?;
        let room = &mut self.rooms[at as usize];
        if *room != Room::None || instr.is_held || instr.op.is_list() || instr.is_output {
            return Ok(());
        }
        let width = instr
            .ty
            .vector_width()
            .ok_or_else(|| KernelError::invalid(format!("{} has no values", instr.ty)))?
            as u32;
        *room = match instr.op {
            Op::Ref => Room::None,
            // the table of a site writes the values of its root
            Op::Let if instr.site.is_none() => Room::None,
            Op::Column { .. } if !instr.ty.is_variable() => Room::Column(self.columns.take(width)?),
            _ => (self.room)(self.registers.take(width)?),
        };
        Ok(())
    }

    /// Frees the registers that hold the values of `at`, whose reader computed its own.
    fn release(&mut self, at: u16) -> KernelResult<()> {
        self.free(at)?;
        match self.owner(at)? {
            Some(owner) if owner != at => self.free(owner),
            _ => Ok(()),
        }
    }

    fn free(&mut self, at: u16) -> KernelResult<()> {
        if self.is_batch && !self.cse_refs.is_empty() {
            // Keep a CSE producer's register alive until all its CSE consumers have
            // been released as well.
            if self.cse_refs[at as usize] > 0 {
                self.cse_deferred[at as usize] = true;
            } else {
                self.free_room(at)?;
            }
            let cse = self.program.cse();
            if let Some(slot) = cse.slot_of(at) {
                if !cse.is_cross_conjunct(slot) {
                    let producer = cse.producer(slot);
                    if at != producer {
                        let refs = &mut self.cse_refs[producer as usize];
                        debug_assert!(*refs > 0);
                        *refs -= 1;
                        if *refs == 0 && self.cse_deferred[producer as usize] {
                            self.cse_deferred[producer as usize] = false;
                            self.free_room(producer)?;
                        }
                    }
                }
            }
            return Ok(());
        }
        self.free_room(at)
    }

    fn free_room(&mut self, at: u16) -> KernelResult<()> {
        if self.is_pinned(at) {
            return Ok(());
        }
        let width = self.program.instr(at as usize)?.ty.vector_width();
        let width = width.unwrap_or_default() as u32;
        match self.rooms[at as usize] {
            Room::Register(from) | Room::Ahead(from) => self.registers.free(from, width),
            Room::Column(from) => self.columns.free(from, width),
            Room::None | Room::Held(_) => Ok(()),
        }
    }

    /// The instruction whose register holds the values of `at`, which is another one for a
    /// LET. None when they are the value of a LET around `at`, whose reader frees it.
    fn owner(&self, at: u16) -> KernelResult<Option<u16>> {
        let mut at = at;
        // the values of the LETs that are part of the tree come after any other that a
        // REF in it can name
        let mut first_value = u16::MAX;
        loop {
            let instr = self.program.instr(at as usize)?;
            at = match (instr.op, self.program.args(instr)) {
                (Op::Let, &[value, body]) => {
                    first_value = first_value.min(value);
                    body
                }
                (Op::Ref, &[value]) if value >= first_value => value,
                (Op::Ref, _) => return Ok(None),
                _ => return Ok(Some(at)),
            };
        }
    }
}

/// The bytes of a row that no register has, as ranges in their order.
struct Bytes {
    free: AcVec<(u32, u32)>,
    /// The first byte after all registers.
    end: u32,
}

impl Bytes {
    fn new(allocator: &QdbAllocator) -> Self {
        Self { free: AcVec::new_in(allocator.clone()), end: 0 }
    }

    fn clear(&mut self) {
        self.free.clear();
        self.end = 0;
    }

    /// Takes the first `width` bytes that are free.
    fn take(&mut self, width: u32) -> KernelResult<u32> {
        if let Some(at) = self.free.iter().position(|(from, to)| to - from >= width) {
            let from = self.free[at].0;
            self.free[at].0 += width;
            if self.free[at].0 == self.free[at].1 {
                self.remove(at);
            }
            return Ok(from);
        }
        let from = match self.free.last() {
            // the last range grows to the width
            Some(&(from, to)) if to == self.end => {
                self.free.truncate(self.free.len() - 1);
                from
            }
            _ => self.end,
        };
        self.end = from + width;
        Ok(from)
    }

    fn free(&mut self, from: u32, width: u32) -> KernelResult<()> {
        if width == 0 {
            return Ok(());
        }
        let to = from + width;
        let at = self.free.partition_point(|&(before, _)| before < from);
        let joins_last = at > 0 && self.free[at - 1].1 == from;
        let joins_next = self.free.get(at).is_some_and(|&(next, _)| next == to);
        match (joins_last, joins_next) {
            (true, true) => {
                self.free[at - 1].1 = self.free[at].1;
                self.remove(at);
            }
            (true, false) => self.free[at - 1].1 = to,
            (false, true) => self.free[at].0 = from,
            (false, false) => {
                self.free.push((from, to))?;
                self.free[at..].rotate_right(1);
            }
        }
        Ok(())
    }

    fn remove(&mut self, at: usize) {
        self.free[at..].rotate_left(1);
        self.free.truncate(self.free.len() - 1);
    }
}

fn arg_at(program: &Program, instr: &Instr, index: usize) -> KernelResult<u16> {
    program
        .args(instr)
        .get(index)
        .copied()
        .ok_or_else(|| KernelError::invalid(format!("no argument {index}")))
}

/// A cache line of registers.
#[repr(C, align(64))]
#[derive(Copy, Clone, Default)]
struct Line([u64; 8]);

const LINE_SIZE: usize = size_of::<Line>();

impl Claim for Line {}

/// The memory of registers. The register at byte `b` of a row starts at `b` times the rows
/// of the block.
struct Block {
    lines: AcVec<Line>,
    /// A multiple of 8, which aligns every value, and from 64 on one of 64, which aligns
    /// every register to a cache line.
    rows: usize,
}

impl Block {
    fn new(allocator: &QdbAllocator) -> Self {
        Self { lines: AcVec::new_in(allocator.clone()), rows: 0 }
    }

    /// Whether the block has to grow to hold `rows` rows of `row_bytes` bytes.
    #[inline]
    fn needs_grow(&self, row_bytes: usize, rows: usize) -> bool {
        rows > self.rows && row_bytes > 0
    }

    #[cold]
    fn grow(&mut self, row_bytes: usize, rows: usize, clear: impl FnOnce()) -> KernelResult<()> {
        let align = if rows < 64 { 8 } else { 64 };
        let rows = rows
            .checked_next_multiple_of(align)
            .ok_or_else(|| KernelError::invalid("the registers are too large"))?;
        let lines = rows
            .checked_mul(row_bytes)
            .ok_or_else(|| KernelError::invalid("the registers are too large"))?
            .div_ceil(LINE_SIZE);
        // invalidate vectors backed by this block before freeing its memory so a
        // subsequent OOM leaves no dangling room pointers behind
        clear();
        // the state frees the memory before it takes more
        *self = Self::new(self.lines.allocator());
        let mut grown = AcVec::with_capacity_in(lines, self.lines.allocator().clone())?;
        grown.resize(lines, Line::default())?;
        self.lines = grown;
        self.rows = rows;
        Ok(())
    }

    fn allocated(&self) -> usize {
        self.lines.capacity() * LINE_SIZE
    }

    /// Frees the memory while there is `excess`, and tells whether it did.
    fn free(&mut self, excess: &mut Excess) -> bool {
        let is_freed = excess.takes(self.allocated());
        if is_freed {
            *self = Self::new(self.lines.allocator());
        }
        is_freed
    }

    /// Lends `vector` the register at byte `from`.
    fn lend(&mut self, vector: &mut Vector, from: u32) -> KernelResult<()> {
        let at = from as usize * self.rows;
        if at + vector.room_width() * self.rows > self.lines.len() * LINE_SIZE {
            return Err(KernelError::invalid(format!("no register at byte {from}")));
        }
        // SAFETY: the block has the register, zeroed or written since, at a multiple of 8. It
        // stays where it is until the block grows or ends, when the vector receives another
        // room or evaluates no more. The program gives an instruction a register only while
        // no value there has a reader, see [`Planner`].
        unsafe { vector.lend((self.lines.as_mut_ptr() as *mut u8).add(at), self.rows) };
        Ok(())
    }
}

/// The values of the instructions of a program in one state.
pub struct Registers {
    /// The values of each instruction.
    pub vectors: AcVec<Vector>,
    batch: Block,
    columns: Block,
    ahead: Block,
    /// The values that hold for an execution, a place for each. They never move, as their
    /// vectors point at them.
    _held: AcVec<Constant>,
}

impl Registers {
    /// The registers of `program`.
    pub fn new(program: &Program, allocator: &QdbAllocator) -> KernelResult<Self> {
        let instrs = program.instrs();
        let layout = program.layout();
        let mut held = AcVec::with_capacity_in(layout.held.len(), allocator.clone())?;
        held.resize(layout.held.len(), [0; 4])?;
        let mut vectors = AcVec::with_capacity_in(instrs.len(), allocator.clone())?;
        for instr in instrs {
            // only a preparation reads a list, from memory of its own
            let width = instr.ty.vector_width().unwrap_or_default();
            let mut vector = Vector::new(width);
            if instr.is_compactable {
                vector = vector.compactable();
            }
            if let Op::Constant { at } = instr.op {
                let value = program.constant(at)?;
                // SAFETY: the constants stay where they are for as long as the program, which
                // outlives the state.
                unsafe { vector.borrow(value.as_ptr() as *const u8, 1, true) };
            } else if let Room::Held(place) = instr.room {
                let value: &mut Constant = held
                    .get_mut(place as usize)
                    .ok_or_else(|| KernelError::invalid(format!("no value {place}")))?;
                // SAFETY: the values never move, and no other instruction has this place.
                unsafe { vector.lend(value.as_mut_ptr() as *mut u8, 1) };
            }
            vectors.push(vector)?;
        }
        Ok(Self {
            vectors,
            batch: Block::new(allocator),
            columns: Block::new(allocator),
            ahead: Block::new(allocator),
            _held: held,
        })
    }

    pub fn vector_mut(&mut self, at: u16) -> KernelResult<&mut Vector> {
        vector_mut(&mut self.vectors, at)
    }

    /// Forgets the values of an execution, and frees their memory while there is `excess`, see
    /// [`Renew`](crate::kernel::lists::Renew).
    pub fn renew(&mut self, program: &Program, excess: &mut Excess) {
        let has_freed_batch = self.batch.free(excess);
        let has_freed_columns = self.columns.free(excess);
        let has_freed_ahead = self.ahead.free(excess);
        for (vector, instr) in self.vectors.iter_mut().zip(program.instrs()) {
            let has_no_room = match instr.room {
                Room::Register(_) => has_freed_batch || self.batch.rows == 0,
                Room::Column(_) => has_freed_columns || self.columns.rows == 0,
                Room::Ahead(_) => has_freed_ahead || self.ahead.rows == 0,
                Room::Held(_) | Room::None => false,
            };
            if has_no_room {
                *vector = vector.without_room();
            } else if !matches!(instr.op, Op::Constant { .. }) {
                vector.clear();
            }
        }
    }

    /// Makes room for evaluations of up to `rows` rows.
    #[inline]
    pub fn reserve(&mut self, program: &Program, rows: usize) -> KernelResult<()> {
        // a value that all rows share takes the room of one
        let rows = rows.max(1);
        let row_bytes = program.layout().row_bytes;
        if self.batch.needs_grow(row_bytes, rows) {
            self.grow_batch(program, row_bytes, rows)?;
        }
        Ok(())
    }

    #[cold]
    fn grow_batch(&mut self, program: &Program, row_bytes: usize, rows: usize) -> KernelResult<()> {
        self.batch.grow(row_bytes, rows, || {
            clear_room(&mut self.vectors, program, |room| {
                matches!(room, Room::Register(_))
            });
        })?;
        self.lend(program)
    }

    /// The rows that the registers have room for.
    pub fn rows(&self) -> usize {
        self.batch.rows
    }

    /// Clears the values that no instruction may read before another writes them, which a
    /// debug build calls between two evaluations.
    pub fn forget(&mut self, program: &Program) {
        for (vector, instr) in self.vectors.iter_mut().zip(program.instrs()) {
            if !instr.is_held {
                vector.clear();
            }
        }
        self.batch
            .lines
            .fill(Line([u64::from_ne_bytes([POISON; 8]); 8]));
    }

    #[cold]
    fn lend(&mut self, program: &Program) -> KernelResult<()> {
        for (vector, instr) in self.vectors.iter_mut().zip(program.instrs()) {
            if let Room::Register(from) = instr.room {
                self.batch.lend(vector, from)?;
            }
        }
        Ok(())
    }

    /// Lends the instructions that wrote the output of `root` their registers again.
    pub fn restore(&mut self, program: &Program, root: &Root) -> KernelResult<()> {
        if !root.has_room(program)? {
            return Ok(());
        }
        for at in root.writers(program) {
            let vector = vector_mut(&mut self.vectors, at)?;
            *vector = vector.without_room();
            if let Room::Register(from) = program.instr(at as usize)?.room {
                if self.batch.rows > 0 {
                    self.batch.lend(vector, from)?;
                }
            }
        }
        Ok(())
    }

    /// Makes room for the columns of a batch of `rows` rows, one of which does not lend its
    /// values. None of them wrote any there yet, unless there is room already.
    #[cold]
    pub fn open_columns(&mut self, program: &Program, rows: usize) -> KernelResult<()> {
        let column_bytes = program.layout().column_bytes;
        if self.columns.needs_grow(column_bytes, rows) {
            self.columns.grow(column_bytes, rows, || {
                clear_room(&mut self.vectors, program, |room| {
                    matches!(room, Room::Column(_))
                });
            })?;
            for (vector, instr) in self.vectors.iter_mut().zip(program.instrs()) {
                if let Room::Column(from) = instr.room {
                    self.columns.lend(vector, from)?;
                }
            }
        }
        Ok(())
    }

    /// Makes room for what evaluates ahead of the batches, unless there is room.
    pub fn begin_ahead(&mut self, program: &Program) -> KernelResult<()> {
        let ahead_bytes = program.layout().ahead_bytes;
        if self.ahead.needs_grow(ahead_bytes, 1) {
            self.ahead.grow(ahead_bytes, 1, || {
                clear_room(&mut self.vectors, program, |room| {
                    matches!(room, Room::Ahead(_))
                });
            })?;
            for (vector, instr) in self.vectors.iter_mut().zip(program.instrs()) {
                if let Room::Ahead(from) = instr.room {
                    self.ahead.lend(vector, from)?;
                }
            }
        }
        Ok(())
    }

    /// The registers of a filter that no conjunct writes, for a BOOLEAN each. They hold
    /// values until the next evaluation.
    pub fn merged(&mut self, program: &Program) -> KernelResult<[Vector; 2]> {
        let mut merged = [const { Vector::new(1) }; 2];
        if let (Some(from), true) = (program.layout().merged, self.batch.rows > 0) {
            for (from, vector) in (from..).zip(merged.iter_mut()) {
                self.batch.lend(vector, from)?;
            }
        }
        Ok(merged)
    }
}

fn clear_room(vectors: &mut [Vector], program: &Program, matches_room: impl Fn(Room) -> bool) {
    for (vector, instr) in vectors.iter_mut().zip(program.instrs()) {
        if matches_room(instr.room) {
            vector.drop_room();
        }
    }
}

/// The values of instruction `at`.
pub fn vector(vectors: &[Vector], at: u16) -> KernelResult<&Vector> {
    vectors.get(at as usize).ok_or_else(|| no_vector(at))
}

pub fn vector_mut(vectors: &mut [Vector], at: u16) -> KernelResult<&mut Vector> {
    vectors.get_mut(at as usize).ok_or_else(|| no_vector(at))
}

/// The vectors before instruction `at`, which its operands are among, and its own.
pub fn split_at(vectors: &mut [Vector], at: u16) -> KernelResult<(&[Vector], &mut Vector)> {
    let (before, after) = vectors
        .split_at_mut_checked(at as usize)
        .ok_or_else(|| no_vector(at))?;
    Ok((before, after.first_mut().ok_or_else(|| no_vector(at))?))
}

#[cold]
fn no_vector(at: u16) -> KernelError {
    KernelError::invalid(format!("no vector for instruction {at}"))
}
