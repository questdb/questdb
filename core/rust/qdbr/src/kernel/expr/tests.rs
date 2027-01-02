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

//! Tests of the program format, the evaluator and the operations. Java's
//! differential tests compare every operation against the scalar function
//! it ports; these tests pin the engine's own mechanics: the tree checks,
//! the conversions the registry inserts, the narrowing of selections, the
//! error records and the input layouts.

use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::expr::errors::{CellError, ErrorKind};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::output::OutputDesc;
use crate::kernel::expr::program::{flags, Program};
use crate::kernel::expr::registry::Op;
use crate::kernel::expr::slots::SlotDesc;
use crate::kernel::expr::state::State;
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::simd::{Isa, Tier};
use layouts::Column;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

mod adaptive;
mod array;
mod cse;
pub(crate) mod decimal;
mod dictionaries;
mod draws;
mod effort;
mod encoding;
mod execution;
mod filter;
pub mod layouts;
mod mixed;
mod pattern;
mod pieces;
mod prepared;
mod ranges;
mod regex;
mod registers;
mod symbols;
mod text;
mod text_functions;
pub(crate) mod time;
mod views;
mod wide;

/// An instruction as Java writes it: name, flags, type, arguments and
/// immediates.
type RawInstr = (u16, u16, i32, i32, Vec<u16>, Vec<i64>);

/// Writes the wire format of a program, as Java's lowering does.
#[derive(Default)]
pub(crate) struct Writer {
    names: Vec<String>,
    instrs: Vec<RawInstr>,
    types: Vec<SqlType>,
    roots: Vec<u16>,
    pool: Vec<u8>,
    /// Where the query has the instructions that follow.
    position: i32,
}

impl Writer {
    fn name(&mut self, name: &str) -> u16 {
        match self.names.iter().position(|n| n == name) {
            Some(at) => at as u16,
            None => {
                self.names.push(name.to_string());
                (self.names.len() - 1) as u16
            }
        }
    }

    pub(crate) fn instr(
        &mut self,
        name: &str,
        flags: u16,
        ty: SqlType,
        args: &[u16],
        imms: &[i64],
    ) -> u16 {
        let name = self.name(name);
        self.instrs.push((
            name,
            flags,
            ty.code(),
            self.position,
            args.to_vec(),
            imms.to_vec(),
        ));
        self.types.push(ty);
        (self.instrs.len() - 1) as u16
    }

    pub(crate) fn column(&mut self, index: u32, ty: SqlType) -> u16 {
        self.instr("COLUMN", 0, ty, &[], &[index as i64])
    }

    pub(crate) fn constant(&mut self, ty: SqlType, bytes: &[u8]) -> u16 {
        let offset = self.pool.len();
        self.pool.extend_from_slice(bytes);
        self.instr(
            "CONSTANT",
            flags::CONSTANT,
            ty,
            &[],
            &[offset as i64, bytes.len() as i64],
        )
    }

    fn int(&mut self, value: i32) -> u16 {
        self.constant(SqlType::INT, &value.to_le_bytes())
    }

    pub(crate) fn long(&mut self, value: i64) -> u16 {
        self.constant(SqlType::LONG, &value.to_le_bytes())
    }

    /// The NULL constant of a type whose values vary in size.
    pub(crate) fn null(&mut self, ty: SqlType) -> u16 {
        self.instr("CONSTANT", flags::CONSTANT, ty, &[], &[0, -1])
    }

    /// `count` constants, whose bytes `values` holds one after another.
    fn constant_list(&mut self, ty: SqlType, values: &[u8], count: usize) -> u16 {
        let imms = [self.pool.len() as i64, values.len() as i64, count as i64];
        self.pool.extend_from_slice(values);
        self.instr("CONSTANT_LIST", flags::CONSTANT, ty, &[], &imms)
    }

    fn bind_list(&mut self, slot: u32, ty: SqlType) -> u16 {
        self.instr(
            "BIND_LIST",
            flags::RUNTIME_CONSTANT,
            ty,
            &[],
            &[slot as i64],
        )
    }

    fn bind(&mut self, slot: u32, ty: SqlType) -> u16 {
        self.instr("BIND", flags::RUNTIME_CONSTANT, ty, &[], &[slot as i64])
    }

    /// A call, which declares the types of its arguments as its first
    /// immediates. One that draws a random number is random, and so is one over it.
    pub(crate) fn call(&mut self, name: &str, ty: SqlType, args: &[u16]) -> u16 {
        let is_random = name.starts_with("RND_");
        self.call_flags(name, if is_random { flags::RANDOM } else { 0 }, ty, args)
    }

    pub(crate) fn call_flags(&mut self, name: &str, flags: u16, ty: SqlType, args: &[u16]) -> u16 {
        let declared: Vec<i64> = args
            .iter()
            .map(|&a| self.types[a as usize].code() as i64)
            .collect();
        let inherited = args
            .iter()
            .fold(0, |all, &a| all | self.instrs[a as usize].1 & flags::RANDOM);
        self.instr(name, flags | inherited, ty, args, &declared)
    }

    pub(crate) fn root(&mut self, instr: u16) {
        self.roots.push(instr);
    }

    pub(crate) fn bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&u32::from_le_bytes(*b"QXP1").to_le_bytes());
        out.extend_from_slice(&1u16.to_le_bytes());
        out.extend_from_slice(&(self.names.len() as u16).to_le_bytes());
        out.extend_from_slice(&(self.instrs.len() as u16).to_le_bytes());
        out.extend_from_slice(&(self.roots.len() as u16).to_le_bytes());
        out.extend_from_slice(&(self.pool.len() as u32).to_le_bytes());
        for name in &self.names {
            out.push(name.len() as u8);
            out.extend_from_slice(name.as_bytes());
        }
        for (name, flags, ty, position, args, imms) in &self.instrs {
            out.extend_from_slice(&name.to_le_bytes());
            out.extend_from_slice(&flags.to_le_bytes());
            out.extend_from_slice(&ty.to_le_bytes());
            out.extend_from_slice(&position.to_le_bytes());
            out.extend_from_slice(&(args.len() as u16).to_le_bytes());
            out.extend_from_slice(&(imms.len() as u16).to_le_bytes());
            for arg in args {
                out.extend_from_slice(&arg.to_le_bytes());
            }
            for imm in imms {
                out.extend_from_slice(&imm.to_le_bytes());
            }
        }
        for root in &self.roots {
            out.extend_from_slice(&root.to_le_bytes());
        }
        out.extend_from_slice(&self.pool);
        out
    }
}

/// A fixed-width column over `values`, read row for row.
pub(crate) fn fixed<T: Copy>(ty: SqlType, values: &[T]) -> ColumnDesc {
    ColumnDesc {
        layout: layout::FIXED,
        ty: ty.code(),
        data: values.as_ptr() as u64,
        data_size: std::mem::size_of_val(values) as u64,
        aux: 0,
        aux_size: 0,
        index: 0,
        identity_start: 0,
        identity_step: 1,
        errors: 0,
        error_count: 0,
        symbols: 0,
        slice_pages: 0,
        slice_pages_count: 0,
    }
}

fn parse(writer: &Writer, tas: &TestAllocatorState) -> Result<Program, String> {
    Program::parse(&writer.bytes(), tas.allocator()).map_err(|e| e.message().to_string())
}

fn parse_error(writer: &Writer, tas: &TestAllocatorState) -> String {
    match parse(writer, tas) {
        Ok(_) => panic!("the program parsed"),
        Err(message) => message,
    }
}

fn shared(program: Program, tas: &TestAllocatorState) -> Arc<Program, QdbAllocator> {
    Arc::try_new_in(program, tas.allocator()).unwrap()
}

/// A state with the slots of its executions, which Java holds.
struct SlottedState {
    state: State,
    slots: Vec<SlotDesc>,
    /// The memory of the values of each slot.
    values: Vec<Option<Column>>,
}

impl SlottedState {
    fn new(state: State) -> Self {
        Self { state, slots: vec![], values: vec![] }
    }

    /// Has `slot` hold `value`, or NULL: the bytes that [`Column::of_value`] takes, for
    /// an ARRAY whose dimensions the slot does not know behind the code of its type.
    fn bind_value(&mut self, slot: u32, value: Option<&[u8]>) {
        let declared = self.declared(slot);
        let (ty, value) = match value {
            Some(value) if declared.has_weak_dims() => {
                let (code, value) = value.split_first_chunk().unwrap();
                (SqlType::of(i64::from_le_bytes(*code) as i32), Some(value))
            }
            _ => (declared, value),
        };
        let column = Column::of_value(declared, ty, value.map(<[u8]>::to_vec));
        let values = ColumnDesc { identity_step: 0, ..column.desc() };
        self.bind(slot, SlotDesc { values, count: 1, ..SlotDesc::default() });
        self.values.resize_with(self.slots.len(), || None);
        self.values[slot as usize] = Some(column);
    }

    /// Has `slot` hold the first `count` values of `values`, a column that stays valid
    /// until the slot holds others.
    fn bind_list(&mut self, slot: u32, values: ColumnDesc, count: usize) {
        self.bind(
            slot,
            SlotDesc { values, count: count as u64, ..SlotDesc::default() },
        );
    }

    fn bind(&mut self, slot: u32, desc: SlotDesc) {
        let count = self.slots.len().max(slot as usize + 1);
        self.slots.resize(count, SlotDesc::default());
        self.slots[slot as usize] = desc;
        // SAFETY: the slots live as long as the state, which receives them again when
        // they change; the values are the caller's.
        unsafe { self.state.bind(&self.slots) };
    }

    /// The type in which the program reads `slot`.
    fn declared(&self, slot: u32) -> SqlType {
        let instrs = self.state.program().instrs().iter();
        let mut types = instrs.filter_map(|instr| match instr.op {
            Op::Bind { slot: read } if read == slot => Some(instr.ty),
            _ => None,
        });
        types.next().unwrap_or(SqlType::NULL)
    }
}

impl Deref for SlottedState {
    type Target = State;

    fn deref(&self) -> &State {
        &self.state
    }
}

impl DerefMut for SlottedState {
    fn deref_mut(&mut self) -> &mut State {
        &mut self.state
    }
}

/// Expects that executions, which `execute` ends with an excess of so many bytes, leave their
/// memory to the next one where there is no excess, and free it otherwise. The second one takes
/// no more memory where it `is_sufficient`.
fn assert_keeps_memory(
    tas: &TestAllocatorState,
    is_sufficient: bool,
    mut execute: impl FnMut(usize),
) {
    let fresh = tas.rss_mem_used();
    execute(0);
    let kept = tas.rss_mem_used();
    assert!(kept > fresh);
    let calls = || (tas.malloc_count(), tas.realloc_count());
    let before = calls();
    execute(0);
    assert_eq!(before == calls(), is_sufficient);
    execute(1);
    assert!(tas.rss_mem_used() < kept);
    execute(usize::MAX);
    // what is left are lists of lists that have no memory
    let left = tas.rss_mem_used() - fresh;
    assert!(left <= 1 << 10, "{left} bytes of {}", kept - fresh);
    execute(0);
}

/// A BOOLEAN that is true in every row, and takes a few thousand steps to find out, see
/// [`MAX_EFFORT`](super::pieces::MAX_EFFORT): the digits of `value`, a LONG, and what pads them
/// have no b, which a pattern looks for from each start.
pub(crate) fn slow_truth(w: &mut Writer, value: u16) -> u16 {
    let string = SqlType::STRING.code() as i64;
    let digits = w.call("CAST", SqlType::STRING, &[value]);
    let size = w.int(60);
    let imms = [string, SqlType::INT.code() as i64, 1 << 20];
    let padded = w.instr("RPAD", 0, SqlType::STRING, &[digits, size], &imms);
    let pattern = w.constant(SqlType::STRING, &layouts::utf16(".*b(?!c)"));
    let args = [padded, pattern];
    w.instr(
        "NOT_MATCH",
        0,
        SqlType::BOOLEAN,
        &args,
        &[string, string, 1],
    )
}

/// A state of a program without slots.
pub(crate) fn state(writer: &Writer, tas: &TestAllocatorState) -> State {
    state_on(writer, Tier::detect(), tas)
}

/// A state of a program whose slots the test sets.
fn slotted(writer: &Writer, tas: &TestAllocatorState) -> SlottedState {
    SlottedState::new(state(writer, tas))
}

fn slotted_on(writer: &Writer, tier: Tier, tas: &TestAllocatorState) -> SlottedState {
    SlottedState::new(state_on(writer, tier, tas))
}

/// The instruction sets of this machine.
pub(crate) fn tiers() -> Vec<Tier> {
    Isa::ALL
        .iter()
        .filter_map(|&isa| Tier::new(isa).ok())
        .collect()
}

/// A state whose kernels compute with the instructions of `tier`.
pub(crate) fn state_on(writer: &Writer, tier: Tier, tas: &TestAllocatorState) -> State {
    let program = parse(writer, tas).unwrap_or_else(|e| panic!("{e}"));
    State::new(shared(program, tas), tier, tas.allocator()).unwrap()
}

/// The values of a FIXED output of `rows` rows: one value per row, or one
/// value every row shares.
pub(crate) fn values<T: Copy>(output: &OutputDesc, rows: usize) -> Vec<T> {
    assert_eq!(output.layout, layout::FIXED);
    let held = output.rows as usize;
    assert!(
        held == rows || held == 1,
        "an output of {held} rows in a batch of {rows}"
    );
    assert_eq!(output.data_size as usize, held * std::mem::size_of::<T>());
    // SAFETY: the output holds `held` values of T until the next evaluation.
    let values = unsafe { std::slice::from_raw_parts(output.data as *const T, held) };
    (0..rows).map(|row| values[row % held]).collect()
}

fn evaluate<T: Copy>(state: &mut State, columns: &[ColumnDesc], rows: usize) -> Vec<Vec<T>> {
    // SAFETY: the columns borrow vectors that outlive the evaluation.
    unsafe { state.evaluate(columns, rows) }.unwrap();
    state
        .outputs()
        .iter()
        .map(|o| values::<T>(o, rows))
        .collect()
}

const INT_NULL: i32 = i32::MIN;
const LONG_NULL: i64 = i64::MIN;

#[test]
fn adds_ints_with_null() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::INT);
    let b = w.int(10);
    let sum = w.call("ADD_INT", SqlType::INT, &[a, b]);
    w.root(sum);
    let mut s = state(&w, &tas);
    let column = [1, INT_NULL, -11, i32::MAX];
    let out = evaluate::<i32>(&mut s, &[fixed(SqlType::INT, &column)], 4);
    assert_eq!(out, vec![vec![11, INT_NULL, -1, i32::MAX.wrapping_add(10)]]);
    assert!(s.errors().is_empty());
}

#[test]
fn converts_arguments_to_the_operand_type() {
    // ADD_LONG reads an INT argument as a LONG: INT NULL becomes LONG NULL
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::INT);
    let b = w.long(1);
    let sum = w.call("ADD_LONG", SqlType::LONG, &[a, b]);
    w.root(sum);
    let program = parse(&w, &tas).unwrap_or_else(|e| panic!("{e}"));
    // COLUMN, CONSTANT and ADD_LONG, whose kernel widens the INT itself
    assert_eq!(program.instrs().len(), 3);
    let mut s = State::new(shared(program, &tas), Tier::detect(), tas.allocator()).unwrap();
    let column = [i32::MAX, INT_NULL, -1];
    let out = evaluate::<i64>(&mut s, &[fixed(SqlType::INT, &column)], 3);
    assert_eq!(out, vec![vec![i32::MAX as i64 + 1, LONG_NULL, 0]]);
}

#[test]
fn scalar_operands_stay_scalar() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.int(6);
    let b = w.bind(0, SqlType::INT);
    let product = w.call("MUL_INT", SqlType::INT, &[a, b]);
    w.root(product);
    let mut s = slotted(&w, &tas);
    s.bind_value(0, Some(&7i32.to_le_bytes()));
    let out = evaluate::<i32>(&mut s, &[], 3);
    assert_eq!(out, vec![vec![42, 42, 42]]);
    assert_eq!(s.outputs()[0].rows, 1);
}

#[test]
fn negated_comparison_selects_the_complement() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::LONG);
    let b = w.long(5);
    let lt = w.call("LT_LONG", SqlType::BOOLEAN, &[a, b]);
    w.root(lt);
    let a = w.column(0, SqlType::LONG);
    let b = w.long(5);
    let ge = w.call_flags("LT_LONG", flags::NEGATED, SqlType::BOOLEAN, &[a, b]);
    w.root(ge);
    let mut s = state(&w, &tas);
    let column = [4, 5, 6, LONG_NULL];
    let out = evaluate::<u8>(&mut s, &[fixed(SqlType::LONG, &column)], 4);
    // NULL is neither less than nor at least a value
    assert_eq!(out, vec![vec![1, 0, 0, 0], vec![0, 1, 1, 0]]);
}

#[test]
fn a_long_divides_by_a_shared_divisor_as_by_one_per_row() {
    let tas = TestAllocatorState::new();
    let mut dividends = vec![LONG_NULL, LONG_NULL + 1, i64::MAX, i64::MAX - 1, -1, 0, 1];
    // around multiples of the divisors, and more rows than a vector has lanes
    dividends.extend((-20..20).map(|k| k * 7 + 3 * (k % 3)));
    dividends.extend((1..40).map(|k| (i64::MAX / 41 * k) ^ -(k % 2)));
    let rows = dividends.len();
    for divisor in [1i64, 2, 7, 10, 1 << 40, 1 << 62, i64::MAX, 0, LONG_NULL] {
        for divisor in [divisor, divisor.wrapping_neg()] {
            let mut w = Writer::default();
            for name in ["DIV_LONG", "REM_LONG"] {
                let a = w.column(0, SqlType::LONG);
                let b = w.constant(SqlType::LONG, &divisor.to_le_bytes());
                let root = w.call(name, SqlType::LONG, &[a, b]);
                w.root(root);
            }
            let mut s = state(&w, &tas);
            let out = evaluate::<i64>(&mut s, &[fixed(SqlType::LONG, &dividends)], rows);
            for (row, &a) in dividends.iter().enumerate() {
                let expected = if a == LONG_NULL || matches!(divisor, 0 | LONG_NULL) {
                    [LONG_NULL; 2]
                } else {
                    [a / divisor, a % divisor]
                };
                assert_eq!([out[0][row], out[1][row]], expected, "{a} by {divisor}");
            }
        }
    }
}

#[test]
fn rem_long_reads_the_dividend_only_where_the_divisor_is_usable() {
    // RemLong reads its divisor first: a row whose divisor is 0 or NULL
    // never reads the dividend, so the dividend's error does not surface
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let c = w.column(0, SqlType::CHAR);
    let dividend = w.call("CAST", SqlType::LONG, &[c]);
    let divisor = w.column(1, SqlType::LONG);
    let rem = w.call("REM_LONG", SqlType::LONG, &[dividend, divisor]);
    w.root(rem);
    let mut s = state(&w, &tas);
    let chars: [u16; 4] = [b'7' as u16, b'x' as u16, b'y' as u16, b'9' as u16];
    let divisors = [4i64, 0, 3, LONG_NULL];
    // SAFETY: the columns outlive the evaluation.
    unsafe {
        s.evaluate(
            &[
                fixed(SqlType::CHAR, &chars),
                fixed(SqlType::LONG, &divisors),
            ],
            4,
        )
    }
    .unwrap();
    assert_eq!(
        values::<i64>(&s.outputs()[0], 4),
        vec![3, LONG_NULL, LONG_NULL, LONG_NULL]
    );
    let errors = s.errors();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].row, 2);
    assert_eq!(errors[0].root, 0);
    assert_eq!(errors[0].kind, ErrorKind::InconvertibleChar as u16);
    assert_eq!(errors[0].a, b'y' as i64);
    assert_eq!(errors[0].b, SqlType::CHAR.code() as i64);
    assert_eq!(errors[0].c, SqlType::LONG.code() as i64);
}

#[test]
fn and_evaluates_its_right_operand_where_the_left_holds() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let flag = w.column(0, SqlType::BOOLEAN);
    let c = w.column(1, SqlType::CHAR);
    let b = w.call("CAST", SqlType::BOOLEAN, &[c]);
    let and = w.call("AND", SqlType::BOOLEAN, &[flag, b]);
    w.root(and);
    let mut s = state(&w, &tas);
    let flags = [1u8, 0, 1, 0];
    let chars: [u16; 4] = [b'T' as u16, b'?' as u16, b'f' as u16, b'!' as u16];
    let out = evaluate::<u8>(
        &mut s,
        &[
            fixed(SqlType::BOOLEAN, &flags),
            fixed(SqlType::CHAR, &chars),
        ],
        4,
    );
    assert_eq!(out, vec![vec![1, 0, 0, 0]]);
    assert!(s.errors().is_empty());
}

/// The right operand reads a column that holds errors, which fail the rows
/// that read them only: the rows the left operand decides raise none, as Java
/// never reads the right operand's value there.
/// The operands of a tree of any depth evaluate in order: `x` minus a digit per
/// level, nested in the first operand or the second. The digit a row fails with
/// is the first that is none.
#[test]
fn a_tree_of_any_depth_evaluates_its_operands_in_order() {
    let tas = TestAllocatorState::new();
    let longs = [1_000i64, LONG_NULL, -3, 7];
    // no digit in either column, in one of them, and in none
    let chars = [["1", "x", "3", "y"], ["2", "4", "x", "x"]]
        .map(|units| units.map(|unit| unit.as_bytes()[0] as u16));
    for levels in [1, 2, 14, 15, 16, 17, 18, 40, 200] {
        for is_first in [true, false] {
            let mut w = Writer::default();
            let digit = |w: &mut Writer, level: usize| {
                w.position = level as i32;
                let unit = w.column(1 + level as u32 % 2, SqlType::CHAR);
                w.call("CAST", SqlType::LONG, &[unit])
            };
            let subtract = |w: &mut Writer, a: u16, b: u16| {
                w.position = -1;
                w.call("SUB_LONG", SqlType::LONG, &[a, b])
            };
            // the levels as the rows evaluate them
            let mut order: Vec<usize> = (0..levels).collect();
            let mut tree;
            if is_first {
                tree = w.column(0, SqlType::LONG);
                for level in 0..levels {
                    let digit = digit(&mut w, level);
                    tree = subtract(&mut w, tree, digit);
                }
            } else {
                order.reverse();
                let digits: Vec<u16> = (0..levels).map(|level| digit(&mut w, level)).collect();
                tree = w.column(0, SqlType::LONG);
                for digit in digits {
                    tree = subtract(&mut w, digit, tree);
                }
            }
            w.root(tree);
            let mut s = state(&w, &tas);
            let columns = [
                fixed(SqlType::LONG, &longs),
                fixed(SqlType::CHAR, &chars[0]),
                fixed(SqlType::CHAR, &chars[1]),
            ];
            let mut expected = vec![];
            let mut failed = vec![];
            for (row, &x) in longs.iter().enumerate() {
                let unit = |level: usize| chars[level % 2][row] as i64;
                let is_digit = |level: &usize| (b'0' as i64..=b'9' as i64).contains(&unit(*level));
                if let Some(&level) = order.iter().find(|level| !is_digit(level)) {
                    failed.push((row as u32, unit(level), level as i32));
                    expected.push(LONG_NULL);
                    continue;
                }
                expected.push((0..levels).fold(x, |x, level| {
                    let digit = unit(level) - b'0' as i64;
                    match x {
                        LONG_NULL => LONG_NULL,
                        _ if is_first => x - digit,
                        _ => digit - x,
                    }
                }));
            }
            let actual = evaluate::<i64>(&mut s, &columns, longs.len()).remove(0);
            assert_eq!(actual, expected, "{levels} levels, first {is_first}");
            let errors: Vec<_> = s
                .errors()
                .iter()
                .map(|e| (e.row, e.a, e.position))
                .collect();
            assert_eq!(errors, failed, "{levels} levels, first {is_first}");
        }
    }
}

/// Errors of the cells of a column at `rows`, as another evaluation leaves them.
fn cell_errors(rows: &[u32]) -> Vec<CellError> {
    let error = |&row: &u32| CellError {
        row,
        kind: ErrorKind::NegativeLimit as u16,
        position: 3,
        a: -(row as i64) - 1,
        ..CellError::default()
    };
    rows.iter().map(error).collect()
}

#[test]
fn a_column_error_fails_the_rows_that_read_it() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let left = w.column(0, SqlType::BOOLEAN);
    let right = w.column(1, SqlType::BOOLEAN);
    let and = w.call("AND", SqlType::BOOLEAN, &[left, right]);
    w.root(and);
    let left = w.column(0, SqlType::BOOLEAN);
    let right = w.column(1, SqlType::BOOLEAN);
    let or = w.call("OR", SqlType::BOOLEAN, &[left, right]);
    w.root(or);
    let mut s = state(&w, &tas);
    let left = [1u8, 0, 1, 0];
    let right = [1u8, 1, 0, 0];
    let failing = cell_errors(&[1, 2]);
    let columns = [
        fixed(SqlType::BOOLEAN, &left),
        ColumnDesc {
            errors: failing.as_ptr() as u64,
            error_count: 2,
            ..fixed(SqlType::BOOLEAN, &right)
        },
    ];
    evaluate::<u8>(&mut s, &columns, 4);
    // AND reads the right operand of rows 0 and 2, OR of rows 1 and 3, each with
    // the error of the cell
    let failed: Vec<CellError> = s
        .errors()
        .iter()
        .map(|error| CellError { data: 0, ..*error })
        .collect();
    let expected = [failing[1], CellError { root: 1, ..failing[0] }];
    assert_eq!(failed, expected);
    // a batch without errors reads the right operand whole again
    let out = evaluate::<u8>(
        &mut s,
        &[
            fixed(SqlType::BOOLEAN, &left),
            fixed(SqlType::BOOLEAN, &right),
        ],
        4,
    );
    assert_eq!(out, vec![vec![1, 0, 0, 0], vec![1, 1, 1, 0]]);
    assert!(s.errors().is_empty());
}

#[test]
fn a_guard_spares_an_operand_the_errors_of_its_column() {
    // LONG % LONG reads the dividend only where the divisor is usable
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let (dividend, divisor) = (w.column(0, SqlType::LONG), w.column(1, SqlType::LONG));
    let rem = w.call("REM_LONG", SqlType::LONG, &[dividend, divisor]);
    w.root(rem);
    for divisor in [7, 0] {
        let (dividend, divisor) = (w.column(0, SqlType::LONG), w.int(divisor));
        let rem = w.call("REM_LONG", SqlType::LONG, &[dividend, divisor]);
        w.root(rem);
    }
    let mut s = state(&w, &tas);
    let dividends = [10i64, 11, -12, LONG_NULL, i64::MAX];
    let divisors = [0i64, 4, 5, 6, LONG_NULL];
    let expected = [
        [LONG_NULL, 3, -2, LONG_NULL, LONG_NULL],
        [3, 4, -5, LONG_NULL, 0],
        [LONG_NULL; 5],
    ];
    let failing = [0, 1, 4];
    let errors = cell_errors(&failing);
    let without = fixed(SqlType::LONG, &dividends);
    let with = ColumnDesc {
        errors: errors.as_ptr() as u64,
        error_count: 3,
        ..without
    };
    let divisors = fixed(SqlType::LONG, &divisors);
    // a batch with errors comes between batches without
    for dividends in [without, with, with, without] {
        let out = evaluate::<i64>(&mut s, &[dividends, divisors], 5);
        let failed: Vec<_> = s.errors().iter().map(|e| (e.root, e.row)).collect();
        if dividends.error_count == 0 {
            assert_eq!(out, expected);
            assert_eq!(failed, []);
        } else {
            let mut nulls = expected;
            nulls[0][1] = LONG_NULL;
            for row in failing {
                nulls[1][row as usize] = LONG_NULL;
            }
            assert_eq!(out, nulls);
            assert_eq!(failed, [(0, 1), (1, 0), (1, 1), (1, 4)]);
        }
    }
}

#[test]
fn a_converted_constant_keeps_its_value_from_batch_to_batch() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    // conversions that hold, one that fails, and one whose text lies in an arena
    let (column, seven) = (w.column(0, SqlType::LONG), w.int(7));
    let sum = w.call("ADD_LONG", SqlType::LONG, &[column, seven]);
    w.root(sum);
    let (column, digit) = (
        w.column(0, SqlType::LONG),
        w.constant(SqlType::CHAR, &[b'x', 0]),
    );
    let digit = w.call("CAST", SqlType::LONG, &[digit]);
    let sum = w.call("ADD_LONG", SqlType::LONG, &[column, digit]);
    w.root(sum);
    let number = w.int(-1_234);
    let text = w.call("CAST", SqlType::VARCHAR, &[number]);
    let length = w.call("LENGTH_VARCHAR", SqlType::INT, &[text]);
    let (column, length) = (w.column(0, SqlType::LONG), length);
    let sum = w.call("ADD_LONG", SqlType::LONG, &[column, length]);
    w.root(sum);
    let mut s = state(&w, &tas);
    for longs in [vec![1i64, 2, LONG_NULL], vec![5], vec![-7, 8]] {
        let sums = |value: i64| -> Vec<i64> {
            let sum = |&long: &i64| {
                if long == LONG_NULL {
                    long
                } else {
                    long + value
                }
            };
            longs.iter().map(sum).collect()
        };
        let rows = longs.len();
        let out = evaluate::<i64>(&mut s, &[fixed(SqlType::LONG, &longs)], rows);
        assert_eq!(out, [sums(7), vec![LONG_NULL; rows], sums(5)]);
        let failed: Vec<_> = s.errors().iter().map(|e| (e.root, e.row, e.a)).collect();
        let every: Vec<_> = (0..rows as u32).map(|row| (1, row, b'x' as i64)).collect();
        assert_eq!(failed, every);
    }
}

#[test]
fn case_chooses_per_row_and_converts_arms() {
    // CASE WHEN x < 0 THEN 'x'::INT-like SHORT arm ELSE x END over LONG
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let x = w.column(0, SqlType::LONG);
    let zero = w.long(0);
    let negative = w.call("LT_LONG", SqlType::BOOLEAN, &[x, zero]);
    let short = w.constant(SqlType::SHORT, &(-1i16).to_le_bytes());
    let otherwise = w.column(0, SqlType::LONG);
    let case = w.call("CASE", SqlType::LONG, &[negative, short, otherwise]);
    w.root(case);
    let mut s = state(&w, &tas);
    let column = [-5i64, 3, LONG_NULL, 0];
    let out = evaluate::<i64>(
        &mut s,
        &[fixed(SqlType::LONG, &column), fixed(SqlType::LONG, &column)],
        4,
    );
    assert_eq!(out, vec![vec![-1, 3, LONG_NULL, 0]]);
}

#[test]
fn case_without_else_is_null() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let flag = w.column(0, SqlType::BOOLEAN);
    let value = w.column(1, SqlType::DOUBLE);
    let case = w.call("CASE", SqlType::DOUBLE, &[flag, value]);
    w.root(case);
    let mut s = state(&w, &tas);
    let flags = [1u8, 0, 2];
    let doubles = [1.5f64, 2.5, 3.5];
    let out = evaluate::<f64>(
        &mut s,
        &[
            fixed(SqlType::BOOLEAN, &flags),
            fixed(SqlType::DOUBLE, &doubles),
        ],
        3,
    );
    // Java reads a BOOLEAN as `byte == 1`: the byte 2 is false
    assert_eq!(out[0][0], 1.5);
    assert!(out[0][1].is_nan());
    assert!(out[0][2].is_nan());
}

#[test]
fn coalesce_past_two_values_reads_an_infinite_last_value_as_null() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::DOUBLE);
    let b = w.column(1, SqlType::INT);
    let c = w.column(2, SqlType::DOUBLE);
    let coalesce = w.call("COALESCE", SqlType::DOUBLE, &[a, b, c]);
    w.root(coalesce);
    let mut s = state(&w, &tas);
    let first = [1.0f64, f64::NAN, f64::NAN, f64::NEG_INFINITY];
    let second = [7, 8, INT_NULL, INT_NULL];
    let third = [0.0f64, 0.0, 2.5, f64::INFINITY];
    let out = evaluate::<f64>(
        &mut s,
        &[
            fixed(SqlType::DOUBLE, &first),
            fixed(SqlType::INT, &second),
            fixed(SqlType::DOUBLE, &third),
        ],
        4,
    );
    assert_eq!(out[0][..3], [1.0, 8.0, 2.5]);
    assert_eq!(out[0][3].to_bits(), f64::NAN.to_bits());
}

#[test]
fn coalesce_of_two_values_returns_the_second_unchecked() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::DOUBLE);
    let b = w.column(1, SqlType::DOUBLE);
    let coalesce = w.call("COALESCE", SqlType::DOUBLE, &[a, b]);
    w.root(coalesce);
    let mut s = state(&w, &tas);
    let first = [f64::NAN, 3.0];
    let second = [f64::INFINITY, 4.0];
    let out = evaluate::<f64>(
        &mut s,
        &[
            fixed(SqlType::DOUBLE, &first),
            fixed(SqlType::DOUBLE, &second),
        ],
        2,
    );
    assert_eq!(out, vec![vec![f64::INFINITY, 3.0]]);
}

#[test]
fn coalesce_reads_a_value_only_where_no_earlier_one_is_present() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::INT);
    let c = w.column(1, SqlType::CHAR);
    let digit = w.call("CAST", SqlType::INT, &[c]);
    let coalesce = w.call("COALESCE", SqlType::INT, &[a, digit]);
    w.root(coalesce);
    let mut s = state(&w, &tas);
    let ints = [1, INT_NULL];
    // 'z' is no digit: the cast would fail at the row the first value decides
    let chars: [u16; 2] = [b'z' as u16, b'5' as u16];
    let out = evaluate::<i32>(
        &mut s,
        &[fixed(SqlType::INT, &ints), fixed(SqlType::CHAR, &chars)],
        2,
    );
    assert_eq!(out, vec![vec![1, 5]]);
    assert!(s.errors().is_empty());
}

#[test]
fn coalesce_of_a_type_without_null_reads_its_first_value() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::SHORT);
    let b = w.column(1, SqlType::SHORT);
    let coalesce = w.call("COALESCE", SqlType::SHORT, &[a, b]);
    w.root(coalesce);
    let mut s = state(&w, &tas);
    let first = [0i16, 5];
    let second = [9i16, 9];
    let out = evaluate::<i16>(
        &mut s,
        &[
            fixed(SqlType::SHORT, &first),
            fixed(SqlType::SHORT, &second),
        ],
        2,
    );
    assert_eq!(out, vec![vec![0, 5]]);
}

#[test]
fn failed_rows_become_null_and_record_their_error() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let c = w.column(0, SqlType::CHAR);
    let digit = w.call("CAST", SqlType::INT, &[c]);
    let one = w.int(1);
    let sum = w.call("ADD_INT", SqlType::INT, &[digit, one]);
    w.root(sum);
    let mut s = state(&w, &tas);
    let chars: [u16; 3] = [b'4' as u16, b'a' as u16, b'0' as u16];
    let out = evaluate::<i32>(&mut s, &[fixed(SqlType::CHAR, &chars)], 3);
    assert_eq!(out, vec![vec![5, INT_NULL, 1]]);
    assert_eq!(s.errors().len(), 1);
    assert_eq!(s.errors()[0].row, 1);
    // a second batch forgets the first one's failures
    let chars: [u16; 3] = [b'1' as u16, b'2' as u16, b'3' as u16];
    let out = evaluate::<i32>(&mut s, &[fixed(SqlType::CHAR, &chars)], 3);
    assert_eq!(out, vec![vec![2, 3, 4]]);
    assert!(s.errors().is_empty());
}

#[test]
fn micro_to_nano_overflow_fails_the_row() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let ts = w.column(0, SqlType::TIMESTAMP_MICRO);
    let nanos = w.call("CAST", SqlType::TIMESTAMP_NANO, &[ts]);
    w.root(nanos);
    let mut s = state(&w, &tas);
    let column = [1i64, LONG_NULL, i64::MAX / 1000 + 1, -(i64::MAX / 1000)];
    let out = evaluate::<i64>(&mut s, &[fixed(SqlType::TIMESTAMP_MICRO, &column)], 4);
    assert_eq!(
        out,
        vec![vec![1000, LONG_NULL, LONG_NULL, -(i64::MAX / 1000) * 1000]]
    );
    let errors = s.errors();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].row, 2);
    assert_eq!(errors[0].kind, ErrorKind::InconvertibleLong as u16);
    assert_eq!(errors[0].a, i64::MAX / 1000 + 1);
}

/// A cast fails where the query has the cast, and the conversion of an operand
/// where it has the operand.
#[test]
fn a_conversion_fails_where_the_query_has_it() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    for name in ["CAST", "READ"] {
        w.position = 3;
        let letter = w.column(0, SqlType::CHAR);
        w.position = 7;
        let digit = w.call(name, SqlType::INT, &[letter]);
        w.root(digit);
    }
    let mut s = state(&w, &tas);
    evaluate::<i32>(&mut s, &[fixed(SqlType::CHAR, &[b'a' as u16])], 1);
    let positions: Vec<i32> = s.errors().iter().map(|error| error.position).collect();
    assert_eq!(positions, [7, 3]);
}

#[test]
fn rejects_malformed_programs() {
    let tas = TestAllocatorState::new();
    // an argument that does not precede its reader
    let mut w = Writer::default();
    let a = w.column(0, SqlType::INT);
    w.instrs.push((
        w.names.len() as u16,
        0,
        SqlType::INT.code(),
        0,
        vec![2],
        vec![],
    ));
    w.names.push("NEG_INT".into());
    w.root(a);
    assert!(parse_error(&w, &tas).contains("does not precede"));

    // two readers of one instruction
    let mut w = Writer::default();
    let a = w.column(0, SqlType::INT);
    let n1 = w.call("NEG_INT", SqlType::INT, &[a]);
    let n2 = w.call("NEG_INT", SqlType::INT, &[a]);
    w.root(n1);
    w.root(n2);
    assert!(parse_error(&w, &tas).contains("more than one reader"));

    // an instruction nobody reads
    let mut w = Writer::default();
    w.column(0, SqlType::INT);
    let b = w.column(1, SqlType::INT);
    w.root(b);
    assert!(parse_error(&w, &tas).contains("neither a root nor read"));

    // an unknown operation
    let mut w = Writer::default();
    let a = w.column(0, SqlType::INT);
    let x = w.call("NO_SUCH_OP", SqlType::INT, &[a]);
    w.root(x);
    assert!(parse_error(&w, &tas).contains("unsupported operation"));

    // a truncated program
    let mut w = Writer::default();
    let a = w.column(0, SqlType::INT);
    w.root(a);
    let mut bytes = w.bytes();
    bytes.pop();
    assert!(Program::parse(&bytes, tas.allocator()).is_err());

    // a constant outside the pool
    let mut w = Writer::default();
    let c = w.instr("CONSTANT", flags::CONSTANT, SqlType::LONG, &[], &[0, 8]);
    w.root(c);
    parse_error(&w, &tas);
}

/// A batch reads its columns through a constant, forward or backward run of
/// physical rows, or an index of them; the rows no reader needs are not read.
#[test]
fn reads_columns_through_their_row_mapping() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let column = w.column(0, SqlType::LONG);
    let one = w.long(1);
    let sum = w.call("ADD_LONG", SqlType::LONG, &[column, one]);
    w.root(sum);
    let mut s = state(&w, &tas);
    let values = [10i64, 20, 30, 40, 50];
    let whole = fixed(SqlType::LONG, &values);
    let index = [4i32, 0, 4];
    let mapped = |identity_start: i32, identity_step: i32, index: &[i32]| ColumnDesc {
        identity_start,
        identity_step,
        index: index.first().map_or(0, |row| row as *const i32 as u64),
        ..whole
    };
    for (column, expected) in [
        (mapped(1, 1, &[]), [21, 31, 41]),
        (mapped(3, -1, &[]), [41, 31, 21]),
        (mapped(0, 2, &[]), [11, 31, 51]),
        (mapped(2, 0, &[]), [31, 31, 31]),
        (mapped(0, 0, &index), [51, 11, 51]),
    ] {
        assert_eq!(evaluate::<i64>(&mut s, &[column], 3), vec![expected]);
    }
    for (column, row) in [
        (mapped(3, 1, &[]), 5),
        (mapped(1, -1, &[]), -1),
        (mapped(5, 0, &[]), 5),
        (mapped(0, 0, &[0, 5, 1]), 5),
        (mapped(0, 0, &[0, 1, -2]), -2),
    ] {
        // SAFETY: the evaluation fails before it reads outside `values`.
        let error = unsafe { s.evaluate(&[column], 3) }.unwrap_err();
        assert_eq!(
            error.message(),
            format!("column 0 has no physical row {row} [rows=5]")
        );
    }

    // CASE computes an arm that is no light work where its condition holds
    let mut w = Writer::default();
    let flag = w.column(0, SqlType::BOOLEAN);
    let column = w.column(1, SqlType::LONG);
    let places = w.constant(SqlType::INT, &1i32.to_le_bytes());
    let rounded = w.call("ROUND_DOUBLE", SqlType::DOUBLE, &[column, places]);
    let case = w.call("CASE", SqlType::DOUBLE, &[flag, rounded]);
    w.root(case);
    let mut s = state(&w, &tas);
    let flags = [1u8, 0, 1];
    let columns = [
        fixed(SqlType::BOOLEAN, &flags),
        mapped(0, 0, &[2, i32::MAX, 3]),
    ];
    let out = evaluate::<f64>(&mut s, &columns, 3);
    assert_eq!((out[0][0], out[0][2]), (30.0, 40.0));
    assert!(out[0][1].is_nan());
}

#[test]
fn rejects_a_column_of_another_type() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::INT);
    w.root(a);
    let mut s = state(&w, &tas);
    let column = [1i64];
    // SAFETY: the column outlives the evaluation.
    let result = unsafe { s.evaluate(&[fixed(SqlType::LONG, &column)], 1) };
    assert!(result
        .unwrap_err()
        .message()
        .contains("the program reads a"));
}

/// The rows and the bytes of each output, and the failed cells, of one
/// evaluation.
type Evaluation = (Vec<(i32, Vec<u8>)>, Vec<CellError>);

/// Evaluates `w` over `columns` of `rows` rows with the kernels of `tier`.
fn evaluate_on(
    tier: Tier,
    w: &Writer,
    tas: &TestAllocatorState,
    columns: &[ColumnDesc],
    rows: usize,
) -> Evaluation {
    let program = parse(w, tas).unwrap_or_else(|e| panic!("{e}"));
    let mut s = State::new(shared(program, tas), tier, tas.allocator()).unwrap();
    // SAFETY: the columns borrow vectors that outlive the evaluation.
    unsafe { s.evaluate(columns, rows) }.unwrap();
    let outputs = s
        .outputs()
        .iter()
        .map(|o| {
            // SAFETY: the output holds `data_size` bytes until the next
            // evaluation.
            let bytes =
                unsafe { std::slice::from_raw_parts(o.data as *const u8, o.data_size as usize) };
            (o.rows, bytes.to_vec())
        })
        .collect();
    (outputs, s.errors().to_vec())
}

/// Every tier computes the rows of the scalar oracle, bit for bit: dense
/// and scalar operands, batches whose rows are no multiple of the lanes,
/// fallible kernels over the whole batch and over narrowed selections, and
/// the splits of AND, CASE, COALESCE and the guards.
#[test]
fn every_tier_computes_the_rows_of_the_scalar_oracle() {
    use crate::kernel::simd::Isa;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    // a program is a tree: every root reads leaves of its own
    let (a, b, d, c, flag, scale, micros) = (
        (0, SqlType::LONG),
        (1, SqlType::LONG),
        (2, SqlType::DOUBLE),
        (3, SqlType::CHAR),
        (4, SqlType::BOOLEAN),
        (5, SqlType::INT),
        (6, SqlType::TIMESTAMP_MICRO),
    );
    let unary = |w: &mut Writer, name: &str, ty: SqlType, x: (u32, SqlType)| {
        let x = w.column(x.0, x.1);
        w.call(name, ty, &[x])
    };
    let binary = |w: &mut Writer, name: &str, ty: SqlType, x: (u32, SqlType), y: (u32, SqlType)| {
        let x = w.column(x.0, x.1);
        let y = w.column(y.0, y.1);
        w.call(name, ty, &[x, y])
    };
    let half = |w: &mut Writer| w.constant(SqlType::DOUBLE, &0.5f64.to_le_bytes());
    let mut roots = vec![
        binary(&mut w, "ADD_LONG", SqlType::LONG, a, b),
        binary(&mut w, "LT_LONG", SqlType::BOOLEAN, a, b),
        unary(&mut w, "CAST", SqlType::INT, c),
        unary(&mut w, "CAST", SqlType::DOUBLE, a),
        unary(&mut w, "CAST", SqlType::INT, d),
        unary(&mut w, "CAST", SqlType::TIMESTAMP_NANO, micros),
        binary(&mut w, "REM_LONG", SqlType::LONG, a, b),
        binary(&mut w, "ROUND_DOUBLE", SqlType::DOUBLE, d, scale),
        binary(&mut w, "NULLIF", SqlType::LONG, a, b),
        unary(&mut w, "SIN", SqlType::DOUBLE, d),
    ];
    {
        let x = w.column(d.0, d.1);
        let y = half(&mut w);
        roots.push(w.call("LT_DOUBLE", SqlType::BOOLEAN, &[x, y]));
    }
    {
        let when = w.column(flag.0, flag.1);
        let digit = unary(&mut w, "CAST", SqlType::LONG, c);
        let otherwise = w.column(a.0, a.1);
        roots.push(w.call("CASE", SqlType::LONG, &[when, digit, otherwise]));
    }
    {
        // arms that cannot fail, over the rows of their condition
        let when = w.column(flag.0, flag.1);
        let sum = binary(&mut w, "ADD_LONG", SqlType::LONG, a, b);
        let otherwise = binary(&mut w, "DIV_LONG", SqlType::LONG, a, b);
        roots.push(w.call("CASE", SqlType::LONG, &[when, sum, otherwise]));
        let when = w.column(flag.0, flag.1);
        let sine = unary(&mut w, "SIN", SqlType::DOUBLE, d);
        roots.push(w.call("CASE", SqlType::DOUBLE, &[when, sine]));
    }
    for logic in ["AND", "OR"] {
        let left = w.column(flag.0, flag.1);
        let letter = unary(&mut w, "CAST", SqlType::BOOLEAN, c);
        roots.push(w.call(logic, SqlType::BOOLEAN, &[left, letter]));
    }
    {
        let first = w.column(d.0, d.1);
        let second = w.column(scale.0, scale.1);
        let last = half(&mut w);
        roots.push(w.call("COALESCE", SqlType::DOUBLE, &[first, second, last]));
    }
    for &root in &roots {
        w.root(root);
    }
    let longs = [
        LONG_NULL,
        LONG_NULL + 1,
        -7,
        -1,
        0,
        1,
        7,
        1_000,
        i64::MAX / 1000 + 1,
        i64::MAX,
    ];
    let doubles = [
        f64::NAN,
        f64::INFINITY,
        -0.0,
        0.0,
        0.5,
        1.25,
        -2.5,
        3e9,
        1e19,
        f64::MIN_POSITIVE,
    ];
    let chars = [b'0', b'7', b'9', b't', b'F', b'x', 0].map(u16::from);
    let mut oracle_tiers = Vec::new();
    for &isa in Isa::ALL {
        if isa.is_supported() {
            oracle_tiers.push(Tier::new(isa).unwrap());
        }
    }
    let oracle = Tier::new(Isa::Scalar).unwrap();
    let mut failed = 0;
    for rows in [1usize, 7, 8, 9, 16, 37, 100, 1_000, 1_000, 1_000] {
        let a: Vec<i64> = (0..rows)
            .map(|_| longs[rng.random_range(0..longs.len())])
            .collect();
        let b: Vec<i64> = (0..rows)
            .map(|_| longs[rng.random_range(0..longs.len())])
            .collect();
        let d: Vec<f64> = (0..rows)
            .map(|_| doubles[rng.random_range(0..doubles.len())])
            .collect();
        let c: Vec<u16> = (0..rows)
            .map(|_| chars[rng.random_range(0..chars.len())])
            .collect();
        // conditions that hold on few rows, about half, and most
        let percent = [5, 50, 95][rng.random_range(0..3)];
        let flag: Vec<u8> = (0..rows)
            .map(|_| match rng.random_range(0..100) {
                p if p < percent => 1,
                p if p % 2 == 0 => 0,
                _ => 2,
            })
            .collect();
        let scale: Vec<i32> = (0..rows).map(|_| rng.random_range(-20..20)).collect();
        let columns = [
            fixed(SqlType::LONG, &a),
            fixed(SqlType::LONG, &b),
            fixed(SqlType::DOUBLE, &d),
            fixed(SqlType::CHAR, &c),
            fixed(SqlType::BOOLEAN, &flag),
            fixed(SqlType::INT, &scale),
            fixed(SqlType::TIMESTAMP_MICRO, &a),
        ];
        let expected = evaluate_on(oracle, &w, &tas, &columns, rows);
        assert_eq!(expected.0.len(), roots.len());
        failed += expected.1.len();
        for &tier in &oracle_tiers {
            let actual = evaluate_on(tier, &w, &tas, &columns, rows);
            assert_eq!(actual, expected, "{:?} over {rows} rows", tier.isa());
        }
    }
    assert!(failed > 0, "no row failed");
}

/// A dense loop computes each row in its place, whatever part of the batch its
/// steps of several vectors, its steps of one and its tail take.
#[test]
fn a_dense_loop_computes_every_row_in_its_place() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let (x, y) = (w.column(0, SqlType::DOUBLE), w.column(1, SqlType::DOUBLE));
    let difference = w.call("SUB_DOUBLE", SqlType::DOUBLE, &[x, y]);
    let (x, c) = (
        w.column(0, SqlType::DOUBLE),
        w.constant(SqlType::DOUBLE, &0.5f64.to_le_bytes()),
    );
    let less = w.call("SUB_DOUBLE", SqlType::DOUBLE, &[x, c]);
    let (c, y) = (
        w.constant(SqlType::DOUBLE, &0.5f64.to_le_bytes()),
        w.column(1, SqlType::DOUBLE),
    );
    let rest = w.call("SUB_DOUBLE", SqlType::DOUBLE, &[c, y]);
    let x = w.column(0, SqlType::DOUBLE);
    let negated = w.call("NEG_DOUBLE", SqlType::DOUBLE, &[x]);
    for root in [difference, less, rest, negated] {
        w.root(root);
    }
    let mut s = state(&w, &tas);
    let x: Vec<f64> = (0..70).map(|row| row as f64).collect();
    let y: Vec<f64> = (0..70).map(|row| (row * row) as f64).collect();
    for rows in 1..=70 {
        let columns = [
            fixed(SqlType::DOUBLE, &x[..rows]),
            fixed(SqlType::DOUBLE, &y[..rows]),
        ];
        let of = |f: fn(f64, f64) -> f64| -> Vec<f64> {
            x.iter()
                .zip(&y)
                .take(rows)
                .map(|(&x, &y)| f(x, y))
                .collect()
        };
        assert_eq!(
            evaluate::<f64>(&mut s, &columns, rows),
            [
                of(|x, y| x - y),
                of(|x, _| x - 0.5),
                of(|_, y| 0.5 - y),
                of(|x, _| -x),
            ],
            "{rows} rows"
        );
    }
}

/// A kernel over a sparse selection gathers its rows, computes them and
/// scatters the results: CASE arms over a condition that holds on one row in
/// ten read the right rows of their operands.
#[test]
fn kernels_over_a_sparse_selection_compute_its_rows() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let when = w.column(0, SqlType::BOOLEAN);
    let x = w.column(1, SqlType::LONG);
    let y = w.column(2, SqlType::LONG);
    let sum = w.call("ADD_LONG", SqlType::LONG, &[x, y]);
    let x = w.column(1, SqlType::LONG);
    let negated = w.call("NEG_LONG", SqlType::LONG, &[x]);
    let case = w.call("CASE", SqlType::LONG, &[when, sum, negated]);
    w.root(case);
    let when = w.column(0, SqlType::BOOLEAN);
    let c = w.column(3, SqlType::CHAR);
    let digit = w.call("CAST", SqlType::INT, &[c]);
    let case = w.call("CASE", SqlType::INT, &[when, digit]);
    w.root(case);
    let mut s = state(&w, &tas);
    let rows = 103;
    let flags: Vec<u8> = (0..rows).map(|row| (row % 10 == 3) as u8).collect();
    let xs: Vec<i64> = (0..rows as i64).map(|row| row * 1_000).collect();
    let ys: Vec<i64> = (0..rows as i64).map(|row| row - 50).collect();
    // a CHAR that is no digit on every row the condition skips
    let chars: Vec<u16> = (0..rows)
        .map(|row| {
            if row % 10 == 3 {
                b'0' as u16 + (row % 7) as u16
            } else {
                b'x' as u16
            }
        })
        .collect();
    // SAFETY: the columns borrow vectors that outlive the evaluation.
    unsafe {
        s.evaluate(
            &[
                fixed(SqlType::BOOLEAN, &flags),
                fixed(SqlType::LONG, &xs),
                fixed(SqlType::LONG, &ys),
                fixed(SqlType::CHAR, &chars),
            ],
            rows,
        )
    }
    .unwrap();
    let longs = values::<i64>(&s.outputs()[0], rows);
    let ints = values::<i32>(&s.outputs()[1], rows);
    for row in 0..rows {
        if row % 10 == 3 {
            assert_eq!(longs[row], xs[row] + ys[row], "row {row}");
            assert_eq!(ints[row], (row % 7) as i32, "row {row}");
        } else {
            assert_eq!(longs[row], -xs[row], "row {row}");
            assert_eq!(ints[row], INT_NULL, "row {row}");
        }
    }
    assert!(s.errors().is_empty());
}
