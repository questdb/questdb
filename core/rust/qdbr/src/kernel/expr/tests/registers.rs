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

//! What the registers of a program hold: random expressions compute what a reading of them
//! row by row does, whichever instructions share a register, and a state takes the memory
//! of the rows it evaluates.

use super::layouts::{read, utf16, Column};
use super::symbols::Dictionary;
use super::*;
use crate::kernel::expr::state::Options;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

/// The value of a cell of the reference.
#[derive(Clone, Debug, PartialEq)]
enum Cell {
    Boolean(bool),
    Int(Option<i32>),
    Long(Option<i64>),
    Text(Option<String>),
}

impl Cell {
    fn is_null(&self) -> bool {
        matches!(self, Cell::Int(None) | Cell::Long(None) | Cell::Text(None))
    }

    fn is_true(&self) -> bool {
        *self == Cell::Boolean(true)
    }

    /// The value as an operation reads it that computes with LONG values.
    fn long(&self) -> Option<i64> {
        match self {
            Cell::Int(value) => value.map(i64::from),
            Cell::Long(value) => *value,
            _ => panic!("{self:?} is no number"),
        }
    }

    fn text(&self) -> Option<&str> {
        match self {
            Cell::Text(text) => text.as_deref(),
            _ => panic!("{self:?} is no text"),
        }
    }

    /// The bytes of a value that an instruction has as `ty`.
    fn bytes(&self, ty: SqlType) -> Option<Vec<u8>> {
        match self {
            Cell::Boolean(value) => Some(vec![*value as u8]),
            Cell::Int(value) => Some(value.unwrap_or(INT_NULL).to_le_bytes().to_vec()),
            Cell::Long(value) => Some(value.unwrap_or(LONG_NULL).to_le_bytes().to_vec()),
            Cell::Text(text) => text.as_deref().map(|text| match ty {
                SqlType::STRING => utf16(text),
                _ => text.as_bytes().to_vec(),
            }),
        }
    }
}

/// An expression, which the engine evaluates as a program, and the reference as it is.
#[derive(Clone, Debug)]
struct Tree {
    ty: SqlType,
    node: Node,
    args: Vec<Tree>,
}

#[derive(Clone, Debug)]
enum Node {
    Column(u32),
    Constant(Cell),
    Bind(u32),
    /// The digit of a CHAR column, which fails for another CHAR.
    Digit,
    /// The text of a SYMBOL column, so that a tree over it may value by key.
    Symbol,
    Call(&'static str),
    /// The value that the LET this many LETs further out names.
    Ref(usize),
}

/// A row whose evaluation failed.
#[derive(Debug)]
struct Failed;

const TYPES: [SqlType; 5] = [
    SqlType::BOOLEAN,
    SqlType::INT,
    SqlType::LONG,
    SqlType::STRING,
    SqlType::VARCHAR,
];
const CHARS: u32 = TYPES.len() as u32;
const SYMBOLS: u32 = CHARS + 1;
const SYMBOL_TEXTS: [&str; 4] = ["", "a", "bc", "a symbol longer than a view"];

/// The rows of the columns, one of each of [`TYPES`] in their order, one of CHAR
/// values, and one of the symbols of a dictionary.
struct Table<'a> {
    cells: Vec<Vec<Cell>>,
    chars: Vec<u16>,
    keys: Vec<i32>,
    dictionary: &'a Dictionary,
    columns: Vec<Column>,
    binds: Vec<Cell>,
}

fn cell(ty: SqlType, rng: &mut StdRng) -> Cell {
    let is_null = rng.random_range(0..5) == 0;
    let text =
        |rng: &mut StdRng| "a text longer than a view"[..rng.random_range(0..25)].to_string();
    match ty {
        SqlType::BOOLEAN => Cell::Boolean(rng.random()),
        SqlType::INT => Cell::Int((!is_null).then(|| rng.random_range(-3..4))),
        SqlType::LONG => Cell::Long((!is_null).then(|| rng.random_range(-3..4))),
        _ => Cell::Text((!is_null).then(|| text(rng))),
    }
}

impl<'a> Table<'a> {
    fn new(rows: usize, dictionary: &'a Dictionary, rng: &mut StdRng) -> Self {
        let cells: Vec<Vec<Cell>> = TYPES
            .iter()
            .map(|&ty| (0..rows).map(|_| cell(ty, rng)).collect())
            .collect();
        let columns = TYPES
            .iter()
            .zip(&cells)
            .map(|(&ty, cells)| {
                let bytes: Vec<_> = cells.iter().map(|cell| cell.bytes(ty)).collect();
                match ty {
                    SqlType::STRING => Column::strings(&bytes),
                    SqlType::VARCHAR => Column::varchar(&bytes),
                    _ => Column::fixed(ty, &bytes),
                }
            })
            .collect();
        let char = |rng: &mut StdRng| match rng.random_range(0..30) {
            0 => b'x',
            digit => b'0' + digit % 10,
        };
        Self {
            cells,
            chars: (0..rows).map(|_| char(rng) as u16).collect(),
            keys: (0..rows).map(|_| rng.random_range(-1..4)).collect(),
            dictionary,
            columns,
            binds: TYPES.iter().map(|&ty| cell(ty, rng)).collect(),
        }
    }

    /// The values of a row, and those of the bind variables, for the message of a failure.
    fn row(&self, row: usize) -> (Vec<&Cell>, u16, Cell, &[Cell]) {
        let cells = self.cells.iter().map(|cells| &cells[row]).collect();
        (cells, self.chars[row], self.symbol(row), &self.binds)
    }

    fn symbol(&self, row: usize) -> Cell {
        // a key that the dictionary does not have is NULL
        let text = SYMBOL_TEXTS.get(self.keys[row] as usize);
        Cell::Text(text.map(|text| text.to_string()))
    }

    fn bind(&self, s: &mut SlottedState) {
        for (slot, (&ty, value)) in (0..).zip(TYPES.iter().zip(&self.binds)) {
            let value = Some(value).filter(|value| !value.is_null());
            let value = value.and_then(|value| value.bytes(ty));
            s.bind_value(slot, value.as_deref());
        }
    }

    fn columns(&self) -> Vec<ColumnDesc> {
        let mut columns: Vec<_> = self.columns.iter().map(Column::desc).collect();
        columns.push(fixed(SqlType::CHAR, &self.chars));
        columns.push(self.dictionary.column(&self.keys));
        columns
    }
}

impl Tree {
    fn new(ty: SqlType, node: Node, args: Vec<Tree>) -> Self {
        Self { ty, node, args }
    }

    /// An expression of up to `depth` levels in the scope of LETs of the types `lets`.
    fn random(ty: SqlType, depth: usize, lets: &mut Vec<SqlType>, rng: &mut StdRng) -> Self {
        let named: Vec<usize> = (0..lets.len())
            .filter(|&at| lets[lets.len() - 1 - at] == ty)
            .collect();
        if !named.is_empty() && rng.random_range(0..3) == 0 {
            let at = named[rng.random_range(0..named.len())];
            return Self::new(ty, Node::Ref(at), vec![]);
        }
        let index = TYPES.iter().position(|&other| other == ty).unwrap() as u32;
        if depth == 0 || rng.random_range(0..6) == 0 {
            let node = match rng.random_range(0..8) {
                0 => Node::Constant(cell(ty, rng)),
                1 => Node::Bind(index),
                2 if ty == SqlType::INT => Node::Digit,
                2..5 if ty == SqlType::STRING => Node::Symbol,
                _ => Node::Column(index),
            };
            return Self::new(ty, node, vec![]);
        }
        let number = |rng: &mut StdRng| [SqlType::INT, SqlType::LONG][rng.random_range(0..2)];
        let (name, types) = match rng.random_range(0..7) {
            0 => {
                let value = TYPES[rng.random_range(0..TYPES.len())];
                ("LET", vec![value, ty])
            }
            1 => {
                let arms = rng.random_range(1..4);
                let mut types = [SqlType::BOOLEAN, ty].repeat(arms);
                types.extend(rng.random::<bool>().then_some(ty));
                ("CASE", types)
            }
            2 if ty != SqlType::BOOLEAN => ("COALESCE", vec![ty; rng.random_range(2..5)]),
            _ => match ty {
                SqlType::BOOLEAN => match rng.random_range(0..5) {
                    0 | 1 => ("AND", vec![ty; 2]),
                    2 => ("OR", vec![ty; 2]),
                    3 => ("NOT", vec![ty]),
                    _ => ("EQ_LONG", vec![number(rng), number(rng)]),
                },
                SqlType::INT => match rng.random_range(0..7) {
                    0 | 1 => ("LENGTH_STR", vec![SqlType::STRING]),
                    2 | 3 => ("REM_INT", vec![ty; 2]),
                    4 => ("INT_ARRAY_DEREFERENCE", vec![ty; 2]),
                    _ => ("ADD_INT", vec![ty; 2]),
                },
                SqlType::LONG => match rng.random_range(0..3) {
                    0 => ("REM_LONG", vec![number(rng), number(rng)]),
                    1 => ("MUL_LONG", vec![number(rng), number(rng)]),
                    _ => ("ADD_LONG", vec![number(rng), number(rng)]),
                },
                SqlType::STRING => ("CONCAT", vec![ty; rng.random_range(2..4)]),
                _ => ("CAST", vec![SqlType::STRING]),
            },
        };
        let mut args = Vec::with_capacity(types.len());
        for ty in types {
            args.push(Self::random(ty, depth - 1, lets, rng));
            if name == "LET" && args.len() == 1 {
                lets.push(args[0].ty);
            }
        }
        if name == "LET" {
            lets.pop();
        }
        Self::new(ty, Node::Call(name), args)
    }

    /// Writes the expression in the scope of the LETs whose values are the instructions
    /// `lets`.
    fn write(&self, w: &mut Writer, lets: &mut Vec<u16>) -> u16 {
        let ty = self.ty;
        match &self.node {
            Node::Column(index) => w.column(*index, ty),
            Node::Constant(cell) => match cell.bytes(ty) {
                Some(bytes) => w.constant(ty, &bytes),
                None => w.null(ty),
            },
            Node::Bind(slot) => w.bind(*slot, ty),
            Node::Digit => {
                let char = w.column(CHARS, SqlType::CHAR);
                w.call("CAST", ty, &[char])
            }
            Node::Symbol => {
                let symbol = w.column(SYMBOLS, SqlType::SYMBOL);
                w.call("CAST", ty, &[symbol])
            }
            Node::Ref(at) => w.instr("REF", 0, ty, &[lets[lets.len() - 1 - at]], &[]),
            Node::Call("LET") => {
                let value = self.args[0].write(w, lets);
                lets.push(value);
                let body = self.args[1].write(w, lets);
                lets.pop();
                w.instr("LET", 0, ty, &[value, body], &[])
            }
            Node::Call(name) => {
                let args: Vec<_> = self.args.iter().map(|arg| arg.write(w, lets)).collect();
                w.call(name, ty, &args)
            }
        }
    }

    /// The value in `row` of `table`, in the scope of LETs of the values `lets`.
    fn read(&self, row: usize, table: &Table, lets: &mut Vec<Cell>) -> Result<Cell, Failed> {
        let mut arg = |at: usize| self.args[at].read(row, table, lets);
        let numbers =
            |a: Cell, b: Cell, f: fn(i64, i64) -> i64| a.long().zip(b.long()).map(|(a, b)| f(a, b));
        Ok(match self.node {
            Node::Column(index) => table.cells[index as usize][row].clone(),
            Node::Constant(ref cell) => cell.clone(),
            Node::Bind(slot) => table.binds[slot as usize].clone(),
            Node::Digit => match table.chars[row] as u8 {
                digit @ b'0'..=b'9' => Cell::Int(Some((digit - b'0') as i32)),
                _ => return Err(Failed),
            },
            Node::Symbol => table.symbol(row),
            Node::Ref(at) => lets[lets.len() - 1 - at].clone(),
            Node::Call("LET") => {
                let value = arg(0)?;
                lets.push(value);
                let body = self.args[1].read(row, table, lets);
                lets.pop();
                body?
            }
            Node::Call("CASE") => {
                let count = self.args.len();
                for at in 0..count / 2 {
                    if arg(2 * at)?.is_true() {
                        return arg(2 * at + 1);
                    }
                }
                match (count % 2, self.ty) {
                    (1, _) => arg(count - 1)?,
                    (_, SqlType::BOOLEAN) => Cell::Boolean(false),
                    (_, SqlType::INT) => Cell::Int(None),
                    (_, SqlType::LONG) => Cell::Long(None),
                    _ => Cell::Text(None),
                }
            }
            Node::Call("COALESCE") => {
                for at in 0..self.args.len() - 1 {
                    let value = arg(at)?;
                    if !value.is_null() {
                        return Ok(value);
                    }
                }
                arg(self.args.len() - 1)?
            }
            Node::Call("AND") => Cell::Boolean(arg(0)?.is_true() && arg(1)?.is_true()),
            Node::Call("OR") => Cell::Boolean(arg(0)?.is_true() || arg(1)?.is_true()),
            Node::Call("NOT") => Cell::Boolean(!arg(0)?.is_true()),
            Node::Call("EQ_LONG") => Cell::Boolean(arg(0)?.long() == arg(1)?.long()),
            Node::Call("LENGTH_STR") => {
                Cell::Int(Some(arg(0)?.text().map_or(-1, |text| text.len() as i32)))
            }
            // it reads neither argument
            Node::Call("INT_ARRAY_DEREFERENCE") => Cell::Int(Some(0)),
            Node::Call("ADD_INT") => {
                let sum = numbers(arg(0)?, arg(1)?, i64::wrapping_add);
                Cell::Int(sum.map(|sum| sum as i32))
            }
            // the dividend is read first, and the divisor only if there is one
            Node::Call("REM_INT") => {
                let dividend = arg(0)?;
                if dividend.is_null() {
                    return Ok(dividend);
                }
                let divisor = arg(1)?;
                let is_zero = divisor.long() == Some(0);
                let rest = |a: i64, b: i64| a.checked_rem(b).unwrap_or(0);
                Cell::Int(match is_zero {
                    true => None,
                    false => numbers(dividend, divisor, rest).map(|rest| rest as i32),
                })
            }
            // the other way round
            Node::Call("REM_LONG") => {
                let divisor = arg(1)?;
                if matches!(divisor.long(), None | Some(0)) {
                    return Ok(Cell::Long(None));
                }
                Cell::Long(numbers(arg(0)?, divisor, i64::wrapping_rem))
            }
            Node::Call("ADD_LONG") => Cell::Long(numbers(arg(0)?, arg(1)?, i64::wrapping_add)),
            Node::Call("MUL_LONG") => Cell::Long(numbers(arg(0)?, arg(1)?, i64::wrapping_mul)),
            Node::Call("CONCAT") => {
                let mut text = String::new();
                for at in 0..self.args.len() {
                    text.push_str(arg(at)?.text().unwrap_or_default());
                }
                Cell::Text(Some(text))
            }
            Node::Call("CAST") => arg(0)?,
            Node::Call(name) => panic!("no reference for {name}"),
        })
    }
}

impl Tree {
    /// Whether a LET around each REF names its value.
    fn is_closed(&self, lets: usize) -> bool {
        let is_let = matches!(self.node, Node::Call("LET"));
        let is_named = !matches!(self.node, Node::Ref(at) if at >= lets);
        let mut args = self.args.iter().enumerate();
        is_named && args.all(|(at, arg)| arg.is_closed(lets + (is_let && at == 1) as usize))
    }

    /// The nodes of the tree, itself first.
    fn count(&self) -> usize {
        1 + self.args.iter().map(Tree::count).sum::<usize>()
    }

    fn node_mut(&mut self, at: usize) -> &mut Tree {
        let mut at = at;
        let mut tree = self;
        while at > 0 {
            at -= 1;
            let mut args = 0;
            while at >= tree.args[args].count() {
                at -= tree.args[args].count();
                args += 1;
            }
            tree = &mut tree.args[args];
        }
        tree
    }

    /// The smallest tree that this one becomes as parts of it take the place of their
    /// parents, and columns that of any other part, for as long as `fails` holds.
    fn shrink(mut self, fails: impl Fn(&Tree) -> bool) -> Tree {
        let mut at = 0;
        while at < self.count() {
            let part = self.node_mut(at).clone();
            let column = TYPES.iter().position(|&ty| ty == part.ty).unwrap() as u32;
            let column = Tree::new(part.ty, Node::Column(column), vec![]);
            let mut smaller = (!part.args.is_empty())
                .then_some(column)
                .into_iter()
                .chain(part.args.into_iter().filter(|arg| arg.ty == part.ty))
                .map(|part| {
                    let mut tree = self.clone();
                    *tree.node_mut(at) = part;
                    tree
                });
            match smaller.find(|tree| tree.is_closed(0) && fails(tree)) {
                Some(tree) => (self, at) = (tree, 0),
                None => at += 1,
            }
        }
        self
    }

    /// Whether the first evaluation of the tree finds other values than a reading of its
    /// rows does.
    fn is_wrong(&self, table: &Table, rows: usize, share: usize, tas: &TestAllocatorState) -> bool {
        let mut w = Writer::default();
        let at = self.write(&mut w, &mut vec![]);
        w.root(at);
        let mut s = slotted(&w, tas);
        table.bind(&mut s);
        s.open().unwrap();
        let options = Options { share, ..Options::default() };
        // SAFETY: the columns outlive the evaluation and its outputs.
        unsafe { s.evaluate_own(&table.columns(), rows, options) }.unwrap();
        let failed: Vec<u32> = s.errors().iter().map(|e| e.row).collect();
        let actual = cells(&s.outputs()[0], self.ty, rows);
        (0..rows).any(|row| match self.read(row, table, &mut vec![]) {
            Ok(cell) => failed.contains(&(row as u32)) || actual[row] != cell.bytes(self.ty),
            Err(Failed) => !failed.contains(&(row as u32)),
        })
    }
}

/// The bytes of each row of an output, NULL included for a fixed width.
fn cells(output: &OutputDesc, ty: SqlType, rows: usize) -> Vec<Option<Vec<u8>>> {
    match ty {
        SqlType::BOOLEAN => values::<[u8; 1]>(output, rows)
            .iter()
            .map(|value| Some(value.to_vec()))
            .collect(),
        SqlType::INT => values::<[u8; 4]>(output, rows)
            .iter()
            .map(|value| Some(value.to_vec()))
            .collect(),
        SqlType::LONG => values::<[u8; 8]>(output, rows)
            .iter()
            .map(|value| Some(value.to_vec()))
            .collect(),
        _ => read(output, rows),
    }
}

/// Whichever instructions share a register, in batches of any size after each other and in
/// pieces of any size, every root has the values that a reading row by row finds, and fails
/// at its rows. A debug build poisons what no instruction may read any more.
#[test]
fn random_expressions_compute_what_a_reading_by_row_does() {
    let tas = TestAllocatorState::new();
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let dictionary = Dictionary::new(&SYMBOL_TEXTS.map(str::to_string), 1);
    let mut failures = 0;
    for round in 0..400 {
        let roots: Vec<Tree> = (0..rng.random_range(1..4))
            .map(|_| {
                let ty = TYPES[rng.random_range(0..TYPES.len())];
                Tree::random(ty, rng.random_range(0..6), &mut vec![], &mut rng)
            })
            .collect();
        let mut w = Writer::default();
        for root in &roots {
            let at = root.write(&mut w, &mut vec![]);
            w.root(at);
        }
        let mut s = slotted(&w, &tas);
        for rows in [3, 1, 70, 0, 300] {
            let table = Table::new(rows, &dictionary, &mut rng);
            table.bind(&mut s);
            s.open().unwrap();
            let columns = table.columns();
            let expected: Vec<Vec<Result<Cell, Failed>>> = roots
                .iter()
                .map(|root| {
                    let cells = (0..rows).map(|row| root.read(row, &table, &mut vec![]));
                    cells.collect()
                })
                .collect();
            for share in [0, 1, 2_000] {
                let options = Options { share, ..Options::default() };
                // SAFETY: the columns outlive the evaluation and its outputs.
                unsafe { s.evaluate_own(&columns, rows, options) }.unwrap();
                let failed: Vec<(u16, u32)> = s.errors().iter().map(|e| (e.root, e.row)).collect();
                for (at, (root, expected)) in roots.iter().zip(&expected).enumerate() {
                    let actual = cells(&s.outputs()[at], root.ty, rows);
                    for (row, (actual, expected)) in actual.iter().zip(expected).enumerate() {
                        let is_failed = failed.contains(&(at as u16, row as u32));
                        let context = || {
                            let place =
                                format!("round {round}, share {share}, root {at}, row {row}");
                            let small = root
                                .clone()
                                .shrink(|tree| tree.is_wrong(&table, rows, share, &tas));
                            format!("{place} of {rows}: {small:?}\nvalues {:?}", table.row(row))
                        };
                        match expected {
                            Ok(expected) => {
                                assert!(!is_failed, "{}", context());
                                assert_eq!(actual, &expected.bytes(root.ty), "{}", context());
                            }
                            Err(Failed) => {
                                assert!(is_failed, "{}", context());
                                failures += 1;
                            }
                        }
                    }
                }
            }
            let is_filter = roots.len() == 1 && roots[0].ty == SqlType::BOOLEAN;
            if is_filter && !s.program().conjuncts().is_empty() {
                let first = expected[0].iter().position(|cell| cell.is_err());
                let kept: Vec<u32> = (0..first.unwrap_or(rows))
                    .filter(|&row| expected[0][row].as_ref().is_ok_and(Cell::is_true))
                    .map(|row| row as u32)
                    .collect();
                for share in [0, 1, 2_000] {
                    let mut target = vec![0; rows];
                    // SAFETY: the columns outlive the evaluation.
                    let count = unsafe { s.filter(&columns, rows, share, 0, None, &mut target) }
                        .unwrap_or_else(|e| panic!("{e:?} {:?}", roots[0]));
                    assert_eq!(&target[..count], kept, "round {round}, share {share}");
                    let failed = s.errors().first().map(|error| error.row as usize);
                    assert_eq!(failed, first, "round {round}, share {share}");
                }
            }
        }
    }
    assert!(failures > 0);
}

/// An operation of a fixed value reads none of its operands, so that no batch computes
/// them, not even by symbol key.
#[test]
fn a_fixed_value_has_no_operands() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let dictionary = Dictionary::new(&SYMBOL_TEXTS.map(str::to_string), 1);
    let keys: Vec<i32> = (0..300).map(|row| row % 5 - 1).collect();
    for (name, ty) in [
        ("INT_ARRAY_DEREFERENCE", T::INT),
        ("LIKE", T::BOOLEAN),
        ("EQ_BYTE", T::BOOLEAN),
        ("REPLACE", T::STRING),
    ] {
        let mut w = Writer::default();
        let symbol = w.column(0, T::SYMBOL);
        let suffix = w.constant(T::STRING, &utf16("1"));
        let text = w.call("CONCAT", T::STRING, &[symbol, suffix]);
        let args = match name {
            "INT_ARRAY_DEREFERENCE" => vec![text, w.long(1)],
            "EQ_BYTE" => vec![text, w.constant(T::NULL, &[0])],
            "REPLACE" => vec![text, w.null(T::STRING), w.constant(T::STRING, &utf16("2"))],
            _ => vec![text, w.null(T::STRING)],
        };
        let root = w.call(name, ty, &args);
        w.root(root);
        let program = parse(&w, &tas).unwrap();
        assert!(program.sites().is_empty(), "{name}");
        let mut s = slotted(&w, &tas);
        s.open().unwrap();
        let columns = [dictionary.column(&keys)];
        // SAFETY: the columns outlive the evaluation.
        unsafe { s.evaluate_own(&columns, keys.len(), Options::default()) }.unwrap();
        let output = &s.outputs()[0];
        match ty {
            T::INT => assert_eq!(values::<i32>(output, keys.len()), vec![0; keys.len()]),
            T::BOOLEAN => assert_eq!(values::<u8>(output, keys.len()), vec![0; keys.len()]),
            _ => assert_eq!(read(output, keys.len()), vec![None; keys.len()]),
        }
    }
}

/// The value of a LET that no row changes stays with the program's other such values: the
/// batches do not write over it.
#[test]
fn a_let_of_an_execution_keeps_its_value() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let columns = [fixed(T::BOOLEAN, &[1u8, 0]), fixed(T::INT, &[7i32, 8])];
    let choice = |w: &mut Writer| {
        let condition = w.column(0, T::BOOLEAN);
        let bind = w.bind(0, T::STRING);
        let value = w.call("LENGTH_STR", T::INT, &[bind]);
        let other = w.bind(1, T::STRING);
        let body = w.call("LENGTH_STR", T::INT, &[other]);
        let once = w.instr("LET", 0, T::INT, &[value, body], &[]);
        let column = w.column(1, T::INT);
        w.call("CASE", T::INT, &[condition, once, column])
    };
    let (left, right) = (choice(&mut w), choice(&mut w));
    let root = w.call("ADD_INT", T::INT, &[left, right]);
    w.root(root);
    let mut s = slotted(&w, &tas);
    s.bind_value(0, Some(&utf16("ab")));
    s.bind_value(1, Some(&utf16("abc")));
    s.open().unwrap();
    for _ in 0..2 {
        // SAFETY: the columns outlive the evaluation.
        unsafe { s.evaluate_own(&columns, 2, Options::default()) }.unwrap();
        assert_eq!(values::<i32>(&s.outputs()[0], 2), [6, 16]);
    }
}

/// The bytes that a row of the sum of `terms` terms takes, each of which adds the values
/// before it in the program: to its left with `is_deep`, or else to both sides.
fn row_bytes(terms: usize, is_deep: bool) -> usize {
    fn sum(w: &mut Writer, terms: usize, is_deep: bool) -> u16 {
        if terms == 1 {
            return w.column(0, SqlType::LONG);
        }
        let right = if is_deep { 1 } else { terms / 2 };
        let args = [sum(w, terms - right, is_deep), sum(w, right, is_deep)];
        w.call("ADD_LONG", SqlType::LONG, &args)
    }
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let root = sum(&mut w, terms, is_deep);
    w.root(root);
    parse(&w, &tas).unwrap().layout().row_bytes
}

/// A long expression computes in as few registers as its shape needs. The columns lend
/// their values, and the root writes its output.
#[test]
fn instructions_share_registers() {
    assert_eq!(row_bytes(2, true), 0);
    assert_eq!(row_bytes(3, true), 8);
    // a sum writes its own value while it reads that to its left
    assert_eq!(row_bytes(200, true), 2 * 8);
    // a sum of 2^n columns has n + 1 of them: on each level below it, the value to the
    // left waits, and the last sum reads two and writes a third
    assert_eq!(row_bytes(4, false), 2 * 8);
    assert_eq!(row_bytes(8, false), 4 * 8);
    assert_eq!(row_bytes(256, false), 9 * 8);
}

/// A state takes the memory of its registers with the first batch, for the rows of that
/// batch, and other memory only for a batch of more rows.
#[test]
fn registers_take_the_memory_of_the_rows() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let mut sum = w.column(0, SqlType::LONG);
    for _ in 0..50 {
        let one = w.long(1);
        sum = w.call("ADD_LONG", SqlType::LONG, &[sum, one]);
    }
    let zero = w.long(0);
    let root = w.call("EQ_LONG", SqlType::BOOLEAN, &[sum, zero]);
    w.root(root);
    let program = shared(parse(&w, &tas).unwrap(), &tas);
    let query = TestAllocatorState::new();
    let mut s = State::new(Arc::clone(&program), Tier::detect(), query.allocator()).unwrap();
    s.open().unwrap();
    let keys = vec![-50i64; 2048];
    let columns = [fixed(SqlType::LONG, &keys)];
    let mut registers = |rows: usize| {
        let options = Options::default();
        let before = query.malloc_count();
        // SAFETY: the columns outlive the evaluation.
        let kept = unsafe { s.filter(&columns, rows, options.share, 0, None, &mut vec![0; rows]) };
        assert_eq!(kept.unwrap(), rows);
        (query.rss_mem_used(), query.malloc_count() > before)
    };
    // two registers of 8 bytes, the BOOLEAN and the two that merge conjuncts
    let row_bytes: usize = 2 * 8 + 1 + 2;
    let few = (8 * row_bytes).next_multiple_of(64);
    let (first, is_taken) = registers(1);
    assert!(is_taken && first >= few);
    // what the state takes for its instructions, whatever the rows
    let fixed = first - few;
    assert_eq!(registers(8), (first, false));
    assert_eq!(registers(100), (fixed + 128 * row_bytes, true));
    assert_eq!(registers(2048), (fixed + 2048 * row_bytes, true));
    assert_eq!(registers(5), (fixed + 2048 * row_bytes, false));
    // the caller may keep that memory, which does not grow with the values
    assert_eq!(s.variable_bytes(), 0);
    s.renew(&mut Excess::new(0));
    assert_eq!(query.rss_mem_used(), fixed + 2048 * row_bytes);
    s.renew(&mut Excess::new(1));
    assert!(query.rss_mem_used() <= fixed);
}

/// OOM during `Registers::open_columns`, `Registers::reserve`, or `Registers::begin_ahead`
/// must clear vector room pointers before freeing the old block so subsequent reuse (with or
/// without `qdb_expr_renew_state`) on a smaller batch cannot write into freed memory.
#[test]
fn oom_during_register_block_grow_leaves_no_dangling_rooms() {
    use crate::kernel::error::KernelErrorKind;
    use crate::kernel::expr::ffi::qdb_expr_renew_state;

    // 1. OOM inside `Registers::open_columns`: mix a lending column (col 0) with a non-lending
    //    column (col 1, `identity_step = 2`) so growing `columns` mid-batch must preserve col 0's
    //    borrowed values while clearing every `Room::Column` room pointer before freeing.
    {
        let tas = TestAllocatorState::new();
        let mut w = Writer::default();
        let col0 = w.column(0, SqlType::LONG);
        let col1 = w.column(1, SqlType::LONG);
        let sum = w.call("ADD_LONG", SqlType::LONG, &[col0, col1]);
        w.root(sum);
        let program = shared(parse(&w, &tas).unwrap(), &tas);
        assert_eq!(program.layout().row_bytes, 0);

        let query = TestAllocatorState::new().with_memory_tracker();
        let mut s = State::new(Arc::clone(&program), Tier::detect(), query.allocator()).unwrap();
        s.open().unwrap();

        let longs: Vec<i64> = (0..10_000i64).collect();
        let columns = [
            fixed(SqlType::LONG, &longs),
            ColumnDesc { identity_step: 2, ..fixed(SqlType::LONG, &longs) },
        ];

        // Warm up the columns block for 64 rows: col 0 lends, then col 1 triggers `open_columns`.
        // SAFETY: `columns` outlives evaluation.
        unsafe { s.evaluate(&columns, 64) }.unwrap();
        let expected_64: Vec<i64> = (0..64i64).map(|r| r + r * 2).collect();
        assert_eq!(values::<i64>(&s.outputs()[0], 64), expected_64);

        // Tight limit: big enough for output buffer, too small for growing `columns` to 4096 rows
        // (4096 * 8 = 32_768 bytes) + output (32_768 bytes). Use external `Values` pre-allocated on
        // a separate allocator so only `Registers::open_columns` allocates from `query`.
        let out_tas = TestAllocatorState::new();
        let mut ext_values = crate::kernel::expr::output::Values::new(&out_tas.allocator());

        query.set_tracker_limit(query.tracker_used() + 256);
        let err = unsafe { s.evaluate_into(&mut ext_values, &columns, 4_096, Options::default()) }
            .unwrap_err();
        assert!(
            matches!(err.kind(), KernelErrorKind::OutOfMemory(_)),
            "{err:?}"
        );

        // Lift limit and directly reuse on a smaller batch (32 <= 64): must reallocate cleanly.
        query.set_tracker_limit(usize::MAX);
        unsafe { s.evaluate_into(&mut ext_values, &columns, 32, Options::default()) }.unwrap();
        let expected_32: Vec<i64> = (0..32i64).map(|r| r + r * 2).collect();
        assert_eq!(values::<i64>(&ext_values.outputs()[0], 32), expected_32);

        // Trigger OOM again, call `qdb_expr_renew_state` with both excess=0 and large excess,
        // then reuse on an even smaller batch (16 <= 32).
        for excess in [0i64, 1_000_000] {
            query.set_tracker_limit(query.tracker_used() + 256);
            let err =
                unsafe { s.evaluate_into(&mut ext_values, &columns, 4_096, Options::default()) }
                    .unwrap_err();
            assert!(
                matches!(err.kind(), KernelErrorKind::OutOfMemory(_)),
                "{err:?}"
            );
            query.set_tracker_limit(usize::MAX);
            assert_eq!(qdb_expr_renew_state(&raw mut s, excess), 0);
            s.open().unwrap();
            unsafe { s.evaluate_into(&mut ext_values, &columns, 16, Options::default()) }.unwrap();
            let expected_16: Vec<i64> = (0..16i64).map(|r| r + r * 2).collect();
            assert_eq!(values::<i64>(&ext_values.outputs()[0], 16), expected_16);
        }
        drop(s);
        assert_eq!(query.rss_mem_used(), 0);
    }

    // 2. OOM inside `Registers::reserve`: expression needing batch registers (`row_bytes > 0`).
    {
        let tas = TestAllocatorState::new();
        let mut w = Writer::default();
        let a = w.column(0, SqlType::LONG);
        let b = w.column(0, SqlType::LONG);
        let s1 = w.call("ADD_LONG", SqlType::LONG, &[a, b]);
        let c = w.column(0, SqlType::LONG);
        let d = w.column(0, SqlType::LONG);
        let s2 = w.call("ADD_LONG", SqlType::LONG, &[c, d]);
        let root = w.call("ADD_LONG", SqlType::LONG, &[s1, s2]);
        w.root(root);
        let program = shared(parse(&w, &tas).unwrap(), &tas);
        assert!(program.layout().row_bytes > 0);

        let query = TestAllocatorState::new().with_memory_tracker();
        let mut s = State::new(Arc::clone(&program), Tier::detect(), query.allocator()).unwrap();
        s.open().unwrap();

        let out_tas = TestAllocatorState::new();
        let mut ext_values = crate::kernel::expr::output::Values::new(&out_tas.allocator());
        let longs: Vec<i64> = (0..4_096i64).collect();
        let columns = [fixed(SqlType::LONG, &longs)];

        // Warm up batch block for 64 rows.
        unsafe { s.evaluate_into(&mut ext_values, &columns, 64, Options::default()) }.unwrap();
        let expected_64: Vec<i64> = (0..64i64).map(|r| r * 4).collect();
        assert_eq!(values::<i64>(&ext_values.outputs()[0], 64), expected_64);

        for excess in [None, Some(0i64), Some(1_000_000)] {
            query.set_tracker_limit(query.tracker_used() + 256);
            let err =
                unsafe { s.evaluate_into(&mut ext_values, &columns, 4_096, Options::default()) }
                    .unwrap_err();
            assert!(
                matches!(err.kind(), KernelErrorKind::OutOfMemory(_)),
                "{err:?}"
            );
            query.set_tracker_limit(usize::MAX);
            if let Some(excess) = excess {
                assert_eq!(qdb_expr_renew_state(&raw mut s, excess), 0);
                s.open().unwrap();
            }
            unsafe { s.evaluate_into(&mut ext_values, &columns, 16, Options::default()) }.unwrap();
            let expected_16: Vec<i64> = (0..16i64).map(|r| r * 4).collect();
            assert_eq!(values::<i64>(&ext_values.outputs()[0], 16), expected_16);
        }
        drop(s);
        assert_eq!(query.rss_mem_used(), 0);
    }

    // 3. OOM inside `Registers::begin_ahead`: execution-held expression needing `ahead` registers.
    {
        let mut w = Writer::default();
        let b0 = w.bind(0, SqlType::LONG);
        let b1 = w.bind(1, SqlType::LONG);
        let s1 = w.call("ADD_LONG", SqlType::LONG, &[b0, b1]);
        let b2 = w.bind(0, SqlType::LONG);
        let one = w.long(1);
        let s2 = w.call("ADD_LONG", SqlType::LONG, &[b2, one]);
        let held = w.call("ADD_LONG", SqlType::LONG, &[s1, s2]);
        let col = w.column(0, SqlType::LONG);
        let root = w.call("ADD_LONG", SqlType::LONG, &[col, held]);
        w.root(root);

        let query = TestAllocatorState::new().with_memory_tracker();
        let mut s = slotted(&w, &query);
        let v0 = 10i64.to_le_bytes();
        let v1 = 20i64.to_le_bytes();
        s.bind_value(0, Some(&v0));
        s.bind_value(1, Some(&v1));
        s.open().unwrap();

        let longs = [1i64, 2, 3, 4];
        let columns = [fixed(SqlType::LONG, &longs)];
        let out_tas = TestAllocatorState::new();
        let mut ext_values = crate::kernel::expr::output::Values::new(&out_tas.allocator());

        // Limit memory below one 64-byte register line so `begin_ahead` OOMs when `hold()` runs.
        query.set_tracker_limit(query.tracker_used() + 16);
        let err = unsafe { s.evaluate_into(&mut ext_values, &columns, 4, Options::default()) }
            .unwrap_err();
        assert!(
            matches!(err.kind(), KernelErrorKind::OutOfMemory(_)),
            "{err:?}"
        );

        // Renew via FFI and re-evaluate after lifting the limit.
        query.set_tracker_limit(usize::MAX);
        assert_eq!(qdb_expr_renew_state(&raw mut *s, 0), 0);
        s.bind_value(0, Some(&v0));
        s.bind_value(1, Some(&v1));
        s.open().unwrap();
        unsafe { s.evaluate_into(&mut ext_values, &columns, 4, Options::default()) }.unwrap();
        // held = (10 + 20) + (10 + 1) = 41
        assert_eq!(values::<i64>(&ext_values.outputs()[0], 4), [42, 43, 44, 45]);
        drop(ext_values);
        drop(s);
        assert_eq!(query.rss_mem_used(), 0);
    }
}

/// A 32-level nested `LET`/`REF` DAG feeding a `VARCHAR` `COALESCE`/`CASE` output must parse
/// in linear time in `Program::assign_arenas` rather than traversing `2^32` paths.
#[test]
fn assign_arenas_is_linear_on_deep_nested_let_ref_dags() {
    use crate::kernel::expr::arena::Texts;
    let tas = TestAllocatorState::new();
    let texts = Column::varchar(&[Some(b"hi".to_vec()), Some(b"questdb".to_vec()), None]);
    let flags = [1u8, 0, 1];
    let columns = [texts.desc(), fixed(SqlType::BOOLEAN, &flags)];

    for use_case in [false, true] {
        let mut w = Writer::default();
        let col = w.column(0, SqlType::VARCHAR);
        let suffix = w.constant(SqlType::STRING, &utf16("!"));
        let joined = w.call("CONCAT", SqlType::STRING, &[col, suffix]);
        let mut prev = w.call("CAST", SqlType::VARCHAR, &[joined]);
        for _ in 0..32 {
            let r1 = w.instr("REF", 0, SqlType::VARCHAR, &[prev], &[]);
            let r2 = w.instr("REF", 0, SqlType::VARCHAR, &[prev], &[]);
            let body = if use_case {
                let cond = w.column(1, SqlType::BOOLEAN);
                w.call("CASE", SqlType::VARCHAR, &[cond, r1, r2])
            } else {
                w.call("COALESCE", SqlType::VARCHAR, &[r1, r2])
            };
            prev = w.instr("LET", 0, SqlType::VARCHAR, &[prev, body], &[]);
        }
        w.root(prev);

        let program = parse(&w, &tas).unwrap();
        let root_arena = program.outputs()[0].arena;
        assert_eq!(root_arena, Texts::OUTPUTS);
        assert_eq!(
            program.instr(program.roots()[0] as usize).unwrap().arena,
            root_arena
        );

        let mut s = state(&w, &tas);
        s.open().unwrap();
        // SAFETY: `columns` outlives evaluation.
        unsafe { s.evaluate(&columns, 3) }.unwrap();
        assert_eq!(
            read(&s.outputs()[0], 3),
            vec![
                Some(b"hi!".to_vec()),
                Some(b"questdb!".to_vec()),
                Some(b"!".to_vec()),
            ]
        );
    }
}

/// A keyed `Op::Let` variable-width root already takes its register in `Planner::take` and
/// must not allocate a second duplicate register in `Planner::plan_batch`.
#[test]
fn keyed_let_variable_root_does_not_duplicate_register() {
    use crate::kernel::expr::registers::Room;
    let tas = TestAllocatorState::new();
    let dictionary = Dictionary::new(&SYMBOL_TEXTS.map(str::to_string), 1);
    let mut w = Writer::default();
    let sym = w.column(0, SqlType::SYMBOL);
    let val = w.call("CAST", SqlType::STRING, &[sym]);
    let r1 = w.instr("REF", 0, SqlType::STRING, &[val], &[]);
    let r2 = w.instr("REF", 0, SqlType::STRING, &[val], &[]);
    let body = w.call("CONCAT", SqlType::STRING, &[r1, r2]);
    let root = w.instr("LET", 0, SqlType::STRING, &[val, body], &[]);
    w.root(root);

    let program = parse(&w, &tas).unwrap();
    let root_instr = program.instr(program.roots()[0] as usize).unwrap();
    let val_instr = program.instr(val as usize).unwrap();
    assert!(matches!(root_instr.op, Op::Let));
    assert!(root_instr.site.is_some());
    assert!(matches!(root_instr.room, Room::Register(_)));
    // Without the `Room::None` guard, `plan_batch` overwrote `root`'s register with `val`'s
    // freed slot and leaked the original register.
    assert_ne!(root_instr.room, val_instr.room);
    assert_eq!(program.layout().row_bytes, 3 * 16);

    let keys = [1i32, 2, -1];
    let columns = [dictionary.column(&keys)];
    let mut s = state(&w, &tas);
    s.open().unwrap();
    // SAFETY: `columns` outlives evaluation.
    unsafe { s.evaluate(&columns, 3) }.unwrap();
    assert_eq!(
        read(&s.outputs()[0], 3),
        vec![Some(utf16("aa")), Some(utf16("bcbc")), Some(utf16("")),]
    );
}
