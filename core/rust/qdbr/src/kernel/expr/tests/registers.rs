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

fn dict_varchar_aux(entries: &[Option<&[u8]>]) -> Vec<[u64; 2]> {
    use crate::kernel::expr::input::{VARCHAR_ASCII, VARCHAR_NULL};
    entries
        .iter()
        .map(|entry| match entry {
            None => [VARCHAR_NULL, 0],
            Some(bytes) => {
                let ascii = if bytes.is_ascii() { VARCHAR_ASCII } else { 0 };
                [((bytes.len() as u64) << 4) | ascii, bytes.as_ptr() as u64]
            }
        })
        .collect()
}

fn dict_varchar_desc(
    codes: &[i32],
    aux: &[[u64; 2]],
    dict_id: u64,
    identity_step: i32,
) -> ColumnDesc {
    ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::VARCHAR.code(),
        data: codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(codes) as u64,
        aux: aux.as_ptr() as u64,
        aux_size: std::mem::size_of_val(aux) as u64,
        identity_step,
        symbols: dict_id,
        ..ColumnDesc::default()
    }
}

fn dict_fixed_desc<T: Copy>(
    ty: SqlType,
    codes: &[i32],
    dict_vals: &[T],
    dict_id: u64,
    identity_step: i32,
) -> ColumnDesc {
    ColumnDesc {
        layout: layout::DICT,
        ty: ty.code(),
        data: codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(codes) as u64,
        aux: dict_vals.as_ptr() as u64,
        aux_size: std::mem::size_of_val(dict_vals) as u64,
        identity_step,
        symbols: dict_id,
        ..ColumnDesc::default()
    }
}

/// Exact IR reproduction of the QueryFuzzTest WHERE filter:
/// `c5 >= CASE length('UDWMU'::VARCHAR) WHEN <when_val> THEN CASE null WHEN -1 THEN NULL::VARCHAR ELSE c6 END END OR ts >= ts`
/// where `c6` is a Parquet dictionary-encoded (`layout::DICT`) VARCHAR column.
///
/// The outer `SWITCH` over a non-column key lowers to `Op::Let` with `Room::None`. Hoisting it
/// as a `DictSite` built the table cleanly (via `Op::Let` aliasing) and then failed on read with
/// `no room for 1 values of 16 bytes [room=0]`.
#[test]
fn dict_let_case_filter_matches_fuzz_query() {
    use crate::kernel::expr::registers::Room;
    let tas = TestAllocatorState::new();
    let c5_col = Column::varchar(&[
        Some(b"b".to_vec()),
        Some(b"a".to_vec()),
        None,
        Some(b"z".to_vec()),
    ]);
    let ts_vals = [10i64, 20, LONG_NULL, 40];
    let dict_entries = [Some(b"a".as_slice()), Some(b"m"), None];
    let aux = dict_varchar_aux(&dict_entries);
    let codes_run = [0i32, 1, 2, -1];
    let codes_shared = [1i32];

    for (when_val, rhs_is_ts_self) in [(-1i32, true), (5, true), (-1, false), (5, false)] {
        let mut w = Writer::default();
        let c5 = w.column(0, SqlType::VARCHAR);
        let lit = w.constant(SqlType::VARCHAR, b"UDWMU");
        let len = w.call("LENGTH_VARCHAR", SqlType::INT, &[lit]);
        let r = w.instr("REF", 0, SqlType::INT, &[len], &[]);
        let when_k = w.int(when_val);
        let sw = w.call("SWITCH_KEY", SqlType::INT, &[r, when_k]);
        let neg1 = w.int(-1);
        let null_v = w.null(SqlType::VARCHAR);
        let c6 = w.column(1, SqlType::VARCHAR);
        let inner_choose = w.instr("CHOOSE", 0, SqlType::VARCHAR, &[neg1, null_v, c6], &[1]);
        let outer_choose = w.instr("CHOOSE", 0, SqlType::VARCHAR, &[sw, inner_choose], &[0]);
        let let_expr = w.instr("LET", 0, SqlType::VARCHAR, &[len, outer_choose], &[]);
        let cmp = w.call_flags(
            "LT_VARCHAR",
            flags::NEGATED,
            SqlType::BOOLEAN,
            &[c5, let_expr],
        );
        let ts1 = w.column(2, SqlType::TIMESTAMP_MICRO);
        let ts_rhs = if rhs_is_ts_self {
            w.column(2, SqlType::TIMESTAMP_MICRO)
        } else {
            w.constant(SqlType::TIMESTAMP_MICRO, &30i64.to_le_bytes())
        };
        let ts_ge = w.call_flags(
            "LT_TIMESTAMP",
            flags::NEGATED,
            SqlType::BOOLEAN,
            &[ts1, ts_rhs],
        );
        let root = w.call("OR", SqlType::BOOLEAN, &[cmp, ts_ge]);
        w.root(root);

        let program = parse(&w, &tas).unwrap();
        let let_instr = program.instr(let_expr as usize).unwrap();
        assert!(matches!(let_instr.op, Op::Let));
        assert_eq!(let_instr.room, Room::None);

        // QuestDB VARCHAR `>=` (negated `Utf8s.lessThan`): NULL >= NULL is true, non-NULL >= NULL
        // and NULL >= non-NULL are false; TIMESTAMP `>=` (negated `less_than_long`): `ts >= ts`
        // is true on every row (including `LONG_NULL`), while `ts >= 30` is true only on row 3.
        let (exp_shared_1, exp_shared_4, exp_run_1, exp_run_4) = if rhs_is_ts_self {
            (
                vec![0u32],
                vec![0u32, 1, 2, 3],
                vec![0u32],
                vec![0u32, 1, 2, 3],
            )
        } else if when_val == -1 {
            // `let_expr` is NULL on every row: row 2 (`NULL >= NULL`) and row 3 (`40 >= 30`).
            (vec![], vec![2u32, 3], vec![], vec![2u32, 3])
        } else {
            // `let_expr` is `c6`:
            // - shared `"m"`: `"b">="m"` F, `"a">="m"` F, `NULL>="m"` F, `"z">="m"` T
            // - run `["a", "m", NULL, NULL]`: `"b">="a"` T, `"a">="m"` F, `NULL>=NULL` T, row 3 T
            (vec![], vec![3u32], vec![0u32], vec![0u32, 2, 3])
        };

        // 1. Shared mapping (`identity_step == 0`) triggers `out.set_scalar` (`rows = 1`).
        // 2. Single-row run (`rows = 1`) triggers `out.dense(1)`.
        // 3. Multi-row run (`rows = 4`) triggers `out.dense(4)`.
        for (desc_c6, rows, expected_filter) in [
            (
                dict_varchar_desc(&codes_shared, &aux, 101, 0),
                1usize,
                exp_shared_1,
            ),
            (
                dict_varchar_desc(&codes_shared, &aux, 102, 0),
                4usize,
                exp_shared_4,
            ),
            (
                dict_varchar_desc(&codes_run, &aux, 103, 1),
                1usize,
                exp_run_1,
            ),
            (
                dict_varchar_desc(&codes_run, &aux, 104, 1),
                4usize,
                exp_run_4,
            ),
        ] {
            let columns = [
                c5_col.desc(),
                desc_c6,
                fixed(SqlType::TIMESTAMP_MICRO, &ts_vals),
            ];
            let mut s = state(&w, &tas);
            s.open().unwrap();
            let mut out_rows = vec![0u32; rows];
            // SAFETY: `columns` outlives the filter call.
            let kept = unsafe { s.filter(&columns, rows, 0, 0, None, &mut out_rows) }.unwrap();
            assert_eq!(
                &out_rows[..kept],
                expected_filter.as_slice(),
                "when_val={when_val} rows={rows}"
            );

            // Also check `State::evaluate` directly on the boolean root.
            // SAFETY: `columns` outlives evaluation.
            unsafe { s.evaluate(&columns, rows) }.unwrap();
            let got = values::<u8>(&s.outputs()[0], rows);
            let mut expected_bools = vec![0u8; rows];
            for &r in &expected_filter {
                expected_bools[r as usize] = 1;
            }
            assert_eq!(got, expected_bools.as_slice());
        }
    }
}

/// Non-root and filter-root `Op::Let` instructions with `Room::None` over a single `layout::DICT`
/// column across 1-, 4-, 8-, 16-, and 32-byte types, nested `LET`, `COALESCE`, `CASE`, `CHOOSE`,
/// plus a variable-width `Op::Let` root that does own a `Room::Register`.
#[test]
fn dict_let_across_types_widths_and_control_flow() {
    use crate::kernel::expr::types::null_of;
    let tas = TestAllocatorState::new();

    // 1. 1-byte BOOLEAN filter-root `Op::Let`: `WHERE CASE length('UDWMU') WHEN 5 THEN c0 = 'a' END`
    {
        let entries = [Some(b"a".as_slice()), Some(b"b"), None];
        let aux = dict_varchar_aux(&entries);
        let codes = [0i32, 1, 2, -1];
        for (when_val, expected_rows) in [(-1i32, vec![]), (5, vec![0u32])] {
            let mut w = Writer::default();
            let lit = w.constant(SqlType::VARCHAR, b"UDWMU");
            let len = w.call("LENGTH_VARCHAR", SqlType::INT, &[lit]);
            let r = w.instr("REF", 0, SqlType::INT, &[len], &[]);
            let wk = w.int(when_val);
            let sw = w.call("SWITCH_KEY", SqlType::INT, &[r, wk]);
            let c0 = w.column(0, SqlType::VARCHAR);
            let a_lit = w.constant(SqlType::VARCHAR, b"a");
            let eq = w.call("EQ_VARCHAR", SqlType::BOOLEAN, &[c0, a_lit]);
            let body = w.instr("CHOOSE", 0, SqlType::BOOLEAN, &[sw, eq], &[0]);
            let root = w.instr("LET", 0, SqlType::BOOLEAN, &[len, body], &[]);
            w.root(root);

            let cols = [dict_varchar_desc(&codes, &aux, 201, 1)];
            let mut s = state(&w, &tas);
            s.open().unwrap();
            let mut out = vec![0u32; codes.len()];
            // SAFETY: `cols` outlives filter.
            let n = unsafe { s.filter(&cols, codes.len(), 0, 0, None, &mut out) }.unwrap();
            assert_eq!(&out[..n], expected_rows.as_slice(), "bool when={when_val}");
        }
    }

    // 2. 4-byte INT & 8-byte LONG non-root `Op::Let` with nested `LET` and `COALESCE`.
    {
        let c0_vals = [10i32, 20, 30, INT_NULL];
        let dict_i = [10i32, 99];
        let codes = [0i32, 1, -1, 0];

        let mut w = Writer::default();
        let c0 = w.column(0, SqlType::INT);
        let v1 = w.int(5);
        let r1 = w.instr("REF", 0, SqlType::INT, &[v1], &[]);
        let k1 = w.int(5);
        let sw1 = w.call("SWITCH_KEY", SqlType::INT, &[r1, k1]);
        // Nested LET inside the arm
        let v2 = w.int(7);
        let r2 = w.instr("REF", 0, SqlType::INT, &[v2], &[]);
        let k2 = w.int(7);
        let sw2 = w.call("SWITCH_KEY", SqlType::INT, &[r2, k2]);
        let c1 = w.column(1, SqlType::INT);
        let fallback = w.int(30);
        let coal = w.call("COALESCE", SqlType::INT, &[c1, fallback]);
        let inner_body = w.instr("CHOOSE", 0, SqlType::INT, &[sw2, coal], &[0]);
        let inner_let = w.instr("LET", 0, SqlType::INT, &[v2, inner_body], &[]);
        let outer_body = w.instr("CHOOSE", 0, SqlType::INT, &[sw1, inner_let], &[0]);
        let outer_let = w.instr("LET", 0, SqlType::INT, &[v1, outer_body], &[]);
        let root = w.call("EQ_INT", SqlType::BOOLEAN, &[c0, outer_let]);
        w.root(root);

        let cols = [
            fixed(SqlType::INT, &c0_vals),
            dict_fixed_desc(SqlType::INT, &codes, &dict_i, 202, 1),
        ];
        let mut s = state(&w, &tas);
        s.open().unwrap();
        let mut out = vec![0u32; 4];
        // row 0: 10 == 10 (true), row 1: 20 == 99 (false), row 2: 30 == 30 (true), row 3: NULL == 10 (false)
        // SAFETY: `cols` outlives filter.
        let n = unsafe { s.filter(&cols, 4, 0, 0, None, &mut out) }.unwrap();
        assert_eq!(&out[..n], &[0u32, 2]);
    }

    // 3. 8-byte LONG non-root `Op::Let` with shared dict mapping (`rows = 1` scalar path).
    {
        let c0_vals = [100i64, 200];
        let dict_l = [100i64, 300];
        let codes_shared = [0i32];

        let mut w = Writer::default();
        let c0 = w.column(0, SqlType::LONG);
        let v = w.int(5);
        let r = w.instr("REF", 0, SqlType::INT, &[v], &[]);
        let k = w.int(5);
        let sw = w.call("SWITCH_KEY", SqlType::INT, &[r, k]);
        let c1 = w.column(1, SqlType::LONG);
        let body = w.instr("CHOOSE", 0, SqlType::LONG, &[sw, c1], &[0]);
        let let_e = w.instr("LET", 0, SqlType::LONG, &[v, body], &[]);
        let root = w.call("EQ_LONG", SqlType::BOOLEAN, &[c0, let_e]);
        w.root(root);

        let cols = [
            fixed(SqlType::LONG, &c0_vals),
            dict_fixed_desc(SqlType::LONG, &codes_shared, &dict_l, 203, 0),
        ];
        let mut s = state(&w, &tas);
        s.open().unwrap();
        let mut out = vec![0u32; 2];
        // SAFETY: `cols` outlives filter.
        let n = unsafe { s.filter(&cols, 2, 0, 0, None, &mut out) }.unwrap();
        assert_eq!(&out[..n], &[0u32]);
    }

    // 4. 16-byte STRING, 16-byte non-compactable DECIMAL128, and 32-byte LONG256 / DECIMAL256.
    {
        // 4a. STRING (16 bytes)
        let c0_col = Column::strings(&[Some(utf16("AA")), Some(utf16("BB")), None]);
        let entries = [Some(b"aa".as_slice()), Some(b"cc")];
        let aux = dict_varchar_aux(&entries);
        let codes = [0i32, 1, -1];
        let mut w = Writer::default();
        let c0 = w.column(0, SqlType::STRING);
        let v = w.int(5);
        let r = w.instr("REF", 0, SqlType::INT, &[v], &[]);
        let k = w.int(5);
        let sw = w.call("SWITCH_KEY", SqlType::INT, &[r, k]);
        let c1 = w.column(1, SqlType::VARCHAR);
        let up = w.call("UPPER", SqlType::STRING, &[c1]);
        let body = w.instr("CHOOSE", 0, SqlType::STRING, &[sw, up], &[0]);
        let let_e = w.instr("LET", 0, SqlType::STRING, &[v, body], &[]);
        let root = w.call("EQ_STR", SqlType::BOOLEAN, &[c0, let_e]);
        w.root(root);

        let cols = [c0_col.desc(), dict_varchar_desc(&codes, &aux, 204, 1)];
        let mut s = state(&w, &tas);
        s.open().unwrap();
        let mut out = vec![0u32; 3];
        // row 0: "AA"=="AA" (true), row 1: "BB"=="CC" (false), row 2: NULL==NULL (true in QuestDB)
        // SAFETY: `cols` outlives filter.
        let n = unsafe { s.filter(&cols, 3, 0, 0, None, &mut out) }.unwrap();
        assert_eq!(&out[..n], &[0u32, 2]);
    }
    {
        // 4b. Non-compactable DECIMAL128 (16 bytes) and DECIMAL256 (32 bytes):
        // reading the LET through a non-compact root disables `is_compactable` so `dict_sites`
        // visits the LET.
        let dec128 = SqlType::decimal(20, 2);
        let dec256 = SqlType::decimal(40, 2);
        let one128: [u64; 2] = [0u64, 100u64];
        let two128: [u64; 2] = [0u64, 200u64];
        let dict128 = [one128, two128];
        let codes = [0i32, 1, -1];
        let mut w = Writer::default();
        let v = w.int(5);
        let r = w.instr("REF", 0, SqlType::INT, &[v], &[]);
        let k = w.int(5);
        let sw = w.call("SWITCH_KEY", SqlType::INT, &[r, k]);
        let c0 = w.column(0, dec128);
        let body = w.instr("CHOOSE", 0, dec128, &[sw, c0], &[0]);
        let let_e = w.instr("LET", 0, dec128, &[v, body], &[]);
        // Cast to VARCHAR so the LET is not compactable and not a root.
        let root = w.call("CAST", SqlType::VARCHAR, &[let_e]);
        w.root(root);

        let cols = [dict_fixed_desc(dec128, &codes, &dict128, 205, 1)];
        let mut s = state(&w, &tas);
        s.open().unwrap();
        // SAFETY: `cols` outlives evaluation.
        unsafe { s.evaluate(&cols, 3) }.unwrap();
        assert_eq!(
            read(&s.outputs()[0], 3),
            vec![Some(b"1.00".to_vec()), Some(b"2.00".to_vec()), None]
        );

        // Same for 32-byte DECIMAL256
        let one256: [u64; 4] = [0, 0, 0, 123];
        let dict256 = [one256];
        let codes256 = [0i32, -1];
        let mut w2 = Writer::default();
        let v = w2.int(5);
        let r = w2.instr("REF", 0, SqlType::INT, &[v], &[]);
        let k = w2.int(5);
        let sw = w2.call("SWITCH_KEY", SqlType::INT, &[r, k]);
        let c0 = w2.column(0, dec256);
        let body = w2.instr("CHOOSE", 0, dec256, &[sw, c0], &[0]);
        let let_e = w2.instr("LET", 0, dec256, &[v, body], &[]);
        let root = w2.call("CAST", SqlType::VARCHAR, &[let_e]);
        w2.root(root);

        let cols2 = [dict_fixed_desc(dec256, &codes256, &dict256, 206, 1)];
        let mut s2 = state(&w2, &tas);
        s2.open().unwrap();
        // SAFETY: `cols2` outlives evaluation.
        unsafe { s2.evaluate(&cols2, 2) }.unwrap();
        assert_eq!(
            read(&s2.outputs()[0], 2),
            vec![Some(b"1.23".to_vec()), None]
        );
    }
    {
        // 4c. 32-byte LONG256 non-root `Op::Let`.
        let null256 = null_of(SqlType::LONG256).unwrap();
        let null_words: [u64; 4] = std::array::from_fn(|i| {
            u64::from_le_bytes(null256[i * 8..(i + 1) * 8].try_into().unwrap())
        });
        let a256: [u64; 4] = [7, 0, 0, 0];
        let b256: [u64; 4] = [9, 0, 0, 0];
        let c0_vals = [a256, b256, null_words];
        let dict_vals = [a256, b256];
        let codes = [0i32, 0, -1];

        let mut w = Writer::default();
        let c0 = w.column(0, SqlType::LONG256);
        let v = w.int(5);
        let r = w.instr("REF", 0, SqlType::INT, &[v], &[]);
        let k = w.int(5);
        let sw = w.call("SWITCH_KEY", SqlType::INT, &[r, k]);
        let c1 = w.column(1, SqlType::LONG256);
        let body = w.instr("CHOOSE", 0, SqlType::LONG256, &[sw, c1], &[0]);
        let let_e = w.instr("LET", 0, SqlType::LONG256, &[v, body], &[]);
        let root = w.call("EQ_LONG256", SqlType::BOOLEAN, &[c0, let_e]);
        w.root(root);

        let cols = [
            fixed(SqlType::LONG256, &c0_vals),
            dict_fixed_desc(SqlType::LONG256, &codes, &dict_vals, 207, 1),
        ];
        let mut s = state(&w, &tas);
        s.open().unwrap();
        let mut out = vec![0u32; 3];
        // SAFETY: `cols` outlives filter.
        let n = unsafe { s.filter(&cols, 3, 0, 0, None, &mut out) }.unwrap();
        assert_eq!(&out[..n], &[0u32, 2]);
    }

    // 5. Variable-width `Op::Let` root (owns `Room::Register`): works cleanly as a `DictSite`.
    {
        let entries = [Some(b"hello".as_slice()), Some(b"world")];
        let aux = dict_varchar_aux(&entries);
        let codes = [0i32, 1, -1];
        for (when_val, expected) in [
            (-1i32, vec![None, None, None]),
            (
                5,
                vec![Some(b"hello".to_vec()), Some(b"world".to_vec()), None],
            ),
        ] {
            let mut w = Writer::default();
            let lit = w.constant(SqlType::VARCHAR, b"UDWMU");
            let len = w.call("LENGTH_VARCHAR", SqlType::INT, &[lit]);
            let r = w.instr("REF", 0, SqlType::INT, &[len], &[]);
            let wk = w.int(when_val);
            let sw = w.call("SWITCH_KEY", SqlType::INT, &[r, wk]);
            let c0 = w.column(0, SqlType::VARCHAR);
            let body = w.instr("CHOOSE", 0, SqlType::VARCHAR, &[sw, c0], &[0]);
            let root = w.instr("LET", 0, SqlType::VARCHAR, &[len, body], &[]);
            w.root(root);

            let cols = [dict_varchar_desc(&codes, &aux, 208, 1)];
            let mut s = state(&w, &tas);
            s.open().unwrap();
            // SAFETY: `cols` outlives evaluation.
            unsafe { s.evaluate(&cols, 3) }.unwrap();
            assert_eq!(read(&s.outputs()[0], 3), expected);
        }
    }
}

/// Fixed-width projection roots with `is_output == true` (`Room::None`) are not hoisted into
/// `dict_sites`; instead, `dict_sites` descends and caches eligible `Room::Register` subtrees.
#[test]
fn dict_sites_skip_fixed_width_output_root_and_cache_inner_child() {
    use crate::kernel::expr::registers::Room;
    let tas = TestAllocatorState::new();

    // Multi-root projection: root 0 is `upper(c0) = 'ALPHA'` (`is_output = true`, `Room::None`),
    // root 1 is `c1`. `dict_sites` must skip root 0 and hoist `upper(c0)` (`Room::Register`).
    let mut w = Writer::default();
    let c0 = w.column(0, SqlType::VARCHAR);
    let up = w.call("UPPER", SqlType::STRING, &[c0]);
    let alpha = w.constant(SqlType::STRING, &utf16("ALPHA"));
    let eq = w.call("EQ_STR", SqlType::BOOLEAN, &[up, alpha]);
    let c1 = w.column(1, SqlType::INT);
    w.root(eq);
    w.root(c1);

    let program = parse(&w, &tas).unwrap();
    assert!(program.instr(eq as usize).unwrap().is_output);
    assert_eq!(program.instr(eq as usize).unwrap().room, Room::None);
    assert!(matches!(
        program.instr(up as usize).unwrap().room,
        Room::Register(_)
    ));
    let sites = program.dict_sites().unwrap();
    assert_eq!(sites.len(), 1);
    assert_eq!(sites[0].instr, up);

    let entries = [Some(b"alpha".as_slice()), Some(b"beta")];
    let aux = dict_varchar_aux(&entries);
    let codes = [0i32, 1, -1, 0];
    let ints = [10i32, 20, 30, 40];
    let cols = [
        dict_varchar_desc(&codes, &aux, 301, 1),
        fixed(SqlType::INT, &ints),
    ];
    let mut s = state(&w, &tas);
    s.open().unwrap();
    // SAFETY: `cols` outlives evaluation.
    unsafe { s.evaluate(&cols, 4) }.unwrap();
    assert_eq!(values::<u8>(&s.outputs()[0], 4), &[1, 0, 0, 1]);
    assert_eq!(values::<i32>(&s.outputs()[1], 4), &[10, 20, 30, 40]);
}

/// `VARCHAR` outputs fed by an active `DictKeyTable` must copy text out of the table's arena into
/// `Values` even when `output::roots` classified the expression as `Place::Program` (constants) or
/// `Place::Batch`, so `Values` remains valid after `State` switches dictionaries, renews, or drops.
#[test]
fn dict_varchar_output_copies_out_of_state_arena() {
    use crate::kernel::expr::output::{Lifetime, Values};
    let tas = TestAllocatorState::new();
    let entries1 = [Some(b"a".as_slice()), Some(b"b")];
    let aux1 = dict_varchar_aux(&entries1);
    let codes1 = [0i32, 1, -1];
    let entries2 = [Some(b"x".as_slice()), Some(b"y")];
    let aux2 = dict_varchar_aux(&entries2);
    let codes2 = [0i32, 1, 0];

    // 1. Constant-only arms (`Place::Program`): `CASE WHEN c0 = 'a' THEN 'alpha' ELSE 'beta' END`
    {
        let mut w = Writer::default();
        let c0 = w.column(0, SqlType::VARCHAR);
        let lit_a = w.constant(SqlType::VARCHAR, b"a");
        let cond = w.call("EQ_VARCHAR", SqlType::BOOLEAN, &[c0, lit_a]);
        let alpha = w.constant(SqlType::VARCHAR, b"alpha_long_payload");
        let beta = w.constant(SqlType::VARCHAR, b"beta_long_payload");
        let root = w.call("CASE", SqlType::VARCHAR, &[cond, alpha, beta]);
        w.root(root);

        let mut kept_values = Values::new(&tas.allocator());
        {
            let mut s = state(&w, &tas);
            s.open().unwrap();
            let cols1 = [dict_varchar_desc(&codes1, &aux1, 401, 1)];
            let opts = Options { lifetime: Lifetime::Values, ..Options::default() };
            // SAFETY: `cols1` outlives evaluation.
            let done = unsafe { s.evaluate_into(&mut kept_values, &cols1, 3, opts) }.unwrap();
            assert_eq!(done, 3);
            // Switch to a different dictionary and renew+drop `State` while `kept_values` lives.
            let cols2 = [dict_varchar_desc(&codes2, &aux2, 402, 1)];
            // SAFETY: `cols2` outlives evaluation.
            unsafe { s.evaluate(&cols2, 3) }.unwrap();
            s.renew(&mut Excess::new(usize::MAX));
        }
        assert_eq!(
            read(&kept_values.outputs()[0], 3),
            vec![
                Some(b"alpha_long_payload".to_vec()),
                Some(b"beta_long_payload".to_vec()),
                Some(b"beta_long_payload".to_vec()),
            ]
        );
    }

    // 2. In-place VARCHAR slice (`LEFT`) over a `DictSite` with `Place::Program` arms.
    {
        let mut w = Writer::default();
        let c0 = w.column(0, SqlType::VARCHAR);
        let lit_a = w.constant(SqlType::VARCHAR, b"a");
        let cond = w.call("EQ_VARCHAR", SqlType::BOOLEAN, &[c0, lit_a]);
        let alpha = w.constant(SqlType::VARCHAR, b"alpha_long_payload");
        let beta = w.constant(SqlType::VARCHAR, b"beta_long_payload");
        let chosen = w.call("CASE", SqlType::VARCHAR, &[cond, alpha, beta]);
        let c1 = w.column(1, SqlType::INT);
        let root = w.call("LEFT", SqlType::VARCHAR, &[chosen, c1]);
        w.root(root);

        let lens = [5i32, 4, 2];
        let mut kept_values = Values::new(&tas.allocator());
        {
            let mut s = state(&w, &tas);
            s.open().unwrap();
            let cols1 = [
                dict_varchar_desc(&codes1, &aux1, 403, 1),
                fixed(SqlType::INT, &lens),
            ];
            let opts = Options { lifetime: Lifetime::Values, ..Options::default() };
            // SAFETY: `cols1` outlives evaluation.
            let done = unsafe { s.evaluate_into(&mut kept_values, &cols1, 3, opts) }.unwrap();
            assert_eq!(done, 3);
            s.renew(&mut Excess::new(usize::MAX));
        }
        assert_eq!(
            read(&kept_values.outputs()[0], 3),
            vec![
                Some(b"alpha".to_vec()),
                Some(b"beta".to_vec()),
                Some(b"be".to_vec()),
            ]
        );
    }

    // 3. `Place::Batch` arm (`CASE WHEN c0 = 'a' THEN c0 ELSE 'beta_long_payload' END`) under
    //    both `Lifetime::Batch` and `Lifetime::Values` must stay valid after `State` drops.
    for lifetime in [Lifetime::Batch, Lifetime::Values] {
        let mut w = Writer::default();
        let c0a = w.column(0, SqlType::VARCHAR);
        let lit_a = w.constant(SqlType::VARCHAR, b"a");
        let cond = w.call("EQ_VARCHAR", SqlType::BOOLEAN, &[c0a, lit_a]);
        let c0b = w.column(0, SqlType::VARCHAR);
        let beta = w.constant(SqlType::VARCHAR, b"beta_long_payload");
        let root = w.call("CASE", SqlType::VARCHAR, &[cond, c0b, beta]);
        w.root(root);

        let mut kept_values = Values::new(&tas.allocator());
        {
            let mut s = state(&w, &tas);
            s.open().unwrap();
            let cols1 = [dict_varchar_desc(&codes1, &aux1, 404, 1)];
            let opts = Options { lifetime, ..Options::default() };
            // SAFETY: `cols1` outlives evaluation.
            let done = unsafe { s.evaluate_into(&mut kept_values, &cols1, 3, opts) }.unwrap();
            assert_eq!(done, 3);
            s.renew(&mut Excess::new(usize::MAX));
        }
        assert_eq!(
            read(&kept_values.outputs()[0], 3),
            vec![
                Some(b"a".to_vec()),
                Some(b"beta_long_payload".to_vec()),
                Some(b"beta_long_payload".to_vec()),
            ]
        );
    }

    // 4. Variable-width `Op::Let` root (owns `Room::Register` and becomes a `DictSite`) returning
    //    constant `VARCHAR` arms (`Place::Program`).
    {
        let mut w = Writer::default();
        let lit = w.constant(SqlType::VARCHAR, b"UDWMU");
        let len = w.call("LENGTH_VARCHAR", SqlType::INT, &[lit]);
        let r = w.instr("REF", 0, SqlType::INT, &[len], &[]);
        let wk = w.int(5);
        let sw = w.call("SWITCH_KEY", SqlType::INT, &[r, wk]);
        let c0 = w.column(0, SqlType::VARCHAR);
        let lit_a = w.constant(SqlType::VARCHAR, b"a");
        let cond = w.call("EQ_VARCHAR", SqlType::BOOLEAN, &[c0, lit_a]);
        let alpha = w.constant(SqlType::VARCHAR, b"alpha_long_payload");
        let beta = w.constant(SqlType::VARCHAR, b"beta_long_payload");
        let arm = w.call("CASE", SqlType::VARCHAR, &[cond, alpha, beta]);
        let body = w.instr("CHOOSE", 0, SqlType::VARCHAR, &[sw, arm], &[0]);
        let root = w.instr("LET", 0, SqlType::VARCHAR, &[len, body], &[]);
        w.root(root);

        let mut kept_values = Values::new(&tas.allocator());
        {
            let mut s = state(&w, &tas);
            s.open().unwrap();
            let cols1 = [dict_varchar_desc(&codes1, &aux1, 405, 1)];
            let opts = Options { lifetime: Lifetime::Values, ..Options::default() };
            // SAFETY: `cols1` outlives evaluation.
            let done = unsafe { s.evaluate_into(&mut kept_values, &cols1, 3, opts) }.unwrap();
            assert_eq!(done, 3);
            s.renew(&mut Excess::new(usize::MAX));
        }
        assert_eq!(
            read(&kept_values.outputs()[0], 3),
            vec![
                Some(b"alpha_long_payload".to_vec()),
                Some(b"beta_long_payload".to_vec()),
                Some(b"beta_long_payload".to_vec()),
            ]
        );
    }
}

#[test]
fn closed_let_preserves_scope_for_prepared_setup_and_held_evaluation() {
    use crate::kernel::expr::registry::Scope;
    let tas = TestAllocatorState::new();

    // 1. `CASE :b0::INT WHEN -1 THEN '84.35.254.222' END != c0` (IPv4 comparison):
    //    The closed `Op::Let` depends only on a bind variable, so its scope is `Scope::Execution`
    //    and `EQ_IPV4`'s prepared address conversion succeeds across bind re-executions.
    {
        let mut w = Writer::default();
        let b0 = w.bind(0, SqlType::INT);
        let r = w.instr("REF", 0, SqlType::INT, &[b0], &[]);
        let when_k = w.int(-1);
        let sw = w.call("SWITCH_KEY", SqlType::INT, &[r, when_k]);
        let ip_str = w.constant(SqlType::STRING, &utf16("84.35.254.222"));
        let body = w.instr("CHOOSE", 0, SqlType::STRING, &[sw, ip_str], &[0]);
        let let_ip = w.instr("LET", 0, SqlType::STRING, &[b0, body], &[]);
        let c0 = w.column(0, SqlType::IPV4);
        let root = w.instr(
            "EQ_IPV4",
            flags::NEGATED,
            SqlType::BOOLEAN,
            &[let_ip, c0],
            &[SqlType::IPV4.code() as i64, SqlType::IPV4.code() as i64],
        );
        w.root(root);

        let ip_target = i32::from_be_bytes([84, 35, 254, 222]);
        let ip_other = i32::from_be_bytes([10, 0, 0, 1]);
        let cols = [fixed(SqlType::IPV4, &[ip_target, ip_other, 0])];

        let mut s = slotted(&w, &tas);
        // Bind = -1 -> target IP is 84.35.254.222; rows != target are ip_other and NULL (0).
        s.bind_value(0, Some(&(-1i32).to_le_bytes()));
        s.open().unwrap();
        let mut out = vec![0u32; 3];
        // SAFETY: `cols` outlives filter.
        let n = unsafe { s.filter(&cols, 3, 0, 0, None, &mut out) }.unwrap();
        assert_eq!(&out[..n], &[1u32, 2]);

        // Re-execute with bind = 0 -> CASE evaluates to NULL IPv4 (0); rows != NULL are non-nulls.
        s.bind_value(0, Some(&0i32.to_le_bytes()));
        s.open().unwrap();
        // SAFETY: `cols` outlives filter.
        let n = unsafe { s.filter(&cols, 3, 0, 0, None, &mut out) }.unwrap();
        assert_eq!(&out[..n], &[0u32, 1]);
    }

    // 2. Held `Op::Let` with computed non-failing bound value (`ADD_INT(:b0, 1)`) inside a
    //    `Scope::Row` expression: `mark_held` must hold both value and body so `hold()` computes
    //    value before body.
    {
        let mut w = Writer::default();
        let b0 = w.bind(0, SqlType::INT);
        let one = w.int(1);
        let val = w.call("ADD_INT", SqlType::INT, &[b0, one]);
        let r = w.instr("REF", 0, SqlType::INT, &[val], &[]);
        let when_k = w.int(10);
        let sw = w.call("SWITCH_KEY", SqlType::INT, &[r, when_k]);
        let hit = w.int(100);
        let miss = w.int(200);
        let body = w.instr("CHOOSE", 0, SqlType::INT, &[sw, hit, miss], &[1]);
        let let_e = w.instr("LET", 0, SqlType::INT, &[val, body], &[]);
        let c0 = w.column(0, SqlType::INT);
        let root = w.call("ADD_INT", SqlType::INT, &[let_e, c0]);
        w.root(root);

        let prog = parse(&w, &tas).unwrap();
        let let_instr = prog
            .instrs()
            .iter()
            .find(|i| matches!(i.op, Op::Let))
            .unwrap();
        assert_eq!(let_instr.scope, Scope::Execution);
        assert!(let_instr.is_held);

        let cols = [fixed(SqlType::INT, &[1i32, 2, 3])];
        let mut s = slotted(&w, &tas);
        s.bind_value(0, Some(&9i32.to_le_bytes()));
        s.open().unwrap();
        assert_eq!(evaluate::<i32>(&mut s, &cols, 3), vec![vec![101, 102, 103]]);

        s.bind_value(0, Some(&4i32.to_le_bytes()));
        s.open().unwrap();
        assert_eq!(evaluate::<i32>(&mut s, &cols, 3), vec![vec![201, 202, 203]]);
    }

    // 3. Nested `LET`s (inner `LET` referencing outer `REF` + inner `LET` aliasing outer `REF`)
    //    both hold cleanly and keep `Scope::Row` on the inner `LET` until the outer `LET` closes.
    {
        let mut w = Writer::default();
        let b0 = w.bind(0, SqlType::INT);
        let one = w.int(1);
        let v1 = w.call("ADD_INT", SqlType::INT, &[b0, one]);
        let r1_for_v2 = w.instr("REF", 0, SqlType::INT, &[v1], &[]);
        let r2 = w.instr("REF", 0, SqlType::INT, &[r1_for_v2], &[]);
        let k2 = w.int(5);
        let sw2 = w.call("SWITCH_KEY", SqlType::INT, &[r2, k2]);
        let a2 = w.int(50);
        let e2 = w.int(60);
        let body2 = w.instr("CHOOSE", 0, SqlType::INT, &[sw2, a2, e2], &[1]);
        let inner_let = w.instr("LET", 0, SqlType::INT, &[r1_for_v2, body2], &[]);
        let outer_let = w.instr("LET", 0, SqlType::INT, &[v1, inner_let], &[]);
        let c0 = w.column(0, SqlType::INT);
        let root = w.call("ADD_INT", SqlType::INT, &[outer_let, c0]);
        w.root(root);

        let prog = parse(&w, &tas).unwrap();
        let lets: Vec<_> = prog
            .instrs()
            .iter()
            .filter(|i| matches!(i.op, Op::Let))
            .collect();
        assert_eq!(lets.len(), 2);
        assert_eq!(lets[0].scope, Scope::Row);
        assert_eq!(lets[1].scope, Scope::Execution);
        assert!(lets[1].is_held);

        let cols = [fixed(SqlType::INT, &[1i32, 2])];
        let mut s = slotted(&w, &tas);
        s.bind_value(0, Some(&4i32.to_le_bytes()));
        s.open().unwrap();
        assert_eq!(evaluate::<i32>(&mut s, &cols, 2), vec![vec![51, 52]]);

        s.bind_value(0, Some(&1i32.to_le_bytes()));
        s.open().unwrap();
        assert_eq!(evaluate::<i32>(&mut s, &cols, 2), vec![vec![61, 62]]);
    }

    // 4. Open `Op::Ref` inside a `LET` body still has `Scope::Row` so a conversion inside the
    //    body cannot prepare from it.
    {
        let mut w = Writer::default();
        let ip_str = w.constant(SqlType::STRING, &utf16("84.35.254.222"));
        let r = w.instr("REF", 0, SqlType::STRING, &[ip_str], &[]);
        let c0 = w.column(0, SqlType::IPV4);
        let body = w.instr(
            "EQ_IPV4",
            0,
            SqlType::BOOLEAN,
            &[r, c0],
            &[SqlType::IPV4.code() as i64, SqlType::IPV4.code() as i64],
        );
        let root = w.instr("LET", 0, SqlType::BOOLEAN, &[ip_str, body], &[]);
        w.root(root);

        let err = parse(&w, &tas).err().unwrap();
        assert!(
            err.to_string()
                .contains("a conversion prepares from a value that changes from row to row"),
            "unexpected error: {err}"
        );
    }
}
