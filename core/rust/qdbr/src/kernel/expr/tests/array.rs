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

//! The array operations: their results over arrays written out here, the order
//! of their sums, their errors, and that every tier computes the same cells
//! over stored arrays and over views of them.

use super::layouts::{read_arrays, Column, Shaped};
use super::*;
use crate::kernel::expr::types::tag;
use crate::kernel::simd::Isa;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

/// The declared type of a range of a subscript.
const RANGE: SqlType = SqlType::of(tag::INTERVAL as i32);
/// A limit no test reaches.
const LIMIT: i64 = 1 << 28;
const NAN: f64 = f64::NAN;
const INF: f64 = f64::INFINITY;

fn array(dims: usize) -> SqlType {
    SqlType::double_array(dims)
}

fn tiers() -> Vec<Tier> {
    Isa::ALL
        .iter()
        .filter_map(|&isa| Tier::new(isa).ok())
        .collect()
}

fn state_on(writer: &Writer, tier: Tier, tas: &TestAllocatorState) -> State {
    let program = parse(writer, tas).unwrap_or_else(|e| panic!("{e}"));
    State::new(shared(program, tas), tier, tas.allocator()).unwrap()
}

impl Writer {
    /// A call whose immediates past the declared types are `extra`.
    fn array_call(&mut self, name: &str, ty: SqlType, args: &[u16], extra: &[i64]) -> u16 {
        let mut imms: Vec<i64> = args
            .iter()
            .map(|&a| self.types[a as usize].code() as i64)
            .collect();
        imms.extend(extra);
        self.instr(name, 0, ty, args, &imms)
    }

    fn double(&mut self, value: f64) -> u16 {
        self.constant(SqlType::DOUBLE, &value.to_le_bytes())
    }

    fn flag(&mut self, value: bool) -> u16 {
        self.constant(SqlType::BOOLEAN, &[value as u8])
    }

    /// The rows of a dimension from `lo` on, before `hi`.
    fn range(&mut self, lo: i64, hi: i64) -> u16 {
        let bytes: Vec<u8> = [lo, hi].iter().flat_map(|x| x.to_le_bytes()).collect();
        self.constant(RANGE, &bytes)
    }

    /// The constant array of `shape`, as Java hands over its data entry.
    fn array(&mut self, shape: &[i32], elements: &[f64]) -> u16 {
        let mut bytes: Vec<u8> = shape.iter().flat_map(|x| x.to_le_bytes()).collect();
        bytes.resize(bytes.len().next_multiple_of(8), 0);
        bytes.extend(elements.iter().flat_map(|x| x.to_le_bytes()));
        self.constant(array(shape.len()), &bytes)
    }
}

/// The value of a cell in a form that compares: arrays and numbers bit by bit.
#[derive(Clone, Debug, PartialEq)]
enum Cell {
    Null,
    Array(Vec<i32>, Vec<u64>),
    Double(u64),
    Int(i32),
    Boolean(u8),
    Text(Vec<u8>),
    /// The kind of the error, its position, its other arguments, and the
    /// shapes that they are the addresses of.
    Failed(u16, i64, Vec<i64>, Vec<Vec<i32>>),
}

fn number(value: f64) -> Cell {
    // one NaN stands for all, as Java reads them
    Cell::Double(if value.is_nan() { NAN } else { value }.to_bits())
}

fn shaped(value: Shaped) -> Cell {
    value.map_or(Cell::Null, |(shape, elements)| {
        let bits = |x: f64| if x.is_nan() { NAN } else { x }.to_bits();
        Cell::Array(shape, elements.into_iter().map(bits).collect())
    })
}

fn failed(kind: ErrorKind, position: i64, args: &[i64], shapes: &[&[i32]]) -> Cell {
    Cell::Failed(
        kind as u16,
        position,
        args.to_vec(),
        shapes.iter().map(|x| x.to_vec()).collect(),
    )
}

fn error(record: &CellError) -> Cell {
    let shape_at = |address: i64, len: i64| -> Vec<i32> {
        // SAFETY: the address is that of `len` lengths until the next
        // evaluation.
        unsafe { std::slice::from_raw_parts(address as *const i32, len as usize) }.to_vec()
    };
    let (args, shapes) = match record.kind {
        k if k == ErrorKind::ArrayTooLarge as u16 => {
            (vec![record.d], vec![shape_at(record.b, record.c)])
        }
        k if k == ErrorKind::ArrayShapesIncompatible as u16
            || k == ErrorKind::ArrayShapesDiffer as u16 =>
        {
            let shapes = [(record.b, record.c), (record.d, record.e)];
            (vec![], shapes.map(|(at, len)| shape_at(at, len)).to_vec())
        }
        _ => (vec![record.b, record.c], vec![]),
    };
    Cell::Failed(record.kind, record.a, args, shapes)
}

/// Evaluates the roots and returns the cells of each.
fn cells(
    state: &mut State,
    types: &[SqlType],
    columns: &[ColumnDesc],
    rows: usize,
) -> Vec<Vec<Cell>> {
    // SAFETY: the columns borrow vectors that outlive the evaluation.
    unsafe { state.evaluate(columns, rows) }.unwrap();
    let mut out: Vec<Vec<Cell>> = state
        .outputs()
        .iter()
        .zip(types)
        .map(|(output, &ty)| match ty {
            SqlType::DOUBLE => values::<f64>(output, rows)
                .into_iter()
                .map(number)
                .collect(),
            SqlType::INT => values::<i32>(output, rows)
                .into_iter()
                .map(Cell::Int)
                .collect(),
            SqlType::BOOLEAN => values::<u8>(output, rows)
                .into_iter()
                .map(Cell::Boolean)
                .collect(),
            SqlType::STRING | SqlType::VARCHAR => layouts::read(output, rows)
                .into_iter()
                .map(|text| text.map_or(Cell::Null, Cell::Text))
                .collect(),
            ty => read_arrays(output, rows, ty.array_dims())
                .into_iter()
                .map(shaped)
                .collect(),
        })
        .collect();
    for record in state.errors() {
        out[record.root as usize][record.row as usize] = error(record);
    }
    out
}

/// The only cell of `build`, a program over constants, on every tier.
fn constant_cell(build: impl Fn(&mut Writer) -> u16) -> Cell {
    let tas = TestAllocatorState::new();
    let mut found: Option<Cell> = None;
    for tier in tiers() {
        let mut w = Writer::default();
        let root = build(&mut w);
        let ty = w.types[root as usize];
        w.root(root);
        let mut state = state_on(&w, tier, &tas);
        let cell = cells(&mut state, &[ty], &[], 1).remove(0).remove(0);
        if let Some(found) = &found {
            assert_eq!(found, &cell, "{:?}", tier.isa());
        }
        found = Some(cell);
    }
    found.unwrap()
}

fn doubles(shape: &[i32], elements: &[f64]) -> Cell {
    shaped(Some((shape.to_vec(), elements.to_vec())))
}

const SQUARE: [f64; 4] = [1.0, 2.0, 3.0, 4.0];
const SIX: [f64; 6] = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0];

/// The first `cols` elements of each row of a matrix, a view with gaps.
fn columns_of(w: &mut Writer, matrix: u16, cols: i64) -> u16 {
    let all = w.range(1, i64::MAX);
    let some = w.range(1, cols + 1);
    w.array_call("ARRAY_SUBSCRIPT", array(2), &[matrix, all, some], &[1, 2])
}

fn transpose(w: &mut Writer, matrix: u16) -> u16 {
    let ty = w.types[matrix as usize];
    w.array_call("ARRAY_TRANSPOSE", ty, &[matrix], &[])
}

#[test]
fn operations_broadcast_their_operands() {
    let run = |name: &'static str,
               left: (&'static [i32], &'static [f64]),
               right: (&'static [i32], &'static [f64])| {
        constant_cell(|w| {
            let a = w.array(left.0, left.1);
            let b = w.array(right.0, right.1);
            let ty = array(left.0.len().max(right.0.len()));
            w.array_call(name, ty, &[a, b], &[7, LIMIT])
        })
    };
    assert_eq!(
        run("ARRAY_SUB", (&[2, 3], &SIX), (&[3], &[1.0, 2.0, NAN])),
        doubles(&[2, 3], &[0.0, 0.0, NAN, 3.0, 3.0, NAN])
    );
    assert_eq!(
        run("ARRAY_SUB", (&[2, 1], &[10.0, 20.0]), (&[2], &[1.0, 2.0])),
        doubles(&[2, 2], &[9.0, 8.0, 19.0, 18.0])
    );
    assert_eq!(
        run("ARRAY_DIV", (&[2], &[1.0, -1.0]), (&[1], &[0.0])),
        doubles(&[2], &[INF, -INF])
    );
    assert_eq!(
        run("ARRAY_ADD", (&[2, 3], &SIX), (&[2], &[1.0, 2.0])),
        failed(ErrorKind::ArrayShapesIncompatible, 7, &[], &[&[2, 3], &[2]])
    );
}

/// A view keeps the elements of its operand and reads the right ones.
#[test]
fn views_read_the_elements_of_their_operand() {
    let six = |w: &mut Writer| w.array(&[2, 3], &SIX);
    assert_eq!(
        constant_cell(|w| {
            let x = six(w);
            transpose(w, x)
        }),
        doubles(&[3, 2], &[1.0, 4.0, 2.0, 5.0, 3.0, 6.0])
    );
    assert_eq!(
        constant_cell(|w| {
            let x = six(w);
            let x = columns_of(w, x, 2);
            let x = transpose(w, x);
            w.array_call("ARRAY_NEG", array(2), &[x], &[LIMIT])
        }),
        doubles(&[2, 2], &[-1.0, -4.0, -2.0, -5.0])
    );
    // the last row, then the elements of a column from the end
    let subscript = |index: i64, range: (i64, i64), at_first: bool| {
        constant_cell(|w| {
            let x = six(w);
            let i = w.long(index);
            let r = w.range(range.0, range.1);
            let args = if at_first { [x, i, r] } else { [x, r, i] };
            w.array_call("ARRAY_SUBSCRIPT", array(1), &args, &[1, 2])
        })
    };
    assert_eq!(
        subscript(-1, (2, i64::MAX), true),
        doubles(&[2], &[5.0, 6.0])
    );
    assert_eq!(subscript(-1, (-1, i64::MAX), false), doubles(&[1], &[6.0]));
    // there is no third row, and no element past the last one
    assert_eq!(subscript(3, (1, i64::MAX), true), Cell::Null);
    assert_eq!(subscript(2, (4, 9), true), doubles(&[0], &[]));
    assert_eq!(subscript(LONG_NULL, (1, 2), true), Cell::Null);
    assert_eq!(
        subscript(0, (1, 2), true),
        failed(ErrorKind::ArrayIndexZero, 1, &[1, 0], &[])
    );
    assert_eq!(
        subscript(1 << 40, (1, 2), false),
        failed(ErrorKind::ArrayIndexOverflow, 2, &[2, 1 << 40], &[])
    );
    // the dimension is that of the array the index left, as Java shows it
    assert_eq!(
        subscript(1, (0, 2), true),
        failed(ErrorKind::ArraySliceBoundZero, 2, &[1, 0], &[])
    );
}

/// A view of a large array takes no memory for its elements.
#[test]
fn views_copy_no_elements() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let x = w.column(0, array(2));
    let x = columns_of(&mut w, x, 900);
    let x = transpose(&mut w, x);
    let at = w.int(1);
    let length = w.array_call("ARRAY_DIM_LENGTH", SqlType::INT, &[x, at], &[3]);
    w.root(length);
    let elements = vec![1.0; 1_000_000];
    let column = Column::shaped_arrays(&[Some((vec![1_000, 1_000], elements))], array(2));
    let mut state = state(&w, &tas);
    let found = cells(&mut state, &[SqlType::INT], &[column.desc()], 1);
    assert_eq!(found, [[Cell::Int(900)]]);
    assert!(tas.rss_mem_used() < 1_000_000, "{}", tas.rss_mem_used());
}

#[test]
fn transforms_of_an_array() {
    let six = |name: &'static str, ty: usize| {
        constant_cell(|w| {
            let x = w.array(&[2, 3], &[1.0, NAN, 3.0, INF, 5.0, -6.0]);
            w.array_call(name, array(ty), &[x], limit_of(name))
        })
    };
    assert_eq!(
        six("ARRAY_FLATTEN", 1),
        doubles(&[6], &[1.0, NAN, 3.0, INF, 5.0, -6.0])
    );
    assert_eq!(
        six("ARRAY_REVERSE", 2),
        doubles(&[2, 3], &[3.0, NAN, 1.0, -6.0, 5.0, INF])
    );
    let shift = |by: i32| {
        constant_cell(|w| {
            let x = w.array(&[2, 3], &SIX);
            let by = w.int(by);
            let fill = w.double(9.0);
            w.array_call("ARRAY_SHIFT", array(2), &[x, by, fill], &[LIMIT])
        })
    };
    assert_eq!(shift(2), doubles(&[2, 3], &[9.0, 9.0, 1.0, 9.0, 9.0, 4.0]));
    assert_eq!(shift(-1), doubles(&[2, 3], &[2.0, 3.0, 9.0, 5.0, 6.0, 9.0]));
    assert_eq!(shift(-3), doubles(&[2, 3], &[9.0; 6]));
    let sort = |is_descending: bool, has_nulls_first: bool| {
        constant_cell(|w| {
            let x = w.array(&[5], &[2.0, NAN, 3.0, -1.0, 2.0]);
            let args = [x, w.flag(is_descending), w.flag(has_nulls_first)];
            w.array_call("ARRAY_SORT", array(1), &args, &[LIMIT])
        })
    };
    assert_eq!(
        sort(false, false),
        doubles(&[5], &[-1.0, 2.0, 2.0, 3.0, NAN])
    );
    assert_eq!(sort(true, true), doubles(&[5], &[NAN, 3.0, 2.0, 2.0, -1.0]));
    assert_eq!(
        sort(true, false),
        doubles(&[5], &[3.0, 2.0, 2.0, -1.0, NAN])
    );
}

#[test]
fn matrices_multiply() {
    let multiply = |left: (&'static [i32], &'static [f64]),
                    right: (&'static [i32], &'static [f64])| {
        constant_cell(|w| {
            let a = w.array(left.0, left.1);
            let b = w.array(right.0, right.1);
            w.array_call("ARRAY_MATMUL", array(2), &[a, b], &[3, 5, LIMIT])
        })
    };
    assert_eq!(
        multiply((&[2, 3], &SIX), (&[3, 2], &SIX)),
        doubles(&[2, 2], &[22.0, 28.0, 49.0, 64.0])
    );
    assert_eq!(
        multiply((&[2, 3], &SIX), (&[2, 2], &SQUARE)),
        failed(ErrorKind::ArrayMatrixLengths, 3, &[3, 2], &[])
    );
}

/// NULL, an empty array, and one without a finite element.
#[test]
fn reductions_of_nothing() {
    let reduce = |name: &'static str, ty: SqlType, elements: Option<&'static [f64]>| {
        constant_cell(|w| {
            let x = match elements {
                Some(x) => w.array(&[x.len() as i32], x),
                None => w.null(array(1)),
            };
            w.array_call(name, ty, &[x], &[])
        })
    };
    for name in [
        "ARRAY_SUM",
        "ARRAY_AVG",
        "ARRAY_MIN",
        "ARRAY_MAX",
        "ARRAY_STDDEV_POP",
        "ARRAY_STDDEV_SAMP",
    ] {
        for elements in [None, Some([].as_slice()), Some([NAN, INF, -INF].as_slice())] {
            assert_eq!(
                reduce(name, SqlType::DOUBLE, elements),
                number(NAN),
                "{name} {elements:?}"
            );
        }
    }
    let count = |elements| reduce("ARRAY_COUNT", SqlType::INT, elements);
    assert_eq!(count(None), Cell::Int(0));
    assert_eq!(count(Some(&[1.0, NAN, INF, 0.0])), Cell::Int(2));
    // the variance of a population of one is 0, a sample of one has none
    let one: Option<&'static [f64]> = Some(&[4.0]);
    assert_eq!(
        reduce("ARRAY_STDDEV_POP", SqlType::DOUBLE, one),
        number(0.0)
    );
    assert_eq!(
        reduce("ARRAY_STDDEV_SAMP", SqlType::DOUBLE, one),
        number(NAN)
    );
    assert_eq!(
        reduce("ARRAY_MAX", SqlType::DOUBLE, Some(&[-0.0, NAN, 0.0])),
        number(-0.0)
    );
}

/// `Numbers.isNull` holds for the infinities too, so a value that is not finite
/// finds the first element that is not, and a finite one passes over those.
#[test]
fn a_search_takes_the_infinities_for_null() {
    let find = |elements: &[f64], value: f64| {
        constant_cell(|w| {
            let args = [w.array(&[elements.len() as i32], elements), w.double(value)];
            w.array_call("ARRAY_POSITION", SqlType::INT, &args, &[1])
        })
    };
    // the element sits in the first chunk, in a later one and after the chunks
    for at in [1, 12, 17] {
        for element in [NAN, INF, -INF] {
            let mut elements = [1.0; 18];
            elements[at] = element;
            for value in [NAN, INF, -INF] {
                assert_eq!(
                    find(&elements, value),
                    Cell::Int(at as i32 + 1),
                    "{element} at {at}, {value}"
                );
            }
            assert_eq!(find(&elements, 2.0), Cell::Int(i32::MIN));
        }
    }
}

/// `FlatArrayView.sumDouble`, or `sumDoubleKahan` of `vec_agg.cpp`, which adds
/// up eight columns: what Java computes on each architecture.
fn sum(elements: &[f64], is_by_columns: bool) -> f64 {
    fn add(sum: &mut (f64, f64), x: f64) {
        let y = x - sum.1;
        let t = sum.0 + y;
        *sum = (t, (t - sum.0) - y);
    }
    if !is_by_columns {
        let mut total = (0.0, 0.0);
        elements.iter().for_each(|&x| add(&mut total, x));
        return total.0;
    }
    let mut columns = [(0.0, 0.0); 8];
    let whole = elements.len() / 8 * 8;
    for (at, &x) in elements[..whole].iter().enumerate() {
        add(&mut columns[at % 8], x);
    }
    let total = |part: fn(&(f64, f64)) -> f64| {
        let c: Vec<f64> = columns.iter().map(part).collect();
        ((c[0] + c[4]) + (c[2] + c[6])) + ((c[1] + c[5]) + (c[3] + c[7]))
    };
    let mut total = (total(|c| c.0), total(|c| c.1));
    elements[whole..].iter().for_each(|&x| add(&mut total, x));
    total.0
}

#[test]
fn sums_follow_the_order_of_java() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let x = w.column(0, array(1));
    let of_array = w.array_call("ARRAY_SUM", SqlType::DOUBLE, &[x], &[]);
    w.root(of_array);
    // the same elements with gaps between them
    let y = w.column(1, array(2));
    let y = transpose(&mut w, y);
    let of_view = w.array_call("ARRAY_SUM", SqlType::DOUBLE, &[y], &[]);
    w.root(of_view);
    let mut is_order_visible = false;
    // the compensation of the sums hides most orders
    for len in [1usize, 7, 8, 9, 31, 64, 100].repeat(16) {
        let elements: Vec<f64> = (0..len)
            .map(|_| rng.random_range(-1.0..1.0) * 10f64.powi(rng.random_range(-3..17)))
            .collect();
        let gaps: Vec<f64> = elements.iter().chain(&elements).copied().collect();
        // a matrix whose transpose holds each element twice, in columns
        let column = Column::arrays(&[Some(elements.clone())], array(1));
        let matrix = Column::shaped_arrays(&[Some((vec![2, len as i32], gaps))], array(2));
        let twice: Vec<f64> = elements.iter().flat_map(|&x| [x, x]).collect();
        let by_columns = cfg!(target_arch = "x86_64");
        is_order_visible |= sum(&elements, true).to_bits() != sum(&elements, false).to_bits();
        for tier in tiers() {
            let mut state = state_on(&w, tier, &tas);
            let found = cells(
                &mut state,
                &[SqlType::DOUBLE; 2],
                &[column.desc(), matrix.desc()],
                1,
            );
            assert_eq!(
                found[0],
                [number(sum(&elements, by_columns))],
                "{len} elements"
            );
            assert_eq!(
                found[1],
                [number(sum(&twice, false))],
                "{len} elements with gaps"
            );
        }
    }
    assert!(is_order_visible);
}

/// The reductions of whole vectors, of the elements past them and of arrays
/// with gaps, over numbers whose sum tells their order and values that do not
/// count.
#[test]
fn reductions_match_loops_over_the_elements() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let mut types = vec![];
    for is_view in [false, true] {
        let operand = |w: &mut Writer, column: u32| {
            let x = w.column(column, array(2));
            if is_view {
                transpose(w, x)
            } else {
                x
            }
        };
        for name in ["ARRAY_AVG", "ARRAY_MIN", "ARRAY_MAX", "ARRAY_COUNT"] {
            let ty = match name {
                "ARRAY_COUNT" => SqlType::INT,
                _ => SqlType::DOUBLE,
            };
            let x = operand(&mut w, 0);
            let root = w.array_call(name, ty, &[x], &[]);
            w.root(root);
            types.push(ty);
        }
        let args = [operand(&mut w, 0), operand(&mut w, 1)];
        let root = w.array_call("ARRAY_DOT_PRODUCT", SqlType::DOUBLE, &args, &[1]);
        w.root(root);
        let args = [operand(&mut w, 0), w.column(2, SqlType::DOUBLE)];
        let root = w.array_call("ARRAY_SCALAR_DOT_PRODUCT", SqlType::DOUBLE, &args, &[]);
        w.root(root);
        types.extend([SqlType::DOUBLE; 2]);
    }
    let shapes: Vec<[usize; 2]> = [1, 2, 7, 8, 9, 16, 31, 100]
        .iter()
        .flat_map(|&len| [[len, 1], [len, 2], [2, len], [len, 9]])
        .collect();
    // in turn no element, one in eight, one in two and every one does not count
    for odds in [0.0, 0.125, 0.5, 1.0] {
        let mut generate = || -> Vec<Vec<f64>> {
            let mut element = || match rng.random_bool(odds) {
                true => [NAN, INF, -INF][rng.random_range(0..3)],
                false if rng.random_bool(0.03) => [0.0, -0.0, 1e200][rng.random_range(0..3)],
                false => rng.random_range(-1.0..1.0) * 10f64.powi(rng.random_range(-3..17)),
            };
            let mut array =
                |shape: &[usize; 2]| (0..shape[0] * shape[1]).map(|_| element()).collect();
            shapes.iter().map(&mut array).collect()
        };
        let (a, b) = (generate(), generate());
        let numbers: Vec<f64> = (0..shapes.len())
            .map(|at| [0.1, -3.0, NAN][at % 3])
            .collect();
        let column = |values: &[Vec<f64>]| {
            let shaped = |(shape, x): (&[usize; 2], &Vec<f64>)| {
                Some((shape.iter().map(|&n| n as i32).collect(), x.clone()))
            };
            let values: Vec<Shaped> = shapes.iter().zip(values).map(shaped).collect();
            Column::shaped_arrays(&values, array(2))
        };
        let (a_column, b_column) = (column(&a), column(&b));
        let columns = [
            a_column.desc(),
            b_column.desc(),
            fixed(SqlType::DOUBLE, &numbers),
        ];
        let mut expected: Vec<Vec<Cell>> = vec![vec![]; types.len()];
        for (row, &[lines, width]) in shapes.iter().enumerate() {
            let transposed = |x: &[f64]| -> Vec<f64> {
                (0..lines * width)
                    .map(|at| x[at % lines * width + at / lines])
                    .collect()
            };
            let views = (transposed(&a[row]), transposed(&b[row]));
            for (from, (x, y)) in [(0, (&a[row], &b[row])), (6, (&views.0, &views.1))] {
                let finite: Vec<f64> = x.iter().copied().filter(|x| x.is_finite()).collect();
                let count = finite.len();
                // an element that wins is the first of those equal to it
                let best = |is_better: fn(f64, f64) -> bool| {
                    let better = |best: f64, &x: &f64| if is_better(x, best) { x } else { best };
                    finite
                        .iter()
                        .skip(1)
                        .fold(*finite.first().unwrap_or(&NAN), better)
                };
                let in_order =
                    |terms: &mut dyn Iterator<Item = f64>| terms.fold(0.0, |sum, term| sum + term);
                let mean = match count {
                    0 => NAN,
                    _ => in_order(&mut finite.iter().copied()) / count as f64,
                };
                let products = x
                    .iter()
                    .zip(y)
                    .filter(|(x, y)| x.is_finite() && y.is_finite());
                let number_of_row = numbers[row];
                let scaled = match number_of_row.is_nan() {
                    true => NAN,
                    false => in_order(&mut finite.iter().map(|x| x * number_of_row)),
                };
                let cells = [
                    number(mean),
                    number(best(|x, best| x < best)),
                    number(best(|x, best| x > best)),
                    Cell::Int(count as i32),
                    number(in_order(&mut products.map(|(x, y)| x * y))),
                    number(scaled),
                ];
                for (at, cell) in cells.into_iter().enumerate() {
                    expected[from + at].push(cell);
                }
            }
        }
        for tier in tiers() {
            let mut state = state_on(&w, tier, &tas);
            let found = cells(&mut state, &types, &columns, shapes.len());
            for (root, (found, expected)) in found.iter().zip(&expected).enumerate() {
                for (row, shape) in shapes.iter().enumerate() {
                    // on x86-64, Java adds an array without gaps by columns
                    let has_gaps = root >= 6 && shape.iter().all(|&len| len > 1);
                    if cfg!(target_arch = "x86_64") && root % 6 == 0 && !has_gaps {
                        continue;
                    }
                    assert_eq!(
                        found[row],
                        expected[row],
                        "{:?}, root {root}, {shape:?}, odds {odds}",
                        tier.isa()
                    );
                }
            }
        }
    }
}

#[test]
fn arrays_that_are_too_large_fail() {
    let limited = |build: fn(&mut Writer) -> u16| constant_cell(build);
    let too_large =
        |position: i64, shape: &[i32]| failed(ErrorKind::ArrayTooLarge, position, &[5], &[shape]);
    assert_eq!(
        limited(|w| {
            let a = w.array(&[2, 1], &[1.0, 2.0]);
            let b = w.array(&[3], &[1.0, 2.0, 3.0]);
            w.array_call("ARRAY_ADD", array(2), &[a, b], &[7, 5])
        }),
        // Java names no position here
        too_large(-1, &[2, 3])
    );
    assert_eq!(
        limited(|w| {
            let args = [w.long(5), w.long(6), w.double(1.0)];
            w.array_call("ARRAY_BUILD", array(1), &args, &[3, 4])
        }),
        too_large(4, &[6])
    );
    // the limit is an array that still fits
    assert_eq!(
        limited(|w| {
            let args = [w.long(5), w.long(5), w.double(1.0)];
            w.array_call("ARRAY_BUILD", array(1), &args, &[3, 4])
        }),
        doubles(&[5], &[1.0; 5])
    );
}

/// An operand that Java does not read for a row fails no row.
#[test]
fn a_null_array_reads_no_other_operand() {
    let tas = TestAllocatorState::new();
    let arrays = [None, Some(vec![1.0, 2.0]), None, Some(vec![3.0])];
    let column = Column::arrays(&arrays, array(1));
    // no digits, which fail to convert to an INT
    let chars = b"xy11".map(u16::from);
    let mut w = Writer::default();
    let x = w.column(0, array(1));
    let c = w.column(1, SqlType::CHAR);
    let by = w.call("CAST", SqlType::INT, &[c]);
    let shift = w.array_call("ARRAY_SHIFT", array(1), &[x, by], &[LIMIT]);
    w.root(shift);
    for tier in tiers() {
        let mut state = state_on(&w, tier, &tas);
        let found = cells(
            &mut state,
            &[array(1)],
            &[column.desc(), fixed(SqlType::CHAR, &chars)],
            4,
        );
        assert_eq!(found[0][0], Cell::Null);
        assert!(matches!(found[0][1], Cell::Failed(..)));
        assert_eq!(found[0][2], Cell::Null);
        assert_eq!(found[0][3], doubles(&[1], &[NAN]));
    }
}

/// Writes the left operand of an operation, side 0, or the right one.
type Operand<'a> = &'a dyn Fn(&mut Writer, usize) -> u16;

/// The immediates of a transform of one array: a flattened one, whose elements
/// are those of its argument, has no limit.
fn limit_of(name: &str) -> &'static [i64] {
    if name == "ARRAY_FLATTEN" {
        &[]
    } else {
        &[LIMIT]
    }
}

/// Writes every operation over the operands and returns the roots.
fn write_operations(w: &mut Writer, dims: usize, operand: Operand) -> Vec<u16> {
    let ty = array(dims);
    let mut roots = Vec::new();
    for name in ["ARRAY_ADD", "ARRAY_SUB", "ARRAY_MUL", "ARRAY_DIV"] {
        let args = [operand(w, 0), operand(w, 1)];
        roots.push(w.array_call(name, ty, &args, &[1, LIMIT]));
        let args = [operand(w, 0), w.column(4, SqlType::DOUBLE)];
        roots.push(w.array_call(name, ty, &args, &[1, LIMIT]));
        let args = [w.column(4, SqlType::DOUBLE), operand(w, 1)];
        roots.push(w.array_call(name, ty, &args, &[1, LIMIT]));
    }
    for name in [
        "ARRAY_NEG",
        "ARRAY_CUM_SUM",
        "ARRAY_FLATTEN",
        "ARRAY_REVERSE",
        "ARRAY_SORT",
    ] {
        let x = operand(w, 0);
        let is_flat = matches!(name, "ARRAY_CUM_SUM" | "ARRAY_FLATTEN");
        let ty = if is_flat { array(1) } else { ty };
        roots.push(w.array_call(name, ty, &[x], limit_of(name)));
    }
    for function in 0..4 {
        let args = [operand(w, 0), operand(w, 1), operand(w, 0)];
        roots.push(w.array_call("ARRAY_ELEMENTWISE", ty, &args, &[function, 1, LIMIT]));
    }
    for name in ["ARRAY_ROUND", "ARRAY_SHIFT"] {
        let args = [operand(w, 0), w.column(5, SqlType::INT)];
        roots.push(w.array_call(name, ty, &args, &[LIMIT]));
        let args = [operand(w, 0), w.int(1)];
        roots.push(w.array_call(name, ty, &args, &[LIMIT]));
    }
    for name in [
        "ARRAY_SUM",
        "ARRAY_AVG",
        "ARRAY_MIN",
        "ARRAY_MAX",
        "ARRAY_STDDEV_POP",
        "ARRAY_STDDEV_SAMP",
    ] {
        let x = operand(w, 0);
        roots.push(w.array_call(name, SqlType::DOUBLE, &[x], &[]));
    }
    let x = operand(w, 1);
    roots.push(w.array_call("ARRAY_COUNT", SqlType::INT, &[x], &[]));
    let args = [operand(w, 0), operand(w, 1)];
    roots.push(w.array_call("ARRAY_DOT_PRODUCT", SqlType::DOUBLE, &args, &[1]));
    let args = [operand(w, 0), w.column(4, SqlType::DOUBLE)];
    roots.push(w.array_call("ARRAY_SCALAR_DOT_PRODUCT", SqlType::DOUBLE, &args, &[]));
    let args = [operand(w, 0), operand(w, 1)];
    roots.push(w.array_call("ARRAY_EQ", SqlType::BOOLEAN, &args, &[]));
    let args = [operand(w, 0), w.column(5, SqlType::INT)];
    roots.push(w.array_call("ARRAY_DIM_LENGTH", SqlType::INT, &args, &[1]));
    let x = operand(w, 0);
    roots.push(w.array_call("CAST", SqlType::STRING, &[x], &[]));
    let x = operand(w, 0);
    roots.push(w.array_call("CAST", array(dims + 1), &[x], &[1]));
    let args = [w.long(LIMIT), operand(w, 0), operand(w, 1)];
    roots.push(w.array_call("ARRAY_STACK", array(dims + 1), &args, &[1, 2]));
    if dims == 1 {
        let args = [operand(w, 0), w.column(4, SqlType::DOUBLE)];
        roots.push(w.array_call("ARRAY_POSITION", SqlType::INT, &args, &[1]));
        let args = [
            operand(w, 0),
            w.column(4, SqlType::DOUBLE),
            w.column(6, SqlType::BOOLEAN),
        ];
        roots.push(w.array_call("ARRAY_INSERTION_POINT", SqlType::INT, &args, &[1]));
        let args = [w.column(4, SqlType::DOUBLE), operand(w, 0), operand(w, 1)];
        roots.push(w.array_call("L2PRICE_ARRAY", SqlType::DOUBLE, &args, &[1, 2]));
        let args = [w.long(LIMIT), w.column(5, SqlType::INT), operand(w, 0)];
        let args = [args[0], w.call("CAST", SqlType::LONG, &[args[1]]), args[2]];
        roots.push(w.array_call("ARRAY_BUILD", array(1), &args, &[1, 2]));
        let args = [
            w.long(LIMIT),
            operand(w, 1),
            operand(w, 0),
            w.column(4, SqlType::DOUBLE),
        ];
        roots.push(w.array_call("ARRAY_BUILD", array(2), &args, &[1, 2]));
    } else {
        let left = operand(w, 0);
        let right = operand(w, 1);
        let right = transpose(w, right);
        roots.push(w.array_call("ARRAY_MATMUL", array(2), &[left, right], &[1, 2, LIMIT]));
        let (left, right) = (operand(w, 0), operand(w, 1));
        roots.push(w.array_call("ARRAY_MATMUL", array(2), &[left, right], &[1, 2, LIMIT]));
    }
    roots
}

/// Checks that the operations compute the cells of `expected` over copies of
/// their operands without gaps, but for the sums that Java adds in another
/// order there.
fn check_copies(
    tas: &TestAllocatorState,
    dims: usize,
    operand: Operand,
    columns: &[ColumnDesc],
    expected: &[Vec<Cell>],
    rows: usize,
) {
    let mut w = Writer::default();
    let roots = write_operations(&mut w, dims, &|w, side| {
        let x = operand(w, side);
        let ty = w.types[x as usize];
        let x = w.array_call("ARRAY_NEG", ty, &[x], &[LIMIT]);
        w.array_call("ARRAY_NEG", ty, &[x], &[LIMIT])
    });
    let types: Vec<SqlType> = roots.iter().map(|&r| w.types[r as usize]).collect();
    roots.iter().for_each(|&r| w.root(r));
    let mut state = state_on(&w, Tier::new(Isa::Scalar).unwrap(), tas);
    let copies = cells(&mut state, &types, columns, rows);
    for (at, &root) in roots.iter().enumerate() {
        let name = &w.names[w.instrs[root as usize].0 as usize];
        if cfg!(target_arch = "x86_64") && matches!(name.as_str(), "ARRAY_SUM" | "ARRAY_AVG") {
            continue;
        }
        assert_eq!(copies[at], expected[at], "{name}, root {at}");
    }
}

/// Every operation over stored arrays and views with gaps, for all the rows and
/// for those a CASE selects: a view gives the cells of its copy, each tier
/// computes those of the scalar one, and a state that evaluated once allocates
/// no more.
#[test]
fn every_tier_computes_the_same_cells() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let tas = TestAllocatorState::new();
    let operands: [(usize, Operand); 6] = [
        (1, &|w, side| w.column(side as u32, array(1))),
        (2, &|w, side| w.column(2 + side as u32, array(2))),
        (2, &|w, side| {
            let x = w.column(2 + side as u32, array(2));
            transpose(w, x)
        }),
        (2, &|w, side| {
            let x = w.column(2 + side as u32, array(2));
            columns_of(w, x, 2)
        }),
        (1, &|w, side| {
            let x = w.column(2 + side as u32, array(2));
            let args = [x, w.range(1, i64::MAX), w.long(1)];
            w.array_call("ARRAY_SUBSCRIPT", array(1), &args, &[1, 2])
        }),
        // one side with gaps, the other without
        (1, &|w, side| {
            let x = w.column(2 + side as u32, array(2));
            let args = if side == 0 {
                [x, w.long(-1), w.range(1, i64::MAX)]
            } else {
                [x, w.range(1, i64::MAX), w.long(2)]
            };
            w.array_call("ARRAY_SUBSCRIPT", array(1), &args, &[1, 2])
        }),
    ];
    let values = [
        NAN, INF, -INF, 0.0, -0.0, 1.0, 2.0, 2.0, 3.0, -4.5, 0.1, 1e16, 123.456785, 1e300,
    ];
    let mut kinds = Vec::new();
    for rows in [1usize, 9, 100] {
        let mut element = {
            let mut rng = StdRng::seed_from_u64(rng.random());
            move || values[rng.random_range(0..values.len())]
        };
        let mut generate =
            |dims: usize, other: Option<&[Shaped]>, rng: &mut StdRng| -> Vec<Shaped> {
                (0..rows)
                    .map(|row| {
                        if rng.random_range(0..12) == 0 {
                            return None;
                        }
                        let same = other
                            .and_then(|x| x[row].as_ref())
                            .filter(|_| rng.random_range(0..5) != 0);
                        let shape: Vec<i32> = match same {
                            Some((shape, _)) => shape.clone(),
                            None if dims == 1 => vec![rng.random_range(0..40)],
                            None => vec![rng.random_range(1..12), rng.random_range(1..12)],
                        };
                        let count = shape.iter().product::<i32>();
                        Some((shape, (0..count).map(|_| element()).collect()))
                    })
                    .collect()
            };
        let v = generate(1, None, &mut rng);
        let u = generate(1, Some(&v), &mut rng);
        let a = generate(2, None, &mut rng);
        let b = generate(2, Some(&a), &mut rng);
        let d: Vec<f64> = (0..rows)
            .map(|_| values[rng.random_range(0..values.len())])
            .collect();
        let n: Vec<i32> = (0..rows)
            .map(|_| {
                if rng.random_range(0..10) == 0 {
                    INT_NULL
                } else {
                    rng.random_range(-3..6)
                }
            })
            .collect();
        let flag: Vec<u8> = (0..rows).map(|_| rng.random_range(0..2)).collect();
        let arrays = [
            Column::shaped_arrays(&v, array(1)),
            Column::shaped_arrays(&u, array(1)),
            Column::shaped_arrays(&a, array(2)),
            Column::shaped_arrays(&b, array(2)),
        ];
        let columns = [
            arrays[0].desc(),
            arrays[1].desc(),
            arrays[2].desc(),
            arrays[3].desc(),
            fixed(SqlType::DOUBLE, &d),
            fixed(SqlType::INT, &n),
            fixed(SqlType::BOOLEAN, &flag),
        ];
        for (at, (dims, operand)) in operands.iter().enumerate() {
            let mut w = Writer::default();
            let whole = write_operations(&mut w, *dims, operand);
            // each of them as the arm of a CASE
            let arms = write_operations(&mut w, *dims, operand);
            let mut roots = whole.clone();
            for arm in arms {
                let when = w.column(6, SqlType::BOOLEAN);
                let ty = w.types[arm as usize];
                roots.push(w.call("CASE", ty, &[when, arm]));
            }
            let types: Vec<SqlType> = roots.iter().map(|&r| w.types[r as usize]).collect();
            roots.iter().for_each(|&r| w.root(r));
            let mut scalar = state_on(&w, Tier::new(Isa::Scalar).unwrap(), &tas);
            let expected = cells(&mut scalar, &types, &columns, rows);
            for (all, some) in expected[..whole.len()].iter().zip(&expected[whole.len()..]) {
                for row in 0..rows {
                    if flag[row] == 1 {
                        assert_eq!(all[row], some[row], "operands {at}, row {row}");
                    } else {
                        assert!(!matches!(some[row], Cell::Failed(..)));
                    }
                    if let Cell::Failed(kind, ..) = &all[row] {
                        kinds.push(*kind);
                    }
                }
            }
            check_copies(&tas, *dims, *operand, &columns, &expected, rows);
            for tier in tiers() {
                let mut state = state_on(&w, tier, &tas);
                let actual = cells(&mut state, &types, &columns, rows);
                for (root, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
                    for row in 0..rows {
                        assert_eq!(
                            actual[row],
                            expected[row],
                            "{:?}, operands {at}, root {root}, row {row}",
                            tier.isa()
                        );
                    }
                }
                // the first batches tell what the pieces of the later ones take
                for _ in 0..16 {
                    // SAFETY: the columns borrow vectors that outlive the evaluation.
                    unsafe { state.evaluate(&columns, rows) }.unwrap();
                }
                let before = (tas.malloc_count(), tas.realloc_count());
                assert_eq!(cells(&mut state, &types, &columns, rows), actual);
                assert_eq!((tas.malloc_count(), tas.realloc_count()), before);
            }
        }
    }
    for kind in [
        ErrorKind::ArrayShapesIncompatible,
        ErrorKind::ArrayShapesDiffer,
        ErrorKind::ArrayDimension,
        ErrorKind::ArrayMatrixLengths,
        ErrorKind::ArrayPriceCount,
        ErrorKind::ArraySubShape,
        ErrorKind::ArrayBuildSize,
    ] {
        assert!(kinds.contains(&(kind as u16)), "{kind:?}");
    }
}

#[test]
fn rejects_malformed_calls() {
    let tas = TestAllocatorState::new();
    let rejected = |build: &dyn Fn(&mut Writer) -> u16| {
        let mut w = Writer::default();
        let root = build(&mut w);
        w.root(root);
        parse_error(&w, &tas)
    };
    // no limit
    let message = rejected(&|w| {
        let x = w.column(0, array(1));
        w.array_call("ARRAY_NEG", array(1), &[x], &[])
    });
    assert!(
        message.contains("ARRAY_NEG of 1 arguments and 1 immediates"),
        "{message}"
    );
    // more subscripts than dimensions
    let message = rejected(&|w| {
        let args = [w.column(0, array(1)), w.long(1), w.long(1)];
        w.array_call("ARRAY_SUBSCRIPT", SqlType::DOUBLE, &args, &[1, 2])
    });
    assert!(message.contains("ARRAY_SUBSCRIPT"), "{message}");
    // an operand that is no array
    let message = rejected(&|w| {
        let x = w.column(0, SqlType::DOUBLE);
        w.array_call("ARRAY_SUM", SqlType::DOUBLE, &[x], &[])
    });
    assert!(message.contains("ARRAY_SUM"), "{message}");
    // a literal whose elements do not fill its shape
    let message = rejected(&|w| {
        let args = [w.double(1.0), w.double(2.0), w.double(3.0)];
        w.array_call("ARRAY_LITERAL", array(2), &args, &[2, 2])
    });
    assert!(message.contains("ARRAY_LITERAL"), "{message}");
}
