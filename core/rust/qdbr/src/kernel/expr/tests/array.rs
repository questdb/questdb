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
    // SAFETY: the data lasts until the next evaluation.
    let lengths: Vec<i32> = unsafe { record.data() }
        .as_chunks::<4>()
        .0
        .iter()
        .map(|length| i32::from_le_bytes(*length))
        .collect();
    let (args, shapes) = match record.kind {
        k if k == ErrorKind::ArrayTooLarge as u16 => (vec![record.b], vec![lengths]),
        k if k == ErrorKind::ArrayShapesIncompatible as u16
            || k == ErrorKind::ArrayShapesDiffer as u16 =>
        {
            let (left, right) = lengths.split_at(record.b as usize);
            (vec![], vec![left.to_vec(), right.to_vec()])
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

/// Verifies `ARRAY_LITERAL` fused fast paths (`count = 1..=4`, 1D/2D) and general path (`count = 5`,
/// 3D, mixed `BOOLEAN`+`DOUBLE`, `is_shared`, sparse selections, failed cells, and `OutputBuffer::arrays`
/// contiguous/aligned/NULL-mixed output paths).
#[test]
fn array_literal_fast_and_general_paths_match_expected_values() {
    let tas = TestAllocatorState::new();
    let d0 = vec![
        0.0,
        -0.0,
        1.5,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        -42.25,
        99.0,
        3.0,
    ];
    let d1 = vec![10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0, 90.0];
    let b0: Vec<u8> = vec![0, 1, 1, 0, 1, 0, 0, 1, 1];
    let rows = d0.len();
    let cols = [
        fixed(SqlType::DOUBLE, &d0),
        fixed(SqlType::DOUBLE, &d1),
        fixed(SqlType::BOOLEAN, &b0),
    ];

    let mut w = Writer::default();
    let d_col = |w: &mut Writer, col: u32| w.column(col, SqlType::DOUBLE);
    let b_col = |w: &mut Writer| w.column(2, SqlType::BOOLEAN);
    // Fast paths: 1D count=1, 2, 3, 4 and 2D (2x2)
    let a = [d_col(&mut w, 0)];
    let lit1 = w.array_call("ARRAY_LITERAL", array(1), &a, &[1]);
    let a = [d_col(&mut w, 0), d_col(&mut w, 1)];
    let lit2 = w.array_call("ARRAY_LITERAL", array(1), &a, &[2]);
    let a = [d_col(&mut w, 0), w.double(2.0), w.double(3.0)];
    let lit3 = w.array_call("ARRAY_LITERAL", array(1), &a, &[3]);
    let a = [
        d_col(&mut w, 0),
        d_col(&mut w, 1),
        w.double(2.0),
        w.double(3.0),
    ];
    let lit4 = w.array_call("ARRAY_LITERAL", array(1), &a, &[4]);
    let a = [
        d_col(&mut w, 0),
        d_col(&mut w, 1),
        w.double(2.0),
        w.double(3.0),
    ];
    let lit2d = w.array_call("ARRAY_LITERAL", array(2), &a, &[2, 2]);
    // General paths: count=5, 3D (1x2x2), mixed BOOLEAN+DOUBLE, all-constant (is_shared)
    let a = [
        d_col(&mut w, 0),
        d_col(&mut w, 1),
        w.double(2.0),
        w.double(3.0),
        w.double(4.0),
    ];
    let lit5 = w.array_call("ARRAY_LITERAL", array(1), &a, &[5]);
    let a = [
        d_col(&mut w, 0),
        d_col(&mut w, 1),
        w.double(2.0),
        w.double(3.0),
    ];
    let lit3d = w.array_call("ARRAY_LITERAL", array(3), &a, &[1, 2, 2]);
    let a = [d_col(&mut w, 0), b_col(&mut w), w.double(3.0)];
    let lit_bool = w.array_call("ARRAY_LITERAL", array(1), &a, &[3]);
    let a = [w.double(2.0), w.double(3.0), w.double(4.0)];
    let lit_const = w.array_call("ARRAY_LITERAL", array(1), &a, &[3]);
    // Sparse selection via CASE (exercises non-contiguous aligned + NULLs in OutputBuffer::arrays)
    let cond = b_col(&mut w);
    let a = [d_col(&mut w, 0), w.double(2.0), w.double(3.0)];
    let lit3_sparse = w.array_call("ARRAY_LITERAL", array(1), &a, &[3]);
    let null_arr = w.null(array(1));
    let lit_sparse = w.call("CASE", array(1), &[cond, lit3_sparse, null_arr]);
    for root in [
        lit1, lit2, lit3, lit4, lit2d, lit5, lit3d, lit_bool, lit_const, lit_sparse,
    ] {
        w.root(root);
    }
    let types = [
        array(1),
        array(1),
        array(1),
        array(1),
        array(2),
        array(1),
        array(3),
        array(1),
        array(1),
        array(1),
    ];

    for tier in tiers() {
        let mut st = state_on(&w, tier, &tas);
        st.open().unwrap();
        let actual = cells(&mut st, &types, &cols, rows);
        let mk = |shape: &[i32], vals: &[f64]| {
            Cell::Array(
                shape.to_vec(),
                vals.iter()
                    .map(|&v| {
                        if v.is_nan() {
                            f64::NAN.to_bits()
                        } else {
                            v.to_bits()
                        }
                    })
                    .collect(),
            )
        };
        for r in 0..rows {
            assert_eq!(actual[0][r], mk(&[1], &[d0[r]]), "lit1 row {r}");
            assert_eq!(actual[1][r], mk(&[2], &[d0[r], d1[r]]), "lit2 row {r}");
            assert_eq!(actual[2][r], mk(&[3], &[d0[r], 2.0, 3.0]), "lit3 row {r}");
            assert_eq!(
                actual[3][r],
                mk(&[4], &[d0[r], d1[r], 2.0, 3.0]),
                "lit4 row {r}"
            );
            assert_eq!(
                actual[4][r],
                mk(&[2, 2], &[d0[r], d1[r], 2.0, 3.0]),
                "lit2d row {r}"
            );
            assert_eq!(
                actual[5][r],
                mk(&[5], &[d0[r], d1[r], 2.0, 3.0, 4.0]),
                "lit5 row {r}"
            );
            assert_eq!(
                actual[6][r],
                mk(&[1, 2, 2], &[d0[r], d1[r], 2.0, 3.0]),
                "lit3d row {r}"
            );
            assert_eq!(
                actual[7][r],
                mk(&[3], &[d0[r], b0[r] as f64, 3.0]),
                "lit_bool row {r}"
            );
            assert_eq!(
                actual[8][r],
                mk(&[3], &[2.0, 3.0, 4.0]),
                "lit_const row {r}"
            );
            let want_sparse = if b0[r] != 0 {
                mk(&[3], &[d0[r], 2.0, 3.0])
            } else {
                Cell::Null
            };
            assert_eq!(actual[9][r], want_sparse, "lit_sparse row {r}");
        }
    }
}

/// Covers M3 edge cases for `array/build.rs` (empty `ARRAY[]`, failed input rows producing NULL
/// array views) and `OutputBuffer::arrays` multi-piece evaluation with interleaved NULLs across
/// contiguous aligned, non-contiguous aligned, derived, and unaligned entries.
#[test]
fn array_literal_empty_failed_and_multi_piece_outputs() {
    use crate::kernel::expr::errors::{CellError, ErrorKind};
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::state::Options;

    let tas = TestAllocatorState::new();

    // 1. Empty ARRAY[] literal (0 elements, shape [0]) and failed input rows in ARRAY_LITERAL.
    let d0 = vec![1.0, 2.0, 3.0, 4.0, 5.0];
    let err = CellError {
        row: 2,
        kind: ErrorKind::InconvertibleDouble as u16,
        ..CellError::default()
    };
    let d0_err = ColumnDesc {
        errors: &raw const err as u64,
        error_count: 1,
        ..fixed(SqlType::DOUBLE, &d0)
    };
    let mut w = Writer::default();
    let empty_arr = w.array_call("ARRAY_LITERAL", array(1), &[], &[0]);
    let c0 = w.column(0, SqlType::DOUBLE);
    let args3 = [c0, w.double(10.0), w.double(20.0)];
    let lit3 = w.array_call("ARRAY_LITERAL", array(1), &args3, &[3]);
    let c1 = w.column(0, SqlType::DOUBLE);
    let args5 = [
        c1,
        w.double(1.0),
        w.double(2.0),
        w.double(3.0),
        w.double(4.0),
    ];
    let lit5 = w.array_call("ARRAY_LITERAL", array(1), &args5, &[5]);
    w.root(empty_arr);
    w.root(lit3);
    w.root(lit5);
    for tier in tiers() {
        let mut st = state_on(&w, tier, &tas);
        st.open().unwrap();
        // SAFETY: `err` and `d0` outlive evaluation.
        unsafe { st.evaluate(&[d0_err], d0.len()) }.unwrap();
        let read_cell = |root: usize| -> Vec<Cell> {
            read_arrays(&st.outputs()[root], d0.len(), 1)
                .into_iter()
                .map(shaped)
                .collect()
        };
        let out_empty = read_cell(0);
        let out_lit3 = read_cell(1);
        let out_lit5 = read_cell(2);
        for r in 0..d0.len() {
            assert_eq!(out_empty[r], doubles(&[0], &[]));
            if r == 2 {
                assert_eq!(out_lit3[r], Cell::Null);
                assert_eq!(out_lit5[r], Cell::Null);
            } else {
                assert_eq!(out_lit3[r], doubles(&[3], &[d0[r], 10.0, 20.0]));
                assert_eq!(out_lit5[r], doubles(&[5], &[d0[r], 1.0, 2.0, 3.0, 4.0]));
            }
        }
        assert!(st.errors().iter().any(|e| e.row == 2));
    }

    // 2. Multi-piece OutputBuffer::arrays with interleaved NULLs across:
    //    (a) contiguous aligned (`ARRAY_LITERAL`),
    //    (b) non-contiguous aligned (`CASE WHEN ... THEN ARRAY[...] ELSE col END`),
    //    (c) derived arrays (`ARRAY_SLICE`),
    //    (d) unaligned source entries (entries at 4-byte-only data offsets).
    let n = 256;
    let xs: Vec<f64> = (0..n).map(|i| i as f64).collect();
    let flags: Vec<u8> = (0..n).map(|i| (i % 3 != 0) as u8).collect();
    let alt_flags: Vec<u8> = (0..n).map(|i| (i % 2 == 0) as u8).collect();
    let aligned_arrs: Vec<Option<Vec<f64>>> = (0..n)
        .map(|i| (i % 4 != 0).then(|| vec![100.0 + i as f64, 200.0 + i as f64, 300.0 + i as f64]))
        .collect();
    let aligned_col = Column::arrays(&aligned_arrs, array(1));
    let mat_arrs: Vec<Shaped> = (0..n)
        .map(|i| {
            (i % 4 != 0).then(|| {
                (
                    vec![2, 2],
                    vec![i as f64, 10.0 + i as f64, 20.0 + i as f64, 30.0 + i as f64],
                )
            })
        })
        .collect();
    let mat_col = Column::shaped_arrays(&mat_arrs, array(2));

    // Build an unaligned array column: prepend 4 padding bytes so every entry starts at offset 4 mod 8.
    // Wait: ArrayEntries requires data.address % 8 == 0; make entry offsets 4 mod 8 inside an 8-byte-aligned buffer!
    let mut unaligned_data_words = vec![0u64; 1 + n * 4];
    let unaligned_bytes = unsafe {
        std::slice::from_raw_parts_mut(
            unaligned_data_words.as_mut_ptr().cast::<u8>(),
            unaligned_data_words.len() * 8,
        )
    };
    let mut unaligned_aux = Vec::<[u64; 2]>::with_capacity(n);
    let mut off = 4usize; // non-8-byte-aligned offset for entry 0!
    for i in 0..n {
        if i % 5 == 0 {
            unaligned_aux.push([off as u64, 0]);
        } else {
            // 1D length = 2 (4 bytes) + 4 bytes alignment padding -> 2 elements at offset + 8 ( Wait:
            // in QuestDB ArrayTypeDriver, elements sit at end - len*8; with entry_len = 4 + 2*8 = 20 bytes
            // at offset 4, entry ends at 24 (aligned to 8!) and entry_len = 20 is NOT a multiple of 8!)
            let entry_len = 4 + 2 * 8;
            unaligned_bytes[off..off + 4].copy_from_slice(&2u32.to_le_bytes());
            unaligned_bytes[off + 4..off + 12].copy_from_slice(&(i as f64).to_le_bytes());
            unaligned_bytes[off + 12..off + 20].copy_from_slice(&((i + 1) as f64).to_le_bytes());
            unaligned_aux.push([
                off as u64,
                entry_len as u64 | (array(1).code() as u32 as u64) << 32,
            ]);
            off += entry_len + 4; // keep next entry at 4 mod 8
        }
    }
    let unaligned_desc = ColumnDesc {
        layout: layout::ARRAY,
        ty: array(1).code(),
        data: unaligned_data_words.as_ptr() as u64,
        data_size: (unaligned_data_words.len() * 8) as u64,
        aux: unaligned_aux.as_ptr() as u64,
        aux_size: (unaligned_aux.len() * 16) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };

    let mut w_mp = Writer::default();
    let f_col = w_mp.column(0, SqlType::BOOLEAN);
    let x_col = w_mp.column(1, SqlType::DOUBLE);
    let lit_args = [x_col, w_mp.double(1.0), w_mp.double(2.0)];
    let lit = w_mp.array_call("ARRAY_LITERAL", array(1), &lit_args, &[3]);
    let n_arr = w_mp.null(array(1));
    // Root 0: contiguous aligned with interleaved NULLs
    let root0 = w_mp.call("CASE", array(1), &[f_col, lit, n_arr]);
    // Root 1: non-contiguous aligned (mixes ARRAY_LITERAL and source array column + NULLs)
    let af = w_mp.column(2, SqlType::BOOLEAN);
    let x2 = w_mp.column(1, SqlType::DOUBLE);
    let lit2_args = [x2, w_mp.double(5.0), w_mp.double(6.0)];
    let lit2 = w_mp.array_call("ARRAY_LITERAL", array(1), &lit2_args, &[3]);
    let src_arr = w_mp.column(3, array(1));
    let root1 = w_mp.call("CASE", array(1), &[af, lit2, src_arr]);
    // Root 2: derived arrays (`ARRAY_TRANSPOSE` of 2D matrix column, interleaved NULLs)
    let src_mat = w_mp.column(5, array(2));
    let root2 = w_mp.array_call("ARRAY_TRANSPOSE", array(2), &[src_mat], &[]);
    // Root 3: unaligned entries (pass-through via COALESCE to force OutputBuffer::arrays)
    let u_arr1 = w_mp.column(4, array(1));
    let u_arr2 = w_mp.column(4, array(1));
    let root3 = w_mp.call("COALESCE", array(1), &[u_arr1, u_arr2]);
    for r in [root0, root1, root2, root3] {
        w_mp.root(r);
    }

    let descs = [
        fixed(SqlType::BOOLEAN, &flags),
        fixed(SqlType::DOUBLE, &xs),
        fixed(SqlType::BOOLEAN, &alt_flags),
        aligned_col.desc(),
        unaligned_desc,
        mat_col.desc(),
    ];
    let mut st_mp = state(&w_mp, &tas);
    st_mp.open().unwrap();
    // Small `share` forces `evaluate_own` to split `n = 256` rows across multiple pieces internally,
    // exercising `OutputBuffer::arrays` with `piece.first > 0` on all four array output categories.
    let opts = Options { share: 256, ..Options::default() };
    // SAFETY: columns outlive evaluation.
    let done = unsafe { st_mp.evaluate_own(&descs, n, opts) }.unwrap();
    assert_eq!(done, n);
    let read_mp = |root: usize, dims: usize| -> Vec<Cell> {
        read_arrays(&st_mp.outputs()[root], n, dims)
            .into_iter()
            .map(shaped)
            .collect()
    };
    let out0 = read_mp(0, 1);
    let out1 = read_mp(1, 1);
    let out2 = read_mp(2, 2);
    let out3 = read_mp(3, 1);
    for i in 0..n {
        assert_eq!(
            out0[i],
            if flags[i] != 0 {
                doubles(&[3], &[i as f64, 1.0, 2.0])
            } else {
                Cell::Null
            },
            "root0 row {i}"
        );
        assert_eq!(
            out1[i],
            if alt_flags[i] != 0 {
                doubles(&[3], &[i as f64, 5.0, 6.0])
            } else if let Some(v) = &aligned_arrs[i] {
                doubles(&[3], v)
            } else {
                Cell::Null
            },
            "root1 row {i}"
        );
        assert_eq!(
            out2[i],
            if i % 4 != 0 {
                doubles(
                    &[2, 2],
                    &[i as f64, 20.0 + i as f64, 10.0 + i as f64, 30.0 + i as f64],
                )
            } else {
                Cell::Null
            },
            "root2 row {i}"
        );
        assert_eq!(
            out3[i],
            if i % 5 == 0 {
                Cell::Null
            } else {
                doubles(&[2], &[i as f64, (i + 1) as f64])
            },
            "root3 row {i}"
        );
    }
}

#[test]
fn one_dimensional_fast_paths_and_derived_fallback() {
    let tas = TestAllocatorState::new();
    // Rows covering empty, len 1, 4, 7, 8, 9, 17, NULL, NaN, +/-Inf, -0.0/+0.0, and Kahan overflow.
    let a_rows: Vec<Option<Vec<f64>>> = vec![
        None,
        Some(vec![]),
        Some(vec![42.0]),
        Some(vec![1.0, 2.0, 3.0, 4.0]),
        Some(vec![1.5, -2.5, f64::NAN, 4.0, f64::INFINITY, -0.0, 0.0]),
        Some(vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0]),
        Some(vec![9.0, 8.0, 7.0, 6.0, 5.0, 4.0, 3.0, 2.0, 1.0]),
        Some((0..17).map(|i| (i as f64) * 0.25 - 2.0).collect()),
        Some(vec![f64::NAN, f64::INFINITY, f64::NEG_INFINITY]),
        Some(vec![1e308, 1e308, 5.0]),
        Some(vec![-0.0, 0.0]),
        Some(vec![0.0, -0.0]),
    ];
    let b_rows: Vec<Option<Vec<f64>>> = vec![
        Some(vec![1.0, 2.0]),
        Some(vec![10.0]),          // broadcast 1-elem with empty!
        Some(vec![3.0, 4.0, 5.0]), // broadcast 1-elem left with len 3 right!
        Some(vec![10.0, 20.0, 30.0, 40.0]),
        Some(vec![2.0]), // broadcast 1-elem right with len 7 left!
        Some(vec![8.0, 7.0, 6.0, 5.0, 4.0, 3.0, 2.0, 1.0]),
        Some(vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0]),
        Some((0..17).map(|i| (i as f64) + 1.0).collect()),
        None,
        Some(vec![1.0, 2.0, 3.0]),
        Some(vec![-0.0, 0.0]),
        Some(vec![0.0, -0.0]),
    ];
    let n = a_rows.len();
    let a_col = Column::arrays(&a_rows, array(1));
    let b_col = Column::arrays(&b_rows, array(1));

    // Compare stored 1D column (hits fast path) vs derived 1D column (`ARRAY_TRANSPOSE` of 1D,
    // hits `at_1d -> None` fallback path!) across reductions, arithmetic, compare, elementwise,
    // subscript, cum_sum, reverse, and sort!
    let mut w = Writer::default();
    let mut root_idx = 0usize;
    let mut add_root = |w: &mut Writer, instr: u16| -> usize {
        w.root(instr);
        let idx = root_idx;
        root_idx += 1;
        idx
    };
    let mut pairs_f64 = Vec::new();
    let mut pairs_i32 = Vec::new();
    let mut pairs_u8 = Vec::new();
    let mut pairs_arr = Vec::new();

    for op in [
        "ARRAY_SUM",
        "ARRAY_AVG",
        "ARRAY_MAX",
        "ARRAY_MIN",
        "ARRAY_STDDEV_SAMP",
        "ARRAY_STDDEV_POP",
    ] {
        let a = w.column(0, array(1));
        let fast = w.array_call(op, SqlType::DOUBLE, &[a], &[]);
        let a2 = w.column(0, array(1));
        let derived = w.array_call("ARRAY_TRANSPOSE", array(1), &[a2], &[]);
        let slow = w.array_call(op, SqlType::DOUBLE, &[derived], &[]);
        let rf = add_root(&mut w, fast);
        let rs = add_root(&mut w, slow);
        pairs_f64.push((op, rf, rs));
    }
    {
        let a = w.column(0, array(1));
        let fast = w.array_call("ARRAY_COUNT", SqlType::INT, &[a], &[]);
        let a2 = w.column(0, array(1));
        let derived = w.array_call("ARRAY_TRANSPOSE", array(1), &[a2], &[]);
        let slow = w.array_call("ARRAY_COUNT", SqlType::INT, &[derived], &[]);
        let rf = add_root(&mut w, fast);
        let rs = add_root(&mut w, slow);
        pairs_i32.push(("ARRAY_COUNT", rf, rs));
    }
    // ARRAY_SUBSCRIPT (1D element access)
    for idx in [1i64, 2, -1, 100] {
        let a = w.column(0, array(1));
        let k = w.long(idx);
        let fast = w.array_call("ARRAY_SUBSCRIPT", SqlType::DOUBLE, &[a, k], &[7]);
        let a2 = w.column(0, array(1));
        let derived = w.array_call("ARRAY_TRANSPOSE", array(1), &[a2], &[]);
        let k2 = w.long(idx);
        let slow = w.array_call("ARRAY_SUBSCRIPT", SqlType::DOUBLE, &[derived, k2], &[7]);
        let rf = add_root(&mut w, fast);
        let rs = add_root(&mut w, slow);
        pairs_f64.push(("ARRAY_SUBSCRIPT", rf, rs));
    }
    // ARRAY_EQ
    {
        let a = w.column(0, array(1));
        let b = w.column(1, array(1));
        let fast = w.call("ARRAY_EQ", SqlType::BOOLEAN, &[a, b]);
        let a2 = w.column(0, array(1));
        let b2 = w.column(1, array(1));
        let da = w.array_call("ARRAY_TRANSPOSE", array(1), &[a2], &[]);
        let db = w.array_call("ARRAY_TRANSPOSE", array(1), &[b2], &[]);
        let slow = w.call("ARRAY_EQ", SqlType::BOOLEAN, &[da, db]);
        let rf = add_root(&mut w, fast);
        let rs = add_root(&mut w, slow);
        pairs_u8.push(("ARRAY_EQ", rf, rs));
    }
    // Binary ops (including 1-element broadcasting), ARRAY_NEG, ARRAY_ROUND,
    // ARRAY_CUM_SUM, ARRAY_REVERSE, ARRAY_SORT, and ARRAY_ELEMENTWISE
    for op in ["ARRAY_ADD", "ARRAY_SUB", "ARRAY_MUL", "ARRAY_DIV"] {
        let a = w.column(0, array(1));
        let b = w.column(1, array(1));
        let fast = w.array_call(op, array(1), &[a, b], &[0, 1024]);
        let a2 = w.column(0, array(1));
        let b2 = w.column(1, array(1));
        let da = w.array_call("ARRAY_TRANSPOSE", array(1), &[a2], &[]);
        let db = w.array_call("ARRAY_TRANSPOSE", array(1), &[b2], &[]);
        let slow = w.array_call(op, array(1), &[da, db], &[0, 1024]);
        let rf = add_root(&mut w, fast);
        let rs = add_root(&mut w, slow);
        pairs_arr.push((op, rf, rs));
    }
    for op in ["ARRAY_NEG", "ARRAY_CUM_SUM", "ARRAY_REVERSE", "ARRAY_SORT"] {
        let a = w.column(0, array(1));
        let fast = w.array_call(op, array(1), &[a], &[1024]);
        let a2 = w.column(0, array(1));
        let da = w.array_call("ARRAY_TRANSPOSE", array(1), &[a2], &[]);
        let slow = w.array_call(op, array(1), &[da], &[1024]);
        let rf = add_root(&mut w, fast);
        let rs = add_root(&mut w, slow);
        pairs_arr.push((op, rf, rs));
    }
    for func in [0i64, 1, 2, 3] {
        let a = w.column(0, array(1));
        let b = w.column(1, array(1));
        let fast = w.array_call("ARRAY_ELEMENTWISE", array(1), &[a, b], &[func, 0, 1024]);
        let a2 = w.column(0, array(1));
        let b2 = w.column(1, array(1));
        let da = w.array_call("ARRAY_TRANSPOSE", array(1), &[a2], &[]);
        let db = w.array_call("ARRAY_TRANSPOSE", array(1), &[b2], &[]);
        let slow = w.array_call("ARRAY_ELEMENTWISE", array(1), &[da, db], &[func, 0, 1024]);
        let rf = add_root(&mut w, fast);
        let rs = add_root(&mut w, slow);
        pairs_arr.push(("ARRAY_ELEMENTWISE", rf, rs));
    }

    let mut st = state(&w, &tas);
    st.open().unwrap();
    // SAFETY: columns outlive evaluation.
    unsafe { st.evaluate(&[a_col.desc(), b_col.desc()], n) }.unwrap();
    assert!(st.errors().is_empty(), "errors: {:?}", st.errors());

    for (name, r_fast, r_slow) in pairs_f64 {
        let fast = values::<f64>(&st.outputs()[r_fast], n);
        let slow = values::<f64>(&st.outputs()[r_slow], n);
        for i in 0..n {
            assert_eq!(
                fast[i].to_bits(),
                slow[i].to_bits(),
                "{name} row {i}: fast={} slow={}",
                fast[i],
                slow[i]
            );
        }
    }
    for (name, r_fast, r_slow) in pairs_i32 {
        assert_eq!(
            values::<i32>(&st.outputs()[r_fast], n),
            values::<i32>(&st.outputs()[r_slow], n),
            "{name}"
        );
    }
    for (name, r_fast, r_slow) in pairs_u8 {
        assert_eq!(
            values::<u8>(&st.outputs()[r_fast], n),
            values::<u8>(&st.outputs()[r_slow], n),
            "{name}"
        );
    }
    for (name, r_fast, r_slow) in pairs_arr {
        let fast: Vec<Cell> = read_arrays(&st.outputs()[r_fast], n, 1)
            .into_iter()
            .map(shaped)
            .collect();
        let slow: Vec<Cell> = read_arrays(&st.outputs()[r_slow], n, 1)
            .into_iter()
            .map(shaped)
            .collect();
        assert_eq!(fast, slow, "{name}");
    }
}

/// Covers Review Round-1 Test Gap #25 for 1D array fast paths & fallbacks:
/// - Non-contiguous strided 1D fallback (`arr2d[:, 1]`, `stride > 1`) across all `tiers()`
/// - Missing fast-path ops: `ARRAY_ROUND` (incl. NULL array + fallible `places` under `Op::Guarded`),
///   scalar-array arith (`scalar op arr` and `arr op scalar`), `ARRAY_DOT_PRODUCT` (equal + mismatch error),
///   `ARRAY_SCALAR_DOT_PRODUCT`, `L2PRICE_ARRAY` (incl. mismatch error), `ARRAY_EQ` negated (`!=`),
///   `ARRAY_SORT` with `(desc, nulls_first)` combinations
/// - `ARRAY_SUBSCRIPT` 1D errors (`0`, `LONG_NULL`, `i64` overflow, `-100`)
/// - Malformed 1D entries & `Limit::check_1d` (`ArrayTooLarge`)
#[test]
fn review_round1_1d_array_edge_cases() {
    let tas = TestAllocatorState::new();

    // 1. Non-contiguous strided 1D fallback (`arr2d[:, 1]`, stride == 3) across all `tiers()`!
    {
        // Build 2D arrays of shape [4, 3]: column 1 is `[1.0, 4.0, 7.0, 10.0]` with stride 3!
        let m_col = Column::shaped_arrays(
            &[
                Some((
                    vec![4, 3],
                    vec![0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 11.0],
                )),
                Some((
                    vec![4, 3],
                    vec![
                        10.0,
                        f64::NAN,
                        20.0,
                        30.0,
                        -2.5,
                        40.0,
                        50.0,
                        6.5,
                        60.0,
                        70.0,
                        1.0,
                        80.0,
                    ],
                )),
                None,
            ],
            array(2),
        );
        // Expected contiguous 1D column matching `m[:, 2]` (1-based index 2 -> 0-based col 1):
        let c1_rows: Vec<Option<Vec<f64>>> = vec![
            Some(vec![1.0, 4.0, 7.0, 10.0]),
            Some(vec![f64::NAN, -2.5, 6.5, 1.0]),
            None,
        ];
        let c1_col = Column::arrays(&c1_rows, array(1));
        let b_rows: Vec<Option<Vec<f64>>> = vec![
            Some(vec![2.0, 3.0, 4.0, 5.0]),
            Some(vec![1.0, 2.0, 3.0, 4.0]),
            Some(vec![1.0, 2.0, 3.0, 4.0]),
        ];
        let b_col = Column::arrays(&b_rows, array(1));
        let targets: Vec<f64> = vec![5.0, 5.0, 5.0];
        let scalars: Vec<f64> = vec![2.5, -1.5, 3.0];
        let places: Vec<i32> = vec![1, 2, 0];

        let mut w = Writer::default();
        let make_strided = |w: &mut Writer| -> u16 {
            let m = w.column(0, array(2));
            let all = w.range(1, i64::MAX);
            let col2 = w.long(2);
            w.array_call("ARRAY_SUBSCRIPT", array(1), &[m, all, col2], &[1, 2])
        };

        let mut f64_pairs = Vec::new();
        let mut u8_pairs = Vec::new();
        let mut arr_pairs = Vec::new();
        let mut root_id = 0usize;
        let mut add = |w: &mut Writer, instr: u16| -> usize {
            w.root(instr);
            let r = root_id;
            root_id += 1;
            r
        };

        for op in [
            "ARRAY_SUM",
            "ARRAY_AVG",
            "ARRAY_MAX",
            "ARRAY_MIN",
            "ARRAY_STDDEV_POP",
        ] {
            let s = make_strided(&mut w);
            let c = w.column(1, array(1));
            let i1 = w.array_call(op, SqlType::DOUBLE, &[s], &[]);
            let i2 = w.array_call(op, SqlType::DOUBLE, &[c], &[]);
            let r1 = add(&mut w, i1);
            let r2 = add(&mut w, i2);
            f64_pairs.push((op, r1, r2));
        }
        {
            let s = make_strided(&mut w);
            let c = w.column(1, array(1));
            let b1 = w.column(2, array(1));
            let b2 = w.column(2, array(1));
            let i1 = w.array_call("ARRAY_DOT_PRODUCT", SqlType::DOUBLE, &[s, b1], &[1]);
            let i2 = w.array_call("ARRAY_DOT_PRODUCT", SqlType::DOUBLE, &[c, b2], &[1]);
            let r1 = add(&mut w, i1);
            let r2 = add(&mut w, i2);
            f64_pairs.push(("ARRAY_DOT_PRODUCT", r1, r2));
        }
        {
            let s = make_strided(&mut w);
            let c = w.column(1, array(1));
            let sc1 = w.column(4, SqlType::DOUBLE);
            let sc2 = w.column(4, SqlType::DOUBLE);
            let i1 = w.array_call("ARRAY_SCALAR_DOT_PRODUCT", SqlType::DOUBLE, &[s, sc1], &[]);
            let i2 = w.array_call("ARRAY_SCALAR_DOT_PRODUCT", SqlType::DOUBLE, &[c, sc2], &[]);
            let r1 = add(&mut w, i1);
            let r2 = add(&mut w, i2);
            f64_pairs.push(("ARRAY_SCALAR_DOT_PRODUCT", r1, r2));
        }
        {
            let t1 = w.column(3, SqlType::DOUBLE);
            let s = make_strided(&mut w);
            let p1 = w.column(2, array(1));
            let t2 = w.column(3, SqlType::DOUBLE);
            let c = w.column(1, array(1));
            let p2 = w.column(2, array(1));
            let i1 = w.array_call("L2PRICE_ARRAY", SqlType::DOUBLE, &[t1, s, p1], &[1, 2]);
            let i2 = w.array_call("L2PRICE_ARRAY", SqlType::DOUBLE, &[t2, c, p2], &[1, 2]);
            let r1 = add(&mut w, i1);
            let r2 = add(&mut w, i2);
            f64_pairs.push(("L2PRICE_ARRAY", r1, r2));
        }
        // ARRAY_EQ negated (!=)
        {
            let s = make_strided(&mut w);
            let b1 = w.column(2, array(1));
            let c = w.column(1, array(1));
            let b2 = w.column(2, array(1));
            let i1 = w.instr(
                "ARRAY_EQ",
                flags::NEGATED,
                SqlType::BOOLEAN,
                &[s, b1],
                &[array(1).code() as i64, array(1).code() as i64],
            );
            let i2 = w.instr(
                "ARRAY_EQ",
                flags::NEGATED,
                SqlType::BOOLEAN,
                &[c, b2],
                &[array(1).code() as i64, array(1).code() as i64],
            );
            let r1 = add(&mut w, i1);
            let r2 = add(&mut w, i2);
            u8_pairs.push(("ARRAY_NEQ", r1, r2));
        }
        // Scalar-array arith (both orders) + ARRAY_ROUND (const & col) + ARRAY_SORT (all 4 combos) + ARRAY_CUM_SUM
        for op in ["ARRAY_ADD", "ARRAY_SUB", "ARRAY_MUL", "ARRAY_DIV"] {
            let s = make_strided(&mut w);
            let sc1 = w.column(4, SqlType::DOUBLE);
            let c = w.column(1, array(1));
            let sc2 = w.column(4, SqlType::DOUBLE);
            let i1 = w.array_call(op, array(1), &[s, sc1], &[1, LIMIT]);
            let i2 = w.array_call(op, array(1), &[c, sc2], &[1, LIMIT]);
            let r1 = add(&mut w, i1);
            let r2 = add(&mut w, i2);
            arr_pairs.push((op, r1, r2));

            let sc3 = w.column(4, SqlType::DOUBLE);
            let s2 = make_strided(&mut w);
            let sc4 = w.column(4, SqlType::DOUBLE);
            let c2 = w.column(1, array(1));
            let i3 = w.array_call(op, array(1), &[sc3, s2], &[1, LIMIT]);
            let i4 = w.array_call(op, array(1), &[sc4, c2], &[1, LIMIT]);
            let r3 = add(&mut w, i3);
            let r4 = add(&mut w, i4);
            arr_pairs.push((op, r3, r4));
        }
        {
            let s = make_strided(&mut w);
            let k1 = w.int(1);
            let c = w.column(1, array(1));
            let k2 = w.int(1);
            let i1 = w.array_call("ARRAY_ROUND", array(1), &[s, k1], &[LIMIT]);
            let i2 = w.array_call("ARRAY_ROUND", array(1), &[c, k2], &[LIMIT]);
            let r1 = add(&mut w, i1);
            let r2 = add(&mut w, i2);
            arr_pairs.push(("ARRAY_ROUND_const", r1, r2));

            let s2 = make_strided(&mut w);
            let p1 = w.column(5, SqlType::INT);
            let c2 = w.column(1, array(1));
            let p2 = w.column(5, SqlType::INT);
            let i3 = w.array_call("ARRAY_ROUND", array(1), &[s2, p1], &[LIMIT]);
            let i4 = w.array_call("ARRAY_ROUND", array(1), &[c2, p2], &[LIMIT]);
            let r3 = add(&mut w, i3);
            let r4 = add(&mut w, i4);
            arr_pairs.push(("ARRAY_ROUND_col", r3, r4));
        }
        for (desc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
            let s = make_strided(&mut w);
            let d1 = w.flag(desc);
            let nf1 = w.flag(nulls_first);
            let c = w.column(1, array(1));
            let d2 = w.flag(desc);
            let nf2 = w.flag(nulls_first);
            let i1 = w.array_call("ARRAY_SORT", array(1), &[s, d1, nf1], &[LIMIT]);
            let i2 = w.array_call("ARRAY_SORT", array(1), &[c, d2, nf2], &[LIMIT]);
            let r1 = add(&mut w, i1);
            let r2 = add(&mut w, i2);
            arr_pairs.push(("ARRAY_SORT_flags", r1, r2));
        }
        {
            let s = make_strided(&mut w);
            let c = w.column(1, array(1));
            let i1 = w.array_call("ARRAY_CUM_SUM", array(1), &[s], &[LIMIT]);
            let i2 = w.array_call("ARRAY_CUM_SUM", array(1), &[c], &[LIMIT]);
            let r1 = add(&mut w, i1);
            let r2 = add(&mut w, i2);
            arr_pairs.push(("ARRAY_CUM_SUM", r1, r2));
        }

        let descs = [
            m_col.desc(),
            c1_col.desc(),
            b_col.desc(),
            fixed(SqlType::DOUBLE, &targets),
            fixed(SqlType::DOUBLE, &scalars),
            fixed(SqlType::INT, &places),
        ];
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            // SAFETY: columns outlive evaluation.
            unsafe { st.evaluate(&descs, 3) }.unwrap();
            assert!(
                st.errors().is_empty(),
                "strided 1D errors: {:?}",
                st.errors()
            );
            for &(name, r1, r2) in &f64_pairs {
                let v1 = values::<f64>(&st.outputs()[r1], 3);
                let v2 = values::<f64>(&st.outputs()[r2], 3);
                for i in 0..3 {
                    assert_eq!(v1[i].to_bits(), v2[i].to_bits(), "{name} row={i}");
                }
            }
            for &(name, r1, r2) in &u8_pairs {
                assert_eq!(
                    values::<u8>(&st.outputs()[r1], 3),
                    values::<u8>(&st.outputs()[r2], 3),
                    "{name}"
                );
            }
            for &(name, r1, r2) in &arr_pairs {
                let v1: Vec<Cell> = read_arrays(&st.outputs()[r1], 3, 1)
                    .into_iter()
                    .map(shaped)
                    .collect();
                let v2: Vec<Cell> = read_arrays(&st.outputs()[r2], 3, 1)
                    .into_iter()
                    .map(shaped)
                    .collect();
                assert_eq!(v1, v2, "{name}");
            }
        }
    }

    // 2. Finding #12 regression: ARRAY_ROUND with NULL 1D array + fallible `places` under Op::Guarded
    //    must NOT trigger the `places` error on the NULL array row!
    {
        use crate::kernel::expr::tests::layouts::utf16;
        let a_col = Column::arrays(&[None, Some(vec![1.25, 2.75])], array(1));
        let bad_txt = Column::strings(&[Some(utf16("not_an_int")), Some(utf16("0"))]);
        let mut w = Writer::default();
        let a = w.column(0, array(1));
        let txt = w.column(1, SqlType::STRING);
        let places = w.instr(
            "CAST",
            0,
            SqlType::INT,
            &[txt],
            &[SqlType::STRING.code() as i64],
        );
        let rnd = w.array_call("ARRAY_ROUND", array(1), &[a, places], &[LIMIT]);
        w.root(rnd);
        let mut st = state(&w, &tas);
        st.open().unwrap();
        // SAFETY: columns outlive evaluation.
        unsafe { st.evaluate(&[a_col.desc(), bad_txt.desc()], 2) }.unwrap();
        assert!(
            st.errors().is_empty(),
            "ARRAY_ROUND must guard fallible places when array is NULL, got: {:?}",
            st.errors()
        );
        let out: Vec<Cell> = read_arrays(&st.outputs()[0], 2, 1)
            .into_iter()
            .map(shaped)
            .collect();
        assert_eq!(out[0], Cell::Null);
        assert_eq!(out[1], doubles(&[2], &[1.0, 3.0]));
    }

    // 3. Error paths on 1D fast paths:
    //    - ARRAY_DOT_PRODUCT length mismatch (`ArrayShapesDiffer`)
    //    - L2PRICE_ARRAY length mismatch (`ArrayPriceCount`)
    //    - ARRAY_SUBSCRIPT (`0` -> `ArrayIndexZero`, `LONG_NULL` -> NaN, `1 << 40` -> `ArrayIndexOverflow`, `-100` -> NaN)
    //    - `Limit::check_1d` (`ArrayTooLarge`)
    {
        let a = Column::arrays(&[Some(vec![1.0, 2.0, 3.0])], array(1));
        let b_short = Column::arrays(&[Some(vec![1.0, 2.0])], array(1));
        let t = fixed(SqlType::DOUBLE, &[1.0f64]);

        // ARRAY_DOT_PRODUCT mismatch
        let mut w_dp = Writer::default();
        let ca = w_dp.column(0, array(1));
        let cb = w_dp.column(1, array(1));
        let dp = w_dp.array_call("ARRAY_DOT_PRODUCT", SqlType::DOUBLE, &[ca, cb], &[17]);
        w_dp.root(dp);
        let mut st = state(&w_dp, &tas);
        st.open().unwrap();
        unsafe { st.evaluate(&[a.desc(), b_short.desc()], 1) }.unwrap();
        assert_eq!(st.errors().len(), 1);
        assert_eq!(st.errors()[0].kind, ErrorKind::ArrayShapesDiffer as u16);

        // L2PRICE_ARRAY mismatch
        let mut w_l2 = Writer::default();
        let ct = w_l2.column(0, SqlType::DOUBLE);
        let cs = w_l2.column(1, array(1));
        let cp = w_l2.column(2, array(1));
        let l2 = w_l2.array_call("L2PRICE_ARRAY", SqlType::DOUBLE, &[ct, cs, cp], &[21, 29]);
        w_l2.root(l2);
        let mut st_l2 = state(&w_l2, &tas);
        st_l2.open().unwrap();
        unsafe { st_l2.evaluate(&[t, a.desc(), b_short.desc()], 1) }.unwrap();
        assert_eq!(st_l2.errors().len(), 1);
        assert_eq!(st_l2.errors()[0].kind, ErrorKind::ArrayPriceCount as u16);

        // ARRAY_SUBSCRIPT 1D errors & edge indices
        let a4 = Column::arrays(
            &[
                Some(vec![10.0, 20.0]),
                Some(vec![10.0, 20.0]),
                Some(vec![10.0, 20.0]),
                Some(vec![10.0, 20.0]),
            ],
            array(1),
        );
        let idxs = vec![0i64, LONG_NULL, 1i64 << 40, -100];
        let mut w_sub = Writer::default();
        let ca = w_sub.column(0, array(1));
        let ci = w_sub.column(1, SqlType::LONG);
        let sub = w_sub.array_call("ARRAY_SUBSCRIPT", SqlType::DOUBLE, &[ca, ci], &[33]);
        w_sub.root(sub);
        let mut st_sub = state(&w_sub, &tas);
        st_sub.open().unwrap();
        unsafe { st_sub.evaluate(&[a4.desc(), fixed(SqlType::LONG, &idxs)], 4) }.unwrap();
        let sub_vals = values::<f64>(&st_sub.outputs()[0], 4);
        assert!(sub_vals[1].is_nan());
        assert!(sub_vals[3].is_nan());
        assert_eq!(st_sub.errors().len(), 2);
        assert_eq!(
            (st_sub.errors()[0].row, st_sub.errors()[0].kind),
            (0, ErrorKind::ArrayIndexZero as u16)
        );
        assert_eq!(
            (st_sub.errors()[1].row, st_sub.errors()[1].kind),
            (2, ErrorKind::ArrayIndexOverflow as u16)
        );

        // Limit::check_1d (`ArrayTooLarge`) with limit = 2 on a 3-element 1D array!
        for op in ["ARRAY_NEG", "ARRAY_CUM_SUM", "ARRAY_REVERSE", "ARRAY_SORT"] {
            let mut w_lim = Writer::default();
            let ca = w_lim.column(0, array(1));
            let res = w_lim.array_call(op, array(1), &[ca], &[2]);
            w_lim.root(res);
            let mut st_lim = state(&w_lim, &tas);
            st_lim.open().unwrap();
            unsafe { st_lim.evaluate(&[a.desc()], 1) }.unwrap();
            assert_eq!(st_lim.errors().len(), 1, "Limit::check_1d {op}");
            assert_eq!(
                st_lim.errors()[0].kind,
                ErrorKind::ArrayTooLarge as u16,
                "Limit::check_1d {op}"
            );
        }
    }

    // 4. Malformed 1D entries (size < 4, huge len overflowing size, start < 4, negative len)
    //    must pass 8-byte alignment in `ArrayEntries::view`, fall back from `Array::read_1d_entry`
    //    to `Array::read`, and return a `"malformed array"` `KernelError`.
    {
        let make_aligned_buf = |len: i32| -> [u64; 4] {
            let b = len.to_le_bytes();
            let w0 = u64::from_ne_bytes([b[0], b[1], b[2], b[3], 0, 0, 0, 0]);
            [w0, 0, 0, 0]
        };
        let cases: [(&str, [u64; 4], u64); 4] = [
            // Truncated entry: size = 2 (< 4)
            ("size < 4", make_aligned_buf(0), 2),
            // Huge element count (`len = 1_000_000`, `size = 16`): `elem_bytes > size`
            ("huge len", make_aligned_buf(1_000_000), 16),
            // `len = 1`, `size = 11`: `elem_bytes = 8 <= 11`, `start = 3 < 4`
            ("start < 4", make_aligned_buf(1), 11),
            // Negative element count (`len = -1`, `size = 16`)
            ("negative len", make_aligned_buf(-1), 16),
        ];
        let mut w = Writer::default();
        let c = w.column(0, array(1));
        let sum = w.array_call("ARRAY_SUM", SqlType::DOUBLE, &[c], &[]);
        w.root(sum);
        let mut st = state(&w, &tas);
        st.open().unwrap();
        for (label, data_words, entry_size) in &cases {
            let aux: [u64; 2] = [0u64, *entry_size];
            let desc = ColumnDesc {
                layout: layout::ARRAY,
                ty: array(1).code(),
                data: data_words.as_ptr() as u64,
                data_size: (data_words.len() * 8) as u64,
                aux: aux.as_ptr() as u64,
                aux_size: 16,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            // SAFETY: 8-byte aligned malformed buffers are readable up to `data_size` / `aux_size`.
            let err = unsafe { st.evaluate(&[desc], 1) }.unwrap_err();
            assert!(
                err.to_string().contains("malformed array"),
                "expected malformed array error for {label}, got: {err}"
            );
        }
    }
}
