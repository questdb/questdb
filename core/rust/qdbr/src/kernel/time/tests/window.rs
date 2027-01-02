/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! WINDOW JOIN over a collected right side, and over slices of a table.

use super::table::{key_parts, TableCase};
use super::*;
use crate::allocator::AcVec;
use crate::kernel::agg::create::{aggregate, Function};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::types::Views;
use crate::kernel::agg::{State, States};
use crate::kernel::error::KernelErrorKind;
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{ColumnReader, RowBatch};
use crate::kernel::simd::Tier;
use crate::kernel::time::asof::{AsofParts, Nearest};
use crate::kernel::time::reach::{Reach, Unit};
use crate::kernel::time::side::{Side, SideDriver};
use crate::kernel::time::table::frames::FrameRows;
use crate::kernel::time::table::pairs::PairColumns;
use crate::kernel::time::table::TableAsofDriver;
use crate::kernel::time::window::driver::WindowDriver;
use crate::kernel::time::window::frames::{FrameParts, Prevailing};
use crate::kernel::time::window::pairs::PairParts;
use crate::kernel::time::window::prevailing::PrevailingParts;
use crate::kernel::time::window::slice_rows::{SliceParts, SliceSpec};
use crate::kernel::time::window::{Source, WindowCall, WindowSpec};
use crate::kernel::BATCH_ROWS;
use std::collections::HashSet;
use std::ops::Range;

/// An aggregate call.
#[derive(Copy, Clone)]
struct Call {
    function: Function,
    /// The arguments, by their index in [`VALUES`].
    args: &'static [u32],
    result: SqlType,
    params: &'static [i64],
    /// Whether the call takes only the rows that [`Pairing::keeps`], see [`CONDITION`].
    is_filtered: bool,
}

const fn call(function: Function, args: &'static [u32], result: SqlType) -> Call {
    Call {
        function,
        args,
        result,
        params: &[],
        is_filtered: false,
    }
}

const DECIMAL: SqlType = SqlType::decimal(76, 0);
/// The DECIMAL of a test is a number times 2^192, so it has its value in its first word, and
/// this is the largest one of 76 digits.
const MOST_UNITS: i64 = 1_593_091_911_132_452_277;

/// The columns of the right side behind its key and its time, and then the sum of
/// [`LEFT_VALUE`] and the first of them, which only a join with pairs has.
const VALUES: [SqlType; 7] = [
    SqlType::LONG,
    SqlType::DOUBLE,
    SqlType::VARCHAR,
    SqlType::SYMBOL,
    DECIMAL,
    SqlType::DOUBLE,
    SqlType::LONG,
];
/// The number of them that the right side has.
const RIGHT_VALUES: usize = 6;
/// The place behind them of the condition that a join with pairs has.
const CONDITION: u32 = VALUES.len() as u32;
/// Where the query has every call.
const POSITION: i32 = 7;
const TICKS: Unit = Unit { length: 1, per: 1 };
const PAIR_SUM: &[u32] = &[6];

const FIXED: [Call; 11] = [
    call(Function::CountStar, &[], SqlType::LONG),
    call(Function::Count, &[0], SqlType::LONG),
    call(Function::Sum, &[0], SqlType::LONG),
    call(Function::Sum, &[1], SqlType::DOUBLE),
    call(Function::Min, &[1], SqlType::DOUBLE),
    call(Function::Max, &[0], SqlType::LONG),
    call(Function::First, &[0], SqlType::LONG),
    call(Function::Last, &[1], SqlType::DOUBLE),
    call(Function::Last, &[3], SqlType::SYMBOL),
    call(Function::Sum, &[4], DECIMAL),
    call(Function::IsOrdered, &[0], SqlType::BOOLEAN),
];
const GROWING: [Call; 2] = [
    call(Function::CountDistinct, &[0], SqlType::LONG),
    call(Function::First, &[2], SqlType::VARCHAR),
];

/// A DECIMAL of so many units, or NULL.
fn decimal(units: i64) -> Cell {
    Some([units.to_le_bytes(), [0; 8], [0; 8], [0; 8]].concat())
}

fn units_of(cell: &Cell) -> i64 {
    i64::from_le_bytes(cell.as_ref().unwrap()[..8].try_into().unwrap())
}

/// What a call makes of the rows of a window, in their order, or `None` when the sum of its
/// decimals does not fit into 256 bits.
fn total(call: Call, rows: &[&Row]) -> Option<Cell> {
    let argument = call.args.first().copied().unwrap_or(0) as usize;
    let (own, ty) = (VALUES[argument], call.result);
    let cells = || rows.iter().map(|row| &row[argument + 2]);
    let present = || cells().filter(|cell| !is_null(own, cell));
    let longs = || present().map(time_of);
    let double = |cell: &Cell| f64::from_bits(time_of(cell) as u64);
    let doubles = || present().map(double);
    let of_double = |value: Option<f64>| value.map_or(null_of(ty), |v| long(v.to_bits() as i64));
    let of_long = |value: Option<i64>| value.map_or(null_of(ty), long);
    Some(match (call.function, own) {
        (Function::CountStar, _) => long(rows.len() as i64),
        (Function::Count, _) => long(present().count() as i64),
        (Function::Sum, SqlType::LONG) => of_long(longs().reduce(|a, b| a + b)),
        (Function::Sum, SqlType::DOUBLE) => of_double(doubles().reduce(|a, b| a + b)),
        (Function::Sum, _) => {
            let mut units = present().map(units_of);
            let first = units.next().unwrap_or(i64::MIN);
            match units.try_fold(first, i64::checked_add)? {
                sum if sum != i64::MIN && sum.abs() > MOST_UNITS => failed(0),
                sum => decimal(sum),
            }
        }
        (Function::Min, SqlType::DOUBLE) => of_double(doubles().reduce(f64::min)),
        (Function::Max, SqlType::LONG) => of_long(longs().max()),
        (Function::First, _) => cells().next().cloned().unwrap_or(null_of(ty)),
        (Function::Last, _) => cells().next_back().cloned().unwrap_or(null_of(ty)),
        (Function::CountDistinct, SqlType::LONG) => {
            long(longs().collect::<HashSet<_>>().len() as i64)
        }
        // NULL is the smallest value
        (Function::IsOrdered, _) => {
            let values: Vec<i64> = cells().map(time_of).collect();
            Some(vec![values.is_sorted() as u8])
        }
        _ => at_once(call, rows),
    })
}

/// What the aggregate of a call makes of the rows of a window when it reads them at once,
/// without blocks and pieces. The tests of the aggregates compare that with references.
fn at_once(call: Call, rows: &[&Row]) -> Cell {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let types: Vec<SqlType> = call.args.iter().map(|&arg| VALUES[arg as usize]).collect();
    let args = |row: &&Row| {
        call.args
            .iter()
            .map(|&arg| row[arg as usize + 2].clone())
            .collect()
    };
    let rng = &mut StdRng::seed_from_u64(0);
    let relation = Relation::new(types.clone(), rows.iter().map(args).collect(), 9, rng);
    let batch = relation.batch(&relation.rows, rng);
    let own = crate::kernel::agg::create::Call {
        function: call.function,
        args: &types,
        result: call.result,
        params: call.params,
        allocator,
    };
    let aggregate = aggregate::<Views>(&own, Tier::detect()).unwrap();
    let mut heap = Heap::new(allocator.clone());
    let mut copies = vec![];
    for (at, desc) in batch.descs.iter().enumerate() {
        let mut reader = ColumnReader::new(types[at], allocator).unwrap();
        // SAFETY: the batch lives as long as its vectors.
        unsafe { reader.read(desc, at as u32, rows.len(), Tier::detect()) }.unwrap();
        let vector = reader.vector();
        let mut copy = OwnedVector::new(vector.width(), allocator.clone());
        let bytes = copy.dense_bytes(rows.len()).unwrap();
        bytes.copy_from_slice(&vector.bytes()[..bytes.len()]);
        copy.vector_mut().set_symbols(vector.symbols().copied());
        copies.push(copy);
        if at == 0 {
            // SAFETY: as above.
            heap.dictionary = unsafe { Symbols::at(desc.symbols) }.unwrap();
        }
    }
    let mut tokens = OwnedVector::new(8, allocator.clone());
    let numbered = tokens.dense::<i64>(rows.len()).unwrap();
    numbered
        .iter_mut()
        .enumerate()
        .for_each(|(at, token)| *token = at as i64);
    copies.push(tokens);
    let alias = |copy: &OwnedVector| {
        let mut vector = Vector::new(copy.width());
        // SAFETY: the copies outlive the vectors.
        unsafe { vector.alias(copy) };
        vector
    };
    let vectors: Vec<_> = copies.iter().map(alias).collect();
    let mut state = vec![0u64; aggregate.state_size().div_ceil(8).max(1)];
    let base = [state.as_mut_ptr() as u64];
    let mut result = OwnedVector::new(call.result.vector_width().unwrap(), allocator.clone());
    let mut errors = CellErrors::new(allocator.clone());
    // SAFETY: the state is memory of its own, of the size that the aggregate asks for.
    let states = unsafe { States::new(&base, 0) };
    aggregate.init(states);
    if !rows.is_empty() {
        let own = unsafe { State::at(state.as_mut_ptr().cast()) };
        aggregate
            .update_all(&vectors, Sel::All(rows.len()), own, &mut heap)
            .unwrap();
    }
    aggregate
        .finish(states, &mut result, &mut heap, &mut errors)
        .unwrap();
    assert!(errors.records().is_empty());
    if call.result.is_variable() {
        let view = result.values::<View>().unwrap()[0];
        // SAFETY: the text lies in the batch, in the vector or in the heap.
        return (!view.is_null()).then(|| unsafe { view.bytes(call.result) }.to_vec());
    }
    Some(result.bytes()[..result.width()].to_vec())
}

/// What a join evaluates for a pair of rows.
#[derive(Copy, Clone, Debug)]
pub struct Pairing {
    /// Whether only pairs count whose left value is less than the right one.
    pub has_filter: bool,
    /// Unless this is 0, one of so many pairs passes instead, whatever their order is.
    pub share: i64,
    /// The filter fails where the sum of both is a multiple of this, unless that is 0.
    pub fails_at: i64,
}

/// The value of the left side that pairs read.
const LEFT_VALUE: usize = 5;

impl Pairing {
    /// Whether the pair of a left value and a right one passes the filter, or `None` when
    /// that fails.
    pub fn passes(&self, left: &Cell, right: &Cell) -> Option<bool> {
        if !self.has_filter {
            return Some(true);
        }
        if is_failed(left) || is_failed(right) {
            return None;
        }
        let (a, b) = (as_long(left).unwrap(), as_long(right).unwrap());
        if self.fails_at != 0 && a.wrapping_add(b) % self.fails_at == 0 {
            return None;
        }
        let passes = match self.share {
            0 => a < b,
            share => (a.wrapping_mul(7_919) ^ b.wrapping_mul(104_729)).rem_euclid(share) == 0,
        };
        Some(a != i64::MIN && b != i64::MIN && passes)
    }

    fn sum(left: &Cell, right: &Cell) -> Cell {
        if let Some(cell) = [left, right].into_iter().find(|cell| is_failed(cell)) {
            return cell.clone();
        }
        let (a, b) = (as_long(left).unwrap(), as_long(right).unwrap());
        long(if a == i64::MIN || b == i64::MIN {
            i64::MIN
        } else {
            a + b
        })
    }

    /// Whether the condition of a call keeps the pair of a right value, or `None` when it fails.
    fn keeps(right: &Cell) -> Option<bool> {
        let value = (!is_failed(right)).then(|| as_long(right).unwrap())?;
        Some(value != i64::MIN && value % 3 != 0)
    }

    /// The columns that a caller computes for pairs as a batch: the filter, the sum and the
    /// condition.
    fn evaluate(&self, pairs: &[ColumnDesc], rows: usize, rng: &mut StdRng) -> Batch {
        let mut cells = vec![];
        for (at, pair) in read(pairs, rows).iter().enumerate() {
            let boolean = |value: Option<bool>| match value {
                Some(value) => Some(vec![value as u8]),
                None => failed(at as i32),
            };
            cells.push(vec![
                boolean(self.passes(&pair[0], &pair[1])),
                Self::sum(&pair[0], &pair[1]),
                boolean(Self::keeps(&pair[1])),
            ]);
        }
        let types = vec![SqlType::BOOLEAN, SqlType::LONG, SqlType::BOOLEAN];
        let relation = Relation::new(types, cells, 3, rng);
        relation.batch(&relation.rows, rng)
    }
}

/// Two results that SQL takes for the same: all NaN are NULL, and the order of additions
/// rounds the sum of doubles.
fn is_same(ty: SqlType, a: &Cell, b: &Cell) -> bool {
    let is_near = || {
        let [a, b] = [a, b].map(|cell| f64::from_bits(time_of(cell) as u64));
        (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1.0)
    };
    a == b || is_null(ty, a) && is_null(ty, b) || ty == SqlType::DOUBLE && is_near()
}

/// The left side has the key, the time, a BOOLEAN, two reaches and a LONG.
struct WindowCase {
    left: Relation,
    right: RightCase,
    before: Reach,
    after: Reach,
    has_prevailing: bool,
    pairing: Option<Pairing>,
    calls: Vec<Call>,
    /// The most rows of a left batch.
    most: usize,
}

const TIME: u32 = 1;

impl WindowCase {
    fn new(
        key: Option<SqlType>,
        (left_unit, right_unit): (SqlType, SqlType),
        (left_rows, right_rows, keys): (usize, usize, u64),
        calls: &[Call],
        rng: &mut StdRng,
    ) -> Self {
        let ty = key.unwrap_or(SqlType::INT);
        let shape = |rng: &mut StdRng| {
            [Shape::Ascending, Shape::Late, Shape::Random][rng.random_range(0..3)]
        };
        let gap = |own: SqlType| if own == NANO { 3_000 } else { 3 };
        let own = shape(rng);
        let mut left = vec![];
        for time in times(left_rows, gap(left_unit), own, rng) {
            let reach = |rng: &mut StdRng| match rng.random_range(0..12) {
                0 => long(i64::MIN),
                1 => long(-20),
                _ => long(rng.random_range(0..150)),
            };
            left.push(vec![
                value(ty, rng.random_range(0..keys), false),
                long(time),
                Some(vec![(rng.random_range(0..5) > 0) as u8]),
                reach(rng),
                reach(rng),
                long(match rng.random_range(0..8) {
                    0 => i64::MIN,
                    _ => rng.random_range(-60..30),
                }),
            ]);
        }
        let own = shape(rng);
        let mut right = vec![];
        for time in times(right_rows, gap(right_unit), own, rng) {
            let is_null = |rng: &mut StdRng| rng.random_range(0..6) == 0;
            let whole = if is_null(rng) {
                i64::MIN
            } else {
                rng.random_range(-40..40)
            };
            let quarters = rng.random_range(-400..400) as f64 / 4.0;
            let double = if is_null(rng) { f64::NAN } else { quarters };
            right.push(vec![
                value(ty, rng.random_range(0..keys), false),
                long(time),
                long(whole),
                long(double.to_bits() as i64),
                value(SqlType::VARCHAR, rng.random_range(0..40), false),
                value(SqlType::SYMBOL, rng.random_range(0..9), false),
                decimal(if is_null(rng) {
                    i64::MIN
                } else {
                    rng.random_range(-40..40)
                }),
                // an approximate median takes no negative value
                long((rng.random_range(0..80) as f64 / 8.0).to_bits() as i64),
            ]);
        }
        let types = [
            ty,
            left_unit,
            SqlType::BOOLEAN,
            SqlType::LONG,
            SqlType::LONG,
            SqlType::LONG,
        ];
        let mut right_types = vec![ty, right_unit];
        right_types.extend(&VALUES[..RIGHT_VALUES]);
        let unit = if left_unit == NANO { 1_000 } else { 1 };
        let reach = |column: u32, rng: &mut StdRng| match rng.random_range(0..3) {
            0 => {
                let (length, per) =
                    [(1, 1), (3, 1), (-2, 1), (1, 7), (-1, 5)][rng.random_range(0..5)];
                Reach::Column(column, Unit { length, per })
            }
            1 => Reach::Constant(0),
            _ => Reach::Constant(unit * rng.random_range(-30..400)),
        };
        Self {
            left: Relation::new(types.to_vec(), left, 1, rng),
            right: RightCase {
                relation: Relation::new(right_types, right, 2, rng),
                keys: key.map(key_of).into_iter().collect(),
                time: TIME,
                output: vec![],
                dense: (2..2 + RIGHT_VALUES as u32).collect(),
            },
            before: reach(3, rng),
            after: reach(4, rng),
            has_prevailing: rng.random(),
            pairing: None,
            calls: calls.to_vec(),
            most: BATCH_ROWS,
        }
    }

    /// Has the join evaluate pairs of rows.
    fn with_pairs(mut self, pairing: Pairing) -> Self {
        self.pairing = Some(pairing);
        self
    }

    /// The rows of the window of a left row, in their order, each with the sum of the pair,
    /// or `None` when the filter fails for one that the join tests.
    fn window(&self, left: &Row, rows: &[&Row]) -> Option<Vec<Row>> {
        let units = (self.left.types[1], self.right.relation.types[1]);
        let reach = |reach: Reach| match reach {
            Reach::Constant(reach) => reach,
            Reach::Column(column, Unit { length, per }) => match time_of(&left[column as usize]) {
                i64::MIN => i64::MIN,
                count => {
                    let length = count.max(0) as i128 * length as i128 / per as i128;
                    length.clamp(-(i64::MAX as i128), i64::MAX as i128) as i64
                }
            },
        };
        let (before, after) = (reach(self.before), reach(self.after));
        let time = time_of(&left[1]);
        if time == i64::MIN || before == i64::MIN || after == i64::MIN {
            return Some(vec![]);
        }
        let scale = if units.0 == MICRO && units.1 == NANO {
            1_000i128
        } else {
            1i128
        };
        let from = (time as i128 - before as i128) * scale;
        let to = (time as i128 + after as i128) * scale;
        let row_time = |row: &Row| fine_exact(units.1, units.0, time_of(&row[1]));
        let passes = |row: &Row| match self.pairing {
            Some(pairing) => pairing.passes(&left[LEFT_VALUE], &row[2]),
            None => Some(true),
        };
        let own: Vec<&Row> = rows
            .iter()
            .copied()
            .filter(|&row| {
                has_same_key(
                    &self.right.keys,
                    (&self.left, left),
                    (&self.right.relation, row),
                )
            })
            .collect();
        // the last row before the window that passes, if any
        let prevailing = || {
            for row in own
                .iter()
                .rev()
                .filter(|row| row_time(row).is_some_and(|t| t < from))
            {
                if passes(row)? {
                    return Some(Some((*row).clone()));
                }
            }
            Some(None)
        };
        if to < from {
            return Some(vec![]);
        }
        let mut window = vec![];
        for row in own
            .iter()
            .filter(|row| row_time(row).is_some_and(|t| (from..=to).contains(&t)))
        {
            if passes(row)? {
                window.push((*row).clone());
            }
        }
        if self.has_prevailing
            && window
                .first()
                .is_none_or(|row| row_time(row).is_some_and(|t| t > from))
        {
            window.splice(..0, prevailing()?);
        }
        for row in window.iter_mut() {
            row.push(Pairing::sum(&left[LEFT_VALUE], &row[2]));
        }
        Some(window)
    }

    /// The rows of the join up to the first one that fails, and whether one does.
    fn expected(&self) -> (Vec<Row>, bool) {
        let mut rows: Vec<&Row> = self.right.relation.rows.iter().collect();
        // rows of one time stay in the order they came in
        rows.sort_by_key(|row| time_of(&row[1]));
        let mut expected = vec![];
        for left in &self.left.rows {
            let read = [self.before, self.after]
                .into_iter()
                .filter_map(|reach| match reach {
                    Reach::Column(column, _) => Some(column),
                    Reach::Constant(_) => None,
                });
            let key = (!self.right.keys.is_empty()).then_some(0);
            if is_failed_row(left, read.chain(key).chain([1])) {
                return (expected, true);
            }
            let Some(window) = self.window(left, &rows) else {
                return (expected, true);
            };
            let mut row = left.clone();
            for &call in &self.calls {
                let keeps =
                    |row: &&Row| !call.is_filtered || Pairing::keeps(&row[2]) != Some(false);
                let rows: Vec<&Row> = window.iter().filter(keeps).collect();
                if call.is_filtered && rows.iter().any(|row| is_failed(&row[2])) {
                    return (expected, true);
                }
                let mut cells = rows
                    .iter()
                    .flat_map(|row| call.args.iter().map(|&arg| &row[arg as usize + 2]));
                let fails = match call.function {
                    // reads no value but the first row's
                    Function::First => cells.next().is_some_and(is_failed),
                    // reads no value behind one out of order
                    Function::IsOrdered => {
                        let mut last = i64::MIN;
                        let mut read = cells.take_while(|cell| {
                            let is_ordered = is_failed(cell) || time_of(cell) >= last;
                            last = if is_failed(cell) { last } else { time_of(cell) };
                            is_ordered
                        });
                        read.any(is_failed)
                    }
                    _ => cells.any(is_failed),
                };
                match (!fails).then(|| total(call, &rows)).flatten() {
                    Some(total) => row.push(total),
                    None => return (expected, true),
                }
            }
            expected.push(row);
        }
        (expected, false)
    }

    /// `prevailing` tells where the rows are that prevail, if the windows have them. The right
    /// rows come in slices of a table, or are collected.
    fn spec(
        &self,
        is_sliced: bool,
        prevailing: Option<PrevailingParts>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Arc<WindowSpec, QdbAllocator>> {
        let calls = self.calls.iter().map(|call| WindowCall {
            function: call.function,
            args: call.args,
            condition: call.is_filtered.then_some(CONDITION),
            result: call.result,
            params: call.params,
            position: POSITION,
        });
        let calls: Vec<_> = calls.collect();
        let frames = FrameParts {
            time: (TIME, self.left.types[1]),
            before: self.before,
            after: self.after,
            prevailing: match (self.has_prevailing, prevailing) {
                (false, _) => Prevailing::Nowhere,
                (true, None) => Prevailing::InSide,
                (true, Some(_)) => Prevailing::InLeft,
            },
        };
        let args = [&VALUES[..], &[SqlType::BOOLEAN]].concat();
        let pairs = self.pairing.map(|pairing| PairParts {
            left: &[LEFT_VALUE as u32],
            has_filter: pairing.has_filter,
            args: &args,
        });
        let source = if is_sliced {
            Source::Table(self.slices(allocator)?)
        } else {
            Source::Collected(self.right.spec(allocator)?)
        };
        let spec = WindowSpec::new(source, frames, prevailing, pairs, &calls, allocator)?;
        Ok(Arc::try_new_in(spec, allocator.clone())?)
    }

    /// The join of some of the rows.
    fn part(&self, rng: &mut StdRng) -> Self {
        Self {
            left: self.left.part(50, rng),
            right: self.right.part(51, rng),
            calls: self.calls.clone(),
            ..*self
        }
    }

    fn slices(&self, allocator: &QdbAllocator) -> KernelResult<SliceSpec> {
        let (right, types) = (&self.right, &self.right.relation.types);
        let parts = SliceParts {
            keys: &key_parts(right),
            left: &right.keys.iter().map(|key| key.probe).collect::<Vec<_>>(),
            right: &right.keys.iter().map(|key| key.build).collect::<Vec<_>>(),
            columns: &typed_columns(types, &right.dense),
            time: (TIME, types[TIME as usize]),
            frame_time: TIME,
        };
        SliceSpec::new(parts, allocator)
    }

    fn run(
        &self,
        way: Way,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<(Vec<Row>, bool)> {
        let allocator = &tas.allocator();
        let mut driver = WindowDriver::new(self.spec(false, None, allocator)?, allocator)?;
        self.join_all(&mut driver, way, rng, allocator)
    }

    /// See [`WindowCase::run`].
    fn join_all(
        &self,
        driver: &mut WindowDriver,
        way: Way,
        rng: &mut StdRng,
        allocator: &QdbAllocator,
    ) -> KernelResult<(Vec<Row>, bool)> {
        let side = self.collect(&self.spec(false, None, allocator)?, way, rng, allocator)?;
        let mut joined = Joined::new(allocator);
        let mut kept = vec![];
        for range in cut(self.left.rows.len(), self.most, rng) {
            let batch = self.left.batch(&self.left.rows[range.clone()], rng);
            // SAFETY: the batch outlives the reading of its output.
            unsafe { driver.begin(&side, &batch.descs, range.len()) }?;
            let columns = batch.descs.len();
            if self.join(driver, Some(&side), columns, &mut joined, rng)? {
                return Ok((joined.rows, true));
            }
            end_left(batch, &mut joined.outputs, &mut kept, rng);
        }
        Ok((joined.rows, false))
    }

    /// Joins the left batch that the driver began with, which has so many `columns` and outlives
    /// the reading of its output. Returns whether a row of it failed.
    fn join(
        &self,
        driver: &mut WindowDriver,
        side: Option<&Side>,
        columns: usize,
        joined: &mut Joined,
        rng: &mut StdRng,
    ) -> KernelResult<bool> {
        let outputs = &mut joined.outputs;
        loop {
            // SAFETY: see above.
            let next = unsafe { driver.next(side, outputs.batch()) };
            let progress = match next {
                Err(error) if matches!(error.kind(), KernelErrorKind::Query) => {
                    assert_eq!(error.position(), POSITION);
                    return Ok(true);
                }
                progress => progress?,
            };
            match progress {
                Progress::NotDone => {}
                Progress::Evaluate => {
                    let output = outputs.batch();
                    let (pairs, rows) = (output.columns(), output.rows());
                    assert!((1..=BATCH_ROWS).contains(&rows));
                    let pairing = self.pairing.unwrap();
                    let own = pairing.evaluate(pairs, rows, rng);
                    let mut outputs = vec![];
                    if pairing.has_filter {
                        outputs.push(own.descs[0]);
                    }
                    outputs.extend_from_slice(&pairs[1..]);
                    outputs.extend_from_slice(&own.descs[1..]);
                    // SAFETY: the columns stay until the batch ends.
                    unsafe { driver.resolve(side, &outputs) }?;
                    joined.evaluated.push(own);
                }
                Progress::HasOutput => {
                    let mut own = outputs.take();
                    assert!((1..=BATCH_ROWS).contains(&own.len()));
                    for row in own.iter_mut() {
                        // the columns of the rows that prevail
                        row.drain(self.left.types.len()..columns);
                        // a total may fail for reasons of its own, which read as `failed(0)`
                        let totals = row.iter_mut().skip(self.left.types.len());
                        let errors = totals.filter(|total| is_failed(total));
                        errors.for_each(|total| *total = failed(0));
                    }
                    joined.rows.extend(own);
                }
                Progress::NeedsInput => return Ok(false),
                progress => {
                    assert_eq!(progress, Progress::Failed);
                    assert!(outputs.batch().failure().is_some());
                    return Ok(true);
                }
            }
        }
    }

    fn collect(
        &self,
        spec: &Arc<WindowSpec, QdbAllocator>,
        way: Way,
        rng: &mut StdRng,
        allocator: &QdbAllocator,
    ) -> KernelResult<Side> {
        let rows = &self.right.relation.rows;
        let mut collector = Collector::new(spec, way, allocator)?;
        for range in cut(rows.len(), 5_000, rng) {
            collector.push(&self.right.relation, &rows[range], rng)?;
        }
        collector.finish(&self.right.relation, way)
    }

    fn check(&self, rng: &mut StdRng) {
        let way = Way::any(rng);
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let spec = self.spec(false, None, allocator).unwrap();
        let mut driver = WindowDriver::new(spec, allocator).unwrap();
        if rng.random() {
            let former = self.part(rng);
            let own = TestAllocatorState::new();
            let run = former.join_all(&mut driver, way, rng, &own.allocator());
            run.unwrap();
            renew(&mut driver, rng);
            assert_eq!(own.rss_mem_used(), 0, "memory of the last execution kept");
        }
        let (actual, has_failed) = self.join_all(&mut driver, way, rng, allocator).unwrap();
        drop(driver);
        assert_eq!(tas.rss_mem_used(), 0);
        let what = format!(
            "from {:?} to {:?}, prevailing {}, {:?}, {way:?}",
            self.before, self.after, self.has_prevailing, self.pairing
        );
        self.compare(actual, has_failed, what);
    }

    /// Compares the rows of the join with [`WindowCase::expected`].
    fn compare(&self, actual: Vec<Row>, has_failed: bool, what: String) {
        let (expected, must_fail) = self.expected();
        assert_eq!(has_failed, must_fail, "{what}");
        assert_eq!(actual.len(), expected.len(), "{what}");
        let results = self.calls.iter().map(|call| call.result);
        let types: Vec<_> = self.left.types.iter().copied().chain(results).collect();
        for (at, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
            for (column, &ty) in types.iter().enumerate() {
                let (actual, expected) = (&actual[column], &expected[column]);
                let is_same = is_same(ty, actual, expected);
                assert!(
                    is_same,
                    "row {at}, column {column}: {actual:?}, not {expected:?}, {what}"
                );
            }
        }
    }
}

/// What a join returned so far.
struct Joined {
    rows: Vec<Row>,
    outputs: Outputs,
    /// The memory of what the pairs evaluated to.
    evaluated: Vec<Batch>,
}

impl Joined {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            rows: vec![],
            outputs: Outputs::new(allocator),
            evaluated: vec![],
        }
    }
}

/// Collects a right side.
struct Collector {
    drivers: Vec<SideDriver>,
    side: Side,
    rows: usize,
}

impl Collector {
    fn new(
        spec: &Arc<WindowSpec, QdbAllocator>,
        way: Way,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let right = spec.right()?;
        let mut drivers = vec![];
        for number in 0..way.drivers {
            drivers.push(SideDriver::new(right, Some(spec), number, allocator)?);
        }
        let (expected, count) = (way.expected_rows, way.drivers);
        let side = Side::new(right, Some(spec), expected, count, allocator)?;
        Ok(Self { drivers, side, rows: 0 })
    }

    /// Has one of the drivers keep rows of `relation`.
    fn push(&mut self, relation: &Relation, rows: &[Row], rng: &mut StdRng) -> KernelResult<()> {
        let batch = relation.batch(rows, rng);
        let driver = rng.random_range(0..self.drivers.len());
        let driver = &mut self.drivers[driver].right;
        let (side, tokens) = (&self.side.right, Tokens::From(self.rows as u64));
        let lasting = vec![0; batch.descs.len()];
        // SAFETY: the batch is there for the call.
        assert!(unsafe { driver.push(side, &batch.descs, rows.len(), tokens, &lasting) }?);
        batch.end();
        self.rows += rows.len();
        Ok(())
    }

    fn finish(self, relation: &Relation, way: Way) -> KernelResult<Side> {
        let Self { mut drivers, side, .. } = self;
        for driver in &mut drivers {
            side.right.finish(&mut driver.right)?;
        }
        loop {
            // SAFETY: the dictionaries of the relation last.
            let tasks = unsafe { side.next_round(&relation.symbols()) }?;
            if tasks == 0 {
                return Ok(side);
            }
            let queue = Mutex::new((0..tasks).collect::<Vec<_>>());
            let side = &side;
            for_each_driver(
                drivers.iter_mut().collect(),
                way.has_threads,
                |_, driver| loop {
                    let Some(task) = queue.lock().unwrap().pop() else {
                        return Ok(());
                    };
                    side.merge(driver, task)?;
                },
            )?;
        }
    }
}

/// A join whose right side is a table, of which one driver reads slices.
struct SlicedCase {
    window: WindowCase,
    table: TableCase,
    /// The most rows of a left batch.
    most: usize,
    /// The left batches, or any when there are none.
    batches: Vec<Range<usize>>,
}

impl SlicedCase {
    /// `window` with its right side as a table.
    fn new(mut window: WindowCase, is_filtered: bool, rng: &mut StdRng) -> Self {
        let most = [7, 300, BATCH_ROWS][rng.random_range(0..3)];
        let mut table = TableCase::new(&mut window.right, most, is_filtered, rng);
        table.output = (0..window.right.relation.types.len() as u32).collect();
        Self {
            window,
            table,
            most: [3, 100, BATCH_ROWS][rng.random_range(0..3)],
            batches: vec![],
        }
    }

    fn passes(&self, row: &Row) -> bool {
        let number = time_of(&row[TIME as usize + 1]) as usize;
        let filter = self.table.filter.as_ref();
        filter.is_none_or(|filter| filter[number] == Some(true))
    }

    /// The join of some of the rows.
    fn part(&self, rng: &mut StdRng) -> Self {
        let mut window = self.window.part(rng);
        let table = self.table.part(&mut window.right, rng);
        Self { window, table, most: self.most, batches: vec![] }
    }

    /// The driver of the join, and that of the ASOF JOIN which finds the rows that prevail.
    fn drivers(&self, allocator: &QdbAllocator) -> KernelResult<(WindowDriver, TableAsofDriver)> {
        let Self { window, table, .. } = self;
        let (left, right) = (&window.left, &window.right);
        // an ASOF JOIN adds the columns of the rows that prevail to the left ones
        let first = left.types.len() as u32;
        let values: Vec<u32> = right.dense.iter().map(|column| first + column).collect();
        let prevailing = PrevailingParts { time: first + TIME, values: &values };
        let prevailing = window.has_prevailing.then_some(prevailing);
        let driver = WindowDriver::new(window.spec(true, prevailing, allocator)?, allocator)?;
        let asof = AsofParts {
            nearest: Nearest::Before,
            time: (TIME, left.types[TIME as usize]),
            before: window.before,
            tolerance: None,
            check: None,
        };
        let table_spec = table.spec(right, None, allocator)?;
        let pairs = window.pairing.filter(|pairing| pairing.has_filter);
        let own = [2, 0].map(|column: u32| (column, right.relation.types[column as usize]));
        let columns = PairColumns { left: &[LEFT_VALUE as u32], right: &own };
        let columns = pairs.map(|_| columns);
        let asof = TableAsofDriver::new(&table_spec, &asof, columns, allocator)?;
        Ok((driver, asof))
    }

    /// The rows of the join, whether one failed, and the rows of the table that its slices
    /// had.
    fn run(
        &self,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<(Vec<Row>, bool, usize)> {
        let allocator = &tas.allocator();
        self.join_all(&mut self.drivers(allocator)?, rng, allocator)
    }

    /// See [`SlicedCase::run`].
    fn join_all(
        &self,
        (driver, asof): &mut (WindowDriver, TableAsofDriver),
        rng: &mut StdRng,
        allocator: &QdbAllocator,
    ) -> KernelResult<(Vec<Row>, bool, usize)> {
        let Self { window, table, most, batches } = self;
        let (left, right) = (&window.left, &window.right);
        let pairs = window.pairing.filter(|pairing| pairing.has_filter);
        let own = table.open(right, allocator)?;
        let mut joined = Joined::new(allocator);
        let (mut found, mut listed) = (RowBatch::new(allocator), RowBatch::new(allocator));
        let (mut searched, mut sliced) = (None, None);
        // the texts of a slice last as long as the driver
        let mut texts = vec![];
        let (mut kept, mut read_rows) = (vec![], 0);
        let batches = match batches.is_empty() {
            true => cut(left.rows.len(), *most, rng),
            false => batches.clone(),
        };
        for range in batches {
            let batch = left.batch(&left.rows[range.clone()], rng);
            let mut rows = range.len();
            let mut columns = batch.descs.clone();
            if window.has_prevailing {
                // the output points at the rows that were found last
                joined.outputs.end();
                // SAFETY: the batch outlives the reading of its output, and the memory of a
                // frame lasts until another one is wanted, here and below.
                unsafe { asof.begin(&own, &batch.descs, rows) }?;
                loop {
                    let progress = unsafe { asof.next(&own, &mut found) }?;
                    if progress == Progress::HasOutput {
                        break;
                    }
                    match pairs {
                        Some(pairing) if asof.has_pairs() && progress == Progress::Evaluate => {
                            table.answer_pairs(right, pairing, asof, &found, rng)?;
                        }
                        _ => {
                            let (search, memory) = (asof.search(), &mut searched);
                            table.answer(right, progress, &own, search, &found, memory, rng)?;
                        }
                    }
                }
                columns = found.columns().to_vec();
                // the join ends at a left row that fails, and so do the rows found for it
                let failed = found.failure().map(|error| error.row as usize);
                if let Some(failed) = failed {
                    rows = failed;
                    if rows == 0 {
                        return Ok((joined.rows, true, read_rows));
                    }
                }
            }
            let mut done = 0;
            while done < rows {
                let rest: Vec<_> = columns.iter().map(|desc| behind(desc, done)).collect();
                unsafe { driver.begin_slice(&own, &rest, rows - done) }?;
                loop {
                    let slices = driver.slices()?;
                    if rng.random_range(0..8) == 0 {
                        // the memory of the frame goes in the middle of a slice
                        slices.close_frame();
                        sliced = None;
                    }
                    let progress = unsafe { slices.next(&own, &mut listed) }?;
                    if progress == Progress::NeedsInput {
                        if rng.random() {
                            // the frame is not there yet
                            let again = unsafe { slices.next(&own, &mut listed) }?;
                            assert_eq!(again, Progress::NeedsInput);
                        }
                        let (columns, rows) = table.frame(right, slices.wanted(), &mut sliced, rng);
                        let frame = FrameRows { columns, rows, ..Default::default() };
                        unsafe { slices.open_frame(&own, frame) }?;
                        continue;
                    }
                    if progress == Progress::DoneEarly {
                        break;
                    }
                    assert_eq!(progress, Progress::HasOutput);
                    let mut rows = read(listed.columns(), listed.rows());
                    assert!((1..=BATCH_ROWS).contains(&rows.len()));
                    read_rows += rows.len();
                    rows.retain(|row| self.passes(row));
                    let slice = right.relation.batch(&rows, rng);
                    let lasts = rng.random_range(0..4) == 0;
                    let flags = vec![lasts as u8; slice.descs.len()];
                    unsafe { driver.push_slice(&slice.descs, rows.len(), &flags) }?;
                    if lasts {
                        texts.push(slice);
                    } else {
                        slice.end();
                    }
                }
                while unsafe { driver.finish_slice() }? == Progress::NotDone {}
                let ready = driver.slices()?.ready();
                assert!((1..=rows - done).contains(&ready));
                if window.join(driver, None, rest.len(), &mut joined, rng)? {
                    return Ok((joined.rows, true, read_rows));
                }
                done += ready;
            }
            if rows < range.len() {
                return Ok((joined.rows, true, read_rows));
            }
            end_left(batch, &mut joined.outputs, &mut kept, rng);
            if rng.random_range(0..8) == 0 {
                driver.slices()?.close_frame();
                sliced = None;
            }
        }
        Ok((joined.rows, false, read_rows))
    }

    /// Returns the rows of the table that the slices had.
    fn check(&mut self, rng: &mut StdRng) -> usize {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let mut drivers = self.drivers(allocator).unwrap();
        if rng.random() {
            let former = self.part(rng);
            let own = TestAllocatorState::new();
            let run = former.join_all(&mut drivers, rng, &own.allocator());
            run.unwrap();
            renew(&mut drivers.0, rng);
            renew(&mut drivers.1, rng);
            assert_eq!(own.rss_mem_used(), 0, "memory of the last execution kept");
        }
        let (actual, has_failed, read) = self.join_all(&mut drivers, rng, allocator).unwrap();
        drop(drivers);
        assert_eq!(tas.rss_mem_used(), 0);
        let mut rows = self.window.right.relation.rows.clone();
        rows.retain(|row| self.passes(row));
        let all = std::mem::replace(&mut self.window.right.relation.rows, rows);
        let what = format!(
            "from {:?} to {:?}, prevailing {}, batches of {}, filtered: {}, {:?}",
            self.window.before,
            self.window.after,
            self.window.has_prevailing,
            self.most,
            self.table.filter.is_some(),
            self.window.pairing
        );
        self.window.compare(actual, has_failed, what);
        self.window.right.relation.rows = all;
        read
    }
}

/// The rows of a column from `first` on.
fn behind(desc: &ColumnDesc, first: usize) -> ColumnDesc {
    let mut desc = *desc;
    if desc.index == 0 {
        desc.identity_start += desc.identity_step * first as i32;
    } else {
        desc.index += (first * size_of::<i32>()) as u64;
    }
    desc
}

fn key_of(ty: SqlType) -> KeyColumn {
    KeyColumn { ty, build: 0, probe: 0, is_null_equal: true }
}

const SAME_UNIT: (SqlType, SqlType) = (MICRO, MICRO);

fn all_calls() -> Vec<Call> {
    [&FIXED[..], &GROWING].concat()
}

#[test]
fn windows_of_every_size_add_up() {
    let rng = &mut rng();
    let calls = all_calls();
    for key in [
        None,
        Some(SqlType::SYMBOL),
        Some(SqlType::VARCHAR),
        Some(SqlType::LONG),
    ] {
        for (left, right, keys) in [
            (0, 50, 1),
            (50, 0, 1),
            (300, 9, 2),
            (300, 900, 5),
            (200, 4_000, 3),
        ] {
            for _ in 0..5 {
                WindowCase::new(key, SAME_UNIT, (left, right, keys), &calls, rng).check(rng);
            }
        }
    }
}

#[test]
fn a_join_adds_up_only_what_it_asks_for() {
    let rng = &mut rng();
    for calls in [&FIXED[..1], &FIXED[2..3], &GROWING[..1], &[]] {
        for _ in 0..4 {
            let sizes = (200, 2_000, 3);
            WindowCase::new(Some(SqlType::INT), SAME_UNIT, sizes, calls, rng).check(rng);
        }
    }
}

#[test]
fn windows_over_two_precisions_add_up() {
    let rng = &mut rng();
    for units in [(MICRO, NANO), (NANO, MICRO), (NANO, NANO)] {
        for key in [None, Some(SqlType::INT)] {
            for _ in 0..4 {
                WindowCase::new(key, units, (200, 700, 3), &all_calls(), rng).check(rng);
            }
        }
    }
}

#[test]
fn a_sum_that_passes_its_type_ends_only_its_window() {
    let rng = &mut rng();
    let calls = [FIXED[9], FIXED[0]];
    // windows of tens of rows have too many digits, and those of hundreds too many bits
    for (right, unit) in [(400, 1 << 57), (4_000, 1 << 56), (4_000, 1 << 53)] {
        for keys in [1, 4] {
            for pairing in [
                None,
                Some(Pairing { has_filter: false, share: 0, fails_at: 0 }),
            ] {
                let sizes = (300, right, keys);
                let mut case = WindowCase::new(Some(SqlType::INT), SAME_UNIT, sizes, &calls, rng);
                (case.before, case.after) = (Reach::Column(3, TICKS), Reach::Constant(0));
                let sign = if rng.random() { 1 } else { -1 };
                // the sums of any rows of a window pass the range only when that of all does
                for row in case.right.relation.rows.iter_mut() {
                    row[6] = decimal(sign * rng.random_range(unit / 2..unit));
                }
                match pairing {
                    Some(pairing) => case.with_pairs(pairing).check(rng),
                    None => case.check(rng),
                }
            }
        }
    }
}

#[test]
fn rows_add_up_in_the_order_of_their_times() {
    let rng = &mut rng();
    for (right, falls) in [(500, 40), (6_000, 400)] {
        for _ in 0..6 {
            let calls = &FIXED[10..];
            let mut case = WindowCase::new(None, SAME_UNIT, (300, right, 1), calls, rng);
            (case.before, case.after) = (Reach::Constant(500), Reach::Column(4, TICKS));
            sort_by_time(&mut case.right.relation.rows, 1);
            let mut last = 0;
            for row in case.right.relation.rows.iter_mut() {
                last += if rng.random_range(0..falls) == 0 {
                    -1_000
                } else {
                    1
                };
                row[2] = long(last);
            }
            case.check(rng);
        }
    }
}

const HALF: i64 = 0.5f64.to_bits() as i64;

/// A call of each kind of aggregate that the others do not have.
const OTHERS: [Call; 41] = [
    call(Function::BitAnd, &[0], SqlType::LONG),
    call(Function::BitOr, &[0], SqlType::LONG),
    call(Function::BitXor, &[0], SqlType::LONG),
    call(Function::Avg, &[0], SqlType::DOUBLE),
    call(Function::Avg, &[1], SqlType::DOUBLE),
    call(Function::Avg, &[4], DECIMAL),
    call(Function::Count, &[2], SqlType::LONG),
    call(Function::Count, &[3], SqlType::LONG),
    call(Function::Corr, &[1, 5], SqlType::DOUBLE),
    call(Function::CovarPop, &[1, 5], SqlType::DOUBLE),
    call(Function::CovarSamp, &[1, 5], SqlType::DOUBLE),
    call(Function::RegrIntercept, &[1, 5], SqlType::DOUBLE),
    call(Function::RegrR2, &[1, 5], SqlType::DOUBLE),
    call(Function::RegrSlope, &[1, 5], SqlType::DOUBLE),
    call(Function::Ksum, &[1], SqlType::DOUBLE),
    call(Function::Nsum, &[1], SqlType::DOUBLE),
    call(Function::StddevPop, &[1], SqlType::DOUBLE),
    call(Function::StddevSamp, &[1], SqlType::DOUBLE),
    call(Function::VarPop, &[1], SqlType::DOUBLE),
    call(Function::VarSamp, &[1], SqlType::DOUBLE),
    call(Function::SkewnessSamp, &[5], SqlType::DOUBLE),
    call(Function::KurtosisSamp, &[5], SqlType::DOUBLE),
    call(Function::Vwap, &[1, 5], SqlType::DOUBLE),
    call(Function::WeightedAvg, &[1, 5], SqlType::DOUBLE),
    call(Function::WeightedStddevFreq, &[1, 5], SqlType::DOUBLE),
    call(Function::WeightedStddevRel, &[1, 5], SqlType::DOUBLE),
    call(Function::Geomean, &[5], SqlType::DOUBLE),
    call(Function::Twap, &[1, 0], SqlType::DOUBLE),
    call(Function::FirstNotNull, &[1], SqlType::DOUBLE),
    call(Function::LastNotNull, &[2], SqlType::VARCHAR),
    call(Function::ArgMax, &[1, 0], SqlType::DOUBLE),
    call(Function::ArgMin, &[2, 1], SqlType::VARCHAR),
    call(Function::Min, &[2], SqlType::VARCHAR),
    call(Function::Max, &[2], SqlType::VARCHAR),
    call(Function::CountDistinct, &[2], SqlType::LONG),
    call(Function::CountDistinct, &[3], SqlType::LONG),
    Call {
        params: &[HALF],
        ..call(Function::Mode, &[0], SqlType::LONG)
    },
    Call {
        params: &[0, 0, HALF],
        ..call(Function::PercentileDisc, &[1], SqlType::DOUBLE)
    },
    Call {
        params: &[3, 0, 0, HALF],
        ..call(Function::ApproxMedian, &[5], SqlType::DOUBLE)
    },
    Call {
        params: &[44, 1 << 20],
        ..call(Function::StringAgg, &[2], SqlType::VARCHAR)
    },
    Call {
        params: &[44],
        ..call(Function::StringDistinctAgg, &[3], SqlType::STRING)
    },
];

#[test]
fn every_aggregate_takes_a_window() {
    let rng = &mut rng();
    for key in [None, Some(SqlType::INT)] {
        for right in [60, 3_000] {
            let sizes = (60, right, 2);
            for calls in OTHERS.chunks(12) {
                WindowCase::new(key, SAME_UNIT, sizes, calls, rng).check(rng);
            }
            let pairing = Pairing { has_filter: true, share: 0, fails_at: 0 };
            let case = WindowCase::new(key, SAME_UNIT, sizes, &OTHERS, rng);
            case.with_pairs(pairing).check(rng);
        }
    }
}

#[test]
fn a_window_reaches_past_the_first_and_the_last_time() {
    let rng = &mut rng();
    let edges = [i64::MIN + 1, i64::MIN + 2, -1, 0, 1, i64::MAX - 1, i64::MAX];
    for units in [(MICRO, MICRO), (MICRO, NANO), (NANO, MICRO)] {
        for reach in [0, 1, i64::MAX] {
            for has_prevailing in [false, true] {
                let mut case = WindowCase::new(None, units, (40, 30, 1), &FIXED, rng);
                (case.before, case.after) = (Reach::Constant(reach), Reach::Constant(reach));
                case.has_prevailing = has_prevailing;
                let pick = |rng: &mut StdRng| long(edges[rng.random_range(0..edges.len())]);
                case.left.rows.iter_mut().for_each(|row| row[1] = pick(rng));
                case.right
                    .relation
                    .rows
                    .iter_mut()
                    .for_each(|row| row[1] = pick(rng));
                case.check(rng);
            }
        }
    }
}

#[test]
fn a_cell_that_fails_ends_only_a_window_that_reads_it() {
    let rng = &mut rng();
    let first = [FIXED[6], FIXED[0]];
    for calls in [&first[..], &FIXED[2..3], &FIXED[..1], &GROWING[1..]] {
        for right in [60, 3_000] {
            for _ in 0..6 {
                let key = Some(SqlType::INT);
                let mut case = WindowCase::new(key, SAME_UNIT, (150, right, 4), calls, rng);
                for _ in 0..rng.random_range(1..4) {
                    let row = rng.random_range(0..right);
                    let column = calls[0].args.first().map_or(1, |&arg| arg as usize) + 2;
                    case.right.relation.rows[row][column] = failed(row as i32);
                }
                case.check(rng);
                let row = rng.random_range(0..150);
                case.left.rows[row][rng.random_range(0..5)] = failed(row as i32);
                case.check(rng);
            }
        }
    }
}

#[test]
fn a_breach_of_the_memory_limit_leaves_nothing_behind() {
    let seed = crate::kernel::test_seed();
    let rng = &mut StdRng::seed_from_u64(seed);
    let key = Some(SqlType::SYMBOL);
    let mut case = WindowCase::new(key, SAME_UNIT, (150, 900, 2), &all_calls(), rng);
    (case.before, case.after) = (Reach::Constant(200), Reach::Constant(100));
    breach_everywhere(|tas| {
        // every run does the same
        let rng = &mut StdRng::seed_from_u64(seed + 1);
        let way = Way { drivers: 2, has_threads: false, expected_rows: 0 };
        case.run(way, rng, tas).map(|_| ())
    });
}

/// Every way to evaluate pairs without an error of their own.
fn pairings() -> [Pairing; 2] {
    [false, true].map(|has_filter| Pairing { has_filter, share: 0, fails_at: 0 })
}

/// The calls, and some that read both sides, each for all pairs and for those that a condition
/// keeps.
fn pair_calls() -> Vec<Call> {
    let mut calls = all_calls();
    calls.push(call(Function::Sum, PAIR_SUM, SqlType::LONG));
    calls.push(call(Function::First, PAIR_SUM, SqlType::LONG));
    calls.push(call(Function::CountDistinct, PAIR_SUM, SqlType::LONG));
    let filtered = calls.clone().into_iter().map(filtered);
    calls.extend(filtered);
    calls
}

fn filtered(call: Call) -> Call {
    Call { is_filtered: true, ..call }
}

#[test]
fn windows_of_pairs_add_up() {
    let rng = &mut rng();
    let calls = pair_calls();
    for pairing in pairings() {
        for key in [None, Some(SqlType::SYMBOL), Some(SqlType::LONG)] {
            for sizes in [
                (0, 50, 1),
                (50, 0, 1),
                (300, 9, 2),
                (300, 900, 5),
                (120, 2_500, 2),
            ] {
                for units in [SAME_UNIT, (MICRO, NANO), (NANO, MICRO)] {
                    let case = WindowCase::new(key, units, sizes, &calls, rng);
                    case.with_pairs(pairing).check(rng);
                }
            }
        }
    }
}

#[test]
fn the_row_that_prevails_passes_the_filter() {
    let rng = &mut rng();
    let calls = [FIXED[0], FIXED[6], FIXED[7], GROWING[1]];
    for right in [5, 60, 3_000] {
        for _ in 0..16 {
            let mut case = WindowCase::new(None, SAME_UNIT, (200, right, 1), &calls, rng);
            case.has_prevailing = true;
            // most rows do not pass, so searches go far back
            for row in case.right.relation.rows.iter_mut() {
                let is_passing = rng.random_range(0..40) == 0;
                row[2] = long(if is_passing { 100 } else { -100 });
            }
            let pairing = Pairing { has_filter: true, share: 0, fails_at: 0 };
            case.with_pairs(pairing).check(rng);
        }
    }
}

#[test]
fn a_pair_that_fails_ends_only_a_window_that_reads_it() {
    let rng = &mut rng();
    let first = [FIXED[6], FIXED[0]];
    let both = [call(Function::Sum, PAIR_SUM, SqlType::LONG)];
    let kept = [filtered(FIXED[6]), filtered(both[0]), FIXED[3]];
    for calls in [
        &first[..],
        &FIXED[..1],
        &GROWING[1..],
        &both,
        &FIXED[2..4],
        &kept,
    ] {
        for mut pairing in pairings() {
            for fails_at in [0, 7, 31] {
                pairing.fails_at = fails_at;
                let key = Some(SqlType::INT);
                let mut case = WindowCase::new(key, SAME_UNIT, (150, 400, 4), calls, rng);
                for _ in 0..rng.random_range(0..4) {
                    let row = rng.random_range(0..400);
                    let column = rng.random_range(2..2 + RIGHT_VALUES);
                    case.right.relation.rows[row][column] = failed(row as i32);
                }
                if rng.random() {
                    let row = rng.random_range(0..150);
                    case.left.rows[row][LEFT_VALUE] = failed(row as i32);
                }
                case.with_pairs(pairing).check(rng);
            }
        }
    }
}

#[test]
fn later_batches_take_no_memory() {
    const RIGHT_ROWS: usize = 2_000;
    let rng = &mut rng();
    for (has_pairs, is_sliced) in [(false, false), (true, false), (false, true), (true, true)] {
        let what = format!("pairs: {has_pairs}, sliced: {is_sliced}");
        check_later_batches(&what, |batches, tas| {
            let rows = batches * 100;
            // slices have about as many rows, however long the table is
            let right = if is_sliced { batches * 100 } else { RIGHT_ROWS };
            let calls = if has_pairs { pair_calls() } else { all_calls() };
            let (key, sizes) = (Some(SqlType::SYMBOL), (rows, right, 20));
            let mut case = WindowCase::new(key, SAME_UNIT, sizes, &calls, rng);
            (case.before, case.after) = (Reach::Constant(100), Reach::Constant(100));
            case.most = 100;
            for (at, row) in case.left.rows.iter_mut().enumerate() {
                row[1] = long((at * right / rows) as i64);
            }
            for (at, row) in case.right.relation.rows.iter_mut().enumerate() {
                row[1] = long(at as i64);
            }
            if has_pairs {
                case = case.with_pairs(pairings()[0]);
            }
            let (joined, has_failed) = if is_sliced {
                let mut case = SlicedCase::new(case, false, rng);
                case.batches = (0..batches).map(|at| at * 100..(at + 1) * 100).collect();
                let (joined, has_failed, _) = case.run(rng, tas).unwrap();
                (joined, has_failed)
            } else {
                let way = Way { drivers: 1, has_threads: false, expected_rows: 0 };
                case.run(way, rng, tas).unwrap()
            };
            assert!(!has_failed && joined.len() == rows);
        });
    }
}

#[test]
fn a_breach_of_the_memory_limit_by_pairs_leaves_nothing_behind() {
    let seed = crate::kernel::test_seed();
    let rng = &mut StdRng::seed_from_u64(seed);
    let key = Some(SqlType::SYMBOL);
    let mut case = WindowCase::new(key, SAME_UNIT, (100, 400, 2), &pair_calls(), rng);
    (case.before, case.after) = (Reach::Constant(200), Reach::Constant(100));
    case.has_prevailing = true;
    let pairing = Pairing { has_filter: true, share: 0, fails_at: 0 };
    let case = case.with_pairs(pairing);
    breach_everywhere(|tas| {
        // every run does the same
        let rng = &mut StdRng::seed_from_u64(seed + 1);
        let way = Way { drivers: 2, has_threads: false, expected_rows: 0 };
        case.run(way, rng, tas).map(|_| ())
    });
}

#[test]
fn slices_of_a_table_have_the_rows_of_the_windows() {
    let rng = &mut rng();
    let calls = all_calls();
    for key in [None, Some(SqlType::SYMBOL), Some(SqlType::VARCHAR)] {
        for units in [SAME_UNIT, (MICRO, NANO), (NANO, MICRO)] {
            for sizes in [
                (0, 50, 1),
                (50, 0, 1),
                (300, 9, 2),
                (300, 900, 5),
                (900, 200, 3),
                (200, 4_000, 3),
            ] {
                for _ in 0..3 {
                    let case = WindowCase::new(key, units, sizes, &calls, rng);
                    SlicedCase::new(case, rng.random_range(0..3) == 0, rng).check(rng);
                }
            }
        }
    }
}

fn check_slices_of_a_table_have_the_rows_of_pairs(rng: &mut StdRng) {
    let calls = pair_calls();
    let unlikely = Pairing { has_filter: true, share: 60, fails_at: 0 };
    let ways = pairings()
        .into_iter()
        .chain([unlikely, Pairing { share: 2, ..unlikely }]);
    for pairing in ways {
        for key in [None, Some(SqlType::SYMBOL), Some(SqlType::LONG)] {
            for sizes in [(0, 50, 1), (50, 0, 1), (300, 900, 5), (100, 3_000, 2)] {
                for has_prevailing in [false, true, true] {
                    let units = [SAME_UNIT, (MICRO, NANO), (NANO, MICRO)][rng.random_range(0..3)];
                    let mut case = WindowCase::new(key, units, sizes, &calls, rng);
                    case.has_prevailing = has_prevailing;
                    let is_filtered = rng.random_range(0..3) == 0;
                    let case = case.with_pairs(pairing);
                    SlicedCase::new(case, is_filtered, rng).check(rng);
                }
            }
        }
    }
}

#[test]
fn slices_of_a_table_have_the_rows_of_pairs() {
    let rng = &mut rng();
    check_slices_of_a_table_have_the_rows_of_pairs(rng);
}

#[test]
fn slices_of_a_table_have_the_rows_of_pairs_seed_1798259414036423000() {
    // Regression test for `Totals::set_symbols(at, 0)` overwriting a previously set SYMBOL
    // dictionary when a later pair batch carries an empty/absent SYMBOL column.
    let mut rng = StdRng::seed_from_u64(1798259414036423000);
    check_slices_of_a_table_have_the_rows_of_pairs(&mut rng);
}

#[test]
fn a_pair_of_a_slice_that_fails_ends_only_a_window_that_reads_it() {
    let rng = &mut rng();
    let first = [FIXED[6], FIXED[0]];
    let both = [call(Function::Sum, PAIR_SUM, SqlType::LONG)];
    let kept = [filtered(FIXED[6]), filtered(both[0]), FIXED[3]];
    for calls in [&first[..], &FIXED[..1], &both, &kept] {
        for has_filter in [false, true] {
            for fails_at in [0, 7, 200] {
                for _ in 0..3 {
                    let pairing = Pairing { has_filter, share: 5, fails_at };
                    let key = Some(SqlType::INT);
                    let mut case = WindowCase::new(key, SAME_UNIT, (150, 400, 4), calls, rng);
                    case.has_prevailing = true;
                    for _ in 0..rng.random_range(0..4) {
                        let row = rng.random_range(0..400);
                        let column = rng.random_range(3..2 + RIGHT_VALUES);
                        case.right.relation.rows[row][column] = failed(row as i32);
                    }
                    SlicedCase::new(case.with_pairs(pairing), false, rng).check(rng);
                }
            }
        }
    }
}

#[test]
fn every_aggregate_takes_the_row_that_prevails() {
    let rng = &mut rng();
    for key in [None, Some(SqlType::INT)] {
        for calls in OTHERS.chunks(12) {
            for right in [60, 3_000] {
                let mut case = WindowCase::new(key, SAME_UNIT, (60, right, 2), calls, rng);
                (case.before, case.after) = (Reach::Constant(3), Reach::Constant(20));
                case.has_prevailing = true;
                SlicedCase::new(case, false, rng).check(rng);
            }
        }
    }
}

#[test]
fn a_cell_that_fails_ends_only_a_window_of_a_slice_that_reads_it() {
    let rng = &mut rng();
    let first = [FIXED[6], FIXED[0]];
    for calls in [&first[..], &FIXED[3..4], &FIXED[..1], &GROWING[1..]] {
        for right in [60, 3_000] {
            for _ in 0..8 {
                let key = Some(SqlType::INT);
                let mut case = WindowCase::new(key, SAME_UNIT, (150, right, 4), calls, rng);
                case.has_prevailing = rng.random_range(0..3) > 0;
                let mut case = SlicedCase::new(case, false, rng);
                let window = &mut case.window;
                for _ in 0..rng.random_range(1..4) {
                    let row = rng.random_range(0..right);
                    // but the number of the row
                    let column = calls[0].args.first().map_or(1, |&arg| arg as usize) + 2;
                    if column > 2 {
                        window.right.relation.rows[row][column] = failed(row as i32);
                    }
                }
                case.check(rng);
                let row = rng.random_range(0..150);
                case.window.left.rows[row][rng.random_range(0..5)] = failed(row as i32);
                case.check(rng);
            }
        }
    }
}

/// Each slice has the window of its first left row, and at least as many rows behind that. The next
/// one begins behind it, but for the first window again. So a slice reads two rows for each one that
/// it gets further, and the first ones, which double, twice as many as the last of them.
#[test]
fn slices_read_a_table_about_once() {
    let rng = &mut rng();
    for has_prevailing in [false, true] {
        for (left, right, reach, most, batches) in [
            // long windows that share most of their rows
            (1_000, 10_000, 2_000, 20, vec![]),
            // windows that are neighbours
            (1_000, 10_000, 10, 20, vec![]),
            // a window longer than what a slice has at least
            (30, 10_000, 5_000, 30, vec![]),
            // batches that begin inside a slice and end behind it
            (30, 10_000, 5_000, 30, vec![0..6, 6..14, 14..30]),
        ] {
            let sizes = (left, right, 3);
            let mut case = WindowCase::new(None, SAME_UNIT, sizes, &FIXED[..3], rng);
            (case.before, case.after) = (Reach::Constant(reach), Reach::Constant(0));
            case.has_prevailing = has_prevailing;
            let step = (right / left) as i64;
            let rows = case.left.rows.iter_mut().enumerate();
            rows.for_each(|(at, row)| row[1] = long(at as i64 * step));
            let rows = case.right.relation.rows.iter_mut().enumerate();
            rows.for_each(|(at, row)| row[1] = long(at as i64));
            let mut case = SlicedCase::new(case, false, rng);
            (case.most, case.batches) = (most, batches);
            let read = case.check(rng);
            assert!(read <= 3 * right, "{read} rows for windows of {reach}");
        }
        // of a table with many rows only those of the windows
        let mut case = WindowCase::new(None, SAME_UNIT, (20, 20_000, 1), &FIXED[..3], rng);
        (case.before, case.after) = (Reach::Constant(9), Reach::Constant(0));
        case.has_prevailing = has_prevailing;
        let rows = case.left.rows.iter_mut().enumerate();
        rows.for_each(|(at, row)| row[1] = long(at as i64 * 1_000));
        let rows = case.right.relation.rows.iter_mut().enumerate();
        rows.for_each(|(at, row)| row[1] = long(at as i64));
        let read = SlicedCase::new(case, false, rng).check(rng);
        assert!(read <= 20 * 10, "{read} rows");
    }
}

#[test]
fn a_breach_of_the_memory_limit_by_slices_leaves_nothing_behind() {
    let seed = crate::kernel::test_seed();
    let rng = &mut StdRng::seed_from_u64(seed);
    let key = Some(SqlType::SYMBOL);
    let mut case = WindowCase::new(key, SAME_UNIT, (100, 700, 2), &all_calls(), rng);
    (case.before, case.after) = (Reach::Constant(50), Reach::Constant(100));
    case.has_prevailing = true;
    let mut case = SlicedCase::new(case, true, rng);
    case.most = 40;
    breach_everywhere(|tas| {
        // every run does the same
        let rng = &mut StdRng::seed_from_u64(seed + 1);
        case.run(rng, tas).map(|_| ())
    });
}

#[test]
fn slices_respect_tight_memory_limit_and_fail_cleanly_when_impossible() {
    let rng = &mut rng();
    // 1) Tight memory limit well below the old 1.8 MiB default slice target, with copied wide
    //    VARCHAR payloads: SliceRows shrinks/constrains slices so the join succeeds with exact
    //    results and zero leaks.
    let calls = [FIXED[0], FIXED[1], FIXED[3]]; // count, sum(LONG), first(VARCHAR)
    let mut case = WindowCase::new(Some(SqlType::INT), SAME_UNIT, (300, 1_500, 5), &calls, rng);
    (case.before, case.after) = (Reach::Constant(15), Reach::Constant(15));
    case.has_prevailing = false;
    for (at, row) in case.right.relation.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::INT, (at % 5) as u64, false);
        row[1] = long(at as i64);
        // 512-byte text per right row => ~768 KiB of texts alone across 1,500 rows.
        row[4] = Some(format!("payload-{at:0>504}").into_bytes());
    }
    for (at, row) in case.left.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::INT, (at % 5) as u64, false);
        row[1] = long((at * 5) as i64);
    }
    let mut sliced = SlicedCase::new(case, false, rng);
    sliced.table = TableCase::new(&mut sliced.window.right, 200, false, rng);
    sliced.table.output = (0..sliced.window.right.relation.types.len() as u32).collect();
    sliced.most = 150;
    let tas = TestAllocatorState::new().with_memory_tracker();
    // 512 KiB limit: well below the full right table's ~768 KiB text payload and old 1.8 MiB cap.
    tas.set_tracker_limit(512 << 10);
    let (actual, has_failed, _) = sliced.run(rng, &tas).unwrap();
    assert_eq!(tas.rss_mem_used(), 0);
    sliced.window.compare(
        actual,
        has_failed,
        "tight memory limit with wide texts".to_string(),
    );

    // 2) Impossible memory limit where a single window of row 0 exceeds the query limit: must fail
    //    cleanly with KernelErrorKind::Memory and leak zero bytes.
    let mut wide = WindowCase::new(Some(SqlType::INT), SAME_UNIT, (50, 800, 2), &calls, rng);
    (wide.before, wide.after) = (Reach::Constant(800), Reach::Constant(800));
    wide.has_prevailing = false;
    for (at, row) in wide.right.relation.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::INT, (at % 2) as u64, false);
        row[1] = long(at as i64);
        row[4] = Some(format!("wide-{at:0>507}").into_bytes());
    }
    for (at, row) in wide.left.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::INT, (at % 2) as u64, false);
        row[1] = long(400 + at as i64);
    }
    let mut wide_sliced = SlicedCase::new(wide, false, rng);
    wide_sliced.most = 50;
    let tight = TestAllocatorState::new().with_memory_tracker();
    tight.set_tracker_limit(64 << 10);
    let err = wide_sliced
        .run(rng, &tight)
        .expect_err("single window exceeding limit must fail cleanly");
    assert!(
        matches!(err.kind(), KernelErrorKind::OutOfMemory(_)),
        "expected OutOfMemory, got {err:?}"
    );
    assert_eq!(tight.rss_mem_used(), 0);
}

#[test]
fn empty_window_fast_path_reuses_slice_and_matches_oracle() {
    let rng = &mut rng();
    let calls = [FIXED[0], FIXED[1], FIXED[2]];
    for key in [None, Some(SqlType::SYMBOL), Some(SqlType::INT)] {
        for has_prevailing in [false, true] {
            let mut case = WindowCase::new(key, SAME_UNIT, (600, 4, 3), &calls, rng);
            (case.before, case.after) = (Reach::Constant(50), Reach::Constant(50));
            case.has_prevailing = has_prevailing;
            for (at, row) in case.right.relation.rows.iter_mut().enumerate() {
                row[1] = long((at * 10) as i64);
            }
            for (at, row) in case.left.rows.iter_mut().enumerate() {
                // First batch overlaps right (0..30), middle batches lie far after right
                // (empty-window fast path), and a late batch jumps back to 20 to verify slice
                // reuse stays exact when transitioning empty -> non-empty -> empty.
                let ts = if (400..450).contains(&at) {
                    20
                } else {
                    (at * 25) as i64
                };
                row[1] = long(ts);
            }
            let mut sliced = SlicedCase::new(case, false, rng);
            sliced.most = 50;
            let read = sliced.check(rng);
            // Right table has only 4 rows; once extended to end-of-table, later empty batches
            // must not re-read the table.
            assert!(read <= 12, "read {read} right rows for a 4-row table");
        }
    }
}

#[test]
fn slices_bound_memory_full_and_scale_wide_probe_under_tight_limit() {
    // Covers H1 & M4: wide VARCHAR rows (16 KiB and 32 KiB) under tight query limits where
    // initial probe scales down and row_limit < 64. Row 0's window covers 3 right rows
    // (t = 0..=2) while subsequent rows continue through t = 120; memory_full must stop right
    // at row 0's window without pulling up to 63 wide rows past row 0's window.
    let rng = &mut rng();
    // count(*) + count(VARCHAR): stages the wide VARCHAR column into SliceRows (has_variable =
    // true, copying wide texts into SliceRows.texts) while keeping Joined.outputs 8 bytes/row.
    let calls = [FIXED[0], call(Function::Count, &[2], SqlType::LONG)];
    for (width, limit) in [(16_384usize, 256usize << 10), (32_768usize, 512usize << 10)] {
        let mut case = WindowCase::new(Some(SqlType::INT), SAME_UNIT, (30, 120, 2), &calls, rng);
        (case.before, case.after) = (Reach::Constant(0), Reach::Constant(2));
        case.has_prevailing = false;
        let pad = width - 5;
        for (at, row) in case.right.relation.rows.iter_mut().enumerate() {
            row[0] = value(SqlType::INT, (at % 2) as u64, false);
            row[1] = long(at as i64);
            row[4] = Some(format!("wide-{at:0>pad$}").into_bytes());
        }
        for (at, row) in case.left.rows.iter_mut().enumerate() {
            row[0] = value(SqlType::INT, (at % 2) as u64, false);
            row[1] = long((at * 4) as i64);
        }
        let mut sliced = SlicedCase::new(case, false, rng);
        sliced.table = TableCase::new(&mut sliced.window.right, 120, false, rng);
        sliced.table.output = (0..sliced.window.right.relation.types.len() as u32).collect();
        sliced.most = 30;
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let (actual, has_failed, _) = sliced.run(rng, &tas).unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
        sliced.window.compare(
            actual,
            has_failed,
            format!("wide VARCHAR ({width}B) under tight limit ({limit}B) (H1 & M4)"),
        );
    }
}

#[test]
fn slices_do_not_mark_full_before_reading_first_row_under_pressure() {
    // Covers H2: concurrent memory pressure leaves free <= limit / 4 when SliceRows::begin()
    // runs (rows == 0, budget == 0). The join must still read rows and match the oracle.
    let rng = &mut rng();
    let calls = [FIXED[0], FIXED[1], FIXED[2]];
    let mut case = WindowCase::new(Some(SqlType::INT), SAME_UNIT, (60, 240, 3), &calls, rng);
    (case.before, case.after) = (Reach::Constant(5), Reach::Constant(5));
    case.has_prevailing = false;
    for (at, row) in case.right.relation.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::INT, (at % 3) as u64, false);
        row[1] = long(at as i64);
    }
    for (at, row) in case.left.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::INT, (at % 3) as u64, false);
        row[1] = long((at * 4) as i64);
    }
    let mut sliced = SlicedCase::new(case, false, rng);
    sliced.table = TableCase::new(&mut sliced.window.right, 60, false, rng);
    sliced.table.output = (0..sliced.window.right.relation.types.len() as u32).collect();
    sliced.most = 20;
    let tas = TestAllocatorState::new().with_memory_tracker();
    let limit = 512 << 10;
    tas.set_tracker_limit(limit);
    // Hold ~80% of the limit externally so free < limit / 4 at the start of every slice.
    let mut pressure = AcVec::<u8>::new_in(tas.allocator());
    pressure.resize((limit * 4) / 5, 0).unwrap();
    let (actual, has_failed, _) = sliced.run(rng, &tas).unwrap();
    drop(pressure);
    assert_eq!(tas.rss_mem_used(), 0);
    sliced.window.compare(
        actual,
        has_failed,
        "slice under external memory pressure leaving free <= limit/4 (H2)".to_string(),
    );
}

#[test]
fn empty_window_fast_path_overflow_and_prevailing_modes() {
    // Covers H3 & Test #4:
    // 1) Empty-window fast path with Prevailing::InLeft where a mid-batch row (row 10) hits a
    //    KernelErrorKind::Query inside ranges.add_prevailing (ApproxMedian on negative value):
    //    preceding rows 0..10 must emit cleanly before the error is returned.
    let rng = &mut rng();
    const MEDIAN_PARAMS: [i64; 4] = [2, 0, 0, 0.5f64.to_bits() as i64];
    let approx = Call {
        function: Function::ApproxMedian,
        args: &[0],
        result: SqlType::DOUBLE,
        params: &MEDIAN_PARAMS,
        is_filtered: false,
    };
    let calls = [FIXED[0], approx];
    let mut case = WindowCase::new(Some(SqlType::INT), SAME_UNIT, (30, 3, 3), &calls, rng);
    (case.before, case.after) = (Reach::Constant(5), Reach::Constant(5));
    case.has_prevailing = true;
    // Right rows at t = 0..2: key 0 & 1 have positive values, key 2 has negative value (-5).
    for (at, row) in case.right.relation.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::INT, at as u64, false);
        row[1] = long(at as i64);
        row[2] = long(if at == 2 { -5 } else { 100 + at as i64 });
    }
    // Left rows all lie far past right (t = 1_000..1_029 -> all windows empty -> is_all_empty).
    // Rows 0..10 use keys 0/1 (valid prevailing); row 10 uses key 2 (negative prevailing -> Query error).
    for (at, row) in case.left.rows.iter_mut().enumerate() {
        let key = if at < 10 { (at % 2) as u64 } else { 2 };
        row[0] = value(SqlType::INT, key, false);
        row[1] = long(1_000 + at as i64);
    }
    let mut sliced = SlicedCase::new(case, false, rng);
    // TableCase::new overwrites row[time + 1] (index 2) with 0..len; restore our negative value on row 2.
    sliced.window.right.relation.rows[2][2] = long(-5);
    sliced.most = 30;
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let (mut driver, mut asof) = sliced.drivers(allocator).unwrap();
    let own = sliced.table.open(&sliced.window.right, allocator).unwrap();
    let left_batch = sliced.window.left.batch(&sliced.window.left.rows, rng);
    let mut found = RowBatch::new(allocator);
    let mut listed = RowBatch::new(allocator);
    let mut output = RowBatch::new(allocator);
    let mut searched = None;
    // Run ASOF to populate prevailing columns for all 30 left rows.
    unsafe { asof.begin(&own, &left_batch.descs, 30) }.unwrap();
    loop {
        let progress = unsafe { asof.next(&own, &mut found) }.unwrap();
        if progress == Progress::HasOutput {
            break;
        }
        let search = asof.search();
        sliced
            .table
            .answer(
                &sliced.window.right,
                progress,
                &own,
                search,
                &found,
                &mut searched,
                rng,
            )
            .unwrap();
    }
    let columns = found.columns().to_vec();
    unsafe { driver.begin_slice(&own, &columns, 30) }.unwrap();
    // Prime the slice (empty for t >= 1_000) so driver enters is_all_empty fast path.
    let mut sliced_mem = None;
    loop {
        let slices = driver.slices().unwrap();
        match unsafe { slices.next(&own, &mut listed) }.unwrap() {
            Progress::NeedsInput => {
                let (cols, rows) =
                    sliced
                        .table
                        .frame(&sliced.window.right, slices.wanted(), &mut sliced_mem, rng);
                let frame = FrameRows { columns: cols, rows, ..Default::default() };
                unsafe { slices.open_frame(&own, frame) }.unwrap();
            }
            Progress::HasOutput => {
                let lasting = vec![0u8; listed.columns().len()];
                unsafe { driver.push_slice(listed.columns(), listed.rows(), &lasting) }.unwrap();
            }
            Progress::DoneEarly => {
                while unsafe { driver.finish_slice() }.unwrap() == Progress::NotDone {}
                break;
            }
            other => panic!("unexpected slice progress {other:?}"),
        }
    }
    let mut emitted_rows = 0usize;
    let err = loop {
        match unsafe { driver.next(None, &mut output) } {
            Ok(Progress::NotDone) => {}
            Ok(Progress::HasOutput) => {
                emitted_rows += output.rows();
            }
            Err(err) => break err,
            Ok(other) => panic!("expected Query error after 10 rows, got {other:?}"),
        }
    };
    assert_eq!(
        emitted_rows, 10,
        "look_for_overflow must emit exact 10 preceding rows before failing at row 10"
    );
    assert!(
        matches!(err.kind(), KernelErrorKind::Query),
        "expected KernelErrorKind::Query, got {err:?}"
    );
    drop((
        output, listed, found, left_batch, searched, sliced_mem, own, asof, driver,
    ));
    assert_eq!(tas.rss_mem_used(), 0);

    // 2) Empty-window fast path across INCLUDE/EXCLUDE PREVAILING, SYMBOL keys, NULL left
    //    timestamps, count/sum/first/last, FOLLOWING..FOLLOWING, and mixed MICRO/NANO units.
    let mode_calls = [FIXED[0], FIXED[1], FIXED[2], FIXED[6], FIXED[7], FIXED[8]];
    for units in [SAME_UNIT, (MICRO, NANO), (NANO, MICRO)] {
        for has_prevailing in [false, true] {
            for (before, after) in [
                (Reach::Constant(50), Reach::Constant(50)),
                // FOLLOWING..FOLLOWING (window starts strictly after left row: before = -10, after = 20)
                (Reach::Constant(-10), Reach::Constant(20)),
            ] {
                let mut mode_case =
                    WindowCase::new(Some(SqlType::SYMBOL), units, (120, 6, 3), &mode_calls, rng);
                (mode_case.before, mode_case.after) = (before, after);
                mode_case.has_prevailing = has_prevailing;
                for (at, row) in mode_case.right.relation.rows.iter_mut().enumerate() {
                    row[1] = long((at * 10) as i64);
                }
                for (at, row) in mode_case.left.rows.iter_mut().enumerate() {
                    // Mix NULL timestamps, early non-empty rows, and far-future empty rows.
                    row[1] = if at % 17 == 0 {
                        null_of(units.0)
                    } else if at < 10 {
                        long((at * 5) as i64)
                    } else {
                        long(10_000 + (at * 10) as i64)
                    };
                }
                let mut mode_sliced = SlicedCase::new(mode_case, false, rng);
                mode_sliced.most = 40;
                mode_sliced.check(rng);
            }
        }
    }
}

#[test]
fn slice_rows_shrinks_blocks_across_wide_then_small_slices() {
    // Covers M3 end-to-end: first batch spans a wide window building large summary blocks,
    // followed by many narrow-window batches under a tight memory limit.
    let rng = &mut rng();
    let calls = [FIXED[0], FIXED[2], FIXED[4], FIXED[5]]; // count*, sum(LONG), min, max
    let mut case = WindowCase::new(Some(SqlType::INT), SAME_UNIT, (200, 1_500, 2), &calls, rng);
    (case.before, case.after) = (Reach::Column(3, TICKS), Reach::Column(4, TICKS));
    case.has_prevailing = false;
    for (at, row) in case.right.relation.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::INT, (at % 2) as u64, false);
        row[1] = long(at as i64);
    }
    for (at, row) in case.left.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::INT, (at % 2) as u64, false);
        if at < 10 {
            // Wide windows over first 400 rows to build summary blocks
            row[1] = long(200 + at as i64);
            row[3] = long(200);
            row[4] = long(200);
        } else {
            // Narrow disjoint slices advancing through the rest of the table
            row[1] = long(450 + (at * 5) as i64);
            row[3] = long(2);
            row[4] = long(2);
        }
    }
    let mut sliced = SlicedCase::new(case, false, rng);
    sliced.table = TableCase::new(&mut sliced.window.right, 250, false, rng);
    sliced.table.output = (0..sliced.window.right.relation.types.len() as u32).collect();
    sliced.batches = (0..20).map(|b| b * 10..(b + 1) * 10).collect();
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(384 << 10);
    let (actual, has_failed, _) = sliced.run(rng, &tas).unwrap();
    assert_eq!(tas.rss_mem_used(), 0);
    sliced.window.compare(
        actual,
        has_failed,
        "wide-then-small slices shrinking WindowBlocks under tight limit (M3)".to_string(),
    );
}

#[test]
fn lasting_native_and_short_varchars_do_not_truncate_slices_under_limit() {
    // Covers R2-H1: under a query memory limit (256 MiB or 16 MiB), variable-width probing via
    // `batch_limit` must NOT truncate `Slices::is_full` to 64 rows on lasting native VARCHARs or
    // short copied VARCHARs. A 50-row left batch spanning 240 right rows (< MANY_ROWS = 300 in
    // tests) must complete in a single slice (`ready == 50`) rather than splitting every 64 rows.
    let rng = &mut rng();
    let calls = [FIXED[0], call(Function::Count, &[2], SqlType::LONG)];
    for (is_lasting, limit) in [
        (true, 256usize << 20),
        (true, 16usize << 20),
        (false, 256usize << 20),
    ] {
        let mut case = WindowCase::new(Some(SqlType::INT), SAME_UNIT, (50, 240, 2), &calls, rng);
        (case.before, case.after) = (Reach::Constant(0), Reach::Constant(8));
        case.has_prevailing = false;
        for (at, row) in case.right.relation.rows.iter_mut().enumerate() {
            row[0] = value(SqlType::INT, (at % 2) as u64, false);
            row[1] = long(at as i64);
            row[4] = Some(format!("s{at}").into_bytes());
        }
        for (at, row) in case.left.rows.iter_mut().enumerate() {
            row[0] = value(SqlType::INT, (at % 2) as u64, false);
            row[1] = long((at * 4) as i64);
        }
        let mut sliced = SlicedCase::new(case, false, rng);
        sliced.table = TableCase::new(&mut sliced.window.right, 240, false, rng);
        sliced.table.output = (0..sliced.window.right.relation.types.len() as u32).collect();

        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let allocator = &tas.allocator();
        let (mut driver, _asof) = sliced.drivers(allocator).unwrap();
        let own = sliced.table.open(&sliced.window.right, allocator).unwrap();
        let left_batch = sliced.window.left.batch(&sliced.window.left.rows, rng);
        let mut listed = RowBatch::new(allocator);
        let mut joined = Joined::new(allocator);
        let mut sliced_mem = None;
        let mut lasting_batches = vec![];

        unsafe { driver.begin_slice(&own, &left_batch.descs, 50) }.unwrap();
        loop {
            let slices = driver.slices().unwrap();
            match unsafe { slices.next(&own, &mut listed) }.unwrap() {
                Progress::NeedsInput => {
                    let (cols, rows) = sliced.table.frame(
                        &sliced.window.right,
                        slices.wanted(),
                        &mut sliced_mem,
                        rng,
                    );
                    let frame = FrameRows { columns: cols, rows, ..Default::default() };
                    unsafe { slices.open_frame(&own, frame) }.unwrap();
                }
                Progress::HasOutput => {
                    let rows = read(listed.columns(), listed.rows());
                    let slice = sliced.window.right.relation.batch(&rows, rng);
                    let flags = vec![is_lasting as u8; slice.descs.len()];
                    unsafe { driver.push_slice(&slice.descs, rows.len(), &flags) }.unwrap();
                    if is_lasting {
                        lasting_batches.push(slice);
                    } else {
                        slice.end();
                    }
                }
                Progress::DoneEarly => {
                    while unsafe { driver.finish_slice() }.unwrap() == Progress::NotDone {}
                    break;
                }
                other => panic!("unexpected progress {other:?}"),
            }
        }
        let ready = driver.slices().unwrap().ready();
        assert_eq!(
            ready, 50,
            "lasting={is_lasting} limit={limit}: slice must not truncate at 64 rows (ready={ready})"
        );
        assert!(driver.slices().unwrap().read_spans_valid());
        let failed = sliced
            .window
            .join(&mut driver, None, left_batch.descs.len(), &mut joined, rng)
            .unwrap();
        assert!(!failed);
        for b in lasting_batches {
            b.end();
        }
        drop((joined, listed, left_batch, sliced_mem, own, driver, _asof));
        assert_eq!(tas.rss_mem_used(), 0);
        // Also verify exact oracle match via full SlicedCase runner.
        let (actual, has_failed, _) = sliced.run(rng, &tas).unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
        sliced.window.compare(
            actual,
            has_failed,
            format!("R2-H1 lasting={is_lasting} limit={limit}"),
        );
    }
}

#[test]
fn disjoint_spans_under_memory_full_never_store_inverted_span() {
    // Covers R2-L1: when `Slices` has disjoint spans (e.g., [10, 20] and [100, 110]) and
    // `memory_full` triggers right after reading the first row at t = 100 of span 1 (e.g.
    // span 0 has 3 rows < probe=4 so the first batch crosses into span 1 at t = 100),
    // `end_before(100)` computes `last = 99 < span1.first = 100` and must pop span 1 instead
    // of storing an inverted span (`first > last`). Also tests span 0 filling before span 1.
    let rng = &mut rng();
    let calls = [FIXED[0], call(Function::Count, &[2], SqlType::LONG)];
    // span0_rows=3 (< probe=4): first batch crosses from span 0 into span 1 at t=100 and triggers
    // memory_full -> end_before(100) pops inverted span 1.
    // span0_rows=8: memory_full triggers inside span 0 and bounds span 0 at to[0]=30.
    for (span0_rows, limit) in [(3usize, 256usize << 10), (8usize, 512usize << 10)] {
        let right_rows = span0_rows + 4;
        let mut case = WindowCase::new(
            Some(SqlType::INT),
            SAME_UNIT,
            (2, right_rows, 1),
            &calls,
            rng,
        );
        (case.before, case.after) = (Reach::Constant(0), Reach::Constant(20));
        case.has_prevailing = false;
        let pad = 32_768 - 5;
        for (at, row) in case.right.relation.rows.iter_mut().enumerate() {
            row[0] = value(SqlType::INT, 0, false);
            let t = if at < span0_rows {
                10 + at as i64
            } else {
                100 + (at - span0_rows) as i64
            };
            row[1] = long(t);
            row[4] = Some(format!("wide-{at:0>pad$}").into_bytes());
        }
        // Two disjoint windows: row 0 covers [10, 30] (span0_rows wide rows),
        // row 1 covers [100, 120] (disjoint span starting at 100 > to[0] = 30).
        case.left.rows[0][0] = value(SqlType::INT, 0, false);
        case.left.rows[0][1] = long(10);
        case.left.rows[1][0] = value(SqlType::INT, 0, false);
        case.left.rows[1][1] = long(100);

        let mut sliced = SlicedCase::new(case, false, rng);
        sliced.table = TableCase::new(&mut sliced.window.right, right_rows, false, rng);
        sliced.table.output = (0..sliced.window.right.relation.types.len() as u32).collect();

        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let allocator = &tas.allocator();
        let (mut driver, _asof) = sliced.drivers(allocator).unwrap();
        let own = sliced.table.open(&sliced.window.right, allocator).unwrap();
        let left_batch = sliced.window.left.batch(&sliced.window.left.rows, rng);
        let mut listed = RowBatch::new(allocator);
        let mut joined = Joined::new(allocator);
        let mut sliced_mem = None;

        let mut done = 0;
        while done < 2 {
            let rest: Vec<_> = left_batch
                .descs
                .iter()
                .map(|desc| behind(desc, done))
                .collect();
            unsafe { driver.begin_slice(&own, &rest, 2 - done) }.unwrap();
            loop {
                let slices = driver.slices().unwrap();
                match unsafe { slices.next(&own, &mut listed) }.unwrap() {
                    Progress::NeedsInput => {
                        let (cols, rows) = sliced.table.frame(
                            &sliced.window.right,
                            slices.wanted(),
                            &mut sliced_mem,
                            rng,
                        );
                        let frame = FrameRows { columns: cols, rows, ..Default::default() };
                        unsafe { slices.open_frame(&own, frame) }.unwrap();
                    }
                    Progress::HasOutput => {
                        let rows = read(listed.columns(), listed.rows());
                        let slice = sliced.window.right.relation.batch(&rows, rng);
                        let flags = vec![0u8; slice.descs.len()];
                        unsafe { driver.push_slice(&slice.descs, rows.len(), &flags) }.unwrap();
                        slice.end();
                    }
                    Progress::DoneEarly => {
                        while unsafe { driver.finish_slice() }.unwrap() == Progress::NotDone {}
                        break;
                    }
                    other => panic!("unexpected progress {other:?}"),
                }
            }
            let slices = driver.slices().unwrap();
            assert!(
                slices.read_spans_valid(),
                "span0_rows={span0_rows}: Slices::read must never hold an inverted span (first > last)"
            );
            let ready = slices.ready();
            if done == 0 {
                assert!(
                    slices.is_memory_full(),
                    "span0_rows={span0_rows}: expected memory_full to trigger on first slice"
                );
                assert_eq!(
                    ready, 1,
                    "span0_rows={span0_rows}: memory_full must finish row 0 before span 1"
                );
            }
            let failed = sliced
                .window
                .join(&mut driver, None, rest.len(), &mut joined, rng)
                .unwrap();
            assert!(!failed);
            done += ready;
        }
        let actual = std::mem::take(&mut joined.rows);
        drop((joined, listed, left_batch, sliced_mem, own, driver, _asof));
        assert_eq!(tas.rss_mem_used(), 0);
        sliced.window.compare(
            actual,
            false,
            format!("disjoint spans under memory_full span0_rows={span0_rows} (R2-L1)"),
        );
    }
}

#[test]
fn window_join_emits_earlier_rows_before_first_failure_query_error() {
    let rng = &mut StdRng::seed_from_u64(42);
    let way = Way { drivers: 1, has_threads: false, expected_rows: 0 };

    // 1. StringAgg with max_bytes = 10: rows 0..3 each produce "abc,abc" (7 bytes <= 10,
    // 21 bytes total > 10 so Totals::new must keep limits_groups = true). Row 3 has 3x "abcd"
    // (14 bytes > 10) before a failed slave cell in the same window.
    let string_agg = Call {
        params: &[b',' as i64, 10, POSITION as i64],
        ..call(Function::StringAgg, &[2], SqlType::VARCHAR)
    };
    let mut case = WindowCase::new(None, SAME_UNIT, (5, 11, 1), &[string_agg], rng);
    (case.before, case.after) = (Reach::Constant(0), Reach::Constant(20));
    case.most = 16;
    for (at, row) in case.left.rows.iter_mut().enumerate() {
        row[1] = long(at as i64 * 100);
    }
    let right_times = [0, 1, 100, 101, 200, 201, 300, 301, 302, 303, 400];
    for (at, row) in case.right.relation.rows.iter_mut().enumerate() {
        row[1] = long(right_times[at]);
        row[4] = if at < 6 {
            Some(b"abc".to_vec())
        } else if at < 9 {
            Some(b"abcd".to_vec())
        } else if at == 9 {
            failed(99)
        } else {
            Some(b"ok".to_vec())
        };
    }
    {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let spec = case.spec(false, None, allocator).unwrap();
        let side = case.collect(&spec, way, rng, allocator).unwrap();
        let mut driver = WindowDriver::new(spec, allocator).unwrap();
        let left_batch = case.left.batch(&case.left.rows, rng);
        // SAFETY: `left_batch` and `side` outlive the driver calls.
        unsafe { driver.begin(&side, &left_batch.descs, case.left.rows.len()) }.unwrap();
        let mut outputs = Outputs::new(allocator);
        let mut emitted = vec![];
        let error = loop {
            // SAFETY: as above.
            match unsafe { driver.next(Some(&side), outputs.batch()) } {
                Ok(Progress::NotDone) => {}
                Ok(Progress::HasOutput) => emitted.extend(outputs.take()),
                Err(error) => break error,
                Ok(other) => panic!("expected StringAgg query error, got {other:?}"),
            }
        };
        drop((outputs, driver, side));
        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(emitted.len(), 3, "rows 0..3 must emit before row 3 fails");
        for (at, row) in emitted.iter().enumerate() {
            assert_eq!(row[1], long(at as i64 * 100));
            assert_eq!(row[6], Some(b"abc,abc".to_vec()));
        }
        assert!(matches!(error.kind(), KernelErrorKind::Query));
        assert_eq!(error.position(), POSITION);
        assert_eq!(
            error.message(),
            "string_agg() result exceeds max size of 10 bytes"
        );
    }

    // 2. ArrayAgg(max_elements = 2) hits KernelError::query inside Piece::first_failure on row 3
    // before reaching row 3's failed slave cell; rows 0..3 must still be emitted.
    let array_agg = Call {
        params: &[2],
        ..call(Function::ArrayAgg, &[1], SqlType::double_array(1))
    };
    let mut arr_case = WindowCase::new(None, SAME_UNIT, (5, 11, 1), &[array_agg], rng);
    (arr_case.before, arr_case.after) = (Reach::Constant(0), Reach::Constant(20));
    arr_case.most = 16;
    for (at, row) in arr_case.left.rows.iter_mut().enumerate() {
        row[1] = long(at as i64 * 100);
    }
    for (at, row) in arr_case.right.relation.rows.iter_mut().enumerate() {
        row[1] = long(right_times[at]);
        row[3] = if at == 9 {
            failed(99)
        } else {
            long(((at + 1) as f64).to_bits() as i64)
        };
    }
    {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let spec = arr_case.spec(false, None, allocator).unwrap();
        let mut driver = WindowDriver::new(spec, allocator).unwrap();
        let (actual, has_failed) = arr_case.join_all(&mut driver, way, rng, allocator).unwrap();
        drop(driver);
        assert_eq!(tas.rss_mem_used(), 0);
        assert!(has_failed);
        assert_eq!(
            actual.len(),
            3,
            "rows 0..3 must emit before row 3 array_agg query error"
        );
        for (at, row) in actual.iter().enumerate() {
            assert_eq!(row[1], long(at as i64 * 100));
        }
    }

    // 3. Row 1 ALSO overflows ArrayAgg(max_elements = 2) with no failed cell while row 3 hits
    // RowFailure::Query in Piece::first_failure: overflow binary search (without = 0) must still
    // find row 1 and emit only row 0.
    let mut earlier_row = arr_case.right.relation.rows[2].clone();
    earlier_row[1] = long(102);
    earlier_row[3] = long((100.0f64).to_bits() as i64);
    arr_case.right.relation.rows.insert(4, earlier_row);
    {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let spec = arr_case.spec(false, None, allocator).unwrap();
        let mut driver = WindowDriver::new(spec, allocator).unwrap();
        let (actual, has_failed) = arr_case.join_all(&mut driver, way, rng, allocator).unwrap();
        drop(driver);
        assert_eq!(tas.rss_mem_used(), 0);
        assert!(has_failed);
        assert_eq!(
            actual.len(),
            1,
            "only row 0 must emit when row 1 also overflows"
        );
        assert_eq!(actual[0][1], long(0));
    }
}

#[test]
fn null_times_overflow_bounds_and_prevailing_with_null_right_row() {
    let rng = &mut StdRng::seed_from_u64(11);
    let count_call = [call(Function::CountStar, &[], SqlType::LONG)];

    // 1) NULL left time, overflowed future window [i64::MAX + 5, i64::MAX + 15],
    //    and underflowed past window [i64::MIN - 9, i64::MIN - 4].
    for has_prevailing in [false, true] {
        for has_pairs in [false, true] {
            for (before, after, left_times, right_times, expected_counts) in [
                // NULL left time must produce 0 rows even with negative before and INCLUDE PREVAILING.
                (
                    -10i64,
                    20i64,
                    vec![i64::MIN, 50],
                    vec![10, 60, 70],
                    if has_prevailing {
                        vec![0i64, 2]
                    } else {
                        vec![0, 2]
                    },
                ),
                // Overflowed future window: [i64::MAX + 5, i64::MAX + 15].
                // Must NOT fabricate [i64::MAX, i64::MAX] when EXCLUDE PREVAILING;
                // when INCLUDE PREVAILING, only the single prevailing row at i64::MAX matches.
                (
                    -5i64,
                    15i64,
                    vec![i64::MAX],
                    vec![i64::MAX - 1, i64::MAX, i64::MAX],
                    if has_prevailing { vec![1i64] } else { vec![0] },
                ),
                // Underflowed past window: [i64::MIN - 9, i64::MIN - 4].
                // Always empty even with INCLUDE PREVAILING.
                (
                    10i64,
                    -5i64,
                    vec![i64::MIN + 1],
                    vec![i64::MIN + 1, i64::MIN + 2],
                    vec![0i64],
                ),
            ] {
                let mut case = WindowCase::new(
                    None,
                    SAME_UNIT,
                    (left_times.len(), right_times.len(), 1),
                    &count_call,
                    rng,
                );
                (case.before, case.after) = (Reach::Constant(before), Reach::Constant(after));
                case.has_prevailing = has_prevailing;
                if has_pairs {
                    case.pairing = Some(Pairing { has_filter: true, share: 1, fails_at: 0 });
                }
                for (row, &ts) in case.left.rows.iter_mut().zip(&left_times) {
                    row[1] = long(ts);
                    row[LEFT_VALUE] = long(0);
                }
                for (row, &ts) in case.right.relation.rows.iter_mut().zip(&right_times) {
                    row[1] = long(ts);
                    row[2] = long(0);
                }
                // Check against both oracle and explicit expected counts (collected + sliced table).
                case.check(rng);
                let tas = TestAllocatorState::new();
                let way = Way { drivers: 1, has_threads: false, expected_rows: 0 };
                let (actual, failed) = case.run(way, rng, &tas).unwrap();
                assert!(!failed);
                let counts: Vec<i64> = actual.iter().map(|row| time_of(&row[6])).collect();
                assert_eq!(
                    counts, expected_counts,
                    "before={before} after={after} prevailing={has_prevailing} pairs={has_pairs}"
                );
            }
        }
    }

    // 2) Prevailing::InSide when right row 0 has NULL_TIME: must never include NULL_TIME row 0,
    //    both without pair filter and with pair filter (has_candidates).
    for has_pairs in [false, true] {
        let mut case = WindowCase::new(None, SAME_UNIT, (2, 2, 1), &count_call, rng);
        (case.before, case.after) = (Reach::Constant(10), Reach::Constant(10));
        case.has_prevailing = true;
        if has_pairs {
            case.pairing = Some(Pairing { has_filter: true, share: 1, fails_at: 0 });
        }
        // Left at 50 (window [40, 60] empty, only right row before it is NULL_TIME at row 0)
        // Left at 150 (window [140, 160] empty, right row 1 at 100 must prevail).
        case.left.rows[0][1] = long(50);
        case.left.rows[1][1] = long(150);
        case.left.rows[0][LEFT_VALUE] = long(0);
        case.left.rows[1][LEFT_VALUE] = long(0);
        case.right.relation.rows[0][1] = long(i64::MIN);
        case.right.relation.rows[0][2] = long(0);
        case.right.relation.rows[1][1] = long(100);
        case.right.relation.rows[1][2] = long(0);

        let tas = TestAllocatorState::new();
        let way = Way { drivers: 1, has_threads: false, expected_rows: 0 };
        let (actual, failed) = case.run(way, rng, &tas).unwrap();
        assert!(!failed);
        let counts: Vec<i64> = actual.iter().map(|row| time_of(&row[6])).collect();
        assert_eq!(counts, vec![0, 1], "has_pairs={has_pairs}");
    }
}

#[test]
fn dict_layout_in_time_window_pairs() {
    use crate::kernel::expr::input::{layout, VARCHAR_ASCII};

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut rng = StdRng::seed_from_u64(77);

    // Window join with `Pairing` where `driver.resolve(side, &outputs)` feeds `layout::DICT`
    // (`VARCHAR` and `LONG`) aggregate arguments with non-zero `dict_id` in `desc.symbols`.
    let left_times = [10i64, 30, 50];
    let right_times = [10i64, 15, 25, 30, 45];
    let left_rel = Relation::new(
        vec![SqlType::LONG, SqlType::TIMESTAMP_MICRO],
        left_times
            .iter()
            .enumerate()
            .map(|(i, &t)| vec![long(i as i64), long(t)])
            .collect(),
        1,
        &mut rng,
    );
    let right_rel = Relation::new(
        vec![SqlType::LONG, SqlType::TIMESTAMP_MICRO, SqlType::LONG],
        right_times
            .iter()
            .enumerate()
            .map(|(i, &t)| vec![long(i as i64), long(t), long((i as i64 + 1) * 10)])
            .collect(),
        2,
        &mut rng,
    );
    let right_parts = RightParts {
        keys: &[],
        columns: 3,
        time: (1, SqlType::TIMESTAMP_MICRO),
        output: &[],
        dense: &[(2, SqlType::LONG)],
    };
    let right_side_spec = Arc::new_in(
        RightSpec::new(right_parts, allocator).unwrap(),
        allocator.clone(),
    );
    let calls = [
        WindowCall {
            function: Function::CountDistinct,
            args: &[0],
            condition: None,
            result: SqlType::LONG,
            params: &[],
            position: 0,
        },
        WindowCall {
            function: Function::Sum,
            args: &[1],
            condition: None,
            result: SqlType::LONG,
            params: &[],
            position: 1,
        },
    ];
    let frames = FrameParts {
        time: (1, SqlType::TIMESTAMP_MICRO),
        before: Reach::Constant(10),
        after: Reach::Constant(10),
        prevailing: Prevailing::Nowhere,
    };
    let pairs = PairParts {
        left: &[0],
        has_filter: false,
        args: &[SqlType::VARCHAR, SqlType::LONG],
    };
    let spec = Arc::new_in(
        WindowSpec::new(
            Source::Collected(Arc::clone(&right_side_spec)),
            frames,
            None,
            Some(pairs),
            &calls,
            allocator,
        )
        .unwrap(),
        allocator.clone(),
    );

    // Collect right side
    let side = Side::new(&right_side_spec, Some(&spec), 5, 1, allocator).unwrap();
    let mut side_driver = SideDriver::new(&right_side_spec, Some(&spec), 0, allocator).unwrap();
    let right_batch = right_rel.batch(&right_rel.rows, &mut rng);
    let lasting = [0u8; 3];
    assert!(unsafe {
        side_driver.right.push(
            &side.right,
            &right_batch.descs,
            right_rel.rows.len(),
            Tokens::From(0),
            &lasting,
        )
    }
    .unwrap());
    side.right.finish(&mut side_driver.right).unwrap();
    loop {
        let tasks = unsafe { side.next_round(&right_rel.symbols()) }.unwrap();
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            side.merge(&mut side_driver, task).unwrap();
        }
    }

    // Run left batch with `Pairs::add` receiving `layout::DICT` columns (non-zero `dict_id`!).
    let mut driver = WindowDriver::new(Arc::clone(&spec), allocator).unwrap();
    let left_batch = left_rel.batch(&left_rel.rows, &mut rng);
    unsafe { driver.begin(&side, &left_batch.descs, left_rel.rows.len()) }.unwrap();

    let dict_strings = ["tag_a", "tag_b", "tag_c"];
    let dict_v_aux: Vec<[u64; 2]> = dict_strings
        .iter()
        .map(|s| {
            [
                ((s.len() as u64) << 4) | VARCHAR_ASCII | 1,
                s.as_ptr() as u64,
            ]
        })
        .collect();
    let dict_l_aux = [100i64, 200, 300];
    let mut held_codes: Vec<(Vec<i32>, Vec<i32>)> = Vec::new();
    let mut out_batch = RowBatch::new(allocator);
    let mut results: Vec<(i64, i64)> = Vec::new();
    loop {
        let progress = unsafe { driver.next(Some(&side), &mut out_batch) }.unwrap();
        match progress {
            Progress::NotDone => {}
            Progress::Evaluate => {
                let n = out_batch.rows();
                // Derive deterministic codes from pair column 1 (right col 2: 10, 20, 30, 40, 50)
                let mut r_reader = ColumnReader::new(SqlType::LONG, allocator).unwrap();
                unsafe { r_reader.read(&out_batch.columns()[1], 1, n, Tier::detect()) }.unwrap();
                let r_vals: &[i64] = r_reader.vector().values().unwrap();
                let v_codes: Vec<i32> = r_vals
                    .iter()
                    .map(|&v| match v {
                        10 | 20 => 0, // "tag_a"
                        30 => 1,      // "tag_b"
                        40 => -1,     // NULL
                        _ => 2,       // "tag_c"
                    })
                    .collect();
                let l_codes: Vec<i32> = r_vals.iter().map(|&v| ((v / 10 - 1) % 3) as i32).collect();
                held_codes.push((v_codes, l_codes));
                let (vc, lc) = held_codes.last().unwrap();
                let v_desc = ColumnDesc {
                    layout: layout::DICT,
                    ty: SqlType::VARCHAR.code(),
                    data: vc.as_ptr() as u64,
                    data_size: std::mem::size_of_val(vc.as_slice()) as u64,
                    aux: dict_v_aux.as_ptr() as u64,
                    aux_size: std::mem::size_of_val(dict_v_aux.as_slice()) as u64,
                    identity_step: 1,
                    symbols: 0xDEAD_BEEF_1001, // non-pointer dict_id!
                    ..ColumnDesc::default()
                };
                let l_desc = ColumnDesc {
                    layout: layout::DICT,
                    ty: SqlType::LONG.code(),
                    data: lc.as_ptr() as u64,
                    data_size: std::mem::size_of_val(lc.as_slice()) as u64,
                    aux: dict_l_aux.as_ptr() as u64,
                    aux_size: std::mem::size_of_val(dict_l_aux.as_slice()) as u64,
                    identity_step: 1,
                    symbols: 0xDEAD_BEEF_1002, // non-pointer dict_id!
                    ..ColumnDesc::default()
                };
                unsafe { driver.resolve(Some(&side), &[v_desc, l_desc]) }.unwrap();
            }
            Progress::HasOutput => {
                let n = out_batch.rows();
                let mut cd_r = ColumnReader::new(SqlType::LONG, allocator).unwrap();
                let mut sum_r = ColumnReader::new(SqlType::LONG, allocator).unwrap();
                unsafe {
                    cd_r.read(&out_batch.columns()[2], 2, n, Tier::detect())
                        .unwrap();
                    sum_r
                        .read(&out_batch.columns()[3], 3, n, Tier::detect())
                        .unwrap();
                }
                let cds: &[i64] = cd_r.vector().values().unwrap();
                let sums: &[i64] = sum_r.vector().values().unwrap();
                for (&c, &s) in cds.iter().zip(sums) {
                    results.push((c, s));
                }
            }
            Progress::NeedsInput | Progress::DoneEarly => break,
            Progress::Failed => panic!("unexpected failure"),
        }
    }
    // Left 0 (t=10, window [0, 20]): right rows 0(10->tag_a,100), 1(20->tag_a,200) -> cd=1, sum=300
    // Left 1 (t=30, window [20, 40]): right rows 2(30->tag_b,300), 3(40->NULL,100) -> cd=1, sum=400
    // Left 2 (t=50, window [40, 60]): right row 4(50->tag_c,200) -> cd=1, sum=200
    assert_eq!(results, vec![(1, 300), (1, 400), (1, 200)]);

    drop((
        out_batch,
        driver,
        side_driver,
        side,
        spec,
        right_side_spec,
        left_batch,
        right_batch,
        held_codes,
    ));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn window_driver_and_ffi_reject_rows_exceeding_batch_rows() {
    use crate::kernel::boundary::FAILED;
    use crate::kernel::held::Held;
    use crate::kernel::time::ffi::windows::qdb_time_begin_window;
    use crate::kernel::BATCH_ROWS;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    let right_parts = RightParts {
        keys: &[],
        columns: 2,
        time: (0, MICRO),
        output: &[],
        dense: &[(1, SqlType::LONG)],
    };
    let right_spec = Arc::try_new_in(
        RightSpec::new(right_parts, allocator).unwrap(),
        allocator.clone(),
    )
    .unwrap();
    let calls = [WindowCall {
        function: Function::Count,
        args: &[0],
        condition: None,
        result: SqlType::LONG,
        params: &[],
        position: 0,
    }];
    let frames = FrameParts {
        time: (0, MICRO),
        before: Reach::Constant(10),
        after: Reach::Constant(10),
        prevailing: Prevailing::Nowhere,
    };
    let spec = Arc::try_new_in(
        WindowSpec::new(
            Source::Collected(Arc::clone(&right_spec)),
            frames,
            None,
            None,
            &calls,
            allocator,
        )
        .unwrap(),
        allocator.clone(),
    )
    .unwrap();
    let side = Side::new(&right_spec, Some(&spec), 2, 1, allocator).unwrap();
    let mut side_drv = SideDriver::new(&right_spec, Some(&spec), 0, allocator).unwrap();
    side.right.finish(&mut side_drv.right).unwrap();
    while let tasks @ 1.. = unsafe { side.next_round(&[]) }.unwrap() {
        for task in 0..tasks {
            side.merge(&mut side_drv, task).unwrap();
        }
    }
    let mut driver = WindowDriver::new(Arc::clone(&spec), allocator).unwrap();
    let ts = [10i64];
    let cols = [crate::kernel::time::dense(MICRO, &ts)];
    // Direct Rust API rejects rows > BATCH_ROWS.
    assert!(unsafe { driver.begin(&side, &cols, BATCH_ROWS + 1) }.is_err());

    // FFI rejects rows > BATCH_ROWS.
    let mut held_drv = Held::new_for_test(driver, allocator.clone());
    let held_side = Held::new_for_test(side, allocator.clone());
    assert_eq!(
        qdb_time_begin_window(
            &mut held_drv,
            &held_side,
            cols.as_ptr(),
            1,
            (BATCH_ROWS + 1) as i32
        ),
        FAILED
    );

    drop((held_drv, held_side, side_drv, spec, right_spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn keyed_long_and_short_double_windows_match_oracle_with_special_floats_and_prevailing() {
    let mut rng = StdRng::seed_from_u64(0xD00B_2026);
    let calls = [
        call(Function::CountStar, &[], SqlType::LONG),
        call(Function::Count, &[1], SqlType::LONG),
        call(Function::Sum, &[1], SqlType::DOUBLE),
        call(Function::Avg, &[1], SqlType::DOUBLE),
        call(Function::Min, &[1], SqlType::DOUBLE),
        call(Function::Max, &[1], SqlType::DOUBLE),
        call(Function::First, &[1], SqlType::DOUBLE),
        call(Function::Last, &[1], SqlType::DOUBLE),
    ];

    // Exercise both long keyed DOUBLE windows (avg >= 200 rows -> keyed `add_rising` path,
    // skipping segment-tree `Blocks` on sliced tables) and short windows (< BLOCK rows),
    // with INCLUDE PREVAILING and EXCLUDE PREVAILING across SYMBOL, INT, and VARCHAR keys.
    for key in [SqlType::SYMBOL, SqlType::INT, SqlType::VARCHAR] {
        for &(before, after, right_rows, keys) in &[
            (250i64, 0i64, 1_600usize, 4u64), // long keyed windows (~200+ rows/window)
            (4, 2, 1_200, 10),                // short keyed windows (< BLOCK)
        ] {
            for has_prevailing in [false, true] {
                let mut case = WindowCase::new(
                    Some(key),
                    SAME_UNIT,
                    (200, right_rows, keys),
                    &calls,
                    &mut rng,
                );
                case.before = Reach::Constant(before);
                case.after = Reach::Constant(after);
                case.has_prevailing = has_prevailing;
                case.most = 100;

                // Strictly ascending timestamps and deterministic special DOUBLE values
                // (NULL/NaN, -0.0, +0.0, subnormals, small/large finite values).
                for (i, row) in case.right.relation.rows.iter_mut().enumerate() {
                    row[1] = long(10_000 + i as i64);
                    let val = match i % 11 {
                        0 => f64::NAN,
                        1 => -0.0,
                        2 => 0.0,
                        3 => f64::MIN_POSITIVE,
                        4 => -1e-6,
                        _ => ((i as i64 % 25) - 12) as f64 * 0.25,
                    };
                    row[3] = long(val.to_bits() as i64);
                }
                for (i, row) in case.left.rows.iter_mut().enumerate() {
                    row[1] = long(10_000 + (i as i64) * (right_rows as i64 / 200));
                }

                // 1. Collected right side.
                case.check(&mut rng);

                // 2. Sliced table right side (also exercises ASOF forward sweep for prevailing).
                let mut sliced = SlicedCase::new(case, false, &mut rng);
                sliced.most = 100;
                sliced.check(&mut rng);
            }
        }
    }

    // Exercise extreme finite values (`f64::MAX`, `f64::MIN`, `MIN_POSITIVE`, `-0.0`, `NaN`) on
    // keyed long windows across Collected & Sliced table right sides, and separately verify
    // QuestDB's `Numbers.isNull(double)` semantics for `+/-Inf` (treated as NULL by `Count`/`Min`/`Max`).
    let extreme_calls = [
        call(Function::CountStar, &[], SqlType::LONG),
        call(Function::Count, &[1], SqlType::LONG),
        call(Function::Min, &[1], SqlType::DOUBLE),
        call(Function::Max, &[1], SqlType::DOUBLE),
        call(Function::First, &[1], SqlType::DOUBLE),
        call(Function::Last, &[1], SqlType::DOUBLE),
    ];
    let mut extreme_case = WindowCase::new(
        Some(SqlType::SYMBOL),
        SAME_UNIT,
        (120, 1_200, 3),
        &extreme_calls,
        &mut rng,
    );
    extreme_case.before = Reach::Constant(300);
    extreme_case.after = Reach::Constant(0);
    extreme_case.has_prevailing = true;
    for (i, row) in extreme_case.right.relation.rows.iter_mut().enumerate() {
        row[1] = long(1_000 + i as i64);
        let val = match i % 7 {
            0 => f64::NAN,
            1 => f64::MAX / 4.0,
            2 => f64::MIN / 4.0,
            3 => -0.0,
            4 => f64::MIN_POSITIVE,
            _ => (i % 13) as f64 - 6.0,
        };
        row[3] = long(val.to_bits() as i64);
    }
    for (i, row) in extreme_case.left.rows.iter_mut().enumerate() {
        row[1] = long(1_000 + i as i64 * 10);
    }
    extreme_case.check(&mut rng);
    let mut extreme_sliced = SlicedCase::new(extreme_case, false, &mut rng);
    extreme_sliced.most = 120;
    extreme_sliced.check(&mut rng);

    // Explicitly verify `+/-Inf` on keyed long DOUBLE windows matches QuestDB's `!is_finite()` NULL rule.
    {
        let tas = TestAllocatorState::new();
        let mut inf_case = WindowCase::new(
            Some(SqlType::SYMBOL),
            SAME_UNIT,
            (60, 600, 2),
            &[
                call(Function::CountStar, &[], SqlType::LONG),
                call(Function::Count, &[1], SqlType::LONG),
                call(Function::Min, &[1], SqlType::DOUBLE),
                call(Function::Max, &[1], SqlType::DOUBLE),
            ],
            &mut rng,
        );
        inf_case.before = Reach::Constant(200);
        inf_case.after = Reach::Constant(0);
        inf_case.has_prevailing = false;
        for (i, row) in inf_case.right.relation.rows.iter_mut().enumerate() {
            row[0] = value(SqlType::SYMBOL, (i % 2) as u64, false);
            row[1] = long(1_000 + i as i64);
            // Only rows with i % 4 == 3 are finite (value = 42.0); others are NaN, +Inf, -Inf.
            let val = match i % 4 {
                0 => f64::NAN,
                1 => f64::INFINITY,
                2 => f64::NEG_INFINITY,
                _ => 42.0,
            };
            row[3] = long(val.to_bits() as i64);
        }
        for (i, row) in inf_case.left.rows.iter_mut().enumerate() {
            row[0] = value(SqlType::SYMBOL, (i % 2) as u64, false);
            row[1] = long(1_200 + i as i64 * 6);
        }
        let l_types = inf_case.left.types.clone();
        let l_rows = std::mem::take(&mut inf_case.left.rows);
        inf_case.left = Relation::new(l_types, l_rows, 1, &mut rng);
        let r_types = inf_case.right.relation.types.clone();
        let r_rows = std::mem::take(&mut inf_case.right.relation.rows);
        inf_case.right.relation = Relation::new(r_types, r_rows, 2, &mut rng);
        let mut sliced = SlicedCase::new(inf_case, false, &mut rng);
        sliced.most = 60;
        let (rows, has_failed, _) = sliced.run(&mut rng, &tas).unwrap();
        assert!(!has_failed);
        assert_eq!(rows.len(), 60);
        for (idx, row) in rows.iter().enumerate() {
            let count_star = time_of(&row[6]);
            let count_finite = time_of(&row[7]);
            let min_val = f64::from_bits(time_of(&row[8]) as u64);
            let max_val = f64::from_bits(time_of(&row[9]) as u64);
            assert!(
                count_star >= 90,
                "row {idx}: expected long window, got {count_star}"
            );
            if idx % 2 == 0 {
                // Even key has only i % 4 == 0 (NaN) and i % 4 == 2 (-Inf) -> all NULL!
                assert_eq!(count_finite, 0, "row {idx}: -Inf/NaN must be NULL");
                assert!(min_val.is_nan() && max_val.is_nan());
            } else {
                // Odd key has i % 4 == 1 (+Inf, NULL) and i % 4 == 3 (42.0, finite).
                assert!(count_finite > 0 && count_finite < count_star);
                assert_eq!(min_val, 42.0);
                assert_eq!(max_val, 42.0);
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // OOM check on keyed long DOUBLE window (`KeyedOrderScratch` + `add_shared_ordered`).
    let mut oom_case = WindowCase::new(
        Some(SqlType::SYMBOL),
        SAME_UNIT,
        (80, 600, 4),
        &calls[..6],
        &mut rng,
    );
    oom_case.before = Reach::Constant(200);
    oom_case.after = Reach::Constant(0);
    oom_case.has_prevailing = true;
    for (i, row) in oom_case.right.relation.rows.iter_mut().enumerate() {
        row[1] = long(5_000 + i as i64);
    }
    for (i, row) in oom_case.left.rows.iter_mut().enumerate() {
        row[1] = long(5_000 + i as i64 * 7);
    }
    let oom_sliced = SlicedCase::new(oom_case, false, &mut rng);
    breach_everywhere(|tas| {
        let mut r = StdRng::seed_from_u64(0xD00B_2027);
        oom_sliced.run(&mut r, tas).map(|_| ())
    });
}

/// Time M7 (`FirstLastText` + `MinMaxText` monotonic deque on `VARCHAR`) and M6 (cooperative
/// `GROWING_WORK_BUDGET` yield inside `first_not_null` / `last_not_null` all-NULL scan).
#[test]
fn round2_window_join_text_first_last_min_max_and_all_null_yield() {
    let mut rng = StdRng::seed_from_u64(0x52_A706);

    // 1. M7: `first`, `first_not_null`, `last`, `last_not_null`, `min`, `max` on `VARCHAR`
    //    mixed with `count_distinct(LONG)` across prevailing + non-prevailing, empty windows,
    //    NULLs, and multi-byte UTF-8 values.
    let text_calls = [
        call(Function::First, &[2], SqlType::VARCHAR),
        call(Function::FirstNotNull, &[2], SqlType::VARCHAR),
        call(Function::Last, &[2], SqlType::VARCHAR),
        call(Function::LastNotNull, &[2], SqlType::VARCHAR),
        call(Function::Min, &[2], SqlType::VARCHAR),
        call(Function::Max, &[2], SqlType::VARCHAR),
        call(Function::CountDistinct, &[0], SqlType::LONG),
    ];
    for has_prevailing in [false, true] {
        let mut case = WindowCase::new(
            Some(SqlType::SYMBOL),
            SAME_UNIT,
            (180, 900, 6),
            &text_calls,
            &mut rng,
        );
        case.before = Reach::Constant(120);
        case.after = Reach::Constant(40);
        case.has_prevailing = has_prevailing;
        for (i, row) in case.right.relation.rows.iter_mut().enumerate() {
            row[1] = long(1_000 + i as i64 * 2);
            row[4] = match i % 5 {
                0 => None,
                1 => Some(format!("alpha_{:03}", i % 17).into_bytes()),
                2 => Some(format!("zeta_{:03}", i % 13).into_bytes()),
                3 => Some(format!("utf8_é_{:03}", i % 11).into_bytes()),
                _ => Some(b"".to_vec()),
            };
        }
        for (i, row) in case.left.rows.iter_mut().enumerate() {
            row[1] = long(900 + i as i64 * 11);
        }
        case.check(&mut rng);
    }

    // 2. M6: huge all-NULL window (70,000 right rows, > `GROWING_WORK_BUDGET = 65_536`) under
    //    `first_not_null(VARCHAR)` and `last_not_null(VARCHAR)` must yield cooperatively and still
    //    return exact NULL / prevailing results without leaking memory.
    {
        let calls_nn = [
            call(Function::FirstNotNull, &[2], SqlType::VARCHAR),
            call(Function::LastNotNull, &[2], SqlType::VARCHAR),
        ];
        let mut case = WindowCase::new(None, SAME_UNIT, (4, 70_000, 1), &calls_nn, &mut rng);
        case.before = Reach::Constant(100_000);
        case.after = Reach::Constant(100_000);
        case.has_prevailing = false;
        for (i, row) in case.right.relation.rows.iter_mut().enumerate() {
            row[1] = long(i as i64);
            row[4] = None; // all-NULL right window
        }
        for (i, row) in case.left.rows.iter_mut().enumerate() {
            row[1] = long(35_000 + i as i64);
        }
        case.check(&mut rng);
    }
}
