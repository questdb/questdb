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

//! FILL against a model that computes one cell after the other.

#[cfg(feature = "jni-exports")]
mod calls;
mod keyed;
mod stream;
mod unkeyed;
mod ways;

use crate::allocator::QdbAllocator;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::time::buckets::{Clock, GridSpec};
use crate::kernel::expr::ops::time::calendar::LONG_NULL;
use crate::kernel::expr::tests::time::register;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::fill::line::is_linear;
use crate::kernel::fill::{Fill, FillSpec};
use crate::kernel::fixtures::*;
use rand::rngs::StdRng;
use rand::RngExt;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use ways::Ride;

const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;
/// The first line of the grids of hours.
const START: i64 = -5 * HOUR;

/// The grid of a case, whose first bucket is the line 0.
#[derive(Copy, Clone, Debug)]
enum Step {
    Hours,
    /// Those in nanoseconds.
    NanoHours,
    /// From 1968-11 on.
    Months,
    /// From 2024-03-20 on in `Test/Zone`, where 2024-03-31 has 23 hours and 2024-10-27 has 25.
    Days,
    /// From 2011-12-20 on in `Test/Samoa`, where no 2011-12-30 was and 2012-04-01 has 25 hours.
    SamoaDays,
}

const CALENDARS: [Step; 4] = [Step::NanoHours, Step::Months, Step::Days, Step::SamoaDays];

impl Step {
    fn bucket(self, line: usize) -> i64 {
        let at = line as i64;
        match self {
            Self::Hours => START + at * HOUR,
            Self::NanoHours => (START + at * HOUR) * 1_000,
            Self::Months => {
                // the months and the days since 1968-01, which starts a leap year
                let (year, month) = ((at + 10) / 12, (at + 10) % 12);
                let first = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334][month as usize];
                let leap_days = (year + 3) / 4 + (year % 4 == 0 && month > 1) as i64;
                (year * 365 + leap_days + first - 731) * DAY
            }
            Self::Days => {
                1_710_889_200_000_000 + at * DAY - (12..222).contains(&line) as i64 * HOUR
            }
            Self::SamoaDays => 1_324_375_200_000_000 + at * DAY + (line > 102) as i64 * HOUR,
        }
    }

    fn line_of(self, row: &Row) -> usize {
        let at = as_long(&row[0]);
        match self {
            Self::Hours => ((at - START) / HOUR) as usize,
            _ => (0..).find(|&line| self.bucket(line + 1) > at).unwrap(),
        }
    }
}

/// A FILL: its columns are the bucket, the keys, and the values.
struct Case {
    relation: Relation,
    step: Step,
    /// The columns of the key.
    keys: usize,
    fills: Vec<Fill>,
    /// The value of each column that a constant fills, and NULL for the others.
    constants: Row,
    is_data_first: bool,
    /// The lines that the grid has, or `None` for a grid that ends with the last row.
    lines: Option<usize>,
    /// The ways of each key, from which [`Fill::Way`] has its values.
    rides: Vec<Vec<Ride>>,
    /// One step of a FILL with keys, a call that merges or reads, and the bytes that it may take.
    squeeze: Option<(usize, usize)>,
}

fn bucket(line: usize) -> i64 {
    Step::Hours.bucket(line)
}

fn line_of(row: &Row) -> usize {
    Step::Hours.line_of(row)
}

fn as_long(cell: &Cell) -> i64 {
    i64::from_le_bytes(cell.as_ref().unwrap()[..].try_into().unwrap())
}

/// The number that a line goes through.
fn as_double(ty: SqlType, cell: &Cell) -> f64 {
    let bytes = cell.as_ref().unwrap();
    match ty.tag() {
        tag::BYTE => bytes[0] as i8 as f64,
        tag::SHORT => i16::from_le_bytes(bytes[..].try_into().unwrap()) as f64,
        tag::CHAR => u16::from_le_bytes(bytes[..].try_into().unwrap()) as f64,
        tag::INT => i32::from_le_bytes(bytes[..].try_into().unwrap()) as f64,
        tag::LONG => as_long(cell) as f64,
        tag::FLOAT => f32::from_le_bytes(bytes[..].try_into().unwrap()) as f64,
        _ => f64::from_le_bytes(bytes[..].try_into().unwrap()),
    }
}

/// The value at `x` on the line through two others.
fn on_line(ty: SqlType, x: i64, (x1, y1): (i64, &Cell), (x2, y2): (i64, &Cell)) -> Cell {
    if let Some(failure) = [y1, y2].into_iter().find(|cell| is_failed(cell)) {
        return failure.clone();
    }
    let has_null = matches!(ty.tag(), tag::CHAR | tag::INT | tag::LONG);
    if has_null && (is_null(ty, y1) || is_null(ty, y2)) {
        return null_of(ty);
    }
    let (y1, y2) = (as_double(ty, y1), as_double(ty, y2));
    let (left, right) = ((x2 - x) as f64, (x - x1) as f64);
    let mut y = (y1 * left + y2 * right) / (x2 - x1) as f64;
    if !y.is_finite() {
        let span = (x2 - x1) as f64;
        y = y1 * (left / span) + y2 * (right / span);
    }
    Some(match ty.tag() {
        tag::BYTE => (y as i32 as i8).to_le_bytes().to_vec(),
        tag::SHORT => (y as i32 as i16).to_le_bytes().to_vec(),
        tag::CHAR => (y as i32 as u16).to_le_bytes().to_vec(),
        tag::INT => (y as i32).to_le_bytes().to_vec(),
        tag::LONG => (y as i64).to_le_bytes().to_vec(),
        tag::FLOAT => (y as f32).to_le_bytes().to_vec(),
        _ => y.to_le_bytes().to_vec(),
    })
}

/// Numbers that are NaN have one form, whatever computed them.
fn plain(ty: SqlType, cell: Cell) -> Cell {
    let is_float = matches!(ty.tag(), tag::FLOAT | tag::DOUBLE);
    if is_float && !is_failed(&cell) && is_null(ty, &cell) {
        return null_of(ty);
    }
    cell
}

/// Canonicalizes FLOAT/DOUBLE key cells (`-0.0 -> +0.0`, any NaN -> canonical NaN) to match
/// `KeyMap` key equality semantics.
fn canonical_key_cell(ty: SqlType, cell: &Cell) -> Cell {
    let Some(bytes) = cell else {
        return None;
    };
    if is_failed(cell) {
        return Some(bytes.clone());
    }
    match ty.tag() {
        tag::FLOAT => {
            let v = f32::from_le_bytes(bytes[..].try_into().unwrap());
            let c = if v.is_nan() {
                f32::NAN
            } else if v == 0.0 {
                0.0f32
            } else {
                v
            };
            Some(c.to_le_bytes().to_vec())
        }
        tag::DOUBLE => {
            let v = f64::from_le_bytes(bytes[..].try_into().unwrap());
            let c = if v.is_nan() {
                f64::NAN
            } else if v == 0.0 {
                0.0f64
            } else {
                v
            };
            Some(c.to_le_bytes().to_vec())
        }
        _ => Some(bytes.clone()),
    }
}

impl Case {
    /// `density`: how many of 100 buckets of a key have a row of data.
    fn new(
        types: &[(SqlType, Fill)],
        keys: usize,
        groups: u64,
        lines: usize,
        density: u32,
        rng: &mut StdRng,
    ) -> Self {
        let bucket_type = SqlType::TIMESTAMP_MICRO;
        let mut all = vec![(bucket_type, Fill::Bucket)];
        all.extend_from_slice(types);
        let mut rows = vec![];
        // the first line and the last one may have no row
        for line in 0..lines {
            for group in 0..groups {
                if rng.random_range(0..100) >= density {
                    continue;
                }
                let mut row = vec![long(bucket(line))];
                for (at, &(ty, _)) in types.iter().enumerate() {
                    row.push(match at {
                        _ if at < keys => value(ty, group >> (at * 2), false),
                        _ if rng.random_range(0..200) == 0 => failed(rng.random_range(1..100)),
                        _ => value(ty, rng.random_range(0..40), rng.random()),
                    });
                }
                rows.push(row);
            }
        }
        let mut seen = HashSet::new();
        rows.retain(|row| {
            let canonical: Row = all[..=keys]
                .iter()
                .zip(&row[..=keys])
                .map(|(&(ty, _), cell)| canonical_key_cell(ty, cell))
                .collect();
            seen.insert(canonical)
        });
        for at in (1..rows.len()).rev() {
            rows.swap(at, rng.random_range(0..=at));
        }
        let constants: Row = all
            .iter()
            .map(|&(ty, fill)| match fill {
                Fill::Constant => value(ty, rng.random_range(0..40), false),
                _ => null_of(ty),
            })
            .collect();
        let own: Vec<SqlType> = all.iter().map(|column| column.0).collect();
        // the dictionaries know the constants
        rows.push(constants.clone());
        let mut relation = Relation::new(own, rows, 1, rng);
        relation.rows.pop();
        Self {
            relation,
            step: Step::Hours,
            keys,
            fills: all.iter().map(|column| column.1).collect(),
            constants,
            is_data_first: rng.random(),
            lines: rng
                .random::<bool>()
                .then(|| rng.random_range(0..=lines + 5)),
            rides: vec![],
            squeeze: None,
        }
    }

    /// Moves the rows to the same lines of another grid.
    fn on(mut self, step: Step) -> Self {
        register();
        for row in &mut self.relation.rows {
            row[0] = long(step.bucket(self.step.line_of(row)));
        }
        if let Step::NanoHours = step {
            self.relation.types[0] = SqlType::TIMESTAMP_NANO;
        }
        self.step = step;
        self
    }

    fn types(&self) -> &[SqlType] {
        &self.relation.types
    }

    fn spec(&self, allocator: &QdbAllocator) -> KernelResult<Arc<FillSpec, QdbAllocator>> {
        let types = self.types().iter().copied();
        let columns: Vec<_> = types.zip(self.fills.iter().copied()).collect();
        let spec = FillSpec::new(&columns, self.is_data_first, allocator)?;
        Ok(Arc::try_new_in(spec, allocator.clone())?)
    }

    fn grid(&self) -> GridSpec<'static> {
        let first = self.step.bucket(0);
        let (unit, clock, origin) = match self.step {
            Step::Hours | Step::NanoHours => (b'h', Clock::Ahead(0), first),
            Step::Months => (b'M', Clock::Ahead(0), LONG_NULL),
            Step::Days => (b'd', Clock::Zone("test/zone"), LONG_NULL),
            Step::SamoaDays => (b'd', Clock::Zone("test/samoa"), LONG_NULL),
        };
        GridSpec {
            is_nano: matches!(self.step, Step::NanoHours),
            unit,
            stride: 1,
            clock,
            origin,
            first,
            end: self.lines.map_or(i64::MAX, |line| self.step.bucket(line)),
        }
    }

    /// The rows of each key by line, the keys in the order of their first rows, by bucket
    /// and then by place.
    fn series(&self) -> Vec<(Row, Vec<&Row>)> {
        let mut rows: Vec<&Row> = self.relation.rows.iter().collect();
        rows.sort_by_key(|row| as_long(&row[0]));
        let mut series: Vec<(Row, Vec<&Row>)> = vec![];
        let mut numbers = HashMap::new();
        if self.keys == 0 {
            // without a key there are buckets even without data
            series.push((vec![], vec![]));
            numbers.insert(vec![], 0);
        }
        for row in rows {
            let key: Row = self.types()[1..=self.keys]
                .iter()
                .zip(&row[1..=self.keys])
                .map(|(&ty, cell)| canonical_key_cell(ty, cell))
                .collect();
            let number = *numbers.entry(key.clone()).or_insert(series.len());
            if number == series.len() {
                series.push((key, vec![]));
            }
            series[number].1.push(row);
        }
        series
    }

    /// The output, line by line.
    fn expected(&self) -> Vec<Vec<Row>> {
        let rows = self.relation.rows.iter();
        let last = rows.map(|row| self.step.line_of(row)).max();
        let lines = self.lines.unwrap_or(last.map_or(0, |last| last + 1));
        let mut output = vec![vec![]; lines];
        for (key, series) in self.series() {
            for (line, output) in output.iter_mut().enumerate() {
                output.push(self.row(&key, &series, line));
            }
        }
        if self.is_data_first && self.keys > 0 {
            for rows in output.iter_mut() {
                rows.sort_by_key(|&(_, place)| place);
            }
        }
        let rows = |rows: Vec<(Row, usize)>| rows.into_iter().map(|row| row.0).collect();
        output.into_iter().map(rows).collect()
    }

    /// The row of a key at a line, and its place among those of data, which is the last one
    /// for a row that is added.
    fn row(&self, key: &Row, series: &[&Row], line: usize) -> (Row, usize) {
        let own = self.step.bucket(line);
        let next = series.partition_point(|row| as_long(&row[0]) <= own);
        let previous = next.checked_sub(1).map(|at| series[at]);
        if let Some(row) = previous.filter(|row| as_long(&row[0]) == own) {
            let mut out = row.clone();
            out[1..=self.keys].clone_from_slice(key);
            return (out, std::ptr::from_ref(row).addr());
        }
        let mut row = vec![];
        for (at, (&ty, &fill)) in self.types().iter().zip(&self.fills).enumerate() {
            row.push(match fill {
                Fill::Bucket => long(own),
                Fill::Key => key[at - 1].clone(),
                Fill::Constant | Fill::Null => self.constants[at].clone(),
                Fill::Previous(of) => previous.map_or(null_of(ty), |row| row[of as usize].clone()),
                Fill::Linear => self.linear(series, next, line, at),
                Fill::Way => unreachable!(),
            });
        }
        (row, usize::MAX)
    }

    /// The value of the column `at` in a line behind the first `next` rows and in none.
    fn linear(&self, series: &[&Row], next: usize, line: usize, at: usize) -> Cell {
        let ty = self.types()[at];
        let point = |row: &Row| (as_long(&row[0]), row[at].clone());
        let through = |x: i64, from: &(i64, Cell), to: &(i64, Cell)| {
            on_line(ty, x, (from.0, &from.1), (to.0, &to.1))
        };
        let x = self.step.bucket(line);
        let has_key = self.keys > 0;
        if (1..series.len()).contains(&next) {
            return through(x, &point(series[next - 1]), &point(series[next]));
        }
        if !has_key {
            return next
                .checked_sub(1)
                .map_or(null_of(ty), |last| series[last][at].clone());
        }
        if series.len() < 2 {
            return null_of(ty);
        }
        if next == 0 {
            return through(x, &point(series[0]), &point(series[1]));
        }
        let (from, to) = (point(series[next - 2]), point(series[next - 1]));
        let near = self.step.bucket(self.step.line_of(series[next - 1]) - 1);
        if near == from.0 {
            return through(x, &from, &to);
        }
        // the line starts from the rounded value in the bucket before the last row
        let start = (near, through(near, &from, &to));
        through(x, &start, &to)
    }

    fn plain(&self, rows: Vec<Row>) -> Vec<Row> {
        let plain = |row: Row| -> Row {
            let cells = row.into_iter().zip(self.types());
            cells.map(|(cell, &ty)| plain(ty, cell)).collect()
        };
        rows.into_iter().map(plain).collect()
    }
}

/// Columns of some types, one for each fill that the type has. The first is the column
/// `first` of the output.
fn random_columns(first: usize, rng: &mut StdRng) -> Vec<(SqlType, Fill)> {
    let mut columns = vec![];
    for ty in types() {
        if rng.random_range(0..3) > 0 {
            continue;
        }
        let is_null = rng.random_range(0..3) == 0;
        columns.push((ty, if is_null { Fill::Null } else { Fill::Constant }));
        let own = (first + columns.len()) as u32;
        columns.push((ty, Fill::Previous(own)));
        if ty != SqlType::SYMBOL {
            // two adjacent columns referencing the same prior column exercise Source::PreviousOf coalescing
            columns.push((ty, Fill::Previous(own)));
            columns.push((ty, Fill::Previous(own)));
        }
        if is_linear(ty) {
            columns.push((ty, Fill::Linear));
        }
    }
    columns
}
