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

//! GROUP BY against groups in a `HashMap`.

mod arg_row;
#[cfg(feature = "jni-exports")]
mod bucket;
mod calls;
mod capped;
mod clusters;
mod distinct;
mod hash;
mod high_card;
mod memory;
mod stream;

use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::agg::create::Function;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::state::State;
use crate::kernel::expr::tests::{state, Writer};
use crate::kernel::expr::types::SqlType;
use crate::kernel::fixtures::*;
use crate::kernel::group::spec::AggregateCall;
use rand::rngs::StdRng;
use rand::RngExt;
use std::collections::{HashMap, HashSet};
use std::ops::Range;

/// What a test computes of the rows of a group: of their LONG and their text, which are the
/// columns behind those of the key. A BOOLEAN follows, the condition of a FILTER.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Aggregated {
    /// The number of rows.
    Rows,
    /// The sum of the LONGs.
    Sum,
    /// The number of LONGs.
    Values,
    /// Their mean, a DOUBLE.
    Mean,
    /// The LONG that half of them reach, and the one that nine of ten do. A growing state has both.
    Median,
    NinthTenth,
    /// The number of different LONGs, whose state grows.
    Distinct,
    /// The number of texts.
    Texts,
    /// The text of the first row.
    First,
    /// The LONG of the last row.
    Last,
    /// The first LONG that is not NULL.
    FirstValue,
    /// The last text that is not NULL.
    LastText,
    /// The text of the first row with the largest LONG.
    TextOfLargest,
    /// The texts in the order of the rows, whose state grows.
    Joined,
    /// Whether the LONGs never decrease. Its states merge in the order of the rows alone.
    Ordered,
}

/// An aggregate, and whether it takes only the rows whose condition is true.
type Call = (Aggregated, bool);

const ALL_CALLS: [Call; 19] = [
    (Aggregated::Rows, false),
    (Aggregated::Sum, false),
    (Aggregated::Sum, true),
    (Aggregated::Values, false),
    (Aggregated::Values, true),
    (Aggregated::Mean, true),
    (Aggregated::Median, false),
    (Aggregated::NinthTenth, false),
    (Aggregated::NinthTenth, true),
    (Aggregated::Distinct, false),
    (Aggregated::First, false),
    (Aggregated::First, true),
    (Aggregated::Joined, false),
    (Aggregated::Texts, false),
    (Aggregated::Last, false),
    (Aggregated::FirstValue, false),
    (Aggregated::LastText, false),
    (Aggregated::LastText, true),
    (Aggregated::TextOfLargest, false),
];

/// A call for drivers that keep the order of the rows.
const ORDERED: Call = (Aggregated::Ordered, false);

const COMMA: [i64; 2] = [b',' as i64, i64::MAX];
/// The place in the query, that it is one percentile, and which.
const MEDIAN: [i64; 3] = [0, 0, 0.5f64.to_bits() as i64];
const NINTH_TENTH: [i64; 3] = [0, 0, 0.9f64.to_bits() as i64];

fn long_of(cell: &Cell) -> Option<i64> {
    let bytes = cell.as_ref().unwrap();
    Some(i64::from_le_bytes(bytes[..].try_into().unwrap())).filter(|&value| value != i64::MIN)
}

/// NULL is the one NaN.
fn double(value: f64) -> Cell {
    let value = if value.is_nan() { f64::NAN } else { value };
    Some(value.to_le_bytes().to_vec())
}

/// The smallest of `values` that at least `part` of `whole` parts of them do not exceed.
fn reached(mut values: Vec<i64>, part: usize, whole: usize) -> Cell {
    values.sort_unstable();
    let count = (values.len() * part).div_ceil(whole);
    long(count.checked_sub(1).map_or(i64::MIN, |last| values[last]))
}

impl Aggregated {
    /// The result for the rows of a group.
    fn of(self, rows: &[&Row]) -> Cell {
        let Some(first) = rows.first() else {
            return match self {
                Aggregated::Rows
                | Aggregated::Values
                | Aggregated::Distinct
                | Aggregated::Texts => long(0),
                Aggregated::Sum
                | Aggregated::Median
                | Aggregated::NinthTenth
                | Aggregated::Last
                | Aggregated::FirstValue => long(i64::MIN),
                Aggregated::Mean => double(f64::NAN),
                Aggregated::First
                | Aggregated::Joined
                | Aggregated::LastText
                | Aggregated::TextOfLargest => None,
                Aggregated::Ordered => condition(true),
            };
        };
        let (value, text) = (first.len() - 3, first.len() - 2);
        let mut values = rows.iter().filter_map(|row| long_of(&row[value]));
        let mut texts = rows.iter().filter_map(|row| row[text].clone());
        match self {
            Aggregated::Rows => long(rows.len() as i64),
            Aggregated::Sum => long(values.reduce(|a, b| a + b).unwrap_or(i64::MIN)),
            Aggregated::Values => long(values.count() as i64),
            Aggregated::Mean => {
                let values: Vec<i64> = values.collect();
                double(values.iter().sum::<i64>() as f64 / values.len() as f64)
            }
            Aggregated::Median => reached(values.collect(), 1, 2),
            Aggregated::NinthTenth => reached(values.collect(), 9, 10),
            Aggregated::Distinct => long(values.collect::<HashSet<_>>().len() as i64),
            Aggregated::Texts => long(texts.count() as i64),
            Aggregated::First => first[text].clone(),
            Aggregated::Last => rows[rows.len() - 1][value].clone(),
            Aggregated::FirstValue => long(values.next().unwrap_or(i64::MIN)),
            Aggregated::LastText => texts.next_back(),
            Aggregated::TextOfLargest => {
                let largest = values.max()?;
                let mut rows = rows.iter();
                rows.find(|row| long_of(&row[value]) == Some(largest))?[text].clone()
            }
            Aggregated::Joined => {
                let texts: Vec<_> = texts.collect();
                (!texts.is_empty()).then(|| texts.join(&b','))
            }
            Aggregated::Ordered => {
                let values = rows.iter().map(|row| long_of(&row[value]));
                condition(values.is_sorted())
            }
        }
    }
}

/// A GROUP BY and its input.
struct Case {
    /// The columns of the key, the first ones.
    keys: usize,
    calls: Vec<Call>,
    relation: Relation,
    /// Whether the rows arrive in the reverse of their order.
    is_backward: bool,
    /// Whether the drivers of a stream compute the ordered key, a LONG or an INT, themselves.
    is_computed: bool,
}

impl Case {
    /// Rows with `keys`, and random values behind them, or LONGs that rarely decrease.
    fn new(types: &[SqlType], keys: Vec<Row>, calls: &[Call], rng: &mut StdRng) -> Self {
        let mut rows = keys;
        let is_ascending = rng.random();
        for (at, row) in rows.iter_mut().enumerate() {
            let value = if is_ascending && rng.random_range(0..200) > 0 {
                at as i64
            } else {
                rng.random_range(-20..20)
            };
            row.push(long(if value == 0 { i64::MIN } else { value }));
            row.push(value_of_text(rng.random_range(0..12)));
            row.push(condition(rng.random_range(0..4) > 0));
        }
        let mut columns = types.to_vec();
        columns.extend([SqlType::LONG, SqlType::VARCHAR, SqlType::BOOLEAN]);
        Self {
            keys: types.len(),
            calls: calls.to_vec(),
            relation: Relation::new(columns, rows, 1, rng),
            is_backward: false,
            is_computed: false,
        }
    }

    /// The types of the columns `range` of the key.
    fn key_columns(&self, range: Range<usize>) -> Vec<(u32, SqlType)> {
        range
            .map(|at| (at as u32, self.relation.types[at]))
            .collect()
    }

    /// Runs `body` with the calls as a kernel takes them.
    fn with_calls<T>(&self, body: impl FnOnce(&[AggregateCall]) -> T) -> T {
        let value = [(self.keys as u32, SqlType::LONG)];
        let text = [(self.keys as u32 + 1, SqlType::VARCHAR)];
        let text_and_value = [text[0], value[0]];
        let calls = self.calls.iter().map(|&(aggregated, is_filtered)| {
            let (function, args, result) = match aggregated {
                Aggregated::Rows => (Function::CountStar, &[][..], SqlType::LONG),
                Aggregated::Sum => (Function::Sum, &value[..], SqlType::LONG),
                Aggregated::Values => (Function::Count, &value[..], SqlType::LONG),
                Aggregated::Mean => (Function::Avg, &value[..], SqlType::DOUBLE),
                Aggregated::Median | Aggregated::NinthTenth => {
                    (Function::PercentileDisc, &value[..], SqlType::LONG)
                }
                Aggregated::Distinct => (Function::CountDistinct, &value[..], SqlType::LONG),
                Aggregated::Texts => (Function::Count, &text[..], SqlType::LONG),
                Aggregated::First => (Function::First, &text[..], SqlType::VARCHAR),
                Aggregated::Last => (Function::Last, &value[..], SqlType::LONG),
                Aggregated::FirstValue => (Function::FirstNotNull, &value[..], SqlType::LONG),
                Aggregated::LastText => (Function::LastNotNull, &text[..], SqlType::VARCHAR),
                Aggregated::TextOfLargest => {
                    (Function::ArgMax, &text_and_value[..], SqlType::VARCHAR)
                }
                Aggregated::Joined => (Function::StringAgg, &text[..], SqlType::VARCHAR),
                Aggregated::Ordered => (Function::IsOrdered, &value[..], SqlType::BOOLEAN),
            };
            AggregateCall {
                function,
                args,
                result,
                params: match aggregated {
                    Aggregated::Joined => &COMMA,
                    Aggregated::Median => &MEDIAN,
                    Aggregated::NinthTenth => &NINTH_TENTH,
                    _ => &[],
                },
                condition: is_filtered.then_some(self.keys as u32 + 2),
                position: 0,
            }
        });
        body(&calls.collect::<Vec<_>>())
    }

    /// The dictionaries of the columns of the result.
    fn symbols(&self) -> Vec<u64> {
        let mut symbols = self.relation.symbols();
        symbols.truncate(self.keys);
        symbols.resize(self.keys + self.calls.len(), 0);
        symbols
    }

    /// The groups in the order of their first rows. An input that is read backward has the reverse
    /// of the output that it has forward.
    fn expected(&self) -> Vec<Row> {
        let canonical_key = |row: &Row| -> Vec<Cell> {
            self.relation.types[..self.keys]
                .iter()
                .zip(&row[..self.keys])
                .map(|(&ty, cell)| canonical_float_cell(ty, cell))
                .collect()
        };
        let mut groups: Vec<(Vec<Cell>, Vec<&Row>)> = vec![];
        let mut numbers: HashMap<Vec<Cell>, usize> = HashMap::new();
        if self.keys == 0 {
            groups.push((vec![], vec![]));
            numbers.insert(vec![], 0);
        }
        let mut table: Vec<&Row> = self.relation.rows.iter().collect();
        if self.is_backward {
            table.reverse();
        }
        for row in table {
            let key = canonical_key(row);
            let number = *numbers.entry(key.clone()).or_insert(groups.len());
            if number == groups.len() {
                groups.push((key, vec![]));
            }
            groups[number].1.push(row);
        }
        let mut result = vec![];
        for (key, rows) in groups {
            let mut row = key;
            let filtered: Vec<&Row> = rows.iter().copied().filter(|row| is_kept(row)).collect();
            row.extend(self.calls.iter().map(|&(aggregated, is_filtered)| {
                aggregated.of(if is_filtered { &filtered } else { &rows })
            }));
            result.push(row);
        }
        if self.is_backward {
            result.reverse();
        }
        result
    }
}

fn canonical_float_cell(ty: SqlType, cell: &Cell) -> Cell {
    let Some(bytes) = cell else {
        return None;
    };
    match ty.tag() {
        crate::kernel::expr::types::tag::FLOAT => {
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
        crate::kernel::expr::types::tag::DOUBLE => {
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

/// An open state of the expression `column 0 + 0`, whose value is that of the column, a LONG or
/// an INT.
fn same_key(ty: SqlType, tas: &TestAllocatorState) -> State {
    let mut writer = Writer::default();
    let column = writer.column(0, ty);
    let is_long = ty == SqlType::LONG;
    let zero = writer.constant(ty, &0i64.to_le_bytes()[..if is_long { 8 } else { 4 }]);
    let sum = writer.call(
        if is_long { "ADD_LONG" } else { "ADD_INT" },
        ty,
        &[column, zero],
    );
    writer.root(sum);
    let mut state = state(&writer, tas);
    state.open().unwrap();
    state
}

fn condition(is_true: bool) -> Cell {
    Some(vec![is_true as u8])
}

fn is_kept(row: &Row) -> bool {
    row.last() == Some(&condition(true))
}

/// A text without a comma, or NULL for 0.
fn value_of_text(n: u64) -> Cell {
    value(SqlType::VARCHAR, n, false)
}

/// `count` keys of `types`, out of about `distinct` values of each column.
fn random_keys(
    types: &[SqlType],
    count: usize,
    distinct: u64,
    is_sparse: bool,
    rng: &mut StdRng,
) -> Vec<Row> {
    (0..count)
        .map(|_| {
            let cell = |&ty| value(ty, rng.random_range(0..distinct), is_sparse);
            types.iter().map(cell).collect()
        })
        .collect()
}

fn shared<T>(value: T, allocator: &QdbAllocator) -> KernelResult<std::sync::Arc<T, QdbAllocator>> {
    Ok(std::sync::Arc::try_new_in(value, allocator.clone())?)
}
