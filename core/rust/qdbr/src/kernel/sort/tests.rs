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

//! Sorts of columns of every type against a comparison of their values, which
//! knows nothing of keys, words or ranges.

use crate::allocator::{AcVec, QdbAllocator, TestAllocatorState};
use crate::kernel::boundary::slice_at;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, ErrorKind};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::symbols::{Symbols, SymbolsDesc};
use crate::kernel::expr::tests::layouts::{utf16, Bytes, Column};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::OwnedVector;
use crate::kernel::simd::{Isa, Tier};
use crate::kernel::sort::driver::{Limit, Pushed, Refs, CHUNK_ENTRIES};
use crate::kernel::sort::encode::{Encoder, Input};
use crate::kernel::sort::keys::{flags, KeyDesc, RankNeed, SortKeys};
use crate::kernel::sort::streams::{Streams, Stretch};
use crate::kernel::sort::{take_most, Output, Sort};
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};
use std::cmp::Ordering;
use std::ops::Range;

mod kernels;
mod ranges;
mod rounds;

/// A value, in the terms its type compares in.
#[derive(Clone, Debug)]
pub(crate) enum Value {
    Null,
    Int(i128),
    /// The words of an unsigned or signed number, the highest first.
    Wide([u64; 4]),
    Float(f64),
    /// UTF-8 bytes or UTF-16 units.
    Text(Vec<u16>),
}

impl Value {
    fn compare(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Null, _) => Ordering::Less,
            (_, Value::Null) => Ordering::Greater,
            (Value::Int(a), Value::Int(b)) => a.cmp(b),
            (Value::Wide(a), Value::Wide(b)) => {
                (a[0] as i64, a[1..].to_vec()).cmp(&(b[0] as i64, b[1..].to_vec()))
            }
            (Value::Float(a), Value::Float(b)) => {
                let canonical = |v: f64| if v == 0.0 { 0.0 } else { v };
                canonical(*a).total_cmp(&canonical(*b))
            }
            (Value::Text(a), Value::Text(b)) => a.cmp(b),
            _ => panic!("values of two types"),
        }
    }
}

/// How a query orders by a column.
#[derive(Copy, Clone, Debug, Default)]
pub(crate) struct Order {
    pub is_desc: bool,
    pub nulls_first: Option<bool>,
}

impl Order {
    pub const ALL: [Self; 6] = {
        const fn order(is_desc: bool, nulls_first: Option<bool>) -> Order {
            Order { is_desc, nulls_first }
        }
        [
            order(false, None),
            order(true, None),
            order(false, Some(false)),
            order(false, Some(true)),
            order(true, Some(false)),
            order(true, Some(true)),
        ]
    };

    pub fn compare(&self, ty: SqlType, a: &Value, b: &Value) -> Ordering {
        if let Some(nulls_first) = self.nulls_first {
            match (a, b) {
                (Value::Null, Value::Null) => return Ordering::Equal,
                (Value::Null, _) if nulls_first => return Ordering::Less,
                (Value::Null, _) => return Ordering::Greater,
                (_, Value::Null) if nulls_first => return Ordering::Greater,
                (_, Value::Null) => return Ordering::Less,
                _ => {}
            }
        }
        // without a placement the NULL of a LONG128 is a value like others
        let natural = |value: &Value| match value {
            Value::Null if ty == SqlType::LONG128 => Value::Wide([MIN, MIN, 0, 0]),
            value => value.clone(),
        };
        let order = natural(a).compare(&natural(b));
        if self.is_desc {
            order.reverse()
        } else {
            order
        }
    }
}

const MIN: u64 = 1 << 63;

/// The types with one array of values, and the size of a value.
const FIXED: [(SqlType, usize); 23] = [
    (SqlType::BOOLEAN, 1),
    (SqlType::BYTE, 1),
    (SqlType::SHORT, 2),
    (SqlType::CHAR, 2),
    (SqlType::INT, 4),
    (SqlType::LONG, 8),
    (SqlType::DATE, 8),
    (SqlType::TIMESTAMP_MICRO, 8),
    (SqlType::TIMESTAMP_NANO, 8),
    (SqlType::FLOAT, 4),
    (SqlType::DOUBLE, 8),
    (SqlType::IPV4, 4),
    (SqlType::UUID, 16),
    (SqlType::LONG128, 16),
    (SqlType::LONG256, 32),
    (SqlType::geohash(5), 1),
    (SqlType::geohash(15), 2),
    (SqlType::geohash(20), 4),
    (SqlType::geohash(60), 8),
    (SqlType::decimal(2, 1), 1),
    (SqlType::decimal(9, 2), 4),
    (SqlType::decimal(38, 5), 16),
    (SqlType::decimal(76, 9), 32),
];

/// The value that the bytes of a column of type `ty` stand for.
pub(crate) fn value_of(ty: SqlType, bytes: &[u8]) -> Value {
    let word = |at: usize| u64::from_le_bytes(bytes[at * 8..at * 8 + 8].try_into().unwrap());
    let mut padded = [0; 8];
    padded[..bytes.len().min(8)].copy_from_slice(&bytes[..bytes.len().min(8)]);
    let raw = u64::from_le_bytes(padded);
    let bits = bytes.len().min(8) * 8;
    let signed = (raw << (64 - bits)) as i64 >> (64 - bits);
    let null_if = |is_null: bool, value: Value| if is_null { Value::Null } else { value };
    match ty.tag() {
        tag::BOOLEAN => Value::Int((raw == 1) as i128),
        tag::BYTE | tag::SHORT => Value::Int(signed as i128),
        tag::CHAR | tag::IPV4 => null_if(raw == 0, Value::Int(raw as i128)),
        tag::GEOBYTE | tag::GEOSHORT | tag::GEOINT | tag::GEOLONG => {
            null_if(signed == -1, Value::Int(signed as i128))
        }
        tag::FLOAT => {
            let value = f32::from_bits(raw as u32);
            null_if(!value.is_finite(), Value::Float(value as f64))
        }
        tag::DOUBLE => {
            let value = f64::from_bits(raw);
            null_if(!value.is_finite(), Value::Float(value))
        }
        tag::UUID => {
            let (low, high) = (word(0), word(1));
            let value = Value::Wide([0, high, low, 0]);
            null_if((low, high) == (MIN, MIN), value)
        }
        tag::LONG128 => {
            let (low, high) = (word(0), word(1));
            null_if((low, high) == (MIN, MIN), Value::Wide([high, low, 0, 0]))
        }
        tag::LONG256 => {
            let words = [word(3), word(2), word(1), word(0)];
            // an unsigned number: the sign bit moves out of the highest word
            let value = Value::Text(
                words
                    .iter()
                    .flat_map(|word| [48, 32, 16, 0].map(|shift| (word >> shift) as u16))
                    .collect(),
            );
            null_if(words == [MIN; 4], value)
        }
        tag::DECIMAL128 => {
            let words = [word(0), word(1)];
            null_if(words == [MIN, 0], Value::Wide([words[0], words[1], 0, 0]))
        }
        tag::DECIMAL256 => {
            let words = [word(0), word(1), word(2), word(3)];
            null_if(words == [MIN, 0, 0, 0], Value::Wide(words))
        }
        _ => null_if(
            signed == i64::MIN >> (64 - bits),
            Value::Int(signed as i128),
        ),
    }
}

/// Random bytes of a value of type `ty`, from few distinct ones or many, and often
/// at the limits of the type.
fn random_bytes(rng: &mut StdRng, ty: SqlType, width: usize) -> Vec<u8> {
    let edges: [u64; 10] = [
        0,
        1,
        2,
        u64::MAX,
        u64::MAX - 1,
        MIN,
        MIN + 1,
        MIN - 1,
        MIN - 2,
        7,
    ];
    let mut bytes = Vec::new();
    let kind = rng.random_range(0..4);
    for word in 0..width.div_ceil(8) {
        let size = (width - word * 8).min(8);
        let mut value = match kind {
            // the edges of the width: the high bits decide the sign
            0 | 1 => {
                let edge = edges[rng.random_range(0..edges.len())];
                if size == 8 || edge & MIN == 0 && edge < 256 {
                    edge
                } else {
                    edge >> (64 - size * 8)
                }
            }
            2 => rng.random_range(0..20),
            _ => rng.random(),
        };
        if let Some(bits) = ty.geohash_bits() {
            value &= u64::MAX >> (64 - bits);
        }
        if ty == SqlType::DOUBLE && kind == 1 {
            value = [
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY,
                -0.0,
                0.0,
                f64::MIN_POSITIVE,
                f64::MAX,
                f64::MIN,
            ][rng.random_range(0..8)]
            .to_bits();
        }
        if ty == SqlType::FLOAT && kind == 1 {
            value = [
                f32::NAN,
                f32::INFINITY,
                f32::NEG_INFINITY,
                -0.0,
                0.0,
                f32::MIN_POSITIVE,
                f32::MAX,
                f32::MIN,
            ][rng.random_range(0..8)]
            .to_bits() as u64;
        }
        bytes.extend_from_slice(&value.to_le_bytes()[..size]);
    }
    if rng.random_bool(0.1) {
        bytes = null_of(ty, width);
    }
    bytes
}

fn null_of(ty: SqlType, width: usize) -> Vec<u8> {
    let mut null = crate::kernel::expr::types::null_bytes(ty).unwrap().to_vec();
    null.truncate(width);
    null
}

/// Random texts that share beginnings, of every length and of every kind of
/// character.
fn random_text(rng: &mut StdRng) -> Option<String> {
    if rng.random_bool(0.08) {
        return None;
    }
    let prefixes = [
        "",
        "a",
        "key-",
        "a prefix that is longer than sixteen bytes/",
        "\u{e9}t\u{e9} ",
    ];
    let mut text = prefixes[rng.random_range(0..prefixes.len())].to_string();
    let alphabet = [
        'a',
        'b',
        '\0',
        '\u{1}',
        '\u{7e}',
        '\u{7f}',
        '\u{80}',
        '\u{7ff}',
        '\u{800}',
        '\u{ffff}',
        '\u{10000}',
        '\u{10ffff}',
    ];
    let known = if rng.random_bool(0.6) {
        2
    } else {
        alphabet.len()
    };
    let len = if rng.random_bool(0.05) {
        rng.random_range(0..300)
    } else {
        rng.random_range(0..6)
    };
    text.extend((0..len).map(|_| alphabet[rng.random_range(0..known)]));
    Some(text)
}

/// A key column: its memory, its values, and how the sort reads it.
struct Key {
    ty: SqlType,
    order: Order,
    values: Vec<Value>,
    column: Column,
    /// The texts of a SYMBOL key, as a STRING column has them.
    symbols: Option<(Column, Box<SymbolsDesc>, Vec<i32>)>,
    is_ranked: bool,
}

impl Key {
    fn fixed(rng: &mut StdRng, ty: SqlType, width: usize, order: Order, rows: usize) -> Self {
        let bytes: Vec<Bytes> = (0..rows)
            .map(|_| Some(random_bytes(rng, ty, width)))
            .collect();
        let values = bytes
            .iter()
            .flatten()
            .map(|bytes| value_of(ty, bytes))
            .collect();
        Self {
            ty,
            order,
            values,
            column: Column::fixed(ty, &bytes),
            symbols: None,
            is_ranked: false,
        }
    }

    fn longs(values: &[i64], order: Order) -> Self {
        let bytes: Vec<Bytes> = values
            .iter()
            .map(|value| Some(value.to_le_bytes().to_vec()))
            .collect();
        let ty = SqlType::LONG;
        let values = bytes
            .iter()
            .flatten()
            .map(|bytes| value_of(ty, bytes))
            .collect();
        Self {
            ty,
            order,
            values,
            column: Column::fixed(ty, &bytes),
            symbols: None,
            is_ranked: false,
        }
    }

    fn text(texts: &[Option<String>], ty: SqlType, is_slice: bool, order: Order) -> Self {
        if ty == SqlType::VARCHAR {
            let bytes = texts
                .iter()
                .map(|text| text.clone().map(String::into_bytes));
            return Self::varchar(&bytes.collect::<Vec<_>>(), is_slice, order);
        }
        let values = texts.iter().map(|text| match text {
            None => Value::Null,
            Some(text) => Value::Text(text.encode_utf16().collect()),
        });
        let bytes = texts.iter().map(|text| text.as_deref().map(utf16));
        Self {
            ty,
            order,
            values: values.collect(),
            column: Column::strings(&bytes.collect::<Vec<Bytes>>()),
            symbols: None,
            is_ranked: false,
        }
    }

    fn varchar(texts: &[Bytes], is_slice: bool, order: Order) -> Self {
        let values = texts.iter().map(|text| match text {
            None => Value::Null,
            Some(text) => Value::Text(text.iter().map(|&byte| byte.into()).collect()),
        });
        Self {
            ty: SqlType::VARCHAR,
            order,
            values: values.collect(),
            column: if is_slice {
                Column::slices(texts)
            } else {
                Column::varchar(texts)
            },
            symbols: None,
            is_ranked: false,
        }
    }

    /// A SYMBOL key over a dictionary of `count` symbols, whose texts may repeat.
    fn symbols(rng: &mut StdRng, count: usize, is_ranked: bool, order: Order, rows: usize) -> Self {
        let texts: Vec<String> = (0..count)
            .map(|symbol| match symbol % 7 {
                0 if count % 2 == 1 => random_text(rng).unwrap_or_default(),
                // some dictionaries have no text twice
                _ if count.is_multiple_of(2) => format!("s{}", (symbol * 7919) % count),
                _ => format!("s{}", rng.random_range(0..count * 4)),
            })
            .collect();
        let keys: Vec<i32> = (0..rows)
            .map(|_| match rng.random_range(0..12) {
                0 => i32::MIN,
                _ if count == 0 => i32::MIN,
                1 => rng.random_range(0..count.min(4)) as i32,
                _ => rng.random_range(0..count) as i32,
            })
            .collect();
        let units: Vec<Vec<u16>> = texts
            .iter()
            .map(|text| text.encode_utf16().collect())
            .collect();
        let values = keys.iter().map(|&key| match units.get(key as usize) {
            Some(units) => Value::Text(units.clone()),
            None => Value::Null,
        });
        let bytes: Vec<Bytes> = keys
            .iter()
            .map(|key| Some(key.to_le_bytes().to_vec()))
            .collect();
        let dictionary: Vec<Bytes> = texts.iter().map(|text| Some(utf16(text))).collect();
        let dictionary = Column::strings(&dictionary);
        let desc = Box::new(SymbolsDesc {
            offsets: dictionary.aux.as_ptr() as u64,
            values: dictionary.data.as_ptr() as u64,
            values_size: dictionary.data.len() as u64,
            count: count as i32,
            ..SymbolsDesc::default()
        });
        let ty = SqlType::SYMBOL;
        Self {
            ty,
            order,
            values: values.collect(),
            column: Column::fixed(ty, &bytes),
            symbols: Some((dictionary, desc, keys)),
            is_ranked,
        }
    }

    /// A key of any type.
    fn random(rng: &mut StdRng, rows: usize) -> Self {
        let order = Order::ALL[rng.random_range(0..Order::ALL.len())];
        match rng.random_range(0..32) {
            at if at < FIXED.len() => Self::fixed(rng, FIXED[at].0, FIXED[at].1, order, rows),
            at @ 23..=25 => {
                let texts: Vec<_> = (0..rows).map(|_| random_text(rng)).collect();
                let ty = if at == 25 {
                    SqlType::STRING
                } else {
                    SqlType::VARCHAR
                };
                Self::text(&texts, ty, at == 24, order)
            }
            26 => Self::symbols(rng, 300, false, order, rows),
            _ => {
                let count = [0, 1, 255, 256, 1000, 65_535, 65_536][rng.random_range(0..7)];
                Self::symbols(rng, count, true, order, rows)
            }
        }
    }

    fn desc(&self) -> ColumnDesc {
        let symbols = self.symbols.as_ref();
        ColumnDesc {
            symbols: symbols.map_or(0, |(_, desc, _)| &raw const **desc as u64),
            ..self.column.desc()
        }
    }

    fn key_desc(&self, column: usize) -> KeyDesc {
        let mut flags = if self.order.is_desc { flags::DESC } else { 0 };
        if let Some(nulls_first) = self.order.nulls_first {
            flags |= flags::HAS_NULL_ORDER;
            flags |= if nulls_first { flags::NULLS_FIRST } else { 0 };
        }
        if self.is_ranked {
            flags |= flags::IS_RANKED;
        }
        let symbols = self.symbols.as_ref();
        KeyDesc {
            column: column as i32,
            ty: self.ty.code(),
            flags,
            symbol_count: symbols.map_or(0, |(_, desc, _)| desc.count),
        }
    }
}

/// An ORDER BY of `rows` rows.
struct Query {
    keys: Vec<Key>,
    rows: usize,
    /// The ids of the rows, a last key with `has_row_key`.
    ids: Vec<i64>,
    has_row_key: bool,
}

impl Query {
    fn new(keys: Vec<Key>, rows: usize) -> Self {
        Self {
            keys,
            rows,
            ids: (0..rows as i64).collect(),
            has_row_key: false,
        }
    }

    fn random(rng: &mut StdRng, rows: usize) -> Self {
        let count = [1, 1, 2, 3, 5][rng.random_range(0..5)];
        let mut query = Self::new((0..count).map(|_| Key::random(rng, rows)).collect(), rows);
        if rng.random_bool(0.3) {
            query.ids.shuffle(rng);
            query.has_row_key = rng.random_bool(0.5);
        }
        query
    }

    fn describe(&self) -> String {
        let keys = self.keys.iter().map(|key| {
            let symbols = key.symbols.as_ref().map(|(_, desc, _)| desc.count);
            format!(
                "{} {:?} ranked={} symbols={symbols:?}",
                key.ty, key.order, key.is_ranked
            )
        });
        let keys: Vec<String> = keys.collect();
        format!(
            "{} rows by {keys:?}, row key: {}",
            self.rows, self.has_row_key
        )
    }

    fn compare(&self, a: usize, b: usize) -> Ordering {
        let mut order = Ordering::Equal;
        for key in &self.keys {
            order = order.then_with(|| key.order.compare(key.ty, &key.values[a], &key.values[b]));
        }
        if self.has_row_key {
            order = order.then(self.ids[a].cmp(&self.ids[b]));
        }
        order
    }

    /// The rows in their order, those of `rows` that are equal in theirs.
    fn sorted(&self, mut rows: Vec<usize>) -> Vec<usize> {
        rows.sort_by(|&a, &b| self.compare(a, b));
        rows
    }

    fn sort_keys(&self, allocator: &QdbAllocator) -> SortKeys {
        let descs = self.keys.iter().enumerate();
        let descs: Vec<KeyDesc> = descs.map(|(at, key)| key.key_desc(at)).collect();
        SortKeys::new(allocator.clone(), &descs, self.has_row_key).unwrap()
    }

    /// Sets the ranks of the keys that wait for them in a sort of `rows` rows.
    fn rank(&self, keys: &mut SortKeys, rows: u64) {
        for (at, key) in self.keys.iter().enumerate() {
            if keys.rank_need(at, rows) == RankNeed::All {
                let (_, desc, _) = key.symbols.as_ref().unwrap();
                // SAFETY: the dictionary is that of the key.
                unsafe { keys.rank(at, &Symbols::new(**desc).unwrap(), None) }.unwrap();
            }
        }
    }

    fn columns(&self) -> Vec<ColumnDesc> {
        self.keys.iter().map(Key::desc).collect()
    }

    /// Pushes the rows `lo..hi` as a batch of their own to driver `driver`.
    fn push(
        &self,
        sort: &Sort,
        keys: &SortKeys,
        driver: usize,
        lo: usize,
        hi: usize,
        refs: Refs,
    ) -> Pushed {
        let columns: Vec<ColumnDesc> = self.columns();
        let columns: Vec<ColumnDesc> = columns
            .into_iter()
            .map(|desc| ColumnDesc { identity_start: lo as i32, ..desc })
            .collect();
        let ids = self.id_column(lo);
        let input = Input {
            columns: &columns,
            batch_rows: hi - lo,
            from: 0,
            rows: hi - lo,
            ordinals: None,
            ids: Some(&ids),
            id_base: 0,
        };
        // SAFETY: the columns are those of the query, and one thread pushes.
        unsafe { *sort.push(keys, driver, &input, refs).unwrap() }
    }

    fn id_column(&self, lo: usize) -> ColumnDesc {
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: self.ids.as_ptr() as u64,
            data_size: self.ids.len() as u64 * 8,
            identity_start: lo as i32,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }
}

/// Runs the rounds of the sort as `workers` threads do, and returns the references of the
/// rows `rows` of the order, which it reads from `output`.
fn finish(
    sort: &mut Sort,
    keys: &SortKeys,
    rows: Range<usize>,
    workers: usize,
    output: Output,
) -> Vec<u64> {
    let count = rows.len();
    let mut calls = sort.begin(keys, rows, workers, output).unwrap();
    while calls > 0 {
        // SAFETY: each thread takes calls of its own.
        in_threads(workers, calls, |_, call| unsafe {
            shared(sort).run(keys, call).unwrap()
        });
        calls = sort.next_round().unwrap();
    }
    let order = sort.finish().unwrap();
    read(sort, order, count, output)
}

/// The references of the `count` rows that a finished sort left in `output`, `order` for an
/// array.
fn read(sort: &Sort, order: *const u8, count: usize, output: Output) -> Vec<u64> {
    // SAFETY: the array has an int, or a long, for each row.
    unsafe {
        match output {
            Output::Ints => {
                let order = slice_at(order.cast::<u32>(), count, "order").unwrap();
                order.iter().map(|&row| row as u64).collect()
            }
            Output::Longs => slice_at(order.cast(), count, "order").unwrap().to_vec(),
            Output::Anywhere | Output::WithKeys => {
                assert!(order.is_null());
                let mut rows = vec![0; count];
                // batches that begin and end anywhere
                for (at, rows) in rows.chunks_mut(777).enumerate() {
                    sort.read(at * 777, rows).unwrap();
                }
                rows
            }
        }
    }
}

/// A sort whose calls overlap as its phases allow.
fn shared(sort: &Sort) -> &Sort {
    sort
}

/// Calls `work` with each item, on `threads` threads.
fn in_threads(threads: usize, items: usize, work: impl Fn(usize, usize)) {
    struct Shared<F>(F);
    // SAFETY: the callers pass work whose calls may overlap.
    unsafe impl<F> Sync for Shared<F> {}
    let (work, next) = (Shared(work), std::sync::atomic::AtomicUsize::new(0));
    let (work, next) = (&work, &next);
    std::thread::scope(|scope| {
        for thread in 0..threads {
            scope.spawn(move || loop {
                let item = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if item >= items {
                    break;
                }
                let Shared(work) = work;
                work(thread, item);
            });
        }
    });
}

/// Sorts the query in batches of `batch` rows, which `drivers` drivers take in turns,
/// and compares the order with that of the values, and the peers for every number of keys
/// with the neighbours of equal values.
fn check(query: &Query, batch: usize, drivers: usize, lo: usize, hi: usize) {
    for (output, with_peers) in [
        (Output::Ints, false),
        (Output::Longs, true),
        (Output::Anywhere, false),
        (Output::Anywhere, true),
        (Output::WithKeys, false),
    ] {
        check_order(query, batch, drivers, lo..hi, output, with_peers);
    }
}

fn check_order(
    query: &Query,
    batch: usize,
    drivers: usize,
    rows: Range<usize>,
    output: Output,
    with_peers: bool,
) {
    let Range { start: lo, end: hi } = rows;
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    {
        let mut keys = query.sort_keys(&allocator);
        // some keys need their ranks before their first row
        query.rank(&mut keys, 0);
        let mut sort = Sort::new(allocator, &keys, drivers, Limit::NONE, 0).unwrap();
        for (at, lo) in (0..query.rows).step_by(batch).enumerate() {
            let hi = (lo + batch).min(query.rows);
            let refs = Refs::Rows(lo as u64);
            let pushed = query.push(&sort, &keys, at % drivers, lo, hi, refs);
            let count = (hi - lo) as u64;
            assert_eq!(
                (pushed.accepted, pushed.consumed, pushed.rows),
                (count, count, 0)
            );
        }
        assert_eq!(sort.row_count(), query.rows);
        rank_rest(query, &sort, &mut keys);
        let sorted = query.sorted((0..query.rows).collect());
        let expected: Vec<u64> = sorted[lo..hi].iter().map(|&row| row as u64).collect();
        let columns: Vec<usize> = (0..=query.keys.len()).collect();
        if with_peers {
            sort.mark_peers(&keys, &columns).unwrap();
        }
        let order = finish(&mut sort, &keys, lo..hi, drivers, output);
        // no list of the rows, which may be millions
        assert!(order == expected, "{}", query.describe());
        if output == Output::WithKeys {
            check_keys(query, &sort, &keys, &sorted[lo..hi]);
        }
        for (index, &columns) in columns.iter().enumerate().filter(|_| with_peers) {
            let peers = sort.peers(index);
            assert_eq!(peers.len(), (hi - lo).div_ceil(64));
            for (at, row) in (lo..hi).enumerate() {
                let is_peer = |key: &Key| {
                    let (a, b) = (&key.values[sorted[row - 1]], &key.values[sorted[row]]);
                    key.order.compare(key.ty, a, b).is_eq()
                };
                let expected = at > 0 && query.keys[..columns].iter().all(is_peer);
                let actual = peers[at / 64] >> (at % 64) & 1 == 1;
                assert_eq!(
                    actual,
                    expected,
                    "row {at}, {columns} of {}",
                    query.describe()
                );
            }
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Compares the values of the keys that tell them with those of the columns, in the order `sorted`
/// of the rows.
fn check_keys(query: &Query, sort: &Sort, keys: &SortKeys, sorted: &[usize]) {
    let tas = TestAllocatorState::new();
    for (at, key) in query.keys.iter().enumerate() {
        let width = key.ty.vector_width().unwrap();
        let mut values = OwnedVector::new(width, tas.allocator());
        let is_told = keys.value_key(at, key.ty).is_some();
        assert!(is_told || !matches!(key.ty.tag(), tag::LONG | tag::INT) || keys.words().is_none());
        for (part, rows) in sorted.chunks(777).enumerate() {
            let from = part * 777;
            let range = from..from + rows.len();
            let read = sort.read_key(keys, at, range, Tier::detect(), &mut values);
            assert_eq!(read.is_ok(), is_told, "{}", query.describe());
            if !is_told {
                break;
            }
            // SAFETY: the column has a value for each row.
            let column = |row: usize| unsafe {
                let from = key.column.desc().data as *const u8;
                std::slice::from_raw_parts(from.add(row * width), width)
            };
            for (&row, value) in rows.iter().zip(values.bytes().chunks(width)) {
                match (key.ty.tag(), column(row)) {
                    // any byte but 1 is false
                    (tag::BOOLEAN, expected) => assert_eq!(value[0] == 1, expected[0] == 1),
                    (_, expected) => assert_eq!(value, expected, "{}", query.describe()),
                }
            }
        }
    }
}

/// Ranks the symbols that a sort of the rows it holds needs.
fn rank_rest(query: &Query, sort: &Sort, keys: &mut SortKeys) {
    for (at, key) in query.keys.iter().enumerate() {
        if keys.keys()[at].is_pending() {
            let (_, desc, _) = key.symbols.as_ref().unwrap();
            // SAFETY: the dictionary is that of the key.
            let ranks = unsafe { sort.rank(keys, at, &Symbols::new(**desc).unwrap()) };
            keys.set_ranks(at, ranks.unwrap()).unwrap();
        }
    }
    assert!(!keys.is_pending());
}

#[test]
fn every_type_sorts_as_its_values_compare() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = 3_000;
    for order in Order::ALL {
        for (ty, width) in FIXED {
            check(
                &Query::new(vec![Key::fixed(&mut rng, ty, width, order, rows)], rows),
                1_000,
                1,
                0,
                rows,
            );
        }
        let texts: Vec<_> = (0..rows).map(|_| random_text(&mut rng)).collect();
        for (ty, is_slice) in [
            (SqlType::STRING, false),
            (SqlType::VARCHAR, false),
            (SqlType::VARCHAR, true),
        ] {
            check(
                &Query::new(vec![Key::text(&texts, ty, is_slice, order)], rows),
                1_000,
                1,
                0,
                rows,
            );
        }
        for count in [0, 1, 255, 256, 65_535, 65_536] {
            for is_ranked in [true, false] {
                let key = Key::symbols(&mut rng, count, is_ranked, order, rows);
                check(&Query::new(vec![key], rows), 1_000, 1, 0, rows);
            }
        }
    }
}

#[test]
fn a_large_dictionary_ranks_all_symbols_or_those_that_occur() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    for order in Order::ALL {
        for (rows, is_sparse) in [(4_096, true), (4_097, false)] {
            // the rank straddles two words after 5 bytes
            let keys = vec![
                Key::fixed(&mut rng, SqlType::BYTE, 1, order, rows),
                Key::fixed(&mut rng, SqlType::INT, 4, order, rows),
                Key::symbols(&mut rng, 65_536, true, order, rows),
                Key::fixed(&mut rng, SqlType::BYTE, 1, order, rows),
            ];
            let query = Query::new(keys, rows);
            let keys = query.sort_keys(&tas.allocator());
            let need = if is_sparse {
                RankNeed::Occurring
            } else {
                RankNeed::All
            };
            assert_eq!(keys.rank_need(2, rows as u64), need);
            assert_eq!(keys.rank_need(1, rows as u64), RankNeed::Nothing);
            check(&query, 2_048, 1, 0, rows);
            check(&query, 500, 3, 0, rows);
        }
    }
}

#[test]
fn keys_of_any_types_sort_as_their_values_compare() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for _ in 0..300 {
        let rows = [0, 1, 2, 21, 300, 5_000][rng.random_range(0..6)];
        let query = Query::random(&mut rng, rows);
        let batch = [1 + rows / 7, 64, 2_048][rng.random_range(0..3)];
        let lo = rng.random_range(0..=rows);
        let hi = rng.random_range(lo..=rows);
        check(&query, batch, 1, 0, rows);
        check(&query, batch, [2, 4][rng.random_range(0..2)], lo, hi);
    }
}

#[test]
fn texts_of_every_length_sort_as_their_values_compare() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    // from no byte to more than a block of keys has room for
    let lengths = (0..=100).chain([1_000, 5_000, 16_000, 16_384, 40_000]);
    let mut texts: Vec<Option<String>> = vec![None; 3];
    for len in lengths {
        // texts that differ in one byte, or in their length alone
        texts.push(Some("m".repeat(len)));
        for other in ["a", "z", "\u{e9}"].iter().filter(|_| len > 0) {
            let at = rng.random_range(0..len);
            texts.push(Some("m".repeat(at) + other + &"m".repeat(len - at - 1)));
        }
    }
    for order in Order::ALL {
        for (ty, is_slice) in TEXTS {
            texts.shuffle(&mut rng);
            let rows = texts.len();
            let query = Query::new(vec![Key::text(&texts, ty, is_slice, order)], rows);
            check(&query, 2_048, 2, 0, rows);
        }
    }
}

/// The columns that hold texts themselves.
const TEXTS: [(SqlType, bool); 3] = [
    (SqlType::VARCHAR, false),
    (SqlType::VARCHAR, true),
    (SqlType::STRING, false),
];

/// The first word of a text must neither drop a row that belongs to the first ones, nor
/// leave bytes open that its view tells.
#[test]
fn the_view_of_a_text_tells_the_first_bytes_of_its_key() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let mut texts: Vec<_> = (0..1_000).map(|_| random_text(&mut rng)).collect();
    texts.extend((0..6).map(|len| Some("n".repeat(len))));
    let rows = texts.len();
    for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
        for (order, (ty, is_slice)) in Order::ALL.iter().flat_map(|&o| TEXTS.map(|ty| (o, ty))) {
            let query = Query::new(vec![Key::text(&texts, ty, is_slice, order)], rows);
            let keys = query.sort_keys(&tas.allocator());
            let columns = query.columns();
            let input = Input {
                columns: &columns,
                batch_rows: rows,
                from: 0,
                rows,
                ordinals: None,
                ids: None,
                id_base: 0,
            };
            let mut encoder = Encoder::new(tas.allocator(), tier);
            encoder.begin(&keys, rows).unwrap();
            // SAFETY: the columns outlive the encoder.
            unsafe { encoder.load(&keys, 0..1, &input, rows, None) }.unwrap();
            let lowest = encoder.first_words(&keys, rows, false).unwrap().0.to_vec();
            let (highest, mask) = encoder.first_words(&keys, rows, true).unwrap();
            let highest = highest.to_vec();
            let mut row = 0;
            while row < rows {
                // SAFETY: as above.
                unsafe { encoder.encode_rows(&keys, row..rows) }.unwrap();
                for key in encoder.row_keys().iter() {
                    let word = key.words()[0] & mask;
                    assert!((lowest[row]..=highest[row]).contains(&word));
                    // the byte before a text, the units that a view tells of, and the
                    // byte after the text when it ends among them
                    let known = texts[row].as_ref().map_or(1, |text| {
                        let is_ascii = text.encode_utf16().take(2).all(|unit| unit < 128);
                        let units = match ty {
                            SqlType::VARCHAR => 4,
                            _ if is_ascii => 2,
                            _ => 0,
                        };
                        (1 + units.min(text.len()) + (text.len() <= units) as usize).min(5)
                    });
                    let open = mask & u64::MAX >> (8 * known);
                    assert_eq!(lowest[row] ^ highest[row], open, "{:?}", texts[row]);
                    row += 1;
                }
            }
        }
    }
}

#[test]
fn rows_past_a_chunk_sort_as_those_of_one() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = CHUNK_ENTRIES + CHUNK_ENTRIES / 2;
    let values: Vec<i64> = (0..rows)
        .map(|_| rng.random_range(0..rows as i64 / 3))
        .collect();
    let query = Query::new(vec![Key::longs(&values, Order::default())], rows);
    check(&query, 1 << 14, 1, 0, rows);
    check(&query, 1 << 14, 4, rows / 3, rows);
}

#[test]
fn limited_chunks_are_full_but_for_the_last_one() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = 30_000;
    let values: Vec<i64> = (0..rows).map(|_| rng.random_range(0..999)).collect();
    let query = Query::new(vec![Key::longs(&values, Order::default())], rows);
    let tas = TestAllocatorState::new().with_memory_tracker();
    let limit = 4 << 20;
    tas.set_tracker_limit(limit);
    let keys = query.sort_keys(&tas.allocator());
    let mut sort = Sort::new(tas.allocator(), &keys, 1, Limit::NONE, 0).unwrap();
    // neither a step nor a batch fills a chunk, and each has less room than the one before
    let chunk = 510 * 16;
    sort.limit_chunks(limit / chunk);
    for lo in (0..rows).step_by(300) {
        query.push(&sort, &keys, 0, lo, lo + 300, Refs::Rows(lo as u64));
    }
    // a word and a reference for each row, and what tells the chunks
    let least = rows * 16;
    let held = tas.rss_mem_used();
    assert!(
        (least..least + chunk + (16 << 10)).contains(&held),
        "{held} of {least}"
    );
    let expected = query.sorted((0..rows).collect());
    let expected: Vec<u64> = expected.iter().map(|&row| row as u64).collect();
    assert_eq!(
        finish(&mut sort, &keys, 0..rows, 1, Output::Longs),
        expected
    );
}

#[test]
fn little_memory_makes_for_smaller_steps() {
    let tas = TestAllocatorState::new();
    tas.set_mem_rss_limit(1_000);
    let mut sizes = Vec::new();
    let mut take = |most, least| {
        sizes.clear();
        let taken = take_most(most, least, |size| {
            sizes.push(size);
            Ok(AcVec::<u8>::with_capacity_in(size, tas.allocator())?)
        });
        (taken.map(|bytes| bytes.capacity()), sizes.clone())
    };
    let (taken, sizes) = take(5_000, 10);
    assert_eq!(
        (taken.unwrap(), sizes),
        (625, vec![5_000, 2_500, 1_250, 625])
    );
    let (taken, sizes) = take(10, 900);
    assert_eq!((taken.unwrap(), sizes), (900, vec![900]));
    let (taken, sizes) = take(5_000, 2_000);
    assert!(taken.unwrap_err().is_out_of_memory());
    assert_eq!(sizes, [5_000, 2_500, 2_000]);
    // any other failure is final
    let failure = take_most(8, 1, |_| Err::<(), _>(KernelError::invalid("no")));
    assert!(!failure.unwrap_err().is_out_of_memory());
}

#[test]
fn a_sort_that_runs_short_of_memory_needs_little_more_than_its_entries() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = 30_000;
    let values: Vec<i64> = (0..rows).map(|_| rng.random_range(0..999)).collect();
    let query = Query::new(vec![Key::longs(&values, Order::default())], rows);
    let tas = TestAllocatorState::new();
    let keys = query.sort_keys(&tas.allocator());
    let mut sort = Sort::new(tas.allocator(), &keys, 1, Limit::NONE, 0).unwrap();
    // a chunk of 32_768 entries, twice 16_384, is more than the limit leaves
    let limit = tas.rss_mem_used() + rows * 16 + (8 << 10);
    assert!(limit < 32_768 * 16);
    tas.set_mem_rss_limit(limit);
    for lo in (0..rows).step_by(300) {
        query.push(&sort, &keys, 0, lo, lo + 300, Refs::Rows(lo as u64));
    }
    tas.set_mem_rss_limit(0);
    let expected = query.sorted((0..rows).collect());
    let expected: Vec<u64> = expected.iter().map(|&row| row as u64).collect();
    assert_eq!(
        finish(&mut sort, &keys, 0..rows, 1, Output::Longs),
        expected
    );
}

/// What Java keeps of a sort with a LIMIT whose references are the places of its
/// rows: the row at each place.
fn check_limit(query: &Query, limit: Limit, batch: usize, trigger: usize) {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let kept = limit.rows as usize;
    let base = 3 << 40;
    {
        let mut keys = query.sort_keys(&allocator);
        query.rank(&mut keys, 0);
        let mut sort = Sort::new(allocator, &keys, 1, limit, query.rows as u64).unwrap();
        let mut places: Vec<usize> = vec![];
        let mut read = 0;
        for lo in (0..query.rows).step_by(batch) {
            let hi = (lo + batch).min(query.rows);
            let refs = Refs::Accepted(base + places.len() as u64);
            let pushed = query.push(&sort, &keys, 0, lo, hi, refs);
            let count = pushed.accepted as usize;
            if pushed.rows == 0 {
                assert_eq!(pushed.accepted, pushed.consumed);
                places.extend(lo..lo + count);
            } else {
                // SAFETY: the push listed as many rows.
                let rows = unsafe { std::slice::from_raw_parts(pushed.rows as *const i32, count) };
                assert!(rows.is_sorted_by(|a, b| a < b));
                places.extend(rows.iter().map(|&row| lo + row as usize));
            }
            read += pushed.consumed as usize;
            if places.len() >= trigger.max(kept + 1) {
                query.rank(&mut keys, u64::MAX);
                let mut slots = vec![7; places.len()];
                // SAFETY: one thread uses the sort.
                unsafe { sort.compact(&keys, 0, Some((base, &mut slots))) }.unwrap();
                let expected = query.sorted(places.clone());
                let expected = if limit.is_first {
                    &expected[..kept]
                } else {
                    &expected[expected.len() - kept..]
                };
                let mut next = 0;
                for (place, &slot) in slots.iter().enumerate() {
                    if expected.contains(&places[place]) {
                        assert_eq!(slot, next, "{}", query.describe());
                        next += 1;
                    } else {
                        assert_eq!(slot, -1);
                    }
                }
                let stay = places.iter().zip(&slots).filter(|(_, &slot)| slot >= 0);
                places = stay.map(|(&row, _)| row).collect();
            }
            if (pushed.consumed as usize) < hi - lo {
                break;
            }
        }
        assert_eq!(sort.row_count(), places.len());
        rank_rest(query, &sort, &mut keys);
        let total = places.len();
        let count = kept.min(total);
        let (lo, hi) = if limit.is_first {
            (0, count)
        } else {
            (total - count, total)
        };
        let order = finish(&mut sort, &keys, lo..hi, 1, Output::Anywhere);
        let order: Vec<usize> = order
            .iter()
            .map(|&row| places[(row - base) as usize])
            .collect();
        let expected = query.sorted((0..query.rows).collect());
        let count = kept.min(query.rows);
        let expected = if limit.is_first {
            &expected[..count]
        } else {
            &expected[query.rows - count..]
        };
        assert_eq!(order, expected, "{limit:?} {}", query.describe());
        if !limit.is_presorted {
            assert_eq!(read, query.rows);
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn a_limit_keeps_the_first_or_the_last_rows() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for _ in 0..300 {
        let rows = [30, 700, 3_000][rng.random_range(0..3)];
        let query = Query::random(&mut rng, rows);
        let limit = Limit {
            rows: [1, 2, 10, 100, rows as u64, 5_000][rng.random_range(0..6)],
            is_first: rng.random(),
            is_presorted: false,
        };
        let batch = [7, 64, 500][rng.random_range(0..3)];
        check_limit(&query, limit, batch, [0, 200][rng.random_range(0..2)]);
    }
}

#[test]
fn a_limit_keeps_the_first_or_the_last_texts() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for (order, (ty, is_slice)) in Order::ALL.iter().flat_map(|&o| TEXTS.map(|ty| (o, ty))) {
        let texts: Vec<_> = (0..1_500).map(|_| random_text(&mut rng)).collect();
        let query = Query::new(vec![Key::text(&texts, ty, is_slice, order)], texts.len());
        for is_first in [true, false] {
            for rows in [1, 40, 400] {
                let limit = Limit { rows, is_first, is_presorted: false };
                check_limit(&query, limit, 100, 0);
            }
        }
    }
}

#[test]
fn a_presorted_input_ends_after_the_last_group() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for is_desc in [false, true] {
        for limit in [1, 9, 10, 11, 250, 1_000, 2_000] {
            // 10 rows of each value
            let values: Vec<i64> = (0..1_000)
                .map(|row| (row / 10) * if is_desc { -1 } else { 1 })
                .collect();
            let order = Order { is_desc, nulls_first: None };
            for has_text in [false, true] {
                let second = if has_text {
                    let texts: Vec<_> = (0..1_000).map(|_| random_text(&mut rng)).collect();
                    Key::text(&texts, SqlType::VARCHAR, false, order)
                } else {
                    Key::fixed(&mut rng, SqlType::INT, 4, order, 1_000)
                };
                let query = Query::new(vec![Key::longs(&values, order), second], 1_000);
                let limit = Limit { rows: limit, is_first: true, is_presorted: true };
                check_limit(&query, limit, 64, 128);
                let tas = TestAllocatorState::new();
                let keys = query.sort_keys(&tas.allocator());
                let sort = Sort::new(tas.allocator(), &keys, 1, limit, 0).unwrap();
                let pushed = query.push(&sort, &keys, 0, 0, 1_000, Refs::Rows(0));
                assert_eq!(pushed.consumed, limit.rows.next_multiple_of(10).min(1_000));
            }
        }
    }
}

#[test]
fn drivers_together_read_few_rows_past_the_limit_of_a_presorted_input() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let (rows, drivers, morsel) = (100_000, 4, 100);
    // 10 rows of each value of the first key
    let values: Vec<i64> = (0..rows as i64).map(|row| row / 10).collect();
    let keys = vec![
        Key::longs(&values, Order::default()),
        Key::fixed(&mut rng, SqlType::INT, 4, Order::default(), rows),
    ];
    let query = Query::new(keys, rows);
    let expected = query.sorted((0..rows).collect());
    for kept in [1, 90, 2_345, 60_000] {
        let limit = Limit {
            rows: kept as u64,
            is_first: true,
            is_presorted: true,
        };
        let tas = TestAllocatorState::new();
        let keys = query.sort_keys(&tas.allocator());
        let mut sort = Sort::new(tas.allocator(), &keys, drivers, limit, 0).unwrap();
        let mut read = 0;
        for lo in (0..rows).step_by(morsel) {
            let driver = lo / morsel % drivers;
            let pushed = query.push(&sort, &keys, driver, lo, lo + morsel, Refs::Rows(lo as u64));
            read += pushed.consumed as usize;
            if pushed.consumed < morsel as u64 {
                break;
            }
        }
        let more = drivers * (kept / 256 + morsel);
        assert!((kept..=kept + more).contains(&read), "{read} of {kept}");
        let order = finish(&mut sort, &keys, 0..kept, 1, Output::Longs);
        let kept = expected[..kept].iter().map(|&row| row as u64);
        assert!(order.into_iter().eq(kept));
    }
}

#[test]
fn a_push_reads_its_rows_through_every_mapping() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for round in 0..200 {
        let rows = 500;
        let query = Query::random(&mut rng, rows);
        let tas = TestAllocatorState::new();
        let mut keys = query.sort_keys(&tas.allocator());
        query.rank(&mut keys, u64::MAX);
        let mut sort = Sort::new(tas.allocator(), &keys, 1, Limit::NONE, 0).unwrap();
        // the batch maps its rows by an index, backward, or to one row
        let index: Vec<i32> = (0..rows)
            .map(|_| rng.random_range(0..rows) as i32)
            .collect();
        let mapping = round % 3;
        let map = |desc: ColumnDesc| match mapping {
            0 => ColumnDesc { index: index.as_ptr() as u64, ..desc },
            1 => ColumnDesc {
                identity_start: rows as i32 - 1,
                identity_step: -1,
                ..desc
            },
            _ => ColumnDesc { identity_start: 5, identity_step: 0, ..desc },
        };
        let physical = |row: usize| match mapping {
            0 => index[row] as usize,
            1 => rows - 1 - row,
            _ => 5,
        };
        let columns: Vec<ColumnDesc> = query.columns().into_iter().map(map).collect();
        let ids = map(query.id_column(0));
        let mut ordinals: Vec<i32> = (0..rows as i32).collect();
        ordinals.shuffle(&mut rng);
        ordinals.truncate(rng.random_range(1..=rows));
        let is_selected = rng.random();
        let count = if is_selected { ordinals.len() } else { rows };
        let row_at = |at: usize| {
            if is_selected {
                ordinals[at] as usize
            } else {
                at
            }
        };
        for from in (0..count).step_by(150) {
            let input = Input {
                columns: &columns,
                batch_rows: rows,
                from,
                rows: 150.min(count - from),
                ordinals: is_selected.then_some(&ordinals[..]),
                ids: Some(&ids),
                id_base: 0,
            };
            // SAFETY: the columns are those of the query, and one thread pushes.
            unsafe { sort.push(&keys, 0, &input, Refs::Rows(0)) }.unwrap();
        }
        let order = finish(&mut sort, &keys, 0..count, 1, Output::Ints);
        let mut expected: Vec<usize> = (0..count).map(row_at).collect();
        expected.sort_unstable();
        expected.sort_by(|&a, &b| query.compare(physical(a), physical(b)));
        let order: Vec<usize> = order.iter().map(|&row| row as usize).collect();
        assert_eq!(order, expected, "mapping {mapping}, {}", query.describe());
    }
}

#[test]
fn a_reference_is_a_place_a_row_or_an_id() {
    let tas = TestAllocatorState::new();
    let query = Query {
        ids: vec![40, 30, 20, 10],
        ..Query::new(vec![Key::longs(&[4, 1, 3, 2], Order::default())], 4)
    };
    let keys = query.sort_keys(&tas.allocator());
    let counted = ColumnDesc {
        data: 0,
        identity_start: 2,
        identity_step: 3,
        ..ColumnDesc::default()
    };
    let index = [9, 8, 7, 6];
    let indexed = ColumnDesc {
        data: 0,
        index: index.as_ptr() as u64,
        ..ColumnDesc::default()
    };
    for (refs, ids, expected) in [
        (Refs::Accepted(5), query.id_column(0), [6, 8, 7, 5]),
        (Refs::Rows(5), query.id_column(0), [6, 8, 7, 5]),
        (Refs::Ids(1), query.id_column(0), [31, 11, 21, 41]),
        (Refs::Ids(0), counted, [105, 111, 108, 102]),
        (Refs::Ids(0), indexed, [108, 106, 107, 109]),
    ] {
        let mut sort = Sort::new(tas.allocator(), &keys, 1, Limit::NONE, 0).unwrap();
        let columns = query.columns();
        let input = Input {
            columns: &columns,
            batch_rows: 4,
            from: 0,
            rows: 4,
            ordinals: None,
            ids: Some(&ids),
            id_base: 100,
        };
        // SAFETY: the columns are those of the query, and one thread sorts; the order has
        // an int for each row.
        unsafe {
            sort.push(&keys, 0, &input, refs).unwrap();
            let order = sort.order(&keys, 0..4, Output::Ints).unwrap().cast::<u32>();
            assert_eq!(slice_at(order, 4, "order").unwrap(), expected);
        }
    }
}

#[test]
fn a_cleared_sort_takes_other_rows() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    for _ in 0..50 {
        let query = Query::random(&mut rng, 400);
        let mut keys = query.sort_keys(&tas.allocator());
        query.rank(&mut keys, u64::MAX);
        let mut sort = Sort::new(tas.allocator(), &keys, 1, Limit::NONE, 0).unwrap();
        sort.mark_peers(&keys, &[0]).unwrap();
        for lo in [0, 100, 300] {
            sort.clear();
            assert!(sort.peers(0).is_empty());
            query.push(&sort, &keys, 0, lo, lo + 100, Refs::Rows(lo as u64));
            assert_eq!(sort.row_count(), 100);
            let output = [Output::Ints, Output::Longs, Output::Anywhere][lo % 7 % 3];
            let order: Vec<usize> = finish(&mut sort, &keys, 0..100, 1, output)
                .iter()
                .map(|&row| row as usize)
                .collect();
            assert_eq!(order, query.sorted((lo..lo + 100).collect()));
            // without a key all rows are peers
            assert_eq!(sort.peers(0), [!1, u64::MAX >> 28]);
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn the_error_of_a_key_ends_the_push() {
    let tas = TestAllocatorState::new();
    let values: Vec<i64> = (0..100).collect();
    let query = Query::new(
        vec![
            Key::longs(&values, Order::default()),
            Key::longs(&values, Order::default()),
        ],
        100,
    );
    let keys = query.sort_keys(&tas.allocator());
    let error = CellError {
        row: 42,
        kind: ErrorKind::DivisionByZero as u16,
        a: 7,
        ..CellError::default()
    };
    fn input(columns: &[ColumnDesc], rows: usize) -> Input<'_> {
        Input {
            columns,
            batch_rows: 100,
            from: 0,
            rows,
            ordinals: None,
            ids: None,
            id_base: 0,
        }
    }
    for failing in 0..2 {
        let mut columns = query.columns();
        columns[failing].errors = &raw const error as u64;
        columns[failing].error_count = 1;
        let mut sort = Sort::new(tas.allocator(), &keys, 1, Limit::NONE, 0).unwrap();
        // SAFETY: the columns are those of the query, and one thread pushes; the error
        // lasts until the next push.
        unsafe {
            let pushed = *sort
                .push(&keys, 0, &input(&columns, 42), Refs::Rows(0))
                .unwrap();
            assert_eq!((pushed.accepted, pushed.error), (42, 0));
            let pushed = *sort
                .push(&keys, 0, &input(&columns, 43), Refs::Rows(0))
                .unwrap();
            let found = *(pushed.error as *const CellError);
            assert_eq!((pushed.accepted, found.row, found.a), (0, 42, 7));
        }
        assert_eq!(sort.row_count(), 42);
        // a row that the sort does not need does not fail it: its first key tells
        let limit = Limit { rows: 42, is_first: true, is_presorted: true };
        let sort = Sort::new(tas.allocator(), &keys, 1, limit, 0).unwrap();
        // SAFETY: as above.
        let pushed = unsafe {
            *sort
                .push(&keys, 0, &input(&columns, 100), Refs::Rows(0))
                .unwrap()
        };
        assert_eq!((pushed.accepted, pushed.consumed), (42, 42));
        assert_eq!(pushed.error == 0, failing == 1);
    }
}

/// A VARCHAR may hold any bytes, also those that no UTF-8 has.
#[test]
fn a_varchar_of_any_bytes_sorts_by_them() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let bytes = b"\0a\x7f\x80\xfd\xfe\xff";
    let rows = 1_000;
    let mut texts = |lengths: std::ops::Range<usize>| -> Vec<Bytes> {
        let mut text = || {
            let len = rng.random_range(lengths.clone());
            (0..len)
                .map(|_| bytes[rng.random_range(0..bytes.len())])
                .collect()
        };
        (0..rows).map(|_| Some(text())).collect()
    };
    // the first texts end where the second ones begin, and tie often
    let (first, second) = (texts(0..4), texts(0..40));
    for (order, is_slice) in Order::ALL.iter().flat_map(|&o| [(o, false), (o, true)]) {
        let keys = [&first, &second].map(|texts| Key::varchar(texts, is_slice, order));
        let query = Query::new(keys.into(), rows);
        check(&query, 100, 2, 0, rows);
        for is_first in [true, false] {
            check_limit(
                &query,
                Limit { rows: 40, is_first, is_presorted: false },
                100,
                0,
            );
        }
    }
}

#[test]
fn a_sort_past_the_memory_limit_fails() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = 20_000;
    let texts: Vec<_> = (0..rows).map(|_| random_text(&mut rng)).collect();
    let order = Order::default();
    let expected_of = |query: &Query| -> Vec<u32> {
        query
            .sorted((0..rows).collect())
            .iter()
            .map(|&row| row as u32)
            .collect()
    };
    let longs = Query::new(
        vec![Key::fixed(&mut rng, SqlType::LONG, 8, order, rows)],
        rows,
    );
    let texts = Query::new(
        vec![Key::text(&texts, SqlType::VARCHAR, false, order)],
        rows,
    );
    // the entries of the longs take 320_000 bytes, and what encodes them a tenth of that:
    // their sort takes no more than it does. A sort that expects more rows than it gets makes
    // room for as many as there is memory for
    for (query, expected_rows, enough) in [
        (&longs, rows, 360_000),
        (&longs, 100 * rows, 700_000),
        (&texts, rows, 100_000_000),
    ] {
        let expected = expected_of(query);
        for limit in [1_000, 100_000, 300_000, enough] {
            let tas = TestAllocatorState::new();
            tas.set_mem_rss_limit(limit);
            let run = || -> KernelResult<()> {
                let descs = [query.keys[0].key_desc(0)];
                let keys = SortKeys::new(tas.allocator(), &descs, false)?;
                let expected_rows = expected_rows as u64;
                let mut sort = Sort::new(tas.allocator(), &keys, 1, Limit::NONE, expected_rows)?;
                let columns = query.columns();
                for from in (0..rows).step_by(2_000) {
                    let input = Input {
                        columns: &columns,
                        batch_rows: rows,
                        from,
                        rows: 2_000,
                        ordinals: None,
                        ids: None,
                        id_base: 0,
                    };
                    // SAFETY: the columns are those of the query, and one thread pushes.
                    unsafe { sort.push(&keys, 0, &input, Refs::Rows(0)) }?;
                }
                let order = sort.order(&keys, 0..rows, Output::Ints)?.cast::<u32>();
                // the order is all that is left, but for the memory a driver encodes with
                assert!(tas.rss_mem_used() < rows * 4 + 40_000);
                // SAFETY: the order has an int for each row.
                assert_eq!(unsafe { slice_at(order, rows, "order") }.unwrap(), expected);
                Ok(())
            };
            match run() {
                Ok(()) => assert_eq!(limit, enough),
                Err(error) => assert!(error.is_out_of_memory() && limit != enough),
            }
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }
}

#[test]
fn a_malformed_call_is_an_error() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let key = |column, ty: SqlType, flags, symbol_count| KeyDesc {
        column,
        ty: ty.code(),
        flags,
        symbol_count,
    };
    for (desc, message) in [
        (key(-1, SqlType::INT, 0, 0), "not a sort key"),
        (key(0, SqlType::INT, 0, -1), "not a sort key"),
        (key(0, SqlType::INT, 1 << 9, 0), "not a sort key"),
        (key(0, SqlType::INT, flags::IS_RANKED, 0), "not a sort key"),
        (key(0, SqlType::BINARY, 0, 0), "no sort key is a"),
    ] {
        let error = SortKeys::new(allocator.clone(), &[desc], false)
            .err()
            .unwrap();
        assert!(error.message().contains(message), "{}", error.message());
    }
    assert!(SortKeys::new(allocator.clone(), &[], true).is_err());

    let query = Query::new(vec![Key::longs(&[3, 1, 2], Order::default())], 3);
    let mut keys = query.sort_keys(&allocator);
    let ranks = |rows| {
        let mut ranks = AcVec::new_in(allocator.clone());
        ranks.resize(rows, 0).unwrap();
        ranks
    };
    assert!(keys.set_ranks(0, ranks(1)).is_err());
    assert!(keys.set_ranks(5, ranks(1)).is_err());
    let mut ranked = SortKeys::new(
        allocator.clone(),
        &[key(0, SqlType::SYMBOL, flags::IS_RANKED, 2)],
        false,
    )
    .unwrap();
    assert!(ranked.set_ranks(0, ranks(3)).is_err());
    // SAFETY: the call fails before it reads a text.
    unsafe {
        let empty = Symbols::new(SymbolsDesc::default()).unwrap();
        assert!(ranked.rank(0, &empty, None).is_err());
    }
    let mut sort = Sort::new(allocator, &keys, 2, Limit::NONE, 0).unwrap();
    assert!(sort.mark_peers(&keys, &[1, 2]).is_err());
    assert!(sort.peers(0).is_empty());
    let columns = query.columns();
    let input = |columns, from, rows, ordinals| Input {
        columns,
        batch_rows: 3,
        from,
        rows,
        ordinals,
        ids: None,
        id_base: 0,
    };
    let (outside, short) = ([0, 3, 1], [0, 1]);
    // SAFETY: one thread uses the sort; the calls check what they read.
    unsafe {
        assert!(sort
            .push(&keys, 2, &input(&columns, 0, 3, None), Refs::Rows(0))
            .is_err());
        assert!(sort
            .push(&keys, 0, &input(&[], 0, 3, None), Refs::Rows(0))
            .is_err());
        assert!(sort
            .push(&keys, 0, &input(&columns, 1, 3, None), Refs::Rows(0))
            .is_err());
        assert!(sort
            .push(
                &keys,
                0,
                &input(&columns, 0, 3, Some(&outside)),
                Refs::Rows(0)
            )
            .is_err());
        assert!(sort
            .push(
                &keys,
                0,
                &input(&columns, 0, 3, Some(&short)),
                Refs::Rows(0)
            )
            .is_err());
        assert!(sort
            .push(&keys, 0, &input(&columns, 0, 3, None), Refs::Ids(0))
            .is_err());
        assert_eq!(sort.row_count(), 0);
        for driver in 0..2 {
            let refs = Refs::Rows(driver as u64 * 3);
            sort.push(&keys, driver, &input(&columns, 0, 3, None), refs)
                .unwrap();
        }
        let fails = |result: KernelResult<()>, message: &str| {
            assert_eq!(result.unwrap_err().message(), message);
        };
        let mut row = [0];
        let ints = Output::Ints;
        fails(sort.next_round().map(drop), "a round before the first one");
        fails(sort.run(&keys, 0), "call 0 of 0");
        fails(
            sort.finish().map(drop),
            "the end of a sort before its last round",
        );
        let mut begin = |rows| sort.begin(&keys, rows, 1, ints).map(drop);
        fails(begin(0..7), "rows 0..7 of a sort of 6");
        #[allow(clippy::reversed_empty_ranges)]
        fails(begin(2..1), "rows 2..1 of a sort of 6");
        assert_eq!(sort.begin(&keys, 1..3, 1, ints).unwrap(), 1);
        fails(sort.run(&keys, 1), "call 1 of 1");
        fails(
            sort.begin(&keys, 1..3, 1, ints).map(drop),
            "a second order of a sort",
        );
        fails(
            sort.finish().map(drop),
            "the end of a sort before its last round",
        );
        sort.run(&keys, 0).unwrap();
        assert_eq!(sort.next_round().unwrap(), 0);
        let order = sort.finish().unwrap();
        assert_eq!(read(&sort, order, 2, ints), [4, 2]);
        fails(sort.read(0, &mut row), "rows 0..1 of an order of 2");
        assert_eq!(sort.row_count(), 0);

        sort.clear();
        sort.push(&keys, 0, &input(&columns, 0, 3, None), Refs::Rows(0))
            .unwrap();
        assert_eq!(sort.begin(&keys, 1..1, 1, ints).unwrap(), 0);
        assert!(sort.finish().unwrap().is_null());

        sort.clear();
        sort.push(&keys, 0, &input(&columns, 0, 3, None), Refs::Rows(0))
            .unwrap();
        let order = sort.order(&keys, 0..3, Output::Anywhere).unwrap();
        assert_eq!(read(&sort, order, 3, Output::Anywhere), [1, 2, 0]);
        fails(sort.read(3, &mut row), "rows 3..4 of an order of 3");
        fails(
            sort.read(usize::MAX, &mut row),
            &format!("rows {0}..{0} of an order of 3", usize::MAX),
        );
    }
}

#[test]
fn streams_merge_as_a_stable_sort_of_all_their_rows() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let ty = SqlType::TIMESTAMP_MICRO;
    for round in 0..200 {
        let is_desc = round % 2 == 1;
        let count = rng.random_range(1..9);
        let spread = [1, 10, 100_000][rng.random_range(0..3)];
        let mut streams: Vec<Vec<i64>> = vec![];
        for stream in 0..count {
            let rows = if stream == 1 {
                0
            } else {
                rng.random_range(0..3_000)
            };
            // some are apart from the others
            let base = if rng.random_bool(0.2) {
                stream as i64 * spread
            } else {
                0
            };
            let mut rows: Vec<i64> = (0..rows)
                .map(|_| base + rng.random_range(-spread..spread))
                .collect();
            if rng.random_bool(0.3) {
                rows.extend([i64::MIN, i64::MAX, i64::MIN]);
            }
            rows.sort_unstable();
            if is_desc {
                rows.reverse();
            }
            streams.push(rows);
        }
        let mut expected: Vec<(i64, usize, usize)> = vec![];
        for (stream, rows) in streams.iter().enumerate() {
            expected.extend(
                rows.iter()
                    .enumerate()
                    .map(|(row, &value)| (value, stream, row)),
            );
        }
        // stable: earlier streams first, and the rows of each in their order
        expected.sort_by_key(|&(value, _, _)| if is_desc { !value } else { value });

        let tas = TestAllocatorState::new();
        {
            let mut merge = Streams::new(tas.allocator(), ty.code(), count, is_desc).unwrap();
            let batch = [1, 70, 2_048][rng.random_range(0..3)];
            let max_rows = [1, 100, 2_048][rng.random_range(0..3)];
            let mut taken = vec![0; count];
            let mut fed = vec![0; count];
            let mut merged = vec![];
            loop {
                for (stream, rows) in streams.iter().enumerate() {
                    if taken[stream] < fed[stream] || fed[stream] == rows.len() {
                        continue;
                    }
                    let to = rows.len().min(fed[stream] + batch);
                    let column = ColumnDesc {
                        layout: layout::FIXED,
                        ty: ty.code(),
                        data: rows.as_ptr() as u64,
                        data_size: rows.len() as u64 * 8,
                        identity_start: fed[stream] as i32,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    };
                    // SAFETY: the column is one of the streams.
                    let error = unsafe { merge.feed(stream, &column, to - fed[stream]) }.unwrap();
                    assert_eq!(error, None);
                    fed[stream] = to;
                }
                let step = *merge.step(max_rows).unwrap();
                if step.count == 0 {
                    break;
                }
                // SAFETY: the step has as many stretches.
                let stretches = unsafe {
                    std::slice::from_raw_parts(
                        step.stretches as *const Stretch,
                        step.count as usize,
                    )
                };
                let before = merged.len();
                for stretch in stretches {
                    let stream = stretch.stream as usize;
                    // the first row of the current batch
                    let base = (fed[stream] - 1) / batch * batch;
                    let (from, to) = (base + stretch.from as usize, base + stretch.to as usize);
                    assert_eq!(from, taken[stream]);
                    assert!(to <= fed[stream]);
                    taken[stream] = to;
                    merged.extend((from..to).map(|row| (streams[stream][row], stream, row)));
                }
                // a step ends early only with the last row of a stream
                let is_full = merged.len() - before == max_rows;
                let has_ended = |stream: usize| fed[stream] > 0 && taken[stream] == fed[stream];
                assert!(is_full || (0..count).any(has_ended));
            }
            assert_eq!(merged, expected);
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn a_stream_takes_a_batch_only_after_the_last_one() {
    let tas = TestAllocatorState::new();
    let values = [1i64, 2, 3];
    let query = Query::new(vec![Key::longs(&values, Order::default())], 3);
    let mut merge = Streams::new(tas.allocator(), SqlType::LONG.code(), 2, false).unwrap();
    let error = CellError {
        row: 1,
        kind: ErrorKind::DivisionByZero as u16,
        ..CellError::default()
    };
    let column = query.columns()[0];
    let failing = ColumnDesc {
        errors: &raw const error as u64,
        error_count: 1,
        ..column
    };
    // SAFETY: the columns hold 3 rows.
    unsafe {
        assert!(merge.feed(2, &column, 3).is_err());
        assert_eq!(merge.step(10).unwrap().count, 0);
        assert_eq!(
            merge.feed(0, &failing, 3).unwrap().map(|error| error.row),
            Some(1)
        );
        assert_eq!(merge.feed(0, &failing, 1).unwrap(), None);
        assert!(merge.feed(0, &column, 3).is_err());
        assert_eq!(merge.step(10).unwrap().count, 1);
        assert_eq!(merge.feed(0, &column, 3).unwrap(), None);
    }
}

#[test]
fn streams_rejects_non_single_word_and_symbol_types() {
    let tas = TestAllocatorState::new();
    for bad in [
        SqlType::UUID,
        SqlType::LONG128,
        SqlType::LONG256,
        SqlType::decimal(38, 4),
        SqlType::decimal(76, 4),
        SqlType::VARCHAR,
        SqlType::STRING,
        SqlType::BINARY,
        SqlType::SYMBOL,
    ] {
        assert!(
            Streams::new(tas.allocator(), bad.code(), 2, false).is_err(),
            "expected Streams::new to reject {bad:?}"
        );
    }
    for good in [
        SqlType::LONG,
        SqlType::INT,
        SqlType::DOUBLE,
        SqlType::TIMESTAMP_MICRO,
        SqlType::TIMESTAMP_NANO,
        SqlType::decimal(18, 2),
    ] {
        let s = Streams::new(tas.allocator(), good.code(), 2, false).unwrap();
        drop(s);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn encode_rejects_identity_and_range_overflow() {
    let tas = TestAllocatorState::new();
    let keys = SortKeys::new(
        tas.allocator(),
        &[KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            ..KeyDesc::default()
        }],
        false,
    )
    .unwrap();
    let mut encoder = Encoder::new(tas.allocator(), Tier::detect());
    encoder.begin(&keys, 1).unwrap();
    let vals = [1i64, 2, 3];
    let base = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::LONG.code(),
        data: vals.as_ptr() as u64,
        data_size: size_of_val(&vals) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };

    // Overflowing input.from + input.rows.
    let overflow_range = Input {
        columns: std::slice::from_ref(&base),
        batch_rows: 3,
        from: usize::MAX,
        rows: 1,
        ordinals: None,
        ids: None,
        id_base: 0,
    };
    // SAFETY: rejected before reading memory.
    assert!(unsafe { encoder.load(&keys, 0..1, &overflow_range, 1, None) }.is_err());

    // Overflowing identity_start + identity_step * from.
    let bad_identity = ColumnDesc { identity_start: i32::MAX, identity_step: 2, ..base };
    let overflow_id = Input {
        columns: std::slice::from_ref(&bad_identity),
        batch_rows: 3,
        from: 1,
        rows: 1,
        ordinals: None,
        ids: None,
        id_base: 0,
    };
    // SAFETY: rejected before reading memory.
    assert!(unsafe { encoder.load(&keys, 0..1, &overflow_id, 1, None) }.is_err());

    drop((encoder, keys));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn driver_compact_keep_zero_and_variable_oom_safety() {
    use crate::kernel::sort::driver::{Bar, Driver, Growth};
    use crate::kernel::sort::entry::Variable;

    // 1) Driver::compact with keep == 0 clears entries, tails, and bound cleanly.
    let tas = TestAllocatorState::new();
    let keys = SortKeys::new(
        tas.allocator(),
        &[KeyDesc {
            column: 0,
            ty: SqlType::VARCHAR.code(),
            ..KeyDesc::default()
        }],
        false,
    )
    .unwrap();
    let texts: Vec<Option<Vec<u8>>> = (0..64)
        .map(|i| Some(format!("long-variable-tail-key-prefix-{i:04}-payload").into_bytes()))
        .collect();
    let col = Column::varchar(&texts);
    let desc = col.desc();
    let input = Input {
        columns: std::slice::from_ref(&desc),
        batch_rows: texts.len(),
        from: 0,
        rows: texts.len(),
        ordinals: None,
        ids: None,
        id_base: 0,
    };
    let mut driver = Driver::<Variable>::new(tas.allocator(), Tier::detect());
    let bar = Bar::new(&Limit::NONE);
    let growth = Growth { expected_rows: 0, rooms: 0 };
    // SAFETY: desc stays live across push.
    unsafe { driver.push(&keys, &Limit::NONE, &bar, &input, Refs::Rows(0), growth) }.unwrap();
    assert_eq!(driver.row_count(), 64);
    let zero_limit = Limit { rows: 0, is_first: true, is_presorted: false };
    driver.compact(&keys, &zero_limit, &bar).unwrap();
    assert_eq!(driver.row_count(), 0);
    // Subsequent push with limit.rows == 0 short-circuits without adding rows.
    // SAFETY: desc stays live.
    unsafe { driver.push(&keys, &zero_limit, &bar, &input, Refs::Rows(64), growth) }.unwrap();
    assert_eq!(driver.row_count(), 0);
    drop((driver, keys));
    assert_eq!(tas.rss_mem_used(), 0);

    // 2) OOM inside Driver::<Variable>::compact (spare_tails reserve) must not partially move tails
    //    or leave dangling pointers: retrying after raising limit succeeds and preserves all kept keys.
    let mut saw_oom = false;
    for headroom in (0..4_096).step_by(64) {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(1 << 24);
        let keys = SortKeys::new(
            tas.allocator(),
            &[KeyDesc {
                column: 0,
                ty: SqlType::VARCHAR.code(),
                ..KeyDesc::default()
            }],
            false,
        )
        .unwrap();
        let mut driver = Driver::<Variable>::new(tas.allocator(), Tier::detect());
        let limit = Limit { rows: 16, is_first: true, is_presorted: false };
        let bar = Bar::new(&limit);
        // SAFETY: desc stays live.
        unsafe { driver.push(&keys, &Limit::NONE, &bar, &input, Refs::Rows(0), growth) }.unwrap();
        tas.set_tracker_limit(tas.rss_mem_used() + headroom);
        let res = driver.compact(&keys, &limit, &bar);
        tas.set_tracker_limit(1 << 24);
        if let Err(err) = res {
            assert!(err.is_out_of_memory(), "unexpected: {}", err.message());
            saw_oom = true;
            // Entries still point into untouched `self.tails`; retrying compact must succeed cleanly.
            driver.compact(&keys, &limit, &bar).unwrap();
        }
        assert_eq!(driver.row_count(), 16);
        drop((driver, keys));
        assert_eq!(tas.rss_mem_used(), 0);
    }
    assert!(saw_oom, "expected OOM during Driver::compact tail move");
}

#[test]
fn presorted_limit_across_multiple_drivers_terminates_cleanly() {
    let tas = TestAllocatorState::new();
    let values: Vec<i64> = (0..100).collect();
    let query = Query::new(vec![Key::longs(&values, Order::default())], values.len());
    let keys = SortKeys::new(
        tas.allocator(),
        &[KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            ..KeyDesc::default()
        }],
        false,
    )
    .unwrap();
    let mut sort = Sort::new(
        tas.allocator(),
        &keys,
        3,
        Limit { rows: 10, is_first: true, is_presorted: true },
        0,
    )
    .unwrap();
    let cols = query.columns();
    // Push disjoint ascending chunks across 3 drivers; exercises Sorter::is_past without aliasing UB.
    for (driver, range) in [(0usize, 0..30usize), (1, 30..65), (2, 65..100)] {
        let input = Input {
            columns: &cols,
            batch_rows: values.len(),
            from: range.start,
            rows: range.len(),
            ordinals: None,
            ids: None,
            id_base: 0,
        };
        // SAFETY: cols stay live across push.
        let _ = unsafe { sort.push(&keys, driver, &input, Refs::Rows(0)) }.unwrap();
    }
    let rows = finish(&mut sort, &keys, 0..10, 3, Output::Longs);
    assert_eq!(rows, (0..10u64).collect::<Vec<_>>());
    drop((sort, keys));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Regression test for C1: `-0.0` and `+0.0` canonicalize to equal keys for both `FLOAT` and
/// `DOUBLE` across all 6 `Order::ALL` variants, breaking ties by secondary key and marking peers.
#[test]
fn signed_zeros_compare_equal_and_are_peers() {
    let tas = TestAllocatorState::new();
    // 1) Multi-key tie-break: primary DOUBLE/FLOAT with interleaved -0.0 / +0.0, secondary LONG.
    let doubles = [
        f64::NAN,
        0.0f64,
        -0.0,
        0.0,
        -0.0,
        -1.0,
        1.0,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    let tie_keys: Vec<i64> = vec![9, 30, 10, 20, 40, 5, 6, 7, 8];
    let floats: Vec<f32> = doubles.iter().map(|&d| d as f32).collect();
    for order in Order::ALL {
        // DOUBLE + LONG
        let d_bytes: Vec<Option<Vec<u8>>> = doubles
            .iter()
            .map(|d| Some(d.to_le_bytes().to_vec()))
            .collect();
        let d_values: Vec<Value> = doubles
            .iter()
            .map(|&d| {
                if d.is_finite() {
                    Value::Float(d)
                } else {
                    Value::Null
                }
            })
            .collect();
        let query = Query::new(
            vec![
                Key {
                    ty: SqlType::DOUBLE,
                    column: Column::fixed(SqlType::DOUBLE, &d_bytes),
                    order,
                    values: d_values,
                    symbols: None,
                    is_ranked: false,
                },
                Key::longs(&tie_keys, Order::default()),
            ],
            doubles.len(),
        );
        let keys = query.sort_keys(&tas.allocator());
        let mut sort = Sort::new(tas.allocator(), &keys, 1, Limit::NONE, 0).unwrap();
        let cols = query.columns();
        let input = Input {
            columns: &cols,
            batch_rows: doubles.len(),
            from: 0,
            rows: doubles.len(),
            ordinals: None,
            ids: None,
            id_base: 0,
        };
        // SAFETY: cols stay live across push.
        unsafe { sort.push(&keys, 0, &input, Refs::Rows(0)) }.unwrap();
        let got = finish(&mut sort, &keys, 0..doubles.len(), 1, Output::Longs);
        let expected: Vec<u64> = query
            .sorted((0..doubles.len()).collect())
            .into_iter()
            .map(|r| r as u64)
            .collect();
        assert_eq!(got, expected, "DOUBLE tie-break failed for {order:?}");
        // The 4 zero rows [1(30), 2(10), 3(20), 4(40)] must be strictly ordered by tie_keys: [2, 3, 1, 4].
        let zero_rows: Vec<u64> = got
            .iter()
            .copied()
            .filter(|&r| (1..=4).contains(&r))
            .collect();
        assert_eq!(
            zero_rows,
            vec![2, 3, 1, 4],
            "DOUBLE zero tie order {order:?}"
        );

        // FLOAT + LONG
        let f_bytes: Vec<Option<Vec<u8>>> = floats
            .iter()
            .map(|f| Some(f.to_le_bytes().to_vec()))
            .collect();
        let f_values: Vec<Value> = floats
            .iter()
            .map(|&f| {
                if f.is_finite() {
                    Value::Float(f as f64)
                } else {
                    Value::Null
                }
            })
            .collect();
        let query = Query::new(
            vec![
                Key {
                    ty: SqlType::FLOAT,
                    column: Column::fixed(SqlType::FLOAT, &f_bytes),
                    order,
                    values: f_values,
                    symbols: None,
                    is_ranked: false,
                },
                Key::longs(&tie_keys, Order::default()),
            ],
            floats.len(),
        );
        let keys = query.sort_keys(&tas.allocator());
        let mut sort = Sort::new(tas.allocator(), &keys, 1, Limit::NONE, 0).unwrap();
        let cols = query.columns();
        let input = Input {
            columns: &cols,
            batch_rows: floats.len(),
            from: 0,
            rows: floats.len(),
            ordinals: None,
            ids: None,
            id_base: 0,
        };
        // SAFETY: cols stay live across push.
        unsafe { sort.push(&keys, 0, &input, Refs::Rows(0)) }.unwrap();
        let got = finish(&mut sort, &keys, 0..floats.len(), 1, Output::Longs);
        let expected: Vec<u64> = query
            .sorted((0..floats.len()).collect())
            .into_iter()
            .map(|r| r as u64)
            .collect();
        assert_eq!(got, expected, "FLOAT tie-break failed for {order:?}");
        let zero_rows: Vec<u64> = got
            .iter()
            .copied()
            .filter(|&r| (1..=4).contains(&r))
            .collect();
        assert_eq!(
            zero_rows,
            vec![2, 3, 1, 4],
            "FLOAT zero tie order {order:?}"
        );
    }

    // 2) Window peers via `Sort::mark_peers`: -0.0 and +0.0 must form one contiguous peer group.
    for is_desc in [false, true] {
        let peer_doubles = [-1.0f64, 0.0, -0.0, 0.0, -0.0, 1.0];
        let d_bytes: Vec<Option<Vec<u8>>> = peer_doubles
            .iter()
            .map(|d| Some(d.to_le_bytes().to_vec()))
            .collect();
        let d_values: Vec<Value> = peer_doubles.iter().map(|&d| Value::Float(d)).collect();
        let query = Query::new(
            vec![Key {
                ty: SqlType::DOUBLE,
                column: Column::fixed(SqlType::DOUBLE, &d_bytes),
                order: Order { is_desc, nulls_first: None },
                values: d_values,
                symbols: None,
                is_ranked: false,
            }],
            6,
        );
        let keys = query.sort_keys(&tas.allocator());
        let mut sort = Sort::new(tas.allocator(), &keys, 1, Limit::NONE, 0).unwrap();
        sort.mark_peers(&keys, &[1]).unwrap();
        let cols = query.columns();
        let input = Input {
            columns: &cols,
            batch_rows: 6,
            from: 0,
            rows: 6,
            ordinals: None,
            ids: None,
            id_base: 0,
        };
        // SAFETY: cols stay live.
        unsafe { sort.push(&keys, 0, &input, Refs::Rows(0)) }.unwrap();
        let got = finish(&mut sort, &keys, 0..6, 1, Output::Longs);
        let peers = sort.peers(0)[0];
        // Rows 1, 2, 3, 4 are all zeros in positions 1..=4; positions 2, 3, 4 must be peers of 1.
        assert_eq!(
            &got[1..5],
            &[1, 2, 3, 4],
            "input stability preserved for zeros"
        );
        assert_eq!(
            peers & 0b11_1111,
            0b01_1100,
            "peers bits mismatch (desc={is_desc})"
        );
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Regression test for C3: duplicate `Refs::Accepted`, duplicate `ordinals`, duplicate `ids`, and
/// duplicate `row()` across drivers in `Slices::next_cut` must never infinite-loop.
#[test]
fn duplicate_refs_and_slices_next_cut_terminate() {
    use crate::kernel::sort::driver::{Bar, Driver, Growth};
    use crate::kernel::sort::entry::{Entry, Fixed};
    use crate::kernel::sort::spread::{Desk, Spread};

    let tas = TestAllocatorState::new();
    let values: Vec<i64> = (0..1_024).map(|i| (i * 37) % 29).collect();
    let query = Query::new(vec![Key::longs(&values, Order::default())], values.len());
    let keys = query.sort_keys(&tas.allocator());
    let cols = query.columns();

    // 1) Two drivers both pushing with `Refs::Accepted(0)` across multiple batches -> `rows_rise`
    //    must detect non-increasing `Accepted` and multi-driver `Slices::next_cut` must terminate.
    let mut sort = Sort::new(tas.allocator(), &keys, 2, Limit::NONE, 0).unwrap();
    for driver in 0..2 {
        for chunk_start in (0..values.len()).step_by(256) {
            let input = Input {
                columns: &cols,
                batch_rows: values.len(),
                from: chunk_start,
                rows: 256,
                ordinals: None,
                ids: None,
                id_base: 0,
            };
            // SAFETY: cols stay live across push.
            unsafe { sort.push(&keys, driver, &input, Refs::Accepted(0)) }.unwrap();
        }
    }
    let out = finish(&mut sort, &keys, 0..values.len() * 2, 2, Output::Longs);
    assert_eq!(out.len(), values.len() * 2);

    // 2) Duplicate ordinals (`[0, 0, 2, 2]`) and duplicate IDs (`[5, 5, 6, 6]`).
    let small: Vec<i64> = vec![10, 10, 5, 5];
    let q2 = Query::new(vec![Key::longs(&small, Order::default())], small.len());
    let k2 = q2.sort_keys(&tas.allocator());
    let c2 = q2.columns();
    let dup_ordinals = [0i32, 0, 2, 2];
    let mut s2 = Sort::new(tas.allocator(), &k2, 1, Limit::NONE, 0).unwrap();
    let inp_ord = Input {
        columns: &c2,
        batch_rows: small.len(),
        from: 0,
        rows: dup_ordinals.len(),
        ordinals: Some(&dup_ordinals),
        ids: None,
        id_base: 0,
    };
    // SAFETY: columns and ordinals stay live.
    unsafe { s2.push(&k2, 0, &inp_ord, Refs::Rows(0)) }.unwrap();
    let out2 = finish(&mut s2, &k2, 0..4, 1, Output::Longs);
    assert_eq!(out2, vec![2, 2, 0, 0]);

    let dup_ids_bytes: Vec<Option<Vec<u8>>> = [5i64, 5, 6, 6]
        .iter()
        .map(|v| Some(v.to_le_bytes().to_vec()))
        .collect();
    let dup_ids_col = Column::fixed(SqlType::LONG, &dup_ids_bytes);
    let dup_ids_desc = dup_ids_col.desc();
    let mut s3 = Sort::new(tas.allocator(), &k2, 1, Limit::NONE, 0).unwrap();
    let inp_ids = Input {
        columns: &c2,
        batch_rows: small.len(),
        from: 0,
        rows: 4,
        ordinals: None,
        ids: Some(&dup_ids_desc),
        id_base: 0,
    };
    // SAFETY: columns and ids stay live.
    unsafe { s3.push(&k2, 0, &inp_ids, Refs::Ids(0)) }.unwrap();
    let out3 = finish(&mut s3, &k2, 0..4, 1, Output::Longs);
    assert_eq!(out3, vec![6, 6, 5, 5]);

    // 3) Direct multi-driver `Spread` / `Slices::next_cut` with identical `row()` across 2 drivers.
    let mut drivers =
        crate::kernel::per_driver::PerDriver::<Driver<Fixed<1>>>::new(2, &tas.allocator()).unwrap();
    let bar = Bar::new(&Limit::NONE);
    let growth = Growth { expected_rows: 0, rooms: 0 };
    let sorted_vals: Vec<i64> = vec![10, 20, 30, 40];
    let q_sorted = Query::new(vec![Key::longs(&sorted_vals, Order::default())], 4);
    let k_sorted = q_sorted.sort_keys(&tas.allocator());
    let c_sorted = q_sorted.columns();
    let inp_sorted = Input {
        columns: &c_sorted,
        batch_rows: 4,
        from: 0,
        rows: 4,
        ordinals: None,
        ids: None,
        id_base: 0,
    };
    for d in 0..2 {
        // SAFETY: columns stay live; each driver gets identical rising rows `[0, 1, 2, 3]`.
        unsafe {
            let drv = drivers
                .get_or_make(d, || Ok(Driver::new(tas.allocator(), Tier::detect())))
                .unwrap();
            drv.push(
                &k_sorted,
                &Limit::NONE,
                &bar,
                &inp_sorted,
                Refs::Rows(0),
                growth,
            )
            .unwrap();
        }
    }
    let mut spread = Spread::<Fixed<1>>::new(&tas.allocator(), Tier::detect());
    spread.take_chunks(&mut drivers, 4).unwrap();
    let mut desk = Desk::<Fixed<1>>::new(tas.allocator(), Tier::detect());
    spread.cuts(0, &mut desk).unwrap();
    let collected: Vec<u64> = desk
        .range
        .slices(0, usize::MAX)
        .unwrap()
        .flatten()
        .map(Entry::row)
        .collect();
    assert_eq!(collected, vec![0, 0, 1, 1, 2, 2, 3, 3]);

    drop((desk, spread, drivers, k_sorted, s3, s2, sort, k2, keys));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Regression test for C4 & M3: `Streams::feed` rejects unsorted batches without panic/leak,
/// `Streams::step(0)` returns empty cleanly, and both inline (`<= 16`) and heap (`> 16`) stream
/// counts merge accurately across repeated steps.
#[test]
fn streams_rejects_unsorted_and_handles_inline_and_many_streams() {
    let tas = TestAllocatorState::new();
    // 1) Unsorted ASC and DESC batches rejected cleanly.
    for is_desc in [false, true] {
        let mut streams =
            Streams::new(tas.allocator(), SqlType::TIMESTAMP_MICRO.code(), 2, is_desc).unwrap();
        let bad_vals: Vec<Option<Vec<u8>>> = if is_desc {
            [10i64, 5, 20, 1]
        } else {
            [10i64, 20, 5, 30]
        }
        .iter()
        .map(|v| Some(v.to_le_bytes().to_vec()))
        .collect();
        let bad_col = Column::fixed(SqlType::TIMESTAMP_MICRO, &bad_vals);
        let bad_desc = bad_col.desc();
        // SAFETY: column stays live.
        let err = unsafe { streams.feed(0, &bad_desc, bad_vals.len()) }.unwrap_err();
        assert!(err.message().contains("unsorted"), "{}", err.message());

        // Stream 0 must remain usable after rejecting the unsorted batch.
        let good0: Vec<Option<Vec<u8>>> = if is_desc { [30i64, 10] } else { [10i64, 30] }
            .iter()
            .map(|v| Some(v.to_le_bytes().to_vec()))
            .collect();
        let good1: Vec<Option<Vec<u8>>> = if is_desc { [25i64, 5] } else { [5i64, 25] }
            .iter()
            .map(|v| Some(v.to_le_bytes().to_vec()))
            .collect();
        let c0 = Column::fixed(SqlType::TIMESTAMP_MICRO, &good0);
        let c1 = Column::fixed(SqlType::TIMESTAMP_MICRO, &good1);
        let (d0, d1) = (c0.desc(), c1.desc());
        // SAFETY: columns stay live.
        unsafe {
            assert!(streams.feed(0, &d0, 2).unwrap().is_none());
            assert!(streams.feed(1, &d1, 2).unwrap().is_none());
        }
        // step(0) returns empty cleanly without hanging.
        assert_eq!(streams.step(0).unwrap().count, 0);
        let step = streams.step(16).unwrap();
        assert!(step.count > 0);
    }

    // 2) > 16 streams (20 streams) exercises heap_runs fallback and reusable scratch across steps.
    let n_streams = 20usize;
    let mut streams = Streams::new(
        tas.allocator(),
        SqlType::TIMESTAMP_MICRO.code(),
        n_streams,
        false,
    )
    .unwrap();
    let cols: Vec<Column> = (0..n_streams)
        .map(|s| {
            let vals: Vec<Option<Vec<u8>>> = (0..10i64)
                .map(|i| Some(((i * 100) + s as i64).to_le_bytes().to_vec()))
                .collect();
            Column::fixed(SqlType::TIMESTAMP_MICRO, &vals)
        })
        .collect();
    for (s, col) in cols.iter().enumerate() {
        let desc = col.desc();
        // SAFETY: `cols` stays live.
        unsafe { assert!(streams.feed(s, &desc, 10).unwrap().is_none()) };
    }
    let mut total_rows = 0usize;
    let mut prev_ts = i64::MIN;
    loop {
        let step = *streams.step(37).unwrap();
        if step.count == 0 {
            break;
        }
        // SAFETY: `step.stretches` stays valid until the next `step`.
        let stretches = unsafe {
            slice_at::<Stretch>(
                step.stretches as *const Stretch,
                step.count as usize,
                "stretches",
            )
        }
        .unwrap();
        for st in stretches {
            for row in st.from..st.to {
                let ts = (row as i64) * 100 + st.stream as i64;
                assert!(ts >= prev_ts, "out of order {ts} < {prev_ts}");
                prev_ts = ts;
                total_rows += 1;
            }
        }
    }
    assert_eq!(total_rows, n_streams * 10);
    drop(streams);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Regression tests for H2, H3, H6, M1, M4, M6, M8 in `kernel::sort`.
#[test]
fn top_n_ids_inline_strings_gather_n2_begin_failure_and_error_row() {
    use crate::kernel::sort::driver::{Bar, Driver, Growth};
    use crate::kernel::sort::entry::Fixed;

    let tas = TestAllocatorState::new();

    // 1) H2: Top-N with `row_key < 64` (INT key, offset 32), `row_key == 64` (LONG key),
    //    `row_key == 96` (LONG + INT key straddling lane 1 and lane 2), and Variable (`VARCHAR`).
    let n = 600usize;
    let ints: Vec<Option<Vec<u8>>> = (0..n)
        .map(|i| Some((((i * 17) % 13) as i32).to_le_bytes().to_vec()))
        .collect();
    let longs: Vec<i64> = (0..n).map(|i| ((i * 23) % 19) as i64).collect();
    let strings: Vec<Option<Vec<u8>>> = (0..n)
        .map(|i| Some(format!("k{:02}", (i * 11) % 7).into_bytes()))
        .collect();
    let ids_vals: Vec<Option<Vec<u8>>> = (0..n)
        .map(|i| Some(((n - i) as u64 * 3).to_le_bytes().to_vec()))
        .collect();
    let ids_col = Column::fixed(SqlType::LONG, &ids_vals);
    let ids_desc = ids_col.desc();

    let key_sets: Vec<Vec<KeyDesc>> = vec![
        vec![KeyDesc {
            column: 0,
            ty: SqlType::INT.code(),
            ..KeyDesc::default()
        }],
        vec![KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            ..KeyDesc::default()
        }],
        vec![
            KeyDesc {
                column: 1,
                ty: SqlType::LONG.code(),
                ..KeyDesc::default()
            },
            KeyDesc {
                column: 0,
                ty: SqlType::INT.code(),
                ..KeyDesc::default()
            },
        ],
        vec![KeyDesc {
            column: 2,
            ty: SqlType::VARCHAR.code(),
            ..KeyDesc::default()
        }],
    ];
    let int_col = Column::fixed(SqlType::INT, &ints);
    let long_bytes: Vec<Option<Vec<u8>>> = longs
        .iter()
        .map(|v| Some(v.to_le_bytes().to_vec()))
        .collect();
    let long_col = Column::fixed(SqlType::LONG, &long_bytes);
    let str_col = Column::varchar(&strings);
    let cols = [int_col.desc(), long_col.desc(), str_col.desc()];

    for descs in &key_sets {
        for is_first in [true, false] {
            let keys = SortKeys::new(tas.allocator(), descs, true).unwrap();
            let limit = Limit { rows: 15, is_first, is_presorted: false };
            let mut limited = Sort::new(tas.allocator(), &keys, 1, limit, 0).unwrap();
            let mut full = Sort::new(tas.allocator(), &keys, 1, Limit::NONE, 0).unwrap();
            for from in (0..n).step_by(64) {
                let rows = (n - from).min(64);
                let input = Input {
                    columns: &cols,
                    batch_rows: n,
                    from,
                    rows,
                    ordinals: None,
                    ids: Some(&ids_desc),
                    id_base: 0,
                };
                // SAFETY: columns and ids stay live.
                unsafe {
                    limited.push(&keys, 0, &input, Refs::Rows(0)).unwrap();
                    full.push(&keys, 0, &input, Refs::Rows(0)).unwrap();
                    if limited.row_count() >= 30 {
                        limited.compact(&keys, 0, None).unwrap();
                    }
                }
            }
            unsafe { limited.compact(&keys, 0, None) }.unwrap();
            let got = finish(&mut limited, &keys, 0..15, 1, Output::Longs);
            let range = if is_first { 0..15 } else { n - 15..n };
            let expected = finish(&mut full, &keys, range, 1, Output::Longs);
            assert_eq!(
                got, expected,
                "Top-N mismatch for {descs:?} is_first={is_first}"
            );
        }
    }

    // 2) H3: Inline <= 14B strings allocate zero tail bytes in Variable::assemble.
    let inline_keys = SortKeys::new(
        tas.allocator(),
        &[KeyDesc {
            column: 0,
            ty: SqlType::VARCHAR.code(),
            ..KeyDesc::default()
        }],
        false,
    )
    .unwrap();
    let short_vals: Vec<Option<Vec<u8>>> = (0..512)
        .map(|i| match i % 5 {
            0 => None,
            1 => Some(vec![]),
            _ => Some(format!("s{:010}", (i * 29) % 512).into_bytes()),
        })
        .collect();
    let short_col = Column::varchar(&short_vals);
    let short_desc = short_col.desc();
    let mut sort = Sort::new(tas.allocator(), &inline_keys, 1, Limit::NONE, 0).unwrap();
    let inp = Input {
        columns: std::slice::from_ref(&short_desc),
        batch_rows: short_vals.len(),
        from: 0,
        rows: short_vals.len(),
        ordinals: None,
        ids: None,
        id_base: 0,
    };
    // SAFETY: short_desc stays live.
    unsafe { sort.push(&inline_keys, 0, &inp, Refs::Rows(0)) }.unwrap();
    let got = finish(
        &mut sort,
        &inline_keys,
        0..short_vals.len(),
        1,
        Output::Longs,
    );
    let mut expected: Vec<usize> = (0..short_vals.len()).collect();
    expected.sort_by(|&a, &b| short_vals[a].cmp(&short_vals[b]).then(a.cmp(&b)));
    assert_eq!(
        got,
        expected.into_iter().map(|i| i as u64).collect::<Vec<_>>()
    );
    drop((sort, inline_keys));

    // 3) H6: Driver::compact on all-duplicate `(key, row)` entries never violates Ord contract.
    let k1 = SortKeys::new(
        tas.allocator(),
        &[KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            ..KeyDesc::default()
        }],
        false,
    )
    .unwrap();
    let same_longs: Vec<Option<Vec<u8>>> = vec![Some(77i64.to_le_bytes().to_vec()); 64];
    let same_col = Column::fixed(SqlType::LONG, &same_longs);
    let same_desc = same_col.desc();
    let same_inp = Input {
        columns: std::slice::from_ref(&same_desc),
        batch_rows: 64,
        from: 0,
        rows: 64,
        ordinals: None,
        ids: None,
        id_base: 0,
    };
    for is_first in [true, false] {
        let limit = Limit { rows: 8, is_first, is_presorted: false };
        let open_bar = Bar::new(&Limit::NONE);
        let bar = Bar::new(&limit);
        let growth = Growth { expected_rows: 0, rooms: 0 };
        let mut drv = Driver::<Fixed<1>>::new(tas.allocator(), Tier::detect());
        // Push identical `(key, row)` by reusing `Refs::Accepted(0)` twice.
        // SAFETY: same_desc stays live.
        unsafe {
            drv.push(
                &k1,
                &Limit::NONE,
                &open_bar,
                &same_inp,
                Refs::Accepted(0),
                growth,
            )
            .unwrap();
            drv.push(
                &k1,
                &Limit::NONE,
                &open_bar,
                &same_inp,
                Refs::Accepted(0),
                growth,
            )
            .unwrap();
        }
        drv.compact(&k1, &limit, &bar).unwrap();
        assert_eq!(drv.row_count(), 8);
    }

    // 4) M1: Vectorized `Fixed<2>` gather across lengths 0..=256 (aligned + unaligned tails).
    let k2 = SortKeys::new(
        tas.allocator(),
        &[
            KeyDesc {
                column: 0,
                ty: SqlType::LONG.code(),
                ..KeyDesc::default()
            },
            KeyDesc {
                column: 1,
                ty: SqlType::LONG.code(),
                ..KeyDesc::default()
            },
        ],
        false,
    )
    .unwrap();
    let l0: Vec<i64> = (0..260).map(|i| (i * 31) % 17).collect();
    let l1: Vec<i64> = (0..260).map(|i| 260 - i).collect();
    let q_n2 = Query::new(
        vec![
            Key::longs(&l0, Order::default()),
            Key::longs(&l1, Order::default()),
        ],
        260,
    );
    let c_n2 = q_n2.columns();
    for len in [0usize, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 255, 256] {
        let mut sort = Sort::new(tas.allocator(), &k2, 1, Limit::NONE, 0).unwrap();
        let inp = Input {
            columns: &c_n2,
            batch_rows: 260,
            from: 0,
            rows: len,
            ordinals: None,
            ids: None,
            id_base: 0,
        };
        // SAFETY: columns stay live.
        unsafe { sort.push(&k2, 0, &inp, Refs::Rows(100)) }.unwrap();
        let got = finish(&mut sort, &k2, 0..len, 1, Output::Longs);
        let mut expected: Vec<usize> = (0..len).collect();
        expected.sort_by_key(|&i| (l0[i], l1[i], i));
        assert_eq!(
            got,
            expected
                .into_iter()
                .map(|i| 100 + i as u64)
                .collect::<Vec<_>>(),
            "Fixed<2> gather len {len}"
        );
    }

    // 5) M4: `Sort::begin()` releases `spare_tails` retained after Top-N `Variable` compaction.
    let long_vals: Vec<Option<Vec<u8>>> = (0..256)
        .map(|i| Some(format!("long-tail-payload-{i:04}-{}", "x".repeat(512)).into_bytes()))
        .collect();
    let long_str_col = Column::varchar(&long_vals);
    let long_str_desc = long_str_col.desc();
    let var_keys = SortKeys::new(
        tas.allocator(),
        &[KeyDesc {
            column: 0,
            ty: SqlType::VARCHAR.code(),
            ..KeyDesc::default()
        }],
        false,
    )
    .unwrap();
    let var_limit = Limit { rows: 4, is_first: true, is_presorted: false };
    let mut var_sort = Sort::new(tas.allocator(), &var_keys, 1, var_limit, 0).unwrap();
    let var_inp = Input {
        columns: std::slice::from_ref(&long_str_desc),
        batch_rows: long_vals.len(),
        from: 0,
        rows: long_vals.len(),
        ordinals: None,
        ids: None,
        id_base: 0,
    };
    // SAFETY: long_str_desc stays live.
    unsafe {
        var_sort
            .push(&var_keys, 0, &var_inp, Refs::Rows(0))
            .unwrap();
        var_sort.compact(&var_keys, 0, None).unwrap();
    }
    let before_begin_rss = tas.rss_mem_used();
    let _ = var_sort
        .begin(&var_keys, 0..4, 1, Output::Anywhere)
        .unwrap();
    let after_begin_rss = tas.rss_mem_used();
    assert!(
        after_begin_rss < before_begin_rss,
        "expected spare_tails release in Sort::begin: before={before_begin_rss}, after={after_begin_rss}"
    );
    var_sort.finish().unwrap();
    drop((var_sort, var_keys));

    // 6) M6: OOM in `Sort::begin` leaves `step != Step::Done` so `finish`/`read` fail cleanly.
    let oom_tas = TestAllocatorState::new().with_memory_tracker();
    oom_tas.set_tracker_limit(1 << 24);
    let k_oom = SortKeys::new(
        oom_tas.allocator(),
        &[KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            ..KeyDesc::default()
        }],
        false,
    )
    .unwrap();
    let big_vals: Vec<i64> = (0..5_000).rev().collect();
    let q_oom = Query::new(
        vec![Key::longs(&big_vals, Order::default())],
        big_vals.len(),
    );
    let c_oom = q_oom.columns();
    let mut s_oom = Sort::new(oom_tas.allocator(), &k_oom, 1, Limit::NONE, 0).unwrap();
    let inp_oom = Input {
        columns: &c_oom,
        batch_rows: big_vals.len(),
        from: 0,
        rows: big_vals.len(),
        ordinals: None,
        ids: None,
        id_base: 0,
    };
    // SAFETY: columns stay live.
    unsafe { s_oom.push(&k_oom, 0, &inp_oom, Refs::Rows(0)) }.unwrap();
    oom_tas.set_tracker_limit(oom_tas.rss_mem_used());
    let err = s_oom
        .begin(&k_oom, 0..big_vals.len(), 1, Output::WithKeys)
        .unwrap_err();
    assert!(err.is_out_of_memory(), "{}", err.message());
    oom_tas.set_tracker_limit(1 << 24);
    assert!(
        s_oom.finish().is_err(),
        "finish must fail after failed begin"
    );
    let mut buf = [0u64; 4];
    assert!(
        s_oom.read(0, &mut buf).is_err(),
        "read must fail after failed begin"
    );
    drop((s_oom, k_oom));
    assert_eq!(oom_tas.rss_mem_used(), 0);

    // 7) M8a: `check_read` rejects inverted ranges (`5..2`) without panicking.
    let mut s_inv = Sort::new(tas.allocator(), &k1, 1, Limit::NONE, 0).unwrap();
    // SAFETY: same_desc stays live.
    unsafe { s_inv.push(&k1, 0, &same_inp, Refs::Rows(0)) }.unwrap();
    s_inv.order(&k1, 0..10, Output::WithKeys).unwrap();
    let mut vec_out = OwnedVector::new(8, tas.allocator());
    assert!(s_inv
        .read_key(
            &k1,
            0,
            Range { start: 5, end: 2 },
            Tier::detect(),
            &mut vec_out
        )
        .is_err());
    drop((vec_out, s_inv));

    // 8) M8b: `Driver::push` reports batch-relative `failure.row` across STEP_ROWS=256 boundary.
    let batch_len = 512usize;
    let err_vals: Vec<i64> = (0..batch_len as i64).collect();
    let q_err = Query::new(vec![Key::longs(&err_vals, Order::default())], batch_len);
    let k_err = q_err.sort_keys(&tas.allocator());
    let mut c_err = q_err.columns();
    let cell_err = CellError {
        row: 300,
        kind: ErrorKind::DivisionByZero as u16,
        a: 99,
        ..CellError::default()
    };
    c_err[0].errors = &raw const cell_err as u64;
    c_err[0].error_count = 1;
    let s_err = Sort::new(tas.allocator(), &k_err, 1, Limit::NONE, 0).unwrap();
    let inp_err = Input {
        columns: &c_err,
        batch_rows: batch_len,
        from: 0,
        rows: batch_len,
        ordinals: None,
        ids: None,
        id_base: 0,
    };
    // SAFETY: columns and error stay live across push.
    let pushed = unsafe { *s_err.push(&k_err, 0, &inp_err, Refs::Rows(0)).unwrap() };
    assert_ne!(pushed.error, 0);
    // SAFETY: error pointer stays valid until next push.
    let reported = unsafe { *(pushed.error as *const CellError) };
    assert_eq!(
        reported.row, 300,
        "expected batch-relative row 300, got {}",
        reported.row
    );
    assert_eq!(reported.a, 99);

    drop((s_err, k_err, k2, k1));
    assert_eq!(tas.rss_mem_used(), 0);
}
