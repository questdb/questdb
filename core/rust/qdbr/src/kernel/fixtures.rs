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

//! What the tests of the kernels share: rows as plain values, batches of them in every
//! layout a kernel may be handed, and a limit on the memory of the query that every
//! allocation meets once.

use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{CellError, ErrorKind};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::symbols::{Symbols, SymbolsDesc, FLAG_UNIQUE};
use crate::kernel::expr::tests::layouts::{utf16, Column};
use crate::kernel::expr::types::{null_bytes, tag, SqlType};
use crate::kernel::expr::view::View;
use crate::kernel::hash::{fold_word, COLUMNS_SEED};
use crate::kernel::row_store::{ColumnReader, RowBatch};
use crate::kernel::simd::Tier;
use crate::kernel::symbol_map::files::Index;
use crate::kernel::symbol_map::SymbolMapDesc;
use crate::kernel::BATCH_ROWS;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::RngExt;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Mutex;

/// Memory for a text between two pages that no one may read.
#[cfg(unix)]
pub struct Guarded {
    pages: *mut u8,
    page: usize,
}

#[cfg(unix)]
impl Guarded {
    pub fn new() -> Self {
        // SAFETY: new pages, of which the one in the middle may be read and written.
        unsafe {
            let page = libc::sysconf(libc::_SC_PAGESIZE) as usize;
            let flags = libc::MAP_PRIVATE | libc::MAP_ANON;
            let none = std::ptr::null_mut();
            let pages = libc::mmap(none, 3 * page, libc::PROT_NONE, flags, -1, 0);
            assert_ne!(pages, libc::MAP_FAILED);
            let access = libc::PROT_READ | libc::PROT_WRITE;
            assert_eq!(libc::mprotect(pages.add(page), page, access), 0);
            Self { pages: pages.cast(), page }
        }
    }

    /// `text` at the start of the page, and at its end.
    pub fn copies(&mut self, text: &[u8]) -> [&[u8]; 2] {
        assert!(text.len() * 2 <= self.page);
        [0, self.page - text.len()].map(|at| {
            // SAFETY: the page has room for both, and nothing else writes to it.
            unsafe {
                let to = self.pages.add(self.page + at);
                std::ptr::copy_nonoverlapping(text.as_ptr(), to, text.len());
                std::slice::from_raw_parts(to, text.len())
            }
        })
    }
}

#[cfg(unix)]
impl Drop for Guarded {
    fn drop(&mut self) {
        // SAFETY: the pages of `new`.
        unsafe { libc::munmap(self.pages.cast(), 3 * self.page) };
    }
}

/// The bytes of a value; NULL is `None` for a type whose values vary in size and for a
/// SYMBOL, whose bytes are its text, and the NULL value of any other type.
pub type Cell = Option<Vec<u8>>;
pub type Row = Vec<Cell>;

pub fn null_of(ty: SqlType) -> Cell {
    if ty.is_variable() || ty == SqlType::SYMBOL {
        None
    } else {
        Some(null_bytes(ty).unwrap()[..ty.fixed_width().unwrap()].to_vec())
    }
}

/// Whether SQL takes the value for NULL.
pub fn is_null(ty: SqlType, cell: &Cell) -> bool {
    match (ty.tag(), cell) {
        (_, None) => true,
        (tag::BOOLEAN | tag::BYTE | tag::SHORT, _) => false,
        (tag::DOUBLE, Some(bytes)) => f64::from_le_bytes(bytes[..].try_into().unwrap()).is_nan(),
        (tag::FLOAT, Some(bytes)) => f32::from_le_bytes(bytes[..].try_into().unwrap()).is_nan(),
        _ => *cell == null_of(ty),
    }
}

pub fn long(value: i64) -> Cell {
    Some(value.to_le_bytes().to_vec())
}

pub const FAILED: [u8; 3] = [0xFA, 0x11, 0xED];

/// What the tests write for a cell with the error of the position: the position and the
/// data of the error follow the mark.
pub fn failed(position: i32) -> Cell {
    let mut bytes = FAILED.to_vec();
    bytes.extend(position.to_le_bytes());
    bytes.extend(error_data(position).to_le_bytes());
    Some(bytes)
}

pub fn error_data(position: i32) -> u64 {
    position as u64 * 0x0101_0101
}

pub fn is_failed(cell: &Cell) -> bool {
    cell.as_ref()
        .is_some_and(|bytes| bytes.len() == 15 && bytes.starts_with(&FAILED))
}

pub fn is_failed_row(row: &Row, columns: impl IntoIterator<Item = u32>) -> bool {
    let mut columns = columns.into_iter();
    columns.any(|column| is_failed(&row[column as usize]))
}

/// The value `n` of a type: NULL is 0, then the values a comparison may get wrong.
pub fn value(ty: SqlType, n: u64, is_sparse: bool) -> Cell {
    if n == 0 {
        return null_of(ty);
    }
    let text = |n: u64| match n {
        1 => String::new(),
        2 => "a".to_string(),
        3 => "abcd".to_string(),
        4 => "abce".to_string(),
        5 => "abcde".to_string(),
        6 => "abcdf".to_string(),
        7 => "\u{e9}\u{4e2d}\u{1f600}".to_string(),
        _ if n.is_multiple_of(3) => format!("a text that shares its start with others {n}"),
        _ => format!("t{n}"),
    };
    match ty.tag() {
        tag::VARCHAR => return Some(text(n).into_bytes()),
        tag::STRING | tag::SYMBOL => return Some(utf16(&text(n))),
        tag::BINARY => return Some(n.to_le_bytes()[..(n % 9) as usize].to_vec()),
        tag::ARRAY => {
            let count = (n % 5) as usize;
            let mut bytes = Vec::with_capacity(8 + count * 8);
            bytes.extend((count as u32).to_le_bytes());
            bytes.extend(0u32.to_le_bytes());
            for i in 0..count {
                bytes.extend(((n + i as u64) as f64).to_le_bytes());
            }
            return Some(bytes);
        }
        tag::FLOAT | tag::DOUBLE => {
            let value = match n {
                1 => 0.0,
                2 => -0.0,
                3 => f64::INFINITY,
                4 => f64::from_bits(0x7ff8_0000_0000_0001),
                _ => n as f64 / 4.0,
            };
            return Some(match ty.tag() {
                tag::FLOAT => (value as f32).to_le_bytes().to_vec(),
                _ => value.to_le_bytes().to_vec(),
            });
        }
        _ => {}
    }
    let width = ty.fixed_width().unwrap();
    let spread = if is_sparse {
        n.wrapping_mul(0x9E37_79B9_7F4A_7C15)
    } else {
        // around zero
        (n / 2) as i64 as u64 ^ (n % 2).wrapping_neg()
    };
    let mut bytes = Vec::new();
    for word in 0..4u64 {
        // words of a wide value that agree but for one
        let word = if n % 4 == word { spread } else { 7 };
        bytes.extend((if width > 8 { word } else { spread }).to_le_bytes());
    }
    bytes.truncate(width);
    if ty == SqlType::BOOLEAN {
        bytes[0] &= 1;
    }
    Some(bytes)
}

/// The distinct texts of a SYMBOL column, and the keys an input gives them.
pub struct Dictionary {
    texts: Vec<Vec<u8>>,
    keys: HashMap<Vec<u8>, i32>,
    offsets: Vec<i64>,
    values: Vec<u8>,
    pub desc: Box<SymbolsDesc>,
    index: Index,
}

impl Dictionary {
    pub fn new(texts: Vec<Vec<u8>>, id: i64) -> Self {
        let mut dictionary = Self {
            keys: HashMap::new(),
            offsets: vec![],
            values: vec![],
            desc: Box::default(),
            index: Index::new(texts.iter().map(Vec::as_slice), id as u64),
            texts,
        };
        for (key, text) in dictionary.texts.iter().enumerate() {
            dictionary.keys.insert(text.clone(), key as i32);
            dictionary.offsets.push(dictionary.values.len() as i64);
            let len = text.len() as i32 / 2;
            dictionary.values.extend(len.to_le_bytes());
            dictionary.values.extend(text);
        }
        *dictionary.desc = SymbolsDesc {
            offsets: dictionary.offsets.as_ptr() as u64,
            values: dictionary.values.as_ptr() as u64,
            values_size: dictionary.values.len() as u64,
            id,
            generation: 0,
            count: dictionary.offsets.len() as i32,
            flags: FLAG_UNIQUE,
            ..SymbolsDesc::default()
        };
        dictionary
    }

    pub fn address(&self) -> u64 {
        &raw const *self.desc as u64
    }

    /// The dictionary as the symbol map of a table.
    pub fn map(&self) -> SymbolMapDesc {
        self.index.desc(self.address())
    }

    pub fn key(&self, text: &[u8]) -> Option<i32> {
        self.keys.get(text).copied()
    }
}

/// The LONG with which a key of `other` and that LONG has the hash of the key `(a, b)`.
pub fn colliding(a: u64, b: u64, other: u64) -> u64 {
    b ^ fold_word(COLUMNS_SEED, a) ^ fold_word(COLUMNS_SEED, other)
}

/// Every type of a key.
pub fn types() -> Vec<SqlType> {
    use SqlType as T;
    vec![
        T::BOOLEAN,
        T::BYTE,
        T::SHORT,
        T::CHAR,
        T::INT,
        T::LONG,
        T::DATE,
        T::TIMESTAMP_MICRO,
        T::FLOAT,
        T::DOUBLE,
        T::STRING,
        T::VARCHAR,
        T::BINARY,
        T::SYMBOL,
        T::LONG256,
        T::UUID,
        T::LONG128,
        T::IPV4,
        T::geohash(5),
        T::geohash(12),
        T::geohash(25),
        T::geohash(40),
        T::decimal(2, 0),
        T::decimal(4, 1),
        T::decimal(9, 2),
        T::decimal(18, 3),
        T::decimal(38, 4),
        T::decimal(76, 5),
    ]
}

/// The rows of an input.
pub struct Relation {
    pub types: Vec<SqlType>,
    pub rows: Vec<Row>,
    pub dictionaries: Vec<Option<Dictionary>>,
}

impl Relation {
    /// `id` tells the dictionaries of the input from those of another.
    pub fn new(types: Vec<SqlType>, rows: Vec<Row>, id: i64, rng: &mut StdRng) -> Self {
        let mut dictionaries = vec![];
        for (at, &ty) in types.iter().enumerate() {
            dictionaries.push((ty == SqlType::SYMBOL).then(|| {
                let mut texts: Vec<_> = rows.iter().filter_map(|row| row[at].clone()).collect();
                texts.push(utf16("no row has it"));
                texts.sort();
                texts.dedup();
                for i in (1..texts.len()).rev() {
                    texts.swap(i, rng.random_range(0..=i));
                }
                Dictionary::new(texts, id * 100 + at as i64)
            }));
        }
        Self { types, rows, dictionaries }
    }

    /// A relation with some of the rows, whose dictionaries have the `id`.
    pub fn part(&self, id: i64, rng: &mut StdRng) -> Self {
        let rows = self.rows.iter().filter(|_| rng.random());
        let rows = rows.cloned().collect();
        Self::new(self.types.clone(), rows, id, rng)
    }

    /// The symbol map of a column, that of none for one of another type.
    pub fn symbol_map(&self, column: u32) -> SymbolMapDesc {
        let dictionary = self.dictionaries[column as usize].as_ref();
        dictionary.map_or(SymbolMapDesc::default(), Dictionary::map)
    }

    pub fn symbols(&self) -> Vec<u64> {
        let address = |dictionary: &Option<Dictionary>| {
            dictionary
                .as_ref()
                .map_or(0, |dictionary| dictionary.address())
        };
        self.dictionaries.iter().map(address).collect()
    }

    /// The rows `rows` of the relation as a batch, in layouts that `rng` picks.
    pub fn batch(&self, rows: &[Row], rng: &mut StdRng) -> Batch {
        let mut batch = Batch {
            memory: vec![],
            indexes: vec![],
            errors: vec![],
            descs: vec![],
        };
        for (at, &ty) in self.types.iter().enumerate() {
            let mut cells: Vec<Cell> = rows.iter().map(|row| row[at].clone()).collect();
            let is_constant = cells.windows(2).all(|pair| pair[0] == pair[1]);
            let way = rng.random_range(0..6);
            if way == 0 && cells.iter().all(|cell| *cell == null_of(ty)) {
                batch
                    .descs
                    .push(ColumnDesc { ty: ty.code(), ..ColumnDesc::default() });
                continue;
            }
            let (mut start, mut step) = (0, 1);
            if way == 1 && is_constant {
                cells.truncate(1);
                step = 0;
            } else if way == 2 {
                cells.reverse();
                (start, step) = ((rows.len() as i32 - 1).max(0), -1);
            }
            let is_indexed = way > 3;
            let mut index: Vec<i32> = vec![];
            if is_indexed && !rows.is_empty() {
                // physical rows in another order, among one that the batch does not have
                cells.push(null_of(ty));
                for i in (1..cells.len()).rev() {
                    let j = rng.random_range(0..=i);
                    cells.swap(i, j);
                }
                // where each value went
                let mut places: HashMap<&Cell, i32> = HashMap::new();
                for (place, cell) in cells.iter().enumerate() {
                    places.insert(cell, place as i32);
                }
                index = rows.iter().map(|row| places[&row[at]]).collect();
            }
            let dictionary = self.dictionaries[at].as_ref();
            let column = column_of(ty, &cells, dictionary, rng);
            let mut desc = column.desc();
            (desc.identity_start, desc.identity_step) = (start, step);
            let mut records = vec![];
            let mut data = vec![];
            for (row, cell) in cells.iter().enumerate().filter(|(_, cell)| is_failed(cell)) {
                let bytes = cell.as_ref().unwrap();
                let position = i32::from_le_bytes(bytes[3..7].try_into().unwrap());
                data.push(error_data(position));
                records.push(CellError { row: row as u32, ..cell_error(position) });
            }
            for (error, data) in records.iter_mut().zip(&data) {
                (error.data, error.data_size) = (&raw const *data as u64, 8);
            }
            (desc.errors, desc.error_count) = (records.as_ptr() as u64, records.len() as u64);
            batch.errors.push((records, data));
            if is_indexed && !rows.is_empty() {
                batch.indexes.push(index);
                desc.index = batch.indexes.last().unwrap().as_ptr() as u64;
            }
            desc.symbols = dictionary.map_or(0, |dictionary| dictionary.address());
            batch.memory.push(column);
            batch.descs.push(desc);
        }
        batch
    }
}

pub fn column_of(
    ty: SqlType,
    cells: &[Cell],
    dictionary: Option<&Dictionary>,
    rng: &mut StdRng,
) -> Column {
    let filled = |cell: &Cell| {
        if is_failed(cell) {
            null_of(ty)
        } else {
            cell.clone()
        }
    };
    let cells: &[Cell] = &cells.iter().map(filled).collect::<Vec<_>>();
    match ty.tag() {
        tag::VARCHAR if rng.random() => Column::slices(cells),
        tag::VARCHAR => Column::varchar(cells),
        tag::STRING => Column::strings(cells),
        tag::BINARY => Column::binary(cells),
        tag::ARRAY => Column::raw_arrays(cells, ty),
        tag::SYMBOL => {
            let keys = &dictionary.unwrap().keys;
            let key = |cell: &Cell| cell.as_ref().map_or(i32::MIN, |text| keys[text]);
            let keys: Vec<Cell> = cells
                .iter()
                .map(|cell| Some(key(cell).to_le_bytes().to_vec()))
                .collect();
            Column::fixed(ty, &keys)
        }
        _ => Column::fixed(ty, cells),
    }
}

/// A batch and its memory.
pub struct Batch {
    pub memory: Vec<Column>,
    pub indexes: Vec<Vec<i32>>,
    /// The errors of a column, and their data.
    pub errors: Vec<(Vec<CellError>, Vec<u64>)>,
    pub descs: Vec<ColumnDesc>,
}

impl Batch {
    /// Adds the column with which the caller of an operator names the rows of `rows`: a LONG
    /// that has no values, only the row that each row of the batch maps onto. An operator
    /// that neither compares nor computes with the column passes it on.
    pub fn add_row_ids(&mut self, rows: Range<usize>, rng: &mut StdRng) {
        let mut desc = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            identity_start: rows.start as i32,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        if rng.random() && !rows.is_empty() {
            self.indexes.push(rows.map(|row| row as i32).collect());
            desc.index = self.indexes.last().unwrap().as_ptr() as u64;
        }
        self.descs.push(desc);
    }

    /// [`Batch::end`] but for the texts of the columns that `lasting` flags, which it returns.
    pub fn end_but(mut self, lasting: &[u8]) -> Vec<Column> {
        // a column that is absent has no memory
        let columns = self.descs.iter().zip(lasting);
        let columns = columns.filter(|(desc, _)| desc.layout != layout::ABSENT);
        let mut is_lasting = columns.map(|(_, &flag)| flag > 0);
        let memory = self.memory.drain(..);
        let (kept, ended) = memory.partition(|_| is_lasting.next() == Some(true));
        self.memory = ended;
        self.end();
        kept
    }

    /// Overwrites the memory, as the next batch of a driver does.
    pub fn end(mut self) {
        for column in self.memory.iter_mut() {
            column.data.fill(0xEE);
            column.aux.fill(0xEEEE_EEEE_EEEE_EEEE);
        }
        self.indexes.iter_mut().for_each(|index| index.fill(-1));
        for (records, data) in self.errors.iter_mut() {
            records.fill(CellError { row: u32::MAX, ..CellError::default() });
            data.fill(0);
        }
    }
}

/// The rows of a batch that `descs` describes. The values of a column of
/// [`Batch::add_row_ids`] are the rows it names.
pub fn read(descs: &[ColumnDesc], rows: usize) -> Vec<Row> {
    let tas = TestAllocatorState::new();
    let mut result = vec![vec![]; rows];
    for (at, desc) in descs.iter().enumerate() {
        let ty = SqlType::of(desc.ty);
        if (desc.layout, desc.data) == (layout::FIXED, 0) {
            for (row, cells) in result.iter_mut().enumerate() {
                let id = match desc.index {
                    0 => desc.identity_start + desc.identity_step * row as i32,
                    // SAFETY: the output is that of the last call.
                    index => unsafe { *(index as *const i32).add(row) },
                };
                cells.push(long(id as i64));
            }
            continue;
        }
        let mut reader = ColumnReader::new(ty, &tas.allocator()).unwrap();
        // SAFETY: the output is that of the last call.
        unsafe { reader.read(desc, at as u32, rows, Tier::detect()) }.unwrap();
        let vector = reader.vector();
        for (row, cells) in result.iter_mut().enumerate() {
            cells.push(if ty.is_variable() {
                let view = vector.values::<View>().unwrap()[row];
                // SAFETY: as above.
                (!view.is_null()).then(|| unsafe { view.bytes(ty) }.to_vec())
            } else if ty == SqlType::SYMBOL {
                let key = vector.values::<i32>().unwrap()[row];
                let symbols = unsafe { Symbols::at(desc.symbols) }.unwrap();
                // SAFETY: as above.
                (key != i32::MIN).then(|| unsafe {
                    symbols
                        .unwrap()
                        .text(key)
                        .unwrap()
                        .bytes(SqlType::STRING)
                        .to_vec()
                })
            } else {
                let width = vector.width();
                Some(vector.bytes()[row * width..][..width].to_vec())
            });
        }
        for error in reader.errors() {
            // that of a total which overflows has its own data
            let is_own = error.kind == ErrorKind::Message as u16;
            assert!(is_own || error.kind == cell_error(0).kind);
            // SAFETY: as above.
            let data = unsafe { error.data() };
            assert!(is_own || data == error_data(error.position).to_le_bytes());
            result[error.row as usize][at] = failed(error.position);
        }
    }
    result
}

/// The output of a driver, which writes two batches in turn: a test sees that one stays as
/// it is while the driver goes on.
pub struct Outputs {
    next: RowBatch,
    last: RowBatch,
    /// The dictionary of each column, unless the driver tells it.
    symbols: Vec<u64>,
    /// What the last one held.
    rows: Vec<Row>,
}

impl Outputs {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self::with_symbols(vec![], allocator)
    }

    /// The output of a driver that leaves the dictionaries of the columns to its caller.
    pub fn with_symbols(symbols: Vec<u64>, allocator: &QdbAllocator) -> Self {
        Self {
            next: RowBatch::new(allocator),
            last: RowBatch::new(allocator),
            symbols,
            rows: vec![],
        }
    }

    /// The batch for the next call.
    pub fn batch(&mut self) -> &mut RowBatch {
        &mut self.next
    }

    /// The rows that the last call wrote.
    pub fn take(&mut self) -> Vec<Row> {
        assert!(self.next.rows() <= BATCH_ROWS);
        self.check();
        self.rows = self.read(&self.next);
        std::mem::swap(&mut self.next, &mut self.last);
        self.rows.clone()
    }

    /// Ends the use of what the batches point at.
    pub fn end(&mut self) {
        self.check();
        self.rows.clear();
        self.last.clear();
        self.next.clear();
    }

    fn check(&self) {
        assert!(
            self.read(&self.last) == self.rows,
            "a batch changed after its driver went on"
        );
    }

    fn read(&self, batch: &RowBatch) -> Vec<Row> {
        let mut columns = batch.columns().to_vec();
        for (column, &symbols) in columns.iter_mut().zip(&self.symbols) {
            assert_eq!(column.symbols, 0);
            column.symbols = symbols;
        }
        read(&columns, batch.rows())
    }
}

pub fn cell_error(position: i32) -> CellError {
    CellError {
        kind: ErrorKind::InconvertibleChar as u16,
        position,
        ..CellError::default()
    }
}

/// Lets a thread of a test take what Java's threads pass each other by address.
pub struct Passed<T>(pub T);

// SAFETY: the kernels document which calls may overlap, and the tests keep to it.
unsafe impl<T> Send for Passed<T> {}

/// Expects that `renew` frees as many bytes as it gets, or all that it can, and at most a list
/// more, of which the largest takes 2 KiB. A grouping also drops the list of its tables when it
/// ran no execution.
pub fn assert_frees_the_excess(tas: &TestAllocatorState, mut renew: impl FnMut(usize)) {
    for excess in [1, 1_000] {
        let before = tas.rss_mem_used();
        renew(excess);
        let left = tas.rss_mem_used();
        let freed = before - left;
        assert!(freed <= excess + (2 << 10) + 64, "{freed} of {excess}");
        if freed < excess {
            renew(usize::MAX);
            assert_eq!(tas.rss_mem_used(), left, "{freed} of {excess}");
        }
    }
    renew(usize::MAX);
}

/// What the objects of an execution free before the next one: nothing, something, or all.
pub fn random_excess(rng: &mut StdRng) -> usize {
    [0, rng.random_range(0..100_000), usize::MAX][rng.random_range(0..3)]
}

/// Runs `body` for each driver, in threads of their own or one after another.
pub fn for_each_driver<T>(
    drivers: Vec<T>,
    has_threads: bool,
    body: impl Fn(usize, T) -> KernelResult<()> + Sync,
) -> KernelResult<()> {
    if !has_threads {
        for (at, driver) in drivers.into_iter().enumerate() {
            body(at, driver)?;
        }
        return Ok(());
    }
    let body = &Passed(&body);
    std::thread::scope(|scope| {
        let mut threads = vec![];
        for (at, driver) in drivers.into_iter().enumerate() {
            let driver = Passed(driver);
            threads.push(scope.spawn(move || {
                let (driver, body) = (driver, body);
                (body.0)(at, driver.0).map_err(Passed)
            }));
        }
        let results: Vec<_> = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect();
        results
            .into_iter()
            .try_for_each(|result| result.map_err(|error| error.0))
    })
}

/// Runs the rounds of a merge until there is no other one: the tasks of each in random order,
/// with any of `drivers`. Returns the number of tasks of each round.
pub fn run_rounds<D>(
    drivers: &mut [D],
    has_threads: bool,
    rng: &mut StdRng,
    mut next_round: impl FnMut() -> KernelResult<usize>,
    run: impl Fn(&mut D, usize) -> KernelResult<()> + Sync,
) -> KernelResult<Vec<usize>> {
    let mut rounds = vec![];
    loop {
        let mut order: Vec<usize> = (0..next_round()?).collect();
        if order.is_empty() {
            return Ok(rounds);
        }
        rounds.push(order.len());
        order.shuffle(rng);
        if has_threads {
            let queue = Mutex::new(order);
            for_each_driver(drivers.iter_mut().collect(), true, |_, driver| loop {
                let Some(task) = queue.lock().unwrap().pop() else {
                    return Ok(());
                };
                run(driver, task)?;
            })?;
        } else {
            let count = drivers.len();
            for (at, task) in order.into_iter().enumerate() {
                run(&mut drivers[at % count], task)?;
            }
        }
    }
}

/// `rows` cut into batches of random sizes.
pub fn cut(rows: usize, most: usize, rng: &mut StdRng) -> Vec<Range<usize>> {
    let mut batches = vec![];
    let mut first = 0;
    while first < rows {
        let most = if rng.random_range(0..4) == 0 {
            most.min(3)
        } else {
            most
        };
        let end = rows.min(first + rng.random_range(0..=most));
        batches.push(first..end);
        first = end;
    }
    batches
}

/// Runs `body` with a limit on the memory of the query that rises from one breach to the
/// next, so that every allocation which raises the peak fails once, and checks that
/// nothing is left behind.
pub fn breach_everywhere(mut body: impl FnMut(&TestAllocatorState) -> KernelResult<()>) {
    let mut limit = 1;
    let mut breaches = 0;
    loop {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let result = body(&tas);
        assert_eq!(
            tas.rss_mem_used(),
            0,
            "memory left behind at the limit {limit}"
        );
        let Err(error) = result else {
            break;
        };
        assert!(error.is_out_of_memory(), "{}", error.message());
        breaches += 1;
        // "... [..., limit={limit}, used={used}, size={size}, memoryTag={tag}]"
        let number_after = |start: &str| -> usize {
            let rest = error.message().split(start).nth(1).unwrap();
            let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
            digits.parse().unwrap()
        };
        let needed = number_after("used=") + number_after("size=");
        assert!(needed > limit, "{}", error.message());
        limit = needed;
    }
    println!("{breaches} breaches, {limit} bytes");
    assert!(breaches > 10);
}

/// What the tests of the entry points share.
#[cfg(feature = "jni-exports")]
pub mod calls {
    use super::{read, Row};
    use crate::kernel::boundary::{failure_message, slice_at};
    use crate::kernel::expr::input::ColumnDesc;
    use crate::kernel::row_store::RowBatchDesc;

    pub const NEEDS_INPUT: i64 = 0;
    pub const FAILED_CALL: i64 = i64::MIN;

    /// The rows of the batch that a call wrote, read as Java does.
    pub fn rows_of<T>(batch: *const T) -> Vec<Row> {
        // SAFETY: the address of a batch is that of its description, whose addresses hold
        // what their counts say.
        unsafe {
            let desc = &*batch.cast::<RowBatchDesc>();
            let columns = desc.columns as *const ColumnDesc;
            let columns = slice_at(columns, desc.column_count as usize, "column").unwrap();
            read(columns, desc.rows as usize)
        }
    }

    /// The address that a call returned.
    pub fn address<T>(result: i64) -> *mut T {
        assert_ne!(result, FAILED_CALL, "{}", failure_message());
        result as *mut T
    }
}
