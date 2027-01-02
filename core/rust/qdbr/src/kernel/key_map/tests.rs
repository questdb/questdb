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

//! The map against a `HashMap` of the same keys.

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::dictionary::{Dictionary, Interner};
use crate::kernel::error::tests::errors_made;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::tests::layouts::Column;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::view::View;
use crate::kernel::fixtures::*;
use crate::kernel::hash::{finish_columns, fold_word, hash_word, COLUMNS_SEED};
use crate::kernel::key_columns::{KeyPart, KeyReader, StoredKeys, SymbolKeys};
use crate::kernel::row_store::Field;
use crate::kernel::test_seed;
use crate::kernel::BATCH_ROWS;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::HashMap;
use std::ops::Range;

/// Canonicalizes `FLOAT` and `DOUBLE` key cells (`-0.0 -> +0.0`, all `NaN` bit patterns ->
/// canonical quiet `NaN`) to match `KeyReader` canonicalization.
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
        _ => cell.clone(),
    }
}

/// The keys of the map by their number, and the number of each.
#[derive(Default)]
struct Model {
    keys: Vec<Row>,
    numbers: HashMap<Row, u32>,
}

impl Model {
    fn number(&mut self, key: &Row) -> (u32, bool) {
        let next = self.keys.len() as u32;
        let number = *self.numbers.entry(key.clone()).or_insert(next);
        if number == next {
            self.keys.push(key.clone());
        }
        (number, number == next)
    }

    fn retain(&mut self, is_kept: &[bool]) {
        let keys = std::mem::take(self).keys;
        for (key, _) in keys.iter().zip(is_kept).filter(|(_, &is_kept)| is_kept) {
            self.number(key);
        }
    }
}

/// A map, the readers of its inputs, and what the map should hold.
struct Tested {
    parts: Vec<KeyPart>,
    shape: KeyShape,
    map: KeyMap,
    /// One for each input.
    readers: Vec<KeyReader>,
    interners: Vec<Option<Interner>>,
    model: Model,
}

impl Tested {
    fn new(parts: &[KeyPart], tas: &TestAllocatorState) -> KernelResult<Self> {
        let allocator = tas.allocator();
        let shape = KeyShape::new(parts, &allocator)?;
        let mut interners = vec![];
        for part in parts {
            let is_symbol = part.ty == SqlType::SYMBOL;
            let dictionary = is_symbol.then(|| Dictionary::new(&allocator)).transpose()?;
            interners.push(dictionary.map(Interner::new));
        }
        Ok(Self {
            map: KeyMap::new(&shape, Tier::detect(), &allocator)?,
            readers: vec![
                KeyReader::new(&shape, &allocator)?,
                KeyReader::new(&shape, &allocator)?,
            ],
            parts: parts.to_vec(),
            shape,
            interners,
            model: Model::default(),
        })
    }

    fn read(&mut self, input: usize, batch: &Batch, rows: usize) -> KernelResult<()> {
        let own: Vec<u32> = (0..self.parts.len() as u32).collect();
        let symbols = SymbolKeys::Interned(&mut self.interners);
        let reader = &mut self.readers[input];
        // SAFETY: the batch outlives the calls that use it.
        let failure = unsafe {
            reader.read(
                &self.shape,
                &batch.descs,
                &own,
                rows,
                symbols,
                Tier::detect(),
            )
        }?;
        assert!(failure.is_none());
        Ok(())
    }

    fn canonical_row(&self, key: &Row) -> Row {
        self.parts
            .iter()
            .zip(key)
            .map(|(part, cell)| canonical_float_cell(part.ty, cell))
            .collect()
    }

    fn equals_none(&self, key: &Row) -> bool {
        let mut parts = self.parts.iter().zip(key);
        parts.any(|(part, cell)| !part.is_null_equal && is_null(part.ty, cell))
    }

    /// Finds the keys of a batch by their codes, if it can. Returns whether the map knows them
    /// all. The codes of two inputs tell the same as long as no one translates their symbols.
    fn find_codes(
        &mut self,
        input: usize,
        batch: &Batch,
        numbers: &mut [u32],
    ) -> KernelResult<bool> {
        let own: Vec<u32> = (0..self.parts.len() as u32).collect();
        let codes = self.readers[input].codes();
        if !self.map.takes_codes() {
            codes.clear();
            return Ok(false);
        }
        let rows = numbers.len();
        // SAFETY: the batch is still there.
        let has_codes = unsafe { codes.read(&self.shape, &batch.descs, &own, rows) }?;
        assert_eq!(codes.has_rows(), has_codes && rows > 0);
        Ok(has_codes && self.map.find_codes(codes, numbers))
    }

    /// Learns the codes of the last batch, whose rows have the keys `numbers`.
    fn learn_codes(&mut self, input: usize, numbers: &[u32]) -> KernelResult<()> {
        let codes = self.readers[input].codes();
        if codes.has_rows() && self.map.learn_codes(codes, numbers)? {
            codes.take_long_texts();
        }
        Ok(())
    }

    /// Numbers `rows` of `relation` and checks the numbers and the rows with new keys.
    fn number(
        &mut self,
        input: usize,
        relation: &Relation,
        rows: &[Row],
        rng: &mut StdRng,
    ) -> KernelResult<()> {
        let batch = relation.batch(rows, rng);
        // a code of a symbol means nothing in the dictionary of the other input
        let has_symbols = self.parts.iter().any(|part| part.ty == SqlType::SYMBOL);
        if !has_symbols {
            let mut numbers = vec![7; rows.len()];
            if self.find_codes(input, &batch, &mut numbers)? {
                assert!(self.map.added().is_empty());
                let known = rows
                    .iter()
                    .map(|row| self.model.numbers[&self.canonical_row(row)]);
                assert_eq!(numbers, known.collect::<Vec<_>>());
            }
        }
        self.read(input, &batch, rows.len())?;
        let mut numbers = vec![7; rows.len()];
        // SAFETY: the batch is still there.
        unsafe { self.map.number(&mut self.readers[input], &mut numbers) }?;
        if !has_symbols {
            self.learn_codes(input, &numbers)?;
        }
        batch.end();
        let mut added = vec![];
        for (at, (row, &number)) in rows.iter().zip(&numbers).enumerate() {
            if self.equals_none(row) {
                assert_eq!(number, NO_NUMBER, "row {at} {row:?}");
                continue;
            }
            let canon = self.canonical_row(row);
            let (expected, is_new) = self.model.number(&canon);
            assert_eq!(number, expected, "row {at} {row:?}");
            added.extend(is_new.then_some(at as u32));
        }
        assert_eq!(self.map.added(), added);
        assert_eq!(self.map.len(), self.model.keys.len());
        Ok(())
    }

    /// Finds the numbers of `rows` of the first input, adds the keys of those of the second, and
    /// then those of the first that have no number, as threads do that share the map. Every key
    /// equals itself.
    fn number_missing(
        &mut self,
        inputs: &[Relation],
        rows: Range<usize>,
        rng: &mut StdRng,
    ) -> KernelResult<()> {
        let others = &inputs[1].rows[rows.clone()];
        let rows = &inputs[0].rows[rows];
        let batch = inputs[0].batch(rows, rng);
        self.read(0, &batch, rows.len())?;
        let mut numbers = vec![7; rows.len()];
        // SAFETY: the batch is still there, here and below.
        unsafe { self.map.find(&mut self.readers[0], &mut numbers) }?;
        self.number(1, &inputs[1], others, rng)?;
        unsafe { self.map.number_missing(&mut self.readers[0], &mut numbers) }?;
        batch.end();
        for (at, (row, &number)) in rows.iter().zip(&numbers).enumerate() {
            let canon = self.canonical_row(row);
            assert_eq!(number, self.model.number(&canon).0, "row {at} {row:?}");
        }
        assert_eq!(self.map.len(), self.model.keys.len());
        Ok(())
    }

    fn find(
        &mut self,
        input: usize,
        relation: &Relation,
        rows: &[Row],
        rng: &mut StdRng,
    ) -> KernelResult<()> {
        let batch = relation.batch(rows, rng);
        self.read(input, &batch, rows.len())?;
        let mut numbers = vec![7; rows.len()];
        // SAFETY: the batch is still there.
        unsafe { self.map.find(&mut self.readers[input], &mut numbers) }?;
        self.find_integers(input, rows, &numbers);
        batch.end();
        for (at, (row, &number)) in rows.iter().zip(&numbers).enumerate() {
            let canon = self.canonical_row(row);
            let known = self.model.numbers.get(&canon).copied();
            let expected = known.filter(|_| !self.equals_none(row));
            assert_eq!(number, expected.unwrap_or(NO_NUMBER), "row {at} {row:?}");
        }
        Ok(())
    }

    /// Finds the keys of the last batch, `rows`, by their integers, if they are any. An array has
    /// those that have one of `numbers`.
    fn find_integers(&self, input: usize, rows: &[Row], numbers: &[u32]) {
        let ty = self.parts[0].ty;
        let integers = self.readers[input].integers();
        let Some(integers) = integers.filter(|_| ty != SqlType::SYMBOL) else {
            return;
        };
        let mut found = vec![7; numbers.len()];
        if self.map.find_integers(integers, &mut found) {
            assert_eq!(found, numbers);
        } else {
            let has_array = matches!(self.map.index, Index::Array(_));
            assert!(
                !has_array
                    || !self.map.added().is_empty()
                    || numbers.contains(&NO_NUMBER)
                    || rows.iter().all(|row| is_null(ty, &row[0])),
                "{rows:?}"
            );
        }
    }

    /// Drops about one key in `one_in`.
    fn drop_some(&mut self, one_in: u32, rng: &mut StdRng) -> KernelResult<()> {
        let count = self.model.keys.len();
        let is_kept: Vec<bool> = (0..count)
            .map(|_| rng.random_range(0..one_in) != 0)
            .collect();
        self.map.retain(&is_kept)?;
        self.model.retain(&is_kept);
        assert_eq!(self.map.len(), self.model.keys.len());
        Ok(())
    }

    /// Has the map hold tags, as one does that is short of memory.
    fn hold_tags(&mut self) -> KernelResult<()> {
        let map = &mut self.map;
        if let Index::Lines(lines) = &mut map.index {
            map.kind = IndexKind::Hash;
            map.array_from = usize::MAX;
            lines.hold_tags();
            lines.rebuild(&map.keys, 0, map.tier, map.added.allocator())?;
        }
        Ok(())
    }

    fn clear(&mut self) {
        self.map.clear();
        self.model = Model::default();
        assert!(self.map.is_empty());
    }

    /// Drops the keys, for `keys` others, before the texts that copies of them point at.
    fn clear_keys(&mut self, keys: usize) {
        let texts = self.map.texts().taken();
        self.map.clear_keys();
        self.map.shrink_index(keys);
        self.model = Model::default();
        assert!(self.map.is_empty());
        assert_eq!(self.map.texts().taken(), texts);
        self.map.clear_texts();
        assert!(!self.map.has_texts());
    }

    /// Checks the rows of the keys, in the order of their numbers.
    fn check_keys(&self) {
        let layout = self.map.layout();
        let fields = layout.fields();
        for (number, key) in self.model.keys.iter().enumerate() {
            let row = self.map.keys().row(number);
            for (at, (field, cell)) in fields.iter().zip(key).enumerate() {
                let interner = self.interners[at].as_ref();
                // SAFETY: the row is a key of the map.
                let stored = unsafe { cell_at(row, layout, field, interner) };
                assert_eq!(&stored, cell, "key {number} column {at}");
            }
        }
    }
}

/// The value of the row at `row` that `field` describes.
///
/// # Safety
/// The row is one of a map, and `interner` has its symbols.
unsafe fn cell_at(
    row: u64,
    layout: &RowLayout,
    field: &Field,
    interner: Option<&Interner>,
) -> Cell {
    use crate::kernel::row_store::{inline_text_bytes, MAX_INLINE_TEXT_BYTES};
    // SAFETY: forwarded to the caller, in the whole block.
    unsafe {
        let at = (row as usize + field.offset) as *const u8;
        if field.ty.is_variable() {
            let view = (at as *const View).read_unaligned();
            if view.is_null() {
                return None;
            }
            if layout.uses_inline_text(field.ty) {
                let mut scratch = [0u8; MAX_INLINE_TEXT_BYTES];
                return Some(inline_text_bytes(view, field.ty, &mut scratch).to_vec());
            }
            return Some(view.bytes(field.ty).to_vec());
        }
        if let Some(interner) = interner {
            let key = (at as *const i32).read_unaligned();
            let text = Symbols::of(interner.dictionary()).text(key).unwrap();
            return (!text.is_null()).then(|| text.bytes(SqlType::STRING).to_vec());
        }
        Some(std::slice::from_raw_parts(at, field.width).to_vec())
    }
}

fn part(ty: SqlType) -> KeyPart {
    KeyPart { ty, is_null_equal: true }
}

/// Rows of random keys, among about `distinct` for each column.
fn random_rows(
    parts: &[KeyPart],
    rows: usize,
    distinct: u64,
    is_sparse: bool,
    rng: &mut StdRng,
) -> Vec<Row> {
    let mut row = || -> Row {
        let mut cell = |part: &KeyPart| value(part.ty, rng.random_range(0..distinct), is_sparse);
        parts.iter().map(&mut cell).collect()
    };
    (0..rows).map(|_| row()).collect()
}

/// As many rows, each of which comes up to `longest` times in a row.
fn in_runs(rows: Vec<Row>, longest: usize, rng: &mut StdRng) -> Vec<Row> {
    let count = rows.len();
    let runs = rows.into_iter();
    let runs = runs.flat_map(|row| vec![row; rng.random_range(1..=longest)]);
    runs.take(count).collect()
}

/// Two inputs with dictionaries of their own use one map in turns: they number, find, drop
/// some keys and clear.
fn run(
    parts: &[KeyPart],
    distinct: u64,
    is_sparse: bool,
    tas: &TestAllocatorState,
    rng: &mut StdRng,
) -> KernelResult<()> {
    let types: Vec<SqlType> = parts.iter().map(|part| part.ty).collect();
    let mut inputs = vec![];
    for id in 1..3 {
        let rows = random_rows(parts, 6_000, distinct, is_sparse, rng);
        let longest = [1, 1, 6, 300][rng.random_range(0..4)];
        let rows = in_runs(rows, longest, rng);
        inputs.push(Relation::new(types.clone(), rows, id, rng));
    }
    let mut tested = Tested::new(parts, tas)?;
    for round in 0..3 {
        for batch in cut(6_000, BATCH_ROWS, rng) {
            let input = rng.random_range(0..2);
            let relation = &inputs[input];
            let rows = &relation.rows[batch.clone()];
            if rng.random_range(0..12) == 0 {
                tested.hold_tags()?;
            }
            match rng.random_range(0..10) {
                0..2 if parts.iter().all(|part| part.is_null_equal) => {
                    tested.number_missing(&inputs, batch, rng)?
                }
                0..5 => tested.find(input, relation, rows, rng)?,
                5 => tested.drop_some(3, rng)?,
                _ => tested.number(input, relation, rows, rng)?,
            }
        }
        tested.check_keys();
        if round == 0 && rng.random() {
            tested.clear();
        } else if round == 0 {
            tested.clear_keys(rng.random_range(0..=2 * distinct as usize));
        }
    }
    Ok(())
}

#[test]
fn numbers_keys_of_every_type() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for ty in types() {
        for (distinct, is_sparse) in [(3, false), (300, false), (300, true), (20_000, true)] {
            println!("{ty} {distinct} {is_sparse}");
            let part = KeyPart { ty, is_null_equal: rng.random() };
            let tas = TestAllocatorState::new();
            run(&[part], distinct, is_sparse, &tas, &mut rng).unwrap();
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }
}

#[test]
fn numbers_keys_of_several_columns() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let types = types();
    for _ in 0..60 {
        let count = rng.random_range(2..5);
        let parts: Vec<KeyPart> = (0..count)
            .map(|_| KeyPart {
                ty: types[rng.random_range(0..types.len())],
                is_null_equal: rng.random_range(0..4) != 0,
            })
            .collect();
        let (distinct, is_sparse) = (rng.random_range(2..40), rng.random());
        println!("{parts:?} {distinct} {is_sparse}");
        let tas = TestAllocatorState::new();
        run(&parts, distinct, is_sparse, &tas, &mut rng).unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// Keys that fill two words, more than the first tables hold.
#[test]
fn numbers_many_pairs() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for types in [
        &[SqlType::SYMBOL, SqlType::TIMESTAMP_NANO][..],
        &[SqlType::LONG, SqlType::LONG],
        &[SqlType::BYTE, SqlType::DOUBLE, SqlType::SHORT],
        &[SqlType::UUID],
    ] {
        let parts: Vec<KeyPart> = types.iter().map(|&ty| part(ty)).collect();
        for is_sparse in [false, true] {
            println!("{types:?} {is_sparse}");
            let tas = TestAllocatorState::new();
            let tested = Tested::new(&parts, &tas).unwrap();
            assert_eq!(tested.map.kind, IndexKind::Pair);
            drop(tested);
            run(&parts, 150, is_sparse, &tas, &mut rng).unwrap();
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }
}

/// The keys of a partition share the first bits of their hashes. Nearly all of them must
/// still lie in the line where their search starts.
#[test]
fn the_keys_of_a_partition_spread_over_the_lines() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let shape = KeyShape::new(&[part(SqlType::LONG)], &allocator).unwrap();
    let mut keys = RowArray::new(8, &allocator).unwrap();
    let mut own = (0..).filter(|&key: &u64| hash_word(key) >> 52 == 77);
    for _ in 0..3_000 {
        keys.extend(1).unwrap();
        let row = keys.row(keys.len() - 1) as *mut u64;
        // SAFETY: the row has 8 bytes.
        unsafe { row.write(own.next().unwrap()) };
    }
    let mut stored = StoredKeys::new(shape.form(), &allocator);
    let mut map = KeyMap::of_partition(&shape, Tier::detect(), &allocator).unwrap();
    for (first, count) in [(0, 2_000), (2_000, 1_000), (0, 1_000)] {
        let mut numbers = vec![0; count];
        // SAFETY: the rows start with a word.
        unsafe {
            stored.read(keys.row(first), 8, count).unwrap();
            map.number(&mut stored, &mut numbers).unwrap();
        }
        let expected: Vec<u32> = (first as u32..(first + count) as u32).collect();
        assert_eq!(numbers, expected);
    }
    // a search with `ADDS` unset leaves the keys open whose first line is full
    let mut numbers = vec![0; CHUNK];
    let mut open = Open::new();
    // SAFETY: as above.
    unsafe { stored.read(keys.row(0), 8, CHUNK) }.unwrap();
    stored.hash(map.tier).unwrap();
    let mut chunk = Chunk::of(&stored, 0, &mut numbers).unwrap();
    map.find_chunk::<false>(Reach::Anywhere, &mut chunk, &mut open);
    assert!(open.len < CHUNK / 8, "{}", open.len);
}

/// A table that the memory limit keeps from growing fills up to seven eighths of its places.
/// Then its lines hold tags, of which they have room for more, and fill up again.
#[test]
fn a_table_without_memory_to_grow_fills_up() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    let allocator = tas.allocator();
    let shape = KeyShape::new(&[part(SqlType::LONG)], &allocator).unwrap();
    let mut map = KeyMap::of_partition(&shape, Tier::detect(), &allocator).unwrap();
    let mut stored = StoredKeys::new(shape.form(), &allocator);
    // 1,024 lines of 5 places, of which 3 fit well, or of 7 places for tags
    let words: Vec<u64> = (0..6_273).map(|key| key << 20 | 1).collect();
    // SAFETY: the rows are words.
    unsafe { stored.read(words.as_ptr() as u64, 8, words.len()) }.unwrap();
    stored.hash(map.tier).unwrap();
    let mut numbers = vec![0; 6_272];
    let mut number = |map: &mut KeyMap, range: Range<usize>, is_new: bool| {
        let numbers = &mut numbers[..range.len()];
        // SAFETY: the rows are words.
        unsafe {
            stored
                .read(words[range.clone()].as_ptr() as u64, 8, range.len())
                .unwrap();
            match is_new {
                true => map.number(&mut stored, numbers),
                false => map.find(&mut stored, numbers),
            }?;
        }
        assert!(numbers
            .iter()
            .copied()
            .eq(range.start as u32..range.end as u32));
        Ok::<_, KernelError>(())
    };
    map.keys.reserve(6_273).unwrap();
    number(&mut map, 0..3_000, true).unwrap();
    tas.set_tracker_limit(tas.tracker_used() + 1_000);
    for end in (3_148..=4_480)
        .step_by(148)
        .chain((4_608..=6_272).step_by(128))
    {
        let first = map.len();
        number(&mut map, first..end, true).unwrap();
        number(&mut map, 0..end, false).unwrap();
        let has_tags = map.kind == IndexKind::Hash;
        assert_eq!(has_tags, end > 4_480);
    }
    assert_eq!(map.len(), 6_272);
    let error = number(&mut map, 6_272..6_273, true).unwrap_err();
    assert!(error.is_out_of_memory(), "{error}");
    assert!(map.is_empty());
    // it let go of its lines for the larger ones, and makes new ones with that memory
    number(&mut map, 0..3_000, true).unwrap();
}

/// Keys that lie far apart take the memory of a few keys, until so many rows looked for them that
/// an array of their range pays. In a query with a small limit they never take that.
#[test]
fn the_rows_and_the_memory_limit_bound_the_range_of_an_array() {
    let words: Vec<u64> = (0..200).map(|key| key * 1_000).collect();
    for (limit, is_small) in [(1 << 20, true), (1 << 30, false), (0, false)] {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(limit);
        let allocator = tas.allocator();
        let shape = KeyShape::new(&[part(SqlType::LONG)], &allocator).unwrap();
        let mut map = KeyMap::new(&shape, Tier::detect(), &allocator).unwrap();
        let mut stored = StoredKeys::new(shape.form(), &allocator);
        let mut numbers = vec![0; words.len()];
        // the range takes 2^18 entries: 2^13 rows pay for them, and as many again before they move
        for rows in (0..20_000).step_by(words.len()) {
            // SAFETY: the rows are words.
            unsafe {
                stored.read(words.as_ptr() as u64, 8, words.len()).unwrap();
                map.number(&mut stored, &mut numbers).unwrap();
            }
            assert!(numbers.iter().copied().eq(0..words.len() as u32));
            let has_array = matches!(map.index, Index::Array(_));
            let pays = rows + words.len() >= 1 << 14;
            assert_eq!(has_array, pays && !is_small, "{rows} rows, limit {limit}");
            let used = tas.tracker_used();
            assert_eq!(used >= 1 << 20, has_array, "{used} bytes, limit {limit}");
        }
    }
}

/// Numbers batches of LONG or INT keys, then finds them and their neighbours: with an array for
/// any range that one holds, and without those that so few rows do not pay for.
fn number_integers(ty: SqlType, batches: &[Vec<i64>], rng: &mut StdRng) {
    for rows in [0, 1 << 16] {
        number_integers_after(rows, ty, batches, rng);
    }
}

/// The same when `rows` rows looked for a key before.
fn number_integers_after(rows: usize, ty: SqlType, batches: &[Vec<i64>], rng: &mut StdRng) {
    let cell = |key: i64| Some(key.to_le_bytes()[..ty.fixed_width().unwrap()].to_vec());
    let tas = TestAllocatorState::new();
    let mut tested = Tested::new(&[part(ty)], &tas).unwrap();
    tested.map.rows = rows;
    let relation = Relation::new(vec![ty], vec![], 1, rng);
    for (at, batch) in batches.iter().enumerate() {
        let rows: Vec<Row> = batch.iter().map(|&key| vec![cell(key)]).collect();
        tested.number(0, &relation, &rows, rng).unwrap();
        // again, so that the last batch has no new key
        tested.number(0, &relation, &rows, rng).unwrap();
        for keys in batches[..=at].concat().chunks(BATCH_ROWS) {
            let rows: Vec<Row> = keys.iter().map(|&key| vec![cell(key)]).collect();
            tested.find(0, &relation, &rows, rng).unwrap();
        }
        // every key so far, and those beside it
        for keys in batches[..=at].concat().chunks(BATCH_ROWS / 3) {
            let near = keys
                .iter()
                .flat_map(|&key| [-1, 0, 1].map(|by| key.wrapping_add(by)));
            let rows: Vec<Row> = near.map(|key| vec![cell(key)]).collect();
            tested.find(0, &relation, &rows, rng).unwrap();
        }
        tested.check_keys();
    }
}

/// Only keys of 4 bytes are read as integers, and asking for those of others makes no error: that
/// would cost more than the batch, for every batch of a query.
#[test]
fn keys_of_other_widths_have_no_integers() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for (ty, has_integers) in [
        (SqlType::BYTE, false),
        (SqlType::SHORT, false),
        (SqlType::CHAR, false),
        (SqlType::BOOLEAN, false),
        (SqlType::INT, true),
        (SqlType::LONG, false),
    ] {
        let tas = TestAllocatorState::new();
        let mut tested = Tested::new(&[part(ty)], &tas).unwrap();
        let relation = Relation::new(vec![ty], vec![], 1, &mut rng);
        let width = ty.fixed_width().unwrap();
        let rows: Vec<Row> = (0..300u64)
            .map(|row| vec![Some((row % 2).to_le_bytes()[..width].to_vec())])
            .collect();
        let before = errors_made();
        for _ in 0..3 {
            tested.number(0, &relation, &rows, &mut rng).unwrap();
        }
        assert_eq!(errors_made(), before, "{ty}");
        let integers = tested.readers[0].integers();
        assert_eq!(
            integers.map(<[i32]>::len),
            has_integers.then_some(300),
            "{ty}"
        );
        assert_eq!(errors_made(), before, "{ty}");
    }
}

#[test]
fn an_array_grows_in_both_directions_and_gives_way_to_lines() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let null = i64::MIN;
    let step = 1 << 19;
    let cases: &[&[&[i64]]] = &[
        // only NULL, then others
        &[&[null], &[null, 5], &[5, 4, null]],
        &[&[], &[0], &[]],
        &[
            &[1_000_000],
            &[1_000_000 - 5_000],
            &[1_000_000 + 9_000],
            &[null],
        ],
        // the widest range, and one more
        &[&[0], &[step], &[2 * step - 1], &[null, 7]],
        &[&[0], &[step], &[2 * step], &[null, 7]],
        &[&[0, 2 * step, null]],
        &[&[3, null, -3], &[-step], &[-2 * step], &[3]],
        // the ends of the integers
        &[&[i64::MAX], &[i64::MAX - 1], &[i64::MAX - 5_000], &[null]],
        &[
            &[i64::MIN + 1],
            &[null],
            &[i64::MIN + 5_000],
            &[i64::MIN + 2],
        ],
        &[
            &[null],
            &[i64::MIN + 5_000],
            &[i64::MIN + 1],
            &[i64::MIN + 9_000],
        ],
        &[&[i64::MAX - 3], &[i64::MAX - 3 - step], &[i64::MAX]],
        &[&[i64::MIN + 1, i64::MAX]],
        &[&[0], &[i64::MAX], &[null]],
        &[&[-1], &[i64::MAX], &[null]],
    ];
    for batches in cases {
        println!("{batches:?}");
        let batches: Vec<Vec<i64>> = batches.iter().map(|batch| batch.to_vec()).collect();
        number_integers(SqlType::LONG, &batches, &mut rng);
    }
    let (min, max) = (i32::MIN as i64, i32::MAX as i64);
    let cases = [
        [vec![max], vec![min, min + 1], vec![0, -1, 1]],
        // an array that begins or ends outside the 32 bits, next to the other end of them
        [vec![max - 90, max], vec![max - 1], vec![min, max - 200]],
        [vec![min + 1, min + 90], vec![min + 2], vec![min, min + 200]],
    ];
    for batches in &cases {
        number_integers(SqlType::INT, batches, &mut rng);
    }
    // 4-byte types whose sentinel is i64::MIN (outside i32): 0 must never be misread as sentinel
    let non_int_cases = [
        vec![vec![-5, -1, 0, 5], vec![0, 5, -5], vec![100_000]],
        vec![vec![10, 20], vec![0], vec![10, 0, 20]],
        vec![vec![max - 10, max], vec![0], vec![min, min + 1]],
    ];
    for ty in [SqlType::IPV4, SqlType::geohash(31), SqlType::decimal(9, 2)] {
        for batches in &non_int_cases {
            number_integers(ty, batches, &mut rng);
        }
    }
    // 4-byte FLOAT: -0.0, +0.0, NaN (canonical & non-canonical), and finite values
    let float_batches = [
        vec![
            (-0.0f32).to_bits() as i32 as i64,
            0.0f32.to_bits() as i32 as i64,
            f32::NAN.to_bits() as i32 as i64,
            0x7FC0_1234u32 as i32 as i64,
            1.5f32.to_bits() as i32 as i64,
            (-2.5f32).to_bits() as i32 as i64,
        ],
        vec![
            0.0f32.to_bits() as i32 as i64,
            (-0.0f32).to_bits() as i32 as i64,
            f32::INFINITY.to_bits() as i32 as i64,
            f32::NEG_INFINITY.to_bits() as i32 as i64,
        ],
    ];
    number_integers(SqlType::FLOAT, &float_batches, &mut rng);
}

#[test]
fn find_integers_rejects_empty_array_and_mismatched_lengths() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    for ty in [
        SqlType::INT,
        SqlType::IPV4,
        SqlType::FLOAT,
        SqlType::geohash(31),
        SqlType::decimal(9, 2),
    ] {
        let shape = KeyShape::new(&[part(ty)], &allocator).unwrap();
        let mut map = KeyMap::new(&shape, Tier::detect(), &allocator).unwrap();
        let mut out = [99u32; 2];
        // empty array must return false
        assert!(!map.find_integers(&[1, 2], &mut out));
        assert!(!map.find_integers(&[], &mut []));
        // NULL-only array (`len == 0` in direct array) must return false cleanly
        let mut stored = StoredKeys::new(shape.form(), &allocator);
        let null_word: u32 = match ty {
            SqlType::INT => i32::MIN as u32,
            SqlType::IPV4 => 0,
            SqlType::FLOAT => f32::NAN.to_bits(),
            t if t == SqlType::geohash(31) => -1i32 as u32,
            _ => i32::MIN as u32,
        };
        let nulls = [null_word, null_word];
        // SAFETY: `nulls` are valid 32-bit key words.
        unsafe {
            stored.read(nulls.as_ptr() as u64, 4, 2).unwrap();
            map.number(&mut stored, &mut out).unwrap();
        }
        assert!(!map.find_integers(&[null_word as i32, 10], &mut out));

        // Fresh map populated with two dense keys, then repeated so added() is empty
        let mut map = KeyMap::new(&shape, Tier::detect(), &allocator).unwrap();
        let words = [10u32, 20u32];
        // SAFETY: words are valid 32-bit key words.
        unsafe {
            stored.read(words.as_ptr() as u64, 4, 2).unwrap();
            map.number(&mut stored, &mut out).unwrap();
            map.number(&mut stored, &mut out).unwrap();
        }
        assert!(map.find_integers(&[10, 20], &mut out));
        assert_eq!(out, [0, 1]);
        // mismatched lengths must return false cleanly
        assert!(!map.find_integers(&[10, 20], &mut out[..1]));
        assert!(!map.find_integers(&[10], &mut out));
        // out-of-range keys (including 0 and i32::MIN) must return false cleanly
        assert!(!map.find_integers(&[10, 999], &mut out));
        assert!(!map.find_integers(&[10, i32::MIN], &mut out));
        assert!(!map.find_integers(&[10, 0], &mut out));
    }
}

/// Verifies `Lines` hash buckets are 64-byte cache-line aligned (S6-M7), JOIN (`is_null_equal == false`)
/// marks all FLOAT/DOUBLE NaN bit patterns unequal while leaving `-0.0` and `+0.0` joinable (S6-H3),
/// and flat/typed/4-byte-shifted/derived/2D-strided/empty ARRAY keys hash and compare canonically (S6-C3).
#[test]
fn lines_aligned_nan_canonical_and_array_keys_canonical() {
    use crate::kernel::expr::arena::Arena;
    use crate::kernel::expr::array::Array;
    use crate::kernel::expr::view::View;
    use crate::kernel::key_columns::{hash_array, is_same_value, KeyReader, StoredKeys};

    let mut rng = StdRng::seed_from_u64(test_seed());

    // 1. `Lines` 64-byte alignment (S6-M7) across multiple rebuild sizes
    {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let shape = KeyShape::new(&[part(SqlType::VARCHAR)], &allocator).unwrap();
        let mut map = KeyMap::new(&shape, Tier::detect(), &allocator).unwrap();
        let rows: Vec<Row> = (0..500)
            .map(|i| vec![Some(format!("align_key_{i}").into_bytes())])
            .collect();
        let relation = Relation::new(vec![SqlType::VARCHAR], rows.clone(), 1, &mut rng);
        let batch = relation.batch(&rows, &mut rng);
        let mut reader = KeyReader::new(&shape, &allocator).unwrap();
        let mut numbers = vec![0u32; rows.len()];
        // SAFETY: `batch` lives through the call.
        unsafe {
            reader
                .read(
                    &shape,
                    &batch.descs,
                    &[0],
                    rows.len(),
                    SymbolKeys::Own,
                    Tier::detect(),
                )
                .unwrap();
            map.number(&mut reader, &mut numbers).unwrap();
        }
        match &map.index {
            Index::Lines(lines) => {
                assert_eq!(
                    lines.block_ptr() as usize % 64,
                    0,
                    "Lines hash table must be 64-byte cache-line aligned"
                );
            }
            other => panic!(
                "expected Index::Lines, got {}",
                std::any::type_name_of_val(other)
            ),
        }
    }

    // 2. FLOAT and DOUBLE JOIN keys (`is_null_equal == false`): `-NaN`, `+NaN`, and payload NaN
    //    are all marked unequal (NULL != NULL), while `+0.0` and `-0.0` are not unequal.
    {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let f_shape = KeyShape::new(
            &[KeyPart { ty: SqlType::FLOAT, is_null_equal: false }],
            &allocator,
        )
        .unwrap();
        let f_rows: Vec<Row> = [
            0.0f32.to_bits(),
            (-0.0f32).to_bits(),
            f32::NAN.to_bits(),
            (-f32::NAN).to_bits(),
            0x7FC0_1234u32,
            0xFFC0_5678u32,
        ]
        .into_iter()
        .map(|bits| vec![Some(bits.to_le_bytes().to_vec())])
        .collect();
        let rel = Relation::new(vec![SqlType::FLOAT], vec![], 1, &mut rng);
        let batch = rel.batch(&f_rows, &mut rng);
        let mut reader = KeyReader::new(&f_shape, &allocator).unwrap();
        // SAFETY: `batch` lives through the call.
        unsafe {
            reader
                .read(
                    &f_shape,
                    &batch.descs,
                    &[0],
                    f_rows.len(),
                    SymbolKeys::Own,
                    Tier::detect(),
                )
                .unwrap();
        }
        assert_eq!(
            reader.unequal(),
            Some(&[false, false, true, true, true, true][..])
        );

        let d_shape = KeyShape::new(
            &[KeyPart { ty: SqlType::DOUBLE, is_null_equal: false }],
            &allocator,
        )
        .unwrap();
        let d_rows: Vec<Row> = [
            0.0f64.to_bits(),
            (-0.0f64).to_bits(),
            f64::NAN.to_bits(),
            (-f64::NAN).to_bits(),
            0x7FF8_0000_0000_0042u64,
            0xFFF8_0000_0000_0099u64,
        ]
        .into_iter()
        .map(|bits| vec![Some(bits.to_le_bytes().to_vec())])
        .collect();
        let rel_d = Relation::new(vec![SqlType::DOUBLE], vec![], 1, &mut rng);
        let batch_d = rel_d.batch(&d_rows, &mut rng);
        let mut reader_d = KeyReader::new(&d_shape, &allocator).unwrap();
        // SAFETY: `batch_d` lives through the call.
        unsafe {
            reader_d
                .read(
                    &d_shape,
                    &batch_d.descs,
                    &[0],
                    d_rows.len(),
                    SymbolKeys::Own,
                    Tier::detect(),
                )
                .unwrap();
        }
        assert_eq!(
            reader_d.unequal(),
            Some(&[false, false, true, true, true, true][..])
        );
    }

    // 3. ARRAY keys: table-column flat (`array_type == 0`), typed (`array_type == ty.code()`),
    //    4-byte-shifted flat, and derived (`DERIVED_FLAG`) slice compare equal and hash identically (S6-C3).
    {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let ty = SqlType::double_array(1);
        let mut arena = Arena::new(allocator.clone());
        // Flat typed view via `Array::write` (elements [1.0, 2.5, NaN])
        let flat_typed =
            crate::kernel::expr::array::write(&mut arena, ty, &[3i32.to_le_bytes()], |out| {
                out.copy_from_slice(&[1.0, 2.5, f64::NAN]);
                Ok(())
            })
            .unwrap();
        // Flat untyped view (`array_type == 0`, with -NaN payload and 4-byte leading shift)
        let mut raw_untyped = Vec::new();
        raw_untyped.extend([0xAAu8; 4]); // force address % 8 == 4 -> 0 padding bytes after 4B shape
        let start = raw_untyped.len();
        raw_untyped.extend(3u32.to_le_bytes());
        for v in [1.0f64.to_bits(), 2.5f64.to_bits(), (-f64::NAN).to_bits()] {
            raw_untyped.extend(v.to_le_bytes());
        }
        let untyped_bytes = &raw_untyped[start..];
        let flat_untyped = View::array(untyped_bytes, 0).unwrap();
        // Derived slice view over a larger backing array `[9.0, 1.0, 2.5, 0xFFF8...NaN, 8.0]`
        let backing: Vec<[u8; 8]> = [
            9.0f64.to_bits(),
            1.0f64.to_bits(),
            2.5f64.to_bits(),
            0xFFF8_0000_0000_0077u64,
            8.0f64.to_bits(),
        ]
        .into_iter()
        .map(u64::to_le_bytes)
        .collect();
        let derived = crate::kernel::expr::array::derive(&mut arena, ty, |shape, strides| {
            shape[0] = 3i32.to_le_bytes();
            strides[0] = 1i32.to_le_bytes();
            Ok(Some(crate::kernel::expr::array::Extent {
                elements: &backing[1..4],
                is_contiguous: false,
            }))
        })
        .unwrap();
        assert!(derived.is_derived_array());
        // Different array `[1.0, 3.0, NaN]`
        let different =
            crate::kernel::expr::array::write(&mut arena, ty, &[3i32.to_le_bytes()], |out| {
                out.copy_from_slice(&[1.0, 3.0, f64::NAN]);
                Ok(())
            })
            .unwrap();
        // SAFETY: `arena`, `raw_untyped`, and `backing` stay alive through the assertions.
        unsafe {
            assert!(is_same_value(flat_typed, flat_untyped, ty));
            assert!(is_same_value(flat_typed, derived, ty));
            assert!(is_same_value(flat_untyped, derived, ty));
            assert!(!is_same_value(flat_typed, different, ty));
            assert!(!is_same_value(derived, different, ty));
            assert!(Array::read(derived, ty).unwrap().is_some());
        }

        // Verify `hash_array` + `KeyMap` produce identical hashes AND key numbers across
        // flat_typed, flat_untyped, and derived 1D views, and a distinct number for `different`.
        let pack_rows =
            |shape: &KeyShape, views: &[View], elem_ty: SqlType| -> (Vec<u8>, usize, Vec<u64>) {
                let layout = shape.layout(&allocator).unwrap();
                let stride = layout.stride();
                let offset = layout.fields()[0].offset;
                let mut buf = vec![0u8; views.len() * stride];
                let mut hashes = Vec::with_capacity(views.len());
                for (i, &view) in views.iter().enumerate() {
                    // SAFETY: `view` is a readable non-null ARRAY view.
                    let hash = unsafe { hash_array(view, elem_ty) };
                    hashes.push(hash);
                    let row = buf.as_mut_ptr().wrapping_add(i * stride);
                    // SAFETY: `row` lies inside `buf` with room for `stride` bytes.
                    unsafe {
                        (row as *mut u64).write_unaligned(hash);
                        (row.add(offset) as *mut View).write_unaligned(view);
                    }
                }
                (buf, stride, hashes)
            };

        let shape_1d = KeyShape::new(&[part(ty)], &allocator).unwrap();
        let views_1d = [flat_typed, flat_untyped, derived, different];
        let (rows_1d, stride_1d, h_1d) = pack_rows(&shape_1d, &views_1d, ty);
        assert_eq!(
            h_1d[0], h_1d[1],
            "flat_typed and flat_untyped hashes must match"
        );
        assert_eq!(h_1d[0], h_1d[2], "flat_typed and derived hashes must match");
        let mut stored_1d = StoredKeys::new(shape_1d.form(), &allocator);
        let mut map_1d = KeyMap::new(&shape_1d, Tier::detect(), &allocator).unwrap();
        let mut nums_1d = [0u32; 4];
        // SAFETY: `rows_1d` and all referenced array memory stay alive through the calls.
        unsafe {
            stored_1d
                .read(rows_1d.as_ptr() as u64, stride_1d, views_1d.len())
                .unwrap();
            map_1d.number(&mut stored_1d, &mut nums_1d).unwrap();
        }
        assert_eq!(nums_1d[0], nums_1d[1]);
        assert_eq!(nums_1d[0], nums_1d[2]);
        assert_ne!(nums_1d[0], nums_1d[3]);

        // 2D arrays: flat row-major [[1, 2, 3], [4, 5, NaN]] vs transposed derived [2, 3]
        // with strides [1, 2] over column-major backing, plus empty [2, 0] vs [0, 2].
        let ty_2d = SqlType::double_array(2);
        let flat_2d = crate::kernel::expr::array::write(
            &mut arena,
            ty_2d,
            &[2i32.to_le_bytes(), 3i32.to_le_bytes()],
            |out| {
                out.copy_from_slice(&[1.0, 2.0, 3.0, 4.0, 5.0, f64::NAN]);
                Ok(())
            },
        )
        .unwrap();
        let col_major: Vec<[u8; 8]> = [
            1.0f64.to_bits(),
            4.0f64.to_bits(),
            2.0f64.to_bits(),
            5.0f64.to_bits(),
            3.0f64.to_bits(),
            (-f64::NAN).to_bits(),
        ]
        .into_iter()
        .map(u64::to_le_bytes)
        .collect();
        let transposed_2d =
            crate::kernel::expr::array::derive(&mut arena, ty_2d, |shape, strides| {
                shape[0] = 2i32.to_le_bytes();
                shape[1] = 3i32.to_le_bytes();
                strides[0] = 1i32.to_le_bytes();
                strides[1] = 2i32.to_le_bytes();
                Ok(Some(crate::kernel::expr::array::Extent {
                    elements: &col_major,
                    is_contiguous: false,
                }))
            })
            .unwrap();
        let empty_2x0 = crate::kernel::expr::array::write(
            &mut arena,
            ty_2d,
            &[2i32.to_le_bytes(), 0i32.to_le_bytes()],
            |_| Ok(()),
        )
        .unwrap();
        let empty_0x2 = crate::kernel::expr::array::write(
            &mut arena,
            ty_2d,
            &[0i32.to_le_bytes(), 2i32.to_le_bytes()],
            |_| Ok(()),
        )
        .unwrap();
        let views_2d = [flat_2d, transposed_2d, empty_2x0, empty_0x2];
        let shape_2d = KeyShape::new(&[part(ty_2d)], &allocator).unwrap();
        let (rows_2d, stride_2d, h_2d) = pack_rows(&shape_2d, &views_2d, ty_2d);
        assert_eq!(
            h_2d[0], h_2d[1],
            "flat 2D and transposed derived 2D hashes must match"
        );
        assert_ne!(
            h_2d[2], h_2d[3],
            "empty [2, 0] and [0, 2] hashes must differ"
        );
        let mut stored_2d = StoredKeys::new(shape_2d.form(), &allocator);
        let mut map_2d = KeyMap::new(&shape_2d, Tier::detect(), &allocator).unwrap();
        let mut nums_2d = [0u32; 4];
        // SAFETY: `rows_2d`, `arena`, and `col_major` stay alive through the assertions.
        unsafe {
            assert!(is_same_value(flat_2d, transposed_2d, ty_2d));
            assert!(!is_same_value(empty_2x0, empty_0x2, ty_2d));
            stored_2d
                .read(rows_2d.as_ptr() as u64, stride_2d, views_2d.len())
                .unwrap();
            map_2d.number(&mut stored_2d, &mut nums_2d).unwrap();
        }
        assert_eq!(nums_2d[0], nums_2d[1]);
        assert_ne!(nums_2d[2], nums_2d[3]);

        // Corrupt out-of-bounds strided derived arrays must return `false` cleanly (no panic,
        // no silent `true` when `walk` errors on a later outer row).
        let short_backing: Vec<[u8; 8]> = [1.0f64, 2.0, 3.0]
            .into_iter()
            .map(|v| v.to_bits().to_le_bytes())
            .collect();
        let corrupt_1d = crate::kernel::expr::array::derive(&mut arena, ty, |shape, strides| {
            shape[0] = 4i32.to_le_bytes();
            strides[0] = 2i32.to_le_bytes();
            Ok(Some(crate::kernel::expr::array::Extent {
                elements: &short_backing,
                is_contiguous: false,
            }))
        })
        .unwrap();
        let valid_4 =
            crate::kernel::expr::array::write(&mut arena, ty, &[4i32.to_le_bytes()], |out| {
                out.copy_from_slice(&[1.0, 3.0, 0.0, 0.0]);
                Ok(())
            })
            .unwrap();
        // 2D derived where row 0 ([1.0, 2.0]) matches `valid_2x2` but row 1 starts out of bounds.
        let corrupt_2d = crate::kernel::expr::array::derive(&mut arena, ty_2d, |shape, strides| {
            shape[0] = 2i32.to_le_bytes();
            shape[1] = 2i32.to_le_bytes();
            strides[0] = 10i32.to_le_bytes();
            strides[1] = 1i32.to_le_bytes();
            Ok(Some(crate::kernel::expr::array::Extent {
                elements: &short_backing,
                is_contiguous: false,
            }))
        })
        .unwrap();
        let valid_2x2 = crate::kernel::expr::array::write(
            &mut arena,
            ty_2d,
            &[2i32.to_le_bytes(), 2i32.to_le_bytes()],
            |out| {
                out.copy_from_slice(&[1.0, 2.0, 3.0, 4.0]);
                Ok(())
            },
        )
        .unwrap();
        // SAFETY: `arena` and `short_backing` stay alive through the assertions.
        unsafe {
            assert!(!is_same_value(corrupt_1d, valid_4, ty));
            assert!(!is_same_value(valid_4, corrupt_1d, ty));
            assert!(!is_same_value(corrupt_1d, corrupt_1d, ty));
            assert!(!is_same_value(corrupt_2d, valid_2x2, ty_2d));
            assert!(!is_same_value(valid_2x2, corrupt_2d, ty_2d));
            assert!(!is_same_value(corrupt_2d, corrupt_2d, ty_2d));
        }
    }
}

/// A map of the keys of a window, which rise or fall for longer than an array covers.
#[test]
fn an_array_follows_its_keys() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let relation = Relation::new(vec![SqlType::LONG], vec![], 1, &mut rng);
    for (start, step) in [
        (0, 700),
        (0, -700),
        (i64::MAX - 1_000 * 3_000, 3_000),
        (i64::MIN + 1 + 1_000 * 3_000, -3_000),
    ] {
        let tas = TestAllocatorState::new();
        let mut tested = Tested::new(&[part(SqlType::LONG)], &tas).unwrap();
        let mut last = 0;
        for round in 0..1_000 {
            let first = start + round * step;
            let mut keys: Vec<i64> = (0..100).map(|at| first + at * step / 100).collect();
            keys.push(i64::MIN);
            let rows: Vec<Row> = keys.into_iter().map(|key| vec![long(key)]).collect();
            tested.number(0, &relation, &rows, &mut rng).unwrap();
            tested.find(0, &relation, &rows, &mut rng).unwrap();
            // the last two rounds stay, and the NULL of the first
            let old = tested.model.keys.len().saturating_sub(200);
            let is_old = |at: usize| at < old && tested.model.keys[at] != vec![long(i64::MIN)];
            let is_kept: Vec<bool> = (0..tested.model.keys.len()).map(|at| !is_old(at)).collect();
            tested.map.retain(&is_kept).unwrap();
            tested.model.retain(&is_kept);
            tested.check_keys();
            if round == 10 {
                last = tas.rss_mem_used();
            }
        }
        assert!(matches!(tested.map.index, Index::Array(_)));
        assert_eq!(tas.rss_mem_used(), last);
    }
}

#[test]
fn tables_grow_with_their_keys() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for ty in [SqlType::LONG, SqlType::INT] {
        // every row a new key, then all of them again
        let keys: Vec<i64> = (0..40_000i64)
            .map(|n| {
                n.wrapping_mul(if ty == SqlType::INT {
                    104_729
                } else {
                    1 << 33 | 1
                })
            })
            .collect();
        let cell = |key: i64| Some(key.to_le_bytes()[..ty.fixed_width().unwrap()].to_vec());
        let rows: Vec<Row> = keys.iter().map(|&key| vec![cell(key)]).collect();
        let tas = TestAllocatorState::new();
        let mut tested = Tested::new(&[part(ty)], &tas).unwrap();
        let relation = Relation::new(vec![ty], vec![], 1, &mut rng);
        for rows in rows.chunks(BATCH_ROWS) {
            tested.number(0, &relation, rows, &mut rng).unwrap();
        }
        assert_eq!(tested.map.len(), 40_000);
        for rows in rows.chunks(BATCH_ROWS) {
            tested.number(0, &relation, rows, &mut rng).unwrap();
            assert!(tested.map.added().is_empty());
        }
        // few keys in a large table, which then forgets them one by one
        for few in rows.chunks(500).take(20) {
            tested.clear();
            tested.find(0, &relation, few, &mut rng).unwrap();
            tested.number(0, &relation, few, &mut rng).unwrap();
        }
    }
}

/// A map that drops its keys goes on in the memory of its index, of which it uses no more than its
/// next keys need.
#[test]
fn an_index_fits_the_next_keys() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let has_room = |map: &KeyMap, keys: usize| match &map.index {
        Index::Lines(lines) => lines.has_room(keys),
        Index::Array(_) => panic!("texts in an array"),
    };
    let ty = SqlType::VARCHAR;
    let rows: Vec<Row> = (0..20_000).map(|n| vec![value(ty, n, true)]).collect();
    let relation = Relation::new(vec![ty], vec![], 1, &mut rng);
    let tas = TestAllocatorState::new();
    let mut tested = Tested::new(&[part(ty)], &tas).unwrap();
    for round in 0..3 {
        for rows in rows.chunks(BATCH_ROWS) {
            tested.number(0, &relation, rows, &mut rng).unwrap();
        }
        assert!(has_room(&tested.map, 20_000), "round {round}");
        let used = tas.rss_mem_used();
        tested.clear_keys(500);
        assert!(has_room(&tested.map, 500), "round {round}");
        assert!(!has_room(&tested.map, 2_000), "round {round}");
        assert_eq!(tas.rss_mem_used(), used);
        for rows in rows.chunks(500).take(4) {
            tested.find(0, &relation, rows, &mut rng).unwrap();
        }
    }
}

#[test]
fn keys_that_share_a_hash_have_numbers_of_their_own() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    // a third column makes the keys too long for a pair
    let hash = |a, b| finish_columns(fold_word(fold_word(fold_word(COLUMNS_SEED, a), b), 7));
    // in the order of the keys, those of one hash make a run
    for (is_null_equal, is_mixed) in [(true, true), (false, true), (true, false), (false, false)] {
        let mut rows: Vec<Row> = vec![];
        for a in 1..200u64 {
            let b = rng.random::<u64>() | 1;
            for other in [a, a + 1_000, a + 2_000, i64::MIN as u64] {
                let pair = (other, colliding(a, b, other));
                assert_eq!(hash(a, b), hash(pair.0, pair.1));
                rows.push(vec![long(pair.0 as i64), long(pair.1 as i64), long(7)]);
            }
        }
        for i in (1..rows.len()).rev().filter(|_| is_mixed) {
            rows.swap(i, rng.random_range(0..=i));
        }
        let tas = TestAllocatorState::new();
        let key = KeyPart { ty: SqlType::LONG, is_null_equal };
        let mut tested = Tested::new(&[key; 3], &tas).unwrap();
        let relation = Relation::new(vec![SqlType::LONG; 3], vec![], 1, &mut rng);
        for some in rows.chunks(300) {
            let batch = relation.batch(some, &mut rng);
            tested.read(0, &batch, some.len()).unwrap();
            let mut numbers = vec![0; some.len()];
            let before = tested.map.len();
            // SAFETY: the batch is still there.
            unsafe {
                if is_null_equal && rng.random() {
                    let keys = &mut tested.readers[0];
                    tested.map.find(keys, &mut numbers).unwrap();
                    tested.map.number_missing(keys, &mut numbers)
                } else {
                    tested.map.number(&mut tested.readers[0], &mut numbers)
                }
            }
            .unwrap();
            // which of two such keys comes first is open: both have one number each
            let mut added = vec![];
            for (at, (row, &number)) in some.iter().zip(&numbers).enumerate() {
                let canon = tested.canonical_row(row);
                if tested.equals_none(row) {
                    assert_eq!(number, NO_NUMBER);
                } else if let Some(&known) = tested.model.numbers.get(&canon) {
                    assert_eq!(number, known);
                } else {
                    tested.model.numbers.insert(canon, number);
                    added.push((at as u32, number));
                }
            }
            let rows: Vec<u32> = added.iter().map(|&(row, _)| row).collect();
            assert_eq!(tested.map.added(), rows);
            let mut new: Vec<u32> = added.iter().map(|&(_, number)| number).collect();
            new.sort_unstable();
            assert_eq!(
                new,
                (before as u32..tested.map.len() as u32).collect::<Vec<_>>()
            );
            batch.end();
        }
        let mut keys: Vec<_> = tested.model.numbers.iter().collect();
        keys.sort_by_key(|(_, &number)| number);
        tested.model.keys = keys.into_iter().map(|(key, _)| key.clone()).collect();
        tested.check_keys();
        for some in rows.chunks(300) {
            tested.find(0, &relation, some, &mut rng).unwrap();
        }
        tested.drop_some(2, &mut rng).unwrap();
        for some in rows.chunks(300) {
            tested.find(0, &relation, some, &mut rng).unwrap();
        }
    }
}

#[test]
fn a_time_between_two_microseconds_has_no_number() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let (micro, nano) = (SqlType::TIMESTAMP_MICRO, SqlType::TIMESTAMP_NANO);
    // keys that an array holds, that lines do, pairs, and hashes
    for (columns, step) in [(1, 1), (1, 1 << 30), (2, 1), (3, 1)] {
        let tas = TestAllocatorState::new();
        let mut tested = Tested::new(&vec![part(micro); columns], &tas).unwrap();
        let mut relation = |ty| Relation::new(vec![ty; columns], vec![], 1, &mut rng);
        let (micros, nanos) = (relation(micro), relation(nano));
        let known: Vec<Row> = (0..300)
            .map(|at| long(if at == 0 { i64::MIN } else { at * step }))
            .map(|cell| vec![cell; columns])
            .collect();
        tested.number(0, &micros, &known, &mut rng).unwrap();

        // the others of a row equal a key, so that the first one alone keeps it from a number
        let mut rows: Vec<Row> = vec![vec![long(i64::MIN); columns]];
        let mut expected = vec![0];
        for at in 1..300 {
            let time = at * step * 1_000;
            for (between, number) in [(0, at as u32), (1, NO_NUMBER), (999, NO_NUMBER)] {
                let mut row = vec![long(time); columns];
                row[0] = long(time + between);
                rows.push(row);
                expected.push(number);
            }
        }
        let batch = nanos.batch(&rows, &mut rng);
        tested.read(0, &batch, rows.len()).unwrap();
        let reader = &mut tested.readers[0];
        let mut numbers = vec![7; rows.len()];
        // SAFETY: the batch is still there, here and below.
        unsafe { tested.map.find(reader, &mut numbers) }.unwrap();
        assert_eq!(numbers, expected, "{columns} columns, step {step}");
        numbers.fill(7);
        unsafe { tested.map.number(reader, &mut numbers) }.unwrap();
        assert_eq!(numbers, expected, "{columns} columns, step {step}");
        batch.end();
    }
}

#[test]
fn a_breach_of_the_memory_limit_leaves_nothing_behind() {
    let seed = test_seed();
    for (types, distinct) in [
        (&[SqlType::INT][..], 5_000),
        (&[SqlType::LONG], 5_000),
        (&[SqlType::VARCHAR, SqlType::SYMBOL], 60),
        (&[SqlType::INT, SqlType::LONG], 60),
    ] {
        let parts: Vec<KeyPart> = types.iter().map(|&ty| part(ty)).collect();
        breach_everywhere(|tas| {
            let mut rng = StdRng::seed_from_u64(seed);
            run(&parts, distinct, distinct > 60, tas, &mut rng)
        });
    }
}

#[test]
fn an_error_leaves_an_empty_map() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for ty in [SqlType::INT, SqlType::LONG, SqlType::VARCHAR] {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let mut tested = Tested::new(&[part(ty)], &tas).unwrap();
        let is_sparse = ty == SqlType::LONG;
        let rows = random_rows(&[part(ty)], 30_000, 1 << 18, is_sparse, &mut rng);
        let relation = Relation::new(vec![ty], vec![], 1, &mut rng);
        let (first, others) = rows.split_at(BATCH_ROWS);
        tested.number(0, &relation, first, &mut rng).unwrap();
        // no more memory for the map alone
        let mut breaches = others.chunks(BATCH_ROWS).filter_map(|rows| {
            let batch = relation.batch(rows, &mut rng);
            tested.read(0, &batch, rows.len()).unwrap();
            tas.set_tracker_limit(tas.rss_mem_used() + 1_000);
            let mut numbers = vec![0; rows.len()];
            // SAFETY: the batch is still there.
            let result = unsafe { tested.map.number(&mut tested.readers[0], &mut numbers) };
            tas.set_tracker_limit(usize::MAX);
            result.err()
        });
        assert!(breaches.next().expect("no breach").is_out_of_memory());
        assert!(tested.map.is_empty());
        tested.model = Model::default();
        tested.find(0, &relation, first, &mut rng).unwrap();
        for rows in rows.chunks(BATCH_ROWS) {
            tested.number(0, &relation, rows, &mut rng).unwrap();
        }
        tested.check_keys();
    }
}

#[test]
fn refuses_what_does_not_fit_the_map() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let mut tested = Tested::new(&[part(SqlType::LONG)], &tas).unwrap();
    let rows = random_rows(&[part(SqlType::LONG)], 5, 4, false, &mut rng);
    let relation = Relation::new(vec![SqlType::LONG], vec![], 1, &mut rng);
    let batch = relation.batch(&rows, &mut rng);
    tested.read(0, &batch, 5).unwrap();
    // SAFETY: the batch is still there.
    let error = unsafe { tested.map.number(&mut tested.readers[0], &mut [0; 4]) }.unwrap_err();
    assert_eq!(
        error.message(),
        "4 numbers of Word64 keys for 5 rows of Word64 keys"
    );
    let error = tested.map.retain(&[true]).unwrap_err();
    assert_eq!(error.message(), "1 flags for 0 keys");
    let other = Tested::new(&[part(SqlType::INT)], &tas).unwrap();
    // SAFETY: as above.
    let error = unsafe { other.map.find(&mut tested.readers[0], &mut [0; 5]) }.unwrap_err();
    assert_eq!(
        error.message(),
        "5 numbers of Word32 keys for 5 rows of Word64 keys"
    );
    batch.end();
}

/// A chunk of any size has new keys, keys that it had before in other rows, and keys that share
/// their hash with one of those.
#[test]
fn new_keys_with_equal_hashes_in_chunks_of_any_size() {
    let mut rng = StdRng::seed_from_u64(83);
    let hash = |a, b| finish_columns(fold_word(fold_word(fold_word(COLUMNS_SEED, a), b), 9));
    for batch_len in [1usize, 63, 64, 65, 128, 192, 255, 256] {
        let tas = TestAllocatorState::new();
        let parts = [part(SqlType::LONG); 3];
        let mut tested = Tested::new(&parts, &tas).unwrap();
        let relation = Relation::new(vec![SqlType::LONG; 3], vec![], 1, &mut rng);
        let a0 = 17u64;
        let b0 = 0x1234_5678_9abc_def1u64;
        let mut rows = Vec::with_capacity(batch_len);
        for i in 0..batch_len {
            // every fifth row has the key of the row before it
            let idx = if i % 5 == 4 && i > 0 { i - 1 } else { i };
            let other = a0 + (idx as u64) * 3;
            let b = colliding(a0, b0, other);
            assert_eq!(hash(a0, b0), hash(other, b));
            rows.push(vec![long(other as i64), long(b as i64), long(9)]);
        }
        tested.number(0, &relation, &rows, &mut rng).unwrap();
        tested.find(0, &relation, &rows, &mut rng).unwrap();
        tested.check_keys();
        drop(tested);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// Exercises `is_same_value` across lengths `0..=10`, `35`, and `100` for `VARCHAR`, `STRING`,
/// empty `""`, and `NULL`, differing at every byte/unit offset.
#[test]
fn is_same_value_all_short_and_long_lengths() {
    use crate::kernel::key_columns::is_same_value;

    // NULL equals NULL, never equals "" or non-empty.
    for ty in [SqlType::VARCHAR, SqlType::STRING] {
        let empty = View::of_bytes(ty, &[]).unwrap();
        // SAFETY: empty and NULL views need no dereference.
        unsafe {
            assert!(is_same_value(View::NULL, View::NULL, ty));
            assert!(!is_same_value(View::NULL, empty, ty));
            assert!(!is_same_value(empty, View::NULL, ty));
            assert!(is_same_value(empty, empty, ty));
        }
    }

    // VARCHAR lengths 0..=10, 35, 100 differing at every byte offset.
    for len in (0..=10usize).chain([35, 100]) {
        let base: Vec<u8> = (0..len).map(|i| b'a' + (i % 26) as u8).collect();
        let copy = base.clone();
        let va = View::of_bytes(SqlType::VARCHAR, &base).unwrap();
        let vb = View::of_bytes(SqlType::VARCHAR, &copy).unwrap();
        // SAFETY: `base` and `copy` live for the comparisons.
        assert!(unsafe { is_same_value(va, vb, SqlType::VARCHAR) });
        for diff_at in 0..len {
            let mut mutated = base.clone();
            mutated[diff_at] ^= 1;
            let vm = View::of_bytes(SqlType::VARCHAR, &mutated).unwrap();
            assert!(
                !unsafe { is_same_value(va, vm, SqlType::VARCHAR) },
                "VARCHAR len={len} diff_at={diff_at}"
            );
        }
    }

    // STRING (UTF-16) lengths 0..=10, 35, 100 differing at every UTF-16 code unit offset.
    for units in (0..=10usize).chain([35, 100]) {
        let base: Vec<u8> = (0..units)
            .flat_map(|i| ((b'A' as u16) + (i % 26) as u16).to_le_bytes())
            .collect();
        let copy = base.clone();
        let va = View::of_bytes(SqlType::STRING, &base).unwrap();
        let vb = View::of_bytes(SqlType::STRING, &copy).unwrap();
        // SAFETY: `base` and `copy` live for the comparisons.
        assert!(unsafe { is_same_value(va, vb, SqlType::STRING) });
        for diff_at in 0..units {
            let mut mutated = base.clone();
            mutated[diff_at * 2] ^= 1;
            let vm = View::of_bytes(SqlType::STRING, &mutated).unwrap();
            assert!(
                !unsafe { is_same_value(va, vm, SqlType::STRING) },
                "STRING units={units} diff_at={diff_at}"
            );
        }
    }
}

/// The key of each row of `keys`, by the text of its columns, NULL for none.
fn text_rows(keys: &[&[Option<&str>]]) -> Vec<Row> {
    let cell = |text: &Option<&str>| text.map(|text| text.as_bytes().to_vec());
    let row = |key: &&[Option<&str>]| key.iter().map(cell).collect();
    keys.iter().map(row).collect()
}

/// `rows` as columns that lie as in a table, with an index if `is_indexed`.
fn stored_batch(types: &[SqlType], rows: &[Row], is_indexed: bool, rng: &mut StdRng) -> Batch {
    let mut batch = Batch {
        memory: vec![],
        indexes: vec![],
        errors: vec![],
        descs: vec![],
    };
    let order: Vec<i32> = (0..rows.len() as i32).rev().collect();
    for (at, &ty) in types.iter().enumerate() {
        let mut cells: Vec<Cell> = rows.iter().map(|row| row[at].clone()).collect();
        if is_indexed {
            cells.reverse();
        }
        let column = match ty {
            SqlType::VARCHAR => Column::varchar(&cells),
            _ => column_of(ty, &cells, None, rng),
        };
        let mut desc = column.desc();
        if is_indexed {
            batch.indexes.push(order.clone());
            desc.index = batch.indexes[at].as_ptr() as u64;
        } else {
            desc.identity_step = 1;
        }
        batch.memory.push(column);
        batch.descs.push(desc);
    }
    batch
}

impl Tested {
    /// Numbers `rows`, which lie as in a table, as a GROUP BY does, and returns whether the map
    /// knew them by their codes.
    fn number_stored(&mut self, rows: &[Row], is_indexed: bool, rng: &mut StdRng) -> bool {
        let types: Vec<SqlType> = self.parts.iter().map(|part| part.ty).collect();
        let batch = stored_batch(&types, rows, is_indexed, rng);
        let mut numbers = vec![7; rows.len()];
        let is_known = self.find_codes(0, &batch, &mut numbers).unwrap();
        if !is_known {
            self.read(0, &batch, rows.len()).unwrap();
            // SAFETY: the batch is still there.
            unsafe { self.map.number(&mut self.readers[0], &mut numbers) }.unwrap();
            self.learn_codes(0, &numbers).unwrap();
        }
        batch.end();
        let expected: Vec<u32> = rows
            .iter()
            .map(|row| {
                let canon = self.canonical_row(row);
                self.model.number(&canon).0
            })
            .collect();
        assert_eq!(numbers, expected);
        assert_eq!(self.map.len(), self.model.keys.len());
        is_known
    }
}

/// Rows outside the caches compare a chunk at a time, and those of the last chunk too.
#[test]
fn far_keys_compare_like_near_ones() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let mut tested = Tested::new(&[part(SqlType::VARCHAR)], &tas).unwrap();
    let text = |row| vec![Some(format!("the long text of row {row}").into_bytes())];
    let rows: Vec<Row> = (0..3 * CHUNK + 5).map(text).collect();
    let batch = stored_batch(&[SqlType::VARCHAR], &rows, false, &mut rng);
    tested.read(0, &batch, rows.len()).unwrap();
    let mut numbers = vec![0; rows.len()];
    // SAFETY: the batch is still there.
    unsafe { tested.map.number(&mut tested.readers[0], &mut numbers) }.unwrap();

    let at: Vec<u32> = (0..rows.len() as u32).rev().collect();
    let other: Vec<u32> = at.iter().map(|&at| at ^ rng.random_range(0..2)).collect();
    let row_of = |&other: &u32| {
        let number = numbers.get(other as usize).copied().unwrap_or_default();
        tested.map.keys().row(number as usize)
    };
    let keys: Vec<u64> = other.iter().map(row_of).collect();
    let mut is_equal = vec![true; rows.len()];
    let layout = tested.map.layout();
    let reader = &tested.readers[0];
    // SAFETY: the batch has the rows, and the map the keys.
    unsafe { reader.compare_far(layout, Tier::detect(), &at, &keys, &mut is_equal) }.unwrap();
    let expected: Vec<bool> = at
        .iter()
        .zip(&other)
        .map(|(at, other)| at == other)
        .collect();
    assert_eq!(is_equal, expected);
    batch.end();
}

/// A map knows a few keys by their codes from the third batch on, whatever their types are, as
/// long as the values take up to 16 bytes and the texts up to 7, or 3 beside other columns.
#[test]
fn knows_a_few_keys_by_their_codes() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let codeless = [
        SqlType::STRING,
        SqlType::BINARY,
        SqlType::LONG256,
        SqlType::SYMBOL,
    ];
    for ty in types() {
        // a dictionary of its own makes a key of 4 bytes, and other searches find those
        let has_codes = !codeless.contains(&ty) && ty != SqlType::decimal(76, 5);
        for others in [&[][..], &[SqlType::BYTE], &[SqlType::INT, SqlType::SHORT]] {
            if ty == SqlType::SYMBOL {
                continue;
            }
            let mut parts = vec![part(ty)];
            parts.extend(others.iter().map(|&ty| part(ty)));
            let size = parts.iter().map(|part| match part.ty {
                SqlType::VARCHAR if others.len() < 2 => 8,
                SqlType::VARCHAR => 4,
                ty => ty.fixed_width().unwrap_or(32),
            });
            let size: usize = size.sum();
            let tas = TestAllocatorState::new();
            let mut tested = Tested::new(&parts, &tas).unwrap();
            let is_word = tested.shape.form() == KeyForm::Word32;
            let is_short = |cell: &Cell| cell.as_ref().is_none_or(|text| text.len() < 4);
            let mut rows = random_rows(&parts, 500, 4, true, &mut rng);
            if ty == SqlType::VARCHAR {
                rows.retain(|row| is_short(&row[0]));
            }
            println!("{ty} {others:?}");
            for _ in 0..2 {
                assert!(!tested.number_stored(&rows, false, &mut rng));
            }
            for is_indexed in [false, true] {
                let is_known = tested.number_stored(&rows, is_indexed, &mut rng);
                assert_eq!(is_known, has_codes && size <= 16 && !is_word);
            }
        }
    }
}

/// NULL, an empty text, and texts that begin alike and have the size at which a code ends or one
/// more, are keys of their own. Those too long for a code never pass for another.
#[test]
fn codes_tell_similar_texts_apart() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let texts = [
        None,
        Some(""),
        Some("a"),
        Some("\u{e9}"),
        Some("ab"),
        Some("abc"),
        Some("abd"),
        Some("abcd"),
        Some("abce"),
        Some("abcdef"),
        Some("abcdefg"),
        Some("abcdefh"),
        Some("abcdefgh"),
        Some("abcdefgi"),
        Some("abcdefghi"),
        Some("abcdefghij"),
        Some("abcdefghik"),
        Some("abcdefghijklmnopqrst"),
        Some("abcdefghijklmnopqrsu"),
    ];
    for columns in [1, 2] {
        let mut keys: Vec<Vec<Option<&str>>> = vec![];
        for text in texts {
            // the other text differs too, or not
            keys.push(vec![text; columns]);
            keys.push([&vec![Some("x"); columns - 1][..], &[text]].concat());
        }
        let fits = |key: &&[Option<&str>]| key.iter().all(|t| t.is_none_or(|t| t.len() < 8));
        let keys: Vec<&[Option<&str>]> = keys.iter().map(Vec::as_slice).collect();
        let short: Vec<&[Option<&str>]> = keys.iter().copied().filter(fits).collect();
        let (all, short) = (text_rows(&keys), text_rows(&short));
        let tas = TestAllocatorState::new();
        let mut tested = Tested::new(&vec![part(SqlType::VARCHAR); columns], &tas).unwrap();
        for _ in 0..4 {
            tested.number_stored(&short, rng.random(), &mut rng);
        }
        assert!(tested.number_stored(&short, false, &mut rng));
        for _ in 0..4 {
            assert!(!tested.number_stored(&all, rng.random(), &mut rng));
            assert!(tested.number_stored(&short, rng.random(), &mut rng));
        }
        // no batch gains by codes any more
        for _ in 0..20 {
            assert!(!tested.number_stored(&all, false, &mut rng));
        }
        assert!(!tested.map.takes_codes());
        assert!(!tested.number_stored(&short, false, &mut rng));
        tested.check_keys();
        tested.map.renew(&mut Excess::new(0));
        tested.readers[0].renew(&mut Excess::new(0));
        tested.model = Model::default();
        // the codes of two columns are too short at first
        for _ in 0..=columns {
            assert!(!tested.number_stored(&short, false, &mut rng));
        }
        assert!(tested.number_stored(&short, false, &mut rng));
    }
}

/// Keys lose their codes with their numbers, and a map with more than 64 keys knows none.
#[test]
fn forgets_codes_with_their_keys() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let parts = [part(SqlType::LONG), part(SqlType::LONG)];
    let keys = |range: Range<i64>| -> Vec<Row> {
        range
            .map(|n| vec![long(n * 1_000_003), long(n << 40)])
            .collect()
    };
    let tas = TestAllocatorState::new();
    let mut tested = Tested::new(&parts, &tas).unwrap();
    let all = keys(0..64);
    let mut check = |tested: &mut Tested, rows: &[Row], is_known: &[bool]| {
        for (at, &is_known) in is_known.iter().enumerate() {
            let is_found = tested.number_stored(rows, at % 2 == 1, &mut rng);
            assert_eq!(is_found, is_known, "batch {at}");
        }
    };
    check(&mut tested, &all, &[false, false, true, true]);
    tested.clear();
    // the numbers are others in this order
    check(&mut tested, &keys(30..64), &[false, false, true]);
    check(&mut tested, &all, &[false, true]);
    tested.drop_some(3, &mut StdRng::seed_from_u64(1)).unwrap();
    check(&mut tested, &all, &[false, true]);
    // more than 64 keys, of which one is not among the last ones
    check(&mut tested, &keys(10..65), &[false, false, false]);
    assert!(!tested.map.takes_codes());
    check(&mut tested, &all, &[false, false, false]);
    tested.map.renew(&mut Excess::new(0));
    tested.model = Model::default();
    check(&mut tested, &keys(10..65), &[false, false, true]);
}

/// The number of a value in a dictionary is a code of the row group with this dictionary alone.
#[test]
fn a_code_of_another_dictionary_is_another_key() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let shape = KeyShape::new(&[part(SqlType::LONG), part(SqlType::LONG)], &allocator).unwrap();
    let mut map = KeyMap::new(&shape, Tier::detect(), &allocator).unwrap();
    let mut reader = KeyReader::new(&shape, &allocator).unwrap();
    let codes: Vec<i32> = (0..100).map(|row| row % 4 - 1).collect();
    let others: Vec<i64> = vec![5; 100];
    let mut numbers = vec![0; 100];
    let mut find = |dictionary: u64| {
        let of_numbers = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::LONG.code(),
            data: codes.as_ptr() as u64,
            data_size: 400,
            symbols: dictionary,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let plain = ColumnDesc {
            layout: layout::FIXED,
            data: others.as_ptr() as u64,
            data_size: 800,
            symbols: 0,
            ..of_numbers
        };
        let codes = reader.codes();
        // SAFETY: the columns have 100 rows.
        assert!(unsafe { codes.read(&shape, &[plain, of_numbers], &[0, 1], 100) }.unwrap());
        if map.find_codes(codes, &mut numbers) {
            return Some(numbers.clone());
        }
        // the numbers that the dictionary gives its values
        let first = 10 * dictionary as u32;
        let own: Vec<u32> = (0..100).map(|row| first + row % 4).collect();
        assert!(!map.learn_codes(codes, &own).unwrap());
        None
    };
    for dictionary in 1..4 {
        assert_eq!(find(dictionary), None);
        let expected: Vec<u32> = (0..100)
            .map(|row| 10 * dictionary as u32 + row % 4)
            .collect();
        assert_eq!(find(dictionary), Some(expected));
    }
    assert_eq!(find(1), None);
}

/// Codes find factors that keep them apart, also when they differ in few bits.
#[test]
fn similar_codes_have_slots_of_their_own() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let parts = [part(SqlType::LONG), part(SqlType::LONG)];
    let random: Vec<[i64; 2]> = (0..64).map(|_| [rng.random(), rng.random()]).collect();
    for shift in 0..58 {
        for (name, key) in [
            (
                "first",
                &(|n: i64| [n << shift, 1]) as &dyn Fn(i64) -> [i64; 2],
            ),
            ("second", &|n| [1, n << shift]),
            ("both", &|n| [n << shift, n << shift]),
            ("halves", &|n| [(n & 7) << shift, (n >> 3) << shift]),
            ("random", &|n| random[n as usize]),
        ] {
            let row = |n| key(n).map(long).to_vec();
            let rows: Vec<Row> = (0..64).map(row).collect();
            let tas = TestAllocatorState::new();
            let mut tested = Tested::new(&parts, &tas).unwrap();
            // a few at a time, so that later ones meet those before; the first ones come twice
            for rows in rows.chunks(9).chain([&rows[..]]) {
                assert!(!tested.number_stored(rows, false, &mut rng));
            }
            assert!(
                tested.number_stored(&rows, false, &mut rng),
                "{name} {shift}"
            );
        }
    }
}

/// Verifies adaptive integer array limit lift:
/// - dense INT range > 1_048_576 (e.g. 0..1_200_000) promotes to `Index::Array` once array bytes
///   are no larger than hash lines for the present keys;
/// - adversarial sparse range `{0, 5_000_000}` stays in `Index::Lines` and never blows memory;
/// - tight `query_limit` keeps dense ranges bounded within the query limit.
#[test]
fn wave4a_adaptive_integer_array_limit_lift() {
    // 1. Adversarial sparse `{0, 5_000_000}` repeated 500_000 times must stay in `Index::Lines`.
    {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let shape = KeyShape::new(&[part(SqlType::INT)], &allocator).unwrap();
        let mut map = KeyMap::new(&shape, Tier::detect(), &allocator).unwrap();
        let mut stored = StoredKeys::new(shape.form(), &allocator);
        let batch: Vec<i32> = (0..BATCH_ROWS)
            .map(|i| if i % 2 == 0 { 0 } else { 5_000_000 })
            .collect();
        let mut numbers = vec![0u32; batch.len()];
        for _ in 0..250 {
            // SAFETY: `batch` holds `i32` keys.
            unsafe {
                stored.read(batch.as_ptr() as u64, 4, batch.len()).unwrap();
                map.number(&mut stored, &mut numbers).unwrap();
            }
        }
        assert_eq!(map.len(), 2);
        assert!(
            !map.is_array(),
            "sparse adversarial range must never allocate a multi-megabyte array"
        );
        assert!(
            tas.rss_mem_used() < 1 << 20,
            "sparse range allocated too much memory: {}",
            tas.rss_mem_used()
        );
    }

    // 2. Dense INT range `0..1_200_000` (needs 2M entries = 8 MiB array vs 16-32 MiB hash lines):
    //    must promote to `Index::Array` once enough distinct keys populate the range.
    {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let shape = KeyShape::new(&[part(SqlType::INT)], &allocator).unwrap();
        let mut map = KeyMap::new(&shape, Tier::detect(), &allocator).unwrap();
        let mut stored = StoredKeys::new(shape.form(), &allocator);
        let total = 1_200_000i32;
        let mut batch = vec![0i32; BATCH_ROWS];
        let mut numbers = vec![0u32; BATCH_ROWS];
        // Insert in two halves so the full range [0, 1_200_000) is visible from batch 0, then
        // fills densely up to 1_200_000 keys.
        let mut next = 0i32;
        while next < total {
            let len = BATCH_ROWS.min((total - next) as usize);
            for (i, slot) in batch[..len].iter_mut().enumerate() {
                *slot = if next == 0 && i == len - 1 {
                    total - 1
                } else {
                    next + i as i32
                };
            }
            // SAFETY: `batch` holds `i32` keys.
            unsafe {
                stored.read(batch.as_ptr() as u64, 4, len).unwrap();
                map.number(&mut stored, &mut numbers[..len]).unwrap();
            }
            next += len as i32;
        }
        // Push one more batch to trigger `begin_array` once `self.rows >= self.array_from`.
        for (i, slot) in batch.iter_mut().enumerate() {
            *slot = i as i32;
        }
        for _ in 0..256 {
            // SAFETY: `batch` holds `i32` keys.
            unsafe {
                stored.read(batch.as_ptr() as u64, 4, BATCH_ROWS).unwrap();
                map.number(&mut stored, &mut numbers).unwrap();
            }
            if map.is_array() {
                break;
            }
        }
        assert_eq!(map.len(), total as usize);
        assert!(
            map.is_array(),
            "dense 1.2M INT range must promote past old 1M MAX_LEN into Index::Array"
        );
    }

    // 3. Tight query limit keeps 1.2M dense range out of an 8 MiB array when limit is 64 MiB
    //    (64 MiB / 16 = 4 MiB max dense array).
    {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(64 << 20);
        let allocator = tas.allocator();
        let shape = KeyShape::new(&[part(SqlType::INT)], &allocator).unwrap();
        let mut map = KeyMap::new(&shape, Tier::detect(), &allocator).unwrap();
        let mut stored = StoredKeys::new(shape.form(), &allocator);
        let mut batch = vec![0i32; BATCH_ROWS];
        let mut numbers = vec![0u32; BATCH_ROWS];
        for start in (0..400_000i32).step_by(BATCH_ROWS) {
            let len = BATCH_ROWS.min((400_000 - start) as usize);
            for (i, slot) in batch[..len].iter_mut().enumerate() {
                *slot = if start == 0 && i == 0 {
                    1_200_000
                } else {
                    start + i as i32
                };
            }
            // SAFETY: `batch` holds `i32` keys.
            unsafe {
                stored.read(batch.as_ptr() as u64, 4, len).unwrap();
                map.number(&mut stored, &mut numbers[..len]).unwrap();
            }
        }
        assert!(
            !map.is_array(),
            "query_limit share must prevent 8 MiB array allocation under 64 MiB limit"
        );
    }
}

/// Regression test for `[H2]`: when `query_limit < 256 MiB * drivers` (`base_max_len < BASE_MAX_LEN`),
/// BOTH `Array::cover` and `fits_dense` / `is_array_candidate` must apply the density cost check in
/// the band `base_max_len < len <= BASE_MAX_LEN` so:
/// - sparse ranges (e.g. `{0, 524_288}`) stay in `Index::Lines` instead of allocating a 4 MiB array;
/// - dense ranges (`0..=524_288`) agree between `is_array_candidate` and `Array::cover` and promote.
#[test]
fn wave4a_query_limit_band_between_base_and_base_max_len() {
    // 64 MiB limit, count = 1:
    //   base_max_len  = 64 MiB / 64 / 4 = 262_144 entries (1 MiB)
    //   dense_max_len = 64 MiB / 16 / 4 = 1_048_576 entries (4 MiB)
    // Range `[0, 524_288]` needs `len = 1_048_576`, strictly between `base_max_len` and `BASE_MAX_LEN`.
    const LIMIT: usize = 64 << 20;
    const MAX_KEY: i32 = 524_288;

    // 1. Sparse `{0, 524_288}` repeated 500_000 times must stay in `Index::Lines` (not allocate 4 MiB).
    {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(LIMIT);
        let allocator = tas.allocator();
        let shape = KeyShape::new(&[part(SqlType::INT)], &allocator).unwrap();
        let mut map = KeyMap::new(&shape, Tier::detect(), &allocator).unwrap();
        let mut stored = StoredKeys::new(shape.form(), &allocator);
        let batch: Vec<i32> = (0..BATCH_ROWS)
            .map(|i| if i % 2 == 0 { 0 } else { MAX_KEY })
            .collect();
        let mut numbers = vec![0u32; batch.len()];
        for _ in 0..250 {
            // SAFETY: `batch` holds `i32` keys.
            unsafe {
                stored.read(batch.as_ptr() as u64, 4, batch.len()).unwrap();
                map.number(&mut stored, &mut numbers).unwrap();
            }
        }
        assert_eq!(map.len(), 2);
        assert!(
            !map.is_array(),
            "sparse range in (base_max_len, BASE_MAX_LEN] must not allocate a 4 MiB array"
        );
        assert!(
            !map.is_array_candidate(2),
            "is_array_candidate must reject sparse range in (base_max_len, BASE_MAX_LEN]"
        );
        assert!(
            tas.rss_mem_used() < 1 << 20,
            "sparse range exceeded 1 MiB: {}",
            tas.rss_mem_used()
        );
    }

    // 2. Dense `0..=524_288` (524_289 distinct keys: lines = 16 MiB >= array = 4 MiB):
    //    `is_array_candidate` must return `true` and `Array::cover` must promote to `Index::Array`.
    {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(LIMIT);
        let allocator = tas.allocator();
        let shape = KeyShape::new(&[part(SqlType::INT)], &allocator).unwrap();
        let mut map = KeyMap::new(&shape, Tier::detect(), &allocator).unwrap();
        let mut stored = StoredKeys::new(shape.form(), &allocator);
        let total = (MAX_KEY + 1) as usize;
        let mut batch = vec![0i32; BATCH_ROWS];
        let mut numbers = vec![0u32; BATCH_ROWS];
        let mut next = 0usize;
        while next < total {
            let len = BATCH_ROWS.min(total - next);
            for (i, slot) in batch[..len].iter_mut().enumerate() {
                *slot = if next == 0 && i == len - 1 {
                    MAX_KEY
                } else {
                    (next + i) as i32
                };
            }
            // SAFETY: `batch` holds `i32` keys.
            unsafe {
                stored.read(batch.as_ptr() as u64, 4, len).unwrap();
                map.number(&mut stored, &mut numbers[..len]).unwrap();
            }
            if next == 0 {
                // Range `[0, 524_288]` is now observed while still in `Index::Lines`.
                assert!(!map.is_array());
                assert!(
                    map.is_array_candidate(total),
                    "is_array_candidate must agree with Array::cover for dense range in (base_max_len, BASE_MAX_LEN]"
                );
            }
            next += len;
        }
        for (i, slot) in batch.iter_mut().enumerate() {
            *slot = i as i32;
        }
        for _ in 0..256 {
            // SAFETY: `batch` holds `i32` keys.
            unsafe {
                stored.read(batch.as_ptr() as u64, 4, BATCH_ROWS).unwrap();
                map.number(&mut stored, &mut numbers).unwrap();
            }
            if map.is_array() {
                break;
            }
        }
        assert_eq!(map.len(), total);
        assert!(
            map.is_array(),
            "dense 524K INT range in (base_max_len, BASE_MAX_LEN] must promote to Index::Array"
        );
    }
}

#[test]
fn find_integers_succeeds_after_few_new_keys_and_array_view_trimmed_is_exact() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let shape = KeyShape::new(&[part(SqlType::INT)], &allocator).unwrap();
    let mut map = KeyMap::new(&shape, Tier::detect(), &allocator).unwrap();
    let mut stored = StoredKeys::new(shape.form(), &allocator);

    // First batch inserts 4 keys (<= 8): `find_integers` must already work without waiting
    // for a zero-new-key batch (eliminating the coupon-collector cliff).
    let init = [100i32, 105, 110, 120];
    let mut out = [0u32; 4];
    // SAFETY: `init` holds 4 valid `i32` words.
    unsafe {
        stored.read(init.as_ptr() as u64, 4, init.len()).unwrap();
        map.number(&mut stored, &mut out).unwrap();
    }
    assert_eq!(map.added().len(), 4);
    assert!(map.is_array());
    let mut found = [99u32; 4];
    assert!(map.find_integers(&[120, 100, 110, 105], &mut found));
    assert_eq!(found, [3, 0, 2, 1]);
    // Missing key must still return false.
    assert!(!map.find_integers(&[100, 105, 110, 121], &mut found));

    // Verify O(1) `array_view_trimmed` matches exact occupied span [100..=120].
    let (trimmed, lo, hi) = map.array_view_trimmed().unwrap();
    let raw = map.array_view_raw().unwrap();
    assert_eq!(trimmed.first, 100);
    assert_eq!(trimmed.tickets.len(), 21);
    assert_eq!(hi - lo, 21);
    assert_eq!(raw.first.wrapping_add(lo as i64), 100);

    // Batch adding 12 new keys (> 8) still disables `find_integers` until growth slows down.
    let many: Vec<i32> = (200..212).collect();
    let mut many_out = vec![0u32; many.len()];
    // SAFETY: `many` holds valid `i32` words.
    unsafe {
        stored.read(many.as_ptr() as u64, 4, many.len()).unwrap();
        map.number(&mut stored, &mut many_out).unwrap();
    }
    assert_eq!(map.added().len(), 12);
    assert!(!map.find_integers(&[100, 200, 211, 120], &mut found));
}
