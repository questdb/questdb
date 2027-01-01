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

//! Keys of columns: how the values of a row become one word that a kernel compares, and
//! the hash that places it. Every kernel that brings equal keys together reads them
//! here, so that all hash a key alike.
//!
//! - Columns whose values take up to 8 bytes together are the word: the
//!   sign-extended value of one column, or the values of several side by side. Two
//!   words are equal exactly when the keys are. A row that keeps the word takes
//!   4 bytes for it when the values fit.
//! - The word of any other key, such as one of a VARCHAR or a UUID, is its 64-bit
//!   hash. The row keeps the values too, and a search compares them once their hashes
//!   agree.
//!
//! Every input of a kernel brings a key column in one type; the planner converts. Values
//! are equal when their bytes are, with `FLOAT` and `DOUBLE` keys canonicalized on read so
//! `-0.0` equals `+0.0` and all `NaN` bit patterns share the canonical quiet `NaN` bits;
//! NULL equals NULL unless a key column asks that NULL equals nothing.
//!
//! A key of microseconds also reads a column of nanoseconds. A time between two
//! microseconds has no value in that key: its row equals nothing, whatever NULL equals.
//!
//! # SYMBOL keys
//!
//! Two inputs may bring a SYMBOL column with a dictionary each. [`SymbolKeys`] tells
//! which one their keys then refer to. The first row that has a key translates it, through its
//! text, and the result is kept, so a kernel hashes no text per row. The drivers that look for
//! the keys of one build side or table share the results, see [`Translator`].
//!
//! # What the word of a key costs
//!
//! Instructions per row, estimates from the compiled loops, not measured:
//!
//! | loop | SSE2 | AVX2 | AVX-512 |
//! |---|---|---|---|
//! | a column of 4 bytes as the word | 1.0 | 0.5 | 0.25 |
//! | a column of 4 bytes beside others in the word | 2.5 | 1.0 | 0.5 |
//! | the rows of a LONG column whose NULL equals nothing | 4.4 | 1.4 | 0.6 |
//! | nanoseconds as microseconds | 22 | 7.1 | 1.8 |
//! | a column of up to 8 bytes in a hash | 5.0 | 2.0 | 1.0 |
//! | a column of 16 bytes in a hash | 10.5 | 4.8 | 2.1 |
//! | the end of a hash of columns | 6.0 | 2.5 | 1.3 |

mod codes;
mod symbols;
mod texts;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::array::{walk, Array};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{ColumnDesc, DictInput};
use crate::kernel::expr::types::{null_bytes, tag, SqlType};
use crate::kernel::expr::vector::{Value, Vector};
use crate::kernel::expr::view::{View, KEY_MASK};
use crate::kernel::group::dict_cache::{DictHashCache, MAX_DICT_CACHE_ENTRIES};
use crate::kernel::hash::{
    finish_columns, finish_hashes, fold_word, fold_words, hash_var, COLUMNS_SEED,
};
use crate::kernel::lists::{copied, renew_room, room_for, Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{
    pack_inline_text, ColumnReader, Field, RowLayout, MAX_INLINE_TEXT_BYTES,
};
use crate::kernel::simd::{dispatch, KeyRange, Simd, SimdTask, Tier, Words, CHUNK};
pub use codes::{Code, CodeFormat, KeyCodes, CODE_WORDS};
use std::hint::select_unpredictable;
use std::ops::{Deref, DerefMut};
use std::simd::cmp::SimdPartialEq;
use std::simd::num::{SimdFloat, SimdUint};
use std::simd::{f32x16, f64x8, u32x16, u64x8, u8x16, Select};
use std::slice;
pub use symbols::{
    has_place_for_each, BuildSymbols, Name, SymbolIndex, SymbolKeys, Translation, Translator,
};
pub(crate) use texts::{
    hash_utf8, hash_utf8_chunk, is_same_stored_inline_varchar,
    is_same_varchar_view_and_stored_inline, prefetch_inline_text_slot, word_of_utf8,
};

/// A column of a key.
#[derive(Copy, Clone, Debug)]
pub struct KeyPart {
    pub ty: SqlType,
    /// Whether NULL equals NULL, else it equals nothing.
    pub is_null_equal: bool,
}

/// What the word of a key is.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum KeyForm {
    /// The key itself, of which a row keeps 4 bytes.
    Word32,
    /// The key itself, of which a row keeps 8 bytes.
    Word64,
    /// The hash of the key.
    Hash,
}

impl KeyForm {
    /// The bytes of the word in a row.
    pub fn width(self) -> usize {
        match self {
            KeyForm::Word32 => 4,
            KeyForm::Word64 | KeyForm::Hash => 8,
        }
    }
}

/// A word as the rows of a table keep it.
pub trait StoredWord: Copy + Eq {
    fn of(word: u64) -> Self;

    /// The word a row keeps, as the key reader makes it.
    fn word(self) -> u64;

    /// # Safety
    /// A row lies at `row`.
    unsafe fn read(row: u64) -> Self;
}

impl StoredWord for u32 {
    #[inline(always)]
    fn of(word: u64) -> Self {
        word as u32
    }

    #[inline(always)]
    fn word(self) -> u64 {
        self as i32 as i64 as u64
    }

    #[inline(always)]
    unsafe fn read(row: u64) -> Self {
        // SAFETY: the word is the start of the row (caller).
        unsafe { (row as *const u32).read_unaligned() }
    }
}

impl StoredWord for u64 {
    #[inline(always)]
    fn of(word: u64) -> Self {
        word
    }

    #[inline(always)]
    fn word(self) -> u64 {
        self
    }

    #[inline(always)]
    unsafe fn read(row: u64) -> Self {
        // SAFETY: the word is the start of the row (caller).
        unsafe { (row as *const u64).read_unaligned() }
    }
}

/// Runs `$body` with `$W` as the word that rows of `$form` keep.
macro_rules! with_word {
    ($form:expr, $W:ident => $body:expr) => {
        match $form {
            $crate::kernel::key_columns::KeyForm::Word32 => {
                type $W = u32;
                $body
            }
            _ => {
                type $W = u64;
                $body
            }
        }
    };
}
pub(crate) use with_word;

/// What the columns of a key are.
pub struct KeyShape {
    columns: AcVec<KeyPart>,
    form: KeyForm,
}

impl KeyShape {
    pub fn new(keys: &[KeyPart], allocator: &QdbAllocator) -> KernelResult<Self> {
        Self::of(copied(keys, allocator)?)
    }

    pub fn of(columns: AcVec<KeyPart>) -> KernelResult<Self> {
        if columns.is_empty() {
            return Err(KernelError::invalid("a key without a column"));
        }
        // a value whose size varies fits in no word
        let widths = columns.iter().map(|key| match key.ty.is_variable() {
            true => 16,
            false => key.ty.fixed_width().unwrap_or(16),
        });
        let size: usize = widths.sum();
        let form = match size {
            0..=4 => KeyForm::Word32,
            5..=8 => KeyForm::Word64,
            _ => KeyForm::Hash,
        };
        Ok(Self { columns, form })
    }

    pub fn columns(&self) -> &[KeyPart] {
        &self.columns
    }

    pub fn form(&self) -> KeyForm {
        self.form
    }

    /// Whether some column has a NULL that equals NULL.
    pub fn has_equal_nulls(&self) -> bool {
        self.columns.iter().any(|column| column.is_null_equal)
    }

    /// The rows of a table of keys: the word, and behind a word that is a hash the values.
    /// Variable-width text keys (`VARCHAR`/`STRING`) of up to 12 bytes are stored inline in the
    /// 16-byte field slot with zero heap or arena allocation.
    pub fn layout(&self, allocator: &QdbAllocator) -> KernelResult<RowLayout> {
        let columns = self.columns.iter().enumerate();
        let types = columns.map(|(at, column)| (column.ty, self.offset(at)));
        let mut layout = RowLayout::new(self.form.width(), types, allocator)?;
        layout.enable_inline_texts();
        Ok(layout)
    }

    /// Where the value of the key column `index` lies in the word, when the word is
    /// the key.
    pub fn offset(&self, index: usize) -> Option<usize> {
        if self.form == KeyForm::Hash {
            return None;
        }
        let before = self.columns.get(..index)?;
        Some(
            before
                .iter()
                .filter_map(|column| column.ty.fixed_width())
                .sum(),
        )
    }

    /// The word of an integer key that means NULL, which lies far from the others.
    pub fn sentinel(&self) -> i64 {
        match self.columns.first().map(|column| column.ty.tag()) {
            Some(tag::INT | tag::SYMBOL) if self.columns.len() == 1 => i32::MIN as i64,
            _ => i64::MIN,
        }
    }
}

/// The words of a batch of keys, and their hashes. Its lists are as long as the largest batch
/// that needed them.
pub struct KeyWords {
    form: KeyForm,
    rows: usize,
    /// The words, a chunk at a time, each padded, see [`Words`].
    words: AcVec<Words>,
    /// The hashes of the words, once [`KeyWords::hash`] ran. Unused when the words are
    /// hashes.
    hashes: AcVec<Words>,
    is_hashed: bool,
    /// The values of the keys, once `has_pairs`. This list has whole chunks and is as long as the
    /// largest batch yet: a batch that began it anew would write each pair twice.
    pairs: AcVec<[u64; 2]>,
    /// Whether [`Keys::read_pairs`] ran for this batch.
    has_pairs: bool,
}

impl Renew for KeyWords {
    fn renew(&mut self, excess: &mut Excess) {
        (self.rows, self.is_hashed) = (0, false);
        self.words.renew(excess);
        self.hashes.renew(excess);
        self.pairs.renew(excess);
    }
}

impl KeyWords {
    fn new(form: KeyForm, allocator: &QdbAllocator) -> Self {
        Self {
            form,
            rows: 0,
            words: AcVec::new_in(allocator.clone()),
            hashes: AcVec::new_in(allocator.clone()),
            is_hashed: false,
            pairs: AcVec::new_in(allocator.clone()),
            has_pairs: false,
        }
    }

    /// Begins a batch of `rows` rows, at most [`BATCH_ROWS`], and returns the words to
    /// fill.
    fn begin(&mut self, rows: usize) -> KernelResult<&mut [u64]> {
        self.rows = 0;
        self.is_hashed = false;
        self.has_pairs = false;
        make_chunks(&mut self.words, rows)?;
        self.rows = rows;
        // SAFETY: as for `flat`, and the chunks have as many words.
        Ok(unsafe { slice::from_raw_parts_mut(self.words.as_mut_ptr() as *mut u64, rows) })
    }

    /// Ends the batch, whose words are written.
    fn end(&mut self) {
        if let Some(last) = self.rows.checked_sub(1) {
            let len = last % CHUNK + 1;
            if let Some(chunk) = self.words.get_mut(last / CHUNK) {
                chunk.pad(len);
            }
        }
    }

    pub fn form(&self) -> KeyForm {
        self.form
    }

    /// The number of rows.
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// The word of each row.
    pub fn words(&self) -> &[u64] {
        flat(&self.words, self.rows)
    }

    /// The words, a chunk of rows at a time.
    pub fn chunks(&self) -> &[Words] {
        &self.words
    }

    /// Hashes the keys, for a kernel that places them by their hash.
    pub fn hash(&mut self, tier: Tier) -> KernelResult<()> {
        if self.is_hashed || self.form == KeyForm::Hash {
            return Ok(());
        }
        make_chunks(&mut self.hashes, self.rows)?;
        let task = HashWords {
            words: &self.words,
            hashes: &mut self.hashes,
            rows: self.rows,
        };
        dispatch(tier, task);
        self.is_hashed = true;
        Ok(())
    }

    /// The hashes, a chunk of rows at a time, none before [`KeyWords::hash`].
    pub fn hash_chunks(&self) -> &[Words] {
        match self.form {
            KeyForm::Hash => &self.words,
            _ if self.is_hashed => &self.hashes,
            _ => &[],
        }
    }

    /// The values of the key of each row, and others behind the last one. None before
    /// [`Keys::read_pairs`].
    pub fn pairs(&self) -> &[[u64; 2]] {
        if self.has_pairs {
            &self.pairs
        } else {
            &[]
        }
    }

    /// The hash of each row, none before [`KeyWords::hash`].
    pub fn hashes(&self) -> &[u64] {
        flat(self.hash_chunks(), self.rows)
    }
}

/// Makes `chunks` hold `rows` words at least.
fn make_chunks(chunks: &mut AcVec<Words>, rows: usize) -> KernelResult<()> {
    let count = rows.div_ceil(CHUNK);
    if chunks.len() < count {
        chunks.resize_with(count, Words::new)?;
    }
    Ok(())
}

/// Where the values of a row of keys begin, behind a hash.
const PAIR_AT: usize = 8;

/// Whether the values of the rows of `layout` take at most 16 bytes behind a hash, and none
/// lies elsewhere, so that two keys are equal when these bytes are: a *pair* of words.
pub fn is_pair(layout: &RowLayout) -> bool {
    let is_inside = |field: &Field| {
        !field.ty.is_variable()
            && field.offset >= PAIR_AT
            && field.offset + field.width <= PAIR_AT + size_of::<[u64; 2]>()
    };
    layout.fields().iter().all(is_inside)
}

/// Fast-path hash specialization for common hashless compact pair layouts (G-3).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum PairHashKind {
    /// Two columns: 8B at shifted offset 0, then 4B at shifted offset 8 (e.g., `(LONG, INT/IPv4)`).
    U64U32,
    /// Two columns: 4B at shifted offset 8, then 8B at shifted offset 0 (e.g., `(INT/IPv4, LONG)`).
    U32U64,
    /// Two columns: 8B at shifted offset 0, then 8B at shifted offset 8 (e.g., `(LONG, LONG)`), or single 16B (`UUID`/`LONG128`).
    U64U64,
    /// Three 4B columns in offset order 0, 4, 8 (e.g., `(INT, INT, INT)`).
    U32U32U32,
    /// Arbitrary combination of fixed-width columns summing to `<= 16` bytes.
    Generic,
}

/// Compact hash and byte-mask descriptor for a hashless fixed-width inline pair key (`<= 16` bytes
/// packed at row offset `0..key_end`), producing hashes bit-for-bit identical to
/// [`KeyReader::fill_words`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CompactPairHash {
    /// Bitmask over `[u64; 2]` keeping `0xFF` for key field bytes and `0x00` for padding/arg bytes.
    pub pair_mask: [u64; 2],
    /// `(shifted_offset, width)` of each key column in `KeyShape::columns()` fold order.
    fields: [(u8, u8); 16],
    /// Number of active entries in `fields`.
    len: u8,
    fast_kind: PairHashKind,
}

impl CompactPairHash {
    /// Builds a descriptor from a `KeyForm::Hash` layout satisfying [`is_pair`].
    pub fn from_pair_layout(layout: &RowLayout) -> Self {
        debug_assert!(is_pair(layout));
        let mut mask_bytes = [0u8; 16];
        let mut fields = [(0u8, 0u8); 16];
        let mut len = 0usize;
        for field in layout.fields() {
            let off = field.offset - PAIR_AT;
            debug_assert!(off + field.width <= 16 && len < 16);
            fields[len] = (off as u8, field.width as u8);
            len += 1;
            for b in &mut mask_bytes[off..off + field.width] {
                *b = 0xFF;
            }
        }
        let pair_mask = [
            u64::from_le_bytes(mask_bytes[0..8].try_into().unwrap_or([0; 8])),
            u64::from_le_bytes(mask_bytes[8..16].try_into().unwrap_or([0; 8])),
        ];
        let fast_kind = match &fields[..len] {
            [(0, 8), (8, 4)] => PairHashKind::U64U32,
            [(8, 4), (0, 8)] => PairHashKind::U32U64,
            [(0, 8), (8, 8)] | [(0, 16)] => PairHashKind::U64U64,
            [(0, 4), (4, 4), (8, 4)] => PairHashKind::U32U32U32,
            _ => PairHashKind::Generic,
        };
        Self { pair_mask, fields, len: len as u8, fast_kind }
    }

    /// Masks raw `[u64; 2]` bytes from offset `0..16` of a compact pair row into the canonical
    /// zero-padded pair key (clearing any argument or alignment padding bytes).
    #[inline(always)]
    pub fn mask_pair(&self, raw: [u64; 2]) -> [u64; 2] {
        [raw[0] & self.pair_mask[0], raw[1] & self.pair_mask[1]]
    }

    /// Computes the exact 64-bit hash of a canonical masked pair key, bit-for-bit identical to
    /// [`KeyReader::fill_words`].
    #[inline(always)]
    pub fn hash_pair(&self, pair: [u64; 2]) -> u64 {
        match self.fast_kind {
            PairHashKind::U64U32 => {
                let h = fold_word(COLUMNS_SEED, pair[0]);
                finish_columns(fold_word(h, pair[1] as u32 as u64))
            }
            PairHashKind::U32U64 => {
                let h = fold_word(COLUMNS_SEED, pair[1] as u32 as u64);
                finish_columns(fold_word(h, pair[0]))
            }
            PairHashKind::U64U64 => {
                let h = fold_word(COLUMNS_SEED, pair[0]);
                finish_columns(fold_word(h, pair[1]))
            }
            PairHashKind::U32U32U32 => {
                let h = fold_word(COLUMNS_SEED, pair[0] as u32 as u64);
                let h = fold_word(h, pair[0] >> 32);
                finish_columns(fold_word(h, pair[1] as u32 as u64))
            }
            PairHashKind::Generic => {
                let b0 = pair[0].to_le_bytes();
                let b1 = pair[1].to_le_bytes();
                let mut flat = [0u8; 16];
                flat[..8].copy_from_slice(&b0);
                flat[8..].copy_from_slice(&b1);
                let mut h = COLUMNS_SEED;
                for &(off, width) in &self.fields[..self.len as usize] {
                    let o = off as usize;
                    match width {
                        1 => h = fold_word(h, flat[o] as u64),
                        2 => {
                            h = fold_word(h, u16::from_le_bytes([flat[o], flat[o + 1]]) as u64);
                        }
                        4 => {
                            let v = u32::from_le_bytes([
                                flat[o],
                                flat[o + 1],
                                flat[o + 2],
                                flat[o + 3],
                            ]);
                            h = fold_word(h, v as u64);
                        }
                        8 => {
                            let v = u64::from_le_bytes([
                                flat[o],
                                flat[o + 1],
                                flat[o + 2],
                                flat[o + 3],
                                flat[o + 4],
                                flat[o + 5],
                                flat[o + 6],
                                flat[o + 7],
                            ]);
                            h = fold_word(h, v);
                        }
                        16 => {
                            h = fold_word(fold_word(h, pair[0]), pair[1]);
                        }
                        _ => {}
                    }
                }
                finish_columns(h)
            }
        }
    }

    /// Computes exact 64-bit hashes for 8 canonical masked pairs in parallel using 8-lane SIMD
    /// `fold_words` + `finish_hashes`, bit-for-bit identical to [`Self::hash_pair`].
    #[inline(always)]
    pub fn hash_pairs_8(&self, pairs: &[[u64; 2]; 8]) -> [u64; 8] {
        let seed = u64x8::splat(COLUMNS_SEED);
        match self.fast_kind {
            PairHashKind::U64U32 => {
                let w0 = u64x8::from_array([
                    pairs[0][0],
                    pairs[1][0],
                    pairs[2][0],
                    pairs[3][0],
                    pairs[4][0],
                    pairs[5][0],
                    pairs[6][0],
                    pairs[7][0],
                ]);
                let w1 = u64x8::from_array([
                    pairs[0][1] as u32 as u64,
                    pairs[1][1] as u32 as u64,
                    pairs[2][1] as u32 as u64,
                    pairs[3][1] as u32 as u64,
                    pairs[4][1] as u32 as u64,
                    pairs[5][1] as u32 as u64,
                    pairs[6][1] as u32 as u64,
                    pairs[7][1] as u32 as u64,
                ]);
                finish_hashes(fold_words(fold_words(seed, w0), w1)).to_array()
            }
            PairHashKind::U32U64 => {
                let w0 = u64x8::from_array([
                    pairs[0][1] as u32 as u64,
                    pairs[1][1] as u32 as u64,
                    pairs[2][1] as u32 as u64,
                    pairs[3][1] as u32 as u64,
                    pairs[4][1] as u32 as u64,
                    pairs[5][1] as u32 as u64,
                    pairs[6][1] as u32 as u64,
                    pairs[7][1] as u32 as u64,
                ]);
                let w1 = u64x8::from_array([
                    pairs[0][0],
                    pairs[1][0],
                    pairs[2][0],
                    pairs[3][0],
                    pairs[4][0],
                    pairs[5][0],
                    pairs[6][0],
                    pairs[7][0],
                ]);
                finish_hashes(fold_words(fold_words(seed, w0), w1)).to_array()
            }
            PairHashKind::U64U64 => {
                let w0 = u64x8::from_array([
                    pairs[0][0],
                    pairs[1][0],
                    pairs[2][0],
                    pairs[3][0],
                    pairs[4][0],
                    pairs[5][0],
                    pairs[6][0],
                    pairs[7][0],
                ]);
                let w1 = u64x8::from_array([
                    pairs[0][1],
                    pairs[1][1],
                    pairs[2][1],
                    pairs[3][1],
                    pairs[4][1],
                    pairs[5][1],
                    pairs[6][1],
                    pairs[7][1],
                ]);
                finish_hashes(fold_words(fold_words(seed, w0), w1)).to_array()
            }
            PairHashKind::U32U32U32 => {
                let w0 = u64x8::from_array([
                    pairs[0][0] as u32 as u64,
                    pairs[1][0] as u32 as u64,
                    pairs[2][0] as u32 as u64,
                    pairs[3][0] as u32 as u64,
                    pairs[4][0] as u32 as u64,
                    pairs[5][0] as u32 as u64,
                    pairs[6][0] as u32 as u64,
                    pairs[7][0] as u32 as u64,
                ]);
                let w1 = u64x8::from_array([
                    pairs[0][0] >> 32,
                    pairs[1][0] >> 32,
                    pairs[2][0] >> 32,
                    pairs[3][0] >> 32,
                    pairs[4][0] >> 32,
                    pairs[5][0] >> 32,
                    pairs[6][0] >> 32,
                    pairs[7][0] >> 32,
                ]);
                let w2 = u64x8::from_array([
                    pairs[0][1] as u32 as u64,
                    pairs[1][1] as u32 as u64,
                    pairs[2][1] as u32 as u64,
                    pairs[3][1] as u32 as u64,
                    pairs[4][1] as u32 as u64,
                    pairs[5][1] as u32 as u64,
                    pairs[6][1] as u32 as u64,
                    pairs[7][1] as u32 as u64,
                ]);
                finish_hashes(fold_words(fold_words(fold_words(seed, w0), w1), w2)).to_array()
            }
            PairHashKind::Generic => [
                self.hash_pair(pairs[0]),
                self.hash_pair(pairs[1]),
                self.hash_pair(pairs[2]),
                self.hash_pair(pairs[3]),
                self.hash_pair(pairs[4]),
                self.hash_pair(pairs[5]),
                self.hash_pair(pairs[6]),
                self.hash_pair(pairs[7]),
            ],
        }
    }
}

/// Computes the 64-bit hashes of `rows` (`<= CHUNK`) contiguous hashless compact pair rows
/// starting at `start` (`stride >= 16`), matching [`KeyReader::fill_words`] bit for bit.
///
/// # Safety
/// `start` holds `rows` readable rows `stride` bytes apart (`stride >= 16`).
pub unsafe fn hash_compact_pair_rows(
    tier: Tier,
    start: u64,
    stride: usize,
    rows: usize,
    desc: &CompactPairHash,
    hashes: &mut [u64; CHUNK],
) {
    struct Task<'a> {
        start: u64,
        stride: usize,
        desc: CompactPairHash,
        hashes: &'a mut [u64],
    }

    impl SimdTask for Task<'_> {
        type Output = ();

        #[inline(always)]
        fn run<S: Simd>(self, _simd: S) {
            let Self { start, stride, desc, hashes } = self;
            let n = hashes.len();
            let s = stride as u64;
            let mut p = start;
            let mut i = 0;
            while i + 8 <= n {
                // SAFETY: `i + 8 <= n`; caller guarantees `stride >= 16` readable bytes per row.
                let batch = unsafe {
                    [
                        desc.mask_pair((p as *const [u64; 2]).read_unaligned()),
                        desc.mask_pair(((p + s) as *const [u64; 2]).read_unaligned()),
                        desc.mask_pair(((p + 2 * s) as *const [u64; 2]).read_unaligned()),
                        desc.mask_pair(((p + 3 * s) as *const [u64; 2]).read_unaligned()),
                        desc.mask_pair(((p + 4 * s) as *const [u64; 2]).read_unaligned()),
                        desc.mask_pair(((p + 5 * s) as *const [u64; 2]).read_unaligned()),
                        desc.mask_pair(((p + 6 * s) as *const [u64; 2]).read_unaligned()),
                        desc.mask_pair(((p + 7 * s) as *const [u64; 2]).read_unaligned()),
                    ]
                };
                let hs = desc.hash_pairs_8(&batch);
                hashes[i..i + 8].copy_from_slice(&hs);
                p += 8 * s;
                i += 8;
            }
            while i < n {
                // SAFETY: `i < n`.
                let raw = unsafe { (p as *const [u64; 2]).read_unaligned() };
                hashes[i] = desc.hash_pair(desc.mask_pair(raw));
                p += s;
                i += 1;
            }
        }
    }

    let len = rows.min(CHUNK);
    if len > 0 {
        dispatch(
            tier,
            Task {
                start,
                stride,
                desc: *desc,
                hashes: &mut hashes[..len],
            },
        );
    }
}

/// The values of a key whose row, of a layout that [`is_pair`], lies at `row`.
///
/// # Safety
/// [`Keys::store`] wrote the row.
#[inline(always)]
pub unsafe fn read_pair(row: u64) -> [u64; 2] {
    // SAFETY: the values lie in the row, or space of it that `store` zeroed.
    unsafe { ((row as usize + PAIR_AT) as *const [u64; 2]).read_unaligned() }
}

/// A batch of keys, of the columns of an input or of the rows of a table.
pub trait Keys: DerefMut<Target = KeyWords> {
    /// Fills [`KeyWords::pairs`], when the keys have a layout that [`is_pair`]: the values of
    /// each key as they lie in a row.
    fn read_pairs(&mut self, layout: &RowLayout, tier: Tier) -> KernelResult<()>;

    /// Whether the key of each row equals none, whatever its words say, or `None` when that
    /// of no row does.
    fn unequal(&self) -> Option<&[bool]>;

    /// Clears `is_equal[i]` where the key of the row `at[i]` of the batch differs from
    /// that of the table's row at `rows[i]`, whose words are equal hashes.
    ///
    /// # Safety
    /// The batch has the rows `at`. Those of the table have the layout `layout`, whose first
    /// values are the key columns, and their texts are readable, as are those of the batch.
    unsafe fn compare(
        &self,
        layout: &RowLayout,
        tier: Tier,
        at: &[u32],
        rows: &[u64],
        is_equal: &mut [bool],
    ) -> KernelResult<()>;

    /// [`Keys::compare`] for rows whose texts lie apart outside the caches: it asks for their
    /// memory ahead.
    ///
    /// # Safety
    /// As for [`Keys::compare`].
    unsafe fn compare_far(
        &self,
        layout: &RowLayout,
        tier: Tier,
        at: &[u32],
        rows: &[u64],
        is_equal: &mut [bool],
    ) -> KernelResult<()> {
        let chunks = at.chunks(CHUNK).zip(rows.chunks(CHUNK));
        for ((at, rows), is_equal) in chunks.zip(is_equal.chunks_mut(CHUNK)) {
            // SAFETY: forwarded to the caller, in both calls.
            unsafe {
                prefetch_texts(layout, rows);
                self.compare(layout, tier, at, rows, is_equal)?;
            }
        }
        Ok(())
    }

    /// Writes the values of the key of the row `at[i]` of the batch to the row at
    /// `rows[i]`. Texts that do not last go to `arena`, or stay in the batch when there is none.
    ///
    /// # Safety
    /// The batch has the rows `at`. Those written have the layout `layout`, whose first values
    /// are the key columns, and no one else reads or writes them. The texts of the batch are
    /// readable.
    unsafe fn write(
        &self,
        layout: &RowLayout,
        at: &[u32],
        rows: &[u64],
        arena: Option<&mut Arena>,
    ) -> KernelResult<()>;

    /// Writes the key of the row `at[i]` of the batch to the row of a table of keys at
    /// `rows[i]`: the word, and behind a hash the values, as [`Keys::write`] does.
    ///
    /// # Safety
    /// As for [`Keys::write`], and the layout is that of [`KeyShape::layout`].
    unsafe fn store(
        &self,
        layout: &RowLayout,
        at: &[u32],
        rows: &[u64],
        arena: Option<&mut Arena>,
    ) -> KernelResult<()> {
        // SAFETY: a row starts with its word, and the rest is forwarded to the caller, in this
        // block.
        unsafe {
            let words = self.words();
            with_word!(self.form(), W => {
                for (&at, &row) in at.iter().zip(rows) {
                    (row as *mut W).write_unaligned(W::of(value_of(words, at)));
                }
            });
            if self.form() != KeyForm::Hash {
                return Ok(());
            }
            if self.pairs().is_empty() {
                if is_pair(layout) {
                    // the bytes that no value takes
                    for &row in rows {
                        ((row as usize + PAIR_AT) as *mut [u64; 2]).write_unaligned([0; 2]);
                    }
                }
                return self.write(layout, at, rows, arena);
            }
            write_each(self.pairs(), at, rows, PAIR_AT);
        }
        Ok(())
    }
}

/// Deferred single-key [`layout::DICT`] column handed from [`KeyReader::read_columns`] to
/// `Groups::find` (`DictGroupCache`), or materialized lazily by [`KeyReader::fill_words`].
#[derive(Copy, Clone)]
pub(crate) struct PendingDict {
    pub desc: ColumnDesc,
    pub column: u32,
    pub rows: usize,
}

/// Lazily boxed dictionary scratch state for [`KeyReader`], allocated only when a `layout::DICT`
/// batch arrives so non-dictionary queries pay zero inline struct overhead.
struct KeyDictState {
    /// Deferred single-key `layout::DICT` batch for `DictGroupCache`.
    pending_dict: Option<PendingDict>,
    /// Per-column RG hash caches for `VARCHAR` `layout::DICT` keys (lazily allocated).
    dict_hashes: AcVec<DictHashCache>,
    /// Per-column dense `i32` codes of the current batch when `dict_batch[col]` is `Some`.
    dict_codes: AcVec<AcVec<i32>>,
    /// `(dict_id, dict_len)` of the current batch per column when using `dict_hashes`.
    dict_batch: AcVec<Option<(u64, u32)>>,
}

impl Renew for KeyDictState {
    fn renew(&mut self, excess: &mut Excess) {
        self.pending_dict = None;
        for cache in self.dict_hashes.iter_mut() {
            cache.renew(excess);
        }
        renew_room(&mut self.dict_hashes, excess);
        for codes in self.dict_codes.iter_mut() {
            codes.renew(excess);
        }
        renew_room(&mut self.dict_codes, excess);
        self.dict_batch.renew(excess);
    }
}

impl KeyDictState {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            pending_dict: None,
            dict_hashes: AcVec::new_in(allocator.clone()),
            dict_codes: AcVec::new_in(allocator.clone()),
            dict_batch: AcVec::new_in(allocator.clone()),
        }
    }
}

/// The keys of a batch of columns.
pub struct KeyReader {
    words: KeyWords,
    readers: AcVec<ColumnReader>,
    /// Whether the key of a row equals none, because of a NULL, of a time between two
    /// microseconds, which reads as NULL, or of a text that a symbol map lacks. Empty when no
    /// column has such keys.
    is_unequal: AcVec<bool>,
    has_unequal: bool,
    translations: AcVec<Translation>,
    /// Whether the texts of each column outlast the batch where they are, see
    /// [`KeyReader::leave_texts`].
    is_lasting: AcVec<bool>,
    /// Lazily allocated `layout::DICT` caches and deferred descriptor.
    dict_state: Option<Box<KeyDictState, QdbAllocator>>,
    codes: KeyCodes,
}

impl Renew for KeyReader {
    fn renew(&mut self, excess: &mut Excess) {
        self.words.renew(excess);
        self.codes.renew(excess);
        self.readers.iter_mut().for_each(|own| own.renew(excess));
        self.is_unequal.renew(excess);
        self.has_unequal = false;
        let translations = self.translations.iter_mut();
        translations.for_each(|own| own.renew(excess));
        self.is_lasting.renew(excess);
        if let Some(state) = &mut self.dict_state {
            state.renew(excess);
            if excess.takes(size_of::<KeyDictState>()) {
                self.dict_state = None;
            }
        }
    }
}

impl KeyReader {
    pub fn new(shape: &KeyShape, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut reader = Self {
            words: KeyWords::new(shape.form, allocator),
            readers: AcVec::with_capacity_in(shape.columns.len(), allocator.clone())?,
            is_unequal: AcVec::new_in(allocator.clone()),
            has_unequal: false,
            translations: AcVec::new_in(allocator.clone()),
            is_lasting: AcVec::new_in(allocator.clone()),
            dict_state: None,
            codes: KeyCodes::new(allocator),
        };
        for column in shape.columns.iter() {
            reader
                .readers
                .push(ColumnReader::new(column.ty, allocator)?)?;
            reader.translations.push(Translation::new(allocator))?;
        }
        Ok(reader)
    }

    /// Fixed bytes owned by a renewed boxed [`KeyReader`] that dropping it releases.
    pub fn base_bytes(&self) -> usize {
        size_of::<Self>()
            + self.readers.capacity() * size_of::<ColumnReader>()
            + self.translations.capacity() * size_of::<Translation>()
    }

    /// Reads the keys of `rows` rows, at most [`BATCH_ROWS`], and returns the error of
    /// the first row whose key failed. `own` has the index of each key column in
    /// `columns`.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`].
    pub unsafe fn read(
        &mut self,
        shape: &KeyShape,
        columns: &[ColumnDesc],
        own: &[u32],
        rows: usize,
        symbols: SymbolKeys,
        tier: Tier,
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller.
        let failure = unsafe { self.read_columns_inner(shape, columns, own, rows, tier, false) }?;
        self.fill_words(rows, symbols, tier)?;
        Ok(failure)
    }

    /// As [`KeyReader::read`], but leaves the words to a call of [`KeyReader::fill_words`], which
    /// [`KeyReader::integers`] or `Groups::find_dict` may spare.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`].
    pub unsafe fn read_columns(
        &mut self,
        shape: &KeyShape,
        columns: &[ColumnDesc],
        own: &[u32],
        rows: usize,
        tier: Tier,
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller.
        unsafe { self.read_columns_inner(shape, columns, own, rows, tier, true) }
    }

    /// Has the keys of the next batches point at the texts of the columns that `lasting` flags,
    /// one byte for each column of a batch or none, instead of copies: their memory stays readable
    /// for as long as the keys. `own` has the index of each key column.
    pub fn leave_texts(&mut self, own: &[u32], lasting: &[u8]) -> KernelResult<()> {
        self.is_lasting.clear();
        let is_lasting = |&column: &u32| lasting.get(column as usize).is_some_and(|&flag| flag > 0);
        self.is_lasting.extend(own.iter().map(is_lasting))?;
        Ok(())
    }

    /// The codes of the keys of a batch, which it need not have, and which no other call reads.
    /// They let a map find the keys before [`KeyReader::read_columns`].
    pub fn codes(&mut self) -> &mut KeyCodes {
        &mut self.codes
    }

    /// Shared column-reading implementation for [`KeyReader::read`] and [`KeyReader::read_columns`].
    ///
    /// # Safety
    /// As for [`ColumnReader::read`].
    unsafe fn read_columns_inner(
        &mut self,
        shape: &KeyShape,
        columns: &[ColumnDesc],
        own: &[u32],
        rows: usize,
        tier: Tier,
        defer_single_dict: bool,
    ) -> KernelResult<Option<CellError>> {
        let mut failure: Option<CellError> = None;
        self.is_unequal.clear();
        self.has_unequal = false;
        if let Some(state) = &mut self.dict_state {
            state.pending_dict = None;
            for batch in state.dict_batch.iter_mut() {
                *batch = None;
            }
        }
        // Defer single-key `layout::DICT` materialization so `Groups::find` can run
        // `DictGroupCache` directly over `i32` codes with a single `DictInput::parse` per batch.
        if defer_single_dict && self.readers.len() == 1 && shape.columns[0].is_null_equal {
            if let Some(&column) = own.first() {
                let desc = *columns.get(column as usize).ok_or_else(|| {
                    KernelError::invalid(format!("a batch without its key column {column}"))
                })?;
                let ty = self.readers[0].ty();
                if DictInput::is_cache_eligible(&desc, ty, MAX_DICT_CACHE_ENTRIES) {
                    let state = ensure_key_dict(&mut self.dict_state, self.is_unequal.allocator())?;
                    state.pending_dict = Some(PendingDict { desc, column, rows });
                    return Ok(None);
                }
            }
        }
        let col_count = self.readers.len();
        let form = self.words.form;
        for (at, (reader, &column)) in self.readers.iter_mut().zip(own).enumerate() {
            let mut desc = *columns.get(column as usize).ok_or_else(|| {
                KernelError::invalid(format!("a batch without its key column {column}"))
            })?;
            let is_finer = reader.ty() == SqlType::TIMESTAMP_MICRO
                && desc.ty == SqlType::TIMESTAMP_NANO.code();
            if is_finer {
                // both are a LONG with the same NULL
                desc.ty = reader.ty().code();
            }
            if !is_finer
                && form == KeyForm::Hash
                && reader.ty() == SqlType::VARCHAR
                && DictInput::is_cache_eligible(&desc, SqlType::VARCHAR, MAX_DICT_CACHE_ENTRIES)
            {
                let allocator = self.is_unequal.allocator();
                let state = ensure_key_dict(&mut self.dict_state, allocator)?;
                ensure_dict_slots(
                    col_count,
                    allocator,
                    &mut state.dict_hashes,
                    &mut state.dict_codes,
                    &mut state.dict_batch,
                )?;
                // Single `DictInput::parse` and single pass populating both views and `i32` codes.
                // SAFETY: forwarded to the caller.
                let info = unsafe {
                    reader.read_dict_varchar_with_codes(
                        &desc,
                        column,
                        rows,
                        &mut state.dict_codes[at],
                    )
                }?;
                state.dict_batch[at] = Some(info);
            } else {
                // SAFETY: forwarded to the caller.
                unsafe { reader.read(&desc, column, rows, tier) }?;
                match reader.ty() {
                    SqlType::FLOAT => canonicalize_f32_reader(reader, tier)?,
                    SqlType::DOUBLE => canonicalize_f64_reader(reader, tier)?,
                    _ => {}
                }
            }
            if is_finer {
                self.is_unequal.resize(rows, false)?;
                let times = reader.values_mut()?;
                let is_unequal = &mut self.is_unequal;
                self.has_unequal |= dispatch(tier, ToMicros { times, is_unequal });
            }
            let first = reader.errors().iter().min_by_key(|error| error.row);
            failure = match (failure, first) {
                (Some(known), Some(first)) if first.row >= known.row => Some(known),
                (known, first) => first.copied().or(known),
            };
        }
        // a NULL that equals nothing
        let columns = shape.columns.iter().zip(self.readers.iter());
        for (column, reader) in columns.filter(|(column, _)| !column.is_null_equal) {
            self.is_unequal.resize(rows, false)?;
            let task = MarkNulls {
                values: Column::of(reader.vector(), column.ty)?,
                ty: column.ty,
                is_null: &mut self.is_unequal,
            };
            self.has_unequal |= dispatch(tier, task)?;
        }
        Ok(failure)
    }

    /// Takes any deferred single-key [`layout::DICT`] descriptor stashed by
    /// [`KeyReader::read_columns`].
    pub(crate) fn has_pending_dict(&self) -> bool {
        self.dict_state
            .as_ref()
            .is_some_and(|state| state.pending_dict.is_some())
    }

    pub(crate) fn take_pending_dict(&mut self) -> Option<PendingDict> {
        self.dict_state
            .as_mut()
            .and_then(|state| state.pending_dict.take())
    }

    /// The SQL type of the single key column.
    pub(crate) fn single_ty(&self) -> SqlType {
        self.readers[0].ty()
    }

    /// Reads a synthetic single-column [`layout::DICT`] batch (the unique missed codes from
    /// `DictGroupCache` Pass 2) and fills its key words.
    ///
    /// # Safety
    /// As for [`KeyReader::read`].
    pub(crate) unsafe fn read_single_dict(
        &mut self,
        desc: &ColumnDesc,
        column: u32,
        rows: usize,
        tier: Tier,
    ) -> KernelResult<()> {
        debug_assert_eq!(self.readers.len(), 1);
        if let Some(state) = &mut self.dict_state {
            state.pending_dict = None;
            for batch in state.dict_batch.iter_mut() {
                *batch = None;
            }
        }
        self.is_unequal.clear();
        self.has_unequal = false;
        // SAFETY: forwarded to the caller.
        unsafe { self.readers[0].read(desc, column, rows, tier) }?;
        match self.readers[0].ty() {
            SqlType::FLOAT => canonicalize_f32_reader(&mut self.readers[0], tier)?,
            SqlType::DOUBLE => canonicalize_f64_reader(&mut self.readers[0], tier)?,
            _ => {}
        }
        self.fill_words(rows, SymbolKeys::Own, tier)
    }

    /// Forgets the symbols it translated, before the first batch that probes another
    /// table.
    pub fn forget_symbols(&mut self) {
        self.translations.iter_mut().for_each(Translation::forget);
    }

    /// The columns of the key, as [`KeyReader::read`] left them.
    pub fn columns_mut(&mut self) -> &mut [ColumnReader] {
        &mut self.readers
    }

    /// The key of each row, if it is an integer of 4 bytes that equals itself: the word without its
    /// upper half, which only repeats the sign. That of a SYMBOL is of the dictionary of its batch.
    pub fn integers(&self) -> Option<&[i32]> {
        if self
            .dict_state
            .as_ref()
            .is_some_and(|state| state.pending_dict.is_some())
        {
            return None;
        }
        match &self.readers[..] {
            [reader]
                if self.words.form == KeyForm::Word32
                    && !self.has_unequal
                    // narrower ones are none of 4 bytes, and an error for them costs more than
                    // to look up the batch
                    && reader.vector().width() == size_of::<i32>()
                    && !reader.vector().is_scalar() =>
            {
                reader.vector().values().ok()
            }
            _ => None,
        }
    }

    /// Fills the words with the columns of the last [`KeyReader::read_columns`].
    pub fn fill_words(
        &mut self,
        rows: usize,
        mut symbols: SymbolKeys,
        tier: Tier,
    ) -> KernelResult<()> {
        if let Some(pending) = self.take_pending_dict() {
            let ty = self.readers[0].ty();
            if self.words.form == KeyForm::Hash
                && ty == SqlType::VARCHAR
                && DictInput::is_cache_eligible(
                    &pending.desc,
                    SqlType::VARCHAR,
                    MAX_DICT_CACHE_ENTRIES,
                )
            {
                let allocator = self.is_unequal.allocator();
                let state = ensure_key_dict(&mut self.dict_state, allocator)?;
                ensure_dict_slots(
                    self.readers.len(),
                    allocator,
                    &mut state.dict_hashes,
                    &mut state.dict_codes,
                    &mut state.dict_batch,
                )?;
                // SAFETY: `fill_words` runs on the live batch of the preceding `read_columns`.
                let info = unsafe {
                    self.readers[0].read_dict_varchar_with_codes(
                        &pending.desc,
                        pending.column,
                        pending.rows,
                        &mut state.dict_codes[0],
                    )
                }?;
                state.dict_batch[0] = Some(info);
            } else {
                // SAFETY: as above.
                unsafe { self.readers[0].read(&pending.desc, pending.column, pending.rows, tier) }?;
                match ty {
                    SqlType::FLOAT => canonicalize_f32_reader(&mut self.readers[0], tier)?,
                    SqlType::DOUBLE => canonicalize_f64_reader(&mut self.readers[0], tier)?,
                    _ => {}
                }
            }
        }
        let Self {
            readers,
            words: batch,
            translations,
            is_unequal,
            has_unequal,
            is_lasting: _,
            dict_state,
            codes: _,
        } = self;
        let form = batch.form;
        let words = batch.begin(rows)?;
        if form == KeyForm::Hash || readers.len() > 1 {
            // what the columns add to
            words.fill(match form {
                KeyForm::Hash => COLUMNS_SEED,
                _ => 0,
            });
        }
        let mut shift = 0;
        let columns = readers.iter().zip(translations.iter_mut()).enumerate();
        for (at, (reader, translation)) in columns {
            let (vector, ty) = (reader.vector(), reader.ty());
            if form == KeyForm::Hash {
                if let Some(state) = dict_state.as_deref_mut() {
                    if let Some((dict_id, dict_len)) = state.dict_batch.get(at).and_then(|b| *b) {
                        let views: &[View] = vector.values()?;
                        let codes = state.dict_codes[at].get(..rows).unwrap_or_default();
                        let cache = &mut state.dict_hashes[at];
                        cache.prepare(dict_id, dict_len)?;
                        dispatch(tier, FoldDictHashes { cache, codes, views, words });
                        shift += 8 * vector.width() as u32;
                        continue;
                    }
                }
            }
            let mut values = Column::of(vector, ty)?;
            translation.begin();
            if let (Column::Four(keys), Some(own)) = (&values, vector.symbols()) {
                // SAFETY: the dictionary is that of the current batch.
                if unsafe { translation.read(at, keys, own, &mut symbols) }? {
                    is_unequal.resize(rows, false)?;
                    *has_unequal |= translation.mark_missing(is_unequal, tier);
                }
            }
            if let Some(keys) = translation.keys() {
                values = Column::Four(keys);
            }
            let part = match form {
                KeyForm::Hash => Part::Hashed(ty),
                _ if readers.len() == 1 => Part::Whole,
                _ => Part::Packed(shift),
            };
            dispatch(tier, AddColumn { values, part, words })?;
            shift += 8 * vector.width() as u32;
        }
        if form == KeyForm::Hash || readers.len() > 1 {
            dispatch(tier, EndWords { form, words });
        }
        batch.end();
        Ok(())
    }
}

impl Deref for KeyReader {
    type Target = KeyWords;

    fn deref(&self) -> &KeyWords {
        &self.words
    }
}

/// Pre-extracted column kind for zero-dispatch per-row key compare & store in [`DirectKeyCols`].
#[derive(Copy, Clone)]
enum DirectColKind {
    U8,
    U16,
    U32,
    U64,
    U128,
    U256,
    InlineText(SqlType),
    View(SqlType),
}

#[derive(Copy, Clone)]
struct DirectCol {
    ptr: *const u8,
    offset: usize,
    kind: DirectColKind,
    is_lasting: bool,
}

const MAX_DIRECT_KEY_COLS: usize = 8;

/// Specialized zero-loop key probe shapes extracted from [`DirectKeyCols`] for common
/// variable-width `GROUP BY` keys (single `VARCHAR`, `u64 + VARCHAR`, `u32 + VARCHAR`).
#[derive(Copy, Clone)]
pub enum DirectFastKey {
    Varchar1 {
        views: *const View,
        offset: usize,
        is_lasting: bool,
    },
    U64Varchar {
        fixed: *const u64,
        fixed_off: usize,
        views: *const View,
        text_off: usize,
        is_lasting: bool,
    },
    U32Varchar {
        fixed: *const u32,
        fixed_off: usize,
        views: *const View,
        text_off: usize,
        is_lasting: bool,
    },
}

/// Pre-extracted key column pointers for zero-dispatch single-row comparison and storage inside
/// fixed-size set-associative evicting group tables (G-2).
#[derive(Copy, Clone)]
pub struct DirectKeyCols {
    cols: [DirectCol; MAX_DIRECT_KEY_COLS],
    len: usize,
    has_variable: bool,
}

impl DirectKeyCols {
    /// Returns a specialized zero-loop probe descriptor when this key matches a common `VARCHAR`
    /// shape (`VARCHAR`, `u64 + VARCHAR`, or `u32 + VARCHAR` in either column order).
    #[inline(always)]
    pub fn fast_key(&self) -> Option<DirectFastKey> {
        match self.len {
            1 => match self.cols[0].kind {
                DirectColKind::InlineText(ty) if ty == SqlType::VARCHAR => {
                    Some(DirectFastKey::Varchar1 {
                        views: self.cols[0].ptr as *const View,
                        offset: self.cols[0].offset,
                        is_lasting: self.cols[0].is_lasting,
                    })
                }
                _ => None,
            },
            2 => match (self.cols[0].kind, self.cols[1].kind) {
                (DirectColKind::U64, DirectColKind::InlineText(ty)) if ty == SqlType::VARCHAR => {
                    Some(DirectFastKey::U64Varchar {
                        fixed: self.cols[0].ptr as *const u64,
                        fixed_off: self.cols[0].offset,
                        views: self.cols[1].ptr as *const View,
                        text_off: self.cols[1].offset,
                        is_lasting: self.cols[1].is_lasting,
                    })
                }
                (DirectColKind::InlineText(ty), DirectColKind::U64) if ty == SqlType::VARCHAR => {
                    Some(DirectFastKey::U64Varchar {
                        fixed: self.cols[1].ptr as *const u64,
                        fixed_off: self.cols[1].offset,
                        views: self.cols[0].ptr as *const View,
                        text_off: self.cols[0].offset,
                        is_lasting: self.cols[0].is_lasting,
                    })
                }
                (DirectColKind::U32, DirectColKind::InlineText(ty)) if ty == SqlType::VARCHAR => {
                    Some(DirectFastKey::U32Varchar {
                        fixed: self.cols[0].ptr as *const u32,
                        fixed_off: self.cols[0].offset,
                        views: self.cols[1].ptr as *const View,
                        text_off: self.cols[1].offset,
                        is_lasting: self.cols[1].is_lasting,
                    })
                }
                (DirectColKind::InlineText(ty), DirectColKind::U32) if ty == SqlType::VARCHAR => {
                    Some(DirectFastKey::U32Varchar {
                        fixed: self.cols[1].ptr as *const u32,
                        fixed_off: self.cols[1].offset,
                        views: self.cols[0].ptr as *const View,
                        text_off: self.cols[0].offset,
                        is_lasting: self.cols[0].is_lasting,
                    })
                }
                _ => None,
            },
            _ => None,
        }
    }

    /// Whether any key column is variable-width (`VARCHAR`, `STRING`, `BINARY`).
    #[inline(always)]
    pub fn has_variable_cols(&self) -> bool {
        self.has_variable
    }

    /// Prefetches out-of-line variable-width payloads stored in row `stored`.
    ///
    /// # Safety
    /// `stored` points to a valid key row matching the prepared `RowLayout`.
    #[inline(always)]
    pub unsafe fn prefetch_stored_texts(&self, stored: u64) {
        // SAFETY: forwarded to the caller across all variable-width columns.
        unsafe {
            for col in &self.cols[..self.len] {
                match col.kind {
                    DirectColKind::InlineText(ty) => {
                        texts::prefetch_inline_text_slot(ty, stored, col.offset);
                    }
                    DirectColKind::View(ty) => {
                        let view = ((stored as usize + col.offset) as *const View).read_unaligned();
                        let size = view.size(ty);
                        if (ty.is_text() && size > 4) || (!ty.is_text() && size > 0) {
                            let addr = view.address() as *const u8;
                            prefetch_read(addr);
                            if size > 64 {
                                prefetch_read(addr.wrapping_add(64));
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    /// Compares batch row `row` against the stored row at `stored` (excluding the 8B hash at +0,
    /// which the caller already matched). Uses direct [`View`] comparison on inline-text slots
    /// without calling `pack_inline_text` on hits.
    ///
    /// # Safety
    /// `row < rows` validated during [`KeyReader::prepare_direct_cols`], and `stored` points to a
    /// valid key row matching the prepared `RowLayout` whose texts remain readable.
    #[inline(always)]
    pub unsafe fn compare_one(&self, row: usize, stored: u64) -> bool {
        // SAFETY: forwarded to the caller across all arms.
        unsafe {
            for col in &self.cols[..self.len] {
                let dst = stored + col.offset as u64;
                let is_eq = match col.kind {
                    DirectColKind::U8 => *col.ptr.add(row) == *(dst as *const u8),
                    DirectColKind::U16 => {
                        *(col.ptr as *const u16).add(row) == (dst as *const u16).read_unaligned()
                    }
                    DirectColKind::U32 => {
                        *(col.ptr as *const u32).add(row) == (dst as *const u32).read_unaligned()
                    }
                    DirectColKind::U64 => {
                        *(col.ptr as *const u64).add(row) == (dst as *const u64).read_unaligned()
                    }
                    DirectColKind::U128 => {
                        *(col.ptr as *const [u64; 2]).add(row)
                            == (dst as *const [u64; 2]).read_unaligned()
                    }
                    DirectColKind::U256 => {
                        *(col.ptr as *const [u64; 4]).add(row)
                            == (dst as *const [u64; 4]).read_unaligned()
                    }
                    DirectColKind::InlineText(ty) => {
                        let v = *(col.ptr as *const View).add(row);
                        let other = (dst as *const View).read_unaligned();
                        texts::is_same_view_and_stored_inline(ty, v, other)
                    }
                    DirectColKind::View(ty) => {
                        let v = *(col.ptr as *const View).add(row);
                        let other = (dst as *const View).read_unaligned();
                        if ty.is_text() {
                            if (v.head() ^ other.head()) & KEY_MASK != 0 {
                                false
                            } else {
                                let size = v.size(ty);
                                size <= 4
                                    || texts::equal_view_bytes(
                                        v.address() as *const u8,
                                        other.address() as *const u8,
                                        size,
                                    )
                            }
                        } else {
                            // BINARY has no 4-byte prefix in `head`: full `head` equality checks
                            // `NULL_FLAG` and all 62 length bits, and any non-empty payload
                            // (`size > 0`) compares bytes.
                            v.head() == other.head() && {
                                let size = v.size(ty);
                                size == 0
                                    || texts::equal_view_bytes(
                                        v.address() as *const u8,
                                        other.address() as *const u8,
                                        size,
                                    )
                            }
                        }
                    }
                };
                if !is_eq {
                    return false;
                }
            }
        }
        true
    }

    /// Writes `hash` at `dst + 0` and copies batch row `row`'s key fields into `dst` (packing
    /// `<= 12`-byte inline texts and arena-copying non-lasting long texts).
    ///
    /// # Safety
    /// `row < rows` validated during [`KeyReader::prepare_direct_cols`], and `dst` holds a
    /// writable key row matching the prepared `RowLayout`.
    #[inline(always)]
    pub unsafe fn store_one(
        &self,
        row: usize,
        hash: u64,
        dst: u64,
        mut arena: Option<&mut Arena>,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller across all arms.
        unsafe {
            (dst as *mut u64).write_unaligned(hash);
            for col in &self.cols[..self.len] {
                let out = dst + col.offset as u64;
                match col.kind {
                    DirectColKind::U8 => *(out as *mut u8) = *col.ptr.add(row),
                    DirectColKind::U16 => {
                        (out as *mut u16).write_unaligned(*(col.ptr as *const u16).add(row));
                    }
                    DirectColKind::U32 => {
                        (out as *mut u32).write_unaligned(*(col.ptr as *const u32).add(row));
                    }
                    DirectColKind::U64 => {
                        (out as *mut u64).write_unaligned(*(col.ptr as *const u64).add(row));
                    }
                    DirectColKind::U128 => {
                        (out as *mut [u64; 2])
                            .write_unaligned(*(col.ptr as *const [u64; 2]).add(row));
                    }
                    DirectColKind::U256 => {
                        (out as *mut [u64; 4])
                            .write_unaligned(*(col.ptr as *const [u64; 4]).add(row));
                    }
                    DirectColKind::InlineText(ty) => {
                        let mut v = *(col.ptr as *const View).add(row);
                        if v.size(ty) <= MAX_INLINE_TEXT_BYTES {
                            v = pack_inline_text(v, ty);
                        } else if !col.is_lasting {
                            if let Some(a) = arena.as_deref_mut() {
                                v = v.copy_to(ty, a)?;
                            }
                        }
                        (out as *mut View).write_unaligned(v);
                    }
                    DirectColKind::View(ty) => {
                        let mut v = *(col.ptr as *const View).add(row);
                        if !col.is_lasting {
                            if let Some(a) = arena.as_deref_mut() {
                                v = v.copy_to(ty, a)?;
                            }
                        }
                        (out as *mut View).write_unaligned(v);
                    }
                }
            }
        }
        Ok(())
    }
}

impl KeyReader {
    /// Extracts raw key column pointers for `rows` rows once per batch so callers that probe keys
    /// individually can avoid per-row SIMD dispatch and layout validation. Returns `Ok(None)` when
    /// the key has more than 8 columns.
    pub fn prepare_direct_cols(
        &self,
        layout: &RowLayout,
        rows: usize,
    ) -> KernelResult<Option<DirectKeyCols>> {
        let len = self.readers.len();
        if len > MAX_DIRECT_KEY_COLS {
            return Ok(None);
        }
        let mut cols = [DirectCol {
            ptr: std::ptr::null(),
            offset: 0,
            kind: DirectColKind::U8,
            is_lasting: false,
        }; MAX_DIRECT_KEY_COLS];
        let mut has_variable = false;
        for (index, (reader, translation)) in self
            .readers
            .iter()
            .zip(self.translations.iter())
            .enumerate()
        {
            let field = layout.field(index)?;
            let is_lasting = self.is_lasting.get(index) == Some(&true);
            let (ptr, kind) = if let Some(keys) = translation.keys() {
                if keys.len() < rows {
                    return Ok(None);
                }
                (keys.as_ptr() as *const u8, DirectColKind::U32)
            } else {
                let vector = reader.vector();
                match Column::of(vector, field.ty)? {
                    Column::One(s) if s.len() >= rows => (s.as_ptr(), DirectColKind::U8),
                    Column::Two(s) if s.len() >= rows => {
                        (s.as_ptr() as *const u8, DirectColKind::U16)
                    }
                    Column::Four(s) if s.len() >= rows => {
                        (s.as_ptr() as *const u8, DirectColKind::U32)
                    }
                    Column::Eight(s) if s.len() >= rows => {
                        (s.as_ptr() as *const u8, DirectColKind::U64)
                    }
                    Column::Sixteen(s) if s.len() >= rows => {
                        (s.as_ptr() as *const u8, DirectColKind::U128)
                    }
                    Column::ThirtyTwo(s) if s.len() >= rows => {
                        (s.as_ptr() as *const u8, DirectColKind::U256)
                    }
                    Column::Views(s) if s.len() >= rows && field.ty.tag() != tag::ARRAY => {
                        has_variable = true;
                        let kind = if field.ty.is_text() && layout.uses_inline_text(field.ty) {
                            DirectColKind::InlineText(field.ty)
                        } else {
                            DirectColKind::View(field.ty)
                        };
                        (s.as_ptr() as *const u8, kind)
                    }
                    _ => return Ok(None),
                }
            };
            cols[index] = DirectCol { ptr, offset: field.offset, kind, is_lasting };
        }
        Ok(Some(DirectKeyCols { cols, len, has_variable }))
    }
}

impl DerefMut for KeyReader {
    fn deref_mut(&mut self) -> &mut KeyWords {
        &mut self.words
    }
}

impl Keys for KeyReader {
    fn read_pairs(&mut self, layout: &RowLayout, tier: Tier) -> KernelResult<()> {
        if !is_pair(layout) {
            return Err(KernelError::invalid("a key wider than two words"));
        }
        let words = &mut self.words;
        if words.has_pairs {
            // those of this batch already
            return Ok(());
        }
        // the bytes between two fields stay 0, as every batch writes the same ones
        let pairs = room_for(words.rows.next_multiple_of(CHUNK), &mut words.pairs)?;
        let columns = self.readers.iter().zip(self.translations.iter());
        for (index, (reader, translation)) in columns.enumerate() {
            let field = layout.field(index)?;
            let at = field.offset - PAIR_AT;
            let values = match translation.keys() {
                Some(keys) => Column::Four(keys),
                None => Column::of(reader.vector(), field.ty)?,
            };
            dispatch(tier, PutPairs { values, pairs, at })?;
        }
        words.has_pairs = true;
        Ok(())
    }

    fn unequal(&self) -> Option<&[bool]> {
        self.has_unequal.then_some(&self.is_unequal)
    }

    unsafe fn compare(
        &self,
        layout: &RowLayout,
        tier: Tier,
        at: &[u32],
        rows: &[u64],
        is_equal: &mut [bool],
    ) -> KernelResult<()> {
        let first = first_of_run(at);
        let columns = self.readers.iter().zip(self.translations.iter());
        for (index, (reader, translation)) in columns.enumerate() {
            let field = layout.field(index)?;
            let (vector, offset) = (reader.vector(), field.offset);
            macro_rules! compare {
                ($values:expr) => {
                    compare_column($values, first, at, rows, offset, is_equal)
                };
            }
            // SAFETY: forwarded to the caller, in every arm.
            unsafe {
                if let Some(keys) = translation.keys() {
                    compare!(keys);
                    continue;
                }
                match field.width {
                    1 => compare!(vector.values::<u8>()?),
                    2 => compare!(vector.values::<u16>()?),
                    4 => compare!(vector.values::<u32>()?),
                    8 => compare!(vector.values::<u64>()?),
                    16 if !field.ty.is_variable() => compare!(vector.values::<[u64; 2]>()?),
                    32 => compare!(vector.values::<[u64; 4]>()?),
                    _ if field.ty.is_text() => {
                        let views: &[View] = vector.values()?;
                        let is_inline = layout.uses_inline_text(field.ty);
                        if let Some(views) = run_of(views, first, at.len()) {
                            let views = views.iter().map(|view| &raw const *view);
                            if is_inline {
                                texts::compare_inline(
                                    tier, field.ty, views, rows, offset, is_equal,
                                );
                            } else {
                                texts::compare(tier, field.ty, views, rows, offset, is_equal);
                            }
                        } else {
                            let views = views.as_ptr();
                            let views = at.iter().map(|&at| views.wrapping_add(at as usize));
                            if is_inline {
                                texts::compare_inline(
                                    tier, field.ty, views, rows, offset, is_equal,
                                );
                            } else {
                                texts::compare(tier, field.ty, views, rows, offset, is_equal);
                            }
                        }
                    }
                    _ => {
                        let values: &[View] = vector.values()?;
                        for ((&at, &row), is_equal) in at.iter().zip(rows).zip(is_equal.iter_mut())
                        {
                            let value = value_of(values, at);
                            let other = ((row as usize + offset) as *const View).read_unaligned();
                            *is_equal = *is_equal && is_same_value(value, other, field.ty);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    unsafe fn write(
        &self,
        layout: &RowLayout,
        at: &[u32],
        rows: &[u64],
        mut arena: Option<&mut Arena>,
    ) -> KernelResult<()> {
        let columns = self.readers.iter().zip(self.translations.iter());
        for (index, (reader, translation)) in columns.enumerate() {
            let field = layout.field(index)?;
            let (vector, offset) = (reader.vector(), field.offset);
            // SAFETY: forwarded to the caller, in every arm.
            unsafe {
                let values = match translation.keys() {
                    Some(keys) => Column::Four(keys),
                    None => Column::of(vector, field.ty)?,
                };
                match values {
                    Column::One(values) => write_each(values, at, rows, offset),
                    Column::Two(values) => write_each(values, at, rows, offset),
                    Column::Four(values) => write_each(values, at, rows, offset),
                    Column::Eight(values) => write_each(values, at, rows, offset),
                    Column::Sixteen(values) => write_each(values, at, rows, offset),
                    Column::ThirtyTwo(values) => write_each(values, at, rows, offset),
                    Column::Views(values) => {
                        let is_inline = layout.uses_inline_text(field.ty);
                        let is_lasting = self.is_lasting.get(index) == Some(&true);
                        let mut arena = arena.as_deref_mut().filter(|_| !is_lasting);
                        for (&at, &row) in at.iter().zip(rows) {
                            let mut value = value_of(values, at);
                            if is_inline && value.size(field.ty) <= MAX_INLINE_TEXT_BYTES {
                                value = pack_inline_text(value, field.ty);
                            } else if let Some(arena) = &mut arena {
                                value = value.copy_to(field.ty, arena)?;
                            }
                            ((row as usize + offset) as *mut View).write_unaligned(value);
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// The keys of rows of a table, whose texts last.
pub struct StoredKeys {
    words: KeyWords,
    /// The address of each row when non-contiguous (`contig_stride == 0`).
    rows: AcVec<u64>,
    /// Contiguous base address and byte stride when populated by [`StoredKeys::read`] or
    /// [`StoredKeys::read_stride_pairs`] (avoids materializing `self.rows` on hot merge loops).
    contig_start: u64,
    contig_stride: usize,
    /// Whether the current batch holds G-3 hashless compact pair rows whose canonical `[u64; 2]`
    /// pairs were decoded into `self.words.pairs` (without an 8-byte stored hash at offset 0).
    is_compact_pairs: bool,
}

impl Renew for StoredKeys {
    fn renew(&mut self, excess: &mut Excess) {
        self.words.renew(excess);
        self.rows.renew(excess);
        self.contig_start = 0;
        self.contig_stride = 0;
        self.is_compact_pairs = false;
    }
}

impl StoredKeys {
    pub fn new(form: KeyForm, allocator: &QdbAllocator) -> Self {
        Self {
            words: KeyWords::new(form, allocator),
            rows: AcVec::new_in(allocator.clone()),
            contig_start: 0,
            contig_stride: 0,
            is_compact_pairs: false,
        }
    }

    /// Reads the keys of the `rows` rows from `start` on, at most [`BATCH_ROWS`].
    ///
    /// # Safety
    /// The rows lie `stride` bytes apart (`stride > 0` whenever `rows > 0`) and start with a key.
    pub unsafe fn read(&mut self, start: u64, stride: usize, rows: usize) -> KernelResult<()> {
        debug_assert!(rows == 0 || stride > 0);
        self.contig_start = start;
        self.contig_stride = stride;
        self.is_compact_pairs = false;
        let form = self.words.form;
        let words = self.words.begin(rows)?;
        // SAFETY: `start` holds `rows` readable rows `stride` bytes apart starting with their word.
        unsafe {
            match form {
                KeyForm::Word32 => {
                    let mut i = 0;
                    let mut p = start;
                    let s = stride as u64;
                    while i + 4 <= rows {
                        *words.get_unchecked_mut(i) =
                            (p as *const i32).read_unaligned() as i64 as u64;
                        *words.get_unchecked_mut(i + 1) =
                            ((p + s) as *const i32).read_unaligned() as i64 as u64;
                        *words.get_unchecked_mut(i + 2) =
                            ((p + 2 * s) as *const i32).read_unaligned() as i64 as u64;
                        *words.get_unchecked_mut(i + 3) =
                            ((p + 3 * s) as *const i32).read_unaligned() as i64 as u64;
                        p += 4 * s;
                        i += 4;
                    }
                    while i < rows {
                        *words.get_unchecked_mut(i) =
                            (p as *const i32).read_unaligned() as i64 as u64;
                        p += s;
                        i += 1;
                    }
                }
                KeyForm::Word64 | KeyForm::Hash if stride == size_of::<u64>() => {
                    std::ptr::copy_nonoverlapping(start as *const u64, words.as_mut_ptr(), rows);
                }
                KeyForm::Word64 | KeyForm::Hash => {
                    let mut i = 0;
                    let mut p = start;
                    let s = stride as u64;
                    while i + 4 <= rows {
                        *words.get_unchecked_mut(i) = (p as *const u64).read_unaligned();
                        *words.get_unchecked_mut(i + 1) = ((p + s) as *const u64).read_unaligned();
                        *words.get_unchecked_mut(i + 2) =
                            ((p + 2 * s) as *const u64).read_unaligned();
                        *words.get_unchecked_mut(i + 3) =
                            ((p + 3 * s) as *const u64).read_unaligned();
                        p += 4 * s;
                        i += 4;
                    }
                    while i < rows {
                        *words.get_unchecked_mut(i) = (p as *const u64).read_unaligned();
                        p += s;
                        i += 1;
                    }
                }
            }
        }
        self.words.end();
        Ok(())
    }

    /// Single-pass SIMD-dispatched read of both 8-byte hash words (`offset 0`) and 16-byte pair
    /// keys (`offset 8`) from `rows` contiguous rows of `stride` bytes (`stride >= 24`),
    /// eliminating the second pass of [`StoredKeys::read_pairs`].
    ///
    /// # Safety
    /// `start` holds `rows` readable rows `stride` bytes apart starting with `[hash: u64, pair: [u64; 2]]`.
    pub unsafe fn read_stride_pairs(
        &mut self,
        start: u64,
        stride: usize,
        rows: usize,
        tier: Tier,
    ) -> KernelResult<()> {
        struct Task<'a> {
            start: u64,
            stride: usize,
            words: &'a mut [u64],
            pairs: &'a mut [[u64; 2]],
        }

        impl SimdTask for Task<'_> {
            type Output = ();

            #[inline(always)]
            fn run<S: Simd>(self, _simd: S) {
                let Self { start, stride, words, pairs } = self;
                let n = words.len().min(pairs.len());
                let s = stride as u64;
                let mut i = 0;
                let mut p = start;
                while i + 4 <= n {
                    // SAFETY: `i + 4 <= n`, each row has 24 readable bytes (`[hash, p0, p1]`).
                    unsafe {
                        let [h0, a0, b0] = (p as *const [u64; 3]).read_unaligned();
                        let [h1, a1, b1] = ((p + s) as *const [u64; 3]).read_unaligned();
                        let [h2, a2, b2] = ((p + 2 * s) as *const [u64; 3]).read_unaligned();
                        let [h3, a3, b3] = ((p + 3 * s) as *const [u64; 3]).read_unaligned();
                        *words.get_unchecked_mut(i) = h0;
                        *words.get_unchecked_mut(i + 1) = h1;
                        *words.get_unchecked_mut(i + 2) = h2;
                        *words.get_unchecked_mut(i + 3) = h3;
                        *pairs.get_unchecked_mut(i) = [a0, b0];
                        *pairs.get_unchecked_mut(i + 1) = [a1, b1];
                        *pairs.get_unchecked_mut(i + 2) = [a2, b2];
                        *pairs.get_unchecked_mut(i + 3) = [a3, b3];
                    }
                    p += 4 * s;
                    i += 4;
                }
                while i < n {
                    // SAFETY: `i < n`.
                    unsafe {
                        let [h, a, b] = (p as *const [u64; 3]).read_unaligned();
                        *words.get_unchecked_mut(i) = h;
                        *pairs.get_unchecked_mut(i) = [a, b];
                    }
                    p += s;
                    i += 1;
                }
            }
        }

        debug_assert_eq!(self.words.form, KeyForm::Hash);
        debug_assert!(stride >= 24);
        self.contig_start = start;
        self.contig_stride = stride;
        self.is_compact_pairs = false;
        let _ = self.words.begin(rows)?;
        let padded = rows.next_multiple_of(CHUNK);
        let pairs = room_for(padded, &mut self.words.pairs)?;
        // SAFETY: `self.words.words` has room for `rows` words (allocated by `begin`).
        let words =
            unsafe { slice::from_raw_parts_mut(self.words.words.as_mut_ptr() as *mut u64, rows) };
        dispatch(
            tier,
            Task { start, stride, words, pairs: &mut pairs[..rows] },
        );
        self.words.has_pairs = true;
        self.words.end();
        Ok(())
    }

    /// Single-pass SIMD-dispatched read of hashless compact pair rows (`[pair0, pair1 | args]`
    /// starting at offset 0, `stride >= 16`), masking canonical 16-byte pairs into `pairs` and
    /// recomputing bit-for-bit exact 64-bit hashes into `words`.
    ///
    /// # Safety
    /// `start` holds `rows` readable rows `stride` bytes apart (`stride >= 16`).
    pub unsafe fn read_stride_compact_pairs(
        &mut self,
        start: u64,
        stride: usize,
        rows: usize,
        desc: &CompactPairHash,
        tier: Tier,
    ) -> KernelResult<()> {
        struct Task<'a> {
            start: u64,
            stride: usize,
            desc: CompactPairHash,
            words: &'a mut [u64],
            pairs: &'a mut [[u64; 2]],
        }

        impl SimdTask for Task<'_> {
            type Output = ();

            #[inline(always)]
            fn run<S: Simd>(self, _simd: S) {
                let Self { start, stride, desc, words, pairs } = self;
                let n = words.len().min(pairs.len());
                let s = stride as u64;
                let mut i = 0;
                let mut p = start;
                while i + 8 <= n {
                    // SAFETY: `i + 8 <= n`, each row has at least 16 readable bytes.
                    let batch = unsafe {
                        [
                            desc.mask_pair((p as *const [u64; 2]).read_unaligned()),
                            desc.mask_pair(((p + s) as *const [u64; 2]).read_unaligned()),
                            desc.mask_pair(((p + 2 * s) as *const [u64; 2]).read_unaligned()),
                            desc.mask_pair(((p + 3 * s) as *const [u64; 2]).read_unaligned()),
                            desc.mask_pair(((p + 4 * s) as *const [u64; 2]).read_unaligned()),
                            desc.mask_pair(((p + 5 * s) as *const [u64; 2]).read_unaligned()),
                            desc.mask_pair(((p + 6 * s) as *const [u64; 2]).read_unaligned()),
                            desc.mask_pair(((p + 7 * s) as *const [u64; 2]).read_unaligned()),
                        ]
                    };
                    let hs = desc.hash_pairs_8(&batch);
                    pairs[i..i + 8].copy_from_slice(&batch);
                    words[i..i + 8].copy_from_slice(&hs);
                    p += 8 * s;
                    i += 8;
                }
                while i < n {
                    // SAFETY: `i < n`.
                    unsafe {
                        let r = desc.mask_pair((p as *const [u64; 2]).read_unaligned());
                        *pairs.get_unchecked_mut(i) = r;
                        *words.get_unchecked_mut(i) = desc.hash_pair(r);
                    }
                    p += s;
                    i += 1;
                }
            }
        }

        debug_assert_eq!(self.words.form, KeyForm::Hash);
        debug_assert!(stride >= 16);
        self.contig_start = start;
        self.contig_stride = stride;
        self.is_compact_pairs = true;
        let _ = self.words.begin(rows)?;
        let padded = rows.next_multiple_of(CHUNK);
        let pairs = room_for(padded, &mut self.words.pairs)?;
        // SAFETY: `self.words.words` has room for `rows` words (allocated by `begin`).
        let words =
            unsafe { slice::from_raw_parts_mut(self.words.words.as_mut_ptr() as *mut u64, rows) };
        dispatch(
            tier,
            Task {
                start,
                stride,
                desc: *desc,
                words,
                pairs: &mut pairs[..rows],
            },
        );
        self.words.has_pairs = true;
        self.words.end();
        Ok(())
    }

    /// Reads the keys of `rows`, at most [`BATCH_ROWS`].
    ///
    /// # Safety
    /// The rows start with a key.
    pub unsafe fn read_rows(
        &mut self,
        rows: impl ExactSizeIterator<Item = u64> + Clone,
    ) -> KernelResult<()> {
        self.contig_start = 0;
        self.contig_stride = 0;
        self.is_compact_pairs = false;
        let addresses = room_for(rows.len(), &mut self.rows)?;
        for (address, row) in addresses.iter_mut().zip(rows.clone()) {
            *address = row;
        }
        let form = self.words.form;
        let words = self.words.begin(rows.len())?;
        // SAFETY: forwarded to the caller.
        unsafe { read_words(form, rows, words) };
        self.words.end();
        Ok(())
    }

    /// Reads the keys of `rows`, the addresses of at most [`BATCH_ROWS`] rows.
    ///
    /// # Safety
    /// Each row starts with a key.
    pub unsafe fn read_at(&mut self, rows: impl Iterator<Item = u64>) -> KernelResult<()> {
        self.contig_start = 0;
        self.contig_stride = 0;
        self.is_compact_pairs = false;
        self.rows.clear();
        let hint = rows.size_hint().1.map_or(crate::kernel::BATCH_ROWS, |hi| {
            hi.min(crate::kernel::BATCH_ROWS)
        });
        if self.rows.capacity() < hint {
            let _ = self.rows.reserve(hint);
        }
        self.rows.extend(rows)?;
        let form = self.words.form;
        let words = self.words.begin(self.rows.len())?;
        with_word!(form, W => {
            for (word, &row) in words.iter_mut().zip(self.rows.iter()) {
                // SAFETY: forwarded to the caller.
                *word = unsafe { W::read(row) }.word();
            }
        });
        self.words.end();
        Ok(())
    }

    #[inline(always)]
    fn row(&self, at: u32) -> u64 {
        if self.contig_stride != 0 {
            self.contig_start + (at as usize * self.contig_stride) as u64
        } else {
            self.rows.get(at as usize).copied().unwrap_or(0)
        }
    }
}

impl Deref for StoredKeys {
    type Target = KeyWords;

    fn deref(&self) -> &KeyWords {
        &self.words
    }
}

impl DerefMut for StoredKeys {
    fn deref_mut(&mut self) -> &mut KeyWords {
        &mut self.words
    }
}

impl Keys for StoredKeys {
    fn read_pairs(&mut self, _layout: &RowLayout, _tier: Tier) -> KernelResult<()> {
        let words = &mut self.words;
        if words.has_pairs {
            return Ok(());
        }
        let pairs = room_for(words.rows.next_multiple_of(CHUNK), &mut words.pairs)?;
        if self.contig_stride != 0 {
            let stride = self.contig_stride as u64;
            let mut addr = self.contig_start;
            for pair in pairs.iter_mut().take(words.rows) {
                // SAFETY: the rows start with a key, see `read`.
                *pair = unsafe { read_pair(addr) };
                addr += stride;
            }
        } else {
            for (pair, &row) in pairs.iter_mut().zip(self.rows.iter().take(words.rows)) {
                // SAFETY: the rows start with a key, see `read`.
                *pair = unsafe { read_pair(row) };
            }
        }
        words.has_pairs = true;
        Ok(())
    }

    fn unequal(&self) -> Option<&[bool]> {
        None
    }

    /// [`StoredKeys::compare`] asks for all texts.
    unsafe fn compare_far(
        &self,
        layout: &RowLayout,
        tier: Tier,
        at: &[u32],
        rows: &[u64],
        is_equal: &mut [bool],
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.compare(layout, tier, at, rows, is_equal) }
    }

    unsafe fn compare(
        &self,
        layout: &RowLayout,
        tier: Tier,
        at: &[u32],
        rows: &[u64],
        is_equal: &mut [bool],
    ) -> KernelResult<()> {
        if self.is_compact_pairs {
            let pairs = self.words.pairs();
            for ((&at, &row), is_equal) in at.iter().zip(rows).zip(is_equal.iter_mut()) {
                // SAFETY: `row` holds `[hash, pair0, pair1]` at `PAIR_AT == 8`, and `at < pairs.len()`.
                let other =
                    unsafe { ((row as usize + PAIR_AT) as *const [u64; 2]).read_unaligned() };
                let mine = unsafe { value_of(pairs, at) };
                *is_equal = select_unpredictable(mine == other, *is_equal, false);
            }
            return Ok(());
        }
        let has_non_inline_var = layout
            .fields()
            .iter()
            .any(|f| f.ty.is_variable() && !(f.ty.is_text() && layout.uses_inline_text(f.ty)));
        if has_non_inline_var {
            // those of rows that lie together may lie anywhere
            let mut own = [0; CHUNK];
            for (at, rows) in at.chunks(CHUNK).zip(rows.chunks(CHUNK)) {
                own.iter_mut()
                    .zip(at)
                    .for_each(|(own, &at)| *own = self.row(at));
                // SAFETY: forwarded to the caller, in both calls.
                unsafe {
                    prefetch_texts(layout, own.get(..at.len()).unwrap_or_default());
                    prefetch_texts(layout, rows);
                }
            }
        }
        for field in layout.fields() {
            let offset = field.offset;
            let own = |&at: &u32| self.row(at) as usize + offset;
            macro_rules! compare {
                ($type:ty) => {{
                    let values = at
                        .iter()
                        .map(own)
                        .map(|at| (at as *const $type).read_unaligned());
                    compare_each(values, rows, offset, is_equal)
                }};
            }
            // SAFETY: forwarded to the caller, in every arm.
            unsafe {
                match field.width {
                    1 => compare!(u8),
                    2 => compare!(u16),
                    4 => compare!(u32),
                    8 => compare!(u64),
                    16 if !field.ty.is_variable() => compare!([u64; 2]),
                    32 => compare!([u64; 4]),
                    _ if field.ty.is_text() => {
                        if layout.uses_inline_text(field.ty) {
                            let mut own_rows = [0u64; CHUNK];
                            for ((at_chunk, row_chunk), eq_chunk) in at
                                .chunks(CHUNK)
                                .zip(rows.chunks(CHUNK))
                                .zip(is_equal.chunks_mut(CHUNK))
                            {
                                for (dst, &idx) in own_rows.iter_mut().zip(at_chunk) {
                                    *dst = self.row(idx);
                                }
                                texts::compare_stored_inline_rows(
                                    tier,
                                    field.ty,
                                    &own_rows[..at_chunk.len()],
                                    row_chunk,
                                    offset,
                                    eq_chunk,
                                );
                            }
                        } else {
                            let views = at.iter().map(|at| own(at) as *const View);
                            texts::compare(tier, field.ty, views, rows, offset, is_equal);
                        }
                    }
                    _ => {
                        for ((at, &row), is_equal) in at.iter().zip(rows).zip(is_equal.iter_mut()) {
                            let read = |at: usize| (at as *const View).read_unaligned();
                            let (value, other) = (read(own(at)), read(row as usize + offset));
                            *is_equal = *is_equal && is_same_value(value, other, field.ty);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    unsafe fn write(
        &self,
        layout: &RowLayout,
        at: &[u32],
        rows: &[u64],
        _arena: Option<&mut Arena>,
    ) -> KernelResult<()> {
        debug_assert!(!self.is_compact_pairs);
        for (&at, &row) in at.iter().zip(rows) {
            let from = self.row(at) as *const u8;
            // SAFETY: both rows start with a key of the layout, and lie in different tables
            // (caller).
            unsafe { from.copy_to_nonoverlapping(row as *mut u8, layout.stride()) };
        }
        Ok(())
    }
}

/// Asks for the memory of the texts, or other values whose size varies, of the keys at `rows`.
///
/// # Safety
/// As for [`Keys::compare`].
unsafe fn prefetch_texts(layout: &RowLayout, rows: &[u64]) {
    for field in layout.fields().iter().filter(|it| it.ty.is_variable()) {
        let is_inline = layout.uses_inline_text(field.ty);
        for &row in rows {
            // SAFETY: the row has a view at this offset.
            let text = unsafe { ((row as usize + field.offset) as *const View).read_unaligned() };
            let size = text.size(field.ty);
            if is_inline && size <= MAX_INLINE_TEXT_BYTES {
                // Word 1 holds inline text bytes, not a pointer.
                continue;
            }
            let addr = text.address() as *const u8;
            prefetch_read(addr);
            if size > 64 {
                prefetch_read(addr.wrapping_add(64));
            }
        }
    }
}

/// The value of the row `at` of a batch.
///
/// # Safety
/// The batch has that row, and `values` one for each of its rows.
#[inline(always)]
unsafe fn value_of<T: Copy>(values: &[T], at: u32) -> T {
    debug_assert!((at as usize) < values.len());
    // SAFETY: forwarded to the caller.
    unsafe { *values.get_unchecked(at as usize) }
}

/// Writes the value of the row `at[i]` of the batch to the row at `rows[i]`.
///
/// # Safety
/// As for [`Keys::write`], and a value lies at `offset` of each row.
#[inline(always)]
unsafe fn write_each<T: Value>(values: &[T], at: &[u32], rows: &[u64], offset: usize) {
    for (&at, &row) in at.iter().zip(rows) {
        // SAFETY: forwarded to the caller.
        unsafe { ((row as usize + offset) as *mut T).write_unaligned(value_of(values, at)) };
    }
}

/// [`compare_each`] for the values that `values` has of the rows `at` of a batch, whose
/// [`first_of_run`] is `first`.
///
/// # Safety
/// As for [`Keys::compare`], and a value lies at `offset` of each row.
#[inline(always)]
unsafe fn compare_column<T: Value + PartialEq>(
    values: &[T],
    first: Option<u32>,
    at: &[u32],
    rows: &[u64],
    offset: usize,
    is_equal: &mut [bool],
) {
    // SAFETY: forwarded to the caller, in all calls.
    unsafe {
        if let Some(values) = run_of(values, first, at.len()) {
            compare_each(values.iter().copied(), rows, offset, is_equal);
        } else {
            let values = at.iter().map(|&at| value_of(values, at));
            compare_each(values, rows, offset, is_equal);
        }
    }
}

/// Clears `is_equal` for each of `values` that differs from the one at `offset` of the row at the
/// same place of `rows`.
///
/// # Safety
/// A value lies at `offset` of each row.
#[inline(always)]
unsafe fn compare_each<T: Value + PartialEq>(
    values: impl Iterator<Item = T>,
    rows: &[u64],
    offset: usize,
    is_equal: &mut [bool],
) {
    for ((value, &row), is_equal) in values.zip(rows).zip(is_equal) {
        // SAFETY: forwarded to the caller.
        let other = unsafe { ((row as usize + offset) as *const T).read_unaligned() };
        // a compiler makes a branch of `&=`
        *is_equal = select_unpredictable(value == other, *is_equal, false);
    }
}

/// The first row of `list` when the others follow it, each once and in order, as those of most
/// lists do: a search finds nearly every row of a chunk.
fn first_of_run(list: &[u32]) -> Option<u32> {
    let (&first, &last) = (list.first()?, list.last()?);
    if last.wrapping_sub(first) as usize != list.len() - 1 {
        return None;
    }
    let differences = (first..).zip(list).map(|(at, &row)| at ^ row);
    (differences.fold(0, |all, difference| all | difference) == 0).then_some(first)
}

/// The `len` values from the row `first` on, if there is one.
fn run_of<T>(values: &[T], first: Option<u32>, len: usize) -> Option<&[T]> {
    let first = first? as usize;
    values.get(first..first + len)
}

/// Whether two rows of a table have equal keys.
///
/// # Safety
/// As for [`KeyReader::compare`].
#[inline(always)]
pub unsafe fn has_same_key(
    shape: &KeyShape,
    layout: &RowLayout,
    a: *const u8,
    b: *const u8,
) -> KernelResult<bool> {
    for index in 0..shape.columns.len() {
        let field = layout.field(index)?;
        let is_inline_text = layout.uses_inline_text(field.ty);
        // SAFETY: forwarded to the caller.
        if !unsafe { is_same_field(field, is_inline_text, a as u64, b as u64) } {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether two rows have equal values of `field`.
///
/// # Safety
/// As for [`KeyReader::compare`].
#[inline(always)]
unsafe fn is_same_field(field: &Field, is_inline_text: bool, a: u64, b: u64) -> bool {
    /// # Safety
    /// Both are addresses of a `T`.
    #[inline(always)]
    unsafe fn is_same<T: PartialEq>(a: u64, b: u64) -> bool {
        // SAFETY: forwarded to the caller.
        unsafe { (a as *const T).read_unaligned() == (b as *const T).read_unaligned() }
    }
    let (a, b) = (a + field.offset as u64, b + field.offset as u64);
    // SAFETY: the values lie in the rows, and their texts are readable (caller).
    unsafe {
        match field.width {
            1 => is_same::<u8>(a, b),
            2 => is_same::<u16>(a, b),
            4 => is_same::<u32>(a, b),
            8 => is_same::<u64>(a, b),
            16 if !field.ty.is_variable() => is_same::<[u64; 2]>(a, b),
            32 => is_same::<[u64; 4]>(a, b),
            _ if is_inline_text => {
                texts::is_same_stored_inline(field.ty, a as *const u8, b as *const u8)
            }
            _ => {
                let read = |at: u64| (at as *const View).read_unaligned();
                is_same_value(read(a), read(b), field.ty)
            }
        }
    }
}

/// Whether two values whose size varies are equal; NULL equals NULL.
///
/// # Safety
/// The views are readable.
#[inline(always)]
pub(crate) unsafe fn is_same_value(a: View, b: View, ty: SqlType) -> bool {
    if ty.tag() == tag::ARRAY {
        // SAFETY: forwarded to the caller.
        return unsafe { is_same_array(a, b, ty) };
    }
    if (a.head() ^ b.head()) & KEY_MASK != 0 {
        return false;
    }
    let size = a.size(ty);
    // a prefix holds the first 4 bytes of a text, which already matched in the heads above
    if ty.is_text() {
        return match size {
            0..=4 => true,
            // SAFETY: both texts have `size` readable bytes (caller).
            5 => unsafe { *((a.address() + 4) as *const u8) == *((b.address() + 4) as *const u8) },
            6 => unsafe {
                ((a.address() + 4) as *const u16).read_unaligned()
                    == ((b.address() + 4) as *const u16).read_unaligned()
            },
            7..=8 => unsafe {
                ((a.address() + (size - 4) as u64) as *const u32).read_unaligned()
                    == ((b.address() + (size - 4) as u64) as *const u32).read_unaligned()
            },
            _ => unsafe { has_same_bytes(a.address(), b.address(), size) },
        };
    }
    // SAFETY: forwarded to the caller; the sizes of non-text types are compared too.
    unsafe { size == b.size(ty) && has_same_bytes(a.address(), b.address(), size) }
}

/// Canonicalizes any NaN double element to `f64::NAN.to_bits()`, preserving `-0.0` vs `+0.0`.
#[inline(always)]
fn canonical_f64_bits(bytes: [u8; 8]) -> u64 {
    let val = f64::from_le_bytes(bytes);
    if val.is_nan() {
        f64::NAN.to_bits()
    } else {
        val.to_bits()
    }
}

/// Compares two contiguous slices of little-endian `f64` bytes with canonical NaN equality
/// (all NaNs equal, `-0.0` distinct from `+0.0`) using 8-lane SIMD vectors.
#[inline(always)]
pub(crate) fn is_same_contiguous_f64(xs: &[[u8; 8]], ys: &[[u8; 8]]) -> bool {
    if xs.len() != ys.len() {
        return false;
    }
    let (x_chunks, x_tail) = xs.as_chunks::<8>();
    let (y_chunks, y_tail) = ys.as_chunks::<8>();
    for (xc, yc) in x_chunks.iter().zip(y_chunks) {
        // SAFETY: `[[u8; 8]; 8]` is 64 contiguous little-endian bytes, identical in layout to `f64x8`.
        let x = unsafe { (xc.as_ptr() as *const f64x8).read_unaligned() };
        let y = unsafe { (yc.as_ptr() as *const f64x8).read_unaligned() };
        let eq = x.to_bits().simd_eq(y.to_bits()) | (x.is_nan() & y.is_nan());
        if !eq.all() {
            return false;
        }
    }
    x_tail
        .iter()
        .zip(y_tail)
        .all(|(&x, &y)| canonical_f64_bits(x) == canonical_f64_bits(y))
}

/// Compares two ARRAY views by logical type, shape, and row-major elements regardless of
/// `array_type` header bits, alignment padding, or `DERIVED_FLAG` representation.
///
/// # Safety
/// Both views are readable ARRAY views.
#[inline(always)]
unsafe fn is_same_array(a: View, b: View, ty: SqlType) -> bool {
    if a.is_null() || b.is_null() {
        return a.is_null() == b.is_null();
    }
    // SAFETY: forwarded to the caller.
    let (Ok(Some(aa)), Ok(Some(bb))) =
        (unsafe { Array::read(a, ty) }, unsafe { Array::read(b, ty) })
    else {
        return false;
    };
    if aa.ty() != bb.ty() || aa.shape() != bb.shape() {
        return false;
    }
    if let (Some(xs), Some(ys)) = (aa.contiguous(), bb.contiguous()) {
        return is_same_contiguous_f64(xs, ys);
    }
    let dims = aa.dims();
    let (a_strides, b_strides) = (aa.broadcast_strides(dims), bb.broadcast_strides(dims));
    let inner = dims.saturating_sub(1);
    let len = aa.length(inner);
    let (sa, sb) = (a_strides[inner], b_strides[inner]);
    let mut is_equal = true;
    let ok = walk(
        aa.shape(),
        [&a_strides, &b_strides],
        #[inline(always)]
        |[at_a, at_b]| -> KernelResult<()> {
            if !is_equal {
                return Ok(());
            }
            let xs = aa.run(at_a, sa, len)?.elements;
            let ys = bb.run(at_b, sb, len)?.elements;
            if sa == 1 && sb == 1 {
                if !is_same_contiguous_f64(xs, ys) {
                    is_equal = false;
                }
                return Ok(());
            }
            for i in 0..len {
                let x = canonical_f64_bits(xs[i * sa]);
                let y = canonical_f64_bits(ys[i * sb]);
                if x != y {
                    is_equal = false;
                    break;
                }
            }
            Ok(())
        },
    )
    .is_ok();
    ok && is_equal
}

/// Whether `size` bytes at two addresses are equal. For texts of 5 to 34 bytes it takes 1.6
/// ns where a call of `memcmp` takes 2.6, on an M4 Pro.
///
/// # Safety
/// Both have so many readable bytes.
#[inline(always)]
unsafe fn has_same_bytes(a: u64, b: u64, size: usize) -> bool {
    /// # Safety
    /// The bytes from `at` on are readable, as many as a `T` has.
    #[inline(always)]
    unsafe fn is_same<T: PartialEq>(a: u64, b: u64, at: usize) -> bool {
        let read = |from: u64| (from as usize + at) as *const T;
        // SAFETY: forwarded to the caller.
        unsafe { read(a).read_unaligned() == read(b).read_unaligned() }
    }
    // SAFETY: every load ends at or before the byte `size`; the last one may overlap the one
    // before it.
    unsafe {
        match size {
            0..4 => (0..size).all(|at| is_same::<u8>(a, b, at)),
            4..8 => is_same::<u32>(a, b, 0) & is_same::<u32>(a, b, size - 4),
            8..=16 => is_same::<u64>(a, b, 0) & is_same::<u64>(a, b, size - 8),
            _ => {
                let mut at = 0;
                while at < size - 16 {
                    if !is_same::<u8x16>(a, b, at) {
                        return false;
                    }
                    at += 16;
                }
                is_same::<u8x16>(a, b, size - 16)
            }
        }
    }
}

/// Returns the first index holding `-0.0` or a non-canonical `NaN` in an `f32` slice, or `None`
/// when all values are already canonical (allowing zero-copy borrowing).
struct FindNonCanonicalF32<'a>(&'a [f32]);

impl SimdTask for FindNonCanonicalF32<'_> {
    type Output = Option<usize>;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> Option<usize> {
        const NEG_ZERO: u32 = (-0.0f32).to_bits();
        const CANON_NAN: u32 = f32::NAN.to_bits();
        let neg_zero = u32x16::splat(NEG_ZERO);
        let canon_nan = u32x16::splat(CANON_NAN);
        let (chunks, tail) = self.0.as_chunks::<16>();
        for (i, ch) in chunks.iter().enumerate() {
            let v = f32x16::from_array(*ch);
            let bits = v.to_bits();
            let bad = bits.simd_eq(neg_zero) | (v.is_nan() & bits.simd_ne(canon_nan));
            if bad.any() {
                return Some(i * 16);
            }
        }
        let base = chunks.len() * 16;
        for (i, &x) in tail.iter().enumerate() {
            let bits = x.to_bits();
            if bits == NEG_ZERO || (x.is_nan() && bits != CANON_NAN) {
                return Some(base + i);
            }
        }
        None
    }
}

/// Branchlessly canonicalizes `-0.0 -> +0.0` and all `NaN` bit patterns to `f32::NAN`.
struct CanonicalizeF32<'a>(&'a mut [f32]);

impl SimdTask for CanonicalizeF32<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let zero = f32x16::splat(0.0);
        let canon_nan = f32x16::splat(f32::NAN);
        let (chunks, tail) = self.0.as_chunks_mut::<16>();
        for ch in chunks {
            let v = f32x16::from_array(*ch) + zero;
            let out = v.is_nan().select(canon_nan, v);
            *ch = out.to_array();
        }
        for slot in tail {
            let x = *slot + 0.0;
            *slot = if x.is_nan() { f32::NAN } else { x };
        }
    }
}

/// Returns the first index holding `-0.0` or a non-canonical `NaN` in an `f64` slice, or `None`
/// when all values are already canonical (allowing zero-copy borrowing).
struct FindNonCanonicalF64<'a>(&'a [f64]);

impl SimdTask for FindNonCanonicalF64<'_> {
    type Output = Option<usize>;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> Option<usize> {
        const NEG_ZERO: u64 = (-0.0f64).to_bits();
        const CANON_NAN: u64 = f64::NAN.to_bits();
        let neg_zero = u64x8::splat(NEG_ZERO);
        let canon_nan = u64x8::splat(CANON_NAN);
        let (chunks, tail) = self.0.as_chunks::<8>();
        for (i, ch) in chunks.iter().enumerate() {
            let v = f64x8::from_array(*ch);
            let bits = v.to_bits();
            let bad = bits.simd_eq(neg_zero) | (v.is_nan() & bits.simd_ne(canon_nan));
            if bad.any() {
                return Some(i * 8);
            }
        }
        let base = chunks.len() * 8;
        for (i, &x) in tail.iter().enumerate() {
            let bits = x.to_bits();
            if bits == NEG_ZERO || (x.is_nan() && bits != CANON_NAN) {
                return Some(base + i);
            }
        }
        None
    }
}

/// Branchlessly canonicalizes `-0.0 -> +0.0` and all `NaN` bit patterns to `f64::NAN`.
struct CanonicalizeF64<'a>(&'a mut [f64]);

impl SimdTask for CanonicalizeF64<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let zero = f64x8::splat(0.0);
        let canon_nan = f64x8::splat(f64::NAN);
        let (chunks, tail) = self.0.as_chunks_mut::<8>();
        for ch in chunks {
            let v = f64x8::from_array(*ch) + zero;
            let out = v.is_nan().select(canon_nan, v);
            *ch = out.to_array();
        }
        for slot in tail {
            let x = *slot + 0.0;
            *slot = if x.is_nan() { f64::NAN } else { x };
        }
    }
}

/// Canonicalizes `-0.0` and non-canonical `NaN` bit patterns in a `FLOAT` [`ColumnReader`],
/// staying zero-copy when every value in the batch is already canonical.
#[inline]
fn canonicalize_f32_reader(reader: &mut ColumnReader, tier: Tier) -> KernelResult<()> {
    let values = reader.vector().values::<f32>()?;
    if let Some(first) = dispatch(tier, FindNonCanonicalF32(values)) {
        let owned = reader.values_mut::<f32>()?;
        dispatch(tier, CanonicalizeF32(&mut owned[first..]));
    }
    Ok(())
}

/// Canonicalizes `-0.0` and non-canonical `NaN` bit patterns in a `DOUBLE` [`ColumnReader`],
/// staying zero-copy when every value in the batch is already canonical.
#[inline]
fn canonicalize_f64_reader(reader: &mut ColumnReader, tier: Tier) -> KernelResult<()> {
    let values = reader.vector().values::<f64>()?;
    if let Some(first) = dispatch(tier, FindNonCanonicalF64(values)) {
        let owned = reader.values_mut::<f64>()?;
        dispatch(tier, CanonicalizeF64(&mut owned[first..]));
    }
    Ok(())
}

/// Turns nanoseconds into the microseconds they equal, or into NULL, and marks each time
/// that equals none.
struct ToMicros<'a> {
    times: &'a mut [i64],
    is_unequal: &'a mut [bool],
}

impl SimdTask for ToMicros<'_> {
    /// Whether any time equals none.
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        // A product instead of a quotient: modulo 2^64 a multiple of 125 times the inverse of
        // 125 is its quotient, and any other number is taken out of the range of these. By the
        // compiled code this takes 7 instructions per row with AVX2 and 1.8 with AVX-512, a
        // division by the constant 16 and 3.3.
        const INVERSE: i64 = 0x1CAC_0831_26E9_78D5;
        const _: () = assert!(INVERSE.wrapping_mul(125) == 1);
        const LAST: i64 = i64::MAX / 1_000;
        const NULL: i64 = i64::MIN;
        let mut has_unequal = false;
        for (time, is_unequal) in self.times.iter_mut().zip(self.is_unequal) {
            let nanos = *time;
            let micros = (nanos >> 3).wrapping_mul(INVERSE);
            let is_exact = (nanos & 7 == 0) & (-LAST..=LAST).contains(&micros);
            *time = if is_exact { micros } else { NULL };
            let equals_none = !is_exact & (nanos != NULL);
            *is_unequal |= equals_none;
            has_unequal |= equals_none;
        }
        has_unequal
    }
}

/// The values of a key column by their width.
#[derive(Copy, Clone)]
enum Column<'a> {
    One(&'a [u8]),
    Two(&'a [u16]),
    Four(&'a [u32]),
    Eight(&'a [u64]),
    Sixteen(&'a [[u64; 2]]),
    ThirtyTwo(&'a [[u64; 4]]),
    Views(&'a [View]),
}

impl<'a> Column<'a> {
    fn of(vector: &'a Vector, ty: SqlType) -> KernelResult<Self> {
        Ok(match vector.width() {
            _ if ty.is_variable() => Column::Views(vector.values()?),
            1 => Column::One(vector.values()?),
            2 => Column::Two(vector.values()?),
            4 => Column::Four(vector.values()?),
            8 => Column::Eight(vector.values()?),
            16 => Column::Sixteen(vector.values()?),
            _ => Column::ThirtyTwo(vector.values()?),
        })
    }
}

/// Marks the rows whose value is NULL.
struct MarkNulls<'a> {
    values: Column<'a>,
    ty: SqlType,
    is_null: &'a mut [bool],
}

impl SimdTask for MarkNulls<'_> {
    /// Whether any value is NULL.
    type Output = KernelResult<bool>;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> KernelResult<bool> {
        let Self { values, ty, is_null } = self;
        let null =
            null_bytes(ty).ok_or_else(|| KernelError::invalid(format!("{ty} has no NULL")))?;
        let mut words = [0; 4];
        for (word, bytes) in words.iter_mut().zip(null.as_chunks::<8>().0) {
            *word = u64::from_le_bytes(*bytes);
        }
        let [first, second, ..] = words;
        let mut has_nulls = false;
        // loops, not closures: only these compile for the tier, see `simd`
        macro_rules! mark {
            ($values:expr, $value:ident => $test:expr) => {
                for (is_null, &$value) in is_null.iter_mut().zip($values) {
                    let test = $test;
                    *is_null |= test;
                    has_nulls |= test;
                }
            };
        }
        match (ty.tag(), values) {
            // types without a NULL
            (tag::BOOLEAN | tag::BYTE | tag::SHORT, _) => {}
            (tag::FLOAT, Column::Four(values)) => mark!(values, v => f32::from_bits(v).is_nan()),
            (tag::DOUBLE, Column::Eight(values)) => mark!(values, v => f64::from_bits(v).is_nan()),
            (_, Column::One(values)) => mark!(values, v => v == first as u8),
            (_, Column::Two(values)) => mark!(values, v => v == first as u16),
            (_, Column::Four(values)) => mark!(values, v => v == first as u32),
            (_, Column::Eight(values)) => mark!(values, v => v == first),
            (_, Column::Sixteen(values)) => mark!(values, v => v == [first, second]),
            (_, Column::ThirtyTwo(values)) => mark!(values, v => v == words),
            (_, Column::Views(values)) => mark!(values, v => v.is_null()),
        }
        Ok(has_nulls)
    }
}

/// What a column brings to the words of its keys.
#[derive(Copy, Clone)]
enum Part {
    /// The word is the sign-extended value.
    Whole,
    /// The value starts at this bit of the word.
    Packed(u32),
    /// The word is the hash of the columns so far, and those of this type come next.
    Hashed(SqlType),
}

/// The hashes that a loop folds at once.
const HASH_LANES: usize = 8;

type Lanes<T> = std::simd::Simd<T, HASH_LANES>;

/// Adds a column to the words of the keys.
struct AddColumn<'a> {
    values: Column<'a>,
    part: Part,
    words: &'a mut [u64],
}

impl SimdTask for AddColumn<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> KernelResult<()> {
        let words = self.words;
        // loops, not closures: only these compile for the tier, see `simd`
        macro_rules! each {
            ($values:expr, |$word:ident, $value:ident| $new:expr) => {
                for (word, &$value) in words.iter_mut().zip($values) {
                    let $word = *word;
                    *word = $new;
                }
            };
        }
        // the same for many values at once
        macro_rules! fold {
            ($values:expr) => {{
                let (lanes, rest) = words.as_chunks_mut::<HASH_LANES>();
                let (values, last) = $values.as_chunks::<HASH_LANES>();
                for (words, &values) in lanes.iter_mut().zip(values) {
                    let values = Lanes::from_array(values).cast();
                    *words = fold_words(Lanes::from_array(*words), values).to_array();
                }
                for (word, &value) in rest.iter_mut().zip(last) {
                    *word = fold_word(*word, value as u64);
                }
            }};
        }
        match (self.part, self.values) {
            (Part::Whole, Column::One(values)) => each!(values, |_w, v| v as i8 as i64 as u64),
            (Part::Whole, Column::Two(values)) => each!(values, |_w, v| v as i16 as i64 as u64),
            (Part::Whole, Column::Four(values)) => each!(values, |_w, v| v as i32 as i64 as u64),
            (Part::Whole, Column::Eight(values)) => each!(values, |_w, v| v),
            (Part::Packed(at), Column::One(values)) => each!(values, |w, v| w | (v as u64) << at),
            (Part::Packed(at), Column::Two(values)) => each!(values, |w, v| w | (v as u64) << at),
            (Part::Packed(at), Column::Four(values)) => each!(values, |w, v| w | (v as u64) << at),
            (Part::Hashed(_), Column::One(values)) => fold!(values),
            (Part::Hashed(_), Column::Two(values)) => fold!(values),
            (Part::Hashed(_), Column::Four(values)) => fold!(values),
            (Part::Hashed(_), Column::Eight(values)) => fold!(values),
            (Part::Hashed(_), Column::Sixteen(values)) => {
                let (lanes, rest) = words.as_chunks_mut::<HASH_LANES>();
                let (values, last) = values.as_chunks::<HASH_LANES>();
                for (words, values) in lanes.iter_mut().zip(values) {
                    if let ([low, high], _) = values.as_flattened().as_chunks::<HASH_LANES>() {
                        let low = Lanes::from_array(*low);
                        let (first, second) = low.deinterleave(Lanes::from_array(*high));
                        let hashes = fold_words(Lanes::from_array(*words), first);
                        *words = fold_words(hashes, second).to_array();
                    }
                }
                for (word, value) in rest.iter_mut().zip(last) {
                    *word = fold_word(fold_word(*word, value[0]), value[1]);
                }
            }
            (Part::Hashed(_), Column::ThirtyTwo(values)) => {
                each!(values, |w, v| {
                    let half = fold_word(fold_word(w, v[0]), v[1]);
                    fold_word(fold_word(half, v[2]), v[3])
                })
            }
            // SAFETY: the views of the batch are readable, see `KeyReader::read`.
            (Part::Hashed(ty), Column::Views(values)) if ty.is_text() => unsafe {
                texts::fold(ty, words, values)
            },
            (Part::Hashed(ty), Column::Views(values)) => {
                each!(values, |w, v| fold_word(w, word_of_view(v, ty)))
            }
            _ => return Err(KernelError::invalid("a key wider than its word")),
        }
        Ok(())
    }
}

/// What stands for a BINARY or an ARRAY in the hash of its key.
#[inline(always)]
fn word_of_view(value: View, ty: SqlType) -> u64 {
    if value.is_null() {
        return value.head();
    }
    if ty.tag() == tag::ARRAY {
        // SAFETY: the views of the batch are readable, see `KeyReader::read`.
        return unsafe { hash_array(value, ty) };
    }
    // SAFETY: the views of the batch are readable, see `KeyReader::read`.
    hash_var(unsafe { value.bytes(ty) })
}

/// Hashes an ARRAY by canonical type, shape, and row-major elements so flat, aligned, and derived
/// representations of equal arrays produce identical hashes.
///
/// # Safety
/// `value` is a readable non-null ARRAY view.
#[inline(always)]
pub(crate) unsafe fn hash_array(value: View, ty: SqlType) -> u64 {
    // SAFETY: forwarded to the caller.
    let Ok(Some(array)) = (unsafe { Array::read(value, ty) }) else {
        return View::NULL.head();
    };
    let mut hash = fold_word(COLUMNS_SEED, array.ty().code() as u64);
    hash = fold_word(hash, array.dims() as u64);
    for &dim in array.shape() {
        hash = fold_word(hash, u32::from_le_bytes(dim) as u64);
    }
    if let Some(elems) = array.contiguous() {
        for &elem in elems {
            hash = fold_word(hash, canonical_f64_bits(elem));
        }
    } else {
        let _ = array.for_each_run(
            #[inline(always)]
            |run| {
                for i in 0..run.len {
                    let elem = run.elements[i * run.stride];
                    hash = fold_word(hash, canonical_f64_bits(elem));
                }
                Ok(())
            },
        );
    }
    finish_columns(hash)
}

/// Ends the words of keys of several columns, and hashes.
struct EndWords<'a> {
    form: KeyForm,
    words: &'a mut [u64],
}

impl SimdTask for EndWords<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        match self.form {
            KeyForm::Hash => {
                let (lanes, rest) = self.words.as_chunks_mut::<HASH_LANES>();
                for words in lanes {
                    *words = finish_hashes(Lanes::from_array(*words)).to_array();
                }
                for word in rest {
                    *word = finish_columns(*word);
                }
            }
            // a row keeps 4 bytes, which read as this word
            KeyForm::Word32 => {
                for word in self.words {
                    *word = *word as i32 as i64 as u64;
                }
            }
            KeyForm::Word64 => {}
        }
    }
}

/// Writes each value to its pair, from the byte `at` on.
struct PutPairs<'a> {
    values: Column<'a>,
    pairs: &'a mut [[u64; 2]],
    at: usize,
}

impl SimdTask for PutPairs<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> KernelResult<()> {
        #[inline(always)]
        fn put<T: Value>(values: &[T], pairs: &mut [[u64; 2]], at: usize) -> KernelResult<()> {
            if at + size_of::<T>() > size_of::<[u64; 2]>() {
                return Err(KernelError::invalid("a key wider than two words"));
            }
            for (pair, &value) in pairs.iter_mut().zip(values) {
                // SAFETY: the value lies in the pair, as checked.
                unsafe { ((pair as *mut [u64; 2]).byte_add(at) as *mut T).write_unaligned(value) };
            }
            Ok(())
        }
        let (pairs, at) = (self.pairs, self.at);
        match self.values {
            Column::One(values) => put(values, pairs, at),
            Column::Two(values) => put(values, pairs, at),
            Column::Four(values) => put(values, pairs, at),
            Column::Eight(values) => put(values, pairs, at),
            Column::Sixteen(values) => put(values, pairs, at),
            _ => Err(KernelError::invalid("a key wider than two words")),
        }
    }
}

/// Hashes the words of `rows` rows.
struct HashWords<'a> {
    words: &'a [Words],
    hashes: &'a mut [Words],
    rows: usize,
}

impl SimdTask for HashWords<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let mut rest = self.rows;
        for (words, hashes) in self.words.iter().zip(self.hashes.iter_mut()) {
            if rest == 0 {
                break;
            }
            let len = rest.min(CHUNK);
            simd.hash_words(words, &mut hashes.0, len);
            rest -= len;
        }
    }
}

/// Hashes the keys of the `len` rows from `start` on, at most [`CHUNK`].
///
/// # Safety
/// The rows lie `stride` bytes apart and start with their word.
pub unsafe fn hash_rows(
    form: KeyForm,
    tier: Tier,
    start: u64,
    stride: usize,
    len: usize,
    hashes: &mut [u64; CHUNK],
) {
    let len = len.min(CHUNK);
    let rows = (0..len).map(|at| start + (at * stride) as u64);
    if form == KeyForm::Hash {
        // SAFETY: forwarded to the caller.
        unsafe { read_words(form, rows, &mut hashes[..len]) };
        return;
    }
    let mut words = Words::new();
    // SAFETY: forwarded to the caller.
    unsafe { read_words(form, rows, &mut words.0[..len]) };
    words.pad(len);
    dispatch(tier, HashChunk { words: &words, hashes, len });
}

/// Reads the word of each of `rows`.
///
/// # Safety
/// The rows start with their word.
unsafe fn read_words(form: KeyForm, rows: impl Iterator<Item = u64>, words: &mut [u64]) {
    with_word!(form, W => {
        for (word, row) in words.iter_mut().zip(rows) {
            // SAFETY: forwarded to the caller.
            *word = unsafe { W::read(row) }.word();
        }
    });
}

struct HashChunk<'a> {
    words: &'a Words,
    hashes: &'a mut [u64; CHUNK],
    len: usize,
}

impl SimdTask for HashChunk<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        simd.hash_words(self.words, self.hashes, self.len);
    }
}

/// Adds the words of `rows` rows to the range of the keys. Stops at a range whose ends lie
/// more than `limit` apart, for a caller that has no use for it.
pub struct FoldRange<'a> {
    pub words: &'a [Words],
    pub rows: usize,
    pub sentinel: i64,
    pub limit: u64,
    pub range: &'a mut KeyRange,
}

impl SimdTask for FoldRange<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let mut rest = self.rows;
        for words in self.words {
            if rest == 0 {
                break;
            }
            let len = rest.min(CHUNK);
            simd.fold_range(words, len, self.sentinel, self.range);
            if !self.range.is_empty() && self.range.distance() > self.limit {
                break;
            }
            rest -= len;
        }
    }
}

/// The first `rows` words of `chunks`.
fn flat(chunks: &[Words], rows: usize) -> &[u64] {
    let len = rows.min(chunks.len() * CHUNK);
    // SAFETY: `Words` is `[u64; CHUNK]` without padding, as its size is a multiple of
    // its alignment, so the chunks are `len` words or more back to back.
    unsafe { slice::from_raw_parts(chunks.as_ptr() as *const u64, len) }
}

/// Lazily boxes [`KeyDictState`] on first `layout::DICT` batch.
fn ensure_key_dict<'a>(
    slot: &'a mut Option<Box<KeyDictState, QdbAllocator>>,
    allocator: &QdbAllocator,
) -> KernelResult<&'a mut KeyDictState> {
    match slot {
        Some(state) => Ok(state),
        none => Ok(none.insert(Box::try_new_in(
            KeyDictState::new(allocator),
            allocator.clone(),
        )?)),
    }
}

/// Ensures per-column dictionary cache vectors have `count` slots.
fn ensure_dict_slots(
    count: usize,
    allocator: &QdbAllocator,
    hashes: &mut AcVec<DictHashCache>,
    codes: &mut AcVec<AcVec<i32>>,
    batch: &mut AcVec<Option<(u64, u32)>>,
) -> KernelResult<()> {
    if hashes.len() < count {
        hashes.resize_with(count, || DictHashCache::new(allocator))?;
    }
    if codes.len() < count {
        codes.resize_with(count, || AcVec::new_in(allocator.clone()))?;
    }
    if batch.len() < count {
        batch.resize_with(count, || None)?;
    }
    Ok(())
}

/// Materializes the `rows` `i32` dictionary codes selected by `dict.mapping` into `out`.
/// Folds a dictionary-encoded `VARCHAR` key column into `words`, caching each code's hash once
/// per row group in `DictHashCache` so repeated strings skip byte hashing while producing
/// bit-for-bit identical hashes to [`texts::fold`].
struct FoldDictHashes<'a> {
    cache: &'a mut DictHashCache,
    codes: &'a [i32],
    views: &'a [View],
    words: &'a mut [u64],
}

impl SimdTask for FoldDictHashes<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { cache, codes, views, words } = self;
        let null_word = View::NULL.head() & KEY_MASK;
        for (word, (&code, view)) in words.iter_mut().zip(codes.iter().zip(views.iter())) {
            let text = if code < 0 {
                null_word
            } else {
                cache.get_or_compute(code as u32, || {
                    // SAFETY: `views` came from `reader.read` on the live batch.
                    unsafe { texts::word_of(view) }
                })
            };
            *word = fold_word(*word, text);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::Isa;
    use crate::kernel::test_seed;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    #[test]
    fn nanoseconds_become_the_microseconds_they_equal() {
        const LAST: i64 = i64::MAX / 1_000 * 1_000;
        let mut rng = StdRng::seed_from_u64(test_seed());
        let mut nanos = vec![i64::MIN, i64::MIN + 1, i64::MIN + 808, i64::MAX, LAST + 8];
        for near in [0, 1_000, 1_700_000_000_123_456_000, LAST - 1_000, LAST] {
            for time in [near, -near] {
                nanos.extend((-130..=130).map(|part| time.saturating_add(part)));
            }
        }
        // any number, a multiple of 8, and one of 1,000
        nanos.extend((0..30_000).map(|at| match at % 3 {
            0 => rng.random(),
            1 => rng.random::<i64>() << 3,
            _ => rng.random_range(-LAST / 1_000..=LAST / 1_000) * 1_000,
        }));
        let expected = nanos.iter().map(|&nanos| match nanos {
            i64::MIN => (i64::MIN, false),
            _ if nanos % 1_000 == 0 => (nanos / 1_000, false),
            _ => (i64::MIN, true),
        });
        let expected: Vec<_> = expected.collect();
        let tiers = Isa::ALL.iter().filter(|isa| isa.is_supported());
        for tier in tiers.map(|&isa| Tier::new(isa).unwrap()) {
            let mut times = nanos.clone();
            let mut is_unequal = vec![false; nanos.len()];
            let task = ToMicros { times: &mut times, is_unequal: &mut is_unequal };
            dispatch(tier, task);
            let found: Vec<_> = times.into_iter().zip(is_unequal).collect();
            assert!(found == expected, "{}", tier.isa().name());
        }
    }

    /// Keys whose hashes differ never compare their texts, so no test of a table sees a wrong
    /// answer for texts that differ.
    #[test]
    fn texts_differ_when_one_byte_does() {
        let text: Vec<u8> = (0..100u8).collect();
        for size in 0..70 {
            for from in 0..9 {
                let a = &text[from..from + size];
                let mut b = a.to_vec();
                let is_same = |b: &[u8]| {
                    // SAFETY: both have `size` bytes.
                    unsafe { has_same_bytes(a.as_ptr() as u64, b.as_ptr() as u64, size) }
                };
                assert!(is_same(&b), "{size}");
                for at in 0..size {
                    b[at] ^= 1;
                    assert!(!is_same(&b), "{size} {at}");
                    b[at] ^= 1;
                }
            }
        }
    }

    #[test]
    fn contiguous_f64_arrays_compare_canonical_nan_and_signed_zero_across_tiers() {
        struct CheckSameF64<'a>(&'a [[u8; 8]], &'a [[u8; 8]]);
        impl SimdTask for CheckSameF64<'_> {
            type Output = bool;
            #[inline(always)]
            fn run<S: Simd>(self, _: S) -> bool {
                is_same_contiguous_f64(self.0, self.1)
            }
        }

        let nans: [u64; 4] = [
            0x7FF8_0000_0000_0000,
            0xFFF8_0000_0000_0000,
            0x7FF0_0000_0000_0001,
            0xFFF8_0000_0000_0042,
        ];
        let specials: [f64; 10] = [
            f64::NEG_INFINITY,
            f64::MIN,
            -1.25,
            -f64::MIN_POSITIVE,
            -0.0,
            0.0,
            f64::MIN_POSITIVE,
            1.25,
            f64::MAX,
            f64::INFINITY,
        ];
        let to_bytes = |vals: &[f64], pad: usize| -> Vec<u8> {
            let mut buf = vec![0xAAu8; pad];
            for &v in vals {
                buf.extend_from_slice(&v.to_le_bytes());
            }
            buf
        };

        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            for len in [0usize, 1, 2, 7, 8, 9, 15, 16, 17, 31, 32, 33, 67] {
                let mut a = Vec::with_capacity(len);
                let mut b = Vec::with_capacity(len);
                for i in 0..len {
                    if i % 5 == 0 {
                        a.push(f64::from_bits(nans[i % nans.len()]));
                        b.push(f64::from_bits(nans[(i + 1) % nans.len()]));
                    } else {
                        let v = specials[i % specials.len()];
                        a.push(v);
                        b.push(v);
                    }
                }
                for pad in [0usize, 1, 3, 7] {
                    let ab = to_bytes(&a, pad);
                    let bb = to_bytes(&b, pad);
                    assert!(
                        dispatch(
                            tier,
                            CheckSameF64(
                                ab[pad..].as_chunks::<8>().0,
                                bb[pad..].as_chunks::<8>().0
                            ),
                        ),
                        "expected equal isa={} len={len} pad={pad}",
                        isa.name()
                    );
                }
                for flip in 0..len {
                    let mut c = b.clone();
                    c[flip] = if a[flip].is_nan() {
                        0.0
                    } else if a[flip] == 0.0 {
                        // Flip sign of zero: +0.0 and -0.0 must be distinct.
                        f64::from_bits(a[flip].to_bits() ^ (1u64 << 63))
                    } else if a[flip].is_infinite() {
                        -a[flip]
                    } else {
                        f64::from_bits(nans[0])
                    };
                    let ab = to_bytes(&a, 0);
                    let cb = to_bytes(&c, 0);
                    assert!(
                        !dispatch(
                            tier,
                            CheckSameF64(ab.as_chunks::<8>().0, cb.as_chunks::<8>().0),
                        ),
                        "expected mismatch isa={} len={len} flip={flip}",
                        isa.name()
                    );
                }
            }
        }
    }

    #[test]
    fn key_reader_canonicalizes_float_and_double_nans_and_signed_zero() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::tests::fixed;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Mix +NaN, -NaN, quiet/signaling payload NaNs, -0.0, +0.0, +/-Inf, and finite values
        // across >= 32 rows so both SIMD chunks and scalar tails run.
        let f64_vals: Vec<f64> = vec![
            f64::NAN,
            f64::from_bits(0xFFF8_0000_0000_0000), // -qNaN (e.g. -d)
            f64::from_bits(0x7FF0_0000_0000_0001), // +sNaN
            f64::from_bits(0xFFF8_0000_0000_0042), // -payload NaN
            -0.0,
            0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1.5,
            -2.25,
            f64::NAN,
            -0.0,
            0.0,
            f64::from_bits(0x7FF8_0000_0000_1234),
            42.0,
            -42.0,
            -0.0,
            f64::from_bits(0xFFF0_0000_0000_0001),
            0.0,
        ];
        let f32_vals: Vec<f32> = vec![
            f32::NAN,
            f32::from_bits(0xFFC0_0000), // -qNaN
            f32::from_bits(0x7F80_0001), // +sNaN
            f32::from_bits(0xFFC0_0042), // -payload NaN
            -0.0,
            0.0,
            f32::INFINITY,
            f32::NEG_INFINITY,
            1.5,
            -2.25,
            f32::NAN,
            -0.0,
            0.0,
            f32::from_bits(0x7FC0_1234),
            42.0,
            -42.0,
            -0.0,
            f32::from_bits(0xFF80_0001),
            0.0,
        ];
        let ints: Vec<i32> = vec![7; f64_vals.len()];
        let rows = f64_vals.len();

        let make_shape = |parts: &[(SqlType, bool)]| {
            let mut v = AcVec::with_capacity_in(parts.len(), alloc.clone()).unwrap();
            for &(ty, is_null_equal) in parts {
                v.push(KeyPart { ty, is_null_equal }).unwrap();
            }
            KeyShape::of(v).unwrap()
        };
        let is_unequal = |reader: &KeyReader, i: usize| reader.unequal().is_some_and(|u| u[i]);

        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };

            // 1. Single DOUBLE key (`Word64`), both `is_null_equal = true` and `false`.
            for is_null_equal in [true, false] {
                let shape = make_shape(&[(SqlType::DOUBLE, is_null_equal)]);
                let mut reader = KeyReader::new(&shape, &alloc).unwrap();
                let cols = [fixed(SqlType::DOUBLE, &f64_vals)];
                // SAFETY: `cols` stays live across `read`.
                unsafe {
                    reader
                        .read(&shape, &cols, &[0], rows, SymbolKeys::Own, tier)
                        .unwrap();
                }
                let words = reader.words();
                // All 4 NaN variants produce identical canonical quiet NaN bits.
                for (i, &w) in words.iter().enumerate().take(4) {
                    assert_eq!(
                        w,
                        f64::NAN.to_bits(),
                        "f64 NaN row {i} isa={} ne={is_null_equal}",
                        isa.name()
                    );
                    assert_eq!(is_unequal(&reader, i), !is_null_equal);
                }
                // -0.0 and +0.0 produce identical canonical +0.0 bits.
                assert_eq!(words[4], 0.0f64.to_bits(), "f64 -0.0 isa={}", isa.name());
                assert_eq!(words[5], 0.0f64.to_bits(), "f64 +0.0 isa={}", isa.name());
                assert!(!is_unequal(&reader, 4) && !is_unequal(&reader, 5));
                // Tail -0.0 and tail payload NaN also canonicalized.
                assert_eq!(words[16], 0.0f64.to_bits());
                assert_eq!(words[17], f64::NAN.to_bits());
                assert_eq!(words[18], 0.0f64.to_bits());
                // Input buffer was NOT mutated in place.
                assert_eq!(f64_vals[4].to_bits(), (-0.0f64).to_bits());
                assert_eq!(f64_vals[1].to_bits(), 0xFFF8_0000_0000_0000);
            }

            // 2. Single FLOAT key (`Word32`), both `is_null_equal = true` and `false`.
            for is_null_equal in [true, false] {
                let shape = make_shape(&[(SqlType::FLOAT, is_null_equal)]);
                let mut reader = KeyReader::new(&shape, &alloc).unwrap();
                let cols = [fixed(SqlType::FLOAT, &f32_vals)];
                // SAFETY: `cols` stays live across `read`.
                unsafe {
                    reader
                        .read(&shape, &cols, &[0], rows, SymbolKeys::Own, tier)
                        .unwrap();
                }
                let canon_nan_w = f32::NAN.to_bits() as i32 as u64;
                let words = reader.words();
                for (i, &w) in words.iter().enumerate().take(4) {
                    assert_eq!(
                        w,
                        canon_nan_w,
                        "f32 NaN row {i} isa={} ne={is_null_equal}",
                        isa.name()
                    );
                    assert_eq!(is_unequal(&reader, i), !is_null_equal);
                }
                assert_eq!(words[4], 0, "f32 -0.0 isa={}", isa.name());
                assert_eq!(words[5], 0, "f32 +0.0 isa={}", isa.name());
                assert_eq!(words[16], 0);
                assert_eq!(words[17], canon_nan_w);
                assert_eq!(f32_vals[4].to_bits(), (-0.0f32).to_bits());
                assert_eq!(f32_vals[1].to_bits(), 0xFFC0_0000);
            }

            // 3. Composite `(DOUBLE, FLOAT, INT)` key (`KeyForm::Hash`): hashes match across
            //    all NaN bit patterns and across -0.0/+0.0.
            let shape = make_shape(&[
                (SqlType::DOUBLE, true),
                (SqlType::FLOAT, true),
                (SqlType::INT, true),
            ]);
            let mut reader = KeyReader::new(&shape, &alloc).unwrap();
            let cols = [
                fixed(SqlType::DOUBLE, &f64_vals),
                fixed(SqlType::FLOAT, &f32_vals),
                fixed(SqlType::INT, &ints),
            ];
            // SAFETY: `cols` stays live across `read`.
            unsafe {
                reader
                    .read(&shape, &cols, &[0, 1, 2], rows, SymbolKeys::Own, tier)
                    .unwrap();
            }
            let hashes = reader.words();
            for i in 1..4 {
                assert_eq!(
                    hashes[i],
                    hashes[0],
                    "composite NaN hash mismatch row {i} isa={}",
                    isa.name()
                );
            }
            assert_eq!(
                hashes[4],
                hashes[5],
                "composite -0.0 vs +0.0 hash mismatch isa={}",
                isa.name()
            );
            assert_eq!(hashes[16], hashes[5]);
            assert_eq!(hashes[17], hashes[0]);
        }
    }

    #[test]
    fn key_reader_fill_words_canonicalizes_deferred_dict_float_and_double() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::input::layout;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        let f64_dict: [f64; 6] = [
            f64::NAN,
            f64::from_bits(0xFFF8_0000_0000_0000), // -qNaN
            f64::from_bits(0x7FF0_0000_0000_0001), // +sNaN
            f64::from_bits(0xFFF8_0000_0000_0042), // -payload NaN
            -0.0,
            0.0,
        ];
        let f32_dict: [f32; 6] = [
            f32::NAN,
            f32::from_bits(0xFFC0_0000), // -qNaN
            f32::from_bits(0x7F80_0001), // +sNaN
            f32::from_bits(0xFFC0_0042), // -payload NaN
            -0.0,
            0.0,
        ];
        let codes: [i32; 19] = [0, 1, 2, 3, 4, 5, -1, 4, 5, 1, 2, 3, 0, 4, 5, -1, 4, 3, 5];
        let rows = codes.len();

        let make_shape = |ty: SqlType| {
            let mut v = AcVec::with_capacity_in(1, alloc.clone()).unwrap();
            v.push(KeyPart { ty, is_null_equal: true }).unwrap();
            KeyShape::of(v).unwrap()
        };

        let f64_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::DOUBLE.code(),
            data: codes.as_ptr() as u64,
            data_size: size_of_val(&codes) as u64,
            aux: f64_dict.as_ptr() as u64,
            aux_size: size_of_val(&f64_dict) as u64,
            symbols: 1,
            identity_step: 1,
            ..Default::default()
        };
        let f32_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::FLOAT.code(),
            data: codes.as_ptr() as u64,
            data_size: size_of_val(&codes) as u64,
            aux: f32_dict.as_ptr() as u64,
            aux_size: size_of_val(&f32_dict) as u64,
            symbols: 2,
            identity_step: 1,
            ..Default::default()
        };

        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };

            // Deferred single-key `layout::DICT` DOUBLE via `read_columns` + `fill_words`.
            let shape = make_shape(SqlType::DOUBLE);
            let mut reader = KeyReader::new(&shape, &alloc).unwrap();
            // SAFETY: `f64_desc` references live stack arrays across `read_columns` + `fill_words`.
            unsafe {
                reader
                    .read_columns(&shape, &[f64_desc], &[0], rows, tier)
                    .unwrap();
            }
            assert!(
                reader.has_pending_dict(),
                "single-key DICT DOUBLE must defer into pending_dict"
            );
            reader.fill_words(rows, SymbolKeys::Own, tier).unwrap();
            let words = reader.words();
            for &i in &[0usize, 1, 2, 3, 6, 9, 10, 11, 12, 15, 17] {
                assert_eq!(
                    words[i],
                    f64::NAN.to_bits(),
                    "deferred DICT DOUBLE NaN/NULL row {i} isa={}",
                    isa.name()
                );
            }
            for &i in &[4usize, 5, 7, 8, 13, 14, 16, 18] {
                assert_eq!(
                    words[i],
                    0.0f64.to_bits(),
                    "deferred DICT DOUBLE +/-0.0 row {i} isa={}",
                    isa.name()
                );
            }

            // Deferred single-key `layout::DICT` FLOAT via `read_columns` + `fill_words`.
            let shape = make_shape(SqlType::FLOAT);
            let mut reader = KeyReader::new(&shape, &alloc).unwrap();
            // SAFETY: `f32_desc` references live stack arrays across `read_columns` + `fill_words`.
            unsafe {
                reader
                    .read_columns(&shape, &[f32_desc], &[0], rows, tier)
                    .unwrap();
            }
            assert!(
                reader.has_pending_dict(),
                "single-key DICT FLOAT must defer into pending_dict"
            );
            reader.fill_words(rows, SymbolKeys::Own, tier).unwrap();
            let canon_f32_nan = f32::NAN.to_bits() as i32 as u64;
            let words = reader.words();
            for &i in &[0usize, 1, 2, 3, 6, 9, 10, 11, 12, 15, 17] {
                assert_eq!(
                    words[i],
                    canon_f32_nan,
                    "deferred DICT FLOAT NaN/NULL row {i} isa={}",
                    isa.name()
                );
            }
            for &i in &[4usize, 5, 7, 8, 13, 14, 16, 18] {
                assert_eq!(
                    words[i],
                    0,
                    "deferred DICT FLOAT +/-0.0 row {i} isa={}",
                    isa.name()
                );
            }
        }
    }
}
