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

//! What a sort orders: per row an [`Entry`] of the row's key and a 64-bit
//! reference of the row, which breaks the ties of equal keys.
//!
//! The bytes of a key order the keys, see [`crate::kernel::sort::encode`]. An
//! entry holds them as big-endian words, so that two keys compare as unsigned
//! integers, word by word.

use crate::kernel::prefetch::prefetch_read;
use std::cmp::Ordering;
use std::slice;

/// The bytes of a key that an entry of a variable-size key holds itself.
pub const PREFIX_BYTES: usize = 16;

/// The bytes that follow those of a key past its prefix: whoever reads the last of these
/// reads a word.
pub const PAST_BYTES: usize = size_of::<u64>();

/// How many entries ahead a loop that reads the bytes past their words asks for them.
pub const TAILS_AHEAD: usize = 16;

/// The key and the reference of one row.
///
/// # Safety
/// An entry consists of longs, any of which may hold any bits, and [`Entry::ROW_BYTES`] of
/// it come before the reference.
pub unsafe trait Entry: Copy + Default + Send + Sync + 'static {
    /// The bytes before the reference of the row.
    const ROW_BYTES: usize;

    /// The words of the key that the entry holds.
    const WORDS: usize;

    /// Whether a key may be longer than its words.
    const HAS_TAIL: bool;

    /// The word at `index`, which is less than [`Self::WORDS`].
    fn word(&self, index: usize) -> u64;

    fn word_mut(&mut self, index: usize) -> &mut u64;

    /// The reference of the row.
    fn row(&self) -> u64;

    fn set_row(&mut self, row: u64);

    /// The word at `index` of the key, also one that the entry does not hold; zeros past the
    /// end of the key.
    fn key_word(&self, index: usize) -> u64;

    /// Compares the first `words` words of two keys, see [`Entry::key_word`].
    fn compare_until(&self, other: &Self, words: usize) -> Ordering;

    /// Compares two keys that are equal in the words before `word`, see
    /// [`Entry::key_word`].
    fn compare_from(&self, other: &Self, word: usize) -> Ordering;

    /// Whether the key is longer than its words.
    fn has_more(&self) -> bool;

    /// Prepares a call of [`Entry::bits_from`] with the same `offset`.
    fn prefetch(&self, offset: usize);

    /// Whether the key is at most that of `other`.
    fn is_at_most(&self, other: &Self) -> bool;

    /// The bits that two keys have in common before the first in which they
    /// differ, all of them for equal keys.
    fn common_bits(&self, other: &Self) -> usize;

    /// The 64 bits of the key from bit `offset` on, zeros after its end: for
    /// keys that have the bits before in common, the order of what this returns
    /// is theirs, unless it is equal.
    fn bits_from(&self, offset: usize) -> u64;

    /// Replaces the words of a key that is longer than they are with those that
    /// follow, until [`Entry::ascend`].
    fn descend(&mut self);

    /// Ends the last [`Entry::descend`]: the words are those of `parent` again,
    /// the entry of a key equal to this one in them.
    fn ascend(&mut self, parent: &Self);

    /// Whether the entry goes before `other`: the order of the rows.
    #[inline(always)]
    fn is_before(&self, other: &Self) -> bool {
        match self.compare_from(other, 0) {
            Ordering::Less => true,
            Ordering::Equal => self.row() < other.row(),
            Ordering::Greater => false,
        }
    }
}

/// The entry of a key of at most `N` words, the last of them padded with zeros.
#[repr(C)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Fixed<const N: usize> {
    pub words: [u64; N],
    pub row: u64,
}

impl<const N: usize> Default for Fixed<N> {
    fn default() -> Self {
        Self { words: [0; N], row: 0 }
    }
}

// SAFETY: these are the longs of its words and its row.
unsafe impl<const N: usize> Entry for Fixed<N> {
    const ROW_BYTES: usize = std::mem::offset_of!(Self, row);
    const WORDS: usize = N;
    const HAS_TAIL: bool = false;

    #[inline(always)]
    fn word(&self, index: usize) -> u64 {
        self.words[index]
    }

    #[inline(always)]
    fn word_mut(&mut self, index: usize) -> &mut u64 {
        &mut self.words[index]
    }

    #[inline(always)]
    fn row(&self) -> u64 {
        self.row
    }

    #[inline(always)]
    fn set_row(&mut self, row: u64) {
        self.row = row;
    }

    #[inline(always)]
    fn key_word(&self, index: usize) -> u64 {
        self.words.get(index).copied().unwrap_or(0)
    }

    #[inline(always)]
    fn compare_until(&self, other: &Self, words: usize) -> Ordering {
        compare_words(&self.words[..words], &other.words[..words])
    }

    #[inline(always)]
    fn compare_from(&self, other: &Self, word: usize) -> Ordering {
        compare_words(&self.words[word..], &other.words[word..])
    }

    #[inline(always)]
    fn has_more(&self) -> bool {
        false
    }

    #[inline(always)]
    fn prefetch(&self, _offset: usize) {}

    #[inline(always)]
    fn is_at_most(&self, other: &Self) -> bool {
        if N == 1 {
            // a loop over a run then compares many pairs at once
            return self.words[0] <= other.words[0];
        }
        // no branch either: a subtraction that borrows in the end tells which is less
        let words = other.words.iter().zip(&self.words).rev();
        !words.fold(false, |borrow, (a, b)| a.borrowing_sub(*b, borrow).1)
    }

    #[inline(always)]
    fn common_bits(&self, other: &Self) -> usize {
        common_bits(&self.words, &other.words)
    }

    #[inline(always)]
    fn bits_from(&self, offset: usize) -> u64 {
        bits_from(&self.words, offset)
    }

    #[inline(always)]
    fn descend(&mut self) {}

    #[inline(always)]
    fn ascend(&mut self, _parent: &Self) {}

    #[inline(always)]
    fn is_before(&self, other: &Self) -> bool {
        // no branch, see `is_at_most`: the row is the last word
        let is_less = self.row < other.row;
        let words = self.words.iter().zip(&other.words).rev();
        words.fold(is_less, |borrow, (a, b)| a.borrowing_sub(*b, borrow).1)
    }
}

/// The entry of a key of any size: its first 16 bytes, padded with zeros, its
/// size, and where the bytes after the first 16 are.
///
/// No key is the beginning of another one, as each column of a key ends with a
/// terminator or has a fixed size. Keys equal in their first 16 bytes are
/// therefore equal, or both longer.
#[repr(C)]
#[derive(Copy, Clone, Debug, PartialEq, Eq, Default)]
pub struct Variable {
    words: [u64; PREFIX_BYTES / 8],
    len: u64,
    /// The address of the bytes past the prefix, none when the key has no more.
    tail: u64,
    row: u64,
}

impl Variable {
    /// The entry of the key whose first bytes are `words`, whose size is `len`
    /// and whose other bytes start at `tail`.
    ///
    /// # Safety
    /// For a `len` above [`PREFIX_BYTES`], `len - PREFIX_BYTES` bytes at `tail`, and
    /// [`PAST_BYTES`] more, stay readable for as long as the entry or a copy of it, and the
    /// first of them unchanged.
    #[inline(always)]
    pub unsafe fn new(words: [u64; 2], len: usize, tail: *const u8, row: u64) -> Self {
        Self { words, len: len as u64, tail: tail as u64, row }
    }

    /// How many bytes the key has.
    #[inline(always)]
    pub fn size(&self) -> usize {
        self.len as usize
    }

    #[inline(always)]
    pub fn bytes(&self) -> impl Iterator<Item = u8> + '_ {
        let words = self.words.iter().flat_map(|word| word.to_be_bytes());
        words.chain(self.tail().iter().copied()).take(self.size())
    }

    #[inline(always)]
    fn tail_len(&self) -> usize {
        (self.len as usize).saturating_sub(PREFIX_BYTES)
    }

    /// The bytes of the key past its words.
    #[inline(always)]
    pub fn tail(&self) -> &[u8] {
        let len = self.tail_len();
        if len == 0 {
            return &[];
        }
        // SAFETY: `new` made the entry over `len` bytes that outlive it.
        unsafe { slice::from_raw_parts(self.tail as *const u8, len) }
    }

    /// The word at `index` of the tail, zeros past its end.
    #[inline(always)]
    fn tail_word(&self, index: usize) -> u64 {
        self.tail_word_at(index * 8)
    }

    /// The word that begins with byte `from` of the tail, zeros past its end.
    #[inline(always)]
    fn tail_word_at(&self, from: usize) -> u64 {
        let len = self.tail_len();
        if from >= len {
            return 0;
        }
        // SAFETY: the word begins within the tail, after which [`PAST_BYTES`] are readable.
        let word = unsafe {
            (self.tail as *const u8)
                .add(from)
                .cast::<u64>()
                .read_unaligned()
        };
        // the bytes past the end hold anything
        u64::from_be(word) & u64::MAX << (64 - 8 * (len - from).min(8))
    }

    /// The first word from `word` on in which the tails differ.
    #[inline(always)]
    fn first_difference(&self, other: &Self, word: usize) -> Option<(usize, u64, u64)> {
        let words = word..self.tail_len().max(other.tail_len()).div_ceil(8);
        let mut pairs = words.map(|at| (at, self.tail_word(at), other.tail_word(at)));
        pairs.find(|(_, a, b)| a != b)
    }

    /// Moves the bytes past the prefix to `tail`, a copy of them.
    ///
    /// # Safety
    /// As for [`Self::new`].
    #[inline(always)]
    pub unsafe fn set_tail(&mut self, tail: *const u8) {
        self.tail = tail as u64;
    }
}

// SAFETY: all of its fields are longs. Only `new` and `set_tail`, unsafe themselves,
// make an entry whose tail is read.
unsafe impl Entry for Variable {
    const ROW_BYTES: usize = std::mem::offset_of!(Self, row);
    const WORDS: usize = PREFIX_BYTES / 8;
    const HAS_TAIL: bool = true;

    #[inline(always)]
    fn word(&self, index: usize) -> u64 {
        self.words[index]
    }

    #[inline(always)]
    fn word_mut(&mut self, index: usize) -> &mut u64 {
        &mut self.words[index]
    }

    #[inline(always)]
    fn row(&self) -> u64 {
        self.row
    }

    #[inline(always)]
    fn set_row(&mut self, row: u64) {
        self.row = row;
    }

    #[inline(always)]
    fn key_word(&self, index: usize) -> u64 {
        match self.words.get(index) {
            Some(&word) => word,
            None => self.tail_word(index - Self::WORDS),
        }
    }

    #[inline(always)]
    fn compare_until(&self, other: &Self, words: usize) -> Ordering {
        let held = words.min(Self::WORDS);
        let mut order = compare_words(&self.words[..held], &other.words[..held]);
        for word in 0..words - held {
            if order.is_ne() {
                break;
            }
            order = self.tail_word(word).cmp(&other.tail_word(word));
        }
        order
    }

    #[inline(always)]
    fn compare_from(&self, other: &Self, word: usize) -> Ordering {
        let held = word.min(Self::WORDS);
        let order = compare_words(&self.words[held..], &other.words[held..]);
        if order.is_ne() || !self.has_more() {
            // the other key has no more either
            return order;
        }
        self.first_difference(other, word - held)
            .map_or(Ordering::Equal, |(_, a, b)| a.cmp(&b))
    }

    #[inline(always)]
    fn has_more(&self) -> bool {
        self.len > PREFIX_BYTES as u64
    }

    #[inline(always)]
    fn prefetch(&self, offset: usize) {
        if self.has_more() && offset + 64 > PREFIX_BYTES * 8 {
            let from = (offset / 8).saturating_sub(PREFIX_BYTES);
            prefetch_read((self.tail as *const u8).wrapping_add(from));
        }
    }

    #[inline(always)]
    fn is_at_most(&self, other: &Self) -> bool {
        self.compare_from(other, 0) != Ordering::Greater
    }

    #[inline(always)]
    fn common_bits(&self, other: &Self) -> usize {
        let common = common_bits(&self.words, &other.words);
        if common < PREFIX_BYTES * 8 {
            return common;
        }
        match self.first_difference(other, 0) {
            Some((word, a, b)) => common + word * 64 + (a ^ b).leading_zeros() as usize,
            None => common + self.tail_len() * 8,
        }
    }

    #[inline(always)]
    fn bits_from(&self, offset: usize) -> u64 {
        if offset <= 64 {
            bits_from(&self.words, offset)
        } else if offset < PREFIX_BYTES * 8 {
            let shift = offset - 64;
            (self.words[1] << shift) | (self.tail_word(0) >> (64 - shift))
        } else {
            let byte = offset / 8 - PREFIX_BYTES;
            let bit = offset % 8;
            let word = self.tail_word_at(byte);
            if bit == 0 {
                word
            } else {
                let next = if byte + 8 < self.tail_len() {
                    // SAFETY: `byte + 8 < tail_len()`, within the live tail bytes.
                    unsafe { *(self.tail as *const u8).add(byte + 8) as u64 }
                } else {
                    0
                };
                (word << bit) | (next >> (8 - bit))
            }
        }
    }

    #[inline(always)]
    fn descend(&mut self) {
        self.words = [self.tail_word(0), self.tail_word(1)];
        self.tail = self.tail.wrapping_add(PREFIX_BYTES as u64);
        self.len = self.len.wrapping_sub(PREFIX_BYTES as u64);
    }

    #[inline(always)]
    fn ascend(&mut self, parent: &Self) {
        self.words = parent.words;
        self.tail = self.tail.wrapping_sub(PREFIX_BYTES as u64);
        self.len = self.len.wrapping_add(PREFIX_BYTES as u64);
    }
}

#[inline(always)]
fn compare_words(a: &[u64], b: &[u64]) -> Ordering {
    let mut pairs = a.iter().zip(b);
    let differing = pairs.find(|(a, b)| a != b);
    differing.map_or(Ordering::Equal, |(a, b)| a.cmp(b))
}

#[inline(always)]
fn common_bits<const N: usize>(a: &[u64; N], b: &[u64; N]) -> usize {
    for i in 0..N {
        if a[i] != b[i] {
            return i * 64 + (a[i] ^ b[i]).leading_zeros() as usize;
        }
    }
    N * 64
}

#[inline(always)]
fn bits_from<const N: usize>(words: &[u64; N], offset: usize) -> u64 {
    let word = |index: usize| if index < N { words[index] } else { 0 };
    let (index, shift) = (offset / 64, offset % 64);
    word(index) << shift | word(index + 1) >> 1 >> (63 - shift)
}
