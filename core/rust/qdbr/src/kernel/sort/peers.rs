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

//! Which rows of an order have the first keys, or all of them, in common with the row
//! before: the rows of one partition of a window, and those that its ORDER BY does not
//! tell apart.
//!
//! The order holds references alone, so a sort that is asked for the peers compares
//! the entries while it has them, see [`Sort::mark_peers`]. No other sort pays for it.
//!
//! [`Sort::mark_peers`]: crate::kernel::sort::Sort::mark_peers

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::simd::Tier;
use crate::kernel::sort::entry::{Entry, Fixed, Variable, PREFIX_BYTES};
use crate::kernel::sort::keys::{SortKeys, MAX_FIXED_BYTES};
use crate::kernel::sort::row_keys::text_len;
use crate::kernel::sort::run::{pairs, PAIR_BLOCK};
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// The first keys of an ORDER BY.
pub struct Prefix {
    /// The bits they take in the words of a key of fixed size.
    masks: [u64; MAX_FIXED_BYTES / 8],
    /// In a key of variable size, where they end.
    end: End,
}

enum End {
    /// This many bytes before the end of the key.
    Before(usize),
    /// After these parts, when a text follows them.
    After(AcVec<Part>),
}

#[derive(Copy, Clone)]
enum Part {
    Fixed { bytes: usize },
    Text { is_wide: bool, is_desc: bool },
}

impl Prefix {
    /// The first `columns` of `keys`.
    fn new(keys: &SortKeys, columns: usize) -> KernelResult<Self> {
        let Some((first, rest)) = keys.keys().split_at_checked(columns) else {
            return Err(KernelError::invalid(format!(
                "{columns} of {} sort keys",
                keys.keys().len()
            )));
        };
        let bits = first.last().map_or(0, |key| key.offset + key.width * 8);
        let end = if rest.iter().any(|key| key.is_text()) {
            let mut parts = AcVec::with_capacity_in(columns, keys.allocator().clone())?;
            for key in first {
                parts.push(if key.is_text() {
                    Part::Text { is_wide: key.is_wide_text(), is_desc: key.is_desc }
                } else {
                    Part::Fixed { bytes: key.width }
                })?;
            }
            End::After(parts)
        } else {
            let row_key = if keys.row_key().is_some() { 8 } else { 0 };
            End::Before(rest.iter().map(|key| key.width).sum::<usize>() + row_key)
        };
        Ok(Self { masks: masks(bits / 8), end })
    }
}

/// The bits that the first `bytes` bytes of a key take in its words.
#[inline(always)]
fn masks<const N: usize>(bytes: usize) -> [u64; N] {
    std::array::from_fn(|word| {
        let bytes = bytes.saturating_sub(word * 8).min(8);
        u64::MAX.unbounded_shl(64 - 8 * bytes as u32)
    })
}

pub trait Peer: Entry {
    /// Whether the first keys are those of `other` too.
    fn is_peer(&self, other: &Self, prefix: &Prefix) -> bool;
}

impl<const N: usize> Peer for Fixed<N> {
    #[inline(always)]
    fn is_peer(&self, other: &Self, prefix: &Prefix) -> bool {
        let words = self.words.iter().zip(&other.words).zip(&prefix.masks);
        words.fold(0, |bits, ((a, b), mask)| bits | (a ^ b) & mask) == 0
    }
}

impl Peer for Variable {
    /// As no key is the beginning of another one, the other key has the bytes of the
    /// first keys only if they are its first keys too.
    #[inline(always)]
    fn is_peer(&self, other: &Self, prefix: &Prefix) -> bool {
        let bytes = match &prefix.end {
            End::Before(bytes) => self.size() - bytes,
            End::After(parts) => {
                let mut key = self.bytes();
                parts
                    .iter()
                    .map(|part| match *part {
                        Part::Fixed { bytes } => key.by_ref().take(bytes).count(),
                        Part::Text { is_wide, is_desc } => text_len(&mut key, is_wide, is_desc),
                    })
                    .sum()
            }
        };
        let tail = bytes.saturating_sub(PREFIX_BYTES);
        let masks: [u64; PREFIX_BYTES / 8] = masks(bytes);
        (0..Self::WORDS).all(|at| (self.word(at) ^ other.word(at)) & masks[at] == 0)
            && self.tail().get(..tail) == other.tail().get(..tail)
    }
}

/// The peers that a sort was asked for.
pub struct Peers {
    prefixes: AcVec<Prefix>,
    /// The words of the first prefix, a bit per row of the order, then those of the next.
    bits: AcVec<AtomicU64>,
    rows: usize,
}

impl Peers {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            prefixes: AcVec::new_in(allocator.clone()),
            bits: AcVec::new_in(allocator),
            rows: 0,
        }
    }

    /// Asks for the rows with the first keys in common, for each number of keys.
    pub fn ask(&mut self, keys: &SortKeys, columns: &[usize]) -> KernelResult<()> {
        let allocator = self.prefixes.allocator().clone();
        let mut prefixes = AcVec::with_capacity_in(columns.len(), allocator)?;
        for &columns in columns {
            prefixes.push(Prefix::new(keys, columns)?)?;
        }
        self.prefixes = prefixes;
        Ok(())
    }

    pub fn is_asked(&self) -> bool {
        !self.prefixes.is_empty()
    }

    /// Forgets the peers of the last order.
    pub fn clear(&mut self) {
        self.rows = 0;
        self.bits.clear();
    }

    /// Makes room for the peers of an order of `rows` rows.
    pub fn begin(&mut self, rows: usize) -> KernelResult<()> {
        self.clear();
        self.rows = rows;
        let words = rows.div_ceil(PAIR_BLOCK);
        Ok(self
            .bits
            .resize_with(self.prefixes.len() * words, AtomicU64::default)?)
    }

    /// Tells which rows of the order have a peer before them, of those whose entries are
    /// `slices`, but for the first one, which is row `from`. Returns the first entry and the
    /// last one.
    pub fn mark<'a, E: Peer>(
        &self,
        tier: Tier,
        from: usize,
        slices: impl Iterator<Item = &'a [E]>,
    ) -> (E, E) {
        let mut row = from;
        let mut ends = None;
        for entries in slices {
            let (Some(&first), Some(&last)) = (entries.first(), entries.last()) else {
                continue;
            };
            let start = match ends {
                Some((start, end)) => {
                    self.mark_pairs(tier, row, &[end, first]);
                    start
                }
                None => first,
            };
            ends = Some((start, last));
            self.mark_pairs(tier, row + 1, entries);
            row += entries.len();
        }
        ends.unwrap_or_default()
    }

    /// Tells which of the entries after the first of `entries` have a peer before them. The
    /// second one is that of row `row`.
    fn mark_pairs<E: Peer>(&self, tier: Tier, mut row: usize, mut entries: &[E]) {
        let words = self.rows.div_ceil(PAIR_BLOCK);
        while entries.len() > 1 {
            // the rows of one word
            let bit = row % PAIR_BLOCK;
            let count = (PAIR_BLOCK - bit).min(entries.len() - 1);
            for (at, prefix) in self.prefixes.iter().enumerate() {
                let peers = pairs(tier, &entries[..=count], |a, b| b.is_peer(a, prefix));
                // another call may have other rows of the word
                self.bits[at * words + row / PAIR_BLOCK].fetch_or(peers << bit, Relaxed);
            }
            row += count;
            entries = &entries[count..];
        }
    }

    /// The bits of the rows of the order for the prefix at `index`.
    pub fn bits(&mut self, index: usize) -> &[u64] {
        let words = self.rows.div_ceil(PAIR_BLOCK);
        let bits = self.bits.get(index * words..(index + 1) * words);
        let bits = bits.unwrap_or(&[]);
        // SAFETY: an atomic long is a long in memory, and nobody else has the bits.
        unsafe { slice::from_raw_parts(bits.as_ptr().cast(), bits.len()) }
    }
}
