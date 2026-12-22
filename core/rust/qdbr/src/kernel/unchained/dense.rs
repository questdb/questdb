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

//! The DENSE representation: arrays indexed by an integer key's offset
//! from the smallest key, for integer keys ([`KeyKind::Integer`]) from a
//! compact range, like DuckDB's perfect hash join and ClickHouse's
//! `FixedHashMap`. A probe is a subtraction, a bounds check and one load,
//! with no hash and no key compare.
//!
//! Each content has its own array: a bitmap for a KEYSET (here), row ranges
//! over a row-reference array for KEYROWS ([`super::rows`]), summaries for
//! a SUMMARY ([`super::summary`]). [`dense_entries`] decides whether a set
//! is DENSE, once per set, from what the build's lanes hold.
//!
//! [`KeyKind::Integer`]: super::KeyKind::Integer

use super::{integer_sentinel, keep_mask, Basis, Content, Lane, DIRECTORY_MIN_BYTES_PER_KEY};
use crate::allocator::QdbAllocator;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::keys::{sign_extend, Keys};
use crate::kernel::simd::{Simd, Words, CHUNK, MASK_WORDS};
use std::mem::{size_of, size_of_val};
use std::sync::atomic::{AtomicU64, Ordering};

/// Entries of a DENSE array besides one per key of the range: the
/// sentinel's, and one that no finalize writes, which keys outside the
/// range read.
pub(super) const EXTRA_ENTRIES: u128 = 2;

/// A probe of a DENSE array prefetches its entries once the array holds
/// this many bytes: it then outgrows L2 on common CPUs. Below, splitting
/// the probe into an address stage and a load stage only costs time.
pub(super) const PREFETCH_MIN_BYTES: usize = 256 << 10;

/// An entry of a DENSE array, whose zero bytes are the entry of a key without
/// rows.
///
/// # Safety
/// Every byte of a value may be zero.
pub(super) unsafe trait Entry {}

// SAFETY: an atomic integer may hold any bits.
unsafe impl Entry for AtomicU64 {}

/// `count` zero entries. The one finalize call that chooses a set's layout
/// makes its arrays while the others wait for it, so it must not write them:
/// zeroed memory of the allocator's is mapped on demand once an array is
/// large, and the finalize calls then zero its pages, in parallel, as they
/// first write to them.
pub(super) fn zeroed_entries<T: Entry>(
    count: usize,
    allocator: &QdbAllocator,
) -> KernelResult<Box<[T], QdbAllocator>> {
    let entries = Box::<[T], _>::try_new_zeroed_slice_in(count, allocator.clone())?;
    // SAFETY: zero bytes are a value of an `Entry`.
    Ok(unsafe { entries.assume_init() })
}

/// The entries a DENSE layout of `basis`'s keys needs, or `None` when the
/// set stays UNCHAINED: bitmap words for a KEYSET, row ranges for KEYROWS,
/// summaries for a SUMMARY.
///
/// The rule: DENSE when the array is no larger than the least an UNCHAINED
/// table of the same rows takes. `span = max - min + 1` over the keys other
/// than the sentinel (computed in 128 bits, so `max - min` cannot
/// overflow), and `rows` counts every collected row, duplicates included.
/// An UNCHAINED table takes at least `width` bytes per tuple plus 1.125
/// directory slots of 8 bytes per tuple, 9 bytes, before the slot count
/// rounds up to a power of two:
///
/// - **KEYSET**: `8 * max(1, ceil(span / 64)) <= rows * (width + 9)`. The
///   UNCHAINED table holds distinct keys, which `rows` bounds from above:
///   finalize learns the distinct count only by deduplicating. A bitmap is
///   therefore never larger than an all-distinct UNCHAINED table, and never
///   larger than `(width + 9) / (width + 8)` times the hashes and keys the
///   lanes already hold for these rows, so the build's peak memory does not
///   grow. With many duplicates the bitmap may outweigh the UNCHAINED table
///   the duplicates collapse into, by at most that bound.
/// - **KEYROWS**: `8 * (span + 2) <= rows * (width + 9)`, and at most
///   `u32::MAX` rows. Both layouts hold one 8-byte reference per row; the
///   DENSE array adds an 8-byte row range per key of the span, the
///   UNCHAINED table a key and directory share per row. UNCHAINED keeps
///   duplicates, so the comparison is exact, not a bound.
/// - **SUMMARY**: `16 * (span + 2) <= rows * (width + 9 + 16)`: one
///   16-byte summary per key of the span against an all-distinct UNCHAINED
///   table, with the same bound as a KEYSET.
///
/// Builds with no rows stay UNCHAINED.
pub(super) fn dense_entries(basis: &Basis, width: usize, content: Content) -> Option<usize> {
    if basis.rows == 0 {
        return None;
    }
    let range = basis.range;
    let span = if range.is_empty() {
        0
    } else {
        (range.max as i128 - range.min as i128) as u128 + 1
    };
    let rows = basis.rows as u128;
    let width = width as u128;
    let key_bytes = width + DIRECTORY_MIN_BYTES_PER_KEY;
    let (entries, entry_bytes, unchained_bytes) = match content {
        // A set of sentinels only still gets one word, so that a probe
        // always has a word to read.
        Content::Keys => (span.div_ceil(64).max(1), 8, rows * key_bytes),
        Content::Rows if basis.rows > u32::MAX as u64 => return None,
        Content::Rows => (span + EXTRA_ENTRIES, 8, rows * key_bytes),
        Content::Summary(_) => {
            let summary_bytes = size_of::<super::Summary>() as u128;
            (
                span + EXTRA_ENTRIES,
                summary_bytes,
                rows * (key_bytes + summary_bytes),
            )
        }
    };
    if entries * entry_bytes <= unchained_bytes {
        usize::try_from(entries).ok()
    } else {
        None
    }
}

/// Maps an integer key to its entry in a DENSE array of `span + 2`
/// entries: `key - min` for the keys of the range, `span` for the
/// sentinel, and `span + 1`, which no finalize writes, for any other key.
#[derive(Debug, Clone, Copy)]
pub(super) struct DenseIndex {
    min: u64,
    span: u64,
    sentinel: u64,
}

impl DenseIndex {
    /// The index of an array of `entries` (at least [`EXTRA_ENTRIES`])
    /// over `basis`'s keys of `width` bytes.
    pub(super) fn new(basis: &Basis, width: usize, entries: usize) -> Self {
        let range = basis.range;
        Self {
            min: if range.is_empty() {
                0
            } else {
                range.min as u64
            },
            span: (entries as u64).saturating_sub(EXTRA_ENTRIES as u64),
            sentinel: integer_sentinel(width) as u64,
        }
    }

    /// The entry of `key`, sign-extended. The sentinel is the type's
    /// smallest value and the range excludes it, so its offset never falls
    /// inside the range.
    #[inline(always)]
    pub(super) fn of(&self, key: u64) -> usize {
        let offset = key.wrapping_sub(self.min);
        let index = if offset < self.span {
            offset
        } else {
            self.span + 1
        };
        (if key == self.sentinel {
            self.span
        } else {
            index
        }) as usize
    }

    /// The entry of a build key, which lies in the range or is the
    /// sentinel.
    #[inline(always)]
    pub(super) fn of_build_key(&self, key: u64) -> KernelResult<usize> {
        let index = self.of(key);
        if index as u64 > self.span {
            return Err(KernelError::invalid(format!(
                "lane key outside the dense key range [key={}, min={}]",
                key as i64, self.min as i64
            )));
        }
        Ok(index)
    }
}

/// A DENSE KEYSET: bit `k - min` of `words` is set when key `k` is in the
/// set. The sentinel stays out of the range: a flag records it, so NULL
/// keys do not stretch the bitmap, and NULL still matches NULL.
pub(super) struct DenseBitmap {
    min: i64,
    sentinel: i64,
    has_sentinel: bool,
    /// At least one word.
    words: Box<[AtomicU64], QdbAllocator>,
}

impl DenseBitmap {
    /// A zeroed bitmap of `words` words for `basis`'s keys of `width` bytes.
    pub(super) fn new(
        words: usize,
        basis: &Basis,
        width: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let range = basis.range;
        Ok(Self {
            min: if range.is_empty() { 0 } else { range.min },
            sentinel: integer_sentinel(width),
            has_sentinel: range.has_sentinel,
            words: zeroed_entries(words, allocator)?,
        })
    }

    /// Sets the bits of the keys every lane collected for `partition`, and
    /// returns how many of them were new. Concurrent calls for distinct
    /// partitions may share words, hence the atomic OR; a key's duplicates
    /// all hash to one partition, so each bit is new to exactly one call and
    /// the counts add up to the distinct keys.
    pub(super) fn insert<const W: usize>(
        &self,
        partition: usize,
        lanes: &[&Lane],
    ) -> KernelResult<u64> {
        let mut added = 0;
        for lane in lanes {
            // SAFETY: this call builds `partition`, see `finalize_partition`.
            for key in unsafe { lane.partition(partition) }.data.as_chunks::<W>().0 {
                let key = sign_extend(*key);
                if key as i64 == self.sentinel {
                    continue;
                }
                let offset = key.wrapping_sub(self.min as u64);
                // Every lane key lies in the range the bitmap was sized for:
                // `KeySet::decide` checked that these are the lanes it saw.
                let Some(word) = self.words.get((offset >> 6) as usize) else {
                    return Err(KernelError::invalid(format!(
                        "lane key outside the dense key range [key={}, min={}]",
                        key as i64, self.min
                    )));
                };
                let bit = 1u64 << (offset & 63);
                // Duplicates skip the read-modify-write.
                if word.load(Ordering::Relaxed) & bit == 0 {
                    added += (word.fetch_or(bit, Ordering::Relaxed) & bit == 0) as u64;
                }
            }
        }
        Ok(added)
    }

    /// The probe of a DENSE KEYSET: reads a chunk of keys, tests one bit per
    /// row, and emits the kept rows.
    #[inline(always)]
    pub(super) fn probe<S: Simd, const W: usize>(
        &self,
        simd: S,
        keys: &Keys<'_>,
        keep_matches: bool,
        out: &mut [i32],
    ) -> KernelResult<usize> {
        let words = &*self.words;
        let last = words.len().saturating_sub(1);
        let bit_len = words.len() as u64 * 64;
        let min = self.min as u64;
        let sentinel = self.sentinel as u64;
        let has_sentinel = self.has_sentinel;
        let mut chunk = Words::new();
        let count = keys.count();
        let mut written = 0usize;
        let mut base = 0usize;
        while base < count {
            let len = (count - base).min(CHUNK);
            keys.load_words::<W>(base, len, &mut chunk)?;
            // A key out of range reads the last word and discards its bit,
            // so the loop has no branch. A sentinel key never has a bit:
            // its offset maps back to the sentinel, which no finalize sets.
            let mut hits = [0u64; MASK_WORDS];
            for (block, hit) in hits.iter_mut().enumerate() {
                let start = block * 64;
                let Some(keys) = chunk.0.get(start..len.max(start)) else {
                    break;
                };
                let mut bits = 0u64;
                for (bit, &key) in keys.iter().take(64).enumerate() {
                    let offset = key.wrapping_sub(min);
                    let word = words[((offset >> 6) as usize).min(last)].load(Ordering::Relaxed);
                    let is_member = (offset < bit_len) & ((word >> (offset & 63)) & 1 != 0)
                        | (key == sentinel) & has_sentinel;
                    bits |= (is_member as u64) << bit;
                }
                *hit = bits;
            }
            written = simd.compress(&keep_mask(&hits, keep_matches, len), base, out, written);
            base += len;
        }
        Ok(written)
    }

    pub(super) fn memory_used(&self) -> usize {
        size_of_val(&*self.words)
    }
}
