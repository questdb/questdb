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

//! What a driver knows of the rows of a table before the place that its last search ended at.
//!
//! The left batches of a driver rise in time, so a search for a key ends where the last one
//! for the same key began. A key that no search met needs all rows before it, up to the front
//! of the table when it has none. So that this happens once and not for every such key, a
//! search that reads far learns the last row of every key it meets, and later ones jump over
//! the rows it read.
//!
//! A search ends where its keys have their rows, often above what earlier ones learned: when
//! other drivers had the left rows between the two, or when the keys lie close together. So
//! the driver knows several ranges of learned rows. One that reads further passes them from
//! the last one back, and learns the rows between them, which makes them one. So a driver learns
//! about each row once, however many keys there are and however many have no row. Beside that it
//! reads the rows among those of a left batch, and at most [`LEARN_AFTER`] before them.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::time::at_places;
use crate::kernel::time::kept::NO_ROW;
#[cfg(doc)]
use crate::kernel::time::table::search::LEARN_AFTER;
use std::mem;
use std::ops::Range;
use std::simd::cmp::SimdPartialOrd;
use std::simd::{u32x8, u64x8};

/// The ranges of learned rows that a driver knows.
const MOST_LEARNED: usize = 64;

pub struct Track {
    /// For each key a place up to which the driver knows its rows, and the last row before
    /// it, by the number of the kept rows, or [`NO_ROW`].
    known: AcVec<u64>,
    latest: AcVec<u32>,
    /// Rows that a search jumps over, in their order: each key of a range has a `known` above
    /// its last row there. The search did not come to the first `ahead` ranges yet.
    learned: AcVec<Range<u64>>,
    ahead: usize,
    /// The time behind which the driver noted no row, and from which on it expects the next
    /// search.
    next_first: i64,
}

impl Renew for Track {
    fn renew(&mut self, excess: &mut Excess) {
        self.forget();
        let Self { known, latest, learned, .. } = self;
        renew_all(&mut [known, latest, learned], excess);
    }
}

impl Track {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            known: AcVec::new_in(allocator.clone()),
            latest: AcVec::new_in(allocator.clone()),
            learned: AcVec::new_in(allocator.clone()),
            ahead: 0,
            next_first: i64::MIN,
        }
    }

    /// Approximate bytes held by tracked per-key metadata.
    pub(crate) fn approx_bytes(&self) -> usize {
        self.known
            .len()
            .saturating_mul(mem::size_of::<u64>())
            .saturating_add(self.latest.len().saturating_mul(mem::size_of::<u32>()))
    }

    /// Prepares for a search for times from `first` on, which knows nothing when that is before
    /// the one that the driver expects. The search notes no row behind the place of `next_first`,
    /// from which on the driver expects the next one.
    pub fn begin(&mut self, first: i64, next_first: i64) {
        if first < self.next_first {
            self.forget();
        }
        self.next_first = self.next_first.max(next_first);
        self.ahead = self.learned.len();
    }

    /// Makes room for `keys` keys without leaving `known` and `latest` with different lengths on OOM.
    pub fn grow(&mut self, keys: usize) -> KernelResult<()> {
        if self.known.len() < keys || self.latest.len() < keys {
            self.known.reserve(keys.saturating_sub(self.known.len()))?;
            self.latest
                .reserve(keys.saturating_sub(self.latest.len()))?;
            if self.known.len() < keys {
                self.known.resize(keys, 0)?;
            }
            if self.latest.len() < keys {
                self.latest.resize(keys, NO_ROW)?;
            }
        }
        debug_assert_eq!(self.known.len(), self.latest.len());
        Ok(())
    }

    /// Forgets the rows of all keys, and the room for them.
    pub fn forget(&mut self) {
        self.known.clear();
        self.latest.clear();
        self.learned.clear();
        self.ahead = 0;
        self.next_first = i64::MIN;
    }

    /// Clears all noted rows and learned ranges while preserving `next_first` and the allocated
    /// lengths of `known` and `latest` so an in-progress search can keep indexing by key.
    pub fn reset_entries(&mut self) {
        self.known.fill(0);
        self.latest.fill(NO_ROW);
        self.learned.clear();
        self.ahead = 0;
    }

    /// The last row before `place` of a key, or [`NO_ROW`]. `Err` when the driver has to read
    /// for it, with the place down to which it has to: it knows the rows before that one.
    #[inline(always)]
    pub fn latest(&self, key: u32, place: u64) -> Result<u32, u64> {
        let known = self.known[key as usize];
        if known < place {
            return Err(known);
        }
        Ok(self.latest[key as usize])
    }

    /// Whether a search that learns needs no note of a row of the key at `place`: it read the
    /// rows above, so it noted a later one, or none has the key down to where an earlier search
    /// knows the last one. Also for the number of no key.
    #[inline(always)]
    pub fn is_known(&self, key: u32, place: u64) -> bool {
        self.known
            .get(key as usize)
            .is_none_or(|&known| known > place)
    }

    /// The rows from `place` on that a search has to note, a bit for each, given their keys: those
    /// for which [`Track::is_known`] does not hold.
    #[inline(always)]
    pub fn unknown(&self, keys: u32x8, place: u64) -> u64 {
        let (known, is_key) = at_places(&self.known, keys);
        let places = u64x8::splat(place) + u64x8::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
        (known.simd_le(places) & is_key.cast()).to_bitmask()
    }

    /// Notes that `row` is the last one of a key before `place`, and returns the row that was
    /// so far, unless the driver knows about later rows.
    #[inline(always)]
    pub fn note(&mut self, key: u32, place: u64, row: u32) -> Option<u32> {
        let key = key as usize;
        let known = self.known.get_mut(key).filter(|known| **known <= place)?;
        *known = place;
        Some(mem::replace(self.latest.get_mut(key)?, row))
    }

    /// The end of the learned rows that a search which goes back comes to next, or 0.
    pub fn next_learned(&self) -> u64 {
        self.learned[..self.ahead].last().map_or(0, |rows| rows.end)
    }

    /// Takes a search that is at `place` over the learned rows before it, and returns them. It is
    /// at their end, or among them when the frame that has their last ones turned out to have none
    /// that passes the filter.
    pub fn pass(&mut self, place: u64) -> Option<Range<u64>> {
        while self.next_learned() >= place && self.ahead > 0 {
            self.ahead -= 1;
            let rows = &self.learned[self.ahead];
            if rows.start < place {
                return Some(rows.clone());
            }
        }
        None
    }

    /// Notes that the search met and noted every key of the rows in `rows`, or of the learned
    /// ones among them, which are all that it passed.
    pub fn learn(&mut self, rows: Range<u64>) -> KernelResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        self.learned.truncate(self.ahead);
        if self.ahead == MOST_LEARNED {
            // the next search that reads as far makes one range of all of them
            self.learned.rotate_left(1);
            self.ahead -= 1;
            self.learned.truncate(self.ahead);
        }
        Ok(self.learned.push(rows)?)
    }

    /// Whether the driver has no notes, since it began or forgot them.
    pub fn is_empty(&self) -> bool {
        self.latest.is_empty()
    }

    /// The timestamp behind which no row was noted and from which the next search is expected.
    #[inline(always)]
    pub fn next_first(&self) -> i64 {
        self.next_first
    }

    /// Whether no learned range has been passed yet in the current search.
    #[inline(always)]
    pub fn is_at_end(&self) -> bool {
        self.ahead == self.learned.len()
    }

    /// Advances `ahead` to cover newly appended learned ranges within the current search.
    #[inline(always)]
    pub fn sync_ahead(&mut self) {
        self.ahead = self.learned.len();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn track_grow_oom_preserves_equal_lengths_and_retries_cleanly() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut track = Track::new(&alloc);

        // Allow `known` (64 * 8 = 512 bytes) to fit, while `known + latest` (768 bytes) breaches.
        tas.set_mem_rss_limit(600);
        assert!(track.grow(64).is_err());
        assert_eq!(track.known.len(), track.latest.len());
        assert_eq!(track.known.len(), 0);

        // Raise the limit and retry: both arrays grow cleanly with no OOB panic on `latest`.
        tas.set_mem_rss_limit(1 << 20);
        track.grow(64).unwrap();
        assert_eq!(track.known.len(), 64);
        assert_eq!(track.latest.len(), 64);
        assert_eq!(track.latest(63, 1), Err(0));
        assert_eq!(track.note(63, 10, 7), Some(NO_ROW));
        assert_eq!(track.latest(63, 10), Ok(7));

        // Partial growth after prior capacity: fail at second vector, then succeed on retry.
        let used = tas.rss_mem_used();
        tas.set_mem_rss_limit(used + 2_200);
        assert!(track.grow(256).is_err());
        assert_eq!(track.known.len(), track.latest.len());
        assert_eq!(track.known.len(), 64);
        assert_eq!(track.latest(63, 10), Ok(7));

        tas.set_mem_rss_limit(1 << 20);
        track.grow(256).unwrap();
        assert_eq!(track.known.len(), 256);
        assert_eq!(track.latest.len(), 256);
        assert_eq!(track.latest(255, 1), Err(0));

        drop(track);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn track_reset_entries_preserves_lengths_and_next_first() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut track = Track::new(&alloc);
        track.begin(10_000, 20_000);
        track.grow(16).unwrap();
        assert_eq!(track.note(5, 100, 42), Some(NO_ROW));
        track.learn(50..100).unwrap();
        track.sync_ahead();
        assert_eq!(track.latest(5, 100), Ok(42));
        assert_eq!(track.next_learned(), 100);
        assert_eq!(track.next_first(), 20_000);

        track.reset_entries();
        assert_eq!(track.known.len(), 16);
        assert_eq!(track.latest.len(), 16);
        assert_eq!(track.latest(5, 100), Err(0));
        assert_eq!(track.latest(5, 0), Ok(NO_ROW));
        assert!(!track.is_known(5, 0));
        assert_eq!(track.next_learned(), 0);
        assert!(track.is_at_end());
        assert_eq!(track.next_first(), 20_000);
        assert!(!track.is_empty());

        // An earlier batch (`15_000 < 20_000`) must still trigger `forget()`.
        track.begin(15_000, 15_000);
        assert!(track.is_empty());
        assert_eq!(track.next_first(), 15_000);

        drop(track);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
