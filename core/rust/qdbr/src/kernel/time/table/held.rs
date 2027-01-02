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

//! The rows of a table that a driver keeps once their frame is gone: the last one of each key
//! that it notes for later searches, and the matches of the last search.
//!
//! A row stays in its place until neither needs it, and then another one takes the place. So
//! the driver has about a row for each key, and no row moves.
//!
//! # Who reads what
//!
//! The output of a search is a batch of its own: someone may read it, on any thread, while the
//! driver is at a later search, or waits in one for a frame.
//!
//! - *Places.* The driver alone reads the rows here. The output has copies of their values, so
//!   a place is free for another row once the driver begins the next search.
//! - *Texts.* The output points at them, and [holds](KeptRows::share) them. So what
//!   [`HeldRows::begin`] drops or moves together stays where it is for as long as an output has
//!   it, and the texts of later rows go elsewhere. The driver only ever adds to texts that
//!   someone holds.
//! - *Frames.* A row that the search took is in its frame alone until [`HeldRows::copy_taken`],
//!   which comes before the frame goes: when the search wants another one, and at its end.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::row_store::RowBatch;
use crate::kernel::time::kept::KeptRows;
use crate::kernel::time::table::frames::Frame;

/// The bytes of texts from which on the driver drops those of replaced rows, once they are as
/// many as the others.
const MIN_DROPPED_TEXTS: usize = if cfg!(test) { 1 << 8 } else { 1 << 16 };

/// The rows that the driver copies at once. More of them make the copies no faster, and take
/// memory for as many values of each column.
const COPIED: usize = 512;

/// Who needs the row at a place.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Use {
    /// No one: another row may take the place.
    None,
    /// The last search, at most.
    Search,
    /// Later searches.
    Notes,
}

pub struct HeldRows {
    rows: KeptRows,
    /// The time of each, when a search reads it.
    times: Option<AcVec<i64>>,
    uses: AcVec<Use>,
    free: AcVec<u32>,
    /// The places whose rows the last search took or no longer notes, each at least once.
    loose: AcVec<u32>,
    /// The rows of the open frame that have a place and no copy yet, and their places.
    taken: AcVec<u32>,
    places: AcVec<u32>,
    /// By place, the frame row index for places taken from the current open frame.
    /// Only populated when every output column is fixed-width (so direct frame gather can run).
    place_rows: AcVec<u32>,
    can_gather_direct: bool,
    /// The columns of these rows, allocated lazily when variable-size or non-dense columns are copied.
    selected: Option<Box<RowBatch, QdbAllocator>>,
    /// The bytes of the texts when the driver last dropped some.
    text_bytes: usize,
    /// Whether [`HeldRows::discard_taken_and_notes`] demoted `Use::Notes` slots that are not in
    /// `loose` and must be reclaimed on the next [`HeldRows::begin`].
    has_dropped_notes: bool,
}

impl Renew for HeldRows {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            rows,
            times,
            uses,
            free,
            loose,
            taken,
            places,
            place_rows,
            can_gather_direct: _,
            selected,
            text_bytes,
            has_dropped_notes,
        } = self;
        *text_bytes = 0;
        *has_dropped_notes = false;
        if let Some(own) = selected {
            own.renew(excess);
            if excess.takes(size_of::<RowBatch>()) {
                *selected = None;
            }
        }
        renew_all(
            &mut [rows, times, uses, free, loose, taken, places, place_rows],
            excess,
        );
    }
}

impl HeldRows {
    /// See [`KeptRows::new`]. The rows have their times when `has_times`.
    pub fn new(
        output: &[(u32, SqlType)],
        hidden: &[(u32, SqlType)],
        has_times: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let can_gather_direct = output.iter().all(|&(_, ty)| ty.vector_width().is_some());
        Ok(Self {
            rows: KeptRows::new(output, hidden, allocator)?,
            times: has_times.then(|| AcVec::new_in(allocator.clone())),
            uses: AcVec::new_in(allocator.clone()),
            free: AcVec::new_in(allocator.clone()),
            loose: AcVec::new_in(allocator.clone()),
            taken: AcVec::new_in(allocator.clone()),
            places: AcVec::new_in(allocator.clone()),
            place_rows: AcVec::new_in(allocator.clone()),
            can_gather_direct,
            selected: None,
            text_bytes: 0,
            has_dropped_notes: false,
        })
    }

    /// The rows by place, those that a search copied.
    pub fn rows(&self) -> &KeptRows {
        &self.rows
    }

    /// Approximate bytes held by cached rows and copied texts that forgetting notes helps reclaim.
    pub(crate) fn reclaimable_bytes(&self) -> usize {
        self.rows.approx_bytes().saturating_add(
            self.uses
                .len()
                .saturating_mul(std::mem::size_of::<Use>() + 16),
        )
    }

    /// The time of the row at a place, or the latest one without the times.
    #[inline(always)]
    pub fn time_of(&self, place: u32) -> i64 {
        let times = self.times.as_ref();
        let time = times.and_then(|times| times.get(place as usize));
        time.copied().unwrap_or(i64::MAX)
    }

    /// Begins a search: the matches of the last one give their places back. Someone may still read
    /// its output.
    pub fn begin(&mut self) -> KernelResult<()> {
        debug_assert!(self.is_copied());
        // Pre-reserve `free` before changing `uses` so OOM cannot orphan any slot.
        if self.has_dropped_notes {
            let to_free = self.uses.iter().filter(|&&own| own == Use::Search).count();
            self.free.reserve(to_free)?;
            self.has_dropped_notes = false;
            for (place, own) in self.uses.iter_mut().enumerate() {
                if *own == Use::Search {
                    *own = Use::None;
                    self.free.push(place as u32)?;
                }
            }
        } else {
            let to_free = self
                .loose
                .iter()
                .filter(|&&place| self.uses[place as usize] == Use::Search)
                .count();
            self.free.reserve(to_free)?;
            for &place in self.loose.iter() {
                let own = &mut self.uses[place as usize];
                if *own == Use::Search {
                    *own = Use::None;
                    self.free.push(place)?;
                }
            }
        }
        // those that got free have none
        let noted = self.loose.iter().copied();
        self.rows
            .keep_texts(noted.filter(|&place| self.uses[place as usize] == Use::Notes))?;
        self.loose.clear();
        self.rows
            .keep_errors(|place| self.uses[place] != Use::None)?;
        if self.rows.text_bytes() > 2 * self.text_bytes + MIN_DROPPED_TEXTS {
            self.rows
                .move_texts(|place| self.uses[place] != Use::None)?;
            self.text_bytes = self.rows.text_bytes();
        }
        Ok(())
    }

    /// Drops all rows, as [`HeldRows::begin`] does with those of the last search.
    pub fn clear(&mut self) -> KernelResult<()> {
        self.times.iter_mut().for_each(AcVec::clear);
        self.uses.clear();
        self.free.clear();
        self.loose.clear();
        self.taken.clear();
        self.places.clear();
        self.place_rows.clear();
        self.text_bytes = 0;
        self.has_dropped_notes = false;
        self.rows.clear()
    }

    /// Drops all noted rows except those still referenced by `keep`, freeing unreferenced places
    /// immediately and marking kept places as `Use::Search` so the next batch releases them: the
    /// driver forgot its keys.
    pub fn forget_notes(&mut self, keep: &[u32]) -> KernelResult<()> {
        debug_assert!(self.is_copied());
        let len = self.uses.len();
        if len == 0 {
            return Ok(());
        }
        let valid_keep = keep.iter().filter(|&&place| (place as usize) < len).count();
        if valid_keep == 0 {
            return self.clear();
        }
        // Pre-reserve before mutating `uses`, `loose`, and `free` so OOM leaves no torn state.
        let loose_need = valid_keep.min(len);
        self.loose
            .reserve(loose_need.saturating_sub(self.loose.len()))?;
        self.free.reserve(len.saturating_sub(self.free.len()))?;
        self.uses.fill(Use::None);
        self.loose.clear();
        self.has_dropped_notes = false;
        for &place in keep {
            if let Some(own) = self.uses.get_mut(place as usize) {
                if *own == Use::None {
                    *own = Use::Search;
                    self.loose.push(place)?;
                }
            }
        }
        self.free.clear();
        for (place, &own) in self.uses.iter().enumerate().rev() {
            if own == Use::None {
                self.free.push(place as u32)?;
            }
        }
        self.rows.keep_texts(self.loose.iter().copied())?;
        self.rows
            .keep_errors(|place| self.uses[place] != Use::None)?;
        if self.rows.text_bytes() > 2 * self.text_bytes + MIN_DROPPED_TEXTS {
            self.rows
                .move_texts(|place| self.uses[place] != Use::None)?;
            self.text_bytes = self.rows.text_bytes();
        }
        Ok(())
    }

    /// Whether the search needs no row of the open frame any more, which may go then.
    pub fn is_copied(&self) -> bool {
        self.taken.is_empty()
    }

    /// Whether the next [`HeldRows::take`] will flush buffered rows into `KeptRows`.
    #[inline(always)]
    pub fn is_full(&self) -> bool {
        self.taken.len() == COPIED
    }

    /// Takes a row of the open frame for the search, and returns its place.
    ///
    /// # Safety
    /// The memory of the frame is still readable.
    #[inline(always)]
    pub unsafe fn take(&mut self, frame: &Frame, row: usize) -> KernelResult<u32> {
        if self.taken.len() == COPIED {
            // SAFETY: forwarded to the caller.
            unsafe { self.copy_taken(frame) }?;
        }
        // Pre-reserve every vector before mutating state so OOM cannot orphan a slot or
        // desynchronize `taken.len()` from `places.len()`.
        let next_place = self.free.last().copied();
        let place_idx = match next_place {
            Some(place) => place as usize,
            None => {
                self.uses.reserve(1)?;
                self.uses.len()
            }
        };
        self.loose.reserve(1)?;
        self.taken.reserve(1)?;
        self.places.reserve(1)?;
        if self.can_gather_direct && place_idx >= self.place_rows.len() {
            self.place_rows.resize(place_idx + 1, 0)?;
        }
        let place = match next_place {
            Some(place) => {
                self.free.truncate(self.free.len() - 1);
                self.uses[place as usize] = Use::Search;
                place
            }
            None => {
                self.uses.push(Use::Search)?;
                self.uses.len() as u32 - 1
            }
        };
        self.loose.push(place)?;
        self.taken.push(row as u32)?;
        self.places.push(place)?;
        if self.can_gather_direct {
            self.place_rows[place as usize] = row as u32;
        }
        Ok(place)
    }

    /// Returns the frame row index recorded for an uncopied `place` from the current open frame.
    #[inline(always)]
    pub fn frame_row_of(&self, place: u32) -> u32 {
        debug_assert!(self.can_gather_direct);
        self.place_rows[place as usize]
    }

    /// Discards pending uncopied `taken` entries without copying (used on error cleanup).
    /// Reverts uncopied `Use::Notes` places back to `Use::Search` (already tracked in `loose`) so
    /// subsequent searches never read uncopied `KeptRows` entries.
    pub fn discard_taken(&mut self) {
        for &place in self.places.iter() {
            self.uses[place as usize] = Use::Search;
        }
        self.taken.clear();
        self.places.clear();
    }

    /// Discards pending uncopied `taken` entries and demotes every `Use::Notes` slot to
    /// `Use::Search` without allocating, so the next [`HeldRows::begin`] reclaims them while
    /// preserving any `Use::Search` rows still referenced by an in-progress multi-part search.
    pub fn discard_taken_and_notes(&mut self) {
        for own in self.uses.iter_mut() {
            if *own == Use::Notes {
                *own = Use::Search;
            }
        }
        self.taken.clear();
        self.places.clear();
        self.has_dropped_notes = true;
        self.text_bytes = 0;
    }

    /// Copies only `Use::Notes` rows from `taken` into `rows`, freeing `Use::Search`-only places
    /// without copying them into `KeptRows`.
    ///
    /// # Safety
    /// As for [`HeldRows::copy_taken`].
    pub unsafe fn copy_noted_only(&mut self, frame: &Frame) -> KernelResult<()> {
        if self.is_copied() {
            return Ok(());
        }
        let search_count = self
            .places
            .iter()
            .filter(|&&place| self.uses[place as usize] == Use::Search)
            .count();
        self.free.reserve(search_count)?;
        let mut keep = 0;
        for i in 0..self.taken.len() {
            let place = self.places[i];
            match self.uses[place as usize] {
                Use::Notes => {
                    self.taken[keep] = self.taken[i];
                    self.places[keep] = place;
                    keep += 1;
                }
                Use::Search => {
                    self.uses[place as usize] = Use::None;
                    self.free.push(place)?;
                }
                Use::None => {}
            }
        }
        self.taken.truncate(keep);
        self.places.truncate(keep);
        if keep > 0 {
            // SAFETY: forwarded to the caller.
            unsafe { self.copy_taken(frame) }?;
        }
        Ok(())
    }

    /// Makes all values of the rows at some places, the rows of `errors`, failed ones. Each is a
    /// copy that the last search took for one left row.
    ///
    /// # Safety
    /// The data of the errors is readable.
    pub unsafe fn fail(&mut self, errors: &[CellError]) -> KernelResult<()> {
        debug_assert!(self.is_copied());
        // SAFETY: forwarded to the caller.
        unsafe { self.rows.fail(errors) }
    }

    /// Notes the row at the place `new` for later searches in the place of that at `old`, each
    /// of which may be [`NO_ROW`](crate::kernel::time::kept::NO_ROW).
    #[inline(always)]
    pub fn note(&mut self, old: u32, new: u32) -> KernelResult<()> {
        if old == new {
            return Ok(());
        }
        // Pre-reserve `loose` before changing `uses` so OOM leaves both `old` and `new` intact.
        if (old as usize) < self.uses.len() {
            self.loose.reserve(1)?;
        }
        if let Some(own) = self.uses.get_mut(old as usize) {
            *own = Use::Search;
            self.loose.push(old)?;
        }
        if let Some(own) = self.uses.get_mut(new as usize) {
            *own = Use::Notes;
        }
        Ok(())
    }

    /// Copies the rows that the search took from the open frame.
    ///
    /// # Safety
    /// As for [`HeldRows::take`].
    pub unsafe fn copy_taken(&mut self, frame: &Frame) -> KernelResult<()> {
        if self.is_copied() {
            return Ok(());
        }
        debug_assert!(frame.number().is_some());
        if let Some(times) = &mut self.times {
            times.resize(self.uses.len(), 0)?;
            // SAFETY: the caller vouches for the memory of the frame, here and below.
            let own = unsafe { frame.times() };
            for (&place, &row) in self.places.iter().zip(self.taken.iter()) {
                times[place as usize] = own[row as usize];
            }
        }
        let places = (&self.places[..], self.uses.len());
        let (columns, lasting) = (frame.columns(), frame.lasting());
        // SAFETY: the rows are those of the frame.
        unsafe {
            self.rows
                .put(columns, &self.taken, &mut self.selected, places, lasting)
        }?;
        self.taken.clear();
        self.places.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn held_rows_begin_take_and_note_leave_no_torn_state_on_oom() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let mut held = HeldRows::new(&[(0, SqlType::LONG)], &[], false, &alloc).unwrap();
        let frame = Frame::new(&alloc);

        // 1. OOM in `take()`: fill until one of the vectors is at exact capacity, then inject OOM
        // so `take()` fails cleanly without desynchronizing `taken`/`places`/`uses`/`loose`.
        let mut count = 0usize;
        for row in 0..8usize {
            // SAFETY: `taken.len() < COPIED`, so `take` does not read `frame`.
            let place = unsafe { held.take(&frame, row) }.unwrap();
            assert_eq!(place as usize, row);
            count += 1;
        }
        // Grow until `places` (or `taken` / `loose` / `uses` / `place_rows`) is at capacity.
        while held.places.len() < held.places.capacity()
            && held.taken.len() < held.taken.capacity()
            && held.loose.len() < held.loose.capacity()
            && held.uses.len() < held.uses.capacity()
        {
            // SAFETY: `taken.len() < COPIED`.
            unsafe { held.take(&frame, count) }.unwrap();
            count += 1;
        }
        let used_before_take = tas.tracker_used();
        // Set limit so allocating one more vector growth fails, testing partial-growth rollback.
        tas.set_tracker_limit(used_before_take + 4);
        let prev_uses = held.uses.len();
        let prev_loose = held.loose.len();
        let prev_taken = held.taken.len();
        let prev_places = held.places.len();
        // SAFETY: `taken.len() < COPIED`.
        let err = unsafe { held.take(&frame, count) }.unwrap_err();
        assert!(err.is_out_of_memory(), "expected OOM in take, got {err}");
        assert_eq!(held.uses.len(), prev_uses);
        assert_eq!(held.loose.len(), prev_loose);
        assert_eq!(held.taken.len(), prev_taken);
        assert_eq!(held.places.len(), prev_places);
        assert_eq!(held.taken.len(), held.places.len());

        // 2. OOM in `begin()`: `free` has capacity 0 while `loose` holds `Search` slots.
        held.discard_taken();
        assert_eq!(held.free.capacity(), 0);
        tas.set_tracker_limit(tas.tracker_used());
        let err = held.begin().unwrap_err();
        assert!(err.is_out_of_memory(), "expected OOM in begin, got {err}");
        // None of the `Use::Search` entries were mutated to `Use::None` without reaching `free`.
        assert!(held.free.is_empty());
        assert!(held.uses.iter().all(|&u| u == Use::Search));

        // Lift limit and let `begin()` reclaim all places cleanly.
        tas.set_tracker_limit(0);
        held.begin().unwrap();
        assert_eq!(held.free.len(), prev_uses);
        assert!(held.uses.iter().all(|&u| u == Use::None));

        // 3. OOM in `note()`: take two places, note place 0, fill `loose` to exact capacity,
        // then force `note(0, 1)` to fail on `loose.reserve(1)`.
        // SAFETY: `taken.len() < COPIED`.
        let p0 = unsafe { held.take(&frame, 0) }.unwrap();
        // SAFETY: `taken.len() < COPIED`.
        let p1 = unsafe { held.take(&frame, 1) }.unwrap();
        held.note(u32::MAX, p0).unwrap();
        assert_eq!(held.uses[p0 as usize], Use::Notes);
        assert_eq!(held.uses[p1 as usize], Use::Search);
        while held.loose.len() < held.loose.capacity() {
            held.loose.push(p1).unwrap();
        }
        let loose_len = held.loose.len();
        tas.set_tracker_limit(tas.tracker_used());
        let err = held.note(p0, p1).unwrap_err();
        assert!(err.is_out_of_memory(), "expected OOM in note, got {err}");
        // Both `p0` and `p1` must retain their original `Use` states and `loose` unchanged.
        assert_eq!(held.uses[p0 as usize], Use::Notes);
        assert_eq!(held.uses[p1 as usize], Use::Search);
        assert_eq!(held.loose.len(), loose_len);

        tas.set_tracker_limit(0);
        drop((frame, held));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn discard_taken_and_notes_demotes_and_reclaims_atomically_on_oom() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let mut held = HeldRows::new(&[(0, SqlType::LONG)], &[], false, &alloc).unwrap();
        let frame = Frame::new(&alloc);

        // Simulate 4 pre-existing `Use::Notes` slots from a prior batch (no longer in `loose`)
        // plus 2 `Use::Search` slots from an in-progress multi-part search, plus 2 uncopied
        // `taken` slots (`p6` noted, `p7` search).
        for row in 0..4usize {
            let p = unsafe { held.take(&frame, row) }.unwrap();
            held.note(u32::MAX, p).unwrap();
        }
        held.taken.clear();
        held.places.clear();
        // `begin()` clears `loose` while keeping `0..4` as `Use::Notes`.
        held.begin().unwrap();
        assert!(held.loose.is_empty());
        assert_eq!(held.uses[0..4], [Use::Notes; 4]);

        // Multi-part `Use::Search` slots `4..6` and uncopied `taken` slots `6..8`.
        let p4 = unsafe { held.take(&frame, 4) }.unwrap();
        let p5 = unsafe { held.take(&frame, 5) }.unwrap();
        held.taken.clear();
        held.places.clear();
        let p6 = unsafe { held.take(&frame, 6) }.unwrap();
        let p7 = unsafe { held.take(&frame, 7) }.unwrap();
        held.note(u32::MAX, p6).unwrap();
        assert_eq!((p4, p5, p6, p7), (4, 5, 6, 7));

        // Zero-allocation rollback: demotes all `Use::Notes` (`0..4` and `6`) to `Use::Search`,
        // preserves `4..6`, clears `taken`/`places`, sets `has_dropped_notes`.
        tas.set_tracker_limit(tas.tracker_used());
        held.discard_taken_and_notes();
        assert!(held.is_copied());
        assert!(held.has_dropped_notes);
        assert!(held.uses.iter().all(|&u| u == Use::Search));

        // OOM in `begin()` while `free` has 0 capacity must stay atomic (keep `has_dropped_notes`
        // true and leave all `uses` as `Use::Search`).
        assert_eq!(held.free.capacity(), 0);
        let err = held.begin().unwrap_err();
        assert!(err.is_out_of_memory(), "expected OOM in begin, got {err}");
        assert!(held.has_dropped_notes);
        assert!(held.free.is_empty());
        assert!(held.uses.iter().all(|&u| u == Use::Search));

        // Lift limit, note a new slot `8`, then run `begin()`: `0..8` are reclaimed into `free`
        // while newly noted `8` stays `Use::Notes` and `has_dropped_notes` clears.
        tas.set_tracker_limit(0);
        let p8 = unsafe { held.take(&frame, 8) }.unwrap();
        held.note(u32::MAX, p8).unwrap();
        held.taken.clear();
        held.places.clear();
        held.begin().unwrap();
        assert!(!held.has_dropped_notes);
        assert_eq!(held.free.len(), 8);
        assert_eq!(held.uses[0..8], [Use::None; 8]);
        assert_eq!(held.uses[8], Use::Notes);

        drop((frame, held));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
