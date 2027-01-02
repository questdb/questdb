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

//! The lanes of a [`WindowStream`](super::WindowStream), and which morsel each has come to.
//!
//! Drivers read the morsels of a stream side by side, but the results of a partition go on from
//! its row before, so a lane takes the morsels in their order. Nobody owns a lane: a thread
//! [takes](Lanes::take) one whose next morsel its driver ended, runs that, [passes](Lanes::pass)
//! the lane on to the next morsel and lets it go.
//!
//! No lane whose next morsel ended is left without a thread that knows of it: a driver looks for
//! such lanes after it ended a morsel, and whoever let go of a lane looks at it again. The
//! operations on the words of the two are sequentially consistent, so that the later one of them
//! sees what the other did.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::window::operator::lane::Lane;
use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};

/// What a morsel's word says, below the driver and the number of the morsel.
const STATE_BITS: u32 = 2;
const DRIVER_BITS: u32 = 14;
/// Maximum number of drivers supported by morsel word packing.
pub(super) const MAX_DRIVERS: usize = 1 << DRIVER_BITS;

/// What happened to a morsel. Before that, its word is that of an earlier one.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[repr(u64)]
enum State {
    /// Its driver ended it.
    Ended = 1,
    /// Its driver reads no more of it before the lanes have come to it.
    Waits = 2,
}

/// A lane that the caller took, and the morsel to run, which this driver ended.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) struct Turn {
    pub lane: usize,
    pub morsel: u64,
    pub driver: usize,
}

/// On lines of its own, as each is that of another thread.
#[repr(align(128))]
struct Place {
    /// Of the thread that took it, or that reads the morsel it has come to.
    lane: UnsafeCell<Option<Lane>>,
    is_taken: AtomicBool,
    /// The morsel that it runs next.
    next: AtomicU64,
}

pub(super) struct Lanes {
    /// The first one has all rows of the morsels before `split`, and the others wait there. A
    /// lane is there once it had rows.
    places: AcVec<Place>,
    split: AtomicU64,
    /// The word of each morsel, in a ring: the drivers have fewer open at once.
    words: AcVec<AtomicU64>,
}

// SAFETY: whoever took a place has its lane alone.
unsafe impl Sync for Lanes {}

impl Lanes {
    /// `count` lanes for `drivers` drivers, which share the rows from the first one on if they
    /// are `split`. Else the first lane has all rows for now.
    pub fn new(
        count: usize,
        drivers: usize,
        is_split: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let split = if is_split { 0 } else { u64::MAX };
        let mut places = AcVec::with_capacity_in(count, allocator.clone())?;
        places.push(Place::new(0))?;
        while places.len() < count {
            places.push(Place::new(split))?;
        }
        let mut words = AcVec::new_in(allocator.clone());
        words.resize_with((drivers + 1).next_power_of_two(), || AtomicU64::new(0))?;
        Ok(Self { places, split: AtomicU64::new(split), words })
    }

    /// Begins anew with the only lane, whose partitions are forgotten.
    pub fn clear(&mut self) {
        *self.split.get_mut() = u64::MAX;
        for (at, place) in self.places.iter_mut().enumerate() {
            place.lane.get_mut().iter_mut().for_each(Lane::clear);
            let next = if at == 0 { 0 } else { u64::MAX };
            (*place.is_taken.get_mut(), *place.next.get_mut()) = (false, next);
        }
        self.words.iter_mut().for_each(|word| *word.get_mut() = 0);
    }

    /// How many lanes there are.
    pub fn len(&self) -> usize {
        self.places.len()
    }

    /// How many lanes share the rows of `morsel`.
    pub fn count(&self, morsel: u64) -> usize {
        if self.is_split(morsel) {
            self.places.len()
        } else {
            1
        }
    }

    /// Whether all lanes share the rows of `morsel`.
    pub fn is_split(&self, morsel: u64) -> bool {
        morsel >= self.split()
    }

    /// All lanes share the rows from `morsel` on, which is behind the ones that drivers read.
    pub fn split_at(&self, morsel: u64) {
        self.split.store(morsel, SeqCst);
    }

    /// The first morsel whose rows all lanes share.
    pub fn split(&self) -> u64 {
        self.split.load(SeqCst)
    }

    /// The lane of a place.
    ///
    /// # Safety
    /// The caller took it, or reads the morsel that all lanes [have come to](Lanes::are_at), and
    /// lets go of what an earlier call returned.
    #[allow(clippy::mut_from_ref)]
    pub unsafe fn lane(&self, index: usize) -> &mut Option<Lane> {
        // SAFETY: forwarded to the caller.
        unsafe { &mut *self.places[index].lane.get() }
    }

    /// Whether the lanes have come to `morsel`, which a driver reads: they stay there until its
    /// end.
    pub fn are_at(&self, morsel: u64) -> bool {
        let mut places = self.places[..self.count(morsel)].iter();
        places.all(|place| place.next.load(SeqCst) == morsel)
    }

    /// `driver` ends `morsel`, which other threads may run from now on. The caller looks for lanes
    /// that have come to it.
    pub fn end(&self, morsel: u64, driver: usize) {
        self.word(morsel)
            .store(word_of(morsel, driver, State::Ended), SeqCst);
    }

    /// Whether the lanes have come to `morsel`. If not, a call of [`Lanes::pass`] will return
    /// `driver`, who reads no more of it before they have.
    pub fn await_all(&self, morsel: u64, driver: usize) -> bool {
        self.word(morsel)
            .store(word_of(morsel, driver, State::Waits), SeqCst);
        self.are_at(morsel)
    }

    /// Takes a lane whose next morsel ended, if there is one, the first from the lane `from` on.
    pub fn take(&self, from: usize) -> Option<Turn> {
        self.ready(from).find_map(|Turn { lane, .. }| {
            let is_taken = &self.places[lane].is_taken;
            while self.turn_of(lane).is_some() && !is_taken.swap(true, SeqCst) {
                // others may have run the morsel meanwhile
                let turn = self.turn_of(lane);
                if turn.is_some() {
                    return turn;
                }
                is_taken.store(false, SeqCst);
            }
            None
        })
    }

    /// The lanes that nobody took and whose next morsel ended, from the lane `from` on.
    pub fn ready(&self, from: usize) -> impl Iterator<Item = Turn> + '_ {
        // the others have no morsel before
        let count = if self.split() == u64::MAX {
            1
        } else {
            self.places.len()
        };
        let lanes = (0..count).map(move |at| (from + at) % count);
        let free = lanes.filter(|&lane| !self.places[lane].is_taken.load(SeqCst));
        free.filter_map(|lane| self.turn_of(lane))
    }

    /// The turn of whoever takes the lane `lane`, if its next morsel ended.
    pub fn turn_of(&self, lane: usize) -> Option<Turn> {
        let morsel = self.places[lane].next.load(SeqCst);
        let driver = self.driver_in(morsel, State::Ended)?;
        Some(Turn { lane, morsel, driver })
    }

    /// The caller, which ran `turn`, passes the lane on to the next morsel and lets go of it.
    /// Returns the driver of that morsel if it waits for the lanes, which have all come to it now.
    pub fn pass(&self, turn: Turn) -> Option<usize> {
        let (place, next) = (&self.places[turn.lane], turn.morsel + 1);
        if next == self.split() {
            // there were no rows for the other lanes before
            self.places[1..]
                .iter()
                .for_each(|place| place.next.store(next, SeqCst));
        }
        place.next.store(next, SeqCst);
        place.is_taken.store(false, SeqCst);
        self.driver_in(next, State::Waits)
            .filter(|_| self.are_at(next))
    }

    fn word(&self, morsel: u64) -> &AtomicU64 {
        &self.words[morsel as usize & (self.words.len() - 1)]
    }

    /// The driver of `morsel`, if it left it in `state`.
    fn driver_in(&self, morsel: u64, state: State) -> Option<usize> {
        let word = self.word(morsel).load(SeqCst);
        let driver = (word >> STATE_BITS) as usize & ((1 << DRIVER_BITS) - 1);
        (word == word_of(morsel, driver, state)).then_some(driver)
    }
}

impl Place {
    fn new(next: u64) -> Self {
        Self {
            lane: UnsafeCell::new(None),
            is_taken: AtomicBool::new(false),
            next: AtomicU64::new(next),
        }
    }
}

fn word_of(morsel: u64, driver: usize, state: State) -> u64 {
    // from 1 on, as 0 is the word of no morsel
    morsel.wrapping_add(1) << (STATE_BITS + DRIVER_BITS)
        | (driver as u64) << STATE_BITS
        | state as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn clear_resets_split_and_lane_next_positions() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut lanes = Lanes::new(4, 2, false, &alloc).unwrap();
        assert_eq!(lanes.split(), u64::MAX);
        assert!(!lanes.is_split(0));

        lanes.split_at(3);
        assert_eq!(lanes.split(), 3);
        assert!(lanes.is_split(3));
        assert_eq!(lanes.count(3), 4);

        lanes.clear();
        assert_eq!(lanes.split(), u64::MAX);
        assert!(!lanes.is_split(0));
        assert!(!lanes.is_split(3));
        assert_eq!(lanes.count(0), 1);
        assert_eq!(lanes.count(3), 1);
    }
}
