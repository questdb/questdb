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

//! Sorts rows that lie in several slices where they are, for rows that find no memory for a room.
//!
//! A quicksort, up to rows that lie in one slice, which the standard library sorts. The row it
//! divides the others by is the middle one of a sample, from places that no data can be made for:
//! that a side gets less than a tenth of the rows is one case in tens of millions, whatever the keys.
//!
//! [`sort_in_place`] sorts the rows of a range at once, and [`InPlace`] any number of rows in
//! steps of a few milliseconds, between which a query can end.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::hash::{finish_columns, fold_word, COLUMNS_SEED};
use crate::kernel::sort::entry::Entry;
use crate::kernel::sort::run::{order_of, sort_by_comparison};
use crate::kernel::sort::spread::Cut;
use crate::kernel::sort::SMALLER;
use std::cmp::Ordering;
use std::slice;

const SAMPLE: usize = 31;
/// The most rows that a step compares with a pivot, and those that it sorts to the end.
const COMPARED_ROWS: usize = (1 << 19) / SMALLER;
pub const SORTED_ROWS: usize = (1 << 16) / SMALLER;

/// A row of the cuts: the cut, and the place there. After the last row of a cut comes the first
/// one of the next.
type Place = (usize, usize);

/// The `rows` rows from `from` up to before `to`.
#[derive(Copy, Clone)]
pub struct Stretch {
    from: Place,
    to: Place,
    rows: usize,
}

impl Stretch {
    /// All rows of `cuts`, none of which is empty.
    pub fn of<E>(cuts: &[Cut<E>]) -> Self {
        Self {
            from: (0, 0),
            to: (cuts.len(), 0),
            rows: cuts.iter().map(|cut| cut.len).sum(),
        }
    }
}

/// The rows of a stretch on their way to three regions around a pivot (`<`, `==`, `>`).
struct Split<E> {
    pivot: E,
    /// `[stretch.from, low)` holds `low_rows` entries strictly below `pivot`, `[low, mid)` holds
    /// entries equal to `pivot`, `[mid, high)` is unclassified, and `[high, stretch.to)` holds
    /// `high_rows` entries strictly above `pivot`.
    low: Place,
    mid: Place,
    high: Place,
    low_rows: usize,
    high_rows: usize,
}

impl<E: Entry> Split<E> {
    /// `stretch` has two rows at least.
    fn new(cuts: &[Cut<E>], stretch: &Stretch) -> Self {
        Self {
            pivot: pivot(cuts, stretch),
            low: stretch.from,
            mid: stretch.from,
            high: stretch.to,
            low_rows: 0,
            high_rows: 0,
        }
    }

    /// Compares up to `most` rows with the pivot, and tells whether none is left.
    ///
    /// # Safety
    /// Nobody else uses the rows of the stretch.
    unsafe fn go_on(&mut self, cuts: &[Cut<E>], most: usize) -> bool {
        let Self { pivot, low, mid, high, low_rows, high_rows } = self;
        // SAFETY: every place below is one of a row of the stretch.
        let entry = |(cut, at): Place| unsafe { cuts[cut].entries.add(at) };
        for _ in 0..most {
            if mid == high {
                break;
            }
            // SAFETY: as above, and forwarded to the caller.
            match order_of(unsafe { &*entry(*mid) }, pivot) {
                Ordering::Less => {
                    if low != mid {
                        // SAFETY: both places are distinct entries within the stretch.
                        unsafe { entry(*low).swap(entry(*mid)) };
                    }
                    *low = skip(cuts, *low, 1);
                    *mid = skip(cuts, *mid, 1);
                    *low_rows += 1;
                }
                Ordering::Equal => {
                    *mid = skip(cuts, *mid, 1);
                }
                Ordering::Greater => {
                    *high = before(cuts, *high);
                    if mid != high {
                        // SAFETY: both places are distinct entries within the stretch.
                        unsafe { entry(*mid).swap(entry(*high)) };
                    }
                    *high_rows += 1;
                }
            }
        }
        mid == high
    }

    /// The two sides of the pivot (`<` and `>`), the longer one first. Entries equal to `pivot`
    /// lie in `[low, high)` and are already in their final positions, so both returned stretches
    /// have strictly fewer rows than `stretch`.
    fn sides(&self, stretch: &Stretch) -> [Stretch; 2] {
        let low = Stretch {
            from: stretch.from,
            to: self.low,
            rows: self.low_rows,
        };
        let high = Stretch {
            from: self.high,
            to: stretch.to,
            rows: self.high_rows,
        };
        debug_assert!(low.rows < stretch.rows && high.rows < stretch.rows);
        if low.rows > high.rows {
            [low, high]
        } else {
            [high, low]
        }
    }
}

/// A sort of all rows of its cuts that goes step by step.
pub struct InPlace<E> {
    cuts: AcVec<Cut<E>>,
    /// The stretches that are not sorted yet. The shorter side of a split goes on top, so that
    /// they are no more than the bits of the number of rows.
    stretches: AcVec<Stretch>,
    /// The split of the stretch on top.
    split: Option<Split<E>>,
}

impl<E: Entry> InPlace<E> {
    /// No cut of `cuts` is empty.
    pub fn new(cuts: AcVec<Cut<E>>) -> KernelResult<Self> {
        let mut stretches = AcVec::new_in(cuts.allocator().clone());
        stretches.push(Stretch::of(&cuts))?;
        Ok(Self { cuts, stretches, split: None })
    }

    pub fn is_done(&self) -> bool {
        self.stretches.is_empty()
    }

    /// Goes on with the sort for a few milliseconds.
    ///
    /// # Safety
    /// Nobody else uses the entries of the cuts.
    pub unsafe fn go_on(&mut self) -> KernelResult<()> {
        let Self { cuts, stretches, split } = self;
        let Some(&stretch) = stretches.last() else {
            return Ok(());
        };
        if stretch.rows <= SORTED_ROWS {
            stretches.truncate(stretches.len() - 1);
            // SAFETY: forwarded to the caller, here and below.
            unsafe { sort_stretch(cuts, stretch) };
            return Ok(());
        }
        let at_hand = split.get_or_insert_with(|| Split::new(cuts, &stretch));
        if unsafe { at_hand.go_on(cuts, COMPARED_ROWS) } {
            let sides = at_hand.sides(&stretch);
            *split = None;
            stretches.truncate(stretches.len() - 1);
            for side in sides {
                if side.rows > 1 {
                    stretches.push(side)?;
                }
            }
        }
        Ok(())
    }
}

/// Sorts the rows of `cuts`, those of equal keys by their references, as if the cuts were one
/// slice.
///
/// # Safety
/// Nobody else uses the entries of the cuts, none of which is empty.
pub unsafe fn sort_in_place<E: Entry>(cuts: &[Cut<E>]) {
    // SAFETY: forwarded to the caller.
    unsafe { sort_stretch(cuts, Stretch::of(cuts)) }
}

/// Sorts the rows of `stretch`.
///
/// # Safety
/// Nobody else uses them.
unsafe fn sort_stretch<E: Entry>(cuts: &[Cut<E>], mut stretch: Stretch) {
    while stretch.rows > 1 {
        let Stretch { from: (cut, at), to, rows } = stretch;
        if before(cuts, to).0 == cut {
            // SAFETY: the rows are those of one cut, and the rest is the caller's.
            let run = unsafe { slice::from_raw_parts_mut(cuts[cut].entries.add(at), rows) };
            sort_by_comparison(run);
            return;
        }
        let mut split = Split::new(cuts, &stretch);
        // SAFETY: forwarded to the caller. The shorter side goes first, so that the calls
        // within each other are no more than the bits of the number of rows.
        unsafe {
            split.go_on(cuts, rows);
            let [long, short] = split.sides(&stretch);
            sort_stretch(cuts, short);
            stretch = long;
        }
    }
}

/// The middle one of a sample of the rows of `stretch`, which are two at least: there is a row
/// below it. The sample has one row of each of as many parts of the same length.
pub fn pivot<E: Entry>(cuts: &[Cut<E>], &Stretch { from, rows, .. }: &Stretch) -> E {
    let mut sample = [E::default(); SAMPLE];
    let count = rows.min(SAMPLE);
    let part = rows / count;
    // who made the data does not know the address of the rows, nor the places
    let mut hash = fold_word(COLUMNS_SEED, cuts[from.0].entries as u64);
    let mut first = from;
    for to in &mut sample[..count] {
        hash = fold_word(hash, first.1 as u64);
        let place = (finish_columns(hash) as u128 * part as u128) >> 64;
        let (cut, at) = skip(cuts, first, place as usize);
        // SAFETY: the parts are among the rows.
        *to = unsafe { cuts[cut].entries.add(at).read() };
        first = skip(cuts, first, part);
    }
    let (_, pivot, _) = sample[..count].select_nth_unstable_by(count / 2, order_of);
    *pivot
}

/// The place `rows` rows after `place`.
#[inline(always)]
fn skip<E>(cuts: &[Cut<E>], (mut cut, at): Place, rows: usize) -> Place {
    let mut at = at + rows;
    while cut < cuts.len() && at >= cuts[cut].len {
        at -= cuts[cut].len;
        cut += 1;
    }
    (cut, at)
}

/// The place of the row before `place`.
#[inline(always)]
fn before<E>(cuts: &[Cut<E>], (cut, at): Place) -> Place {
    match at {
        0 => (cut - 1, cuts[cut - 1].len - 1),
        _ => (cut, at - 1),
    }
}
