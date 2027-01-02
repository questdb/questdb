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

//! Finds the keys of the texts that a dictionary knows, for a group of rows at once.
//!
//! Most rows of a column have a text that came before, so a group first does what such
//! rows need, in three loops over all of them, so that the memory one loop prefetches
//! arrives before the next one reads it:
//!
//! 1. Hash the text and prefetch the slots near its home.
//! 2. Pick the first of the two nearest slots whose tag fits, and prefetch its entry.
//! 3. Compare the text of the entry with that of the row, and write the key.
//!
//! The first level of the cache holds the first table and its texts, so there one loop
//! does all of it: three would cost 0.5 to 1.7 ns more per text. The loops only mark the
//! other rows: new texts, texts further from their home and NULLs, which the
//! [`Interner`](super::Interner) goes through one by one.
//!
//! No branch depends on the data as long as the texts of a group have the lengths that
//! those of the group before had, see [`text_words`](crate::kernel::text_words), and are where the second loop
//! looks. A group of new texts pays for a comparison that fails: 1 to 2 of 28 ns per text.
//!
//! # Time
//!
//! Nanoseconds for a text that is there, by the length of the texts and their number, on
//! an Apple M4 Pro with one thread. *Views* is a table of `hashbrown` whose entries have
//! the hash, the length and the first 12 bytes of the text, as DataFusion groups by
//! strings. *Widths* is a table for each of 8, 16 and 24 bytes with the text itself in the
//! slot, and *views* for longer texts, as ClickHouse does.
//!
//! ```text
//!                             100     2,000   100,000   1,000,000
//! 4 characters     this       2.4       3.0       4.5         7.1
//!                  views      5.7       4.3       6.9        19.0
//!                  widths     1.0       7.9       3.8         6.8
//! 4 to 16          this       3.0       3.8       5.3         8.6
//!                  views     10.4      10.2      14.4        28.3
//!                  widths     8.6       9.1      15.8        28.2
//! 20 to 60         this      11.7      15.0      18.3        21.5
//!                  views     14.9      16.2      27.1        42.6
//!                  widths    18.2      24.5      61.5       103.9
//! ```
//!
//! Only a text in the slot is faster, and only up to 5 characters. Such a slot takes 16
//! bytes and more, which no thread can fill by one compare-and-swap of 8.
//!
//! Slower or no faster, and not here: to compare the tags of all rows before the first
//! text; to write the key of NULL in the loops, as that costs the other rows 0.2 to 1 ns.
//!
//! # Instructions on x86
//!
//! Estimates of `llvm-mca` for the compiled loops with all data in the first level of the
//! cache, not measurements. Cycles are those of Haswell, Ice Lake and Zen 4.
//!
//! ```text
//! per text                       instructions        cycles
//! hash, by words of   8 x 4                38    12.1   8.8   7.7
//!                     4 x 4                44    13.1  11.6   8.8
//!                     8 x 2                37    11.6   9.0   7.9
//! pick from two slots                      19     6.1   4.4   3.2
//! compare, by words   8 x 4                38    10.6   8.1   6.6
//!                     4 x 4                38    11.0   7.1   6.5
//!                     8 x 2                27     7.4   5.1   4.7
//! one loop, by words  4 x 4                94    29.1  26.8  18.5
//!                     8 x 2                72    22.1  16.8  13.4
//! ```
//!
//! Counted by hand, the work takes 34 instructions for the hash of 8 x 4, 17 for the pick,
//! 32 for the comparison of 8 x 4, and 55 for the one loop of 8 x 2. What is above comes
//! from the 16 registers: the loops load the salts of the hash again for each text, and up
//! to three values from the stack.
//!
//! The estimates leave the memory out. A known text reads one line of slots, or two if its
//! home is the last slot of a line, and one or two lines of its entry, 64 rows after their
//! prefetch. It takes no locked instruction. A new text takes one, and one more for every
//! [`KEY_BLOCK`](super::KEY_BLOCK) of them.
//!
//! No tier has loops of its own. The hash multiplies 64 by 64 bits to 128, for which there
//! is no vector instruction, and a gather of slots or words is no faster than the loads. A
//! masked comparison of AVX-512 would save about 14 of the 95 instructions and 2 of 20
//! cycles, which is not worth an instance of the loops per tier.

use super::table::{Slots, Table};
use super::texts::{Entry, NO_ENTRY};
use super::GROUP;
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::text_words::{hash_text, Lengths};

/// Hashes at most [`GROUP`] texts and writes the keys of those that are where `table` has
/// most of its texts, see [`Slots::candidate`]. Returns a bit for each of the other rows,
/// those of NULL too.
///
/// `lengths` are those of the group before, which this one most likely resembles, and
/// become those of this group.
pub fn find_known(
    table: &Table,
    texts: &[Option<&[u8]>],
    lengths: &mut Lengths,
    hashes: &mut [u64; GROUP],
    keys: &mut [i32],
) -> u64 {
    let find = match (*lengths, table.is_small()) {
        (Lengths { shortest: 8.., longest: ..=16 }, true) => find::<8, 2, true>,
        (Lengths { shortest: 8.., longest: ..=16 }, false) => find::<8, 2, false>,
        (Lengths { longest: ..=16, .. }, true) => find::<4, 4, true>,
        (Lengths { longest: ..=16, .. }, false) => find::<4, 4, false>,
        (_, true) => find::<8, 4, true>,
        (_, false) => find::<8, 4, false>,
    };
    let (others, found) = find(table.slots(), texts, hashes, keys);
    *lengths = found;
    others
}

/// [`find_known`] by `COUNT` words of `SIZE` bytes of each text, see [`text_words`](crate::kernel::text_words), in
/// three loops, or in one when the table `IS_SMALL`. Returns the lengths of the texts too.
fn find<const SIZE: usize, const COUNT: usize, const IS_SMALL: bool>(
    slots: Slots,
    texts: &[Option<&[u8]>],
    hashes: &mut [u64; GROUP],
    keys: &mut [i32],
) -> (u64, Lengths) {
    let mut lengths = Lengths::NONE;
    let mut hash_of = |units: &[u8]| {
        lengths.add(units.len());
        hash_text::<SIZE, COUNT>(units)
    };
    let mut candidates = [&raw const NO_ENTRY; GROUP];
    if !IS_SMALL {
        for (text, hash) in texts.iter().zip(&mut *hashes) {
            if let Some(units) = text {
                *hash = hash_of(units);
                slots.prefetch(*hash);
            }
        }
        for ((text, hash), candidate) in texts.iter().zip(&*hashes).zip(&mut candidates) {
            if text.is_some() {
                let entry = slots.candidate(*hash);
                *candidate = entry;
                if !std::ptr::eq(entry, &raw const NO_ENTRY) {
                    prefetch_read(entry);
                }
            }
        }
    }
    let mut others = 0;
    let rows = texts.iter().zip(hashes).zip(&candidates).zip(keys);
    for (row, (((text, hash), candidate), key)) in rows.enumerate() {
        if let Some(units) = text {
            let candidate = if IS_SMALL {
                *hash = hash_of(units);
                slots.candidate(*hash)
            } else {
                *candidate
            };
            // SAFETY: a candidate is an entry of the dictionary or `NO_ENTRY`.
            unsafe {
                if Entry::has_text::<SIZE, COUNT>(candidate, units) {
                    *key = (*candidate).key;
                    continue;
                }
            }
        }
        others |= 1 << row;
    }
    (others, lengths)
}
