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

//! The few keys that make a partition much larger than the others.
//!
//! One thread would lay out such a partition while the others wait. So tasks over ranges of
//! its collected rows first [`sift`] them: they count the rows of the heavy keys and put
//! the others apart, which one task then lays out as it does with any partition, but that
//! it makes room for the heavy keys. At last tasks over the same ranges [`fill`] that room.
//!
//! A table that folds its rows needs only a few of a heavy key. Each range chooses its own,
//! and puts them among the others.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::join::collect::{move_failures, Source};
use crate::kernel::join::fold::{with_choice, Choice, Fold};
use crate::kernel::join::spec::JoinSpec;
use crate::kernel::key_columns::{hash_rows, with_word, StoredWord};
use crate::kernel::row_store::{copy_row, FailedCells, RowBuffer, RowRun};
use crate::kernel::simd::{Tier, CHUNK};

/// The rows from which a partition may be too large for one thread.
pub const HEAVY_ROWS: usize = 1 << 18;
/// The rows of such a partition that tell its heavy keys, and how many of them one has.
const SAMPLE: usize = 64;
const SHARE: usize = 8;
/// So a partition has no more heavy keys than this.
pub const MOST_KEYS: usize = SAMPLE / SHARE;

/// A key with an eighth or more of the rows of a partition.
#[derive(Copy, Clone, Debug)]
pub struct HeavyKey {
    pub word: u64,
    /// The hash that picks its slot.
    pub hash: u64,
    /// A collected row of the key.
    pub sample: u64,
    /// The number of its rows, and where they start in the table.
    pub rows: usize,
    pub start: u64,
}

/// The heavy keys among the `rows` rows of `runs`, by a sample.
///
/// # Safety
/// The runs are rows of the layout of `spec`.
pub unsafe fn find_heavy(
    spec: &JoinSpec,
    runs: &[RowRun],
    rows: usize,
    tier: Tier,
    allocator: &QdbAllocator,
) -> KernelResult<AcVec<HeavyKey>> {
    let stride = spec.layout.stride();
    let mut sample = [(0u64, 0u64); SAMPLE];
    let mut before = 0;
    let mut runs = runs.iter();
    let mut run = runs.next();
    for (i, (word, row)) in sample.iter_mut().enumerate() {
        let at = i * rows / SAMPLE;
        while let Some(own) = run.filter(|run| before + run.rows <= at) {
            before += own.rows;
            run = runs.next();
        }
        if let Some(run) = run {
            *row = run.start as u64 + ((at - before) * stride) as u64;
            // SAFETY: the row is one of the run.
            *word = with_word!(spec.keys.form(), W => unsafe { W::read(*row) }.word());
        }
    }
    sample.sort_unstable();
    let mut keys = AcVec::new_in(allocator.clone());
    for chunk in sample.chunk_by(|a, b| a.0 == b.0) {
        if let Some(&(word, sample)) = chunk.first().filter(|_| chunk.len() >= SHARE) {
            let mut hash = [0; CHUNK];
            // SAFETY: the sample is a row.
            unsafe { hash_rows(spec.keys.form(), tier, sample, stride, 1, &mut hash) };
            keys.push(HeavyKey { word, hash: hash[0], sample, rows: 0, start: 0 })?;
        }
    }
    Ok(keys)
}

/// The words of the heavy keys, as the rows have them.
struct Words<W> {
    words: [W; MOST_KEYS],
    count: usize,
}

impl<W: StoredWord> Words<W> {
    fn of(keys: &[HeavyKey]) -> Self {
        let word = |at: usize| W::of(keys.get(at).map_or(0, |key| key.word));
        Self {
            words: std::array::from_fn(word),
            count: keys.len(),
        }
    }

    /// The index of the heavy key with `word`.
    #[inline(always)]
    fn position(&self, word: W) -> Option<usize> {
        let words = self.words.get(..self.count).unwrap_or_default();
        words.iter().position(|&own| own == word)
    }
}

/// What a range of the collected rows holds.
pub struct Sifted {
    /// The rows of each heavy key that [`fill`] has to move.
    pub counts: [usize; MOST_KEYS],
    /// The rows of other keys, and in a table that folds those that it keeps of the heavy
    /// ones.
    pub others: RowBuffer,
    /// The failed values of these rows.
    pub failed: FailedCells,
}

/// Counts the rows of the heavy `keys` in `run`, and puts the others apart.
///
/// # Safety
/// The run is rows that `sources` collected.
pub unsafe fn sift(
    spec: &JoinSpec,
    keys: &[HeavyKey],
    fold: Option<Fold>,
    run: RowRun,
    sources: &[Source],
    allocator: &QdbAllocator,
) -> KernelResult<Sifted> {
    let stride = spec.layout.stride();
    let mut counts = [0; MOST_KEYS];
    let mut others = RowBuffer::new(allocator);
    let mut failed = FailedCells::new(allocator);
    let mut put = |row: u64| -> KernelResult<()> {
        let to = others.add(stride)? as u64;
        // SAFETY: both rows are `stride` bytes, of different buffers.
        unsafe { copy_row(row, to, stride) };
        move_failures(sources, row, to, &mut failed)
    };
    with_word!(spec.keys.form(), W => {
        let words = Words::<W>::of(keys);
        let rows = (0..run.rows).map(|at| run.start as u64 + (at * stride) as u64);
        // SAFETY: the rows are those of the run, and the texts of their keys last (caller),
        // in both arms.
        match fold {
            None => {
                for row in rows {
                    match words.position(unsafe { W::read(row) }) {
                        Some(at) => counts[at] += 1,
                        None => put(row)?,
                    }
                }
            }
            Some(fold) => with_choice!(fold, choice => {
                let mut choices = [choice; MOST_KEYS];
                let mut has_rows = [false; MOST_KEYS];
                for row in rows {
                    let at = words.position(unsafe { W::read(row) });
                    let key = at.and_then(|at| Some((at, keys.get(at)?.sample)));
                    match key {
                        Some((at, sample)) if unsafe { spec.has_same_key(sample, row) }? => unsafe {
                            if std::mem::replace(&mut has_rows[at], true) {
                                choices[at].add(row);
                            } else {
                                choices[at].begin(row);
                            }
                        },
                        // another key with the same hash is no heavy one
                        _ => put(row)?,
                    }
                }
                for (choice, _) in choices.iter().zip(has_rows).filter(|(_, has_rows)| *has_rows) {
                    for &row in choice.rows().as_slice() {
                        put(row)?;
                    }
                }
            }),
        }
    });
    failed.sort();
    Ok(Sifted { counts, others, failed })
}

/// What [`fill`] found on its way.
pub struct Filled {
    /// The failed values of the rows it moved.
    pub failed: FailedCells,
    pub has_collisions: bool,
}

/// Moves the rows of the heavy `keys` in `run` to `targets`, an address for each key.
///
/// # Safety
/// As for [`sift`], and the targets have room for the rows that it counted.
pub unsafe fn fill(
    spec: &JoinSpec,
    keys: &[HeavyKey],
    mut targets: [u64; MOST_KEYS],
    run: RowRun,
    sources: &[Source],
    allocator: &QdbAllocator,
) -> KernelResult<Filled> {
    let stride = spec.layout.stride();
    let mut failed = FailedCells::new(allocator);
    let mut has_collisions = false;
    with_word!(spec.keys.form(), W => {
        let words = Words::<W>::of(keys);
        for at in 0..run.rows {
            let row = run.start as u64 + (at * stride) as u64;
            // SAFETY: the row is one of the run, and the target one of those counted for it.
            // The texts last as long as the table.
            unsafe {
                let at = words.position(W::read(row));
                let Some((at, key)) = at.and_then(|at| Some((at, keys.get(at)?))) else {
                    continue;
                };
                let to = targets[at];
                targets[at] += stride as u64;
                copy_row(row, to, stride);
                has_collisions |= !spec.has_same_key(key.sample, row)?;
                move_failures(sources, row, to, &mut failed)?;
            }
        }
    });
    Ok(Filled { failed, has_collisions })
}
