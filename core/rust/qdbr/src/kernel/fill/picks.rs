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

//! Which rows of data the rows of a batch of output read.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::lists::{Excess, Renew};
use std::hint::select_unpredictable;
use std::ops::Range;

/// The rows of a batch, each by the values that its columns read.
///
/// All columns of a batch read one table: the values that each of its keys has before the batch,
/// and behind them those of each row of data in it. So a FILL decides once per row what fills
/// it, a batch copies a value once however many of its rows repeat it, and a column is its part
/// of the table under a list of numbers that all columns share.
pub(super) struct Picks {
    /// The number of a value for each row: that of its row of data, or of the last one before
    /// it of the same key.
    pub values: AcVec<u32>,
    /// The number of the key of each row, counted from the first of the batch.
    pub keys: AcVec<u32>,
    /// Where each row of data went.
    pub rows: AcVec<u32>,
    /// True when every output row has data and `rows[i] == i` for all `i`.
    pub is_sequential: bool,
    /// By key, the number of its last value.
    current: AcVec<u32>,
}

/// The keys of a batch, all of which have a row in each of its buckets.
#[derive(Copy, Clone)]
pub(super) struct KeyRange {
    pub first: u32,
    pub len: u32,
}

impl KeyRange {
    fn contains(self, key: u32) -> bool {
        key.wrapping_sub(self.first) < self.len
    }
}

/// How the values of rows of data last.
#[derive(Copy, Clone, PartialEq, Eq)]
pub(super) enum Lasting {
    /// Until the next one of the key: the table begins with a value for each key.
    PerKey,
    /// For its own row: all others read the first value of the table.
    Not,
}

impl Lasting {
    /// The number of values before those of the rows of data.
    pub fn values(self, keys: KeyRange) -> usize {
        match self {
            Self::PerKey => keys.len as usize,
            Self::Not => 1,
        }
    }
}

impl Renew for Picks {
    fn renew(&mut self, excess: &mut Excess) {
        self.values.renew(excess);
        self.keys.renew(excess);
        self.rows.renew(excess);
        self.is_sequential = false;
        self.current.renew(excess);
    }
}

impl Picks {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            values: AcVec::new_in(allocator.clone()),
            keys: AcVec::new_in(allocator.clone()),
            rows: AcVec::new_in(allocator.clone()),
            is_sequential: false,
            current: AcVec::new_in(allocator.clone()),
        }
    }

    /// Finds what the rows of `buckets` read, ascending instants, for the keys `keys`, and
    /// returns the number of rows of data that lie in them. Those come in the order of the
    /// output, with their buckets and their keys. With `is_data_first` they go before the other
    /// rows of their bucket.
    pub fn find(
        &mut self,
        buckets: &[i64],
        keys: KeyRange,
        is_data_first: bool,
        lasting: Lasting,
        (data_buckets, data_keys): (&[i64], &[u32]),
    ) -> KernelResult<usize> {
        if keys.len == 1 {
            return self.find_single(buckets, lasting, data_buckets);
        }
        let count = keys.len as usize;
        self.rows.clear();
        self.current.clear();
        match lasting {
            Lasting::PerKey => self.current.extend(0..keys.len)?,
            Lasting::Not => self.current.resize(count, 0)?,
        }
        let size = buckets.len() * count;
        if self.values.len() < size {
            self.values.resize(size, 0)?;
        }
        if let (Some(&next), Some(&bucket)) = (data_buckets.first(), buckets.first()) {
            if next < bucket {
                return Err(off_grid(next, bucket));
            }
        }
        let own_bucket = |row: usize| match (data_buckets.get(row), data_keys.get(row)) {
            (Some(&bucket), Some(&key)) if keys.contains(key) => bucket,
            _ => i64::MAX,
        };
        let has_data = buckets.last().is_some_and(|&last| own_bucket(0) <= last);
        let has_places = is_data_first && has_data;
        if self.keys.len() < size {
            self.keys.resize(size, 0)?;
        }
        if !has_places {
            in_order(part_of(&mut self.keys, 0..size), count);
        }
        let (mut taken, mut line) = (0, 0);
        loop {
            let next = own_bucket(taken);
            let left = buckets.get(line..).unwrap_or_default().iter();
            let quiet = left.take_while(|&&bucket| bucket < next).count();
            let from = line * count;
            line += quiet;
            let to = line * count;
            repeat(&self.current, part_of(&mut self.values, from..to));
            if has_places {
                in_order(part_of(&mut self.keys, from..to), count);
            }
            let Some(&bucket) = buckets.get(line) else {
                self.is_sequential = taken == size
                    && self
                        .rows
                        .iter()
                        .enumerate()
                        .all(|(i, &row)| row == i as u32);
                return Ok(taken);
            };
            if bucket != next {
                return Err(off_grid(next, bucket));
            }
            let first = taken;
            while own_bucket(taken) == bucket {
                taken += 1;
            }
            let own = data_keys.get(first..taken).unwrap_or_default();
            let value = (lasting.values(keys) + first) as u32;
            if !self.find_in_bucket(to, own, keys, value, is_data_first)? {
                return Err(KernelError::invalid(format!(
                    "a key twice in the bucket {bucket}"
                )));
            }
            if lasting == Lasting::Not {
                for &key in own {
                    self.current[(key - keys.first) as usize] = 0;
                }
            }
            line += 1;
        }
    }

    /// As [`Picks::find`], for the rows of data of a single key.
    fn find_single(
        &mut self,
        buckets: &[i64],
        lasting: Lasting,
        data_buckets: &[i64],
    ) -> KernelResult<usize> {
        let count = buckets.len();
        if self.values.len() < count {
            self.values.resize(count, 0)?;
            self.keys.resize(count, 0)?;
        }
        part_of(&mut self.keys, 0..count).fill(0);
        // a row of data that never comes, for the lines behind the last one
        self.rows.resize(count.min(data_buckets.len()) + 1, 0)?;
        let mut taken = 0;
        for (row, (&line, value)) in (0..).zip(buckets.iter().zip(self.values.iter_mut())) {
            // no branch: any bucket may have a row of data
            if let Some(own) = self.rows.get_mut(taken) {
                *own = row;
            }
            let is_data = data_buckets.get(taken) == Some(&line);
            taken += is_data as usize;
            let is_read = is_data | (lasting == Lasting::PerKey);
            *value = select_unpredictable(is_read, taken as u32, 0);
        }
        self.rows.truncate(taken);
        self.is_sequential = taken == count;
        match (data_buckets.get(taken), buckets.last()) {
            (Some(&bucket), Some(&last)) if bucket <= last => {
                let next = buckets.partition_point(|&line| line <= bucket);
                Err(off_grid(
                    bucket,
                    buckets.get(next).copied().unwrap_or(i64::MAX),
                ))
            }
            _ => Ok(taken),
        }
    }

    /// Finds what the rows of a bucket read that has rows of data of the keys `own`, whose
    /// values have the numbers from `value` on. The rows of the bucket start at `to`. Returns
    /// false when a key comes twice.
    fn find_in_bucket(
        &mut self,
        to: usize,
        own: &[u32],
        keys: KeyRange,
        value: u32,
        is_data_first: bool,
    ) -> KernelResult<bool> {
        let count = keys.len as usize;
        let Self { values, keys: picked, rows, current, .. } = self;
        if own.len() > count {
            return Ok(false);
        }
        let mut unique = 0usize;
        for (slot_value, &key) in (value..).zip(own) {
            if let Some(current) = current.get_mut((key - keys.first) as usize) {
                unique += (*current < value) as usize;
                *current = slot_value;
            }
        }
        if unique != own.len() {
            return Ok(false);
        }
        let values = part_of(values, to..to + count);
        let first = to as u32;
        if !is_data_first {
            values.copy_from_slice(current);
            rows.extend(own.iter().map(|&key| first + key - keys.first))?;
            return Ok(true);
        }
        let picked = part_of(picked, to..to + count);
        rows.extend(first..first + own.len() as u32)?;
        let (own_values, other_values) = values.split_at_mut(own.len());
        let (own_keys, other_keys) = picked.split_at_mut(own.len());
        (value..)
            .zip(own_values)
            .for_each(|(value, own)| *own = value);
        (own.iter().zip(own_keys)).for_each(|(&key, own)| *own = key - keys.first);
        let mut next = 0;
        if !other_values.is_empty() {
            for (key, &last) in (0..).zip(current.iter()) {
                // no branch: any key may have a row of data
                if let (Some(value), Some(own)) =
                    (other_values.get_mut(next), other_keys.get_mut(next))
                {
                    (*value, *own) = (last, key);
                }
                next += (last < value) as usize;
            }
        }
        Ok(next == other_values.len())
    }
}

fn part_of(list: &mut [u32], range: Range<usize>) -> &mut [u32] {
    list.get_mut(range).unwrap_or_default()
}

/// Fills `target` with the numbers below `count`, again and again.
fn in_order(target: &mut [u32], count: usize) {
    let (first, others) = target.split_at_mut(count.min(target.len()));
    (0..)
        .zip(first.iter_mut())
        .for_each(|(key, own)| *own = key);
    repeat(first, others);
}

/// Fills `target` with `pattern` again and again.
fn repeat(pattern: &[u32], target: &mut [u32]) {
    if pattern.is_empty() || target.is_empty() {
        return;
    }
    let mut filled = pattern.len().min(target.len());
    target[..filled].copy_from_slice(&pattern[..filled]);
    while filled < target.len() {
        let more = filled.min(target.len() - filled);
        target.copy_within(..more, filled);
        filled += more;
    }
}

/// The error of a row of data that lies in `bucket`, before the bucket `next` and in none.
#[cold]
pub(super) fn off_grid(bucket: i64, next: i64) -> KernelError {
    KernelError::invalid(format!(
        "sample by fill: data row timestamp {bucket} precedes next bucket {next}"
    ))
}
