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
        fixed_width: Option<i64>,
        (data_buckets, data_keys): (&[i64], &[u32]),
    ) -> KernelResult<usize> {
        if keys.len == 1 {
            return self.find_single(buckets, lasting, fixed_width, data_buckets);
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
            (Some(&bucket), Some(&key)) if keys.contains(key) => Some(bucket),
            _ => None,
        };
        let has_data = match (buckets.last(), own_bucket(0)) {
            (Some(&last), Some(first)) => first <= last,
            _ => false,
        };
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
            let quiet = match next {
                Some(next) => left.take_while(|&&bucket| bucket < next).count(),
                None => left.len(),
            };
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
            let Some(next) = next else {
                return Err(KernelError::invalid(
                    "unexpected empty bucket in fill picks",
                ));
            };
            if bucket != next {
                return Err(off_grid(next, bucket));
            }
            let first = taken;
            while own_bucket(taken) == Some(bucket) {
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

    /// As [`Picks::find`], for the rows of data of a single key. On fixed-width grids, computes
    /// each data row's output index directly and fills runs between them rather than walking a
    /// serial dependency chain over every output bucket.
    fn find_single(
        &mut self,
        buckets: &[i64],
        lasting: Lasting,
        fixed_width: Option<i64>,
        data_buckets: &[i64],
    ) -> KernelResult<usize> {
        let count = buckets.len();
        if count == 0 {
            self.rows.clear();
            self.is_sequential = true;
            return Ok(0);
        }
        if let Some(width) = fixed_width.filter(|&w| w > 0) {
            let width_u64 = width as u64;
            if let (Some(&first), Some(&last)) = (buckets.first(), buckets.last()) {
                if last >= first
                    && count <= (1 << 30)
                    && (count as u64 - 1).checked_mul(width_u64)
                        == Some((last as u64).wrapping_sub(first as u64))
                {
                    return self.find_single_fixed(
                        buckets,
                        first,
                        last,
                        width_u64,
                        lasting,
                        data_buckets,
                    );
                }
            }
        }
        self.find_single_serial(buckets, lasting, data_buckets)
    }

    /// Fixed-width grid fast path for [`Picks::find_single`]: maps each in-range data bucket to
    /// its output row `(bucket - first) / width` via an exact invariant reciprocal multiply and
    /// fills the constant runs between data rows.
    fn find_single_fixed(
        &mut self,
        buckets: &[i64],
        first: i64,
        last: i64,
        width: u64,
        lasting: Lasting,
        data_buckets: &[i64],
    ) -> KernelResult<usize> {
        let count = buckets.len();
        if self.values.len() < count {
            self.values.resize(count, 0)?;
        }
        if self.keys.len() < count {
            self.keys.resize(count, 0)?;
        }
        part_of(&mut self.keys, 0..count).fill(0);
        let max_rows = count.min(data_buckets.len());
        self.rows.resize(max_rows, 0)?;
        // Exact reciprocal for `q < 2^63` (bounded here by `count <= (1 << 30)`):
        // `q = ((diff * mul) >> shift)`, verified by `q * width == diff`.
        let shift = 64 + width.ilog2();
        let mul = (1u128 << shift).div_ceil(width as u128);
        let values = part_of(&mut self.values, 0..count);
        let rows = part_of(&mut self.rows, 0..max_rows);
        let mut cursor = 0usize;
        let mut taken = 0usize;
        if lasting == Lasting::Not {
            values.fill(0);
        }
        for &bucket in data_buckets {
            if bucket > last {
                break;
            }
            if bucket < first {
                self.rows.truncate(taken);
                return Err(off_grid(bucket, first));
            }
            let diff = (bucket as u64).wrapping_sub(first as u64);
            let row = ((diff as u128 * mul) >> shift) as usize;
            if row >= count || (row as u64) * width != diff || row < cursor {
                self.rows.truncate(taken);
                let next = buckets.partition_point(|&line| line <= bucket);
                return Err(off_grid(
                    bucket,
                    buckets.get(next).copied().unwrap_or(i64::MAX),
                ));
            }
            if lasting == Lasting::PerKey {
                values[cursor..row].fill(taken as u32);
            }
            rows[taken] = row as u32;
            taken += 1;
            values[row] = taken as u32;
            cursor = row + 1;
        }
        if lasting == Lasting::PerKey {
            values[cursor..count].fill(taken as u32);
        }
        self.rows.truncate(taken);
        self.is_sequential = taken == count;
        Ok(taken)
    }

    /// Serial fallback for [`Picks::find_single`] on variable-width grids (months, DST zones) or
    /// near integer overflow.
    fn find_single_serial(
        &mut self,
        buckets: &[i64],
        lasting: Lasting,
        data_buckets: &[i64],
    ) -> KernelResult<usize> {
        let count = buckets.len();
        if self.values.len() < count {
            self.values.resize(count, 0)?;
        }
        if self.keys.len() < count {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::test_seed;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    fn assert_single_parity(
        buckets: &[i64],
        width: Option<i64>,
        data_buckets: &[i64],
        lasting: Lasting,
        context: &str,
    ) {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut fast = Picks::new(&alloc);
        let mut serial = Picks::new(&alloc);
        let fast_res = fast.find_single(buckets, lasting, width, data_buckets);
        let serial_res = serial.find_single_serial(buckets, lasting, data_buckets);
        match (fast_res, serial_res) {
            (Ok(ft), Ok(st)) => {
                assert_eq!(ft, st, "taken mismatch ({context})");
                assert_eq!(
                    fast.is_sequential, serial.is_sequential,
                    "is_sequential mismatch ({context})"
                );
                assert_eq!(
                    &fast.values[..buckets.len()],
                    &serial.values[..buckets.len()],
                    "values mismatch ({context})"
                );
                assert_eq!(
                    &fast.keys[..buckets.len()],
                    &serial.keys[..buckets.len()],
                    "keys mismatch ({context})"
                );
                assert_eq!(
                    &fast.rows[..],
                    &serial.rows[..],
                    "rows mismatch ({context})"
                );
            }
            (Err(fe), Err(se)) => {
                assert_eq!(
                    fe.message(),
                    se.message(),
                    "error message mismatch ({context})"
                );
            }
            (f, s) => panic!("result mismatch ({context}): fast={f:?}, serial={s:?}"),
        }
        drop(fast);
        drop(serial);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn find_single_fixed_matches_serial_on_random_grids_and_edge_cases() {
        let mut rng = StdRng::seed_from_u64(test_seed());

        // 1. Edge cases: empty grid, single bucket, empty data, all data, trailing data,
        //    negative/zero-crossing timestamps, extreme widths, duplicates, off-grid, out-of-order.
        type SingleCase = (&'static str, Vec<i64>, Option<i64>, Vec<i64>);
        let single_cases: &[SingleCase] = &[
            ("empty grid empty data", vec![], Some(1_000), vec![]),
            ("empty grid with data", vec![], Some(1_000), vec![0, 1_000]),
            ("single bucket empty data", vec![100], Some(10), vec![]),
            ("single bucket exact hit", vec![100], Some(10), vec![100]),
            (
                "single bucket hit + trailing",
                vec![100],
                Some(10),
                vec![100, 110, 200],
            ),
            (
                "single bucket before first",
                vec![100],
                Some(10),
                vec![99, 100],
            ),
            (
                "single bucket duplicate",
                vec![100],
                Some(10),
                vec![100, 100],
            ),
            (
                "crossing zero width=1",
                vec![-3, -2, -1, 0, 1, 2],
                Some(1),
                vec![-3, 0, 2, 5],
            ),
            (
                "crossing zero full",
                vec![-20, -10, 0, 10, 20],
                Some(10),
                vec![-20, -10, 0, 10, 20],
            ),
            (
                "off-grid middle -1",
                vec![0, 100, 200, 300],
                Some(100),
                vec![0, 199, 300],
            ),
            (
                "off-grid middle +1",
                vec![0, 100, 200, 300],
                Some(100),
                vec![0, 101],
            ),
            (
                "duplicate middle",
                vec![0, 100, 200, 300],
                Some(100),
                vec![100, 100, 200],
            ),
            (
                "duplicate last",
                vec![0, 100, 200],
                Some(100),
                vec![200, 200],
            ),
            (
                "out of order",
                vec![0, 100, 200, 300],
                Some(100),
                vec![200, 100],
            ),
            (
                "before first",
                vec![100, 200, 300],
                Some(100),
                vec![50, 100],
            ),
            (
                "near i64::MIN and MAX wide span",
                vec![i64::MIN + 1, 0, i64::MAX],
                Some(i64::MAX),
                vec![i64::MIN + 1, i64::MAX],
            ),
            (
                "near i64::MIN and MAX hitting middle 0",
                vec![i64::MIN + 1, 0, i64::MAX],
                Some(i64::MAX),
                vec![i64::MIN + 1, 0, i64::MAX],
            ),
            (
                "near i64::MIN and MAX only middle 0",
                vec![i64::MIN + 1, 0, i64::MAX],
                Some(i64::MAX),
                vec![0],
            ),
            (
                "near i64::MAX width=1",
                vec![i64::MAX - 3, i64::MAX - 2, i64::MAX - 1, i64::MAX],
                Some(1),
                vec![i64::MAX - 2, i64::MAX],
            ),
            (
                "non-uniform buckets fallback",
                vec![0, 100, 250, 350],
                Some(100),
                vec![0, 250],
            ),
            ("zero width fallback", vec![0, 100, 200], Some(0), vec![100]),
            (
                "negative width fallback",
                vec![0, 100, 200],
                Some(-10),
                vec![100],
            ),
            (
                "descending buckets fallback",
                vec![300, 200, 100],
                Some(100),
                vec![200],
            ),
        ];

        for (label, buckets, width, data) in single_cases {
            for lasting in [Lasting::PerKey, Lasting::Not] {
                assert_single_parity(buckets, *width, data, lasting, label);
            }
        }

        // 2. Randomized fixed-width grids covering all densities, widths, and sign crossings.
        let widths = [
            1i64,
            2,
            3,
            7,
            1_000,
            1_000_000,
            60_000_000,
            3_600_000_000,
            86_400_000_000,
            1_000_000_000_000,
            (1i64 << 45) + 13,
        ];
        for case in 0..300 {
            let width = widths[case % widths.len()];
            let len = match case % 6 {
                0 => 1,
                1 => rng.random_range(2..16),
                2 => rng.random_range(16..128),
                3 => 2_048,
                _ => rng.random_range(128..1_024),
            };
            let span = (len as i128 - 1) * width as i128;
            let first = match case % 4 {
                0 => -((len as i64 / 2).saturating_mul(width)),
                1 => 0,
                2 => 1_700_000_000_000_000i64,
                _ => {
                    let lo = (i64::MIN as i128 + 10).max(-(1i128 << 58));
                    let hi = (i64::MAX as i128 - span - width as i128 - 10).min(1i128 << 58);
                    rng.random_range(lo..=hi) as i64
                }
            };
            if (first as i128) + span > i64::MAX as i128 {
                continue;
            }
            let buckets: Vec<i64> = (0..len)
                .map(|i| (first as i128 + i as i128 * width as i128) as i64)
                .collect();
            let density_pct = [0u32, 1, 5, 25, 50, 95, 100][case % 7];
            let mut data: Vec<i64> = buckets
                .iter()
                .copied()
                .filter(|_| rng.random_range(0..100) < density_pct)
                .collect();
            if rng.random_bool(0.3) {
                if let Some(&last) = buckets.last() {
                    if let Some(after) = last.checked_add(width) {
                        data.push(after);
                    }
                }
            }
            // Inject occasional hostile off-grid or duplicate entries.
            if case % 19 == 0 && !buckets.is_empty() && width > 1 {
                let pos = rng.random_range(0..=data.len());
                let idx = rng.random_range(0..buckets.len());
                data.insert(pos, buckets[idx].saturating_add(1));
            } else if case % 23 == 0 && !data.is_empty() {
                let idx = rng.random_range(0..data.len());
                data.insert(idx, data[idx]);
            }
            for lasting in [Lasting::PerKey, Lasting::Not] {
                assert_single_parity(
                    &buckets,
                    Some(width),
                    &data,
                    lasting,
                    &format!("case={case} width={width} len={len}"),
                );
            }
        }
    }
}
