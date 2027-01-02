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

//! A set of the entries of a dictionary, in the forms that vector code looks up.

use crate::allocator::{AcVec, QdbAllocator};
use crate::parquet::error::ParquetResult;

/// The entries that [`IndexSet::first_entries`] tells.
const FIRST: usize = 256;

/// A set of the entries of a dictionary, by index. An empty one takes no memory.
pub struct IndexSet {
    /// 1 for each entry in the set and 0 for the others, up to a power of two of them.
    entries: AcVec<u8>,
    /// See [`IndexSet::first_entries`].
    first: [[u8; 16]; 2],
    /// The entries of the dictionary.
    count: usize,
    /// The entries in the set, and the least and the greatest of them.
    ones: usize,
    least: usize,
    greatest: usize,
}

impl IndexSet {
    /// The empty set of a dictionary without entries.
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            entries: AcVec::new_in(allocator.clone()),
            first: [[0; 16]; 2],
            count: 0,
            ones: 0,
            least: usize::MAX,
            greatest: 0,
        }
    }

    /// Empties the set, of a dictionary of `count` entries from now on.
    pub fn reset(&mut self, count: usize) {
        self.entries.clear();
        self.first = [[0; 16]; 2];
        self.count = count;
        self.ones = 0;
        self.least = usize::MAX;
        self.greatest = 0;
    }

    /// Adds entry `index`, which the set lacks. One that the dictionary lacks
    /// changes nothing.
    pub fn insert(&mut self, index: usize) -> ParquetResult<()> {
        if index >= self.count {
            return Ok(());
        }
        if self.entries.is_empty() {
            self.entries.resize(self.count.next_power_of_two(), 0)?;
        }
        if let Some(entry) = self.entries.get_mut(index) {
            if *entry != 0 {
                return Ok(());
            }
            *entry = 1;
        }
        if index < FIRST {
            self.first[index / 128][index % 16] |= 1 << (index / 16 % 8);
        }
        self.ones += 1;
        self.least = self.least.min(index);
        self.greatest = self.greatest.max(index);
        Ok(())
    }

    pub fn contains(&self, index: usize) -> bool {
        self.entries.get(index) == Some(&1)
    }

    pub fn is_empty(&self) -> bool {
        self.ones == 0
    }

    /// Whether the set has every entry of the dictionary.
    pub fn is_full(&self) -> bool {
        self.ones == self.count
    }

    /// The entries of the dictionary.
    pub fn count(&self) -> usize {
        self.count
    }

    /// 1 for each entry in the set and 0 for any other index, up to a power of two.
    pub fn table(&self) -> &[u8] {
        if self.entries.is_empty() {
            &[0]
        } else {
            &self.entries
        }
    }

    /// The first entries by the halves of the byte of their index: bit `h` of byte `l`
    /// of the first table tells index `16 * h + l`, and that of the second one index
    /// `128 + 16 * h + l`.
    pub fn first_entries(&self) -> [[u8; 16]; 2] {
        self.first
    }

    /// The least and the greatest entry in the set, if it has every one between them.
    pub fn span(&self) -> Option<(usize, usize)> {
        (self.ones > 0 && self.greatest - self.least + 1 == self.ones)
            .then_some((self.least, self.greatest))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn tells_its_entries_in_every_form() {
        let tas = TestAllocatorState::new();
        let mut set = IndexSet::new(&tas.allocator());
        for (count, members, span) in [
            (0, vec![], None),
            (1, vec![0], Some((0, 0))),
            (300, vec![], None),
            (300, vec![299], Some((299, 299))),
            (300, vec![130, 128, 129, 127], Some((127, 130))),
            (300, vec![0, 15, 16, 127, 128, 255, 256, 299], None),
            (256, (0..256).collect(), Some((0, 255))),
            (1_000, vec![3, 5], None),
        ] {
            // what the set had before leaves no trace
            set.reset(count);
            for &member in &members {
                set.insert(member).unwrap();
            }
            // the dictionary lacks it
            set.insert(count).unwrap();
            let context = format!("count={count} members={members:?}");
            assert_eq!(set.count(), count, "{context}");
            assert_eq!(set.is_empty(), members.is_empty(), "{context}");
            assert_eq!(set.is_full(), members.len() == count, "{context}");
            assert_eq!(set.span(), span, "{context}");
            let table = set.table();
            assert!(table.len().is_power_of_two(), "{context}");
            let halves = set.first_entries();
            for index in 0..1_100 {
                let is_member = members.contains(&index);
                assert_eq!(set.contains(index), is_member, "{context} index={index}");
                let entry = table.get(index).copied().unwrap_or(0);
                assert_eq!(entry, is_member as u8, "{context} index={index}");
                if index < FIRST {
                    let bit = halves[index / 128][index % 16] >> (index % 128 / 16) & 1;
                    assert_eq!(bit, is_member as u8, "{context} index={index}");
                }
            }
        }
    }

    #[test]
    fn duplicate_insert_does_not_inflate_ones_or_falsely_report_full() {
        let tas = TestAllocatorState::new();
        let mut set = IndexSet::new(&tas.allocator());
        set.reset(2);
        set.insert(0).unwrap();
        set.insert(0).unwrap();
        assert!(
            !set.is_full(),
            "duplicate insert of index 0 must not mark set of 2 full"
        );
        assert_eq!(set.span(), Some((0, 0)));
        set.insert(1).unwrap();
        assert!(set.is_full());
        assert_eq!(set.span(), Some((0, 1)));
    }
}
