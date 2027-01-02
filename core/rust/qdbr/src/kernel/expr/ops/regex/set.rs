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

//! Sets of code points, the surrogates among them: Java matches a surrogate
//! without its other half as a character of its own.

/// The largest code point.
const MAX: u32 = char::MAX as u32;

/// A set of code points. It takes ranges in any order, and sorts them when
/// something asks for its content.
#[derive(Clone, Debug, Default)]
pub struct Set {
    /// The ranges, both ends included. Of a sorted set they ascend, and between
    /// two of them lies a code point that is not in the set.
    ranges: Vec<(u32, u32)>,
    is_unsorted: bool,
}

impl Set {
    pub fn of(ranges: &[(u32, u32)]) -> Self {
        let mut set = Self::default();
        ranges.iter().for_each(|&(from, to)| set.add(from, to));
        set
    }

    pub fn all() -> Self {
        Self::of(&[(0, MAX)])
    }

    /// Adds the code points from `from` to `to`.
    pub fn add(&mut self, from: u32, to: u32) {
        match self.ranges.last_mut() {
            _ if from > to => {}
            Some(last) if last.0 <= from && from <= last.1.saturating_add(1) => {
                last.1 = last.1.max(to);
            }
            last => {
                self.is_unsorted |= last.is_some_and(|last| from < last.0);
                self.ranges.push((from, to));
            }
        }
    }

    pub fn add_all(&mut self, other: &Self) {
        other
            .ranges
            .iter()
            .for_each(|&(from, to)| self.add(from, to));
    }

    pub fn union(mut self, other: &Self) -> Self {
        self.add_all(other);
        self
    }

    pub fn intersect(mut self, mut other: Self) -> Self {
        self.sort();
        other.sort();
        let mut both = Self::default();
        let mut others = other.ranges.iter().copied().peekable();
        for (from, to) in self.ranges {
            while let Some(&(start, end)) = others.peek() {
                if start > to {
                    break;
                }
                both.add(from.max(start), to.min(end));
                if end > to {
                    break;
                }
                others.next();
            }
        }
        both
    }

    pub fn negate(mut self) -> Self {
        self.sort();
        let mut rest = Self::default();
        let mut next = 0;
        for (from, to) in self.ranges {
            if from > next {
                rest.add(next, from - 1);
            }
            next = to + 1;
        }
        rest.add(next, MAX);
        rest
    }

    /// The ranges in order. Between two of them lies a code point that is not
    /// in the set.
    pub fn into_ranges(mut self) -> Vec<(u32, u32)> {
        self.sort();
        self.ranges
    }

    fn sort(&mut self) {
        if !self.is_unsorted {
            return;
        }
        let mut ranges = std::mem::take(&mut self.ranges);
        ranges.sort_unstable();
        self.is_unsorted = false;
        ranges.into_iter().for_each(|(from, to)| self.add(from, to));
    }
}

/// Whether `ranges`, sorted, hold `code`.
#[inline]
pub fn is_in(ranges: &[(u32, u32)], code: u32) -> bool {
    let after = ranges.partition_point(|&(from, _)| from <= code);
    after > 0 && code <= ranges[after - 1].1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sets_combine() {
        let set = |ranges: &[(u32, u32)]| Set::of(ranges);
        let content = |set: Set| set.into_ranges();
        assert_eq!(
            content(set(&[(5, 9), (1, 2), (3, 3), (8, 20)])),
            [(1, 3), (5, 20)]
        );
        assert_eq!(content(set(&[(4, 3)])), []);
        assert_eq!(content(set(&[(0, 3)]).negate()), [(4, MAX)]);
        assert_eq!(content(Set::default().negate()), [(0, MAX)]);
        assert_eq!(content(Set::all().negate()), []);
        assert_eq!(
            content(set(&[(7, 8), (2, 2)]).negate()),
            [(0, 1), (3, 6), (9, MAX)]
        );
        let a = set(&[(30, 40), (1, 10), (12, 14)]);
        let b = set(&[(5, 12), (14, 35), (38, 50)]);
        let both = [(5, 10), (12, 12), (14, 14), (30, 35), (38, 40)];
        assert_eq!(content(a.clone().intersect(b.clone())), both);
        assert_eq!(content(b.clone().intersect(a.clone())), both);
        assert_eq!(content(a.union(&b)), [(1, 50)]);
    }

    #[test]
    fn sets_hold_their_ends() {
        let ranges = Set::of(&[(2, 4), (9, 9)]).into_ranges();
        let held: Vec<u32> = (0..12).filter(|&code| is_in(&ranges, code)).collect();
        assert_eq!(held, [2, 3, 4, 9]);
        assert!(!is_in(&[], 0));
    }
}
