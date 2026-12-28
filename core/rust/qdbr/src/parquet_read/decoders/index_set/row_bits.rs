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

//! Rows as the bits of words.

/// The rows that a page tells, which later pages append to.
pub struct RowBits<'a> {
    words: &'a mut [u64],
    /// The bit of the next row.
    at: usize,
}

impl<'a> RowBits<'a> {
    /// The rows from bit `at` of `words` on, whose bits are all 0.
    pub fn new(words: &'a mut [u64], at: usize) -> Self {
        Self { words, at }
    }

    /// The bit of the next row.
    #[cfg(test)]
    pub fn next(&self) -> usize {
        self.at
    }

    /// Appends the lowest `rows` bits of `bits`, from 1 to 64. The others are of no
    /// meaning.
    #[inline(always)]
    pub fn push(&mut self, bits: u64, rows: usize) {
        debug_assert!((1..=64).contains(&rows));
        self.set(bits & (u64::MAX >> (64 - rows)));
        self.at += rows;
    }

    /// Appends the 64 bits of `bits`.
    #[inline(always)]
    pub fn push_word(&mut self, bits: u64) {
        self.set(bits);
        self.at += 64;
    }

    /// Appends `rows` rows with the same bit.
    pub fn push_all(&mut self, bit: bool, rows: usize) {
        if !bit {
            self.at += rows;
            return;
        }
        let mut left = rows;
        while left > 0 {
            // whole words from the second on
            let some = left.min(64 - self.at % 64);
            self.push(u64::MAX, some);
            left -= some;
        }
    }
    /// Sets the bits of `bits` from the next row on.
    #[inline(always)]
    fn set(&mut self, bits: u64) {
        let (word, shift) = (self.at / 64, self.at % 64);
        if let Some(low) = self.words.get_mut(word) {
            *low |= bits << shift;
        }
        if shift > 0 {
            if let Some(high) = self.words.get_mut(word + 1) {
                *high |= bits >> (64 - shift);
            }
        }
    }
}
