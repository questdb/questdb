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
//! The numbers of a few keys by their [codes](crate::kernel::key_columns::KeyCodes).
//!
//! Many a GROUP BY has a handful of groups. Its map would hash each row and compare the key
//! that it finds, column by column, to learn one of a few numbers. Here a multiplication gives
//! the slot of a code, and no two known codes share one: whenever a new code meets another, all
//! move to the slots of another factor. So a row needs no loop and no branch. The slot has the
//! code that it stands for, and one comparison with it tells whether the row's number is right;
//! the differences of all rows together decide the batch.
//!
//! A batch with any other code goes to the map, and its new codes join the known ones. The keys
//! stop having codes here when there are more than [`MAX_CODES`], or when texts too long for a
//! code come again and again.
//!
//! # What a row costs
//!
//! For a code of one word: to load the code, to multiply it, to shift the product, to compare
//! the word of the slot, to join the difference, to load the number and to store it. That is 8
//! instructions on x86, where the product takes a copy of the code, and 8 on AArch64. A gather
//! would load the slots of 8 rows by one instruction of AVX2 or AVX-512, but by as many
//! operations as 8 loads, or more: up to Zen 3, and on Intel's since the update against
//! Downfall, it is the slower way.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::key_columns::{Code, CodeFormat, KeyCodes, CODE_WORDS};
use crate::kernel::lists::{Excess, Renew};
use std::array::from_fn;

/// The most codes. The clusters of a GROUP BY have a place for as many groups.
pub(super) const MAX_CODES: usize = 64;
const SLOT_BITS: u32 = 10;
/// So many that a random factor gives 64 codes a slot each in one of 7 tries.
const SLOTS: usize = 1 << SLOT_BITS;
/// The factors to try. All fail with 64 random codes once in 10,000 times.
const TRIES: usize = 64;
/// How many batches without a new code may miss before the hits have to make up for them, and
/// how many hits make up for one.
const FREE_MISSES: usize = 8;
const HITS_FOR_MISS: usize = 16;

/// Factors for the words of a code, both odd.
type Factors = [u64; CODE_WORDS];

pub(super) struct FewKeys {
    /// The code of each slot, [`CodeFormat::words`] words. That of an empty slot belongs to
    /// another one. No slots before the first code.
    codes: AcVec<u64>,
    /// The number of the key of each slot.
    numbers: AcVec<u32>,
    known: AcVec<(Code, u32)>,
    factors: Factors,
    format: CodeFormat,
    /// Whether the keys are not worth it, until the next execution.
    is_off: bool,
    hits: usize,
    misses: usize,
}

impl Renew for FewKeys {
    fn renew(&mut self, excess: &mut Excess) {
        self.codes.renew(excess);
        self.numbers.renew(excess);
        self.known.renew(excess);
        self.is_off = false;
        (self.hits, self.misses) = (0, 0);
    }
}

impl FewKeys {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            codes: AcVec::new_in(allocator.clone()),
            numbers: AcVec::new_in(allocator.clone()),
            known: AcVec::new_in(allocator.clone()),
            factors: factors(0),
            format: CodeFormat::default(),
            is_off: false,
            hits: 0,
            misses: 0,
        }
    }

    /// Whether the codes of the next batch may help.
    pub fn takes_codes(&self) -> bool {
        !self.is_off
    }

    /// Forgets the codes, whose keys lost their numbers.
    pub fn forget(&mut self) {
        self.known.clear();
    }

    /// Writes the number of the key of each row to `numbers`. Returns false when some row has
    /// another code than those known: the numbers are of no use then.
    pub fn find(&mut self, codes: &KeyCodes, numbers: &mut [u32]) -> bool {
        if self.is_off {
            return false;
        }
        let is_known = !self.known.is_empty()
            && self.format == *codes.format()
            && match self.format.words() {
                1 => self.find_all::<1>(codes, numbers),
                _ => self.find_all::<2>(codes, numbers),
            };
        self.hits += is_known as usize;
        is_known
    }

    fn find_all<const W: usize>(&self, codes: &KeyCodes, numbers: &mut [u32]) -> bool {
        let codes: &[[u64; W]] = codes.of_size();
        let slots = self.codes.as_chunks::<W>().0.first_chunk::<SLOTS>();
        let own = self.numbers.first_chunk::<SLOTS>();
        let (Some(slots), Some(own)) = (slots, own) else {
            return false;
        };
        if codes.len() != numbers.len() {
            return false;
        }
        let factors: [u64; W] = from_fn(|at| self.factors[at]);
        let mut differences = 0;
        for (number, code) in numbers.iter_mut().zip(codes) {
            let slot = slot_of(code, &factors);
            let known = &slots[slot];
            for at in 0..W {
                differences |= code[at] ^ known[at];
            }
            *number = own[slot];
        }
        differences == 0
    }

    /// Adds the codes of a batch, whose rows have the keys `numbers`. Returns whether some
    /// text was too long to be known by its code.
    pub fn learn(&mut self, codes: &KeyCodes, numbers: &[u32]) -> KernelResult<bool> {
        if self.is_off {
            return Ok(false);
        }
        if self.format != *codes.format() || self.numbers.is_empty() {
            self.known.clear();
            self.numbers.clear();
            self.format = *codes.format();
            self.codes.clear();
            self.codes.resize(SLOTS * self.format.words(), 0)?;
            self.numbers.resize(SLOTS, 0)?;
        }
        if self.known.is_empty() {
            self.place_all(self.factors);
        }
        let mut has_inexact = false;
        let mut is_learning = false;
        for (code, &number) in codes.iter().zip(numbers) {
            if self.number(code) == Some(number) {
                continue;
            }
            if !self.format.is_exact(code) {
                has_inexact = true;
                continue;
            }
            if self.known.len() == MAX_CODES {
                self.is_off = true;
                return Ok(false);
            }
            is_learning = true;
            self.known.push((code, number))?;
            if !self.place(code, number) && !self.find_factors() {
                self.is_off = true;
                return Ok(false);
            }
        }
        if !is_learning {
            self.misses += 1;
            self.is_off = self.misses > FREE_MISSES + self.hits / HITS_FOR_MISS;
        }
        Ok(has_inexact)
    }

    /// The number of a known code.
    fn number(&self, code: Code) -> Option<u32> {
        let slot = slot_of(&code, &self.factors);
        let words = self.format.words();
        let own = self.codes.get(slot * words..(slot + 1) * words)?;
        let is_known = own.iter().zip(code).all(|(&own, word)| own == word);
        self.numbers.get(slot).copied().filter(|_| is_known)
    }

    /// Puts a code that is not there into its slot. Returns false when another code has it.
    fn place(&mut self, code: Code, number: u32) -> bool {
        let slot = slot_of(&code, &self.factors);
        let words = self.format.words();
        let Some(own) = self.codes.get_mut(slot * words..(slot + 1) * words) else {
            return false;
        };
        if own != &empty(slot)[..words] {
            return false;
        }
        own.copy_from_slice(&code[..words]);
        if let Some(own) = self.numbers.get_mut(slot) {
            *own = number;
        }
        true
    }

    /// Finds factors that give each known code a slot of its own.
    fn find_factors(&mut self) -> bool {
        (1..=TRIES).any(|seed| self.place_all(factors(seed)))
    }

    /// Empties the slots and puts the known codes into those of `factors`, as long as each has
    /// one of its own.
    fn place_all(&mut self, factors: Factors) -> bool {
        self.factors = factors;
        let words = self.format.words().max(1);
        for (slot, own) in self.codes.chunks_exact_mut(words).enumerate() {
            own.copy_from_slice(&empty(slot)[..words]);
        }
        for at in 0..self.known.len() {
            let (code, number) = self.known[at];
            if !self.place(code, number) {
                return false;
            }
        }
        true
    }
}

/// The slot of a code, below [`SLOTS`]. That of zeros is 0.
#[inline(always)]
fn slot_of<const W: usize>(code: &[u64; W], factors: &[u64; W]) -> usize {
    let mut product = 0u64;
    for at in 0..W {
        product = product.wrapping_add(code[at].wrapping_mul(factors[at]));
    }
    (product >> (u64::BITS - SLOT_BITS)) as usize
}

/// The code in the empty slot `slot`, whose own slot is another one.
fn empty(slot: usize) -> Code {
    [(slot == 0) as u64, 0]
}

/// The factors of a try. The first one gives the code 1 another slot than 0.
fn factors(seed: usize) -> Factors {
    let mix = |n: u64| {
        let n = (n ^ n >> 32).wrapping_mul(0xD6E8_FEB8_6659_FD93);
        n ^ n >> 32
    };
    let first = mix((2 * seed as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let second = mix((2 * seed as u64 + 2).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    [first | 1 << 63 | 1, second | 1]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::key_columns::{KeyPart, KeyShape};

    #[test]
    fn find_returns_false_after_turning_off() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let shape = KeyShape::new(
            &[KeyPart { ty: SqlType::LONG, is_null_equal: true }],
            &alloc,
        )
        .unwrap();
        let mut codes = KeyCodes::new(&alloc);
        let mut few = FewKeys::new(&alloc);

        // Learn enough distinct keys to exceed `MAX_CODES` and set `is_off = true`.
        let keys: Vec<i64> = (0..(MAX_CODES + 4) as i64).collect();
        let nums: Vec<u32> = (0..keys.len() as u32).collect();
        let desc = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: keys.as_ptr() as u64,
            data_size: (keys.len() * size_of::<i64>()) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        // SAFETY: `keys` outlives `codes.read`.
        assert!(unsafe { codes.read(&shape, &[desc], &[0], keys.len()) }.unwrap());
        few.learn(&codes, &nums).unwrap();
        assert!(!few.takes_codes());

        // Probing even previously learned keys must return `false` once `is_off` is set.
        let known_only = [0i64, 1, 2];
        let desc2 = ColumnDesc {
            data: known_only.as_ptr() as u64,
            data_size: std::mem::size_of_val(&known_only) as u64,
            ..desc
        };
        // SAFETY: `known_only` outlives `codes.read`.
        assert!(unsafe { codes.read(&shape, &[desc2], &[0], known_only.len()) }.unwrap());
        let mut out = [0u32; 3];
        assert!(!few.find(&codes, &mut out));
    }
}
