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

//! The scalar oracle: the plainest code with the semantics of each
//! primitive. Tests run every kernel on it and on each SIMD tier and require
//! identical results; it never ships. Its slot scans are its own, not the
//! ones the tiers share.

use super::{shuffle_each, KeyRange, RowMask, SetBits, Simd, Words, CHUNK, TUPLE_PADDING};
use crate::kernel::hash::hash_word;
use std::simd::u8x16;

#[derive(Clone, Copy)]
pub struct Scalar;

impl Simd for Scalar {
    const U64_WINDOW: usize = 8;
    const U32_WINDOW: usize = 4;

    fn hash_words(self, words: &Words, hashes: &mut [u64; CHUNK], len: usize) {
        for (hash, &word) in hashes.iter_mut().zip(&words.0).take(len) {
            *hash = hash_word(word);
        }
    }

    fn fold_range(self, words: &Words, len: usize, sentinel: i64, range: &mut KeyRange) {
        for &word in &words.0[..len] {
            let key = word as i64;
            if key == sentinel {
                range.has_sentinel = true;
            } else {
                range.min = range.min.min(key);
                range.max = range.max.max(key);
            }
        }
    }

    fn first_u64(self, window: &[u8; TUPLE_PADDING], key: u64) -> usize {
        (window[..8] != key.to_le_bytes()) as usize
    }

    fn first_u32(self, window: &[u8; TUPLE_PADDING], key: u32) -> usize {
        (window[..4] != key.to_le_bytes()) as usize
    }

    fn contains_u64(self, tuples: &[u8], begin: usize, end: usize, key: u64) -> bool {
        tuples.get(begin * 8..end * 8).is_some_and(|range| {
            range
                .as_chunks::<8>()
                .0
                .iter()
                .any(|tuple| u64::from_le_bytes(*tuple) == key)
        })
    }

    fn contains_u32(self, tuples: &[u8], begin: usize, end: usize, key: u32) -> bool {
        tuples.get(begin * 4..end * 4).is_some_and(|range| {
            range
                .as_chunks::<4>()
                .0
                .iter()
                .any(|tuple| u32::from_le_bytes(*tuple) == key)
        })
    }

    fn find_u64(self, tuples: &[u8], begin: usize, end: usize, key: u64) -> usize {
        tuples
            .get(begin * 8..end * 8)
            .and_then(|range| {
                range
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .position(|tuple| u64::from_le_bytes(*tuple) == key)
            })
            .map_or(end, |i| begin + i)
    }

    fn find_u32(self, tuples: &[u8], begin: usize, end: usize, key: u32) -> usize {
        tuples
            .get(begin * 4..end * 4)
            .and_then(|range| {
                range
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .position(|tuple| u32::from_le_bytes(*tuple) == key)
            })
            .map_or(end, |i| begin + i)
    }

    fn shuffle(self, table: u8x16, indexes: u8x16) -> u8x16 {
        shuffle_each(table, indexes)
    }

    fn compress(self, mask: &RowMask, base: usize, out: &mut [i32], mut written: usize) -> usize {
        for row in SetBits::new(mask) {
            out[written] = (base + row) as i32;
            written += 1;
        }
        written
    }
}
