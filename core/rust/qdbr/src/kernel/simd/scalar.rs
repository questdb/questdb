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

use super::{shuffle_each, KeyRange, Simd, Words, CHUNK};
use crate::kernel::hash::hash_word;
use std::simd::{f64x8, i16x32, i32x16, i64x8, u8x16};

#[derive(Clone, Copy)]
pub struct Scalar;

impl Simd for Scalar {
    const REGISTER_BYTES: usize = 16 * 16;
    const HAS_FMA: bool = false;
    const COMPARES_WORDS: bool = false;
    const HAS_I64_ORDER: bool = false;
    const HAS_I32_ORDER: bool = false;
    const HAS_F64_ORDER: bool = false;
    const HAS_SHUFFLE: bool = false;
    const HAS_LONG_CONVERSIONS: bool = true;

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

    fn number_of_u64(self, line: &[u32; 16], word: u64) -> u32 {
        let half = |at: usize| line[at] as u64;
        let is_equal = |at: &usize| half(at * 2) | half(at * 2 + 1) << 32 == word;
        (0..5).find(is_equal).map_or(0, |at| line[10 + at])
    }

    fn number_of_u32(self, line: &[u32; 16], word: u32) -> u32 {
        let found = line[..7].iter().position(|&other| other == word);
        found.map_or(0, |at| line[8 + at])
    }

    fn number_of_pair(self, line: &[u32; 16], pair: [u64; 2]) -> u32 {
        let half = |at: usize| line[at] as u64;
        let word = |at: usize| half(at * 2) | half(at * 2 + 1) << 32;
        let found = (0..3).find(|at| [word(at * 2), word(at * 2 + 1)] == pair);
        found.map_or(0, |at| line[12 + at])
    }

    fn shuffle(self, table: u8x16, indexes: u8x16) -> u8x16 {
        shuffle_each(table, indexes)
    }

    fn add_pairs(self, sums: i32x16, values: i16x32) -> i32x16 {
        let mut sums = sums.to_array();
        for (lane, value) in values.to_array().into_iter().enumerate() {
            sums[lane / 2] += value as i32;
        }
        i32x16::from_array(sums)
    }

    #[cfg(feature = "batch-engine")]
    fn i64_to_f64(self, values: i64x8) -> f64x8 {
        f64x8::from_array(values.to_array().map(|v| v as f64))
    }

    #[cfg(feature = "batch-engine")]
    fn f64_to_i64_sat(self, values: f64x8) -> i64x8 {
        i64x8::from_array(values.to_array().map(|v| v as i64))
    }

    fn non_null_mask_f32_64(self, values: &[f32; 64]) -> u64 {
        let mut mask = 0u64;
        for (i, &v) in values.iter().enumerate() {
            mask |= (v.is_finite() as u64) << i;
        }
        mask
    }

    fn non_null_mask_f64_64(self, values: &[f64; 64]) -> u64 {
        let mut mask = 0u64;
        for (i, &v) in values.iter().enumerate() {
            mask |= (v.is_finite() as u64) << i;
        }
        mask
    }

    fn ne_mask_u64_64(self, values: &[u64; 64], null: u64) -> u64 {
        let mut mask = 0u64;
        for (i, &v) in values.iter().enumerate() {
            mask |= ((v != null) as u64) << i;
        }
        mask
    }

    fn ne_mask_u32_64(self, values: &[u32; 64], null: u32) -> u64 {
        let mut mask = 0u64;
        for (i, &v) in values.iter().enumerate() {
            mask |= ((v != null) as u64) << i;
        }
        mask
    }

    fn ne_mask_u16_64(self, values: &[u16; 64], null: u16) -> u64 {
        let mut mask = 0u64;
        for (i, &v) in values.iter().enumerate() {
            mask |= ((v != null) as u64) << i;
        }
        mask
    }

    fn ne_mask_u8_64(self, values: &[u8; 64], null: u8) -> u64 {
        let mut mask = 0u64;
        for (i, &v) in values.iter().enumerate() {
            mask |= ((v != null) as u64) << i;
        }
        mask
    }

    unsafe fn write_rows(self, rows: u64, first: u32, out: *mut u32) -> usize {
        let mut written = 0;
        for row in (0..u64::BITS).filter(|row| rows >> row & 1 != 0) {
            // SAFETY: `out` has room for a row of each bit.
            unsafe { out.add(written).write(first.wrapping_add(row)) };
            written += 1;
        }
        written
    }

    unsafe fn write_kept(self, rows: &[u32; 8], kept: u8, out: *mut u32) -> usize {
        let mut written = 0;
        for (lane, &row) in rows.iter().enumerate() {
            if kept >> lane & 1 != 0 {
                // SAFETY: `out` has room for each row.
                unsafe { out.add(written).write(row) };
                written += 1;
            }
        }
        written
    }
}
