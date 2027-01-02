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
//! Whether the keys of rows that a driver does not look up come again.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::simd::{dispatch, first_rows, Simd, SimdTask, Tier, CHUNK, WORD};
use std::simd::cmp::SimdPartialEq;
use std::simd::u64x8;

/// The most keys of a sample. That of as many keys as a table holds has at least half of them,
/// and strays from its share by the root of its number, 3 in 100.
const KEYS: usize = 1 << KEY_BITS;
const KEY_BITS: u32 = 10;
/// Maximum number of low zero bits used to select sampled hashes, leaving `KEY_BITS + 1`
/// bits immediately above them for the open-table slot index.
const MAX_ZEROS: u32 = u64::BITS - KEY_BITS - 1;
/// The rows of the sample from which on it tells something.
const MIN_ROWS: usize = 64;

/// The keys whose hashes end in the most zero bits, of those of many rows: a key is in the
/// sample with all its rows or with none. Sampling low bits keeps the sample independent of
/// `Partitioning`, which takes the top hash bits. Rows whose key comes again after thousands of
/// others, such as the readings of so many sensors in turn, look like rows with keys of their own
/// to a driver that watches fewer.
pub(super) struct Sample {
    /// An open table of the hashes, each with its lowest bit set, and of 0 for the free places.
    hashes: AcVec<u64>,
    /// The number of lower bits that are 0 in all hashes of the sample.
    zeros: u32,
    keys: usize,
    /// The number of keys in the sample of those that fill a table.
    most: usize,
    /// The rows with one of the keys, but for the first ones of each.
    repeats: usize,
    /// Sliding window checkpoints (rotated every `MIN_ROWS` sampled rows) for Lincoln-Petersen
    /// mark-recapture cardinality estimation on both uniform and cyclic key streams.
    prev_keys: usize,
    prev_repeats: usize,
    win_keys: usize,
    win_repeats: usize,
}

impl Renew for Sample {
    fn renew(&mut self, excess: &mut Excess) {
        self.hashes.renew(excess);
        (self.zeros, self.keys, self.most, self.repeats) = (0, 0, 0, 0);
        (
            self.prev_keys,
            self.prev_repeats,
            self.win_keys,
            self.win_repeats,
        ) = (0, 0, 0, 0);
    }
}

impl Sample {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            hashes: AcVec::new_in(allocator.clone()),
            zeros: 0,
            keys: 0,
            most: 0,
            repeats: 0,
            prev_keys: 0,
            prev_repeats: 0,
            win_keys: 0,
            win_repeats: 0,
        }
    }

    /// Begins a sample of rows, to tell whether a table of `most` keys would have all of theirs.
    pub fn begin(&mut self, most: usize) -> KernelResult<()> {
        let ratio = most.div_ceil(KEYS);
        self.zeros = if ratio <= 1 {
            0
        } else {
            (usize::BITS - (ratio - 1).leading_zeros()).min(MAX_ZEROS)
        };
        self.most = (most >> self.zeros).min(KEYS);
        (self.keys, self.repeats) = (0, 0);
        (
            self.prev_keys,
            self.prev_repeats,
            self.win_keys,
            self.win_repeats,
        ) = (0, 0, 0, 0);
        self.hashes.clear();
        // a batch does not end at the last key: the table never fills up
        self.hashes.resize(2 * KEYS, 0)?;
        Ok(())
    }

    /// Drops the sample, which takes no more rows.
    pub fn end(&mut self) {
        self.hashes.clear();
    }

    /// Takes `rows` rows by the hashes of their keys. A sample with more keys than a table holds
    /// ends.
    pub fn add(&mut self, tier: Tier, hashes: &[u64; CHUNK], rows: usize) {
        if self.hashes.is_empty() {
            return;
        }
        let sampled = dispatch(tier, Sampled { hashes, zeros: self.zeros });
        let mut first = 0;
        for (hashes, mut sampled) in hashes.as_chunks::<WORD>().0.iter().zip(sampled) {
            sampled &= first_rows(rows.saturating_sub(first));
            first += WORD;
            while sampled != 0 {
                self.add_sampled(hashes[sampled.trailing_zeros() as usize % WORD]);
                if self.hashes.is_empty() {
                    return;
                }
                sampled &= sampled - 1;
            }
        }
    }

    /// Like [`Sample::add`], skipping consecutive equal hashes so short runs of identical keys
    /// do not register as repeating keys.
    pub fn add_dedup_runs(&mut self, tier: Tier, hashes: &[u64; CHUNK], rows: usize) {
        if self.hashes.is_empty() {
            return;
        }
        let sampled = dispatch(tier, SampledDedup { hashes, zeros: self.zeros });
        let mut first = 0;
        for (hashes, mut sampled) in hashes.as_chunks::<WORD>().0.iter().zip(sampled) {
            sampled &= first_rows(rows.saturating_sub(first));
            first += WORD;
            while sampled != 0 {
                self.add_sampled(hashes[sampled.trailing_zeros() as usize % WORD]);
                if self.hashes.is_empty() {
                    return;
                }
                sampled &= sampled - 1;
            }
        }
    }

    fn add_sampled(&mut self, hash: u64) {
        let mut at = ((hash >> self.zeros) as usize) & (2 * KEYS - 1);
        let hash = hash | 1;
        while let Some(place) = self.hashes.get_mut(at & (2 * KEYS - 1)) {
            if *place == hash {
                self.repeats += 1;
                self.maybe_rotate_window();
                return;
            }
            if *place == 0 {
                *place = hash;
                self.keys += 1;
                if self.keys > self.most {
                    self.end();
                    return;
                }
                self.maybe_rotate_window();
                return;
            }
            at += 1;
        }
    }

    #[inline(always)]
    fn maybe_rotate_window(&mut self) {
        let rows = self.keys + self.repeats;
        let win_rows = self.win_keys + self.win_repeats;
        if rows.saturating_sub(win_rows) >= MIN_ROWS {
            self.prev_keys = self.win_keys;
            self.prev_repeats = self.win_repeats;
            self.win_keys = self.keys;
            self.win_repeats = self.repeats;
        }
    }

    /// Whether more than one row in four has the key of an earlier one, among no more keys than a
    /// table holds.
    pub fn finds_repeats(&self) -> bool {
        let rows = self.keys + self.repeats;
        !self.hashes.is_empty() && rows >= MIN_ROWS && self.repeats * 4 > rows
    }

    /// Estimates the total distinct keys represented by this active sample from recent-window
    /// Lincoln-Petersen mark-recapture (`k_mid * delta_rows / delta_repeats`), scaled by
    /// `1 << zeros`. Accurately estimates both uniform random streams (where `finds_repeats`
    /// fires with only ~half the keys seen) and cyclic streams (where late rows are ~100% hits).
    ///
    /// Returns `None` when the sample is inactive or has seen no repeats in the window yet.
    pub fn estimated_keys(&self) -> Option<usize> {
        if self.hashes.is_empty() || self.keys == 0 || self.repeats == 0 {
            return None;
        }
        let delta_keys = self.keys.saturating_sub(self.prev_keys);
        let delta_repeats = self.repeats.saturating_sub(self.prev_repeats);
        let delta_rows = delta_keys + delta_repeats;
        if delta_repeats == 0 || delta_rows == 0 {
            return None;
        }
        let k_mid = (self.prev_keys + self.keys) / 2;
        let sampled_est = ((k_mid as u128 * delta_rows as u128) / delta_repeats as u128)
            .min(usize::MAX as u128) as usize;
        let sampled_est = sampled_est.max(self.keys);
        let scale = 1usize.checked_shl(self.zeros).unwrap_or(usize::MAX);
        Some(sampled_est.saturating_mul(scale))
    }
}

/// The rows of a chunk whose hash has `zeros` lower bits of 0, as the bits of words.
struct Sampled<'a> {
    hashes: &'a [u64; CHUNK],
    zeros: u32,
}

impl SimdTask for Sampled<'_> {
    type Output = [u64; CHUNK / WORD];

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> Self::Output {
        debug_assert!(self.zeros <= MAX_ZEROS);
        let lower = u64x8::splat((1u64 << self.zeros) - 1);
        let mut sampled = [0; CHUNK / WORD];
        for (word, hashes) in sampled.iter_mut().zip(self.hashes.as_chunks::<WORD>().0) {
            for (at, hashes) in hashes.as_chunks().0.iter().enumerate() {
                let is_sampled = (u64x8::from_array(*hashes) & lower).simd_eq(u64x8::splat(0));
                *word |= is_sampled.to_bitmask() << (at * u64x8::LEN);
            }
        }
        sampled
    }
}

/// Like [`Sampled`], filtering out rows whose hash equals the previous row's hash in the chunk.
struct SampledDedup<'a> {
    hashes: &'a [u64; CHUNK],
    zeros: u32,
}

impl SimdTask for SampledDedup<'_> {
    type Output = [u64; CHUNK / WORD];

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> Self::Output {
        debug_assert!(self.zeros <= MAX_ZEROS);
        let lower = u64x8::splat((1u64 << self.zeros) - 1);
        let zero = u64x8::splat(0);
        let mut sampled = [0; CHUNK / WORD];
        for (word_idx, word) in sampled.iter_mut().enumerate() {
            let word_base = word_idx * WORD;
            for at in 0..(WORD / u64x8::LEN) {
                let place = word_base + at * u64x8::LEN;
                // SAFETY: `place + 8 <= CHUNK`, and `place > 0` has a valid predecessor at `place - 1`.
                let (own, before) = unsafe {
                    let own = (self.hashes.as_ptr().add(place) as *const u64x8).read_unaligned();
                    let before = if place == 0 {
                        own.rotate_elements_right::<1>()
                    } else {
                        (self.hashes.as_ptr().add(place - 1) as *const u64x8).read_unaligned()
                    };
                    (own, before)
                };
                let is_sampled = (own & lower).simd_eq(zero).to_bitmask();
                let is_new = own.simd_ne(before).to_bitmask() | (place == 0) as u64;
                *word |= (is_sampled & is_new) << (at * u64x8::LEN);
            }
        }
        sampled
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::hash::hash_word;
    use crate::kernel::simd::Isa;

    /// The rows after which a sample for a table of `most` keys finds that `keys` keys, which come
    /// one after the other again and again, repeat, or None after `rows` rows.
    fn finds(sample: &mut Sample, most: usize, keys: u64, rows: u64) -> Option<u64> {
        sample.begin(most).unwrap();
        // the hashes behind the rows are no rows
        const ROWS: usize = CHUNK - 9;
        for first in (0..rows).step_by(ROWS) {
            let key = |at: usize| (first + at as u64) % keys * 1_000;
            let hashes = std::array::from_fn(|at| if at < ROWS { hash_word(key(at)) } else { 1 });
            sample.add(Tier::detect(), &hashes, ROWS);
            if sample.finds_repeats() {
                return Some(first + ROWS as u64);
            }
        }
        None
    }

    /// Takes the rows with the keys of `keys`.
    fn add(sample: &mut Sample, keys: std::ops::Range<u64>) {
        let hashes: Vec<u64> = keys.map(hash_word).collect();
        for hashes in hashes.as_chunks().0 {
            sample.add(Tier::detect(), hashes, CHUNK);
        }
    }

    #[test]
    fn every_tier_samples_the_same_rows() {
        for zeros in [0, 1, 6, MAX_ZEROS] {
            let mut hashes: [u64; CHUNK] = std::array::from_fn(|at| hash_word(at as u64));
            let mask = (1u64 << zeros) - 1;
            hashes[7..12].copy_from_slice(&[0, mask, mask.wrapping_add(1), !mask, u64::MAX]);
            for &isa in Isa::ALL.iter().filter(|isa| isa.is_supported()) {
                let task = Sampled { hashes: &hashes, zeros };
                let sampled = dispatch(Tier::new(isa).unwrap(), task);
                for (at, hash) in hashes.iter().enumerate() {
                    let is_sampled = sampled[at / WORD] >> (at % WORD) & 1 == 1;
                    assert_eq!(is_sampled, (*hash & mask) == 0, "{isa:?} {zeros} {at}");
                }
            }
        }
    }

    #[test]
    fn finds_keys_that_come_again_if_a_table_holds_them() {
        let tas = TestAllocatorState::new();
        let mut sample = Sample::new(&tas.allocator());
        assert!(!sample.finds_repeats());
        for most in [500, 9_000, 1 << 14, 50_000, 1 << 16, 1 << 18] {
            for keys in [most / 100, most / 3, most * 3 / 4] {
                let found = finds(&mut sample, most, keys as u64, 4 * most as u64);
                // a third as many rows as keys after the first round, but for the error of a sample
                let found = found.expect("keys that repeat") as usize;
                let least = keys.max(MIN_ROWS * most.div_ceil(KEYS) / 2);
                assert!(
                    found > keys && found < 4 * least + 1_000,
                    "{found} rows of {keys} keys of {most}"
                );
            }
            let keys = most as u64 * 3 / 2;
            assert_eq!(finds(&mut sample, most, keys, 4 * keys), None);
            // keys that never come again
            assert_eq!(finds(&mut sample, most, u64::MAX, 4 * keys), None);
        }
    }

    /// Keys that come again among more of them than a table holds do not count.
    #[test]
    fn a_sample_of_too_many_keys_ends() {
        let tas = TestAllocatorState::new();
        let mut sample = Sample::new(&tas.allocator());
        for (keys, is_full) in [(200_000, true), (10_000, false)] {
            sample.begin(1 << 16).unwrap();
            add(&mut sample, 0..keys);
            add(&mut sample, 0..keys);
            assert_eq!(sample.finds_repeats(), !is_full);
        }
        sample.end();
        assert!(!sample.finds_repeats());
        sample.renew(&mut Excess::new(usize::MAX));
        assert_eq!(
            (sample.zeros, sample.keys, sample.most, sample.repeats),
            (0, 0, 0, 0)
        );
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn handles_extreme_most_prior_bits_and_stops_immediately_on_end() {
        let tas = TestAllocatorState::new();
        let mut sample = Sample::new(&tas.allocator());

        // 1. Extreme `most` values must not underflow/overflow shifts or exceed `KEYS`.
        for most in [0, 1, KEYS, usize::MAX / 2, 1usize << 63, usize::MAX] {
            sample.begin(most).unwrap();
            assert!(sample.zeros <= MAX_ZEROS, "most={most}");
            assert!(sample.most <= KEYS, "most={most}");
            let mut hashes = [0u64; CHUNK];
            for (i, h) in hashes.iter_mut().enumerate() {
                *h = (i as u64) << sample.zeros;
            }
            sample.add(Tier::detect(), &hashes, CHUNK);
        }

        // 2. Non-zero top bits (`prior_bits > 0` from upstream hash partitioning) must still sample.
        let top_prefix: u64 = 0xBEEF_0000_0000_0000;
        let top_mask: u64 = 0x0000_FFFF_FFFF_FFFF;
        let most = 1 << 16;
        let keys = (most / 3) as u64;
        sample.begin(most).unwrap();
        let mut found = false;
        for first in (0..4 * most as u64).step_by(CHUNK) {
            let hashes = std::array::from_fn(|at| {
                let h = hash_word((first + at as u64) % keys * 1_000);
                top_prefix | (h & top_mask)
            });
            sample.add(Tier::detect(), &hashes, CHUNK);
            if sample.finds_repeats() {
                found = true;
                break;
            }
        }
        assert!(
            found,
            "sampling with prior_bits=16 must still detect repeats"
        );

        // 3. `add` stops iterating immediately once `self.keys > self.most` ends the sample.
        sample.begin(4).unwrap();
        assert_eq!(sample.zeros, 0);
        assert_eq!(sample.most, 4);
        let hashes: [u64; CHUNK] = std::array::from_fn(|at| (at as u64 + 1) << 1);
        sample.add(Tier::detect(), &hashes, CHUNK);
        assert!(sample.hashes.is_empty());
        assert_eq!(sample.keys, 5);
        assert_eq!(sample.repeats, 0);

        sample.renew(&mut Excess::new(usize::MAX));
        assert_eq!(
            (sample.zeros, sample.keys, sample.most, sample.repeats),
            (0, 0, 0, 0)
        );
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn every_tier_samples_dedup_runs_identically_to_scalar_oracle() {
        let tas = TestAllocatorState::new();
        for zeros in [0, 1, 6, MAX_ZEROS] {
            let mask = (1u64 << zeros) - 1;
            let s0 = 0u64;
            let s1 = 1u64 << zeros;
            let s2 = 2u64 << zeros;
            let s3 = 3u64 << zeros;
            let ns = mask | 1; // unsampled when zeros > 0

            let mut hashes: [u64; CHUNK] = std::array::from_fn(|at| hash_word(at as u64));
            // 1. Place 0..8: hashes[0] == hashes[7] to catch wrap-around rotate_elements_right bug
            //    if bit 0 is not forced to `is_new = true`, plus a run crossing lane 7 -> lane 8.
            hashes[0] = s1;
            hashes[1] = s1;
            hashes[2] = ns;
            hashes[3] = ns;
            hashes[4] = s2;
            hashes[5] = s2;
            hashes[6] = s1;
            hashes[7] = s1;
            hashes[8] = s1; // continues run across 8-lane SIMD boundary
            hashes[9] = s0;
            // 2. Run crossing 64-lane WORD boundary (62..67) and 128-lane boundary (126..131).
            for h in &mut hashes[62..67] {
                *h = s2;
            }
            for h in &mut hashes[126..131] {
                *h = s3;
            }
            // 3. Edge bit patterns around `mask`.
            hashes[191..196].copy_from_slice(&[0, mask, mask.wrapping_add(1), !mask, u64::MAX]);
            hashes[196] = u64::MAX;

            for &isa in Isa::ALL.iter().filter(|isa| isa.is_supported()) {
                let tier = Tier::new(isa).unwrap();
                let sampled = dispatch(tier, SampledDedup { hashes: &hashes, zeros });
                for at in 0..CHUNK {
                    let got = (sampled[at / WORD] >> (at % WORD)) & 1 == 1;
                    let is_sampled = (hashes[at] & mask) == 0;
                    let is_new = at == 0 || hashes[at] != hashes[at - 1];
                    assert_eq!(
                        got,
                        is_sampled && is_new,
                        "SampledDedup mismatch isa={isa:?} zeros={zeros} at={at}"
                    );
                }
            }
        }

        // Verify `Sample::add_dedup_runs` with `rows < CHUNK` matches a plain scalar oracle across
        // all supported ISAs and ignores short consecutive runs while still catching real repeats.
        let mut hashes = [0u64; CHUNK];
        // 50 distinct keys each repeated in a run of 3 -> 150 rows; tail 150..256 holds duplicates
        // of key 0 that must be ignored because `rows == 150`.
        for g in 0..50usize {
            let h = hash_word(g as u64 + 1) & !1; // force sampled for zeros = 1
            hashes[g * 3] = h;
            hashes[g * 3 + 1] = h;
            hashes[g * 3 + 2] = h;
        }
        let h0 = hashes[0];
        for h in &mut hashes[150..CHUNK] {
            *h = h0;
        }
        for &isa in Isa::ALL.iter().filter(|isa| isa.is_supported()) {
            let tier = Tier::new(isa).unwrap();
            let mut sample = Sample::new(&tas.allocator());
            sample.begin(2_048).unwrap();
            assert_eq!(sample.zeros, 1);
            sample.add_dedup_runs(tier, &hashes, 150);
            assert_eq!(
                sample.keys, 50,
                "expected 50 deduplicated keys for isa={isa:?}"
            );
            assert_eq!(
                sample.repeats, 0,
                "consecutive runs and tail past `rows` must not count as repeats for isa={isa:?}"
            );
            assert!(!sample.finds_repeats());

            // Feeding the same non-consecutive keys again MUST count as repeats.
            sample.add_dedup_runs(tier, &hashes, 150);
            assert_eq!(sample.keys, 50);
            assert_eq!(sample.repeats, 50);
            assert!(sample.finds_repeats());
            sample.renew(&mut Excess::new(usize::MAX));
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn estimated_keys_recovers_uniform_cardinality_at_first_repeats() {
        let tas = TestAllocatorState::new();
        let mut sample = Sample::new(&tas.allocator());
        // Simulate uniform random keys from `true_keys = 80_000` with `most = 50_000`:
        // `finds_repeats()` fires early when only ~half the keys have appeared, yet
        // `estimated_keys()` must already report ~80,000 (> `most = 50_000`).
        let true_keys = 80_000u64;
        sample.begin(50_000).unwrap();
        let mut state = 0x1234_5678_9ABC_DEF0u64;
        let mut next_u64 = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut est_at_trigger = None;
        for _ in 0..4_000 {
            let hashes: [u64; CHUNK] = std::array::from_fn(|_| hash_word(next_u64() % true_keys));
            sample.add(Tier::detect(), &hashes, CHUNK);
            if sample.finds_repeats() {
                est_at_trigger = sample.estimated_keys();
                break;
            }
        }
        let est = est_at_trigger.expect("expected repeats to trigger");
        assert!(
            est > 55_000 && est < 120_000,
            "expected uniform estimate near {true_keys}, got {est}"
        );

        // Cyclic 20,000 keys with `most = 24_000` must NOT overestimate above `most`.
        sample.begin(24_000).unwrap();
        let mut cyclic_est = None;
        let mut row = 0u64;
        for _ in 0..1_000 {
            let hashes: [u64; CHUNK] = std::array::from_fn(|_| {
                let h = hash_word(row % 20_000);
                row += 1;
                h
            });
            sample.add(Tier::detect(), &hashes, CHUNK);
            if sample.finds_repeats() {
                cyclic_est = sample.estimated_keys();
                break;
            }
        }
        let cyclic = cyclic_est.expect("expected cyclic repeats to trigger");
        assert!(
            (15_000..=24_000).contains(&cyclic),
            "expected cyclic estimate near 20_000, got {cyclic}"
        );
        sample.renew(&mut Excess::new(usize::MAX));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
