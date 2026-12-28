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

//! Spreads the bits of the values of a page over its rows, some of which are NULL.
//!
//! This is the expansion of Hacker's Delight, 7-5, for 8 words in the lanes of a vector:
//! once their first values are known, no word waits for another.
//!
//! It takes 0.08 ns per row on an Apple M4 Pro, whatever the NULLs, and word after word
//! 0.15. To open a gap for one NULL after the other takes 0.03 when one row in 100 is NULL,
//! 0.07 for one in 10 and 0.35 for one in 2. On x86, by the estimates of llvm-mca, a row
//! takes 0.94 instructions and 0.25 (Zen 3) to 0.33 (Haswell) cycles with AVX2, and 0.62
//! and 0.16 (Zen 4) to 0.23 (Ice Lake) with AVX-512. The PDEP of BMI2 would do with 0.2, but
//! takes hundreds of cycles on the CPUs before Zen 3 that run it in microcode.

use super::row_bits::RowBits;
use crate::kernel::expr::filter::word_at;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use std::simd::u64x8;

/// The words that spread at once.
const LANES: usize = u64x8::LEN;

/// Appends to `out` a bit for each of `rows` rows: the next one of `values` for a row that
/// `present` sets, and `has_null` for the others.
pub fn spread_values(
    tier: Tier,
    values: &[u64],
    present: &[u64],
    rows: usize,
    has_null: bool,
    out: &mut RowBits,
) {
    dispatch(tier, SpreadValues { values, present, rows, has_null, out });
}

struct SpreadValues<'a, 'b> {
    values: &'a [u64],
    present: &'a [u64],
    rows: usize,
    has_null: bool,
    out: &'a mut RowBits<'b>,
}

impl SimdTask for SpreadValues<'_, '_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _: S) {
        let Self { values, present, rows, has_null, out } = self;
        let nulls = u64x8::splat(if has_null { u64::MAX } else { 0 });
        let mut value = 0;
        let mut left = rows;
        for present in present.chunks(LANES) {
            let mut masks = [0; LANES];
            masks[..present.len()].copy_from_slice(present);
            let bits = masks.map(|mask| {
                let bits = word_at(values, value);
                value += mask.count_ones() as usize;
                bits
            });
            let masks = u64x8::from_array(masks);
            let words = spread(u64x8::from_array(bits), masks) | nulls & !masks;
            for &word in &words.to_array()[..present.len()] {
                let some = left.min(64);
                out.push(word, some);
                left -= some;
            }
        }
    }
}

/// Moves the lowest bits of each lane of `bits`, in order, to the bits that `mask` sets.
#[inline(always)]
fn spread(bits: u64x8, mask: u64x8) -> u64x8 {
    let shift = |words: u64x8, by: u64| words << u64x8::splat(by);
    let mut moves = [u64x8::splat(0); 6];
    let mut left = mask;
    // the bits with an odd number of zeros of the mask below them, then of pairs of
    // zeros, and so on
    let mut zeros = shift(!mask, 1);
    for (step, moved) in moves.iter_mut().enumerate() {
        let mut parity = zeros;
        for by in [1, 2, 4, 8, 16, 32] {
            parity ^= shift(parity, by);
        }
        *moved = parity & left;
        left = (left ^ *moved) | (*moved >> u64x8::splat(1 << step));
        zeros &= !parity;
    }
    let mut out = bits;
    for (step, moved) in moves.iter().enumerate().rev() {
        out ^= (out ^ shift(out, 1 << step)) & *moved;
    }
    out & mask
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_read::decoders::index_set::tests::{tiers, Rnd};

    #[test]
    fn gives_each_row_its_value_or_that_of_a_null() {
        let mut rnd = Rnd(11);
        for tier in tiers() {
            for rows in [1usize, 63, 64, 65, 511, 512, 513, 1_300] {
                // a NULL in so many rows, none and nothing else
                for nulls in [1, 2, 10, 200, usize::MAX] {
                    let mut values = vec![0; rows.div_ceil(64)];
                    values
                        .fill_with(|| (rnd.next(1 << 31) as u64) << 33 | rnd.next(1 << 31) as u64);
                    let mut present = vec![0u64; rows.div_ceil(64)];
                    for row in 0..rows {
                        let is_null = nulls != usize::MAX && rnd.next(nulls) == 0;
                        present[row / 64] |= (!is_null as u64) << (row % 64);
                    }
                    for has_null in [false, true] {
                        for before in [0, 5] {
                            let mut words = vec![0; (before + rows).div_ceil(64)];
                            let mut out = RowBits::new(&mut words, before);
                            spread_values(tier, &values, &present, rows, has_null, &mut out);
                            let mut value = 0;
                            for row in 0..rows {
                                let expected = if present[row / 64] >> (row % 64) & 1 == 0 {
                                    has_null
                                } else {
                                    value += 1;
                                    values[(value - 1) / 64] >> ((value - 1) % 64) & 1 != 0
                                };
                                let at = before + row;
                                assert_eq!(
                                    words[at / 64] >> (at % 64) & 1 != 0,
                                    expected,
                                    "{tier:?} rows={rows} nulls={nulls} has_null={has_null} \
                                     before={before} row={row}"
                                );
                            }
                            let bits = words.iter().map(|word| word.count_ones()).sum::<u32>();
                            assert!(bits as usize <= rows, "bits outside the rows");
                        }
                    }
                }
            }
        }
    }
}
