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

//! The rows of a series of numbers at equal distances, as `long_sequence` and a
//! `generate_series` with a step of a fixed length return them.
//!
//! A driver writes the numbers of a batch into the cache, where the next step reads them,
//! so the bound is the width of the stores: a batch of 2,048 rows takes 256 rounds of 8
//! numbers, each an add and a store per register. By llvm-mca a round takes 1 cycle with
//! AVX-512 and 2 with AVX2 on Zen 4, and by the clock 2.0 cycles on an Apple M4.

use crate::kernel::simd::{dispatch, Tier};
use crate::kernel::sort::run::Loop;
use std::array;
use std::mem::MaybeUninit;
use std::simd::Simd;

/// The numbers a round of the loop writes.
const LANES: usize = 8;

/// Writes `first` to `out`, then each number `step` after the one before it, which may wrap.
fn fill(tier: Tier, first: i64, step: i64, out: &mut [MaybeUninit<i64>]) {
    let write = #[inline(always)]
    || {
        let mut numbers = Simd::from_array(array::from_fn::<_, LANES, _>(|at| {
            first.wrapping_add(step.wrapping_mul(at as i64))
        }));
        let round = Simd::splat(step.wrapping_mul(LANES as i64));
        let (rounds, rest) = out.as_chunks_mut::<LANES>();
        for out in rounds {
            *out = numbers.to_array().map(MaybeUninit::new);
            numbers += round;
        }
        for (out, number) in rest.iter_mut().zip(numbers.to_array()) {
            out.write(number);
        }
    };
    dispatch(tier, Loop(write));
}

#[cfg(feature = "jni-exports")]
mod ffi {
    use super::fill;
    use crate::kernel::boundary::{read, slice_at_mut};
    use crate::kernel::held::size;
    use crate::kernel::simd::Tier;
    use std::mem::MaybeUninit;

    /// Writes `rows` numbers to `out`, see [`fill`].
    #[no_mangle]
    extern "C" fn qdb_series_fill(
        first: i64,
        step: i64,
        rows: i64,
        out: *mut MaybeUninit<i64>,
    ) -> i64 {
        read("series", || {
            // SAFETY: Java passes the room for the rows in a buffer that it writes for no one else.
            let out = unsafe { slice_at_mut(out, size(rows, "rows")?, "the rows of a series") }?;
            fill(Tier::detect(), first, step, out);
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::fill;
    use crate::kernel::agg::tests::tiers;
    use std::mem::MaybeUninit;

    #[test]
    fn each_number_is_a_step_after_the_one_before() {
        let series = [
            (1, 1),
            (0, 0),
            (-5, 3),
            (7, -4),
            (i64::MAX - 20, 1),
            (i64::MIN, i64::MAX),
            (3, i64::MIN),
        ];
        for tier in tiers() {
            for (first, step) in series {
                for rows in [0, 1, 7, 8, 9, 16, 100, 2048] {
                    let mut out = vec![MaybeUninit::new(-1); rows + 1];
                    fill(tier, first, step, &mut out[..rows]);
                    // SAFETY: every number was written above.
                    let out: Vec<i64> =
                        out.iter().map(|out| unsafe { out.assume_init() }).collect();
                    let mut next = first;
                    for (at, &number) in out[..rows].iter().enumerate() {
                        assert_eq!(number, next, "number {at} of {rows} from {first} by {step}");
                        next = next.wrapping_add(step);
                    }
                    assert_eq!(out[rows], -1, "a number past {rows}");
                }
            }
        }
    }
}
