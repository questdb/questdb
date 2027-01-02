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

//! SIMD reductions of numbers of several 64-bit words: DECIMAL128, DECIMAL256 and LONG256.
//!
//! A sum adds the words of all numbers in place, each lane as 128 bits, and carries only at
//! the end. An extreme first gathers the words of the same rank and compares as many numbers
//! at once. A number is NULL when all its words are, so any bits that a column holds count
//! as what they are.
//!
//! # Instructions on x86
//!
//! Estimates, not measurements: the instructions per row that `llvm-mca` reads from the main
//! loops, for AVX2 and AVX-512 after the least that the work takes with the loads folded into
//! it.
//!
//! ```text
//!                     SSE2       AVX2       AVX-512
//! sum(DECIMAL(38))    14.0     3.5  4.4     1.8  2.6
//! sum(DECIMAL(76))    30.4     7.5  9.4     3.8  5.1
//! sum(LONG256)        29.1     7.5  7.9     3.8  4.6
//! count(UUID)          6.9     1.5  1.9     1.0  1.2
//! count(LONG256)      15.5     3.5  3.9     2.3  2.6
//! max(DECIMAL(38))    10.0     2.8  3.1     1.3  1.6
//! min(DECIMAL(38))    12.0     3.5  3.6     1.6  2.1
//! max(DECIMAL(76))    25.0     7.3  8.0     3.3  4.0
//! min(DECIMAL(76))    29.0     9.5 10.0     4.1  5.0
//! ```
//!
//! What is above the least is the control of the loop, loads that two instructions need, and
//! on AVX-512 the sign bits that AVX2 has to turn over for a comparison. SSE2 compares lanes
//! of 64 bits in several instructions, so extremes there go row by row, in fewer than vectors
//! would take.

use crate::kernel::simd::Simd as IsaSimd;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Select, Simd, Swizzle};

/// The numbers of a step of a sum or a count.
const LANES: usize = 8;

type Words<const N: usize> = Simd<u64, N>;
type Counts<const N: usize> = Simd<i64, N>;

/// The highest bit of a word.
pub const SIGN: u64 = 1 << 63;

/// Steps over `N` numbers at a time. `filler`, which adds nothing, fills the last ones up.
///
/// One accumulator does: the numbers of a step take several registers, none of which waits
/// for another.
#[inline(always)]
fn reduce<A: Copy, const N: usize, const W: usize>(
    values: &[[u64; W]],
    filler: [u64; W],
    start: A,
    step: impl Fn(A, &[[u64; W]; N]) -> A,
) -> A {
    let (blocks, tail) = values.as_chunks::<N>();
    let mut all = start;
    for block in blocks {
        all = step(all, block);
    }
    if !tail.is_empty() {
        let mut last = [filler; N];
        for (last, &value) in last.iter_mut().zip(tail) {
            *last = value;
        }
        all = step(all, &last);
    }
    all
}

/// `N` numbers as `W` vectors, in the order of their words in memory.
#[inline(always)]
fn vectors<const N: usize, const W: usize>(numbers: &[[u64; W]; N]) -> [Words<N>; W] {
    // SAFETY: both types are `N` * `W` words.
    unsafe { (numbers as *const _ as *const [Words<N>; W]).read_unaligned() }
}

/// A vector that repeats `number`.
#[inline(always)]
fn repeated<const W: usize>(number: [u64; W]) -> Words<LANES> {
    Words::from_array(std::array::from_fn(|lane| number[lane % W]))
}

/// Minus one in the lane of each number that is `null`, in some order.
#[inline(always)]
fn are_null<const W: usize>(numbers: [Words<LANES>; W], null: Words<LANES>) -> Counts<LANES> {
    let is_same = numbers.map(
        #[inline(always)]
        |words| words.simd_eq(null).to_simd(),
    );
    let both = |a: Counts<LANES>, b| -> Counts<LANES> {
        Zip::<false>::concat_swizzle(a, b) & Zip::<true>::concat_swizzle(a, b)
    };
    let first = both(is_same[0], is_same[1]);
    if W == 2 {
        return first;
    }
    let second = both(is_same[W - 2], is_same[W - 1]);
    Halves::<false>::concat_swizzle(first, second) & Halves::<true>::concat_swizzle(first, second)
}

/// The unsigned sums of the words of the same rank, once `flip` turned bits of them over,
/// and how many of the numbers are `null`.
#[inline(always)]
pub fn sum_words<const W: usize>(
    values: &[[u64; W]],
    null: [u64; W],
    flip: [u64; W],
) -> ([u128; W], usize) {
    let flip_words = repeated(flip);
    let null_words = repeated(null);
    let zero = Words::splat(0);
    // the sum modulo 2^64 and that of the high halves of the words, which leave no more
    // than 64 bits for that of the low halves
    let (all, high, nulls) = reduce(
        values,
        flip,
        (zero, zero, Counts::<LANES>::splat(0)),
        #[inline(always)]
        |sums, block: &[[u64; W]; LANES]| {
            let (mut all, mut high, nulls) = sums;
            let numbers = vectors(block);
            for words in numbers {
                let words = words ^ flip_words;
                all += words;
                high += words >> Words::splat(32);
            }
            (all, high, nulls - are_null(numbers, null_words))
        },
    );
    let mut sums = [0; W];
    for lane in 0..LANES {
        let low = all[lane].wrapping_sub(high[lane] << 32);
        sums[lane % W] += ((high[lane] as u128) << 32) + low as u128;
    }
    // a filler is no value, but it may be `null`
    let fillers = values.len().next_multiple_of(LANES) - values.len();
    let nulls = nulls.reduce_sum() as usize - if flip == null { fillers } else { 0 };
    (sums, nulls)
}

/// How many of `values` are `null`.
#[inline(always)]
pub fn count_numbers<const W: usize>(values: &[[u64; W]], null: [u64; W]) -> usize {
    let null_words = repeated(null);
    let nulls = reduce(
        values,
        null.map(|word| !word),
        Counts::<LANES>::splat(0),
        #[inline(always)]
        |nulls, block: &[[u64; W]; LANES]| nulls - are_null(vectors(block), null_words),
    );
    nulls.reduce_sum() as usize
}

/// Every second word of `a`, from the first one or for `IS_HIGH` the second, with those of
/// `b` in between. Like [`Halves`] it is one instruction per register of any tier.
struct Zip<const IS_HIGH: bool>;

impl<const N: usize, const IS_HIGH: bool> Swizzle<N> for Zip<IS_HIGH> {
    const INDEX: [usize; N] = {
        let mut index = [0; N];
        let mut lane = 0;
        while lane < N {
            index[lane] = lane / 2 * 2 + IS_HIGH as usize + lane % 2 * N;
            lane += 1;
        }
        index
    };
}

/// Every second pair of words of `a`, and then those of `b`.
struct Halves<const IS_HIGH: bool>;

impl<const N: usize, const IS_HIGH: bool> Swizzle<N> for Halves<IS_HIGH> {
    const INDEX: [usize; N] = {
        let mut index = [0; N];
        let mut lane = 0;
        while lane < N {
            index[lane] = lane / 2 * 4 + IS_HIGH as usize * 2 + lane % 2;
            lane += 1;
        }
        index
    };
}

/// The words of `N` numbers by rank.
#[inline(always)]
fn by_rank<const N: usize, const W: usize>(numbers: &[[u64; W]; N]) -> [Words<N>; W] {
    let vectors = vectors(numbers);
    let mut ranks = vectors;
    if W == 2 {
        ranks[0] = Zip::<false>::concat_swizzle(vectors[0], vectors[1]);
        ranks[1] = Zip::<true>::concat_swizzle(vectors[0], vectors[1]);
    } else {
        const { assert!(W == 2 || W == 4) };
        let a: Words<N> = Zip::<false>::concat_swizzle(vectors[0], vectors[1]);
        let b: Words<N> = Zip::<true>::concat_swizzle(vectors[0], vectors[1]);
        let c: Words<N> = Zip::<false>::concat_swizzle(vectors[2], vectors[3]);
        let d: Words<N> = Zip::<true>::concat_swizzle(vectors[2], vectors[3]);
        ranks[0] = Halves::<false>::concat_swizzle(a, c);
        ranks[1] = Halves::<false>::concat_swizzle(b, d);
        ranks[2] = Halves::<true>::concat_swizzle(a, c);
        ranks[3] = Halves::<true>::concat_swizzle(b, d);
    }
    ranks
}

/// The largest number for `IS_MAX`, or the smallest, of decimals, signed numbers with the
/// highest word first. NULL is the smallest number there is, and the result without others.
#[inline(always)]
pub fn extreme_number<S: IsaSimd, const IS_MAX: bool, const W: usize>(
    _simd: S,
    values: &[[u64; W]],
    null: [u64; W],
) -> [u64; W] {
    // the best numbers so far, those of the step and their comparisons stay in registers
    if 8 * 3 * size_of::<[u64; W]>() <= S::REGISTER_BYTES {
        extreme_of::<8, IS_MAX, W>(values, null)
    } else {
        extreme_of::<4, IS_MAX, W>(values, null)
    }
}

/// [`extreme_number`], `N` numbers at a time.
#[inline(always)]
fn extreme_of<const N: usize, const IS_MAX: bool, const W: usize>(
    values: &[[u64; W]],
    null: [u64; W],
) -> [u64; W] {
    let best = reduce(
        values,
        null,
        keys::<N, IS_MAX, W>(null.map(Words::splat)),
        #[inline(always)]
        |best, block| better::<N, IS_MAX, W>(best, keys::<N, IS_MAX, W>(by_rank(block))),
    );
    let mut lanes = [null.map(|word| word as i64); N];
    for (lane, number) in lanes.iter_mut().enumerate() {
        *number = best.map(|rank| rank[lane]);
    }
    let number = match IS_MAX {
        true => lanes.into_iter().max(),
        false => lanes.into_iter().min(),
    };
    let mut number = number.map_or(null, |number| number.map(|word| word as u64));
    for word in number.iter_mut().skip(1) {
        *word ^= SIGN;
    }
    let mut carry = !IS_MAX;
    for word in number.iter_mut().rev() {
        (*word, carry) = word.overflowing_add(carry as u64);
    }
    number
}

/// Numbers, by rank, so that signed comparisons order their words, and NULL is worse than
/// any other.
#[inline(always)]
fn keys<const N: usize, const IS_MAX: bool, const W: usize>(
    mut ranks: [Words<N>; W],
) -> [Counts<N>; W] {
    if !IS_MAX {
        // one less, which makes NULL the largest number
        let mut borrows = Counts::splat(-1);
        for rank in ranks.iter_mut().rev() {
            let next = borrows & rank.simd_eq(Words::splat(0)).to_simd();
            *rank += borrows.cast();
            borrows = next;
        }
    }
    for rank in ranks.iter_mut().skip(1) {
        *rank ^= Words::splat(SIGN);
    }
    ranks.map(
        #[inline(always)]
        |rank| rank.cast(),
    )
}

/// The larger, or smaller, one of the numbers in each lane.
#[inline(always)]
fn better<const N: usize, const IS_MAX: bool, const W: usize>(
    a: [Counts<N>; W],
    b: [Counts<N>; W],
) -> [Counts<N>; W] {
    // the first words that differ decide. Selecting them takes fewer instructions than
    // joining the comparisons of all words
    let mut left = a[W - 1];
    let mut right = b[W - 1];
    for rank in (0..W - 1).rev() {
        let is_same = a[rank].simd_eq(b[rank]);
        left = is_same.select(left, a[rank]);
        right = is_same.select(right, b[rank]);
    }
    let is_right = match IS_MAX {
        true => right.simd_gt(left),
        false => left.simd_gt(right),
    };
    std::array::from_fn(
        #[inline(always)]
        |rank| is_right.select(b[rank], a[rank]),
    )
}
