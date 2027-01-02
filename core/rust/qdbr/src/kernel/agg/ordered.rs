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

//! `is_ordered`: whether the values of a group never decrease.

use crate::kernel::agg::fold::{Fold, RUN};
use crate::kernel::agg::types::{numbers, Bool, Ipv4};
use crate::kernel::expr::vector::Value;
use crate::kernel::simd::Simd;
use std::marker::PhantomData;
use std::simd::cmp::SimdPartialOrd;
use std::simd::{Mask, Simd as StdSimd};

/// A value of `is_ordered`, by the number it compares as.
pub trait Ordinal: Value + Send + Sync {
    fn ordinal(self) -> i64;

    /// Whether any adjacent pair in `values` strictly decreases (`values[i] > values[i + 1]`).
    fn has_descent<S: Simd>(simd: S, values: &[Self]) -> bool;
}

/// NULL is the smallest value.
impl Ordinal for i64 {
    #[inline(always)]
    fn ordinal(self) -> i64 {
        self
    }

    #[inline(always)]
    fn has_descent<S: Simd>(_simd: S, values: &[Self]) -> bool {
        let len = values.len();
        if len <= 1 {
            return false;
        }
        let ptr = values.as_ptr();
        if !S::HAS_I64_ORDER {
            let mut prev = values[0];
            for &curr in &values[1..] {
                if curr < prev {
                    return true;
                }
                prev = curr;
            }
            return false;
        }
        let pairs = len - 1;
        let mut i = 0usize;
        while i < pairs {
            let end = (i + RUN).min(pairs);
            let mut bad = Mask::<i64, 8>::splat(false);
            while i + 8 <= end {
                // SAFETY: `i + 8 <= pairs = len - 1`, so offsets `i..i + 9` lie within `values`.
                let a = unsafe { ptr.add(i).cast::<StdSimd<i64, 8>>().read_unaligned() };
                let b = unsafe { ptr.add(i + 1).cast::<StdSimd<i64, 8>>().read_unaligned() };
                bad |= a.simd_gt(b);
                i += 8;
            }
            if bad.any() {
                return true;
            }
            while i < end {
                // SAFETY: `i < pairs = len - 1`.
                let a = unsafe { *ptr.add(i) };
                let b = unsafe { *ptr.add(i + 1) };
                if a > b {
                    return true;
                }
                i += 1;
            }
        }
        false
    }
}

impl Ordinal for Ipv4 {
    #[inline(always)]
    fn ordinal(self) -> i64 {
        self.0 as i64
    }

    #[inline(always)]
    fn has_descent<S: Simd>(_simd: S, values: &[Self]) -> bool {
        let raw = numbers(values);
        let len = raw.len();
        if len <= 1 {
            return false;
        }
        let ptr = raw.as_ptr();
        let pairs = len - 1;
        let mut i = 0usize;
        while i < pairs {
            let end = (i + RUN).min(pairs);
            let mut bad = Mask::<i32, 16>::splat(false);
            while i + 16 <= end {
                // SAFETY: `i + 16 <= pairs = len - 1`, so offsets `i..i + 17` lie within `raw`.
                let a = unsafe { ptr.add(i).cast::<StdSimd<u32, 16>>().read_unaligned() };
                let b = unsafe { ptr.add(i + 1).cast::<StdSimd<u32, 16>>().read_unaligned() };
                bad |= a.simd_gt(b);
                i += 16;
            }
            if bad.any() {
                return true;
            }
            while i < end {
                // SAFETY: `i < pairs = len - 1`.
                let a = unsafe { *ptr.add(i) };
                let b = unsafe { *ptr.add(i + 1) };
                if a > b {
                    return true;
                }
                i += 1;
            }
        }
        false
    }
}

/// `is_ordered`, over the rows of a group in their order. A group without rows is
/// ordered.
///
/// The rows of a merged state come after those of the state it merges into: whether
/// rows that interleave are in order shows only when they meet.
#[derive(Copy, Clone, Default)]
pub struct IsOrdered<T>(PhantomData<T>);

#[derive(Copy, Clone, PartialEq)]
#[repr(u8)]
enum Order {
    Broken,
    /// Of a group without rows.
    Open,
    Kept,
}

/// The order of a group, and its first and last value while the order is kept. The rows of
/// a group whose order is broken read no more than that.
#[derive(Copy, Clone)]
#[repr(C, packed)]
pub struct Ends {
    order: Order,
    last: i64,
    first: i64,
}

const BROKEN: Ends = Ends { order: Order::Broken, last: 0, first: 0 };

impl<T: Ordinal> Fold for IsOrdered<T> {
    type State = Ends;
    type Row = T;
    type Out = Bool;

    const HAS_RUNS: bool = true;
    const IS_LIGHT: bool = true;

    fn empty(self) -> Ends {
        Ends { order: Order::Open, ..BROKEN }
    }

    #[inline(always)]
    fn add(self, state: Ends, value: T) -> Ends {
        let value = value.ordinal();
        match state.order {
            Order::Broken => state,
            Order::Open => Ends { order: Order::Kept, last: value, first: value },
            Order::Kept if value < state.last => BROKEN,
            Order::Kept => Ends { last: value, ..state },
        }
    }

    #[inline(always)]
    fn add_run<S: Simd>(self, simd: S, state: Ends, values: &[T]) -> Ends {
        let (Some(&first), Some(&last)) = (values.first(), values.last()) else {
            return state;
        };
        if state.order == Order::Broken || T::has_descent(simd, values) {
            return BROKEN;
        }
        let run = Ends {
            order: Order::Kept,
            last: last.ordinal(),
            first: first.ordinal(),
        };
        self.merge(state, run)
    }

    #[inline(always)]
    fn merge(self, into: Ends, from: Ends) -> Ends {
        match (into.order, from.order) {
            (_, Order::Open) => into,
            (Order::Open, _) => from,
            (Order::Kept, Order::Kept) if from.first >= into.last => {
                Ends { last: from.last, ..into }
            }
            _ => BROKEN,
        }
    }

    #[inline(always)]
    fn finish(self, state: Ends) -> Bool {
        Bool((state.order != Order::Broken) as u8)
    }

    #[inline(always)]
    fn reads(self, state: Ends) -> bool {
        state.order != Order::Broken
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::kernel::simd::{dispatch, Isa, SimdTask, Tier};

    struct CheckDescent<'a, T>(&'a [T]);

    impl<T: Ordinal> SimdTask for CheckDescent<'_, T> {
        type Output = bool;
        #[inline(always)]
        fn run<S: Simd>(self, simd: S) -> bool {
            T::has_descent(simd, self.0)
        }
    }

    #[test]
    fn has_descent_simd_matches_scalar_all_tiers() {
        for &len in &[0usize, 1, 2, 7, 8, 9, 15, 16, 17, 63, 64, 65, 256, 260] {
            let asc_i64: Vec<i64> = (0..len)
                .map(|i| {
                    if i == 0 {
                        i64::MIN
                    } else {
                        (i as i64) * 3 - 50
                    }
                })
                .collect();
            let asc_ip: Vec<Ipv4> = (0..len)
                .map(|i| {
                    Ipv4(if i + 1 == len && len > 2 {
                        u32::MAX
                    } else {
                        (i as u32) * 10
                    })
                })
                .collect();
            for &isa in Isa::ALL {
                let Ok(tier) = Tier::new(isa) else {
                    continue;
                };
                assert!(
                    !dispatch(tier, CheckDescent(&asc_i64)),
                    "i64 asc isa={isa:?} len={len}"
                );
                assert!(
                    !dispatch(tier, CheckDescent(&asc_ip)),
                    "ipv4 asc isa={isa:?} len={len}"
                );
                if len >= 2 {
                    for &dip in &[1usize, len / 2, len - 1] {
                        let mut bad_i64 = asc_i64.clone();
                        bad_i64[dip] = bad_i64[dip - 1].saturating_sub(1);
                        if bad_i64[dip] < bad_i64[dip - 1] {
                            assert!(
                                dispatch(tier, CheckDescent(&bad_i64)),
                                "i64 dip={dip} isa={isa:?} len={len}"
                            );
                        }
                        let mut bad_ip = asc_ip.clone();
                        if bad_ip[dip - 1].0 > 0 {
                            bad_ip[dip] = Ipv4(bad_ip[dip - 1].0 - 1);
                            assert!(
                                dispatch(tier, CheckDescent(&bad_ip)),
                                "ipv4 dip={dip} isa={isa:?} len={len}"
                            );
                        }
                    }
                }
            }
        }
    }
}
