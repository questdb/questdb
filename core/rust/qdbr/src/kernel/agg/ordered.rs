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
use crate::kernel::agg::types::{Bool, Ipv4};
use crate::kernel::expr::vector::Value;
use crate::kernel::simd::Simd;
use std::marker::PhantomData;

/// A value of `is_ordered`, by the number it compares as.
pub trait Ordinal: Value + Send + Sync {
    fn ordinal(self) -> i64;
}

/// NULL is the smallest value.
impl Ordinal for i64 {
    #[inline(always)]
    fn ordinal(self) -> i64 {
        self
    }
}

impl Ordinal for Ipv4 {
    #[inline(always)]
    fn ordinal(self) -> i64 {
        self.0 as i64
    }
}

/// Whether one of `values` is smaller than the one before it.
#[inline(always)]
fn has_descent<T: Ordinal>(values: &[T]) -> bool {
    for lo in (0..values.len()).step_by(RUN) {
        let run = values.get(lo..).unwrap_or_default();
        let next = run.get(1..).unwrap_or_default();
        let mut is_found = false;
        for (a, b) in run.iter().zip(next).take(RUN) {
            is_found |= b.ordinal() < a.ordinal();
        }
        if is_found {
            return true;
        }
    }
    false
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
    fn add_run<S: Simd>(self, _simd: S, state: Ends, values: &[T]) -> Ends {
        let (Some(&first), Some(&last)) = (values.first(), values.last()) else {
            return state;
        };
        if state.order == Order::Broken || has_descent(values) {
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
