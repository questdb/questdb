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

//! `sparkline`: the values of a group as a VARCHAR of bars, in the order of their rows.

use crate::kernel::agg::fail_cell;
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::lists::{List, Listed, Sorter};
use crate::kernel::agg::sequence::Number;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::ops::text::format::float;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::{Utf8, View};

/// The bars: the characters U+2581 to U+2588, which differ in their last byte.
const BARS: u8 = 8;
const BAR_SIZE: usize = 3;
const FIRST_BAR: [u8; BAR_SIZE] = [0xE2, 0x96, 0x81];

/// The arguments of a call besides its values.
#[derive(Copy, Clone)]
pub struct Sparkline {
    /// The values of the lowest and of the highest bar, NaN for those of the group.
    pub min: f64,
    pub max: f64,
    /// The bars of a result, at most.
    pub width: Option<i32>,
    /// Where errors point at in the query.
    pub position: i32,
    pub width_position: i32,
    /// The values that a group may have.
    pub max_values: usize,
}

impl Listed for Sparkline {
    type Entry = Number;
    const CAN_FAIL: bool = true;

    #[inline(always)]
    fn entries<'a>(
        args: &'a [Vector],
        sel: Sel,
    ) -> KernelResult<impl Fn(usize) -> (Number, bool) + 'a> {
        let numbers = Number::columns(args, sel)?;
        Ok(
            #[inline(always)]
            move |row| {
                let number = numbers(row);
                (number, !number.value.is_nan())
            },
        )
    }

    #[inline(always)]
    fn check(&self, len: usize) -> KernelResult<()> {
        if len > self.max_values {
            return Err(KernelError::query(format!(
                "sparkline() result exceeds max size of {} bytes",
                self.max_values * BAR_SIZE
            )));
        }
        Ok(())
    }

    fn finish(
        &self,
        lists: impl ExactSizeIterator<Item = List<Number>>,
        out: &mut OwnedVector,
        heap: &Heap,
        errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let mut sorter = Sorter::new(heap);
        let failure = self.failure();
        let (views, arena) = out.views(lists.len())?;
        for (row, (mut list, view)) in lists.zip(views).enumerate() {
            *view = View::NULL;
            if list.is_empty() {
                continue;
            }
            if let Some((position, message)) = &failure {
                fail_cell(errors, row, *position, message)?;
                continue;
            }
            sorter.sort(list.values_mut())?;
            let numbers = list.values();
            let bars = match self.width {
                Some(width) => numbers.len().min(width as usize),
                None => numbers.len(),
            };
            let text = arena.reserve(bars * BAR_SIZE, 1)?;
            self.render(numbers, text);
            *view = View::text::<Utf8>(arena.commit(bars * BAR_SIZE)?, false)?;
        }
        Ok(())
    }
}

impl Sparkline {
    /// Why no group with values has a result, if that is so.
    fn failure(&self) -> Option<(i32, String)> {
        if self.min > self.max {
            let text = |value: f64| {
                let text = float(value, value.is_sign_negative());
                String::from_utf8_lossy(text.as_bytes()).into_owned()
            };
            let message = format!(
                "sparkline() min must not exceed max [min={}, max={}]",
                text(self.min),
                text(self.max)
            );
            return Some((self.position, message));
        }
        let message = "width must be a positive integer".to_string();
        self.width
            .filter(|&width| width < 1)
            .map(|_| (self.width_position, message))
    }

    /// Writes as many bars as `text` has room for: one per value, or one per bucket of
    /// neighbours for their mean.
    fn render(&self, numbers: &[Number], text: &mut [u8]) {
        let values = || numbers.iter().map(|number| number.value);
        let first = numbers.first().map_or(f64::NAN, |number| number.value);
        let mut bounds = (self.min, self.max);
        if self.min.is_nan() {
            bounds.0 = values().fold(first, |min, value| if value < min { value } else { min });
        }
        if self.max.is_nan() {
            bounds.1 = values().fold(first, |max, value| if value > max { value } else { max });
        }
        let bars = text.as_chunks_mut::<BAR_SIZE>().0;
        let count = bars.len();
        if count == numbers.len() {
            for (bar, value) in bars.iter_mut().zip(values()) {
                *bar = bar_of(value, bounds);
            }
            return;
        }
        let size = numbers.len() as f64 / count as f64;
        for (index, bar) in bars.iter_mut().enumerate() {
            let (from, to) = (index as f64 * size, (index + 1) as f64 * size);
            let bucket = numbers.get(from as usize..to as usize).unwrap_or_default();
            let sum = bucket.iter().fold(0.0, |sum, number| sum + number.value);
            *bar = bar_of(sum / bucket.len() as f64, bounds);
        }
    }
}

/// The bar of `value` between the bounds. As in Java, one that is no number has the
/// lowest.
fn bar_of(value: f64, (min, max): (f64, f64)) -> [u8; BAR_SIZE] {
    let range = max - min;
    let last = BARS - 1;
    let level = if range == 0.0 {
        last
    } else {
        // `Math.min` and `Math.max`: a NaN makes a NaN
        let top = min + range;
        let clamped = if top.is_nan() || value.is_nan() {
            f64::NAN
        } else {
            min.max(top.min(value))
        };
        // a cast makes 0 of NaN
        (((clamped - min) / range * last as f64) as u8).min(last)
    };
    let [first, second, third] = FIRST_BAR;
    [first, second, third + level]
}
