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

//! Times of two precisions.
//!
//! A TIMESTAMP counts microseconds or nanoseconds, and the two sides of a join may differ.
//! They compare in the finer unit. The bounds of a join are computed there too, where a
//! TOLERANCE or the frame of a window has its unit, and saturate: a time past the range of
//! a TIMESTAMP is the first or the last one there is.
//!
//! The rows of the right side keep the times they have. [`Clocks`] turns a bound into the
//! last time of the right side that is not after it, so that a search compares plain
//! values whatever the units.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::{tag, SqlType};

/// The NULL of a TIMESTAMP, which is before every time.
pub const NULL_TIME: i64 = i64::MIN;

const NANOS_PER_MICRO: i128 = 1_000;

/// The units of a left and a right side.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Clocks {
    /// Whether a side counts microseconds and the other one nanoseconds.
    is_left_coarse: bool,
    is_right_coarse: bool,
}

impl Clocks {
    /// Identity clock mapping when left and right use the same timestamp unit.
    pub const SAME: Self = Self { is_left_coarse: false, is_right_coarse: false };

    /// The clocks of two TIMESTAMP columns.
    pub fn new(left: SqlType, right: SqlType) -> KernelResult<Self> {
        for ty in [left, right] {
            if ty.tag() != tag::TIMESTAMP {
                return Err(KernelError::invalid(format!(
                    "a join by a time that is a {ty}"
                )));
            }
        }
        let [is_left_nano, is_right_nano] = [left, right].map(|ty| ty == SqlType::TIMESTAMP_NANO);
        Ok(Self {
            is_left_coarse: is_right_nano && !is_left_nano,
            is_right_coarse: is_left_nano && !is_right_nano,
        })
    }

    /// Whether both sides count the same time unit (no scaling or rounding).
    #[inline(always)]
    pub fn is_same(self) -> bool {
        !self.is_left_coarse && !self.is_right_coarse
    }

    /// Whether the left side is microseconds while the right side is nanoseconds.
    #[inline(always)]
    pub fn is_left_coarse(self) -> bool {
        self.is_left_coarse
    }

    /// Whether the right side is microseconds while the left side is nanoseconds.
    #[inline(always)]
    pub fn is_right_coarse(self) -> bool {
        self.is_right_coarse
    }

    /// Scales a non-NULL left-unit timestamp or bound into the finer unit in `i128` without
    /// overflow.
    #[inline(always)]
    pub fn scale_left(self, left: i128) -> i128 {
        if self.is_left_coarse {
            left * NANOS_PER_MICRO
        } else {
            left
        }
    }

    /// The smallest non-NULL right timestamp expressed in the finer unit.
    #[inline(always)]
    pub fn right_min_fine(self) -> i128 {
        let min = i64::MIN as i128 + 1;
        if self.is_right_coarse {
            min * NANOS_PER_MICRO
        } else {
            min
        }
    }

    /// Swaps left and right units.
    #[inline(always)]
    pub fn swap(self) -> Self {
        Self {
            is_left_coarse: self.is_right_coarse,
            is_right_coarse: self.is_left_coarse,
        }
    }

    /// A time of the left side in the finer unit, or `None` for [`NULL_TIME`].
    #[inline(always)]
    pub fn fine(self, left: i64) -> Option<i128> {
        if left == NULL_TIME {
            None
        } else {
            Some(self.scale_left(left as i128))
        }
    }

    /// A time of the right side in the finer unit, or `None` for [`NULL_TIME`].
    #[inline(always)]
    pub fn fine_right(self, right: i64) -> Option<i128> {
        self.swap().fine(right)
    }

    /// The last time of the right side that is not after `fine`, or [`NULL_TIME`] without one.
    #[inline(always)]
    pub fn through(self, fine: Option<i128>) -> i64 {
        match fine {
            None => NULL_TIME,
            Some(fine) => self.floor(fine),
        }
    }

    /// The last time of the right side that is before `fine`, or [`NULL_TIME`] without one.
    #[inline(always)]
    pub fn before(self, fine: Option<i128>) -> i64 {
        match fine {
            None => NULL_TIME,
            Some(fine) => self.floor(fine - 1),
        }
    }

    #[inline(always)]
    fn floor(self, fine: i128) -> i64 {
        let right = if self.is_right_coarse {
            fine.div_euclid(NANOS_PER_MICRO)
        } else {
            fine
        };
        right.clamp(NULL_TIME as i128, i64::MAX as i128) as i64
    }
}
