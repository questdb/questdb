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

//! `min(DOUBLE)`, against the comparisons that define it: a value that replaces the kept
//! one, and a deque of the rows of a sliding frame.

use super::places::windows;
use super::*;
use crate::kernel::expr::types::SqlType;
use crate::kernel::simd::Tier;
use crate::kernel::window::create::{create, Call, Family};

fn is_lower(value: f64, than: f64) -> bool {
    (value - than).abs() > 1e-10 && value < than
}

/// What a frame keeps that takes `values` one by one.
fn kept(values: impl Iterator<Item = f64>) -> Option<f64> {
    values.fold(None, |kept, value| match kept {
        Some(kept) if !is_lower(value, kept) => Some(kept),
        _ => Some(value),
    })
}

/// The front of a deque that drops the entries from its end that a value is lower than.
fn front(values: impl Iterator<Item = f64>) -> Option<f64> {
    let mut deque: Vec<f64> = vec![];
    for value in values {
        while deque.last().is_some_and(|&last| is_lower(value, last)) {
            deque.pop();
        }
        deque.push(value);
    }
    deque.first().copied()
}

/// Values that differ by about the tolerance or by much more, that fall, rise or neither.
fn values(rng: &mut StdRng, len: usize) -> Vec<f64> {
    let step = [3e-11, 1e-10, 1.0][rng.random_range(0..3)];
    let range = [2, 10, 1000][rng.random_range(0..3)];
    let trend = rng.random_range(-1..=1) as f64 * step * 0.7;
    let value = |position| match rng.random_range(0..40) {
        0 => f64::NAN,
        1 => f64::INFINITY,
        2 => f64::NEG_INFINITY,
        3 => 0.0,
        4 => -0.0,
        _ => step * rng.random_range(-range..range) as f64 + trend * position as f64,
    };
    (0..len).map(value).collect()
}

#[test]
fn least_values() {
    let mut replaced = 0;
    windows(|rng, window| {
        let len = window.layout.len;
        let values = values(rng, len);
        let cells = window.layout.store(0, &values);
        let results = window.layout.cells::<f64>(2);
        let frame = match rng.random_range(0..4) {
            0 => Frame::RUNNING,
            1 => Frame::from_legacy(
                false,
                UNBOUNDED_PRECEDING,
                UNBOUNDED_FOLLOWING,
                rng.random(),
            )
            .unwrap(),
            _ => frame(rng),
        };
        let call = Call {
            family: Family::Min,
            args: &[SqlType::DOUBLE],
            result: SqlType::DOUBLE,
            frame,
            is_partitioned: true,
            is_ignoring_nulls: false,
            params: &[],
            position: 0,
        };
        let rows = window.rows(false);
        // SAFETY: each row has a value, a time and room for a result.
        let function = unsafe {
            create(
                call,
                &[cells],
                results,
                &rows,
                Tier::detect(),
                &window.allocator,
            )
        };
        run(&mut *function.unwrap(), &rows, rng);
        for (position, out) in window.layout.load::<f64>(2).into_iter().enumerate() {
            let rows = frame_rows(&window.layout, &window.times, frame, position);
            let finite = |rows: &[usize]| {
                let values = rows.iter().map(|&row| values[row]);
                values.filter(|value| value.is_finite()).collect::<Vec<_>>()
            };
            let expected = if frame.exclusion == crate::kernel::window::frame::Exclusion::CurrentRow
            {
                let (before, after) = rows.split_at(rows.partition_point(|&row| row < position));
                let after = kept(finite(after).into_iter().rev());
                kept(kept(finite(before).into_iter()).into_iter().chain(after))
            } else if frame.lo.is_unbounded_preceding() {
                kept(finite(&rows).into_iter())
            } else {
                front(finite(&rows).into_iter())
            };
            let least = finite(&rows).into_iter().reduce(f64::min);
            replaced += (expected != least) as usize;
            let expected = expected.unwrap_or(f64::NAN);
            assert!(
                out.to_bits() == expected.to_bits() || out.is_nan() && expected.is_nan(),
                "{out} is not {expected} at {position} of {frame:?}"
            );
        }
    });
    // the values are such that the tolerance matters
    assert!(replaced > 1000, "{replaced}");
}
