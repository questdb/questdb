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

//! Moves values that a decoder wrote one after the other to the rows that have one.
//!
//! A decoder writes a slice of values for a fraction of what it costs to start one. Where a few rows
//! without a NULL alternate with a few NULLs, a sink therefore decodes the values of all the rows at
//! once, to the end of the memory of the rows, and [`spread`] moves them forward from there.

use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::parquet_read::column_sink::SparseRows;
use std::mem::{size_of, transmute_copy};

/// The values that one step of a tier reads at most.
const STEP: usize = 8;

/// Whether a step of [`spread`] writes several rows of values of this type at once.
pub(crate) const fn can_spread<T>() -> bool {
    matches!(size_of::<T>(), 4 | 8 | 16)
}

/// Writes `rows` to `out`: each row that has a value takes the next of the values, which are the last
/// of the rows in memory, and the others are `null`.
///
/// # Safety
/// `out` is valid for as many rows, and those at its end hold the values.
pub(crate) unsafe fn spread<T: Copy>(out: *mut T, rows: &SparseRows<'_>, null: T) {
    // SAFETY: as many of the rows have no value.
    let mut values = unsafe { out.add(rows.len - rows.values) } as *const T;
    // up to the first byte whose bits are all of these rows
    let head = (rows.offset.wrapping_neg() % 8).min(rows.len);
    for row in 0..head {
        // SAFETY: forwarded to the caller.
        values = unsafe { spread_row(out, rows, row, values, null) };
    }
    let bytes = &rows.bits[(rows.offset + head) / 8..(rows.offset + rows.len) / 8];
    if can_spread::<T>() {
        // SAFETY: the rows of the whole bytes follow the head, and the values end with the rows.
        unsafe {
            let task = SpreadBytes {
                out: out.add(head),
                bytes,
                values,
                end: out.add(rows.len),
                null,
            };
            values = dispatch(Tier::detect(), task);
        }
    } else {
        for row in head..head + 8 * bytes.len() {
            // SAFETY: forwarded to the caller.
            values = unsafe { spread_row(out, rows, row, values, null) };
        }
    }
    for row in head + 8 * bytes.len()..rows.len {
        // SAFETY: forwarded to the caller.
        values = unsafe { spread_row(out, rows, row, values, null) };
    }
}

/// Writes one of the rows of [`spread`] and returns the value for the next one.
///
/// # Safety
/// As for [`spread`]; `values` is the value of the first row from `row` on that has one.
#[inline(always)]
unsafe fn spread_row<T: Copy>(
    out: *mut T,
    rows: &SparseRows<'_>,
    row: usize,
    values: *const T,
    null: T,
) -> *const T {
    let bit = rows.offset + row;
    let is_set = rows.bits[bit / 8] >> (bit % 8) & 1 != 0;
    // SAFETY: a value is left when the row has one, and lies at the row or behind it.
    unsafe {
        *out.add(row) = if is_set { *values } else { null };
        values.add(is_set as usize)
    }
}

/// [`spread`] for the rows of whole bytes. Returns the values left.
struct SpreadBytes<'a, T> {
    out: *mut T,
    bytes: &'a [u8],
    values: *const T,
    end: *const T,
    null: T,
}

impl<T: Copy> SpreadBytes<'_, T> {
    /// Writes 8 rows.
    ///
    /// # Safety
    /// [`STEP`] values are readable at `values`, and `out` is valid for as many rows.
    #[inline(always)]
    unsafe fn step<S: Simd>(simd: S, out: *mut T, mask: u8, values: *const T, null: T) -> *const T {
        // SAFETY: a value has the size of what `null` is copied as; the rest is forwarded to the caller.
        unsafe {
            match size_of::<T>() {
                4 => {
                    let null = transmute_copy(&null);
                    simd.expand_u32(values.cast(), mask, null, out.cast())
                        .cast()
                }
                8 => {
                    let null = [transmute_copy(&null); 2];
                    simd.expand_u64(values.cast(), mask, null, out.cast())
                        .cast()
                }
                // two words a value
                16 => {
                    let null = transmute_copy(&null);
                    let (low, high) = (TWICE[mask as usize % 16], TWICE[mask as usize / 16]);
                    let values = simd.expand_u64(values.cast(), low, null, out.cast());
                    simd.expand_u64(values, high, null, out.add(4).cast())
                        .cast()
                }
                _ => unreachable!("no lanes of this size"),
            }
        }
    }
}

/// Each bit of a mask of 4 as two bits.
static TWICE: [u8; 16] = {
    let mut table = [0; 16];
    let mut mask = 0;
    while mask < 16 {
        let mut bit = 0;
        while bit < 4 {
            table[mask] |= ((mask as u8 >> bit & 1) * 3) << (2 * bit);
            bit += 1;
        }
        mask += 1;
    }
    table
};

impl<T: Copy> SimdTask for SpreadBytes<'_, T> {
    type Output = *const T;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> *const T {
        let Self { mut out, bytes, mut values, end, null } = self;
        // SAFETY: the values end at `end`, and `values` is not behind it.
        let left = |values: *const T| unsafe { end.offset_from(values) } as usize;
        let (words, _) = bytes.as_chunks::<8>();
        let mut read = 0;
        for word in words {
            if left(values) < 64 {
                break;
            }
            for &mask in word {
                // SAFETY: the rows take no more than the 64 values left, and each step reads those
                // of 8 rows.
                unsafe {
                    values = Self::step(simd, out, mask, values, null);
                    out = out.add(8);
                }
            }
            read += 8;
        }
        let mut bytes = bytes[read..].iter();
        while left(values) >= STEP {
            let Some(&mask) = bytes.next() else {
                return values;
            };
            // SAFETY: as checked.
            unsafe {
                values = Self::step(simd, out, mask, values, null);
                out = out.add(8);
            }
        }
        if bytes.len() == 0 {
            return values;
        }
        // a step may read past the last value: the rest of them move to where it can
        let mut rest = [null; 2 * STEP];
        // SAFETY: a byte is left, so there are `STEP` rows, and their memory is the last before `end`.
        // Fewer values than that are left, the last of these.
        let first = unsafe {
            std::ptr::copy_nonoverlapping(end.sub(STEP), rest.as_mut_ptr(), STEP);
            rest.as_ptr().add(STEP - left(values))
        };
        let mut next = first;
        for &mask in bytes {
            // SAFETY: the values left end `STEP` before the end of `rest`.
            unsafe {
                next = Self::step(simd, out, mask, next, null);
                out = out.add(8);
            }
        }
        // SAFETY: as many values are taken of those left.
        unsafe { values.add(next.offset_from(first) as usize) }
    }
}

#[cfg(all(test, feature = "batch-engine"))]
mod tests {
    use super::*;
    #[cfg(unix)]
    use crate::kernel::key_rows::tests::Guarded;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::fmt::Debug;

    fn check<T: Copy + PartialEq + Debug>(rng: &mut StdRng, value: impl Fn(usize) -> T, null: T) {
        #[cfg(unix)]
        let memory = Guarded::new();
        // no more than a page holds
        let most = 400.min(4096 / size_of::<T>());
        for _ in 0..400 {
            let (offset, len) = (rng.random_range(0..20), rng.random_range(0..most));
            let percent = [0, 1, 20, 50, 95, 100][rng.random_range(0..6)];
            let is_set: Vec<bool> = (0..offset + len)
                .map(|_| rng.random_range(0..100) < percent)
                .collect();
            let bits: Vec<u8> = is_set
                .chunks(8)
                .map(|bits| (0..bits.len()).fold(0, |byte, i| byte | (bits[i] as u8) << i))
                .collect();
            let mut next = 0;
            let expected: Vec<T> = is_set[offset..]
                .iter()
                .map(|&is_set| {
                    next += is_set as usize;
                    if is_set {
                        value(next - 1)
                    } else {
                        null
                    }
                })
                .collect();
            let rows = SparseRows { bits: &bits, offset, len, values: next };
            let mut out: Vec<T> = vec![null; len - next];
            out.extend((0..next).map(&value));
            // a read behind the rows ends the process
            #[cfg(unix)]
            let out = memory.last(&out);
            #[cfg(not(unix))]
            let out = out.as_mut_ptr();
            // SAFETY: `out` holds the rows and ends with the values.
            let spread = unsafe {
                spread(out, &rows, null);
                std::slice::from_raw_parts(out, len)
            };
            assert_eq!(expected, spread, "{offset}, {len} rows, {percent}% set");
        }
    }

    #[test]
    fn spread_moves_the_values_to_the_rows_that_have_one() {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        check(&mut rng, |i| i as u8, 0xFF);
        check(&mut rng, |i| i as i16, i16::MIN);
        check(&mut rng, |i| i as i32 * 70_001, i32::MIN);
        check(&mut rng, |i| i as i64 * 5_000_000_007, i64::MIN);
        check(&mut rng, |i| [i as u64, !i as u64], [4, 0]);
        check(&mut rng, |i| [i as u64; 4], [u64::MAX; 4]);
    }
}
