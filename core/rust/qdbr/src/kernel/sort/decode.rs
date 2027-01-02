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

//! The values of a key, read back from the entries: [`encode`](super::encode) undone. A row
//! whose key tells its value then needs no copy of it.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::vector::{OwnedVector, Value};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::sort::encode::{Direction, SIGN};
use crate::kernel::sort::keys::{Key, Kind};
use std::array::from_fn;
use std::mem::take;

/// Entries of a fixed size that follow each other in memory.
#[derive(Copy, Clone)]
pub struct Run {
    /// The first word of the first one.
    pub words: *const u64,
    pub rows: usize,
    /// The words from one entry to the next.
    pub distance: usize,
}

impl Key {
    /// Whether the key of a row tells its value. That of a floating-point number does not tell an
    /// infinity from NULL, that of a symbol is a rank, and an entry has the beginning of a text.
    pub fn has_value(&self) -> bool {
        use Kind::*;
        matches!(
            self.kind,
            Boolean | Signed | Unsigned | Uuid | Long256 | WideDecimal
        )
    }
}

/// Makes `values` the values of `key` in `rows` rows, whose entries `runs` hands out in their
/// order.
///
/// # Safety
/// The entries are readable, and hold `key`, which [has its value](Key::has_value).
pub unsafe fn decode(
    key: &Key,
    tier: Tier,
    rows: usize,
    values: &mut OwnedVector,
    runs: impl FnOnce(&mut dyn FnMut(Run)) -> KernelResult<()>,
) -> KernelResult<()> {
    let bits = (key.width * 8).min(64);
    let signed = Direction::of(key, bits, 1 << (bits - 1));
    let unsigned = Direction::of(key, bits, 0);
    macro_rules! get {
        ($type:ty, $decode:expr) => {{
            let decode = $decode;
            let mut to = values.dense::<$type>(rows)?;
            runs(&mut |run: Run| {
                let to = take_first(&mut to, run.rows);
                dispatch(tier, Get { run, offset: key.offset, bits, decode, to });
            })?;
            if !to.is_empty() {
                return Err(KernelError::invalid(format!(
                    "{} rows have no key",
                    to.len()
                )));
            }
        }};
    }
    match (key.kind, key.width) {
        (Kind::Boolean, _) => get!(u8, move |[key]: [u64; 1]| unsigned.value(key) as u8),
        (Kind::Signed, 1) => get!(u8, move |[key]: [u64; 1]| signed.value(key) as u8),
        (Kind::Signed, 2) => get!(u16, move |[key]: [u64; 1]| signed.value(key) as u16),
        (Kind::Signed, 4) => get!(u32, move |[key]: [u64; 1]| signed.value(key) as u32),
        (Kind::Signed, 8) => get!(u64, move |[key]: [u64; 1]| signed.value(key)),
        (Kind::Unsigned, 2) => get!(u16, move |[key]: [u64; 1]| unsigned.value(key) as u16),
        (Kind::Unsigned, 4) => get!(u32, move |[key]: [u64; 1]| unsigned.value(key) as u32),
        (Kind::Uuid, _) => get!([u64; 2], move |key: [u64; 2]| {
            let [high, low] = undo_null_first(unsigned.values(key, 0), [SIGN; 2]);
            [low, high]
        }),
        (Kind::Long256, _) => get!([u64; 4], move |key: [u64; 4]| {
            let [d, c, b, a] = undo_null_first(unsigned.values(key, 0), [SIGN; 4]);
            [a, b, c, d]
        }),
        (Kind::WideDecimal, 16) => get!([u64; 2], move |key: [u64; 2]| unsigned.values(key, SIGN)),
        (Kind::WideDecimal, 32) => get!([u64; 4], move |key: [u64; 4]| unsigned.values(key, SIGN)),
        (kind, width) => {
            return Err(KernelError::invalid(format!(
                "no value of a key {kind:?} of {width} bytes"
            )));
        }
    }
    Ok(())
}

/// Takes the first `count` of `values`, or all if there are fewer.
fn take_first<'a, T>(values: &mut &'a mut [T], count: usize) -> &'a mut [T] {
    let (first, rest) = take(values).split_at_mut_checked(count).unwrap_or_default();
    *values = rest;
    first
}

/// The value of which [`null_first`](super::encode::null_first) made `key`.
#[inline(always)]
fn undo_null_first<const M: usize>(key: [u64; M], null: [u64; M]) -> [u64; M] {
    let mut has_moved = true;
    let mut is_null = true;
    for at in (0..M).rev() {
        has_moved = key[at] < null[at] || key[at] == null[at] && has_moved;
        is_null &= key[at] == 0;
    }
    let mut value = key;
    let mut borrow = has_moved;
    for word in value.iter_mut().rev() {
        (*word, borrow) = word.borrowing_sub(0, borrow);
    }
    from_fn(|at| if is_null { null[at] } else { value[at] })
}

/// Writes the values of the keys of a run, `M` words from bit `offset` on, or one of `bits`
/// bits.
struct Get<'a, T, F, const M: usize>
where
    F: Fn([u64; M]) -> T,
{
    run: Run,
    offset: usize,
    bits: usize,
    decode: F,
    to: &'a mut [T],
}

impl<T: Value, F: Fn([u64; M]) -> T, const M: usize> SimdTask for Get<'_, T, F, M> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { run, offset, bits, decode, to } = self;
        let (first, end) = (offset / 64, offset % 64 + bits);
        let field = u64::MAX >> (64 - bits);
        // SAFETY: each entry has the words of its key, as the caller of `decode` vouches.
        let word = |entry: *const u64, at: usize| unsafe { entry.add(first + at).read() };
        if run.distance == 2 {
            // The entries of a key of one word, of which a vector reads several at once: by
            // llvm-mca 1.5 instructions a row for a LONG with AVX2, and 0.7 with AVX-512.
            for (row, to) in to.iter_mut().enumerate() {
                let entry = run.words.wrapping_add(row * 2);
                *to = decode(from_fn(|at| word(entry, at) >> (64 - end) & field));
            }
            return;
        }
        for (row, to) in to.iter_mut().enumerate() {
            let entry = run.words.wrapping_add(row * run.distance);
            *to = decode(from_fn(|at| {
                let bits = match end {
                    ..=64 => word(entry, at) >> (64 - end),
                    _ => word(entry, at) << (end - 64) | word(entry, at + 1) >> (128 - end),
                };
                bits & field
            }));
        }
    }
}
