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

//! The key input of hashing kernels.
//!
//! Java encodes the join key of each row of a batch into reusable native
//! memory and describes it with a [`KeyBatch`]. Keys are opaque bytes:
//!
//! - **Fixed-width keys** (`width` 1..=64): key `k` is the `width` bytes at
//!   `keys + k * width`. A multi-column key is the concatenation of its
//!   columns' bytes. Rust compares keys by bytes only. QuestDB's NULL
//!   sentinels (`Numbers.INT_NULL`, `Numbers.LONG_NULL`, NaN bit patterns) are
//!   ordinary byte values here, so NULL matches NULL, which is the batch
//!   engine's join-key semantics. Rust does not special-case them.
//! - **Variable-width keys** (`width` 0): key `k` is the bytes
//!   `keys[offsets[k] .. offsets[k + 1]]`. Java encodes a NULL key distinctly
//!   from an empty key (for example with a marker byte), so byte equality is
//!   again the whole semantics, and an empty key is a key like any other.
//!
//! A batch may carry a row mapping, a selection vector: with `rows` null,
//! row `i` reads key `i`; otherwise row `i` reads key `rows[i]`. Results
//! (for example the rows a probe matched) are always row indexes
//! `0..count`, never key indexes.
//!
//! The payload of a batch's rows, such as the value a summary keeps, is a
//! batch of fixed-width values of its own, with the same number of rows and
//! its own row mapping, so Java passes a column of a filtered batch in place
//! whether it is the key or the payload.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::simd::{Words, CHUNK};
use std::mem::{align_of, offset_of, size_of};
use std::slice;

/// The widest fixed key, in bytes: a LONG256, two UUIDs, or a composite of up
/// to eight 8-byte columns.
pub const MAX_KEY_WIDTH: u32 = 64;

/// The most rows one batch may hold. Row indexes are Java `int`s.
pub const MAX_BATCH_ROWS: u32 = i32::MAX as u32;

/// A batch of keys as Java lays it out in native memory.
///
/// Layout (little-endian, 40 bytes, 8-byte aligned):
///
/// | offset | field       | type          | meaning                                    |
/// |--------|-------------|---------------|--------------------------------------------|
/// | 0      | `keys`      | `*const u8`   | key bytes                                  |
/// | 8      | `offsets`   | `*const u32`  | var keys: `key_count + 1` offsets into `keys`; null for fixed keys |
/// | 16     | `rows`      | `*const i32`  | optional row mapping, `count` entries; null means row `i` reads key `i` |
/// | 24     | `count`     | `u32`         | rows in the batch                          |
/// | 28     | `width`     | `u32`         | fixed key width 1..=64, or 0 for variable-width keys |
/// | 32     | `key_count` | `u32`         | keys addressable through `keys`/`offsets`; at least `count` when `rows` is null |
/// | 36     | `reserved`  | `u32`         | zero                                       |
///
/// `key_count` is separate from `count` because a row mapping may select a
/// few rows out of a larger key vector; it bounds the row indexes Rust
/// accepts, and for variable-width keys it says how many offsets there are.
///
/// Rust never keeps a `KeyBatch` or anything it points at past the call that
/// received it, so Java may rewrite the descriptor and its buffers for the
/// next batch as soon as the call returns.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct KeyBatch {
    pub keys: *const u8,
    pub offsets: *const u32,
    pub rows: *const i32,
    pub count: u32,
    pub width: u32,
    pub key_count: u32,
    pub reserved: u32,
}

// Pin the layout documented above: Java hard-codes these offsets.
const _: () = {
    assert!(offset_of!(KeyBatch, keys) == 0);
    assert!(offset_of!(KeyBatch, offsets) == 8);
    assert!(offset_of!(KeyBatch, rows) == 16);
    assert!(offset_of!(KeyBatch, count) == 24);
    assert!(offset_of!(KeyBatch, width) == 28);
    assert!(offset_of!(KeyBatch, key_count) == 32);
    assert!(offset_of!(KeyBatch, reserved) == 36);
    assert!(size_of::<KeyBatch>() == 40);
};

/// A validated, borrowed batch of keys. Kernels take this, never a raw
/// [`KeyBatch`]: every pointer in it is already a slice of the right length,
/// so the kernels themselves stay safe code.
#[derive(Debug, Clone, Copy)]
pub struct Keys<'a> {
    /// Key bytes. Fixed keys: exactly `key_count * width` bytes. Variable
    /// keys: every byte a valid span may cover.
    data: &'a [u8],
    /// Variable keys: `key_count + 1` offsets into `data`. Empty for fixed
    /// keys.
    offsets: &'a [u32],
    /// Row mapping: `count` key indexes, or `None` for the identity.
    rows: Option<&'a [i32]>,
    count: usize,
    key_count: usize,
    width: usize,
}

impl<'a> Keys<'a> {
    /// Fixed-width keys stored back to back in `data`, one row per key.
    pub fn fixed(data: &'a [u8], width: u32) -> KernelResult<Self> {
        if width == 0 || width > MAX_KEY_WIDTH {
            return Err(KernelError::invalid(format!(
                "invalid fixed key width [width={width}, max={MAX_KEY_WIDTH}]"
            )));
        }
        let width = width as usize;
        if !data.len().is_multiple_of(width) {
            return Err(KernelError::invalid(format!(
                "key data is not a whole number of keys [bytes={}, width={width}]",
                data.len()
            )));
        }
        let key_count = data.len() / width;
        check_row_count(key_count)?;
        Ok(Self {
            data,
            offsets: &[],
            rows: None,
            count: key_count,
            key_count,
            width,
        })
    }

    /// Variable-width keys: key `k` is `data[offsets[k]..offsets[k + 1]]`,
    /// one row per key. Spans are checked when a kernel reads them.
    pub fn var(data: &'a [u8], offsets: &'a [u32]) -> KernelResult<Self> {
        let key_count = offsets.len().saturating_sub(1);
        check_row_count(key_count)?;
        Ok(Self {
            data,
            offsets,
            rows: None,
            count: key_count,
            key_count,
            width: 0,
        })
    }

    /// Replaces the identity row mapping: row `i` reads key `rows[i]`. Row
    /// indexes are checked when a kernel reads them.
    pub fn with_rows(mut self, rows: &'a [i32]) -> KernelResult<Self> {
        check_row_count(rows.len())?;
        self.count = rows.len();
        self.rows = Some(rows);
        Ok(self)
    }

    /// Validates a Java descriptor and borrows the memory it points at.
    ///
    /// # Safety
    ///
    /// For the lifetime `'a`, and while no one writes to it:
    /// - `keys` points at `key_count * width` readable bytes (fixed keys), or
    ///   at `offsets[key_count]` readable bytes (variable keys);
    /// - `offsets` points at `key_count + 1` readable `u32`s (variable keys);
    /// - `rows`, when not null, points at `count` readable `i32`s.
    ///
    /// Everything else (null pointers, alignment, widths, counts, offsets,
    /// row indexes) this function or the kernel checks.
    pub unsafe fn from_raw(batch: &KeyBatch) -> KernelResult<Keys<'a>> {
        if batch.width > MAX_KEY_WIDTH {
            return Err(KernelError::invalid(format!(
                "invalid key width [width={}, max={MAX_KEY_WIDTH}]",
                batch.width
            )));
        }
        if batch.count > MAX_BATCH_ROWS || batch.key_count > MAX_BATCH_ROWS {
            return Err(KernelError::invalid(format!(
                "too many rows in key batch [count={}, keyCount={}, max={MAX_BATCH_ROWS}]",
                batch.count, batch.key_count
            )));
        }
        let count = batch.count as usize;
        let key_count = batch.key_count as usize;
        let width = batch.width as usize;
        let rows = if batch.rows.is_null() {
            if key_count < count {
                return Err(KernelError::invalid(format!(
                    "key batch without row mapping has fewer keys than rows [count={count}, keyCount={key_count}]"
                )));
            }
            None
        } else {
            check_aligned(batch.rows, "rows")?;
            // SAFETY: the caller guarantees `count` readable i32s at `rows`;
            // the pointer is non-null and aligned.
            Some(unsafe { slice::from_raw_parts(batch.rows, count) })
        };

        let (data, offsets): (&'a [u8], &'a [u32]) = if width > 0 {
            let len = key_count * width;
            let data = if len == 0 {
                &[][..]
            } else if batch.keys.is_null() {
                return Err(KernelError::invalid("key batch has no key data"));
            } else {
                // SAFETY: the caller guarantees `key_count * width` readable
                // bytes at `keys`, which is non-null.
                unsafe { slice::from_raw_parts(batch.keys, len) }
            };
            (data, &[][..])
        } else if key_count == 0 {
            (&[][..], &[][..])
        } else {
            if batch.offsets.is_null() {
                return Err(KernelError::invalid(
                    "variable-width key batch has no offsets",
                ));
            }
            check_aligned(batch.offsets, "offsets")?;
            // SAFETY: the caller guarantees `key_count + 1` readable u32s at
            // `offsets`, which is non-null and aligned.
            let offsets = unsafe { slice::from_raw_parts(batch.offsets, key_count + 1) };
            // A well-formed batch ends at its last offset; a span that ends
            // beyond it fails the kernel's per-row check instead of reading
            // past the buffer.
            let data_len = offsets.last().copied().unwrap_or(0) as usize;
            let data = if data_len == 0 {
                &[][..]
            } else if batch.keys.is_null() {
                return Err(KernelError::invalid("key batch has no key data"));
            } else {
                // SAFETY: the caller guarantees `offsets[key_count]` readable
                // bytes at `keys`, which is non-null.
                unsafe { slice::from_raw_parts(batch.keys, data_len) }
            };
            (data, offsets)
        };
        Ok(Keys { data, offsets, rows, count, key_count, width })
    }

    /// Fixed-width values of `data` read through this batch's row mapping.
    #[cfg(test)]
    pub(crate) fn column(&self, data: &'a [u8], width: u32) -> KernelResult<Keys<'a>> {
        let column = Keys::fixed(data, width)?;
        match self.rows {
            Some(rows) => column.with_rows(rows),
            None => Ok(column),
        }
    }

    /// Rows in the batch.
    #[inline]
    pub fn count(&self) -> usize {
        self.count
    }

    /// Fixed key width in bytes, or 0 for variable-width keys.
    #[inline]
    pub fn width(&self) -> usize {
        self.width
    }

    /// The key index row `row` reads. `row` must be below [`Self::count`].
    #[inline(always)]
    pub(crate) fn key_index(&self, row: usize) -> KernelResult<usize> {
        match self.rows {
            None => Ok(row),
            Some(rows) => match rows.get(row) {
                Some(&key) if key >= 0 && (key as usize) < self.key_count => Ok(key as usize),
                _ => Err(bad_row(row, rows.get(row).copied(), self.key_count)),
            },
        }
    }

    /// The fixed-width key of row `row`. `width` is the batch's width; a
    /// kernel passes it as a constant where it can, so the address
    /// arithmetic folds.
    #[inline(always)]
    pub(crate) fn fixed_key(&self, row: usize, width: usize) -> KernelResult<&'a [u8]> {
        let key = self.key_index(row)?;
        let start = key * width;
        match self.data.get(start..start + width) {
            Some(bytes) => Ok(bytes),
            None => Err(bad_span(key, start, start + width, self.data.len())),
        }
    }

    /// Reads the keys of rows `base..base + len`, fixed keys of `W` = 1, 2,
    /// 4 or 8 bytes, as little-endian signed integers sign-extended to 64
    /// bits into `words`, and pads the chunk ([`Words::pad`]). `len` is at
    /// most [`CHUNK`]. On error `words` holds a prefix of the rows.
    #[inline(always)]
    pub(crate) fn load_words<const W: usize>(
        &self,
        base: usize,
        len: usize,
        words: &mut Words,
    ) -> KernelResult<()> {
        let len = len.min(CHUNK);
        match self.rows {
            None => {
                let start = base * W;
                let end = start + len * W;
                let Some(bytes) = self.data.get(start..end) else {
                    return Err(bad_span(base, start, end, self.data.len()));
                };
                for (word, key) in words.0.iter_mut().zip(bytes.as_chunks::<W>().0) {
                    *word = sign_extend(*key);
                }
            }
            Some(_) => {
                for (row, word) in (base..base + len).zip(words.0.iter_mut()) {
                    let key = self.key_index(row)?;
                    let start = key * W;
                    match self
                        .data
                        .get(start..)
                        .and_then(|rest| rest.first_chunk::<W>())
                    {
                        Some(bytes) => *word = sign_extend(*bytes),
                        None => return Err(bad_span(key, start, start + W, self.data.len())),
                    }
                }
            }
        }
        words.pad(len);
        Ok(())
    }

    /// [`Self::load_words`] for a width known at run time: 1, 2, 4 or 8.
    #[inline(always)]
    pub(crate) fn load_column_words(
        &self,
        base: usize,
        len: usize,
        words: &mut Words,
    ) -> KernelResult<()> {
        match self.width {
            1 => self.load_words::<1>(base, len, words),
            2 => self.load_words::<2>(base, len, words),
            4 => self.load_words::<4>(base, len, words),
            8 => self.load_words::<8>(base, len, words),
            width => Err(KernelError::invalid(format!(
                "integer columns are 1, 2, 4 or 8 bytes wide [width={width}]"
            ))),
        }
    }

    /// The variable-width key of row `row`.
    #[inline(always)]
    pub(crate) fn var_key(&self, row: usize) -> KernelResult<&'a [u8]> {
        let key = self.key_index(row)?;
        let (start, end) = match (self.offsets.get(key), self.offsets.get(key + 1)) {
            (Some(&start), Some(&end)) => (start as usize, end as usize),
            _ => return Err(bad_span(key, 0, 0, self.data.len())),
        };
        match self.data.get(start..end) {
            Some(bytes) => Ok(bytes),
            None => Err(bad_span(key, start, end, self.data.len())),
        }
    }
}

/// The `W`-byte little-endian signed integer `bytes`, sign-extended to 64
/// bits.
#[inline(always)]
pub(crate) fn sign_extend<const W: usize>(bytes: [u8; W]) -> u64 {
    let mut word = [0u8; 8];
    word[..W].copy_from_slice(&bytes);
    let shift = 64 - 8 * W as u32;
    ((u64::from_le_bytes(word) << shift) as i64 >> shift) as u64
}

fn check_row_count(rows: usize) -> KernelResult<()> {
    if rows > MAX_BATCH_ROWS as usize {
        return Err(KernelError::invalid(format!(
            "too many rows in key batch [count={rows}, max={MAX_BATCH_ROWS}]"
        )));
    }
    Ok(())
}

fn check_aligned<T>(ptr: *const T, what: &str) -> KernelResult<()> {
    if !(ptr as usize).is_multiple_of(align_of::<T>()) {
        return Err(KernelError::invalid(format!(
            "misaligned key batch {what} [address={ptr:p}]"
        )));
    }
    Ok(())
}

#[cold]
#[inline(never)]
fn bad_row(row: usize, key: Option<i32>, key_count: usize) -> KernelError {
    match key {
        Some(key) => KernelError::invalid(format!(
            "row mapping points outside the key batch [row={row}, key={key}, keyCount={key_count}]"
        )),
        None => KernelError::invalid(format!("row outside the key batch [row={row}]")),
    }
}

#[cold]
#[inline(never)]
fn bad_span(key: usize, start: usize, end: usize, len: usize) -> KernelError {
    KernelError::invalid(format!(
        "key bytes outside the key batch [key={key}, start={start}, end={end}, size={len}]"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ptr;

    fn raw(
        keys: *const u8,
        offsets: *const u32,
        rows: *const i32,
        count: u32,
        width: u32,
        key_count: u32,
    ) -> KeyBatch {
        KeyBatch {
            keys,
            offsets,
            rows,
            count,
            width,
            key_count,
            reserved: 0,
        }
    }

    #[test]
    fn fixed_keys_read_by_row() {
        let data = [1u8, 2, 3, 4, 5, 6];
        let keys = Keys::fixed(&data, 2).unwrap();
        assert_eq!(keys.count(), 3);
        assert_eq!(keys.width(), 2);
        assert_eq!(keys.fixed_key(0, keys.width()).unwrap(), &[1, 2]);
        assert_eq!(keys.fixed_key(2, keys.width()).unwrap(), &[5, 6]);
        assert!(keys.fixed_key(3, keys.width()).is_err());
    }

    #[test]
    fn fixed_keys_reject_bad_width_and_ragged_data() {
        assert!(Keys::fixed(&[1, 2, 3], 0).is_err());
        assert!(Keys::fixed(&[0; 65], 65).is_err());
        let err = Keys::fixed(&[1, 2, 3], 2).unwrap_err();
        assert_eq!(
            err.message(),
            "key data is not a whole number of keys [bytes=3, width=2]"
        );
        assert_eq!(Keys::fixed(&[], 8).unwrap().count(), 0);
    }

    #[test]
    fn var_keys_read_spans_and_reject_bad_ones() {
        let data = b"abcdef";
        let offsets = [0u32, 2, 2, 6, 7, 1];
        let keys = Keys::var(data, &offsets).unwrap();
        assert_eq!(keys.count(), 5);
        assert_eq!(keys.var_key(0).unwrap(), b"ab");
        assert_eq!(keys.var_key(1).unwrap(), b"");
        assert_eq!(keys.var_key(2).unwrap(), b"cdef");
        // Ends past the data.
        let err = keys.var_key(3).unwrap_err();
        assert_eq!(
            err.message(),
            "key bytes outside the key batch [key=3, start=6, end=7, size=6]"
        );
        // Start after end.
        assert!(keys.var_key(4).is_err());
        assert_eq!(Keys::var(&[], &[]).unwrap().count(), 0);
    }

    #[test]
    fn row_mapping_selects_keys_and_rejects_bad_indexes() {
        let data = [10u8, 11, 12, 13];
        let rows = [3, 0, 3, -1, 4];
        let keys = Keys::fixed(&data, 1).unwrap().with_rows(&rows).unwrap();
        assert_eq!(keys.count(), 5);
        assert_eq!(keys.fixed_key(0, keys.width()).unwrap(), &[13]);
        assert_eq!(keys.fixed_key(1, keys.width()).unwrap(), &[10]);
        assert_eq!(keys.fixed_key(2, keys.width()).unwrap(), &[13]);
        let err = keys.fixed_key(3, keys.width()).unwrap_err();
        assert_eq!(
            err.message(),
            "row mapping points outside the key batch [row=3, key=-1, keyCount=4]"
        );
        assert!(keys.fixed_key(4, keys.width()).is_err());
    }

    #[test]
    fn words_sign_extend_and_pad() {
        assert_eq!(sign_extend([0x80u8]), i8::MIN as i64 as u64);
        assert_eq!(sign_extend([0x7Fu8]), 0x7F);
        assert_eq!(sign_extend((-2i16).to_le_bytes()), -2i64 as u64);
        assert_eq!(sign_extend(i32::MIN.to_le_bytes()), i32::MIN as i64 as u64);
        assert_eq!(sign_extend(u32::MAX.to_le_bytes()), u64::MAX);
        assert_eq!(sign_extend(i64::MIN.to_le_bytes()), i64::MIN as u64);

        let values: Vec<i32> = vec![-1, 7, i32::MIN, i32::MAX, 0];
        let data: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        let keys = Keys::fixed(&data, 4).unwrap();
        let mut words = Words::new();
        keys.load_words::<4>(1, 3, &mut words).unwrap();
        let expected = [7, i32::MIN as i64, i32::MAX as i64].map(|v| v as u64);
        assert_eq!(&words.0[..3], &expected);
        // Padding repeats the last key up to 8 lanes, and leaves the rest.
        assert!(words.0[3..8].iter().all(|&w| w == i32::MAX as i64 as u64));
        assert_eq!(words.0[8], 0);
        // Past the batch.
        assert_eq!(
            keys.load_words::<4>(3, 3, &mut words)
                .unwrap_err()
                .message(),
            "key bytes outside the key batch [key=3, start=12, end=24, size=20]"
        );

        let rows = [4, 0, 2];
        let keys = keys.with_rows(&rows).unwrap();
        keys.load_words::<4>(0, 3, &mut words).unwrap();
        assert_eq!(&words.0[..3], &[0, -1i64 as u64, i32::MIN as i64 as u64]);
        let bad = [1, 5];
        let keys = Keys::fixed(&data, 4).unwrap().with_rows(&bad).unwrap();
        assert_eq!(
            keys.load_words::<4>(0, 2, &mut words)
                .unwrap_err()
                .message(),
            "row mapping points outside the key batch [row=1, key=5, keyCount=5]"
        );
        // An empty chunk leaves the words alone.
        let mut fresh = Words::new();
        keys.load_words::<4>(0, 0, &mut fresh).unwrap();
        assert!(fresh.0.iter().all(|&w| w == 0));
    }

    #[test]
    fn columns_follow_the_batch_rows() {
        let keys_data = [1u8, 2, 3];
        let rows = [2, 0, 2];
        let keys = Keys::fixed(&keys_data, 1)
            .unwrap()
            .with_rows(&rows)
            .unwrap();
        let values: Vec<u8> = [-5i16, 300, i16::MIN]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        let column = keys.column(&values, 2).unwrap();
        assert_eq!((column.count(), column.width()), (3, 2));
        let mut words = Words::new();
        column.load_column_words(0, 3, &mut words).unwrap();
        // Row i reads the value of the key that batch row i reads.
        let expected = [i16::MIN as i64, -5, i16::MIN as i64].map(|v| v as u64);
        assert_eq!(&words.0[..3], &expected);
        column.load_column_words(1, 1, &mut words).unwrap();
        assert_eq!(words.0[0], -5i64 as u64);
        for width in [1u32, 4, 8] {
            let data = vec![0xFFu8; 3 * width as usize];
            let column = keys.column(&data, width).unwrap();
            column.load_column_words(0, 3, &mut words).unwrap();
            assert_eq!(&words.0[..3], &[u64::MAX; 3], "width={width}");
        }

        // A 3-byte column is a valid column but no integer.
        let odd = keys.column(&[0; 9], 3).unwrap();
        assert_eq!(
            odd.load_column_words(0, 1, &mut words)
                .unwrap_err()
                .message(),
            "integer columns are 1, 2, 4 or 8 bytes wide [width=3]"
        );
    }

    #[test]
    fn from_raw_validates_descriptor() {
        let data = [1u8, 2, 3, 4, 5, 6, 7, 8];
        let offsets = [0u32, 3, 8];
        let rows = [1i32, 0];
        unsafe {
            // Fixed keys with and without a row mapping.
            let keys =
                Keys::from_raw(&raw(data.as_ptr(), ptr::null(), ptr::null(), 2, 4, 2)).unwrap();
            assert_eq!(keys.fixed_key(1, keys.width()).unwrap(), &[5, 6, 7, 8]);
            let keys =
                Keys::from_raw(&raw(data.as_ptr(), ptr::null(), rows.as_ptr(), 2, 4, 2)).unwrap();
            assert_eq!(keys.fixed_key(0, keys.width()).unwrap(), &[5, 6, 7, 8]);

            // Variable keys.
            let keys = Keys::from_raw(&raw(data.as_ptr(), offsets.as_ptr(), ptr::null(), 2, 0, 2))
                .unwrap();
            assert_eq!(keys.var_key(1).unwrap(), &[4, 5, 6, 7, 8]);

            // Empty batches may carry null pointers.
            let keys =
                Keys::from_raw(&raw(ptr::null(), ptr::null(), ptr::null(), 0, 8, 0)).unwrap();
            assert_eq!(keys.count(), 0);
            let keys =
                Keys::from_raw(&raw(ptr::null(), ptr::null(), ptr::null(), 0, 0, 0)).unwrap();
            assert_eq!(keys.count(), 0);

            // Variable keys that are all empty need no key data.
            let empty_offsets = [0u32, 0, 0];
            let keys = Keys::from_raw(&raw(
                ptr::null(),
                empty_offsets.as_ptr(),
                ptr::null(),
                2,
                0,
                2,
            ))
            .unwrap();
            assert_eq!(keys.var_key(0).unwrap(), b"");
            assert_eq!(keys.var_key(1).unwrap(), b"");
            // ... but spans with bytes and no data are rejected, not read.
            let some_offsets = [0u32, 0, 3];
            let err = Keys::from_raw(&raw(
                ptr::null(),
                some_offsets.as_ptr(),
                ptr::null(),
                2,
                0,
                2,
            ))
            .unwrap_err();
            assert_eq!(err.message(), "key batch has no key data");
            // A span outside the data the last offset bounds is rejected.
            let wild_offsets = [9u32, 12, 3];
            let keys = Keys::from_raw(&raw(
                data.as_ptr(),
                wild_offsets.as_ptr(),
                ptr::null(),
                2,
                0,
                2,
            ))
            .unwrap();
            assert_eq!(
                keys.var_key(0).unwrap_err().message(),
                "key bytes outside the key batch [key=0, start=9, end=12, size=3]"
            );

            // Null pointers with rows to read.
            let err =
                Keys::from_raw(&raw(ptr::null(), ptr::null(), ptr::null(), 1, 8, 1)).unwrap_err();
            assert_eq!(err.message(), "key batch has no key data");
            let err =
                Keys::from_raw(&raw(data.as_ptr(), ptr::null(), ptr::null(), 1, 0, 1)).unwrap_err();
            assert_eq!(err.message(), "variable-width key batch has no offsets");
            let err = Keys::from_raw(&raw(ptr::null(), offsets.as_ptr(), ptr::null(), 2, 0, 2))
                .unwrap_err();
            assert_eq!(err.message(), "key batch has no key data");

            // Width out of range.
            let err = Keys::from_raw(&raw(data.as_ptr(), ptr::null(), ptr::null(), 1, 65, 1))
                .unwrap_err();
            assert_eq!(err.message(), "invalid key width [width=65, max=64]");

            // Fewer keys than rows without a mapping.
            let err =
                Keys::from_raw(&raw(data.as_ptr(), ptr::null(), ptr::null(), 3, 4, 2)).unwrap_err();
            assert_eq!(
                err.message(),
                "key batch without row mapping has fewer keys than rows [count=3, keyCount=2]"
            );

            // Counts beyond Java int range.
            assert!(Keys::from_raw(&raw(
                data.as_ptr(),
                ptr::null(),
                ptr::null(),
                u32::MAX,
                4,
                u32::MAX
            ))
            .is_err());

            // Misaligned rows.
            let wide = [0i32; 3];
            let misaligned = (wide.as_ptr() as *const u8).add(1) as *const i32;
            let err =
                Keys::from_raw(&raw(data.as_ptr(), ptr::null(), misaligned, 1, 4, 2)).unwrap_err();
            assert!(
                err.message().starts_with("misaligned key batch rows"),
                "{}",
                err.message()
            );
        }
    }
}
