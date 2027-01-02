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

//! The keys of rows with texts, whose sizes vary.
//!
//! A text is a byte that tells NULL from a value, its units, and a byte below all of
//! them, so that no key is the beginning of another one.
//!
//! [`RowKeys`] encodes a block of rows. Each key first gets a place that it cannot
//! outgrow, then the parts of the keys follow, one part of all rows after the other: what
//! depends on the type and the direction of a part is outside of the loop over the rows.
//! Whoever reads the keys starts when the block is complete, as a processor waits long
//! for a load of bytes that several stores just before it wrote.
//!
//! Nanoseconds per row that the push of a VARCHAR takes on an Apple M4 Pro, for texts of
//! 19 digits, of 43 bytes, and of 1 to 39 bytes:
//!
//! | way                                        | 19   | 43   | 1 to 39 |
//! |--------------------------------------------|------|------|---------|
//! | this                                       | 10.6 | 10.9 | 11.4    |
//! | this, checking the bounds of every write   | 12.3 | 12.6 | 12.0    |
//! | a row at a time, each key read right after | 15.7 | 15.8 | 20.4    |

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::view::{map_bytes, map_units, Encoding, MapBytes, Utf16, Utf8, View};
use crate::kernel::simd::{dispatch, Simd as Tiers, SimdTask, Tier};
use crate::kernel::sort::encode::Column;
use crate::kernel::sort::entry::{PAST_BYTES, PREFIX_BYTES};
use crate::kernel::sort::keys::{Key, SortKeys};
use std::marker::PhantomData;
use std::simd::Simd;
use std::slice;

/// The most rows of a block, and the bytes that their places take at most: they stay in
/// the nearest cache. A longer key is a block of its own.
const BLOCK_ROWS: usize = 64;
const BLOCK_BYTES: usize = 1 << 14;
/// How many bytes a copy of a tail may write after it.
pub const SPARE_BYTES: usize = 32;
const _: () = assert!(
    PAST_BYTES <= SPARE_BYTES,
    "an entry reads as far past a tail"
);
/// The byte before a text.
const VALUE: u8 = 1;
/// The byte of a NULL, and of one that goes after the texts.
const NULL: u8 = 0;
const AFTER_VALUES: u8 = 2;
/// The byte after a text. A unit up to 0x7F takes a byte, one more than the unit,
/// as a byte of UTF-8 does; another UTF-16 unit is [`WIDE`] and its two bytes. A VARCHAR
/// may hold bytes that no UTF-8 has: those from [`FIRST_HIGH`] on, above which there is no
/// room for one more, are [`HIGH`] and the byte itself.
const END: u8 = 0;
const WIDE: u8 = 0x81;
const WIDE_BYTES: usize = 3;
const HIGH: u8 = 0xFF;
const FIRST_HIGH: u8 = 0xFE;
const HIGH_BYTES: usize = 2;

/// The key of one row.
pub struct RowKey<'a> {
    pub row: usize,
    size: usize,
    /// The bytes of the key, zeros after it, [`PREFIX_BYTES`] of them, and
    /// [`SPARE_BYTES`] more.
    bytes: *const u8,
    keys: PhantomData<&'a RowKeys>,
}

impl<'a> RowKey<'a> {
    pub fn size(&self) -> usize {
        self.size
    }

    /// The first [`PREFIX_BYTES`] of the key.
    #[inline(always)]
    pub fn words(&self) -> [u64; PREFIX_BYTES / 8] {
        let words = self.bytes.cast::<[[u8; 8]; PREFIX_BYTES / 8]>();
        // SAFETY: the key and the zeros after it are at least as many bytes.
        unsafe { words.read_unaligned() }.map(u64::from_be_bytes)
    }

    /// The bytes after them.
    #[inline(always)]
    pub fn tail(&self) -> &'a [u8] {
        let len = self.size.saturating_sub(PREFIX_BYTES);
        // SAFETY: as above. The keys stay as they are for `'a`.
        unsafe { slice::from_raw_parts(self.bytes.add(PREFIX_BYTES), len) }
    }

    /// Copies the tail to `to`, in steps of [`SPARE_BYTES`]: a copy of the exact size
    /// has to branch on it, and the next tail has another one.
    ///
    /// # Safety
    /// There is room for the tail and [`SPARE_BYTES`] more at `to`.
    #[inline(always)]
    pub unsafe fn copy_tail(&self, to: *mut u8) {
        let from = self.tail();
        if from.is_empty() {
            return;
        }
        let mut at = 0;
        loop {
            // SAFETY: a step starts within the tail, and as many bytes follow the tail on both sides.
            unsafe {
                let step = from.as_ptr().add(at).cast::<[u8; SPARE_BYTES]>();
                put(step.read_unaligned(), to.add(at));
            }
            at += SPARE_BYTES;
            if at >= from.len() {
                return;
            }
        }
    }
}

/// Where a key is, up to the part that came last.
struct Place {
    row: usize,
    from: usize,
    end: usize,
}

/// The keys of a block of rows.
pub struct RowKeys {
    bytes: AcVec<u8>,
    places: AcVec<Place>,
}

impl RowKeys {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            bytes: AcVec::new_in(allocator.clone()),
            places: AcVec::new_in(allocator),
        }
    }

    pub fn rows(&self) -> usize {
        self.places.len()
    }

    #[inline(always)]
    pub fn iter(&self) -> impl Iterator<Item = RowKey<'_>> {
        self.places.iter().map(|&Place { row, from, end }| RowKey {
            row,
            size: end - from,
            bytes: self.bytes.as_ptr().wrapping_add(from),
            keys: PhantomData,
        })
    }

    /// Encodes the keys of the first of `rows`, as many as fit a block, one at least.
    /// `lane` gives the 64 bits of the parts of fixed size, by row.
    ///
    /// # Safety
    /// `columns` hold the texts of `keys` for the rows, which are still valid.
    pub unsafe fn encode<'a>(
        &mut self,
        keys: &SortKeys,
        columns: &'a [Column],
        lane: impl Fn(usize) -> &'a [u64],
        rows: impl Iterator<Item = usize>,
    ) -> KernelResult<()> {
        self.place(keys, columns, rows)?;
        for (key, column) in keys.keys().iter().zip(columns) {
            // SAFETY: the place of a key has room for its parts; the columns hold the
            // texts in the encoding of the key, and their units do not outlive the calls.
            unsafe {
                if !key.is_text() {
                    for word in 0..key.width.div_ceil(8) {
                        let width = (key.width - word * 8).min(8);
                        self.append_lane(lane(key.offset / 64 + word), width);
                    }
                } else if key.is_wide_text() {
                    self.append_texts(key, column, |text, flip, to| {
                        let units = text.units::<Utf16>();
                        if text.is_ascii() || Utf16::is_ascii(units) {
                            put_text(units.len(), flip, to, |to| {
                                map_units(units, to, |unit| (unit[0] + 1) ^ flip)
                            })
                        } else {
                            put_wide_text(units, flip, to)
                        }
                    })?;
                } else {
                    self.append_texts(key, column, |text, flip, to| {
                        let units = text.units::<Utf8>();
                        if !text.is_ascii() && has_high(units) {
                            put_high_text(units, flip, to)
                        } else {
                            put_text(units.len(), flip, to, |to| {
                                map_bytes(units, to, Encode { flip })
                            })
                        }
                    })?;
                }
            }
        }
        // SAFETY: as above, and for the zeros after a key too.
        unsafe {
            if let Some(offset) = keys.row_key() {
                self.append_lane(lane(offset / 64), 8);
            }
            self.append(|_, to| {
                put([0; PREFIX_BYTES], to);
                0
            });
        }
        Ok(())
    }

    /// Gives the keys of the first of `rows` their places.
    fn place(
        &mut self,
        keys: &SortKeys,
        columns: &[Column],
        rows: impl Iterator<Item = usize>,
    ) -> KernelResult<()> {
        // a lane writes 8 bytes, whatever its part takes, and zeros follow the key
        let size = keys.lanes() * 8 + PREFIX_BYTES;
        self.places.clear();
        for row in rows.take(BLOCK_ROWS) {
            self.places.push(Place { row, from: 0, end: size })?;
        }
        for (key, column) in keys.keys().iter().zip(columns) {
            if key.is_text() {
                let texts = column.texts(key)?;
                let other = if key.is_wide_text() {
                    WIDE_BYTES
                } else {
                    HIGH_BYTES
                };
                for place in self.places.iter_mut() {
                    let text = texts.at(place.row);
                    let unit = if text.is_ascii() { 1 } else { other };
                    place.end += text.len() * unit + 2;
                }
            }
        }
        let (mut used, mut fitting) = (0, 0);
        for place in self.places.iter_mut() {
            let end = used + place.end;
            if end > BLOCK_BYTES && fitting > 0 {
                break;
            }
            (place.from, place.end) = (used, used);
            used = end;
            fitting += 1;
        }
        self.places.truncate(fitting);
        if used + SPARE_BYTES > self.bytes.len() {
            self.bytes
                .resize(used.next_power_of_two() + SPARE_BYTES, 0)?;
        }
        Ok(())
    }

    /// Appends to every key what `part` writes for its row to the address it gets, and
    /// whose size it returns.
    ///
    /// # Safety
    /// [`RowKeys::place`] counted what `part` writes.
    #[inline(always)]
    unsafe fn append(&mut self, mut part: impl FnMut(usize, *mut u8) -> usize) {
        let bytes = self.bytes.as_mut_ptr();
        for place in self.places.iter_mut() {
            place.end += part(place.row, bytes.wrapping_add(place.end));
        }
    }

    /// Appends the first `width` bytes of the values of `lane`.
    ///
    /// # Safety
    /// As for [`RowKeys::append`].
    unsafe fn append_lane(&mut self, lane: &[u64], width: usize) {
        // SAFETY: forwarded to the caller.
        unsafe {
            self.append(|row, to| {
                let value = lane.get(row).copied().unwrap_or(0);
                put(value.to_be_bytes(), to);
                width
            })
        }
    }

    /// Appends the texts of `column`: NULL, or what `put_value` writes for a value to the
    /// address it gets, each byte xor the one it gets, and whose size it returns.
    ///
    /// # Safety
    /// As for [`RowKeys::append`].
    #[inline(always)]
    unsafe fn append_texts(
        &mut self,
        key: &Key,
        column: &Column,
        mut put_value: impl FnMut(View, u8, *mut u8) -> usize,
    ) -> KernelResult<()> {
        let texts = column.texts(key)?;
        let (flip, null) = flip_and_null(key);
        // SAFETY: forwarded to the caller.
        unsafe {
            self.append(|row, to| {
                let text = texts.at(row);
                if text.is_null() {
                    put([null ^ flip], to)
                } else {
                    put_value(text, flip, to)
                }
            });
        }
        Ok(())
    }
}

/// The bits of [`first_words`] that belong to the key: the byte that tells NULL, and four
/// more.
pub const FIRST_BITS: u64 = u64::MAX << 24;

/// Writes the first bytes of the keys of `texts`, see [`FIRST_BITS`], from the views alone.
/// The bytes of which a view does not tell are the lowest that a key may have there or,
/// with `is_highest`, the highest.
pub fn first_words(tier: Tier, key: &Key, texts: &[View], is_highest: bool, words: &mut [u64]) {
    dispatch(tier, FirstWords { key, texts, is_highest, words });
}

struct FirstWords<'a> {
    key: &'a Key,
    texts: &'a [View],
    is_highest: bool,
    words: &'a mut [u64],
}

impl SimdTask for FirstWords<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Tiers>(self, _simd: S) {
        let is_wide = self.key.is_wide_text();
        let (flip, null) = flip_and_null(self.key);
        let (flip, null) = (u64::from_ne_bytes([flip; 8]), (null as u64) << 32);
        for (word, text) in self.words.iter_mut().zip(self.texts) {
            let prefix = text.prefix();
            let (units, count) = if !is_wide {
                // a byte that takes more than one leaves all of them open
                let is_high = ((prefix & 0x7F7F_7F7F) + 0x0202_0202) & prefix & 0x8080_8080 != 0;
                (prefix.swap_bytes(), if is_high { 0 } else { 4 })
            } else if prefix & 0xFF80_FF80 == 0 {
                // the low bytes of two units
                (prefix << 24 | prefix & 0xFF_0000, 2)
            } else {
                (0, 0)
            };
            let known = text.len().min(count);
            let after = u32::MAX as u64 >> (8 * known);
            let (key, unknown) = if text.is_null() {
                (null, u32::MAX as u64)
            } else {
                let units = (units as u64 + 0x0101_0101) & !after;
                // a text that ends among the bytes has its end there too
                let is_whole = text.len() == known;
                (
                    ((VALUE as u64) << 32) + units,
                    if is_whole { after >> 8 } else { after },
                )
            };
            let key = key ^ flip;
            *word = if self.is_highest {
                key | unknown
            } else {
                key & !unknown
            } << 24;
        }
    }
}

/// What the bytes of a text are xored with, and the byte of a NULL before that.
fn flip_and_null(key: &Key) -> (u8, u8) {
    (
        if key.is_desc { u8::MAX } else { 0 },
        if key.is_null_moved {
            AFTER_VALUES
        } else {
            NULL
        },
    )
}

/// Writes `bytes`, and returns how many.
///
/// # Safety
/// There is room for them at `to`.
#[inline(always)]
unsafe fn put<const N: usize>(bytes: [u8; N], to: *mut u8) -> usize {
    // SAFETY: forwarded to the caller.
    unsafe { to.cast::<[u8; N]>().write_unaligned(bytes) };
    N
}

/// Writes a text whose `len` units take a byte each, those that `put_units` writes, and
/// returns its size.
///
/// # Safety
/// There is room for it at `to`, where bytes were written before.
#[inline(always)]
unsafe fn put_text(len: usize, flip: u8, to: *mut u8, put_units: impl FnOnce(&mut [u8])) -> usize {
    // SAFETY: forwarded to the caller.
    unsafe {
        put([VALUE ^ flip], to);
        put_units(slice::from_raw_parts_mut(to.add(1), len));
        put([END ^ flip], to.add(1 + len));
    }
    len + 2
}

/// The bytes of a VARCHAR in a key.
#[derive(Copy, Clone)]
struct Encode {
    flip: u8,
}

impl MapBytes for Encode {
    #[inline(always)]
    fn map<const N: usize>(self, bytes: [u8; N]) -> [u8; N] {
        let bytes = Simd::from_array(bytes) + Simd::splat(1);
        (bytes ^ Simd::splat(self.flip)).to_array()
    }
}

/// Whether `units` hold a byte from [`FIRST_HIGH`] on.
#[inline(always)]
fn has_high(units: &[u8]) -> bool {
    units
        .iter()
        .fold(false, |has, &unit| has | (unit >= FIRST_HIGH))
}

/// Writes a text of any bytes, and returns its size.
///
/// # Safety
/// There is room at `to` for [`HIGH_BYTES`] per unit, and for two units more.
unsafe fn put_high_text(units: &[u8], flip: u8, to: *mut u8) -> usize {
    let mut size = 0;
    let mut append = |byte: u8| {
        // SAFETY: forwarded to the caller, as no unit takes more.
        unsafe { put([byte ^ flip], to.add(size)) };
        size += 1;
    };
    append(VALUE);
    for &unit in units {
        if unit < FIRST_HIGH {
            append(unit + 1);
        } else {
            append(HIGH);
            append(unit);
        }
    }
    append(END);
    size
}

/// Writes a text of any UTF-16 units, and returns its size.
///
/// # Safety
/// There is room at `to` for [`WIDE_BYTES`] per unit, and for two units more.
unsafe fn put_wide_text(units: &[[u8; 2]], flip: u8, to: *mut u8) -> usize {
    let mut size = 0;
    let mut append = |bytes: [u8; WIDE_BYTES], count: usize| {
        // SAFETY: forwarded to the caller, as no unit takes more.
        unsafe { put(bytes.map(|byte| byte ^ flip), to.add(size)) };
        size += count;
    };
    append([VALUE, 0, 0], 1);
    for &[low, high] in units {
        if high == 0 && low < 0x80 {
            append([low + 1, 0, 0], 1);
        } else {
            append([WIDE, high, low], WIDE_BYTES);
        }
    }
    append([END, 0, 0], 1);
    size
}

/// The bytes of the key of a text, which `key` begins with, and takes them off it.
/// `is_wide` tells that the units of the text are those of UTF-16.
pub fn text_len(key: &mut impl Iterator<Item = u8>, is_wide: bool, is_desc: bool) -> usize {
    let flip = if is_desc { u8::MAX } else { 0 };
    let mut key = key.map(|byte| byte ^ flip);
    if key.next() != Some(VALUE) {
        return 1;
    }
    let mut len = 2;
    while let Some(byte) = key.next().filter(|&byte| byte != END) {
        len += 1;
        if is_wide && byte == WIDE {
            // either byte of the unit may look like the end
            len += key.by_ref().take(2).count();
        }
    }
    len
}
