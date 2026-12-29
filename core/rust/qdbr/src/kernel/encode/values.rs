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

//! Output buffer writer, validated column readers, per-column caches, and
//! shared scalar value formatters (integers, floats, decimals, geohash, UUID,
//! IPv4, LONG256).

use crate::kernel::encode::datetime::{DayCache, DIGIT_PAIRS};
use crate::kernel::encode::escape::{write_csv_utf16, write_json_utf16, write_utf16_raw};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::ops::decimal::wide::{pow10, I256, U256};
use crate::kernel::expr::ops::text::format::{digits_of, float, integer, ipv4, short_digits};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::view::Utf16;
use crate::kernel::simd::Simd as Isa;
use std::ptr::copy_nonoverlapping;
use std::simd::{u32x16, u32x4, u32x8, u8x16};
use std::slice;

/// Safe, bounds-checked, zero-panic writer into a caller-provided raw byte buffer.
pub struct BufWriter {
    ptr: *mut u8,
    cap: usize,
    pos: usize,
    row_ends: *mut u32,
    row_ends_base: u32,
}

impl BufWriter {
    /// Creates a writer over `[ptr, ptr + cap)` that also records each completed row's cumulative
    /// end offset (`row_ends_base + pos`) into `row_ends` when `row_ends` is non-null.
    ///
    /// # Safety
    /// When `cap > 0`, `ptr` points to `cap` writable bytes. When `row_ends` is non-null, it
    /// points to at least `max_rows` writable `u32` entries and `row_ends_base + cap <= i32::MAX`.
    #[inline(always)]
    pub unsafe fn new(ptr: *mut u8, cap: usize, row_ends: *mut u32, row_ends_base: u32) -> Self {
        Self { ptr, cap, pos: 0, row_ends, row_ends_base }
    }

    /// Records the cumulative byte end offset for completed row `row_idx` when row indexing is active.
    ///
    /// # Safety
    /// `row_idx` must be `< max_rows` validated when constructing this writer.
    #[inline(always)]
    pub unsafe fn record_row_end(&mut self, row_idx: usize) {
        if !self.row_ends.is_null() {
            // SAFETY: caller guarantees `row_idx < max_rows` and `row_ends_base + pos <= i32::MAX`.
            unsafe {
                *self.row_ends.add(row_idx) = self.row_ends_base + self.pos as u32;
            }
        }
    }

    /// Records cumulative byte end offsets for `count` contiguous fixed-length rows starting at
    /// `start_pos` in the output buffer using full-width SIMD arithmetic progressions.
    ///
    /// # Safety
    /// `start_idx + count` must be `<= max_rows` validated when constructing this writer.
    #[inline(always)]
    pub unsafe fn record_fixed_row_ends<I: Isa>(
        &mut self,
        _simd: I,
        start_idx: usize,
        count: usize,
        start_pos: usize,
        row_len: usize,
    ) {
        if self.row_ends.is_null() || count == 0 {
            return;
        }
        let mut base = self.row_ends_base + start_pos as u32;
        let step = row_len as u32;
        // SAFETY: caller guarantees `start_idx + count <= max_rows` and all offsets <= i32::MAX.
        let mut dst = unsafe { self.row_ends.add(start_idx) };
        let mut rem = count;
        if I::HAS_WIDE_BYTES && rem >= 16 {
            let ramp = u32x16::from_array([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]);
            let mut cur = u32x16::splat(base) + ramp * u32x16::splat(step);
            let inc = u32x16::splat(step.wrapping_mul(16));
            while rem >= 16 {
                // SAFETY: `rem >= 16` writable `u32` slots remain at `dst`.
                unsafe {
                    (dst as *mut u32x16).write_unaligned(cur);
                    dst = dst.add(16);
                }
                cur += inc;
                base = base.wrapping_add(step.wrapping_mul(16));
                rem -= 16;
            }
        }
        if (I::HAS_WIDE_BYTES || (cfg!(target_arch = "x86_64") && I::HAS_SHUFFLE)) && rem >= 8 {
            let ramp = u32x8::from_array([1, 2, 3, 4, 5, 6, 7, 8]);
            let mut cur = u32x8::splat(base) + ramp * u32x8::splat(step);
            let inc = u32x8::splat(step.wrapping_mul(8));
            while rem >= 8 {
                // SAFETY: `rem >= 8` writable `u32` slots remain at `dst`.
                unsafe {
                    (dst as *mut u32x8).write_unaligned(cur);
                    dst = dst.add(8);
                }
                cur += inc;
                base = base.wrapping_add(step.wrapping_mul(8));
                rem -= 8;
            }
        }
        if rem >= 4 {
            let ramp = u32x4::from_array([1, 2, 3, 4]);
            let mut cur = u32x4::splat(base) + ramp * u32x4::splat(step);
            let inc = u32x4::splat(step.wrapping_mul(4));
            while rem >= 4 {
                // SAFETY: `rem >= 4` writable `u32` slots remain at `dst`.
                unsafe {
                    (dst as *mut u32x4).write_unaligned(cur);
                    dst = dst.add(4);
                }
                cur += inc;
                base = base.wrapping_add(step.wrapping_mul(4));
                rem -= 4;
            }
        }
        for r in 0..rem {
            base = base.wrapping_add(step);
            // SAFETY: `r < rem` lies within `start_idx + count <= max_rows`.
            unsafe {
                *dst.add(r) = base;
            }
        }
    }

    #[inline(always)]
    pub fn pos(&self) -> usize {
        self.pos
    }

    #[inline(always)]
    pub fn set_pos(&mut self, pos: usize) {
        debug_assert!(pos <= self.cap);
        self.pos = pos;
    }

    #[inline(always)]
    pub fn remaining(&self) -> usize {
        self.cap - self.pos
    }

    /// Returns a writable pointer at the current offset if `n` bytes fit.
    #[inline(always)]
    pub fn reserve(&self, n: usize) -> Option<*mut u8> {
        if self.cap - self.pos >= n {
            // SAFETY: `self.pos + n <= self.cap`.
            Some(unsafe { self.ptr.add(self.pos) })
        } else {
            None
        }
    }

    /// Advances the write position by `n` bytes after writing through [`Self::reserve`].
    #[inline(always)]
    pub fn advance(&mut self, n: usize) {
        debug_assert!(self.pos + n <= self.cap);
        self.pos += n;
    }

    #[inline(always)]
    pub fn push_byte(&mut self, b: u8) -> bool {
        if self.pos < self.cap {
            // SAFETY: `self.pos < self.cap`.
            unsafe {
                *self.ptr.add(self.pos) = b;
            }
            self.pos += 1;
            true
        } else {
            false
        }
    }

    #[inline(always)]
    pub fn push_bytes(&mut self, bytes: &[u8]) -> bool {
        let len = bytes.len();
        if self.cap - self.pos >= len {
            // SAFETY: `self.pos + len <= self.cap`; `bytes` does not alias output buffer.
            unsafe {
                copy_nonoverlapping(bytes.as_ptr(), self.ptr.add(self.pos), len);
            }
            self.pos += len;
            true
        } else {
            false
        }
    }

    #[inline(always)]
    pub fn push_be16(&mut self, v: u16) -> bool {
        self.push_bytes(&v.to_be_bytes())
    }

    #[inline(always)]
    pub fn push_be32(&mut self, v: u32) -> bool {
        self.push_bytes(&v.to_be_bytes())
    }

    #[inline(always)]
    pub fn push_be64(&mut self, v: u64) -> bool {
        self.push_bytes(&v.to_be_bytes())
    }

    /// Writes a pre-swapped `u16` directly without re-swapping byte order.
    #[inline(always)]
    pub fn push_raw_u16(&mut self, v: u16) -> bool {
        if self.cap - self.pos >= 2 {
            // SAFETY: `self.pos + 2 <= self.cap`.
            unsafe {
                (self.ptr.add(self.pos) as *mut u16).write_unaligned(v);
            }
            self.pos += 2;
            true
        } else {
            false
        }
    }

    /// Writes a pre-swapped `u32` directly without re-swapping byte order.
    #[inline(always)]
    pub fn push_raw_u32(&mut self, v: u32) -> bool {
        if self.cap - self.pos >= 4 {
            // SAFETY: `self.pos + 4 <= self.cap`.
            unsafe {
                (self.ptr.add(self.pos) as *mut u32).write_unaligned(v);
            }
            self.pos += 4;
            true
        } else {
            false
        }
    }

    /// Writes a pre-swapped `u64` directly without re-swapping byte order.
    #[inline(always)]
    pub fn push_raw_u64(&mut self, v: u64) -> bool {
        if self.cap - self.pos >= 8 {
            // SAFETY: `self.pos + 8 <= self.cap`.
            unsafe {
                (self.ptr.add(self.pos) as *mut u64).write_unaligned(v);
            }
            self.pos += 8;
            true
        } else {
            false
        }
    }

    /// Writes a big-endian `u32` at an already-written offset `at`.
    #[inline(always)]
    pub fn patch_be32_at(&mut self, at: usize, v: u32) {
        debug_assert!(at + 4 <= self.cap);
        let bytes = v.to_be_bytes();
        // SAFETY: `at + 4 <= self.cap`.
        unsafe {
            copy_nonoverlapping(bytes.as_ptr(), self.ptr.add(at), 4);
        }
    }
}

/// Direct-mapped cache of already-encoded UTF-8 bytes for a SYMBOL column.
///
/// Key `k` hashes to slot `k as usize & (SYM_CACHE_SLOTS - 1)`. Only symbols
/// whose encoded form fits in [`SYM_CACHE_MAX_BYTES`] are cached; longer symbols
/// encode directly from the dictionary.
pub const SYM_CACHE_SLOTS: usize = 64;
const SYM_CACHE_MAX_BYTES: usize = 24;

#[derive(Copy, Clone)]
struct SymCacheSlot {
    key: i32,
    len: u8,
    bytes: [u8; SYM_CACHE_MAX_BYTES],
}

impl SymCacheSlot {
    const EMPTY: Self = Self {
        key: i32::MIN,
        len: 0,
        bytes: [0u8; SYM_CACHE_MAX_BYTES],
    };
}

#[derive(Copy, Clone)]
pub struct SymCache {
    slots: [SymCacheSlot; SYM_CACHE_SLOTS],
}

impl SymCache {
    pub const fn new() -> Self {
        Self { slots: [SymCacheSlot::EMPTY; SYM_CACHE_SLOTS] }
    }

    /// Looks up `key` in the cache; on hit returns the pre-encoded byte slice.
    #[inline(always)]
    pub fn get(&self, key: i32) -> Option<&[u8]> {
        let slot = &self.slots[(key as usize) & (SYM_CACHE_SLOTS - 1)];
        if slot.key == key {
            Some(&slot.bytes[..slot.len as usize])
        } else {
            None
        }
    }

    /// Stores `encoded` for `key` if it fits within [`SYM_CACHE_MAX_BYTES`].
    #[inline(always)]
    pub fn insert(&mut self, key: i32, encoded: &[u8]) {
        if encoded.len() <= SYM_CACHE_MAX_BYTES {
            let slot = &mut self.slots[(key as usize) & (SYM_CACHE_SLOTS - 1)];
            slot.key = key;
            slot.len = encoded.len() as u8;
            slot.bytes[..encoded.len()].copy_from_slice(encoded);
        }
    }
}

/// Maximum number of inline per-column caches held on the stack per `encode_batch` call.
pub const MAX_INLINE_SYM_CACHES: usize = 4;

/// How logical rows map to physical storage rows for one column.
#[derive(Copy, Clone)]
pub enum RowMap {
    /// Physical row is `start + logical_row`.
    Forward(usize),
    /// Physical row is always `row`.
    Constant(usize),
    /// Physical row is `start - logical_row`.
    Reverse(usize),
    /// Physical row is `*(index_ptr + logical_row * 4)`.
    Indexed { ptr: *const i32 },
}

impl RowMap {
    /// Resolves the physical row index for `logical_row`.
    ///
    /// # Safety
    /// For `Indexed`, `logical_row` lies within the caller-validated index array.
    #[inline(always)]
    pub unsafe fn physical_row(self, logical_row: usize) -> Option<usize> {
        match self {
            RowMap::Forward(start) => start.checked_add(logical_row),
            RowMap::Constant(row) => Some(row),
            RowMap::Reverse(start) => start.checked_sub(logical_row),
            RowMap::Indexed { ptr } => {
                // SAFETY: caller guarantees `logical_row` is within the index slice.
                let idx = unsafe { *ptr.add(logical_row) };
                usize::try_from(idx).ok()
            }
        }
    }
}

/// Validated, pre-decoded representation of one output column for batch encoding.
pub struct PreparedColumn {
    pub ty: SqlType,
    pub tag: u8,
    pub layout: i32,
    pub is_binary: bool,
    pub map: RowMap,
    pub data: *const u8,
    pub data_size: usize,
    pub aux: *const u8,
    pub aux_size: usize,
    pub symbols: Option<Symbols>,
    pub day_cache: DayCache,
    /// Index into the caller's inline `SymCache` pool, or `u8::MAX` if uncached.
    pub sym_cache_slot: u8,
    /// GeoHash bit count (0 for non-geohash).
    pub geohash_bits: u8,
    /// Decimal scale (0 for non-decimal).
    pub decimal_scale: u8,
}

/// Maximum supported DECIMAL scale (`Decimals.MAX_SCALE`).
pub const MAX_DECIMAL_SCALE: u32 = 76;

/// Checks whether a column type and layout are supported natively by the batch encoder.
///
/// Unsupported types (`ARRAY`, `BINARY`, `INTERVAL`, `RECORD`, `LONG128`, unknown tags)
/// return `false` so the caller falls back cleanly to the Java row path with identical
/// error handling and chunking semantics.
pub fn is_supported_column(desc: &ColumnDesc, is_pg: bool) -> bool {
    if desc.error_count > 0 {
        return false;
    }
    let ty = SqlType::of(desc.ty);
    let col_tag = ty.tag();
    if ty.is_decimal() && ty.decimal_scale() > MAX_DECIMAL_SCALE {
        return false;
    }
    let is_type_ok = match col_tag {
        tag::BOOLEAN
        | tag::BYTE
        | tag::SHORT
        | tag::CHAR
        | tag::INT
        | tag::LONG
        | tag::DATE
        | tag::TIMESTAMP
        | tag::FLOAT
        | tag::DOUBLE
        | tag::STRING
        | tag::VARCHAR
        | tag::SYMBOL
        | tag::LONG256
        | tag::UUID
        | tag::IPV4
        | tag::GEOBYTE
        | tag::GEOSHORT
        | tag::GEOINT
        | tag::GEOLONG
        | tag::DECIMAL8
        | tag::DECIMAL16
        | tag::DECIMAL32
        | tag::DECIMAL64
        | tag::DECIMAL128
        | tag::DECIMAL256
        | tag::NULL => true,
        tag::ARRAY_STRING => is_pg,
        // JSON and CSV render BINARY as `[]` / empty without touching bytes; PG enforces maxBlobSize.
        tag::BINARY | tag::RECORD => !is_pg,
        _ => false,
    };
    if !is_type_ok {
        return false;
    }
    if col_tag == tag::SYMBOL && desc.layout != layout::ABSENT && desc.symbols == 0 {
        return false;
    }
    match desc.layout {
        layout::ABSENT => true,
        layout::FIXED => !matches!(
            col_tag,
            tag::STRING | tag::ARRAY_STRING | tag::VARCHAR | tag::BINARY | tag::RECORD
        ),
        layout::VARCHAR | layout::VARCHAR_SLICE => col_tag == tag::VARCHAR,
        layout::STRING => col_tag == tag::STRING || (is_pg && col_tag == tag::ARRAY_STRING),
        layout::COMPACT => matches!(col_tag, tag::DECIMAL128 | tag::DECIMAL256),
        layout::DICT => {
            col_tag == tag::VARCHAR || (col_tag != tag::SYMBOL && fixed_width_of(col_tag).is_some())
        }
        // JSON/CSV ignore BINARY payload completely (always emit `[]` / empty).
        layout::BINARY => !is_pg && col_tag == tag::BINARY,
        _ => false,
    }
}

/// Fixed storage width in bytes for fixed-width SQL types, or `None` for variable-width / absent.
#[inline(always)]
pub const fn fixed_width_of(col_tag: u8) -> Option<usize> {
    match col_tag {
        tag::BOOLEAN | tag::BYTE | tag::GEOBYTE | tag::DECIMAL8 => Some(1),
        tag::SHORT | tag::CHAR | tag::GEOSHORT | tag::DECIMAL16 => Some(2),
        tag::INT | tag::FLOAT | tag::SYMBOL | tag::IPV4 | tag::GEOINT | tag::DECIMAL32 => Some(4),
        tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DOUBLE | tag::GEOLONG | tag::DECIMAL64 => {
            Some(8)
        }
        tag::UUID | tag::DECIMAL128 => Some(16),
        tag::LONG256 | tag::DECIMAL256 => Some(32),
        _ => None,
    }
}

/// Validates and builds a [`PreparedColumn`] from a [`ColumnDesc`] for rows `[start_row, end_row)`.
///
/// # Safety
/// The pointers inside `desc` must remain valid for the duration of the `encode_batch` call
/// and cover the byte sizes stated in `desc`.
pub unsafe fn prepare_column(
    desc: &ColumnDesc,
    is_binary: bool,
    start_row: usize,
    row_count: usize,
    sym_cache_count: &mut usize,
) -> KernelResult<PreparedColumn> {
    let ty = SqlType::of(desc.ty);
    let col_tag = ty.tag();
    if ty.is_decimal() && ty.decimal_scale() > MAX_DECIMAL_SCALE {
        return Err(KernelError::invalid(format!(
            "decimal scale exceeds maximum [scale={}]",
            ty.decimal_scale()
        )));
    }
    let end_row = start_row
        .checked_add(row_count)
        .ok_or_else(|| KernelError::invalid("column row range overflows usize"))?;
    let data_size = usize::try_from(desc.data_size)
        .map_err(|_| KernelError::invalid("column data_size overflows usize"))?;
    let aux_size = usize::try_from(desc.aux_size)
        .map_err(|_| KernelError::invalid("column aux_size overflows usize"))?;

    let map = if desc.layout == layout::ABSENT
        || col_tag == tag::NULL
        || col_tag == tag::BINARY
        || col_tag == tag::RECORD
    {
        RowMap::Constant(0)
    } else if desc.index != 0 {
        let index_ptr = desc.index as *const i32;
        if !(index_ptr as usize).is_multiple_of(align_of::<i32>()) {
            return Err(KernelError::invalid("misaligned column index pointer"));
        }
        RowMap::Indexed { ptr: index_ptr }
    } else {
        match desc.identity_step {
            0 => {
                let row = usize::try_from(desc.identity_start).map_err(|_| {
                    KernelError::invalid("negative constant identity_start in column")
                })?;
                RowMap::Constant(row)
            }
            1 => {
                let start = usize::try_from(desc.identity_start).map_err(|_| {
                    KernelError::invalid("negative forward identity_start in column")
                })?;
                RowMap::Forward(start)
            }
            -1 => {
                let start = usize::try_from(desc.identity_start).map_err(|_| {
                    KernelError::invalid("negative reverse identity_start in column")
                })?;
                if row_count > 0 && end_row - 1 > start {
                    return Err(KernelError::invalid(
                        "reverse identity mapping underflows 0",
                    ));
                }
                RowMap::Reverse(start)
            }
            step => {
                return Err(KernelError::invalid(format!(
                    "unsupported identity_step {step}"
                )));
            }
        }
    };

    // Validate pointers for all layouts (including Indexed) and bounds for non-indexed mappings.
    if row_count > 0
        && desc.layout != layout::ABSENT
        && col_tag != tag::NULL
        && col_tag != tag::BINARY
        && col_tag != tag::RECORD
    {
        match desc.layout {
            layout::FIXED | layout::COMPACT => {
                if desc.data == 0 {
                    return Err(KernelError::invalid("fixed column data pointer is null"));
                }
            }
            layout::VARCHAR | layout::VARCHAR_SLICE | layout::STRING => {
                if desc.aux == 0 {
                    return Err(KernelError::invalid("variable column aux pointer is null"));
                }
            }
            layout::DICT => {
                if desc.data == 0 {
                    return Err(KernelError::invalid("dict codes pointer is null"));
                }
                if aux_size > 0 && desc.aux == 0 {
                    return Err(KernelError::invalid("dict aux pointer is null"));
                }
            }
            _ => {}
        }
        let max_phys = match map {
            RowMap::Forward(start) => Some(
                start
                    .checked_add(end_row - 1)
                    .ok_or_else(|| KernelError::invalid("forward row index overflows usize"))?,
            ),
            RowMap::Constant(row) => Some(row),
            RowMap::Reverse(start) => Some(start.saturating_sub(start_row)),
            RowMap::Indexed { .. } => None,
        };
        if let Some(max_row) = max_phys {
            validate_physical_row(desc, col_tag, data_size, aux_size, max_row)?;
        }
    }

    let symbols = if col_tag == tag::SYMBOL && desc.layout != layout::ABSENT {
        if desc.layout == layout::DICT {
            return Err(KernelError::invalid("SYMBOL column cannot use DICT layout"));
        }
        if desc.symbols == 0 {
            return Err(KernelError::invalid(
                "missing symbol dictionary pointer for SYMBOL column",
            ));
        }
        // SAFETY: forwarded to caller; `Symbols::at` validates descriptor layout.
        let resolved = unsafe { Symbols::at(desc.symbols)? };
        if resolved.is_none() {
            return Err(KernelError::invalid(
                "missing symbol dictionary for SYMBOL column",
            ));
        }
        resolved
    } else {
        None
    };

    let sym_cache_slot = if col_tag == tag::SYMBOL
        && symbols.is_some()
        && *sym_cache_count < MAX_INLINE_SYM_CACHES
    {
        let slot = *sym_cache_count as u8;
        *sym_cache_count += 1;
        slot
    } else {
        u8::MAX
    };

    Ok(PreparedColumn {
        ty,
        tag: col_tag,
        layout: desc.layout,
        is_binary,
        map,
        data: desc.data as *const u8,
        data_size,
        aux: desc.aux as *const u8,
        aux_size,
        symbols,
        day_cache: DayCache::new(),
        sym_cache_slot,
        geohash_bits: ty.geohash_bits().unwrap_or(0) as u8,
        decimal_scale: if ty.is_decimal() {
            ty.decimal_scale() as u8
        } else {
            0
        },
    })
}

fn validate_physical_row(
    desc: &ColumnDesc,
    col_tag: u8,
    data_size: usize,
    aux_size: usize,
    max_row: usize,
) -> KernelResult<()> {
    let count = max_row
        .checked_add(1)
        .ok_or_else(|| KernelError::invalid("physical row count overflow"))?;
    match desc.layout {
        layout::FIXED => {
            let width = fixed_width_of(col_tag)
                .ok_or_else(|| KernelError::invalid("unexpected fixed layout for var-size type"))?;
            let needed = count
                .checked_mul(width)
                .ok_or_else(|| KernelError::invalid("column byte size overflow"))?;
            if desc.data == 0 || needed > data_size {
                return Err(KernelError::invalid("fixed column data out of bounds"));
            }
        }
        layout::COMPACT => {
            let needed = count
                .checked_mul(8)
                .ok_or_else(|| KernelError::invalid("compact decimal byte size overflow"))?;
            if desc.data == 0 || needed > data_size {
                return Err(KernelError::invalid("compact decimal data out of bounds"));
            }
        }
        layout::VARCHAR | layout::VARCHAR_SLICE => {
            let needed = count
                .checked_mul(16)
                .ok_or_else(|| KernelError::invalid("varchar aux byte size overflow"))?;
            if desc.aux == 0 || needed > aux_size {
                return Err(KernelError::invalid("varchar aux out of bounds"));
            }
        }
        layout::STRING => {
            let needed = count
                .checked_mul(8)
                .ok_or_else(|| KernelError::invalid("string aux byte size overflow"))?;
            if desc.aux == 0 || needed > aux_size {
                return Err(KernelError::invalid("string aux out of bounds"));
            }
        }
        layout::DICT => {
            let needed = count
                .checked_mul(4)
                .ok_or_else(|| KernelError::invalid("dict codes byte size overflow"))?;
            if desc.data == 0 || needed > data_size {
                return Err(KernelError::invalid("dict codes out of bounds"));
            }
            if aux_size > 0 && desc.aux == 0 {
                return Err(KernelError::invalid("dict aux pointer is null"));
            }
        }
        _ => {}
    }
    Ok(())
}

impl PreparedColumn {
    /// Reads a fixed-width value `T` at `logical_row` from `LAYOUT_FIXED`, `LAYOUT_DICT`,
    /// or `LAYOUT_ABSENT` (returning `None` for absent or negative dict code).
    ///
    /// # Safety
    /// Column buffers remain live and valid for the call.
    #[inline(always)]
    pub unsafe fn read_fixed<T: Copy>(&self, logical_row: usize) -> KernelResult<Option<T>> {
        if self.layout == layout::ABSENT {
            return Ok(None);
        }
        // SAFETY: caller validates index bounds.
        let phys = unsafe { self.map.physical_row(logical_row) }
            .ok_or_else(|| KernelError::invalid("negative or overflowing row index"))?;
        let width = size_of::<T>();
        if self.layout == layout::DICT {
            let code_off = phys
                .checked_mul(4)
                .filter(|&o| o.checked_add(4).is_some_and(|e| e <= self.data_size))
                .ok_or_else(|| KernelError::invalid("dict code index out of bounds"))?;
            if self.data.is_null() {
                return Err(KernelError::invalid("dict codes pointer is null"));
            }
            // SAFETY: `code_off + 4 <= self.data_size` and `self.data` is non-null.
            let code = unsafe { (self.data.add(code_off) as *const i32).read_unaligned() };
            if code < 0 {
                return Ok(None);
            }
            let val_off = (code as usize)
                .checked_mul(width)
                .filter(|&o| o.checked_add(width).is_some_and(|e| e <= self.aux_size))
                .ok_or_else(|| KernelError::invalid("dict value index out of bounds"))?;
            if self.aux.is_null() {
                return Err(KernelError::invalid("dict aux pointer is null"));
            }
            // SAFETY: `val_off + width <= self.aux_size` and `self.aux` is non-null.
            return Ok(Some(unsafe {
                (self.aux.add(val_off) as *const T).read_unaligned()
            }));
        }
        if matches!(self.map, RowMap::Indexed { .. }) {
            let off = phys
                .checked_mul(width)
                .filter(|&o| o.checked_add(width).is_some_and(|e| e <= self.data_size))
                .ok_or_else(|| KernelError::invalid("fixed row index out of bounds"))?;
            if self.data.is_null() {
                return Err(KernelError::invalid("fixed column data pointer is null"));
            }
            // SAFETY: `off + width <= self.data_size` and `self.data` is non-null.
            return Ok(Some(unsafe {
                (self.data.add(off) as *const T).read_unaligned()
            }));
        }
        // SAFETY: non-indexed mappings are bounds- and non-null-checked in `prepare_column`.
        Ok(Some(unsafe {
            (self.data.add(phys * width) as *const T).read_unaligned()
        }))
    }

    /// Reads a VARCHAR byte slice for `logical_row` across `LAYOUT_ABSENT`, `LAYOUT_VARCHAR`,
    /// `LAYOUT_VARCHAR_SLICE`, and `LAYOUT_DICT`. Returns `Ok(None)` for SQL NULL.
    ///
    /// # Safety
    /// Column buffers (and slice targets for `VARCHAR_SLICE`/`DICT`) stay live for `'a`.
    #[inline(always)]
    pub unsafe fn read_varchar<'a>(&self, logical_row: usize) -> KernelResult<Option<&'a [u8]>> {
        if self.layout == layout::ABSENT {
            return Ok(None);
        }
        // SAFETY: forwarded to caller.
        let phys = unsafe { self.map.physical_row(logical_row) }
            .ok_or_else(|| KernelError::invalid("negative or overflowing varchar row index"))?;
        match self.layout {
            layout::VARCHAR => {
                let entry_off = if matches!(self.map, RowMap::Indexed { .. }) {
                    phys.checked_mul(16)
                        .filter(|&o| o.checked_add(16).is_some_and(|e| e <= self.aux_size))
                        .ok_or_else(|| KernelError::invalid("varchar aux index out of bounds"))?
                } else {
                    phys * 16
                };
                if self.aux.is_null() {
                    return Err(KernelError::invalid("varchar aux pointer is null"));
                }
                // SAFETY: `entry_off + 16 <= self.aux_size` and `self.aux` is non-null.
                let entry = unsafe { self.aux.add(entry_off) };
                let low = unsafe { (entry as *const u32).read_unaligned() };
                let flags = low & 0xF;
                if flags & 4 != 0 {
                    return Ok(None);
                }
                if flags & 1 != 0 {
                    let len = ((low >> 4) & 0xF) as usize;
                    if len > 9 {
                        return Err(KernelError::invalid("corrupt inlined varchar length"));
                    }
                    // SAFETY: inlined bytes occupy `entry[1..1 + len]`, within the 16-byte entry.
                    return Ok(Some(unsafe { slice::from_raw_parts(entry.add(1), len) }));
                }
                let len = (low >> 4) as usize;
                if len == 0 {
                    return Ok(Some(&[]));
                }
                // 48-bit little-endian data offset occupies bytes 10..16 of the aux entry.
                // SAFETY: `entry + 8` reads 8 bytes inside the 16-byte entry.
                let hi = unsafe { (entry.add(8) as *const u64).read_unaligned() };
                let data_off = (hi >> 16) as usize;
                let end = data_off
                    .checked_add(len)
                    .filter(|&e| e <= self.data_size)
                    .ok_or_else(|| KernelError::invalid("varchar data offset out of bounds"))?;
                if self.data.is_null() {
                    return Err(KernelError::invalid("varchar data pointer is null"));
                }
                let _ = end;
                // SAFETY: `data_off + len <= self.data_size` and `self.data` is non-null.
                Ok(Some(unsafe {
                    slice::from_raw_parts(self.data.add(data_off), len)
                }))
            }
            layout::VARCHAR_SLICE => {
                let entry_off = if matches!(self.map, RowMap::Indexed { .. }) {
                    phys.checked_mul(16)
                        .filter(|&o| o.checked_add(16).is_some_and(|e| e <= self.aux_size))
                        .ok_or_else(|| KernelError::invalid("varchar slice index out of bounds"))?
                } else {
                    phys * 16
                };
                if self.aux.is_null() {
                    return Err(KernelError::invalid("varchar slice aux pointer is null"));
                }
                // SAFETY: `entry_off + 16 <= self.aux_size` and `self.aux` is non-null.
                unsafe { read_varchar_slice_entry(self.aux.add(entry_off)) }
            }
            layout::DICT => {
                let code_off = if matches!(self.map, RowMap::Indexed { .. }) {
                    phys.checked_mul(4)
                        .filter(|&o| o.checked_add(4).is_some_and(|e| e <= self.data_size))
                        .ok_or_else(|| KernelError::invalid("varchar dict code out of bounds"))?
                } else {
                    phys * 4
                };
                if self.data.is_null() {
                    return Err(KernelError::invalid("varchar dict codes pointer is null"));
                }
                // SAFETY: `code_off + 4 <= self.data_size` and `self.data` is non-null.
                let code = unsafe { (self.data.add(code_off) as *const i32).read_unaligned() };
                if code < 0 {
                    return Ok(None);
                }
                let off = (code as usize)
                    .checked_mul(16)
                    .filter(|&o| o.checked_add(16).is_some_and(|e| e <= self.aux_size))
                    .ok_or_else(|| KernelError::invalid("varchar dict aux out of bounds"))?;
                if self.aux.is_null() {
                    return Err(KernelError::invalid("varchar dict aux pointer is null"));
                }
                // SAFETY: `off + 16 <= self.aux_size` and `self.aux` is non-null.
                unsafe { read_varchar_slice_entry(self.aux.add(off)) }
            }
            _ => Err(KernelError::invalid("unexpected layout for VARCHAR")),
        }
    }

    /// Reads a STRING (`&[[u8; 2]]` UTF-16LE units) for `logical_row`. Returns `Ok(None)` for NULL.
    ///
    /// # Safety
    /// Column buffers remain live for `'a`.
    #[inline(always)]
    pub unsafe fn read_string<'a>(
        &self,
        logical_row: usize,
    ) -> KernelResult<Option<&'a [[u8; 2]]>> {
        if self.layout == layout::ABSENT {
            return Ok(None);
        }
        // SAFETY: forwarded to caller.
        let phys = unsafe { self.map.physical_row(logical_row) }
            .ok_or_else(|| KernelError::invalid("negative or overflowing string row index"))?;
        let aux_off = if matches!(self.map, RowMap::Indexed { .. }) {
            phys.checked_mul(8)
                .filter(|&o| o.checked_add(8).is_some_and(|e| e <= self.aux_size))
                .ok_or_else(|| KernelError::invalid("string aux index out of bounds"))?
        } else {
            phys * 8
        };
        if self.aux.is_null() {
            return Err(KernelError::invalid("string aux pointer is null"));
        }
        // SAFETY: `aux_off + 8 <= self.aux_size` and `self.aux` is non-null.
        let offset = unsafe { (self.aux.add(aux_off) as *const u64).read_unaligned() } as usize;
        let len_end = offset
            .checked_add(4)
            .filter(|&e| e <= self.data_size)
            .ok_or_else(|| KernelError::invalid("string header offset out of bounds"))?;
        if self.data.is_null() {
            return Err(KernelError::invalid("string data pointer is null"));
        }
        // SAFETY: `offset + 4 <= self.data_size`.
        let char_len = unsafe { (self.data.add(offset) as *const i32).read_unaligned() };
        if char_len < 0 {
            return Ok(None);
        }
        let char_len = char_len as usize;
        let byte_len = char_len
            .checked_mul(2)
            .and_then(|b| len_end.checked_add(b))
            .filter(|&e| e <= self.data_size)
            .ok_or_else(|| KernelError::invalid("string payload out of bounds"))?;
        let _ = byte_len;
        // SAFETY: `len_end + char_len * 2 <= self.data_size`.
        Ok(Some(unsafe {
            slice::from_raw_parts(self.data.add(len_end) as *const [u8; 2], char_len)
        }))
    }

    /// Reads the integer key of a SYMBOL column at `logical_row` (`< 0` for NULL).
    ///
    /// # Safety
    /// Column buffers remain live.
    #[inline(always)]
    pub unsafe fn read_symbol_key(&self, logical_row: usize) -> KernelResult<i32> {
        // SAFETY: forwarded to caller.
        match unsafe { self.read_fixed::<i32>(logical_row)? } {
            Some(key) => Ok(key),
            None => Ok(qdb_core::col_type::nulls::SYMBOL),
        }
    }
}

#[inline(always)]
unsafe fn read_varchar_slice_entry<'a>(entry: *const u8) -> KernelResult<Option<&'a [u8]>> {
    // SAFETY: caller guarantees 16 readable bytes at `entry`.
    let [low, address] = unsafe { (entry as *const [u64; 2]).read_unaligned() };
    if low & 4 != 0 {
        return Ok(None);
    }
    let size = (low as u32 >> 4) as usize;
    if size == 0 {
        return Ok(Some(&[]));
    }
    if address == 0 {
        return Err(KernelError::invalid("varchar slice address is null"));
    }
    // SAFETY: caller guarantees slice memory is live and readable for `size` bytes.
    Ok(Some(unsafe {
        slice::from_raw_parts(address as *const u8, size)
    }))
}

/// Writes a SYMBOL's encoded UTF-8 bytes directly into `out`, using `sym_caches` when available.
///
/// `mode`: 0 = raw UTF-8 (PG), 1 = CSV-escaped UTF-8 (without quotes), 2 = JSON-escaped UTF-8 (without quotes).
/// Returns `Ok(Some(true))` on non-null written, `Ok(Some(false))` on buffer overflow,
/// `Ok(None)` when symbol is SQL NULL.
///
/// # Safety
/// The symbol dictionary backing `col` must remain live.
#[inline(always)]
pub unsafe fn write_symbol<I: Isa, const MODE: u8>(
    simd: I,
    col: &PreparedColumn,
    logical_row: usize,
    sym_caches: &mut [SymCache; MAX_INLINE_SYM_CACHES],
    out: &mut BufWriter,
) -> KernelResult<Option<bool>> {
    // SAFETY: forwarded to caller.
    let key = unsafe { col.read_symbol_key(logical_row)? };
    if key < 0 {
        return Ok(None);
    }
    let Some(symbols) = col.symbols else {
        return Err(KernelError::invalid(
            "missing symbol dictionary for non-null SYMBOL key",
        ));
    };
    let slot_idx = col.sym_cache_slot as usize;
    if slot_idx < MAX_INLINE_SYM_CACHES {
        if let Some(cached) = sym_caches[slot_idx].get(key) {
            return Ok(Some(out.push_bytes(cached)));
        }
    }
    // SAFETY: forwarded to caller.
    let view = unsafe { symbols.text(key)? };
    if view.is_null() {
        return Ok(None);
    }
    // SAFETY: dictionary view holds valid UTF-16 units.
    let units = unsafe { view.units::<Utf16>() };
    let start = out.pos();
    let ok = match MODE {
        0 => write_utf16_raw(simd, units, out),
        1 => write_csv_utf16(simd, units, out),
        _ => write_json_utf16(simd, units, out),
    };
    if !ok {
        return Ok(Some(false));
    }
    if slot_idx < MAX_INLINE_SYM_CACHES {
        let written = out.pos() - start;
        if written <= SYM_CACHE_MAX_BYTES {
            // SAFETY: `[start..start + written]` was just written to `out`.
            let slice = unsafe { slice::from_raw_parts(out.ptr.add(start), written) };
            sym_caches[slot_idx].insert(key, slice);
        }
    }
    Ok(Some(true))
}

/// Branchless SWAR 8-digit ASCII encoder for `value < 100_000_000`.
#[inline(always)]
fn swar_eight_ascii(value: u64) -> u64 {
    let hi4 = value / 10_000;
    let lo4 = value - hi4 * 10_000;
    let halves = hi4 | (lo4 << 32);
    let hundreds = ((halves * 10_486) >> 20) & 0x0000_007F_0000_007F;
    let pairs = hundreds | ((halves - hundreds * 100) << 16);
    let tens = ((pairs * 103) >> 10) & 0x000F_000F_000F_000F;
    (tens | ((pairs - tens * 10) << 8)) | u64::from_le_bytes([b'0'; 8])
}

/// Writes an `i64` in decimal directly into `out` via branchless SWAR 8-digit stores.
#[inline(always)]
pub fn write_i64(value: i64, out: &mut BufWriter) -> bool {
    const EIGHT: u64 = 100_000_000;
    const SIXTEEN: u64 = 10_000_000_000_000_000;

    if let Some(dst) = out.reserve(24) {
        let mut at = 0usize;
        let abs = if value < 0 {
            // SAFETY: `dst` has 24 writable bytes.
            unsafe {
                *dst = b'-';
            }
            at = 1;
            value.unsigned_abs()
        } else {
            value as u64
        };
        if abs < EIGHT {
            let (word, n) = short_digits(abs);
            // SAFETY: `at + 8 <= 24`.
            unsafe {
                (dst.add(at) as *mut u64).write_unaligned(word);
            }
            out.advance(at + n);
            return true;
        }
        if abs < SIXTEEN {
            let hi = abs / EIGHT;
            let lo = abs - hi * EIGHT;
            let (hi_word, hi_n) = short_digits(hi);
            let lo_word = swar_eight_ascii(lo);
            // SAFETY: `at + hi_n + 8 <= 1 + 8 + 8 = 17 <= 24`.
            unsafe {
                (dst.add(at) as *mut u64).write_unaligned(hi_word);
                (dst.add(at + hi_n) as *mut u64).write_unaligned(lo_word);
            }
            out.advance(at + hi_n + 8);
            return true;
        }
        let hi = abs / SIXTEEN;
        let rem = abs - hi * SIXTEEN;
        let mid = rem / EIGHT;
        let lo = rem - mid * EIGHT;
        let (hi_word, hi_n) = short_digits(hi);
        let mid_word = swar_eight_ascii(mid);
        let lo_word = swar_eight_ascii(lo);
        // SAFETY: `at + hi_n + 16 <= 1 + 4 + 16 = 21 <= 24`.
        unsafe {
            (dst.add(at) as *mut u64).write_unaligned(hi_word);
            (dst.add(at + hi_n) as *mut u64).write_unaligned(mid_word);
            (dst.add(at + hi_n + 8) as *mut u64).write_unaligned(lo_word);
        }
        out.advance(at + hi_n + 16);
        return true;
    }
    let text = integer(value);
    out.push_bytes(text.as_bytes())
}

/// Writes an `i32` in decimal directly into `out` via branchless SWAR 8-digit stores.
#[inline(always)]
pub fn write_i32(value: i32, out: &mut BufWriter) -> bool {
    if (0..10_000).contains(&value) {
        let v = value as usize;
        if v < 10 {
            return out.push_byte(b'0' + v as u8);
        }
        if v < 100 {
            return out.push_bytes(&DIGIT_PAIRS[2 * v..2 * v + 2]);
        }
        let hi = v / 100;
        let lo = v - hi * 100;
        if v < 1000 {
            let bytes = [
                b'0' + hi as u8,
                DIGIT_PAIRS[2 * lo],
                DIGIT_PAIRS[2 * lo + 1],
            ];
            return out.push_bytes(&bytes);
        }
        let bytes = [
            DIGIT_PAIRS[2 * hi],
            DIGIT_PAIRS[2 * hi + 1],
            DIGIT_PAIRS[2 * lo],
            DIGIT_PAIRS[2 * lo + 1],
        ];
        return out.push_bytes(&bytes);
    }
    write_i64(value as i64, out)
}

/// Writes a finite `f64` using JDK-exact shortest representation (`Numbers.append(sink, double)`).
#[inline(always)]
pub fn write_f64_finite(value: f64, out: &mut BufWriter) -> bool {
    let text = float(value, value.is_sign_negative());
    out.push_bytes(text.as_bytes())
}

/// Writes a finite `f32` using JDK-exact shortest representation (`Numbers.append(sink, float)`).
#[inline(always)]
pub fn write_f32_finite(value: f32, out: &mut BufWriter) -> bool {
    let text = float(value, value.is_sign_negative());
    out.push_bytes(text.as_bytes())
}

/// Writes a non-null IPv4 address (`a.b.c.d`) into `out`.
#[inline(always)]
pub fn write_ipv4(addr: u32, out: &mut BufWriter) -> bool {
    let text = ipv4(addr);
    out.push_bytes(text.as_bytes())
}

/// Writes a non-null UUID (`xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`) into `out`.
#[inline(always)]
pub fn write_uuid<I: Isa>(simd: I, lo: u64, hi: u64, out: &mut BufWriter) -> bool {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let Some(dst) = out.reserve(36) else {
        return false;
    };
    let hi_bytes = hi.to_be_bytes();
    let lo_bytes = lo.to_be_bytes();
    if I::HAS_SHUFFLE {
        let mut raw = [0u8; 16];
        raw[..8].copy_from_slice(&hi_bytes);
        raw[8..].copy_from_slice(&lo_bytes);
        let bytes = u8x16::from_array(raw);
        let lut = u8x16::from_array(*HEX);
        let hi_hex = simd.shuffle(lut, bytes >> u8x16::splat(4));
        let lo_hex = simd.shuffle(lut, bytes & u8x16::splat(0x0F));
        let (first16, second16) = hi_hex.interleave(lo_hex);
        let f = first16.to_array();
        let s = second16.to_array();
        // SAFETY: `dst` has >= 36 writable bytes; each segment lies within `0..36`.
        unsafe {
            copy_nonoverlapping(f.as_ptr(), dst, 8);
            *dst.add(8) = b'-';
            copy_nonoverlapping(f.as_ptr().add(8), dst.add(9), 4);
            *dst.add(13) = b'-';
            copy_nonoverlapping(f.as_ptr().add(12), dst.add(14), 4);
            *dst.add(18) = b'-';
            copy_nonoverlapping(s.as_ptr(), dst.add(19), 4);
            *dst.add(23) = b'-';
            copy_nonoverlapping(s.as_ptr().add(4), dst.add(24), 12);
        }
        out.advance(36);
        return true;
    }
    let mut buf = [0u8; 36];
    let mut p = 0usize;
    for (idx, &b) in hi_bytes.iter().enumerate() {
        if idx == 4 || idx == 6 {
            buf[p] = b'-';
            p += 1;
        }
        buf[p] = HEX[(b >> 4) as usize];
        buf[p + 1] = HEX[(b & 0xF) as usize];
        p += 2;
    }
    buf[p] = b'-';
    p += 1;
    for (idx, &b) in lo_bytes.iter().enumerate() {
        if idx == 2 {
            buf[p] = b'-';
            p += 1;
        }
        buf[p] = HEX[(b >> 4) as usize];
        buf[p + 1] = HEX[(b & 0xF) as usize];
        p += 2;
    }
    // SAFETY: `dst` has >= 36 bytes.
    unsafe {
        copy_nonoverlapping(buf.as_ptr(), dst, 36);
    }
    out.advance(36);
    true
}

/// Writes a non-null LONG256 (`0x...`, whole-byte hex matching `Numbers.appendLong256`) into `out`.
#[inline(always)]
pub fn write_long256(words: [u64; 4], out: &mut BufWriter) -> bool {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut all = [0u8; 66];
    all[0] = b'0';
    all[1] = b'x';
    // Find highest non-zero word (stored low-first: w0, w1, w2, w3).
    let top_word = if words[3] != 0 {
        3
    } else if words[2] != 0 {
        2
    } else if words[1] != 0 {
        1
    } else {
        0
    };
    let top_val = words[top_word];
    if top_word == 0 && top_val == 0 {
        return out.push_bytes(b"0x00");
    }
    let top_bits = 64 - top_val.leading_zeros() as usize;
    let top_bytes = top_bits.div_ceil(8);
    let total_bytes = top_word * 8 + top_bytes;
    let total_len = 2 + total_bytes * 2;
    let mut p = 2usize;
    let top_be = top_val.to_be_bytes();
    for &b in &top_be[8 - top_bytes..] {
        all[p] = HEX[(b >> 4) as usize];
        all[p + 1] = HEX[(b & 0xF) as usize];
        p += 2;
    }
    let mut w = top_word;
    while w > 0 {
        w -= 1;
        for &b in &words[w].to_be_bytes() {
            all[p] = HEX[(b >> 4) as usize];
            all[p + 1] = HEX[(b & 0xF) as usize];
            p += 2;
        }
    }
    out.push_bytes(&all[..total_len])
}

const GEOHASH_BASE32: &[u8; 32] = b"0123456789bcdefghjkmnpqrstuvwxyz";

/// Writes a non-null GeoHash value matching `GeoHashes.appendCharsUnsafe` (when `bits % 5 == 0`)
/// or `GeoHashes.appendBinaryStringUnsafe` (otherwise).
#[inline(always)]
pub fn write_geohash(value: i64, bits: u8, out: &mut BufWriter) -> bool {
    let bits = bits as usize;
    if bits == 0 || bits > 60 {
        return true;
    }
    let v = value as u64;
    if bits.is_multiple_of(5) {
        let chars = bits / 5;
        let mut buf = [0u8; 12];
        for (i, slot) in buf.iter_mut().enumerate().take(chars) {
            let shift = (chars - 1 - i) * 5;
            *slot = GEOHASH_BASE32[((v >> shift) & 0x1F) as usize];
        }
        out.push_bytes(&buf[..chars])
    } else {
        let mut buf = [0u8; 60];
        for (i, slot) in buf.iter_mut().enumerate().take(bits) {
            let shift = bits - 1 - i;
            *slot = b'0' + (((v >> shift) & 1) as u8);
        }
        out.push_bytes(&buf[..bits])
    }
}

/// Reads any DECIMAL8..256 (including `LAYOUT_COMPACT` and `LAYOUT_ABSENT`) as `(is_negative, U256)`
/// or `Ok(None)` for SQL NULL.
///
/// # Safety
/// Column buffers remain live.
#[inline(always)]
pub unsafe fn read_decimal_magnitude(
    col: &PreparedColumn,
    logical_row: usize,
) -> KernelResult<Option<(bool, U256)>> {
    if col.layout == layout::ABSENT {
        return Ok(None);
    }
    if col.layout == layout::COMPACT {
        // SAFETY: forwarded to caller.
        let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
            return Ok(None);
        };
        if v == i64::MIN {
            return Ok(None);
        }
        return Ok(Some((v < 0, U256::of(v.unsigned_abs() as u128))));
    }
    match col.tag {
        tag::DECIMAL8 => {
            let Some(v) = (unsafe { col.read_fixed::<i8>(logical_row)? }) else {
                return Ok(None);
            };
            if v == i8::MIN {
                return Ok(None);
            }
            Ok(Some((v < 0, U256::of(v.unsigned_abs() as u128))))
        }
        tag::DECIMAL16 => {
            let Some(v) = (unsafe { col.read_fixed::<i16>(logical_row)? }) else {
                return Ok(None);
            };
            if v == i16::MIN {
                return Ok(None);
            }
            Ok(Some((v < 0, U256::of(v.unsigned_abs() as u128))))
        }
        tag::DECIMAL32 => {
            let Some(v) = (unsafe { col.read_fixed::<i32>(logical_row)? }) else {
                return Ok(None);
            };
            if v == i32::MIN {
                return Ok(None);
            }
            Ok(Some((v < 0, U256::of(v.unsigned_abs() as u128))))
        }
        tag::DECIMAL64 => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(None);
            };
            if v == i64::MIN {
                return Ok(None);
            }
            Ok(Some((v < 0, U256::of(v.unsigned_abs() as u128))))
        }
        tag::DECIMAL128 => {
            // Stored high-word first: [hi, lo].
            let Some([hi, lo]) = (unsafe { col.read_fixed::<[u64; 2]>(logical_row)? }) else {
                return Ok(None);
            };
            let v = ((hi as u128) << 64 | lo as u128) as i128;
            if v == i128::MIN {
                return Ok(None);
            }
            let mag = v.unsigned_abs();
            Ok(Some((v < 0, U256 { hi: 0, lo: mag })))
        }
        tag::DECIMAL256 => {
            // Stored high-word first: [hh, hl, lh, ll].
            let Some(words) = (unsafe { col.read_fixed::<[u64; 4]>(logical_row)? }) else {
                return Ok(None);
            };
            let v = I256::of_words(words);
            if v.is_null() {
                return Ok(None);
            }
            Ok(Some((v.is_negative(), v.magnitude())))
        }
        _ => Err(KernelError::invalid("not a decimal column")),
    }
}

/// Extracts decimal ASCII digits of `magnitude` into the tail of a 95-byte buffer,
/// returning `(buffer, start_index)`.
#[inline(always)]
fn decimal_digits_of(magnitude: U256) -> ([u8; 95], usize) {
    const GROUP: usize = 19;
    let mut out = [b'0'; 95];
    if magnitude.hi == 0 && magnitude.lo <= u64::MAX as u128 {
        let (digits, first) = digits_of(magnitude.lo as u64);
        let slice = &digits[first..];
        let from = 95 - slice.len();
        out[from..].copy_from_slice(slice);
        return (out, from);
    }
    let mut from = 95usize;
    let mut left = magnitude;
    let p19 = pow10(GROUP as u32);
    for _ in 0..5 {
        let quotient = left.div_pow10(GROUP as u32);
        let group = left.wrapping_sub(quotient.wrapping_mul(p19));
        let (digits, first) = digits_of(group.lo as u64);
        let tail = &digits[digits.len() - GROUP..];
        from -= GROUP;
        out[from..from + GROUP].copy_from_slice(tail);
        left = quotient;
        if left.is_zero() {
            from += first.saturating_sub(digits.len() - GROUP);
            break;
        }
    }
    (out, from)
}

/// Writes a non-null decimal value as text matching `Decimals.appendNonNull`.
#[inline(always)]
pub fn write_decimal_text(
    is_negative: bool,
    magnitude: U256,
    scale: usize,
    out: &mut BufWriter,
) -> bool {
    let (buf, from) = decimal_digits_of(magnitude);
    let digits = &buf[from..];
    if is_negative && !out.push_byte(b'-') {
        return false;
    }
    if digits.len() > scale {
        let whole = digits.len() - scale;
        if !out.push_bytes(&digits[..whole]) {
            return false;
        }
        if scale > 0 && (!out.push_byte(b'.') || !out.push_bytes(&digits[whole..])) {
            return false;
        }
        true
    } else {
        let leading_zeros = scale - digits.len();
        if !out.push_bytes(b"0.") {
            return false;
        }
        if leading_zeros > 0 {
            let zeros = [b'0'; 80];
            if !out.push_bytes(&zeros[..leading_zeros.min(zeros.len())]) {
                return false;
            }
        }
        out.push_bytes(digits)
    }
}

/// Writes a non-null decimal value in PostgreSQL binary `NUMERIC` wire format
/// (including the 4-byte field length prefix), matching `PGUtils.outColBinDecimal`.
#[inline(always)]
pub fn write_decimal_pg_binary(
    is_negative: bool,
    magnitude: U256,
    scale: usize,
    out: &mut BufWriter,
) -> bool {
    const NUMERIC_POS: u16 = 0x0000;
    const NUMERIC_NEG: u16 = 0x4000;

    let sign = if is_negative {
        NUMERIC_NEG
    } else {
        NUMERIC_POS
    };
    if magnitude.is_zero() {
        // Length = 8 (4 shorts: ndigits=0, weight=0, sign, dscale).
        return out.push_be32(8)
            && out.push_be16(0)
            && out.push_be16(0)
            && out.push_be16(sign)
            && out.push_be16(scale as u16);
    }

    let (buf, from) = decimal_digits_of(magnitude);
    let digits = &buf[from..];

    // Split `digits` into whole digits and fractional digits (padded on the left with zeros if len < scale).
    let whole_digits = if digits.len() > scale {
        &digits[..digits.len() - scale]
    } else {
        &[]
    };
    let frac_leading_zeros = scale.saturating_sub(digits.len());
    let frac_digits = if digits.len() > scale {
        &digits[digits.len() - scale..]
    } else {
        digits
    };

    let mut groups = [0u16; 40];
    let mut ngroups = 0usize;
    let mut weight = 0i16;
    let mut is_writing = false;

    // Whole part in base-10000 groups from most significant to least significant.
    if !whole_digits.is_empty() {
        let n_whole_groups = whole_digits.len().div_ceil(4);
        let first_len = whole_digits.len() - (n_whole_groups - 1) * 4;
        let mut idx = 0usize;
        for g in 0..n_whole_groups {
            let chunk_len = if g == 0 { first_len } else { 4 };
            let mut val = 0u16;
            for _ in 0..chunk_len {
                val = val * 10 + (whole_digits[idx] - b'0') as u16;
                idx += 1;
            }
            if is_writing || val != 0 {
                if !is_writing {
                    is_writing = true;
                    weight = (n_whole_groups - 1 - g) as i16;
                }
                groups[ngroups] = val;
                ngroups += 1;
            }
        }
    }

    // Fractional part in base-10000 groups (padded on right to multiple of 4, matching `PGUtils`).
    let n_frac_groups = scale.div_ceil(4);
    for g in 0..n_frac_groups {
        let mut val = 0u16;
        for j in 0..4 {
            let pos = g * 4 + j;
            let d = if pos < frac_leading_zeros {
                0u16
            } else {
                let fi = pos - frac_leading_zeros;
                if fi < frac_digits.len() {
                    (frac_digits[fi] - b'0') as u16
                } else {
                    0u16
                }
            };
            val = val * 10 + d;
        }
        if is_writing || val != 0 {
            if !is_writing {
                is_writing = true;
                weight = -(g as i16) - 1;
            }
            groups[ngroups] = val;
            ngroups += 1;
        }
    }

    let type_len = (4 + ngroups) * 2;
    if out.remaining() < 4 + type_len {
        return false;
    }
    let _ = out.push_be32(type_len as u32);
    let _ = out.push_be16(ngroups as u16);
    let _ = out.push_be16(weight as u16);
    let _ = out.push_be16(sign);
    let _ = out.push_be16(scale as u16);
    for &g in &groups[..ngroups] {
        let _ = out.push_be16(g);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::{dispatch, Isa as SimdIsa, SimdTask, Tier};
    use crate::kernel::test_seed;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    #[test]
    fn record_fixed_row_ends_matches_scalar_across_tiers() {
        struct RecordTask<'a> {
            row_ends: &'a mut [u32],
            row_ends_base: u32,
            start_idx: usize,
            count: usize,
            start_pos: usize,
            row_len: usize,
        }
        impl SimdTask for RecordTask<'_> {
            type Output = ();
            #[inline(always)]
            fn run<S: Isa>(self, simd: S) {
                let mut buf = [0u8; 1];
                // SAFETY: `row_ends` is live and `start_idx + count <= row_ends.len()`.
                let mut writer = unsafe {
                    BufWriter::new(
                        buf.as_mut_ptr(),
                        buf.len(),
                        self.row_ends.as_mut_ptr(),
                        self.row_ends_base,
                    )
                };
                // SAFETY: caller ensures bounds.
                unsafe {
                    writer.record_fixed_row_ends(
                        simd,
                        self.start_idx,
                        self.count,
                        self.start_pos,
                        self.row_len,
                    );
                }
            }
        }

        const SENTINEL: u32 = 0xDEAD_BEEF;
        for &isa in SimdIsa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            for &start_idx in &[0usize, 1, 7, 13] {
                for &row_ends_base in &[0u32, 17, 4_096] {
                    for &start_pos in &[0usize, 5, 1_000] {
                        for &row_len in &[1usize, 4, 8, 17, 36] {
                            for count in [0usize, 1, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 70] {
                                let total = start_idx + count + 4;
                                let mut got = vec![SENTINEL; total];
                                let mut expected = vec![SENTINEL; total];
                                for r in 0..count {
                                    expected[start_idx + r] = row_ends_base
                                        .wrapping_add(start_pos as u32)
                                        .wrapping_add(((r + 1) * row_len) as u32);
                                }
                                dispatch(
                                    tier,
                                    RecordTask {
                                        row_ends: &mut got,
                                        row_ends_base,
                                        start_idx,
                                        count,
                                        start_pos,
                                        row_len,
                                    },
                                );
                                assert_eq!(
                                    got,
                                    expected,
                                    "isa={} start_idx={start_idx} count={count} row_len={row_len}",
                                    isa.name()
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn write_uuid_matches_hex_oracle_across_tiers() {
        struct UuidTask<'a> {
            lo: u64,
            hi: u64,
            buf: &'a mut [u8],
        }
        impl SimdTask for UuidTask<'_> {
            type Output = (bool, usize);
            #[inline(always)]
            fn run<S: Isa>(self, simd: S) -> (bool, usize) {
                // SAFETY: `self.buf` is live for the duration of `writer`.
                let mut writer = unsafe {
                    BufWriter::new(
                        self.buf.as_mut_ptr(),
                        self.buf.len(),
                        std::ptr::null_mut(),
                        0,
                    )
                };
                let ok = write_uuid(simd, self.lo, self.hi, &mut writer);
                (ok, writer.pos())
            }
        }

        fn format_oracle(lo: u64, hi: u64) -> String {
            let h = hi.to_be_bytes();
            let l = lo.to_be_bytes();
            format!(
                "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
                h[0], h[1], h[2], h[3],
                h[4], h[5],
                h[6], h[7],
                l[0], l[1],
                l[2], l[3], l[4], l[5], l[6], l[7],
            )
        }

        let mut rng = StdRng::seed_from_u64(test_seed());
        let mut cases = vec![
            (0u64, 0u64),
            (u64::MAX, u64::MAX),
            (0x0123_4567_89ab_cdef, 0xfedc_ba98_7654_3210),
            (0x0011_2233_4455_6677, 0x8899_aabb_ccdd_eeff),
        ];
        for _ in 0..100 {
            cases.push((rng.random(), rng.random()));
        }

        for &isa in SimdIsa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            for &(lo, hi) in &cases {
                let expected = format_oracle(lo, hi);
                let mut buf = [0xAAu8; 40];
                let (ok, written) = dispatch(tier, UuidTask { lo, hi, buf: &mut buf[..36] });
                assert!(ok, "isa={}", isa.name());
                assert_eq!(written, 36);
                assert_eq!(&buf[..36], expected.as_bytes(), "isa={}", isa.name());
                assert_eq!(&buf[36..], &[0xAA; 4]);
            }
            for short_cap in [0usize, 1, 15, 35] {
                let mut buf = vec![0x55u8; short_cap];
                let (ok, written) = dispatch(tier, UuidTask { lo: 1, hi: 2, buf: &mut buf });
                assert!(!ok, "isa={} short_cap={short_cap}", isa.name());
                assert_eq!(written, 0);
                assert!(buf.iter().all(|&b| b == 0x55));
            }
        }
    }
}
