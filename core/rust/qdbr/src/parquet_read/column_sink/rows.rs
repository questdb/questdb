//! The layouts in which a column stores values of variable length, and how rows are appended to them.

use crate::allocator::AcVec;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::parquet::error::{fmt_err, ParquetError, ParquetErrorReason, ParquetResult};
use crate::parquet_read::decode::make_room;
use crate::parquet_read::ColumnChunkBuffers;
use crate::parquet_write::varchar::{
    HEADER_FLAGS_WIDTH, HEADER_FLAG_ASCII, HEADER_FLAG_INLINED, HEADER_FLAG_NULL,
    LENGTH_LIMIT_BYTES, SLICE_NULL_HEADER, VARCHAR_MAX_BYTES_FULLY_INLINED,
    VARCHAR_MAX_COLUMN_SIZE,
};

/// Marks a VarcharSlice entry that holds the place of its value in the data of the column, and not
/// yet the address, see `fixup_varchar_slice_spill_pointers`: the high bit of the second 4 bytes,
/// which are zeros otherwise.
pub(crate) const SPILL_MARKER: u64 = 1 << 63;

/// How a column stores values of variable length.
pub trait VarLayout: Copy {
    type Entry: Copy;

    /// Whether the column starts `aux_vec` with a leading `0u64` end offset (STRING, BINARY).
    const HAS_LEADING_ZERO: bool = false;

    /// Whether the layout writes variable-length bytes into `buffers.data_vec`.
    const NEEDS_DATA_VEC: bool = true;

    /// Exclusive upper bound on `buffers.data_vec` byte length for this layout.
    const MAX_DATA_SIZE: usize = isize::MAX as usize;

    /// Makes room for `count` rows with values of about `bytes` bytes. Comes before the first row.
    fn reserve(
        self,
        buffers: &mut ColumnChunkBuffers,
        count: usize,
        bytes: usize,
    ) -> ParquetResult<()> {
        make_room(&mut buffers.aux_vec, count, size_of::<Self::Entry>())?;
        check_data_limit(buffers.data_vec.len(), bytes, Self::MAX_DATA_SIZE)?;
        make_room(&mut buffers.data_vec, bytes, 1)
    }

    /// Appends a value whose bytes lie in `tail[..size]`.
    ///
    /// # Safety
    /// No more rows are appended than `rows` has room for, and `size <= tail.len()`.
    unsafe fn push(
        self,
        rows: &mut VarRows<'_, Self::Entry>,
        tail: &[u8],
        size: usize,
    ) -> ParquetResult<()>;

    /// Appends a NULL.
    ///
    /// # Safety
    /// No more rows are appended than `rows` has room for.
    unsafe fn push_null(self, rows: &mut VarRows<'_, Self::Entry>) -> ParquetResult<()>;
}

/// Appends `count` NULLs.
pub fn push_nulls<L: VarLayout>(
    layout: L,
    buffers: &mut ColumnChunkBuffers,
    count: usize,
) -> ParquetResult<()> {
    let mut rows = VarRows::new::<L>(buffers, count)?;
    for _ in 0..count {
        // SAFETY: there is room for `count` rows.
        unsafe { layout.push_null(&mut rows)? };
    }
    rows.finish();
    Ok(())
}

/// VARCHAR. An entry has 16 bytes. The first 10 are the header byte, with the length in its upper
/// half, and a value of up to 9 bytes, or the header, 4 bytes, and the first 6 bytes of a longer
/// value, which lies in the data. The other 6 are the length of the data before the value.
#[derive(Clone, Copy, Debug)]
pub struct Varchar;

impl VarLayout for Varchar {
    type Entry = [u64; 2];
    const MAX_DATA_SIZE: usize = VARCHAR_MAX_COLUMN_SIZE;

    #[inline(always)]
    unsafe fn push(
        self,
        rows: &mut VarRows<'_, [u64; 2]>,
        tail: &[u8],
        size: usize,
    ) -> ParquetResult<()> {
        debug_assert!(size <= tail.len());
        debug_assert!(rows.data_len < VARCHAR_MAX_COLUMN_SIZE);
        let offset = (rows.data_len as u64) << 16;
        let entry = if size <= VARCHAR_MAX_BYTES_FULLY_INLINED {
            let [low, high] = if tail.len() >= 16 {
                // SAFETY: `tail.len() >= 16` guarantees 16 readable bytes within `tail`'s slice
                // provenance, and `size <= VARCHAR_MAX_BYTES_FULLY_INLINED` is in `FIRST_BYTES`.
                unsafe {
                    let [low, high] = tail.as_ptr().cast::<[u64; 2]>().read_unaligned();
                    let mask = FIRST_BYTES.get_unchecked(size);
                    [low & mask[0], high & mask[1]]
                }
            } else {
                // SAFETY: caller guarantees `size <= tail.len()`.
                first_bytes(unsafe { tail.get_unchecked(..size) })
            };
            let flags = HEADER_FLAG_INLINED | is_ascii(low | high) << 1;
            let header = (size as u64) << HEADER_FLAGS_WIDTH | flags as u64;
            [header | low << 8, low >> 56 | high << 8 | offset]
        } else {
            if size >= LENGTH_LIMIT_BYTES {
                return Err(too_long(size));
            }
            let to = rows.place::<Self>(size)?;
            // SAFETY: caller guarantees `size <= tail.len()`.
            let value = unsafe { tail.get_unchecked(..size) };
            // SAFETY: `to` has room for `size` bytes, does not overlap `value`, and `size > 9 >= 8`.
            let (prefix, is_ascii_flag) = unsafe {
                let prefix = value.as_ptr().cast::<u64>().read_unaligned();
                (prefix, copy_value(value, to, rows.tier))
            };
            let header = (size as u64) << HEADER_FLAGS_WIDTH | (is_ascii_flag << 1) as u64;
            rows.data_len += size;
            [header | prefix << 32, prefix >> 32 & 0xFFFF | offset]
        };
        // SAFETY: the caller counts the rows.
        unsafe { rows.push_entry(entry) };
        Ok(())
    }

    #[inline(always)]
    unsafe fn push_null(self, rows: &mut VarRows<'_, [u64; 2]>) -> ParquetResult<()> {
        debug_assert!(rows.data_len < VARCHAR_MAX_COLUMN_SIZE);
        let offset = (rows.data_len as u64) << 16;
        // SAFETY: the caller counts the rows.
        unsafe { rows.push_entry([HEADER_FLAG_NULL as u64, offset]) };
        Ok(())
    }
}

/// VarcharSlice: VARCHAR values that stay where they are. An entry has 16 bytes: the length and the
/// flags in 4, zeros in 4, and the address of the value.
#[derive(Clone, Copy, Debug)]
pub struct VarcharSlice {
    /// Whether all values of the column are ASCII.
    pub is_ascii: bool,
}

impl VarcharSlice {
    /// The first 8 bytes of the entry of a value.
    #[inline(always)]
    fn header(is_ascii: bool, size: usize) -> ParquetResult<u64> {
        if size >= LENGTH_LIMIT_BYTES {
            return Err(too_long(size));
        }
        let flags = HEADER_FLAG_INLINED | if is_ascii { HEADER_FLAG_ASCII } else { 0 };
        Ok((size as u64) << HEADER_FLAGS_WIDTH | flags as u64)
    }
}

impl VarLayout for VarcharSlice {
    type Entry = [u64; 2];
    const NEEDS_DATA_VEC: bool = false;

    fn reserve(
        self,
        buffers: &mut ColumnChunkBuffers,
        count: usize,
        _bytes: usize,
    ) -> ParquetResult<()> {
        make_room(&mut buffers.aux_vec, count, size_of::<[u64; 2]>())
    }

    #[inline(always)]
    unsafe fn push(
        self,
        rows: &mut VarRows<'_, [u64; 2]>,
        tail: &[u8],
        size: usize,
    ) -> ParquetResult<()> {
        debug_assert!(size <= tail.len());
        if size >= LENGTH_LIMIT_BYTES {
            return Err(too_long(size));
        }
        // SAFETY: caller guarantees `size <= tail.len()`.
        let value = unsafe { tail.get_unchecked(..size) };
        let is_ascii = self.is_ascii || crate::parquet_read::decoders::ascii::is_ascii_bytes(value);
        let header = Self::header(is_ascii, size)?;
        // SAFETY: the caller counts the rows.
        unsafe { rows.push_entry([header, tail.as_ptr() as u64]) };
        Ok(())
    }

    #[inline(always)]
    unsafe fn push_null(self, rows: &mut VarRows<'_, [u64; 2]>) -> ParquetResult<()> {
        // SAFETY: the caller counts the rows.
        unsafe { rows.push_entry([SLICE_NULL_HEADER as u64, 0]) };
        Ok(())
    }
}

/// Aux-only `VarcharSlice`: emits `[header_with_len_and_flags, 0]` without reading UTF-8 bytes
/// or retaining page buffers. Used by `Plain` and `DeltaByteArray` pages when downstream
/// operators inspect only nullability or byte length.
#[derive(Clone, Copy, Debug)]
pub struct VarcharSliceAuxOnly {
    /// Whether metadata guarantees all values of the column are ASCII.
    pub is_ascii: bool,
}

impl VarLayout for VarcharSliceAuxOnly {
    type Entry = [u64; 2];
    const NEEDS_DATA_VEC: bool = false;

    fn reserve(
        self,
        buffers: &mut ColumnChunkBuffers,
        count: usize,
        _bytes: usize,
    ) -> ParquetResult<()> {
        make_room(&mut buffers.aux_vec, count, size_of::<[u64; 2]>())
    }

    #[inline(always)]
    unsafe fn push(
        self,
        rows: &mut VarRows<'_, [u64; 2]>,
        _tail: &[u8],
        size: usize,
    ) -> ParquetResult<()> {
        let header = VarcharSlice::header(self.is_ascii || size == 0, size)?;
        // SAFETY: the caller counts the rows.
        unsafe { rows.push_entry([header, 0]) };
        Ok(())
    }

    #[inline(always)]
    unsafe fn push_null(self, rows: &mut VarRows<'_, [u64; 2]>) -> ParquetResult<()> {
        // SAFETY: the caller counts the rows.
        unsafe { rows.push_entry([SLICE_NULL_HEADER as u64, 0]) };
        Ok(())
    }
}

/// STRING. The data has the length in UTF-16 units, 4 bytes, and the units of a value, or -1 for a
/// NULL. An entry, 8 bytes, is the length of the data behind the row, and a zero lies before the first.
#[derive(Clone, Copy, Debug)]
pub struct Utf16;

impl VarLayout for Utf16 {
    type Entry = u64;
    const HAS_LEADING_ZERO: bool = true;

    fn reserve(
        self,
        buffers: &mut ColumnChunkBuffers,
        count: usize,
        bytes: usize,
    ) -> ParquetResult<()> {
        reserve_ends(&mut buffers.aux_vec, count)?;
        let data_bytes = bytes
            .checked_mul(2)
            .and_then(|b| count.checked_mul(size_of::<i32>())?.checked_add(b))
            .ok_or_else(|| fmt_err!(Layout, "column buffer size exceeds isize::MAX"))?;
        make_room(&mut buffers.data_vec, data_bytes, 1)
    }

    #[inline(always)]
    unsafe fn push(
        self,
        rows: &mut VarRows<'_, u64>,
        tail: &[u8],
        size: usize,
    ) -> ParquetResult<()> {
        debug_assert!(size <= tail.len());
        // a value has no more units than bytes
        let max_bytes = size
            .checked_mul(2)
            .and_then(|n| n.checked_add(size_of::<i32>()))
            .ok_or_else(|| fmt_err!(Layout, "STRING value size exceeds usize limits"))?;
        let to = rows.place::<Self>(max_bytes)?;
        // SAFETY: there is room for the length and for a unit for each byte, and `size <= tail.len()`.
        let units = unsafe {
            let to_units = to.add(size_of::<i32>());
            if widen_ascii(tail.get_unchecked(..size), to_units, rows.tier) {
                size
            } else {
                encode_utf16(tail.get_unchecked(..size), to_units)?
            }
        };
        if units > i32::MAX as usize {
            return Err(fmt_err!(
                Layout,
                "STRING UTF-16 length {} exceeds i32::MAX",
                units
            ));
        }
        // SAFETY: as above.
        unsafe { to.cast::<i32>().write_unaligned(units as i32) };
        rows.data_len += size_of::<i32>() + 2 * units;
        // SAFETY: the caller counts the rows.
        unsafe { rows.push_entry(rows.data_len as u64) };
        Ok(())
    }

    #[inline(always)]
    unsafe fn push_null(self, rows: &mut VarRows<'_, u64>) -> ParquetResult<()> {
        rows.push_bytes::<Self>(&(-1i32).to_ne_bytes())?;
        // SAFETY: the caller counts the rows.
        unsafe { rows.push_entry(rows.data_len as u64) };
        Ok(())
    }
}

/// BINARY: as [`Utf16`], with a length of 8 bytes, and the bytes of the value.
#[derive(Clone, Copy, Debug)]
pub struct Binary;

impl VarLayout for Binary {
    type Entry = u64;
    const HAS_LEADING_ZERO: bool = true;

    fn reserve(
        self,
        buffers: &mut ColumnChunkBuffers,
        count: usize,
        bytes: usize,
    ) -> ParquetResult<()> {
        reserve_ends(&mut buffers.aux_vec, count)?;
        let data_bytes = count
            .checked_mul(size_of::<i64>())
            .and_then(|n| n.checked_add(bytes))
            .ok_or_else(|| fmt_err!(Layout, "column buffer size exceeds isize::MAX"))?;
        make_room(&mut buffers.data_vec, data_bytes, 1)
    }

    #[inline(always)]
    unsafe fn push(
        self,
        rows: &mut VarRows<'_, u64>,
        tail: &[u8],
        size: usize,
    ) -> ParquetResult<()> {
        debug_assert!(size <= tail.len());
        let total = size_of::<i64>()
            .checked_add(size)
            .ok_or_else(|| fmt_err!(Layout, "BINARY value size exceeds usize limits"))?;
        let to = rows.place::<Self>(total)?;
        // SAFETY: `place(total)` ensured room for the 8-byte length and `size <= tail.len()` bytes.
        unsafe {
            to.cast::<i64>().write_unaligned(size as i64);
            to.add(size_of::<i64>())
                .copy_from_nonoverlapping(tail.as_ptr(), size);
        }
        rows.data_len += total;
        // SAFETY: the caller counts the rows.
        unsafe { rows.push_entry(rows.data_len as u64) };
        Ok(())
    }

    #[inline(always)]
    unsafe fn push_null(self, rows: &mut VarRows<'_, u64>) -> ParquetResult<()> {
        rows.push_bytes::<Self>(&(-1i64).to_ne_bytes())?;
        // SAFETY: the caller counts the rows.
        unsafe { rows.push_entry(rows.data_len as u64) };
        Ok(())
    }
}

/// An array as QuestDB writes it. An entry has 16 bytes: where the bytes of the array start in the
/// data, and how many they are, 0 for a NULL.
#[derive(Clone, Copy, Debug)]
pub struct RawArray;

impl VarLayout for RawArray {
    type Entry = [u64; 2];

    #[inline(always)]
    unsafe fn push(
        self,
        rows: &mut VarRows<'_, [u64; 2]>,
        tail: &[u8],
        size: usize,
    ) -> ParquetResult<()> {
        debug_assert!(size <= tail.len());
        let entry = [rows.data_len as u64, size as u64];
        // SAFETY: caller guarantees `size <= tail.len()`.
        rows.push_bytes::<Self>(unsafe { tail.get_unchecked(..size) })?;
        // SAFETY: the caller counts the rows.
        unsafe { rows.push_entry(entry) };
        Ok(())
    }

    #[inline(always)]
    unsafe fn push_null(self, rows: &mut VarRows<'_, [u64; 2]>) -> ParquetResult<()> {
        // SAFETY: the caller counts the rows.
        unsafe { rows.push_entry([rows.data_len as u64, 0]) };
        Ok(())
    }
}

/// Rows that a [`VarLayout`] appends to a column, which has them from [`VarRows::finish`] on.
/// If dropped without calling [`VarRows::finish`], restores `data_mem.len()` to its initial value
/// so a mid-batch error never leaves partially written data exposed alongside an uncommitted `aux_mem`.
pub struct VarRows<'a, E> {
    aux_mem: &'a mut AcVec<u8>,
    data_mem: &'a mut AcVec<u8>,
    initial_data_len: usize,
    /// Where the next entry goes.
    entry: *mut E,
    /// The memory of the data, how many bytes of it hold values, and how many it has.
    data: *mut u8,
    data_len: usize,
    data_room: usize,
    tier: Tier,
}

impl<E> Drop for VarRows<'_, E> {
    fn drop(&mut self) {
        // SAFETY: `grow` only appends past `initial_data_len` and never shrinks below it.
        unsafe { self.data_mem.set_len(self.initial_data_len) };
    }
}

impl<'a, E: Copy> VarRows<'a, E> {
    /// Has room for `count` rows of layout `L`.
    #[inline(always)]
    pub fn new<L: VarLayout<Entry = E>>(
        buffers: &'a mut ColumnChunkBuffers,
        count: usize,
    ) -> ParquetResult<Self> {
        const { assert!(!L::HAS_LEADING_ZERO || size_of::<E>() == size_of::<u64>()) };
        let (aux_mem, data_mem) = (&mut buffers.aux_vec, &mut buffers.data_vec);
        let write_zero = L::HAS_LEADING_ZERO && count > 0 && aux_mem.is_empty();
        if write_zero {
            reserve_ends(aux_mem, count)?;
        } else {
            make_room(aux_mem, count, size_of::<E>())?;
        }
        // SAFETY: the end of the entries is in or right behind their memory.
        let mut entry = unsafe { aux_mem.as_mut_ptr().add(aux_mem.len()) }.cast::<E>();
        if write_zero {
            // SAFETY: `reserve_ends` reserved room for the leading zero plus `count` entries.
            unsafe {
                entry.cast::<u64>().write_unaligned(0);
                entry = entry.add(1);
            }
        }
        let initial_data_len = data_mem.len();
        Ok(Self {
            entry,
            data: data_mem.as_mut_ptr(),
            data_len: initial_data_len,
            data_room: data_mem.capacity(),
            tier: Tier::detect(),
            initial_data_len,
            aux_mem,
            data_mem,
        })
    }

    /// Adds the rows to the column.
    #[inline(always)]
    pub fn finish(self) {
        let entries = self.entry as usize - self.aux_mem.as_ptr() as usize;
        // SAFETY: the entries and the data were written up to there.
        unsafe {
            self.aux_mem.set_len(entries);
            self.data_mem.set_len(self.data_len);
        }
        // Suppress `Drop` rollback now that both lengths are committed.
        std::mem::forget(self);
    }

    /// # Safety
    /// There is room for the entry.
    #[inline(always)]
    unsafe fn push_entry(&mut self, entry: E) {
        // SAFETY: forwarded to the caller.
        unsafe {
            self.entry.write_unaligned(entry);
            self.entry = self.entry.add(1);
        }
    }

    /// Where the next `size` bytes of the data go, for which it makes room.
    #[inline(always)]
    fn place<L: VarLayout>(&mut self, size: usize) -> ParquetResult<*mut u8> {
        if self.data_room - self.data_len < size {
            // it takes no address of the rows, whose fields then stay in registers
            (self.data, self.data_room) =
                grow(self.data_mem, self.data_len, size, L::MAX_DATA_SIZE)?;
        }
        // SAFETY: the end of the data is in or right behind its memory.
        Ok(unsafe { self.data.add(self.data_len) })
    }

    #[inline(always)]
    fn push_bytes<L: VarLayout>(&mut self, bytes: &[u8]) -> ParquetResult<()> {
        let to = self.place::<L>(bytes.len())?;
        // SAFETY: there is room for the bytes, which lie elsewhere.
        unsafe { to.copy_from_nonoverlapping(bytes.as_ptr(), bytes.len()) };
        self.data_len += bytes.len();
        Ok(())
    }
}

/// Checks that `len + size` stays below `max_data_size`.
#[inline]
fn check_data_limit(len: usize, size: usize, max_data_size: usize) -> ParquetResult<()> {
    let Some(new_len) = len.checked_add(size) else {
        return Err(fmt_err!(Layout, "column buffer size exceeds isize::MAX"));
    };
    if new_len >= max_data_size {
        if max_data_size == VARCHAR_MAX_COLUMN_SIZE {
            return Err(fmt_err!(
                Layout,
                "VARCHAR column offset {} exceeds maximum size {}",
                new_len,
                VARCHAR_MAX_COLUMN_SIZE
            ));
        }
        return Err(fmt_err!(Layout, "column buffer size exceeds isize::MAX"));
    }
    Ok(())
}

/// Makes room for `size` more bytes in the data, of which `len` bytes were written. Returns its memory
/// and how many bytes that has.
#[cold]
#[inline(never)]
fn grow(
    mem: &mut AcVec<u8>,
    len: usize,
    size: usize,
    max_data_size: usize,
) -> ParquetResult<(*mut u8, usize)> {
    check_data_limit(len, size, max_data_size)?;
    // SAFETY: the rows wrote the data up to there.
    unsafe { mem.set_len(len) };
    mem.reserve(size)?;
    Ok((mem.as_mut_ptr(), mem.capacity()))
}

/// Makes room for the ends of `count` rows, plus a leading zero when `aux_mem` is empty.
fn reserve_ends(aux_mem: &mut AcVec<u8>, count: usize) -> ParquetResult<()> {
    let entries = if count > 0 && aux_mem.is_empty() {
        count
            .checked_add(1)
            .ok_or_else(|| fmt_err!(Layout, "column buffer size exceeds isize::MAX"))?
    } else {
        count
    };
    make_room(aux_mem, entries, size_of::<u64>())
}

/// The bits that the first bytes take of two words, by how many bytes they are.
static FIRST_BYTES: [[u64; 2]; VARCHAR_MAX_BYTES_FULLY_INLINED + 1] = {
    let mut table = [[u64::MAX, 0xFF]; VARCHAR_MAX_BYTES_FULLY_INLINED + 1];
    let mut size = 0;
    while size <= 8 {
        table[size] = [u64::MAX.unbounded_shr(64 - 8 * size as u32), 0];
        size += 1;
    }
    table
};

/// The bytes of a value of up to 9, and zeros behind them.
#[cold]
fn first_bytes(value: &[u8]) -> [u64; 2] {
    let mut bytes = [0; 16];
    bytes[..value.len()].copy_from_slice(value);
    let bytes = u128::from_le_bytes(bytes);
    [bytes as u64, (bytes >> 64) as u64]
}

/// 1 if `bits`, the bitwise or of some bytes, has the high bit of none of its bytes set, else 0.
#[inline(always)]
fn is_ascii(bits: u64) -> u8 {
    (bits & 0x8080_8080_8080_8080 == 0) as u8
}

struct CopyValueWideTask<'a> {
    value: &'a [u8],
    to: *mut u8,
}

impl SimdTask for CopyValueWideTask<'_> {
    type Output = u8;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> u8 {
        use std::simd::cmp::SimdPartialOrd;
        use std::simd::num::SimdUint;
        use std::simd::{i8x32, i8x64, u8x32, u8x64};

        let (from, size, to) = (self.value.as_ptr(), self.value.len(), self.to);
        debug_assert!(size >= 32);
        // SAFETY: caller guarantees `size >= 32`, `to` is valid for `size` writable bytes,
        // and `from..from+size` does not overlap `to..to+size`.
        unsafe {
            if size < 64 {
                let b0 = from.cast::<u8x32>().read_unaligned();
                to.cast::<u8x32>().write_unaligned(b0);
                let b1 = from.add(size - 32).cast::<u8x32>().read_unaligned();
                to.add(size - 32).cast::<u8x32>().write_unaligned(b1);
                let bits = b0 | b1;
                return (!bits.cast::<i8>().simd_lt(i8x32::splat(0)).any()) as u8;
            }
            let mut bits = u8x64::splat(0);
            let mut at = 0usize;
            while at + 64 <= size {
                let block = from.add(at).cast::<u8x64>().read_unaligned();
                to.add(at).cast::<u8x64>().write_unaligned(block);
                bits |= block;
                at += 64;
            }
            if at < size {
                let last = from.add(size - 64).cast::<u8x64>().read_unaligned();
                to.add(size - 64).cast::<u8x64>().write_unaligned(last);
                bits |= last;
            }
            (!bits.cast::<i8>().simd_lt(i8x64::splat(0)).any()) as u8
        }
    }
}

/// Copies a value and returns 1 if every byte is ASCII, else 0.
///
/// # Safety
/// The value has 8 bytes or more, `to` is valid for writes of as many bytes as it has, and the
/// source and destination byte ranges do not overlap.
#[inline(always)]
unsafe fn copy_value(value: &[u8], to: *mut u8, tier: Tier) -> u8 {
    let (from, size) = (value.as_ptr(), value.len());
    // SAFETY: each copy lies in the value: the last ones may overlap those before them.
    unsafe {
        if size < 16 {
            let a = from.cast::<u64>().read_unaligned();
            to.cast::<u64>().write_unaligned(a);
            let b = from.add(size - 8).cast::<u64>().read_unaligned();
            to.add(size - 8).cast::<u64>().write_unaligned(b);
            return is_ascii(a | b);
        }
        if size < 32 {
            let a = from.cast::<[u64; 2]>().read_unaligned();
            to.cast::<[u64; 2]>().write_unaligned(a);
            let b = from.add(size - 16).cast::<[u64; 2]>().read_unaligned();
            to.add(size - 16).cast::<[u64; 2]>().write_unaligned(b);
            return is_ascii((a[0] | b[0]) | (a[1] | b[1]));
        }
    }
    dispatch(tier, CopyValueWideTask { value, to })
}

struct WidenAsciiWideTask<'a> {
    value: &'a [u8],
    to: *mut u8,
}

impl SimdTask for WidenAsciiWideTask<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> bool {
        use std::simd::cmp::SimdPartialOrd;
        use std::simd::num::SimdUint;
        use std::simd::{i8x32, u16x32, u8x32};

        let (from, size, to) = (self.value.as_ptr(), self.value.len(), self.to);
        debug_assert!(size >= 32);
        // SAFETY: caller guarantees `to` is valid for `2 * size` writable bytes and does not
        // overlap `value`. Overlapping tail loads stay strictly within `0..size`.
        unsafe {
            let mut bits = u8x32::splat(0);
            let mut at = 0usize;
            while at + 32 <= size {
                let block = from.add(at).cast::<u8x32>().read_unaligned();
                to.add(2 * at)
                    .cast::<u16x32>()
                    .write_unaligned(block.cast());
                bits |= block;
                at += 32;
            }
            if at < size {
                let last = from.add(size - 32).cast::<u8x32>().read_unaligned();
                to.add(2 * (size - 32))
                    .cast::<u16x32>()
                    .write_unaligned(last.cast());
                bits |= last;
            }
            !bits.cast::<i8>().simd_lt(i8x32::splat(0)).any()
        }
    }
}

/// Writes the bytes of `value` as UTF-16 units. Returns whether all of them are ASCII; if not,
/// the written units are unspecified.
///
/// # Safety
/// `to` is valid for writes of `2 * value.len()` bytes and does not overlap `value`.
#[inline(always)]
unsafe fn widen_ascii(value: &[u8], to: *mut u8, tier: Tier) -> bool {
    let size = value.len();
    if size < 32 {
        let out = to.cast::<u16>();
        let mut or = 0u8;
        if size >= 16 {
            // SAFETY: `16 <= size < 32`, `to` has room for `size` `u16` units, and overlapping
            // tail writes stay strictly within `0..size`.
            unsafe {
                let b0 = value.as_ptr().cast::<[u8; 16]>().read_unaligned();
                let mut w0 = [0u16; 16];
                for (slot, &b) in w0.iter_mut().zip(&b0) {
                    or |= b;
                    *slot = b as u16;
                }
                out.cast::<[u16; 16]>().write_unaligned(w0);

                let tail = size - 16;
                let b1 = value.as_ptr().add(tail).cast::<[u8; 16]>().read_unaligned();
                let mut w1 = [0u16; 16];
                for (slot, &b) in w1.iter_mut().zip(&b1) {
                    or |= b;
                    *slot = b as u16;
                }
                out.add(tail).cast::<[u16; 16]>().write_unaligned(w1);
            }
            return (or & 0x80) == 0;
        }
        for (i, &b) in value.iter().enumerate() {
            or |= b;
            // SAFETY: `i < size` and `to` has room for `size` `u16` units.
            unsafe { out.add(i).write_unaligned(b as u16) };
        }
        return (or & 0x80) == 0;
    }
    dispatch(tier, WidenAsciiWideTask { value, to })
}

/// Writes a value as UTF-16 and returns how many units that takes.
///
/// # Safety
/// `to` is valid for writes of a unit for each byte of the value.
#[inline(never)]
unsafe fn encode_utf16(value: &[u8], to: *mut u8) -> ParquetResult<usize> {
    let text = std::str::from_utf8(value)
        .map_err(|error| ParquetErrorReason::Utf8Decode(error).into_err())?;
    let mut units = 0;
    for unit in text.encode_utf16() {
        // SAFETY: a text has no more units than bytes.
        unsafe { to.cast::<u16>().add(units).write_unaligned(unit) };
        units += 1;
    }
    Ok(units)
}

#[cold]
fn too_long(size: usize) -> ParquetError {
    fmt_err!(
        Layout,
        "VARCHAR value size {} exceeds limit {}",
        size,
        LENGTH_LIMIT_BYTES - 1
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::fmt::Debug;

    /// Appends rows byte by byte: what [`VarLayout`] has to write.
    pub(crate) trait Reference: VarLayout + Debug {
        fn append(self, aux: &mut AcVec<u8>, data: &mut AcVec<u8>, value: Option<&[u8]>);
    }

    fn append_words(aux: &mut AcVec<u8>, words: [u32; 2], last: u64) {
        for word in words {
            aux.extend_from_slice(&word.to_le_bytes()).unwrap();
        }
        aux.extend_from_slice(&last.to_le_bytes()).unwrap();
    }

    fn append_end(aux: &mut AcVec<u8>, data: &AcVec<u8>) {
        aux.extend_from_slice(&(data.len() as u64).to_le_bytes())
            .unwrap();
    }

    impl Reference for Varchar {
        fn append(self, aux: &mut AcVec<u8>, data: &mut AcVec<u8>, value: Option<&[u8]>) {
            let offset = &(data.len() as u64).to_le_bytes()[..6];
            let mut entry = Vec::new();
            match value {
                None => entry.extend_from_slice(&[4, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
                Some(value) => {
                    let ascii = u32::from(value.iter().all(|&byte| byte < 128)) << 1;
                    let header = (value.len() as u32) << 4 | ascii;
                    if value.len() <= 9 {
                        entry.push(header as u8 | 1);
                        entry.extend_from_slice(value);
                        entry.resize(10, 0);
                    } else {
                        entry.extend_from_slice(&header.to_le_bytes());
                        entry.extend_from_slice(&value[..6]);
                    }
                }
            }
            entry.extend_from_slice(offset);
            aux.extend_from_slice(&entry).unwrap();
            if let Some(value) = value.filter(|value| value.len() > 9) {
                data.extend_from_slice(value).unwrap();
            }
        }
    }

    impl Reference for VarcharSlice {
        fn append(self, aux: &mut AcVec<u8>, _data: &mut AcVec<u8>, value: Option<&[u8]>) {
            let Some(value) = value else {
                return append_words(aux, [4, 0], 0);
            };
            let ascii = u32::from(self.is_ascii || value.is_ascii()) << 1;
            let header = (value.len() as u32) << 4 | ascii | 1;
            append_words(aux, [header, 0], value.as_ptr() as u64);
        }
    }

    impl Reference for Utf16 {
        fn append(self, aux: &mut AcVec<u8>, data: &mut AcVec<u8>, value: Option<&[u8]>) {
            if aux.is_empty() {
                append_end(aux, data);
            }
            let units: Option<Vec<u16>> =
                value.map(|value| std::str::from_utf8(value).unwrap().encode_utf16().collect());
            let size = units.as_ref().map_or(-1, |units| units.len() as i32);
            data.extend_from_slice(&size.to_le_bytes()).unwrap();
            for unit in units.into_iter().flatten() {
                data.extend_from_slice(&unit.to_le_bytes()).unwrap();
            }
            append_end(aux, data);
        }
    }

    impl Reference for Binary {
        fn append(self, aux: &mut AcVec<u8>, data: &mut AcVec<u8>, value: Option<&[u8]>) {
            if aux.is_empty() {
                append_end(aux, data);
            }
            let size = value.map_or(-1, |value| value.len() as i64);
            data.extend_from_slice(&size.to_le_bytes()).unwrap();
            data.extend_from_slice(value.unwrap_or(&[])).unwrap();
            append_end(aux, data);
        }
    }

    impl Reference for RawArray {
        fn append(self, aux: &mut AcVec<u8>, data: &mut AcVec<u8>, value: Option<&[u8]>) {
            append_end(aux, data);
            let value = value.unwrap_or(&[]);
            aux.extend_from_slice(&(value.len() as u64).to_le_bytes())
                .unwrap();
            data.extend_from_slice(value).unwrap();
        }
    }

    /// The bytes of `count` values: a text each, with characters of any size here and there. Without
    /// `are_texts`, a byte that is not ASCII can be anywhere in a value.
    pub(crate) fn random_values(rng: &mut StdRng, count: usize, are_texts: bool) -> Vec<Vec<u8>> {
        let mut values = Vec::new();
        for _ in 0..count {
            let most = [10, 20, 40, 200][rng.random_range(0..4)];
            let size = rng.random_range(0..most);
            let mut text: String = (0..size)
                .map(|_| char::from(rng.random_range(1..128)))
                .collect();
            if are_texts && rng.random_ratio(1, 3) {
                let other = ['\u{80}', '\u{7FF}', '\u{6F22}', '\u{1F600}'][rng.random_range(0..4)];
                text.insert(rng.random_range(0..=size), other);
            }
            let mut value = text.into_bytes();
            if !are_texts && size > 0 && rng.random_ratio(1, 3) {
                value[rng.random_range(0..size)] |= 128;
            }
            values.push(value);
        }
        values
    }

    fn check_rows<L: Reference>(layout: L, are_texts: bool) {
        let state = TestAllocatorState::new();
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        #[cfg(unix)]
        let memory = crate::kernel::key_rows::tests::Guarded::new();
        for round in 0..1_000 {
            let count = rng.random_range(1..40);
            let mut values = random_values(&mut rng, count, are_texts);
            // Keep concatenated bytes within one 4 KiB guard page on all platforms.
            let mut total = 0;
            values.retain(|value| {
                if total + value.len() <= 4_096 {
                    total += value.len();
                    true
                } else {
                    false
                }
            });
            // the values lie one behind the other, with NULLs between them
            let text = values.concat();
            let mut rows: Vec<Option<std::ops::Range<usize>>> = Vec::new();
            let mut at = 0;
            for value in &values {
                rows.push(Some(at..at + value.len()));
                at += value.len();
                rows.extend((0..rng.random_range(0..3)).map(|_| None));
            }
            // a read behind the text ends the process
            #[cfg(unix)]
            let text = {
                let from = memory.last(&text);
                // SAFETY: the text lies there until the next round.
                unsafe { std::slice::from_raw_parts(from, text.len()) }
            };
            let pass_tail: bool = rng.random();
            let mut expected = ColumnChunkBuffers::new(state.allocator());
            let mut actual = ColumnChunkBuffers::new(state.allocator());
            // there is room for all rows, for some or for none
            let bytes = rng.random_range(0..2 * text.len() + 1);
            layout.reserve(&mut actual, rows.len(), bytes).unwrap();
            // the rows come in several calls
            for rows in rows.chunks(rng.random_range(1..20)) {
                let mut to = VarRows::new::<L>(&mut actual, rows.len()).unwrap();
                for row in rows {
                    let value = row.clone().map(|range| &text[range]);
                    layout.append(&mut expected.aux_vec, &mut expected.data_vec, value);
                    // SAFETY: there is room for the rows, and `range.len() <= tail.len()`.
                    unsafe {
                        match row {
                            Some(range) => {
                                let tail = if pass_tail {
                                    &text[range.start..]
                                } else {
                                    &text[range.clone()]
                                };
                                layout.push(&mut to, tail, range.len())
                            }
                            None => layout.push_null(&mut to),
                        }
                    }
                    .unwrap();
                }
                to.finish();
            }
            let message = format!("{layout:?}, round {round}: {rows:?}");
            assert_eq!(
                expected.aux_vec.as_slice(),
                actual.aux_vec.as_slice(),
                "{message}"
            );
            assert_eq!(
                expected.data_vec.as_slice(),
                actual.data_vec.as_slice(),
                "{message}"
            );
        }
    }

    #[test]
    fn rows_are_as_written_byte_by_byte() {
        let [any, ascii] = [false, true].map(|is_ascii| VarcharSlice { is_ascii });
        check_rows(Varchar, false);
        check_rows(any, false);
        check_rows(ascii, false);
        check_rows(Utf16, true);
        check_rows(Binary, false);
        check_rows(RawArray, false);
    }

    #[test]
    fn a_short_varchar_lies_in_its_entry_and_a_long_one_in_the_data() {
        let state = TestAllocatorState::new();
        let mut buffers = ColumnChunkBuffers::new(state.allocator());
        let mut rows = VarRows::new::<Varchar>(&mut buffers, 3).unwrap();
        for value in ["hi", "hello world!!", "h\u{E9}"] {
            let bytes = value.as_bytes();
            // SAFETY: there is room for 3 rows, and `bytes.len() <= bytes.len()`.
            unsafe { Varchar.push(&mut rows, bytes, bytes.len()) }.unwrap();
        }
        rows.finish();
        // the size, the ASCII bit and the bit of a value in the entry; the length of the data before it
        let entries = buffers.aux_vec.as_chunks::<16>().0;
        assert_eq!(*b"\x23hi\0\0\0\0\0\0\0\0\0\0\0\0\0", entries[0]);
        assert_eq!(*b"\xD2\0\0\0hello \0\0\0\0\0\0", entries[1]);
        assert_eq!(*b"\x31h\xC3\xA9\0\0\0\0\0\0\x0D\0\0\0\0\0", entries[2]);
        assert_eq!(b"hello world!!", buffers.data_vec.as_slice());
    }

    #[test]
    fn a_text_of_whole_blocks_stays_in_the_room_of_the_data() {
        let state = TestAllocatorState::new();
        for size in 0..=70 {
            let text = [b'a'; 100];
            for spare in 0..40 {
                let mut buffers = ColumnChunkBuffers::new(state.allocator());
                buffers.data_vec.reserve(300).unwrap();
                let mut rows = VarRows::new::<Utf16>(&mut buffers, 1).unwrap();
                rows.data_room = size_of::<i32>() + 2 * size + spare;
                // SAFETY: the data has memory for as many bytes, and there is room for a row.
                let behind = unsafe {
                    rows.data.write_bytes(0xAB, 300);
                    Utf16.push(&mut rows, &text, size).unwrap();
                    std::slice::from_raw_parts(rows.data.add(rows.data_room), 300 - rows.data_room)
                };
                assert!(
                    behind.iter().all(|&byte| byte == 0xAB),
                    "{size} bytes, {spare} spare"
                );
                rows.finish();
                assert_eq!(size_of::<i32>() + 2 * size, buffers.data_vec.len());
                assert_eq!(2 * size_of::<u64>(), buffers.aux_vec.len());
            }
        }
    }

    #[test]
    fn a_string_that_is_no_utf8_is_an_error() {
        let state = TestAllocatorState::new();
        let page = b"a text and \xFF bytes that follow it";
        for tail in [&page[..], &page[..12]] {
            let mut buffers = ColumnChunkBuffers::new(state.allocator());
            let mut rows = VarRows::new::<Utf16>(&mut buffers, 1).unwrap();
            // SAFETY: there is room for a row, and `12 <= tail.len()`.
            let error = unsafe { Utf16.push(&mut rows, tail, 12) }.unwrap_err();
            assert!(error.to_string().contains("utf-8"), "{error}");
        }
    }

    #[test]
    fn a_varchar_longer_than_its_header_tells_is_an_error() {
        // untouched memory: the length alone decides, without allocating data_vec
        let value = vec![0u8; LENGTH_LIMIT_BYTES];
        let slice = VarcharSlice { is_ascii: false };
        check_too_long(Varchar, &value);
        check_too_long(slice, &value);
    }

    fn check_too_long<L: VarLayout>(layout: L, value: &[u8]) {
        let state = TestAllocatorState::new().with_memory_tracker();
        state.set_tracker_limit(1024);
        let mut buffers = ColumnChunkBuffers::new(state.allocator());
        let error = {
            let mut rows = VarRows::new::<L>(&mut buffers, 1).unwrap();
            // SAFETY: there is room for a row, and `value.len() <= value.len()`.
            unsafe { layout.push(&mut rows, value, value.len()) }.unwrap_err()
        };
        assert!(
            error.to_string().contains("exceeds limit 268435455"),
            "{error}"
        );
        assert_eq!(0, buffers.data_vec.capacity());
    }

    #[test]
    fn push_nulls_without_reserve_writes_leading_zero_for_utf16_and_binary() {
        let state = TestAllocatorState::new();
        for count in [0usize, 1, 5] {
            let mut expected = ColumnChunkBuffers::new(state.allocator());
            let mut actual = ColumnChunkBuffers::new(state.allocator());
            for _ in 0..count {
                Utf16.append(&mut expected.aux_vec, &mut expected.data_vec, None);
            }
            push_nulls(Utf16, &mut actual, count).unwrap();
            assert_eq!(expected.aux_vec.as_slice(), actual.aux_vec.as_slice());
            assert_eq!(expected.data_vec.as_slice(), actual.data_vec.as_slice());

            let mut expected = ColumnChunkBuffers::new(state.allocator());
            let mut actual = ColumnChunkBuffers::new(state.allocator());
            for _ in 0..count {
                Binary.append(&mut expected.aux_vec, &mut expected.data_vec, None);
            }
            push_nulls(Binary, &mut actual, count).unwrap();
            assert_eq!(expected.aux_vec.as_slice(), actual.aux_vec.as_slice());
            assert_eq!(expected.data_vec.as_slice(), actual.data_vec.as_slice());
        }
    }

    #[test]
    fn reserve_and_grow_reject_overflow_and_max_column_size() {
        let state = TestAllocatorState::new();
        let mut buffers = ColumnChunkBuffers::new(state.allocator());
        assert!(Utf16.reserve(&mut buffers, usize::MAX, 0).is_err());
        assert!(Utf16.reserve(&mut buffers, 1, usize::MAX).is_err());
        assert!(Binary.reserve(&mut buffers, usize::MAX, 0).is_err());
        assert!(Binary.reserve(&mut buffers, 1, usize::MAX).is_err());

        let err = Varchar
            .reserve(&mut buffers, 1, VARCHAR_MAX_COLUMN_SIZE)
            .unwrap_err();
        assert!(err.to_string().contains("VARCHAR column offset"), "{err}");

        let err = grow(
            &mut buffers.data_vec,
            VARCHAR_MAX_COLUMN_SIZE - 1,
            1,
            Varchar::MAX_DATA_SIZE,
        )
        .unwrap_err();
        assert!(err.to_string().contains("VARCHAR column offset"), "{err}");

        let err = grow(&mut buffers.data_vec, usize::MAX, 1, Binary::MAX_DATA_SIZE).unwrap_err();
        assert!(
            err.to_string().contains("isize::MAX") && !err.to_string().contains("VARCHAR"),
            "{err}"
        );
        let err = grow(
            &mut buffers.data_vec,
            isize::MAX as usize - 1,
            1,
            Binary::MAX_DATA_SIZE,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("isize::MAX") && !err.to_string().contains("VARCHAR"),
            "{err}"
        );
    }

    #[test]
    fn mid_loop_failure_rolls_back_both_buffers() {
        // Case 1: UTF-8 error on row 2 after both row 1 and row 2 trigger grow().
        let state = TestAllocatorState::new();
        let mut buffers = ColumnChunkBuffers::new(state.allocator());
        let first_val = vec![b'a'; 64];
        let mut second_val = vec![b'b'; 1_024];
        second_val[900] = 0xFF;
        {
            let mut rows = VarRows::new::<Utf16>(&mut buffers, 2).unwrap();
            // SAFETY: room for 2 rows.
            unsafe {
                Utf16.push(&mut rows, &first_val, first_val.len()).unwrap();
                let err = Utf16
                    .push(&mut rows, &second_val, second_val.len())
                    .unwrap_err();
                assert!(err.to_string().contains("utf-8"), "{err}");
            }
        }
        assert_eq!(0, buffers.aux_vec.len());
        assert_eq!(0, buffers.data_vec.len());

        // Case 2: OOM on row 2's grow() after row 1 succeeded and grew data_vec.
        let state = TestAllocatorState::new().with_memory_tracker();
        state.set_tracker_limit(256);
        let mut buffers = ColumnChunkBuffers::new(state.allocator());
        let small = b"0123456789abcdef";
        let huge = vec![b'x'; 512];
        {
            let mut rows = VarRows::new::<Varchar>(&mut buffers, 2).unwrap();
            // SAFETY: room for 2 rows.
            unsafe {
                Varchar.push(&mut rows, small, small.len()).unwrap();
                let err = Varchar.push(&mut rows, &huge, huge.len()).unwrap_err();
                assert!(
                    matches!(err.reason(), ParquetErrorReason::OutOfMemory(_)),
                    "{err:?}"
                );
            }
        }
        assert_eq!(0, buffers.aux_vec.len());
        assert_eq!(0, buffers.data_vec.len());
    }

    #[test]
    fn varchar_copy_value_and_empty_tail_boundaries() {
        let state = TestAllocatorState::new();
        for &len in &[
            0, 1, 8, 9, 10, 15, 16, 17, 31, 32, 33, 47, 48, 49, 63, 64, 65,
        ] {
            let mut ascii = vec![b'a'; len];
            for (i, b) in ascii.iter_mut().enumerate() {
                *b = b'a' + (i % 26) as u8;
            }
            let mut padded = ascii.clone();
            padded.extend_from_slice(&[0xFF; 32]);

            // Check both all-ASCII and non-ASCII at first, middle, and last byte, with tight and padded tails.
            let mut variants: Vec<(Vec<u8>, bool)> = vec![(ascii.clone(), false), (padded, true)];
            if len > 0 {
                for pos in [0, len / 2, len - 1] {
                    let mut non_ascii = ascii.clone();
                    non_ascii[pos] = 0x80;
                    variants.push((non_ascii.clone(), false));
                    let mut non_ascii_padded = non_ascii;
                    non_ascii_padded.extend_from_slice(&[b'z'; 32]);
                    variants.push((non_ascii_padded, true));
                }
            }
            for (buf, _is_padded) in variants {
                let mut expected = ColumnChunkBuffers::new(state.allocator());
                let mut actual = ColumnChunkBuffers::new(state.allocator());
                Varchar.append(
                    &mut expected.aux_vec,
                    &mut expected.data_vec,
                    Some(&buf[..len]),
                );
                let mut rows = VarRows::new::<Varchar>(&mut actual, 1).unwrap();
                // SAFETY: room for 1 row and `len <= buf.len()`.
                unsafe { Varchar.push(&mut rows, &buf, len) }.unwrap();
                rows.finish();
                assert_eq!(
                    expected.aux_vec.as_slice(),
                    actual.aux_vec.as_slice(),
                    "len={len}"
                );
                assert_eq!(
                    expected.data_vec.as_slice(),
                    actual.data_vec.as_slice(),
                    "len={len}"
                );
            }
        }
        // Empty literal slice `&[]` (`0x1` dangling pointer) must never over-read.
        let mut actual = ColumnChunkBuffers::new(state.allocator());
        let mut rows = VarRows::new::<Varchar>(&mut actual, 1).unwrap();
        // SAFETY: room for 1 row and `0 <= 0`.
        unsafe { Varchar.push(&mut rows, b"", 0) }.unwrap();
        rows.finish();
        assert_eq!(actual.aux_vec[0], 3);
    }

    #[test]
    fn utf16_multibyte_and_invalid_utf8_across_16_byte_boundaries() {
        let state = TestAllocatorState::new();
        // Valid 2-byte, 3-byte, and 4-byte (surrogate pair) UTF-8 across 16-byte boundaries.
        for prefix_len in [0, 13, 14, 15, 16, 17, 29, 30, 31, 32, 33] {
            for ch in ["\u{00E9}", "\u{6F22}", "\u{1F600}"] {
                let text = format!("{}{ch}tail", "a".repeat(prefix_len));
                let raw = text.as_bytes();
                let mut padded = raw.to_vec();
                padded.extend_from_slice(&[b'x'; 32]);
                for tail in [raw, padded.as_slice()] {
                    let mut expected = ColumnChunkBuffers::new(state.allocator());
                    let mut actual = ColumnChunkBuffers::new(state.allocator());
                    Utf16.append(&mut expected.aux_vec, &mut expected.data_vec, Some(raw));
                    actual.data_vec.reserve(256).unwrap();
                    let mut rows = VarRows::new::<Utf16>(&mut actual, 1).unwrap();
                    // SAFETY: room for 1 row and `raw.len() <= tail.len()`.
                    unsafe { Utf16.push(&mut rows, tail, raw.len()) }.unwrap();
                    rows.finish();
                    assert_eq!(expected.aux_vec.as_slice(), actual.aux_vec.as_slice());
                    assert_eq!(expected.data_vec.as_slice(), actual.data_vec.as_slice());
                }
            }
        }

        // Invalid UTF-8 sequences (overlong, lone surrogate, truncated multi-byte) at 16-byte boundaries.
        let bad_seqs: [&[u8]; 3] = [
            &[0xC0, 0xAF],       // overlong '/'
            &[0xED, 0xA0, 0x80], // UTF-16 lone high surrogate U+D800
            &[0xE2, 0x82],       // truncated 3-byte sequence
        ];
        for prefix_len in [15, 16, 17, 31, 32, 33] {
            for bad in bad_seqs {
                let mut raw = vec![b'a'; prefix_len];
                raw.extend_from_slice(bad);
                let mut padded = raw.clone();
                padded.extend_from_slice(&[b'z'; 32]);
                for tail in [raw.as_slice(), padded.as_slice()] {
                    let mut actual = ColumnChunkBuffers::new(state.allocator());
                    actual.data_vec.reserve(256).unwrap();
                    let mut rows = VarRows::new::<Utf16>(&mut actual, 1).unwrap();
                    // SAFETY: room for 1 row and `raw.len() <= tail.len()`.
                    let err = unsafe { Utf16.push(&mut rows, tail, raw.len()) }.unwrap_err();
                    assert!(err.to_string().contains("utf-8"), "{err}");
                }
            }
        }
    }

    #[test]
    fn dispatched_copy_value_and_widen_ascii_across_wide_boundaries_and_tiers() {
        use crate::kernel::simd::Isa;
        let tiers: Vec<Tier> = Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect();
        for &len in &[
            0, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 47, 48, 63, 64, 65, 95, 96, 127, 128, 129, 193,
        ] {
            let ascii: Vec<u8> = (0..len).map(|i| b'a' + (i % 26) as u8).collect();
            let mut non_ascii = ascii.clone();
            if len > 0 {
                non_ascii[len - 1] = 0xC3;
            }
            for &tier in &tiers {
                if len >= 8 {
                    let mut out = vec![0u8; len];
                    // SAFETY: `len >= 8` and buffers are disjoint.
                    let flag = unsafe { copy_value(&ascii, out.as_mut_ptr(), tier) };
                    assert_eq!(flag, 1, "copy_value ascii len={len} tier={tier:?}");
                    assert_eq!(out, ascii);

                    let mut out_na = vec![0u8; len];
                    let flag_na = unsafe { copy_value(&non_ascii, out_na.as_mut_ptr(), tier) };
                    assert_eq!(flag_na, 0, "copy_value non-ascii len={len} tier={tier:?}");
                    assert_eq!(out_na, non_ascii);
                }

                let mut wide = vec![0u16; len];
                // SAFETY: `wide` has room for `2 * len` bytes and is disjoint from `ascii`.
                let ok = unsafe { widen_ascii(&ascii, wide.as_mut_ptr().cast::<u8>(), tier) };
                assert!(ok, "widen_ascii ascii len={len} tier={tier:?}");
                let expected: Vec<u16> = ascii.iter().map(|&b| b as u16).collect();
                assert_eq!(wide, expected);

                if len > 0 {
                    let mut wide_na = vec![0u16; len];
                    let ok_na =
                        unsafe { widen_ascii(&non_ascii, wide_na.as_mut_ptr().cast::<u8>(), tier) };
                    assert!(!ok_na, "widen_ascii non-ascii len={len} tier={tier:?}");
                }
            }
        }
    }
}
