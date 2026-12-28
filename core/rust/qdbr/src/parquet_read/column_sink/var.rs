use crate::allocator::AcVec;
use crate::parquet::error::{fmt_err, ParquetErrorReason, ParquetResult};
use crate::parquet_read::column_sink::Pushable;
use crate::parquet_read::decode::make_room;
use crate::parquet_read::page::ValuePosition;
use crate::parquet_read::slicer::DataPageSlicer;
use crate::parquet_read::ColumnChunkBuffers;
use crate::parquet_write::array::{append_array_null, append_array_nulls, append_raw_array};
use crate::parquet_write::varchar::{
    append_varchar, append_varchar_null, append_varchar_nulls, append_varchar_slice,
    append_varchar_slice_null, append_varchar_slice_nulls,
};
use std::mem::size_of;
use std::ptr;

const VARCHAR_AUX_SIZE: usize = 2 * size_of::<u64>();
const STRING_AUX_SIZE: usize = size_of::<u64>();
pub const ARRAY_AUX_SIZE: usize = 2 * size_of::<u64>();

/// Marker written to bytes 4-7 of VarcharSlice aux entries by VarcharSliceSpillSink.
/// Distinguishes spill entries (which store data_vec offsets needing fixup) from
/// non-spill entries (which store absolute pointers and must not be touched).
/// Uses bit 31 to avoid collision with ASCII_FLAG (bit 0), which is stamped
/// into the same field after fixup completes.
const SPILL_MARKER: u32 = 0x8000_0000;

#[inline]
fn write_offset_sequence(
    aux_vec: &mut AcVec<u8>,
    start: usize,
    step: usize,
    count: usize,
) -> ParquetResult<()> {
    const BATCH: usize = 128;
    let mut buf = [0u64; BATCH];
    let mut offset = start;
    let mut remaining = count;

    while remaining > 0 {
        let n = remaining.min(BATCH);
        for slot in buf.iter_mut().take(n) {
            *slot = offset as u64;
            offset += step;
        }
        aux_vec.extend_from_slice(unsafe {
            std::slice::from_raw_parts(buf.as_ptr().cast(), n * size_of::<u64>())
        })?;
        remaining -= n;
    }
    Ok(())
}

pub struct VarcharColumnSink<'a, T: DataPageSlicer> {
    slicer: &'a mut T,
    pub buffers: &'a mut ColumnChunkBuffers,
}

impl<T: DataPageSlicer> Pushable for VarcharColumnSink<'_, T> {
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        make_room(&mut self.buffers.aux_vec, count, VARCHAR_AUX_SIZE)?;
        make_room(&mut self.buffers.data_vec, self.slicer.data_size(), 1)
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        append_varchar(
            &mut self.buffers.aux_vec,
            &mut self.buffers.data_vec,
            self.slicer.next()?,
        )
    }

    #[inline]
    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        // TODO: optimize
        for _ in 0..count {
            append_varchar(
                &mut self.buffers.aux_vec,
                &mut self.buffers.data_vec,
                self.slicer.next()?,
            )?;
        }
        Ok(())
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        append_varchar_null(&mut self.buffers.aux_vec, &self.buffers.data_vec)
    }

    #[inline]
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        append_varchar_nulls(&mut self.buffers.aux_vec, &self.buffers.data_vec, count)
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.slicer.skip(count)
    }

    fn position(&self, read: usize) -> ValuePosition {
        self.slicer.position(read)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.slicer.resume(at)
    }
}

impl<'a, T: DataPageSlicer> VarcharColumnSink<'a, T> {
    pub fn new(slicer: &'a mut T, buffers: &'a mut ColumnChunkBuffers) -> Self {
        Self { slicer, buffers }
    }
}

pub struct StringColumnSink<'a, T: DataPageSlicer> {
    slicer: &'a mut T,
    buffers: &'a mut ColumnChunkBuffers,
}

impl<T: DataPageSlicer> Pushable for StringColumnSink<'_, T> {
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        if count > 0 {
            let leading = usize::from(self.buffers.aux_vec.is_empty());
            make_room(&mut self.buffers.aux_vec, count + leading, STRING_AUX_SIZE)?;
            if leading != 0 {
                self.buffers
                    .aux_vec
                    .extend_from_slice(0u64.to_le_bytes().as_ref())?;
            }
        }
        let bytes = 2 * self.slicer.data_size() + size_of::<u32>() * count;
        make_room(&mut self.buffers.data_vec, bytes, 1)
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        let utf8 = self.slicer.next()?;
        let utf8_str = std::str::from_utf8(utf8);

        match utf8_str {
            Ok(utf8_str) => {
                let pos = self.buffers.data_vec.len();
                self.buffers
                    .data_vec
                    .resize(self.buffers.data_vec.len() + 4, 0u8)?;
                for c in utf8_str.encode_utf16() {
                    self.buffers.data_vec.extend_from_slice(&c.to_le_bytes())?;
                }

                // Set length in utf16 characters
                let len = (self.buffers.data_vec.len() - pos - 4) as u32 / 2;
                self.buffers.data_vec[pos..pos + 4].copy_from_slice(len.to_le_bytes().as_ref());

                // set aux pointer
                self.buffers
                    .aux_vec
                    .extend_from_slice(self.buffers.data_vec.len().to_le_bytes().as_ref())?;
            }
            Err(utf8_str_err) => {
                return Err(ParquetErrorReason::Utf8Decode(utf8_str_err).into_err());
            }
        }
        Ok(())
    }

    #[inline]
    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        // TODO: optimize
        for _ in 0..count {
            self.push()?;
        }
        Ok(())
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        self.buffers
            .data_vec
            .extend_from_slice((-1i32).to_le_bytes().as_ref())?;
        // set aux pointer
        self.buffers
            .aux_vec
            .extend_from_slice(self.buffers.data_vec.len().to_le_bytes().as_ref())?;
        Ok(())
    }

    #[inline]
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        match count {
            0 => Ok(()),
            1 => self.push_null(),
            2 => {
                self.push_null()?;
                self.push_null()
            }
            3 => {
                self.push_null()?;
                self.push_null()?;
                self.push_null()
            }
            4 => {
                self.push_null()?;
                self.push_null()?;
                self.push_null()?;
                self.push_null()
            }
            _ => {
                let base = self.buffers.data_vec.len();
                self.buffers.data_vec.reserve(count * size_of::<i32>())?;

                // Fill data_vec with 0xff bytes (-1i32 per null)
                unsafe {
                    ptr::write_bytes(
                        self.buffers.data_vec.as_mut_ptr().add(base),
                        0xff,
                        count * size_of::<i32>(),
                    );
                    self.buffers
                        .data_vec
                        .set_len(base + count * size_of::<i32>());
                }
                write_offset_sequence(
                    &mut self.buffers.aux_vec,
                    base + size_of::<i32>(),
                    size_of::<i32>(),
                    count,
                )
            }
        }
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.slicer.skip(count)
    }

    fn position(&self, read: usize) -> ValuePosition {
        self.slicer.position(read)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.slicer.resume(at)
    }
}

impl<'a, T: DataPageSlicer> StringColumnSink<'a, T> {
    pub fn new(slicer: &'a mut T, buffers: &'a mut ColumnChunkBuffers) -> Self {
        Self { slicer, buffers }
    }
}

pub struct BinaryColumnSink<'a, T: DataPageSlicer> {
    slicer: &'a mut T,
    buffers: &'a mut ColumnChunkBuffers,
}

impl<T: DataPageSlicer> Pushable for BinaryColumnSink<'_, T> {
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        if count > 0 {
            let leading = usize::from(self.buffers.aux_vec.is_empty());
            make_room(&mut self.buffers.aux_vec, count + leading, STRING_AUX_SIZE)?;
            if leading != 0 {
                self.buffers
                    .aux_vec
                    .extend_from_slice(0u64.to_le_bytes().as_ref())?;
            }
        }
        let bytes = self.slicer.data_size() + size_of::<u64>() * count;
        make_room(&mut self.buffers.data_vec, bytes, 1)
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        let slice = self.slicer.next()?;
        self.buffers
            .data_vec
            .extend_from_slice(slice.len().to_le_bytes().as_ref())?;
        self.buffers.data_vec.extend_from_slice(slice)?;

        // set aux pointer
        self.buffers
            .aux_vec
            .extend_from_slice(self.buffers.data_vec.len().to_le_bytes().as_ref())?;
        Ok(())
    }

    #[inline]
    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        for _ in 0..count {
            self.push()?;
        }
        Ok(())
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        self.buffers
            .data_vec
            .extend_from_slice((-1i64).to_le_bytes().as_ref())?;
        // set aux pointer
        self.buffers
            .aux_vec
            .extend_from_slice(self.buffers.data_vec.len().to_le_bytes().as_ref())?;
        Ok(())
    }

    #[inline]
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        match count {
            0 => Ok(()),
            1 => self.push_null(),
            2 => {
                self.push_null()?;
                self.push_null()
            }
            3 => {
                self.push_null()?;
                self.push_null()?;
                self.push_null()
            }
            4 => {
                self.push_null()?;
                self.push_null()?;
                self.push_null()?;
                self.push_null()
            }
            _ => {
                let base = self.buffers.data_vec.len();
                self.buffers.data_vec.reserve(count * size_of::<i64>())?;

                // Fill data_vec with 0xff bytes (-1i64 per null)
                unsafe {
                    ptr::write_bytes(
                        self.buffers.data_vec.as_mut_ptr().add(base),
                        0xff,
                        count * size_of::<i64>(),
                    );
                    self.buffers
                        .data_vec
                        .set_len(base + count * size_of::<i64>());
                }
                write_offset_sequence(
                    &mut self.buffers.aux_vec,
                    base + size_of::<i64>(),
                    size_of::<i64>(),
                    count,
                )
            }
        }
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.slicer.skip(count)
    }

    fn position(&self, read: usize) -> ValuePosition {
        self.slicer.position(read)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.slicer.resume(at)
    }
}

impl<'a, T: DataPageSlicer> BinaryColumnSink<'a, T> {
    pub fn new(slicer: &'a mut T, buffers: &'a mut ColumnChunkBuffers) -> Self {
        Self { slicer, buffers }
    }
}

pub struct RawArrayColumnSink<'a, T: DataPageSlicer> {
    slicer: &'a mut T,
    pub buffers: &'a mut ColumnChunkBuffers,
}

impl<T: DataPageSlicer> Pushable for RawArrayColumnSink<'_, T> {
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        make_room(&mut self.buffers.aux_vec, count, ARRAY_AUX_SIZE)?;
        make_room(&mut self.buffers.data_vec, self.slicer.data_size(), 1)
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        append_raw_array(
            &mut self.buffers.aux_vec,
            &mut self.buffers.data_vec,
            self.slicer.next()?,
        )
    }

    #[inline]
    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        for _ in 0..count {
            append_raw_array(
                &mut self.buffers.aux_vec,
                &mut self.buffers.data_vec,
                self.slicer.next()?,
            )?;
        }
        Ok(())
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        append_array_null(&mut self.buffers.aux_vec, &self.buffers.data_vec)
    }

    #[inline]
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        append_array_nulls(&mut self.buffers.aux_vec, &self.buffers.data_vec, count)
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.slicer.skip(count)
    }

    fn position(&self, read: usize) -> ValuePosition {
        self.slicer.position(read)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.slicer.resume(at)
    }
}

impl<'a, T: DataPageSlicer> RawArrayColumnSink<'a, T> {
    pub fn new(slicer: &'a mut T, buffers: &'a mut ColumnChunkBuffers) -> Self {
        Self { slicer, buffers }
    }
}

pub struct VarcharSliceColumnSink<'a, T: DataPageSlicer> {
    slicer: &'a mut T,
    pub buffers: &'a mut ColumnChunkBuffers,
    ascii: bool,
}

impl<T: DataPageSlicer> Pushable for VarcharSliceColumnSink<'_, T> {
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        make_room(&mut self.buffers.aux_vec, count, VARCHAR_AUX_SIZE)
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        let value = self.slicer.next()?;
        append_varchar_slice(&mut self.buffers.aux_vec, value, self.ascii)
    }

    #[inline]
    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        for _ in 0..count {
            let value = self.slicer.next()?;
            append_varchar_slice(&mut self.buffers.aux_vec, value, self.ascii)?;
        }
        Ok(())
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        append_varchar_slice_null(&mut self.buffers.aux_vec)
    }

    #[inline]
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        append_varchar_slice_nulls(&mut self.buffers.aux_vec, count)
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.slicer.skip(count)
    }

    fn position(&self, read: usize) -> ValuePosition {
        self.slicer.position(read)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.slicer.resume(at)
    }
}

impl<'a, T: DataPageSlicer> VarcharSliceColumnSink<'a, T> {
    pub fn new(slicer: &'a mut T, buffers: &'a mut ColumnChunkBuffers, ascii: bool) -> Self {
        Self { slicer, buffers, ascii }
    }
}

/// VarcharSlice sink for DeltaByteArray encoding.
/// Strings are reconstructed incrementally - each slicer.next() overwrites the previous value.
/// We copy each reconstructed string to data_vec, storing offsets temporarily in aux,
/// then do a fixup pass to convert offsets to pointers.
pub struct VarcharSliceSpillSink<'a, T: DataPageSlicer> {
    slicer: &'a mut T,
    pub buffers: &'a mut ColumnChunkBuffers,
    ascii: bool,
}

impl<T: DataPageSlicer> Pushable for VarcharSliceSpillSink<'_, T> {
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        make_room(&mut self.buffers.aux_vec, count, VARCHAR_AUX_SIZE)?;
        make_room(&mut self.buffers.data_vec, self.slicer.data_size(), 1)
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        let value = self.slicer.next()?;
        let len = value.len();
        if len == 0 {
            // Empty string: no data to spill, no fixup needed.
            // Write clean aux entry without SPILL_MARKER; pointer is irrelevant
            // since Java never dereferences it when length is 0.
            let header: u64 = 3; // (0 << 4) | non-null | ascii
            self.buffers
                .aux_vec
                .extend_from_slice(&header.to_le_bytes())?;
            self.buffers
                .aux_vec
                .extend_from_slice(&0u64.to_le_bytes())?;
            return Ok(());
        }
        if len >= (1 << 28) {
            return Err(fmt_err!(
                Layout,
                "varchar_slice spill value length {} exceeds 28-bit header capacity",
                len
            ));
        }
        // Write (header as u32, SPILL_MARKER as u32, offset as u64).
        // The header uses the VARCHAR-compatible format: (len << 4) | flags.
        // The spill marker (bit 31 of bytes 4-7) distinguishes spill entries
        // (offsets needing fixup) from non-spill entries (absolute pointers).
        let offset = self.buffers.data_vec.len();
        self.buffers.data_vec.extend_from_slice(value)?;
        let len = len as u32;
        let header: u32 = (len << 4) | if self.ascii { 3 } else { 1 };
        let combined = (SPILL_MARKER as u64) << 32 | (header as u64);
        self.buffers
            .aux_vec
            .extend_from_slice(&combined.to_le_bytes())?;
        self.buffers
            .aux_vec
            .extend_from_slice(&(offset as u64).to_le_bytes())?;
        Ok(())
    }

    #[inline]
    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        for _ in 0..count {
            self.push()?;
        }
        Ok(())
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        append_varchar_slice_null(&mut self.buffers.aux_vec)
    }

    #[inline]
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        append_varchar_slice_nulls(&mut self.buffers.aux_vec, count)
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.slicer.skip(count)
    }
}

impl<'a, T: DataPageSlicer> VarcharSliceSpillSink<'a, T> {
    pub fn new(slicer: &'a mut T, buffers: &'a mut ColumnChunkBuffers, ascii: bool) -> Self {
        Self { slicer, buffers, ascii }
    }
}

/// Copies the values the VarcharSlice entries of `bufs` point to outside its `data_vec`, in the
/// pages and dictionaries of the chunk or in the file, into `data_vec`, and lets go of the page
/// buffers, so the chunk holds the values of its rows alone; returns the bytes copied. The pages a
/// window shares with its progress are not the chunk's: the caller lets go of them, see
/// `WindowPages::release`. NULL and empty entries point at nothing and stay as they are.
pub fn copy_varchar_slices(bufs: &mut ColumnChunkBuffers) -> ParquetResult<usize> {
    let held_len = bufs.data_vec.len();
    let held = bufs.data_vec.as_ptr_range();
    let held = held.start as usize..held.end as usize;
    let copied = bufs
        .aux_vec
        .as_chunks()
        .0
        .iter()
        .map(slice_value)
        .filter(|(_, address)| !held.contains(address))
        .map(|(len, _)| len)
        .sum::<usize>();
    bufs.data_vec.reserve(copied)?;
    // the values in `data_vec` move with it, and it stays where it is from here on
    let base = bufs.data_vec.as_ptr() as usize;
    // SAFETY: `reserve(copied)` ensured `data_vec` has room for `held_len + copied` bytes.
    let spare_ptr = unsafe { bufs.data_vec.as_mut_ptr().add(held_len) };
    let mut written = 0usize;
    for entry in bufs.aux_vec.as_chunks_mut().0 {
        let (len, address) = slice_value(entry);
        if len == 0 {
            continue;
        }
        let address = if held.contains(&address) {
            address - held.start + base
        } else {
            // SAFETY: `written + len <= copied` and the source points at `len` initialized bytes
            // outside `data_vec` (in a page buffer or file that stays alive until this copy ends).
            let dst = unsafe { spare_ptr.add(written) };
            unsafe { ptr::copy_nonoverlapping(address as *const u8, dst, len) };
            written += len;
            dst as usize
        };
        entry[8..].copy_from_slice(&(address as u64).to_le_bytes());
    }
    debug_assert_eq!(written, copied);
    // SAFETY: `reserve(copied)` made room and the loop above initialized all `written` bytes.
    unsafe { bufs.data_vec.set_len(held_len + written) };
    bufs.page_buffers.clear();
    bufs.borrowed_varchar_bytes = false;
    bufs.refresh_ptrs()?;
    Ok(copied)
}

/// The length and the address of the value of a VarcharSlice entry, a length of 0 for a NULL or
/// an empty value.
#[inline(always)]
fn slice_value(entry: &[u8; VARCHAR_AUX_SIZE]) -> (usize, usize) {
    let [header, address] = [&entry[..8], &entry[8..]].map(|word| {
        let mut bytes = [0; 8];
        bytes.copy_from_slice(word);
        u64::from_le_bytes(bytes)
    });
    ((header as u32 >> 4) as usize, address as usize)
}

/// Fixup pass: convert offsets stored in spill aux entries to absolute pointers.
///
/// Must be called exactly once after ALL pages in a column chunk are decoded,
/// not per-page. DeltaByteArray spill entries store offsets into data_vec;
/// data_vec may reallocate between pages, so converting offsets to pointers
/// before all pages are decoded would produce stale pointers.
///
/// Only entries with the spill marker (bit 31 of bytes 4-7) are touched.
/// Non-spill entries from other encodings already contain absolute pointers and
/// are left unchanged. This is safe even when a chunk mixes DeltaByteArray
/// pages with Plain/DeltaLength/RleDictionary pages.
pub fn fixup_varchar_slice_spill_pointers(bufs: &mut ColumnChunkBuffers) {
    let data_base = bufs.data_vec.as_ptr() as u64;
    let aux = &mut bufs.aux_vec;
    let entry_count = aux.len() / VARCHAR_AUX_SIZE;
    for i in 0..entry_count {
        let entry_offset = i * VARCHAR_AUX_SIZE;
        // Check spill marker in bytes 4-7
        let marker = u32::from_le_bytes([
            aux[entry_offset + 4],
            aux[entry_offset + 5],
            aux[entry_offset + 6],
            aux[entry_offset + 7],
        ]);
        if marker & SPILL_MARKER == 0 {
            // Not a spill entry: either NULL or a non-spill entry with an
            // absolute pointer. Skip.
            continue;
        }
        // Clear bytes 4-7 entirely. The ASCII flag is now in the header (bytes 0-3),
        // so we zero out the reserved field.
        aux[entry_offset + 4..entry_offset + 8].copy_from_slice(&0u32.to_le_bytes());
        // Read offset from bytes 8..16
        let offset = u64::from_le_bytes([
            aux[entry_offset + 8],
            aux[entry_offset + 9],
            aux[entry_offset + 10],
            aux[entry_offset + 11],
            aux[entry_offset + 12],
            aux[entry_offset + 13],
            aux[entry_offset + 14],
            aux[entry_offset + 15],
        ]);
        // Replace with pointer = data_base + offset
        let ptr = data_base + offset;
        aux[entry_offset + 8..entry_offset + 16].copy_from_slice(&ptr.to_le_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn a_chunk_copies_the_values_outside_it() {
        // values of a page, of the data of the chunk, which moves as it grows, empty ones and NULLs
        let page: Vec<u8> = (0..100_000).map(|i| (i % 251) as u8).collect();
        let held: Vec<u8> = (0..5_000).map(|i| (i % 13) as u8).collect();
        let tas = TestAllocatorState::new();
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        bufs.data_vec.extend_from_slice(&held).unwrap();
        let mut expected: Vec<Option<&[u8]>> = Vec::new();
        for i in 0..900 {
            let len = i % 90;
            let value = match i % 4 {
                0 => {
                    append_varchar_slice_null(&mut bufs.aux_vec).unwrap();
                    expected.push(None);
                    continue;
                }
                1 => &held[5 * i..][..len],
                _ => &page[100 * i..][..len],
            };
            let address = match i % 4 {
                1 => bufs.data_vec.as_ptr() as usize + 5 * i,
                _ => value.as_ptr() as usize,
            };
            for word in [((len as u64) << 4) | 1, address as u64] {
                bufs.aux_vec.extend_from_slice(&word.to_le_bytes()).unwrap();
            }
            expected.push(Some(value));
        }
        let copied = copy_varchar_slices(&mut bufs).unwrap();
        assert_eq!(held.len() + copied, bufs.data_vec.len());
        let data = bufs.data_vec.as_ptr_range();
        for (entry, expected) in bufs.aux_vec.as_chunks().0.iter().zip(&expected) {
            let (len, address) = slice_value(entry);
            assert_eq!(expected.map_or(0, |value| value.len()), len);
            assert_eq!(expected.is_none(), entry[0] & 4 != 0);
            if let Some(expected) = expected.filter(|value| !value.is_empty()) {
                assert!(data.contains(&(address as *const u8)));
                // SAFETY: the value lies in the data of the chunk
                let value = unsafe { std::slice::from_raw_parts(address as *const u8, len) };
                assert_eq!(expected, value);
            }
        }
    }
}
