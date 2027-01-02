use crate::parquet::error::ParquetResult;
use crate::parquet_read::column_sink::rows::{push_nulls, VarLayout, VarRows, SPILL_MARKER};
use crate::parquet_read::column_sink::{Pushable, SparseRows, Values};
use crate::parquet_read::decode::rows_at;
use crate::parquet_read::page::ValuePosition;
use crate::parquet_read::slicer::DataPageSlicer;
use crate::parquet_read::ColumnChunkBuffers;
use std::mem::size_of;
use std::ptr;

const VARCHAR_AUX_SIZE: usize = 2 * size_of::<u64>();
pub const ARRAY_AUX_SIZE: usize = 2 * size_of::<u64>();

/// A sink of values of variable length, which the column stores in the layout `L`.
pub struct VarColumnSink<'a, T: DataPageSlicer, L: VarLayout> {
    slicer: &'a mut T,
    buffers: &'a mut ColumnChunkBuffers,
    layout: L,
}

impl<'a, T: DataPageSlicer, L: VarLayout> VarColumnSink<'a, T, L> {
    pub fn new(slicer: &'a mut T, buffers: &'a mut ColumnChunkBuffers, layout: L) -> Self {
        Self { slicer, buffers, layout }
    }

    /// Appends a row for each of the `gaps`, of which there are `count`: the value behind as many
    /// others.
    #[inline(always)]
    fn append_values(
        &mut self,
        count: usize,
        gaps: impl Iterator<Item = usize>,
    ) -> ParquetResult<()> {
        let mut to = VarRows::new::<L>(self.buffers, count)?;
        for gap in gaps {
            if gap > 0 {
                self.slicer.skip(gap)?;
            }
            let (tail, size) = self.slicer.next_tail()?;
            // SAFETY: there is room for a row for each gap, and `next_tail` guarantees `size <= tail.len()`.
            unsafe { self.layout.push(&mut to, tail, size)? };
        }
        to.finish();
        Ok(())
    }

    /// Appends `rows`: those that have a value as [`Self::append_values`], and NULL for the others.
    #[inline(always)]
    fn append_sparse(
        &mut self,
        rows: SparseRows<'_>,
        mut gaps: impl Iterator<Item = usize>,
    ) -> ParquetResult<()> {
        let mut to = VarRows::new::<L>(self.buffers, rows.len)?;
        let end = rows.offset + rows.len;
        let mut pos = rows.offset;
        while pos < end {
            let (mut word, count) = rows_at(rows.bits, pos, end);
            pos += count;
            for _ in 0..count {
                if word & 1 != 0 {
                    let gap = gaps.next();
                    debug_assert!(
                        gap.is_some(),
                        "append_sparse bitmap has more set bits than values"
                    );
                    let gap = gap.unwrap_or(0);
                    if gap > 0 {
                        self.slicer.skip(gap)?;
                    }
                    let (tail, size) = self.slicer.next_tail()?;
                    // SAFETY: there is room for all rows, and `next_tail` guarantees `size <= tail.len()`.
                    unsafe { self.layout.push(&mut to, tail, size)? };
                } else {
                    // SAFETY: as above.
                    unsafe { self.layout.push_null(&mut to)? };
                }
                word >>= 1;
            }
        }
        debug_assert!(
            gaps.next().is_none(),
            "append_sparse did not consume all values"
        );
        to.finish();
        Ok(())
    }
}

impl<T: DataPageSlicer, L: VarLayout> Pushable for VarColumnSink<'_, T, L> {
    const SPREADS: bool = true;

    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        let bytes = if L::NEEDS_DATA_VEC {
            self.slicer.data_size()?
        } else {
            0
        };
        self.layout.reserve(self.buffers, count, bytes)
    }

    fn reserve_partial(
        &mut self,
        output_rows: usize,
        value_rows: usize,
        page_rows: usize,
    ) -> ParquetResult<()> {
        let bytes = if L::NEEDS_DATA_VEC {
            self.slicer.data_size_for(value_rows, page_rows)?
        } else {
            0
        };
        self.layout.reserve(self.buffers, output_rows, bytes)
    }

    fn push(&mut self) -> ParquetResult<()> {
        self.push_slice(1)
    }

    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        self.append_values(count, std::iter::repeat_n(0, count))
    }

    fn push_null(&mut self) -> ParquetResult<()> {
        self.push_nulls(1)
    }

    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        push_nulls(self.layout, self.buffers, count)
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.slicer.skip(count)
    }

    fn push_values(&mut self, values: Values<'_>) -> ParquetResult<()> {
        match values {
            Values::Next(count) => self.push_slice(count),
            Values::Numbers { numbers, next } => {
                self.append_values(numbers.len(), gaps(numbers, next))
            }
        }
    }

    fn push_sparse(&mut self, rows: SparseRows<'_>, values: Values<'_>) -> ParquetResult<()> {
        match values {
            Values::Next(count) => self.append_sparse(rows, std::iter::repeat_n(0, count)),
            Values::Numbers { numbers, next } => self.append_sparse(rows, gaps(numbers, next)),
        }
    }

    fn position(&self, read: usize) -> ValuePosition {
        self.slicer.position(read)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.slicer.resume(at)
    }
}

/// How many values lie before each of those with these numbers, behind the one before it or from the
/// value `next` on.
#[inline(always)]
fn gaps(numbers: &[i64], mut next: i64) -> impl Iterator<Item = usize> + '_ {
    numbers.iter().map(move |&number| {
        debug_assert!(
            number >= next,
            "non-ascending value number {number} < next {next}"
        );
        let gap = number - next;
        next = number + 1;
        gap as usize
    })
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
    bufs.clear_slice_pages();
    bufs.refresh_ptrs()?;
    Ok(copied)
}

/// The length and the address of the value of a VarcharSlice entry, a length of 0 for a NULL or
/// an empty value.
#[inline(always)]
fn slice_value(entry: &[u8; VARCHAR_AUX_SIZE]) -> (usize, usize) {
    let [header, address] = entry_words(entry);
    ((header as u32 >> 4) as usize, address as usize)
}

#[inline(always)]
fn entry_words(entry: &[u8; VARCHAR_AUX_SIZE]) -> [u64; 2] {
    [&entry[..8], &entry[8..]].map(|word| {
        let mut bytes = [0; 8];
        bytes.copy_from_slice(word);
        u64::from_le_bytes(bytes)
    })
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
    for entry in bufs.aux_vec.as_chunks_mut().0 {
        let [header, place] = entry_words(entry);
        if header & SPILL_MARKER != 0 {
            entry[..8].copy_from_slice(&(header & !SPILL_MARKER).to_le_bytes());
            entry[8..].copy_from_slice(&(data_base + place).to_le_bytes());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::parquet_read::column_sink::rows::tests::{random_values, Reference};
    use crate::parquet_read::column_sink::rows::{Binary, RawArray, Utf16, Varchar, VarcharSlice};
    use crate::parquet_read::slicer::PlainVarSlicer;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    /// Pushes the rows of a PLAIN page in all ways that a [`Pushable`] has.
    fn check_pushes<L: Reference>(layout: L) {
        let state = TestAllocatorState::new();
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        for round in 0..300 {
            let count = rng.random_range(1..400);
            let values = random_values(&mut rng, count, true);
            let mut page = Vec::new();
            for value in &values {
                page.extend_from_slice(&(value.len() as u32).to_le_bytes());
                page.extend_from_slice(value);
            }
            let mut at = 0;
            let values = values.iter().map(|value| {
                at += size_of::<u32>() + value.len();
                &page[at - value.len()..at]
            });
            let mut values = (0i64..).zip(values).peekable();

            let mut expected = ColumnChunkBuffers::new(state.allocator());
            let mut actual = ColumnChunkBuffers::new(state.allocator());
            let mut slicer = PlainVarSlicer::new(&page, count);
            let mut sink = VarColumnSink::new(&mut slicer, &mut actual, layout);
            sink.reserve(count).unwrap();
            let mut append = |value| {
                layout.append(&mut expected.aux_vec, &mut expected.data_vec, value);
            };
            // the number of the value that the sink reads next
            let mut next = 0;
            while let Some(&(first, _)) = values.peek() {
                let most = rng.random_range(1..150).min(count - first as usize);
                // all of the next values, or some of them
                let is_filtered = rng.random::<bool>();
                let (numbers, kept): (Vec<i64>, Vec<&[u8]>) = values
                    .by_ref()
                    .take(most)
                    .filter(|_| !is_filtered || rng.random_ratio(1, 3))
                    .unzip();
                let pushed = match is_filtered {
                    true => Values::Numbers { numbers: &numbers, next },
                    false => {
                        sink.skip((first - next) as usize).unwrap();
                        Values::Next(most)
                    }
                };
                match rng.random_range(0..3) {
                    0 => {
                        sink.push_values(pushed).unwrap();
                        kept.iter().for_each(|value| append(Some(*value)));
                    }
                    1 if is_filtered => {
                        for (number, value) in numbers.iter().zip(&kept) {
                            sink.skip((number - next) as usize).unwrap();
                            sink.push().unwrap();
                            sink.push_null().unwrap();
                            sink.push_nulls(2).unwrap();
                            next = number + 1;
                            append(Some(*value));
                            (0..3).for_each(|_| append(None));
                        }
                    }
                    _ => {
                        // rows with a value from some bit on, and others between them
                        let offset = rng.random_range(0..70);
                        let mut is_set = vec![false; offset];
                        for value in &kept {
                            let nulls = rng.random_range(0..3);
                            is_set.resize(is_set.len() + nulls, false);
                            (0..nulls).for_each(|_| append(None));
                            is_set.push(true);
                            append(Some(*value));
                        }
                        let mut bits = vec![0u8; is_set.len().div_ceil(8)];
                        for row in (0..is_set.len()).filter(|&row| is_set[row]) {
                            bits[row / 8] |= 1 << (row % 8);
                        }
                        let len = is_set.len() - offset;
                        let rows = SparseRows { bits: &bits, offset, len, values: kept.len() };
                        sink.push_sparse(rows, pushed).unwrap();
                    }
                }
                next = match is_filtered {
                    true => numbers.last().map_or(next, |last| last + 1),
                    false => first + most as i64,
                };
            }
            let message = format!("{layout:?}, round {round}");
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
    fn a_sink_pushes_values_and_nulls_in_all_layouts() {
        let slice = VarcharSlice { is_ascii: false };
        check_pushes(Varchar);
        check_pushes(slice);
        check_pushes(Utf16);
        check_pushes(Binary);
        check_pushes(RawArray);
    }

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
                    push_nulls(VarcharSlice { is_ascii: false }, &mut bufs, 1).unwrap();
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

    #[test]
    fn spilled_varchar_slice_fixup_converts_only_spilled_entries() {
        let tas = TestAllocatorState::new();
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let direct = b"direct-page-value";
        let slice = VarcharSlice { is_ascii: true };

        {
            let mut rows = VarRows::new::<VarcharSlice>(&mut bufs, 1).unwrap();
            // SAFETY: room for 1 entry.
            unsafe { slice.push(&mut rows, direct, direct.len()) }.unwrap();
            rows.finish();
        }
        {
            // Force data_vec reallocations across spilled entries formatted with SPILL_MARKER.
            let big = vec![b'x'; 8_192];
            let push_spilled = |bufs: &mut ColumnChunkBuffers, value: Option<&[u8]>| {
                let entry: [u64; 2] = match value {
                    None => [4, 0],
                    Some([]) => [3, 0],
                    Some(bytes) => {
                        let offset = bufs.data_vec.len() as u64;
                        bufs.data_vec.extend_from_slice(bytes).unwrap();
                        let ascii = u64::from(bytes.is_ascii()) << 1;
                        let header = ((bytes.len() as u64) << 4) | ascii | 1;
                        [header | SPILL_MARKER, offset]
                    }
                };
                for word in entry {
                    bufs.aux_vec.extend_from_slice(&word.to_le_bytes()).unwrap();
                }
            };
            push_spilled(&mut bufs, Some(b"first"));
            push_spilled(&mut bufs, Some(b""));
            push_spilled(&mut bufs, None);
            push_spilled(&mut bufs, Some(&big));
            push_spilled(&mut bufs, Some(b"last"));
        }

        fixup_varchar_slice_spill_pointers(&mut bufs);

        let entries = bufs.aux_vec.as_chunks::<VARCHAR_AUX_SIZE>().0;
        assert_eq!(entries.len(), 6);
        let read = |entry: &[u8; VARCHAR_AUX_SIZE]| {
            let [header, addr] = entry_words(entry);
            assert_eq!(header & SPILL_MARKER, 0, "spill marker must be cleared");
            if entry[0] & 4 != 0 {
                return None;
            }
            let len = (header as u32 >> 4) as usize;
            if len == 0 {
                return Some(Vec::new());
            }
            // SAFETY: direct points into `direct`, spilled entries point into `bufs.data_vec`.
            Some(unsafe { std::slice::from_raw_parts(addr as *const u8, len) }.to_vec())
        };
        assert_eq!(read(&entries[0]).as_deref(), Some(direct.as_slice()));
        assert_eq!(read(&entries[1]).as_deref(), Some(b"first".as_slice()));
        assert_eq!(read(&entries[2]).as_deref(), Some(b"".as_slice()));
        assert_eq!(read(&entries[3]), None);
        assert_eq!(
            read(&entries[4]).as_deref(),
            Some(vec![b'x'; 8_192].as_slice())
        );
        assert_eq!(read(&entries[5]).as_deref(), Some(b"last".as_slice()));
    }
}
