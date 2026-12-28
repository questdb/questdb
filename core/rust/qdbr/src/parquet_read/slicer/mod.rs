pub mod rle;

#[cfg(test)]
mod tests;

use crate::allocator::{AcVec, AllocFailure};
use crate::kernel::simd::Tier;
use crate::parquet::error::{fmt_err, ParquetError, ParquetResult};
use crate::parquet_read::decoders::{DeltaLengthValues, MiniblockIterator};
use crate::parquet_read::page::ValuePosition;
use parquet2::encoding::delta_bitpacked;

use std::mem::size_of;
use std::ptr;

/// Trait for types that can receive bytes (used by DataPageSlicer)
pub trait ByteSink {
    fn extend_from_slice(&mut self, data: &[u8]) -> ParquetResult<()>;
    fn extend_from_slice_safe(&mut self, data: &[u8]) -> ParquetResult<()>;
}

pub trait Converter<const N: usize> {
    fn convert<S: ByteSink>(input: &[u8], output: &mut S) -> ParquetResult<()>;
}

impl ByteSink for AcVec<u8> {
    #[inline(always)]
    fn extend_from_slice(&mut self, data: &[u8]) -> ParquetResult<()> {
        // SAFETY: Caller ensures capacity via reserve()
        unsafe {
            let len = self.len();
            ptr::copy_nonoverlapping(data.as_ptr(), self.as_mut_ptr().add(len), data.len());
            self.set_len(len + data.len());
        }
        Ok(())
    }

    #[inline]
    fn extend_from_slice_safe(&mut self, data: &[u8]) -> ParquetResult<()> {
        AcVec::extend_from_slice(self, data).map_err(|_| {
            fmt_err!(
                OutOfMemory(Some(AllocFailure::OutOfMemory {
                    requested_size: data.len()
                })),
                "AcVec capacity overflow"
            )
        })
    }
}

impl ByteSink for Vec<u8> {
    #[inline]
    fn extend_from_slice(&mut self, data: &[u8]) -> ParquetResult<()> {
        // SAFETY: Caller ensures capacity via reserve()
        unsafe {
            let len = self.len();
            ptr::copy_nonoverlapping(data.as_ptr(), self.as_mut_ptr().add(len), data.len());
            self.set_len(len + data.len());
        }
        Ok(())
    }

    #[inline]
    fn extend_from_slice_safe(&mut self, data: &[u8]) -> ParquetResult<()> {
        Vec::extend_from_slice(self, data);
        Ok(())
    }
}

pub trait DataPageSlicer {
    fn next(&mut self) -> ParquetResult<&[u8]>;
    fn next_into<S: ByteSink>(&mut self, dest: &mut S) -> ParquetResult<()>;
    /// Only called by fixed-size column decoders.
    fn next_slice_into<S: ByteSink>(&mut self, count: usize, dest: &mut S) -> ParquetResult<()>;
    /// Returns a contiguous chunk of `count` fixed-size values if available.
    /// Implementations that cannot provide borrowed contiguous slices return `None`.
    fn next_raw_slice(&mut self, _count: usize) -> Option<&[u8]> {
        None
    }
    fn skip(&mut self, count: usize) -> ParquetResult<()>;
    fn count(&self) -> usize;
    /// How many bytes the values have that are left, about.
    fn data_size(&mut self) -> ParquetResult<usize>;

    /// Returns the unread tail of the buffer starting at the next value, together with the byte
    /// length of that value (`len <= tail.len()`). Callers may read up to `tail.len()` bytes
    /// starting at `tail.as_ptr()` for SIMD fast paths without violating slice provenance.
    #[inline(always)]
    fn next_tail(&mut self) -> ParquetResult<(&[u8], usize)> {
        let value = self.next()?;
        Ok((value, value.len()))
    }

    /// See `Pushable::position`.
    fn position(&self, _read: usize) -> ValuePosition {
        ValuePosition::default()
    }

    /// See `Pushable::resume`.
    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.skip(at.values)
    }
}

pub struct DataPageFixedSlicer<'a, const N: usize> {
    data: &'a [u8],
    pos: usize,
    sliced_row_count: usize,
}

impl<const N: usize> DataPageSlicer for DataPageFixedSlicer<'_, N> {
    #[inline]
    fn next(&mut self) -> ParquetResult<&[u8]> {
        // Bounds-check the slice: a foreign or corrupt page whose element count
        // (driven by the definition/repetition levels) exceeds the values buffer
        // must not index out of bounds and panic, aborting the JVM across JNI.
        let res = self
            .data
            .get(self.pos..self.pos + N)
            .ok_or_else(|| fmt_err!(Layout, "fixed value exceeds values buffer"))?;
        self.pos += N;
        Ok(res)
    }

    #[inline]
    fn next_into<S: ByteSink>(&mut self, dest: &mut S) -> ParquetResult<()> {
        let res = self
            .data
            .get(self.pos..self.pos + N)
            .ok_or_else(|| fmt_err!(Layout, "fixed value exceeds values buffer"))?;
        self.pos += N;
        dest.extend_from_slice(res)
    }

    #[inline]
    fn next_slice_into<S: ByteSink>(&mut self, count: usize, dest: &mut S) -> ParquetResult<()> {
        let len = N * count;
        let res = self
            .data
            .get(self.pos..self.pos + len)
            .ok_or_else(|| fmt_err!(Layout, "fixed value slice exceeds values buffer"))?;
        self.pos += len;
        dest.extend_from_slice(res)
    }

    #[inline]
    fn next_raw_slice(&mut self, count: usize) -> Option<&[u8]> {
        let len = N * count;
        // Returns None (the trait's "cannot provide a borrowed slice" signal)
        // rather than indexing out of bounds and panicking on a foreign/corrupt
        // page.
        let res = self.data.get(self.pos..self.pos + len)?;
        self.pos += len;
        Some(res)
    }

    #[inline]
    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        let bytes = N.saturating_mul(count);
        if bytes > self.data.len() - self.pos {
            return Err(fmt_err!(Layout, "fixed value skip exceeds values buffer"));
        }
        self.pos += bytes;
        Ok(())
    }

    fn count(&self) -> usize {
        self.sliced_row_count
    }

    fn data_size(&mut self) -> ParquetResult<usize> {
        Ok(self.sliced_row_count * N)
    }
}

impl<'a, const N: usize> DataPageFixedSlicer<'a, N> {
    pub fn new(data: &'a [u8], row_count: usize) -> Self {
        Self { data, pos: 0, sliced_row_count: row_count }
    }
}

/// Validates a delta-decoded byte length from a (possibly foreign) page. Lengths
/// are byte counts, so reject negative or out-of-i32-range values up front rather
/// than letting `as usize` wrap them into a huge slice bound that panics. The
/// remaining in-range value is still bounds-checked against the actual buffer at
/// use, which rejects an oversized-but-positive length.
#[inline]
fn checked_len(value: i64) -> ParquetResult<i32> {
    let len = i32::try_from(value).map_err(|_| fmt_err!(Layout, "delta length out of range"))?;
    if len < 0 {
        return Err(fmt_err!(Layout, "negative delta length"));
    }
    Ok(len)
}

/// Collects up to `limit` delta-encoded lengths into a `Vec<i32>`, reserving the
/// buffer fallibly so an oversized or amplified foreign page surfaces a
/// recoverable `OutOfMemory` error instead of aborting the JVM.
///
/// The DELTA length/prefix/suffix streams decode up front into a `Vec`. `limit`
/// is the slicer's row count -- `row_hi`, the read range's upper bound, clamped to
/// the page's row count and so bounded by the page header's `num_values` (an
/// attacker-controlled field up to `i32::MAX`). A bit-width-0 delta miniblock expands to
/// `values_per_mini_block` entries while consuming no buffer bytes, so a tiny
/// page can declare billions of values; `take(limit)` caps the iteration at the
/// page's row count and `try_reserve_exact(limit)` makes the up-front sizing
/// fallible. A plain `collect` reserves the same capacity infallibly and aborts
/// the process when the allocator refuses the resulting multi-gigabyte request.
/// `checked_len` validates each value's range, not the count, so this reservation
/// is the only guard against the allocation. Classified `OutOfMemory` (not
/// `Layout`) so a parquet merge under `ApplyWal2TableJob` backs off and retries
/// on transient memory pressure rather than suspending the table.
fn collect_checked_lengths<E>(
    iter: impl Iterator<Item = Result<i64, E>>,
    limit: usize,
    what: &'static str,
) -> ParquetResult<Vec<i32>> {
    let mut lengths: Vec<i32> = Vec::new();
    lengths.try_reserve_exact(limit).map_err(|_| {
        fmt_err!(
            OutOfMemory(None),
            "cannot allocate {limit} delta {what} values"
        )
    })?;
    for value in iter.take(limit) {
        let value = value.map_err(|_| fmt_err!(Layout, "not enough {what} values to iterate"))?;
        lengths.push(checked_len(value)?);
    }
    Ok(lengths)
}

/// Returns the byte length of a DELTA_BINARY_PACKED length stream, i.e. the
/// offset at which the concatenated value bytes that follow it begin.
///
/// A DELTA_BYTE_ARRAY slicer must skip the WHOLE length stream to reach what follows it.
/// Deriving the offset from `delta_bitpacked::Decoder::consumed_bytes()` after a
/// `take(row_count)` is wrong for a partial range read (`row_count` below the
/// page's value count): `take` stops before entering the later delta blocks, so
/// `consumed_bytes()` omits their bytes and the data slice starts inside the
/// length stream, shifting every value (silent corruption) or tripping a
/// "length exceeds values buffer" error on a valid page.
///
/// `MiniblockIterator::get_end_pointer` instead steps over the whole block/
/// miniblock structure, so the result does not depend on how many values a
/// caller later reads. The walk is bounded by the buffer size -- every block
/// consumes at least its header bytes -- not by the attacker-controlled declared
/// value count, so it cannot be amplified into an unbounded loop by a foreign
/// page. This is the same primitive that [`DeltaLengthValues`] uses to locate its
/// data region.
///
/// `MiniblockIterator` enforces the parquet spec's stricter miniblock granularity
/// (a multiple of 32, the pack width QuestDB's value decoder needs) than the
/// parquet2 length decoder that produced the values (a multiple of 8). A foreign
/// page whose miniblock size is a non-spec multiple of 8 but not 32 therefore
/// decodes on a full read (the `consumed_bytes()` path, no `MiniblockIterator`)
/// yet is cleanly rejected here on a partial read -- an error, never corruption.
fn delta_stream_byte_len(data: &[u8]) -> ParquetResult<usize> {
    let (iter, _): (MiniblockIterator<i32>, _) = MiniblockIterator::try_new(data)?;
    let end = iter.get_end_pointer()?;
    Ok(end as usize - data.as_ptr() as usize)
}

/// The values of a DELTA_LENGTH_BYTE_ARRAY page, see [`DeltaLengthValues`].
pub struct DeltaLengthArraySlicer<'a> {
    values: DeltaLengthValues<'a, { i32::MAX as u32 }>,
    sliced_row_count: usize,
}

impl DataPageSlicer for DeltaLengthArraySlicer<'_> {
    #[inline(always)]
    fn next(&mut self) -> ParquetResult<&[u8]> {
        self.values.next()
    }

    #[inline]
    fn next_into<S: ByteSink>(&mut self, dest: &mut S) -> ParquetResult<()> {
        dest.extend_from_slice(self.values.next()?)
    }

    #[inline]
    fn next_slice_into<S: ByteSink>(&mut self, count: usize, dest: &mut S) -> ParquetResult<()> {
        for _ in 0..count {
            self.next_into(dest)?;
        }
        Ok(())
    }

    #[inline]
    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.values.skip(count)
    }

    fn count(&self) -> usize {
        self.sliced_row_count
    }

    fn data_size(&mut self) -> ParquetResult<usize> {
        self.values.data_size()
    }

    #[inline(always)]
    fn next_tail(&mut self) -> ParquetResult<(&[u8], usize)> {
        self.values.next_tail()
    }

    fn position(&self, read: usize) -> ValuePosition {
        self.values.position(read)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.values.resume(at)
    }
}

impl<'a> DeltaLengthArraySlicer<'a> {
    pub fn try_new(data: &'a [u8], sliced_row_count: usize) -> ParquetResult<Self> {
        let values = DeltaLengthValues::try_new(data, Tier::detect())?;
        Ok(Self { values, sliced_row_count })
    }
}

pub struct DeltaBytesArraySlicer<'a> {
    prefix: std::vec::IntoIter<i32>,
    suffix: std::vec::IntoIter<i32>,
    data: &'a [u8],
    data_offset: usize,
    sliced_row_count: usize,
    last_value: Vec<u8>,
}

impl<'a> DataPageSlicer for DeltaBytesArraySlicer<'a> {
    fn next(&mut self) -> ParquetResult<&[u8]> {
        let prefix_len = self
            .prefix
            .next()
            .ok_or_else(|| fmt_err!(Layout, "not enough prefix values to iterate"))?
            as usize;
        let suffix_len = self
            .suffix
            .next()
            .ok_or_else(|| fmt_err!(Layout, "not enough suffix values to iterate"))?
            as usize;
        // Bounds-check the suffix slice: an oversized suffix length (a corrupt or
        // foreign page) must not index out of bounds and panic.
        let data = self.data;
        let suffix = data
            .get(self.data_offset..self.data_offset + suffix_len)
            .ok_or_else(|| fmt_err!(Layout, "suffix length exceeds values buffer"))?;
        self.last_value.truncate(prefix_len);
        self.last_value.extend_from_slice(suffix);
        self.data_offset += suffix_len;
        Ok(self.last_value.as_slice())
    }

    fn next_into<S: ByteSink>(&mut self, dest: &mut S) -> ParquetResult<()> {
        let prefix_len = self
            .prefix
            .next()
            .ok_or_else(|| fmt_err!(Layout, "not enough prefix values to iterate"))?
            as usize;
        let suffix_len = self
            .suffix
            .next()
            .ok_or_else(|| fmt_err!(Layout, "not enough suffix values to iterate"))?
            as usize;
        let data = self.data;
        let suffix = data
            .get(self.data_offset..self.data_offset + suffix_len)
            .ok_or_else(|| fmt_err!(Layout, "suffix length exceeds values buffer"))?;
        self.last_value.truncate(prefix_len);
        self.last_value.extend_from_slice(suffix);
        self.data_offset += suffix_len;
        dest.extend_from_slice_safe(&self.last_value)
    }

    #[inline]
    fn next_slice_into<S: ByteSink>(&mut self, count: usize, dest: &mut S) -> ParquetResult<()> {
        for _ in 0..count {
            self.next_into(dest)?;
        }
        Ok(())
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        for _ in 0..count {
            self.next()?;
        }
        Ok(())
    }

    fn count(&self) -> usize {
        self.sliced_row_count
    }

    fn data_size(&mut self) -> ParquetResult<usize> {
        Ok(self.data.len())
    }
}

impl<'a> DeltaBytesArraySlicer<'a> {
    pub fn try_new(
        data: &'a [u8],
        row_count: usize,
        sliced_row_count: usize,
    ) -> ParquetResult<Self> {
        if data.is_empty() {
            // All-null DELTA_BYTE_ARRAY page with an empty values buffer (no delta
            // header): there are no prefix/suffix lengths to decode, the page's
            // definition levels drive push_null, and next() is never called. Avoids
            // the vendored parquet2 delta decoder's 0/0 panic on an empty buffer,
            // mirroring MiniblockIterator::try_new's empty-buffer branch.
            return Ok(Self {
                prefix: Vec::new().into_iter(),
                suffix: Vec::new().into_iter(),
                data,
                data_offset: 0,
                sliced_row_count,
                last_value: vec![],
            });
        }
        let values = data;

        // A DELTA_BYTE_ARRAY page lays out [prefix lengths][suffix lengths][bytes].
        // Decode each length stream and locate where it ends from the same
        // decoder: collect_checked_lengths materializes only the first row_count
        // values (bounding the allocation -- the suffix previously collected its
        // whole attacker-controlled total_count), then the stream's byte length
        // comes from consumed_bytes() when the decoder was exhausted (a full read,
        // O(1)) or from the structural walk when take(row_count) stopped early (a
        // partial range read, where consumed_bytes() would under-count the
        // un-entered blocks and shift both the suffix start and the value bytes).
        let mut prefix_decoder = delta_bitpacked::Decoder::try_new(values)?;
        let prefix = collect_checked_lengths(prefix_decoder.by_ref(), row_count, "prefix")?;
        let prefix_len = if prefix_decoder.size_hint().0 == 0 {
            prefix_decoder.consumed_bytes()
        } else {
            delta_stream_byte_len(values)?
        };

        let suffix_buf = &values[prefix_len..];
        let mut suffix_decoder = delta_bitpacked::Decoder::try_new(suffix_buf)?;
        let suffix = collect_checked_lengths(suffix_decoder.by_ref(), row_count, "suffix")?;
        let suffix_len = if suffix_decoder.size_hint().0 == 0 {
            suffix_decoder.consumed_bytes()
        } else {
            delta_stream_byte_len(suffix_buf)?
        };
        let data_offset = prefix_len + suffix_len;

        Ok(Self {
            prefix: prefix.into_iter(),
            suffix: suffix.into_iter(),
            data: values,
            data_offset,
            sliced_row_count,
            last_value: vec![],
        })
    }
}

pub struct PlainVarSlicer<'a> {
    data: &'a [u8],
    pos: usize,
    sliced_row_count: usize,
}

impl DataPageSlicer for PlainVarSlicer<'_> {
    #[inline(always)]
    fn next_tail(&mut self) -> ParquetResult<(&[u8], usize)> {
        if self.data.len() - self.pos < size_of::<u32>() {
            return Err(no_length_prefix());
        }
        let from = self.pos + size_of::<u32>();
        // SAFETY: the check above guarantees `self.pos + 4 <= self.data.len()`.
        let len = unsafe {
            self.data
                .as_ptr()
                .add(self.pos)
                .cast::<u32>()
                .read_unaligned()
        } as usize;
        // an oversized length (a corrupt/foreign page) must not index out of bounds or overflow
        if len > self.data.len() - from {
            return Err(value_past_the_page());
        }
        self.pos = from + len;
        // SAFETY: `from + len <= self.data.len()`, so `from <= self.data.len()` and `len <= tail.len()`.
        Ok((unsafe { self.data.get_unchecked(from..) }, len))
    }

    #[inline(always)]
    fn next(&mut self) -> ParquetResult<&[u8]> {
        let (tail, len) = self.next_tail()?;
        // SAFETY: `next_tail` guarantees `len <= tail.len()`.
        Ok(unsafe { tail.get_unchecked(..len) })
    }

    #[inline]
    fn next_into<S: ByteSink>(&mut self, dest: &mut S) -> ParquetResult<()> {
        dest.extend_from_slice(self.next()?)
    }

    #[inline]
    fn next_slice_into<S: ByteSink>(&mut self, count: usize, dest: &mut S) -> ParquetResult<()> {
        for _ in 0..count {
            self.next_into(dest)?;
        }
        Ok(())
    }

    #[inline]
    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        for _ in 0..count {
            if self.data.len() - self.pos < size_of::<u32>() {
                return Err(no_length_prefix());
            }
            let from = self.pos + size_of::<u32>();
            // SAFETY: the check above guarantees `self.pos + 4 <= self.data.len()`.
            let len = unsafe {
                self.data
                    .as_ptr()
                    .add(self.pos)
                    .cast::<u32>()
                    .read_unaligned()
            } as usize;
            if len > self.data.len() - from {
                return Err(value_past_the_page());
            }
            self.pos = from + len;
        }
        Ok(())
    }

    #[inline]
    fn count(&self) -> usize {
        self.sliced_row_count
    }

    #[inline]
    fn data_size(&mut self) -> ParquetResult<usize> {
        Ok(self.data.len().saturating_sub(self.pos))
    }

    fn position(&self, read: usize) -> ValuePosition {
        ValuePosition {
            values: read,
            offset: self.pos,
            ..Default::default()
        }
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        if at.offset > self.data.len() {
            return Err(value_past_the_page());
        }
        self.pos = at.offset;
        Ok(())
    }
}

#[cold]
fn no_length_prefix() -> ParquetError {
    fmt_err!(Layout, "not enough data to read length prefix")
}

#[cold]
fn value_past_the_page() -> ParquetError {
    fmt_err!(Layout, "plain length exceeds values buffer")
}

impl<'a> PlainVarSlicer<'a> {
    pub fn new(data: &'a [u8], sliced_row_count: usize) -> Self {
        Self { data, pos: 0, sliced_row_count }
    }
}
