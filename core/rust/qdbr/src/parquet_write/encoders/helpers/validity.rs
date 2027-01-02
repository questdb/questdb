use std::io;

use crate::parquet_write::util::{
    encode_all_ones_def_levels, encode_all_zeros_def_levels,
    encode_primitive_def_levels_from_bitmap,
};
use parquet2::write::Version;

#[derive(Clone, Copy, Debug, Default)]
pub struct DefLevelsMeta {
    pub definition_levels_byte_length: usize,
    pub null_count: usize,
}

#[derive(Debug, Default)]
pub struct FlatValidity {
    bits: Vec<u8>,
    write_idx: usize,
    num_rows: usize,
    null_count: usize,
}

impl FlatValidity {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn reset(&mut self, num_rows: usize) {
        self.write_idx = 0;
        self.num_rows = num_rows;
        self.null_count = 0;

        let required_bytes = num_rows.saturating_add(7) / 8;
        if self.bits.len() < required_bytes {
            self.bits.resize(required_bytes, 0);
        }
    }

    /// Resets for streaming row-by-row accumulation when the final page row count is not
    /// known upfront (e.g., byte-sized variable-length data pages). Keeps the backing buffer.
    #[inline]
    pub fn clear_streaming(&mut self) {
        self.write_idx = 0;
        self.num_rows = 0;
        self.null_count = 0;
    }

    /// Ensures the backing byte buffer has space for `byte_idx` and initializes newly exposed
    /// bytes to zero.
    #[inline]
    fn ensure_byte(&mut self, byte_idx: usize) {
        if byte_idx >= self.bits.len() {
            self.bits.resize(byte_idx + 1, 0);
        }
    }

    #[inline]
    pub fn push_present_growing(&mut self) {
        let byte_idx = self.write_idx / 8;
        let bit_idx = self.write_idx % 8;
        self.ensure_byte(byte_idx);
        self.bits[byte_idx] |= 1u8 << bit_idx;
        self.write_idx += 1;
        self.num_rows = self.write_idx;
    }

    #[inline]
    pub fn push_null_growing(&mut self) {
        let byte_idx = self.write_idx / 8;
        let bit_idx = self.write_idx % 8;
        self.ensure_byte(byte_idx);
        self.bits[byte_idx] &= !(1u8 << bit_idx);
        self.write_idx += 1;
        self.num_rows = self.write_idx;
        self.null_count += 1;
    }

    /// Appends `count` consecutive null bits in streaming mode, clearing full bytes in bulk.
    #[inline]
    pub fn push_nulls_growing(&mut self, mut count: usize) {
        if count == 0 {
            return;
        }
        let end_idx = self.write_idx + count;
        let end_bytes = end_idx.div_ceil(8);
        if self.bits.len() < end_bytes {
            self.bits.resize(end_bytes, 0);
        }
        self.null_count += count;
        let bit_offset = self.write_idx % 8;
        if bit_offset != 0 {
            let take = count.min(8 - bit_offset);
            let mask = ((1u16 << take) - 1) as u8;
            self.bits[self.write_idx / 8] &= !(mask << bit_offset);
            self.write_idx += take;
            count -= take;
        }
        let full_bytes = count / 8;
        if full_bytes > 0 {
            let byte_start = self.write_idx / 8;
            self.bits[byte_start..byte_start + full_bytes].fill(0);
            self.write_idx += full_bytes * 8;
            count -= full_bytes * 8;
        }
        if count > 0 {
            let mask = ((1u16 << count) - 1) as u8;
            self.bits[self.write_idx / 8] &= !mask;
            self.write_idx += count;
        }
        self.num_rows = self.write_idx;
    }

    /// Exposes the backing byte buffer for bulk SIMD validity construction after [`reset`].
    /// Caller must fill all `num_rows` bits and pass the exact `null_count` to
    /// [`set_filled_counts`].
    #[inline]
    pub fn bits_mut(&mut self) -> &mut [u8] {
        let used_bytes = self.num_rows.div_ceil(8);
        &mut self.bits[..used_bytes]
    }

    /// Records completion after a caller filled [`bits_mut`] directly.
    #[inline]
    pub fn set_filled_counts(&mut self, num_rows: usize, null_count: usize) {
        debug_assert_eq!(num_rows, self.num_rows);
        debug_assert!(null_count <= num_rows);
        self.write_idx = num_rows;
        self.null_count = null_count;
    }

    #[inline]
    pub fn push_present(&mut self) {
        debug_assert!(self.write_idx < self.num_rows);
        let byte_idx = self.write_idx / 8;
        let bit_idx = self.write_idx % 8;
        self.bits[byte_idx] |= 1u8 << bit_idx;
        self.write_idx += 1;
    }

    #[inline]
    pub fn push_null(&mut self) {
        debug_assert!(self.write_idx < self.num_rows);
        let byte_idx = self.write_idx / 8;
        let bit_idx = self.write_idx % 8;
        self.bits[byte_idx] &= !(1u8 << bit_idx);
        self.write_idx += 1;
        self.null_count += 1;
    }

    /// Number of nulls pushed since the last [`reset`](Self::reset). The
    /// bitmap accumulates this as rows arrive, so callers can read it back
    /// instead of re-scanning the source values.
    #[inline]
    pub fn null_count(&self) -> usize {
        self.null_count
    }

    pub fn encode_def_levels(
        &self,
        buffer: &mut Vec<u8>,
        version: Version,
    ) -> io::Result<DefLevelsMeta> {
        debug_assert_eq!(self.write_idx, self.num_rows);

        let start = buffer.len();
        if self.num_rows == 0 {
            return Ok(DefLevelsMeta {
                definition_levels_byte_length: 0,
                null_count: self.null_count,
            });
        }

        if self.null_count == 0 {
            encode_all_ones_def_levels(buffer, self.num_rows, version);
        } else if self.null_count == self.num_rows {
            encode_all_zeros_def_levels(buffer, self.num_rows, version);
        } else {
            let used_bytes = self.num_rows.saturating_add(7) / 8;
            encode_primitive_def_levels_from_bitmap(
                buffer,
                &self.bits[..used_bytes],
                self.num_rows,
                version,
            )?;
        }

        Ok(DefLevelsMeta {
            definition_levels_byte_length: buffer.len() - start,
            null_count: self.null_count,
        })
    }
}
