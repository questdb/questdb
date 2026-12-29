//! The entries of a VARCHAR column: their constants, which the reader and the writer share, and what
//! the writer finds in them. The encoders (`varchar_to_page`, `varchar_to_dict_pages`) live in
//! `parquet_write/encoders/plain.rs`, and the appender of rows in `parquet_read/column_sink/rows.rs`.

use std::simd::num::SimdUint;
use std::simd::{u8x16, u8x64};

use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};

pub(crate) const HEADER_FLAG_INLINED: u8 = 1 << 0;
pub(crate) const HEADER_FLAG_ASCII: u8 = 1 << 1;
pub(crate) const HEADER_FLAG_NULL: u8 = 1 << 2;
pub(crate) const HEADER_FLAGS_WIDTH: u32 = 4;
pub(crate) const VARCHAR_MAX_BYTES_FULLY_INLINED: usize = 9;
/// The first length that the 28 bits of a header do not hold.
pub(crate) const LENGTH_LIMIT_BYTES: usize = 1usize << 28;
pub(crate) const VARCHAR_MAX_COLUMN_SIZE: usize = 1usize << 48;

pub fn is_column_ascii(aux: &[[u8; 16]]) -> bool {
    for entry in aux.iter() {
        let header = entry[0];
        if header & HEADER_FLAG_NULL != 0 {
            continue;
        }
        if header & HEADER_FLAG_ASCII == 0 {
            return false;
        }
    }
    true
}

#[cfg(test)]
thread_local! {
    /// Calls of [`are_bytes_ascii`] or [`are_slices_ascii`] on this thread: tests count them to
    /// prove that a writer which keeps no ASCII flags skips the check.
    pub(crate) static ARE_BYTES_ASCII_CALLS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

#[inline(always)]
fn slice_is_ascii_simd(bytes: &[u8]) -> bool {
    const BLOCK: usize = 4096;
    let (blocks, mut rem) = bytes.as_chunks::<BLOCK>();
    for block in blocks {
        let mut acc = u8x64::splat(0);
        for chunk in block.as_chunks::<64>().0 {
            acc |= u8x64::from_array(*chunk);
        }
        if (acc.reduce_or() & 0x80) != 0 {
            return false;
        }
    }
    let (chunks64, tail64) = rem.as_chunks::<64>();
    if !chunks64.is_empty() {
        let mut acc = u8x64::splat(0);
        for chunk in chunks64 {
            acc |= u8x64::from_array(*chunk);
        }
        if (acc.reduce_or() & 0x80) != 0 {
            return false;
        }
    }
    rem = tail64;
    let (chunks16, tail16) = rem.as_chunks::<16>();
    if !chunks16.is_empty() {
        let mut acc = u8x16::splat(0);
        for chunk in chunks16 {
            acc |= u8x16::from_array(*chunk);
        }
        if (acc.reduce_or() & 0x80) != 0 {
            return false;
        }
    }
    rem = tail16;
    let (chunks8, tail8) = rem.as_chunks::<8>();
    let mut word_acc = 0u64;
    for chunk in chunks8 {
        word_acc |= u64::from_le_bytes(*chunk);
    }
    if (word_acc & 0x8080_8080_8080_8080) != 0 {
        return false;
    }
    let mut byte_acc = 0u8;
    for &b in tail8 {
        byte_acc |= b;
    }
    (byte_acc & 0x80) == 0
}

struct AreBytesAscii<'a> {
    bytes: &'a [u8],
}

impl SimdTask for AreBytesAscii<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        slice_is_ascii_simd(self.bytes)
    }
}

struct AreSlicesAscii<'a> {
    slices: &'a [&'a [u8]],
}

impl SimdTask for AreSlicesAscii<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        for &slice in self.slices {
            if !slice_is_ascii_simd(slice) {
                return false;
            }
        }
        true
    }
}

/// Whether every byte is ASCII, dispatched on the active SIMD tier (`AVX-512` / `AVX2` / `NEON`).
/// OR-reduces 4 KiB blocks in 64-byte SIMD vectors and stops at the first non-ASCII block.
pub fn are_bytes_ascii(bytes: &[u8]) -> bool {
    #[cfg(test)]
    ARE_BYTES_ASCII_CALLS.with(|calls| calls.set(calls.get() + 1));
    dispatch(Tier::detect(), AreBytesAscii { bytes })
}

/// Whether every byte across all `slices` is ASCII, using a single SIMD tier dispatch for the
/// entire slice batch (used by `RleDictionary` and `Plain` VARCHAR encoders).
pub fn are_slices_ascii(slices: &[&[u8]]) -> bool {
    #[cfg(test)]
    ARE_BYTES_ASCII_CALLS.with(|calls| calls.set(calls.get() + 1));
    dispatch(Tier::detect(), AreSlicesAscii { slices })
}

/// The first 4 bytes of the entry of a NULL in a VarcharSlice column: its NULL bit alone. The JIT
/// finds a NULL of either VARCHAR layout by comparing the first 8 bytes with 4.
pub const SLICE_NULL_HEADER: u32 = HEADER_FLAG_NULL as u32;

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a 16-byte inlined aux entry for a short ASCII string (≤9 bytes).
    fn make_inlined_entry(value: &[u8]) -> [u8; 16] {
        assert!(value.len() <= VARCHAR_MAX_BYTES_FULLY_INLINED);
        let mut entry = [0u8; 16];
        let flags = HEADER_FLAG_INLINED | HEADER_FLAG_ASCII;
        entry[0] = ((value.len() as u8) << HEADER_FLAGS_WIDTH) | flags;
        entry[1..1 + value.len()].copy_from_slice(value);
        // offset bytes (10..16) left as zero
        entry
    }

    /// Build a 16-byte null aux entry.
    fn make_null_entry() -> [u8; 16] {
        let mut entry = [0u8; 16];
        entry[0] = HEADER_FLAG_NULL;
        entry
    }

    #[test]
    fn test_are_bytes_ascii_finds_a_non_ascii_byte_anywhere() {
        let mut bytes = vec![b'a'; 3 * 4096 + 100];
        assert!(are_bytes_ascii(&bytes));
        assert!(are_bytes_ascii(&[]));
        for pos in [0, 63, 64, 4095, 4096, 8191, 3 * 4096, bytes.len() - 1] {
            bytes[pos] = 0x80;
            assert!(!are_bytes_ascii(&bytes), "non-ASCII byte at {pos}");
            // and from an unaligned start
            assert_eq!(
                are_bytes_ascii(&bytes[1..]),
                pos == 0,
                "non-ASCII byte at {pos}"
            );
            bytes[pos] = b'a';
        }
    }

    #[test]
    fn test_is_column_ascii_false_for_non_ascii() {
        // Entry with INLINED flag set but ASCII flag clear => non-ASCII, non-null
        let mut entry = [0u8; 16];
        entry[0] = (3u8 << HEADER_FLAGS_WIDTH) | HEADER_FLAG_INLINED; // 3 chars, inlined, NOT ascii
        entry[1] = 0xC3; // UTF-8 byte > 127
        entry[2] = 0xA9;
        entry[3] = 0x21;
        let aux = vec![entry];
        assert!(!is_column_ascii(&aux));
    }

    #[test]
    fn test_is_column_ascii_true_for_ascii_entries() {
        let aux = vec![make_inlined_entry(b"hello"), make_inlined_entry(b"world")];
        assert!(is_column_ascii(&aux));
    }

    #[test]
    fn test_is_column_ascii_true_for_all_nulls() {
        let aux = vec![make_null_entry(), make_null_entry(), make_null_entry()];
        assert!(is_column_ascii(&aux));
    }

    #[test]
    fn test_is_column_ascii_true_for_empty() {
        let aux: Vec<[u8; 16]> = vec![];
        assert!(is_column_ascii(&aux));
    }
}
