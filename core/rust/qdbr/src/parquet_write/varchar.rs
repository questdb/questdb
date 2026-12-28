//! The entries of a VARCHAR column: their constants, which the reader and the writer share, and what
//! the writer finds in them. The encoders (`varchar_to_page`, `varchar_to_dict_pages`) live in
//! `parquet_write/encoders/plain.rs`, and the appender of rows in `parquet_read/column_sink/rows.rs`.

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
    /// Calls of [`are_bytes_ascii`] on this thread: tests count them to prove that a writer
    /// which keeps no ASCII flags skips the check.
    pub(crate) static ARE_BYTES_ASCII_CALLS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

/// Whether every byte is ASCII. Faster than `<[u8]>::is_ascii` on the large slices the VARCHAR
/// writers check, the values of a page: it ORs the bytes in blocks the compiler vectorizes and
/// stops at the first block with a non-ASCII byte.
pub fn are_bytes_ascii(bytes: &[u8]) -> bool {
    #[cfg(test)]
    ARE_BYTES_ASCII_CALLS.with(|calls| calls.set(calls.get() + 1));
    const LANES: usize = 64;
    const BLOCK: usize = 4096;
    let (blocks, remainder) = bytes.as_chunks::<BLOCK>();
    for block in blocks {
        let mut acc = [0u8; LANES];
        for chunk in block.as_chunks::<LANES>().0 {
            for (acc, &byte) in acc.iter_mut().zip(chunk) {
                *acc |= byte;
            }
        }
        if acc.iter().fold(0u8, |a, &b| a | b) & 0x80 != 0 {
            return false;
        }
    }
    remainder.is_ascii()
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
