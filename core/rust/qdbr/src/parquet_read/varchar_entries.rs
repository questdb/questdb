//! Turns the string lengths of a VARCHAR page into the lengths of its rows, and those into the
//! 16-byte entries that point at the strings.

use crate::allocator::AcVec;
use crate::parquet::error::{fmt_err, ParquetError, ParquetResult};
use crate::parquet_write::varchar::SLICE_NULL_HEADER;

/// Bytes of the entry of a row.
pub(super) const AUX_ENTRY_SIZE: usize = 16;

/// The header of an entry has 28 bits for the length of the string.
pub(super) const MAX_VARCHAR_LENGTH: u32 = (1 << 28) - 1;

/// The length of a row that is NULL. All its bits are set, which [`expand_groups`] relies on.
pub(super) const NULL_LENGTH: i32 = -1;

/// Rows that a byte of the definition levels covers.
const GROUP_SIZE: usize = 8;

/// The slots that [`expand_lengths`] needs after the last length.
pub(super) const LENGTHS_PADDING: usize = GROUP_SIZE;

/// Moves string lengths to the rows of a bitmap in which the set bits mark strings and the others
/// NULLs: fills `lengths[row..row + count]` from the lengths at `next` and returns the position
/// after the last one it used. `bits` counts as unset past its end.
///
/// The lengths end [`LENGTHS_PADDING`] before the end of `lengths`. Fails when the bitmap has more
/// strings than there are lengths left, or so many NULLs that a row would overwrite a length that
/// is still to be read.
pub(super) fn expand_lengths(
    lengths: &mut [i32],
    row: usize,
    next: usize,
    bits: &[u8],
    count: usize,
) -> ParquetResult<usize> {
    let end = lengths.len().saturating_sub(LENGTHS_PADDING);
    let bits = &bits[..bits.len().min(count.div_ceil(GROUP_SIZE))];
    let mut string_count: usize = bits.iter().map(|byte| byte.count_ones() as usize).sum();
    if let (true, Some(last)) = (count < bits.len() * GROUP_SIZE, bits.last()) {
        string_count -= (last >> (count % GROUP_SIZE)).count_ones() as usize;
    }
    if next + string_count > end {
        return Err(not_enough_lengths());
    }
    if row + count > next + string_count {
        return Err(fmt_err!(
            Layout,
            "definition levels have {} more NULLs than the page",
            row + count - next - string_count
        ));
    }
    let groups = bits.len().min(count / GROUP_SIZE);
    // SAFETY: the rows and the lengths to read end in `lengths`, checked above, and a group reads
    // at most `LENGTHS_PADDING` slots from the next length on.
    let mut next = unsafe { expand_groups(lengths.as_mut_ptr(), row, next, &bits[..groups]) };
    for i in groups * GROUP_SIZE..count {
        let byte = bits.get(i / GROUP_SIZE).copied().unwrap_or(0);
        let is_set = (byte >> (i % GROUP_SIZE)) & 1;
        lengths[row + i] = if is_set == 1 {
            lengths[next]
        } else {
            NULL_LENGTH
        };
        next += is_set as usize;
    }
    Ok(next)
}

pub(super) fn not_enough_lengths() -> ParquetError {
    fmt_err!(Layout, "not enough values to iterate")
}

/// # Safety
/// `lengths` must be valid for the rows that `bits` covers from `row` on, and from `next` on for
/// the set bits and [`LENGTHS_PADDING`] more slots.
unsafe fn expand_groups(lengths: *mut i32, mut row: usize, mut next: usize, bits: &[u8]) -> usize {
    #[cfg(target_arch = "x86_64")]
    if is_x86_feature_detected!("avx2") {
        return unsafe { avx2::expand_groups(lengths, row, next, bits) };
    }
    for &byte in bits {
        let mut group = [NULL_LENGTH; GROUP_SIZE];
        for (i, length) in group.iter_mut().enumerate() {
            let is_set = (byte >> i) & 1;
            // ORs all bits into the length of a NULL.
            *length = unsafe { *lengths.add(next) } | (is_set as i32 - 1);
            next += is_set as usize;
        }
        unsafe { lengths.add(row).cast::<[i32; GROUP_SIZE]>().write(group) };
        row += GROUP_SIZE;
    }
    next
}

/// The bytes that strings of these lengths take together. NULLs take none.
pub(super) fn total_length(lengths: &[i32]) -> usize {
    #[cfg(target_arch = "x86_64")]
    if is_x86_feature_detected!("avx2") {
        return unsafe { avx2::total_length(lengths) };
    }
    sum_lengths(lengths)
}

#[inline(always)]
fn sum_lengths(lengths: &[i32]) -> usize {
    let mut total = 0;
    for &length in lengths {
        total += length.max(0) as usize;
    }
    total
}

/// Writes the entries of rows whose strings lie one after the other from `value` on.
///
/// # Safety
/// `entries` must be valid for a write of [`AUX_ENTRY_SIZE`] bytes per length.
pub(super) unsafe fn write_entries(
    entries: *mut u8,
    lengths: &[i32],
    ascii_flag: u32,
    value: *const u8,
) {
    let mut row = 0;
    let mut value = value;
    #[cfg(target_arch = "x86_64")]
    if is_x86_feature_detected!("avx2") {
        (row, value) = unsafe { avx2::write_entries(entries, lengths, ascii_flag, value) };
    }
    for &length in &lengths[row..] {
        unsafe {
            write_entry(
                entries.add(row * AUX_ENTRY_SIZE).cast(),
                length,
                ascii_flag,
                value,
            )
        };
        row += 1;
        value = value.wrapping_add(length.max(0) as usize);
    }
}

/// Writes the entry of a string of `length` bytes, or NULL for [`NULL_LENGTH`].
///
/// # Safety
/// `entry` must be valid for a write of [`AUX_ENTRY_SIZE`] bytes.
#[inline(always)]
pub(super) unsafe fn write_entry(entry: *mut u64, length: i32, ascii_flag: u32, value: *const u8) {
    let is_null = length < 0;
    let empty_flag = if length == 0 { 2 } else { 0 };
    let header = if is_null {
        SLICE_NULL_HEADER
    } else {
        ((length as u32) << 4) | 1 | ascii_flag | empty_flag
    };
    let address = if is_null { 0 } else { value as u64 };
    unsafe {
        entry.write_unaligned(header as u64);
        entry.add(1).write_unaligned(address);
    }
}

#[cfg(target_arch = "x86_64")]
mod avx2 {
    use super::{AUX_ENTRY_SIZE, GROUP_SIZE};
    use crate::parquet_write::varchar::SLICE_NULL_HEADER;
    use std::arch::x86_64::*;

    /// For each byte of a bitmap, the number of set bits before each of its bits.
    static RANKS: [[u8; GROUP_SIZE]; 256] = {
        let mut ranks = [[0; GROUP_SIZE]; 256];
        let mut byte = 0;
        while byte < 256 {
            let mut bit = 0;
            let mut rank = 0;
            while bit < GROUP_SIZE {
                ranks[byte][bit] = rank;
                rank += (byte >> bit & 1) as u8;
                bit += 1;
            }
            byte += 1;
        }
        ranks
    };

    /// # Safety
    /// As for [`super::expand_groups`].
    #[target_feature(enable = "avx2,popcnt")]
    pub(super) unsafe fn expand_groups(
        lengths: *mut i32,
        mut row: usize,
        mut next: usize,
        bits: &[u8],
    ) -> usize {
        let bit_masks = _mm256_setr_epi32(1, 2, 4, 8, 16, 32, 64, 128);
        for &byte in bits {
            // SAFETY: the caller vouches for the slots, and the accesses need no alignment.
            unsafe {
                let ranks = _mm_loadl_epi64(RANKS[byte as usize].as_ptr().cast());
                let strings = _mm256_loadu_si256(lengths.add(next).cast());
                let strings = _mm256_permutevar8x32_epi32(strings, _mm256_cvtepu8_epi32(ranks));
                let set_bits = _mm256_and_si256(_mm256_set1_epi32(byte as i32), bit_masks);
                // All bits of a NULL.
                let nulls = _mm256_cmpeq_epi32(set_bits, _mm256_setzero_si256());
                _mm256_storeu_si256(lengths.add(row).cast(), _mm256_or_si256(strings, nulls));
            }
            next += byte.count_ones() as usize;
            row += GROUP_SIZE;
        }
        next
    }

    /// The compiler turns the loop into vectors.
    #[target_feature(enable = "avx2")]
    pub(super) fn total_length(lengths: &[i32]) -> usize {
        super::sum_lengths(lengths)
    }

    /// Writes the entries of as many rows as fill whole vectors. Returns their number and the
    /// address of the next string.
    ///
    /// # Safety
    /// As for [`super::write_entries`].
    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn write_entries(
        entries: *mut u8,
        lengths: &[i32],
        ascii_flag: u32,
        value: *const u8,
    ) -> (usize, *const u8) {
        let flags = _mm_set1_epi32((1 | ascii_flag) as i32);
        let empty_flag = _mm_set1_epi32(2);
        let null_header = _mm_set1_epi32(SLICE_NULL_HEADER as i32);
        let mut value = _mm256_set1_epi64x(value as i64);
        let (groups, _) = lengths.as_chunks::<4>();
        for (i, group) in groups.iter().enumerate() {
            // SAFETY: `group` holds four lengths.
            let lengths = unsafe { _mm_loadu_si128(group.as_ptr().cast()) };
            let is_null = _mm_srai_epi32::<31>(lengths);
            let is_empty = _mm_cmpeq_epi32(lengths, _mm_setzero_si128());
            let header = _mm_or_si128(_mm_slli_epi32::<4>(lengths), flags);
            let header = _mm_or_si128(header, _mm_and_si128(is_empty, empty_flag));
            let header = _mm_blendv_epi8(header, null_header, is_null);
            let header = _mm256_cvtepu32_epi64(header);

            // Each string starts after the ones before it, of which NULLs take no bytes.
            let sizes = _mm256_cvtepu32_epi64(_mm_andnot_si128(is_null, lengths));
            let ends = _mm256_add_epi64(sizes, _mm256_slli_si256::<8>(sizes));
            let low_end = _mm256_permute4x64_epi64::<0b01_01_01_01>(ends);
            let low_end = _mm256_blend_epi32::<0b1111_0000>(_mm256_setzero_si256(), low_end);
            let ends = _mm256_add_epi64(ends, low_end);
            let address = _mm256_add_epi64(value, _mm256_sub_epi64(ends, sizes));
            let address = _mm256_andnot_si256(_mm256_cvtepi32_epi64(is_null), address);
            value = _mm256_add_epi64(value, _mm256_permute4x64_epi64::<0b11_11_11_11>(ends));

            let even = _mm256_unpacklo_epi64(header, address);
            let odd = _mm256_unpackhi_epi64(header, address);
            // SAFETY: the caller vouches for the entries of all rows.
            unsafe {
                let entry = entries.add(i * 4 * AUX_ENTRY_SIZE).cast::<__m256i>();
                _mm256_storeu_si256(entry, _mm256_permute2x128_si256::<0x20>(even, odd));
                _mm256_storeu_si256(entry.add(1), _mm256_permute2x128_si256::<0x31>(even, odd));
            }
        }
        (
            groups.len() * 4,
            _mm256_extract_epi64::<0>(value) as *const u8,
        )
    }
}

/// Appends `count` entries to `aux` without writing them, for rows that no reader reads.
///
/// # Safety
/// `aux` must have the capacity for them.
#[inline(always)]
pub(super) unsafe fn push_entry_gap(aux: &mut AcVec<u8>, count: usize) {
    debug_assert!(aux.capacity() - aux.len() >= count * AUX_ENTRY_SIZE);
    aux.set_len(aux.len() + count * AUX_ENTRY_SIZE);
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    #[test]
    fn expands_lengths_to_the_rows_of_random_bitmaps() {
        let mut rng = StdRng::seed_from_u64(7);
        for round in 0..2_000 {
            let count = rng.random_range(0..70usize);
            let row = rng.random_range(0..20usize);
            let density = rng.random_range(0..=8u32);
            let is_set: Vec<bool> = (0..count)
                .map(|_| rng.random_range(0..8) < density)
                .collect();
            let string_count = is_set.iter().filter(|&&is_set| is_set).count();
            // The lengths of the bitmap and of a few rows after it end where the rows end.
            let rest = rng.random_range(0..10usize);
            let end = row + count + rest;
            let next = end - rest - string_count;
            let mut lengths = vec![i32::MIN; end + LENGTHS_PADDING];
            for (i, length) in lengths[next..end].iter_mut().enumerate() {
                *length = i as i32 * 3;
            }
            let mut bits = vec![0u8; count.div_ceil(8)];
            for (i, _) in is_set.iter().enumerate().filter(|(_, &is_set)| is_set) {
                bits[i / 8] |= 1 << (i % 8);
            }
            if count % 8 != 0 {
                // Bits past the count do not matter.
                *bits.last_mut().unwrap() |= 0xffu8 << (count % 8);
            }
            let mut strings = (0..).map(|i| i * 3);
            let expected: Vec<i32> = is_set
                .iter()
                .map(|&is_set| match is_set {
                    true => strings.next().unwrap(),
                    false => NULL_LENGTH,
                })
                .collect();

            let after = expand_lengths(&mut lengths, row, next, &bits, count).unwrap();
            assert_eq!(after, next + string_count, "round {round}");
            assert_eq!(&lengths[row..row + count], expected, "round {round}");
            let unread: Vec<i32> = (0..rest).map(|i| (string_count + i) as i32 * 3).collect();
            assert_eq!(&lengths[end - rest..end], unread, "round {round}");
        }
    }

    #[test]
    fn totals_lengths_without_nulls() {
        let longest = MAX_VARCHAR_LENGTH as i32;
        let lengths = [NULL_LENGTH, 0, 1, longest, NULL_LENGTH, longest, 7, 0];
        for count in 0..lengths.len() * 5 {
            let lengths: Vec<i32> = lengths.iter().copied().cycle().take(count).collect();
            let without_nulls = lengths.iter().filter(|&&length| length != NULL_LENGTH);
            let expected: usize = without_nulls.map(|&length| length as usize).sum();
            assert_eq!(total_length(&lengths), expected, "{count} lengths");
            assert_eq!(sum_lengths(&lengths), expected, "{count} lengths");
        }
    }

    #[test]
    fn expands_bits_past_the_end_of_a_bitmap_to_nulls() {
        let mut lengths = vec![0; 20 + LENGTHS_PADDING];
        lengths[17..20].copy_from_slice(&[5, 6, 7]);
        let after = expand_lengths(&mut lengths, 0, 17, &[0b111], 20).unwrap();
        assert_eq!(after, 20);
        let mut expected = vec![NULL_LENGTH; 20];
        expected[..3].copy_from_slice(&[5, 6, 7]);
        assert_eq!(&lengths[..20], expected);
    }

    #[test]
    fn a_bitmap_that_does_not_match_the_lengths_does_not_expand() {
        let error = |row, next, bits: &[u8], count| {
            let mut lengths = vec![1; 16 + LENGTHS_PADDING];
            let error = expand_lengths(&mut lengths, row, next, bits, count).unwrap_err();
            assert_eq!(lengths, vec![1; 16 + LENGTHS_PADDING]);
            error.to_string()
        };
        // 11 strings, and 10 lengths left.
        let message = error(0, 6, &[0xff, 0b111], 16);
        assert!(
            message.contains("not enough values to iterate"),
            "{message}"
        );
        // 14 NULLs, and room for 6.
        let message = error(0, 6, &[0b1, 0b1], 16);
        assert!(
            message.contains("levels have 8 more NULLs than the page"),
            "{message}"
        );
        // Rows past the end.
        let message = error(9, 16, &[0], 8);
        assert!(
            message.contains("levels have 1 more NULLs than the page"),
            "{message}"
        );
    }

    #[test]
    fn writes_the_entry_of_every_kind_of_row() {
        let mut rng = StdRng::seed_from_u64(11);
        let start = 0x7fff_ffff_f000usize as *const u8;
        for count in 0..50usize {
            for ascii_flag in [0, 2] {
                let lengths: Vec<i32> = (0..count)
                    .map(|_| match rng.random_range(0..5) {
                        0 => NULL_LENGTH,
                        1 => 0,
                        2 => MAX_VARCHAR_LENGTH as i32,
                        _ => rng.random_range(1..200),
                    })
                    .collect();
                let mut address = start as u64;
                let mut expected = vec![];
                for &length in &lengths {
                    if length < 0 {
                        expected.extend([4, 0]);
                        continue;
                    }
                    // The length in the bits from 4 on, 1 for a string, 2 for ASCII or empty.
                    let is_ascii = ascii_flag == 2 || length == 0;
                    let header = length as u64 * 16 + 1 + 2 * is_ascii as u64;
                    expected.extend([header, address]);
                    address += length as u64;
                }
                let mut entries = vec![0u64; 2 * count];
                // SAFETY: `entries` has 16 bytes per length.
                unsafe { write_entries(entries.as_mut_ptr().cast(), &lengths, ascii_flag, start) };
                assert_eq!(entries, expected, "{count} rows");
            }
        }
    }
}
