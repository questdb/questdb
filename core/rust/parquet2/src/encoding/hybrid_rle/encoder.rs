use crate::encoding::bitpacked::Unpackable;
use crate::encoding::{ceil8, uleb128};

use std::io::Write;

use super::bitpacked_encode;

/// Minimum run length before we emit an RLE block instead of bitpacking.
/// At num_bits >= 2, RLE costs ~2-3 bytes for any run length, while bitpacking
/// costs count * num_bits / 8 bytes. At 8 values and 2 bits, bitpacking costs
/// 2 bytes vs RLE's ~3 bytes, so 8 is roughly break-even. We use 8 as the
/// threshold since it matches the bitpacked group size and RLE wins clearly
/// for longer runs.
const MIN_RLE_RUN: usize = 8;

/// At 1 bit per value, bitpacking takes `count / 8` bytes while RLE takes 2-3
/// bytes (indicator + 1-byte value), so 24 values (3 bytes bitpacked) is the
/// break-even threshold where RLE starts saving space.
const MIN_RLE_RUN_1BIT: usize = 24;

/// RLE-hybrid encoding of a `u32` slice without allocating an intermediate `Vec<u32>`.
/// Emits interleaved RLE and bitpacked blocks for `1 <= num_bits <= 32`.
pub fn encode_u32_slice<W: Write>(
    writer: &mut W,
    values: &[u32],
    num_bits: u32,
) -> std::io::Result<()> {
    if num_bits > 32 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("bit width {num_bits} exceeds 32"),
        ));
    }
    let num_bits = num_bits as u8;
    let length = values.len();

    // Fast path: 0-bit width or empty input emits a single bitpacked header (and 0 payload bytes).
    if num_bits == 0 || length == 0 {
        encode_bitpacked_header(writer, length)?;
        return Ok(());
    }

    let min_rle_run = if num_bits == 1 {
        MIN_RLE_RUN_1BIT
    } else {
        MIN_RLE_RUN
    };

    // Scan for runs and emit interleaved RLE/bitpacked blocks.
    //
    // Non-terminal bitpacked blocks must have lengths that are multiples of 8,
    // because the bitpacked header only encodes group count (groups of 8) and
    // the decoder reads exactly num_groups * 8 values. Padding zeros in a
    // non-terminal block would be read as real values, corrupting the stream.
    //
    // When pending values before a run aren't 8-aligned, we absorb values from
    // the run's start into the bitpacked block to reach a multiple of 8.
    let mut pending_start: usize = 0; // start of non-run values to be bitpacked
    let mut i: usize = 0;

    while i < length {
        let run_len = count_run(values, i);
        if run_len >= min_rle_run {
            let pending_count = i - pending_start;
            let remainder = pending_count % 8;

            if remainder == 0 {
                // Pending is already 8-aligned — flush and emit RLE.
                if pending_count > 0 {
                    emit_bitpacked_block(writer, &values[pending_start..i], num_bits)?;
                }
                emit_rle_block(writer, values[i], run_len, num_bits)?;
                i += run_len;
                pending_start = i;
            } else {
                // Absorb values from the run to pad bitpacked block to 8-aligned.
                let pad_needed = 8 - remainder;
                let rle_remaining = run_len - pad_needed;
                if rle_remaining >= min_rle_run {
                    // After absorbing, still enough for a worthwhile RLE block.
                    let bp_end = i + pad_needed;
                    emit_bitpacked_block(writer, &values[pending_start..bp_end], num_bits)?;
                    emit_rle_block(writer, values[i], rle_remaining, num_bits)?;
                    i += run_len;
                    pending_start = i;
                } else {
                    // Invariant: for any offset k inside this run,
                    // (run_len - k) - (pad_needed - k) == rle_remaining < min_rle_run,
                    // so skipping the entire run avoids quadratic re-scanning.
                    i += run_len;
                }
            }
        } else {
            i += run_len;
        }
    }

    // Final flush — last block can have non-multiple-of-8 length since the
    // decoder uses the outer remaining counter to stop reading.
    if pending_start < length {
        emit_bitpacked_block(writer, &values[pending_start..length], num_bits)?;
    }

    Ok(())
}

/// RLE-hybrid encoding of `u32`. Emits interleaved RLE and bitpacked blocks for
/// `2 <= num_bits <= 32`, and pure bitpacking for `num_bits <= 1` (preserving the
/// legacy contract expected by bitpacked level-run consumers).
///
/// Validates `num_bits <= 32`. Prefer [`encode_u32_slice`] when data is already in a slice
/// (which also enables 1-bit RLE compression for long runs).
pub fn encode_u32<W: Write, I: Iterator<Item = u32>>(
    writer: &mut W,
    iterator: I,
    length: usize,
    num_bits: u32,
) -> std::io::Result<()> {
    if num_bits > 32 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("bit width {num_bits} exceeds 32"),
        ));
    }

    if num_bits == 0 || length == 0 {
        encode_bitpacked_header(writer, length)?;
        return Ok(());
    }

    let values: Vec<u32> = iterator.collect();
    debug_assert_eq!(values.len(), length);
    if num_bits == 1 {
        emit_bitpacked_block(writer, &values, 1)?;
        return Ok(());
    }
    encode_u32_slice(writer, &values, num_bits)
}

/// Counts consecutive identical values starting at `start`.
///
/// Compares 8-element blocks with a branchless bitwise reduction so LLVM
/// auto-vectorizes the scan in safe Rust (`#![forbid(unsafe_code)]`).
#[inline]
fn count_run(values: &[u32], start: usize) -> usize {
    let val = values[start];
    let rest = &values[start + 1..];
    let mut offset = 0usize;
    let mut chunks = rest.chunks_exact(8);
    for chunk in chunks.by_ref() {
        let all_eq = (chunk[0] == val)
            & (chunk[1] == val)
            & (chunk[2] == val)
            & (chunk[3] == val)
            & (chunk[4] == val)
            & (chunk[5] == val)
            & (chunk[6] == val)
            & (chunk[7] == val);
        if !all_eq {
            let mut k = 0;
            while k < 8 && chunk[k] == val {
                k += 1;
            }
            return 1 + offset + k;
        }
        offset += 8;
    }
    for &v in chunks.remainder() {
        if v != val {
            break;
        }
        offset += 1;
    }
    1 + offset
}

/// Emits an RLE block: ULEB128 indicator `(count << 1) | 0`, then the value
/// in `ceil8(num_bits)` little-endian bytes.
fn emit_rle_block<W: Write>(
    writer: &mut W,
    value: u32,
    count: usize,
    num_bits: u8,
) -> std::io::Result<()> {
    // Header: (count << 1) | 0  (low bit 0 = RLE)
    let indicator = (count as u64) << 1;
    let mut container = [0u8; 10];
    let used = uleb128::encode(indicator, &mut container);
    writer.write_all(&container[..used])?;

    // Value in ceil8(num_bits) little-endian bytes
    let value_bytes = ceil8(num_bits as usize).max(1);
    let le = value.to_le_bytes();
    writer.write_all(&le[..value_bytes])?;
    Ok(())
}

/// Emits a bitpacked block: ULEB128 indicator `(num_groups << 1) | 1`, then
/// the bitpacked data. Pads the last group to 8 values with zeros.
fn emit_bitpacked_block<W: Write>(
    writer: &mut W,
    values: &[u32],
    num_bits: u8,
) -> std::io::Result<()> {
    let length = values.len();
    if length == 0 {
        return Ok(());
    }
    let num_bits = num_bits as usize;
    let num_groups = ceil8(length);

    // Header: (num_groups << 1) | 1  (low bit 1 = bitpacked)
    let indicator = ((num_groups as u64) << 1) | 1;
    let mut container = [0u8; 10];
    let used = uleb128::encode(indicator, &mut container);
    writer.write_all(&container[..used])?;

    // Bitpack the values in chunks of U32_BLOCK_LEN
    let total_values_declared = num_groups * 8;
    let total_bytes_needed = ceil8(total_values_declared * num_bits);

    let chunks = length / U32_BLOCK_LEN;
    let remainder = length - chunks * U32_BLOCK_LEN;
    let compressed_chunk_size = ceil8(U32_BLOCK_LEN * num_bits);
    let mut packed = [0u8; 4 * U32_BLOCK_LEN];

    for chunk in values.chunks_exact(U32_BLOCK_LEN) {
        let block: &[u32; U32_BLOCK_LEN] = chunk.try_into().unwrap();
        packed[..compressed_chunk_size].fill(0);
        <u32 as Unpackable>::pack(block, num_bits, &mut packed[..compressed_chunk_size]);
        writer.write_all(&packed[..compressed_chunk_size])?;
    }

    if remainder != 0 {
        let mut buffer = [0u32; U32_BLOCK_LEN];
        let start = chunks * U32_BLOCK_LEN;
        buffer[..remainder].copy_from_slice(&values[start..start + remainder]);
        packed[..compressed_chunk_size].fill(0);
        <u32 as Unpackable>::pack(&buffer, num_bits, &mut packed[..compressed_chunk_size]);
        let remaining_bytes = total_bytes_needed - chunks * compressed_chunk_size;
        writer.write_all(&packed[..remaining_bytes])?;
    }
    Ok(())
}

fn encode_bitpacked_header<W: Write>(writer: &mut W, length: usize) -> std::io::Result<()> {
    // write the length + indicator
    let mut header = ceil8(length) as u64;
    header <<= 1;
    header |= 1; // it is bitpacked => first bit is set
    let mut container = [0; 10];
    let used = uleb128::encode(header, &mut container);
    writer.write_all(&container[..used])?;
    Ok(())
}

const U32_BLOCK_LEN: usize = 32;

/// the bitpacked part of the encoder.
pub fn encode_bool<W: Write, I: Iterator<Item = bool>>(
    writer: &mut W,
    iterator: I,
    length: usize,
) -> std::io::Result<()> {
    encode_bitpacked_header(writer, length)?;
    // encode the iterator
    bitpacked_encode(writer, iterator, length)
}

#[cfg(test)]
mod tests {
    use super::super::bitmap::BitmapIter;
    use super::super::HybridRleDecoder;
    use super::*;

    /// Helper: encode then decode, assert roundtrip matches.
    fn roundtrip_u32(values: &[u32], num_bits: u32) {
        let mut buf = vec![];
        encode_u32(&mut buf, values.iter().cloned(), values.len(), num_bits).unwrap();
        let decoder = HybridRleDecoder::try_new(&buf, num_bits, values.len()).unwrap();
        let result: Vec<u32> = decoder.collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(result, values);
    }

    #[test]
    fn bool_basics_1() -> std::io::Result<()> {
        let iter = BitmapIter::new(&[0b10011101u8, 0b10011101], 0, 14);

        let mut vec = vec![];
        let len = iter.size_hint().1.unwrap();

        encode_bool(&mut vec, iter, len)?;

        assert_eq!(vec, vec![(2 << 1 | 1), 0b10011101u8, 0b00011101]);

        Ok(())
    }

    #[test]
    fn bool_from_iter() -> std::io::Result<()> {
        let mut vec = vec![];

        let values = vec![true, true, true, true, true, true, true, true];
        let len = values.len();
        let iter = values.into_iter();
        encode_bool(&mut vec, iter, len)?;

        assert_eq!(vec, vec![(1 << 1 | 1), 0b11111111]);
        Ok(())
    }

    // Roundtrip tests for data without long runs (should produce identical output
    // to old encoder since no RLE blocks are emitted).
    #[test]
    fn test_encode_u32_roundtrip() {
        let values = vec![0, 1, 2, 1, 2, 1, 1, 0, 3];
        roundtrip_u32(&values, 2);
    }

    #[test]
    fn test_encode_u32_large_roundtrip() {
        let values: Vec<_> = (0..128).map(|x| x % 4).collect();
        roundtrip_u32(&values, 2);
    }

    #[test]
    fn test_u32_other_roundtrip() {
        let values = vec![3, 3, 0, 3, 2, 3, 3, 3, 3, 1, 3, 3, 3, 0, 3];
        roundtrip_u32(&values, 2);
    }

    // New tests for hybrid RLE/bitpacking behavior.

    #[test]
    fn test_all_same_values() {
        // 1000 identical values — should RLE-encode very compactly.
        let values = vec![5u32; 1000];
        let mut buf = vec![];
        encode_u32(&mut buf, values.iter().cloned(), values.len(), 8).unwrap();

        // Verify roundtrip.
        let decoder = HybridRleDecoder::try_new(&buf, 8, values.len()).unwrap();
        let result: Vec<u32> = decoder.collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(result, values);

        // RLE should be much smaller than pure bitpacking (1000 bytes).
        // A single RLE block costs ~4 bytes.
        assert!(
            buf.len() < 10,
            "encoded size {} should be tiny for all-same data",
            buf.len()
        );
    }

    #[test]
    fn test_exactly_8_identical() {
        // Exactly MIN_RLE_RUN identical values — should trigger RLE.
        let values = vec![7u32; 8];
        let mut buf = vec![];
        encode_u32(&mut buf, values.iter().cloned(), values.len(), 4).unwrap();

        let decoder = HybridRleDecoder::try_new(&buf, 4, values.len()).unwrap();
        let result: Vec<u32> = decoder.collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(result, values);
    }

    #[test]
    fn test_7_identical_no_rle() {
        // 7 identical values — below MIN_RLE_RUN, should bitpack.
        let values = vec![7u32; 7];
        roundtrip_u32(&values, 4);
    }

    #[test]
    fn test_run_at_start() {
        // Run at start, then random data.
        let mut values = vec![3u32; 20];
        values.extend_from_slice(&[0, 1, 2, 3, 0, 1, 2]);
        roundtrip_u32(&values, 2);
    }

    #[test]
    fn test_run_at_end() {
        // Random data, then run at end.
        let mut values = vec![0, 1, 2, 3, 0, 1, 2];
        values.extend(vec![3u32; 20]);
        roundtrip_u32(&values, 2);
    }

    #[test]
    fn test_mixed_runs_and_random() {
        // Interleaved runs and random data (all values fit in 2 bits: 0-3).
        let mut values = Vec::new();
        values.extend(vec![0u32; 50]); // run
        values.extend((0..10).map(|x| x % 4)); // random (0-3)
        values.extend(vec![3u32; 100]); // run
        values.extend((0..20).map(|x| x % 4)); // random
        values.extend(vec![1u32; 30]); // run
        roundtrip_u32(&values, 2);
    }

    #[test]
    fn test_single_value() {
        roundtrip_u32(&[42], 8);
    }

    #[test]
    fn test_empty() {
        roundtrip_u32(&[], 8);
    }

    #[test]
    fn test_1bit_fast_path() {
        // 1-bit should use the fast path (pure bitpacking).
        let values: Vec<u32> = vec![0, 1, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        roundtrip_u32(&values, 1);
    }

    #[test]
    fn test_0bit_fast_path() {
        // 0-bit: all values must be 0.
        let values = vec![0u32; 100];
        roundtrip_u32(&values, 0);
    }

    #[test]
    fn test_large_num_bits() {
        // Higher bit widths with runs.
        let mut values = vec![1023u32; 50];
        values.extend(0..50);
        values.extend(vec![500u32; 100]);
        roundtrip_u32(&values, 10);
    }

    #[test]
    fn test_size_savings_for_runs() {
        // Verify that encoding data with long runs produces smaller output
        // than the pure bitpacking size.
        let values = vec![42u32; 500];
        let mut buf = vec![];
        encode_u32(&mut buf, values.iter().cloned(), values.len(), 8).unwrap();

        // Pure bitpacking would need ~500 bytes + header. RLE should be << that.
        let bitpacked_size = values.len(); // 500 * 8 bits / 8 = 500 bytes
        assert!(
            buf.len() < bitpacked_size / 10,
            "encoded size {} should be much smaller than bitpacked size {}",
            buf.len(),
            bitpacked_size
        );
    }

    #[test]
    fn test_1bit_rle_compresses_long_runs() {
        let mut values = vec![0u32; 500];
        values.extend(vec![1u32; 500]);
        let mut buf = vec![];
        encode_u32_slice(&mut buf, &values, 1).unwrap();
        assert!(
            buf.len() < 16,
            "1-bit RLE should encode two 500-value runs compactly, got {} bytes",
            buf.len()
        );
        let decoder = HybridRleDecoder::try_new(&buf, 1, values.len()).unwrap();
        let result: Vec<u32> = decoder.collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(result, values);
    }

    #[test]
    fn test_encode_u32_slice_matches_iter_and_rejects_bitwidth_over_32() {
        let mut values = vec![0u32; 7]; // short run (< 8)
        values.push(1); // unaligned single
        values.extend(vec![2u32; 14]); // run absorbed-short (pad=7, rem=7 < 8)
        values.extend(vec![3u32; 33]); // long run across 8-boundary
        values.extend((0..40).map(|i| i % 5));

        let mut buf_iter = vec![];
        let mut buf_slice = vec![];
        encode_u32(&mut buf_iter, values.iter().copied(), values.len(), 3).unwrap();
        encode_u32_slice(&mut buf_slice, &values, 3).unwrap();
        assert_eq!(buf_iter, buf_slice);

        let decoded: Vec<u32> = HybridRleDecoder::try_new(&buf_slice, 3, values.len())
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(decoded, values);

        assert!(encode_u32_slice(&mut vec![], &values, 33).is_err());
        assert!(encode_u32(&mut vec![], values.iter().copied(), values.len(), 33).is_err());
    }

    #[test]
    fn test_count_run_boundaries() {
        for len in 1..=35 {
            let mut v = vec![7u32; len];
            v.push(9);
            assert_eq!(count_run(&v, 0), len);
            assert_eq!(count_run(&v[..len], 0), len);
        }
    }
}
