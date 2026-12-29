use crate::encoding::ceil8;

use super::super::bitpacked;
use super::super::uleb128;
use super::super::zigzag_leb128;

/// Encodes an iterator of `i64` according to parquet's `DELTA_BINARY_PACKED`.
/// # Implementation
/// * This function does not allocate on the heap.
/// * The number of mini-blocks is always 1. This may change in the future.
pub fn encode<I: Iterator<Item = i64>>(iterator: I, buffer: &mut Vec<u8>) {
    encode_impl::<_, false>(iterator, buffer)
}

/// Like [`encode`], but computes deltas using i32 wrapping arithmetic.
///
/// For INT32 columns the values are widened to i64 for the encoder, but deltas
/// between consecutive i32 values can exceed 32 bits in i64 space (e.g.
/// `i32::MAX - i32::MIN` = 4294967295). The decoder rejects bit widths > 32
/// for 32-bit targets. Truncating the subtraction to i32 keeps all deltas
/// within 32 bits while decoding correctly (the decoder uses wrapping addition).
pub fn encode_i32<I: Iterator<Item = i64>>(iterator: I, buffer: &mut Vec<u8>) {
    encode_impl::<_, true>(iterator, buffer)
}

fn encode_impl<I: Iterator<Item = i64>, const WRAP32: bool>(mut iterator: I, buffer: &mut Vec<u8>) {
    let block_size = 128;
    let mini_blocks = 1;

    let mut container = [0u8; 10];
    let encoded_len = uleb128::encode(block_size, &mut container);
    buffer.extend_from_slice(&container[..encoded_len]);

    let encoded_len = uleb128::encode(mini_blocks, &mut container);
    buffer.extend_from_slice(&container[..encoded_len]);

    let length = iterator.size_hint().1.unwrap();
    let encoded_len = uleb128::encode(length as u64, &mut container);
    buffer.extend_from_slice(&container[..encoded_len]);

    let mut values = [0i64; 128];
    let mut deltas = [0u64; 128];

    let first_value = iterator.next().unwrap_or_default();
    let (container, encoded_len) = zigzag_leb128::encode(first_value);
    buffer.extend_from_slice(&container[..encoded_len]);

    let mut prev = first_value;
    let mut length = iterator.size_hint().1.unwrap();
    while length != 0 {
        let mut min_delta = i64::MAX;
        let mut max_delta = i64::MIN;
        for (i, integer) in (0..128).zip(&mut iterator) {
            let delta = if WRAP32 {
                ((integer as i32).wrapping_sub(prev as i32)) as i64
            } else {
                integer.wrapping_sub(prev)
            };
            min_delta = min_delta.min(delta);
            max_delta = max_delta.max(delta);

            values[i] = delta;
            prev = integer;
        }
        let consumed = std::cmp::min(length - iterator.size_hint().1.unwrap(), 128);
        length = iterator.size_hint().1.unwrap();
        let num_bits = if consumed == 0 {
            0
        } else {
            64 - (max_delta.wrapping_sub(min_delta)).leading_zeros()
        };
        let values = &values[..consumed];

        values.iter().zip(deltas.iter_mut()).for_each(|(v, delta)| {
            *delta = (v.wrapping_sub(min_delta)) as u64;
        });
        deltas[consumed..].fill(0);

        // <min delta> <list of bitwidths of miniblocks> <miniblocks>
        let (container, encoded_len) = zigzag_leb128::encode(min_delta);
        buffer.extend_from_slice(&container[..encoded_len]);

        // one miniblock => 1 byte
        buffer.push(num_bits as u8);
        write_miniblock(buffer, num_bits as usize, deltas);
    }
}

fn write_miniblock(buffer: &mut Vec<u8>, num_bits: usize, deltas: [u64; 128]) {
    if num_bits > 0 {
        let start = buffer.len();

        // bitpack encode all (deltas.len = 128 which is a multiple of 32)
        let bytes_needed = start + ceil8(deltas.len() * num_bits);
        buffer.resize(bytes_needed, 0);
        bitpacked::encode(deltas.as_ref(), num_bits, &mut buffer[start..]);

        let bytes_needed = start + ceil8(deltas.len() * num_bits);
        buffer.truncate(bytes_needed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_delta() {
        // header: [128, 1, 1, 5, 2]:
        //  block size: 128    <=u> 128, 1
        //  mini-blocks: 1     <=u> 1
        //  elements: 5        <=u> 5
        //  first_value: 2     <=z> 1
        // block1: [2, 0, 0, 0, 0]
        //  min_delta: 1        <=z> 2
        //  bitwidth: 0
        let data = 1..=5;
        let expected = vec![128u8, 1, 1, 5, 2, 2, 0];

        let mut buffer = vec![];
        encode(data, &mut buffer);
        assert_eq!(expected, buffer);
    }

    #[test]
    fn negative_min_delta() {
        // max - min = 1 - -4 = 5
        let data = vec![1, 2, 3, 4, 5, 1];
        // header: [128, 1, 4, 6, 2]
        //  block size: 128    <=u> 128, 1
        //  mini-blocks: 1     <=u> 1
        //  elements: 6        <=u> 5
        //  first_value: 2     <=z> 1
        // block1: [7, 3, 253, 255]
        //  min_delta: -4        <=z> 7
        //  bitwidth: 3
        //  values: [5, 5, 5, 5, 0] <=b> [
        //      0b01101101
        //      0b00001011
        // ]
        let mut expected = vec![128u8, 1, 1, 6, 2, 7, 3, 0b01101101, 0b00001011];
        expected.extend(std::iter::repeat(0).take(128 * 3 / 8 - 2)); // 128 values, 3 bits, 2 already used

        let mut buffer = vec![];
        encode(data.into_iter(), &mut buffer);
        assert_eq!(expected, buffer);
    }

    #[test]
    fn multi_block_wide_then_narrow_partial_last_block_zeros_padding() {
        use super::super::decoder::Decoder;

        // First value + 128 wide deltas (full block 0) + 5 narrow deltas (partial block 1).
        // Block 0 fills odd slots (including slot 5 = `consumed`) with `2_000_007 = 0x1E_8487`
        // (both low and high bits set). Test both a power-of-2 bit width (num_bits = 2) and a
        // non-power-of-2 bit width (num_bits = 3, word-straddling pack path in pack.rs).
        let cases: &[(&[i64], usize, u8, u8)] = &[
            // [0, 1, 2, 3, 1] -> min_delta = 0, num_bits = 2, 128 * 2 / 8 = 32 bytes
            // byte 0 = 0b11_10_01_00, byte 1 = 0b00_00_00_01, bytes 2..32 == 0
            (&[0, 1, 2, 3, 1], 32, 0b11_10_01_00, 0b00_00_00_01),
            // [0, 1, 5, 7, 3] -> min_delta = 0, num_bits = 3, 128 * 3 / 8 = 48 bytes
            // byte 0 = 0b01_001_000 (0x48), byte 1 = 0b0_011_111_1 (0x3F), bytes 2..48 == 0
            (&[0, 1, 5, 7, 3], 48, 0b01_001_000, 0b0_011_111_1),
        ];

        for &(last_deltas, miniblock_bytes, exp_b0, exp_b1) in cases {
            let mut data = Vec::with_capacity(1 + 128 + last_deltas.len());
            data.push(0i64);
            for i in 0..128 {
                let prev = *data.last().unwrap();
                // min_delta = -1_000_000; odd slots get relative delta 2_000_007 = 0x1E_8487.
                let delta = if i % 2 == 1 { 1_000_007 } else { -1_000_000 };
                data.push(prev + delta);
            }
            for &delta in last_deltas {
                let prev = *data.last().unwrap();
                data.push(prev + delta);
            }

            for use_i32 in [false, true] {
                let mut buffer = vec![];
                if use_i32 {
                    encode_i32(data.iter().copied(), &mut buffer);
                } else {
                    encode(data.iter().copied(), &mut buffer);
                }

                let tail = &buffer[buffer.len() - miniblock_bytes..];
                assert_eq!(
                    tail[0], exp_b0,
                    "use_i32={use_i32} bytes={miniblock_bytes}: byte 0 mismatch"
                );
                assert_eq!(
                    tail[1], exp_b1,
                    "use_i32={use_i32} bytes={miniblock_bytes}: byte 1 mismatch"
                );
                assert!(
                    tail[2..].iter().all(|&b| b == 0),
                    "use_i32={use_i32} bytes={miniblock_bytes}: stale non-zero padding bytes: {:?}",
                    &tail[2..]
                );

                // Round-trip via parquet2's own Decoder.
                let decoded: Vec<i64> = Decoder::try_new(&buffer)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(
                    decoded, data,
                    "use_i32={use_i32} bytes={miniblock_bytes}: decode mismatch"
                );
            }
        }
    }
}
