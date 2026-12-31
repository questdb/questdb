use super::super::bitpacked;
use super::super::uleb128;
use super::super::zigzag_leb128;

/// Encodes an iterator of `i64` according to parquet's `DELTA_BINARY_PACKED`.
/// # Implementation
/// * This function does not allocate on the heap.
/// * Uses the standard Parquet geometry: `block_size = 128`, `mini_blocks = 4`
///   (`32` values per mini-block), isolating step jumps and local spikes to 32-value
///   mini-blocks instead of inflating all 128 values.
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
    const BLOCK_SIZE: usize = 128;
    const MINI_BLOCKS: usize = 4;
    const MINI_BLOCK_SIZE: usize = BLOCK_SIZE / MINI_BLOCKS; // 32

    let mut container = [0u8; 10];
    let encoded_len = uleb128::encode(BLOCK_SIZE as u64, &mut container);
    buffer.extend_from_slice(&container[..encoded_len]);

    let encoded_len = uleb128::encode(MINI_BLOCKS as u64, &mut container);
    buffer.extend_from_slice(&container[..encoded_len]);

    let length = iterator.size_hint().1.unwrap();
    let encoded_len = uleb128::encode(length as u64, &mut container);
    buffer.extend_from_slice(&container[..encoded_len]);

    let mut values = [0i64; BLOCK_SIZE];
    let mut deltas = [0u64; BLOCK_SIZE];

    let first_value = iterator.next().unwrap_or_default();
    let (container, encoded_len) = zigzag_leb128::encode(first_value);
    buffer.extend_from_slice(&container[..encoded_len]);

    let mut prev = first_value;
    let mut length = iterator.size_hint().1.unwrap();
    while length != 0 {
        let mut min_delta = i64::MAX;
        let mut consumed = 0usize;
        for (i, integer) in (0..BLOCK_SIZE).zip(&mut iterator) {
            let delta = if WRAP32 {
                ((integer as i32).wrapping_sub(prev as i32)) as i64
            } else {
                integer.wrapping_sub(prev)
            };
            min_delta = min_delta.min(delta);
            values[i] = delta;
            prev = integer;
            consumed = i + 1;
        }
        length = iterator.size_hint().1.unwrap();
        if consumed == 0 {
            break;
        }

        for i in 0..consumed {
            deltas[i] = values[i].wrapping_sub(min_delta) as u64;
        }
        deltas[consumed..].fill(0);

        let populated_mbs = consumed.div_ceil(MINI_BLOCK_SIZE);
        let mut bitwidths = [0u8; MINI_BLOCKS];
        for (mb_idx, bw_slot) in bitwidths.iter_mut().enumerate().take(populated_mbs) {
            let lo = mb_idx * MINI_BLOCK_SIZE;
            let hi = (lo + MINI_BLOCK_SIZE).min(consumed);
            let mut max_rel = 0u64;
            for &d in &deltas[lo..hi] {
                max_rel |= d;
            }
            *bw_slot = if max_rel == 0 {
                0
            } else {
                (64 - max_rel.leading_zeros()) as u8
            };
        }

        // <min delta> <list of bitwidths of miniblocks> <populated miniblocks>
        let (container, encoded_len) = zigzag_leb128::encode(min_delta);
        buffer.extend_from_slice(&container[..encoded_len]);
        buffer.extend_from_slice(&bitwidths);

        for (mb_idx, &num_bits) in bitwidths.iter().enumerate().take(populated_mbs) {
            let lo = mb_idx * MINI_BLOCK_SIZE;
            write_miniblock(buffer, num_bits as usize, &deltas[lo..lo + MINI_BLOCK_SIZE]);
        }
    }
}

fn write_miniblock(buffer: &mut Vec<u8>, num_bits: usize, deltas: &[u64]) {
    if num_bits > 0 {
        debug_assert_eq!(deltas.len(), 32);
        // `bitpacked::encode::<u64>` packs 64-value chunks (`num_bits * 8` bytes).
        // Because LSB-first bit-packing lays values 0..32 into bits `0 .. 32*num_bits`
        // (exact `num_bits * 4` bytes), packing into a stack 64-element block and emitting
        // the first `num_bits * 4` bytes produces the exact 32-value Parquet mini-block
        // with zero heap allocation.
        let mut padded = [0u64; 64];
        padded[..32].copy_from_slice(deltas);
        let mut packed = [0u8; 64 * 8];
        let full_bytes = num_bits * 8;
        bitpacked::encode(padded.as_ref(), num_bits, &mut packed[..full_bytes]);
        buffer.extend_from_slice(&packed[..num_bits * 4]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_delta() {
        // header: [128, 1, 4, 5, 2]:
        //  block size: 128    <=u> 128, 1
        //  mini-blocks: 4     <=u> 4
        //  elements: 5        <=u> 5
        //  first_value: 2     <=z> 1
        // block1:
        //  min_delta: 1       <=z> 2
        //  bitwidths: [0, 0, 0, 0]
        let data = 1..=5;
        let expected = vec![128u8, 1, 4, 5, 2, 2, 0, 0, 0, 0];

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
        //  mini-blocks: 4     <=u> 4
        //  elements: 6        <=u> 6
        //  first_value: 2     <=z> 1
        // block1:
        //  min_delta: -4      <=z> 7
        //  bitwidths: [3, 0, 0, 0] (only miniblock 0 is populated: 32 * 3 / 8 = 12 bytes)
        //  values: [5, 5, 5, 5, 0] <=b> [0b01101101, 0b00001011]
        let mut expected = vec![128u8, 1, 4, 6, 2, 7, 3, 0, 0, 0, 0b01101101, 0b00001011];
        expected.extend(std::iter::repeat(0).take(32 * 3 / 8 - 2)); // 32 values, 3 bits, 2 already used

        let mut buffer = vec![];
        encode(data.into_iter(), &mut buffer);
        assert_eq!(expected, buffer);
    }

    #[test]
    fn multi_block_wide_then_narrow_partial_last_block_zeros_padding() {
        use super::super::decoder::Decoder;

        // First value + 128 wide deltas (full block 0) + 5 narrow deltas (partial block 1, 1 miniblock).
        // Block 0 fills odd slots (including slot 5 = `consumed`) with `2_000_007 = 0x1E_8487`
        // (both low and high bits set). Test both a power-of-2 bit width (num_bits = 2) and a
        // non-power-of-2 bit width (num_bits = 3, word-straddling pack path in pack.rs).
        let cases: &[(&[i64], usize, u8, u8)] = &[
            // [0, 1, 2, 3, 1] -> min_delta = 0, num_bits = 2, 32 * 2 / 8 = 8 bytes
            // byte 0 = 0b11_10_01_00, byte 1 = 0b00_00_00_01, bytes 2..8 == 0
            (&[0, 1, 2, 3, 1], 8, 0b11_10_01_00, 0b00_00_00_01),
            // [0, 1, 5, 7, 3] -> min_delta = 0, num_bits = 3, 32 * 3 / 8 = 12 bytes
            // byte 0 = 0b01_001_000 (0x48), byte 1 = 0b0_011_111_1 (0x3F), bytes 2..12 == 0
            (&[0, 1, 5, 7, 3], 12, 0b01_001_000, 0b0_011_111_1),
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

    #[test]
    fn miniblocks_isolate_step_jump_within_block() {
        use super::super::decoder::Decoder;

        // 128 monotonic deltas: 127 deltas of +1, and ONE step jump of +1_000_000_000
        // inside mini-block 2 (delta index 70). With 4x32 mini-blocks, mini-blocks 0, 1, 3
        // encode at 0 bits while only mini-block 2 uses 30 bits (32*30/8 = 120 bytes total
        // instead of 128*30/8 = 480 bytes with 1 mini-block!).
        let mut data = Vec::with_capacity(129);
        let mut v = 0i64;
        data.push(v);
        for i in 0..128 {
            v += if i == 70 { 1_000_000_000 } else { 1 };
            data.push(v);
        }

        let mut buffer = Vec::new();
        encode(data.iter().copied(), &mut buffer);
        // Header + block overhead is ~12 bytes + 120 bytes for mini-block 2 (< 150 bytes vs > 480).
        assert!(
            buffer.len() < 150,
            "4x32 mini-blocks should isolate step jump to 32 values, got {} bytes",
            buffer.len()
        );

        let decoded: Vec<i64> = Decoder::try_new(&buffer)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(decoded, data);
    }
}
