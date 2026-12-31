use std::convert::TryInto;

/// magic numbers taken from https://github.com/apache/parquet-format/blob/master/BloomFilter.md
const SALT: [u32; 8] = [
    1203114875, 1150766481, 2284105051, 2729912477, 1884591559, 770785867, 2667333959, 1550580529,
];

#[inline]
fn hash_to_block_index(hash: u64, len: usize) -> usize {
    let number_of_blocks = len as u64 / 32;
    let high_hash = hash >> 32;
    ((high_hash * number_of_blocks) >> 32) as usize
}

#[inline]
pub fn is_in_set(bitset: &[u8], hash: u64) -> bool {
    let block_index = hash_to_block_index(hash, bitset.len());
    let key = hash as u32;
    let block_offset = block_index * 32;

    for (i, &salt) in SALT.iter().enumerate() {
        let mask = 0x1u32 << ((key.wrapping_mul(salt)) >> 27);
        let word_offset = block_offset + i * 4;
        let word_bytes = &bitset[word_offset..word_offset + 4];
        let word = u32::from_le_bytes(word_bytes.try_into().unwrap());
        if word & mask == 0 {
            return false;
        }
    }
    true
}

pub const MINIMUM_BLOOM_FILTER_BYTES: usize = 32;
pub const MAXIMUM_BLOOM_FILTER_BYTES: usize = 4 * 1024 * 1024; // 4MB

/// Calculate optimal bloom filter size using the Split Block Bloom Filter formula.
/// Matches Apache Arrow/Parquet: `m = -8 * ndv / ln(1 - fpp^(1/8))`, rounded up to a power-of-2
/// byte length in `[32, 4 MiB]`.
pub fn optimal_num_bytes(ndv: usize, fpp: f64) -> usize {
    if ndv == 0 {
        return MINIMUM_BLOOM_FILTER_BYTES;
    }
    let num_bits = -8.0 * (ndv as f64) / (1.0 - fpp.powf(1.0 / 8.0)).ln();
    let num_bits = if !num_bits.is_finite()
        || num_bits < 0.0
        || num_bits > (MAXIMUM_BLOOM_FILTER_BYTES * 8) as f64
    {
        MAXIMUM_BLOOM_FILTER_BYTES * 8
    } else {
        num_bits as usize
    };
    let num_bits = num_bits.max(MINIMUM_BLOOM_FILTER_BYTES * 8);
    let num_bytes = num_bits.div_ceil(8);
    let num_bytes = num_bytes.next_power_of_two();
    num_bytes.clamp(MINIMUM_BLOOM_FILTER_BYTES, MAXIMUM_BLOOM_FILTER_BYTES)
}

/// Inserts a new hash into the Split-Block Bloom Filter using a single bounds check per 32-byte
/// block and an unrolled 8-lane mask update that auto-vectorizes cleanly on AVX2/NEON.
#[inline]
pub fn insert(bitset: &mut [u8], hash: u64) {
    let block_offset = hash_to_block_index(hash, bitset.len()) * 32;
    let block: &mut [u8; 32] = (&mut bitset[block_offset..block_offset + 32])
        .try_into()
        .unwrap();
    let key = hash as u32;
    let mut masks = [0u32; 8];
    for i in 0..8 {
        masks[i] = 1u32 << (key.wrapping_mul(SALT[i]) >> 27);
    }
    for i in 0..8 {
        let off = i * 4;
        let word = u32::from_le_bytes([block[off], block[off + 1], block[off + 2], block[off + 3]]);
        let updated = (word | masks[i]).to_le_bytes();
        block[off] = updated[0];
        block[off + 1] = updated[1];
        block[off + 2] = updated[2];
        block[off + 3] = updated[3];
    }
}

/// Inserts a slice of hashes into a Split-Block Bloom Filter bitset.
#[inline]
pub fn insert_batch(bitset: &mut [u8], hashes: &[u64]) {
    if bitset.len() < MINIMUM_BLOOM_FILTER_BYTES {
        return;
    }
    for &hash in hashes {
        insert(bitset, hash);
    }
}
