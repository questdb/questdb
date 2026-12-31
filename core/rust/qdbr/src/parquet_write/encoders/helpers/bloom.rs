use std::any::TypeId;
use std::sync::{Arc, Mutex};

use parquet2::bloom_filter::{hash_native, BloomFilterBuilder};
use parquet2::types::NativeType;

use crate::parquet::error::{fmt_err, ParquetResult};

/// Lock the bloom builder mutex if present, returning a guard that lives until the
/// caller drops it. Returns `None` if no bloom builder was provided.
pub fn lock_bloom_set(
    bloom_set: Option<&Arc<Mutex<BloomFilterBuilder>>>,
) -> ParquetResult<Option<std::sync::MutexGuard<'_, BloomFilterBuilder>>> {
    bloom_set
        .map(|arc| {
            arc.lock()
                .map_err(|_| fmt_err!(Layout, "bloom filter mutex poisoned"))
        })
        .transpose()
}

/// Hashes a Parquet native value for a Bloom filter, canonicalizing `-0.0` to `+0.0`
/// for `f32`/`f64` so readers querying `0.0` match rows written as `-0.0`.
#[inline(always)]
pub fn hash_native_bloom<T: NativeType>(value: T) -> u64 {
    if TypeId::of::<T>() == TypeId::of::<f32>()
        && value.to_bytes().as_ref() == (-0.0f32).to_le_bytes()
    {
        return hash_native(0.0f32);
    }
    if TypeId::of::<T>() == TypeId::of::<f64>()
        && value.to_bytes().as_ref() == (-0.0f64).to_le_bytes()
    {
        return hash_native(0.0f64);
    }
    hash_native(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet2::bloom_filter::{insert, is_in_set, optimal_num_bytes};

    #[test]
    fn builder_empty_returns_none() {
        let mut builder = BloomFilterBuilder::new();
        assert!(builder.is_empty());
        assert_eq!(builder.len(), 0);
        assert!(builder.finish(0.01).is_none());
    }

    #[test]
    fn builder_prebuilt_matches_reference_split_block_bitset() {
        let values: Vec<i64> = (0..500).map(|i| i * 17 - 1_000).collect();
        let mut builder = BloomFilterBuilder::new();
        builder.build_from_unique(values.len(), 0.01, values.iter().map(|&v| hash_native(v)));
        assert!(!builder.is_empty());
        assert_eq!(builder.len(), values.len());

        let mut expected = vec![0u8; optimal_num_bytes(values.len(), 0.01)];
        for &v in &values {
            insert(&mut expected, hash_native(v));
        }

        let got = builder.finish(0.01).expect("prebuilt bitset");
        assert_eq!(got, expected);
        assert!(builder.is_empty());
    }

    #[test]
    fn builder_buffered_small_exact_dedup_and_merge() {
        let mut a = BloomFilterBuilder::new();
        a.reserve(128);
        for i in 0..100i64 {
            a.insert(hash_native(i));
            a.insert(hash_native(i)); // duplicates
        }
        let mut b = BloomFilterBuilder::new();
        for i in 50..150i64 {
            b.insert(hash_native(i));
        }
        a.merge_from(&mut b);
        assert!(b.is_empty());
        assert_eq!(a.len(), 150);

        let bitset = a.finish(0.01).expect("bitset");
        assert_eq!(bitset.len(), optimal_num_bytes(150, 0.01));
        for i in 0..150i64 {
            assert!(is_in_set(&bitset, hash_native(i)));
        }
    }

    #[test]
    fn builder_buffered_large_hll_zero_false_negatives_and_bounded_fpp() {
        // 262,144 distinct values: matches default Parquet row group size.
        const N: i64 = 262_144;
        let mut builder = BloomFilterBuilder::new();
        builder.reserve(N as usize);
        for i in 0..N {
            builder.insert(hash_native(i));
        }
        let est = builder.len();
        assert!(
            (220_000..=305_000).contains(&est),
            "HLL estimate for {N} distinct keys out of expected bounds: {est}"
        );
        let bitset = builder.finish(0.01).expect("large bitset");
        for i in 0..N {
            assert!(
                is_in_set(&bitset, hash_native(i)),
                "false negative for present key {i}"
            );
        }
        // Empirical FPP on 20,000 absent keys must remain well below 3% for target 1%.
        let mut fp = 0usize;
        for i in N..(N + 20_000) {
            if is_in_set(&bitset, hash_native(i)) {
                fp += 1;
            }
        }
        assert!(
            fp < 600,
            "empirical FPP too high: {fp}/20000 (bitset={} bytes)",
            bitset.len()
        );
    }

    #[test]
    fn builder_buffered_large_low_ndv_sizes_by_distinct_count() {
        // 20,000 rows with only 100 distinct keys must stay compact (sized by HLL NDV, not row count).
        let mut builder = BloomFilterBuilder::new();
        for i in 0..20_000i64 {
            builder.insert(hash_native(i % 100));
        }
        let bitset = builder.finish(0.01).expect("compact bitset");
        assert!(
            bitset.len() <= optimal_num_bytes(256, 0.01),
            "low-NDV column bloom filter over-sized: {} bytes",
            bitset.len()
        );
        for i in 0..100i64 {
            assert!(is_in_set(&bitset, hash_native(i)));
        }
    }

    #[test]
    fn builder_merge_from_all_state_combinations_has_zero_false_negatives() {
        let hashes_a: Vec<u64> = (0..30i64).map(hash_native).collect();
        let hashes_b: Vec<u64> = (1_000..4_000i64).map(hash_native).collect();

        // 1. Buffered <- Prebuilt
        let mut dst = BloomFilterBuilder::new();
        dst.extend(hashes_a.iter().copied());
        let mut src = BloomFilterBuilder::new();
        src.build_from_unique(hashes_b.len(), 0.01, hashes_b.iter().copied());
        dst.merge_from(&mut src);
        let bitset = dst.finish(0.01).expect("Buffered<-Prebuilt");
        for &h in hashes_a.iter().chain(hashes_b.iter()) {
            assert!(
                is_in_set(&bitset, h),
                "false negative in Buffered<-Prebuilt"
            );
        }

        // 2. Prebuilt(small) <- Prebuilt(large)
        let mut small = BloomFilterBuilder::new();
        small.build_from_unique(hashes_a.len(), 0.01, hashes_a.iter().copied());
        let mut large = BloomFilterBuilder::new();
        large.build_from_unique(hashes_b.len(), 0.01, hashes_b.iter().copied());
        small.merge_from(&mut large);
        let bitset = small.finish(0.01).expect("small<-large");
        for &h in hashes_a.iter().chain(hashes_b.iter()) {
            assert!(
                is_in_set(&bitset, h),
                "false negative in Prebuilt(small)<-Prebuilt(large)"
            );
        }

        // 3. Prebuilt(large) <- Prebuilt(small)
        let mut large2 = BloomFilterBuilder::new();
        large2.build_from_unique(hashes_b.len(), 0.01, hashes_b.iter().copied());
        let mut small2 = BloomFilterBuilder::new();
        small2.build_from_unique(hashes_a.len(), 0.01, hashes_a.iter().copied());
        large2.merge_from(&mut small2);
        let bitset = large2.finish(0.01).expect("large<-small");
        for &h in hashes_a.iter().chain(hashes_b.iter()) {
            assert!(
                is_in_set(&bitset, h),
                "false negative in Prebuilt(large)<-Prebuilt(small)"
            );
        }

        // 4. Repeated build_from_unique preserves earlier hashes.
        let mut repeated = BloomFilterBuilder::new();
        repeated.build_from_unique(hashes_a.len(), 0.01, hashes_a.iter().copied());
        repeated.build_from_unique(hashes_b.len(), 0.01, hashes_b.iter().copied());
        let bitset = repeated.finish(0.01).expect("repeated build_from_unique");
        for &h in hashes_a.iter().chain(hashes_b.iter()) {
            assert!(
                is_in_set(&bitset, h),
                "false negative in repeated build_from_unique"
            );
        }
    }

    #[test]
    fn builder_buffered_high_duplication_and_high_ndv_cap() {
        // High duplication (200k rows, 64 distinct): stays tiny with zero false negatives.
        let mut dup = BloomFilterBuilder::new();
        let unique: Vec<u64> = (0..64i64).map(hash_native).collect();
        for i in 0..200_000usize {
            dup.insert(unique[i % unique.len()]);
        }
        let bitset = dup.finish(0.01).expect("dup bitset");
        assert!(
            bitset.len() <= 256,
            "expected compact bloom filter for 64 unique keys, got {} bytes",
            bitset.len()
        );
        for &h in &unique {
            assert!(is_in_set(&bitset, h));
        }

        // High NDV (> 524,288 unique keys): transitions cleanly to 4 MiB Prebuilt bitset.
        let mut big = BloomFilterBuilder::new();
        for i in 0..530_000i64 {
            big.insert(hash_native(i));
        }
        let big_bitset = big.finish(0.01).expect("big bitset");
        assert_eq!(big_bitset.len(), 4 * 1024 * 1024);
        for i in (0..530_000i64).step_by(97) {
            assert!(is_in_set(&big_bitset, hash_native(i)));
        }
    }

    #[test]
    fn hash_native_bloom_canonicalizes_negative_zero() {
        assert_eq!(hash_native_bloom(-0.0f32), hash_native_bloom(0.0f32));
        assert_eq!(hash_native_bloom(-0.0f64), hash_native_bloom(0.0f64));
    }
}
