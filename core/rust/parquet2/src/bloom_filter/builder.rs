use super::split_block::{
    insert, insert_batch, is_in_set, optimal_num_bytes, MAXIMUM_BLOOM_FILTER_BYTES,
    MINIMUM_BLOOM_FILTER_BYTES,
};

/// Precision parameter `p = 10` (`m = 1024` 1-byte registers = 1 KiB, L1-cache resident).
const HLL_P: u32 = 10;
const HLL_M: usize = 1 << HLL_P;
const HLL_MAX_BITS: u32 = 64 - HLL_P;

/// Up to this many inserted hashes, compute exact NDV via L1/L2 sort+dedup without allocating HLL.
const EXACT_DEDUP_THRESHOLD: usize = 8_192;

/// Initial compaction threshold for `Buffered` hashes (512 KiB of `u64`s).
const COMPACT_THRESHOLD: usize = 65_536;

/// Maximum unique buffered hashes (`524,288` × 8 B = 4 MiB, equal to `MAXIMUM_BLOOM_FILTER_BYTES`)
/// before transitioning directly to a fixed-size 4 MiB `Prebuilt` Split-Block bitset so memory
/// stays strictly bounded at 4 MiB regardless of row-group size.
const MAX_BUFFERED_HASHES: usize = MAXIMUM_BLOOM_FILTER_BYTES / std::mem::size_of::<u64>();

/// Merges Split-Block bloom filter bitset `src` into `dst` with zero false negatives, handling
/// mismatched power-of-two sizes by expanding the smaller bitset to match the larger.
///
/// Split-Block block indexing (`((hash >> 32) * num_blocks) >> 32`) selects the top
/// `log2(num_blocks)` bits of `hash >> 32`, while intra-block bit positions depend only on
/// `hash as u32`. Replicating each 32-byte block of the smaller bitset `ratio = large / small`
/// times preserves every bit for every hash mapped into the larger bitset.
fn merge_bitsets(dst: &mut Vec<u8>, src: &[u8]) {
    if src.is_empty() {
        return;
    }
    if dst.is_empty() {
        dst.extend_from_slice(src);
        return;
    }
    debug_assert!(dst.len() >= MINIMUM_BLOOM_FILTER_BYTES && dst.len().is_power_of_two());
    debug_assert!(src.len() >= MINIMUM_BLOOM_FILTER_BYTES && src.len().is_power_of_two());
    if dst.len() == src.len() {
        for (d, &s) in dst.iter_mut().zip(src.iter()) {
            *d |= s;
        }
    } else if dst.len() > src.len() {
        let ratio = dst.len() / src.len();
        let src_blocks = src.len() / MINIMUM_BLOOM_FILTER_BYTES;
        for sb in 0..src_blocks {
            let s_block =
                &src[sb * MINIMUM_BLOOM_FILTER_BYTES..(sb + 1) * MINIMUM_BLOOM_FILTER_BYTES];
            for r in 0..ratio {
                let db = sb * ratio + r;
                let d_block = &mut dst
                    [db * MINIMUM_BLOOM_FILTER_BYTES..(db + 1) * MINIMUM_BLOOM_FILTER_BYTES];
                for i in 0..MINIMUM_BLOOM_FILTER_BYTES {
                    d_block[i] |= s_block[i];
                }
            }
        }
    } else {
        let ratio = src.len() / dst.len();
        let dst_blocks = dst.len() / MINIMUM_BLOOM_FILTER_BYTES;
        let mut expanded = src.to_vec();
        for db in 0..dst_blocks {
            let d_block =
                &dst[db * MINIMUM_BLOOM_FILTER_BYTES..(db + 1) * MINIMUM_BLOOM_FILTER_BYTES];
            for r in 0..ratio {
                let eb = db * ratio + r;
                let e_block = &mut expanded
                    [eb * MINIMUM_BLOOM_FILTER_BYTES..(eb + 1) * MINIMUM_BLOOM_FILTER_BYTES];
                for i in 0..MINIMUM_BLOOM_FILTER_BYTES {
                    e_block[i] |= d_block[i];
                }
            }
        }
        *dst = expanded;
    }
}

#[inline(always)]
fn hll_observe(regs: &mut [u8; HLL_M], hash: u64) {
    let idx = (hash >> HLL_MAX_BITS) as usize;
    let remaining = hash << HLL_P;
    let rho = (remaining.leading_zeros().min(HLL_MAX_BITS) + 1) as u8;
    if rho > regs[idx] {
        regs[idx] = rho;
    }
}

fn hll_estimate(regs: &[u8; HLL_M], max_possible: usize) -> usize {
    let mut inv_sum = 0.0_f64;
    let mut zeros = 0usize;
    for &r in regs {
        if r == 0 {
            zeros += 1;
            inv_sum += 1.0;
        } else {
            // `r` is in `1..=55`, so `1u64 << r` never overflows.
            inv_sum += 1.0 / ((1u64 << r) as f64);
        }
    }
    let m = HLL_M as f64;
    let alpha = 0.7213_f64 / (1.0 + 1.079 / m);
    let raw = alpha * m * m / inv_sum;
    let est = if raw <= 2.5 * m && zeros > 0 {
        m * (m / (zeros as f64)).ln()
    } else {
        raw
    };
    if !est.is_finite() || est < 1.0 {
        return 1;
    }
    (est.round() as usize).clamp(1, max_possible.max(1))
}

fn finish_buffered(
    mut hashes: Vec<u64>,
    hll: Option<Box<[u8; HLL_M]>>,
    fpp: f64,
) -> Option<(Vec<u8>, usize)> {
    if hashes.is_empty() {
        return None;
    }
    let ndv = if let Some(regs) = hll {
        let est = hll_estimate(&regs, hashes.len());
        if hashes.len() > est.saturating_mul(2) {
            hashes.sort_unstable();
            hashes.dedup();
            hashes.len()
        } else {
            est
        }
    } else {
        hashes.sort_unstable();
        hashes.dedup();
        hashes.len()
    };
    let bitset_size = optimal_num_bytes(ndv, fpp);
    let mut bitset = vec![0u8; bitset_size];
    insert_batch(&mut bitset, &hashes);
    Some((bitset, ndv))
}

enum BuilderState {
    Empty,
    /// Dictionary-direct fast path: exact Split-Block bitset built straight from deduplicated
    /// dictionary entries with zero `HashSet`, zero `Vec<u64>`, and zero per-row hashing.
    Prebuilt {
        bitset: Vec<u8>,
        exact_ndv: usize,
    },
    /// Non-dictionary linear path: contiguous `Vec<u64>` plus a lazy 1 KiB L1-resident
    /// HyperLogLog register array allocated only when more than `EXACT_DEDUP_THRESHOLD` hashes
    /// are inserted. Periodic compaction and a 4 MiB transition cap bound worst-case memory.
    Buffered {
        hashes: Vec<u64>,
        hll: Option<Box<[u8; HLL_M]>>,
        next_compact: usize,
    },
}

/// Zero-`HashSet` Split-Block Bloom Filter builder for Parquet column chunks.
///
/// Supports two optimal paths:
/// 1. [`Self::build_from_unique`] for dictionary-encoded columns (`RLE_DICTIONARY` / `SYMBOL`),
///    writing unique dictionary entries straight into the final Split-Block bitset.
/// 2. [`Self::insert`] for non-dictionary columns (`PLAIN`, `DELTA`, `BYTE_STREAM_SPLIT`, `DLBA`),
///    appending linearly into a contiguous `Vec<u64>` with L1-resident HyperLogLog NDV estimation
///    (or exact sort+dedup for `<= 8,192` values) and batch Split-Block insertion at [`Self::finish`].
pub struct BloomFilterBuilder {
    state: BuilderState,
}

impl Default for BloomFilterBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl BloomFilterBuilder {
    pub fn new() -> Self {
        Self {
            state: BuilderState::Empty,
        }
    }

    pub fn is_empty(&self) -> bool {
        match &self.state {
            BuilderState::Empty => true,
            BuilderState::Prebuilt { bitset, .. } => bitset.is_empty(),
            BuilderState::Buffered { hashes, .. } => hashes.is_empty(),
        }
    }

    pub fn reserve(&mut self, additional: usize) {
        if additional == 0 {
            return;
        }
        let capped = additional.min(COMPACT_THRESHOLD);
        match &mut self.state {
            BuilderState::Empty => {
                self.state = BuilderState::Buffered {
                    hashes: Vec::with_capacity(capped),
                    hll: None,
                    next_compact: COMPACT_THRESHOLD,
                };
            }
            BuilderState::Buffered { hashes, .. } => {
                let headroom = MAX_BUFFERED_HASHES.saturating_sub(hashes.len());
                hashes.reserve(capped.min(headroom));
            }
            BuilderState::Prebuilt { .. } => {}
        }
    }

    /// Directly populates the exact Split-Block bitset from an iterator of already-deduplicated
    /// hashes (such as a Parquet dictionary page's entries) without allocating any intermediate
    /// `HashSet` or `Vec<u64>`.
    pub fn build_from_unique<I>(&mut self, exact_ndv: usize, fpp: f64, hashes: I)
    where
        I: IntoIterator<Item = u64>,
    {
        if exact_ndv == 0 {
            return;
        }
        let bitset_size = optimal_num_bytes(exact_ndv, fpp);
        let mut bitset = vec![0u8; bitset_size];
        let mut count = 0usize;
        for hash in hashes {
            insert(&mut bitset, hash);
            count += 1;
        }
        if count == 0 {
            return;
        }
        if matches!(self.state, BuilderState::Empty) {
            self.state = BuilderState::Prebuilt {
                bitset,
                exact_ndv: count,
            };
        } else {
            let mut tmp = Self {
                state: BuilderState::Prebuilt {
                    bitset,
                    exact_ndv: count,
                },
            };
            self.merge_from(&mut tmp);
        }
    }

    #[inline]
    pub fn insert(&mut self, hash: u64) {
        let should_compact = match &mut self.state {
            BuilderState::Empty => {
                let mut hashes = Vec::with_capacity(256);
                hashes.push(hash);
                self.state = BuilderState::Buffered {
                    hashes,
                    hll: None,
                    next_compact: COMPACT_THRESHOLD,
                };
                false
            }
            BuilderState::Prebuilt { bitset, exact_ndv } => {
                if !bitset.is_empty() {
                    if !is_in_set(bitset, hash) {
                        *exact_ndv = exact_ndv.saturating_add(1);
                    }
                    insert(bitset, hash);
                }
                false
            }
            BuilderState::Buffered {
                hashes,
                hll,
                next_compact,
            } => {
                hashes.push(hash);
                if let Some(regs) = hll.as_deref_mut() {
                    hll_observe(regs, hash);
                } else if hashes.len() > EXACT_DEDUP_THRESHOLD {
                    let mut regs = Box::new([0u8; HLL_M]);
                    for &h in hashes.iter() {
                        hll_observe(&mut regs, h);
                    }
                    *hll = Some(regs);
                }
                hashes.len() >= *next_compact
            }
        };
        if should_compact {
            self.compact_buffered();
        }
    }

    #[cold]
    fn compact_buffered(&mut self) {
        let transition_to_max_bitset = match &mut self.state {
            BuilderState::Buffered {
                hashes,
                next_compact,
                ..
            } => {
                hashes.sort_unstable();
                hashes.dedup();
                if hashes.len() >= MAX_BUFFERED_HASHES {
                    true
                } else {
                    *next_compact = (hashes.len().saturating_mul(2)).max(COMPACT_THRESHOLD);
                    false
                }
            }
            _ => false,
        };
        if transition_to_max_bitset {
            if let BuilderState::Buffered { hashes, .. } =
                std::mem::replace(&mut self.state, BuilderState::Empty)
            {
                let mut bitset = vec![0u8; MAXIMUM_BLOOM_FILTER_BYTES];
                insert_batch(&mut bitset, &hashes);
                self.state = BuilderState::Prebuilt {
                    bitset,
                    exact_ndv: hashes.len(),
                };
            }
        }
    }

    pub fn extend<I: IntoIterator<Item = u64>>(&mut self, iter: I) {
        for hash in iter {
            self.insert(hash);
        }
    }

    pub fn merge_from(&mut self, other: &mut Self) {
        let taken = std::mem::replace(&mut other.state, BuilderState::Empty);
        match taken {
            BuilderState::Empty => {}
            BuilderState::Prebuilt { bitset, exact_ndv } => {
                let prev = std::mem::replace(&mut self.state, BuilderState::Empty);
                match prev {
                    BuilderState::Empty => {
                        self.state = BuilderState::Prebuilt { bitset, exact_ndv };
                    }
                    BuilderState::Prebuilt {
                        bitset: mut dst,
                        exact_ndv: dst_ndv,
                    } => {
                        merge_bitsets(&mut dst, &bitset);
                        self.state = BuilderState::Prebuilt {
                            bitset: dst,
                            exact_ndv: dst_ndv.saturating_add(exact_ndv),
                        };
                    }
                    BuilderState::Buffered { hashes, .. } => {
                        self.state = BuilderState::Prebuilt { bitset, exact_ndv };
                        for h in hashes {
                            self.insert(h);
                        }
                    }
                }
            }
            BuilderState::Buffered { hashes, .. } => {
                self.reserve(hashes.len());
                for h in hashes {
                    self.insert(h);
                }
            }
        }
    }

    /// Eagerly materializes `BuilderState::Buffered` into `BuilderState::Prebuilt` on the
    /// calling worker thread, sorting/deduping hashes and immediately freeing the `Vec<u64>`
    /// hash buffer (and any HyperLogLog register box). Subsequent `write_column_chunk` ->
    /// [`Self::finish`] hits `Prebuilt` in O(1).
    pub fn materialize_in_place(&mut self, fpp: f64) {
        if matches!(self.state, BuilderState::Buffered { .. }) {
            if let BuilderState::Buffered { hashes, hll, .. } =
                std::mem::replace(&mut self.state, BuilderState::Empty)
            {
                if let Some((bitset, exact_ndv)) = finish_buffered(hashes, hll, fpp) {
                    self.state = BuilderState::Prebuilt { bitset, exact_ndv };
                }
            }
        }
    }

    /// Consumes the buffered/prebuilt state and returns the final Parquet Split-Block Bloom Filter
    /// bitset, or `None` when no non-null values were observed.
    pub fn finish(&mut self, fpp: f64) -> Option<Vec<u8>> {
        let state = std::mem::replace(&mut self.state, BuilderState::Empty);
        match state {
            BuilderState::Empty => None,
            BuilderState::Prebuilt { bitset, .. } => {
                if bitset.is_empty() {
                    None
                } else {
                    Some(bitset)
                }
            }
            BuilderState::Buffered { hashes, hll, .. } => {
                finish_buffered(hashes, hll, fpp).map(|(bitset, _)| bitset)
            }
        }
    }

    /// Returns whether `hash` was recorded (exact for buffered hashes; Split-Block probe for
    /// prebuilt dictionary bitsets). Intended for unit tests and diagnostics.
    pub fn contains(&self, hash: &u64) -> bool {
        match &self.state {
            BuilderState::Empty => false,
            BuilderState::Prebuilt { bitset, .. } => !bitset.is_empty() && is_in_set(bitset, *hash),
            BuilderState::Buffered { hashes, .. } => hashes.contains(hash),
        }
    }

    /// Returns the exact distinct count for small buffered or dictionary-prebuilt builders, or the
    /// HyperLogLog NDV estimate for large buffered builders.
    pub fn len(&self) -> usize {
        match &self.state {
            BuilderState::Empty => 0,
            BuilderState::Prebuilt { exact_ndv, .. } => *exact_ndv,
            BuilderState::Buffered { hashes, hll, .. } => {
                if hashes.is_empty() {
                    return 0;
                }
                if let Some(regs) = hll {
                    hll_estimate(regs, hashes.len())
                } else {
                    let mut tmp = hashes.clone();
                    tmp.sort_unstable();
                    tmp.dedup();
                    tmp.len()
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bloom_filter::hash_native;

    #[test]
    fn merge_from_handles_all_state_combinations_without_false_negatives() {
        let hashes_a: Vec<u64> = (0..30i64).map(hash_native).collect();
        let hashes_b: Vec<u64> = (1_000..4_000i64).map(hash_native).collect();

        // 1. Buffered <- Prebuilt
        let mut dst = BloomFilterBuilder::new();
        dst.extend(hashes_a.iter().copied());
        let mut src = BloomFilterBuilder::new();
        src.build_from_unique(hashes_b.len(), 0.01, hashes_b.iter().copied());
        dst.merge_from(&mut src);
        let bitset = dst.finish(0.01).unwrap();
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
        let bitset = small.finish(0.01).unwrap();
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
        let bitset = large2.finish(0.01).unwrap();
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
        let bitset = repeated.finish(0.01).unwrap();
        for &h in hashes_a.iter().chain(hashes_b.iter()) {
            assert!(
                is_in_set(&bitset, h),
                "false negative in repeated build_from_unique"
            );
        }
    }

    #[test]
    fn buffered_compaction_bounds_memory_on_high_duplication() {
        let mut builder = BloomFilterBuilder::new();
        let unique: Vec<u64> = (0..64i64).map(hash_native).collect();
        for i in 0..200_000usize {
            builder.insert(unique[i % unique.len()]);
        }
        if let BuilderState::Buffered { ref hashes, .. } = builder.state {
            assert!(
                hashes.len() <= COMPACT_THRESHOLD,
                "expected periodic compaction to keep buffered hashes bounded, got {}",
                hashes.len()
            );
        }
        let bitset = builder.finish(0.01).unwrap();
        assert!(
            bitset.len() <= 256,
            "expected tiny bloom filter for 64 unique values, got {} bytes",
            bitset.len()
        );
        for &h in &unique {
            assert!(is_in_set(&bitset, h));
        }
    }

    #[test]
    fn materialize_in_place_is_bit_identical_to_finish_and_releases_buffered_state() {
        let fpp = 0.01;

        // 1. Small Buffered (<= EXACT_DEDUP_THRESHOLD): exact sort+dedup path.
        let small_hashes: Vec<u64> = (0..500i64).chain(0..250i64).map(hash_native).collect();
        let mut ref_small = BloomFilterBuilder::new();
        let mut mat_small = BloomFilterBuilder::new();
        ref_small.extend(small_hashes.iter().copied());
        mat_small.extend(small_hashes.iter().copied());
        assert!(matches!(mat_small.state, BuilderState::Buffered { .. }));
        mat_small.materialize_in_place(fpp);
        assert!(
            matches!(mat_small.state, BuilderState::Prebuilt { .. }),
            "materialize_in_place must release Buffered Vec<u64> and transition to Prebuilt"
        );
        // Second call is an idempotent no-op.
        mat_small.materialize_in_place(fpp);
        assert_eq!(mat_small.len(), 500);
        let expected_small = ref_small.finish(fpp);
        let actual_small = mat_small.finish(fpp);
        assert_eq!(actual_small, expected_small);

        // 2. Large Buffered (> EXACT_DEDUP_THRESHOLD, HLL active, unique values).
        let large_unique: Vec<u64> = (0..20_000i64).map(hash_native).collect();
        let mut ref_large = BloomFilterBuilder::new();
        let mut mat_large = BloomFilterBuilder::new();
        ref_large.extend(large_unique.iter().copied());
        mat_large.extend(large_unique.iter().copied());
        assert!(matches!(
            mat_large.state,
            BuilderState::Buffered { hll: Some(_), .. }
        ));
        mat_large.materialize_in_place(fpp);
        assert!(matches!(mat_large.state, BuilderState::Prebuilt { .. }));
        assert_eq!(mat_large.finish(fpp), ref_large.finish(fpp));

        // 3. Large Buffered with high duplication (HLL triggers exact dedup fallback).
        let dup_pool: Vec<u64> = (0..128i64).map(hash_native).collect();
        let mut ref_dup = BloomFilterBuilder::new();
        let mut mat_dup = BloomFilterBuilder::new();
        for i in 0..20_000usize {
            let h = dup_pool[i % dup_pool.len()];
            ref_dup.insert(h);
            mat_dup.insert(h);
        }
        mat_dup.materialize_in_place(fpp);
        assert!(matches!(mat_dup.state, BuilderState::Prebuilt { .. }));
        assert_eq!(mat_dup.len(), 128);
        assert_eq!(mat_dup.finish(fpp), ref_dup.finish(fpp));

        // 4. Reserved-but-empty Buffered transitions to Empty and releases Vec capacity.
        let mut reserved_empty = BloomFilterBuilder::new();
        reserved_empty.reserve(4096);
        assert!(matches!(
            reserved_empty.state,
            BuilderState::Buffered { .. }
        ));
        reserved_empty.materialize_in_place(fpp);
        assert!(matches!(reserved_empty.state, BuilderState::Empty));
        assert!(reserved_empty.is_empty());
        assert_eq!(reserved_empty.finish(fpp), None);

        // 5. Empty and already-Prebuilt states are untouched and bit-identical.
        let mut empty = BloomFilterBuilder::new();
        empty.materialize_in_place(fpp);
        assert!(matches!(empty.state, BuilderState::Empty));
        assert_eq!(empty.finish(fpp), None);

        let mut ref_pre = BloomFilterBuilder::new();
        let mut mat_pre = BloomFilterBuilder::new();
        ref_pre.build_from_unique(small_hashes.len(), fpp, small_hashes.iter().copied());
        mat_pre.build_from_unique(small_hashes.len(), fpp, small_hashes.iter().copied());
        mat_pre.materialize_in_place(fpp);
        assert_eq!(mat_pre.finish(fpp), ref_pre.finish(fpp));
    }
}
