use std::any::TypeId;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use parquet2::bloom_filter::hash_native;
use parquet2::types::NativeType;

use crate::parquet::error::{fmt_err, ParquetResult};

/// Lock the bloom set mutex if present, returning a guard that lives until the
/// caller drops it. Returns `None` if no bloom set was provided.
pub fn lock_bloom_set(
    bloom_set: Option<&Arc<Mutex<HashSet<u64>>>>,
) -> ParquetResult<Option<std::sync::MutexGuard<'_, HashSet<u64>>>> {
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
