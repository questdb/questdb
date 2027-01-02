use parquet2::bloom_filter::BloomFilterBuilder;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::{Arc, Mutex};

use parquet2::page::Page;
use parquet2::schema::types::PrimitiveType;
use parquet2::types::NativeType;

use crate::parquet::error::ParquetResult;
use crate::parquet_write::encoders::numeric::StatsUpdater;
use crate::parquet_write::file::WriteOptions;
use crate::parquet_write::schema::Column;
use crate::parquet_write::util::{transmute_slice, MaxMin};
use crate::parquet_write::Nullable;

use super::{encode_primitive, AdaptiveDictLimits, Repetition};

/// Encode a SIMD-encodable primitive type (Int, Long, Float, Double, Date,
/// Timestamp) as RleDictionary pages: 1 DictPage + >= 1 DataPages.
pub fn encode_simd<T, const UNSIGNED_STATS: bool>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
) -> ParquetResult<Vec<Page>>
where
    T: NativeType + Nullable + Copy + Debug,
    T::Bytes: Eq + Hash + Copy,
    MaxMin<T>: StatsUpdater<T, UNSIGNED_STATS>,
{
    encode_primitive::<T, T, _, _, UNSIGNED_STATS>(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        Repetition::Optional,
        None,
        |column| -> ParquetResult<&[T]> {
            // SAFETY: Data originates from JNI/Java memory-mapped column data, which is
            // page-aligned. The byte content represents valid `T` values.
            Ok(unsafe { transmute_slice(column.primary_data) })
        },
        |value| value.is_null(),
        |value| value,
        None,
    )
    .map(|opt| opt.expect("unbounded RleDictionary encode never aborts"))
}

/// Adaptive variant of [`encode_simd`]: returns `Ok(None)` when the 3-stage
/// heuristic bails out or trips a circuit breaker so the caller emits baseline
/// `PLAIN` pages cleanly.
#[allow(clippy::too_many_arguments)]
pub fn encode_simd_adaptive<T, const UNSIGNED_STATS: bool>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
    limits: AdaptiveDictLimits,
) -> ParquetResult<Option<Vec<Page>>>
where
    T: NativeType + Nullable + Copy + Debug,
    T::Bytes: Eq + Hash + Copy,
    MaxMin<T>: StatsUpdater<T, UNSIGNED_STATS>,
{
    encode_primitive::<T, T, _, _, UNSIGNED_STATS>(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        Repetition::Optional,
        None,
        |column| -> ParquetResult<&[T]> {
            // SAFETY: Data originates from JNI/Java memory-mapped column data, which is
            // page-aligned. The byte content represents valid `T` values.
            Ok(unsafe { transmute_slice(column.primary_data) })
        },
        |value| value.is_null(),
        |value| value,
        Some(limits),
    )
}

/// Encode a notnull integer (Byte, Short, Char) as RleDictionary pages.
/// Column-top rows use `T::default()` (projected via the supplied function) as
/// the dict value.
pub fn encode_int_notnull<T, P, const UNSIGNED_STATS: bool>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
) -> ParquetResult<Vec<Page>>
where
    P: NativeType + num_traits::AsPrimitive<i64>,
    P::Bytes: Eq + Hash + Copy,
    T: Default + num_traits::AsPrimitive<P> + Copy + Debug,
    MaxMin<P>: StatsUpdater<P, UNSIGNED_STATS>,
{
    let column_top_default: P = T::default().as_();
    encode_primitive::<T, P, _, _, UNSIGNED_STATS>(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        Repetition::Required,
        Some(column_top_default),
        |column| -> ParquetResult<&[T]> { Ok(unsafe { transmute_slice(column.primary_data) }) },
        |_value| false,
        |value| value.as_(),
        None,
    )
    .map(|opt| opt.expect("unbounded RleDictionary encode never aborts"))
}

/// Adaptive variant of [`encode_int_notnull`].
#[allow(clippy::too_many_arguments)]
pub fn encode_int_notnull_adaptive<T, P, const UNSIGNED_STATS: bool>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
    limits: AdaptiveDictLimits,
) -> ParquetResult<Option<Vec<Page>>>
where
    P: NativeType + num_traits::AsPrimitive<i64>,
    P::Bytes: Eq + Hash + Copy,
    T: Default + num_traits::AsPrimitive<P> + Copy + Debug,
    MaxMin<P>: StatsUpdater<P, UNSIGNED_STATS>,
{
    let column_top_default: P = T::default().as_();
    encode_primitive::<T, P, _, _, UNSIGNED_STATS>(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        Repetition::Required,
        Some(column_top_default),
        |column| -> ParquetResult<&[T]> { Ok(unsafe { transmute_slice(column.primary_data) }) },
        |_value| false,
        |value| value.as_(),
        Some(limits),
    )
}

/// Encode a nullable integer (Byte/Short/Char Optional, IPv4, GeoByte/Short/Int/Long)
/// as RleDictionary pages.
pub fn encode_int_nullable<T, P, const UNSIGNED_STATS: bool>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
) -> ParquetResult<Vec<Page>>
where
    P: NativeType + num_traits::AsPrimitive<i64>,
    P::Bytes: Eq + Hash + Copy,
    T: Nullable + num_traits::AsPrimitive<P> + Copy + Debug,
    MaxMin<P>: StatsUpdater<P, UNSIGNED_STATS>,
{
    encode_primitive::<T, P, _, _, UNSIGNED_STATS>(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        Repetition::Optional,
        None,
        |column| -> ParquetResult<&[T]> { Ok(unsafe { transmute_slice(column.primary_data) }) },
        |value| value.is_null(),
        |value| value.as_(),
        None,
    )
    .map(|opt| opt.expect("unbounded RleDictionary encode never aborts"))
}

/// Adaptive variant of [`encode_int_nullable`].
#[allow(clippy::too_many_arguments)]
pub fn encode_int_nullable_adaptive<T, P, const UNSIGNED_STATS: bool>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
    limits: AdaptiveDictLimits,
) -> ParquetResult<Option<Vec<Page>>>
where
    P: NativeType + num_traits::AsPrimitive<i64>,
    P::Bytes: Eq + Hash + Copy,
    T: Nullable + num_traits::AsPrimitive<P> + Copy + Debug,
    MaxMin<P>: StatsUpdater<P, UNSIGNED_STATS>,
{
    encode_primitive::<T, P, _, _, UNSIGNED_STATS>(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        Repetition::Optional,
        None,
        |column| -> ParquetResult<&[T]> { Ok(unsafe { transmute_slice(column.primary_data) }) },
        |value| value.is_null(),
        |value| value.as_(),
        Some(limits),
    )
}
