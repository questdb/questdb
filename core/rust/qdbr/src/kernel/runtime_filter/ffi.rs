/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

//! C-ABI / `java.lang.foreign` FFM entry points for [`RuntimeFilter`].
//!
//! Every entry point validates pointers, counts, alignments, and descriptor invariants at the
//! boundary and returns [`FAILED`](crate::kernel::boundary::FAILED) on invalid input rather than
//! panicking across FFI.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::{
    assert_layout, call, free_handle, live, live_mut, non_negative, read, slice_at_mut,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::held::{excess_of, make, shared, size, values_at, Held, Shared};
use crate::kernel::join::EitherBuild;
use crate::kernel::lists::Renew;
use crate::kernel::runtime_filter::minmax::{
    i128_to_decimal128, MinMax, MinMaxKind, MAX_TEXT_PREFIX,
};
use crate::kernel::runtime_filter::probe::ProbeScratch;
use crate::kernel::runtime_filter::{RuntimeFilter, RuntimeFilterKeySpec, RuntimeFilterSpec};
use std::ptr::null;
use std::sync::Arc;

const CONTEXT: &str = "native runtime filter";

/// One key column specification passed from Java when creating a [`RuntimeFilter`].
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct RfKeyDesc {
    pub ty: i32,
    pub is_null_equal: i32,
}

assert_layout!(RfKeyDesc, 8, ty = 0, is_null_equal = 4);

/// Statistics snapshot written by [`qdb_rf_stats`].
#[repr(C)]
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct RfStatsDesc {
    pub state: i32,
    pub has_null: i32,
    pub has_minmax: i32,
    pub exact_value_count: i32,
    pub build_rows: i64,
    pub distinct_keys: i64,
    pub bloom_bytes: i64,
    pub bitset_bytes: i64,
    pub has_non_null: i32,
    pub bypass_reason: i32,
}

assert_layout!(
    RfStatsDesc,
    56,
    state = 0,
    has_null = 4,
    has_minmax = 8,
    exact_value_count = 12,
    build_rows = 16,
    distinct_keys = 24,
    bloom_bytes = 32,
    bitset_bytes = 40,
    has_non_null = 48,
    bypass_reason = 52
);

/// Flat C-ABI Min/Max snapshot written by [`qdb_rf_minmax`].
///
/// Word encodings by [`MinMaxKind`]:
/// - `Signed64 (1)`: `min_words[0]` / `max_words[0]` hold signed `i64` bit patterns.
/// - `Unsigned32 (2)`: `min_words[0]` / `max_words[0]` hold zero-extended `u32` values.
/// - `Float64 (3)`: `min_words[0]` / `max_words[0]` hold `f64::to_bits()`; `flags` bit 0 =
///   `has_finite`, bit 1 = `has_neg_inf`, bit 2 = `has_pos_inf`.
/// - `Signed128 (4)`: `min_words[0..2]` / `max_words[0..2]` hold QuestDB `DECIMAL128` `[hi, lo]`.
/// - `Unsigned128 (5)`: `min_words[0..2]` / `max_words[0..2]` hold QuestDB `UUID` `[lo, hi]`.
/// - `Signed256 (6)`: `min_words[0..4]` / `max_words[0..4]` hold QuestDB `DECIMAL256` `[hh..ll]`.
/// - `TextPrefix (7)`: `min_prefix[..min_len]` and `max_prefix[..max_len]` hold canonical UTF-8
///   prefix bytes; `flags` bit 0 = `min_truncated`, bit 1 = `max_truncated`.
#[repr(C)]
#[derive(Copy, Clone, Debug)]
pub struct RfMinMaxDesc {
    pub kind: i32,
    pub has_null: i32,
    pub flags: i32,
    pub min_len: i32,
    pub max_len: i32,
    pub _pad: i32,
    pub min_words: [u64; 4],
    pub max_words: [u64; 4],
    pub min_prefix: [u8; MAX_TEXT_PREFIX],
    pub max_prefix: [u8; MAX_TEXT_PREFIX],
}

impl Default for RfMinMaxDesc {
    fn default() -> Self {
        Self {
            kind: MinMaxKind::None as i32,
            has_null: 0,
            flags: 0,
            min_len: 0,
            max_len: 0,
            _pad: 0,
            min_words: [0; 4],
            max_words: [0; 4],
            min_prefix: [0; MAX_TEXT_PREFIX],
            max_prefix: [0; MAX_TEXT_PREFIX],
        }
    }
}

assert_layout!(
    RfMinMaxDesc,
    216,
    kind = 0,
    has_null = 4,
    flags = 8,
    min_len = 12,
    max_len = 16,
    _pad = 20,
    min_words = 24,
    max_words = 56,
    min_prefix = 88,
    max_prefix = 152
);

/// Zero-copy view of published [`ExactValues`](super::minmax::ExactValues) written by
/// [`qdb_rf_exact_values`]. Valid while the filter remains published (until `renew` or `free`).
#[repr(C)]
#[derive(Copy, Clone, Debug)]
pub struct RfExactValuesDesc {
    pub count: i32,
    pub value_width: i32,
    pub data: *const u8,
    pub data_len: i64,
    pub offsets: *const u32,
    pub offsets_len: i64,
}

impl Default for RfExactValuesDesc {
    fn default() -> Self {
        Self {
            count: 0,
            value_width: 0,
            data: null(),
            data_len: 0,
            offsets: null(),
            offsets_len: 0,
        }
    }
}

assert_layout!(
    RfExactValuesDesc,
    40,
    count = 0,
    value_width = 4,
    data = 8,
    data_len = 16,
    offsets = 24,
    offsets_len = 32
);

/// Creates a new [`RuntimeFilter`] wrapped in a shared handle (`*mut Shared<RuntimeFilter>`).
#[no_mangle]
pub extern "C" fn qdb_rf_create(
    keys: *const RfKeyDesc,
    key_count: i32,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes a live allocator and `key_count` readable `RfKeyDesc`s.
    let run = || unsafe {
        let count = non_negative(key_count as i64, "key count")? as i64;
        if count == 0 {
            return Err(KernelError::invalid(
                "runtime filter requires at least one key",
            ));
        }
        let descs = values_at(keys, count, "key")?;
        make(allocator, allocator, |_, alloc| {
            let mut key_specs = AcVec::with_capacity_in(descs.len(), alloc.clone())?;
            for d in descs {
                key_specs.push(RuntimeFilterKeySpec {
                    ty: SqlType::of(d.ty),
                    is_null_equal: d.is_null_equal != 0,
                })?;
            }
            let spec = RuntimeFilterSpec::new(&key_specs, alloc)?;
            shared(RuntimeFilter::new(spec, alloc), alloc)
        })
    };
    call(CONTEXT, run)
}

/// Frees a [`RuntimeFilter`] handle created by [`qdb_rf_create`].
#[no_mangle]
pub extern "C" fn qdb_rf_free(rf: *mut Shared<RuntimeFilter>) {
    // SAFETY: Java frees each handle once after all readers finish.
    unsafe { free_handle(rf) }
}

/// Resets a [`RuntimeFilter`] to `Unbuilt` for pooled cursor / `toTop()` reuse, releasing buffers
/// according to `excess`.
#[no_mangle]
pub extern "C" fn qdb_rf_renew(rf: *mut Shared<RuntimeFilter>, excess: i64) -> i64 {
    // SAFETY: no probe drivers read `rf` while renewing between executions.
    let run = || unsafe {
        let rf = live_mut(rf, "runtime filter")?;
        rf.value.renew_in_place(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Returns the current [`FilterState`] integer code (`0=Unbuilt, 1=Empty, 2=Ready, 3=MinMaxOnly,
/// 4=Bypassed`).
#[no_mangle]
pub extern "C" fn qdb_rf_state(rf: *const Shared<RuntimeFilter>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live handle.
        let rf = unsafe { live(rf, "runtime filter")? };
        Ok(rf.value.state() as i32)
    })
}

/// Writes statistics of `rf` into `out`.
#[no_mangle]
pub extern "C" fn qdb_rf_stats(rf: *const Shared<RuntimeFilter>, out: *mut RfStatsDesc) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes live `rf` and writable `out`.
        let (rf, out) = unsafe { (live(rf, "runtime filter")?, live_mut(out, "stats")?) };
        let s = rf.value.stats();
        *out = RfStatsDesc {
            state: s.state,
            has_null: s.has_null,
            has_minmax: s.has_minmax,
            exact_value_count: s.exact_value_count,
            build_rows: s.build_rows as i64,
            distinct_keys: s.distinct_keys as i64,
            bloom_bytes: s.bloom_bytes as i64,
            bitset_bytes: s.bitset_bytes as i64,
            has_non_null: s.has_non_null,
            bypass_reason: s.bypass_reason,
        };
        Ok(())
    })
}

/// Writes the published typed Min/Max bounds of `rf` into `out`. Returns `1` if bounds are
/// present (`out.kind != 0`), else `0`.
#[no_mangle]
pub extern "C" fn qdb_rf_minmax(rf: *const Shared<RuntimeFilter>, out: *mut RfMinMaxDesc) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes live `rf` and writable `out`.
        let (rf, out) = unsafe { (live(rf, "runtime filter")?, live_mut(out, "minmax")?) };
        *out = RfMinMaxDesc::default();
        let Some((has_null, mm)) = rf.value.minmax() else {
            return Ok(0i32);
        };
        out.has_null = has_null as i32;
        out.kind = mm.kind() as i32;
        match mm {
            MinMax::None => return Ok(0i32),
            MinMax::Signed64 { min, max } => {
                out.min_words[0] = *min as u64;
                out.max_words[0] = *max as u64;
            }
            MinMax::Unsigned32 { min, max } => {
                out.min_words[0] = *min as u64;
                out.max_words[0] = *max as u64;
            }
            MinMax::Float64 { min, max, has_finite, has_neg_inf, has_pos_inf } => {
                out.min_words[0] = min.to_bits();
                out.max_words[0] = max.to_bits();
                out.flags = (*has_finite as i32)
                    | ((*has_neg_inf as i32) << 1)
                    | ((*has_pos_inf as i32) << 2);
            }
            MinMax::Signed128 { min, max } => {
                let lo = i128_to_decimal128(*min);
                let hi = i128_to_decimal128(*max);
                out.min_words[0] = lo[0];
                out.min_words[1] = lo[1];
                out.max_words[0] = hi[0];
                out.max_words[1] = hi[1];
            }
            MinMax::Unsigned128 { min_hi, min_lo, max_hi, max_lo } => {
                out.min_words[0] = *min_lo;
                out.min_words[1] = *min_hi;
                out.max_words[0] = *max_lo;
                out.max_words[1] = *max_hi;
            }
            MinMax::Signed256 { min, max } => {
                out.min_words = *min;
                out.max_words = *max;
            }
            MinMax::TextPrefix {
                min,
                min_len,
                min_truncated,
                max,
                max_len,
                max_truncated,
            } => {
                out.min_len = *min_len as i32;
                out.max_len = *max_len as i32;
                out.flags = (*min_truncated as i32) | ((*max_truncated as i32) << 1);
                out.min_prefix = *min;
                out.max_prefix = *max;
            }
        }
        Ok(1i32)
    })
}

/// Writes a zero-copy descriptor of published exact distinct values (`<= 64`) into `out`.
/// Returns `exact_value_count` (`0` when unavailable or overflowed).
#[no_mangle]
pub extern "C" fn qdb_rf_exact_values(
    rf: *const Shared<RuntimeFilter>,
    out: *mut RfExactValuesDesc,
) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes live `rf` and writable `out`.
        let (rf, out) = unsafe { (live(rf, "runtime filter")?, live_mut(out, "exact values")?) };
        *out = RfExactValuesDesc::default();
        let Some(exact) = rf.value.exact_values() else {
            return Ok(0i32);
        };
        let count = exact.count() as i32;
        out.count = count;
        out.value_width = exact.value_width() as i32;
        out.data = exact.data().as_ptr();
        out.data_len = exact.data().len() as i64;
        if exact.value_width() == 0 {
            out.offsets = exact.offsets().as_ptr();
            out.offsets_len = exact.offsets().len() as i64;
        }
        Ok(count)
    })
}

/// Stores probe-side row bound and build-side hints on an `Unbuilt` filter before `JoinBuild`
/// runs `Step::RuntimeFilters`.
#[no_mangle]
pub extern "C" fn qdb_rf_set_build_hints(
    rf: *const Shared<RuntimeFilter>,
    probe_row_bound: i64,
    flags: i32,
) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live handle.
        let rf = unsafe { live(rf, "runtime filter")? };
        rf.value.set_build_hints(probe_row_bound, flags);
        Ok(())
    })
}

/// Marks `rf` as [`FilterState::Bypassed`] (pass-all).
#[no_mangle]
pub extern "C" fn qdb_rf_set_bypassed(rf: *const Shared<RuntimeFilter>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live handle.
        let rf = unsafe { live(rf, "runtime filter")? };
        rf.value.set_bypassed();
        Ok(())
    })
}

/// Marks an `Unbuilt` filter as [`FilterState::Empty`] (0 build rows -> instant 0-row
/// short-circuit). Returns an error if already built.
#[no_mangle]
pub extern "C" fn qdb_rf_set_empty(rf: *const Shared<RuntimeFilter>) -> i64 {
    call(CONTEXT, || {
        // SAFETY: Java passes a live handle.
        let rf = unsafe { live(rf, "runtime filter")? };
        rf.value.set_empty()
    })
}

/// Creates a reusable per-driver [`ProbeScratch`].
#[no_mangle]
pub extern "C" fn qdb_rf_create_probe_scratch(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes a live allocator that outlives the scratch.
    let run = || unsafe {
        make(allocator, allocator, |_, alloc| {
            Ok(ProbeScratch::new(alloc))
        })
    };
    call(CONTEXT, run)
}

/// Renews a per-driver [`ProbeScratch`], freeing up to `excess` bytes.
#[no_mangle]
pub extern "C" fn qdb_rf_renew_probe_scratch(scratch: *mut Held<ProbeScratch>, excess: i64) -> i64 {
    // SAFETY: thread owns `scratch` exclusively.
    let run = || unsafe {
        let scratch = &mut live_mut(scratch, "probe scratch")?.value;
        scratch.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Frees a [`ProbeScratch`] created by [`qdb_rf_create_probe_scratch`].
#[no_mangle]
pub extern "C" fn qdb_rf_destroy_probe_scratch(scratch: *mut Held<ProbeScratch>) {
    // SAFETY: Java destroys each handle once.
    unsafe { free_handle(scratch) }
}

/// Probes a batch of `rows` rows described by `columns` against `rf`, writing passing row indices
/// into `out_selection` and returning the passing count.
///
/// Pass `input_selection_count == -1` to probe all `0..rows`; pass `>= 0` with a readable
/// `input_selection` array to probe only those rows (chaining multiple filters).
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "C" fn qdb_rf_probe(
    rf: *const Shared<RuntimeFilter>,
    columns: *const ColumnDesc,
    column_count: i32,
    key_columns: *const u32,
    key_count: i32,
    rows: i32,
    input_selection: *const u32,
    input_selection_count: i32,
    out_selection: *mut u32,
    out_capacity: i32,
    scratch: *mut Held<ProbeScratch>,
) -> i64 {
    // SAFETY: Java passes live handles, readable descriptors, and a writable output buffer.
    let run = || unsafe {
        let rf = &live(rf, "runtime filter")?.value;
        let columns = values_at(columns, column_count as i64, "column")?;
        let key_columns = values_at(key_columns, key_count as i64, "key column")?;
        let rows = size(rows as i64, "row count")?;
        let out_cap = size(out_capacity as i64, "output selection capacity")?;
        if input_selection_count > 0 && out_cap > 0 {
            let in_bytes = (input_selection_count as usize)
                .checked_mul(size_of::<u32>())
                .ok_or_else(|| KernelError::invalid("input selection byte size overflows"))?;
            let out_bytes = out_cap
                .checked_mul(size_of::<u32>())
                .ok_or_else(|| KernelError::invalid("output selection byte size overflows"))?;
            let in_start = input_selection as usize;
            let out_start = out_selection as usize;
            let in_end = in_start
                .checked_add(in_bytes)
                .ok_or_else(|| KernelError::invalid("input selection address overflows"))?;
            let out_end = out_start
                .checked_add(out_bytes)
                .ok_or_else(|| KernelError::invalid("output selection address overflows"))?;
            if in_start < out_end && out_start < in_end {
                return Err(KernelError::invalid(
                    "input_selection and out_selection buffers must not overlap",
                ));
            }
        }
        let input_sel = if input_selection_count < 0 {
            if input_selection_count != -1 {
                return Err(KernelError::invalid(format!(
                    "invalid input selection count {input_selection_count}"
                )));
            }
            None
        } else {
            Some(values_at(
                input_selection,
                input_selection_count as i64,
                "input selection",
            )?)
        };
        let out_sel = slice_at_mut(out_selection, out_cap, "output selection")?;
        let scratch = &mut live_mut(scratch, "probe scratch")?.value;
        rf.probe_batch(columns, key_columns, rows, input_sel, out_sel, scratch)
    };
    call(CONTEXT, run)
}

/// Attaches `rf` to a hash join [`EitherBuild`] so `JoinBuild::Merge` populates and publishes it
/// automatically from the build side's key columns at `key_indices` (0-based indices into the
/// join's key list).
#[no_mangle]
pub extern "C" fn qdb_rf_attach_to_join(
    build: *const Held<EitherBuild>,
    rf: *const Shared<RuntimeFilter>,
    key_indices: *const i32,
    key_count: i32,
) -> i64 {
    // SAFETY: Java passes live `build` and `rf` handles and `key_count` readable key indices.
    let run = || unsafe {
        let build = &live(build, "build")?.value;
        let rf = live(rf, "runtime filter")?;
        let raw_indices = values_at(key_indices, key_count as i64, "key index")?;
        if raw_indices.is_empty() {
            return Err(KernelError::invalid(
                "attaching a runtime filter requires at least one key index",
            ));
        }
        let mut indices = AcVec::with_capacity_in(raw_indices.len(), rf.value.allocator().clone())?;
        for &idx in raw_indices {
            indices.push(non_negative(idx as i64, "key index")? as usize)?;
        }
        build.attach_runtime_filter(Arc::clone(&rf.value), &indices)
    };
    call(CONTEXT, run)
}

/// Helper used by `pipeline::ffi::StepDesc` to inspect a [`Shared<RuntimeFilter>`] pointer.
#[inline(always)]
pub(crate) unsafe fn live_filter<'a>(
    ptr: *const Shared<RuntimeFilter>,
) -> KernelResult<&'a RuntimeFilter> {
    // SAFETY: forwarded to caller.
    Ok(&unsafe { live(ptr, "runtime filter")? }.value)
}
