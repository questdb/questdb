/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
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

#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct RfKeyDesc {
    pub ty: i32,
    pub is_null_equal: i32,
}
assert_layout!(RfKeyDesc, 8, ty = 0, is_null_equal = 4);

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

#[no_mangle]
pub extern "C" fn qdb_rf_create(
    keys: *const RfKeyDesc,
    key_count: i32,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes a live allocator and `key_count` readable `RfKeyDesc`s.
    call(CONTEXT, || unsafe {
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
            shared(
                RuntimeFilter::new(RuntimeFilterSpec::new(&key_specs, alloc)?, alloc),
                alloc,
            )
        })
    })
}

#[no_mangle]
pub extern "C" fn qdb_rf_free(rf: *mut Shared<RuntimeFilter>) {
    // SAFETY: Java frees each handle once after all readers finish.
    unsafe { free_handle(rf) }
}

#[no_mangle]
pub extern "C" fn qdb_rf_renew(rf: *mut Shared<RuntimeFilter>, excess: i64) -> i64 {
    // SAFETY: no probe drivers read `rf` while renewing between executions.
    call(CONTEXT, || unsafe {
        live_mut(rf, "runtime filter")?
            .value
            .renew_in_place(&mut excess_of(excess)?);
        Ok(())
    })
}

#[no_mangle]
pub extern "C" fn qdb_rf_state(rf: *const Shared<RuntimeFilter>) -> i64 {
    // SAFETY: Java passes a live handle.
    read(CONTEXT, || {
        Ok(unsafe { live(rf, "runtime filter")? }.value.state() as i32)
    })
}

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

#[no_mangle]
pub extern "C" fn qdb_rf_minmax(rf: *const Shared<RuntimeFilter>, out: *mut RfMinMaxDesc) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes live `rf` and writable `out`.
        let (rf, out) = unsafe { (live(rf, "runtime filter")?, live_mut(out, "minmax")?) };
        *out = RfMinMaxDesc::default();
        let Some((has_null, mm)) = rf.value.minmax() else {
            return Ok(0i32);
        };
        (out.has_null, out.kind) = (has_null as i32, mm.kind() as i32);
        match mm {
            MinMax::None => return Ok(0i32),
            MinMax::Signed64 { min, max } => {
                (out.min_words[0], out.max_words[0]) = (*min as u64, *max as u64)
            }
            MinMax::Unsigned32 { min, max } => {
                (out.min_words[0], out.max_words[0]) = (*min as u64, *max as u64)
            }
            MinMax::Float64 { min, max, has_finite, has_neg_inf, has_pos_inf } => {
                (out.min_words[0], out.max_words[0]) = (min.to_bits(), max.to_bits());
                out.flags = (*has_finite as i32)
                    | ((*has_neg_inf as i32) << 1)
                    | ((*has_pos_inf as i32) << 2);
            }
            MinMax::Signed128 { min, max } => {
                let (lo, hi) = (i128_to_decimal128(*min), i128_to_decimal128(*max));
                (
                    out.min_words[0],
                    out.min_words[1],
                    out.max_words[0],
                    out.max_words[1],
                ) = (lo[0], lo[1], hi[0], hi[1]);
            }
            MinMax::Unsigned128 { min_hi, min_lo, max_hi, max_lo } => {
                (
                    out.min_words[0],
                    out.min_words[1],
                    out.max_words[0],
                    out.max_words[1],
                ) = (*min_lo, *min_hi, *max_lo, *max_hi);
            }
            MinMax::Signed256 { min, max } => (out.min_words, out.max_words) = (*min, *max),
            MinMax::TextPrefix {
                min,
                min_len,
                min_truncated,
                max,
                max_len,
                max_truncated,
            } => {
                (out.min_len, out.max_len) = (*min_len as i32, *max_len as i32);
                out.flags = (*min_truncated as i32) | ((*max_truncated as i32) << 1);
                (out.min_prefix, out.max_prefix) = (*min, *max);
            }
        }
        Ok(1i32)
    })
}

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
        (out.count, out.value_width, out.data, out.data_len) = (
            count,
            exact.value_width() as i32,
            exact.data().as_ptr(),
            exact.data().len() as i64,
        );
        if exact.value_width() == 0 {
            (out.offsets, out.offsets_len) =
                (exact.offsets().as_ptr(), exact.offsets().len() as i64);
        }
        Ok(count)
    })
}

#[no_mangle]
pub extern "C" fn qdb_rf_set_build_hints(
    rf: *const Shared<RuntimeFilter>,
    probe_row_bound: i64,
    flags: i32,
) -> i64 {
    // SAFETY: Java passes a live handle.
    read(CONTEXT, || {
        unsafe { live(rf, "runtime filter")? }
            .value
            .set_build_hints(probe_row_bound, flags);
        Ok(())
    })
}

#[no_mangle]
pub extern "C" fn qdb_rf_set_bypassed(rf: *const Shared<RuntimeFilter>) -> i64 {
    // SAFETY: Java passes a live handle.
    read(CONTEXT, || {
        unsafe { live(rf, "runtime filter")? }.value.set_bypassed();
        Ok(())
    })
}

#[no_mangle]
pub extern "C" fn qdb_rf_set_empty(rf: *const Shared<RuntimeFilter>) -> i64 {
    // SAFETY: Java passes a live handle.
    call(CONTEXT, || {
        unsafe { live(rf, "runtime filter")? }.value.set_empty()
    })
}

#[no_mangle]
pub extern "C" fn qdb_rf_create_probe_scratch(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes a live allocator that outlives the scratch.
    call(CONTEXT, || unsafe {
        make(allocator, allocator, |_, alloc| {
            Ok(ProbeScratch::new(alloc))
        })
    })
}

#[no_mangle]
pub extern "C" fn qdb_rf_renew_probe_scratch(scratch: *mut Held<ProbeScratch>, excess: i64) -> i64 {
    // SAFETY: thread owns `scratch` exclusively.
    call(CONTEXT, || unsafe {
        live_mut(scratch, "probe scratch")?
            .value
            .renew(&mut excess_of(excess)?);
        Ok(())
    })
}

#[no_mangle]
pub extern "C" fn qdb_rf_destroy_probe_scratch(scratch: *mut Held<ProbeScratch>) {
    // SAFETY: Java destroys each handle once.
    unsafe { free_handle(scratch) }
}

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
    call(CONTEXT, || unsafe {
        let rf = &live(rf, "runtime filter")?.value;
        let columns = values_at(columns, column_count as i64, "column")?;
        let key_columns = values_at(key_columns, key_count as i64, "key column")?;
        let rows = size(rows as i64, "row count")?;
        let out_cap = size(out_capacity as i64, "output selection capacity")?;
        if input_selection_count > 0 && out_cap > 0 {
            let range = |ptr: usize, count: usize, what: &str| -> KernelResult<(usize, usize)> {
                let bytes = count
                    .checked_mul(size_of::<u32>())
                    .ok_or_else(|| KernelError::invalid(format!("{what} size overflows")))?;
                let end = ptr
                    .checked_add(bytes)
                    .ok_or_else(|| KernelError::invalid(format!("{what} address overflows")))?;
                Ok((ptr, end))
            };
            let (in_s, in_e) = range(
                input_selection as usize,
                input_selection_count as usize,
                "input selection",
            )?;
            let (out_s, out_e) = range(out_selection as usize, out_cap, "output selection")?;
            if in_s < out_e && out_s < in_e {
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
    })
}

#[no_mangle]
pub extern "C" fn qdb_rf_attach_to_join(
    build: *const Held<EitherBuild>,
    rf: *const Shared<RuntimeFilter>,
    key_indices: *const i32,
    key_count: i32,
) -> i64 {
    // SAFETY: Java passes live `build` and `rf` handles and `key_count` readable key indices.
    call(CONTEXT, || unsafe {
        let (build, rf) = (&live(build, "build")?.value, live(rf, "runtime filter")?);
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
    })
}

#[inline(always)]
pub(crate) unsafe fn live_filter<'a>(
    ptr: *const Shared<RuntimeFilter>,
) -> KernelResult<&'a RuntimeFilter> {
    // SAFETY: forwarded to caller.
    Ok(&unsafe { live(ptr, "runtime filter")? }.value)
}
