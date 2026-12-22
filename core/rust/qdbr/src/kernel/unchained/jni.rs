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

//! JNI entry points of the kernels.
//!
//! # `io.questdb.griffin.batch.kernel.NativeKeySet`
//!
//! The SEMI/ANTI join key set ([`KeySet`]) in its three contents: KEYSET
//! (the distinct keys, for a join without residual), KEYROWS (every build
//! row's key and an opaque 8-byte row reference, for a general residual
//! that Java evaluates) and SUMMARY (per distinct key, a summary of one
//! value column, for a residual `build_value OP probe_value`). The Javadoc
//! of `NativeKeySet` is the contract of every call, and its constants are
//! those of [`ProbeMode`], [`CompareOp`], [`KeyKind`] and
//! [`Representation`](crate::kernel::unchained::Representation). Every
//! address is a `long`; a batch of keys, row references or values is a
//! [`KeyBatch`].
//!
//! A set chooses DENSE only for KEY_KIND_INTEGER, from its exact build
//! rows, and only when DENSE takes no more memory than UNCHAINED: KEYSET a
//! bitmap over the key range, KEYROWS one row range per key of the range
//! over one reference array, SUMMARY one summary per key of the range.
//! NULL keys (the type's smallest value) are ordinary keys in every
//! content: a NULL probe key matches NULL build keys.
//!
//! A failed call throws `CairoException` (out-of-memory flagged when the
//! allocator refused) and returns 0. `create` fails on an unknown key kind
//! or an integer kind of another width than 1, 2, 4 or 8, and
//! `createSummary` also on an unknown operator or value width. A call meant
//! for another content (`collect` on a KEYROWS lane, `probe` on a SUMMARY
//! set, ...) fails. `finalizePartition`
//! fails when its lanes hold other rows than those of the first
//! `finalizePartition` call of an integer set. Lifecycle, all scheduling by
//! Java:
//!
//! 1. `create`; then `createLane` once per build driver.
//! 2. Each driver calls `collect` (KEYSET) or `collectPayload` (KEYROWS,
//!    SUMMARY) on its own lane, any number of times.
//! 3. After all drivers finished (Java's barrier), call `finalizePartition`
//!    once for each partition `0 .. partitionCount() - 1`, concurrently on
//!    distinct partitions, each with the same lane list. Lanes must not be
//!    collected into or destroyed until every finalize returned.
//! 4. `destroyLane` every lane.
//! 5. `probe`, `probeRows` or `probeSummary` from any number of threads at
//!    once, each probe with its own cursor, done bitmap and outputs.
//! 6. `destroy` after the last probe returned.
//!
//! Java passes every argument by value or by native address, but for the
//! `MemoryTracker` of the allocator, see [`with_tracker`]; Rust keeps no
//! reference to a key batch or output buffer past the call.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::QdbAllocator;
use crate::kernel::boundary::{
    check_aligned, free_handle, into_handle, live, live_mut, non_negative, or_throw, slice_at,
    slice_at_mut, with_tracker, Calls, Handle,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::keys::{KeyBatch, Keys};
use crate::kernel::simd::Isa;
use crate::kernel::unchained::{
    self, CompareOp, Content, KeyKind, KeySet, KeyShape, Lane, ProbeMode, RowCursor, SummarySpec,
};
use jni::objects::{JClass, JObject};
use jni::sys::{jboolean, jint, jlong};
use jni::JNIEnv;
use std::mem::size_of;
use std::slice;

const KEY_SET_CONTEXT: &str = "join key set";

impl Handle for KeySet {
    fn allocator(&self) -> &QdbAllocator {
        &self.allocator
    }
}

impl Handle for Lane {
    fn allocator(&self) -> &QdbAllocator {
        &self.allocator
    }
}

/// What a SUMMARY set keeps: see [`SummarySpec::new`].
fn summary_content(op: jint, value_width: jint, value_has_null: jboolean) -> KernelResult<Content> {
    let op = CompareOp::from_i32(op)?;
    let value_width = non_negative(value_width as i64, "value width")? as u32;
    SummarySpec::new(op, value_width, value_has_null != 0).map(Content::Summary)
}

/// # Safety
/// `allocator` is null or a live `QdbAllocator` that outlives the set.
unsafe fn create(
    allocator: *const QdbAllocator,
    content: Content,
    key_width: jint,
    key_kind: jint,
    estimated_rows: jlong,
    lane_count: jint,
) -> KernelResult<*mut KeySet> {
    // SAFETY: forwarded to the caller.
    let allocator = unsafe { live(allocator, "allocator") }?.clone();
    into_handle(KeySet::new(
        allocator,
        content,
        non_negative(key_width as i64, "key width")? as u32,
        KeyKind::from_i32(key_kind)?,
        non_negative(estimated_rows, "estimated keys")?,
        non_negative(lane_count as i64, "lane count")? as u32,
        Isa::detect(),
    )?)
}

/// # Safety
/// `set` is null or came from `create` and is alive.
unsafe fn create_lane(set: *const KeySet) -> KernelResult<*mut Lane> {
    // SAFETY: forwarded to the caller.
    into_handle(unsafe { live(set, "key set") }?.new_lane()?)
}

/// # Safety
/// `lane` is null or came from `create_lane`, used by this thread only.
/// `batch` is null or a descriptor meeting [`Keys::from_raw`]'s contract.
unsafe fn collect(lane: *mut Lane, batch: *const KeyBatch) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let lane = unsafe { live_mut(lane, "lane") }?;
    // SAFETY: forwarded to the caller.
    let keys = unsafe { Keys::from_raw(live(batch, "key batch")?) }?;
    lane.collect(&keys)
}

/// # Safety
/// As for [`collect`]; `payload` is null or a descriptor meeting
/// [`Keys::from_raw`]'s contract.
unsafe fn collect_payload(
    lane: *mut Lane,
    batch: *const KeyBatch,
    payload: *const KeyBatch,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let lane = unsafe { live_mut(lane, "lane") }?;
    // SAFETY: forwarded to the caller.
    let keys = unsafe { Keys::from_raw(live(batch, "key batch")?) }?;
    // SAFETY: forwarded to the caller.
    let payload = unsafe { Keys::from_raw(live(payload, "payload batch")?) }?;
    lane.collect_payload(&keys, &payload)
}

/// # Safety
/// `set` is null or came from `create` and is alive. `lanes` is null or
/// holds `lane_count` addresses, each null or of a live lane from
/// `create_lane` that nothing mutates during the call.
unsafe fn finalize_partition(
    set: *const KeySet,
    partition: jint,
    lanes: *const *const Lane,
    lane_count: jint,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let set = unsafe { live(set, "key set") }?;
    let partition = non_negative(partition as i64, "partition")? as usize;
    let lane_count = non_negative(lane_count as i64, "lane count")? as usize;
    // SAFETY: forwarded to the caller.
    let addresses = unsafe { slice_at(lanes, lane_count, "lanes") }?;
    if addresses.iter().any(|lane| lane.is_null()) {
        return Err(KernelError::invalid("lane pointer is null"));
    }
    // SAFETY: every address is non-null and points at a live lane (caller);
    // `&Lane` and `*const Lane` share their layout.
    let lanes = unsafe { slice::from_raw_parts(addresses.as_ptr() as *const &Lane, lane_count) };
    set.finalize_partition(partition, lanes)
}

/// # Safety
/// `set` is null or came from `create` and is alive. `batch` is null or a
/// descriptor meeting [`Keys::from_raw`]'s contract. `out` is null or has
/// room for `batch.count` ints that this call alone uses and that do not
/// overlap the batch's memory.
unsafe fn probe(
    set: *const KeySet,
    batch: *const KeyBatch,
    mode: jint,
    out: *mut i32,
) -> KernelResult<jint> {
    // SAFETY: forwarded to the caller.
    let set = unsafe { live(set, "key set") }?;
    let mode = ProbeMode::from_i32(mode)?;
    // SAFETY: forwarded to the caller.
    let keys = unsafe { Keys::from_raw(live(batch, "key batch")?) }?;
    // SAFETY: forwarded to the caller.
    let out = unsafe { slice_at_mut(out, keys.count(), "probe output") }?;
    // At most `count` <= i32::MAX rows, so the cast is exact.
    set.probe(&keys, mode, out).map(|rows| rows as jint)
}

/// # Safety
/// As for [`probe`]; `values` is null or a descriptor meeting
/// [`Keys::from_raw`]'s contract.
unsafe fn probe_summary(
    set: *const KeySet,
    batch: *const KeyBatch,
    values: *const KeyBatch,
    mode: jint,
    out: *mut i32,
) -> KernelResult<jint> {
    // SAFETY: forwarded to the caller.
    let set = unsafe { live(set, "key set") }?;
    let mode = ProbeMode::from_i32(mode)?;
    // SAFETY: forwarded to the caller.
    let keys = unsafe { Keys::from_raw(live(batch, "key batch")?) }?;
    // SAFETY: forwarded to the caller.
    let values = unsafe { Keys::from_raw(live(values, "value batch")?) }?;
    // SAFETY: forwarded to the caller.
    let out = unsafe { slice_at_mut(out, keys.count(), "probe output") }?;
    // At most `count` <= i32::MAX rows, so the cast is exact.
    set.probe_summary(&keys, &values, mode, out)
        .map(|rows| rows as jint)
}

/// # Safety
/// `set` is null or came from `create_rows` and is alive. `batch` is null
/// or a descriptor meeting [`Keys::from_raw`]'s contract. `cursor` is null
/// or a [`RowCursor`] that this call alone uses. `done` is null or holds
/// `batch.count.div_ceil(64)` words that nothing writes during the call.
/// `out_rows` and `out_refs` are null or have room for `capacity` entries
/// that this call alone uses. No two of them overlap, nor overlap the
/// batch's memory.
#[allow(clippy::too_many_arguments)]
unsafe fn probe_rows(
    set: *const KeySet,
    batch: *const KeyBatch,
    cursor: *mut RowCursor,
    done: *const u64,
    out_rows: *mut i32,
    out_refs: *mut u64,
    capacity: jint,
) -> KernelResult<jint> {
    // SAFETY: forwarded to the caller.
    let set = unsafe { live(set, "key set") }?;
    // SAFETY: forwarded to the caller.
    let keys = unsafe { Keys::from_raw(live(batch, "key batch")?) }?;
    check_aligned(cursor, "probe cursor")?;
    // SAFETY: a live cursor that this call alone uses (caller), aligned
    // (checked).
    let cursor = unsafe { live_mut(cursor, "probe cursor") }?;
    let done = if done.is_null() {
        None
    } else {
        // SAFETY: `count.div_ceil(64)` words at `done` (caller).
        Some(unsafe { slice_at(done, keys.count().div_ceil(64), "done bitmap") }?)
    };
    let capacity = non_negative(capacity as i64, "probe capacity")? as usize;
    // SAFETY: forwarded to the caller.
    let out_rows = unsafe { slice_at_mut(out_rows, capacity, "probe rows") }?;
    // SAFETY: forwarded to the caller.
    let out_refs = unsafe { slice_at_mut(out_refs, capacity, "probe references") }?;
    // At most `capacity` <= i32::MAX pairs, so the cast is exact.
    set.probe_rows(&keys, cursor, done, out_rows, out_refs)
        .map(|pairs| pairs as jint)
}

/// See [`unchained::max_build_bytes`].
fn max_build_bytes(
    content: jint,
    key_width: jint,
    rows: jlong,
    lane_count: jint,
) -> KernelResult<jlong> {
    let content = match content {
        0 => Content::Keys,
        1 => Content::Rows,
        // a summary takes the same bytes for every comparison and value
        2 => Content::Summary(SummarySpec::new(CompareOp::Ne, 8, true)?),
        _ => {
            return Err(KernelError::invalid(format!(
                "invalid key set content [content={content}]"
            )))
        }
    };
    let KeyShape::Fixed(width) =
        KeyShape::from_width(non_negative(key_width as i64, "key width")? as u32)?
    else {
        return Err(KernelError::invalid(
            "variable-width keys have no fixed size",
        ));
    };
    let rows = non_negative(rows, "row count")?;
    let lanes = non_negative(lane_count as i64, "lane count")? as u32;
    Ok(unchained::max_build_bytes(content, width, rows, lanes).min(i64::MAX as u64) as jlong)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_create<'o>(
    mut env: JNIEnv<'o>,
    _class: JClass<'o>,
    allocator: *const QdbAllocator,
    key_width: jint,
    key_kind: jint,
    estimated_keys: jlong,
    lane_count: jint,
    tracker: JObject<'o>,
) -> *mut KeySet {
    // SAFETY: Java passes the address of a QdbAllocator that outlives the set.
    let result = with_tracker(&Calls::new(&mut env), tracker, || unsafe {
        create(
            allocator,
            Content::Keys,
            key_width,
            key_kind,
            estimated_keys,
            lane_count,
        )
    });
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_createRows<'o>(
    mut env: JNIEnv<'o>,
    _class: JClass<'o>,
    allocator: *const QdbAllocator,
    key_width: jint,
    key_kind: jint,
    estimated_rows: jlong,
    lane_count: jint,
    tracker: JObject<'o>,
) -> *mut KeySet {
    // SAFETY: Java passes the address of a QdbAllocator that outlives the set.
    let result = with_tracker(&Calls::new(&mut env), tracker, || unsafe {
        create(
            allocator,
            Content::Rows,
            key_width,
            key_kind,
            estimated_rows,
            lane_count,
        )
    });
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[allow(clippy::too_many_arguments)]
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_createSummary<'o>(
    mut env: JNIEnv<'o>,
    _class: JClass<'o>,
    allocator: *const QdbAllocator,
    key_width: jint,
    key_kind: jint,
    estimated_keys: jlong,
    lane_count: jint,
    op: jint,
    value_width: jint,
    value_has_null: jboolean,
    tracker: JObject<'o>,
) -> *mut KeySet {
    // SAFETY: Java passes the address of a QdbAllocator that outlives the set.
    let result = summary_content(op, value_width, value_has_null).and_then(|content| {
        with_tracker(&Calls::new(&mut env), tracker, || unsafe {
            create(
                allocator,
                content,
                key_width,
                key_kind,
                estimated_keys,
                lane_count,
            )
        })
    });
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_destroy(
    _env: JNIEnv,
    _class: JClass,
    set: *mut KeySet,
) {
    // SAFETY: Java destroys a set once, after every other call on it returned.
    unsafe { free_handle(set) }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_createLane<'o>(
    mut env: JNIEnv<'o>,
    _class: JClass<'o>,
    set: *const KeySet,
    tracker: JObject<'o>,
) -> *mut Lane {
    // SAFETY: Java passes a live set.
    let result = with_tracker(&Calls::new(&mut env), tracker, || unsafe {
        create_lane(set)
    });
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_destroyLane(
    _env: JNIEnv,
    _class: JClass,
    lane: *mut Lane,
) {
    // SAFETY: Java destroys a lane once, after every collect and finalize
    // that used it returned.
    unsafe { free_handle(lane) }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_collect<'o>(
    mut env: JNIEnv<'o>,
    _class: JClass<'o>,
    lane: *mut Lane,
    batch: *const KeyBatch,
    tracker: JObject<'o>,
) {
    // SAFETY: one Java thread at a time uses a lane, and Java leaves the
    // batch and its buffers alone until the call returns.
    let result = with_tracker(&Calls::new(&mut env), tracker, || unsafe {
        collect(lane, batch)
    });
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_collectPayload<'o>(
    mut env: JNIEnv<'o>,
    _class: JClass<'o>,
    lane: *mut Lane,
    batch: *const KeyBatch,
    payload: *const KeyBatch,
    tracker: JObject<'o>,
) {
    // SAFETY: one Java thread at a time uses a lane, and Java leaves the
    // batches and their buffers alone until the call returns.
    let result = with_tracker(&Calls::new(&mut env), tracker, || unsafe {
        collect_payload(lane, batch, payload)
    });
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_finalizePartition<'o>(
    mut env: JNIEnv<'o>,
    _class: JClass<'o>,
    set: *const KeySet,
    partition: jint,
    lanes: *const *const Lane,
    lane_count: jint,
    tracker: JObject<'o>,
) {
    // SAFETY: Java passes a live set and the addresses of its live lanes,
    // which no thread collects into while finalize runs.
    let result = with_tracker(&Calls::new(&mut env), tracker, || unsafe {
        finalize_partition(set, partition, lanes, lane_count)
    });
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_maxBuildBytes(
    mut env: JNIEnv,
    _class: JClass,
    content: jint,
    key_width: jint,
    rows: jlong,
    lane_count: jint,
) -> jlong {
    let result = max_build_bytes(content, key_width, rows, lane_count);
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_partitionCount(
    mut env: JNIEnv,
    _class: JClass,
    set: *const KeySet,
) -> jint {
    // SAFETY: Java passes a live set.
    let result = unsafe { live(set, "key set") }.map(|set| set.partition_count() as jint);
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_probe(
    mut env: JNIEnv,
    _class: JClass,
    set: *const KeySet,
    batch: *const KeyBatch,
    mode: jint,
    out: *mut i32,
) -> jint {
    // SAFETY: Java passes a live set, a filled batch and an output buffer of
    // `count` ints that only this call uses.
    let result = unsafe { probe(set, batch, mode, out) };
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[allow(clippy::too_many_arguments)]
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_probeRows(
    mut env: JNIEnv,
    _class: JClass,
    set: *const KeySet,
    batch: *const KeyBatch,
    cursor: *mut RowCursor,
    done: *const u64,
    out_rows: *mut i32,
    out_refs: *mut u64,
    capacity: jint,
) -> jint {
    // SAFETY: Java passes a live set, a filled batch, and a cursor, done
    // bitmap and outputs that only this call uses.
    let result = unsafe { probe_rows(set, batch, cursor, done, out_rows, out_refs, capacity) };
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_probeSummary(
    mut env: JNIEnv,
    _class: JClass,
    set: *const KeySet,
    batch: *const KeyBatch,
    values: *const KeyBatch,
    mode: jint,
    out: *mut i32,
) -> jint {
    // SAFETY: Java passes a live set, a filled batch and the batch of its
    // values, and an output buffer of `count` ints that only this call uses.
    let result = unsafe { probe_summary(set, batch, values, mode, out) };
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_distinctCount(
    mut env: JNIEnv,
    _class: JClass,
    set: *const KeySet,
) -> jlong {
    // SAFETY: Java passes a live set.
    let result = unsafe { live(set, "key set") }.map(|set| set.distinct_count() as jlong);
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

/// The set's representation as Java's `REPRESENTATION_*` constant.
fn representation_code(set: &KeySet) -> jint {
    set.representation()
        .map_or(-1, |representation| representation as jint)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_representation(
    mut env: JNIEnv,
    _class: JClass,
    set: *const KeySet,
) -> jint {
    // SAFETY: Java passes a live set.
    let result = unsafe { live(set, "key set") }.map(representation_code);
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_memoryUsed(
    mut env: JNIEnv,
    _class: JClass,
    set: *const KeySet,
) -> jlong {
    // SAFETY: Java passes a live set.
    let result = unsafe { live(set, "key set") }.map(|set| set.memory_used() as jlong);
    or_throw(&mut env, KEY_SET_CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_keyBatchSize(
    _env: JNIEnv,
    _class: JClass,
) -> jlong {
    size_of::<KeyBatch>() as jlong
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeKeySet_rowCursorSize(
    _env: JNIEnv,
    _class: JClass,
) -> jlong {
    size_of::<RowCursor>() as jlong
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use std::ptr;

    /// A SUMMARY set, as Java's `createSummary` creates it.
    ///
    /// # Safety
    /// As for [`create`].
    #[allow(clippy::too_many_arguments)]
    unsafe fn create_summary(
        allocator: *const QdbAllocator,
        key_width: jint,
        key_kind: jint,
        estimated_keys: jlong,
        lane_count: jint,
        op: jint,
        value_width: jint,
        value_has_null: jboolean,
    ) -> KernelResult<*mut KeySet> {
        let content = summary_content(op, value_width, value_has_null)?;
        // SAFETY: forwarded to the caller.
        unsafe {
            create(
                allocator,
                content,
                key_width,
                key_kind,
                estimated_keys,
                lane_count,
            )
        }
    }

    fn fixed_batch(data: &[u8], width: u32) -> KeyBatch {
        let count = (data.len() / width as usize) as u32;
        KeyBatch {
            keys: data.as_ptr(),
            offsets: ptr::null(),
            rows: ptr::null(),
            count,
            width,
            key_count: count,
            reserved: 0,
        }
    }

    fn u64_bytes(values: &[u64]) -> Vec<u8> {
        values.iter().flat_map(|v| v.to_le_bytes()).collect()
    }

    #[test]
    fn lifecycle_through_entry_points() {
        // Byte keys stay UNCHAINED; the same keys as integers make a DENSE
        // set: 120k rows over a span of 100k.
        for (kind, expected) in [(0, 0), (1, 1)] {
            lifecycle(kind, expected);
        }
    }

    fn lifecycle(kind: jint, expected_representation: jint) {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        // SAFETY: every pointer below comes from the calls under test or
        // from live local buffers.
        unsafe {
            // 100k keys * 24 bytes / 256 KiB = 9.2: 16 partitions.
            let set = create(&allocator, Content::Keys, 8, kind, 100_000, 2).unwrap();
            let partitions = (*set).partition_count();
            assert_eq!(partitions, 16);
            let undecided = if kind == 0 { 0 } else { -1 };
            assert_eq!(representation_code(&*set), undecided);
            let lanes = [create_lane(set).unwrap(), create_lane(set).unwrap()];
            let first = u64_bytes(&(0..60_000).collect::<Vec<_>>());
            let second = u64_bytes(&(40_000..100_000).collect::<Vec<_>>());
            collect(lanes[0], &fixed_batch(&first, 8)).unwrap();
            collect(lanes[1], &fixed_batch(&second, 8)).unwrap();
            let addresses = [lanes[0] as *const Lane, lanes[1] as *const Lane];
            for partition in 0..partitions as jint {
                finalize_partition(set, partition, addresses.as_ptr(), 2).unwrap();
            }
            free_handle(lanes[0]);
            free_handle(lanes[1]);
            assert_eq!((*set).distinct_count(), 100_000);
            assert_eq!(representation_code(&*set), expected_representation);

            let probe_keys = u64_bytes(&[5, 100_000, 99_999, u64::MAX]);
            let batch = fixed_batch(&probe_keys, 8);
            let mut out = [-1i32; 4];
            assert_eq!(probe(set, &batch, 0, out.as_mut_ptr()).unwrap(), 2);
            assert_eq!(&out[..2], &[0, 2]);
            assert_eq!(probe(set, &batch, 1, out.as_mut_ptr()).unwrap(), 2);
            assert_eq!(&out[..2], &[1, 3]);
            // An empty batch needs no output buffer.
            let empty = fixed_batch(&[], 8);
            assert_eq!(probe(set, &empty, 0, ptr::null_mut()).unwrap(), 0);

            assert_eq!(
                (*set).memory_used(),
                tas.tracker_used() - size_of::<KeySet>()
            );
            free_handle(set);
        }
        assert_eq!(tas.tracker_used(), 0);
        assert_eq!(tas.rss_mem_used(), 0);
        // Null pointers are ignored by the destructors.
        unsafe {
            free_handle::<KeySet>(ptr::null_mut());
            free_handle::<Lane>(ptr::null_mut());
        }
        assert_eq!(size_of::<KeyBatch>(), 40);
    }

    #[test]
    fn entry_points_reject_bad_arguments() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let message = |result: KernelResult<()>| result.unwrap_err().message().to_string();
        // SAFETY: every non-null pointer below is live.
        unsafe {
            assert_eq!(
                create(ptr::null(), Content::Keys, 8, 0, 0, 1)
                    .unwrap_err()
                    .message(),
                "allocator pointer is null"
            );
            assert_eq!(
                create(&allocator, Content::Keys, -1, 0, 0, 1)
                    .unwrap_err()
                    .message(),
                "key width must not be negative [value=-1]"
            );
            assert_eq!(
                create(&allocator, Content::Keys, 8, 0, -5, 1)
                    .unwrap_err()
                    .message(),
                "estimated keys must not be negative [value=-5]"
            );
            assert_eq!(
                create(&allocator, Content::Keys, 8, 0, 0, -1)
                    .unwrap_err()
                    .message(),
                "lane count must not be negative [value=-1]"
            );
            assert_eq!(
                create(&allocator, Content::Keys, 65, 0, 0, 1)
                    .unwrap_err()
                    .message(),
                "invalid key width [width=65, max=64]"
            );
            assert_eq!(
                create_lane(ptr::null()).unwrap_err().message(),
                "key set pointer is null"
            );

            assert_eq!(
                create(&allocator, Content::Keys, 8, 2, 0, 1)
                    .unwrap_err()
                    .message(),
                "invalid key kind [kind=2]"
            );
            assert_eq!(
                create(&allocator, Content::Keys, 3, 1, 0, 1)
                    .unwrap_err()
                    .message(),
                "integer keys must be 1, 2, 4 or 8 bytes wide [width=3]"
            );
            assert_eq!(
                create(&allocator, Content::Keys, 0, 1, 0, 1)
                    .unwrap_err()
                    .message(),
                "integer keys must be 1, 2, 4 or 8 bytes wide [width=0]"
            );

            let set = create(&allocator, Content::Keys, 8, 0, 0, 1).unwrap();
            let lane = create_lane(set).unwrap();
            let data = u64_bytes(&[1, 2]);
            let batch = fixed_batch(&data, 8);
            assert_eq!(
                message(collect(ptr::null_mut(), &batch)),
                "lane pointer is null"
            );
            assert_eq!(
                message(collect(lane, ptr::null())),
                "key batch pointer is null"
            );
            let wrong_width = fixed_batch(&data, 4);
            assert_eq!(
                message(collect(lane, &wrong_width)),
                "key batch width does not match the key set [expected=8, actual=4]"
            );
            collect(lane, &batch).unwrap();

            let addresses = [lane as *const Lane, ptr::null()];
            assert_eq!(
                message(finalize_partition(ptr::null(), 0, addresses.as_ptr(), 1)),
                "key set pointer is null"
            );
            assert_eq!(
                message(finalize_partition(set, -1, addresses.as_ptr(), 1)),
                "partition must not be negative [value=-1]"
            );
            assert_eq!(
                message(finalize_partition(set, 0, addresses.as_ptr(), -1)),
                "lane count must not be negative [value=-1]"
            );
            assert_eq!(
                message(finalize_partition(set, 0, ptr::null(), 1)),
                "lanes pointer is null"
            );
            assert_eq!(
                message(finalize_partition(set, 0, addresses.as_ptr(), 2)),
                "lane pointer is null"
            );
            let misaligned = (addresses.as_ptr() as *const u8).add(1) as *const *const Lane;
            assert!(message(finalize_partition(set, 0, misaligned, 1))
                .starts_with("misaligned lanes pointer"));
            assert_eq!(
                message(finalize_partition(set, 1, addresses.as_ptr(), 1)),
                "partition out of range [partition=1, partitionCount=1]"
            );
            finalize_partition(set, 0, addresses.as_ptr(), 1).unwrap();
            free_handle(lane);

            // A build without lanes needs no lane array.
            let empty_set = create(&allocator, Content::Keys, 0, 0, 0, 0).unwrap();
            finalize_partition(empty_set, 0, ptr::null(), 0).unwrap();
            assert_eq!((*empty_set).distinct_count(), 0);
            free_handle(empty_set);

            let mut out = [0i32; 3];
            let probe_message =
                |result: KernelResult<jint>| result.unwrap_err().message().to_string();
            assert_eq!(
                probe_message(probe(ptr::null(), &batch, 0, out.as_mut_ptr())),
                "key set pointer is null"
            );
            assert_eq!(
                probe_message(probe(set, ptr::null(), 0, out.as_mut_ptr())),
                "key batch pointer is null"
            );
            assert_eq!(
                probe_message(probe(set, &batch, 2, out.as_mut_ptr())),
                "invalid probe mode [mode=2]"
            );
            assert_eq!(
                probe_message(probe(set, &batch, 0, ptr::null_mut())),
                "probe output pointer is null"
            );
            let misaligned = (out.as_mut_ptr() as *mut u8).add(1) as *mut i32;
            assert!(probe_message(probe(set, &batch, 0, misaligned))
                .starts_with("misaligned probe output pointer"));
            assert_eq!(probe(set, &batch, 0, out.as_mut_ptr()).unwrap(), 2);
            assert_eq!(&out[..2], &[0, 1]);
            free_handle(set);
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    /// Finalizes every partition of `set` over `lanes`, then destroys them.
    ///
    /// # Safety
    /// `set` and `lanes` are live and came from the calls under test.
    unsafe fn finalize_all(set: *mut KeySet, lanes: &[*mut Lane]) {
        let addresses: Vec<*const Lane> = lanes.iter().map(|&lane| lane as *const Lane).collect();
        // SAFETY: forwarded to the caller.
        unsafe {
            for partition in 0..(*set).partition_count() as jint {
                finalize_partition(set, partition, addresses.as_ptr(), lanes.len() as jint)
                    .unwrap();
            }
            for &lane in lanes {
                free_handle(lane);
            }
        }
    }

    #[test]
    fn rows_lifecycle_through_entry_points() {
        for (kind, representation) in [(0, 0), (1, 1)] {
            let tas = TestAllocatorState::new().with_memory_tracker();
            let allocator = tas.allocator();
            // SAFETY: every pointer below comes from the calls under test or
            // from live local buffers.
            unsafe {
                let set = create(&allocator, Content::Rows, 8, kind, 6, 2).unwrap();
                let lanes = [create_lane(set).unwrap(), create_lane(set).unwrap()];
                // Key 7 has rows 100, 101 and 200; key 8 has row 102.
                let first = u64_bytes(&[7, 7, 8]);
                let second = u64_bytes(&[7]);
                collect_payload(
                    lanes[0],
                    &fixed_batch(&first, 8),
                    &fixed_batch(&u64_bytes(&[100, 101, 102]), 8),
                )
                .unwrap();
                collect_payload(
                    lanes[1],
                    &fixed_batch(&second, 8),
                    &fixed_batch(&u64_bytes(&[200]), 8),
                )
                .unwrap();
                finalize_all(set, &lanes);
                assert_eq!((*set).distinct_count(), 4);
                assert_eq!(representation_code(&*set), representation);

                let probe_keys = u64_bytes(&[9, 7, 8, 7]);
                let batch = fixed_batch(&probe_keys, 8);
                let mut cursor = RowCursor::default();
                let mut rows = [-1i32; 4];
                let mut refs = [0u64; 4];
                let mut pairs = Vec::new();
                // Capacity 4 of 7 pairs: two calls.
                for expected in [4, 3] {
                    let n = probe_rows(
                        set,
                        &batch,
                        &mut cursor,
                        ptr::null(),
                        rows.as_mut_ptr(),
                        refs.as_mut_ptr(),
                        4,
                    )
                    .unwrap();
                    assert_eq!(n, expected);
                    pairs.extend(
                        rows[..n as usize]
                            .iter()
                            .copied()
                            .zip(refs[..n as usize].iter().copied()),
                    );
                }
                assert_eq!(cursor.row, 4);
                pairs.sort_unstable();
                assert_eq!(
                    pairs,
                    [
                        (1, 100),
                        (1, 101),
                        (1, 200),
                        (2, 102),
                        (3, 100),
                        (3, 101),
                        (3, 200)
                    ]
                );
                // Row 1 decided: only rows 2 and 3 emit.
                let done = [0b10u64];
                let mut cursor = RowCursor::default();
                let n = probe_rows(
                    set,
                    &batch,
                    &mut cursor,
                    done.as_ptr(),
                    rows.as_mut_ptr(),
                    refs.as_mut_ptr(),
                    4,
                )
                .unwrap();
                assert_eq!(n, 4);
                assert_eq!(&rows[..4], &[2, 3, 3, 3]);
                assert_eq!(
                    (*set).memory_used(),
                    tas.tracker_used() - size_of::<KeySet>()
                );
                free_handle(set);
            }
            assert_eq!(tas.tracker_used(), 0);
            assert_eq!(size_of::<RowCursor>(), 16);
        }
    }

    #[test]
    fn max_build_bytes_checks_its_arguments() {
        for (content, kind) in [
            (0, Content::Keys),
            (1, Content::Rows),
            (
                2,
                Content::Summary(SummarySpec::new(CompareOp::Ge, 4, false).unwrap()),
            ),
        ] {
            assert_eq!(
                max_build_bytes(content, 8, 1_000_000, 4).unwrap() as u64,
                unchained::max_build_bytes(kind, 8, 1_000_000, 4)
            );
        }
        assert_eq!(max_build_bytes(2, 64, i64::MAX, 4).unwrap(), i64::MAX);
        for ((content, width, rows, lanes), expected) in [
            ((3, 8, 1, 1), "invalid key set content [content=3]"),
            ((0, 0, 1, 1), "variable-width keys have no fixed size"),
            ((0, -1, 1, 1), "key width must not be negative [value=-1]"),
            ((0, 8, -1, 1), "row count must not be negative [value=-1]"),
            ((0, 8, 1, -1), "lane count must not be negative [value=-1]"),
        ] {
            assert_eq!(
                max_build_bytes(content, width, rows, lanes)
                    .unwrap_err()
                    .message(),
                expected
            );
        }
    }

    #[test]
    fn summary_lifecycle_through_entry_points() {
        for (kind, representation) in [(0, 0), (1, 1)] {
            let tas = TestAllocatorState::new().with_memory_tracker();
            let allocator = tas.allocator();
            let null = i32::MIN;
            let ints = |values: &[i32]| -> Vec<u8> {
                values.iter().flat_map(|v| v.to_le_bytes()).collect()
            };
            // SAFETY: as in `rows_lifecycle_through_entry_points`.
            unsafe {
                // OP_LE over INT values with NULL.
                let set = create_summary(&allocator, 8, kind, 3, 1, 2, 4, 1).unwrap();
                let lane = create_lane(set).unwrap();
                let keys = u64_bytes(&[1, 1, 2]);
                collect_payload(
                    lane,
                    &fixed_batch(&keys, 8),
                    &fixed_batch(&ints(&[5, null, 9]), 4),
                )
                .unwrap();
                finalize_all(set, &[lane]);
                assert_eq!((*set).distinct_count(), 2);
                assert_eq!(representation_code(&*set), representation);

                let probe_keys = u64_bytes(&[1, 1, 1, 2, 2, 3]);
                let batch = fixed_batch(&probe_keys, 8);
                let value_bytes = ints(&[4, 5, null, 9, null, 100]);
                let values = fixed_batch(&value_bytes, 4);
                let mut out = [-1i32; 6];
                // 5 <= 5; NULL <= NULL; 9 <= 9.
                assert_eq!(
                    probe_summary(set, &batch, &values, 0, out.as_mut_ptr()).unwrap(),
                    3
                );
                assert_eq!(&out[..3], &[1, 2, 3]);
                assert_eq!(
                    probe_summary(set, &batch, &values, 1, out.as_mut_ptr()).unwrap(),
                    3
                );
                assert_eq!(&out[..3], &[0, 4, 5]);
                // The values pass a mapping of their own: rows 0 and 1 of the
                // keys read values 2 and 1.
                let rows = [2i32, 1];
                let mapped = KeyBatch { rows: rows.as_ptr(), count: 2, ..values };
                let head = KeyBatch { count: 2, ..batch };
                assert_eq!(
                    probe_summary(set, &head, &mapped, 0, out.as_mut_ptr()).unwrap(),
                    2
                );
                assert_eq!(&out[..2], &[0, 1]);
                // An empty batch needs neither key data nor output.
                let empty = fixed_batch(&[], 8);
                assert_eq!(
                    probe_summary(set, &empty, &fixed_batch(&[], 4), 0, ptr::null_mut()).unwrap(),
                    0
                );
                free_handle(set);
            }
            assert_eq!(tas.tracker_used(), 0);
        }
    }

    #[test]
    fn content_entry_points_reject_bad_arguments() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let message = |result: KernelResult<()>| result.unwrap_err().message().to_string();
        let count_message = |result: KernelResult<jint>| result.unwrap_err().message().to_string();
        // SAFETY: every non-null pointer below is live.
        unsafe {
            let create_message =
                |result: KernelResult<*mut KeySet>| result.unwrap_err().message().to_string();
            assert_eq!(
                create_message(create(ptr::null(), Content::Rows, 8, 0, 0, 1)),
                "allocator pointer is null"
            );
            assert_eq!(
                create_message(create(&allocator, Content::Rows, 8, 0, -1, 1)),
                "estimated keys must not be negative [value=-1]"
            );
            assert_eq!(
                create_message(create_summary(&allocator, 8, 0, 0, 1, 5, 4, 1)),
                "invalid comparison operator [op=5]"
            );
            assert_eq!(
                create_message(create_summary(&allocator, 8, 0, 0, 1, 0, -4, 1)),
                "value width must not be negative [value=-4]"
            );
            assert_eq!(
                create_message(create_summary(&allocator, 8, 0, 0, 1, 0, 3, 1)),
                "summary values must be 1, 2, 4 or 8 bytes wide [width=3]"
            );
            assert_eq!(
                create_message(create_summary(&allocator, 8, 2, 0, 1, 0, 4, 1)),
                "invalid key kind [kind=2]"
            );

            let keys_set = create(&allocator, Content::Keys, 8, 0, 0, 1).unwrap();
            let rows_set = create(&allocator, Content::Rows, 8, 0, 0, 1).unwrap();
            let summary_set = create_summary(&allocator, 8, 0, 0, 1, 1, 8, 0).unwrap();
            let data = u64_bytes(&[1, 2]);
            let batch = fixed_batch(&data, 8);
            let payload_bytes = u64_bytes(&[10, 20]);
            let payload = fixed_batch(&payload_bytes, 8);

            let keys_lane = create_lane(keys_set).unwrap();
            let rows_lane = create_lane(rows_set).unwrap();
            let summary_lane = create_lane(summary_set).unwrap();
            assert_eq!(
                message(collect_payload(ptr::null_mut(), &batch, &payload)),
                "lane pointer is null"
            );
            assert_eq!(
                message(collect_payload(rows_lane, ptr::null(), &payload)),
                "key batch pointer is null"
            );
            assert_eq!(
                message(collect_payload(keys_lane, &batch, &payload)),
                "a key set of keys alone collects no payload"
            );
            assert_eq!(
                message(collect_payload(rows_lane, &batch, ptr::null())),
                "payload batch pointer is null"
            );
            let short = KeyBatch { count: 1, ..payload };
            assert_eq!(
                message(collect_payload(rows_lane, &batch, &short)),
                "payload column does not match the key set and batch [width=8, expectedWidth=8, rows=1, batchRows=2]"
            );
            assert_eq!(
                message(collect(rows_lane, &batch)),
                "a key set with row references or summaries collects keys with their payload"
            );
            collect_payload(rows_lane, &batch, &payload).unwrap();
            collect_payload(summary_lane, &batch, &payload).unwrap();
            for (set, lane) in [
                (keys_set, keys_lane),
                (rows_set, rows_lane),
                (summary_set, summary_lane),
            ] {
                finalize_all(set, &[lane]);
            }

            let mut cursor = RowCursor::default();
            let mut rows = [0i32; 2];
            let mut refs = [0u64; 2];
            let mut out = [0i32; 2];
            let rows_call = |set: *const KeySet,
                             batch: *const KeyBatch,
                             cursor: *mut RowCursor,
                             done: *const u64,
                             rows: *mut i32,
                             refs: *mut u64,
                             capacity: jint| {
                count_message(probe_rows(set, batch, cursor, done, rows, refs, capacity))
            };
            let (r, f) = (rows.as_mut_ptr(), refs.as_mut_ptr());
            let c: *mut RowCursor = &mut cursor;
            assert_eq!(
                rows_call(ptr::null(), &batch, c, ptr::null(), r, f, 2),
                "key set pointer is null"
            );
            assert_eq!(
                rows_call(rows_set, ptr::null(), c, ptr::null(), r, f, 2),
                "key batch pointer is null"
            );
            assert_eq!(
                rows_call(rows_set, &batch, ptr::null_mut(), ptr::null(), r, f, 2),
                "probe cursor pointer is null"
            );
            let misaligned = (c as *mut u8).add(4) as *mut RowCursor;
            assert!(
                rows_call(rows_set, &batch, misaligned, ptr::null(), r, f, 2)
                    .starts_with("misaligned probe cursor pointer")
            );
            let done = [0u64; 2];
            let misaligned_done = (done.as_ptr() as *const u8).add(1) as *const u64;
            assert!(rows_call(rows_set, &batch, c, misaligned_done, r, f, 2)
                .starts_with("misaligned done bitmap pointer"));
            assert_eq!(
                rows_call(rows_set, &batch, c, ptr::null(), r, f, -1),
                "probe capacity must not be negative [value=-1]"
            );
            assert_eq!(
                rows_call(rows_set, &batch, c, ptr::null(), r, f, 0),
                "probe outputs must have the same, positive capacity [rows=0, refs=0]"
            );
            assert_eq!(
                rows_call(rows_set, &batch, c, ptr::null(), ptr::null_mut(), f, 2),
                "probe rows pointer is null"
            );
            assert_eq!(
                rows_call(rows_set, &batch, c, ptr::null(), r, ptr::null_mut(), 2),
                "probe references pointer is null"
            );
            assert_eq!(
                rows_call(summary_set, &batch, c, ptr::null(), r, f, 2),
                "the call needs a key set of row references"
            );
            assert_eq!(
                count_message(probe_summary(
                    rows_set,
                    &batch,
                    &payload,
                    0,
                    out.as_mut_ptr()
                )),
                "the call needs a key set of summaries"
            );
            assert_eq!(
                count_message(probe_summary(
                    summary_set,
                    &batch,
                    &payload,
                    2,
                    out.as_mut_ptr()
                )),
                "invalid probe mode [mode=2]"
            );
            assert_eq!(
                count_message(probe_summary(
                    summary_set,
                    &batch,
                    ptr::null(),
                    0,
                    out.as_mut_ptr()
                )),
                "value batch pointer is null"
            );
            assert_eq!(
                count_message(probe_summary(
                    summary_set,
                    &batch,
                    &payload,
                    0,
                    ptr::null_mut()
                )),
                "probe output pointer is null"
            );
            assert_eq!(
                count_message(probe(summary_set, &batch, 0, out.as_mut_ptr())),
                "the call needs a key set of keys"
            );
            // Every set still works: build values 10 and 20 under keys 1, 2.
            assert_eq!(cursor, RowCursor::default());
            assert_eq!(
                probe_rows(rows_set, &batch, c, done.as_ptr(), r, f, 2).unwrap(),
                2
            );
            assert_eq!((rows, refs), ([0, 1], [10, 20]));
            let value_bytes = u64_bytes(&[11, 20]);
            let values = fixed_batch(&value_bytes, 8);
            assert_eq!(
                probe_summary(summary_set, &batch, &values, 0, out.as_mut_ptr()).unwrap(),
                1
            );
            assert_eq!(out[0], 0);
            for set in [keys_set, rows_set, summary_set] {
                free_handle(set);
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn memory_limit_on_boxing_is_an_error() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        // SAFETY: the allocator is live.
        unsafe {
            // Room for the set's arrays, not for the box around them.
            let set_bytes = KeySet::new(
                allocator.clone(),
                Content::Keys,
                8,
                KeyKind::Bytes,
                0,
                1,
                Isa::detect(),
            )
            .unwrap()
            .memory_used();
            tas.set_tracker_limit(set_bytes);
            assert!(create(&allocator, Content::Keys, 8, 0, 0, 1)
                .unwrap_err()
                .is_out_of_memory());
            assert_eq!(tas.tracker_used(), 0);
            tas.set_tracker_limit(0);

            // Room for the lane's partition array, not for its box.
            let set = create(&allocator, Content::Keys, 8, 0, 0, 1).unwrap();
            let lane_bytes = (*set).new_lane().unwrap().memory_used();
            tas.set_tracker_limit(tas.tracker_used() + lane_bytes);
            assert!(create_lane(set).unwrap_err().is_out_of_memory());
            tas.set_tracker_limit(0);
            let lane = create_lane(set).unwrap();
            free_handle(lane);
            free_handle(set);
        }
        assert_eq!(tas.tracker_used(), 0);
    }
}
