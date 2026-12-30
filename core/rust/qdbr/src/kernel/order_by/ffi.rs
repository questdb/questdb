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

//! The entry points of ORDER BY, which `io.questdb.griffin.batch.kernel.NativeOrderBy` binds
//! through `java.lang.foreign` (see [`crate::kernel::boundary`]).
//!
//! Every address is an `i64` in Java. The calls and what may run at once are those of
//! [`crate::kernel::order_by`]; what Rust relies on beyond it:
//!
//! - *Operators.* One per execution at a time, from an allocator that charges it. The
//!   description that makes or renews one is read during the call alone.
//! - *Input.* The columns of a batch, and what they point at, stay until the call that takes
//!   them returned and Java read the failure of a key. A dictionary stays for the call that
//!   makes an operator, and for the round that ranks it.
//! - *Output.* No other thread uses the batch during the call that writes it. What it holds
//!   stays valid until a call writes it again, for as long as the operator is there.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::QdbAllocator;
use crate::kernel::boundary::{
    assert_layout, call, check_aligned, free_handle, live, live_mut, read, slice_at_mut,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::held::{make, size, values_at, Held, TypedColumn};
use crate::kernel::order_by::{Batch, OrderBy, SortedOrderDesc, Spec};
#[cfg(doc)]
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::sort::driver::Limit;
use crate::kernel::sort::keys::KeyDesc;
use std::mem::size_of;
use std::ptr::{from_ref, null};

const CONTEXT: &str = "native ORDER BY";

/// The flags of an [`OrderByDesc`].
mod flags {
    /// The LIMIT keeps the last rows rather than the first.
    pub const KEEPS_LAST: i64 = 1;
    /// See [`Limit::is_presorted`](super::Limit::is_presorted).
    pub const IS_PRESORTED: i64 = 2;
    /// See [`Spec::has_ids`](super::Spec::has_ids).
    pub const HAS_IDS: i64 = 4;
    /// The rows have locators, see [`Spec::locator`](super::Spec::locator).
    pub const HAS_LOCATOR: i64 = 8;
    /// See [`Spec::is_reversed`](super::Spec::is_reversed).
    pub const IS_REVERSED: i64 = 16;
    pub const ALL: i64 = KEEPS_LAST | IS_PRESORTED | HAS_IDS | HAS_LOCATOR | IS_REVERSED;
}

/// What Java writes of a [`Spec`].
#[repr(C)]
pub(crate) struct OrderByDesc {
    keys: *const KeyDesc,
    /// An address for each key.
    dictionaries: *const u64,
    key_count: i64,
    columns: *const TypedColumn,
    column_count: i64,
    /// See [`flags`].
    flags: i64,
    locator_offset: u64,
    /// The rows that the LIMIT keeps, or a negative number for all.
    limit: i64,
    skip_first: i64,
    skip_last: i64,
    drivers: i64,
    /// 0 when nothing tells.
    expected_rows: i64,
    /// See [`Spec::tie_mask`].
    tie_mask: u64,
    /// Optional per-key cached sorted symbol orders, or null.
    sorted_orders: *const SortedOrderDesc,
}

// NativeOrderBy.java writes or reads it at these places.
assert_layout!(
    OrderByDesc,
    112,
    keys = 0,
    dictionaries = 8,
    key_count = 16,
    columns = 24,
    column_count = 32,
    flags = 40,
    locator_offset = 48,
    limit = 56,
    skip_first = 64,
    skip_last = 72,
    drivers = 80,
    expected_rows = 88,
    tie_mask = 96,
    sorted_orders = 104
);

assert_layout!(SortedOrderDesc, 16, keys = 0, count = 8);

type Operator = Held<OrderBy>;

/// What `desc` describes.
///
/// # Safety
/// `desc` is null or live as long as the result, as are its addresses, which hold what their
/// counts say.
pub(crate) unsafe fn spec_of<'a>(desc: *const OrderByDesc) -> KernelResult<Spec<'a>> {
    // SAFETY: forwarded to the caller.
    Ok(unsafe { spec_and_orders_of(desc) }?.0)
}

unsafe fn spec_and_orders_of<'a>(
    desc: *const OrderByDesc,
) -> KernelResult<(Spec<'a>, &'a [SortedOrderDesc])> {
    // SAFETY: forwarded to the caller, here and below.
    let desc = unsafe { live(desc, "description") }?;
    if desc.flags & !flags::ALL != 0 {
        return Err(KernelError::invalid(format!("flags {:#x}", desc.flags)));
    }
    let has = |flag: i64| desc.flags & flag != 0;
    let (columns, keys, dictionaries, sorted_orders) = unsafe {
        (
            values_at(desc.columns, desc.column_count, "columns")?,
            values_at(desc.keys, desc.key_count, "keys")?,
            values_at(desc.dictionaries, desc.key_count, "dictionaries")?,
            if desc.sorted_orders.is_null() {
                &[]
            } else {
                values_at(desc.sorted_orders, desc.key_count, "sorted orders")?
            },
        )
    };
    Ok((
        Spec {
            keys,
            dictionaries,
            columns,
            locator: has(flags::HAS_LOCATOR).then_some(desc.locator_offset),
            has_ids: has(flags::HAS_IDS),
            tie_mask: desc.tie_mask,
            is_reversed: has(flags::IS_REVERSED),
            limit: Limit {
                rows: u64::try_from(desc.limit).unwrap_or(u64::MAX),
                is_first: !has(flags::KEEPS_LAST),
                is_presorted: has(flags::IS_PRESORTED),
            },
            skip_first: size(desc.skip_first, "rows to skip")?,
            skip_last: size(desc.skip_last, "rows to skip")?,
            drivers: size(desc.drivers, "drivers")?,
            expected_rows: size(desc.expected_rows, "expected rows")? as u64,
        },
        sorted_orders,
    ))
}

/// # Safety
/// `operator` is null or live.
unsafe fn operator<'a>(operator: *const Operator) -> KernelResult<&'a OrderBy> {
    // SAFETY: forwarded to the caller.
    Ok(&unsafe { live(operator, "ORDER BY") }?.value)
}

#[no_mangle]
extern "C" fn qdb_order_by_create(allocator: *const QdbAllocator, desc: *const OrderByDesc) -> i64 {
    // SAFETY: Java passes an allocator that outlives the operator, and a description.
    call(CONTEXT, || unsafe {
        make(allocator, allocator, |_, allocator| {
            let (spec, sorted_orders) = spec_and_orders_of(desc)?;
            OrderBy::new_with_sorted_orders(&spec, sorted_orders, allocator)
        })
    })
}

/// See [`OrderBy::trim_idle`].
#[no_mangle]
extern "C" fn qdb_order_by_trim_idle(order_by: *mut Operator) -> i64 {
    // SAFETY: Java passes a live operator no other call uses, after its execution ended.
    call(CONTEXT, || unsafe {
        live_mut(order_by, "ORDER BY").and_then(|operator| operator.value.trim_idle())
    })
}

/// See [`OrderBy::renew`].
#[no_mangle]
extern "C" fn qdb_order_by_renew(order_by: *mut Operator, desc: *const OrderByDesc) -> i64 {
    // SAFETY: Java passes a live operator no other call uses, whose last execution did not fail,
    // and a description.
    call(CONTEXT, || unsafe {
        let (spec, sorted_orders) = spec_and_orders_of(desc)?;
        live_mut(order_by, "ORDER BY")?
            .value
            .renew_with_sorted_orders(&spec, sorted_orders)
    })
}

#[no_mangle]
extern "C" fn qdb_order_by_destroy(order_by: *mut Operator) {
    // SAFETY: Java destroys an operator once, after its last call.
    unsafe { free_handle(order_by) }
}

/// Returns a [`Progress`].
#[no_mangle]
extern "C" fn qdb_order_by_push(
    order_by: *const Operator,
    driver: i64,
    morsel: i64,
    columns: *const ColumnDesc,
    column_count: i64,
    rows: i64,
    ids: *const ColumnDesc,
    id_base: i64,
) -> i64 {
    // SAFETY: Java passes a live operator that takes rows, a driver no other call uses, and
    // columns that last for the call.
    call(CONTEXT, || unsafe {
        operator(order_by).and_then(|order_by| {
            let ids = if ids.is_null() {
                None
            } else {
                check_aligned(ids, "ids")?;
                Some(live(ids, "ids")?)
            };
            let batch = Batch {
                columns: values_at(columns, column_count, "columns")?,
                rows: size(rows, "rows")?,
                ids,
                id_base: id_base as u64,
            };
            let morsel = size(morsel, "morsel")? as u64;
            let progress = order_by.push(size(driver, "driver")?, morsel, &batch)?;
            Ok(progress.code())
        })
    })
}

/// Returns the address of the [`CellError`] of the key that failed.
#[no_mangle]
extern "C" fn qdb_order_by_failure(order_by: *const Operator, driver: i64) -> i64 {
    // SAFETY: Java passes a live operator and a driver no other call uses.
    call(CONTEXT, || unsafe {
        operator(order_by).and_then(|order_by| {
            let failure = order_by.failure(size(driver, "driver")?)?;
            Ok(failure.map_or(null(), from_ref::<CellError>))
        })
    })
}

#[no_mangle]
extern "C" fn qdb_order_by_finish(order_by: *const Operator, driver: i64) -> i64 {
    // SAFETY: Java passes a live operator that takes rows, and a driver no other call uses.
    call(CONTEXT, || unsafe {
        operator(order_by).and_then(|order_by| order_by.finish(size(driver, "driver")?))
    })
}

/// Writes `count` locators to `to`, see [`OrderBy::read_locators`].
#[no_mangle]
extern "C" fn qdb_order_by_read_locators(
    order_by: *const Operator,
    from: i64,
    count: i64,
    to: *mut u64,
) -> i64 {
    // SAFETY: Java passes a live operator after its last round, and memory for the locators.
    read(CONTEXT, || unsafe {
        let to = slice_at_mut(to, size(count, "locators")?, "locators")?;
        operator(order_by)?.read_locators(size(from, "first row")?, to)
    })
}

/// Writes the current atomic primary-key Top-K bar word into `out_word` (1 x u64) when active,
/// returning 1; returns 0 otherwise.
#[no_mangle]
extern "C" fn qdb_order_by_active_bar(order_by: *const Operator, out_word: *mut u64) -> i64 {
    // SAFETY: Java passes a live operator (reading atomic Bar lock-free while drivers push)
    // and an aligned 1-u64 output buffer.
    read(CONTEXT, || unsafe {
        let out = slice_at_mut(out_word, 1, "active bar word")?;
        let Some(word) = operator(order_by)?.active_bar_word() else {
            return Ok(0i64);
        };
        out[0] = word;
        Ok(1i64)
    })
}

/// Writes `[op_flags, bound_bits]` into `out_bound` (2 x u64) when the atomic Top-K bar yields a
/// safe Parquet row-group pruning bound on the first key, returning 1; returns 0 otherwise.
#[no_mangle]
extern "C" fn qdb_order_by_bar_bound(order_by: *const Operator, out_bound: *mut u64) -> i64 {
    // SAFETY: Java passes a live operator (reading atomic Bar lock-free while drivers push)
    // and an aligned 2-u64 output buffer.
    read(CONTEXT, || unsafe {
        let out = slice_at_mut(out_bound, 2, "bar bound")?;
        let Some((op_flags, bound_bits)) = operator(order_by)?.bar_bound() else {
            return Ok(0i64);
        };
        out[0] = op_flags as u64;
        out[1] = bound_bits;
        Ok(1i64)
    })
}

/// Scans `rows` contiguous fixed-width values of the primary ORDER BY key at `data` (or canonical
/// NULL when `is_absent != 0`) against the current atomic Top-K bar, writing strictly ascending
/// surviving row offsets `0..rows` into `out_rows`, see [`OrderBy::bar_prefilter_scan`].
#[no_mangle]
extern "C" fn qdb_order_by_bar_prefilter_scan(
    order_by: *const Operator,
    data: *const u8,
    data_size: i64,
    col_type: i32,
    rows: i64,
    is_absent: i32,
    out_rows: *mut u32,
    out_cap: i64,
) -> i64 {
    // SAFETY: Java passes a live operator and readable/writable memory buffers valid for the call.
    read(CONTEXT, || unsafe {
        let ob = operator(order_by)?;
        let rows_usize = size(rows, "rows")?;
        let absent = is_absent != 0;
        let bytes = if absent || rows_usize == 0 {
            &[]
        } else {
            let len = size(data_size, "data size")?;
            if data.is_null() && len > 0 {
                return Err(KernelError::invalid("bar prefilter data pointer is null"));
            }
            if len == 0 {
                &[]
            } else {
                std::slice::from_raw_parts(data, len)
            }
        };
        let out = if absent || rows_usize == 0 {
            &mut []
        } else {
            slice_at_mut(out_rows, size(out_cap, "output capacity")?, "output rows")?
        };
        ob.bar_prefilter_scan(bytes, col_type, rows_usize, absent, out)
    })
}

/// Returns 1 for true, see [`OrderBy::needs`].
#[no_mangle]
extern "C" fn qdb_order_by_needs(order_by: *const Operator, morsel: i64) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live operator no other call uses, before its first round.
        unsafe {
            operator(order_by).and_then(|order_by| {
                let is_needed = order_by.needs(size(morsel, "morsel")? as u64)?;
                Ok(is_needed as i64)
            })
        }
    })
}

/// Returns the number of the parts.
#[no_mangle]
extern "C" fn qdb_order_by_next_round(
    order_by: *mut Operator,
    dictionaries: *const u64,
    count: i64,
) -> i64 {
    // SAFETY: Java passes a live operator no other call uses, and the addresses of
    // dictionaries that last for the round.
    call(CONTEXT, || unsafe {
        live_mut(order_by, "ORDER BY").and_then(|order_by| {
            let dictionaries = values_at(dictionaries, count, "dictionaries")?;
            order_by.value.next_round(dictionaries)
        })
    })
}

#[no_mangle]
extern "C" fn qdb_order_by_merge(order_by: *const Operator, part: i64) -> i64 {
    // SAFETY: Java passes a live operator in a round, and a part no other call has, from no more
    // threads than there are drivers.
    call(CONTEXT, || unsafe {
        operator(order_by).and_then(|order_by| order_by.merge(size(part, "part")?))
    })
}

#[no_mangle]
extern "C" fn qdb_order_by_held_rows(order_by: *const Operator) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live operator after its last round.
        unsafe { operator(order_by) }.map(OrderBy::held_rows)
    })
}

#[no_mangle]
extern "C" fn qdb_order_by_rows(order_by: *const Operator) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live operator after its last round.
        unsafe { operator(order_by) }.map(OrderBy::rows)
    })
}

#[no_mangle]
extern "C" fn qdb_order_by_text_bytes(order_by: *const Operator) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live operator after its last round.
        unsafe { operator(order_by) }.map(OrderBy::text_bytes)
    })
}

#[no_mangle]
extern "C" fn qdb_order_by_read(
    order_by: *const Operator,
    from: i64,
    rows: i64,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: Java passes a live operator after its last round, and a batch no other call
    // uses.
    call(CONTEXT, || unsafe {
        operator(order_by).and_then(|order_by| {
            let batch = &mut live_mut(batch, "batch")?.value;
            order_by.read(size(from, "first row")?, size(rows, "rows")?, batch)
        })
    })
}

/// The size Java writes for an [`OrderByDesc`].
#[no_mangle]
extern "C" fn qdb_order_by_desc_size() -> i64 {
    size_of::<OrderByDesc>() as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::boundary::failure_message;
    use crate::kernel::expr::input::layout;
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::fixtures::calls::{FAILED_CALL, NEEDS_INPUT};
    use std::ptr::{null, null_mut};

    #[test]
    fn trim_idle_ffi_rejects_null_and_out_of_phase_calls() {
        assert_eq!(qdb_order_by_trim_idle(null_mut()), FAILED_CALL);
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let key = KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            ..KeyDesc::default()
        };
        let dictionary = 0u64;
        let desc = OrderByDesc {
            keys: &raw const key,
            dictionaries: &raw const dictionary,
            key_count: 1,
            columns: null(),
            column_count: 0,
            locator_offset: 0,
            tie_mask: 0,
            limit: -1,
            skip_first: 0,
            skip_last: 0,
            drivers: 2,
            expected_rows: 0,
            flags: 0,
            sorted_orders: null(),
        };
        let handle = qdb_order_by_create(&allocator, &desc);
        assert!(handle > 0);
        let order_by = handle as *mut Operator;
        // Calling trim_idle before next_round finishes fails cleanly.
        assert_eq!(qdb_order_by_trim_idle(order_by), FAILED_CALL);
        // Completing an empty execution allows trim_idle and repeats idempotently.
        assert_eq!(qdb_order_by_next_round(order_by, &dictionary, 1), 0);
        assert_eq!(qdb_order_by_trim_idle(order_by), 0);
        assert_eq!(qdb_order_by_trim_idle(order_by), 0);
        qdb_order_by_destroy(order_by);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn push_ffi_rejects_misaligned_ids_pointer() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let key = KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            ..KeyDesc::default()
        };
        let dictionary = 0u64;
        let desc = OrderByDesc {
            keys: &raw const key,
            dictionaries: &raw const dictionary,
            key_count: 1,
            columns: null(),
            column_count: 0,
            locator_offset: 0,
            tie_mask: 0,
            limit: -1,
            skip_first: 0,
            skip_last: 0,
            drivers: 1,
            expected_rows: 0,
            flags: 0,
            sorted_orders: null(),
        };
        let handle = qdb_order_by_create(&allocator, &desc);
        assert!(handle > 0);
        let order_by = handle as *mut Operator;
        let col = ColumnDesc::default();
        let misaligned_ids = (&raw const col as usize + 1) as *const ColumnDesc;
        assert_eq!(
            qdb_order_by_push(order_by, 0, 0, &raw const col, 1, 1, misaligned_ids, 0),
            FAILED_CALL
        );
        qdb_order_by_destroy(order_by);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn read_locators_ffi_checks_bounds_alignment_state_and_both_paths() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buf = [0u64; 8];

        // Null operator fails cleanly.
        assert_eq!(
            qdb_order_by_read_locators(null(), 0, 0, null_mut()),
            FAILED_CALL
        );
        assert_eq!(
            qdb_order_by_read_locators(null(), 0, 1, buf.as_mut_ptr()),
            FAILED_CALL
        );

        let key = KeyDesc {
            column: 0,
            ty: SqlType::LONG.code(),
            ..KeyDesc::default()
        };
        let dictionary = 0u64;
        let keys = [30i64, 10, 50, 20, 40];
        let payload = [300i64, 100, 500, 200, 400];
        let ids = [1003u64, 1001, 1005, 1002, 1004];
        let locator_offset = 42u64;
        let expected_all: Vec<u64> = [1001u64, 1002, 1003, 1004, 1005]
            .into_iter()
            .map(|id| id.wrapping_add(locator_offset))
            .collect();
        let cols = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: keys.as_ptr() as u64,
                data_size: (keys.len() * size_of::<i64>()) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: payload.as_ptr() as u64,
                data_size: (payload.len() * size_of::<i64>()) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        let ids_col = ColumnDesc {
            layout: layout::ROW_ID,
            ty: SqlType::LONG.code(),
            data: ids.as_ptr() as u64,
            data_size: (ids.len() * size_of::<u64>()) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };

        let finish = |order_by: *mut Operator| loop {
            let parts = qdb_order_by_next_round(order_by, &dictionary, 1);
            assert!(parts >= 0, "{}", failure_message());
            if parts == 0 {
                break;
            }
            for part in 0..parts {
                assert_eq!(
                    qdb_order_by_merge(order_by, part),
                    0,
                    "{}",
                    failure_message()
                );
            }
        };

        // 1) Sort without locators rejects read_locators even when done.
        {
            let desc = OrderByDesc {
                keys: &raw const key,
                dictionaries: &raw const dictionary,
                key_count: 1,
                columns: null(),
                column_count: 0,
                locator_offset: 0,
                tie_mask: 0,
                limit: -1,
                skip_first: 0,
                skip_last: 0,
                drivers: 1,
                expected_rows: 0,
                flags: 0,
                sorted_orders: null(),
            };
            let order_by = qdb_order_by_create(&allocator, &desc) as *mut Operator;
            assert!(!order_by.is_null());
            assert_eq!(
                qdb_order_by_push(
                    order_by,
                    0,
                    0,
                    cols.as_ptr(),
                    1,
                    keys.len() as i64,
                    null(),
                    0
                ),
                NEEDS_INPUT
            );
            assert_eq!(qdb_order_by_finish(order_by, 0), 0);
            finish(order_by);
            assert_eq!(
                qdb_order_by_read_locators(order_by, 0, 1, buf.as_mut_ptr()),
                FAILED_CALL
            );
            assert_eq!(
                qdb_order_by_read_locators(order_by, 0, 0, null_mut()),
                FAILED_CALL
            );
            qdb_order_by_destroy(order_by);
        }

        // 2) Naming::Locator path (column_count == 0, HAS_LOCATOR | HAS_IDS) + FFI boundary checks.
        {
            let desc = OrderByDesc {
                keys: &raw const key,
                dictionaries: &raw const dictionary,
                key_count: 1,
                columns: null(),
                column_count: 0,
                locator_offset,
                tie_mask: 0,
                limit: -1,
                skip_first: 0,
                skip_last: 0,
                drivers: 1,
                expected_rows: 0,
                flags: flags::HAS_LOCATOR | flags::HAS_IDS,
                sorted_orders: null(),
            };
            let order_by = qdb_order_by_create(&allocator, &desc) as *mut Operator;
            assert!(!order_by.is_null());
            assert_eq!(
                qdb_order_by_push(
                    order_by,
                    0,
                    0,
                    cols.as_ptr(),
                    1,
                    keys.len() as i64,
                    &raw const ids_col,
                    0,
                ),
                NEEDS_INPUT
            );
            // Before Step::Done (during Step::Push) fails.
            assert_eq!(
                qdb_order_by_read_locators(order_by, 0, 1, buf.as_mut_ptr()),
                FAILED_CALL
            );
            assert_eq!(qdb_order_by_finish(order_by, 0), 0);
            finish(order_by);
            assert_eq!(qdb_order_by_rows(order_by), keys.len() as i64);

            // (count == 0, to == null) succeeds; (count > 0, to == null) fails.
            assert_eq!(qdb_order_by_read_locators(order_by, 0, 0, null_mut()), 0);
            assert_eq!(
                qdb_order_by_read_locators(order_by, 0, 1, null_mut()),
                FAILED_CALL
            );
            // Misaligned `to` fails for count > 0.
            let misaligned = (buf.as_mut_ptr() as usize + 1) as *mut u64;
            assert_eq!(
                qdb_order_by_read_locators(order_by, 0, 1, misaligned),
                FAILED_CALL
            );
            // Overflowing count fails without UB.
            assert_eq!(
                qdb_order_by_read_locators(
                    order_by,
                    0,
                    (isize::MAX as i64) / (size_of::<u64>() as i64) + 1,
                    buf.as_mut_ptr(),
                ),
                FAILED_CALL
            );
            assert_eq!(
                qdb_order_by_read_locators(order_by, 0, i64::MAX, buf.as_mut_ptr()),
                FAILED_CALL
            );
            // Negative from / count fail.
            assert_eq!(
                qdb_order_by_read_locators(order_by, -1, 1, buf.as_mut_ptr()),
                FAILED_CALL
            );
            assert_eq!(
                qdb_order_by_read_locators(order_by, 0, -1, buf.as_mut_ptr()),
                FAILED_CALL
            );
            // Out-of-range from + count fails.
            assert_eq!(
                qdb_order_by_read_locators(order_by, 5, 1, buf.as_mut_ptr()),
                FAILED_CALL
            );
            assert_eq!(
                qdb_order_by_read_locators(order_by, 6, 0, null_mut()),
                FAILED_CALL
            );
            assert_eq!(
                qdb_order_by_read_locators(order_by, i64::MAX, 1, buf.as_mut_ptr()),
                FAILED_CALL
            );

            // Valid chunked reads return exact sorted locators.
            buf.fill(0);
            assert_eq!(
                qdb_order_by_read_locators(order_by, 0, 2, buf.as_mut_ptr()),
                0
            );
            assert_eq!(
                qdb_order_by_read_locators(order_by, 2, 3, buf[2..].as_mut_ptr()),
                0
            );
            assert_eq!(&buf[..5], &expected_all[..]);

            // After Step::Trimmed fails.
            assert_eq!(qdb_order_by_trim_idle(order_by), 0);
            assert_eq!(
                qdb_order_by_read_locators(order_by, 0, 0, null_mut()),
                FAILED_CALL
            );
            assert_eq!(
                qdb_order_by_read_locators(order_by, 0, 1, buf.as_mut_ptr()),
                FAILED_CALL
            );
            qdb_order_by_destroy(order_by);
        }

        // 3) StoredRows locator path (column_count > 0 + LIMIT -> Naming::Driver).
        {
            let stored_col = TypedColumn { column: 1, ty: SqlType::LONG.code() };
            let desc = OrderByDesc {
                keys: &raw const key,
                dictionaries: &raw const dictionary,
                key_count: 1,
                columns: &raw const stored_col,
                column_count: 1,
                locator_offset,
                tie_mask: 0,
                limit: 3,
                skip_first: 0,
                skip_last: 0,
                drivers: 1,
                expected_rows: 0,
                flags: flags::HAS_LOCATOR | flags::HAS_IDS,
                sorted_orders: null(),
            };
            let order_by = qdb_order_by_create(&allocator, &desc) as *mut Operator;
            assert!(!order_by.is_null());
            assert_eq!(
                qdb_order_by_push(
                    order_by,
                    0,
                    0,
                    cols.as_ptr(),
                    2,
                    keys.len() as i64,
                    &raw const ids_col,
                    0,
                ),
                NEEDS_INPUT
            );
            assert_eq!(qdb_order_by_finish(order_by, 0), 0);
            finish(order_by);
            assert_eq!(qdb_order_by_rows(order_by), 3);

            buf.fill(0);
            assert_eq!(qdb_order_by_read_locators(order_by, 0, 0, null_mut()), 0);
            assert_eq!(
                qdb_order_by_read_locators(order_by, 0, 1, buf.as_mut_ptr()),
                0
            );
            assert_eq!(
                qdb_order_by_read_locators(order_by, 1, 2, buf[1..].as_mut_ptr()),
                0
            );
            assert_eq!(&buf[..3], &expected_all[..3]);
            assert_eq!(
                qdb_order_by_read_locators(order_by, 3, 1, buf.as_mut_ptr()),
                FAILED_CALL
            );
            qdb_order_by_destroy(order_by);
        }

        assert_eq!(tas.rss_mem_used(), 0);
    }
}
