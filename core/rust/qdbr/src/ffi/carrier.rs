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

//! Carrier identity primitive used by Java-side `CarrierLocal`.
//!
//! Stores a small integer per OS thread in a const-initialized
//! `thread_local!`. The exported symbols are bound from Java via
//! the Foreign Function & Memory API (`Linker.Option.critical`) so that
//! C2 cannot fold the lookup with a hoisted `Thread.currentThread()`
//! across `Continuation.yield`/`run` boundaries.

use std::cell::Cell;

use qdb_core::memory_tracker::{
    detach_thread_local, detach_thread_local_if, publish_thread_local, MemoryScope, MemoryTracker,
};

thread_local! {
    static CARRIER_ID: Cell<i32> = const { Cell::new(-1) };
}

#[no_mangle]
pub extern "C" fn qdb_carrier_bind(id: i32) {
    CARRIER_ID.with(|c| c.set(id));
}

#[no_mangle]
pub extern "C" fn qdb_carrier_current() -> i32 {
    CARRIER_ID.with(|c| c.get())
}

/// Adds `bytes` to the tracker, whatever its limits, or takes them off, through the thread-local
/// Resource Group delta, when they are negative.
#[no_mangle]
pub extern "C" fn qdb_memory_tracker_settle(tracker_address: i64, bytes: i64) {
    let Some(tracker) = tracker(tracker_address) else {
        return;
    };
    if bytes == i64::MIN {
        tracker.credit(bytes.unsigned_abs() as usize);
    } else {
        tracker.settle(bytes as isize);
    }
}

/// A zero `tracker_address` detaches whatever binding the thread holds;
/// otherwise only a binding to that tracker and generation is detached.
#[no_mangle]
pub extern "C" fn qdb_memory_tracker_detach(tracker_address: i64, generation: i64) {
    if tracker_address == 0 {
        detach_thread_local();
    } else {
        detach_thread_local_if(tracker_address as usize, generation as usize);
    }
}

/// Charges `bytes` to the tracker. Returns 0 on success, otherwise the code of
/// the breached scope: 1 query, 2 process, 3 group, 4 tracker configuration.
#[no_mangle]
pub extern "C" fn qdb_memory_tracker_try_charge(tracker_address: i64, bytes: i64) -> i32 {
    let Some(tracker) = tracker(tracker_address) else {
        return 4;
    };
    if bytes < 0 {
        return 4;
    }
    match tracker.try_charge(bytes as usize) {
        Ok(()) => 0,
        Err(breach) => match breach.scope {
            MemoryScope::Query => 1,
            MemoryScope::Process => 2,
            MemoryScope::Group => 3,
            MemoryScope::Configuration | MemoryScope::Global => 4,
        },
    }
}

#[no_mangle]
pub extern "C" fn qdb_memory_tracker_publish() {
    publish_thread_local();
}

/// Tracker blocks stay mapped until engine shutdown; Java only passes the
/// address of a live block. Rejects null and misaligned addresses.
fn tracker<'a>(tracker_address: i64) -> Option<&'a MemoryTracker> {
    let addr = tracker_address as usize;
    if addr == 0 || !addr.is_multiple_of(std::mem::align_of::<MemoryTracker>()) {
        return None;
    }
    // SAFETY: caller passes a live `MemoryTracker` block; null and alignment checked above.
    Some(unsafe { &*(addr as *const MemoryTracker) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bind_and_read_round_trip() {
        assert_eq!(qdb_carrier_current(), -1);
        qdb_carrier_bind(7);
        assert_eq!(qdb_carrier_current(), 7);
        qdb_carrier_bind(0);
        assert_eq!(qdb_carrier_current(), 0);
    }

    #[test]
    fn distinct_threads_have_distinct_slots() {
        qdb_carrier_bind(1);
        let other = std::thread::spawn(|| {
            assert_eq!(qdb_carrier_current(), -1);
            qdb_carrier_bind(2);
            qdb_carrier_current()
        })
        .join()
        .unwrap();
        assert_eq!(other, 2);
        assert_eq!(qdb_carrier_current(), 1);
    }

    #[test]
    fn memory_tracker_ffi_rejects_null_misaligned_and_handles_i64_min() {
        // Null and misaligned pointers must not dereference.
        qdb_memory_tracker_settle(0, 128);
        qdb_memory_tracker_settle(1, 128);
        assert_eq!(qdb_memory_tracker_try_charge(0, 128), 4);
        assert_eq!(qdb_memory_tracker_try_charge(1, 128), 4);

        let tracker = MemoryTracker::new();
        let addr = &tracker as *const MemoryTracker as i64;
        // Negative charge must return configuration breach (4) instead of wrapping to huge usize.
        assert_eq!(qdb_memory_tracker_try_charge(addr, -1), 4);
        assert_eq!(qdb_memory_tracker_try_charge(addr, i64::MIN), 4);
        assert_eq!(tracker.used(), 0);

        // `settle(i64::MIN)` credits cleanly after `i64::MAX`.
        qdb_memory_tracker_settle(addr, i64::MAX);
        assert_eq!(tracker.used(), i64::MAX as usize);
        qdb_memory_tracker_settle(addr, i64::MIN);
        qdb_memory_tracker_settle(addr, 1);
        assert_eq!(tracker.used(), 0);
    }
}
