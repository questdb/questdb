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

//! Software prefetch.
//!
//! Kernels that probe tables larger than the caches work in stages over a
//! chunk of rows: one stage computes all the addresses and prefetches them,
//! the next stage reads them. The loads of a whole chunk are then in flight
//! together instead of one cache miss at a time.

/// Hints the CPU to pull the cache line holding `ptr` into L1 for reading.
///
/// A prefetch never faults, not even on an invalid or dangling address, so
/// this is safe for any pointer value; compute addresses past the end of an
/// allocation with `wrapping_add`, never `add`. Targets other than x86-64
/// and AArch64 get a no-op.
#[inline(always)]
pub fn prefetch_read<T>(ptr: *const T) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: PREFETCHT0 is a hint that cannot fault (SSE is baseline on
    // x86-64). Newer toolchains may treat the intrinsic as safe.
    #[allow(unused_unsafe)]
    unsafe {
        use std::arch::x86_64::{_mm_prefetch, _MM_HINT_T0};
        _mm_prefetch::<_MM_HINT_T0>(ptr as *const i8);
    }
    #[cfg(target_arch = "aarch64")]
    // SAFETY: PRFM is a hint that cannot fault, reads no register other than
    // the address and writes neither memory nor flags.
    unsafe {
        std::arch::asm!(
            "prfm pldl1keep, [{ptr}]",
            ptr = in(reg) ptr,
            options(nostack, preserves_flags, readonly)
        );
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    let _ = ptr;
}

/// [`prefetch_read`] of the address that `address_of` makes of each of `items`, eight at a
/// time: next to no instruction then counts items, where LLVM would leave one or two each.
#[inline(always)]
pub fn prefetch_each<T: Copy, P>(items: &[T], address_of: impl Fn(T) -> *const P) {
    let (eights, rest) = items.as_chunks::<8>();
    for items in eights {
        for &item in items {
            prefetch_read(address_of(item));
        }
    }
    for &item in rest {
        prefetch_read(address_of(item));
    }
}

#[cfg(test)]
mod tests {
    use super::{prefetch_each, prefetch_read};

    #[test]
    fn prefetch_accepts_any_address() {
        let data = [1u64; 4];
        prefetch_read(data.as_ptr());
        prefetch_read(data.as_ptr().wrapping_add(1 << 20));
        prefetch_read(std::ptr::null::<u64>());
        assert_eq!(data[0], 1);
    }

    #[test]
    fn each_item_has_its_hint() {
        use std::cell::RefCell;
        for len in [0usize, 1, 7, 8, 9, 23] {
            let items: Vec<usize> = (0..len).collect();
            let seen = RefCell::new(Vec::new());
            prefetch_each(&items, |item| {
                seen.borrow_mut().push(item);
                std::ptr::without_provenance::<u8>(item)
            });
            assert_eq!(seen.into_inner(), items);
        }
    }
}
