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

//! Bounded size-classed block pool behind [`super::QdbAllocator`].
//!
//! Keeps hot `4 KiB..=4 MiB` native blocks resident across queries so worker
//! threads avoid repeated `mmap`/`munmap` and page-fault storms while bounding
//! retained bytes with a hard process-wide cap, idle decay, and OOM drain.
//! Allocations above `4 MiB` pass through to `Global` so large sparse tables
//! preserve `libc::calloc` OS lazy zero-paging and never starve smaller bins.

use std::alloc::{AllocError, Allocator, Global, Layout};
use std::cell::UnsafeCell;
use std::ptr::{null_mut, NonNull};
#[cfg(all(not(test), not(miri)))]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};
#[cfg(all(not(test), not(miri)))]
use std::sync::Condvar;
use std::sync::{Mutex, OnceLock};
#[cfg(all(not(test), not(miri)))]
use std::time::Duration;
use std::time::Instant;

pub(super) const MIN_POOL_SIZE: usize = 4 * 1024;
pub(super) const MAX_POOL_SIZE: usize = 4 * 1024 * 1024;
pub(super) const MAX_POOL_ALIGN: usize = 4096;
pub(super) const NUM_BINS: usize = 36;

const DEFAULT_MAX_CAP: usize = 512 * 1024 * 1024;
const TLS_MAX_BYTES: usize = 16 * 1024 * 1024;
const TLS_MAX_BLOCK_SIZE: usize = 4 * 1024 * 1024;
const TLS_QUOTA_STEP: usize = 256 * 1024;
const TLS_REFILL_MAX_BLOCK: usize = 256 * 1024;
const TLS_REFILL_EXTRA: usize = 7;
const DEFAULT_IDLE_DECAY_MS: u64 = 3_000;
const DECAY_CHECK_INTERVAL_MS: u64 = 1_000;
/// Maximum block size cached in the bounded large-block cache (`join M4`).
const LARGE_CACHE_MAX_SIZE: usize = 64 * 1024 * 1024;
/// Maximum number of blocks kept in the large-block cache.
const LARGE_CACHE_SLOTS: usize = 16;
/// Idle decay timeout for cached large blocks (> 4 MiB).
const LARGE_CACHE_DECAY_MS: u64 = 2_000;
#[cfg(all(not(miri), target_os = "linux"))]
const THP_MIN_SIZE: usize = 2 * 1024 * 1024;

/// Cache-line-padded wrapper preventing false sharing across global pool counters (`scheduler M9`).
#[repr(align(128))]
struct CachePadded<T>(T);

impl<T> CachePadded<T> {
    const fn new(value: T) -> Self {
        Self(value)
    }
}

impl<T> std::ops::Deref for CachePadded<T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Entry in the bounded cache for large (> 4 MiB) build/table blocks (`join M4`).
struct LargeEntry {
    ptr: NonNull<u8>,
    layout: Layout,
    freed_ms: u64,
}

// SAFETY: Cached large blocks are exclusively owned by `LargeCache`.
unsafe impl Send for LargeEntry {}

struct LargeCache {
    entries: [Option<LargeEntry>; LARGE_CACHE_SLOTS],
    bytes: usize,
}

impl LargeCache {
    const fn new() -> Self {
        Self {
            entries: [const { None }; LARGE_CACHE_SLOTS],
            bytes: 0,
        }
    }
}

/// Exact page-aligned block size for each bin:
/// - Bins 0..4: `4 KiB, 8 KiB, 12 KiB, 16 KiB`
/// - Bins 4..36: 8 octaves (`16 KiB..4 MiB`), 4 sub-bins per doubling
pub(super) const BIN_SIZES: [usize; NUM_BINS] = {
    let mut sizes = [0usize; NUM_BINS];
    let mut i = 0;
    while i < 4 {
        sizes[i] = (i + 1) * 4096;
        i += 1;
    }
    let mut oct = 0;
    while oct < 8 {
        let base = 1usize << (14 + oct);
        let step = base >> 2;
        let mut sub = 0;
        while sub < 4 {
            sizes[4 + oct * 4 + sub] = base + (sub + 1) * step;
            sub += 1;
        }
        oct += 1;
    }
    sizes
};

/// Intrusive header written into the first 16 bytes of a cached block.
/// Every pooled block is at least 4096 bytes and 4096-byte aligned.
#[repr(C)]
struct FreeNode {
    next: *mut FreeNode,
    freed_ms: u64,
}

const _: () = assert!(size_of::<FreeNode>() <= MIN_POOL_SIZE);
const _: () = assert!(align_of::<FreeNode>() <= MAX_POOL_ALIGN);

struct GlobalBin {
    head: *mut FreeNode,
    count: usize,
}

// SAFETY: Blocks in `GlobalBin` are owned exclusively by the pool.
unsafe impl Send for GlobalBin {}

#[repr(align(128))]
struct BinSlot {
    approx_count: AtomicUsize,
    lock: Mutex<GlobalBin>,
}

impl BinSlot {
    const fn new() -> Self {
        Self {
            approx_count: AtomicUsize::new(0),
            lock: Mutex::new(GlobalBin { head: null_mut(), count: 0 }),
        }
    }
}

struct GlobalPool {
    bins: [BinSlot; NUM_BINS],
    /// Bytes currently held across all `bins` (and large-block cache).
    global_bytes: CachePadded<AtomicUsize>,
    /// `global_bytes + tls_reserved_bytes` enforces the strict cap.
    reserved_bytes: CachePadded<AtomicUsize>,
    /// Sum of all live threads' TLS quotas, bounded strictly below `cap` so parked threads
    /// can never lock out the shared global pool (`scheduler F3`).
    tls_reserved_bytes: CachePadded<AtomicUsize>,
    /// Atomic mirror of `large.bytes` so `trim_large_to` and lookups skip locking `self.large`
    /// when the large-block cache is empty.
    large_bytes: CachePadded<AtomicUsize>,
    drain_epoch: CachePadded<AtomicU64>,
    /// Highest `drain_epoch + 1` at which any thread reserved TLS quota, rate-limiting
    /// `drain_epoch` bumps in `trim_to` to at most one while parked threads drain.
    tls_dirty_epoch: CachePadded<AtomicU64>,
    last_decay_ms: CachePadded<AtomicU64>,
    large: Mutex<LargeCache>,
}

impl GlobalPool {
    const fn new() -> Self {
        Self {
            bins: [const { BinSlot::new() }; NUM_BINS],
            global_bytes: CachePadded::new(AtomicUsize::new(0)),
            reserved_bytes: CachePadded::new(AtomicUsize::new(0)),
            tls_reserved_bytes: CachePadded::new(AtomicUsize::new(0)),
            large_bytes: CachePadded::new(AtomicUsize::new(0)),
            drain_epoch: CachePadded::new(AtomicU64::new(0)),
            tls_dirty_epoch: CachePadded::new(AtomicU64::new(0)),
            last_decay_ms: CachePadded::new(AtomicU64::new(0)),
            large: Mutex::new(LargeCache::new()),
        }
    }

    /// Maximum combined TLS quota across all threads for global cap `cap`.
    /// Reserves at least 25% of `cap` for shared global bins when `cap > 2 * TLS_MAX_BYTES`
    /// so many idle threads cannot starve the shared pool (`scheduler F3`).
    #[inline]
    fn max_tls_total(cap: usize) -> usize {
        if cap <= 2 * TLS_MAX_BYTES {
            cap
        } else {
            (cap / 4).saturating_mul(3)
        }
    }

    #[inline]
    fn try_reserve_tls(&self, bytes: usize, cap: usize) -> bool {
        let tls_cap = Self::max_tls_total(cap);
        let mut cur_tls = self.tls_reserved_bytes.load(Ordering::Relaxed);
        loop {
            let Some(next_tls) = cur_tls.checked_add(bytes) else {
                return false;
            };
            if next_tls > tls_cap {
                return false;
            }
            match self.tls_reserved_bytes.compare_exchange_weak(
                cur_tls,
                next_tls,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur_tls = actual,
            }
        }
        if self.try_reserve_exact(bytes, cap) {
            let mark = self.drain_epoch.load(Ordering::Acquire).wrapping_add(1);
            if self.tls_dirty_epoch.load(Ordering::Acquire) < mark {
                self.tls_dirty_epoch.fetch_max(mark, Ordering::AcqRel);
            }
            true
        } else {
            self.tls_reserved_bytes.fetch_sub(bytes, Ordering::AcqRel);
            false
        }
    }

    #[inline]
    fn release_tls_quota(&self, bytes: usize) {
        if bytes > 0 {
            self.tls_reserved_bytes.fetch_sub(bytes, Ordering::AcqRel);
            self.reserved_bytes.fetch_sub(bytes, Ordering::AcqRel);
        }
    }

    #[inline]
    fn try_reserve_exact(&self, bytes: usize, cap: usize) -> bool {
        let mut cur = self.reserved_bytes.load(Ordering::Relaxed);
        loop {
            let Some(next) = cur.checked_add(bytes) else {
                return false;
            };
            if next > cap {
                return false;
            }
            match self.reserved_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
    }

    #[inline]
    fn try_reserve_blocks(&self, count: usize, block_size: usize, cap: usize) -> usize {
        if count == 0 || cap < block_size {
            return 0;
        }
        let mut cur = self.reserved_bytes.load(Ordering::Relaxed);
        loop {
            let room = cap.saturating_sub(cur);
            let take = (room / block_size).min(count);
            if take == 0 {
                return 0;
            }
            let next = cur + take * block_size;
            match self.reserved_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return take,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Pushes a singly-linked chain of `count` nodes into `self.bins[bin]`, respecting `cap`.
    /// Any excess nodes above `cap` are returned to the OS outside any lock.
    unsafe fn push_chain(
        &self,
        bin: usize,
        head: *mut FreeNode,
        count: usize,
        cap: usize,
        now: u64,
        is_notifying_reaper: bool,
    ) {
        let block_size = BIN_SIZES[bin];
        let accepted = self.try_reserve_blocks(count, block_size, cap);
        if accepted == 0 {
            // SAFETY: Caller transferred exclusive ownership of the chain.
            unsafe { os_dealloc_chain(head, bin) };
            return;
        }

        // Stamp timestamps and split into [head..=tail] (accepted) and overflow.
        let mut cur = head;
        let mut tail = head;
        for _ in 0..accepted {
            // SAFETY: `head` has at least `accepted <= count` valid nodes.
            unsafe {
                (*cur).freed_ms = now;
                tail = cur;
                cur = (*cur).next;
            }
        }
        let overflow = cur;
        // SAFETY: `tail` is the last accepted node.
        unsafe { (*tail).next = null_mut() };

        let added = accepted * block_size;
        let slot = &self.bins[bin];
        let prev = {
            let mut guard = slot.lock.lock().unwrap_or_else(|e| e.into_inner());
            // SAFETY: `tail` is valid; link existing global head behind the new batch.
            unsafe { (*tail).next = guard.head };
            guard.head = head;
            guard.count += accepted;
            let prev = self.global_bytes.fetch_add(added, Ordering::SeqCst);
            slot.approx_count.store(guard.count, Ordering::Release);
            prev
        };

        if is_notifying_reaper && prev == 0 {
            maybe_wake_reaper();
        }

        if !overflow.is_null() {
            // SAFETY: Overflow nodes were not linked into `self`.
            unsafe { os_dealloc_chain(overflow, bin) };
        }

        if is_notifying_reaper {
            maybe_lazy_decay(now);
        }
    }

    /// Pops 1 block for the caller plus up to `extra_wanted` blocks for TLS refill.
    /// Returns `(first_block, extra_head, extra_count)`.
    fn pop_batch(
        &self,
        bin: usize,
        extra_wanted: usize,
    ) -> Option<(NonNull<u8>, *mut FreeNode, usize)> {
        let slot = &self.bins[bin];
        if slot.approx_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        let want = 1 + extra_wanted;
        let (head, taken) = {
            let mut guard = slot.lock.lock().unwrap_or_else(|e| e.into_inner());
            if guard.count == 0 {
                return None;
            }
            let take = guard.count.min(want);
            let first = guard.head;
            let mut cur = first;
            let mut prev = first;
            for _ in 0..take {
                prev = cur;
                // SAFETY: `guard.count` tracks the exact chain length.
                cur = unsafe { (*cur).next };
            }
            guard.head = cur;
            guard.count -= take;
            let removed = take * BIN_SIZES[bin];
            self.global_bytes.fetch_sub(removed, Ordering::SeqCst);
            self.reserved_bytes.fetch_sub(removed, Ordering::AcqRel);
            slot.approx_count.store(guard.count, Ordering::Release);
            // SAFETY: `prev` is the last node in the detached batch.
            unsafe { (*prev).next = null_mut() };
            (first, take)
        };

        // SAFETY: `head` is non-null because `taken >= 1`.
        let extra_head = unsafe { (*head).next };
        let ptr = unsafe { NonNull::new_unchecked(head.cast::<u8>()) };
        Some((ptr, extra_head, taken - 1))
    }

    fn drain_large(&self) {
        if self.large_bytes.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut freed: [Option<LargeEntry>; LARGE_CACHE_SLOTS] =
            [const { None }; LARGE_CACHE_SLOTS];
        let mut removed = 0usize;
        {
            let mut guard = self.large.lock().unwrap_or_else(|e| e.into_inner());
            for (dst, slot) in freed.iter_mut().zip(guard.entries.iter_mut()) {
                if let Some(entry) = slot.take() {
                    removed += entry.layout.size();
                    *dst = Some(entry);
                }
            }
            guard.bytes = 0;
            self.large_bytes.store(0, Ordering::Release);
            if removed > 0 {
                self.global_bytes.fetch_sub(removed, Ordering::SeqCst);
                self.reserved_bytes.fetch_sub(removed, Ordering::AcqRel);
            }
        }
        if removed > 0 {
            for entry in freed.into_iter().flatten() {
                // SAFETY: `entry` was exclusively owned by `LargeCache`.
                unsafe { Global.deallocate(entry.ptr, entry.layout) };
            }
        }
    }

    fn trim_large_to(&self, target: usize) {
        if self.large_bytes.0.load(Ordering::Relaxed) == 0
            || self.reserved_bytes.load(Ordering::Acquire) <= target
        {
            return;
        }
        let mut freed: [Option<LargeEntry>; LARGE_CACHE_SLOTS] =
            [const { None }; LARGE_CACHE_SLOTS];
        let mut removed = 0usize;
        {
            let mut guard = self.large.lock().unwrap_or_else(|e| e.into_inner());
            if guard.bytes == 0 {
                return;
            }
            let mut cur = self.reserved_bytes.load(Ordering::Acquire);
            for (dst, slot) in freed.iter_mut().zip(guard.entries.iter_mut()) {
                if cur <= target {
                    break;
                }
                if let Some(entry) = slot.take() {
                    let sz = entry.layout.size();
                    removed += sz;
                    cur = cur.saturating_sub(sz);
                    *dst = Some(entry);
                }
            }
            guard.bytes -= removed;
            if removed > 0 {
                self.large_bytes.store(guard.bytes, Ordering::Release);
                self.global_bytes.fetch_sub(removed, Ordering::SeqCst);
                self.reserved_bytes.fetch_sub(removed, Ordering::AcqRel);
            }
        }
        if removed > 0 {
            for entry in freed.into_iter().flatten() {
                // SAFETY: `entry` was exclusively owned by `LargeCache`.
                unsafe { Global.deallocate(entry.ptr, entry.layout) };
            }
        }
    }

    fn decay_large_older_than(&self, now: u64, max_age_ms: u64) -> usize {
        if self.large_bytes.load(Ordering::Acquire) == 0 {
            return 0;
        }
        let mut freed: [Option<LargeEntry>; LARGE_CACHE_SLOTS] =
            [const { None }; LARGE_CACHE_SLOTS];
        let mut removed = 0usize;
        {
            let mut guard = self.large.lock().unwrap_or_else(|e| e.into_inner());
            if guard.bytes == 0 {
                return 0;
            }
            for (dst, slot) in freed.iter_mut().zip(guard.entries.iter_mut()) {
                if slot
                    .as_ref()
                    .is_some_and(|e| now.saturating_sub(e.freed_ms) >= max_age_ms)
                {
                    if let Some(entry) = slot.take() {
                        let sz = entry.layout.size();
                        removed += sz;
                        *dst = Some(entry);
                    }
                }
            }
            guard.bytes -= removed;
            if removed > 0 {
                self.large_bytes.store(guard.bytes, Ordering::Release);
                self.global_bytes.fetch_sub(removed, Ordering::SeqCst);
                self.reserved_bytes.fetch_sub(removed, Ordering::AcqRel);
            }
        }
        if removed > 0 {
            for entry in freed.into_iter().flatten() {
                // SAFETY: `entry` was exclusively owned by `LargeCache`.
                unsafe { Global.deallocate(entry.ptr, entry.layout) };
            }
        }
        removed
    }

    fn pop_large(&self, layout: Layout) -> Option<NonNull<u8>> {
        if self.large_bytes.load(Ordering::Acquire) == 0 {
            return None;
        }
        let mut guard = self.large.lock().unwrap_or_else(|e| e.into_inner());
        if guard.bytes == 0 {
            return None;
        }
        for slot in guard.entries.iter_mut() {
            if slot.as_ref().is_some_and(|e| e.layout == layout) {
                if let Some(entry) = slot.take() {
                    let sz = entry.layout.size();
                    guard.bytes -= sz;
                    self.large_bytes.store(guard.bytes, Ordering::Release);
                    self.global_bytes.fetch_sub(sz, Ordering::SeqCst);
                    self.reserved_bytes.fetch_sub(sz, Ordering::AcqRel);
                    return Some(entry.ptr);
                }
            }
        }
        None
    }

    unsafe fn push_large(
        &self,
        ptr: NonNull<u8>,
        layout: Layout,
        cap: usize,
        now: u64,
        is_notifying_reaper: bool,
    ) {
        let sz = layout.size();
        // Bound large-block cache to at most 25% of global cap so it never crowds out <= 4 MiB bins.
        let large_cap = (cap / 4).min(128 * 1024 * 1024);
        if sz > large_cap {
            // SAFETY: Caller transferred ownership of `ptr`.
            unsafe { Global.deallocate(ptr, layout) };
            return;
        }
        let mut evicted: [Option<LargeEntry>; LARGE_CACHE_SLOTS] =
            [const { None }; LARGE_CACHE_SLOTS];
        let mut evict_len = 0usize;
        let mut drop_incoming = false;
        let prev = {
            let mut guard = self.large.lock().unwrap_or_else(|e| e.into_inner());
            // Evict oldest cached entries until `sz` fits both `large_cap` and a free slot.
            while guard.bytes.saturating_add(sz) > large_cap
                || guard.entries.iter().all(Option::is_some)
            {
                let oldest = guard
                    .entries
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, e)| e.as_ref().map(|entry| (idx, entry.freed_ms)))
                    .min_by_key(|&(_, ts)| ts)
                    .map(|(idx, _)| idx);
                let Some(idx) = oldest else {
                    break;
                };
                if let Some(old) = guard.entries[idx].take() {
                    let old_sz = old.layout.size();
                    guard.bytes -= old_sz;
                    self.global_bytes.fetch_sub(old_sz, Ordering::SeqCst);
                    self.reserved_bytes.fetch_sub(old_sz, Ordering::AcqRel);
                    evicted[evict_len] = Some(old);
                    evict_len += 1;
                }
            }
            let prev =
                if guard.bytes.saturating_add(sz) <= large_cap && self.try_reserve_exact(sz, cap) {
                    if let Some(target) = guard.entries.iter().position(Option::is_none) {
                        guard.entries[target] = Some(LargeEntry { ptr, layout, freed_ms: now });
                        guard.bytes += sz;
                        Some(self.global_bytes.fetch_add(sz, Ordering::SeqCst))
                    } else {
                        self.reserved_bytes.fetch_sub(sz, Ordering::AcqRel);
                        drop_incoming = true;
                        None
                    }
                } else {
                    drop_incoming = true;
                    None
                };
            self.large_bytes.store(guard.bytes, Ordering::Release);
            prev
        };
        for entry in evicted.into_iter().flatten() {
            // SAFETY: `entry` was exclusively owned by `LargeCache`.
            unsafe { Global.deallocate(entry.ptr, entry.layout) };
        }
        if drop_incoming {
            // SAFETY: Caller transferred ownership of `ptr`.
            unsafe { Global.deallocate(ptr, layout) };
            return;
        }
        if is_notifying_reaper {
            if prev == Some(0) {
                maybe_wake_reaper();
            }
            maybe_lazy_decay(now);
        }
    }

    fn drain_global(&self) {
        self.drain_epoch.fetch_add(1, Ordering::AcqRel);
        self.drain_large();
        for bin in 0..NUM_BINS {
            let slot = &self.bins[bin];
            if slot.approx_count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let (head, count) = {
                let mut guard = slot.lock.lock().unwrap_or_else(|e| e.into_inner());
                let head = guard.head;
                let count = guard.count;
                if count > 0 {
                    guard.head = null_mut();
                    guard.count = 0;
                    let removed = count * BIN_SIZES[bin];
                    self.global_bytes.fetch_sub(removed, Ordering::SeqCst);
                    self.reserved_bytes.fetch_sub(removed, Ordering::AcqRel);
                    slot.approx_count.store(0, Ordering::Release);
                }
                (head, count)
            };
            if count > 0 {
                // SAFETY: Detached nodes are exclusively owned here.
                unsafe { os_dealloc_chain(head, bin) };
            }
        }
    }

    /// Bumps `drain_epoch` at most once per dirty epoch while threads hold TLS reservations.
    /// Returns `Some(new_epoch)` if this call advanced `drain_epoch`, or `None` if no TLS
    /// reservations exist or the current epoch was already signaled.
    #[inline]
    fn try_bump_drain_epoch_for_trim(&self) -> Option<u64> {
        if self.tls_reserved_bytes.load(Ordering::Acquire) == 0 {
            return None;
        }
        let cur = self.drain_epoch.load(Ordering::Acquire);
        if self.tls_dirty_epoch.load(Ordering::Acquire) > cur
            && self
                .drain_epoch
                .compare_exchange(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            Some(cur + 1)
        } else {
            None
        }
    }

    fn trim_global_to(&self, target: usize) {
        if self.global_bytes.load(Ordering::Acquire) == 0 {
            return;
        }
        self.trim_large_to(target);
        for bin in (0..NUM_BINS).rev() {
            let cur = self.reserved_bytes.load(Ordering::Acquire);
            if cur <= target || self.global_bytes.load(Ordering::Acquire) == 0 {
                break;
            }
            let slot = &self.bins[bin];
            if slot.approx_count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let block_size = BIN_SIZES[bin];
            let need_blocks = (cur - target).div_ceil(block_size);
            let (head, taken) = {
                let mut guard = slot.lock.lock().unwrap_or_else(|e| e.into_inner());
                if guard.count == 0 {
                    continue;
                }
                let take = guard.count.min(need_blocks);
                let first = guard.head;
                let mut cur_node = first;
                let mut prev = first;
                for _ in 0..take {
                    prev = cur_node;
                    // SAFETY: `guard.count` matches chain length.
                    cur_node = unsafe { (*cur_node).next };
                }
                guard.head = cur_node;
                guard.count -= take;
                let removed = take * block_size;
                self.global_bytes.fetch_sub(removed, Ordering::SeqCst);
                self.reserved_bytes.fetch_sub(removed, Ordering::AcqRel);
                slot.approx_count.store(guard.count, Ordering::Release);
                // SAFETY: `prev` is the last node in the detached batch.
                unsafe { (*prev).next = null_mut() };
                (first, take)
            };
            if taken > 0 {
                // SAFETY: Detached nodes are exclusively owned here.
                unsafe { os_dealloc_chain(head, bin) };
            }
        }
    }

    fn decay_older_than(&self, now: u64, max_age_ms: u64) -> usize {
        if self.global_bytes.load(Ordering::Acquire) == 0 {
            return 0;
        }
        let mut total_freed =
            self.decay_large_older_than(now, max_age_ms.min(LARGE_CACHE_DECAY_MS));
        for bin in 0..NUM_BINS {
            let slot = &self.bins[bin];
            if slot.approx_count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let (expired_head, expired_count) = {
                let mut guard = slot.lock.lock().unwrap_or_else(|e| e.into_inner());
                if guard.count == 0 {
                    continue;
                }
                let mut prev: *mut FreeNode = null_mut();
                let mut cur = guard.head;
                let mut kept = 0usize;
                while !cur.is_null() {
                    // SAFETY: `cur` is a valid node owned by `guard`.
                    let freed_ms = unsafe { (*cur).freed_ms };
                    if now.saturating_sub(freed_ms) >= max_age_ms {
                        break;
                    }
                    prev = cur;
                    // SAFETY: `cur` is valid.
                    cur = unsafe { (*cur).next };
                    kept += 1;
                }
                if cur.is_null() {
                    continue;
                }
                let expired_count = guard.count - kept;
                if prev.is_null() {
                    guard.head = null_mut();
                } else {
                    // SAFETY: `prev` is a valid kept node.
                    unsafe { (*prev).next = null_mut() };
                }
                guard.count = kept;
                let removed = expired_count * BIN_SIZES[bin];
                self.global_bytes.fetch_sub(removed, Ordering::SeqCst);
                self.reserved_bytes.fetch_sub(removed, Ordering::AcqRel);
                slot.approx_count.store(kept, Ordering::Release);
                (cur, expired_count)
            };
            if expired_count > 0 {
                let removed = expired_count * BIN_SIZES[bin];
                // SAFETY: Detached tail is exclusively owned here.
                unsafe { os_dealloc_chain(expired_head, bin) };
                total_freed += removed;
            }
        }
        if total_freed > 0 && self.global_bytes.load(Ordering::SeqCst) == 0 {
            self.drain_epoch.fetch_add(1, Ordering::AcqRel);
        }
        total_freed
    }
}

static POOL: GlobalPool = GlobalPool::new();

/// 0 = uninitialized, 1 = enabled, 2 = bypassed (`QUESTDB_BLOCK_POOL_MAX_BYTES=0`).
static INIT_STATE: AtomicU8 = AtomicU8::new(0);
static MAX_BYTES: AtomicUsize = AtomicUsize::new(0);
static IDLE_DECAY_MS: AtomicU64 = AtomicU64::new(DEFAULT_IDLE_DECAY_MS);
static START_TIME: OnceLock<Instant> = OnceLock::new();

#[cfg(all(not(test), not(miri)))]
static REAPER_ACTIVE: AtomicBool = AtomicBool::new(false);
#[cfg(all(not(test), not(miri)))]
static REAPER: OnceLock<(Mutex<()>, Condvar)> = OnceLock::new();

#[inline(always)]
fn is_bypassed() -> bool {
    match INIT_STATE.load(Ordering::Acquire) {
        1 => false,
        2 => true,
        _ => init_config(),
    }
}

#[cold]
fn init_config() -> bool {
    let _ = START_TIME.get_or_init(Instant::now);
    let env_cap = std::env::var("QUESTDB_BLOCK_POOL_MAX_BYTES")
        .ok()
        .and_then(|s| parse_byte_size(s.trim()));
    if let Some(ms) = std::env::var("QUESTDB_BLOCK_POOL_DECAY_MS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
    {
        IDLE_DECAY_MS.store(ms, Ordering::Relaxed);
    }
    let cap = env_cap.unwrap_or_else(default_cap_bytes);
    if env_cap == Some(0) {
        let _ = INIT_STATE.compare_exchange(0, 2, Ordering::AcqRel, Ordering::Acquire);
    } else {
        let _ = MAX_BYTES.compare_exchange(0, cap, Ordering::AcqRel, Ordering::Relaxed);
        let _ = INIT_STATE.compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire);
    }
    INIT_STATE.load(Ordering::Acquire) == 2
}

fn parse_byte_size(s: &str) -> Option<usize> {
    if s.is_empty() {
        return None;
    }
    let (num, mult) = match s.as_bytes().last().copied()? {
        b'k' | b'K' => (&s[..s.len() - 1], 1024usize),
        b'm' | b'M' => (&s[..s.len() - 1], 1024 * 1024),
        b'g' | b'G' => (&s[..s.len() - 1], 1024 * 1024 * 1024),
        _ => (s, 1usize),
    };
    num.parse::<usize>().ok()?.checked_mul(mult)
}

fn default_cap_bytes() -> usize {
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    let max_cap = DEFAULT_MAX_CAP.max(cpus.saturating_mul(2 * TLS_MAX_BYTES));
    let phys = physical_memory_bytes();
    if phys == 0 {
        max_cap / 2
    } else {
        (phys / 10).min(max_cap)
    }
}

fn physical_memory_bytes() -> usize {
    #[cfg(miri)]
    {
        64 * 1024 * 1024
    }
    #[cfg(all(not(miri), target_os = "macos"))]
    {
        let mut mib = [libc::CTL_HW, libc::HW_MEMSIZE];
        let mut mem: u64 = 0;
        let mut len = size_of::<u64>();
        // SAFETY: `mib` has 2 elements and `mem` has `len` bytes.
        let rc = unsafe {
            libc::sysctl(
                mib.as_mut_ptr(),
                2,
                (&raw mut mem).cast(),
                &raw mut len,
                null_mut(),
                0,
            )
        };
        if rc == 0 && len == size_of::<u64>() {
            usize::try_from(mem).unwrap_or(usize::MAX)
        } else {
            0
        }
    }
    #[cfg(all(not(miri), any(target_os = "linux", target_os = "freebsd")))]
    {
        // SAFETY: `sysconf` has no preconditions.
        let pages = unsafe { libc::sysconf(libc::_SC_PHYS_PAGES) };
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let host = if pages > 0 && page_size > 0 {
            (pages as usize).saturating_mul(page_size as usize)
        } else {
            0
        };
        #[cfg(target_os = "linux")]
        {
            let cgroup = cgroup_memory_limit_bytes();
            match (host, cgroup) {
                (0, Some(cg)) => cg,
                (h, Some(cg)) => h.min(cg),
                (h, None) => h,
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            host
        }
    }
    #[cfg(all(
        not(miri),
        not(any(target_os = "macos", target_os = "freebsd", target_os = "linux"))
    ))]
    {
        0
    }
}

#[cfg(all(not(miri), target_os = "linux"))]
fn cgroup_memory_limit_bytes() -> Option<usize> {
    for path in [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ] {
        if let Ok(content) = std::fs::read_to_string(path) {
            let trimmed = content.trim();
            if let Ok(val) = trimmed.parse::<u64>() {
                if val > 0 && val < (1u64 << 60) {
                    return usize::try_from(val).ok();
                }
            }
        }
    }
    None
}

#[inline]
fn now_ms() -> u64 {
    let start = START_TIME.get_or_init(Instant::now);
    start.elapsed().as_millis() as u64
}

#[inline]
pub(super) fn bin_of(size: usize) -> Option<usize> {
    if !(MIN_POOL_SIZE..=MAX_POOL_SIZE).contains(&size) {
        return None;
    }
    let s = size - 1;
    if s < 16_384 {
        Some(s >> 12)
    } else {
        let exp = (usize::BITS - 1 - s.leading_zeros()) as usize;
        let sub = (s >> (exp - 2)) & 3;
        Some(4 + (exp - 14) * 4 + sub)
    }
}

#[cfg(test)]
#[inline]
const fn bin_size(bin: usize) -> usize {
    BIN_SIZES[bin]
}

#[inline]
const fn bin_layout(bin: usize) -> Layout {
    // SAFETY: Every `BIN_SIZES[bin]` is a non-zero multiple of `MAX_POOL_ALIGN` <= 4 MiB.
    unsafe { Layout::from_size_align_unchecked(BIN_SIZES[bin], MAX_POOL_ALIGN) }
}

#[inline]
pub(super) fn pool_bin(layout: Layout) -> Option<usize> {
    if is_bypassed() || layout.align() > MAX_POOL_ALIGN {
        return None;
    }
    bin_of(layout.size())
}

#[inline]
fn clamp_cap(cap: usize, rss_mem_limit: usize) -> usize {
    if rss_mem_limit > 0 {
        cap.min(rss_mem_limit / 4)
    } else {
        cap
    }
}

#[inline]
fn effective_cap(rss_mem_limit: usize) -> usize {
    clamp_cap(MAX_BYTES.load(Ordering::Acquire), rss_mem_limit)
}

#[inline]
fn tls_limit(cap: usize) -> usize {
    ((cap / 8) & !(MIN_POOL_SIZE - 1)).min(TLS_MAX_BYTES)
}

#[inline]
pub(super) fn reserved_bytes() -> usize {
    POOL.reserved_bytes.load(Ordering::Acquire)
}

#[inline]
pub(super) fn has_cached_bytes() -> bool {
    POOL.reserved_bytes.load(Ordering::Acquire) > 0
}

/// Applies `MADV_HUGEPAGE` on Linux for any allocation `>= 2 MiB` (`join M4`), page-aligning the
/// interior range up so allocator headers (e.g. glibc `mmap_base + 16`) never fail with `EINVAL`.
#[inline]
pub(super) fn advise_hugepage(ptr: NonNull<u8>, size: usize) {
    #[cfg(all(not(miri), target_os = "linux"))]
    if size >= THP_MIN_SIZE {
        let addr = ptr.as_ptr() as usize;
        let start = (addr + 4095) & !4095;
        let end = addr.saturating_add(size);
        if end > start {
            let aligned_len = end - start;
            if aligned_len >= 4096 {
                // SAFETY: `[start, start + aligned_len)` lies inside `[ptr, ptr + size)` and
                // `start` is 4096-byte page-aligned; `madvise` is a best-effort kernel hint.
                unsafe {
                    libc::madvise(start as *mut libc::c_void, aligned_len, libc::MADV_HUGEPAGE);
                }
            }
        }
    }
    #[cfg(not(all(not(miri), target_os = "linux")))]
    let _ = (ptr, size);
}

#[inline]
fn os_alloc(bin: usize, is_zeroed: bool) -> Result<NonNull<u8>, AllocError> {
    let layout = bin_layout(bin);
    let raw = global_alloc_with_retry(|| {
        if is_zeroed {
            Global.allocate_zeroed(layout)
        } else {
            Global.allocate(layout)
        }
    })?;
    let ptr = raw.cast::<u8>();
    advise_hugepage(ptr, BIN_SIZES[bin]);
    Ok(ptr)
}

#[inline]
pub(super) fn is_large_cacheable(layout: Layout) -> bool {
    !is_bypassed()
        && layout.size() > MAX_POOL_SIZE
        && layout.size() <= LARGE_CACHE_MAX_SIZE
        && layout.align() <= MAX_POOL_ALIGN
}

#[inline]
pub(super) fn try_pop_large(
    layout: Layout,
    requested_size: usize,
    is_zeroed: bool,
) -> Option<NonNull<[u8]>> {
    if !is_large_cacheable(layout) {
        return None;
    }
    let ptr = POOL.pop_large(layout)?;
    if is_zeroed {
        // SAFETY: `ptr` is valid for `layout.size() >= requested_size` bytes.
        unsafe { ptr.as_ptr().write_bytes(0, requested_size) };
    }
    Some(NonNull::slice_from_raw_parts(ptr, requested_size))
}

#[inline]
pub(super) unsafe fn free_large(
    ptr: NonNull<u8>,
    layout: Layout,
    rss_mem_limit: usize,
    rss_headroom: usize,
) {
    if !is_large_cacheable(layout) {
        // SAFETY: Caller owns `ptr` with `layout`.
        unsafe { Global.deallocate(ptr, layout) };
        return;
    }
    let cap = effective_cap(rss_mem_limit).min(rss_headroom);
    // SAFETY: Caller transferred ownership of `ptr`.
    unsafe { POOL.push_large(ptr, layout, cap, now_ms(), true) };
}

#[inline]
unsafe fn os_dealloc(ptr: NonNull<u8>, bin: usize) {
    // SAFETY: All blocks in `bin` are backed by `Global` with `bin_layout(bin)`.
    unsafe { Global.deallocate(ptr, bin_layout(bin)) };
}

unsafe fn os_dealloc_chain(mut head: *mut FreeNode, bin: usize) {
    while !head.is_null() {
        // SAFETY: Each node in the chain is owned exclusively by the pool.
        let next = unsafe { (*head).next };
        // SAFETY: `head` is non-null and backed by `bin_layout(bin)`.
        unsafe { os_dealloc(NonNull::new_unchecked(head.cast::<u8>()), bin) };
        head = next;
    }
}

#[inline]
pub(super) fn global_alloc_with_retry<F>(mut f: F) -> Result<NonNull<[u8]>, AllocError>
where
    F: FnMut() -> Result<NonNull<[u8]>, AllocError>,
{
    match f() {
        Ok(ptr) => Ok(ptr),
        Err(err) => {
            if has_cached_bytes() {
                drain_all();
                f()
            } else {
                Err(err)
            }
        }
    }
}

#[derive(Copy, Clone)]
struct TlsBin {
    head: *mut FreeNode,
    count: usize,
}

impl TlsBin {
    const EMPTY: Self = Self { head: null_mut(), count: 0 };
}

struct TlsCache {
    bins: [TlsBin; NUM_BINS],
    bytes: usize,
    quota: usize,
    epoch: u64,
    last_cap: usize,
}

impl TlsCache {
    const fn new() -> Self {
        Self {
            bins: [TlsBin::EMPTY; NUM_BINS],
            bytes: 0,
            quota: 0,
            epoch: 0,
            last_cap: usize::MAX,
        }
    }

    #[inline]
    fn sync_epoch(&mut self, pool: &GlobalPool) {
        let epoch = pool.drain_epoch.load(Ordering::Acquire);
        if self.epoch != epoch {
            self.flush_to_os(pool);
            self.epoch = epoch;
        }
    }

    #[cold]
    fn flush_to_os(&mut self, pool: &GlobalPool) {
        for (bin, slot) in self.bins.iter_mut().enumerate() {
            let head = slot.head;
            if !head.is_null() {
                *slot = TlsBin::EMPTY;
                // SAFETY: All nodes in `head` belong exclusively to this TLS cache.
                unsafe { os_dealloc_chain(head, bin) };
            }
        }
        self.bytes = 0;
        if self.quota > 0 {
            pool.release_tls_quota(self.quota);
            self.quota = 0;
        }
    }

    fn flush_to_global(
        &mut self,
        pool: &GlobalPool,
        cap: usize,
        now: u64,
        is_notifying_reaper: bool,
    ) {
        if self.quota > 0 {
            pool.release_tls_quota(self.quota);
            self.quota = 0;
        }
        for (bin, slot) in self.bins.iter_mut().enumerate() {
            if slot.count == 0 {
                continue;
            }
            let head = slot.head;
            let count = slot.count;
            *slot = TlsBin::EMPTY;
            // SAFETY: All nodes in `head` belong exclusively to this TLS cache.
            unsafe { pool.push_chain(bin, head, count, cap, now, is_notifying_reaper) };
        }
        self.bytes = 0;
    }

    /// Thread-exit flush: discards blocks directly to OS if a drain occurred since last
    /// access, otherwise transfers them to `pool` respecting both `max_cap` and `self.last_cap`.
    fn flush_on_exit(&mut self, pool: &GlobalPool, max_cap: usize, now: u64) {
        if self.bytes == 0 && self.quota == 0 {
            return;
        }
        if self.epoch != pool.drain_epoch.load(Ordering::Acquire) {
            self.flush_to_os(pool);
            return;
        }
        let cap = max_cap.min(self.last_cap);
        self.flush_to_global(pool, cap, now, false);
    }

    #[inline]
    fn pop(&mut self, pool: &GlobalPool, bin: usize) -> Option<NonNull<u8>> {
        let block_size = BIN_SIZES[bin];
        self.sync_epoch(pool);
        let slot = &mut self.bins[bin];
        if !slot.head.is_null() {
            let node = slot.head;
            // SAFETY: `node` is owned exclusively by this TLS cache.
            slot.head = unsafe { (*node).next };
            slot.count -= 1;
            self.bytes -= block_size;
            // SAFETY: `node` is non-null.
            return Some(unsafe { NonNull::new_unchecked(node.cast::<u8>()) });
        }
        // Refill TLS in one lock when global has blocks for small/medium bins.
        let extra_wanted = if block_size <= TLS_REFILL_MAX_BLOCK && self.quota > self.bytes {
            ((self.quota - self.bytes) / block_size).min(TLS_REFILL_EXTRA)
        } else {
            0
        };
        let (ptr, extra_head, extra_count) = pool.pop_batch(bin, extra_wanted)?;
        if extra_count > 0 {
            slot.head = extra_head;
            slot.count = extra_count;
            self.bytes += extra_count * block_size;
        }
        Some(ptr)
    }

    #[inline]
    unsafe fn push(
        &mut self,
        pool: &GlobalPool,
        ptr: NonNull<u8>,
        bin: usize,
        cap: usize,
        now: Option<u64>,
        is_notifying_reaper: bool,
    ) {
        let block_size = BIN_SIZES[bin];
        let t_limit = tls_limit(cap);
        let node = ptr.as_ptr().cast::<FreeNode>();
        self.last_cap = cap;
        self.sync_epoch(pool);
        if self.quota > t_limit && self.bytes <= t_limit {
            let excess = self.quota - t_limit;
            pool.release_tls_quota(excess);
            self.quota = t_limit;
        }
        let bin_cap_bytes = (t_limit / 2).max(block_size);
        let slot = &mut self.bins[bin];
        let has_bin_room = (slot.count + 1) * block_size <= bin_cap_bytes;

        // Fast path: 0 atomics, 0 locks, 0 clock reads.
        let allowed_tls = self.quota.min(t_limit);
        if has_bin_room && self.bytes + block_size <= allowed_tls {
            // SAFETY: `node` is exclusively owned and 4096-byte aligned.
            unsafe { (*node).next = slot.head };
            slot.head = node;
            slot.count += 1;
            self.bytes += block_size;
            return;
        }

        // Expand TLS quota if room remains below `t_limit`, global `cap`, and TLS total budget.
        if has_bin_room && self.quota < t_limit {
            let want = block_size.max(TLS_QUOTA_STEP).min(t_limit - self.quota);
            let reserve = if pool.try_reserve_tls(want, cap) {
                want
            } else if want > block_size && pool.try_reserve_tls(block_size, cap) {
                block_size
            } else {
                0
            };
            if reserve > 0 {
                self.quota += reserve;
                if self.bytes + block_size <= self.quota.min(t_limit) {
                    // SAFETY: `node` is exclusively owned.
                    unsafe { (*node).next = slot.head };
                    slot.head = node;
                    slot.count += 1;
                    self.bytes += block_size;
                    return;
                }
            }
        }

        // Cap already full: free straight to OS without churning warm TLS.
        if pool
            .reserved_bytes
            .load(Ordering::Relaxed)
            .saturating_add(block_size)
            > cap
        {
            // SAFETY: `ptr` is owned by caller.
            unsafe { os_dealloc(ptr, bin) };
            return;
        }

        // Spill half of this TLS bin + the incoming block to Global in one batch.
        let spill_from_tls = slot.count / 2;
        // SAFETY: `node` is valid.
        unsafe { (*node).next = null_mut() };
        let (chain_head, chain_count) = if spill_from_tls > 0 {
            let first = slot.head;
            let mut cur = first;
            let mut prev = first;
            for _ in 0..spill_from_tls {
                prev = cur;
                // SAFETY: `slot.count` tracks chain length.
                cur = unsafe { (*cur).next };
            }
            slot.head = cur;
            slot.count -= spill_from_tls;
            self.bytes -= spill_from_tls * block_size;
            // SAFETY: `prev` is the last spilled node.
            unsafe { (*prev).next = node };
            (first, spill_from_tls + 1)
        } else {
            (node, 1)
        };
        let ts = now.unwrap_or_else(now_ms);
        // SAFETY: `chain_head` holds `chain_count` exclusively owned nodes.
        unsafe { pool.push_chain(bin, chain_head, chain_count, cap, ts, is_notifying_reaper) };
    }
}

impl Drop for TlsCache {
    fn drop(&mut self) {
        if self.bytes == 0 && self.quota == 0 {
            return;
        }
        self.flush_on_exit(&POOL, MAX_BYTES.load(Ordering::Acquire), now_ms());
        if POOL.global_bytes.load(Ordering::Acquire) > 0 {
            notify_reaper_if_running();
        }
    }
}

thread_local! {
    static TLS_CACHE: UnsafeCell<TlsCache> = const { UnsafeCell::new(TlsCache::new()) };
}

#[inline]
fn try_pop_cached(bin: usize) -> Option<NonNull<u8>> {
    let block_size = BIN_SIZES[bin];
    if block_size <= TLS_MAX_BLOCK_SIZE {
        if let Ok(hit) = TLS_CACHE.try_with(|cell| {
            // SAFETY: Thread-local access; no re-entrancy within `block_pool`.
            let tls = unsafe { &mut *cell.get() };
            tls.pop(&POOL, bin)
        }) {
            return hit;
        }
    }
    POOL.pop_batch(bin, 0).map(|(ptr, _, _)| ptr)
}

#[inline]
pub(super) fn alloc(
    bin: usize,
    requested_size: usize,
    is_zeroed: bool,
) -> Result<NonNull<[u8]>, AllocError> {
    if let Some(ptr) = try_pop_cached(bin) {
        if is_zeroed {
            // SAFETY: `ptr` is valid for `BIN_SIZES[bin] >= requested_size` bytes.
            unsafe { ptr.as_ptr().write_bytes(0, requested_size) };
        }
        return Ok(NonNull::slice_from_raw_parts(ptr, requested_size));
    }
    let ptr = os_alloc(bin, is_zeroed)?;
    Ok(NonNull::slice_from_raw_parts(ptr, requested_size))
}

#[inline]
pub(super) fn alloc_for_grow(
    bin: usize,
    old_size: usize,
    new_size: usize,
    is_zeroed: bool,
) -> Result<NonNull<[u8]>, AllocError> {
    if !is_zeroed {
        return alloc(bin, new_size, false);
    }
    if let Some(ptr) = try_pop_cached(bin) {
        // Only zero the newly exposed tail; caller copies `0..old_size` right after.
        // SAFETY: `ptr` is valid for `new_size` bytes and `new_size > old_size`.
        unsafe {
            ptr.as_ptr()
                .add(old_size)
                .write_bytes(0, new_size - old_size)
        };
        return Ok(NonNull::slice_from_raw_parts(ptr, new_size));
    }
    let ptr = os_alloc(bin, true)?;
    Ok(NonNull::slice_from_raw_parts(ptr, new_size))
}

#[inline]
pub(super) unsafe fn free(ptr: NonNull<u8>, bin: usize, rss_mem_limit: usize, rss_headroom: usize) {
    let block_size = BIN_SIZES[bin];
    let cap = effective_cap(rss_mem_limit).min(rss_headroom);
    if cap < block_size {
        // SAFETY: Caller owns `ptr` with `bin_layout(bin)`.
        unsafe { os_dealloc(ptr, bin) };
        return;
    }

    let t_limit = tls_limit(cap);
    if block_size <= TLS_MAX_BLOCK_SIZE && t_limit >= block_size {
        let handled = TLS_CACHE.try_with(|cell| {
            // SAFETY: Thread-local access; no re-entrancy within `block_pool`.
            let tls = unsafe { &mut *cell.get() };
            // SAFETY: Caller transferred ownership of `ptr`.
            unsafe { tls.push(&POOL, ptr, bin, cap, None, true) };
        });
        if handled.is_ok() {
            return;
        }
    }

    let node = ptr.as_ptr().cast::<FreeNode>();
    // SAFETY: `node` is exclusively owned.
    unsafe { (*node).next = null_mut() };
    // SAFETY: Single-node chain.
    unsafe { POOL.push_chain(bin, node, 1, cap, now_ms(), true) };
}

/// Returns the calling thread's warm TLS blocks to the shared global pool and releases its TLS
/// quota so idle/parked workers do not pin shared capacity (`scheduler F3`).
pub fn release_tls_reserve() {
    let _ = TLS_CACHE.try_with(|cell| {
        // SAFETY: Thread-local access.
        let tls = unsafe { &mut *cell.get() };
        if tls.bytes == 0 && tls.quota == 0 {
            return;
        }
        let max_cap = MAX_BYTES.load(Ordering::Acquire);
        let cap = max_cap.min(tls.last_cap);
        if tls.epoch != POOL.drain_epoch.load(Ordering::Acquire) {
            tls.flush_to_os(&POOL);
            tls.epoch = POOL.drain_epoch.load(Ordering::Acquire);
        } else {
            tls.flush_to_global(&POOL, cap, now_ms(), true);
        }
    });
}

/// Drains the calling thread's TLS cache and all global bins back to the OS, and
/// bumps `drain_epoch` so other threads flush their TLS caches on next access.
pub fn drain_all() {
    POOL.drain_global();
    let _ = TLS_CACHE.try_with(|cell| {
        // SAFETY: Thread-local access.
        let tls = unsafe { &mut *cell.get() };
        tls.flush_to_os(&POOL);
        tls.epoch = POOL.drain_epoch.load(Ordering::Acquire);
    });
}

/// Evicts cached blocks (global largest bins first, then calling thread's TLS, then other
/// threads via `drain_epoch` at most once per dirty epoch only if still above `target`)
/// until `reserved_bytes <= target`.
pub(super) fn trim_to(target: usize) {
    POOL.trim_global_to(target);
    if POOL.reserved_bytes.load(Ordering::Acquire) > target {
        let _ = TLS_CACHE.try_with(|cell| {
            // SAFETY: Thread-local access.
            let tls = unsafe { &mut *cell.get() };
            if tls.bytes > 0 || tls.quota > 0 {
                tls.flush_to_os(&POOL);
            }
            tls.epoch = POOL.drain_epoch.load(Ordering::Acquire);
        });
        if POOL.reserved_bytes.load(Ordering::Acquire) > target {
            if let Some(new_epoch) = POOL.try_bump_drain_epoch_for_trim() {
                let _ = TLS_CACHE.try_with(|cell| {
                    // SAFETY: Thread-local access.
                    let tls = unsafe { &mut *cell.get() };
                    tls.epoch = new_epoch;
                });
            }
        }
    }
}

fn maybe_lazy_decay(now: u64) {
    let decay_ms = IDLE_DECAY_MS.load(Ordering::Relaxed);
    if decay_ms == 0 {
        return;
    }
    let last = POOL.last_decay_ms.load(Ordering::Relaxed);
    if now.saturating_sub(last) < DECAY_CHECK_INTERVAL_MS {
        return;
    }
    if POOL
        .last_decay_ms
        .compare_exchange(last, now, Ordering::AcqRel, Ordering::Relaxed)
        .is_ok()
    {
        POOL.decay_older_than(now, decay_ms);
    }
}

/// Releases global blocks idle for at least `max_age_ms` relative to `now`.
#[cfg(all(not(test), not(miri)))]
fn decay_older_than(now: u64, max_age_ms: u64) -> usize {
    POOL.decay_older_than(now, max_age_ms)
}

#[cfg(all(not(test), not(miri)))]
fn maybe_wake_reaper() {
    if IDLE_DECAY_MS.load(Ordering::Relaxed) == 0 || REAPER_ACTIVE.load(Ordering::SeqCst) {
        return;
    }
    let pair = REAPER.get_or_init(|| {
        let pair = (Mutex::new(()), Condvar::new());
        let _ = std::thread::Builder::new()
            .name("qdb-pool-reaper".to_string())
            .spawn(reaper_loop);
        pair
    });
    let _guard = pair.0.lock().unwrap_or_else(|e| e.into_inner());
    pair.1.notify_one();
}

#[cfg(any(test, miri))]
fn maybe_wake_reaper() {}

#[cfg(all(not(test), not(miri)))]
fn notify_reaper_if_running() {
    if IDLE_DECAY_MS.load(Ordering::Relaxed) == 0 || REAPER_ACTIVE.load(Ordering::SeqCst) {
        return;
    }
    if let Some(pair) = REAPER.get() {
        let _guard = pair.0.lock().unwrap_or_else(|e| e.into_inner());
        pair.1.notify_one();
    }
}

#[cfg(any(test, miri))]
fn notify_reaper_if_running() {}

#[cfg(all(not(test), not(miri)))]
fn reaper_loop() {
    let pair = REAPER.wait();
    loop {
        {
            let mut guard = pair.0.lock().unwrap_or_else(|e| e.into_inner());
            while POOL.global_bytes.load(Ordering::SeqCst) == 0 {
                REAPER_ACTIVE.store(false, Ordering::SeqCst);
                if POOL.global_bytes.load(Ordering::SeqCst) != 0 {
                    break;
                }
                guard = pair.1.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
            REAPER_ACTIVE.store(true, Ordering::SeqCst);
        }
        std::thread::sleep(Duration::from_millis(DECAY_CHECK_INTERVAL_MS));
        let decay_ms = IDLE_DECAY_MS.load(Ordering::Relaxed);
        if decay_ms > 0 {
            let now = now_ms();
            POOL.last_decay_ms.store(now, Ordering::Relaxed);
            decay_older_than(now, decay_ms);
        }
    }
}

/// FFI helper for diagnostics and tests: returns total bytes currently held in global bins.
#[cfg(feature = "jni-exports")]
#[no_mangle]
pub extern "C" fn qdb_block_pool_cached_bytes() -> i64 {
    POOL.global_bytes.load(Ordering::Acquire) as i64
}

/// FFI helper for tests/maintenance: drains all cached blocks back to the OS immediately.
#[cfg(feature = "jni-exports")]
#[no_mangle]
pub extern "C" fn qdb_block_pool_drain() {
    drain_all();
}

/// FFI helper for parking workers: moves the calling thread's TLS reserve into the shared global
/// pool and releases its TLS quota (`scheduler F3`).
#[cfg(feature = "jni-exports")]
#[no_mangle]
pub extern "C" fn qdb_block_pool_release_tls() {
    release_tls_reserve();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::{CountedCall, TestAllocatorState};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::sync::{Arc, Barrier};

    /// Test wrapper around an isolated [`GlobalPool`] so unit tests never race on static `POOL`.
    struct IsolatedPool {
        pool: GlobalPool,
    }

    impl IsolatedPool {
        fn new() -> Self {
            Self { pool: GlobalPool::new() }
        }

        fn global_bytes(&self) -> usize {
            self.pool.global_bytes.load(Ordering::SeqCst)
        }

        fn reserved_bytes(&self) -> usize {
            self.pool.reserved_bytes.load(Ordering::SeqCst)
        }

        fn alloc(&self, tls: &mut TlsCache, bin: usize, is_zeroed: bool) -> NonNull<u8> {
            let block_size = BIN_SIZES[bin];
            let hit = if block_size <= TLS_MAX_BLOCK_SIZE {
                tls.pop(&self.pool, bin)
            } else {
                self.pool.pop_batch(bin, 0).map(|(ptr, _, _)| ptr)
            };
            if let Some(ptr) = hit {
                if is_zeroed {
                    // SAFETY: `ptr` holds `block_size` bytes.
                    unsafe { ptr.as_ptr().write_bytes(0, block_size) };
                }
                return ptr;
            }
            os_alloc(bin, is_zeroed).unwrap()
        }

        unsafe fn free(
            &self,
            tls: &mut TlsCache,
            ptr: NonNull<u8>,
            bin: usize,
            cap: usize,
            now: u64,
        ) {
            let block_size = BIN_SIZES[bin];
            if cap < block_size {
                // SAFETY: Caller owns `ptr` with `bin_layout(bin)`.
                unsafe { os_dealloc(ptr, bin) };
                return;
            }
            let t_limit = tls_limit(cap);
            if block_size <= TLS_MAX_BLOCK_SIZE && t_limit >= block_size {
                // SAFETY: Caller owns `ptr`.
                unsafe { tls.push(&self.pool, ptr, bin, cap, Some(now), false) };
                return;
            }
            let node = ptr.as_ptr().cast::<FreeNode>();
            // SAFETY: Single-node chain owned exclusively by caller.
            unsafe {
                (*node).next = null_mut();
                self.pool.push_chain(bin, node, 1, cap, now, false);
            }
        }
    }

    impl Drop for IsolatedPool {
        fn drop(&mut self) {
            self.pool.drain_global();
        }
    }

    #[test]
    fn test_bin_of_exhaustive_and_boundaries() {
        assert_eq!(bin_of(0), None);
        assert_eq!(bin_of(1), None);
        assert_eq!(bin_of(MIN_POOL_SIZE - 1), None);
        assert_eq!(bin_of(MIN_POOL_SIZE), Some(0));
        assert_eq!(bin_size(0), 4096);
        assert_eq!(bin_of(MIN_POOL_SIZE + 1), Some(1));
        assert_eq!(bin_size(1), 8192);
        assert_eq!(bin_of(8192), Some(1));
        assert_eq!(bin_of(8193), Some(2));
        assert_eq!(bin_size(2), 12_288);
        assert_eq!(bin_of(16_384), Some(3));
        assert_eq!(bin_size(3), 16_384);
        assert_eq!(bin_of(16_385), Some(4));
        assert_eq!(bin_size(4), 20_480);
        assert_eq!(bin_of(MAX_POOL_SIZE - 1), Some(NUM_BINS - 1));
        assert_eq!(bin_of(MAX_POOL_SIZE), Some(NUM_BINS - 1));
        assert_eq!(bin_size(NUM_BINS - 1), MAX_POOL_SIZE);
        assert_eq!(bin_of(MAX_POOL_SIZE + 1), None);
        assert_eq!(bin_of(usize::MAX), None);

        // Every bin size is strictly increasing and page-aligned.
        for b in 0..NUM_BINS {
            assert_eq!(BIN_SIZES[b] % MAX_POOL_ALIGN, 0);
            if b > 0 {
                assert!(BIN_SIZES[b] > BIN_SIZES[b - 1]);
            }
            assert_eq!(bin_of(BIN_SIZES[b]), Some(b));
            if b > 0 {
                assert_eq!(bin_of(BIN_SIZES[b - 1] + 1), Some(b));
            }
        }

        // Every power of two from 4 KiB to 4 MiB maps with 0% internal waste; > 4 MiB bypasses.
        for shift in 12..=22 {
            let size = 1usize << shift;
            let b = bin_of(size).unwrap();
            assert_eq!(bin_size(b), size);
        }
        assert_eq!(bin_of(8 * 1024 * 1024), None);

        // Byte-size env parser handles suffixes and rejects invalid values.
        assert_eq!(parse_byte_size("0"), Some(0));
        assert_eq!(parse_byte_size("4096"), Some(4096));
        assert_eq!(parse_byte_size("64K"), Some(64 * 1024));
        assert_eq!(parse_byte_size("256m"), Some(256 * 1024 * 1024));
        assert_eq!(parse_byte_size("1G"), Some(1024 * 1024 * 1024));
        assert_eq!(parse_byte_size(""), None);
        assert_eq!(parse_byte_size("abc"), None);

        // Exhaustive check across all pooled sizes (step 1 on non-miri, boundaries on miri).
        #[cfg(not(miri))]
        for size in MIN_POOL_SIZE..=MAX_POOL_SIZE {
            let b = bin_of(size).unwrap();
            assert!(size <= BIN_SIZES[b]);
            assert!(b == 0 || size > BIN_SIZES[b - 1]);
        }
    }

    #[test]
    fn test_alignment_gt_4096_passthrough() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();

        let layout = Layout::from_size_align(8192, 8192).unwrap();
        assert_eq!(pool_bin(layout), None);

        let block = alloc.allocate(layout).unwrap();
        let ptr = block.cast::<u8>();
        assert_eq!((ptr.as_ptr() as usize) % 8192, 0);
        assert_eq!(tas.rss_mem_used(), 8192);
        assert_eq!(tas.tracker_used(), 8192);
        // SAFETY: `ptr` came from `alloc` with `layout`.
        unsafe { alloc.deallocate(ptr, layout) };
        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(tas.tracker_used(), 0);
        assert_eq!(tas.tagged_used(), 0);
    }

    #[test]
    fn test_same_bin_grow_grow_zeroed_and_shrink_are_zero_copy() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();

        // Bin 4 covers (16 KiB, 20 KiB]. Start at 16 KiB + 64, grow within bin, shrink within bin.
        let l1 = Layout::from_size_align(16_384 + 64, 64).unwrap();
        let l2 = Layout::from_size_align(18_000, 64).unwrap();
        let l3 = Layout::from_size_align(20_480, 64).unwrap();
        let l4 = Layout::from_size_align(17_000, 64).unwrap();
        assert_eq!(bin_of(l1.size()), bin_of(l2.size()));
        assert_eq!(bin_of(l1.size()), bin_of(l3.size()));
        assert_eq!(bin_of(l1.size()), bin_of(l4.size()));

        let a1 = alloc.allocate(l1).unwrap();
        assert_eq!(a1.len(), l1.size());
        let p1 = a1.cast::<u8>();
        // SAFETY: `p1` is valid for `l1.size()` bytes.
        unsafe {
            std::slice::from_raw_parts_mut(p1.as_ptr(), l1.size()).fill(0x5A);
        }

        // Same-bin grow: O(1) in-place, exact same pointer!
        // SAFETY: `p1` is live with layout `l1`.
        let a2 = unsafe { alloc.grow(p1, l1, l2).unwrap() };
        assert_eq!(a2.len(), l2.size());
        assert_eq!(a2.as_ptr().cast::<u8>(), p1.as_ptr());
        assert_eq!(tas.rss_mem_used(), l2.size());
        assert_eq!(tas.tracker_used(), l2.size());
        // SAFETY: `p1` is now valid for `l2.size()` bytes; dirty the newly grown region.
        unsafe {
            assert!(std::slice::from_raw_parts(p1.as_ptr(), l1.size())
                .iter()
                .all(|&b| b == 0x5A));
            std::slice::from_raw_parts_mut(p1.as_ptr().add(l1.size()), l2.size() - l1.size())
                .fill(0xCC);
        }

        // Same-bin shrink: O(1) in-place, exact same pointer!
        // SAFETY: `p1` is live with layout `l2`.
        let a_shrunk = unsafe { alloc.shrink(p1, l2, l4).unwrap() };
        assert_eq!(a_shrunk.len(), l4.size());
        assert_eq!(a_shrunk.as_ptr().cast::<u8>(), p1.as_ptr());
        assert_eq!(tas.rss_mem_used(), l4.size());
        assert_eq!(tas.tracker_used(), l4.size());

        // Same-bin grow_zeroed over previously dirtied/poisoned tail: exact same pointer, tail zeroed!
        // SAFETY: `p1` is live with layout `l4`.
        let a3 = unsafe { alloc.grow_zeroed(p1, l4, l3).unwrap() };
        assert_eq!(a3.len(), l3.size());
        assert_eq!(a3.as_ptr().cast::<u8>(), p1.as_ptr());
        assert_eq!(tas.rss_mem_used(), l3.size());
        assert_eq!(tas.tracker_used(), l3.size());
        // SAFETY: `p1` is valid for `l3.size()` bytes.
        unsafe {
            assert!(std::slice::from_raw_parts(p1.as_ptr(), l1.size())
                .iter()
                .all(|&b| b == 0x5A));
            assert!(
                std::slice::from_raw_parts(p1.as_ptr().add(l4.size()), l3.size() - l4.size())
                    .iter()
                    .all(|&b| b == 0)
            );
            alloc.deallocate(p1, l3);
        }
        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(tas.tagged_used(), 0);
        assert_eq!(tas.tracker_used(), 0);
        assert_eq!(tas.malloc_count(), 1);
        assert_eq!(tas.realloc_count(), 3);
        assert_eq!(tas.free_count(), 1);
    }

    #[test]
    fn test_cross_bin_grow_grow_zeroed_and_shrink_transitions() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();

        // Warm bin 2 (12 KiB) with dirty bytes so grow_zeroed must zero reused memory.
        let warm_layout = Layout::from_size_align(12_000, 64).unwrap();
        let warm = alloc.allocate(warm_layout).unwrap().cast::<u8>();
        // SAFETY: `warm` is valid for `warm_layout.size()` bytes.
        unsafe {
            std::slice::from_raw_parts_mut(warm.as_ptr(), warm_layout.size()).fill(0xEF);
            alloc.deallocate(warm, warm_layout);
        }

        // 1) Non-pooled small (1 KiB) -> pooled (12 KiB) via grow_zeroed.
        let l_small = Layout::from_size_align(1024, 64).unwrap();
        let l_mid = Layout::from_size_align(12_000, 64).unwrap();
        let p = alloc.allocate(l_small).unwrap().cast::<u8>();
        // SAFETY: `p` is valid for 1024 bytes.
        unsafe {
            std::slice::from_raw_parts_mut(p.as_ptr(), 1024).fill(0x11);
        }
        // SAFETY: `p` is live with `l_small`.
        let p = unsafe { alloc.grow_zeroed(p, l_small, l_mid).unwrap() }.cast::<u8>();
        // SAFETY: `p` is valid for `l_mid.size()` bytes.
        unsafe {
            assert!(std::slice::from_raw_parts(p.as_ptr(), 1024)
                .iter()
                .all(|&b| b == 0x11));
            assert!(
                std::slice::from_raw_parts(p.as_ptr().add(1024), 12_000 - 1024)
                    .iter()
                    .all(|&b| b == 0)
            );
        }

        // 2) Pooled bin A (12 KiB) -> pooled bin B (64 KiB) via grow.
        let l_64k = Layout::from_size_align(65_536, 64).unwrap();
        // SAFETY: `p` is live with `l_mid`.
        let p = unsafe { alloc.grow(p, l_mid, l_64k).unwrap() }.cast::<u8>();
        // SAFETY: `p` is valid for `l_64k.size()` bytes.
        unsafe {
            assert!(std::slice::from_raw_parts(p.as_ptr(), 1024)
                .iter()
                .all(|&b| b == 0x11));
        }

        // 3) Pooled (64 KiB) -> non-pooled huge (> 4 MiB) via grow_zeroed.
        #[cfg(not(miri))]
        let (p, cur_layout) = {
            let l_huge = Layout::from_size_align(MAX_POOL_SIZE + 4096, 64).unwrap();
            // SAFETY: `p` is live with `l_64k`.
            let p = unsafe { alloc.grow_zeroed(p, l_64k, l_huge).unwrap() }.cast::<u8>();
            // SAFETY: `p` is valid for `l_huge.size()` bytes.
            unsafe {
                assert!(std::slice::from_raw_parts(p.as_ptr(), 1024)
                    .iter()
                    .all(|&b| b == 0x11));
                assert_eq!(*p.as_ptr().add(l_huge.size() - 1), 0);
            }
            // 4) Non-pooled huge (> 4 MiB) -> pooled (32 KiB) via shrink.
            let l_32k = Layout::from_size_align(32_768, 64).unwrap();
            // SAFETY: `p` is live with `l_huge`.
            let p = unsafe { alloc.shrink(p, l_huge, l_32k).unwrap() }.cast::<u8>();
            (p, l_32k)
        };
        #[cfg(miri)]
        let (p, cur_layout) = (p, l_64k);

        // 5) Pooled -> smaller pooled bin (8 KiB) via shrink.
        let l_8k = Layout::from_size_align(8192, 64).unwrap();
        // SAFETY: `p` is live with `cur_layout`.
        let p = unsafe { alloc.shrink(p, cur_layout, l_8k).unwrap() }.cast::<u8>();

        // 6) Pooled (8 KiB) -> non-pooled small (512 B) via shrink.
        let l_tiny = Layout::from_size_align(512, 64).unwrap();
        // SAFETY: `p` is live with `l_8k`.
        let p = unsafe { alloc.shrink(p, l_8k, l_tiny).unwrap() }.cast::<u8>();
        // SAFETY: `p` is valid for 512 bytes.
        unsafe {
            assert!(std::slice::from_raw_parts(p.as_ptr(), 512)
                .iter()
                .all(|&b| b == 0x11));
            alloc.deallocate(p, l_tiny);
        }

        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(tas.tagged_used(), 0);
        assert_eq!(tas.tracker_used(), 0);
    }

    #[test]
    fn test_allocate_zeroed_small_reuses_and_large_bypasses_pool() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // <= 4 MiB via QdbAllocator: reuses hot TLS block on same thread and zeroes it.
        let l_small = Layout::from_size_align(64 * 1024, 64).unwrap();
        let p1 = alloc.allocate(l_small).unwrap().cast::<u8>();
        let addr1 = p1.as_ptr() as usize;
        // SAFETY: `p1` is valid for 64 KiB.
        unsafe {
            std::slice::from_raw_parts_mut(p1.as_ptr(), l_small.size()).fill(0x77);
            alloc.deallocate(p1, l_small);
        }
        let p2 = alloc.allocate_zeroed(l_small).unwrap().cast::<u8>();
        assert_eq!(p2.as_ptr() as usize, addr1);
        // SAFETY: `p2` is valid for 64 KiB.
        unsafe {
            assert!(std::slice::from_raw_parts(p2.as_ptr(), l_small.size())
                .iter()
                .all(|&b| b == 0));
            alloc.deallocate(p2, l_small);
        }

        // > 4 MiB (8 MiB): bypasses the pool directly to Global (preserving align <= 16
        // calloc lazy zero-paging) and never occupies pool capacity or starves <= 4 MiB bins.
        #[cfg(not(miri))]
        {
            let l_big = Layout::from_size_align(8 * 1024 * 1024, 16).unwrap();
            assert_eq!(pool_bin(l_big), None);

            let iso = IsolatedPool::new();
            let mut tls = TlsCache::new();
            let bin_2m = bin_of(2 * 1024 * 1024).unwrap();
            let cap = 4 * 1024 * 1024;
            let cached_2m = iso.alloc(&mut tls, bin_2m, false);
            // SAFETY: `cached_2m` is valid for 2 MiB.
            unsafe { iso.free(&mut tls, cached_2m, bin_2m, cap, 100) };
            assert_eq!(iso.global_bytes(), 2 * 1024 * 1024);

            // Allocate and free an 8 MiB zeroed block through QdbAllocator; it must return
            // zeroed bytes without polluting or evicting <= 4 MiB bins.
            let q = alloc.allocate_zeroed(l_big).unwrap().cast::<u8>();
            // SAFETY: `q` is valid for 8 MiB.
            unsafe {
                assert_eq!(*q.as_ptr(), 0);
                assert_eq!(*q.as_ptr().add(l_big.size() - 1), 0);
                alloc.deallocate(q, l_big);
            }

            // Re-allocating 2 MiB from the isolated pool still hits the intact cached block.
            assert_eq!(iso.global_bytes(), 2 * 1024 * 1024);
            let popped = iso.alloc(&mut tls, bin_2m, true);
            assert_eq!(popped.as_ptr() as usize, cached_2m.as_ptr() as usize);
            // SAFETY: `popped` is valid for 2 MiB and zeroed.
            unsafe {
                assert_eq!(*popped.as_ptr(), 0);
                assert_eq!(*popped.as_ptr().add(2 * 1024 * 1024 - 1), 0);
                os_dealloc(popped, bin_2m);
            }
            tls.flush_to_os(&iso.pool);
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn test_hard_cap_zero_cap_and_rss_limit_clamp() {
        let iso = IsolatedPool::new();
        let mut tls = TlsCache::new();
        let bin_128k = bin_of(128 * 1024).unwrap();
        let cap = 512 * 1024;

        // Allocate and free 2 MiB worth of 128 KiB blocks under a 512 KiB hard cap.
        let ptrs: Vec<_> = (0..16)
            .map(|_| iso.alloc(&mut tls, bin_128k, false))
            .collect();
        for p in ptrs {
            // SAFETY: `p` came from `iso.alloc(bin_128k)`.
            unsafe { iso.free(&mut tls, p, bin_128k, cap, 100) };
        }
        assert!(iso.reserved_bytes() <= cap);
        assert!(iso.global_bytes() <= cap);

        // Setting cap to 0 caches nothing.
        tls.flush_to_os(&iso.pool);
        iso.pool.drain_global();
        let p = iso.alloc(&mut tls, bin_128k, false);
        // SAFETY: `p` came from `iso.alloc(bin_128k)`.
        unsafe { iso.free(&mut tls, p, bin_128k, 0, 100) };
        assert_eq!(iso.reserved_bytes(), 0);
        assert_eq!(iso.global_bytes(), 0);

        // Global `rss_mem_limit` clamps effective cap to <= 25% of `rss_mem_limit`,
        // and `trim_global_to` evicts down to target headroom.
        let clamped_cap = clamp_cap(16 * 1024 * 1024, 1024 * 1024); // 256 KiB
        assert_eq!(clamped_cap, 256 * 1024);
        let bin_256k = bin_of(256 * 1024).unwrap();
        let p1 = iso.alloc(&mut tls, bin_256k, false);
        let p2 = iso.alloc(&mut tls, bin_256k, false);
        // SAFETY: `p1` and `p2` came from `iso.alloc(bin_256k)`.
        unsafe {
            iso.free(&mut tls, p1, bin_256k, clamped_cap, 100);
            iso.free(&mut tls, p2, bin_256k, clamped_cap, 100);
        }
        assert!(iso.reserved_bytes() <= 256 * 1024);
        assert_eq!(iso.global_bytes(), 256 * 1024);

        iso.pool.trim_global_to(128 * 1024);
        assert_eq!(iso.global_bytes(), 0);
        assert_eq!(iso.reserved_bytes(), 0);
        tls.flush_to_os(&iso.pool);

        // Verify QdbAllocator with `rss_mem_limit` enforces exact budget without leaking.
        let tas = TestAllocatorState::new();
        tas.set_mem_rss_limit(1024 * 1024);
        let alloc = tas.allocator();
        let l_896 = Layout::from_size_align(896 * 1024, 64).unwrap();
        let p3 = alloc.allocate(l_896).unwrap().cast::<u8>();
        assert_eq!(tas.rss_mem_used(), 896 * 1024);
        // SAFETY: `p3` came from `alloc` with `l_896`.
        unsafe { alloc.deallocate(p3, l_896) };
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn test_thread_exit_flushes_tls_to_global_within_cap() {
        struct OwnedTls {
            tls: TlsCache,
            pool: Arc<IsolatedPool>,
            cap: usize,
        }
        impl Drop for OwnedTls {
            fn drop(&mut self) {
                self.tls
                    .flush_to_global(&self.pool.pool, self.cap, 100, false);
            }
        }

        // Case 1: Worker exits with 4 * 64 KiB in TLS under generous cap -> all 4 move to Global.
        let iso = Arc::new(IsolatedPool::new());
        let iso_worker = Arc::clone(&iso);
        let bin = bin_of(64 * 1024).unwrap();
        std::thread::spawn(move || {
            let mut owned = OwnedTls {
                tls: TlsCache::new(),
                pool: iso_worker,
                cap: 16 * 1024 * 1024,
            };
            let ptrs: Vec<_> = (0..4)
                .map(|_| owned.pool.alloc(&mut owned.tls, bin, false))
                .collect();
            for p in ptrs {
                // SAFETY: `p` came from `owned.pool.alloc(bin)`.
                unsafe { owned.pool.free(&mut owned.tls, p, bin, owned.cap, 100) };
            }
            assert_eq!(owned.tls.bytes, 4 * 64 * 1024);
            // `owned` drops on thread exit and flushes TLS into Global.
        })
        .join()
        .unwrap();

        assert_eq!(iso.global_bytes(), 4 * 64 * 1024);
        assert_eq!(iso.reserved_bytes(), 4 * 64 * 1024);

        // Case 2: Second worker allocates 8 blocks (reusing the 4 in Global + 4 new), frees all 8
        // into TLS, and exits under `tight_cap = 6 * 64 KiB` -> 6 fit in Global, 2 freed to OS.
        let iso_worker2 = Arc::clone(&iso);
        let tight_cap = 6 * 64 * 1024;
        std::thread::spawn(move || {
            let mut owned = OwnedTls {
                tls: TlsCache::new(),
                pool: iso_worker2,
                cap: tight_cap,
            };
            let ptrs: Vec<_> = (0..8)
                .map(|_| owned.pool.alloc(&mut owned.tls, bin, false))
                .collect();
            for p in ptrs {
                // SAFETY: `p` came from `owned.pool.alloc(bin)`.
                unsafe {
                    owned
                        .pool
                        .free(&mut owned.tls, p, bin, 16 * 1024 * 1024, 100)
                };
            }
            // Drops with `tight_cap` -> only 6 of the 8 blocks fit; remaining 2 freed to OS.
        })
        .join()
        .unwrap();

        assert_eq!(iso.global_bytes(), tight_cap);
        assert_eq!(iso.reserved_bytes(), tight_cap);

        iso.pool.drain_global();
        assert_eq!(iso.global_bytes(), 0);
        assert_eq!(iso.reserved_bytes(), 0);

        // Also exercise real `TLS_CACHE` thread-exit Drop through `QdbAllocator`.
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let layout = Layout::from_size_align(64 * 1024, 64).unwrap();
        std::thread::spawn(move || {
            let ptrs: Vec<_> = (0..4)
                .map(|_| alloc.allocate(layout).unwrap().cast::<u8>())
                .collect();
            for p in ptrs {
                // SAFETY: `p` came from `alloc` with `layout`.
                unsafe { alloc.deallocate(p, layout) };
            }
        })
        .join()
        .unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn test_idle_decay_releases_old_blocks_and_keeps_fresh() {
        let iso = IsolatedPool::new();
        let mut tls = TlsCache::new();
        let cap = 8 * 1024 * 1024; // tls_limit = 1 MiB < 2 MiB -> Global directly
        let bin = bin_of(2 * 1024 * 1024).unwrap();

        let p1 = iso.alloc(&mut tls, bin, false);
        let p2 = iso.alloc(&mut tls, bin, false);
        // SAFETY: `p1` and `p2` came from `iso.alloc(bin)`.
        unsafe {
            iso.free(&mut tls, p1, bin, cap, 1_000);
            iso.free(&mut tls, p2, bin, cap, 1_050);
        }
        assert_eq!(iso.global_bytes(), 4 * 1024 * 1024);

        // At `now = 1_150`, `max_age = 120`: `p1` (age 150) expires, `p2` (age 100) stays.
        let freed = iso.pool.decay_older_than(1_150, 120);
        assert_eq!(freed, 2 * 1024 * 1024);
        assert_eq!(iso.global_bytes(), 2 * 1024 * 1024);
        assert_eq!(iso.reserved_bytes(), 2 * 1024 * 1024);

        // At `now = 5_000`, `max_age = 3_000`: `p2` expires too and bumps `drain_epoch`.
        let epoch_before = iso.pool.drain_epoch.load(Ordering::Acquire);
        let freed_rest = iso.pool.decay_older_than(5_000, 3_000);
        assert_eq!(freed_rest, 2 * 1024 * 1024);
        assert_eq!(iso.global_bytes(), 0);
        assert_eq!(iso.reserved_bytes(), 0);
        assert_eq!(
            iso.pool.drain_epoch.load(Ordering::Acquire),
            epoch_before + 1
        );
        tls.flush_to_os(&iso.pool);
    }

    #[test]
    fn test_oom_triggers_drain_and_retry() {
        // 1) Isolated pool: verify drain_global frees cached blocks and bumps epoch so TLS flushes.
        let iso = IsolatedPool::new();
        let mut tls = TlsCache::new();
        let cap = 8 * 1024 * 1024; // tls_limit = 1 MiB < 2 MiB -> 2 MiB to Global, 64 KiB to TLS
        let bin_2m = bin_of(2 * 1024 * 1024).unwrap();
        let bin_64k = bin_of(64 * 1024).unwrap();
        let p_big = iso.alloc(&mut tls, bin_2m, false);
        let p_small = iso.alloc(&mut tls, bin_64k, false);
        // SAFETY: Both came from `iso.alloc`.
        unsafe {
            iso.free(&mut tls, p_big, bin_2m, cap, 100);
            iso.free(&mut tls, p_small, bin_64k, cap, 100);
        }
        assert_eq!(iso.global_bytes(), 2 * 1024 * 1024);
        assert!(iso.reserved_bytes() > 2 * 1024 * 1024);

        iso.pool.drain_global();
        assert_eq!(iso.global_bytes(), 0);
        // Next access by `tls` observes bumped `drain_epoch` and flushes its TLS quota to OS.
        tls.sync_epoch(&iso.pool);
        assert_eq!(tls.bytes, 0);
        assert_eq!(tls.quota, 0);
        assert_eq!(iso.reserved_bytes(), 0);

        // 2) Process-wide `global_alloc_with_retry`: verify OOM triggers `drain_all()` + retry.
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let layout = Layout::from_size_align(2 * 1024 * 1024, 64).unwrap();
        let p = alloc.allocate(layout).unwrap().cast::<u8>();
        // SAFETY: `p` came from `alloc` with `layout`.
        unsafe { alloc.deallocate(p, layout) };

        let epoch_before = POOL.drain_epoch.load(Ordering::Acquire);
        let mut attempts = 0usize;
        let res = global_alloc_with_retry(|| {
            attempts += 1;
            if attempts == 1 {
                Err(AllocError)
            } else {
                Global.allocate(Layout::from_size_align(64, 16).unwrap())
            }
        });
        assert_eq!(attempts, 2);
        assert!(POOL.drain_epoch.load(Ordering::Acquire) > epoch_before);
        let ptr = res.unwrap().cast::<u8>();
        // SAFETY: `ptr` came from `Global.allocate(64, 16)`.
        unsafe { Global.deallocate(ptr, Layout::from_size_align(64, 16).unwrap()) };
    }

    #[test]
    fn test_concurrent_alloc_and_cross_thread_free_hammer() {
        // 1) Isolated tight-cap hammer: proves strict `reserved_bytes <= cap` under 8 threads.
        let iso = Arc::new(IsolatedPool::new());
        let tight_cap = 2 * 1024 * 1024;
        #[cfg(miri)]
        let (iso_threads, iso_iters) = (4usize, 32usize);
        #[cfg(not(miri))]
        let (iso_threads, iso_iters) = (8usize, 200usize);
        let iso_barrier = Arc::new(Barrier::new(iso_threads));
        let iso_handoff: Arc<Mutex<Vec<(usize, usize)>>> = Arc::new(Mutex::new(Vec::new()));
        std::thread::scope(|scope| {
            for tid in 0..iso_threads {
                let iso = Arc::clone(&iso);
                let barrier = Arc::clone(&iso_barrier);
                let handoff = Arc::clone(&iso_handoff);
                scope.spawn(move || {
                    let mut tls = TlsCache::new();
                    let mut rng = StdRng::seed_from_u64(0xC001_0000 + tid as u64);
                    let mut local: Vec<(NonNull<u8>, usize)> = Vec::new();
                    barrier.wait();
                    for step in 0..iso_iters {
                        let bin = rng.random_range(0..=28usize); // 4 KiB..=1 MiB
                        let p = iso.alloc(&mut tls, bin, step % 4 == 0);
                        if step % 2 == 0 {
                            handoff.lock().unwrap().push((p.as_ptr() as usize, bin));
                        } else {
                            local.push((p, bin));
                        }
                        if let Some((addr, b)) = handoff.lock().unwrap().pop() {
                            let ptr = NonNull::new(addr as *mut u8).unwrap();
                            // SAFETY: `ptr` came from `iso.alloc(b)`.
                            unsafe { iso.free(&mut tls, ptr, b, tight_cap, step as u64) };
                        }
                        if let Some((ptr, b)) = local.pop() {
                            // SAFETY: `ptr` came from `iso.alloc(b)`.
                            unsafe { iso.free(&mut tls, ptr, b, tight_cap, step as u64) };
                        }
                        assert!(iso.reserved_bytes() <= tight_cap);
                    }
                    for (ptr, b) in local {
                        // SAFETY: `ptr` came from `iso.alloc(b)`.
                        unsafe { iso.free(&mut tls, ptr, b, tight_cap, 999) };
                    }
                    tls.flush_to_global(&iso.pool, tight_cap, 999, false);
                });
            }
        });
        for (addr, b) in iso_handoff.lock().unwrap().drain(..) {
            let ptr = NonNull::new(addr as *mut u8).unwrap();
            // SAFETY: `ptr` came from `iso.alloc(b)`.
            unsafe { os_dealloc(ptr, b) };
        }
        assert!(iso.reserved_bytes() <= tight_cap);
        assert!(iso.global_bytes() <= tight_cap);
        iso.pool.drain_global();
        assert_eq!(iso.global_bytes(), 0);
        assert_eq!(iso.reserved_bytes(), 0);

        // 2) Real `QdbAllocator` 8-thread concurrent alloc/grow/shrink/cross-thread-free hammer.
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();

        #[cfg(miri)]
        let (threads, iters, max_pow) = (4usize, 32usize, 15u32);
        #[cfg(not(miri))]
        let (threads, iters, max_pow) = (8usize, 400usize, 21u32);

        let barrier = Arc::new(Barrier::new(threads));
        let handoff: Arc<Mutex<Vec<(usize, Layout, u8)>>> = Arc::new(Mutex::new(Vec::new()));

        std::thread::scope(|scope| {
            for tid in 0..threads {
                let alloc = alloc.clone();
                let barrier = Arc::clone(&barrier);
                let handoff = Arc::clone(&handoff);
                scope.spawn(move || {
                    let mut rng = StdRng::seed_from_u64(0xB10C_0000 + tid as u64);
                    let mut local: Vec<(NonNull<u8>, Layout, u8)> = Vec::new();
                    barrier.wait();

                    let _counted = CountedCall::begin();
                    for step in 0..iters {
                        let op = rng.random_range(0..6u8);
                        match op {
                            0 | 1 => {
                                let shift = rng.random_range(6..=max_pow);
                                let jitter =
                                    rng.random_range(0..=(1usize << (shift.saturating_sub(3))));
                                let size = ((1usize << shift) + jitter).min(MAX_POOL_SIZE + 4096);
                                let align = 1usize << rng.random_range(4..=12u32);
                                let layout = Layout::from_size_align(size, align).unwrap();
                                let tag = ((tid * 31 + step) & 0xFF) as u8;
                                let block = if op == 0 {
                                    alloc.allocate(layout).unwrap()
                                } else {
                                    let b = alloc.allocate_zeroed(layout).unwrap();
                                    // SAFETY: `b` has `size` zeroed bytes.
                                    unsafe {
                                        assert_eq!(*b.as_ptr().cast::<u8>(), 0);
                                        assert_eq!(*b.as_ptr().cast::<u8>().add(size - 1), 0);
                                    }
                                    b
                                };
                                let ptr = block.cast::<u8>();
                                // SAFETY: Write sentinel bytes at first and last byte.
                                unsafe {
                                    ptr.as_ptr().write(tag);
                                    ptr.as_ptr().add(size - 1).write(tag ^ 0x55);
                                }
                                if step % 3 == 0 {
                                    handoff.lock().unwrap().push((
                                        ptr.as_ptr() as usize,
                                        layout,
                                        tag,
                                    ));
                                } else {
                                    local.push((ptr, layout, tag));
                                }
                            }
                            2 => {
                                if let Some((ptr, layout, tag)) = local.pop() {
                                    let add = rng.random_range(1..=65_536);
                                    let new_size = layout.size() + add;
                                    let new_layout =
                                        Layout::from_size_align(new_size, layout.align()).unwrap();
                                    let is_zeroed = step % 2 == 0;
                                    // SAFETY: `ptr` is live with `layout`.
                                    let grown = unsafe {
                                        if is_zeroed {
                                            alloc.grow_zeroed(ptr, layout, new_layout).unwrap()
                                        } else {
                                            alloc.grow(ptr, layout, new_layout).unwrap()
                                        }
                                    };
                                    let new_ptr = grown.cast::<u8>();
                                    // SAFETY: First and old-last bytes preserved; new tail zeroed if zeroed.
                                    unsafe {
                                        assert_eq!(*new_ptr.as_ptr(), tag);
                                        assert_eq!(
                                            *new_ptr.as_ptr().add(layout.size() - 1),
                                            tag ^ 0x55
                                        );
                                        if is_zeroed {
                                            assert_eq!(*new_ptr.as_ptr().add(layout.size()), 0);
                                            assert_eq!(*new_ptr.as_ptr().add(new_size - 1), 0);
                                        }
                                        new_ptr.as_ptr().add(new_size - 1).write(tag ^ 0x55);
                                    }
                                    local.push((new_ptr, new_layout, tag));
                                }
                            }
                            3 => {
                                if let Some((ptr, layout, tag)) = local.pop() {
                                    if layout.size() > 64 {
                                        let new_size = rng.random_range(1..layout.size());
                                        let new_layout =
                                            Layout::from_size_align(new_size, layout.align())
                                                .unwrap();
                                        // SAFETY: `ptr` is live with `layout`.
                                        let shrunk = unsafe {
                                            alloc.shrink(ptr, layout, new_layout).unwrap()
                                        };
                                        let new_ptr = shrunk.cast::<u8>();
                                        // SAFETY: First byte preserved.
                                        unsafe {
                                            assert_eq!(*new_ptr.as_ptr(), tag);
                                            new_ptr.as_ptr().add(new_size - 1).write(tag ^ 0x55);
                                        }
                                        local.push((new_ptr, new_layout, tag));
                                    } else {
                                        local.push((ptr, layout, tag));
                                    }
                                }
                            }
                            4 => {
                                let item = handoff.lock().unwrap().pop();
                                if let Some((addr, layout, tag)) = item {
                                    let ptr = NonNull::new(addr as *mut u8).unwrap();
                                    // SAFETY: Sentinel bytes must still match.
                                    unsafe {
                                        assert_eq!(*ptr.as_ptr(), tag);
                                        assert_eq!(
                                            *ptr.as_ptr().add(layout.size() - 1),
                                            tag ^ 0x55
                                        );
                                        alloc.deallocate(ptr, layout);
                                    }
                                }
                            }
                            _ => {
                                if let Some((ptr, layout, tag)) = local.pop() {
                                    // SAFETY: Sentinel bytes must still match.
                                    unsafe {
                                        assert_eq!(*ptr.as_ptr(), tag);
                                        assert_eq!(
                                            *ptr.as_ptr().add(layout.size() - 1),
                                            tag ^ 0x55
                                        );
                                        alloc.deallocate(ptr, layout);
                                    }
                                }
                            }
                        }
                    }

                    for (ptr, layout, _) in local {
                        // SAFETY: `ptr` is live with `layout`.
                        unsafe { alloc.deallocate(ptr, layout) };
                    }
                });
            }
        });

        for (addr, layout, _) in handoff.lock().unwrap().drain(..) {
            let ptr = NonNull::new(addr as *mut u8).unwrap();
            // SAFETY: `ptr` is live with `layout`.
            unsafe { alloc.deallocate(ptr, layout) };
        }

        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(tas.tagged_used(), 0);
        assert_eq!(tas.tracker_used(), 0);
        assert_eq!(tas.malloc_count(), tas.free_count());
    }

    #[test]
    fn test_concurrent_global_push_pop_trim_drain_invariants() {
        let iso = Arc::new(IsolatedPool::new());
        let cap = 1024 * 1024;
        #[cfg(miri)]
        let (threads, rounds, steps_per_round) = (4usize, 4usize, 16usize);
        #[cfg(not(miri))]
        let (threads, rounds, steps_per_round) = (8usize, 6usize, 200usize);
        let barrier = Arc::new(Barrier::new(threads));

        std::thread::scope(|scope| {
            for tid in 0..threads {
                let iso = Arc::clone(&iso);
                let barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    let mut rng = StdRng::seed_from_u64(0xD15C_0000 + tid as u64);
                    for round in 0..rounds {
                        barrier.wait();
                        for step in 0..steps_per_round {
                            let now = (round * steps_per_round + step) as u64;
                            match tid % 4 {
                                0 | 1 => {
                                    // Push single or multi-node chains directly into Global bins.
                                    let bin = rng.random_range(0..=16usize); // 4 KiB..=128 KiB
                                    let chain_len = rng.random_range(1..=4usize);
                                    let mut head: *mut FreeNode = null_mut();
                                    for _ in 0..chain_len {
                                        let ptr = os_alloc(bin, false).unwrap();
                                        let node = ptr.as_ptr().cast::<FreeNode>();
                                        // SAFETY: `node` is exclusively owned and 4096-aligned.
                                        unsafe { (*node).next = head };
                                        head = node;
                                    }
                                    // SAFETY: `head` holds `chain_len` exclusively owned nodes.
                                    unsafe {
                                        iso.pool.push_chain(bin, head, chain_len, cap, now, false);
                                    }
                                    if let Some((ptr, extra, _)) = iso.pool.pop_batch(bin, 2) {
                                        // SAFETY: Popped blocks are exclusively owned.
                                        unsafe {
                                            os_dealloc(ptr, bin);
                                            os_dealloc_chain(extra, bin);
                                        }
                                    }
                                }
                                2 => {
                                    let target = if step % 2 == 0 { cap / 2 } else { 0 };
                                    iso.pool.trim_global_to(target);
                                    let _ = iso.pool.decay_older_than(now, 8);
                                }
                                _ => {
                                    if step % 4 == 0 {
                                        iso.pool.drain_global();
                                    } else {
                                        let bin = rng.random_range(0..=16usize);
                                        if let Some((ptr, extra, _)) = iso.pool.pop_batch(bin, 3) {
                                            // SAFETY: Popped blocks are exclusively owned.
                                            unsafe {
                                                os_dealloc(ptr, bin);
                                                os_dealloc_chain(extra, bin);
                                            }
                                        }
                                    }
                                }
                            }
                            let g = iso.global_bytes();
                            let r = iso.reserved_bytes();
                            assert!(
                                g <= cap,
                                "global_bytes underflow or cap breach: g={g}, cap={cap}"
                            );
                            assert!(
                                r <= cap,
                                "reserved_bytes underflow or cap breach: r={r}, cap={cap}"
                            );
                        }
                        // Quiescent checkpoint between rounds: global_bytes == reserved_bytes <= cap.
                        barrier.wait();
                        if tid == 0 {
                            let g = iso.global_bytes();
                            let r = iso.reserved_bytes();
                            assert_eq!(g, r);
                            assert!(g <= cap);
                        }
                    }
                });
            }
        });

        assert_eq!(iso.global_bytes(), iso.reserved_bytes());
        assert!(iso.global_bytes() <= cap);
        iso.pool.drain_global();
        assert_eq!(iso.global_bytes(), 0);
        assert_eq!(iso.reserved_bytes(), 0);
    }

    #[test]
    fn test_tls_exit_after_drain_epoch_flushes_to_os_and_respects_last_cap() {
        let iso = IsolatedPool::new();
        let bin = bin_of(64 * 1024).unwrap();
        let big_cap = 16 * 1024 * 1024;

        // 1) Drain epoch bumped while TLS holds blocks -> flush_on_exit drops directly to OS,
        //    never resurrecting drained blocks back into Global.
        let mut tls = TlsCache::new();
        let ptrs1: Vec<_> = (0..4).map(|_| iso.alloc(&mut tls, bin, false)).collect();
        for p in ptrs1 {
            // SAFETY: `p` came from `iso.alloc(bin)`.
            unsafe { iso.free(&mut tls, p, bin, big_cap, 100) };
        }
        assert_eq!(tls.bytes, 4 * 64 * 1024);
        iso.pool.drain_global();
        assert_eq!(iso.global_bytes(), 0);
        tls.flush_on_exit(&iso.pool, big_cap, 200);
        assert_eq!(tls.bytes, 0);
        assert_eq!(tls.quota, 0);
        assert_eq!(iso.global_bytes(), 0);
        assert_eq!(iso.reserved_bytes(), 0);

        // 2) Thread saw a tighter cap (`last_cap`) than global `max_cap`: flush_on_exit clamps
        //    to `max_cap.min(last_cap)` so exiting threads respect `rss_mem_limit`.
        let mut tls2 = TlsCache::new();
        let ptrs: Vec<_> = (0..4).map(|_| iso.alloc(&mut tls2, bin, false)).collect();
        for p in &ptrs[..3] {
            // SAFETY: `*p` came from `iso.alloc(bin)`.
            unsafe { iso.free(&mut tls2, *p, bin, big_cap, 100) };
        }
        // Final push observes tighter `cap = 128 KiB` (sets `last_cap = 128 KiB`).
        let tight_cap = 128 * 1024;
        // SAFETY: `ptrs[3]` came from `iso.alloc(bin)`.
        unsafe { tls2.push(&iso.pool, ptrs[3], bin, tight_cap, Some(100), false) };
        tls2.flush_on_exit(&iso.pool, big_cap, 200);
        assert!(iso.global_bytes() <= tight_cap);
        assert!(iso.reserved_bytes() <= tight_cap);
        assert_eq!(tls2.bytes, 0);
        assert_eq!(tls2.quota, 0);

        // 3) Empty TLS (`bytes == 0 && quota == 0`) with stale epoch is an early no-op.
        let before_g = iso.global_bytes();
        let before_r = iso.reserved_bytes();
        let mut empty_tls = TlsCache::new();
        empty_tls.epoch = 0;
        empty_tls.flush_on_exit(&iso.pool, big_cap, 300);
        assert_eq!(iso.global_bytes(), before_g);
        assert_eq!(iso.reserved_bytes(), before_r);

        iso.pool.drain_global();
        assert_eq!(iso.global_bytes(), 0);
        assert_eq!(iso.reserved_bytes(), 0);
    }

    #[test]
    fn test_align_gt_4096_transitions_and_tls_trim_under_rss_limit() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();

        // Warm 16 KiB bin with dirty bytes so `align > 4096 -> pooled` grow_zeroed must zero tail.
        let l_16k = Layout::from_size_align(16_384, 64).unwrap();
        let warm = alloc.allocate(l_16k).unwrap().cast::<u8>();
        // SAFETY: `warm` is valid for 16 KiB.
        unsafe {
            std::slice::from_raw_parts_mut(warm.as_ptr(), 16_384).fill(0xDE);
            alloc.deallocate(warm, l_16k);
        }

        // 1) `align = 8192` (None) -> `align = 64` (Some) via grow_zeroed.
        let l_hi_8k = Layout::from_size_align(8192, 8192).unwrap();
        assert_eq!(pool_bin(l_hi_8k), None);
        let p = alloc.allocate(l_hi_8k).unwrap().cast::<u8>();
        assert_eq!((p.as_ptr() as usize) % 8192, 0);
        // SAFETY: `p` is valid for 8192 bytes.
        unsafe {
            std::slice::from_raw_parts_mut(p.as_ptr(), 8192).fill(0x33);
        }
        // SAFETY: `p` is live with `l_hi_8k`.
        let p = unsafe { alloc.grow_zeroed(p, l_hi_8k, l_16k).unwrap() }.cast::<u8>();
        // SAFETY: `p` is valid for 16 KiB; prefix preserved and tail zeroed.
        unsafe {
            assert!(std::slice::from_raw_parts(p.as_ptr(), 8192)
                .iter()
                .all(|&b| b == 0x33));
            assert!(std::slice::from_raw_parts(p.as_ptr().add(8192), 8192)
                .iter()
                .all(|&b| b == 0));
        }

        // 2) `align = 64` (Some) -> `align = 8192` (None) via grow_zeroed.
        let l_hi_32k = Layout::from_size_align(32_768, 8192).unwrap();
        assert_eq!(pool_bin(l_hi_32k), None);
        // SAFETY: `p` is live with `l_16k`.
        let p = unsafe { alloc.grow_zeroed(p, l_16k, l_hi_32k).unwrap() }.cast::<u8>();
        assert_eq!((p.as_ptr() as usize) % 8192, 0);
        // SAFETY: `p` is valid for 32 KiB.
        unsafe {
            assert!(std::slice::from_raw_parts(p.as_ptr(), 8192)
                .iter()
                .all(|&b| b == 0x33));
            assert!(std::slice::from_raw_parts(p.as_ptr().add(8192), 24_576)
                .iter()
                .all(|&b| b == 0));
        }

        // 3) `align = 8192` (None) -> `align = 8192` (None) via shrink (exercises retry arm).
        let l_hi_24k = Layout::from_size_align(24_576, 8192).unwrap();
        // SAFETY: `p` is live with `l_hi_32k`.
        let p = unsafe { alloc.shrink(p, l_hi_32k, l_hi_24k).unwrap() }.cast::<u8>();
        assert_eq!((p.as_ptr() as usize) % 8192, 0);

        // 4) `align = 8192` (None) -> `align = 64` (Some) via shrink.
        let l_12k = Layout::from_size_align(12_288, 64).unwrap();
        // SAFETY: `p` is live with `l_hi_24k`.
        let p = unsafe { alloc.shrink(p, l_hi_24k, l_12k).unwrap() }.cast::<u8>();

        // 5) `align = 64` (Some) -> `align = 8192` (None) via shrink.
        // SAFETY: `p` is live with `l_12k`.
        let p = unsafe { alloc.shrink(p, l_12k, l_hi_8k).unwrap() }.cast::<u8>();
        assert_eq!((p.as_ptr() as usize) % 8192, 0);
        // SAFETY: `p` is valid for 8192 bytes.
        unsafe {
            assert!(std::slice::from_raw_parts(p.as_ptr(), 8192)
                .iter()
                .all(|&b| b == 0x33));
        }

        // 6) `align = 8192` (None) -> `align = 64` (Some) via non-zeroed grow, then
        //    `align = 64` (Some) -> `align = 8192` (None) via non-zeroed grow.
        // SAFETY: `p` is live with `l_hi_8k`.
        let p = unsafe { alloc.grow(p, l_hi_8k, l_16k).unwrap() }.cast::<u8>();
        // SAFETY: `p` is live with `l_16k`.
        let p = unsafe { alloc.grow(p, l_16k, l_hi_32k).unwrap() }.cast::<u8>();
        assert_eq!((p.as_ptr() as usize) % 8192, 0);
        // SAFETY: `p` is valid for 32 KiB.
        unsafe {
            assert!(std::slice::from_raw_parts(p.as_ptr(), 8192)
                .iter()
                .all(|&b| b == 0x33));
            alloc.deallocate(p, l_hi_32k);
        }

        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(tas.tagged_used(), 0);
        assert_eq!(tas.tracker_used(), 0);

        // 7) `trim_to` flushes calling thread's TLS and bumps `drain_epoch` when another thread
        //    still holds TLS reserve exceeding headroom under tight `rss_mem_limit`.
        let tas_lim = TestAllocatorState::new();
        tas_lim.set_mem_rss_limit(1024 * 1024);
        let alloc_lim = tas_lim.allocator();
        let l_64k = Layout::from_size_align(64 * 1024, 64).unwrap();
        let p_a = alloc_lim.allocate(l_64k).unwrap().cast::<u8>();
        // SAFETY: `p_a` came from `alloc_lim` with `l_64k`; under `rss_mem_limit = 1 MiB`
        // `tls_limit` is 32 KiB (< 64 KiB), so `deallocate` returns `p_a` to the global `POOL`.
        unsafe { alloc_lim.deallocate(p_a, l_64k) };

        // Park a peer thread holding 128 KiB in its own TLS cache so `POOL.reserved_bytes`
        // remains above `headroom` (64 KiB) even after the calling thread flushes its own TLS.
        // Capture `peer_epoch` at the moment the peer caches into TLS (not after `ready_rx.recv()`),
        // because `trim_to` rate-limits `drain_epoch` bumps to at most once per dirty epoch: if a
        // parallel test trims between peer's `deallocate` and `alloc_lim.allocate`, peer's epoch is
        // already invalidated and `alloc_lim.allocate` deliberately skips a redundant second bump.
        // Scoped thread + channels ensure neither side can deadlock if the other panics.
        let l_960k = Layout::from_size_align(960 * 1024, 64).unwrap();
        let (p_big_res, peer_epoch, epoch_after) = std::thread::scope(|scope| {
            let (ready_tx, ready_rx) = std::sync::mpsc::channel::<u64>();
            let (done_tx, done_rx) = std::sync::mpsc::channel::<bool>();
            scope.spawn(move || {
                let tas_peer = TestAllocatorState::new();
                let alloc_peer = tas_peer.allocator();
                let l_128k = Layout::from_size_align(128 * 1024, 64).unwrap();
                let p = alloc_peer.allocate(l_128k).unwrap().cast::<u8>();
                // SAFETY: `p` came from `alloc_peer` with `l_128k`; free puts it into peer's TLS.
                unsafe { alloc_peer.deallocate(p, l_128k) };
                let (peer_epoch, peer_bytes, peer_quota) = TLS_CACHE.with(|cell| {
                    // SAFETY: Thread-local access; no re-entrancy within `block_pool`.
                    let tls = unsafe { &*cell.get() };
                    (tls.epoch, tls.bytes, tls.quota)
                });
                assert_eq!(peer_bytes, 128 * 1024);
                assert!(peer_quota >= 128 * 1024);
                let _ = ready_tx.send(peer_epoch);
                if done_rx.recv().unwrap_or(false) {
                    TLS_CACHE.with(|cell| {
                        // SAFETY: Thread-local access; no re-entrancy within `block_pool`.
                        let tls = unsafe { &mut *cell.get() };
                        tls.sync_epoch(&POOL);
                        assert_eq!(tls.bytes, 0);
                        assert_eq!(tls.quota, 0);
                    });
                }
            });
            let peer_epoch = ready_rx
                .recv()
                .expect("peer thread failed before parking TLS reserve");

            let p_big_res = alloc_lim.allocate(l_960k);
            let epoch_after = POOL.drain_epoch.load(Ordering::Acquire);
            if p_big_res.is_ok() {
                TLS_CACHE.with(|cell| {
                    // SAFETY: Thread-local access; no re-entrancy within `block_pool`.
                    let tls = unsafe { &*cell.get() };
                    assert_eq!(tls.bytes, 0);
                    assert_eq!(tls.quota, 0);
                });
            }
            let _ = done_tx.send(p_big_res.is_ok());
            drop(done_tx);
            (p_big_res, peer_epoch, epoch_after)
        });

        let p_big = p_big_res.unwrap().cast::<u8>();
        assert!(epoch_after > peer_epoch);
        // SAFETY: `p_big` came from `alloc_lim` with `l_960k`.
        unsafe { alloc_lim.deallocate(p_big, l_960k) };
        assert_eq!(tas_lim.rss_mem_used(), 0);
    }

    #[test]
    fn round2_128_thread_contention_tls_release_large_cache_and_grow_headroom() {
        // 1. 128-thread contention on an isolated GlobalPool: TLS quota cap (75% of cap) ensures
        //    no combination of threads can pin 100% of global cap in TLS reserves, and explicit
        //    `flush_to_global` (`release_tls_reserve`) hands cached blocks cleanly back to Global.
        let iso = std::sync::Arc::new(IsolatedPool::new());
        let cap = 32 * 1024 * 1024; // 32 MiB
        let bin = bin_of(64 * 1024).unwrap();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(128));
        let mut handles = Vec::with_capacity(128);
        for tid in 0..128usize {
            let iso = std::sync::Arc::clone(&iso);
            let barrier = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let mut tls = TlsCache::new();
                barrier.wait();
                for iter in 0..64usize {
                    let p0 = iso.alloc(&mut tls, bin, false);
                    let p1 = iso.alloc(&mut tls, bin, false);
                    // SAFETY: `p0`, `p1` came from `iso.alloc(bin)`.
                    unsafe {
                        iso.free(&mut tls, p0, bin, cap, (tid + iter) as u64);
                        iso.free(&mut tls, p1, bin, cap, (tid + iter + 1) as u64);
                    }
                    assert!(
                        iso.reserved_bytes() <= cap,
                        "reserved {} exceeded cap {}",
                        iso.reserved_bytes(),
                        cap
                    );
                    if iter % 16 == 15 {
                        tls.flush_to_global(&iso.pool, cap, (tid + iter + 2) as u64, false);
                        assert_eq!(tls.bytes, 0);
                        assert_eq!(tls.quota, 0);
                    }
                }
                tls.flush_on_exit(&iso.pool, cap, 1000);
                assert_eq!(tls.bytes, 0);
                assert_eq!(tls.quota, 0);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert!(iso.reserved_bytes() <= cap);
        assert!(iso.global_bytes() <= cap);
        iso.pool.drain_global();
        assert_eq!(iso.global_bytes(), 0);
        assert_eq!(iso.reserved_bytes(), 0);

        // 2. Global `release_tls_reserve()` returns calling thread's TLS cache cleanly.
        {
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();
            let l_64k = Layout::from_size_align(64 * 1024, 64).unwrap();
            let p = alloc.allocate(l_64k).unwrap().cast::<u8>();
            // SAFETY: `p` came from `alloc` with `l_64k`.
            unsafe { alloc.deallocate(p, l_64k) };
            release_tls_reserve();
            TLS_CACHE.with(|cell| {
                // SAFETY: only this test thread accesses its own `TLS_CACHE`.
                let tls = unsafe { &*cell.get() };
                assert_eq!(tls.bytes, 0);
                assert_eq!(tls.quota, 0);
            });
            assert_eq!(tas.rss_mem_used(), 0);
        }

        // 3. `LargeCache` reuse, LRU eviction under `large_cap`, decay, trim, and drain.
        {
            let iso_large = IsolatedPool::new();
            let big_cap = 128 * 1024 * 1024; // large_cap = 32 MiB
            let l_16m = Layout::from_size_align(16 * 1024 * 1024, 64).unwrap();
            let l_8m = Layout::from_size_align(8 * 1024 * 1024, 64).unwrap();

            let p1 = Global.allocate(l_16m).unwrap().cast::<u8>();
            let p2 = Global.allocate(l_16m).unwrap().cast::<u8>();
            let p3 = Global.allocate(l_16m).unwrap().cast::<u8>();
            // SAFETY: `p1`, `p2`, `p3` were allocated from `Global` with `l_16m`.
            unsafe {
                iso_large.pool.push_large(p1, l_16m, big_cap, 10, false);
                iso_large.pool.push_large(p2, l_16m, big_cap, 20, false);
            }
            assert_eq!(iso_large.global_bytes(), 32 * 1024 * 1024);
            assert_eq!(iso_large.reserved_bytes(), 32 * 1024 * 1024);

            // Pushing a 3rd 16 MiB block must evict oldest (`p1`, ts=10) so bytes stay <= 32 MiB.
            // SAFETY: `p3` was allocated from `Global` with `l_16m`.
            unsafe { iso_large.pool.push_large(p3, l_16m, big_cap, 30, false) };
            assert_eq!(iso_large.global_bytes(), 32 * 1024 * 1024);
            assert_eq!(iso_large.reserved_bytes(), 32 * 1024 * 1024);

            // Popping reuses one of the cached 16 MiB blocks (`p2` or `p3`) and updates counters.
            let popped = iso_large
                .pool
                .pop_large(l_16m)
                .expect("expected cached 16 MiB block");
            assert_eq!(iso_large.global_bytes(), 16 * 1024 * 1024);
            assert_eq!(iso_large.reserved_bytes(), 16 * 1024 * 1024);
            // SAFETY: `popped` owns a `l_16m` allocation from `Global`.
            unsafe { Global.deallocate(popped, l_16m) };

            // Push an 8 MiB block at ts=100, then decay entries older than 50 ms at now=100.
            let p4 = Global.allocate(l_8m).unwrap().cast::<u8>();
            // SAFETY: `p4` was allocated from `Global` with `l_8m`.
            unsafe { iso_large.pool.push_large(p4, l_8m, big_cap, 100, false) };
            let decayed = iso_large.pool.decay_large_older_than(100, 50);
            assert_eq!(decayed, 16 * 1024 * 1024);
            assert_eq!(iso_large.global_bytes(), 8 * 1024 * 1024);
            assert_eq!(iso_large.reserved_bytes(), 8 * 1024 * 1024);

            iso_large.pool.trim_large_to(0);
            assert_eq!(iso_large.global_bytes(), 0);
            assert_eq!(iso_large.reserved_bytes(), 0);
        }

        // 4. `grow_impl` passes post-grow RSS headroom (`rss_headroom.saturating_sub(delta)`) when
        //    freeing the old block under a tight `rss_mem_limit` (H4).
        {
            let tas_lim = TestAllocatorState::new();
            tas_lim.set_mem_rss_limit(512 * 1024);
            let alloc_lim = tas_lim.allocator();
            let l_64k = Layout::from_size_align(64 * 1024, 64).unwrap();
            let l_448k = Layout::from_size_align(448 * 1024, 64).unwrap();
            let p = alloc_lim.allocate(l_64k).unwrap().cast::<u8>();
            // SAFETY: `p` is live with `l_64k`.
            let grown = unsafe { alloc_lim.grow(p, l_64k, l_448k).unwrap() }.cast::<u8>();
            // SAFETY: `grown` is live with `l_448k`.
            unsafe { alloc_lim.deallocate(grown, l_448k) };
            release_tls_reserve();
            assert_eq!(tas_lim.rss_mem_used(), 0);
        }
    }

    #[test]
    fn test_large_cache_16_slots_and_atomic_large_bytes_tracking() {
        let iso = IsolatedPool::new();
        let l_6m = Layout::from_size_align(6 * 1024 * 1024, 64).unwrap();

        assert_eq!(iso.pool.large_bytes.load(Ordering::Acquire), 0);
        // Empty fast-path trim/pop/decay/drain must succeed without altering counters.
        iso.pool.trim_large_to(0);
        assert!(iso.pool.pop_large(l_6m).is_none());
        assert_eq!(iso.pool.decay_large_older_than(1_000, 10), 0);
        iso.pool.drain_large();
        assert_eq!(iso.pool.large_bytes.load(Ordering::Acquire), 0);

        // Push 16 distinct 6 MiB blocks (96 MiB <= 128 MiB large_cap): all 16 fit without eviction!
        #[cfg(not(miri))]
        {
            let big_cap = 512 * 1024 * 1024; // large_cap = 128 MiB
            for i in 0..LARGE_CACHE_SLOTS {
                let p = Global.allocate(l_6m).unwrap().cast::<u8>();
                // SAFETY: `p` came from `Global.allocate(l_6m)`.
                unsafe { iso.pool.push_large(p, l_6m, big_cap, (i + 1) as u64, false) };
            }
            let expected = LARGE_CACHE_SLOTS * l_6m.size();
            assert_eq!(iso.pool.large_bytes.load(Ordering::Acquire), expected);
            assert_eq!(iso.global_bytes(), expected);

            // 17th push evicts the oldest slot, keeping total at 16 * 6 MiB.
            let p_extra = Global.allocate(l_6m).unwrap().cast::<u8>();
            // SAFETY: `p_extra` came from `Global.allocate(l_6m)`.
            unsafe { iso.pool.push_large(p_extra, l_6m, big_cap, 100, false) };
            assert_eq!(iso.pool.large_bytes.load(Ordering::Acquire), expected);

            // Pop one, decay one, trim down to 12 MiB, then drain remaining.
            let popped = iso.pool.pop_large(l_6m).unwrap();
            // SAFETY: `popped` came from `Global.allocate(l_6m)`.
            unsafe { Global.deallocate(popped, l_6m) };
            assert_eq!(
                iso.pool.large_bytes.load(Ordering::Acquire),
                expected - l_6m.size()
            );

            iso.pool.trim_large_to(12 * 1024 * 1024);
            assert_eq!(
                iso.pool.large_bytes.load(Ordering::Acquire),
                12 * 1024 * 1024
            );
            assert_eq!(iso.global_bytes(), 12 * 1024 * 1024);

            iso.pool.drain_large();
            assert_eq!(iso.pool.large_bytes.load(Ordering::Acquire), 0);
            assert_eq!(iso.global_bytes(), 0);
            assert_eq!(iso.reserved_bytes(), 0);
        }
    }

    #[test]
    fn test_tls_caches_up_to_4mib_block_and_16mib_total() {
        let iso = IsolatedPool::new();
        let mut tls = TlsCache::new();
        let cap = 128 * 1024 * 1024; // tls_limit = 16 MiB
        let bin_2m = bin_of(2 * 1024 * 1024).unwrap();
        let bin_4m = bin_of(4 * 1024 * 1024).unwrap();

        let p2 = iso.alloc(&mut tls, bin_2m, false);
        let p2_addr = p2.as_ptr() as usize;
        // SAFETY: `p2` came from `iso.alloc(bin_2m)`.
        unsafe { iso.free(&mut tls, p2, bin_2m, cap, 100) };
        assert_eq!(iso.global_bytes(), 0);
        assert_eq!(tls.bytes, 2 * 1024 * 1024);
        let p2_again = iso.alloc(&mut tls, bin_2m, false);
        assert_eq!(p2_again.as_ptr() as usize, p2_addr);

        let p4 = iso.alloc(&mut tls, bin_4m, false);
        let p4_addr = p4.as_ptr() as usize;
        // SAFETY: `p4` came from `iso.alloc(bin_4m)`.
        unsafe { iso.free(&mut tls, p4, bin_4m, cap, 100) };
        assert_eq!(iso.global_bytes(), 0);
        assert_eq!(tls.bytes, 4 * 1024 * 1024);
        let p4_again = iso.alloc(&mut tls, bin_4m, false);
        assert_eq!(p4_again.as_ptr() as usize, p4_addr);

        // SAFETY: both blocks came from `iso.alloc`.
        unsafe {
            os_dealloc(p2_again, bin_2m);
            os_dealloc(p4_again, bin_4m);
        }
        tls.flush_to_os(&iso.pool);
        assert_eq!(iso.reserved_bytes(), 0);
    }

    #[test]
    fn test_trim_to_rate_limits_drain_epoch_bumps() {
        // 1) Deterministic isolated test proving rate-limiting & zero bumps when no TLS reserved.
        let iso = IsolatedPool::new();
        let mut peer_tls = TlsCache::new();
        let cap = 16 * 1024 * 1024;
        let bin = bin_of(128 * 1024).unwrap();

        // With `tls_reserved_bytes == 0`, trimming must never bump `drain_epoch`.
        assert_eq!(iso.pool.try_bump_drain_epoch_for_trim(), None);
        assert_eq!(iso.pool.drain_epoch.load(Ordering::Acquire), 0);

        // Peer caches a block into TLS -> `tls_dirty_epoch` marks epoch 0 dirty.
        let p1 = iso.alloc(&mut peer_tls, bin, false);
        // SAFETY: `p1` came from `iso.alloc(bin)`.
        unsafe { iso.free(&mut peer_tls, p1, bin, cap, 100) };
        assert!(iso.pool.tls_reserved_bytes.load(Ordering::Acquire) > 0);

        // First trim bumps `drain_epoch` 0 -> 1.
        assert_eq!(iso.pool.try_bump_drain_epoch_for_trim(), Some(1));
        assert_eq!(iso.pool.drain_epoch.load(Ordering::Acquire), 1);

        // Repeated trims while peer remains parked must NOT bump `drain_epoch` again.
        for _ in 0..64 {
            assert_eq!(iso.pool.try_bump_drain_epoch_for_trim(), None);
        }
        assert_eq!(iso.pool.drain_epoch.load(Ordering::Acquire), 1);

        // Peer wakes up, syncs epoch 1, and reserves fresh TLS -> next trim bumps 1 -> 2 once.
        let p2 = iso.alloc(&mut peer_tls, bin, false);
        // SAFETY: `p2` came from `iso.alloc(bin)`.
        unsafe { iso.free(&mut peer_tls, p2, bin, cap, 200) };
        assert_eq!(iso.pool.try_bump_drain_epoch_for_trim(), Some(2));
        for _ in 0..64 {
            assert_eq!(iso.pool.try_bump_drain_epoch_for_trim(), None);
        }
        assert_eq!(iso.pool.drain_epoch.load(Ordering::Acquire), 2);

        peer_tls.flush_to_os(&iso.pool);
        assert_eq!(iso.pool.tls_reserved_bytes.load(Ordering::Acquire), 0);
        assert_eq!(iso.reserved_bytes(), 0);

        // 2) Exercise global `trim_to(0)` with a live parked peer thread.
        std::thread::scope(|scope| {
            let (ready_tx, ready_rx) = std::sync::mpsc::channel::<u64>();
            let (done_tx, done_rx) = std::sync::mpsc::channel::<bool>();
            scope.spawn(move || {
                let tas_peer = TestAllocatorState::new();
                let alloc_peer = tas_peer.allocator();
                let l_128k = Layout::from_size_align(128 * 1024, 64).unwrap();
                let p = alloc_peer.allocate(l_128k).unwrap().cast::<u8>();
                // SAFETY: `p` came from `alloc_peer` with `l_128k`; caches into peer's TLS.
                unsafe { alloc_peer.deallocate(p, l_128k) };
                let peer_epoch = TLS_CACHE.with(|cell| {
                    // SAFETY: Thread-local access; no re-entrancy within `block_pool`.
                    unsafe { (*cell.get()).epoch }
                });
                let _ = ready_tx.send(peer_epoch);
                if done_rx.recv().unwrap_or(false) {
                    TLS_CACHE.with(|cell| {
                        // SAFETY: Thread-local access; no re-entrancy within `block_pool`.
                        let tls = unsafe { &mut *cell.get() };
                        tls.sync_epoch(&POOL);
                        assert_eq!(tls.bytes, 0);
                        assert_eq!(tls.quota, 0);
                    });
                }
            });
            let peer_epoch = ready_rx.recv().expect("peer failed to reserve TLS");
            trim_to(0);
            assert!(POOL.drain_epoch.load(Ordering::Acquire) > peer_epoch);
            let _ = done_tx.send(true);
            drop(done_tx);
        });
    }
}
