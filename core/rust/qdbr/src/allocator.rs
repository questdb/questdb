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
use std::alloc::{AllocError, Allocator, AllocatorClone, Global, Layout};
use std::cell::RefCell;
use std::fmt::{Display, Formatter};
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering};

use qdb_core::memory_tracker::{Breach, MemoryScope, MemoryTracker, Workload};

pub mod block_pool;

#[cfg(test)]
use std::sync::Arc;

// We use a thread local to store additional allocation error information.
// We do this since we can't pass it back via the Allocator trait's return type.
thread_local! {
    static ALLOC_ERROR: RefCell<Option<AllocFailure>> = const { RefCell::new(None) };
}

/// The bytes that a thread counts for itself before it writes them to the counters that all
/// threads share, as `MemoryTracker.java` has it for its Resource Groups.
const MAX_UNSHARED_BYTES: usize = 64 * 1024;

/// What a thread took and gave back in a [`CountedCall`], and the shared counters do not show
/// yet.
struct Unshared {
    /// Who has these counters.
    owner: QdbAllocator,
    bytes: isize,
    /// The bytes for the tracker of the query.
    query_bytes: isize,
    mallocs: usize,
    reallocs: usize,
    frees: usize,
}

enum Counting {
    /// Each allocation writes the shared counters.
    Shared,
    /// The thread is in a [`CountedCall`].
    Own(Option<Unshared>),
}

thread_local! {
    static COUNTING: RefCell<Counting> = const { RefCell::new(Counting::Shared) };
}

/// A call of a kernel, whose allocations its thread counts for itself: threads that all write
/// the same counters wait for each other, and take 20 times as long for an allocation when
/// they are eight. The shared counters show what the call kept when it ends, and during the
/// call all but [`MAX_UNSHARED_BYTES`], or a 1,024th of the query's limit when that is less.
/// A thread checks the limit with its own bytes added, so a query passes its limit by no more
/// than what its other threads have not shared yet.
pub struct CountedCall {
    is_outermost: bool,
    /// The call ends on the thread that began it.
    _thread: PhantomData<*const ()>,
}

impl CountedCall {
    pub fn begin() -> Self {
        let is_outermost = COUNTING.with_borrow_mut(|counting| {
            let is_outermost = matches!(counting, Counting::Shared);
            if is_outermost {
                *counting = Counting::Own(None);
            }
            is_outermost
        });
        Self { is_outermost, _thread: PhantomData }
    }
}

impl Drop for CountedCall {
    fn drop(&mut self) {
        if self.is_outermost {
            if let Counting::Own(Some(unshared)) = COUNTING.replace(Counting::Shared) {
                unshared.share();
            }
        }
    }
}

impl Unshared {
    fn new(owner: QdbAllocator) -> Self {
        Self {
            owner,
            bytes: 0,
            query_bytes: 0,
            mallocs: 0,
            reallocs: 0,
            frees: 0,
        }
    }

    /// Writes the shared counters.
    fn share(self) {
        let owner = &self.owner;
        owner.share_bytes(self.bytes);
        if let Some(tracker) = owner.memory_tracker() {
            tracker.settle(self.query_bytes);
        }
        for (calls, counter) in [
            (self.mallocs, &owner.mem_tracking().malloc_count),
            (self.reallocs, &owner.mem_tracking().realloc_count),
            (self.frees, &owner.mem_tracking().free_count),
        ] {
            if calls > 0 {
                counter.fetch_add(calls, COUNTER_ORDERING);
            }
        }
    }

    /// Adds bytes, of which the shared counters soon learn when they are many.
    fn add_bytes(&mut self, bytes: isize) {
        if let Some(total) = self.bytes.checked_add(bytes) {
            if bytes.unsigned_abs() >= MAX_UNSHARED_BYTES
                || total.unsigned_abs() >= MAX_UNSHARED_BYTES
            {
                self.bytes = 0;
                self.owner.share_bytes(total);
            } else {
                self.bytes = total;
            }
        } else {
            self.owner.share_bytes(std::mem::take(&mut self.bytes));
            self.owner.share_bytes(bytes);
        }
    }
}

/// Takes (and clears) the last allocation error that occurred.
/// This may be `None` if no error occurred, or if the error was cleared.
/// This operates on top of a thread-local and augments the (lack of) details
/// provided by the `AllocError` type.
pub fn take_last_alloc_error() -> Option<AllocFailure> {
    ALLOC_ERROR.with(|error| error.borrow_mut().take())
}

#[derive(Debug, Copy, Clone)]
pub enum AllocFailure {
    /// The underlying allocator failed to allocate memory.
    OutOfMemory {
        /// What was requested.
        requested_size: usize,
    },

    /// A memory limit would have been exceeded.
    MemoryLimitExceeded {
        /// What was requested.
        requested_size: usize,

        /// The memory tag that was used for the allocation request.
        memory_tag: i32,

        /// Which scope tripped the breach: global or per-query.
        scope: MemoryScope,

        /// What the tracker counts for, `None` for the global limit.
        workload: Option<Workload>,

        /// The memory limit at the time of the breach (corresponds to `scope`).
        rss_mem_limit: usize,

        /// The memory used at the time of the breach (corresponds to `scope`).
        rss_mem_used: usize,
    },
}

fn save_oom_err(alloc_error: AllocError, requested_size: usize) -> AllocError {
    ALLOC_ERROR.with(|error| {
        *error.borrow_mut() = Some(AllocFailure::OutOfMemory { requested_size });
    });
    alloc_error
}

impl Display for AllocFailure {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            AllocFailure::OutOfMemory { requested_size } => {
                write!(f, "out of memory when allocating {requested_size}")
            }
            // as `MemoryTracker.java` and `Unsafe.java` word them
            AllocFailure::MemoryLimitExceeded {
                requested_size,
                memory_tag,
                scope,
                workload: Some(Workload { name, query_id }),
                rss_mem_limit,
                rss_mem_used,
            } => {
                let scope = match scope {
                    MemoryScope::Configuration => "configuration",
                    MemoryScope::Global => "global",
                    MemoryScope::Group => "group",
                    MemoryScope::Process => "process",
                    MemoryScope::Query => "query",
                };
                write!(
                    f,
                    "query memory limit exceeded [workload={name}, queryId={query_id}, scope={scope}, \
                     limit={rss_mem_limit}, used={rss_mem_used}, size={requested_size}, memoryTag={memory_tag}]",
                )
            }
            AllocFailure::MemoryLimitExceeded {
                requested_size,
                memory_tag,
                workload: None,
                rss_mem_limit,
                rss_mem_used,
                ..
            } => write!(
                f,
                "global RSS memory limit exceeded [usage={rss_mem_used}, RSS_MEM_LIMIT={rss_mem_limit}, \
                 size={requested_size}, memoryTag={memory_tag}]",
            ),
        }
    }
}

impl std::error::Error for AllocFailure {}

#[repr(C)]
pub struct MemTracking {
    /// Resident set size memory used. Updated on each allocation, reallocation and deallocation,
    /// also from Java. This is regardless of the memory tag used.
    rss_mem_used: AtomicUsize,

    /// Resident set size memory limit. Can be updated. Set to 0 for no explicit limit.
    rss_mem_limit: AtomicUsize,

    /// The total number of allocation calls.
    malloc_count: AtomicUsize,

    /// The total number of reallocation (grow or shrink) calls.
    realloc_count: AtomicUsize,

    /// The total number of free calls.
    free_count: AtomicUsize,

    /// Tracking non-rss memory, such as mmap.
    _non_rss_mem_used: AtomicUsize,
}

impl Default for MemTracking {
    fn default() -> Self {
        Self::new()
    }
}

impl MemTracking {
    pub const fn new() -> Self {
        Self {
            rss_mem_used: AtomicUsize::new(0),
            rss_mem_limit: AtomicUsize::new(0),
            malloc_count: AtomicUsize::new(0),
            realloc_count: AtomicUsize::new(0),
            free_count: AtomicUsize::new(0),
            _non_rss_mem_used: AtomicUsize::new(0),
        }
    }
}

/// The counters of an allocator, which they outlast, with every list that has a copy of it.
/// `Unsafe.java` lays out the accounts that Java has: those of a memory tag stay until the
/// process ends, those of a query's tracker until Java frees the counters of the tracker.
#[repr(C)]
pub struct Accounts {
    /// Global counters.
    mem_tracking: *const MemTracking,

    /// Per-workload counters. `null` when the allocator is not bound to a
    /// per-query memory tracker (the OSS default for table-pool, log, and
    /// other process-lifetime allocations).
    memory_tracker: *const MemoryTracker,

    /// The total memory used for the specific memory tag.
    tagged_used: *const AtomicUsize,

    /// Memory category. See `MemoryTag.java` for possible values.
    memory_tag: i32,

    /// The bytes that this allocator alone gave out, which `KeptMemory.java` moves from the
    /// tracker of one query to that of the next, while no call runs. `null` for others.
    own_used: *const AtomicUsize,
}

/// `Unsafe.java` writes the fields at these places.
const _: () = assert!(
    size_of::<QdbAllocator>() == 8
        && size_of::<Accounts>() == 40
        && std::mem::offset_of!(Accounts, mem_tracking) == 0
        && std::mem::offset_of!(Accounts, memory_tracker) == 8
        && std::mem::offset_of!(Accounts, tagged_used) == 16
        && std::mem::offset_of!(Accounts, memory_tag) == 24
        && std::mem::offset_of!(Accounts, own_used) == 32
);

// SAFETY: the pointers lead to counters that Java allocates before any
// allocator and frees after them all, and every access to a counter is atomic,
// so threads may share an allocator and what it allocated. `Unsafe.java` and
// the queries that own a tracker keep that order.
unsafe impl Send for Accounts {}
// SAFETY: as above.
unsafe impl Sync for Accounts {}

impl Accounts {
    pub const fn new(
        mem_tracking: *const MemTracking,
        memory_tracker: *const MemoryTracker,
        tagged_used: *const AtomicUsize,
        memory_tag: i32,
    ) -> Self {
        Self {
            mem_tracking,
            memory_tracker,
            tagged_used,
            memory_tag,
            own_used: std::ptr::null(),
        }
    }

    /// An allocator that counts here. The accounts stay in their place for as long as it does,
    /// and whatever it allocated.
    #[cfg(not(test))]
    pub const fn allocator(&self) -> QdbAllocator {
        QdbAllocator(NonNull::from_ref(self))
    }
}

/// Custom allocator that fails once a memory limit watermark is reached.
/// It also tracks memory usage for a specific memory tag.
/// See `Unsafe.java` for the Java side of this.
///
/// Every list has a copy, so it is no more than the address of its [`Accounts`].
#[derive(Clone)]
#[cfg(not(test))]
#[repr(transparent)]
pub struct QdbAllocator(NonNull<Accounts>);

#[cfg(test)]
#[derive(Clone)]
pub struct QdbAllocator(Arc<TestAccounts>);

/// The accounts of a [`TestAllocatorState`], and the counters.
#[cfg(test)]
struct TestAccounts {
    accounts: Accounts,
    mem_tracking: Arc<MemTracking>,
    memory_tracker: Option<Arc<MemoryTracker>>,
    tagged_used: Arc<AtomicUsize>,
}

const RSS_ORDERING: Ordering = Ordering::SeqCst;
const COUNTER_ORDERING: Ordering = Ordering::AcqRel;
const MIN_ALLOC_ALIGNMENT: usize = std::mem::align_of::<u128>();

// SAFETY: threads share the accounts, see there.
#[cfg(not(test))]
unsafe impl Send for QdbAllocator {}
// SAFETY: as above.
#[cfg(not(test))]
unsafe impl Sync for QdbAllocator {}

// SAFETY: every allocator allocates from `Global`, and a clone charges the same
// counters, so a clone frees what the allocator it came from allocated.
unsafe impl AllocatorClone for QdbAllocator {}

impl QdbAllocator {
    /// Whether both charge the same counters.
    pub fn shares_accounts(&self, other: &Self) -> bool {
        std::ptr::eq(self.accounts(), other.accounts())
    }

    #[cfg(not(test))]
    fn accounts(&self) -> &Accounts {
        // SAFETY: the accounts outlast their allocators.
        unsafe { self.0.as_ref() }
    }

    #[cfg(test)]
    fn accounts(&self) -> &Accounts {
        &self.0.accounts
    }

    fn mem_tracking(&self) -> &MemTracking {
        // SAFETY: the counters outlast the accounts, here and below.
        unsafe { &*self.accounts().mem_tracking }
    }

    fn memory_tracker(&self) -> Option<&MemoryTracker> {
        unsafe { self.accounts().memory_tracker.as_ref() }
    }

    fn tagged_used(&self) -> &AtomicUsize {
        unsafe { &*self.accounts().tagged_used }
    }

    fn own_used(&self) -> Option<&AtomicUsize> {
        unsafe { self.accounts().own_used.as_ref() }
    }

    /// Whether both write the same counters.
    fn counts_with(&self, other: &Self) -> bool {
        std::ptr::eq(self.accounts(), other.accounts())
    }

    fn aligned_layout(layout: Layout) -> Result<Layout, AllocError> {
        let alignment = layout.align().max(MIN_ALLOC_ALIGNMENT);
        // Raising the alignment lowers the size ceiling Layout permits, so a
        // request within MIN_ALLOC_ALIGNMENT bytes of isize::MAX is rejected
        // here. Report it as an allocation failure instead of panicking; a
        // panic in JNI-called Rust aborts the JVM.
        Layout::from_size_align(layout.size(), alignment)
            .map_err(|_| save_oom_err(AllocError, layout.size()))
    }

    /// Runs `count` with what the thread counts for this allocator, or returns `None` outside
    /// of a [`CountedCall`].
    #[inline]
    fn count_unshared<R>(&self, count: impl FnOnce(&mut Unshared) -> R) -> Option<R> {
        COUNTING.with_borrow_mut(|counting| {
            let Counting::Own(own) = counting else {
                return None;
            };
            if let Some(other) = own.take_if(|unshared| !unshared.owner.counts_with(self)) {
                other.share();
            }
            Some(count(
                own.get_or_insert_with(|| Unshared::new(self.clone())),
            ))
        })
    }

    /// Adds `bytes`, or takes them off when they are negative.
    fn share_bytes(&self, bytes: isize) {
        if bytes != 0 {
            // the counters wrap around, so adding a negative number takes it off
            let bytes = bytes as usize;
            self.tagged_used().fetch_add(bytes, COUNTER_ORDERING);
            self.mem_tracking()
                .rss_mem_used
                .fetch_add(bytes, COUNTER_ORDERING);
            if let Some(own_used) = self.own_used() {
                own_used.fetch_add(bytes, COUNTER_ORDERING);
            }
        }
    }

    fn check_alloc_limit(&self, requested_size: usize) -> Result<(), AllocError> {
        // Global RSS limit first so its diagnostic wins when both are breached.
        let global = self.mem_tracking();
        let rss_mem_limit = global.rss_mem_limit.load(Ordering::Relaxed);
        if rss_mem_limit > 0 {
            // Query `count_unshared` before loading `global.rss_mem_used` so any unshared bytes
            // belonging to another allocator are flushed into `global.rss_mem_used` first.
            let unshared = self.count_unshared(|unshared| unshared.bytes).unwrap_or(0);
            // the counter may be negative for a moment, when a thread freed what another one
            // still counts for itself
            let rss_mem_used = global.rss_mem_used.load(RSS_ORDERING) as isize;
            let rss_mem_used = rss_mem_used.saturating_add(unshared).max(0) as usize;
            let new_rss_mem_used = rss_mem_used.saturating_add(requested_size);
            if new_rss_mem_used > rss_mem_limit {
                ALLOC_ERROR.with(|error| {
                    *error.borrow_mut() = Some(AllocFailure::MemoryLimitExceeded {
                        memory_tag: self.accounts().memory_tag,
                        requested_size,
                        scope: MemoryScope::Global,
                        workload: None,
                        rss_mem_limit,
                        rss_mem_used,
                    });
                });
                return Err(AllocError);
            }
            let headroom = rss_mem_limit - new_rss_mem_used;
            if block_pool::reserved_bytes() > headroom {
                block_pool::trim_to(headroom);
            }
        }
        Ok(())
    }

    /// Checks the global limit, charges the per-query tracker and runs the
    /// backing allocation. A failed allocation returns the tracker charge.
    fn reserve_then(
        &self,
        size: usize,
        allocate: impl FnOnce() -> Result<NonNull<[u8]>, AllocError>,
    ) -> Result<NonNull<[u8]>, AllocError> {
        self.check_alloc_limit(size)?;
        let tracker_reserved = self.reserve_tracker(size)?;
        allocate().map_err(|error| {
            if tracker_reserved {
                self.credit_tracker(size);
            }
            save_oom_err(error, size)
        })
    }

    fn reserve_tracker(&self, requested_size: usize) -> Result<bool, AllocError> {
        let Some(tracker) = self.memory_tracker() else {
            return Ok(false);
        };
        if let Err(breach) = self.charge_tracker(tracker, requested_size) {
            ALLOC_ERROR.with(|error| {
                *error.borrow_mut() = Some(AllocFailure::MemoryLimitExceeded {
                    memory_tag: self.accounts().memory_tag,
                    requested_size,
                    scope: breach.scope,
                    workload: Some(tracker.workload()),
                    rss_mem_limit: breach.limit,
                    rss_mem_used: breach.used,
                });
            });
            return Err(AllocError);
        }
        Ok(true)
    }

    /// Charges the query, in a [`CountedCall`] together with the bytes before that the tracker
    /// does not know yet.
    fn charge_tracker(&self, tracker: &MemoryTracker, bytes: usize) -> Result<(), Breach> {
        if bytes > isize::MAX as usize {
            return Err(Breach {
                limit: tracker.limit(),
                scope: MemoryScope::Configuration,
                used: tracker.used(),
            });
        }
        let Some(threshold) = tracker.unshared_threshold(MAX_UNSHARED_BYTES) else {
            // it has a count for each thread itself
            return tracker.try_charge(bytes);
        };
        self.count_unshared(|unshared| {
            let Some(total) = unshared.query_bytes.checked_add_unsigned(bytes) else {
                return Err(Breach {
                    limit: tracker.limit(),
                    scope: MemoryScope::Configuration,
                    used: tracker.used().saturating_add_signed(unshared.query_bytes),
                });
            };
            if total >= threshold as isize || !tracker.has_room(total) {
                debug_assert!(total > 0);
                tracker
                    .try_charge(total as usize)
                    .map_err(|breach| Breach {
                        // what the thread took before is in use too
                        used: breach.used.saturating_add_signed(unshared.query_bytes),
                        ..breach
                    })?;
                unshared.query_bytes = 0;
            } else {
                unshared.query_bytes = total;
            }
            Ok(())
        })
        .unwrap_or_else(|| tracker.try_charge(bytes))
    }

    fn credit_tracker(&self, bytes: usize) {
        let Some(tracker) = self.memory_tracker() else {
            return;
        };
        let counted = tracker
            .unshared_threshold(MAX_UNSHARED_BYTES)
            .and_then(|threshold| {
                self.count_unshared(|unshared| {
                    if let Some(next) = unshared.query_bytes.checked_sub_unsigned(bytes) {
                        if next <= -(threshold as isize) {
                            unshared.query_bytes = 0;
                            tracker.settle(next);
                        } else {
                            unshared.query_bytes = next;
                        }
                    } else {
                        tracker.settle(std::mem::take(&mut unshared.query_bytes));
                        tracker.credit(bytes);
                    }
                })
            });
        if counted.is_none() {
            tracker.credit(bytes);
        }
    }

    /// Charges the requested `layout.size()`, not the slice length the allocator
    /// returned. `deallocate` only ever sees `layout.size()` (the true length is
    /// not recoverable at free time), so tracking the requested size on both
    /// sides keeps the counters exactly balanced. An allocator that returns
    /// excess capacity would otherwise drift `tracker_used` upward forever, and
    /// a drifted counter makes every later `check_alloc_limit` spuriously fail.
    /// `check_alloc_limit` already gates on the requested size, so this also
    /// keeps the limit check and the counter consistent. With std `Global`, which
    /// returns exactly `layout.size()`, the two are identical anyway.
    fn track_allocate(&self, requested_size: usize) {
        let counted = self.count_unshared(|unshared| {
            unshared.add_bytes(requested_size as isize);
            unshared.mallocs += 1;
        });
        if counted.is_none() {
            self.share_bytes(requested_size as isize);
            self.mem_tracking()
                .malloc_count
                .fetch_add(1, COUNTER_ORDERING);
        }
    }

    fn track_grow(&self, delta: usize) {
        self.track_resize(delta as isize);
    }

    fn track_shrink(&self, delta: usize) {
        self.track_resize(-(delta as isize));
        if delta > 0 {
            self.credit_tracker(delta);
        }
    }

    fn track_resize(&self, delta: isize) {
        let counted = self.count_unshared(|unshared| {
            unshared.add_bytes(delta);
            unshared.reallocs += 1;
        });
        if counted.is_none() {
            self.share_bytes(delta);
            self.mem_tracking()
                .realloc_count
                .fetch_add(1, COUNTER_ORDERING);
        }
    }

    fn track_deallocate(&self, freed_size: usize) {
        let counted = self.count_unshared(|unshared| {
            unshared.add_bytes(-(freed_size as isize));
            unshared.frees += 1;
        });
        if counted.is_none() {
            self.share_bytes(-(freed_size as isize));
            self.mem_tracking()
                .free_count
                .fetch_add(1, COUNTER_ORDERING);
        }
        self.credit_tracker(freed_size);
    }

    /// Reserves `bytes` of externally-allocated native memory against the
    /// per-query tracker before the backing allocation is allowed to happen.
    /// Returns an
    /// error (recording the breach via `take_last_alloc_error`, exactly as a
    /// rejected `allocate` does) when the per-query or global limit would be
    /// crossed.
    ///
    /// Used for native memory QuestDB allocates outside this allocator yet
    /// still wants the per-query limit to bound -- notably the Parquet
    /// VarcharSlice decode `page_buffers`, whose payload bytes are backed by
    /// the system allocator rather than an `AcVec`. Only the per-query counter
    /// is adjusted; the RSS and tagged counters are deliberately left untouched
    /// because the backing allocation is already invisible to them. Every
    /// successful charge must be balanced by an equal `credit_tracked` once the
    /// bytes are released, or the per-query counter drifts upward.
    pub fn charge_tracked(&self, bytes: usize) -> Result<(), AllocError> {
        if bytes == 0 {
            return Ok(());
        }
        self.check_alloc_limit(bytes)?;
        self.reserve_tracker(bytes)?;
        Ok(())
    }

    /// The memory limit of the query, or `None` without one. A structure that
    /// can choose between speed and memory chooses by it.
    pub fn query_limit(&self) -> Option<usize> {
        let limit = self.memory_tracker()?.limit();
        (limit > 0).then_some(limit)
    }

    /// Whether `bytes` more fit the memory limit of the query, which reserves nothing.
    pub fn has_room(&self, bytes: usize) -> bool {
        let Ok(bytes) = isize::try_from(bytes) else {
            return self
                .memory_tracker()
                .is_none_or(|tracker| tracker.limit() == 0);
        };
        self.memory_tracker()
            .is_none_or(|tracker| tracker.has_room(bytes))
    }

    /// One of `parts` parts of the bytes that the memory limit of the query leaves, or
    /// `usize::MAX` without a limit: the most that a structure makes room for before it needs it,
    /// as what it does not fill, no other can use.
    pub fn free_share(&self, parts: usize) -> usize {
        let tracker = self.memory_tracker().filter(|tracker| tracker.limit() > 0);
        tracker.map_or(usize::MAX, |tracker| {
            tracker.limit().saturating_sub(tracker.used()) / parts.max(1)
        })
    }

    /// Releases `bytes` previously reserved with `charge_tracked`. The RSS and
    /// tagged counters are left untouched, mirroring `charge_tracked`.
    pub fn credit_tracked(&self, bytes: usize) {
        if bytes > 0 {
            self.credit_tracker(bytes);
        }
    }
    /// Returns `(rss_mem_limit, rss_headroom)` for bounding pooled caching near the global RSS
    /// limit (`scheduler M2`). When `rss_mem_limit == 0`, does one relaxed load and returns
    /// `(0, usize::MAX)`.
    #[inline]
    fn pool_rss_cap(&self) -> (usize, usize) {
        let global = self.mem_tracking();
        let rss_limit = global.rss_mem_limit.load(Ordering::Relaxed);
        if rss_limit == 0 {
            return (0, usize::MAX);
        }
        let unshared = self.count_unshared(|u| u.bytes).unwrap_or(0);
        let used = (global.rss_mem_used.load(Ordering::Relaxed) as isize)
            .saturating_add(unshared)
            .max(0) as usize;
        (rss_limit, rss_limit.saturating_sub(used))
    }

    unsafe fn grow_impl(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
        is_zeroed: bool,
    ) -> Result<NonNull<[u8]>, AllocError> {
        debug_assert!(new_layout.size() >= old_layout.size());
        let old_aligned = Self::aligned_layout(old_layout)?;
        let new_aligned = Self::aligned_layout(new_layout)?;
        let delta = new_layout.size() - old_layout.size();
        if delta == 0 {
            let (rss_limit, rss_headroom) = self.pool_rss_cap();
            let allocated = match (
                block_pool::pool_bin(old_aligned),
                block_pool::pool_bin(new_aligned),
            ) {
                (Some(old_bin), Some(new_bin)) if old_bin == new_bin => {
                    NonNull::slice_from_raw_parts(ptr, new_layout.size())
                }
                (None, None) if new_aligned.align() == old_aligned.align() => {
                    NonNull::slice_from_raw_parts(ptr, new_layout.size())
                }
                (None, Some(new_bin)) => {
                    let new_slice = block_pool::alloc(new_bin, new_layout.size(), false)
                        .map_err(|error| save_oom_err(error, new_layout.size()))?;
                    std::ptr::copy_nonoverlapping(
                        ptr.as_ptr(),
                        new_slice.as_ptr().cast::<u8>(),
                        old_layout.size(),
                    );
                    #[cfg(test)]
                    ptr.write_bytes(0xA5, old_aligned.size());
                    block_pool::free_large(ptr, old_aligned, rss_limit, rss_headroom);
                    new_slice
                }
                (Some(old_bin), None) => {
                    let new_slice =
                        block_pool::global_alloc_with_retry(|| Global.allocate(new_aligned))
                            .map_err(|error| save_oom_err(error, new_layout.size()))?;
                    block_pool::advise_hugepage(new_slice.cast::<u8>(), new_aligned.size());
                    std::ptr::copy_nonoverlapping(
                        ptr.as_ptr(),
                        new_slice.as_ptr().cast::<u8>(),
                        old_layout.size(),
                    );
                    #[cfg(test)]
                    ptr.write_bytes(0xA5, old_aligned.size());
                    block_pool::free(ptr, old_bin, rss_limit, rss_headroom);
                    NonNull::slice_from_raw_parts(new_slice.cast(), new_layout.size())
                }
                (None, None) => block_pool::global_alloc_with_retry(|| {
                    Global.grow(ptr, old_aligned, new_aligned)
                })
                .map_err(|error| save_oom_err(error, new_layout.size()))?,
                (Some(_), Some(_)) => unreachable!("equal sizes always map to the same bin"),
            };
            self.track_grow(0);
            return Ok(allocated);
        }
        let (rss_limit, rss_headroom) = self.pool_rss_cap();
        let post_grow_headroom = rss_headroom.saturating_sub(delta);
        let allocated = self.reserve_then(delta, || unsafe {
            match (
                block_pool::pool_bin(old_aligned),
                block_pool::pool_bin(new_aligned),
            ) {
                (Some(old_bin), Some(new_bin)) if old_bin == new_bin => {
                    if is_zeroed {
                        ptr.as_ptr().add(old_layout.size()).write_bytes(0, delta);
                    }
                    Ok(NonNull::slice_from_raw_parts(ptr, new_layout.size()))
                }
                (Some(old_bin), Some(new_bin)) => {
                    let new_slice = block_pool::alloc_for_grow(
                        new_bin,
                        old_layout.size(),
                        new_layout.size(),
                        is_zeroed,
                    )?;
                    std::ptr::copy_nonoverlapping(
                        ptr.as_ptr(),
                        new_slice.as_ptr().cast::<u8>(),
                        old_layout.size(),
                    );
                    #[cfg(test)]
                    ptr.write_bytes(0xA5, old_aligned.size());
                    block_pool::free(ptr, old_bin, rss_limit, post_grow_headroom);
                    Ok(new_slice)
                }
                (None, Some(new_bin)) => {
                    let new_slice = block_pool::alloc_for_grow(
                        new_bin,
                        old_layout.size(),
                        new_layout.size(),
                        is_zeroed,
                    )?;
                    std::ptr::copy_nonoverlapping(
                        ptr.as_ptr(),
                        new_slice.as_ptr().cast::<u8>(),
                        old_layout.size(),
                    );
                    #[cfg(test)]
                    ptr.write_bytes(0xA5, old_aligned.size());
                    block_pool::free_large(ptr, old_aligned, rss_limit, post_grow_headroom);
                    Ok(new_slice)
                }
                (Some(old_bin), None) => {
                    let cached = if !is_zeroed || new_aligned.align() > 16 {
                        block_pool::try_pop_large(new_aligned, new_layout.size(), false)
                    } else {
                        None
                    };
                    let new_slice = if let Some(cached) = cached {
                        if is_zeroed {
                            cached
                                .as_ptr()
                                .cast::<u8>()
                                .add(old_layout.size())
                                .write_bytes(0, delta);
                        }
                        cached
                    } else {
                        let raw = block_pool::global_alloc_with_retry(|| {
                            if is_zeroed {
                                Global.allocate_zeroed(new_aligned)
                            } else {
                                Global.allocate(new_aligned)
                            }
                        })?;
                        block_pool::advise_hugepage(raw.cast::<u8>(), new_aligned.size());
                        raw
                    };
                    std::ptr::copy_nonoverlapping(
                        ptr.as_ptr(),
                        new_slice.as_ptr().cast::<u8>(),
                        old_layout.size(),
                    );
                    #[cfg(test)]
                    ptr.write_bytes(0xA5, old_aligned.size());
                    block_pool::free(ptr, old_bin, rss_limit, post_grow_headroom);
                    Ok(NonNull::slice_from_raw_parts(
                        new_slice.cast(),
                        new_layout.size(),
                    ))
                }
                (None, None) => {
                    let raw = block_pool::global_alloc_with_retry(|| {
                        if is_zeroed {
                            Global.grow_zeroed(ptr, old_aligned, new_aligned)
                        } else {
                            Global.grow(ptr, old_aligned, new_aligned)
                        }
                    })?;
                    block_pool::advise_hugepage(raw.cast::<u8>(), new_aligned.size());
                    Ok(raw)
                }
            }
        })?;
        self.track_grow(delta);
        Ok(allocated)
    }
}

unsafe impl Allocator for QdbAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let aligned_layout = Self::aligned_layout(layout)?;
        let allocated = self.reserve_then(layout.size(), || {
            if let Some(bin) = block_pool::pool_bin(aligned_layout) {
                block_pool::alloc(bin, layout.size(), false)
            } else if let Some(cached) =
                block_pool::try_pop_large(aligned_layout, layout.size(), false)
            {
                Ok(cached)
            } else {
                let raw = block_pool::global_alloc_with_retry(|| Global.allocate(aligned_layout))?;
                block_pool::advise_hugepage(raw.cast::<u8>(), aligned_layout.size());
                Ok(raw)
            }
        })?;
        self.track_allocate(layout.size());
        Ok(allocated)
    }

    fn allocate_zeroed(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let aligned_layout = Self::aligned_layout(layout)?;
        let allocated = self.reserve_then(layout.size(), || {
            if let Some(bin) = block_pool::pool_bin(aligned_layout) {
                block_pool::alloc(bin, layout.size(), true)
            } else {
                let cached = if aligned_layout.align() > 16 {
                    block_pool::try_pop_large(aligned_layout, layout.size(), true)
                } else {
                    None
                };
                if let Some(cached) = cached {
                    Ok(cached)
                } else {
                    let raw = block_pool::global_alloc_with_retry(|| {
                        Global.allocate_zeroed(aligned_layout)
                    })?;
                    block_pool::advise_hugepage(raw.cast::<u8>(), aligned_layout.size());
                    Ok(raw)
                }
            }
        })?;
        self.track_allocate(layout.size());
        Ok(allocated)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // A live block was accepted by allocate(), so aligned_layout cannot fail
        // here. Gate on Ok regardless so an impossible failure leaks the block
        // rather than desyncing the counters or aborting the JVM.
        if let Ok(aligned) = Self::aligned_layout(layout) {
            // so that a test sees who still reads the block
            #[cfg(test)]
            ptr.write_bytes(0xA5, aligned.size());
            if let Some(bin) = block_pool::pool_bin(aligned) {
                let (rss_limit, rss_headroom) = self.pool_rss_cap();
                block_pool::free(ptr, bin, rss_limit, rss_headroom);
            } else if block_pool::is_large_cacheable(aligned) {
                let (rss_limit, rss_headroom) = self.pool_rss_cap();
                block_pool::free_large(ptr, aligned, rss_limit, rss_headroom);
            } else {
                Global.deallocate(ptr, aligned);
            }
            self.track_deallocate(layout.size());
        }
    }

    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        self.grow_impl(ptr, old_layout, new_layout, false)
    }

    unsafe fn grow_zeroed(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        self.grow_impl(ptr, old_layout, new_layout, true)
    }

    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        debug_assert!(new_layout.size() <= old_layout.size());
        let delta = old_layout.size() - new_layout.size();
        let old_aligned = Self::aligned_layout(old_layout)?;
        let new_aligned = Self::aligned_layout(new_layout)?;
        let (rss_limit, rss_headroom) = self.pool_rss_cap();
        let allocated = match (
            block_pool::pool_bin(old_aligned),
            block_pool::pool_bin(new_aligned),
        ) {
            (Some(old_bin), Some(new_bin)) if old_bin == new_bin => {
                #[cfg(test)]
                if delta > 0 {
                    ptr.as_ptr().add(new_layout.size()).write_bytes(0xA5, delta);
                }
                NonNull::slice_from_raw_parts(ptr, new_layout.size())
            }
            (Some(old_bin), Some(new_bin)) => {
                let new_slice = block_pool::alloc(new_bin, new_layout.size(), false)
                    .map_err(|error| save_oom_err(error, new_layout.size()))?;
                std::ptr::copy_nonoverlapping(
                    ptr.as_ptr(),
                    new_slice.as_ptr().cast::<u8>(),
                    new_layout.size(),
                );
                #[cfg(test)]
                ptr.write_bytes(0xA5, old_aligned.size());
                block_pool::free(ptr, old_bin, rss_limit, rss_headroom);
                new_slice
            }
            (None, Some(new_bin)) => {
                let new_slice = block_pool::alloc(new_bin, new_layout.size(), false)
                    .map_err(|error| save_oom_err(error, new_layout.size()))?;
                std::ptr::copy_nonoverlapping(
                    ptr.as_ptr(),
                    new_slice.as_ptr().cast::<u8>(),
                    new_layout.size(),
                );
                #[cfg(test)]
                ptr.write_bytes(0xA5, old_aligned.size());
                block_pool::free_large(ptr, old_aligned, rss_limit, rss_headroom);
                new_slice
            }
            (Some(old_bin), None) => {
                let new_slice =
                    block_pool::global_alloc_with_retry(|| Global.allocate(new_aligned))
                        .map_err(|error| save_oom_err(error, new_layout.size()))?;
                block_pool::advise_hugepage(new_slice.cast::<u8>(), new_aligned.size());
                std::ptr::copy_nonoverlapping(
                    ptr.as_ptr(),
                    new_slice.as_ptr().cast::<u8>(),
                    new_layout.size(),
                );
                #[cfg(test)]
                ptr.write_bytes(0xA5, old_aligned.size());
                block_pool::free(ptr, old_bin, rss_limit, rss_headroom);
                NonNull::slice_from_raw_parts(new_slice.cast(), new_layout.size())
            }
            (None, None) => {
                if delta == 0 && new_aligned.align() == old_aligned.align() {
                    NonNull::slice_from_raw_parts(ptr, new_layout.size())
                } else {
                    block_pool::global_alloc_with_retry(|| {
                        Global.shrink(ptr, old_aligned, new_aligned)
                    })
                    .map_err(|error| save_oom_err(error, new_layout.size()))?
                }
            }
        };
        self.track_shrink(delta);
        Ok(allocated)
    }
}

pub type AcVec<T> = alloc_checked::vec::Vec<T, QdbAllocator>;

#[cfg(test)]
pub struct TestAllocatorState(Arc<TestAccounts>);

#[cfg(test)]
impl Default for TestAllocatorState {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
impl TestAllocatorState {
    pub fn new() -> Self {
        Self::of(None)
    }

    fn of(memory_tracker: Option<Arc<MemoryTracker>>) -> Self {
        let mem_tracking = Arc::new(MemTracking::new());
        let tagged_used = Arc::new(AtomicUsize::new(0));
        let tracker = memory_tracker.as_ref();
        let accounts = Accounts::new(
            Arc::as_ptr(&mem_tracking),
            tracker.map_or(std::ptr::null(), Arc::as_ptr),
            Arc::as_ptr(&tagged_used),
            65,
        );
        Self(Arc::new(TestAccounts {
            accounts,
            mem_tracking,
            memory_tracker,
            tagged_used,
        }))
    }

    /// Attaches a per-query memory tracker, whose allocators begin with new counters.
    pub fn with_memory_tracker(self) -> Self {
        Self::of(Some(Arc::new(MemoryTracker::new())))
    }

    pub fn allocator(&self) -> QdbAllocator {
        QdbAllocator(Arc::clone(&self.0))
    }

    pub fn rss_mem_used(&self) -> usize {
        self.0.mem_tracking.rss_mem_used.load(Ordering::SeqCst)
    }

    pub fn rss_mem_limit(&self) -> usize {
        self.0.mem_tracking.rss_mem_limit.load(Ordering::SeqCst)
    }

    pub fn set_mem_rss_limit(&self, limit: usize) {
        let global = &self.0.mem_tracking;
        global.rss_mem_limit.store(limit, Ordering::SeqCst);
    }

    pub fn tracker_used(&self) -> usize {
        self.0
            .memory_tracker
            .as_ref()
            .map(|t| t.used())
            .unwrap_or(0)
    }

    pub fn tracker_limit(&self) -> usize {
        self.0
            .memory_tracker
            .as_ref()
            .map(|t| t.limit())
            .unwrap_or(0)
    }

    pub fn set_tracker_limit(&self, limit: usize) {
        if let Some(t) = self.0.memory_tracker.as_ref() {
            t.set_limit(limit);
        }
    }

    pub fn malloc_count(&self) -> usize {
        self.0.mem_tracking.malloc_count.load(Ordering::SeqCst)
    }

    pub fn realloc_count(&self) -> usize {
        self.0.mem_tracking.realloc_count.load(Ordering::SeqCst)
    }

    pub fn free_count(&self) -> usize {
        self.0.mem_tracking.free_count.load(Ordering::SeqCst)
    }

    pub fn tagged_used(&self) -> usize {
        self.0.tagged_used.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::sync::Barrier;

    #[test]
    fn test_mem_tracking_size() {
        assert_eq!(
            size_of::<crate::allocator::MemTracking>(),
            6 * size_of::<u64>()
        );
    }

    #[test]
    fn test_alloc_fail() {
        const TOO_LARGE: usize = 1024 * 1024 * 1024 * 1024 * 1024; // 1024 TB
        take_last_alloc_error();

        #[cfg(miri)]
        {
            // Miri aborts on impossible host allocations before `Global.allocate`
            // can report a recoverable `AllocError`, so verify the recorded OOM
            // path directly.
            super::save_oom_err(std::alloc::AllocError, TOO_LARGE);
        }

        #[cfg(not(miri))]
        {
            let tas = TestAllocatorState::new();
            let allocator = tas.allocator();
            let layout = std::alloc::Layout::from_size_align(TOO_LARGE, 16).unwrap();
            let result = allocator.allocate(layout);
            assert!(result.is_err());
        }

        let last_err = take_last_alloc_error().unwrap();
        assert!(matches!(
            last_err,
            AllocFailure::OutOfMemory { requested_size } if requested_size == TOO_LARGE
        ));
    }

    #[test]
    fn test_alloc_rejects_layout_that_overflows_min_alignment() {
        // A layout valid at align 1 whose size, raised to the 16-byte minimum
        // alignment, would exceed isize::MAX. aligned_layout must surface this
        // as an allocation failure instead of panicking (which would abort the
        // JVM under JNI). The request is rejected before any real allocation.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        take_last_alloc_error();

        let layout = std::alloc::Layout::from_size_align(isize::MAX as usize, 1).unwrap();
        let result = allocator.allocate(layout);
        assert!(result.is_err());

        let last_err = take_last_alloc_error().unwrap();
        assert!(matches!(
            last_err,
            AllocFailure::OutOfMemory { requested_size } if requested_size == isize::MAX as usize
        ));
        assert_eq!(tas.malloc_count(), 0);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn test_grow_rejects_layout_that_overflows_min_alignment() {
        // The same overflow as the allocate case, but on the grow path: a
        // failed grow must reject gracefully and leave the original block
        // intact for the caller to keep using or free.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let layout = std::alloc::Layout::from_size_align(64, 1).unwrap();
        let allocation = allocator.allocate(layout).unwrap();
        let ptr = NonNull::new(allocation.as_ptr() as *mut u8).unwrap();
        assert_eq!(tas.tagged_used(), 64);
        take_last_alloc_error();

        let new_layout = std::alloc::Layout::from_size_align(isize::MAX as usize, 1).unwrap();
        let result = unsafe { allocator.grow(ptr, layout, new_layout) };
        assert!(result.is_err());
        assert!(matches!(
            take_last_alloc_error().unwrap(),
            AllocFailure::OutOfMemory { .. }
        ));

        // The original block is untouched and still ours to free.
        assert_eq!(tas.tagged_used(), 64);
        unsafe { allocator.deallocate(ptr, layout) };
        assert_eq!(tas.tagged_used(), 0);
    }

    #[test]
    fn test_alloc_with_limit() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // Limit the memory to 1KiB.
        tas.set_mem_rss_limit(1024);

        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(tas.tagged_used(), 0);
        assert_eq!(tas.rss_mem_limit(), 1024);

        // Ask for 64 bytes, should be fine.
        {
            let layout = std::alloc::Layout::from_size_align(64, 16).unwrap();
            let allocation = allocator.allocate(layout).unwrap();
            assert_eq!(tas.malloc_count(), 1);
            assert_eq!(tas.realloc_count(), 0);
            assert_eq!(tas.free_count(), 0);
            assert_eq!(tas.tagged_used(), 64);

            // Free said allocation.
            let allocation = NonNull::new(allocation.as_ptr() as *mut u8).unwrap();
            unsafe { allocator.deallocate(allocation, layout) };
            assert_eq!(tas.malloc_count(), 1);
            assert_eq!(tas.realloc_count(), 0);
            assert_eq!(tas.free_count(), 1);
            assert_eq!(tas.tagged_used(), 0);
        }

        // Now allocate in excess of the limit, should fail.
        {
            let layout = std::alloc::Layout::from_size_align(2048, 16).unwrap();
            let result = allocator.allocate(layout);
            assert!(result.is_err());
            let last_err = take_last_alloc_error().unwrap();
            assert!(matches!(
                last_err,
                AllocFailure::MemoryLimitExceeded {
                    requested_size: 2048,
                    memory_tag: 65,
                    scope: MemoryScope::Global,
                    workload: None,
                    rss_mem_limit: 1024,
                    rss_mem_used: 0,
                }
            ));
            assert_eq!(tas.malloc_count(), 1);
            assert_eq!(tas.realloc_count(), 0);
            assert_eq!(tas.free_count(), 1);
        }
    }

    #[test]
    fn test_alloc_with_per_query_limit() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();

        // No global RSS limit, only the per-query one.
        tas.set_tracker_limit(1024);

        assert_eq!(tas.tracker_limit(), 1024);
        assert_eq!(tas.tracker_used(), 0);
        assert_eq!(tas.rss_mem_used(), 0);

        // 64 bytes: both counters update.
        {
            let layout = std::alloc::Layout::from_size_align(64, 16).unwrap();
            let allocation = allocator.allocate(layout).unwrap();
            assert_eq!(tas.tagged_used(), 64);
            assert_eq!(tas.rss_mem_used(), 64);
            assert_eq!(tas.tracker_used(), 64);

            let allocation = NonNull::new(allocation.as_ptr() as *mut u8).unwrap();
            unsafe { allocator.deallocate(allocation, layout) };
            assert_eq!(tas.tracker_used(), 0);
            assert_eq!(tas.rss_mem_used(), 0);
        }

        // Over the per-query limit: discriminator must be `Query`.
        {
            let layout = std::alloc::Layout::from_size_align(2048, 16).unwrap();
            let result = allocator.allocate(layout);
            assert!(result.is_err());
            let last_err = take_last_alloc_error().unwrap();
            assert!(matches!(
                last_err,
                AllocFailure::MemoryLimitExceeded {
                    requested_size: 2048,
                    memory_tag: 65,
                    scope: MemoryScope::Query,
                    workload: Some(Workload { name: "QUERY", query_id: 0 }),
                    rss_mem_limit: 1024,
                    rss_mem_used: 0,
                }
            ));
            // Counters are not advanced on a rejected allocation.
            assert_eq!(tas.tracker_used(), 0);
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }

    #[test]
    fn test_alloc_with_both_limits_global_trips_first() {
        // Both limits set; the global one trips before the per-query one,
        // so the discriminator must say `Global`.
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        tas.set_mem_rss_limit(512);
        tas.set_tracker_limit(8192);

        let layout = std::alloc::Layout::from_size_align(1024, 16).unwrap();
        let result = allocator.allocate(layout);
        assert!(result.is_err());
        let last_err = take_last_alloc_error().unwrap();
        assert!(matches!(
            last_err,
            AllocFailure::MemoryLimitExceeded {
                scope: MemoryScope::Global,
                rss_mem_limit: 512,
                ..
            }
        ));
    }

    #[test]
    fn test_free_share() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        assert_eq!(allocator.free_share(4), usize::MAX);
        tas.set_tracker_limit(1 << 20);
        let taken = AcVec::<u8>::with_capacity_in(1 << 19, allocator.clone()).unwrap();
        assert_eq!(allocator.free_share(4), 1 << 17);
        // a query may hold more than a limit that came later
        tas.set_tracker_limit(1 << 18);
        assert_eq!(allocator.free_share(4), 0);
        drop(taken);
        assert_eq!(allocator.free_share(1), 1 << 18);
    }

    #[test]
    fn test_alloc_at_per_query_limit_succeeds() {
        // Exactly at the limit boundary: must succeed.
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        tas.set_tracker_limit(1024);

        let layout = std::alloc::Layout::from_size_align(1024, 16).unwrap();
        let allocation = allocator.allocate(layout).unwrap();
        // The allocator may give slightly more than requested due to alignment;
        // tracker_used reflects what we actually got back.
        assert!(tas.tracker_used() >= 1024);

        let allocation = NonNull::new(allocation.as_ptr() as *mut u8).unwrap();
        unsafe { allocator.deallocate(allocation, layout) };
        assert_eq!(tas.tracker_used(), 0);
    }

    #[test]
    fn test_grow_with_per_query_limit() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        tas.set_tracker_limit(256);

        // 64 bytes, fits.
        let layout1 = std::alloc::Layout::from_size_align(64, 16).unwrap();
        let allocation1 = allocator.allocate(layout1).unwrap();
        let used_after_alloc = tas.tracker_used();
        assert!((64..=128).contains(&used_after_alloc));

        // Grow to 128 bytes, still fits.
        let allocation1 = NonNull::new(allocation1.as_ptr() as *mut u8).unwrap();
        let layout2 = std::alloc::Layout::from_size_align(128, 16).unwrap();
        let allocation2 = unsafe { allocator.grow(allocation1, layout1, layout2).unwrap() };
        let used_after_grow = tas.tracker_used();
        assert!(used_after_grow >= 128);

        // Shrink to 96 bytes, per-query counter decreases.
        let allocation2 = NonNull::new(allocation2.as_ptr() as *mut u8).unwrap();
        let layout3 = std::alloc::Layout::from_size_align(96, 16).unwrap();
        let allocation3 = unsafe { allocator.shrink(allocation2, layout2, layout3).unwrap() };
        assert!(tas.tracker_used() < used_after_grow);

        // Try to grow well past the limit: must reject and leave the block intact.
        let allocation3 = NonNull::new(allocation3.as_ptr() as *mut u8).unwrap();
        let layout_huge = std::alloc::Layout::from_size_align(4096, 16).unwrap();
        let used_before_breach = tas.tracker_used();
        let rss_before_breach = tas.rss_mem_used();
        let result = unsafe { allocator.grow(allocation3, layout3, layout_huge) };
        assert!(result.is_err());
        let last_err = take_last_alloc_error().unwrap();
        assert!(matches!(
            last_err,
            AllocFailure::MemoryLimitExceeded { scope: MemoryScope::Query, .. }
        ));
        // Counters unchanged on rejected grow.
        assert_eq!(tas.tracker_used(), used_before_breach);
        assert_eq!(tas.rss_mem_used(), rss_before_breach);

        // Original allocation is still valid: the caller still owns it.
        unsafe { allocator.deallocate(allocation3, layout3) };
        assert_eq!(tas.tracker_used(), 0);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn test_charge_tracked_only_touches_per_query_counter() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        tas.set_tracker_limit(1024);

        // A charge adjusts only the per-query counter; RSS and tagged counters
        // stay put because the backing bytes are allocated outside this allocator.
        allocator.charge_tracked(512).unwrap();
        assert_eq!(tas.tracker_used(), 512);
        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(tas.tagged_used(), 0);

        // Crossing the limit is rejected and leaves the counter unchanged.
        let result = allocator.charge_tracked(1024);
        assert!(result.is_err());
        assert!(matches!(
            take_last_alloc_error().unwrap(),
            AllocFailure::MemoryLimitExceeded { scope: MemoryScope::Query, .. }
        ));
        assert_eq!(tas.tracker_used(), 512);

        // A credit releases the charge symmetrically.
        allocator.credit_tracked(512);
        assert_eq!(tas.tracker_used(), 0);

        // Zero-byte charge/credit are no-ops on every counter.
        allocator.charge_tracked(0).unwrap();
        allocator.credit_tracked(0);
        assert_eq!(tas.tracker_used(), 0);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn test_charge_tracked_without_tracker_checks_global_limit() {
        // No per-query tracker bound: charge_tracked still honors the global RSS
        // limit and degrades to a no-op on the (absent) per-query counter.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        tas.set_mem_rss_limit(1024);

        // The global counter is not mutated, so the check compares the request
        // against the bare limit; 2048 > 1024 is rejected.
        let result = allocator.charge_tracked(2048);
        assert!(result.is_err());
        assert!(matches!(
            take_last_alloc_error().unwrap(),
            AllocFailure::MemoryLimitExceeded { scope: MemoryScope::Global, .. }
        ));

        // Under the global limit: accepted, and no counter moves (no tracker).
        allocator.charge_tracked(512).unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
        allocator.credit_tracked(512);
    }

    #[test]
    fn test_min_alloc_alignment() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let layout = std::alloc::Layout::from_size_align(1, 1).unwrap();
        let allocation = allocator.allocate(layout).unwrap();
        let ptr = allocation.as_ptr() as *mut u8;
        assert_eq!((ptr as usize) % super::MIN_ALLOC_ALIGNMENT, 0);

        let allocation = NonNull::new(ptr).unwrap();
        unsafe { allocator.deallocate(allocation, layout) };
    }

    #[test]
    fn test_grow() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // Allocate 64 bytes.
        let layout1 = std::alloc::Layout::from_size_align(64, 16).unwrap();
        let allocation1 = allocator.allocate(layout1).unwrap();
        assert_eq!(tas.rss_mem_used(), 64);
        assert_eq!(tas.tagged_used(), 64);
        assert_eq!(tas.malloc_count(), 1);
        assert_eq!(tas.realloc_count(), 0);
        assert_eq!(tas.free_count(), 0);

        // Grow the allocation to 128 bytes.
        let allocation1 = NonNull::new(allocation1.as_ptr() as *mut u8).unwrap();
        let layout2 = std::alloc::Layout::from_size_align(128, 16).unwrap();
        let allocation2 = unsafe { allocator.grow(allocation1, layout1, layout2).unwrap() };
        assert_eq!(tas.rss_mem_used(), 128);
        assert_eq!(tas.tagged_used(), 128);
        assert_eq!(tas.malloc_count(), 1);
        assert_eq!(tas.realloc_count(), 1);
        assert_eq!(tas.free_count(), 0);

        // Shrink the allocation to 96 bytes.
        let allocation2 = NonNull::new(allocation2.as_ptr() as *mut u8).unwrap();
        let layout3 = std::alloc::Layout::from_size_align(96, 16).unwrap();
        let allocation3 = unsafe { allocator.shrink(allocation2, layout2, layout3).unwrap() };
        assert_eq!(tas.rss_mem_used(), 96);
        assert_eq!(tas.tagged_used(), 96);
        assert_eq!(tas.malloc_count(), 1);
        assert_eq!(tas.realloc_count(), 2);
        assert_eq!(tas.free_count(), 0);

        // Free
        let allocation3 = NonNull::new(allocation3.as_ptr() as *mut u8).unwrap();
        unsafe { allocator.deallocate(allocation3, layout3) };
        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(tas.tagged_used(), 0);
        assert_eq!(tas.malloc_count(), 1);
        assert_eq!(tas.realloc_count(), 2);
        assert_eq!(tas.free_count(), 1);
    }

    fn layout(size: usize) -> Layout {
        Layout::from_size_align(size, 1).unwrap()
    }

    fn take(allocator: &QdbAllocator, size: usize) -> Result<NonNull<u8>, AllocError> {
        Ok(allocator.allocate(layout(size))?.cast())
    }

    fn free(allocator: &QdbAllocator, ptr: NonNull<u8>, size: usize) {
        // SAFETY: each test frees what it took once, with its size.
        unsafe { allocator.deallocate(ptr, layout(size)) }
    }

    /// The bytes that the counter of all, that of the tag and that of the query show.
    fn shown(tas: &TestAllocatorState) -> [usize; 3] {
        [tas.rss_mem_used(), tas.tagged_used(), tas.tracker_used()]
    }

    fn calls(tas: &TestAllocatorState) -> [usize; 3] {
        [tas.malloc_count(), tas.realloc_count(), tas.free_count()]
    }

    #[test]
    fn a_counted_call_shares_its_counts_when_it_ends() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        let call = CountedCall::begin();
        let first = take(&allocator, 100).unwrap();
        let second = take(&allocator, 1000).unwrap();
        // SAFETY: the block is live, and has the size.
        let grown = unsafe { allocator.grow(first, layout(100), layout(300)) }.unwrap();
        // SAFETY: as above.
        let first = unsafe { allocator.shrink(grown.cast(), layout(300), layout(50)) };
        free(&allocator, second, 1000);
        assert_eq!((shown(&tas), calls(&tas)), ([0; 3], [0; 3]));
        drop(call);
        assert_eq!((shown(&tas), calls(&tas)), ([50; 3], [2, 2, 1]));
        // the thread writes the counters itself again
        free(&allocator, first.unwrap().cast(), 50);
        assert_eq!((shown(&tas), calls(&tas)), ([0; 3], [2, 2, 2]));
    }

    #[test]
    fn the_outermost_counted_call_shares() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        let outer = CountedCall::begin();
        let block = take(&allocator, 10).unwrap();
        drop(CountedCall::begin());
        assert_eq!(shown(&tas), [0; 3]);
        drop(outer);
        assert_eq!(shown(&tas), [10; 3]);
        free(&allocator, block, 10);
        assert_eq!(shown(&tas), [0; 3]);
    }

    #[test]
    fn a_counted_call_shares_many_bytes_at_once() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        let call = CountedCall::begin();
        let small = take(&allocator, MAX_UNSHARED_BYTES - 1).unwrap();
        assert_eq!(shown(&tas), [0; 3]);
        let one = take(&allocator, 1).unwrap();
        assert_eq!(shown(&tas), [MAX_UNSHARED_BYTES; 3]);
        free(&allocator, one, 1);
        assert_eq!(shown(&tas), [MAX_UNSHARED_BYTES; 3]);
        free(&allocator, small, MAX_UNSHARED_BYTES - 1);
        assert_eq!(shown(&tas), [0; 3]);
        drop(call);
        assert_eq!((shown(&tas), calls(&tas)), ([0; 3], [2, 0, 2]));
    }

    #[test]
    fn a_counted_call_counts_for_one_allocator_at_a_time() {
        let states = [0, 1].map(|_| TestAllocatorState::new().with_memory_tracker());
        let [a, b] = [0, 1].map(|i: usize| states[i].allocator());
        let call = CountedCall::begin();
        let first = take(&a, 10).unwrap();
        // the same counters
        let second = take(&a.clone(), 20).unwrap();
        assert_eq!(shown(&states[0]), [0; 3]);
        let other = take(&b, 5).unwrap();
        assert_eq!(shown(&states[0]), [30; 3]);
        assert_eq!(shown(&states[1]), [0; 3]);
        free(&a, first, 10);
        assert_eq!(shown(&states[1]), [5; 3]);
        drop(call);
        assert_eq!(shown(&states[0]), [20; 3]);
        free(&a, second, 20);
        free(&b, other, 5);
        assert_eq!([shown(&states[0]), shown(&states[1])], [[0; 3]; 2]);
    }

    #[test]
    fn a_counted_call_keeps_to_the_limit_of_the_query() {
        // a limit so small that every allocation counts at once
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(1000);
        let allocator = tas.allocator();
        let call = CountedCall::begin();
        let block = take(&allocator, 900).unwrap();
        assert_eq!(tas.tracker_used(), 900);
        assert!(take(&allocator, 101).is_err());
        assert!(matches!(
            take_last_alloc_error().unwrap(),
            AllocFailure::MemoryLimitExceeded {
                requested_size: 101,
                scope: MemoryScope::Query,
                rss_mem_limit: 1000,
                rss_mem_used: 900,
                ..
            }
        ));
        let rest = take(&allocator, 100).unwrap();
        free(&allocator, block, 900);
        free(&allocator, rest, 100);
        drop(call);
        assert_eq!((shown(&tas), calls(&tas)), ([0; 3], [2, 0, 2]));

        // less than a 1,024th of the limit stays unknown to the tracker, but the thread adds it
        let limit = 1 << 20;
        tas.set_tracker_limit(limit);
        let call = CountedCall::begin();
        let mut blocks = Vec::new();
        while let Ok(block) = take(&allocator, 100) {
            blocks.push(block);
        }
        let taken = 100 * blocks.len();
        assert_eq!(taken, limit / 100 * 100);
        assert!(matches!(
            take_last_alloc_error().unwrap(),
            AllocFailure::MemoryLimitExceeded { requested_size: 100, rss_mem_used, .. } if rss_mem_used == taken
        ));
        drop(call);
        assert_eq!(shown(&tas), [taken; 3]);
        for block in blocks {
            free(&allocator, block, 100);
        }
        assert_eq!(shown(&tas), [0; 3]);
    }

    #[test]
    fn a_counted_call_keeps_to_the_limit_of_the_process() {
        let tas = TestAllocatorState::new();
        tas.set_mem_rss_limit(1000);
        let allocator = tas.allocator();
        let _call = CountedCall::begin();
        let block = take(&allocator, 900).unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
        assert!(take(&allocator, 101).is_err());
        assert!(matches!(
            take_last_alloc_error().unwrap(),
            AllocFailure::MemoryLimitExceeded { scope: MemoryScope::Global, rss_mem_used: 900, .. }
        ));
        free(&allocator, block, 900);
    }

    /// A thread frees what another one took in a call that still runs: the counters are below 0
    /// for a while, which no limit trips over.
    #[test]
    fn a_free_reaches_the_counters_before_its_allocation() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_mem_rss_limit(1 << 20);
        tas.set_tracker_limit(1 << 20);
        let allocator = tas.allocator();
        let call = CountedCall::begin();
        let address = take(&allocator, 500).unwrap().as_ptr() as usize;
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let allocator = tas.allocator();
                let call = CountedCall::begin();
                free(&allocator, NonNull::new(address as *mut u8).unwrap(), 500);
                drop(call);
                assert_eq!(tas.tracker_used(), 0);
                // either limit holds for the next allocation
                let block = take(&allocator, 700).unwrap();
                assert_eq!(tas.tracker_used(), 200);
                free(&allocator, block, 700);
            });
        });
        drop(call);
        assert_eq!((shown(&tas), calls(&tas)), ([0; 3], [2, 0, 2]));
    }

    #[test]
    fn threads_of_counted_calls_leave_exact_counters() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        std::thread::scope(|scope| {
            for thread in 1..=4 {
                let allocator = tas.allocator();
                scope.spawn(move || {
                    for round in 0..200 {
                        let _call = CountedCall::begin();
                        let blocks: Vec<_> = (1..=round)
                            .map(|size| take(&allocator, size * thread).unwrap())
                            .collect();
                        for (size, block) in (1..).zip(blocks) {
                            free(&allocator, block, size * thread);
                        }
                    }
                    let _call = CountedCall::begin();
                    // nobody frees it
                    take(&allocator, thread).unwrap();
                });
            }
        });
        let count = 4 * (0..200).sum::<usize>();
        assert_eq!((shown(&tas), calls(&tas)), ([10; 3], [count + 4, 0, count]));
    }

    #[test]
    fn test_parallel() {
        // Attach a per-query tracker so the concurrent run also exercises the
        // tracker_used counter (its fetch_add/fetch_sub on every alloc and free).
        // The limit stays 0 (unlimited), so no allocation is rejected.
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();

        #[cfg(miri)]
        let (thread_count, allocations_capacity, iterations) = (4, 64, 128usize);
        #[cfg(not(miri))]
        let (thread_count, allocations_capacity, iterations) = (64, 2048, 10_000usize);

        let barrier = Arc::new(Barrier::new(thread_count));
        let mut threads = Vec::with_capacity(thread_count);
        let alignments = [8, 16, 32, 64, 128];

        #[derive(Clone, Copy)]
        enum Op {
            Allocate,
            AllocateZeroed,
            Grow,
            GrowZeroed,
            Shrink,
            Deallocate,
        }

        let ops = [
            Op::Allocate,
            Op::AllocateZeroed,
            Op::Grow,
            Op::GrowZeroed,
            Op::Shrink,
            Op::Deallocate,
        ];

        for thread_idx in 0..thread_count {
            let mut alloc_count = 0;
            let mut realloc_count = 0;
            let allocator = allocator.clone();
            let barrier = barrier.clone();
            threads.push(std::thread::spawn(move || {
                let mut allocations = Vec::with_capacity(allocations_capacity);
                let mut rng = StdRng::seed_from_u64(thread_idx as u64 + 1);
                barrier.wait();
                // Keep on allocating and deallocating randomly.
                for _ in 0..iterations {
                    let op_index = rng.random_range(0..ops.len());
                    let op = ops[op_index];
                    match op {
                        Op::Allocate => {
                            let size = rng.random_range(1..=1024);
                            let alignment_index = rng.random_range(0..=4);
                            let alignment = alignments[alignment_index];
                            let layout = std::alloc::Layout::from_size_align(size, alignment)
                                .expect("layout creation failed");
                            let allocation = allocator.allocate(layout).unwrap();
                            allocations.push((allocation, layout));
                            alloc_count += 1;
                        }
                        Op::AllocateZeroed => {
                            let size = rng.random_range(1..=1024);
                            let alignment_index = rng.random_range(0..=4);
                            let alignment = alignments[alignment_index];
                            let layout = std::alloc::Layout::from_size_align(size, alignment)
                                .expect("layout creation failed");
                            let allocation = allocator.allocate_zeroed(layout).unwrap();
                            allocations.push((allocation, layout));
                            alloc_count += 1;
                        }
                        Op::Grow => {
                            // grow one at random, if any
                            if !allocations.is_empty() {
                                let grow_index = rng.random_range(0..allocations.len());
                                let (allocation, layout) = allocations[grow_index];
                                let allocation =
                                    NonNull::new(allocation.as_ptr() as *mut u8).unwrap();
                                let new_size = layout.size() + rng.random_range(1..=1024);
                                let new_layout =
                                    std::alloc::Layout::from_size_align(new_size, layout.align())
                                        .expect("layout creation failed");
                                let allocation = unsafe {
                                    allocator.grow(allocation, layout, new_layout).unwrap()
                                };
                                allocations[grow_index] = (allocation, new_layout);
                                realloc_count += 1;
                            }
                        }
                        Op::GrowZeroed => {
                            // grow one at random, if any
                            if !allocations.is_empty() {
                                let grow_index = rng.random_range(0..allocations.len());
                                let (allocation, layout) = allocations[grow_index];
                                let allocation =
                                    NonNull::new(allocation.as_ptr() as *mut u8).unwrap();
                                let new_size = layout.size() + rng.random_range(1..=1024);
                                let new_layout =
                                    std::alloc::Layout::from_size_align(new_size, layout.align())
                                        .expect("layout creation failed");
                                let allocation = unsafe {
                                    allocator
                                        .grow_zeroed(allocation, layout, new_layout)
                                        .unwrap()
                                };
                                allocations[grow_index] = (allocation, new_layout);
                                realloc_count += 1;
                            }
                        }
                        Op::Shrink => {
                            // shrink one at random, if any
                            if !allocations.is_empty() {
                                let shrink_index = rng.random_range(0..allocations.len());
                                let (allocation, layout) = allocations[shrink_index];
                                let allocation =
                                    NonNull::new(allocation.as_ptr() as *mut u8).unwrap();
                                if layout.size() > 1 {
                                    let shrink_by = rng.random_range(1..layout.size());
                                    assert!(shrink_by < layout.size());
                                    let new_size = layout.size() - shrink_by;
                                    let new_layout = std::alloc::Layout::from_size_align(
                                        new_size,
                                        layout.align(),
                                    )
                                    .expect("layout creation failed");
                                    let allocation = unsafe {
                                        allocator.shrink(allocation, layout, new_layout).unwrap()
                                    };
                                    allocations[shrink_index] = (allocation, new_layout);
                                    realloc_count += 1;
                                }
                            }
                        }
                        Op::Deallocate => {
                            // dealloc one at random, if any
                            if !allocations.is_empty() {
                                let pop_index = rng.random_range(0..allocations.len());
                                let (allocation, layout) = allocations.remove(pop_index);
                                let allocation =
                                    NonNull::new(allocation.as_ptr() as *mut u8).unwrap();
                                unsafe { allocator.deallocate(allocation, layout) };
                            }
                        }
                    }
                }

                // Deallocate all remaining allocations.
                for (allocation, layout) in allocations {
                    let allocation = NonNull::new(allocation.as_ptr() as *mut u8).unwrap();
                    unsafe { allocator.deallocate(allocation, layout) };
                }

                (alloc_count, realloc_count)
            }));
        }

        let (total_allocs, total_reallocs) = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .fold((0, 0), |(acc_allocs, acc_reallocs), (allocs, reallocs)| {
                (acc_allocs + allocs, acc_reallocs + reallocs)
            });

        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(tas.tagged_used(), 0);
        assert_eq!(tas.tracker_used(), 0);
        assert_eq!(tas.malloc_count(), total_allocs);
        assert_eq!(tas.realloc_count(), total_reallocs);
        assert_eq!(tas.free_count(), total_allocs);
    }

    #[test]
    fn test_has_room_rejects_usize_overflow_when_limited() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = tas.allocator();
        // Unlimited tracker reports room even for usize::MAX.
        assert!(allocator.has_room(usize::MAX));
        // Once a limit is installed, values above isize::MAX must return false instead of wrapping negative.
        tas.set_tracker_limit(1024);
        assert!(allocator.has_room(1024));
        assert!(!allocator.has_room(1025));
        assert!(!allocator.has_room((isize::MAX as usize) + 1));
        assert!(!allocator.has_room(usize::MAX));
    }

    #[test]
    fn test_check_alloc_limit_sees_other_allocators_unshared_bytes() {
        let shared = TestAllocatorState::new();
        let alloc_a = shared.allocator();
        // Build a second allocator sharing the same `MemTracking` but distinct `Accounts`.
        let mem_tracking = Arc::clone(&shared.0.mem_tracking);
        let tagged_b = Arc::new(AtomicUsize::new(0));
        let alloc_b = QdbAllocator(Arc::new(TestAccounts {
            accounts: Accounts::new(
                Arc::as_ptr(&mem_tracking),
                std::ptr::null(),
                Arc::as_ptr(&tagged_b),
                2,
            ),
            mem_tracking,
            memory_tracker: None,
            tagged_used: tagged_b,
        }));
        shared.set_mem_rss_limit(40 * 1024);

        let _counted = CountedCall::begin();
        // Allocate 32 KiB (< 64 KiB MAX_UNSHARED_BYTES) on `alloc_a`; stays in thread-local `Unshared`.
        let layout_a = Layout::from_size_align(32 * 1024, 8).unwrap();
        let ptr_a = alloc_a.allocate(layout_a).unwrap();
        assert_eq!(shared.rss_mem_used(), 0);

        // Request 16 KiB on `alloc_b`: switching allocators flushes `alloc_a`'s 32 KiB into
        // `global.rss_mem_used` BEFORE `check_alloc_limit` reads it, so 32 + 16 > 40 KiB fails.
        let layout_b = Layout::from_size_align(16 * 1024, 8).unwrap();
        assert!(alloc_b.allocate(layout_b).is_err());

        // SAFETY: `ptr_a` came from `alloc_a` with `layout_a`.
        unsafe { alloc_a.deallocate(ptr_a.cast(), layout_a) };
        drop(_counted);
        assert_eq!(shared.rss_mem_used(), 0);
    }

    #[test]
    fn test_unshared_add_bytes_and_tracker_boundary_values() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();

        // `Unshared::add_bytes` handles `>= MAX_UNSHARED_BYTES` and `isize::MAX`/`isize::MIN`
        // without overflow panic.
        let mut unshared = Unshared::new(alloc.clone());
        unshared.add_bytes(1024);
        assert_eq!(unshared.bytes, 1024);
        unshared.add_bytes(isize::MAX);
        assert_eq!(unshared.bytes, 0);
        unshared.add_bytes(-isize::MAX);
        unshared.add_bytes(-1024);
        unshared.share();
        assert_eq!(tas.rss_mem_used(), 0);

        // `charge_tracker` rejects `> isize::MAX` inside a `CountedCall` with Configuration scope.
        let _counted = CountedCall::begin();
        assert!(alloc.charge_tracked((isize::MAX as usize) + 1).is_err());
        assert!(matches!(
            take_last_alloc_error(),
            Some(AllocFailure::MemoryLimitExceeded { scope: MemoryScope::Configuration, .. })
        ));
        assert!(alloc.charge_tracked(usize::MAX).is_err());
        assert!(matches!(
            take_last_alloc_error(),
            Some(AllocFailure::MemoryLimitExceeded { scope: MemoryScope::Configuration, .. })
        ));
        assert_eq!(tas.tracker_used(), 0);

        // `charge_tracker` also rejects when `unshared.query_bytes + bytes` overflows `isize::MAX`.
        alloc.charge_tracked(1024).unwrap();
        assert!(alloc.charge_tracked(isize::MAX as usize).is_err());
        assert!(matches!(
            take_last_alloc_error(),
            Some(AllocFailure::MemoryLimitExceeded { scope: MemoryScope::Configuration, .. })
        ));

        // `credit_tracker` handles large credits (`> isize::MAX`) without saturating or dropping.
        alloc.credit_tracked(1024);
        drop(_counted);
        assert_eq!(tas.tracker_used(), 0);
    }

    #[test]
    fn test_equal_size_grow_grow_zeroed_and_shrink_same_and_changed_align() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        // Set tight per-query limit matching the largest allocation to prove equal-size
        // grow/grow_zeroed/shrink succeed even at 100% of the limit.
        tas.set_tracker_limit(8192);

        // 1) Pooled block (8192 bytes): same align, align change within pool, and crossing > 4096.
        let l_64 = Layout::from_size_align(8192, 64).unwrap();
        let l_512 = Layout::from_size_align(8192, 512).unwrap();
        let l_16 = Layout::from_size_align(8192, 16).unwrap();
        let l_8k = Layout::from_size_align(8192, 8192).unwrap();
        let p = alloc.allocate(l_64).unwrap().cast::<u8>();
        let orig_addr = p.as_ptr() as usize;
        // SAFETY: `p` is valid for 8192 bytes.
        unsafe { std::slice::from_raw_parts_mut(p.as_ptr(), 8192).fill(0x5C) };

        // Same-align equal-size grow, grow_zeroed, shrink -> in-place, data preserved.
        let p = unsafe { alloc.grow(p, l_64, l_64).unwrap() }.cast::<u8>();
        assert_eq!(p.as_ptr() as usize, orig_addr);
        let p = unsafe { alloc.grow_zeroed(p, l_64, l_64).unwrap() }.cast::<u8>();
        assert_eq!(p.as_ptr() as usize, orig_addr);
        let p = unsafe { alloc.shrink(p, l_64, l_64).unwrap() }.cast::<u8>();
        assert_eq!(p.as_ptr() as usize, orig_addr);

        // Align increase/decrease within pool (<= 4096) -> still in-place (pooled blocks are 4096-aligned).
        let p = unsafe { alloc.grow(p, l_64, l_512).unwrap() }.cast::<u8>();
        assert_eq!(p.as_ptr() as usize, orig_addr);
        assert_eq!((p.as_ptr() as usize) % 512, 0);
        let p = unsafe { alloc.shrink(p, l_512, l_16).unwrap() }.cast::<u8>();
        assert_eq!(p.as_ptr() as usize, orig_addr);

        // Crossing out of pool (16 -> 8192) via grow_zeroed, then back into pool (8192 -> 64) via grow,
        // and out/in via shrink.
        let p = unsafe { alloc.grow_zeroed(p, l_16, l_8k).unwrap() }.cast::<u8>();
        assert_eq!((p.as_ptr() as usize) % 8192, 0);
        let p = unsafe { alloc.grow(p, l_8k, l_64).unwrap() }.cast::<u8>();
        let p = unsafe { alloc.shrink(p, l_64, l_8k).unwrap() }.cast::<u8>();
        assert_eq!((p.as_ptr() as usize) % 8192, 0);
        let p = unsafe { alloc.shrink(p, l_8k, l_64).unwrap() }.cast::<u8>();
        // SAFETY: `p` is valid for 8192 bytes and every byte must still be 0x5C.
        unsafe {
            assert!(std::slice::from_raw_parts(p.as_ptr(), 8192)
                .iter()
                .all(|&b| b == 0x5C));
            alloc.deallocate(p, l_64);
        }
        assert_eq!(shown(&tas), [0; 3]);

        // 2) Non-pooled small block (64 bytes): same align, sub-min align, and changed align (> 16).
        let s_1 = Layout::from_size_align(64, 1).unwrap();
        let s_8 = Layout::from_size_align(64, 8).unwrap();
        let s_16 = Layout::from_size_align(64, 16).unwrap();
        let s_128 = Layout::from_size_align(64, 128).unwrap();
        let p = alloc.allocate(s_1).unwrap().cast::<u8>();
        let small_addr = p.as_ptr() as usize;
        // SAFETY: `p` is valid for 64 bytes.
        unsafe { std::slice::from_raw_parts_mut(p.as_ptr(), 64).fill(0x3E) };
        // Align 1 -> 8 -> 16 all round to MIN_ALLOC_ALIGNMENT (16), so zero realloc.
        let p = unsafe { alloc.grow(p, s_1, s_8).unwrap() }.cast::<u8>();
        assert_eq!(p.as_ptr() as usize, small_addr);
        let p = unsafe { alloc.shrink(p, s_8, s_16).unwrap() }.cast::<u8>();
        assert_eq!(p.as_ptr() as usize, small_addr);
        // Align 16 -> 128 -> 16 via grow_zeroed and shrink.
        let p = unsafe { alloc.grow_zeroed(p, s_16, s_128).unwrap() }.cast::<u8>();
        assert_eq!((p.as_ptr() as usize) % 128, 0);
        let p = unsafe { alloc.shrink(p, s_128, s_16).unwrap() }.cast::<u8>();
        // SAFETY: `p` is valid for 64 bytes.
        unsafe {
            assert!(std::slice::from_raw_parts(p.as_ptr(), 64)
                .iter()
                .all(|&b| b == 0x3E));
            alloc.deallocate(p, s_16);
        }
        assert_eq!(shown(&tas), [0; 3]);

        // 3) Zero-sized equal-size grow, grow_zeroed, shrink (same and changed alignment).
        let z_16 = Layout::from_size_align(0, 16).unwrap();
        let z_64 = Layout::from_size_align(0, 64).unwrap();
        let p = alloc.allocate(z_16).unwrap().cast::<u8>();
        let p = unsafe { alloc.grow(p, z_16, z_16).unwrap() }.cast::<u8>();
        let p = unsafe { alloc.grow_zeroed(p, z_16, z_64).unwrap() }.cast::<u8>();
        assert_eq!((p.as_ptr() as usize) % 64, 0);
        let p = unsafe { alloc.shrink(p, z_64, z_16).unwrap() }.cast::<u8>();
        // SAFETY: `p` is live with `z_16`.
        unsafe { alloc.deallocate(p, z_16) };
        assert_eq!(shown(&tas), [0; 3]);
    }

    #[test]
    fn test_unshared_add_bytes_merges_large_flush() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut unshared = Unshared::new(alloc);
        unshared.add_bytes(1024);
        assert_eq!(unshared.bytes, 1024);
        assert_eq!(tas.rss_mem_used(), 0);
        // Adding >= MAX_UNSHARED_BYTES flushes `self.bytes + bytes` in one combined share_bytes call.
        unshared.add_bytes(MAX_UNSHARED_BYTES as isize);
        assert_eq!(unshared.bytes, 0);
        assert_eq!(tas.rss_mem_used(), MAX_UNSHARED_BYTES + 1024);
        // Negative large delta with non-zero pending bytes also merges cleanly.
        unshared.add_bytes(512);
        unshared.add_bytes(-(MAX_UNSHARED_BYTES as isize));
        assert_eq!(unshared.bytes, 0);
        assert_eq!(tas.rss_mem_used(), 1536);
        unshared.add_bytes(-1536);
        unshared.share();
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
