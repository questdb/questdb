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

package io.questdb.std;

import io.questdb.cairo.CairoException;
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.mp.CarrierIdentity;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Tracks native memory charged to one bounded workload. The first 16 bytes of
 * the native block are the stable OSS {@code {used, limit}} ABI. Enterprise
 * may initialize the versioned Resource Group tail in the same cache line. The
 * next line names the workload to native code, whose error of a passed limit
 * reads as that of {@link #throwLimitExceeded}.
 *
 * <p>Plain OSS trackers publish every allocation synchronously, but those of
 * a batch engine kernel at the end of its call at the latest, see
 * {@code CountedCall} in {@code allocator.rs}. A Resource
 * Group tracker batches a signed delta in OS-thread-local state owned by
 * libquestdbr, shared by Java and native allocations, and publishes it when
 * the adaptive threshold or an execution boundary is reached.</p>
 */
public abstract class MemoryTracker implements Closeable {
    // The most reclaimers a tracker holds at once, see addReclaimer().
    public static final int MAX_RECLAIMER_COUNT = 8;

    private static final AtomicInteger RESOURCE_MEMORY_ACTIVE_TRACKER_COUNT = new AtomicInteger();
    private static final long RESOURCE_MEMORY_CONTEXT_COUNT_OFFSET = 48;
    private static final long RESOURCE_MEMORY_GENERATION_OFFSET = 56;
    private static final long RESOURCE_MEMORY_GROUP_OFFSET = 32;
    private static final long RESOURCE_MEMORY_MAGIC = 0x51444252474D454DL;
    private static final long RESOURCE_MEMORY_MAGIC_OFFSET = 16;
    private static final long RESOURCE_MEMORY_MAX_UNPUBLISHED_BYTES = 64 * 1024;
    private static final long RESOURCE_MEMORY_PROCESS_OFFSET = 40;
    private static final long RESOURCE_MEMORY_THRESHOLD_OFFSET = 24;
    private static final int SCOPE_GROUP = 3;
    private static final int SCOPE_PROCESS = 2;
    private static final int SCOPE_QUERY = 1;

    // how the batch consumers of the query share its limit
    private final QueryBudget budget = new QueryBudget(this);
    // Covered-index buffers are released by a reusable reduce-task pool after
    // the owning query has ended. Their outstanding charge is reconciled at
    // query close so a pooled tracker cannot be credited by a later owner.
    private final AtomicLong coveredBytes = new AtomicLong();
    // One Rust QdbAllocator per native memory tag, created lazily and retained
    // for the lifetime of this pooled tracker.
    private final long[] nativeAllocators = new long[MemoryTag.SIZE - MemoryTag.NATIVE_DEFAULT];
    // The holders of memory that the workload can do without, see addReclaimer(). Owners add and remove themselves;
    // any thread that allocates reads the slots.
    private final AtomicReferenceArray<Reclaimer> reclaimers = new AtomicReferenceArray<>(MAX_RECLAIMER_COUNT);
    private long nativeAddress;
    private long resourceMemoryGeneration;

    protected MemoryTracker() {
        nativeAddress = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
        Vect.memset(nativeAddress, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
    }

    public final void addCoveredBytes(long delta) {
        if (delta != 0) {
            coveredBytes.addAndGet(delta);
        }
    }

    /**
     * Registers memory that the workload holds only to save work and could free, such as a copy of rows it can
     * compute again. Once an allocation would pass a limit, the tracker asks every reclaimer to free its memory and
     * tries once more before it fails, so such memory never fails an allocation the workload needs. Returns false when
     * no allocation can pass a limit, so the tracker never asks reclaimers, or when the tracker holds
     * {@link #MAX_RECLAIMER_COUNT} reclaimers; the caller's memory then counts as any other.
     */
    public final boolean addReclaimer(Reclaimer reclaimer) {
        if (!hasLimit()) {
            return false;
        }
        for (int i = 0; i < MAX_RECLAIMER_COUNT; i++) {
            if (reclaimers.compareAndSet(i, null, reclaimer)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public abstract void close();

    /**
     * Releases a reference {@link #tryRetain()} acquired. The tracker returns to its provider when its owner has closed
     * it and every retained reference is released.
     */
    public void releaseRetained() {
        throw new UnsupportedOperationException();
    }

    /**
     * Acquires an additional reference, released by {@link #releaseRetained()}, if this tracker supports outliving its
     * owner's {@link #close()}.
     */
    public boolean tryRetain() {
        return false;
    }

    /**
     * Publishes and detaches the Resource Group delta owned by the current
     * carrier. Execution-segment completion and carrier shutdown call this
     * method. The disabled fast path is one volatile read.
     */
    public static void detachResourceMemoryCurrentThread() {
        if (RESOURCE_MEMORY_ACTIVE_TRACKER_COUNT.get() != 0) {
            CarrierIdentity.detachMemoryTracker(0, 0);
        }
    }

    /**
     * Returns the tightest signed remaining headroom across the query limit and, for Resource
     * Group trackers, the group and process limits. Returns {@link Long#MAX_VALUE} when no limit
     * is active on any level.
     */
    public final long getAvailableBytes() {
        final long base = nativeAddress;
        if (base == 0) {
            return Long.MAX_VALUE;
        }
        long minAvailable = Long.MAX_VALUE;
        final long queryLimit = Unsafe.getLongVolatile(base + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET);
        if (queryLimit > 0) {
            minAvailable = queryLimit - Math.max(Unsafe.getLongVolatile(base + Unsafe.MEMORY_TRACKER_USED_OFFSET), 0);
        }
        if (Unsafe.getLongVolatile(base + RESOURCE_MEMORY_MAGIC_OFFSET) == RESOURCE_MEMORY_MAGIC) {
            final long groupAddress = Unsafe.getLongVolatile(base + RESOURCE_MEMORY_GROUP_OFFSET);
            if (groupAddress != 0) {
                final long groupLimit = Unsafe.getLongVolatile(groupAddress + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET);
                if (groupLimit > 0) {
                    final long groupAvailable = groupLimit - Math.max(Unsafe.getLongVolatile(groupAddress + Unsafe.MEMORY_TRACKER_USED_OFFSET), 0);
                    minAvailable = Math.min(minAvailable, groupAvailable);
                }
            }
            final long processAddress = Unsafe.getLongVolatile(base + RESOURCE_MEMORY_PROCESS_OFFSET);
            if (processAddress != 0) {
                final long processLimit = Unsafe.getLongVolatile(processAddress + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET);
                if (processLimit > 0) {
                    final long processAvailable = processLimit - Math.max(Unsafe.getLongVolatile(processAddress + Unsafe.MEMORY_TRACKER_USED_OFFSET), 0);
                    minAvailable = Math.min(minAvailable, processAvailable);
                }
            }
        }
        return minAvailable;
    }

    /**
     * How the batch consumers of the query share its limit, see {@link QueryBudget}.
     */
    public final QueryBudget getBudget() {
        return budget;
    }

    /**
     * Returns the narrowest positive limit active on this tracker (across query, Resource Group,
     * and process scopes), or {@code 0} when no scope has a configured limit.
     */
    public final long getEffectiveLimit() {
        final long base = nativeAddress;
        if (base == 0) {
            return 0;
        }
        final long queryLimit = Unsafe.getLongVolatile(base + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET);
        if (Unsafe.getLongVolatile(base + RESOURCE_MEMORY_MAGIC_OFFSET) != RESOURCE_MEMORY_MAGIC) {
            return Math.max(queryLimit, 0L);
        }
        return narrowestPositiveLimit(
                queryLimit,
                Unsafe.getLongVolatile(base + RESOURCE_MEMORY_GROUP_OFFSET),
                Unsafe.getLongVolatile(base + RESOURCE_MEMORY_PROCESS_OFFSET)
        );
    }

    public final long getLimit() {
        final long base = nativeAddress;
        return base == 0 ? 0 : Unsafe.getLongVolatile(base + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET);
    }

    public abstract long getQueryId();

    @TestOnly
    public final int getReclaimerCount() {
        int count = 0;
        for (int i = 0; i < MAX_RECLAIMER_COUNT; i++) {
            if (reclaimers.get(i) != null) {
                count++;
            }
        }
        return count;
    }

    /**
     * Returns the currently published usage. Resource Group trackers may have
     * bounded carrier-local deltas that are not visible until the next publish
     * boundary.
     */
    public final long getUsed() {
        return Math.max(getBalance(), 0);
    }

    public abstract MemoryTrackerWorkload getWorkload();

    public final long nativeAddress() {
        return nativeAddress;
    }

    /**
     * Publishes the current carrier's Resource Group delta without detaching
     * it. Cooperative circuit-breaker polls call this method.
     */
    public static void publishResourceMemoryCurrentThread() {
        if (RESOURCE_MEMORY_ACTIVE_TRACKER_COUNT.get() != 0) {
            CarrierIdentity.publishMemoryTracker();
        }
    }

    public final void reconcileCovered() {
        final long covered = coveredBytes.getAndSet(0);
        if (covered != 0) {
            release(covered);
        }
    }

    // Once this returns, the tracker asks the reclaimer nothing more, though a thread may still be in a call that began
    // before; the reclaimer waits for such a call itself.
    public final void removeReclaimer(Reclaimer reclaimer) {
        for (int i = 0; i < MAX_RECLAIMER_COUNT; i++) {
            if (reclaimers.compareAndSet(i, reclaimer, null)) {
                return;
            }
        }
    }

    /**
     * The published charges less the releases. It is negative while a thread still counts a charge for itself whose memory
     * another one released, and once an execution freed memory of the one before it, see {@link KeptMemory}.
     */
    protected final long getBalance() {
        final long base = nativeAddress;
        return base == 0 ? 0 : Unsafe.getLongVolatile(base + Unsafe.MEMORY_TRACKER_USED_OFFSET);
    }

    protected final void clearResourceMemory() {
        final long base = nativeAddress;
        if (Unsafe.getLongVolatile(base + RESOURCE_MEMORY_MAGIC_OFFSET) != RESOURCE_MEMORY_MAGIC) {
            throw new IllegalStateException("Resource Group memory tracker is not configured");
        }
        Unsafe.putLongVolatile(base + RESOURCE_MEMORY_MAGIC_OFFSET, 0);
        Unsafe.putLongVolatile(base + RESOURCE_MEMORY_CONTEXT_COUNT_OFFSET, 0);
        Unsafe.putLongVolatile(base + RESOURCE_MEMORY_THRESHOLD_OFFSET, 0);
        Unsafe.putLongVolatile(base + RESOURCE_MEMORY_GROUP_OFFSET, 0);
        Unsafe.putLongVolatile(base + RESOURCE_MEMORY_PROCESS_OFFSET, 0);
        if (RESOURCE_MEMORY_ACTIVE_TRACKER_COUNT.decrementAndGet() < 0) {
            throw new IllegalStateException("Resource Group memory tracker counter underflow");
        }
    }

    /**
     * Finalizes this Resource Group binding. Every execution segment must have
     * detached before the tracker can be recycled.
     */
    protected final void closeResourceMemory() {
        final long base = nativeAddress;
        if (Unsafe.getLongVolatile(base + RESOURCE_MEMORY_MAGIC_OFFSET) != RESOURCE_MEMORY_MAGIC) {
            return;
        }
        CarrierIdentity.detachMemoryTracker(base, Unsafe.getLongVolatile(base + RESOURCE_MEMORY_GENERATION_OFFSET));
        final long contextCount = Unsafe.getLongVolatile(base + RESOURCE_MEMORY_CONTEXT_COUNT_OFFSET);
        if (contextCount != 0) {
            throw new IllegalStateException(
                    "cannot close Resource Group memory tracker with unpublished carrier contexts=" + contextCount
            );
        }
        final long used = Unsafe.getLongVolatile(base + Unsafe.MEMORY_TRACKER_USED_OFFSET);
        if (used != 0) {
            throw new IllegalStateException("cannot close Resource Group memory tracker with retained native memory=" + used);
        }
    }

    protected final void configureResourceMemory(long groupAddress, long processAddress) {
        if (groupAddress == 0 || processAddress == 0) {
            throw new IllegalArgumentException("Resource Group memory node addresses must be non-zero");
        }
        final long base = nativeAddress;
        Unsafe.putLongVolatile(base + RESOURCE_MEMORY_CONTEXT_COUNT_OFFSET, 0);
        Unsafe.putLongVolatile(base + RESOURCE_MEMORY_GROUP_OFFSET, groupAddress);
        Unsafe.putLongVolatile(base + RESOURCE_MEMORY_PROCESS_OFFSET, processAddress);
        Unsafe.putLongVolatile(
                base + RESOURCE_MEMORY_THRESHOLD_OFFSET,
                calculateUnpublishedThreshold(base, groupAddress, processAddress)
        );
        Unsafe.putLongVolatile(base + RESOURCE_MEMORY_GENERATION_OFFSET, ++resourceMemoryGeneration);
        Unsafe.putLongVolatile(base + RESOURCE_MEMORY_MAGIC_OFFSET, RESOURCE_MEMORY_MAGIC);
        RESOURCE_MEMORY_ACTIVE_TRACKER_COUNT.incrementAndGet();
    }

    /**
     * Releases all native memory owned by this tracker: the counter block and
     * every per-tag Rust allocator. A destroyed tracker ignores further
     * reservations and releases.
     */
    protected final void destroyNativeBlock() {
        freeNativeAllocators();
        nativeAddress = Unsafe.free(nativeAddress, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_MEMORY_TRACKER);
    }

    protected final void updateResourceMemoryLimit(long expectedGroupAddress, long limit) {
        if (expectedGroupAddress == 0 || limit < 0) {
            throw new IllegalArgumentException("invalid Resource Group memory limit update");
        }
        final long base = nativeAddress;
        if (base == 0 || Unsafe.getLongVolatile(base + RESOURCE_MEMORY_MAGIC_OFFSET) != RESOURCE_MEMORY_MAGIC
                || Unsafe.getLongVolatile(base + RESOURCE_MEMORY_GROUP_OFFSET) != expectedGroupAddress) {
            return;
        }
        final long processAddress = Unsafe.getLongVolatile(base + RESOURCE_MEMORY_PROCESS_OFFSET);
        if (processAddress == 0) {
            throw new IllegalStateException("Resource Group memory tracker has incomplete hierarchy");
        }
        Unsafe.putLongVolatile(base + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, limit);
        Unsafe.putLongVolatile(
                base + RESOURCE_MEMORY_THRESHOLD_OFFSET,
                calculateUnpublishedThreshold(base, expectedGroupAddress, processAddress)
        );
        budget.onLimitUpdated();
    }

    final synchronized long getOrCreateNativeAllocator(int memoryTag) {
        assert memoryTag >= MemoryTag.NATIVE_DEFAULT;
        final int idx = memoryTag - MemoryTag.NATIVE_DEFAULT;
        long addr = nativeAllocators[idx];
        if (addr == 0) {
            addr = Unsafe.constructTrackerNativeAllocator(this, memoryTag);
            nativeAllocators[idx] = addr;
        }
        nameWorkload();
        return addr;
    }

    /**
     * Has native code name the workload in its errors: a pooled tracker, and what keeps its address, serve one after the
     * other.
     */
    final void nameWorkload() {
        final long base = nativeAddress;
        if (base != 0) {
            Unsafe.putLongVolatile(base + Unsafe.MEMORY_TRACKER_QUERY_ID_OFFSET, getQueryId());
            Unsafe.putLongVolatile(base + Unsafe.MEMORY_TRACKER_WORKLOAD_OFFSET, getWorkload().ordinal());
        }
    }

    final void release(long bytes) {
        if (bytes > 0) {
            settle(-bytes);
        }
    }

    final void reserve(long bytes, int memoryTag) {
        final long base = nativeAddress;
        if (bytes <= 0 || base == 0) {
            return;
        }
        int scope = tryReserve(base, bytes);
        if (scope != 0) {
            // Tries again whatever the reclaimers free here: another thread may have freed memory since, a reclaimer's
            // for one, which then no longer counts among the reclaimers. A failed charge charges nothing, so the second
            // try costs only the time.
            reclaim();
            scope = tryReserve(base, bytes);
        }
        if (scope != 0) {
            throwLimitExceeded(scope, bytes, memoryTag);
        }
    }

    /**
     * Charges {@code bytes} that are taken already, whatever the limits, or takes a charge back when they are negative.
     */
    final void settle(long bytes) {
        final long base = nativeAddress;
        if (bytes == 0 || base == 0) {
            return;
        }
        if (Unsafe.getLongVolatile(base + RESOURCE_MEMORY_MAGIC_OFFSET) == RESOURCE_MEMORY_MAGIC) {
            CarrierIdentity.settleMemoryTracker(base, bytes);
            return;
        }
        // The counter is signed: a thread may free what another one took in a kernel call that still counts it for itself.
        // The counter is back at 0 when the workload is over, which PerQueryMemoryTracker checks.
        Unsafe.getUnsafe().getAndAddLong(null, base + Unsafe.MEMORY_TRACKER_USED_OFFSET, bytes);
    }

    private static long calculateUnpublishedThreshold(long base, long groupAddress, long processAddress) {
        final long narrowestLimit = narrowestPositiveLimit(
                Unsafe.getLongVolatile(base + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET),
                groupAddress,
                processAddress
        );
        if (narrowestLimit == 0) {
            return RESOURCE_MEMORY_MAX_UNPUBLISHED_BYTES;
        }
        return Math.max(1, Math.min(RESOURCE_MEMORY_MAX_UNPUBLISHED_BYTES, narrowestLimit / 1024));
    }

    private static long narrowestPositiveLimit(long queryLimit, long groupAddress, long processAddress) {
        long narrowest = queryLimit > 0 ? queryLimit : Long.MAX_VALUE;
        if (groupAddress != 0) {
            final long groupLimit = Unsafe.getLongVolatile(groupAddress + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET);
            if (groupLimit > 0) {
                narrowest = Math.min(narrowest, groupLimit);
            }
        }
        if (processAddress != 0) {
            final long processLimit = Unsafe.getLongVolatile(processAddress + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET);
            if (processLimit > 0) {
                narrowest = Math.min(narrowest, processLimit);
            }
        }
        return narrowest == Long.MAX_VALUE ? 0 : narrowest;
    }

    private synchronized void freeNativeAllocators() {
        for (int i = 0; i < nativeAllocators.length; i++) {
            if (nativeAllocators[i] != 0) {
                Unsafe.freeTrackerNativeAllocator(nativeAllocators[i]);
                nativeAllocators[i] = 0;
            }
        }
    }

    // Whether an allocation can pass a limit. A Resource Group tracker's limits may change at any time.
    public final boolean hasLimit() {
        final long base = nativeAddress;
        return base != 0 && (Unsafe.getLongVolatile(base + RESOURCE_MEMORY_MAGIC_OFFSET) == RESOURCE_MEMORY_MAGIC
                || Unsafe.getLongVolatile(base + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET) > 0);
    }

    // Asks every reclaimer to free its memory, see addReclaimer().
    private void reclaim() {
        for (int i = 0; i < MAX_RECLAIMER_COUNT; i++) {
            final Reclaimer reclaimer = reclaimers.get(i);
            if (reclaimer != null) {
                reclaimer.reclaim();
            }
        }
    }

    private void throwLimitExceeded(int scope, long bytes, int memoryTag) {
        final long base = nativeAddress;
        final String scopeName;
        final long address;
        switch (scope) {
            case SCOPE_QUERY -> {
                scopeName = "query";
                address = base;
            }
            case SCOPE_PROCESS -> {
                scopeName = "process";
                address = Unsafe.getLongVolatile(base + RESOURCE_MEMORY_PROCESS_OFFSET);
            }
            case SCOPE_GROUP -> {
                scopeName = "group";
                address = Unsafe.getLongVolatile(base + RESOURCE_MEMORY_GROUP_OFFSET);
            }
            default -> throw new IllegalStateException("Resource Group memory tracker has incomplete hierarchy");
        }
        throwLimitExceeded(
                scopeName,
                Unsafe.getLongVolatile(address + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET),
                Math.max(Unsafe.getLongVolatile(address + Unsafe.MEMORY_TRACKER_USED_OFFSET), 0),
                bytes,
                memoryTag
        );
    }

    private void throwLimitExceeded(String scope, long limit, long used, long bytes, int memoryTag) {
        throw CairoException.nonCritical().setOutOfMemory(true)
                .put("query memory limit exceeded [workload=").put(getWorkload().name())
                .put(", queryId=").put(getQueryId())
                .put(", scope=").put(scope)
                .put(", limit=").put(limit)
                .put(", used=").put(used)
                .put(", size=").put(bytes)
                .put(", memoryTag=").put(memoryTag)
                .put(']');
    }

    // Charges the bytes and returns 0, or returns the scope whose limit they would pass and charges nothing.
    private int tryReserve(long base, long bytes) {
        if (Unsafe.getLongVolatile(base + RESOURCE_MEMORY_MAGIC_OFFSET) == RESOURCE_MEMORY_MAGIC) {
            return CarrierIdentity.chargeMemoryTracker(base, bytes);
        }
        final long limit = getLimit();
        final long usedAddress = base + Unsafe.MEMORY_TRACKER_USED_OFFSET;
        if (limit == 0) {
            Unsafe.getUnsafe().getAndAddLong(null, usedAddress, bytes);
            return 0;
        }
        while (true) {
            final long current = Unsafe.getLongVolatile(usedAddress);
            final long effectiveUsed = Math.max(current, 0L);
            if (bytes > limit - effectiveUsed) {
                return SCOPE_QUERY;
            }
            if (Unsafe.cas(null, usedAddress, current, current + bytes)) {
                return 0;
            }
        }
    }

    /**
     * Holds memory that the workload can do without, see {@link #addReclaimer(Reclaimer)}.
     * <p>
     * The owners of the reclaimers of a tracker are cursors of one query, which one fiber or thread drives at a time;
     * workers that allocate against the tracker own no reclaimer. An owner holds its monitor only while it copies a
     * row or frees its memory, and never yields, reads its input or waits on another thread meanwhile. A thread whose
     * allocation asks the reclaimers to free their memory then waits at most for one such section of the one owner,
     * and an owner that passes the limit in that section finds the monitors of its fellow owners free, as it drives
     * them itself, so a reclaim never waits for an owner that waits in turn.
     */
    public interface Reclaimer {
        /**
         * Frees what memory it can. A thread that allocates against the tracker calls it in the middle of the
         * allocation, so it must not allocate against the tracker itself. Once it returns, the memory it freed, here or
         * on another thread, must count as free: a Resource Group tracker sees a free only once its thread publishes it.
         */
        void reclaim();
    }
}
