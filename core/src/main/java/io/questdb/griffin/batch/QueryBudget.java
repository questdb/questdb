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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * How the batch operators of a query share its memory limit, the narrowest of those of the query, its Resource Group and
 * the process, see {@link MemoryTracker#getEffectiveLimit()}. The limit is hard, and no memory gives way: an allocation
 * past it, in Java or in Rust, fails the query. So the operators ask the budget before they take memory that they can do
 * with less of or can wait for:
 * <ul>
 *   <li>A batch and the queue of an ordered gather each have a share of the limit, split among those that take one, see
 *       {@link #getBatchByteLimit()} and {@link #getGatherByteLimit()}.</li>
 *   <li>The drivers ahead of the head of a gather store their output out of the memory that is free past a reserve for
 *       the rest of the query, see {@link #reserveGatherAhead}.</li>
 *   <li>The drivers hold decompressed Parquet pages, and the frames of their lookups, up to half the limit together, see
 *       {@link #reserveDecodePages}.</li>
 * </ul>
 * The head of a gather and the one driver of an execution are always admitted, so a query goes on until an allocation
 * fails. The others wait for capacity as {@link CapacityWaiter}s, which hold none while they wait. Their callbacks run
 * outside the lock of the budget, so a waiter may take its own lock.
 */
public final class QueryBudget {
    private static final int WAIT_AHEAD = 1;
    private static final int WAIT_DECODE = 2;
    private final ObjList<PageEvictor> evictList = new ObjList<>();
    private final ObjList<Handle> handles = new ObjList<>();
    private final Object lock = new Object();
    private final ObjList<PageEvictor> pageEvictors = new ObjList<>();
    private final MemoryTracker tracker;
    private final ObjList<CapacityWaiter> wakeList = new ObjList<>();
    private final IntList waiterKinds = new IntList();
    private final LongList waiterSeqs = new LongList();
    private final ObjList<CapacityWaiter> waiters = new ObjList<>();

    private volatile long batchByteLimit;
    private int batchWriterCount;
    private long decodePageBytes;
    private long decodePageUnit;
    private int decodePageWaiterCount;
    private long enqueueSeq;
    private long gatherAheadBytes;
    private volatile long gatherByteLimit;
    private int gatherCount;
    private volatile boolean hasDecodePageWaiters;
    private int idleWriterCount;
    private boolean isEvictRequested;
    private boolean isEvicting;
    private boolean isWakeRequested;
    private boolean isWaking;
    private int unmeasuredDecodeCount;

    public QueryBudget(MemoryTracker tracker) {
        this.tracker = tracker;
    }

    /**
     * Decode-page bytes currently available to a waiting driver (or {@link Long#MAX_VALUE} when unlimited or when
     * {@code isSoleAllowed} and no driver holds pages).
     */
    public long availableDecodePageBytes(boolean isSoleAllowed) {
        synchronized (lock) {
            final long limit = tracker.getEffectiveLimit();
            if (limit == 0 || isSoleAllowed && decodePageBytes == 0) {
                return Long.MAX_VALUE;
            }
            return limit / 2 - decodePageBytes - decodePageUnit;
        }
    }

    /**
     * The bytes that a consumer may take now for what it could do without, such as frames that stay decoded for later reads,
     * or {@link Long#MAX_VALUE} without a memory limit: they leave the rest of the query its reserve, see
     * {@link #freeAheadBytes}. Negative where the query already took some of that.
     */
    public long availableAheadBytes() {
        synchronized (lock) {
            final long limit = tracker.getEffectiveLimit();
            return limit == 0 ? Long.MAX_VALUE : freeAheadBytes(limit);
        }
    }

    /**
     * Gather read-ahead bytes currently available to a waiting exchange.
     */
    public long availableGatherAheadBytes() {
        synchronized (lock) {
            final long limit = tracker.getEffectiveLimit();
            if (limit == 0) {
                return Long.MAX_VALUE;
            }
            return Math.max(0, Math.min(limit / 4 - gatherAheadBytes, freeAheadBytes(limit)));
        }
    }

    /**
     * Removes {@code waiter} from the capacity wait queue when its exchange or driver ends.
     */
    public void cancelCapacityWait(CapacityWaiter waiter) {
        synchronized (lock) {
            final int index = waiters.indexOf(waiter);
            if (index >= 0) {
                removeWaiter(index);
            }
        }
    }

    /**
     * Clears the decode-page wait flag for {@code waiter} (and removes {@code waiter} if it was waiting only for
     * decode pages) when its decode waiters have all been promoted or drained.
     */
    public void cancelDecodeCapacityWait(CapacityWaiter waiter) {
        synchronized (lock) {
            final int index = waiters.indexOf(waiter);
            if (index >= 0) {
                final int kinds = waiterKinds.getQuick(index);
                if ((kinds & WAIT_DECODE) != 0) {
                    final int remaining = kinds & ~WAIT_DECODE;
                    if (remaining == 0) {
                        removeWaiter(index);
                    } else {
                        waiterKinds.setQuick(index, remaining);
                        hasDecodePageWaiters = --decodePageWaiterCount > 0;
                    }
                }
            }
        }
    }

    /**
     * Wakes any drivers parked in gathers while still holding decode pages so they can release their pages when
     * another driver is blocked waiting for decode-page capacity.
     */
    public void evictParkedPages() {
        synchronized (lock) {
            if (isEvicting) {
                isEvictRequested = true;
                return;
            }
            if (pageEvictors.size() == 0 || !hasDecodePageWaiters) {
                return;
            }
            isEvicting = true;
        }
        Throwable failure = null;
        try {
            while (true) {
                final int count;
                synchronized (lock) {
                    isEvictRequested = false;
                    count = hasDecodePageWaiters ? pageEvictors.size() : 0;
                    if (count == 0) {
                        isEvicting = false;
                        break;
                    }
                    evictList.clear();
                    evictList.addAll(pageEvictors);
                }
                for (int i = 0; i < count; i++) {
                    try {
                        evictList.getQuick(i).evictParkedPages();
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailure(failure, th);
                    }
                }
                evictList.clear();
                synchronized (lock) {
                    if (!isEvictRequested || !hasDecodePageWaiters || pageEvictors.size() == 0) {
                        isEvicting = false;
                        break;
                    }
                }
            }
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
            synchronized (lock) {
                evictList.clear();
                isEvicting = false;
                isEvictRequested = false;
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Whether any driver in this query is currently waiting for decode-page capacity.
     */
    public boolean hasDecodePageWaiters() {
        return hasDecodePageWaiters;
    }

    /**
     * Whether a waiting driver (currently holding 0 decode pages) could now be admitted for {@code wanted} bytes.
     */
    public boolean canAdmitDecodePages(long wanted, boolean isSoleAllowed, boolean isMeasured) {
        synchronized (lock) {
            final long limit = tracker.getEffectiveLimit();
            if (limit == 0 || isSoleAllowed && decodePageBytes == 0) {
                return true;
            }
            final long halfLimit = limit / 2;
            final long unit = isMeasured ? Math.max(decodePageUnit, wanted) : decodePageUnit;
            if (unit > halfLimit || decodePageBytes > halfLimit - unit) {
                return false;
            }
            final long remaining = halfLimit - unit - decodePageBytes;
            if (isMeasured) {
                return wanted <= remaining;
            }
            return isSoleAllowed
                    && unmeasuredDecodeCount == 0
                    && Math.max(wanted, unit) <= remaining;
        }
    }

    /**
     * Whether {@code driver} may keep the decode pages it holds for its next morsel: while its query has room for the pages
     * of one more decode, the head always may, and others within the share that {@link #reserveDecodePages} admits.
     */
    public boolean canKeepDecodePages(Handle driver, boolean isHead, boolean isSoleAllowed) {
        synchronized (lock) {
            assert driver.kind == Kind.DECODE_DRIVER && driver.budget == this;
            return tracker.getEffectiveLimit() == 0
                    || tracker.getAvailableBytes() >= decodePageUnit
                    && (isHead || isWithinDecodeShare(driver, driver.bytes, driver.bytes, isSoleAllowed, true));
        }
    }

    /**
     * Whether a pool may keep {@code bytes} of buffers for the next batches of {@code writers} writers: the share of a batch
     * for each of them and for their consumer, an eighth of the limit at most, while a quarter of the limit is free for the
     * consumers that take memory without asking. One writer keeps its buffers in any case, as it takes them again before
     * another consumer could use their memory.
     */
    public boolean canPoolBatches(long bytes, int writers) {
        final long limit = tracker.getEffectiveLimit();
        if (limit == 0) {
            return true;
        }
        final long eighth = limit / 8;
        final long share = getBatchShare();
        final long writerCount = Math.max(1L, (long) writers + 1L);
        final long maxBytes = share > 0 && writerCount <= eighth / share ? writerCount * share : eighth;
        return bytes <= maxBytes && (writers == 1 || tracker.getAvailableBytes() >= limit / 4);
    }

    /**
     * Adjusts gather read-ahead bytes by {@code delta} without an admission check. Returns whether waiters are
     * queued (caller invokes {@link #wakeCapacityWaiters()} outside its own lock).
     */
    public boolean changeGatherAhead(Handle gather, long delta) {
        synchronized (lock) {
            assert gather.kind == Kind.GATHER && gather.budget == this;
            gather.bytes += delta;
            gatherAheadBytes += delta;
            assert gather.bytes >= 0 && gatherAheadBytes >= 0 : "gather ahead underflow [bytes=" + gather.bytes + ']';
            return delta < 0 && hasWaiters();
        }
    }

    public long getBatchByteLimit() {
        return batchByteLimit;
    }

    /**
     * The bytes that one batch, or the values an operator computes on the way to it, may take now, 0 without a memory
     * limit: the share of a batch of the drivers that write batches, or, where none does, that of a single writer.
     */
    public long getBatchShare() {
        final long limit = batchByteLimit;
        return limit > 0 ? limit : tracker.getEffectiveLimit() / 8;
    }

    public long getDecodePageBytes() {
        synchronized (lock) {
            return decodePageBytes;
        }
    }

    @TestOnly
    public long getGatherAheadBytes() {
        synchronized (lock) {
            return gatherAheadBytes;
        }
    }

    public long getGatherByteLimit() {
        return gatherByteLimit;
    }

    /**
     * Whether any registered decode driver outside {@code group} shares this budget.
     */
    public boolean hasOtherDecodeDrivers(@Nullable Object group) {
        synchronized (lock) {
            for (int i = 0, n = handles.size(); i < n; i++) {
                final Handle h = handles.getQuick(i);
                if (h.kind == Kind.DECODE_DRIVER && h.group != group) {
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * Whether someone waits for memory of the query.
     */
    public boolean hasCapacityWaiters() {
        synchronized (lock) {
            return hasWaiters();
        }
    }

    /**
     * Recomputes cached per-consumer shares after a dynamic Resource Group limit update and wakes parked waiters.
     */
    public void onLimitUpdated() {
        final boolean shouldWake;
        synchronized (lock) {
            final long limit = tracker.getEffectiveLimit();
            batchByteLimit = shareOf(limit, 8, batchWriterCount);
            gatherByteLimit = shareOf(limit, 4, gatherCount);
            shouldWake = hasWaiters();
        }
        if (shouldWake) {
            wakeCapacityWaiters();
        }
    }

    /**
     * Registers {@code handle} in this budget until {@link #unregister(Handle)}.
     */
    public void register(Handle handle) {
        synchronized (lock) {
            assert handle.budget == null && handle.bytes == 0 : "handle registered twice";
            handle.budget = this;
            handles.add(handle);
            final long limit = tracker.getEffectiveLimit();
            switch (handle.kind) {
                case BATCH_WRITERS -> {
                    assert handle.writers > 0;
                    handle.isWriting = false;
                    batchWriterCount += handle.writers;
                    idleWriterCount += handle.writers;
                    batchByteLimit = shareOf(limit, 8, batchWriterCount);
                }
                case GATHER -> {
                    gatherByteLimit = shareOf(limit, 4, ++gatherCount);
                    if (handle.pageEvictor != null) {
                        pageEvictors.add(handle.pageEvictor);
                    }
                }
                case DECODE_DRIVER -> {
                }
                case PAGE_EVICTOR -> {
                    assert handle.pageEvictor != null;
                    pageEvictors.add(handle.pageEvictor);
                }
            }
        }
    }

    /**
     * Clears the unmeasured state of {@code driver} after a lookup finishes measuring (including when it measured 0
     * frame bytes) or releases its lookup frames. Returns whether waiters are queued and should be woken.
     */
    public boolean markDecodeMeasured(Handle driver) {
        synchronized (lock) {
            assert driver.kind == Kind.DECODE_DRIVER && driver.budget == this;
            if (driver.isUnmeasured) {
                driver.isUnmeasured = false;
                unmeasuredDecodeCount--;
                assert unmeasuredDecodeCount >= 0;
                return hasWaiters();
            }
            return false;
        }
    }

    /**
     * Releases {@code bytes} of decode pages held by {@code driver}. Returns whether waiters are queued (caller
     * invokes {@link #wakeCapacityWaiters()} outside its own lock).
     */
    public boolean releaseDecodePages(Handle driver, long bytes) {
        if (bytes == 0) {
            return false;
        }
        synchronized (lock) {
            assert driver.kind == Kind.DECODE_DRIVER && driver.budget == this;
            driver.bytes -= bytes;
            decodePageBytes -= bytes;
            assert driver.bytes >= 0 && decodePageBytes >= 0 : "decode pages underflow [bytes=" + driver.bytes + ']';
            if (driver.bytes == 0 && driver.isUnmeasured) {
                driver.isUnmeasured = false;
                unmeasuredDecodeCount--;
                assert unmeasuredDecodeCount >= 0;
            }
            return hasWaiters();
        }
    }

    /**
     * Reserves {@code wanted} total decode-page bytes for {@code driver}. The head always succeeds; non-head drivers
     * are admitted within half the limit (leaving room for a head unit) or when sole and {@code isSoleAllowed}. When
     * refused with {@code waiter != null}, calls {@link CapacityWaiter#beforeWait()} and enqueues {@code waiter}
     * atomically under the budget lock.
     */
    public boolean reserveDecodePages(Handle driver, long wanted, boolean isHead, boolean isSoleAllowed, boolean isMeasured,
                                      @Nullable CapacityWaiter waiter) {
        synchronized (lock) {
            final long limit = tracker.getEffectiveLimit();
            if (limit == 0) {
                if (driver.budget == this) {
                    decodePageBytes += wanted - driver.bytes;
                    driver.bytes = wanted;
                    if (driver.isUnmeasured) {
                        driver.isUnmeasured = false;
                        unmeasuredDecodeCount--;
                        assert unmeasuredDecodeCount >= 0;
                    }
                }
                return true;
            }
            assert driver.kind == Kind.DECODE_DRIVER && driver.budget == this;
            final long held = driver.bytes;
            final boolean needsUnmeasured = !isMeasured && !driver.isUnmeasured;
            if ((wanted > held || needsUnmeasured) && !isHead && !isWithinDecodeShare(driver, held, wanted, isSoleAllowed, isMeasured)) {
                enqueueWaiter(waiter, true);
                return false;
            }
            if (isMeasured && wanted > 0) {
                if (wanted >= decodePageUnit) {
                    decodePageUnit = wanted;
                } else if (decodePageBytes == held) {
                    // No other driver currently holds pages; decay toward the current reservation so a single
                    // oversized row group does not permanently serialize the remainder of the query.
                    decodePageUnit = Math.max(wanted, (decodePageUnit + wanted) >>> 1);
                } else {
                    final long activeMax = Math.max(wanted, maxActiveDecodeBytes(driver));
                    final long diff = decodePageUnit - wanted;
                    final long step = diff >= 4 ? (diff >>> 2) : 1L;
                    decodePageUnit = Math.max(activeMax, decodePageUnit - step);
                }
            }
            decodePageBytes += wanted - held;
            driver.bytes = wanted;
            if (!isMeasured && wanted > 0) {
                if (!driver.isUnmeasured) {
                    driver.isUnmeasured = true;
                    unmeasuredDecodeCount++;
                }
            } else if (driver.isUnmeasured) {
                driver.isUnmeasured = false;
                unmeasuredDecodeCount--;
                assert unmeasuredDecodeCount >= 0;
            }
            return true;
        }
    }

    /**
     * Reserves between {@code least} and {@code most} bytes of shared gather read-ahead capacity: a quarter of the limit,
     * as long as {@code headroom} stays free past the reserve of the rest of the query, see {@link #freeAheadBytes}.
     * Returns -1 and enqueues {@code waiter} when less than {@code least} is available.
     */
    public long reserveGatherAhead(Handle gather, long least, long most, long headroom, @Nullable CapacityWaiter waiter) {
        synchronized (lock) {
            assert gather.kind == Kind.GATHER && gather.budget == this;
            final long limit = tracker.getEffectiveLimit();
            if (limit == 0) {
                gather.bytes += most;
                gatherAheadBytes += most;
                return most;
            }
            final long reserved = Math.min(most, Math.min(limit / 4 - gatherAheadBytes, freeAheadBytes(limit) - headroom));
            if (reserved < least) {
                enqueueWaiter(waiter, false);
                return -1;
            }
            gather.bytes += reserved;
            gatherAheadBytes += reserved;
            return reserved;
        }
    }

    /**
     * Resets the budget when its {@link MemoryTracker} returns to its pool, failing under {@code -ea} if any
     * consumer or waiter was leaked.
     */
    public void reset() {
        synchronized (lock) {
            final int leftHandles = handles.size();
            final int leftWaiters = waiters.size();
            final boolean isReleased = leftHandles == 0 && gatherAheadBytes == 0 && decodePageBytes == 0 && unmeasuredDecodeCount == 0;
            for (int i = 0; i < leftHandles; i++) {
                final Handle handle = handles.getQuick(i);
                handle.budget = null;
                handle.bytes = 0;
                handle.isUnmeasured = false;
            }
            handles.clear();
            pageEvictors.clear();
            evictList.clear();
            batchWriterCount = 0;
            idleWriterCount = 0;
            batchByteLimit = 0;
            gatherCount = 0;
            gatherByteLimit = 0;
            gatherAheadBytes = 0;
            decodePageBytes = 0;
            decodePageUnit = 0;
            decodePageWaiterCount = 0;
            hasDecodePageWaiters = false;
            enqueueSeq = 0;
            waiters.clear();
            waiterSeqs.clear();
            waiterKinds.clear();
            wakeList.clear();
            isEvicting = false;
            isEvictRequested = false;
            isWaking = false;
            isWakeRequested = false;
            unmeasuredDecodeCount = 0;
            assert isReleased && leftWaiters == 0 : "budget reset with consumers [handles=" + leftHandles + ", waiters=" + leftWaiters + ']';
        }
    }

    /**
     * Marks the writers of {@code writers} as actively writing, releasing their idle-writer reserve.
     */
    public void startWriting(Handle writers) {
        synchronized (lock) {
            assert writers.kind == Kind.BATCH_WRITERS && writers.budget == this;
            if (!writers.isWriting) {
                writers.isWriting = true;
                idleWriterCount -= writers.writers;
                assert idleWriterCount >= 0;
            }
        }
    }

    /**
     * Unregisters {@code handle} and updates its kind's share.
     */
    public void unregister(Handle handle) {
        final boolean shouldWake;
        synchronized (lock) {
            assert handle.budget == this : "handle not registered";
            if (handle.budget != this) {
                return;
            }
            final int index = handles.indexOf(handle);
            assert index >= 0;
            if (index >= 0) {
                handles.remove(index);
            }
            boolean isReclaimed = false;
            final long limit = tracker.getEffectiveLimit();
            switch (handle.kind) {
                case BATCH_WRITERS -> {
                    if (!handle.isWriting) {
                        idleWriterCount -= handle.writers;
                    }
                    batchWriterCount -= handle.writers;
                    handle.isWriting = false;
                    assert batchWriterCount >= 0 && idleWriterCount >= 0;
                    batchWriterCount = Math.max(0, batchWriterCount);
                    idleWriterCount = Math.max(0, idleWriterCount);
                    batchByteLimit = shareOf(limit, 8, batchWriterCount);
                }
                case GATHER -> {
                    assert gatherCount > 0 && handle.bytes == 0 : "gather released with storage ahead [bytes=" + handle.bytes + ']';
                    if (handle.bytes > 0) {
                        gatherAheadBytes = Math.max(0, gatherAheadBytes - handle.bytes);
                        isReclaimed = true;
                    }
                    if (handle.pageEvictor != null) {
                        final int evictorIndex = pageEvictors.indexOf(handle.pageEvictor);
                        if (evictorIndex >= 0) {
                            pageEvictors.remove(evictorIndex);
                        }
                    }
                    if (gatherCount > 0) {
                        gatherCount--;
                    }
                    gatherByteLimit = shareOf(limit, 4, gatherCount);
                }
                case DECODE_DRIVER -> {
                    assert handle.bytes == 0 && !handle.isUnmeasured : "decode driver released with pages [bytes=" + handle.bytes + ']';
                    if (handle.bytes > 0) {
                        decodePageBytes = Math.max(0, decodePageBytes - handle.bytes);
                        isReclaimed = true;
                    }
                    if (handle.isUnmeasured) {
                        unmeasuredDecodeCount = Math.max(0, unmeasuredDecodeCount - 1);
                        isReclaimed = true;
                    }
                }
                case PAGE_EVICTOR -> {
                    assert handle.pageEvictor != null;
                    final int evictorIndex = pageEvictors.indexOf(handle.pageEvictor);
                    if (evictorIndex >= 0) {
                        pageEvictors.remove(evictorIndex);
                    }
                }
            }
            handle.budget = null;
            handle.bytes = 0;
            handle.isUnmeasured = false;
            shouldWake = isReclaimed && hasWaiters();
        }
        if (shouldWake) {
            wakeCapacityWaiters();
        }
    }

    /**
     * Notifies queued {@link CapacityWaiter}s in FIFO order outside the budget lock. Concurrent wake calls coalesce
     * into another pass; waiters remain in the queue if they return {@code true}, are re-enqueued concurrently, or
     * throw. Exceptions from individual waiters are folded and rethrown after draining all remaining waiters and
     * coalesced passes.
     */
    public void wakeCapacityWaiters() {
        synchronized (lock) {
            if (isWaking) {
                isWakeRequested = true;
                return;
            }
            if (waiters.size() == 0) {
                return;
            }
            isWaking = true;
        }
        Throwable failure = null;
        try {
            while (true) {
                final int count;
                final long passSeq;
                synchronized (lock) {
                    isWakeRequested = false;
                    count = waiters.size();
                    if (count == 0) {
                        isWaking = false;
                        break;
                    }
                    passSeq = enqueueSeq;
                    wakeList.clear();
                    wakeList.addAll(waiters);
                }
                for (int i = 0; i < count; i++) {
                    final CapacityWaiter waiter = wakeList.getQuick(i);
                    final boolean keepWaiting;
                    try {
                        keepWaiting = waiter.onCapacityReleased();
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailure(failure, th);
                        continue;
                    }
                    if (!keepWaiting) {
                        synchronized (lock) {
                            final int index = waiters.indexOf(waiter);
                            if (index >= 0 && waiterSeqs.getQuick(index) <= passSeq) {
                                removeWaiter(index);
                            }
                        }
                    } else {
                        final boolean isWaitingDecode;
                        try {
                            isWaitingDecode = waiter.isWaitingForDecodePages();
                        } catch (Throwable th) {
                            failure = Misc.foldCleanupFailure(failure, th);
                            continue;
                        }
                        if (!isWaitingDecode) {
                            synchronized (lock) {
                                final int index = waiters.indexOf(waiter);
                                if (index >= 0 && waiterSeqs.getQuick(index) <= passSeq) {
                                    final int kinds = waiterKinds.getQuick(index);
                                    if ((kinds & WAIT_DECODE) != 0) {
                                        waiterKinds.setQuick(index, kinds & ~WAIT_DECODE);
                                        hasDecodePageWaiters = --decodePageWaiterCount > 0;
                                    }
                                }
                            }
                        }
                    }
                }
                wakeList.clear();
                synchronized (lock) {
                    if (!isWakeRequested || waiters.size() == 0) {
                        isWaking = false;
                        break;
                    }
                }
            }
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
            synchronized (lock) {
                wakeList.clear();
                isWaking = false;
                isWakeRequested = false;
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    private static long shareOf(long limit, int divisor, int count) {
        return limit > 0 && count > 0 ? Math.max(1L, limit / divisor / count) : 0;
    }

    private void enqueueWaiter(@Nullable CapacityWaiter waiter, boolean isDecode) {
        if (waiter != null) {
            waiter.beforeWait();
            final long seq = ++enqueueSeq;
            final int kind = isDecode ? WAIT_DECODE : WAIT_AHEAD;
            final int index = waiters.indexOf(waiter);
            if (index < 0) {
                waiters.add(waiter);
                waiterSeqs.add(seq);
                waiterKinds.add(kind);
                if (isDecode) {
                    decodePageWaiterCount++;
                    hasDecodePageWaiters = true;
                }
            } else {
                waiterSeqs.setQuick(index, seq);
                final int prev = waiterKinds.getQuick(index);
                if (isDecode && (prev & WAIT_DECODE) == 0) {
                    waiterKinds.setQuick(index, prev | WAIT_DECODE);
                    decodePageWaiterCount++;
                    hasDecodePageWaiters = true;
                } else {
                    waiterKinds.setQuick(index, prev | kind);
                }
            }
        }
    }

    private void removeWaiter(int index) {
        final int kinds = waiterKinds.getQuick(index);
        waiters.remove(index);
        waiterSeqs.removeIndex(index);
        waiterKinds.removeIndex(index);
        if ((kinds & WAIT_DECODE) != 0) {
            hasDecodePageWaiters = --decodePageWaiterCount > 0;
        }
    }

    /**
     * What a query may store ahead: the free memory less a quarter of the limit, and less the part of another quarter
     * that the batch writers that have not written yet take of it.
     */
    private long freeAheadBytes(long limit) {
        final long idleWriterBytes = batchWriterCount > 0 ? limit / 4 / batchWriterCount * idleWriterCount : 0;
        return tracker.getAvailableBytes() - limit / 4 - idleWriterBytes;
    }

    private boolean hasWaiters() {
        return waiters.size() > 0 || isWaking;
    }

    /**
     * Whether {@code wanted} bytes of pages, in place of the {@code held} ones of {@code driver}, fit half the limit
     * beside those of the others and one more unit, or the driver is alone and may be. An unmeasured lookup with
     * {@code isSoleAllowed} is also admitted when no other driver holds an unmeasured reservation and an estimate
     * bounded by {@code max(wanted, decodePageUnit)} fits inside the same half-limit decode share.
     */
    private boolean isWithinDecodeShare(Handle driver, long held, long wanted, boolean isSoleAllowed, boolean isMeasured) {
        final long others = decodePageBytes - held;
        if (isSoleAllowed && others == 0) {
            return true;
        }
        final long limit = tracker.getEffectiveLimit();
        final long halfLimit = limit / 2;
        final long unit = isMeasured ? Math.max(decodePageUnit, wanted) : decodePageUnit;
        if (unit > halfLimit || others > halfLimit - unit) {
            return false;
        }
        final long remaining = halfLimit - unit - others;
        if (isMeasured) {
            return wanted <= remaining;
        }
        if (!isSoleAllowed) {
            return false;
        }
        final int otherUnmeasured = driver.isUnmeasured ? unmeasuredDecodeCount - 1 : unmeasuredDecodeCount;
        return otherUnmeasured == 0
                && Math.max(wanted, unit) <= remaining;
    }

    private long maxActiveDecodeBytes(Handle exclude) {
        long max = 0;
        for (int i = 0, n = handles.size(); i < n; i++) {
            final Handle h = handles.getQuick(i);
            if (h != exclude && h.kind == Kind.DECODE_DRIVER && h.bytes > max) {
                max = h.bytes;
            }
        }
        return max;
    }

    public enum Kind {
        BATCH_WRITERS,
        GATHER,
        DECODE_DRIVER,
        PAGE_EVICTOR
    }

    /**
     * An exchange or driver waiting for capacity that another consumer releases.
     */
    public interface CapacityWaiter {
        /**
         * Called under the budget lock right before the waiter is queued, e.g. to park a driver atomically.
         */
        default void beforeWait() {
        }

        /**
         * Whether this waiter still needs decode-page capacity after returning {@code true} from {@link #onCapacityReleased()}.
         */
        default boolean isWaitingForDecodePages() {
            return false;
        }

        /**
         * Called outside the budget lock when capacity is released. Returns {@code true} if the waiter still needs
         * future capacity releases.
         */
        boolean onCapacityReleased();
    }

    /**
     * Consumer that may park drivers while they still retain cached decode pages and wakes them to release those pages
     * whenever another driver blocks on decode-page capacity.
     */
    public interface PageEvictor {
        void evictParkedPages();
    }

    /**
     * Reusable consumer registration token held across query executions.
     */
    public static final class Handle {
        private final @Nullable Object group;
        private final Kind kind;
        private final @Nullable PageEvictor pageEvictor;
        private volatile @Nullable QueryBudget budget;
        private volatile long bytes;
        private volatile boolean isUnmeasured;
        private boolean isWriting;
        private int writers;

        public Handle(Kind kind) {
            this(kind, null, null);
        }

        public Handle(Kind kind, @Nullable PageEvictor pageEvictor) {
            this(kind, pageEvictor, null);
        }

        public Handle(Kind kind, @Nullable Object group) {
            this(kind, null, group);
        }

        public Handle(Kind kind, @Nullable PageEvictor pageEvictor, @Nullable Object group) {
            this.kind = kind;
            this.pageEvictor = pageEvictor;
            this.group = group;
        }

        public @Nullable QueryBudget getBudget() {
            return budget;
        }

        public long getBytes() {
            return bytes;
        }

        public boolean isUnmeasured() {
            return isUnmeasured;
        }

        public Handle withWriters(int writers) {
            assert kind == Kind.BATCH_WRITERS && budget == null;
            this.writers = writers;
            return this;
        }
    }
}
