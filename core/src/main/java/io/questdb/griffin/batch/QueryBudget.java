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

import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Coordinates how the batch operators of a query share its hard {@link MemoryTracker} limit (across query,
 * Resource Group, and process scopes) without ever exceeding it.
 * <p>
 * Memory is divided into two tiers against one dynamic pool ({@link MemoryTracker#getEffectiveLimit()} and
 * {@link MemoryTracker#getAvailableBytes()}):
 * <ul>
 *   <li><b>Hard tier</b> (head progress, active batches, operator state): may use up to the active limit. When a
 *       charge exceeds available headroom, {@link #reclaim(long)} synchronously frees unpinned {@link Kind#SPARE}
 *       buffers, kept {@link Kind#DECODE_DRIVER} frames, and idle {@link Kind#KEY_CACHE} growth, publishes Resource
 *       Group TLS credits, and increments {@link #getPressureEpoch()} when still short so active cooperative
 *       operators shrink optional caches.</li>
 *   <li><b>Soft tier</b> (read-ahead buffers, optional key-cache growth, replay copies): grows only while available
 *       headroom leaves {@link #reserveBytes(long)} free.</li>
 * </ul>
 * <p>
 * All mutable state is guarded by a private lock; external callers never synchronize on {@code QueryBudget}. Waiter
 * callbacks run outside the budget lock so the lock order stays strictly acyclic.
 */
public final class QueryBudget {
    private final ObjList<Handle> handles = new ObjList<>();
    private final Object lock = new Object();
    private final MemoryTracker tracker;
    private final ObjList<CapacityWaiter> wakeList = new ObjList<>();
    private final LongList waiterSeqs = new LongList();
    private final ObjList<CapacityWaiter> waiters = new ObjList<>();

    private volatile long batchByteLimit;
    private int batchWriterCount;
    private long decodePageBytes;
    private long decodePageUnit;
    private long enqueueSeq;
    private long gatherAheadBytes;
    private volatile long gatherByteLimit;
    private int gatherCount;
    private int idleWriterCount;
    private boolean isKeyCacheGrowthAllowed = true;
    private boolean isWakeRequested;
    private boolean isWaking;
    private volatile long keyCacheByteLimit;
    private int keyCacheCount;
    private int keyCacheGrowerCount;
    private long keyCacheGrowth;
    private long pendingKeyCacheGrowth;
    private volatile long pinningRowsByteLimit;
    private int pinningRowsCount;
    private volatile long pressureEpoch;

    public QueryBudget(MemoryTracker tracker) {
        this.tracker = tracker;
    }

    /**
     * Decode-page bytes currently available to a waiting driver (or {@link Long#MAX_VALUE} when unlimited or when
     * {@code isSoleAllowed} and no driver holds active pages).
     */
    public long availableDecodePageBytes(boolean isSoleAllowed) {
        synchronized (lock) {
            final long limit = tracker.getEffectiveLimit();
            if (limit == 0) {
                return Long.MAX_VALUE;
            }
            final long activePages = decodePageBytes - reclaimableBytes(Kind.DECODE_DRIVER);
            if (isSoleAllowed && activePages == 0) {
                return Long.MAX_VALUE;
            }
            return limit / 2 - activePages - decodePageUnit;
        }
    }

    /**
     * Gather read-ahead bytes currently available to a waiting exchange, counting unpinned reclaimable memory that
     * {@link #reserveGatherAhead} can free on retry.
     */
    public long availableGatherAheadBytes() {
        synchronized (lock) {
            final long limit = tracker.getEffectiveLimit();
            if (limit == 0) {
                return Long.MAX_VALUE;
            }
            final long aheadShare = Math.max(0, limit / 4 - gatherAheadBytes);
            final long reclaimable = addSaturating(
                    reclaimableBytes(Kind.SPARE),
                    addSaturating(reclaimableBytes(Kind.DECODE_DRIVER), reclaimableBytes(Kind.KEY_CACHE))
            );
            return Math.min(aheadShare, Math.max(0, addSaturating(softFreeBytes(limit), reclaimable)));
        }
    }

    /**
     * Removes {@code waiter} from the capacity wait queue when its exchange or driver ends.
     */
    public void cancelCapacityWait(CapacityWaiter waiter) {
        synchronized (lock) {
            final int index = waiters.indexOf(waiter);
            if (index >= 0) {
                waiters.remove(index);
                waiterSeqs.removeIndex(index);
            }
        }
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

    @TestOnly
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

    public long getKeyCacheByteLimit() {
        return keyCacheByteLimit;
    }

    public long getPinningRowsByteLimit() {
        return pinningRowsByteLimit;
    }

    /**
     * Monotonic epoch incremented when hard-tier {@link #reclaim(long)} cannot free enough memory synchronously,
     * signaling active cooperative operators to shrink optional caches.
     */
    public long getPressureEpoch() {
        return pressureEpoch;
    }

    /**
     * Whether memory usage still leaves the soft reserve free for optional consumers. Always true without a limit.
     */
    public boolean hasGrowthRoom() {
        final long limit = tracker.getEffectiveLimit();
        if (limit == 0) {
            return true;
        }
        synchronized (lock) {
            return softFreeBytes(limit) >= 0;
        }
    }

    /**
     * Whether a driver may keep decoded lookup frames across morsels without crowding out a decode unit.
     */
    public boolean isFrameKeepingAllowed() {
        final long limit = tracker.getEffectiveLimit();
        if (limit == 0) {
            return true;
        }
        synchronized (lock) {
            return excessBytes(tracker.getAvailableBytes(), decodePageUnit) == 0;
        }
    }

    /**
     * Lock-free red-watermark check ({@code available < limit / 8}, i.e. > 87.5% used): signals active cooperative
     * caches to shrink before a hard-tier allocation hits the 100% limit while they are in-step.
     */
    public boolean isUnderPressure() {
        final long limit = tracker.getEffectiveLimit();
        return limit > 0 && tracker.getAvailableBytes() < limit / 8;
    }

    /**
     * Whether {@code driver} may keep its reserved decode pages across morsels ({@code decoded} bytes already
     * decoded). The head always may; non-head drivers stay within the decode share and yield under key-cache pressure.
     */
    public boolean keepDecodePages(Handle driver, long decoded, boolean isHead, boolean isSoleAllowed) {
        synchronized (lock) {
            assert driver.kind == Kind.DECODE_DRIVER && driver.budget == this;
            final long limit = tracker.getEffectiveLimit();
            if (limit == 0) {
                return true;
            }
            final long held = driver.bytes;
            if (!isHead && !isWithinDecodeShare(held, held, isSoleAllowed, true)) {
                return false;
            }
            final long growth = held - decoded;
            if (growth > 0 && excessBytes(tracker.getAvailableBytes(), growth) > 0) {
                reclaimLocked(growth, true);
                if (!isHead && excessBytes(tracker.getAvailableBytes(), growth) > 0 && hasKeyCacheGrowth()) {
                    return false;
                }
            }
            return true;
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
            keyCacheByteLimit = shareOf(limit, 8, keyCacheCount);
            pinningRowsByteLimit = shareOf(limit, 8, pinningRowsCount);
            shouldWake = hasWaiters();
        }
        if (shouldWake) {
            wakeCapacityWaiters();
        }
    }

    /**
     * Synchronously reclaims unpinned spares, kept decode frames, and idle key-cache growth until {@code bytes} fits
     * within remaining headroom or nothing more can be freed immediately. Increments {@link #getPressureEpoch()} when
     * still short and wakes capacity waiters outside the lock if headroom grew.
     */
    public boolean reclaim(long bytes) {
        final boolean isFreed;
        final boolean shouldWake;
        synchronized (lock) {
            if (tracker.getEffectiveLimit() == 0) {
                return true;
            }
            final long availableBefore = tracker.getAvailableBytes();
            isFreed = reclaimLocked(bytes, true);
            shouldWake = tracker.getAvailableBytes() > availableBefore && hasWaiters();
        }
        if (shouldWake) {
            wakeCapacityWaiters();
        }
        return isFreed;
    }

    /**
     * Completes an in-flight key-cache growth started by {@link #tryGrowKeyCache}: clears the pending reservation and,
     * when {@code isCommitted}, credits {@code cache} and {@code keyCacheGrowth}. Returns whether waiters should be
     * woken outside the caller's locks when rolling back an uncommitted growth.
     */
    public boolean finishKeyCacheGrowth(Handle cache, long granted, boolean isCommitted) {
        synchronized (lock) {
            assert cache.kind == Kind.KEY_CACHE && cache.budget == this;
            assert cache.pendingBytes >= granted && pendingKeyCacheGrowth >= cache.pendingBytes;
            pendingKeyCacheGrowth -= cache.pendingBytes;
            cache.pendingBytes = 0;
            if (isCommitted) {
                cache.bytes += granted;
                keyCacheGrowth += granted;
                return false;
            }
            return hasWaiters();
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
                case GATHER -> gatherByteLimit = shareOf(limit, 4, ++gatherCount);
                case KEY_CACHE -> {
                    handle.hasAskedToGrow = false;
                    keyCacheByteLimit = shareOf(limit, 8, ++keyCacheCount);
                }
                case PINNING_ROWS -> pinningRowsByteLimit = shareOf(limit, 8, ++pinningRowsCount);
                case DECODE_DRIVER, SPARE -> {
                }
            }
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
            return hasWaiters();
        }
    }

    /**
     * Releases {@code grown} bytes of optional key-cache growth after its maps close.
     */
    public void releaseKeyCacheGrowth(Handle cache, long grown) {
        synchronized (lock) {
            assert cache.kind == Kind.KEY_CACHE && cache.budget == this;
            assert cache.bytes >= grown && keyCacheGrowth >= grown;
            cache.bytes -= grown;
            keyCacheGrowth -= grown;
            pendingKeyCacheGrowth -= cache.unallocatedBytes;
            cache.unallocatedBytes = 0;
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
                }
                return true;
            }
            assert driver.kind == Kind.DECODE_DRIVER && driver.budget == this;
            if (isMeasured) {
                decodePageUnit = Math.max(decodePageUnit, wanted);
            }
            final long held = driver.bytes;
            final long delta = wanted - held;
            if (delta > 0) {
                if (!isHead && !isWithinDecodeShare(held, wanted, isSoleAllowed, isMeasured)) {
                    enqueueWaiter(waiter);
                    return false;
                }
                if (excessBytes(tracker.getAvailableBytes(), delta) > 0) {
                    reclaimLocked(delta, true);
                    if (!isHead && excessBytes(tracker.getAvailableBytes(), delta) > 0 && hasKeyCacheGrowth()) {
                        enqueueWaiter(waiter);
                        return false;
                    }
                }
            }
            decodePageBytes += delta;
            driver.bytes = wanted;
            return true;
        }
    }

    /**
     * Reserves between {@code least} and {@code most} bytes of shared gather read-ahead capacity (capped at a quarter
     * of the active limit) out of soft free memory minus {@code headroom}. Returns -1 and enqueues {@code waiter}
     * when less than {@code least} is available.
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
            final long aheadShare = limit / 4 - gatherAheadBytes;
            long free = softFreeBytes(limit) - headroom;
            if (free < least && aheadShare >= least) {
                final long needed = addSaturating(addSaturating(least, headroom), addSaturating(reserveBytes(limit), pendingKeyCacheGrowth));
                reclaimLocked(needed, gatherAheadBytes == 0 && hasKeyCacheGrowth());
                free = softFreeBytes(limit) - headroom;
            }
            final long reserved = Math.min(most, Math.min(aheadShare, free));
            if (reserved < least) {
                enqueueWaiter(waiter);
                return -1;
            }
            gather.bytes += reserved;
            gatherAheadBytes += reserved;
            return reserved;
        }
    }

    /**
     * Keeps {@code bytes} reserved for {@code cache}, in place of what it kept before: what its maps may still allocate
     * within the growth it committed, as their key memory grows only when the keys arrive. Until then no other optional
     * consumer takes that memory, so the maps never have to take it from the hard tier.
     */
    public void reserveKeyMemory(Handle cache, long bytes) {
        synchronized (lock) {
            assert cache.kind == Kind.KEY_CACHE && cache.budget == this && bytes >= 0;
            pendingKeyCacheGrowth += bytes - cache.unallocatedBytes;
            cache.unallocatedBytes = bytes;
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
            final boolean isReleased = leftHandles == 0 && gatherAheadBytes == 0 && decodePageBytes == 0
                    && keyCacheGrowth == 0 && pendingKeyCacheGrowth == 0;
            for (int i = 0; i < leftHandles; i++) {
                final Handle handle = handles.getQuick(i);
                handle.budget = null;
                handle.bytes = 0;
                handle.pendingBytes = 0;
                handle.unallocatedBytes = 0;
            }
            handles.clear();
            batchWriterCount = 0;
            idleWriterCount = 0;
            batchByteLimit = 0;
            gatherCount = 0;
            gatherByteLimit = 0;
            gatherAheadBytes = 0;
            decodePageBytes = 0;
            decodePageUnit = 0;
            keyCacheCount = 0;
            keyCacheByteLimit = 0;
            keyCacheGrowerCount = 0;
            keyCacheGrowth = 0;
            pendingKeyCacheGrowth = 0;
            pinningRowsCount = 0;
            pinningRowsByteLimit = 0;
            pressureEpoch = 0;
            enqueueSeq = 0;
            isKeyCacheGrowthAllowed = true;
            waiters.clear();
            waiterSeqs.clear();
            wakeList.clear();
            isWaking = false;
            isWakeRequested = false;
            assert isReleased && leftWaiters == 0 : "budget reset with consumers [handles=" + leftHandles + ", waiters=" + leftWaiters + ']';
        }
    }

    @TestOnly
    public void setKeyCacheGrowthAllowed(boolean isAllowed) {
        synchronized (lock) {
            isKeyCacheGrowthAllowed = isAllowed;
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
     * Computes how many optional growth bytes (between {@code least} and {@code wanted}) {@code cache} may allocate
     * out of soft free memory while preserving fair room for other growing caches up to their even share of half the
     * limit. {@code peak} is what the growth allocates before it frees what it replaces: soft free memory must hold it,
     * and it stays reserved until {@link #finishKeyCacheGrowth}, so a growth under way never takes the memory kept for
     * the hard tier. Charges {@code keyCacheGrowth} only once the caller commits.
     */
    public long tryGrowKeyCache(Handle cache, long held, long wanted, long least, long peak) {
        synchronized (lock) {
            assert cache.kind == Kind.KEY_CACHE && cache.budget == this;
            if (!cache.hasAskedToGrow) {
                cache.hasAskedToGrow = true;
                keyCacheGrowerCount++;
            }
            if (!isKeyCacheGrowthAllowed) {
                return 0;
            }
            final long limit = tracker.getEffectiveLimit();
            if (limit == 0) {
                return 0;
            }
            final long free = softFreeBytes(limit);
            if (free < peak) {
                return 0;
            }
            final long evenShare = limit / 2 / keyCacheCount;
            final long othersHeld = (keyCacheGrowerCount - 1L) * keyCacheByteLimit + keyCacheGrowth - cache.bytes;
            final long reserved = Math.max(0, (keyCacheGrowerCount - 1L) * evenShare - othersHeld);
            final long granted = Math.min(wanted, Math.max(Math.min(evenShare - held, free), free - reserved));
            if (granted < least) {
                return 0;
            }
            assert cache.pendingBytes == 0;
            cache.pendingBytes = Math.max(granted, peak);
            pendingKeyCacheGrowth += cache.pendingBytes;
            return granted;
        }
    }

    /**
     * Unregisters {@code handle} and updates its kind's share. Returns whether releasing a key cache's growth left
     * waiters to wake outside the caller's locks.
     */
    public boolean unregister(Handle handle) {
        synchronized (lock) {
            assert handle.budget == this : "handle not registered";
            final int index = handles.indexOf(handle);
            assert index >= 0;
            handles.remove(index);
            final long limit = tracker.getEffectiveLimit();
            boolean shouldWake = false;
            switch (handle.kind) {
                case BATCH_WRITERS -> {
                    if (!handle.isWriting) {
                        idleWriterCount -= handle.writers;
                    }
                    batchWriterCount -= handle.writers;
                    handle.isWriting = false;
                    assert batchWriterCount >= 0 && idleWriterCount >= 0;
                    batchByteLimit = shareOf(limit, 8, batchWriterCount);
                }
                case GATHER -> {
                    assert gatherCount > 0 && handle.bytes == 0 : "gather released with storage ahead [bytes=" + handle.bytes + ']';
                    gatherByteLimit = shareOf(limit, 4, --gatherCount);
                }
                case DECODE_DRIVER -> {
                    assert handle.bytes == 0 : "decode driver released with pages [bytes=" + handle.bytes + ']';
                }
                case KEY_CACHE -> {
                    assert keyCacheGrowth >= handle.bytes && (!handle.hasAskedToGrow || keyCacheGrowerCount > 0);
                    if (handle.bytes > 0) {
                        keyCacheGrowth -= handle.bytes;
                        shouldWake = hasWaiters();
                    }
                    pendingKeyCacheGrowth -= handle.unallocatedBytes;
                    handle.unallocatedBytes = 0;
                    if (handle.hasAskedToGrow) {
                        keyCacheGrowerCount--;
                    }
                    keyCacheByteLimit = shareOf(limit, 8, --keyCacheCount);
                }
                case PINNING_ROWS -> pinningRowsByteLimit = shareOf(limit, 8, --pinningRowsCount);
                case SPARE -> {
                }
            }
            assert handle.pendingBytes == 0;
            handle.budget = null;
            handle.bytes = 0;
            return shouldWake;
        }
    }

    /**
     * Notifies queued {@link CapacityWaiter}s in FIFO order outside the budget lock. Concurrent wake calls coalesce
     * into another pass; waiters remain in the queue if they return {@code true}, are re-enqueued concurrently, or if
     * an earlier waiter throws.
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
        try {
            while (true) {
                final int count;
                final long passSeq;
                synchronized (lock) {
                    isWakeRequested = false;
                    count = waiters.size();
                    if (count == 0) {
                        isWaking = false;
                        return;
                    }
                    passSeq = enqueueSeq;
                    wakeList.clear();
                    wakeList.addAll(waiters);
                }
                for (int i = 0; i < count; i++) {
                    final CapacityWaiter waiter = wakeList.getQuick(i);
                    if (!waiter.onCapacityReleased()) {
                        synchronized (lock) {
                            final int index = waiters.indexOf(waiter);
                            if (index >= 0 && waiterSeqs.getQuick(index) <= passSeq) {
                                waiters.remove(index);
                                waiterSeqs.removeIndex(index);
                            }
                        }
                    }
                }
                wakeList.clear();
                synchronized (lock) {
                    if (!isWakeRequested || waiters.size() == 0) {
                        isWaking = false;
                        return;
                    }
                }
            }
        } catch (Throwable th) {
            synchronized (lock) {
                wakeList.clear();
                isWaking = false;
                isWakeRequested = false;
            }
            throw th;
        }
    }

    private static long addSaturating(long a, long b) {
        if (a <= 0 || b <= 0) {
            return a + b;
        }
        return a > Long.MAX_VALUE - b ? Long.MAX_VALUE : a + b;
    }

    private static long excessBytes(long available, long needed) {
        if (available == Long.MAX_VALUE || needed <= available) {
            return 0;
        }
        if (available < 0) {
            return needed > Long.MAX_VALUE + available ? Long.MAX_VALUE : needed - available;
        }
        return needed - available;
    }

    private static long shareOf(long limit, int divisor, int count) {
        return limit > 0 && count > 0 ? Math.max(1L, limit / divisor / count) : 0;
    }

    private void enqueueWaiter(@Nullable CapacityWaiter waiter) {
        if (waiter != null) {
            waiter.beforeWait();
            final long seq = ++enqueueSeq;
            final int index = waiters.indexOf(waiter);
            if (index < 0) {
                waiters.add(waiter);
                waiterSeqs.add(seq);
            } else {
                waiterSeqs.setQuick(index, seq);
            }
        }
    }

    private boolean fitsDecodeShare(long held, long wanted, boolean isSoleAllowed, boolean isMeasured) {
        final long others = decodePageBytes - held;
        return isSoleAllowed && others == 0
                || isMeasured && addSaturating(addSaturating(others, wanted), decodePageUnit) <= tracker.getEffectiveLimit() / 2;
    }

    private boolean hasKeyCacheGrowth() {
        return keyCacheGrowth > 0 || pendingKeyCacheGrowth > 0;
    }

    private boolean hasWaiters() {
        return waiters.size() > 0 || isWaking;
    }

    private boolean isWithinDecodeShare(long held, long wanted, boolean isSoleAllowed, boolean isMeasured) {
        if (!isSoleAllowed && (!isMeasured || addSaturating(wanted, decodePageUnit) > tracker.getEffectiveLimit() / 2)) {
            return false;
        }
        // the frames that other drivers keep give way, one driver after another
        boolean isWithin = fitsDecodeShare(held, wanted, isSoleAllowed, isMeasured);
        for (int i = 0, n = handles.size(); i < n && !isWithin; i++) {
            final Handle handle = handles.getQuick(i);
            if (handle.isReclaimable(Kind.DECODE_DRIVER)) {
                handle.reclaimable.reclaim();
                isWithin = fitsDecodeShare(held, wanted, isSoleAllowed, isMeasured);
            }
        }
        return isWithin;
    }

    private long reclaimableBytes(Kind kind) {
        long total = 0;
        for (int i = 0, n = handles.size(); i < n; i++) {
            final Handle handle = handles.getQuick(i);
            if (handle.kind == kind) {
                total = addSaturating(total, handle.reclaimableBytes());
            }
        }
        return total;
    }

    private void reclaimKind(Kind kind, long bytes) {
        for (int i = 0, n = handles.size(); i < n && excessBytes(tracker.getAvailableBytes(), bytes) > 0; i++) {
            final Handle handle = handles.getQuick(i);
            if (handle.isReclaimable(kind)) {
                handle.reclaimable.reclaim();
                MemoryTracker.publishResourceMemoryCurrentThread();
            }
        }
    }

    private boolean reclaimLocked(long bytes, boolean isHard) {
        // Flush any unpublished Resource Group TLS delta on this carrier before measuring headroom.
        MemoryTracker.publishResourceMemoryCurrentThread();
        long excess = excessBytes(tracker.getAvailableBytes(), bytes);
        for (int i = 0, n = handles.size(); i < n && excess > 0; i++) {
            final Handle handle = handles.getQuick(i);
            if (handle.isReclaimable(Kind.SPARE)) {
                handle.spareHolder.freeSpare(excess);
                MemoryTracker.publishResourceMemoryCurrentThread();
                excess = excessBytes(tracker.getAvailableBytes(), bytes);
            }
        }
        if (excess == 0) {
            return true;
        }
        reclaimKind(Kind.DECODE_DRIVER, bytes);
        if (excessBytes(tracker.getAvailableBytes(), bytes) == 0) {
            return true;
        }
        reclaimKind(Kind.KEY_CACHE, bytes);
        final boolean isFreed = excessBytes(tracker.getAvailableBytes(), bytes) == 0;
        if (!isFreed && isHard) {
            pressureEpoch++;
        }
        return isFreed;
    }

    private long reserveBytes(long limit) {
        final int idle = Math.min(idleWriterCount, batchWriterCount);
        return limit / 4 + (batchWriterCount > 0 ? limit / 4 / batchWriterCount * idle : 0);
    }

    private long softFreeBytes(long limit) {
        final long available = tracker.getAvailableBytes();
        return available == Long.MAX_VALUE ? Long.MAX_VALUE : available - reserveBytes(limit) - pendingKeyCacheGrowth;
    }

    public enum Kind {
        BATCH_WRITERS,
        GATHER,
        DECODE_DRIVER,
        KEY_CACHE,
        PINNING_ROWS,
        SPARE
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
         * Called outside the budget lock when capacity is released. Returns {@code true} if the waiter still needs
         * future capacity releases.
         */
        boolean onCapacityReleased();
    }

    /**
     * Optional memory (kept decoded frames or idle key-cache growth) that can be freed synchronously when unpinned.
     */
    public interface Reclaimable {
        long getReclaimableBytes();

        void reclaim();
    }

    /**
     * Unpinned memory kept for reuse (e.g. pooled batch buffers), freed incrementally before caches are evicted.
     */
    public interface SpareHolder {
        long freeSpare(long bytes);

        long getSpareBytes();
    }

    /**
     * Reusable consumer registration token held across query executions.
     */
    public static final class Handle {
        private final Kind kind;
        private final @Nullable Reclaimable reclaimable;
        private final @Nullable SpareHolder spareHolder;
        private volatile @Nullable QueryBudget budget;
        private volatile long bytes;
        private boolean hasAskedToGrow;
        private boolean isWriting;
        // what a growth under way keeps reserved, see tryGrowKeyCache()
        private long pendingBytes;
        // what the maps of a key cache may still allocate within its growth, see reserveKeyMemory()
        private long unallocatedBytes;
        private int writers;

        public Handle(Kind kind) {
            assert kind == Kind.BATCH_WRITERS || kind == Kind.GATHER || kind == Kind.PINNING_ROWS;
            this.kind = kind;
            this.reclaimable = null;
            this.spareHolder = null;
        }

        public Handle(Kind kind, Reclaimable reclaimable) {
            assert kind == Kind.DECODE_DRIVER || kind == Kind.KEY_CACHE;
            this.kind = kind;
            this.reclaimable = reclaimable;
            this.spareHolder = null;
        }

        public Handle(SpareHolder spareHolder) {
            this.kind = Kind.SPARE;
            this.reclaimable = null;
            this.spareHolder = spareHolder;
        }

        public @Nullable QueryBudget getBudget() {
            return budget;
        }

        public long getBytes() {
            return bytes;
        }

        public Handle withWriters(int writers) {
            assert kind == Kind.BATCH_WRITERS && budget == null;
            this.writers = writers;
            return this;
        }

        boolean isReclaimable(Kind kind) {
            return this.kind == kind && reclaimableBytes() > 0;
        }

        long reclaimableBytes() {
            return spareHolder != null ? spareHolder.getSpareBytes() : reclaimable.getReclaimableBytes();
        }
    }
}
