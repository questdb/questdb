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

/**
 * OSS {@link MemoryTracker} implementation: one tracker per workload
 * invocation, pooled across acquisitions. The native {@code {used, limit}}
 * block is allocated once on construction and reused across pool returns;
 * {@code acquire()} resets {@code used = 0} and writes the workload-appropriate
 * limit to the existing block. Native alloc/free only happens on a cold-path
 * pool miss or when the owning provider is closed at engine shutdown.
 */
public final class PerQueryMemoryTracker extends MemoryTracker {

    private final PerQueryMemoryTrackerProvider provider;
    private boolean isOwnerReleased;
    private long queryId;
    // the owner's reference, until close(), and those tryRetain() acquired
    private int references;
    private MemoryTrackerWorkload workload;

    PerQueryMemoryTracker(PerQueryMemoryTrackerProvider provider) {
        this.provider = provider;
    }

    /**
     * Releases the owner's reference. A second close is a no-op, as it has always been.
     */
    @Override
    public synchronized void close() {
        if (!isOwnerReleased) {
            isOwnerReleased = true;
            release();
        }
    }

    @Override
    public long getQueryId() {
        return queryId;
    }

    @Override
    public MemoryTrackerWorkload getWorkload() {
        return workload;
    }

    @Override
    public synchronized void releaseRetained() {
        if (references <= (isOwnerReleased ? 0 : 1)) {
            throw new IllegalStateException("memory tracker has no retained reference");
        }
        release();
    }

    @Override
    public synchronized boolean tryRetain() {
        if (references == 0) {
            return false;
        }
        references = Math.incrementExact(references);
        return true;
    }

    /**
     * Called by the provider when the pooled tracker is finally disposed
     * (engine shutdown or pool clear).
     */
    void destroy() {
        destroyNativeBlock();
    }

    /**
     * Initializes the tracker for a new workload invocation: resets the
     * native counter to {@code 0} and stores the workload-appropriate limit.
     */
    synchronized void init(long queryId, MemoryTrackerWorkload workload, long limit) {
        isOwnerReleased = false;
        references = 1;
        // Backstop the covered-decode reconcile in case a prior owner bypassed close()
        // (e.g. an error path that abandoned the tracker). Idempotent after close().
        reconcileCovered();
        // A pooled tracker must come back clean: a non-zero used means a prior query released it
        // with a native allocation still bound, so that charge would misattribute to the next
        // query that recycles this block. Guard the invariant at the recycle boundary.
        // A negative one means that a query released more than it had charged.
        assert getBalance() == 0 : "tracker recycled with used=" + getBalance();
        this.queryId = queryId;
        this.workload = workload;
        Unsafe.putLongVolatile(nativeAddress() + Unsafe.MEMORY_TRACKER_USED_OFFSET, 0L);
        Unsafe.putLongVolatile(nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, limit);
    }

    private void release() {
        if (--references != 0) {
            return;
        }
        // Drop any outstanding covered-index decode charge before the block returns
        // to the pool, so it recycles with used == 0. The covered buffers themselves
        // are freed later on global-only accounting by a subsequent query.
        reconcileCovered();
        try {
            // every batch consumer of the query unregistered as its execution released, so the next query starts over
            getBudget().reset();
        } finally {
            provider.release(this);
        }
    }
}
