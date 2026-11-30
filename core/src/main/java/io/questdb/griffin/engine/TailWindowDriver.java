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

package io.questdb.griffin.engine;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TailWindowCursor;
import io.questdb.cairo.sql.TailWindowSource;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Coordinates the two-phase tail-window scan for a {@link LimitRecordCursorFactory}
 * over a join or post-join filter pipeline.
 * <p>
 * Phase 1 ({@link #discoverTail}) steps the anchor scan backwards one page frame
 * at a time, runs the unmodified join/filter pipeline forward within each frame,
 * and records at most {@code need = -lo} contributing master row IDs into
 * {@code keptRowIds}. A per-frame ring buffer of capacity {@code need + 1}
 * retains only the tail contributing master rows of the current frame, so native
 * memory stays strictly {@code O(need)} even when a single frame emits millions
 * of joined rows.
 * <p>
 * Phase 2 switches the anchor cursor to replay mode over {@code keptRowIds} and
 * returns the exact joined row count so {@code LimitRecordCursor} resolves
 * {@code baseRowsToSkip} (trimming any surplus on the earliest kept master row)
 * and {@code baseRowsToTake} via its standard negative-limit bounds logic.
 */
final class TailWindowDriver implements QuietCloseable {
    private final int maxNegativeLimit;
    private final TailWindowSource source;
    private TailWindowCursor anchorCursor;
    // Per-frame circular buffer storing pairs of (masterRowId, emittedJoinCount).
    // Capacity is 2 * (need + 1) so inserting the (remaining + 1)-th entry never
    // overwrites ringHead before eviction runs.
    private DirectLongList frameRing;
    // Contributing master row IDs written right-to-left in natural scan order.
    private DirectLongList keptRowIds;
    private long need;

    TailWindowDriver(@NotNull TailWindowSource source, int maxNegativeLimit) {
        this.source = source;
        this.maxNegativeLimit = maxNegativeLimit;
    }

    @Override
    public void close() {
        releaseBuffers();
    }

    void armSource(long need) {
        this.need = need;
        source.armTailWindow(need);
    }

    @Nullable
    TailWindowCursor consumeOpenedAnchor() {
        anchorCursor = source.consumeOpenedTailWindowCursor();
        return anchorCursor;
    }

    void disarmSource() {
        source.disarmTailWindow();
    }

    /**
     * Runs discovery (phase 1) across backward frames until at least {@code need}
     * joined output rows are covered or the scan exhausts all frames, then
     * switches {@code anchorCursor} into replay mode (phase 2).
     *
     * @param base           root join/filter cursor above the anchor
     * @param circuitBreaker circuit breaker polled across frames and rows
     * @return exact number of joined output rows that phase 2 will emit
     */
    long discoverTail(RecordCursor base, SqlExecutionCircuitBreaker circuitBreaker) {
        assert anchorCursor != null;
        assert keptRowIds != null;
        assert frameRing != null;

        final long need = this.need;
        final long ringCap = need + 1;
        long keptWritePos = need;
        long totalCollected = 0;

        if (!base.isKnownEmpty()) {
            while (totalCollected < need && anchorCursor.advanceBackwardFrame()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                base.toTop();

                final long remaining = need - totalCollected;
                long ringHead = 0;
                long ringSize = 0;
                long ringEmittedSum = 0;
                long frameJoinedTotal = 0;
                long curRowId = -1;
                long curCount = 0;

                while (base.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    frameJoinedTotal++;
                    final long rowId = anchorCursor.getCurrentRowId();
                    if (rowId == curRowId) {
                        curCount++;
                    } else {
                        if (curCount > 0) {
                            final long slot = (ringHead + ringSize) % ringCap;
                            frameRing.set(slot << 1, curRowId);
                            frameRing.set((slot << 1) + 1, curCount);
                            ringSize++;
                            ringEmittedSum += curCount;
                            while (ringSize > 1) {
                                final long headCount = frameRing.get((ringHead << 1) + 1);
                                if (ringEmittedSum - headCount >= remaining) {
                                    ringEmittedSum -= headCount;
                                    ringHead = (ringHead + 1) % ringCap;
                                    ringSize--;
                                } else {
                                    break;
                                }
                            }
                        }
                        curRowId = rowId;
                        curCount = 1;
                    }
                }

                if (curCount > 0) {
                    final long slot = (ringHead + ringSize) % ringCap;
                    frameRing.set(slot << 1, curRowId);
                    frameRing.set((slot << 1) + 1, curCount);
                    ringSize++;
                    ringEmittedSum += curCount;
                    while (ringSize > 1) {
                        final long headCount = frameRing.get((ringHead << 1) + 1);
                        if (ringEmittedSum - headCount >= remaining) {
                            ringEmittedSum -= headCount;
                            ringHead = (ringHead + 1) % ringCap;
                            ringSize--;
                        } else {
                            break;
                        }
                    }
                }

                anchorCursor.onFrameCollected(frameJoinedTotal);

                if (ringSize > 0) {
                    for (long i = ringSize - 1; i >= 0; i--) {
                        final long slot = (ringHead + i) % ringCap;
                        keptRowIds.set(--keptWritePos, frameRing.get(slot << 1));
                    }
                    totalCollected += ringEmittedSum;
                } else if (!anchorCursor.wasCurrentFrameRead()) {
                    // An operator above (such as an INNER hash join with an empty build
                    // side) short-circuited without reading any master row in this
                    // non-empty frame, so no earlier frame can produce rows either.
                    break;
                }
            }
        }

        anchorCursor.enterReplayMode(keptRowIds, keptWritePos, need);
        return totalCollected;
    }

    /**
     * Allocates native buffers for {@code need} row IDs charged to
     * {@code memoryTracker}. Must run before opening the base cursor so an OOM
     * throws cleanly without leaving child cursors open.
     */
    void prepareBuffers(long need, @Nullable MemoryTracker memoryTracker) {
        releaseBuffers();
        final DirectLongList kept = new DirectLongList(0, MemoryTag.NATIVE_OFFLOAD, true);
        final DirectLongList ring = new DirectLongList(0, MemoryTag.NATIVE_OFFLOAD, true);
        try {
            kept.setMemoryTracker(memoryTracker);
            kept.setCapacity(need);
            ring.setMemoryTracker(memoryTracker);
            ring.setCapacity((need + 1) << 1);
        } catch (Throwable th) {
            Misc.free(kept, th);
            Misc.free(ring, th);
            throw th;
        }
        this.keptRowIds = kept;
        this.frameRing = ring;
    }

    void releaseBuffers() {
        anchorCursor = null;
        final DirectLongList kept = this.keptRowIds;
        this.keptRowIds = null;
        final DirectLongList ring = this.frameRing;
        this.frameRing = null;
        Throwable failure = Misc.freeBestEffort(null, kept);
        failure = Misc.freeBestEffort(failure, ring);
        CairoException.rethrowCleanupFailure(failure);
    }

    boolean shouldUseTailWindow(long lo, long hi) {
        return lo < 0
                && lo != Numbers.LONG_NULL
                && hi <= 0
                && lo < hi
                && -lo <= maxNegativeLimit;
    }
}
