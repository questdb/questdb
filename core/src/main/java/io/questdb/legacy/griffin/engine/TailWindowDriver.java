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

package io.questdb.legacy.griffin.engine;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.legacy.cairo.sql.TailWindowCursor;
import io.questdb.legacy.cairo.sql.TailWindowSource;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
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
    // Maximum need (rows) whose native buffers are retained across executions
    // (~24.6 KiB total: 8 KiB keptRowIds + 16 KiB frameRing). Larger buffers are
    // freed on completion so SelectCache entries and one-off large negative LIMIT
    // binds do not pin 240 KiB - 24 MiB per cached factory.
    private static final long RETAIN_MAX_ROWS = 1_024;
    private static final long RETAIN_MAX_RING_LONGS = (RETAIN_MAX_ROWS + 1L) << 1;

    // Per-frame circular buffer storing pairs of (masterRowId, emittedJoinCount).
    // Capacity is 2 * (need + 1) so inserting the (remaining + 1)-th entry never
    // overwrites ringHead before eviction runs.
    private final DirectLongList frameRing;
    // Contributing master row IDs written right-to-left in natural scan order.
    private final DirectLongList keptRowIds;
    private final int maxNegativeLimit;
    private final TailWindowSource source;
    private TailWindowCursor anchorCursor;
    private long need;

    TailWindowDriver(@NotNull TailWindowSource source, int maxNegativeLimit) {
        this.source = source;
        this.maxNegativeLimit = maxNegativeLimit;
        this.keptRowIds = new DirectLongList(0, MemoryTag.NATIVE_OFFLOAD, true);
        this.frameRing = new DirectLongList(0, MemoryTag.NATIVE_OFFLOAD, true);
    }

    @Override
    public void close() {
        reset();
        Throwable failure = Misc.freeBestEffort(null, keptRowIds);
        failure = Misc.freeBestEffort(failure, frameRing);
        CairoException.rethrowCleanupFailure(failure);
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
        final long need = this.need;
        assert anchorCursor != null;
        assert need > 0 && need <= maxNegativeLimit;

        final long ringCap = need + 1;
        long keptWritePos = need;
        long totalCollected = 0;
        boolean buffersPrepared = false;

        if (!base.isKnownEmpty()) {
            while (totalCollected < need && anchorCursor.advanceBackwardFrame()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                base.toTop();
                if (!base.hasNext()) {
                    anchorCursor.onFrameCollected(0);
                    if (!anchorCursor.wasCurrentFrameRead()) {
                        // An operator above (such as an INNER hash join with an empty build
                        // side) short-circuited without reading any master row in this
                        // non-empty frame, so no earlier frame can produce rows either.
                        break;
                    }
                    continue;
                }
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (!buffersPrepared) {
                    prepareBuffers(need);
                    buffersPrepared = true;
                }

                final long remaining = need - totalCollected;
                long ringHead = 0;
                long ringSize = 0;
                long ringEmittedSum = 0;
                long frameJoinedTotal = 1;
                long curRowId = anchorCursor.getCurrentRowId();
                long curCount = 1;

                while (base.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    frameJoinedTotal++;
                    final long rowId = anchorCursor.getCurrentRowId();
                    if (rowId == curRowId) {
                        curCount++;
                    } else {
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
                        curRowId = rowId;
                        curCount = 1;
                    }
                }

                final long tailSlot = (ringHead + ringSize) % ringCap;
                frameRing.set(tailSlot << 1, curRowId);
                frameRing.set((tailSlot << 1) + 1, curCount);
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

                anchorCursor.onFrameCollected(frameJoinedTotal);

                for (long i = ringSize - 1; i >= 0; i--) {
                    final long keepSlot = (ringHead + i) % ringCap;
                    keptRowIds.set(--keptWritePos, frameRing.get(keepSlot << 1));
                }
                totalCollected += ringEmittedSum;
            }
        }

        // Phase 2 replay never touches frameRing; release oversized ring backing
        // before streaming starts.
        if (frameRing.getCapacity() > RETAIN_MAX_RING_LONGS) {
            frameRing.close();
        }
        anchorCursor.enterReplayMode(keptRowIds, keptWritePos, need);
        return totalCollected;
    }

    void reset() {
        anchorCursor = null;
        need = 0;
        if (keptRowIds.getCapacity() > RETAIN_MAX_ROWS) {
            keptRowIds.close();
        }
        if (frameRing.getCapacity() > RETAIN_MAX_RING_LONGS) {
            frameRing.close();
        }
    }

    boolean shouldUseTailWindow(long lo, long hi) {
        return lo < 0
                && lo != Numbers.LONG_NULL
                && hi <= 0
                && lo < hi
                && -lo <= maxNegativeLimit;
    }

    /**
     * Ensures native buffers can hold {@code need} row IDs on the global
     * {@link MemoryTag#NATIVE_OFFLOAD} counter. Called lazily on the first
     * matching row in {@link #discoverTail}, retaining buffers up to
     * {@link #RETAIN_MAX_ROWS} across executions and releasing larger ones via
     * {@link DirectLongList#close()} on completion.
     */
    private void prepareBuffers(long need) {
        assert need > 0 && need <= maxNegativeLimit;
        try {
            if (keptRowIds.getCapacity() < need) {
                keptRowIds.setCapacity(need);
            }
            final long ringCapacity = (need + 1) << 1;
            if (frameRing.getCapacity() < ringCapacity) {
                frameRing.setCapacity(ringCapacity);
            }
        } catch (Throwable th) {
            // Release any partial allocation immediately under RSS OOM.
            keptRowIds.close();
            frameRing.close();
            throw th;
        }
    }
}
