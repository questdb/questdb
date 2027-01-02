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

package io.questdb.griffin.batch.scan;

import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.MemoryTracker;
import org.jetbrains.annotations.Nullable;

/**
 * The scan whose rows a consumer reads in order, as the stages between them pass the rows on: a LIMIT reads the tail
 * of the scan first, counts the rows before it skips to the tail, or has the scan serve only the rows it takes.
 * {@link io.questdb.griffin.batch.DriverSegment} implements it for its scan. A source whose rows are the rows of a scan in order passes the
 * scan's access on, which then counts nothing, see {@link io.questdb.griffin.batch.BatchSource#scanAccess()}, and a pipeline passes the access
 * of its source on to a stage through the stages before it, see {@link io.questdb.griffin.batch.BatchPipeline}. A stage asks for the access of
 * its input as it opens, see {@link io.questdb.griffin.batch.BatchOpen#getInputScanAccess()}.
 */
public interface ScanAccess {
    /**
     * The rows the consumer reads when the scan's snapshot tells them without counting, see
     * {@link io.questdb.griffin.batch.BatchSource#calculateSize()}, or -1. Call it after the open and before the first read.
     */
    long calculateSize();

    /**
     * Whether {@link #countRows()} counts: a second read of the rows reads them again, and nothing a read evaluates
     * can be observed.
     */
    boolean canCount();

    /**
     * Counts the rows the consumer reads by reading them once, after which their next read starts from the first:
     * the read goes through the segment's delivery, as every read does. A task wait suspends the count, and the next
     * call goes on from the same row. Call it only when {@link #canCount()}, before the first read.
     */
    long countRows();

    /**
     * The tail ordinal of the morsel of the last batch the consumer read, after {@link #openTail}.
     */
    int deliveredOrdinal();

    /**
     * Whether {@link #limitRows(long, long)} can skip and bound rows at the scan itself.
     * Scans with Delta partitions return false so {@code BatchLimit} applies exact bounds
     * over materialized rows.
     */
    default boolean canLimitRows() {
        return true;
    }

    /**
     * Whether {@link #limitRows(long, long)} emits at most {@code hi - lo} rows. Returning {@code false}
     * means the input skips exactly {@code lo} leading rows and bounds the scan window tightly, while
     * {@code BatchLimit} still stops as soon as {@code hi - lo} rows have been emitted (for example when
     * trailing timestamp ties share the upper boundary of an ordered merge).
     */
    default boolean isExactRowLimit() {
        return true;
    }

    /**
     * The underlying mapped table scan when every stage before this access keeps every row, or null.
     */
    default @Nullable TableScan frameScan() {
        return null;
    }

    /**
     * Reads exact column statistics across all Parquet row groups directly from metadata when every
     * stage before this access keeps every row without computing expressions, or returns false so the
     * caller falls back to batch execution.
     */
    default boolean tryReadParquetColumnStats(
            ParquetStatsRequest request,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        final TableScan scan = frameScan();
        return scan != null && scan.tryReadParquetColumnStats(request, circuitBreaker, tracker);
    }

    /**
     * Reads exact row count and designated-timestamp endpoints directly from the underlying scan when every
     * stage before this access keeps every row, without scanning interior rows.
     */
    default boolean tryReadTimestampEndpoints(
            long[] out,
            TableScan.ParquetSliceScratch sliceScratch,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        final TableScan scan = frameScan();
        return scan != null && scan.tryReadTimestampEndpoints(out, sliceScratch, circuitBreaker, tracker);
    }

    /**
     * Serves rows {@code [lo, hi)} of the scan until the next open, see {@link MorselScan#limitRows}. Call it before the
     * first read, only when every row of the scan reaches the consumer.
     */
    void limitRows(long lo, long hi);

    /**
     * Whether the scan now serves its morsels from its tail, each read forward, see {@link MorselScan#openTail}: false
     * when it cannot, or when the stages before the consumer read rows only in their order. Call it before the first read.
     */
    boolean openTail(SqlExecutionContext context) throws SqlException;

    /**
     * Starts the rows over from the first once a read has read them, see {@link #countRows()}. Call it only when
     * {@link #canCount()}.
     */
    void rewind();

    /**
     * Claims no morsel after the one of tail ordinal {@code ordinal}, after {@link #openTail}: the consumer holds the
     * rows it reads.
     */
    void stopAfter(int ordinal);
}
