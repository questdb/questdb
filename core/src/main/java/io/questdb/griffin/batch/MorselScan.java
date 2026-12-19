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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a table that the drivers of a segment claim as morsels, in scan order, each through the
 * {@link MorselReader} the scan made for it. Claims are serialized by the caller.
 */
interface MorselScan extends QuietCloseable {

    /**
     * The rows of the scan, counted without reading them, or -1. Call it before the first claim.
     */
    long calculateSize();

    /**
     * The scan of page frames whose frames a consumer of frames reads, valid while the scan is open: the page frames
     * that touch(), the Parquet export and COPY read, and the frames that the stages over a segment read through its
     * table scan, see {@link ReadPathPolicy.Reason#SCAN_FRAMES}, or that a join reads. Null for a scan without frames,
     * which reads the column files with explicit reads into storage of its own, see {@link IoTableScan}.
     */
    @Nullable TableScan getFrameScan();

    /**
     * Whether each native page of a table that the scan delivers stays mapped, at its address, until the scan is
     * released, so that a consumer can keep a reference to it rather than a copy, see
     * {@link BatchSource#retainsNativePages()}: false for a scan that reuses the storage it reads into.
     */
    boolean hasMappedPages();

    boolean isIndexed();

    boolean isUpdate();

    /**
     * Whether the scan reads the rows of the table through its index in this execution.
     */
    boolean isUsingIndex();

    /**
     * Serves rows {@code [lo, hi)} of the scan, counted in scan order, until the next {@link #open}. Call it before the
     * first claim.
     */
    void limitRows(long lo, long hi);

    /**
     * The reader of one driver, which claims the morsels of this scan. Owns {@code predicate}, the candidate predicate of
     * a latest read, or null.
     */
    MorselReader newReader(CairoConfiguration configuration, int batchRowCount, @Nullable BatchLatestPredicate predicate);

    void open(SqlExecutionContext executionContext) throws SqlException;

    /**
     * Whether a cursor over the snapshot from the other end now serves the claims, see {@link DriverSegment#openTail}.
     */
    boolean openTail(SqlExecutionContext context) throws SqlException;

    void release();

    /**
     * The rows of the scan when its snapshot tells them without counting, or -1.
     */
    long reportedSize();

    void rewind();

    /**
     * How a consumer retains the rows of the scan: it keeps their locators, and the scan publishes their columns when the
     * consumer emits them, see {@link RowRetention}. Null for a scan whose rows no consumer retains so: a scan of
     * explicit reads, the rows of an UPDATE and a read whose index covers the columns.
     */
    @Nullable RowRetention rowRetention();

    boolean supportsFilteredRewind();

    /**
     * Whether the scan opens in a step that can wait for WAL progress, see {@link BatchOpen#await}.
     */
    boolean waitsAtOpen();
}
