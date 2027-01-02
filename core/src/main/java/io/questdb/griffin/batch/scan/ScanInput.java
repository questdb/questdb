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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The scan of a table that the drivers of a segment read, each through a reader of its own that claims the scan's
 * morsels, see {@link MorselScan#newReader}. The input owns the scan.
 */
public final class ScanInput implements SegmentInput {
    // the morsels of a scan that an index narrows: how many rows it has left is not known
    private static final int INDEXED_MORSEL_COUNT = 128;
    private final int batchRowCount;
    private final CairoConfiguration configuration;
    private final boolean hasFixedMorsels;
    private final BatchOpen.Step openScan = this::openScan;
    private final @Nullable ObjList<BatchLatestPredicate> predicates;
    private final MorselScan scan;

    /**
     * Every row of the batches of {@code scan}.
     */
    public ScanInput(CairoConfiguration configuration, MorselScan scan) {
        this(configuration, scan, null, BatchRuntime.BATCH_ROW_COUNT, false);
    }

    /**
     * {@code predicates}: the candidate predicate of a latest read for each driver, which the driver's reader owns, or
     * null. {@code hasFixedMorsels}: the morsels do not depend on the drivers, see {@link PhysicalSegmentInput#fixMorsels}.
     */
    public ScanInput(CairoConfiguration configuration, MorselScan scan, @Nullable ObjList<BatchLatestPredicate> predicates, int batchRowCount,
                     boolean hasFixedMorsels) {
        this.configuration = configuration;
        this.scan = scan;
        this.predicates = predicates;
        this.batchRowCount = batchRowCount;
        this.hasFixedMorsels = hasFixedMorsels;
        if (hasFixedMorsels && scan instanceof TableScan tableScan) {
            tableScan.setHasFixedMorsels();
        }
    }

    @Override
    public boolean applyRuntimeFilters() {
        return scan.applyRuntimeFilters();
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        if (scan.waitsAtOpen()) {
            open.await(openScan);
        } else {
            scan.open(open.getExecutionContext());
        }
    }

    @Override
    public boolean hasRuntimeFilters() {
        return scan.hasRuntimeFilters();
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(io.questdb.std.ObjList<RuntimeFilter> candidates) {
        return scan.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public long preDynamicFilterReportedSize() {
        return scan.preDynamicFilterReportedSize();
    }

    private void openScan(BatchOpen resumed) throws SqlException {
        scan.open(resumed.getExecutionContext());
    }

    @Override
    public long calculateSize() {
        return scan.calculateSize();
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeObjListBestEffort(null, predicates), scan));
    }

    @Override
    public long getMaxTimestamp() {
        return scan.getMaxTimestamp();
    }

    @Override
    public long getMinTimestamp() {
        return scan.getMinTimestamp();
    }

    @Override
    public MorselScan getScan() {
        return scan;
    }

    @Override
    public boolean isSelfContained() {
        return true;
    }

    @Override
    public int morselCount(int morselRowLimit) {
        final int scanMorsels = scan.morselCount(morselRowLimit);
        return scanMorsels >= 0 ? scanMorsels : SegmentInput.super.morselCount(morselRowLimit);
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        if (predicates == null) {
            return scan.newReader(configuration, batchRowCount, null, driver == 0);
        }
        final DriverSource reader = scan.newReader(configuration, batchRowCount, predicates.getQuick(driver), driver == 0);
        // the reader owns its predicate from here on
        predicates.setQuick(driver, null);
        return reader;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        try {
            scan.release();
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    @Override
    public long reportedSize() {
        return scan.reportedSize();
    }

    @Override
    public @Nullable RowRetention rowRetention() {
        return scan.rowRetention();
    }

    @Override
    public long rowBound() {
        return scan.rowBound();
    }

    @Override
    public void stop() {
    }

    /**
     * A driver that is alone takes all rows of a frame that explicit reads bring, as two neighbours both read the block at
     * their border, unless the morsels are fixed: a sum that rounds is to have the same digits. Multi-driver explicit reads
     * keep {@code morselRows} for the same reason; mapped scans cut small tables finer for {@code driverCount} drivers up to
     * {@code morselRows}, see {@link SegmentInput#morselRows}.
     */
    @Override
    public int sizeMorsels(int morselRows, int driverCount) {
        return sizeMorsels(morselRows, driverCount, 1);
    }

    @Override
    public int sizeMorsels(int morselRows, int driverCount, int workFactor) {
        if (scan.isIndexed()) {
            final long rows = hasFixedMorsels || !scan.hasMappedPages() ? -1 : scan.estimateRows();
            if (rows < 0) {
                return morselRows;
            }
            if (workFactor > 1) {
                return SegmentInput.morselRows(rows, morselRows, driverCount, false, workFactor);
            }
            return BatchRuntime.toBatches(rows / INDEXED_MORSEL_COUNT, Math.min(MIN_MORSEL_ROWS, morselRows), morselRows);
        }
        if (!hasFixedMorsels && !scan.hasMappedPages()) {
            if (driverCount <= 1) {
                return Integer.MAX_VALUE;
            }
            if (workFactor > 1) {
                return SegmentInput.morselRows(scan.estimateRows(), morselRows, driverCount, false, workFactor);
            }
            return morselRows;
        }
        final long rows = hasFixedMorsels && scan.hasIntervals() ? -1 : scan.estimateRows();
        return SegmentInput.morselRows(rows, morselRows, driverCount, hasFixedMorsels, workFactor);
    }

    /**
     * The drivers read few rows ahead of each other where their reads wait for a device, so they share those.
     */
    @Override
    public long workBound() {
        return scan.workBound();
    }
}
