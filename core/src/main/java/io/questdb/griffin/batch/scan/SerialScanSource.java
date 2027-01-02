/*******************************************************************************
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
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.griffin.batch.SegmentDelivery;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Reads the morsels of a table scan in scan order on its consumer's thread, as the one driver of a segment reads them,
 * for a consumer that reads a scan without a segment: it claims each morsel, opens it, serves its batches and ends its
 * frame. It decodes a Parquet frame in windows within a share of the query's memory, and under a memory limit reserves
 * the decompressed pages of each window in the query's budget as the head of a delivery does, which always may, see
 * {@link QueryBudget#reserveDecodePages}. The scan is its owner's, which opens it before the source opens and releases
 * it after the source released: the frames of a live view's base, see {@code LiveViewRead}. When the scan gives its rows
 * ordinal ids, see {@link TableScan.RowIds#ORDINAL}, the source numbers the rows it serves itself, in scan order after
 * the rows the scan skipped, as a claim from the end of a frame tells its reader no ordinal.
 */
public final class SerialScanSource implements BatchSource {
    // the decompressed pages the source holds reserved for the window it decodes
    private final QueryBudget.Handle pages = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER, this);
    private final MorselReader reader;
    private final TableScan scan;
    private int batchRows = BatchRuntime.BATCH_ROW_COUNT;
    // the budget of the limit the source reserves its pages under, or null
    private @Nullable QueryBudget budget;
    private boolean isMorselOpen;
    private boolean isOrdinal;
    // the ordinal of the next row the source serves, -1 before it claimed a morsel of the open scan
    private long ordinal;

    public SerialScanSource(CairoConfiguration configuration, TableScan scan) {
        this.scan = scan;
        this.reader = scan.newReader(configuration, BatchRuntime.BATCH_ROW_COUNT, null, true);
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(release(null), reader));
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return reader.getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return scan.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public long preDynamicFilterReportedSize() {
        return scan.preDynamicFilterReportedSize();
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return reader.newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        while (true) {
            if (isMorselOpen) {
                admitWindow();
            } else {
                if (!reader.claimNext(0, TableScan.MORSEL_ROW_LIMIT)) {
                    reader.releaseSpareMemory();
                    return null;
                }
                if (isOrdinal && ordinal < 0) {
                    ordinal = scan.claimedScanRows() - reader.claimedRows();
                }
                admitWindow();
                reader.openMorsel(0);
                isMorselOpen = true;
            }
            final BatchView batch = reader.next();
            if (batch != null) {
                if (isOrdinal) {
                    batch.setRowIds(ordinal, -1).mapIdentity(0);
                    ordinal += batch.getRowCount();
                }
                if (pages.getBytes() > 0 && budget != null
                        && (budget.hasDecodePageWaiters() || budget.hasOtherDecodeDrivers(this))) {
                    reader.forgetPages();
                    reader.freeWarmStorages();
                    releasePages();
                }
                return batch;
            }
            // the consumer is done with the batches of the morsel, see BatchSource#next
            if (reader.isHeld()) {
                reader.finishFrame();
            }
            reader.forgetPages();
            releasePages();
            isMorselOpen = false;
        }
    }

    @Override
    public MorselScan getMorselScan() {
        return scan;
    }

    @Override
    public void beginOpen(BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        reader.beginOpen(batchOpen);
        reader.setBatchRows(batchRows);
        final MemoryTracker executionTracker = executionContext.getMemoryTracker();
        reader.setWindowByteLimit(SegmentDelivery.Headless.decodeWindowBytes(executionTracker, 1));
        if (executionTracker != null && executionTracker.hasLimit()) {
            budget = executionTracker.getBudget();
            budget.register(pages);
        }
        isOrdinal = scan.rowIds() == TableScan.RowIds.ORDINAL;
        ordinal = -1;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        isMorselOpen = false;
        try {
            reader.forgetPages();
            releasePages();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        } finally {
            if (budget != null) {
                final QueryBudget released = budget;
                budget = null;
                try {
                    final long remaining = pages.getBytes();
                    if (remaining > 0 && released.releaseDecodePages(pages, remaining)) {
                        released.wakeCapacityWaiters();
                    }
                    released.unregister(pages);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        return reader.release(failure);
    }

    @Override
    public void stop() {
        reader.forgetPages();
        reader.freeWarmStorages();
        releasePages();
    }

    /**
     * The rows of the scan the source read in this open, counting the rows the scan skipped: those up to the last row it
     * served, or those the scan claimed or skipped when it served none. Call it for a scan of ordinal ids.
     */
    public long readRows() {
        assert isOrdinal;
        return ordinal >= 0 ? ordinal : scan.claimedScanRows();
    }

    /**
     * Serves batches of at most {@code rows} rows, at most a batch, from the next open on.
     */
    public void setBatchRows(int rows) {
        assert rows > 0 && rows <= BatchRuntime.BATCH_ROW_COUNT;
        batchRows = rows;
    }

    /**
     * Reserves the pages of the window the next read of the morsel decodes, letting go of the reservation of fewer.
     */
    private void admitWindow() {
        if (budget == null) {
            return;
        }
        final int rows = reader.pendingWindowRows();
        if (rows == 0) {
            return;
        }
        final long wanted = reader.pendingPageBytes(rows);
        final long held = pages.getBytes();
        if (wanted > held) {
            final boolean isAdmitted = budget.reserveDecodePages(pages, wanted, true, true, true, null);
            assert isAdmitted : "the head of a delivery always reserves its pages";
        } else if (wanted < held && budget.releaseDecodePages(pages, held - wanted)) {
            budget.wakeCapacityWaiters();
        }
    }

    private void releasePages() {
        if (budget != null && budget.releaseDecodePages(pages, pages.getBytes())) {
            budget.wakeCapacityWaiters();
        }
    }
}
