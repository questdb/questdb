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

import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The state that both readers of a {@link MorselScan} keep for an execution: the rows of the batches they serve, the
 * late filter, and the symbol tables of the scan with the snapshot pages that keep their dictionaries. It owns the
 * rewind of a count, see {@link #rewindFilter()}, whose late decision each reader forgets in its own way, see
 * {@link #forgetLateDecision()}.
 */
abstract class MorselReaderBase implements MorselReader, LateFilterSource {
    // the bytes a value of a column of variable size is taken to need until a window measures them
    static final int VAR_VALUE_BYTES = 48;
    protected final int batchRowCount;
    protected final RecordMetadata metadata;
    protected final ObjList<SymbolTable> symbolTables = new ObjList<>();
    // the rows of a batch in this execution, which the driver lowers when its operators make each row wide
    protected int batchRows;
    // the filter of the first predicate over the scan, whose windows the reader may read in two phases, or null
    protected @Nullable LateFilterRows lateFilter;
    // keeps the mapped file of an external read_parquet() scan alive for borrowed zero-copy batches, or null
    @Nullable BufferOwner externalPages;
    // reusable SnapshotPages instance across executions when no batch from the previous execution still pins it
    @Nullable SnapshotPages reusableSnapshotPages;
    // keeps the dictionaries of the SYMBOL columns of the table's snapshot valid for the batches, null without a table
    @Nullable SnapshotPages snapshotPages;

    MorselReaderBase(RecordMetadata metadata, int batchRowCount) {
        this.metadata = metadata;
        this.batchRowCount = batchRowCount;
        this.batchRows = batchRowCount;
    }

    @Override
    public final void closeLateFilter() {
        lateFilter = null;
        onLateFilterClosed();
    }

    @Override
    public final int getBatchRows() {
        return batchRows;
    }

    public final @Nullable BufferOwner getSnapshotPages() {
        return snapshotPages;
    }

    final @Nullable BufferOwner backingPages() {
        return snapshotPages != null ? snapshotPages : externalPages;
    }

    @Override
    public final SymbolTable getSymbolTable(int columnIndex) {
        return symbolTables.getQuiet(columnIndex);
    }

    /**
     * Forgets what a count of the rows the filter keeps left behind before the scan reads them again: what the count
     * decided about the windows the filter reads in two phases, and the rows the late filter collected, so that the read
     * decides its windows as an execution does.
     */
    @Override
    public final void rewindFilter() {
        forgetLateDecision();
        if (lateFilter != null) {
            lateFilter.reset();
        }
    }

    protected static void clearAbsentView(ColumnView view) {
        view.ofAbsent();
        view.mapIdentity(0);
    }

    /**
     * Maps {@code view} onto {@code count} row slots starting at {@code slotsAddr}: forward reads
     * index directly into the ascending native slot array owned by {@code slotsOwner}; backward
     * reads reverse the slots into {@code output.getIntList(mappingSlot)}. Returns {@code 1} when
     * this method consumes {@code mappingSlot}, else {@code 0}.
     */
    protected static int mapBackwardSlots(
            ColumnView view,
            long slotsAddr,
            int count,
            boolean isBackward,
            @Nullable BufferOwner slotsOwner,
            BatchView output,
            int mappingSlot
    ) {
        if (!isBackward) {
            view.mapIndexed(slotsAddr, slotsOwner);
            return 0;
        }
        final BatchMapping mapping = output.getIntList(mappingSlot);
        mapping.clear();
        for (int j = 0; j < count; j++) {
            mapping.add(Unsafe.getInt(slotsAddr - (long) j * Integer.BYTES));
        }
        view.mapIndexed(mapping);
        return 1;
    }

    protected final void bindColumnView(
            ColumnView view,
            int columnIndex,
            boolean isVarcharSlice,
            long dataAddr,
            long dataSize,
            long auxAddr,
            long auxSize,
            @Nullable BufferOwner dataOwner
    ) {
        final int type = metadata.getColumnType(columnIndex);
        final SymbolTable symTab = symbolTables.getQuick(columnIndex);
        view.of(ColumnView.layoutOf(type, isVarcharSlice), dataAddr, dataSize, auxAddr, auxSize, symTab);
        view.setDataOwner(dataOwner);
        view.setSymbolOwner(symTab != null ? snapshotPages : null);
    }

    protected final void buildPayloadColumns(
            IntHashSet filterColumns,
            @Nullable IntHashSet earlyColumns,
            IntHashSet outPayloadColumns
    ) {
        outPayloadColumns.clear();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (!filterColumns.contains(i) && (earlyColumns == null || earlyColumns.contains(i))) {
                outPayloadColumns.add(i);
            }
        }
    }

    protected final void clearUnreadColumns(BatchView output, @Nullable IntHashSet earlyColumns) {
        if (earlyColumns == null) {
            return;
        }
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (!earlyColumns.contains(i)) {
                clearAbsentView(output.getColumn(i));
            }
        }
    }

    /**
     * Forgets what the windows of a count told the reader about the windows the late filter reads in two phases, and
     * what the reader read for them.
     */
    protected abstract void forgetLateDecision();

    protected void onLateFilterClosed() {
    }

    /**
     * Begins an execution: batches of the plan's rows, the symbol tables of the scan, and the pages of
     * {@code snapshot}, the table's, which keep their dictionaries valid, null when the scan reads no table.
     */
    protected final void openReader(@Nullable TableReaderSnapshot snapshot) {
        openReader(snapshot, null);
    }

    /**
     * Begins an execution: batches of the plan's rows, the symbol tables of the scan, and either the pages of
     * {@code snapshot}, or {@code externalPages} for an external mapped file scan such as {@code read_parquet()}.
     */
    protected final void openReader(@Nullable TableReaderSnapshot snapshot, @Nullable BufferOwner externalPages) {
        batchRows = batchRowCount;
        if (snapshot != null) {
            if (reusableSnapshotPages != null && reusableSnapshotPages.isReusable()) {
                reusableSnapshotPages.reuse(snapshot);
                snapshotPages = reusableSnapshotPages;
            } else {
                snapshotPages = reusableSnapshotPages = new SnapshotPages(snapshot);
            }
            this.externalPages = null;
        } else {
            snapshotPages = null;
            if (externalPages != null) {
                externalPages.retain();
            }
            this.externalPages = externalPages;
        }
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            symbolTables.add(ColumnType.isSymbol(metadata.getColumnType(i)) ? newSymbolTable(i) : null);
        }
    }

    /**
     * Ends an execution: frees the symbol tables and lets go of the snapshot pages, which batches that still read them
     * keep.
     */
    protected final @Nullable Throwable releaseReader(@Nullable Throwable failure) {
        failure = Misc.freeObjListIfCloseableBestEffort(failure, symbolTables);
        symbolTables.clear();
        if (snapshotPages != null) {
            failure = snapshotPages.release(failure);
            snapshotPages = null;
        }
        if (externalPages != null) {
            failure = externalPages.release(failure);
            externalPages = null;
        }
        return failure;
    }
}
