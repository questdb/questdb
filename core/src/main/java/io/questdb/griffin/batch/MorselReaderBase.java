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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The state that both readers of a {@link MorselScan} keep for an execution: the rows of the batches they serve, the
 * rows they served since their driver last sized its batches, the late filter, and the symbol tables of the scan with
 * the snapshot pages that keep their dictionaries. It owns the rewind of a count, see {@link #rewindFilter()}, whose
 * late decision each reader forgets in its own way, see {@link #forgetLateDecision()}.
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
    // the rows the reader served since its driver last sized its batches
    protected long servedRows;
    // keeps the dictionaries of the SYMBOL columns of the table's snapshot valid for the batches, null without a table
    protected @Nullable SnapshotPages snapshotPages;

    MorselReaderBase(RecordMetadata metadata, int batchRowCount) {
        this.metadata = metadata;
        this.batchRowCount = batchRowCount;
        this.batchRows = batchRowCount;
    }

    @Override
    public final void closeLateFilter() {
        lateFilter = null;
    }

    @Override
    public final int getBatchRows() {
        return batchRows;
    }

    @Override
    public final SymbolTable getSymbolTable(int columnIndex) {
        return symbolTables.getQuick(columnIndex);
    }

    /**
     * Forgets what a count of the rows the filter keeps left behind before the scan reads them again: the rows the
     * reader served, which sized no batch, what the count decided about the windows the filter reads in two phases, and
     * the rows the late filter collected, so that the read decides its windows as an execution does and sizes its
     * batches from its own rows.
     */
    @Override
    public final void rewindFilter() {
        servedRows = 0;
        forgetLateDecision();
        if (lateFilter != null) {
            lateFilter.reset();
        }
    }

    @Override
    public final long takeServedRows() {
        final long rows = servedRows;
        servedRows = 0;
        return rows;
    }

    /**
     * Forgets what the windows of a count told the reader about the windows the late filter reads in two phases, and
     * what the reader read for them.
     */
    protected abstract void forgetLateDecision();

    /**
     * Begins an execution: batches of the plan's rows, none served, the symbol tables of the scan, and the pages of
     * {@code snapshot}, the table's, which keep their dictionaries valid, null when the scan reads no table.
     */
    protected final void openReader(@Nullable TableReaderSnapshot snapshot) {
        batchRows = batchRowCount;
        servedRows = 0;
        snapshotPages = snapshot != null ? new SnapshotPages(snapshot) : null;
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
        return failure;
    }
}
