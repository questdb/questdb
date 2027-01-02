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
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.EmittedBatches;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Reads the columns that the operators before it left out, see {@link LateColumns}, by the locators in the last column of
 * its input, and passes the others on. Its batches take their share of the memory of the query, see
 * {@link EmittedBatches}. An execution that reads no column late passes the input on as it is.
 */
final class LateRead implements BatchOperator {
    static final BatchTraits TRAITS = BatchTraits.sameRows();
    private final LateColumns columns;
    private final EmittedBatches emission = new EmittedBatches();
    private final @Nullable RowFetch fetch;
    // by output column: its place among the late ones, or -1
    private final IntList places;
    private final LateReadRows rows;
    // by output column, null for one that is no late SYMBOL
    private final ObjList<SymbolTable> symbols = new ObjList<>();
    // the row of the input that follows the output
    private int firstRow;
    private SymbolTableSource input;

    /**
     * {@code places}: by output column, the place of the column among {@code columns}, or -1 for a column of the input.
     * {@code memory}: that of the native fetch and its descriptions, or null.
     */
    LateRead(LateColumns columns, LateReadRows rows, IntList places, @Nullable ExecutionMemory memory) {
        this.columns = columns;
        this.rows = rows;
        this.places = places;
        this.fetch = rows.newFetch(memory);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        this.input = input;
        final RecordMetadata metadata = columns.getMetadata();
        for (int i = 0, n = places.size(); i < n; i++) {
            final int place = places.getQuick(i);
            symbols.add(place >= 0 && ColumnType.isSymbol(metadata.getColumnType(place)) ? input.getSymbolTable(i) : null);
        }
        // a value takes its bytes in the output and in the storage that the scan reads it into
        final long rowBytes = columns.getRowBytes();
        final SqlExecutionContext executionContext = open.getExecutionContext();
        emission.open(executionContext.getMemoryTracker(), rowBytes >= 0 ? 2 * rowBytes : -1, fetch, PlanAnalysis.metricsOf(executionContext));
    }

    @Override
    public void close() {
        release(null);
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        final int rowCount = input.getRowCount();
        if (!rows.isLate() || rowCount == 0) {
            for (int i = 0, n = places.size(); i < n; i++) {
                output.getColumn(i).copyFrom(input.getColumn(i));
            }
            output.setRowCount(rowCount);
            return Progress.NEED_INPUT;
        }
        final int count = Math.min(rowCount - firstRow, emission.getRows());
        if (!fetch.isPending()) {
            fetch.add(input.getColumn(places.size()), 0, firstRow, count);
        }
        // throws where it waits, and comes back here with the same rows then
        fetch.fetch(output);
        emission.measure(count, output.getWrittenBytes(), fetch);
        for (int i = 0, n = places.size(); i < n; i++) {
            final ColumnView column = output.getColumn(i);
            final int place = places.getQuick(i);
            if (place < 0) {
                column.copyFrom(input.getColumn(i), firstRow);
                continue;
            }
            fetch.publish(place, column);
            if (symbols.getQuick(i) != null) {
                column.setSymbolTable(symbols.getQuick(i));
            }
        }
        firstRow += count;
        if (firstRow < rowCount) {
            return Progress.HAVE_MORE_OUTPUT;
        }
        firstRow = 0;
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return places.size();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        firstRow = 0;
        input = null;
        symbols.clear();
        return failure;
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize;
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }
}
