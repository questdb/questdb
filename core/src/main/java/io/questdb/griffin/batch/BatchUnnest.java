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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.join.ArrayUnnestSource;
import io.questdb.griffin.engine.join.JsonUnnestSource;
import io.questdb.griffin.engine.join.OrdinalityUnnestSource;
import io.questdb.griffin.engine.join.UnnestRecord;
import io.questdb.griffin.engine.join.UnnestSource;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

public final class BatchUnnest implements BatchOperator {
    private final ObjList<Function> columns;
    private final UnnestRecord element;
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final ObjList<Function> functions;
    private final int inputColumnCount;
    private final LongList mappingKeys = new LongList();
    private final BatchRecord record = new BatchRecord();
    private final ObjList<UnnestSource> sources;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private int elementCount = -1;
    private int elementIndex;
    private SymbolTableSource input;
    private int row;

    BatchUnnest(ObjList<Function> functions, ObjList<ObjList<CharSequence>> jsonColumnNames, ObjList<IntList> jsonColumnTypes,
                boolean hasOrdinality, RecordMetadata elementMetadata, int inputColumnCount, int maxJsonValueSize) throws SqlException {
        this.functions = functions;
        this.inputColumnCount = inputColumnCount;
        final int columnCount = elementMetadata.getColumnCount();
        this.sources = new ObjList<>(functions.size() + 1);
        this.columns = new ObjList<>(columnCount);
        try {
            for (int i = 0, n = functions.size(); i < n; i++) {
                final ObjList<CharSequence> names = jsonColumnNames.getQuick(i);
                if (names == null) {
                    sources.add(new ArrayUnnestSource(functions.getQuick(i)));
                } else {
                    sources.add(new JsonUnnestSource(functions.getQuick(i), names, jsonColumnTypes.getQuick(i), maxJsonValueSize));
                }
            }
            if (hasOrdinality) {
                sources.add(new OrdinalityUnnestSource());
            }
            this.element = new UnnestRecord(0, sources);
            for (int i = 0; i < columnCount; i++) {
                columns.add(FunctionResolver.createColumn(0, i, elementMetadata));
            }
        } catch (Throwable th) {
            free(th);
            throw th;
        }
    }

    @Override
    public void close() {
        final Throwable failure = input != null ? Function.cursorClosed(null, functions) : null;
        input = null;
        CairoException.rethrowCleanupFailure(free(failure));
    }

    /**
     * An input row expands to any number of output rows, none included, so the row that yields the next output row may
     * be any of them.
     */
    @Override
    public long demand(long outputRows) {
        return outputRows == Long.MAX_VALUE ? outputRows : 1;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (error.hasError()) {
            error.throwError();
        }
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        final BatchMapping selection = output.getIntList(0);
        selection.clear();
        for (int i = 0, n = columns.size(); i < n; i++) {
            output.getBuffer(inputColumnCount + i, columns.getQuick(i).getType()).clear();
        }
        final int rowCount = input.getRowCount();
        record.of(input);
        record.setRow(row);
        try {
            while (row < rowCount && selection.size() < BatchRuntime.BATCH_ROW_COUNT) {
                if (elementCount < 0) {
                    record.setRow(row);
                    elementCount = 0;
                    for (int i = 0, n = sources.size(); i < n; i++) {
                        elementCount = Math.max(elementCount, sources.getQuick(i).init(record));
                    }
                    elementIndex = 0;
                }
                final int outputRow = (int) selection.size();
                final int count = Math.min(elementCount - elementIndex, BatchRuntime.BATCH_ROW_COUNT - outputRow);
                final int end = appendColumns(output, outputRow, elementIndex + count);
                for (; elementIndex < end; elementIndex++) {
                    selection.add(row);
                }
                if (error.hasError()) {
                    break;
                }
                if (elementIndex == elementCount) {
                    row++;
                    elementCount = -1;
                }
            }
        } catch (RuntimeException e) {
            BatchOperator.deferRowError(error, selection.size(), e);
            publish(input, selection, output);
            return Progress.HAVE_MORE_OUTPUT;
        }
        publish(input, selection, output);
        if (row < rowCount) {
            return Progress.HAVE_MORE_OUTPUT;
        }
        row = 0;
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return inputColumnCount + columns.size();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return columnIndex < inputColumnCount ? input.getSymbolTable(columnIndex) : null;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return columnIndex < inputColumnCount ? input.newSymbolTable(columnIndex) : null;
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        this.input = input;
        circuitBreaker = executionContext.getCircuitBreaker();
        int started = 0;
        try {
            for (int i = 0, n = sources.size(); i < n; i++) {
                if (sources.getQuick(i) instanceof JsonUnnestSource json) {
                    json.setMemoryTracker(executionContext.getMemoryTracker());
                }
            }
            while (started < functions.size()) {
                functions.getQuick(started++).init(input, executionContext);
            }
        } catch (Throwable th) {
            this.input = null;
            Function.cursorClosed(th, functions, started);
            throw th;
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (input != null) {
            input = null;
            for (int i = 0, n = sources.size(); i < n; i++) {
                try {
                    sources.getQuick(i).cursorClosed();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            row = 0;
            elementCount = -1;
            error.clear();
            failure = Function.cursorClosed(failure, functions);
        }
        return failure;
    }

    private int appendColumns(BatchView output, int outputRow, int end) {
        final int requested = end;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final Function column = columns.getQuick(i);
            final ColumnBuffer buffer = output.getBuffer(inputColumnCount + i, column.getType());
            for (int index = elementIndex; index < end; index++) {
                element.setArrayIndex(index);
                try {
                    buffer.append(column, element);
                } catch (JsonUnnestSource.ValueTooLargeException e) {
                    buffer.appendError(outputRow + (index - elementIndex), e);
                } catch (RuntimeException e) {
                    BatchOperator.deferRowError(error, outputRow + (index - elementIndex), e);
                    end = index;
                }
            }
        }
        if (end < requested) {
            // the error ended the rows at a later column, so the columns before it give up their rows from it on
            for (int i = 0, n = columns.size(); i < n; i++) {
                output.getBuffer(inputColumnCount + i, columns.getQuick(i).getType()).truncate(outputRow + end - elementIndex);
            }
        }
        return end;
    }

    private Throwable free(Throwable failure) {
        failure = Misc.freeObjListBestEffort(failure, functions);
        failure = Misc.freeObjListIfCloseableBestEffort(failure, sources);
        failure = Misc.freeObjListBestEffort(failure, columns);
        return Misc.freeBestEffort(failure, record);
    }

    private void publish(BatchView input, BatchMapping selection, BatchView output) {
        final int selected = (int) selection.size();
        mappingKeys.clear();
        for (int i = 0; i < inputColumnCount; i++) {
            final ColumnView source = input.getColumn(i);
            final ColumnView target = output.getColumn(i);
            target.copyFrom(source);
            if (selected > 0) {
                target.selectMapping(selection, output, mappingKeys, 1);
            }
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            output.getBuffer(inputColumnCount + i, columns.getQuick(i).getType()).publish(output.getColumn(inputColumnCount + i), null);
        }
        output.setRowCount(selected);
    }
}
