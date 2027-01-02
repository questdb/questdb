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

import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.scan.BatchScanProvider;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.cast.CastStrToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.columns.RecordColumn;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.table.SelectedRecord;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a cursor factory's own cursor, copied into batches charged to the query's memory limit: the source of a
 * table function or a SHOW statement whose factory serves no batches of its own, and of a catalogue that serves its
 * cursor's rows. The factory opens a cursor per execution, which decides what the caller may see, as it does for
 * legacy, and a subclass that overrides its cursor keeps its rows. SYMBOL columns are the cursor's keys, which its
 * symbol tables resolve.
 * <p>
 * The cursor opens in a waiting step of the open, so a wait of the function's arguments suspends the open. A read
 * that waits keeps the rows and the values of the current row it copied, and continues with the cursor's next call,
 * as a legacy consumer does.
 * <p>
 * A source with a filter evaluates it on the record of each row, and copies the rows that pass, for a cursor whose
 * values cost more than such a call, see {@link BatchSourceProvider#isReadOnDemand}.
 */
public final class CursorBatchSource implements BatchSource {
    private final BatchView batch;
    private final IntList columnIndexes;
    private final ObjList<Function> columns;
    private final RecordCursorFactory factory;
    // a predicate over the columns of the source, whose waits are over when the cursor opens, or null
    private final @Nullable Function filter;
    private final @Nullable SelectedRecord filterRecord;
    private final @Nullable CursorSymbols cursorSymbols;
    // the dictionaries of the SYMBOL columns to which the cursor adds texts, null for another column
    private final ObjList<RekeyedSymbols> rekeyedColumns = new ObjList<>();
    // the dictionary of the keys of each SYMBOL column in the batches, null for a column of another type
    private final ObjList<SymbolTable> symbolTables = new ObjList<>();
    // the next column of the current row to copy
    private int column;
    private RecordCursor cursor;
    // the cursor is on a row whose columns the batch has not all copied
    private boolean hasRow;
    private boolean isExhausted;
    private Record record;
    // the rows the batch holds before it is published
    private int rowCount;

    /**
     * A source of the {@code columnIndexes} of the rows of {@code factory}'s cursor, which owns the factory.
     */
    public CursorBatchSource(RecordCursorFactory factory, IntList columnIndexes) {
        this(factory, columnIndexes, null);
    }

    /**
     * A source of the {@code columnIndexes} of the rows of {@code factory}'s cursor that {@code filter} accepts, all of them
     * without a filter, which owns the factory and the filter.
     */
    CursorBatchSource(RecordCursorFactory factory, IntList columnIndexes, @Nullable Function filter) {
        this.factory = factory;
        this.filter = filter;
        this.filterRecord = filter != null ? new SelectedRecord(columnIndexes) : null;
        this.cursorSymbols = filter != null ? new CursorSymbols() : null;
        this.columnIndexes = new IntList(columnIndexes.size());
        this.columnIndexes.addAll(columnIndexes);
        this.columns = new ObjList<>(columnIndexes.size());
        // Wide catalogues often return only a handful of rows. Share the initial reservation across columns.
        final int columns = Math.max(1, columnIndexes.size());
        this.batch = new BatchView(columnIndexes.size(), Math.max(1, BatchRuntime.BATCH_ROW_COUNT / columns));
    }

    /**
     * Describes the source of {@code factory} for EXPLAIN: its provider's description, or the factory's own plan.
     */
    public static ExplainNode explain(RecordCursorFactory factory, ObjList<CharSequence> arguments, SqlExecutionContext executionContext) {
        if (factory instanceof BatchSourceProvider provider) {
            return provider.explain(arguments);
        }
        final TextPlanSink plan = new TextPlanSink();
        plan.of(factory, executionContext);
        return new ExplainNode("Function Scan").table(plan.getLine(1));
    }

    /**
     * The field metadata exposed by this engine. Only the cursor adapter interns nested SYMBOLs.
     */
    public static RecordMetadata metadataOf(RecordCursorFactory factory, SqlExecutionContext context) {
        final RecordMetadata metadata = factory.getMetadata();
        return context.getQueryEngine() != QueryEngine.BATCH || factory instanceof BatchScanProvider || factory instanceof BatchSourceProvider
                ? metadata : copiedFields(metadata, false);
    }

    /**
     * The source of the {@code columnIndexes} of {@code factory}: the batches its provider serves, or the rows of its
     * cursor. The source owns the factory.
     */
    static BatchSource of(RecordCursorFactory factory, IntList columnIndexes) {
        return factory instanceof BatchSourceProvider provider ? provider.newBatchSource(columnIndexes) : new CursorBatchSource(factory, columnIndexes);
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        if (columns.size() < columnIndexes.size()) {
            final RecordMetadata metadata = factory.getMetadata();
            for (int i = columns.size(), n = columnIndexes.size(); i < n; i++) {
                columns.add(newColumn(columnIndexes.getQuick(i), metadata));
            }
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i) instanceof CursorRecordColumn nested) {
                nested.init(null, open.getExecutionContext());
            }
        }
        batch.open(open.getExecutionContext().getMemoryTracker());
        open.await(this::openCursor);
        if (filter != null) {
            open.await(this::openFilter);
        }
    }

    @Override
    public void close() {
        Throwable failure = closeCursor(null);
        failure = Misc.freeBestEffort(failure, batch);
        failure = Misc.freeObjListBestEffort(failure, columns);
        columns.clear();
        failure = Misc.freeObjListBestEffort(failure, rekeyedColumns);
        rekeyedColumns.clear();
        failure = Misc.freeBestEffort(failure, filter);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, factory));
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return symbolTables.getQuick(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final RekeyedSymbols symbols = rekeyedColumns.getQuiet(columnIndex);
        return symbols != null ? symbols.newSymbolTable() : cursor.newSymbolTable(columnIndexes.getQuick(columnIndex));
    }

    @Override
    public @Nullable BatchView next() {
        if (isExhausted) {
            return null;
        }
        final RecordMetadata metadata = factory.getMetadata();
        final int columnCount = columns.size();
        if (rowCount == 0 && !hasRow) {
            for (int i = 0; i < columnCount; i++) {
                batch.getBuffer(i, metadata.getColumnType(columnIndexes.getQuick(i))).clear();
            }
        }
        // a call of the cursor that waits throws here, and the read continues with that call when it runs again
        while (rowCount < BatchRuntime.BATCH_ROW_COUNT) {
            if (!hasRow) {
                if (!cursor.hasNext()) {
                    isExhausted = true;
                    break;
                }
                if (filter != null && !filter.getBool(filterRecord)) {
                    continue;
                }
                hasRow = true;
            }
            for (; column < columnCount; column++) {
                appendColumn(batch.getBuffer(column, metadata.getColumnType(columnIndexes.getQuick(column))), columns.getQuick(column), record, rowCount);
            }
            column = 0;
            hasRow = false;
            rowCount++;
        }
        if (rowCount == 0) {
            return null;
        }
        for (int i = 0; i < columnCount; i++) {
            final ColumnBuffer buffer = batch.getBuffer(i, metadata.getColumnType(columnIndexes.getQuick(i)));
            RekeyedSymbols.rekey(rekeyedColumns, i, buffer);
            buffer.publish(batch.getColumn(i), symbolTables.getQuick(i));
        }
        batch.setRowCount(rowCount);
        rowCount = 0;
        return batch;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return batch.release(closeCursor(failure));
    }

    @Override
    public long reportedSize() {
        return filter == null ? cursor.size() : -1;
    }

    @Override
    public long rowBound() {
        return cursor.size();
    }

    private static void appendColumn(ColumnBuffer buffer, Function column, Record record, int index) {
        if (column instanceof CursorRecordColumn nested) {
            nested.append(buffer, record, index);
        } else {
            buffer.append(column, record);
        }
    }

    private static RecordMetadata copiedFields(RecordMetadata metadata, boolean nested) {
        GenericRecordMetadata copy = null;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final int type = metadata.getColumnType(i);
            final RecordMetadata fields = ColumnType.tagOf(type) == ColumnType.RECORD ? metadata.getMetadata(i) : null;
            final RecordMetadata copied = fields != null ? copiedFields(fields, true) : null;
            if (copied != fields || nested && ColumnType.isSymbol(type) && metadata.isSymbolTableStatic(i)) {
                if (copy == null) {
                    copy = new GenericRecordMetadata();
                    GenericRecordMetadata.copyColumns(metadata, copy, i);
                    copy.setTimestampIndex(metadata.getTimestampIndex());
                }
                copy.add(TableColumnMetadata.copyOf(metadata, i, metadata.getColumnName(i), false, copied));
            } else if (copy != null) {
                copy.add(metadata.getColumnMetadata(i));
            }
        }
        return copy != null ? copy : metadata;
    }

    private static Function newColumn(int index, RecordMetadata metadata) throws SqlException {
        if (ColumnType.tagOf(metadata.getColumnType(index)) == ColumnType.RECORD) {
            final RecordMetadata fields = metadata.getMetadata(index);
            if (fields != null) {
                return new CursorRecordColumn(index, fields);
            }
        }
        return FunctionResolver.createColumn(0, index, metadata);
    }

    private @Nullable Throwable closeCursor(@Nullable Throwable failure) {
        final RecordCursor opened = cursor;
        cursor = null;
        record = null;
        column = 0;
        hasRow = false;
        isExhausted = false;
        rowCount = 0;
        symbolTables.clear();
        if (filter != null) {
            filterRecord.of(null);
            failure = Function.cursorClosed(failure, filter);
        }
        failure = Misc.freeBestEffort(failure, opened);
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i) instanceof CursorRecordColumn nested) {
                failure = Function.cursorClosed(failure, nested);
            }
        }
        return failure;
    }

    private void openCursor(BatchOpen open) throws SqlException {
        if (cursor == null) {
            cursor = factory.getCursor(open.getExecutionContext());
            record = cursor.getRecord();
            final RecordMetadata metadata = factory.getMetadata();
            for (int i = 0, n = columnIndexes.size(); i < n; i++) {
                final int index = columnIndexes.getQuick(i);
                SymbolTable symbols = null;
                if (ColumnType.isSymbol(metadata.getColumnType(index))) {
                    symbols = cursor.getSymbolTable(index);
                    if (!metadata.isSymbolTableStatic(index)) {
                        symbols = RekeyedSymbols.open(rekeyedColumns, i, symbols, open.getExecutionContext());
                    }
                }
                symbolTables.add(symbols);
            }
            if (filter != null) {
                filterRecord.of(record);
            }
        }
    }

    private void openFilter(BatchOpen open) throws SqlException {
        filter.init(cursorSymbols, open.getExecutionContext());
    }

    /**
     * Copies a legacy record's fields in order. Each level retains its current record and field across a waiting
     * getter. A nested SYMBOL has no cursor-level symbol table, so its text is interned for the entire execution.
     */
    private static final class CursorRecordColumn extends RecordColumn {
        private final BatchCopier copier;
        private final ObjList<Function> fields;
        private int field;
        private Record current;

        private CursorRecordColumn(int index, RecordMetadata metadata) throws SqlException {
            super(index, metadata);
            copier = BatchCopier.forExecution(metadata);
            fields = new ObjList<>(metadata.getColumnCount());
            try {
                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    fields.add(ColumnType.isSymbol(metadata.getColumnType(i))
                            ? new CastStrToSymbolFunctionFactory.Func(StrConstant.NULL)
                            : newColumn(i, metadata));
                }
            } catch (Throwable th) {
                Misc.free(this, th);
                throw th;
            }
        }

        @Override
        public void close() {
            current = null;
            CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, fields));
        }

        @Override
        public void cursorClosed() {
            current = null;
            field = 0;
            Function.cursorClosed(fields);
        }

        @Override
        public void init(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
            Function.init(fields, source, context, null);
        }

        private void append(ColumnBuffer buffer, Record row, int index) {
            if (current == null) {
                try {
                    current = getRecord(row);
                } catch (RuntimeException failure) {
                    buffer.appendFailedValue(index, failure);
                    return;
                }
                if (current == null) {
                    buffer.appendRecordIndex(-1);
                    return;
                }
            }
            final BatchView target = buffer.recordFields(copier, fields.size());
            final int fieldRow = target.getRowCount();
            for (int n = fields.size(); field < n; field++) {
                final ColumnBuffer values = target.getBuffer(field, getMetadata().getColumnType(field));
                final Function reader = fields.getQuick(field);
                if (reader instanceof CastStrToSymbolFunctionFactory.Func symbols) {
                    try {
                        values.appendSymbolKey(symbols.intern(current.getSymA(field)));
                    } catch (RuntimeException failure) {
                        values.appendFailedValue(fieldRow, failure);
                    }
                    values.publish(target.getColumn(field), symbols);
                } else if (reader instanceof CursorRecordColumn nested) {
                    nested.append(values, current, fieldRow);
                    values.publish(target.getColumn(field), null);
                } else {
                    values.appendValue(reader, current, fieldRow);
                    values.publish(target.getColumn(field), null);
                }
            }
            buffer.appendRecordIndex(fieldRow);
            target.setRowCount(fieldRow + 1);
            current = null;
            field = 0;
        }
    }


    // the symbol tables of the cursor by the columns of the source, whose keys the filter reads from the record
    private final class CursorSymbols implements SymbolTableSource {
        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return cursor.getSymbolTable(columnIndexes.getQuick(columnIndex));
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return cursor.newSymbolTable(columnIndexes.getQuick(columnIndex));
        }
    }
}
