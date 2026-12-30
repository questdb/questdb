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

package io.questdb.griffin.batch;

import io.questdb.griffin.batch.expr.ExpressionPlanData;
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
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * A sub-query a function reads as it initializes, in a step of an open that a wait can suspend, see {@link BatchOpen}.
 * The step that runs again initializes the function again, whose cursor then returns the rows it read before from
 * memory and goes on where the sub-query waited, so an execution reads the sub-query once.
 * <p>
 * The functions the drivers of a stage build for one sub-query share its {@link Rows}, see
 * {@link ExpressionPlanData.ScalarResults}: the driver that opens first reads the sub-query, and the others read the rows
 * it kept. An execution opens its drivers one after another, and releases them once none of them runs.
 */
public final class ResumableSubquery extends CursorFunction {
    private final Rows rows;

    public ResumableSubquery(Rows rows) {
        super(new Factory(rows));
        this.rows = rows;
    }

    /**
     * The rows of the sub-query of {@code factory}, which they own, for the functions that read them.
     */
    public static Rows rowsOf(RecordCursorFactory factory) throws SqlException {
        try {
            return new Rows(factory);
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
    }

    @Override
    public void cursorClosed() {
        CairoException.rethrowCleanupFailure(rows.release(null));
    }

    /**
     * Returns the rows read so far, and then those the sub-query has yet to return.
     */
    private static final class Cursor implements RecordCursor {
        private final BatchRecord record = new BatchRecord();
        private final Rows rows;
        private int next;

        private Cursor(Rows rows) {
            this.rows = rows;
        }

        @Override
        public void close() {
            record.of(null);
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public Record getRecordB() {
            throw new UnsupportedOperationException();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean hasNext() {
            if (next == rows.count && !rows.read()) {
                return false;
            }
            record.setRow(next++);
            return true;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        public void toTop() {
            record.of(rows.batch);
            next = 0;
        }
    }

    private static final class Factory implements RecordCursorFactory {
        private final Cursor cursor;
        private final Rows rows;

        private Factory(Rows rows) {
            this.rows = rows;
            this.cursor = new Cursor(rows);
            rows.users++;
        }

        @Override
        public void close() {
            Misc.free(cursor.record);
            if (--rows.users == 0) {
                rows.close();
            }
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            rows.open(executionContext);
            cursor.toTop();
            return cursor;
        }

        @Override
        public RecordMetadata getMetadata() {
            return rows.metadata;
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            rows.factory.toPlan(sink);
        }
    }

    /**
     * The values of the first column of the sub-query, the one a predicate reads.
     */
    public static final class Rows {
        private final BatchView batch = new BatchView(1, 1);
        private final Function column;
        private final RecordCursorFactory factory;
        private final GenericRecordMetadata metadata = new GenericRecordMetadata();
        private int count;
        private RecordCursor cursor;
        private boolean isOpen;
        // null once the sub-query is read
        private @Nullable SubqueryRows source;
        private int users;

        private Rows(RecordCursorFactory factory) throws SqlException {
            this.factory = factory;
            final RecordMetadata base = factory.getMetadata();
            final int type = base.getColumnType(0);
            this.column = FunctionResolver.createColumn(0, 0, base);
            // the text of a SYMBOL outlives the cursor whose symbol table resolves its key
            metadata.add(new TableColumnMetadata(base.getColumnName(0), ColumnType.isSymbol(type) ? ColumnType.STRING : type));
        }

        private void append(Record record) {
            final int type = metadata.getColumnType(0);
            final ColumnBuffer values = batch.getBuffer(0, type);
            if (count == 0) {
                values.clear();
            }
            if (ColumnType.isSymbol(column.getType())) {
                values.appendStr(record.getSymA(0));
            } else {
                values.append(column, record);
            }
            values.publish(batch.getColumn(0), null);
            batch.setRowCount(++count);
        }

        private void close() {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(Misc.freeBestEffort(release(null), batch), column), factory));
        }

        private void open(SqlExecutionContext context) throws SqlException {
            if (!isOpen) {
                batch.open(context.getMemoryTracker());
                cursor = factory.getCursor(context);
                source = SubqueryRows.of(cursor);
                isOpen = true;
            }
        }

        /**
         * Keeps the next row of the sub-query, or returns false after the last one.
         */
        private boolean read() {
            if (source == null) {
                return false;
            }
            if (source.ensureRows()) {
                append(source.nextRow());
                return true;
            }
            source = null;
            cursor = Misc.free(cursor);
            return false;
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            final RecordCursor open = cursor;
            count = 0;
            cursor = null;
            isOpen = false;
            source = null;
            return batch.release(Misc.freeBestEffort(failure, open));
        }
    }
}
