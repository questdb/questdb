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

package io.questdb.griffin.engine;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.JsonPlanSink;
import io.questdb.griffin.PlanLines;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.batch.plan.BatchExplain;
import io.questdb.griffin.batch.plan.BatchJsonExplain;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.model.ExplainModel;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.AbstractCharSequence;
import org.jetbrains.annotations.Nullable;

/**
 * Simple stub for returning query execution plan text as result set with one column and one row .
 */
public class ExplainPlanFactory extends AbstractRecordCursorFactory {

    private final static ObjList<String> EMPTY_NOTES = new ObjList<>(0);
    private final static GenericRecordMetadata METADATA;
    private final RecordCursorFactory base;
    private final ExplainPlanRecordCursor cursor;
    private final boolean isAnalyze;
    private final @Nullable String statement;
    private final @Nullable String table;

    private boolean isBaseClosed;

    public ExplainPlanFactory(RecordCursorFactory base, int format) {
        this(base, format, false, null, null, EMPTY_NOTES);
    }

    /**
     * {@code isAnalyze}: EXPLAIN ANALYZE, each cursor of which runs {@code base}, a batch plan, and shows what the run
     * measured. {@code statement}: the operation EXPLAIN shows above the operations of {@code base}, a batch plan, for the
     * statement on {@code table} that consumes the plan's rows, see {@link BatchExplain#statement}; null for a query.
     * {@code notes}: what EXPLAIN says about the statement after a batch plan.
     */
    public ExplainPlanFactory(RecordCursorFactory base, int format, boolean isAnalyze, @Nullable String statement, @Nullable String table,
                              ObjList<String> notes) {
        super(METADATA);
        assert statement == null && !isAnalyze || StaleViewCheckFactory.unwrap(base) instanceof BatchRecordCursorFactory;
        this.base = base;
        this.isAnalyze = isAnalyze;
        this.statement = statement;
        this.table = table;
        try {
            this.cursor = new ExplainPlanRecordCursor(format, notes);
        } catch (Throwable th) {
            Misc.free(base, th);
            throw th;
        }
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        cursor.of(base, executionContext);
        return cursor;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("EXPLAIN");
    }

    @Override
    protected void _close() {
        if (!isBaseClosed) {
            base.close();
            isBaseClosed = true;
        }
    }

    public class ExplainPlanRecord implements Record {
        private final LineView lineViewB = new LineView();

        @Override
        public CharSequence getStrA(int col) {
            return cursor.lines.getLine(cursor.row);
        }

        @Override
        public CharSequence getStrB(int col) {
            final CharSequence line = cursor.lines.getLineB(cursor.row);
            return line == null || line instanceof String ? line : lineViewB.of(line);
        }

        @Override
        public int getStrLen(int col) {
            return cursor.lines.getLineLength(cursor.row);
        }

        private static final class LineView extends AbstractCharSequence {
            private CharSequence base;

            @Override
            public char charAt(int index) {
                return base.charAt(index);
            }

            @Override
            public int length() {
                return base.length();
            }

            LineView of(CharSequence base) {
                this.base = base;
                return this;
            }
        }
    }

    public class ExplainPlanRecordCursor implements RecordCursor {
        private final int format;
        private final ObjList<String> notes;
        private final Record record = new ExplainPlanRecord();
        private BatchExplain batchExplain;
        private BatchJsonExplain batchJsonExplain;
        private PlanLines lines;
        private @Nullable PlanSink planSink;
        private int row = 0;
        private int rowCount;

        public ExplainPlanRecordCursor(int format, ObjList<String> notes) {
            this.format = format;
            this.notes = notes;
        }

        @Override
        public void close() {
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
        public boolean hasNext() {
            return row++ < rowCount;
        }

        public void of(RecordCursorFactory base, SqlExecutionContext executionContext) throws SqlException {
            // a batch plan over views shows its own operations; it opens no cursor, so it checks the views here
            if (base instanceof StaleViewCheckFactory check) {
                check.verifyViews();
            }
            if (StaleViewCheckFactory.unwrap(base) instanceof BatchRecordCursorFactory batch) {
                final QueryEngine previousQueryEngine = executionContext.getQueryEngine();
                executionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    if (format == ExplainModel.FORMAT_JSON) {
                        final BatchJsonExplain renderer = batchJsonExplain();
                        batch.explain(renderer, statement, table, isAnalyze, executionContext);
                        lines = renderer;
                    } else {
                        final BatchExplain renderer = batchExplain();
                        batch.explain(renderer, statement, table, isAnalyze, executionContext);
                        lines = renderer;
                    }
                } finally {
                    executionContext.setQueryEngine(previousQueryEngine);
                }
            } else {
                final long previousIntervalPlanGeneration = executionContext.getIntervalPlanGeneration();
                final long preparingIntervalPlanGeneration = executionContext.nextIntervalPlanGeneration();
                final QueryEngine previousQueryEngine = executionContext.getQueryEngine();
                executionContext.setQueryEngine(QueryEngine.LEGACY);
                try {
                    // Open the cursor to initialize bind-variable types and dynamic intervals. Only a
                    // successful open promotes the preparation generation for the following render.
                    try (RecordCursor ignored = base.getCursor(executionContext)) {
                        executionContext.setIntervalPlanGeneration(-preparingIntervalPlanGeneration);
                        lines = planSink();
                        lines.of(base, executionContext);
                    }
                } finally {
                    executionContext.setQueryEngine(previousQueryEngine);
                    executionContext.setIntervalPlanGeneration(previousIntervalPlanGeneration);
                }
            }
            rowCount = lines.getLineCount();
            toTop();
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
            return rowCount;
        }

        @Override
        public void toTop() {
            row = 0;
        }

        private BatchExplain batchExplain() {
            if (batchExplain == null) {
                batchExplain = new BatchExplain(switch (format) {
                    case ExplainModel.FORMAT_BASIC -> BatchExplain.LEVEL_BASIC;
                    case ExplainModel.FORMAT_ALL -> BatchExplain.LEVEL_ALL;
                    default -> BatchExplain.LEVEL_TYPICAL;
                }, notes);
            }
            return batchExplain;
        }

        private BatchJsonExplain batchJsonExplain() {
            if (batchJsonExplain == null) {
                batchJsonExplain = new BatchJsonExplain(notes);
            }
            return batchJsonExplain;
        }

        private PlanSink planSink() {
            if (planSink == null) {
                planSink = format == ExplainModel.FORMAT_JSON ? new JsonPlanSink() : new TextPlanSink();
            }
            return planSink;
        }
    }

    static {
        METADATA = new GenericRecordMetadata();
        METADATA.add(new TableColumnMetadata("QUERY PLAN", ColumnType.STRING));
    }
}
