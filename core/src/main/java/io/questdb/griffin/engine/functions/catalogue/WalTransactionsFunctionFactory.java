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

package io.questdb.griffin.engine.functions.catalogue;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.wal.seq.TableSequencerCursorHolder;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.CursorBatchSource;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

import static io.questdb.cairo.wal.WalUtils.WAL_SEQUENCER_FORMAT_VERSION_V2;

public class WalTransactionsFunctionFactory implements FunctionFactory {
    private static final RecordMetadata METADATA;
    private static final String SIGNATURE = "wal_transactions(s)";
    private static final int alterCommandTypeColumn;
    private static final int maxTimestampColumn;
    private static final int minTimestampColumn;
    private static final int rowCountColumn;
    private static final int segmentIdColumn;
    private static final int segmentTxnColumn;
    private static final int sequencerTxnColumn;
    private static final int structureVersionColumn;
    private static final int timestampColumn;
    private static final int walIdColumn;

    @Override
    public int getExecutionRequirements() {
        // resolves the table against the caller or its enclosing view, see SqlExecutionRequirements
        return SqlExecutionRequirements.DISCLOSES_OBJECTS;
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.CURSOR;
    }

    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    @Override
    public boolean isTableNameFunction() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final CharSequence tableName = SqlUtil.getTableName(args.getQuick(0), argPositions.getQuick(0));
        final SqlExecutionContext.TableFunctionView view = sqlExecutionContext.getTableFunctionView();
        final TableToken tableToken = getWalTableToken(sqlExecutionContext, tableName, argPositions.get(0), view, true);
        final int timestampType = getTimestampType(sqlExecutionContext.getCairoEngine(), tableToken);
        final Function result = new CursorFunction(new WalTransactionsCursorFactory(tableToken, timestampType, argPositions.get(0), view), true);
        Misc.free(args.getQuick(0));
        return result;
    }

    private static int getTimestampType(CairoEngine engine, TableToken tableToken) {
        int timestampType = 0;
        try (TableMetadata metadata = engine.getTableMetadata(tableToken)) {
            if (metadata != null) {
                timestampType = metadata.getTimestampType();
            }
        }
        return timestampType;
    }

    private static TableToken getWalTableToken(
            SqlExecutionContext executionContext,
            CharSequence tableName,
            int tableNamePosition,
            SqlExecutionContext.TableFunctionView view,
            boolean isCompile
    ) throws SqlException {
        final CairoEngine engine = executionContext.getCairoEngine();
        final TableToken tableToken = engine.getTableTokenIfExists(tableName);
        // Outside a view, or when the view's definition does not name the table, a table the principal
        // may not see fails like a missing one.
        if (tableToken == null || !(isCompile
                ? isVisibleAtCompile(executionContext, tableToken, view)
                : isVisible(executionContext, tableToken, view))) {
            throw SqlException.$(tableNamePosition, "table does not exist: ").put(tableName);
        }
        if (!engine.isWalTable(tableToken)) {
            throw SqlException.$(tableNamePosition, "table is not a WAL table: ").put(tableName);
        }
        return tableToken;
    }

    // WAL diagnostics show a protected table to the operators allowed to recover it, see
    // SecurityContext.isWalTableVisible(). Inside a view, the view's authority decides as usual, but only
    // for a table the view's definition names, see SqlExecutionContext.TableFunctionView.isDependency().
    private static boolean isVisible(SqlExecutionContext executionContext, TableToken tableToken, SqlExecutionContext.TableFunctionView view) {
        return view != null && view.isDependency(tableToken, executionContext.getCairoEngine())
                ? executionContext.isTableFunctionVisible(tableToken, view)
                : executionContext.getSecurityContext().isWalTableVisible(tableToken);
    }

    private static boolean isVisibleAtCompile(SqlExecutionContext executionContext, TableToken tableToken, SqlExecutionContext.TableFunctionView view) {
        return view != null && view.isDependency(tableToken, executionContext.getCairoEngine())
                ? executionContext.isTableFunctionVisibleAtCompile(tableToken, view)
                : executionContext.getSecurityContext().isWalTableVisible(tableToken);
    }

    private static class WalTransactionsCursorFactory extends AbstractRecordCursorFactory implements BatchSourceProvider {
        private final TableListRecordCursor cursor;
        private final TableSequencerCursorHolder cursorHolder = new TableSequencerCursorHolder();
        private final int tableNamePosition;
        private final TableToken tableToken;
        private final SqlExecutionContext.TableFunctionView view;

        public WalTransactionsCursorFactory(TableToken tableToken, int timestampType, int tableNamePosition, SqlExecutionContext.TableFunctionView view) {
            super(METADATA);
            this.tableToken = tableToken;
            this.tableNamePosition = tableNamePosition;
            this.view = view;
            this.cursor = new TableListRecordCursor(ColumnType.getTimestampDriver(timestampType));
        }

        @Override
        public ExplainNode explain(ObjList<CharSequence> arguments) {
            return new ExplainNode("Function Scan").table("wal_transactions").detail("of", tableToken.getTableName());
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            cursor.close();
            final CairoEngine engine = executionContext.getCairoEngine();
            // Resolve and recheck the table or enclosing view: a compiled factory can outlive a grant,
            // a view definition, or the table itself, which a drop and recreation under the same name
            // replaces.
            final TableToken currentTableToken = getWalTableToken(
                    executionContext,
                    tableToken.getTableName(),
                    tableNamePosition,
                    view,
                    false
            );
            cursor.timestampDriver = ColumnType.getTimestampDriver(getTimestampType(engine, currentTableToken));
            long txnLo = 0;
            while (true) {
                TransactionLogCursor logCursor = null;
                try {
                    logCursor = engine.getTableSequencerAPI().getCursor(currentTableToken, txnLo, cursorHolder);
                    logCursor.toMinTxn();
                    cursor.logCursor = logCursor;
                    break;
                } catch (CairoException e) {
                    Misc.free(logCursor);
                    if (e.isFileCannotRead()) {
                        // Txn sequencer can have its parts deleted due to housekeeping
                        // Need to keep scanning until we find a valid part
                        if (txnLo == 0) {
                            long writerTxn = engine.getTableSequencerAPI().getTxnTracker(currentTableToken).getWriterTxn();
                            if (writerTxn > 0) {
                                txnLo = writerTxn;
                                continue;
                            }
                        }
                    }
                    throw e;
                }
            }
            cursor.circuitBreaker = executionContext.getCircuitBreaker();
            return cursor;
        }

        @Override
        public BatchSource newBatchSource(IntList columnIndexes) {
            return new CursorBatchSource(this, columnIndexes);
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("wal_transactions of: ").val(tableToken.getTableName());
        }

        @Override
        protected void _close() {
            Misc.free(cursor);
            Misc.free(cursorHolder);
        }

        private static class TableListRecordCursor implements NoRandomAccessRecordCursor {
            private final TransactionRecord record = new TransactionRecord();
            private SqlExecutionCircuitBreaker circuitBreaker;
            private TransactionLogCursor logCursor;
            private TimestampDriver timestampDriver;

            private TableListRecordCursor(TimestampDriver timestampDriver) {
                this.timestampDriver = timestampDriver;
            }

            @Override
            public void close() {
                logCursor = Misc.free(logCursor);
            }

            @Override
            public Record getRecord() {
                return record;
            }

            @Override
            public boolean hasNext() {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                return logCursor.hasNext();
            }

            @Override
            public long preComputedStateSize() {
                return 0;
            }

            @Override
            public long size() {
                return -1;
            }

            @Override
            public void toTop() {
                logCursor.toTop();
            }

            public class TransactionRecord implements Record {
                @Override
                public int getInt(int col) {
                    if (col == walIdColumn) {
                        return logCursor.getWalId();
                    }
                    if (col == segmentIdColumn) {
                        return logCursor.getSegmentId();
                    }
                    if (col == segmentTxnColumn) {
                        return logCursor.getSegmentTxn();
                    }
                    return Numbers.INT_NULL;
                }

                @Override
                public long getLong(int col) {
                    if (col == structureVersionColumn) {
                        return logCursor.getStructureVersion();
                    }
                    if (col == sequencerTxnColumn) {
                        return logCursor.getTxn();
                    }
                    if (col == rowCountColumn) {
                        if (logCursor.getVersion() == WAL_SEQUENCER_FORMAT_VERSION_V2
                                && logCursor.getTxnRowCount() > 0) {
                            return logCursor.getTxnRowCount();
                        } else {
                            return Numbers.LONG_NULL;
                        }
                    }
                    return Numbers.LONG_NULL;
                }

                @Override
                public short getShort(int col) {
                    if (col == alterCommandTypeColumn && logCursor.getVersion() == WAL_SEQUENCER_FORMAT_VERSION_V2
                            && logCursor.getTxnRowCount() == 0) {
                        return (short) logCursor.getTxnMinTimestamp();
                    }

                    return 0;
                }

                @Override
                public long getTimestamp(int col) {
                    // Sequencer stores the commit timestamp in microseconds => no conversion needed
                    if (col == timestampColumn) {
                        return logCursor.getCommitTimestamp();
                    }
                    // Check whether min/max txn timestamps are available
                    if (logCursor.getVersion() != WAL_SEQUENCER_FORMAT_VERSION_V2 || logCursor.getTxnRowCount() <= 0) {
                        return Numbers.LONG_NULL;
                    }
                    long txnTimestamp;
                    if (col == minTimestampColumn) {
                        txnTimestamp = logCursor.getTxnMinTimestamp();
                    } else if (col == maxTimestampColumn) {
                        txnTimestamp = logCursor.getTxnMaxTimestamp();
                    } else {
                        return Numbers.LONG_NULL;
                    }
                    // Min/max timestamps are stored in the table's native format => ensure we return micros
                    return timestampDriver.toMicros(txnTimestamp);
                }
            }
        }
    }

    static {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("sequencerTxn", ColumnType.LONG));
        sequencerTxnColumn = metadata.getColumnCount() - 1;
        // todo, maybe we should use ColumnType.String here?, same as `minTimestamp` and `maxTimestamp`.
        metadata.add(new TableColumnMetadata("timestamp", ColumnType.TIMESTAMP_MICRO));
        timestampColumn = metadata.getColumnCount() - 1;
        metadata.add(new TableColumnMetadata("walId", ColumnType.INT));
        walIdColumn = metadata.getColumnCount() - 1;
        metadata.add(new TableColumnMetadata("segmentId", ColumnType.INT));
        segmentIdColumn = metadata.getColumnCount() - 1;
        metadata.add(new TableColumnMetadata("segmentTxn", ColumnType.INT));
        segmentTxnColumn = metadata.getColumnCount() - 1;
        metadata.add(new TableColumnMetadata("structureVersion", ColumnType.LONG));
        structureVersionColumn = metadata.getColumnCount() - 1;
        metadata.add(new TableColumnMetadata("minTimestamp", ColumnType.TIMESTAMP_MICRO));
        minTimestampColumn = metadata.getColumnCount() - 1;
        metadata.add(new TableColumnMetadata("maxTimestamp", ColumnType.TIMESTAMP_MICRO));
        maxTimestampColumn = metadata.getColumnCount() - 1;
        metadata.add(new TableColumnMetadata("rowCount", ColumnType.LONG));
        rowCountColumn = metadata.getColumnCount() - 1;
        metadata.add(new TableColumnMetadata("alterCommandType", ColumnType.SHORT));
        alterCommandTypeColumn = metadata.getColumnCount() - 1;
        METADATA = metadata;
    }
}
