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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.pool.WriterPool;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.CursorBatchSource;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

public final class WriterPoolRecordCursorFactory extends AbstractRecordCursorFactory implements BatchSourceProvider {
    private static final int LAST_ACCESS_TIMESTAMP_COLUMN_INDEX = 2;
    private static final RecordMetadata METADATA;
    private static final int OWNERSHIP_REASON_COLUMN_INDEX = 3;
    private static final int OWNER_THREAD_COLUMN_INDEX = 1;
    private static final int TABLE_NAME_COLUMN_INDEX = 0;
    private final CairoEngine cairoEngine;

    public WriterPoolRecordCursorFactory(CairoEngine cairoEngine) {
        super(METADATA);
        this.cairoEngine = cairoEngine;
    }

    @Override
    public ExplainNode explain(ObjList<CharSequence> arguments) {
        return new ExplainNode("Function Scan").table("writer_pool");
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) {
        // The pool lists every table with a pooled writer, including those the principal may not see,
        // so it is an admin-only diagnostic. Authorized per execution, since compiled factories are shared.
        executionContext.getSecurityContext().authorizeSystemAdmin();
        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        WriterPoolCursor writerPoolCursor = new WriterPoolCursor();
        cairoEngine.getWriterPoolEntries(writerPoolCursor);
        return writerPoolCursor;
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
        sink.type("writer_pool");
    }

    private static class WriterPoolCursor extends ConcurrentHashMap.EntryCursor<WriterPool.Entry> implements NoRandomAccessRecordCursor {
        private final ReaderPoolEntryRecord record = new ReaderPoolEntryRecord();
        private long lastAccessTimestamp;
        private long ownerThread;
        private String ownershipReason;
        private TableToken tableToken;

        @Override
        public void close() {
            clear();
            ownershipReason = null;
            tableToken = null;
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            if (super.hasNext()) {
                final WriterPool.Entry poolEntry = getValue();
                ownerThread = poolEntry.getOwnerThread();
                lastAccessTimestamp = poolEntry.getLastReleaseTime();
                tableToken = poolEntry.getTableToken();
                ownershipReason = poolEntry.getOwnershipReason();
                return true;
            }
            return false;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public long size() {
            return -1;
        }

        private class ReaderPoolEntryRecord implements Record {
            @Override
            public long getLong(int col) {
                if (col == OWNER_THREAD_COLUMN_INDEX) {
                    return ownerThread == -1 ? Numbers.LONG_NULL : ownerThread;
                }
                throw CairoException.nonCritical().put("unsupported column number. [column=").put(col).put("]");
            }

            @Override
            public CharSequence getStrA(int col) {
                switch (col) {
                    case TABLE_NAME_COLUMN_INDEX:
                        return tableToken != null ? tableToken.getTableName() : null;
                    case OWNERSHIP_REASON_COLUMN_INDEX:
                        return ownershipReason;
                    default:
                        throw CairoException.nonCritical().put("unsupported column number. [column=").put(col).put("]");
                }
            }

            @Override
            public CharSequence getStrB(int col) {
                return getStrA(col);
            }

            @Override
            public int getStrLen(int col) {
                return TableUtils.lengthOf(getStrA(col));
            }

            @Override
            public long getTimestamp(int col) {
                assert col == LAST_ACCESS_TIMESTAMP_COLUMN_INDEX;
                return lastAccessTimestamp;
            }
        }
    }

    static {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(TABLE_NAME_COLUMN_INDEX, new TableColumnMetadata("table_name", ColumnType.STRING))
                .add(OWNER_THREAD_COLUMN_INDEX, new TableColumnMetadata("owner_thread_id", ColumnType.LONG))
                .add(LAST_ACCESS_TIMESTAMP_COLUMN_INDEX, new TableColumnMetadata("last_access_timestamp", ColumnType.TIMESTAMP_MICRO))
                .add(OWNERSHIP_REASON_COLUMN_INDEX, new TableColumnMetadata("ownership_reason", ColumnType.STRING));
        METADATA = metadata;
    }
}
