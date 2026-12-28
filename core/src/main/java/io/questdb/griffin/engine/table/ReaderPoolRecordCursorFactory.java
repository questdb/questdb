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
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.pool.AbstractMultiTenantPool;
import io.questdb.cairo.pool.ReaderPool;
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

public final class ReaderPoolRecordCursorFactory extends AbstractRecordCursorFactory implements BatchSourceProvider {
    private static final int CURRENT_TXN_COLUMN_INDEX = 3;
    private static final int LAST_ACCESS_TIMESTAMP_COLUMN_INDEX = 2;
    private static final RecordMetadata METADATA;
    private static final int OWNER_THREAD_COLUMN_INDEX = 1;
    private static final int TABLE_NAME_COLUMN_INDEX = 0;
    private final CairoEngine cairoEngine;

    public ReaderPoolRecordCursorFactory(CairoEngine cairoEngine) {
        super(METADATA);
        this.cairoEngine = cairoEngine;
    }

    @Override
    public ExplainNode explain(ObjList<CharSequence> arguments) {
        return new ExplainNode("Function Scan").table("reader_pool");
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) {
        // The pool lists every table with a pooled reader, including those the principal may not see,
        // so it is an admin-only diagnostic. Authorized per execution, since compiled factories are shared.
        executionContext.getSecurityContext().authorizeSystemAdmin();
        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        ReaderPoolCursor readerPoolCursor = new ReaderPoolCursor(cairoEngine.getConfiguration().getPoolSegmentSize());
        cairoEngine.getReaderPoolEntries(readerPoolCursor);
        return readerPoolCursor;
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
        sink.type("reader_pool");
    }

    private static class ReaderPoolCursor extends ConcurrentHashMap.EntryCursor<AbstractMultiTenantPool.Entry<ReaderPool.R>> implements NoRandomAccessRecordCursor {
        private final int poolSegmentSize;
        private final ReaderPoolEntryRecord record = new ReaderPoolEntryRecord();
        private int allocationIndex = 0;
        private long currentTxn;
        private long lastAccessTimestamp;
        private long owner_thread;
        private AbstractMultiTenantPool.Entry<ReaderPool.R> poolEntry;
        private TableToken tableToken;

        private ReaderPoolCursor(int poolSegmentSize) {
            this.poolSegmentSize = poolSegmentSize;
        }

        @Override
        public void close() {
            clear();
            poolEntry = null;
            tableToken = null;
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            TableReader reader;
            do {
                if (!selectPoolEntry()) {
                    return false;
                }
                // Volatile read because the owner is set by other thread(s).
                // It ensures everything the other thread wrote to other fields before (volatile) writing the 'owner'
                // will become visible too (Synchronizes-With Order).
                // This does not imply the individual fields will be consistent. Why? There are other threads modifying
                // entries concurrently with us reading them. So e.g. the 'reader' field can be changed after we read
                // 'owner'. So what's the point of volatile read? It ensures we don't read arbitrary stale data.
                owner_thread = poolEntry.getOwnerVolatile(allocationIndex);
                lastAccessTimestamp = poolEntry.getReleaseOrAcquireTime(allocationIndex);
                reader = poolEntry.getTenant(allocationIndex);
                allocationIndex++;
            } while (reader == null);
            currentTxn = reader.getTxn();
            tableToken = reader.getTableToken();
            return true;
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
            super.toTop();
            allocationIndex = 0;
            poolEntry = null;
        }

        private boolean selectPoolEntry() {
            for (; ; ) {
                if (poolEntry == null) {
                    // either we just started the iteration or the last Entry did not have
                    // anything chained. let's advance in the CHM iterator
                    assert allocationIndex == 0;
                    if (!super.hasNext()) {
                        return false;
                    }
                    poolEntry = getValue();
                    return true;
                } else if (allocationIndex == poolSegmentSize) {
                    // we exhausted all slots in the current Entry
                    // let's see if there is another Entry chained
                    poolEntry = poolEntry.getNext();
                    allocationIndex = 0;
                } else {
                    // the current entry still has slots to inspect
                    return true;
                }
            }
        }

        private class ReaderPoolEntryRecord implements Record {
            @Override
            public long getLong(int col) {
                switch (col) {
                    case OWNER_THREAD_COLUMN_INDEX:
                        return owner_thread == -1 ? Numbers.LONG_NULL : owner_thread;
                    case CURRENT_TXN_COLUMN_INDEX:
                        return currentTxn;
                    default:
                        throw CairoException.nonCritical().put("unsupported column number. [column=").put(col).put("]");
                }
            }

            @Override
            public CharSequence getStrA(int col) {
                assert col == TABLE_NAME_COLUMN_INDEX;
                return tableToken.getTableName();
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
                .add(CURRENT_TXN_COLUMN_INDEX, new TableColumnMetadata("current_txn", ColumnType.LONG));
        METADATA = metadata;
    }
}
