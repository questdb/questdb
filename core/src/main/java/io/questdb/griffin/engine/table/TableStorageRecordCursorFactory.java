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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.ProjectableRecordCursorFactory;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableDiskSizeCache;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.CursorBatchSource;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Backs {@code table_storage()}: one row per user table with its partitioning, partition count, row count and on-disk
 * size, the last from {@link TableDiskSizeCache}. Each value loads on first access, so a query reads only the files
 * its projection and filter need. A table dropped or renamed after the cursor listed it keeps its row, with NULL in
 * the values it had not loaded yet.
 */
public class TableStorageRecordCursorFactory extends ProjectableRecordCursorFactory implements BatchSourceProvider {
    private static final int DISK_SIZE = 5;
    private static final int LOADED_COUNTS = 8;
    private static final int LOADED_DISK_SIZE = 4;
    private static final int LOADED_METADATA = 1;
    private static final int LOADED_TXN = 2;
    private static final int LOADED_ALL = LOADED_METADATA | LOADED_TXN | LOADED_DISK_SIZE | LOADED_COUNTS;
    private static final RecordMetadata METADATA;
    private static final int PARTITION_BY = 2;
    private static final int PARTITION_COUNT = 3;
    private static final int ROW_COUNT = 4;
    private static final int TABLE_NAME = 0;
    private static final int WAL_ENABLED = 1;
    private final CairoConfiguration configuration;
    private final CairoEngine engine;
    private @Nullable int[] columnMap;
    private TableStorageRecordCursor cursor = new TableStorageRecordCursor();
    private TableDiskSizeCache.DiskSizeScratch diskSizeScratch;
    private Path path;
    private TxReader txReader;

    public TableStorageRecordCursorFactory(CairoEngine engine) {
        super(METADATA);
        this.configuration = engine.getConfiguration();
        this.engine = engine;
        this.txReader = new TxReader(configuration.getFilesFacade());
        this.path = new Path();
    }

    @Override
    public void _close() {
        // Close the cursor before nulling txReader: TableStorageRecordCursor.close()
        // clears the outer txReader field, so the field must stay set until the cursor
        // close attempt completes. freeBestEffort() never throws, so the fields are
        // always nulled even when a close fails.
        Throwable failure = Misc.freeBestEffort(null, cursor);
        this.cursor = null;
        failure = Misc.freeBestEffort(failure, txReader);
        this.txReader = null;
        failure = Misc.freeBestEffort(failure, path);
        this.path = null;
        failure = Misc.freeBestEffort(failure, diskSizeScratch);
        this.diskSizeScratch = null;
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public ExplainNode explain(ObjList<CharSequence> arguments) {
        return new ExplainNode("Function Scan").table("table_storage");
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) {
        return cursor.of(executionContext);
    }

    @Override
    public boolean isReadOnDemand() {
        return true;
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
    public void setQueryProjectedMetadata(RecordMetadata metadata) {
        super.setQueryProjectedMetadata(metadata);
        if (metadata == null) {
            columnMap = null;
            return;
        }
        final int count = metadata.getColumnCount();
        final int[] map = new int[count];
        for (int i = 0; i < count; i++) {
            map[i] = METADATA.getColumnIndex(metadata.getColumnName(i));
        }
        columnMap = map;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("table_storage()");
    }

    private class TableStorageRecordCursor implements NoRandomAccessRecordCursor {
        private final TableStorageRecord record = new TableStorageRecord();
        private final ObjHashSet<TableToken> tableBucket = new ObjHashSet<>();
        // the non-system tables the principal may see, in registry order
        private final ObjList<TableToken> tables = new ObjList<>();
        private SqlExecutionCircuitBreaker circuitBreaker;
        private SqlExecutionContext executionContext;
        private SecurityContext securityContext;
        private int tableIndex = -1;

        @Override
        public void close() {
            tableBucket.clear();
            executionContext = null;
            securityContext = null;
            tables.clear();
            // The factory nulls txReader once it is freed; a cursor closed after the
            // factory (late close on an error path) must not dereference it.
            final TxReader txReader = TableStorageRecordCursorFactory.this.txReader;
            if (txReader != null) {
                txReader.clear();
            }
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            if (tableIndex + 1 < tables.size()) {
                record.of(tables.getQuick(++tableIndex));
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
            return tables.size();
        }

        @Override
        public void toTop() {
            tableIndex = -1;
        }

        private TableStorageRecordCursor of(SqlExecutionContext executionContext) {
            this.executionContext = executionContext;
            circuitBreaker = executionContext.getCircuitBreaker();
            securityContext = executionContext.getSecurityContext();
            engine.getTableTokens(tableBucket, false);
            // CREATE and RENAME list a table before its name resolves, see TableNameRegistryRW.registerName()
            tables.clear();
            for (int i = 0, n = tableBucket.size(); i < n; i++) {
                final TableToken token = tableBucket.get(i);
                if (
                        !token.isSystem()
                                && securityContext.isTableVisible(token)
                                && token.equals(engine.getTableTokenIfExists(token.getTableName()))
                ) {
                    tables.add(token);
                }
            }
            toTop();
            return this;
        }

        private class TableStorageRecord implements Record {
            private long diskSize;
            private boolean isPartitionByNull;
            private int loaded;
            private int partitionBy;
            private long partitionCount;
            private long rowCount;
            private int timestampType;
            private TableToken token;

            @Override
            public boolean getBool(int col) {
                if (sourceCol(col) == WAL_ENABLED) {
                    return token.isWal();
                }
                throw new UnsupportedOperationException();
            }

            @Override
            public long getLong(int col) {
                return switch (sourceCol(col)) {
                    case PARTITION_COUNT -> {
                        loadCounts();
                        yield partitionCount;
                    }
                    case ROW_COUNT -> {
                        loadCounts();
                        yield rowCount;
                    }
                    case DISK_SIZE -> {
                        loadDiskSize();
                        yield diskSize;
                    }
                    default -> throw new UnsupportedOperationException();
                };
            }

            @Override
            public @Nullable CharSequence getStrA(int col) {
                return switch (sourceCol(col)) {
                    case TABLE_NAME -> token.getTableName();
                    case PARTITION_BY -> {
                        loadMetadata();
                        yield isPartitionByNull ? null : PartitionBy.toString(partitionBy);
                    }
                    default -> throw new UnsupportedOperationException();
                };
            }

            private int sourceCol(int col) {
                return columnMap != null ? columnMap[col] : col;
            }

            @Override
            public @Nullable CharSequence getStrB(int col) {
                return getStrA(col);
            }

            @Override
            public int getStrLen(int col) {
                return TableUtils.lengthOf(getStrA(col));
            }

            // A non-WAL DROP or RENAME removes the table directory before it retires the table name.
            private boolean hasTableVanished() {
                if (isTokenStale()) {
                    return true;
                }
                if (token.isWal()) {
                    return false;
                }
                path.of(configuration.getDbRoot()).concat(token.getDirName()).concat(TableUtils.TXN_FILE_NAME);
                // A new table can bring a _txn file back to the same directory, but only after the
                // engine retired the name of this one, which the second token check then sees.
                return !configuration.getFilesFacade().exists(path.$()) || isTokenStale();
            }

            private boolean isTokenStale() {
                final TableToken current = engine.getTableTokenIfExists(token.getTableName());
                return current == null || !current.equals(token);
            }

            // _txn does not count the rows of Delta data
            private void loadCounts() {
                loadTxn();
                if ((loaded & LOADED_COUNTS) == 0) {
                    if (txReader.hasAnyDelta()) {
                        // Both values must describe the snapshot whose Delta catalogs we read.
                        try (TableReader reader = executionContext.getReader(token)) {
                            rowCount = reader.getLogicalRowCount();
                            partitionCount = reader.getPartitionCount();
                            loaded |= LOADED_COUNTS;
                        } catch (CairoException | TableReferenceOutOfDateException e) {
                            if (!hasTableVanished()) {
                                throw e;
                            }
                            setTableGone();
                        }
                    } else {
                        loaded |= LOADED_COUNTS;
                    }
                }
            }

            private void loadDiskSize() {
                if ((loaded & LOADED_DISK_SIZE) == 0) {
                    boolean isMeasuring = false;
                    // Hold a TableMetadata lease across _txn reads and directory walks so non-WAL RENAME/DROP
                    // and WAL purge cannot race with open handles inside the table directory on Windows.
                    try (TableMetadata metadata = engine.getTableMetadata(token)) {
                        readMetadata(metadata);
                        if ((loaded & LOADED_TXN) == 0) {
                            readTxn();
                            loaded |= LOADED_TXN;
                        }
                        isMeasuring = true;
                        if (diskSizeScratch == null) {
                            diskSizeScratch = new TableDiskSizeCache.DiskSizeScratch();
                        }
                        diskSize = engine.getTableDiskSizeCache().getDiskSize(
                                token,
                                txReader,
                                timestampType,
                                partitionBy,
                                path,
                                diskSizeScratch,
                                circuitBreaker
                        );
                        loaded |= LOADED_DISK_SIZE;
                    } catch (CairoException | TableReferenceOutOfDateException e) {
                        if (isMeasuring || !hasTableVanished()) {
                            throw e;
                        }
                        setTableGone();
                    }
                }
            }

            private void loadMetadata() {
                if ((loaded & LOADED_METADATA) == 0) {
                    try (TableMetadata metadata = engine.getTableMetadata(token)) {
                        readMetadata(metadata);
                    } catch (CairoException | TableReferenceOutOfDateException e) {
                        if (!hasTableVanished()) {
                            throw e;
                        }
                        setTableGone();
                    }
                }
            }

            private void loadTxn() {
                if ((loaded & LOADED_TXN) == 0) {
                    try (TableMetadata metadata = engine.getTableMetadata(token)) {
                        readMetadata(metadata);
                        readTxn();
                        loaded |= LOADED_TXN;
                    } catch (CairoException | TableReferenceOutOfDateException e) {
                        if (!hasTableVanished()) {
                            throw e;
                        }
                        setTableGone();
                    }
                }
            }

            private void of(@NotNull TableToken token) {
                this.token = token;
                this.loaded = 0;
                this.isPartitionByNull = false;
            }

            private void readMetadata(TableMetadata metadata) {
                if ((loaded & LOADED_METADATA) == 0) {
                    partitionBy = metadata.getPartitionBy();
                    timestampType = metadata.getTimestampType();
                    loaded |= LOADED_METADATA;
                }
            }

            private void readTxn() {
                path.of(configuration.getDbRoot()).concat(token.getDirName());
                try {
                    TableUtils.setTxReaderPath(txReader, path, timestampType, partitionBy);
                    TableUtils.safeReadTxn(txReader, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
                    rowCount = txReader.getRowCount();
                    partitionCount = txReader.getPartitionCount();
                } finally {
                    // Unmap and close _txn before releasing TableMetadata so Windows DDL never meets a lingering handle.
                    txReader.closeTxnFile();
                }
            }

            // keeps the values of the completed loads: the query may have read them already, in its filter for one
            private void setTableGone() {
                if ((loaded & LOADED_METADATA) == 0) {
                    isPartitionByNull = true;
                }
                if ((loaded & LOADED_COUNTS) == 0) {
                    partitionCount = Numbers.LONG_NULL;
                    rowCount = Numbers.LONG_NULL;
                }
                if ((loaded & LOADED_DISK_SIZE) == 0) {
                    diskSize = Numbers.LONG_NULL;
                }
                loaded = LOADED_ALL;
            }
        }
    }

    static {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("tableName", ColumnType.STRING));
        metadata.add(new TableColumnMetadata("walEnabled", ColumnType.BOOLEAN));
        metadata.add(new TableColumnMetadata("partitionBy", ColumnType.STRING));
        metadata.add(new TableColumnMetadata("partitionCount", ColumnType.LONG));
        metadata.add(new TableColumnMetadata("rowCount", ColumnType.LONG));
        metadata.add(new TableColumnMetadata("diskSize", ColumnType.LONG));
        METADATA = metadata;
    }
}
