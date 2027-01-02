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

package io.questdb.cairo;

import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.TableDescriptor;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.TableRowCountProbe;
import io.questdb.cairo.view.ViewRead;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.CharSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public abstract class AbstractPartitionFrameCursorFactory implements PartitionFrameCursorFactory {
    private static final IntList NO_COLUMNS = new IntList(0);
    private final IntList authorizedColumnIndexes = new IntList();
    private final IntHashSet authorizedColumns = new IntHashSet();
    private final IntList checkedColumnIndexes = new IntList();
    private final long metadataVersion;
    private final TableDescriptor table;
    private final TableToken tableToken;
    private final boolean updateQuery;
    // the view the scan reads its table through, or null for a read of the table itself
    private final @Nullable ViewRead viewRead;
    private long maxRowCount = Long.MAX_VALUE;
    private long minRowCount;
    private @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions;
    private long pushdownPartitionTableVersion = -1;
    private @Nullable TableRowCountProbe rowCountProbe;
    private @Nullable Snapshot snapshot;
    private @Nullable IntList snapshotColumns;
    private boolean canSharePartitions;
    private boolean isDeferBaseColumns;
    private boolean snapshotRequired;

    AbstractPartitionFrameCursorFactory(
            TableToken tableToken,
            long metadataVersion,
            TableDescriptor table,
            @Nullable ViewRead viewRead,
            boolean updateQuery
    ) {
        this.tableToken = tableToken;
        this.metadataVersion = metadataVersion;
        this.table = table;
        this.viewRead = viewRead;
        this.updateQuery = updateQuery;
    }

    @Override
    public void authorizeSelect(SqlExecutionContext executionContext) throws SqlException {
        authorizeSelect(executionContext, NO_COLUMNS);
    }

    @Override
    public void close() {
        Misc.freeObjList(pushdownFilterConditions);
    }

    @Override
    public @Nullable ObjList<PushdownFilterCondition> getPushdownFilterConditions() {
        return pushdownFilterConditions;
    }

    @Override
    public TableDescriptor getTableDescriptor() {
        return table;
    }

    @Override
    public TableToken getTableToken() {
        return tableToken;
    }

    @Override
    public void setAuthorizedColumnIndexes(IntList columnIndexes) {
        authorizedColumnIndexes.clear();
        authorizedColumnIndexes.addAll(columnIndexes);
        authorizedColumns.clear();
        for (int i = 0, n = columnIndexes.size(); i < n; i++) {
            authorizedColumns.add(columnIndexes.getQuick(i));
        }
    }

    @Override
    public void setPushdownFilterCondition(
            long partitionTableVersion,
            @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions
    ) {
        this.pushdownPartitionTableVersion = partitionTableVersion;
        this.pushdownFilterConditions = pushdownFilterConditions;
    }

    @Override
    public void setRowCountProbe(@Nullable TableRowCountProbe rowCountProbe) {
        this.rowCountProbe = rowCountProbe;
    }

    @Override
    public void setRowCountRange(long minRowCount, long maxRowCount) {
        this.minRowCount = minRowCount;
        this.maxRowCount = maxRowCount;
    }

    @Override
    public boolean supportsTableRowId(TableToken tableToken) {
        return this.tableToken.equals(tableToken);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.meta("on").val(tableToken.getTableName());
    }

    @Override
    public void toSink(@NotNull CharSink<?> sink) {
        sink.putAscii("{\"name\":\"")
                .put(this.getClass().getSimpleName())
                .putAscii("\", \"table\":\"")
                .put(tableToken)
                .putAscii("\"}");
    }

    void authorizeSelect(SqlExecutionContext executionContext, @NotNull IntList readColumnIndexes) throws SqlException {
        final IntList columnIndexes = checkedColumnIndexes;
        columnIndexes.clear();
        columnIndexes.addAll(authorizedColumnIndexes);
        for (int i = 0, n = readColumnIndexes.size(); i < n; i++) {
            final int columnIndex = readColumnIndexes.getQuick(i);
            if (authorizedColumns.excludes(columnIndex)) {
                columnIndexes.add(columnIndex);
            }
        }
        TableReadAuthorizer.authorizeSelect(executionContext, tableToken, viewRead, columnIndexes, table, updateQuery);
    }

    /**
     * The reader of the table for a scan of {@code columnIndexes} that reads the column files itself, which opens no
     * partition of it. The caller lets go of it with {@link TableReader#releaseFrameCursor()}.
     */
    public TableReader openReader(SqlExecutionContext executionContext, @NotNull IntList columnIndexes) throws SqlException {
        authorizeSelect(executionContext, columnIndexes);
        return getReader(executionContext);
    }

    public @Nullable Snapshot getSnapshot() {
        return snapshot;
    }

    public boolean isDeferBaseColumns() {
        return isDeferBaseColumns;
    }

    public boolean isSnapshotRequired() {
        return snapshotRequired;
    }

    public void requireSnapshot() {
        snapshotRequired = true;
    }

    public void setDeferBaseColumns(boolean deferBaseColumns) {
        this.isDeferBaseColumns = deferBaseColumns;
    }

    public void setSnapshotColumns(IntList columnIndexes, boolean canSharePartitions) {
        this.snapshotColumns = columnIndexes;
        this.canSharePartitions = canSharePartitions;
        if (canSharePartitions) {
            snapshotRequired = true;
        }
    }

    public void setSnapshot(Snapshot snapshot) {
        this.snapshot = snapshot;
        if (canSharePartitions && snapshotColumns != null) {
            snapshot.addColumns(snapshotColumns, isIntervalScan() ? table.getTimestampIndex() : -1);
        }
    }

    public void validateTableReference(SqlExecutionContext executionContext) {
        try (TableReader reader = executionContext.getReader(tableToken, metadataVersion)) {
            checkReader(executionContext, reader);
        }
    }

    TableReader getReader(SqlExecutionContext executionContext) {
        final TableReader reader = snapshot == null
                ? executionContext.getReader(tableToken, metadataVersion)
                : snapshot.getReader(this, executionContext, metadataVersion);
        try {
            checkReader(executionContext, reader);
            return reader;
        } catch (Throwable th) {
            reader.releaseFrameCursor(th);
            throw th;
        }
    }

    private void checkReader(SqlExecutionContext executionContext, TableReader reader) {
        if (pushdownPartitionTableVersion > -1) {
            final long currentPartitionTableVersion = reader.getTxFile().getPartitionTableVersion();
            if (currentPartitionTableVersion != pushdownPartitionTableVersion) {
                final boolean hasParquetPushdown = pushdownFilterConditions != null;
                if (!executionContext.isPartitionFormatChangeTolerated()
                        && reader.hasParquetPartitions() != hasParquetPushdown) {
                    throw TableReferenceOutOfDateException.ofPartitionFormatChange(tableToken);
                }
                pushdownPartitionTableVersion = currentPartitionTableVersion;
            }
        }
        final boolean hasDelta = reader.hasAnyDelta();
        final long rowCount = hasDelta ? -1 : reader.size();
        if (rowCountProbe != null) {
            rowCountProbe.setRowCount(rowCount);
        }
        if ((hasDelta ? minRowCount > 0 || maxRowCount < Long.MAX_VALUE : rowCount < minRowCount || rowCount > maxRowCount)
                && !executionContext.isTableRowCountChangeTolerated()) {
            throw TableReferenceOutOfDateException.ofRowCountChange(tableToken);
        }
    }

    public static class Snapshot implements QuietCloseable {
        private final IntHashSet columnSet = new IntHashSet();
        private final IntList columns = new IntList();
        private TableReader anchor;
        private CairoEngine detachedFrom;
        private boolean hasTableScan;
        private boolean isAnchorLeased;
        private TableReaderSnapshot partitions;
        // the snapshot of the latest execution, which the next one opens again unless a batch still reads it
        private TableReaderSnapshot spare;

        @Override
        public void close() {
            final TableReader reader = anchor;
            anchor = null;
            isAnchorLeased = false;
            if (partitions != null) {
                final TableReaderSnapshot snapshot = partitions;
                partitions = null;
                detachedFrom = null;
                snapshot.releaseOwner();
                return;
            }
            if (detachedFrom != null) {
                detachedFrom.attachReader(reader);
                detachedFrom = null;
            }
            Misc.free(reader);
        }

        public synchronized boolean isOpen() {
            return anchor != null || partitions != null;
        }

        protected boolean bind(SqlExecutionContext context, TableReader reader, int attempt) {
            return true;
        }

        private void addColumns(IntList indexes, int timestampIndex) {
            hasTableScan = true;
            for (int i = 0; i < indexes.size(); i++) {
                final int index = indexes.getQuick(i);
                if (columnSet.add(index)) {
                    columns.add(index);
                }
            }
            if (timestampIndex >= 0 && columnSet.add(timestampIndex)) {
                columns.add(timestampIndex);
            }
        }

        private synchronized TableReader getReader(AbstractPartitionFrameCursorFactory source, SqlExecutionContext context, long metadataVersion) {
            final TableToken token = source.tableToken;
            final CairoEngine engine = context.getCairoEngine();
            for (int attempt = 0; ; attempt++) {
                if (anchor == null) {
                    anchor = context.getReader(token, metadataVersion);
                    if (engine.detachReaderIfAttached(anchor)) {
                        detachedFrom = engine;
                    }
                }
                if (bind(context, anchor, attempt)) {
                    if (partitions == null && hasTableScan) {
                        final TableReader reader = leaseAnchorOrGetReaderAtTxn(engine, context);
                        try {
                            partitions = openPartitions(reader);
                        } catch (Throwable th) {
                            Misc.free(reader, th);
                            throw th;
                        }
                    }
                    if (partitions != null) {
                        return source.canSharePartitions ? partitions.acquireReader(token, metadataVersion)
                                : partitions.acquirePrivateReader(source, engine, context, metadataVersion);
                    }
                    return CairoEngine.checkReaderVersion(token, metadataVersion, leaseAnchorOrGetReaderAtTxn(engine, context));
                }
                close();
            }
        }

        private TableReader leaseAnchorOrGetReaderAtTxn(CairoEngine engine, SqlExecutionContext context) {
            // When context.getReader() returned a reader that was already detached (such as a mat view
            // or live view refresh context's fixed base reader), its detachedRefCount is 1 for this
            // snapshot's anchor. Reuse that sole detached lease once instead of borrowing a copy.
            if (detachedFrom == null && !isAnchorLeased && engine.tryLeaseDetachedAnchor(anchor)) {
                isAnchorLeased = true;
                return anchor;
            }
            return engine.getReaderAtTxn(anchor, context, true);
        }

        private TableReaderSnapshot openPartitions(TableReader reader) {
            if (spare == null || !spare.tryOpen(anchor, detachedFrom, reader, columns)) {
                spare = new TableReaderSnapshot();
                spare.tryOpen(anchor, detachedFrom, reader, columns);
            }
            return spare;
        }
    }
}
