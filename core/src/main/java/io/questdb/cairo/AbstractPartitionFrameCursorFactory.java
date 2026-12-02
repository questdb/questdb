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
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.PushdownFilterExtractor;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.CharSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

abstract class AbstractPartitionFrameCursorFactory implements PartitionFrameCursorFactory {
    private static final IntList NO_COLUMNS = new IntList(0);
    private final IntList authorizedColumnIndexes = new IntList();
    private final IntHashSet authorizedColumns = new IntHashSet();
    private final IntList checkedColumnIndexes = new IntList();
    private final ObjList<CharSequence> columnNames = new ObjList<>();
    // the views below the scan's view whose columns a read that sets a variable takes, see setOverriddenReadLenders()
    private final ObjList<String> overriddenReadLenders = new ObjList<>();
    // whether the statement sets an OVERRIDABLE variable of the view the scan reads through, see authorizeSelect()
    private final boolean isViewReadOverridden;
    private final long metadataVersion;
    private final TableDescriptor table;
    private final TableToken tableToken;
    private final boolean updateQuery;
    private final String viewName;
    private final int viewPosition;
    private final LowerCaseCharSequenceHashSet viewReadColumns;
    private long maxRowCount = Long.MAX_VALUE;
    private long minRowCount;
    private @Nullable ObjList<PushdownFilterExtractor.PushdownFilterCondition> pushdownFilterConditions;
    private long pushdownPartitionTableVersion = -1;
    private @Nullable TableRowCountProbe rowCountProbe;

    AbstractPartitionFrameCursorFactory(
            TableToken tableToken,
            long metadataVersion,
            TableDescriptor table,
            @Nullable String viewName,
            int viewPosition,
            boolean isViewReadOverridden,
            boolean updateQuery
    ) {
        this.tableToken = tableToken;
        this.metadataVersion = metadataVersion;
        this.table = table;
        this.viewName = viewName;
        this.viewPosition = viewPosition;
        this.isViewReadOverridden = isViewReadOverridden;
        this.updateQuery = updateQuery;
        this.viewReadColumns = viewName != null ? new LowerCaseCharSequenceHashSet() : null;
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
    public @Nullable ObjList<PushdownFilterExtractor.PushdownFilterCondition> getPushdownFilterConditions() {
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

    /**
     * Sets the views below the view the scan reads its table through whose columns a read that sets an OVERRIDABLE
     * variable takes, see {@code ScanPlan.getOverriddenReadLenders()} and {@link #authorizeSelect}.
     */
    public void setOverriddenReadLenders(ObjList<String> viewNames) {
        overriddenReadLenders.clear();
        overriddenReadLenders.addAll(viewNames);
    }

    @Override
    public void setPushdownFilterCondition(
            long partitionTableVersion,
            @Nullable ObjList<PushdownFilterExtractor.PushdownFilterCondition> pushdownFilterConditions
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
        final SecurityContext securityContext = executionContext.getSecurityContext();
        final IntList columnIndexes = checkedColumnIndexes;
        columnIndexes.clear();
        columnIndexes.addAll(authorizedColumnIndexes);
        for (int i = 0, n = readColumnIndexes.size(); i < n; i++) {
            final int columnIndex = readColumnIndexes.getQuick(i);
            if (authorizedColumns.excludes(columnIndex)) {
                columnIndexes.add(columnIndex);
            }
        }
        if (viewName != null) {
            // reading table via view, check access to view
            final CairoEngine engine = executionContext.getCairoEngine();
            final TableToken viewToken = engine.verifyTableName(viewName);
            final ViewDefinition viewDefinition = engine.getViewGraph().getViewDefinition(viewToken);
            if (viewDefinition == null) {
                throw SqlException.viewDoesNotExist(viewPosition, viewName);
            }
            securityContext.authorizeSelect(viewDefinition);

            // Columns the view does not lend require explicit permission. That includes every column of a table the
            // dependency maps do not record, which a dependency-collector gap or a rename of the table after the
            // view was created can cause. A read that sets none of the OVERRIDABLE variables of the view reads what
            // the view lends to every read, what it lends only to such reads, see
            // ViewDefinition.OTHER_READ_COLUMN_PREFIX, and what the views it reads lend as they are defined now. A
            // read that sets one can make the view read any column the variable sees, so it reads only the columns
            // the view and the views below it whose bodies the value reaches lend every read, see
            // ViewGraph.collectOverriddenReadColumns().
            columnNames.clear();
            if (columnIndexes.size() > 0) {
                viewReadColumns.clear();
                if (isViewReadOverridden) {
                    engine.getViewGraph().collectOverriddenReadColumns(engine, viewDefinition, overriddenReadLenders, tableToken.getTableName(), viewReadColumns);
                } else {
                    engine.getViewGraph().collectReadColumns(engine, viewDefinition, tableToken.getTableName(), true, viewReadColumns);
                }
                if (viewReadColumns.excludes("*")) {
                    for (int i = 0, n = columnIndexes.size(); i < n; i++) {
                        final String columnName = table.getColumnName(columnIndexes.getQuick(i));
                        if (viewReadColumns.excludes(columnName)) {
                            columnNames.add(columnName);
                        }
                    }
                }
            }
            if (columnNames.size() > 0) {
                securityContext.authorizeSelect(tableToken, columnNames);
            }
        } else if (columnIndexes.size() > 0) {
            columnNames.clear();
            for (int i = 0, n = columnIndexes.size(); i < n; i++) {
                final String columnName = table.getColumnName(columnIndexes.getQuick(i));
                columnNames.add(columnName);
            }
            securityContext.authorizeSelect(tableToken, columnNames);
        } else {
            if (!updateQuery) {
                securityContext.authorizeSelectOnAnyColumn(tableToken);
            }
        }
    }

    TableReader getReader(SqlExecutionContext executionContext) {
        final TableReader reader = executionContext.getReader(
                tableToken,
                metadataVersion
        );
        if (pushdownPartitionTableVersion > -1) {
            final long currentPartitionTableVersion = reader.getTxFile().getPartitionTableVersion();
            if (currentPartitionTableVersion != pushdownPartitionTableVersion) {
                final boolean hasParquetPushdown = pushdownFilterConditions != null;
                if (!executionContext.isPartitionFormatChangeTolerated()
                        && reader.hasParquetPartitions() != hasParquetPushdown) {
                    Misc.free(reader);
                    throw TableReferenceOutOfDateException.ofPartitionFormatChange(tableToken);
                }
                pushdownPartitionTableVersion = currentPartitionTableVersion;
            }
        }
        final long rowCount = reader.size();
        if (rowCountProbe != null) {
            rowCountProbe.setRowCount(rowCount);
        }
        if ((rowCount < minRowCount || rowCount > maxRowCount) && !executionContext.isTableRowCountChangeTolerated()) {
            Misc.free(reader);
            throw TableReferenceOutOfDateException.ofRowCountChange(tableToken);
        }
        return reader;
    }
}
