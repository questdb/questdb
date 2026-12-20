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

package io.questdb.cutlass.http.processors;

import io.questdb.Telemetry;
import io.questdb.TelemetryEvent;
import io.questdb.TelemetryOrigin;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitFailedException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.StagedTableWriter;
import io.questdb.cairo.StagedTableWriterBatch;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cutlass.line.tcp.DefaultColumnTypes;
import io.questdb.cutlass.line.tcp.LineTcpParser;
import io.questdb.cutlass.line.tcp.SymbolCache;
import io.questdb.cutlass.line.tcp.TableStructureAdapter;
import io.questdb.cutlass.line.tcp.WalTableUpdateDetails;
import io.questdb.std.LowerCaseUtf8SequenceObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Pool;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.tasks.TelemetryTask;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.locks.Lock;

public class LineHttpTudCache implements QuietCloseable {
    private final boolean autoCreateNewColumns;
    private final boolean autoCreateNewTables;
    private final MemoryMARW ddlMem = Vm.getCMARWInstance();
    private final DefaultColumnTypes defaultColumnTypes;
    private final ObjList<WalTableUpdateDetails> droppedTuds = new ObjList<>();
    private final CairoEngine engine;
    private final TableCreateException parseException = new TableCreateException();
    private final Path path = new Path();
    private final StagedTableWriterBatch<WalTableUpdateDetails> stagedBatch = new StagedTableWriterBatch<>();
    private final StringSink tableNameUtf16 = new StringSink();
    private final TableStructureAdapter tableStructureAdapter;
    private final LowerCaseUtf8SequenceObjHashMap<WalTableUpdateDetails> tableUpdateDetails = new LowerCaseUtf8SequenceObjHashMap<>();
    private final Telemetry<TelemetryTask> telemetry;
    private boolean committedAnyInLastBatch = false;
    private boolean distressed = false;

    public LineHttpTudCache(
            CairoEngine engine,
            boolean autoCreateNewColumns,
            boolean autoCreateNewTables,
            DefaultColumnTypes defaultColumnTypes,
            int defaultPartitionBy
    ) {
        this.engine = engine;
        this.telemetry = engine.getTelemetry();
        this.autoCreateNewColumns = autoCreateNewColumns;
        this.autoCreateNewTables = autoCreateNewTables;
        this.defaultColumnTypes = defaultColumnTypes;
        this.tableStructureAdapter = new TableStructureAdapter(engine.getConfiguration(), this.defaultColumnTypes, defaultPartitionBy, true);
    }

    public void clear() {
        ObjList<Utf8Sequence> keys = tableUpdateDetails.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            Utf8Sequence tableName = tableUpdateDetails.keys().get(i);
            WalTableUpdateDetails tud = tableUpdateDetails.get(tableName);
            if (distressed) {
                Misc.free(tud);
            } else {
                tud.rollback();
            }
        }
        if (distressed) {
            tableUpdateDetails.clear();
            distressed = false;
        }
        stagedBatch.clear();
        droppedTuds.clear();
    }

    @Override
    public void close() {
        // Close happens when HTTP connection is closed
        ObjList<Utf8Sequence> keys = tableUpdateDetails.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            Utf8Sequence tableName = tableUpdateDetails.keys().get(i);
            WalTableUpdateDetails tud = tableUpdateDetails.get(tableName);
            Misc.free(tud);
        }
        tableUpdateDetails.clear();
        stagedBatch.clear();
        droppedTuds.clear();
        Misc.free(ddlMem);
        Misc.free(path);
    }

    public void commitAll() throws Throwable {
        committedAnyInLastBatch = false;
        validatePreCommit();
        if (hasDirectStagedWriter()) {
            commitAllWithStagedWriters();
            return;
        }
        // Commit buffered Delta tables before WAL tables so fallback busy refusals happen first.
        commitLoop(true);
        commitLoop(false);
    }

    public WalTableUpdateDetails getTableUpdateDetails(
            SecurityContext securityContext,
            @NotNull LineTcpParser parser,
            Pool<SymbolCache> symbolCachePool
    ) throws TableCreateException {
        int key = tableUpdateDetails.keyIndex(parser.getMeasurementName());
        if (key < 0) {
            WalTableUpdateDetails tud = tableUpdateDetails.valueAt(key);
            // We only need to check for rename, drop, or completed WAL->Delta switch if there are no
            // uncommitted rows; it's too taxing to check for them for every row.
            final boolean isStaleWalAfterSwitch = tud.getWriter() instanceof WalWriter
                    && engine.getDeltaTableCoordinator().isSwitchComplete(tud.getTableToken(), -1);
            if (!tud.isFirstRow()
                    || !(tud.isTableRenamed() || engine.isTableDropped(tud.getTableToken()) || isStaleWalAfterSwitch)) {
                // The cache lives as long as the TCP connection, but every HTTP request on that
                // connection authenticates separately, so the identity that created this entry is
                // not necessarily the identity writing now. Rebind it, otherwise the commit would
                // be authorized as whoever happened to write to this table first on this
                // connection and a later, less privileged request would inherit their INSERT
                // permission.
                tud.updateSecurityContext(securityContext);
                return tud;
            } else {
                // Table was renamed, we need to evict this TUD from cache
                tableUpdateDetails.removeAt(key);
                Misc.free(tud);
                // continue and re-create the tud
                key = -key - 1;
            }
        }

        tableNameUtf16.clear();
        Utf8s.utf8ToUtf16(parser.getMeasurementName(), tableNameUtf16);
        TableToken tableToken = getOrCreateTable(securityContext, parser, tableNameUtf16);
        if (!engine.isWalTable(tableToken)) {
            throw parseException.of("cannot insert in non-WAL table", null);
        }

        TelemetryTask.store(telemetry, TelemetryOrigin.ILP_HTTP, TelemetryEvent.ILP_RESERVE_WRITER);
        // check if table on disk is WAL
        path.of(engine.getConfiguration().getDbRoot());
        Utf8String nameUtf8 = Utf8String.newInstance(parser.getMeasurementName());
        WalTableUpdateDetails tud = new WalTableUpdateDetails(
                engine,
                securityContext,
                engine.getTableWriterAPI(tableToken, "ilpHttp"),
                defaultColumnTypes,
                nameUtf8,
                symbolCachePool,
                -1,
                false,
                Long.MAX_VALUE
        );

        tableUpdateDetails.putAt(key, nameUtf8, tud);
        return tud;
    }

    public boolean hasCommittedAny() {
        return committedAnyInLastBatch;
    }

    public void reset() {
        ObjList<Utf8Sequence> keys = tableUpdateDetails.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            Utf8Sequence tableName = tableUpdateDetails.keys().get(i);
            WalTableUpdateDetails tud = tableUpdateDetails.get(tableName);
            Misc.free(tud);
        }
        tableUpdateDetails.clear();
        stagedBatch.clear();
        droppedTuds.clear();
    }

    public void setDistressed() {
        this.distressed = true;
    }

    // Stage all direct Delta writers before committing any table so busy refusals (503) happen
    // with zero rows committed across the request.
    private void commitAllWithStagedWriters() throws Throwable {
        stagedBatch.clear();
        droppedTuds.clear();
        Throwable failure = null;
        try {
            final boolean hasWalWriter = prepareStagedWriters();
            if (stagedBatch.size() == 0) {
                commitLoop(false);
            } else {
                stagedBatch.sortAndCheckDuplicates();
                stagedBatch.acquireAndStage(engine, true, droppedTuds);
                if (stagedBatch.size() == 0) {
                    removeDroppedTuds();
                    validatePreCommit();
                    commitLoop(false);
                } else {
                    commitUnderRoleFence(hasWalWriter);
                }
            }
        } catch (Throwable th) {
            failure = th;
        } finally {
            failure = finishStagedBatch(failure);
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void commitLoop(boolean deltaOnly) throws Throwable {
        boolean droppedTableFound;
        do {
            droppedTableFound = false;
            ObjList<Utf8Sequence> keys = tableUpdateDetails.keys();
            for (int i = 0, n = keys.size(); i < n; i++) {
                Utf8Sequence tableName = keys.getQuick(i);
                WalTableUpdateDetails tud = tableUpdateDetails.get(tableName);
                if (!tud.isDropped() && (tud.getWriter() instanceof StagedTableWriter) != deltaOnly) {
                    continue;
                }
                try {
                    if (!tud.isDropped()) {
                        final boolean hadRows = tud.getWriter() != null && tud.getWriter().getUncommittedRowCount() > 0;
                        tud.commit(false);
                        if (hadRows) {
                            committedAnyInLastBatch = true;
                        }
                    }
                } catch (CommitFailedException e) {
                    // We can ignore dropped tables and simply roll back the transaction
                    if (!e.isTableDropped()) {
                        // This real commit error, abort the batch commit
                        throw e.getReason();
                    } else {
                        // Remove dropped table TUD from cache
                        // and repeat the commit procedure
                        tud.setIsDropped();
                    }
                }

                if (tud.isDropped()) {
                    tableUpdateDetails.remove(tableName);
                    Misc.free(tud);
                    droppedTableFound = true;
                    break;
                }
            }
        } while (droppedTableFound);
    }

    private void commitNonStagedWritersUnderFence() throws Throwable {
        final ObjList<Utf8Sequence> keys = tableUpdateDetails.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final WalTableUpdateDetails tud = tableUpdateDetails.get(keys.getQuick(i));
            if (tud.isDropped()) {
                droppedTuds.add(tud);
                continue;
            }
            final TableWriterAPI writer = tud.getWriter();
            if (writer == null || writer instanceof StagedTableWriter || writer.getUncommittedRowCount() <= 0) {
                continue;
            }
            try {
                tud.commitUnderRoleSwitchFence();
                committedAnyInLastBatch = true;
                markErrorIfTableRenamed(tud);
            } catch (CommitFailedException e) {
                if (!e.isTableDropped()) {
                    throw e.getReason();
                }
                droppedTuds.add(tud);
            }
        }
    }

    private void commitUnderRoleFence(boolean hasWalWriter) throws Throwable {
        final Lock roleLock = engine.getRoleSwitchReadLock();
        final Lock switchFence = hasWalWriter ? engine.getDeltaTableCoordinator().getSwitchFenceReadLock() : null;
        roleLock.lock();
        try {
            if (switchFence != null) {
                switchFence.lock();
            }
            try {
                if (engine.isReadOnlyMode()) {
                    throw CairoException.readOnlyAccess();
                }
                if (hasWalWriter) {
                    validatePreCommit();
                }
                commitNonStagedWritersUnderFence();
                if (stagedBatch.acceptAll(true, droppedTuds)) {
                    committedAnyInLastBatch = true;
                }
            } finally {
                if (switchFence != null) {
                    switchFence.unlock();
                }
            }
        } finally {
            roleLock.unlock();
        }
    }

    private @Nullable Throwable finishStagedBatch(@Nullable Throwable primaryFailure) {
        final Throwable cleanupFailure = stagedBatch.finishAll(primaryFailure);
        for (int i = 0, n = stagedBatch.size(); i < n; i++) {
            if (stagedBatch.isAccepted(i)) {
                committedAnyInLastBatch = true;
                markErrorIfTableRenamed(stagedBatch.getTag(i));
            }
        }
        removeDroppedTuds();
        stagedBatch.clear();
        if (cleanupFailure == null) {
            return primaryFailure;
        }
        if (primaryFailure == null) {
            return cleanupFailure;
        }
        if (cleanupFailure != primaryFailure) {
            primaryFailure.addSuppressed(cleanupFailure);
        }
        return primaryFailure;
    }

    private TableToken getOrCreateTable(SecurityContext securityContext, @NotNull LineTcpParser parser, StringSink tableNameUtf16) throws TableCreateException {
        int maxFileNameLength = engine.getConfiguration().getMaxFileNameLength();
        if (!TableUtils.isValidTableName(tableNameUtf16, maxFileNameLength)) {
            throw parseException.of("invalid table name", null);
        }
        TableToken tableToken = engine.getTableTokenIfExists(tableNameUtf16);
        int status = engine.getTableStatus(path, tableToken);
        if (status != TableUtils.TABLE_EXISTS) {
            if (!autoCreateNewTables) {
                throw parseException.of("table does not exist, creating new tables is disabled", null);
            }
            if (!autoCreateNewColumns) {
                throw parseException.of("table does not exist, cannot create table, creating new columns is disabled", null);
            }
            // validate that parser entities do not contain NULLs
            TableStructureAdapter tsa = tableStructureAdapter.of(tableNameUtf16, parser);

            for (int i = 0, n = tsa.getColumnCount(); i < n; i++) {
                CharSequence columnName = tsa.getColumnNameNoValidation(i);
                if (!TableUtils.isValidColumnName(columnName, maxFileNameLength)) {
                    throw parseException.of("invalid column name", columnName);
                }
                final int columnType = tsa.getColumnType(i);
                if (columnType == LineTcpParser.ENTITY_TYPE_NULL) {
                    throw parseException.of("invalid column type", columnName);
                } else if (columnType == ColumnType.DECIMAL) {
                    throw parseException.of("decimal columns must be created manually", columnName);
                }
            }
            tableToken = engine.createTable(securityContext, ddlMem, path, true, tsa, false, TableUtils.TABLE_KIND_REGULAR_TABLE);
        }
        // A mat view with a REFRESH LIMIT accepts direct backfill into its frozen zone,
        // so it is the one non-TABLE kind this gate lets through.
        if (tableToken != null && tableToken.getType() != TableToken.Type.TABLE && !engine.isBackfillableMatView(tableToken)) {
            if (engine.isMatViewBackfillOpening(tableToken)) {
                // an ALTER MATERIALIZED VIEW ... SET REFRESH LIMIT waits in the view's WAL, and its apply opens this
                // gate without user action: LineHttpProcessorState answers the marked refusal with a status the client
                // retries
                throw MatViewBackfillValidator.refreshLimitPendingRefusal(tableToken);
            }
            throw parseException.of("cannot modify " + tableToken.getType().keyword(), tableToken.getTableName());
        }
        return tableToken;
    }

    private boolean hasDirectStagedWriter() {
        final ObjList<Utf8Sequence> keys = tableUpdateDetails.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final WalTableUpdateDetails tud = tableUpdateDetails.get(keys.getQuick(i));
            if (!tud.isDropped()
                    && tud.getWriter() instanceof StagedTableWriter sw
                    && tud.getWriter().getUncommittedRowCount() > 0
                    && sw.prefersStagedCommit()) {
                return true;
            }
        }
        return false;
    }

    private void markErrorIfTableRenamed(WalTableUpdateDetails tud) {
        if (tud.isWal() && tud.getTableToken() != engine.getTableTokenIfExists(tud.getTableToken().getTableName())) {
            tud.setWriterInError();
        }
    }

    private boolean prepareStagedWriters() {
        boolean hasWalWriter = false;
        final ObjList<Utf8Sequence> keys = tableUpdateDetails.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final WalTableUpdateDetails tud = tableUpdateDetails.get(keys.getQuick(i));
            if (tud.isDropped()) {
                droppedTuds.add(tud);
                continue;
            }
            final TableWriterAPI writer = tud.getWriter();
            if (writer == null || writer.getUncommittedRowCount() <= 0) {
                continue;
            }
            if (writer instanceof StagedTableWriter dw) {
                tud.authorizeCommit();
                try {
                    final TableToken currentToken = dw.prepareForStagedCommit();
                    if (currentToken != null) {
                        stagedBatch.addPrepared(dw, currentToken, tud);
                    }
                } catch (CairoException ex) {
                    if (!ex.isTableDropped()) {
                        throw ex;
                    }
                    droppedTuds.add(tud);
                }
            } else if (writer instanceof WalWriter) {
                hasWalWriter = true;
            }
        }
        removeDroppedTuds();
        return hasWalWriter;
    }

    private void removeDroppedTuds() {
        for (int i = 0, n = droppedTuds.size(); i < n; i++) {
            final WalTableUpdateDetails tud = droppedTuds.getQuick(i);
            tud.setIsDropped();
            final Utf8Sequence tableName = tud.getTableNameUtf8();
            if (tableUpdateDetails.get(tableName) == tud) {
                tableUpdateDetails.remove(tableName);
                Misc.free(tud);
            }
        }
        droppedTuds.clear();
    }

    // Refuse view frozen-zone violations and pending WAL->Delta mode switches before the first commit
    // so retryable 503 responses never follow a partial commit.
    private void validatePreCommit() {
        ObjList<Utf8Sequence> keys = tableUpdateDetails.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            WalTableUpdateDetails tud = tableUpdateDetails.get(keys.getQuick(i));
            if (tud.isDropped() || tud.isFirstRow()) {
                continue;
            }
            if (tud.getTableToken().isMatView()) {
                tud.authorizeCommit();
                // the cache takes only WAL tables, and a materialized view is always one
                ((WalWriter) tud.getWriter()).validateUncommittedUserRows();
            } else if (tud.getWriter() instanceof WalWriter ww && ww.needsDeltaSwitch()) {
                throw CairoException.tableModeTransition()
                        .put("Delta table switch is pending or complete [table=").put(tud.getTableToken()).put(']');
            }
        }
    }

    public static class TableCreateException extends Exception {
        private String msg;
        private CharSequence token;

        public String getMsg() {
            return msg;
        }

        public CharSequence getToken() {
            return token;
        }

        TableCreateException of(String message, CharSequence token) {
            this.msg = message;
            this.token = token;
            return this;
        }
    }
}
