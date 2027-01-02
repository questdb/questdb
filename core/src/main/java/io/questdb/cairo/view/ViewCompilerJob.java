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

package io.questdb.cairo.view;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.MetadataCacheWriter;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.mp.Job;
import io.questdb.std.Misc;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public class ViewCompilerJob implements Job, QuietCloseable {
    // Not final: LogFactory.enableGuaranteedLogging() swaps in a logger that never drops a line, so a
    // test can assert a line the async log would drop when its ring is full.
    @SuppressWarnings("FieldMayBeFinal")
    private static Log LOG = LogFactory.getLog(ViewCompilerJob.class);
    private final ObjList<TableToken> compileViewsSink = new ObjList<>();
    private final ViewCompilerExecutionContext compilerExecutionContext;
    private final ViewCompilerTask compilerTask = new ViewCompilerTask();
    private final CairoEngine engine;
    private final ObjList<TableToken> invalidateViewsSink = new ObjList<>();
    private final int sharedQueryWorkerCount;
    private final ViewStateStore stateStore;
    private final ViewGraph viewGraph;

    public ViewCompilerJob(int workerId, CairoEngine engine, int sharedQueryWorkerCount) {
        this(engine, sharedQueryWorkerCount);
    }

    public ViewCompilerJob(CairoEngine engine, int sharedQueryWorkerCount) {
        try {
            this.engine = engine;
            this.sharedQueryWorkerCount = sharedQueryWorkerCount;
            this.compilerExecutionContext = engine.createViewCompilerContext(sharedQueryWorkerCount);
            this.viewGraph = engine.getViewGraph();
            this.stateStore = engine.getViewStateStore();
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    @TestOnly
    public ViewCompilerJob(int workerId, CairoEngine engine) {
        this(engine, 1);
    }

    /**
     * Used on a background thread at startup to compile all views.
     * Compiling views initializes view state and hydrates metadata cache.
     */
    public static void compileAllViews(
            CairoEngine engine,
            SqlExecutionContext executionContext,
            ObjList<TableToken> tempSink
    ) {
        // One run for the whole pass, so that a DDL that waits for the run, which holds its table,
        // locks no table between two views of the pass.
        final ViewStateStore stateStore = engine.getViewStateStore();
        stateStore.startCompileRun();
        try {
            final ObjHashSet<TableToken> tableTokens = new ObjHashSet<>();
            engine.getTableTokens(tableTokens, false);
            final ObjList<TableToken> tokens = tableTokens.getList();

            LOG.info().$("compiling views").$();
            final MicrosecondClock microsClock = engine.getConfiguration().getMicrosecondClock();
            for (int i = 0, n = tokens.size(); i < n; i++) {
                final TableToken token = tokens.getQuick(i);
                if (token.isView()) {
                    compileView(engine, executionContext, token, microsClock.getTicks(), tempSink);
                }
            }
        } catch (CairoException e) {
            LogRecord l = e.isCritical() ? LOG.critical() : LOG.error();
            l.$safe(e.getFlyweightMessage()).$();
        } finally {
            stateStore.finishCompileRun();
            Path.clearThreadLocals();
        }
    }

    @Override
    public Job cloneInstance() {
        return new ViewCompilerJob(engine, sharedQueryWorkerCount);
    }

    @Override
    public void close() {
        LOG.debug().$("view compiler job closing").$();
        Misc.free(compilerExecutionContext);
    }

    @Override
    public void closeInstance() {
        close();
    }

    @Override
    public boolean run(@NotNull WorkerContext workerContext) {
        return processNotifications();
    }

    private static void compileView(
            CairoEngine engine,
            SqlExecutionContext executionContext,
            TableToken requestedToken,
            long updateTimestamp,
            ObjList<TableToken> invalidateViewsSink
    ) {
        final ViewDefinition viewDefinition = engine.getViewGraph().getViewDefinition(requestedToken);
        if (viewDefinition == null) {
            // the view could have been dropped concurrently
            if (!engine.isTableDropped(requestedToken)) {
                LOG.error().$("cannot compile view, missing view definition [token=").$(requestedToken).I$();
            }
            return;
        }
        // The view can have been renamed after the request. updateViewState() skips it when it is older than the rename,
        // but a busy retry, which keeps its first token, can stand for a newer request.
        final TableToken viewToken = viewDefinition.getViewToken();

        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            // view went from invalid to valid state
            // we should also update view metadata, if there was a change
            final ViewMetadata viewMetadata = getUpdatedViewMetadata(
                    viewToken,
                    compiler,
                    compiler.generateViewFactory(viewDefinition.getViewSql(), executionContext)
            );
            reset(engine, viewToken, viewMetadata, updateTimestamp);
        } catch (SqlException | CairoException e) {
            if (isTableLocked(e)) {
                // The lock of a table the view reads tells nothing about the view: keep the state
                // of the view and of the views over it, and compile the view again later.
                final long retryTimestamp = engine.getViewStateStore().scheduleCompileBusyRetry(viewToken, updateTimestamp);
                LOG.info().$("view compile met a table lock [view=").$safe(viewToken.getTableName())
                        .$(", reason=").$safe(e.getFlyweightMessage())
                        .$(", updateTimestamp=").$(updateTimestamp)
                        .$(", retryTimestamp=").$(retryTimestamp)
                        .I$();
            } else {
                invalidate(engine, viewToken, e.getFlyweightMessage(), updateTimestamp, invalidateViewsSink);
            }
        } catch (Throwable e) {
            invalidate(engine, viewToken, e.getMessage(), updateTimestamp, invalidateViewsSink);
        }
    }

    // checks for view metadata changes
    // returns new view metadata if there is a change, otherwise returns null
    private static @Nullable ViewMetadata getUpdatedViewMetadata(
            TableToken viewToken,
            SqlCompiler compiler,
            RecordCursorFactory viewFactory
    ) {
        try (
                RecordCursorFactory factory = viewFactory;
                TableMetadata currentMetadata = compiler.getEngine().getTableMetadata(viewToken)
        ) {
            final RecordMetadata newMetadata = factory.getMetadata();
            final int columnCount = newMetadata.getColumnCount();
            if (currentMetadata == null || currentMetadata.getColumnCount() != columnCount) {
                return ViewMetadata.newInstance(viewToken, newMetadata);
            }

            boolean metadataChanged = false;
            for (int i = 0; i < columnCount; i++) {
                final String colName = newMetadata.getColumnName(i);
                final int newColType = newMetadata.getColumnType(i);
                final int oldColIndex = currentMetadata.getColumnIndexQuiet(colName);
                if (oldColIndex != i) {
                    metadataChanged = true;
                    break;
                }
                final int oldColType = currentMetadata.getColumnType(i);
                if (oldColType != newColType) {
                    metadataChanged = true;
                    break;
                }
            }
            if (newMetadata.getTimestampIndex() != currentMetadata.getTimestampIndex()) {
                metadataChanged = true;
            }
            return metadataChanged ? ViewMetadata.newInstance(viewToken, newMetadata) : null;
        }
    }

    private static void invalidate(
            CairoEngine engine,
            TableToken tableToken,
            CharSequence invalidationReason,
            long updateTimestamp,
            ObjList<TableToken> invalidateViewsSink
    ) {
        invalidateDependentViews(engine, tableToken, invalidationReason, updateTimestamp, invalidateViewsSink);
        if (tableToken.isView()) {
            updateViewState(engine, tableToken, true, invalidationReason, null, updateTimestamp);
        }
    }

    private static void invalidateDependentViews(
            CairoEngine engine,
            TableToken tableToken,
            CharSequence invalidationReason,
            long updateTimestamp,
            ObjList<TableToken> invalidateViewsSink
    ) {
        invalidateViewsSink.clear();
        engine.getViewGraph().getDependentViews(tableToken, invalidateViewsSink);
        for (int i = 0, n = invalidateViewsSink.size(); i < n; i++) {
            final TableToken viewToken = invalidateViewsSink.get(i);
            updateViewState(engine, viewToken, true, invalidationReason, null, updateTimestamp);
        }
    }

    // Another thread holds, or is taking, the lock of a table the view reads: the reader pool
    // reports it, or the optimiser wraps the pool's report.
    private static boolean isTableLocked(Throwable e) {
        return e instanceof EntryLockedException || (e instanceof SqlException sqlException && sqlException.isTableLocked());
    }

    private static void reset(CairoEngine engine, TableToken tableToken, @Nullable ViewMetadata viewMetadata, long updateTimestamp) {
        if (tableToken == null || !tableToken.isView()) {
            LOG.error().$("cannot reset view state, not a view token [token=").$(tableToken).I$();
            return;
        }
        updateViewState(engine, tableToken, false, null, viewMetadata, updateTimestamp);
    }

    // if viewMetadata is null, no metadata update needed
    private static void updateViewState(
            CairoEngine engine,
            TableToken viewToken,
            boolean invalid,
            CharSequence invalidationReason,
            @Nullable ViewMetadata viewMetadata,
            long updateTimestamp
    ) {
        final ViewDefinition viewDefinition = engine.getViewGraph().getViewDefinition(viewToken);
        if (viewDefinition == null) {
            LOG.info().$("view definition is missing, probably dropped concurrently [token=").$(viewToken).I$();
            return;
        }

        final ViewState viewState = engine.getViewStateStore().getViewState(viewToken);
        if (viewState == null) {
            LOG.info().$("view state is missing, probably dropped concurrently [token=").$(viewToken).I$();
            return;
        }

        try {
            viewState.lockForWrite();
            // Skip stale updates - if a more recent update has already been applied
            if (updateTimestamp < viewState.getUpdateTimestamp()) {
                LOG.debug().$("skipping stale view state update [view=").$safe(viewToken.getTableName())
                        .$(", staleTimestamp=").$(updateTimestamp)
                        .$(", currentTimestamp=").$(viewState.getUpdateTimestamp())
                        .I$();
                return;
            }

            // A view flipping to invalid is an outage for everything that reads it, and this is the
            // only line that records it -- compileView's catch blocks route the exception straight to
            // invalidate() without logging it. Log the flip at ERROR so an operator watching for ERROR
            // (e.g. across an upgrade) sees it instead of having to poll view_status.
            //
            // Only the flip from a locally verified state. This method also runs on RE-assertion of an
            // already-invalid state (SqlCompilerImpl.compileExecutionModel enqueues a recompile from
            // its catch-all, so every failed query that merely names a broken view lands here again;
            // promoting those turned one broken view polled at 1 Hz into ~86k ERROR lines a day), and
            // on the initial compile of a freshly replicated view whose base tables may still be
            // downloading in parallel. Both isInvalid() and isAwaitingInitialCompile() are read before
            // updateState below, so they still describe the prior state.
            final boolean isError = invalid && !viewState.isInvalid() && !viewState.isAwaitingInitialCompile();
            final LogRecord log = isError ? LOG.error() : LOG.info();
            log.$("updating view state [view=").$safe(viewToken.getTableName())
                    .$(", invalid=").$(invalid)
                    .$(", reason=").$safe(invalidationReason)
                    .$(", updateTimestamp=").$(updateTimestamp)
                    .I$();
            viewState.updateState(invalid, invalidationReason, viewMetadata, updateTimestamp);

            if (viewMetadata != null) {
                try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
                    metadataRW.hydrateTable(viewMetadata);
                }
            }
        } finally {
            viewState.unlockAfterWrite();
        }
    }

    private void compile(TableToken tableToken, long updateTimestamp, boolean isBusyRetry) {
        if (isBusyRetry) {
            // the views over the view got compiles of their own from the request that met the lock
            compileView(engine, compilerExecutionContext, tableToken, updateTimestamp, invalidateViewsSink);
            return;
        }
        compileDependentViews(tableToken, updateTimestamp);
        if (tableToken.isView()) {
            compileView(engine, compilerExecutionContext, tableToken, updateTimestamp, invalidateViewsSink);
        }
    }

    private void compileDependentViews(TableToken tableToken, long updateTimestamp) {
        compileViewsSink.clear();
        viewGraph.getDependentViews(tableToken, compileViewsSink);
        for (int i = 0, n = compileViewsSink.size(); i < n; i++) {
            final TableToken viewToken = compileViewsSink.get(i);
            compileView(engine, compilerExecutionContext, viewToken, updateTimestamp, invalidateViewsSink);
        }
    }

    private boolean processNotifications() {
        // Only before the first task: a drain never runs a busy retry that it scheduled, so it ends
        // while the lock it met lasts, also on the thread that holds the lock.
        stateStore.enqueueDueCompileBusyRetries();
        if (!stateStore.tryDequeueCompilerTask(compilerTask)) {
            return false;
        }
        // One run for the whole drain, so that the run stays running between the two borrows of
        // a table that one view compile makes, and between views. A DDL that waits for a run,
        // which holds its table, then never locks the table in the middle of the drain.
        stateStore.startCompileRun();
        try {
            do {
                compile(compilerTask.tableToken, compilerTask.updateTimestamp, compilerTask.isBusyRetry);
            } while (stateStore.tryDequeueCompilerTask(compilerTask));
        } finally {
            stateStore.finishCompileRun();
        }
        return false;
    }
}
