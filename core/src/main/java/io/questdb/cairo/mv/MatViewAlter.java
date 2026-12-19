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

package io.questdb.cairo.mv;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.std.Chars;
import io.questdb.std.ObjHashSet;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.locks.Lock;

/**
 * {@code ALTER MATERIALIZED VIEW v [WITH BASE b] AS (<select>)}, once the statement has validated the new SQL: it
 * writes the {@code MAT_VIEW_DEFINITION} event to the view's WAL, under the role-switch commit fence, and every node
 * replaces the view's base table name and SQL text when the event applies.
 * <p>
 * Without a base change, the statement takes no latch: the view keeps its validity, rows and refresh position. A
 * refresh whose base snapshot predates the statement's record of its event may finish with the old SQL. A later refresh
 * waits until the view's WAL applies or skips the event, see {@link MatViewState#isDefinitionPending()}: an incremental
 * refresh defers, and the WAL apply job wakes it as it applies or skips the event, a FULL refresh parks its request
 * until then, and a REFRESH ... RANGE that meets the event pending in the refresh job ends with an error.
 * <p>
 * A base change leaves the view invalid ("base table changed") until {@code REFRESH ... RESUME SKIP BACKLOG} positions
 * it on the new base table. The statement takes the view latch, whether or not the view is valid, waiting while
 * another holder has it as RESUME does, and refuses at once while a FULL refresh is pending. Under the latch it writes
 * the invalidation first, with the backlog-lost marker of a view that has completed a refresh, since the backlog
 * belongs to the old base table, and then the definition event, so that every node sees the view invalid before it
 * sees the new base table, and no RESUME or FULL positioned on the old base table can follow the definition event in
 * the view's WAL. It writes the invalidation also when the view is invalid in memory already: a refresh that failed
 * without a WAL writer, or on a read-only node, left the persisted state valid.
 * <p>
 * Either way the node records the sequencer txn of the definition event, see
 * {@link MatViewState#getPendingDefinitionSeqTxn()}, so that a REFRESH issued right after the statement waits for the
 * new definition, and so does a view ADD COLUMN, DROP COLUMN or ALTER ... AS, which checks itself against it.
 * REFRESH ... RANGE refuses, as those ALTERs do, while the WAL apply of the view is suspended short of the event.
 * <p>
 * The event also carries the base table's id and the column structure version that the statement read before it
 * validated the SQL: a base column change that applies after that read and before the event can switch a bare name of
 * the SQL between a column and a function call, and the WAL apply checks the installed SQL against such changes, see
 * {@link MatViewBareNameGuard#afterDefinitionApplied}.
 */
public final class MatViewAlter {
    private static final Log LOG = LogFactory.getLog(MatViewAlter.class);

    private MatViewAlter() {
    }

    /**
     * Writes the definition event of a validated {@code ALTER MATERIALIZED VIEW ... AS}; see the class description.
     *
     * @param baseTableName        the base table name of the new definition: the current one without a base change
     * @param matViewSql           the new SQL text
     * @param isBaseTableChange    true when the statement moves the view to another base table
     * @param baseTableId          the id of the base table that the statement validated the SQL against
     * @param baseStructureVersion the column structure version of that base table that the statement read before it
     *                             validated the SQL, for the WAL apply's check of the base column changes that apply
     *                             before the event, see {@link MatViewBareNameGuard#afterDefinitionApplied}
     * @throws SqlException                    a refusal of a base change: a pending FULL refresh, or a latch that
     *                                         stays busy until the statement times out
     * @throws io.questdb.cairo.CairoException a read-only refusal, a cancellation or a failed write
     */
    public static void alter(
            @NotNull CairoEngine engine,
            @NotNull SqlExecutionContext executionContext,
            @NotNull TableToken viewToken,
            int viewNamePosition,
            @NotNull String baseTableName,
            @NotNull String matViewSql,
            boolean isBaseTableChange,
            int baseTableId,
            long baseStructureVersion,
            @NotNull MatViewColumnMapping.Summary columnMappingSummary,
            long validatedStructureVersion
    ) throws SqlException {
        final MatViewStateStore stateStore = engine.getMatViewStateStore();
        final MatViewState viewState = stateStore.getViewState(viewToken);
        if (viewState == null || viewState.isDropped()) {
            throw SqlException.$(viewNamePosition, "materialized view does not exist or is not ready for refresh");
        }
        viewState.runAlterValidatedSeamForTesting();

        final long seqTxn;
        final MatViewColumnMapping.Summary publishedSummary;
        if (isBaseTableChange) {
            final AlterResult result = changeBaseTable(
                    engine,
                    executionContext,
                    viewToken,
                    viewState,
                    viewNamePosition,
                    baseTableName,
                    matViewSql,
                    baseTableId,
                    baseStructureVersion,
                    columnMappingSummary,
                    validatedStructureVersion
            );
            seqTxn = result.seqTxn();
            publishedSummary = result.publishedSummary();
        } else {
            try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                seqTxn = MatViewCommitFence.appendMatViewDefinition(engine, walWriter, baseTableName, matViewSql, false, baseTableId, baseStructureVersion);
                publishedSummary = publishAlterColumnMapping(
                        engine,
                        viewState,
                        walWriter,
                        columnMappingSummary,
                        validatedStructureVersion,
                        seqTxn,
                        baseTableName,
                        false
                );
            }
        }
        viewState.runDefinitionEventWrittenSeamForTesting();
        viewState.recordPendingDefinitionSeqTxn(seqTxn);
        viewState.alterSuccess(isBaseTableChange);
        final LogRecord log = LOG.info().$("altered materialized view SQL [view=").$(viewToken)
                .$(", baseTable=").$safe(baseTableName)
                .$(", baseTableChange=").$(isBaseTableChange)
                .$(", seqTxn=").$(seqTxn);
        if (publishedSummary != null) {
            log.$(", unmappedViewColumns=").$safe(publishedSummary.getUnmappedViewColumns())
                    .$(", ignoredQueryColumns=").$safe(publishedSummary.getIgnoredQueryColumns());
        }
        log.I$();
    }

    /**
     * Waits until the view's WAL is applied up to the pending definition event of an {@code ALTER MATERIALIZED VIEW ...
     * AS}, see {@link MatViewState#getPendingDefinitionSeqTxn()}, so that a REFRESH issued right after the statement
     * runs the new SQL. Returns at once with no such statement pending, and when the view's WAL is dropped or its apply
     * is suspended, see {@link MatViewBacklog#isViewWalSuspended(CairoEngine, TableToken, SeqTxnTracker)}, which leaves
     * REFRESH as it was before the statement. Honours the statement timeout and cancellation, as RESUME's wait for the
     * view's WAL does, and refuses with "retry later" once a role switch waits for the statement's role-switch read
     * hold, see {@link #refuseOnRoleSwitch}.
     *
     * @param viewNamePosition the position of the view name in the statement, where the refusal points
     * @throws SqlException a role switch waits for the statement
     */
    public static void awaitPendingDefinition(
            @NotNull CairoEngine engine,
            @NotNull SqlExecutionContext executionContext,
            @NotNull TableToken viewToken,
            int viewNamePosition
    ) throws SqlException {
        final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
        if (viewState == null) {
            return;
        }
        final long pendingSeqTxn = viewState.getPendingDefinitionSeqTxn();
        if (pendingSeqTxn < 0) {
            return;
        }
        final SeqTxnTracker viewSeqTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
        final SqlExecutionCircuitBreaker circuitBreaker = executionContext.getCircuitBreaker();
        // The applied record, not the tracker's writer txn, which a republish resets long after the event applied.
        while (!viewState.hasAppliedDefinition(pendingSeqTxn)) {
            if (MatViewBacklog.isViewWalSuspended(engine, viewToken, viewSeqTracker) || viewSeqTracker.isDropped()) {
                LOG.info().$("materialized view WAL is suspended, not waiting for its new definition [view=").$(viewToken)
                        .$(", definitionSeqTxn=").$(pendingSeqTxn)
                        .I$();
                return;
            }
            refuseOnRoleSwitch(engine, viewToken, viewNamePosition);
            viewState.runDefinitionWaitSeamForTesting();
            circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
            MatViewResume.pauseWait(engine);
        }
    }

    /**
     * Waits until the view's WAL is applied up to the pending definition event of an {@code ALTER MATERIALIZED VIEW ...
     * AS}, see {@link MatViewState#getPendingDefinitionSeqTxn()}, so that a view ADD COLUMN, DROP COLUMN or ALTER ...
     * AS issued right after the statement checks itself against the definition that its own WAL entry applies after,
     * and a REFRESH ... RANGE recomputes its range with that definition. Returns at once with no such statement
     * pending, and once the view's WAL applied the event, or passed it, whatever the WAL's state is then.
     * While the event waits, it refuses a dropped view, and a view whose WAL apply is suspended, see
     * {@link MatViewBacklog#isViewWalSuspended(CairoEngine, TableToken, SeqTxnTracker)}: the WAL then reaches the event
     * only after a user acts, and the definition the statement would run against is unknown until then. A RANGE refuses
     * since its bounds cannot wait in the refresh job the way an incremental or FULL refresh does there. Honours the
     * statement timeout and cancellation, as REFRESH's wait does, and refuses with "retry later" once a role switch
     * waits for the statement's role-switch read hold, see {@link #refuseOnRoleSwitch}.
     *
     * @param viewNamePosition the position of the view name in the statement, where refusals point
     * @throws SqlException a dropped view, a view WAL whose apply is suspended, or a role switch that waits for the
     *                      statement
     */
    public static void awaitPendingDefinitionOrRefuse(
            @NotNull CairoEngine engine,
            @NotNull SqlExecutionContext executionContext,
            @NotNull TableToken viewToken,
            int viewNamePosition
    ) throws SqlException {
        final MatViewState viewState = engine.getMatViewStateStore().getViewState(viewToken);
        if (viewState == null) {
            // a view without a state has no pending definition: alter() refuses it, and the boot load records none
            return;
        }
        final long pendingSeqTxn = viewState.getPendingDefinitionSeqTxn();
        final long pendingPromoteSeqTxn = viewState.getPendingPromoteDefinitionSeqTxn();
        if (pendingSeqTxn < 0 && pendingPromoteSeqTxn < 0) {
            return;
        }
        // the loop reads every state from this tracker, see MatViewBacklog.isViewWalSuspended()
        final SeqTxnTracker viewSeqTracker = engine.getTableSequencerAPI().getTxnTracker(viewToken);
        final SqlExecutionCircuitBreaker circuitBreaker = executionContext.getCircuitBreaker();
        // The applied record never resets, unlike the tracker's writer txn, which a republish resets long after the
        // event applied, so the applied event counts first, whatever the WAL's state is now: a suspension that came
        // after the event applied stops no statement.
        if (pendingSeqTxn >= 0) {
            while (!viewState.hasAppliedDefinition(pendingSeqTxn)) {
                // a dropped view does not exist, whatever stops the apply of its WAL
                if (viewSeqTracker.isDropped()) {
                    throw SqlException.matViewDoesNotExist(viewNamePosition, viewToken.getTableName());
                }
                if (MatViewBacklog.isViewWalSuspended(engine, viewToken, viewSeqTracker)) {
                    throw definitionNotApplied(engine, viewToken, viewNamePosition);
                }
                refuseOnRoleSwitch(engine, viewToken, viewNamePosition);
                viewState.runDefinitionWaitSeamForTesting();
                circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                MatViewResume.pauseWait(engine);
            }
        }
        if (pendingPromoteSeqTxn >= 0) {
            if (!engine.isMatViewWalApplied(viewToken, viewState, pendingPromoteSeqTxn)) {
                while (viewState.getWalAppliedSeqTxn() < pendingPromoteSeqTxn
                        && viewSeqTracker.getWriterTxn() < pendingPromoteSeqTxn) {
                    if (viewSeqTracker.isDropped()) {
                        throw SqlException.matViewDoesNotExist(viewNamePosition, viewToken.getTableName());
                    }
                    if (MatViewBacklog.isViewWalSuspended(engine, viewToken, viewSeqTracker)) {
                        throw definitionNotApplied(engine, viewToken, viewNamePosition);
                    }
                    refuseOnRoleSwitch(engine, viewToken, viewNamePosition);
                    viewState.runDefinitionWaitSeamForTesting();
                    circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                    MatViewResume.pauseWait(engine);
                }
            }
            engine.syncMatViewDefinition(viewToken, viewState);
            viewState.clearPendingPromoteDefinitionSeqTxn(pendingPromoteSeqTxn);
        }
    }

    private static AlterResult changeBaseTable(
            CairoEngine engine,
            SqlExecutionContext executionContext,
            TableToken viewToken,
            MatViewState viewState,
            int viewNamePosition,
            String baseTableName,
            String matViewSql,
            int baseTableId,
            long baseStructureVersion,
            MatViewColumnMapping.Summary columnMappingSummary,
            long validatedStructureVersion
    ) throws SqlException {
        if (viewState.isPendingFullRefresh()) {
            throw fullRefreshPending(viewToken, viewNamePosition);
        }
        final SqlExecutionCircuitBreaker circuitBreaker = executionContext.getCircuitBreaker();
        MatViewResume.lockView(engine, viewState, circuitBreaker, viewToken, viewNamePosition);
        try {
            if (viewState.isPendingFullRefresh()) {
                throw fullRefreshPending(viewToken, viewNamePosition);
            }
            if (viewState.isDropped()) {
                throw SqlException.matViewDoesNotExist(viewNamePosition, viewToken.getTableName());
            }
            final TableToken preCheckBaseToken = engine.getTableTokenIfExists(baseTableName);
            if (preCheckBaseToken != null
                    && (preCheckBaseToken.isDelta() || engine.getTableSequencerAPI().getPendingDeltaTableSwitch(preCheckBaseToken) > 0)) {
                throw SqlException.$(viewNamePosition, "Delta tables are not allowed as base tables [name=").put(baseTableName).put(']');
            }
            try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                // The view's backlog belongs to the old base table, so a view that has completed a refresh needs RESUME
                // SKIP BACKLOG, also when the new base is the old one renamed, with the same table id. A view that never
                // completed a refresh has no backlog, and its next refresh does the initial build.
                final boolean hasRefreshed = viewState.getLastRefreshBaseTxn() != -1;
                final String backlogLostReason = hasRefreshed ? MatViewBacklog.LOST_BASE_TABLE_CHANGED : viewState.getBacklogLostReason();
                final long seqTxn;
                final Lock roleLock = MatViewCommitFence.acquire(engine);
                try {
                    // Re-check against concurrent SET TYPE DELTA under role -> graph order,
                    // matching TableSequencerAPI.beginDeltaTableSwitch, BEFORE resetting view state
                    // so a refused ALTER leaves the view valid and its backlog intact.
                    synchronized (engine.getDependentViewGraph()) {
                        final TableToken currentBaseToken = engine.getTableTokenIfExists(baseTableName);
                        if (currentBaseToken != null
                                && (currentBaseToken.isDelta() || engine.getTableSequencerAPI().getPendingDeltaTableSwitch(currentBaseToken) > 0)) {
                            throw SqlException.$(viewNamePosition, "Delta tables are not allowed as base tables [name=").put(baseTableName).put(']');
                        }
                        walWriter.resetMatViewState(
                                viewState.getLastRefreshBaseTxn(),
                                viewState.getLastRefreshFinishTimestampUs(),
                                true,
                                MatViewBacklog.LOST_BASE_TABLE_CHANGED,
                                viewState.getLastPeriodHi(),
                                viewState.getRefreshIntervals(),
                                viewState.getRefreshIntervalsBaseTxn(),
                                viewState.getBaseTableId(),
                                backlogLostReason
                        );
                        viewState.markAsInvalid(MatViewBacklog.LOST_BASE_TABLE_CHANGED);
                        if (hasRefreshed) {
                            viewState.markBacklogLost(MatViewBacklog.LOST_BASE_TABLE_CHANGED);
                        }
                        seqTxn = walWriter.appendMatViewDefinition(baseTableName, matViewSql, true, baseTableId, baseStructureVersion);
                        engine.getDependentViewGraph().recordPendingBaseTable(viewToken, seqTxn, baseTableName);
                    }
                } finally {
                    roleLock.unlock();
                }
                final MatViewColumnMapping.Summary publishedSummary = publishAlterColumnMapping(
                        engine,
                        viewState,
                        walWriter,
                        columnMappingSummary,
                        validatedStructureVersion,
                        seqTxn,
                        baseTableName,
                        true
                );
                return new AlterResult(seqTxn, publishedSummary);
            }
        } finally {
            // The release wakes the work that published its intent while the statement held the latch, as for RESUME.
            // The statement's outcome is decided by then, so a failure is logged.
            try {
                MatViewRefreshJob.finalizeAndUnlock(engine, engine.getMatViewStateStore(), viewToken, viewState, false);
            } catch (Throwable th) {
                LOG.error().$("could not deliver deferred materialized view work after base table change [view=").$(viewToken)
                        .$(", ex=").$(th)
                        .I$();
            }
        }
    }

    // Publishes the column mapping of a sequenced ALTER ... AS in the view's state, reconciling concurrent view
    // ADD/DROP COLUMN changes against walWriter's post-sequence metadata and rejecting stale or skipped definitions.
    private static @Nullable MatViewColumnMapping.Summary publishAlterColumnMapping(
            CairoEngine engine,
            MatViewState viewState,
            WalWriter walWriter,
            MatViewColumnMapping.Summary validatedSummary,
            long validatedStructureVersion,
            long seqTxn,
            String baseTableName,
            boolean isBaseTableChange
    ) {
        if (!isBaseTableChange && !Chars.equalsIgnoreCase(baseTableName, engine.syncMatViewDefinition(walWriter.getTableToken(), viewState).getBaseTableName())) {
            return null;
        }
        viewState.runAlterDefinitionSequencedSeamForTesting();
        long structureVersion = walWriter.getMetadata().getMetadataVersion();
        MatViewColumnMapping.Summary summary = structureVersion == validatedStructureVersion
                ? validatedSummary
                : MatViewColumnMapping.resummarize(validatedSummary, walWriter.getMetadata());
        while (true) {
            final int status = viewState.publishAlterColumnMappingSummary(summary, seqTxn, structureVersion);
            if (status == MatViewState.ALTER_MAPPING_PUBLISHED) {
                return summary;
            }
            if (status == MatViewState.ALTER_MAPPING_SUPERSEDED) {
                return null;
            }
            final long nextStructureVersion;
            try {
                walWriter.goActive();
                nextStructureVersion = walWriter.getMetadata().getMetadataVersion();
            } catch (Throwable th) {
                LOG.info().$("could not refresh materialized view metadata after ALTER ... AS [view=").$(walWriter.getTableToken())
                        .$(", seqTxn=").$(seqTxn)
                        .$(", ex=").$(th)
                        .I$();
                viewState.clearColumnMappingSummaryForAlterFallback(seqTxn);
                return null;
            }
            if (nextStructureVersion <= structureVersion) {
                viewState.clearColumnMappingSummaryForAlterFallback(seqTxn);
                return null;
            }
            structureVersion = nextStructureVersion;
            summary = MatViewColumnMapping.resummarize(validatedSummary, walWriter.getMetadata());
        }
    }

    // The refusal of a view ALTER or a REFRESH ... RANGE while the WAL apply of the view stops short of a pending
    // definition event. RESUME WAL lifts a suspension; a view in the cairo.wal.apply.suspended.tables list also needs
    // its entry, by dir name, out of the list, which RESUME WAL does not lift.
    private static SqlException definitionNotApplied(CairoEngine engine, TableToken viewToken, int viewNamePosition) {
        return putResumeWalHint(
                SqlException.$(viewNamePosition, "materialized view WAL is suspended with an earlier ALTER MATERIALIZED VIEW ... AS not applied, "),
                engine,
                viewToken
        );
    }

    private static SqlException fullRefreshPending(TableToken viewToken, int viewNamePosition) {
        return SqlException.$(viewNamePosition, "materialized view full refresh is pending, retry later [view=")
                .put(viewToken.getTableName()).put(']');
    }

    // Appends to a refusal what lifts the suspension of the view's WAL apply: RESUME WAL, after the removal of the view
    // from the cairo.wal.apply.suspended.tables list, which RESUME WAL does not lift, when the list holds it.
    static SqlException putResumeWalHint(SqlException e, CairoEngine engine, TableToken viewToken) {
        final ObjHashSet<String> suspendedTables = engine.getConfiguration().getWalApplySuspendedTables();
        if (suspendedTables != null && suspendedTables.contains(viewToken.getDirName())) {
            e.put("remove ").put(viewToken.getDirName()).put(" from cairo.wal.apply.suspended.tables and ");
        }
        return e.put("run ALTER MATERIALIZED VIEW ").put(viewToken.getTableName()).put(" RESUME WAL first");
    }

    // pg-wire re-executes a prepared statement under the role-switch read lock (PGPipelineEntry.executeFenced()). A role
    // switch, such as a demote, waits for that read hold, and every fenced commit that starts meanwhile waits behind it,
    // so a statement that waits for the view's WAL there would hold them all until the WAL applies or the statement
    // times out. The statement stops waiting with "retry later" instead, as RESUME does on a busy latch, see
    // MatViewResume.lockView().
    static void refuseOnRoleSwitch(CairoEngine engine, TableToken viewToken, int viewNamePosition) throws SqlException {
        if (engine.isRoleSwitchWaitingForCurrentReadHold()) {
            throw MatViewResume.busy(viewToken, viewNamePosition);
        }
    }

    private record AlterResult(long seqTxn, @Nullable MatViewColumnMapping.Summary publishedSummary) {
    }
}
