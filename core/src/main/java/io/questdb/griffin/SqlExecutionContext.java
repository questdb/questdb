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

package io.questdb.griffin;

import io.questdb.MessageBus;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.pool.ResourcePoolSupervisor;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.engine.functions.rnd.SharedRandom;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.model.RuntimeIntervalModelBuilder;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWaitRegistration;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimal64;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Rnd;
import io.questdb.std.Transient;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Path;
import io.questdb.std.str.Sinkable;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;
import java.util.concurrent.atomic.AtomicBoolean;

public interface SqlExecutionContext extends Sinkable, Closeable {

    // Returns true when a bare name in a top-level select list that matches no column reads as a call to the
    // zero-argument function of that name, so `SELECT version FROM t` calls version(). CREATE MATERIALIZED VIEW
    // turns this off, so a view's SQL spells each function call with parentheses, and so does a passthrough
    // materialized view's refresh: a bare name in its stored query that stops resolving means the base table lost
    // that column.
    default boolean allowBareNoArgFunctionCalls() {
        return true;
    }

    // Returns true when the context doesn't require all SQL functions to be deterministic.
    // Deterministic-only functions are enforced e.g. when compiling a mat view.
    boolean allowNonDeterministicFunctions();

    default void awaitPageFrameSequences() {
    }

    void changePageFrameSizes(int minRows, int maxRows);

    default void clearCancelledFlag(AtomicBoolean expected) {
        getCircuitBreaker().clearCancelledFlag(expected);
        getSimpleCircuitBreaker().clearCancelledFlag(expected);
    }

    default void clearCancelledFlag(AtomicBoolean expected, long expectedGeneration) {
        getCircuitBreaker().clearCancelledFlag(expected, expectedGeneration);
        getSimpleCircuitBreaker().clearCancelledFlag(expected, expectedGeneration);
    }

    void clearWindowContext();

    @Override
    default void close() {
    }

    /**
     * Configures the window of a window function that generation builds: partitioned when it has a partition record.
     */
    default void configureWindowContext(
            @Nullable VirtualRecord partitionByRecord,
            @Nullable RecordSink partitionBySink,
            @Transient @Nullable ColumnTypes keyTypes,
            boolean isOrdered,
            int scanDirection,
            int orderByDirection,
            int framingMode,
            long rowsLo,
            char rowsLoUnit,
            int rowsLoExprPos,
            int rowsLoKindPos,
            long rowsHi,
            char rowsHiUnit,
            int rowsHiExprPos,
            int rowsHiKindPos,
            int exclusionKind,
            int exclusionKindPos,
            int timestampIndex,
            int timestampType,
            boolean ignoreNulls,
            int nullsDescPos
    ) throws SqlException {
        configureWindowContext(partitionByRecord != null, partitionByRecord, partitionBySink, keyTypes, isOrdered,
                scanDirection, orderByDirection, framingMode, rowsLo, rowsLoUnit, rowsLoExprPos, rowsLoKindPos, rowsHi,
                rowsHiUnit, rowsHiExprPos, rowsHiKindPos, exclusionKind, exclusionKindPos, timestampIndex, timestampType,
                ignoreNulls, nullsDescPos);
    }

    /**
     * Configures the window of a window function, see {@link WindowContext#isPartitioned()}: binding passes no
     * partition record or sink, generation passes both for a partitioned window.
     */
    void configureWindowContext(
            boolean isPartitioned,
            @Nullable VirtualRecord partitionByRecord,
            @Nullable RecordSink partitionBySink,
            @Transient @Nullable ColumnTypes keyTypes,
            boolean isOrdered,
            int scanDirection,
            int orderByDirection,
            int framingMode,
            long rowsLo,
            char rowsLoUnit,
            int rowsLoExprPos,
            int rowsLoKindPos,
            long rowsHi,
            char rowsHiUnit,
            int rowsHiExprPos,
            int rowsHiKindPos,
            int exclusionKind,
            int exclusionKindPos,
            int timestampIndex,
            int timestampType,
            boolean ignoreNulls,
            int nullsDescPos
    ) throws SqlException;

    /**
     * Configures the window of every row, which no partition, order or frame narrows: a RANGE frame from the first row
     * to the last that excludes no row, over rows in no particular order and without a designated timestamp.
     */
    default void configureWindowOverEveryRow() throws SqlException {
        configureWindowContext(null, null, null, false, RecordCursorFactory.SCAN_DIRECTION_OTHER, -1,
                WindowExpression.FRAMING_RANGE, Long.MIN_VALUE, (char) 0, 0, 0, Long.MAX_VALUE, (char) 0, 0, 0,
                WindowExpression.EXCLUDE_NO_OTHERS, 0, -1, ColumnType.UNDEFINED, false, 0);
    }

    default void containsSecret(boolean b) {
    }

    default boolean containsSecret() {
        return false;
    }

    default void copyCancelledFlagsTo(CancellationBinding circuitBreakerTarget, CancellationBinding simpleCircuitBreakerTarget) {
        getCircuitBreaker().copyCancelledFlagTo(circuitBreakerTarget);
        getSimpleCircuitBreaker().copyCancelledFlagTo(simpleCircuitBreakerTarget);
    }

    /**
     * Binds the next wait of {@code wait} to this execution: its cancellation signal, its timer and its wake interval.
     */
    default void bindTaskWait(TaskWaitRegistration wait) {
        FiberCancellationSignal cancel = SuspensionScope.getCancellationSignal();
        long generation = SuspensionScope.getCancellationSignalGeneration();
        if (cancel == null) {
            final CancellationBinding binding = SuspensionScope.getCancellationBindingScratch();
            getCircuitBreaker().copyCancelledFlagTo(binding);
            if (binding.getFlag() instanceof FiberCancellationSignal signal) {
                cancel = signal;
                generation = binding.getGeneration(signal);
            }
        }
        final CairoEngine engine = getCairoEngine();
        final var configuration = engine.getConfiguration();
        wait.of(engine.getTimerShards(), configuration.getMillisecondClock(),
                Math.max(1, configuration.getQueryContinuationWakeIntervalMillis()), cancel, generation,
                SuspensionScope.getSupplementalCancellationSignal(), SuspensionScope.getSupplementalCancellationSignalGeneration());
    }

    default TaskWaitRegistration createTaskWait(TaskWaitRegistration.Source source) {
        final TaskWaitRegistration wait = new TaskWaitRegistration(source);
        bindTaskWait(wait);
        return wait;
    }

    default Rnd getAsyncRandom() {
        return SharedRandom.getAsyncRandom(getCairoEngine().getConfiguration());
    }

    BindVariableService getBindVariableService();

    @NotNull
    CairoEngine getCairoEngine();

    @NotNull
    SqlExecutionCircuitBreaker getCircuitBreaker();

    boolean getCloneSymbolTables();

    Decimal128 getDecimal128();

    Decimal256 getDecimal256();

    Decimal64 getDecimal64();

    /**
     * Returns the resources of the execution that runs on this context, or null when none runs.
     */
    default @Nullable SqlExecutionResources getExecutionResources() {
        return null;
    }

    default @Nullable ExecutionState getExecutionState() {
        return null;
    }

    int getIntervalFunctionType();

    /**
     * Returns the dynamic-interval plan handoff generation: zero outside EXPLAIN, negative while
     * EXPLAIN prepares its base cursor, and positive while it renders the successfully prepared plan.
     */
    default long getIntervalPlanGeneration() {
        return 0;
    }

    /**
     * The query budget captured when this cursor opened, if its nested SQL shares an enclosing execution's budget.
     */
    default @Nullable MemoryTracker getInheritedQueryMemoryTracker() {
        return null;
    }

    int getJitMode();

    QueryEngine getQueryEngine();

    /**
     * Returns the compile of a live view's SELECT that this context runs, which the code that starts the compile sets
     * through {@link #setLiveViewCompileMode}, or {@link LiveViewCompileMode#NONE} outside such a compile. It is the kind
     * of the compile, which the kind of the context bounds, see {@link #isLiveViewRefresh()}: the refresh context runs
     * only {@link LiveViewCompileMode#REFRESH} compiles, and any other context runs every other kind.
     */
    default LiveViewCompileMode getLiveViewCompileMode() {
        return LiveViewCompileMode.NONE;
    }

    /**
     * Returns the tracker bound to the currently active workload, or
     * {@code null} between workloads. The workload entry point sets it via
     * {@link #setMemoryTracker(MemoryTracker)} on acquisition and clears it
     * on workload end.
     */
    @Nullable
    default MemoryTracker getMemoryTracker() {
        return null;
    }

    default @NotNull MessageBus getMessageBus() {
        return getCairoEngine().getMessageBus();
    }

    default TableRecordMetadata getMetadataForWrite(TableToken tableToken, long desiredVersion) {
        return getCairoEngine().getLegacyMetadata(tableToken, desiredVersion);
    }

    default TableRecordMetadata getMetadataForWrite(TableToken tableToken) {
        return getMetadataForWrite(tableToken, TableUtils.ANY_TABLE_VERSION);
    }

    long getMicrosecondTimestamp();

    long getNanosecondTimestamp();

    /**
     * Gets the current timestamp with specified precision.
     *
     * @param timestampType the timestamp precision type (micros or nanos)
     * @return current timestamp value in the specified precision
     */
    long getNow(int timestampType);

    int getNowTimestampType();

    int getPageFrameMaxRows();

    int getPageFrameMinRows();

    QueryFutureUpdateListener getQueryFutureUpdateListener();

    /**
     * The connection context that owns this execution's protocol registrations. A cursor-scoped context returns the
     * connection that opened it and keeps that cursor's memory tracker while the connection serves other queries.
     */
    default SqlExecutionContext getQueryRegistryOwnerContext() {
        return this;
    }

    /**
     * Returns the protocol execution owner currently mounted on this context, or {@code -1}.
     */
    default long getQueryRegistryOwnerId() {
        return -1;
    }

    /**
     * Returns the variables the client declared outside the text of the statement it sent, or
     * {@code null} for none: the assignments of a DECLARE block, without the DECLARE keyword,
     * such as {@code @from := '2026-01-01', @to := dateadd('d', 1, @from)}. A text without an
     * assignment declares none as well: an empty one, which the HTTP endpoints pass for a request
     * without variables, or one of blanks and comments alone. The parser reads them as a DECLARE
     * block that opens the text {@link #getQueryVariablesSqlText()} returns, when that text is a
     * statement that reads them: a query, or an INSERT of a query's rows. It never reads them in
     * another text it parses with this context.
     * <p>
     * The parser reads them at {@link SqlParser#QUERY_VARIABLES_POSITION}, which no other text
     * reaches, so an error in them, however late the compile or the cursor reports it, has a
     * position at or past it, and every other error a position before it.
     */
    default @Nullable CharSequence getQueryVariables() {
        return null;
    }

    /**
     * Returns the text of the statement the client sent {@link #getQueryVariables()} with, or
     * {@code null} when that returns {@code null}.
     */
    default @Nullable CharSequence getQueryVariablesSqlText() {
        return null;
    }

    Rnd getRandom();

    default TableReader getReader(TableToken tableToken, long version) {
        final TableReader reader = getCairoEngine().getReader(tableToken, version, this.getReaderPoolSupervisor());
        reader.setMemoryTracker(getMemoryTracker());
        return reader;
    }

    default TableReader getReader(TableToken tableToken) {
        final TableReader reader = getCairoEngine().getReader(tableToken, this.getReaderPoolSupervisor());
        reader.setMemoryTracker(getMemoryTracker());
        return reader;
    }

    /**
     * The reader-pool supervisor that table-reader borrows made through this context are
     * attributed to (for query-scoped reader-leak detection). Carried on the execution
     * context rather than a carrier/thread local so it survives a continuation that parks
     * and resumes on a different worker. Returns {@code null} when no supervisor is active.
     */
    default ResourcePoolSupervisor<TableReader> getReaderPoolSupervisor() {
        return null;
    }

    long getRequestFd();

    /**
     * Returns the variables the client sent with the request this context runs, or {@code null}
     * for none, for the log lines that show the statements it runs. Unlike
     * {@link #getQueryVariables()}, they last for the whole request, and the parser never reads
     * them.
     */
    default @Nullable CharSequence getRequestVariables() {
        return null;
    }

    @NotNull
    SecurityContext getSecurityContext();

    /**
     * Returns the Resource Group this session switched to, or null to run in the group assigned
     * to the login user. Binding another security context clears it. The context reuses the
     * sequence, so a caller that keeps the name copies it.
     */
    default @Nullable CharSequence getSessionResourceGroup() {
        return null;
    }

    int getSharedQueryWorkerCount();

    @NotNull
    SqlExecutionCircuitBreaker getSimpleCircuitBreaker();

    /**
     * The view whose definition is currently being compiled, which the table-name functions and SHOW
     * statements written in it read the objects they name through, see
     * {@link #isTableFunctionVisible(TableToken, TableFunctionView)}.
     */
    default TableFunctionView getTableFunctionView() {
        return null;
    }

    default int getTableStatus(Path path, CharSequence tableName) {
        return getCairoEngine().getTableStatus(path, tableName);
    }

    default int getTableStatus(Path path, TableToken tableToken) {
        return getCairoEngine().getTableStatus(path, tableToken);
    }

    default TableToken getTableToken(CharSequence tableName) {
        return getCairoEngine().verifyTableName(tableName);
    }

    default TableToken getTableToken(CharSequence tableName, int lo, int hi) {
        return getCairoEngine().verifyTableName(tableName, lo, hi);
    }

    default TableToken getTableTokenIfExists(CharSequence tableName) {
        return getCairoEngine().getTableTokenIfExists(tableName);
    }

    /**
     * Returns the token of the table, view, materialized view or live view of the given name, or null
     * when there is no such object or the principal may not see it, see
     * {@link SecurityContext#isTableVisible(TableToken)}. Statements that act on an existing object
     * resolve its name through this method, so that an object the principal may not see behaves
     * exactly like a missing one, IF EXISTS included. Statements that create an object must not:
     * the namespace is shared, so a name taken by an invisible object is still taken.
     */
    default TableToken getVisibleTableTokenIfExists(CharSequence tableName) {
        final TableToken tableToken = getTableTokenIfExists(tableName);
        return tableToken != null && getSecurityContext().isTableVisible(tableToken) ? tableToken : null;
    }

    WindowContext getWindowContext();

    int hasInterval();

    /**
     * In view-SQL compile mode ({@link #isViewSqlCompile()}), returns what the parser found in the materialized
     * view SQL it parsed last: true when some select model of the SQL's own text relies on a generated column
     * name, so the SQL does not name its columns, see {@link #setViewSqlGeneratedColumnNames(boolean)}. Refresh
     * then copies the query's columns into the view's columns by position, as before name mapping existed.
     * Returns true until the parser reports, which is the positional copy that is safe for every view.
     */
    default boolean hasViewSqlGeneratedColumnNames() {
        return true;
    }

    void initNow();

    /**
     * Returns true while a batch cursor is re-opening its execution on {@code toTop()} rewind so
     * cursor-scoped functions (such as {@code touch()}) can preserve their cached result across
     * rewinds of the same cursor while refreshing on a new {@code getCursor()} call.
     */
    default boolean isCursorRewind() {
        return false;
    }

    /**
     * Returns true for the contexts the engine's own jobs run SQL under: a materialized view
     * refresh, a live view refresh, WAL apply and view compilation, where the view compiler job and
     * {@code COMPILE VIEW} each run under their own {@code ViewCompilerExecutionContext}. No
     * principal is reading data through such a context. The job runs the query on the engine's
     * behalf, under a security context that names no real user, so view auditing records nothing
     * for it: a row would credit the read to nobody, once per refresh, once per node that replays
     * the WAL, or once per compile of a view.
     * <p>
     * Unlike {@link #isMetadataProbe()}, which a caller raises around a single cursor open, this
     * is a fixed property of the context's type.
     */
    default boolean isBackgroundJob() {
        return false;
    }

    boolean isCacheHit();

    // Returns false only for materialized view refresh contexts when the
    // cairo.mat.view.covering.index.enabled property is set to false.
    // All other contexts always return true.
    default boolean isCoveringIndexEnabled() {
        return true;
    }

    default CharSequence getExpiryMaterializingViewName() {
        return null;
    }

    // The one table this compilation reads without its EXPIRE ROWS policy, while every other table follows
    // getExpiryReadPolicy(). ALTER ... SET EXPIRE ROWS names the view while its compile probe runs, so the
    // probe reads the view the way a read sees it once the new policy replaces the current one.
    default @Nullable TableToken getExpiryRawReadTable() {
        return null;
    }

    default ExpiryReadPolicy getExpiryReadPolicy() {
        return isExpiryReadFilterEnabled() ? ExpiryReadPolicy.FILTER : ExpiryReadPolicy.RAW;
    }

    default ExpiryReadPolicy getExpiryReadPolicy(TableToken tableToken) {
        return isExpiryReadFilterEnabled(tableToken) ? ExpiryReadPolicy.FILTER : ExpiryReadPolicy.RAW;
    }

    // Compatibility accessors for contexts that only distinguish filtered and raw reads. Materializing
    // compilation must use getExpiryReadPolicy(TableToken), where REJECT is distinct from RAW.
    boolean isExpiryReadFilterEnabled();

    // Per-table refinement of {@link #isExpiryReadFilterEnabled()}: whether the read-time row-expiry
    // filter applies to reads of THIS table in the current compilation. Follows the global flag by
    // default; the mat-view refresh context overrides it to keep the filter on every table except the
    // base, so a policied view referenced as a JOIN table is read filtered during refresh, exactly as
    // any query reads it.
    default boolean isExpiryReadFilterEnabled(TableToken tableToken) {
        return isExpiryReadFilterEnabled();
    }

    // Returns true when the current compile is the one CairoEngine.createLiveView makes of the SELECT
    // a CREATE LIVE VIEW stores, see LiveViewCompileMode.CREATE.
    default boolean isLiveViewCreateCompile() {
        return getLiveViewCompileMode() == LiveViewCompileMode.CREATE;
    }

    // Returns true when the current compile plans the SELECT a CREATE LIVE VIEW statement defines: the
    // compile CREATE makes of it, or the one EXPLAIN CREATE LIVE VIEW makes. Both apply the rules on
    // the window calls of the SELECT and on the shape of its plan; a refresh compiles what CREATE
    // accepted.
    default boolean isLiveViewDefinitionCompile() {
        final LiveViewCompileMode mode = getLiveViewCompileMode();
        return mode == LiveViewCompileMode.CREATE || mode == LiveViewCompileMode.EXPLAIN;
    }

    // Returns true when the current compile is any compile of a live view's SELECT, see
    // LiveViewCompileMode. Compile-time switch that lets window function factories opt into
    // live-view-only machinery (e.g. the tombstone value-layout slot that drives anchor-driven
    // compaction) and lets the planner suppress indexed-symbol key extraction so the planner
    // falls back to a plain FilteredRecordCursorFactory shape that the incremental refresh path
    // can handle.
    default boolean isLiveViewCompile() {
        return getLiveViewCompileMode() != LiveViewCompileMode.NONE;
    }

    // Returns true for the context the refresh of a live view compiles and runs the view's SELECT on: the
    // kind of the context, fixed for its life, where getLiveViewCompileMode() is the kind of the compile
    // it runs, REFRESH and no other. The refresh compiles the SQL that CREATE accepted, with no caller to
    // authorize: a catalogue function written in that SQL needs no SYSTEM ADMIN here, see
    // SqlExecutionRequirements.DISCLOSES_OBJECTS.
    default boolean isLiveViewRefresh() {
        return false;
    }

    // Returns true while CREATE MATERIALIZED VIEW binds its SELECT. FunctionResolver then defers the checks of the
    // functions the view may not store, which the compiler decides once binding finished, see
    // SqlExecutionRequirements.checkDeferred().
    default boolean isMatViewCompile() {
        return false;
    }

    // The refresh of a materialized view compiles the SQL that CREATE accepted, with no caller to
    // authorize: a catalogue function written in that SQL needs no SYSTEM ADMIN here, see
    // SqlExecutionRequirements.DISCLOSES_OBJECTS. Readers with SELECT on the view read what it lists.
    default boolean isMatViewRefresh() {
        return false;
    }

    // Returns true when where intrinsics are overridden, i.e. by a materialized view refresh
    default boolean isOverriddenIntrinsics(TableToken tableToken) {
        return false;
    }

    /**
     * Returns true while a statement opens a cursor only to check a SELECT, not to hand anyone its
     * rows: {@code CREATE MATERIALIZED VIEW} validates its SELECT with it, a row-expiry policy of a
     * materialized view is checked against the view with it, and a WAL {@code UPDATE} checks the values
     * of its statement with it before the WAL records the statement. {@code CREATE VIEW} and
     * {@code ALTER VIEW} open no cursor of their SELECT. No principal is reading data through such a
     * cursor, so view auditing skips it: an audit row for it would assert an access to rows that nobody
     * asked for.
     */
    default boolean isMetadataProbe() {
        return false;
    }

    /**
     * Returns whether the consumer of the plan compiled now reads it as the page frames of its scan rather than as
     * rows, as the Parquet export does and as a function whose cursor argument is read so, see
     * {@link FunctionFactory#isCursorArgumentReadAsPageFrames()}: the batch engine then scans the plan through mapped
     * pages rather than with explicit reads of the column files, which have no frames, see
     * {@link io.questdb.griffin.batch.scan.ReadPathPolicy.Reason#PAGE_FRAME_CONSUMER}. The compiler takes the request for the
     * plan it generates next, statement or sub-query, and not for the sub-queries of that plan.
     */
    default boolean isPageFrameRead() {
        return false;
    }

    boolean isParallelFilterEnabled();

    boolean isParallelGroupByEnabled();

    boolean isParallelHashJoinGroupByEnabled();

    boolean isParallelHorizonJoinEnabled();

    boolean isParallelReadParquetEnabled();

    boolean isParallelTopKEnabled();

    boolean isParallelWindowJoinEnabled();

    boolean isParquetRowGroupPruningEnabled();

    /**
     * Returns whether cached table scans may retain their compiled optimization state across
     * partition-format changes. A tolerant context accepts that Parquet row-group pruning may no
     * longer match the current table format; the ordinary row filter still preserves SQL semantics.
     * A plan compiled in a tolerant context runs without being compiled again, so the batch engine
     * maps its scans, which read a partition wherever its files are by then, rather than read the
     * files explicitly, see
     * {@link io.questdb.griffin.batch.scan.ReadPathPolicy.Reason#FORMAT_CHANGE_TOLERATED}.
     */
    default boolean isPartitionFormatChangeTolerated() {
        return false;
    }

    /**
     * Returns whether this context serves one client session across statements, so a statement
     * can change state that later statements of the session see.
     */
    default boolean isSessionScoped() {
        return false;
    }

    /**
     * A table-name function or a SHOW statement in a view reads the object it names through that
     * view, not as the caller, when the view's definition names the object, see
     * {@link TableFunctionView#isDependency(TableToken, CairoEngine)}. Any other object, such as one a caller
     * substitutes through an OVERRIDABLE variable of the view, is read as the caller. Recheck the
     * view's identity, definition and SELECT grant when the cursor opens: a cached cursor may outlive
     * a revoke, a replacement or a drop and recreation under the same name. A view that changed since
     * the compile makes the plan stale, so it throws {@link TableReferenceOutOfDateException} for the
     * caller to recompile, rather than run a function the current definition may not name or report a
     * visible object as missing.
     */
    default boolean isTableFunctionVisible(TableToken tableToken, TableFunctionView view) {
        if (view != null) {
            final ViewDefinition viewDefinition = view.definition();
            final TableToken viewToken = viewDefinition.getViewToken();
            final ViewDefinition currentDefinition = viewToken.equals(getTableTokenIfExists(viewToken.getTableName()))
                    ? getCairoEngine().getViewGraph().getViewDefinition(viewToken)
                    : null;
            if (currentDefinition == null || currentDefinition.getSeqTxn() != viewDefinition.getSeqTxn()) {
                throw TableReferenceOutOfDateException.ofOutdatedView(
                        viewToken,
                        viewDefinition.getSeqTxn(),
                        currentDefinition != null ? currentDefinition.getSeqTxn() : -1
                );
            }
        }
        return isTableFunctionVisibleAtCompile(tableToken, view);
    }

    /**
     * Like {@link #isTableFunctionVisible(TableToken, TableFunctionView)}, for the compile that
     * captured the view: it checks the view's visibility and SELECT grant against the definition the
     * compile captured, without rereading it. A view change that another session commits during the
     * compile makes the plan stale, which StaleViewCheckFactory and the recheck at cursor open report
     * as {@link TableReferenceOutOfDateException}; failing the compile instead would report the object
     * missing, or fail a PostgreSQL Parse, which does not recompile.
     */
    default boolean isTableFunctionVisibleAtCompile(TableToken tableToken, TableFunctionView view) {
        if (view == null || !view.isDependency(tableToken, getCairoEngine())) {
            return getSecurityContext().isTableVisible(tableToken);
        }
        final ViewDefinition viewDefinition = view.definition();
        if (!getSecurityContext().isTableVisible(viewDefinition.getViewToken())) {
            return false;
        }
        getSecurityContext().authorizeSelect(viewDefinition);
        return true;
    }

    /**
     * Returns whether a factory may keep the plan choices that its compile took from the tables'
     * row counts after the tables change size. A context that runs a factory which no holder
     * compiles again tolerates the change: a fused GROUP BY over a hash join then keeps its
     * compile-time build side and key table presizing, which cost memory and never change the
     * rows, instead of throwing {@link TableReferenceOutOfDateException} to ask for a recompile.
     * A RIGHT join that took the fused plan while the table before it held no more rows than the
     * table after it therefore keeps building the table before it, however large that table
     * grows. A light hash join asks for no recompile: it picks the input to hash again at each
     * cursor open.
     */
    default boolean isTableRowCountChangeTolerated() {
        return false;
    }

    boolean isStreamGroupByEnabled();

    /**
     * Whether {@link #getMicrosecondTimestamp()} and {@link #getNanosecondTimestamp()} read the clock of the system, so
     * that native code may read it instead.
     */
    default boolean isSystemClock() {
        return false;
    }

    boolean isTimestampRequired();

    default boolean isUninterruptible() {
        return false;
    }

    boolean isValidationOnly();

    /**
     * Whether the current compile derives an ordinary view's metadata, at CREATE, ALTER or
     * recompilation. PIVOT IN subqueries execute now and must also work without the caller later.
     */
    default boolean isViewCompile() {
        return false;
    }

    /**
     * Whether this compile is inside a PIVOT IN subquery that derives an ordinary view's metadata.
     * Unlike the rest of the view's SELECT, its functions execute during detached recompilation.
     */
    default boolean isViewMetadataSubquery() {
        return false;
    }

    /**
     * Returns true while the context compiles a materialized view's own SQL, as refresh does. In this mode the
     * parser checks whether the SQL names its columns and reports it through
     * {@link #setViewSqlGeneratedColumnNames(boolean)}.
     */
    default boolean isViewSqlCompile() {
        return false;
    }

    boolean isWalApplication();

    /**
     * Starts a new dynamic-interval plan preparation and returns its negative generation.
     */
    default long nextIntervalPlanGeneration() {
        return 0;
    }

    /**
     * Overrides the extracted designated-timestamp intervals of a scan. Materialized view refresh
     * uses it to limit the base table scan to the range affected since the last refresh.
     */
    default void overrideWhereIntervals(TableToken tableToken, RuntimeIntervalModelBuilder intervals, int timestampType) {
    }

    RuntimeIntrinsicIntervalModel peekIntervalModel();

    void popHasInterval();

    void popIntervalModel();

    void popTimestampRequiredFlag();

    /**
     * Restores the caller's window specification without closing any of its functions.
     */
    void popWindowContext();

    void pushHasInterval(int hasInterval);

    void pushIntervalModel(RuntimeIntrinsicIntervalModel intervalModel);

    void pushTimestampRequiredFlag(boolean flag);

    /**
     * Starts a nested query with an empty window context; the caller must pop it in finally.
     */
    void pushWindowContext();

    default void registerPageFrameSequence(PageFrameSequence<?> frameSequence) {
    }

    void reset();

    default void restoreCancelledFlag(
            AtomicBoolean expected,
            CancellationBinding circuitBreakerPrevious,
            CancellationBinding simpleCircuitBreakerPrevious
    ) {
        final SqlExecutionCircuitBreaker circuitBreaker = getCircuitBreaker();
        final SqlExecutionCircuitBreaker simpleCircuitBreaker = getSimpleCircuitBreaker();
        if (circuitBreaker.getCancelledFlag() == expected) {
            circuitBreaker.setCancelledFlag(circuitBreakerPrevious);
        }
        if (simpleCircuitBreaker != circuitBreaker && simpleCircuitBreaker.getCancelledFlag() == expected) {
            simpleCircuitBreaker.setCancelledFlag(simpleCircuitBreakerPrevious);
        }
    }

    void restoreToDefaultPageFrameSizes();

    default void setAllowBareNoArgFunctionCalls(boolean value) {
    }

    void setAllowNonDeterministicFunction(boolean value);

    void setCacheHit(boolean value);

    void setCancelledFlag(AtomicBoolean cancelled);

    default void setCancelledFlag(CancellationBinding source) {
        getCircuitBreaker().setCancelledFlag(source);
        getSimpleCircuitBreaker().setCancelledFlag(source);
    }

    default void setCancelledFlag(AtomicBoolean cancelled, long generation) {
        getCircuitBreaker().setCancelledFlag(cancelled, generation);
        getSimpleCircuitBreaker().setCancelledFlag(cancelled, generation);
    }

    void setCloneSymbolTables(boolean cloneSymbolTables);

    // A context without per-table read policies ignores this and reads every table under
    // getExpiryReadPolicy().
    default void setExpiryRawReadTable(@Nullable TableToken tableToken) {
    }

    void setExpiryReadFilterEnabled(boolean enabled);

    default void setExpiryReadPolicy(ExpiryReadPolicy policy, @Nullable CharSequence materializingViewName) {
        if (policy == ExpiryReadPolicy.REJECT) {
            throw new UnsupportedOperationException("this SQL execution context cannot enter expiry REJECT mode");
        }
        setExpiryReadFilterEnabled(policy == ExpiryReadPolicy.FILTER);
    }

    void setIntervalFunctionType(int intervalType);

    default void setIntervalPlanGeneration(long generation) {
    }

    void setJitMode(int jitMode);

    default int getLiveViewCompilePosition() {
        return 0;
    }

    default void setExecutionResources(@Nullable SqlExecutionResources resources) {
    }

    default void setLiveViewCompileMode(LiveViewCompileMode mode) {
    }

    default void setLiveViewCompilePosition(int position) {
    }

    void setQueryEngine(QueryEngine queryEngine);

    default void setMatViewCompile(boolean value) {
    }

    /**
     * Stashes the active per-workload memory tracker on this context. Set at
     * workload start by the entry point that called
     * {@code MemoryTrackerProvider.acquire(...)}; cleared (with {@code null})
     * at workload end so the context is ready for the next workload.
     */
    default void setMemoryTracker(@Nullable MemoryTracker tracker) {
    }

    default void setMetadataProbe(boolean value) {
    }

    /**
     * See {@link #isPageFrameRead()}.
     */
    default void setPageFrameRead(boolean value) {
    }

    /**
     * Makes the plans compiled in the context run in contexts that tolerate partition-format changes, see
     * {@link #isPartitionFormatChangeTolerated()}, as the COPY export runs the plan that COPY compiled.
     */
    default void setPartitionFormatChangeTolerated(boolean value) {
    }

    void setNowAndFixClock(long now, int nowTimestampType);

    void setParallelFilterEnabled(boolean parallelFilterEnabled);

    void setParallelGroupByEnabled(boolean parallelGroupByEnabled);

    void setParallelHashJoinGroupByEnabled(boolean isEnabled);

    void setParallelHorizonJoinEnabled(boolean parallelHorizonJoinEnabled);

    void setParallelReadParquetEnabled(boolean parallelReadParquetEnabled);

    void setParallelTopKEnabled(boolean parallelTopKEnabled);

    void setParallelWindowJoinEnabled(boolean parallelWindowJoinEnabled);

    void setParquetRowGroupPruningEnabled(boolean parquetRowGroupPruningEnabled);

    /**
     * Binds the protocol execution owner for nested QueryRegistry registrations on this context.
     */
    default void setQueryRegistryOwnerId(long queryRegistryOwnerId) {
    }

    void setRandom(Rnd rnd);

    /**
     * Sets the reader-pool supervisor for table-reader borrows made through this context.
     * {@link io.questdb.griffin.engine.QueryProgress} installs itself here for the duration
     * of cursor open so that readers borrowed while building the cursor are attributed to
     * the query, then restores the previous value. Default is a no-op for contexts that do
     * not track reader leaks.
     */
    default void setReaderPoolSupervisor(@Nullable ResourcePoolSupervisor<TableReader> supervisor) {
    }

    /**
     * Switches the session to a Resource Group, or back to the login user's group with null, see
     * {@link #getSessionResourceGroup()}. The context keeps a copy of the name.
     */
    default void setSessionResourceGroup(@Nullable CharSequence resourceGroup) {
        throw new UnsupportedOperationException("this execution context has no session");
    }

    /**
     * Tells the context which name the statement being compiled uses for the table it targets - the
     * table named by {@code UPDATE <name>} or {@code ALTER TABLE <name>}. Called before that name,
     * or any other table in the statement, is resolved.
     * <p>
     * Only contexts that resolve a target differently from the name in the SQL need this; for
     * everything else it is a no-op. See {@code WalApplySqlExecutionContext}, where the stored SQL
     * may name a table that has since been renamed, or whose name now belongs to a different table.
     */
    default void setStatementTargetTableName(CharSequence tableName) {
    }

    default void setTableFunctionView(TableFunctionView view) {
        if (view != null) {
            throw new UnsupportedOperationException("table-valued functions in views require a view-aware execution context");
        }
    }

    void setStreamGroupByEnabled(boolean isEnabled);

    // For a materialized view refresh, the compiler reports whether the SELECT it has just parsed has a wildcard
    // in its top-level select list, before binding expands it. The refresh compares the query's column
    // names with the view's only then: without a wildcard the query text fixes what every column computes, and
    // the names can differ only in how the alias rules in effect name unaliased columns.
    default void setTopLevelProjectionWildcard(boolean hasTopLevelProjectionWildcard) {
    }

    void setUseSimpleCircuitBreaker(boolean value);

    default void setViewCompile(boolean value) {
    }

    default void setViewMetadataSubquery(boolean value) {
    }

    /**
     * Turns view-SQL compile mode on or off, see {@link #isViewSqlCompile()}. A context whose mode is fixed
     * ignores the call.
     */
    default void setViewSqlCompile(boolean isViewSqlCompile) {
    }

    /**
     * The parser reports here, in view-SQL compile mode, whether the materialized view SQL it has just parsed
     * relies on generated column names: a select model of the SQL's own text has a column without an explicit
     * alias that is not a wildcard or a plain column reference named after its column, or a reference to a column
     * whose name is longer than 64 characters, the default generated name size. Generated names change
     * with the server version and the {@code cairo.sql.column.alias.*} settings, so refresh maps such a view's
     * columns by position instead of by name.
     */
    default void setViewSqlGeneratedColumnNames(boolean hasViewSqlGeneratedColumnNames) {
    }

    default boolean shouldLogSql() {
        return true;
    }

    default void storeTelemetry(short event, short origin) {
    }

    default void toSink(@NotNull CharSink<?> sink) {
    }

    default void unregisterPageFrameSequence(PageFrameSequence<?> frameSequence) {
    }

    /**
     * The view definition, as of the compile, that a table-name function, a SHOW statement or a scan reads through.
     *
     * @param definition          the definition the parser expanded the view from
     * @param isReadOverridden    whether a value reaches an OVERRIDABLE variable of the view, or of a view it reads,
     *                            from the declarations in effect where the view is read, those of the statement or of a
     *                            view whose text reads it, or from the body of a view it reads. A scan that reads
     *                            its table through the view then takes only the columns the view lends to every read,
     *                            those its dependencies list without {@link ViewDefinition#OTHER_READ_COLUMN_PREFIX},
     *                            and those the views below it that the value reaches lend every read, of the views the
     *                            principal may read, see {@link io.questdb.cairo.TableReadAuthorizer}
     * @param isOwnReadOverridden whether such a value reaches a variable the body of the view itself reads, so no view
     *                            below it lends its columns to the read, see
     *                            {@link io.questdb.cairo.view.ViewRead#getLenders()}
     */
    record TableFunctionView(ViewDefinition definition, boolean isReadOverridden, boolean isOwnReadOverridden) {

        /**
         * A view whose read counts every value that reaches it as one its own body reads.
         */
        public TableFunctionView(ViewDefinition definition, boolean isReadOverridden) {
            this(definition, isReadOverridden, isReadOverridden);
        }

        /**
         * Returns whether the view's definition names the object, directly or through the views it reads as
         * they are defined now, i.e. whether CREATE VIEW or ALTER VIEW recorded it among the dependencies of
         * the view or of a view it reads, the tables they read and the arguments of their table-name
         * functions, see {@link io.questdb.cairo.view.ViewGraph#readsTable}. The view lends its authority to
         * those objects only: an object a caller substitutes into the view, e.g. through an OVERRIDABLE
         * variable, is read as the caller.
         */
        public boolean isDependency(TableToken tableToken, CairoEngine engine) {
            return engine.getViewGraph().readsTable(engine, definition, tableToken.getTableName());
        }
    }
}
