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

package io.questdb.griffin.engine;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ReaderScanProfile;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.pool.ReaderPool;
import io.questdb.cairo.pool.ResourcePoolSupervisor;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TimeFrameCursor;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.griffin.ExecutionState;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionResources;
import io.questdb.griffin.SqlParser;
import io.questdb.griffin.batch.BatchExecutionPool;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameCursor;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.metrics.QueryTrace;
import io.questdb.mp.SCSequence;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Chars;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.NanosecondClock;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicInteger;


// Factory that adds query to registry on getCursor() and removes on cursor close().
public class QueryProgress extends AbstractRecordCursorFactory {
    // this field is modified via reflection from tests, via LogFactory.enableGuaranteedLogging
    @SuppressWarnings("FieldMayBeFinal")
    private static Log LOG = LogFactory.getLog(QueryProgress.class);
    private final RecordCursorFactory base;
    // the executions of a plan whose base runs several executions at once, see supportsConcurrentExecutions()
    private final @Nullable BatchExecutionPool<Execution> executions;
    private final boolean jit;
    private final AtomicInteger planReferences;
    private final QueryEngine queryEngine;
    private final QueryRegistry registry;
    private final String sqlText;
    // the one execution of a plan without a pool, which its first open creates
    private Execution execution;

    public QueryProgress(QueryRegistry registry, CharSequence sqlText, RecordCursorFactory base) {
        this(registry, sqlText, base, QueryEngine.LEGACY);
    }

    public QueryProgress(QueryRegistry registry, CharSequence sqlText, RecordCursorFactory base, QueryEngine queryEngine) {
        super(base.getMetadata());
        this.base = base;
        this.queryEngine = queryEngine;
        this.registry = registry;
        this.jit = base.usesCompiledFilter();
        this.sqlText = Chars.toString(sqlText);
        if (base.supportsConcurrentExecutions()) {
            planReferences = new AtomicInteger(1);
            executions = new BatchExecutionPool<>(new Execution(), 32, BatchExecutionPool.DEFAULT_MAX_IDLE_BYTES) {
                @Override
                protected void discard(Execution execution) {
                    execution.closeCursors();
                }

                @Override
                protected Execution newExecution(SqlExecutionContext context) {
                    return new Execution();
                }
            };
        } else {
            planReferences = null;
            executions = null;
        }
    }

    /**
     * A lease on the shared plan {@code plan}, which takes its executions from the plan's pool.
     */
    private QueryProgress(QueryProgress plan) {
        super(plan.getMetadata());
        this.base = plan.base;
        this.planReferences = plan.planReferences;
        this.registry = plan.registry;
        this.queryEngine = plan.queryEngine;
        this.jit = plan.jit;
        this.sqlText = plan.sqlText;
        this.executions = plan.executions;
    }

    public static @Nullable RecordCursorFactory acquireSharedPlan(RecordCursorFactory factory) {
        if (factory instanceof QueryProgress plan && plan.planReferences != null && !plan.isClosed()) {
            final QueryProgress lease = new QueryProgress(plan);
            if (plan.planReferences.getAndUpdate(count -> count > 0 ? count + 1 : 0) > 0) {
                return lease;
            }
        }
        return null;
    }

    public static boolean isSharedPlan(RecordCursorFactory factory) {
        return factory instanceof QueryProgress plan && plan.planReferences != null;
    }

    public static boolean sharesPlan(RecordCursorFactory first, RecordCursorFactory second) {
        return first instanceof QueryProgress a && second instanceof QueryProgress b
                && a.planReferences != null && a.planReferences == b.planReferences;
    }

    public static void logEnd(
            long sqlId,
            @NotNull CharSequence sqlText,
            @NotNull SqlExecutionContext executionContext,
            long beginNanos
    ) {
        logEnd(sqlId, sqlText, executionContext, beginNanos, null, null);
    }

    public static void logEnd(
            long sqlId,
            CharSequence sqlText,
            @NotNull SqlExecutionContext executionContext,
            long beginNanos,
            @Nullable ObjList<TableReader> leakedReaders,
            @Nullable QueryTrace queryTrace
    ) {
        logEnd(sqlId, sqlText, executionContext, beginNanos, leakedReaders, queryTrace, executionContext.getQueryEngine());
    }

    private static void logEnd(
            long sqlId,
            CharSequence sqlText,
            SqlExecutionContext executionContext,
            long beginNanos,
            @Nullable ObjList<TableReader> leakedReaders,
            @Nullable QueryTrace queryTrace,
            QueryEngine queryEngine
    ) {
        final int leakedReadersCount = leakedReaders != null ? leakedReaders.size() : 0;
        // Validation only compiles the SQL to check it; suppress the normal query-progress
        // line so the validation endpoint does not pollute the log. Still report reader leaks,
        // as those indicate a real bug regardless of validation mode.
        if ((!executionContext.shouldLogSql() && leakedReadersCount == 0) || sqlText == null) {
            return;
        }

        CairoEngine engine = executionContext.getCairoEngine();
        CairoConfiguration config = engine.getConfiguration();
        long durationNanos = config.getNanosecondClock().getTicks() - beginNanos;
        boolean isJit = executionContext.getJitMode() != SqlJitMode.JIT_MODE_DISABLED;

        CharSequence principal = executionContext.getSecurityContext().getPrincipal();
        final CharSequence variables = executionContext.getRequestVariables();
        LogRecord log = null;
        try {
            if (leakedReadersCount > 0) {
                log = LOG.errorW();
                executionContext.getCairoEngine().getMetrics().healthMetrics()
                        .incrementReaderLeakCounter(leakedReadersCount);
                log.$("brk");
            } else {
                log = LOG.info();
                log.$("fin");
            }
            logStatement(log, sqlId, sqlText, variables, executionContext, queryEngine, isJit)
                    .$(", time=").$(durationNanos);
            if (queryTrace != null) {
                log.$(", client_wait=").$(queryTrace.clientWaitNanos)
                        .$(", ttfr=").$(queryTrace.firstRowNanos);
            }

            appendLeakedReaderNames(leakedReaders, leakedReadersCount, log);
        } catch (Throwable e) {
            // Game over, we can't log anything
            System.err.print("could not log exception message");
            e.printStackTrace(System.err);
        } finally {
            if (log != null) {
                log.I$();
            }
        }
        // When queryTrace is not null, queryTrace.queryText is already set and equal to sqlText,
        // as well as already converted to an immutable String, as needed to queue it up for handling
        // at a later time. For this reason, do not assign queryTrace.queryText = sqlText here.
        if (queryTrace != null && executionContext.shouldLogSql() && engine.getConfiguration().isQueryTracingEnabled()) {
            queryTrace.executionNanos = durationNanos;
            queryTrace.isJit = isJit;
            queryTrace.timestamp = config.getMicrosecondClock().getTicks();
            queryTrace.principal = principal.toString();
            engine.getMessageBus().getQueryTraceQueue().enqueue(queryTrace);
        }
    }

    public static void logError(
            @Nullable Throwable e,
            long sqlId,
            @NotNull CharSequence sqlText,
            @NotNull SqlExecutionContext executionContext,
            long beginNanos
    ) {
        logError(e, sqlId, sqlText, executionContext, beginNanos, null);
    }

    public static void logError(
            @Nullable Throwable e,
            long sqlId,
            CharSequence sqlText,
            @NotNull SqlExecutionContext executionContext,
            long beginNanos,
            @Nullable ObjList<TableReader> leakedReaders
    ) {
        logError(e, sqlId, sqlText, executionContext, beginNanos, leakedReaders, executionContext.getQueryEngine());
    }

    private static void logError(
            @Nullable Throwable e,
            long sqlId,
            CharSequence sqlText,
            SqlExecutionContext executionContext,
            long beginNanos,
            @Nullable ObjList<TableReader> leakedReaders,
            QueryEngine queryEngine
    ) {
        int leakedReadersCount = leakedReaders != null ? leakedReaders.size() : 0;
        // Validation only compiles the SQL to check it; a validation failure is reported to the
        // client, so do not log it as a server-side query error or inflate the error metrics.
        // Still report reader leaks, as those indicate a real bug regardless of validation mode.
        if (executionContext.isValidationOnly() && leakedReadersCount == 0) {
            return;
        }
        LogRecord log = null;
        try {
            // A validation failure is reported to the client, not as a server-side query error,
            // so do not inflate the query-error metric for it. A reader leak is still counted
            // below regardless of validation mode, as it indicates a real bug.
            if (!executionContext.isValidationOnly()) {
                executionContext.getCairoEngine().getMetrics().healthMetrics().incrementQueryErrorCounter();
            }
            // Extract all the variables before the call to call LOG.errorW() to avoid exception
            // causing log sequence leaks.
            long durationNanos =
                    executionContext.getCairoEngine().getConfiguration().getNanosecondClock().getTicks() - beginNanos;
            final CharSequence variables = executionContext.getRequestVariables();
            final boolean isInterruption = e instanceof CairoException ce && ce.isInterruption();
            log = isInterruption && leakedReadersCount == 0 ? LOG.error() : LOG.errorW();
            if (leakedReadersCount > 0) {
                log.$("brk");
                executionContext.getCairoEngine().getMetrics().healthMetrics().incrementReaderLeakCounter(leakedReadersCount);
            } else {
                log.$("err");
            }
            // We need guaranteed logging for errors, hence errorW() call.
            logStatement(
                    log,
                    sqlId,
                    sqlText == null ? "**subquery**" : sqlText,
                    variables,
                    executionContext,
                    queryEngine,
                    executionContext.getJitMode() != SqlJitMode.JIT_MODE_DISABLED
            ).$(", time=").$(durationNanos);
            if (e instanceof FlyweightMessageContainer flyweight) {
                log.$(", msg=").$safe(flyweight.getFlyweightMessage())
                        .$(", errno=").$(e instanceof CairoException cairoException ? cairoException.getErrno() : 0);
                putErrorPosition(log, ", pos=", flyweight.getPosition(), variables != null);
            } else {
                // This is unknown exception, can be OOM that can cause exception in logging.
                log.$(", exception=").$(e);
            }
            appendLeakedReaderNames(leakedReaders, leakedReadersCount, log);
        } catch (Throwable th) {
            // Game over, we can't log anything
            System.err.print("Could not log exception message! ");
            th.printStackTrace(System.err);
        } finally {
            // Make sure logging sequence is always released.
            if (log != null) {
                log.I$();
            }
        }
    }

    public static void logStart(
            long sqlId,
            CharSequence sqlText,
            @NotNull SqlExecutionContext executionContext,
            boolean jit
    ) {
        logStart(sqlId, sqlText, executionContext, jit, executionContext.getQueryEngine());
    }

    private static void logStart(long sqlId, CharSequence sqlText, SqlExecutionContext executionContext, boolean jit, QueryEngine queryEngine) {
        if (executionContext.shouldLogSql() && executionContext.getCairoEngine().getConfiguration().getLogSqlQueryProgressExe() && sqlText != null) {
            final CharSequence variables = executionContext.getRequestVariables();
            logStatement(LOG.info().$("exe"), sqlId, sqlText, variables, executionContext, queryEngine, jit).I$();
        }
    }

    /**
     * Adds {@code key} and the position of an error to a log record, as the HTTP endpoints report
     * the position: one that lies in the variables the client sent with the statement, see
     * {@link SqlParser#isInQueryVariables(int)}, as its offset in them, followed by
     * {@code , errorSource=variables}, since it points into no text the line shows, and any other
     * one as it is.
     *
     * @param hasVariables whether the client sent the statement with variables; without them, no
     *                     position lies in them
     */
    public static void putErrorPosition(LogRecord log, CharSequence key, int position, boolean hasVariables) {
        if (hasVariables && SqlParser.isInQueryVariables(position)) {
            log.$(key).$(position - SqlParser.QUERY_VARIABLES_POSITION).$(", errorSource=variables");
        } else {
            log.$(key).$(position);
        }
    }

    @TestOnly
    public static Log swapLogForTesting(Log log) {
        final Log previous = LOG;
        LOG = log;
        return previous;
    }

    @Override
    public PageFrameSequence<?> execute(SqlExecutionContext executionContext, SCSequence collectSubSeq, int order) throws SqlException {
        return base.execute(executionContext, collectSubSeq, order);
    }

    @Override
    public boolean followedOrderByAdvice() {
        return base.followedOrderByAdvice();
    }

    @Override
    public boolean fragmentedSymbolTables() {
        return base.fragmentedSymbolTables();
    }

    @Override
    public String getBaseColumnName(int idx) {
        return base.getBaseColumnName(idx);
    }

    @TestOnly
    public RecordCursor getBaseCursor() {
        return execution != null && execution.cursor != null ? execution.cursor.base : null;
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    public QueryEngine getQueryEngine() {
        return queryEngine;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (isClosed()) {
            throw new IllegalStateException("query plan is closed");
        }
        if (executions == null) {
            return execution().openCursor(executionContext);
        }
        final Execution execution = executions.acquire(executionContext);
        try {
            return execution.openCursor(executionContext);
        } catch (Throwable th) {
            // a failed open has ended its registration, as a close does
            final Throwable cleanup = executions.release(execution, false, null);
            if (cleanup != null) {
                Misc.foldCleanupFailure(th, cleanup);
            }
            throw th;
        }
    }

    @Override
    public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
        return getPageFrameCursorFrom(base, executionContext, order);
    }

    /**
     * Opens a page-frame cursor from a factory below this query's immediate base while retaining
     * this query's registration, timing, and cursor ownership lifecycle. Parquet export uses this
     * for virtual projections whose base factory supplies the physical page frames.
     */
    public PageFrameCursor getPageFrameCursorFrom(
            RecordCursorFactory pageFrameCursorFactory,
            SqlExecutionContext executionContext,
            int order
    ) throws SqlException {
        if (!pageFrameCursorFactory.supportsPageFrameCursor()) {
            return null;
        }
        // the base of a plan with concurrent executions serves no page frames
        assert executions == null;
        return execution().openPageFrameCursor(pageFrameCursorFactory, executionContext, order);
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    @Override
    public TableToken getTableToken() {
        return base.getTableToken();
    }

    @Override
    public TimeFrameCursor getTimeFrameCursor(SqlExecutionContext executionContext) throws SqlException {
        return base.getTimeFrameCursor(executionContext);
    }

    @Override
    public boolean hasNonNullTimestamp() {
        return base.hasNonNullTimestamp();
    }

    @Override
    public boolean hasTableScanTimestamp() {
        return base.hasTableScanTimestamp();
    }

    @Override
    public boolean implementsLimit() {
        return base.implementsLimit();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return base.isStableAcrossRewinds();
    }

    @Override
    public ConcurrentTimeFrameCursor newTimeFrameCursor() {
        return base.newTimeFrameCursor();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return base.recordCursorSupportsRandomAccess();
    }

    @Override
    public boolean supportsConcurrentExecutions() {
        return planReferences != null;
    }

    @Override
    public boolean supportsConcurrentTimeFrameCursor() {
        return base.supportsConcurrentTimeFrameCursor();
    }

    @Override
    public boolean supportsPageFrameCursor() {
        return base.supportsPageFrameCursor();
    }

    @Override
    public boolean supportsReversePageFrameScan() {
        return base.supportsReversePageFrameScan();
    }

    @Override
    public boolean supportsTimeFrameCursor() {
        return base.supportsTimeFrameCursor();
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableName) {
        return base.supportsUpdateRowId(tableName);
    }

    @Override
    public void toPlan(PlanSink sink) {
        base.toPlan(sink);
    }

    @Override
    public boolean usesCompiledFilter() {
        return base.usesCompiledFilter();
    }

    private static void appendLeakedReaderNames(ObjList<TableReader> leakedReaders, int leakedReadersCount, LogRecord log) {
        for (int i = 0; i < leakedReadersCount; i++) {
            log.$(", leaked=").$(leakedReaders.getQuick(i).getTableToken());
        }
    }

    private static LogRecord logStatement(
            LogRecord log,
            long sqlId,
            CharSequence sqlText,
            @Nullable CharSequence variables,
            SqlExecutionContext context,
            QueryEngine engine,
            boolean jit
    ) {
        log.$(" [id=").$(sqlId)
                .$(", sql=`").$safe(sqlText);
        putVariables(log, variables);
        return log.$("`, ").$(context)
                .$(", engine=").$(engine.getName())
                .$(", jit=").$(jit);
    }

    // Adds the variables the client sent with the statement, which the statement's text does not
    // show, see SqlExecutionContext.getRequestVariables(). The record has just written the text
    // after an opening backtick, and the caller closes the backtick this leaves open.
    private static void putVariables(LogRecord log, @Nullable CharSequence variables) {
        if (variables != null) {
            log.$("`, vars=`").$safe(variables);
        }
    }

    @Override
    protected void _close() {
        if (planReferences != null && planReferences.decrementAndGet() > 0) {
            return;
        }
        Throwable failure = null;
        try {
            if (executions != null) {
                executions.close();
            } else if (execution != null) {
                execution.closeCursors();
            }
        } catch (Throwable th) {
            failure = th;
        }
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, base));
    }

    private Execution execution() {
        if (execution == null) {
            execution = new Execution();
        }
        return execution;
    }

    /**
     * One execution of the query: its registration, its timing and the cursor its consumer holds. A plan without a
     * pool serves its one execution; a shared plan takes each execution from its pool.
     */
    private final class Execution implements ResourcePoolSupervisor<TableReader> {
        // The failure a batch execution reported to its consumer, kept until the consumer closes the cursor.
        private final AsyncQueryErrorState executionFailure = new AsyncQueryErrorState();
        private final QueryTrace queryTrace = new QueryTrace();
        private final ObjList<TableReader> readers = new ObjList<>();
        private long beginNanos;
        private long clientWaitAccumNanos;
        // -1 when the timer is running (not suspended); doubles as the flag.
        private long clientWaitStartNanos;
        // Nanosecond clock cached at cursor open; used by the timer methods,
        // which may run after executionContext is nulled.
        private NanosecondClock clock;
        private RegisteredRecordCursor cursor = new RegisteredRecordCursor();
        private SqlExecutionContext executionContext;
        private SqlExecutionResources executionResources;
        private long firstRowNanos;
        private RegisteredPageFrameCursor pageFrameCursor = new RegisteredPageFrameCursor();
        private long sqlId;

        private Execution() {
            queryTrace.queryText = sqlText;
        }

        @Override
        public void onResourceBorrowed(TableReader resource) {
            readers.add(resource);
        }

        @Override
        public void onResourceReturned(TableReader resource) {
            int index = readers.remove(resource);
            // After our cursor closes, unregisterAndCleanup() has already cleared the list, so a
            // late return naturally finds nothing -- expected, do not log it. closeCursors() nulls the
            // cursor fields before _close() closes the base factory chain, and that chain returns any
            // reader still borrowed after a failed cursor open re-entrantly through this method,
            // so a nulled field also means the query is shutting down and the return is expected.
            final RegisteredRecordCursor cursor = this.cursor;
            final RegisteredPageFrameCursor pageFrameCursor = this.pageFrameCursor;
            final boolean isCursorOpen = (cursor != null && cursor.isOpen)
                    || (pageFrameCursor != null && pageFrameCursor.isOpen);
            if (index < 0 && isCursorOpen) {
                // Still open but the reader is untracked: our leak bookkeeping is inconsistent.
                // This is NOT pool-entry reuse (a previous hypothesis): R.close() detaches the
                // supervisor (sets it to null) before returnToPool, so a recycled entry cannot
                // deliver a stale return into this query. In practice it means a reader was
                // attributed to this query and then removed out of band -- e.g. unsupported
                // concurrent use of one SqlExecutionContext across statements, which routes
                // another query's borrows through this supervisor slot. Log it as a diagnostic.
                LOG.critical().$("returned reader is not in supervisor's list [tableName=")
                        .$(resource.getTableToken()).I$();
            }
        }

        private void beginExecution(SqlExecutionContext executionContext) {
            final CharSequence sqlText = queryTrace.queryText;
            sqlId = registry.register(sqlText, executionContext);
            try {
                executionResources = executionContext.getExecutionResources();
                clock = executionContext.getCairoEngine().getConfiguration().getNanosecondClock();
                beginNanos = clock.getTicks();
                clientWaitAccumNanos = 0;
                clientWaitStartNanos = -1;
                firstRowNanos = -1;
                executionFailure.clear();
                logStart(sqlId, sqlText, executionContext, jit, queryEngine);
                final ExecutionState executionState = executionContext.getExecutionState();
                if (executionState != null) {
                    executionState.onExecutionStart(executionContext);
                }
                this.executionContext = executionContext;
            } catch (Throwable th) {
                executionResources = null;
                try {
                    registry.unregister(sqlId, executionContext);
                } catch (Throwable cleanup) {
                    Misc.foldCleanupFailure(th, cleanup);
                }
                throw th;
            }
        }

        private void closeCursors() {
            final RegisteredRecordCursor cursor = this.cursor;
            this.cursor = null;
            final RegisteredPageFrameCursor pageFrameCursor = this.pageFrameCursor;
            this.pageFrameCursor = null;
            final Throwable failure = Misc.freeBestEffort(null, cursor);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, pageFrameCursor));
        }

        private void onConsumerResume() {
            if (clientWaitStartNanos != -1) {
                clientWaitAccumNanos += clock.getTicks() - clientWaitStartNanos;
                clientWaitStartNanos = -1;
            }
        }

        private void onConsumerSuspend() {
            if (clientWaitStartNanos == -1 && executionContext != null) {
                clientWaitStartNanos = clock.getTicks();
            }
        }

        private RecordCursor openCursor(SqlExecutionContext executionContext) throws SqlException {
            if (pageFrameCursor.isOpen) {
                throw CairoException.nonCritical().put("cannot open record cursor while page-frame cursor is open");
            }
            if (!cursor.isOpen) {
                beginExecution(executionContext);
                // Install this execution as the reader-pool supervisor for the duration of cursor
                // open, so every table reader the query borrows while building the cursor is
                // attributed to it for leak detection. The supervisor lives on the
                // SqlExecutionContext (not a carrier/thread local) so it survives a continuation
                // that parks inside base.getCursor() and resumes on a different worker -- the
                // displaced value is restored relative to the same context object regardless of
                // which carrier finishes the open. Open runs synchronously per connection (a
                // parked open does not let another statement open a cursor on the same context),
                // so this set/restore is strictly nested and is safe on the shared per-connection
                // context. Readers opened later, during fetch, are not supervised here -- the
                // same limitation as before this change -- because fetch can interleave across
                // PGWire portals, which a single context supervisor slot cannot model.
                final ResourcePoolSupervisor<TableReader> prevSupervisor = executionContext.getReaderPoolSupervisor();
                final QueryEngine prevEngine = executionContext.getQueryEngine();
                executionContext.setReaderPoolSupervisor(this);
                executionContext.setQueryEngine(queryEngine);
                try {
                    if (executions != null && cursor.wasOpened) {
                        cursor = new RegisteredRecordCursor();
                    }
                    final RecordCursor baseCursor = base.getCursor(executionContext);
                    cursor.of(baseCursor); // this should not fail, it is just variable assignment
                } catch (Throwable th) {
                    cursor.closeFailed(th);
                    throw th;
                } finally {
                    executionContext.setQueryEngine(prevEngine);
                    executionContext.setReaderPoolSupervisor(prevSupervisor);
                }
            }
            return cursor;
        }

        /**
         * Opens the page-frame cursor of {@code pageFrameCursorFactory} under the execution, see
         * {@link QueryProgress#getPageFrameCursorFrom}.
         */
        private PageFrameCursor openPageFrameCursor(
                RecordCursorFactory pageFrameCursorFactory,
                SqlExecutionContext executionContext,
                int order
        ) throws SqlException {
            if (cursor.isOpen) {
                throw CairoException.nonCritical().put("cannot open page-frame cursor while record cursor is open");
            }
            if (!pageFrameCursor.isOpen) {
                beginExecution(executionContext);
                // See getCursor: supervise only the synchronous cursor-open window, on the
                // context so it survives a cont park/resume, and restore on return.
                final ResourcePoolSupervisor<TableReader> prevSupervisor = executionContext.getReaderPoolSupervisor();
                final QueryEngine prevEngine = executionContext.getQueryEngine();
                executionContext.setReaderPoolSupervisor(this);
                executionContext.setQueryEngine(queryEngine);
                try {
                    final PageFrameCursor baseCursor = pageFrameCursorFactory.getPageFrameCursor(executionContext, order);
                    pageFrameCursor.of(baseCursor);
                } catch (Throwable th) {
                    pageFrameCursor.close0(th);
                    throw th;
                } finally {
                    executionContext.setQueryEngine(prevEngine);
                    executionContext.setReaderPoolSupervisor(prevSupervisor);
                }
            }
            return pageFrameCursor;
        }

        /**
         * Logs the end of the execution, {@code failure} when it failed, and unregisters it. Returns {@code cleanup}.
         */
        private @Nullable Throwable unregisterAndCleanup(@Nullable Throwable failure, @Nullable Throwable cleanup) {
            final SqlExecutionContext context = executionContext;
            if (context == null) {
                return cleanup;
            }
            final SqlExecutionResources resources = executionResources;
            executionContext = null;
            executionResources = null;
            try {
                onConsumerResume();
                queryTrace.clientWaitNanos = clientWaitAccumNanos;
                queryTrace.firstRowNanos = firstRowNanos;
                queryTrace.resourceGroupCpuWaitNanos = registry.getResourceGroupCpuWaitNanos(sqlId);
                final String sqlText = queryTrace.queryText;
                if (failure == null) {
                    logEnd(sqlId, sqlText, context, beginNanos, readers, queryTrace, queryEngine);
                } else {
                    logError(failure, sqlId, sqlText, context, beginNanos, readers, queryEngine);
                }
            } catch (Throwable th) {
                cleanup = Misc.foldCleanupFailure(cleanup, th);
            }
            // Drain any leaked parallel page-frame sequences before releasing execution
            // resources (e.g. per-worker C++ JSON state) and before expelling leaked readers
            // (which unmaps column pages underneath workers).
            if (resources != null) {
                cleanup = resources.cancelAndAwaitPageFrameSequences(cleanup);
            }
            try {
                registry.unregister(sqlId, context);
            } catch (Throwable th) {
                cleanup = Misc.foldCleanupFailure(cleanup, th);
            }
            if (context.getCairoEngine().getConfiguration().freeLeakedReaders()) {
                // Each leaked reader still references this Execution as its pool supervisor,
                // so closing it re-enters onResourceReturned() -> readers.remove(). Detach each
                // entry from the list BEFORE closing it, so the re-entrant remove() is a harmless
                // no-op and no leaked reader is missed.
                // Expel pooled readers permanently instead of returning them alive to ReaderPool:
                // the leaking cursor still holds a reference to the reader and would otherwise
                // double-close another query's active reader once the pool reuses that instance.
                while (readers.size() > 0) {
                    final TableReader reader = readers.popLast();
                    if (reader instanceof ReaderPool.R pooled) {
                        try {
                            pooled.closeAndExpel(this);
                        } catch (Throwable closeFailure) {
                            cleanup = Misc.foldCleanupFailure(cleanup, closeFailure);
                        }
                    } else {
                        cleanup = Misc.freeBestEffort(cleanup, reader);
                    }
                }
            } else {
                // just clearing readers should fail leak test
                readers.clear();
            }
            return cleanup;
        }

        class RegisteredPageFrameCursor implements PageFrameCursor {
            private PageFrameCursor baseCursor;
            private boolean isOpen = false;

            private RegisteredPageFrameCursor() {
            }

            @Override
            public void calculateSize(RecordCursor.Counter counter) {
                baseCursor.calculateSize(counter);
            }

            @Override
            public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
                baseCursor.calculateSize(circuitBreaker, counter);
            }

            @Override
            public void close() {
                close0(null);
            }

            @Override
            public ColumnMapping getColumnMapping() {
                return baseCursor.getColumnMapping();
            }

            @Override
            public long getRemainingRowsInInterval() {
                return baseCursor.getRemainingRowsInInterval();
            }

            @Override
            public StaticSymbolTable getSymbolTable(int columnIndex) {
                return baseCursor.getSymbolTable(columnIndex);
            }

            @Override
            public boolean hasActivePushdownFilter() {
                return baseCursor.hasActivePushdownFilter();
            }

            @Override
            public boolean hasCustomFrames() {
                return baseCursor.hasCustomFrames();
            }

            @Override
            public boolean hasInexactFrames() {
                return baseCursor.hasInexactFrames();
            }

            @Override
            public long intervalSize() {
                return baseCursor.intervalSize();
            }

            @Override
            public boolean isExternal() {
                return baseCursor.isExternal();
            }

            @Override
            public SymbolTable newSymbolTable(int columnIndex) {
                return baseCursor.newSymbolTable(columnIndex);
            }

            @Override
            public @Nullable PageFrame next(long skipTarget) {
                try {
                    final PageFrame frame = baseCursor.next(skipTarget);
                    if (frame != null && firstRowNanos == -1) {
                        firstRowNanos = clock.getTicks() - beginNanos;
                    }
                    return frame;
                } catch (Throwable th) {
                    close0(th);
                    throw th;
                }
            }

            public void of(PageFrameCursor baseCursor) {
                this.baseCursor = baseCursor;
                this.isOpen = true;
            }

            @Override
            public void rampUpFrameSizes(int firstFrameRowCount) {
                baseCursor.rampUpFrameSizes(firstFrameRowCount);
            }

            @Override
            public void rampUpFrameSizes(int firstFrameRowCount, boolean isParquetPrefixCapped) {
                baseCursor.rampUpFrameSizes(firstFrameRowCount, isParquetPrefixCapped);
            }

            @Override
            public void releaseConsumedFrames() {
                baseCursor.releaseConsumedFrames();
            }

            // Qodana false positive
            @SuppressWarnings("unused")
            @Override
            public void releaseOpenPartitions() {
                baseCursor.releaseOpenPartitions();
            }

            @Override
            public void resumeTimer() {
                onConsumerResume();
            }

            // Qodana false positive
            @SuppressWarnings("unused")
            @Override
            public void setScanProfile(ReaderScanProfile profile) {
                baseCursor.setScanProfile(profile);
            }

            @Override
            public long size() {
                return baseCursor.size();
            }

            @Override
            public long sizeEstimate() {
                return baseCursor.sizeEstimate();
            }

            @Override
            public long sizeUpperBound() {
                return baseCursor.sizeUpperBound();
            }

            @Override
            public boolean supportsSizeCalculation() {
                return baseCursor.supportsSizeCalculation();
            }

            @Override
            public void suspendTimer() {
                onConsumerSuspend();
            }

            @Override
            public void toTop() {
                baseCursor.toTop();
            }

            private void close0(@Nullable Throwable th) {
                if (!isOpen && th == null) {
                    return;
                }
                try {
                    isOpen = false;
                    baseCursor = Misc.free(baseCursor);
                } catch (Throwable th0) {
                    LOG.critical()
                            .$("could not close pageFrame cursor")
                            .$(" [id=").$(sqlId)
                            .$(", sql=`").$safe(queryTrace.queryText)
                            .$(", error=").$(th0)
                            .I$();
                } finally {
                    final Throwable cleanup = unregisterAndCleanup(th, null);
                    if (cleanup != null) {
                        if (th != null) {
                            // Do not attach cleanup to th via addSuppressed(): callers pass reused
                            // FiberLocal/singleton exceptions (e.g. SqlTimeoutException, EntryLockedException).
                            LOG.critical()
                                    .$("could not complete query cleanup")
                                    .$(" [id=").$(sqlId)
                                    .$(", sql=`").$safe(queryTrace.queryText)
                                    .$(", error=").$(cleanup)
                                    .I$();
                        } else {
                            CairoException.rethrowCleanupFailure(cleanup);
                        }
                    }
                }
            }
        }

        /**
         * The consumer owns the cursor until it closes it. A batch execution that fails keeps its base cursor, its
         * registration and its memory tracker, and its base cursor reports the failure again; only the consumer's close
         * ends the execution and returns it to its pool, which discards it. A legacy cursor closes its base cursor when it
         * fails, as it always has.
         */
        class RegisteredRecordCursor implements RecordCursor, ResultBatch.Source {
            private RecordCursor base;
            private boolean wasOpened;
            private boolean isOpen = false;

            @Override
            public ResultBatch.Status pollResult(ResultBatch sink, long rows, @Nullable TaskWait.Sink waitSink) {
                final ResultBatch.Status status;
                try {
                    status = ((ResultBatch.Source) base()).pollResult(sink, rows, waitSink);
                } catch (Throwable th) {
                    onFailure(th);
                    throw th;
                }
                if (status == ResultBatch.Status.FAILED) {
                    onFailure(sink.getFailure());
                } else if (status == ResultBatch.Status.READY && firstRowNanos == -1) {
                    firstRowNanos = clock.getTicks() - beginNanos;
                }
                return status;
            }

            @Override
            public boolean isOpenPending() {
                return ((ResultBatch.Source) base()).isOpenPending();
            }

            @Override
            public boolean isInlineReady() {
                return base() instanceof ResultBatch.Source source && source.isInlineReady();
            }

            @Override
            public ResultBatch.Status settleOpen(ResultBatch sink, @Nullable TaskWait.Sink waitSink) {
                final ResultBatch.Status status;
                try {
                    status = ((ResultBatch.Source) base()).settleOpen(sink, waitSink);
                } catch (Throwable th) {
                    onFailure(th);
                    throw th;
                }
                if (status == ResultBatch.Status.FAILED) {
                    onFailure(sink.getFailure());
                }
                return status;
            }

            @Override
            public TableScan getProjectionScan() {
                return base() instanceof ResultBatch.Source source ? source.getProjectionScan() : null;
            }

            @Override
            public ResultBatch.Output getResultOutput() {
                return base() instanceof ResultBatch.Source source ? source.getResultOutput() : null;
            }

            @Override
            public int getScanDirection() {
                return base() instanceof ResultBatch.Source source
                        ? source.getScanDirection()
                        : RecordCursorFactory.SCAN_DIRECTION_OTHER;
            }

            // Like hasNext(), calculateSize(), size(), sizeEstimate(), sizeUpperBound() and skipRows()
            // can read the rows of the result, so a failure they raise is the query's failure:
            // recording it or closing the cursor with it records the query as failed. Without that,
            // the consumer's close() after the failure would record a successful query.
            @Override
            public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
                final RecordCursor cursor = base();
                try {
                    cursor.calculateSize(circuitBreaker, counter);
                } catch (QueryPendingException e) {
                    throw e;
                } catch (Throwable th) {
                    onFailure(th);
                    throw th;
                }
            }

            @Override
            public void close() {
                final boolean wasOpen = isOpen;
                Throwable cleanup = close0(null);
                if (wasOpen && executions != null) {
                    cleanup = executions.release(Execution.this, executionFailure.hasError(), cleanup);
                }
                CairoException.rethrowCleanupFailure(cleanup);
            }

            @Override
            public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
                base().collectFrameMemoryPools(out);
            }

            @Override
            public Record getRecord() {
                return base().getRecord();
            }

            @Override
            public Record getRecordB() {
                return base().getRecordB();
            }

            @Override
            public SymbolTable getSymbolTable(int columnIndex) {
                return base().getSymbolTable(columnIndex);
            }

            @Override
            public boolean hasNext() {
                final RecordCursor cursor = base();
                try {
                    final boolean hasNext = cursor.hasNext();
                    if (hasNext && firstRowNanos == -1) {
                        firstRowNanos = clock.getTicks() - beginNanos;
                    }
                    return hasNext;
                } catch (QueryPendingException e) {
                    throw e;
                } catch (Throwable th) {
                    onFailure(th);
                    throw th;
                }
            }

            @Override
            public boolean isSizeCheap() {
                return base().isSizeCheap();
            }

            @Override
            public boolean isUsingIndex() {
                return base().isUsingIndex();
            }

            @Override
            public void setDeliveryBlocked(boolean blocked) {
                if (isOpen) {
                    base.setDeliveryBlocked(blocked);
                }
            }

            @Override
            public void setDeliveryPaused(boolean paused) {
                if (isOpen) {
                    base.setDeliveryPaused(paused);
                }
            }

            @Override
            public SymbolTable newSymbolTable(int columnIndex) {
                return base().newSymbolTable(columnIndex);
            }

            public void of(RecordCursor cursor) {
                this.wasOpened = true;
                this.base = cursor;
                this.isOpen = true;
            }

            @Override
            public long preComputedStateSize() {
                return base().preComputedStateSize();
            }

            @Override
            public void recordAt(Record record, long atRowId) {
                base().recordAt(record, atRowId);
            }

            @Override
            public void resumeTimer() {
                if (isOpen) {
                    onConsumerResume();
                }
            }

            @Override
            public void setParentUsedColumns(@Nullable IntHashSet columnIndexes) {
                base().setParentUsedColumns(columnIndexes);
            }

            @Override
            public void setParquetDecodeHint(ParquetDecodeHint hint) {
                base().setParquetDecodeHint(hint);
            }

            @Override
            public void setRecordAtRows(@Nullable RowIdSource source) {
                base().setRecordAtRows(source);
            }

            @Override
            public long size() {
                final RecordCursor cursor = base();
                try {
                    return cursor.size();
                } catch (QueryPendingException e) {
                    throw e;
                } catch (Throwable th) {
                    onFailure(th);
                    throw th;
                }
            }

            @Override
            public long sizeEstimate() {
                final RecordCursor cursor = base();
                try {
                    return cursor.sizeEstimate();
                } catch (QueryPendingException e) {
                    throw e;
                } catch (Throwable th) {
                    onFailure(th);
                    throw th;
                }
            }

            @Override
            public long sizeUpperBound() {
                final RecordCursor cursor = base();
                try {
                    return cursor.sizeUpperBound();
                } catch (QueryPendingException e) {
                    throw e;
                } catch (Throwable th) {
                    onFailure(th);
                    throw th;
                }
            }

            @Override
            public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
                final RecordCursor cursor = base();
                try {
                    cursor.skipRows(rowCount, maxRowsAfterSkip);
                } catch (QueryPendingException e) {
                    throw e;
                } catch (Throwable th) {
                    onFailure(th);
                    throw th;
                }
            }

            @Override
            public void suspendTimer() {
                if (isOpen) {
                    onConsumerSuspend();
                }
            }

            @Override
            public void toTop() {
                base().toTop();
            }

            /**
             * Closes a cursor whose open or read failed with {@code th}.
             */
            void closeFailed(Throwable th) {
                final Throwable cleanup = close0(th);
                if (cleanup != null) {
                    // Do not attach cleanup to th via addSuppressed(): callers pass reused
                    // FiberLocal/singleton exceptions (e.g. SqlTimeoutException, EntryLockedException).
                    LOG.critical()
                            .$("could not complete query cleanup")
                            .$(" [id=").$(sqlId)
                            .$(", sql=`").$safe(queryTrace.queryText)
                            .$(", error=").$(cleanup)
                            .I$();
                }
            }

            private RecordCursor base() {
                if (base == null) {
                    throw new IllegalStateException("query cursor is closed");
                }
                return base;
            }

            /**
             * Closes the base cursor and ends the registration, logging {@code th}, or the failure the execution reported,
             * as the error it ended with. Returns the cleanup failures.
             */
            private @Nullable Throwable close0(@Nullable Throwable th) {
                final boolean wasOpen = isOpen;
                if (!wasOpen && th == null) {
                    return null;
                }
                Throwable cleanup = null;
                if (wasOpen) {
                    isOpen = false;
                    final RecordCursor closed = base;
                    base = null;
                    try {
                        closed.close();
                    } catch (Throwable e) {
                        if (executions != null && th == null) {
                            cleanup = e;
                        } else {
                            LOG.critical().$("could not close record cursor [id=").$(sqlId)
                                    .$(", sql=`").$safe(queryTrace.queryText).$("`, error=").$(e).I$();
                        }
                    }
                }
                Throwable failure = th != null ? th : executionFailure.hasError() ? executionFailure.buildThrowable() : null;
                if (cleanup != null) {
                    failure = Misc.foldCleanupFailure(failure, cleanup);
                }
                // a cleanup failure of a successful execution is the error it ends with, and its consumer's close throws it
                return unregisterAndCleanup(failure, failure == cleanup ? cleanup : null);
            }

            private void onFailure(Throwable th) {
                if (base instanceof ResultBatch.Source) {
                    executionFailure.setError(th);
                } else {
                    closeFailed(th);
                }
            }
        }
    }
}
