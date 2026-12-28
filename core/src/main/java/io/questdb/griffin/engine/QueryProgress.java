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
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.griffin.ExecutionState;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionResources;
import io.questdb.griffin.SqlParser;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameCursor;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.metrics.QueryTrace;
import io.questdb.mp.SCSequence;
import io.questdb.std.Chars;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.ProfilerEvents;
import io.questdb.std.ProfilerSpans;
import io.questdb.std.datetime.NanosecondClock;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

// Factory that adds query to registry on getCursor() and removes on cursor close().
public class QueryProgress extends AbstractRecordCursorFactory implements ResourcePoolSupervisor<TableReader> {
    // this field is modified via reflection from tests, via LogFactory.enableGuaranteedLogging
    @SuppressWarnings("FieldMayBeFinal")
    private static Log LOG = LogFactory.getLog(QueryProgress.class);
    private RecordCursorFactory base;
    private long beginNanos;
    private long clientWaitAccumNanos;
    // -1 when the timer is running (not suspended); doubles as the flag.
    private long clientWaitStartNanos;
    // Nanosecond clock cached at cursor open; used by the timer methods,
    // which may run after executionContext is nulled.
    private NanosecondClock clock;
    private RegisteredRecordCursor cursor;
    private SqlExecutionContext executionContext;
    private SqlExecutionResources executionResources;
    private long firstRowNanos;
    private boolean hasResultError;
    private final boolean jit;
    private RegisteredPageFrameCursor pageFrameCursor;
    private final QueryTrace queryTrace = new QueryTrace();
    private final ObjList<TableReader> readers = new ObjList<>();
    private final QueryRegistry registry;
    private long sqlId;

    public QueryProgress(QueryRegistry registry, CharSequence sqlText, RecordCursorFactory base) {
        super(base.getMetadata());
        this.base = base;
        this.registry = registry;
        this.cursor = new RegisteredRecordCursor();
        this.pageFrameCursor = new RegisteredPageFrameCursor();
        this.jit = base.usesCompiledFilter();
        queryTrace.queryText = Chars.toString(sqlText);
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
            log.$(" [id=").$(sqlId)
                    .$(", sql=`").$safe(sqlText);
            putVariables(log, variables);
            log.$("`, ").$(executionContext)
                    .$(", jit=").$(isJit)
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
            log.$(" [id=").$(sqlId)
                    .$(", sql=`").$safe(sqlText == null ? "**subquery**" : sqlText);
            putVariables(log, variables);
            log.$("`, ").$(executionContext)
                    .$(", jit=").$(executionContext.getJitMode() != SqlJitMode.JIT_MODE_DISABLED)
                    .$(", time=").$(durationNanos);
            if (e instanceof FlyweightMessageContainer) {
                final int pos = ((FlyweightMessageContainer) e).getPosition();
                final int errno = e instanceof CairoException ? ((CairoException) e).getErrno() : 0;
                final CharSequence message = ((FlyweightMessageContainer) e).getFlyweightMessage();
                log.$(", msg=").$safe(message)
                        .$(", errno=").$(errno);
                putErrorPosition(log, ", pos=", pos, variables != null);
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
        if (executionContext.shouldLogSql() && executionContext.getCairoEngine().getConfiguration().getLogSqlQueryProgressExe() && sqlText != null) {
            final CharSequence variables = executionContext.getRequestVariables();
            final LogRecord log = LOG.info()
                    .$("exe")
                    .$(" [id=").$(sqlId)
                    .$(", sql=`").$safe(sqlText);
            putVariables(log, variables);
            log.$("`, ").$(executionContext)
                    .$(", jit=").$(jit)
                    .I$();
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
        return cursor.base;
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (pageFrameCursor.isOpen) {
            throw CairoException.nonCritical().put("cannot open record cursor while page-frame cursor is open");
        }
        if (!cursor.isOpen) {
            beginExecution(executionContext);
            // Install this factory as the reader-pool supervisor for the duration of cursor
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
            executionContext.setReaderPoolSupervisor(this);
            try {
                final String previous = startQuerySpan(":open");
                try {
                    cursor.of(base.getCursor(executionContext));
                } finally {
                    ProfilerSpans.switchTo(previous);
                }
            } catch (Throwable th) {
                cursor.close0(th);
                throw th;
            } finally {
                executionContext.setReaderPoolSupervisor(prevSupervisor);
            }
        }
        return cursor;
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
        if (cursor.isOpen) {
            throw CairoException.nonCritical().put("cannot open page-frame cursor while record cursor is open");
        }
        if (!pageFrameCursor.isOpen) {
            beginExecution(executionContext);
            // See getCursor: supervise only the synchronous cursor-open window, on the
            // context so it survives a cont park/resume, and restore on return.
            final ResourcePoolSupervisor<TableReader> prevSupervisor = executionContext.getReaderPoolSupervisor();
            executionContext.setReaderPoolSupervisor(this);
            try {
                final String previous = startQuerySpan(":open");
                try {
                    pageFrameCursor.of(pageFrameCursorFactory.getPageFrameCursor(executionContext, order));
                } finally {
                    ProfilerSpans.switchTo(previous);
                }
            } catch (Throwable th) {
                pageFrameCursor.close0(th);
                throw th;
            } finally {
                executionContext.setReaderPoolSupervisor(prevSupervisor);
            }
        }
        return pageFrameCursor;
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
    public void onResourceBorrowed(TableReader resource) {
        readers.add(resource);
        // A different query can reload the reader before this one first touches its pages.
        if (ProfilerEvents.isEnabled() && !executionContext.isValidationOnly()) {
            final TableToken table = resource.getTableToken();
            ProfilerEvents.emitReader(
                    sqlId,
                    table.getTableName(),
                    table.getTableId(),
                    resource.getTxn(),
                    resource.getSeqTxn(),
                    resource.size(),
                    resource.getPartitionCount()
            );
        }
    }

    @Override
    public void onResourceReturned(TableReader resource) {
        int index = readers.remove(resource);
        // After our cursor closes, unregisterAndCleanup() has already cleared the list, so a
        // late return naturally finds nothing -- expected, do not log it. _close() nulls the
        // cursor fields before it closes the base factory chain, and that chain returns any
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

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return base.recordCursorSupportsRandomAccess();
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

    // Adds the variables the client sent with the statement, which the statement's text does not
    // show, see SqlExecutionContext.getRequestVariables(). The record has just written the text
    // after an opening backtick, and the caller closes the backtick this leaves open.
    private static void putVariables(LogRecord log, @Nullable CharSequence variables) {
        if (variables != null) {
            log.$("`, vars=`").$safe(variables);
        }
    }

    private void beginExecution(SqlExecutionContext executionContext) {
        this.executionContext = executionContext;
        final CharSequence sqlText = queryTrace.queryText;
        sqlId = registry.register(sqlText, executionContext);
        this.executionResources = executionContext.getExecutionResources();
        clock = executionContext.getCairoEngine().getConfiguration().getNanosecondClock();
        beginNanos = clock.getTicks();
        clientWaitAccumNanos = 0;
        clientWaitStartNanos = -1;
        firstRowNanos = -1;
        hasResultError = false;
        logStart(sqlId, sqlText, executionContext, jit);
        final ExecutionState executionState = executionContext.getExecutionState();
        if (executionState != null) {
            executionState.onExecutionStart(executionContext);
        }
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

    // Only scope synchronous cursor calls. An open cursor can sit idle while the
    // consumer reads another result on the same thread.
    private String startQuerySpan(String phase) {
        return ProfilerSpans.switchTo(ProfilerSpans.isEnabled() && !executionContext.isValidationOnly() ? "q:" + sqlId + phase : null);
    }

    private void unregisterAndCleanup(@Nullable Throwable th) {
        // When execution context is null, the cursor has never been opened.
        // Otherwise, cursor open attempt has been made, but may not have fully succeeded.
        // In this case we must be certain that we still track the reader leak
        if (executionContext != null) {
            try {
                // A close during suspension (client disconnect, abandoned portal) ends
                // the terminal wait interval here so it is counted.
                onConsumerResume();
                if (ProfilerEvents.isEnabled() && !executionContext.isValidationOnly()) {
                    ProfilerEvents.emitQuery(sqlId, clock.getTicks() - beginNanos, clientWaitAccumNanos, th != null || hasResultError);
                }
                queryTrace.clientWaitNanos = clientWaitAccumNanos;
                queryTrace.firstRowNanos = firstRowNanos;
                // The scheduler counter belongs to the logical statement owner and starts at zero.
                // Sampling at traced-cursor close includes the initial post-classification dispatch
                // wait and every scheduler wait accrued through cursor close. Admission and client
                // backpressure are excluded because the owner has no runnable dispatch while waiting.
                queryTrace.resourceGroupCpuWaitNanos = registry.getResourceGroupCpuWaitNanos(sqlId);
                String sqlText = queryTrace.queryText;
                if (th == null) {
                    logEnd(sqlId, sqlText, executionContext, beginNanos, readers, queryTrace);
                } else {
                    logError(th, sqlId, sqlText, executionContext, beginNanos, readers);
                }
            } finally {
                // Unregister must follow the base cursor close call to avoid concurrent access
                // to cleaned up circuit breaker.
                final SqlExecutionContext ctx = executionContext;
                final SqlExecutionResources resources = executionResources;
                // make sure we never double-unregister queries
                executionContext = null;
                executionResources = null;
                // Drain any leaked parallel page-frame sequences before releasing execution
                // resources (e.g. per-worker C++ JSON state) and before expelling leaked readers
                // (which unmaps column pages underneath workers).
                Throwable cleanupFailure = resources != null
                        ? resources.cancelAndAwaitPageFrameSequences(null)
                        : null;
                try {
                    registry.unregister(sqlId, ctx);
                } catch (Throwable unregisterFailure) {
                    cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, unregisterFailure);
                }
                if (ctx.getCairoEngine().getConfiguration().freeLeakedReaders()) {
                    // Each leaked reader still references this QueryProgress as its pool supervisor,
                    // so closing it re-enters onResourceReturned() -> readers.remove(). A fixed-index
                    // walk (Misc.freeObjListAndClear) would resize the list mid-iteration and skip
                    // every other reader. Detach each entry from the list BEFORE closing it, so the
                    // re-entrant remove() is a harmless no-op and no leaked reader is missed.
                    // Expel pooled readers permanently instead of returning them alive to ReaderPool:
                    // the leaking cursor still holds a reference to the reader and would otherwise
                    // double-close another query's active reader once the pool reuses that instance.
                    while (readers.size() > 0) {
                        int last = readers.size() - 1;
                        TableReader reader = readers.getQuick(last);
                        readers.remove(last);
                        if (reader instanceof ReaderPool.R pooled) {
                            try {
                                pooled.closeAndExpel();
                            } catch (Throwable closeFailure) {
                                cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, closeFailure);
                            }
                        } else {
                            cleanupFailure = Misc.freeBestEffort(cleanupFailure, reader);
                        }
                    }
                } else {
                    // just clearing readers should fail leak test
                    readers.clear();
                }
                if (cleanupFailure != null) {
                    if (th != null) {
                        // Do not attach cleanupFailure to th via addSuppressed(): callers pass reused
                        // FiberLocal/singleton exceptions (e.g. SqlTimeoutException, EntryLockedException).
                        LOG.critical()
                                .$("could not complete query cleanup")
                                .$(" [id=").$(sqlId)
                                .$(", sql=`").$safe(queryTrace.queryText)
                                .$(", error=").$(cleanupFailure)
                                .I$();
                    } else {
                        CairoException.rethrowCleanupFailure(cleanupFailure);
                    }
                }
            }
        }
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final RegisteredRecordCursor cursor = this.cursor;
        this.cursor = null;
        final RegisteredPageFrameCursor pageFrameCursor = this.pageFrameCursor;
        this.pageFrameCursor = null;

        Throwable failure = Misc.freeBestEffort(null, cursor);
        failure = Misc.freeBestEffort(failure, base);
        failure = Misc.freeBestEffort(failure, pageFrameCursor);
        CairoException.rethrowCleanupFailure(failure);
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
                if (firstRowNanos != -1) {
                    return baseCursor.next(skipTarget);
                }
                final String previous = startQuerySpan(":first");
                try {
                    final PageFrame frame = baseCursor.next(skipTarget);
                    if (frame != null) {
                        firstRowNanos = clock.getTicks() - beginNanos;
                    }
                    return frame;
                } finally {
                    ProfilerSpans.switchTo(previous);
                }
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
                unregisterAndCleanup(th);
            }
        }
    }

    class RegisteredRecordCursor implements RecordCursor {
        private RecordCursor base;
        private boolean isOpen = false;

        // Like hasNext(), calculateSize(), size() and skipRows() can read the rows of
        // the result, so a failure they raise is the query's failure: closing the
        // cursor with it records the query as failed. Without that, the consumer's
        // close() after the failure would record a successful query.
        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            try {
                base.calculateSize(circuitBreaker, counter);
            } catch (Throwable th) {
                close0(th);
                throw th;
            }
        }

        @Override
        public void close() {
            close0(null);
        }

        @Override
        public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
            base.collectFrameMemoryPools(out);
        }

        @Override
        public Record getRecord() {
            return base.getRecord();
        }

        @Override
        public Record getRecordB() {
            return base.getRecordB();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return base.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            try {
                if (firstRowNanos != -1) {
                    return base.hasNext();
                }
                final String previous = startQuerySpan(":first");
                try {
                    final boolean hasNext = base.hasNext();
                    if (hasNext) {
                        firstRowNanos = clock.getTicks() - beginNanos;
                    }
                    return hasNext;
                } finally {
                    ProfilerSpans.switchTo(previous);
                }
            } catch (Throwable th) {
                close0(th);
                throw th;
            }
        }

        @Override
        public boolean isSizeCheap() {
            return base.isSizeCheap();
        }

        @Override
        public boolean isUsingIndex() {
            return base.isUsingIndex();
        }

        @Override
        public void markResultError() {
            hasResultError = true;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return base.newSymbolTable(columnIndex);
        }

        public void of(RecordCursor cursor) {
            this.base = cursor;
            this.isOpen = true;
        }

        @Override
        public long preComputedStateSize() {
            return base.preComputedStateSize();
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            base.recordAt(record, atRowId);
        }

        @Override
        public void resumeTimer() {
            onConsumerResume();
        }

        @Override
        public void setParentUsedColumns(@Nullable IntHashSet columnIndexes) {
            base.setParentUsedColumns(columnIndexes);
        }

        @Override
        public void setParquetDecodeHint(ParquetDecodeHint hint) {
            base.setParquetDecodeHint(hint);
        }

        @Override
        public void setRecordAtRows(@Nullable RowIdSource source) {
            base.setRecordAtRows(source);
        }

        @Override
        public long size() {
            try {
                return base.size();
            } catch (Throwable th) {
                close0(th);
                throw th;
            }
        }

        @Override
        public long sizeEstimate() {
            try {
                return base.sizeEstimate();
            } catch (Throwable th) {
                close0(th);
                throw th;
            }
        }

        @Override
        public long sizeUpperBound() {
            try {
                return base.sizeUpperBound();
            } catch (Throwable th) {
                close0(th);
                throw th;
            }
        }

        @Override
        public void suspendTimer() {
            onConsumerSuspend();
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            try {
                base.skipRows(rowCount, maxRowsAfterSkip);
            } catch (Throwable th) {
                close0(th);
                throw th;
            }
        }

        @Override
        public void toTop() {
            base.toTop();
        }

        private void close0(@Nullable Throwable th) {
            if (!isOpen && th == null) {
                return;
            }
            try {
                if (isOpen) {
                    isOpen = false;
                    base = Misc.free(base);
                }
            } catch (Throwable th0) {
                LOG.critical()
                        .$("could not close record cursor")
                        .$(" [id=").$(sqlId)
                        .$(", sql=`").$safe(queryTrace.queryText)
                        .$(", error=").$(th0)
                        .I$();
            } finally {
                unregisterAndCleanup(th);
            }
        }
    }
}
