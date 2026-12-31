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

import io.questdb.ConsoleActivity;
import io.questdb.Metrics;
import io.questdb.TelemetryOrigin;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cutlass.QueryHostUnavailableException;
import io.questdb.cutlass.SelectCache;
import io.questdb.cutlass.http.ActiveConnectionTracker;
import io.questdb.cutlass.http.HttpChunkedResponse;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.HttpConstants;
import io.questdb.cutlass.http.HttpException;
import io.questdb.cutlass.http.HttpKeywords;
import io.questdb.cutlass.http.HttpRequestHandler;
import io.questdb.cutlass.http.HttpRequestHeader;
import io.questdb.cutlass.http.HttpRequestProcessor;
import io.questdb.cutlass.http.LocalValue;
import io.questdb.cutlass.http.ex.RetryOperationException;
import io.questdb.cutlass.parquet.ParquetExportMode;
import io.questdb.cutlass.text.Utf8Exception;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.ReadOnlyStatementGate;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.SqlTimeoutException;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.SCSequence;
import io.questdb.network.NoSpaceLeftInResponseBufferException;
import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.std.Chars;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.Clock;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.Path;

import java.io.Closeable;
import java.util.concurrent.locks.Lock;

import static io.questdb.cutlass.http.HttpConstants.URL_PARAM_LIMIT;
import static io.questdb.cutlass.http.HttpConstants.URL_PARAM_QUERY;
import static io.questdb.cutlass.http.HttpConstants.URL_PARAM_SRC;
import static io.questdb.cutlass.http.HttpConstants.URL_PARAM_TELEMETRY;
import static java.net.HttpURLConnection.*;

public class JsonQueryProcessor implements HttpRequestProcessor, HttpRequestHandler, Closeable {

    private static final Log LOG = LogFactory.getLog(JsonQueryProcessor.class);
    private static final LocalValue<JsonQueryProcessorState> LV = new LocalValue<>();
    protected final ObjList<QueryExecutor> queryExecutors = new ObjList<>();
    private final long asyncCommandTimeout;
    private final long asyncWriterStartTimeout;
    private final JsonQueryProcessorConfiguration configuration;
    private final CairoEngine engine;
    private final int maxSqlRecompileAttempts;
    private final Metrics metrics;
    private final Clock nanosecondClock;
    private final Path path;
    private final byte requiredAuthType;
    private final int sharedWorkerCount;

    public JsonQueryProcessor(
            JsonQueryProcessorConfiguration configuration,
            CairoEngine engine,
            int sharedQueryWorkerCount
    ) {
        try {
            this.configuration = configuration;
            this.path = new Path();
            this.engine = engine;
            this.sharedWorkerCount = sharedQueryWorkerCount;
            requiredAuthType = configuration.getRequiredAuthType();

            final QueryExecutor sendConfirmation = this::updateMetricsAndSendConfirmation;
            this.queryExecutors.extendAndSet(CompiledQuery.SELECT, this::executeNewSelect);
            this.queryExecutors.extendAndSet(CompiledQuery.INSERT, this::executeInsert);
            this.queryExecutors.extendAndSet(CompiledQuery.TRUNCATE, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.ALTER, this::executeAlterTable);
            this.queryExecutors.extendAndSet(CompiledQuery.SET, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.DROP, this::executeDdl);
            this.queryExecutors.extendAndSet(CompiledQuery.PSEUDO_SELECT, this::executePseudoSelect);
            this.queryExecutors.extendAndSet(CompiledQuery.CREATE_TABLE, this::executeDdl);
            this.queryExecutors.extendAndSet(CompiledQuery.INSERT_AS_SELECT, this::executeInsert);
            this.queryExecutors.extendAndSet(CompiledQuery.COPY_REMOTE, JsonQueryProcessor::cannotCopyRemote);
            this.queryExecutors.extendAndSet(CompiledQuery.RENAME_TABLE, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.REPAIR, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.UPDATE, this::executeUpdate);
            this.queryExecutors.extendAndSet(CompiledQuery.VACUUM, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.COMPACT, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.BEGIN, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.COMMIT, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.ROLLBACK, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.CREATE_TABLE_AS_SELECT, this::executeDdl);
            this.queryExecutors.extendAndSet(CompiledQuery.CHECKPOINT_CREATE, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.CHECKPOINT_RELEASE, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.DEALLOCATE, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.EXPLAIN, this::executeExplain);
            this.queryExecutors.extendAndSet(CompiledQuery.TABLE_RESUME, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.TABLE_SUSPEND, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.TABLE_SET_TYPE, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.TABLE_REBASE, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.CREATE_USER, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.ALTER_USER, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.CANCEL_QUERY, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.EMPTY, (state, cq, keepAliveHeader) -> sendEmptyQueryNotice(state, keepAliveHeader));
            this.queryExecutors.extendAndSet(CompiledQuery.CREATE_MAT_VIEW, this::executeDdl);
            this.queryExecutors.extendAndSet(CompiledQuery.CREATE_LIVE_VIEW, this::executeDdl);
            this.queryExecutors.extendAndSet(CompiledQuery.CREATE_VIEW, this::executeDdl);
            this.queryExecutors.extendAndSet(CompiledQuery.COMPILE_VIEW, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.ALTER_VIEW, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.ALTER_STORAGE_POLICY, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.REFRESH_MAT_VIEW, sendConfirmation);
            this.queryExecutors.extendAndSet(CompiledQuery.BACKUP_DATABASE, sendConfirmation);

            // Query types start with 1 instead of 0, so we have to add 1 to the expected size.
            assert this.queryExecutors.size() == (CompiledQuery.TYPES_COUNT + 1);
            assert hasExecutorForEveryType(this.queryExecutors);
            this.nanosecondClock = configuration.getNanosecondClock();
            this.maxSqlRecompileAttempts = engine.getConfiguration().getMaxSqlRecompileAttempts();
            this.metrics = engine.getMetrics();
            this.asyncWriterStartTimeout = engine.getConfiguration().getWriterAsyncCommandBusyWaitTimeout();
            this.asyncCommandTimeout = engine.getConfiguration().getWriterAsyncCommandMaxTimeout();
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    @Override
    public void close() {
        Misc.free(path);
    }

    public void execute0(JsonQueryProcessorState state) throws PeerDisconnectedException, PeerIsSlowToReadException {
        OperationFuture fut = state.getOperationFuture();
        final HttpConnectionContext context = state.getHttpConnectionContext();
        try {
            final QueryEngine queryEngine = context.getRequestQueryEngine(engine);
            RecordCursorFactory inlineCachedFactory = null;
            if (queryEngine == QueryEngine.BATCH) {
                if (fut == null && !context.isOnQueryHost(engine)) {
                    context.checkQueryHostAvailable(engine);
                    final SqlExecutionContextImpl peekCtx = context.getOrCreateSqlExecutionContext(engine, sharedWorkerCount);
                    peekCtx.with(context.getSecurityContext(), null, null, context.getFd(), null);
                    peekCtx.setQueryEngine(QueryEngine.BATCH);
                    final CharSequence cacheKey = state.getSelectCacheKey(peekCtx);
                    inlineCachedFactory = SelectCache.pollIf(
                            context.getSelectCache(),
                            cacheKey,
                            JsonQueryProcessor::isInlineCachedFactory
                    );
                }
                if (inlineCachedFactory == null && context.deferQuery(engine)) {
                    state.handoff = QueryHandoff.EXECUTE;
                    throw PeerIsSlowToReadException.INSTANCE;
                }
            } else if (context.returnToHomeWrite()) {
                state.handoff = QueryHandoff.EXECUTE;
                throw PeerIsSlowToReadException.INSTANCE;
            }
            final SqlExecutionContextImpl sqlExecutionContext;
            final RecordCursorFactory factory;
            try {
                NetworkSqlExecutionCircuitBreaker circuitBreaker = context.getOrCreateCircuitBreaker(engine);
                sqlExecutionContext = context.getOrCreateSqlExecutionContext(engine, sharedWorkerCount);
                sqlExecutionContext.setQueryFutureUpdateListener(configuration.getQueryFutureUpdateListener());
                circuitBreaker.resetTimer();

                if (fut == null) {
                    metrics.jsonQueryMetrics().markStart();
                    state.startExecutionTimer();
                    // do not set random for a new request to avoid copying random from previous request into next one
                    // the only time we need to copy random from the state is when we resume request execution
                    sqlExecutionContext.with(context.getSecurityContext(), null, null, context.getFd(), circuitBreaker.of(context.getFd()));
                    sqlExecutionContext.setSessionResourceGroup(state.getResourceGroup());
                    sqlExecutionContext.initNow();
                    if (state.getStatementTimeout() > 0L) {
                        circuitBreaker.setTimeout(state.getStatementTimeout());
                    } else {
                        circuitBreaker.resetMaxTimeToDefault();
                    }
                }

                state.mountSqlExecutionOwner();
                if (fut != null) {
                    retryQueryExecution(state, fut);
                    return;
                }

                sqlExecutionContext.setQueryEngine(queryEngine);
                if (inlineCachedFactory != null) {
                    factory = inlineCachedFactory;
                    inlineCachedFactory = null;
                } else {
                    factory = SelectCache.poll(context.getSelectCache(), state.getSelectCacheKey(sqlExecutionContext));
                }
            } finally {
                if (inlineCachedFactory != null) {
                    Misc.free(inlineCachedFactory);
                }
            }
            if (factory != null) {
                // queries with sensitive info are not cached, doLog = true
                if (!state.isSqlExecutionOwnerStarted()) {
                    try {
                        state.beginSqlExecutionOwner(state.getQuery(), sqlExecutionContext, CompiledQuery.SELECT);
                    } catch (RuntimeException | Error e) {
                        // The cache poll transferred ownership to this request, but an admission
                        // failure happened before executeCachedSelect() could hand it to the state.
                        final Throwable cleanupFailure = Misc.freeBestEffort(null, factory);
                        if (cleanupFailure != null && cleanupFailure != e) {
                            e.addSuppressed(cleanupFailure);
                        }
                        throw e;
                    }
                }
                try {
                    state.publishSqlExecutionOwner(false);
                    sqlExecutionContext.storeTelemetry(CompiledQuery.SELECT, TelemetryOrigin.HTTP);
                    executeCachedSelect(state, factory);
                } catch (TableReferenceOutOfDateException e) {
                    if (context.getLastRequestBytesSent() > 0 || !state.isBeforeResponseHeader()) {
                        state.setQueryCacheable(false);
                        internalError(HTTP_INTERNAL_ERROR, e, state, context.getMetrics());
                        readyForNextRequest(context);
                        return;
                    }
                    LOG.info().$safe(e.getFlyweightMessage()).$();
                    if (queryEngine == QueryEngine.BATCH && !context.isOnQueryHost(engine) && context.deferQuery(engine)) {
                        state.setRnd(sqlExecutionContext.getRandom());
                        state.parkSqlExecutionOwner();
                        state.handoff = QueryHandoff.RECOMPILE;
                        throw PeerIsSlowToReadException.INSTANCE;
                    }
                    compileAndExecuteQuery(state);
                }
            } else {
                // new query
                compileAndExecuteQuery(state);
            }
        } catch (SqlException | ImplicitCastException e) {
            state.setQueryCacheable(false);
            sendException(
                    state,
                    e.getPosition(),
                    e.getFlyweightMessage(),
                    HTTP_BAD_REQUEST
            );
            readyForNextRequest(context);
        } catch (EntryUnavailableException e) {
            LOG.info().$("[fd=").$(context.getFd()).$("] resource busy, will retry").$();
            state.unmountSqlExecutionOwner();
            throw RetryOperationException.INSTANCE;
        } catch (CairoException e) {
            internalError(
                    getStatusCode(e),
                    e,
                    state,
                    context.getMetrics()
            );
            readyForNextRequest(context);
        } catch (PeerIsSlowToReadException | PeerDisconnectedException e) {
            // re-throw the exception
            throw e;
        } catch (Throwable e) {
            internalError(
                    HTTP_INTERNAL_ERROR,
                    e,
                    state,
                    context.getMetrics()
            );
            readyForNextRequest(context);
        }
    }

    @Override
    public void failRequest(HttpConnectionContext context, HttpException e) throws PeerDisconnectedException, PeerIsSlowToReadException {
        final JsonQueryProcessorState state = LV.get(context);
        final HttpChunkedResponse response = context.getChunkedResponse();
        sendException(
                state,
                e.getPosition(),
                e.getFlyweightMessage(),
                HTTP_BAD_REQUEST
        );
        response.shutdownWrite();
    }

    @Override
    public String getName() {
        return ActiveConnectionTracker.PROCESSOR_JSON;
    }

    @Override
    public HttpRequestProcessor getProcessor(HttpRequestHeader requestHeader) {
        return this;
    }

    @Override
    public byte getRequiredAuthType() {
        return requiredAuthType;
    }

    @Override
    public void onRequestComplete(HttpConnectionContext context) throws PeerDisconnectedException, PeerIsSlowToReadException {
        JsonQueryProcessorState state = LV.get(context);
        if (state == null) {
            LV.set(context, state = new JsonQueryProcessorState(
                    context,
                    nanosecondClock,
                    configuration.getKeepAliveHeader()
            ));
        }

        // clear random for a new request to avoid reusing random between requests
        state.setRnd(null);

        recordConsoleDelivery(context.getRequestHeader(), engine.getConsoleActivity());

        if (parseUrl(state, configuration.getKeepAliveHeader())) {
            execute0(state);
        } else {
            readyForNextRequest(context);
        }
    }

    @Override
    public void onRequestRetry(HttpConnectionContext context) throws PeerDisconnectedException, PeerIsSlowToReadException {
        JsonQueryProcessorState state = LV.get(context);
        if (state != null && state.handoff == QueryHandoff.RECOMPILE) {
            state.handoff = null;
            resumeRecompile(state, context);
            return;
        }
        execute0(state);
    }

    @Override
    public void parkRequest(HttpConnectionContext context, boolean pausedQuery) {
        final JsonQueryProcessorState state = LV.get(context);
        if (state != null && state.handoff == null) {
            state.setPausedQuery(pausedQuery);
            // preserve random when we park the context
            SqlExecutionContextImpl sqlExecutionContext = context.getOrCreateSqlExecutionContext(engine, sharedWorkerCount);
            state.setRnd(sqlExecutionContext.getRandom());
            state.parkSqlExecutionOwner();
        }
    }

    @Override
    public boolean processServiceAccountCookie(HttpConnectionContext context, SecurityContext securityContext) {
        return context.getCookieHandler().processServiceAccountCookie(context, securityContext);
    }

    @Override
    public boolean reservedOneAdminConnection() {
        return true;
    }

    @Override
    public void resumeSend(HttpConnectionContext context) throws PeerDisconnectedException, PeerIsSlowToReadException {
        final JsonQueryProcessorState state = LV.get(context);
        if (state != null) {
            if (state.handoff == QueryHandoff.EXECUTE) {
                state.handoff = null;
                execute0(state);
                return;
            }
            if (state.handoff == QueryHandoff.RECOMPILE) {
                state.handoff = null;
                resumeRecompile(state, context);
                return;
            }
            try {
                if (state.hasActiveBatchExecutionWork()) {
                    if (state.isInlineBatchCursor()) {
                        context.checkQueryHostAvailable(engine);
                    } else if (context.deferQuery(engine)) {
                        state.handoff = QueryHandoff.RESUME;
                        throw PeerIsSlowToReadException.INSTANCE;
                    }
                } else if (state.hasActiveSqlExecutionWork() && context.returnToHomeWrite()) {
                    state.handoff = QueryHandoff.RESUME;
                    throw PeerIsSlowToReadException.INSTANCE;
                }
                state.handoff = null;
                // we are resuming request execution, we need to copy random to execution context
                NetworkSqlExecutionCircuitBreaker circuitBreaker = context.getOrCreateCircuitBreaker(engine);
                SqlExecutionContextImpl sqlExecutionContext = context.getOrCreateSqlExecutionContext(engine, sharedWorkerCount);
                sqlExecutionContext.with(context.getSecurityContext(), null, state.getRnd(), context.getFd(), circuitBreaker.of(context.getFd()));
                if (!state.isPausedQuery()) {
                    context.resumeResponseSend();
                } else {
                    state.setPausedQuery(false);
                }
                state.resumeSqlExecutionOwner();
                doResumeSend(state, context);
            } catch (TableReferenceOutOfDateException e) {
                if (context.getLastRequestBytesSent() == 0 && state.isBeforeResponseHeader()) {
                    state.clearCursorAndFactory();
                    if (state.isCompiled() && state.getRecompileAttempts() >= maxSqlRecompileAttempts) {
                        state.setQueryCacheable(false);
                        sendException(state, 0, e.getFlyweightMessage(), HTTP_BAD_REQUEST);
                        readyForNextRequest(context);
                        return;
                    }
                    if (state.isCompiled()) {
                        state.incrementRecompileAttempts();
                    }
                    LOG.info().$safe(e.getFlyweightMessage()).$();
                    final SqlExecutionContextImpl sqlExecutionContext = context.getOrCreateSqlExecutionContext(engine, sharedWorkerCount);
                    state.setRnd(sqlExecutionContext.getRandom());
                    state.unmountSqlExecutionOwner();
                    resumeRecompile(state, context);
                    return;
                }
                state.setQueryCacheable(false);
                internalError(
                        HTTP_INTERNAL_ERROR,
                        e,
                        state,
                        context.getMetrics()
                );
            } catch (CairoException e) {
                state.setQueryCacheable(state.isQueryCacheable() && e.isCacheable());
                internalError(
                        getStatusCode(e),
                        e,
                        state,
                        context.getMetrics()
                );
            } catch (PeerIsSlowToReadException | PeerDisconnectedException e) {
                throw e;
            } catch (Throwable e) {
                state.setQueryCacheable(false);
                internalError(
                        HTTP_INTERNAL_ERROR,
                        e,
                        state,
                        context.getMetrics()
                );
            }
        }
    }

    private static void cannotCopyRemote(
            JsonQueryProcessorState state,
            CompiledQuery cc,
            CharSequence keepAliveHeader
    ) throws SqlException {
        throw SqlException.$(0, "copy from STDIN is not supported over REST");
    }

    private static int getStatusCode(CairoException e) {
        if (e instanceof QueryHostUnavailableException) {
            return HTTP_UNAVAILABLE;
        }
        if (e.isAuthorizationError()) {
            return HTTP_FORBIDDEN;
        }
        return HTTP_BAD_REQUEST;
    }

    // Every declared CompiledQuery type must resolve to a non-null executor. The list-size check alone
    // is blind to a null hole below the highest-set index (extendAndSet(EMPTY) grows the list past it),
    // which is how a missing CREATE_LIVE_VIEW executor once slipped through as a runtime NPE on /exec.
    // Indices 15/16 are a permanent gap in the type numbering (VACUUM = UPDATE + 3).
    private static boolean hasExecutorForEveryType(ObjList<QueryExecutor> executors) {
        for (int type = 1; type <= CompiledQuery.TYPES_COUNT; type++) {
            if (type == 15 || type == 16) {
                continue;
            }
            if (executors.getQuick(type) == null) {
                return false;
            }
        }
        return true;
    }

    private static boolean isInlineCachedFactory(RecordCursorFactory factory) {
        return BatchRecordCursorFactory.isInlineEligible(ParquetExportMode.unwrapFactory(factory));
    }

    private static void logInternalError(
            Throwable e,
            JsonQueryProcessorState state,
            Metrics metrics
    ) {
        if (e instanceof CairoException ce) {
            if (ce.isInterruption()) {
                state.info().$("query cancelled [reason=`").$safe(ce.getFlyweightMessage())
                        .$("`, q=`").$safe(state.getQueryOrHidden())
                        .$("`]").$();
            } else if (ce.isCritical()) {
                state.critical().$("error [msg=`").$safe(ce.getFlyweightMessage())
                        .$("`, errno=").$(ce.getErrno())
                        .$(", q=`").$safe(state.getQueryOrHidden())
                        .$("`]").$();
            } else {
                state.error().$("error [msg=`").$safe(ce.getFlyweightMessage())
                        .$("`, errno=").$(ce.getErrno())
                        .$(", q=`").$safe(state.getQueryOrHidden())
                        .$("`]").$();
            }
        } else if (e instanceof HttpException) {
            state.error().$("internal HTTP server error [reason=`").$safe(((HttpException) e).getFlyweightMessage())
                    .$("`, q=`").$safe(state.getQueryOrHidden())
                    .$("`]").$();
        } else {
            state.critical().$("internal error [ex=").$(e)
                    .$(", q=`").$safe(state.getQueryOrHidden())
                    .$("`]").$();
            // This is a critical error, so we treat it as an unhandled one.
            metrics.healthMetrics().incrementUnhandledErrors();
        }
    }

    private static void readyForNextRequest(HttpConnectionContext context) {
        LOG.debug().$("all sent [fd=").$(context.getFd())
                .$(", lastRequestBytesSent=").$(context.getLastRequestBytesSent())
                .$(", nCompletedRequests=").$(context.getNCompletedRequests() + 1)
                .$(", totalBytesSent=").$(context.getTotalBytesSent()).I$();
    }

    private static void recordConsoleDelivery(HttpRequestHeader header, ConsoleActivity consoleActivity) {
        if (HttpKeywords.isDelivered(header.getUrlParam(URL_PARAM_TELEMETRY))
                && HttpKeywords.isCon(header.getUrlParam(URL_PARAM_SRC))) {
            consoleActivity.recordDelivery();
        }
    }

    private static void sendConfirmation(
            JsonQueryProcessorState state,
            CharSequence keepAliveHeader
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        final HttpConnectionContext context = state.getHttpConnectionContext();
        final HttpChunkedResponse response = context.getChunkedResponse();

        state.storeConfirmation();
        header(response, context, keepAliveHeader, 200);
        state.onResumeConfirmation(response);
    }

    private static void sendEmptyQueryNotice(
            JsonQueryProcessorState state,
            CharSequence keepAliveHeader
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        final HttpConnectionContext context = state.getHttpConnectionContext();
        final HttpChunkedResponse response = context.getChunkedResponse();

        state.storeEmptyQuery();
        header(response, context, keepAliveHeader, 200);
        state.onResumeEmptyQuery(response);
    }

    private static void sendInsertConfirmation(
            JsonQueryProcessorState state,
            CharSequence keepAliveHeader
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        final HttpConnectionContext context = state.getHttpConnectionContext();
        final HttpChunkedResponse response = context.getChunkedResponse();

        state.storeInsertConfirmation();
        header(response, context, keepAliveHeader, 200);
        state.onResumeInsertConfirmation(response);
    }

    private static void sendUpdateConfirmation(
            JsonQueryProcessorState state,
            CharSequence keepAliveHeader,
            long updateRecords
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        final HttpConnectionContext context = state.getHttpConnectionContext();
        final HttpChunkedResponse response = context.getChunkedResponse();

        state.storeUpdateConfirmation(updateRecords);
        header(response, context, keepAliveHeader, 200);
        state.onResumeUpdateConfirmation(response);
    }

    private void resumeRecompile(
            JsonQueryProcessorState state,
            HttpConnectionContext context
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        try {
            final QueryEngine queryEngine = context.getRequestQueryEngine(engine);
            if (queryEngine == QueryEngine.BATCH && !context.isOnQueryHost(engine) && context.deferQuery(engine)) {
                state.parkSqlExecutionOwner();
                state.handoff = QueryHandoff.RECOMPILE;
                throw PeerIsSlowToReadException.INSTANCE;
            }
            final NetworkSqlExecutionCircuitBreaker circuitBreaker = context.getOrCreateCircuitBreaker(engine);
            final SqlExecutionContextImpl sqlExecutionContext = context.getOrCreateSqlExecutionContext(engine, sharedWorkerCount);
            sqlExecutionContext.setQueryFutureUpdateListener(configuration.getQueryFutureUpdateListener());
            sqlExecutionContext.with(context.getSecurityContext(), null, state.getRnd(), context.getFd(), circuitBreaker.of(context.getFd()));
            sqlExecutionContext.setSessionResourceGroup(state.getResourceGroup());
            sqlExecutionContext.setQueryEngine(queryEngine);
            state.resumeExecutionTimer();
            state.mountSqlExecutionOwner();
            compileAndExecuteQuery(state);
        } catch (SqlException | ImplicitCastException e) {
            state.setQueryCacheable(false);
            sendException(
                    state,
                    e.getPosition(),
                    e.getFlyweightMessage(),
                    HTTP_BAD_REQUEST
            );
            readyForNextRequest(context);
        } catch (EntryUnavailableException e) {
            LOG.info().$("[fd=").$(context.getFd()).$("] resource busy, will retry").$();
            state.parkSqlExecutionOwner();
            state.handoff = QueryHandoff.RECOMPILE;
            throw RetryOperationException.INSTANCE;
        } catch (CairoException e) {
            internalError(
                    getStatusCode(e),
                    e,
                    state,
                    context.getMetrics()
            );
            readyForNextRequest(context);
        } catch (PeerIsSlowToReadException | PeerDisconnectedException e) {
            throw e;
        } catch (Throwable e) {
            internalError(
                    HTTP_INTERNAL_ERROR,
                    e,
                    state,
                    context.getMetrics()
            );
            readyForNextRequest(context);
        }
    }

    private void compileAndExecuteQuery(
            JsonQueryProcessorState state
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, SqlException {
        SqlExecutionContextImpl sqlExecutionContext = state.getHttpConnectionContext().getOrCreateSqlExecutionContext(engine, sharedWorkerCount);
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            for (; ; ) {
                final long compilationStart = nanosecondClock.getTicks();
                final CompiledQuery cc;
                // The variables reach this statement's compile and nothing else: an operation
                // that parses SQL when it executes, such as CREATE TABLE AS, reads the text alone.
                sqlExecutionContext.setQueryVariables(state.getQueryVariables(), state.getQuery());
                try {
                    cc = compiler.compile(state.getQuery(), sqlExecutionContext);
                } finally {
                    sqlExecutionContext.setQueryVariables(null, null);
                }
                state.markCompiled();
                state.ofCompiled(cc);
                state.setQueryType(cc.getType());
                if (!state.isSqlExecutionOwnerStarted()) {
                    try {
                        state.beginSqlExecutionOwner(state.getQuery(), sqlExecutionContext, cc.getType());
                    } catch (RuntimeException | Error e) {
                        cc.freeAfterOwnerStartFailure(e);
                        throw e;
                    }
                }
                state.publishSqlExecutionOwner(sqlExecutionContext.containsSecret());
                sqlExecutionContext.storeTelemetry(cc.getType(), TelemetryOrigin.HTTP);
                state.setCompilerNanos(nanosecondClock.getTicks() - compilationStart);
                // Read-only boundary gate: engine.isReadOnlyMode() flips to true as the FIRST step of
                // an in-place PRIMARY->REPLICA switch cascade, before the security context resolved for
                // this request reflects the replica role. A write/DDL submitted over /exec on a
                // connection authorized while the node was still PRIMARY would otherwise be executed and
                // land on a node that is already demoting (its WAL uploader may have closed), losing the
                // write once the node settles as a replica. Re-checking the live engine state per
                // statement closes that window for the HTTP /exec path. The statement-type classification
                // (and the parquet-export temp-table DROP exemption) lives in ReadOnlyStatementGate so
                // the pg-wire gate in PGPipelineEntry and this one cannot drift apart.
                if (engine.isReadOnlyMode()
                        && ReadOnlyStatementGate.isRefusedOnReadOnly(cc.getType(), cc.getOperation(), engine.getConfiguration())) {
                    // The compiled query holds a native op (InsertOperation, UpdateOperation,
                    // AlterOperation, or an Operation subtype for CREATE/DROP). The per-type
                    // executors that normally free these ops are not reached when we throw here,
                    // so we must free them explicitly to avoid a native-memory leak per refused
                    // request. closeAllButSelect() frees INSERT/UPDATE/ALTER ops; Misc.free
                    // covers CREATE/DROP operation subtypes.
                    cc.closeAllButSelect();
                    Misc.free(cc.getOperation());
                    throw CairoException.readOnlyAccess();
                }
                // todo: reconsider whether we need to keep the SqlCompiler instance open while executing the query
                // the problem is the each instance of the compiler has just a single instance of the CompilerQuery object.
                // the CompilerQuery is used as a flyweight(?) and we cannot return the SqlCompiler instance to the pool
                // until we extract the result from the CompilerQuery.
                try {
                    queryExecutors.getQuick(cc.getType()).execute(
                            state,
                            cc,
                            configuration.getKeepAliveHeader()
                    );
                    break;
                } catch (TableReferenceOutOfDateException e) {
                    final HttpConnectionContext context = state.getHttpConnectionContext();
                    if (context.getLastRequestBytesSent() > 0 || !state.isBeforeResponseHeader()) {
                        state.setQueryCacheable(false);
                        internalError(HTTP_INTERNAL_ERROR, e, state, context.getMetrics());
                        readyForNextRequest(context);
                        break;
                    }
                    if (state.getRecompileAttempts() >= maxSqlRecompileAttempts) {
                        throw SqlException.$(0, e.getFlyweightMessage());
                    }
                    state.incrementRecompileAttempts();
                    LOG.info().$safe(e.getFlyweightMessage()).$();
                    // will recompile
                }
            }
        } finally {
            state.setContainsSecret(sqlExecutionContext.containsSecret());
        }
    }

    private void doResumeSend(
            JsonQueryProcessorState state,
            HttpConnectionContext context
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        LOG.debug().$("resume [fd=").$(context.getFd()).I$();

        final HttpChunkedResponse response = context.getChunkedResponse();
        while (true) {
            try {
                state.resume(response);
                break;
            } catch (QueryPendingException e) {
                throw PeerIsSlowToReadException.INSTANCE;
            } catch (SqlException | ImplicitCastException e) {
                // close the factory on reset instead of caching it
                state.setQueryCacheable(false);
                sendException(
                        state,
                        e.getPosition(),
                        e.getFlyweightMessage(),
                        HTTP_BAD_REQUEST
                );
                // close the factory on reset instead of caching it
                break;
            } catch (NoSpaceLeftInResponseBufferException ignored) {
                if (response.resetToBookmark()) {
                    response.sendChunk(false);
                } else {
                    // out unit of data, column value or query is larger than response content buffer
                    state.logBufferTooSmall();
                    throw CairoException.nonCritical()
                            .put("response buffer is too small for the column value [columnName=").put(state.getCurrentColumnName())
                            .put(", columnIndex=").put(state.getCurrentColumnIndex())
                            .put(']');
                }
            }
        }
        // reached the end naturally?
        readyForNextRequest(context);
    }

    private void executeAlterTable(
            JsonQueryProcessorState state,
            CompiledQuery cq,
            CharSequence keepAliveHeader
    ) throws PeerIsSlowToReadException, PeerDisconnectedException, SqlException {
        OperationFuture fut = null;
        try {
            fut = cq.execute(state.getEventSubSequence());
            int waitResult = fut.await(getAsyncWriterStartTimeout(state));
            if (waitResult != OperationFuture.QUERY_COMPLETE) {
                state.setOperationFuture(fut);
                fut = null;
                throw EntryUnavailableException.instance("retry alter table wait");
            }
        } finally {
            if (fut != null) {
                fut.close();
            }
        }
        metrics.jsonQueryMetrics().markComplete();
        sendConfirmation(state, keepAliveHeader);
    }

    private void executeCachedSelect(
            JsonQueryProcessorState state,
            RecordCursorFactory factory
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, SqlException {
        state.setCompilerNanos(0);
        SqlExecutionContextImpl sqlExecutionContext = state.getHttpConnectionContext().getOrCreateSqlExecutionContext(engine, sharedWorkerCount);
        sqlExecutionContext.setCacheHit(true);
        executeSelect0(state, factory, true);
    }

    private void executeDdl(
            JsonQueryProcessorState state,
            CompiledQuery cq,
            CharSequence keepAliveHeader
    ) throws PeerIsSlowToReadException, PeerDisconnectedException, SqlException {
        SqlExecutionContextImpl sqlExecutionContext = state.getHttpConnectionContext().getOrCreateSqlExecutionContext(engine, sharedWorkerCount);
        Operation op = cq.getOperation();
        try {
            int waitResult = executeDdlFenced(
                    sqlExecutionContext,
                    cq.getType(),
                    op,
                    state.getEventSubSequence(),
                    getAsyncWriterStartTimeout(state)
            );
            if (waitResult != OperationFuture.QUERY_COMPLETE) {
                state.setOperation(op);
                // clear operation to report to avoid closing it
                op = null;
                throw EntryUnavailableException.instance("retry alter table wait");
            }
        } finally {
            Misc.free(op);
        }
        metrics.jsonQueryMetrics().markComplete();
        sendConfirmation(state, keepAliveHeader);
    }

    /**
     * Demote write-fence for the HTTP /exec CTAS/CREATE/DROP/CREATE MAT VIEW/CREATE VIEW arms, the twin
     * of pg-wire's PGPipelineEntry.executeDdlFenced. These DDL statements submit op.execute() outside any
     * writer funnel, so the pre-compile gate in compileAndExecuteQuery is their only read-only check --
     * and that read is check-then-act: the operation can begin while the node is still PRIMARY and
     * externalize its effect (a fresh table, a CTAS data commit, a drop) on a node that flips to REPLICA
     * mid-execute, acknowledging with HTTP 200 a change no uploader replicates.
     * <p>
     * For a non-WAL CTAS the data commit lives inside execute() (SqlCompilerImpl.copyTableData ->
     * writer.commit(), with the writer built directly via new TableWriter, bypassing the pooled
     * acquire-gates and so uncounted by the demote drain); for a WAL CTAS the externalization is the WAL
     * pump inside the same execute(). Holding the role-switch READ lock across the in-lock re-check AND
     * op.execute() serializes the whole operation against the flip and so closes both windows from one
     * seam: either the flip ran first (we see REPLICA and refuse without executing) or the operation runs
     * fully as PRIMARY and the flip's flag publish (which takes the WRITE side) waits behind it. The READ
     * side lets concurrent commits on other tables/protocols run in parallel; only the role flip is
     * excluded.
     * <p>
     * Both refusal checks consult the SAME ReadOnlyStatementGate predicate the pre-compile gate uses --
     * NOT a blanket isReadOnlyMode() refusal -- because the gate carries the one DDL exemption a read-only
     * replica must keep: the admin's DROP of the HTTP parquet exporter's leftover temp table. A blanket
     * refusal here would refuse the exempted DROP the pre-gate just allowed through (the regression CI
     * build 241196 caught).
     * <p>
     * The retry path (retryQueryExecution) needs no second fence: it only awaits the already-submitted
     * future and never re-invokes op.execute(). The operation's async apply path acquires the same fence,
     * so this method releases its read hold before waiting for the future.
     */
    private int executeDdlFenced(
            SqlExecutionContextImpl sqlExecutionContext,
            int sqlType,
            Operation op,
            SCSequence eventSubSequence,
            long awaitTimeout
    ) throws SqlException {
        if (engine.isReadOnlyMode()
                && ReadOnlyStatementGate.isRefusedOnReadOnly(sqlType, op, engine.getConfiguration())) {
            throw CairoException.readOnlyAccess();
        }
        final Lock lock = engine.getRoleSwitchReadLock();
        final OperationFuture future;
        lock.lock();
        try {
            // Authoritative in-lock re-check against the role flip, which holds the WRITE side of this
            // lock around the REPLICA flag publish. op.execute() runs inside the read hold so the flip
            // cannot interleave (its write acquire waits), while other commits share the read side.
            if (engine.isReadOnlyMode()
                    && ReadOnlyStatementGate.isRefusedOnReadOnly(sqlType, op, engine.getConfiguration())) {
                throw CairoException.readOnlyAccess();
            }
            future = op.execute(sqlExecutionContext, eventSubSequence);
        } finally {
            lock.unlock();
        }
        try (future) {
            return future.await(awaitTimeout);
        }
    }

    // same as select new but disallows caching of EXPLAIN plans
    private void executeExplain(
            JsonQueryProcessorState state,
            CompiledQuery cq,
            CharSequence keepAliveHeader
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, SqlException {
        executeSelect0(state, cq.getRecordCursorFactory(), false);
    }

    private void executeInsert(
            JsonQueryProcessorState state,
            CompiledQuery cq,
            CharSequence keepAliveHeader
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, SqlException {
        SqlExecutionContextImpl sqlExecutionContext = state.getHttpConnectionContext().getOrCreateSqlExecutionContext(engine, sharedWorkerCount);
        try (InsertOperation insert = cq.popInsertOperation()) {
            insert.execute(sqlExecutionContext).await();
            metrics.jsonQueryMetrics().markComplete();
            sendInsertConfirmation(state, keepAliveHeader);
        }
    }

    private void executeNewSelect(
            JsonQueryProcessorState state,
            CompiledQuery cq,
            CharSequence keepAliveHeader
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, SqlException {
        executeSelect0(state, cq.getRecordCursorFactory(), cq.isCacheable());
    }

    private void executePseudoSelect(
            JsonQueryProcessorState state,
            CompiledQuery cq,
            CharSequence keepAliveHeader
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, SqlException {
        final RecordCursorFactory factory = cq.getRecordCursorFactory();
        if (factory == null) {
            updateMetricsAndSendConfirmation(state, cq, keepAliveHeader);
            return;
        }

        // new import case
        executeSelect0(state, factory, false);
    }

    private void executeSelect0(
            JsonQueryProcessorState state,
            RecordCursorFactory factory,
            boolean queryCacheable
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, SqlException {
        final HttpConnectionContext context = state.getHttpConnectionContext();
        SqlExecutionContextImpl sqlExecutionContext = context.getOrCreateSqlExecutionContext(engine, sharedWorkerCount);
        if (!state.of(factory, queryCacheable)) {
            readyForNextRequest(context);
            return;
        }

        final RecordCursor cursor;
        try {
            cursor = factory.getCursor(sqlExecutionContext);
        } catch (Throwable th) {
            // clear factory in the state because we already set it
            state.clearFactory();
            throw th;
        }

        try {
            state.setCursor(cursor);
            if (state.hasActiveBatchExecutionWork()) {
                if (!context.isOnQueryHost(engine) && !BatchRecordCursorFactory.isCursorInlineReady(cursor)) {
                    if (context.deferQuery(engine)) {
                        state.setPausedQuery(true);
                        state.setRnd(sqlExecutionContext.getRandom());
                        state.parkSqlExecutionOwner();
                        state.handoff = QueryHandoff.RESUME;
                        throw PeerIsSlowToReadException.INSTANCE;
                    }
                }
            } else if (context.returnToHomeWrite()) {
                state.setPausedQuery(true);
                state.setRnd(sqlExecutionContext.getRandom());
                state.parkSqlExecutionOwner();
                state.handoff = QueryHandoff.RESUME;
                throw PeerIsSlowToReadException.INSTANCE;
            }
            doResumeSend(state, context);
            metrics.jsonQueryMetrics().markComplete();
        } catch (TableReferenceOutOfDateException ex) {
            if (context.getLastRequestBytesSent() == 0 && state.isBeforeResponseHeader()) {
                state.clearCursorAndFactory();
                throw ex;
            }
            state.setQueryCacheable(false);
            throw ex;
        } catch (CairoException ex) {
            state.setQueryCacheable(queryCacheable && ex.isCacheable());
            throw ex;
        }
    }

    private void executeUpdate(
            JsonQueryProcessorState state,
            CompiledQuery cq,
            CharSequence keepAliveHeader
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, SqlException {
        HttpConnectionContext context = state.getHttpConnectionContext();
        NetworkSqlExecutionCircuitBreaker circuitBreaker = context.getOrCreateCircuitBreaker(engine);
        SqlExecutionContextImpl sqlExecutionContext = context.getOrCreateSqlExecutionContext(engine, sharedWorkerCount);
        circuitBreaker.resetTimer();
        sqlExecutionContext.initNow();
        OperationFuture fut = null;
        boolean isAsyncWait = false;
        try {
            // closeOnDone hands the update operation over. execute() closes it when the statement
            // completes or fails, a cancelled query and an OOM included, and the future closes
            // the one it holds.
            fut = cq.execute(sqlExecutionContext, state.getEventSubSequence(), true);
            int waitResult = fut.await(getAsyncWriterStartTimeout(state));
            if (waitResult != OperationFuture.QUERY_COMPLETE) {
                isAsyncWait = true;
                state.setOperationFuture(fut);
                throw EntryUnavailableException.instance("retry update table wait");
            }
            // All good, finished updates
            final long updatedCount = fut.getAffectedRowsCount();
            metrics.jsonQueryMetrics().markComplete();
            sendUpdateConfirmation(state, keepAliveHeader, updatedCount);
        } finally {
            if (!isAsyncWait && fut != null) {
                fut.close();
            }
        }
    }

    private long getAsyncWriterStartTimeout(JsonQueryProcessorState state) {
        return Math.min(asyncWriterStartTimeout, state.getStatementTimeout());
    }

    private void internalError(
            int code,
            Throwable e,
            JsonQueryProcessorState state,
            Metrics metrics
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        logInternalError(e, state, metrics);
        if (e instanceof FlyweightMessageContainer ex) {
            sendException(state, ex.getPosition(), ex.getFlyweightMessage(), code);
        } else {
            sendException(state, 0, Misc.getMessageOrClassName(e), code);
        }
    }

    private boolean parseUrl(
            JsonQueryProcessorState state,
            CharSequence keepAliveHeader
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        // Query text.
        final HttpConnectionContext context = state.getHttpConnectionContext();
        final HttpRequestHeader header = context.getRequestHeader();
        final DirectUtf8Sequence query = header.getUrlParam(URL_PARAM_QUERY);
        if (query == null || query.size() == 0) {
            try {
                state.configure(header, null, 0, Long.MAX_VALUE);
            } catch (Utf8Exception e) {
                // This should never happen.
                // Since we are not parsing query text, we should not have any encoding issues.
            }
            state.info().$("Empty query header received. Sending empty reply.").$();
            sendEmptyQueryNotice(state, keepAliveHeader);
            return false;
        }

        // Url Params.
        long skip = 0;
        long stop = Long.MAX_VALUE;

        DirectUtf8Sequence limit = header.getUrlParam(URL_PARAM_LIMIT);
        if (limit != null) {
            int sepPos = Chars.indexOf(limit.asAsciiCharSequence(), ',');
            try {
                if (sepPos > 0) {
                    skip = Numbers.parseLong(limit, 0, sepPos) - 1;
                    if (sepPos + 1 < limit.size()) {
                        stop = Numbers.parseLong(limit, sepPos + 1, limit.size());
                    }
                } else {
                    stop = Numbers.parseLong(limit);
                }
            } catch (NumericException ex) {
                // Skip or stop will have the default value.
            }
        }
        if (stop < 0) {
            stop = 0;
        }

        if (skip < 0) {
            skip = 0;
        }

        if ((stop - skip) > configuration.getMaxQueryResponseRowLimit()) {
            stop = skip + configuration.getMaxQueryResponseRowLimit();
        }

        try {
            state.configure(header, query, skip, stop);
        } catch (Utf8Exception e) {
            state.info().$("Bad UTF8 encoding").$();
            HttpChunkedResponse response = context.getChunkedResponse();
            state.storeBadUtf8();
            header(response, context, keepAliveHeader, HTTP_BAD_REQUEST);
            state.onResumeBadUtf8(response);
            return false;
        }

        try {
            state.parseQueryVariables(header);
        } catch (SqlException e) {
            state.info().$("invalid variables [msg=").$safe(e.getFlyweightMessage()).I$();
            state.storeVariablesError(e.getPosition(), e.getFlyweightMessage());
            header(context.getChunkedResponse(), context, keepAliveHeader, HTTP_BAD_REQUEST);
            state.onResumeError(context.getChunkedResponse());
            return false;
        }
        if (!state.parseResourceGroup(header)) {
            state.info().$("resource_group is not valid UTF-8").$();
            state.storeError("resource_group is not valid UTF-8");
            header(context.getChunkedResponse(), context, keepAliveHeader, HTTP_BAD_REQUEST);
            state.onResumeError(context.getChunkedResponse());
            return false;
        }
        // for the log lines of the statements the request runs; the connection clears them
        context.getOrCreateSqlExecutionContext(engine, sharedWorkerCount).setRequestVariables(state.getQueryVariables());
        return true;
    }

    private void retryQueryExecution(
            JsonQueryProcessorState state,
            OperationFuture fut
    ) throws PeerIsSlowToReadException, PeerDisconnectedException, SqlException {
        final int waitResult;
        try {
            waitResult = fut.await(0);
        } catch (TableReferenceOutOfDateException e) {
            state.freeAsyncOperation();
            compileAndExecuteQuery(state);
            return;
        }

        if (waitResult != OperationFuture.QUERY_COMPLETE) {
            long timeout = state.getStatementTimeout() > 0 ? state.getStatementTimeout() : asyncCommandTimeout;
            if (state.getExecutionTimeNanos() / 1_000_000L < timeout) {
                // Schedule a retry
                throw EntryUnavailableException.instance("wait for update query");
            } else {
                state.freeAsyncOperation();
                throw SqlTimeoutException.timeout("Query timeout. Please add HTTP header 'Statement-Timeout' with timeout in ms [timeout=").put(timeout).put("ms]");
            }
        } else {
            // Done
            state.freeAsyncOperation();
            if (state.getQueryType() == CompiledQuery.UPDATE) {
                sendUpdateConfirmation(state, configuration.getKeepAliveHeader(), fut.getAffectedRowsCount());
            } else {
                // Alter, sends ddl:OK
                sendConfirmation(state, configuration.getKeepAliveHeader());
            }
        }
    }

    private void updateMetricsAndSendConfirmation(
            JsonQueryProcessorState state,
            CompiledQuery cq,
            CharSequence keepAliveHeader
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        metrics.jsonQueryMetrics().markComplete();
        sendConfirmation(state, keepAliveHeader);
    }

    protected static void header(
            HttpChunkedResponse response,
            HttpConnectionContext context,
            CharSequence keepAliveHeader,
            int statusCode
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        // State management note: We assume our response sink buffer is large enough to accommodate for all
        // HTTP response headers. In other words - this method never throws the NoSpaceLeftInResponseBufferException
        // exception.
        // It can still throw PeerIsSlowToReadException when there is no space in TCP send buffer! In practice, it means
        // the processor should advance its state BEFORE calling this method.

        response.status(statusCode, HttpConstants.CONTENT_TYPE_JSON);
        response.headers().setKeepAlive(keepAliveHeader);
        context.getCookieHandler().setServiceAccountCookie(response.headers(), context.getSecurityContext());
        final CharSequence sessionId = context.getSessionIdSink();
        if (!sessionId.isEmpty()) {
            context.getCookieHandler().setSessionCookie(response.headers(), sessionId);
        }
        response.sendHeader();
    }

    void sendException(
            JsonQueryProcessorState state,
            int position,
            CharSequence message,
            int code
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        final HttpConnectionContext context = state.getHttpConnectionContext();
        final HttpChunkedResponse response = context.getChunkedResponse();
        if (context.getLastRequestBytesSent() > 0) {
            state.storeQuerySuffixError(position, message);
            doResumeSend(state, context);
            return;
        }
        state.storeError(position, message);
        header(response, context, configuration.getKeepAliveHeader(), code);
        state.onResumeError(response);
    }

    @FunctionalInterface
    public interface QueryExecutor {
        void execute(
                JsonQueryProcessorState state,
                CompiledQuery cc,
                CharSequence keepAliveHeader
        ) throws PeerDisconnectedException, PeerIsSlowToReadException, SqlException;
    }
}
