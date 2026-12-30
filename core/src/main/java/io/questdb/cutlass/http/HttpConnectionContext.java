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

package io.questdb.cutlass.http;

import io.questdb.Metrics;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.security.DenyAllSecurityContext;
import io.questdb.cairo.security.PrincipalContext;
import io.questdb.cairo.security.SecurityContextFactory;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.SelectCacheKey;
import io.questdb.cutlass.http.ex.BufferOverflowException;
import io.questdb.cutlass.http.ex.NotEnoughLinesException;
import io.questdb.cutlass.http.ex.RetryFailedOperationException;
import io.questdb.cutlass.http.ex.RetryOperationException;
import io.questdb.cutlass.http.ex.TooFewBytesReceivedException;
import io.questdb.cutlass.http.processors.RejectProcessor;
import io.questdb.cutlass.qwp.server.QwpBrowserAuthorization;
import io.questdb.cutlass.qwp.server.QwpIngressHttpProcessor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.network.HeartBeatException;
import io.questdb.network.IOContext;
import io.questdb.network.IODispatcher;
import io.questdb.network.IOOperation;
import io.questdb.network.Net;
import io.questdb.network.NetworkFacade;
import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.network.PeerIsSlowToWriteException;
import io.questdb.network.ServerDisconnectException;
import io.questdb.network.Socket;
import io.questdb.network.SocketFactory;
import io.questdb.network.TlsSessionInitFailedException;
import io.questdb.std.AssociativeCache;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjectPool;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.datetime.Clock;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.StdoutSink;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cutlass.http.HttpConstants.*;
import static io.questdb.cutlass.http.HttpResponseSink.HTTP_TOO_MANY_REQUESTS;
import static io.questdb.network.IODispatcher.*;
import static java.net.HttpURLConnection.*;

public class HttpConnectionContext extends IOContext<HttpConnectionContext> implements Locality, Retry {
    private static final String CROSS_ORIGIN_REQUEST_FROM_HTTPS_ORIGIN_OF_HOST_REJECTED = "cross-origin browser request rejected: Origin is the https origin of Host, but the connection is plaintext; behind a TLS-terminating proxy, set browser.tls.termination.enabled=true";
    private static final String CROSS_ORIGIN_REQUEST_FROM_HTTP_ORIGIN_OF_HOST_REJECTED = "cross-origin browser request rejected: Origin is the http origin of Host, but browser.tls.termination.enabled says that browsers reach the server through a TLS-terminating proxy, over https; open the page through the proxy, or set browser.tls.termination.enabled=false if browsers also reach the server directly";
    private static final String CROSS_ORIGIN_REQUEST_FROM_NON_HTTP_ORIGIN_REJECTED = "cross-origin browser request rejected: Origin does not match Host and is not an http or https origin, like the null that file: pages and sandboxed frames send, so http.browser.allowed.origins cannot admit it; serve the page from an http or https origin and list that origin";
    private static final String CROSS_ORIGIN_REQUEST_REJECTED = "cross-origin browser request rejected: Origin does not match Host and is not listed in http.browser.allowed.origins";
    private static final String CROSS_SITE_REQUEST_FROM_NON_HTTP_ORIGIN_REJECTED = "cross-site browser request rejected: Sec-Fetch-Site is neither same-origin nor none, and Origin is not an http or https origin, like the null that file: pages and sandboxed frames send, so http.browser.allowed.origins cannot admit it; serve the page from an http or https origin and list that origin";
    private static final String CROSS_SITE_REQUEST_REJECTED = "cross-site browser request rejected: Sec-Fetch-Site is neither same-origin nor none, and Origin is not listed in http.browser.allowed.origins";
    private static final String CROSS_SITE_REQUEST_WITHOUT_ORIGIN_REJECTED = "cross-site browser request rejected: Sec-Fetch-Site is neither same-origin nor none, and the request has no Origin, like any link or embedded resource on another site, so http.browser.allowed.origins cannot admit it; open the URL directly";
    private static final String FALSE = "false";
    private static final String HOST_NAME_REJECTED = "host name rejected: without authentication, the server serves only IP addresses, single-label names, special-use domains such as localhost, and the names listed in http.allowed.hosts";
    private static final Log LOG = LogFactory.getLog(HttpConnectionContext.class);
    private static final int NO_RESUME_PROCESSOR = Integer.MIN_VALUE;
    private static final String QWP_CREDENTIAL_MALFORMED = "QWP browser credential rejected: the questdb.qwp.authorization subprotocol must carry exactly one unpadded base64url Authorization value";
    private static final String QWP_CREDENTIAL_NOT_ACCEPTED = "QWP browser credential rejected: it is accepted only on a QWP WebSocket upgrade from an origin listed in qwp.browser.allowed.origins that also offers questdb.qwp.v1 (or questdb.qwp.durable-ack.v1 on ingress)";
    private static final String QWP_CREDENTIAL_NOT_AUTHENTICATED = "QWP browser credential rejected: authentication failed";
    private static final String QWP_CREDENTIAL_WITH_AUTHORIZATION_HEADER = "QWP browser credential rejected: the upgrade also carries an Authorization header";
    private static final String QWP_CROSS_ORIGIN_WITHOUT_CREDENTIAL = QwpIngressHttpProcessor.ERROR_CROSS_ORIGIN_NOT_ALLOWED
            + "; a cross-origin browser upgrade cannot authenticate with cookies or an Authorization header, only with the questdb.qwp.authorization subprotocol from an origin listed in qwp.browser.allowed.origins";
    private static final String SEC_FETCH_SITE_NONE = "none";
    private static final String SEC_FETCH_SITE_SAME_ORIGIN = "same-origin";
    private static final String TRUE = "true";
    private final ActiveConnectionTracker activeConnectionTracker;
    private final HttpAuthenticator authenticator;
    private final ChunkedContentParser chunkedContentParser = new ChunkedContentParser();
    private final HttpServerConfiguration configuration;
    private final HttpCookieHandler cookieHandler;
    private final HttpCredentialFingerprint credentialFingerprint = new HttpCredentialFingerprint();
    private final ObjectPool<DirectUtf8String> csPool;
    private final boolean dumpNetworkTraffic;
    private final int forceFragmentationReceiveChunkSize;
    private final HttpHeaderParser headerParser;
    private final LocalValueMap localValueMap = new LocalValueMap();
    private final Metrics metrics;
    private final HttpHeaderParser multipartContentHeaderParser;
    private final HttpMultipartContentParser multipartContentParser;
    private final long multipartIdleSpinCount;
    private final MultipartParserState multipartParserState = new MultipartParserState();
    private final NanosecondClock nanosecondClock;
    private final NetworkFacade nf;
    private final CharSequenceObjHashMap<CharSequence> parsedCookies = new CharSequenceObjHashMap<>();
    private final boolean preAllocateBuffers;
    private final RejectProcessor rejectProcessor;
    private final HttpRequestValidator requestValidator = new HttpRequestValidator();
    private final HttpResponseSink responseSink;
    private final RetryAttemptAttributes retryAttemptAttributes = new RetryAttemptAttributes();
    private final RescheduleContext retryRescheduleContext = _ -> {
        LOG.info().$("Retry is requested after successful writer allocation. Retry will be re-scheduled [thread=").$(Thread.currentThread().threadId()).I$();
        throw RetryOperationException.INSTANCE;
    };
    private final AssociativeCache<RecordCursorFactory> selectCache;
    private final StringSink sessionIdSink = new StringSink();
    private final HttpSessionStore sessionStore;
    private long authenticationNanos = 0L;
    private boolean connectionCounted;
    private int currentHandlerId = HttpRequestProcessorSelector.REJECT_PROCESSOR_ID;
    private volatile HttpConnectionFiberTask fiberTask;
    private boolean forceDisconnectOnComplete;
    private NetworkSqlExecutionCircuitBreaker httpCircuitBreaker;
    private SqlExecutionContextImpl httpSqlExecutionContext;
    // true when the connection ends as soon as its socket has sent what the responses wrote to it
    private boolean isClosingAfterSend;
    // true when the current request asks to close the connection after its response
    private boolean isConnectionCloseRequested;
    private boolean isProtocolSwitched = false;  // WebSocket protocol switch flag
    // whether the last write registration also asked the dispatcher for input
    private boolean isReadingDuringWrite;
    // false until the first dispatcher turn starts, so code that receives on a context that no turn
    // has started receives once
    private boolean isRecvTurnStarted;
    // true when the authenticator has just verified the Authorization header of the request
    private boolean isRequestCredentialVerified;
    // true when the session of the request is to be opened, closed or extended once the request is authorized
    private boolean isRequestSessionPending;
    private int nCompletedRequests;
    private boolean pendingRetry = false;
    private String processorName;
    private int receivedBytes;
    private long recvBuffer;
    private int recvBufferReadSize;
    private int recvBufferSize;
    private long recvPos;
    // how long a dispatcher turn may receive from the connection before its worker yields to other
    // connections, see HttpServerConfiguration.getRecvTimeSliceMillis()
    private long recvTimeSliceMillis;
    private long recvTurnStartNanos;
    private QueryEngine requestQueryEngine;
    // the session sent with the request, null if there was none, or it expired or has been revoked
    private HttpSessionStore.SessionInfo requestSession;
    // the id of the session sent with the request, null if the request had no session cookie
    private CharSequence requestSessionId;
    private int resumeHandlerId = NO_RESUME_PROCESSOR;
    private SecurityContext securityContext;
    private long totalBytesSent;
    private long totalReceived;

    @TestOnly
    public HttpConnectionContext(
            HttpServerConfiguration configuration,
            SocketFactory socketFactory
    ) {
        this(
                configuration,
                socketFactory,
                HttpServer.NO_OP_CACHE,
                ActiveConnectionTracker.NO_TRACKING
        );
    }

    public HttpConnectionContext(
            HttpServerConfiguration configuration,
            SocketFactory socketFactory,
            AssociativeCache<RecordCursorFactory> selectCache,
            ActiveConnectionTracker activeConnectionTracker
    ) {
        super(
                socketFactory,
                configuration.getHttpContextConfiguration().getNetworkFacade(),
                LOG
        );
        // Both header parsers, the response sink and the receive buffer allocate natively, and the
        // cookie handler, the session store and the context configuration the try opens with are
        // extension points that can throw before any of that. super() has already taken the socket,
        // so the rollback scope starts here rather than at the first allocation: a throw anywhere
        // below leaves a half-built context that the pool never sees and nothing ever closes,
        // leaking everything taken so far. Locals mirror the owners because the catch cannot read a
        // blank final the failing statement never assigned.
        HttpHeaderParser parser = null;
        HttpHeaderParser multipartParser = null;
        HttpResponseSink sink = null;
        HttpAuthenticator auth = null;
        long recvBuf = 0;
        try {
            this.configuration = configuration;
            this.cookieHandler = configuration.getFactoryProvider().getHttpCookieHandler();
            this.sessionStore = configuration.getFactoryProvider().getHttpSessionStore();
            this.activeConnectionTracker = activeConnectionTracker;
            final HttpContextConfiguration contextConfiguration = configuration.getHttpContextConfiguration();
            this.nf = contextConfiguration.getNetworkFacade();
            this.csPool = new ObjectPool<>(DirectUtf8String.FACTORY, contextConfiguration.getConnectionStringPoolCapacity());
            this.headerParser = parser = configuration.getFactoryProvider().getHttpHeaderParserFactory().newParser(contextConfiguration.getRequestHeaderBufferSize(), csPool);
            this.multipartContentHeaderParser = multipartParser = new HttpHeaderParser(contextConfiguration.getMultipartHeaderBufferSize(), csPool);
            this.multipartContentParser = new HttpMultipartContentParser(multipartParser);
            this.responseSink = sink = new HttpResponseSink(configuration);
            this.recvBufferSize = configuration.getRecvBufferSize();
            this.preAllocateBuffers = configuration.preAllocateBuffers();
            if (preAllocateBuffers) {
                recvBuffer = recvBuf = Unsafe.malloc(recvBufferSize, MemoryTag.NATIVE_HTTP_CONN);
                this.responseSink.open(configuration.getSendBufferSize());
            }
            this.multipartIdleSpinCount = contextConfiguration.getMultipartIdleSpinCount();
            this.dumpNetworkTraffic = contextConfiguration.getDumpNetworkTraffic();
            // This is default behaviour until the security context is overridden with correct principal.
            this.securityContext = DenyAllSecurityContext.INSTANCE;
            this.metrics = contextConfiguration.getMetrics();
            this.authenticator = auth = contextConfiguration.getFactoryProvider().getHttpAuthenticatorFactory().getHttpAuthenticator();
            this.rejectProcessor = contextConfiguration.getFactoryProvider().getRejectProcessorFactory().getRejectProcessor(this);
            this.forceFragmentationReceiveChunkSize = contextConfiguration.getForceRecvFragmentationChunkSize();
            this.recvBufferReadSize = Math.min(forceFragmentationReceiveChunkSize, recvBufferSize);
            this.nanosecondClock = contextConfiguration.getNanosecondClock();
            this.recvTimeSliceMillis = configuration.getRecvTimeSliceMillis();
            this.selectCache = selectCache;
        } catch (Throwable th) {
            // Reverse order of acquisition. multipartContentParser only delegates close() to the
            // parser it wraps, so freeing that parser once covers both.
            Misc.free(auth, th);
            // The sink owns the send buffer that responseSink.open() took after the receive buffer,
            // and its close() releases both, so it goes before the receive buffer.
            Misc.free(sink, th);
            if (recvBuf != 0) {
                this.recvBuffer = Unsafe.free(recvBuf, recvBufferSize, MemoryTag.NATIVE_HTTP_CONN);
            }
            Misc.free(multipartParser, th);
            Misc.free(parser, th);
            // IOContext took the socket before this try was entered, so it is the one resource the
            // catch has to reach past its own acquisitions for. Only close() releases it, and the
            // half-built context never gets there. Both the socket factory and the authenticator
            // above come from FactoryProvider, an extension point whose implementations may own
            // native state even though the OSS defaults are lightweight.
            Misc.free(socket, th);
            throw th;
        }
    }

    public void abandonRetry() {
        pendingRetry = false;
        receivedBytes = 0;
    }

    /**
     * Starts the clock on the current receive task, which can run up to
     * {@link HttpServerConfiguration#getRecvTimeSliceMillis()} and then should
     * cooperatively yield back control.
     */
    public void beginRecvTurn() {
        isRecvTurnStarted = true;
        recvTurnStartNanos = nanosecondClock.getTicks();
    }

    @Override
    public boolean claimRetryClose(long taskIncarnation) {
        if (taskIncarnation == 0) {
            return true;
        }
        final HttpConnectionFiberTask task = fiberTask;
        if (task == null) {
            return false;
        }
        if (task.signalAxisA(taskIncarnation, FiberTask.SIGNAL_DISCONNECT)) {
            return false;
        }
        return task.tryCancelIdle(taskIncarnation);
    }

    // called when returning the context back to a pool (=connection closed)
    @Override
    public void clear() {
        if (fiberTask != null) {
            fiberTask.clearTaskWait();
        }
        LOG.debug().$("clear [fd=").$(getFd()).I$();
        decrementActiveConnections(getFd());
        super.clear();
        reset();
        if (this.pendingRetry) {
            LOG.error().$("reused context with retry pending").$();
        }
        this.pendingRetry = false;
        if (!preAllocateBuffers) {
            this.recvBuffer = Unsafe.free(recvBuffer, recvBufferSize, MemoryTag.NATIVE_HTTP_CONN);
            this.responseSink.close();
            this.headerParser.close();
            this.multipartContentHeaderParser.close();
        }
        this.forceDisconnectOnComplete = false;
        this.isClosingAfterSend = false;
        this.isConnectionCloseRequested = false;
        Throwable failure = null;
        try {
            this.localValueMap.disconnect();
        } catch (Throwable th) {
            failure = th;
        }
        // SECURITY: these unconditional resets are the safety net for the conditional skips in
        // reset(), which preserve securityContext and the circuit breaker while isProtocolSwitched
        // is true. securityContext MUST be reset here to prevent security context leaks between
        // pooled connections. Do not make these conditional.
        this.isProtocolSwitched = false;
        this.isReadingDuringWrite = false;
        this.securityContext = DenyAllSecurityContext.INSTANCE;
        this.resumeHandlerId = NO_RESUME_PROCESSOR;
        failure = Misc.clearBestEffort(failure, httpCircuitBreaker);
        if (failure != null) {
            // A failed clear does not return this connection to the pool.
            Misc.free(this, failure);
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    @Override
    public void close() {
        if (fiberTask != null) {
            fiberTask.clearTaskWait();
        }
        final long fd = getFd();
        LOG.debug().$("close [fd=").$(fd).I$();
        decrementActiveConnections(fd);
        super.close();
        if (this.pendingRetry) {
            this.pendingRetry = false;
            LOG.info().$("closed context with retry pending [fd=").$(getFd()).I$();
        }
        this.nCompletedRequests = 0;
        this.totalBytesSent = 0;
        this.csPool.clear();
        Throwable failure = Misc.freeBestEffort(null, multipartContentParser);
        failure = Misc.freeBestEffort(failure, multipartContentHeaderParser);
        failure = Misc.freeBestEffort(failure, headerParser);
        failure = Misc.freeBestEffort(failure, localValueMap);
        failure = Misc.freeBestEffort(failure, httpCircuitBreaker);
        this.httpCircuitBreaker = null;
        failure = Misc.freeBestEffort(failure, httpSqlExecutionContext);
        this.httpSqlExecutionContext = null;
        this.recvBuffer = Unsafe.free(recvBuffer, recvBufferSize, MemoryTag.NATIVE_HTTP_CONN);
        failure = Misc.freeBestEffort(failure, responseSink);
        this.receivedBytes = 0;
        this.securityContext = DenyAllSecurityContext.INSTANCE;
        this.sessionIdSink.clear();
        failure = Misc.freeBestEffort(failure, authenticator);
        LOG.debug().$("closed [fd=").$(fd).I$();
        CairoException.rethrowCleanupFailure(failure);
    }

    public void drainRecvBuffer() {
        try {
            while (socket.recv(recvBuffer, recvBufferSize) > 0) {
                // discard
            }
        } catch (Throwable ignored) {
        }
    }

    @Override
    public void fail(HttpRequestProcessorSelector selector, HttpException e) throws PeerIsSlowToReadException, ServerDisconnectException {
        LOG.info().$("failed to retry query [fd=").$(getFd()).I$();
        HttpRequestProcessor processor = getHttpRequestProcessor(selector);
        failProcessor(processor, e, DISCONNECT_REASON_RETRY_FAILED);
    }

    @Override
    public RetryAttemptAttributes getAttemptDetails() {
        return retryAttemptAttributes;
    }

    @TestOnly
    public long getAsciiJsonWordCount() {
        return responseSink.getAsciiJsonWordCount();
    }

    public long getAuthenticationNanos() {
        return authenticationNanos;
    }

    public HttpChunkedResponse getChunkedResponse() {
        return responseSink.getChunkedResponse();
    }

    public NetworkSqlExecutionCircuitBreaker getCircuitBreaker() {
        return httpCircuitBreaker;
    }

    public HttpCookieHandler getCookieHandler() {
        return cookieHandler;
    }

    /**
     * Lazily creates the per-connection fiber task. The task follows this context's
     * pooled lifecycle: recycled together, reopened by the dispatch job when a new
     * connection incarnation finds its gate terminal.
     */
    public HttpConnectionFiberTask getFiberTask(
            IODispatcher<HttpConnectionContext> dispatcher,
            HttpServer.HttpRequestProcessorSelectorPool selectorPool,
            WaitProcessor rescheduleContext
    ) {
        if (fiberTask == null) {
            fiberTask = new HttpConnectionFiberTask(this, dispatcher, selectorPool, rescheduleContext);
        }
        return fiberTask;
    }

    public void checkQueryHostAvailable(CairoEngine engine) {
        if (fiberTask != null) {
            fiberTask.checkQueryHostForInline(engine);
        }
    }

    public boolean isOnQueryHost(CairoEngine engine) {
        return fiberTask == null || fiberTask.isOnQueryHostRuntime(engine);
    }

    public boolean deferQuery(CairoEngine engine) {
        return fiberTask != null && fiberTask.deferQueryWrite(engine, false);
    }

    public boolean deferQueryOrRead(CairoEngine engine) {
        return fiberTask != null && fiberTask.deferQueryWrite(engine, true);
    }

    public boolean returnToHomeWrite() {
        return fiberTask != null && fiberTask.returnToHomeWrite();
    }

    /**
     * Whether the dispatcher watches this connection for input while it waits to write, so that a resumed send may
     * find input to read. A send resumed after a plain write registration leaves the input to the next read.
     */
    public boolean isReadingDuringWrite() {
        return isReadingDuringWrite;
    }

    public boolean isQueryAdmissionPending() {
        return fiberTask != null && fiberTask.isQueryAdmissionPending();
    }

    public void cancelDeferredQuery() {
        if (fiberTask != null) {
            fiberTask.cancelDeferredQuery();
        }
    }

    public long getLastRequestBytesSent() {
        return responseSink.getTotalBytesSent();
    }

    @Override
    public LocalValueMap getMap() {
        return localValueMap;
    }

    public Metrics getMetrics() {
        return metrics;
    }

    public int getNCompletedRequests() {
        return nCompletedRequests;
    }

    public NetworkSqlExecutionCircuitBreaker getOrCreateCircuitBreaker(CairoEngine engine) {
        if (httpCircuitBreaker == null) {
            httpCircuitBreaker = new NetworkSqlExecutionCircuitBreaker(
                    engine,
                    engine.getConfiguration().getCircuitBreakerConfiguration()
            );
        }
        if (SuspensionScope.isFiberMode()) {
            SuspensionScope.enterTimerShards(engine.getTimerShards());
            SuspensionScope.enterCancellationSource(httpCircuitBreaker);
        }
        return httpCircuitBreaker;
    }

    public SqlExecutionContextImpl getOrCreateSqlExecutionContext(CairoEngine engine, int workerCount) {
        if (httpSqlExecutionContext == null) {
            httpSqlExecutionContext = new SqlExecutionContextImpl(engine, workerCount);
        }
        return httpSqlExecutionContext;
    }

    public CharSequenceObjHashMap<CharSequence> getParsedCookiesMap() {
        return parsedCookies;
    }

    int getWriteInterest(HttpRequestProcessorSelector selector) {
        isReadingDuringWrite = isProtocolSwitched && resumeHandlerId != NO_RESUME_PROCESSOR
                && resolveResumeProcessor(selector).readsControlDuringWrite(this);
        return isReadingDuringWrite ? IOOperation.WRITE_WITH_READ : IOOperation.WRITE;
    }

    public HttpRawSocket getRawResponseSocket() {
        return responseSink.getRawSocket();
    }

    /**
     * Returns the receive buffer address for protocol-switched connections.
     */
    public long getRecvBuffer() {
        return recvBuffer;
    }

    /**
     * Returns the receive buffer size for protocol-switched connections.
     */
    public int getRecvBufferSize() {
        return recvBufferSize;
    }

    @SuppressWarnings("unused")
    public RejectProcessor getRejectProcessor() {
        return rejectProcessor;
    }

    public HttpRequestHeader getRequestHeader() {
        return headerParser;
    }

    public QueryEngine getRequestQueryEngine(CairoEngine engine) throws SqlException {
        if (requestQueryEngine == null) {
            final DirectUtf8Sequence name = getRequestHeader().getUrlParam(HttpConstants.URL_PARAM_QUERY_ENGINE);
            final boolean isExplicit = name != null && name.size() > 0;
            final QueryEngine parsed = isExplicit
                    ? QueryEngine.of(name.asAsciiCharSequence())
                    : engine.getConfiguration().resolveSqlQueryEngine(engine.getConfiguration().getSqlQueryEngine());
            if (parsed == null) {
                throw SqlException.$(0, "invalid query_engine, expected legacy or batch");
            }
            if (isExplicit && parsed == QueryEngine.BATCH && engine.getConfiguration().isSqlLegacyPlannerEnabled()) {
                throw SqlException.$(0, "query_engine=batch is not supported while cairo.sql.legacy.planner.enabled=true");
            }
            requestQueryEngine = parsed;
        }
        return requestQueryEngine;
    }

    public HttpResponseHeader getResponseHeader() {
        return responseSink.getHeader();
    }

    public SecurityContext getSecurityContext() {
        return securityContext;
    }

    public AssociativeCache<RecordCursorFactory> getSelectCache() {
        return selectCache;
    }

    /**
     * Returns the select cache key of the SQL text and the variables the client declared outside it, see
     * {@link SelectCacheKey#key(CharSequence, CharSequence)}.
     */
    public CharSequence getSelectCacheKey(SelectCacheKey key, CharSequence sqlText, CharSequence variables) {
        if (getSelectCache() == HttpServer.NO_OP_CACHE) {
            // The disabled cache ignores the key but still closes the factory on put().
            return sqlText;
        }
        return key.key(sqlText, variables);
    }

    /**
     * Returns the select cache key a statement's factory goes back to the cache under: the key the lookup of the
     * statement built, see {@link SelectCacheKey#builtKey()}, else the key of the SQL text and the variables, see
     * {@link #getSelectCacheKey}.
     */
    public CharSequence getSelectCacheReturnKey(SelectCacheKey key, CharSequence sqlText, CharSequence variables) {
        final CharSequence builtKey = key.builtKey();
        return builtKey != null ? builtKey : getSelectCacheKey(key, sqlText, variables);
    }

    public @NotNull StringSink getSessionIdSink() {
        return sessionIdSink;
    }

    /**
     * Returns the underlying socket for direct I/O after protocol switch (e.g., WebSocket).
     */
    public Socket getSocket() {
        return socket;
    }

    public SqlExecutionContextImpl getSqlExecutionContext() {
        return httpSqlExecutionContext;
    }

    public long getTotalBytesSent() {
        return totalBytesSent;
    }

    public long getTotalReceived() {
        return totalReceived;
    }

    public boolean handleClientOperation(int operation, HttpRequestProcessorSelector selector, RescheduleContext rescheduleContext)
            throws HeartBeatException, PeerIsSlowToReadException, ServerDisconnectException, PeerIsSlowToWriteException {
        beginRecvTurn();
        boolean keepGoing = switch (operation) {
            case IOOperation.READ -> handleClientRecv(selector, rescheduleContext);
            case IOOperation.WRITE, IOOperation.WRITE_WITH_READ -> handleClientSend(selector, rescheduleContext);
            case IOOperation.HEARTBEAT -> throw registerDispatcherHeartBeat();
            default -> throw registerDispatcherDisconnect(DISCONNECT_REASON_UNKNOWN_OPERATION);
        };

        if (keepGoing) {
            serveNextRequests(selector, rescheduleContext);
        }
        return keepGoing;
    }

    /**
     * Keeps returning true while the current receive task's time window is still open.
     * Once this returns false, the receive loop must finish any unfinished work on the data
     * it has already received and yield back.
     */
    public boolean hasRecvTurnTimeLeft() {
        if (!isRecvTurnStarted) {
            return false;
        }
        final long elapsedNanos = nanosecondClock.getTicks() - recvTurnStartNanos;
        // The clock is the wall clock, which can step back. Negative elapsed time ends the turn, so
        // that a busy connection does not keep its worker until the clock catches up. The whole
        // elapsed millis are below the slice exactly when the elapsed nanos are below the slice in
        // nanos, and the slice never has to be scaled up, so no value can overflow.
        return elapsedNanos >= 0 && elapsedNanos / Nanos.MILLI_NANOS < recvTimeSliceMillis;
    }

    @Override
    public boolean invalid() {
        return pendingRetry || receivedBytes > 0 || this.socket == null;
    }

    @Override
    public boolean isRetryCurrent(long taskIncarnation) {
        if (taskIncarnation == 0) {
            return true;
        }
        final HttpConnectionFiberTask task = fiberTask;
        return task != null && task.isActive(taskIncarnation);
    }

    // called between requests on the same connections
    public void reset() {
        LOG.debug().$("reset [fd=").$(getFd()).$(']').$();
        this.totalBytesSent += responseSink.getTotalBytesSent();
        this.responseSink.clear();
        this.nCompletedRequests++;
        // Preserve resumeHandlerId for protocol-switched connections (e.g., WebSocket)
        if (!isProtocolSwitched) {
            this.resumeHandlerId = NO_RESUME_PROCESSOR;
        }
        this.headerParser.clear();
        this.requestQueryEngine = null;
        this.multipartContentParser.clear();
        this.multipartContentHeaderParser.clear();
        this.csPool.clear();
        this.localValueMap.clear();
        // The variables of the request that ended. Clearing the processors' state above closes
        // its cursors, whose log lines still show them.
        if (httpSqlExecutionContext != null) {
            httpSqlExecutionContext.setRequestVariables(null);
        }
        // Preserve the breaker for protocol-switched connections (e.g., WebSocket); a parked
        // credit-suspended egress stream still needs it. clear() resets it on pool return.
        if (httpCircuitBreaker != null && !isProtocolSwitched) {
            httpCircuitBreaker.clear();
        }
        this.multipartParserState.multipartRetry = false;
        this.retryAttemptAttributes.waitStartTimestamp = 0;
        this.retryAttemptAttributes.lastRunTimestamp = 0;
        this.retryAttemptAttributes.attempt = 0;
        this.receivedBytes = 0;
        this.authenticationNanos = 0L;
        // Preserve securityContext for protocol-switched connections (e.g., WebSocket).
        // The security context was configured during the initial HTTP request and should
        // persist for the lifetime of the WebSocket connection.
        //
        // SECURITY: this conditional skip is safe ONLY because clear() unconditionally
        // resets both isProtocolSwitched and securityContext when the context returns to
        // the pool. The pool (WeakObjectPoolBase.push) always calls clear() before reuse.
        // Do not add code paths that return a context to the pool without calling clear().
        if (!isProtocolSwitched) {
            this.securityContext = DenyAllSecurityContext.INSTANCE;
        }
        this.sessionIdSink.clear();
        clearRequestSession();
        this.authenticator.clear();
        this.totalReceived = 0;
        this.chunkedContentParser.clear();
        this.recvPos = recvBuffer;
        this.rejectProcessor.clear();
    }

    public void resumeResponseSend() throws PeerIsSlowToReadException, PeerDisconnectedException {
        responseSink.resumeSend();
    }

    public void scheduleRetry(HttpRequestProcessor processor, RescheduleContext rescheduleContext) throws PeerIsSlowToReadException, ServerDisconnectException {
        try {
            pendingRetry = true;
            rescheduleContext.reschedule(this);
        } catch (RetryFailedOperationException e) {
            failProcessor(processor, e, DISCONNECT_REASON_RETRY_FAILED);
        }
    }

    @TestOnly
    public void setFiberTaskForTesting(HttpConnectionFiberTask fiberTask) {
        if (this.fiberTask != null && this.fiberTask != fiberTask) {
            throw new IllegalStateException("HTTP context already has a fiber task");
        }
        this.fiberTask = fiberTask;
    }

    public HttpResponseSink.SimpleResponseImpl simpleResponse() {
        return responseSink.simpleResponse();
    }

    /**
     * Switches the connection to a different protocol (e.g., WebSocket).
     * After calling this, normal HTTP parsing is bypassed and the processor
     * handles raw socket I/O directly. The processor is resolved via
     * {@code currentHandlerId} which was set during request routing.
     */
    public void switchProtocol() {
        this.isProtocolSwitched = true;
        this.resumeHandlerId = currentHandlerId;
        // the upgrade answers the request, and the close option of HTTP does not carry over to
        // the protocol the connection switches to
        this.isConnectionCloseRequested = false;
    }

    @Override
    public boolean tryRerun(HttpRequestProcessorSelector selector, RescheduleContext rescheduleContext) throws PeerIsSlowToReadException, PeerIsSlowToWriteException, ServerDisconnectException {
        beginRecvTurn();
        if (pendingRetry) {
            pendingRetry = false;
            HttpRequestProcessor processor = getHttpRequestProcessor(selector);
            try {
                LOG.info().$("retrying query [fd=").$(getFd()).I$();
                processor.onRequestRetry(this);
                if (multipartParserState.multipartRetry) {
                    if (continueConsumeMultipart(
                            socket,
                            multipartParserState.start,
                            multipartParserState.buf,
                            multipartParserState.bufRemaining,
                            (HttpMultipartContentProcessor) processor,
                            retryRescheduleContext
                    )) {
                        LOG.info().$("success retried multipart import [fd=").$(getFd()).I$();
                        busyRcvLoop(selector, rescheduleContext);
                    } else {
                        LOG.info().$("retry success but import not finished [fd=").$(getFd()).I$();
                    }
                } else {
                    busyRcvLoop(selector, rescheduleContext);
                }
            } catch (RetryOperationException e2) {
                pendingRetry = true;
                return false;
            } catch (PeerDisconnectedException ignore) {
                throw registerDispatcherDisconnect(DISCONNECT_REASON_PEER_DISCONNECT_AT_RERUN);
            } catch (PeerIsSlowToReadException e2) {
                // a connection that waits only for its socket to send the rest of the responses before
                // it closes has no request to park
                if (!isClosingAfterSend) {
                    LOG.info().$("peer is slow on running the rerun [fd=").$(getFd())
                            .$(", thread=").$(Thread.currentThread().threadId()).I$();
                    processor.parkRequest(this, fiberTask != null && fiberTask.hasTaskWait());
                    resumeHandlerId = (processor instanceof RejectProcessor)
                            ? HttpRequestProcessorSelector.REJECT_PROCESSOR_ID : currentHandlerId;
                }
                throw registerDispatcherWrite();
            } catch (ServerDisconnectException e) {
                LOG.info().$("kicked out [fd=").$(getFd()).I$();
                throw registerDispatcherDisconnect(DISCONNECT_REASON_KICKED_OUT_AT_RERUN);
            }
        }
        return true;
    }

    boolean hasPendingRetry() {
        return pendingRetry;
    }

    private boolean authenticateQwpBrowser(HttpRequestProcessor processor) {
        // Authentication precedes the QWP upgrade processor's Origin check.
        // Never let a cookie, a same-origin check, or an ordinary Authorization
        // header make the subprotocol credential usable on an unlisted origin.
        // The routed processor, not the URL, decides where the credential is
        // accepted, so the gate follows whatever paths the QWP handlers bind to.
        // The processor accepts the credential only from a listed Origin (being
        // same-origin is not enough, unlike in the handshake), and only for an
        // offer it answers with a subprotocol in its 101 response.
        if (headerParser.getHeader(HEADER_AUTHORIZATION) != null) {
            return failQwpBrowserAuthentication(QWP_CREDENTIAL_WITH_AUTHORIZATION_HEADER);
        }
        if (!headerParser.isGetRequest()
                || !QwpIngressHttpProcessor.isWebSocketUpgrade(headerParser.getHeader(QwpIngressHttpProcessor.HEADER_UPGRADE))
                || !processor.isBrowserCredentialAccepted(this)) {
            return failQwpBrowserAuthentication(QWP_CREDENTIAL_NOT_ACCEPTED);
        }

        final DirectUtf8Sequence protocols = headerParser.getHeader(QwpIngressHttpProcessor.HEADER_SEC_WEBSOCKET_PROTOCOL);
        try (DirectUtf8Sink authorization = new DirectUtf8Sink(64)) {
            try {
                if (!QwpBrowserAuthorization.decode(protocols, authorization)) {
                    return failQwpBrowserAuthentication(QWP_CREDENTIAL_MALFORMED);
                }
                headerParser.setAuthorizationOverride(authorization);
                if (authenticator.authenticate(headerParser)) {
                    return true;
                }
            } finally {
                headerParser.setAuthorizationOverride(null);
                if (authorization.size() > 0) {
                    Vect.memset(authorization.ptr(), authorization.size(), 0);
                }
            }
        }
        return failQwpBrowserAuthentication(QWP_CREDENTIAL_NOT_AUTHENTICATED);
    }

    private void busyRcvLoop(HttpRequestProcessorSelector selector, RescheduleContext rescheduleContext)
            throws PeerIsSlowToReadException, ServerDisconnectException, PeerIsSlowToWriteException {
        reset();
        serveNextRequests(selector, rescheduleContext);
    }

    private HttpRequestProcessor checkConnectionLimit(HttpRequestProcessor processor) {
        processorName = processor.getName();
        final int connectionLimit = activeConnectionTracker.getLimit(processorName);
        final long numOfConnections = activeConnectionTracker.inc(processorName);
        connectionCounted = true;

        if (connectionLimit != ActiveConnectionTracker.UNLIMITED) {
            assert processorName != null;
            if (numOfConnections > connectionLimit) {
                rejectProcessor.getMessageSink()
                        .put("exceeded connection limit [name=").put(processorName)
                        .put(", numOfConnections=").put(numOfConnections)
                        .put(", connectionLimit=").put(connectionLimit)
                        .put(", fd=").put(getFd())
                        .put(']');
                decrementActiveConnections(getFd());
                forceDisconnectOnComplete = true;
                return rejectProcessor.withShutdownWrite().reject(HTTP_TOO_MANY_REQUESTS);
            }
            if (processor.reservedOneAdminConnection() && numOfConnections == connectionLimit && !securityContext.isSystemAdmin()) {
                rejectProcessor.getMessageSink()
                        .put("non-admin user reached connection limit [name=").put(processorName)
                        .put(", numOfConnections=").put(numOfConnections)
                        .put(", connectionLimit=").put(connectionLimit)
                        .put(", fd=").put(getFd())
                        .put(']');
                decrementActiveConnections(getFd());
                forceDisconnectOnComplete = true;
                return rejectProcessor.withShutdownWrite().reject(HTTP_TOO_MANY_REQUESTS);
            }
            LOG.debug().$("counted connection [name=").$(processorName)
                    .$(", numOfConnections=").$(numOfConnections)
                    .$(", connectionLimit=").$(connectionLimit)
                    .$(", fd=").$(getFd())
                    .I$();
        }
        return processor;
    }

    // A web page can make the browser of its visitor send requests to any QuestDB
    // the browser reaches, such as one on localhost that runs without
    // authentication. The browser names the site that sent the request in
    // Sec-Fetch-Site, which it sends to https and localhost URLs, and in Origin,
    // which it sends with cross-origin fetches and with any method other than GET
    // and HEAD. Non-browser clients send neither header.
    private HttpRequestProcessor checkCrossSiteRequest(HttpRequestProcessor processor) {
        if (processor == rejectProcessor || processor.isCrossSiteRequestAccepted()) {
            return processor;
        }
        final DirectUtf8Sequence origin = headerParser.getHeader(HEADER_ORIGIN);
        final DirectUtf8Sequence secFetchSite = headerParser.getHeader(HEADER_SEC_FETCH_SITE);
        if (secFetchSite != null) {
            // Sec-Fetch-Site decides over Origin: behind a TLS-terminating proxy the
            // browser reports same-origin, while its https Origin does not match the
            // plaintext connection. Another site gets in only with a listed Origin,
            // which the browser sends with every cross-origin fetch.
            if (Utf8s.equalsAscii(SEC_FETCH_SITE_SAME_ORIGIN, secFetchSite)
                    || Utf8s.equalsAscii(SEC_FETCH_SITE_NONE, secFetchSite)
                    || configuration.getBrowserAllowedOrigins().isAllowed(origin)) {
                return processor;
            }
            // A link or an embedded resource on another site sends no Origin, and a file:
            // page or a sandboxed frame sends null, so no entry of http.browser.allowed.origins
            // can admit either. The message says so, rather than send the operator to list
            // an origin.
            final String reason;
            if (origin == null) {
                reason = CROSS_SITE_REQUEST_WITHOUT_ORIGIN_REJECTED;
            } else if (BrowserAllowedOrigins.hasHttpScheme(origin)) {
                reason = CROSS_SITE_REQUEST_REJECTED;
            } else {
                reason = CROSS_SITE_REQUEST_FROM_NON_HTTP_ORIGIN_REJECTED;
            }
            return rejectProcessor.reject(HTTP_FORBIDDEN, reason);
        }
        // A cross-origin request carries an Origin. Behind a TLS-terminating proxy the
        // connection is plaintext while the page has an https origin, which a browser
        // that sends no Sec-Fetch-Site, or a proxy that drops it, leaves to compare.
        final boolean isTlsSessionStarted = socket.isTlsSessionStarted();
        final boolean isBrowserTlsTerminationEnabled = configuration.isBrowserTlsTerminationEnabled();
        final boolean isSecureConnection = isTlsSessionStarted || isBrowserTlsTerminationEnabled;
        if (QwpIngressHttpProcessor.isCrossOrigin(headerParser, isSecureConnection)
                && !configuration.getBrowserAllowedOrigins().isAllowed(origin)) {
            final DirectUtf8Sequence host = headerParser.getHeader(HEADER_HOST);
            final String reason;
            if (!BrowserAllowedOrigins.hasHttpScheme(origin)) {
                reason = CROSS_ORIGIN_REQUEST_FROM_NON_HTTP_ORIGIN_REJECTED;
            } else if (!isSecureConnection && QwpIngressHttpProcessor.isSameOrigin(origin, host, true)) {
                // the page came through a TLS-terminating proxy that the server has not been told about
                reason = CROSS_ORIGIN_REQUEST_FROM_HTTPS_ORIGIN_OF_HOST_REJECTED;
            } else if (isBrowserTlsTerminationEnabled && !isTlsSessionStarted && QwpIngressHttpProcessor.isSameOrigin(origin, host, false)) {
                // the page came over plain HTTP, past the TLS-terminating proxy that the server has been told about
                reason = CROSS_ORIGIN_REQUEST_FROM_HTTP_ORIGIN_OF_HOST_REJECTED;
            } else {
                reason = CROSS_ORIGIN_REQUEST_REJECTED;
            }
            return rejectProcessor.reject(HTTP_FORBIDDEN, reason);
        }
        return processor;
    }

    // DNS rebinding: a web page whose host name its owner re-points at this
    // server's address afterwards reads the server's responses as same-origin
    // ones, so neither Sec-Fetch-Site nor Origin gives it away, but its requests
    // carry that host name in Host. Authentication stops it, because the browser
    // sends no credential of this server to another host name. Without
    // authentication, the server serves only the host names an attacker cannot
    // point at it in public DNS, and the ones listed in http.allowed.hosts.
    private HttpRequestProcessor checkHostName(HttpRequestProcessor processor) {
        if (processor == rejectProcessor || authenticator.isCredentialRequired()) {
            return processor;
        }
        final DirectUtf8Sequence host = headerParser.getHeader(HEADER_HOST);
        if (configuration.getAllowedHosts().isAllowed(host)) {
            return processor;
        }
        LOG.info().$("host name rejected [fd=").$(getFd()).$(", host=").$safe(host).I$();
        return rejectProcessor.reject(HTTP_FORBIDDEN, HOST_NAME_REJECTED);
    }

    private void clearRequestSession() {
        isRequestSessionPending = false;
        requestSession = null;
        requestSessionId = null;
        isRequestCredentialVerified = false;
        credentialFingerprint.clear();
    }

    private void completeRequest(
            HttpRequestProcessor processor,
            RescheduleContext rescheduleContext
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException {
        LOG.debug().$("complete [fd=").$(getFd()).I$();
        try {
            processor.onRequestComplete(this);
            reset();
        } catch (RetryOperationException e) {
            pendingRetry = true;
            scheduleRetry(processor, rescheduleContext);
        }
    }

    private boolean configureSecurityContext(
            HttpRequestProcessor processor,
            boolean isQwpCredentialOffered,
            boolean isQwpCrossOriginUpgrade
    ) {
        if (securityContext == DenyAllSecurityContext.INSTANCE) {
            final Clock clock = configuration.getHttpContextConfiguration().getNanosecondClock();
            final long authenticationStart = clock.getTicks();

            final PrincipalContext principalContext;
            if (isQwpCredentialOffered) {
                // Credential-bearing browser upgrades never fall back to a cookie
                // (including on failure), create a session, or rotate one.
                if (!authenticateQwpBrowser(processor)) {
                    return false;
                }
                principalContext = authenticator;
            } else if (isQwpCrossOriginUpgrade) {
                // A browser attaches the session cookie and cached Basic credentials
                // to a WebSocket opened by a same-site page on another origin, so a
                // cross-origin upgrade must use the credential subprotocol. Without
                // one, only an authenticator that needs no Authorization header
                // (authentication disabled) admits it. No session is read, created,
                // rotated or destroyed.
                if (headerParser.getHeader(HEADER_AUTHORIZATION) != null || !authenticator.authenticate(headerParser)) {
                    return failQwpBrowserAuthentication(QWP_CROSS_ORIGIN_WITHOUT_CREDENTIAL);
                }
                principalContext = authenticator;
            } else {
                final CharSequence sessionId = cookieHandler.processSessionCookie(this);
                final HttpSessionStore.SessionInfo sessionInfo = sessionId != null ? sessionStore.verifySessionId(sessionId, this) : null;
                final DirectUtf8Sequence authorization = headerParser.getHeader(HEADER_AUTHORIZATION);
                final byte[] fingerprint = sessionInfo != null ? getCredentialFingerprint(authorization) : null;
                boolean isAuthorizationVerified = false;
                if (sessionInfo != null && fingerprint != null && sessionStore.isCredentialVerified(sessionInfo, fingerprint)) {
                    // the session has verified this very credential recently, it does not need verifying again
                    // until the revalidation interval passes; the session vouches only for a credential of its
                    // own auth type, see updateSession(), so the request gets the auth type the credential has
                    principalContext = sessionInfo;
                } else if (authenticator.authenticate(headerParser)) {
                    principalContext = authenticator;
                    isAuthorizationVerified = authorization != null;
                } else if (authorization == null && sessionInfo != null) {
                    principalContext = sessionInfo;
                } else {
                    if (sessionInfo != null) {
                        // The credential sent along with the session cookie has been rejected. Falling back
                        // to the session would serve the request as if the credential was still valid, and
                        // the client would never learn that it has been revoked. The session cannot outlive
                        // the credential, it is closed.
                        sessionStore.destroySession(sessionId, this);
                    }
                    // authenticationNanos stays 0, when it fails this value is irrelevant
                    return false;
                }
                if (configuration.getHttpContextConfiguration().areCookiesEnabled()) {
                    // The session is opened, extended or rotated only after the request has been authorized,
                    // see updateSession(). A refused request must not keep the session alive, but it still
                    // closes the session if it asks for that, see handleClientRecv().
                    isRequestSessionPending = true;
                    requestSessionId = sessionId;
                    requestSession = sessionInfo;
                    isRequestCredentialVerified = isAuthorizationVerified;
                }
            }

            // auth successful, create security context from auth info
            final SecurityContextFactory scf = configuration.getFactoryProvider().getSecurityContextFactory();
            securityContext = scf.getInstance(principalContext, SecurityContextFactory.HTTP);
            authenticationNanos = clock.getTicks() - authenticationStart;
        }
        return true;
    }

    private boolean consumeChunked(
            HttpPostPutProcessor processor,
            long headerEnd,
            long read,
            boolean newRequest
    ) throws PeerIsSlowToReadException, ServerDisconnectException, PeerDisconnectedException, PeerIsSlowToWriteException {
        if (!newRequest) {
            processor.resumeRecv(this);
        }

        while (true) {
            long lo, hi;
            int bufferLenLeft = (int) (recvBuffer + recvBufferSize - recvPos);
            if (newRequest) {
                processor.onHeadersReady(this);
                totalReceived -= headerEnd - recvBuffer;
                lo = headerEnd;
                hi = recvBuffer + read;
                newRequest = false;
            } else {
                read = socket.recv(recvPos, Math.min(forceFragmentationReceiveChunkSize, bufferLenLeft));
                lo = recvBuffer;
                hi = recvPos + read;
            }

            if (read > 0) {
                lo = chunkedContentParser.handleRecv(lo, hi, processor);
                if (lo == Long.MAX_VALUE) {
                    // done, serveNextRequests() decides whether the connection serves another request
                    processor.onRequestComplete(this);
                    reset();
                    return true;
                } else if (lo == Long.MIN_VALUE) {
                    // protocol violation
                    LOG.error().$("cannot parse chunk length, chunked protocol violation, disconnecting [fd=").$(getFd()).I$();
                    return disconnectHttp(processor, DISCONNECT_REASON_KICKED_OUT_AT_EXTRA_BYTES);
                } else if (lo != hi) {
                    lo = -lo;
                    assert lo >= recvBuffer && lo <= hi && lo < recvBuffer + recvBufferSize;
                    if (lo != recvBuffer) {
                        // Compact recv buffer
                        Vect.memmove(recvBuffer, lo, hi - lo);
                    }
                    recvPos = recvBuffer + (hi - lo);
                } else {
                    recvPos = recvBuffer;
                }
            }

            if (read < 0) {
                // client disconnected
                return disconnectHttp(processor, DISCONNECT_REASON_KICKED_OUT_AT_RECV);
            }
            if (read == 0 || read == forceFragmentationReceiveChunkSize || !hasRecvTurnTimeLeft()) {
                // no more data or we reached a receive cap
                throw registerDispatcherRead();
            }
        }
    }

    private boolean consumeContent(
            long contentLength,
            Socket socket,
            HttpPostPutProcessor processor,
            long headerEnd,
            int read,
            boolean newRequest
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException, PeerIsSlowToWriteException {
        if (!newRequest) {
            processor.resumeRecv(this);
        }

        while (true) {
            long lo;
            if (newRequest) {
                processor.onHeadersReady(this);
                totalReceived -= headerEnd - recvBuffer;
                lo = headerEnd;
                newRequest = false;
            } else {
                read = socket.recv(recvBuffer, recvBufferReadSize);
                lo = recvBuffer;
            }

            if (read > 0) {
                if (totalReceived + read > contentLength) {
                    // HTTP protocol violation
                    // client sent more data than it promised in Content-Length header
                    // we will disconnect client and roll back
                    return disconnectHttp(processor, DISCONNECT_REASON_KICKED_OUT_AT_EXTRA_BYTES);
                }

                processor.onChunk(lo, recvBuffer + read);
                totalReceived += read;

                if (totalReceived == contentLength) {
                    // we have received all content, commit
                    // check that client has not disconnected
                    read = socket.recv(recvBuffer, recvBufferSize);
                    if (read < 0) {
                        // client disconnected, don't commit, rollback instead
                        return disconnectHttp(processor, DISCONNECT_REASON_KICKED_OUT_AT_RECV);
                    } else if (read > 0) {
                        // HTTP protocol violation
                        // client sent more data than it promised in Content-Length header
                        // we will disconnect client and roll back
                        return disconnectHttp(processor, DISCONNECT_REASON_KICKED_OUT_AT_EXTRA_BYTES);
                    }

                    // serveNextRequests() decides whether the connection serves another request
                    processor.onRequestComplete(this);
                    reset();
                    return true;
                }
            }

            if (read < 0) {
                // client disconnected
                return disconnectHttp(processor, DISCONNECT_REASON_KICKED_OUT_AT_RECV);
            }
            if (read == 0 || read == forceFragmentationReceiveChunkSize || !hasRecvTurnTimeLeft()) {
                // no more data or we reached a receive cap
                throw registerDispatcherRead();
            }
        }
    }

    private boolean consumeMultipart(
            Socket socket,
            HttpMultipartContentProcessor processor,
            long headerEnd,
            int read,
            boolean newRequest,
            RescheduleContext rescheduleContext
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException, PeerIsSlowToWriteException {
        if (newRequest) {
            if (!headerParser.hasBoundary()) {
                LOG.error().$("Bad request. Form data in multipart POST expected.").$(". Disconnecting [fd=").$(getFd()).I$();
                throw registerDispatcherDisconnect(DISCONNECT_REASON_PROTOCOL_VIOLATION);
            }
            processor.onHeadersReady(this);
            multipartContentParser.of(headerParser.getBoundary());
        }

        processor.resumeRecv(this);

        final long bufferEnd = recvBuffer + read;

        LOG.debug().$("multipart").$();

        // read socket into buffer until there is nothing to read
        long start;
        long buf;
        int bufRemaining;

        if (headerEnd < bufferEnd) {
            start = headerEnd;
            buf = bufferEnd;
            bufRemaining = (int) (recvBufferSize - (bufferEnd - recvBuffer));
        } else {
            start = recvBuffer;
            buf = start + receivedBytes;
            bufRemaining = recvBufferSize - receivedBytes;
            receivedBytes = 0;
        }

        return continueConsumeMultipart(socket, start, buf, bufRemaining, processor, rescheduleContext);
    }

    private boolean continueConsumeMultipart(
            Socket socket,
            long start,
            long buf,
            int bufRemaining,
            HttpMultipartContentProcessor processor,
            RescheduleContext rescheduleContext
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException, PeerIsSlowToWriteException {
        boolean keepGoing = false;

        if (buf > start) {
            try {
                if (parseMultipartResult(start, buf, bufRemaining, processor, rescheduleContext)) {
                    return true;
                }

                buf = start = recvBuffer;
                bufRemaining = recvBufferSize;
            } catch (TooFewBytesReceivedException e) {
                start = multipartContentParser.getResumePtr();
            }
        }

        long spinsRemaining = multipartIdleSpinCount;

        while (true) {
            final int n = socket.recv(buf, bufRemaining);
            if (n < 0) {
                throw registerDispatcherDisconnect(DISCONNECT_REASON_PEER_DISCONNECT_AT_MULTIPART_RECV);
            }

            if (n == 0) {
                // Text loader needs as big of a data chunk as possible
                // to analyse columns and delimiters correctly. To make sure we
                // can deliver large data chunk we have to implement mini-Nagle
                // algorithm by accumulating small data chunks client could be
                // sending into our receive buffer. To make sure we don't
                // sit around accumulating for too long we have spin limit
                if (spinsRemaining-- > 0) {
                    continue;
                }

                // do we have anything in the buffer?
                if (buf > start) {
                    try {
                        if (parseMultipartResult(start, buf, bufRemaining, processor, rescheduleContext)) {
                            keepGoing = true;
                            break;
                        }

                        buf = start = recvBuffer;
                        bufRemaining = recvBufferSize;
                        continue;
                    } catch (TooFewBytesReceivedException e) {
                        start = multipartContentParser.getResumePtr();
                        shiftReceiveBufferUnprocessedBytes(start, (int) (buf - start));
                        throw registerDispatcherRead();
                    }
                }

                LOG.debug().$("peer is slow [multipart]").$();
                throw registerDispatcherRead();
            }

            LOG.debug().$("multipart recv [len=").$(n).I$();

            dumpBuffer(buf, n);

            bufRemaining -= n;
            buf += n;

            if (bufRemaining == 0) {
                try {
                    if (buf - start > 1) {
                        if (parseMultipartResult(start, buf, bufRemaining, processor, rescheduleContext)) {
                            keepGoing = true;
                            break;
                        }
                    }

                    buf = start = recvBuffer;
                    bufRemaining = recvBufferSize;
                } catch (TooFewBytesReceivedException e) {
                    start = multipartContentParser.getResumePtr();
                    int unprocessedSize = (int) (buf - start);
                    // Shift to start
                    if (unprocessedSize < recvBufferSize) {
                        start = multipartContentParser.getResumePtr();
                        shiftReceiveBufferUnprocessedBytes(start, unprocessedSize);
                        throw registerDispatcherRead();
                    } else {
                        // Header does not fit receive buffer
                        failProcessor(processor, BufferOverflowException.INSTANCE, DISCONNECT_REASON_MULTIPART_HEADER_TOO_BIG);
                    }
                    break;
                }
            }
        }
        return keepGoing;
    }

    private void decrementActiveConnections(long fd) {
        if (processorName != null && connectionCounted) {
            long activeConnections = activeConnectionTracker.dec(processorName);
            LOG.debug().$("decrementing active connections [name=").$(processorName)
                    .$(", activeConnections=").$(activeConnections)
                    .$(", fd=").$(fd)
                    .I$();
            processorName = null;
        }
        connectionCounted = false;
    }

    private boolean disconnectHttp(HttpRequestProcessor processor, int reason) throws ServerDisconnectException {
        processor.onConnectionClosed(this);
        reset();
        throw registerDispatcherDisconnect(reason);
    }

    // Returns the exception that ends the connection, once its socket has sent everything the responses
    // wrote to it. An encrypted socket reports a send complete as soon as its TLS session has taken the
    // bytes, while the session may still hold records of them, which only a later tlsIO() on a writable
    // socket sends. Closing the socket now would drop those records, and the client would get a response
    // without its end. So, until the session holds none, the connection waits for the socket to become
    // writable, and handleClientSend() sends them.
    private ServerDisconnectException disconnectOnceSent() throws PeerIsSlowToReadException {
        if (socket.wantsTlsWrite()) {
            isClosingAfterSend = true;
            throw registerDispatcherWrite();
        }
        return registerDispatcherDisconnect(DISCONNECT_REASON_KEEPALIVE_OFF);
    }

    private void dumpBuffer(long buffer, int size) {
        if (dumpNetworkTraffic && size > 0) {
            StdoutSink.INSTANCE.put('>');
            Net.dump(buffer, size);
        }
    }

    private void failProcessor(HttpRequestProcessor processor, HttpException e, int reason) throws PeerIsSlowToReadException, ServerDisconnectException {
        pendingRetry = false;
        boolean canReset = true;
        try {
            LOG.info()
                    .$("failed query result cannot be delivered. Kicked out [fd=").$(getFd())
                    .$(", error=").$safe(e.getFlyweightMessage())
                    .I$();
            processor.failRequest(this, e);
            throw registerDispatcherDisconnect(reason);
        } catch (PeerDisconnectedException peerDisconnectedException) {
            throw registerDispatcherDisconnect(DISCONNECT_REASON_PEER_DISCONNECT_AT_SEND);
        } catch (PeerIsSlowToReadException peerIsSlowToReadException) {
            LOG.info().$("peer is slow to receive failed to retry response [fd=").$(getFd()).I$();
            processor.parkRequest(this, fiberTask != null && fiberTask.hasTaskWait());
            resumeHandlerId = (processor instanceof RejectProcessor)
                    ? HttpRequestProcessorSelector.REJECT_PROCESSOR_ID : currentHandlerId;
            canReset = false;
            throw registerDispatcherWrite();
        } finally {
            if (canReset) {
                reset();
            }
        }
    }

    // Records why a QWP browser upgrade failed authentication and returns false.
    // The caller rejects with 401, whose body stays generic: RejectProcessor
    // writes the reason to the server log only. A request that is already being
    // rejected keeps its own message.
    private boolean failQwpBrowserAuthentication(String reason) {
        if (!rejectProcessor.isRequestBeingRejected()) {
            rejectProcessor.getMessageSink().putAscii(reason);
        }
        return false;
    }

    // The fingerprint of the Authorization header, to tell whether a request carries the credential its session
    // verified last. Null if the request has no such header, or the session store does not reuse verified
    // credentials, so that requests which cannot use it skip hashing the header.
    private byte @Nullable [] getCredentialFingerprint(@Nullable DirectUtf8Sequence authorization) {
        return authorization != null && sessionStore.getCredentialRevalidationInterval() > 0
                ? credentialFingerprint.of(authorization)
                : null;
    }

    private HttpRequestProcessor getHttpRequestProcessor(HttpRequestProcessorSelector selector) {
        final HttpRequestProcessor processor = selector.select(headerParser);
        this.currentHandlerId = selector.getLastSelectedHandlerId();
        return requestValidator.validateRequestType(processor, rejectProcessor);
    }

    private boolean handleClientRecv(HttpRequestProcessorSelector selector, RescheduleContext rescheduleContext) throws PeerIsSlowToReadException, PeerIsSlowToWriteException, ServerDisconnectException {
        // Handle protocol-switched connections (e.g., WebSocket)
        if (isProtocolSwitched && resumeHandlerId != NO_RESUME_PROCESSOR) {
            return handleProtocolSwitchedRecv(selector);
        }

        boolean busyRecv = true;
        try {
            // this is address of where header ended in our receiving buffer
            // we need to process request content starting from this address
            long headerEnd = recvBuffer;
            int read = 0;
            final boolean newRequest = headerParser.isIncomplete();
            if (newRequest) {
                while (headerParser.isIncomplete()) {
                    // read headers
                    read = socket.recv(recvBuffer, recvBufferReadSize);
                    LOG.debug().$("recv [fd=").$(getFd()).$(", count=").$(read).I$();
                    if (read < 0 && !headerParser.onRecvError(read)) {
                        LOG.debug()
                                .$("done [fd=").$(getFd())
                                .$(", errno=").$(nf.errno())
                                .I$();
                        // peer disconnect
                        throw registerDispatcherDisconnect(DISCONNECT_REASON_PEER_DISCONNECT_AT_HEADER_RECV);
                    }

                    if (read == 0) {
                        // client is not sending anything
                        throw registerDispatcherRead();
                    }

                    // Headers may contain Authorization, cookies or a QWP browser
                    // credential subprotocol. Never dump raw request headers.
                    headerEnd = headerParser.parse(recvBuffer, recvBuffer + read, true, false);
                }
                requestValidator.of(headerParser);
                // A client that sends the close option reads the response until the connection
                // ends, so the server closes it once the response has been sent (RFC 9112, 9.6).
                isConnectionCloseRequested = HttpKeywords.isConnectionClose(headerParser.getHeader(HEADER_CONNECTION));
                responseSink.setConnectionCloseRequested(isConnectionCloseRequested);
            }

            requestValidator.validateRequestHeader(rejectProcessor);
            HttpRequestProcessor processor = rejectProcessor.isRequestBeingRejected() ? rejectProcessor : getHttpRequestProcessor(selector);

            DirectUtf8Sequence acceptEncoding = headerParser.getHeader(HEADER_CONTENT_ACCEPT_ENCODING);
            if (configuration.getHttpContextConfiguration().allowDeflateBeforeSend()
                    && acceptEncoding != null
                    && Utf8s.containsAscii(acceptEncoding, "gzip")) {
                // re-read send buffer size in case the config was reloaded
                responseSink.setDeflateBeforeSend(true, configuration.getSendBufferSize());
            }

            try {
                if (newRequest) {
                    final HttpRequestProcessor routedProcessor = processor;
                    processor = checkHostName(processor);
                    processor = checkCrossSiteRequest(processor);
                    // When a browser check rejects a request that needs no credential, because the
                    // endpoint serves requests without one or the server runs without authentication,
                    // the 403 and its reason stand: authenticating the request would turn a missing
                    // credential, or a QWP browser credential offered to the reject processor, into a
                    // 401, which only an endpoint that needs a credential answers.
                    final boolean isAuthenticationSkipped = processor != routedProcessor
                            && (!routedProcessor.requiresAuthentication() || !authenticator.isCredentialRequired());
                    final boolean isQwpCredentialOffered = QwpBrowserAuthorization.hasCredential(
                            headerParser.getHeader(QwpIngressHttpProcessor.HEADER_SEC_WEBSOCKET_PROTOCOL));
                    final boolean isQwpCrossOriginUpgrade = processor.isCrossOriginBrowserUpgrade(this);
                    final boolean isCookieIgnored = isQwpCredentialOffered || isQwpCrossOriginUpgrade;
                    final boolean cookiesEnabled = configuration.getHttpContextConfiguration().areCookiesEnabled();
                    if (isCookieIgnored) {
                        // nothing on the credential or cross-origin QWP path reads cookies, but only
                        // parseCookies() resets this map; clear it so cookies parsed for an earlier
                        // request on this keep-alive or pooled context can never reach a later reader
                        parsedCookies.clear();
                    } else if (cookiesEnabled && !cookieHandler.parseCookies(this)) {
                        processor = rejectProcessor;
                    }

                    // a request that failed half-way could leave the session state of the previous
                    // request on this connection behind
                    clearRequestSession();
                    try {
                        if (!isAuthenticationSkipped
                                && processor.requiresAuthentication()
                                && !configureSecurityContext(processor, isQwpCredentialOffered, isQwpCrossOriginUpgrade)) {
                            final byte requiredAuthType = processor.getRequiredAuthType();
                            processor = rejectProcessor.withAuthenticationType(requiredAuthType).reject(HTTP_UNAUTHORIZED);
                        }
                    } catch (CairoException e) {
                        processor = rejectProcessor.reject(HTTP_INTERNAL_ERROR, e.getFlyweightMessage());
                    }

                    if (cookiesEnabled && !isCookieIgnored) {
                        if (!processor.processServiceAccountCookie(this, securityContext)) {
                            processor = rejectProcessor;
                        }
                    }

                    try {
                        securityContext.checkEntityEnabled();
                    } catch (CairoException e) {
                        processor = rejectProcessor.reject(HTTP_FORBIDDEN, e.getFlyweightMessage());
                    }
                }

                if (!connectionCounted && !processor.ignoreConnectionLimitCheck()) {
                    processor = checkConnectionLimit(processor);
                }

                if (isRequestSessionPending) {
                    // once per request: a request receiving its content in more than one call
                    // gets here again, with newRequest false
                    isRequestSessionPending = false;
                    if (processor != rejectProcessor) {
                        try {
                            updateSession();
                        } catch (CairoException e) {
                            processor = rejectProcessor.reject(HTTP_INTERNAL_ERROR, e.getFlyweightMessage());
                        }
                    } else if (requestSession != null && isSessionCloseRequested()) {
                        // Closing a session is always safe, so a logout the server refuses still ends the
                        // session, such as the one the web console sends after its user lost HTTP access.
                        sessionStore.destroySession(requestSession.getSessionId(), this);
                    }
                }

                final long contentLength = headerParser.getContentLength();
                final boolean chunked = HttpKeywords.isChunked(headerParser.getHeader(HEADER_TRANSFER_ENCODING));
                final boolean multipartRequest = HttpKeywords.isContentTypeMultipartFormData(headerParser.getContentType())
                        || HttpKeywords.isContentTypeMultipartMixed(headerParser.getContentType());

                if (multipartRequest) {
                    busyRecv = consumeMultipart(socket, (HttpMultipartContentProcessor) processor, headerEnd, read, newRequest, rescheduleContext);
                } else if (chunked) {
                    busyRecv = consumeChunked((HttpPostPutProcessor) processor, headerEnd, read, newRequest);
                } else if (contentLength > 0) {
                    busyRecv = consumeContent(contentLength, socket, (HttpPostPutProcessor) processor, headerEnd, read, newRequest);
                } else {
                    // Do not expect any more bytes to be sent to us before
                    // we respond back to client. We will disconnect the client when
                    // they abuse protocol. In addition, we will not call processor
                    // if client has disconnected before we had a chance to reply.
                    read = socket.recv(recvBuffer, 1);

                    if (read != 0) {
                        dumpBuffer(recvBuffer, read);
                        LOG.info().$("disconnect after request [fd=").$(getFd()).$(", read=").$(read).I$();
                        int reason = read > 0 ? DISCONNECT_REASON_KICKED_OUT_AT_EXTRA_BYTES : DISCONNECT_REASON_PEER_DISCONNECT_AT_RECV;
                        throw registerDispatcherDisconnect(reason);
                    } else {
                        processor.onHeadersReady(this);
                        LOG.debug().$("good [fd=").$(getFd()).I$();
                        processor.onRequestComplete(this);
                        // Don't clear resumeHandlerId for protocol-switched connections (e.g., WebSocket)
                        if (!isProtocolSwitched) {
                            resumeHandlerId = NO_RESUME_PROCESSOR;
                        }
                        reset();
                    }
                }
            } catch (RetryOperationException e) {
                pendingRetry = true;
                scheduleRetry(processor, rescheduleContext);
                busyRecv = false;
            } catch (PeerDisconnectedException e) {
                return disconnectHttp(processor, DISCONNECT_REASON_PEER_DISCONNECT_AT_RECV);
            } catch (PeerIsSlowToReadException e) {
                LOG.debug().$("peer is slow reader [two]").$();
                // it is important to assign resume handler ID before we fire
                // event off to dispatcher
                processor.parkRequest(this, fiberTask != null && fiberTask.hasTaskWait());
                resumeHandlerId = (processor instanceof RejectProcessor)
                        ? HttpRequestProcessorSelector.REJECT_PROCESSOR_ID : currentHandlerId;
                throw registerDispatcherWrite();
            }
        } catch (ServerDisconnectException | PeerIsSlowToReadException | PeerIsSlowToWriteException e) {
            throw e;
        } catch (HttpException e) {
            LOG.error().$("http error [fd=").$(getFd()).$(", e=`").$safe(e.getFlyweightMessage()).$("`]").$();
            throw registerDispatcherDisconnect(DISCONNECT_REASON_PROTOCOL_VIOLATION);
        } catch (Throwable e) {
            LOG.error().$("internal error [fd=").$(getFd()).$(", e=`").$(e).$("`]").$();
            throw registerDispatcherDisconnect(DISCONNECT_REASON_SERVER_ERROR);
        }
        return busyRecv;
    }

    private boolean handleClientSend(
            HttpRequestProcessorSelector selector,
            RescheduleContext rescheduleContext
    ) throws PeerIsSlowToReadException, ServerDisconnectException {
        if (isClosingAfterSend) {
            // the socket is writable, send the TLS records the session still holds
            if (socket.tlsIO(Socket.WRITE_FLAG) < 0) {
                throw registerDispatcherDisconnect(DISCONNECT_REASON_PEER_DISCONNECT_AT_SEND);
            }
            throw disconnectOnceSent();
        }
        if (resumeHandlerId != NO_RESUME_PROCESSOR) {
            final HttpRequestProcessor proc = resolveResumeProcessor(selector);
            try {
                proc.resumeSend(this);
                reset();
                return true;
            } catch (RetryOperationException e) {
                scheduleRetry(proc, rescheduleContext);
            } catch (PeerIsSlowToReadException ignore) {
                proc.parkRequest(this, fiberTask != null && fiberTask.hasTaskWait());
                LOG.debug().$("peer is slow reader").$();
                throw registerDispatcherWrite();
                // resumeHandlerId stays set (re-park with same ID)
            } catch (PeerDisconnectedException ignore) {
                // Protocol-switched connections (e.g. WebSocket) rely on
                // onConnectionClosed to undo per-connection bookkeeping the
                // processor set up at handshake time (gauges, security state,
                // etc.). The receive path already calls it via
                // handleProtocolSwitchedRecv; mirror that here so a disconnect
                // detected on the send drain doesn't leak the hook.
                if (isProtocolSwitched) {
                    proc.onConnectionClosed(this);
                }
                throw registerDispatcherDisconnect(DISCONNECT_REASON_PEER_DISCONNECT_AT_SEND);
            } catch (ServerDisconnectException ignore) {
                LOG.info().$("kicked out [fd=").$(getFd()).I$();
                if (isProtocolSwitched) {
                    proc.onConnectionClosed(this);
                }
                throw registerDispatcherDisconnect(DISCONNECT_REASON_KICKED_OUT_AT_SEND);
            }
        } else {
            LOG.error().$("spurious write request [fd=").$(getFd()).I$();
        }
        return false;
    }

    /**
     * Handles receive for protocol-switched connections (e.g., WebSocket).
     * Instead of parsing HTTP, delegates to the processor's resumeRecv.
     */
    private boolean handleProtocolSwitchedRecv(HttpRequestProcessorSelector selector) throws PeerIsSlowToWriteException, ServerDisconnectException, PeerIsSlowToReadException {
        final HttpRequestProcessor processor = resolveResumeProcessor(selector);
        try {
            processor.resumeRecv(this);

            // resumeRecv() returned normally -> the processor is ready to read from a websocket again.
            // We don't return true, because that would make the infrastructure call us immediately again
            // and we would monopolize the thread. Instead, we use PeerIsSlowToWriteException as a signal
            // to be registered for reading. This gives the worker thread a chance to run other processors.
            throw registerDispatcherRead();
        } catch (PeerIsSlowToReadException | PeerIsSlowToWriteException e) {
            // Need more data from/to peer
            throw e;
        } catch (ServerDisconnectException e) {
            // Connection should be closed
            LOG.info().$("protocol-switched connection closing [fd=").$(getFd()).I$();
            processor.onConnectionClosed(this);
            throw e;
        } catch (Throwable e) {
            // Any other error, close connection
            LOG.error().$("error in protocol-switched recv [fd=").$(getFd()).$(", e=").$(e).I$();
            processor.onConnectionClosed(this);
            throw registerDispatcherDisconnect(DISCONNECT_REASON_SERVER_ERROR);
        }
    }

    // true when the client asks to close its session by sending 'session=false'
    private boolean isSessionCloseRequested() {
        return Utf8s.equalsNcAscii(FALSE, getRequestHeader().getUrlParam(URL_PARAM_SESSION));
    }

    // A connection that switched to another protocol, such as WebSocket, belongs to that protocol, and
    // the keep-alive setting of HTTP no longer applies to it.
    private boolean keepConnectionAlive() {
        return !forceDisconnectOnComplete
                && !isConnectionCloseRequested
                && (isProtocolSwitched || configuration.getHttpContextConfiguration().getServerKeepAlive());
    }

    private boolean parseMultipartResult(
            long start,
            long buf,
            int bufRemaining,
            HttpMultipartContentProcessor processor,
            RescheduleContext rescheduleContext
    ) throws PeerDisconnectedException, PeerIsSlowToReadException, ServerDisconnectException, TooFewBytesReceivedException {
        boolean parseResult;
        try {
            parseResult = multipartContentParser.parse(start, buf, processor);
        } catch (RetryOperationException e) {
            this.multipartParserState.saveFdBufferPosition(multipartContentParser.getResumePtr(), buf, bufRemaining);
            throw e;
        } catch (NotEnoughLinesException e) {
            failProcessor(processor, e, DISCONNECT_REASON_KICKED_TXT_NOT_ENOUGH_LINES);
            parseResult = false;
        }

        if (parseResult) {
            // request is complete
            completeRequest(processor, rescheduleContext);
            return true;
        }
        return false;
    }

    private HttpRequestProcessor resolveResumeProcessor(HttpRequestProcessorSelector selector) {
        if (resumeHandlerId == HttpRequestProcessorSelector.REJECT_PROCESSOR_ID) {
            return rejectProcessor;
        }
        HttpRequestProcessor processor = selector.resolveProcessorById(resumeHandlerId, headerParser);
        return processor != null ? processor : rejectProcessor;
    }

    // Serves the requests waiting on this connection until there are no more requests that can be
    // read in full right away, or the time is up for this receive turn.
    private void serveNextRequests(HttpRequestProcessorSelector selector, RescheduleContext rescheduleContext)
            throws PeerIsSlowToReadException, ServerDisconnectException, PeerIsSlowToWriteException {
        do {
            if (!keepConnectionAlive()) {
                throw disconnectOnceSent();
            }
            if (fiberTask != null && fiberTask.returnToHomeRead()) {
                return;
            }
            if (!hasRecvTurnTimeLeft()) {
                throw registerDispatcherRead();
            }
        } while (handleClientRecv(selector, rescheduleContext));
    }

    private void shiftReceiveBufferUnprocessedBytes(long start, int receivedBytes) {
        // Shift to start
        this.receivedBytes = receivedBytes;
        Vect.memmove(recvBuffer, start, receivedBytes);
        LOG.debug().$("peer is slow, waiting for bigger part to parse [multipart]").$();
    }

    // Opens, closes or extends the session of the request. Called only once the request has been
    // authenticated and authorized: a refused request neither opens a session, nor extends or rotates one.
    private void updateSession() {
        final CharSequence sessionId = requestSessionId;
        final HttpSessionStore.SessionInfo sessionInfo = requestSession;
        // the client can request a session by sending 'session=true',
        // and close the session by sending 'session=false'
        // we do not create a session for clients by default to avoid excessive session creating
        // for clients which do not support/care about cookies, such as apps using the REST API
        final DirectUtf8Sequence sessionParam = getRequestHeader().getUrlParam(URL_PARAM_SESSION);

        // Logout must not create a replacement for a revoked, expired or evicted session, or for a
        // session whose principal differs from the authenticated principal. The request is still processed.
        if (isSessionCloseRequested()) {
            if (sessionInfo != null) {
                sessionStore.destroySession(sessionInfo.getSessionId(), this);
            }
        } else if (
            // create a session only when requested, replacing a stale cookie, or changing principals
                (Utf8s.equalsNcAscii(TRUE, sessionParam) && sessionId == null)
                        || (sessionId != null && sessionInfo == null)
                        || (sessionInfo != null && !Chars.equals(sessionInfo.getPrincipal(), securityContext.getSessionPrincipal()))
        ) {
            sessionStore.createSession(
                    authenticator,
                    authenticator.getSessionCredential(),
                    getCredentialFingerprint(headerParser.getHeader(HEADER_AUTHORIZATION)),
                    this
            );
        } else if (sessionInfo != null) {
            if (isRequestCredentialVerified) {
                // The credential has just authenticated the principal of the session (again), and the session ends
                // when it is revoked. The session vouches for it until the revalidation interval passes only if it
                // authenticates with the auth type of the session: a request the session vouches for is served
                // with the session's auth type. A password sent with a session opened with a REST token, for
                // example, is verified on every request, so each of them is authenticated as a password.
                sessionStore.setVerifiedCredential(
                        sessionInfo,
                        authenticator.getSessionCredential(),
                        authenticator.getAuthType() == sessionInfo.getAuthType()
                                ? getCredentialFingerprint(headerParser.getHeader(HEADER_AUTHORIZATION))
                                : null
                );
            }
            sessionStore.extendSession(sessionInfo, this);
        }
    }

    @Override
    protected void doInit() throws TlsSessionInitFailedException {
        // the context is obtained from the pool, so we should initialize the memory
        if (recvBuffer == 0) {
            // re-read recv buffer size in case the config was reloaded
            recvBufferSize = configuration.getRecvBufferSize();
            recvBufferReadSize = Math.min(forceFragmentationReceiveChunkSize, recvBufferSize);
            recvBuffer = Unsafe.malloc(recvBufferSize, MemoryTag.NATIVE_HTTP_CONN);
        }
        // re-read buffer sizes in case the config was reloaded
        responseSink.of(socket, configuration.getSendBufferSize());
        recvTimeSliceMillis = configuration.getRecvTimeSliceMillis();
        headerParser.reopen(configuration.getHttpContextConfiguration().getRequestHeaderBufferSize());
        multipartContentHeaderParser.reopen(configuration.getHttpContextConfiguration().getMultipartHeaderBufferSize());

        if (socket.supportsTls()) {
            socket.startTlsSession(null);
        }
        connectionCounted = false;
    }
}
