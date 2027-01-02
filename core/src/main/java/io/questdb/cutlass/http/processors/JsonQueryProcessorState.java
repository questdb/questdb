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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cutlass.SelectCache;
import io.questdb.cutlass.SelectCacheKey;
import io.questdb.cutlass.http.HttpChunkedResponse;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.HttpKeywords;
import io.questdb.cutlass.http.HttpRequestHeader;
import io.questdb.cutlass.http.HttpResponseArrayWriteState;
import io.questdb.cutlass.text.Utf8Exception;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionOwner;
import io.questdb.griffin.batch.BatchProtocolEncoder;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.kernel.NativeEncode;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.mp.SCSequence;
import io.questdb.network.NoSpaceLeftInResponseBufferException;
import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.std.Decimals;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.Uuid;
import io.questdb.std.datetime.Clock;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

import static io.questdb.cutlass.http.HttpConstants.*;
import static io.questdb.cutlass.http.processors.SqlValidationProcessor.readyForNextRequest;

public class JsonQueryProcessorState implements Mutable, Closeable {
    public static final String HIDDEN = "hidden";
    static final int QUERY_SETUP_FIRST_RECORD = 0; // 0
    static final int QUERY_PREFIX = QUERY_SETUP_FIRST_RECORD + 1; // 1
    static final int QUERY_METADATA = QUERY_PREFIX + 1; //2
    static final int QUERY_METADATA_SUFFIX = QUERY_METADATA + 1; // 3
    static final int QUERY_RECORD_START = QUERY_METADATA_SUFFIX + 1; // 4
    static final int QUERY_RECORD = QUERY_RECORD_START + 1; // 5
    static final int QUERY_RECORD_SUFFIX = QUERY_RECORD + 1; // 6
    static final int QUERY_SUFFIX = QUERY_RECORD_SUFFIX + 1; // 7
    static final int QUERY_SEND_RECORDS_LOOP = QUERY_SUFFIX + 1; // 8
    static final int QUERY_RECORD_PREFIX = QUERY_SEND_RECORDS_LOOP + 1; // 9
    static final int QUERY_ERROR = QUERY_RECORD_PREFIX + 1; // 10
    static final int QUERY_DONE = QUERY_ERROR + 1; // 11
    static final int QUERY_BAD_UTF8 = QUERY_DONE + 1; // 12
    static final int QUERY_EMPTY_QUERY = QUERY_BAD_UTF8 + 1; // 13
    static final int QUERY_CONFIRMATION = QUERY_EMPTY_QUERY + 1; // 14
    static final int QUERY_INSERT_CONFIRMATION = QUERY_CONFIRMATION + 1; // 15
    static final int QUERY_UPDATE_CONFIRMATION = QUERY_INSERT_CONFIRMATION + 1; // 16
    static final int QUERY_ERROR_SUFFIX = QUERY_UPDATE_CONFIRMATION + 1; // 17
    static final int QUERY_RECORD_ERROR_SUFFIX = QUERY_ERROR_SUFFIX + 1; // 18
    private static final byte DEFAULT_API_VERSION = 1;
    // Tests swap this logger via reflection through LogFactory.enableGuaranteedLogging().
    @SuppressWarnings("FieldMayBeFinal")
    private static Log LOG = LogFactory.getLog(JsonQueryProcessorState.class);
    private final HttpResponseArrayWriteState arrayState = new HttpResponseArrayWriteState();
    private final StringSink columnNameSink = new StringSink();
    private final ObjList<String> columnNames = new ObjList<>();
    private final IntList columnSkewList = new IntList();
    private final IntList columnTypesAndFlags = new IntList();
    private final RecordCursor.Counter counter = new RecordCursor.Counter();
    private final StringSink errorMessage = new StringSink();
    private final SCSequence eventSubSequence = new SCSequence();
    private final HttpConnectionContext httpConnectionContext;
    private final CharSequence keepAliveHeader;
    private final Clock nanosecondClock;
    private final StringSink query = new StringSink();
    private final QueryVariablesParameter queryVariables = new QueryVariablesParameter();
    private final StringSink resourceGroup = new StringSink();
    private final ObjList<StateResumeAction> resumeActions = new ObjList<>();
    private final SelectCacheKey selectCacheKey = new SelectCacheKey();
    private final SqlExecutionOwner sqlExecutionOwner = new SqlExecutionOwner();
    private byte apiVersion = DEFAULT_API_VERSION;
    private BatchProtocolEncoder batchEncoder;
    private long clientWaitAccumNanos;
    // -1 when not parked; doubles as the isParked flag.
    private long clientWaitStartNanos = -1;
    private int columnCount;
    private int columnIndex;
    // indicates to the state machine that the column value was fully sent to
    // the client, as opposed to being partially sent
    private boolean columnValueFullySent;
    private boolean isCompiled = false;
    private long compilerNanos;
    private boolean containsSecret;
    private long count;
    private boolean countRows = false;
    private RecordCursor cursor;
    private boolean cursorHasRows;
    private int errorPosition;
    private long executeStartNanos;
    private boolean explain = false;
    private boolean hasResourceGroup;
    private boolean noMeta = false;
    // Operation is stored here to be retried
    private Operation operation;
    private OperationFuture operationFuture;
    QueryHandoff handoff;
    private boolean pausedQuery = false;
    private boolean queryCacheable = false;
    private boolean queryJitCompiled = false;
    private int queryState = QUERY_SETUP_FIRST_RECORD;
    private int queryTimestampIndex;
    private short queryType;
    private boolean quoteLargeNum = false;
    private Record record;
    private int recompileAttempts;
    private long recordCountNanos;
    private RecordCursorFactory recordCursorFactory;
    private ResultBatch resultBatch;
    private Rnd rnd;
    private long skip;
    private long stop;
    private boolean timings = false;
    private long updateRecords;

    public JsonQueryProcessorState(
            HttpConnectionContext httpConnectionContext,
            Clock nanosecondClock,
            CharSequence keepAliveHeader
    ) {
        this.httpConnectionContext = httpConnectionContext;
        resumeActions.extendAndSet(QUERY_SETUP_FIRST_RECORD, this::onResumeSetupFirstRecord);
        resumeActions.extendAndSet(QUERY_PREFIX, this::onResumeQueryPrefix);
        resumeActions.extendAndSet(QUERY_METADATA, this::onResumeQueryMetadata);
        resumeActions.extendAndSet(QUERY_METADATA_SUFFIX, this::onResumeQueryMetadataSuffix);
        resumeActions.extendAndSet(QUERY_RECORD_START, this::doNextRecordLoop);
        resumeActions.extendAndSet(QUERY_SEND_RECORDS_LOOP, this::onResumeSendRecordsLoop);
        resumeActions.extendAndSet(QUERY_RECORD_PREFIX, this::onResumeQueryRecordPrefix);
        resumeActions.extendAndSet(QUERY_RECORD, this::onResumeQueryRecord);
        resumeActions.extendAndSet(QUERY_RECORD_SUFFIX, this::onResumeQueryRecordSuffix);
        resumeActions.extendAndSet(QUERY_SUFFIX, this::onResumeQuerySuffix);
        resumeActions.extendAndSet(QUERY_ERROR, (response, _) -> onResumeError(response));
        resumeActions.extendAndSet(QUERY_DONE, (response, _) -> response.done());
        resumeActions.extendAndSet(QUERY_BAD_UTF8, (response, _) -> onResumeBadUtf8(response));
        resumeActions.extendAndSet(QUERY_EMPTY_QUERY, (response, _) -> onResumeEmptyQuery(response));
        resumeActions.extendAndSet(QUERY_CONFIRMATION, (response, _) -> onResumeConfirmation(response));
        resumeActions.extendAndSet(QUERY_INSERT_CONFIRMATION, (response, _) -> onResumeInsertConfirmation(response));
        resumeActions.extendAndSet(QUERY_UPDATE_CONFIRMATION, (response, _) -> onResumeUpdateConfirmation(response));
        resumeActions.extendAndSet(QUERY_ERROR_SUFFIX, (response, _) -> querySuffix(response));
        resumeActions.extendAndSet(QUERY_RECORD_ERROR_SUFFIX, (response, _) -> querySuffix(response));
        this.nanosecondClock = nanosecondClock;
        this.keepAliveHeader = keepAliveHeader;
    }

    @Override
    public void clear() {
        try {
            apiVersion = DEFAULT_API_VERSION;
            columnCount = 0;
            columnSkewList.clear();
            columnTypesAndFlags.clear();
            columnNames.clear();
            queryTimestampIndex = -1;
            resultBatch = null;
            if (batchEncoder != null) {
                batchEncoder.release();
            }
            cursor = Misc.free(cursor);
            record = null;
            // End the owner before the factory goes back to the select cache. Ending it releases the
            // execution's resources, which include state of the factory's functions, and another
            // connection can take the factory from the shared cache as soon as it is there.
            Throwable ownerEndFailure = null;
            try {
                sqlExecutionOwner.end();
            } catch (Throwable th) {
                ownerEndFailure = th;
            }
            releaseFactory(queryCacheable && ownerEndFailure == null);
            selectCacheKey.clear();
            query.clear();
            queryVariables.clear();
            columnNameSink.clear();
            queryState = QUERY_SETUP_FIRST_RECORD;
            columnIndex = 0;
            columnValueFullySent = true;
            arrayState.clear();
            countRows = false;
            explain = false;
            noMeta = false;
            timings = false;
            pausedQuery = false;
            handoff = null;
            quoteLargeNum = false;
            hasResourceGroup = false;
            resourceGroup.clear();
            queryJitCompiled = false;
            operationFuture = Misc.free(operationFuture);
            skip = 0;
            count = 0;
            counter.clear();
            stop = 0;
            containsSecret = false;
            errorMessage.clear();
            updateRecords = 0;
            clientWaitAccumNanos = 0;
            clientWaitStartNanos = -1;
            isCompiled = false;
            recompileAttempts = 0;
            CairoException.rethrowCleanupFailure(ownerEndFailure);
        } finally {
            sqlExecutionOwner.end();
        }
    }

    /**
     * Closes the cursor and drops the factory of a query that failed before response headers were sent
     * (for example, a pending open that detected a stale schema): the factory does not return to the cache.
     */
    public void clearCursorAndFactory() {
        resultBatch = null;
        if (batchEncoder != null) {
            batchEncoder.release();
        }
        cursor = Misc.free(cursor);
        record = null;
        cursorHasRows = false;
        count = 0L;
        counter.clear();
        columnIndex = 0;
        columnValueFullySent = true;
        arrayState.clear();
        columnNames.clear();
        clearFactory();
    }

    /**
     * Drops the factory of a query whose cursor did not open: it does not return to the cache.
     */
    public void clearFactory() {
        columnSkewList.clear();
        columnTypesAndFlags.clear();
        releaseFactory(false);
    }

    @Override
    public void close() {
        try {
            resultBatch = null;
            batchEncoder = Misc.free(batchEncoder);
            cursor = Misc.free(cursor);
            columnSkewList.clear();
            columnTypesAndFlags.clear();
            recordCursorFactory = Misc.free(recordCursorFactory);
            freeAsyncOperation();
        } finally {
            sqlExecutionOwner.end();
        }
    }

    public void configure(
            HttpRequestHeader request,
            DirectUtf8Sequence query,
            long skip,
            long stop
    ) throws Utf8Exception {
        this.query.clear();
        if (query != null) {
            if (!Utf8s.utf8ToUtf16(query.lo(), query.hi(), this.query)) {
                throw Utf8Exception.INSTANCE;
            }
        }
        queryVariables.clear();
        this.skip = skip;
        this.stop = stop;
        count = 0L;
        counter.clear();
        isCompiled = false;
        recompileAttempts = 0;
        noMeta = HttpKeywords.isTrue(request.getUrlParam(URL_PARAM_NM));
        countRows = HttpKeywords.isTrue(request.getUrlParam(URL_PARAM_COUNT));
        timings = HttpKeywords.isTrue(request.getUrlParam(URL_PARAM_TIMINGS));
        explain = HttpKeywords.isTrue(request.getUrlParam(URL_PARAM_EXPLAIN));
        quoteLargeNum = HttpKeywords.isTrue(request.getUrlParam(URL_PARAM_QUOTE_LARGE_NUM))
                || HttpKeywords.isCon(request.getUrlParam(URL_PARAM_SRC));
        apiVersion = parseApiVersion(request);
    }

    public LogRecord critical() {
        return LOG.critical().$('[').$(getFd()).$("] ");
    }

    public LogRecord error() {
        return LOG.error().$('[').$(getFd()).$("] ");
    }

    public void freeAsyncOperation() {
        operationFuture = Misc.free(operationFuture);
        operation = Misc.free(operation);
    }

    public byte getApiVersion() {
        return apiVersion;
    }

    public int getCurrentColumnIndex() {
        return columnIndex;
    }

    public String getCurrentColumnName() {
        if (columnIndex > -1 && columnIndex < columnNames.size()) {
            return columnNames.getQuick(columnIndex);
        }
        return "undefined";
    }

    public SCSequence getEventSubSequence() {
        return eventSubSequence;
    }

    public long getExecutionTimeNanos() {
        return nanosecondClock.getTicks() - this.executeStartNanos;
    }

    public HttpConnectionContext getHttpConnectionContext() {
        return httpConnectionContext;
    }

    public OperationFuture getOperationFuture() {
        return operationFuture;
    }

    public CharSequence getQuery() {
        return query;
    }

    public CharSequence getQueryOrHidden() {
        return containsSecret ? HIDDEN : query;
    }

    public short getQueryType() {
        return queryType;
    }

    /**
     * Returns the variables the client declared for the query: the assignments of a DECLARE
     * block, see {@link SqlExecutionContext#getQueryVariables()}, empty without the variables
     * parameter. Valid after {@link #parseQueryVariables(HttpRequestHeader)}.
     */
    public CharSequence getQueryVariables() {
        return queryVariables.getText();
    }

    /**
     * Returns the Resource Group the request asked to run in, or null for the login user's group.
     * Valid after {@link #parseResourceGroup(HttpRequestHeader)}.
     */
    public @Nullable CharSequence getResourceGroup() {
        return hasResourceGroup ? resourceGroup : null;
    }

    public Rnd getRnd() {
        return rnd;
    }

    /**
     * Returns the select cache key of the query and its variables for the principal it runs for, which clear()
     * returns a cached factory to, see {@link #ofCompiled(CompiledQuery)}. The query, the variables and the key stay
     * intact until then.
     */
    public CharSequence getSelectCacheKey(SqlExecutionContext executionContext) {
        return httpConnectionContext.getSelectCacheKey(selectCacheKey.of(executionContext), query, queryVariables.getText());
    }

    public long getStatementTimeout() {
        return httpConnectionContext.getRequestHeader().getStatementTimeout();
    }

    public LogRecord info() {
        return LOG.info().$('[').$(getFd()).$("] ");
    }

    public int getRecompileAttempts() {
        return recompileAttempts;
    }

    public void incrementRecompileAttempts() {
        recompileAttempts++;
    }

    public boolean isBeforeResponseHeader() {
        return queryState == QUERY_SETUP_FIRST_RECORD;
    }

    public boolean isCompiled() {
        return isCompiled;
    }

    public void markCompiled() {
        isCompiled = true;
    }

    public boolean isPausedQuery() {
        return pausedQuery;
    }

    public boolean isQueryCacheable() {
        return queryCacheable;
    }

    public boolean isSqlExecutionOwnerStarted() {
        return sqlExecutionOwner.isStarted();
    }

    public void logBufferTooSmall() {
        info().$("response buffer is too small, state=").$(queryState).$();
    }

    public void logTimings() {
        final long executeNanos = nanosecondClock.getTicks() - executeStartNanos;
        final LogRecord log = info().$("timings ")
                .$("[compiler: ").$(compilerNanos)
                .$(", count: ").$(recordCountNanos)
                .$(", execute: ").$(executeNanos)
                .$(", q=`").$safe(getQueryOrHidden()).$('`');
        queryVariables.putLog(log);
        log.$(']').$();
    }

    public void beginSqlExecutionOwner(
            CharSequence query,
            SqlExecutionContext executionContext,
            short compiledQueryType
    ) {
        sqlExecutionOwner.begin(query, executionContext, compiledQueryType);
    }

    public void mountSqlExecutionOwner() {
        sqlExecutionOwner.mount();
    }

    /**
     * Qualifies the select cache key, which clear() returns the factory to, by the compiled query, see
     * {@link SelectCacheKey#ofCompiled(CompiledQuery)}.
     */
    public void ofCompiled(CompiledQuery compiledQuery) {
        selectCacheKey.ofCompiled(compiledQuery);
    }

    public void onResumeConfirmation(HttpChunkedResponse response) throws PeerIsSlowToReadException, PeerDisconnectedException {
        response.bookmark();
        response.putAscii('{')
                .putAsciiQuoted("ddl").putAscii(':').putAsciiQuoted("OK")
                .putAscii('}');
        queryState = QUERY_DONE;
        readyForNextRequest(getHttpConnectionContext());
        response.sendChunk(true);
    }

    public void onResumeInsertConfirmation(HttpChunkedResponse response) throws PeerIsSlowToReadException, PeerDisconnectedException {
        response.bookmark();
        response.putAscii('{')
                .putAsciiQuoted("dml").putAscii(':').putAsciiQuoted("OK")
                .putAscii('}');
        queryState = QUERY_DONE;
        readyForNextRequest(getHttpConnectionContext());
        response.sendChunk(true);
    }

    public void onResumeUpdateConfirmation(HttpChunkedResponse response) throws PeerIsSlowToReadException, PeerDisconnectedException {
        response.bookmark();
        response.putAscii('{')
                .putAsciiQuoted("dml").putAscii(':').putAsciiQuoted("OK").putAscii(',')
                .putAsciiQuoted("updated").putAscii(':').put(updateRecords)
                .putAscii('}');
        queryState = QUERY_DONE;
        readyForNextRequest(getHttpConnectionContext());
        response.sendChunk(true);
    }

    public void publishSqlExecutionOwner(boolean containsSecret) {
        sqlExecutionOwner.publish(query, containsSecret);
    }

    public void parkSqlExecutionOwner() {
        try {
            if (!pausedQuery) {
                suspendExecutionTimer();
            }
            if (resultBatch != null) {
                cursor.setDeliveryBlocked(true);
            }
        } finally {
            // Releasing admission must not depend on timer instrumentation
            // succeeding. The ordering is still timer first, owner second.
            unmountSqlExecutionOwner();
        }
    }

    /**
     * Decodes the variables parameter of the request. The parser reads the text when it compiles
     * the query.
     */
    public void parseQueryVariables(HttpRequestHeader request) throws SqlException {
        queryVariables.of(request);
    }

    /**
     * Decodes the resource_group parameter of the request. Returns false when it is not valid
     * UTF-8.
     */
    public boolean parseResourceGroup(HttpRequestHeader request) {
        final DirectUtf8Sequence name = request.getUrlParam(URL_PARAM_RESOURCE_GROUP);
        hasResourceGroup = name != null;
        resourceGroup.clear();
        return name == null || Utf8s.utf8ToUtf16(name.lo(), name.hi(), resourceGroup);
    }

    public void resumeExecutionTimer() {
        if (clientWaitStartNanos != -1) {
            clientWaitAccumNanos += nanosecondClock.getTicks() - clientWaitStartNanos;
            clientWaitStartNanos = -1;
        }
        if (cursor != null) {
            cursor.resumeTimer();
        }
    }

    public void resumeSqlExecutionOwner() {
        resumeExecutionTimer();
        // A cursor means resumeSend can still pull/serialize query results. Confirmation and error
        // responses have no query work left, so flushing them must not re-admit an already-completed
        // CTAS/INSERT AS SELECT (or an unmanaged control statement).
        if (hasActiveSqlExecutionWork()) {
            mountSqlExecutionOwner();
            if (resultBatch != null) {
                cursor.setDeliveryBlocked(false);
            }
        }
    }

    public void setCompilerNanos(long compilerNanos) {
        this.compilerNanos = compilerNanos;
    }

    public void setContainsSecret(boolean containsSecret) {
        this.containsSecret = containsSecret;
    }

    public void setCursor(RecordCursor cursor) {
        this.cursor = cursor;
        resultBatch = ResultBatch.ofNetworkCursor(cursor);
        if (resultBatch != null && httpConnectionContext.getChunkedResponse().getWriteAvailable() >= 0) {
            resultBatch.enableParallelJson(
                    recordCursorFactory.getMetadata(),
                    columnSkewList,
                    columnCount,
                    quoteLargeNum,
                    skip,
                    stop
            );
        }
    }

    @TestOnly
    public void setFactoryForTest(RecordCursorFactory factory, boolean queryCacheable) {
        this.recordCursorFactory = factory;
        this.queryCacheable = queryCacheable;
    }

    public void setOperation(Operation operation) {
        this.operation = operation;
    }

    public void setOperationFuture(OperationFuture fut) {
        operationFuture = fut;
    }

    public void setPausedQuery(boolean pausedQuery) {
        this.pausedQuery = pausedQuery;
    }

    public void setQueryType(short type) {
        queryType = type;
    }

    public void setRnd(Rnd rnd) {
        this.rnd = rnd;
    }

    public void startExecutionTimer() {
        this.executeStartNanos = nanosecondClock.getTicks();
        clientWaitAccumNanos = 0;
        clientWaitStartNanos = -1;
    }

    public void storeConfirmation() {
        queryState = QUERY_CONFIRMATION;
    }

    public void storeEmptyQuery() {
        queryState = QUERY_EMPTY_QUERY;
    }

    /**
     * Stores an error at a position in what the query was compiled from. An error in the
     * variables the client declared then reports the position in the variables parameter, see
     * {@link QueryVariablesParameter#locateError(int)}.
     */
    public void storeError(int errorPosition, CharSequence errorMessage) {
        queryState = QUERY_ERROR;
        setError(errorPosition, errorMessage);
    }

    public void storeError(CharSequence errorMessage) {
        storeError(Numbers.INT_NULL, errorMessage);
    }

    public void storeInsertConfirmation() {
        queryState = QUERY_INSERT_CONFIRMATION;
    }

    public void storeUpdateConfirmation(long updateRecords) {
        queryState = QUERY_UPDATE_CONFIRMATION;
        this.updateRecords = updateRecords;
    }

    /**
     * Stores an error in the variables parameter itself, at a position in its text.
     */
    public void storeVariablesError(int errorPosition, CharSequence errorMessage) {
        this.queryState = QUERY_ERROR;
        queryVariables.markError();
        this.errorPosition = errorPosition;
        this.errorMessage.clear();
        this.errorMessage.put(errorMessage);
    }

    public void suspendExecutionTimer() {
        if (clientWaitStartNanos == -1) {
            clientWaitStartNanos = nanosecondClock.getTicks();
        }
        if (cursor != null) {
            cursor.suspendTimer();
        }
    }

    public void unmountSqlExecutionOwner() {
        sqlExecutionOwner.unmount();
    }

    private void releaseFactory(boolean isCacheable) {
        final RecordCursorFactory factory = recordCursorFactory;
        if (factory != null) {
            recordCursorFactory = null;
            SelectCache.release(
                    httpConnectionContext.getSelectCache(),
                    httpConnectionContext.getSelectCacheReturnKey(selectCacheKey, query, queryVariables.getText()),
                    factory,
                    isCacheable
            );
        }
    }

    private static byte parseApiVersion(HttpRequestHeader header) {
        DirectUtf8Sequence versionStr = header.getUrlParam(URL_PARAM_VERSION);
        if (versionStr == null) {
            return DEFAULT_API_VERSION;
        } else {
            int v = Numbers.parseNonNegativeIntQuiet(versionStr);
            return v >= 0 ? (byte) v : DEFAULT_API_VERSION;
        }
    }

    private static void putBooleanValue(HttpChunkedResponse response, Record rec, int col) {
        response.put(rec.getBool(col));
    }

    private static void putByteValue(HttpChunkedResponse response, Record rec, int col) {
        response.put((int) rec.getByte(col));
    }

    private static void putCharValue(HttpChunkedResponse response, Record rec, int col) {
        char c = rec.getChar(col);
        if (c == 0) {
            response.putAscii("\"\"");
            return;
        }
        // Emit the char as a JSON string literal. Mirrors Utf8Sink.escapeJsonStr
        // for a single char: control chars (< 0x20) get a backslash-u escape
        // (or short \b/\f/\n/\r/\t form); double quote and backslash get a
        // backslash prefix; everything else is forwarded verbatim through
        // put(char), which handles UTF-8 for the non-ASCII range.
        response.putAscii('"');
        if (c < 0x20) {
            response.escapeJsonStrChar(c);
        } else if (c == '"' || c == '\\') {
            response.putAscii('\\').putAscii(c);
        } else {
            response.put(c);
        }
        response.putAscii('"');
    }

    private static void putDateValue(HttpChunkedResponse response, Record rec, int col) {
        final long d = rec.getDate(col);
        if (d == Long.MIN_VALUE) {
            response.putAscii("null");
            return;
        }
        response.putAscii('"').putISODateMillis(d).putAscii('"');
    }

    private static void putDecimal16Value(HttpChunkedResponse response, Record rec, int col, int type) {
        short l = rec.getDecimal16(col);
        if (l == Decimals.DECIMAL16_NULL) {
            response.putAscii("null");
            return;
        }
        response.putAscii('"');
        Decimals.append(l, ColumnType.getDecimalPrecision(type), ColumnType.getDecimalScale(type), response);
        response.putAscii('"');
    }

    private static void putDecimal32Value(HttpChunkedResponse response, Record rec, int col, int type) {
        int l = rec.getDecimal32(col);
        if (l == Decimals.DECIMAL32_NULL) {
            response.putAscii("null");
            return;
        }
        response.putAscii('"');
        Decimals.append(l, ColumnType.getDecimalPrecision(type), ColumnType.getDecimalScale(type), response);
        response.putAscii('"');
    }

    private static void putDecimal64Value(HttpChunkedResponse response, Record rec, int col, int type) {
        long l = rec.getDecimal64(col);
        if (l == Decimals.DECIMAL64_NULL) {
            response.putAscii("null");
            return;
        }
        response.putAscii('"');
        Decimals.append(l, ColumnType.getDecimalPrecision(type), ColumnType.getDecimalScale(type), response);
        response.putAscii('"');
    }

    private static void putDecimal8Value(HttpChunkedResponse response, Record rec, int col, int type) {
        byte l = rec.getDecimal8(col);
        if (l == Decimals.DECIMAL8_NULL) {
            response.putAscii("null");
            return;
        }
        response.putAscii('"');
        Decimals.append(l, ColumnType.getDecimalPrecision(type), ColumnType.getDecimalScale(type), response);
        response.putAscii('"');
    }

    private static void putGeoHashStringByteValue(HttpChunkedResponse response, Record rec, int col, int bitFlags) {
        byte l = rec.getGeoByte(col);
        GeoHashes.append(l, bitFlags, response);
    }

    private static void putGeoHashStringIntValue(HttpChunkedResponse response, Record rec, int col, int bitFlags) {
        int l = rec.getGeoInt(col);
        GeoHashes.append(l, bitFlags, response);
    }

    private static void putGeoHashStringLongValue(HttpChunkedResponse response, Record rec, int col, int bitFlags) {
        long l = rec.getGeoLong(col);
        GeoHashes.append(l, bitFlags, response);
    }

    private static void putGeoHashStringShortValue(HttpChunkedResponse response, Record rec, int col, int bitFlags) {
        short l = rec.getGeoShort(col);
        GeoHashes.append(l, bitFlags, response);
    }

    private static void putIPv4Value(HttpChunkedResponse response, Record rec, int col) {
        final int i = rec.getIPv4(col);
        if (i == Numbers.IPv4_NULL) {
            response.putAscii("null");
        } else {
            response.putAscii('"');
            Numbers.intToIPv4Sink(response, i);
            response.putAscii('"');
        }
    }

    private static void putIntValue(HttpChunkedResponse response, Record rec, int col) {
        final int i = rec.getInt(col);
        if (i == Integer.MIN_VALUE) {
            response.putAscii("null");
        } else {
            response.put(i);
        }
    }

    private static void putIntervalValue(HttpChunkedResponse response, Record rec, int col, int intervalType) {
        final Interval interval = rec.getInterval(col);
        if (Interval.NULL.equals(interval)) {
            response.putAscii("null");
            return;
        }
        response.putAscii('"').put(interval, intervalType).putAscii('"');
    }

    private static void putLong256Value(HttpChunkedResponse response, Record rec, int col) {
        response.putAscii('"');
        rec.getLong256(col, response);
        response.putAscii('"');
    }

    private static void putLongValue(HttpChunkedResponse response, Record rec, int col, boolean quoteLargeNum) {
        final long l = rec.getLong(col);
        if (l == Long.MIN_VALUE) {
            response.putAscii("null");
        } else if (quoteLargeNum) {
            response.putAscii('"').put(l).putAscii('"');
        } else {
            response.put(l);
        }
    }

    private static void putRecValue(HttpChunkedResponse response) {
        putStringOrNull(response, null);
    }

    private static void putShortValue(HttpChunkedResponse response, Record rec, int col) {
        response.put(rec.getShort(col));
    }

    private static void putStrValue(HttpChunkedResponse response, Record rec, int col) {
        putStringOrNull(response, rec.getStrA(col));
    }

    private static void putStringOrNull(HttpChunkedResponse response, CharSequence str) {
        if (str == null) {
            response.putAscii("null");
        } else {
            response.putQuote().escapeJsonStr(str).putQuote();
        }
    }

    private static void putSymValue(HttpChunkedResponse response, Record rec, int col) {
        putStringOrNull(response, rec.getSymA(col));
    }

    private static void putTimestampValue(HttpChunkedResponse response, Record rec, int col, TimestampDriver driver) {
        final long t = rec.getTimestamp(col);
        if (t == Long.MIN_VALUE) {
            response.putAscii("null");
            return;
        }
        response.putAscii('"').putISODate(driver, t).putAscii('"');
    }

    private static void putUuidValue(HttpChunkedResponse response, Record rec, int col) {
        long lo = rec.getLong128Lo(col);
        long hi = rec.getLong128Hi(col);
        if (Uuid.isNull(lo, hi)) {
            response.putAscii("null");
            return;
        }
        response.putAscii('"');
        Numbers.appendUuid(lo, hi, response);
        response.putAscii('"');
    }

    private void addColumnTypeAndName(RecordMetadata metadata, int i) {
        int columnType = metadata.getColumnType(i);
        String columnName = metadata.getColumnName(i);

        switch (ColumnType.tagOf(columnType)) {
            // list of explicitly supported types, to be keep in sync with doQueryRecord()

            // we use a whitelist since if we add a new type to QuestDB,
            // the support has to be explicitly added to the JSON REST API
            case ColumnType.BOOLEAN:
            case ColumnType.BYTE:
            case ColumnType.DOUBLE:
            case ColumnType.FLOAT:
            case ColumnType.INT:
            case ColumnType.LONG:
            case ColumnType.DATE:
            case ColumnType.TIMESTAMP:
            case ColumnType.SHORT:
            case ColumnType.CHAR:
            case ColumnType.STRING:
            case ColumnType.VARCHAR:
            case ColumnType.SYMBOL:
            case ColumnType.BINARY:
            case ColumnType.LONG256:
            case ColumnType.GEOBYTE:
            case ColumnType.GEOSHORT:
            case ColumnType.GEOINT:
            case ColumnType.GEOLONG:
            case ColumnType.RECORD:
            case ColumnType.NULL:
            case ColumnType.UUID:
            case ColumnType.IPv4:
            case ColumnType.INTERVAL:
            case ColumnType.ARRAY:
            case ColumnType.DECIMAL8:
            case ColumnType.DECIMAL16:
            case ColumnType.DECIMAL32:
            case ColumnType.DECIMAL64:
            case ColumnType.DECIMAL128:
            case ColumnType.DECIMAL256:
                break;
            default:
                throw CairoException.nonCritical().put("column type not supported [column=").put(columnName).put(", type=").put(ColumnType.nameOf(columnType)).put(']');
        }

        int flags = GeoHashes.getBitFlags(columnType);
        this.columnTypesAndFlags.add(columnType);
        this.columnTypesAndFlags.add(flags);
        this.columnNames.add(columnName);
    }

    private boolean addSunkColumnToOutput(RecordMetadata metadata) throws PeerDisconnectedException, PeerIsSlowToReadException {
        int columnIndex = metadata.getColumnIndexQuiet(columnNameSink);
        if (columnIndex == RecordMetadata.COLUMN_NOT_FOUND) {
            info().$("column not found: '").$safe(columnNameSink).$('\'').$();
            HttpChunkedResponse response = getHttpConnectionContext().getChunkedResponse();

            storeError("column not found: '");
            errorMessage.put(columnNameSink).putAscii('\'');

            JsonQueryProcessor.header(response, getHttpConnectionContext(), "", 400);
            onResumeError(response);
            return true;
        }

        addColumnTypeAndName(metadata, columnIndex);
        this.columnSkewList.add(columnIndex);
        return false;
    }

    private void doNextRecordBatch(HttpChunkedResponse response, int columnCount) {
        if (count >= stop || response.getWriteAvailable() < 0) {
            return;
        }
        queryState = QUERY_RECORD_START;
        response.bookmark();
        final RecordMetadata metadata = recordCursorFactory.getMetadata();
        while (count < stop && resultBatch.ensureRows(
                stop == Long.MAX_VALUE ? Long.MAX_VALUE : stop - count
        )) {
            final int rows = (int) Math.min(stop - count, resultBatch.remaining());
            if (resultBatch.hasEncodedBlock()) {
                final int copied = resultBatch.copyEncodedBytes(
                        rows,
                        count == skip,
                        response.getWriteAddress(),
                        response.getWriteAvailable()
                );
                if (copied > 0) {
                    response.advanceWritePtr(copied);
                    response.bookmark();
                }
                if (!resultBatch.isEncodedSliceComplete()) {
                    throw NoSpaceLeftInResponseBufferException.instance(1, response.getWriteAvailable(), 0);
                }
                final int written = resultBatch.consumeCompletedEncodedRows();
                count += written;
                counter.add(written);
                httpConnectionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedOrYield();
                continue;
            }
            if (!resultBatch.canReadByColumn()) {
                return;
            }
            final BatchProtocolEncoder encoder = getBatchEncoder();
            final int status = encoder.encodeJson(
                    resultBatch,
                    metadata,
                    columnSkewList,
                    columnCount,
                    quoteLargeNum,
                    count > skip,
                    rows,
                    response.getWriteAddress(),
                    response.getWriteAvailable()
            );
            if (status == NativeEncode.STATUS_FALLBACK) {
                return;
            }
            final int written = encoder.getLastRowsWritten();
            if (written > 0) {
                response.advanceWritePtr((int) encoder.getLastBytesWritten());
                response.bookmark();
                resultBatch.skip(written);
                count += written;
                counter.add(written);
                httpConnectionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedOrYield();
            }
            if (status == NativeEncode.STATUS_BUFFER_FULL) {
                if (written > 0 || response.hasBufferedBytes()) {
                    throw NoSpaceLeftInResponseBufferException.instance(1, response.getWriteAvailable(), 0);
                }
                // Single row exceeds the response buffer: fall back to streaming row by row.
                return;
            }
        }
        if (count >= stop && countRows) {
            resultBatch.disableParallelEncoding();
        }
    }

    private void doNextRecordLoop(
            HttpChunkedResponse response,
            int columnCount
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        if (resultBatch != null) {
            doNextRecordBatch(response, columnCount);
        }
        if (doQueryNextRecord()) {
            if (record == null) {
                record = cursor.getRecord();
            }
            doRecordFetchLoop(response, columnCount);
        } else {
            onResumeQuerySuffix(response, columnCount);
        }
    }

    private void doQueryMetadata(HttpChunkedResponse response, int columnCount) {
        queryState = QUERY_METADATA;
        for (; columnIndex < columnCount; columnIndex++) {
            response.bookmark();
            if (columnIndex > 0) {
                response.putAscii(',');
            }
            int columnType = columnTypesAndFlags.getQuick(2 * columnIndex);
            response.putAscii('{')
                    .putAsciiQuoted("name").putAscii(':').putQuote().escapeJsonStr(columnNames.getQuick(columnIndex)).putQuote().putAscii(',');
            if (ColumnType.tagOf(columnType) == ColumnType.ARRAY) {
                response.putAsciiQuoted("type").putAscii(':').putAsciiQuoted("ARRAY").putAscii(',');
                response.putAsciiQuoted("dim").putAscii(':').put(ColumnType.decodeWeakArrayDimensionality(columnType)).putAscii(',');
                response.putAsciiQuoted("elemType").putAscii(':').putAsciiQuoted(ColumnType.nameOf(ColumnType.decodeArrayElementType(columnType)));
            } else {
                response.putAsciiQuoted("type").putAscii(':').putAsciiQuoted(ColumnType.nameOf(columnType == ColumnType.NULL ? ColumnType.STRING : columnType));
            }
            response.putAscii('}');
        }
    }

    private void doQueryMetadataSuffix(HttpChunkedResponse response) {
        queryState = QUERY_METADATA_SUFFIX;
        response.bookmark();
        response.putAscii("],\"timestamp\":").put(queryTimestampIndex);
        response.putAscii(",\"dataset\":[");
    }

    private boolean doQueryNextRecord() {
        if (resultBatch != null && count >= stop) {
            if (countRows) {
                final long nanos = nanosecondClock.getTicks();
                final long size = cursor.size();
                if (size < 0) {
                    resultBatch.disableParallelEncoding();
                    while (resultBatch.ensureRows()) {
                        final int rows = resultBatch.remaining();
                        resultBatch.skip(rows);
                        count += rows;
                        httpConnectionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedOrYield();
                    }
                } else {
                    count = size;
                }
                recordCountNanos = nanosecondClock.getTicks() - nanos;
            }
            return false;
        }
        if (resultBatch != null ? resultBatch.advanceRow() : cursor.hasNext()) {
            if (count < stop) {
                return true;
            } else {
                onNoMoreData();
            }
        }
        return false;
    }

    private boolean doQueryPrefix(HttpChunkedResponse response) {
        if (noMeta) {
            response.bookmark();
            response.putAscii('{').putAsciiQuoted("dataset").putAscii(":[");
            return false;
        }
        response.bookmark();
        response.putAscii('{')
                .putAsciiQuoted("query").putAscii(':').putQuote().escapeJsonStr(query).putQuote().putAscii(',')
                .putAsciiQuoted("columns").putAscii(':').putAscii('[');
        columnIndex = 0;
        columnValueFullySent = true;
        return true;
    }

    private void doQueryRecord(HttpChunkedResponse response, int columnCount) {
        queryState = QUERY_RECORD;
        for (; columnIndex < columnCount; columnIndex++) {
            response.bookmark();
            if (columnIndex > 0 && columnValueFullySent) {
                response.putAscii(',');
            }

            int columnIdx = columnSkewList.size() > 0 ? columnSkewList.getQuick(columnIndex) : columnIndex;
            int columnType = columnTypesAndFlags.getQuick(2 * columnIndex);
            switch (ColumnType.tagOf(columnType)) {
                case ColumnType.BOOLEAN:
                    putBooleanValue(response, record, columnIdx);
                    break;
                case ColumnType.BYTE:
                    putByteValue(response, record, columnIdx);
                    break;
                case ColumnType.DOUBLE:
                    putDoubleValue(response, record, columnIdx);
                    break;
                case ColumnType.FLOAT:
                    putFloatValue(response, record, columnIdx);
                    break;
                case ColumnType.INT:
                    putIntValue(response, record, columnIdx);
                    break;
                case ColumnType.LONG:
                    putLongValue(response, record, columnIdx, quoteLargeNum);
                    break;
                case ColumnType.DATE:
                    putDateValue(response, record, columnIdx);
                    break;
                case ColumnType.TIMESTAMP:
                    putTimestampValue(response, record, columnIdx, ColumnType.getTimestampDriver(columnType));
                    break;
                case ColumnType.SHORT:
                    putShortValue(response, record, columnIdx);
                    break;
                case ColumnType.CHAR:
                    putCharValue(response, record, columnIdx);
                    break;
                case ColumnType.STRING:
                    putStrValue(response, record, columnIdx);
                    break;
                case ColumnType.VARCHAR:
                    putVarcharValue(response, columnIdx);
                    break;
                case ColumnType.SYMBOL:
                    putSymValue(response, record, columnIdx);
                    break;
                case ColumnType.BINARY:
                    putBinValue(response);
                    break;
                case ColumnType.LONG256:
                    putLong256Value(response, record, columnIdx);
                    break;
                case ColumnType.GEOBYTE:
                    putGeoHashStringByteValue(response, record, columnIdx, columnTypesAndFlags.getQuick(2 * columnIndex + 1));
                    break;
                case ColumnType.GEOSHORT:
                    putGeoHashStringShortValue(response, record, columnIdx, columnTypesAndFlags.getQuick(2 * columnIndex + 1));
                    break;
                case ColumnType.GEOINT:
                    putGeoHashStringIntValue(response, record, columnIdx, columnTypesAndFlags.getQuick(2 * columnIndex + 1));
                    break;
                case ColumnType.GEOLONG:
                    putGeoHashStringLongValue(response, record, columnIdx, columnTypesAndFlags.getQuick(2 * columnIndex + 1));
                    break;
                case ColumnType.RECORD:
                    putRecValue(response);
                    break;
                case ColumnType.NULL:
                    response.putAscii("null");
                    break;
                case ColumnType.UUID:
                    putUuidValue(response, record, columnIdx);
                    break;
                case ColumnType.IPv4:
                    putIPv4Value(response, record, columnIdx);
                    break;
                case ColumnType.INTERVAL:
                    putIntervalValue(response, record, columnIdx, columnType);
                    break;
                case ColumnType.ARRAY:
                    putArrayValue(response, columnIdx, columnType);
                    break;
                case ColumnType.DECIMAL8:
                    putDecimal8Value(response, record, columnIdx, columnTypesAndFlags.getQuick(2 * columnIndex));
                    break;
                case ColumnType.DECIMAL16:
                    putDecimal16Value(response, record, columnIdx, columnTypesAndFlags.getQuick(2 * columnIndex));
                    break;
                case ColumnType.DECIMAL32:
                    putDecimal32Value(response, record, columnIdx, columnTypesAndFlags.getQuick(2 * columnIndex));
                    break;
                case ColumnType.DECIMAL64:
                    putDecimal64Value(response, record, columnIdx, columnTypesAndFlags.getQuick(2 * columnIndex));
                    break;
                case ColumnType.DECIMAL128:
                    putDecimal128Value(response, record, columnIdx, columnTypesAndFlags.getQuick(2 * columnIndex));
                    break;
                case ColumnType.DECIMAL256:
                    putDecimal256Value(response, record, columnIdx, columnTypesAndFlags.getQuick(2 * columnIndex));
                    break;
                default:
                    // this should never happen since metadata is already validated
                    throw CairoException.nonCritical().put("column type not supported [type=").put(ColumnType.nameOf(columnType)).put(']');
            }
        }
    }

    private void doQueryRecordPrefix(HttpChunkedResponse response) {
        queryState = QUERY_RECORD_PREFIX;
        response.bookmark();
        if (count > skip) {
            response.putAscii(',');
        }
        response.putAscii('[');
        columnIndex = 0;
        count++;
        counter.inc();
    }

    private void doQueryRecordSuffix(HttpChunkedResponse response) {
        queryState = QUERY_RECORD_SUFFIX;
        response.bookmark();
        response.putAscii(']');
    }

    private void doRecordFetchLoop(
            HttpChunkedResponse response,
            int columnCount
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        do {
            doQueryRecordPrefix(response);
            doQueryRecord(response, columnCount);
            doQueryRecordSuffix(response);
            if (resultBatch != null) {
                doNextRecordBatch(response, columnCount);
            }
        } while (doQueryNextRecord());
        onResumeQuerySuffix(response, columnCount);
    }

    private BatchProtocolEncoder getBatchEncoder() {
        if (batchEncoder == null) {
            batchEncoder = new BatchProtocolEncoder();
        }
        return batchEncoder;
    }

    private long getFd() {
        return httpConnectionContext.getFd();
    }

    private void onNoMoreData() {
        long nanos = nanosecondClock.getTicks();
        if (countRows) {
            // this is the tail end of the cursor
            // we don't need to read records, just round up record count
            final RecordCursor cursor = this.cursor;
            long size = cursor.size();
            counter.clear();
            if (size < 0) {
                cursor.calculateSize(httpConnectionContext.getCircuitBreaker(), counter);
                this.count += counter.get() + 1;
            } else {
                this.count = size;
            }
        }
        recordCountNanos = nanosecondClock.getTicks() - nanos;
    }

    private void onResumeQueryMetadata(HttpChunkedResponse response, int columnCount) throws PeerDisconnectedException, PeerIsSlowToReadException {
        doQueryMetadata(response, columnCount);
        onResumeQueryMetadataSuffix(response, columnCount);
    }

    private void onResumeQueryMetadataSuffix(
            HttpChunkedResponse response,
            int columnCount
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        doQueryMetadataSuffix(response);
        onResumeSendRecordsLoop(response, columnCount);
    }

    private void onResumeQueryPrefix(
            HttpChunkedResponse response,
            int columnCount
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        if (doQueryPrefix(response)) {
            doQueryMetadata(response, columnCount);
            doQueryMetadataSuffix(response);
        }
        onResumeSendRecordsLoop(response, columnCount);
    }

    private void onResumeQueryRecord(HttpChunkedResponse response, int columnCount)
            throws PeerDisconnectedException, PeerIsSlowToReadException {
        doQueryRecord(response, columnCount);
        onResumeQueryRecordSuffix(response, columnCount);
    }

    private void onResumeQueryRecordPrefix(
            HttpChunkedResponse response,
            int columnCount
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        doQueryRecordPrefix(response);
        onResumeQueryRecord(response, columnCount);
    }

    private void onResumeQueryRecordSuffix(
            HttpChunkedResponse response,
            int columnCount
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        doQueryRecordSuffix(response);
        doNextRecordLoop(response, columnCount);
    }

    private void onResumeQuerySuffix(
            HttpChunkedResponse response,
            int columnCount
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        queryState = QUERY_SUFFIX;
        querySuffix(response);
    }

    private void onResumeSendRecordsLoop(
            HttpChunkedResponse response,
            int columnCount
    ) throws PeerDisconnectedException, PeerIsSlowToReadException {
        if (cursorHasRows) {
            if (resultBatch != null && record == null) {
                doNextRecordLoop(response, columnCount);
            } else {
                doRecordFetchLoop(response, columnCount);
            }
        } else {
            onResumeQuerySuffix(response, columnCount);
        }
    }

    private void onResumeSetupFirstRecord(
            HttpChunkedResponse response,
            int columnCount
    ) throws PeerIsSlowToReadException, PeerDisconnectedException {
        // If there is an exception in the first record setup, then upper layers will handle it
        // by sending the error.
        setupFirstRecord();
        // If we make it past setup, then we optimistically send HTTP 200 header.
        // There is still a risk of exception while iterating over cursor, but there is not much we can do about it.
        // Trying to access the first record before sending HTTP headers will already catch many errors.
        // So we can send an appropriate HTTP error code. If there is an error past the first record, then
        // we have no choice but to disconnect :( - because we have already sent HTTP 200 header.

        // We assume HTTP headers will always fit into our buffer => a state transition to the QUERY_PREFIX
        // before actually sending HTTP headers. Otherwise, we would have to make JsonQueryProcessor.header() idempotent
        queryState = QUERY_PREFIX;
        JsonQueryProcessor.header(response, getHttpConnectionContext(), keepAliveHeader, 200);
        onResumeQueryPrefix(response, columnCount);
    }

    // parses comma-separated column names, handling double quotes and escape char while converting from utf8 to utf16 encoding.
    private long parseNextColumnName(long rawLo, long rawHi) {
        boolean quoted = false;
        boolean escaped = false;
        while (rawLo < rawHi) {
            byte b = Unsafe.getByte(rawLo);
            if (b < 0) {
                int n = Utf8s.utf8DecodeMultiByte(rawLo, rawHi, b, columnNameSink);
                if (n == -1) {
                    // Invalid code point
                    return 0;
                }
                escaped = false;
                rawLo += n;
            } else {
                rawLo++;
                if (escaped) {
                    escaped = false;
                    columnNameSink.put((char) b);
                    continue;
                }

                if (b == '\\') {
                    escaped = true;
                } else if (b == '"') {
                    quoted = !quoted;
                } else if (!quoted && b == ',') {
                    return rawLo;
                } else {
                    columnNameSink.put((char) b);
                }
            }
        }
        return rawLo;
    }

    private void putArrayValue(HttpChunkedResponse response, int columnIdx, int columnType) {
        arrayState.of(response);
        var arrayView = arrayState.getArrayView() == null ? record.getArray(columnIdx, columnType) : arrayState.getArrayView();
        try {
            ArrayTypeDriver.arrayToJson(arrayView, response, arrayState);
            arrayState.clear();
            columnValueFullySent = true;
        } catch (Throwable e) {
            // we have to disambiguate here if this is the first attempt to send the value, which failed,
            // and we have any partial value we can send to the clint, or our state did not bookmark anything?
            columnValueFullySent = arrayState.isNothingWritten();
            arrayState.reset(arrayView);
            throw e;
        }
    }

    private void putBinValue(HttpChunkedResponse response) {
        response.putAscii('[');
        response.putAscii(']');
    }

    private void putDecimal128Value(HttpChunkedResponse response, Record rec, int col, int type) {
        var decimal128 = httpConnectionContext.getSqlExecutionContext().getDecimal128();
        rec.getDecimal128(col, decimal128);
        if (decimal128.isNull()) {
            response.putAscii("null");
            return;
        }
        response.putAscii('"');
        Decimals.appendNonNull(decimal128, ColumnType.getDecimalPrecision(type), ColumnType.getDecimalScale(type), response);
        response.putAscii('"');
    }

    private void putDecimal256Value(HttpChunkedResponse response, Record rec, int col, int type) {
        var decimal256 = httpConnectionContext.getSqlExecutionContext().getDecimal256();
        rec.getDecimal256(col, decimal256);
        if (decimal256.isNull()) {
            response.putAscii("null");
            return;
        }
        response.putAscii('"');
        Decimals.appendNonNull(decimal256, ColumnType.getDecimalPrecision(type), ColumnType.getDecimalScale(type), response);
        response.putAscii('"');
    }

    private void putDoubleValue(HttpChunkedResponse response, Record rec, int col) {
        response.put(rec.getDouble(col));
    }

    private void putFloatValue(HttpChunkedResponse response, Record rec, int col) {
        response.put(rec.getFloat(col));
    }

    private void putVarcharValue(HttpChunkedResponse response, int columnIdx) {
        Utf8Sequence str = record.getVarcharA(columnIdx);
        if (str == null) {
            response.putAscii("null");
        } else {
            response.putQuote().escapeJsonStr(str).putQuote();
        }
    }

    private void querySuffix(HttpChunkedResponse response) throws PeerDisconnectedException, PeerIsSlowToReadException {
        // we no longer need cursor when we reached query suffix
        // closing cursor here guarantees that by the time an http client finished reading response, the table
        // is released
        resultBatch = null;
        if (batchEncoder != null) {
            batchEncoder.release();
        }
        cursor = Misc.free(cursor);
        NetworkSqlExecutionCircuitBreaker cb = httpConnectionContext.getCircuitBreaker();
        if (cb != null) {
            cb.clear();
        }
        if (count > -1) {
            logTimings();
            response.bookmark();
            if (queryState == QUERY_RECORD_ERROR_SUFFIX) {
                // closing the failed record to make the JSON response parsable
                response.putAscii(']');
            }
            // always close the dataset
            response.putAscii(']');
            response.putAscii(',').putAsciiQuoted("count").putAscii(':').put(count);
            if (queryState != QUERY_SUFFIX) {
                response.putAscii(',')
                        .putAsciiQuoted("error").putAscii(':')
                        .putQuote().escapeJsonStr(errorMessage).putQuote()
                        .putAscii(", \"errorPos\"").putAscii(':').put(errorPosition);
                queryVariables.putErrorSource(response);
            }
            if (timings) {
                response.putAscii(',').putAsciiQuoted("timings").putAscii(':')
                        .putAscii('{')
                        .putAsciiQuoted("authentication").putAscii(':').put(httpConnectionContext.getAuthenticationNanos()).putAscii(',')
                        .putAsciiQuoted("compiler").putAscii(':').put(compilerNanos).putAscii(',')
                        .putAsciiQuoted("execute").putAscii(':').put(nanosecondClock.getTicks() - executeStartNanos).putAscii(',')
                        .putAsciiQuoted("count").putAscii(':').put(recordCountNanos).putAscii(',')
                        .putAsciiQuoted("clientWait").putAscii(':').put(clientWaitAccumNanos)
                        .putAscii('}');
            }
            if (explain) {
                response.putAscii(',').putAsciiQuoted("explain").putAscii(':')
                        .putAscii('{')
                        .putAsciiQuoted("jitCompiled").putAscii(':').putAscii(Boolean.toString(queryJitCompiled))
                        .putAscii('}');
            }
            response.putAscii('}');
            count = -1;
            counter.set(-1);
            response.sendChunk(true);
            return;
        }
        response.done();
    }

    // An error in the variables the client declared reports the position in the variables parameter, see
    // QueryVariablesParameter.locateError().
    private void setError(int errorPosition, CharSequence errorMessage) {
        this.errorPosition = queryVariables.locateError(errorPosition);
        this.errorMessage.clear();
        this.errorMessage.put(errorMessage);
    }

    private void setupFirstRecord() {
        if (resultBatch != null) {
            while (counter.get() < skip && resultBatch.ensureRows()) {
                final int rows = (int) Math.min(skip - counter.get(), resultBatch.remaining());
                resultBatch.skip(rows);
                counter.add(rows);
            }
            if (resultBatch.ensureRows(1)) {
                if (resultBatch.hasEncodedBlock()) {
                    cursorHasRows = true;
                    count = counter.get();
                    columnIndex = 0;
                    columnValueFullySent = true;
                    record = null;
                    return;
                }
                resultBatch.nextRow();
                cursorHasRows = true;
            } else {
                cursorHasRows = false;
            }
        } else {
            while (counter.get() < skip && cursor.hasNext()) {
                counter.inc();
            }
            cursorHasRows = cursor.hasNext();
        }
        if (!cursorHasRows) {
            return;
        }
        count = counter.get();
        columnIndex = 0;
        columnValueFullySent = true;
        record = cursor.getRecord();
    }

    boolean hasActiveBatchExecutionWork() {
        return hasActiveSqlExecutionWork() && resultBatch != null;
    }

    boolean isInlineBatchCursor() {
        return resultBatch != null && BatchRecordCursorFactory.isCursorInlineReady(cursor);
    }

    boolean hasActiveSqlExecutionWork() {
        return cursor != null && queryState != QUERY_ERROR;
    }

    boolean of(RecordCursorFactory factory, boolean queryCacheable)
            throws PeerDisconnectedException, PeerIsSlowToReadException, SqlException {
        this.recordCursorFactory = factory;
        this.queryCacheable = queryCacheable;
        this.queryJitCompiled = factory.usesCompiledFilter();
        final RecordMetadata metadata = factory.getMetadata();
        this.queryTimestampIndex = metadata.getTimestampIndex();
        HttpRequestHeader header = httpConnectionContext.getRequestHeader();
        DirectUtf8Sequence columnNames = header.getUrlParam(URL_PARAM_COLS);

        int columnCount;
        this.columnNames.clear();
        columnSkewList.clear();
        this.columnTypesAndFlags.clear();
        if (columnNames != null) {
            columnCount = 0;
            long rawLo = columnNames.lo();
            final long rawHi = columnNames.hi();
            while (rawLo < rawHi) {
                columnNameSink.clear();
                rawLo = parseNextColumnName(rawLo, rawHi);
                if (rawLo <= 0) {
                    info().$("utf8 error when decoding column list '").$safe(columnNames).$('\'').$();
                    HttpChunkedResponse response = getHttpConnectionContext().getChunkedResponse();
                    storeError("utf8 error in column list");
                    JsonQueryProcessor.header(response, getHttpConnectionContext(), "", 400);
                    onResumeError(response);
                    return false;
                }

                if (columnNameSink.isEmpty()) {
                    info().$("empty column in query parameter '").$(URL_PARAM_COLS).$(": ").$safe(columnNames).$('\'').$();
                    HttpChunkedResponse response = getHttpConnectionContext().getChunkedResponse();
                    storeError("empty column in query parameter");
                    JsonQueryProcessor.header(response, getHttpConnectionContext(), "", 400);
                    onResumeError(response);
                    return false;
                }

                if (addSunkColumnToOutput(metadata)) {
                    return false;
                }
                columnCount++;
            }
        } else {
            columnCount = metadata.getColumnCount();
            for (int i = 0; i < columnCount; i++) {
                addColumnTypeAndName(metadata, i);
            }
        }
        this.columnCount = columnCount;
        return true;
    }

    void onResumeBadUtf8(HttpChunkedResponse response) throws PeerIsSlowToReadException, PeerDisconnectedException {
        Utf8Sequence query = getHttpConnectionContext().getRequestHeader().getUrlParam(URL_PARAM_QUERY);
        response.bookmark();
        response.putAscii('{')
                .putAsciiQuoted("query").putAscii(':').putQuoted(query.asAsciiCharSequence()).putAscii(',')
                .putAsciiQuoted("error").putAscii(':').putQuoted("Bad UTF8 encoding in query text").putAscii(',')
                .putAsciiQuoted("position").putAscii(':').put(0)
                .putAscii('}');
        queryState = QUERY_DONE;
        readyForNextRequest(getHttpConnectionContext());
        response.sendChunk(true);
    }

    void onResumeEmptyQuery(HttpChunkedResponse response) throws PeerIsSlowToReadException, PeerDisconnectedException {
        response.bookmark();
        String noticeOrError = getApiVersion() >= 2 ? "notice" : "error";
        response.putAscii('{')
                .putAsciiQuoted(noticeOrError).putAscii(':').putAsciiQuoted("empty query")
                .putAscii(",")
                .putAsciiQuoted("query").putAscii(':').putQuote().escapeJsonStr(getQuery()).putQuote()
                .putAscii(",")
                .putAsciiQuoted("position").putAscii(':').putAsciiQuoted("0")
                .putAscii('}');
        queryState = QUERY_DONE;
        readyForNextRequest(getHttpConnectionContext());
        response.sendChunk(true);
    }

    void onResumeError(HttpChunkedResponse response) throws PeerIsSlowToReadException, PeerDisconnectedException {
        response.bookmark();
        response.putAscii('{')
                .putAsciiQuoted("query").putAscii(':').putQuote().escapeJsonStr(query).putQuote().putAscii(',')
                .putAsciiQuoted("error").putAscii(':').putQuote().escapeJsonStr(errorMessage).putQuote();

        if (errorPosition != Numbers.INT_NULL) {
            response.putAscii(',').putAsciiQuoted("position").putAscii(':').put(errorPosition);
        }
        queryVariables.putErrorSource(response);

        response.putAscii('}');
        queryState = QUERY_DONE;
        readyForNextRequest(getHttpConnectionContext());
        response.sendChunk(true);
    }

    void resume(HttpChunkedResponse response)
            throws PeerDisconnectedException, PeerIsSlowToReadException, SqlException {
        try {
            resumeActions.getQuick(queryState).onResume(response, columnCount);
        } catch (Throwable e) {
            if (queryState == QUERY_RECORD || queryState == QUERY_RECORD_SUFFIX) {
                // drops the partly written column, or the closing bracket of the record the cursor
                // failed to move past, so the response ends inside the record the error suffix closes
                response.resetToBookmark();
            }
            throw e;
        }
    }

    void setQueryCacheable(boolean queryCacheable) {
        this.queryCacheable = queryCacheable;
    }

    void storeBadUtf8() {
        queryState = QUERY_BAD_UTF8;
    }

    void storeQuerySuffixError(int errorPosition, CharSequence errorMessage) {
        queryState = switch (queryState) {
            case QUERY_RECORD, QUERY_RECORD_SUFFIX, QUERY_RECORD_ERROR_SUFFIX -> QUERY_RECORD_ERROR_SUFFIX;
            default -> QUERY_ERROR_SUFFIX;
        };
        setError(errorPosition, errorMessage);
    }

    @FunctionalInterface
    interface StateResumeAction {
        void onResume(HttpChunkedResponse response, int columnCount)
                throws PeerDisconnectedException, PeerIsSlowToReadException, SqlException;
    }
}
