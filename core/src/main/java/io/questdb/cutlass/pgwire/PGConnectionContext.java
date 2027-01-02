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

package io.questdb.cutlass.pgwire;

import io.questdb.FactoryProvider;
import io.questdb.Metrics;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.pool.WriterSource;
import io.questdb.cairo.security.DenyAllSecurityContext;
import io.questdb.cairo.security.SecurityContextFactory;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cutlass.QueryHostUnavailableException;
import io.questdb.cutlass.auth.AuthenticatorException;
import io.questdb.cutlass.auth.SocketAuthenticator;
import io.questdb.griffin.BatchCallback;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.CharacterStoreEntry;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.SCSequence;
import io.questdb.network.IOContext;
import io.questdb.network.IODispatcher;
import io.questdb.network.IOOperation;
import io.questdb.network.Net;
import io.questdb.network.NoSpaceLeftInResponseBufferException;
import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.network.PeerIsSlowToWriteException;
import io.questdb.network.TlsSessionInitFailedException;
import io.questdb.std.AssociativeCache;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.DirectBinarySequence;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.ObjectPool;
import io.questdb.std.ObjectStackPool;
import io.questdb.std.Rnd;
import io.questdb.std.SimpleAssociativeCache;
import io.questdb.std.Unsafe;
import io.questdb.std.Utf8SequenceObjHashMap;
import io.questdb.std.Vect;
import io.questdb.std.WeakSelfReturningObjectPool;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.StdoutSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8Sink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.function.Consumer;

/**
 * Useful PostgreSQL documentation links:<br>
 * <a href="https://www.postgresql.org/docs/current/protocol-flow.html">Wire protocol</a><br>
 * <a href="https://www.postgresql.org/docs/current/protocol-message-formats.html">Message formats</a>
 */
public class PGConnectionContext extends IOContext<PGConnectionContext> implements WriterSource, OptionsListener {
    public static final byte STATUS_IDLE = 'I';
    public static final byte STATUS_IN_ERROR = 'E';
    public static final byte STATUS_IN_TRANSACTION = 'T';
    public static final String TAG_ALTER_ROLE = "ALTER ROLE";
    public static final String TAG_BEGIN = "BEGIN";
    public static final String TAG_COMMIT = "COMMIT";
    public static final String TAG_CREATE_ROLE = "CREATE ROLE";
    // create as select tag
    public static final String TAG_DEALLOCATE = "DEALLOCATE";
    public static final String TAG_EXPLAIN = "EXPLAIN";
    public static final String TAG_INSERT = "INSERT";
    public static final String TAG_INSERT_AS_SELECT = "TAG_INSERT_AS_SELECT";
    public static final String TAG_OK = "OK";
    public static final String TAG_PSEUDO_SELECT = "PSEUDO_SELECT";
    public static final String TAG_ROLLBACK = "ROLLBACK";
    public static final String TAG_SELECT = "SELECT";
    public static final String TAG_SET = "SET";
    public static final String TAG_UPDATE = "UPDATE";
    static final int ERROR_TRANSACTION = 3;
    static final int IMPLICIT_TRANSACTION = 0;
    static final int INT_BYTES_X = Numbers.bswap(Integer.BYTES);
    static final int INT_NULL_X = Numbers.bswap(-1);
    static final int IN_TRANSACTION = 1;
    static final byte MESSAGE_TYPE_BIND_COMPLETE = '2';
    static final byte MESSAGE_TYPE_CLOSE_COMPLETE = '3';
    static final byte MESSAGE_TYPE_COMMAND_COMPLETE = 'C';
    static final byte MESSAGE_TYPE_DATA_ROW = 'D';
    static final byte MESSAGE_TYPE_EMPTY_QUERY = 'I';
    static final byte MESSAGE_TYPE_ERROR_RESPONSE = 'E';
    static final byte MESSAGE_TYPE_NO_DATA = 'n';
    static final byte MESSAGE_TYPE_PARAMETER_DESCRIPTION = 't';
    static final byte MESSAGE_TYPE_PARSE_COMPLETE = '1';
    static final byte MESSAGE_TYPE_PORTAL_SUSPENDED = 's';
    static final byte MESSAGE_TYPE_ROW_DESCRIPTION = 'T';
    private static final int CACHE_HIT_INSERT_INVALID = 1;
    private static final int CACHE_HIT_INSERT_VALID = 2;
    private static final int CACHE_HIT_SELECT_INVALID = 3;
    private static final int CACHE_HIT_SELECT_VALID = 4;
    private static final int CACHE_MISS = 0;
    private static final Log LOG = LogFactory.getLog(PGConnectionContext.class);
    // Timeout to prevent getting stuck while draining socket's receive buffer
    // before closing the socket. Ensures exit if malformed client keeps sending data.
    private static final long MALFORMED_CLIENT_READ_TIMEOUT_MILLIS = 5000;
    private static final byte MESSAGE_TYPE_READY_FOR_QUERY = 'Z';
    private static final byte MESSAGE_TYPE_SSL_SUPPORTED_RESPONSE = 'S';
    private static final int PREFIXED_MESSAGE_HEADER_LEN = 5;
    private static final int PROTOCOL_TAIL_COMMAND_LENGTH = 64;
    private static final int SSL_REQUEST = 80877103;
    private final BatchCallback batchCallback;
    private final ObjectPool<DirectBinarySequence> binarySequenceParamsPool;
    private final BindVariableService bindVariableService;
    private final IntList bindVariableTypes = new IntList();
    private final CharacterStore bindVariableValuesCharacterStore;
    private final NetworkSqlExecutionCircuitBreaker circuitBreaker;
    private final PGConfiguration configuration;
    private final DirectUtf8String directUtf8NamedPortal = new DirectUtf8String();
    private final DirectUtf8String directUtf8NamedStatement = new DirectUtf8String();
    private final boolean dumpNetworkTraffic;
    private final CairoEngine engine;
    private final ObjectStackPool<PGPipelineEntry> entryPool;
    private final int forceRecvFragmentationChunkSize;
    private final int forceSendFragmentationChunkSize;
    private final int maxBlobSize;
    private final Metrics metrics;
    private final Utf8SequenceObjHashMap<PGPipelineEntry> namedPortals;
    private final Utf8SequenceObjHashMap<PGPipelineEntry> namedStatements;
    private final ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters;
    private final ObjList<PGPipelineEntry> pendingReleaseEntries = new ObjList<>();
    private final ArrayDeque<PGPipelineEntry> pipeline = new ArrayDeque<>();
    private final Consumer<? super Utf8Sequence> preparedStatementDeallocator = this::deallocateNamedStatement;
    private final ResponseUtf8Sink responseUtf8Sink = new ResponseUtf8Sink();
    private final Rnd rnd;
    private final SecurityContextFactory securityContextFactory;
    private final SqlExecutionContextImpl sqlExecutionContext;
    private final CharacterStore sqlTextCharacterStore;
    private final WeakSelfReturningObjectPool<TypesAndInsert> taiPool;
    private final AssociativeCache<TypesAndSelect> tasCache;
    private final SCSequence tempSequence = new SCSequence();
    private final IntList unnamedParameterTypes = new IntList();
    private final DirectUtf8String utf8String = new DirectUtf8String();
    private SocketAuthenticator authenticator;
    private PGPipelineEntry bindingServiceConfiguredFor;
    private int bufferRemainingOffset = 0;
    private int bufferRemainingSize = 0;
    private PGConnectionFiberTask fiberTask;
    private boolean freezeRecvBuffer;
    private int namedStatementLimit;
    // PG wire protocol has two phases:
    // phase 1 - fill up the pipeline. In this case the current entry is the entry being populated
    // phase 2 - "sync" the pipeline. This is the execution phase and the current entry is the one being executed.
    private PGPipelineEntry pipelineCurrentEntry;
    private long recvBuffer;
    private long recvBufferReadOffset = 0;
    private int recvBufferSize;
    private long recvBufferWriteOffset = 0;
    private PGResumeCallback resumeCallback;
    private long sendBuffer;
    private long sendBufferLimit;
    private long sendBufferPtr;
    private int sendBufferSize;
    // insert 'statements' are cached only for the duration of user session
    private SimpleAssociativeCache<TypesAndInsert> taiCache;
    private final PGResumeCallback msgFlushRef = this::msgFlush0;
    private final PGResumeCallback settleOpenRef = this::settleExecutedOpen;
    private final PGResumeCallback settleSimpleOpenRef = this::settleSimpleOpen;
    private boolean tlsSessionStarting = false;
    private long totalReceived = 0;
    private int transactionState = IMPLICIT_TRANSACTION;
    private @Nullable PGPipelineEntry unnamedPortal;
    private QueryEngine unnamedStatementCompiledEngine;
    private QueryEngine unnamedStatementQueryEngine;
    private CharSequence unnamedStatementSql;
    private final PGResumeCallback msgSyncRef = this::msgSync0;

    public PGConnectionContext(
            CairoEngine engine,
            PGConfiguration configuration,
            SqlExecutionContextImpl sqlExecutionContext,
            NetworkSqlExecutionCircuitBreaker circuitBreaker,
            AssociativeCache<TypesAndSelect> tasCache
    ) {
        super(
                configuration.getFactoryProvider().getPGWireSocketFactory(),
                configuration.getNetworkFacade(),
                LOG
        );

        try {
            this.engine = engine;
            this.configuration = configuration;
            this.bindVariableService = new BindVariableServiceImpl(engine.getConfiguration());
            this.recvBufferSize = configuration.getRecvBufferSize();
            this.sendBufferSize = configuration.getSendBufferSize();
            this.forceSendFragmentationChunkSize = configuration.getForceSendFragmentationChunkSize();
            this.forceRecvFragmentationChunkSize = configuration.getForceRecvFragmentationChunkSize();
            this.sqlTextCharacterStore = new CharacterStore(
                    configuration.getCharacterStoreCapacity(),
                    configuration.getCharacterStorePoolCapacity()
            );
            this.bindVariableValuesCharacterStore = new CharacterStore(
                    configuration.getCharacterStoreCapacity(),
                    configuration.getCharacterStorePoolCapacity()
            );
            this.maxBlobSize = configuration.getMaxBlobSizeOnQuery();
            this.dumpNetworkTraffic = configuration.getDumpNetworkTraffic();
            this.circuitBreaker = circuitBreaker;
            this.sqlExecutionContext = sqlExecutionContext;
            this.sqlExecutionContext.with(DenyAllSecurityContext.INSTANCE, bindVariableService, this.rnd = configuration.getRandom());
            this.sqlExecutionContext.setSessionScoped(true);
            this.namedStatements = new Utf8SequenceObjHashMap<>(configuration.getNamedStatementCacheCapacity());
            this.pendingWriters = new ObjObjHashMap<>(configuration.getPendingWritersCacheSize());
            this.namedPortals = new Utf8SequenceObjHashMap<>(configuration.getNamedStatementCacheCapacity());
            this.binarySequenceParamsPool = new ObjectPool<>(DirectBinarySequence::new, configuration.getBinParamCountCapacity());
            this.metrics = engine.getMetrics();
            this.tasCache = tasCache;
            this.entryPool = new ObjectStackPool<>(() -> new PGPipelineEntry(engine, tasCache), configuration.getPipelineCapacity());
            final boolean enableInsertCache = configuration.isInsertCacheEnabled();
            final int insertBlockCount = enableInsertCache ? configuration.getInsertCacheBlockCount() : 1;
            final int insertRowCount = enableInsertCache ? configuration.getInsertCacheRowCount() : 1;
            this.taiCache = new SimpleAssociativeCache<>(insertBlockCount, insertRowCount);
            this.taiPool = new WeakSelfReturningObjectPool<>(TypesAndInsert::new, insertBlockCount * insertRowCount);
            this.namedStatementLimit = configuration.getNamedStatementLimit();

            this.batchCallback = new PGConnectionBatchCallback();
            FactoryProvider factoryProvider = configuration.getFactoryProvider();
            this.securityContextFactory = factoryProvider.getSecurityContextFactory();
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    public static long getLongUnsafe(long address) {
        return Numbers.bswap(Unsafe.getLong(address));
    }

    public static long getStringLengthTedious(long x, long limit) {
        // calculate length
        for (long i = x; i < limit; i++) {
            if (Unsafe.getByte(i) == 0) {
                return i;
            }
        }
        return -1;
    }

    public static long getUtf8StrSize(long x, long limit, CharSequence errorMessage, @Nullable PGPipelineEntry pe) throws PGMessageProcessingException {
        long len = Unsafe.getByte(x) == 0 ? x : getStringLengthTedious(x, limit);
        if (len > -1) {
            return len;
        }
        // we did not find 0 within message limit
        if (pe != null) {
            // report error to the pipeline entry and continue parsing messages
            pe.getErrorMessageSink().put(errorMessage);
        } else {
            LOG.error().$(errorMessage).$();
        }
        throw PGMessageProcessingException.INSTANCE;
    }

    public static void putInt(long address, int value) {
        Unsafe.putInt(address, Numbers.bswap(value));
    }

    public static void putLong(long address, long value) {
        Unsafe.putLong(address, Numbers.bswap(value));
    }

    public static void putShort(long address, short value) {
        Unsafe.putShort(address, Numbers.bswap(value));
    }

    @Override
    public void clear() {
        if (fiberTask != null) {
            fiberTask.clearTaskWait();
        }
        super.clear();

        do {
            if (pipelineCurrentEntry != null) {
                // Copies retain the blueprint's namedStatement for diagnostics, so release
                // copies here; original named statements and portals are released below.
                if (pipelineCurrentEntry.isCopy() || (!pipelineCurrentEntry.isPreparedStatement() && !pipelineCurrentEntry.isPortal())) {
                    releaseToPool(pipelineCurrentEntry);
                }
            }
        } while ((pipelineCurrentEntry = pipeline.poll()) != null);

        // clear named statements and named portals
        freePipelineEntriesFrom(namedStatements, true);
        freePipelineEntriesFrom(namedPortals, false);
        if (unnamedPortal != null) {
            final PGPipelineEntry portal = unnamedPortal;
            unnamedPortal = null;
            releaseToPool(portal);
        }
        while (pendingReleaseEntries.size() > 0) {
            final PGPipelineEntry deferred = pendingReleaseEntries.getLast();
            pendingReleaseEntries.remove(pendingReleaseEntries.size() - 1);
            deferred.clearPendingRelease();
            if (!deferred.isBorrowed()) {
                releaseToPool(deferred);
            } else {
                deferred.close();
                if (deferred.markReleasedToPool()) {
                    entryPool.release(deferred);
                }
            }
        }

        unnamedStatementCompiledEngine = null;
        unnamedStatementQueryEngine = null;
        unnamedStatementSql = null;
        unnamedParameterTypes.clear();
        this.recvBuffer = Unsafe.free(recvBuffer, recvBufferSize, MemoryTag.NATIVE_PGW_CONN);
        this.sendBuffer = this.sendBufferPtr = this.sendBufferLimit = Unsafe.free(sendBuffer, sendBufferSize, MemoryTag.NATIVE_PGW_CONN);
        responseUtf8Sink.bookmarkPtr = sendBufferPtr;

        prepareForNewQuery();
        clearRecvBuffer();
        clearWriters();
        // Clear every field, even if already cleaned to be on the safe side.
        Misc.clear(bindVariableTypes);
        Misc.clear(sqlTextCharacterStore);
        Misc.clear(bindVariableValuesCharacterStore);
        Misc.clear(circuitBreaker);
        Misc.clear(responseUtf8Sink);
        Misc.clear(pendingWriters);
        Misc.clear(authenticator);
        if (sqlExecutionContext != null) {
            sqlExecutionContext.setQueryEngine(engine.getConfiguration().getSqlQueryEngine());
        }
        Misc.clear(bindVariableService);
        bufferRemainingOffset = 0;
        bufferRemainingSize = 0;
        freezeRecvBuffer = false;
        resumeCallback = null;
        tlsSessionStarting = false;
        totalReceived = 0;
        transactionState = IMPLICIT_TRANSACTION;
        entryPool.resetCapacity();
        bindingServiceConfiguredFor = null;
    }

    public void clearWriters() {
        if (pendingWriters != null) {
            rollbackAndClosePendingWriters();
            pendingWriters.clear();
        }
    }

    @Override
    public void close() {
        // We're about to close the context, so no need to return pending factory to cache.
        clear();
        if (sqlExecutionContext != null) {
            sqlExecutionContext.with(DenyAllSecurityContext.INSTANCE, null, null, -1, null);
        }
        authenticator = Misc.free(authenticator);
        taiCache = Misc.free(taiCache);

        // assert is intentionally commented out. uncomment if you suspect a PGPipelineEntry leak and run all tests
        // do not forget to remove entryPool.clear() from clear()
        // assert entryPool.getPos() == 0 : "possible resource leak detected, not all entries were returned to pool [pos=" + entryPool.getPos() + ']';
    }

    @Override
    public TableWriterAPI getTableWriterAPI(TableToken tableToken, @NotNull String lockReason) {
        final int index = pendingWriters.keyIndex(tableToken);
        if (index < 0) {
            return pendingWriters.valueAt(index);
        }
        return engine.getTableWriterAPI(tableToken, lockReason);
    }

    @Override
    public TableWriterAPI getTableWriterAPI(CharSequence tableName, @NotNull String lockReason) {
        return getTableWriterAPI(engine.verifyTableName(tableName), lockReason);
    }

    @Override
    public boolean hasPendingWriter(TableToken tableToken, TableWriterAPI writer) {
        return pendingWriters.get(tableToken) == writer
                || pendingWriters.get(writer.getTableToken()) == writer;
    }

    public NetworkSqlExecutionCircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    /**
     * Lazily creates the per-connection fiber task. The task follows this context's
     * pooled lifecycle: recycled together, reopened by the dispatch job when a new
     * connection incarnation finds its gate terminal.
     */
    public PGConnectionFiberTask getFiberTask(IODispatcher<PGConnectionContext> dispatcher, Metrics metrics) {
        if (fiberTask == null) {
            fiberTask = new PGConnectionFiberTask(this, dispatcher, metrics, engine.getTimerShards());
        }
        return fiberTask;
    }

    public void handleClientOperation(int operation) throws Exception {
        assert authenticator != null;

        try {
            handleTlsRequest();
            if (tlsSessionStarting) {
                flushRemainingBuffer();
                tlsSessionStarting = false;
                try {
                    socket.startTlsSession(null);
                } catch (TlsSessionInitFailedException e) {
                    LOG.error().$("failed to create new TLS session").$((Throwable) e).$();
                    throw PGMessageProcessingException.INSTANCE;
                }
                // Start listening for read.
                throw PeerIsSlowToWriteException.INSTANCE;
            }
            handleAuthentication();
        } catch (PeerDisconnectedException | PeerIsSlowToReadException | PeerIsSlowToWriteException e) {
            // BAU, not error metric
            throw e;
        } catch (PGMessageProcessingException bpe) {
            shutdownSocketGracefully();
            throw bpe; // request disconnection
        } catch (Throwable th) {
            metrics.pgWireMetrics().getErrorCounter().inc();
            throw th;
        }

        flushRemainingBuffer();
        if (resumeCallback != null) {
            if (fiberTask != null) {
                final PGPipelineEntry nextExec = nextResumeExecutableEntry();
                if (nextExec != null) {
                    if (nextExec.hasBatchCursor()) {
                        try {
                            if (nextExec.isInlineBatchCursorReady()) {
                                fiberTask.checkQueryHostForInline(engine);
                            } else if (fiberTask.deferQueryProcessing(engine)) {
                                return;
                            }
                        } catch (QueryHostUnavailableException e) {
                            failPendingQueryHostWork(e);
                        }
                    } else if (nextExec.hasLegacyCursor() && fiberTask.returnQueryProcessingToHome()) {
                        return;
                    }
                }
            }
            if (pipelineCurrentEntry != null) {
                pipelineCurrentEntry.resumeCursorTimer();
            }
            resumeCallback.resume();
        }

        long readOffsetBeforeParse = -1;
        // exit from this loop is via exception when either need wait to read / write from socket
        // or disconnection is detected / requested
        //noinspection InfiniteLoopStatement
        while (true) {
            // Read more from socket or throw when
            if (
                // - parsing stalls, e.g. readOffsetBeforeParse == recvBufferReadOffset
                    readOffsetBeforeParse == recvBufferReadOffset
                            // - recv buffer is empty
                            || recvBufferReadOffset == recvBufferWriteOffset
                            // - socket is signalled ready to read at the first iteration of this loop
                            || (operation == IOOperation.READ && readOffsetBeforeParse == -1)) {
                // free up recv buffer
                if (!freezeRecvBuffer) {
                    if (recvBufferReadOffset == recvBufferWriteOffset) {
                        clearRecvBuffer();
                    } else if (recvBufferReadOffset > 0) {
                        // nothing changed?
                        // shift to start
                        shiftReceiveBuffer(recvBufferReadOffset);
                    }
                }
                recv();
            }

            // Parse will update the value of recvBufferOffset upon completion of
            // logical block. We cannot count on return value because 'parse' may try to
            // respond to client and fail with exception. When it does fail we would have
            // to retry 'send' but not parse the same input again
            readOffsetBeforeParse = recvBufferReadOffset;
            try {
                if (!parseMessage(recvBuffer + recvBufferReadOffset, (int) (recvBufferWriteOffset - recvBufferReadOffset))) {
                    return;
                }
            } catch (PGMessageProcessingException e) {
                // Special handling for access control errors: to distinguish them from other parsing errors for better diagnostics
                if (!Chars.startsWith(e.getFlyweightMessage(), "Access")) {
                    LOG.error().$safe(e.getFlyweightMessage()).I$();
                } else {
                    LOG.error().$("failed to parse message [err: `").$safe(e.getFlyweightMessage()).$("`]").$();
                }
                // ignore, we are interrupting the current message processing, but have to continue processing other
                // messages
            }
        }
    }

    public void setAuthenticator(SocketAuthenticator authenticator) {
        this.authenticator = authenticator;
    }

    @Override
    public boolean isLegacyPlannerEnabled() {
        return engine.getConfiguration().isSqlLegacyPlannerEnabled();
    }

    @Override
    public void setQueryEngine(QueryEngine queryEngine) {
        sqlExecutionContext.setQueryEngine(queryEngine);
    }

    @Override
    public void setSqlTimeout(long sqlTimeout) {
        if (sqlTimeout > 0) {
            circuitBreaker.setTimeout(sqlTimeout);
        }
    }

    private static long findStringEnd(long lo, long limit) {
        if (lo >= limit) {
            return -1;
        }
        return Unsafe.getByte(lo) == 0 ? lo : getStringLengthTedious(lo, limit);
    }

    private static void sendErrorResponseAndReset(PGResponseSink sink, CharSequence message) throws PeerIsSlowToReadException, PeerDisconnectedException {
        sink.put(MESSAGE_TYPE_ERROR_RESPONSE);
        long addr = sink.skipInt();
        sink.put('C');
        sink.putZ("08P01"); // protocol violation
        sink.put('M');
        sink.putZ(message);
        sink.put('S');
        sink.putZ("ERROR");
        sink.put((char) 0);
        sink.putLen(addr);
        sink.sendBufferAndReset();
    }

    private void addPipelineEntry() {
        if (pipelineCurrentEntry != null) {
            pipeline.add(pipelineCurrentEntry);
            pipelineCurrentEntry = null;
        }
    }

    private void assertBufferSize(boolean check) throws PGMessageProcessingException {
        if (check) {
            return;
        }
        // we did not find 0 within message limit
        LOG.error().$("undersized receive buffer or someone is abusing protocol [recvBufferSize=").$(recvBufferSize).$(']').$();
        throw PGMessageProcessingException.INSTANCE;
    }

    private void clearRecvBuffer() {
        recvBufferWriteOffset = 0;
        recvBufferReadOffset = 0;
    }

    private void compilePortalWithEngine(
            PGPipelineEntry portal,
            CharSequence sql,
            IntList parameterTypes,
            QueryEngine portalEngine
    ) throws PGMessageProcessingException {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        final boolean isEngineSwitched = portalEngine != previousEngine;
        if (isEngineSwitched) {
            sqlExecutionContext.setQueryEngine(portalEngine);
        }
        try {
            compilePortal(portal, sql, parameterTypes);
        } finally {
            if (isEngineSwitched) {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        }
    }

    private void deallocateNamedStatement(Utf8Sequence statementName) {
        PGPipelineEntry pe = removeNamedStatementFromCache(statementName);
        if (pe != null) {
            pe.detachNamedStatement();
            if (unnamedPortal == pe
                    || (unnamedPortal != null
                    && (unnamedPortal.getParentPreparedStatementPipelineEntry() == pe
                    || unnamedPortal.getBorrowedFrom() == pe))) {
                retireUnnamedPortal();
            }
            if (pe != pipelineCurrentEntry && !pipeline.contains(pe)) {
                releaseToPool(pe);
            }
        }
    }

    private void doSendWithRetries(int bufferOffset, int bufferSize) throws PeerDisconnectedException, PeerIsSlowToReadException {
        int offset = bufferOffset;
        int remaining = bufferSize;

        while (remaining > 0) {
            int m = socket.send(sendBuffer + offset, Math.min(remaining, forceSendFragmentationChunkSize));
            if (m < 0) {
                LOG.info().$("disconnected on write [code=").$(m).I$();
                throw PeerDisconnectedException.INSTANCE;
            }

            dumpBuffer('<', sendBuffer + offset, m, dumpNetworkTraffic);

            remaining -= m;
            offset += m;

            if (m == 0 || forceSendFragmentationChunkSize < sendBufferSize) {
                // The socket is not ready for write, or we're simulating network fragmentation.
                break;
            }
        }

        if (remaining > 0) {
            bufferRemainingOffset = offset;
            bufferRemainingSize = remaining;
            if (pipelineCurrentEntry != null) {
                pipelineCurrentEntry.parkSqlExecutionOwner();
            }
            throw PeerIsSlowToReadException.INSTANCE;
        }
    }

    private @Nullable PGPipelineEntry firstExecutableEntry() {
        for (PGPipelineEntry entry : pipeline) {
            if (entry.isStateExec() && !entry.isError()) {
                return entry;
            }
        }
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isStateExec() && !pipelineCurrentEntry.isError()) {
            return pipelineCurrentEntry;
        }
        return null;
    }

    private void flushRemainingBuffer() throws PeerDisconnectedException, PeerIsSlowToReadException {
        if (bufferRemainingSize > 0) {
            sendBuffer(bufferRemainingOffset, bufferRemainingSize);
        }
    }

    private void freePipelineEntriesFrom(Utf8SequenceObjHashMap<PGPipelineEntry> cache, boolean isStatementClose) {
        ObjList<Utf8String> names = cache.keys();
        for (int i = 0, n = names.size(); i < n; i++) {
            PGPipelineEntry pe = cache.get(names.getQuick(i));
            pe.setStateClosed(true, isStatementClose);
            if (!pe.isBorrowed()) {
                pe.cacheIfPossible(taiCache, true);
            }
            releaseToPool(pe);
        }
        cache.clear();
    }

    @Nullable
    private Utf8Sequence getUtf8NamedPortal(long lo, long hi) {
        if (hi - lo > 0) {
            return directUtf8NamedPortal.of(lo, hi);
        }
        return null;
    }

    @Nullable
    private Utf8Sequence getUtf8NamedStatement(long lo, long hi) {
        if (hi - lo > 0) {
            return directUtf8NamedStatement.of(lo, hi);
        }
        return null;
    }

    private void handleAuthentication()
            throws PeerIsSlowToWriteException, PeerIsSlowToReadException, PGMessageProcessingException, PeerDisconnectedException {
        if (authenticator.isAuthenticated()) {
            return;
        }
        int r;
        try {
            try {
                r = authenticator.handleIO();
                if (r == SocketAuthenticator.OK) {
                    final SecurityContext securityContext = securityContextFactory.getInstance(
                            authenticator, SecurityContextFactory.PGWIRE
                    );
                    sqlExecutionContext.with(securityContext, bindVariableService, rnd, getFd(), circuitBreaker);
                    securityContext.checkEntityEnabled();
                    r = authenticator.loginOK();
                }
            } catch (CairoException e) {
                LOG.error().$("failed to authenticate [error=").$safe(e.getFlyweightMessage()).I$();
                r = authenticator.denyAccess(e.getFlyweightMessage());
            }
        } catch (AuthenticatorException e) {
            throw PeerDisconnectedException.INSTANCE;
        }
        switch (r) {
            case SocketAuthenticator.OK:
                assert authenticator.isAuthenticated();
                break;
            case SocketAuthenticator.NEEDS_READ:
                throw PeerIsSlowToWriteException.INSTANCE;
            case SocketAuthenticator.NEEDS_WRITE:
                throw PeerIsSlowToReadException.INSTANCE;
            case SocketAuthenticator.NEEDS_DISCONNECT:
                throw PeerDisconnectedException.INSTANCE;
            default:
                throw PGMessageProcessingException.INSTANCE;
        }


        // authenticator may have some non-auth data left in the buffer - make sure we don't overwrite it
        recvBufferWriteOffset = authenticator.getRecvBufPos() - recvBuffer;
        recvBufferReadOffset = authenticator.getRecvBufPseudoStart() - recvBuffer;
    }

    private void handleTlsRequest() throws PeerIsSlowToWriteException, PeerIsSlowToReadException, PGMessageProcessingException, PeerDisconnectedException {
        if (!socket.supportsTls() || tlsSessionStarting || socket.isTlsSessionStarted()) {
            return;
        }

        // This is the initial stage of communication.
        // The only message we've partially sent so far is the SSL request handling error.
        if (bufferRemainingSize > 0) {
            sendBuffer(bufferRemainingOffset, bufferRemainingSize);
            // The client received the response; shutdown the socket
            throw PGMessageProcessingException.INSTANCE;
        }

        recv();
        int expectedLen = 2 * Integer.BYTES;
        int len = (int) (recvBufferWriteOffset - recvBufferReadOffset);
        if (len < expectedLen) {
            throw PeerIsSlowToWriteException.INSTANCE;
        }
        if (len != expectedLen) {
            LOG.error().$("request SSL message expected [actualLen=").$(len).I$();
            sendErrorResponseAndReset(responseUtf8Sink, "request SSL message expected");
            throw PGMessageProcessingException.INSTANCE;
        }
        long address = recvBuffer + recvBufferReadOffset;
        int msgLen = getIntUnsafe(address);
        recvBufferReadOffset += Integer.BYTES;
        address += Integer.BYTES;
        if (msgLen != expectedLen) {
            LOG.error().$("unexpected request SSL message [msgLen=").$(msgLen).I$();
            sendErrorResponseAndReset(responseUtf8Sink, "unexpected request SSL message");
            throw PGMessageProcessingException.INSTANCE;
        }
        int request = getIntUnsafe(address);
        recvBufferReadOffset += Integer.BYTES;
        if (request != SSL_REQUEST) {
            LOG.error().$("unexpected request SSL message [request=").$(msgLen).I$();
            sendErrorResponseAndReset(responseUtf8Sink, "unexpected request SSL message");
            throw PGMessageProcessingException.INSTANCE;
        }
        // tell the client that SSL is supported
        responseUtf8Sink.put(MESSAGE_TYPE_SSL_SUPPORTED_RESPONSE);
        tlsSessionStarting = true;
        responseUtf8Sink.sendBufferAndReset();
    }

    // Returns the insert cache key of the SQL text, which the pipeline entry remembers, so that a cached insert
    // returns to the key it came from.
    private CharSequence insertCacheKey(PGPipelineEntry entry, CharSequence sqlText) {
        return entry.getSelectCacheKey().of(sqlExecutionContext).insertKey(sqlText);
    }

    private void lookupPipelineEntryForNamedPortal(@Nullable Utf8Sequence namedPortal, boolean isExecute) throws PGMessageProcessingException {
        if (namedPortal != null) {
            PGPipelineEntry pe = namedPortals.get(namedPortal);
            if (pe == null) {
                throw msgKaput()
                        .put(" portal does not exist [name=").put(namedPortal).put(']');
            }

            replaceCurrentPipelineEntryForPortal(pe, false, isExecute);
        } else if (unnamedPortal != null) {
            replaceCurrentPipelineEntryForPortal(unnamedPortal, true, isExecute);
        } else if (pipelineCurrentEntry != null && pipelineCurrentEntry.isPreparedStatement() && !pipelineCurrentEntry.isStateClosed()) {
            // Preserve compatibility with Describe('S', stmt) followed by Execute("") / Describe('P', "").
            return;
        } else {
            if (pipelineCurrentEntry != null) {
                if (pipelineCurrentEntry.isDirty()) {
                    addPipelineEntry();
                } else {
                    releaseToPoolIfAbandoned(pipelineCurrentEntry);
                    pipelineCurrentEntry = null;
                }
            }
            throw msgKaput().put(isExecute ? "spurious execute message" : "spurious describe message received");
        }
    }

    private void lookupPipelineEntryForNamedStatement(long lo, long hi) throws PGMessageProcessingException {
        @Nullable Utf8Sequence namedStatement = getUtf8NamedStatement(lo, hi);
        if (namedStatement != null) {
            PGPipelineEntry pe = namedStatements.get(namedStatement);
            if (pe == null) {
                throw msgKaput()
                        .put("statement or portal does not exist [name=").put(namedStatement).put(']');
            }

            replaceCurrentPipelineEntry(pe);
        } else if (unnamedStatementSql == null) {
            throw msgKaput().put("received a Bind message without a matching Parse");
        } else if (pipelineCurrentEntry == null || pipelineCurrentEntry.isPortal()
                || pipelineCurrentEntry.isPreparedStatement() || pipelineCurrentEntry.getSqlText() != unnamedStatementSql) {
            if (pipelineCurrentEntry != null && pipelineCurrentEntry.isDirty()) {
                addPipelineEntry();
            } else {
                releaseToPoolIfAbandoned(pipelineCurrentEntry);
            }
            pipelineCurrentEntry = entryPool.next();
            compilePortalWithEngine(
                    pipelineCurrentEntry,
                    unnamedStatementSql,
                    unnamedParameterTypes,
                    unnamedStatementQueryEngine != null ? unnamedStatementQueryEngine : sqlExecutionContext.getQueryEngine()
            );
        }
    }

    private void msgBind(long lo, long msgLimit) throws PGMessageProcessingException {
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isError()) {
            return;
        }

        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isSuspended() && !pipelineCurrentEntry.isPortal()) {
            pipelineCurrentEntry.closeSuspendedCursor();
        }
        if (pipelineCurrentEntry != null && (pipelineCurrentEntry.isStateExec() || pipelineCurrentEntry.isStateClosed())) {
            // this is the sequence of B/E/B/E where B starts a new pipeline entry
            pipeline.add(pipelineCurrentEntry);
            pipelineCurrentEntry = null;
        }

        // portal name
        long hi = getUtf8StrSize(lo, msgLimit, "bad portal name length (bind)", pipelineCurrentEntry);
        Utf8Sequence namedPortal = getUtf8NamedPortal(lo, hi);
        // named statement
        lo = hi + 1;
        hi = getUtf8StrSize(lo, msgLimit, "bad prepared statement name length [msgType='B']", pipelineCurrentEntry);

        lookupPipelineEntryForNamedStatement(lo, hi);

        // Past this point the pipeline entry must not be null.
        // If it is - this means back-to-back "bind" messages were received with no prepared statement name.
        if (pipelineCurrentEntry == null) {
            throw msgKaput().put("received a Bind message without a matching Parse");
        }

        if (pipelineCurrentEntry.isSuspended() && !pipelineCurrentEntry.isPortal()) {
            // Symmetric to the pre-lookup check above. The lookup may have re-introduced
            // a named entry whose cursor was retained from a previous suspended Execute
            // (e.g., a Close-S of an unrelated statement landed in between, intentionally
            // preserving the suspended cursor; an intervening Sync then nulled
            // pipelineCurrentEntry, so the pre-lookup guard could not see it). A new
            // Bind always starts a fresh execution, so the prior cursor must be freed.
            pipelineCurrentEntry.closeSuspendedCursor();
        }

        sqlExecutionContext.reset();
        processBind(hi, msgLimit, namedPortal);
    }

    private void compilePortal(PGPipelineEntry portal, CharSequence sql, IntList parameterTypes) throws PGMessageProcessingException {
        portal.getParseParameterTypes().addAll(parameterTypes);
        final TypesAndSelect select = tasCache.poll(selectCacheKey(portal, sql), TypesAndSelect::acquireShared);
        if (select != null) {
            if (portal.msgParseReconcileParameterTypes(select)) {
                portal.ofCachedSelect(sql, select);
                return;
            }
            select.close();
        }
        if (!circuitBreaker.isTimerSet()) {
            circuitBreaker.resetTimer();
        }
        portal.compileNewSQL(sql, engine, sqlExecutionContext, taiPool, false);
    }

    private void processBind(long hi, long msgLimit, Utf8Sequence namedPortal) throws PGMessageProcessingException {
        // Validate the portal name and entire Bind payload before cloning/registering a portal
        // or mutating bind state on pipelineCurrentEntry, so a rejected Bind cannot leave a
        // broken portal in namedPortals or corrupt a named statement's bind state.
        int namedPortalIndex = -1;
        if (namedPortal != null) {
            namedPortalIndex = namedPortals.keyIndex(namedPortal);
            if (namedPortalIndex < 0) {
                throw msgKaput().put("portal already exists [namedPortal=").put(namedPortal).put(']');
            }
        }

        // Parameter format count. These formats are BigEndian unsigned 16-bit values,
        // each format code is 0 (text) or 1 (binary). Meaning that parameter values in the
        // bind message are provided either as text or binary.
        final long parameterFormatCodeCountLo = hi + 1;
        final int parameterFormatCodeCount = pipelineCurrentEntry.getUnsignedShort(
                parameterFormatCodeCountLo,
                msgLimit,
                "could not read parameter format code count"
        );
        final long parameterFormatCodesLo = parameterFormatCodeCountLo + Short.BYTES;

        final long parameterValueCountLo = parameterFormatCodesLo + (long) parameterFormatCodeCount * Short.BYTES;
        final int parameterValueCount = pipelineCurrentEntry.getUnsignedShort(
                parameterValueCountLo,
                msgLimit,
                "could not read parameter value count"
        );

        final long parameterValuesLo = parameterValueCountLo + Short.BYTES;
        final long parameterValueAreaSize = pipelineCurrentEntry.msgBindComputeParameterValueAreaSize(
                parameterValuesLo,
                msgLimit,
                parameterValueCount
        );

        final long columnFormatCodeCountLo = parameterValuesLo + parameterValueAreaSize;
        final int columnFormatCodeCount = pipelineCurrentEntry.getUnsignedShort(
                columnFormatCodeCountLo,
                msgLimit,
                "could not read result set column format codes"
        );
        final long columnFormatCodesLo = columnFormatCodeCountLo + Short.BYTES;
        if ((long) columnFormatCodeCount * Short.BYTES > msgLimit - columnFormatCodesLo) {
            throw msgKaput().put("invalid result set format code count [value=").put(columnFormatCodeCount).put(']');
        }

        // "bind" is asking us to create portal. We take the conservative approach and assume
        // that the prepared statement and the portal can be interleaved in the pipeline. For that
        // not to fail, these have to be separate factories and pipeline entries
        Utf8String immutableNamedPortal = null;
        PGPipelineEntry parentPreparedStatement = null;
        if (namedPortal != null) {
            LOG.info().$("create portal [name=").$(namedPortal).I$();
            // intern the name of the portal, the name will be cached in a list
            immutableNamedPortal = Utf8String.newInstance(namedPortal);

            // the current pipeline entry could either be named or unnamed
            // we only have to clone the named entries, in case they are interleaved in the
            // pipelines.
            if (pipelineCurrentEntry.isPreparedStatement()) {
                // the pipeline is named, and we must not attempt to reuse it
                // as the portal, so we are making a new entry
                PGPipelineEntry pe = entryPool.next();
                try {
                    compilePortalWithEngine(
                            pe,
                            pipelineCurrentEntry.getSqlText(),
                            pipelineCurrentEntry.getParseParameterTypes(),
                            pipelineCurrentEntry.getSelectCacheKey().getQueryEngine()
                    );
                } catch (PGMessageProcessingException error) {
                    final PGMessageProcessingException failure = msgKaput().put(error.getFlyweightMessage());
                    pipelineCurrentEntry.setErrorMessagePosition(pe.getErrorMessagePosition());
                    releaseToPool(pe);
                    throw failure;
                } catch (Throwable th) {
                    releaseToPool(pe);
                    throw th;
                }

                parentPreparedStatement = pipelineCurrentEntry;
                pe.setParentPreparedStatement(parentPreparedStatement);
                pe.copyStateFrom(parentPreparedStatement);
                parentPreparedStatement.clearState();
                pipelineCurrentEntry = pe;
            }
        }

        pipelineCurrentEntry.setStateBind(true);
        pipelineCurrentEntry.msgBindCopyParameterFormatCodes(
                parameterFormatCodesLo,
                msgLimit,
                parameterFormatCodeCount,
                parameterValueCount
        );
        // Copy parameter values to the pipeline's arena using the pre-validated area size.
        pipelineCurrentEntry.msgBindCopyParameterValuesArea(
                parameterValuesLo,
                msgLimit,
                parameterValueAreaSize,
                parameterValueCount
        );
        pipelineCurrentEntry.msgBindCopySelectFormatCodes(columnFormatCodesLo, msgLimit, columnFormatCodeCount);

        if (namedPortal != null) {
            if (parentPreparedStatement != null) {
                // Keep the reference to the portal name on the prepared statement so closing the
                // prepared statement also closes all of its bound portals.
                parentPreparedStatement.bindPortalName(immutableNamedPortal);
            }
            // else: portal is being created from an unnamed "parse" message, so we can use the
            // current entry as the portal
            pipelineCurrentEntry.setNamedPortal(true, immutableNamedPortal);
            namedPortals.putAt(namedPortalIndex, immutableNamedPortal, pipelineCurrentEntry);
        } else {
            if (unnamedPortal != null && unnamedPortal != pipelineCurrentEntry) {
                retireUnnamedPortal();
            }
            unnamedPortal = pipelineCurrentEntry;
        }
    }

    private void msgClose(long lo, long msgLimit) throws PGMessageProcessingException {
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isError()) {
            return;
        }
        // 'close' message can either:
        // - close the named entity, portal or statement
        final byte type = Unsafe.getByte(lo);
        PGPipelineEntry lookedUpPipelineEntry;
        boolean isStatementClose = false;
        switch (type) {
            case 'S':
                // invalid statement names are allowed (as noop)
                // Closing statement also closes all bound portals.
                lo = lo + 1;
                final long hi = getUtf8StrSize(lo, msgLimit, "bad prepared statement name length", pipelineCurrentEntry);
                if (lo == hi) {
                    unnamedStatementCompiledEngine = null;
                    unnamedStatementQueryEngine = null;
                    unnamedStatementSql = null;
                    unnamedParameterTypes.clear();
                    if (unnamedPortal != null && !unnamedPortal.isPreparedStatement() && unnamedPortal.getParentPreparedStatementPipelineEntry() == null) {
                        retireUnnamedPortal();
                    }
                }
                lookedUpPipelineEntry = removeNamedStatementFromCache(getUtf8NamedStatement(lo, hi));
                isStatementClose = true;
                break;
            case 'P':
                lo = lo + 1;
                final long high = getUtf8StrSize(lo, msgLimit, "bad prepared portal name length (close)", pipelineCurrentEntry);
                final Utf8Sequence portalName = getUtf8NamedPortal(lo, high);
                if (portalName == null) {
                    retireUnnamedPortal();
                    lookedUpPipelineEntry = null;
                } else {
                    lookedUpPipelineEntry = removeNamedPortalFromCache(portalName);
                }
                break;
            default:
                throw msgKaput().put("invalid type for close message [type=").put(type).put(']');
        }

        if (lookedUpPipelineEntry != null) {
            if (isStatementClose) {
                lookedUpPipelineEntry.detachNamedStatement();
                if (unnamedPortal == lookedUpPipelineEntry
                        || (unnamedPortal != null
                        && (unnamedPortal.getParentPreparedStatementPipelineEntry() == lookedUpPipelineEntry
                        || unnamedPortal.getBorrowedFrom() == lookedUpPipelineEntry))) {
                    retireUnnamedPortal();
                }
            }
            lookedUpPipelineEntry.detachPortal();
            if (lookedUpPipelineEntry != pipelineCurrentEntry && !pipeline.contains(lookedUpPipelineEntry)) {
                if (!lookedUpPipelineEntry.isBorrowed()) {
                    if (lookedUpPipelineEntry.isSuspended()) {
                        lookedUpPipelineEntry.closeSuspendedCursor();
                    }
                    lookedUpPipelineEntry.cacheIfPossible(taiCache, !lookedUpPipelineEntry.isError());
                }
                releaseToPool(lookedUpPipelineEntry);
            }
        }

        // Always emit CloseComplete on a dedicated entry so an already-queued statement or portal
        // is never re-activated as pipelineCurrentEntry or released twice during sync.
        if (pipelineCurrentEntry != null) {
            if (pipelineCurrentEntry.isDirty()) {
                addPipelineEntry();
            } else {
                releaseToPoolIfAbandoned(pipelineCurrentEntry);
                pipelineCurrentEntry = null;
            }
        }
        pipelineCurrentEntry = entryPool.next();
        pipelineCurrentEntry.setStateClosed(true, isStatementClose);
    }

    private void msgDescribe(long lo, long msgLimit) throws PGMessageProcessingException {
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isError()) {
            return;
        }

        // 'S' = statement name
        // 'P' = portal name
        // followed by the name, which can be NULL, typically with 'P'
        boolean isPortal = Unsafe.getByte(lo) == 'P';
        final long hi = getUtf8StrSize(lo + 1, msgLimit, "bad prepared statement name length (describe)", pipelineCurrentEntry);
        if (isPortal) {
            lookupPipelineEntryForNamedPortal(getUtf8NamedPortal(lo + 1, hi), false);
        } else {
            lookupPipelineEntryForNamedStatement(lo + 1, hi);
        }

        // some defensive code to have predictable behaviour
        // when dealing with spurious "describe" messages, for which we do not have
        // a pipeline entry

        if (pipelineCurrentEntry == null) {
            throw msgKaput().put("spurious describe message received");
        }

        pipelineCurrentEntry.setStateDesc(isPortal ? PGPipelineEntry.SYNC_DESC_ROW_DESCRIPTION : PGPipelineEntry.SYNC_DESC_PARAMETER_DESCRIPTION);
    }

    private void msgExecute(long lo, long msgLimit, boolean isDeferRecompile) throws PGMessageProcessingException {
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isError()) {
            return;
        }

        final long hi = getUtf8StrSize(lo, msgLimit, "bad portal name length (execute)", pipelineCurrentEntry);
        lookupPipelineEntryForNamedPortal(getUtf8NamedPortal(lo, hi), true);

        if (pipelineCurrentEntry == null) {
            throw msgKaput().put("spurious execute message");
        }

        lo = hi + 1;
        pipelineCurrentEntry.setReturnRowCountLimit(pipelineCurrentEntry.getInt(lo, msgLimit, "could not read max rows value"));
        pipelineCurrentEntry.setStateExec(true);
        if (pipelineCurrentEntry.getResumePortalTarget() != null) {
            // The target portal's earlier Execute is still queued in this pipeline;
            // syncPipeline() will resume the target portal's cursor with this limit.
            return;
        }
        try {
            if (pipelineCurrentEntry.hasSqlExecutionOwner()) {
                if (!circuitBreaker.isCancelled()) {
                    circuitBreaker.resetTimer();
                }
                pipelineCurrentEntry.resumeSqlExecutionOwner();
            } else {
                pipelineCurrentEntry.beginSqlExecutionOwner(
                        pipelineCurrentEntry.getSqlText(),
                        sqlExecutionContext,
                        pipelineCurrentEntry.getSqlType()
                );
            }
        } catch (Throwable ex) {
            if (transactionState == IN_TRANSACTION) {
                transactionState = ERROR_TRANSACTION;
            }
            throw msgKaput().put(ex);
        }
        try {
            pipelineCurrentEntry.publishSqlExecutionOwner();
            sqlExecutionContext.initNow();
            bindingServiceConfiguredFor = pipelineCurrentEntry;
            updateTransactionState(pipelineCurrentEntry.msgExecute(
                    sqlExecutionContext,
                    transactionState,
                    taiPool,
                    pendingWriters,
                    this,
                    bindVariableValuesCharacterStore,
                    utf8String,
                    binarySequenceParamsPool,
                    tempSequence,
                    preparedStatementDeallocator,
                    isDeferRecompile
            ));
            if (!pipelineCurrentEntry.settleOpen(
                    sqlExecutionContext,
                    taiPool,
                    bindVariableValuesCharacterStore,
                    utf8String,
                    binarySequenceParamsPool,
                    false,
                    isDeferRecompile
            )) {
                // the connection reads no further message until the open completes
                resumeCallback = settleOpenRef;
                throw QueryPendingException.INSTANCE;
            }
        } catch (TableReferenceOutOfDateException e) {
            pipelineCurrentEntry.setStateExec(false);
            throw e;
        } finally {
            pipelineCurrentEntry.unmountSqlExecutionOwnerAfterExecute();
        }
    }

    private void settleExecutedOpen() {
        pipelineCurrentEntry.resumeSqlExecutionOwner();
        try {
            if (!pipelineCurrentEntry.settleOpen(
                    sqlExecutionContext,
                    taiPool,
                    bindVariableValuesCharacterStore,
                    utf8String,
                    binarySequenceParamsPool,
                    false,
                    false
            )) {
                throw QueryPendingException.INSTANCE;
            }
            resumeCallback = null;
        } finally {
            pipelineCurrentEntry.unmountSqlExecutionOwnerAfterExecute();
        }
    }

    private void settleSimpleOpen() throws PeerIsSlowToReadException, PeerDisconnectedException {
        pipelineCurrentEntry.resumeSqlExecutionOwner();
        try {
            if (!pipelineCurrentEntry.settleOpen(
                    sqlExecutionContext,
                    taiPool,
                    bindVariableValuesCharacterStore,
                    utf8String,
                    binarySequenceParamsPool,
                    false,
                    false
            )) {
                throw QueryPendingException.INSTANCE;
            }
            resumeCallback = null;
        } finally {
            pipelineCurrentEntry.unmountSqlExecutionOwnerAfterExecute();
        }
        msgSync();
    }

    private void retirePortal(PGPipelineEntry portal) {
        portal.detachPortal();
        if (portal != pipelineCurrentEntry && !pipeline.contains(portal)) {
            releaseToPool(portal);
        }
    }

    private void retireUnnamedPortal() {
        final PGPipelineEntry portal = unnamedPortal;
        if (portal != null) {
            unnamedPortal = null;
            if (portal.isSuspended() && !portal.isPortal() && !portal.isBorrowed()) {
                portal.closeSuspendedCursor();
            }
            if (portal != pipelineCurrentEntry && !pipeline.contains(portal)) {
                if (!portal.isBorrowed() && !portal.isPortal() && !portal.isPreparedStatement()) {
                    portal.cacheIfPossible(taiCache, !portal.isError());
                }
                releaseToPoolIfAbandoned(portal);
            }
        }
    }

    private void updateTransactionState(int next) {
        if (next == IMPLICIT_TRANSACTION && transactionState != IMPLICIT_TRANSACTION) {
            final ObjList<Utf8String> names = namedPortals.keys();
            while (names.size() > 0) {
                final PGPipelineEntry portal = removeNamedPortalFromCache(names.getLast());
                retirePortal(portal);
            }
            retireUnnamedPortal();
        }
        transactionState = next;
    }

    private void msgFlush() throws PeerIsSlowToReadException, PeerDisconnectedException {
        addPipelineEntry();
        // "The Flush message does not cause any specific output to be generated, but forces the backend to deliver any data pending in its output buffers.
        //  A Flush must be sent after any extended-query command except Sync, if the frontend wishes to examine the results of that command before issuing more commands.
        //  Without Flush, messages returned by the backend will be combined into the minimum possible number of packets to minimize network overhead."
        // some clients (asyncpg) chose not to send 'S' (sync) message
        // but instead fire 'H'. Can't wrap my head around as to why
        // query execution is so ambiguous

        resumeCallback = msgFlushRef;
        msgFlush0();
    }

    private void msgFlush0() throws PeerIsSlowToReadException, PeerDisconnectedException {
        syncPipeline();
        resumeCallback = null;
        responseUtf8Sink.sendBufferAndReset();
    }

    private void failPendingQueryHostWork(QueryHostUnavailableException failure) {
        if (transactionState == IN_TRANSACTION) {
            transactionState = ERROR_TRANSACTION;
        } else if (transactionState == IMPLICIT_TRANSACTION) {
            rollbackAndClosePendingWriters();
            pendingWriters.clear();
        }
        if (pipelineCurrentEntry == null || !pipelineCurrentEntry.isError()) {
            msgKaput().put(failure.getFlyweightMessage());
        }
        for (PGPipelineEntry entry : pipeline) {
            if (entry.isStateExec() && !entry.isError()) {
                entry.getErrorMessageSink().put(failure.getFlyweightMessage());
            }
        }
    }

    private PGMessageProcessingException msgKaput() {
        // The error message and position is to be reported to the client
        // To do that, we store message on the pipeline entry, if it exists and
        // make sure this entry is added to the pipeline (eventually)
        if (pipelineCurrentEntry == null) {
            pipelineCurrentEntry = entryPool.next();
        }
        return PGMessageProcessingException.instance(pipelineCurrentEntry);
    }

    private void msgParse(long address, long lo, long msgLimit) throws PGMessageProcessingException {
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isError()) {
            return;
        }

        // Parse message typically starts a new pipeline entry. So if there is existing one in flight
        // we have to add it to the pipeline
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isSuspended() && !pipelineCurrentEntry.isPortal()) {
            // client abandoned the unnamed portal by starting a new query
            pipelineCurrentEntry.closeSuspendedCursor();
        }
        addPipelineEntry();

        pipelineCurrentEntry = entryPool.next();

        // when processing the "parse" message we use BindVariableService to exchange bind variable types
        // between SQL compiler and the PG "parse" message processing logic. BindVariableService must not
        // be used to pass state from one message to the next. Assume that thread may be interrupted between
        // messages or processing could switch to another thread entirely.
        bindVariableService.clear();

        // mark the pipeline entry as received "parse" message
        pipelineCurrentEntry.setStateParse(true);

        // 'Parse'
        // "statement name" length
        long hi = getUtf8StrSize(lo, msgLimit, "bad prepared statement name length (parse)", pipelineCurrentEntry);

        // when statement name is present in "parse" message
        // it should be interpreted as "store" command, e.g. we store the
        // parsed SQL as short and sweet statement name.
        final Utf8Sequence namedStatement = getUtf8NamedStatement(lo, hi);
        if (namedStatement == null) {
            unnamedStatementCompiledEngine = null;
            unnamedStatementQueryEngine = null;
            unnamedStatementSql = null;
        }

        // read query text from the message
        lo = hi + 1;
        hi = getUtf8StrSize(lo, msgLimit, "bad query text length", pipelineCurrentEntry);
        final CharacterStoreEntry e = sqlTextCharacterStore.newEntry();
        if (!Utf8s.utf8ToUtf16(lo, hi, e)) {
            throw msgKaput().put("invalid UTF8 bytes in parse query");
        }

        final CharSequence inputText = e.toImmutable();
        final CharSequence utf16SqlText = namedStatement == null ? Chars.toString(inputText) : inputText;
        lo = hi + 1;
        sqlExecutionContext.reset();
        // read parameter types before we are able to compile SQL text
        // parameter values are not provided here, but we do not need them to be able to
        // parse/compile the SQL.
        // It is possible that the number of parameter types provided here is
        // different from the number of bind variables in the SQL. At this point
        // we will copy into the pipeline entry whatever was provided
        final int parameterTypeCount = pipelineCurrentEntry.getUnsignedShort(lo, msgLimit, "could not read parameter type count");

        // process parameter types
        if (parameterTypeCount > 0) {
            if (lo + Short.BYTES + parameterTypeCount * 4L > msgLimit) {
                throw msgKaput()
                        .put("could not read parameters [parameterCount=").put(parameterTypeCount)
                        .put(", offset=").put(lo - address)
                        .put(", remaining=").put(msgLimit - lo);
            }

            LOG.debug().$("params [count=").$(parameterTypeCount).I$();
            // copy argument types into the last pipeline entry
            // the entry will also maintain count of these argument types to aid
            // validation of the "bind" message.
            pipelineCurrentEntry.msgParseCopyParameterTypesFromMsg(lo + Short.BYTES, parameterTypeCount);
        }

        // At this point parameters may or may not be defined.
        // If they are defined, the pipeline entry
        // will have the supplied parameter types.

        int cachedStatus = CACHE_MISS;
        final TypesAndInsert tai = taiCache.poll(insertCacheKey(pipelineCurrentEntry, utf16SqlText));
        if (tai != null) {
            if (pipelineCurrentEntry.msgParseReconcileParameterTypes(parameterTypeCount, tai)) {
                pipelineCurrentEntry.ofCachedInsert(utf16SqlText, tai);
                cachedStatus = CACHE_HIT_INSERT_VALID;
            } else {
                // Cache miss, get rid of this entry.
                tai.close();
                cachedStatus = CACHE_HIT_INSERT_INVALID;
            }
        }

        if (cachedStatus == CACHE_MISS) {
            final TypesAndSelect tas = tasCache.poll(selectCacheKey(pipelineCurrentEntry, utf16SqlText), TypesAndSelect::acquireShared);
            if (tas != null) {
                if (pipelineCurrentEntry.msgParseReconcileParameterTypes(parameterTypeCount, tas)) {
                    pipelineCurrentEntry.ofCachedSelect(utf16SqlText, tas);
                    cachedStatus = CACHE_HIT_SELECT_VALID;
                } else {
                    tas.close();
                    cachedStatus = CACHE_HIT_SELECT_INVALID;
                }
            }
        }

        if (cachedStatus != CACHE_HIT_INSERT_VALID && cachedStatus != CACHE_HIT_SELECT_VALID) {
            if (!circuitBreaker.isTimerSet()) {
                circuitBreaker.resetTimer();
            }
            // When parameter types are not supplied we will assume that the types are STRING
            // this is done by default, when CairoEngine compiles the SQL text. Assuming we're
            // compiling the SQL from scratch.
            pipelineCurrentEntry.compileNewSQL(utf16SqlText, engine, sqlExecutionContext, taiPool, false);
        }
        if (namedStatement == null) {
            unnamedStatementQueryEngine = pipelineCurrentEntry.isEmpty()
                    ? null
                    : pipelineCurrentEntry.getSelectCacheKey().getQueryEngine();
            unnamedStatementCompiledEngine = pipelineCurrentEntry.getCompiledQueryEngine();
            unnamedStatementSql = utf16SqlText;
            unnamedParameterTypes.clear();
            unnamedParameterTypes.addAll(pipelineCurrentEntry.getParseParameterTypes());
        } else {
            msgParseCreateNamedStatement(namedStatement);
        }
    }

    private void msgParseCreateNamedStatement(Utf8Sequence namedStatement) throws PGMessageProcessingException {
        if (namedStatement != null) {
            LOG.info().$("create prepared statement [name=").$(namedStatement).I$();
            int index = namedStatements.keyIndex(namedStatement);
            if (index > -1) {
                if (namedStatements.size() == namedStatementLimit) {
                    throw msgKaput().put("client created too many named statements without closing them. it looks like a buggy client. [limit=").put(namedStatementLimit).put(']');
                }

                final Utf8String immutableNamedStatement = Utf8String.newInstance(namedStatement);
                pipelineCurrentEntry.setNamedStatement(immutableNamedStatement);
                namedStatements.putAt(index, immutableNamedStatement, pipelineCurrentEntry);
            } else {
                throw msgKaput()
                        .put("duplicate statement [name=").put(namedStatement).put(']');
            }
        }
    }

    // processes one or more queries (batch/script). "Simple Query" in PostgreSQL docs.
    private void msgQuery(long lo, long limit) throws PGMessageProcessingException, PeerIsSlowToReadException, PeerDisconnectedException {
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isError()) {
            return;
        }

        unnamedStatementCompiledEngine = null;
        unnamedStatementQueryEngine = null;
        unnamedStatementSql = null;
        retireUnnamedPortal();
        CharacterStoreEntry e = sqlTextCharacterStore.newEntry();
        if (!Utf8s.utf8ToUtf16(lo, limit - 1, e)) {
            throw msgKaput().put("invalid UTF8 bytes in parse query");
        }
        sqlExecutionContext.initNow();
        if (!circuitBreaker.isTimerSet()) {
            circuitBreaker.resetTimer();
        }
        CharSequence activeSqlText = sqlTextCharacterStore.toImmutable();
        boolean isSyncRequired = true;
        try {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiler.compileBatch(activeSqlText, sqlExecutionContext, batchCallback);
                if (pipelineCurrentEntry == null) {
                    pipelineCurrentEntry = entryPool.next();
                    pipelineCurrentEntry.ofEmpty(activeSqlText);
                    pipelineCurrentEntry.setStateExec(true);
                }
            }
            if (pipelineCurrentEntry.isOpenPending()) {
                pipelineCurrentEntry.resumeSqlExecutionOwner();
                try {
                    if (!pipelineCurrentEntry.settleOpen(
                            sqlExecutionContext,
                            taiPool,
                            bindVariableValuesCharacterStore,
                            utf8String,
                            binarySequenceParamsPool,
                            false,
                            false
                    )) {
                        isSyncRequired = false;
                        resumeCallback = settleSimpleOpenRef;
                        throw QueryPendingException.INSTANCE;
                    }
                } finally {
                    pipelineCurrentEntry.unmountSqlExecutionOwnerAfterExecute();
                }
            }
        } catch (QueryPendingException ex) {
            throw ex;
        } catch (PGMessageProcessingException ex) {
            if (transactionState == IN_TRANSACTION) {
                transactionState = ERROR_TRANSACTION;
            }
            // The exception is backed by pipelineCurrentEntry's error sink. Appending it through
            // msgKaput().put(ex) would append that sink to itself and duplicate the client message.
            throw ex;
        } catch (Throwable ex) {
            if (transactionState == IN_TRANSACTION) {
                transactionState = ERROR_TRANSACTION;
            }
            throw msgKaput().put(ex);
        } finally {
            if (isSyncRequired) {
                if (pipelineCurrentEntry != null) {
                    pipelineCurrentEntry.unmountSqlExecutionOwner();
                }
                msgSync();
            }
        }
    }

    private void msgSync() throws PeerIsSlowToReadException, PeerDisconnectedException {
        if (transactionState == IMPLICIT_TRANSACTION) {
            // implicit transactions must be committed on SYNC
            try {
                if (pipelineCurrentEntry == null) {
                    pipelineCurrentEntry = entryPool.next();
                }
                pipelineCurrentEntry.commit(pendingWriters);
            } catch (PGMessageProcessingException ignore) {
                // the failed commit will have already labelled the pipeline entry as error
                // the intent of the exception is to abort message processing, but this is sync.
                // Sync cannot be aborted. This is the method that will report an error to the client
            }
        }

        addPipelineEntry();

        // the sync0 is liable to get interrupted due to:
        // 1. network client being slow
        // 2. SQL might get paused due to data not being available yet
        // however, sync0 is reenterable and we have to call it until
        // the resume callback clears
        resumeCallback = msgSyncRef;
        msgSync0();
    }

    private void msgSync0() throws PeerIsSlowToReadException, PeerDisconnectedException {
        syncPipeline();

        // flush the buffer in case response message does not fit the buffer
        if (sendBufferLimit - sendBufferPtr < PROTOCOL_TAIL_COMMAND_LENGTH) {
            responseUtf8Sink.sendBufferAndReset();
        }
        outReadForNewQuery();
        resumeCallback = null;
        responseUtf8Sink.sendBufferAndReset();
        prepareForNewQuery();
    }

    private @Nullable PGPipelineEntry nextResumeExecutableEntry() {
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isStateExec() && !pipelineCurrentEntry.isError()) {
            return pipelineCurrentEntry;
        }
        for (PGPipelineEntry entry : pipeline) {
            if (entry.isStateExec() && !entry.isError()) {
                return entry;
            }
        }
        return null;
    }

    private void outReadForNewQuery() {
        responseUtf8Sink.put(MESSAGE_TYPE_READY_FOR_QUERY);
        responseUtf8Sink.putNetworkInt(Integer.BYTES + Byte.BYTES);
        switch (transactionState) {
            case IN_TRANSACTION:
                responseUtf8Sink.put(STATUS_IN_TRANSACTION);
                break;
            case ERROR_TRANSACTION:
                responseUtf8Sink.put(STATUS_IN_ERROR);
                break;
            default:
                responseUtf8Sink.put(STATUS_IDLE);
                break;
        }
    }

    private boolean parseMessage(
            long address,
            int len
    ) throws PGMessageProcessingException, PeerIsSlowToReadException, PeerDisconnectedException {
        // we will wait until we receive the entire header
        if (len < PREFIXED_MESSAGE_HEADER_LEN) {
            // we need to be able to read header and length
            return true;
        }

        final byte type = Unsafe.getByte(address);
        final int msgLen = getIntUnsafe(address + 1);
        LOG.debug().$("received msg [type=").$((char) type).$(", len=").$(msgLen).I$();
        if (msgLen < 1) {
            LOG.error().$("invalid message length [type=").$(type)
                    .$(", msgLen=").$(msgLen)
                    .$(", recvBufferReadOffset=").$(recvBufferReadOffset)
                    .$(", recvBufferWriteOffset=").$(recvBufferWriteOffset)
                    .$(", totalReceived=").$(totalReceived)
                    .I$();
            throw PGMessageProcessingException.INSTANCE;
        }

        // msgLen does not take into account type byte
        if (msgLen > len - 1) {
            // When this happens we need to shift our receive buffer left
            // to fit this message. Outer function will do that if we
            // just exit.
            LOG.debug().$("not enough data in buffer [expected=").$(msgLen).$(", have=").$(len).$(", recvBufferWriteOffset=").$(recvBufferWriteOffset).$(", recvBufferReadOffset=").$(recvBufferReadOffset).I$();
            return true;
        }

        final long msgLimit = address + msgLen + 1;
        final long msgLo = address + PREFIXED_MESSAGE_HEADER_LEN; // 8 is offset where name value pairs begin
        final QueryEngine messageEngine = resolveMessageQueryEngine(type, msgLo, msgLimit);
        if (fiberTask != null) {
            if (messageEngine == QueryEngine.BATCH) {
                try {
                    if (canRunMessageInline(type, msgLo, msgLimit)) {
                        fiberTask.checkQueryHostForInline(engine);
                    } else if (fiberTask.deferQueryProcessing(engine)) {
                        return false;
                    }
                } catch (QueryHostUnavailableException e) {
                    recvBufferReadOffset += msgLen + 1;
                    failPendingQueryHostWork(e);
                    if (type == 'Q' || type == 'S') {
                        msgSync();
                    } else if (type == 'H') {
                        msgFlush();
                    }
                    return true;
                }
            } else if (messageEngine == QueryEngine.LEGACY && fiberTask.returnQueryProcessingToHome()) {
                return false;
            }
        }

        // we have enough to read entire message
        final long savedReadOffset = recvBufferReadOffset;
        recvBufferReadOffset += msgLen + 1;

        // this check is exactly the same as the one run inside security context on every permission checks.
        // however, this will run even if the command to be executed does not require permission checks.
        // this is useful in case a disabled user intends to hammer the database with queries which do not require authorization.
        if (pipelineCurrentEntry == null || !pipelineCurrentEntry.isError()) {
            try {
                // this check can explode, we need to fold it into a pipeline entry
                // it has to be done after "recvBufferReadOffset" is updated to avoid infinite loop
                sqlExecutionContext.getSecurityContext().checkEntityEnabled();
            } catch (Throwable e) {
                throw msgKaput().put(e);
            }
        }


        // Message types in the order they usually come over the wire. All "msg" methods
        // are called only from here and are responsible for handling individual messages.
        // Please do not create other methods that start with "msg".

        switch (type) {
            case 'P': // parse
                msgParse(address, msgLo, msgLimit);
                break;
            case 'B': // bind
                msgBind(msgLo, msgLimit);
                break;
            case 'D': // describe
                msgDescribe(msgLo, msgLimit);
                break;
            case 'E': // execute
                try {
                    msgExecute(msgLo, msgLimit, messageEngine == QueryEngine.BATCH && fiberTask != null && !fiberTask.isOnQueryHostForInline(engine));
                } catch (TableReferenceOutOfDateException e) {
                    recvBufferReadOffset = savedReadOffset;
                    if (fiberTask != null) {
                        try {
                            if (fiberTask.deferQueryProcessing(engine)) {
                                return false;
                            }
                        } catch (QueryHostUnavailableException unavailable) {
                            recvBufferReadOffset += msgLen + 1;
                            failPendingQueryHostWork(unavailable);
                            return true;
                        }
                    }
                    recvBufferReadOffset += msgLen + 1;
                    msgExecute(msgLo, msgLimit, false);
                }
                break;
            case 'Q': // simple query
                msgQuery(msgLo, msgLimit);
                break;
            case 'S': // sync
                msgSync();
                break;
            case 'H': // flush
                msgFlush();
                break;
            case 'X': // 'Terminate'
                throw PeerDisconnectedException.INSTANCE;
            case 'C':
                // close
                msgClose(msgLo, msgLimit);
                break;
            default:
                throw msgKaput().put("unknown message [type=").put(type).put(']');
        }
        return true;
    }

    private boolean canRunMessageInline(byte type, long msgLo, long msgLimit) {
        if (pendingWriters.size() > 0) {
            return false;
        }
        return switch (type) {
            case 'B' -> {
                final PGPipelineEntry entry = peekBindEntry(msgLo, msgLimit);
                yield entry != null && entry.isInlineBatchEligible();
            }
            case 'E' -> {
                final PGPipelineEntry entry = peekExecuteEntry(msgLo, msgLimit);
                yield entry != null && entry.isInlineBatchEligible();
            }
            case 'S', 'H' -> isPendingBatchInlineReady();
            default -> false;
        };
    }

    private boolean isPendingBatchInlineReady() {
        boolean hasBatch = false;
        for (PGPipelineEntry entry : pipeline) {
            if (entry.isStateExec() && !entry.isError() && entry.getCompiledQueryEngine() == QueryEngine.BATCH) {
                if (!entry.isInlineBatchEligible()) {
                    return false;
                }
                hasBatch = true;
            }
        }
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isStateExec() && !pipelineCurrentEntry.isError()
                && pipelineCurrentEntry.getCompiledQueryEngine() == QueryEngine.BATCH) {
            if (!pipelineCurrentEntry.isInlineBatchEligible()) {
                return false;
            }
            hasBatch = true;
        }
        return hasBatch;
    }

    private @Nullable PGPipelineEntry peekBindEntry(long msgLo, long msgLimit) {
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isError()) {
            return null;
        }
        final long portalHi = findStringEnd(msgLo, msgLimit);
        if (portalHi < 0 || portalHi + 1 >= msgLimit) {
            return null;
        }
        final long stmtLo = portalHi + 1;
        final long stmtHi = findStringEnd(stmtLo, msgLimit);
        if (stmtHi < 0) {
            return null;
        }
        final Utf8Sequence namedStatement = getUtf8NamedStatement(stmtLo, stmtHi);
        if (namedStatement != null) {
            return namedStatements.get(namedStatement);
        }
        if (unnamedStatementSql != null
                && pipelineCurrentEntry != null
                && !pipelineCurrentEntry.isPortal()
                && !pipelineCurrentEntry.isPreparedStatement()
                && pipelineCurrentEntry.getSqlText() == unnamedStatementSql) {
            return pipelineCurrentEntry;
        }
        return null;
    }

    private @Nullable PGPipelineEntry peekExecuteEntry(long msgLo, long msgLimit) {
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isError()) {
            return null;
        }
        final long portalHi = findStringEnd(msgLo, msgLimit);
        if (portalHi < 0) {
            return null;
        }
        final Utf8Sequence namedPortal = getUtf8NamedPortal(msgLo, portalHi);
        return namedPortal != null ? namedPortals.get(namedPortal) : (unnamedPortal != null ? unnamedPortal : pipelineCurrentEntry);
    }

    private @Nullable QueryEngine peekBindQueryEngine(long msgLo, long msgLimit) {
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isError()) {
            return null;
        }
        final long portalHi = findStringEnd(msgLo, msgLimit);
        if (portalHi < 0 || portalHi + 1 >= msgLimit) {
            return null;
        }
        final long stmtLo = portalHi + 1;
        final long stmtHi = findStringEnd(stmtLo, msgLimit);
        if (stmtHi < 0) {
            return null;
        }
        final Utf8Sequence namedStatement = getUtf8NamedStatement(stmtLo, stmtHi);
        if (namedStatement != null) {
            final PGPipelineEntry entry = namedStatements.get(namedStatement);
            return entry == null ? null : entry.getCompiledQueryEngine();
        }
        if (unnamedStatementSql == null) {
            return null;
        }
        if (pipelineCurrentEntry != null && !pipelineCurrentEntry.isPortal()
                && !pipelineCurrentEntry.isPreparedStatement()
                && pipelineCurrentEntry.getSqlText() == unnamedStatementSql) {
            return pipelineCurrentEntry.getCompiledQueryEngine();
        }
        return unnamedStatementCompiledEngine;
    }

    private @Nullable QueryEngine peekExecuteQueryEngine(long msgLo, long msgLimit) {
        if (pipelineCurrentEntry != null && pipelineCurrentEntry.isError()) {
            return null;
        }
        final long portalHi = findStringEnd(msgLo, msgLimit);
        if (portalHi < 0) {
            return null;
        }
        final Utf8Sequence namedPortal = getUtf8NamedPortal(msgLo, portalHi);
        final PGPipelineEntry entry = namedPortal != null
                ? namedPortals.get(namedPortal)
                : (unnamedPortal != null
                   ? unnamedPortal
                   : (pipelineCurrentEntry != null && pipelineCurrentEntry.isPreparedStatement() && !pipelineCurrentEntry.isStateClosed()
                      ? pipelineCurrentEntry
                      : null));
        return entry == null ? null : entry.getCompiledQueryEngine();
    }

    private void prepareForNewQuery() {
        LOG.debug().$("prepare for new query").$();
        // Reset the connection breaker between queries so neither a prior cancel sentinel
        // (powerUpTime == MIN_VALUE) nor a stale start timestamp from an idle connection
        // can prematurely trip the next query during compilation (e.g. PIVOT IN subqueries).
        circuitBreaker.unsetTimer();
        Misc.clear(bindVariableService);
        freezeRecvBuffer = false;
        sqlExecutionContext.setCacheHit(false);
        sqlExecutionContext.containsSecret(false);
        Misc.clear(sqlTextCharacterStore);
    }

    private void releaseToPool(@NotNull PGPipelineEntry pe) {
        if (pe.isBorrowed()) {
            pe.clearState();
            if (!pe.isPendingRelease()) {
                pe.markPendingRelease();
                pendingReleaseEntries.add(pe);
            }
            return;
        }
        if (pe.markReleasedToPool()) {
            if (bindingServiceConfiguredFor == pe) {
                bindingServiceConfiguredFor = null;
            }
            if (unnamedPortal == pe) {
                unnamedPortal = null;
            }
            final PGPipelineEntry owner = pe.getBorrowedFrom();
            pe.close();
            entryPool.release(pe);
            if (owner != null && !owner.isBorrowed() && owner.isPendingRelease()) {
                final int idx = pendingReleaseEntries.indexOf(owner);
                if (idx >= 0) {
                    pendingReleaseEntries.remove(idx);
                }
                owner.clearPendingRelease();
                if (owner != pipelineCurrentEntry && owner != unnamedPortal && !pipeline.contains(owner)) {
                    if (owner.isSuspended()) {
                        owner.closeSuspendedCursor();
                    }
                    owner.cacheIfPossible(taiCache, !owner.isError());
                    releaseToPool(owner);
                }
            }
        }
    }

    private void replaceQueuedEntry(PGPipelineEntry oldEntry, PGPipelineEntry replacement) {
        for (int i = 0, n = pipeline.size(); i < n; i++) {
            final PGPipelineEntry entry = pipeline.poll();
            pipeline.add(entry == oldEntry ? replacement : entry);
        }
    }

    private PGPipelineEntry removeNamedPortalFromCache(Utf8Sequence portalName) {
        if (portalName != null) {
            final int index = namedPortals.keyIndex(portalName);
            if (index < 0) {
                PGPipelineEntry pe = namedPortals.valueAt(index);
                PGPipelineEntry peParent = pe.getParentPreparedStatementPipelineEntry();
                if (peParent != null) {
                    int parentIndex = peParent.getNamedPortals().indexOf(portalName);
                    if (parentIndex != -1) {
                        peParent.getNamedPortals().remove(parentIndex);
                    }
                }
                namedPortals.removeAt(index);
                return pe;
            }
        }
        return null;
    }

    private PGPipelineEntry removeNamedStatementFromCache(Utf8Sequence namedStatement) {
        if (namedStatement != null) {
            int index = namedStatements.keyIndex(namedStatement);
            if (index < 0) {
                PGPipelineEntry pe = namedStatements.valueAt(index);
                namedStatements.removeAt(index);
                // also remove entries for the matching portal names
                ObjList<Utf8String> portalNames = pe.getNamedPortals();
                for (int i = 0, n = portalNames.size(); i < n; i++) {
                    int portalKeyIndex = namedPortals.keyIndex(portalNames.getQuick(i));
                    if (portalKeyIndex < 0) {
                        retirePortal(namedPortals.valueAt(portalKeyIndex));
                        namedPortals.removeAt(portalKeyIndex);
                    } else {
                        // else: do not make a fuss if portal name does not exist
                        LOG.debug()
                                .$("ignoring non-existent portal [portalName=").$(portalNames.getQuick(i))
                                .$(", namedStatement=").$(namedStatement)
                                .I$();
                    }
                }
                return pe;
            }
        }
        return null;
    }

    private void replaceCurrentPipelineEntry(PGPipelineEntry nextEntry) {
        if (nextEntry == pipelineCurrentEntry) {
            return;
        }
        if (pipelineCurrentEntry != null) {
            if (pipelineCurrentEntry.isDirty()) {
                addPipelineEntry();
            } else {
                releaseToPoolIfAbandoned(pipelineCurrentEntry);
                pipelineCurrentEntry = null;
            }
        }
        // Copy if already executed or still queued in the pipeline so reordering
        // (e.g. Parse a; Parse b; Bind b; Execute; Bind a; Execute) preserves execution order.
        pipelineCurrentEntry = nextEntry.copyIfExecutedOrQueued(entryPool, pipeline.contains(nextEntry));
    }

    private void replaceCurrentPipelineEntryForPortal(PGPipelineEntry portalEntry, boolean isUnnamed, boolean isExecute) {
        if (portalEntry == pipelineCurrentEntry) {
            if (!isExecute || !portalEntry.isStateExec()) {
                return;
            }
            // Back-to-back Execute on the same portal before Sync: enqueue the first
            // Execute and create a resume delegate below so the portal keeps its cursor.
            addPipelineEntry();
        } else if (pipelineCurrentEntry != null) {
            if (pipelineCurrentEntry.isDirty()) {
                addPipelineEntry();
            } else {
                releaseToPoolIfAbandoned(pipelineCurrentEntry);
                pipelineCurrentEntry = null;
            }
        }
        if (!isExecute) {
            if (portalEntry.isStateExec() || pipeline.contains(portalEntry)) {
                pipelineCurrentEntry = portalEntry.copyForDescribe(entryPool);
            } else {
                pipelineCurrentEntry = portalEntry;
            }
            return;
        }
        if (portalEntry.isStateExec()) {
            // Earlier Execute on this portal is still queued; resume its live cursor on Sync.
            pipelineCurrentEntry = portalEntry.createPortalResumeDelegate(entryPool);
        } else if (pipeline.contains(portalEntry)) {
            // Preserve queued Parse/Bind/Describe responses in order on a stub so the portal
            // itself runs Execute and retains ownership of its live cursor and compiled resources.
            replaceQueuedEntry(portalEntry, portalEntry.copyPreExecStateOnly(entryPool));
            pipelineCurrentEntry = portalEntry;
        } else {
            pipelineCurrentEntry = portalEntry;
        }
    }

    private @Nullable QueryEngine resolveMessageQueryEngine(byte type, long msgLo, long msgLimit) {
        return switch (type) {
            case 'P', 'Q' -> {
                if (pipelineCurrentEntry != null && pipelineCurrentEntry.isError()) {
                    yield null;
                }
                yield sqlExecutionContext.getQueryEngine();
            }
            case 'B' -> peekBindQueryEngine(msgLo, msgLimit);
            case 'E' -> peekExecuteQueryEngine(msgLo, msgLimit);
            case 'S', 'H' -> {
                final PGPipelineEntry entry = firstExecutableEntry();
                yield entry == null ? null : entry.getCompiledQueryEngine();
            }
            default -> null;
        };
    }

    private void rollbackAndClosePendingWriters() {
        Throwable failure = null;
        try {
            for (ObjObjHashMap.Entry<TableToken, TableWriterAPI> pendingWriter : pendingWriters) {
                final TableWriterAPI m = pendingWriter.value;
                if (m != null) {
                    pendingWriter.value = null;
                    try {
                        m.rollback();
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailurePreferringError(failure, th);
                    } finally {
                        try {
                            Misc.free(m);
                        } catch (Throwable th) {
                            failure = Misc.foldCleanupFailurePreferringError(failure, th);
                        }
                    }
                }
            }
        } finally {
            pendingWriters.clear();
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    // Returns the select cache key of the SQL text for the current principal. The pipeline entry remembers the key,
    // so that it returns a cached statement to the same key, even when the principal changes before the statement
    // closes, e.g. by assuming a service account.
    private CharSequence selectCacheKey(PGPipelineEntry entry, CharSequence sqlText) {
        entry.getSelectCacheKey().of(sqlExecutionContext);
        return entry.selectCacheKey(sqlText);
    }

    private void shiftReceiveBuffer(long readOffsetBeforeParse) {
        final long len = recvBufferWriteOffset - readOffsetBeforeParse;
        LOG.debug().$("shift [offset=").$(readOffsetBeforeParse).$(", len=").$(len).I$();

        Vect.memmove(recvBuffer, recvBuffer + readOffsetBeforeParse, len);
        recvBufferWriteOffset = len;
        recvBufferReadOffset = 0;
    }

    private void shutdownSocketGracefully() {
        // calling close on a socket with a
        // non-empty receive kernel-buffer cause the connection to be RST and
        // the send buffer discarded and not sent

        socket.shutdown(Net.SHUT_WR); // sends a FIN packet and flushes the send buffer
        final MillisecondClock clock = engine.getConfiguration().getMillisecondClock();
        final long startTime = clock.getTicks();
        // drain the kernel receive-buffer until we either receive all data or hit the timeout
        while (true) {
            final int n = socket.recv(recvBuffer, recvBufferSize);
            // receive buffer is empty or connection is closed
            // the timeout ensures that the loop exits if all data isn't drained within the specified time limit.
            if (n <= 0 || clock.getTicks() - startTime > MALFORMED_CLIENT_READ_TIMEOUT_MILLIS) {
                break;
            }
        }
    }

    // Send responses from the pipeline entries we have accumulated so far.
    private void syncPipeline() throws PeerIsSlowToReadException, PeerDisconnectedException {
        while (pipelineCurrentEntry != null || (pipelineCurrentEntry = pipeline.poll()) != null) {
            final PGPipelineEntry resumeTarget = pipelineCurrentEntry.getResumePortalTarget();
            if (resumeTarget != null) {
                final PGPipelineEntry delegate = pipelineCurrentEntry;
                if (delegate.isError()) {
                    // Preserve any protocol error recorded on the delegate itself so ErrorResponse is emitted.
                    delegate.clearResumePortalTarget();
                } else if (resumeTarget.isSuspended()) {
                    final int resumeLimit = delegate.getReturnRowCountLimit();
                    resumeTarget.setReturnRowCountLimit(resumeLimit);
                    resumeTarget.setStateExec(true);
                    if (!circuitBreaker.isCancelled()) {
                        circuitBreaker.resetTimer();
                    }
                    pipelineCurrentEntry = resumeTarget;
                    releaseToPool(delegate);
                    continue;
                } else if (resumeTarget.isError() || resumeTarget.isPortalErroredInPipeline()) {
                    // Earlier Execute on this portal failed in this pipeline; skip subsequent resume delegates.
                    pipelineCurrentEntry = pipeline.poll();
                    releaseToPool(delegate);
                    continue;
                } else {
                    // Earlier Execute on this portal completed without suspension; emit a zero-row
                    // CommandComplete without re-executing the statement.
                    delegate.markExhaustedPortalNoop(resumeTarget);
                }
            }
            if (fiberTask != null && pipelineCurrentEntry.isStateExec() && !pipelineCurrentEntry.isError()) {
                if (pipelineCurrentEntry.hasBatchCursor()) {
                    try {
                        if (pipelineCurrentEntry.isInlineBatchCursorReady()) {
                            fiberTask.checkQueryHostForInline(engine);
                        } else if (fiberTask.deferQueryProcessing(engine)) {
                            throw PeerIsSlowToReadException.INSTANCE;
                        }
                    } catch (QueryHostUnavailableException e) {
                        failPendingQueryHostWork(e);
                    }
                } else if (pipelineCurrentEntry.hasLegacyCursor() && fiberTask.returnQueryProcessingToHome()) {
                    throw PeerIsSlowToReadException.INSTANCE;
                }
            }
            // we need to store stateExec flag now
            // because syncing the entry will clear the flag
            boolean isExec = pipelineCurrentEntry.isStateExec();
            boolean isError = pipelineCurrentEntry.isError();
            boolean isClosed = pipelineCurrentEntry.isStateClosed();
            try {
                try {
                    pipelineCurrentEntry.mountSqlExecutionOwnerForSync();
                } catch (CairoException e) {
                    if (e.isCritical()) {
                        throw e;
                    }
                    pipelineCurrentEntry.setErrorMessagePosition(e.getPosition());
                    pipelineCurrentEntry.getErrorMessageSink().put(e.getFlyweightMessage());
                    isError = true;
                    if (transactionState == IN_TRANSACTION) {
                        transactionState = ERROR_TRANSACTION;
                    }
                }
                syncPipelineEntry();
            } finally {
                // A retained cursor means either portal suspension or a socket send that parked
                // before sync completed. In both cases stop its execution timer before releasing
                // admission. Completed and non-cursor entries have no cursor and only unmount.
                pipelineCurrentEntry.unmountSqlExecutionOwnerAfterExecute();
            }

            // we want the pipelineCurrentEntry to retain the last entry of the pipeline
            // unless this entry was already executed, closed and is an error
            // additionally, we do not want to "cacheIfPossible" the last entry, because
            // "cacheIfPossible" has side effects on the entry.

            PGPipelineEntry nextEntry = pipeline.poll();
            // A resumed sync re-enters after clearState() has reset stateExec. Keep
            // retained portals suspended even when this entry is otherwise not consumed.
            if (pipelineCurrentEntry.isSuspended()
                    && nextEntry == null
                    && !isClosed
                    && !isError) {
                if (bindingServiceConfiguredFor == pipelineCurrentEntry) {
                    bindingServiceConfiguredFor = null;
                }
                break;
            }
            if (nextEntry != null || isExec || isError || isClosed) {
                if (bindingServiceConfiguredFor == pipelineCurrentEntry) {
                    bindingServiceConfiguredFor = null;
                }
                if (pipelineCurrentEntry.isSuspended()
                        && ((!pipelineCurrentEntry.isPortal() && pipelineCurrentEntry != unnamedPortal && !pipelineCurrentEntry.isBorrowed())
                        || isError || isClosed)) {
                    pipelineCurrentEntry.closeSuspendedCursor();
                }
                if (unnamedPortal == pipelineCurrentEntry && (isExec || isError || isClosed) && !pipelineCurrentEntry.isSuspended()) {
                    unnamedPortal = null;
                }
                if (pipelineCurrentEntry != unnamedPortal && !pipelineCurrentEntry.isBorrowed()) {
                    pipelineCurrentEntry.cacheIfPossible(taiCache, !isError);
                }
                releaseToPoolIfAbandoned(pipelineCurrentEntry);
                pipelineCurrentEntry = nextEntry;
            } else {
                LOG.debug().$("pipeline entry not consumed [instance=)").$(pipelineCurrentEntry)
                        .$(", sql=").$safe(pipelineCurrentEntry.getSqlText())
                        .$(", stmt=").$safe(pipelineCurrentEntry.getNamedStatement())
                        .$(", portal=").$safe(pipelineCurrentEntry.getNamedPortal())
                        .I$();
                break;
            }
        }
        sqlTextCharacterStore.clear();
    }

    private void syncPipelineEntry() throws PeerDisconnectedException, PeerIsSlowToReadException {
        // with the sync call the existing pipeline entry will assign its own completion hooks (resume callbacks)
        while (true) {
            try {
                // we need to repopulate BindingService before sync
                // because syncing might access binding data too
                if (bindingServiceConfiguredFor != pipelineCurrentEntry && pipelineCurrentEntry.populateBindingServiceForSync(
                        sqlExecutionContext,
                        bindVariableValuesCharacterStore,
                        utf8String,
                        binarySequenceParamsPool
                )) {
                    bindingServiceConfiguredFor = pipelineCurrentEntry;
                }
                pipelineCurrentEntry.msgSync(
                        sqlExecutionContext,
                        pendingWriters,
                        responseUtf8Sink
                );
                break;
            } catch (NoSpaceLeftInResponseBufferException e) {
                responseUtf8Sink.resetToBookmark();
                if (responseUtf8Sink.sendBufferAndReset() == 0) {
                    // we did not send anything, the sync is stuck
                    responseUtf8Sink.reset();
                    pipelineCurrentEntry.getErrorMessageSink()
                            .put("not enough space in send buffer [sendBufferSize=").put(responseUtf8Sink.getSendBufferSize())
                            .put(", requiredSize=").put(Math.max(e.getBytesRequired(), 2 * responseUtf8Sink.getSendBufferSize()))
                            .put(']');
                    pipelineCurrentEntry.msgSync(
                            sqlExecutionContext,
                            pendingWriters,
                            responseUtf8Sink
                    );
                    break;
                }
            } catch (PGMessageProcessingException | SqlException e) {
                pipelineCurrentEntry.getErrorMessageSink().put(e.getMessage());
                pipelineCurrentEntry.msgSync(
                        sqlExecutionContext,
                        pendingWriters,
                        responseUtf8Sink
                );
                break;
            }
        }
    }

    static void dumpBuffer(char direction, long buffer, int len, boolean dumpNetworkTraffic) {
        if (dumpNetworkTraffic && len > 0) {
            StdoutSink.INSTANCE.put(direction);
            Net.dump(buffer, len);
        }
    }

    static int getIntUnsafe(long address) {
        return Numbers.bswap(Unsafe.getInt(address));
    }

    static short getShortUnsafe(long address) {
        return Numbers.bswap(Unsafe.getShort(address));
    }

    @Override
    protected void doInit() {
        sqlExecutionContext.with(getFd());

        // re-read recv buffer size in case the config was reloaded
        assert recvBuffer == 0;
        this.recvBufferSize = configuration.getRecvBufferSize();
        this.recvBuffer = Unsafe.malloc(recvBufferSize, MemoryTag.NATIVE_PGW_CONN);

        // re-read send buffer size in case the config was reloaded
        assert sendBuffer == 0;
        this.sendBufferSize = configuration.getSendBufferSize();
        this.sendBuffer = Unsafe.malloc(sendBufferSize, MemoryTag.NATIVE_PGW_CONN);
        this.sendBufferPtr = sendBuffer;
        this.responseUtf8Sink.bookmarkPtr = this.sendBufferPtr;
        this.sendBufferLimit = sendBuffer + sendBufferSize;

        // reinitialize the prepared statement limit - this property can be changed at runtime
        // so new connections need to pick up the new value
        this.namedStatementLimit = configuration.getNamedStatementLimit();

        authenticator.init(socket, recvBuffer, recvBuffer + recvBufferSize, sendBuffer, sendBufferLimit);
    }

    int doReceive(int remaining) {
        final long data = recvBuffer + recvBufferWriteOffset;
        final int n = socket.recv(data, remaining);
        dumpBuffer('>', data, n, dumpNetworkTraffic);
        return n;
    }

    void recv() throws PeerDisconnectedException, PeerIsSlowToWriteException, PGMessageProcessingException {
        final int remaining = (int) (recvBufferSize - recvBufferWriteOffset);

        assertBufferSize(remaining > 0);

        int n = doReceive(Math.min(forceRecvFragmentationChunkSize, remaining));
        LOG.debug().$("recv [n=").$(n).I$();
        if (n < 0) {
            LOG.info().$("disconnected on read [code=").$(n).I$();
            throw PeerDisconnectedException.INSTANCE;
        }
        if (n == 0) {
            // The socket is not ready for read.
            throw PeerIsSlowToWriteException.INSTANCE;
        }

        totalReceived += n;
        recvBufferWriteOffset += n;
    }

    void releaseToPoolIfAbandoned(PGPipelineEntry pe) {
        if (pe != null) {
            if (pe != unnamedPortal && (pe.isCopy || (!pe.isPreparedStatement() && !pe.isPortal()))) {
                releaseToPool(pe);
            } else {
                pe.clearState();
            }
        }
    }

    void sendBuffer(int offset, int size) throws PeerDisconnectedException, PeerIsSlowToReadException {
        final int n = socket.send(sendBuffer + offset, Math.min(size, forceSendFragmentationChunkSize));
        dumpBuffer('<', sendBuffer + offset, n, dumpNetworkTraffic);
        if (n < 0) {
            throw PeerDisconnectedException.INSTANCE;
        }

        if (n < size) {
            doSendWithRetries(offset + n, size - n);
        }
        sendBufferPtr = sendBuffer;
        responseUtf8Sink.bookmarkPtr = sendBufferPtr;
        bufferRemainingSize = 0;
        bufferRemainingOffset = 0;
    }

    public static class Portal implements Mutable {

        public CharSequence statementName = null;

        @Override
        public void clear() {
            statementName = null;
        }
    }

    private class PGConnectionBatchCallback implements BatchCallback {

        @Override
        public void postCompile(SqlCompiler compiler, CompiledQuery cq, CharSequence queryText) throws Exception {
            try {
                CharacterStoreEntry entry = sqlTextCharacterStore.newEntry();
                entry.put(queryText);
                pipelineCurrentEntry.ofSimpleQuery(
                        entry.toImmutable(),
                        sqlExecutionContext,
                        cq,
                        taiPool
                );
                pipelineCurrentEntry.beginSqlExecutionOwner(queryText, sqlExecutionContext, cq.getType());
                pipelineCurrentEntry.publishSqlExecutionOwner();
                updateTransactionState(pipelineCurrentEntry.msgExecute(
                        sqlExecutionContext,
                        transactionState,
                        taiPool,
                        pendingWriters,
                        PGConnectionContext.this,
                        bindVariableValuesCharacterStore,
                        utf8String,
                        binarySequenceParamsPool,
                        tempSequence,
                        preparedStatementDeallocator
                ));
                pipelineCurrentEntry.setStateExec(true);
            } finally {
                pipelineCurrentEntry.unmountSqlExecutionOwner();
            }
        }

        @Override
        public boolean preCompile(SqlCompiler compiler, CharSequence sqlText) {
            if (pipelineCurrentEntry != null && pipelineCurrentEntry.isOpenPending()) {
                // the compiler runs the statements of the query one after another, and cannot pause between them: the
                // open of the previous one completes in place before this one runs
                pipelineCurrentEntry.mountSqlExecutionOwner();
                try {
                    pipelineCurrentEntry.settleOpen(
                            sqlExecutionContext,
                            taiPool,
                            bindVariableValuesCharacterStore,
                            utf8String,
                            binarySequenceParamsPool,
                            true,
                            false
                    );
                } finally {
                    pipelineCurrentEntry.unmountSqlExecutionOwner();
                }
            }
            addPipelineEntry();
            pipelineCurrentEntry = entryPool.next();

            final TypesAndSelect tas = tasCache.poll(selectCacheKey(pipelineCurrentEntry, sqlText), TypesAndSelect::acquireShared);
            if (tas == null) {
                // cache miss -> we will compile the query for real
                return true;
            }

            if (!pipelineCurrentEntry.msgParseReconcileParameterTypes(0, tas)) {
                // this should not be possible - SIMPLE query do not have parameters.
                // so if there was a cache hit, the cached plan should not have no parameter either
                // -> msgParseReconcileParameterTypes() should always pass
                tas.close();
                return true;
            }

            CharacterStoreEntry entry = sqlTextCharacterStore.newEntry();
            entry.put(sqlText);
            try {
                pipelineCurrentEntry.beginSqlExecutionOwner(sqlText, sqlExecutionContext, tas.getSqlType());
            } catch (RuntimeException | Error e) {
                try {
                    tas.close();
                } catch (Throwable cleanupFailure) {
                    if (cleanupFailure != e) {
                        e.addSuppressed(cleanupFailure);
                    }
                }
                throw e;
            }
            try {
                pipelineCurrentEntry.ofSimpleCachedSelect(entry.toImmutable(), sqlExecutionContext, tas);
            } catch (Throwable e) {
                // a bad thing happened while we tried to use cached query
                // let's pretend we never tried and compile the query as if there was no cache
                CharSequence msg;
                if (e instanceof FlyweightMessageContainer) {
                    msg = ((FlyweightMessageContainer) e).getFlyweightMessage();
                } else {
                    msg = e.getMessage();
                }
                LOG.info().$("could not use cached select [error=").$(msg).$(']').$();
                pipelineCurrentEntry.clearState();
                tas.close();
                return true;
            }
            pipelineCurrentEntry.publishSqlExecutionOwner();
            pipelineCurrentEntry.unmountSqlExecutionOwner();
            return false; // we will not compile the query
        }
    }

    private class ResponseUtf8Sink implements PGResponseSink, Mutable {
        private long bookmarkPtr = -1;
        private int[] ryuE10;

        public ResponseUtf8Sink() {
        }

        @Override
        public void bookmark() {
            this.bookmarkPtr = sendBufferPtr;
        }

        @Override
        public void bump(int size) {
            sendBufferPtr += size;
        }

        @Override
        public void checkCapacity(long size) {
            if (sendBufferPtr + size < sendBufferLimit) {
                return;
            }
            throw NoSpaceLeftInResponseBufferException.instance(size, sendBufferLimit - sendBufferPtr, sendBufferSize);
        }

        @Override
        public void clear() {
            reset();
        }

        @Override
        public long getMaxBlobSize() {
            return maxBlobSize;
        }

        @Override
        public long getSendBufferPtr() {
            return sendBufferPtr;
        }

        @Override
        public long getSendBufferRemaining() {
            final long remaining = sendBufferLimit - sendBufferPtr - 1;
            return Math.max(0, remaining);
        }

        @Override
        public long getSendBufferSize() {
            return sendBufferSize;
        }

        @Override
        public long getWrittenBytes() {
            return sendBufferPtr - sendBuffer;
        }

        @Override
        public Utf8Sink put(@Nullable Utf8Sequence us) {
            if (us != null) {
                final int size = us.size();
                if (size > 0) {
                    checkCapacity(size);
                    Utf8s.strCpy(us, size, sendBufferPtr);
                    sendBufferPtr += size;
                }
            }
            return this;
        }

        @Override
        public Utf8Sink put(byte b) {
            checkCapacity(Byte.BYTES);
            Unsafe.putByte(sendBufferPtr++, b);
            return this;
        }

        @Override
        public void put(BinarySequence sequence) {
            final long len = sequence.length();
            if (len > maxBlobSize) {
                setNullValue();
            } else {
                checkCapacity((int) (len + Integer.BYTES));
                // when we reach here the "long" length would have to fit in response buffer
                // if it was larger than integers it would never fit into integer-bound response buffer
                putInt(sendBufferPtr, (int) len);
                sendBufferPtr += Integer.BYTES;
                for (long x = 0; x < len; x++) {
                    Unsafe.putByte(sendBufferPtr + x, sequence.byteAt(x));
                }
                sendBufferPtr += len;
            }
        }

        @Override
        public void putDirectInt(int xValue) {
            checkCapacity(Integer.BYTES);
            Unsafe.putInt(sendBufferPtr, xValue);
            sendBufferPtr += Integer.BYTES;
        }

        @Override
        public void putDirectShort(short xValue) {
            checkCapacity(Short.BYTES);
            Unsafe.putShort(sendBufferPtr, xValue);
            sendBufferPtr += Short.BYTES;
        }

        @Override
        public void putIntDirect(int value) {
            checkCapacity(Integer.BYTES);
            putIntUnsafe(0, value);
            sendBufferPtr += Integer.BYTES;
        }

        @Override
        public void putIntUnsafe(long offset, int value) {
            Unsafe.putInt(sendBufferPtr + offset, value);
        }

        @Override
        public void putLen(long start) {
            putInt(start, (int) (sendBufferPtr - start));
        }

        @Override
        public void putLenEx(long start) {
            putInt(start, (int) (sendBufferPtr - start - Integer.BYTES));
        }

        @Override
        public void putNetworkDouble(double value) {
            checkCapacity(Double.BYTES);
            Unsafe.putDouble(sendBufferPtr, Double.longBitsToDouble(Numbers.bswap(Double.doubleToLongBits(value))));
            sendBufferPtr += Double.BYTES;
        }

        @Override
        public void putNetworkFloat(float value) {
            checkCapacity(Float.BYTES);
            Unsafe.putFloat(sendBufferPtr, Float.intBitsToFloat(Numbers.bswap(Float.floatToIntBits(value))));
            sendBufferPtr += Float.BYTES;
        }

        @Override
        public void putNetworkInt(int value) {
            checkCapacity(Integer.BYTES);
            putInt(sendBufferPtr, value);
            sendBufferPtr += Integer.BYTES;
        }

        @Override
        public void putNetworkInt(long address, int value) {
            checkCapacity(address, Integer.BYTES);
            putInt(address, value);
        }

        @Override
        public void putNetworkLong(long value) {
            checkCapacity(Long.BYTES);
            putLong(sendBufferPtr, value);
            sendBufferPtr += Long.BYTES;
        }

        @Override
        public void putNetworkShort(short value) {
            checkCapacity(Short.BYTES);
            putShort(sendBufferPtr, value);
            sendBufferPtr += Short.BYTES;
        }

        @Override
        public void putNetworkShort(long address, short value) {
            checkCapacity(address, Short.BYTES);
            putShort(address, value);
        }

        @Override
        public Utf8Sink putNonAscii(long lo, long hi) {
            // Once this is actually needed, the impl would look something like:
            // final long size = hi - lo;
            // ensureCapacity(size);
            // Vect.memcpy(sendBufferPtr, lo, size);
            // sendBufferPtr += size;
            // return this;
            throw new UnsupportedOperationException();
        }

        @Override
        public int putPartial(Utf8Sequence us, int offset, int length) {
            if (length <= 0) {
                return 0;
            }
            // Write as much as we can fit in the buffer
            long available = sendBufferLimit - sendBufferPtr - 1; // -1 because checkCapacity uses < not <=
            int toWrite = (int) Math.min(length, Math.max(0, available));
            if (toWrite > 0) {
                for (int i = 0; i < toWrite; i++) {
                    Unsafe.putByte(sendBufferPtr + i, us.byteAt(offset + i));
                }
                sendBufferPtr += toWrite;
            }
            return toWrite;
        }

        @Override
        public void putZ(CharSequence value) {
            put(value);
            checkCapacity(Byte.BYTES);
            Unsafe.putByte(sendBufferPtr++, (byte) 0);
        }

        @Override
        public void reset() {
            sendBufferPtr = sendBuffer;
        }

        @Override
        public void resetToBookmark() {
            if (bookmarkPtr != -1) {
                sendBufferPtr = bookmarkPtr;
                bookmarkPtr = -1;
            }
        }

        @Override
        public void resetToBookmark(long address) {
            sendBufferPtr = address;
            bookmarkPtr = -1;
        }

        @Override
        public int[] ryuScratch() {
            if (ryuE10 == null) {
                ryuE10 = new int[1];
            }
            return ryuE10;
        }

        @Override
        public int sendBufferAndReset() throws PeerDisconnectedException, PeerIsSlowToReadException {
            int sendSize = (int) (sendBufferPtr - sendBuffer - bufferRemainingOffset);
            sendBuffer(bufferRemainingOffset, sendSize);
            responseUtf8Sink.reset();
            return sendSize;
        }

        @Override
        public void setNullValue() {
            putIntDirect(INT_NULL_X);
        }

        @Override
        public long skipInt() {
            checkCapacity(Integer.BYTES);
            long checkpoint = sendBufferPtr;
            sendBufferPtr += Integer.BYTES;
            return checkpoint;
        }

        private void checkCapacity(long address, long size) {
            if (address + size < sendBufferLimit) {
                return;
            }
            throw NoSpaceLeftInResponseBufferException.instance(size, sendBufferLimit - address, sendBufferSize);
        }
    }
}
