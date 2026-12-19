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

package io.questdb.cutlass.line.tcp;

import io.questdb.Telemetry;
import io.questdb.TelemetryEvent;
import io.questdb.TelemetryOrigin;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitFailedException;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.mp.MPSequence;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SCSequence;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.network.IODispatcher;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Pool;
import io.questdb.std.SimpleReadWriteLock;
import io.questdb.std.Utf8StringObjHashMap;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.tasks.TelemetryTask;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;
import java.util.Arrays;
import java.util.concurrent.locks.ReadWriteLock;

public class LineTcpMeasurementScheduler implements Closeable {
    private static final int DEFAULT_SHARED_JOB_COUNT = 2;
    // Tests swap this logger via reflection through LogFactory.enableGuaranteedLogging().
    @SuppressWarnings("FieldMayBeFinal")
    private static Log LOG = LogFactory.getLog(LineTcpMeasurementScheduler.class);
    private final ObjList<TableUpdateDetails>[] assignedTables;
    private final boolean autoCreateNewColumns;
    private final boolean autoCreateNewTables;
    private final MillisecondClock clock;
    private final LineTcpReceiverConfiguration configuration;
    private final MemoryMARW ddlMem = Vm.getCMARWInstance();
    private final DefaultColumnTypes defaultColumnTypes;
    private final Object deferredClosingLock = new Object();
    private final ObjList<TableUpdateDetails> deferredClosingWalTuds = new ObjList<>();
    private final CairoEngine engine;
    private volatile boolean closed;
    private volatile int deferredClosingCount;
    private final LowerCaseCharSequenceObjHashMap<TableUpdateDetails> idleTableUpdateDetailsUtf16;
    private final long[] loadByWriterThread;
    private final ObjList<NetworkIOJob> netIoJobs;
    private final Path path = new Path();
    private final MPSequence[] pubSeq;
    private final RingQueue<LineTcpMeasurementEvent>[] queue;
    private final long spinLockTimeoutMs;
    private final StringSink[] tableNameSinks;
    private final TableStructureAdapter tableStructureAdapter;
    private final ReadWriteLock tableUpdateDetailsLock = new SimpleReadWriteLock();
    private final LowerCaseCharSequenceObjHashMap<TableUpdateDetails> tableUpdateDetailsUtf16;
    private final Telemetry<TelemetryTask> telemetry;
    // appenders hold mutable scratch state and must not be shared across threads,
    // hence one appender per network IO worker, indexed by the worker id
    private final ObjList<LineWalAppender> walAppenders;
    private final long writerIdleTimeout;

    /**
     * @param dispatchers one dispatcher per worker group of {@code sharedPoolNetwork}, or null for
     *                    a scheduler whose network IO jobs need no dispatcher
     */
    public LineTcpMeasurementScheduler(
            LineTcpReceiverConfiguration lineConfiguration,
            CairoEngine engine,
            WorkerPool sharedPoolNetwork,
            @Nullable ObjList<IODispatcher<LineTcpConnectionContext>> dispatchers,
            WorkerPool sharedPoolWrite
    ) {
        try {
            this.engine = engine;
            this.telemetry = engine.getTelemetry();
            CairoConfiguration cairoConfiguration = engine.getConfiguration();
            this.configuration = lineConfiguration;
            this.clock = cairoConfiguration.getMillisecondClock();
            this.spinLockTimeoutMs = cairoConfiguration.getSpinLockTimeout();
            this.defaultColumnTypes = new DefaultColumnTypes(lineConfiguration);
            // A dedicated pool runs a network IO job on every worker. A shared pool runs at most
            // DEFAULT_SHARED_JOB_COUNT in each worker group, on the group's first workers, so that
            // every group's dispatcher has jobs to serve its connections.
            final int groupCount = dispatchers != null ? dispatchers.size() : 1;
            final boolean isDedicatedPool = lineConfiguration.getNetworkWorkerPoolConfiguration().getWorkerCount() > 0;
            final int[] groupJobCounts = new int[groupCount];
            // network IO job j runs on worker jobWorkers[j]
            final IntList jobWorkers = new IntList();
            for (int w = 0, n = sharedPoolNetwork.getWorkerCount(); w < n; w++) {
                final int g = groupCount == 1 ? 0 : sharedPoolNetwork.getGroup(w);
                if (isDedicatedPool || groupJobCounts[g] < DEFAULT_SHARED_JOB_COUNT) {
                    groupJobCounts[g]++;
                    jobWorkers.add(w);
                }
            }
            final int networkJobCount = jobWorkers.size();
            this.netIoJobs = new ObjList<>(networkJobCount);
            this.tableNameSinks = new StringSink[networkJobCount];
            for (int i = 0; i < networkJobCount; i++) {
                tableNameSinks[i] = new StringSink();
                final int worker = jobWorkers.getQuick(i);
                final IODispatcher<LineTcpConnectionContext> dispatcher = dispatchers != null
                        ? dispatchers.getQuick(groupCount == 1 ? 0 : sharedPoolNetwork.getGroup(worker))
                        : null;
                NetworkIOJob netIoJob = createNetworkIOJob(dispatcher, i);
                netIoJobs.add(netIoJob);
                sharedPoolNetwork.assign(worker, netIoJob);
                sharedPoolNetwork.freeOnExit(netIoJob);
            }

            // Worker count is set to 1 because we do not use this execution context
            // in worker threads.
            tableUpdateDetailsUtf16 = new LowerCaseCharSequenceObjHashMap<>();
            idleTableUpdateDetailsUtf16 = new LowerCaseCharSequenceObjHashMap<>();
            final int writerJobCount = getJobCount(
                    lineConfiguration.getWriterWorkerPoolConfiguration(),
                    sharedPoolWrite
            );
            loadByWriterThread = new long[writerJobCount];
            autoCreateNewTables = lineConfiguration.getAutoCreateNewTables();
            autoCreateNewColumns = lineConfiguration.getAutoCreateNewColumns();
            int maxMeasurementSize = lineConfiguration.getMaxMeasurementSize();
            int queueSize = lineConfiguration.getWriterQueueCapacity();
            long commitInterval = configuration.getCommitInterval();
            int nWriterThreads = writerJobCount;
            pubSeq = new MPSequence[nWriterThreads];
            //noinspection unchecked
            queue = new RingQueue[nWriterThreads];
            //noinspection unchecked
            assignedTables = new ObjList[nWriterThreads];
            for (int i = 0; i < nWriterThreads; i++) {
                MPSequence ps = new MPSequence(queueSize);
                pubSeq[i] = ps;

                RingQueue<LineTcpMeasurementEvent> q = new RingQueue<>(
                        (address, addressSize) -> new LineTcpMeasurementEvent(
                                address,
                                addressSize,
                                lineConfiguration.getTimestampUnit(),
                                defaultColumnTypes,
                                lineConfiguration.isStringToCharCastAllowed(),
                                lineConfiguration.getMaxFileNameLength(),
                                lineConfiguration.getAutoCreateNewColumns()
                        ),
                        getEventSlotSize(maxMeasurementSize),
                        queueSize,
                        MemoryTag.NATIVE_ILP_RSS
                );

                queue[i] = q;
                SCSequence subSeq = new SCSequence();
                ps.then(subSeq).then(ps);

                assignedTables[i] = new ObjList<>();

                final LineTcpWriterJob lineTcpWriterJob = new LineTcpWriterJob(
                        i,
                        q,
                        subSeq,
                        clock,
                        commitInterval, this, engine.getMetrics(), assignedTables[i]
                );
                sharedPoolWrite.assign(i, lineTcpWriterJob);
                sharedPoolWrite.freeOnExit(lineTcpWriterJob);
            }
            this.tableStructureAdapter = new TableStructureAdapter(
                    cairoConfiguration,
                    defaultColumnTypes,
                    configuration.getDefaultPartitionBy(),
                    cairoConfiguration.getWalEnabledDefault()
            );
            writerIdleTimeout = lineConfiguration.getWriterIdleTimeout();
            walAppenders = new ObjList<>(networkJobCount);
            for (int i = 0; i < networkJobCount; i++) {
                walAppenders.add(new LineWalAppender(
                        autoCreateNewColumns,
                        configuration.isStringToCharCastAllowed(),
                        configuration.getTimestampUnit(),
                        cairoConfiguration.getMaxFileNameLength(),
                        cairoConfiguration.getMaxSqlRecompileAttempts()
                ));
            }
        } catch (Throwable t) {
            closeResources(t);
            throw t;
        }
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(closeResources(null));
    }

    public boolean doMaintenance(
            Utf8StringObjHashMap<TableUpdateDetails> tableUpdateDetailsUtf8,
            int readerWorkerId,
            long millis
    ) {
        for (int n = 0, sz = tableUpdateDetailsUtf8.size(); n < sz; n++) {
            final Utf8String tableNameUtf8 = tableUpdateDetailsUtf8.keys().get(n);
            final TableUpdateDetails tud = tableUpdateDetailsUtf8.get(tableNameUtf8);

            if (millis - tud.getLastMeasurementMillis() >= writerIdleTimeout) {
                tableUpdateDetailsLock.writeLock().lock();
                try {
                    if (tud.getNetworkIOOwnerCount() == 1) {
                        final int writerWorkerId = tud.getWriterThreadId();
                        final long seq = getNextPublisherEventSequence(writerWorkerId);
                        if (seq > -1) {
                            LineTcpMeasurementEvent event = queue[writerWorkerId].get(seq);
                            event.createWriterReleaseEvent(tud, true);
                            tableUpdateDetailsUtf8.remove(tableNameUtf8);
                            final CharSequence tableNameUtf16 = tud.getTableNameUtf16();
                            tableUpdateDetailsUtf16.remove(tableNameUtf16);
                            idleTableUpdateDetailsUtf16.put(tableNameUtf16, tud);
                            tud.removeReference(readerWorkerId);
                            pubSeq[writerWorkerId].done(seq);
                            LOG.info().$("active table going idle [tableName=").$safe(tableNameUtf16).I$();
                        }
                        return true;
                    } else {
                        tableUpdateDetailsUtf8.remove(tableNameUtf8);
                        tud.removeReference(readerWorkerId);
                    }
                    return sz > 1;
                } finally {
                    tableUpdateDetailsLock.writeLock().unlock();
                }
            }
        }
        return false;
    }

    public void processWriterReleaseEvent(LineTcpMeasurementEvent event, int workerId) {
        tableUpdateDetailsLock.readLock().lock();
        try {
            final TableUpdateDetails tub = event.getTableUpdateDetails();
            if (tub.getWriterThreadId() != workerId) {
                return;
            }
            if (!event.getTableUpdateDetails().isWriterInError() && tableUpdateDetailsUtf16.keyIndex(tub.getTableNameUtf16()) < 0) {
                // Table must have been re-assigned to an IO thread
                return;
            }
            LOG.info()
                    .$("releasing writer, its been idle since ").$ts(tub.getLastMeasurementMillis() * 1_000)
                    .$("[tableName=").$safe(tub.getTableNameUtf16())
                    .I$();

            event.releaseWriter();
        } finally {
            tableUpdateDetailsLock.readLock().unlock();
        }
    }

    public void releaseWalTableDetails(Utf8StringObjHashMap<TableUpdateDetails> tableUpdateDetailsUtf8) {
        ObjList<Utf8String> keys = tableUpdateDetailsUtf8.keys();
        for (int n = keys.size() - 1; n > -1; --n) {
            final Utf8String tableNameUtf8 = keys.getQuick(n);
            final TableUpdateDetails tud = tableUpdateDetailsUtf8.get(tableNameUtf8);
            if (tud.isWal()) {
                tableUpdateDetailsUtf8.remove(tableNameUtf8);
            }
        }
    }

    public boolean scheduleEvent(
            SecurityContext securityContext,
            NetworkIOJob netIoJob,
            LineTcpConnectionContext ctx,
            LineTcpParser parser
    ) throws Exception {
        DirectUtf8Sequence measurementName = parser.getMeasurementName();
        TableUpdateDetails tud;
        try {
            tud = ctx.getTableUpdateDetails(measurementName);
            if (tud == null) {
                tud = netIoJob.getLocalTableDetails(measurementName);
                if (tud == null) {
                    tud = getTableUpdateDetailsFromSharedArea(securityContext, netIoJob, ctx, parser);
                }
            } else if (tud.isWriterInError() || tud.getWriter() == null
                    || (tud.isWal() && tud.getWriter().getUncommittedRowCount() == 0 && tud.isTableRenamed())) {
                TableUpdateDetails removed = ctx.removeTableUpdateDetails(measurementName);
                assert tud == removed;
                removed.close();
                tud = getTableUpdateDetailsFromSharedArea(securityContext, netIoJob, ctx, parser);
            }
        } catch (EntryUnavailableException ex) {
            // Table writer is locked or a Delta table switch is in progress.
            ctx.setTableBusy();
            if (ctx.checkTableBusyLogHysteresis()) {
                LOG.info().$("could not get table writer [tableName=").$(measurementName)
                        .$(", ex=`")
                        .$(ex.getFlyweightMessage())
                        .$("`]").$();
            }
            return true;
        } catch (TableReferenceOutOfDateException ex) {
            // Table was dropped/recreated or switched between lookup and writer acquisition; retry.
            ctx.setTableBusy();
            return true;
        } catch (CairoException ex) {
            // Table could not be created
            LOG.error().$("could not create table [tableName=").$(measurementName)
                    .$(", msg=").$safe(ex.getFlyweightMessage())
                    .$(", errno=").$(ex.getErrno())
                    .I$();
            // More details will be logged by catching thread
            throw ex;
        }

        if (tud.isWal()) {
            if (tud.getWriter() != null && !tud.isWriterInError()) {
                final TableToken tudToken = tud.getTableToken();
                if (tudToken != null && !tudToken.isDelta()) {
                    final SeqTxnTracker tracker = ((WalTableUpdateDetails) tud).getSeqTxnTracker(engine);
                    final long switchState = tracker.getDeltaTableSwitchState();
                    if (switchState != SeqTxnTracker.DELTA_SWITCH_NONE) {
                        tud = resolveSwitchingWalTud(
                                securityContext,
                                netIoJob,
                                ctx,
                                parser,
                                measurementName,
                                tud,
                                tudToken,
                                tracker,
                                switchState
                        );
                        if (tud == null) {
                            return true;
                        }
                        if (!tud.isWal()) {
                            return dispatchEvent(securityContext, netIoJob, parser, tud);
                        }
                    }
                }
                // Apply TCP backpressure once buffered Delta rows reach maxUncommittedRows while
                // the exclusive TableWriter is held (e.g. during a long ADD INDEX build), keeping
                // the network I/O worker free and preventing unbounded buffer growth or row loss.
                if (tud.getWriter() != null && !tud.isWriterInError()
                        && tud.getWriter().getUncommittedRowCount() >= tud.getMetaMaxUncommittedRows()
                        && tud.getWriter().isCommitContended(engine)) {
                    ctx.scheduleEarlyCommit(tud.getNextCommitTime());
                    ctx.setTableBusy();
                    return true;
                }
            }
            try {
                walAppenders.getQuick(netIoJob.getWorkerId()).appendToWal(securityContext, parser, tud);
                ctx.scheduleEarlyCommit(tud.getNextCommitTime());
            } catch (CommitFailedException ex) {
                if (ex.isTableDropped()) {
                    // table dropped, nothing to worry about
                    LOG.info().$("closing writer because table has been dropped (1) [table=").$(measurementName).I$();
                    tud.setWriterInError();
                    tud.releaseWriter(false);
                    // continue to next line
                    return false;
                }
                if (isTableModeTransition(ex)) {
                    if (tud.getWriter() == null || tud.getWriter().getUncommittedRowCount() == 0) {
                        LOG.info().$("evicting empty WAL writer on Delta table mode transition [table=").$(measurementName).I$();
                        evictDoomedWalWriter(ctx, measurementName, tud);
                        ctx.setTableBusy();
                        return true;
                    }
                    // The line was already appended before commitIfMaxUncommittedRowsCountReached() hit the switch.
                    // Keep buffered rows for WAL -> Delta handoff, schedule a prompt handoff commit (even when
                    // commitInterval is long), and return false to advance past this line without duplicating it.
                    final long earlyCommitAt = tud.getMillisecondClock().getTicks() + Math.min(configuration.getCommitInterval(), 50L);
                    tud.setNextCommitTime(earlyCommitAt);
                    ctx.scheduleEarlyCommit(earlyCommitAt);
                    LOG.info().$("deferring WAL commit for Delta handoff [table=").$(measurementName)
                            .$(", bufferedRows=").$(tud.getWriter().getUncommittedRowCount()).I$();
                    return false;
                }
                if (TableUpdateDetails.isCleanRowRefusal(ex.getReason())) {
                    // The table refused the sender's rows at the max-uncommitted-rows commit and rolled them back: bad
                    // data, not a writer fault, so the line that met the commit is refused like any other bad line.
                    tud.setWriterInError();
                    throw refusedLine(measurementName, ((CairoException) ex.getReason()).getFlyweightMessage());
                }
                handleWriterException(measurementName, tud, ex);
            } catch (LineProtocolException ex) {
                throw refusedLine(measurementName, ex.getFlyweightMessage());
            } catch (Throwable ex) {
                if (isTableModeTransition(ex)) {
                    if (tud.getWriter() == null || tud.getWriter().getUncommittedRowCount() == 0) {
                        LOG.info().$("evicting empty WAL writer on Delta table mode transition [table=").$(measurementName).I$();
                        evictDoomedWalWriter(ctx, measurementName, tud);
                    } else {
                        // Thrown before row append (e.g. auto addColumn raced with SET TYPE DELTA).
                        // Keep buffered rows intact for handoff and retry this line once conversion completes.
                        LOG.info().$("pausing WAL writer for Delta handoff before append [table=").$(measurementName)
                                .$(", bufferedRows=").$(tud.getWriter().getUncommittedRowCount()).I$();
                    }
                    ctx.setTableBusy();
                    return true;
                }
                handleWriterException(measurementName, tud, ex);
            }
            return false;
        }
        return dispatchEvent(securityContext, netIoJob, parser, tud);
    }

    private static Throwable chainFailure(Throwable primary, Throwable failure) {
        if (primary == null) {
            return failure;
        }
        if (failure != primary) {
            primary.addSuppressed(failure);
        }
        return primary;
    }

    private static long getEventSlotSize(int maxMeasurementSize) {
        return Numbers.ceilPow2((long) (maxMeasurementSize / 4) * (Integer.BYTES + Double.BYTES + 1));
    }

    private static int getJobCount(WorkerPoolConfiguration configuration, WorkerPool pool) {
        return configuration.getWorkerCount() > 0
                ? pool.getWorkerCount()
                : Math.min(DEFAULT_SHARED_JOB_COUNT, pool.getWorkerCount());
    }

    private static void handleWriterException(DirectUtf8Sequence measurementName, TableUpdateDetails tud, Throwable ex) {
        tud.setWriterInError();
        LogRecord logRecord;
        if (ex instanceof CairoException && !((CairoException) ex).isCritical()) {
            logRecord = LOG.error();
        } else {
            logRecord = LOG.critical();
        }
        logRecord.$("closing writer because of error [table=").$(tud.getTableNameUtf16())
                .$(", ex=").$(ex)
                .I$();
        throw CairoException.critical(0).put("could not write ILP message to WAL [tableName=").put(measurementName)
                .put(", error=").put(ex.getMessage())
                .put(']');
    }

    // A non-critical error, so that the connection logs the refused line as an error, not as a server fault.
    private static CairoException refusedLine(DirectUtf8Sequence measurementName, CharSequence error) {
        return CairoException.nonCritical().put("could not write ILP message [tableName=").put(measurementName)
                .put(", error=").put(error)
                .put(']');
    }

    private Throwable closeLocals(
            Throwable failure,
            LowerCaseCharSequenceObjHashMap<TableUpdateDetails> tudUtf16
    ) {
        if (tudUtf16 == null) {
            return failure;
        }
        try {
            final ObjList<CharSequence> tableNames = tudUtf16.keys();
            for (int n = 0, sz = tableNames.size(); n < sz; n++) {
                try {
                    final TableUpdateDetails tud = tudUtf16.get(tableNames.get(n));
                    if (tud != null) {
                        tud.closeLocals();
                    }
                } catch (Throwable th) {
                    failure = chainFailure(failure, th);
                }
            }
        } catch (Throwable th) {
            failure = chainFailure(failure, th);
        }
        try {
            tudUtf16.clear();
        } catch (Throwable th) {
            failure = chainFailure(failure, th);
        }
        return failure;
    }

    private Throwable closeResources(Throwable failure) {
        boolean isLocked = false;
        try {
            tableUpdateDetailsLock.writeLock().lock();
            isLocked = true;
            failure = closeLocals(failure, tableUpdateDetailsUtf16);
            failure = closeLocals(failure, idleTableUpdateDetailsUtf16);
        } catch (Throwable th) {
            failure = chainFailure(failure, th);
        } finally {
            if (isLocked) {
                try {
                    tableUpdateDetailsLock.writeLock().unlock();
                } catch (Throwable th) {
                    failure = chainFailure(failure, th);
                }
            }
        }

        failure = closeDeferredClosingWalTuds(failure);
        failure = Misc.freeBestEffort(failure, path);
        failure = Misc.freeBestEffort(failure, ddlMem);
        if (assignedTables != null) {
            for (int i = 0, n = assignedTables.length; i < n; i++) {
                final ObjList<TableUpdateDetails> tables = assignedTables[i];
                assignedTables[i] = null;
                failure = Misc.freeObjListBestEffort(failure, tables);
            }
        }
        if (queue != null) {
            //noinspection ForLoopReplaceableByForEach
            for (int i = 0, n = queue.length; i < n; i++) {
                final RingQueue<LineTcpMeasurementEvent> q = queue[i];
                queue[i] = null;
                failure = Misc.freeBestEffort(failure, q);
            }
        }
        failure = Misc.freeObjListBestEffort(failure, netIoJobs);
        return Misc.freeObjListBestEffort(failure, walAppenders);
    }

    private boolean dispatchEvent(
            SecurityContext securityContext,
            NetworkIOJob netIoJob,
            LineTcpParser parser,
            TableUpdateDetails tud
    ) {
        final int writerThreadId = tud.getWriterThreadId();
        long seq = getNextPublisherEventSequence(writerThreadId);
        if (seq > -1) {
            try {
                if (tud.isWriterInError() || tud.getWriter() == null) {
                    throw CairoException.critical(0).put("writer is in error or released, aborting ILP pipeline");
                }
                queue[writerThreadId].get(seq).createMeasurementEvent(securityContext, tud, parser, netIoJob.getWorkerId());
            } finally {
                pubSeq[writerThreadId].done(seq);
            }
            tud.incrementEventsProcessedSinceReshuffle();
            return false;
        }
        return true;
    }

    private TableUpdateDetails getTableUpdateDetailsFromSharedArea(
            SecurityContext securityContext,
            @NotNull NetworkIOJob netIoJob,
            @NotNull LineTcpConnectionContext ctx,
            @NotNull LineTcpParser parser
    ) {
        final DirectUtf8Sequence tableNameUtf8 = parser.getMeasurementName();
        final StringSink tableNameUtf16 = tableNameSinks[netIoJob.getWorkerId()];
        tableNameUtf16.clear();
        Utf8s.utf8ToUtf16(tableNameUtf8.lo(), tableNameUtf8.hi(), tableNameUtf16);

        TableToken walTableToken = null;
        tableUpdateDetailsLock.writeLock().lock();
        try {
            final long deadline = clock.getTicks() + spinLockTimeoutMs;
            while (true) {
                TableUpdateDetails tud;
                // check if the global cache has the table
                final int tudKeyIndex = tableUpdateDetailsUtf16.keyIndex(tableNameUtf16);
                if (tudKeyIndex < 0) {
                    // it does, which means that table is non-WAL
                    // we should not have "shared" WAL tables
                    tud = tableUpdateDetailsUtf16.valueAt(tudKeyIndex);
                } else {
                    final int status = engine.getTableStatus(path, tableNameUtf16);
                    if (status != TableUtils.TABLE_EXISTS) {
                        if (!autoCreateNewTables) {
                            throw CairoException.nonCritical()
                                    .put("table does not exist, creating new tables is disabled [table=").put(tableNameUtf16)
                                    .put(']');
                        }
                        if (!autoCreateNewColumns) {
                            throw CairoException.nonCritical()
                                    .put("table does not exist, cannot create table, creating new columns is disabled [table=").put(tableNameUtf16)
                                    .put(']');
                        }
                        // validate that parser entities do not contain NULLs
                        TableStructureAdapter tsa = tableStructureAdapter.of(tableNameUtf16, parser);
                        for (int i = 0, n = tsa.getColumnCount(); i < n; i++) {
                            final int columnType = tsa.getColumnType(i);
                            if (columnType == LineTcpParser.ENTITY_TYPE_NULL) {
                                throw CairoException.nonCritical().put("unknown column type [columnName=").put(tsa.getColumnName(i)).put(']');
                            } else if (columnType == ColumnType.DECIMAL) {
                                throw CairoException.nonCritical()
                                        .put("decimal columns cannot be created automatically [table=")
                                        .put(tableNameUtf16)
                                        .put(", columnName=")
                                        .put(tsa.getColumnName(i))
                                        .put(']');
                            }
                        }
                        engine.createTable(securityContext, ddlMem, path, true, tsa, false, TableUtils.TABLE_KIND_REGULAR_TABLE);
                    }
                    // by the time we get here, the table should exist on disk
                    // check the global idle cache - TUD can be there
                    final int idleTudKeyIndex = idleTableUpdateDetailsUtf16.keyIndex(tableNameUtf16);
                    if (idleTudKeyIndex < 0) {
                        // TUD is found in global idle cache - this meant it is non-WAL
                        tud = idleTableUpdateDetailsUtf16.valueAt(idleTudKeyIndex);
                        LOG.info().$("idle table going active [tableName=").$safe(tud.getTableNameUtf16()).I$();
                        if (tud.getWriter() == null) {
                            tud.closeNoLock();
                            // Use actual table name from the "details" to avoid case mismatches in the
                            // WriterPool. There was an error in the LineTcpReceiverFuzzTest, which helped
                            // to identify the cause
                            tud = unsafeAssignTableToWriterThread(tudKeyIndex, tud.getTableNameUtf16(), tud.getTableNameUtf8());
                        } else {
                            idleTableUpdateDetailsUtf16.removeAt(idleTudKeyIndex);
                            tableUpdateDetailsUtf16.putAt(tudKeyIndex, tud.getTableNameUtf16(), tud);
                        }
                    } else {
                        // check if table on disk is WAL
                        TableToken tableToken = engine.getTableTokenIfExists(tableNameUtf16);
                        if (tableToken == null) {
                            // someone already dropped the table
                            if (clock.getTicks() > deadline) {
                                throw CairoException.nonCritical()
                                        .put("could not create table within timeout [table=").put(tableNameUtf16)
                                        .put(", timeout=").put(spinLockTimeoutMs)
                                        .put(']');
                            }
                            continue; // go for another spin
                        }
                        // A mat view with a REFRESH LIMIT accepts direct backfill into its frozen
                        // zone, so it is the one non-TABLE kind this gate lets through.
                        if (tableToken.getType() != TableToken.Type.TABLE && !engine.isBackfillableMatView(tableToken)) {
                            throw CairoException.nonCritical()
                                    .put("cannot modify ").put(tableToken.getType().keyword()).put(" [view=")
                                    .put(tableToken.getTableName())
                                    .put(']');
                        }
                        TelemetryTask.store(telemetry, TelemetryOrigin.ILP_TCP, TelemetryEvent.ILP_RESERVE_WRITER);
                        if (engine.isWalTable(tableToken)) {
                            // Build the per-connection WAL/Delta TUD after releasing the global lock so
                            // writer admission (e.g. a pending Delta table switch) never stalls other tables.
                            walTableToken = tableToken;
                            break;
                        } else {
                            tud = unsafeAssignTableToWriterThread(tudKeyIndex, tableNameUtf16, Utf8String.newInstance(tableNameUtf8));
                        }
                    }
                }

                // tud.getTableNameUtf8() can be different case from incoming tableNameUtf8
                Utf8String key = Utf8s.equals(tud.getTableNameUtf8(), tableNameUtf8) ? tud.getTableNameUtf8() : Utf8String.newInstance(tableNameUtf8);
                netIoJob.addTableUpdateDetails(key, tud);
                return tud;
            }
        } finally {
            tableUpdateDetailsLock.writeLock().unlock();
        }
        // create WAL-oriented TUD and DON'T add it to the global cache; non-blocking admission yields
        // this ILP/TCP connection on EntryUnavailableException without stalling the I/O worker.
        final TableWriterAPI writer = engine.getTableWriterAPINonBlocking(walTableToken, "ilpTcp");
        final TableUpdateDetails tud;
        try {
            tud = new WalTableUpdateDetails(
                    engine,
                    securityContext,
                    writer,
                    defaultColumnTypes,
                    Utf8String.newInstance(tableNameUtf8),
                    netIoJob.getSymbolCachePool(),
                    configuration.getCommitInterval(),
                    true,
                    engine.getConfiguration().getMaxUncommittedRows()
            );
        } catch (Throwable th) {
            Misc.free(writer);
            throw th;
        }
        ctx.addTableUpdateDetails(Utf8String.newInstance(tableNameUtf8), tud);
        return tud;
    }

    static final int CLOSE_TUD_NOW = 0;
    static final int CLOSE_TUD_DEFERRED = 1;
    static final int CLOSE_TUD_KEEP = 2;
    private static final long DEFERRED_CLOSE_RETRY_DELAY_MS = 25L;

    private static void discardWriter(TableUpdateDetails tud) {
        tud.setWriterInError();
        tud.releaseWriter(false);
    }

    private boolean deferClosingWalTableUpdateDetails(TableUpdateDetails tud, long retryAfterMillis) {
        synchronized (deferredClosingLock) {
            if (closed) {
                return false;
            }
            tud.setNextDeferredCommitMillis(retryAfterMillis);
            deferredClosingWalTuds.add(tud);
            deferredClosingCount = deferredClosingWalTuds.size();
            return true;
        }
    }

    int prepareWalTudForClose(TableUpdateDetails tud, boolean disconnect) {
        if (!tud.isWal() || tud.getWriter() == null || tud.isWriterInError()) {
            return CLOSE_TUD_NOW;
        }
        if (!tud.getWriter().hasPendingDataToCommit()) {
            if (isDoomedWalWriter(tud)) {
                discardWriter(tud);
            }
            return CLOSE_TUD_NOW;
        }
        final TableToken token = tud.getTableToken();
        if (isDoomedWalWriter(tud)) {
            if (isTableDropped(token)) {
                discardWriter(tud);
                return CLOSE_TUD_NOW;
            }
            if (!disconnect && isDeltaTableSwitchPending(token)) {
                return CLOSE_TUD_KEEP;
            }
            if (deferClosingWalTableUpdateDetails(tud, 0L)) {
                return CLOSE_TUD_DEFERRED;
            }
            discardWriter(tud);
            return CLOSE_TUD_NOW;
        }
        if (tud.tryCommitOnClose(!isTableDropped(token))) {
            return CLOSE_TUD_NOW;
        }
        if (!disconnect) {
            return CLOSE_TUD_KEEP;
        }
        final long retryAt = token != null && token.isDelta() ? clock.getTicks() + DEFERRED_CLOSE_RETRY_DELAY_MS : 0L;
        if (deferClosingWalTableUpdateDetails(tud, retryAt)) {
            return CLOSE_TUD_DEFERRED;
        }
        // Scheduler is shutting down: release without blocking.
        tud.releaseWriter(false);
        return CLOSE_TUD_NOW;
    }

    boolean drainDeferredClosingWalTuds() {
        if (deferredClosingCount == 0) {
            return false;
        }
        final long now = clock.getTicks();
        ObjList<TableUpdateDetails> ready = null;
        synchronized (deferredClosingLock) {
            for (int i = deferredClosingWalTuds.size() - 1; i >= 0; i--) {
                final TableUpdateDetails tud = deferredClosingWalTuds.getQuick(i);
                if (now < tud.getNextDeferredCommitMillis()) {
                    continue;
                }
                final TableToken token = tud.getTableToken();
                if (token != null && !token.isDelta()) {
                    if (isDeltaTableSwitchPending(token)) {
                        // Keep waiting until WAL -> DELTA conversion finishes (including across RESUME WAL)
                        // so buffered rows can hand off instead of being dropped.
                        continue;
                    }
                    if (isTableDropped(token)) {
                        tud.setWriterInError();
                    }
                }
                // Never pre-gate Delta deferred closes on Run-pressure/write-buffer hints:
                // tryCommit(false) probes the authoritative gate and backs off via nextDeferredCommitMillis.
                deferredClosingWalTuds.remove(i);
                if (ready == null) {
                    ready = new ObjList<>();
                }
                ready.add(tud);
            }
            deferredClosingCount = deferredClosingWalTuds.size();
        }
        if (ready == null) {
            return false;
        }
        boolean closedAny = false;
        for (int i = 0, n = ready.size(); i < n; i++) {
            final TableUpdateDetails tud = ready.getQuick(i);
            boolean reDeferred = false;
            try {
                if (tud.isWriterInError()) {
                    tud.releaseWriter(false);
                } else if (tud.getWriter() != null && tud.getWriter().hasPendingDataToCommit()) {
                    final TableToken token = tud.getTableToken();
                    if (token != null && !token.isDelta() && isSwitchedToDelta(token)) {
                        final WalTableUpdateDetails newTud = handoffWalToDelta(tud, null);
                        if (newTud != null) {
                            commitOrDeferHandoffTud(newTud);
                        } else {
                            tud.releaseWriter(false);
                        }
                    } else if (!tud.tryCommitOnClose(!isTableDropped(token))) {
                        // Contended, under Run pressure, or mid-switch; re-defer with backoff.
                        if (deferClosingWalTableUpdateDetails(tud, clock.getTicks() + DEFERRED_CLOSE_RETRY_DELAY_MS)) {
                            reDeferred = true;
                            continue;
                        }
                        tud.releaseWriter(false);
                    }
                }
                closedAny = true;
            } catch (EntryUnavailableException | TableReferenceOutOfDateException retryable) {
                if (deferClosingWalTableUpdateDetails(tud, clock.getTicks() + DEFERRED_CLOSE_RETRY_DELAY_MS)) {
                    reDeferred = true;
                    continue;
                }
                tud.releaseWriter(false);
            } catch (CairoException ex) {
                tud.releaseWriter(false);
                if (!ex.isReadOnlyAccessRefusal()) {
                    LOG.error().$("could not hand off deferred WAL writer [table=").$(tud.getTableToken())
                            .$(", ex=").$((Throwable) ex).I$();
                }
            } catch (Throwable th) {
                tud.releaseWriter(false);
                LOG.error().$("could not hand off deferred WAL writer [table=").$(tud.getTableToken())
                        .$(", ex=").$(th).I$();
            } finally {
                if (!reDeferred) {
                    Misc.free(tud);
                }
            }
        }
        return closedAny;
    }

    private void commitOrDeferHandoffTud(WalTableUpdateDetails newTud) {
        if (!newTud.tryCommitOnClose(false)
                && deferClosingWalTableUpdateDetails(newTud, clock.getTicks() + DEFERRED_CLOSE_RETRY_DELAY_MS)) {
            return;
        }
        if (newTud.getWriter() != null && newTud.getWriter().hasPendingDataToCommit()) {
            newTud.releaseWriter(false);
        }
        Misc.free(newTud);
    }

    @Nullable
    private WalTableUpdateDetails handoffWalToDelta(TableUpdateDetails oldTud, @Nullable Pool<SymbolCache> symbolCachePool) {
        final TableWriterAPI oldWriter = oldTud.getWriter();
        if (!(oldWriter instanceof WalWriter walWriter) || oldWriter.getUncommittedRowCount() <= 0) {
            return null;
        }
        final TableToken updated = engine.getUpdatedTableToken(oldTud.getTableToken());
        if (updated == null || !updated.isDelta() || engine.isTableDropped(updated)) {
            return null;
        }
        if (engine.isReadOnlyMode()) {
            throw CairoException.readOnlyAccess();
        }
        final SecurityContext secCtx = oldTud.getOwnSecurityContext();
        if (secCtx != null) {
            secCtx.authorizeInsert(updated);
        }
        final TableWriterAPI deltaWriter = engine.getTableWriterAPINonBlocking(updated, "ilpTcp");
        WalTableUpdateDetails newTud = null;
        try {
            // Construct WalTableUpdateDetails BEFORE transferring rows so writer.setWriteBuffered(true)
            // executes while the Delta writer has no open transaction.
            newTud = new WalTableUpdateDetails(
                    engine,
                    secCtx,
                    deltaWriter,
                    defaultColumnTypes,
                    new Utf8String(updated.getTableName()),
                    symbolCachePool,
                    configuration.getCommitInterval(),
                    true,
                    engine.getConfiguration().getMaxUncommittedRows()
            );
            newTud.setLastMeasurementMillis(oldTud.getLastMeasurementMillis());
            newTud.setNextCommitTime(oldTud.getNextCommitTime());
            walWriter.transferUncommittedRowsTo(deltaWriter);
            discardWriter(oldTud);
            return newTud;
        } catch (Throwable th) {
            if (newTud != null) {
                newTud.releaseWriter(false);
                Misc.free(newTud);
            } else {
                Misc.free(deltaWriter);
            }
            throw th;
        }
    }

    @Nullable
    private TableUpdateDetails installOrCommitHandoff(
            LineTcpConnectionContext ctx,
            Utf8Sequence measurementName,
            TableUpdateDetails oldTud,
            WalTableUpdateDetails newTud
    ) {
        final boolean renamed = !Chars.equalsIgnoreCase(newTud.getTableToken().getTableName(), oldTud.getTableNameUtf16());
        final TableUpdateDetails removed = ctx.removeTableUpdateDetails(measurementName);
        assert oldTud == removed;
        removed.close();
        if (!renamed) {
            final Utf8String key = measurementName instanceof Utf8String existing
                    ? existing
                    : Utf8String.newInstance(measurementName);
            ctx.addTableUpdateDetails(key, newTud);
            return newTud;
        }
        commitOrDeferHandoffTud(newTud);
        return null;
    }

    @Nullable
    TableUpdateDetails handoffDoomedWalWriterForCommit(
            LineTcpConnectionContext ctx,
            Utf8String tableNameUtf8,
            TableUpdateDetails tud
    ) {
        final TableToken token = tud.getTableToken();
        if (tud.getWriter().getUncommittedRowCount() == 0 || isTableDropped(token)) {
            LOG.info().$("closing WAL writer because table is switching to Delta [table=").$(token).I$();
            discardWriter(tud);
            return null;
        }
        if (isDeltaTableSwitchPending(token)) {
            return null;
        }
        try {
            final WalTableUpdateDetails newTud = handoffWalToDelta(tud, null);
            if (newTud == null) {
                discardWriter(tud);
                return null;
            }
            return installOrCommitHandoff(ctx, tableNameUtf8, tud, newTud);
        } catch (EntryUnavailableException | TableReferenceOutOfDateException retryable) {
            return null;
        } catch (Throwable ex) {
            LOG.error().$("WAL to Delta handoff failed [table=").$(token).$(", ex=").$(ex).I$();
            discardWriter(tud);
            return null;
        }
    }

    @Nullable
    private TableUpdateDetails resolveSwitchingWalTud(
            SecurityContext securityContext,
            NetworkIOJob netIoJob,
            LineTcpConnectionContext ctx,
            LineTcpParser parser,
            DirectUtf8Sequence measurementName,
            TableUpdateDetails tud,
            TableToken tudToken,
            SeqTxnTracker tracker,
            long switchState
    ) throws Exception {
        final boolean pending;
        final boolean completed;
        if (switchState > 0) {
            pending = true;
            completed = false;
        } else if (switchState == SeqTxnTracker.DELTA_SWITCH_COMPLETED) {
            pending = false;
            completed = true;
        } else {
            // DELTA_SWITCH_UNKNOWN fallback: only reachable if the tracker was never initialized.
            pending = engine.getTableSequencerAPI().isDeltaTableSwitchPendingIfOpen(tudToken);
            completed = !pending && isSwitchedToDelta(tudToken);
        }

        if (pending) {
            if (tracker.isDropped()) {
                return tud;
            }
            if (tracker.isSuspended()) {
                throw CairoException.nonCritical().put("Delta table switch is suspended [table=").put(tudToken)
                        .put(", error=").put(tracker.getErrorMessage()).put(']');
            }
            if (tud.getWriter().getUncommittedRowCount() == 0) {
                evictDoomedWalWriter(ctx, measurementName, tud);
            }
            ctx.setTableBusy();
            return null;
        }

        if (!completed) {
            return tud;
        }

        boolean tudEvicted = false;
        try {
            final WalTableUpdateDetails newTud = tud.getWriter().getUncommittedRowCount() == 0
                    ? null
                    : handoffWalToDelta(tud, netIoJob.getSymbolCachePool());
            if (newTud == null) {
                evictDoomedWalWriter(ctx, measurementName, tud);
                tudEvicted = true;
                return getTableUpdateDetailsFromSharedArea(securityContext, netIoJob, ctx, parser);
            }
            tudEvicted = true;
            final TableUpdateDetails installed = installOrCommitHandoff(ctx, measurementName, tud, newTud);
            return installed != null
                    ? installed
                    : getTableUpdateDetailsFromSharedArea(securityContext, netIoJob, ctx, parser);
        } catch (EntryUnavailableException | TableReferenceOutOfDateException ex) {
            ctx.setTableBusy();
            return null;
        } catch (Throwable th) {
            if (!tudEvicted) {
                // Non-retryable handoff failure (e.g. auth, read-only, byte limit, type mismatch):
                // evict the stale WAL TUD once so subsequent lines or disconnect do not replay the failure.
                evictDoomedWalWriter(ctx, measurementName, tud);
            }
            throw th;
        }
    }

    private boolean isTableDropped(TableToken tableToken) {
        if (tableToken == null) {
            return false;
        }
        final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTrackerIfExists(tableToken);
        return tracker != null && tracker.isDropped();
    }

    boolean hasDeferredClosingWalTuds() {
        return deferredClosingCount > 0;
    }

    static boolean isTableModeTransition(Throwable th) {
        if (th instanceof CommitFailedException cfe) {
            th = cfe.getReason();
        }
        return th instanceof CairoException ce && ce.isTableModeTransition();
    }

    private static void evictDoomedWalWriter(LineTcpConnectionContext ctx, DirectUtf8Sequence measurementName, TableUpdateDetails tud) {
        TableUpdateDetails removed = ctx.removeTableUpdateDetails(measurementName);
        assert tud == removed;
        discardWriter(removed);
        removed.close();
    }

    boolean isDoomedWalWriter(TableUpdateDetails tud) {
        final TableToken token = tud.getTableToken();
        return token != null && !token.isDelta() && (isDeltaTableSwitchPending(token) || isSwitchedToDelta(token));
    }

    private boolean isSwitchedToDelta(TableToken tableToken) {
        if (tableToken == null || tableToken.isDelta()) {
            return false;
        }
        final TableToken updated = engine.getUpdatedTableToken(tableToken);
        return updated != null && updated.isDelta();
    }

    private boolean isDeltaTableSwitchPending(TableToken tableToken) {
        if (tableToken == null || !engine.getTableSequencerAPI().isDeltaTableSwitchPendingIfOpen(tableToken)) {
            return false;
        }
        final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTrackerIfExists(tableToken);
        return tracker == null || !tracker.isDropped();
    }

    private Throwable closeDeferredClosingWalTuds(Throwable failure) {
        final ObjList<TableUpdateDetails> toClose;
        synchronized (deferredClosingLock) {
            closed = true;
            if (deferredClosingWalTuds.size() == 0) {
                deferredClosingCount = 0;
                return failure;
            }
            toClose = new ObjList<>(deferredClosingWalTuds.size());
            toClose.addAll(deferredClosingWalTuds);
            deferredClosingWalTuds.clear();
            deferredClosingCount = 0;
        }
        for (int i = 0, n = toClose.size(); i < n; i++) {
            final TableUpdateDetails tud = toClose.getQuick(i);
            try {
                if (tud.getWriter() != null && !tud.isWriterInError() && tud.getWriter().hasPendingDataToCommit()) {
                    if (isDoomedWalWriter(tud) || !tud.tryCommitOnClose(false)) {
                        // During shutdown, the apply job, compaction, or DDL owner may already be halted;
                        // release without waiting.
                        tud.releaseWriter(false);
                    }
                }
                tud.close();
            } catch (Throwable th) {
                failure = chainFailure(failure, th);
            }
        }
        return failure;
    }

    private boolean isOpen() {
        return pubSeq != null;
    }

    @NotNull
    private TableUpdateDetails unsafeAssignTableToWriterThread(
            int tudKeyIndex,
            CharSequence tableNameUtf16,
            Utf8String tableNameUtf8
    ) {
        unsafeCalcThreadLoad();
        long leastLoad = Long.MAX_VALUE;
        int threadId = 0;

        for (int i = 0, n = loadByWriterThread.length; i < n; i++) {
            if (loadByWriterThread[i] < leastLoad) {
                leastLoad = loadByWriterThread[i];
                threadId = i;
            }
        }
        final TableUpdateDetails tud = new TableUpdateDetails(
                configuration,
                engine,
                null,
                // get writer here to avoid constructing
                // object instance and potentially leaking memory if
                // writer allocation fails
                engine.getTableWriterAPI(tableNameUtf16, "tcpIlp"),
                threadId,
                netIoJobs,
                defaultColumnTypes,
                tableNameUtf8
        );
        tableUpdateDetailsUtf16.putAt(tudKeyIndex, tud.getTableNameUtf16(), tud);
        LOG.info().$("assigned ").$safe(tableNameUtf16).$(" to thread ").$(threadId).$();
        return tud;
    }

    private void unsafeCalcThreadLoad() {
        Arrays.fill(loadByWriterThread, 0);
        ObjList<CharSequence> tableNames = tableUpdateDetailsUtf16.keys();
        for (int n = 0, sz = tableNames.size(); n < sz; n++) {
            final CharSequence tableName = tableNames.getQuick(n);
            final TableUpdateDetails stats = tableUpdateDetailsUtf16.get(tableName);
            if (stats != null) {
                loadByWriterThread[stats.getWriterThreadId()] += stats.getEventsProcessedSinceReshuffle();
            } else {
                LOG.error().$("could not find statistic for table [name=").$safe(tableName).I$();
            }
        }
    }

    protected NetworkIOJob createNetworkIOJob(IODispatcher<LineTcpConnectionContext> dispatcher, int workerId) {
        return new LineTcpNetworkIOJob(configuration, this, dispatcher, workerId);
    }

    long getNextPublisherEventSequence(int writerWorkerId) {
        assert isOpen();
        long seq;
        while ((seq = pubSeq[writerWorkerId].next()) == -2) {
            Os.pause();
        }
        return seq;
    }
}
