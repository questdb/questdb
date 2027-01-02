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

package io.questdb.cutlass.qwp.server;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.line.tcp.DefaultColumnTypes;
import io.questdb.cutlass.line.tcp.QwpWalAppender;
import io.questdb.cutlass.line.tcp.WalTableUpdateDetails;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpMessageCursor;
import io.questdb.cutlass.qwp.protocol.QwpMessageHeader;
import io.questdb.cutlass.qwp.protocol.QwpParseException;
import io.questdb.cutlass.qwp.protocol.QwpTableBlockCursor;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.SynchronizedJob;
import io.questdb.mp.WorkerPool;
import io.questdb.network.NetworkError;
import io.questdb.network.NetworkFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.questdb.cutlass.qwp.protocol.QwpConstants.HEADER_SIZE;

public class QwpUdpReceiver extends SynchronizedJob implements Closeable {
    private static final Log LOG = LogFactory.getLog(QwpUdpReceiver.class);
    protected static final int DATAGRAM_DROPPED = 4;
    protected static final int DATAGRAM_LEFT_UNCOMMITTED_ROWS = 1;
    protected static final int DATAGRAM_TRIGGERED_COMMIT = 2;

    protected final AtomicBoolean acceptOpen;
    protected final int bufLen;
    protected final long commitInterval;
    protected final int maxUncommittedDatagrams;
    protected final NetworkFacade nf;
    protected final QwpTudCache tudCache;
    private final long buf;
    private final QwpUdpReceiverConfiguration configuration;
    private final SOCountDownLatch halted = new SOCountDownLatch(1);
    private final QwpMessageCursor messageCursor;
    private final QwpMessageHeader messageHeader;
    protected final MillisecondClock millisecondClock;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final SOCountDownLatch started = new SOCountDownLatch(1);
    private final QwpWalAppender walAppender;

    protected long fd;
    protected long nextCommitTime = Long.MAX_VALUE;
    protected long processedCount;
    protected long totalCount;
    private volatile boolean closed;
    private volatile boolean closedAcknowledged;
    private long droppedBadMagicCount;
    private long droppedBadVersionCount;
    private long droppedParseErrorCount;
    private long droppedStaleTableCount;
    private long droppedTooShortCount;
    private long droppedTruncatedCount;

    public QwpUdpReceiver(QwpUdpReceiverConfiguration configuration, CairoEngine engine) {
        this(configuration, engine, null);
    }

    public QwpUdpReceiver(QwpUdpReceiverConfiguration configuration, CairoEngine engine, @Nullable WorkerPool workerPool) {
        this(configuration, engine, workerPool, new AtomicBoolean(true));
    }

    public QwpUdpReceiver(QwpUdpReceiverConfiguration configuration, CairoEngine engine, @Nullable WorkerPool workerPool, AtomicBoolean acceptOpen) {
        this.acceptOpen = acceptOpen;
        this.configuration = configuration;
        this.nf = configuration.getNetworkFacade();
        this.bufLen = configuration.getMsgBufferSize();
        this.commitInterval = configuration.getCommitInterval();
        this.maxUncommittedDatagrams = configuration.getMaxUncommittedDatagrams();
        this.millisecondClock = engine.getConfiguration().getMillisecondClock();

        fd = nf.socketUdp();
        if (fd < 0) {
            int errno = nf.errno();
            LOG.error().$("cannot open UDP socket [errno=").$(errno).$(']').$();
            throw NetworkError.instance(errno, "cannot open UDP socket");
        }

        long buf = 0;
        QwpWalAppender walAppender = null;
        QwpTudCache tudCache = null;
        try {
            if (nf.bindUdp(fd, configuration.isUnicast() ? configuration.getBindIPv4Address() : 0, configuration.getPort())) {
                if (!configuration.isUnicast() && !nf.join(fd, configuration.getBindIPv4Address(), configuration.getGroupIPv4Address())) {
                    throw NetworkError.instance(nf.errno())
                            .put("cannot join group ")
                            .put("[fd=").put(fd)
                            .put(", bind=").ip(configuration.getBindIPv4Address())
                            .put(", group=").ip(configuration.getGroupIPv4Address())
                            .put(']');
                }
            } else {
                throw NetworkError.instance(nf.errno()).couldNotBindSocket(
                        "qwp-udp-receiver", configuration.getBindIPv4Address(), configuration.getPort()
                );
            }

            if (configuration.getReceiveBufferSize() != -1 && nf.setRcvBuf(fd, configuration.getReceiveBufferSize()) != 0) {
                LOG.error()
                        .$("could not set receive buffer size [fd=").$(fd)
                        .$(", size=").$(configuration.getReceiveBufferSize())
                        .$(", errno=").$(nf.errno())
                        .I$();
            }

            buf = Unsafe.malloc(bufLen, MemoryTag.NATIVE_ILP_RSS);

            walAppender = new QwpWalAppender(
                    configuration.isAutoCreateNewColumns(),
                    engine.getConfiguration().getMaxFileNameLength(),
                    engine.getConfiguration().getMaxSqlRecompileAttempts()
            );

            DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(
                    new CustomHttpProcessorConfiguration(configuration, engine, bufLen)
            );

            tudCache = new QwpTudCache(
                    engine,
                    configuration.isAutoCreateNewColumns(),
                    configuration.isAutoCreateNewTables(),
                    defaultColumnTypes,
                    configuration.getDefaultPartitionBy(),
                    commitInterval,
                    engine.getConfiguration().getMaxUncommittedRows()
            );

            this.messageHeader = new QwpMessageHeader();
            this.messageCursor = new QwpMessageCursor(
                    configuration.getMaxRowsPerTable(),
                    TableUtils.effectiveMaxFileNameLength(engine.getConfiguration().getMaxFileNameLength())
            );
            // Each table keeps its schema parse on its cache entry, bounded like the
            // tables this receiver holds open.
            this.messageCursor.setSchemaCache(tudCache);
            this.buf = buf;
            this.walAppender = walAppender;
            this.tudCache = tudCache;

            if (!configuration.isOwnThread() && workerPool != null) {
                workerPool.assign(this);
                logStarted();
            }
        } catch (Throwable e) {
            Misc.free(tudCache);
            Misc.free(walAppender);
            if (buf != 0) {
                Unsafe.free(buf, bufLen, MemoryTag.NATIVE_ILP_RSS);
            }
            if (fd > -1) {
                nf.close(fd);
                fd = -1;
            }
            throw e;
        }
    }

    @Override
    public void close() {
        if (fd > -1) {
            boolean wasRunning = running.compareAndSet(true, false);
            closed = true;

            // Close socket to unblock any blocking recvRaw() call
            if (nf.close(fd) != 0) {
                LOG.error().$("could not close [fd=").$(fd).$(", errno=").$(nf.errno()).$(']').$();
            } else {
                LOG.info().$("closed [fd=").$(fd).$(']').$();
            }

            if (wasRunning) {
                started.await();
                halted.await();
            }

            // Ensure no in-flight runSerially() before freeing resources.
            // After setting closed=true and closing the fd, recvRaw() returns
            // promptly and runSerially() exits. We spin-call run() until
            // runSerially() executes under the SynchronizedJob lock with
            // closed=true, confirming no concurrent access to shared resources.
            while (!closedAcknowledged) {
                this.run();
                Os.pause();
            }

            fd = -1;

            try {
                // commitAllBestEffort is throw-free by contract (its eviction
                // frees are per-entry guarded), so the rethrow at the end of
                // the finally cannot mask a commit failure.
                tudCache.commitAllBestEffort();
            } finally {
                Throwable cleanupFailure = Misc.freeBestEffort(null, tudCache);
                cleanupFailure = Misc.freeBestEffort(cleanupFailure, walAppender);
                // Unsafe.free cannot throw; it runs last so the buffer is
                // reclaimed even when a writer close above failed.
                Unsafe.free(buf, bufLen, MemoryTag.NATIVE_ILP_RSS);
                CairoException.rethrowCleanupFailure(cleanupFailure);
            }
        }
    }

    /**
     * Number of tables currently held in the update-details cache. Exposed for
     * monitoring and tests (e.g. verifying dropped tables are evicted).
     */
    public int getCachedTableCount() {
        return tudCache.size();
    }

    public long getDroppedBadMagicCount() {
        return droppedBadMagicCount;
    }

    public long getDroppedBadVersionCount() {
        return droppedBadVersionCount;
    }

    public long getDroppedParseErrorCount() {
        return droppedParseErrorCount;
    }

    /**
     * Number of datagrams dropped because a target table's update details could
     * not be acquired -- almost always a table that was DROPped concurrently
     * (its stale cached writer, possibly still holding buffered rows, is evicted
     * and the datagram is dropped so the sender heals on the next one). Kept
     * separate from {@link #getDroppedParseErrorCount()} so a concurrent-drop
     * data event is not mistaken for a malformed-payload parse error.
     */
    public long getDroppedStaleTableCount() {
        return droppedStaleTableCount;
    }

    public long getDroppedTooShortCount() {
        return droppedTooShortCount;
    }

    public long getDroppedTruncatedCount() {
        return droppedTruncatedCount;
    }

    public long getProcessedCount() {
        return processedCount;
    }

    public long getTotalDroppedCount() {
        return droppedBadMagicCount + droppedBadVersionCount + droppedParseErrorCount
                + droppedStaleTableCount + droppedTooShortCount + droppedTruncatedCount;
    }

    @Override
    public boolean run(@NotNull WorkerContext workerContext) {
        // Close-acknowledgment path: once closed=true, close() spins this.run()
        // until runSerially() executes under the SyncJob lock and checkClosed()
        // sets closedAcknowledged. Bypass the acceptOpen short-circuit in that
        // case so the spin can make progress. The receiver is already closed,
        // so no ingestion can happen even if super.run() is invoked.
        if (closed) {
            return super.run(workerContext);
        }
        if (!acceptOpen.get()) {
            return false;
        }
        return super.run(workerContext);
    }

    @Override
    public boolean runSerially() {
        if (checkClosed()) {
            return false;
        }
        if (!acceptOpen.get()) {
            // Mirror the worker-path acceptOpen gate so the own-thread driver
            // also quiesces after switchRole publishes acceptOpen=false. Placed
            // AFTER checkClosed() so close()'s acknowledgment spin (which sets
            // closedAcknowledged inside checkClosed()) can still progress.
            return false;
        }
        boolean ran = false;
        int count;
        while ((count = nf.recvRaw(fd, buf, bufLen)) > 0) {
            ran = true;
            if (!acceptOpen.get()) {
                return true;
            }
            int datagramState = processDatagram(buf, count);
            if ((datagramState & DATAGRAM_DROPPED) == 0) {
                processedCount++;
            }
            if ((datagramState & DATAGRAM_TRIGGERED_COMMIT) != 0) {
                totalCount = 0;
            }
            if ((datagramState & DATAGRAM_LEFT_UNCOMMITTED_ROWS) != 0) {
                totalCount++;
            }
            if (totalCount >= maxUncommittedDatagrams) {
                totalCount = 0;
                forceCommitAll();
                return true;
            }
        }
        if (nextCommitTime != Long.MAX_VALUE) {
            long wallClockMillis = millisecondClock.getTicks();
            if (wallClockMillis >= nextCommitTime) {
                nextCommitTime = tudCache.commitWalTables(wallClockMillis);
                return true;
            }
        }
        return ran;
    }

    public void start() {
        if (configuration.isOwnThread() && running.compareAndSet(false, true)) {
            Thread thread = new Thread(() -> {
                started.countDown();
                try {
                    if (configuration.ownThreadAffinity() != -1) {
                        Os.setCurrentThreadAffinity(configuration.ownThreadAffinity());
                    }
                    logStarted();
                    while (running.get()) {
                        runSerially();
                    }
                    LOG.info().$("shutdown").$();
                } finally {
                    Path.clearThreadLocals();
                    halted.countDown();
                }
            });
            thread.setName("qwp-udp-receiver");
            thread.start();
        }
    }

    private void logStarted() {
        LOG.info()
                .$("receiving on ")
                .$ip(configuration.getBindIPv4Address())
                .$(':')
                .$(configuration.getPort())
                .$(" [fd=").$(fd)
                .$(", commitInterval=").$(commitInterval)
                .$(", maxUncommittedDatagrams=").$(maxUncommittedDatagrams)
                .I$();
    }

    protected boolean checkClosed() {
        if (closed) {
            closedAcknowledged = true;
            return true;
        }
        return false;
    }

    protected int processDatagram(long address, int length) {
        if (length < HEADER_SIZE) {
            droppedTooShortCount++;
            return DATAGRAM_DROPPED;
        }
        try {
            messageHeader.parse(address, length);
        } catch (QwpParseException e) {
            switch (e.getErrorCode()) {
                case INVALID_MAGIC -> droppedBadMagicCount++;
                case UNSUPPORTED_VERSION -> droppedBadVersionCount++;
                default -> droppedParseErrorCount++;
            }
            LOG.error().$("header parse error: ").$safe(e.getFlyweightMessage()).$();
            return DATAGRAM_DROPPED;
        }
        long totalLength = HEADER_SIZE + messageHeader.getPayloadLength();
        if (totalLength > length) {
            droppedTruncatedCount++;
            LOG.error().$("payload extends beyond datagram [payloadLen=").$(messageHeader.getPayloadLength())
                    .$(", received=").$(length).$(']').$();
            return DATAGRAM_DROPPED;
        }
        int datagramState = 0;
        try {
            messageCursor.of(address, (int) totalLength, null);
            while (messageCursor.hasNextTable()) {
                QwpTableBlockCursor tableBlock = messageCursor.nextTable();
                final WalTableUpdateDetails tud;
                try {
                    tud = tudCache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE,
                            tableBlock.getTableNameUtf8(),
                            tableBlock.getSchema(),
                            tableBlock,
                            configuration.getMaxTablesPerConnection()
                    );
                } catch (CairoException e) {
                    // The table could not be acquired -- almost always because
                    // it was DROPped concurrently and its stale cached writer
                    // (possibly still holding buffered rows) was evicted. It
                    // now also covers a concurrent RENAME: the rename-window
                    // refusal from applyPendingStructureChanges, and a stale
                    // entry whose buffered rows could not be salvaged, both
                    // surface here the same way. Malformed UTF-8 table names
                    // count as parse errors rather than stale tables. There is
                    // no ack on the UDP path, so count the datagram dropped and
                    // heal on the next one. Rows already appended for earlier
                    // table blocks stay buffered and commit through the normal
                    // paths, so keep their state bits alongside DATAGRAM_DROPPED.
                    if (e.isMalformedUtf8()) {
                        droppedParseErrorCount++;
                    } else {
                        droppedStaleTableCount++;
                    }
                    LOG.error().$("dropping datagram, table update details unavailable: ")
                            .$safe(e.getFlyweightMessage()).$();
                    return datagramState | DATAGRAM_DROPPED;
                }
                if (tud == null) {
                    LOG.error().$("failed to get table update details for: ").$safe(tableBlock.getTableNameUtf8()).$();
                    continue;
                }
                final boolean hadUncommittedRows = !tud.isFirstRow();
                tud.markMeasurement();
                walAppender.appendToWalStreaming(AllowAllSecurityContext.INSTANCE, tableBlock, tud);
                noteCommitDeadline(tud);
                final boolean hasUncommittedRows = !tud.isFirstRow();
                if (hasUncommittedRows) {
                    datagramState |= DATAGRAM_LEFT_UNCOMMITTED_ROWS;
                } else if (hadUncommittedRows || tableBlock.getRowCount() > 0) {
                    datagramState |= DATAGRAM_TRIGGERED_COMMIT;
                }
            }
        } catch (Throwable t) {
            droppedParseErrorCount++;
            LOG.error().$("datagram processing error: ").$safe(t.getMessage()).$();
            // Keep the bits earlier table blocks accumulated: their appended
            // rows stay buffered and must still count toward the forced-commit
            // threshold.
            return datagramState | DATAGRAM_DROPPED;
        }
        return datagramState;
    }

    protected void forceCommitAll() {
        tudCache.commitAllBestEffort();
        nextCommitTime = millisecondClock.getTicks() + commitInterval;
    }

    protected void noteCommitDeadline(WalTableUpdateDetails tud) {
        long tableNextCommitTime = tud.getNextCommitTime();
        if (tableNextCommitTime < nextCommitTime) {
            nextCommitTime = tableNextCommitTime;
        }
    }

    private record CustomHttpProcessorConfiguration(
            QwpUdpReceiverConfiguration configuration,
            CairoEngine engine,
            int bufLen
    ) implements LineHttpProcessorConfiguration {

        @Override
        public boolean autoCreateNewColumns() {
            return configuration.isAutoCreateNewColumns();
        }

        @Override
        public boolean autoCreateNewTables() {
            return configuration.isAutoCreateNewTables();
        }

        @Override
        public CairoConfiguration getCairoConfiguration() {
            return engine.getConfiguration();
        }

        @Override
        public short getDefaultColumnTypeForFloat() {
            return ColumnType.DOUBLE;
        }

        @Override
        public short getDefaultColumnTypeForInteger() {
            return ColumnType.LONG;
        }

        @Override
        public int getDefaultPartitionBy() {
            return configuration.getDefaultPartitionBy();
        }

        @Override
        public int getDefaultTimestampColumnType() {
            return ColumnType.UNDEFINED;
        }

        @Override
        public CharSequence getInfluxPingVersion() {
            return "";
        }

        @Override
        public long getMaxRecvBufferSize() {
            return bufLen;
        }

        @Override
        public MicrosecondClock getMicrosecondClock() {
            return engine.getConfiguration().getMicrosecondClock();
        }

        @Override
        public int getQwpMaxRowsPerTable() {
            return configuration.getMaxRowsPerTable();
        }

        @Override
        public int getQwpMaxTablesPerConnection() {
            return configuration.getMaxTablesPerConnection();
        }

        @Override
        public long getQwpMaxUncommittedRows() {
            return QwpConstants.DEFAULT_MAX_UNCOMMITTED_ROWS;
        }

        @Override
        public long getQwpMinIdleMsBeforeWriterRelease() {
            return QwpConstants.DEFAULT_MIN_IDLE_MS_BEFORE_WRITER_RELEASE;
        }

        @Override
        public long getSymbolCacheWaitUsBeforeReload() {
            return 0;
        }

        @Override
        public byte getTimestampUnit() {
            return 0;
        }

        @Override
        public boolean isEnabled() {
            return true;
        }

        @Override
        public boolean isStringToCharCastAllowed() {
            return false;
        }

        @Override
        public boolean isUseLegacyStringDefault() {
            return false;
        }

        @Override
        public boolean logMessageOnError() {
            return false;
        }
    }
}
