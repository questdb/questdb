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

package io.questdb.test.cutlass.http.processors;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.http.processors.LineHttpProcessorState;
import io.questdb.cutlass.http.processors.LineHttpTudCache;
import io.questdb.cutlass.line.tcp.DefaultColumnTypes;
import io.questdb.cutlass.line.tcp.LineProtocolException;
import io.questdb.cutlass.line.tcp.LineTcpParser;
import io.questdb.cutlass.line.tcp.LineWalAppender;
import io.questdb.cutlass.line.tcp.SymbolCache;
import io.questdb.cutlass.line.tcp.WalTableUpdateDetails;
import io.questdb.mp.Job;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.WeakClosableObjectPool;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.ref.WeakReference;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

public class LineHttpTudCacheTest extends AbstractCairoTest {
    // base max 12:00 and REFRESH LIMIT 1 HOUR put the view's boundary bucket floor at 11:00
    private static final String MANAGED_ZONE_MESSAGE = "backfill row falls in or past the managed zone of materialized view [view=v, "
            + "maxRowTs=2024-09-10T12:45:00.000000Z, rowBucket=[2024-09-10T12:00:00.000000Z, 2024-09-10T13:00:00.000000Z), "
            + "boundaryBucketFloor=2024-09-10T11:00:00.000000Z]; backfill bucket end must be at-or-before the boundary bucket floor";
    // the failed remap of a WAL page of Files.PAGE_SIZE that RollbackFaultFacade injects, as the WAL writer reports it
    private static final String MMAP_FAULT_REGEX = "io\\.questdb\\.cairo\\.CairoException: \\[-?\\d+] could not mmap column \\[fd=\\d+, size="
            + Files.PAGE_SIZE + ']';
    private static final String SERVER_TIMESTAMP_MESSAGE = "table: v; backfill row without a designated timestamp takes the server's time, "
            + "which falls in or past the managed zone of the materialized view";

    @Test
    public void testPrepareStagedWritersAuthorizesAllTablesBeforePreparingContendedStaged() throws Exception {
        // [Staged_ok (contended), Wal_deny] and [Staged_ok (contended), Staged_deny]:
        // LineHttpTudCache.prepareStagedWriters() must authorize every active buffered table BEFORE
        // calling prepareForStagedCommit() on any staged table, so an unauthorized sibling fails
        // immediately with SECURITY_ERROR (0 prepareForStagedCommit calls, 0 rows committed)
        // instead of blocking on contention.
        for (boolean denyIsStaged : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                final String deniedTable = denyIsStaged ? "st_deny" : "wal_deny";
                final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
                final AtomicInteger prepareCalls = new AtomicInteger();
                final AtomicInteger acceptCalls = new AtomicInteger();
                final CairoEngine stagedEngine = new CairoEngine(fakeConfig) {
                    @Override
                    public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                        final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                        if ("st_ok".equals(tableToken.getTableName())) {
                            return new TestStagedWriter(delegate, prepareCalls, acceptCalls, new AtomicBoolean(), new AtomicBoolean()) {
                                @Override
                                public boolean prefersStagedCommit() {
                                    return true;
                                }

                                @Override
                                public TableToken prepareForStagedCommit() {
                                    prepareCalls.incrementAndGet();
                                    throw EntryUnavailableException.instance("contended Delta table");
                                }
                            };
                        }
                        if (denyIsStaged && deniedTable.equals(tableToken.getTableName())) {
                            return new TestStagedWriter(delegate, prepareCalls, acceptCalls, new AtomicBoolean(), new AtomicBoolean()) {
                                @Override
                                public boolean prefersStagedCommit() {
                                    return true;
                                }
                            };
                        }
                        return delegate;
                    }
                };
                final LineHttpProcessorConfiguration lineCfg =
                        new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
                try {
                    stagedEngine.execute("CREATE TABLE st_ok (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    stagedEngine.execute("CREATE TABLE " + deniedTable + " (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");

                    final InsertRefusingContext denySecond = new InsertRefusingContext(deniedTable);
                    denySecond.isRefusing = true;
                    try (LineHttpTudCache cache = new LineHttpTudCache(
                            stagedEngine,
                            true,
                            true,
                            new DefaultColumnTypes(lineCfg),
                            PartitionBy.DAY
                    );
                         WeakClosableObjectPool<SymbolCache> symPool = new WeakClosableObjectPool<>(
                                 () -> new SymbolCache(fakeConfig.getMicrosecondClock(), 100), 2);
                         LineTcpParser parser = new LineTcpParser();
                         LineWalAppender appender = new LineWalAppender(true, false, CommonUtils.TIMESTAMP_UNIT_NANOS, 127, 10)) {
                        // Append st_ok first so map iteration visits it before the denied table.
                        appendLine(cache, parser, appender, symPool, denySecond, "st_ok x=1i 1725926400000000000\n");
                        appendLine(cache, parser, appender, symPool, denySecond, deniedTable + " x=2i 1725926400000000000\n");

                        try {
                            cache.commitAll();
                            Assert.fail("expected authorization error [denyIsStaged=" + denyIsStaged + ']');
                        } catch (CairoException ce) {
                            Assert.assertTrue("expected authorization error [denyIsStaged=" + denyIsStaged + "], got: " + ce, ce.isAuthorizationError());
                        } catch (Throwable th) {
                            throw new AssertionError("unexpected throwable [denyIsStaged=" + denyIsStaged + ']', th);
                        }
                        Assert.assertEquals("prepareForStagedCommit must not run before all tables are authorized [denyIsStaged=" + denyIsStaged + ']', 0, prepareCalls.get());
                        Assert.assertEquals("no staged table may accept [denyIsStaged=" + denyIsStaged + ']', 0, acceptCalls.get());
                        Assert.assertFalse("zero rows committed [denyIsStaged=" + denyIsStaged + ']', cache.hasCommittedAny());
                    }

                    try (ApplyWal2TableJob job = new ApplyWal2TableJob(stagedEngine, 0)) {
                        while (job.run(Job.RUNNING_STATUS)) {
                            // drain WAL apply
                        }
                    }
                    for (String tbl : new String[]{"st_ok", deniedTable}) {
                        try (TableReader reader = stagedEngine.getReader(tbl)) {
                            Assert.assertEquals("table must have 0 committed rows: " + tbl, 0L, reader.size());
                        }
                    }
                } finally {
                    stagedEngine.close();
                }
            });
        }
    }

    @Test
    public void testPrepareStagedWritersIgnoresDroppedStagedSiblingOnHttp() throws Exception {
        // Healthy [Staged_ok, Staged_dropped] on HTTP must still ignore dropped tables
        // (both pre-dropped TUDs and tables that throw tableDropped during prepareForStagedCommit)
        // and commit Staged_ok cleanly.
        for (boolean preDropped : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
                final AtomicInteger prepareCalls = new AtomicInteger();
                final AtomicInteger acceptCalls = new AtomicInteger();
                final CairoEngine stagedEngine = new CairoEngine(fakeConfig) {
                    @Override
                    public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                        final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                        if ("st_ok".equals(tableToken.getTableName())) {
                            return new TestStagedWriter(delegate, prepareCalls, acceptCalls, new AtomicBoolean(), new AtomicBoolean()) {
                                @Override
                                public boolean prefersStagedCommit() {
                                    return true;
                                }
                            };
                        }
                        if ("st_dropped".equals(tableToken.getTableName())) {
                            return new TestStagedWriter(delegate, prepareCalls, acceptCalls, new AtomicBoolean(), new AtomicBoolean()) {
                                @Override
                                public boolean prefersStagedCommit() {
                                    return true;
                                }

                                @Override
                                public TableToken prepareForStagedCommit() {
                                    prepareCalls.incrementAndGet();
                                    throw CairoException.tableDropped(delegate.getTableToken());
                                }
                            };
                        }
                        return delegate;
                    }
                };
                final LineHttpProcessorConfiguration lineCfg =
                        new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
                try {
                    stagedEngine.execute("CREATE TABLE st_ok (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    stagedEngine.execute("CREATE TABLE st_dropped (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");

                    try (LineHttpTudCache cache = new LineHttpTudCache(
                            stagedEngine,
                            true,
                            true,
                            new DefaultColumnTypes(lineCfg),
                            PartitionBy.DAY
                    );
                         WeakClosableObjectPool<SymbolCache> symPool = new WeakClosableObjectPool<>(
                                 () -> new SymbolCache(fakeConfig.getMicrosecondClock(), 100), 2);
                         LineTcpParser parser = new LineTcpParser();
                         LineWalAppender appender = new LineWalAppender(true, false, CommonUtils.TIMESTAMP_UNIT_NANOS, 127, 10)) {
                        appendLine(cache, parser, appender, symPool, AllowAllSecurityContext.INSTANCE, "st_ok x=1i 1725926400000000000\n");
                        final WalTableUpdateDetails droppedTud = appendLine(
                                cache, parser, appender, symPool, AllowAllSecurityContext.INSTANCE, "st_dropped x=2i 1725926400000000000\n"
                        );
                        if (preDropped) {
                            droppedTud.setIsDropped();
                        }

                        try {
                            cache.commitAll();
                        } catch (Throwable th) {
                            throw new AssertionError("HTTP must ignore dropped sibling [preDropped=" + preDropped + ']', th);
                        }
                        Assert.assertEquals("st_ok must accept [preDropped=" + preDropped + ']', 1, acceptCalls.get());
                        Assert.assertTrue("st_ok committed [preDropped=" + preDropped + ']', cache.hasCommittedAny());
                    }

                    try (ApplyWal2TableJob job = new ApplyWal2TableJob(stagedEngine, 0)) {
                        while (job.run(Job.RUNNING_STATUS)) {
                            // drain WAL apply
                        }
                    }
                    try (TableReader reader = stagedEngine.getReader("st_ok")) {
                        Assert.assertEquals("st_ok must have 1 committed row [preDropped=" + preDropped + ']', 1L, reader.size());
                    }
                    try (TableReader reader = stagedEngine.getReader("st_dropped")) {
                        Assert.assertEquals("st_dropped must have 0 committed rows [preDropped=" + preDropped + ']', 0L, reader.size());
                    }
                } finally {
                    stagedEngine.close();
                }
            });
        }
    }

    @Test
    public void testStagedWriterMultiTableUsesStagedBatchAndTracksAcceptedCommit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE st_a (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE st_b (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final AtomicInteger stagedPrepareCalls = new AtomicInteger();
            final AtomicInteger stagedAcceptCalls = new AtomicInteger();
            final java.util.concurrent.atomic.AtomicBoolean failSecondAccept = new java.util.concurrent.atomic.AtomicBoolean(false);
            final java.util.concurrent.atomic.AtomicBoolean firstAcceptedFlag = new java.util.concurrent.atomic.AtomicBoolean(false);

            // Verify StagedTableWriter multi-table commit routing via StagedTableWriterBatch even when prefersStagedCommit()==false,
            // AND single-table post-acceptance failure latching hasCommittedAny()==true.
            final io.questdb.cairo.CairoEngine stagedEngine = new io.questdb.cairo.CairoEngine(configuration) {
                @Override
                public io.questdb.cairo.TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    final io.questdb.cairo.TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                    return new TestStagedWriter(delegate, stagedPrepareCalls, stagedAcceptCalls, failSecondAccept, firstAcceptedFlag);
                }
            };
            final LineHttpProcessorConfiguration lineCfg =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            try (LineHttpTudCache cache = new LineHttpTudCache(
                    stagedEngine,
                    true,
                    true,
                    new DefaultColumnTypes(lineCfg),
                    PartitionBy.DAY
            );
                 WeakClosableObjectPool<SymbolCache> symPool = new WeakClosableObjectPool<>(
                         () -> new SymbolCache(configuration.getMicrosecondClock(), 100), 2)) {
                final LineTcpParser parser = new LineTcpParser();
                final LineWalAppender appender = new LineWalAppender(true, false, CommonUtils.TIMESTAMP_UNIT_NANOS, 127, 10);
                try {
                    for (String line : new String[]{
                            "st_a x=1i 1725926400000000000\n",
                            "st_b x=2i 1725926400000000000\n"
                    }) {
                        final long lo = TestUtils.toMemory(line);
                        try {
                            Assert.assertEquals(LineTcpParser.ParseResult.MEASUREMENT_COMPLETE, parser.of(lo).parseMeasurement(lo + line.length()));
                            final WalTableUpdateDetails tud = cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, parser, symPool);
                            appender.appendToWal(AllowAllSecurityContext.INSTANCE, parser, tud);
                        } finally {
                            Unsafe.free(lo, line.length(), MemoryTag.NATIVE_DEFAULT);
                        }
                    }
                    // Multi-table batch with prefersStagedCommit()==false must STILL use StagedTableWriterBatch.
                    try {
                        cache.commitAll();
                    } catch (Throwable th) {
                        throw new AssertionError(th);
                    }
                    Assert.assertEquals(2, stagedPrepareCalls.get());
                    Assert.assertEquals(2, stagedAcceptCalls.get());
                    Assert.assertTrue(cache.hasCommittedAny());

                    // Single-table buffered path: when commit() throws AFTER hasAcceptedStagedCommit() flips true,
                    // LineHttpTudCache must latch hasCommittedAny()==true.
                    failSecondAccept.set(true);
                    final String lineA = "st_a x=3i 1725926401000000000\n";
                    final long lo = TestUtils.toMemory(lineA);
                    try {
                        Assert.assertEquals(LineTcpParser.ParseResult.MEASUREMENT_COMPLETE, parser.of(lo).parseMeasurement(lo + lineA.length()));
                        final WalTableUpdateDetails tud = cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, parser, symPool);
                        appender.appendToWal(AllowAllSecurityContext.INSTANCE, parser, tud);
                    } finally {
                        Unsafe.free(lo, lineA.length(), MemoryTag.NATIVE_DEFAULT);
                    }
                    Assert.assertThrows(CairoException.class, cache::commitAll);
                    Assert.assertTrue("post-acceptance failure must latch hasCommittedAny()", cache.hasCommittedAny());
                } finally {
                    appender.close();
                    parser.close();
                }
            } finally {
                stagedEngine.close();
            }
        });
    }

    private static WalTableUpdateDetails appendLine(
            LineHttpTudCache cache,
            LineTcpParser parser,
            LineWalAppender appender,
            WeakClosableObjectPool<SymbolCache> symPool,
            SecurityContext securityContext,
            String line
    ) throws Exception {
        final long lo = TestUtils.toMemory(line);
        try {
            Assert.assertEquals(LineTcpParser.ParseResult.MEASUREMENT_COMPLETE, parser.of(lo).parseMeasurement(lo + line.length()));
            final WalTableUpdateDetails tud = cache.getTableUpdateDetails(securityContext, parser, symPool);
            appender.appendToWal(securityContext, parser, tud);
            return tud;
        } finally {
            Unsafe.free(lo, line.length(), MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static class TestStagedWriter implements io.questdb.cairo.TableWriterAPI, io.questdb.cairo.StagedTableWriter {
        private final AtomicInteger acceptCalls;
        private final io.questdb.cairo.TableWriterAPI delegate;
        private final java.util.concurrent.atomic.AtomicBoolean failCommitAfterAccept;
        private final java.util.concurrent.atomic.AtomicBoolean acceptedFlag;
        private final AtomicInteger prepareCalls;

        private TestStagedWriter(
                io.questdb.cairo.TableWriterAPI delegate,
                AtomicInteger prepareCalls,
                AtomicInteger acceptCalls,
                java.util.concurrent.atomic.AtomicBoolean failCommitAfterAccept,
                java.util.concurrent.atomic.AtomicBoolean acceptedFlag
        ) {
            this.delegate = delegate;
            this.prepareCalls = prepareCalls;
            this.acceptCalls = acceptCalls;
            this.failCommitAfterAccept = failCommitAfterAccept;
            this.acceptedFlag = acceptedFlag;
        }

        @Override
        public void acceptAndPublishStagedCommit() {
            acceptCalls.incrementAndGet();
            delegate.commit();
        }

        @Override
        public void addColumn(CharSequence name, int type, SecurityContext securityContext) {
            delegate.addColumn(name, type, securityContext);
        }

        @Override
        public void addColumn(CharSequence name, int type, int symbolCapacity, boolean symbolCacheFlag, byte indexType, int indexCapacity, boolean sequential, SecurityContext securityContext) {
            delegate.addColumn(name, type, symbolCapacity, symbolCacheFlag, indexType, indexCapacity, sequential, securityContext);
        }

        @Override
        public long apply(io.questdb.griffin.engine.ops.AlterOperation alterOp, boolean contextAllowsAnyStructureChanges) {
            return delegate.apply(alterOp, contextAllowsAnyStructureChanges);
        }

        @Override
        public long apply(io.questdb.griffin.engine.ops.UpdateOperation operation) {
            return delegate.apply(operation);
        }

        @Override
        public void awaitStagedPublicationRetry(long deadlineNanos) {
        }

        @Override
        public void close() {
            delegate.close();
        }

        @Override
        public void commit() {
            if (failCommitAfterAccept.get()) {
                acceptedFlag.set(true);
                throw CairoException.nonCritical().put("injected post-acceptance commit failure");
            }
            delegate.commit();
        }

        @Override
        public void finishStagedCommit(Throwable failure) {
            if (failure != null) {
                delegate.rollback();
            }
        }

        @Override
        public io.questdb.cairo.sql.TableRecordMetadata getMetadata() {
            return delegate.getMetadata();
        }

        @Override
        public long getMetadataVersion() {
            return delegate.getMetadataVersion();
        }

        @Override
        public int getSymbolCountWatermark(int columnIndex) {
            return delegate.getSymbolCountWatermark(columnIndex);
        }

        @Override
        public TableToken getTableToken() {
            return delegate.getTableToken();
        }

        @Override
        public long getUncommittedRowCount() {
            return delegate.getUncommittedRowCount();
        }

        @Override
        public boolean hasAcceptedStagedCommit() {
            return acceptedFlag.get();
        }

        @Override
        public void ic() {
            delegate.ic();
        }

        @Override
        public void ic(long o3MaxLag) {
            delegate.ic(o3MaxLag);
        }

        @Override
        public io.questdb.cairo.TableWriter.Row newRow() {
            return delegate.newRow();
        }

        @Override
        public io.questdb.cairo.TableWriter.Row newRow(long timestamp) {
            return delegate.newRow(timestamp);
        }

        @Override
        public boolean prefersStagedCommit() {
            return false;
        }

        @Override
        public TableToken prepareForStagedCommit() {
            prepareCalls.incrementAndGet();
            return delegate.getTableToken();
        }

        @Override
        public void releaseAcquiredStagedPublication() {
        }

        @Override
        public void rollback() {
            delegate.rollback();
        }

        @Override
        public void stagePreparedCommit() {
        }

        @Override
        public boolean supportsMultipleWriters() {
            return delegate.supportsMultipleWriters();
        }

        @Override
        public void truncate() {
            delegate.truncate();
        }

        @Override
        public void truncateSoft() {
            delegate.truncateSoft();
        }

        @Override
        public boolean tryAcquireStagedPublication() {
            return true;
        }
    }

    @Test
    public void testAppendAuthorizesViewLineWithoutTimestampFirst() throws Exception {
        // The appender refuses a view line without a timestamp after the insert authorization that the view's commit
        // runs first: an identity without INSERT on the view gets its authorization refusal, as it does for a view
        // line with a timestamp.
        assertMemoryLeak(() -> {
            createBackfillableView();
            final InsertRefusingContext refusingContext = new InsertRefusingContext("v");
            refusingContext.isRefusing = true;
            final long viewSeqTxn = seqTxn("v");
            try (IlpRequest request = new IlpRequest()) {
                final Throwable failure = request.appendFailure(refusingContext, "v,sym=a price=95.0");
                Assert.assertTrue(failure instanceof CairoException);
                final CairoException e = (CairoException) failure;
                Assert.assertTrue(e.isAuthorizationError());
                TestUtils.assertEquals("insert refused [table=v]", e.getFlyweightMessage());
                Assert.assertTrue("the line reached the view's writer", request.failedLineTud.isFirstRow());
                request.discard();
            }
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            drainWalAndMatViewQueues();
            assertViewRowsUnchanged();
        });
    }

    @Test
    public void testAppendRefusesViewLineWithoutTimestamp() throws Exception {
        // A view line without a timestamp takes the server's time, which lies past every floor of the frozen zone by at
        // least the REFRESH LIMIT, at every replay: the appender refuses it as a line error before the row reaches the
        // view's writer, and the request commits nothing. The connection's next request lands a frozen-zone view row.
        assertMemoryLeak(() -> {
            createBackfillableView();
            try (IlpRequest request = new IlpRequest()) {
                request.append(AllowAllSecurityContext.INSTANCE, "t x=1i " + micros("2024-09-10T00:00"));
                final long tSeqTxn = seqTxn("t");
                final long viewSeqTxn = seqTxn("v");
                final Throwable failure = request.appendFailure(AllowAllSecurityContext.INSTANCE, "v,sym=a price=95.0");
                Assert.assertTrue(failure instanceof LineProtocolException);
                TestUtils.assertEquals(SERVER_TIMESTAMP_MESSAGE, ((LineProtocolException) failure).getFlyweightMessage());
                Assert.assertTrue("the line reached the view's writer", request.failedLineTud.isFirstRow());
                // a line error commits nothing: the request ends with the rollback of every table
                request.clear();
                Assert.assertEquals(tSeqTxn, seqTxn("t"));
                Assert.assertEquals(viewSeqTxn, seqTxn("v"));

                request.append(AllowAllSecurityContext.INSTANCE, "v,sym=a price=7.0 " + micros("2024-09-10T08:00"));
                request.commitAll();
                Assert.assertEquals(tSeqTxn, seqTxn("t"));
                Assert.assertEquals(viewSeqTxn + 1, seqTxn("v"));
            }
            drainWalAndMatViewQueues();
            assertRowCount("t", 0);
            assertQuery("v").noLeakCheck().timestamp("ts").expectSize().returns("""
                    sym\tprice\tts
                    a\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testAppendTakesServerTimeForTableLineWithoutTimestamp() throws Exception {
        // Only a materialized view refuses a line without a timestamp: a plain table's line without one takes the
        // server's time and commits.
        assertMemoryLeak(() -> {
            createBackfillableView();
            currentMicros = parseFloorPartialTimestamp("2024-09-10T05:00");
            try (IlpRequest request = new IlpRequest()) {
                final long tSeqTxn = seqTxn("t");
                request.append(AllowAllSecurityContext.INSTANCE, "t x=1i");
                request.commitAll();
                Assert.assertEquals(tSeqTxn + 1, seqTxn("t"));
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT x, ts FROM t").noLeakCheck().timestamp("ts").expectSize().returns("""
                    x\tts
                    1\t2024-09-10T05:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testCommitAllAuthorizesViewBeforeValidating() throws Exception {
        // The commit authorizes an insert before its validator reads the view's frozen zone. The check commitAll()
        // runs ahead of the first commit keeps that order, so an identity without INSERT on the view gets its
        // authorization refusal, not the managed-zone message, which carries the base table's latest bucket.
        assertMemoryLeak(() -> {
            createBackfillableView();
            final InsertRefusingContext refusingContext = new InsertRefusingContext("v");
            refusingContext.isRefusing = true;
            try (IlpRequest request = new IlpRequest()) {
                request.append(AllowAllSecurityContext.INSTANCE, "t x=1i " + micros("2024-09-10T00:00"));
                request.append(refusingContext, "v,sym=a price=95.0 " + micros("2024-09-10T12:45"));
                final long tSeqTxn = seqTxn("t");
                final long viewSeqTxn = seqTxn("v");
                final Throwable failure = request.commitAllFailure();
                Assert.assertTrue(failure instanceof CairoException);
                final CairoException e = (CairoException) failure;
                Assert.assertTrue(e.isAuthorizationError());
                TestUtils.assertEquals("insert refused [table=v]", e.getFlyweightMessage());
                Assert.assertEquals(tSeqTxn, seqTxn("t"));
                Assert.assertEquals(viewSeqTxn, seqTxn("v"));
                request.discard();
            }
            assertRowCount("t", 0);
        });
    }

    @Test
    public void testCommitAllRefusesManagedZoneViewRowBeforeFirstCommit() throws Exception {
        // A view row in the managed zone refuses its request before any table of the request commits: the tables
        // the request names before the view commit nothing either, so a client that sends the request again cannot
        // commit them twice. The refusal carries the marker of a refusal that a later replay can pass, once refreshes,
        // base rows and the clock move the boundary past the row: the client sends the request again.
        assertMemoryLeak(() -> {
            createBackfillableView();
            try (IlpRequest request = new IlpRequest()) {
                request.append(AllowAllSecurityContext.INSTANCE, "t x=1i " + micros("2024-09-10T00:00"));
                request.append(AllowAllSecurityContext.INSTANCE, "t2 x=1i " + micros("2024-09-10T00:00"));
                request.append(AllowAllSecurityContext.INSTANCE, "v,sym=a price=95.0 " + micros("2024-09-10T12:45"));
                final long tSeqTxn = seqTxn("t");
                final long t2SeqTxn = seqTxn("t2");
                final long viewSeqTxn = seqTxn("v");
                final Throwable failure = request.commitAllFailure();
                Assert.assertTrue(failure instanceof CairoException);
                final CairoException e = (CairoException) failure;
                TestUtils.assertEquals(MANAGED_ZONE_MESSAGE, e.getFlyweightMessage());
                Assert.assertTrue(e.isManagedZoneRefusal());
                Assert.assertFalse(e.isSchemaMismatch());
                Assert.assertEquals(tSeqTxn, seqTxn("t"));
                Assert.assertEquals(t2SeqTxn, seqTxn("t2"));
                Assert.assertEquals(viewSeqTxn, seqTxn("v"));
                request.discard();

                // the connection's next request commits
                request.append(AllowAllSecurityContext.INSTANCE, "t x=2i " + micros("2024-09-10T00:00"));
                request.append(AllowAllSecurityContext.INSTANCE, "v,sym=a price=7.0 " + micros("2024-09-10T08:00"));
                request.commitAll();
                Assert.assertEquals(tSeqTxn + 1, seqTxn("t"));
                Assert.assertEquals(t2SeqTxn, seqTxn("t2"));
                Assert.assertEquals(viewSeqTxn + 1, seqTxn("v"));
            }
            drainWalAndMatViewQueues();
            assertQuery("SELECT x FROM t").noLeakCheck().expectSize().returns("x\n2\n");
            assertRowCount("t2", 0);
            assertQuery("v").noLeakCheck().timestamp("ts").expectSize().returns("""
                    sym\tprice\tts
                    a\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testCommitAllSkipsDroppedViewEntry() throws Exception {
        // A dropped table's rows are discarded, not committed, so the check ahead of the commits skips its entry as
        // the commit loop does.
        assertMemoryLeak(() -> {
            createBackfillableView();
            try (IlpRequest request = new IlpRequest()) {
                request.append(AllowAllSecurityContext.INSTANCE, "t x=1i " + micros("2024-09-10T00:00"));
                final WalTableUpdateDetails viewTud = request.append(AllowAllSecurityContext.INSTANCE, "v,sym=a price=95.0 " + micros("2024-09-10T12:45"));
                viewTud.setIsDropped();
                final long tSeqTxn = seqTxn("t");
                final long viewSeqTxn = seqTxn("v");
                request.commitAll();
                Assert.assertEquals(tSeqTxn + 1, seqTxn("t"));
                Assert.assertEquals(viewSeqTxn, seqTxn("v"));
            }
            drainWalAndMatViewQueues();
            assertRowCount("t", 1);
        });
    }

    @Test
    public void testCommitAllSkipsRowlessViewEntry() throws Exception {
        // The connection keeps the view's entry from an earlier request, bound to that request's identity. A request
        // that writes no view row does not commit the view, so it does not authorize the view's entry either.
        assertMemoryLeak(() -> {
            createBackfillableView();
            final InsertRefusingContext context = new InsertRefusingContext("v");
            try (IlpRequest request = new IlpRequest()) {
                request.append(context, "v,sym=a price=7.0 " + micros("2024-09-10T08:00"));
                request.commitAll();
                request.clear();

                context.isRefusing = true;
                final long tSeqTxn = seqTxn("t");
                request.append(context, "t x=1i " + micros("2024-09-10T00:00"));
                request.commitAll();
                Assert.assertEquals(tSeqTxn + 1, seqTxn("t"));
            }
            drainWalAndMatViewQueues();
            assertRowCount("t", 1);
        });
    }

    @Test
    public void testCommitAllValidatesEachViewOnceBeforeItsCommit() throws Exception {
        // The check ahead of the commits runs the view's validator once per request, whatever the view's row count,
        // and once more at the view's own commit. A request without view rows does not run it, and a plain table's
        // rows meet only its commit's validator.
        assertMemoryLeak(() -> {
            createBackfillableView();
            final TableToken viewToken = engine.verifyTableName("v");
            final AtomicInteger validationCount = new AtomicInteger();
            try (IlpRequest request = new IlpRequest()) {
                final WalTableUpdateDetails viewTud = request.append(AllowAllSecurityContext.INSTANCE, "v,sym=a price=1.0 " + micros("2024-09-10T00:00"));
                final MatViewBackfillValidator validator = new MatViewBackfillValidator(engine, viewToken);
                final WalWriter viewWriter = (WalWriter) viewTud.getWriter();
                viewWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                    validationCount.incrementAndGet();
                    validator.validate(txnType, dedupMode, txnMinTs, txnMaxTs);
                });
                try {
                    final long firstTs = micros("2024-09-10T00:00");
                    for (int i = 1; i < 1_000; i++) {
                        request.append(AllowAllSecurityContext.INSTANCE, "v,sym=a price=1.0 " + (firstTs + i * 1_000_000L));
                    }
                    request.commitAll();
                    Assert.assertEquals(2, validationCount.get());

                    final WalTableUpdateDetails plainTud = request.append(AllowAllSecurityContext.INSTANCE, "t x=1i " + micros("2024-09-10T00:00"));
                    // the pool gives a plain table's writer no validator; this one counts the checks of its rows
                    final WalWriter plainWriter = (WalWriter) plainTud.getWriter();
                    final AtomicInteger plainValidationCount = new AtomicInteger();
                    plainWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> plainValidationCount.incrementAndGet());
                    try {
                        request.commitAll();
                    } finally {
                        plainWriter.setPreCommitValidator(null);
                    }
                    Assert.assertEquals(2, validationCount.get());
                    Assert.assertEquals(1, plainValidationCount.get());
                } finally {
                    // the pool's writer goes back with the validator the pool gives every view writer
                    viewWriter.setPreCommitValidator(new MatViewBackfillValidator(engine, viewToken));
                }
            }
            drainWalAndMatViewQueues();
            assertRowCount("t", 1);
            assertQuery("SELECT count() FROM v WHERE ts < '2024-09-10T01:00'").noLeakCheck().noRandomAccess().expectSize().returns("count\n1000\n");
        });
    }

    @Test
    public void testCommitAllViewRefusedAtCommitAfterEarlyCheck() throws Exception {
        // The frozen zone can shrink between the check ahead of the commits and the view's own commit, as when a refresh
        // starts in between and publishes its running floor. The commit's own check then refuses the view after the
        // tables ahead of it committed: the refusal carries the marker of a refusal that a later replay can pass, so the
        // client sends the request again, and the replay commits those tables again, the at-least-once cost of a retry.
        // A validator that accepts its first call and refuses the second forces that order.
        assertMemoryLeak(() -> {
            createBackfillableView();
            final TableToken viewToken = engine.verifyTableName("v");
            final AtomicInteger validationCount = new AtomicInteger();
            try (IlpRequest request = new IlpRequest()) {
                request.append(AllowAllSecurityContext.INSTANCE, "t x=1i " + micros("2024-09-10T00:00"));
                final WalTableUpdateDetails viewTud = request.append(AllowAllSecurityContext.INSTANCE, "v,sym=a price=7.0 " + micros("2024-09-10T08:00"));
                final WalWriter viewWriter = (WalWriter) viewTud.getWriter();
                viewWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                    if (validationCount.incrementAndGet() > 1) {
                        throw CairoException.managedZoneRefusal().put("frozen zone moved [view=v]");
                    }
                });
                try {
                    final long tSeqTxn = seqTxn("t");
                    final long viewSeqTxn = seqTxn("v");
                    final Throwable failure = request.commitAllFailure();
                    Assert.assertTrue(failure instanceof CairoException);
                    final CairoException e = (CairoException) failure;
                    TestUtils.assertEquals("frozen zone moved [view=v]", e.getFlyweightMessage());
                    Assert.assertTrue(e.isManagedZoneRefusal());
                    Assert.assertEquals(2, validationCount.get());
                    Assert.assertEquals(tSeqTxn + 1, seqTxn("t"));
                    Assert.assertEquals(viewSeqTxn, seqTxn("v"));
                } finally {
                    viewWriter.setPreCommitValidator(new MatViewBackfillValidator(engine, viewToken));
                }
                request.discard();
            }
            drainWalAndMatViewQueues();
            assertRowCount("t", 1);
            assertQuery("SELECT count() FROM v WHERE ts = '2024-09-10T08:00'").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testCommitAllViewRefusedAtCommitAfterEarlyCheckRollbackFault() throws Exception {
        // As testCommitAllViewRefusedAtCommitAfterEarlyCheck(), with Files.PAGE_SIZE / 16 + 1 view rows, whose 16-byte WAL
        // timestamps span two WAL append pages of Files.PAGE_SIZE, and the rollback of the refused transaction failing:
        // the files facade fails the mmap that remaps its first page. The refusal carries the fault as suppressed, which
        // the table's entry logs with the refusal and both stack traces, and the WAL writer logs the fault, which
        // distressed it, as a critical line with its stack trace. The request discards its rows, the pool expels the
        // writer, and a new connection's request lands a frozen-zone row through a new one.
        setProperty(PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE, Files.PAGE_SIZE);
        final RollbackFaultFacade ff = new RollbackFaultFacade();
        assertMemoryLeak(ff, () -> {
            createBackfillableView();
            final TableToken viewToken = engine.verifyTableName("v");
            final AtomicInteger validationCount = new AtomicInteger();
            final AtomicReference<CairoException> refusal = new AtomicReference<>();
            final long viewSeqTxn = seqTxn("v");
            final LogCapture capture = new LogCapture();
            try {
                final int walId;
                try (IlpRequest request = new IlpRequest()) {
                    final long frozenLo = micros("2024-09-10T00:00");
                    WalTableUpdateDetails viewTud = null;
                    for (int i = 0, n = (int) (Files.PAGE_SIZE / 16 + 1); i < n; i++) {
                        viewTud = request.append(AllowAllSecurityContext.INSTANCE, "v,sym=a price=1.0 " + (frozenLo + i));
                    }
                    final WalWriter viewWriter = (WalWriter) viewTud.getWriter();
                    walId = viewWriter.getWalId();
                    viewWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                        if (validationCount.incrementAndGet() > 1) {
                            ff.faultThread = Thread.currentThread();
                            refusal.set(CairoException.managedZoneRefusal().put("frozen zone moved [view=v]"));
                            throw refusal.get();
                        }
                    });
                    try {
                        capture.start();
                        final Throwable failure = request.commitAllFailure();
                        Assert.assertSame(refusal.get(), failure);
                        final CairoException e = (CairoException) failure;
                        TestUtils.assertEquals("frozen zone moved [view=v]", e.getFlyweightMessage());
                        Assert.assertTrue(e.isManagedZoneRefusal());
                        final Throwable[] suppressed = e.getSuppressed();
                        Assert.assertEquals(1, suppressed.length);
                        Assert.assertTrue(suppressed[0] instanceof CairoException);
                        final CairoException fault = (CairoException) suppressed[0];
                        Assert.assertTrue(fault.isCritical());
                        Assert.assertTrue(
                                fault.getMessage(),
                                Pattern.matches("could not mmap column \\[fd=\\d+, size=" + Files.PAGE_SIZE + ']', fault.getFlyweightMessage())
                        );
                        Assert.assertEquals(2, validationCount.get());
                        Assert.assertEquals(1, ff.faultCount.get());
                        Assert.assertTrue(viewWriter.isDistressed());
                        Assert.assertEquals(viewSeqTxn, seqTxn("v"));
                    } finally {
                        viewWriter.setPreCommitValidator(new MatViewBackfillValidator(engine, viewToken));
                    }
                    request.discard();
                }
                Assert.assertEquals(0, engine.getBusyWalWriterCount());
                capture.drain();
                assertLogCount(capture, "Z C i\\.q\\.c\\.w\\.WalWriter ", 1);
                assertLogCount(
                        capture,
                        "Z C i\\.q\\.c\\.w\\.WalWriter could not roll back the refused transaction, WAL writer will be closed \\[table=v~\\d+, walId="
                                + walId + ", ex=" + MMAP_FAULT_REGEX + "\\r?\\n(\\tat [^\\n]*\\n)+]\\r?\\n",
                        1
                );
                assertLogCount(
                        capture,
                        "Z E i\\.q\\.c\\.l\\.t\\.TableUpdateDetails could not commit \\[table=v~\\d+, e="
                                + Pattern.quote("io.questdb.cairo.CairoException: [-1] frozen zone moved [view=v]")
                                + "\\r?\\n(\\tat [^\\n]*\\n)+\\tSuppressed: " + MMAP_FAULT_REGEX + "\\r?\\n",
                        1
                );
            } finally {
                capture.stop();
            }
            Assert.assertEquals(viewSeqTxn, seqTxn("v"));

            try (IlpRequest request = new IlpRequest()) {
                request.append(AllowAllSecurityContext.INSTANCE, "v,sym=a price=7.0 " + micros("2024-09-10T08:00"));
                request.commitAll();
            }
            Assert.assertEquals(viewSeqTxn + 1, seqTxn("v"));
            drainWalAndMatViewQueues();
            // none of the refused rows landed
            assertQuery("v").noLeakCheck().timestamp("ts").expectSize().returns("""
                    sym\tprice\tts
                    a\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testGetTableUpdateDetailsRefusesViewWithPendingLimitAsRetriable() throws Exception {
        // The backfill gate refuses a view without REFRESH LIMIT. While a SET REFRESH LIMIT waits in the view's WAL, the
        // WAL apply opens the gate without user action, so the lookup refuses with the managed-zone marker, which the
        // processor answers with a status the sender retries; without one on its way, with the line error that the
        // sender does not retry. Once the limit applies, the connection's next request lands a frozen-zone row.
        assertMemoryLeak(() -> {
            createBackfillableView();
            execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 0 HOUR");
            drainWalAndMatViewQueues();
            final String line = "v,sym=b price=7.0 " + micros("2024-09-10T08:00");
            try (IlpRequest request = new IlpRequest()) {
                final Throwable permanent = request.lookUpFailure(line);
                Assert.assertTrue(permanent instanceof LineHttpTudCache.TableCreateException);
                Assert.assertEquals("cannot modify materialized view", ((LineHttpTudCache.TableCreateException) permanent).getMsg());
                TestUtils.assertEquals("v", ((LineHttpTudCache.TableCreateException) permanent).getToken());

                execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
                final Throwable retriable = request.lookUpFailure(line);
                Assert.assertTrue(retriable instanceof CairoException);
                final CairoException e = (CairoException) retriable;
                TestUtils.assertEquals("cannot modify materialized view until its REFRESH LIMIT applies [view=v]", e.getFlyweightMessage());
                Assert.assertTrue(e.isManagedZoneRefusal());
                Assert.assertFalse(e.isSchemaMismatch());
                Assert.assertFalse(e.isCritical());
                request.clear();

                drainWalAndMatViewQueues();
                final long viewSeqTxn = seqTxn("v");
                request.append(AllowAllSecurityContext.INSTANCE, line);
                request.commitAll();
                Assert.assertEquals(viewSeqTxn + 1, seqTxn("v"));
            }
            drainWalAndMatViewQueues();
            assertQuery("v").noLeakCheck().timestamp("ts").expectSize().returns("""
                    sym\tprice\tts
                    b\t7.0\t2024-09-10T08:00:00.000000Z
                    a\t1.0\t2024-09-10T09:00:00.000000Z
                    a\t2.0\t2024-09-10T12:00:00.000000Z
                    """);
        });
    }

    @Test
    public void testResetAndDistressedClearReleaseFreedEntries() throws Exception {
        // Only writer closes that succeed: when a free throws, reset() and clear() stop at
        // that entry and do not clear the table map.
        assertMemoryLeak(() -> {
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            final DefaultColumnTypes defaultColumnTypes = new DefaultColumnTypes(lineConfig);
            // The 16th lookup grows the table map, and the 17th lands in the grown map.
            final int tableCount = 17;
            for (int t = 0; t < tableCount; t++) {
                execute("CREATE TABLE l_t" + t + " (val LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            }
            for (boolean isDistressedClear : new boolean[]{false, true}) {
                final String freeAll = isDistressedClear ? "distressed clear" : "reset";
                // The parser and the symbol cache pool as LineHttpProcessorState builds them, and
                // closed in its order: the cache, the pool, the parser.
                try (
                        LineTcpParser parser = new LineTcpParser();
                        WeakClosableObjectPool<SymbolCache> symbolCachePool = new WeakClosableObjectPool<>(
                                () -> new SymbolCache(lineConfig.getMicrosecondClock(), lineConfig.getSymbolCacheWaitUsBeforeReload()),
                                5
                        );
                        LineHttpTudCache cache = new LineHttpTudCache(engine, true, false, defaultColumnTypes, PartitionBy.DAY)
                ) {
                    final ObjList<WeakReference<Object>> freed = openAndFreeAll(
                            freeAll, cache, parser, symbolCachePool, tableCount, isDistressedClear);
                    assertUnreachable(freeAll + ": freed entries still reachable", freed);

                    // The cache goes on serving tables. Using it here also keeps it reachable
                    // through the collection above.
                    Assert.assertNotNull(freeAll, lookUp(cache, parser, symbolCachePool, "l_t0"));
                }
            }
        });
    }

    @Test
    public void testPartialCommitFailureMapsToHttp409Conflict() throws Exception {
        assertMemoryLeak(() -> {
            createBackfillableView();
            final TableToken viewToken = engine.verifyTableName("v");
            final AtomicInteger validationCount = new AtomicInteger();
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            // Install a preCommitValidator on the pooled view WalWriter so validatePreCommit passes (call 1),
            // table 't' commits, and then view 'v' fails with a non-managed-zone commit error (call 2) -> HTTP 409.
            final WalWriter pooledViewWriter = engine.getWalWriter(viewToken);
            pooledViewWriter.setPreCommitValidator((txnType, dedupMode, txnMinTs, txnMaxTs) -> {
                if (validationCount.incrementAndGet() > 1) {
                    throw CairoException.nonCritical().put("injected second-table commit failure");
                }
            });
            pooledViewWriter.close();
            try (LineHttpProcessorState state = new LineHttpProcessorState(1024, 1024, engine, lineConfig)) {
                state.of(1, CommonUtils.TIMESTAMP_UNIT_MICROS, AllowAllSecurityContext.INSTANCE);
                final String payload = "t x=1i " + micros("2024-09-10T00:00")
                        + "\nv,sym=a price=7.0 " + micros("2024-09-10T08:00") + "\n";
                final long lo = TestUtils.toMemory(payload);
                try {
                    state.parse(lo, lo + payload.length());
                    state.onMessageComplete();
                } finally {
                    Unsafe.free(lo, payload.length(), MemoryTag.NATIVE_DEFAULT);
                }
                Assert.assertTrue(state.isOk());
                state.commit();
                Assert.assertEquals(409, state.getHttpResponseCode());
            } finally {
                try (WalWriter cleanup = engine.getWalWriter(viewToken)) {
                    cleanup.setPreCommitValidator(new MatViewBackfillValidator(engine, viewToken));
                }
            }
            drainWalAndMatViewQueues();
            assertRowCount("t", 1);
            assertQuery("SELECT count() FROM v WHERE ts = '2024-09-10T08:00'").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    private static void assertLogCount(LogCapture capture, String regex, int expectedCount) {
        Assert.assertEquals(regex, expectedCount, capture.countLoggedRE(regex));
    }

    // Collects garbage until no referent is reachable, then asserts that none is. A full
    // collection, which System.gc() runs under the suite's ParallelGC, clears the weak
    // reference of every unreachable object; the retries cover a request the JVM skipped.
    private static void assertUnreachable(String what, ObjList<WeakReference<Object>> refs) {
        int reachableCount = refs.size();
        for (int attempt = 0; attempt < 20 && reachableCount > 0; attempt++) {
            System.gc();
            reachableCount = 0;
            for (int i = 0, n = refs.size(); i < n; i++) {
                if (refs.getQuick(i).get() != null) {
                    reachableCount++;
                }
            }
        }
        Assert.assertEquals(what, 0, reachableCount);
    }

    // A WAL base table with rows at 09:10 and 12:00 on 2024-09-10 and a view v of its 1h buckets with REFRESH LIMIT
    // 1 HOUR: base max 12:00 puts the boundary bucket floor at 11:00. Plain WAL tables t and t2 take other rows.
    private static void createBackfillableView() throws Exception {
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
        execute("CREATE MATERIALIZED VIEW v AS (SELECT sym, last(price) price, ts FROM base_price SAMPLE BY 1h)");
        drainWalAndMatViewQueues();
        execute("ALTER MATERIALIZED VIEW v SET REFRESH LIMIT 1 HOUR");
        execute("CREATE TABLE t (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE t2 (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        drainWalAndMatViewQueues();
        Assert.assertTrue(engine.isBackfillableMatView(engine.verifyTableName("v")));
    }

    // Parses one ILP line for the table and looks the table up with the parsed line, as
    // LineHttpProcessorState does for every line.
    private static WalTableUpdateDetails lookUp(
            LineHttpTudCache cache,
            LineTcpParser parser,
            WeakClosableObjectPool<SymbolCache> symbolCachePool,
            String tableName
    ) throws LineHttpTudCache.TableCreateException {
        final String line = tableName + " val=1i 1000000\n";
        final long lo = TestUtils.toMemory(line);
        try {
            Assert.assertEquals(LineTcpParser.ParseResult.MEASUREMENT_COMPLETE, parser.of(lo).parseMeasurement(lo + line.length()));
            return cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, parser, symbolCachePool);
        } finally {
            Unsafe.free(lo, line.length(), MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static long micros(String timestamp) {
        return parseFloorPartialTimestamp(timestamp);
    }

    // Opens an entry for each table, then frees them all with reset() or the distressed
    // clear(). Returns weak references to the freed entries and nothing else: no frame of
    // the caller keeps them.
    private static ObjList<WeakReference<Object>> openAndFreeAll(
            String freeAll,
            LineHttpTudCache cache,
            LineTcpParser parser,
            WeakClosableObjectPool<SymbolCache> symbolCachePool,
            int tableCount,
            boolean isDistressedClear
    ) throws LineHttpTudCache.TableCreateException {
        final ObjList<WeakReference<Object>> refs = new ObjList<>();
        for (int t = 0; t < tableCount; t++) {
            final WalTableUpdateDetails tud = lookUp(cache, parser, symbolCachePool, "l_t" + t);
            Assert.assertNotNull(freeAll, tud);
            refs.add(new WeakReference<>(tud));
        }
        if (isDistressedClear) {
            cache.setDistressed();
            cache.clear();
        } else {
            cache.reset();
        }
        return refs;
    }

    private static long seqTxn(String tableName) {
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName(tableName));
    }

    private void assertRowCount(String tableName, long expectedCount) throws Exception {
        assertQuery("SELECT count() FROM " + tableName).noLeakCheck().noRandomAccess().expectSize().returns("count\n" + expectedCount + "\n");
    }

    private void assertViewRowsUnchanged() throws Exception {
        assertQuery("v").noLeakCheck().timestamp("ts").expectSize().returns("""
                sym\tprice\tts
                a\t1.0\t2024-09-10T09:00:00.000000Z
                a\t2.0\t2024-09-10T12:00:00.000000Z
                """);
    }

    // Refuses an insert into one table while isRefusing is set, as an identity without INSERT on it.
    private static class InsertRefusingContext extends AllowAllSecurityContext {
        private final String refusedTableName;
        private volatile boolean isRefusing;

        private InsertRefusingContext(String refusedTableName) {
            this.refusedTableName = refusedTableName;
        }

        @Override
        public void authorizeInsert(TableToken tableToken) {
            if (isRefusing && tableToken.getTableName().equals(refusedTableName)) {
                throw CairoException.authorization().put("insert refused [table=").put(tableToken.getTableName()).put(']');
            }
        }
    }

    // Fails the next mmap of the thread that a test arms it for, once, and counts the failures.
    private static class RollbackFaultFacade extends TestFilesFacadeImpl {
        private final AtomicInteger faultCount = new AtomicInteger();
        private volatile Thread faultThread;

        @Override
        public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
            if (faultThread == Thread.currentThread()) {
                faultThread = null;
                faultCount.incrementAndGet();
                return FilesFacade.MAP_FAILED;
            }
            return super.mmap(fd, len, offset, flags, memoryTag);
        }
    }

    // The table cache, the parser and the appender of one ILP/HTTP connection, as LineHttpProcessorState holds them.
    // Lines append in micros, as the request's default precision.
    private class IlpRequest implements AutoCloseable {
        private final LineWalAppender appender;
        private final LineHttpTudCache cache;
        private final LineTcpParser parser = new LineTcpParser();
        private final WeakClosableObjectPool<SymbolCache> symbolCachePool;
        // the table entry of the line that appendFailure() appended
        private WalTableUpdateDetails failedLineTud;

        private IlpRequest() {
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            symbolCachePool = new WeakClosableObjectPool<>(
                    () -> new SymbolCache(lineConfig.getMicrosecondClock(), lineConfig.getSymbolCacheWaitUsBeforeReload()),
                    5
            );
            cache = new LineHttpTudCache(engine, true, true, new DefaultColumnTypes(lineConfig), PartitionBy.DAY);
            appender = new LineWalAppender(
                    true,
                    false,
                    CommonUtils.TIMESTAMP_UNIT_MICROS,
                    configuration.getMaxFileNameLength(),
                    configuration.getMaxSqlRecompileAttempts()
            );
        }

        @Override
        public void close() {
            // closed in LineHttpProcessorState's order: the appender, the cache, the pool, the parser
            appender.close();
            cache.close();
            symbolCachePool.close();
            parser.close();
        }

        WalTableUpdateDetails append(SecurityContext securityContext, String line) throws Exception {
            final String terminatedLine = line + '\n';
            final long lo = TestUtils.toMemory(terminatedLine);
            try {
                Assert.assertEquals(LineTcpParser.ParseResult.MEASUREMENT_COMPLETE, parser.of(lo).parseMeasurement(lo + terminatedLine.length()));
                final WalTableUpdateDetails tud = cache.getTableUpdateDetails(securityContext, parser, symbolCachePool);
                appender.appendToWal(securityContext, parser, tud);
                return tud;
            } finally {
                Unsafe.free(lo, terminatedLine.length(), MemoryTag.NATIVE_DEFAULT);
            }
        }

        // Appends a line that must fail and returns what the append threw; failedLineTud keeps the line's table entry.
        Throwable appendFailure(SecurityContext securityContext, String line) throws Exception {
            final String terminatedLine = line + '\n';
            final long lo = TestUtils.toMemory(terminatedLine);
            try {
                Assert.assertEquals(LineTcpParser.ParseResult.MEASUREMENT_COMPLETE, parser.of(lo).parseMeasurement(lo + terminatedLine.length()));
                failedLineTud = cache.getTableUpdateDetails(securityContext, parser, symbolCachePool);
                try {
                    appender.appendToWal(securityContext, parser, failedLineTud);
                } catch (Throwable th) {
                    return th;
                }
            } finally {
                Unsafe.free(lo, terminatedLine.length(), MemoryTag.NATIVE_DEFAULT);
            }
            throw new AssertionError("expected the append to fail: " + line);
        }

        // Looks up the table of a line whose lookup must fail, as LineHttpProcessorState does for every line, and returns
        // what the lookup threw.
        Throwable lookUpFailure(String line) {
            final String terminatedLine = line + '\n';
            final long lo = TestUtils.toMemory(terminatedLine);
            try {
                Assert.assertEquals(LineTcpParser.ParseResult.MEASUREMENT_COMPLETE, parser.of(lo).parseMeasurement(lo + terminatedLine.length()));
                try {
                    cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, parser, symbolCachePool);
                } catch (Throwable th) {
                    return th;
                }
            } finally {
                Unsafe.free(lo, terminatedLine.length(), MemoryTag.NATIVE_DEFAULT);
            }
            throw new AssertionError("expected the lookup to fail: " + line);
        }

        // what LineHttpProcessorState.clear() does before the next request
        void clear() {
            cache.clear();
        }

        void commitAll() {
            try {
                cache.commitAll();
            } catch (Throwable th) {
                throw new AssertionError("commitAll() failed", th);
            }
        }

        Throwable commitAllFailure() {
            try {
                cache.commitAll();
            } catch (Throwable th) {
                return th;
            }
            throw new AssertionError("expected commitAll() to fail");
        }

        // what LineHttpProcessorState.commit() does after a failed commitAll(), then the next clear(): frees every
        // entry, and the pool rolls each writer back
        void discard() {
            cache.setDistressed();
            cache.clear();
        }
    }
}
