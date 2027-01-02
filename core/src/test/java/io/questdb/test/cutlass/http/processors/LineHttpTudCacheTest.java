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
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.security.AllowAllSecurityContext;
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
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LowerCaseUtf8SequenceObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Trimmable;
import io.questdb.std.Unsafe;
import io.questdb.std.WeakClosableObjectPool;
import io.questdb.std.Zip;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.ref.WeakReference;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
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
    public void testCloseClearAndResetFreeAllResourcesWhenWalWriterCloseThrows() throws Exception {
        // When WalWriter.doClose() or rollback() throws under SYNC, LineHttpTudCache (close/reset/clear)
        // and LineHttpProcessorState (close/onDisconnected/clear) must still close every remaining WalWriter
        // and free native ddlMem, Path, SymbolCache readers, LineTcpParser, and gzip inflateStream.
        setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        setProperty(PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE, String.valueOf(Files.PAGE_SIZE));
        final AtomicBoolean failWalCloseMsync = new AtomicBoolean();
        final AtomicBoolean failWalRollbackMmap = new AtomicBoolean();
        final AtomicBoolean msyncFired = new AtomicBoolean();
        final AtomicBoolean rollbackMmapFired = new AtomicBoolean();
        final FilesFacade customFf = new TestFilesFacadeImpl() {
            @Override
            public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                if (failWalRollbackMmap.get()
                        && StackWalker.getInstance().walk(s -> s.anyMatch(f -> "rollback".equals(f.getMethodName())))
                        && failWalRollbackMmap.compareAndSet(true, false)) {
                    rollbackMmapFired.set(true);
                    return FilesFacade.MAP_FAILED;
                }
                return super.mmap(fd, len, offset, flags, memoryTag);
            }

            @Override
            public void msync(long addr, long len, boolean async) {
                if (!async
                        && StackWalker.getInstance().walk(s -> s.anyMatch(f -> "freeColumns".equals(f.getMethodName())))
                        && failWalCloseMsync.compareAndSet(true, false)) {
                    msyncFired.set(true);
                    throw CairoException.dataSyncFailure(this, 5, "msync", "injected ilp http wal close msync EIO");
                }
                super.msync(addr, len, async);
            }
        };

        try {
            Zip.init();
            assertMemoryLeak(customFf, () -> {
                // Include a SYMBOL column so SymbolCache instances hold live native SymbolMapReaderImpls in symbolCachePool,
                // and a VARCHAR column so Case 2b crosses a WAL data append page and hits mmap during WalWriter.rollback().
                execute("CREATE TABLE t_ilp_eio_1 (s SYMBOL, txt VARCHAR, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE t_ilp_eio_2 (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final LineHttpProcessorConfiguration lineConfig =
                        new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
                final String twoTablePayload =
                        "t_ilp_eio_1,s=a v=1i 1000000000\n" +
                                "t_ilp_eio_2,s=b v=2i 2000000000\n";
                final String largeRollbackPayload =
                        "t_ilp_eio_1,s=a txt=\"" + "x".repeat((int) Files.PAGE_SIZE + 64) + "\",v=1i 1000000000\n" +
                                "t_ilp_eio_2,s=b v=2i 2000000000\n";
                final long payloadMem = TestUtils.toMemory(twoTablePayload);
                final long largeRollbackPayloadMem = TestUtils.toMemory(largeRollbackPayload);
                try {
                    // Case 1: LineHttpProcessorState.close() with 2 cached WAL writers, live SymbolCaches, and an active
                    // gzip inflateStream hits msync EIO on the 1st writer; must still close the 2nd WAL writer and free
                    // ddlMem, path, symbolCachePool (failing assertMemoryLeak if close() finally is reverted), and gzip.
                    final LineHttpProcessorState stateClose = new LineHttpProcessorState(1024, 1024, engine, lineConfig);
                    stateClose.of(1, CommonUtils.TIMESTAMP_UNIT_NANOS, AllowAllSecurityContext.INSTANCE);
                    stateClose.parse(payloadMem, payloadMem + twoTablePayload.length());
                    stateClose.setInflateStream(Zip.inflateInitGzip());
                    Assert.assertEquals(2, engine.getBusyWalWriterCount());
                    Assert.assertNotNull(engine.poisonOnDataSyncFailure(
                            CairoException.dataSyncFailureCarry(5, "fsync").put("sibling poison before state close")
                    ));
                    failWalCloseMsync.set(true);
                    try {
                        stateClose.close();
                        Assert.fail("expected CairoError from LineHttpProcessorState.close()");
                    } catch (CairoError expected) {
                        Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                    } finally {
                        failWalCloseMsync.set(false);
                        engine.resetDurabilityFailure();
                    }
                    Assert.assertTrue("msync EIO must have fired during stateClose.close()", msyncFired.get());
                    Assert.assertEquals("all cached WAL writers must be closed on close()", 0, engine.getBusyWalWriterCount());

                    // Case 2a: distressed LineHttpProcessorState.onDisconnected() hits msync EIO inside clear() ->
                    // ilpTudCache.clear() (distressed == true). clear() finally must still reset currentStatus to OK
                    // and release gzip, and onDisconnected() must catch clear()'s error and run ilpTudCache.reset().
                    msyncFired.set(false);
                    try (LineHttpProcessorState stateDisc = new LineHttpProcessorState(1024, 1024, engine, lineConfig)) {
                        stateDisc.of(2, CommonUtils.TIMESTAMP_UNIT_NANOS, AllowAllSecurityContext.INSTANCE);
                        stateDisc.parse(payloadMem, payloadMem + twoTablePayload.length());
                        Assert.assertEquals(2, engine.getBusyWalWriterCount());
                        Assert.assertNotNull(engine.poisonOnDataSyncFailure(
                                CairoException.dataSyncFailureCarry(5, "fsync").put("sibling poison before commit")
                        ));
                        // commit() catches CairoError on poisoned engine, marks ilpTudCache distressed, and sets !isOk().
                        stateDisc.commit();
                        Assert.assertFalse("failed commit must mark state not OK before disconnect", stateDisc.isOk());
                        stateDisc.setInflateStream(Zip.inflateInitGzip());
                        failWalCloseMsync.set(true);
                        try {
                            stateDisc.onDisconnected();
                            Assert.fail("expected CairoError from distressed LineHttpProcessorState.onDisconnected()");
                        } catch (CairoError expected) {
                            Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                        } finally {
                            failWalCloseMsync.set(false);
                            engine.resetDurabilityFailure();
                        }
                        Assert.assertTrue("msync EIO must have fired during distressed onDisconnected()", msyncFired.get());
                        Assert.assertTrue("clear() finally must reset status to OK even when ilpTudCache.clear() throws", stateDisc.isOk());
                        Assert.assertEquals("all cached WAL writers must be closed on distressed onDisconnected()", 0, engine.getBusyWalWriterCount());
                    }

                    // Case 2b: non-distressed LineHttpProcessorState.onDisconnected() hits rollback mmap failure inside
                    // clear() -> ilpTudCache.clear() (leaving both WAL writers in tableUpdateDetails), and then hits
                    // msync EIO during ilpTudCache.reset(). onDisconnected() must still execute ilpTudCache.reset()
                    // (failing getBusyWalWriterCount() == 0 if onDisconnected() is reverted) and fold the CairoError.
                    msyncFired.set(false);
                    rollbackMmapFired.set(false);
                    try (LineHttpProcessorState stateDisc2 = new LineHttpProcessorState(1024, 1024, engine, lineConfig)) {
                        stateDisc2.of(3, CommonUtils.TIMESTAMP_UNIT_NANOS, AllowAllSecurityContext.INSTANCE);
                        stateDisc2.parse(largeRollbackPayloadMem, largeRollbackPayloadMem + largeRollbackPayload.length());
                        Assert.assertEquals(2, engine.getBusyWalWriterCount());
                        Assert.assertNotNull(engine.poisonOnDataSyncFailure(
                                CairoException.dataSyncFailureCarry(5, "fsync").put("sibling poison before non-distressed disconnect")
                        ));
                        failWalRollbackMmap.set(true);
                        failWalCloseMsync.set(true);
                        try {
                            stateDisc2.onDisconnected();
                            Assert.fail("expected CairoError from non-distressed onDisconnected()");
                        } catch (CairoError expected) {
                            Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                            Assert.assertEquals(1, expected.getSuppressed().length);
                        } finally {
                            failWalRollbackMmap.set(false);
                            failWalCloseMsync.set(false);
                            engine.resetDurabilityFailure();
                        }
                        Assert.assertTrue("rollback mmap failure must have fired during clear()", rollbackMmapFired.get());
                        Assert.assertTrue("msync EIO must have fired during ilpTudCache.reset()", msyncFired.get());
                        Assert.assertEquals("onDisconnected() must still run reset() to close all WAL writers", 0, engine.getBusyWalWriterCount());
                    }

                    // Case 3: distressed LineHttpTudCache.clear() with 2 cached WAL writers hits msync EIO on the 1st
                    // writer; must close the 2nd writer, clear the map, and reset distressed flag.
                    msyncFired.set(false);
                    try (IlpRequest req = new IlpRequest()) {
                        req.append(AllowAllSecurityContext.INSTANCE, "t_ilp_eio_1,s=c v=3i 3000000");
                        req.append(AllowAllSecurityContext.INSTANCE, "t_ilp_eio_2,s=d v=4i 4000000");
                        Assert.assertEquals(2, engine.getBusyWalWriterCount());
                        Assert.assertNotNull(engine.poisonOnDataSyncFailure(
                                CairoException.dataSyncFailureCarry(5, "fsync").put("sibling poison before clear")
                        ));
                        failWalCloseMsync.set(true);
                        try {
                            req.discard();
                            Assert.fail("expected CairoError from distressed LineHttpTudCache.clear()");
                        } catch (CairoError expected) {
                            Assert.assertTrue(CairoException.isDataSyncFailure(expected));
                        } finally {
                            failWalCloseMsync.set(false);
                            engine.resetDurabilityFailure();
                        }
                        Assert.assertTrue("msync EIO must have fired during distressed clear()", msyncFired.get());
                        Assert.assertEquals("all cached WAL writers must be closed on distressed clear()", 0, engine.getBusyWalWriterCount());
                    }
                } finally {
                    Unsafe.free(payloadMem, twoTablePayload.length(), MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(largeRollbackPayloadMem, largeRollbackPayload.length(), MemoryTag.NATIVE_DEFAULT);
                }
            });
        } finally {
            setProperty(PropertyKey.CAIRO_COMMIT_MODE, "nosync");
            setProperty(PropertyKey.CAIRO_WAL_WRITER_DATA_APPEND_PAGE_SIZE, String.valueOf(1024 * 1024));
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
    public void testLineHttpProcessorStateEscapesMalformedUtf8AcrossAllErrorPaths() throws Exception {
        assertMemoryLeak(() -> {
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            final Utf8StringSink json = new Utf8StringSink();

            try (LineHttpProcessorState state = new LineHttpProcessorState(1024, 4096, engine, lineConfig)) {
                // 1. handleLineError(LineTcpParser) - MISSING_FIELD_VALUE
                parseLine(state, AllowAllSecurityContext.INSTANCE, new byte[]{'t', ' ', 'f', (byte) 0xFF, '\n'}, json);
                TestUtils.assertContains(json.toString(), "Field value is missing: f\\\\xFF");

                // 2. handleLineError(LineTcpParser) - MISSING_TAG_VALUE
                parseLine(state, AllowAllSecurityContext.INSTANCE, new byte[]{'t', ',', 'k', (byte) 0xFF, ' ', 'x', '=', '1', 'i', '\n'}, json);
                TestUtils.assertContains(json.toString(), "Symbol value is missing: k\\\\xFF");

                // 3. handleLineError(LineTcpParser) - INVALID_TIMESTAMP
                parseLine(state, AllowAllSecurityContext.INSTANCE, new byte[]{'t', ' ', 'x', '=', '1', 'i', ' ', '1', '2', (byte) 0xFF, '\n'}, json);
                TestUtils.assertContains(json.toString(), "Could not parse timestamp: 12\\\\xFF");

                // 4. handleLineError(LineTcpParser) - INVALID_FIELD_VALUE
                parseLine(state, AllowAllSecurityContext.INSTANCE, new byte[]{'t', ' ', 'f', (byte) 0xFF, '=', '1', (byte) 0xFE, 'i', '\n'}, json);
                TestUtils.assertContains(json.toString(), "Field: f\\\\xFF; value: 1\\\\xFEi");

                // 5. handleLineError(LineTcpParser) - INVALID_COLUMN_NAME
                parseLine(state, AllowAllSecurityContext.INSTANCE, new byte[]{'t', (byte) 0xFF, ' ', 'c', (byte) 0xFE, '\\', '\\', '=', '1', 'i', '\n'}, json);
                TestUtils.assertContains(json.toString(), "table: t\\\\xFF; invalid column name: c\\\\xFE");

                // 6. handleLineError(LineTcpParser, TableCreateException)
                parseLine(state, AllowAllSecurityContext.INSTANCE, "t?caf\u00e9 x=1i\n".getBytes(StandardCharsets.UTF_8), json);
                TestUtils.assertContains(json.toString(), "table: t?caf\u00e9; invalid table name");

                // 7. handleUnknownParseError(Throwable) - non-ASCII exception message & table name
                final SecurityContext throwingCtx = new AllowAllSecurityContext() {
                    @Override
                    public void authorizeTableCreate(int tableKind) {
                        throw new RuntimeException("unexpected caf\u00e9 failure");
                    }
                };
                parseLine(state, throwingCtx, "u_caf\u00e9 x=1i\n".getBytes(StandardCharsets.UTF_8), json);
                TestUtils.assertContains(json.toString(), "write error: u_caf\u00e9, error: java.lang.RuntimeException");

                // 8. handleCommitError(Throwable) - non-ASCII table name logged safely under LOG_PARANOIA_MODE
                execute("CREATE TABLE \"t_caf\u00e9\" (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final AtomicBoolean denyCommit = new AtomicBoolean();
                final SecurityContext denyCommitCtx = new AllowAllSecurityContext() {
                    @Override
                    public void authorizeInsert(TableToken tableToken) {
                        if (denyCommit.get()) {
                            throw CairoException.authorization().put("denied for t_caf\u00e9");
                        }
                    }
                };
                final byte[] commitLine = "t_caf\u00e9 x=1i\n".getBytes(StandardCharsets.UTF_8);
                final long ptr = Unsafe.malloc(commitLine.length, MemoryTag.NATIVE_DEFAULT);
                try {
                    for (int i = 0; i < commitLine.length; i++) {
                        Unsafe.putByte(ptr + i, commitLine[i]);
                    }
                    state.clear();
                    state.of(1, CommonUtils.TIMESTAMP_UNIT_NANOS, denyCommitCtx);
                    state.parse(ptr, ptr + commitLine.length);
                    Assert.assertTrue(state.isOk());
                    denyCommit.set(true);
                    state.commit();
                    Assert.assertFalse(state.isOk());
                    json.clear();
                    state.formatError(json);
                    TestUtils.assertContains(json.toString(), "commit error for table: t_caf\u00e9");
                    TestUtils.assertContains(json.toString(), "denied for t_caf\u00e9");
                } finally {
                    Unsafe.free(ptr, commitLine.length, MemoryTag.NATIVE_DEFAULT);
                }

                // 9. clear() resets and trims oversized error buffer so subsequent lines parse cleanly
                final byte[] hugeLine = new byte[Trimmable.MAX_RETAINED_CAPACITY + 256];
                hugeLine[0] = 't';
                hugeLine[1] = ' ';
                Arrays.fill(hugeLine, 2, hugeLine.length - 1, (byte) 'a');
                hugeLine[hugeLine.length - 1] = '\n';
                parseLine(state, AllowAllSecurityContext.INSTANCE, hugeLine, json);
                state.clear();
                Assert.assertTrue(state.isOk());
                final byte[] validLine = "t_caf\u00e9 x=2i\n".getBytes(StandardCharsets.UTF_8);
                final long validPtr = Unsafe.malloc(validLine.length, MemoryTag.NATIVE_DEFAULT);
                try {
                    for (int i = 0; i < validLine.length; i++) {
                        Unsafe.putByte(validPtr + i, validLine[i]);
                    }
                    state.of(1, CommonUtils.TIMESTAMP_UNIT_NANOS, AllowAllSecurityContext.INSTANCE);
                    state.parse(validPtr, validPtr + validLine.length);
                    Assert.assertTrue(state.isOk());
                } finally {
                    Unsafe.free(validPtr, validLine.length, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test
    public void testLineHttpProcessorStateLogsMalformedUtf8WithTrailingNonAsciiSafely() throws Exception {
        assertMemoryLeak(() -> {
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            final Utf8StringSink json = new Utf8StringSink();
            try (LineHttpProcessorState state = new LineHttpProcessorState(1024, 4096, engine, lineConfig)) {
                // 1. Malformed UTF-8 in measurement name must fail with HTTP 400 without truncating to "t_bad"
                final byte[] badTableLine = new byte[]{
                        't', '_', 'b', 'a', 'd', (byte) 0xFF, ' ', 'x', '=', '1', 'i', '\n'
                };
                parseLine(state, AllowAllSecurityContext.INSTANCE, badTableLine, json);
                Assert.assertEquals(400, state.getHttpResponseCode());
                TestUtils.assertContains(json.toString(), "\"code\":\"invalid\"");
                TestUtils.assertContains(
                        json.toString(),
                        "write error: t_bad\\\\xFF, errno: -1, error: invalid UTF8 in table name [name=t_bad\\\\xFF]"
                );
                Assert.assertNull("malformed measurement name must not create truncated table", engine.getTableTokenIfExists("t_bad"));

                // 2. Valid non-ASCII measurement name with malformed UTF-8 column name followed by
                // an ASCII separator and valid non-ASCII UTF-8 (0xFF 'a' 0xC3 0xA9 = \xFFaé). Under
                // LOG_PARANOIA_MODE, handleLineError logs both measurement name and exception via $safe
                // and returns HTTP 400.
                final byte[] prefix = "t_col_caf\u00e9 ".getBytes(StandardCharsets.UTF_8);
                final byte[] suffix = new byte[]{(byte) 0xFF, 'a', (byte) 0xC3, (byte) 0xA9, '=', '1', 'i', '\n'};
                final byte[] badColLine = new byte[prefix.length + suffix.length];
                System.arraycopy(prefix, 0, badColLine, 0, prefix.length);
                System.arraycopy(suffix, 0, badColLine, prefix.length, suffix.length);
                parseLine(state, AllowAllSecurityContext.INSTANCE, badColLine, json);
                Assert.assertEquals(400, state.getHttpResponseCode());
                TestUtils.assertContains(json.toString(), "\"code\":\"invalid\"");
                TestUtils.assertContains(
                        json.toString(),
                        "write error: t_col_caf\u00e9, errno: -1, error: invalid UTF8 in value for \\\\xFFa\u00e9"
                );

                // 3. Non-malformed CairoException (authorization refusal) still maps to HTTP 403
                final SecurityContext denyCreateCtx = new AllowAllSecurityContext() {
                    @Override
                    public void authorizeTableCreate(int tableKind) {
                        throw CairoException.authorization().put("denied for t_auth_caf\u00e9");
                    }
                };
                parseLine(state, denyCreateCtx, "t_auth_caf\u00e9 x=1i\n".getBytes(StandardCharsets.UTF_8), json);
                Assert.assertEquals(403, state.getHttpResponseCode());
                TestUtils.assertContains(json.toString(), "\"code\":\"unauthorised\"");
            }
        });
    }

    @Test
    public void testReplacedEntryKeepsEntryOfCollidingTable() throws Exception {
        // Two table names share a slot of the connection's table map, and the entry of the first one is replaced: its
        // table was dropped and created again, or renamed. The removal moves the entry of the second table into the freed
        // slot, together with the rows that the request has already appended to it. Both entries must stay.
        assertMemoryLeak(() -> {
            final LowerCaseUtf8SequenceObjHashMap<Object> emptyMap = new LowerCaseUtf8SequenceObjHashMap<>();
            final String first = "t0";
            final int slot = emptyMap.keyIndex(new Utf8String(first));
            int suffix = 1;
            while (emptyMap.keyIndex(new Utf8String("t" + suffix)) != slot) {
                suffix++;
            }
            final String second = "t" + suffix;
            final String columns = " (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL";
            final long ts = micros("2024-09-10T00:00");
            for (boolean isRenamed : new boolean[]{false, true}) {
                // With a later row of the second table, the request commits without the lost one.
                for (boolean hasLaterRow : new boolean[]{false, true}) {
                    execute("CREATE TABLE " + first + columns);
                    execute("CREATE TABLE " + second + columns);
                    try (IlpRequest request = new IlpRequest()) {
                        // the first table takes the slot, the second one the next free slot
                        request.append(AllowAllSecurityContext.INSTANCE, first + " x=1i " + ts);
                        request.append(AllowAllSecurityContext.INSTANCE, second + " x=1i " + ts);
                        request.commitAll();
                        request.clear();

                        execute(isRenamed ? "RENAME TABLE " + first + " TO renamed" : "DROP TABLE " + first);
                        execute("CREATE TABLE " + first + columns);

                        request.append(AllowAllSecurityContext.INSTANCE, second + " x=2i " + (ts + 1));
                        request.append(AllowAllSecurityContext.INSTANCE, first + " x=2i " + (ts + 1));
                        if (hasLaterRow) {
                            request.append(AllowAllSecurityContext.INSTANCE, second + " x=3i " + (ts + 2));
                        }
                        request.commitAll();
                    }
                    Assert.assertEquals(0, engine.getBusyWalWriterCount());
                    drainWalQueue();
                    assertQuery("SELECT x FROM " + first).noLeakCheck().expectSize().returns("x\n2\n");
                    assertQuery("SELECT x FROM " + second).noLeakCheck().expectSize().returns(hasLaterRow ? "x\n1\n2\n3\n" : "x\n1\n2\n");
                    if (isRenamed) {
                        assertQuery("SELECT x FROM renamed").noLeakCheck().expectSize().returns("x\n1\n");
                        execute("DROP TABLE renamed");
                    }
                    execute("DROP TABLE " + first);
                    execute("DROP TABLE " + second);
                    drainWalQueue();
                }
            }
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

    private static void parseLine(
            LineHttpProcessorState state,
            SecurityContext securityContext,
            byte[] line,
            Utf8StringSink json
    ) {
        final long ptr = Unsafe.malloc(line.length, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < line.length; i++) {
                Unsafe.putByte(ptr + i, line[i]);
            }
            state.clear();
            state.of(1, CommonUtils.TIMESTAMP_UNIT_NANOS, securityContext);
            state.parse(ptr, ptr + line.length);
            Assert.assertFalse("line must fail parse", state.isOk());
            json.clear();
            state.formatError(json);
        } finally {
            Unsafe.free(ptr, line.length, MemoryTag.NATIVE_DEFAULT);
        }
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
