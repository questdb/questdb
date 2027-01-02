/*******************************************************************************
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

package io.questdb.test.griffin.engine.ops;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnarRowAppender;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.pool.WriterSource;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.InsertMethod;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.HttpRequestHandler;
import io.questdb.cutlass.http.HttpRequestHandlerFactory;
import io.questdb.cutlass.http.HttpServer;
import io.questdb.cutlass.http.processors.JsonQueryProcessor;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.ops.InsertAsSelectOperationImpl;
import io.questdb.network.PlainSocketFactory;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjHashSet;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cutlass.http.HttpServerConfigurationBuilder;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.LongUnaryOperator;
import java.util.function.Supplier;

public class InsertAsSelectWalRowCopierTest extends AbstractCairoTest {

    @Test
    public void testEligibleWalInsertSelectUsesRowCopier() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src AS (SELECT x, timestamp_sequence(0, 1000000) ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            final AtomicInteger newRowCalls = new AtomicInteger();
            final WriterSource source = new WriterSource() {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    return counting(engine.getTableWriterAPI(tableToken, lockReason), newRowCalls);
                }

                @Override
                public TableWriterAPI getTableWriterAPI(CharSequence tableName, String lockReason) {
                    return getTableWriterAPI(engine.verifyTableName(tableName), lockReason);
                }
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("INSERT INTO dst SELECT x, ts FROM src", sqlExecutionContext);
                Assert.assertEquals(CompiledQuery.INSERT_AS_SELECT, cq.getType());
                try (InsertOperation insert = cq.popInsertOperation();
                     InsertMethod method = insert.createMethod(sqlExecutionContext, source)) {
                    Assert.assertEquals(5, method.execute(sqlExecutionContext));
                    method.commit();
                    Misc.free(method.popWriter());
                }
            }
            Assert.assertEquals("row copier must write every row of an ordinary WAL table", 5, newRowCalls.get());
            drainWalQueue();
            assertQuery("SELECT count(), sum(x) FROM dst").expectSize().noRandomAccess().returns("count\tsum\n5\t15\n");
        });
    }

    @Test
    public void testBusyAfterPartialInsertCommitIsNonRetryable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src AS (SELECT x, timestamp_sequence(0, 1000000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst_mid (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst_final (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            // 1. Busy during an intermediate batch (copyOrderedBatched) must throw non-retryable CairoException.
            assertBusyAfterPartialCommit("INSERT BATCH 4 INTO dst_mid SELECT x, ts FROM src", 1, true);
            // 2. Busy during final commit() after one intermediate batch must throw non-retryable CairoException.
            assertBusyAfterPartialCommit("INSERT BATCH 8 INTO dst_final SELECT x, ts FROM src", 1, false);
        });
    }

    @Test
    public void testCopyPageFramesAdaptiveTargetSizing() throws Exception {
        assertMemoryLeak(() -> {
            // 1. Steady-state wide frame: remembers fitted chunk size instead of re-halving every commit.
            execute("CREATE TABLE pf_steady AS (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, x FROM long_sequence(1000)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final AdaptiveCopyStats steady = runAdaptiveCopy("pf_steady", 1_000_000, 60, 0, x -> 1);
            Assert.assertEquals(1000, steady.copiedRows);
            Assert.assertEquals(1000L * 1001L / 2L, steady.copiedSum);
            Assert.assertTrue("every chunk count must be positive", steady.minCount >= 1);
            Assert.assertTrue("expected target reuse (attempts=" + steady.attempts + ")", steady.attempts <= 40);
            Assert.assertTrue(steady.sawSetBatchAdaptive);

            // 2. Small leading partition + large OOMing partition: never produces negative count or collapses target to 5.
            execute("CREATE TABLE pf_two_parts (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO pf_two_parts SELECT timestamp_sequence('2024-01-01', 1_000_000), x FROM long_sequence(5)");
            execute("INSERT INTO pf_two_parts SELECT timestamp_sequence('2024-01-02', 1_000_000), x + 5 FROM long_sequence(1000)");
            final AdaptiveCopyStats twoParts = runAdaptiveCopy("pf_two_parts", 1_000_000, 500, 0, x -> 1);
            Assert.assertEquals(1005, twoParts.copiedRows);
            Assert.assertEquals(1005L * 1006L / 2L, twoParts.copiedSum);
            Assert.assertTrue("every chunk count must be positive", twoParts.minCount >= 1);
            Assert.assertTrue("small leading frame must not collapse target (commits=" + twoParts.commits + ")", twoParts.commits <= 6);

            // 3. Single wide-row spike followed by normal rows: slow-start climb avoids commit explosion.
            execute("CREATE TABLE pf_spike AS (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, x FROM long_sequence(1025)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final AdaptiveCopyStats spike = runAdaptiveCopy("pf_spike", 1_000_000, 600, 0, x -> x == 1 ? 600 : 1);
            Assert.assertEquals(1025, spike.copiedRows);
            Assert.assertEquals(1025L * 1026L / 2L, spike.copiedSum);
            Assert.assertTrue("slow-start must recover without exploding commits (commits=" + spike.commits + ")", spike.commits <= 35);

            // 4. Open transaction (uncommittedRowCount > 0 on entry): disables adaptive mode and does not commit caller rows.
            execute("CREATE TABLE pf_open AS (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, x FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final AdaptiveCopyStats openStats = new AdaptiveCopyStats();
            final CairoException openEx = Assert.assertThrows(
                    CairoException.class,
                    () -> runAdaptiveCopy("pf_open", 1_000_000, 10, 3, x -> 1, openStats)
            );
            Assert.assertTrue(openEx.isOutOfMemory());
            Assert.assertFalse("non-fresh transaction must not enable adaptive mode", openStats.sawSetBatchAdaptive);
            Assert.assertEquals("open transaction must not commit caller's prior rows on OOM", 0, openStats.commits);
        });
    }

    @Test
    public void testInsertBatchFailureAfterFirstBatchRollsBackSecondBatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src AS (SELECT x, timestamp_sequence(0, 1000000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst_rb (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            final AtomicInteger commits = new AtomicInteger();
            final AtomicLong fakeSeqTxn = new AtomicLong(0);
            final WriterSource source = new WriterSource() {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    return busyAfterPartial(engine.getTableWriterAPI(tableToken, lockReason), commits, fakeSeqTxn, 1);
                }

                @Override
                public TableWriterAPI getTableWriterAPI(CharSequence tableName, String lockReason) {
                    return getTableWriterAPI(engine.verifyTableName(tableName), lockReason);
                }
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("INSERT BATCH 4 INTO dst_rb SELECT x, ts FROM src", sqlExecutionContext);
                try (InsertOperation insert = cq.popInsertOperation();
                     InsertMethod method = insert.createMethod(sqlExecutionContext, source)) {
                    Assert.assertThrows(CairoException.class, () -> method.execute(sqlExecutionContext));
                }
            }
            drainWalQueue();
            // Batch 1 (rows 1..4) committed; batch 2 rolled back cleanly with no partial leakage.
            assertQuery("SELECT count(), sum(x) FROM dst_rb").noLeakCheck().noRandomAccess().expectSize().returns("count\tsum\n4\t10\n");
            execute("INSERT INTO dst_rb VALUES (100, '1970-01-02')");
            drainWalQueue();
            assertQuery("SELECT count(), sum(x) FROM dst_rb").noLeakCheck().noRandomAccess().expectSize().returns("count\tsum\n5\t110\n");
        });
    }

    @Test
    public void testOutOfDateAfterPartialInsertCommitIsNonRetryable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src AS (SELECT x, timestamp_sequence(0, 1000000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst_ood (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            final AtomicInteger commits = new AtomicInteger();
            final AtomicLong fakeSeqTxn = new AtomicLong(0);
            final WriterSource source = new WriterSource() {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    return failAfterPartial(
                            engine.getTableWriterAPI(tableToken, lockReason),
                            commits,
                            fakeSeqTxn,
                            1,
                            () -> TableReferenceOutOfDateException.of(tableToken)
                    );
                }

                @Override
                public TableWriterAPI getTableWriterAPI(CharSequence tableName, String lockReason) {
                    return getTableWriterAPI(engine.verifyTableName(tableName), lockReason);
                }
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("INSERT BATCH 4 INTO dst_ood SELECT x, ts FROM src", sqlExecutionContext);
                try (InsertOperation insert = cq.popInsertOperation();
                     InsertMethod method = insert.createMethod(sqlExecutionContext, source)) {
                    final CairoException ex = Assert.assertThrows(CairoException.class, () -> method.execute(sqlExecutionContext));
                    TestUtils.assertContains(ex.getFlyweightMessage(), "table reference out of date after partial insert commit");
                }
            }
            drainWalQueue();
            assertQuery("SELECT count(), sum(x) FROM dst_ood").noLeakCheck().noRandomAccess().expectSize().returns("count\tsum\n4\t10\n");
        });
    }

    @Test
    public void testOutOfDateOnFinalCommitAfterPartialCommitDoesNotRetryViaEngine() throws Exception {
        assertMemoryLeak(() -> {
            final CairoConfiguration cfg = new DefaultCairoConfiguration(temp.newFolder().getAbsolutePath());
            try (
                    CairoEngine renameCheckingEngine = buildRenameCheckingEngine(cfg);
                    SqlExecutionContext ctx = new SqlExecutionContextImpl(renameCheckingEngine, 1)
                            .with(AllowAllSecurityContext.INSTANCE)
            ) {
                try {
                    renameCheckingEngine.execute(
                            "CREATE TABLE src AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(6)) TIMESTAMP(ts) PARTITION BY DAY WAL",
                            ctx
                    );
                    renameCheckingEngine.execute("CREATE TABLE dst (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                    drainWalQueue(renameCheckingEngine);
                    final TableToken dstToken = renameCheckingEngine.verifyTableName("dst");
                    final AtomicBoolean renamed = new AtomicBoolean();
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            if (renameCheckingEngine.getTableSequencerAPI().lastTxn(dstToken) == 1
                                    && renamed.compareAndSet(false, true)) {
                                renameAndRecreateDst(renameCheckingEngine);
                            }
                            return true;
                        }
                    });
                    final CairoException ex = Assert.assertThrows(
                            CairoException.class,
                            () -> renameCheckingEngine.execute(
                                    "INSERT BATCH 4 INTO dst SELECT CASE WHEN test_latched_counter() THEN x ELSE -1 END, ts FROM src",
                                    ctx
                            )
                    );
                    Assert.assertTrue("rename must have fired after batch 1", renamed.get());
                    TestUtils.assertContains(ex.getFlyweightMessage(), "table reference out of date after partial insert commit");
                    drainWalQueue(renameCheckingEngine);
                    sink.clear();
                    Assert.assertEquals(
                            "count()\tsum(x)\n4\t10\n",
                            TestUtils.printSqlToString(renameCheckingEngine, ctx, "SELECT count(), sum(x) FROM dst_old", sink)
                    );
                    sink.clear();
                    Assert.assertEquals(
                            "count()\tsum(x)\n0\tnull\n",
                            TestUtils.printSqlToString(renameCheckingEngine, ctx, "SELECT count(), sum(x) FROM dst", sink)
                    );
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    @Test
    public void testOutOfDateOnFinalCommitAfterPartialCommitViaHttpExecDoesNotDuplicate() throws Exception {
        assertMemoryLeak(() -> {
            final CairoConfiguration cfg = new DefaultCairoConfiguration(temp.newFolder().getAbsolutePath());
            final DefaultHttpServerConfiguration httpConfig = new HttpServerConfigurationBuilder()
                    .withPort(0)
                    .build(cfg);
            final TestWorkerPool workerPool = new TestWorkerPool(1, httpConfig.getMetrics());
            try (
                    CairoEngine renameCheckingEngine = buildRenameCheckingEngine(cfg);
                    HttpServer httpServer = new HttpServer(httpConfig, workerPool, PlainSocketFactory.INSTANCE);
                    SqlExecutionContext ctx = new SqlExecutionContextImpl(renameCheckingEngine, 1)
                            .with(AllowAllSecurityContext.INSTANCE)
            ) {
                httpServer.bind(new HttpRequestHandlerFactory() {
                    @Override
                    public ObjHashSet<String> getUrls() {
                        return httpConfig.getContextPathExec();
                    }

                    @Override
                    public HttpRequestHandler newInstance() {
                        return new JsonQueryProcessor(httpConfig.getJsonQueryProcessorConfiguration(), renameCheckingEngine, 1);
                    }
                });
                renameCheckingEngine.execute(
                        "CREATE TABLE src AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(6)) TIMESTAMP(ts) PARTITION BY DAY WAL",
                        ctx
                );
                renameCheckingEngine.execute("CREATE TABLE dst (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                drainWalQueue(renameCheckingEngine);
                final TableToken dstToken = renameCheckingEngine.verifyTableName("dst");
                final AtomicBoolean renamed = new AtomicBoolean();
                boolean poolStarted = false;
                try {
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            if (renameCheckingEngine.getTableSequencerAPI().lastTxn(dstToken) == 1
                                    && renamed.compareAndSet(false, true)) {
                                renameAndRecreateDst(renameCheckingEngine);
                            }
                            return true;
                        }
                    });
                    workerPool.start(LOG);
                    poolStarted = true;
                    final String sql = "INSERT BATCH 4 INTO dst SELECT CASE WHEN test_latched_counter() THEN x ELSE -1 END, ts FROM src";
                    final String urlStr = "http://127.0.0.1:" + httpServer.getPort()
                            + "/exec?query=" + URLEncoder.encode(sql, StandardCharsets.UTF_8);
                    final HttpURLConnection conn = (HttpURLConnection) new URI(urlStr).toURL().openConnection();
                    try {
                        conn.setRequestMethod("GET");
                        conn.setConnectTimeout(5000);
                        conn.setReadTimeout(15_000);
                        final int status = conn.getResponseCode();
                        final byte[] body;
                        try (InputStream in = status >= 400 ? conn.getErrorStream() : conn.getInputStream()) {
                            body = in == null ? new byte[0] : in.readAllBytes();
                        }
                        final String bodyStr = new String(body, StandardCharsets.UTF_8);
                        Assert.assertEquals("expected HTTP 400, body=" + bodyStr, 400, status);
                        TestUtils.assertContains(bodyStr, "table reference out of date after partial insert commit");
                    } finally {
                        conn.disconnect();
                    }
                    Assert.assertTrue("rename must have fired after batch 1", renamed.get());
                    drainWalQueue(renameCheckingEngine);
                    sink.clear();
                    Assert.assertEquals(
                            "count()\tsum(x)\n4\t10\n",
                            TestUtils.printSqlToString(renameCheckingEngine, ctx, "SELECT count(), sum(x) FROM dst_old", sink)
                    );
                    sink.clear();
                    Assert.assertEquals(
                            "count()\tsum(x)\n0\tnull\n",
                            TestUtils.printSqlToString(renameCheckingEngine, ctx, "SELECT count(), sum(x) FROM dst", sink)
                    );
                } finally {
                    if (poolStarted) {
                        workerPool.halt();
                    }
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    @Test
    public void testOutOfDateOnFinalCommitAfterPartialInsertCommitIsNonRetryable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src AS (SELECT x, timestamp_sequence(0, 1000000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst_ood_final (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst_busy_rb (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE dst_ro_rb (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            // 1. TableReferenceOutOfDateException on final commit() after 2 intermediate batches (rows 1..8)
            //    must roll back rows 9..10 and throw non-retryable CairoException.
            final AtomicInteger oodRollbacks = new AtomicInteger();
            assertFinalCommitFailure(
                    "INSERT BATCH 4 INTO dst_ood_final SELECT x, ts FROM src",
                    2,
                    oodRollbacks,
                    TableReferenceOutOfDateException::of,
                    null,
                    CairoException.class,
                    "table reference out of date after partial insert commit"
            );
            Assert.assertEquals("final commit TableReferenceOutOfDateException must roll back trailing batch", 1, oodRollbacks.get());
            drainWalQueue();
            assertQuery("SELECT count(), sum(x) FROM dst_ood_final").noLeakCheck().noRandomAccess().expectSize().returns("count\tsum\n8\t36\n");

            // 2. EntryUnavailableException on final commit() must also roll back the trailing batch.
            final AtomicInteger busyRollbacks = new AtomicInteger();
            assertFinalCommitFailure(
                    "INSERT BATCH 4 INTO dst_busy_rb SELECT x, ts FROM src",
                    2,
                    busyRollbacks,
                    ignored -> EntryUnavailableException.instance("injected busy"),
                    null,
                    CairoException.class,
                    "table busy after partial insert commit"
            );
            Assert.assertEquals("final commit EntryUnavailableException must roll back trailing batch", 1, busyRollbacks.get());
            drainWalQueue();
            assertQuery("SELECT count(), sum(x) FROM dst_busy_rb").noLeakCheck().noRandomAccess().expectSize().returns("count\tsum\n8\t36\n");

            // 3. Read-only access refusal on final commit() must roll back the trailing batch.
            final AtomicInteger roRollbacks = new AtomicInteger();
            assertFinalCommitFailure(
                    "INSERT BATCH 4 INTO dst_ro_rb SELECT x, ts FROM src",
                    2,
                    roRollbacks,
                    ignored -> CairoException.readOnlyAccess(),
                    null,
                    CairoException.class,
                    CairoException.READ_ONLY_ACCESS_MESSAGE
            );
            Assert.assertEquals("final commit read-only refusal must roll back trailing batch", 1, roRollbacks.get());
            drainWalQueue();
            assertQuery("SELECT count(), sum(x) FROM dst_ro_rb").noLeakCheck().noRandomAccess().expectSize().returns("count\tsum\n8\t36\n");

            // 4. Distressed rollback CairoException during read-only refusal must NOT mask the read-only refusal.
            execute("CREATE TABLE dst_ro_distressed (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            final AtomicInteger roDistressedRollbacks = new AtomicInteger();
            assertFinalCommitFailure(
                    "INSERT BATCH 4 INTO dst_ro_distressed SELECT x, ts FROM src",
                    2,
                    roDistressedRollbacks,
                    ignored -> CairoException.readOnlyAccess(),
                    () -> CairoException.critical(0).put("distressed writer rollback failure"),
                    CairoException.class,
                    CairoException.READ_ONLY_ACCESS_MESSAGE
            );
            Assert.assertEquals(1, roDistressedRollbacks.get());

            // 5. A CairoError from rollback(), which retires a writer with a half-written row, must NOT mask it either.
            execute("CREATE TABLE dst_ro_retired (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            final AtomicInteger roRetiredRollbacks = new AtomicInteger();
            assertFinalCommitFailure(
                    "INSERT BATCH 4 INTO dst_ro_retired SELECT x, ts FROM src",
                    2,
                    roRetiredRollbacks,
                    ignored -> CairoException.readOnlyAccess(),
                    () -> new CairoError("Table 'dst_ro_retired' is distressed"),
                    CairoException.class,
                    CairoException.READ_ONLY_ACCESS_MESSAGE
            );
            Assert.assertEquals(1, roRetiredRollbacks.get());

            // 6. Any other Error thrown by writer.rollback() inside rollbackFailedCopy() must propagate unwrapped.
            execute("CREATE TABLE dst_rb_err (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            final AtomicInteger errRollbacks = new AtomicInteger();
            final AssertionError injectedError = new AssertionError("injected fatal rollback error");
            final AtomicInteger errCommits = new AtomicInteger();
            final AtomicLong errSeqTxn = new AtomicLong(0);
            final WriterSource errSource = new WriterSource() {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    return failAfterPartial(
                            engine.getTableWriterAPI(tableToken, lockReason),
                            errCommits,
                            errSeqTxn,
                            2,
                            errRollbacks,
                            () -> TableReferenceOutOfDateException.of(tableToken),
                            () -> injectedError
                    );
                }

                @Override
                public TableWriterAPI getTableWriterAPI(CharSequence tableName, String lockReason) {
                    return getTableWriterAPI(engine.verifyTableName(tableName), lockReason);
                }
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final CompiledQuery cq = compiler.compile("INSERT BATCH 4 INTO dst_rb_err SELECT x, ts FROM src", sqlExecutionContext);
                try (InsertOperation insert = cq.popInsertOperation();
                     InsertMethod method = insert.createMethod(sqlExecutionContext, errSource)) {
                    method.execute(sqlExecutionContext);
                    final AssertionError thrown = Assert.assertThrows(AssertionError.class, method::commit);
                    Assert.assertSame(injectedError, thrown);
                }
            }
            Assert.assertEquals(1, errRollbacks.get());
        });
    }

    @Test
    public void testSingleBatchOutOfDateOnFinalCommitStillRetriesViaEngine() throws Exception {
        assertMemoryLeak(() -> {
            final CairoConfiguration cfg = new DefaultCairoConfiguration(temp.newFolder().getAbsolutePath());
            try (
                    CairoEngine renameCheckingEngine = buildRenameCheckingEngine(cfg);
                    SqlExecutionContext ctx = new SqlExecutionContextImpl(renameCheckingEngine, 1)
                            .with(AllowAllSecurityContext.INSTANCE)
            ) {
                try {
                    renameCheckingEngine.execute(
                            "CREATE TABLE src AS (SELECT x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY WAL",
                            ctx
                    );
                    renameCheckingEngine.execute("CREATE TABLE dst (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                    drainWalQueue(renameCheckingEngine);
                    final AtomicBoolean renamed = new AtomicBoolean();
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            if (count == 4 && renamed.compareAndSet(false, true)) {
                                renameAndRecreateDst(renameCheckingEngine);
                            }
                            return true;
                        }
                    });
                    renameCheckingEngine.execute(
                            "INSERT INTO dst SELECT CASE WHEN test_latched_counter() THEN x ELSE -1 END, ts FROM src",
                            ctx
                    );
                    Assert.assertTrue("rename must have fired on first attempt", renamed.get());
                    drainWalQueue(renameCheckingEngine);
                    sink.clear();
                    Assert.assertEquals(
                            "count()\tsum(x)\n0\tnull\n",
                            TestUtils.printSqlToString(renameCheckingEngine, ctx, "SELECT count(), sum(x) FROM dst_old", sink)
                    );
                    sink.clear();
                    Assert.assertEquals(
                            "count()\tsum(x)\n4\t10\n",
                            TestUtils.printSqlToString(renameCheckingEngine, ctx, "SELECT count(), sum(x) FROM dst", sink)
                    );
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    private static CairoEngine buildRenameCheckingEngine(CairoConfiguration cfg) {
        return new CairoEngine(cfg) {
            @Override
            public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                if (!Chars.equals(tableToken.getTableName(), "dst")) {
                    return delegate;
                }
                final CairoEngine self = this;
                return (TableWriterAPI) Proxy.newProxyInstance(
                        TableWriterAPI.class.getClassLoader(),
                        new Class[]{TableWriterAPI.class},
                        (proxy, method, args) -> {
                            final String name = method.getName();
                            if ("commitWithRoleFence".equals(name) || "commit".equals(name)) {
                                final TableToken current = self.getUpdatedTableToken(tableToken);
                                if (current == null || !Chars.equals(current.getTableName(), tableToken.getTableName())) {
                                    throw TableReferenceOutOfDateException.of(tableToken);
                                }
                            }
                            try {
                                return method.invoke(delegate, args);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        }
                );
            }
        };
    }

    private static TableWriterAPI busyAfterPartial(
            TableWriterAPI delegate,
            AtomicInteger commits,
            AtomicLong fakeSeqTxn,
            int busyAfterCommits
    ) {
        return failAfterPartial(delegate, commits, fakeSeqTxn, busyAfterCommits, () -> EntryUnavailableException.instance("injected busy"));
    }

    private static TableWriterAPI counting(TableWriterAPI delegate, AtomicInteger newRowCalls) {
        return (TableWriterAPI) Proxy.newProxyInstance(
                TableWriterAPI.class.getClassLoader(),
                new Class[]{TableWriterAPI.class},
                (proxy, method, args) -> {
                    if ("newRow".equals(method.getName())) {
                        newRowCalls.incrementAndGet();
                    }
                    try {
                        return method.invoke(delegate, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                }
        );
    }

    private static TableWriterAPI failAfterPartial(
            TableWriterAPI delegate,
            AtomicInteger commits,
            AtomicLong fakeSeqTxn,
            int failAfterCommits,
            Supplier<RuntimeException> failure
    ) {
        return failAfterPartial(delegate, commits, fakeSeqTxn, failAfterCommits, null, failure, null);
    }

    private static TableWriterAPI failAfterPartial(
            TableWriterAPI delegate,
            AtomicInteger commits,
            AtomicLong fakeSeqTxn,
            int failAfterCommits,
            @Nullable AtomicInteger rollbackCount,
            Supplier<RuntimeException> failure,
            @Nullable Supplier<Throwable> rollbackFailure
    ) {
        return (TableWriterAPI) Proxy.newProxyInstance(
                TableWriterAPI.class.getClassLoader(),
                new Class[]{TableWriterAPI.class},
                (proxy, method, args) -> {
                    final String name = method.getName();
                    if ("getLastSeqTxn".equals(name)) {
                        return fakeSeqTxn.get();
                    }
                    if ("rollback".equals(name)) {
                        if (rollbackCount != null) {
                            rollbackCount.incrementAndGet();
                        }
                        if (rollbackFailure != null) {
                            throw rollbackFailure.get();
                        }
                    }
                    if ("commit".equals(name) || "ic".equals(name) || "commitWithRoleFence".equals(name)) {
                        if (commits.get() >= failAfterCommits) {
                            throw failure.get();
                        }
                        try {
                            final Object res = method.invoke(delegate, args);
                            commits.incrementAndGet();
                            fakeSeqTxn.incrementAndGet();
                            return res;
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    }
                    try {
                        return method.invoke(delegate, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                }
        );
    }

    private static void renameAndRecreateDst(CairoEngine targetEngine) {
        final CountDownLatch done = new CountDownLatch(1);
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final Thread helper = new Thread(() -> {
            try (SqlExecutionContext helperCtx = new SqlExecutionContextImpl(targetEngine, 1)
                    .with(AllowAllSecurityContext.INSTANCE)) {
                targetEngine.execute("RENAME TABLE dst TO dst_old", helperCtx);
                targetEngine.execute("CREATE TABLE dst (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", helperCtx);
            } catch (Throwable th) {
                error.set(th);
            } finally {
                Path.clearThreadLocals();
                done.countDown();
            }
        });
        helper.start();
        try {
            Assert.assertTrue("helper thread timed out", done.await(10, TimeUnit.SECONDS));
            helper.join(10_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
        if (error.get() != null) {
            throw new RuntimeException(error.get());
        }
    }

    private void assertBusyAfterPartialCommit(String sql, int busyAfterCommits, boolean busyDuringExecute) throws Exception {
        final AtomicInteger commits = new AtomicInteger();
        final AtomicLong fakeSeqTxn = new AtomicLong(0);
        final WriterSource source = new WriterSource() {
            @Override
            public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                return busyAfterPartial(engine.getTableWriterAPI(tableToken, lockReason), commits, fakeSeqTxn, busyAfterCommits);
            }

            @Override
            public TableWriterAPI getTableWriterAPI(CharSequence tableName, String lockReason) {
                return getTableWriterAPI(engine.verifyTableName(tableName), lockReason);
            }
        };
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final CompiledQuery cq = compiler.compile(sql, sqlExecutionContext);
            Assert.assertEquals(CompiledQuery.INSERT_AS_SELECT, cq.getType());
            try (InsertOperation insert = cq.popInsertOperation();
                 InsertMethod method = insert.createMethod(sqlExecutionContext, source)) {
                final CairoException ex;
                if (busyDuringExecute) {
                    ex = Assert.assertThrows(CairoException.class, () -> method.execute(sqlExecutionContext));
                } else {
                    method.execute(sqlExecutionContext);
                    ex = Assert.assertThrows(CairoException.class, method::commit);
                }
                Assert.assertFalse("partial commit busy must not escape as retryable EntryUnavailableException",
                        ex instanceof EntryUnavailableException);
                TestUtils.assertContains(ex.getFlyweightMessage(), "table busy after partial insert commit");
            }
        }
    }

    private void assertFinalCommitFailure(
            String sql,
            int failAfterCommits,
            AtomicInteger rollbackCount,
            Function<TableToken, RuntimeException> failureFactory,
            @Nullable Supplier<Throwable> rollbackFailure,
            Class<? extends CairoException> expectedType,
            String expectedMessage
    ) throws Exception {
        final AtomicInteger commits = new AtomicInteger();
        final AtomicLong fakeSeqTxn = new AtomicLong(0);
        final WriterSource source = new WriterSource() {
            @Override
            public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                return failAfterPartial(
                        engine.getTableWriterAPI(tableToken, lockReason),
                        commits,
                        fakeSeqTxn,
                        failAfterCommits,
                        rollbackCount,
                        () -> failureFactory.apply(tableToken),
                        rollbackFailure
                );
            }

            @Override
            public TableWriterAPI getTableWriterAPI(CharSequence tableName, String lockReason) {
                return getTableWriterAPI(engine.verifyTableName(tableName), lockReason);
            }
        };
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final CompiledQuery cq = compiler.compile(sql, sqlExecutionContext);
            Assert.assertEquals(CompiledQuery.INSERT_AS_SELECT, cq.getType());
            try (InsertOperation insert = cq.popInsertOperation();
                 InsertMethod method = insert.createMethod(sqlExecutionContext, source)) {
                method.execute(sqlExecutionContext);
                final CairoException ex = Assert.assertThrows(expectedType, method::commit);
                Assert.assertFalse(
                        "partial commit busy must not escape as retryable EntryUnavailableException",
                        ex instanceof EntryUnavailableException
                );
                TestUtils.assertContains(ex.getFlyweightMessage(), expectedMessage);
            }
        }
    }

    private AdaptiveCopyStats runAdaptiveCopy(
            String sourceTable,
            long batchSize,
            long budget,
            long initialUncommittedRows,
            LongUnaryOperator rowCost
    ) throws Exception {
        final AdaptiveCopyStats stats = new AdaptiveCopyStats();
        runAdaptiveCopy(sourceTable, batchSize, budget, initialUncommittedRows, rowCost, stats);
        return stats;
    }

    private void runAdaptiveCopy(
            String sourceTable,
            long batchSize,
            long budget,
            long initialUncommittedRows,
            LongUnaryOperator rowCost,
            AdaptiveCopyStats stats
    ) throws Exception {
        final long[] uncommittedRows = {initialUncommittedRows};
        final long[] uncommittedCost = {0};
        final long[] stagedRows = {0};
        final long[] stagedCost = {0};
        final long[] stagedSum = {0};

        final ColumnarRowAppender appender = (ColumnarRowAppender) Proxy.newProxyInstance(
                ColumnarRowAppender.class.getClassLoader(),
                new Class[]{ColumnarRowAppender.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "beginColumnarWrite":
                            final int rowCount = (Integer) args[0];
                            stats.attempts++;
                            stats.minCount = Math.min(stats.minCount, rowCount);
                            stagedRows[0] = rowCount;
                            stagedCost[0] = 0;
                            stagedSum[0] = 0;
                            return null;
                        case "putNativeColumn":
                            final int colIdx = (Integer) args[0];
                            final long dataAddr = (Long) args[1];
                            final int rows = (Integer) args[5];
                            if (colIdx == 1) {
                                for (int i = 0; i < rows; i++) {
                                    final long val = Unsafe.getLong(dataAddr + (long) i * Long.BYTES);
                                    stagedSum[0] += val;
                                    stagedCost[0] += rowCost.applyAsLong(val);
                                }
                            }
                            return null;
                        case "endColumnarWrite":
                            if (uncommittedCost[0] + stagedCost[0] > budget) {
                                throw CairoException.nonCritical().setOutOfMemory(true).put("simulated adaptive budget exceeded");
                            }
                            uncommittedCost[0] += stagedCost[0];
                            uncommittedRows[0] += stagedRows[0];
                            stats.copiedSum += stagedSum[0];
                            stagedRows[0] = 0;
                            stagedCost[0] = 0;
                            stagedSum[0] = 0;
                            return null;
                        case "cancelColumnarWrite":
                            stagedRows[0] = 0;
                            stagedCost[0] = 0;
                            stagedSum[0] = 0;
                            return null;
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                }
        );

        try (TableReader reader = engine.getReader(sourceTable);
             SqlCompiler compiler = engine.getSqlCompiler()) {
            final TableRecordMetadata targetMeta = reader.getMetadata();
            final TableWriterAPI writer = (TableWriterAPI) Proxy.newProxyInstance(
                    TableWriterAPI.class.getClassLoader(),
                    new Class[]{TableWriterAPI.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "getUncommittedRowCount" -> uncommittedRows[0];
                        case "setBatchOrdered" -> null;
                        case "setBatchAdaptive" -> {
                            stats.sawSetBatchAdaptive = true;
                            yield null;
                        }
                        case "getColumnarRowAppender" -> appender;
                        case "getMetadata" -> targetMeta;
                        case "commitWithRoleFence" -> {
                            stats.commits++;
                            uncommittedRows[0] = 0;
                            uncommittedCost[0] = 0;
                            yield null;
                        }
                        default -> throw new UnsupportedOperationException(method.getName());
                    }
            );
            final IntList writerIndexes = new IntList();
            for (int i = 0, n = targetMeta.getColumnCount(); i < n; i++) {
                writerIndexes.add(targetMeta.getColumnMetadata(i).getOriginalWriterIndex());
            }
            final CompiledQuery cq = compiler.compile("SELECT ts, x FROM " + sourceTable, sqlExecutionContext);
            try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                 PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, RecordCursorFactory.SCAN_DIRECTION_FORWARD)) {
                stats.copiedRows = InsertAsSelectOperationImpl.copyPageFrames(
                        sqlExecutionContext,
                        writer,
                        factory,
                        cursor,
                        writerIndexes,
                        targetMeta.getTimestampIndex(),
                        true,
                        batchSize,
                        -1,
                        null
                );
            }
        }
    }

    @Test
    public void testCopyPageFramesResetsCacheWhenEmptyFrameHits1024Boundary() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src_reset (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO src_reset VALUES ('2025-01-01T00:00:00.000000Z', 42)");

            final int totalFrames = 2050;
            final int emptyFrameIndex = 1023; // 1024th frame (1-based)
            final AtomicInteger cacheResets = new AtomicInteger();
            final AtomicLong appendedRows = new AtomicLong();
            final ColumnarRowAppender appender = (ColumnarRowAppender) Proxy.newProxyInstance(
                    ColumnarRowAppender.class.getClassLoader(),
                    new Class[]{ColumnarRowAppender.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "beginColumnarWrite" -> {
                            appendedRows.addAndGet((Integer) args[0]);
                            yield null;
                        }
                        case "putNativeColumn", "endColumnarWrite", "cancelColumnarWrite" -> null;
                        default -> throw new UnsupportedOperationException(method.getName());
                    }
            );

            try (TableReader reader = engine.getReader("src_reset");
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                final TableRecordMetadata targetMeta = reader.getMetadata();
                final TableWriterAPI writer = (TableWriterAPI) Proxy.newProxyInstance(
                        TableWriterAPI.class.getClassLoader(),
                        new Class[]{TableWriterAPI.class},
                        (proxy, method, args) -> switch (method.getName()) {
                            case "getUncommittedRowCount" -> 0L;
                            case "setBatchOrdered", "setBatchAdaptive", "commitWithRoleFence" -> null;
                            case "getColumnarRowAppender" -> appender;
                            case "getMetadata" -> targetMeta;
                            default -> throw new UnsupportedOperationException(method.getName());
                        }
                );
                final IntList writerIndexes = new IntList();
                for (int i = 0, n = targetMeta.getColumnCount(); i < n; i++) {
                    writerIndexes.add(targetMeta.getColumnMetadata(i).getOriginalWriterIndex());
                }
                final CompiledQuery cq = compiler.compile("SELECT ts, x FROM src_reset", sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                     PageFrameCursor realCursor = factory.getPageFrameCursor(sqlExecutionContext, RecordCursorFactory.SCAN_DIRECTION_FORWARD)) {
                    final PageFrame template = realCursor.next();
                    Assert.assertNotNull(template);
                    final PageFrame emptyFrame = (PageFrame) Proxy.newProxyInstance(
                            PageFrame.class.getClassLoader(),
                            new Class[]{PageFrame.class},
                            (proxy, method, args) -> switch (method.getName()) {
                                case "getPartitionLo", "getPartitionHi", "getRowCountLo", "getRowCountHi" -> 0L;
                                case "isExactRowCount" -> true;
                                default -> method.invoke(template, args);
                            }
                    );
                    final int[] emitted = {0};
                    final PageFrameCursor repeatingCursor = (PageFrameCursor) Proxy.newProxyInstance(
                            PageFrameCursor.class.getClassLoader(),
                            new Class[]{PageFrameCursor.class},
                            (proxy, method, args) -> switch (method.getName()) {
                                case "next" -> {
                                    if (emitted[0] >= totalFrames) {
                                        yield null;
                                    }
                                    final int idx = emitted[0]++;
                                    yield idx == emptyFrameIndex ? emptyFrame : template;
                                }
                                case "isExternal" -> {
                                    cacheResets.incrementAndGet();
                                    yield realCursor.isExternal();
                                }
                                case "close" -> null;
                                default -> method.invoke(realCursor, args);
                            }
                    );

                    final long copied = InsertAsSelectOperationImpl.copyPageFrames(
                            sqlExecutionContext,
                            writer,
                            factory,
                            repeatingCursor,
                            writerIndexes,
                            targetMeta.getTimestampIndex(),
                            false,
                            -1,
                            -1,
                            null
                    );
                    Assert.assertEquals(totalFrames - 1, copied);
                }
            }
            // Initial cache.of() + resets after 1024th (empty!) and 2048th frames.
            Assert.assertEquals(3, cacheResets.get());
            Assert.assertEquals(totalFrames - 1, appendedRows.get());
        });
    }

    @Test
    public void testCopyPageFramesChecksCircuitBreakerAcrossZeroRowFrames() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE src_cb (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO src_cb VALUES ('2025-01-01T00:00:00.000000Z', 42)");

            final AtomicInteger emittedFrames = new AtomicInteger();
            final io.questdb.cairo.sql.AtomicBooleanCircuitBreaker breaker = new io.questdb.cairo.sql.AtomicBooleanCircuitBreaker(engine);
            final io.questdb.griffin.SqlExecutionContextImpl execCtx = (io.questdb.griffin.SqlExecutionContextImpl) sqlExecutionContext;
            final io.questdb.cairo.sql.SqlExecutionCircuitBreaker prevBreaker = execCtx.getCircuitBreaker();
            final ColumnarRowAppender appender = (ColumnarRowAppender) Proxy.newProxyInstance(
                    ColumnarRowAppender.class.getClassLoader(),
                    new Class[]{ColumnarRowAppender.class},
                    (proxy, method, args) -> {
                        throw new AssertionError("unexpected append on 0-row frames: " + method.getName());
                    }
            );

            try (TableReader reader = engine.getReader("src_cb");
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                final TableRecordMetadata targetMeta = reader.getMetadata();
                final TableWriterAPI writer = (TableWriterAPI) Proxy.newProxyInstance(
                        TableWriterAPI.class.getClassLoader(),
                        new Class[]{TableWriterAPI.class},
                        (proxy, method, args) -> switch (method.getName()) {
                            case "getUncommittedRowCount" -> 0L;
                            case "setBatchOrdered", "setBatchAdaptive", "commitWithRoleFence" -> null;
                            case "getColumnarRowAppender" -> appender;
                            case "getMetadata" -> targetMeta;
                            default -> throw new UnsupportedOperationException(method.getName());
                        }
                );
                final IntList writerIndexes = new IntList();
                for (int i = 0, n = targetMeta.getColumnCount(); i < n; i++) {
                    writerIndexes.add(targetMeta.getColumnMetadata(i).getOriginalWriterIndex());
                }
                final CompiledQuery cq = compiler.compile("SELECT ts, x FROM src_cb", sqlExecutionContext);
                try (RecordCursorFactory factory = cq.getRecordCursorFactory();
                     PageFrameCursor realCursor = factory.getPageFrameCursor(sqlExecutionContext, RecordCursorFactory.SCAN_DIRECTION_FORWARD)) {
                    final PageFrame template = realCursor.next();
                    Assert.assertNotNull(template);
                    final PageFrame emptyFrame = (PageFrame) Proxy.newProxyInstance(
                            PageFrame.class.getClassLoader(),
                            new Class[]{PageFrame.class},
                            (proxy, method, args) -> switch (method.getName()) {
                                case "getPartitionLo", "getPartitionHi", "getRowCountLo", "getRowCountHi" -> 0L;
                                case "isExactRowCount" -> true;
                                default -> method.invoke(template, args);
                            }
                    );
                    final PageFrameCursor zeroFrameCursor = (PageFrameCursor) Proxy.newProxyInstance(
                            PageFrameCursor.class.getClassLoader(),
                            new Class[]{PageFrameCursor.class},
                            (proxy, method, args) -> switch (method.getName()) {
                                case "next" -> {
                                    final int idx = emittedFrames.incrementAndGet();
                                    if (idx == 3) {
                                        breaker.cancel();
                                    }
                                    yield idx <= 100 ? emptyFrame : null;
                                }
                                case "close" -> null;
                                default -> method.invoke(realCursor, args);
                            }
                    );

                    execCtx.with(breaker);
                    final CairoException ex = Assert.assertThrows(
                            CairoException.class,
                            () -> InsertAsSelectOperationImpl.copyPageFrames(
                                    execCtx,
                                    writer,
                                    factory,
                                    zeroFrameCursor,
                                    writerIndexes,
                                    targetMeta.getTimestampIndex(),
                                    false,
                                    -1,
                                    -1,
                                    null
                            )
                    );
                    Assert.assertTrue(ex.isInterruption());
                    Assert.assertEquals(3, emittedFrames.get());
                } finally {
                    execCtx.with(prevBreaker);
                }
            }
        });
    }

    private static final class AdaptiveCopyStats {
        int attempts;
        int commits;
        long copiedRows;
        long copiedSum;
        int minCount = Integer.MAX_VALUE;
        boolean sawSetBatchAdaptive;
    }
}
