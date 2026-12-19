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

package io.questdb.test.griffin.engine.ops;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableDefinitionExtension;
import io.questdb.cairo.TableStructure;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.HttpRequestHandler;
import io.questdb.cutlass.http.HttpRequestHandlerFactory;
import io.questdb.cutlass.http.HttpServer;
import io.questdb.cutlass.http.processors.JsonQueryProcessor;
import io.questdb.cutlass.pgwire.PGPipelineEntry;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.server.egress.QwpEgressHttpProcessor;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.mp.SCSequence;
import io.questdb.network.PlainSocketFactory;
import io.questdb.std.DirectBinarySequence;
import io.questdb.std.FilesFacade;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.ObjectPool;
import io.questdb.std.ObjectStackPool;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cutlass.http.HttpServerConfigurationBuilder;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;

import java.io.File;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;

import static io.questdb.test.tools.TestUtils.assertMemoryLeak;

/**
 * Verifies the {@link Operation#beforeExecute(SqlExecutionContext)} and
 * {@link Operation#rollbackBeforeExecute()} pre-fence hooks across
 * {@link JsonQueryProcessor}, {@link PGPipelineEntry}, {@link QwpEgressHttpProcessor}, and {@link CairoEngine#execute}:
 * <ul>
 *     <li>{@code beforeExecute} runs BEFORE {@code roleSwitchReadLock} is acquired and BEFORE {@code execute},
 *     while {@code execute} runs WITH {@code roleSwitchReadLock} held.</li>
 *     <li>If {@code beforeExecute} throws, {@code execute} and {@code rollbackBeforeExecute} do not run,
 *     {@code roleSwitchReadLock} is not held, the operation is freed, and PGWire metrics still call {@code markComplete()}.</li>
 *     <li>If {@code beforeExecute} succeeds and the in-lock read-only check aborts before {@code execute} is entered,
 *     {@code rollbackBeforeExecute} runs OUTSIDE {@code roleSwitchReadLock} even when {@code operation.close()} is not
 *     called (such as on PGWire named prepared statements and portals), and any throw from {@code rollbackBeforeExecute}
 *     does not mask the primary read-only refusal.</li>
 * </ul>
 */
public class OperationBeforeExecuteFenceTest extends AbstractTest {
    private static final int IMPLICIT_TRANSACTION = 0;

    @Rule
    public Timeout timeout = Timeout.builder()
            .withTimeout(60, TimeUnit.SECONDS)
            .withLookingForStuckThread(true)
            .build();

    @Test
    public void testCairoEngineExecuteCallsBeforeExecuteAndClosesOnThrow() throws Exception {
        assertMemoryLeak(() -> {
            final List<String> events = new ArrayList<>();
            final AtomicInteger closeCalls = new AtomicInteger();
            final AtomicInteger rollbackCalls = new AtomicInteger();
            final AtomicBoolean throwInBefore = new AtomicBoolean(false);

            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root);
            try (
                    HookedCairoEngine engine = new HookedCairoEngine(
                            cfg,
                            new AtomicBoolean(false),
                            delegate -> new RecordingOperation(
                                    delegate,
                                    engineRef -> {
                                        Assert.assertEquals(0, engineRef.getRoleSwitchReadLockCount());
                                        events.add("beforeExecute");
                                        if (throwInBefore.get()) {
                                            throw CairoException.nonCritical().put("prep failed");
                                        }
                                    },
                                    engineRef -> events.add("execute"),
                                    () -> {
                                        rollbackCalls.incrementAndGet();
                                        events.add("rollbackBeforeExecute");
                                    },
                                    closeCalls
                            )
                    );
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)
                            .with(AllowAllSecurityContext.INSTANCE);
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                CairoEngine.execute(compiler, "DROP TABLE IF EXISTS nonexistent_t", ctx, null);
                Assert.assertEquals(List.of("beforeExecute", "execute"), events);
                Assert.assertEquals(0, rollbackCalls.get());
                Assert.assertEquals(1, closeCalls.get());

                events.clear();
                throwInBefore.set(true);
                try {
                    CairoEngine.execute(compiler, "DROP TABLE IF EXISTS nonexistent_t", ctx, null);
                    Assert.fail("Expected CairoException from beforeExecute");
                } catch (CairoException e) {
                    Assert.assertTrue(e.getMessage().contains("prep failed"));
                }
                Assert.assertEquals(List.of("beforeExecute"), events);
                Assert.assertEquals(0, rollbackCalls.get());
                Assert.assertEquals("Operation must be closed when beforeExecute throws", 2, closeCalls.get());
            }
        });
    }

    @Test
    public void testExecuteFencedRetriesOnceAndCleansUpVolumeOnRetryBeforeExecuteException() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicBoolean failSoftLink = new AtomicBoolean(false);
            final AtomicBoolean failMkdirs = new AtomicBoolean(false);
            final FilesFacade ff = new TestFilesFacadeImpl() {
                @Override
                public int mkdirs(Path path, int mode) {
                    if (failMkdirs.get() && Utf8s.containsAscii(path, "t_vol_mkdir")) {
                        return -1;
                    }
                    return super.mkdirs(path, mode);
                }

                @Override
                public int softLink(LPSZ src, LPSZ softLink) {
                    if (failSoftLink.get()) {
                        return -1;
                    }
                    return super.softLink(src, softLink);
                }
            };
            final VolumeTestConfiguration cfg = new VolumeTestConfiguration(root, ff);
            final File volDir = temp.newFolder("fence_vol");
            try (Path p = new Path()) {
                cfg.getVolumeDefinitions().of("vol->" + volDir.getAbsolutePath(), p, root);
            }
            try (
                    VolumeRetryCairoEngine engine = new VolumeRetryCairoEngine(cfg, readOnly);
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)
                            .with(AllowAllSecurityContext.INSTANCE);
                    SqlCompiler compiler = engine.getSqlCompiler()
            ) {
                final RetryOnceDefinitionExtension ext = (RetryOnceDefinitionExtension) engine.getTableDefinitionExtension();
                final long errBefore = engine.getMetrics().healthMetrics().queryErrorCounter();

                // (a) RetryBeforeExecuteException on attempt 0 rolls back the partial volume dir and dbRoot
                // symlink, releases roleSwitchReadLock, re-runs beforeExecute(ctx, true) outside the lock,
                // succeeds on attempt 1, and does not increment queryErrorCounter.
                final List<Boolean> beforeForces = new ArrayList<>();
                final CompiledQuery cq = compiler.compile(
                        "CREATE TABLE t_vol (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL IN VOLUME 'vol'",
                        ctx
                );
                try (Operation delegate = cq.getOperation()) {
                    Assert.assertNotNull(delegate);
                    final Operation wrapped = new Operation() {
                        @Override
                        public void beforeExecute(SqlExecutionContext sqlExecutionContext, boolean force) throws SqlException, CairoException {
                            assertRoleSwitchWriteLockAvailable(engine, true);
                            Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                            beforeForces.add(force);
                            delegate.beforeExecute(sqlExecutionContext, force);
                        }

                        @Override
                        public void close() {
                            delegate.close();
                        }

                        @Override
                        public OperationFuture execute(SqlExecutionContext sqlExecutionContext, @Nullable SCSequence eventSubSeq) throws SqlException, CairoException {
                            assertRoleSwitchWriteLockAvailable(engine, false);
                            Assert.assertEquals(1, engine.getRoleSwitchReadLockCount());
                            return delegate.execute(sqlExecutionContext, eventSubSeq);
                        }

                        @Override
                        public int getOperationCode() {
                            return delegate.getOperationCode();
                        }

                        @Override
                        public OperationFuture getOperationFuture() {
                            return delegate.getOperationFuture();
                        }

                        @Override
                        public void rollbackBeforeExecute() {
                            delegate.rollbackBeforeExecute();
                        }
                    };
                    try (OperationFuture future = Operation.executeFenced(wrapped, cq.getType(), engine, ctx, null)) {
                        if (future != null) {
                            future.await();
                        }
                    }
                }
                Assert.assertEquals(List.of(false, true), beforeForces);
                Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                final String abandonedDir = ext.abandonedDir.get();
                Assert.assertNotNull("first writeDefinitionFiles call must record abandoned dir", abandonedDir);
                final TableToken finalToken = engine.verifyTableName("t_vol");
                Assert.assertNotEquals(abandonedDir, finalToken.getDirName());
                Assert.assertFalse(
                        "abandoned volume dir must be removed on retry rollback",
                        Files.exists(Paths.get(volDir.getAbsolutePath(), abandonedDir), LinkOption.NOFOLLOW_LINKS)
                );
                Assert.assertFalse(
                        "abandoned dbRoot symlink must be removed on retry rollback",
                        Files.exists(Paths.get(cfg.getDbRoot().toString(), abandonedDir), LinkOption.NOFOLLOW_LINKS)
                );
                Assert.assertTrue(
                        "final volume dir must exist",
                        Files.isDirectory(Paths.get(volDir.getAbsolutePath(), finalToken.getDirName()))
                );
                Assert.assertTrue(
                        "final dbRoot symlink must exist",
                        Files.isSymbolicLink(Paths.get(cfg.getDbRoot().toString(), finalToken.getDirName()))
                );
                Assert.assertEquals(
                        "RetryBeforeExecuteException must not increment queryErrorCounter",
                        errBefore,
                        engine.getMetrics().healthMetrics().queryErrorCounter()
                );

                // Cover TableUtils.createTableOrMatViewInVolume rollback when softLink fails (dirCreated && !linkCreated)
                // and when mkdirs fails (!dirCreated && !linkCreated), and verify non-retry errors still increment queryErrorCounter.
                failSoftLink.set(true);
                try {
                    final CompiledQuery softLinkCq = compiler.compile(
                            "CREATE TABLE t_vol_softlink (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL IN VOLUME 'vol'",
                            ctx
                    );
                    try (Operation op = softLinkCq.getOperation()) {
                        Assert.assertNotNull(op);
                        Operation.executeFenced(op, softLinkCq.getType(), engine, ctx, null);
                        Assert.fail("expected softLink failure");
                    } catch (SqlException e) {
                        Assert.assertTrue(e.getMessage(), e.getMessage().contains("could not create soft link"));
                    }
                } finally {
                    failSoftLink.set(false);
                }
                final String[] volEntries = volDir.list();
                Assert.assertNotNull(volEntries);
                Assert.assertEquals(
                        "softLink failure must remove newly created volume dir: " + Arrays.toString(volEntries),
                        List.of(finalToken.getDirName()),
                        Arrays.asList(volEntries)
                );
                Assert.assertEquals(errBefore + 1, engine.getMetrics().healthMetrics().queryErrorCounter());

                failMkdirs.set(true);
                try {
                    final CompiledQuery mkdirCq = compiler.compile(
                            "CREATE TABLE t_vol_mkdir (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL IN VOLUME 'vol'",
                            ctx
                    );
                    try (Operation op = mkdirCq.getOperation()) {
                        Assert.assertNotNull(op);
                        Operation.executeFenced(op, mkdirCq.getType(), engine, ctx, null);
                        Assert.fail("expected mkdirs failure");
                    } catch (SqlException e) {
                        Assert.assertTrue(e.getMessage(), e.getMessage().contains("could not create"));
                    }
                } finally {
                    failMkdirs.set(false);
                }

                // (b) A second RetryBeforeExecuteException (attempt > 0) fails cleanly with a non-critical
                // CairoException without looping forever or leaking the raw stackless control-flow signal.
                beforeForces.clear();
                final AtomicInteger executeCalls = new AtomicInteger();
                final AtomicInteger rollbackCalls = new AtomicInteger();
                final Operation alwaysRetryOp = new Operation() {
                    @Override
                    public void beforeExecute(SqlExecutionContext sqlExecutionContext, boolean force) {
                        Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                        beforeForces.add(force);
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public OperationFuture execute(SqlExecutionContext sqlExecutionContext, @Nullable SCSequence eventSubSeq) {
                        Assert.assertEquals(1, engine.getRoleSwitchReadLockCount());
                        executeCalls.incrementAndGet();
                        throw Operation.RetryBeforeExecuteException.INSTANCE;
                    }

                    @Override
                    public int getOperationCode() {
                        return 0;
                    }

                    @Override
                    public OperationFuture getOperationFuture() {
                        return null;
                    }

                    @Override
                    public void rollbackBeforeExecute() {
                        rollbackCalls.incrementAndGet();
                    }
                };
                try {
                    Operation.executeFenced(alwaysRetryOp, CompiledQuery.CREATE_TABLE, engine, ctx, null);
                    Assert.fail("expected non-critical CairoException on attempt > 0");
                } catch (CairoException e) {
                    Assert.assertFalse(e.isCritical());
                    TestUtils.assertContains(e.getFlyweightMessage(), "concurrent role or schema change");
                }
                Assert.assertEquals(List.of(false, true), beforeForces);
                Assert.assertEquals(2, executeCalls.get());
                Assert.assertEquals(0, rollbackCalls.get());
                Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());

                // (c) Read-only flip during forced beforeExecute(ctx, true) aborts before execute()
                // and invokes rollbackBeforeExecute() outside roleSwitchReadLock.
                beforeForces.clear();
                executeCalls.set(0);
                rollbackCalls.set(0);
                final Operation flipOnRetryOp = new Operation() {
                    @Override
                    public void beforeExecute(SqlExecutionContext sqlExecutionContext, boolean force) {
                        Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                        beforeForces.add(force);
                        if (force) {
                            readOnly.set(true);
                        }
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public OperationFuture execute(SqlExecutionContext sqlExecutionContext, @Nullable SCSequence eventSubSeq) {
                        Assert.assertEquals(1, engine.getRoleSwitchReadLockCount());
                        if (executeCalls.incrementAndGet() == 1) {
                            throw Operation.RetryBeforeExecuteException.INSTANCE;
                        }
                        Assert.fail("execute must not run after read-only flip during forced beforeExecute");
                        return null;
                    }

                    @Override
                    public int getOperationCode() {
                        return 0;
                    }

                    @Override
                    public OperationFuture getOperationFuture() {
                        return null;
                    }

                    @Override
                    public void rollbackBeforeExecute() {
                        assertRoleSwitchWriteLockAvailable(engine, true);
                        Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                        rollbackCalls.incrementAndGet();
                    }
                };
                try {
                    Operation.executeFenced(flipOnRetryOp, CompiledQuery.CREATE_TABLE, engine, ctx, null);
                    Assert.fail("expected read-only refusal after flip during forced beforeExecute");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isReadOnlyAccessRefusal());
                } finally {
                    readOnly.set(false);
                }
                Assert.assertEquals(List.of(false, true), beforeForces);
                Assert.assertEquals(1, executeCalls.get());
                Assert.assertEquals(1, rollbackCalls.get());
                Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
            } finally {
                cfg.getVolumeDefinitions().clear();
            }
        });
    }

    @Test
    public void testHttpExecBeforeExecuteRunsOutsideRoleSwitchFenceAndCleansUp() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicBoolean failBeforeExecute = new AtomicBoolean(false);
            final AtomicBoolean flipReadOnlyDuringBefore = new AtomicBoolean(false);
            final List<String> events = new ArrayList<>();
            final AtomicInteger closeCalls = new AtomicInteger();
            final AtomicReference<CairoEngine> engineRef = new AtomicReference<>();

            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root);
            final DefaultHttpServerConfiguration httpConfig = new HttpServerConfigurationBuilder()
                    .withPort(0)
                    .build(cfg);
            final TestWorkerPool workerPool = new TestWorkerPool(1, httpConfig.getMetrics());

            try (
                    HookedCairoEngine engine = new HookedCairoEngine(
                            cfg,
                            readOnly,
                            delegate -> new RecordingOperation(
                                    delegate,
                                    eng -> {
                                        assertRoleSwitchWriteLockAvailable(eng, true);
                                        Assert.assertEquals(0, eng.getRoleSwitchReadLockCount());
                                        events.add("beforeExecute");
                                        if (flipReadOnlyDuringBefore.get()) {
                                            readOnly.set(true);
                                        }
                                        if (failBeforeExecute.get()) {
                                            throw CairoException.nonCritical().put("pre-fence I/O failure");
                                        }
                                    },
                                    eng -> {
                                        assertRoleSwitchWriteLockAvailable(eng, false);
                                        Assert.assertEquals(1, eng.getRoleSwitchReadLockCount());
                                        events.add("execute");
                                    },
                                    () -> {
                                        final CairoEngine eng = engineRef.get();
                                        assertRoleSwitchWriteLockAvailable(eng, true);
                                        Assert.assertEquals(0, eng.getRoleSwitchReadLockCount());
                                        events.add("rollbackBeforeExecute");
                                    },
                                    closeCalls
                            )
                    );
                    HttpServer httpServer = new HttpServer(httpConfig, workerPool, PlainSocketFactory.INSTANCE)
            ) {
                engineRef.set(engine);
                httpServer.bind(new HttpRequestHandlerFactory() {
                    @Override
                    public ObjHashSet<String> getUrls() {
                        final ObjHashSet<String> urls = new ObjHashSet<>();
                        urls.add("/exec");
                        return urls;
                    }

                    @Override
                    public HttpRequestHandler newInstance() {
                        return new JsonQueryProcessor(httpConfig.getJsonQueryProcessorConfiguration(), engine, 1);
                    }
                });

                workerPool.start(LOG);
                try {
                    final int port = httpServer.getPort();

                    // 1. Normal execution: beforeExecute runs outside fence, execute runs inside fence, no rollback.
                    HttpResponse ok = sendHttpExec(port, "DROP TABLE IF EXISTS nonexistent_http_t");
                    Assert.assertEquals(ok.body, 200, ok.status);
                    Assert.assertEquals(List.of("beforeExecute", "execute"), events);
                    Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                    Assert.assertEquals(1, closeCalls.get());

                    // 2. Throw in beforeExecute: execute and rollback skipped, op freed, lock not held.
                    events.clear();
                    failBeforeExecute.set(true);
                    HttpResponse err = sendHttpExec(port, "DROP TABLE IF EXISTS nonexistent_http_t");
                    Assert.assertEquals(err.body, 400, err.status);
                    Assert.assertTrue(err.body, err.body.contains("pre-fence I/O failure"));
                    Assert.assertEquals(List.of("beforeExecute"), events);
                    Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                    Assert.assertEquals("Operation must be freed when beforeExecute throws", 2, closeCalls.get());
                    failBeforeExecute.set(false);

                    // 3. Role flips to read-only during beforeExecute: in-lock re-check refuses without execute(),
                    //    and rollbackBeforeExecute runs outside the role-switch lock before op.close().
                    events.clear();
                    flipReadOnlyDuringBefore.set(true);
                    HttpResponse flipped = sendHttpExec(port, "DROP TABLE IF EXISTS nonexistent_http_t");
                    Assert.assertEquals(flipped.body, 403, flipped.status);
                    Assert.assertTrue(flipped.body, flipped.body.contains("replica access is read-only"));
                    Assert.assertEquals(List.of("beforeExecute", "rollbackBeforeExecute"), events);
                    Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                    Assert.assertEquals(3, closeCalls.get());
                    flipReadOnlyDuringBefore.set(false);

                    // 4. Already read-only: refused before beforeExecute runs; neither execute nor rollback runs.
                    events.clear();
                    HttpResponse refused = sendHttpExec(port, "DROP TABLE IF EXISTS nonexistent_http_t");
                    Assert.assertEquals(refused.body, 403, refused.status);
                    Assert.assertTrue(events.isEmpty());
                    Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                    Assert.assertEquals(4, closeCalls.get());
                } finally {
                    workerPool.halt();
                }
            }
        });
    }

    @Test
    public void testPgPipelineEntryBeforeExecuteRunsOutsideRoleSwitchFenceAndTracksMetrics() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicBoolean failWithSqlException = new AtomicBoolean(false);
            final AtomicBoolean failWithCairoException = new AtomicBoolean(false);
            final AtomicBoolean flipReadOnlyDuringBefore = new AtomicBoolean(false);
            final List<String> events = new ArrayList<>();
            final AtomicInteger closeCalls = new AtomicInteger();
            final AtomicReference<CairoEngine> engineRef = new AtomicReference<>();

            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root);
            try (
                    HookedCairoEngine engine = new HookedCairoEngine(
                            cfg,
                            readOnly,
                            delegate -> new RecordingOperation(
                                    delegate,
                                    eng -> {
                                        assertRoleSwitchWriteLockAvailable(eng, true);
                                        Assert.assertEquals(0, eng.getRoleSwitchReadLockCount());
                                        events.add("beforeExecute");
                                        if (flipReadOnlyDuringBefore.get()) {
                                            readOnly.set(true);
                                        }
                                        if (failWithSqlException.get()) {
                                            throw SqlException.$(0, "pre-fence sql error");
                                        }
                                        if (failWithCairoException.get()) {
                                            throw CairoException.nonCritical().put("pre-fence cairo error");
                                        }
                                    },
                                    eng -> {
                                        assertRoleSwitchWriteLockAvailable(eng, false);
                                        Assert.assertEquals(1, eng.getRoleSwitchReadLockCount());
                                        events.add("execute");
                                    },
                                    () -> {
                                        final CairoEngine eng = engineRef.get();
                                        assertRoleSwitchWriteLockAvailable(eng, true);
                                        Assert.assertEquals(0, eng.getRoleSwitchReadLockCount());
                                        events.add("rollbackBeforeExecute");
                                    },
                                    closeCalls
                            )
                    );
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)
                            .with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(cfg), null);
                    PGPipelineEntry entry = new PGPipelineEntry(engine)
            ) {
                engineRef.set(engine);
                engine.getMetrics().pgWireMetrics().resetQueryCounters();
                final CharacterStore bindCharStore = new CharacterStore(16, 16);
                final DirectUtf8String directUtf8String = new DirectUtf8String();
                final ObjectPool<DirectBinarySequence> binaryPool = new ObjectPool<>(DirectBinarySequence::new, 4);

                // 1. Normal execution: beforeExecute runs outside fence, execute runs inside fence, no rollback.
                entry.compileNewSQL("DROP TABLE IF EXISTS nonexistent_pg_t", engine, ctx, null, false);
                executePgEntry(entry, ctx, bindCharStore, directUtf8String, binaryPool);
                Assert.assertFalse(entry.isError());
                Assert.assertEquals(List.of("beforeExecute", "execute"), events);
                Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                Assert.assertEquals(1, engine.getMetrics().pgWireMetrics().startedQueriesCount());
                Assert.assertEquals(1, engine.getMetrics().pgWireMetrics().completedQueriesCount());

                // 2. Throw SqlException in beforeExecute: execute and rollback skipped, metrics markComplete, lock released.
                events.clear();
                failWithSqlException.set(true);
                entry.close();
                entry.compileNewSQL("DROP TABLE IF EXISTS nonexistent_pg_t", engine, ctx, null, false);
                executePgEntry(entry, ctx, bindCharStore, directUtf8String, binaryPool);
                Assert.assertTrue(entry.isError());
                Assert.assertTrue(entry.getErrorMessageSink().toString().contains("pre-fence sql error"));
                Assert.assertEquals(List.of("beforeExecute"), events);
                Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                Assert.assertEquals(2, engine.getMetrics().pgWireMetrics().startedQueriesCount());
                Assert.assertEquals(2, engine.getMetrics().pgWireMetrics().completedQueriesCount());
                failWithSqlException.set(false);

                // 3. Throw CairoException in beforeExecute: execute and rollback skipped, metrics markComplete, lock released.
                events.clear();
                failWithCairoException.set(true);
                entry.close();
                entry.compileNewSQL("DROP TABLE IF EXISTS nonexistent_pg_t", engine, ctx, null, false);
                executePgEntry(entry, ctx, bindCharStore, directUtf8String, binaryPool);
                Assert.assertTrue(entry.isError());
                Assert.assertTrue(entry.getErrorMessageSink().toString().contains("pre-fence cairo error"));
                Assert.assertEquals(List.of("beforeExecute"), events);
                Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                Assert.assertEquals(3, engine.getMetrics().pgWireMetrics().startedQueriesCount());
                Assert.assertEquals(3, engine.getMetrics().pgWireMetrics().completedQueriesCount());
                failWithCairoException.set(false);

                // 4. Role flips to read-only during beforeExecute: in-lock re-check refuses without execute(),
                //    and rollbackBeforeExecute runs outside the role-switch lock.
                events.clear();
                flipReadOnlyDuringBefore.set(true);
                entry.close();
                entry.compileNewSQL("DROP TABLE IF EXISTS nonexistent_pg_t", engine, ctx, null, false);
                executePgEntry(entry, ctx, bindCharStore, directUtf8String, binaryPool);
                Assert.assertTrue(entry.isError());
                Assert.assertTrue(entry.getErrorMessageSink().toString().contains("replica access is read-only"));
                Assert.assertEquals(List.of("beforeExecute", "rollbackBeforeExecute"), events);
                Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                Assert.assertEquals(4, engine.getMetrics().pgWireMetrics().startedQueriesCount());
                Assert.assertEquals(4, engine.getMetrics().pgWireMetrics().completedQueriesCount());
                flipReadOnlyDuringBefore.set(false);

                // 5. Already read-only: refused before beforeExecute runs; neither execute nor rollback runs.
                events.clear();
                entry.close();
                entry.compileNewSQL("DROP TABLE IF EXISTS nonexistent_pg_t", engine, ctx, null, false);
                executePgEntry(entry, ctx, bindCharStore, directUtf8String, binaryPool);
                Assert.assertTrue(entry.isError());
                Assert.assertTrue(entry.getErrorMessageSink().toString().contains("replica access is read-only"));
                Assert.assertTrue(events.isEmpty());
                Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                Assert.assertEquals(4, engine.getMetrics().pgWireMetrics().startedQueriesCount());
                Assert.assertEquals(4, engine.getMetrics().pgWireMetrics().completedQueriesCount());
            }
            Assert.assertEquals(5, closeCalls.get());
        });
    }

    /**
     * Verifies PGWire Extended Query Protocol named prepared statements / portals:
     * {@code PGConnectionContext} retains the compiled {@link Operation} across errors without calling
     * {@code operation.close()}. When {@code beforeExecute} succeeds and the role flips to read-only before
     * {@code roleSwitchReadLock} / in-lock re-check throws {@code readOnlyAccess()}, {@code rollbackBeforeExecute()}
     * MUST still run outside the role-switch lock so pre-fence state cannot leak on the retained {@code Operation}.
     */
    @Test
    public void testPgWireRetainedPreparedStatementAndPortalRollBackBeforeExecuteWithoutClose() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicBoolean flipReadOnlyDuringBefore = new AtomicBoolean(false);
            final AtomicBoolean throwInRollback = new AtomicBoolean(false);
            final AtomicInteger activePrepState = new AtomicInteger();
            final AtomicInteger rollbackCalls = new AtomicInteger();
            final AtomicInteger closeCalls = new AtomicInteger();
            final List<String> events = new ArrayList<>();
            final AtomicReference<CairoEngine> engineRef = new AtomicReference<>();

            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root);
            try (
                    HookedCairoEngine engine = new HookedCairoEngine(
                            cfg,
                            readOnly,
                            delegate -> new RecordingOperation(
                                    delegate,
                                    eng -> {
                                        assertRoleSwitchWriteLockAvailable(eng, true);
                                        Assert.assertEquals(0, eng.getRoleSwitchReadLockCount());
                                        Assert.assertEquals(
                                                "prior pre-fence state must have been released before re-execution",
                                                0,
                                                activePrepState.get()
                                        );
                                        activePrepState.incrementAndGet();
                                        events.add("beforeExecute");
                                        if (flipReadOnlyDuringBefore.get()) {
                                            readOnly.set(true);
                                        }
                                    },
                                    eng -> {
                                        assertRoleSwitchWriteLockAvailable(eng, false);
                                        Assert.assertEquals(1, eng.getRoleSwitchReadLockCount());
                                        Assert.assertEquals(0, activePrepState.decrementAndGet());
                                        events.add("execute");
                                    },
                                    () -> {
                                        final CairoEngine eng = engineRef.get();
                                        assertRoleSwitchWriteLockAvailable(eng, true);
                                        Assert.assertEquals(0, eng.getRoleSwitchReadLockCount());
                                        Assert.assertEquals(0, activePrepState.decrementAndGet());
                                        rollbackCalls.incrementAndGet();
                                        events.add("rollbackBeforeExecute");
                                        if (throwInRollback.get()) {
                                            throw CairoException.nonCritical().put("secondary rollback failure");
                                        }
                                    },
                                    closeCalls
                            )
                    );
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)
                            .with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(cfg), null);
                    PGPipelineEntry preparedEntry = new PGPipelineEntry(engine)
            ) {
                engineRef.set(engine);
                engine.getMetrics().pgWireMetrics().resetQueryCounters();
                final CharacterStore bindCharStore = new CharacterStore(16, 16);
                final DirectUtf8String directUtf8String = new DirectUtf8String();
                final ObjectPool<DirectBinarySequence> binaryPool = new ObjectPool<>(DirectBinarySequence::new, 4);
                final ObjectStackPool<PGPipelineEntry> entryPool = new ObjectStackPool<>(() -> new PGPipelineEntry(engine), 4);

                preparedEntry.setNamedStatement(new Utf8String("stmt_drop"));
                preparedEntry.compileNewSQL("DROP TABLE IF EXISTS nonexistent_prepared_t", engine, ctx, null, false);
                Assert.assertTrue(preparedEntry.isPreparedStatement());

                // 1. Direct execution of named prepared statement: beforeExecute succeeds, role flips to read-only,
                //    in-lock re-check throws readOnlyAccess(). Operation is NOT closed, yet rollbackBeforeExecute runs!
                flipReadOnlyDuringBefore.set(true);
                executePgEntry(preparedEntry, ctx, bindCharStore, directUtf8String, binaryPool);
                Assert.assertTrue(preparedEntry.isError());
                Assert.assertTrue(preparedEntry.getErrorMessageSink().toString().contains("replica access is read-only"));
                Assert.assertEquals(List.of("beforeExecute", "rollbackBeforeExecute"), events);
                Assert.assertEquals(0, activePrepState.get());
                Assert.assertEquals(1, rollbackCalls.get());
                Assert.assertEquals("named prepared statement retains Operation across errors", 0, closeCalls.get());
                Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                Assert.assertEquals(1, engine.getMetrics().pgWireMetrics().startedQueriesCount());
                Assert.assertEquals(1, engine.getMetrics().pgWireMetrics().completedQueriesCount());

                // 2. Portal copy of the same retained prepared statement: portal.close() does NOT close Operation,
                //    and a secondary throw in rollbackBeforeExecute must NOT mask the primary read-only refusal.
                events.clear();
                readOnly.set(false);
                throwInRollback.set(true);
                preparedEntry.setStateExec(true);
                try (PGPipelineEntry portal = preparedEntry.copyIfExecuted(entryPool)) {
                    Assert.assertNotSame(preparedEntry, portal);
                    executePgEntry(portal, ctx, bindCharStore, directUtf8String, binaryPool);
                    Assert.assertTrue(portal.isError());
                    Assert.assertTrue(
                            "primary read-only refusal must not be masked by secondary rollback failure",
                            portal.getErrorMessageSink().toString().contains("replica access is read-only")
                    );
                }
                Assert.assertEquals(List.of("beforeExecute", "rollbackBeforeExecute"), events);
                Assert.assertEquals(0, activePrepState.get());
                Assert.assertEquals(2, rollbackCalls.get());
                Assert.assertEquals("closing a portal copy must not close the parent Operation", 0, closeCalls.get());
                Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                Assert.assertEquals(2, engine.getMetrics().pgWireMetrics().startedQueriesCount());
                Assert.assertEquals(2, engine.getMetrics().pgWireMetrics().completedQueriesCount());

                // 3. After role recovers, re-executing a fresh portal of the retained prepared statement succeeds
                //    cleanly with no leaked pre-fence state and no extra rollback call.
                events.clear();
                readOnly.set(false);
                flipReadOnlyDuringBefore.set(false);
                throwInRollback.set(false);
                try (PGPipelineEntry portal = preparedEntry.copyIfExecuted(entryPool)) {
                    executePgEntry(portal, ctx, bindCharStore, directUtf8String, binaryPool);
                    Assert.assertFalse(portal.isError());
                }
                Assert.assertEquals(List.of("beforeExecute", "execute"), events);
                Assert.assertEquals(0, activePrepState.get());
                Assert.assertEquals(2, rollbackCalls.get());
                Assert.assertEquals(0, closeCalls.get());
                Assert.assertEquals(3, engine.getMetrics().pgWireMetrics().startedQueriesCount());
                Assert.assertEquals(3, engine.getMetrics().pgWireMetrics().completedQueriesCount());
            }
            Assert.assertEquals("Operation is closed once when prepared statement closes", 1, closeCalls.get());
        });
    }

    @Test
    public void testQwpEgressBeforeExecuteRunsOutsideRoleSwitchFenceAndCleansUp() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicBoolean failBeforeExecute = new AtomicBoolean(false);
            final AtomicBoolean flipReadOnlyDuringBefore = new AtomicBoolean(false);
            final AtomicBoolean throwInRollback = new AtomicBoolean(false);
            final List<String> events = new ArrayList<>();
            final AtomicInteger closeCalls = new AtomicInteger();
            final AtomicReference<CairoEngine> engineRef = new AtomicReference<>();

            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root);
            final DefaultHttpServerConfiguration httpConfig = new HttpServerConfigurationBuilder()
                    .withPort(0)
                    .build(cfg);
            final TestWorkerPool workerPool = new TestWorkerPool(1, httpConfig.getMetrics());

            try (
                    HookedCairoEngine engine = new HookedCairoEngine(
                            cfg,
                            readOnly,
                            delegate -> new RecordingOperation(
                                    delegate,
                                    eng -> {
                                        assertRoleSwitchWriteLockAvailable(eng, true);
                                        Assert.assertEquals(0, eng.getRoleSwitchReadLockCount());
                                        events.add("beforeExecute");
                                        if (flipReadOnlyDuringBefore.get()) {
                                            readOnly.set(true);
                                        }
                                        if (failBeforeExecute.get()) {
                                            throw CairoException.nonCritical().put("pre-fence egress failure");
                                        }
                                    },
                                    eng -> {
                                        assertRoleSwitchWriteLockAvailable(eng, false);
                                        Assert.assertEquals(1, eng.getRoleSwitchReadLockCount());
                                        events.add("execute");
                                    },
                                    () -> {
                                        final CairoEngine eng = engineRef.get();
                                        assertRoleSwitchWriteLockAvailable(eng, true);
                                        Assert.assertEquals(0, eng.getRoleSwitchReadLockCount());
                                        events.add("rollbackBeforeExecute");
                                        if (throwInRollback.get()) {
                                            throw CairoException.nonCritical().put("secondary rollback failure");
                                        }
                                    },
                                    closeCalls
                            )
                    );
                    HttpServer httpServer = new HttpServer(httpConfig, workerPool, PlainSocketFactory.INSTANCE)
            ) {
                engineRef.set(engine);
                httpServer.bind(new HttpRequestHandlerFactory() {
                    @Override
                    public ObjHashSet<String> getUrls() {
                        return httpConfig.getContextPathQWPRead();
                    }

                    @Override
                    public HttpRequestHandler newInstance() {
                        return new QwpEgressHttpProcessor(engine, httpConfig, 1);
                    }
                });

                workerPool.start(LOG);
                try {
                    final int port = httpServer.getPort();
                    try (QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + port + ";")) {
                        client.connect();

                        // 1. Normal execution: beforeExecute runs outside fence, execute runs inside fence, no rollback.
                        QwpExecResult ok = sendQwpEgressExec(client, "DROP TABLE IF EXISTS nonexistent_qwp_t");
                        Assert.assertEquals(ok.errorMessage, QwpConstants.STATUS_OK, ok.status);
                        Assert.assertEquals(CompiledQuery.DROP, ok.opType);
                        Assert.assertEquals(List.of("beforeExecute", "execute"), events);
                        Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                        Assert.assertEquals(1, closeCalls.get());

                        // 2. Throw in beforeExecute: execute and rollback skipped, op freed, lock not held.
                        events.clear();
                        failBeforeExecute.set(true);
                        QwpExecResult err = sendQwpEgressExec(client, "DROP TABLE IF EXISTS nonexistent_qwp_t");
                        Assert.assertEquals(QwpConstants.STATUS_INTERNAL_ERROR, err.status);
                        Assert.assertTrue(err.errorMessage, err.errorMessage.contains("pre-fence egress failure"));
                        Assert.assertEquals(List.of("beforeExecute"), events);
                        Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                        Assert.assertEquals("Operation must be freed when beforeExecute throws", 2, closeCalls.get());
                        failBeforeExecute.set(false);

                        // 3. Role flips to read-only during beforeExecute: in-lock re-check refuses without execute(),
                        //    rollbackBeforeExecute runs outside the role-switch lock, and a throw in rollback does
                        //    not mask the primary read-only refusal.
                        events.clear();
                        flipReadOnlyDuringBefore.set(true);
                        throwInRollback.set(true);
                        QwpExecResult flipped = sendQwpEgressExec(client, "DROP TABLE IF EXISTS nonexistent_qwp_t");
                        Assert.assertEquals(QwpConstants.STATUS_SECURITY_ERROR, flipped.status);
                        Assert.assertTrue(flipped.errorMessage, flipped.errorMessage.contains("replica access is read-only"));
                        Assert.assertEquals(List.of("beforeExecute", "rollbackBeforeExecute"), events);
                        Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                        Assert.assertEquals(3, closeCalls.get());
                        flipReadOnlyDuringBefore.set(false);
                        throwInRollback.set(false);

                        // 4. Already read-only: refused before beforeExecute runs; neither execute nor rollback runs,
                        //    and operation is still freed cleanly.
                        events.clear();
                        QwpExecResult refusedDrop = sendQwpEgressExec(client, "DROP TABLE IF EXISTS nonexistent_qwp_t");
                        Assert.assertEquals(QwpConstants.STATUS_SECURITY_ERROR, refusedDrop.status);
                        Assert.assertTrue(refusedDrop.errorMessage, refusedDrop.errorMessage.contains("replica access is read-only"));
                        Assert.assertTrue(events.isEmpty());
                        Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                        Assert.assertEquals(4, closeCalls.get());

                        // 5. CREATE TABLE on read-only node: refused by ReadOnlyStatementGate without creating the table.
                        QwpExecResult refusedCreate = sendQwpEgressExec(
                                client,
                                "CREATE TABLE qwp_ro_blocked (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL"
                        );
                        Assert.assertEquals(QwpConstants.STATUS_SECURITY_ERROR, refusedCreate.status);
                        Assert.assertTrue(refusedCreate.errorMessage, refusedCreate.errorMessage.contains("replica access is read-only"));
                        Assert.assertNull(engine.getTableTokenIfExists("qwp_ro_blocked"));
                        Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
                    }
                } finally {
                    workerPool.halt();
                }
            }
        });
    }

    @Test
    public void testQwpEgressParseTimeExecutedDdlSucceedsWhenDemoteLandsAfterCompile() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean readOnly = new AtomicBoolean(false);
            final AtomicBoolean flipReadOnlyAfterTruncateCompile = new AtomicBoolean(false);
            final CairoConfiguration cfg = new DefaultTestCairoConfiguration(root);
            final DefaultHttpServerConfiguration httpConfig = new HttpServerConfigurationBuilder()
                    .withPort(0)
                    .build(cfg);
            final TestWorkerPool workerPool = new TestWorkerPool(1, httpConfig.getMetrics());

            try (
                    CairoEngine engine = new CairoEngine(cfg) {
                        @Override
                        public SqlCompiler getSqlCompiler() {
                            return new SqlCompilerImpl(this) {
                                @Override
                                public CompiledQuery compile(@NotNull CharSequence sqlText, SqlExecutionContext executionContext) throws SqlException {
                                    final CompiledQuery cq = super.compile(sqlText, executionContext);
                                    if (cq.getType() == CompiledQuery.TRUNCATE && flipReadOnlyAfterTruncateCompile.compareAndSet(true, false)) {
                                        readOnly.set(true);
                                    }
                                    return cq;
                                }
                            };
                        }

                        @Override
                        public boolean isReadOnlyMode() {
                            return readOnly.get();
                        }
                    };
                    HttpServer httpServer = new HttpServer(httpConfig, workerPool, PlainSocketFactory.INSTANCE)
            ) {
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                    ctx.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(cfg), null);
                    engine.execute("CREATE TABLE qwp_trunc_race (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                    engine.execute("INSERT INTO qwp_trunc_race VALUES (1, '2024-01-01'), (2, '2024-01-02')", ctx);
                }

                httpServer.bind(new HttpRequestHandlerFactory() {
                    @Override
                    public ObjHashSet<String> getUrls() {
                        return httpConfig.getContextPathQWPRead();
                    }

                    @Override
                    public HttpRequestHandler newInstance() {
                        return new QwpEgressHttpProcessor(engine, httpConfig, 1);
                    }
                });

                workerPool.start(LOG);
                try {
                    final int port = httpServer.getPort();
                    try (QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + port + ";")) {
                        client.connect();
                        // Demote lands right after compiler.compile() already executed TRUNCATE:
                        // QWP egress must report EXEC_DONE rather than a spurious read-only error.
                        flipReadOnlyAfterTruncateCompile.set(true);
                        QwpExecResult res = sendQwpEgressExec(client, "TRUNCATE TABLE qwp_trunc_race");
                        Assert.assertEquals(res.errorMessage, QwpConstants.STATUS_OK, res.status);
                        Assert.assertEquals(CompiledQuery.TRUNCATE, res.opType);
                        Assert.assertTrue(readOnly.get());
                    }
                } finally {
                    workerPool.halt();
                }
            }
        });
    }

    private static void assertRoleSwitchWriteLockAvailable(CairoEngine engine, boolean expectedAvailable) {
        final Lock writeLock = engine.getRoleSwitchWriteLock();
        final boolean acquired = writeLock.tryLock();
        if (acquired) {
            writeLock.unlock();
        }
        Assert.assertEquals(
                expectedAvailable
                        ? "roleSwitchReadLock must NOT be held outside execute()"
                        : "roleSwitchReadLock MUST be held during execute()",
                expectedAvailable,
                acquired
        );
    }

    private static void executePgEntry(
            PGPipelineEntry entry,
            SqlExecutionContextImpl ctx,
            CharacterStore bindCharStore,
            DirectUtf8String directUtf8String,
            ObjectPool<DirectBinarySequence> binaryPool
    ) throws Exception {
        entry.msgExecute(
                ctx,
                IMPLICIT_TRANSACTION,
                null,
                new ObjObjHashMap<>(),
                null,
                bindCharStore,
                directUtf8String,
                binaryPool,
                new SCSequence(),
                null
        );
    }

    private static QwpExecResult sendQwpEgressExec(QwpQueryClient client, String sql) {
        final byte[] status = {QwpConstants.STATUS_OK};
        final short[] opType = {-1};
        final String[] errorMessage = {null};
        client.execute(sql, new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                Assert.fail("unexpected result batch for non-SELECT: " + sql);
            }

            @Override
            public void onEnd(long totalRows) {
                Assert.fail("unexpected onEnd for non-SELECT: " + sql);
            }

            @Override
            public void onError(byte errStatus, String message) {
                status[0] = errStatus;
                errorMessage[0] = message;
            }

            @Override
            public void onExecDone(short type, long rowsAffected) {
                opType[0] = type;
            }
        });
        return new QwpExecResult(status[0], opType[0], errorMessage[0]);
    }

    private static HttpResponse sendHttpExec(int port, String sql) throws Exception {
        final String encoded = URLEncoder.encode(sql, StandardCharsets.UTF_8);
        final URI uri = URI.create("http://127.0.0.1:" + port + "/exec?query=" + encoded);
        final HttpURLConnection conn = (HttpURLConnection) uri.toURL().openConnection();
        conn.setRequestMethod("GET");
        conn.setConnectTimeout(10_000);
        conn.setReadTimeout(10_000);
        try {
            final int status = conn.getResponseCode();
            final InputStream stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
            final String body = stream != null ? new String(stream.readAllBytes(), StandardCharsets.UTF_8) : "";
            return new HttpResponse(status, body);
        } finally {
            conn.disconnect();
        }
    }

    @FunctionalInterface
    private interface EngineStep {
        void run(CairoEngine engine) throws SqlException, CairoException;
    }

    @FunctionalInterface
    private interface OperationWrapper {
        Operation wrap(Operation delegate);
    }

    private static final class HookedCairoEngine extends CairoEngine {
        private final OperationWrapper operationWrapper;
        private final AtomicBoolean readOnly;

        private HookedCairoEngine(
                CairoConfiguration configuration,
                AtomicBoolean readOnly,
                OperationWrapper operationWrapper
        ) {
            super(configuration);
            this.readOnly = readOnly;
            this.operationWrapper = operationWrapper;
        }

        @Override
        public SqlCompilerFactory getSqlCompilerFactory() {
            return eng -> new SqlCompilerImpl(eng) {
                @Override
                public CompiledQuery compile(@NotNull CharSequence sqlText, @NotNull SqlExecutionContext executionContext) throws SqlException {
                    final CompiledQuery cq = super.compile(sqlText, executionContext);
                    if (cq.getType() == CompiledQuery.DROP && cq.getOperation() != null) {
                        compiledQuery.ofDrop(operationWrapper.wrap(cq.getOperation()));
                    }
                    return cq;
                }
            };
        }

        @Override
        public boolean isReadOnlyMode() {
            return readOnly.get();
        }
    }

    private record HttpResponse(int status, String body) {
    }

    private record QwpExecResult(byte status, short opType, String errorMessage) {
    }

    private static final class RecordingOperation implements Operation {
        private final AtomicInteger closeCalls;
        private final Operation delegate;
        private final EngineStep onBeforeExecute;
        private final EngineStep onExecute;
        private final Runnable onRollbackBeforeExecute;

        private RecordingOperation(
                Operation delegate,
                EngineStep onBeforeExecute,
                EngineStep onExecute,
                Runnable onRollbackBeforeExecute,
                AtomicInteger closeCalls
        ) {
            this.delegate = delegate;
            this.onBeforeExecute = onBeforeExecute;
            this.onExecute = onExecute;
            this.onRollbackBeforeExecute = onRollbackBeforeExecute;
            this.closeCalls = closeCalls;
        }

        @Override
        public void beforeExecute(SqlExecutionContext sqlExecutionContext) throws SqlException, CairoException {
            onBeforeExecute.run(sqlExecutionContext.getCairoEngine());
        }

        @Override
        public void close() {
            closeCalls.incrementAndGet();
            delegate.close();
        }

        @Override
        public OperationFuture execute(
                SqlExecutionContext sqlExecutionContext,
                @Nullable SCSequence eventSubSeq
        ) throws SqlException, CairoException {
            onExecute.run(sqlExecutionContext.getCairoEngine());
            return delegate.execute(sqlExecutionContext, eventSubSeq);
        }

        @Override
        public int getOperationCode() {
            return delegate.getOperationCode();
        }

        @Override
        public OperationFuture getOperationFuture() {
            return delegate.getOperationFuture();
        }

        @Override
        public void rollbackBeforeExecute() {
            onRollbackBeforeExecute.run();
        }
    }

    private static final class RetryOnceDefinitionExtension implements TableDefinitionExtension {
        private final AtomicReference<String> abandonedDir = new AtomicReference<>();
        private final AtomicInteger calls = new AtomicInteger();
        private final ReadOnlyObjList<String> empty = new ObjList<>();

        @Override
        public void convertDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                @Nullable TableStructure structure,
                int commitMode
        ) {
        }

        @Override
        public ReadOnlyObjList<String> getDefinitionFileNames() {
            return empty;
        }

        @Override
        public ReadOnlyObjList<String> getTablesColumnNames() {
            return empty;
        }

        @Override
        public Reader newReader() {
            return Reader.NONE;
        }

        @Override
        public void writeDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                TableStructure structure,
                int commitMode
        ) {
            if (calls.incrementAndGet() == 1) {
                abandonedDir.set(tableToken.getDirName());
                throw Operation.RetryBeforeExecuteException.INSTANCE;
            }
        }
    }

    private static final class VolumeRetryCairoEngine extends CairoEngine {
        private final AtomicBoolean readOnly;

        private VolumeRetryCairoEngine(CairoConfiguration configuration, AtomicBoolean readOnly) {
            super(configuration);
            this.readOnly = readOnly;
        }

        @Override
        public boolean isReadOnlyMode() {
            return readOnly != null && readOnly.get();
        }

        @Override
        protected TableDefinitionExtension newTableDefinitionExtension(CairoConfiguration configuration) {
            return new RetryOnceDefinitionExtension();
        }
    }

    private static final class VolumeTestConfiguration extends DefaultTestCairoConfiguration {
        private final FilesFacade ff;

        private VolumeTestConfiguration(CharSequence dbRoot, FilesFacade ff) {
            super(dbRoot);
            this.ff = ff;
        }

        @Override
        public @NotNull FilesFacade getFilesFacade() {
            return ff != null ? ff : super.getFilesFacade();
        }
    }
}
