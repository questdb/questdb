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

package io.questdb.test.cutlass.pgwire;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.OperationCodes;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cutlass.pgwire.PGPipelineEntry;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.ops.GenericDropOperation;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.mp.SCSequence;
import io.questdb.std.ObjectStackPool;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;

/**
 * Verifies the pg-wire CTAS/CREATE/DROP demote write-fence (executeDdlFenced). These statements
 * execute outside the pendingWriters funnel that PGPipelineEntry.commit() fences, so the
 * pre-execution ReadOnlyStatementGate check is their only read-only guard -- and that check is
 * check-then-act: the operation can begin while the node is PRIMARY and externalize its effect (a
 * fresh table, a CTAS data commit, a drop) on a node that flips to REPLICA, acknowledging a change no
 * uploader replicates.
 * <p>
 * RED state (before the fix): the CTAS/CREATE/DROP arms called operation.execute() with no lock and no
 * re-check, so a flip after the pre-compile gate executed the operation anyway. The tests assert
 * operation.execute() is NOT called when the engine is read-only and an authorization error is thrown
 * -- both fail before the fix.
 * <p>
 * GREEN state (after the fix): executeDdlFenced re-checks the read-only state under the role-switch
 * lock before executing, refusing with the standard authorization error.
 * <p>
 * Both fence checks consult the shared ReadOnlyStatementGate predicate, NOT a blanket
 * isReadOnlyMode() refusal: the gate carries the one DDL exemption a read-only replica must keep --
 * the admin's DROP of the HTTP parquet exporter's leftover temp table. A blanket refusal regressed
 * exactly that flow (ReplicationAclTest.testReplicaParquetExportFails, CI build 241196), so the tests
 * here set the entry's real sqlType the production CTAS/CREATE/DROP arms would carry, and the
 * exemption case asserts the exempted DROP executes on a read-only node.
 * <p>
 * The private executeDdlFenced(...) is reached via reflection (the same technique
 * TableUpdateDetailsCommitAtomicityTest uses for releaseWriter): the production callers wire it into
 * the CTAS/CREATE/DROP arms of msgExecute, which would otherwise require a full pg-wire pipeline to
 * drive.
 */
public class PGDdlDemoteFenceTest extends AbstractCairoTest {

    /**
     * Prepared {@code CREATE OR REPLACE VIEW} initially compiled as {@link CompiledQuery#ALTER_VIEW}
     * (when the view already existed) must route through {@code executeCreateViewFenced} in
     * {@code msgExecute()}: if the view was dropped before re-execution so compilation now yields
     * {@link CompiledQuery#CREATE_VIEW}, {@code beforeExecute()} must run outside
     * {@code roleSwitchReadLock} and {@link Operation.RetryBeforeExecuteException} must retry
     * cleanly rather than failing or blocking inside {@code executeFenced()}.
     */
    @Test
    public void testAlterViewMsgExecuteRecompiledToCreateViewRunsBeforeExecuteOutsideFenceAndRetries() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicInteger compileCount = new AtomicInteger(0);
            final AtomicInteger beforeExecuteCount = new AtomicInteger(0);
            final AtomicBoolean beforeExecuteSawWriteLockFree = new AtomicBoolean(true);
            final AtomicInteger executeCount = new AtomicInteger(0);
            final String dir = temp.newFolder().getAbsolutePath();
            final CairoConfiguration cfg = new DefaultCairoConfiguration(dir);
            try (CairoEngine primaryEngine = new CairoEngine(cfg, false) {
                @Override
                public io.questdb.griffin.SqlCompiler getSqlCompiler() {
                    final io.questdb.griffin.engine.ops.CreateViewOperation createViewOp =
                            (io.questdb.griffin.engine.ops.CreateViewOperation) java.lang.reflect.Proxy.newProxyInstance(
                                    PGDdlDemoteFenceTest.class.getClassLoader(),
                                    new Class<?>[]{io.questdb.griffin.engine.ops.CreateViewOperation.class},
                                    (proxy, method, args) -> switch (method.getName()) {
                                        case "beforeExecute" -> {
                                            beforeExecuteCount.incrementAndGet();
                                            final Lock writeLock = getRoleSwitchWriteLock();
                                            if (writeLock.tryLock()) {
                                                writeLock.unlock();
                                            } else {
                                                beforeExecuteSawWriteLockFree.set(false);
                                            }
                                            yield null;
                                        }
                                        case "execute" -> {
                                            if (executeCount.incrementAndGet() == 1) {
                                                throw Operation.RetryBeforeExecuteException.INSTANCE;
                                            }
                                            yield noopFuture();
                                        }
                                        case "getOperationFuture" -> noopFuture();
                                        case "getOperationCode" -> OperationCodes.CREATE_VIEW;
                                        case "close" -> null;
                                        default -> throw new UnsupportedOperationException(method.getName());
                                    }
                            );
                    return new io.questdb.griffin.SqlCompilerImpl(this) {
                        @Override
                        public CompiledQuery compile(CharSequence query, SqlExecutionContext executionContext) {
                            final io.questdb.griffin.CompiledQueryImpl cq = new io.questdb.griffin.CompiledQueryImpl(getEngine(), true);
                            if (compileCount.incrementAndGet() == 1) {
                                // Initial parse sees an existing view -> ALTER_VIEW.
                                cq.ofAlterView();
                            } else {
                                // Re-compilation in msgExecute sees view dropped -> CREATE_VIEW.
                                cq.ofCreateView(createViewOp);
                            }
                            return cq;
                        }
                    };
                }

                @Override
                public boolean isReadOnlyMode() {
                    return false;
                }
            };
                 SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(primaryEngine, 1)
                         .with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(cfg), null);
                 PGPipelineEntry entry = new PGPipelineEntry(primaryEngine)
            ) {
                entry.setNamedStatement(new Utf8String("stmt_alter_view"));
                entry.compileNewSQL("CREATE OR REPLACE VIEW v_probe AS SELECT 1", primaryEngine, ctx, null, false);
                // First msgExecute consumes parse-time execution of ALTER_VIEW; second msgExecute
                // re-executes the prepared statement, recompiles it into CREATE_VIEW, and routes
                // through executeCreateViewFenced.
                executePgEntry(entry, ctx);
                Assert.assertEquals("initial parse-executed ALTER_VIEW must not recompile yet", 1, compileCount.get());
                executePgEntry(entry, ctx);
                Assert.assertEquals("msgExecute must succeed without error", 0, entry.getErrorMessageSink().length());
                Assert.assertEquals("msgExecute must recompile ALTER_VIEW freshly", 2, compileCount.get());
                Assert.assertTrue("beforeExecute must run outside roleSwitchReadLock", beforeExecuteSawWriteLockFree.get());
                Assert.assertEquals("RetryBeforeExecuteException must retry beforeExecute once", 2, beforeExecuteCount.get());
                Assert.assertEquals("RetryBeforeExecuteException must retry execute once", 2, executeCount.get());
            }
        });
    }

    /**
     * CREATE/DROP arm (reportAffectedRows=false) on a read-only node: a genuine client DROP (NOT the
     * exempted export-temp-table drop) must refuse with the standard authorization error and never
     * call operation.execute(). Drives a real GenericDropOperation targeting an ordinary table name so
     * the gate predicate's exemption check runs and correctly does NOT exempt it.
     */
    @Test
    public void testCreateDropRefusedOnReadOnlyReplica() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger executeCalled = new AtomicInteger(0);
            try (CairoEngine readOnlyEngine = buildReadOnlyEngine()) {
                PGPipelineEntry entry = new PGPipelineEntry(readOnlyEngine);
                setOperation(entry, recordingDropOperation("ordinary_client_table", executeCalled));
                setSqlType(entry, CompiledQuery.DROP);
                SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(readOnlyEngine);
                try {
                    callExecuteDdlFenced(entry, ctx, false);
                    Assert.fail("executeDdlFenced must throw CairoException.authorization on a read-only node");
                } catch (CairoException e) {
                    assertReadOnlyRefusal(e);
                }
                Assert.assertEquals("operation.execute() must not be called on a read-only node", 0, executeCalled.get());
            }
        });
    }

    /**
     * CREATE VIEW routes through executeCreateViewFenced (Operation.executeFenced on a freshly
     * compiled operation): beforeExecute() runs outside roleSwitchReadLock, and
     * RetryBeforeExecuteException retries cleanly with force=true.
     */
    @Test
    public void testCreateViewExecuteDdlFencedRunsBeforeExecuteOutsideFenceAndRetries() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicInteger beforeExecuteCount = new AtomicInteger(0);
            final AtomicBoolean beforeExecuteSawWriteLockFree = new AtomicBoolean(true);
            final AtomicInteger executeCount = new AtomicInteger(0);
            final AtomicInteger closeCount = new AtomicInteger(0);
            final String dir = temp.newFolder().getAbsolutePath();
            final CairoConfiguration cfg = new DefaultCairoConfiguration(dir);
            try (CairoEngine primaryEngine = new CairoEngine(cfg, false) {
                @Override
                public io.questdb.griffin.SqlCompiler getSqlCompiler() {
                    final io.questdb.griffin.engine.ops.CreateViewOperation createViewOp =
                            (io.questdb.griffin.engine.ops.CreateViewOperation) java.lang.reflect.Proxy.newProxyInstance(
                                    PGDdlDemoteFenceTest.class.getClassLoader(),
                                    new Class<?>[]{io.questdb.griffin.engine.ops.CreateViewOperation.class},
                                    (proxy, method, args) -> switch (method.getName()) {
                                        case "beforeExecute" -> {
                                            beforeExecuteCount.incrementAndGet();
                                            final Lock writeLock = getRoleSwitchWriteLock();
                                            if (writeLock.tryLock()) {
                                                writeLock.unlock();
                                            } else {
                                                beforeExecuteSawWriteLockFree.set(false);
                                            }
                                            yield null;
                                        }
                                        case "execute" -> {
                                            if (executeCount.incrementAndGet() == 1) {
                                                throw Operation.RetryBeforeExecuteException.INSTANCE;
                                            }
                                            yield noopFuture();
                                        }
                                        case "getOperationFuture" -> noopFuture();
                                        case "getOperationCode" -> OperationCodes.CREATE_VIEW;
                                        case "close" -> {
                                            closeCount.incrementAndGet();
                                            yield null;
                                        }
                                        default -> throw new UnsupportedOperationException(method.getName());
                                    }
                            );
                    return new io.questdb.griffin.SqlCompilerImpl(this) {
                        @Override
                        public CompiledQuery compile(CharSequence query, SqlExecutionContext executionContext) {
                            final io.questdb.griffin.CompiledQueryImpl cq = new io.questdb.griffin.CompiledQueryImpl(getEngine(), true);
                            cq.ofCreateView(createViewOp);
                            return cq;
                        }
                    };
                }

                @Override
                public boolean isReadOnlyMode() {
                    return false;
                }
            };
                 SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(primaryEngine, 1)
                         .with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(cfg), null);
                 PGPipelineEntry entry = new PGPipelineEntry(primaryEngine)
            ) {
                entry.compileNewSQL("CREATE VIEW v_probe AS SELECT 1", primaryEngine, ctx, null, false);
                Assert.assertEquals("compileNewSQL must free the initial CREATE_VIEW operation", 1, closeCount.get());
                executePgEntry(entry, ctx);
                Assert.assertEquals("msgExecute must succeed without error", 0, entry.getErrorMessageSink().length());
                Assert.assertTrue("beforeExecute must run outside roleSwitchReadLock", beforeExecuteSawWriteLockFree.get());
                Assert.assertEquals("RetryBeforeExecuteException must retry beforeExecute once", 2, beforeExecuteCount.get());
                Assert.assertEquals("RetryBeforeExecuteException must retry execute once", 2, executeCount.get());
                Assert.assertEquals("executeCreateViewFenced must close the freshly compiled operation", 2, closeCount.get());
            }
        });
    }

    /**
     * Re-executing a prepared CREATE OR REPLACE VIEW via PGPipelineEntry must replace the
     * existing view rather than failing with "view already exists", and re-executing a prepared
     * CREATE VIEW after the base table drops its designated timestamp must not corrupt _meta.
     */
    @Test
    public void testCreateViewPreparedReExecutionSupportsReplaceAndSchemaChange() throws Exception {
        assertMemoryLeak(() -> {
            final ObjectStackPool<PGPipelineEntry> entryPool = new ObjectStackPool<>(() -> new PGPipelineEntry(engine), 4);
            try (
                    SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)
                            .with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(configuration), null);
                    PGPipelineEntry replaceEntry = new PGPipelineEntry(engine);
                    PGPipelineEntry viewEntry = new PGPipelineEntry(engine)
            ) {
                engine.execute("CREATE TABLE base_t (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);

                replaceEntry.setNamedStatement(new Utf8String("stmt_rep"));
                replaceEntry.compileNewSQL("CREATE OR REPLACE VIEW v_rep AS SELECT a FROM base_t", engine, ctx, null, false);
                executePgEntry(replaceEntry, ctx);
                Assert.assertEquals(0, replaceEntry.getErrorMessageSink().length());

                // Second execution via portal copy must replace the view cleanly (recompiled as ALTER_VIEW).
                replaceEntry.setStateExec(true);
                try (PGPipelineEntry portal = replaceEntry.copyIfExecuted(entryPool)) {
                    executePgEntry(portal, ctx);
                    Assert.assertEquals(0, portal.getErrorMessageSink().length());
                }
                Assert.assertNotNull(engine.getTableTokenIfExists("v_rep"));

                viewEntry.setNamedStatement(new Utf8String("stmt_schema"));
                viewEntry.compileNewSQL("CREATE VIEW v_schema AS SELECT * FROM base_t", engine, ctx, null, false);
                executePgEntry(viewEntry, ctx);
                Assert.assertEquals(0, viewEntry.getErrorMessageSink().length());

                engine.execute("DROP VIEW v_schema", ctx);
                engine.execute("DROP TABLE base_t", ctx);
                engine.execute("CREATE TABLE base_t (a INT)", ctx);

                // Re-executing via portal copy must compile a fresh CreateViewOperation with timestampIndex = -1.
                viewEntry.setStateExec(true);
                try (PGPipelineEntry portal = viewEntry.copyIfExecuted(entryPool)) {
                    executePgEntry(portal, ctx);
                    Assert.assertEquals(0, portal.getErrorMessageSink().length());
                }
                final io.questdb.cairo.TableToken viewTok = engine.verifyTableName("v_schema");
                try (io.questdb.cairo.sql.TableMetadata meta = engine.getTableMetadata(viewTok)) {
                    Assert.assertEquals(1, meta.getColumnCount());
                    Assert.assertEquals(-1, meta.getTimestampIndex());
                }
            }
        });
    }

    /**
     * CTAS arm (reportAffectedRows=true): the in-lock re-check catches a flip that lands after the
     * early-out passes but before the execute. operation.execute() must not be called.
     */
    @Test
    public void testCtasInLockReCheckCatchesFlip() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger executeCalled = new AtomicInteger(0);
            AtomicInteger readOnlyCallCount = new AtomicInteger(0);
            try (CairoEngine flipEngine = buildFlipAfterFirstCallEngine(readOnlyCallCount)) {
                PGPipelineEntry entry = new PGPipelineEntry(flipEngine);
                setOperation(entry, fakeOperation(executeCalled));
                setSqlType(entry, CompiledQuery.CREATE_TABLE_AS_SELECT);
                SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(flipEngine);
                try {
                    callExecuteDdlFenced(entry, ctx, true);
                    Assert.fail("executeDdlFenced must throw authorization when the in-lock re-check sees read-only");
                } catch (CairoException e) {
                    assertReadOnlyRefusal(e);
                }
                Assert.assertEquals("operation.execute() must not be called on the flipped node", 0, executeCalled.get());
                Assert.assertTrue(
                        "isReadOnlyMode() must be called at least twice to reach the in-lock re-check",
                        readOnlyCallCount.get() >= 2
                );
            }
        });
    }

    /**
     * CTAS on a PRIMARY node must execute exactly once -- the fence must not refuse a legitimate DDL.
     */
    @Test
    public void testCtasOnPrimaryExecutes() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger executeCalled = new AtomicInteger(0);
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                PGPipelineEntry entry = new PGPipelineEntry(primaryEngine);
                setOperation(entry, fakeOperation(executeCalled));
                setSqlType(entry, CompiledQuery.CREATE_TABLE_AS_SELECT);
                SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(primaryEngine);
                callExecuteDdlFenced(entry, ctx, true);
                Assert.assertEquals("operation.execute() must be called once on a primary node", 1, executeCalled.get());
            }
        });
    }

    @Test
    public void testCtasReleasesFenceBeforeAwait() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicBoolean isWriteLockAvailable = new AtomicBoolean();
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                final PGPipelineEntry entry = new PGPipelineEntry(primaryEngine);
                setOperation(entry, operationReturning(futureProbingWriteLock(writeLock, isWriteLockAvailable)));
                setSqlType(entry, CompiledQuery.CREATE_TABLE_AS_SELECT);
                callExecuteDdlFenced(entry, TestUtils.createSqlExecutionCtx(primaryEngine), true);
                Assert.assertTrue(
                        "executeDdlFenced must release the read fence before waiting",
                        isWriteLockAvailable.get()
                );
            }
        });
    }

    /**
     * Default-arm leg on a PRIMARY node: a refused-set default-arm type executes exactly once -- the
     * fence must not refuse a legitimate statement.
     */
    @Test
    public void testDefaultArmOnPrimaryExecutes() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger executeCalled = new AtomicInteger(0);
            try (CairoEngine primaryEngine = buildPrimaryCountingEngine(executeCalled)) {
                PGPipelineEntry entry = new PGPipelineEntry(primaryEngine);
                setSqlType(entry, CompiledQuery.REFRESH_MAT_VIEW);
                SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(primaryEngine);
                callExecuteFenced(entry, ctx);
                Assert.assertEquals("engine.execute() must be called once on a primary node", 1, executeCalled.get());
            }
        });
    }

    /**
     * Default-arm leg: a refused-set statement that carries no compiled Operation and re-executes via
     * engine.execute(sqlText) -- REFRESH_MAT_VIEW, chosen because it has no eager EntCairoEngine
     * acquire-gate backstop, so the fence is its only protection. On a flipped (read-only) node
     * executeFenced must refuse with the standard authorization error and never reach engine.execute.
     */
    @Test
    public void testDefaultArmRefusedOnReadOnlyReplica() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger executeCalled = new AtomicInteger(0);
            try (CairoEngine readOnlyEngine = buildReadOnlyCountingEngine(executeCalled)) {
                PGPipelineEntry entry = new PGPipelineEntry(readOnlyEngine);
                setSqlType(entry, CompiledQuery.REFRESH_MAT_VIEW);
                SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(readOnlyEngine);
                try {
                    callExecuteFenced(entry, ctx);
                    Assert.fail("executeFenced must throw authorization for a refused default-arm type on a read-only node");
                } catch (CairoException e) {
                    assertReadOnlyRefusal(e);
                }
                Assert.assertEquals("engine.execute() must not be called on a read-only node", 0, executeCalled.get());
            }
        });
    }

    /**
     * The export-temp-table DROP exemption must survive the fence: the admin's DROP of the HTTP
     * parquet exporter's leftover temp table is the ONE DROP a read-only replica permits (the
     * pre-execution gate lets it through via ReadOnlyStatementGate), so the fence must let it execute
     * rather than re-refusing it with a blanket read-only check.
     * <p>
     * RED state (the regression this pins, CI build 241196): executeDdlFenced refused with a blanket
     * isReadOnlyMode() check, so the exempted DROP the pre-gate had just allowed died with "replica
     * access is read-only" -- ReplicationAclTest.testReplicaParquetExportFails on all 10 jobs.
     * GREEN state: both fence checks consult ReadOnlyStatementGate.isRefusedOnReadOnly, which exempts
     * this DROP; operation.execute() runs exactly once on the read-only node.
     */
    @Test
    public void testExportTempTableDropExecutesOnReadOnlyReplica() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger executeCalled = new AtomicInteger(0);
            try (CairoEngine readOnlyEngine = buildReadOnlyEngine()) {
                String exportTempName = readOnlyEngine.getConfiguration().getParquetExportTableNamePrefix() + "1234";
                PGPipelineEntry entry = new PGPipelineEntry(readOnlyEngine);
                setOperation(entry, recordingDropOperation(exportTempName, executeCalled));
                setSqlType(entry, CompiledQuery.DROP);
                SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(readOnlyEngine);
                callExecuteDdlFenced(entry, ctx, false);
                Assert.assertEquals(
                        "the exempted export-temp-table DROP must execute on a read-only node",
                        1, executeCalled.get()
                );
            }
        });
    }

    // --- helpers ---

    private static void assertReadOnlyRefusal(CairoException e) {
        Assert.assertTrue("exception must be an authorization error", e.isAuthorizationError());
        Assert.assertTrue(
                "message must be 'replica access is read-only'",
                e.getMessage().contains("replica access is read-only")
        );
    }

    private static void callExecuteDdlFenced(
            PGPipelineEntry entry, SqlExecutionContext ctx, boolean reportAffectedRows
    ) throws Exception {
        Method m = PGPipelineEntry.class.getDeclaredMethod(
                "executeDdlFenced", SqlExecutionContext.class, io.questdb.mp.SCSequence.class, boolean.class
        );
        m.setAccessible(true);
        try {
            m.invoke(entry, ctx, null, reportAffectedRows);
        } catch (java.lang.reflect.InvocationTargetException ite) {
            Throwable cause = ite.getCause();
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw ite;
        }
    }

    private static void callExecuteFenced(PGPipelineEntry entry, SqlExecutionContext ctx) throws Exception {
        Method m = PGPipelineEntry.class.getDeclaredMethod("executeFenced", SqlExecutionContext.class);
        m.setAccessible(true);
        try {
            m.invoke(entry, ctx);
        } catch (java.lang.reflect.InvocationTargetException ite) {
            Throwable cause = ite.getCause();
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw ite;
        }
    }

    /**
     * An Operation proxy that records execute() calls and returns a no-op OperationFuture. On a
     * read-only/flipped node the fence must refuse before this is ever reached.
     */
    private static Operation fakeOperation(AtomicInteger executeCalled) {
        OperationFuture fut = noopFuture();
        return (Operation) Proxy.newProxyInstance(
                Operation.class.getClassLoader(),
                new Class[]{Operation.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "beforeExecute", "rollbackBeforeExecute" -> null;
                    case "execute" -> {
                        executeCalled.incrementAndGet();
                        yield fut;
                    }
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                }
        );
    }

    private static OperationFuture futureProbingWriteLock(Lock writeLock, AtomicBoolean isWriteLockAvailable) {
        return (OperationFuture) Proxy.newProxyInstance(
                OperationFuture.class.getClassLoader(),
                new Class[]{OperationFuture.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "await" -> {
                        final boolean isLocked = writeLock.tryLock();
                        isWriteLockAvailable.set(isLocked);
                        if (isLocked) {
                            writeLock.unlock();
                        }
                        yield method.getReturnType() == void.class ? null : OperationFuture.QUERY_COMPLETE;
                    }
                    case "getAffectedRowsCount" -> 0L;
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                }
        );
    }

    private static OperationFuture noopFuture() {
        return (OperationFuture) Proxy.newProxyInstance(
                OperationFuture.class.getClassLoader(),
                new Class[]{OperationFuture.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "await" -> null;
                    case "getAffectedRowsCount" -> 0L;
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                }
        );
    }

    private static Operation operationReturning(OperationFuture future) {
        return (Operation) Proxy.newProxyInstance(
                Operation.class.getClassLoader(),
                new Class[]{Operation.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "beforeExecute", "rollbackBeforeExecute" -> null;
                    case "execute" -> future;
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                }
        );
    }

    /**
     * A real GenericDropOperation (a concrete class, so the gate predicate's instanceof + entity-name
     * exemption check runs against it) whose execute() only records the call. The entity name decides
     * the gate verdict: an export-prefixed name is the exempt drop, any other name a genuine client
     * DROP.
     */
    private static Operation recordingDropOperation(String tableName, AtomicInteger executeCalled) {
        return new GenericDropOperation(OperationCodes.DROP_TABLE, null, tableName, 0, false) {
            @Override
            public OperationFuture execute(SqlExecutionContext sqlExecutionContext, @Nullable SCSequence eventSubSeq) {
                executeCalled.incrementAndGet();
                return noopFuture();
            }
        };
    }

    private static void executePgEntry(PGPipelineEntry entry, SqlExecutionContext ctx) throws Exception {
        entry.msgExecute(
                ctx,
                0,
                null,
                null,
                null,
                new CharacterStore(16, 16),
                null,
                null,
                new SCSequence(),
                null
        );
    }

    private static void setOperation(PGPipelineEntry entry, Operation operation) throws Exception {
        Field f = PGPipelineEntry.class.getDeclaredField("operation");
        f.setAccessible(true);
        f.set(entry, operation);
    }

    private static void setSqlType(PGPipelineEntry entry, short sqlType) throws Exception {
        Field f = PGPipelineEntry.class.getDeclaredField("sqlType");
        f.setAccessible(true);
        f.setShort(entry, sqlType);
    }

    private CairoEngine buildFlipAfterFirstCallEngine(AtomicInteger callCount) throws Exception {
        String dir = temp.newFolder().getAbsolutePath();
        CairoConfiguration cfg = new DefaultCairoConfiguration(dir);
        return new CairoEngine(cfg, false) {
            @Override
            public boolean isReadOnlyMode() {
                int n = callCount.incrementAndGet();
                return n >= 2;
            }
        };
    }

    private CairoEngine buildPrimaryCountingEngine(AtomicInteger executeCalled) throws Exception {
        String dir = temp.newFolder().getAbsolutePath();
        CairoConfiguration cfg = new DefaultCairoConfiguration(dir);
        return new CairoEngine(cfg, false) {
            @Override
            public void execute(CharSequence sqlText, SqlExecutionContext sqlExecutionContext, SCSequence eventSubSeq) {
                executeCalled.incrementAndGet();
            }

            @Override
            public boolean isReadOnlyMode() {
                return false;
            }
        };
    }

    private CairoEngine buildPrimaryEngine() throws Exception {
        String dir = temp.newFolder().getAbsolutePath();
        CairoConfiguration cfg = new DefaultCairoConfiguration(dir);
        return new CairoEngine(cfg, false) {
            @Override
            public boolean isReadOnlyMode() {
                return false;
            }
        };
    }

    private CairoEngine buildReadOnlyCountingEngine(AtomicInteger executeCalled) throws Exception {
        String dir = temp.newFolder().getAbsolutePath();
        CairoConfiguration cfg = new DefaultCairoConfiguration(dir);
        return new CairoEngine(cfg, false) {
            @Override
            public void execute(CharSequence sqlText, SqlExecutionContext sqlExecutionContext, SCSequence eventSubSeq) {
                executeCalled.incrementAndGet();
            }

            @Override
            public boolean isReadOnlyMode() {
                return true;
            }
        };
    }

    private CairoEngine buildReadOnlyEngine() throws Exception {
        String dir = temp.newFolder().getAbsolutePath();
        CairoConfiguration cfg = new DefaultCairoConfiguration(dir);
        return new CairoEngine(cfg, false) {
            @Override
            public boolean isReadOnlyMode() {
                return true;
            }
        };
    }
}
