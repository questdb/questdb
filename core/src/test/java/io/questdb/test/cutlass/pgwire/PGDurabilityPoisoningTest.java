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

package io.questdb.test.cutlass.pgwire;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cutlass.pgwire.DefaultPGConfiguration;
import io.questdb.cutlass.pgwire.PGConnectionContext;
import io.questdb.cutlass.pgwire.PGMessageProcessingException;
import io.questdb.cutlass.pgwire.PGPipelineEntry;
import io.questdb.cutlass.pgwire.TypesAndSelect;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Misc;
import io.questdb.std.NoOpAssociativeCache;
import io.questdb.std.ObjObjHashMap;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies that PGWire fails closed on a durability-poisoned engine across
 * {@link PGConnectionContext#getTableWriterAPI}, {@link PGPipelineEntry#commit},
 * parked-writer {@code UPDATE}, and disconnect cleanup.
 */
public class PGDurabilityPoisoningTest extends BasePGTest {

    @Test
    public void testCommitPrecedenceOverReadOnlyAndMidLoopPoison() throws Exception {
        assertMemoryLeak(() -> {
            final String dir = temp.newFolder().getAbsolutePath();
            final CairoConfiguration cfg = new DefaultCairoConfiguration(dir) {
                @Override
                public int getCommitMode() {
                    return CommitMode.SYNC;
                }
            };
            try (CairoEngine readOnlyAndPoisoned = new CairoEngine(cfg, false) {
                @Override
                public boolean isReadOnlyMode() {
                    return true;
                }
            }) {
                final CairoError poisoned = readOnlyAndPoisoned.poisonOnDataSyncFailure(
                        CairoException.dataSyncFailureCarry(5, "fsync").put("injected EIO")
                );
                Assert.assertNotNull(poisoned);
                final AtomicInteger commitCount = new AtomicInteger();
                final AtomicInteger closeCount = new AtomicInteger();
                final TableToken t1 = new TableToken("t1", "t1~1", null, 1, false, false, false);
                final ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = new ObjObjHashMap<>();
                pendingWriters.put(t1, proxyWriter(t1, commitCount, closeCount, null));

                final PGPipelineEntry entry = new PGPipelineEntry(readOnlyAndPoisoned);
                try {
                    entry.commit(pendingWriters);
                    Assert.fail("commit() must fail closed when the engine is durability-poisoned");
                } catch (PGMessageProcessingException e) {
                    TestUtils.assertContains(e.getFlyweightMessage().toString(), "engine is poisoned by a failed durability barrier");
                }
                Assert.assertEquals(0, commitCount.get());
                Assert.assertEquals(1, closeCount.get());
                Assert.assertEquals(0, pendingWriters.size());
            }

            final String dir2 = temp.newFolder().getAbsolutePath();
            final CairoConfiguration cfg2 = new DefaultCairoConfiguration(dir2) {
                @Override
                public int getCommitMode() {
                    return CommitMode.SYNC;
                }
            };
            try (CairoEngine midLoopEngine = new CairoEngine(cfg2, false)) {
                final AtomicInteger commitCount = new AtomicInteger();
                final AtomicInteger closeCount = new AtomicInteger();
                final TableToken t1 = new TableToken("t1", "t1~1", null, 1, false, false, false);
                final TableToken t2 = new TableToken("t2", "t2~2", null, 2, false, false, false);
                final ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = new ObjObjHashMap<>();
                // Poison the engine during the first writer's commit regardless of hash iteration order.
                final Runnable poisonOnFirstCommit = () -> {
                    if (commitCount.get() == 1) {
                        Assert.assertNotNull(midLoopEngine.poisonOnDataSyncFailure(
                                CairoException.dataSyncFailureCarry(5, "fsync").put("mid-commit EIO")
                        ));
                    }
                };
                pendingWriters.put(t1, proxyWriter(t1, commitCount, closeCount, poisonOnFirstCommit));
                pendingWriters.put(t2, proxyWriter(t2, commitCount, closeCount, poisonOnFirstCommit));

                final PGPipelineEntry entry = new PGPipelineEntry(midLoopEngine);
                try {
                    entry.commit(pendingWriters);
                    Assert.fail("commit() must refuse the second writer once the first commit poisons the engine");
                } catch (PGMessageProcessingException e) {
                    TestUtils.assertContains(e.getFlyweightMessage().toString(), "engine is poisoned by a failed durability barrier");
                }
                Assert.assertEquals("the second writer must not commit after poisoning", 1, commitCount.get());
                Assert.assertEquals("both parked writers must close", 2, closeCount.get());
                Assert.assertEquals(0, pendingWriters.size());
            }
        });
    }

    @Test
    public void testDisconnectWithParkedNonWalWriterOnPoisonedEngineDoesNotLeak() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertWithPgServer(CONN_AWARE_SIMPLE, (connection, _, _, _) -> {
            execute("CREATE TABLE t_nonwal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final int baseBusyWriters = engine.getBusyWriterCount();

            connection.setAutoCommit(false);
            try (Statement st = connection.createStatement()) {
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_nonwal VALUES (1, '2026-01-01T00:00:00.000000Z')"));
            }
            Assert.assertEquals(baseBusyWriters + 1, engine.getBusyWriterCount());

            final CairoError poisoned = poisonEngine();
            Assert.assertNotNull(poisoned);
            try {
                // Closing the connection triggers PGConnectionContext.clear() -> clearWriters().
                // Previously, rollbackAndClosePendingWriters() called m.rollback() directly, which threw
                // CairoError and leaked the TableWriter in WriterPool.
                connection.close();
                TestUtils.assertEventually(() -> Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount()));
            } finally {
                engine.resetDurabilityFailure();
            }

            assertQuery("SELECT count() FROM t_nonwal")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testGetTableWriterApiPrecedenceOverVerifyTableNameAndViewChecks() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_wal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE TABLE t_nonwal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            execute("CREATE TABLE t_dropped (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("CREATE VIEW v_dur AS (SELECT a, ts FROM t_wal)");
            drainViewQueue();
            execute("""
                    CREATE LIVE VIEW lv_dur FLUSH EVERY 1s START FROM NOW AS
                    SELECT ts, a, row_number() OVER w AS rn FROM t_wal
                    WINDOW w AS (PARTITION BY a ORDER BY ts ANCHOR DAILY '00:00')
                    """);

            final TableToken walToken = engine.verifyTableName("t_wal");
            final TableToken nonWalToken = engine.verifyTableName("t_nonwal");
            final TableToken droppedToken = engine.verifyTableName("t_dropped");
            final TableToken viewToken = engine.verifyTableName("v_dur");
            final TableToken lvToken = engine.verifyTableName("lv_dur");
            execute("DROP TABLE t_dropped");
            final TableToken lockedToken = engine.lockTableName("t_locked");
            Assert.assertNotNull(lockedToken);

            final DefaultPGConfiguration pgConfig = new DefaultPGConfiguration();
            final SqlExecutionContextImpl execCtx = new SqlExecutionContextImpl(engine, 1);
            final NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(
                    engine,
                    new DefaultSqlExecutionCircuitBreakerConfiguration()
            );
            final NoOpAssociativeCache<TypesAndSelect> tasCache = new NoOpAssociativeCache<>();
            PGConnectionContext pgCtx = null;
            try {
                pgCtx = new PGConnectionContext(engine, pgConfig, execCtx, breaker, tasCache);

                // Positive controls before poisoning: CharSequence overload acquires a real writer
                // and rejects a missing table with CairoException.
                try (TableWriterAPI w = pgCtx.getTableWriterAPI("t_nonwal", "test")) {
                    Assert.assertNotNull(w);
                }
                try {
                    pgCtx.getTableWriterAPI("does_not_exist", "test");
                    Assert.fail("missing table must throw CairoException on a healthy engine");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage().toString(), "table does not exist");
                }

                final CairoError poisoned = poisonEngine();
                Assert.assertNotNull(poisoned);
                try {
                    final PGConnectionContext ctx = pgCtx;
                    assertDurabilityPoisoned(() -> ctx.getTableWriterAPI(walToken, "test"));
                    assertDurabilityPoisoned(() -> ctx.getTableWriterAPI("t_wal", "test"));
                    assertDurabilityPoisoned(() -> ctx.getTableWriterAPI(nonWalToken, "test"));
                    assertDurabilityPoisoned(() -> ctx.getTableWriterAPI("t_nonwal", "test"));
                    // Precedence: durability poisoning beats verifyTableName (missing, dropped, locked)
                    // as well as view and live-view checks.
                    assertDurabilityPoisoned(() -> ctx.getTableWriterAPI("does_not_exist", "test"));
                    assertDurabilityPoisoned(() -> ctx.getTableWriterAPI("t_dropped", "test"));
                    assertDurabilityPoisoned(() -> ctx.getTableWriterAPI("t_locked", "test"));
                    assertDurabilityPoisoned(() -> ctx.getTableWriterAPI(droppedToken, "test"));
                    assertDurabilityPoisoned(() -> ctx.getTableWriterAPI(viewToken, "test"));
                    assertDurabilityPoisoned(() -> ctx.getTableWriterAPI("v_dur", "test"));
                    assertDurabilityPoisoned(() -> ctx.getTableWriterAPI(lvToken, "test"));
                    assertDurabilityPoisoned(() -> ctx.getTableWriterAPI("lv_dur", "test"));
                    Assert.assertEquals(0, engine.getBusyWriterCount());
                    Assert.assertEquals(0, engine.getBusyWalWriterCount());
                } finally {
                    engine.resetDurabilityFailure();
                }
            } finally {
                engine.unlockTableName(lockedToken);
                Misc.free(pgCtx);
                Misc.free(tasCache);
                Misc.free(execCtx);
                Misc.free(breaker);
            }
        });
    }

    @Test
    public void testImplicitCommitAtSyncAndBeforeSelectRefusedWhenPoisoned() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            execute("CREATE TABLE t_sync (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final int baseBusyWriters = engine.getBusyWriterCount();

            // Implicit commit at SYNC on an autocommit INSERT.
            PGPipelineEntry.setSyncCommitObserver(() -> {
                if (!engine.isDurabilityFailed()) {
                    Assert.assertNotNull(poisonEngine());
                }
            });
            try (Statement st = connection.createStatement()) {
                try {
                    st.executeUpdate("INSERT INTO t_sync VALUES (1, '2026-01-01T00:00:00.000000Z')");
                    Assert.fail("autocommit INSERT must fail at implicit SYNC commit once the engine is poisoned");
                } catch (SQLException e) {
                    TestUtils.assertContains(e.getMessage(), "engine is poisoned by a failed durability barrier");
                }
                Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount());
            } finally {
                PGPipelineEntry.setSyncCommitObserver(null);
                engine.resetDurabilityFailure();
            }

            assertQuery("SELECT count() FROM t_sync")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });

        assertWithPgServer(CONN_AWARE_SIMPLE, (connection, _, _, _) -> {
            execute("CREATE TABLE t_pipe (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final int baseBusyWriters = engine.getBusyWriterCount();

            // Implicit commit before a pipelined SELECT in a simple multi-statement message.
            PGPipelineEntry.setSyncCommitObserver(() -> {
                if (!engine.isDurabilityFailed()) {
                    Assert.assertNotNull(poisonEngine());
                }
            });
            try (Statement st = connection.createStatement()) {
                try {
                    st.execute(
                            "INSERT INTO t_pipe VALUES (1, '2026-01-01T00:00:00.000000Z');" +
                                    "SELECT count() FROM t_pipe;"
                    );
                    Assert.fail("pipelined INSERT + SELECT must fail at implicit commit once the engine is poisoned");
                } catch (SQLException e) {
                    TestUtils.assertContains(e.getMessage(), "engine is poisoned by a failed durability barrier");
                }
                Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount());
            } finally {
                PGPipelineEntry.setSyncCommitObserver(null);
                engine.resetDurabilityFailure();
            }

            assertQuery("SELECT count() FROM t_pipe")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testMidTransactionCachedInsertRefusedForNonWalAndWal() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            execute("CREATE TABLE t_nonwal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE t_wal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t_empty (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final int baseBusyWriters = engine.getBusyWriterCount();
            final int baseBusyWalWriters = engine.getBusyWalWriterCount();

            // Positive control before poisoning: an explicit transaction commits both non-WAL and WAL rows.
            connection.setAutoCommit(false);
            try (
                    PreparedStatement insNonWal = connection.prepareStatement("INSERT INTO t_nonwal VALUES (?, ?)");
                    PreparedStatement insWal = connection.prepareStatement("INSERT INTO t_wal VALUES (?, ?)")
            ) {
                insNonWal.setInt(1, 1);
                insNonWal.setString(2, "2026-01-01T00:00:00.000000Z");
                Assert.assertEquals(1, insNonWal.executeUpdate());

                insWal.setInt(1, 1);
                insWal.setString(2, "2026-01-01T00:00:00.000000Z");
                Assert.assertEquals(1, insWal.executeUpdate());
                connection.commit();

                // Park a non-WAL writer in pendingWriters, then poison the engine mid-transaction.
                insNonWal.setInt(1, 2);
                insNonWal.setString(2, "2026-01-02T00:00:00.000000Z");
                Assert.assertEquals(1, insNonWal.executeUpdate());
                Assert.assertEquals(baseBusyWriters + 1, engine.getBusyWriterCount());

                Assert.assertNotNull(poisonEngine());
                try {
                    insNonWal.setInt(1, 3);
                    insNonWal.setString(2, "2026-01-03T00:00:00.000000Z");
                    try {
                        insNonWal.executeUpdate();
                        Assert.fail("subsequent INSERT into a parked non-WAL writer must fail on a poisoned engine");
                    } catch (SQLException e) {
                        TestUtils.assertContains(e.getMessage(), "engine is poisoned by a failed durability barrier");
                    }
                    Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount());
                } finally {
                    engine.resetDurabilityFailure();
                }
                connection.rollback();

                // Park a WAL writer, poison the engine, and issue a 0-row INSERT AS SELECT that never
                // calls WalWriter.newRow(): only PGConnectionContext.getTableWriterAPI catches it.
                insWal.setInt(1, 2);
                insWal.setString(2, "2026-01-02T00:00:00.000000Z");
                Assert.assertEquals(1, insWal.executeUpdate());
                Assert.assertEquals(baseBusyWalWriters + 1, engine.getBusyWalWriterCount());

                Assert.assertNotNull(poisonEngine());
                try (Statement st = connection.createStatement()) {
                    try {
                        st.executeUpdate("INSERT INTO t_wal SELECT * FROM t_empty");
                        Assert.fail("0-row INSERT AS SELECT into a parked WAL writer must fail on a poisoned engine");
                    } catch (SQLException e) {
                        TestUtils.assertContains(e.getMessage(), "engine is poisoned by a failed durability barrier");
                    }
                    Assert.assertEquals(baseBusyWalWriters, engine.getBusyWalWriterCount());
                } finally {
                    engine.resetDurabilityFailure();
                }
                connection.rollback();
            }
            connection.setAutoCommit(true);

            drainWalQueue();
            assertQuery("SELECT a FROM t_nonwal ORDER BY a")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a
                            1
                            """);
            assertQuery("SELECT a FROM t_wal ORDER BY a")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a
                            1
                            """);
        });
    }

    @Test
    public void testMidTransactionDirectCommitRefusedForParkedNonWalAndWal() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            execute("CREATE TABLE t_nonwal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE t_wal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final int baseBusyWriters = engine.getBusyWriterCount();
            final int baseBusyWalWriters = engine.getBusyWalWriterCount();

            connection.setAutoCommit(false);
            try (Statement st = connection.createStatement()) {
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_nonwal VALUES (1, '2026-01-01T00:00:00.000000Z')"));
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_wal VALUES (1, '2026-01-01T00:00:00.000000Z')"));
                Assert.assertEquals(baseBusyWriters + 1, engine.getBusyWriterCount());
                Assert.assertEquals(baseBusyWalWriters + 1, engine.getBusyWalWriterCount());

                Assert.assertNotNull(poisonEngine());
                try {
                    try {
                        connection.commit();
                        Assert.fail("COMMIT with parked writers must fail on a durability-poisoned engine");
                    } catch (SQLException e) {
                        TestUtils.assertContains(e.getMessage(), "engine is poisoned by a failed durability barrier");
                    }
                    Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount());
                    Assert.assertEquals(baseBusyWalWriters, engine.getBusyWalWriterCount());
                } finally {
                    engine.resetDurabilityFailure();
                }
                connection.rollback();
            }
            connection.setAutoCommit(true);

            drainWalQueue();
            assertQuery("SELECT count() FROM t_nonwal")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
            assertQuery("SELECT count() FROM t_wal")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testMidTransactionParkedUpdateRefusedWhenPoisoned() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            execute("CREATE TABLE t_upd (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final int baseBusyWriters = engine.getBusyWriterCount();

            // Positive control before poisoning: UPDATE on a parked non-WAL writer succeeds.
            connection.setAutoCommit(false);
            try (Statement st = connection.createStatement()) {
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_upd VALUES (1, '2026-01-01T00:00:00.000000Z')"));
                Assert.assertEquals(1, st.executeUpdate("UPDATE t_upd SET a = 10 WHERE a = 1"));
                connection.commit();

                // Case 1: engine poisoned before UPDATE reaches msgExecuteUpdate.
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_upd VALUES (2, '2026-01-02T00:00:00.000000Z')"));
                Assert.assertEquals(baseBusyWriters + 1, engine.getBusyWriterCount());
                Assert.assertNotNull(poisonEngine());
                try {
                    try {
                        st.executeUpdate("UPDATE t_upd SET a = 20 WHERE a = 2");
                        Assert.fail("UPDATE on a parked writer must fail on a poisoned engine");
                    } catch (SQLException e) {
                        TestUtils.assertContains(e.getMessage(), "engine is poisoned by a failed durability barrier");
                    }
                    Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount());
                } finally {
                    engine.resetDurabilityFailure();
                }
                connection.rollback();

                // Case 2: engine poisoned mid-lock right before parked UPDATE commits.
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_upd VALUES (3, '2026-01-03T00:00:00.000000Z')"));
                Assert.assertEquals(baseBusyWriters + 1, engine.getBusyWriterCount());
                PGPipelineEntry.setParkedUpdateMintObserver(() -> {
                    if (!engine.isDurabilityFailed()) {
                        Assert.assertNotNull(poisonEngine());
                    }
                });
                try {
                    try {
                        st.executeUpdate("UPDATE t_upd SET a = 30 WHERE a = 3");
                        Assert.fail("UPDATE on a parked writer must fail when poisoned inside the role-switch lock");
                    } catch (SQLException e) {
                        TestUtils.assertContains(e.getMessage(), "engine is poisoned by a failed durability barrier");
                    }
                    Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount());
                } finally {
                    PGPipelineEntry.setParkedUpdateMintObserver(null);
                    engine.resetDurabilityFailure();
                }
                connection.rollback();
            }
            connection.setAutoCommit(true);

            assertQuery("SELECT a FROM t_upd ORDER BY a")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a
                            10
                            """);
        });
    }

    private static void assertDurabilityPoisoned(Runnable action) {
        try {
            action.run();
            Assert.fail("expected CairoError on a durability-poisoned engine");
        } catch (CairoError e) {
            TestUtils.assertContains(e.getFlyweightMessage().toString(), "engine is poisoned by a failed durability barrier");
        }
    }

    private static TableWriterAPI proxyWriter(
            TableToken token,
            AtomicInteger commitCount,
            AtomicInteger closeCount,
            Runnable onCommit
    ) {
        return (TableWriterAPI) Proxy.newProxyInstance(
                TableWriterAPI.class.getClassLoader(),
                new Class[]{TableWriterAPI.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "commit" -> {
                        commitCount.incrementAndGet();
                        if (onCommit != null) {
                            onCommit.run();
                        }
                        yield null;
                    }
                    case "close" -> {
                        closeCount.incrementAndGet();
                        yield null;
                    }
                    case "getTableToken" -> token;
                    case "rollback" -> null;
                    default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                }
        );
    }

    private CairoError poisonEngine() {
        return engine.poisonOnDataSyncFailure(
                CairoException.dataSyncFailureCarry(5, "fsync").put("injected EIO")
        );
    }
}
