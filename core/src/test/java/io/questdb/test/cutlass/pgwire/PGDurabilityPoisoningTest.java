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
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cutlass.pgwire.DefaultPGConfiguration;
import io.questdb.cutlass.pgwire.PGConnectionContext;
import io.questdb.cutlass.pgwire.PGMessageProcessingException;
import io.questdb.cutlass.pgwire.PGPipelineEntry;
import io.questdb.cutlass.pgwire.TypesAndInsert;
import io.questdb.cutlass.pgwire.TypesAndSelect;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.mp.SCSequence;
import io.questdb.std.DirectBinarySequence;
import io.questdb.std.Misc;
import io.questdb.std.NoOpAssociativeCache;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.ObjectPool;
import io.questdb.std.WeakSelfReturningObjectPool;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies that PGWire fails closed on a durability-poisoned engine across
 * {@link PGConnectionContext#getTableWriterAPI}, {@link PGPipelineEntry#commit},
 * parked-writer {@code UPDATE}, implicit {@code SYNC} error reporting, and disconnect cleanup.
 */
public class PGDurabilityPoisoningTest extends BasePGTest {
    private static final Runnable ADAPTIVE_LONG_WINDOW_SETUP = () -> {
        node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "adaptive");
        node1.setProperty(PropertyKey.CAIRO_ADAPTIVE_COMMIT_GROUP_WINDOW, 600_000_000L);
    };
    private static final String DURABILITY_POISONED_MSG = "engine is poisoned by a failed durability barrier";
    private static final Runnable SYNC_MODE_SETUP = () -> node1.setProperty(PropertyKey.CAIRO_COMMIT_MODE, "sync");

    @Test
    public void testAdaptiveAutocommitBatchDoesNotDropConnectionOnPoisonedEngine() throws Exception {
        assertWithPgServer(CONN_AWARE_SIMPLE | CONN_AWARE_EXTENDED_LIMITED, (connection, _, _, _) -> {
            execute("CREATE TABLE t_wal (a LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final int baseBusyWalWriters = engine.getBusyWalWriterCount();
            final long baseUnhandledErrors = engine.getMetrics().healthMetrics().unhandledErrorsCount();

            // INSERT BATCH 2 with 3 rows commits rows 1-2 under ADAPTIVE (leaving pendingDurableSeqTxn >= 0
            // on the parked undistressed WalWriterTenant) and leaves row 3 uncommitted for the SYNC commit.
            PGPipelineEntry.setSyncCommitObserver(() -> {
                if (!engine.isDurabilityFailed()) {
                    Assert.assertNotNull(poisonEngine());
                }
            });
            try (Statement st = connection.createStatement()) {
                try {
                    st.executeUpdate(
                            "INSERT BATCH 2 INTO t_wal " +
                                    "SELECT x, '2026-01-01T00:00:00.000000Z'::TIMESTAMP FROM long_sequence(3)"
                    );
                    Assert.fail("autocommit INSERT BATCH must fail at SYNC once the engine is poisoned");
                } catch (SQLException e) {
                    TestUtils.assertContains(e.getMessage(), DURABILITY_POISONED_MSG);
                }
                Assert.assertFalse("PGWire must keep the connection open after reporting ErrorResponse", connection.isClosed());
                Assert.assertEquals(baseBusyWalWriters, engine.getBusyWalWriterCount());
                Assert.assertEquals(baseUnhandledErrors, engine.getMetrics().healthMetrics().unhandledErrorsCount());

                // Verify the connection still answers read queries cleanly.
                try (ResultSet rs = st.executeQuery("SELECT 1")) {
                    Assert.assertTrue(rs.next());
                    Assert.assertEquals(1, rs.getInt(1));
                }
            } finally {
                PGPipelineEntry.setSyncCommitObserver(null);
                engine.resetDurabilityFailure();
            }

            // Rows 1-2 committed in batch 1; row 3 rolled back when SYNC failed closed.
            drainWalQueue();
            assertRowCount("t_wal", 2);
        }, ADAPTIVE_LONG_WINDOW_SETUP);
    }

    @Test
    public void testAdaptiveDisconnectWithParkedWalAndSiblingDoesNotLeak() throws Exception {
        assertWithPgServer(CONN_AWARE_SIMPLE, (connection, _, _, _) -> {
            execute("CREATE TABLE t_wal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t_other_1 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE t_other_2 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final int baseBusyWriters = engine.getBusyWriterCount();
            final int baseBusyWalWriters = engine.getBusyWalWriterCount();
            final long baseUnhandledErrors = engine.getMetrics().healthMetrics().unhandledErrorsCount();

            connection.setAutoCommit(false);
            try (Statement st = connection.createStatement()) {
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_wal VALUES (1, '2026-01-01T00:00:00.000000Z')"));
                // Parked UPDATE commits t_wal's insert and sequences the UPDATE under ADAPTIVE,
                // leaving pendingDurableSeqTxn >= 0 on the still-parked, undistressed WalWriterTenant.
                Assert.assertEquals(2, st.executeUpdate("UPDATE t_wal SET a = 2 WHERE a = 999"));
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_other_1 VALUES (1, '2026-01-01T00:00:00.000000Z')"));
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_other_2 VALUES (1, '2026-01-01T00:00:00.000000Z')"));
            }
            Assert.assertEquals(baseBusyWriters + 2, engine.getBusyWriterCount());
            Assert.assertEquals(baseBusyWalWriters + 1, engine.getBusyWalWriterCount());

            Assert.assertNotNull(poisonEngine());
            try {
                connection.close();
                TestUtils.assertEventually(() -> {
                    Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount());
                    Assert.assertEquals(baseBusyWalWriters, engine.getBusyWalWriterCount());
                });
                Assert.assertEquals(baseUnhandledErrors, engine.getMetrics().healthMetrics().unhandledErrorsCount());
            } finally {
                engine.resetDurabilityFailure();
            }

            assertRowCount("t_other_1", 0);
            assertRowCount("t_other_2", 0);
        }, ADAPTIVE_LONG_WINDOW_SETUP);
    }

    @Test
    public void testAdaptiveMultiWriterCommitAndUpdateDoNotLeakSiblingOnPoisonedEngine() throws Exception {
        assertWithPgServer(CONN_AWARE_SIMPLE, (connection, _, _, _) -> {
            execute("CREATE TABLE t_wal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t_other_1 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE t_other_2 (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final int baseBusyWriters = engine.getBusyWriterCount();
            final int baseBusyWalWriters = engine.getBusyWalWriterCount();
            final long baseUnhandledErrors = engine.getMetrics().healthMetrics().unhandledErrorsCount();

            connection.setAutoCommit(false);
            try (Statement st = connection.createStatement()) {
                // Case 1: explicit COMMIT on poisoned ADAPTIVE engine with parked WalWriter (pendingDurableSeqTxn >= 0)
                // and two sibling non-WAL writers. Neither sibling may leak regardless of hash map iteration order.
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_wal VALUES (1, '2026-01-01T00:00:00.000000Z')"));
                Assert.assertEquals(2, st.executeUpdate("UPDATE t_wal SET a = 2 WHERE a = 999"));
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_other_1 VALUES (1, '2026-01-01T00:00:00.000000Z')"));
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_other_2 VALUES (1, '2026-01-01T00:00:00.000000Z')"));
                Assert.assertEquals(baseBusyWriters + 2, engine.getBusyWriterCount());
                Assert.assertEquals(baseBusyWalWriters + 1, engine.getBusyWalWriterCount());

                Assert.assertNotNull(poisonEngine());
                try {
                    try {
                        connection.commit();
                        Assert.fail("COMMIT must fail closed on a poisoned ADAPTIVE engine");
                    } catch (SQLException e) {
                        TestUtils.assertContains(e.getMessage(), DURABILITY_POISONED_MSG);
                    }
                    Assert.assertFalse(connection.isClosed());
                    Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount());
                    Assert.assertEquals(baseBusyWalWriters, engine.getBusyWalWriterCount());
                    Assert.assertEquals(baseUnhandledErrors, engine.getMetrics().healthMetrics().unhandledErrorsCount());
                } finally {
                    engine.resetDurabilityFailure();
                }
                connection.rollback();

                // Case 2: parked UPDATE on t_wal on poisoned ADAPTIVE engine with sibling non-WAL writers.
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_wal VALUES (3, '2026-01-02T00:00:00.000000Z')"));
                Assert.assertEquals(4, st.executeUpdate("UPDATE t_wal SET a = 4 WHERE a = 999"));
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_other_1 VALUES (2, '2026-01-02T00:00:00.000000Z')"));
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_other_2 VALUES (2, '2026-01-02T00:00:00.000000Z')"));

                Assert.assertNotNull(poisonEngine());
                try {
                    try {
                        st.executeUpdate("UPDATE t_wal SET a = 5 WHERE a = 3");
                        Assert.fail("parked UPDATE must fail closed on a poisoned ADAPTIVE engine");
                    } catch (SQLException e) {
                        TestUtils.assertContains(e.getMessage(), DURABILITY_POISONED_MSG);
                    }
                    Assert.assertFalse(connection.isClosed());
                    Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount());
                    Assert.assertEquals(baseBusyWalWriters, engine.getBusyWalWriterCount());
                    Assert.assertEquals(baseUnhandledErrors, engine.getMetrics().healthMetrics().unhandledErrorsCount());
                } finally {
                    engine.resetDurabilityFailure();
                }
                connection.rollback();
            }
            connection.setAutoCommit(true);

            assertRowCount("t_other_1", 0);
            assertRowCount("t_other_2", 0);
        }, ADAPTIVE_LONG_WINDOW_SETUP);
    }

    @Test
    public void testAutocommitBatchWithDistinctTrailingErrorSurfacesCommitFailure() throws Exception {
        assertWithPgServer(CONN_AWARE_SIMPLE, (connection, _, _, _) -> {
            execute("CREATE TABLE t_distinct (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final int baseBusyWriters = engine.getBusyWriterCount();

            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (factoryType == PoolListener.SRC_WRITER
                        && (event == PoolListener.EV_GET || event == PoolListener.EV_CREATE)
                        && tableToken != null
                        && "t_distinct".equals(tableToken.getTableName())
                        && !engine.isDurabilityFailed()) {
                    Assert.assertNotNull(poisonEngine());
                }
            });
            try (Statement st = connection.createStatement()) {
                // Distinct trailing error: commitKaput() must preserve the original error and append "; <commitMsg>".
                try {
                    st.execute(
                            "INSERT INTO t_distinct VALUES (1, '2026-01-01T00:00:00.000000Z');" +
                                    "SELECT * FROM does_not_exist;"
                    );
                    Assert.fail("autocommit batch with trailing error and poisoned commit must fail");
                } catch (SQLException e) {
                    final String msg = e.getMessage();
                    TestUtils.assertContains(msg, "table does not exist");
                    TestUtils.assertContains(msg, "; " + DURABILITY_POISONED_MSG);
                }
                Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount());
                engine.resetDurabilityFailure();

                // Colliding trailing error text: a quoted table name echoing the full commit error string
                // must NOT fool duplicate detection into suppressing the commit failure.
                final String collidingName = DURABILITY_POISONED_MSG + " [operation=fsync, errno=5, message=injected EIO]";
                try {
                    st.execute(
                            "INSERT INTO t_distinct VALUES (2, '2026-01-02T00:00:00.000000Z');" +
                                    "SELECT * FROM \"" + collidingName + "\";"
                    );
                    Assert.fail("autocommit batch with colliding trailing error text must still surface commit failure");
                } catch (SQLException e) {
                    final String msg = e.getMessage();
                    TestUtils.assertContains(msg, "table does not exist");
                    TestUtils.assertContains(msg, "; " + collidingName);
                }
                Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount());
            } finally {
                engine.setPoolListener(null);
                engine.resetDurabilityFailure();
            }

            assertRowCount("t_distinct", 0);
        }, SYNC_MODE_SETUP);
    }

    @Test
    public void testAutocommitSameTableBatchPoisonedMidBatchReportsSingleError() throws Exception {
        assertWithPgServer(CONN_AWARE_SIMPLE, (connection, _, _, _) -> {
            execute("CREATE TABLE t_batch (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final int baseBusyWriters = engine.getBusyWriterCount();

            // Poison the engine right when statement 1 acquires t_batch's writer from the pool:
            // statement 1 finishes appending to the non-WAL writer and parks it, then statement 2
            // hits PGConnectionContext.getTableWriterAPI()'s durability guard before SYNC runs.
            engine.setPoolListener((factoryType, thread, tableToken, event, segment, position) -> {
                if (factoryType == PoolListener.SRC_WRITER
                        && (event == PoolListener.EV_GET || event == PoolListener.EV_CREATE)
                        && tableToken != null
                        && "t_batch".equals(tableToken.getTableName())
                        && !engine.isDurabilityFailed()) {
                    Assert.assertNotNull(poisonEngine());
                }
            });
            try (Statement st = connection.createStatement()) {
                try {
                    st.execute(
                            "INSERT INTO t_batch VALUES (1, '2026-01-01T00:00:00.000000Z');" +
                                    "INSERT INTO t_batch VALUES (2, '2026-01-02T00:00:00.000000Z');"
                    );
                    Assert.fail("same-table autocommit batch poisoned mid-batch must fail");
                } catch (SQLException e) {
                    final String msg = e.getMessage();
                    TestUtils.assertContains(msg, DURABILITY_POISONED_MSG);
                    Assert.assertEquals(
                            "msgSync() must suppress duplicate commit error: " + msg,
                            1,
                            countOccurrences(msg, DURABILITY_POISONED_MSG)
                    );
                }
                Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount());
            } finally {
                engine.setPoolListener(null);
                engine.resetDurabilityFailure();
            }

            assertRowCount("t_batch", 0);
        }, SYNC_MODE_SETUP);
    }

    @Test
    public void testCommitPrecedenceOverReadOnlyMidLoopPoisonAndRollbackIsolation() throws Exception {
        assertMemoryLeak(() -> {
            final String dir = temp.newFolder().getAbsolutePath();
            try (CairoEngine readOnlyAndPoisoned = new CairoEngine(syncConfig(dir), false) {
                @Override
                public boolean isReadOnlyMode() {
                    return true;
                }
            }) {
                Assert.assertNotNull(readOnlyAndPoisoned.poisonOnDataSyncFailure(
                        CairoException.dataSyncFailureCarry(5, "fsync").put("injected EIO")
                ));
                final AtomicInteger commitCount = new AtomicInteger();
                final AtomicInteger closeCount = new AtomicInteger();
                final TableToken t1 = new TableToken("t1", "t1~1", null, 1, false, false, false);
                final ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = new ObjObjHashMap<>();
                pendingWriters.put(t1, proxyWriter(t1, commitCount, closeCount, null, null));

                final PGPipelineEntry entry = new PGPipelineEntry(readOnlyAndPoisoned);
                try {
                    entry.commit(pendingWriters);
                    Assert.fail("commit() must fail closed when the engine is durability-poisoned");
                } catch (PGMessageProcessingException e) {
                    Assert.assertEquals(
                            DURABILITY_POISONED_MSG + " [operation=fsync, errno=5, message=injected EIO]",
                            e.getFlyweightMessage().toString()
                    );
                }
                Assert.assertEquals(0, commitCount.get());
                Assert.assertEquals(1, closeCount.get());
                Assert.assertEquals(0, pendingWriters.size());
            }

            // Poisoning landing after the pre-lock check (inside lock acquisition) must refuse BEFORE
            // calling the very first writer's commit() inside the flush loop.
            final String dirPreLoop = temp.newFolder().getAbsolutePath();
            try (CairoEngine poisonOnLockEngine = new CairoEngine(syncConfig(dirPreLoop), false) {
                @Override
                public boolean tryAcquireRoleSwitchPrimaryWriteLock() {
                    Assert.assertNotNull(poisonOnDataSyncFailure(
                            CairoException.dataSyncFailureCarry(5, "fsync").put("in-lock EIO")
                    ));
                    return super.tryAcquireRoleSwitchPrimaryWriteLock();
                }
            }) {
                final AtomicInteger commitCount = new AtomicInteger();
                final AtomicInteger closeCount = new AtomicInteger();
                final TableToken t1 = new TableToken("t1", "t1~1", null, 1, false, false, false);
                final ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = new ObjObjHashMap<>();
                pendingWriters.put(t1, proxyWriter(t1, commitCount, closeCount, null, null));

                final PGPipelineEntry entry = new PGPipelineEntry(poisonOnLockEngine);
                try {
                    entry.commit(pendingWriters);
                    Assert.fail("commit() must refuse before the first writer's commit() when poisoned after pre-check");
                } catch (PGMessageProcessingException e) {
                    Assert.assertEquals(
                            DURABILITY_POISONED_MSG + " [operation=fsync, errno=5, message=in-lock EIO]",
                            e.getFlyweightMessage().toString()
                    );
                }
                Assert.assertEquals("first writer commit() must not run after in-lock poisoning", 0, commitCount.get());
                Assert.assertEquals(1, closeCount.get());
                Assert.assertEquals(0, pendingWriters.size());
            }

            final String dir2 = temp.newFolder().getAbsolutePath();
            try (CairoEngine midLoopEngine = new CairoEngine(syncConfig(dir2), false)) {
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
                pendingWriters.put(t1, proxyWriter(t1, commitCount, closeCount, poisonOnFirstCommit, null));
                pendingWriters.put(t2, proxyWriter(t2, commitCount, closeCount, poisonOnFirstCommit, null));

                final PGPipelineEntry entry = new PGPipelineEntry(midLoopEngine);
                try {
                    entry.commit(pendingWriters);
                    Assert.fail("commit() must refuse the second writer once the first commit poisons the engine");
                } catch (PGMessageProcessingException e) {
                    Assert.assertEquals(
                            DURABILITY_POISONED_MSG + " [operation=fsync, errno=5, message=mid-commit EIO]",
                            e.getFlyweightMessage().toString()
                    );
                }
                Assert.assertEquals("the second writer must not commit after poisoning", 1, commitCount.get());
                Assert.assertEquals("both parked writers must close exactly once", 2, closeCount.get());
                Assert.assertEquals(0, pendingWriters.size());

                // Verify slot clearing happens BEFORE Misc.free(w): if the first writer's close() throws
                // inside commit(), catch-path rollback(pendingWriters) must close only the remaining writer
                // and must NOT double-close the writer whose close() threw.
                midLoopEngine.resetDurabilityFailure();
                final AtomicInteger commitCloseCount = new AtomicInteger();
                final AtomicInteger w1CommitCount = new AtomicInteger();
                final AtomicInteger w2CommitCount = new AtomicInteger();
                final AtomicInteger w1CloseCount = new AtomicInteger();
                final AtomicInteger w2CloseCount = new AtomicInteger();
                final Runnable throwOnFirstCommitClose = () -> {
                    if (commitCloseCount.incrementAndGet() == 1) {
                        throw new RuntimeException("injected close failure");
                    }
                };
                pendingWriters.put(t1, proxyWriter(t1, w1CommitCount, w1CloseCount, null, throwOnFirstCommitClose));
                pendingWriters.put(t2, proxyWriter(t2, w2CommitCount, w2CloseCount, null, throwOnFirstCommitClose));
                final PGPipelineEntry closeThrowEntry = new PGPipelineEntry(midLoopEngine);
                try {
                    closeThrowEntry.commit(pendingWriters);
                    Assert.fail("commit() must propagate the first writer's close failure");
                } catch (PGMessageProcessingException e) {
                    Assert.assertEquals("injected close failure", e.getFlyweightMessage().toString());
                }
                Assert.assertEquals("first writer must not be double-closed on catch-path rollback", 1, w1CloseCount.get());
                Assert.assertEquals("second writer must be closed once on catch-path rollback", 1, w2CloseCount.get());
                Assert.assertEquals(0, pendingWriters.size());

                // Verify rollback() isolates per-writer close() throws so sibling writers still close.
                final AtomicInteger rollbackCloseCount = new AtomicInteger();
                final Runnable throwOnFirstClose = () -> {
                    if (rollbackCloseCount.get() == 1) {
                        throw new CairoError("injected close failure");
                    }
                };
                pendingWriters.put(t1, proxyWriter(t1, commitCount, rollbackCloseCount, null, throwOnFirstClose));
                pendingWriters.put(t2, proxyWriter(t2, commitCount, rollbackCloseCount, null, throwOnFirstClose));
                entry.rollback(pendingWriters);
                Assert.assertEquals("both writers must close even when the first close throws", 2, rollbackCloseCount.get());
                Assert.assertEquals(0, pendingWriters.size());
            }

            // Verify all five commitKaput() refusal sites handle fresh entries (exact message + position),
            // duplicate-error suppression (exact and [errno]-prefixed), and distinct/colliding-error
            // preservation (with "; " separator and intact error position):
            // 1. Early durability failure
            final String dir3 = temp.newFolder().getAbsolutePath();
            try (CairoEngine poisonedEngine = new CairoEngine(syncConfig(dir3), false)) {
                Assert.assertNotNull(poisonedEngine.poisonOnDataSyncFailure(
                        CairoException.dataSyncFailureCarry(5, "fsync").put("injected EIO")
                ));
                assertCommitKaputDuplicateAndDistinct(
                        poisonedEngine,
                        DURABILITY_POISONED_MSG + " [operation=fsync, errno=5, message=injected EIO]",
                        null,
                        11
                );
            }

            // 2. Early-out isReadOnlyMode()
            final String dir4 = temp.newFolder().getAbsolutePath();
            try (CairoEngine earlyReadOnlyEngine = new CairoEngine(syncConfig(dir4), false) {
                @Override
                public boolean isReadOnlyMode() {
                    return true;
                }
            }) {
                assertCommitKaputDuplicateAndDistinct(earlyReadOnlyEngine, "replica access is read-only", null, 13);
            }

            // 3. tryAcquireRoleSwitchPrimaryWriteLock() refusal (fresh + duplicate + distinct)
            final String dir5 = temp.newFolder().getAbsolutePath();
            try (CairoEngine lockRefusingEngine = new CairoEngine(syncConfig(dir5), false) {
                @Override
                public boolean tryAcquireRoleSwitchPrimaryWriteLock() {
                    return false;
                }
            }) {
                final AtomicInteger commitCount = new AtomicInteger();
                final AtomicInteger closeCount = new AtomicInteger();
                final TableToken t1 = new TableToken("t1", "t1~1", null, 1, false, false, false);
                final ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = new ObjObjHashMap<>();
                pendingWriters.put(t1, proxyWriter(t1, commitCount, closeCount, null, null));

                final PGPipelineEntry freshEntry = new PGPipelineEntry(lockRefusingEngine);
                try {
                    freshEntry.commit(pendingWriters);
                    Assert.fail("commit() must fail when tryAcquireRoleSwitchPrimaryWriteLock() returns false");
                } catch (PGMessageProcessingException e) {
                    Assert.assertEquals("replica access is read-only", e.getFlyweightMessage().toString());
                }
                Assert.assertEquals(0, commitCount.get());
                Assert.assertEquals(1, closeCount.get());
                Assert.assertEquals(0, pendingWriters.size());

                assertCommitKaputDuplicateAndDistinct(lockRefusingEngine, "replica access is read-only", null, 17);
            }

            // 4. In-lock isReadOnlyMode() re-check (flips to read-only on 2nd call per commit)
            final String dir6 = temp.newFolder().getAbsolutePath();
            final AtomicInteger inLockReadOnlyCalls = new AtomicInteger();
            try (CairoEngine inLockFlipEngine = new CairoEngine(syncConfig(dir6), false) {
                @Override
                public boolean isReadOnlyMode() {
                    return (inLockReadOnlyCalls.incrementAndGet() % 2) == 0;
                }
            }) {
                assertCommitKaputDuplicateAndDistinct(inLockFlipEngine, "replica access is read-only", null, 19);
            }

            // 5. Commit-loop catch: positioned CairoException on fresh entry, RuntimeException with message,
            // RuntimeException with null message, empty-message CairoError, and isSameErrorMessage edge cases.
            final String dir7 = temp.newFolder().getAbsolutePath();
            try (CairoEngine loopFailureEngine = new CairoEngine(syncConfig(dir7), false)) {
                final AtomicInteger freshCommitCount = new AtomicInteger();
                final AtomicInteger freshCloseCount = new AtomicInteger();
                final TableToken t1 = new TableToken("t1", "t1~1", null, 1, false, false, false);
                final ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = new ObjObjHashMap<>();
                pendingWriters.put(t1, proxyWriter(t1, freshCommitCount, freshCloseCount, () -> {
                    throw CairoException.nonCritical().position(42).put("injected cairo commit failure");
                }, null));
                final PGPipelineEntry freshPositionedEntry = new PGPipelineEntry(loopFailureEngine);
                try {
                    freshPositionedEntry.commit(pendingWriters);
                    Assert.fail("commit() must fail on positioned CairoException");
                } catch (PGMessageProcessingException e) {
                    Assert.assertEquals("injected cairo commit failure", e.getFlyweightMessage().toString());
                    Assert.assertEquals(42, freshPositionedEntry.getErrorMessagePosition());
                }
                Assert.assertEquals(1, freshCloseCount.get());

                assertCommitKaputDuplicateAndDistinct(
                        loopFailureEngine,
                        "injected commit boom",
                        () -> {
                            throw new RuntimeException("injected commit boom");
                        },
                        23
                );
                assertCommitKaputDuplicateAndDistinct(
                        loopFailureEngine,
                        "java.lang.RuntimeException",
                        () -> {
                            throw new RuntimeException();
                        },
                        25
                );
                assertCommitKaputDuplicateAndDistinct(
                        loopFailureEngine,
                        "io.questdb.cairo.CairoError",
                        () -> {
                            throw new CairoError("");
                        },
                        27
                );
                assertCommitKaputDuplicateAndDistinct(
                        loopFailureEngine,
                        "injected cairo commit failure",
                        () -> {
                            throw CairoException.nonCritical().put("injected cairo commit failure");
                        },
                        29
                );

                // Exercise isSameErrorMessage() edge cases on errored entries:
                final String commitMsg = "commit boom";
                final Runnable throwCommitBoom = () -> {
                    throw CairoException.critical(5).put(commitMsg);
                };
                // [5] and [-105] errno prefixes match as duplicates:
                assertCommitKaputErroredEntry(loopFailureEngine, "[5] " + commitMsg, throwCommitBoom, "[5] " + commitMsg, 31);
                assertCommitKaputErroredEntry(loopFailureEngine, "[-105] " + commitMsg, throwCommitBoom, "[-105] " + commitMsg, 32);
                // Same length but different text appends:
                assertCommitKaputErroredEntry(loopFailureEngine, "other error", throwCommitBoom, "other error; " + commitMsg, 33);
                // Short prefix (< 4 chars), missing '[', missing ']', missing ' ', non-numeric prefix, and
                // valid numeric prefix with different body all append instead of falsely suppressing:
                assertCommitKaputErroredEntry(loopFailureEngine, "x " + commitMsg, throwCommitBoom, "x " + commitMsg + "; " + commitMsg, 34);
                assertCommitKaputErroredEntry(loopFailureEngine, "table [table=" + commitMsg + "]", throwCommitBoom, "table [table=" + commitMsg + "]; " + commitMsg, 35);
                assertCommitKaputErroredEntry(loopFailureEngine, "[5) " + commitMsg, throwCommitBoom, "[5) " + commitMsg + "; " + commitMsg, 36);
                assertCommitKaputErroredEntry(loopFailureEngine, "[5]:" + commitMsg, throwCommitBoom, "[5]:" + commitMsg + "; " + commitMsg, 37);
                assertCommitKaputErroredEntry(loopFailureEngine, "[x] " + commitMsg, throwCommitBoom, "[x] " + commitMsg + "; " + commitMsg, 38);
                assertCommitKaputErroredEntry(loopFailureEngine, "[5] other error", throwCommitBoom, "[5] other error; " + commitMsg, 39);
            }
        });
    }

    @Test
    public void testDisconnectWithParkedNonWalWriterOnPoisonedEngineDoesNotLeak() throws Exception {
        assertWithPgServer(CONN_AWARE_SIMPLE, (connection, _, _, _) -> {
            execute("CREATE TABLE t_nonwal (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final int baseBusyWriters = engine.getBusyWriterCount();

            connection.setAutoCommit(false);
            try (Statement st = connection.createStatement()) {
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_nonwal VALUES (1, '2026-01-01T00:00:00.000000Z')"));
            }
            Assert.assertEquals(baseBusyWriters + 1, engine.getBusyWriterCount());

            Assert.assertNotNull(poisonEngine());
            try {
                // Closing the connection triggers PGConnectionContext.clear() -> clearWriters().
                connection.close();
                TestUtils.assertEventually(() -> Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount()));
            } finally {
                engine.resetDurabilityFailure();
            }

            assertRowCount("t_nonwal", 0);
        }, SYNC_MODE_SETUP);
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

                Assert.assertNotNull(poisonEngine());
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
        assertImplicitCommitRefusedWhenPoisoned(
                CONN_AWARE_ALL,
                "t_sync",
                "INSERT INTO t_sync VALUES (1, '2026-01-01T00:00:00.000000Z')"
        );
        assertImplicitCommitRefusedWhenPoisoned(
                CONN_AWARE_SIMPLE,
                "t_pipe",
                "INSERT INTO t_pipe VALUES (1, '2026-01-01T00:00:00.000000Z'); SELECT count() FROM t_pipe;"
        );
    }

    @Test
    public void testMidTransactionCachedInsertRefusedForNonWalAndWal() throws Exception {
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
                        TestUtils.assertContains(e.getMessage(), DURABILITY_POISONED_MSG);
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
                        TestUtils.assertContains(e.getMessage(), DURABILITY_POISONED_MSG);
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
        }, SYNC_MODE_SETUP);
    }

    @Test
    public void testMidTransactionDirectCommitRefusedForParkedNonWalAndWal() throws Exception {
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
                        TestUtils.assertContains(e.getMessage(), DURABILITY_POISONED_MSG);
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
            assertRowCount("t_nonwal", 0);
            assertRowCount("t_wal", 0);
        }, SYNC_MODE_SETUP);
    }

    @Test
    public void testMidTransactionParkedUpdateGuardsDiscriminatePreValidationAndInLockPoison() throws Exception {
        assertMemoryLeak(() -> {
            // Case 1: discriminates msgExecuteUpdate()'s pre-validation guard ahead of its local
            // read-only gate. Call 1 of isReadOnlyMode() is msgExecute()'s pre-gate (false);
            // call 2+ is msgExecuteUpdate()'s local check (true).
            final String dir1 = temp.newFolder().getAbsolutePath();
            final CairoConfiguration cfg1 = syncConfig(dir1);
            final AtomicInteger readOnlyCalls = new AtomicInteger();
            try (CairoEngine flipEngine = new CairoEngine(cfg1) {
                @Override
                public boolean isReadOnlyMode() {
                    return readOnlyCalls.incrementAndGet() >= 2;
                }
            }) {
                final SqlExecutionContextImpl execCtx = new SqlExecutionContextImpl(flipEngine, 1);
                execCtx.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(cfg1), null);
                try {
                    flipEngine.execute("CREATE TABLE t_upd (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", execCtx);
                    final TableToken token = flipEngine.verifyTableName("t_upd");
                    Assert.assertNotNull(flipEngine.poisonOnDataSyncFailure(
                            CairoException.dataSyncFailureCarry(5, "fsync").put("injected EIO")
                    ));

                    final AtomicInteger commitCount = new AtomicInteger();
                    final AtomicInteger closeCount = new AtomicInteger();
                    final ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = new ObjObjHashMap<>();
                    pendingWriters.put(token, proxyWriter(token, commitCount, closeCount, null, null));

                    final WeakSelfReturningObjectPool<TypesAndInsert> taiPool = new WeakSelfReturningObjectPool<>(TypesAndInsert::new, 1);
                    final CharacterStore bindCharStore = new CharacterStore(64, 1);
                    final DirectUtf8String directUtf8 = new DirectUtf8String();
                    final ObjectPool<DirectBinarySequence> binPool = new ObjectPool<>(DirectBinarySequence::new, 1);
                    final SCSequence tempSeq = new SCSequence();
                    try (PGPipelineEntry entry = new PGPipelineEntry(flipEngine)) {
                        entry.compileNewSQL("UPDATE t_upd SET a = 20 WHERE a = 1", flipEngine, execCtx, taiPool, false);
                        entry.msgExecute(execCtx, 1, taiPool, pendingWriters, flipEngine, bindCharStore, directUtf8, binPool, tempSeq, _ -> {
                        });
                        Assert.assertTrue("msgExecute must record durability error", entry.isError());
                        TestUtils.assertContains(entry.getErrorMessageSink().toString(), DURABILITY_POISONED_MSG);
                    }
                    Assert.assertEquals("proxy commit() must not be called", 0, commitCount.get());
                    Assert.assertEquals("parked writer must be closed", 1, closeCount.get());
                    Assert.assertEquals("pendingWriters must be cleared immediately", 0, pendingWriters.size());
                } finally {
                    Misc.free(execCtx);
                }
            }

            // Case 2: discriminates msgExecuteUpdate()'s in-lock guard after fireParkedUpdateMintObserver().
            // Uses a proxy writer whose commit() would otherwise succeed (and count as 1) if the guard were absent.
            final String dir2 = temp.newFolder().getAbsolutePath();
            final CairoConfiguration cfg2 = syncConfig(dir2);
            try (CairoEngine lockPoisonEngine = new CairoEngine(cfg2)) {
                final SqlExecutionContextImpl execCtx = new SqlExecutionContextImpl(lockPoisonEngine, 1);
                execCtx.with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(cfg2), null);
                try {
                    lockPoisonEngine.execute("CREATE TABLE t_upd (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", execCtx);
                    final TableToken token = lockPoisonEngine.verifyTableName("t_upd");

                    final AtomicInteger commitCount = new AtomicInteger();
                    final AtomicInteger closeCount = new AtomicInteger();
                    final ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = new ObjObjHashMap<>();
                    pendingWriters.put(token, proxyWriter(token, commitCount, closeCount, null, null));

                    PGPipelineEntry.setParkedUpdateMintObserver(() -> Assert.assertNotNull(
                            lockPoisonEngine.poisonOnDataSyncFailure(
                                    CairoException.dataSyncFailureCarry(5, "fsync").put("in-lock EIO")
                            )
                    ));
                    final WeakSelfReturningObjectPool<TypesAndInsert> taiPool = new WeakSelfReturningObjectPool<>(TypesAndInsert::new, 1);
                    final CharacterStore bindCharStore = new CharacterStore(64, 1);
                    final DirectUtf8String directUtf8 = new DirectUtf8String();
                    final ObjectPool<DirectBinarySequence> binPool = new ObjectPool<>(DirectBinarySequence::new, 1);
                    final SCSequence tempSeq = new SCSequence();
                    try (PGPipelineEntry entry = new PGPipelineEntry(lockPoisonEngine)) {
                        entry.compileNewSQL("UPDATE t_upd SET a = 30 WHERE a = 1", lockPoisonEngine, execCtx, taiPool, false);
                        entry.msgExecute(execCtx, 1, taiPool, pendingWriters, lockPoisonEngine, bindCharStore, directUtf8, binPool, tempSeq, _ -> {
                        });
                        Assert.assertTrue("msgExecute must record in-lock durability error", entry.isError());
                        TestUtils.assertContains(entry.getErrorMessageSink().toString(), DURABILITY_POISONED_MSG);
                    } finally {
                        PGPipelineEntry.setParkedUpdateMintObserver(null);
                    }
                    Assert.assertEquals("proxy commit() must not be entered once poisoned in-lock", 0, commitCount.get());
                    Assert.assertEquals("parked writer must be closed immediately", 1, closeCount.get());
                    Assert.assertEquals("pendingWriters must be cleared immediately", 0, pendingWriters.size());
                } finally {
                    Misc.free(execCtx);
                }
            }
        });
    }

    @Test
    public void testMidTransactionParkedUpdateRefusedWhenPoisoned() throws Exception {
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
                        TestUtils.assertContains(e.getMessage(), DURABILITY_POISONED_MSG);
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
                        TestUtils.assertContains(e.getMessage(), DURABILITY_POISONED_MSG);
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
        }, SYNC_MODE_SETUP);
    }

    @Test
    public void testMidTransactionParkedWalUpdatePoisonBeatsValidateError() throws Exception {
        assertWithPgServer(CONN_AWARE_EXTENDED_LIMITED, (connection, _, _, _) -> {
            execute("CREATE TABLE t_wal_val (a INT, s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final int baseBusyWalWriters = engine.getBusyWalWriterCount();

            connection.setAutoCommit(false);
            try (
                    Statement st = connection.createStatement();
                    PreparedStatement upd = connection.prepareStatement("UPDATE t_wal_val SET a = 20 WHERE s ~ ?")
            ) {
                // Positive control on a healthy engine: invalid regex in ? fails inside updateOperation.validate().
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_wal_val VALUES (1, 'abc', '2026-01-01T00:00:00.000000Z')"));
                Assert.assertEquals(baseBusyWalWriters + 1, engine.getBusyWalWriterCount());
                upd.setString(1, "[");
                try {
                    upd.executeUpdate();
                    Assert.fail("invalid regex bind parameter must fail inside updateOperation.validate()");
                } catch (SQLException e) {
                    TestUtils.assertContains(e.getMessage(), "Unclosed character class");
                }
                connection.rollback();
                Assert.assertEquals(baseBusyWalWriters, engine.getBusyWalWriterCount());

                // Poisoned engine with the same invalid regex bind parameter: msgExecuteUpdate()'s
                // pre-validation durability guard must fail closed ahead of updateOperation.validate().
                Assert.assertEquals(1, st.executeUpdate("INSERT INTO t_wal_val VALUES (2, 'def', '2026-01-02T00:00:00.000000Z')"));
                Assert.assertEquals(baseBusyWalWriters + 1, engine.getBusyWalWriterCount());
                Assert.assertNotNull(poisonEngine());
                try {
                    upd.setString(1, "[");
                    try {
                        upd.executeUpdate();
                        Assert.fail("durability poisoning must fire ahead of updateOperation.validate()");
                    } catch (SQLException e) {
                        TestUtils.assertContains(e.getMessage(), DURABILITY_POISONED_MSG);
                    }
                    Assert.assertEquals(baseBusyWalWriters, engine.getBusyWalWriterCount());
                } finally {
                    engine.resetDurabilityFailure();
                }
                connection.rollback();
            }
            connection.setAutoCommit(true);

            drainWalQueue();
            assertRowCount("t_wal_val", 0);
        }, SYNC_MODE_SETUP);
    }

    private static void assertCommitKaputDuplicateAndDistinct(
            CairoEngine testEngine,
            String expectedCommitMsg,
            Runnable onCommit,
            int errorPosition
    ) {
        // Duplicate error: commitKaput() suppresses the repeated message and keeps position intact.
        assertCommitKaputErroredEntry(testEngine, expectedCommitMsg, onCommit, expectedCommitMsg, errorPosition);
        // Distinct error: commitKaput() appends "; <commit failure>" and keeps original position intact.
        assertCommitKaputErroredEntry(
                testEngine,
                "earlier statement error",
                onCommit,
                "earlier statement error; " + expectedCommitMsg,
                errorPosition
        );
        // Colliding substring: an unrelated error echoing expectedCommitMsg inside a larger message
        // is distinct and must still append "; <commit failure>".
        final String collidingMsg = "table does not exist [table=" + expectedCommitMsg + "]";
        assertCommitKaputErroredEntry(
                testEngine,
                collidingMsg,
                onCommit,
                collidingMsg + "; " + expectedCommitMsg,
                errorPosition
        );
    }

    private static void assertCommitKaputErroredEntry(
            CairoEngine testEngine,
            String initialError,
            Runnable onCommit,
            String expectedFinalError,
            int errorPosition
    ) {
        final AtomicInteger commitCount = new AtomicInteger();
        final AtomicInteger closeCount = new AtomicInteger();
        final TableToken t1 = new TableToken("t1", "t1~1", null, 1, false, false, false);
        final ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = new ObjObjHashMap<>();
        pendingWriters.put(t1, proxyWriter(t1, commitCount, closeCount, onCommit, null));
        final PGPipelineEntry entry = new PGPipelineEntry(testEngine);
        entry.getErrorMessageSink().put(initialError);
        entry.setErrorMessagePosition(errorPosition);
        try {
            entry.commit(pendingWriters);
            Assert.fail("commit() must throw PGMessageProcessingException on refusal");
        } catch (PGMessageProcessingException e) {
            Assert.assertEquals(expectedFinalError, e.getFlyweightMessage().toString());
            Assert.assertEquals(errorPosition, entry.getErrorMessagePosition());
        }
        Assert.assertEquals(1, closeCount.get());
        Assert.assertEquals(0, pendingWriters.size());
    }

    private static void assertDurabilityPoisoned(Runnable action) {
        try {
            action.run();
            Assert.fail("expected CairoError on a durability-poisoned engine");
        } catch (CairoError e) {
            TestUtils.assertContains(e.getFlyweightMessage().toString(), DURABILITY_POISONED_MSG);
        }
    }

    private static int countOccurrences(String haystack, String needle) {
        int count = 0;
        int idx = 0;
        while ((idx = haystack.indexOf(needle, idx)) != -1) {
            count++;
            idx += needle.length();
        }
        return count;
    }

    private static TableWriterAPI proxyWriter(
            TableToken token,
            AtomicInteger commitCount,
            AtomicInteger closeCount,
            Runnable onCommit,
            Runnable onClose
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
                        if (onClose != null) {
                            onClose.run();
                        }
                        yield null;
                    }
                    case "getTableToken" -> token;
                    case "rollback" -> null;
                    default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                }
        );
    }

    private static CairoConfiguration syncConfig(String dir) {
        return new DefaultCairoConfiguration(dir) {
            @Override
            public int getCommitMode() {
                return CommitMode.SYNC;
            }
        };
    }

    private void assertImplicitCommitRefusedWhenPoisoned(long connModeBits, String tableName, String sql) throws Exception {
        assertWithPgServer(connModeBits, (connection, _, _, _) -> {
            execute("CREATE TABLE " + tableName + " (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final int baseBusyWriters = engine.getBusyWriterCount();

            PGPipelineEntry.setSyncCommitObserver(() -> {
                if (!engine.isDurabilityFailed()) {
                    Assert.assertNotNull(poisonEngine());
                }
            });
            try (Statement st = connection.createStatement()) {
                try {
                    st.execute(sql);
                    Assert.fail("implicit commit must fail once the engine is poisoned");
                } catch (SQLException e) {
                    TestUtils.assertContains(e.getMessage(), DURABILITY_POISONED_MSG);
                }
                Assert.assertEquals(baseBusyWriters, engine.getBusyWriterCount());
            } finally {
                PGPipelineEntry.setSyncCommitObserver(null);
                engine.resetDurabilityFailure();
            }

            assertRowCount(tableName, 0);
        }, SYNC_MODE_SETUP);
    }

    private void assertRowCount(String tableName, long expectedCount) throws Exception {
        assertQuery("SELECT count() FROM " + tableName)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n" + expectedCount + "\n");
    }

    private CairoError poisonEngine() {
        return engine.poisonOnDataSyncFailure(
                CairoException.dataSyncFailureCarry(5, "fsync").put("injected EIO")
        );
    }
}
