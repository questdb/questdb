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
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriteMode;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cutlass.pgwire.PGMessageProcessingException;
import io.questdb.cutlass.pgwire.PGPipelineEntry;
import io.questdb.griffin.CompiledQueryImpl;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.mp.SCSequence;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.WeakSelfReturningObjectPool;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;

/**
 * Verifies that the pg-wire transaction-commit path holds the role-switch lock around the read-only
 * re-check so that a PRIMARY-to-REPLICA flip cannot race a client COMMIT onto the replica.
 * <p>
 * A BEGIN; INSERT parks a WalWriter in the connection's pendingWriters map. That writer is invisible
 * to the demote drain (drainWriterPool counts the non-WAL writer pool only, by design), so a demote
 * can settle while the transaction is still open. The flush -- explicit COMMIT, the implicit commit
 * on SYNC, or the implicit commit before a pipelined SELECT -- all funnel through
 * PGPipelineEntry.commit(pendingWriters), so the fence sits there.
 * <p>
 * RED state (before the fix): commit(pendingWriters) had no read-only check and no lock; a parked
 * writer was flushed unconditionally even on a read-only node, acknowledging an unreplicated write
 * to the client (the table's seqTxn advances). The test asserts writerAPI.commit() is NOT called and
 * the flush is refused by throwing a processing exception carrying the read-only authorization
 * message -- both fail before the fix.
 * <p>
 * GREEN state (after the fix): the early-out, the in-lock re-check, and the rollback-on-refusal all
 * refuse the flush; writerAPI.commit() is never called and the parked writers are rolled back.
 */
public class PGCommitDemoteFenceTest extends AbstractCairoTest {

    /**
     * The in-lock re-check catches the TOCTOU scenario: the engine is PRIMARY on the first
     * isReadOnlyMode() call (early-out passes) but REPLICA on the second call (in-lock re-check),
     * modelling a demote that flips the flag after the early-out but before the flush.
     * <p>
     * RED state: only the (absent) early-out existed, so the flip between the two reads went
     * undetected and the parked writer was flushed.
     * GREEN state: the in-lock re-check catches the flip and refuses the flush by throwing a
     * processing exception carrying the read-only authorization message, without flushing.
     */
    @Test
    public void testCommitInLockReCheckCatchesFlipAfterEarlyOut() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger commitCalled = new AtomicInteger(0);
            AtomicInteger readOnlyCallCount = new AtomicInteger(0);
            try (CairoEngine flipEngine = buildFlipAfterFirstCallEngine(readOnlyCallCount)) {
                PGPipelineEntry entry = new PGPipelineEntry(flipEngine);
                ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = parkWriter(commitCalled);
                try {
                    entry.commit(pendingWriters);
                    Assert.fail("commit() must throw a processing exception when the in-lock re-check sees read-only");
                } catch (PGMessageProcessingException e) {
                    assertReadOnlyRefusal(e);
                }
                Assert.assertEquals("writerAPI.commit() must not be called on the flipped node", 0, commitCalled.get());
                Assert.assertEquals("parked writers must be rolled back and cleared", 0, pendingWriters.size());
                Assert.assertTrue(
                        "isReadOnlyMode() must be called at least twice to reach the in-lock re-check",
                        readOnlyCallCount.get() >= 2
                );
            }
        });
    }

    /**
     * On a PRIMARY (read-write) node the parked writer must be flushed exactly once and the map
     * cleared -- the fence must not refuse a legitimate commit.
     */
    @Test
    public void testCommitOnPrimaryFlushesParkedWriter() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger commitCalled = new AtomicInteger(0);
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                PGPipelineEntry entry = new PGPipelineEntry(primaryEngine);
                ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = parkWriter(commitCalled);
                entry.commit(pendingWriters);
                Assert.assertEquals("writerAPI.commit() must be called once on a primary node", 1, commitCalled.get());
                Assert.assertEquals("pendingWriters must be cleared after a successful commit", 0, pendingWriters.size());
            }
        });
    }

    /**
     * The headline bypass: a parked writer plus a read-only engine. The flush must be refused by
     * throwing a processing exception carrying the read-only authorization message, the writer
     * rolled back, and writerAPI.commit() never called.
     * This exercises the early-out path AND, via the always-read-only engine, the in-lock re-check.
     */
    @Test
    public void testCommitRefusesAndRollsBackOnReadOnlyReplica() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger commitCalled = new AtomicInteger(0);
            try (CairoEngine readOnlyEngine = buildReadOnlyEngine()) {
                PGPipelineEntry entry = new PGPipelineEntry(readOnlyEngine);
                ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = parkWriter(commitCalled);
                try {
                    entry.commit(pendingWriters);
                    Assert.fail("commit() must throw a processing exception on a read-only node");
                } catch (PGMessageProcessingException e) {
                    assertReadOnlyRefusal(e);
                }
                Assert.assertEquals("writerAPI.commit() must not be called on a read-only node", 0, commitCalled.get());
                Assert.assertEquals("parked writers must be rolled back and cleared", 0, pendingWriters.size());
            }
        });
    }

    @Test
    public void testMultiTableCommitFailureDoesNotDoubleCloseCommittedWriter() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger commitCalls = new AtomicInteger(0);
            AtomicInteger firstCloses = new AtomicInteger(0);
            AtomicInteger secondCloses = new AtomicInteger(0);
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                PGPipelineEntry entry = new PGPipelineEntry(primaryEngine);
                TableToken firstToken = new TableToken("parked_a", "parked_a~1", null, 1, false, false, false);
                TableToken secondToken = new TableToken("parked_b", "parked_b~2", null, 2, false, false, false);
                TableWriterAPI firstWriter = (TableWriterAPI) Proxy.newProxyInstance(
                        TableWriterAPI.class.getClassLoader(),
                        new Class[]{TableWriterAPI.class},
                        (proxy, method, args) -> switch (method.getName()) {
                            case "awaitPublicationReady", "commitWithRoleFence" ->
                                    InvocationHandler.invokeDefault(proxy, method, args);
                            case "commit" -> {
                                if (commitCalls.incrementAndGet() == 2) {
                                    throw CairoException.nonCritical().put("injected second commit failure");
                                }
                                yield null;
                            }
                            case "close" -> {
                                if (firstCloses.incrementAndGet() > 1) {
                                    throw new AssertionError("double close");
                                }
                                yield null;
                            }
                            case "getTableToken" -> firstToken;
                            case "rollback" -> null;
                            default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                        }
                );
                TableWriterAPI secondWriter = (TableWriterAPI) Proxy.newProxyInstance(
                        TableWriterAPI.class.getClassLoader(),
                        new Class[]{TableWriterAPI.class},
                        (proxy, method, args) -> switch (method.getName()) {
                            case "awaitPublicationReady", "commitWithRoleFence" ->
                                    InvocationHandler.invokeDefault(proxy, method, args);
                            case "commit" -> {
                                if (commitCalls.incrementAndGet() == 2) {
                                    throw CairoException.nonCritical().put("injected second commit failure");
                                }
                                yield null;
                            }
                            case "close" -> {
                                if (secondCloses.incrementAndGet() > 1) {
                                    throw new AssertionError("double close");
                                }
                                yield null;
                            }
                            case "getTableToken" -> secondToken;
                            case "rollback" -> null;
                            default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                        }
                );
                ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = new ObjObjHashMap<>();
                pendingWriters.put(firstToken, firstWriter);
                pendingWriters.put(secondToken, secondWriter);
                try {
                    entry.commit(pendingWriters);
                    Assert.fail("commit() must propagate the second writer's failure");
                } catch (PGMessageProcessingException e) {
                    Assert.assertTrue(e.getFlyweightMessage().toString().contains("injected second commit failure"));
                }
                Assert.assertEquals(2, commitCalls.get());
                Assert.assertEquals(0, pendingWriters.size());
                Assert.assertEquals(1, firstCloses.get());
                Assert.assertEquals(1, secondCloses.get());
            }
        });
    }

    @Test
    public void testMultiTableCommitRefusesDroppedWalTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pg_keep (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE pg_drop (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken keepToken = engine.verifyTableName("pg_keep");
            final TableToken dropToken = engine.verifyTableName("pg_drop");
            final TableWriterAPI keepWriter = engine.getTableWriterAPI(keepToken, "test-pg-keep");
            final TableWriterAPI dropWriter = engine.getTableWriterAPI(dropToken, "test-pg-drop");
            final var keepRow = keepWriter.newRow(1_000_000L);
            keepRow.putLong(1, 10);
            keepRow.append();
            final var dropRow = dropWriter.newRow(1_000_000L);
            dropRow.putLong(1, 20);
            dropRow.append();

            execute("DROP TABLE pg_drop");

            final ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = new ObjObjHashMap<>();
            pendingWriters.put(keepToken, keepWriter);
            pendingWriters.put(dropToken, dropWriter);
            final PGPipelineEntry entry = new PGPipelineEntry(engine);
            final PGMessageProcessingException ex = Assert.assertThrows(
                    PGMessageProcessingException.class,
                    () -> entry.commit(pendingWriters)
            );
            Assert.assertTrue(
                    "expected table-dropped refusal, got: " + ex.getFlyweightMessage(),
                    ex.getFlyweightMessage().toString().contains("dropped")
                            || ex.getFlyweightMessage().toString().contains("does not exist")
            );
            Assert.assertEquals(0, pendingWriters.size());
            drainWalQueue();
            assertQuery("SELECT count() FROM pg_keep").noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
        });
    }

    @Test
    public void testParkedUpdateHoldsSingleRoleFenceAndRefusesDelta() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                final AtomicBoolean writeLockFreeInCommit = new AtomicBoolean(true);
                final AtomicBoolean writeLockFreeInApply = new AtomicBoolean(true);
                final AtomicInteger commits = new AtomicInteger();
                final TableToken walToken = new TableToken("upd_wal", "upd_wal~1", null, 1, true, false, false);
                final TableWriterAPI walWriter = (TableWriterAPI) Proxy.newProxyInstance(
                        TableWriterAPI.class.getClassLoader(),
                        new Class[]{TableWriterAPI.class},
                        (proxy, method, args) -> switch (method.getName()) {
                            case "getTableToken" -> walToken;
                            case "commit" -> {
                                commits.incrementAndGet();
                                boolean acquired = writeLock.tryLock();
                                if (acquired) {
                                    writeLock.unlock();
                                }
                                writeLockFreeInCommit.set(acquired);
                                yield null;
                            }
                            case "apply" -> {
                                boolean acquired = writeLock.tryLock();
                                if (acquired) {
                                    writeLock.unlock();
                                }
                                writeLockFreeInApply.set(acquired);
                                yield 1L;
                            }
                            case "getWriteMode" -> TableWriteMode.WAL_SEGMENTS;
                            case "close", "rollback" -> null;
                            default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                        }
                );
                invokeParkedUpdate(primaryEngine, walToken, walWriter);
                Assert.assertEquals(1, commits.get());
                Assert.assertFalse("role-switch read lock must be held during parked commit", writeLockFreeInCommit.get());
                Assert.assertFalse("role-switch read lock must stay held during parked UPDATE apply", writeLockFreeInApply.get());

                // Parked Delta writer must be refused before lock/commit.
                final AtomicInteger deltaCommits = new AtomicInteger();
                final TableToken deltaToken = new TableToken("upd_delta", "upd_delta~2", null, 2, true, false, false);
                final TableWriterAPI deltaWriter = (TableWriterAPI) Proxy.newProxyInstance(
                        TableWriterAPI.class.getClassLoader(),
                        new Class[]{TableWriterAPI.class},
                        (proxy, method, args) -> switch (method.getName()) {
                            case "getTableToken" -> deltaToken;
                            case "getWriteMode" -> TableWriteMode.DELTA_RUNS;
                            case "commit" -> {
                                deltaCommits.incrementAndGet();
                                yield null;
                            }
                            case "close", "rollback" -> null;
                            default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                        }
                );
                final CairoException ex = Assert.assertThrows(
                        CairoException.class,
                        () -> invokeParkedUpdate(primaryEngine, deltaToken, deltaWriter)
                );
                TestUtils.assertContains(ex.getFlyweightMessage(), "delta tables are read-only for UPDATE");
                Assert.assertEquals("Delta parked writer must not commit before UPDATE refusal", 0, deltaCommits.get());
            }
        });
    }

    @Test
    public void testUpdatedTableTokenIfSameTableRejectsRecreatedNonWal() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE inc_t (a INT)");
            final TableToken first = engine.verifyTableName("inc_t");
            execute("DROP TABLE inc_t");
            execute("CREATE TABLE inc_t (a VARCHAR)");
            final TableToken second = engine.verifyTableName("inc_t");
            Assert.assertEquals(first.getDirName(), second.getDirName());
            Assert.assertNotEquals(first.getTableId(), second.getTableId());

            Assert.assertEquals(second, engine.getUpdatedTableToken(first));
            Assert.assertNull(engine.getUpdatedTableTokenIfSameTable(first));

            execute("CREATE TABLE inc_wal (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken walBefore = engine.verifyTableName("inc_wal");
            execute("RENAME TABLE inc_wal TO inc_wal_renamed");
            final TableToken renamed = engine.getUpdatedTableTokenIfSameTable(walBefore);
            Assert.assertNotNull(renamed);
            Assert.assertEquals(walBefore.getTableId(), renamed.getTableId());
            Assert.assertEquals("inc_wal_renamed", renamed.getTableName());
        });
    }

    private static void invokeParkedUpdate(
            CairoEngine targetEngine,
            TableToken token,
            TableWriterAPI writer
    ) throws Exception {
        final PGPipelineEntry entry = new PGPipelineEntry(targetEngine);
        final ObjList<CharSequence> cols = new ObjList<>();
        cols.add("x");
        final UpdateOperation updateOp = new UpdateOperation(token, token.getTableId(), 0, 0, cols) {
            @Override
            public void validate() {
            }
        };
        final CompiledQueryImpl cq = new CompiledQueryImpl(targetEngine, false);
        cq.ofUpdate(updateOp);
        final Field compiledQueryField = PGPipelineEntry.class.getDeclaredField("compiledQuery");
        compiledQueryField.setAccessible(true);
        compiledQueryField.set(entry, cq);
        final ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = new ObjObjHashMap<>();
        pendingWriters.put(token, writer);
        final Method m = PGPipelineEntry.class.getDeclaredMethod(
                "msgExecuteUpdate",
                SqlExecutionContext.class,
                int.class,
                ObjObjHashMap.class,
                SCSequence.class,
                WeakSelfReturningObjectPool.class
        );
        m.setAccessible(true);
        try {
            m.invoke(entry, TestUtils.createSqlExecutionCtx(targetEngine), 1, pendingWriters, null, null);
        } catch (java.lang.reflect.InvocationTargetException e) {
            if (e.getCause() instanceof Exception ex) {
                throw ex;
            }
            throw new RuntimeException(e.getCause());
        }
    }

    private static void assertReadOnlyRefusal(PGMessageProcessingException e) {
        Assert.assertTrue(
                "message must be 'replica access is read-only'",
                e.getFlyweightMessage().toString().contains("replica access is read-only")
        );
    }

    /**
     * Builds an ObjObjHashMap holding one parked writer that records its commit() calls -- the shape
     * a BEGIN; INSERT leaves behind in a pg-wire connection's pendingWriters before the flush.
     */
    private static ObjObjHashMap<TableToken, TableWriterAPI> parkWriter(AtomicInteger commitCalled) {
        TableToken token = new TableToken("parked", "parked~1", null, 1, false, false, false);
        TableWriterAPI fakeWriter = (TableWriterAPI) Proxy.newProxyInstance(
                TableWriterAPI.class.getClassLoader(),
                new Class[]{TableWriterAPI.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "awaitPublicationReady", "commitWithRoleFence" ->
                            InvocationHandler.invokeDefault(proxy, method, args);
                    case "commit" -> {
                        commitCalled.incrementAndGet();
                        yield null;
                    }
                    case "getTableToken" -> token;
                    case "close", "rollback" -> null;
                    default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                }
        );
        ObjObjHashMap<TableToken, TableWriterAPI> pendingWriters = new ObjObjHashMap<>();
        pendingWriters.put(token, fakeWriter);
        return pendingWriters;
    }

    /**
     * Builds a minimal CairoEngine whose isReadOnlyMode() returns false on the first call (early-out
     * passes) and true on every subsequent call (the flip happened inside the lock window).
     */
    private CairoEngine buildFlipAfterFirstCallEngine(AtomicInteger callCount) throws Exception {
        String dir = temp.newFolder().getAbsolutePath();
        CairoConfiguration cfg = new DefaultCairoConfiguration(dir);
        return new CairoEngine(cfg, false) {
            @Override
            public boolean isReadOnlyMode() {
                int n = callCount.incrementAndGet();
                return n >= 2;  // false on first call; true from second call onward
            }
        };
    }

    /**
     * Builds a minimal CairoEngine that always reports primary (read-write) mode.
     */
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

    /**
     * Builds a minimal CairoEngine that always reports read-only mode.
     */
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
