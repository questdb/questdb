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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.pool.WriterSource;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AsyncWriterCommand;
import io.questdb.cairo.sql.InsertMethod;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cutlass.text.Atomicity;
import io.questdb.cutlass.text.TextLoader;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.ops.AbstractOperation;
import io.questdb.griffin.engine.ops.InsertAsSelectOperationImpl;
import io.questdb.griffin.engine.ops.InsertOperationImpl;
import io.questdb.griffin.engine.ops.OperationDispatcher;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.mp.SCSequence;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.LockSupport;

/**
 * Verifies that the HTTP /exec write executors -- InsertOperationImpl (plain INSERT) and
 * InsertAsSelectOperationImpl (INSERT ... SELECT) -- hold the role-switch lock around the read-only
 * re-check at commit() so a PRIMARY-to-REPLICA flip that lands during the SELECT pump cannot commit
 * an unreplicated txn and return HTTP 200. CREATE TABLE AS SELECT and text import commit in batches
 * under the same re-check, and their tests cover a flip between two commits.
 * <p>
 * The /exec path checks ReadOnlyStatementGate before compiling, but that gate read is check-then-act:
 * the writer is acquired while the node is still PRIMARY, the rows are appended into its in-memory
 * buffer (the SELECT pump for INSERT ... SELECT can run arbitrarily long), and only InsertMethod.commit()
 * externalizes them.
 * <p>
 * RED state (before the fix): commit() called writer.commit() unconditionally; a flip between the gate
 * read and commit() acknowledged an unreplicated write. The tests assert writer.commit() is NOT called
 * and an authorization error is thrown -- both fail before the fix.
 * <p>
 * GREEN state (after the fix): the early-out, the in-lock re-check, and the rollback-on-refusal refuse
 * the commit; writer.commit() is never called and the buffered rows are rolled back.
 */
public class InsertCommitDemoteFenceTest extends AbstractCairoTest {

    /**
     * On a PRIMARY node the async-enqueue fallback stays reachable for a non-WAL table whose TableWriter
     * another thread holds: the read-only re-checks pass, the dispatcher queues the operation on that
     * writer and returns a future that reports QUERY_NO_RESPONSE until the writer responds. On a primary
     * node too, a WAL UPDATE that finds its WAL writer pool exhausted never reaches the fallback, which
     * would apply it outside the WAL: the dispatcher reports the table busy and queues nothing. The busy
     * report leaves the dispatcher usable: the non-WAL statement that follows queues its command.
     */
    @Test
    public void testAsyncEnqueueBranchProceedsOnPrimary() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicInteger publishedCommands = new AtomicInteger();
            try (CairoEngine primaryEngine = buildPoolExhaustedWriterEngine(false, publishedCommands)) {
                OperationDispatcher<AbstractOperation> dispatcher = new OperationDispatcher<>(primaryEngine, "test update") {
                    @Override
                    protected long apply(AbstractOperation operation, TableWriterAPI writerFronted) {
                        return 0;
                    }
                };
                try {
                    dispatcher.execute(fakeOperation(true), TestUtils.createSqlExecutionCtx(primaryEngine), new SCSequence(), false);
                    Assert.fail("a WAL UPDATE must not reach the async-enqueue fallback");
                } catch (EntryUnavailableException e) {
                    TestUtils.assertEquals("table busy [reason=pool size exceeded]", e.getFlyweightMessage());
                }
                Assert.assertEquals("a WAL UPDATE must not queue a writer command", 0, publishedCommands.get());
                Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());

                try (OperationFuture future = dispatcher.execute(fakeOperation(false), TestUtils.createSqlExecutionCtx(primaryEngine), new SCSequence(), false)) {
                    Assert.assertEquals(OperationFuture.QUERY_NO_RESPONSE, future.getStatus());
                }
                Assert.assertEquals("a primary node must queue the non-WAL UPDATE on the busy writer", 1, publishedCommands.get());
                Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
            }
        });
    }

    /**
     * The read-only fence of the async-enqueue fallback. When another thread holds the TableWriter of a
     * non-WAL table, the dispatcher queues the operation on that writer. On a read-only node (a lockdown,
     * or a demote that flipped the flag) the fallback must refuse with the standard authorization error
     * and queue nothing. A non-null event sub-sequence selects the fallback; with a null one the
     * dispatcher rethrows the busy error. A WAL UPDATE that finds its WAL writer pool exhausted never
     * reaches the fallback, which would apply it outside the WAL: the dispatcher reports the table busy
     * and queues nothing.
     */
    @Test
    public void testAsyncEnqueueBranchRefusesOnReadOnlyReplica() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicInteger publishedCommands = new AtomicInteger();
            try (CairoEngine readOnlyEngine = buildPoolExhaustedWriterEngine(true, publishedCommands)) {
                OperationDispatcher<AbstractOperation> dispatcher = new OperationDispatcher<>(readOnlyEngine, "test update") {
                    @Override
                    protected long apply(AbstractOperation operation, TableWriterAPI writerFronted) {
                        return 0;
                    }
                };
                try {
                    dispatcher.execute(fakeOperation(false), TestUtils.createSqlExecutionCtx(readOnlyEngine), new SCSequence(), false);
                    Assert.fail("the async-enqueue branch must refuse on a read-only node before enqueuing");
                } catch (CairoException e) {
                    assertReadOnlyRefusal(e);
                }
                Assert.assertEquals("a read-only node must not queue a writer command", 0, publishedCommands.get());
                Assert.assertEquals(0, readOnlyEngine.getRoleSwitchReadLockCount());

                try {
                    dispatcher.execute(fakeOperation(true), TestUtils.createSqlExecutionCtx(readOnlyEngine), new SCSequence(), false);
                    Assert.fail("a WAL UPDATE must not reach the async-enqueue fallback");
                } catch (EntryUnavailableException e) {
                    TestUtils.assertEquals("table busy [reason=pool size exceeded]", e.getFlyweightMessage());
                }
                Assert.assertEquals("a WAL UPDATE must not queue a writer command", 0, publishedCommands.get());
                Assert.assertEquals(0, readOnlyEngine.getRoleSwitchReadLockCount());
            }
        });
    }

    /**
     * A CREATE TABLE AS SELECT that runs outside a statement-wide role lock commits in batches. A demote between two
     * batches must refuse the next commit, whether a full batch or the last rows, and keep what the primary accepted.
     */
    @Test
    public void testCtasRefusedAfterDemote() throws Exception {
        // 10 rows in batches of 4: two batch commits, then the final commit of 2 rows
        assertCtasRefusedAfterDemote(1);
        assertCtasRefusedAfterDemote(2);
    }

    /**
     * On a PRIMARY node the dispatcher fence must let the operation through: apply() runs exactly once.
     */
    @Test
    public void testDispatcherFenceAppliesOnPrimary() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger applyCalled = new AtomicInteger(0);
            try (CairoEngine primaryEngine = buildPrimaryWriterEngine()) {
                OperationDispatcher<AbstractOperation> dispatcher = new OperationDispatcher<>(primaryEngine, "test update") {
                    @Override
                    protected long apply(AbstractOperation operation, TableWriterAPI writerFronted) {
                        applyCalled.incrementAndGet();
                        return 0;
                    }
                };
                dispatcher.execute(fakeOperation(true), TestUtils.createSqlExecutionCtx(primaryEngine), null, false);
                Assert.assertEquals("apply() must run once on a primary node", 1, applyCalled.get());
            }
        });
    }

    /**
     * The OperationDispatcher fence (WAL UPDATE/ALTER over pg-wire and /exec): a flip that lands after
     * the eager getTableWriterAPI gate passes but before the inline apply() must be caught by the
     * in-lock re-check, so the operation is NOT externalized (apply() never runs). The eager gate
     * consumes the first isReadOnlyMode() read (returns false, the writer is acquired as PRIMARY); the
     * in-lock re-check consumes the second (returns true, refuse). Behavioral assertion: apply() is
     * never reached and the refusal is the standard read-only authorization error.
     */
    @Test
    public void testDispatcherFenceInLockReCheckCatchesFlip() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger applyCalled = new AtomicInteger(0);
            try (CairoEngine flipEngine = buildFlipAfterFirstCallWriterEngine()) {
                OperationDispatcher<AbstractOperation> dispatcher = new OperationDispatcher<>(flipEngine, "test update") {
                    @Override
                    protected long apply(AbstractOperation operation, TableWriterAPI writerFronted) {
                        applyCalled.incrementAndGet();
                        return 0;
                    }
                };
                try {
                    dispatcher.execute(fakeOperation(true), TestUtils.createSqlExecutionCtx(flipEngine), null, false);
                    Assert.fail("dispatcher.execute() must throw authorization when the in-lock re-check sees read-only");
                } catch (CairoException e) {
                    assertReadOnlyRefusal(e);
                }
                Assert.assertEquals(
                        "apply() must not externalize the operation on the flipped node", 0, applyCalled.get());
            }
        });
    }

    @Test
    public void testDispatcherClosesWriterOnFailedApply() throws Exception {
        assertMemoryLeak(() -> {
            final AtomicInteger closedWriters = new AtomicInteger();
            final CairoConfiguration cfg = new DefaultCairoConfiguration(temp.newFolder().getAbsolutePath());
            try (CairoEngine primaryEngine = new CairoEngine(cfg, false) {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    return noOpWriter(closedWriters);
                }
            }) {
                final OperationDispatcher<AbstractOperation> dispatcher = new OperationDispatcher<>(primaryEngine, "test delete") {
                    @Override
                    protected long apply(AbstractOperation operation, TableWriterAPI writerFronted) {
                        Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());
                        Assert.assertEquals(0, closedWriters.get());
                        throw CairoException.nonCritical().put("apply failed");
                    }
                };
                final UpdateOperation operation = fakeOperation(true);
                final CairoException failure = Assert.assertThrows(
                        CairoException.class,
                        () -> dispatcher.execute(operation, TestUtils.createSqlExecutionCtx(primaryEngine), null, false)
                );
                TestUtils.assertEquals("apply failed", failure.getFlyweightMessage());
                Assert.assertEquals(1, closedWriters.get());
                Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
            }
        });
    }

    /**
     * A read-only engine must refuse the WAL UPDATE/ALTER dispatch at the unlocked fast-refuse, before
     * acquiring a writer or reaching apply().
     */
    @Test
    public void testDispatcherFenceRefusesOnReadOnlyReplica() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger applyCalled = new AtomicInteger(0);
            try (CairoEngine readOnlyEngine = buildReadOnlyWriterEngine()) {
                OperationDispatcher<AbstractOperation> dispatcher = new OperationDispatcher<>(readOnlyEngine, "test update") {
                    @Override
                    protected long apply(AbstractOperation operation, TableWriterAPI writerFronted) {
                        applyCalled.incrementAndGet();
                        return 0;
                    }
                };
                try {
                    dispatcher.execute(fakeOperation(true), TestUtils.createSqlExecutionCtx(readOnlyEngine), null, false);
                    Assert.fail("dispatcher.execute() must throw authorization on a read-only node");
                } catch (CairoException e) {
                    assertReadOnlyRefusal(e);
                }
                Assert.assertEquals("apply() must not run on a read-only node", 0, applyCalled.get());
            }
        });
    }

    /**
     * INSERT ... SELECT: the in-lock re-check catches a flip that lands after the early-out passes but
     * before the commit -- modelling a demote that flips mid-pump. writer.commit() must not be called.
     */
    @Test
    public void testInsertAsSelectCommitInLockReCheckCatchesFlip() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger commitCalled = new AtomicInteger(0);
            AtomicInteger rollbackCalled = new AtomicInteger(0);
            try (CairoEngine flipEngine = buildFlipAfterFirstCallEngine()) {
                TableToken token = new TableToken("ias_flip", "ias_flip~1", null, 1, false, false, false);
                TableWriterAPI writer = fakeWriter(token, commitCalled, rollbackCalled);
                InsertAsSelectOperationImpl op = new InsertAsSelectOperationImpl(
                        flipEngine, token, fakeFactory(), null, new io.questdb.std.IntList(), 7L, -1, true, false, 0, 0
                );
                try {
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(flipEngine);
                    try (InsertMethod method = op.createMethod(ctx, fixedWriterSource(writer))) {
                        try {
                            method.commit();
                            Assert.fail("commit() must throw authorization when the in-lock re-check sees read-only");
                        } catch (CairoException e) {
                            assertReadOnlyRefusal(e);
                        }
                    }
                } finally {
                    Misc.free(op);
                }
                Assert.assertEquals("writer.commit() must not be called on the flipped node", 0, commitCalled.get());
                Assert.assertTrue("buffered rows must be rolled back", rollbackCalled.get() >= 1);
            }
        });
    }

    /**
     * INSERT ... SELECT on a PRIMARY node must commit exactly once -- the fence must not refuse a
     * legitimate write.
     */
    @Test
    public void testInsertAsSelectCommitOnPrimaryCommits() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger commitCalled = new AtomicInteger(0);
            AtomicInteger rollbackCalled = new AtomicInteger(0);
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                TableToken token = new TableToken("ias_ok", "ias_ok~1", null, 1, false, false, false);
                TableWriterAPI writer = fakeWriter(token, commitCalled, rollbackCalled);
                InsertAsSelectOperationImpl op = new InsertAsSelectOperationImpl(
                        primaryEngine, token, fakeFactory(), null, new io.questdb.std.IntList(), 7L, -1, true, false, 0, 0
                );
                try {
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(primaryEngine);
                    try (InsertMethod method = op.createMethod(ctx, fixedWriterSource(writer))) {
                        method.commit();
                    }
                } finally {
                    Misc.free(op);
                }
                Assert.assertEquals("writer.commit() must be called once on a primary node", 1, commitCalled.get());
            }
        });
    }

    @Test
    public void testInsertAsSelectIntermediateBatchRefusedAfterDemote() throws Exception {
        final AtomicBoolean readOnly = new AtomicBoolean();
        assertMemoryLeak(() -> {
            final CairoConfiguration cfg = new DefaultCairoConfiguration(temp.newFolder().getAbsolutePath());
            try (CairoEngine fencedEngine = new CairoEngine(cfg) {
                @Override
                public boolean isReadOnlyMode() {
                    return readOnly.get() || super.isReadOnlyMode();
                }
            }) {
                final SqlExecutionContext ctx = new SqlExecutionContextImpl(fencedEngine, 1).with(AllowAllSecurityContext.INSTANCE);
                try {
                    fencedEngine.execute("CREATE TABLE src (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                    fencedEngine.execute("INSERT INTO src SELECT x, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(10)", ctx);
                    fencedEngine.execute("CREATE TABLE dst (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                    drainWalQueue(fencedEngine);
                    final TableToken dstToken = fencedEngine.verifyTableName("dst");
                    TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                        @Override
                        public boolean onGet(Record rec, int count) {
                            if (!readOnly.get() && fencedEngine.getTableSequencerAPI().lastTxn(dstToken) == 1) {
                                readOnly.set(true);
                            }
                            return true;
                        }
                    });
                    final CairoException ex = Assert.assertThrows(
                            CairoException.class,
                            () -> fencedEngine.execute(
                                    "INSERT BATCH 4 INTO dst SELECT CASE WHEN test_latched_counter() THEN x ELSE -1 END, ts FROM src",
                                    ctx
                            )
                    );
                    Assert.assertTrue(ex.isReadOnlyAccessRefusal());
                    Assert.assertEquals(1L, fencedEngine.getTableSequencerAPI().lastTxn(dstToken));
                    readOnly.set(false);
                    drainWalQueue(fencedEngine);
                    sink.clear();
                    Assert.assertEquals(
                            "count()\n4\n",
                            TestUtils.printSqlToString(fencedEngine, ctx, "SELECT count() FROM dst", sink)
                    );
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                    readOnly.set(false);
                }
            }
        });
    }

    /**
     * Plain INSERT: the in-lock re-check catches a flip that lands after the early-out passes but
     * before the commit. writer.commit() must not be called and the rows must be rolled back.
     */
    @Test
    public void testInsertCommitInLockReCheckCatchesFlip() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger commitCalled = new AtomicInteger(0);
            AtomicInteger rollbackCalled = new AtomicInteger(0);
            try (CairoEngine flipEngine = buildFlipAfterFirstCallEngine()) {
                TableToken token = new TableToken("ins_flip", "ins_flip~1", null, 1, false, false, false);
                TableWriterAPI writer = fakeWriter(token, commitCalled, rollbackCalled);
                InsertOperationImpl op = new InsertOperationImpl(flipEngine, token, 7L);
                try {
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(flipEngine);
                    try (InsertMethod method = op.createMethod(ctx, fixedWriterSource(writer))) {
                        try {
                            method.commit();
                            Assert.fail("commit() must throw authorization when the in-lock re-check sees read-only");
                        } catch (CairoException e) {
                            assertReadOnlyRefusal(e);
                        }
                    }
                } finally {
                    Misc.free(op);
                }
                Assert.assertEquals("writer.commit() must not be called on the flipped node", 0, commitCalled.get());
                Assert.assertTrue("buffered rows must be rolled back", rollbackCalled.get() >= 1);
            }
        });
    }

    /**
     * The headline INSERT bypass: a read-only engine must refuse the commit with the standard
     * authorization error, roll back, and never call writer.commit().
     */
    @Test
    public void testInsertCommitRefusesAndRollsBackOnReadOnlyReplica() throws Exception {
        assertMemoryLeak(() -> {
            AtomicInteger commitCalled = new AtomicInteger(0);
            AtomicInteger rollbackCalled = new AtomicInteger(0);
            try (CairoEngine readOnlyEngine = buildReadOnlyEngine()) {
                TableToken token = new TableToken("ins_ro", "ins_ro~1", null, 1, false, false, false);
                TableWriterAPI writer = fakeWriter(token, commitCalled, rollbackCalled);
                InsertOperationImpl op = new InsertOperationImpl(readOnlyEngine, token, 7L);
                try {
                    SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(readOnlyEngine);
                    try (InsertMethod method = op.createMethod(ctx, fixedWriterSource(writer))) {
                        try {
                            method.commit();
                            Assert.fail("commit() must throw CairoException.authorization on a read-only node");
                        } catch (CairoException e) {
                            assertReadOnlyRefusal(e);
                        }
                    }
                } finally {
                    Misc.free(op);
                }
                Assert.assertEquals("writer.commit() must not be called on a read-only node", 0, commitCalled.get());
                Assert.assertTrue("buffered rows must be rolled back", rollbackCalled.get() >= 1);
            }
        });
    }

    @Test
    public void testRoleSwitchLocksRejectConditions() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                Assert.assertThrows(
                        UnsupportedOperationException.class,
                        primaryEngine.getRoleSwitchReadLock()::newCondition
                );
                Assert.assertThrows(
                        UnsupportedOperationException.class,
                        primaryEngine.getRoleSwitchWriteLock()::newCondition
                );
            }
        });
    }

    @Test
    public void testRoleSwitchReadLockRestoresModeAfterTaskFailure() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final AtomicReference<Throwable> taskError = new AtomicReference<>();
                final FiberRuntime runtime = new FiberRuntime(1);
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                final FiberTask task = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        taskError.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        readLock.lock();
                        try {
                            Assert.assertEquals(SuspensionScope.Mode.BLOCKING, SuspensionScope.getMode());
                            failFiberTask();
                            return true;
                        } finally {
                            readLock.unlock();
                        }
                    }
                };
                try {
                    Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task));
                    Assert.assertEquals(1, runtime.drain(1));
                    Assert.assertTrue(task.isDone());
                    Assert.assertNotNull(taskError.get());
                    TestUtils.assertContains(taskError.get().getMessage(), "role-switch read lock blocks suspension");
                    Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
                    Assert.assertTrue(writeLock.tryLock());
                    writeLock.unlock();
                } finally {
                    close(runtime);
                }
            }
        });
    }

    @Test
    public void testRoleSwitchReadLockReentersWhileWriterQueued() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                final CountDownLatch writerDone = new CountDownLatch(1);
                final Thread writer = new Thread(() -> {
                    writeLock.lock();
                    writeLock.unlock();
                    writerDone.countDown();
                }, "role-switch-writer");
                readLock.lock();
                try {
                    writer.start();
                    TestUtils.assertEventually(() -> Assert.assertEquals(Thread.State.WAITING, writer.getState()));
                    Assert.assertTrue(readLock.tryLock());
                    readLock.unlock();
                } finally {
                    readLock.unlock();
                }
                Assert.assertTrue(writerDone.await(5, TimeUnit.SECONDS));
                writer.join();
                Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
            }
        });
    }

    @Test
    public void testRoleSwitchReadLockCleanupAfterTaskLeak() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final AtomicReference<Throwable> taskError = new AtomicReference<>();
                final FiberRuntime runtime = new FiberRuntime(1);
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                final FiberTask leakingTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        taskError.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        readLock.lock();
                        return true;
                    }
                };
                final AtomicReference<Throwable> replacementTaskError = new AtomicReference<>();
                final FiberTask replacementTask = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        replacementTaskError.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        readLock.lock();
                        try {
                            Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());
                            return true;
                        } finally {
                            readLock.unlock();
                        }
                    }
                };
                try {
                    Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(leakingTask));
                    Assert.assertEquals(1, runtime.drain(1));

                    Assert.assertTrue(leakingTask.isDone());
                    Assert.assertNotNull(taskError.get());
                    TestUtils.assertContains(taskError.get().getMessage(), "leaked role-switch read lock");
                    Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
                    Assert.assertTrue(writeLock.tryLock());
                    writeLock.unlock();

                    Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(replacementTask));
                    Assert.assertEquals(1, runtime.drain(1));
                    if (replacementTaskError.get() != null) {
                        throw new AssertionError(replacementTaskError.get());
                    }
                    Assert.assertTrue(replacementTask.isDone());
                    Assert.assertEquals(1, runtime.getCreatedFiberCount());
                } finally {
                    close(runtime);
                }
            }
        });
    }

    @Test
    public void testRoleSwitchReadLockInterruptibleWaitDoesNotLeak() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final AtomicBoolean isInterrupted = new AtomicBoolean();
                final AtomicReference<Throwable> readerFailure = new AtomicReference<>();
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                final Thread reader = new Thread(() -> {
                    try {
                        readLock.lockInterruptibly();
                        try {
                            readerFailure.set(new AssertionError("reader acquired a held role-switch write lock"));
                        } finally {
                            readLock.unlock();
                        }
                    } catch (InterruptedException e) {
                        isInterrupted.set(true);
                    } catch (Throwable th) {
                        readerFailure.set(th);
                    }
                });
                reader.setDaemon(true);

                writeLock.lock();
                try {
                    reader.start();
                    awaitThreadWaiting(reader);
                    reader.interrupt();
                    reader.join(TimeUnit.SECONDS.toMillis(10));
                    Assert.assertFalse(reader.isAlive());
                    Assert.assertTrue(isInterrupted.get());
                    Assert.assertNull(readerFailure.get());
                    Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
                } finally {
                    reader.interrupt();
                    writeLock.unlock();
                }

                Assert.assertTrue(readLock.tryLock());
                readLock.unlock();
            }
        });
    }

    @Test
    public void testRoleSwitchReadLockIsReentrantInLegacyExecution() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                final AtomicBoolean isWriterAcquired = new AtomicBoolean();
                final AtomicReference<Throwable> writerFailure = new AtomicReference<>();
                final AtomicReference<Throwable> wrongOwnerFailure = new AtomicReference<>();
                final CountDownLatch writerStarted = new CountDownLatch(1);
                final Thread writer = new Thread(() -> {
                    writerStarted.countDown();
                    try {
                        if (!writeLock.tryLock(10, TimeUnit.SECONDS)) {
                            throw new AssertionError("timed out acquiring role-switch write lock");
                        }
                        try {
                            isWriterAcquired.set(true);
                        } finally {
                            writeLock.unlock();
                        }
                    } catch (Throwable th) {
                        writerFailure.set(th);
                    }
                });
                writer.setDaemon(true);
                readLock.lock();
                try {
                    Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());
                    writer.start();
                    Assert.assertTrue(writerStarted.await(10, TimeUnit.SECONDS));
                    awaitThreadWaiting(writer);
                    Assert.assertFalse(isWriterAcquired.get());

                    Assert.assertTrue(readLock.tryLock(1, TimeUnit.SECONDS));
                    try {
                        Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());
                    } finally {
                        readLock.unlock();
                    }

                    final Thread wrongOwner = new Thread(() -> {
                        try {
                            readLock.unlock();
                            Assert.fail("wrong owner unlocked role-switch read lock");
                        } catch (Throwable th) {
                            wrongOwnerFailure.set(th);
                        }
                    });
                    wrongOwner.setDaemon(true);
                    wrongOwner.start();
                    wrongOwner.join(TimeUnit.SECONDS.toMillis(10));
                    Assert.assertFalse(wrongOwner.isAlive());
                    Assert.assertTrue(wrongOwnerFailure.get() instanceof IllegalMonitorStateException);
                    Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());
                } finally {
                    readLock.unlock();
                }

                writer.join(TimeUnit.SECONDS.toMillis(10));
                Assert.assertFalse(writer.isAlive());
                if (writerFailure.get() != null) {
                    throw new AssertionError(writerFailure.get());
                }
                Assert.assertTrue(isWriterAcquired.get());
                Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
                Assert.assertTrue(writeLock.tryLock());
                writeLock.unlock();
            }
        });
    }

    @Test
    public void testRoleSwitchReadLockRestoresFiberMode() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final AtomicReference<Throwable> taskError = new AtomicReference<>();
                final FiberRuntime runtime = new FiberRuntime(1);
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final FiberTask task = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        taskError.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        Assert.assertEquals(SuspensionScope.Mode.FIBER, SuspensionScope.getMode());
                        readLock.lock();
                        try {
                            Assert.assertEquals(SuspensionScope.Mode.BLOCKING, SuspensionScope.getMode());
                            Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());
                            readLock.lock();
                            try {
                                Assert.assertEquals(SuspensionScope.Mode.BLOCKING, SuspensionScope.getMode());
                                Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());
                            } finally {
                                readLock.unlock();
                            }
                            Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());
                        } finally {
                            readLock.unlock();
                        }
                        Assert.assertEquals(SuspensionScope.Mode.FIBER, SuspensionScope.getMode());
                        return true;
                    }
                };
                try {
                    Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task));
                    Assert.assertEquals(1, runtime.drain(1));
                    if (taskError.get() != null) {
                        throw new AssertionError(taskError.get());
                    }
                    Assert.assertTrue(task.isDone());
                } finally {
                    close(runtime);
                }
                Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
            }
        });
    }

    @Test
    public void testRoleSwitchReadLockTryLockTimesOutBehindWriter() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final AtomicBoolean isImmediateLockAcquired = new AtomicBoolean();
                final AtomicBoolean isTimedLockAcquired = new AtomicBoolean();
                final AtomicReference<Throwable> readerFailure = new AtomicReference<>();
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                final Thread reader = new Thread(() -> {
                    try {
                        isImmediateLockAcquired.set(readLock.tryLock());
                        if (isImmediateLockAcquired.get()) {
                            readLock.unlock();
                        }
                        isTimedLockAcquired.set(readLock.tryLock(1, TimeUnit.MILLISECONDS));
                        if (isTimedLockAcquired.get()) {
                            readLock.unlock();
                        }
                    } catch (Throwable th) {
                        readerFailure.set(th);
                    }
                });
                reader.setDaemon(true);

                writeLock.lock();
                try {
                    reader.start();
                    reader.join(TimeUnit.SECONDS.toMillis(10));
                    Assert.assertFalse(reader.isAlive());
                    Assert.assertFalse(isImmediateLockAcquired.get());
                    Assert.assertFalse(isTimedLockAcquired.get());
                    Assert.assertNull(readerFailure.get());
                } finally {
                    writeLock.unlock();
                }
            }
        });
    }

    @Test
    public void testRoleSwitchReadLocksLeakCleanupAcrossEnginesInFiber() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    CairoEngine firstEngine = buildPrimaryEngine();
                    CairoEngine secondEngine = buildPrimaryEngine()
            ) {
                final AtomicReference<Throwable> taskError = new AtomicReference<>();
                final FiberRuntime runtime = new FiberRuntime(1);
                final Lock firstReadLock = firstEngine.getRoleSwitchReadLock();
                final Lock secondReadLock = secondEngine.getRoleSwitchReadLock();
                final FiberTask task = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        taskError.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        firstReadLock.lock();
                        secondReadLock.lock();
                        firstReadLock.unlock();
                        Assert.assertEquals(SuspensionScope.Mode.BLOCKING, SuspensionScope.getMode());
                        return true;
                    }
                };
                try {
                    Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task));
                    Assert.assertEquals(1, runtime.drain(1));
                    Assert.assertTrue(task.isDone());
                    Assert.assertNotNull(taskError.get());
                    TestUtils.assertContains(taskError.get().getMessage(), "leaked role-switch read lock");
                    Assert.assertEquals(0, firstEngine.getRoleSwitchReadLockCount());
                    Assert.assertEquals(0, secondEngine.getRoleSwitchReadLockCount());
                } finally {
                    close(runtime);
                }
            }
        });
    }

    @Test
    public void testRoleSwitchReadLocksNestAcrossEngines() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    CairoEngine firstEngine = buildPrimaryEngine();
                    CairoEngine secondEngine = buildPrimaryEngine()
            ) {
                final Lock firstReadLock = firstEngine.getRoleSwitchReadLock();
                final Lock secondReadLock = secondEngine.getRoleSwitchReadLock();
                final SuspensionScope.Mode previousMode = SuspensionScope.enter(SuspensionScope.Mode.FIBER);
                boolean isFirstReadLockHeld = false;
                boolean isSecondReadLockHeld = false;
                try {
                    firstReadLock.lock();
                    isFirstReadLockHeld = true;
                    secondReadLock.lock();
                    isSecondReadLockHeld = true;
                    Assert.assertEquals(SuspensionScope.Mode.BLOCKING, SuspensionScope.getMode());
                    Assert.assertEquals(1, firstEngine.getRoleSwitchReadLockCount());
                    Assert.assertEquals(1, secondEngine.getRoleSwitchReadLockCount());

                    firstReadLock.unlock();
                    isFirstReadLockHeld = false;
                    Assert.assertEquals(SuspensionScope.Mode.BLOCKING, SuspensionScope.getMode());
                    secondReadLock.lock();
                    Assert.assertEquals(1, secondEngine.getRoleSwitchReadLockCount());
                    secondReadLock.unlock();
                    Assert.assertEquals(1, secondEngine.getRoleSwitchReadLockCount());
                    secondReadLock.unlock();
                    isSecondReadLockHeld = false;
                    Assert.assertEquals(SuspensionScope.Mode.FIBER, SuspensionScope.getMode());
                } finally {
                    if (isSecondReadLockHeld) {
                        secondReadLock.unlock();
                    }
                    if (isFirstReadLockHeld) {
                        firstReadLock.unlock();
                    }
                    SuspensionScope.restore(previousMode);
                }
            }
        });
    }

    @Test
    public void testRoleSwitchWriteLockInterruptibleWaitDoesNotLeak() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final AtomicBoolean isInterrupted = new AtomicBoolean();
                final AtomicReference<Throwable> writerFailure = new AtomicReference<>();
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                final Thread writer = new Thread(() -> {
                    try {
                        writeLock.lockInterruptibly();
                        try {
                            writerFailure.set(new AssertionError("writer acquired a held role-switch read lock"));
                        } finally {
                            writeLock.unlock();
                        }
                    } catch (InterruptedException e) {
                        isInterrupted.set(true);
                    } catch (Throwable th) {
                        writerFailure.set(th);
                    }
                });
                writer.setDaemon(true);

                readLock.lock();
                try {
                    writer.start();
                    awaitThreadWaiting(writer);
                    writer.interrupt();
                    writer.join(TimeUnit.SECONDS.toMillis(10));
                    Assert.assertFalse(writer.isAlive());
                    Assert.assertTrue(isInterrupted.get());
                    Assert.assertNull(writerFailure.get());
                    Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());
                } finally {
                    writer.interrupt();
                    readLock.unlock();
                }

                Assert.assertTrue(writeLock.tryLock());
                writeLock.unlock();
            }
        });
    }

    @Test
    public void testRoleSwitchWriteLockReentrancyAndDowngrade() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                writeLock.lock();
                writeLock.lock();
                readLock.lock();
                Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());

                writeLock.unlock();
                Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
                writeLock.unlock();
                Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());

                readLock.unlock();
                Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
                Assert.assertTrue(writeLock.tryLock());
                writeLock.unlock();
            }
        });
    }

    @Test
    public void testRoleSwitchWriteLockRejectsFiberOwner() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final AtomicReference<Throwable> taskError = new AtomicReference<>();
                final FiberRuntime runtime = new FiberRuntime(1);
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                final FiberTask task = new FiberTask() {
                    @Override
                    protected void onError(Throwable th) {
                        taskError.set(th);
                    }

                    @Override
                    protected boolean runStep() {
                        writeLock.lock();
                        try {
                            return true;
                        } finally {
                            writeLock.unlock();
                        }
                    }
                };
                try {
                    Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task));
                    Assert.assertEquals(1, runtime.drain(1));
                    Assert.assertTrue(task.isDone());
                    Assert.assertNotNull(taskError.get());
                    TestUtils.assertContains(taskError.get().getMessage(), "role-switch write lock");
                    Assert.assertTrue(writeLock.tryLock());
                    writeLock.unlock();
                } finally {
                    close(runtime);
                }
            }
        });
    }

    @Test
    public void testRoleSwitchWriteLockTryLockWithMinimumTimeout() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final AtomicBoolean isWriteLocked = new AtomicBoolean();
                final AtomicReference<Throwable> writerFailure = new AtomicReference<>();
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                final Thread writer = new Thread(() -> {
                    try {
                        isWriteLocked.set(writeLock.tryLock(Long.MIN_VALUE, TimeUnit.NANOSECONDS));
                    } catch (Throwable th) {
                        writerFailure.set(th);
                    }
                });
                writer.setDaemon(true);

                readLock.lock();
                try {
                    writer.start();
                    writer.join(TimeUnit.SECONDS.toMillis(10));
                    Assert.assertFalse(writer.isAlive());
                    Assert.assertFalse(isWriteLocked.get());
                    Assert.assertNull(writerFailure.get());
                } finally {
                    readLock.unlock();
                }
            }
        });
    }

    @Test
    public void testRoleSwitchWriterPreventsReaderBarging() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final AtomicInteger acquireOrder = new AtomicInteger();
                final AtomicReference<Throwable> readerFailure = new AtomicReference<>();
                final AtomicReference<Throwable> writerFailure = new AtomicReference<>();
                final CountDownLatch readerStarted = new CountDownLatch(1);
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                final Thread writer = new Thread(() -> {
                    try {
                        writeLock.lock();
                        try {
                            if (!acquireOrder.compareAndSet(0, 1)) {
                                throw new AssertionError("reader barged ahead of role-switch writer");
                            }
                        } finally {
                            writeLock.unlock();
                        }
                    } catch (Throwable th) {
                        writerFailure.set(th);
                    }
                });
                final Thread reader = new Thread(() -> {
                    readerStarted.countDown();
                    try {
                        readLock.lock();
                        try {
                            if (!acquireOrder.compareAndSet(1, 2)) {
                                throw new AssertionError("role-switch reader acquired out of order");
                            }
                        } finally {
                            readLock.unlock();
                        }
                    } catch (Throwable th) {
                        readerFailure.set(th);
                    }
                });
                writer.setDaemon(true);
                reader.setDaemon(true);

                readLock.lock();
                try {
                    writer.start();
                    awaitThreadWaiting(writer);
                    reader.start();
                    Assert.assertTrue(readerStarted.await(10, TimeUnit.SECONDS));
                    awaitThreadWaiting(reader);
                } finally {
                    readLock.unlock();
                }

                writer.join(TimeUnit.SECONDS.toMillis(10));
                reader.join(TimeUnit.SECONDS.toMillis(10));
                Assert.assertFalse(writer.isAlive());
                Assert.assertFalse(reader.isAlive());
                Assert.assertNull(writerFailure.get());
                Assert.assertNull(readerFailure.get());
                Assert.assertEquals(2, acquireOrder.get());
            }
        });
    }

    /**
     * A text import, as /imp runs it, commits every maxUncommittedRows rows and once at the end. A demote during the
     * import must refuse the next commit of either kind and keep what the primary accepted.
     */
    @Test
    public void testTextImportRefusedAfterDemote() throws Exception {
        // the demote follows 3 of 8 rows: with batches of 2, one commit is in, and the 4th row triggers the next
        assertTextImportRefusedAfterDemote(2, 1, 2);
        // one large batch: only the final commit is left to refuse
        assertTextImportRefusedAfterDemote(1000, 0, 0);
    }

    private static void assertReadOnlyRefusal(CairoException e) {
        Assert.assertTrue("exception must be an authorization error", e.isAuthorizationError());
        Assert.assertTrue(
                "message must be 'replica access is read-only'",
                e.getMessage().contains("replica access is read-only")
        );
    }

    private static void awaitThreadWaiting(Thread thread) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            final Thread.State state = thread.getState();
            if (state == Thread.State.BLOCKED
                    || state == Thread.State.TIMED_WAITING
                    || state == Thread.State.WAITING) {
                return;
            }
            if (state == Thread.State.TERMINATED) {
                Assert.fail("thread terminated before waiting [name=" + thread.getName() + ']');
            }
            LockSupport.parkNanos(100_000);
        }
        Assert.fail("thread did not wait [name=" + thread.getName() + ", state=" + thread.getState() + ']');
    }

    private static void close(FiberRuntime runtime) {
        runtime.beginQuiesce();
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (runtime.state() != FiberRuntimeState.CLOSED && System.nanoTime() < deadline) {
            runtime.drain(8);
        }
        Assert.assertTrue(runtime.awaitClosed(deadline));
        runtime.closeAfterDrained();
    }

    /**
     * A RecordCursorFactory proxy that supports the InsertAsSelectOperationImpl close() path
     * (Misc.free(factory)). The fence under test sits in commit(), which never touches the factory,
     * so getCursor()/getMetadata() are never reached.
     */
    private static RecordCursorFactory fakeFactory() {
        return (RecordCursorFactory) Proxy.newProxyInstance(
                RecordCursorFactory.class.getClassLoader(),
                new Class[]{RecordCursorFactory.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                }
        );
    }

    /**
     * A real UpdateOperation used only to carry a TableToken into OperationDispatcher.execute. The
     * dispatcher's apply() is overridden per test to count invocations, so this operation's own apply()
     * never runs -- the fence either refuses before apply() or the test counts the call. A WAL token
     * models the WAL UPDATE/ALTER that reaches applyFenced; a non-WAL token models the table whose busy
     * TableWriter sends the operation to the async-enqueue fallback.
     */
    private static UpdateOperation fakeOperation(boolean isWal) {
        final TableToken token = new TableToken("disp_fence", "disp_fence~1", null, 1, isWal, false, false);
        final ObjList<CharSequence> columns = new ObjList<>();
        columns.add("val");
        return new UpdateOperation(token, 1, 0, 0, columns);
    }

    /**
     * A TableWriterAPI proxy that records commit()/rollback() calls and satisfies createMethod's
     * metadata-version and table-name match checks (so the method is built without recompilation).
     */
    private static TableWriterAPI fakeWriter(TableToken token, AtomicInteger commitCalled, AtomicInteger rollbackCalled) {
        return (TableWriterAPI) Proxy.newProxyInstance(
                TableWriterAPI.class.getClassLoader(),
                new Class[]{TableWriterAPI.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "commitWithRoleFence" -> InvocationHandler.invokeDefault(proxy, method, args);
                    case "commit" -> {
                        commitCalled.incrementAndGet();
                        yield null;
                    }
                    case "rollback" -> {
                        rollbackCalled.incrementAndGet();
                        yield null;
                    }
                    case "getMetadataVersion" -> 7L;
                    case "getTableToken" -> token;
                    case "getMetadata" -> (TableRecordMetadata) Proxy.newProxyInstance(
                            TableRecordMetadata.class.getClassLoader(),
                            new Class[]{TableRecordMetadata.class},
                            (p2, m2, a2) -> switch (m2.getName()) {
                                case "getColumnCount" -> (int) 0;
                                case "close" -> null;
                                default -> throw new UnsupportedOperationException(m2.getName());
                            }
                    );
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                }
        );
    }

    private static WriterSource fixedWriterSource(TableWriterAPI writer) {
        return new WriterSource() {
            @Override
            public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                return writer;
            }

            @Override
            public TableWriterAPI getTableWriterAPI(CharSequence tableName, String lockReason) {
                return writer;
            }
        };
    }

    /**
     * A TableWriterAPI proxy that only needs to satisfy the try-with-resources close() in
     * OperationDispatcher.execute. The fence refuses before apply() in the tests that use it, so no
     * write method is reached; close() is the only call the dispatcher makes on a refused path.
     */
    private static TableWriterAPI noOpWriter() {
        return noOpWriter(new AtomicInteger());
    }

    private static TableWriterAPI noOpWriter(AtomicInteger closeCalled) {
        return (TableWriterAPI) Proxy.newProxyInstance(
                TableWriterAPI.class.getClassLoader(),
                new Class[]{TableWriterAPI.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "close" -> {
                        closeCalled.incrementAndGet();
                        yield null;
                    }
                    case "awaitPublicationReady", "cancelPublicationWait" ->
                            InvocationHandler.invokeDefault(proxy, method, args);
                    default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                }
        );
    }

    private static void failFiberTask() {
        throw new IllegalStateException("role-switch read lock blocks suspension");
    }

    private static void putCsvRows(DirectUtf8Sink csv, int first, int last) {
        for (int i = first; i <= last; i++) {
            csv.put("2024-01-01T00:00:0").put(i).put(".000000Z,").put(i).put('\n');
        }
    }

    private void assertCtasRefusedAfterDemote(long commitsBeforeDemote) throws Exception {
        final AtomicBoolean isDemoted = new AtomicBoolean();
        assertMemoryLeak(() -> {
            try (CairoEngine demotedEngine = buildDemotableEngine(isDemoted)) {
                final SqlExecutionContext ctx = new SqlExecutionContextImpl(demotedEngine, 1).with(AllowAllSecurityContext.INSTANCE);
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        final TableToken token = demotedEngine.getTableTokenIfExists("dst");
                        if (token != null && demotedEngine.getTableSequencerAPI().lastTxn(token) == commitsBeforeDemote) {
                            isDemoted.set(true);
                        }
                        return true;
                    }
                });
                try {
                    final CairoException ex = Assert.assertThrows(
                            CairoException.class,
                            () -> demotedEngine.execute(
                                    """
                                            CREATE BATCH 4 TABLE dst AS (
                                                SELECT CASE WHEN test_latched_counter() THEN x ELSE -1 END x,
                                                    timestamp_sequence('2024-01-01', 1_000_000) ts
                                                FROM long_sequence(10)
                                            ) TIMESTAMP(ts) PARTITION BY DAY WAL
                                            """,
                                    ctx
                            )
                    );
                    assertReadOnlyRefusal(ex);
                    Assert.assertTrue(ex.isReadOnlyAccessRefusal());
                    assertPromotedTableHasOnlyAcceptedRows(demotedEngine, ctx, isDemoted, commitsBeforeDemote, 4 * commitsBeforeDemote);
                } finally {
                    TestLatchedCounterFunctionFactory.reset(null);
                }
            }
        });
    }

    private void assertPromotedTableHasOnlyAcceptedRows(
            CairoEngine demotedEngine,
            SqlExecutionContext ctx,
            AtomicBoolean isDemoted,
            long acceptedCommits,
            long acceptedRows
    ) throws Exception {
        Assert.assertTrue(isDemoted.get());
        Assert.assertEquals(acceptedCommits, demotedEngine.getTableSequencerAPI().lastTxn(demotedEngine.verifyTableName("dst")));
        isDemoted.set(false);
        // the next commit reuses the pooled writer: it must not carry the refused rows
        demotedEngine.execute("INSERT INTO dst (ts, x) VALUES ('2024-01-01T01', 100)", ctx);
        drainWalQueue(demotedEngine);
        assertQuery("SELECT count() row_count, sum(x) total FROM dst")
                .noLeakCheck()
                .withEngine(demotedEngine)
                .withContext(ctx)
                .noRandomAccess()
                .expectSize()
                .returns("row_count\ttotal\n" + (acceptedRows + 1) + '\t' + (acceptedRows * (acceptedRows + 1) / 2 + 100) + '\n');
    }

    private void assertTextImportRefusedAfterDemote(int maxUncommittedRows, long expectedCommits, long expectedRows) throws Exception {
        final AtomicBoolean isDemoted = new AtomicBoolean();
        assertMemoryLeak(() -> {
            try (
                    CairoEngine demotedEngine = buildDemotableEngine(isDemoted);
                    TextLoader loader = new TextLoader(demotedEngine);
                    DirectUtf8Sink csv = new DirectUtf8Sink(1024)
            ) {
                final SqlExecutionContext ctx = new SqlExecutionContextImpl(demotedEngine, 1).with(AllowAllSecurityContext.INSTANCE);
                demotedEngine.execute("CREATE TABLE dst (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", ctx);
                loader.setState(TextLoader.ANALYZE_STRUCTURE);
                loader.configureDestination(new Utf8String("dst"), false, Atomicity.SKIP_ROW, PartitionBy.DAY, null, null);
                loader.configureColumnDelimiter((byte) ',');
                loader.setForceHeaders(true);
                loader.setMaxUncommittedRows(maxUncommittedRows);
                csv.put("ts,x\n");
                putCsvRows(csv, 1, 3);
                loader.parse(csv.lo(), csv.hi(), AllowAllSecurityContext.INSTANCE);
                Assert.assertEquals(expectedCommits, demotedEngine.getTableSequencerAPI().lastTxn(demotedEngine.verifyTableName("dst")));

                isDemoted.set(true);
                csv.clear();
                putCsvRows(csv, 4, 8);
                final CairoException ex = Assert.assertThrows(CairoException.class, () -> {
                    loader.parse(csv.lo(), csv.hi(), AllowAllSecurityContext.INSTANCE);
                    Assert.assertTrue("a batch commit must be refused as the rows arrive", maxUncommittedRows > 8);
                    loader.wrapUp();
                });
                assertReadOnlyRefusal(ex);
                Assert.assertTrue(ex.isReadOnlyAccessRefusal());
                loader.clear();
                assertPromotedTableHasOnlyAcceptedRows(demotedEngine, ctx, isDemoted, expectedCommits, expectedRows);
            }
        });
    }

    private CairoEngine buildDemotableEngine(AtomicBoolean isDemoted) throws Exception {
        return new CairoEngine(new DefaultCairoConfiguration(temp.newFolder().getAbsolutePath())) {
            @Override
            public boolean isReadOnlyMode() {
                return isDemoted.get() || super.isReadOnlyMode();
            }
        };
    }

    /**
     * isReadOnlyMode() returns false on the first call (early-out passes) and true on every
     * subsequent call (the flip happened inside the lock window).
     */
    private CairoEngine buildFlipAfterFirstCallEngine() throws Exception {
        String dir = temp.newFolder().getAbsolutePath();
        CairoConfiguration cfg = new DefaultCairoConfiguration(dir);
        final AtomicInteger callCount = new AtomicInteger(0);
        return new CairoEngine(cfg, false) {
            @Override
            public boolean isReadOnlyMode() {
                int n = callCount.incrementAndGet();
                return n >= 2;
            }
        };
    }

    /**
     * Engine for the dispatcher fence: isReadOnlyMode() returns false on the first call (the eager
     * getTableWriterAPI gate passes, the writer is acquired as PRIMARY) and true on every subsequent
     * call (the flip happened inside the lock window). getTableWriterAPI returns a fake writer so no
     * real table is needed.
     */
    private CairoEngine buildFlipAfterFirstCallWriterEngine() throws Exception {
        String dir = temp.newFolder().getAbsolutePath();
        CairoConfiguration cfg = new DefaultCairoConfiguration(dir);
        final AtomicInteger callCount = new AtomicInteger(0);
        return new CairoEngine(cfg, false) {
            @Override
            public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                return noOpWriter();
            }

            @Override
            public boolean isReadOnlyMode() {
                return callCount.incrementAndGet() >= 2;
            }
        };
    }

    /**
     * Engine whose writer acquire always throws EntryUnavailableException, the busy condition that routes
     * OperationDispatcher.execute into its catch branch: every pooled WAL writer of a WAL table is in
     * use, or another thread holds the TableWriter of a non-WAL table. The isReadOnlyMode() flag is fixed
     * to {@code readOnly} so the fallback's re-check either refuses (read-only) or proceeds (primary).
     * getWriterOrPublishCommand counts each command in {@code publishedCommands} and returns null, as the
     * writer pool does when it queues the command on a busy writer.
     */
    private CairoEngine buildPoolExhaustedWriterEngine(boolean readOnly, AtomicInteger publishedCommands) throws Exception {
        String dir = temp.newFolder().getAbsolutePath();
        CairoConfiguration cfg = new DefaultCairoConfiguration(dir);
        return new CairoEngine(cfg, false) {
            @Override
            public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                throw EntryUnavailableException.instance("pool size exceeded");
            }

            @Override
            public TableWriter getWriterOrPublishCommand(TableToken tableToken, AsyncWriterCommand asyncWriterCommand) {
                publishedCommands.incrementAndGet();
                return null;
            }

            @Override
            public boolean isReadOnlyMode() {
                return readOnly;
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

    private CairoEngine buildPrimaryWriterEngine() throws Exception {
        String dir = temp.newFolder().getAbsolutePath();
        CairoConfiguration cfg = new DefaultCairoConfiguration(dir);
        return new CairoEngine(cfg, false) {
            @Override
            public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                return noOpWriter();
            }

            @Override
            public boolean isReadOnlyMode() {
                return false;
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

    private CairoEngine buildReadOnlyWriterEngine() throws Exception {
        String dir = temp.newFolder().getAbsolutePath();
        CairoConfiguration cfg = new DefaultCairoConfiguration(dir);
        return new CairoEngine(cfg, false) {
            @Override
            public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                return noOpWriter();
            }

            @Override
            public boolean isReadOnlyMode() {
                return true;
            }
        };
    }
}
