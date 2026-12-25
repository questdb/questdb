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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.pool.WriterSource;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AsyncWriterCommand;
import io.questdb.cairo.sql.InsertMethod;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.wal.DefaultWalListener;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.http.processors.LineHttpTudCache;
import io.questdb.cutlass.line.tcp.DefaultColumnTypes;
import io.questdb.cutlass.line.tcp.LineTcpParser;
import io.questdb.cutlass.line.tcp.SymbolCache;
import io.questdb.cutlass.line.tcp.WalTableUpdateDetails;
import io.questdb.cutlass.line.udp.DefaultLineUdpReceiverConfiguration;
import io.questdb.cutlass.line.udp.LineUdpLexer;
import io.questdb.cutlass.line.udp.LineUdpParserImpl;
import io.questdb.cutlass.qwp.server.QwpTudCache;
import io.questdb.cutlass.text.Atomicity;
import io.questdb.cutlass.text.TextLoader;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.ops.AbstractOperation;
import io.questdb.griffin.engine.ops.CreateTableOperationImpl;
import io.questdb.griffin.engine.ops.InsertAsSelectOperationImpl;
import io.questdb.griffin.engine.ops.InsertOperationImpl;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.griffin.engine.ops.OperationDispatcher;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.mp.SCSequence;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberRuntimeState;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.Unsafe;
import io.questdb.std.WeakClosableObjectPool;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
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
 * an unreplicated txn and return HTTP 200.
 * <p>
 * The /exec path checks ReadOnlyStatementGate before compiling, but that gate read is check-then-act:
 * the writer is acquired while the node is still PRIMARY, the rows are appended into its in-memory
 * buffer (the SELECT pump for INSERT ... SELECT can run arbitrarily long), and InsertMethod.commit()
 * externalizes them. INSERT ... SELECT, CREATE TABLE AS SELECT and text import also commit full batches
 * while they copy, through CairoEngine.commitCopiedRows(), which holds the same lock for each commit.
 * <p>
 * RED state (before the fix): commit() called writer.commit() unconditionally; a flip between the gate
 * read and commit() acknowledged an unreplicated write. The tests assert writer.commit() is NOT called
 * and an authorization error is thrown -- both fail before the fix.
 * <p>
 * GREEN state (after the fix): the early-out, the in-lock re-check, and the rollback-on-refusal refuse
 * the commit; writer.commit() is never called and the buffered rows are rolled back.
 */
public class InsertCommitDemoteFenceTest extends AbstractCairoTest {
    private static final String CTAS = "CREATE BATCH 2 TABLE t AS (SELECT x::TIMESTAMP ts, x id FROM long_sequence(%d)) TIMESTAMP(ts) PARTITION BY DAY WAL";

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
     * A caller that runs a whole CREATE TABLE AS SELECT under the role-switch read lock, as /exec and pg-wire do, was
     * admitted with all its batches. A managed demote closes writes before it waits for that lock: the statement
     * must still finish, or a part of it would stay.
     */
    @Test
    public void testCopiedRowsCommitUnderHeldLock() throws Exception {
        assertMemoryLeak(() -> {
            // The flip comes after the first batch, or before the statement creates its table.
            for (boolean isFlippedBeforeCreate : new boolean[]{false, true}) {
                try (FlippingEngine flippingEngine = new FlippingEngine(temp.newFolder().getAbsolutePath())) {
                    final SqlExecutionContext context = TestUtils.createSqlExecutionCtx(flippingEngine);
                    final Lock lock = flippingEngine.getRoleSwitchReadLock();
                    lock.lock();
                    try {
                        flippingEngine.isFlipArmed = true;
                        flippingEngine.isReadOnly = isFlippedBeforeCreate;
                        flippingEngine.execute(String.format(CTAS, 5), context);
                    } finally {
                        lock.unlock();
                    }
                    Assert.assertTrue(flippingEngine.isReadOnly);
                    Assert.assertEquals(3, flippingEngine.getTableSequencerAPI().lastTxn(flippingEngine.verifyTableName("t")));
                    assertIds(flippingEngine, context, 5);
                }
            }
        });
    }

    /**
     * Every batch and the last commit check the role under the role-switch read lock, and release it: a demote
     * waits for one commit, not for the statement.
     */
    @Test
    public void testCopiedRowsHoldLockForOneCommit() throws Exception {
        assertMemoryLeak(() -> {
            for (CopyStatement statement : CopyStatement.ALL) {
                try (FlippingEngine flippingEngine = new FlippingEngine(temp.newFolder().getAbsolutePath())) {
                    final SqlExecutionContext context = TestUtils.createSqlExecutionCtx(flippingEngine);
                    statement.create(flippingEngine, context);
                    statement.run(flippingEngine, context, 5);
                    // two batches and the last commit
                    Assert.assertEquals(statement.name, 3, flippingEngine.commitCount);
                    Assert.assertEquals(statement.name, 3, flippingEngine.fencedCommitCount);
                    Assert.assertEquals(statement.name, 0, flippingEngine.getRoleSwitchReadLockCount());
                    assertIds(flippingEngine, context, 5);
                }
            }
        });
    }

    /**
     * A replica fills a temporary non-WAL table to export parquet, so the create of one, and the commits of the rows
     * copied into it, pass on a read-only node.
     */
    @Test
    public void testCopiedRowsOfNonWalTableCommitOnReadOnlyNode() throws Exception {
        assertMemoryLeak(() -> {
            try (FlippingEngine flippingEngine = new FlippingEngine(temp.newFolder().getAbsolutePath())) {
                final SqlExecutionContext context = TestUtils.createSqlExecutionCtx(flippingEngine);
                flippingEngine.isReadOnly = true;
                try (
                        SqlCompiler compiler = flippingEngine.getSqlCompiler();
                        Operation op = compiler.compile(String.format(CTAS, 5).replace(" WAL", " BYPASS WAL"), context).getOperation()
                ) {
                    ((CreateTableOperationImpl) op).setTableKind(TableUtils.TABLE_KIND_TEMP_PARQUET_EXPORT);
                    try (OperationFuture future = op.execute(context, null)) {
                        future.await();
                    }
                }
                assertIds(flippingEngine, context, 5);
            }
        });
    }

    /**
     * The role flips right after a statement or an import has committed its first batch. That batch stays, and
     * neither a later batch nor the last commit adds a transaction.
     */
    @Test
    public void testCopiedRowsRefusedAfterFlipBetweenBatches() throws Exception {
        assertMemoryLeak(() -> {
            for (CopyStatement statement : CopyStatement.ALL) {
                // 5 rows: the second batch is refused; 3 rows: the last commit is.
                for (int rowCount : new int[]{5, 3}) {
                    final String message = statement.name + ", rows=" + rowCount;
                    try (FlippingEngine flippingEngine = new FlippingEngine(temp.newFolder().getAbsolutePath())) {
                        final SqlExecutionContext context = TestUtils.createSqlExecutionCtx(flippingEngine);
                        statement.create(flippingEngine, context);
                        flippingEngine.isFlipArmed = true;
                        try {
                            statement.run(flippingEngine, context, rowCount);
                            Assert.fail(message + ": rows committed after the flip");
                        } catch (CairoException e) {
                            assertReadOnlyRefusal(e);
                        }
                        Assert.assertEquals(message, 1, flippingEngine.commitCount);
                        Assert.assertEquals(message, 0, flippingEngine.getRoleSwitchReadLockCount());
                        Assert.assertEquals(message, 0, flippingEngine.getBusyWalWriterCount());
                        if (statement.isCreate) {
                            // The failed create removes its table, where the engine lets it.
                            Assert.assertNull(message, flippingEngine.getTableTokenIfExists("t"));
                        } else {
                            Assert.assertEquals(message, 1, flippingEngine.getTableSequencerAPI().lastTxn(flippingEngine.verifyTableName("t")));
                            assertIds(flippingEngine, context, 2);
                        }
                    }
                }
            }
        });
    }

    /**
     * The flip follows the batch that has stored the last row. Nothing is left to commit, so a create and an import
     * report the success that they are.
     */
    @Test
    public void testCopiedRowsSucceedWhenFlipFollowsLastRow() throws Exception {
        assertMemoryLeak(() -> {
            for (CopyStatement statement : CopyStatement.ALL) {
                if (statement.isCreate || statement.isImport) {
                    try (FlippingEngine flippingEngine = new FlippingEngine(temp.newFolder().getAbsolutePath())) {
                        final SqlExecutionContext context = TestUtils.createSqlExecutionCtx(flippingEngine);
                        statement.create(flippingEngine, context);
                        flippingEngine.isFlipArmed = true;
                        statement.run(flippingEngine, context, 2);
                        Assert.assertTrue(statement.name, flippingEngine.isReadOnly);
                        assertIds(flippingEngine, context, 2);
                    }
                }
            }
        });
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
                        flipEngine, token, fakeFactory(), null, 7L, -1, 0, 0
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
                        primaryEngine, token, fakeFactory(), null, 7L, -1, 0, 0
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

    /**
     * A client's write creates its table, or adds a column to one, before it takes a writer or commits. On a node that
     * became a replica both must be refused as the rows are, and leave nothing: the primary doesn't know the table, and
     * its name and its log would differ from the primary's.
     */
    @Test
    public void testNewTablesAndColumnsRefusedOnReadOnlyNode() throws Exception {
        assertMemoryLeak(() -> {
            final ObjObjHashMap<String, TableCreator> creators = new ObjObjHashMap<>();
            creators.put("import, WAL", (engine, _) -> importInto(engine, true, false));
            creators.put("import, non-WAL", (engine, _) -> importInto(engine, false, false));
            creators.put("create as select, WAL", (engine, context) -> engine.execute(String.format(CTAS, 1), context));
            creators.put("create as select, non-WAL", (engine, context) -> engine.execute(String.format(CTAS, 1).replace(" WAL", " BYPASS WAL"), context));
            creators.put("ILP over HTTP", (engine, _) -> writeOverIlpHttp(engine));
            creators.put("ILP over UDP", (engine, _) -> writeOverIlpUdp(engine));
            creators.put("QWP", (engine, _) -> {
                try (QwpTudCache cache = newQwpTudCache(engine)) {
                    cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, new Utf8String("t"), new ObjList<>(), null, 10);
                }
            });
            for (ObjObjHashMap.Entry<String, TableCreator> creator : creators) {
                for (boolean isReadOnly : new boolean[]{true, false}) {
                    try (FlippingEngine flippingEngine = new FlippingEngine(temp.newFolder().getAbsolutePath())) {
                        final SqlExecutionContext context = TestUtils.createSqlExecutionCtx(flippingEngine);
                        flippingEngine.isReadOnly = isReadOnly;
                        try {
                            creator.value.create(flippingEngine, context);
                            // the UDP receiver has no peer to answer
                            Assert.assertTrue(creator.key, !isReadOnly || creator.key.equals("ILP over UDP"));
                        } catch (CairoException e) {
                            Assert.assertTrue(creator.key, isReadOnly);
                            assertReadOnlyRefusal(e);
                        }
                        Assert.assertEquals(creator.key, 0, flippingEngine.getRoleSwitchReadLockCount());
                        Assert.assertEquals(creator.key + ", creates without the lock", 0, flippingEngine.unfencedChangeCount);
                        final ObjHashSet<TableToken> tokens = new ObjHashSet<>();
                        flippingEngine.getTableTokens(tokens, false);
                        Assert.assertEquals(creator.key + ", tables", isReadOnly ? 0 : 1, tokens.size());
                        try (var files = Files.list(Path.of(flippingEngine.getConfiguration().getDbRoot()))) {
                            Assert.assertEquals(creator.key + ", directories", isReadOnly ? 0 : 1, files.filter(f -> f.getFileName().toString().startsWith("t~") || f.getFileName().toString().equals("t")).count());
                        }
                    }
                }
            }

            // An import that replaces a table must not drop it either.
            for (boolean isWal : new boolean[]{false, true}) {
                try (FlippingEngine flippingEngine = new FlippingEngine(temp.newFolder().getAbsolutePath())) {
                    final SqlExecutionContext context = TestUtils.createSqlExecutionCtx(flippingEngine);
                    importInto(flippingEngine, isWal, false);
                    final TableToken token = flippingEngine.verifyTableName("t");
                    flippingEngine.isReadOnly = true;
                    try {
                        importInto(flippingEngine, isWal, true);
                        Assert.fail("the import replaced a table of a read-only node");
                    } catch (CairoException e) {
                        assertReadOnlyRefusal(e);
                    }
                    Assert.assertEquals(token, flippingEngine.verifyTableName("t"));
                    assertIds(flippingEngine, context, 1);
                }
            }

            try (FlippingEngine flippingEngine = new FlippingEngine(temp.newFolder().getAbsolutePath())) {
                flippingEngine.execute("CREATE TABLE t (ts TIMESTAMP, id LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", TestUtils.createSqlExecutionCtx(flippingEngine));
                try (QwpTudCache cache = newQwpTudCache(flippingEngine)) {
                    final WalTableUpdateDetails details = cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, new Utf8String("t"), null, null, 10);
                    flippingEngine.isReadOnly = true;
                    try {
                        details.addColumn("c", ColumnType.LONG, AllowAllSecurityContext.INSTANCE);
                        Assert.fail("the table of a read-only node got a column");
                    } catch (CairoException e) {
                        assertReadOnlyRefusal(e);
                    }
                    final TableToken token = flippingEngine.verifyTableName("t");
                    Assert.assertEquals(0, flippingEngine.getTableSequencerAPI().lastTxn(token));
                    flippingEngine.isReadOnly = false;
                    flippingEngine.unfencedChangeCount = 0;
                    details.addColumn("c", ColumnType.LONG, AllowAllSecurityContext.INSTANCE);
                    Assert.assertEquals(0, flippingEngine.unfencedChangeCount);
                    Assert.assertEquals(1, flippingEngine.getTableSequencerAPI().lastTxn(token));
                }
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

    @Test
    public void testTryAcquirePrimaryWriteLockFailsFastWithoutBlockingWhenAdmissionClosedOrWriterPending() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();

                // Steady state: non-reentrant acquire succeeds and increments count.
                Assert.assertFalse(primaryEngine.isRoleSwitchPrimaryWriteAdmissionClosed());
                final AtomicBoolean writerAcquired = new AtomicBoolean();
                final Thread writer = new Thread(() -> {
                    writeLock.lock();
                    try {
                        writerAcquired.set(true);
                    } finally {
                        writeLock.unlock();
                    }
                }, "primary-write-gate-writer");
                writer.setDaemon(true);
                Assert.assertTrue(primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock());
                try {
                    Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());
                    // Reentrant acquire succeeds even after admission is closed and a writer is pending.
                    primaryEngine.closeRoleSwitchPrimaryWriteAdmission();
                    Assert.assertTrue(primaryEngine.isRoleSwitchPrimaryWriteAdmissionClosed());
                    Assert.assertTrue(primaryEngine.isRoleSwitchWaitingForCurrentReadHold());
                    Assert.assertTrue(primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock());
                    readLock.unlock();
                    Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());

                    // Start a pending writer; a separate thread must fail fast (never block on writerGate).
                    writer.start();
                    awaitThreadWaiting(writer);

                    final AtomicBoolean otherAcquired = new AtomicBoolean(true);
                    final Thread other = new Thread(() -> otherAcquired.set(primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock()),
                            "primary-write-gate-non-reentrant");
                    other.setDaemon(true);
                    other.start();
                    other.join(TimeUnit.SECONDS.toMillis(5));
                    Assert.assertFalse("non-reentrant primary write must fail fast without blocking", other.isAlive());
                    Assert.assertFalse("non-reentrant primary write must return false while draining", otherAcquired.get());
                    Assert.assertFalse("writer must still be waiting on our active read hold", writerAcquired.get());

                    // Even while the writer is queued, our reentrant hold succeeds.
                    Assert.assertTrue(primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock());
                    readLock.unlock();
                } finally {
                    readLock.unlock();
                }

                writer.join(TimeUnit.SECONDS.toMillis(5));
                Assert.assertFalse("writer must complete once read hold releases", writer.isAlive());
                Assert.assertTrue("writer must have acquired writeLock", writerAcquired.get());

                // After release, admission stays closed until explicitly reopened.
                Assert.assertFalse(primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock());
                primaryEngine.openRoleSwitchPrimaryWriteAdmission();
                Assert.assertFalse(primaryEngine.isRoleSwitchPrimaryWriteAdmissionClosed());
                Assert.assertTrue(primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock());
                readLock.unlock();
                Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
            }
        });
    }

    @Test
    public void testTryAcquirePrimaryWriteLockBreaksThreeThreadMonitorInversionDeadlock() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                final Object domainMonitor = new Object();

                final CountDownLatch aHoldsRead = new CountDownLatch(1);
                final CountDownLatch bHoldsMonitor = new CountDownLatch(1);
                final CountDownLatch demotePending = new CountDownLatch(1);
                final AtomicBoolean aCompletedNested = new AtomicBoolean();
                final AtomicBoolean bFailedFast = new AtomicBoolean();
                final AtomicBoolean cAcquiredWrite = new AtomicBoolean();
                final AtomicReference<Throwable> threadErr = new AtomicReference<>();

                // Thread A: acquires primary write lock first, then enters domainMonitor + nested primary write lock.
                final Thread threadA = new Thread(() -> {
                    try {
                        Assert.assertTrue(primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock());
                        try {
                            aHoldsRead.countDown();
                            Assert.assertTrue(bHoldsMonitor.await(10, TimeUnit.SECONDS));
                            Assert.assertTrue(demotePending.await(10, TimeUnit.SECONDS));
                            synchronized (domainMonitor) {
                                Assert.assertTrue(
                                        "reentrant primary write inside draining hold must succeed",
                                        primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock()
                                );
                                try {
                                    aCompletedNested.set(true);
                                } finally {
                                    readLock.unlock();
                                }
                            }
                        } finally {
                            readLock.unlock();
                        }
                    } catch (Throwable t) {
                        threadErr.compareAndSet(null, t);
                    }
                }, "thread-a-ddl");

                // Thread B: acquires domainMonitor first, then tries non-reentrant primary write lock.
                final Thread threadB = new Thread(() -> {
                    try {
                        Assert.assertTrue(aHoldsRead.await(10, TimeUnit.SECONDS));
                        synchronized (domainMonitor) {
                            bHoldsMonitor.countDown();
                            Assert.assertTrue(demotePending.await(10, TimeUnit.SECONDS));
                            if (!primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock()) {
                                bFailedFast.set(true);
                            } else {
                                readLock.unlock();
                            }
                        }
                    } catch (Throwable t) {
                        threadErr.compareAndSet(null, t);
                    }
                }, "thread-b-acl");

                // Thread C: closes primary write admission and acquires writeLock.
                final Thread threadC = new Thread(() -> {
                    try {
                        Assert.assertTrue(aHoldsRead.await(10, TimeUnit.SECONDS));
                        Assert.assertTrue(bHoldsMonitor.await(10, TimeUnit.SECONDS));
                        primaryEngine.closeRoleSwitchPrimaryWriteAdmission();
                        demotePending.countDown();
                        if (writeLock.tryLock(10, TimeUnit.SECONDS)) {
                            try {
                                cAcquiredWrite.set(true);
                            } finally {
                                writeLock.unlock();
                            }
                        }
                    } catch (Throwable t) {
                        threadErr.compareAndSet(null, t);
                    }
                }, "thread-c-demote");

                threadA.start();
                threadB.start();
                threadC.start();

                threadA.join(TimeUnit.SECONDS.toMillis(10));
                threadB.join(TimeUnit.SECONDS.toMillis(10));
                threadC.join(TimeUnit.SECONDS.toMillis(10));

                Assert.assertNull(threadErr.get());
                Assert.assertFalse("thread A must not deadlock", threadA.isAlive());
                Assert.assertFalse("thread B must not deadlock", threadB.isAlive());
                Assert.assertFalse("thread C must not deadlock", threadC.isAlive());
                Assert.assertTrue("thread B must fail fast and release monitor", bFailedFast.get());
                Assert.assertTrue("thread A must complete nested primary write", aCompletedNested.get());
                Assert.assertTrue("thread C must acquire write lock cleanly", cAcquiredWrite.get());
                Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
            }
        });
    }

    @Test
    public void testTryAcquirePrimaryWriteLockRestoresFiberMode() throws Exception {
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
                        Assert.assertTrue(primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock());
                        try {
                            Assert.assertEquals(SuspensionScope.Mode.BLOCKING, SuspensionScope.getMode());
                            Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());
                            Assert.assertTrue(primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock());
                            try {
                                Assert.assertEquals(1, primaryEngine.getRoleSwitchReadLockCount());
                            } finally {
                                readLock.unlock();
                            }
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
    public void testTryAcquirePrimaryWriteLockFailsFastOnPendingWriterAndActiveWriteLockWithOpenAdmission() throws Exception {
        assertMemoryLeak(() -> {
            try (CairoEngine primaryEngine = buildPrimaryEngine()) {
                final Lock readLock = primaryEngine.getRoleSwitchReadLock();
                final Lock writeLock = primaryEngine.getRoleSwitchWriteLock();
                Assert.assertFalse("admission must stay open for this test", primaryEngine.isRoleSwitchPrimaryWriteAdmissionClosed());

                // Phase 1: pending writer queued behind an active read hold with admission OPEN.
                final AtomicBoolean writerAcquired = new AtomicBoolean();
                final CountDownLatch writerHoldsLock = new CountDownLatch(1);
                final CountDownLatch releaseWriter = new CountDownLatch(1);
                final Thread writer = new Thread(() -> {
                    writeLock.lock();
                    try {
                        writerAcquired.set(true);
                        writerHoldsLock.countDown();
                        try {
                            releaseWriter.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException ignored) {
                            Thread.currentThread().interrupt();
                        }
                    } finally {
                        writeLock.unlock();
                    }
                }, "open-admission-pending-writer");
                writer.setDaemon(true);

                Assert.assertTrue(primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock());
                try {
                    writer.start();
                    awaitThreadWaiting(writer);
                    Assert.assertFalse("admission is still open", primaryEngine.isRoleSwitchPrimaryWriteAdmissionClosed());
                    Assert.assertTrue("current read holder must see pending writer", primaryEngine.isRoleSwitchWaitingForCurrentReadHold());

                    final AtomicBoolean nonReentrantWhilePending = new AtomicBoolean(true);
                    final Thread probePending = new Thread(
                            () -> nonReentrantWhilePending.set(primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock()),
                            "probe-pending-writer"
                    );
                    probePending.setDaemon(true);
                    probePending.start();
                    probePending.join(TimeUnit.SECONDS.toMillis(5));
                    Assert.assertFalse("non-reentrant probe must not block on pending writer", probePending.isAlive());
                    Assert.assertFalse("must refuse fast on pendingWriterCount != 0 even when admission is open", nonReentrantWhilePending.get());
                } finally {
                    readLock.unlock();
                }

                // Phase 2: write lock actively held with admission OPEN.
                Assert.assertTrue("writer must acquire writeLock after read release", writerHoldsLock.await(5, TimeUnit.SECONDS));
                Assert.assertTrue(writerAcquired.get());
                Assert.assertFalse("admission is still open", primaryEngine.isRoleSwitchPrimaryWriteAdmissionClosed());
                final AtomicBoolean nonReentrantWhileHeld = new AtomicBoolean(true);
                final Thread probeHeld = new Thread(
                        () -> nonReentrantWhileHeld.set(primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock()),
                        "probe-active-write-lock"
                );
                probeHeld.setDaemon(true);
                probeHeld.start();
                probeHeld.join(TimeUnit.SECONDS.toMillis(5));
                Assert.assertFalse("non-reentrant probe must not block on active writeLock", probeHeld.isAlive());
                Assert.assertFalse("must refuse fast on stampedLock.isWriteLocked() even when admission is open", nonReentrantWhileHeld.get());

                releaseWriter.countDown();
                writer.join(TimeUnit.SECONDS.toMillis(5));
                Assert.assertFalse(writer.isAlive());

                // Phase 3: write-lock downgrade succeeds even when admission is closed, and balances unlock cleanly.
                writeLock.lock();
                try {
                    primaryEngine.closeRoleSwitchPrimaryWriteAdmission();
                    Assert.assertTrue(
                            "write-lock holder downgrade must succeed even with closed admission",
                            primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock()
                    );
                    try {
                        Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
                        Assert.assertFalse(
                                "downgraded write-lock holder must not trigger reader bailout",
                                primaryEngine.isRoleSwitchWaitingForCurrentReadHold()
                        );
                    } finally {
                        readLock.unlock();
                    }
                } finally {
                    writeLock.unlock();
                }

                primaryEngine.openRoleSwitchPrimaryWriteAdmission();
                Assert.assertTrue(primaryEngine.tryAcquireRoleSwitchPrimaryWriteLock());
                readLock.unlock();
                Assert.assertEquals(0, primaryEngine.getRoleSwitchReadLockCount());
            }
        });
    }

    @Test
    public void testClosedPrimaryWriteAdmissionWhileWritableRefusesDmlAndDdlWithoutBlocking() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_closed_gate (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE t_closed_wal (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            // Close primary write admission WITHOUT flipping isReadOnlyMode() (simulates the demote drain window).
            engine.closeRoleSwitchPrimaryWriteAdmission();
            try {
                Assert.assertFalse("engine is still writable during drain window", engine.isReadOnlyMode());
                Assert.assertTrue(engine.isRoleSwitchPrimaryWriteAdmissionClosed());

                // 1. InsertOperationImpl (plain INSERT) refuses immediately and rolls back writer.
                try {
                    execute("INSERT INTO t_closed_gate VALUES (1, '2025-01-01T00:00:00.000000Z')");
                    Assert.fail("plain INSERT must refuse immediately when primary write admission is closed");
                } catch (CairoException expected) {
                    assertReadOnlyRefusal(expected);
                }

                // 2. InsertAsSelectOperationImpl refuses immediately and rolls back writer.
                try {
                    execute("INSERT INTO t_closed_gate SELECT 2, '2025-01-01T00:00:01.000000Z'");
                    Assert.fail("INSERT AS SELECT must refuse immediately when primary write admission is closed");
                } catch (CairoException expected) {
                    assertReadOnlyRefusal(expected);
                }

                // 3. OperationDispatcher.applyFenced (ALTER TABLE) refuses immediately.
                try {
                    execute("ALTER TABLE t_closed_gate ADD COLUMN y LONG");
                    Assert.fail("ALTER TABLE must refuse immediately when primary write admission is closed");
                } catch (CairoException expected) {
                    assertReadOnlyRefusal(expected);
                }

                // 4. SqlCompilerImpl TRUNCATE (WAL) refuses immediately.
                try {
                    execute("TRUNCATE TABLE t_closed_wal");
                    Assert.fail("TRUNCATE TABLE must refuse immediately when primary write admission is closed");
                } catch (CairoException expected) {
                    assertReadOnlyRefusal(expected);
                }

                // 5. SqlCompilerImpl SET TYPE refuses immediately.
                try {
                    execute("ALTER TABLE t_closed_wal SET TYPE BYPASS WAL");
                    Assert.fail("SET TYPE must refuse immediately when primary write admission is closed");
                } catch (CairoException expected) {
                    assertReadOnlyRefusal(expected);
                } catch (io.questdb.griffin.SqlException expected) {
                    Assert.assertTrue(
                            "expected read-only refusal, got: " + expected.getMessage(),
                            expected.getMessage().contains("replica access is read-only")
                    );
                }
            } finally {
                engine.openRoleSwitchPrimaryWriteAdmission();
            }

            // Reopen admission and verify no writer or read-lock leak occurred.
            Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
            execute("INSERT INTO t_closed_gate VALUES (42, '2025-01-01T00:00:02.000000Z')");
            execute("ALTER TABLE t_closed_gate ADD COLUMN y LONG");
            Assert.assertEquals(0, engine.getRoleSwitchReadLockCount());
        });
    }

    private void assertIds(FlippingEngine engine, SqlExecutionContext context, int rowCount) throws Exception {
        // The WAL apply of a replica writes too, but the base engine has no replica: open it again.
        engine.isReadOnly = false;
        TestUtils.drainWalQueue(engine);
        final StringBuilder expected = new StringBuilder("id\n");
        for (int id = 1; id <= rowCount; id++) {
            expected.append(id).append('\n');
        }
        assertQuery("SELECT id FROM t").withEngine(engine).withContext(context).noLeakCheck().expectSize().returns(expected);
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
        return (TableWriterAPI) Proxy.newProxyInstance(
                TableWriterAPI.class.getClassLoader(),
                new Class[]{TableWriterAPI.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException(method.getName() + " not stubbed");
                }
        );
    }

    private static void importInto(CairoEngine engine, boolean isWal, boolean isOverwrite) throws Exception {
        final String csv = "ts,id\n1970-01-01T00:00:00.000001Z,1\n";
        final long lo = TestUtils.toMemory(csv);
        try (TextLoader loader = new TextLoader(engine)) {
            loader.configureDestination(
                    new Utf8String("t"),
                    isOverwrite,
                    Atomicity.SKIP_ALL,
                    isWal ? PartitionBy.DAY : PartitionBy.NONE,
                    isWal ? new Utf8String("ts") : null,
                    null
            );
            loader.setState(TextLoader.ANALYZE_STRUCTURE);
            loader.setForceHeaders(true);
            loader.parse(lo, lo + csv.length(), AllowAllSecurityContext.INSTANCE);
            loader.wrapUp();
        } finally {
            Unsafe.free(lo, csv.length(), MemoryTag.NATIVE_DEFAULT);
        }
        Assert.assertEquals(isWal, engine.verifyTableName("t").isWal());
    }

    private static QwpTudCache newQwpTudCache(CairoEngine engine) {
        return new QwpTudCache(engine, true, true, new DefaultColumnTypes(newLineConfiguration(engine)), PartitionBy.DAY);
    }

    private static LineHttpProcessorConfiguration newLineConfiguration(CairoEngine engine) {
        return new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(engine.getConfiguration());
    }

    private static void writeOverIlpHttp(CairoEngine engine) throws Exception {
        final LineHttpProcessorConfiguration lineConfig = newLineConfiguration(engine);
        final String line = "t id=1i 1000\n";
        final long lo = TestUtils.toMemory(line);
        try (
                LineTcpParser parser = new LineTcpParser();
                WeakClosableObjectPool<SymbolCache> symbolCachePool = new WeakClosableObjectPool<>(
                        () -> new SymbolCache(lineConfig.getMicrosecondClock(), lineConfig.getSymbolCacheWaitUsBeforeReload()),
                        5
                );
                LineHttpTudCache cache = new LineHttpTudCache(engine, true, true, new DefaultColumnTypes(lineConfig), PartitionBy.DAY)
        ) {
            Assert.assertEquals(LineTcpParser.ParseResult.MEASUREMENT_COMPLETE, parser.of(lo).parseMeasurement(lo + line.length()));
            cache.getTableUpdateDetails(AllowAllSecurityContext.INSTANCE, parser, symbolCachePool);
        } finally {
            Unsafe.free(lo, line.length(), MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void writeOverIlpUdp(CairoEngine engine) {
        final String line = "t id=1i 1000\n";
        final long lo = TestUtils.toMemory(line);
        try (
                LineUdpParserImpl parser = new LineUdpParserImpl(engine, new DefaultLineUdpReceiverConfiguration());
                LineUdpLexer lexer = new LineUdpLexer(4096)
        ) {
            lexer.withParser(parser);
            lexer.parse(lo, lo + line.length());
            lexer.parseLast();
            parser.commitAll();
        } finally {
            Unsafe.free(lo, line.length(), MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static void failFiberTask() {
        throw new IllegalStateException("role-switch read lock blocks suspension");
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

    @FunctionalInterface
    private interface TableCreator {
        void create(CairoEngine engine, SqlExecutionContext context) throws Exception;
    }

    /**
     * A statement or an import that copies rows (x::TIMESTAMP, x) into the WAL table t, two rows per batch.
     */
    private static class CopyStatement {
        private static final List<CopyStatement> ALL = List.of(
                new CopyStatement("timestamp", "TIMESTAMP", "INSERT BATCH 2 INTO t SELECT x::TIMESTAMP, x FROM long_sequence(%d)", false),
                new CopyStatement("converted timestamp", "TIMESTAMP_NS", "INSERT BATCH 2 INTO t SELECT x::TIMESTAMP, x FROM long_sequence(%d)", false),
                new CopyStatement("string", "TIMESTAMP", "INSERT BATCH 2 INTO t SELECT x::TIMESTAMP::STRING, x FROM long_sequence(%d)", false),
                new CopyStatement("varchar", "TIMESTAMP", "INSERT BATCH 2 INTO t SELECT x::TIMESTAMP::VARCHAR, x FROM long_sequence(%d)", false),
                new CopyStatement("create", null, CTAS, false),
                new CopyStatement("import", "TIMESTAMP", null, true)
        );
        private final boolean isCreate;
        private final boolean isImport;
        private final String name;
        private final String sql;
        private final String timestampType;

        private CopyStatement(String name, String timestampType, String sql, boolean isImport) {
            this.name = name;
            this.timestampType = timestampType;
            this.sql = sql;
            this.isImport = isImport;
            this.isCreate = timestampType == null;
        }

        private void create(CairoEngine engine, SqlExecutionContext context) throws Exception {
            if (!isCreate) {
                engine.execute("CREATE TABLE t (ts " + timestampType + ", id LONG) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            }
        }

        private void run(CairoEngine engine, SqlExecutionContext context, int rowCount) throws Exception {
            if (!isImport) {
                engine.execute(String.format(sql, rowCount), context);
                return;
            }
            final StringBuilder csv = new StringBuilder("ts,id\n");
            for (int id = 1; id <= rowCount; id++) {
                csv.append("1970-01-01T00:00:00.00000").append(id).append("Z,").append(id).append('\n');
            }
            final long lo = TestUtils.toMemory(csv);
            try (TextLoader loader = new TextLoader(engine)) {
                loader.configureDestination(new Utf8String("t"), false, Atomicity.SKIP_ALL, PartitionBy.DAY, null, null);
                loader.setState(TextLoader.ANALYZE_STRUCTURE);
                loader.setForceHeaders(true);
                loader.setMaxUncommittedRows(2);
                loader.parse(lo, lo + csv.length(), context.getSecurityContext());
                loader.wrapUp();
            } finally {
                Unsafe.free(lo, csv.length(), MemoryTag.NATIVE_DEFAULT);
            }
        }
    }

    /**
     * Counts the data transactions that WAL tables commit, and the creates and schema changes of WAL tables that run
     * without the role-switch lock. When armed, the node turns read-only right after the first
     * one, while its commit still runs, as a managed demote closes writes.
     */
    private static class FlippingEngine extends CairoEngine {
        private int commitCount;
        private int fencedCommitCount;
        private boolean isCheckedUnderLock;
        private boolean isFlipArmed;
        private boolean isReadOnly;
        private int unfencedChangeCount;

        private FlippingEngine(String root) {
            super(new DefaultCairoConfiguration(root) {
                @Override
                public boolean getWalEnabledDefault() {
                    return true;
                }
            });
            setWalListener(new DefaultWalListener() {
                @Override
                public void dataTxnCommitted(TableToken tableToken, long txn, long timestamp, int walId, int segmentId, int segmentTxn) {
                    commitCount++;
                    if (isCheckedUnderLock && getRoleSwitchReadLockCount() == 1) {
                        fencedCommitCount++;
                    }
                    isCheckedUnderLock = false;
                    isReadOnly |= isFlipArmed;
                }

                @Override
                public void nonDataTxnCommitted(TableToken tableToken, long txn, long timestamp) {
                    checkFence();
                }

                @Override
                public void tableCreated(TableToken tableToken, long timestamp) {
                    checkFence();
                }

                private void checkFence() {
                    if (getRoleSwitchReadLockCount() == 0) {
                        unfencedChangeCount++;
                    }
                }
            });
        }

        @Override
        public boolean isReadOnlyMode() {
            isCheckedUnderLock = getRoleSwitchReadLockCount() == 1;
            return isReadOnly;
        }
    }
}
